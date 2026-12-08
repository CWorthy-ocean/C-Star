"""The key of a CPU ROMS build, and the rule that decides when a build is reused.

`RomsBuildKey` holds what a compiled ucla-roms executable depends on beyond the
namelist: the commits it was built from, the variables `make` saw, the toolchain
and library prefixes, and the compile-time code. `ROMSSimulation.build` records
it beside the executable (`cstar_build.json`) with the executable's SHA-256, and
reuses an executable only when the recorded key equals the key of the simulation
that would use it (`reuse_refusal`); `ROMSSimulation.attach` applies the same
rule before resuming. The GPU model keeps its own key (`GpuBuildKey`).
"""

import dataclasses
import hashlib
import json
import os
import socket
from collections.abc import Mapping
from dataclasses import dataclass
from datetime import UTC, datetime
from pathlib import Path
from typing import Any, Final

from cstar.base.utils import _get_sha256_hash
from cstar.roms.build_verification import DECLARED_PREFIX_VARS, _get_dependency_root

ROMS_BUILD_KEY_VERSION: Final[int] = 1
"""The version of what `RomsBuildKey` holds; raising it invalidates every recorded
key, so a build recorded by an earlier C-Star is rebuilt rather than reused."""

MAKE_VARIABLE_BUILD_MODE: Final[str] = "BUILD_MODE"
"""The `make` variable that selects ucla-roms' compile flags (``debug`` and others)."""

MAKE_VARIABLE_MPI_WRAPPER: Final[str] = "MPI_WRAPPER"
"""The `make` variable that names the MPI Fortran wrapper ucla-roms compiles with."""

MAKE_VARIABLE_USER_LDFLAGS: Final[str] = "USER_LDFLAGS"
"""The `make` variable that adds link flags (C-Star's rpaths) to ucla-roms' own."""

MAKE_VARIABLE_MARBL: Final[str] = "MARBL"
"""The `make` variable that builds ucla-roms with MARBL (releases without `cppdefs.opt`)."""

MAKE_VARIABLE_PIO: Final[str] = "PIO"
"""The `make` variable that builds ucla-roms with ParallelIO (releases without `cppdefs.opt`)."""

MAKE_VARIABLE_COMPILER: Final[str] = "COMPILER"
"""The `make` variable that names the compiler family (``gnu``, ``intel``, ``ifort``)."""

MAKEDEFS_USER_OPTIONS: Final[tuple[str, ...]] = (
    MAKE_VARIABLE_COMPILER,
    MAKE_VARIABLE_MPI_WRAPPER,
    MAKE_VARIABLE_BUILD_MODE,
    "USER_FFLAGS",
    MAKE_VARIABLE_USER_LDFLAGS,
    MAKE_VARIABLE_MARBL,
    MAKE_VARIABLE_PIO,
    "TARGET_FLAGS",
)
"""The variables ucla-roms' `src/Makedefs.inc` sets with ``?=`` that change the
executable: a value in the environment reaches the build unless C-Star passes the
variable to `make` (``KEEP_PPSRC``, which only keeps the preprocessed source, is
left out). An empty value counts: ``TARGET_FLAGS=`` turns off the CPU target."""

BUILD_KEY_ENTRY: Final[str] = "build_key"
"""The entry of the build record that holds the `RomsBuildKey` of the build."""

EXE_SHA256_ENTRY: Final[str] = "exe_sha256"
"""The entry of the build record that holds the executable's SHA-256."""

BUILT_ON_ENTRY: Final[str] = "built_on"
"""The entry of the build record that names the host the build ran on."""

BUILT_AT_ENTRY: Final[str] = "built_at"
"""The entry of the build record that holds when the build finished (UTC)."""


@dataclass(frozen=True, kw_only=True)
class RomsBuildKey:
    """What a compiled CPU ROMS executable depends on, beyond the namelist.

    A build is reused only when its recorded key equals the key of the simulation
    that would use it. Compare keys as the record holds them (`record`, or
    `differences` to say what differs); `digest` names a key in one string.
    """

    key_version: int = ROMS_BUILD_KEY_VERSION
    """The version of what the key holds (`ROMS_BUILD_KEY_VERSION`)."""
    ucla_roms_commit: str
    """The ucla-roms commit the codebase was checked out at."""
    marbl_commit: str | None
    """The MARBL commit, or `None` for a simulation without MARBL."""
    pio_commit: str | None
    """The ParallelIO commit, or `None` for a simulation without ParallelIO."""
    make_variables: Mapping[str, str]
    """The variables C-Star passes on the `make` command line, in command order.
    ``COMPILER`` among them names the compiler."""
    shell_make_variables: Mapping[str, str]
    """The `MAKEDEFS_USER_OPTIONS` set in the environment and not passed by C-Star,
    which `make` therefore reads from the environment."""
    system: str
    """The name of the system C-Star selected."""
    toolchain_profile: str
    """The toolchain profile the build ran in; empty for the CPU one."""
    modules: tuple[str, ...]
    """The modules the toolchain declares, in load order (deliberately not the
    system file's digest, so editing a queue in it keeps builds)."""
    prefixes: Mapping[str, str | None]
    """The library prefixes in `DECLARED_PREFIX_VARS`, read as the build reads
    them: from the toolchain's environment, then the process environment."""
    compile_time_files: Mapping[str, str]
    """The SHA-256 of each staged compile-time file, by its path relative to the
    build directory; empty for a release without compile-time code."""

    def record(self) -> dict[str, Any]:
        """Return the key as the build record holds it.

        Returns
        -------
        dict[str, Any]
            The fields in JSON types (lists, not tuples), so it equals a key read
            back from the record.
        """
        return json.loads(json.dumps(dataclasses.asdict(self)))

    def digest(self) -> str:
        """Return the SHA-256 of the key's canonical JSON.

        Returns
        -------
        str
            The hex digest; equal keys have equal digests on any machine.
        """
        canonical = json.dumps(self.record(), sort_keys=True, separators=(",", ":"))
        return hashlib.sha256(canonical.encode()).hexdigest()

    def differences(self, recorded: Mapping[str, Any]) -> list[str]:
        """Describe each field in which a recorded key differs from this one.

        Parameters
        ----------
        recorded : Mapping[str, Any]
            A key as the build record holds it.

        Returns
        -------
        list[str]
            One entry per differing field (per differing entry of a mapping
            field), e.g. ``"make_variables.BUILD_MODE: 'debug' then, unset now"``;
            empty when the keys are equal. A key of another version is reported
            by its version alone.
        """
        current = self.record()
        if recorded.get("key_version") != current["key_version"]:
            return [
                f"key_version: {_shown(recorded, 'key_version')} then, "
                f"{current['key_version']} now (C-Star changed what the key holds)"
            ]
        found: list[str] = []
        for name in [*current, *(n for n in recorded if n not in current)]:
            then, now = recorded.get(name, _UNSET), current.get(name, _UNSET)
            if then == now:
                continue
            if isinstance(then, dict) and isinstance(now, dict):
                for entry in [*now, *(e for e in then if e not in now)]:
                    if then.get(entry, _UNSET) != now.get(entry, _UNSET):
                        found.append(
                            f"{name}.{entry}: {_shown(then, entry)} then, "
                            f"{_shown(now, entry)} now"
                        )
            else:
                found.append(
                    f"{name}: {_shown(recorded, name)} then, {_shown(current, name)} now"
                )
        return found


_UNSET: Final = object()
"""Stands for an entry a record does not hold, which differs from a `None` value."""


def _shown(mapping: Mapping[str, Any], name: str) -> str:
    """Show one entry of a mapping for a message: its repr, or ``unset``."""
    return repr(mapping[name]) if name in mapping else "unset"


def shell_make_variables(passed: Mapping[str, str]) -> dict[str, str]:
    """Collect the Makedefs options the environment sets and C-Star does not pass.

    Parameters
    ----------
    passed : Mapping[str, str]
        The variables C-Star passes on the `make` command line, which override the
        environment's.

    Returns
    -------
    dict[str, str]
        Each of `MAKEDEFS_USER_OPTIONS` set in `os.environ` (an empty value
        included) and not in `passed`, with its value.
    """
    return {
        name: os.environ[name]
        for name in MAKEDEFS_USER_OPTIONS
        if name in os.environ and name not in passed
    }


def dependency_prefixes() -> dict[str, str | None]:
    """Read the library prefixes the build uses, as the build reads them.

    Returns
    -------
    dict[str, str | None]
        Each of `DECLARED_PREFIX_VARS` from the toolchain's environment, then the
        process environment; `None` when neither sets it.
    """
    return {var: _get_dependency_root(var) for var in DECLARED_PREFIX_VARS}


def build_provenance(key: RomsBuildKey, exe_sha256: str) -> dict[str, Any]:
    """Describe a finished build for its record: the entries the reuse rule reads.

    Parameters
    ----------
    key : RomsBuildKey
        The key the executable was built for.
    exe_sha256 : str
        The executable's SHA-256.

    Returns
    -------
    dict[str, Any]
        `BUILD_KEY_ENTRY`, `EXE_SHA256_ENTRY`, `BUILT_ON_ENTRY` (the host name)
        and `BUILT_AT_ENTRY` (UTC, ISO 8601).
    """
    return {
        BUILD_KEY_ENTRY: key.record(),
        EXE_SHA256_ENTRY: exe_sha256,
        BUILT_ON_ENTRY: socket.gethostname(),
        BUILT_AT_ENTRY: datetime.now(UTC).isoformat(timespec="seconds"),
    }


def read_build_record(path: Path) -> dict[str, Any] | None:
    """Read a build record.

    Parameters
    ----------
    path : Path
        The record file.

    Returns
    -------
    dict[str, Any] or None
        The record, or `None` when it is missing, cannot be read, or is not a
        JSON object.
    """
    try:
        record = json.loads(path.read_text())
    except (OSError, ValueError):
        return None
    return record if isinstance(record, dict) else None


def reuse_refusal(
    exe_path: Path, record: Mapping[str, Any] | None, key: RomsBuildKey
) -> str | None:
    """Say why a compiled executable cannot be reused for a build key.

    The reuse rule: the executable exists, its build record was read, the
    record's key equals `key`, and the executable's SHA-256 equals the record's.
    The caller then verifies the executable's linkage.

    Parameters
    ----------
    exe_path : Path
        The compiled executable.
    record : Mapping[str, Any] or None
        Its build record (`read_build_record`), or `None` when there is none.
    key : RomsBuildKey
        The key of the simulation that would use the executable.

    Returns
    -------
    str or None
        Why it cannot be reused, naming each key field that differs; `None` when
        it can.
    """
    if not exe_path.is_file():
        return f"there is no executable at {exe_path}"
    if record is None:
        return "it has no readable build record"
    recorded = record.get(BUILD_KEY_ENTRY)
    if not isinstance(recorded, dict):
        return "its build record holds no build key (an earlier C-Star built it)"
    if differences := key.differences(recorded):
        return "it was built with different settings: " + "; ".join(differences)
    if record.get(EXE_SHA256_ENTRY) != _get_sha256_hash(exe_path):
        return "it changed after it was built (its SHA-256 is not the recorded one)"
    return None
