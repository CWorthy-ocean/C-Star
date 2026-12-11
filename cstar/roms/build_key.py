"""The key of a CPU ROMS build, and the rule that decides when a build is reused.

`RomsBuildKey` holds what a compiled ucla-roms executable depends on beyond the
namelist: the commits it was built from, the variables `make` saw, the toolchain
and library prefixes, and the compile-time code. `ROMSSimulation.build` records
it beside the executable (`cstar_build.json`) with the executable's SHA-256, and
reuses an executable only when the recorded key equals the key of the simulation
that would use it (`reuse_refusal`). `ROMSSimulation.attach`, which resumes a run
with the executable it started with, applies a looser rule (`resume_refusal`) that
accepts a change in the machine's environment. A build a workflow run pinned is
kept across site drift only (`kept_build_refusal`). `RomsBuildIdentity` names what
a build is asked to be before any codebase is checked out. The GPU model keeps its
own key (`GpuBuildKey`).
"""

import dataclasses
import hashlib
import json
import os
import socket
from collections.abc import Iterator, Mapping
from dataclasses import dataclass
from datetime import UTC, datetime
from enum import StrEnum
from pathlib import Path
from typing import Any, Final

from cstar.base.utils import _get_sha256_hash
from cstar.roms.build_verification import DECLARED_PREFIX_VARS, _get_dependency_root

ROMS_BUILD_KEY_VERSION: Final[int] = 2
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

ENVIRONMENT_FIELDS: Final[frozenset[str]] = frozenset(
    {
        "system",
        "toolchain_profile",
        "modules",
        "prefixes",
        "compiler_version",
        "shell_make_variables",
        "key_version",
    }
)
"""The `RomsBuildKey` fields that describe the machine a build ran in rather than
what it compiled. A resumed run whose key differs only in these keeps its
executable (`resume_refusal`); a difference in any other field, including one
added to the key later, refuses it. ``key_version`` is here because a key of
another version cannot be compared field by field, and only a C-Star upgrade
writes one."""

ENVIRONMENT_MAKE_VARIABLES: Final[frozenset[str]] = frozenset(
    {
        MAKE_VARIABLE_BUILD_MODE,
        MAKE_VARIABLE_MPI_WRAPPER,
        MAKE_VARIABLE_USER_LDFLAGS,
        MAKE_VARIABLE_COMPILER,
    }
)
"""The entries of the ``make_variables`` field that C-Star takes from the machine
(the system file, the loaded modules and library prefixes, or
`CSTAR_DEBUG_BUILD_MODE`) rather than from the blueprint. On resume they count as
environment, like `ENVIRONMENT_FIELDS`; the other entries (``MARBL``, ``PIO``)
count as build."""

PIN_DRIFT_FIELDS: Final[frozenset[str]] = frozenset(
    {
        "system",
        "toolchain_profile",
        "modules",
        "prefixes",
        "compiler_version",
        "key_version",
    }
)
"""The `RomsBuildKey` fields in which a run's pinned build may differ from the key
of the job that uses it: the site drifts (a module is updated, the compiler is
patched) while the run's build stays. Narrower than `ENVIRONMENT_FIELDS`, the
resume rule: ``shell_make_variables`` is not here as a whole, so a make variable
set in the shell counts as a different build unless it is in
`PIN_DRIFT_MAKE_VARIABLES`."""

PIN_DRIFT_MAKE_VARIABLES: Final[frozenset[str]] = frozenset(
    {
        MAKE_VARIABLE_MPI_WRAPPER,
        MAKE_VARIABLE_USER_LDFLAGS,
        MAKE_VARIABLE_COMPILER,
    }
)
"""The entries of the ``make_variables`` and ``shell_make_variables`` fields that
count as site drift for a pinned build (`PIN_DRIFT_FIELDS`). Narrower than `ENVIRONMENT_MAKE_VARIABLES`,
the resume rule: ``BUILD_MODE`` is not here, so a pinned build compiled in
another mode is a different build."""

COMMIT_FIELDS: Final[tuple[str, ...]] = (
    "ucla_roms_commit",
    "marbl_commit",
    "pio_commit",
)
"""The `RomsBuildKey` fields that name the commit of each codebase."""

BUILD_KEY_ENTRY: Final[str] = "build_key"
"""The entry of the build record that holds the `RomsBuildKey` of the build."""

EXE_SHA256_ENTRY: Final[str] = "exe_sha256"
"""The entry of the build record that holds the executable's SHA-256."""

BUILT_ON_ENTRY: Final[str] = "built_on"
"""The entry of the build record that names the host the build ran on."""

BUILT_AT_ENTRY: Final[str] = "built_at"
"""The entry of the build record that holds when the build finished (UTC)."""

BUILD_ORIGIN_ENTRY: Final[str] = "build_origin"
"""The entry of the build record that holds a `BuildOrigin`."""

BUILD_IDENTITY_ENTRY: Final[str] = "build_identity"
"""The entry of the build record that holds the `RomsBuildIdentity` digest of the
simulation that built or received the executable (empty when it could not be
computed)."""

CACHE_DIGEST_ENTRY: Final[str] = "cache_digest"
"""The entry of the build record that holds the key digest of the cache entry the
executable was copied from; empty when it was compiled in the step."""


class BuildOrigin(StrEnum):
    """Where the executable of a step came from."""

    COMPILED = "compiled"
    """Compiled in this step."""
    CACHE = "cache"
    """Copied from a cache entry found by its key."""
    PINNED = "pinned"
    """Copied from the cache entry the run pinned."""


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
    compiler_version: str
    """The first line of the MPI Fortran wrapper's ``--version``; empty when
    unknown."""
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
        return _digest(self.record())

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
        return [text for _, _, text in self._differing(recorded)]

    def split_differences(
        self,
        recorded: Mapping[str, Any],
        *,
        environment_fields: frozenset[str] = ENVIRONMENT_FIELDS,
        environment_make_variables: frozenset[str] = ENVIRONMENT_MAKE_VARIABLES,
    ) -> tuple[list[str], list[str]]:
        """Sort the `differences` into what was built and where it was built.

        Parameters
        ----------
        recorded : Mapping[str, Any]
            A key as the build record holds it.
        environment_fields : frozenset[str], optional
            The fields that count as environment as a whole; the default is the
            resume rule (`ENVIRONMENT_FIELDS`), `PIN_DRIFT_FIELDS` the pin's.
        environment_make_variables : frozenset[str], optional
            For the mapping fields ``make_variables`` and ``shell_make_variables``
            when not in `environment_fields`, the entries that count as
            environment (`ENVIRONMENT_MAKE_VARIABLES` by default,
            `PIN_DRIFT_MAKE_VARIABLES` for the pin).

        Returns
        -------
        tuple[list[str], list[str]]
            The differences in what the executable was compiled from (code,
            compile-time files, the `make` variables the blueprint sets, and any
            field not in `environment_fields`), then those in the machine's
            environment (`environment_fields`, which include another key
            version in both rules, and `environment_make_variables`).
        """
        build: list[str] = []
        environment: list[str] = []
        for name, entry, text in self._differing(recorded):
            if name in environment_fields or (
                name in ("make_variables", "shell_make_variables")
                and entry in environment_make_variables
            ):
                environment.append(text)
            else:
                build.append(text)
        return build, environment

    def _differing(
        self, recorded: Mapping[str, Any]
    ) -> Iterator[tuple[str, str | None, str]]:
        """Yield each difference from a recorded key as (field, entry, text).

        `entry` names the differing entry of a mapping field, and is `None` for a
        field compared whole. See `differences` for the text.
        """
        current = self.record()
        if recorded.get("key_version") != current["key_version"]:
            yield (
                "key_version",
                None,
                f"key_version: {_shown(recorded, 'key_version')} then, "
                f"{current['key_version']} now (C-Star changed what the key holds)",
            )
            return
        for name in [*current, *(n for n in recorded if n not in current)]:
            then, now = recorded.get(name, _UNSET), current.get(name, _UNSET)
            if then == now:
                continue
            if isinstance(then, dict) and isinstance(now, dict):
                for entry in [*now, *(e for e in then if e not in now)]:
                    if then.get(entry, _UNSET) != now.get(entry, _UNSET):
                        yield (
                            name,
                            entry,
                            f"{name}.{entry}: {_shown(then, entry)} then, "
                            f"{_shown(now, entry)} now",
                        )
            else:
                yield (
                    name,
                    None,
                    f"{name}: {_shown(recorded, name)} then, {_shown(current, name)} now",
                )


@dataclass(frozen=True, kw_only=True)
class RomsBuildIdentity:
    """What a ROMS build is asked to be, before any codebase is checked out.

    Unlike `RomsBuildKey` it holds no commit, toolchain or machine detail: it is
    computed from the simulation's declaration alone, with no checkout and no
    network, so a workflow can name the build its steps share before building it.
    """

    codebases: Mapping[str, Mapping[str, str | None]]
    """For each codebase (``roms``, ``marbl``, ``pio``; only those present), its
    ``location`` (repository) and ``checkout_target`` (branch, tag or hash)."""
    compile_time_files: Mapping[str, str]
    """The SHA-256 of each staged compile-time file, by its path relative to the
    build directory; empty for a release without compile-time code."""
    marbl: bool
    """Whether the build includes MARBL."""
    pio: bool
    """Whether the build includes ParallelIO."""
    build_variables: Mapping[str, str]
    """The `make` variables the user's settings choose (``BUILD_MODE``, and the
    `MAKEDEFS_USER_OPTIONS` set in the environment), minus those that follow the
    site (`PIN_DRIFT_MAKE_VARIABLES`) or the build switches (``MARBL``, ``PIO``)."""

    def record(self) -> dict[str, Any]:
        """Return the identity in JSON types, as `RomsBuildKey.record` does."""
        return json.loads(json.dumps(dataclasses.asdict(self)))

    def digest(self) -> str:
        """Return the SHA-256 of the identity's canonical JSON."""
        return _digest(self.record())


@dataclass(frozen=True, kw_only=True)
class RomsBuildPin:
    """The ROMS build a workflow run settled on for one build identity.

    The first step of a run to obtain the build writes it, and the run's later
    steps adopt the cache entry it names, so the steps of a run share one
    executable. It lives in the run root at
    ``<run root>/build-pins/ucla_roms/<identity digest>.json`` (see
    `cstar.io.build_cache.pin_path`), as the JSON `record` holds it.
    """

    identity_digest: str
    """The `RomsBuildIdentity` digest the pin is for, which names its file."""
    cache_digest: str
    """The `RomsBuildKey` digest of the cache entry, which is the entry's
    directory name (not a path, so a moved run finds the entry in the cache home
    it runs with)."""
    exe_sha256: str
    """The SHA-256 of the entry's executable."""
    build_key: Mapping[str, Any]
    """The entry's `RomsBuildKey`, as its build record holds it."""
    namelist_schema: str
    """The name of the namelist schema the executable was built for."""
    step: str = ""
    """The name of the step that pinned the build; empty when unknown."""
    pinned_at: str = ""
    """When the pin was written (UTC, ISO 8601)."""
    rebuild_request: str = ""
    """The submit's request for a fresh build that made this pin; empty unless
    one did."""
    history: tuple[Mapping[str, Any], ...] = ()
    """The pins this one replaced, oldest first, each as `record` held it."""

    @classmethod
    def new(cls, **fields: Any) -> "RomsBuildPin":
        """Make a pin stamped with the current time (`pinned_at`)."""
        fields.setdefault("pinned_at", datetime.now(UTC).isoformat(timespec="seconds"))
        return cls(**fields)

    def record(self) -> dict[str, Any]:
        """Return the pin in JSON types, as the pin file holds it."""
        return json.loads(json.dumps(dataclasses.asdict(self)))

    def commits(self) -> dict[str, Any]:
        """Return the pinned build's commits, by `RomsBuildKey` field name.

        The one place a pin's commits are read, so a step and a submit put the
        same ones into the key they compare with the pin.
        """
        return {name: self.build_key.get(name) for name in COMMIT_FIELDS}

    @classmethod
    def from_record(cls, record: Mapping[str, Any]) -> "RomsBuildPin | None":
        """Read a pin back from its record.

        Parameters
        ----------
        record : Mapping[str, Any]
            A record read from a pin file.

        Returns
        -------
        RomsBuildPin or None
            `None` when the record is malformed (a missing or mistyped field), so
            a damaged pin counts as no pin.
        """
        text_fields = (
            "identity_digest",
            "cache_digest",
            "exe_sha256",
            "namelist_schema",
            "step",
            "pinned_at",
            "rebuild_request",
        )
        try:
            values: dict[str, Any] = {
                name: record.get(name, "") for name in text_fields
            }
            history = record.get("history", [])
            build_key = record["build_key"]
        except (KeyError, AttributeError):
            return None
        if (
            not all(isinstance(v, str) for v in values.values())
            or not all(
                values[n] for n in ("identity_digest", "cache_digest", "exe_sha256")
            )
            or not isinstance(build_key, dict)
            or not isinstance(history, list)
            or not all(isinstance(h, dict) for h in history)
        ):
            return None
        return cls(**values, build_key=build_key, history=tuple(history))


def _digest(record: Mapping[str, Any]) -> str:
    """Return the SHA-256 of a record's canonical JSON (sorted keys, no spaces)."""
    canonical = json.dumps(record, sort_keys=True, separators=(",", ":"))
    return hashlib.sha256(canonical.encode()).hexdigest()


def recorded_key_digest(recorded: Mapping[str, Any]) -> str:
    """Return the digest of a build key as a build record holds it.

    Equal to `RomsBuildKey.digest` of the key the record was made from, without
    rebuilding the key.

    Parameters
    ----------
    recorded : Mapping[str, Any]
        The record's `BUILD_KEY_ENTRY`.

    Returns
    -------
    str
        The hex digest.
    """
    return _digest(recorded)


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


def build_provenance(
    key: RomsBuildKey,
    exe_sha256: str,
    *,
    origin: BuildOrigin = BuildOrigin.COMPILED,
    identity_digest: str = "",
    cache_digest: str = "",
) -> dict[str, Any]:
    """Describe a finished build for its record: the entries the reuse rule reads.

    Parameters
    ----------
    key : RomsBuildKey
        The key the executable was built for.
    exe_sha256 : str
        The executable's SHA-256.
    origin : BuildOrigin, optional
        Where the executable came from; compiled in the step by default.
    identity_digest : str, optional
        The `RomsBuildIdentity` digest; empty when it could not be computed.
    cache_digest : str, optional
        The key digest of the cache entry the executable was copied from; empty
        when it was compiled.

    Returns
    -------
    dict[str, Any]
        `BUILD_KEY_ENTRY`, `EXE_SHA256_ENTRY`, `BUILT_ON_ENTRY` (the host name),
        `BUILT_AT_ENTRY` (UTC, ISO 8601), `BUILD_ORIGIN_ENTRY`,
        `BUILD_IDENTITY_ENTRY` and `CACHE_DIGEST_ENTRY`.
    """
    return {
        BUILD_KEY_ENTRY: key.record(),
        EXE_SHA256_ENTRY: exe_sha256,
        BUILT_ON_ENTRY: socket.gethostname(),
        BUILT_AT_ENTRY: datetime.now(UTC).isoformat(timespec="seconds"),
        BUILD_ORIGIN_ENTRY: str(origin),
        BUILD_IDENTITY_ENTRY: identity_digest,
        CACHE_DIGEST_ENTRY: cache_digest,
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
        return _no_executable(exe_path)
    if record is None:
        return "it has no readable build record"
    recorded = record.get(BUILD_KEY_ENTRY)
    if not isinstance(recorded, dict):
        return "its build record holds no build key (an earlier C-Star built it)"
    return _built_refusal(exe_path, record, key.differences(recorded))


def pinned_build_refusal(
    exe: Path, record: Mapping[str, Any] | None, pin: RomsBuildPin
) -> str | None:
    """Say why an entry's executable is not the build a pin describes.

    The pin's counterpart of `reuse_refusal`: the executable exists, its record
    holds the pinned build key, and its SHA-256 (recorded and measured) is the
    pinned one. The caller then verifies the executable's linkage.

    Parameters
    ----------
    exe : Path
        The entry's executable.
    record : Mapping[str, Any] or None
        The entry's build record (`read_build_record`), or `None` when there is none.
    pin : RomsBuildPin
        The run's pin.

    Returns
    -------
    str or None
        Why it is not the pinned build; `None` when it is.
    """
    if not exe.is_file():
        return f"there is no executable at {exe}"
    if record is None:
        return "it has no readable build record"
    if record.get(BUILD_KEY_ENTRY) != dict(pin.build_key):
        return "its build key is not the pinned one"
    if (
        record.get(EXE_SHA256_ENTRY) != pin.exe_sha256
        or _get_sha256_hash(exe) != pin.exe_sha256
    ):
        return "its executable is not the pinned one (its SHA-256 differs)"
    return None


def kept_build_refusal(
    exe_path: Path, record: Mapping[str, Any] | None, key: RomsBuildKey
) -> str | None:
    """Say why an executable a step already holds cannot be kept for a build key.

    A build the run pinned (`BuildOrigin.PINNED`) is kept across site drift
    (`PIN_DRIFT_FIELDS`, `PIN_DRIFT_MAKE_VARIABLES`) and refused when it differs
    in what was built; any other build follows `reuse_refusal`. Either way the
    executable must be unchanged since it was built. The caller then verifies the
    executable's linkage.

    Parameters
    ----------
    exe_path : Path
        The executable.
    record : Mapping[str, Any] or None
        Its build record (`read_build_record`), or `None` when there is none.
    key : RomsBuildKey
        The key of the simulation that would use the executable.

    Returns
    -------
    str or None
        Why it cannot be kept, naming each key field that differs; `None` when
        it can.
    """
    if record is None or record.get(BUILD_ORIGIN_ENTRY) != BuildOrigin.PINNED:
        return reuse_refusal(exe_path, record, key)
    if not exe_path.is_file():
        return _no_executable(exe_path)
    recorded = record.get(BUILD_KEY_ENTRY)
    if not isinstance(recorded, dict):
        return "its build record holds no build key (an earlier C-Star built it)"
    build, _ = key.split_differences(
        recorded,
        environment_fields=PIN_DRIFT_FIELDS,
        environment_make_variables=PIN_DRIFT_MAKE_VARIABLES,
    )
    return _built_refusal(exe_path, record, build)


def _no_executable(exe_path: Path) -> str:
    """Say that there is no executable to keep (`reuse_refusal`, `resume_refusal`)."""
    return f"there is no executable at {exe_path}"


def _built_refusal(
    exe_path: Path, record: Mapping[str, Any], differences: list[str]
) -> str | None:
    """Refuse an executable whose key differs as listed, or that changed after it
    was built: the last two checks of `reuse_refusal` and `resume_refusal`.
    """
    if differences:
        return "it was built with different settings: " + "; ".join(differences)
    if record.get(EXE_SHA256_ENTRY) != _get_sha256_hash(exe_path):
        return "it changed after it was built (its SHA-256 is not the recorded one)"
    return None


def resume_refusal(
    exe_path: Path, record: Mapping[str, Any], key: RomsBuildKey
) -> tuple[str | None, list[str]]:
    """Say why a resumed run cannot keep its executable, and what changed around it.

    The resume rule, looser than `reuse_refusal`: a run that resumes finishes with
    the executable it started with, so a key that differs only in the machine's
    environment (see `RomsBuildKey.split_differences`) is accepted, and the
    differences are returned for the caller to report. A key that differs in what
    was built, a record whose build key is not readable, or an executable changed
    after it was built is refused. The caller then verifies the executable's
    linkage.

    Parameters
    ----------
    exe_path : Path
        The compiled executable.
    record : Mapping[str, Any]
        Its build record (`read_build_record`), holding a `BUILD_KEY_ENTRY`.
    key : RomsBuildKey
        The key of the simulation that resumes.

    Returns
    -------
    tuple[str | None, list[str]]
        Why the executable cannot be kept, naming each build field that differs,
        or `None` when it can; then the environment differences, empty when
        there are none or the executable is refused.
    """
    if not exe_path.is_file():
        return _no_executable(exe_path), []
    recorded = record.get(BUILD_KEY_ENTRY)
    if not isinstance(recorded, dict):
        return "its build record holds no readable build key", []
    build, environment = key.split_differences(recorded)
    if (refusal := _built_refusal(exe_path, record, build)) is not None:
        return refusal, []
    return None, environment
