"""A ROMS build in the shared build cache: its layout and what a job copies from it.

An entry lives at ``<cache home>/builds/ucla_roms/<digest>/`` (`entry_path`) and is
laid out like a working directory that holds only code: the codebase checkouts and
the build directory with the executable and its record. `RomsBuildEntry` decides
whether an entry can be reused (`RomsBuildEntry.refusal`), fills a new one
(`RomsBuildEntry.fill`) and copies the executable and the runtime tools out of one
(`RomsBuildEntry.copy_into`). A step that adopted its build is checked on resume
with `adopted_build_problems`.
"""

import json
import shutil
from collections.abc import Callable, Iterable, Mapping
from contextlib import suppress
from dataclasses import dataclass, field
from pathlib import Path
from typing import TYPE_CHECKING, Any

from cstar.applications.ucla_roms.models import APP_NAME
from cstar.base.utils import _get_sha256_hash
from cstar.execution.file_system import write_text_atomic
from cstar.io.build_cache import builds_root
from cstar.roms.build_key import (
    BUILD_IDENTITY_ENTRY,
    EXE_SHA256_ENTRY,
    RomsBuildKey,
    pinned_build_refusal,
    read_build_record,
    reuse_refusal,
)
from cstar.roms.build_verification import verify_roms_linkage
from cstar.roms.external_codebase import (
    ADOPTED_TOOLS_DIR_NAME,
    RUNTIME_TOOLS,
    TOOLS_ROMS_DIR_NAME,
)
from cstar.roms.file_system import BUILD_RECORD_NAME, RomsFileSystemManager

if TYPE_CHECKING:
    from cstar.base.external_codebase import ExternalCodeBase
    from cstar.roms.build_pins import RomsBuildPin


def entry_path(cache_digest: str) -> Path:
    """Return the directory of the build cache entry a digest names.

    Parameters
    ----------
    cache_digest : str
        The digest of the entry's build key (`RomsBuildKey.digest`).

    Returns
    -------
    Path
        ``<cache home>/builds/ucla_roms/<digest>``, which may not exist.
    """
    return builds_root(APP_NAME) / cache_digest


@dataclass
class BuildCopy:
    """What `RomsBuildEntry.copy_into` put in a step, and how to take it out."""

    executable: Path
    """The step's copy of the executable."""
    exe_sha256: str
    """The executable's SHA-256 (`EXE_SHA256_ENTRY` of the entry's record)."""
    files: list[Path] = field(default_factory=list)
    """Each file the copy created, not one the step already held."""
    directories: list[Path] = field(default_factory=list)
    """Each directory the copy created, in the order it was created."""

    def undo(self) -> None:
        """Remove only what the copy created.

        A file or directory the step already held stays: never the entry, never
        the step's own files. Files go first, then the directories, newest first.
        """
        for file in self.files:
            file.unlink(missing_ok=True)
        for directory in reversed(self.directories):
            with suppress(OSError):
                directory.rmdir()


@dataclass(frozen=True)
class RomsBuildEntry:
    """A ROMS build in the shared build cache.

    Laid out like a working directory that holds only code:
    ``input/codebases/{roms,marbl,pio}`` and the build directory, which holds the
    executable and ``cstar_build.json``.
    """

    path: Path
    """The entry's directory."""
    build_subdir: Path
    """The build directory of a step, relative to its working directory root."""
    executable_name: str
    """The file name of the executable in the build directory."""

    @property
    def build_dir(self) -> Path:
        """The entry's counterpart of a step's build directory."""
        return RomsFileSystemManager(self.path).root_dir / self.build_subdir

    def refusal(
        self,
        key: RomsBuildKey,
        codebases: Iterable["ExternalCodeBase"],
        roms_codebase_key: str,
        pin: "RomsBuildPin | None" = None,
    ) -> str | None:
        """Say why the entry cannot be reused for `key`.

        Parameters
        ----------
        key : RomsBuildKey
            The key of the build wanted.
        codebases : Iterable[ExternalCodeBase]
            The codebases the step holds; the entry must hold a checkout of each.
        roms_codebase_key : str
            The key of the ucla-roms codebase, whose checkout holds the runtime
            tools.
        pin : RomsBuildPin, optional
            Check the entry against the run's pin instead: its build key and its
            executable's SHA-256 must be the pinned ones. The pin accepts a key
            that differs in site drift, which the caller has checked.

        Returns
        -------
        str or None
            Why it cannot be reused (the reuse rule, a missing codebase directory
            or runtime tool, or its linkage); `None` when it can.
        """
        try:
            entry_fs = RomsFileSystemManager(self.path)
            build_dir = self.build_dir
            exe = build_dir / self.executable_name
            record = read_build_record(build_dir / BUILD_RECORD_NAME)
            if pin is None:
                refusal = reuse_refusal(exe, record, key)
            else:
                refusal = pinned_build_refusal(
                    exe, record, pin.build_key, pin.exe_sha256
                )
            if refusal is not None:
                return refusal
            for codebase in codebases:
                if not (src := entry_fs.codebase_subdir(codebase.key)).is_dir():
                    return (
                        f"it holds no {codebase.__class__.__name__} checkout at {src}"
                    )
            tools = entry_fs.codebase_subdir(roms_codebase_key) / TOOLS_ROMS_DIR_NAME
            for name in RUNTIME_TOOLS:
                if not (tools / name).is_file():
                    return f"it holds no {name} program at {tools / name}"
            verify_roms_linkage(exe)
        except (ValueError, RuntimeError, OSError) as e:
            return str(e)
        return None

    def fill(self, codebase_dirs: Mapping[str, Path], build_dir: Path) -> None:
        """Copy a step's codebases, executable and build record into the entry.

        Parameters
        ----------
        codebase_dirs : Mapping[str, Path]
            The step's checkout of each codebase, by codebase key.
        build_dir : Path
            The step's build directory, holding the executable and its record.

        Raises
        ------
        OSError
            If a file cannot be copied.
        """
        entry_fs = RomsFileSystemManager(self.path)
        for key, source in codebase_dirs.items():
            shutil.copytree(source, entry_fs.codebase_subdir(key), symlinks=True)
        entry_build_dir = self.build_dir
        entry_build_dir.mkdir(parents=True, exist_ok=True)
        for name in (self.executable_name, BUILD_RECORD_NAME):
            shutil.copy2(build_dir / name, entry_build_dir / name)

    def copy_into(
        self,
        build_dir: Path,
        tools_dir: Path,
        roms_codebase_key: str,
        record_update: Mapping[str, Any],
    ) -> "BuildCopy | str":
        """Copy the executable, the runtime tools and the record into a step.

        No codebase is copied. The step's record is the entry's, updated with
        `record_update`; the entry's own record is left as it is. Whatever the
        copy created in the step is removed again when it fails or is refused.
        The caller holds the entry's lock and has checked `refusal`.

        Parameters
        ----------
        build_dir : Path
            The step's build directory.
        tools_dir : Path
            The directory of the step that receives the `RUNTIME_TOOLS`
            (`ADOPTED_TOOLS_DIR_NAME` in the build directory).
        roms_codebase_key : str
            The key of the ucla-roms codebase, whose checkout holds the tools.
        record_update : Mapping[str, Any]
            What the step's record says beyond the entry's: where the executable
            came from, the step's build identity and the entry's key digest.

        Returns
        -------
        BuildCopy or str
            What was copied; or, with nothing left in the step, why the entry is
            refused (its executable changed while it was copied).

        Raises
        ------
        OSError
            If a file cannot be copied or the record cannot be written.
        """
        entry_build_dir = self.build_dir
        record = read_build_record(entry_build_dir / BUILD_RECORD_NAME)
        assert record is not None, "refusal refuses a missing record"
        exe = build_dir / self.executable_name
        copy = BuildCopy(executable=exe, exe_sha256=record[EXE_SHA256_ENTRY])
        try:
            build_dir.mkdir(parents=True, exist_ok=True)
            if not exe.exists():
                copy.files.append(exe)
            shutil.copy2(entry_build_dir / self.executable_name, exe)
            if _get_sha256_hash(exe) != copy.exe_sha256:
                copy.undo()
                return "its executable was changed while it was copied"

            if not tools_dir.exists():
                copy.directories.append(tools_dir)
            tools_dir.mkdir(exist_ok=True)
            entry_tools = (
                RomsFileSystemManager(self.path).codebase_subdir(roms_codebase_key)
                / TOOLS_ROMS_DIR_NAME
            )
            for name in RUNTIME_TOOLS:
                # a tool a step already holds (an adopted build swapped for the
                # run's) stays if the copy is undone
                if not (tools_dir / name).exists():
                    copy.files.append(tools_dir / name)
                shutil.copy2(entry_tools / name, tools_dir / name)

            # the step's own copy of the record says where its executable came from
            record.update(record_update)
            record_path = build_dir / BUILD_RECORD_NAME
            if not record_path.exists():
                copy.files.append(record_path)
            write_text_atomic(record_path, json.dumps(record, indent=2) + "\n")
        except Exception:
            copy.undo()
            raise
        return copy


def adopted_build_problems(
    build_dir: Path, record: Mapping[str, Any], identity_digest: Callable[[], str]
) -> list[str]:
    """Check what a step that adopted its build holds in place of codebases.

    The build must have been made for the code and build settings the blueprint
    names now (`RomsBuildIdentity`), and the runtime tools must be in the step.

    Parameters
    ----------
    build_dir : Path
        The directory holding the executable and its build record.
    record : Mapping[str, Any]
        The record, which names the build's origin and identity.
    identity_digest : Callable[[], str]
        The digest of the build identity the blueprint names now; it may raise
        `OSError` or `ValueError`, which is reported as a problem.

    Returns
    -------
    list[str]
        Each problem found; empty when the step can resume.
    """
    problems: list[str] = []
    try:
        identity = identity_digest()
    except (OSError, ValueError) as e:
        problems.append(f"the step's build cannot be checked ({e})")
    else:
        if identity != record.get(BUILD_IDENTITY_ENTRY):
            problems.append(
                "the step's build was made for other code or build settings "
                "than the blueprint now names"
            )
    tools_dir = build_dir / ADOPTED_TOOLS_DIR_NAME
    problems += [
        f"runtime tool {tools_dir / name}"
        for name in RUNTIME_TOOLS
        if not (tools_dir / name).is_file()
    ]
    return problems
