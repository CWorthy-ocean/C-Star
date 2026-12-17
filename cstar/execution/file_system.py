import asyncio
import contextlib
import errno
import fcntl
import functools
import json
import os
import random
import shlex
import shutil
import socket
import stat
import sys
import threading
import time
import typing as t
import uuid
from collections.abc import AsyncGenerator, Generator, Iterator, Sequence
from contextlib import asynccontextmanager, contextmanager
from dataclasses import dataclass
from datetime import UTC, datetime
from pathlib import Path
from tempfile import TemporaryDirectory
from urllib.parse import urlsplit

import psutil
from requests import RequestException, request

from cstar.base.application_names import canonical_application, legacy_names
from cstar.base.env import (
    ENV_CSTAR_CACHE_HOME,
    ENV_CSTAR_CONFIG_HOME,
    ENV_CSTAR_DATA_HOME,
    ENV_CSTAR_PROJECT_HOME,
    ENV_CSTAR_RUNID,
    ENV_CSTAR_STATE_HOME,
    get_env_item,
    hpc_data_directory,
)
from cstar.base.exceptions import CstarError, CstarExpectationFailed
from cstar.base.log import LoggingMixin, get_logger
from cstar.base.utils import _run_cmd, slugify
from cstar.system.scheduler import scheduler_job_id

if t.TYPE_CHECKING:
    from cstar.base.env import EnvItem

log = get_logger(__name__)


@dataclass(slots=True)
class XdgMetaContainer:
    """Collection of metadata used to locate configuration values related to
    the XDG-compliant directories C-Star will use at runtime.
    """

    cache: "EnvItem"
    """Metadata used to identify the cache directory."""
    config: "EnvItem"
    """Metadata used to identify the config directory."""
    data: "EnvItem"
    """Metadata used to identify the data directory."""
    state: "EnvItem"
    """Metadata used to identify the state directory."""

    def __iter__(self) -> Iterator["EnvItem"]:
        """Return an iterable containing all settings contained in the instance."""
        yield self.cache
        yield self.config
        yield self.data
        yield self.state


@functools.cache
def load_xdg_metadata() -> XdgMetaContainer:
    """Retrieve the configuration used to identify XDG-compliant directories."""
    return XdgMetaContainer(
        cache=get_env_item(ENV_CSTAR_CACHE_HOME),
        config=get_env_item(ENV_CSTAR_CONFIG_HOME),
        data=get_env_item(ENV_CSTAR_DATA_HOME),
        state=get_env_item(ENV_CSTAR_STATE_HOME),
    )


class DirectoryManager:
    """Manage the directories used by C-Star."""

    _PKG_SUBDIR: t.Literal["cstar"] = "cstar"
    _SOURCE_DATA_SUBDIR: t.Literal["source-data"] = "source-data"
    """The source-data cache's name under ``<root>/cstar``."""
    _RUNS_SUBDIR: t.Literal["runs"] = "runs"
    """The name, under ``<project home>/cstar``, of the project's runs area."""
    _LEGACY_SOURCE_DATA_SUBDIR: t.Literal["cstar-forge-data/source-data"] = (
        "cstar-forge-data/source-data"
    )
    """Where cstar-forge placed the source-data cache under the same root."""

    @classmethod
    def xdg_dir(cls, env_item: "EnvItem") -> Path:
        """Calculate an XDG-compliant path honoring standard precedence rules.

        Returns a value in the order:
        - user-overrides provided via environment variable
        - overrides resulting from custom "locator" functions
        - subdirectories provided in XDG_***_HOME environment variables
        - default XDG-compliant folders if no env vars are provided.

        Parameters
        ----------
        var_set : XdgVarSet
            The configuration used to identify the pertinent environment variables
            and default values for a given directory.

        Returns
        -------
        Path
        """
        override_fn = env_item.default_factory
        # The declared default already names the final directory (``~/cstar``,
        # ``~/.cache/cstar``, ...), so it is used as is; the ``cstar`` subdirectory is
        # appended only to locations derived from a locator or an XDG variable.
        path = Path(env_item.default)

        if os.getenv(env_item.name, ""):
            # check user-provided environment variables
            path = Path(env_item.value)
        elif override_fn and override_fn(env_item):
            # check functions that return alternative locations
            path = Path(env_item.value) / DirectoryManager._PKG_SUBDIR
        elif os.getenv(env_item.indirect_var, ""):
            # check user provided XDG-.*-HOME environment variables
            path = Path(env_item.value) / DirectoryManager._PKG_SUBDIR

        return path.expanduser().resolve()

    @classmethod
    def cache_home(cls) -> Path:
        """Get the C-Star cache directory.

        Used to cache temporary files to disk (e.g. git repositories).
        """
        return cls.xdg_dir(load_xdg_metadata().cache)

    @classmethod
    def config_home(cls) -> Path:
        """Get the C-Star config directory.

        Used to store persistent C-Star configuration on disk (e.g .env files).
        """
        return cls.xdg_dir(load_xdg_metadata().config)

    @classmethod
    def data_home(cls) -> Path:
        """Get the C-Star data directory.

        Used to store large data files to disk (e.g. simulation input datasets).
        """
        return cls.xdg_dir(load_xdg_metadata().data)

    @classmethod
    def state_home(cls) -> Path:
        """Get the C-Star state directory.

        Used to store C-Star state files (databases, logs, etc.).
        """
        return cls.xdg_dir(load_xdg_metadata().state)

    @classmethod
    def project_home(cls) -> Path | None:
        """Get the durable project directory, when one is configured.

        The value of ``CSTAR_PROJECT_HOME``, which defaults to ``$PROJECT``.
        Unlike the root of the source-data cache, it does not fall back to
        scratch or the home directory: a project area is shared and durable, so
        its absence means there is none.

        Returns
        -------
        Path | None
            The directory, or `None` when neither variable is set.
        """
        value = get_env_item(ENV_CSTAR_PROJECT_HOME).value
        return Path(value).expanduser().resolve() if value else None

    @classmethod
    def project_runs_home(cls) -> Path | None:
        """Get the project's runs area, ``<project home>/cstar/runs``.

        Holds the runs a project keeps durable and shares. Does not create the
        directory.

        Returns
        -------
        Path | None
            The directory, or `None` when there is no project home.
        """
        home = cls.project_home()
        return home / cls._PKG_SUBDIR / cls._RUNS_SUBDIR if home else None

    @classmethod
    def _source_data_paths(cls) -> tuple[Path, Path]:
        """Return the standard and legacy source-data cache paths, on the same root."""
        root = (
            cls.project_home()
            or Path(hpc_data_directory() or Path.home()).expanduser().resolve()
        )
        return (
            root / cls._PKG_SUBDIR / cls._SOURCE_DATA_SUBDIR,
            root / cls._LEGACY_SOURCE_DATA_SUBDIR,
        )

    @classmethod
    def source_data_home(cls) -> Path:
        """Get the shared source-data cache directory.

        Holds downloaded and user-staged source datasets (GLORYS, TPXO, ...) that
        every domain reuses, at ``<root>/cstar/source-data``. The root is
        ``CSTAR_PROJECT_HOME`` (default ``$PROJECT``), else the scratch file system
        (:func:`cstar.base.env.hpc_data_directory`), else the home directory. The
        cache is durable and deliberately not derived from ``CSTAR_DATA_HOME``.
        Does not create the directory; see :meth:`ensure_source_data_home`.
        """
        return cls._source_data_paths()[0]

    @classmethod
    def ensure_source_data_home(cls) -> Path:
        """Create the source-data cache directory and return it.

        A cache at the legacy ``<root>/cstar-forge-data/source-data`` is adopted:
        when it exists and the standard directory does not, the standard directory
        is created as a relative symlink to it. The link is computed between the
        resolved paths, so it holds when ``<root>/cstar`` or the legacy directory
        is itself behind a symlink.

        A dangling link left by releases 0.16.0 and 0.16.1 (which computed it from
        the unresolved paths) is replaced when the legacy cache exists.

        Raises
        ------
        CstarError
            If the standard directory is a symlink whose target is missing (an
            unmounted file system, say), rather than replacing it with an empty
            directory.
        """
        home, legacy = cls._source_data_paths()
        if home.is_symlink() and not home.exists():
            target = os.readlink(home)
            # 0.16.0 and 0.16.1 linked with a lexical relpath that dangles when
            # <root>/cstar or the legacy directory is behind a symlink.
            if legacy.is_dir() and target == os.path.relpath(legacy, home.parent):
                log.info(
                    "Replacing dangling source-data link %s from an older release", home
                )
                # Another process repairing the same link may have removed it first.
                home.unlink(missing_ok=True)
            elif not home.exists():
                # Checked again: another process may have relinked it meanwhile.
                msg = (
                    f"The source-data cache {home} links to {target}, which "
                    "does not exist. Restore the target or remove the link."
                )
                raise CstarError(msg)
        if not home.exists() and legacy.is_dir():
            # Another process sharing the root may have linked it first.
            with contextlib.suppress(FileExistsError):
                symlink_relative(home, legacy)
                log.info("Linked source-data cache %s to existing %s", home, legacy)
        home.mkdir(parents=True, exist_ok=True)
        return home


class JobFileSystemManager(LoggingMixin):
    """JobFileSystem establishes a common directory structure convention across
    all jobs.
    """

    _INPUT_NAME: t.ClassVar[t.Literal["input"]] = "input"
    """The name of the subfolder where job inputs will be written."""
    _RUN_NAME: t.ClassVar[t.Literal["work"]] = "work"
    """The name of the subfolder where job scripts will be written."""
    _TASKS_NAME: t.ClassVar[t.Literal["tasks"]] = "tasks"
    """The name of the subfolder where job sub-tasks will be executed."""
    _LOGS_NAME: t.ClassVar[t.Literal["logs"]] = "logs"
    """The name of the subfolder where job logs will be written."""
    _OUTPUT_NAME: t.ClassVar[t.Literal["output"]] = "output"
    """The name of the subfolder where job outputs will be written."""
    _root: t.Final[Path]
    """The root directory of the job."""

    def __init__(self, root_directory: Path) -> None:
        """Initialize the job file system.

        Parameters
        ----------
        root_directory : Path
            The root directory that contains all job byproducts.
        """
        self._root = root_directory.expanduser().resolve()

    def _dir_set(self) -> set[Path]:
        """Return the complete set of directories for the job.

        Returns
        -------
        set[Path]
        """
        return {
            self.input_dir,
            self.run_dir,
            self.tasks_dir,
            self.logs_dir,
            self.output_dir,
        }

    @property
    def root_dir(self) -> Path:
        """The root directory containing all job outputs.

        Returns
        -------
        Path
        """
        return self._root

    @property
    def input_dir(self) -> Path:
        """The directory for job inputs, such as datasets, code repositories, and
        runtime configuration.
        """
        return self.root_dir / self._INPUT_NAME

    @property
    def run_dir(self) -> Path:
        """The directory for job work items, such as shell scripts generated by the
        system.
        """
        return self.root_dir / self._RUN_NAME

    @property
    def tasks_dir(self) -> Path:
        """The directory for subtasks of a job, such as automatic system tasks
        or those generated via transformations of the inputs.
        """
        return self.root_dir / self._TASKS_NAME

    @property
    def logs_dir(self) -> Path:
        """The directory for log files created during the job."""
        return self.root_dir / self._LOGS_NAME

    @property
    def output_dir(self) -> Path:
        """The directory for writing any outputs from the job."""
        return self.root_dir / self._OUTPUT_NAME

    def prepare(self) -> None:
        """Construct the directory tree for the job."""
        for task_dir in self._dir_set():
            task_dir.mkdir(parents=True, exist_ok=True)
            self.log.debug("Created `%s` directory `%s`", task_dir.name, task_dir)

    def clear(self) -> None:
        """Ensure the job's working directories are empty."""
        if not self.root_dir.exists():
            return

        msg = f"Emptying working directories for job `{self.root_dir.name}`"
        self.log.debug(msg)

        for directory in [
            self.input_dir,
            self.run_dir,
            self.tasks_dir,
            self.logs_dir,
            self.output_dir,
        ]:
            if directory.exists():
                shutil.rmtree(directory)
            directory.mkdir(parents=True)

    def _refuse_unclearable(self, directories: Sequence[Path]) -> None:
        """Refuse to clear when a directory to be removed cannot be cleared safely.

        Parameters
        ----------
        directories : Sequence[Path]
            The directories a `clear` is about to remove or empty.

        Raises
        ------
        CstarExpectationFailed
            If one is a symbolic link or exists but is not a directory.
        """
        # the root is resolved, so only these can lead the removal elsewhere
        for directory in directories:
            if directory.is_symlink():
                msg = (
                    f"{directory} is a link to {os.readlink(directory)}, and "
                    "C-Star does not clear a linked directory. Remove the link "
                    "(or empty its target yourself) and run again."
                )
                raise CstarExpectationFailed(msg)
            if directory.exists() and not directory.is_dir():
                msg = (
                    f"{directory} is not a directory, so C-Star cannot clear it. "
                    "Move it aside and run again."
                )
                raise CstarExpectationFailed(msg)

    def clear_prior(self) -> None:
        """Ensure the job's working directories are empty."""
        if not self.root_dir.exists():
            return

        msg = f"Emptying working directories of outputs for previous run of `{self.root_dir.name}`"
        self.log.debug(msg)

        for directory in [
            self.input_dir,
            self.logs_dir,
            self.output_dir,
        ]:
            if directory.exists():
                shutil.rmtree(directory)
            directory.mkdir(parents=True)

    def get_subtask_manager(self, task_name: str) -> t.Self:
        """Create a JobFileSystemManager instance with a root directory
        configured for a subtask.

        Parameters
        ----------
        task_name : str
            The subtask name

        Returns
        -------
        JobFileSystemManager
            A file system manager with a root directory relative to this instance.
        """
        task_dir = self.tasks_dir / slugify(task_name)
        return self.__class__(task_dir)

    def __getstate__(self) -> dict[str, str]:
        """Return the state of the object."""
        return {"_root": self._root.as_posix()}

    def __setstate__(self, state: dict[str, str]) -> None:
        """Restore the object from a pickle."""
        self.__dict__.update({"_root": Path(state["_root"])})


class StateDirectoryManager:
    """Manage the system file system."""

    _RUN_STATE_NAME: t.ClassVar[t.Literal["run_state"]] = "run_state"
    """The name of the directory where run-state files are written."""

    _RUN_TRACKING_NAME: t.ClassVar[t.Literal["run_tracking"]] = "run_tracking"
    """The name of the directory where run-tracking files are written."""

    _USER_VIEW_NAME: t.ClassVar[t.Literal["gathered_output"]] = "gathered_output"
    """The name of the directory where an aggregated user view of outputs is created."""

    _BLUEPRINT_RUNS_NAME: t.ClassVar[t.Literal["blueprint_runs"]] = "blueprint_runs"
    """The name of the data-home directory holding blueprint runs made outside a workplan."""

    _WORKPLAN_RUNS_NAME: t.ClassVar[t.Literal["workplan_runs"]] = "workplan_runs"
    """The name of the data-home directory holding workplan runs."""

    _COMPOSED_WORKPLANS_NAME: t.ClassVar[t.Literal["composed_workplans"]] = (
        "composed_workplans"
    )
    """The name of the state-home directory holding the workplans composed around single blueprints."""

    @classmethod
    def root_dir(cls) -> Path:
        """The root directory containing all job outputs.

        Returns
        -------
        Path
        """
        return DirectoryManager.state_home()

    @classmethod
    def run_state_dir(cls, *, run_id: str | None = None) -> Path:
        """The directory for run-state files.

        The result is a _run-specific_ directory that varies
        based on the current value of environment variables.

        Returns
        -------
        Path
        """
        run_id = run_id or get_env_item(ENV_CSTAR_RUNID).value
        return cls.root_dir() / cls._RUN_STATE_NAME / run_id

    @classmethod
    def tracking_dir(cls) -> Path:
        """The directory for run-tracking files.

        The result is a _non-run-specific_ directory.

        Returns
        -------
        Path
        """
        root = cls.root_dir()
        return root / cls._RUN_TRACKING_NAME

    @classmethod
    def workplan_runs_dir(cls) -> Path:
        """The data-home directory holding the workplan runs.

        ``<data home>/workplan_runs``; each run is a directory of its run-id.

        Returns
        -------
        Path
        """
        return DirectoryManager.data_home() / cls._WORKPLAN_RUNS_NAME

    @classmethod
    def composed_workplans_dir(cls) -> Path:
        """The state-home directory holding the workplans composed around single blueprints.

        ``<state home>/composed_workplans``; each blueprint's workplan is a file in
        a directory of its own, so it never lands beside the blueprint.

        Returns
        -------
        Path
        """
        return cls.root_dir() / cls._COMPOSED_WORKPLANS_NAME

    @classmethod
    def blueprint_runs_dir(cls) -> Path:
        """The data-home directory holding the blueprint runs made outside a workplan.

        ``<data home>/blueprint_runs``; each run is a directory of its name
        under the directory of its application.

        Returns
        -------
        Path
        """
        return DirectoryManager.data_home() / cls._BLUEPRINT_RUNS_NAME

    @classmethod
    def data_dir(cls, run_id: str | None = None) -> Path:
        """The directory for data files used by a run.

        The result is a _run-specific_ directory,
        ``<data home>/workplan_runs/<run id>``. A run started before that
        layout keeps its ``<data home>/<run id>`` root, so re-running or
        resuming it finds the steps where they ran.

        Returns
        -------
        Path
        """
        data_home = DirectoryManager.data_home()
        run_id = run_id or get_env_item(ENV_CSTAR_RUNID).value
        run_dir = cls.workplan_runs_dir() / run_id

        legacy_dir = data_home / run_id
        if not run_dir.exists() and JobFileSystemManager(legacy_dir).tasks_dir.is_dir():
            log.debug(
                "Using run directory %s, which predates the %s/ layout",
                legacy_dir,
                cls._WORKPLAN_RUNS_NAME,
            )
            return legacy_dir

        return run_dir

    @classmethod
    def blueprint_run_dir(cls, application: str, name: str) -> Path:
        """The default working directory of a blueprint run outside a workplan.

        ``<data home>/blueprint_runs/<application>/<name>``: where a blueprint
        that declares no ``working_dir`` is executed from. The application
        segment keeps a producer and the blueprint it emits apart when they
        share a name (forge and its ``ucla_roms`` blueprint). A run made under
        an earlier name of the application keeps its directory there, so
        resuming or continuing it finds the earlier attempt.

        Parameters
        ----------
        application : str
            The application the blueprint runs, under its current or an
            earlier name.
        name : str
            The blueprint name, slugified for use as a directory name.

        Returns
        -------
        Path
        """
        application = canonical_application(application)
        runs_dir = cls.blueprint_runs_dir()
        slug = slugify(name)
        run_dir = runs_dir / application / slug
        if run_dir.exists():
            return run_dir

        for legacy in legacy_names(application):
            legacy_dir = runs_dir / legacy / slug
            if legacy_dir.is_dir():
                log.debug(
                    "Using run directory %s, which predates the %s name",
                    legacy_dir,
                    application,
                )
                return legacy_dir

        return run_dir

    @classmethod
    def user_dir(cls, run_id: str | None = None) -> Path:
        """The directory containing a user-view of assets created during a run.

        The result is a _run-specific_ directory.

        Returns
        -------
        Path
        """
        run_id = run_id or get_env_item(ENV_CSTAR_RUNID).value
        return cls.user_view_dir(cls.data_dir(run_id))

    @classmethod
    def user_view_dir(cls, run_root: Path) -> Path:
        """The user-view directory (`gathered_output`) inside a run directory.

        Parameters
        ----------
        run_root : Path
            The run directory.

        Returns
        -------
        Path
        """
        return run_root / cls._USER_VIEW_NAME


def is_remote_resource(uri: str) -> bool:
    """Determine if the supplied string contains a local or remote path.

    Parameters
    ----------
    path : str
        The string to be tested

    Returns
    -------
    bool

    Raises
    ------
    ValueError
        If an empty URI is received.
    """
    uri = uri.strip()
    if not uri:
        raise ValueError("Invalid resource URI received")

    remote_schemes = {"http", "https", "smb", "ftp", "sftp", "s3"}
    split_url = urlsplit(uri.casefold())
    return split_url.scheme in remote_schemes


def write_local_copy(url: str, directory: Path) -> Path:
    """Copy a remote resource to a local file.

    Returns
    -------
    Path
        The local path where the remote resource was copied

    Raises
    ------
    ValueError
        If an empty URL is received.
    FileNotFoundError
        If the remote URL cannot be retrieved (error status, timeout, or
        connection failure).
    """
    url = url.strip()
    if not url:
        raise ValueError("Invalid resource URI received")

    parsed_url = urlsplit(url)
    resource_path = Path(parsed_url.path)
    resource_name = resource_path.name
    http_ok: t.Final[int] = 200

    try:
        get_request = request("GET", url, timeout=10.0)
    except RequestException as ex:
        msg = f"Unable to retrieve remote file ({type(ex).__name__})"
        raise FileNotFoundError(errno.ENOENT, msg, url) from ex
    if get_request.status_code != http_ok:
        msg = "Unable to retrieve remote file"
        raise FileNotFoundError(errno.ENOENT, msg, url)

    local_path = directory / resource_name
    local_path.write_text(get_request.text)

    return local_path.expanduser().resolve()


@contextmanager
def local_copy(uri: str) -> Generator[Path, None, None]:
    """Context manager used to create a local copy of a remote resource.

    When the uri references a local resource, it is used without being copied.

    Parameters
    ----------
    uri : str
        The resource URI

    Returns
    -------
    Path
        A path to a local copy of the resource
    """
    if is_remote_resource(uri):
        with TemporaryDirectory(delete=False) as tmp_dir:
            bp_path = write_local_copy(uri, Path(tmp_dir))
            yield bp_path
    else:
        bp_path = Path(uri).expanduser().resolve()
        if not bp_path.exists():
            msg = f"File not found at path: {bp_path}"
            raise FileNotFoundError(errno.ENOENT, msg, bp_path)
        yield bp_path


@asynccontextmanager
async def local_copy_async(uri: str) -> AsyncGenerator[Path, None]:
    """Asynchronous context manager used to create a local copy of a remote resource.

    When the uri references a local resource, it is used without being copied.

    Parameters
    ----------
    uri_or_path : str
        The resource URI

    Returns
    -------
    Path
        A path to a local copy of the resource
    """
    sync_local_copy = local_copy(uri)
    resource_path = await asyncio.to_thread(sync_local_copy.__enter__)

    try:
        yield resource_path
    finally:
        exc_type, exc_val, exc_tb = sys.exc_info()
        await asyncio.to_thread(sync_local_copy.__exit__, exc_type, exc_val, exc_tb)


def remove_files(file_dir: Path, wildcard_pattern: str) -> bool:
    """Removes files in the input dir matching the wildcard pattern.

    Parameters
    ----------
    file_dir: directory in which to search for and remove matching files
    wildcard_pattern: the glob pattern to match files against

    Returns
    -------
    True if any files were removed, False otherwise

    Raises
    ------
    ValueError
        If the provided search path is not a directory.
    """
    log.debug(f"Removing files matching wildcard pattern {wildcard_pattern}...")
    if not file_dir.exists():
        log.trace(f"Directory {str(file_dir)!r} does not exist; skipping deletion.")
        return False

    if file_dir.is_file():
        msg = f"Directory is required. Received file path: {file_dir}"
        raise ValueError(msg)

    removed = False
    for p in file_dir.glob(wildcard_pattern):
        if p.is_file():
            p.unlink()
        elif p.is_dir():
            shutil.rmtree(p)
        removed = True

    return removed


UNKNOWN_SIZE: t.Final[int] = -1
"""Sentinel value for a disk-usage measurement that was not taken or failed."""


async def _du_mb(path: Path) -> int:
    """Return the disk usage of a path in MB via `du -sm`.

    Parameters
    ----------
    path : Path
        The file or directory to measure.

    Returns
    -------
    int
        The size in MB, or `UNKNOWN_SIZE` when `du` produces no parseable total.
    """
    # _run_cmd logs and returns "" on a non-zero exit rather than raising
    result = await asyncio.to_thread(_run_cmd, f"du -sm {shlex.quote(str(path))}")

    try:
        return int(result.split()[0])
    except (ValueError, IndexError):
        return UNKNOWN_SIZE


async def step_disk_usage(step_root: Path) -> int:
    """Measure the disk usage of a single step's own directory tree.

    Nested sub-steps live under `JobFileSystemManager._TASKS_NAME` and are
    measured independently, so that subtree is subtracted here to avoid
    double-counting.

    Parameters
    ----------
    step_root : Path
        The root directory of the step.

    Returns
    -------
    int
        The size of the step's directory in MB, excluding nested sub-steps;
        0 when the directory does not exist; `UNKNOWN_SIZE` when the
        measurement fails.
    """
    tasks_dir = step_root / JobFileSystemManager._TASKS_NAME

    try:
        if not step_root.is_dir():
            return 0
        has_nested = tasks_dir.is_dir()
    except OSError:
        return UNKNOWN_SIZE

    total = await _du_mb(step_root)
    if total < 0 or not has_nested:
        return total

    nested = await _du_mb(tasks_dir)
    return UNKNOWN_SIZE if nested < 0 else max(total - nested, 0)


def symlink_relative(link: Path, target: Path, *, within: Path | None = None) -> None:
    """Create `link` pointing at `target` with a relative link text.

    The link text is `target` relative to the directory holding `link`, so the
    pair keeps working after the tree containing both is copied or moved as a
    unit. Both are measured from where they physically are (symlinked
    directories on either path are resolved, the final component of `target` is
    not), since the kernel resolves `..` in link text physically. Parent
    directories of `link` are created as needed.

    Parameters
    ----------
    link : Path
        The symlink to create.
    target : Path
        The file or directory the link should point at.
    within : Path | None
        When given, the link is relative only if both `link` and `target` lie
        inside this directory, the tree that moves as a unit. Otherwise it is
        absolute: a chain of `..` that climbs out of one tree and into another
        breaks as soon as only one of the two moves, while an absolute path keeps
        naming the file where it still is.
    """
    link.parent.mkdir(parents=True, exist_ok=True)
    physical_link = link.parent.resolve() / link.name
    physical_target = target.parent.resolve() / target.name
    if within is not None:
        root = within.resolve()
        if not (
            physical_link.is_relative_to(root) and physical_target.is_relative_to(root)
        ):
            link.symlink_to(physical_target)
            return

    link.symlink_to(Path(os.path.relpath(physical_target, physical_link.parent)))


def rotate_file(path: Path) -> Path | None:
    """Rotate an existing file out of the way, logrotate-style.

    If `path` exists, it is renamed to the lowest-numbered unused
    `<name>.<i>` sibling (starting at `.1`), so a fresh file can be written
    at `path` without discarding the previous attempt's content.

    Parameters
    ----------
    path : Path
        The file to rotate out of the way.

    Returns
    -------
    Path | None
        The path the existing file was renamed to, or `None` when `path`
        did not exist and nothing was rotated.
    """
    if not path.exists():
        return None

    i = 1
    rotated = path.with_name(f"{path.name}.{i}")
    while rotated.exists():
        i += 1
        rotated = path.with_name(f"{path.name}.{i}")

    path.rename(rotated)
    log.debug("Rotated existing file `%s` to `%s`", path, rotated)
    return rotated


def get_backup_path(path: Path, backup_ext: str = ".bak") -> Path:
    """Identify a unique backup path for the input.

    Adds `.bak` on first execution and appends `.bak.<i>` for each subsequent
    backup to ensure the original is never lost.

    Parameters
    ----------
    path : Path
        The source path
    backup_ext : str
        An extension differentiating the backup files from the source file.

    Returns
    -------
    Path
    """
    if not backup_ext.startswith("."):
        # ensure a new extension is always added
        backup_ext = f".{backup_ext}"

    suffix = f"{path.suffix}{backup_ext}"
    backup_path = path.with_suffix(suffix)
    i = 1
    while backup_path.exists():
        suffix = f"{path.suffix}{backup_ext}.{i:03d}"
        backup_path = path.with_suffix(suffix)
        i += 1
    return backup_path


def write_bytes_atomic(path: Path, data: bytes, *, sync: bool = True) -> None:
    """Replace the file at `path` with `data`, or leave it exactly as it was.

    The data is written, flushed and (unless `sync` is `False`) synced to a
    temporary file beside the target, given the target's permissions (or the umask
    default for a new file), and renamed over it. A failure at any point, such as a
    full disk, leaves the original intact and removes the temporary file. A
    symlink at `path` keeps its link: its target is replaced. The target becomes a
    new inode, so hard links to it, its ownership and its extended attributes are
    not preserved.

    Parameters
    ----------
    path : Path
        The file to write; its parent directories are created.
    data : bytes
        The new content.
    sync : bool
        Whether to fsync the temporary file before the rename. When `False` the
        rename is still atomic, but a crash within the OS flush window can lose
        the content: pass `False` for files rewritten on every state change.
    """
    target = path.resolve()
    target.parent.mkdir(parents=True, exist_ok=True)
    mode = stat.S_IMODE(target.stat().st_mode) if target.exists() else None

    # The kernel applies the umask to the creation mode atomically, so a new file
    # needs no process-global umask toggle.
    temp = target.parent / f".{target.name}.{uuid.uuid4().hex}.tmp"
    fd = os.open(temp, os.O_WRONLY | os.O_CREAT | os.O_EXCL, 0o666)
    try:
        with os.fdopen(fd, "wb") as handle:
            handle.write(data)
            handle.flush()
            if sync:
                os.fsync(handle.fileno())
        if mode is not None:
            os.chmod(temp, mode)
        os.replace(temp, target)
    except BaseException:
        temp.unlink(missing_ok=True)
        raise


def write_text_atomic(
    path: Path, text: str, *, encoding: str = "utf-8", sync: bool = True
) -> None:
    """Replace the file at `path` with `text`, or leave it exactly as it was.

    Encodes the text and delegates to `write_bytes_atomic`, which documents the
    guarantees.

    Parameters
    ----------
    path : Path
        The file to write; its parent directories are created.
    text : str
        The new content.
    encoding : str
        The codec used to encode `text`.
    sync : bool
        Whether to fsync before the rename; see `write_bytes_atomic`.
    """
    write_bytes_atomic(path, text.encode(encoding), sync=sync)


LOCK_FIRST_RETRY: t.Final[float] = 0.05
"""Longest first pause before trying again to take a lock that has a timeout.

Each later pause may be twice as long, and each is jittered down by up to half.
"""

LOCK_POLL_INTERVAL: t.Final[float] = 5.0
"""Longest pause between attempts to take a lock that has a timeout."""

LOCK_LOG_DELAY: t.Final[float] = 5.0
"""Seconds a wait for a lock that has a timeout lasts before it is logged."""

LOCK_LOG_INTERVAL: t.Final[float] = 60.0
"""Seconds between the messages logged while waiting for a lock that has a timeout."""

_ENOTSUPP: t.Final[int] = 524
"""Linux's internal "operation not supported" code, which `errno` has no name for.

`flock` on the DVS mounts of Perlmutter compute nodes (`$HOME`, `/global/cfs`)
fails with it.
"""

_FLOCK_UNSUPPORTED_ERRNOS: t.Final[frozenset[int]] = frozenset(
    {
        errno.ENOLCK,
        errno.EOPNOTSUPP,
        errno.ENOTSUP,
        errno.ENOSYS,
        errno.EINVAL,
        _ENOTSUPP,
    }
)
"""`flock` errors meaning the file system cannot lock, rather than that the call failed."""

_THREAD_LOCKS: dict[Path, threading.Lock] = {}
"""One lock per lock file, so this process's threads take turns where `flock` cannot."""

_UNLOCKED_DIRS: set[Path] = set()
"""Directories already reported as unable to lock, so each is warned about once."""

_REGISTRY_GUARD = threading.Lock()
"""Guards `_THREAD_LOCKS` and `_UNLOCKED_DIRS`."""


class LockTimeoutError(TimeoutError):
    """Another holder still had a lock when the caller's timeout ran out.

    Attributes
    ----------
    holder : str
        A short description of the holder from the lock file's record (see
        `locked`), which may run to two sentences, or empty when the file has
        no valid record. It is a hint only: the record may be out of date.
    """

    def __init__(self, message: str, holder: str = "") -> None:
        super().__init__(message)
        self.holder = holder


class LockUnsupportedError(OSError):
    """The file system holding a lock file does not support `flock`."""


_HOLDER_READ_LIMIT: t.Final[int] = 4096
"""Most bytes of a lock file read as its holder record."""

_HOLDER_COMMAND_LIMIT: t.Final[int] = 80
"""Most characters of the command a holder record names."""

_HOLDER_TIME_FORMAT: t.Final[str] = "%Y-%m-%dT%H:%M:%SZ"
"""How a holder record writes the time the lock was taken (UTC)."""

_PID_REUSE_SLACK: t.Final[float] = 60.0
"""Seconds a process may start after a record's time before it is a reused PID.

psutil derives a process's start time from the boot time, which moves when the
wall clock is stepped (common on freshly booted compute nodes), so a tight slack
could call a live holder exited; a PID reused within a minute of the record is
rare.
"""


@dataclass(frozen=True)
class _LockHolder:
    """The record an exclusive holder leaves in its lock file, as one JSON line.

    Attributes
    ----------
    host : str
        The holder's host name.
    pid : int
        The holder's process id.
    since : datetime
        When the holder took the lock (timezone-aware).
    command : str
        A short label for the holder's command line.
    job : str
        The holder's SLURM or PBS job id; empty outside a job.
    """

    host: str
    pid: int
    since: datetime
    command: str = ""
    job: str = ""

    @classmethod
    def current(cls) -> "_LockHolder":
        """Describe this process."""
        words = [Path(sys.argv[0]).name, *sys.argv[1:3]] if sys.argv else []
        command = " ".join(w for w in words if w)[:_HOLDER_COMMAND_LIMIT]
        return cls(
            host=socket.gethostname(),
            pid=os.getpid(),
            since=datetime.now(UTC),
            command=command,
            job=scheduler_job_id(os.environ),
        )

    def to_line(self) -> bytes:
        """Encode the record as one newline-terminated JSON line."""
        record = {
            "host": self.host,
            "pid": self.pid,
            "since": self.since.strftime(_HOLDER_TIME_FORMAT),
            "command": self.command,
            "job": self.job,
        }
        return (json.dumps(record, separators=(",", ":")) + "\n").encode()

    @classmethod
    def from_line(cls, line: str) -> "_LockHolder | None":
        """Decode a record; return `None`, never raise, if it is not a valid one."""
        try:
            return cls._decode(line)
        except (ValueError, TypeError):
            return None

    @classmethod
    def _decode(cls, line: str) -> "_LockHolder | None":
        record = json.loads(line)
        if not isinstance(record, dict):
            return None
        host, pid, since = record.get("host"), record.get("pid"), record.get("since")
        command, job = record.get("command", ""), record.get("job", "")
        if not (isinstance(host, str) and host and isinstance(since, str)):
            return None
        if not isinstance(pid, int) or isinstance(pid, bool) or pid <= 0:
            return None
        if not (isinstance(command, str) and isinstance(job, str)):
            return None
        # these go into a log line, and a hostname or job id is plain text
        if not (host.isprintable() and job.isprintable()):
            return None
        when = datetime.fromisoformat(since)
        if when.tzinfo is None:
            when = when.replace(tzinfo=UTC)
        return cls(host, pid, when, command, job)


def _read_holder(path: Path) -> _LockHolder | None:
    """Read the holder record from the lock file at `path`, if it has a valid one.

    Parameters
    ----------
    path : Path
        The lock file.

    Returns
    -------
    _LockHolder | None
        The record, or `None` if the file is missing, empty or not a record.
    """
    try:
        with path.open("rb") as f:
            raw = f.read(_HOLDER_READ_LIMIT)
        return _LockHolder.from_line(raw.decode().split("\n", 1)[0])
    except Exception as ex:
        log.debug("No holder record in the lock file %s: %s", path, ex)
        return None


def _describe_holder(path: Path) -> str:
    """Describe the holder of the lock file at `path`, in at most two sentences.

    Parameters
    ----------
    path : Path
        The lock file.

    Returns
    -------
    str
        What the file's holder record says and how to check it; empty when the
        file has no valid record.
    """
    holder = _read_holder(path)
    if holder is None:
        return ""

    try:
        taken = holder.since.astimezone(UTC).strftime("%Y-%m-%d %H:%M UTC")
        # json.dumps quotes the command and escapes any control characters in it
        label = f" for {json.dumps(holder.command)}" if holder.command else ""
        pid = holder.pid
        if holder.host != socket.gethostname():
            where = f"{holder.host} (job {holder.job})" if holder.job else holder.host
            ended = (
                "that job has ended"
                if holder.job
                else f"`ps -p {pid}` on {holder.host} shows nothing"
            )
            # name the live-holder reading first: taking the other one for
            # granted is how a lock file gets removed while it is still held
            return (
                f"The lock file names PID {pid} on {where}, which took it at "
                f"{taken}{label} (a hint, not proof). If {ended}, the record is "
                "out of date: another process holds the lock "
                f"(`lsof {shlex.quote(str(path))}` lists any on this host), or an "
                "NFS server still keeps one for a node that went away."
            )

        running = psutil.pid_exists(pid)
        if running:
            try:
                started = psutil.Process(pid).create_time()
                running = started <= holder.since.timestamp() + _PID_REUSE_SLACK
            except psutil.NoSuchProcess:
                running = False
            except psutil.Error:
                pass  # it exists; its start time is out of reach
        said = (
            f"The lock file names PID {pid} on this host, which took it at "
            f"{taken}{label}"
        )
        if running:
            return f"{said} (a hint, not proof; `ps -p {pid}` shows that process)."
        return (
            f"{said}, but that process has exited, so the record is out of date. "
            f"`lsof {shlex.quote(str(path))}` shows what holds the lock, perhaps "
            "a process it started."
        )
    except Exception as ex:
        log.debug("Could not describe the holder of %s: %s", path, ex)
        return ""


def _write_holder(lock_file: t.IO[str]) -> None:
    """Record this process in `lock_file`, which it holds exclusively; never raises.

    Parameters
    ----------
    lock_file : IO[str]
        The open lock file, opened for appending. The write lands at its start
        because the file was just emptied (append mode writes at the end).
    """
    try:
        fd = lock_file.fileno()
        os.ftruncate(fd, 0)
        os.write(fd, _LockHolder.current().to_line())
        # a waiter on another NFS client sees the bytes only once the server has them
        os.fsync(fd)
    except Exception as ex:
        log.debug("Could not record the holder in %s: %s", lock_file.name, ex)


def _clear_holder(lock_file: t.IO[str]) -> None:
    """Empty `lock_file` before its lock is released; never raises.

    Parameters
    ----------
    lock_file : IO[str]
        The open lock file, held exclusively.
    """
    try:
        os.ftruncate(lock_file.fileno(), 0)
    except Exception as ex:
        log.debug("Could not clear the holder record in %s: %s", lock_file.name, ex)


def _flock(lock_file: t.IO[str], path: Path, operation: int) -> None:
    """Apply a `flock` operation, naming a file system that cannot lock.

    Parameters
    ----------
    lock_file : IO[str]
        The open lock file.
    path : Path
        The lock file's path, for the error message.
    operation : int
        The `fcntl.LOCK_*` flags.

    Raises
    ------
    LockUnsupportedError
        If the file system does not support `flock`.
    """
    try:
        fcntl.flock(lock_file, operation)
    except OSError as ex:
        if ex.errno in _FLOCK_UNSUPPORTED_ERRNOS:
            msg = f"Cannot lock {path}: {ex.strerror}"
            raise LockUnsupportedError(ex.errno, msg) from ex
        raise


def _acquire(
    lock_file: t.IO[str], path: Path, timeout: float | None, *, shared: bool = False
) -> None:
    """Take a `flock` on `lock_file`, waiting up to `timeout` seconds.

    Parameters
    ----------
    lock_file : IO[str]
        The open lock file.
    path : Path
        The lock file's path, for messages.
    timeout : float | None
        Seconds to wait for another holder to release the lock; `None` waits as
        long as it takes.
    shared : bool
        Take a shared lock, which other shared holders may hold at once, instead
        of an exclusive one.

    Raises
    ------
    LockTimeoutError
        If another holder still has the lock after `timeout` seconds; its
        `holder` names who the lock file's record says holds it.
    LockUnsupportedError
        If the file system does not support `flock`.
    """
    mode = fcntl.LOCK_SH if shared else fcntl.LOCK_EX
    if timeout is None:
        _flock(lock_file, path, mode)
        return

    start = time.monotonic()
    # a short wait passes quietly: the message goes to stdout, beside the output
    # of commands like `cstar run show --format json`
    next_log = start + LOCK_LOG_DELAY
    pause = min(LOCK_FIRST_RETRY, LOCK_POLL_INTERVAL)
    while True:
        try:
            _flock(lock_file, path, mode | fcntl.LOCK_NB)
            return
        except BlockingIOError:
            pass

        now = time.monotonic()
        waited = now - start
        if waited >= timeout:
            holder = _describe_holder(path)
            msg = f"Another holder kept the lock at {path} for {waited:.0f} s"
            # no closing full stop, as before: callers embed the message mid-sentence
            text = f"{msg}. {holder.rstrip('.')}" if holder else msg
            raise LockTimeoutError(text, holder)
        if now >= next_log:
            holder = _describe_holder(path)
            log.info(
                "Waiting for the lock at %s (%.0f s so far, giving up after %.0f s)%s",
                path,
                waited,
                timeout,
                f". {holder}" if holder else "",
            )
            next_log = now + LOCK_LOG_INTERVAL
        # most holders keep a lock for milliseconds, so try again soon; the
        # jitter keeps waiters that queued together from retrying together
        time.sleep(min(pause * random.uniform(0.5, 1.0), timeout - waited))
        pause = min(2 * pause, LOCK_POLL_INTERVAL)


@contextmanager
def locked(
    path: Path, *, timeout: float | None = None, shared: bool = False
) -> Iterator[None]:
    """Hold an exclusive (or shared) `flock` on the file at `path`.

    The lock file and its parent directories are created as needed and left in
    place afterwards. The lock belongs to the open file, so it serializes threads
    as well as processes, and the kernel releases it if the holder dies. A shared
    lock admits other shared holders and keeps out an exclusive one: readers of a
    file hold it while a writer waits.

    An exclusive holder also writes one line of JSON into the lock file (its host,
    PID, start time, command and scheduler job) and empties the file before it
    releases the lock, so a process that waits can say who holds it. The record
    is a hint only (a killed holder leaves its line behind), which is why the
    lock file must be dedicated to locking: its content is the record. Shared
    holders write nothing. Writing or clearing the record never fails the lock.

    Without a `timeout` the call blocks until the lock is free. With one, it tries
    again after a pause of up to `LOCK_FIRST_RETRY` seconds, doubling the pause
    up to `LOCK_POLL_INTERVAL`, and logs that it is waiting at the first refusal
    after `LOCK_LOG_DELAY` seconds and every `LOCK_LOG_INTERVAL` seconds after
    that.

    Parameters
    ----------
    path : Path
        The lock file.
    timeout : float | None
        Seconds to wait for another holder to release the lock; `None` waits as
        long as it takes.
    shared : bool
        Take a shared lock instead of an exclusive one.

    Yields
    ------
    None
        While the lock is held.

    Raises
    ------
    LockTimeoutError
        If another holder still has the lock after `timeout` seconds; its
        `holder` names who the lock file's record says holds it.
    LockUnsupportedError
        If the file system holding `path` does not support `flock`.
    """
    path.parent.mkdir(parents=True, exist_ok=True)
    # append mode: opening must not truncate a file another process may hold
    with path.open("a") as lock_file:
        _acquire(lock_file, path, timeout, shared=shared)
        try:
            if not shared:
                _write_holder(lock_file)
            yield
        finally:
            try:
                if not shared:
                    _clear_holder(lock_file)
            finally:
                fcntl.flock(lock_file, fcntl.LOCK_UN)


def _thread_lock(path: Path) -> threading.Lock:
    """Return this process's thread lock for the lock file at `path`.

    Parameters
    ----------
    path : Path
        The lock file.

    Returns
    -------
    threading.Lock
    """
    with _REGISTRY_GUARD:
        return _THREAD_LOCKS.setdefault(path.absolute(), threading.Lock())


def _warn_unlocked(ex: LockUnsupportedError, path: Path) -> None:
    """Report that a lock is not held, at warning level once per directory.

    Parameters
    ----------
    ex : LockUnsupportedError
        The refusal.
    path : Path
        The lock file.
    """
    directory = path.parent.absolute()
    with _REGISTRY_GUARD:
        first = directory not in _UNLOCKED_DIRS
        _UNLOCKED_DIRS.add(directory)

    msg = (
        f"File locking is not supported in {directory} ({ex.strerror}); carrying "
        "on without the lock, so other processes writing there are not kept out"
    )
    if first:
        log.warning(msg)
    else:
        log.debug(msg)


@contextmanager
def locked_if_supported(path: Path, *, timeout: float) -> Iterator[bool]:
    """Hold an exclusive lock on the file at `path` where the file system can.

    This process's threads always take turns. Other processes are kept out by
    `flock`, as in `locked`, where the file system supports it. Where it does
    not (the DVS mounts of Perlmutter compute nodes) the caller carries on
    without that lock, and a warning says so the first time for each directory.

    Parameters
    ----------
    path : Path
        The lock file.
    timeout : float
        Seconds to wait, in all, for other threads and processes to release the
        lock.

    Yields
    ------
    bool
        Whether other processes are kept out.

    Raises
    ------
    LockTimeoutError
        If another holder still has the lock after `timeout` seconds.
    """
    timeout = max(0.0, timeout)
    deadline = time.monotonic() + timeout
    thread_lock = _thread_lock(path)
    if not thread_lock.acquire(timeout=timeout):
        msg = f"Another thread kept the lock at {path} for {timeout:.0f} s"
        raise LockTimeoutError(msg)

    try:
        path.parent.mkdir(parents=True, exist_ok=True)
        with path.open("a") as lock_file:
            try:
                _acquire(lock_file, path, max(0.0, deadline - time.monotonic()))
                held = True
            except LockUnsupportedError as ex:
                _warn_unlocked(ex, path)
                held = False

            try:
                yield held
            finally:
                if held:
                    fcntl.flock(lock_file, fcntl.LOCK_UN)
    finally:
        thread_lock.release()
