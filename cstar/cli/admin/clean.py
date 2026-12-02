import abc
import asyncio
import shutil
import typing as t
from abc import ABC
from collections.abc import Iterable, Iterator, Sequence
from enum import IntEnum, auto
from pathlib import Path

import typer
from pydantic import BaseModel, Field, PrivateAttr
from rich.console import Console
from rich.prompt import Prompt

from cstar.base.env import ENV_CSTAR_RUNID
from cstar.base.exceptions import CstarError
from cstar.base.log import get_logger
from cstar.cli.common import (
    cb_pipeline,
    exit_on_refused_settings,
    normalize_runid,
    set_env,
)
from cstar.cli.workplan.shared import colored, list_runs
from cstar.entrypoint.utils import (
    ARG_ALL,
    ARG_ALL_CLEAN_HELP,
    ARG_DRY_RUN,
    ARG_RUN_ID,
    ARG_YES,
)
from cstar.execution.file_system import DirectoryManager, StateDirectoryManager
from cstar.orchestration.manifest import RUN_MANIFEST_NAME
from cstar.orchestration.tracking import (
    TrackingRepository,
    WorkplanRun,
    require_writable,
)

log = get_logger(__name__)
app = typer.Typer()
console = Console()

short_help: t.Final[str] = "Clean up leftover data and files written to disk."
help: t.Final[str] = (
    f"{short_help} Pass {ARG_RUN_ID} to remove one run's state and data, or "
    f"{ARG_ALL} to wipe C-Star's directories. WARNING: Removed data is "
    f"unrecoverable; preview with {ARG_DRY_RUN}."
)
yes_help: t.Final[str] = "Remove without asking for confirmation of each item."
run_help: t.Final[str] = "Remove the state and data of this run."


class CleanupStatus(IntEnum):
    """Describes the status of a cleanup action."""

    READY = auto()
    """The cleanup action has not been evaluated."""
    DONE = auto()
    """The cleanup was successfully completed."""
    SKIPPED = auto()
    """The cleanup action was determined to be unnecessary."""
    INCOMPLETE = auto()
    """The cleanup action was not completed successfully."""


class CleanupResult(BaseModel):
    """Describes the result of executing a cleanup action."""

    name: str
    """The name of the action producing the result."""

    ledger: dict[str, tuple[CleanupStatus, str]] = Field(
        default_factory=dict, init=False
    )
    """Mapping from action identifier to a tuple containing the status and,
    if necessary, an error description.
    """

    def record(self, key: str, status: CleanupStatus, error: str | None = None) -> None:
        """Record a cleanup task into the ledger."""
        self.ledger[key] = status, error or ""

    @property
    def status(self) -> CleanupStatus:
        if not self.ledger:
            return CleanupStatus.READY

        statuses = {x[0] for x in self.ledger.values()}
        if {CleanupStatus.INCOMPLETE, CleanupStatus.READY}.intersection(statuses):
            return CleanupStatus.INCOMPLETE

        return CleanupStatus.DONE

    def display(self) -> str:
        details: list[str] = []

        for k, (status, error) in self.ledger.items():
            view = f"{status.name}: {k}"
            if error:
                view = f"{status.name}: {k}\n{error}"
            details.append(view)

        csv = "\n".join(f"* {item}" for item in details)
        return f"{self.name}\n{csv}"


class CleanupAction(BaseModel, ABC):
    """A resource managed by C-Star that can be cleaned up."""

    name: str
    """The user-friendly name of the resource."""
    description: str | None = None
    """An extended description of the resource to display to a user."""
    _results: CleanupResult | None = PrivateAttr(default=None)
    """The results of executing the action."""

    @abc.abstractmethod
    def execute(self) -> CleanupResult:
        """Perform the cleanup behavior for an associated resource.

        Returns
        -------
        `True` if cleanup was completed (or unnecessary), `False` otherwise.
        """
        raise NotImplementedError

    @abc.abstractmethod
    def mitigated(self) -> bool:
        """Return `True` when all underlying assets are not found."""
        raise NotImplementedError

    @property
    @abc.abstractmethod
    def state(self) -> CleanupResult:
        """Return the results of executing the action.

        When the action has not been executed, all tasks are considered READY.
        """
        raise NotImplementedError

    @abc.abstractmethod
    def display(self) -> str: ...


class FileSystemCleanupAction(CleanupAction):
    """A file-system resource managed by C-Star that can be cleaned up."""

    asset_paths: list[Path] = Field(default_factory=list[Path], min_length=1)
    """The paths containing the resources to be cleaned up."""
    keep_paths: list[Path] = Field(default_factory=list[Path])
    """Paths inside the assets that survive the cleanup."""

    def _keeps_in(self, asset: Path) -> list[Path]:
        """Return the keep paths strictly inside an asset."""
        return [k for k in self.keep_paths if k != asset and k.is_relative_to(asset)]

    def _present(self, asset: Path) -> bool:
        """Return `True` when an asset is there to remove.

        A dangling symlink counts, and is unlinked, unless keep paths lie under
        it: a target out of reach cannot be searched for them.
        """
        if asset.exists():
            return True
        return asset.is_symlink() and not self._keeps_in(asset)

    def execute(self) -> CleanupResult:
        """Perform the cleanup behavior for an associated resource.

        Returns
        -------
        `True` if cleanup was completed (or unnecessary), `False` otherwise.
        """
        results = CleanupResult(name=self.name)
        self._results = results

        asset_iter = iter(self.asset_paths)
        while asset := next(asset_iter, None):
            asset_key = str(asset)
            state = asset_key, CleanupStatus.READY, ""
            if not self._present(asset):
                results.record(asset_key, CleanupStatus.SKIPPED, "")
                continue

            asset_type = "directory" if asset.is_dir() else "file"

            try:
                if keeps := self._keeps_in(asset):
                    for child in list(_removable(asset, keeps)):
                        if child.is_dir() and not child.is_symlink():
                            shutil.rmtree(child)
                        else:
                            child.unlink()
                elif asset_type == "directory":
                    shutil.rmtree(asset)
                elif asset_type == "file":
                    asset.unlink()
                state = asset_key, CleanupStatus.DONE, ""
            except Exception:
                msg = f"An error occurred cleaning up {asset_type}: {asset}"
                state = asset_key, CleanupStatus.INCOMPLETE, msg
                log.exception(msg)
            finally:
                results.record(*state)

        self._results = results
        return results

    def mitigated(self) -> bool:
        """Return `True` when all underlying assets are not found or hold only keep paths."""
        return all(
            not self._present(p)
            or (
                bool(keeps := self._keeps_in(p))
                and next(_removable(p, keeps), None) is None
            )
            for p in self.asset_paths
        )

    @property
    def state(self) -> CleanupResult:
        if self._results is None:
            result = CleanupResult(name=self.name)
            for asset in self.asset_paths:
                result.record(str(asset), CleanupStatus.READY, None)
            return result
        return self._results

    def display(self) -> str:
        if self.description:
            header = f"{self.name} ({self.description})"
        else:
            header = f"{self.name}"

        kept = [f"* keeps {k}" for a in self.asset_paths for k in self._keeps_in(a)]

        if len(self.asset_paths) > 1:
            tasks = "\n".join([f"* {p}" for p in self.asset_paths] + kept)
            return f"{header}\n{tasks}"

        if self.asset_paths:
            return "\n".join([header, str(self.asset_paths[0]), *kept])

        return header


def _removable(path: Path, keeps: Sequence[Path]) -> Iterator[Path]:
    """Yield the entries under `path` to remove, sparing keep paths and their ancestors."""
    for child in path.iterdir():
        inside = any(k.is_relative_to(child) for k in keeps)
        if not inside:
            yield child
        elif child not in keeps and not child.is_symlink():
            yield from _removable(child, keeps)


def _named_keep_paths() -> list[tuple[str, Path]]:
    """Return the durable paths that must survive a clean of the data directory, each with its name."""
    # imported lazily: the catalog package pulls in fsspec, which the CLI otherwise avoids
    from cstar.catalog.domain_catalog import user_catalog_root

    keeps = [("the source-data cache", DirectoryManager.source_data_home())]
    try:
        keeps.append(("your catalog", user_catalog_root()))
    except ValueError:  # first CSTAR_CATALOG entry is `local` or a URL
        pass
    return keeps


def _data_keep_paths() -> list[Path]:
    """Return the durable paths that must survive a clean of the data directory."""
    return [path for _, path in _named_keep_paths()]


def get_default_cleanup_actions() -> list[CleanupAction]:
    """Return a list of all available clean-up actions.

    Performing cleanup on these folders is the **nuclear option** and will
    wipe out all stored state.

    Returns
    -------
    list[CleanupAction]
    """
    return list(
        sorted(
            [
                FileSystemCleanupAction(
                    name="C-Star package cache",
                    description="Cached copies of previously retrieved github repositories",
                    asset_paths=[DirectoryManager.cache_home()],
                ),
                FileSystemCleanupAction(
                    name="C-Star state files",
                    description="Internal C-Star state information related to run history.",
                    asset_paths=[
                        DirectoryManager.state_home(),
                    ],
                ),
                FileSystemCleanupAction(
                    name="C-Star Data",
                    description="All datasets and assets created during a run.",
                    asset_paths=[DirectoryManager.data_home()],
                    keep_paths=_data_keep_paths(),
                ),
                FileSystemCleanupAction(
                    name="C-Star configuration",
                    description="Local user-specific C-Star configuration files",
                    asset_paths=[DirectoryManager.config_home()],
                ),
            ],
            key=lambda x: x.name,
        )
    )


def display_groups(displays: Iterable[list[str]], msg: str, color: str) -> None:
    """Display the status of cleanup actions."""
    for group in displays:
        group[0] = f"{colored(msg, color)}: {group[0]}"
        for item in group:
            console.print(item)


async def perform_actions(
    actions: Sequence[CleanupAction], dry_run: bool = False
) -> int:
    """Perform all specified clean-up actions.

    Parameters
    ----------
    actions : Sequence[CleanupAction]
        The cleanup actions that will be processed.
    dry_run : bool
        Display the assets that would be removed without removing them.

    Returns
    -------
    int
        The total number of actions taken
    """
    COLOR_READY: t.Final[str] = "white"
    COLOR_EXECUTED: t.Final[str] = "red"
    msg, color = "Will remove", COLOR_READY

    if not dry_run:
        log.debug(f"Performing {len(actions)} cleanup actions")
        msg, color = "Removed", COLOR_EXECUTED
        pending = {asyncio.Task(asyncio.to_thread(a.execute)) for a in actions}

        while pending:
            done, pending = await asyncio.wait(pending, timeout=0.1)

            displays = (task.result().display().split("\n") for task in done)

            display_groups(displays, msg, color)
    else:
        displays = (a.display().split("\n") for a in actions)

        display_groups(displays, msg, color)

    return sum(len(a.state.ledger) for a in actions)


def actions_filter_prompt(
    available: list[CleanupAction],
    yes: bool,
) -> list[CleanupAction]:
    """Perform interactive action filtering with the user.

    Parameters
    ----------
    available : list[CleanupAction]
        List of the available cleanup actions the user can select.
    yes : bool
        Pass `True` to auto-accept available actions without user interaction.

    Returns
    -------
    list[CleanupAction]
    """
    if not available:
        console.print("No cleanup actions to perform")
        raise typer.Exit(0)

    CHOICE_YES: t.Final[str] = "y"
    CHOICE_NO: t.Final[str] = "n"
    CHOICE_DETAILS: t.Final[str] = "d"

    choices: t.Final[list[str]] = [CHOICE_YES, CHOICE_NO, CHOICE_DETAILS]
    selected: list[CleanupAction] = []

    for action in available:
        prompt = f"Delete {action.name!r}"
        if action.description:
            prompt = f"{prompt} ({action.description})"

        if yes:
            answer = CHOICE_YES
        else:
            answer = Prompt.ask(
                prompt,
                default=CHOICE_NO,
                choices=choices,
                case_sensitive=False,
            )

        if answer == CHOICE_DETAILS:
            console.print(action.display())
            continue
        elif answer == CHOICE_NO:
            console.print(f"\t[yellow]Skipping[/yellow] {action.name!r} deletion")
            continue

        selected.append(action)

    return selected


def runid_callback(_context: typer.Context, run_id: str) -> str:
    """Clean and validate the run-id format.

    Parameters
    ----------
    run_id : str
        The run-id value received from the user

    Returns
    -------
    str
    """
    if run_id and not run_id.strip():
        raise typer.BadParameter(
            "The run-id is blank; give a run-id or omit the option."
        )

    return run_id.strip()


def _keep_data_reason(run: WorkplanRun) -> str:
    """Say why a tracked run's data must not be removed, when it must not.

    Parameters
    ----------
    run : WorkplanRun
        The tracked run.

    Returns
    -------
    str
        The reason, or an empty string when `clean` may remove the run's data.
    """
    try:
        require_writable(run, action="admin clean")
    except CstarError as ex:
        return str(ex)

    project = DirectoryManager.project_runs_home()
    if project is not None and run.output_path.resolve().parent == project.resolve():
        return (
            f"The run directory {run.output_path} is in the project runs area, "
            "which `admin clean` leaves alone; remove it by hand."
        )
    return _not_own_reason(run.output_path, run.run_id)


def _protected_dirs() -> list[tuple[str, Path]]:
    """Return the directories no run's data may be, or hold, each with its name."""
    project_home = DirectoryManager.project_home()
    project_runs = DirectoryManager.project_runs_home()
    named: list[tuple[str, Path | None]] = [
        ("your home directory", Path.home()),
        ("the C-Star data home", DirectoryManager.data_home()),
        ("the C-Star state home", DirectoryManager.state_home()),
        ("the C-Star config home", DirectoryManager.config_home()),
        ("the C-Star cache home", DirectoryManager.cache_home()),
        ("the project home", project_home),
        ("the project runs area", project_runs),
        ("the workplan runs directory", StateDirectoryManager.workplan_runs_dir()),
        ("the blueprint runs directory", StateDirectoryManager.blueprint_runs_dir()),
        *_named_keep_paths(),
    ]
    return [(name, path) for name, path in named if path is not None]


def _not_own_reason(path: Path, run_id: str) -> str:
    """Say why `path` must not be removed as the data of run `run_id`, when it must not.

    A run's data is removed whole, so the directory must be the run's alone.
    It must not be, or hold, a directory C-Star keeps or another tracked run's
    directory, and it must be named for the run or hold a run manifest. A
    record written by an older release can name the output root its runs
    shared (the data home, or a directory such as ``~/cstar``) instead.

    Parameters
    ----------
    path : Path
        The directory that would be removed as the run's data.
    run_id : str
        The run-id the directory is removed for.

    Returns
    -------
    str
        The reason, or an empty string when the directory is the run's own.
    """
    target = path.resolve()
    why = ""
    for name, protected in _protected_dirs():
        kept = protected.resolve()
        if kept.is_relative_to(target):
            why = f"is {name}" if kept == target else f"holds {name} ({kept})"
            break

    if not why:
        for other in TrackingRepository().list_latest_runs_sync():
            other_dir = other.output_path.resolve()
            if other.run_id == run_id or not other_dir.is_relative_to(target):
                continue
            if other_dir == target:
                why = f"is also recorded for run {other.run_id!r}"
            else:
                why = f"holds run {other.run_id!r} ({other_dir})"
            break

    if not why and path.name != run_id and not (path / RUN_MANIFEST_NAME).is_file():
        why = "is not named for the run and holds no run manifest"

    if not why:
        return ""
    return (
        f"The data directory of run {run_id!r}, {path}, {why}, so "
        "`admin clean` leaves it alone and removes only the run's state. Older "
        "releases recorded the output root their runs shared rather than each "
        f"run's directory: look for this run's files in {path / run_id} and "
        f"{path / 'tasks'}, and remove what you no longer need by hand."
    )


def get_run_actions(run_id: str) -> list[CleanupAction]:
    """Create a list of cleanup actions to be performed for a run.

    Parameters
    ----------
    run_id : str
        The run-id value received from the user

    Returns
    -------
    list[CleanupAction]
    """
    rundata_paths: list[Path] = []

    run_repo = TrackingRepository()

    if run := asyncio.run(run_repo.get_workplan_run(run_id)):
        if reason := _keep_data_reason(run):
            console.print(reason, markup=False, soft_wrap=True)
        else:
            rundata_paths.append(run.output_path)
    else:
        # if we can't load a run, check the default data path.
        data_dir = StateDirectoryManager.data_dir(run_id=run_id)
        if not data_dir.exists():
            log.debug(f"Run {run_id!r} not found")
        elif reason := _not_own_reason(data_dir, run_id):
            console.print(reason, markup=False, soft_wrap=True)
        else:
            rundata_paths.append(data_dir)

    runstate_paths = run_repo.removal_paths(run_id)

    # the sentinels outlive the run directory; left behind, a later run of this
    # id would adopt them and report its steps done without running them
    if (sentinels_dir := StateDirectoryManager.run_state_dir(run_id=run_id)).is_dir():
        runstate_paths.append(sentinels_dir)

    actions: list[CleanupAction] = []

    if runstate_paths:
        actions.append(
            FileSystemCleanupAction(
                name=f"{run_id!r} State",
                description="Internal C-Star state information: the run's history and step status.",
                asset_paths=runstate_paths,
            ),
        )
    if rundata_paths:
        actions.append(
            FileSystemCleanupAction(
                name=f"{run_id!r} Data",
                description="All datasets and assets created during a run.",
                asset_paths=rundata_paths,
            ),
        )
    return actions


@app.command(
    name="clean",
    help=help,
    short_help=short_help,
)
def clean(
    context: typer.Context,
    yes: t.Annotated[
        bool,
        typer.Option(
            ARG_YES,
            help=yes_help,
        ),
    ] = False,
    all_: t.Annotated[
        bool,
        typer.Option(
            ARG_ALL,
            help=ARG_ALL_CLEAN_HELP,
        ),
    ] = False,
    run_id: t.Annotated[
        str,
        typer.Option(
            ARG_RUN_ID,
            help=run_help,
            callback=cb_pipeline(
                runid_callback, normalize_runid, set_env(ENV_CSTAR_RUNID)
            ),
            autocompletion=list_runs,
        ),
    ] = "",
    dry_run: t.Annotated[
        bool,
        typer.Option(
            ARG_DRY_RUN,
            help="Enumerate the assets that will be removed without performing any deletions",
        ),
    ] = False,
) -> None:
    """Clean up leftover data and files written to disk.

    Returns
    -------
    None
    """
    if bool(run_id) == all_:
        raise typer.BadParameter(
            f"Give exactly one of {ARG_RUN_ID} <id> (clean one run) or {ARG_ALL} "
            "(wipe the data, state, cache and config directories)."
        )

    exit_on_refused_settings()

    if all_:
        todo = actions_filter_prompt(get_default_cleanup_actions(), yes or dry_run)
    else:
        todo = actions_filter_prompt(get_run_actions(run_id), yes or dry_run)

    asyncio.run(perform_actions(todo, dry_run=dry_run))


if __name__ == "__main__":
    app()
