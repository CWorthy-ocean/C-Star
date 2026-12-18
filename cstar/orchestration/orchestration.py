import asyncio
import dataclasses
import functools
import os
import shlex
import typing as t
from collections.abc import Awaitable, Callable, Iterable, Mapping, Sequence
from datetime import datetime
from enum import IntEnum, auto
from pathlib import Path

import yaml
from pydantic import (
    BaseModel,
    ConfigDict,
    Field,
    ValidationError,
    field_validator,
    model_validator,
)

from cstar.applications.core import (
    get_app_for_blueprint,
    get_application,
)
from cstar.base.env import (
    ENV_CSTAR_DATA_HOME,
    ENV_CSTAR_RUNID,
)
from cstar.base.exceptions import BlueprintDeferredError, CstarExpectationFailed
from cstar.base.log import LoggingMixin, get_logger
from cstar.base.utils import deep_merge, lazy_import, slugify
from cstar.execution.file_system import (
    JobFileSystemManager,
    StateDirectoryManager,
)
from cstar.orchestration.chains import ArrayChain, find_array_chains
from cstar.orchestration.formatting import ModelFormatter
from cstar.orchestration.models import (
    LEGACY_TRANSFORMED_NAME_SUFFIX,
    Blueprint,
    ConfiguredBaseModel,
    DeferredBlueprintRef,
    InlineBlueprintRef,
    Step,
    StepRef,
    Workplan,
)
from cstar.orchestration.serialization import (
    deserialize,
    intenum_representer,
    load_blueprint,
    read_all,
    read_document,
    read_raw,
    rebase_paths,
    register_representer,
)
from cstar.system.environment import get_envfield_alias
from cstar.system.manager import get_sysmgr
from cstar.system.migration import TOLERATE_UNKNOWN, warn_unknown_keys

nx = lazy_import("networkx")
log = get_logger(__name__)

KEY_STATUS: t.Literal["status"] = "status"
KEY_STEP: t.Literal["step"] = "step"
KEY_TASK: t.Literal["task"] = "task"

if t.TYPE_CHECKING:
    from networkx import DiGraph

    from cstar.orchestration.manifest import StepProgress, StepRecord


class Status(IntEnum):
    """The state of a running task."""

    Unsubmitted = auto()
    """A task that has not been submitted by a launcher."""
    Submitted = auto()
    """A task that has been submitted by a launcher and awaits a status update."""
    Running = auto()
    """A task that was submitted and has not terminated."""
    Ending = auto()
    """A task that has reported itself as nearing completion."""
    Done = auto()
    """A task that has terminated without error."""
    Cancelled = auto()
    """A task terminated due to cancellation (by the user or system)."""
    Failed = auto()
    """A task that terminated due to some failure in the task."""

    @classmethod
    def terminal_states(cls) -> set["Status"]:
        """Return the set of terminal statuses.

        Returns
        -------
        set["Status"]
        """
        return {Status.Done, Status.Cancelled, Status.Failed}

    @classmethod
    def is_terminal(cls, status: "Status") -> bool:
        """Return `True` if a status is in the set of terminal statuses.

        Paramters
        ---------
        status : "Status"
            The status to evaluate.

        Returns
        -------
        bool
        """
        return status in cls.terminal_states()

    @classmethod
    def failure_states(cls) -> set["Status"]:
        """Return the set of failure statuses.

        Returns
        -------
        set["Status"]
        """
        return {Status.Cancelled, Status.Failed}

    @classmethod
    def is_failure(cls, status: "Status") -> bool:
        """Return `True` if a status is in the set of terminal statuses.

        Paramters
        ---------
        status : "Status"
            The status to evaluate.

        Returns
        -------
        bool
        """
        return status in cls.failure_states()

    @classmethod
    def ready_states(cls) -> set["Status"]:
        """Return the set of ready statuses.

        Returns
        -------
        set["Status"]
        """
        return {Status.Unsubmitted, Status.Submitted}

    @classmethod
    def is_ready(cls, status: "Status") -> bool:
        """Return `True` if a status is in the set of ready statuses.

        Paramters
        ---------
        status : "Status"
            The status to evaluate.

        Returns
        -------
        bool
        """
        return status in cls.ready_states()

    @classmethod
    def running_states(cls) -> set["Status"]:
        """Return the set of running statuses.

        Returns
        -------
        set["Status"]
        """
        return {Status.Running, Status.Ending}

    @classmethod
    def is_running(cls, status: "Status") -> bool:
        """Return `True` if a status is in the set of running statuses.

        Paramters
        ---------
        status : "Status"
            The status to evaluate.

        Returns
        -------
        bool
        """
        return status in cls.running_states()

    @classmethod
    def in_progress_states(cls) -> set["Status"]:
        """Return the set of in-progress statuses.

        Returns
        -------
        set["Status"]
        """
        return {Status.Submitted, Status.Running, Status.Ending}

    @classmethod
    def is_in_progress(cls, status: "Status") -> bool:
        """Return `True` if a status is in the set of in-progress statuses (any non-terminal status).

        Paramters
        ---------
        status : "Status"
            The status to evaluate.

        Returns
        -------
        bool
        """
        return status in cls.in_progress_states()


class ProcessHandle(BaseModel):
    """Contract used to identify processes created by any launcher."""

    pid: str
    """The process identifier."""
    name: str
    """The name of the process."""
    run_id: str
    """The run-id the process was run under."""
    launcher_name: str = ""
    """The name of the launcher that created the handle; empty on sentinels written before the name was recorded."""
    status: Status = Status.Unsubmitted
    """The current status of the task."""
    pre_run: bool = Field(default=False)
    """Whether the attempt this handle tracks ran in pre-run mode (prepared without launching the model)."""
    submitted_at: datetime | None = Field(default=None)
    """When the launcher submitted the process; `None` on a sentinel written before submission times were recorded."""
    run_uuid: str = Field(default="")
    """The uuid of the run manifest the process was launched for; empty on sentinels written before it was recorded, or when the manifest could not be written."""
    step_dir: str = Field(default="")
    """The step's working directory, where its process writes the progress marker and the step record.

    Empty on a sentinel written before it was recorded, which gets scheduler-only
    behaviour: `Launcher.step_report` cannot tell what the step wrote.
    """

    @property
    def safe_name(self) -> str:
        """Return a path-safe version of the name."""
        return slugify(self.name)

    @property
    def elsewhere(self) -> str:
        """Where the attempt runs when it is not reachable from this host; empty when it is."""
        return ""

    model_config: t.ClassVar[ConfigDict] = ConfigDict(extra="allow")


_THandle = t.TypeVar("_THandle", bound=ProcessHandle)


class LiveStep(Step):
    """A Step enriched with runtime metadata."""

    working_dir: Path = Field(frozen=True)
    """The root directory where this step can write outputs."""

    @property
    def fsm(self) -> JobFileSystemManager:
        """Retrieve a file system manager rooted on the step working directory.

        Returns
        -------
        JobFileSystemManager
        """
        return JobFileSystemManager(self.working_dir)

    @property
    def blueprint(self) -> Blueprint:
        """Load and return the blueprint associated with this step.

        Returns
        -------
        Blueprint

        Raises
        ------
        BlueprintDeferredError
            If the step's blueprint is deferred to runtime and does not
            exist until its producing step has run.
        CstarExpectationFailed
            If the step's blueprint is inline and its `blueprint_overrides`
            do not form a complete blueprint.
        """
        if isinstance(self.blueprint_path, InlineBlueprintRef):
            return synthesize_blueprint(self, self.blueprint_overrides)

        if isinstance(self.blueprint_path, DeferredBlueprintRef):
            raise BlueprintDeferredError(
                f"Step {self.name!r} has a blueprint deferred to runtime, "
                f"produced by step {self.blueprint_path.from_step!r}; "
                "it does not exist yet."
            )

        path = Path(self.blueprint_path)
        app = get_app_for_blueprint(path)

        return load_blueprint(path, app.blueprint)

    @property
    def script_path(self) -> Path:
        """Return the path to the the log file written by this task."""
        return self.fsm.root_dir / "script.sh"

    @property
    def log_path(self) -> Path:
        """Return the path to the the log file written by this task."""
        return self.fsm.logs_dir / f"{self.safe_name}.out"

    @classmethod
    def from_step(
        cls,
        step: Step,
        update: Mapping[str, t.Any] | None = None,
    ) -> "LiveStep":
        """Convert a step from orchestration planning into a LiveStep.

        Parameters
        ----------
        step : Step
            The step to convert
        update : Mapping[str, t.Any]
            A mapping of updates to apply to the step
        """
        attributes = step.model_dump(by_alias=True)
        update = update or {}

        if "name" in update:
            attributes.pop("working_dir", None)

        attributes.update(update)
        return LiveStep(**attributes)

    @model_validator(mode="before")
    @classmethod
    def _model_validator_pre(cls, data: t.Any) -> "t.Any":
        """Ensure the working directory and fsm are computed.

        Returns
        -------
        LiveStep
        """
        name = str(data.get("name", ""))
        wd = t.cast("Path | None", data.get("working_dir", None))

        if wd:
            data["working_dir"] = wd
        else:
            root_fsm = JobFileSystemManager(StateDirectoryManager.data_dir())
            fsm = root_fsm.get_subtask_manager(name)
            data["working_dir"] = fsm.root_dir

        return data


def synthesize_blueprint(step: LiveStep, overrides: Mapping[str, t.Any]) -> Blueprint:
    """Build an inline step's blueprint from its application's blueprint model.

    The blueprint is seeded with the step's identity and `overrides` are
    deep-merged on top, so user-supplied values (including `name` and
    `description`) win over the seed.

    Parameters
    ----------
    step : LiveStep
        The step declaring an inline blueprint.
    overrides : Mapping[str, Any]
        The values that complete the blueprint.

    Returns
    -------
    Blueprint

    Raises
    ------
    CstarExpectationFailed
        If the merged values do not form a valid blueprint for the
        step's application; the message lists every invalid field.
    """
    app = get_application(step.application)
    seed = {
        "name": step.name,
        "description": f"Inline blueprint for step {step.name!r}",
        "application": step.application,
        "working_dir": step.working_dir.as_posix(),
    }
    data = deep_merge(seed, dict(overrides))

    try:
        return app.blueprint(**data)
    except ValidationError as ex:
        problems = "; ".join(
            ": ".join(filter(None, (".".join(str(p) for p in err["loc"]), err["msg"])))
            for err in ex.errors()
        )
        msg = (
            f"Step {step.name!r} declares an inline blueprint, but its "
            f"blueprint_overrides do not form a complete {step.application!r} "
            f"blueprint: {problems}"
        )
        raise CstarExpectationFailed(msg) from ex


class LiveWorkplan(Workplan):
    steps: Sequence[LiveStep]

    root: Path | None = Field(default=None)
    """The run root when the transformed workplan was serialized; `None` for
    files written before it was recorded. `load` rebases the paths under it when
    the file has since moved."""

    ROOT_FIELD: t.ClassVar[str] = "root"
    """The name of the `root` field in a serialized workplan."""

    _lookup: Mapping[str, LiveStep] | None = None

    @field_validator("name", mode="before")
    @classmethod
    def normalize_legacy_name(cls, value: t.Any) -> t.Any:
        """Reduce a name an earlier release persisted to the run-id it produced.

        Transformed workplans written before 0.17 were renamed to
        `<name> (transformed)` and could carry a non-slug name, while the run
        they belong to was always identified by the slug of the authored name.
        A name without that suffix is left for the slug rule as it is.

        Parameters
        ----------
        value : t.Any
            The persisted name

        Returns
        -------
        t.Any
            The slug of the name without the legacy suffix; the name without
            the suffix when nothing of it survives slugging; otherwise the
            value unchanged.
        """
        if not isinstance(value, str) or not value.endswith(
            LEGACY_TRANSFORMED_NAME_SUFFIX
        ):
            return value
        authored = value.removesuffix(LEGACY_TRANSFORMED_NAME_SUFFIX)
        try:
            return slugify(authored)
        except ValueError:
            return authored

    @classmethod
    def load(cls, path: Path | str, *, tolerant: bool = False) -> t.Self:
        """Load a transformed workplan, rebasing its paths when the run has moved.

        `prepare_workplan` records the run root in the file it writes. When the
        file now sits in a different directory (its data home was copied or
        moved), every string value under the recorded root is rebased onto the
        directory the file sits in: step working directories, anchored and
        inline blueprint paths, and the paths filled into overrides and
        directives. A file written before the root was recorded loads as it is.

        Parameters
        ----------
        path : Path | str
            The location of the transformed workplan.
        tolerant : bool
            Read a workplan newer than this build, within its major, with the
            keys this build does not know ignored; only to display a run, never
            to run it or write it (see `VersionedDocument`).

        Raises
        ------
        FileNotFoundError
            If the workplan file does not exist.
        CstarSchemaTooNewError
            If the workplan is newer than this build reads (see `VersionedDocument`).

        Returns
        -------
        LiveWorkplan
        """
        path = Path(path)
        document = read_document(path)

        if isinstance(document, dict):
            recorded = document.get(cls.ROOT_FIELD)
            new_root = path.parent.resolve()
            if (
                recorded
                and isinstance(recorded, str)
                and Path(recorded).resolve() != new_root
            ):
                log.debug(f"Rebasing {str(path)!r} from {recorded!r} to {new_root}")
                document = rebase_paths(document, recorded, str(new_root))

        workplan = cls.model_validate(document, context={TOLERATE_UNKNOWN: tolerant})
        warn_unknown_keys(workplan, path)
        return workplan

    @classmethod
    def try_load(cls, path: Path | str, *, tolerant: bool = False) -> t.Self | None:
        """Load a transformed workplan with `load`, or return `None` on any failure.

        Parameters
        ----------
        path : Path | str
            The location of the transformed workplan.
        tolerant : bool
            Passed to `load`.

        Returns
        -------
        LiveWorkplan | None
        """
        try:
            return cls.load(path, tolerant=tolerant)
        except Exception:
            log.debug(f"try-load failed loading a workplan from {str(path)!r}")
            return None

    @classmethod
    async def load_all(
        cls, paths: Sequence[Path | str], limit: int
    ) -> Sequence[t.Self | None]:
        """Load a collection of transformed workplans concurrently with `try_load`.

        The workplans are read to be listed, so tolerantly (see `load`).

        Parameters
        ----------
        paths : Sequence[Path | str]
            The locations of the transformed workplans.
        limit : int
            The maximum number of concurrent reads.

        Returns
        -------
        Sequence[LiveWorkplan | None]
            The workplans in input order; one that cannot be read or fails
            validation is returned as `None`.
        """
        return await read_all(
            paths, functools.partial(cls.try_load, tolerant=True), limit
        )

    def _get_step_lookup(self) -> Mapping[str, LiveStep]:
        """Build a mapping from step name to step for the steps
        contained in the workplan.

        Returns
        -------
        Mapping[str, LiveStep]
        """
        if self._lookup is None:
            self._lookup = {s.name: s for s in self.steps}
        return self._lookup

    def __getitem__(self, step_name: str) -> LiveStep:
        """Return the step with the given name.

        Parameters
        ----------
        step_name : str
            The name of the step to retrieve.

        Returns
        -------
        LiveStep

        Raises
        ------
        KeyError
            If a step with the supplied name cannot be found.
        """
        lookup = self._get_step_lookup()
        return lookup[step_name]

    def __contains__(self, step_name: str) -> bool:
        """Return `True` when the `Workplan` contains a step with the supplied name.

        Parameters
        ----------
        step_name : str
            The name of the step.

        Returns
        -------
        bool
        """
        lookup = self._get_step_lookup()
        return step_name in lookup


def is_transformed_workplan(path: Path) -> bool:
    """Determine whether a workplan file is the transformed form a run persists.

    Only the transformed workplan a run persists carries a `working_dir` on
    every step, which a `Step` forbids. An authored workplan with a stray
    `working_dir` on some step is a schema error, not a transformed workplan.

    Parameters
    ----------
    path : Path
        The location of the workplan

    Returns
    -------
    bool
        False also when the file cannot be read as a document.
    """
    try:
        document = read_raw(path)
    except (OSError, RuntimeError, ValueError, yaml.YAMLError):
        return False
    if not isinstance(document, Mapping):
        return False

    steps = document.get("steps")
    return (
        isinstance(steps, list)
        and bool(steps)
        and all(isinstance(step, Mapping) and "working_dir" in step for step in steps)
    )


def read_workplan(path: Path) -> Workplan:
    """Read a workplan persisted in either of its forms.

    An authored workplan reads as a `Workplan`; the transformed workplan a run
    persists, recognisable by the `working_dir` on its steps, reads as a
    `LiveWorkplan`.

    Parameters
    ----------
    path : Path
        The location of the workplan

    Returns
    -------
    Workplan
        The authored workplan, or the `LiveWorkplan` of a transformed one.

    Raises
    ------
    pydantic.ValidationError
        If the document is not valid in its form.
    """
    if is_transformed_workplan(path):
        return LiveWorkplan.load(path)
    return deserialize(path, Workplan)


class Task(BaseModel, t.Generic[_THandle]):
    """A task represents a live-execution of a step."""

    step: LiveStep
    """The step containing task configuration."""

    handle: _THandle
    """The unique process identifier for the task."""

    @property
    def status(self) -> Status:
        """Return the current status of the task."""
        return self.handle.status

    @status.setter
    def status(self, value: Status) -> None:
        """Update the status of the task."""
        self.handle.status = value


class Planner(LoggingMixin):
    """Identifies depdendencies of a workplan to produce an execution plan."""

    workplan: Workplan
    """The workplan to plan."""

    graph: "DiGraph[str]"
    """The graph used for task planning."""

    def __init__(
        self,
        workplan: Workplan,
        external: Mapping[str, Task[ProcessHandle]] | None = None,
    ) -> None:
        """Initialize the planner and build an execution graph.

        Parameters
        ----------
        workplan: Workplan
            The workplan to be planned.
        external : Mapping[str, Task[ProcessHandle]] | None
            The steps of other workplan runs that `workplan` depends on, keyed
            by their `<step>@<alias>` token. They become nodes of the graph
            that are never processed. An external dependency missing from
            `external` still becomes a node, `Unsubmitted` and without a task,
            so its dependents are planned but never launched; callers that
            launch steps refuse an unresolved dependency before planning.
        """
        self.workplan = workplan
        self.graph = Planner._workplan_to_graph(workplan, external or {})

    @classmethod
    def _workplan_to_graph(
        cls,
        workplan: Workplan,
        external: Mapping[str, Task[ProcessHandle]],
    ) -> "DiGraph[str]":
        """Convert a workplan into a graph for planning.

        Parameters
        ----------
        workplan: Workplan
            The workplan to be converted.
        external : Mapping[str, Task[ProcessHandle]]
            The external steps that can be depended upon, keyed by token.

        Returns
        -------
        DiGraph
            A graph of the execution plan.
        """
        data: dict[str, list[str]] = {s.name: [] for s in workplan.steps}
        nodes: dict[str, Task[ProcessHandle] | None] = {}
        for step in workplan.steps:
            for token in step.depends_on:
                ref = StepRef.parse(token)
                if not ref.is_external:
                    data[ref.step].append(step.name)
                    continue

                node = str(ref)
                nodes[node] = external.get(node)
                data.setdefault(node, []).append(step.name)

        g = nx.DiGraph(data)
        defaults: dict[str, dict[str, Status | Step | Task[ProcessHandle] | None]] = {
            str(n.name): {
                KEY_STATUS: Status.Unsubmitted,
                KEY_STEP: LiveStep.from_step(n),
                KEY_TASK: None,
            }
            for n in workplan.steps
        }
        defaults.update(
            {
                node: {
                    KEY_STATUS: task.status if task else Status.Unsubmitted,
                    KEY_STEP: None,
                    KEY_TASK: task,
                }
                for node, task in nodes.items()
            }
        )
        nx.set_node_attributes(g, values=defaults)
        return g

    def flatten(self) -> Sequence[Step]:
        """Return the planned steps in execution order.

        Returns
        -------
        Iterable[Step]
            A traversal of the execution plan honoring all dependencies.
        """

        def f(step: Step | None) -> bool:
            """Filter steps that are non-null."""
            return step is not None

        keys = nx.topological_sort(self.graph)
        steps = self.retrieve_all(KEY_STEP, filter_fn=f)
        return tuple(steps[k] for k in keys if k in steps)

    @t.overload
    def store(self, n: str, key: t.Literal["status"], value: Status) -> None: ...

    @t.overload
    def store(self, n: str, key: t.Literal["step"], value: LiveStep) -> None: ...

    @t.overload
    def store(
        self, n: str, key: t.Literal["task"], value: Task[ProcessHandle]
    ) -> None: ...

    def store(self, n: str, key: str, value: object) -> None:
        """Store an arbitrary attribute on a node in the plan.

        Parameters
        ----------
        n : str
            The node identifier.
        key : str
            The key to be written to on the node.
        value : object
            The value to be stored.
        """
        stored = self.graph.nodes[n].get(key, "")
        if key in {KEY_STATUS, KEY_STEP, KEY_TASK} and stored != value:
            msg = f"Updating reserved key `{key}` on node `{n}` with value `{value}`"
            self.log.trace(msg)

        self.graph.nodes[n][key] = value

    @t.overload
    def retrieve(
        self,
        n: str,
        key: t.Literal["status"],
        default: Status | None = None,
    ) -> Status | None: ...

    @t.overload
    def retrieve(
        self,
        n: str,
        key: t.Literal["step"],
        default: LiveStep | None = None,
    ) -> LiveStep | None: ...

    @t.overload
    def retrieve(
        self,
        n: str,
        key: t.Literal["task"],
        default: Task[ProcessHandle] | None = None,
    ) -> Task[ProcessHandle] | None: ...

    def retrieve(
        self,
        n: str,
        key: str,
        default: t.Any | None = None,
    ) -> t.Any | None:
        """Retrieve an attribute from a node in the plan.

        Parameters
        ----------
        n : str
            The node identifier.
        key : str
            The key to be retrieved from the node.
        default : t.Any | None
            The default value to retrieve if one is not found.

        Returns
        -------
        t.Any
            The value stored on the node retrieved using the key.
        """
        node = self.graph.nodes[n]
        return node.get(key, default)

    @t.overload
    def retrieve_all(
        self,
        key: t.Literal["status"],
        default: Status | None = None,
        filter_fn: Callable[[Status], bool] | None = None,
    ) -> Mapping[str, Status]: ...

    @t.overload
    def retrieve_all(
        self,
        key: t.Literal["step"],
        default: Step | None = None,
        filter_fn: Callable[[Step], bool] | None = None,
    ) -> Mapping[str, Step]: ...

    @t.overload
    def retrieve_all(
        self,
        key: t.Literal["task"],
        default: Task[ProcessHandle] | None = None,
        filter_fn: Callable[[Task[ProcessHandle]], bool] | None = None,
    ) -> Mapping[str, Task[ProcessHandle]]: ...

    def retrieve_all(
        self,
        key: str,
        default: t.Any | None = None,
        filter_fn: Callable[[t.Any], bool] | None = None,
    ) -> Mapping[str, t.Any]:
        """Retrieve a user-defined value for every node in the plan.

        Parameters
        ----------
        key : str
            The key to be retrieved from the node.
        default : _TValue | None
            The default value to retrieve if one is not found.
        filter_fn : Callable[[_TValue], bool] | None
            A filter function to execute against the returned values.

        Returns
        -------
        Mapping[str, _TValue]
            Mapping of node name to value retrieved for the key.
        """
        values = {n: self.graph.nodes[n].get(key, default) for n in self.graph.nodes}
        if filter_fn:
            values = {k: v for k, v in values.items() if filter_fn(v)}
        return values


@dataclasses.dataclass(frozen=True)
class StepReport:
    """What a step's working directory holds of one submission of the step.

    `progress` and `record` are `None` when the directory has no such file, when it
    cannot be read, or when an earlier submission of the step wrote it.
    """

    progress: "StepProgress | None"
    """The step's progress marker."""

    record: "StepRecord | None"
    """The step's record."""

    staged: bool | None = None
    """Whether the step's directory was staged, whichever submission wrote its
    marker. `True` when the marker says `staged`; `False` when it says `started`,
    or when the directory holds neither marker nor record (the step never ran
    there); `None` when that cannot be told: the marker cannot be read, or a
    record exists with no marker (a build that wrote none ran the step). A staged
    step is resumed only when its application is resumable (see
    `apply_resume_overrides`)."""


class Launcher(t.Protocol, t.Generic[_THandle]):
    """Contract required to implement a task launcher."""

    name: t.ClassVar[str]
    """Value recorded as `ProcessHandle.launcher_name` on handles this launcher creates."""

    supports_foreign_dependencies: t.ClassVar[bool] = False
    """Whether `launch` can wait on an in-progress handle created by another run under this launcher."""

    @classmethod
    def workplan_settings(cls, workplan: Workplan) -> frozenset[str]:
        """Return the environment variables whose values the workplan supplies.

        A launcher that reads settings from the environment lists here the
        variables the workplan's `compute_environment` (or every step's
        `compute_overrides`) provides instead, so `check_preconditions` does
        not demand them from the environment as well.

        Parameters
        ----------
        workplan : Workplan
            The workplan about to run.

        Returns
        -------
        frozenset[str]
            Environment variable names; empty unless a launcher overrides this.
        """
        return frozenset()

    @classmethod
    def submission_problems(cls, steps: "Sequence[LiveStep]") -> list[str]:
        """Name what would stop each step from being submitted by this launcher.

        Nothing is written or submitted. The default finds none: a launcher
        whose submission can fail on a step's settings overrides this.

        Parameters
        ----------
        steps : Sequence[LiveStep]
            The steps about to be submitted.

        Returns
        -------
        list[str]
            One message per step that would be refused, saying what to change.
        """
        return []

    @classmethod
    def check_preconditions(cls, workplan: Workplan | None = None) -> None:
        """Perform launcher-specific startup validation.

        Parameters
        ----------
        workplan : Workplan, optional
            The workplan about to run. Settings it supplies (see
            `workplan_settings`) are not required from the environment.

        Raises
        ------
        CstarExpectationFailed
            If an environment variable required by the system is neither set
            nor supplied by the workplan.
        """
        cstar_sysmgr = get_sysmgr()

        if klass := cstar_sysmgr.environment.settings_klass:
            try:
                _ = klass()
            except ValidationError as ex:
                supplied = cls.workplan_settings(workplan) if workplan else frozenset()
                missing = [
                    var
                    for x in ex.errors()
                    if (var := get_envfield_alias(klass, str(x["loc"][0])))
                    not in supplied
                ]
                if missing:
                    msg = (
                        "Unable to load environment variables required by the "
                        f"system: {', '.join(missing)}"
                    )
                    raise CstarExpectationFailed(msg) from ex

    @classmethod
    async def launch(
        cls,
        step: LiveStep,
        dependencies: list[_THandle],
        *,
        run_uuid: str,
    ) -> Task[_THandle]:
        """Launch a process for a step.

        Parameters
        ----------
        step : LiveStep
            The step to launch
        dependencies : list[_THandle]
            The handles of the tasks that must complete before the step runs.
        run_uuid : str
            The uuid of the run's manifest; a prior handle recording another
            uuid belongs to another run and is not adopted (the orchestrator
            records the uuid on the handle). Empty when the manifest could not
            be written.

        Returns
        -------
        Task[_THandle]
            The newly launched task.
        """
        ...

    submits_chains: t.ClassVar[bool] = False
    """Whether `launch_chain` submits a chain of steps as one job; the workplan
    checks refuse `chain_submission: array` for a launcher that does not."""

    @classmethod
    def effective_queue(cls, step: Step) -> str:
        """Name the queue the launcher submits a step to.

        Parameters
        ----------
        step : Step
            The step, with its compute defaults merged.

        Returns
        -------
        str
            The queue the step's settings, the environment and the system pick,
            as submission resolves them; empty for a launcher with no queues.
        """
        return ""

    @classmethod
    async def launch_chain(
        cls,
        steps: "Sequence[LiveStep]",
        dependencies: list[_THandle],
        *,
        run_uuid: str,
    ) -> list[Task[_THandle]]:
        """Launch the steps of a chain as one job.

        A launcher that can submit a chain as one job array overrides this; the
        workplan checks keep a chain from reaching any other.

        Parameters
        ----------
        steps : Sequence[LiveStep]
            The steps of the chain, in order; each depends only on the one before.
        dependencies : list[_THandle]
            The handles the first step waits on.
        run_uuid : str
            The uuid of the run's manifest; see `launch`.

        Returns
        -------
        list[Task[_THandle]]
            One task per step, in chain order.

        Raises
        ------
        NotImplementedError
            If the launcher cannot submit a chain as one job.
        """
        msg = f"The {cls.name} launcher cannot submit a chain of steps as one job"
        raise NotImplementedError(msg)

    @classmethod
    async def query_status(
        cls,
        item: Task[_THandle] | _THandle,
    ) -> Status:
        """Retrieve the current status for a running task.

        Parameters
        ----------
        item : Task[_THandle] or _THandle
            A task or process handle to query for status updates.

        Returns
        -------
        Status
            The current status of the item.
        """
        ...

    @classmethod
    def step_report(cls, handle: _THandle) -> StepReport | None:
        """Read what a step wrote in its working directory.

        This is the one place that builds a path into a step's directory to learn
        its status. `progress` and `record` are evidence about this submission: a
        file that an earlier submission of the step left, or that cannot be read,
        counts as absent. `staged` describes the directory, whichever submission
        wrote the marker, because a directory staged by an earlier attempt can
        still be resumed.

        Parameters
        ----------
        handle : ProcessHandle
            The handle of the submission.

        Returns
        -------
        StepReport | None
            The step's marker and record; `None` when the handle does not name
            the step's directory (a sentinel written before it was recorded), so
            nothing can be said of what the step wrote.
        """
        # `manifest` imports this module
        from cstar.orchestration.manifest import (
            DOCUMENT_READ_ERRORS,
            read_step_progress,
            read_step_record,
            record_is_of_submission,
        )

        if not handle.step_dir:
            return None
        step_root = Path(handle.step_dir)

        def _read(reader: t.Callable[..., t.Any], what: str) -> tuple[t.Any, bool]:
            """Read a file tolerantly; the flag is whether it exists but cannot be read."""
            try:
                return reader(step_root, tolerant=True), False
            except DOCUMENT_READ_ERRORS as ex:
                log.debug("Cannot read the %s of step %r: %s", what, handle.name, ex)
                return None, True

        def _of_submission(start_at: datetime | None, job_id: str) -> bool:
            return record_is_of_submission(
                start_at,
                job_id,
                launcher=handle.launcher_name,
                job_id=handle.pid,
                submitted_at=handle.submitted_at,
            )

        marker, marker_unreadable = _read(read_step_progress, "progress marker")
        record, record_unreadable = _read(read_step_record, "record")

        staged: bool | None
        if marker_unreadable:
            staged = None
        elif marker is not None:
            staged = marker.phase == "staged"
        elif record is not None or record_unreadable:
            # a build that wrote no markers ran the step here
            staged = None
        else:
            staged = False

        progress = (
            marker
            if marker and _of_submission(marker.started_at, marker.execution.job_id)
            else None
        )
        record = (
            record
            if record and _of_submission(record.start_at, record.execution.job_id)
            else None
        )
        return StepReport(progress, record, staged)

    @classmethod
    async def update_status(
        cls,
        item: Task[_THandle] | _THandle,
    ) -> tuple[bool, _THandle]:
        """Query and update the status for a running task.

        Parameters
        ----------
        item : Task[_THandle] or _THandle
            A task or process handle to query for status updates.

        Returns
        -------
        Status
            The current status of the item.
        """
        ...

    @classmethod
    async def update_statuses(
        cls,
        handles: Sequence[_THandle],
    ) -> list[tuple[bool, _THandle]]:
        """Query and update the status of many tasks.

        A launcher whose scheduler answers for many jobs at once overrides this to
        ask once. The default asks about each handle in turn through
        `update_status`.

        Parameters
        ----------
        handles : Sequence[_THandle]
            The handles to query for status updates.

        Returns
        -------
        list[tuple[bool, _THandle]]
            For each handle, in order: whether its status changed, and the handle.
        """
        return list(await asyncio.gather(*map(cls.update_status, handles)))

    @classmethod
    async def cancel(cls, item: Task[_THandle]) -> Task[_THandle]:
        """Cancel a task, if possible.

        The task's handle may have been read from a sentinel by a later
        process than the one that launched it. A failure to cancel is logged,
        not raised.

        Parameters
        ----------
        item : Task[_THandle]
            A task to cancel.

        Returns
        -------
        Task[_THandle]
            The task; its status is `Cancelled` only when the cancellation was
            accepted.
        """
        ...

    @classmethod
    def handle_klass(cls) -> type[_THandle]:
        """Return the type used by the launcher instance for managing tasks."""
        ...


class Orchestrator(LoggingMixin):
    """Manage the execution of a `Workplan`."""

    planner: Planner
    """The planner used by the orchestrator to prioritize tasks."""

    launcher: Launcher[t.Any]
    """The launcher used by the orchestrator to manage task execution."""

    run_uuid: str
    """The uuid of the run's manifest, passed to every launch and recorded on its handle."""

    _on_launched: Callable[[ProcessHandle], Awaitable[None]] | None = None
    """A callback to be executed when the orchestrator launches a task."""

    _chains: dict[str, ArrayChain]
    """The chains launched as one job, by the name of each member step."""

    def __init__(
        self, planner: Planner, launcher: Launcher[t.Any], *, run_uuid: str
    ) -> None:
        """Initialize the orchestrator.

        Parameters
        ----------
        planner : Planner
            The planner containing an execution plan for a workplan.
        launcher : Launcher
            A launcher to manage processes for tasks.
        run_uuid : str
            The uuid of the run's manifest; empty when it could not be written.
        """
        self.planner = planner
        self.launcher = launcher
        self.run_uuid = run_uuid
        self._chains = self._find_chains(planner)

    @staticmethod
    def _find_chains(planner: Planner) -> dict[str, ArrayChain]:
        """Find the chains the plan submits as one job array, by each member's name.

        The planner's steps are the transformed workplan's, which carry the
        merged compute defaults `find_array_chains` reads. A pre-run runs every
        step locally, so none is a chain.
        """
        if planner.workplan.pre_run:
            return {}
        chains, _ = find_array_chains(planner.workplan.steps)
        return {name: chain for chain in chains for name in chain.members}

    def get_open_nodes(self) -> Mapping[str, Status] | None:
        """Retrieve the set of unscheduled task nodes that are ready to launch.

        A node is ready once every upstream node is in progress or terminal;
        the launcher enforces the ordering on in-progress dependencies.

        Returns
        -------
        Mapping[str, Status] | None
            - Set of open nodes ready for some processing actions.
            - An empty set indicates no actions are currently possible.
            - None ends the traversal: all nodes are closed, or a closed node
              has failed.
        """
        g = self.planner.graph
        open_nodes: dict[str, Status] = {}
        closed_set = self.get_closed_nodes()

        if self.planner.workplan:
            nodes = {s.name for s in self.planner.workplan.steps}
        else:
            nodes = {n for n in self.planner.graph}

        working_list = set(nodes).difference(closed_set.keys())

        if failures := {u: s for u, s in closed_set.items() if Status.is_failure(s)}:
            self.log.error(f"Exiting due to task failures: {failures}")
            return None

        for n in working_list:
            in_edges = list(g.in_edges(n))
            in_degree = g.in_degree(n)

            satisfied = all(
                Status.is_in_progress(g.nodes[u][KEY_STATUS])
                or Status.is_terminal(g.nodes[u][KEY_STATUS])
                for (u, _) in in_edges
            )

            if in_degree == 0:
                open_nodes[n] = Status.Unsubmitted
            elif satisfied:
                open_nodes[n] = g.nodes[n][KEY_STATUS]

        if working_list:
            # working list has options. if none are ready, return empty set.
            return open_nodes

        return None

    def get_closed_nodes(self) -> Mapping[str, Status]:
        """Retrieve the set of task nodes that are scheduled or terminal.

        Returns
        -------
        Mapping[str, Status]
            The status of each node that is in progress or terminal.
        """
        targets = Status.terminal_states() | Status.in_progress_states()
        return self.planner.retrieve_all(KEY_STATUS, filter_fn=lambda x: x in targets)

    def _locate_dependencies(self, step: LiveStep) -> list[ProcessHandle] | None:
        """Look for the dependencies of the step.

        An external dependency (a node without a step) that is `Done` is
        omitted: its job has finished, and a launcher cannot be asked to wait
        on a job it can no longer see.

        Returns
        -------
        list[ProcessHandle] | None
            The handles identifying the dependencies if the jobs are scheduled,
            otherwise None.

            An empty list indicates no dependencies.
        """
        if not step.depends_on:
            return []

        # TODO: replace this with proactively configuring the keys?
        # - e.g. reverse lookup...
        nodes = [str(StepRef.parse(token)) for token in step.depends_on]
        dep_tasks = [self.planner.retrieve(dnode, KEY_TASK) for dnode in nodes]

        running_deps = [x for x in dep_tasks if x]

        if len(running_deps) != len(nodes):
            # the dependencies have not been started. abort launch...
            return None

        return [
            task.handle
            for node, task in zip(nodes, running_deps, strict=True)
            if self.planner.retrieve(node, KEY_STEP) is not None
            or task.status != Status.Done
        ]

    async def process_node(self, node: str) -> Task[ProcessHandle] | None:
        """Launch the task for a node.

        Parameters
        ----------
        node : str
            The name of the node to process.

        Returns
        -------
        Task | None
            The created task, if successfully processed.

        Raises
        ------
        ValueError
            If the node does not identify a step.
        RuntimeError
            If the node's task was already launched, or the node is a chain
            member other than the head, which launches with the head.
        """
        step = self.planner.retrieve(node, KEY_STEP, None)
        if step is None:
            msg = f"Unable to process. Invalid node identifier supplied: {node}"
            raise ValueError(msg)

        if (chain := self._chains.get(node)) and node != chain.head:
            # launched with the head, never opened
            msg = f"Step {step.name!r} is launched with its chain's head {chain.head!r}"
            raise RuntimeError(msg)

        if self.planner.retrieve(node, KEY_TASK) is not None:
            # a launched node must be closed before the next pass
            msg = f"Step {step.name!r} was already launched"
            raise RuntimeError(msg)

        dependencies = self._locate_dependencies(step)
        if dependencies is None:
            # prerequisite tasks weren't all started, yet.
            return None

        if chain := self._chains.get(node):
            return await self._launch_chain(chain, step, dependencies)

        task = await self.launcher.launch(step, dependencies, run_uuid=self.run_uuid)
        await self._record_launch(node, task)
        return task

    async def _record_launch(self, node: str, task: Task[ProcessHandle]) -> None:
        """Keep a launched task on its node and report its handle."""
        # an adopted handle written before uuids were recorded joins this run
        task.handle.run_uuid = self.run_uuid or task.handle.run_uuid
        self.planner.store(node, KEY_TASK, task)
        self.log.info(f"Launched step: {task.step.name}")

        if self._on_launched:
            await self._on_launched(task.handle)

        self.planner.store(node, KEY_STATUS, task.status)

    async def _launch_chain(
        self, chain: ArrayChain, head: LiveStep, dependencies: list[ProcessHandle]
    ) -> Task[ProcessHandle]:
        """Launch a chain's steps as one job, from its head.

        The other members are never open nodes, since each waits on the one
        before it: they are launched and recorded here, and `run` closes them
        with the head.

        Returns
        -------
        Task
            The head's task.
        """
        steps = [head] + [
            t.cast("LiveStep", self.planner.retrieve(name, KEY_STEP))
            for name in chain.members[1:]
        ]
        tasks = await self.launcher.launch_chain(
            steps, dependencies, run_uuid=self.run_uuid
        )
        for name, task in zip(chain.members, tasks, strict=True):
            await self._record_launch(name, task)
        return tasks[0]

    async def update_planner_state(
        self, n: str, task: Task[ProcessHandle] | None
    ) -> None:
        """Update tracking information for the plan after starting a task.

        Parameters
        ----------
        n : str
            Node name
        task : Task | None
            The newly started task (or None if task fails to start).
        """
        if task is None:
            return

        self.planner.store(n, KEY_STATUS, Status.Done)

        if task.status == Status.Done:
            self.log.info(f"Closed node: {n}")
        elif Status.is_failure(task.status):
            self.log.warning(f"Failed node: {n!r}, status: {task.status.name!r}")
            raise CstarExpectationFailed(f"Node {n} task failed.")

    async def run(self) -> Mapping[str, Status]:
        """Launch the tasks that are ready, without waiting for their completion.

        Returns
        -------
        Mapping[str, Status]
            Mapping of node names to their current status.
        """
        open_set = self.get_open_nodes()

        if open_set is None:
            # no open nodes were found, return all current statuses
            return self.planner.retrieve_all(
                KEY_STATUS,
                default=Status.Unsubmitted,
            )

        # Ensure task/result pairing is consistent with a list
        exec_tasks = [asyncio.Task(self.process_node(n)) for n in open_set.keys()]
        exec_results = await asyncio.gather(*exec_tasks)

        kvp = dict(zip(open_set.keys(), exec_results))
        # a chain's members launched with its head and close, or fail, with it
        for node, task in list(kvp.items()):
            if task is not None and (chain := self._chains.get(node)):
                for member in chain.members[1:]:
                    kvp[member] = self.planner.retrieve(member, KEY_TASK)
        postproc_tasks = [
            asyncio.Task(self.update_planner_state(n, t)) for n, t in kvp.items()
        ]
        cancellations: list[Task[ProcessHandle]] = list()

        try:
            await asyncio.gather(*postproc_tasks)
        except CstarExpectationFailed:
            cancellations = [
                v for v in kvp.values() if v and Status.is_in_progress(v.status)
            ]
            self.log.exception("A task has failed unexpectedly")

        await self._cancel(cancellations)

        return {k: v.status if v else Status.Unsubmitted for k, v in kvp.items()}

    async def _cancel(self, cancellations: Iterable[Task[ProcessHandle]]) -> None:
        """Request the cancellation of running tasks.

        Parameters
        ----------
        cancellations : Iterable[Task]
            The tasks to be cancelled.
        """
        if not cancellations:
            return

        cancel_coros = [self.launcher.cancel(task) for task in cancellations]
        results = await asyncio.gather(*cancel_coros, return_exceptions=True)

        for task, coro_result in zip(cancellations, results, strict=True):
            if isinstance(coro_result, BaseException):
                msg = f"An error occurred while cancelling `{task.step.name}`: {coro_result}"
                self.log.error(msg)
            else:
                msg = f"The orchestrator requested cancellation of: {task.step.name}"
                self.log.warning(msg)
                self.planner.store(task.step.name, KEY_STATUS, task.status)

    def set_callback(
        self,
        event: t.Literal["launched"],
        func: Callable[[_THandle], Awaitable[None]],
    ) -> None:
        match event:
            case "launched":
                attr_name = "_on_launched"
            case _:
                msg = f"Invalid launcher callback event specified: {event}"
                raise ValueError(msg)

        setattr(self, attr_name, func)


class RunRequest(ConfiguredBaseModel):
    command: list[str] = Field(default_factory=list[str])
    environment: dict[str, str] = Field(default_factory=dict[str, str])


class RunRequestCommandFormatter(ModelFormatter[RunRequest]):
    """Format a `RunRequest` as a CLI command."""

    def _to_string(self, value: RunRequest) -> str:
        variables = " ".join(f"{k}='{v}'" for k, v in value.environment.items())
        cmd = " ".join(shlex.quote(token) for token in value.command)

        return f"{variables} {cmd}".strip()


def check_environment() -> None:
    """Verify the environment is configured correctly.

    Raises
    ------
    ValueError
        If required environment variables are missing or empty.
    """
    required_vars: set[str] = {ENV_CSTAR_RUNID}

    for key in required_vars:
        if not os.getenv(key, ""):
            msg = f"Missing required environment variable: {key}"
            raise ValueError(msg)


def configure_environment(
    output_dir: Path | None = None,
    run_id: str | None = None,
    updates: Mapping[str, str] | None = None,
) -> None:
    """Configure environment variables required by the runner.

    Parameters
    ----------
    output_dir : Path | None
        The directory where outputs will be written.
    run_id : str | None
        The unique identifier for an execution of the workplan.
    updates : Mapping[str, str] | None
        Additional environment variable updates.
    """
    if output_dir:
        os.environ[ENV_CSTAR_DATA_HOME] = output_dir.expanduser().resolve().as_posix()

    if run_id:
        os.environ[ENV_CSTAR_RUNID] = slugify(run_id)

    if updates:
        os.environ.update(updates)


register_representer(Status, intenum_representer)
