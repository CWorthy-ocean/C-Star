import enum
import importlib
import importlib.util
import typing as t
from collections.abc import Collection, Sequence
from dataclasses import dataclass, field
from datetime import UTC, datetime
from importlib.metadata import entry_points
from itertools import chain
from pathlib import Path

from pydantic import Field

from cstar.base.adapter import SchemaAdapter
from cstar.base.application_names import canonical_application
from cstar.base.log import get_logger
from cstar.execution.file_system import is_remote_resource, local_copy
from cstar.execution.handler import ExecutionStatus
from cstar.orchestration.models import (
    BlueprintCore,
    BlueprintIdentity,
    ComputeNeeds,
    ConfiguredBaseModel,
)
from cstar.orchestration.serialization import (
    SerializableModel,
    deserialize,
    load_blueprint,
)

if t.TYPE_CHECKING:
    from cstar.entrypoint.config import ServiceConfiguration
    from cstar.orchestration.transforms import Directive
    from cstar.system.toolchain import ToolchainName

JOBFILE_DATE_FORMAT: t.Final[str] = "%Y%m%d_%H%M%S"
"""The `strftime` format of the timestamp in a generated job name."""

APP_PLUGIN_GROUP: t.Final[str] = "cstar.applications"
"""Entry-point group third-party packages use to register applications.

A published packaging contract: installed plugins name this group in their own
``pyproject.toml``, so it must not change when the package layout does. It
coincides with :data:`BUILTIN_APP_PACKAGE` today only by convention.
"""

BUILTIN_APP_PACKAGE: t.Final[str] = "cstar.applications"
"""Package holding the in-tree application modules, one per application name."""

REMOVED_TRANSFORMS_ATTR: t.Final[str] = "applicable_transforms"
"""A removed application attribute that `register_application` warns about.

Schedule-time transforms declared there ran before each step of the application;
C-Star stopped reading them when the time-splitting transform was removed.
"""

log = get_logger(__name__)


class HasApplication(SerializableModel, t.Protocol):
    @property
    def application(self) -> str: ...


TBlueprint = t.TypeVar("TBlueprint", bound=HasApplication)
TTransformable = t.TypeVar("TTransformable", bound=SerializableModel)


class RunnerRequest(t.Generic[TBlueprint]):
    """Generic request containing configuration required to execute an application
    via Blueprint.
    """

    name: str | None = None
    """User-friendly name for the process (or job) handling the request."""
    blueprint_uri: str
    """The URI of a blueprint to be used to parameterize the application."""
    directive_uri: str
    """The URI of a file containing directive configuration."""
    bp_type: type[TBlueprint]
    """The type of blueprint that the URI will be deserialized into."""
    _bp: TBlueprint | None = None
    """The deserialized blueprint."""
    resume: bool = False
    """Whether the runner should continue a failed prior attempt in the
    blueprint's working directory instead of starting fresh. Only honoured by
    applications whose `ApplicationDefinition.resumable` is `True`."""
    pre_run: bool = False
    """Whether the runner should perform every stage before its model launch
    and then stop, leaving the working directory for a later attempt to attach
    to. Only honoured by applications whose
    `ApplicationDefinition.pre_runnable` is `True`."""
    clobber: bool = False
    """Whether the runner should empty the blueprint's working directory before
    starting fresh. Cannot be combined with `resume`."""
    step: str = ""
    """The workplan step this run executes; empty for a standalone run, which
    writes its own run manifest."""
    build_pins: Path | None = None
    """The run's build pin directory, through which the runner adopts its model's
    build instead of compiling it. Only honoured by applications whose
    `ApplicationDefinition.build_support` is `BuildSupport.AHEAD`; ignored by a
    resumed run."""
    rebuild_request: str = ""
    """The submit's request for one fresh build (``--rebuild`` on submit): a
    non-empty id makes the job compile and replace the cached build instead of
    adopting one. Honoured like `build_pins`."""

    def __init__(
        self,
        uri: str,
        bp_type: type[TBlueprint],
        name: str = "",
        directive_uri: str = "",
        *,
        resume: bool = False,
        pre_run: bool = False,
        clobber: bool = False,
        step: str = "",
        build_pins: Path | None = None,
        rebuild_request: str = "",
    ) -> None:
        """Initialize the request instance.

        Parameters
        ----------
        name : str
            User-friendly name for the process (or job) handling the request.
        uri : str
            The URI of a blueprint to be used to parameterize the application.
        bp_type : type[TBlueprint]
            The type of blueprint that the path will be deserialized into.
        directive_uri : str
            The URI of a file containing directive configuration for a runner.
        resume : bool
            Whether to continue a failed prior attempt in the blueprint's
            working directory instead of starting fresh. Only meaningful for
            applications whose `ApplicationDefinition.resumable` is `True`.
        pre_run : bool
            Whether to perform every stage before the model launch and then
            stop. Only meaningful for applications whose
            `ApplicationDefinition.pre_runnable` is `True`.
        clobber : bool
            Whether to empty the blueprint's working directory before starting
            fresh. Cannot be combined with `resume`.
        step : str
            The workplan step this run executes; empty for a standalone run.
        build_pins : Path | None
            The run's build pin directory. Only meaningful for applications whose
            `ApplicationDefinition.build_support` is `BuildSupport.AHEAD`; a
            resumed run ignores it. Not exclusive with `resume`.
        rebuild_request : str
            The submit's request for one fresh build; empty when there is none.
            Honoured like `build_pins`.
        """
        self.blueprint_uri = uri.strip()
        self.bp_type = bp_type
        self.name = name.strip() or RunnerRequest._generate_job_name()
        self.directive_uri = directive_uri.strip()
        if resume and pre_run:
            msg = "A request cannot both resume a prior attempt and stop before the launch (pre_run)"
            raise ValueError(msg)
        if resume and clobber:
            msg = "A request cannot both resume a prior attempt and empty its working directory (clobber)"
            raise ValueError(msg)
        self.resume = resume
        self.pre_run = pre_run
        self.clobber = clobber
        self.step = step.strip()
        self.build_pins = build_pins
        self.rebuild_request = rebuild_request

    @property
    def application(self) -> str:
        """Return the string identifying the application that will be executed.

        Returns
        -------
        str
        """
        return self.blueprint.application

    @property
    def blueprint(self) -> TBlueprint:
        """Return the deserialized blueprint instance.

        Returns
        -------
        TBlueprint
        """
        if self._bp is None:
            with local_copy(str(self.blueprint_uri)) as local_path:
                self._bp = load_blueprint(
                    local_path,
                    self.bp_type,
                    anchor=not is_remote_resource(str(self.blueprint_uri)),
                )
        return self._bp

    @classmethod
    def _generate_job_name(cls) -> str:
        """Generate a unique job name based on the current date and time.

        Returns
        -------
        str
        """
        now_utc = datetime.now(UTC)
        formatted_now_utc = now_utc.strftime(JOBFILE_DATE_FORMAT)
        return f"cstar_worker_{formatted_now_utc}"


@dataclass
class RunnerState:
    """The state of a runner task at a given point in time."""

    status: ExecutionStatus = field(default=ExecutionStatus.UNSUBMITTED)
    """The final status of the application."""
    errors: list[str] = field(default_factory=list[str])
    """The error messages produced by the application."""
    timestamp: t.Final[str] = field(
        default_factory=lambda: datetime.now(UTC).strftime("%Y%m%d%H%M%S"),
        init=False,
        compare=False,
    )
    """When the state occurred."""


class RunnerResult(t.Generic[TBlueprint]):
    """Specifies details about the result of running an application."""

    request: RunnerRequest[TBlueprint]
    """The request that was handled and produced the result."""
    _states: list[RunnerState]
    """State transitions for the blueprint process recorded during the runner lifecycle."""

    def __init__(
        self,
        request: RunnerRequest[TBlueprint],
        state: Sequence[RunnerState] | RunnerState,
        errors: list[str] | None = None,
    ) -> None:
        """Initialize the result instance.

        Parameters
        ----------
        request : RunnerRequest[TBlueprint]
            The request that was handled and produced the result.
        status : ExecutionStatus | None
            The final status of the application.
        errors : list[str] | None
            The error messages produced by the appplication.
        state : Sequence[RunnerState] | RunnerState
            The state(s) of the application.
        """
        self.request = request
        self._errors = errors or []
        self._states = []

        if isinstance(state, RunnerState):
            self._states.append(state)
        else:
            list(map(self.add_state, state))

    @property
    def states(self) -> Sequence[RunnerState]:
        """Return all unique states encountered by the runner."""
        return self._states

    @property
    def state(self) -> RunnerState:
        """Return the latest state encountered by the runner."""
        return self._states[-1]

    @property
    def errors(self) -> Sequence[str]:
        """Return all recorded error messages."""
        return list(
            chain.from_iterable(item.errors for item in self._states if item.errors),
        )

    def add_state(self, state: RunnerState) -> bool:
        """Add the state to the state history, while dropping duplicate states.

        Parameters
        ----------
        state : RunnerState
            A state to be added to the history.

        Returns
        -------
        bool
            `True` when the state is stored, `False` when duplicated.
        """
        last_state = self._states[-1] if self._states else None

        old = last_state.status if last_state else None
        new = state.status

        unseen_status = old is None or old != new
        seen_errors = set(self.errors)
        unseen_errors = set(state.errors).difference(seen_errors)

        if unseen_status or unseen_errors:
            old = last_state.status if last_state else None
            new = state.status

            self._states.append(state)

            msg = f"Runner transitioned from {old} to {new}"
            log.trace(msg)
            return True

        return False


class XRunner(t.Protocol, t.Generic[TBlueprint]):
    """Core API required to be a hosted BlueprintRunner."""

    def __init__(
        self,
        request: RunnerRequest[TBlueprint],
        service_cfg: "ServiceConfiguration",
    ) -> None:
        """Initialize a runner instance.

        Parameters
        ----------
        request : RunnerRequest[TBlueprint]
            The request containing configuration for executing an application.
        service_cfg : ServiceConfiguration
            Configuration options for the execution of an application in a service.
        """
        ...

    @property
    def blueprint(self) -> TBlueprint:
        """Return the deserialized blueprint instance."""
        ...

    @property
    def request(self) -> RunnerRequest[TBlueprint]:
        """Return the request containing configuration for executing the application."""
        ...

    @property
    def result(self) -> RunnerResult[TBlueprint] | None:
        """Return the runner result object used to record state transitions of
        the executing blueprint.

        Returns
        -------
        RunnerResult[TBlueprint]
        """
        ...

    @property
    def state(self) -> RunnerState:
        """Return the current state of the application."""
        ...

    async def run(self) -> RunnerResult[TBlueprint]:
        """Execute the application.

        Returns
        -------
        RunnerResult[TBlueprint]
        """
        ...


class Transform(t.Protocol, t.Generic[TTransformable]):
    """Protocol for a class that transforms a step into one or more
    new steps.
    """

    def __call__(self, step: TTransformable) -> Sequence[TTransformable]:
        """Apply the transform to a step.

        Parameters
        ----------
        step : Step
            The step to be transformed

        Returns
        -------
        Iterable[Step]
            Zero-to-many steps resulting from applying the transform.
        """
        ...

    @staticmethod
    def suffix() -> str:
        """Return the standard prefix to be used when persisting
        a resource modified by this transform.
        """
        ...


TRunner = t.TypeVar("TRunner")


class ArtifactKind(enum.StrEnum):
    """The closed set of kinds a step's products are classified as in its step record.

    Model-specific detail, such as a ROMS output stream, goes in a product's
    metadata, not here. `config` is a file the model read as configuration, which
    one is `metadata["role"]` (e.g. `cppdefs`, `namelist`, `marbl_in`); `build` is
    a compiled executable. A ROMS stream another step or directive consumes is a
    kind of its own, so the consumer can find it by kind: `gas_exchange` (the
    carbonate sensitivities `carbonate-sensitivity-from` reads), `upscaling` (the
    boundary tracer fluxes the upscaler reads) and `cdr_output` (CDR diagnostics);
    the boundary extraction a nested run reads is `boundary_forcing` with
    `metadata["role"]` `child`. Every other stream is `output`. `analysis` is a
    dataset a step computes from other steps' output, which one is
    `metadata["role"]` (e.g. `cdr_metrics`).
    """

    grid = "grid"
    initial_conditions = "initial_conditions"
    boundary_forcing = "boundary_forcing"
    surface_forcing = "surface_forcing"
    tidal_forcing = "tidal_forcing"
    river_forcing = "river_forcing"
    cdr_forcing = "cdr_forcing"
    restart = "restart"
    history = "history"
    average = "average"
    output = "output"
    gas_exchange = "gas_exchange"
    upscaling = "upscaling"
    cdr_output = "cdr_output"
    analysis = "analysis"
    emitted_blueprint = "emitted_blueprint"
    config = "config"
    build = "build"
    log = "log"
    figure = "figure"
    other = "other"


class EmittedBlueprint(ConfiguredBaseModel):
    """Describes a blueprint an application's run publishes for a deferred
    downstream step, so a workplan author can predict it without running the
    producer.
    """

    filename: str
    """The file the producing step publishes into its `output/` dir."""
    application: str
    """The application the emitted blueprint targets."""
    producer: BlueprintIdentity
    """The reference the emitted blueprint's `provenance.derived_from` records
    for the blueprint that produces it."""
    compute_needs: ComputeNeeds
    """What the emitted blueprint's run needs; the workplan records it on the
    deferred step."""
    start_date: datetime
    """The start of the emitted blueprint's run."""
    end_date: datetime
    """The end of the emitted blueprint's run."""
    use_pio: bool
    """Whether the emitted blueprint's build uses ParallelIO."""
    grid_filename: str
    """Base name of the grid netCDF the emitted blueprint references, under the
    producing step's `input_datasets`."""

    @property
    def cpus_needed(self) -> int:
        """The CPU count the emitted blueprint's run requires (``compute_needs.tasks``)."""
        return self.compute_needs.tasks

    @property
    def single_node(self) -> bool:
        """Whether the emitted blueprint's run must fit on a single node
        (``compute_needs.single_node``).
        """
        return self.compute_needs.single_node


class ArtifactSpec(ConfiguredBaseModel):
    """Declares a pattern an application's run leaves products at, so the step
    record can list them without the application walking its working directory.
    """

    kind: ArtifactKind
    """The kind of product the pattern matches."""
    pattern: str
    """A glob relative to the step root; `**` is allowed. Only files match, never directories."""
    metadata: dict[str, str | int | float | list[str]] = Field(default_factory=dict)
    """Metadata every matching product starts with; a runtime hook may add to it."""


class BuildSupport(enum.StrEnum):
    """How an application's model is compiled, which decides what ``--build-first``
    does with its steps.
    """

    NONE = "none"
    """Nothing to compile: a Python application. ``--build-first`` skips it."""
    IN_JOB = "in_job"
    """Compiled in the step's own job only. ``--build-first`` says so and leaves it."""
    AHEAD = "ahead"
    """Can be compiled on the submit host into the shared build cache
    (`ApplicationDefinition.build_ahead`), from which the step's job copies it."""


class ApplicationDefinition(t.Protocol, t.Generic[TBlueprint, TRunner]):
    """The contract establishing the metadata needed by the system
    to orchestrate tasks using their blueprints.
    """

    name: str
    """A short, unique name used to identify the application."""
    long_name: str
    """A user-friendly display name for the application."""
    runner: type[TRunner]
    """The runner that executes the application blueprints."""
    blueprint: type[TBlueprint]
    """The blueprint containing the application configuration."""
    directives: Sequence[type["Directive"]] = ()
    """Directives a step of this application may declare; schedule-time validation rejects any other key."""
    migrations: Sequence[type[SchemaAdapter]] | None = None
    """The available adapters for performing schema migrations."""
    resumable: bool = False
    """Whether the runner honours `RunnerRequest.resume`, continuing a failed
    prior attempt in the blueprint's working directory instead of starting
    fresh."""
    pre_runnable: bool = False
    """Whether the runner honours `RunnerRequest.pre_run`, performing every
    stage before its model launch and then stopping so a later attempt can
    attach to the prepared working directory."""
    clobber_after_failure: bool = True
    """Whether a step whose prior attempt failed is emptied (clobbered) when it
    runs again, unless it is resumed. An application whose runner reuses only
    work it can vouch for sets it `False`, so a retry keeps that work."""
    build_support: BuildSupport = BuildSupport.NONE
    """How the application's model is compiled: not at all, only in the step's
    job, or also ahead on the submit host (`build_ahead`)."""
    toolchain: "ToolchainName" = "cpu"
    """The system toolchain profile (compiler, MPI, modules) the runner builds
    and runs with: `cpu`, or `gpu` for an application whose model runs on GPUs
    (`ucla_roms_gpu`)."""

    @property
    def schema_version(self) -> str:
        """The schema version this build of C-Star writes for the application's blueprints."""
        model = t.cast("type[ConfiguredBaseModel]", self.blueprint)
        return str(model.model_fields["schema_version"].default)

    def clobbered_dirs(self, root: Path) -> Sequence[Path]:
        """Name the directories whose files a clobbered run of a step deletes.

        The launcher warns at submit when they hold files from an earlier attempt.

        Parameters
        ----------
        root : Path
            The step's working directory.

        Returns
        -------
        Sequence[Path]
            The directories under `root`; empty when there is nothing to warn about.
        """
        return ()

    def emitted_blueprint(self, blueprint: TBlueprint) -> "EmittedBlueprint | None":
        """Describe the blueprint this application's run will publish for a deferred
        downstream step.

        Parameters
        ----------
        blueprint : TBlueprint
            The blueprint of the producing step.

        Returns
        -------
        EmittedBlueprint | None
            The predicted emitted blueprint, or `None` when the application emits none.
        """
        return None

    def build_ahead(
        self,
        blueprint: TBlueprint,
        *,
        rebuild: bool = False,
        fresh: "Collection[Path]" = (),
        pins_dir: Path | None = None,
        rebuild_request: str = "",
    ) -> Path:
        """Make sure the shared build cache holds the build of `blueprint`.

        Asked only of an application whose `build_support` is
        `BuildSupport.AHEAD`, on the submit host before any job is queued. With
        `pins_dir` the build is pinned for the run, and the step's job adopts it
        through the pin (`RunnerRequest.build_pins`) instead of compiling it.

        Parameters
        ----------
        blueprint : TBlueprint
            The step's merged blueprint (its overrides applied).
        rebuild : bool
            Rebuild a matching entry that already exists (the step is clobbered),
            unless it is among `fresh`.
        fresh : Collection[Path]
            Entries this submit has already rebuilt, which `rebuild` keeps.
        pins_dir : Path, optional
            The run's pin directory: a usable pin is returned without building,
            and the pin moves to a build made here.
        rebuild_request : str
            A submit's request for one fresh build; empty when there is none.

        Returns
        -------
        Path
            The build cache entry holding the build.

        Raises
        ------
        NotImplementedError
            Always, for an application that does not build ahead.
        """
        msg = f"Application {self.name!r} does not build ahead"
        raise NotImplementedError(msg)

    def blueprint_problems(self, blueprint: TBlueprint) -> Sequence[str]:
        """Name the problems that would refuse `blueprint` before its run starts.

        `cstar blueprint check` reports them after the schema passes, and
        scheduling a workplan (`cstar workplan submit`, `cstar blueprint submit`,
        `cstar workplan check`) refuses a step whose merged blueprint has any,
        before a job is queued. A deferred step's blueprint does not exist until
        its producer runs, so it is not checked at schedule time. Check what the
        blueprint decides and what this machine must provide for it (a library
        location the build reads, for example); no data is staged or generated.
        Both callers also ask `unfilled_problems`, for fields a directive may fill.

        Parameters
        ----------
        blueprint : TBlueprint
            A blueprint that passed schema validation.

        Returns
        -------
        Sequence[str]
            One message per problem; empty when the application finds none.
        """
        return ()

    def unfilled_problems(
        self, blueprint: TBlueprint, filled: frozenset[str]
    ) -> Sequence[str]:
        """Name what `blueprint` needs before its run that nothing sets.

        A blueprint may leave a field to a directive that fills it when the step
        starts (`Directive.FILLS`), so its model accepts it without the field.
        Scheduling a workplan (`cstar workplan submit`, `cstar blueprint submit`,
        `cstar workplan check`) calls this with the fields the step's directives
        fill, next to `blueprint_problems`; `cstar blueprint check` calls it with
        none, since a blueprint file has no directives. Return a problem for a
        field the run needs that the blueprint leaves unset and `filled` does not
        name.

        Parameters
        ----------
        blueprint : TBlueprint
            A blueprint that passed schema validation.
        filled : frozenset[str]
            The top-level fields the step's directives set when it starts.

        Returns
        -------
        Sequence[str]
            One message per problem; empty when the application finds none.
        """
        return ()

    def blueprint_warnings(self, blueprint: TBlueprint) -> Sequence[str]:
        """Name what a user should see before a run of `blueprint` that does not refuse it.

        `cstar blueprint check` prints them after the problems pass, scheduling a
        workplan logs them for each step, and the application may log them when it
        runs. A warning never stops a run; what would stop it belongs in
        `blueprint_problems`.

        Parameters
        ----------
        blueprint : TBlueprint
            A blueprint that passed schema validation.

        Returns
        -------
        Sequence[str]
            One message per warning; empty when the application has none.
        """
        return ()

    def artifacts(self, blueprint: TBlueprint) -> Sequence[ArtifactSpec]:
        """Declare the products a run of the blueprint leaves in its working directory.

        The runner expands the patterns at shutdown. When patterns overlap, the
        first spec wins. Kinds are strict here and read leniently from records
        (`Product.known_kind`).

        Parameters
        ----------
        blueprint : TBlueprint
            The blueprint of the producing step.

        Returns
        -------
        Sequence[ArtifactSpec]
            The patterns, in priority order; empty when the application declares none.
        """
        return ()

    def protected_variables(self) -> Sequence[str]:
        """Name the variables of this application's data files that compression
        must keep exact.

        A protected variable is never cast to float32 or quantized by
        `cstar run compress`; it is only chunked and deflated. Coordinates and
        time variables are always kept exact and need not be listed.

        Returns
        -------
        Sequence[str]
            Variable names or glob patterns; empty when every variable may be
            reduced, `("*",)` when none may.
        """
        return ()


_TAnyApp: t.TypeAlias = ApplicationDefinition[t.Any, t.Any]
_registry: dict[str, type[_TAnyApp]] = {}
_AppDef = t.TypeVar("_AppDef", bound=_TAnyApp)


def get_application_name(path: Path) -> str:
    """Retrieve the application name from a blueprint file.

    Parameters
    ----------
    path : Path
        The path to a file containing a blueprint.

    Returns
    -------
    str
    """
    if not path.exists():
        msg = f"Blueprint file not found at {str(path)!r}"
        raise FileNotFoundError(msg)

    base_bp = deserialize(path, BlueprintCore)
    return base_bp.application


def register_application(
    klass: type[_AppDef],
) -> type[_AppDef]:
    """Register the decorated type as an available Application."""
    if getattr(klass, REMOVED_TRANSFORMS_ATTR, ()):
        log.warning(
            f"Application {klass.name!r} declares {REMOVED_TRANSFORMS_ATTR!r}, "
            "which C-Star no longer reads, so those transforms do not run; "
            "declare the steps they produced in the workplan instead."
        )
    _registry[klass.name] = klass
    log.trace(f"Registered {klass.__name__!r} application context")
    return klass


def _load_builtin_application(name: str) -> None:
    """Import the in-tree ``{BUILTIN_APP_PACKAGE}.{name}`` module, if it exists.

    Parameters
    ----------
    name : str
        The application name being resolved.

    Notes
    -----
    A missing module is not an error -- the name may belong to an installed
    plugin, which the caller tries next. A module that exists but fails to
    import *is* an error: the ``ImportError`` propagates rather than being
    reported as a missing application.
    """
    module = f"{BUILTIN_APP_PACKAGE}.{name}"

    if importlib.util.find_spec(module) is None:
        log.trace(f"No built-in application module {module!r} for {name!r}")
        return

    importlib.import_module(module)


def _load_app_entry_point(name: str) -> None:
    """Load a third-party application via the ``cstar.applications`` entry-point group.

    Parameters
    ----------
    name : str
        The application name being resolved.

    Notes
    -----
    Reached only once the in-tree lookup has come up empty, so an installed
    plugin can never shadow a built-in application.
    """
    for ep in entry_points(group=APP_PLUGIN_GROUP, name=name):
        try:
            ep.load()
        except Exception:
            log.warning(f"Unable to load application plugin {name!r} from {ep.value!r}")

        if name in _registry:
            return


def get_application(name: str) -> ApplicationDefinition[t.Any, t.Any]:
    """Get an application from the application registry.

    Returns
    -------
    Application
        The application matching the supplied name

    Raises
    ------
    ValueError
        if no registered application is associated with this classification

    Notes
    -----
    Applications are discovered, in order, from:

    1. The in-tree ``{BUILTIN_APP_PACKAGE}.{name}`` module.
    2. The :data:`APP_PLUGIN_GROUP` entry-point group -- installed third-party
       plugins.

    Each step is attempted only while *name* is still unregistered. A plugin
    therefore can never shadow a built-in application: a name that resolves in
    step 1 never reaches step 2, and the plugin claiming it is never imported.

    An earlier name of an application (see
    :data:`~cstar.base.application_names.APPLICATION_ALIASES`) resolves to the
    application that replaced it, so all three lookups see the current name.
    """
    name = canonical_application(name)

    if name not in _registry:
        _load_builtin_application(name)

    if name not in _registry:
        _load_app_entry_point(name)

    if application := _registry.get(name):
        log.trace(f"Located application context {application.__name__!r} for {name!r}")
        return application()

    msg = f"No application for {name!r}"
    raise ValueError(msg)


def get_app_for_blueprint(path: Path) -> ApplicationDefinition[t.Any, t.Any]:
    """Retrieve the appropriate application for a blueprint.

    Parameters
    ----------
    path : Path
        The path to a file containing a blueprint.

    Returns
    -------
    ApplicationDefinition[t.Any, t.Any]
    """
    name = get_application_name(path)
    return get_application(name)
