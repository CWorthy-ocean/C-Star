import asyncio
import sys
import typing as t
from abc import abstractmethod
from fnmatch import fnmatch
from pathlib import Path
from typing import TYPE_CHECKING, Final, override

from cstar.applications.core import (
    ApplicationDefinition,
    ArtifactKind,
    ArtifactSpec,
    BuildSupport,
    RunnerRequest,
    RunnerResult,
    get_application,
    register_application,
)
from cstar.applications.ucla_roms.migration import (
    UclaRomsSchemaAdapter2025v1,
    UclaRomsSchemaAdapterV2V21,
    UclaRomsSchemaAdapterV3V4,
    UclaRomsSchemaAdapterV21V3,
)
from cstar.applications.ucla_roms.models import APP_NAME, UclaRomsBlueprint
from cstar.applications.ucla_roms.resume import prepare_resume_blueprint
from cstar.applications.ucla_roms.transforms import (
    CarbonateSensitivityDirective,
    ContinuanceDirective,
    NestingDirective,
)
from cstar.base.env import ENV_CSTAR_DISABLE_BUILD_CACHE
from cstar.base.exceptions import CstarError
from cstar.base.feature import is_flag_enabled
from cstar.base.log import get_logger
from cstar.base.utils import slugify
from cstar.entrypoint.config import get_service_config
from cstar.entrypoint.runner import BlueprintRunner, create_parser
from cstar.execution.handler import ExecutionHandler, ExecutionStatus
from cstar.io.build_cache import BuildReuse
from cstar.orchestration.manifest import Product
from cstar.orchestration.models import (
    Application,
    Blueprint,
)
from cstar.orchestration.serialization import register_representer, strenum_representer
from cstar.orchestration.transforms import (
    DirectiveConfig,
)
from cstar.roms.build_key import (
    BUILD_IDENTITY_ENTRY,
    BUILD_KEY_ENTRY,
    BUILD_ORIGIN_ENTRY,
    CACHE_DIGEST_ENTRY,
    EXE_SHA256_ENTRY,
    read_build_record,
    recorded_key_digest,
)
from cstar.roms.file_system import (
    BUILD_RECORD_NAME,
    CPPDEFS_FILE_NAME,
    GENERATED_NAMELIST_NAME,
    ROMS_EXECUTABLE_NAME,
    RomsFileSystemManager,
)
from cstar.roms.outputs import (
    OUTPUT_FILE_PATTERN,
    OUTPUT_STREAMS,
    warn_on_restart_start_date_mismatch,
)

if TYPE_CHECKING:
    from collections.abc import Collection, Sequence

    from cstar.entrypoint.config import ServiceConfiguration
    from cstar.roms.simulation import ROMSSimulation


_APP_NAME_LONG: t.Literal["UCLA-ROMS simulation runner"] = "UCLA-ROMS simulation runner"
log = get_logger(__name__)

CARBONATE_PERTURBATION_VARIABLES: Final[tuple[str, ...]] = (
    "*_source",
    "*_ALT_CO2",
    "*_ALT_CO2_*",
    "ALK*",
    "DIC*",
    "hALK*",
    "hDIC*",
    "int_z_ALK*",
    "int_z_DIC*",
    "FG_CO2",
    "pCO2SURF",
    "pH",
    "PH",
    "CO3",
    "MARBL_PH_3D",
    "MARBL_PH_SURF",
)
"""The perturbed carbonate variables of a MARBL CDR run and their `_ALT_CO2`
baselines, in every form a file holds them (`ALK`, `hALK_avg`, the boundary
`ALK_north`, ...), and every CDR source, including the CDR-lite tracer sources
(`*_source`)."""

TRomsBlueprint = t.TypeVar("TRomsBlueprint", bound=Blueprint)


def output_products(output_dir: Path, root: Path, *, use_pio: bool) -> list[Product]:
    """Describe the ROMS output files in a directory by stream, timestamp and format.

    Only classifies by file name: the declared patterns own each file's size, and
    any file this skips is still declared by the catch-all output pattern.

    Parameters
    ----------
    output_dir : Path
        The directory holding the joined output files.
    root : Path
        The step root that product paths are relative to.
    use_pio : bool
        Whether the run wrote its output through ParallelIO.

    Returns
    -------
    list[Product]
        One product per file named like a ROMS output, sorted by name.
    """
    # both sides resolved, so a symlinked step root still contains its output
    root = root.resolve()
    products: list[Product] = []
    for path in sorted(output_dir.resolve().glob("*.nc")):
        match = OUTPUT_FILE_PATTERN.match(path.name)
        if match is None:
            continue
        if not path.is_relative_to(root):
            log.debug(f"Skipping {path}: it is not under the step root {root}")
            continue
        row = next((r for r in OUTPUT_STREAMS if fnmatch(match["stem"], r[0])), None)
        kind, base = (row[1], row[2]) if row else (ArtifactKind.output, {})
        products.append(
            Product(
                kind=kind.value,
                path=path.relative_to(root).as_posix(),
                metadata={
                    **base,
                    "stream": match["stream"],
                    "timestamp": match["timestamp"],
                    "format": "pio" if use_pio else "joined",
                },
            )
        )
    return products


def roms_artifacts(
    fs: RomsFileSystemManager,
    *,
    executable: Path,
    extra_config: "Sequence[ArtifactSpec]" = (),
) -> list[ArtifactSpec]:
    """Declare the files every ROMS application's run leaves in its step root.

    The files the model's file layout fixes: the joined output streams, the
    namelist C-Star generates, the MARBL configuration and the run log. An
    application adds the files its model alone has, and says where its
    executable is.

    Parameters
    ----------
    fs : RomsFileSystemManager
        The file layout of the run's working directory; a manager on a
        placeholder root is enough, since only its paths are read.
    executable : Path
        The compiled model, under `fs.root_dir`.
    extra_config : Sequence[ArtifactSpec]
        Further configuration files the model reads, declared after the
        namelist.

    Returns
    -------
    list[ArtifactSpec]
        The joined output files by stream (the streams other steps consume under
        their own kinds) and every other `output/*.nc` file, the namelist,
        `extra_config`, `marbl_in`, the executable and the run log, in that
        order.
    """

    def rel(path: Path) -> str:
        return path.relative_to(fs.root_dir).as_posix()

    streams = [
        ArtifactSpec(
            kind=kind,
            pattern=rel(fs.output_dir / f"{stem}.*.nc"),
            metadata=dict(metadata),
        )
        for stem, kind, metadata in OUTPUT_STREAMS
    ]
    return [
        *streams,
        ArtifactSpec(kind=ArtifactKind.output, pattern=rel(fs.output_dir / "*.nc")),
        ArtifactSpec(
            kind=ArtifactKind.config,
            pattern=rel(fs.run_dir / GENERATED_NAMELIST_NAME),
            metadata={"role": "namelist"},
        ),
        *extra_config,
        ArtifactSpec(
            kind=ArtifactKind.config,
            pattern=rel(fs.runtime_code_dir / "marbl_in"),
            metadata={"role": "marbl_in"},
        ),
        ArtifactSpec(kind=ArtifactKind.build, pattern=rel(executable)),
        ArtifactSpec(kind=ArtifactKind.log, pattern=rel(fs.logs_dir / "*.out")),
    ]


class RomsSimulationRunner(BlueprintRunner[TRomsBlueprint]):
    """Worker class to run a `ROMSSimulation` from a blueprint.

    The lifecycle is the same for every ROMS application: refuse a launch
    outside a scheduler job, build the simulation (from a derived blueprint when
    resuming), set it up, build and pre-run it, launch it, and post-run it. An
    application's runner names its simulation class and how its blueprint is
    resumed.
    """

    simulation: Final["ROMSSimulation"]
    """The simulation instance created from the blueprint."""
    _handler: ExecutionHandler | None = None
    """The execution handler for the simulation."""

    @classmethod
    @abstractmethod
    def _simulation_class(cls) -> "type[ROMSSimulation]":
        """Return the simulation class this runner builds from its blueprint.

        Resolved when the runner is constructed, not at import, because
        `cstar.roms.simulation` imports this package.

        Returns
        -------
        type[ROMSSimulation]
        """

    @classmethod
    @abstractmethod
    def _resume_blueprint(cls, blueprint_uri: str) -> str:
        """Derive the blueprint a resumed attempt runs from.

        Parameters
        ----------
        blueprint_uri : str
            The URI of the interrupted attempt's blueprint.

        Returns
        -------
        str
            The URI of the blueprint that continues from the interrupted
            attempt's last usable restart, or `blueprint_uri` unchanged when
            there is none.
        """

    def __init__(
        self,
        request: RunnerRequest[TRomsBlueprint],
        service_cfg: "ServiceConfiguration",
    ) -> None:
        """Initialize the runner with the supplied configuration.

        Parameters
        ----------
        request: RunnerRequest[TRomsBlueprint]
            A request containing information about the simulation to run

        service_cfg: ServiceConfiguration
            Configuration for modifying behavior of the service process.

        Raises
        ------
        CstarError
            If the model would launch outside a scheduler job on a system that
            has a scheduler (see `ROMSSimulation.check_launch_location`). A
            pre-run never launches the model, so it is never refused.
        """
        super().__init__(request, service_cfg)

        simulation_class = self._simulation_class()

        # refuse before anything is derived or written: a refusal that reached
        # the service's shutdown would replace a prior attempt's step record
        if not self.request.pre_run:
            simulation_class.check_launch_location()

        # a resumed attempt runs from a derived blueprint that continues from
        # the interrupted attempt's last usable restart; the original is kept
        blueprint_uri = self.request.blueprint_uri
        if self.request.resume:
            blueprint_uri = self._resume_blueprint(blueprint_uri)

        self.simulation = simulation_class.from_blueprint(blueprint_uri)
        self.simulation.name = slugify(self.simulation.name)

    def _build_reuse(self) -> BuildReuse | None:
        """Say how this job uses the shared build cache.

        Only an application whose `build_support` is `BuildSupport.AHEAD` uses
        the cache. Any other (the GPU model, `BuildSupport.IN_JOB`) compiles in
        its job, and its simulation refuses a `BuildReuse`.

        Returns
        -------
        BuildReuse or None
            The run's pin directory and the submit's rebuild request, or `None`
            when the application does not build ahead or
            `CSTAR_DISABLE_BUILD_CACHE` is set: the job then compiles its own
            build and shares nothing.
        """
        app = get_application(self.blueprint.application)
        if app.build_support is not BuildSupport.AHEAD:
            return None
        if is_flag_enabled(ENV_CSTAR_DISABLE_BUILD_CACHE):
            self.log.info(
                f"The build cache is off ({ENV_CSTAR_DISABLE_BUILD_CACHE}=1): "
                "compiling ROMS in this step"
            )
            return None
        return BuildReuse(
            pins_dir=self.request.build_pins,
            rebuild_request=self.request.rebuild_request,
        )

    def _report_build(self) -> None:
        """Report the executable the step runs, and where it came from.

        Reads the step's build record and adds a product for the executable
        carrying its digest and the record's key digest, origin, identity and
        cache entry, so the step record says whether the step compiled or adopted
        its build. A record with no executable digest (the GPU model's, which
        never uses the build cache) adds nothing: the step record still lists the
        executable the application declares. Never raises: record-keeping does
        not stop a run.
        """
        try:
            sim = self.simulation
            # the record sits beside the executable build() or attach() set
            if sim.exe_path is None:
                return
            exe_path = Path(sim.exe_path)
            record = read_build_record(exe_path.parent / BUILD_RECORD_NAME)
            if record is None:
                self.log.debug("No build record to report the build from")
                return
            exe_sha256 = record.get(EXE_SHA256_ENTRY)
            if not exe_sha256:
                self.log.debug("The build record holds no executable digest")
                return
            path = exe_path.relative_to(sim.fs_manager.root_dir).as_posix()
            metadata: dict[str, str | int | float | list[str]] = {}
            recorded_key = record.get(BUILD_KEY_ENTRY)
            if isinstance(recorded_key, dict):
                metadata["build_key_digest"] = recorded_key_digest(recorded_key)
            for entry in (
                BUILD_ORIGIN_ENTRY,
                BUILD_IDENTITY_ENTRY,
                CACHE_DIGEST_ENTRY,
            ):
                if value := record.get(entry):
                    metadata[entry] = str(value)
            self.products.append(
                Product(
                    kind=ArtifactKind.build.value,
                    path=path,
                    digest=f"sha256:{exe_sha256}",
                    metadata=metadata,
                )
            )
        except Exception as ex:
            self.log.debug(f"Unable to describe the build: {ex}")

    @override
    def _on_start(self) -> None:
        super()._on_start()

        if not self.simulation:
            msg = "Simulation creation failed. Unable to execute simulation runner"
            raise RuntimeError(msg)

        ic = self.simulation.initial_conditions
        if ic is not None and self.simulation.start_date is not None:
            warn_on_restart_start_date_mismatch(
                ic.source.location, self.simulation.start_date, log=self.log
            )

        # a stop (a scheduler's SIGTERM) ends start-up at the next of these checks,
        # so a stopped step neither clobbers, builds nor launches the model after it
        if self._stopping("the simulation's setup"):
            return

        if self.request.resume:
            self.log.info("Resuming simulation from its existing working directory")
            self.simulation.attach()
            self._report_build()
            self._mark_staged()
        else:
            self.log.trace("Setting up simulation")
            self.simulation.setup(
                clobber=self.request.clobber,
                build_reuse=self._build_reuse(),
            )
            if self._stopping("the build"):
                return
            self.log.trace("Building simulation")
            self.simulation.build()
            self._report_build()
            if self._stopping("the pre-run"):
                return
            self.log.trace("Executing simulation pre-run")
            self.simulation.pre_run()
            self._mark_staged()

            if self.request.pre_run:
                plan = self.simulation.prepare_launch(job_name=self.request.name)
                self.log.info(
                    "Pre-run complete; the model was not launched. "
                    "Prepared command: %s (in %s)",
                    plan.command,
                    plan.run_path,
                )
                # a terminal state stops the service before its event loop
                # starts, so neither `run` nor post-run is reached
                self.add_state(ExecutionStatus.COMPLETED)
                return

        if self._stopping("the model launch"):
            return
        self.log.trace("Starting simulation.")
        self._handler = self.simulation.run(job_name=self.request.name)

    @override
    async def run(self) -> RunnerResult[TRomsBlueprint]:
        """Execute the c-star simulation."""
        if self._handler is None:
            msg = "Simulation did not start up successfully"
            self.add_state(ExecutionStatus.FAILED, msg)
            raise CstarError(msg)

        try:
            await self._handler.updates(seconds=1.0)
            status = self._handler.status
            if status == ExecutionStatus.FAILED:
                self.add_state(status, ["ROMS execution reported a failed status"])
            else:
                self.add_state(status)
        except Exception as ex:
            msg = "An error occurred while running the simulation"
            self.log.exception(msg)
            self.add_state(ExecutionStatus.FAILED, [msg, str(ex)])

        return self.result

    @override
    def _on_iteration_complete(self) -> None:
        """Perform post-processing after each iteration of the main event loop."""
        super()._on_iteration_complete()
        if self.state.status == ExecutionStatus.COMPLETED:
            self.simulation.post_run()
            # reporting never changes the outcome: the declared patterns still
            # list the files at shutdown, without this metadata
            try:
                self.products.extend(
                    output_products(
                        self.simulation.fs_manager.output_dir,
                        self.blueprint.effective_working_dir,
                        use_pio=self.simulation.use_pio,
                    )
                )
            except Exception as ex:
                self.log.warning(f"Unable to describe the output files: {ex}")
        elif ExecutionStatus.is_terminal(self.state.status):
            msg = "Skipping simulation post-run; simulation did not complete."
            self.log.debug(msg)


class UclaRomsRunner(RomsSimulationRunner[UclaRomsBlueprint]):
    """Worker class to run c-star simulations."""

    @classmethod
    @override
    def _simulation_class(cls) -> "type[ROMSSimulation]":
        from cstar.roms.simulation import ROMSSimulation

        return ROMSSimulation

    @classmethod
    @override
    def _resume_blueprint(cls, blueprint_uri: str) -> str:
        return prepare_resume_blueprint(blueprint_uri)


@register_application
class UclaRomsApplication(ApplicationDefinition[UclaRomsBlueprint, UclaRomsRunner]):
    name: str = APP_NAME
    long_name: str = _APP_NAME_LONG
    runner = UclaRomsRunner
    blueprint = UclaRomsBlueprint
    directives = (
        ContinuanceDirective,
        NestingDirective,
        CarbonateSensitivityDirective,
    )
    resumable = True
    pre_runnable = True
    build_support = BuildSupport.AHEAD
    migrations = (
        UclaRomsSchemaAdapter2025v1,
        UclaRomsSchemaAdapterV2V21,
        UclaRomsSchemaAdapterV21V3,
        UclaRomsSchemaAdapterV3V4,
    )

    @override
    def clobbered_dirs(self, root: Path) -> "Sequence[Path]":
        """Name the directory a clobbered ROMS step empties.

        Parameters
        ----------
        root : Path
            The step's working directory.

        Returns
        -------
        Sequence[Path]
            The step's `output/` directory.
        """
        return (RomsFileSystemManager(root).output_dir,)

    @override
    def build_ahead(
        self,
        blueprint: UclaRomsBlueprint,
        *,
        rebuild: bool = False,
        fresh: "Collection[Path]" = (),
        pins_dir: Path | None = None,
        rebuild_request: str = "",
    ) -> Path:
        """Make sure the shared build cache holds the ROMS build of `blueprint`.

        See `ROMSSimulation.build_ahead`.

        Parameters
        ----------
        blueprint : UclaRomsBlueprint
            The step's merged blueprint.
        rebuild : bool
            Rebuild a matching entry that already exists, unless it is in `fresh`.
        fresh : Collection[Path]
            Entries this submit has already rebuilt.
        pins_dir : Path, optional
            The run's pin directory.
        rebuild_request : str
            A submit's request for one fresh build; empty when there is none.

        Returns
        -------
        Path
            The build cache entry holding the build.
        """
        # deferred: `cstar.roms.simulation` imports this package
        from cstar.roms.simulation import ROMSSimulation

        return ROMSSimulation.build_ahead(
            blueprint,
            rebuild=rebuild,
            fresh=fresh,
            pins_dir=pins_dir,
            rebuild_request=rebuild_request,
        )

    @override
    def blueprint_problems(self, blueprint: UclaRomsBlueprint) -> "Sequence[str]":
        """Name what this machine lacks for a UCLA-ROMS run of `blueprint`.

        Parameters
        ----------
        blueprint : UclaRomsBlueprint
            The blueprint to check.

        Returns
        -------
        Sequence[str]
            The missing NETCDFHOME or PNETCDFHOME a ParallelIO build needs, when
            `partitioning.use_pio` is true (see
            `PIOExternalCodeBase.dependency_problem`); otherwise empty.
        """
        if not blueprint.partitioning.use_pio:
            return ()

        # deferred: the codebase modules are only needed when ParallelIO is on
        from cstar.pio.external_codebase import PIOExternalCodeBase

        problem = PIOExternalCodeBase.dependency_problem()
        return (problem,) if problem else ()

    @override
    def artifacts(self, blueprint: UclaRomsBlueprint) -> "Sequence[ArtifactSpec]":
        """Declare the files a UCLA-ROMS run leaves in its step root.

        Parameters
        ----------
        blueprint : UclaRomsBlueprint
            The blueprint of the UCLA-ROMS step.

        Returns
        -------
        Sequence[ArtifactSpec]
            The joined output files by stream (the streams other steps consume
            under their own kinds), the namelist, cppdefs and MARBL configuration
            the model read, the executable and the run log.
        """
        # a manager on a placeholder root only spells the layout; it touches no disk
        fs = RomsFileSystemManager(Path("/"))
        cppdefs = fs.compile_time_code_dir / CPPDEFS_FILE_NAME
        return roms_artifacts(
            fs,
            executable=fs.compile_time_code_dir / ROMS_EXECUTABLE_NAME,
            extra_config=[
                ArtifactSpec(
                    kind=ArtifactKind.config,
                    pattern=cppdefs.relative_to(fs.root_dir).as_posix(),
                    metadata={"role": "cppdefs"},
                )
            ],
        )

    @override
    def protected_variables(self) -> "Sequence[str]":
        """Name the variables compression keeps exact in UCLA-ROMS output.

        Returns
        -------
        Sequence[str]
            Variable names and glob patterns (`roms_protected_variables`).
        """
        return roms_protected_variables()


def roms_protected_variables() -> tuple[str, ...]:
    """The variables compression keeps exact in UCLA-ROMS output, on CPU or GPU.

    Both members of each carbonate perturbation pair (a tracer and its
    `_ALT_CO2` baseline): an analysis takes their difference, which after
    months is far below float32 resolution. And every variable another step
    reads from this output: the CDR metrics inputs (`_cdr`), the carbonate
    sensitivities a CDR-LiTE run reads as forcing (`_cdrgas`), and the
    boundary fluxes and thicknesses the upscaler builds CDR forcing from
    (`_uscl`).

    Returns
    -------
    tuple[str, ...]
        Variable names and glob patterns.
    """
    # deferred: application registration stays light
    from cstar.applications.cdr_metrics import CDR_METRICS_VARIABLES
    from cstar.applications.upscaler import UPSCALER_INPUT_VARIABLES
    from cstar.roms.input_dataset import CARBONATE_SENSITIVITY_VARIABLES

    return tuple(
        dict.fromkeys(
            (
                *CARBONATE_PERTURBATION_VARIABLES,
                *CDR_METRICS_VARIABLES,
                *CARBONATE_SENSITIVITY_VARIABLES,
                *UPSCALER_INPUT_VARIABLES,
            )
        )
    )


def main() -> int:
    """Parse CLI arguments and run a c-star worker.

    Triggers the `Service` lifecycle of a `Worker` and runs a blueprint based on
    any supplied parameters.

    Returns
    -------
    int
        The exit code of the worker script. Returns 0 on success, 1 on failure.
    """
    try:
        parser = create_parser()
        args = parser.parse_args()
    except SystemExit as ex:
        print(str(ex))
        return 1

    service_cfg = get_service_config(args.log_level, name="UclaRomsRunner")

    blueprint_uri = str(args.blueprint_uri)
    if args.directives:
        blueprint_uri = DirectiveConfig.apply_directives(args.directives, blueprint_uri)

    request = RunnerRequest(
        blueprint_uri,
        UclaRomsBlueprint,
        resume=args.resume,
        pre_run=args.pre_run,
        clobber=args.clobber,
        build_pins=args.build_pins,
        rebuild_request=args.rebuild_request,
        step=args.step,
    )

    try:
        runner = UclaRomsRunner(request, service_cfg)
        asyncio.run(runner.execute())
        if runner.outcome != ExecutionStatus.COMPLETED:
            if runner.result.errors:
                print(f"Errors occurred: {', '.join(runner.result.errors)}")
            return 1
    except CstarError as ex:
        print(f"An error occurred during the simulation: {ex}")
        return 1
    except Exception as ex:
        print(f"An unexpected exception occurred during the simulation: {ex}")
        return 1

    return 0


register_representer(Application, strenum_representer)


if __name__ == "__main__":
    rc = main()
    sys.exit(rc)
