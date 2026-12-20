import copy
import dataclasses
import json
import logging
import os
import re
import shlex
import shutil
import warnings
from concurrent.futures import ThreadPoolExecutor
from contextlib import contextmanager, suppress
from dataclasses import dataclass
from datetime import datetime, timedelta
from enum import StrEnum
from functools import partial
from itertools import chain, pairwise
from pathlib import Path
from typing import TYPE_CHECKING, Any, ClassVar, Final, Optional, TypeVar, cast

import yaml
from pydantic import ValidationError

from cstar.applications.ucla_roms.adapter import (
    AddtlCodeAdapter,
    BoundaryForcingAdapter,
    CarbonateSensitivityAdapter,
    CdrForcingAdapter,
    CodebaseAdapter,
    DiscretizationAdapter,
    ForcingCorrectionAdapter,
    GridAdapter,
    InitialConditionAdapter,
    MARBLAdapter,
    NestingInfoAdapter,
    OfflineFluxCorrectionAdapter,
    OfflinePhysicsAdapter,
    PIOAdapter,
    RiverForcingAdapter,
    SurfaceForcingAdapter,
    TidalForcingAdapter,
)
from cstar.applications.ucla_roms.models import APP_NAME, UclaRomsBlueprint
from cstar.base.additional_code import AdditionalCode
from cstar.base.env import (
    ENV_CSTAR_ALLOW_LOGIN_NODE_RUN,
    ENV_CSTAR_DEBUG_BUILD_MODE,
    ENV_CSTAR_SYSTEM,
)
from cstar.base.exceptions import CstarError, CstarExpectationFailed
from cstar.base.feature import is_flag_enabled
from cstar.base.utils import (
    _dict_to_tree,
    _get_sha256_hash,
    _run_cmd,
    cpus_available,
    deep_merge,
    slugify,
)
from cstar.entrypoint.utils import ARG_CLOBBER
from cstar.execution.file_system import (
    LockTimeoutError,
    is_remote_resource,
    remove_files,
    rotate_file,
    symlink_relative,
)
from cstar.execution.handler import ExecutionStatus
from cstar.execution.local_process import LocalProcess
from cstar.io.build_cache import (
    BuildReuse,
    entry_locked,
    new_staging_dir,
    publish_build,
)
from cstar.io.constants import SourceClassification
from cstar.io.source_data import SourceData
from cstar.io.stager import CACHE_LOCK_TIMEOUT
from cstar.marbl.external_codebase import MARBLExternalCodeBase
from cstar.orchestration.serialization import load_blueprint
from cstar.pio.external_codebase import PIOExternalCodeBase
from cstar.roms.build_entry import (
    BuildCopy,
    RomsBuildEntry,
    adopted_build_problems,
    entry_path,
)
from cstar.roms.build_key import (
    BUILD_IDENTITY_ENTRY,
    BUILD_KEY_ENTRY,
    BUILD_ORIGIN_ENTRY,
    CACHE_DIGEST_ENTRY,
    EXE_SHA256_ENTRY,
    MAKE_VARIABLE_BUILD_MODE,
    MAKE_VARIABLE_COMPILER,
    MAKE_VARIABLE_MARBL,
    MAKE_VARIABLE_MPI_WRAPPER,
    MAKE_VARIABLE_PIO,
    MAKE_VARIABLE_USER_LDFLAGS,
    MAKEDEFS_USER_OPTIONS,
    PIN_DRIFT_MAKE_VARIABLES,
    BuildOrigin,
    RomsBuildIdentity,
    RomsBuildKey,
    build_provenance,
    dependency_prefixes,
    kept_build_refusal,
    read_build_record,
    resume_refusal,
    reuse_refusal,
    shell_make_variables,
)
from cstar.roms.build_pins import RomsBuildPin, RunPin, pin_key_refusal
from cstar.roms.build_verification import (
    assert_single_toolchain_stack,
    compiler_version,
    explicit_mpi_wrapper,
    resolved_mpi_wrapper,
    rpath_link_flags,
    verify_roms_linkage,
)
from cstar.roms.discretization import ROMSDiscretization
from cstar.roms.external_codebase import (
    ADOPTED_TOOLS_DIR_NAME,
    ROMSExternalCodeBase,
    put_tools_on_path,
)
from cstar.roms.file_system import (
    BUILD_RECORD_NAME,
    CPPDEFS_FILE_NAME,
    GENERATED_NAMELIST_NAME,
    ROMS_EXECUTABLE_NAME,
    RomsFileSystemManager,
)
from cstar.roms.forcing_window import (
    FileTimes,
    files_in_window,
    read_file_times,
    uncovered_variables,
)
from cstar.roms.input_dataset import (
    CARBONATE_SENSITIVITY_REMEDY,
    CARBONATE_SENSITIVITY_VARIABLES,
    OFFLINE_FLUX_COR_DT_ATTRIBUTE,
    OFFLINE_FLUX_COR_DT_TOLERANCE,
    OFFLINE_FLUX_COR_FLUX_FROM_ATTRIBUTE,
    OFFLINE_FLUX_COR_OPEN_SIDES_ATTRIBUTE,
    OFFLINE_FLUX_COR_RIVER_ATTRIBUTE,
    OFFLINE_FLUX_COR_STEP_TOLERANCE,
    OFFLINE_FLUX_COR_TIME_VARIABLE,
    OFFLINE_FLUX_COR_VARIABLES,
    OFFLINE_SWFLX_SOURCE_ATTRIBUTE,
    OFFLINE_SWFLX_SOURCE_NONE,
    OFFLINE_SWFLX_SOURCE_SAVED_PREFIX,
    RecordedReferenceDate,
    ROMSBoundaryForcing,
    ROMSCarbonateSensitivity,
    ROMSCdrForcing,
    ROMSForcingCorrections,
    ROMSInitialConditions,
    ROMSInputDataset,
    ROMSModelGrid,
    ROMSNestingInfo,
    ROMSOfflineFluxCorrection,
    ROMSOfflinePhysics,
    ROMSRiverForcing,
    ROMSSurfaceForcing,
    ROMSTidalForcing,
    days_per_unit,
    first_piece_with_records,
    missing_carbonate_sensitivity_variables,
    netcdf_dimension_size,
    netcdf_variable_names,
    read_netcdf_header,
    read_time_axis,
)
from cstar.roms.namelist import (
    OFFLINE_BULK_HEIGHT_KEYS,
    OFFLINE_SWFLX_UNITS,
    OFFLINE_SWFLX_VARIABLE,
    OFFLINE_TIME_NAME_DEFAULT,
    ONLINE_SETTINGS_ATTRIBUTE,
    ExtractDataSettingsV0_12_0,
    RomsNamelistBase,
    extract_root_name_problems,
    is_offline,
    long_child_name_problems,
    namelist_schema_for_ref,
    namelist_schema_named,
    offline_physics_variables,
    offline_settings_of,
    offline_time_name,
    online_advection_differences,
    online_bulk_height_differences,
    per_child_value,
)
from cstar.roms.outputs import (
    DEFAULT_CHILD_NAME,
    OUTPUT_ROOT_NAME,
    BoundaryFile,
    restart_timestamp,
)
from cstar.roms.precheck import (
    ALWAYS_BUILT_CPPDEFS,
    NamelistConsistencyError,
    applies_to,
    averages_end_on_marbl_step_applies_to_schema,
    check_averages_end_on_marbl_step,
    check_file_name_lengths,
    check_forcing_file_count,
    check_marbl_step_ceiling,
    check_output_periods_divisible_by_dt,
    check_output_streams_divide_rst,
    check_output_written_in_window,
    output_period_drift_warnings,
)
from cstar.simulation import Simulation
from cstar.system.manager import (
    DOCS_MACHINES_URL,
    get_sysmgr,
    outside_scheduler_job,
    warn_once,
)
from cstar.system.scheduler import SUBMITTABLE_FAMILIES, ranks_per_node

if TYPE_CHECKING:
    from collections.abc import Collection, Iterator, Mapping, Sequence

    from cstar.base.external_codebase import ExternalCodeBase
    from cstar.execution.file_system import JobFileSystemManager
    from cstar.execution.handler import ExecutionHandler
    from cstar.roms.input_dataset import NetcdfHeader
    from cstar.roms.namelist import OfflineSettings, RomsNamelistV0_17_0


MAKE_OPTION_YES: Final[str] = "yes"
"""The value of a `make` build option that is on."""

MAKE_OPTION_NO: Final[str] = "no"
"""The value of a `make` build option that is off."""


def _join_workers(n_procs: int) -> int:
    """Count the threads that join output files at once.

    The join runs on the node where the model ran and never uses more threads
    than the model had ranks, so a small run on a login node (allowed with
    `CSTAR_ALLOW_LOGIN_NODE_RUN=1`) does not start `ncjoin`s on a quarter of a
    large login node's cores.

    Parameters
    ----------
    n_procs : int
        The number of processes the model ran on.

    Returns
    -------
    int
        A quarter of the CPUs this process may run on (see `cpus_available`),
        capped at `n_procs`, and at least 1.
    """
    return max(1, min(cpus_available() // 4, n_procs))


def _ncjoin_wildcard(
    wildcard_pattern: str, input_dir: Path, output_dir: Path, logger: logging.Logger
) -> None:
    """Spatially join netcdfs matching the wildcard pattern using ncjoin, move the joined output to output_dir, and
    remove the unjoined outputs, restarts included.

    Parameters
    ----------
    wildcard_pattern : str
        The wildcard pattern to match for files within input_dir.
    input_dir : Path
        Location of the partitioned netcdfs to be joined.
    output_dir : Path
        Location to move the joined output to.
    logger : logging.Logger
        Logger object to post log messages to.
    """
    logger.info(f"Spatial join of netCDF files {wildcard_pattern!r} starting")
    _run_cmd(
        f"ncjoin {wildcard_pattern}",
        cwd=input_dir,
        raise_on_error=True,
    )
    joined_file = input_dir / wildcard_pattern.replace(".*.nc", ".nc")
    out_file = joined_file.rename(output_dir / joined_file.name)

    logger.info(f"Spatial join of {str(out_file)!r} is complete")

    remove_files(input_dir, wildcard_pattern)


def _extract_data_join_wildcard(
    wildcard_pattern: str,
    input_dir: Path,
    output_dir: Path,
    logger: logging.Logger,
    children: "Sequence[str]",
) -> None:
    """Spatially join netcdfs matching the wildcard pattern using extract_data_join,
    move the joined output to output_dir, and remove the unjoined outputs.

    Parameters
    ----------
    wildcard_pattern : str
        The wildcard pattern to match for files within input_dir.
    input_dir : Path
        Location of the partitioned netcdfs to be joined.
    output_dir : Path
        Location to move the joined output to.
    logger : logging.Logger
        Logger object to post log messages to.
    children : Sequence[str]
        The names of the child grids; each one's joined boundary file is moved.
    """
    logger.info(f"Spatial extract/join of netCDF files {wildcard_pattern!r} starting")
    _run_cmd(
        f"extract_data_join {wildcard_pattern}",
        cwd=input_dir,
        raise_on_error=True,
    )

    out_file_name = wildcard_pattern.replace(".*.nc", ".nc")
    _, out_file_timestamp_dot_nc = out_file_name.split(".", maxsplit=1)

    joined_files = [
        input_dir / f"{name}{BoundaryFile.SUFFIX}.{out_file_timestamp_dot_nc}"
        for name in children
    ]
    for name, joined_file in zip(children, joined_files, strict=True):
        if not joined_file.exists():
            raise FileNotFoundError(
                f"extract_data_join left no file for child {name!r} "
                f"({joined_file.name}); found "
                f"{sorted(p.name for p in input_dir.glob('*.nc'))}"
            )
    out_files = [f.rename(output_dir / f.name) for f in joined_files]

    ocean_file_name = f"ocean.{out_file_timestamp_dot_nc}"
    ocean_file = input_dir / ocean_file_name
    ocean_file.unlink(missing_ok=True)

    remove_files(input_dir, wildcard_pattern)

    logger.info(f"Spatial extract/join of {[str(f) for f in out_files]} is complete")


class IOLayout(StrEnum):
    """How a ROMS run's input and output files are laid out on disk."""

    PARTITIONED = "partitioned"
    """C-Star partitions the input files per rank before the run and joins the
    per-rank outputs from `temp_output` into `output` after it."""

    JOINED = "joined"
    """The model reads whole input files and writes whole output files straight
    into `output`: no partitioning and no join."""


@dataclass(frozen=True)
class StagedNamelist:
    """The namelist a blueprint's run reads, composed without staging its inputs."""

    namelist: RomsNamelistBase
    """The runtime namelist with `namelist_overrides` and the run length (`ntimes`)."""
    roms_start: datetime | None
    """The model time ROMS starts from; none if the blueprint sets no start."""


@dataclass(frozen=True)
class LaunchPlan:
    """What is needed to launch ROMS once a simulation is prepared."""

    command: str
    """The shell command that launches ROMS."""
    run_path: Path
    """The directory ROMS is launched from."""
    output_file: Path
    """The file ROMS stdout is written to."""
    runtime_settings_file: Path
    """The generated ROMS namelist."""


def _codebase_environment(
    codebases: "Collection[ExternalCodeBase | None]",
) -> dict[str, str | None]:
    """Read the variables that setting up codebases writes: `PATH` and each root variable.

    Parameters
    ----------
    codebases : Collection[ExternalCodeBase | None]
        The codebases to be set up.

    Returns
    -------
    dict[str, str | None]
        Each variable's value, `None` for one that is unset.
    """
    names = ["PATH", *(c.root_env_var for c in codebases if c is not None)]
    return {name: os.environ.get(name) for name in names}


def _restore_environment(before: "Mapping[str, str | None]") -> None:
    """Put back variables read by `_codebase_environment`; unset those that had none."""
    for name, value in before.items():
        if value is None:
            os.environ.pop(name, None)
        else:
            os.environ[name] = value


@contextmanager
def _restored_codebase_environment(
    codebases: "Collection[ExternalCodeBase | None]",
) -> "Iterator[None]":
    """Put back the variables that setting up codebases writes.

    Codebase setup exports each codebase's root variable and prepends to `PATH`.
    A submit process that builds ahead must not carry those into the jobs it
    queues or the builds it makes next, since they name a staging directory that
    is renamed away. Only these variables are restored, not the whole
    environment, so a toolchain module load stays.

    Parameters
    ----------
    codebases : Collection[ExternalCodeBase | None]
        The codebases to be set up.

    Yields
    ------
    None
        While the codebases are set up; on exit each variable has its earlier
        value, or is unset if it had none.
    """
    before = _codebase_environment(codebases)
    try:
        yield
    finally:
        _restore_environment(before)


class ROMSSimulation(Simulation):
    """A specialized `Simulation` subclass for configuring and running ROMS (Regional
    Ocean Modeling System) simulations.

    This class extends `Simulation` to provide ROMS-specific functionality, including managing
    model grids, forcing files, and discretization parameters. It also facilitates the setup,
    execution, and post-processing of ROMS simulations.

    Attributes
    ----------
    name : str
        The name of this simulation.
    directory : Path
        The local directory in which this simulation will be prepared and executed.
    start_date : str or datetime
        The starting date of the simulation.
    end_date : str or datetime
        The ending date of the simulation.
    valid_start_date : str or datetime
        The earliest allowed start date, based on, e.g. the availability of input data.
    valid_end_date : str or datetime
        The latest allowed end date, based on, e.g., the availability of input data.
    codebase : ExternalCodeBase
        The repository containing the base source code for this simulation.
    marbl_codebase : MARBLExternalCodeBase
        The repository containing the base source code for MARBL (Marine Biogeochemistry Library).
    use_pio : bool
        Whether ROMS uses the ParallelIO library for input/output.
    pio_codebase : PIOExternalCodeBase
        The repository containing the source code for the ParallelIO library (if use_pio is True).
    io_layout : IOLayout
        How input and output files are laid out: `PARTITIONED` (C-Star
        partitions inputs and joins outputs) or `JOINED` (the model reads and
        writes whole files; always so with `use_pio`).
    auto_tiling : bool
        Whether the tiling layout is determined automatically rather than from
        `discretization.n_procs_x`/`n_procs_y`. NOTE: this feature is in development.
    namelist_overrides : dict[str, dict[str, Any]]
        Mapping of ROMS namelist group to key/value overrides, layered onto the
        runtime namelist last, after C-Star's own derived settings.
    runtime_code : AdditionalCode
        Additional code needed by ROMS at runtime (e.g. a `.nml` Fortran namelist)
    roms_runtime_settings : RomsNamelistBase
        A validated namelist read from the runtime_code, with key parameters overridden
        from the simulation configuration.
    compile_time_code : AdditionalCode or None
        Additional ROMS source code to be included at compile time (e.g. a
        `cppdefs.opt`). Required by ucla-roms releases that read `cppdefs.opt`
        (before 0.17.0); optional from 0.17.0.
    model_grid : ROMSModelGrid
        The model grid used in the simulation.
    initial_conditions : ROMSInitialConditions
        Initial conditions for the simulation.
    tidal_forcing : ROMSTidalForcing
        Tidal forcing data used in the simulation.
    river_forcing : ROMSRiverForcing
        River inflow data specifying locations and fluxes.
    surface_forcing : list[ROMSSurfaceForcing]
        List of surface forcing datasets.
    boundary_forcing : list[ROMSBoundaryForcing]
        List of boundary forcing datasets.
    forcing_corrections : list[ROMSForcingCorrections]
        List of forcing correction datasets.
    carbonate_sensitivity : list[ROMSCarbonateSensitivity]
        List of carbonate sensitivity datasets read by a CDR-LiTE build.
    offline_physics : list[ROMSOfflinePhysics]
        List of saved-physics datasets an offline run reads.
    offline_flux_correction : list[ROMSOfflineFluxCorrection]
        The flux-correction file of an offline run with
        ``offline_settings.offline_flux_cor`` (at most one).
    exe_path : Path
        Path to the compiled ROMS executable.
    partitioned_files : List[Path]
        Paths to partitioned input files for distributed ROMS runs.
    input_datasets : list[ROMSInputDataset]
        A flat list of all input datasets attached to this simulation.
    codebases : list
        List of all external codebases in use (e.g., ROMS, MARBL).
    is_setup : bool
        True if all required components have been retrieved and configured locally.


    Methods
    -------
    setup()
        Configures and prepares the ROMS simulation environment.
    attach()
        Adopts a previously staged, built, and partitioned working directory
        instead of setting one up from scratch; used to resume an interrupted run.
    build(rebuild=False)
        Compiles the ROMS executable if necessary.
    pre_run()
        Performs pre-processing steps before execution.
    run(job_name=None)
        Launches the ROMS simulation as a local process.
    post_run()
        Processes model outputs after execution.

    See Also
    --------
    Simulation : Base class providing general simulation functionalities.
    """

    discretization: ROMSDiscretization
    runtime_code: AdditionalCode

    def __init__(
        self,
        name: str,
        directory: str | Path,
        discretization: "ROMSDiscretization",
        runtime_code: "AdditionalCode",
        compile_time_code: "AdditionalCode | None" = None,
        codebase: "ExternalCodeBase | None" = None,
        start_date: str | datetime | None = None,
        end_date: str | datetime | None = None,
        valid_start_date: str | datetime | None = None,
        valid_end_date: str | datetime | None = None,
        marbl_codebase: "MARBLExternalCodeBase | None" = None,
        model_grid: "ROMSModelGrid | None" = None,
        initial_conditions: "ROMSInitialConditions | None" = None,
        tidal_forcing: "ROMSTidalForcing | None" = None,
        river_forcing: "ROMSRiverForcing | None" = None,
        cdr_forcing: "ROMSCdrForcing | None" = None,
        nesting_info: "dict[str, ROMSNestingInfo] | None" = None,
        boundary_forcing: list["ROMSBoundaryForcing"] | None = None,
        surface_forcing: list["ROMSSurfaceForcing"] | None = None,
        forcing_corrections: list["ROMSForcingCorrections"] | None = None,
        carbonate_sensitivity: list["ROMSCarbonateSensitivity"] | None = None,
        offline_physics: list["ROMSOfflinePhysics"] | None = None,
        offline_flux_correction: list["ROMSOfflineFluxCorrection"] | None = None,
        use_pio: bool = False,
        pio_codebase: Optional["PIOExternalCodeBase"] = None,
        auto_tiling: bool = False,
        namelist_overrides: dict[str, dict[str, Any]] | None = None,
    ):
        """Initializes a `ROMSSimulation` instance.

        This constructor defines a ROMS simulation via its parameters, codebase,
        input datasets, and discretization settings. It validates inputs and establishes
        attributes required for simulation setup, execution, and post-processing.

        Parameters
        ----------
        name : str
            The name of the simulation.
        directory : str or Path
            Path to the directory where simulation files and outputs will be stored.
        discretization : ROMSDiscretization
            The discretization settings defining the ROMS grid resolution and time step.
        runtime_code : AdditionalCode, optional
            ROMS runtime configuration files (e.g. a `.nml` Fortran namelist) required for execution.
        compile_time_code : AdditionalCode, optional
            Additional source code or modifications needed for compiling ROMS (e.g. a
            `cppdefs.opt`). Required by ucla-roms releases that read `cppdefs.opt`
            (before 0.17.0); `build()` refuses a build without it for those.
        codebase : ExternalCodeBase, optional
            The ROMS source code repository to be used (a `ROMSExternalCodeBase`, or
            the GPU model's codebase for a subclass). If not provided, a default ROMS
            codebase will be used.
        start_date : str or datetime, optional
            The start date of the simulation. If not provided, it defaults to the valid start date.
        end_date : str or datetime, optional
            The end date of the simulation. If not provided, it defaults to the valid end date.
        valid_start_date : str or datetime
            The earliest allowed start date, based on, e.g. the availability of input data.
        valid_end_date : str or datetime
            The latest allowed end date, based on, e.g., the availability of input data.
        marbl_codebase : MARBLExternalCodeBase, optional
            External codebase for MARBL (Marine Biogeochemistry Library) integration.
            If not provided, a default MARBL codebase is used.
        model_grid : ROMSModelGrid
            The grid used by the ROMS simulation.
        initial_conditions : ROMSInitialConditions
            Initial conditions dataset specifying the starting ocean state.
        tidal_forcing : ROMSTidalForcing
            Tidal forcing dataset providing tidal components for the simulation.
        river_forcing: ROMSRiverForcing
            River forcing dataset providing river location and flux information.
        boundary_forcing : list[ROMSBoundaryForcing]
            List of datasets specifying boundary conditions for ROMS.
        surface_forcing : list[ROMSBoundaryForcing]
            List of surface forcing datasets (e.g., wind stress, heat flux).
        forcing_corrections : list[ROMSForcingCorrections], optional
            List of surface forcing correction datasets.
        carbonate_sensitivity : list[ROMSCarbonateSensitivity], optional
            List of carbonate sensitivity datasets (ddic_dco2/ddic_dalk) for a
            CDR-LiTE build that does not compute them online.
        offline_physics : list[ROMSOfflinePhysics], optional
            List of saved-physics datasets (the history or average output of an
            earlier run) for an offline run.
        offline_flux_correction : list[ROMSOfflineFluxCorrection], optional
            The flux-correction file of an offline run with
            ``offline_settings.offline_flux_cor``.
        use_pio : bool, optional
            If True, ROMS uses the ParallelIO library for input/output, reading and
            writing joined files directly: input datasets are not partitioned and
            outputs are not joined. Requires `#define PARALLEL_IO` in the
            compile-time `cppdefs.opt`; from ucla-roms 0.17.0 the build is made
            with `make PIO=yes`, and the namelist has no say.
        pio_codebase : PIOExternalCodeBase, optional
            External codebase for the ParallelIO library. Only valid alongside
            `use_pio=True`; if `use_pio` is True and no codebase is provided, a
            default ParallelIO codebase is used.
        auto_tiling : bool, optional
            If True, the tiling layout is determined automatically rather than
            from `discretization.n_procs_x`/`n_procs_y`. Requires `use_pio=True`.
            NOTE: this feature is in development.
        namelist_overrides : dict[str, dict[str, Any]], optional
            Mapping of ROMS namelist group to key/value overrides. These are
            layered onto the runtime namelist last, after C-Star's own derived
            settings, so they take precedence over anything C-Star would
            otherwise compute; list values replace the existing list wholesale.

        Raises
        ------
        TypeError
            If `surface_forcing` is not a list of `ROMSSurfaceForcing` instances.
            If `boundary_forcing` is not a list of `ROMSBoundaryForcing` instances.
            If `forcing_corrections` is not a list of `ROMSForcingCorrections` instances.
            If `carbonate_sensitivity` is not a list of `ROMSCarbonateSensitivity`
            instances.
            If `offline_physics` is not a list of `ROMSOfflinePhysics` instances.
            If `offline_flux_correction` is not a list of `ROMSOfflineFluxCorrection`
            instances.
        ValueError
            If `pio_codebase` is provided but `use_pio` is False.
            If `auto_tiling` is True but `use_pio` is False.
        """
        if discretization is None:
            raise ValueError(
                "Cannot construct a ROMSSimulation instance without a "
                + "ROMSDiscretization object, but could not find 'discretization' entry"
            )
        if runtime_code is None:
            raise ValueError(
                "Cannot construct a ROMSSimulation instance without runtime "
                + "code, but could not find 'runtime_code' entry"
            )
        self._check_compile_time_code(compile_time_code)

        super().__init__(
            name=name,
            directory=directory,
            discretization=discretization,
            codebase=codebase,
            runtime_code=runtime_code,
            compile_time_code=compile_time_code,
            start_date=start_date,
            end_date=end_date,
            valid_start_date=valid_start_date,
            valid_end_date=valid_end_date,
        )

        self._validate_input(model_grid)
        self.model_grid = model_grid

        self._validate_input(initial_conditions)
        self.initial_conditions = initial_conditions

        self._validate_input(tidal_forcing)
        self.tidal_forcing = tidal_forcing

        self._validate_input(river_forcing)
        self.river_forcing = river_forcing

        self._validate_input(cdr_forcing)
        self.cdr_forcing = cdr_forcing

        self.nesting_info: dict[str, ROMSNestingInfo] = (
            {} if nesting_info is None else nesting_info
        )
        self._validate_input(list(self.nesting_info.values()))

        self._validate_input(surface_forcing, ROMSSurfaceForcing)
        self.surface_forcing: list[ROMSSurfaceForcing] = (
            [] if surface_forcing is None else surface_forcing
        )

        self._validate_input(boundary_forcing, typecheck=ROMSBoundaryForcing)
        self.boundary_forcing = [] if boundary_forcing is None else boundary_forcing

        self._validate_input(forcing_corrections, typecheck=ROMSForcingCorrections)
        self.forcing_corrections = (
            [] if forcing_corrections is None else forcing_corrections
        )

        self._validate_input(carbonate_sensitivity, typecheck=ROMSCarbonateSensitivity)
        self.carbonate_sensitivity = (
            [] if carbonate_sensitivity is None else carbonate_sensitivity
        )

        self._validate_input(offline_physics, typecheck=ROMSOfflinePhysics)
        self.offline_physics = [] if offline_physics is None else offline_physics

        self._validate_input(
            offline_flux_correction, typecheck=ROMSOfflineFluxCorrection
        )
        self.offline_flux_correction = (
            [] if offline_flux_correction is None else offline_flux_correction
        )

        self.marbl_codebase = marbl_codebase

        if pio_codebase is not None and not use_pio:
            raise ValueError(
                "A 'pio_codebase' was provided but 'use_pio' is False. "
                "Set use_pio=True to run ROMS with the ParallelIO library."
            )
        self.use_pio = use_pio
        self.pio_codebase = pio_codebase or PIOExternalCodeBase() if use_pio else None

        if auto_tiling and not use_pio:
            raise ValueError(
                "'auto_tiling' is True but 'use_pio' is False. "
                "Set use_pio=True to use auto_tiling."
            )
        self.auto_tiling = auto_tiling
        self.namelist_overrides = namelist_overrides or {}

        self._find_namelist_file()
        # roms-specific
        self.exe_path: Path | None = None
        self._exe_hash: str | None = None
        # the namelist schema `exe_path` was built for, once `build()` or
        # `attach()` knows it
        self._namelist_schema: type[RomsNamelistBase] | None = None
        # schemas selected for a pin, so a repeated check does not resolve it again
        self._selected_schemas: dict[
            tuple[str | None, Path | None], type[RomsNamelistBase]
        ] = {}
        # how `setup()` was asked to use the shared build cache; `None` is not at all
        self._build_reuse: BuildReuse | None = None
        # the run's pin of this step's build identity, once `setup()` found one
        self._run_pin: RunPin | None = None

        self._execution_handler: ExecutionHandler | None = None

        # forcing-window trim: each source file is read once per launch
        self._file_times_memo: dict[str, tuple[str | None, FileTimes | None]] = {}
        self._window_memo: tuple[tuple[object, ...], frozenset[int]] | None = None
        # the partition of a partitioned source that held records, by dataset label
        self._preferred_piece: dict[str, int] = {}

    @classmethod
    def _check_compile_time_code(
        cls, compile_time_code: "AdditionalCode | None"
    ) -> None:
        """Check the compile-time code a simulation is constructed with.

        `None` is accepted: whether the build needs compile-time code depends on
        the ucla-roms release, which is known only once its codebase is staged
        (`build()` refuses `None` for a release that reads `cppdefs.opt`).

        An override point: a subclass whose build takes no compile-time code
        refuses any here.

        Parameters
        ----------
        compile_time_code : AdditionalCode or None
            The compile-time code the simulation was constructed with.
        """

    def _reads_cppdefs_opt(self, nml: RomsNamelistBase | None = None) -> bool:
        """Whether the pinned ucla-roms release reads a compile-time `cppdefs.opt`.

        The one place the release boundary is asked: every build step that differs
        across it (the compile-time code a build needs, the `make` options, the
        build-flag checks, the build switches the output checks read) asks this.
        Answered from the namelist schema the executable was built for (recorded
        by `build()`, read back by `attach()`), else the one selected for the pin;
        or, given a namelist, the schema it was read with.

        Parameters
        ----------
        nml : RomsNamelistBase, optional
            A namelist this simulation read, whose type is then the schema.

        Returns
        -------
        bool
            `True` for a release up to 0.16.0, which takes MARBL, ParallelIO and
            every feature switch from `cppdefs.opt`; `False` from 0.17.0, which
            takes them from the namelist and `make MARBL=... PIO=...`.
        """
        if nml is not None:
            return type(nml).reads_cppdefs_opt
        schema = self._namelist_schema or self._select_namelist_schema()
        return schema.reads_cppdefs_opt

    def _compile_time_code_required(self) -> bool:
        """Whether this build needs compile-time code: a ucla-roms release that
        reads `cppdefs.opt` does. An override point: a model built from its own
        source answers `False`.
        """
        return self._reads_cppdefs_opt()

    def _refuse_missing_compile_time_code(self) -> None:
        """Refuse a build without the compile-time code its release needs.

        Called by `setup()` once the codebase is staged (the release is known
        then, before the inputs are staged) and again by `build()`.

        Raises
        ------
        ValueError
            If there is no compile-time code and `_compile_time_code_required`.
        """
        if self.compile_time_code is None and self._compile_time_code_required():
            raise ValueError(
                "Unable to compile ROMSSimulation: ucla-roms "
                f"{self.codebase.source.checkout_target!r} reads a compile-time "
                f"{CPPDEFS_FILE_NAME}, so the blueprint needs code.compile_time "
                f"with a {CPPDEFS_FILE_NAME}."
            )

    def _find_namelist_file(self) -> None:
        """Identify the Fortran namelist (.nml) file from runtime code.

        This internal method checks the `ROMSSimulation.runtime_code.source`
        list for exactly one file ending in `.nml`, which is required to
        configure ROMS runtime settings.

        Raises
        ------
        RuntimeError
            If no `.nml` file or more than one is found in the runtime code files.
        """
        nml_files = [
            f.basename for f in self.runtime_code.source if f.basename.endswith(".nml")
        ]

        if not nml_files:
            raise RuntimeError("No .nml file was provided in runtime_code")

        if len(nml_files) > 1:
            raise RuntimeError(f"Only 1 .nml file is allowed. Got: {nml_files}")

        self._namelist_file = nml_files[0]

    T = TypeVar("T", bound=ROMSInputDataset)

    def _validate_input(
        self, inp: T | list[T] | None, typecheck: type[T] | None = None
    ) -> None:
        """Validates supplied input datasets in the context of this simulation.

        See subfunction docstrings for particulars on each check.

        Parameters
        ----------
        inp: ROMSInputDataset or list of ROMSInputDatasets
            datasets to be validated in the context of this simulation
        typecheck: type, optional, default None
            Used to confirm that datasets are all of expected type, e.g. if in a list
        """
        if not inp:
            return

        if typecheck:
            self._check_inputdataset_types(inp, expected_type=typecheck)

        # Check if InputDataset has dates to validate:
        undated = any(
            [isinstance(inp, d) for d in [ROMSModelGrid, ROMSForcingCorrections]]
        )

        if not undated:
            self._check_inputdataset_dates(inp)

        self._check_inputdataset_partitioning(inp)

        return

    def _check_inputdataset_types(
        self,
        inputdatasets: T | list[T],
        expected_type: type[T],
    ):
        """Validate the types of input datasets.

        For forcing types that may correspond to multiple ROMSInputDataset instances
        (ROMSSurfaceForcing, ROMSBoundaryForcing, ROMSForcingCorrections), ensure that
        the corresponding attribute is a list of instances of the correct type.

        Parameters
        ----------
        collection : list
            A list of dataset objects to validate.
        expected_type : type
            The expected type (e.g., `ROMSSurfaceForcing`).

        Raises
        ------
        TypeError
            If any item in the list is not an instance of `expected_type`.
        """
        if not isinstance(inputdatasets, list):
            inputdatasets = [
                inputdatasets,
            ]
        if not all([isinstance(ind, expected_type) for ind in inputdatasets]):
            raise TypeError(
                f"At least one of {[type(i) for i in inputdatasets]} is not {expected_type}."
            )

    def _check_inputdataset_partitioning(self, inp: T | list[T]) -> None:
        """If a ROMSInputDataset's source is already partitioned, confirm that the
        partitioning matches the processor distribution of the simulation and raise a
        ValueError if not.
        """
        for i in inp if isinstance(inp, list) else [inp]:
            if i.source_partitioning:
                if (i.source_np_xi != self.discretization.n_procs_x) or (
                    i.source_np_eta != self.discretization.n_procs_y
                ):
                    raise ValueError(
                        f"Cannot instantiate ROMSSimulation with "
                        f"n_procs_x={self.discretization.n_procs_x}, "
                        f"n_procs_y={self.discretization.n_procs_y} "
                        "when {inp.__class__.__name__} has partitioning "
                        f"({i.source_np_xi},{i.source_np_eta}) at source."
                    )

    def _check_inputdataset_dates(self, inp: T | list[T]) -> None:
        """Ensure input dataset date ranges align with the simulation date range.

        For each input dataset, this method verifies that its `start_date` and
        `end_date` match the simulation's `start_date` and `end_date` (or, for
        a list of datasets, a complementary bound on another dataset in the
        list).

        Raises
        ------
        ValueError
            If a dataset's date range does not align with the simulation (or,
            for a list, with another dataset in the list).

        Notes
        -----
        - `ROMSInitialConditions` datasets only have their `start_date` checked;
          `end_date` is not required or enforced for initial conditions.
        """

        def check_date_bound(inp: ROMSInputDataset, bound: str) -> None:
            """Raise if `bound` on `inp` mismatches this ROMSSimulation's."""
            sim_bound = getattr(self, bound)

            inp_bound = getattr(inp, bound, None)
            if inp_bound in (sim_bound, None):
                return
            raise ValueError(
                f"{bound} of {inp.__class__.__name__} ({inp_bound}) does not match that of "
                f"ROMSSimulation ({sim_bound})"
            )

        # For a single ROMSInputDataset, start and end must match simulation
        if not isinstance(inp, list):
            check_date_bound(inp, "start_date")
            if not isinstance(inp, ROMSInitialConditions):
                check_date_bound(inp, "end_date")
            return

        # For a list, depends on context: could be a list of sequential files or a list of different vars
        start_dates: list[datetime] = list(
            filter(None, [getattr(i, "start_date", None) for i in inp])
        )
        end_dates: list[datetime] = list(
            filter(None, [getattr(i, "end_date", None) for i in inp])
        )
        for i in inp:
            # check it either matches bounds of simulation OR another InputDataset:
            if (
                hasattr(i, "start_date")
                and (i.start_date not in [self.start_date, None])
                and not any([ed == i.start_date for ed in end_dates])
            ):
                raise ValueError(
                    f"Start date of {i.__class__.__name__} ({i.start_date}) does not match that of Simulation "
                    f"{self.start_date} or any corresponding InputDataset's 'end_date': \n {i}"
                )
            if (
                hasattr(i, "end_date")
                and (i.end_date not in [self.end_date, None])
                and not any([sd == i.end_date for sd in start_dates])
            ):
                raise ValueError(
                    f"End date of InputDataset {i.end_date} does not match that of Simulation "
                    f"{self.end_date} or any corresponding InputDataset's 'start_date': \n {i}"
                )

    @classmethod
    def _get_filesystem_manager(cls, directory: Path) -> "JobFileSystemManager":
        """Retrieve the manager for the simulation output directory structure."""
        return RomsFileSystemManager(directory)

    @property
    def fs_manager(self) -> RomsFileSystemManager:
        """Return the file system manager for the simulation."""
        return cast("RomsFileSystemManager", self._fs_manager)

    @property
    def default_codebase(self) -> "ExternalCodeBase":
        """Returns the default ROMS external codebase.

        This property provides a default instance of `ROMSExternalCodeBase` to be used
        if no codebase is explicitly provided during initialization.

        Returns
        -------
        ROMSExternalCodeBase
            A default instance of the ROMS external codebase.
        """
        return ROMSExternalCodeBase()

    @property
    def codebases(self) -> "list[ExternalCodeBase]":
        """Returns a list of external codebases associated with this ROMS simulation.

        This property includes both the primary ROMS external codebase and the
        MARBL external codebase (if applicable).

        Returns
        -------
        list
            A list containing the ROMS external codebase and MARBL external codebase.
        """
        items = [self.codebase]
        if self.marbl_codebase:
            items.append(self.marbl_codebase)
        if self.pio_codebase:
            items.append(self.pio_codebase)

        return items

    @property
    def io_layout(self) -> IOLayout:
        """How this simulation's input and output files are laid out.

        `JOINED` when `use_pio` is set (ParallelIO reads and writes whole
        files), otherwise `PARTITIONED`. A subclass whose model always reads and
        writes whole files overrides this.

        Returns
        -------
        IOLayout
        """
        return IOLayout.JOINED if self.use_pio else IOLayout.PARTITIONED

    @property
    def _forcing_datasets(self) -> list[ROMSInputDataset]:
        """Return every forcing input dataset ROMS reads through `frcfiles`.

        ROMS reads forcing variables by name from any file in `frcfiles`, so
        this is the set of datasets whose files it searches.
        """
        return [
            *filter(
                None,
                chain(
                    [self.tidal_forcing, self.river_forcing],
                    self.surface_forcing,
                    self.boundary_forcing,
                    self.forcing_corrections,
                    self.carbonate_sensitivity,
                    self.offline_physics,
                    self.offline_flux_correction,
                ),
            )
        ]

    def _time_name(
        self, inp: ROMSInputDataset, nml: "RomsNamelistBase | None" = None
    ) -> str | None:
        """The time variable ROMS reads `inp` against by its units, if it has one
        (`ROMSInputDataset.units_time_name`).

        The saved physics is read on `offline_settings.offline_time_name`. Files are
        windowed before the runtime namelist is fetched, so without `nml` that name
        comes from `namelist_overrides`, else the default; a name set only in the
        namelist file is not seen there, and `_validate_forcing_coverage` reads the
        files again against it.
        """
        if nml is None:
            physics_name = offline_time_name(self.namelist_overrides)
        else:
            group = offline_settings_of(nml)
            physics_name = (
                OFFLINE_TIME_NAME_DEFAULT if group is None else group.offline_time_name
            )
        return inp.units_time_name(physics_name)

    def _dataset_file_times(
        self, inp: ROMSInputDataset, nml: "RomsNamelistBase | None" = None
    ) -> FileTimes | None:
        """Read the time span of a dataset's local source file, once per location.

        The source is read, never the staged copy. Every piece of a partitioned
        source carries the same records except that a rank without boundary
        points writes none, so pieces are tried (from the one that held records
        for the last dataset of this kind) until one has records. A remote
        source is never read.
        """
        sources = self._source_pieces(inp)
        location = sources[0].location
        time_name = self._time_name(inp, nml)
        if location in self._file_times_memo:
            memo_name, memo_times = self._file_times_memo[location]
            if memo_name == time_name:
                return memo_times
        if any(
            s.classification is not SourceClassification.LOCAL_BINARY_FILE
            for s in sources
        ):
            return None  # remote sources are never read
        if self._awaits_local_file(inp):
            # e.g. an upstream step's output not written yet: ask again later
            return None
        paths = [Path(s.location) for s in sources]
        if len(paths) == 1:
            times = read_file_times(paths[0], time_name)
        else:
            times, index, _ = first_piece_with_records(
                paths,
                partial(read_file_times, time_name=time_name),
                lambda ft: True,
                self._preferred_piece.get(inp.label),
            )
            if index is not None:
                self._preferred_piece[inp.label] = index
        self._file_times_memo[location] = (time_name, times)
        return times

    @staticmethod
    def _source_pieces(inp: ROMSInputDataset) -> list[SourceData]:
        """The dataset's source files: its partition pieces, or its one source."""
        return (
            list(inp.partitioned_source.sources)
            if inp.source_partitioning
            else [inp.source]
        )

    def _awaits_local_file(self, inp: ROMSInputDataset) -> bool:
        """Whether a dataset's local source file does not exist yet.

        Only the first piece of a partitioned source is checked: its pieces are
        written together, and one stat per dataset keeps this cheap when a run
        lists hundreds of files of hundreds of pieces each.
        """
        first = self._source_pieces(inp)[0]
        return (
            first.classification is SourceClassification.LOCAL_BINARY_FILE
            and not Path(first.location).is_file()
        )

    def _roms_start(self) -> datetime | None:
        """Return the model time ROMS starts from.

        ROMS's clock comes from the initial-conditions file; a restart-named
        file carries its time, otherwise the simulation's `start_date` is used.
        """
        if self.initial_conditions is not None and (
            ts := restart_timestamp(self.initial_conditions.source.location)
        ):
            return ts
        return self.start_date

    def _ntimes_overridden(self) -> bool:
        """Whether the user set `time_stepping.ntimes` explicitly."""
        return "ntimes" in self.namelist_overrides.get("time_stepping", {})

    def _forcing_outside_window(self) -> frozenset[int]:
        """Return the `id`s of forcing datasets not to stage for this run window.

        ROMS searches every listed forcing file from the first, so files that
        hold no record it reads in the run's window are dropped (see
        `files_in_window`). Remote and unreadable sources are always kept.
        """
        if self.start_date is None or self.end_date is None:
            return frozenset()
        candidates = [
            inp
            for inp in self._forcing_datasets
            if self._overlaps_simulation_dates(inp)
        ]
        roms_start = self._roms_start() or self.start_date
        start = min(self.start_date, roms_start)
        # The end is `end_date` (plus the restart offset), not R + ntimes*dt: this
        # runs before the runtime code (namelist, dt) is fetched, and
        # ntimes*dt <= end_date - start_date, so `end_date` bounds ROMS's last
        # request. `_validate_forcing_coverage` uses the exact window.
        end = (
            None
            if self._ntimes_overridden()
            else self.end_date + max(timedelta(0), roms_start - self.start_date)
        )
        # ids too: a replaced dataset list at the same paths must not hit a stale memo
        key = (
            start,
            end,
            tuple((id(inp), inp.source.location) for inp in candidates),
        )
        if self._window_memo is not None and self._window_memo[0] == key:
            return self._window_memo[1]

        file_times = [self._dataset_file_times(inp) for inp in candidates]
        keep = files_in_window(file_times, start, end)
        end_text = "the end of the forcing" if end is None else f"{end:%Y-%m-%d %H:%M}"
        dropped: set[int] = set()
        for label in dict.fromkeys(inp.label for inp in candidates):
            group = [
                (inp, k)
                for inp, k in zip(candidates, keep, strict=True)
                if inp.label == label
            ]
            lost = [inp for inp, k in group if not k]
            if not lost:
                continue
            dropped.update(id(inp) for inp in lost)
            self.log.info(
                f"Staging {len(group) - len(lost)} of {len(group)} {label} files "
                f"for {start:%Y-%m-%d %H:%M} to {end_text}; the others hold no "
                "records ROMS reads in this window"
            )
            self.log.debug(
                f"Not staging {label} files: "
                + ", ".join(inp.source.location for inp in lost)
            )
        result = frozenset(dropped)
        # a file not written yet may change the answer: do not remember it
        if not any(self._awaits_local_file(inp) for inp in candidates):
            self._window_memo = (key, result)
        return result

    def _staged_inputs(self) -> list[ROMSInputDataset]:
        """Return the input datasets this simulation stages.

        This is the one gate every consumer uses (`setup`, `attach`,
        `is_setup`, the namelist's forcing paths): a dataset overlapping the
        simulation's dates that, if it is forcing, holds records ROMS reads in
        the run window. Call it once per consumer, not per dataset.
        """
        outside = self._forcing_outside_window()
        return [
            inp
            for inp in self.input_datasets
            if self._overlaps_simulation_dates(inp) and id(inp) not in outside
        ]

    @property
    def _forcing_paths(self) -> list[Path]:
        """Collect and return all local paths to ROMS forcing input datasets in ROMS format.

        Calls `ROMSInputDataset.path_for_roms` to strip any partitioning information from the
        local path, in accordance with ROMS' expectations; with a joined `io_layout`
        the datasets are not partitioned, so `path_for_roms_unpartitioned` is used.

        This property is used to populate the namelist's `forcing_files.frcfiles`

        Returns
        -------
        list of pathlib.Path
            A list of paths to all local forcing input files required by ROMS.

        Raises
        ------
        ValueError
            If any required forcing dataset does not have `working_copy` set,
            indicating it has not been staged for use by C-Star.

        """
        forcing_paths: list[Path] = []

        staged = {id(i) for i in self._staged_inputs()}
        for forcing in self._forcing_datasets:
            if id(forcing) not in staged:
                continue
            paths = (
                forcing.path_for_roms_unpartitioned
                if self.io_layout is IOLayout.JOINED
                else forcing.path_for_roms
            )
            if not paths:
                raise ValueError(
                    f"{forcing.__class__.__name__} does not have "
                    + "a local working_path. Call ROMSSimulation.setup() or "
                    + f"{forcing.__class__.__name__}.get() and try again."
                )

            elif isinstance(paths, list):
                forcing_paths.extend(paths)
            else:
                forcing_paths.append(paths)

        return forcing_paths

    def _namelist_schema_and_source(
        self,
    ) -> tuple[type["RomsNamelistBase"], str]:
        """The namelist schema this run reads, and how it was chosen (for messages):
        the one recorded when the executable was built, else the one selected for
        the ucla-roms pin.
        """
        if self._namelist_schema is not None:
            return self._namelist_schema, "recorded when the ROMS executable was built"
        target = self.codebase.source.checkout_target
        copy = self.codebase.working_copy
        # keyed by the clone too: a commit hash resolves to a tag only once staged
        key = (target, copy.path if copy is not None else None)
        if key not in self._selected_schemas:
            self._selected_schemas[key] = self._select_namelist_schema()
        return self._selected_schemas[key], f"selected for ucla-roms ref {target!r}"

    def _read_raw_namelist(
        self,
    ) -> tuple["RomsNamelistBase", type["RomsNamelistBase"], str]:
        """Parse the runtime namelist file into this simulation's namelist
        schema, without applying any of `roms_runtime_settings`'s
        simulation-derived settings.

        The schema is the one the compiled ROMS executable was built for, when
        `build()` or `attach()` knows it; otherwise the one this C-Star selects
        for the ucla-roms `checkout_target`.

        Shared by `roms_runtime_settings` (which layers derived settings and
        `namelist_overrides` on top) and `_validate_reference_dates` (which
        only needs the reference date, so it can run before input
        datasets are partitioned -- `roms_runtime_settings`'s derived
        grid/initial-condition paths require that to have already happened
        for a partitioned `io_layout`).

        Returns
        -------
        tuple[RomsNamelistBase, type[RomsNamelistBase], str]
            The parsed namelist, the schema class it was validated against,
            and how that schema was chosen, for error messages.

        Raises
        ------
        ValueError
            If the runtime namelist has not been retrieved locally via `setup()` or
            `runtime_code.get()`, or if it fails validation against the schema
            (the original `pydantic.ValidationError` is chained as `__cause__`).
        """
        if self.runtime_code.working_copy is None:
            raise ValueError(
                "Cannot access runtime settings without local "
                + "namelist file. Call ROMSSimulation.setup() or "
                + "ROMSSimulation.runtime_code.get() and try again."
            )

        schema, chosen_by = self._namelist_schema_and_source()
        namelist_path = (
            self.runtime_code.working_copy.common_parent / self._namelist_file
        )
        try:
            nml = schema.read(namelist_path)
        except ValidationError as err:
            raise ValueError(
                f"namelist at {namelist_path} failed validation against "
                f"{schema.__name__} ({chosen_by}). The namelist file may target a "
                f"different ucla-roms version than the one this simulation pins."
            ) from err

        return nml, schema, chosen_by

    def _select_namelist_schema(self) -> type["RomsNamelistBase"]:
        """Select the namelist schema for this simulation's ucla-roms pin, as this C-Star sees it.

        A commit-hash pin is resolved to its release tag in the staged clone, when
        there is one.
        """
        codebase_copy = self.codebase.working_copy
        return namelist_schema_for_ref(
            self.codebase.source.checkout_target,
            repo_path=codebase_copy.path if codebase_copy is not None else None,
        )

    def _fill_pio_stride(self, nml: "RomsNamelistBase") -> None:
        """Replace an unset `pio_settings.pio_stride` with the ranks per node.

        Applies only to a PIO build whose namelist has the group, whose stride
        is None and whose rank count is known. The stride is the most ranks
        the launch places on one node, so each node gets one ParallelIO I/O
        task. If the scheduler's placement cannot be read, the stride is 1
        (every rank an I/O task) with a warning. On a cluster's login node,
        outside any job (a pre-run), the stride stays empty: the job that
        launches the model lays out its ranks later and writes the namelist
        again at launch.

        None is allowed in the namelist model because the stride cannot be
        known when the blueprint is written; it is checked only here, and the
        namelist written to the run directory records the value used.
        """
        pio = getattr(nml, "pio_settings", None)
        n_procs_tot = self.discretization.n_procs_tot
        if not self.use_pio or pio is None or pio.pio_stride is not None:
            return
        if n_procs_tot is None:
            return
        if outside_scheduler_job(get_sysmgr()) is not None:
            self.log.info(
                "pio_stride stays empty outside a scheduler job; it is set to the "
                "ranks per node when the run launches in one"
            )
            return
        stride = ranks_per_node(os.environ, n_procs_tot)
        if stride is None:
            warnings.warn(
                "C-Star could not read how this job places ranks on nodes, so "
                "pio_stride is 1 (every rank an I/O task). To choose it, set "
                "namelist_overrides: {pio_settings: {pio_stride: <ranks per node>}}.",
                UserWarning,
                stacklevel=2,
            )
            pio.pio_stride = 1
            return
        pio.pio_stride = stride
        self.log.info(
            f"pio_stride = {stride}: one ParallelIO I/O task per node "
            f"({stride} ranks on the fullest node)"
        )

    def _layer_namelist_overrides(
        self,
        nml: "RomsNamelistBase",
        schema: type["RomsNamelistBase"],
        chosen_by: str,
    ) -> "RomsNamelistBase":
        """Deep-merge `namelist_overrides` onto *nml*, re-validating the result.

        Shared by `roms_runtime_settings` and `_validate_reference_dates`.

        Raises
        ------
        ValueError
            If `namelist_overrides` fails validation against *schema*.
        """
        overrides = self.namelist_overrides
        if not overrides:
            return nml
        try:
            return type(nml).model_validate(
                deep_merge(nml.model_dump(), overrides, replace_lists=True)
            )
        except ValidationError as err:
            raise ValueError(
                f"namelist_overrides failed validation against {schema.__name__} "
                f"({chosen_by}); check group and "
                "key names against that schema."
            ) from err

    def _namelist_path(self, p: Path) -> str:
        """Express a path as the namelist should name it.

        ROMS runs from `run_dir`, so a path inside this simulation's root directory
        is written relative to it (e.g. `../input/input_datasets/grid.nc`). That
        keeps the string short (ucla-roms reads at most 255 characters of a file
        name; releases before 0.13.0 cut a longer one off silently) and valid when
        the run directory is moved or copied as a unit. A
        path outside the root, such as an input dataset used from where it was
        authored, keeps its absolute form rather than a chain of `..`.

        Parameters
        ----------
        p : Path
            The path to name, as ROMS should find it.

        Returns
        -------
        str
        """
        # symlinked directories are compared where they are, but a staged file
        # (itself a symlink to its source) is named, not followed
        physical = p.parent.resolve() / p.name
        if not physical.is_relative_to(self.fs_manager.root_dir):
            return str(p)
        return physical.relative_to(self.fs_manager.run_dir, walk_up=True).as_posix()

    @property
    def roms_runtime_settings(self) -> "RomsNamelistBase":
        """Generate and return a :class:`RomsNamelistBase` for the simulation.

        Reads the Fortran namelist from the `runtime_code`, validates it into
        the :class:`~cstar.roms.namelist.RomsNamelistBase` subclass the
        compiled executable was built for (recorded by `build()`, read back by
        `attach()`) or, before either, the one
        :func:`~cstar.roms.namelist.namelist_schema_for_ref` selects for this
        simulation's ucla-roms `checkout_target`, and applies settings in two
        stages:

        1. Derived settings, computed from the current simulation
           configuration: grid path, initial conditions, forcing datasets,
           MARBL/CDR/nesting files, output root, and extract root. Paths inside
           the simulation's root directory are written relative to the run
           directory ROMS executes in; other paths stay absolute.
        2. `namelist_overrides`, layered on top of the derived settings so
           that user overrides win. The processor grid (`np_xi`/`np_eta`) is
           then set from `discretization`, which is authoritative for it (an
           override of either is superseded, with a warning), and the number
           of time steps (`ntimes`) is derived from the run length and the
           *effective* `dt` (i.e. after any override), unless the user has
           explicitly overridden `time_stepping.ntimes`, in which case their
           value stands. A PIO build's unset `pio_stride` becomes the most
           ranks the launch places on one node (one I/O task per node).

        Returns
        -------
        RomsNamelistBase
            A validated namelist with simulation-specific parameters applied.

        Raises
        ------
        ValueError
            If the runtime namelist has not been retrieved locally via `setup()` or
            `runtime_code.get()`, or if it fails validation against that schema
            (the original `pydantic.ValidationError` is chained as `__cause__`) —
            this can happen if the namelist file targets a different ucla-roms
            version than the one this simulation pins.
            If `namelist_overrides` fails validation against the selected
            schema (e.g. an unknown group or key), the original
            `pydantic.ValidationError` is chained as `__cause__`.
            If the effective `time_stepping.dt` (after overrides) is not
            positive.
            If `nesting_info` lists the child grids in a different order from
            the namelist's `extract_root_name`.
            If a file name in the namelist is too long for ROMS to read (a
            :class:`~cstar.roms.precheck.NamelistConsistencyError`, naming each
            offending key with its value and length): a name longer than
            :data:`~cstar.roms.precheck.MAX_NAMELIST_FILE_NAME_LENGTH`, or an
            output or extract root name longer than
            :data:`~cstar.roms.precheck.MAX_OUTPUT_ROOT_NAME_LENGTH`.
        pydantic.ValidationError
            If a simulation-derived override value is invalid for its namelist
            field (the namelist models re-validate on assignment).
        """
        nml, schema, chosen_by = self._read_raw_namelist()

        if self.initial_conditions:
            nml.initial_conditions.inifile = self._namelist_path(
                self.initial_conditions.path_for_roms_unpartitioned[0]
                if self.io_layout is IOLayout.JOINED
                else self.initial_conditions.path_for_roms[0]
            )

        if self.model_grid:
            nml.grid_settings.grdname = self._namelist_path(
                self.model_grid.path_for_roms_unpartitioned[0]
                if self.io_layout is IOLayout.JOINED
                else self.model_grid.path_for_roms[0]
            )

        nml.forcing_files.frcfiles = [
            self._namelist_path(p) for p in self._forcing_paths
        ]

        runtime_code_filenames = [f.basename for f in self.runtime_code.source]
        if "marbl_in" in runtime_code_filenames:
            # `_read_raw_namelist` already confirmed `working_copy` is set.
            assert self.runtime_code.working_copy is not None
            runtime_code_path = self.runtime_code.working_copy.common_parent
            nml.marbl_biogeochemistry_settings.marbl_config_file = self._namelist_path(
                runtime_code_path / "marbl_in"
            )

        if self.cdr_forcing and self.cdr_forcing.working_copy:
            nml.cdr_frc_settings.cdr_file = self._namelist_path(
                self.cdr_forcing.working_copy.path  # type: ignore[union-attr]
            )

        children = list(self.nesting_info)
        if len(children) > 1 and not isinstance(
            nml.extract_data_settings, ExtractDataSettingsV0_12_0
        ):
            raise ValueError(
                f"{len(children)} child grids ({', '.join(children)}) need a ucla-roms "
                f">= 0.12.0 namelist, but the namelist ({chosen_by}) takes one child"
            )
        # Only a partitioned run's extract_data_join reads the names back.
        if self.io_layout is IOLayout.PARTITIONED and (
            problems := long_child_name_problems(
                children, self.codebase.source.checkout_target
            )
        ):
            raise ValueError("; ".join(problems))

        named = nml.extract_data_settings.extract_root_name
        if len(children) > 1 and not isinstance(named, list):
            raise ValueError(
                f"nesting_info lists {len(children)} child grids, but the namelist "
                f"({chosen_by}) gives one extract_root_name, so it does not say "
                "which child each entry of n_chd, theta_s_chd, theta_b_chd and "
                "hc_chd is for; list the child names in extract_root_name in that "
                "order"
            )
        if children and isinstance(named, list):
            names = [str(r).rsplit("/", 1)[-1] for r in named]
            if names != children:
                raise ValueError(
                    f"nesting_info lists the child grids as {', '.join(children)}, "
                    f"but the namelist ({chosen_by}) lists {', '.join(names)} in "
                    "extract_root_name, the order of n_chd, theta_s_chd, theta_b_chd "
                    "and hc_chd; list nesting_info in the namelist's order"
                )

        if children and all(ds.working_copy for ds in self.nesting_info.values()):
            files = [
                self._namelist_path(ds.working_copy.path)  # type: ignore[union-attr]
                for ds in self.nesting_info.values()
            ]
            nml.extract_data_settings.extract_file = per_child_value(files)

        # a joined layout writes directly to output_dir without join/partition
        # steps, otherwise the step should put intermediate work in the
        # temporary directory
        target = (
            self.fs_manager.output_dir
            if self.io_layout is IOLayout.JOINED
            else self.fs_manager.temp_output_dir
        )

        root = self._namelist_path(target)

        nml.simulation_name_settings.output_root_name = f"{root}/{OUTPUT_ROOT_NAME}"

        # Note: only PARALLEL_IO builds honor extract_root_name;
        # non-PIO builds name extraction files from output_root_name (already
        # pointing at the same directory).
        roots = [f"{root}/{name}" for name in children or [DEFAULT_CHILD_NAME]]
        nml.extract_data_settings.extract_root_name = per_child_value(roots)

        # User overrides are layered on last, so they take precedence over
        # any of the derived settings above.
        overrides = self.namelist_overrides
        nml = self._layer_namelist_overrides(nml, schema, chosen_by)
        extract = nml.extract_data_settings
        if extract.do_extract and (
            problems := extract_root_name_problems(extract.extract_root_name)
        ):
            raise ValueError(f"namelist_overrides: {'; '.join(problems)}")

        # The discretization is authoritative for the processor grid: applied
        # after the override merge so np_xi/np_eta cannot drift from the
        # scheduled cores. Blueprint validation already rejects conflicting
        # overrides; this warning covers the direct-API path, where a
        # simulation is built without going through a blueprint.
        param_overrides = overrides.get("param_settings", {})
        for key, n_procs in (
            ("np_xi", self.discretization.n_procs_x),
            ("np_eta", self.discretization.n_procs_y),
        ):
            if n_procs is None:
                continue
            if (value := param_overrides.get(key)) is not None and value != n_procs:
                warnings.warn(
                    f"namelist override {key!r} ({value!r}) is superseded by the "
                    f"partitioning value ({n_procs!r}); the discretization is "
                    "authoritative for the processor grid.",
                    UserWarning,
                    stacklevel=2,
                )
            setattr(nml.param_settings, key, n_procs)

        self._fill_pio_stride(nml)

        dt = nml.time_stepping.dt
        if dt <= 0:
            raise ValueError(f"time_stepping.dt must be positive, got {dt}")

        self._derive_ntimes(nml)
        self._check_runtime_settings(nml)

        return nml

    def _derive_ntimes(self, nml: RomsNamelistBase) -> None:
        """Set `nml`'s `ntimes` from the run length and its (effective) `dt`, unless
        `namelist_overrides` sets `ntimes` itself. `dt` must be positive.
        """
        if self._ntimes_overridden():
            return
        run_length_seconds = int((self.end_date - self.start_date).total_seconds())
        nml.time_stepping.ntimes = int(run_length_seconds // nml.time_stepping.dt)

    def _check_runtime_settings(self, nml: RomsNamelistBase) -> None:
        """Check the composed namelist against rules ucla-roms enforces at start-up.

        Called by `roms_runtime_settings` once the namelist is fully composed
        (derived settings, `namelist_overrides` and `ntimes` applied). An
        override point: a subclass whose model has other start-up rules
        replaces or extends these checks.

        Parameters
        ----------
        nml : RomsNamelistBase
            The composed namelist.

        Raises
        ------
        NamelistConsistencyError
            If an output-stream rule of `_check_output_settings` fails, or a file
            name is too long for ROMS to read (see `cstar.roms.precheck`).
        """
        for message in self._check_output_settings(nml):
            self.log.warning(message)

        # Names as written, after the override merge: ROMS cannot read one that
        # fills its buffer, and a pre-run never starts ROMS to find out. Likewise
        # a forcing-file list longer than the pinned release reads.
        check_file_name_lengths(nml)
        check_forcing_file_count(nml, type(nml))

    def _check_output_settings(self, nml: RomsNamelistBase) -> list[str]:
        """Check the output streams of `nml` against ucla-roms' start-up rules.

        Run on the composed namelist by `_check_runtime_settings`, and at the end
        of `setup()`, before `build()` compiles, on the namelist file with
        `namelist_overrides` and `ntimes` applied (the output settings need nothing
        else). Gated on `nml`'s own type, the schema it was read with.

        - Rule A: every output stream's rollover divides the restart period
          (ucla-roms >= 0.5.0, `check_output_streams_divide_rst`).
        - Rule C: the averaged `_cdr` and `_bgc_dia_avg` streams end on a MARBL
          step (ucla-roms >= 0.13.0, `check_averages_end_on_marbl_step`).
        - The rules of `_check_output_cadence`.

        Returns
        -------
        list[str]
            Warnings for the caller to log.

        Raises
        ------
        NamelistConsistencyError
            If a rule fails.
        """
        cppdefs = self._active_cppdefs_for_precheck(nml)
        if applies_to(type(nml)):
            check_output_streams_divide_rst(nml, cppdefs)
        if averages_end_on_marbl_step_applies_to_schema(type(nml)):
            check_averages_end_on_marbl_step(nml, cppdefs)
        return self._check_output_cadence(nml, cppdefs, self._build_switches(nml))

    def _check_output_cadence(
        self,
        nml: RomsNamelistBase,
        cppdefs: dict[str, bool],
        staged: dict[str, bool] | None,
    ) -> list[str]:
        """Check the output periods and the MARBL step against `dt`, and that
        something writes during the run (Rules H, I and K of `cstar.roms.precheck`).

        A run that writes nothing is an error, except when `namelist_overrides`
        sets `time_stepping.ntimes`: a run cut short to see the model start and
        step may want no output, so it is a warning then. With `cppdefs.opt` not
        staged yet (a release that reads one), every cppdef-gated stream counts as writing. An override
        point: a model whose output writer differs replaces these rules.

        Parameters
        ----------
        nml : RomsNamelistBase
            The namelist to check.
        cppdefs : dict[str, bool]
            The build's switches (`_active_cppdefs_for_precheck`), empty if not
            staged, for the rules that refuse.
        staged : dict[str, bool] or None
            The same, `None` if not staged (`_build_switches`), for the rule that
            must not miss a stream.

        Returns
        -------
        list[str]
            Warnings for the caller to log: streams whose period is not a whole
            multiple of `dt`, with the period ROMS will use, and a run that writes
            nothing when `ntimes` is overridden.

        Raises
        ------
        NamelistConsistencyError
            If an enabled history, average or BGC period is not a multiple of
            `dt`, the MARBL step exceeds 10,800 s, or nothing writes during a run
            whose `ntimes` comes from its dates.
        """
        check_output_periods_divisible_by_dt(nml, cppdefs)
        check_marbl_step_ceiling(nml, cppdefs)
        messages = output_period_drift_warnings(nml, cppdefs)
        try:
            check_output_written_in_window(nml, staged, start_date=self.start_date)
        except NamelistConsistencyError as exc:
            if "ntimes" not in self.namelist_overrides.get("time_stepping", {}):
                raise
            messages.append(f"{exc} (time_stepping.ntimes is set by an override.)")
        return messages

    def _validate_output_settings(self) -> None:
        """Run `_check_output_settings` in `setup()` once the compile-time and
        runtime code are staged, so that output settings ucla-roms refuses at
        start-up cost neither the input staging nor the compile. (It runs after
        the codebases are set up: a commit-hash pin selects its namelist schema
        through the staged ucla-roms clone.)

        Reads the namelist file with `namelist_overrides` and `ntimes` applied;
        warnings are left to `roms_runtime_settings`, which runs the same rules on
        the composed namelist before every launch. Does nothing without runtime
        code staged, or with a `dt` that `roms_runtime_settings` refuses.

        Raises
        ------
        NamelistConsistencyError
            If a rule fails.
        ValueError
            If the namelist file or `namelist_overrides` fail validation against
            the namelist schema.
        """
        if self.runtime_code is None or self.runtime_code.working_copy is None:
            return
        nml, schema, chosen_by = self._read_raw_namelist()
        nml = self._layer_namelist_overrides(nml, schema, chosen_by)
        if nml.time_stepping.dt <= 0:
            return
        self._derive_ntimes(nml)
        self._check_output_settings(nml)

    @property
    def input_datasets(self) -> list[ROMSInputDataset]:
        """Retrieves all input datasets associated with this ROMS simulation.

        This property compiles a list of `ROMSInputDataset` instances that are used
        in the simulation, including model grids, initial conditions, tidal forcing,
        surface forcing, boundary forcing datasets, as well as supplementary datasets
        like cdr_forcing and nesting_info.

        Returns
        -------
        list of ROMSInputDataset
            A list containing all input datasets used in the simulation.
        """
        return [
            x
            for x in [
                self.model_grid,
                self.initial_conditions,
                self.tidal_forcing,
                self.river_forcing,
                self.cdr_forcing,
                *self.nesting_info.values(),
                *self.boundary_forcing,
                *self.surface_forcing,
                *self.forcing_corrections,
                *self.carbonate_sensitivity,
                *self.offline_physics,
                *self.offline_flux_correction,
            ]
            if x is not None
        ]

    @classmethod
    def from_dict(
        cls,
        simulation_dict: dict,
        directory: str | Path,
        start_date: str | datetime | None = None,
        end_date: str | datetime | None = None,
    ):
        """Create a `ROMSSimulation` instance from a dictionary representation.

        Parameters
        ----------
        simulation_dict : dict
            A dictionary containing the serialized attributes of a `ROMSSimulation`.
        directory : str or Path
            The directory where the simulation data should be stored.
        start_date : str or datetime, optional
            The start date of the simulation. If not provided, it will be attempted to be inferred.
        end_date : str or datetime, optional
            The end date of the simulation. If not provided, it will be attempted to be inferred.

        Returns
        -------
        ROMSSimulation
            An initialized `ROMSSimulation` instance.

        Raises
        ------
        ValueError
            If essential keys such as 'discretization' or 'runtime_code' are missing.

        See Also
        --------
        to_dict : Serializes a `ROMSSimulation` instance into a dictionary.
        from_blueprint : Creates a `ROMSSimulation` from a YAML blueprint file.
        """
        # Initialise keyword argument dictionary to create ROMSSimulation
        simulation_kwargs: dict[Any, Any] = {}

        # Pass method parameters in
        simulation_kwargs["directory"] = directory
        simulation_kwargs["start_date"] = start_date
        simulation_kwargs["end_date"] = end_date

        # Get other direct entries from dictionary
        simulation_kwargs["name"] = simulation_dict.get("name")
        simulation_kwargs["valid_start_date"] = simulation_dict.get("valid_start_date")
        simulation_kwargs["valid_end_date"] = simulation_dict.get("valid_end_date")

        # Construct the ExternalCodeBase instance
        codebase_kwargs = simulation_dict.get("codebase", {})
        codebase = ROMSExternalCodeBase(**codebase_kwargs)

        simulation_kwargs["codebase"] = codebase

        marbl_codebase_kwargs = simulation_dict.get("marbl_codebase", {})
        marbl_codebase = (
            MARBLExternalCodeBase(**marbl_codebase_kwargs)
            if marbl_codebase_kwargs
            else None
        )

        simulation_kwargs["marbl_codebase"] = marbl_codebase

        simulation_kwargs["use_pio"] = simulation_dict.get("use_pio", False)
        pio_codebase_kwargs = simulation_dict.get("pio_codebase", {})
        if pio_codebase_kwargs:
            simulation_kwargs["pio_codebase"] = PIOExternalCodeBase(
                **pio_codebase_kwargs
            )

        simulation_kwargs["auto_tiling"] = simulation_dict.get("auto_tiling", False)
        simulation_kwargs["namelist_overrides"] = simulation_dict.get(
            "namelist_overrides"
        )

        # Construct the Discretization instance
        discretization_kwargs = simulation_dict.get("discretization")
        if discretization_kwargs is not None:
            discretization = ROMSDiscretization(**discretization_kwargs)

            simulation_kwargs["discretization"] = discretization

        # Construct any AdditionalCode instance associated with namelists
        runtime_code_kwargs = simulation_dict.get("runtime_code")
        if runtime_code_kwargs is not None:
            runtime_code = AdditionalCode(**runtime_code_kwargs)
            simulation_kwargs["runtime_code"] = runtime_code

        # Construct any AdditionalCode instance associated with source mods
        compile_time_code_kwargs = simulation_dict.get("compile_time_code")
        if compile_time_code_kwargs is not None:
            compile_time_code = AdditionalCode(**compile_time_code_kwargs)
            simulation_kwargs["compile_time_code"] = compile_time_code

        # Construct any ROMSModelGrid instance:
        model_grid_kwargs = simulation_dict.get("model_grid")
        if model_grid_kwargs is not None:
            simulation_kwargs["model_grid"] = ROMSModelGrid(**model_grid_kwargs)

        # Construct any ROMSInitialConditions instance:
        initial_conditions_kwargs = simulation_dict.get("initial_conditions")
        if initial_conditions_kwargs is not None:
            simulation_kwargs["initial_conditions"] = ROMSInitialConditions(
                **initial_conditions_kwargs
            )

        # Construct any ROMSTidalForcing instance:
        tidal_forcing_kwargs = simulation_dict.get("tidal_forcing")
        if tidal_forcing_kwargs is not None:
            simulation_kwargs["tidal_forcing"] = ROMSTidalForcing(
                **tidal_forcing_kwargs
            )

        # Construct any ROMSRiverForcing instance:
        river_forcing_kwargs = simulation_dict.get("river_forcing")
        if river_forcing_kwargs is not None:
            simulation_kwargs["river_forcing"] = ROMSRiverForcing(
                **river_forcing_kwargs
            )

        # Construct any ROMSCdrForcing instance:
        cdr_forcing_kwargs = simulation_dict.get("cdr_forcing")
        if cdr_forcing_kwargs is not None:
            simulation_kwargs["cdr_forcing"] = ROMSCdrForcing(**cdr_forcing_kwargs)

        # Construct any ROMSNestingInfo instance:
        nesting_info_entries = simulation_dict.get("nesting_info")
        if nesting_info_entries is not None:
            if not all(isinstance(v, dict) for v in nesting_info_entries.values()):
                nesting_info_entries = {DEFAULT_CHILD_NAME: nesting_info_entries}
            simulation_kwargs["nesting_info"] = {
                name: ROMSNestingInfo(**kwargs)
                for name, kwargs in nesting_info_entries.items()
            }

        # Construct any ROMSBoundaryForcing instances:
        boundary_forcing_entries = simulation_dict.get("boundary_forcing", [])
        if len(boundary_forcing_entries) > 0:
            simulation_kwargs["boundary_forcing"] = []
        if isinstance(boundary_forcing_entries, dict):
            boundary_forcing_entries = [
                boundary_forcing_entries,
            ]
        for bf_kwargs in boundary_forcing_entries:
            simulation_kwargs["boundary_forcing"].append(
                ROMSBoundaryForcing(**bf_kwargs)
            )

        # Construct any ROMSSurfaceForcing instances:
        surface_forcing_entries = simulation_dict.get("surface_forcing", [])
        if len(surface_forcing_entries) > 0:
            simulation_kwargs["surface_forcing"] = []
        if isinstance(surface_forcing_entries, dict):
            surface_forcing_entries = [
                surface_forcing_entries,
            ]
        for sf_kwargs in surface_forcing_entries:
            simulation_kwargs["surface_forcing"].append(ROMSSurfaceForcing(**sf_kwargs))

        # Construct any ROMSForcingCorrections instances:
        forcing_corrections_entries = simulation_dict.get("forcing_corrections", [])
        if len(forcing_corrections_entries) > 0:
            simulation_kwargs["forcing_corrections"] = []
        if isinstance(forcing_corrections_entries, dict):
            forcing_corrections_entries = [
                forcing_corrections_entries,
            ]
        for fc_kwargs in forcing_corrections_entries:
            simulation_kwargs["forcing_corrections"].append(
                ROMSForcingCorrections(**fc_kwargs)
            )

        # Construct any ROMSCarbonateSensitivity instances:
        carbonate_sensitivity_entries = simulation_dict.get("carbonate_sensitivity", [])
        if len(carbonate_sensitivity_entries) > 0:
            simulation_kwargs["carbonate_sensitivity"] = []
        if isinstance(carbonate_sensitivity_entries, dict):
            carbonate_sensitivity_entries = [
                carbonate_sensitivity_entries,
            ]
        for cs_kwargs in carbonate_sensitivity_entries:
            simulation_kwargs["carbonate_sensitivity"].append(
                ROMSCarbonateSensitivity(**cs_kwargs)
            )

        # Construct any ROMSOfflinePhysics instances:
        offline_physics_entries = simulation_dict.get("offline_physics", [])
        if isinstance(offline_physics_entries, dict):
            offline_physics_entries = [offline_physics_entries]
        if len(offline_physics_entries) > 0:
            simulation_kwargs["offline_physics"] = [
                ROMSOfflinePhysics(**op_kwargs) for op_kwargs in offline_physics_entries
            ]

        # Construct any ROMSOfflineFluxCorrection instances:
        offline_flux_correction_entries = simulation_dict.get(
            "offline_flux_correction", []
        )
        if isinstance(offline_flux_correction_entries, dict):
            offline_flux_correction_entries = [offline_flux_correction_entries]
        if len(offline_flux_correction_entries) > 0:
            simulation_kwargs["offline_flux_correction"] = [
                ROMSOfflineFluxCorrection(**fc_kwargs)
                for fc_kwargs in offline_flux_correction_entries
            ]

        return cls(**simulation_kwargs)

    def to_dict(self) -> dict:
        """Convert the `ROMSSimulation` instance into a dictionary representation.

        This method serializes the attributes of the `ROMSSimulation` instance into
        a dictionary, allowing it to be stored, transferred, or reconstructed later.

        Returns
        -------
        dict
            A dictionary representation of the `ROMSSimulation`, including its
            name, codebases, discretization, runtime and compile-time code,
            input datasets, and metadata.

        Notes
        -----
        - This method ensures that all relevant attributes are properly formatted
          for serialization.
        - Input datasets and additional code attributes are stored as nested dictionaries.
        - The dictionary produced by this method can be used with `from_dict` to
          reconstruct the `ROMSSimulation` instance.

        See Also
        --------
        from_dict : Reconstructs a `ROMSSimulation` instance from a dictionary.
        to_blueprint : Saves the dictionary representation as a YAML blueprint.
        """
        simulation_dict = super().to_dict()

        # MARBLExternalCodeBase
        if self.marbl_codebase:
            simulation_dict["marbl_codebase"] = self.marbl_codebase.to_dict()

        # PIOExternalCodeBase (emitted only when active, so existing dicts are
        # unchanged for non-PIO simulations)
        if self.use_pio:
            simulation_dict["use_pio"] = True
        if self.pio_codebase:
            simulation_dict["pio_codebase"] = self.pio_codebase.to_dict()
        if self.auto_tiling:
            simulation_dict["auto_tiling"] = True
        if self.namelist_overrides:
            simulation_dict["namelist_overrides"] = copy.deepcopy(
                self.namelist_overrides
            )

        # InputDatasets:
        if self.model_grid is not None:
            simulation_dict["model_grid"] = self.model_grid.to_dict()
        if self.initial_conditions is not None:
            simulation_dict["initial_conditions"] = self.initial_conditions.to_dict()
        if self.tidal_forcing is not None:
            simulation_dict["tidal_forcing"] = self.tidal_forcing.to_dict()
        if self.river_forcing is not None:
            simulation_dict["river_forcing"] = self.river_forcing.to_dict()
        if self.cdr_forcing is not None:
            simulation_dict["cdr_forcing"] = self.cdr_forcing.to_dict()
        if self.nesting_info:
            simulation_dict["nesting_info"] = {
                name: ds.to_dict() for name, ds in self.nesting_info.items()
            }
        if len(self.surface_forcing) > 0:
            simulation_dict["surface_forcing"] = [
                sf.to_dict() for sf in self.surface_forcing
            ]
        if len(self.boundary_forcing) > 0:
            simulation_dict["boundary_forcing"] = [
                bf.to_dict() for bf in self.boundary_forcing
            ]
        if len(self.forcing_corrections) > 0:
            simulation_dict["forcing_corrections"] = [
                fc.to_dict() for fc in self.forcing_corrections
            ]
        if len(self.carbonate_sensitivity) > 0:
            simulation_dict["carbonate_sensitivity"] = [
                cs.to_dict() for cs in self.carbonate_sensitivity
            ]
        if len(self.offline_physics) > 0:
            simulation_dict["offline_physics"] = [
                op.to_dict() for op in self.offline_physics
            ]
        if len(self.offline_flux_correction) > 0:
            simulation_dict["offline_flux_correction"] = [
                fc.to_dict() for fc in self.offline_flux_correction
            ]

        return simulation_dict

    @classmethod
    def from_blueprint(
        cls,
        blueprint: str,
    ):
        """Create a `ROMSSimulation` instance from a YAML blueprint.

        This method reads a YAML blueprint file, extracts the relevant configuration
        details, and initializes a `ROMSSimulation` object using the extracted data.

        Parameters
        ----------
        blueprint : str
            The path or URL to the YAML blueprint file. Relative `location`
            values in a blueprint file resolve against the directory of that
            file.

        Returns
        -------
        ROMSSimulation
            An initialized `ROMSSimulation` instance based on the blueprint data.

        Raises
        ------
        ValueError
            If the blueprint file is not in YAML format or if required fields are missing.

        See Also
        --------
        to_blueprint : Saves the simulation as a YAML blueprint.
        from_dict : Creates an instance from a dictionary representation.
        """
        if is_remote_resource(str(blueprint)):
            # a downloaded blueprint has no directory for relative locations to
            # be relative to, so they are left as authored
            source = SourceData(location=blueprint)
            data = source.retriever.read()
            bp = UclaRomsBlueprint.model_validate(yaml.safe_load(data.decode("utf-8")))
        else:
            bp = load_blueprint(blueprint, UclaRomsBlueprint)

        return cls._from_blueprint_model(bp)

    @classmethod
    def _from_blueprint_model(
        cls, bp: UclaRomsBlueprint, *, directory: Path | None = None
    ) -> "ROMSSimulation":
        """Create a `ROMSSimulation` from a loaded blueprint.

        Parameters
        ----------
        bp : UclaRomsBlueprint
            The blueprint.
        directory : Path, optional
            The simulation's working directory; the blueprint's effective working
            directory by default. `build_ahead` passes its staging directory,
            where the step's own directory is not wanted.

        Returns
        -------
        ROMSSimulation
            An initialized instance of `cls`.
        """
        return cls(
            name=bp.name,
            directory=bp.effective_working_dir if directory is None else directory,
            discretization=DiscretizationAdapter(bp).adapt(),
            runtime_code=AddtlCodeAdapter(bp, "run_time").adapt(),
            compile_time_code=(
                AddtlCodeAdapter(bp, "compile_time").adapt()
                if bp.code.compile_time is not None
                else None
            ),
            codebase=CodebaseAdapter(bp).adapt(),
            start_date=bp.runtime_params.start_date,
            end_date=bp.runtime_params.end_date,
            valid_start_date=bp.valid_start_date,
            valid_end_date=bp.valid_end_date,
            marbl_codebase=(MARBLAdapter(bp).adapt() if bp.code.marbl else None),
            use_pio=bp.partitioning.use_pio,
            pio_codebase=(PIOAdapter(bp).adapt() if bp.partitioning.use_pio else None),
            auto_tiling=bp.partitioning.auto_tiling,
            namelist_overrides=bp.namelist_overrides,
            model_grid=GridAdapter(bp).adapt(),
            initial_conditions=InitialConditionAdapter(bp).adapt(),
            tidal_forcing=TidalForcingAdapter(bp).adapt(),
            river_forcing=RiverForcingAdapter(bp).adapt(),
            forcing_corrections=ForcingCorrectionAdapter(bp).adapt(),
            carbonate_sensitivity=CarbonateSensitivityAdapter(bp).adapt(),
            offline_physics=OfflinePhysicsAdapter(bp).adapt(),
            offline_flux_correction=OfflineFluxCorrectionAdapter(bp).adapt(),
            boundary_forcing=BoundaryForcingAdapter(bp).adapt(),
            surface_forcing=SurfaceForcingAdapter(bp).adapt(),
            cdr_forcing=CdrForcingAdapter(bp).adapt(),
            nesting_info=NestingInfoAdapter(bp).adapt(),
        )

    @classmethod
    def stage_namelist(cls, bp: UclaRomsBlueprint, directory: Path) -> StagedNamelist:
        """Stage the runtime code's namelist of a blueprint's run and compose it.

        For a caller that needs what ROMS would read, but not the run: only the
        namelist is staged, under `directory`; no input file is touched.

        Parameters
        ----------
        bp : UclaRomsBlueprint
            The blueprint.
        directory : Path
            Where the simulation lives, so the namelist is staged under it and
            not under the blueprint's own working directory.

        Returns
        -------
        StagedNamelist
            The composed namelist, with ``ntimes`` derived, and ROMS's start.

        Raises
        ------
        ValueError
            If the namelist cannot be staged, or it or the overrides fail
            validation.
        """
        simulation = cls._from_blueprint_model(bp, directory=directory)
        simulation.runtime_code.get(simulation.fs_manager.runtime_code_dir)
        nml = simulation._composed_namelist()
        simulation._derive_ntimes(nml)
        return StagedNamelist(nml, simulation._roms_start() or simulation.start_date)

    def tree(self):
        """Display a tree-style representation of the ROMS simulation structure.

        This method prints a hierarchical representation of the `ROMSSimulation` instance,
        showing the organization of runtime code, compile-time code, and input datasets.
        It mimics the directory structure that will exist after calling `setup()`,
        but does not require `setup()` to have been run.

        Examples
        --------
        >>> simulation.tree()
        /path/to/simulation
        └─── ROMS
             ├── runtime_code
             │   ├── namelist_file.in
             │   └──  marbl_in
             ├── compile_time_code
             │   └── some_source_file.F90
             └──  input_datasets
                  ├── grid_file.nc
                  └──  forcing_file.nc

        Notes
        -----
        - The displayed tree is based on the files tracked by the `ROMSSimulation` instance.
        - It does not necessarily reflect the actual state of the filesystem.
        """
        # Build a dictionary of files connected to this case
        simulation_tree_dict = {}

        if hasattr(self, "input_datasets") and (len(self.input_datasets) > 0):
            simulation_tree_dict.setdefault("input_datasets", {})
            simulation_tree_dict["input_datasets"] = [
                dataset.source.basename for dataset in self.input_datasets
            ]
        if hasattr(self, "runtime_code") and (self.runtime_code is not None):
            simulation_tree_dict.setdefault("runtime_code", {})
            simulation_tree_dict["runtime_code"] = [
                codefile.basename
                for codefile in self.runtime_code.source
                # runtime_code.split("/")[-1] for runtime_code in self.runtime_code.files
            ]

        if hasattr(self, "compile_time_code") and (self.compile_time_code is not None):
            simulation_tree_dict.setdefault("compile_time_code", {})
            simulation_tree_dict["compile_time_code"] = [
                codefile.basename for codefile in self.compile_time_code.source
            ]
        print_dict = {}
        print_dict["ROMS"] = simulation_tree_dict
        return f"{self.directory}\n{_dict_to_tree(print_dict)}"

    def _input_staging_names(self) -> list[tuple[ROMSInputDataset, str]]:
        """Decide the file name each input dataset `setup()` stages is staged under.

        C-Star stages every input in one directory under its source's file name.
        Two inputs sharing a name are staged side by side, the later ones under
        `<stem>_<k><suffix>`, only when they are forcing datasets of one class
        backed by distinct local files whose time records follow on in the order
        listed (sharing at most the time where one ends and the next begins), as
        the same-named outputs of chained runs do; ROMS then reads them in order.
        Any other shared name is refused.

        Returns
        -------
        list[tuple[ROMSInputDataset, str]]
            Every staged dataset in order with the name to stage it under;
            empty means its own name.

        Raises
        ------
        ValueError
            If any name is shared by inputs that cannot be staged side by side;
            every such name is reported.
        """
        staged = self._staged_inputs()

        def names_of(inp: ROMSInputDataset) -> list[str]:
            if inp.source_partitioning:
                return [s.basename for s in inp.partitioned_source.sources]
            return [inp.source.basename]

        holders: dict[str, list[ROMSInputDataset]] = {}
        for inp in staged:
            for name in names_of(inp):
                holders.setdefault(name, []).append(inp)
        used = set(holders)

        renamed: dict[int, str] = {}
        unresolvable: list[str] = []
        for name, group in holders.items():
            if len(group) == 1:
                continue
            if not self._follow_on_forcing_files(group):
                where = "; ".join(f"{g.source.location}" for g in group)
                unresolvable.append(f"{name} ({where})")
                continue
            stem, suffix = Path(name).stem, Path(name).suffix
            k = 2
            for inp in group[1:]:
                while f"{stem}_{k}{suffix}" in used:
                    k += 1
                renamed[id(inp)] = f"{stem}_{k}{suffix}"
                used.add(renamed[id(inp)])

        if unresolvable:
            raise ValueError(
                "These input files share a name, and C-Star stages every input "
                "under its own name in one directory: "
                + "; ".join(unresolvable)
                + ". ROMS names an output file after the model time of its first "
                "record, so outputs of runs that write a file at the same time "
                "share a name. C-Star stages such files side by side only when "
                "they are forcing files of one kind whose time records follow on "
                "in the order listed (sharing at most the time where one ends and "
                "the next begins). Remove or rename one of them; with a workplan "
                "directive, copy the files to use into one directory and point "
                "`path:` at it."
            )

        if renamed:
            moves = ", ".join(
                f"{inp.source.location} -> {renamed[id(inp)]}"
                for inp in staged
                if id(inp) in renamed
            )
            self.log.info(
                f"Input files share a name; staging the later ones under new names "
                f"(ROMS reads them in order): {moves}"
            )
        return [(inp, renamed.get(id(inp), "")) for inp in staged]

    def _follow_on_forcing_files(self, group: list[ROMSInputDataset]) -> bool:
        """Whether same-named input datasets are forcing files whose time records follow on.

        True when all are forcing datasets of one class, each backed by a distinct,
        existing local file (not partitioned), and every consecutive pair in the
        order given shares a time variable with the earlier file's last time at
        or before the later file's first time in each shared one.
        """
        forcing = {id(f) for f in self._forcing_datasets}
        if not (
            all(id(g) in forcing for g in group)
            and len({type(g) for g in group}) == 1
            and all(
                not g.source_partitioning
                and g.source.classification is SourceClassification.LOCAL_BINARY_FILE
                and Path(g.source.location).is_file()
                for g in group
            )
        ):
            return False
        paths = [Path(g.source.location).resolve() for g in group]
        if len(set(paths)) != len(paths):
            return False
        times = [self._dataset_file_times(g) for g in group]
        if any(t is None for t in times):
            return False
        ranges = [t.raw_spans for t in times if t is not None]
        for earlier, later in pairwise(ranges):
            shared = earlier.keys() & later.keys()
            if not shared or any(earlier[v][1] > later[v][0] for v in shared):
                return False
        return True

    def setup(
        self,
        clobber: bool = False,
        build_reuse: "BuildReuse | None" = None,
    ) -> None:
        """Prepare this ROMSSimulation locally by fetching necessary files and compiling
        any external codebases.

        This method ensures that all required components (codebases, runtime code,
        compile-time code, and input datasets) are correctly retrieved and configured
        in the simulation directory.

        The method performs the following steps:
        1. Configures the ROMS and MARBL external codebases.
        2. Fetches and organizes compile-time code.
        3. Fetches and organizes runtime code (e.g., namelists), then checks the
           output settings against ucla-roms' start-up rules
           (`_validate_output_settings`).
        4. Fetches and prepares input datasets.

        Parameters
        ----------
        clobber : bool
            Empty the working directory first, so a prior attempt's files are not
            reused.
        build_reuse : BuildReuse, optional
            Use the shared build cache: look for an entry with this simulation's
            build key and adopt its executable, and publish the build that
            `build()` compiles when there is none (only for a ucla-roms release
            without `cppdefs.opt`). With a pin directory (`BuildReuse.pins_dir`, a
            workflow run's) the step first adopts the build the run pinned, and
            otherwise pins the one it adopts or publishes (`RunPin.settle`).
            `None` (the default) neither looks up, publishes nor pins. The lookup
            is best effort: when it fails the codebases are staged and compiled as
            usual.

        Raises
        ------
        ValueError
            If any required component (e.g., runtime code, compile-time code) is missing.
            If the build reads carbonate sensitivities from forcing files but they
            are missing or incomplete (see `_validate_carbonate_sensitivity_inputs`).
        RuntimeError
            If there is an issue configuring the external codebases.
        OSError
            If ParallelIO is enabled and NETCDFHOME or PNETCDFHOME is not set
            (see `PIOExternalCodeBase.check_dependencies`).

        Notes
        -----
        - Input datasets are only fetched if their date range overlaps the
          simulation's start and end dates.

        See Also
        --------
        build : Compiles the ROMS model.
        is_setup : Checks if the simulation has been properly configured.
        """
        compile_time_code_dir = self.fs_manager.compile_time_code_dir
        runtime_code_dir = self.fs_manager.runtime_code_dir
        input_datasets_dir = self.fs_manager.input_datasets_dir
        run_dir = self.fs_manager.run_dir

        # Before the clobber and the codebase builds, so a refusal deletes and
        # builds nothing.
        staging_names = self._input_staging_names()
        if self.pio_codebase is not None:
            self.pio_codebase.check_dependencies()

        if clobber:
            self.fs_manager.clear()

        try:
            compile_time_code_dir.mkdir(parents=True)
            runtime_code_dir.mkdir(parents=True)
            input_datasets_dir.mkdir(parents=True)
            run_dir.mkdir(
                parents=True, exist_ok=True
            )  # this one gets made by C-Star FSM
        except OSError as e:
            msg = (
                f"The input directory is not empty. Re-run with {ARG_CLOBBER} "
                "to delete the directory and continue."
            )
            raise CstarExpectationFailed(msg) from e

        self.log.info(f"🛠️ Configuring {self.__class__.__name__}")

        self._setup_code(build_reuse)
        self._setup_inputs(staging_names)

    def _setup_code(self, build_reuse: "BuildReuse | None" = None) -> None:
        """Stage and configure the codebases, then stage the compile-time code.

        The first part of `setup()`: what the build depends on. Each codebase is
        cloned into its subdirectory of the working directory and configured
        (Tools-Roms, MARBL and ParallelIO compiled), and its root variable set.

        With `build_reuse`, the compile-time code is staged first (the build key
        and the build identity hash it). When the run pinned a build for this
        identity, the step adopts it before any codebase is cloned
        (`_adopt_run_pin`). Otherwise the codebases are cloned without configuring
        them, and `_adopt_entry` takes the executable and the runtime tools from
        the cache entry the key names (`_cached_entry`), then the run's pin is
        settled (`RunPin.settle`). A step that adopted a build holds no codebase: the
        checkouts are removed and the environment put back. When there is no entry,
        or it is refused (a warning names why), the staged codebases are configured
        and compiled as usual.

        Parameters
        ----------
        build_reuse : BuildReuse, optional
            Look the entry up in the shared build cache, and use the run's pin.

        Raises
        ------
        ValueError
            If the staged ucla-roms release needs compile-time code and there is
            none (see `_refuse_missing_compile_time_code`).
        """
        self._build_reuse = build_reuse
        self._run_pin = None
        if build_reuse is None:
            self._setup_codebases()

            # The staged codebase names the release: refuse a build without the
            # compile-time code it needs before any input is staged.
            self._refuse_missing_compile_time_code()

            self._stage_compile_time_code()
            return

        # the build key and the identity hash the staged compile-time code
        self._stage_compile_time_code()
        self._run_pin = RunPin.locate(
            build_reuse, self._build_identity, step=self.name or "", log=self.log
        )
        if self._adopt_run_pin():
            put_tools_on_path(self._adopted_tools_dir())
            return

        before = _codebase_environment(self.codebases)
        self._setup_codebases(configure=False)
        self._refuse_missing_compile_time_code()
        try:
            key = self.build_key()
            # a submit's request for a fresh build skips the lookup
            entry = None if build_reuse.rebuild_request else self._cached_entry(key)
        except (ValueError, OSError, RuntimeError, CstarError) as e:
            self.log.warning(
                f"Not using a cached ROMS build: its build key cannot be composed "
                f"({e}). Building it in this job instead."
            )
            refusal: str | None = str(e)
        else:
            if entry is None:
                self.log.info(
                    "A fresh ROMS build was requested"
                    if build_reuse.rebuild_request
                    else "The build cache holds no ROMS build for this key"
                )
                refusal = "no entry"
            else:
                refusal = self._adopt_entry(entry, key, BuildOrigin.CACHE)

        if refusal is not None:
            for codebase in (x for x in self.codebases if x is not None):
                codebase.configure()
            return

        self._remove_staged_codebases()
        _restore_environment(before)
        # a step that keeps an adopted build finds the join programs here
        put_tools_on_path(self._adopted_tools_dir())
        assert entry is not None
        if self._run_pin is not None:
            self._run_pin.settle(
                self._build_entry(entry),
                follow=lambda pin: self._adopt_pinned(pin, swap=True),
            )

    def _cached_entry(self, key: RomsBuildKey) -> Path | None:
        """Find the build cache entry the build key names.

        Parameters
        ----------
        key : RomsBuildKey
            The key of this simulation's build.

        Returns
        -------
        Path or None
            ``<cache home>/builds/ucla_roms/<digest>`` when it exists, else `None`.
        """
        entry = entry_path(key.digest())
        return entry if entry.is_dir() else None

    def _remove_staged_codebases(self) -> None:
        """Forget and delete the codebase checkouts staged in this step.

        The one place a step drops its checkouts: after it adopted a build, it
        needs none. Removes only the directories `_setup_codebases` made.
        """
        for codebase in (x for x in self.codebases if x is not None):
            codebase.detach()
            shutil.rmtree(
                self.fs_manager.codebase_subdir(codebase.key), ignore_errors=True
            )
        with suppress(OSError):
            self.fs_manager.codebases_dir.rmdir()  # only when empty

    def _adopted_tools_dir(self) -> Path:
        """The directory holding the runtime tools a step that adopted its build
        copied (`ADOPTED_TOOLS_DIR_NAME` in the build directory).

        Raises
        ------
        ValueError
            If the compile-time code is not staged.
        """
        build_dir = self._build_dir
        if build_dir is None:
            raise ValueError("the compile-time code is not staged")
        return build_dir / ADOPTED_TOOLS_DIR_NAME

    def _adopt_entry(
        self,
        entry: Path,
        key: RomsBuildKey,
        origin: BuildOrigin,
        *,
        pin: RomsBuildPin | None = None,
    ) -> str | None:
        """Take the executable, its record and the runtime tools from a cache entry.

        Holds the entry's lock while it copies, so a rebuild of the entry does not
        replace it underneath. The step's copy of the record names where the
        executable came from (`BUILD_ORIGIN_ENTRY`), the build identity of this
        simulation and the entry's key digest; the entry's own record is left as
        it is. No codebase is copied: the step holds the executable and
        `RUNTIME_TOOLS` only.

        Copying is best effort: a failure of any kind is a refusal, and nothing
        this method copied is left in the step.

        Parameters
        ----------
        entry : Path
            The build cache entry (`build_ahead`).
        key : RomsBuildKey
            The key of this simulation's build.
        origin : BuildOrigin
            Why the entry is used: found by its key, or pinned by the run.
        pin : RomsBuildPin, optional
            The run's pin the entry is adopted for: the entry must then be the one
            the pin describes (`_cache_entry_refusal`) rather than carry `key`, and
            a refusal is not logged here, since the caller says what it does next.

        Returns
        -------
        str or None
            Why the entry was refused (logged as a warning that names the entry,
            unless `pin` is given); `None` when it was adopted.
        """
        copied: BuildCopy | None = None
        reason: str | None
        try:
            with entry_locked(entry):
                if not entry.is_dir():
                    reason = "it does not exist"
                elif (reason := self._cache_entry_refusal(entry, key, pin)) is None:
                    build_dir = self._build_dir
                    assert build_dir is not None, "_build_entry refuses an unstaged one"
                    outcome = self._build_entry(entry).copy_into(
                        build_dir,
                        self._adopted_tools_dir(),
                        self.codebase.key,
                        {
                            BUILD_ORIGIN_ENTRY: str(origin),
                            BUILD_IDENTITY_ENTRY: self._build_identity().digest(),
                            CACHE_DIGEST_ENTRY: entry.name,
                        },
                    )
                    if isinstance(outcome, str):
                        reason = outcome
                    else:
                        copied = outcome
                        self._attach_namelist_schema(build_dir)
                        self.exe_path = copied.executable
                        self._exe_hash = copied.exe_sha256
        except LockTimeoutError as e:
            reason = f"its lock stayed held for {CACHE_LOCK_TIMEOUT:.0f} s"
            if e.holder:
                # the caller adds the closing full stop
                reason += f". {e.holder.rstrip('.')}"
        except Exception as e:
            reason = f"{type(e).__name__}: {e}"
        if reason is None:
            self.log.info(f"Adopted the ROMS build from {entry}")
            return None
        # only what this call copied: never the entry, never the step's own files
        self.exe_path = None
        self._exe_hash = None
        self._namelist_schema = None
        if copied is not None:
            copied.undo()
        if pin is None:
            self.log.warning(
                f"Not using the ROMS build at {entry}: {reason}. "
                "Building it in this job instead."
            )
        return reason

    def _setup_codebases(self, *, configure: bool = True) -> None:
        """Stage each codebase into its subdirectory and set its root variable.

        Parameters
        ----------
        configure : bool
            Configure (compile) each codebase once it is staged; with `False` it is
            only cloned, and `ExternalCodeBase.configure` compiles it later.
        """
        for codebase in (x for x in self.codebases if x is not None):
            self.log.info(f"🔧 Setting up {codebase.__class__.__name__}...")
            codebase_dir = self.fs_manager.codebase_subdir(codebase.key)
            codebase_dir.mkdir(parents=True, exist_ok=True)
            if configure:
                codebase.setup(codebase_dir)
            else:
                codebase.get(codebase_dir)
            os.environ[codebase.root_env_var] = str(codebase_dir)

    def _stage_compile_time_code(self) -> None:
        """Stage the compile-time code, when there is any, into its directory."""
        self.log.info("📦 Fetching compile-time code...")
        if self.compile_time_code is not None:
            self.compile_time_code.get(self.fs_manager.compile_time_code_dir)

    def _stage_runtime_code(self) -> None:
        """Stage the runtime code (the namelist and its companions) into its directory."""
        self.log.info("📦 Fetching runtime code... ")
        if self.runtime_code is not None:
            self.runtime_code.get(self.fs_manager.runtime_code_dir)

    def _setup_inputs(
        self, staging_names: "Sequence[tuple[ROMSInputDataset, str]]"
    ) -> None:
        """Stage the runtime code and the input datasets, checking them as they come.

        The second part of `setup()`, after `_setup_code`.

        Parameters
        ----------
        staging_names : Sequence[tuple[ROMSInputDataset, str]]
            The input datasets to stage, each with the name to stage it under
            (`_input_staging_names`).

        Raises
        ------
        ValueError
            If the output settings break ucla-roms' start-up rules
            (`_validate_output_settings`), or the staged inputs fail a check
            (carbonate sensitivities, river count, forcing coverage).
        """
        self._stage_runtime_code()

        # The output rules read only the namelist, its overrides, the build
        # switches (`cppdefs.opt`, or the namelist) and the dates: refuse before
        # the inputs are staged.
        self._validate_output_settings()

        # InputDatasets
        self.log.info("📦 Fetching input datasets...")
        for inp, name in staging_names:
            # Only datasets whose date range overlaps the Simulation's are staged
            self.log.debug(f"Fetching {inp.source.location}")
            inp.get(local_dir=self.fs_manager.input_datasets_dir, name=name)

        # Everything the check reads is staged now: fail before `build()` compiles.
        self._validate_carbonate_sensitivity_inputs()
        self._validate_offline_inputs()
        self._validate_river_count()
        self._validate_forcing_coverage()
        self._validate_nesting_prefixes()

    @property
    def is_setup(self) -> bool:
        """Check whether the ROMSSimulation is fully configured locally.

        This property verifies that all required components (codebases, runtime code,
        compile-time code, and input datasets) are correctly retrieved and available.

        The following criteria are checked:
        - The ROMS external codebase is correctly configured.
        - The MARBL external codebase is correctly configured (if applicable).
        - Runtime code (e.g., namelists) exists locally.
        - Compile-time code (e.g., build scripts) exists locally.
        - Input datasets the simulation stages (see `_staged_inputs`) exist locally.

        Returns
        -------
        bool
            True if all necessary components are present and properly configured,
            False otherwise.

        Raises
        ------
        AttributeError
            If any required attributes are missing from the instance.

        Notes
        -----
        - If this method returns `False`, `setup()` should be called.
        - Input datasets are only required if `_staged_inputs` selects them: their
          date range overlaps the simulation's and, for forcing, they hold records
          ROMS reads in the run window.

        See Also
        --------
        setup : Fetches and organizes necessary files for the simulation.
        """
        if not self.codebase.is_configured:
            return False
        if self.marbl_codebase and not self.marbl_codebase.is_configured:
            return False
        if self.pio_codebase and not self.pio_codebase.is_configured:
            return False
        if (self.runtime_code is not None) and (not self.runtime_code.exists_locally):
            return False
        if (self.compile_time_code is not None) and (
            not self.compile_time_code.exists_locally
        ):
            return False
        # a dataset that is not staged for this run need not exist locally
        if any(not inp.exists_locally for inp in self._staged_inputs()):
            return False
        return True

    def _overlaps_simulation_dates(self, inp: ROMSInputDataset) -> bool:
        """Determine whether `setup()` fetches an input dataset for this
        simulation, so `attach()` adopts exactly the same set.

        A dataset with unknown dates, or a simulation with unknown dates, is
        always fetched; otherwise a dataset is fetched when it starts on or
        before the simulation's `end_date` (the safe side for a file holding the
        record just before the start). The trim by the files' time axes lives
        in `_forcing_outside_window`.

        Parameters
        ----------
        inp : ROMSInputDataset
            The input dataset to compare against this simulation's date range.

        Returns
        -------
        bool
        """
        return (
            ((inp.start_date is None) or (inp.end_date is None))
            or ((self.start_date is None) or (self.end_date is None))
            or (inp.start_date <= self.end_date)
        )

    _ATTACH_COMPONENT_ERRORS: ClassVar[tuple[type[Exception], ...]] = (
        FileNotFoundError,
        CstarExpectationFailed,
        ValueError,
        RuntimeError,
    )
    """Exceptions raised by a component's `attach()`/`get()`/verification call
    that `attach()` treats as "this component is not resumable", rather than
    letting propagate -- collected into `problems` so every missing piece is
    reported together instead of only the first.
    """

    def attach(self) -> None:
        """Adopt a previously staged, built, and partitioned working directory.

        Counterpart of calling `setup()`, `build()`, and `pre_run()` in
        sequence: instead of staging, cloning, compiling, or partitioning
        anything, this adopts the inputs, codebases, and executable already
        present in this simulation's working directory (`self.directory`),
        left behind by a previous, interrupted attempt, and leaves this
        instance in the same state those three methods would have produced.
        Used to resume an interrupted run without redoing the work it already
        completed.

        Every component (codebases, runtime/compile-time code, input
        datasets and their partitions, the compiled executable and the
        namelist schema `build()` recorded for it) is attached
        independently, and a problem with one does not stop the others from
        being checked, so a single call reports everything the working
        directory is missing at once.

        The one exception is an input dataset that is not present where
        `attach()` expects it: a resumed run's `initial_conditions` typically
        points at a restart file the previous attempt itself wrote (via
        `run()`), which was never staged ahead of time the way `setup()`
        would have staged it. So rather than only ever adopting existing
        files, a dataset that fails to attach is staged instead, with
        `get()`, exactly as `setup()` would have staged it originally.

        Raises
        ------
        CstarExpectationFailed
            Listing every previously staged component that is missing,
            unconfigured, or invalid -- e.g. a codebase without a checkout,
            a missing input dataset or partition piece, a missing or broken
            executable, or one built with another build key (`build_key`).

        See Also
        --------
        setup : Fetches and organizes necessary files for the simulation from scratch.
        build : Compiles the ROMS model.
        pre_run : Partitions locally available input datasets.
        """
        problems: list[str] = []
        staged: list[str] = []

        for additional_code, target_dir, label in (
            (
                self.compile_time_code,
                self.fs_manager.compile_time_code_dir,
                "compile-time code",
            ),
            (self.runtime_code, self.fs_manager.runtime_code_dir, "runtime code"),
        ):
            if additional_code is None:
                continue
            try:
                additional_code.attach(target_dir)
                self.log.debug(f"Attached {label}")
            except self._ATTACH_COMPONENT_ERRORS as e:
                problems.append(str(e))

        # read once the compile-time code is attached: it locates the build directory
        record = (
            read_build_record(build_dir / BUILD_RECORD_NAME)
            if (build_dir := self._build_dir) is not None
            else None
        )
        adopted = record is not None and record.get(BUILD_ORIGIN_ENTRY) in (
            BuildOrigin.CACHE,
            BuildOrigin.PINNED,
        )
        if adopted:
            # a step that adopted its build holds no checkouts, by design
            assert build_dir is not None and record is not None
            problems += adopted_build_problems(
                build_dir, record, lambda: self._build_identity().digest()
            )
            put_tools_on_path(build_dir / ADOPTED_TOOLS_DIR_NAME)
        else:
            for codebase in (x for x in self.codebases if x is not None):
                codebase_dir = self.fs_manager.codebase_subdir(codebase.key)
                try:
                    codebase.attach(codebase_dir)
                    self.log.debug(
                        f"Attached {codebase.__class__.__name__} at {codebase_dir}"
                    )
                except self._ATTACH_COMPONENT_ERRORS as e:
                    problems.append(str(e))

        # Mirrors pre_run's own check -- recorded once, rather than once per
        # dataset, so it appears in `problems` a single time.
        partition_dims: tuple[int, int] | None = None
        if self.io_layout is IOLayout.PARTITIONED:
            n_procs_x, n_procs_y = (
                self.discretization.n_procs_x,
                self.discretization.n_procs_y,
            )
            if n_procs_x is None or n_procs_y is None:
                problems.append(
                    "Cannot partition input datasets: discretization.n_procs_x "
                    "and n_procs_y must both be set (e.g. auto_tiling is not "
                    "yet supported outside of use_pio)."
                )
            else:
                partition_dims = (n_procs_x, n_procs_y)

        try:
            staging_names = self._input_staging_names()
        except ValueError as e:
            # Still check every other input under its own name, so the report is
            # complete; the recorded problem stops the resume either way.
            problems.append(str(e))
            staging_names = [(inp, "") for inp in self._staged_inputs()]

        for inp, name in staging_names:
            try:
                just_staged = False
                try:
                    inp.attach(self.fs_manager.input_datasets_dir, name=name)
                    self.log.debug(f"Attached {inp.source.location}")
                except FileNotFoundError:
                    # A resumed run's initial conditions typically point at a
                    # restart file the previous attempt wrote, which was
                    # never staged ahead of time -- this is the one
                    # component `attach()` is allowed to stage rather than
                    # merely adopt.
                    inp.get(local_dir=self.fs_manager.input_datasets_dir, name=name)
                    staged.append(inp.source.location)
                    just_staged = True
                    self.log.debug(f"Staged {inp.source.location}")

                if inp.partitionable and partition_dims is not None:
                    np_xi, np_eta = partition_dims
                    if just_staged:
                        inp.partition(np_xi=np_xi, np_eta=np_eta)
                    else:
                        inp.attach_partitions(np_xi, np_eta)
            except self._ATTACH_COMPONENT_ERRORS as e:
                problems.append(str(e))

        if build_dir is not None:
            exe_path = build_dir / self._executable_name
            if not exe_path.exists():
                problems.append(f"compiled ROMS executable {exe_path}")
            else:
                try:
                    # the recorded schema first: it names the release the
                    # executable was built for, which decides the flag checks
                    self._attach_namelist_schema(build_dir)
                    self._validate_build_flags(build_dir)
                    verify_roms_linkage(exe_path)
                    self.exe_path = exe_path
                    self._exe_hash = _get_sha256_hash(exe_path)
                    self.log.debug(f"Attached ROMS executable at {exe_path}")
                except self._ATTACH_COMPONENT_ERRORS as e:
                    self._namelist_schema = None
                    problems.append(f"compiled ROMS executable {exe_path}: {e}")

        if not problems and self.use_pio:
            try:
                self._validate_pio_inputs()
            except self._ATTACH_COMPONENT_ERRORS as e:
                problems.append(str(e))

        if not problems:
            try:
                self._validate_carbonate_sensitivity_inputs()
                self._validate_offline_inputs()
            except self._ATTACH_COMPONENT_ERRORS as e:
                problems.append(str(e))

        if problems:
            problem_list = "\n".join(f"  - {p}" for p in problems)
            msg = (
                f"Cannot resume simulation {self.name!r}: the working "
                f"directory {self.directory} is missing previously staged "
                f"components:\n{problem_list}\n"
                "Re-run the step with --clobber to start over."
            )
            msg += (
                f" Note that --clobber deletes {self.fs_manager.output_dir}, "
                "which holds the interrupted attempt's outputs"
            )
            if self.io_layout is IOLayout.PARTITIONED:
                msg += (
                    f", and {self.fs_manager.temp_output_dir}, which holds its "
                    "unjoined outputs, including its restart pieces; "
                )
            else:
                msg += ", including its restarts; "
            msg += "move them aside first to keep them."
            raise CstarExpectationFailed(msg)

        # Not a "missing component" problem: its message must reach the user as is
        self._validate_forcing_coverage()

        msg = f"Attached previously staged simulation {self.name!r}"
        if staged:
            msg += f"; newly staged: {', '.join(staged)}"
        self.log.info(msg)

    @property
    def _build_dir(self) -> Path | None:
        """The directory holding the compiled executable and its build record.

        An override point: a subclass that builds elsewhere returns its own
        directory.

        Returns
        -------
        Path or None
            The common parent of the staged compile-time code, or `None` when it
            is not staged. Without compile-time code, the directory it would have
            been staged into.
        """
        if self.compile_time_code is None:
            return self.fs_manager.compile_time_code_dir
        if self.compile_time_code.working_copy:
            return self.compile_time_code.working_copy.common_parent
        return None

    @property
    def _executable_name(self) -> str:
        """The file name of the compiled executable in `_build_dir`.

        An override point: a subclass whose build produces another executable
        returns its name.
        """
        return ROMS_EXECUTABLE_NAME

    @classmethod
    def build_ahead(
        cls,
        blueprint: UclaRomsBlueprint,
        *,
        rebuild: bool = False,
        fresh: "Collection[Path]" = (),
        pins_dir: Path | None = None,
        rebuild_request: str = "",
    ) -> Path:
        """Make sure the shared build cache holds the ROMS build of `blueprint`.

        Entries live at ``<cache home>/builds/ucla_roms/<digest>/``, where the
        digest names the build key (`RomsBuildKey.digest`). An entry is laid out
        like a working directory holding only code: ``input/codebases/{roms,marbl,pio}``
        and the build directory with the executable and ``cstar_build.json``. A job
        copies from it (``setup(build_reuse=...)``) instead of compiling.

        The codebases are cloned and the compile-time and runtime code staged on
        every call, which is cheap and fails a bad blueprint before anything is
        queued; only a missing or refused entry is compiled. The process
        environment is left as it was found.

        Parameters
        ----------
        blueprint : UclaRomsBlueprint
            The step's merged blueprint.
        rebuild : bool
            Rebuild a matching entry that already exists, unless it is in `fresh`.
        fresh : Collection[Path]
            Entries this submit has already rebuilt.
        pins_dir : Path, optional
            The run's pin directory. Under the pin lock for the blueprint's build
            identity, a usable pin (`RunPin.usable`, `pin_key_refusal`) that
            `rebuild` and `rebuild_request` do not override is returned without
            building; otherwise the build is made as without a pin and the pin moves
            to it (`RunPin.settle_locked`). A pin that cannot be read or written is warned
            about and the build is made without it.
        rebuild_request : str
            A submit's request for one fresh build: it rebuilds the entry, and a
            pin made for another request (or none) is not used.

        Returns
        -------
        Path
            The build cache entry holding the build.

        Raises
        ------
        CstarError
            If the build finished but cannot be shared (see `_build_for_cache`).
        ValueError
            If the blueprint's build is inconsistent (see `_validate_build_switches`).
        OSError
            If ParallelIO is enabled and its dependencies are not set.
        """
        staging = new_staging_dir(APP_NAME)
        try:
            # the toolchain's modules and env load on first use: before the
            # snapshot, so restoring the codebase variables keeps them
            _ = get_sysmgr().environment
            simulation = cls._from_blueprint_model(blueprint, directory=staging)
            with _restored_codebase_environment(simulation.codebases):
                simulation._stage_build_code()
                key = simulation.build_key()
                entry = staging.parent / key.digest()

                def publish() -> Path:
                    return publish_build(
                        staging,
                        key.digest(),
                        build=lambda: simulation._build_for_cache(key),
                        refusal=lambda path: simulation._cache_entry_refusal(path, key),
                        rebuild=(rebuild or bool(rebuild_request))
                        and entry not in fresh,
                    ).entry

                run_pin = RunPin.locate(
                    BuildReuse(pins_dir=pins_dir, rebuild_request=rebuild_request),
                    simulation._build_identity,
                    step=simulation.name or "",
                    log=simulation.log,
                )
                if run_pin is None:
                    return publish()
                with run_pin.locked("pin its build") as held:
                    if not held:
                        # build without the pin
                        return publish()
                    pinned = None
                    try:
                        if not rebuild:
                            pinned = simulation._pinned_entry_ahead(run_pin, key)
                    except (OSError, CstarError, ValueError) as e:
                        simulation.log.warning(f"Could not read the run's pin: {e}")
                    if pinned is not None:
                        shutil.rmtree(staging, ignore_errors=True)
                        return pinned
                    published = publish()
                    try:
                        run_pin.settle_locked(
                            simulation._build_entry(published), follow=None
                        )
                    except (LockTimeoutError, OSError, CstarError, ValueError) as e:
                        simulation.log.warning(
                            f"Could not pin the ROMS build {published}: {e}"
                        )
                    return published
        except BaseException:
            # a failed build leaves nothing in the cache
            shutil.rmtree(staging, ignore_errors=True)
            raise

    def _stage_build_code(self) -> None:
        """Stage what the build key and the build read, without compiling.

        The first half of `build_ahead`: ParallelIO's dependencies are checked, the
        codebases are cloned (not configured: the commits are all the key needs, and
        a cache hit must not compile MARBL, ParallelIO or Tools-Roms), the
        compile-time and runtime code are staged, and the build switches are
        validated. No input dataset is touched.

        Raises
        ------
        ValueError
            If the staged ucla-roms release needs compile-time code and there is
            none, or the build flags disagree with the code or namelist.
        OSError
            If ParallelIO is enabled and NETCDFHOME or PNETCDFHOME is not set.
        """
        if self.pio_codebase is not None:
            self.pio_codebase.check_dependencies()
        self.fs_manager.compile_time_code_dir.mkdir(parents=True)
        self.fs_manager.runtime_code_dir.mkdir(parents=True)
        self._setup_codebases(configure=False)
        self._refuse_missing_compile_time_code()
        self._stage_compile_time_code()
        self._stage_runtime_code()
        if (build_dir := self._build_dir) is None:
            raise ValueError("The compile-time code is not staged")
        self._validate_build_switches(build_dir)

    def _build_for_cache(self, key: RomsBuildKey) -> None:
        """Compile the staged build so that it can be published as a cache entry.

        Parameters
        ----------
        key : RomsBuildKey
            The key the build is published under.

        Raises
        ------
        CstarError
            If the finished build cannot be reused for `key`, for instance because
            its record could not be written: a build the user asked to share must
            be shareable.
        RuntimeError
            If a codebase or ROMS does not compile.
        """
        for codebase in (x for x in self.codebases if x is not None):
            codebase.configure()
        # `build_ahead` publishes this build and pins it itself, holding the
        # locks; `build()` must not share it again from inside them, whatever the
        # simulation was given
        reuse, self._build_reuse = self._build_reuse, None
        try:
            self.build()
        finally:
            self._build_reuse = reuse
        build_dir = self._build_dir
        assert build_dir is not None, "build() refuses an unstaged build directory"
        refusal = reuse_refusal(
            build_dir / self._executable_name,
            read_build_record(build_dir / BUILD_RECORD_NAME),
            key,
        )
        if refusal is not None:
            raise CstarError(
                f"ROMS was built in {build_dir} but its build cannot be shared: "
                f"{refusal}"
            )
        # one step's namelist does not belong in a shared build
        shutil.rmtree(self.fs_manager.runtime_code_dir, ignore_errors=True)

    def _build_entry(self, path: Path) -> RomsBuildEntry:
        """Describe a build cache entry as this simulation lays out its build.

        Parameters
        ----------
        path : Path
            The entry, laid out like a working directory.

        Returns
        -------
        RomsBuildEntry
            The entry, whose build directory is the counterpart of `_build_dir`.

        Raises
        ------
        ValueError
            If the compile-time code is not staged, or the build directory is not
            inside the working directory.
        """
        build_dir = self._build_dir
        if build_dir is None:
            raise ValueError("the compile-time code is not staged")
        try:
            relative = build_dir.resolve().relative_to(self.fs_manager.root_dir)
        except ValueError:
            raise ValueError(
                f"the build directory {build_dir} is outside the working directory "
                f"{self.fs_manager.root_dir}"
            ) from None
        return RomsBuildEntry(
            path=path, build_subdir=relative, executable_name=self._executable_name
        )

    def _cache_entry_refusal(
        self, entry: Path, key: RomsBuildKey, pin: RomsBuildPin | None = None
    ) -> str | None:
        """Say why an existing build cache entry cannot be reused for `key`.

        Parameters
        ----------
        entry : Path
            The entry, laid out as `build_ahead` describes.
        key : RomsBuildKey
            The key of the build wanted.
        pin : RomsBuildPin, optional
            Check the entry against the run's pin instead: its build key and its
            executable's SHA-256 must be the pinned ones. The pin accepts a key
            that differs in site drift, which `_adopt_pinned` has checked.

        Returns
        -------
        str or None
            Why it cannot be reused (`RomsBuildEntry.refusal`); `None` when it can.
        """
        try:
            build_entry = self._build_entry(entry)
        except ValueError as e:
            return str(e)
        return build_entry.refusal(
            key,
            [x for x in self.codebases if x is not None],
            self.codebase.key,
            pin,
        )

    def build(self, rebuild: bool = False) -> None:
        """Compile the ROMS executable from source code.

        This method compiles the ROMS simulation based on the retrieved
        compile-time code and source files. The compilation process occurs
        in the working directory of `compile_time_code`. An executable already
        there is reused, unless `rebuild=True`, when its build record holds this
        simulation's build key (`build_key`) and its SHA-256, and its linkage
        checks out; otherwise the log says why it is rebuilt.

        Parameters
        ----------
        rebuild : bool, optional
            If True, forces recompilation even if the executable already exists
            and the source code has not changed. Default is False.

        Raises
        ------
        ValueError
            If `compile_time_code` is None and the pinned ucla-roms release reads
            `cppdefs.opt`, if it is not staged, or if the build flags disagree with
            the compile-time code or namelist (see `_validate_build_switches`).
        RuntimeError
            If an error occurs during the compilation process.

        Notes
        -----
        - A ucla-roms release without `cppdefs.opt` (0.17.0 onward) builds without
          compile-time code, in the directory it would have been staged into;
          MARBL and ParallelIO are `make` options then (`_make_options`).
        - This method first attempts to clean the build directory before compilation.
        - The compiled executable is stored in the `exe_path` attribute.
        - Compilation uses the system's default compiler, which can be configured
          through `cstar_sysmgr.environment.compiler`.

        Examples
        --------
        >>> simulation.build()
        Compiling UCLA-ROMS configuration...
        UCLA-ROMS compiled at /path/to/build/directory

        >>> simulation.build(rebuild=True)
        Recompiling UCLA-ROMS...
        Compilation complete.

        See Also
        --------
        setup : Ensures necessary files are available before compilation.
        run : Executes the compiled ROMS model.
        """
        self._refuse_missing_compile_time_code()
        if (build_dir := self._build_dir) is None:
            raise ValueError(
                "Unable to compile ROMSSimulation: "
                + "\nROMSSimulation.compile_time_code is not staged locally."
                + "\n Call ROMSSimulation.compile_time_code.get() and try again"
            )
        build_dir.mkdir(parents=True, exist_ok=True)
        self._validate_build_switches(build_dir)

        # The command, and the key recorded with the build, follow the schema the
        # pin selects; a build reused below adopts the schema its record names.
        # A step that adopted its build has no checkout to select it from (a
        # commit-hash pin resolves its release in the clone), so it keeps the
        # schema its record named.
        if self.codebase.working_copy is not None:
            self._namelist_schema = None
        make_variables = self._make_variables()
        key = self._build_key_for_record(make_variables)

        exe_path = build_dir / ROMS_EXECUTABLE_NAME
        if not rebuild and key is not None and exe_path.exists():
            refusal = self._adopt_build(build_dir, key)
            if refusal is None:
                self.log.info(
                    f"ROMS has already been built at {exe_path} with the same "
                    "code and build settings (its build record matches). "
                    "If you would like to recompile, call "
                    "ROMSSimulation.build(rebuild = True)"
                )
                return
            self.log.info(f"Rebuilding ROMS at {build_dir}: {refusal}")

        # an executable this build replaces takes its record with it, so a
        # record never outlives the build it describes
        try:
            (build_dir / BUILD_RECORD_NAME).unlink(missing_ok=True)
        except OSError as e:
            self.log.warning(f"Could not remove the previous ROMS build record: {e}")

        if (build_dir / "Compile").is_dir():
            _run_cmd(
                "make compile_clean",
                cwd=build_dir,
                msg_err="Error when cleaning existing ROMS compilation.",
                raise_on_error=True,
            )

        if self._prepare_to_compile():
            # the commits and the schema came from a record before; the
            # checkouts name them now
            self._namelist_schema = None
            make_variables = self._make_variables()
            key = self._build_key_for_record(make_variables)
        self._ensure_makefile(build_dir)

        assert_single_toolchain_stack(make_variables.get(MAKE_VARIABLE_MPI_WRAPPER))

        _run_cmd(
            "make "
            + " ".join(
                f"{name}={shlex.quote(value)}" for name, value in make_variables.items()
            ),
            cwd=build_dir,
            msg_pre="Compiling UCLA-ROMS configuration...",
            msg_post=f"UCLA-ROMS compiled at {build_dir}",
            msg_err="Error when compiling ROMS.",
            raise_on_error=True,
        )

        verify_roms_linkage(exe_path)

        self.exe_path = exe_path
        self._exe_hash = _get_sha256_hash(exe_path)
        self._namelist_schema = self._select_namelist_schema()
        self._write_build_record(build_dir, self._namelist_schema, key)

        # An older release's key holds the domain's `cppdefs.opt`: an entry per
        # domain is not worth sharing.
        if (
            self._build_reuse is not None
            and key is not None
            and not self._reads_cppdefs_opt()
        ):
            self._share_build(key)

    def _share_build(self, key: RomsBuildKey) -> None:
        """Publish the build this step just compiled as a build cache entry.

        Best effort: the job never fails because its build could not be shared or
        pinned, and a failure leaves nothing half-copied. When another job
        published an entry with this key first, that entry is kept and this step
        runs its executable (`_swap_to_entry`), so the steps of a run that share a
        key run the same bytes.

        With a pin directory the whole step runs under the pin lock of the build
        identity, taken before any entry lock. If another step of the run pinned a
        build while this one compiled and this step may use it (`RunPin.usable`),
        the step runs that build instead (the swap, origin ``pinned``) and
        publishes nothing; otherwise it publishes (replacing the entry when a fresh
        build was requested) and settles the pin to the published entry
        (`RunPin.settle_locked`). Only a release without `cppdefs.opt` publishes
        from a job, so an older release gets no pin.

        Parameters
        ----------
        key : RomsBuildKey
            The key the build was recorded with.
        """
        run_pin = self._run_pin
        if run_pin is None:
            self._publish(key)
            return

        def follow(pin: RomsBuildPin) -> str | None:
            return self._adopt_pinned(pin, swap=True)

        try:
            with run_pin.locked("share its build") as held:
                if not held:
                    # keep this step's own build: nothing is published
                    return
                if (pin := run_pin.usable()) is not None and run_pin.try_follow(
                    pin, follow
                ):
                    return
                if (entry := self._publish(key)) is not None:
                    run_pin.settle_locked(self._build_entry(entry), follow=follow)
        except (LockTimeoutError, OSError, CstarError, ValueError, RuntimeError) as e:
            self.log.warning(
                f"Could not share or pin the ROMS build in the build cache: {e}; "
                "this step keeps its own build"
            )

    def _publish(self, key: RomsBuildKey) -> Path | None:
        """Publish this step's build under `key`, or run the entry that is there.

        Parameters
        ----------
        key : RomsBuildKey
            The key the build was recorded with.

        Returns
        -------
        Path or None
            The cache entry holding the build the step now runs; `None`, with a
            warning, when it could not be shared (the step keeps its own build).
        """
        staging: Path | None = None

        def copy() -> None:
            assert staging is not None
            # raises when the build directory is not staged
            build_entry = self._build_entry(staging)
            build_dir = self._build_dir
            assert build_dir is not None, "_build_entry refuses an unstaged one"
            build_entry.fill(
                {
                    codebase.key: self.fs_manager.codebase_subdir(codebase.key)
                    for codebase in self.codebases
                    if codebase is not None
                },
                build_dir,
            )

        try:
            staging = new_staging_dir(APP_NAME)
            entry, built = publish_build(
                staging,
                key.digest(),
                build=copy,
                refusal=lambda path: self._cache_entry_refusal(path, key),
                rebuild=self._build_reuse is not None
                and bool(self._build_reuse.rebuild_request),
                keep_unshared=False,
            )
            if built:
                self.log.info(f"Shared the ROMS build in the build cache at {entry}")
            else:
                self._swap_to_entry(entry, key)
            return entry
        except (LockTimeoutError, OSError, CstarError, ValueError, RuntimeError) as e:
            if staging is not None:
                shutil.rmtree(staging, ignore_errors=True)
            self.log.warning(
                f"Could not share the ROMS build in the build cache: {e}; "
                "this step keeps its own build"
            )
            return None

    def _adopt_run_pin(self) -> bool:
        """Adopt the build the run pinned for this identity, before any checkout.

        The first part of `_setup_code` for a step that has a pin directory: no
        codebase is cloned and the network is not used. A pin that cannot be used
        (its entry is gone, its executable changed or no longer links, or the
        build differs) is warned about once and remembered, so the step goes on
        with the lookup, or compiles, and the pin moves to the build it ends up
        with (`RunPin.settle`).

        Returns
        -------
        bool
            Whether the pinned build was adopted.
        """
        if self._run_pin is None:
            return False
        if (pin := self._run_pin.usable()) is None:
            return False
        if (reason := self._adopt_pinned(pin, swap=False)) is None:
            return True
        self._run_pin.reject(pin, reason)
        return False

    def _adopt_pinned(self, pin: RomsBuildPin, *, swap: bool) -> str | None:
        """Run the cache entry a pin names in place of any build this step has.

        The entry must be the pinned one (`pinned_build_refusal`) and link
        (`_cache_entry_refusal`). The key of this step is composed with the
        pin's commits, so no checkout is needed, and the build may differ from it
        only by site drift: such differences are logged in one warning, build
        differences refuse the pin. The step's record names the origin
        ``pinned``, and the namelist schema comes from the entry's record.

        Parameters
        ----------
        pin : RomsBuildPin
            The run's pin.
        swap : bool
            The step already has an executable (it compiled, or adopted another
            entry): replace it as `_swap_to_entry` does, keeping it if the pin is
            refused. Otherwise copy as `_adopt_entry` does.

        Returns
        -------
        str or None
            Why the pin cannot be used (not logged here); `None` when adopted.
        """
        entry = entry_path(pin.cache_digest)
        saved = self._namelist_schema
        try:
            schema = namelist_schema_named(pin.namelist_schema)
            if schema is None:
                return f"it names the unknown namelist schema {pin.namelist_schema!r}"
            # the pin's schema answers what the release reads, with no checkout
            self._namelist_schema = schema
            key = self._compose_build_key(
                self._make_variables(),
                commits=pin.commits(),
            )
        except Exception as e:
            return f"its key cannot be compared ({type(e).__name__}: {e})"
        finally:
            self._namelist_schema = saved
        refusal, environment = pin_key_refusal(pin, key)
        if refusal is not None:
            return refusal
        if swap:
            refusal = self._swap_to_entry(entry, key, BuildOrigin.PINNED, pin=pin)
        else:
            refusal = self._adopt_entry(entry, key, BuildOrigin.PINNED, pin=pin)
        if refusal is not None:
            return refusal
        if environment:
            self.log.warning(
                f"This step keeps the run's ROMS build from {entry} although the "
                f"environment differs: {'; '.join(environment)}"
            )
        return None

    def _pinned_entry_ahead(self, run_pin: RunPin, key: RomsBuildKey) -> Path | None:
        """Return the pinned entry a submit may use without building.

        Parameters
        ----------
        run_pin : RunPin
            The run's pin of the blueprint's build identity, locked by the caller.
        key : RomsBuildKey
            The blueprint's key; its commits are replaced by the pin's, so a
            branch that moved since the pin does not unpin the run.

        Returns
        -------
        Path or None
            The entry, when a pin this submit may use (`RunPin.usable`) describes an
            entry that is intact and differs from `key` by site drift only.
        """
        if (pin := run_pin.usable()) is None:
            return None
        entry = entry_path(pin.cache_digest)
        pinned_key = dataclasses.replace(key, **pin.commits())
        refusal, _ = pin_key_refusal(pin, pinned_key)
        if refusal is None:
            try:
                with entry_locked(entry):
                    refusal = self._cache_entry_refusal(entry, pinned_key, pin)
            except LockTimeoutError as e:
                refusal = str(e)
        if refusal is not None:
            run_pin.reject(pin, refusal)
            return None
        self.log.info(f"The run's pinned ROMS build {entry} is used as it is")
        return entry

    def _swap_to_entry(
        self,
        entry: Path,
        key: RomsBuildKey,
        origin: BuildOrigin = BuildOrigin.CACHE,
        *,
        pin: RomsBuildPin | None = None,
    ) -> str | None:
        """Run the executable of a build cache entry in place of this step's own.

        Adopts the entry as `_adopt_entry` does, which replaces the executable and
        its record and leaves the step's checkouts where they are. When the entry is
        refused after all, the step's own executable and record are put back.

        Parameters
        ----------
        entry : Path
            The entry another job published for `key`, or the run's pinned one.
        key : RomsBuildKey
            The key of this step's build.
        origin : BuildOrigin
            Recorded as the origin of the executable the step runs.
        pin : RomsBuildPin, optional
            The pin the entry is adopted for (see `_adopt_entry`).

        Returns
        -------
        str or None
            Why the entry was refused, in which case the step keeps its own
            build; `None` when the step runs the entry's.
        """
        build_dir = self._build_dir
        assert build_dir is not None, "the step has just been built"
        own = {
            build_dir / name: build_dir / f"{name}.own"
            for name in (self._executable_name, BUILD_RECORD_NAME)
        }
        saved = (self.exe_path, self._exe_hash, self._namelist_schema)
        refusal: str | None = "interrupted"
        try:
            for path, backup in own.items():
                os.replace(path, backup)
            refusal = self._adopt_entry(entry, key, origin, pin=pin)
        finally:
            for path, backup in own.items():
                if refusal is None:
                    backup.unlink(missing_ok=True)
                elif backup.exists():
                    os.replace(backup, path)
            if refusal is not None:
                self.exe_path, self._exe_hash, self._namelist_schema = saved
        return refusal

    def _prepare_to_compile(self) -> bool:
        """Make sure the codebases the compile reads are staged and configured.

        The single place a job decides to compile: `build()` calls it once the
        executable in the step could not be kept. A step that adopted a build
        (`_adopt_entry`) has no checkout, so when its executable is refused after
        all (changed, or the build settings differ now) the codebases are staged
        and configured here. A step that holds its checkouts is left as it is.

        Returns
        -------
        bool
            Whether the codebases were staged here, so the commits the build key
            names (read from the step's build record until now) may have changed.
        """
        # a step stages every codebase or none; the compile reads ucla-roms' first
        if self.codebase.working_copy is not None:
            return False
        self._setup_codebases()
        return True

    def _make_variables(self) -> dict[str, str]:
        """List the variables C-Star passes on the ROMS `make` command line.

        The one source of both the command `build()` runs and the `make_variables`
        of its build key.

        Returns
        -------
        dict[str, str]
            In command order: ``BUILD_MODE=debug`` when `CSTAR_DEBUG_BUILD_MODE` is
            on; the explicit ``MPI_WRAPPER`` (`explicit_mpi_wrapper`); the rpath
            ``USER_LDFLAGS`` (`rpath_link_flags`); ``MARBL`` and ``PIO`` for a
            release without `cppdefs.opt` (`_make_options`); and ``COMPILER``.
            Values are not shell-quoted.
        """
        variables: dict[str, str] = {}
        if is_flag_enabled(ENV_CSTAR_DEBUG_BUILD_MODE):
            variables[MAKE_VARIABLE_BUILD_MODE] = "debug"
        if (mpi_wrapper := explicit_mpi_wrapper()) is not None:
            variables[MAKE_VARIABLE_MPI_WRAPPER] = mpi_wrapper
        if rpath_flags := rpath_link_flags():
            variables[MAKE_VARIABLE_USER_LDFLAGS] = rpath_flags
        variables.update(self._make_options())
        variables[MAKE_VARIABLE_COMPILER] = get_sysmgr().environment.compiler
        return variables

    def build_key(self) -> RomsBuildKey:
        """Describe what the executable this simulation builds depends on.

        `build()` reuses an executable only when the key recorded with it equals
        this key, and `attach()` refuses one built from other code or settings
        (`resume_refusal`). A make variable set in the environment rather than by
        C-Star is part of the key, and is warned about once (see
        `RomsBuildKey.shell_make_variables`).

        Returns
        -------
        RomsBuildKey

        Raises
        ------
        ValueError
            If a codebase or the compile-time code is not staged.
        """
        return self._compose_build_key(self._make_variables())

    def _compose_build_key(
        self,
        make_variables: dict[str, str],
        commits: "Mapping[str, str | None] | None" = None,
    ) -> RomsBuildKey:
        """Compose the build key for the given `make` command-line variables.

        Parameters
        ----------
        make_variables : dict[str, str]
            The variables C-Star passes to `make` (`_make_variables`).
        commits : Mapping[str, str | None], optional
            The commits to name, as `_commits` returns them; a step that checks a
            pinned build before it has any checkout passes the pin's.

        Returns
        -------
        RomsBuildKey

        Raises
        ------
        ValueError
            If a codebase or the compile-time code is not staged.
        """
        commits = self._commits() if commits is None else commits
        ucla_roms_commit = commits["ucla_roms_commit"]
        assert ucla_roms_commit is not None, "ucla-roms is always a codebase"
        compile_time_files = self._compile_time_files()

        cstar_sysmgr = get_sysmgr()
        environment = cstar_sysmgr.environment
        from_environment = shell_make_variables(make_variables)
        from_shell = {
            name: value
            for name, value in from_environment.items()
            if name not in environment.environment_variables
        }
        if from_shell:
            settings = ", ".join(
                f"{name}={value!r}" for name, value in from_shell.items()
            )
            warn_once(
                f"Your environment sets {settings}, which the ROMS build reads: "
                "C-Star records it with each build and reuses a build only where it "
                "is set the same way. Unset it unless you mean to change the build."
            )

        return RomsBuildKey(
            ucla_roms_commit=ucla_roms_commit,
            marbl_commit=commits["marbl_commit"],
            pio_commit=commits["pio_commit"],
            make_variables=dict(make_variables),
            shell_make_variables=from_environment,
            system=cstar_sysmgr.name,
            toolchain_profile=environment.profile,
            modules=tuple(environment.modules),
            prefixes=dependency_prefixes(),
            compiler_version=compiler_version(
                resolved_mpi_wrapper(make_variables.get(MAKE_VARIABLE_MPI_WRAPPER))
            ),
            compile_time_files=compile_time_files,
        )

    def _commits(self) -> dict[str, str | None]:
        """Name the commit of each codebase, as `RomsBuildKey` holds them.

        Returns
        -------
        dict[str, str | None]
            ``ucla_roms_commit``, ``marbl_commit`` and ``pio_commit``; `None` for
            a codebase the simulation does not have. They come from the checkouts
            when every codebase has one, else from the build key in the step's
            build record (a step that adopted a cached executable has no
            checkouts).

        Raises
        ------
        ValueError
            If a codebase is not staged and the build record holds no build key.
        """
        present = {
            "ucla_roms_commit": self.codebase,
            "marbl_commit": self.marbl_codebase,
            "pio_commit": self.pio_codebase,
        }
        staged = [c for c in present.values() if c is not None]
        if all(c.working_copy is not None for c in staged):
            return {
                name: c.working_copy.checkout_hash
                if c is not None and c.working_copy is not None
                else None
                for name, c in present.items()
            }
        record = (
            read_build_record(self._build_dir / BUILD_RECORD_NAME)
            if self._build_dir is not None
            else None
        )
        recorded = None if record is None else record.get(BUILD_KEY_ENTRY)
        if isinstance(recorded, dict) and isinstance(
            recorded.get("ucla_roms_commit"), str
        ):
            return {name: recorded.get(name) for name in present}
        missing = next(c for c in staged if c.working_copy is None)
        raise ValueError(
            f"Cannot describe the ROMS build: {missing.__class__.__name__} "
            "is not staged. Call ROMSSimulation.setup() first."
        )

    def _compile_time_files(self) -> dict[str, str]:
        """Hash the staged compile-time files, by path relative to the build dir.

        Returns
        -------
        dict[str, str]
            Empty for a release without compile-time code.

        Raises
        ------
        ValueError
            If the compile-time code is not staged.
        """
        if self.compile_time_code is None:
            return {}
        staged = self.compile_time_code.working_copy
        if staged is None:
            raise ValueError(
                "Cannot describe the ROMS build: the compile-time code is not "
                "staged. Call ROMSSimulation.setup() first."
            )
        return {
            str(path.relative_to(staged.common_parent)): _get_sha256_hash(path)
            for path in staged.paths
        }

    def _build_identity(self) -> RomsBuildIdentity:
        """Describe what this simulation's build is asked to be.

        Needs no codebase checkout and no network, and does not select the
        namelist schema.

        Returns
        -------
        RomsBuildIdentity

        Raises
        ------
        ValueError
            If the compile-time code is not staged.
        """
        variables: dict[str, str] = {}
        if is_flag_enabled(ENV_CSTAR_DEBUG_BUILD_MODE):
            variables[MAKE_VARIABLE_BUILD_MODE] = "debug"
        elif MAKE_VARIABLE_BUILD_MODE in os.environ:
            variables[MAKE_VARIABLE_BUILD_MODE] = os.environ[MAKE_VARIABLE_BUILD_MODE]
        left_out = {
            MAKE_VARIABLE_BUILD_MODE,
            MAKE_VARIABLE_MARBL,
            MAKE_VARIABLE_PIO,
            *PIN_DRIFT_MAKE_VARIABLES,
        }
        variables.update(
            {
                name: os.environ[name]
                for name in MAKEDEFS_USER_OPTIONS
                if name in os.environ and name not in left_out
            }
        )
        return RomsBuildIdentity(
            codebases={
                c.key: {
                    "location": c.source.location,
                    "checkout_target": c.source.checkout_target,
                }
                for c in self.codebases
            },
            compile_time_files=self._compile_time_files(),
            marbl=self.marbl_codebase is not None,
            pio=self.use_pio,
            build_variables=variables,
        )

    def _build_key_for_record(
        self, make_variables: dict[str, str]
    ) -> RomsBuildKey | None:
        """Compose the build key `build()` checks and records, or warn.

        A key that cannot be composed never stops a build (record-keeping never
        stops a run): the executable is then rebuilt and recorded without a key.

        Parameters
        ----------
        make_variables : dict[str, str]
            The variables C-Star passes to `make` (`_make_variables`).

        Returns
        -------
        RomsBuildKey or None
            `None`, with a warning, when the key cannot be composed.
        """
        try:
            return self._compose_build_key(make_variables)
        except Exception as e:
            self.log.warning(
                f"Could not describe the ROMS build ({e}); building without reusing "
                "an earlier build or recording a build key"
            )
            return None

    def _adopt_build(self, build_dir: Path, key: RomsBuildKey) -> str | None:
        """Adopt the executable in `build_dir` when the reuse rule allows it.

        On success `exe_path`, `_exe_hash` and the namelist schema the record names
        are set, as `build()` would have set them.

        Parameters
        ----------
        build_dir : Path
            The directory holding the executable and its build record.
        key : RomsBuildKey
            The key of this simulation's build.

        Returns
        -------
        str or None
            Why the executable cannot be reused (`kept_build_refusal`, the recorded
            schema, or its linkage); `None` when it was adopted.
        """
        exe_path = build_dir / ROMS_EXECUTABLE_NAME
        record = read_build_record(build_dir / BUILD_RECORD_NAME)
        try:
            # hashing the executable can fail to read it: that is a miss too
            if (refusal := kept_build_refusal(exe_path, record, key)) is not None:
                return refusal
            assert record is not None, "kept_build_refusal refuses a missing record"
            self._attach_namelist_schema(build_dir)
            verify_roms_linkage(exe_path)
        except (ValueError, RuntimeError, OSError) as e:
            self._namelist_schema = None
            return str(e)
        self.exe_path = exe_path
        self._exe_hash = record[EXE_SHA256_ENTRY]
        return None

    def _write_build_record(
        self,
        build_dir: Path,
        schema: type[RomsNamelistBase],
        key: RomsBuildKey | None = None,
    ) -> None:
        """Record beside the compiled executable what it was built for.

        `attach()` reads back the namelist schema, so a resumed run writes the
        namelist the executable reads even after a C-Star upgrade adds a schema
        that its ucla-roms pin (a branch, or a commit hash that cannot be resolved
        to a release) would now select. With a build key, the record also holds
        the key and the executable's SHA-256, host and build time, which decide
        whether `build()` reuses the executable and `attach()` resumes it.

        A record that fails to be composed or written is logged, not raised: the
        next build here then rebuilds, and a resume selects the schema from the
        pin, as for a build by an earlier C-Star.

        Parameters
        ----------
        build_dir : Path
            The directory holding the compiled executable.
        schema : type[RomsNamelistBase]
            The namelist schema selected for the build.
        key : RomsBuildKey, optional
            The key `ROMSSimulation.build` built for. The GPU model's build passes
            none: it records its own key (`_build_record`).
        """
        path = build_dir / BUILD_RECORD_NAME
        try:
            record = self._build_record(schema)
            # without the executable's hash the record could not be reused
            if key is not None and self._exe_hash is not None:
                record.update(
                    build_provenance(
                        key, self._exe_hash, identity_digest=self._identity_digest()
                    )
                )
            path.write_text(json.dumps(record, indent=2) + "\n")
        except Exception as e:
            self.log.warning(f"Could not write the ROMS build record {path}: {e}")

    def _identity_digest(self) -> str:
        """Digest `_build_identity` for the record, or warn and return ``""``."""
        try:
            return self._build_identity().digest()
        except Exception as e:
            self.log.warning(f"Could not describe the ROMS build identity ({e})")
            return ""

    def _build_record(self, schema: type[RomsNamelistBase]) -> dict[str, Any]:
        """Describe the build for the record written beside the executable.

        An override point: a subclass adds what else its build must remember.

        Parameters
        ----------
        schema : type[RomsNamelistBase]
            The namelist schema selected for the build.

        Returns
        -------
        dict[str, Any]
            The JSON-serializable record; it must hold `namelist_schema`, which
            `attach()` reads back. `system_spec` names the system file the build
            used (its path, layer, digest and schema version), when the system was
            read from one.
        """
        codebase_copy = self.codebase.working_copy
        record: dict[str, Any] = {
            "namelist_schema": schema.__name__,
            "ucla_roms_ref": self.codebase.source.checkout_target,
            "ucla_roms_commit": (
                codebase_copy.checkout_hash if codebase_copy is not None else ""
            ),
        }
        if system_spec := self._system_spec_record():
            record["system_spec"] = system_spec
        return record

    def _system_spec_record(self) -> dict[str, str] | None:
        """Describe the system file the build used; `None` for a system defined in
        code, or when it cannot be determined (warned: a record never stops a build).
        """
        try:
            system_file = get_sysmgr().selection.context.system_file
        except Exception as e:
            self.log.warning(
                f"Could not determine the system file to record in the build record: {e}"
            )
            return None
        return system_file.record() if system_file is not None else None

    def _attach_namelist_schema(self, build_dir: Path) -> None:
        """Adopt the namelist schema recorded by `build()` for the executable in `build_dir`.

        A build by an earlier C-Star has no record, and a record that cannot be
        read is warned about; either way the schema is then selected from the
        ucla-roms pin, as before the record existed.

        Parameters
        ----------
        build_dir : Path
            The directory holding the compiled executable.

        Raises
        ------
        ValueError
            If the record names a schema this C-Star does not have.
        """
        self._namelist_schema = None
        path = build_dir / BUILD_RECORD_NAME
        if not path.exists():
            self.log.debug(
                f"No build record at {path}; selecting the namelist schema "
                "from the ucla-roms ref"
            )
            return
        try:
            name = json.loads(path.read_text())["namelist_schema"]
        except (OSError, ValueError, KeyError, TypeError) as e:
            self.log.warning(
                f"Could not read the namelist schema the ROMS executable was built "
                f"for from {path} ({e!r}); selecting it from the ucla-roms ref instead"
            )
            return
        schema = namelist_schema_named(name)
        if schema is None:
            raise ValueError(
                f"it was built for namelist schema {name!r} (recorded in {path}), "
                "which this C-Star does not have. If a newer C-Star built it, "
                "upgrade cstar-ocean; otherwise the executable must be rebuilt"
            )
        self._namelist_schema = schema

    def _validate_build_flags(self, build_dir: Path) -> None:
        """Ensure a previously compiled executable may be adopted by this simulation.

        Called by `attach()` before it adopts the executable in `build_dir`. The
        build switches are checked as before a build (`_validate_build_switches`),
        so a resumed run fails as loudly as a fresh build would on a mismatched
        configuration. Then the resume rule (`resume_refusal`) is applied to the
        executable and its build record: a record whose build key differs from
        this simulation's (`build_key`) in what was built, or an executable
        changed after it was built, is refused. A key that differs only in the
        machine's environment (modules, library prefixes, the MPI wrapper and
        the like, after a site or C-Star update) is accepted with a warning that
        names each difference: the run finishes with the executable it started
        with. A record without a build key, written by an earlier C-Star, or no
        readable record at all, is accepted as before; the schema check of
        `attach()` has already warned about a record it could not read.

        An override point: a subclass that records another key checks its own.

        Parameters
        ----------
        build_dir : Path
            The directory holding the compile-time code (and `cppdefs.opt`), the
            executable and its build record.

        Raises
        ------
        ValueError
            If a build switch disagrees (see `_validate_build_switches`), the
            record's key differs from this simulation's in what was built (naming
            each field that differs), or the executable changed after it was
            built.
        """
        self._validate_build_switches(build_dir)

        path = build_dir / BUILD_RECORD_NAME
        record = read_build_record(path)
        if record is None or BUILD_KEY_ENTRY not in record:
            self.log.debug(
                f"The build record {path} holds no build key (an earlier C-Star "
                "built the executable); resuming without comparing build keys"
            )
            return
        try:
            refusal, environment = resume_refusal(
                build_dir / self._executable_name, record, self.build_key()
            )
        except OSError as e:
            # e.g. an unreadable compile-time file: a problem attach() collects
            raise ValueError(
                f"its build key cannot be checked ({e}). Re-run the step with "
                f"{ARG_CLOBBER} to rebuild it"
            ) from e
        if refusal is not None:
            raise ValueError(
                f"{refusal}. Re-run the step with {ARG_CLOBBER} to rebuild it"
            )
        if environment:
            self.log.warning(
                f"The executable in {build_dir} was built in another environment: "
                + "; ".join(environment)
                + f". Resuming {self.name!r} keeps it rather than rebuilding, "
                "provided it still loads its libraries."
            )

    def _validate_build_switches(self, build_dir: Path) -> None:
        """Ensure what the build is told agrees with the simulation's build flags.

        For a release that reads `cppdefs.opt`, the staged file is checked
        against `use_pio` (`PARALLEL_IO`), `auto_tiling` (`MPI_MASKING`) and the
        presence of `cdr_forcing` (`CDR_FORCING`). For a release without it, the
        namelist is checked against the same flags and `marbl_codebase`, and a
        staged `cppdefs.opt` is refused.

        Called by `build()` before compiling, and by `attach()` through
        `_validate_build_flags`.

        Parameters
        ----------
        build_dir : Path
            The directory holding the compile-time code (and `cppdefs.opt`).

        Raises
        ------
        ValueError
            If a required define or namelist setting is missing or a feature
            is disabled, or a release without `cppdefs.opt` finds one.
        """
        if self._reads_cppdefs_opt():
            self._validate_cppdefs_flags(build_dir)
        else:
            self._validate_namelist_flags(build_dir)

    def _validate_cppdefs_flags(self, build_dir: Path) -> None:
        """Check the staged `cppdefs.opt` against the build flags
        (see `_validate_build_switches`).
        """
        cppdefs = build_dir / CPPDEFS_FILE_NAME

        self._validate_cppdef_flag(
            build_dir,
            define="PARALLEL_IO",
            enabled=self.use_pio,
            error_if_missing=(
                "use_pio is True but 'PARALLEL_IO' is not defined in "
                f"{cppdefs}. ROMS would run without ParallelIO and produce "
                "partitioned outputs that post_run will not join. Either add "
                "'#define PARALLEL_IO' to cppdefs.opt or set "
                "partitioning.use_pio to false."
            ),
            error_if_defined_but_disabled=(
                f"'PARALLEL_IO' is defined in {cppdefs} but use_pio is False, "
                "so the ParallelIO library has not been built. Either set "
                "partitioning.use_pio to true or remove '#define PARALLEL_IO' "
                "from cppdefs.opt."
            ),
        )
        self._validate_cppdef_flag(
            build_dir,
            define="MPI_MASKING",
            enabled=self.auto_tiling,
            error_if_missing=(
                f"auto_tiling is True but 'MPI_MASKING' is not defined in "
                f"{cppdefs}. Either add '#define MPI_MASKING' to cppdefs.opt or "
                "set partitioning.auto_tiling to false."
            ),
        )
        self._validate_cppdef_flag(
            build_dir,
            define="CDR_FORCING",
            enabled=self.cdr_forcing is not None,
            error_if_missing=(
                f"CDR forcing is given but 'CDR_FORCING' is not defined in "
                f"{cppdefs}, so ROMS would stage the CDR forcing file and never "
                "read it. Build with CDR forcing enabled (in a forge blueprint, "
                "set cdr.mode, e.g. upscaled; otherwise add '#define CDR_FORCING' "
                "to cppdefs.opt) or remove the CDR forcing."
            ),
        )

    def _validate_namelist_flags(self, build_dir: Path) -> None:
        """Check the namelist against the build flags, for a release without
        `cppdefs.opt` (see `_validate_build_switches`).

        The namelist is read with `namelist_overrides` applied: what ROMS will
        read. A MARBL or ParallelIO build is made by `make MARBL=... PIO=...`
        from `marbl_codebase` and `use_pio`; the namelist's `use_marbl` must
        agree with the first, `mpi_masking` with `auto_tiling` and a PIO build, and
        `cdr_source` with the CDR forcing. The namelist has no `parallel_io`:
        the build alone decides whether ROMS uses ParallelIO.
        """
        if (build_dir / CPPDEFS_FILE_NAME).exists():
            raise ValueError(
                f"ucla-roms {self.codebase.source.checkout_target!r} reads no "
                f"{CPPDEFS_FILE_NAME}, but the compile-time code stages one at "
                f"{build_dir / CPPDEFS_FILE_NAME}, and the build stops on it. "
                f"Convert it with $ROMS_ROOT/Tools-Roms/convert_cppdefs.py "
                f"{CPPDEFS_FILE_NAME} <namelist> and use the namelist it writes."
            )

        nml = cast("RomsNamelistV0_17_0", self._composed_namelist())
        if self.auto_tiling and not nml.param_settings.mpi_masking:
            raise ValueError(
                "auto_tiling is True but param_settings.mpi_masking is .false. in "
                "the namelist. Set param_settings.mpi_masking to .true. or "
                "partitioning.auto_tiling to false."
            )
        if nml.param_settings.mpi_masking and not self.use_pio:
            raise ValueError(
                "param_settings.mpi_masking needs a ParallelIO build: set "
                "partitioning.use_pio to true, or mpi_masking to .false."
            )
        if self.cdr_forcing is not None and not nml.cdr_frc_settings.cdr_source:
            raise ValueError(
                "CDR forcing is given but cdr_frc_settings.cdr_source is .false. in "
                "the namelist, so ROMS would stage the CDR forcing file and never "
                "read it. Set cdr_frc_settings.cdr_source to .true. (in a forge "
                "blueprint, set cdr.mode, e.g. upscaled) or remove the CDR forcing."
            )
        if nml.marbl_biogeochemistry_settings.use_marbl and self.marbl_codebase is None:
            raise ValueError(
                "marbl_biogeochemistry_settings.use_marbl is .true. in the namelist "
                "but the simulation has no MARBL codebase, which the MARBL=yes build "
                "needs (MARBL_ROOT). Add code.marbl to the blueprint or set "
                "marbl_biogeochemistry_settings.use_marbl to .false."
            )

    def _make_options(self) -> dict[str, str]:
        """The `make` build options a release without `cppdefs.opt` takes.

        Returns
        -------
        dict[str, str]
            ``MARBL`` and ``PIO``, each ``yes`` or ``no``, from `marbl_codebase`
            and `use_pio`; empty for a release that reads `cppdefs.opt`, whose
            Makedefs takes both from it (and could read a `MARBL` variable).
        """
        if self._reads_cppdefs_opt():
            return {}

        def option(on: bool) -> str:
            return MAKE_OPTION_YES if on else MAKE_OPTION_NO

        return {
            MAKE_VARIABLE_MARBL: option(self.marbl_codebase is not None),
            MAKE_VARIABLE_PIO: option(self.use_pio),
        }

    def _composed_namelist(self) -> RomsNamelistBase:
        """Read the runtime namelist and layer `namelist_overrides` onto it.

        What the model would read, but for the settings C-Star derives from the
        staged inputs: enough to answer for the build's constants and features.

        Raises
        ------
        ValueError
            If the namelist is not staged, or it or the overrides fail
            validation.
        """
        nml, schema, chosen_by = self._read_raw_namelist()
        return self._layer_namelist_overrides(nml, schema, chosen_by)

    # Fortran cppdef macro -> the lowercase key
    # `cstar.roms.precheck.check_output_streams_divide_rst` expects (its
    # `_STREAM_CHECKS` cppdef_guard names); `cdr_lite` is read only by
    # `_validate_carbonate_sensitivity_inputs`.
    _PRECHECK_CPPDEF_MACROS: ClassVar[dict[str, str]] = {
        "MARBL": "marbl",
        "MARBL_DIAGS": "marbl_diags",
        "CDR_FORCING": "cdr_forcing",
        "CDR_LITE": "cdr_lite",
        "UPSCALING": "upscaling",
        "DIAGNOSTICS": "diagnostics",
        "BIOLOGY_BEC2": "biology_bec2",
    }

    def _active_cppdefs_for_precheck(
        self, nml: RomsNamelistBase | None = None
    ) -> dict[str, bool]:
        """The build's switches as the cppdefs mapping
        `check_output_streams_divide_rst` expects (see `_build_switches`).

        Returns an EMPTY mapping -- every cppdef-gated stream then skipped,
        exactly as an un-compiled cppdef would be -- if `compile_time_code`
        (or its working copy) isn't staged yet, or `cppdefs.opt` is missing.
        `roms_runtime_settings` can be accessed before `build()` stages the
        compile-time code (and in tests); a real run still enforces the same
        rule at startup once the actual build's `cppdefs.opt` is in place.
        A release without `cppdefs.opt` always has its switches.
        """
        return self._build_switches(nml) or {}

    def _build_switches(
        self, nml: RomsNamelistBase | None = None
    ) -> dict[str, bool] | None:
        """The features the build compiles in, keyed as `_PRECHECK_CPPDEF_MACROS`.

        The one place the output rules, the carbonate-sensitivity check and
        `_cdr_lite_enabled` learn the build. A release that reads `cppdefs.opt`
        answers from the staged file (`_staged_cppdefs`). A release without it
        compiles every stream in and gates them by namelist settings, so the
        answer is a concrete map from the namelist: `marbl` and `marbl_diags` are
        `use_marbl`, `biology_bec2` is off, `cdr_forcing`, `upscaling` and
        `diagnostics` are on, and `cdr_lite` is whether it has any CDR_LITE tracer.

        Parameters
        ----------
        nml : RomsNamelistBase, optional
            The namelist the run reads, with `namelist_overrides` applied; read
            from the runtime code when not given (a release without `cppdefs.opt`).

        Returns
        -------
        dict[str, bool] or None
            `None` only for a release that reads `cppdefs.opt` when it is not
            staged: the build is unknown.
        """
        if self._reads_cppdefs_opt(nml):
            return self._staged_cppdefs()
        if nml is None:
            nml = self._composed_namelist()
        nml = cast("RomsNamelistV0_17_0", nml)
        use_marbl = nml.marbl_biogeochemistry_settings.use_marbl
        n_cdr_lite = nml.param_settings.nt_cdr_oae + nml.param_settings.nt_cdr_dor
        return {
            "marbl": use_marbl,
            "marbl_diags": use_marbl,
            "biology_bec2": False,
            **dict.fromkeys(ALWAYS_BUILT_CPPDEFS, True),
            "cdr_lite": n_cdr_lite > 0,
        }

    def _staged_cppdefs(self) -> dict[str, bool] | None:
        """Parse the staged `cppdefs.opt` (defensively) into a mapping of the
        `_PRECHECK_CPPDEF_MACROS` keys to whether each is `#define`d, mirroring
        `_validate_cppdef_flag`'s per-line `#define` detection.

        Returns `None` if `compile_time_code` (or its working copy) isn't staged
        yet, or `cppdefs.opt` is missing: the build is unknown, which a rule that
        must not miss a stream (`check_output_written_in_window`) tells apart from
        a build without the cppdef. Never raises out of this method.
        """
        try:
            build_dir = self.compile_time_code.working_copy.common_parent  # type: ignore[union-attr]
            cppdefs_text = (build_dir / CPPDEFS_FILE_NAME).read_text()
        except (AttributeError, FileNotFoundError, OSError):
            return None

        return {
            key: any(
                re.search(rf"^[^!]*#\s*define\s+{macro}\b", line)
                for line in cppdefs_text.splitlines()
            )
            for macro, key in self._PRECHECK_CPPDEF_MACROS.items()
        }

    def _validate_cppdef_flag(
        self,
        build_dir: Path,
        *,
        define: str,
        enabled: bool,
        error_if_missing: str,
        error_if_defined_but_disabled: str | None = None,
    ) -> None:
        """Ensure a boolean simulation flag agrees with a compile-time `#define`.

        The ROMS Makedefs.inc enables features (e.g. ParallelIO, MPI-based
        tiling) by detecting a `#define <FLAG>` in `cppdefs.opt` (this method
        uses the same per-line detection), so a mismatch between a
        C-Star-level flag and the compile-time define would either compile
        against a feature ROMS was not told to use, or use a feature that was
        never built.

        Parameters
        ----------
        build_dir : Path
            Location of the staged compile-time code, containing `cppdefs.opt`.
        define : str
            The CPP macro name to look for (e.g. `"PARALLEL_IO"`).
        enabled : bool
            The simulation-level flag `define` is expected to agree with.
        error_if_missing : str
            Error message to raise if `enabled` is True but `define` is not
            defined in `cppdefs.opt`.
        error_if_defined_but_disabled : str, optional
            Error message to raise if `define` is defined in `cppdefs.opt` but
            `enabled` is False. If not provided, this direction is not checked
            (some flags are one-directional: the define may be harmless on its
            own).

        Raises
        ------
        ValueError
            If `enabled` and the presence of `#define {define}` disagree, per
            `error_if_missing`/`error_if_defined_but_disabled` above.
        """
        cppdefs = build_dir / CPPDEFS_FILE_NAME
        try:
            cppdefs_text = cppdefs.read_text()
        except FileNotFoundError:
            return

        define_present = any(
            re.search(rf"^[^!]*#\s*define\s+{define}\b", line)
            for line in cppdefs_text.splitlines()
        )

        if enabled and not define_present:
            raise ValueError(error_if_missing)
        if define_present and not enabled and error_if_defined_but_disabled is not None:
            raise ValueError(error_if_defined_but_disabled)

    def _ensure_makefile(self, build_dir: Path):
        """Keep a Makefile the compile-time code supplies; otherwise copy the
        pinned ROMS repo's, replacing any copy an earlier build left.

        The copy is made on every build: an earlier one may be from another
        release (a 0.16.0 Makefile never runs the `cppdefs.opt` check of 0.17.0
        and takes no `MARBL`/`PIO` option).

        Parameters
        ----------
        build_dir : Path
            Location where a Makefile should be present or copied to.
        """
        if self.codebase.working_copy is None:
            raise ValueError("Unable to copy makefile with null working copy")

        if self.compile_time_code is not None and any(
            f.basename == "Makefile" for f in self.compile_time_code.source
        ):
            return

        makefile_target = build_dir / "Makefile"
        makefile_repo = self.codebase.working_copy.path / "Work" / "Makefile"
        # unlink first: copyfile writes through a symlink left at the target
        makefile_target.unlink(missing_ok=True)
        shutil.copyfile(makefile_repo, makefile_target)

    def pre_run(self, overwrite_existing_files: bool = False) -> None:
        """Perform pre-processing steps needed to run the ROMS simulation.

        This method partitions any required input datasets according to
        the computational domain decomposition specified in the discretization
        settings. Each dataset is divided into smaller files so that they
        can be processed in parallel by ROMS during execution. With a joined
        `io_layout` the model reads whole files, so nothing is partitioned.

        Parameters
        ----------
        overwrite_existing_files (bool, default False)
            If True, any existing partitioned files will be overwritten

        Raises
        ------
        ValueError
            If any input dataset exists but has not been partitioned correctly.
        ValueError
            If a locally staged input dataset's model reference date does not
            match the namelist `reference_date`.
        ValueError
            If the build reads carbonate sensitivities from forcing files but
            they are missing or incomplete (see
            `_validate_carbonate_sensitivity_inputs`).
        ValueError
            If the namelist's river count does not match the river forcing file
            (see `_validate_river_count`).
        ValueError
            If a nesting file's variables are not named for its `nesting_info`
            key (see `_validate_nesting_prefixes`).

        Notes
        -----
        - Partitioning is based on `n_procs_x` and `n_procs_y` defined in the
          `discretization` attribute.
        - This method must be called before `run()` to ensure that ROMS can
          correctly access its input data.

        See Also
        --------
        run : Executes the compiled ROMS model.
        post_run : Performs post-processing steps after execution.
        """
        self._validate_reference_dates()
        self._validate_carbonate_sensitivity_inputs()
        self._validate_offline_inputs()
        self._validate_river_count()
        self._validate_forcing_coverage()
        self._validate_nesting_prefixes()

        if self.io_layout is IOLayout.JOINED:
            if self.use_pio:
                self._validate_pio_inputs()
                self.log.info(
                    "use_pio is True: skipping input-dataset partitioning "
                    "(ParallelIO reads joined files directly)"
                )
            else:
                self.log.info(
                    "Joined file layout: skipping input-dataset partitioning "
                    "(the model reads whole files)"
                )
            return

        n_procs_x, n_procs_y = (
            self.discretization.n_procs_x,
            self.discretization.n_procs_y,
        )
        if n_procs_x is None or n_procs_y is None:
            raise ValueError(
                "Cannot partition input datasets: discretization.n_procs_x and "
                "n_procs_y must both be set (e.g. auto_tiling is not yet "
                "supported outside of use_pio)."
            )

        datasets_to_partition = [
            d for d in self.input_datasets if d.exists_locally and d.partitionable
        ]
        for f in datasets_to_partition:
            f.partition(
                np_xi=n_procs_x,
                np_eta=n_procs_y,
                overwrite_existing_files=overwrite_existing_files,
            )

    def _validate_reference_dates(self) -> None:
        """Ensure locally staged input datasets share the namelist's model
        reference date.

        ucla-roms reads input time values raw and never adjusts them for a
        file's own reference date -- the namelist `reference_date` alone
        defines the calendar. A dataset generated against a different
        reference date silently shifts the calendar or mismatches forcing
        records at run time instead of failing loudly, so this is checked
        up front.

        Raises
        ------
        ValueError
            If any staged input dataset's model reference date does not align
            with the namelist reference date, listing every offending dataset.
        """
        file_reference_dates: list[tuple[ROMSInputDataset, RecordedReferenceDate]] = []
        for dataset in self.input_datasets:
            if not dataset.exists_locally:
                continue
            file_reference_date = dataset.read_model_reference_date()
            if file_reference_date is None:
                continue
            file_reference_dates.append((dataset, file_reference_date))

        if not file_reference_dates:
            return

        # Read the namelist's reference date directly (schema parse +
        # namelist_overrides only), not via `roms_runtime_settings`: that
        # property also derives per-dataset grid/initial-condition paths,
        # which for a partitioned `io_layout` require partitioning -- the
        # very step this check must run before.
        nml, schema, chosen_by = self._read_raw_namelist()
        nml = self._layer_namelist_overrides(nml, schema, chosen_by)
        year, month, day = nml.reference_date
        namelist_reference_date = datetime(year, month, day)

        problems: list[str] = []
        for dataset, file_reference_date in file_reference_dates:
            if not file_reference_date.aligns_with(namelist_reference_date):
                climatology_note = (
                    " (climatological file: only the day of year of the "
                    "reference date matters)"
                    if file_reference_date.cyclic
                    else ""
                )
                problems.append(
                    f"{dataset.__class__.__name__} {dataset.source.location}: model "
                    f"reference date {file_reference_date.date}, but the namelist "
                    f"reference_date is {namelist_reference_date}{climatology_note}"
                )

        if problems:
            msg = (
                "ROMS does not shift input times to match a file's own "
                "reference date, so the namelist reference_date must match "
                "every input dataset's model reference date. Mismatches "
                "found:\n- " + "\n- ".join(problems)
            )
            raise ValueError(msg)

    def _validate_pio_inputs(self) -> None:
        """Ensure all locally staged input datasets are readable by ROMS with
        ParallelIO.

        Incompatible files (non-classic netCDF formats, 64-bit or unsigned variable
        types, or datasets staged from partitioned sources) otherwise surface as
        opaque MPI aborts inside the PIO library at run time.

        Raises
        ------
        ValueError
            If any staged input dataset is incompatible, listing every offending
            file and the reason.
        """
        problems: list[str] = []
        for dataset in self.input_datasets:
            if not dataset.exists_locally:
                continue
            problems.extend(dataset.check_nc_pio_compatible())

        if problems:
            raise ValueError(
                "use_pio is True but the following input datasets cannot be "
                "read by ROMS with ParallelIO:\n- " + "\n- ".join(problems)
            )

    def _cdr_lite_enabled(self) -> bool:
        """Whether the build enables CDR-LiTE.

        An override point: a subclass whose build records its features other
        than in `cppdefs.opt` answers from there.

        Returns
        -------
        bool
            `True` when `CDR_LITE` is defined in the staged `cppdefs.opt`; for a
            release without it, when the namelist has any OAE or DOR tracer.
        """
        return self._active_cppdefs_for_precheck().get("cdr_lite", False)

    def _reads_carbonate_sensitivity_files(self, nml: "RomsNamelistBase") -> bool:
        """Whether ROMS reads the carbonate sensitivities from forcing files.

        Only the 0.9.0+ schema has `cdr_lite_settings`; a build old enough to
        lack it cannot compute the sensitivities online either.
        """
        settings = getattr(nml, "cdr_lite_settings", None)
        return self._cdr_lite_enabled() and not getattr(
            settings, "cdr_online_carbonate_sensitivity", False
        )

    @staticmethod
    def _reads_rivers(nml: "RomsNamelistBase") -> bool:
        """Whether ROMS reads rivers from the river forcing file."""
        settings = getattr(nml, "river_frc_settings", None)
        return bool(
            settings is not None
            and settings.river_source
            and not settings.river_analytical
        )

    def _validate_carbonate_sensitivity_inputs(self) -> None:
        """Ensure a CDR-LiTE build that reads its carbonate sensitivities from
        forcing files can find the variables ROMS reads.

        A ucla-roms >= 0.9 build with the `CDR_LITE` cppkey reads
        `ddic_dco2`/`ddic_dalk` and their time variables as ordinary forcing
        unless `cdr_lite_settings.cdr_online_carbonate_sensitivity` (effective
        value, after `namelist_overrides`) computes them online. ROMS looks the
        variables up by name in every file of `frcfiles`, so they may come from
        any staged forcing dataset (`carbonate_sensitivity`, but also
        `surface_forcing` or `forcing_corrections`): the union of variables
        over the first file of each of those datasets must cover
        `CARBONATE_SENSITIVITY_VARIABLES`. Otherwise ROMS aborts opaquely at
        run time. Does nothing when the build does not enable CDR_LITE (see
        `_cdr_lite_enabled`), or when the sensitivities are computed online.

        Raises
        ------
        ValueError
            If no staged forcing file provides one or more variables in
            `CARBONATE_SENSITIVITY_VARIABLES` (all missing variables and the
            files searched are listed).
        """
        if not self._cdr_lite_enabled():
            return

        nml, schema, chosen_by = self._read_raw_namelist()
        nml = self._layer_namelist_overrides(nml, schema, chosen_by)
        if not self._reads_carbonate_sensitivity_files(nml):
            return

        missing = list(CARBONATE_SENSITIVITY_VARIABLES)
        searched: list[Path] = []
        for dataset in self._forcing_datasets:
            # Header read of each dataset's first file only: all files of one
            # dataset come from one writer.
            files = dataset._working_copy_files() if dataset.exists_locally else []
            if not files:
                continue
            still_missing = missing_carbonate_sensitivity_variables(files[0])
            missing = [name for name in missing if name in still_missing]
            searched.append(files[0])
            if not missing:
                return

        message = (
            "The ROMS build defines CDR_LITE and "
            "cdr_lite_settings.cdr_online_carbonate_sensitivity is off, so ROMS "
            "reads the carbonate sensitivities from forcing files, but no "
            f"forcing file provides {', '.join(missing)} "
            f"(searched: {', '.join(p.name for p in searched) or 'no staged files'})."
        )
        if not self.carbonate_sensitivity:
            message += (
                " Add forcing.carbonate_sensitivity to the blueprint or use the "
                "carbonate-sensitivity-from workplan directive."
            )
        raise ValueError(f"{message} {CARBONATE_SENSITIVITY_REMEDY}")

    def _offline_header_paths(
        self, datasets: "Sequence[ROMSInputDataset]"
    ) -> list[Path]:
        """One file per dataset whose header can be read: the staged copy (its
        first piece), else a local source file. Empty if any dataset has neither,
        since then the files cannot be judged together.
        """
        paths: list[Path] = []
        for inp in datasets:
            if inp.exists_locally and (staged := inp._working_copy_files()):
                paths.append(staged[0])
                continue
            first = self._source_pieces(inp)[0]
            if (
                first.classification is not SourceClassification.LOCAL_BINARY_FILE
                or not Path(first.location).is_file()
            ):
                return []
            paths.append(Path(first.location))
        return paths

    def _validate_offline_inputs(self) -> None:
        """Refuse an offline run whose saved physics or flux correction does not
        fit its namelist.

        Reads the namelist (with `namelist_overrides`), the headers of the
        offline files, never their data, and, with ``offline_bulk_frc``, the
        namelist of the online run that made the physics. Refuses

        - an offline namelist (`is_offline`) without `offline_physics`, and
          `offline_physics` with a namelist that is not offline;
        - ``offline_flux_cor = .true.`` without `offline_flux_correction`, and a
          correction file (or more than one) with a namelist that does not read
          it (`_validate_offline_physics_files`,
          `_validate_offline_flux_correction_file` check the files themselves).

        The file checks read each dataset's staged copy, else its local source;
        they are skipped if a dataset has neither.

        Raises
        ------
        ValueError
            If any of the above holds; the message says what to change.
        """
        if (
            not self.offline_physics
            and not self.offline_flux_correction
            and "offline_settings"
            not in self._namelist_schema_and_source()[0].model_fields
        ):
            return  # a release without the group can never be offline
        nml, schema, chosen_by = self._read_raw_namelist()
        nml = self._layer_namelist_overrides(nml, schema, chosen_by)
        offline = is_offline(nml)
        if offline != bool(self.offline_physics):
            if offline:
                raise ValueError(
                    "The namelist sets offline_settings.offline = .true., but the "
                    "blueprint lists no forcing.offline_physics: an offline run "
                    "needs forcing.offline_physics, or the offline-physics-from "
                    "directive, to read the saved physics of an earlier run."
                )
            reason = (
                "this namelist has no offline_settings group (a release of "
                "ucla-roms without the offline branch)"
                if offline_settings_of(nml) is None
                else "the namelist does not set offline_settings.offline = .true."
            )
            raise ValueError(
                f"The blueprint lists forcing.offline_physics, but {reason}, so "
                "ROMS would not read it. Set offline_settings.offline = true in "
                "namelist_overrides, or remove forcing.offline_physics (or the "
                "offline-physics-from directive)."
            )
        group = offline_settings_of(nml)
        flux_cor = group is not None and offline and group.offline_flux_cor
        if flux_cor != bool(self.offline_flux_correction):
            if flux_cor:
                raise ValueError(
                    "The namelist sets offline_settings.offline_flux_cor = .true., "
                    "but the blueprint lists no forcing.offline_flux_correction: "
                    "ROMS needs exactly one file in frcfiles holding du_cor0. List "
                    "the correction file made for this run in "
                    "forcing.offline_flux_correction, or set "
                    "offline_settings.offline_flux_cor = false in namelist_overrides."
                )
            reason = (
                "the namelist is not an offline run (offline_settings.offline is "
                "not .true.)"
                if not offline
                else "the namelist does not set offline_settings.offline_flux_cor "
                "= .true."
            )
            raise ValueError(
                f"The blueprint lists forcing.offline_flux_correction, but {reason}, "
                "so ROMS would not read it. Set offline_settings.offline_flux_cor = "
                "true in namelist_overrides, or remove "
                "forcing.offline_flux_correction."
            )
        if len(self.offline_flux_correction) > 1:
            raise ValueError(
                f"The run lists {len(self.offline_flux_correction)} flux-correction "
                "files, but ROMS reads exactly one file holding du_cor0: list the "
                "one correction file made for this run."
            )
        if group is None or not offline:
            return

        self._validate_offline_physics_files(nml, group)
        if flux_cor:
            self._validate_offline_flux_correction_file(nml, group)

    def _validate_offline_physics_files(
        self, nml: RomsNamelistBase, group: "OfflineSettings"
    ) -> None:
        """Refuse saved physics files that do not fit the offline namelist `nml`.

        Refuses

        - a physics file without the namelist's `offline_time_name`, or whose
          units ROMS stops on (`days_per_unit`);
        - physics files that together lack a variable ROMS reads
          (`offline_physics_variables`);
        - physics files whose recorded ``settings`` advect tracers differently
          from this namelist (`OFFLINE_ADVECTION_KEYS`): the offline tracers must
          be advected as the online run advected them. Without the attribute, or
          a key in it, one warning says the settings were not compared;
        - with ``offline_bulk_frc``, physics made by an online run whose
          namelist (the ``cstar_generated_roms.nml`` C-Star wrote beside the
          file's output directory) has other `OFFLINE_BULK_HEIGHT_KEYS` than this
          namelist: the offline run recomputes rain and evaporation with them.
          Without such a namelist, or a key in it, one warning says the heights
          were not compared.

        Raises
        ------
        ValueError
            If any of the above holds; the message says what to change.
        """
        files = self._offline_header_paths(self.offline_physics)
        if not files:
            return
        time_name = group.offline_time_name
        problems: list[str] = []
        held: set[str] = set()
        try:
            # every file's header: ROMS reads each one's time variable and units
            headers = [read_netcdf_header(path) for path in files]
        except (OSError, ValueError) as err:
            self.log.warning(
                f"Could not read the header of {', '.join(p.name for p in files)}: "
                f"{err}. The variables, units and advection settings of the offline "
                "physics were not checked."
            )
            return
        for path, header in zip(files, headers, strict=True):
            held |= header.variables.keys()
            if time_name not in header.variables:
                problems.append(
                    f"{path.name} has no time variable {time_name!r}, which ROMS "
                    "reads the saved physics on (set offline_settings.offline_time_name "
                    "in namelist_overrides to the file's time variable; a "
                    "flux-correction file, on cor_time, belongs in "
                    "forcing.offline_flux_correction)"
                )
                continue
            units = header.variables[time_name].get("units")
            if days_per_unit(units) is None:
                found = "no units attribute" if units is None else f"units {units!r}"
                problems.append(
                    f"{path.name}: {time_name!r} has {found}, and ROMS stops unless "
                    "they begin 'second', 'hour' or 'day' (lower case)"
                )
            if group.offline_read_swflx and OFFLINE_SWFLX_VARIABLE in header.variables:
                swflx_units = header.variables[OFFLINE_SWFLX_VARIABLE].get("units")
                if swflx_units is None or str(swflx_units).strip() not in (
                    OFFLINE_SWFLX_UNITS
                ):
                    found = (
                        "no units attribute"
                        if swflx_units is None
                        else f"units {swflx_units!r}"
                    )
                    problems.append(
                        f"{path.name}: {OFFLINE_SWFLX_VARIABLE!r} has {found}, and "
                        "ROMS stops unless they are exactly "
                        f"{' or '.join(map(repr, OFFLINE_SWFLX_UNITS))} (blanks "
                        "either side are trimmed)"
                    )
        if problems:
            raise ValueError(
                "The offline physics cannot be read by ROMS: "
                + "; ".join(problems)
                + ". Fix the file's time variable, or use the output of an online run."
            )

        missing = [
            name
            for name in offline_physics_variables(
                group, cdr_lite_tracers=self._cdr_lite_enabled()
            )
            if name not in held
        ]
        if missing:
            raise ValueError(
                f"The offline physics files ({', '.join(p.name for p in files)}) "
                f"hold no {', '.join(missing)}, which ROMS reads by name from "
                "frcfiles. Use the history or average output of an online run "
                "that writes them, or set offline_settings.offline_ubar_from_u, "
                "offline_bulk_frc, offline_read_ts or offline_read_swflx to match the files."
            )

        if group.offline_bulk_frc:
            self._validate_offline_bulk_heights(nml)

        settings = headers[0].attributes.get(ONLINE_SETTINGS_ATTRIBUTE)
        not_compared = (
            "Could not compare the advection settings of the offline physics "
            "with the namelist's: "
        )
        if settings is None:
            self.log.warning(
                f"{not_compared}{files[0].name} has no "
                f"{ONLINE_SETTINGS_ATTRIBUTE!r} attribute."
            )
            return
        differing, unknown = online_advection_differences(str(settings), nml)
        if differing:
            raise ValueError(
                f"The offline physics of {files[0].name} was written by a run that "
                f"advected its tracers differently: {'; '.join(differing)}. The "
                "offline tracers must be advected as the online run advected them: "
                "set these keys in namelist_overrides to the online run's values, "
                "or use physics from a run with the settings you want."
            )
        if unknown:
            self.log.warning(
                f"{not_compared}the {ONLINE_SETTINGS_ATTRIBUTE!r} attribute of "
                f"{files[0].name} does not hold {', '.join(unknown)}."
            )

    def _validate_offline_bulk_heights(self, nml: RomsNamelistBase) -> None:
        """Refuse saved physics made with other bulk heights than this run uses.

        With ``offline_bulk_frc`` ROMS recomputes rain and evaporation with
        `OFFLINE_BULK_HEIGHT_KEYS`; ROMS does not record them in its output, so the
        only record is the online run's namelist. It is found where C-Star puts it:
        each dataset's first source file must lie in the output directory of a run
        directory (`RomsFileSystemManager`) holding `GENERATED_NAMELIST_NAME`. Each
        distinct namelist is compared once.

        Raises
        ------
        ValueError
            If a namelist's heights differ from `nml`'s.
        """
        found: dict[Path, None] = {}
        unplaced: list[str] = []
        not_local: list[str] = []
        for inp in self.offline_physics:
            first = self._source_pieces(inp)[0]
            if (
                first.classification is not SourceClassification.LOCAL_BINARY_FILE
                or not Path(first.location).is_file()
            ):
                not_local.append(first.location)
                continue
            given = Path(os.path.abspath(first.location))
            # resolved first: the run that wrote the file (a symlinked output
            # directory, or a directory of symlinks to a run's files); as given
            # only if that finds no namelist (a symlinked file in a run's own
            # output directory)
            for file in (given.resolve(), given):
                # the manager resolves its root only: not the output directory
                manager = RomsFileSystemManager(file.parent.parent)
                online = manager.run_dir / GENERATED_NAMELIST_NAME
                if file.parent.name == manager.output_dir.name and online.is_file():
                    found[online] = None
                    break
            else:
                unplaced.append(given.name)
        unknown: dict[str, None] = {}
        unreadable: list[Path] = []
        for online in found:
            differing, missing, bad = online_bulk_height_differences(str(online), nml)
            if differing:
                raise ValueError(
                    f"The offline physics was made by the run whose namelist is "
                    f"{online}, but its bulk heights differ from this run's: "
                    f"{'; '.join(differing)}. With offline_settings.offline_bulk_frc "
                    "this run recomputes rain and evaporation with these heights, "
                    "so its P - E would differ from the one the physics was made "
                    "with. Set them in namelist_overrides to the online run's "
                    "values."
                )
            if bad:
                unreadable.append(online)
            else:
                unknown.update(dict.fromkeys(missing))

        def some(names: list[str]) -> str:
            more = f" and {len(names) - 1} more" if len(names) > 1 else ""
            return f"{names[0]}{more}"

        reasons: list[str] = []
        if not_local:
            reasons.append(f"{some(not_local)} is not a local file C-Star can read")
        if unplaced:
            reasons.append(
                "no namelist C-Star wrote was found next to "
                f"{some(unplaced)} (expected {GENERATED_NAMELIST_NAME} in the "
                "work directory beside its output directory)"
            )
        if unreadable:
            reasons.append(f"could not read {some([str(p) for p in unreadable])}")
        if unknown:
            reasons.append(
                f"the online namelist does not hold a number for {', '.join(unknown)}"
            )
        if reasons:
            keys = ", ".join(f"surf_frc_settings.{k}" for k in OFFLINE_BULK_HEIGHT_KEYS)
            self.log.warning(
                f"Could not compare {keys} of the offline physics with the "
                f"namelist's: {'; '.join(reasons)}."
            )

    def _validate_offline_flux_correction_file(
        self, nml: RomsNamelistBase, group: "OfflineSettings"
    ) -> None:
        """Refuse a flux-correction file ROMS would stop on, or that does not fit
        this run (ucla-roms ``init_offline_flux_cor`` and ``set_offline_flux_cor``).

        Reads the header and the one-dimensional ``cor_time``. Refuses

        - a file without ``du_cor0`` to ``dv_cor2`` or ``cor_time``, or with
          ``cor_time`` units ROMS does not read (`days_per_unit`);
        - a global ``dt`` that is missing or differs from `time_stepping.dt` by
          more than `OFFLINE_FLUX_COR_DT_TOLERANCE`;
        - a ``swflx_source`` that is neither ``none`` nor ``saved:...``, ``none``
          with ``offline_read_swflx`` and ``saved:...`` without it (a missing one
          only logs a warning, as ROMS only prints a note);
        - ``cor_time`` records that do not cover the run, or do not lie a whole
          number of steps from its start (`_flux_correction_step_problems`);
        - a ``flux_from``, ``open_sides`` or ``river_file`` that differs from this
          run's (`_flux_settings_problems`; a file without them, made by an older
          tool, only logs a warning, as for ``swflx_source``).

        Parameters
        ----------
        nml : RomsNamelistBase
            The composed offline namelist.
        group : OfflineSettings
            Its offline settings.

        Raises
        ------
        ValueError
            If any of the above holds; the message says what to change.
        """
        files = self._offline_header_paths(self.offline_flux_correction)
        if not files:
            return
        path = files[0]
        try:
            header = read_netcdf_header(path)
        except (OSError, ValueError) as err:
            self.log.warning(
                f"Could not read the header of {path.name}: {err}. The offline flux "
                "correction was not checked."
            )
            return

        dt = nml.time_stepping.dt
        problems: list[str] = []
        missing = [
            name
            for name in (*OFFLINE_FLUX_COR_VARIABLES, OFFLINE_FLUX_COR_TIME_VARIABLE)
            if name not in header.variables
        ]
        if missing:
            problems.append(
                f"it holds no {', '.join(missing)}, which ROMS reads by name"
            )
        if OFFLINE_FLUX_COR_TIME_VARIABLE in header.variables:
            units = header.variables[OFFLINE_FLUX_COR_TIME_VARIABLE].get("units")
            if days_per_unit(units) is None:
                found = "no units attribute" if units is None else f"units {units!r}"
                problems.append(
                    f"{OFFLINE_FLUX_COR_TIME_VARIABLE} has {found}, and ROMS stops "
                    "unless they begin 'second', 'hour' or 'day' (lower case)"
                )
        made_for = header.attributes.get(OFFLINE_FLUX_COR_DT_ATTRIBUTE)
        if made_for is None:
            problems.append(
                f"it has no global attribute {OFFLINE_FLUX_COR_DT_ATTRIBUTE!r}, which "
                "ROMS compares with the run's time step and stops without"
            )
        elif isinstance(made_for, str | bytes):
            problems.append(
                f"its global attribute {OFFLINE_FLUX_COR_DT_ATTRIBUTE!r} is text "
                f"({made_for!r}), and ROMS cannot read it as a number (it stops "
                "without a time step): write it as a numeric attribute"
            )
        else:
            try:
                differs = abs(float(made_for) - dt) > OFFLINE_FLUX_COR_DT_TOLERANCE
            except (TypeError, ValueError):
                differs = True
            if differs:
                problems.append(
                    f"it was made for {OFFLINE_FLUX_COR_DT_ATTRIBUTE} = {made_for} s, "
                    f"but this run's time_stepping.dt is {dt} s, and ROMS stops on "
                    "a difference: make the correction again for this dt, or set dt "
                    "to the file's"
                )
        problems += self._swflx_source_problems(header, group)
        problems += self._flux_settings_problems(header, nml, group)
        if problems:
            raise ValueError(
                f"The offline flux correction {path.name} cannot be used by ROMS: "
                + "; ".join(problems)
                + ". Use the correction file made for this run by the "
                "flux-correction tool."
            )
        if step_problems := self._flux_correction_step_problems(path, nml):
            raise ValueError(
                f"The offline flux correction {path.name} does not fit this run: "
                + "; ".join(step_problems)
                + ". Make the correction again for this run's start, end and dt."
            )

    def _swflx_source_problems(
        self, header: "NetcdfHeader", group: "OfflineSettings"
    ) -> list[str]:
        """What ROMS would stop on in a correction file's ``swflx_source`` given
        ``offline_read_swflx``; a missing attribute only logs a warning, as ROMS
        only prints a note.
        """
        source = header.attributes.get(OFFLINE_SWFLX_SOURCE_ATTRIBUTE)
        if source is None:
            self.log.warning(
                f"The offline flux correction has no {OFFLINE_SWFLX_SOURCE_ATTRIBUTE!r} "
                "attribute, so ROMS cannot tell which rain minus evaporation it was "
                f"made for: check that it matches offline_read_swflx = "
                f"{str(group.offline_read_swflx).lower()}."
            )
            return []
        text = str(source)
        if text.rstrip(" ") == OFFLINE_SWFLX_SOURCE_NONE:
            if group.offline_read_swflx:
                return [
                    f"{OFFLINE_SWFLX_SOURCE_ATTRIBUTE} = {text!r} says it was made for "
                    "P - E = 0, and ROMS stops with offline_read_swflx = true: make "
                    "the correction with the saved swflx, or set "
                    "offline_read_swflx = false"
                ]
        elif text.startswith(OFFLINE_SWFLX_SOURCE_SAVED_PREFIX):
            if not group.offline_read_swflx:
                return [
                    f"{OFFLINE_SWFLX_SOURCE_ATTRIBUTE} = {text!r} says it was made "
                    "with the saved swflx, and ROMS stops with offline_read_swflx = "
                    "false: set offline_read_swflx = true (and offline_bulk_frc = "
                    "false), or make the correction for P - E = 0"
                ]
        else:
            return [
                f"{OFFLINE_SWFLX_SOURCE_ATTRIBUTE} = {text!r} is neither "
                f"{OFFLINE_SWFLX_SOURCE_NONE!r} nor starts "
                f"{OFFLINE_SWFLX_SOURCE_SAVED_PREFIX!r}, and ROMS stops on it"
            ]
        return []

    def _flux_settings_problems(
        self, header: "NetcdfHeader", nml: RomsNamelistBase, group: "OfflineSettings"
    ) -> list[str]:
        """Where a correction file's flux source, open sides or river differ from
        this run's.

        The tool records the settings it made the file for. The correction removes
        the mismatch between the saved flow and the flow the driver reads, so a
        file made for other settings is not the correction of this run, though
        ROMS reads it. The river is compared by file name: a file staged
        elsewhere is the same input. A file without an attribute (made by an
        older tool) only logs one warning naming them.

        Returns
        -------
        list[str]
            One message per setting that differs; empty when they agree, or cannot
            be judged.
        """
        boundary = nml.boundary_settings
        run_sides = "".join(
            side
            for side, is_open in zip(
                "WESN",
                (
                    boundary.obc_west,
                    boundary.obc_east,
                    boundary.obc_south,
                    boundary.obc_north,
                ),
                strict=True,
            )
            if is_open
        )
        settings = {
            OFFLINE_FLUX_COR_FLUX_FROM_ATTRIBUTE: (
                "u" if group.offline_ubar_from_u else "ubar",
                "offline_settings.offline_ubar_from_u = "
                f"{str(group.offline_ubar_from_u).lower()}",
            ),
            OFFLINE_FLUX_COR_OPEN_SIDES_ATTRIBUTE: (
                run_sides or "none",
                "the open sides of boundary_settings.obc_*",
            ),
        }
        hints = {
            OFFLINE_FLUX_COR_FLUX_FROM_ATTRIBUTE: f"--flux-from {settings[OFFLINE_FLUX_COR_FLUX_FROM_ATTRIBUTE][0]}",
            OFFLINE_FLUX_COR_OPEN_SIDES_ATTRIBUTE: f"--open {settings[OFFLINE_FLUX_COR_OPEN_SIDES_ATTRIBUTE][0]}",
        }
        problems: list[str] = []
        missing: list[str] = []
        for attribute, (expected, from_run) in settings.items():
            found = header.attributes.get(attribute)
            if found is None:
                missing.append(attribute)
            elif str(found).strip() != expected:
                problems.append(
                    f"it was made with {attribute} = {str(found).strip()!r}, but this "
                    f"run has {expected!r} ({from_run}): make the correction again "
                    "for this run's settings (a flux_correction step does; by hand, "
                    f"pass the tool `--namelist <the run's namelist>` or "
                    f"`{hints[attribute]}`)"
                )
        river = self._flux_river_problem(header, nml)
        if river is None:
            missing.append(OFFLINE_FLUX_COR_RIVER_ATTRIBUTE)
        elif river:
            problems.append(river)
        if missing:
            self.log.warning(
                f"The offline flux correction has no {', '.join(missing)} "
                "attribute, so C-Star cannot tell which settings it was made for."
            )
        return problems

    def _flux_river_problem(
        self, header: "NetcdfHeader", nml: RomsNamelistBase
    ) -> str | None:
        """How a correction file's ``river_file`` differs from the run's river.

        Returns
        -------
        str | None
            A message when they differ, an empty string when they agree or the
            run's river file cannot be named, none when the file has no attribute.
        """
        found = header.attributes.get(OFFLINE_FLUX_COR_RIVER_ATTRIBUTE)
        if found is None:
            return None
        made_with = str(found).strip()
        reads = nml.river_frc_settings.river_source
        if not reads:
            names: set[str] = set()
        elif self.river_forcing is None or not (
            paths := self._offline_header_paths([self.river_forcing])
        ):
            return ""
        else:
            names = {path.name for path in paths}
        made_name = None if made_with == "none" else Path(made_with).name
        if made_name in names or (made_name is None and not names):
            return ""
        run_has = (
            f"the river file {sorted(names)[0]!r}"
            if names
            else "no river (river_frc_settings.river_source is false)"
        )
        made_has = "no river" if made_name is None else f"the river file {made_name!r}"
        # --namelist does not name the river file, so the hint is always --river
        river_option = (
            f"`--river <path to {sorted(names)[0]}>`" if names else "`--river none`"
        )
        return (
            f"it was made with {made_has} ({OFFLINE_FLUX_COR_RIVER_ATTRIBUTE}), but "
            f"this run has {run_has}: make the correction again for this run's "
            f"settings (a flux_correction step does; by hand, pass the tool "
            f"{river_option})"
        )

    def _flux_correction_step_problems(
        self, path: Path, nml: RomsNamelistBase
    ) -> list[str]:
        """What ROMS would stop on in the ``cor_time`` records of the run's window.

        The records are placed like ROMS places them: raw values by their units
        (`TimeAxis.in_days`) on the namelist ``reference_date``, never on a
        reference date the file records (the tool that writes correction files
        records none). Returns a message for

        - no record at or before ROMS's start (it stops at start-up), and none at
          or after the run's end (it stops at the last steps; a closing record
          exactly at the end suffices);
        - a record the steps meet, from the last at or before the start through the
          first at or after the end, that is not a whole number of steps (to
          `OFFLINE_FLUX_COR_STEP_TOLERANCE`) from the start of the run, so off the
          step grid: ROMS stops at the first step that reads it. Only the first
          such record is named, with the count of the others.

        Returns
        -------
        list[str]
            The messages; empty when the run is fine, or cannot be judged: no start,
            end or positive ``dt``, or a time axis that cannot be read or whose units
            ROMS does not read (the header check reports those).
        """
        start = self._roms_start() or self.start_date
        dt = nml.time_stepping.dt
        if start is None or self.start_date is None or self.end_date is None or dt <= 0:
            return []
        self._derive_ntimes(nml)
        ntimes = nml.time_stepping.ntimes
        try:
            axis = read_time_axis(path, OFFLINE_FLUX_COR_TIME_VARIABLE)
            if axis is None:
                return []
            days = axis.in_days().values
            year, month, day = nml.reference_date
            epoch = datetime(year, month, day)
            offsets = sorted(
                (epoch + timedelta(days=v) - start).total_seconds() / dt for v in days
            )
        except (OSError, ValueError, OverflowError):
            return []
        if not offsets:
            return []
        tol = OFFLINE_FLUX_COR_STEP_TOLERANCE
        end = start + timedelta(seconds=ntimes * dt)
        problems: list[str] = []
        before = [o for o in offsets if o <= tol]
        after = [o for o in offsets if o >= ntimes - tol]
        if not before:
            problems.append(
                f"it has no record at or before the start of the run "
                f"({start:%Y-%m-%d %H:%M:%S}; the first is "
                f"{start + timedelta(seconds=offsets[0] * dt):%Y-%m-%d %H:%M:%S}), "
                "and ROMS stops at start-up"
            )
        if not after:
            problems.append(
                f"it has no record at or after the end of the run "
                f"({end:%Y-%m-%d %H:%M:%S}; the last is "
                f"{start + timedelta(seconds=offsets[-1] * dt):%Y-%m-%d %H:%M:%S}), "
                "and ROMS stops at its last steps"
            )
        lower = before[-1] if before else offsets[0]
        upper = after[0] if after else offsets[-1]
        off_grid = [
            o for o in offsets if lower <= o <= upper and abs(o - round(o)) > tol
        ]
        if off_grid:
            first = off_grid[0]
            others = (
                f" (and {len(off_grid) - 1} more off the step grid)"
                if len(off_grid) > 1
                else ""
            )
            problems.append(
                f"the record at {start + timedelta(seconds=first * dt):%Y-%m-%d %H:%M:%S} "
                f"lies {first:.6f} steps from the start of the run{others}, and ROMS "
                "stops at the first step that reads it "
                "('the correction file does not match this run's start time or dt')"
            )
        return problems

    def _validate_river_count(self) -> None:
        """Ensure `river_frc_settings.nriv` (effective value, after
        `namelist_overrides`) matches the `nriver` dimension of the staged river
        forcing file.

        ROMS reads `nriv` rivers from the file: more than the file holds stops
        the run with "NetCDF: Start+count exceeds dimension bound", fewer
        silently leaves rivers out. Does nothing when there is no staged river
        forcing, or when rivers are off or analytical.

        Raises
        ------
        ValueError
            If the file's `nriver` dimension is missing or differs from `nriv`.
        """
        if self.river_forcing is None or not self.river_forcing.exists_locally:
            return
        files = self.river_forcing._working_copy_files()
        if not files:
            return

        nml, schema, chosen_by = self._read_raw_namelist()
        nml = self._layer_namelist_overrides(nml, schema, chosen_by)
        if not self._reads_rivers(nml):
            return
        settings = nml.river_frc_settings

        # Header read of the first file only: all files of one dataset come
        # from one writer.
        in_file = netcdf_dimension_size(files[0], "nriver")
        if in_file == settings.nriv:
            return
        if in_file is None:
            found = (
                f"{files[0].name} has no nriver dimension, so ROMS cannot read "
                "rivers from it"
            )
        else:
            found = (
                f"{files[0].name} holds {in_file} rivers but "
                f"river_frc_settings.nriv is {settings.nriv}"
            )
        raise ValueError(
            f"The river forcing file does not match the namelist: {found}. "
            "If the namelist asks for more rivers than the file holds, ROMS stops "
            'with "NetCDF: Start+count exceeds dimension bound"; if it asks for '
            "fewer, ROMS silently leaves the rest out. Set "
            "river_frc_settings.nriv to the file's river count (for example "
            "through the blueprint's namelist_overrides), or regenerate the "
            "namelist and the river file together with Forge."
        )

    def _validate_nesting_prefixes(self) -> None:
        """Ensure the variables of each staged nesting file are named
        `<name>_...`, where `<name>` is its `nesting_info` key.

        Only a partitioned run's `extract_data_join` names each child's boundary
        file after that prefix, and `post_run` looks for `<name>_bry` files;
        ParallelIO and roms-marbl-gpu name them from `extract_root_name`, so
        they skip the check.

        Raises
        ------
        ValueError
            If a nesting file's variables have another prefix.
        """
        if self.io_layout is not IOLayout.PARTITIONED:
            return
        for name, dataset in self.nesting_info.items():
            if not dataset.exists_locally or not (
                files := dataset._working_copy_files()
            ):
                continue
            prefixes = {v.split("_", 1)[0] for v in netcdf_variable_names(files[0])}
            if prefixes != {name}:
                raise ValueError(
                    f"The nesting file {files[0].name} is keyed {name!r} in "
                    "nesting_info, but its variables are named "
                    f"{', '.join(sorted(prefixes))}_...: in a partitioned run, ROMS "
                    "names the child's boundary files after that prefix. Key the "
                    "file by its prefix, or remake it with roms-tools' "
                    f"make_nesting_info(prefix={name!r})."
                )

    def _validate_forcing_coverage(self) -> None:
        """Refuse a run whose staged forcing does not cover its window.

        ROMS asks for forcing at model times spanning exactly `[R, R + ntimes*dt]`,
        where R is its clock (`_roms_start`). A variable needs a record at or
        before R, else startup fails ("First available forcing record is past
        current time"), and one at or after `R + ntimes*dt`, else ROMS fails at
        its last step, after the whole run ("Ran out of time records"). Reads
        only what `_dataset_file_times` already memoized.

        Raises
        ------
        ValueError
            If any forcing variable's files miss the window; every one is listed.
        """
        if self.start_date is None or self.end_date is None:
            return
        staged = [inp for inp in self._forcing_datasets if inp.exists_locally]
        if not staged:
            return

        # offline inputs are placed on a time name the namelist file may set
        if not any(self._time_name(inp) is not None for inp in staged) and not any(
            (t := self._dataset_file_times(inp)) is not None
            and t.placeable
            and not t.cyclic
            for inp in staged
        ):
            return  # nothing placeable to check, so no namelist needed either

        nml, schema, chosen_by = self._read_raw_namelist()
        nml = self._layer_namelist_overrides(nml, schema, chosen_by)
        dt = nml.time_stepping.dt
        if dt <= 0:
            return  # `roms_runtime_settings` reports it
        self._derive_ntimes(nml)
        start = self._roms_start() or self.start_date
        end = start + timedelta(seconds=nml.time_stepping.ntimes * dt)

        entries = [
            inp
            for inp in staged
            if inp is not self.river_forcing or self._reads_rivers(nml)
        ]
        ignore = (
            ()
            if self._reads_carbonate_sensitivity_files(nml)
            else CARBONATE_SENSITIVITY_VARIABLES
        )
        spans = uncovered_variables(
            [self._dataset_file_times(i, nml) for i in entries],
            [i.label for i in entries],
            start,
            end,
            ignore=ignore,
            record_after_end={ROMSOfflinePhysics.label},
        )
        if not spans:
            return

        def names(indices: tuple[int, ...]) -> str:
            base = [Path(entries[i].source.location).name for i in indices]
            if len(base) <= 3:
                return ", ".join(base)
            return f"{base[0]} ... {base[-1]} ({len(base)} files)"

        bullets = []
        for span in spans:
            labels = ", ".join(dict.fromkeys(entries[i].label for i in span.files))
            shown = ", ".join(span.variables[:4])
            if len(span.variables) > 4:
                shown += f" and {len(span.variables) - 4} more"
            late = (
                "starts after the run starts (ROMS stops at its first step: "
                "'First available forcing record is past current time')"
            )
            early = (
                "has no record after the run ends (the last step reads the "
                "record after it)"
                if span.needs_record_after_end
                else "ends before the run ends (ROMS stops at its last step, "
                "after the whole run: 'Ran out of time records')"
            )
            why = [
                t for t, on in ((late, span.late_start), (early, span.early_end)) if on
            ]
            if not why:
                why = [
                    "starts after the run starts or ends before it ends, depending "
                    "on which time variable ROMS reads it against"
                ]
            bullets.append(
                f"- {labels} {names(span.files)}, variables {shown}, hold records "
                f"from {span.first:%Y-%m-%d %H:%M} to {span.last:%Y-%m-%d %H:%M}: "
                + " and ".join(why)
            )
        raise ValueError(
            f"This run reads forcing from {start:%Y-%m-%d %H:%M} to "
            f"{end:%Y-%m-%d %H:%M}, but\n"
            + "\n".join(bullets)
            + "\nExtend the forcing to cover the run, shorten the run "
            "(runtime_params), or remove the file from the blueprint if this "
            "build does not read it."
        )

    def prepare_launch(self, job_name: str | None = None) -> LaunchPlan:
        """Prepare everything needed to launch ROMS, without launching it.

        Creates the run, logs and output directories, writes the ROMS namelist
        (which validates the runtime settings), rotates a previous attempt's
        ROMS stdout, and links the executable into the run directory.
        Idempotent apart from rotating a previous attempt's namelist and log
        files to `.1`, `.2`, ...

        Parameters
        ----------
        job_name : str, optional
            The name of the job, which also sets the output file name
            (`<job_name>.out`). Defaults to the simulation name.

        Returns
        -------
        LaunchPlan
            The command to launch ROMS and the paths it uses.

        Raises
        ------
        ValueError
            - If the ROMS executable path is not set (`self.exe_path` is None).
            - If `n_procs_tot` is not set.
        FileNotFoundError
            If the local copy of `runtime_code` does not exist.
        """
        if self.exe_path is None:
            raise ValueError(
                "C-STAR: ROMSSimulation.exe_path is None; unable to find ROMS executable."
                "\nRun Simulation.build() first. "
                "\n If you have already run Simulation.build(), either run it again or "
                " add the executable path manually using Simulation.exe_path='YOUR/PATH'."
            )

        if self.discretization.n_procs_tot is None:
            raise ValueError(
                "Unable to calculate node distribution for this Simulation. "
                "Simulation.n_procs_tot is not set"
            )

        if not self.runtime_code.working_copy:
            raise FileNotFoundError(
                "Local copy of ROMSSimulation.runtime_code does not exist. "
                "Call ROMSSimulation.setup() or ROMSSimulation.runtime_code.get() "
                "and try again"
            )

        self.fs_manager.run_dir.mkdir(parents=True, exist_ok=True)
        self.fs_manager.logs_dir.mkdir(parents=True, exist_ok=True)
        self.fs_manager.output_dir.mkdir(parents=True, exist_ok=True)
        if self.io_layout is IOLayout.PARTITIONED:
            self.fs_manager.temp_output_dir.mkdir(parents=True, exist_ok=True)

        # we run ROMS from the run directory
        run_path = self.fs_manager.run_dir
        runtime_settings_fname = GENERATED_NAMELIST_NAME

        # save modified namelist in the work directory, keeping a previous
        # attempt's namelist around as `.1`, `.2`, ... rather than overwriting it
        runtime_settings_file = run_path / runtime_settings_fname
        rotate_file(runtime_settings_file)
        self.roms_runtime_settings.write(runtime_settings_file)

        safe_name = slugify(job_name or self.name)
        output_file = self.fs_manager.logs_dir / f"{safe_name}.out"

        # rotate out a previous attempt's ROMS stdout, same as the namelist
        # above, so it survives as `.1`, `.2`, ...
        rotate_file(output_file)

        # symlink roms exe into run dir to simplify running by hand for troubleshooting.
        roms_symlink_path = run_path / self.exe_path.name
        roms_symlink_path.unlink(missing_ok=True)
        symlink_relative(
            roms_symlink_path, self.exe_path, within=self.fs_manager.root_dir
        )

        return LaunchPlan(
            command=self._launch_command(runtime_settings_fname),
            run_path=run_path,
            output_file=output_file,
            runtime_settings_file=runtime_settings_file,
        )

    def _launch_command(self, namelist_name: str) -> str:
        """Build the shell command that launches the model.

        Called by `prepare_launch` after it has checked that the executable
        and the rank count are known. An override point: a subclass launches
        its own executable in its own way.

        Parameters
        ----------
        namelist_name : str
            The name of the generated namelist, in the run directory the
            command runs from.

        Returns
        -------
        str
            The launch command.
        """
        return " ".join(
            [
                get_sysmgr().environment.mpi_exec_prefix,
                "-n",
                f"{self.discretization.n_procs_tot}",
                f"./{self._executable_name}",
                namelist_name,
            ],
        )

    @staticmethod
    def check_launch_location() -> None:
        """Refuse a launch outside a scheduler job on a system that has a scheduler.

        ROMS always runs as a local process of the calling process. On a system
        with a scheduler, outside any scheduler job (a login node, say), that
        would run the model where it does not belong. On a cluster C-Star does
        not recognise, whose generic context has no scheduler while the machine
        shows one, the launch may be in the same place but C-Star cannot be sure,
        so it warns once instead. The answer depends only on the process and the
        system, so a caller can ask before it builds a simulation.

        Raises
        ------
        CstarError
            If the system has a scheduler, the process is not inside a scheduler
            job, and `CSTAR_ALLOW_LOGIN_NODE_RUN` is not set to `1`.
        """
        sysmgr = get_sysmgr()
        where = outside_scheduler_job(sysmgr)
        if where is None:
            return
        if where.certain:
            family = sysmgr.scheduler.family if sysmgr.scheduler else ""
            how = (
                "Submit it with 'cstar blueprint submit <blueprint>', run it inside "
                "an allocation"
                if family in SUBMITTABLE_FAMILIES
                else f"C-Star cannot submit jobs to its {family} scheduler: run it "
                f"inside a {family} job (`qsub -I`, or your own batch script)"
            )
            raise CstarError(
                f"Refusing to launch ROMS outside a scheduler job on {where.system}, "
                f"which has a scheduler. {how}, or set "
                f"{ENV_CSTAR_ALLOW_LOGIN_NODE_RUN}=1 to run it here anyway."
            )
        warn_once(
            "ROMS will run outside a scheduler job on a machine with a "
            f"{where.unsupported_scheduler} scheduler, which the system {where.system} "
            "cannot submit to. If this is a login node, stop it and run it inside "
            "an allocation (salloc, qsub -I, or your own batch script). Set "
            f"{ENV_CSTAR_SYSTEM} to the system's name if C-Star lists it, or "
            f"{ENV_CSTAR_ALLOW_LOGIN_NODE_RUN}=1 to run here without this "
            f"warning (see {DOCS_MACHINES_URL})."
        )

    def run(self, job_name: str | None = None) -> "ExecutionHandler":
        """Execute the ROMS simulation as a local process.

        Prepares the launch (see `prepare_launch`) and runs the compiled ROMS
        executable using the configured environment.

        Parameters
        ----------
        job_name : str, optional
            The name of the run, which also sets the output file name
            (`<job_name>.out`). Defaults to the simulation name.

        Returns
        -------
        ExecutionHandler
            An execution handler object tracking the simulation's execution
            status, logs, and completion.

        Raises
        ------
        CstarError
            If the system has a scheduler and the process is not inside a
            scheduler job (see `check_launch_location`).
        ValueError
            If the preconditions of `prepare_launch` are not met.
        RuntimeError
            If ROMS fails to start or encounters an execution error.

        Notes
        -----
        - ROMS runs as a local process using MPI (`mpiexec` or equivalent).
        - The number of time steps is computed based on `start_date` and `end_date`
          if they are set; otherwise, a default of 1 time step is used.

        Examples
        --------
        >>> execution = simulation.run()
        >>> execution.status
        'RUNNING'

        See Also
        --------
        pre_run : Prepares the input data before running.
        post_run : Handles output processing after execution.
        """
        self.check_launch_location()
        plan = self.prepare_launch(job_name)

        self.log.info(f"Running {plan.command}")
        romsprocess = LocalProcess(
            commands=plan.command,
            run_path=plan.run_path,
            output_file=plan.output_file,
        )
        self._execution_handler = romsprocess
        romsprocess.start()
        return romsprocess

    def post_run(self) -> None:
        """Perform post-processing steps after the ROMS simulation run.

        With a joined `io_layout` (ParallelIO, say), the model already wrote
        whole files directly into `output`; this method only checks for and
        logs them. Otherwise, it
        joins the partitioned NetCDF files ROMS wrote into `temp_output`
        (one set per processor) into unified files in `output`, and removes
        every partition piece belonging to a successfully-joined group
        (restarts included).

        Raises
        ------
        RuntimeError
            - If `post_run` is called before `run`.
            - If the ROMS execution is not yet completed.

        Notes
        -----
        - For a partitioned run, this method searches `temp_output` for
          NetCDF files with a timestamped pattern (`*.??????????????.*.nc`)
          and merges them into unified files written to `output`.
        - Uses the `ncjoin` command-line tool for file merging.

        Examples
        --------
        >>> simulation.run()
        >>> simulation.post_run()
        Joining netCDF files ocean_his.*.nc...
        Joining netCDF files ocean_rst.*.nc...

        See Also
        --------
        run : Executes the ROMS simulation.
        pre_run : Prepares the simulation before execution.
        """
        if self._execution_handler is None:
            raise RuntimeError(
                "Cannot call 'ROMSSimulation.post_run()' before calling 'ROMSSimulation.run()'"
            )
        elif self._execution_handler.status != ExecutionStatus.COMPLETED:
            raise RuntimeError(
                "Cannot call 'ROMSSimulation.post_run()' until the ROMS run is completed, "
                + f"but current execution status is '{self._execution_handler.status}'"
            )

        output_dir = self.fs_manager.output_dir

        if self.io_layout is IOLayout.JOINED:
            # the model writes whole files directly into `output`; there is
            # nothing to join or move.
            files = list(output_dir.glob("*.nc"))
            if not files:
                self.log.warning(f"No suitable output found in `{output_dir}`")
                return
            self.log.info(
                f"use_pio is True: {len(files)} output files in `{output_dir}`"
                if self.use_pio
                else f"{len(files)} output files in `{output_dir}`"
            )
            return

        temp_output_dir = self.fs_manager.temp_output_dir
        files = list(temp_output_dir.glob(self.fs_manager.PARTITIONED_OUTPUT_GLOB))
        if not files:
            self.log.warning(f"No suitable output found in `{temp_output_dir}`")
            return

        def _spatial_join(wildcard_pattern: str) -> None:
            """Choose and execute correct joining function for the file type."""
            if "ext" in wildcard_pattern:
                _extract_data_join_wildcard(
                    wildcard_pattern,
                    input_dir=temp_output_dir,
                    output_dir=output_dir,
                    logger=self.log,
                    children=list(self.nesting_info) or [DEFAULT_CHILD_NAME],
                )
            else:
                _ncjoin_wildcard(
                    wildcard_pattern,
                    input_dir=temp_output_dir,
                    output_dir=output_dir,
                    logger=self.log,
                )

        unique_wildcards = {
            str(Path(fname.stem).with_suffix(".*.nc")) for fname in files
        }

        # `run` launched ROMS, so `prepare_launch` has checked the rank count
        n_procs = self.discretization.n_procs_tot
        assert n_procs is not None

        with ThreadPoolExecutor(max_workers=_join_workers(n_procs)) as executor:
            # list() exhausts the returned iterator, which is needed to surface any errors
            # that were raised in the threaded join operations
            list(executor.map(_spatial_join, unique_wildcards))
