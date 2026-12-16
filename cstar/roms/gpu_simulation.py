"""A ROMS simulation that runs on roms-marbl-gpu, the CUDA-Fortran port of ucla-roms.

The GPU model is built from its own source (MARBL included, as a git submodule)
by `make gpu`, takes no cppdefs or compile-time code, reads whole input files and
writes whole NetCDF-4 outputs. Releases before 0.2.0 (v0.1.3-beta) read the
ucla-roms 0.11.0 namelist vocabulary; 0.2.0 and later read the 0.17 vocabulary
(see `cstar.roms.namelist.GPU_NAMELIST_SCHEMA_REGISTRY`). It runs on the `gpu`
toolchain profile of the system (see
`cstar.system.manager.CStarSystemManager.environment_for`).

The executable's inputs fixed at build time are the storage precision of the
passive tracers and, in v0.1.3-beta only, the reference density `rho0` (the model
stops at start-up when the namelist differs). 0.2.0 reads `rho0` at run time from
`&eos_settings`. :class:`GpuBuildKey` holds the build's inputs beyond its source,
so a build is reused only for a namelist it suits.

See https://github.com/CWorthy-ocean/roms-marbl-gpu (README: "Build" and "Run"),
default release ``0.2.0``.
"""

from __future__ import annotations

import dataclasses
import json
import math
import os
import shlex
import tempfile
from dataclasses import dataclass
from pathlib import Path
from typing import TYPE_CHECKING, Any, Final

import yaml

from cstar.applications.ucla_roms.adapter import (
    AddtlCodeAdapter,
    BoundaryForcingAdapter,
    CarbonateSensitivityAdapter,
    CdrForcingAdapter,
    ForcingCorrectionAdapter,
    GridAdapter,
    InitialConditionAdapter,
    NestingInfoAdapter,
    RiverForcingAdapter,
    SurfaceForcingAdapter,
    TidalForcingAdapter,
)
from cstar.applications.ucla_roms_gpu.models import (
    GPU_EXTRACT_CHILDREN_MAX,
    TOOLCHAIN,
    UclaRomsGpuBlueprint,
)
from cstar.base.exceptions import CstarError
from cstar.base.utils import _get_sha256_hash, _run_cmd
from cstar.entrypoint.utils import ARG_CLOBBER
from cstar.execution.file_system import is_remote_resource
from cstar.io.source_data import SourceData
from cstar.orchestration.serialization import load_blueprint
from cstar.roms.build_verification import (
    _get_dependency_root,
    assert_single_toolchain_stack,
    rpath_link_flags,
    verify_roms_linkage,
)
from cstar.roms.discretization import ROMSDiscretization
from cstar.roms.file_system import BUILD_RECORD_NAME
from cstar.roms.gpu_external_codebase import ROMSGpuExternalCodeBase
from cstar.roms.gpu_layout import (
    GPU_WRITER_RATE_GBPS,
    GPU_WRITER_TARGET_SECONDS,
    GpuRankLayout,
    history_record_gb,
    suggested_writers_per_node,
    writers_per_file,
)
from cstar.roms.input_dataset import ROMSNestingInfo, netcdf_variable_names
from cstar.roms.namelist import gpu_namelist_schema_for_ref
from cstar.roms.precheck import check_gpu_array_sizes, check_gpu_features
from cstar.roms.simulation import IOLayout, ROMSSimulation
from cstar.system.manager import get_sysmgr

if TYPE_CHECKING:
    from collections.abc import Mapping
    from datetime import datetime

    from cstar.base.additional_code import AdditionalCode
    from cstar.io.build_cache import BuildReuse
    from cstar.roms.input_dataset import (
        ROMSBoundaryForcing,
        ROMSCarbonateSensitivity,
        ROMSCdrForcing,
        ROMSForcingCorrections,
        ROMSInitialConditions,
        ROMSModelGrid,
        ROMSRiverForcing,
        ROMSSurfaceForcing,
        ROMSTidalForcing,
    )
    from cstar.roms.namelist import RomsNamelistBase
    from cstar.system.environment import CStarEnvironment

GPU_EXECUTABLE_NAME: Final = "roms_gpu_cuda"
"""The executable `make gpu` writes (the Makefile's `gpu` target, roms-marbl-gpu
v0.1.3-beta)."""

GPU_BUILD_DIR_NAME: Final = "build_gpu"
"""The directory, in the repository's clone, that `make gpu` writes the executable
to (`GPUDIR` in the Makefile, roms-marbl-gpu v0.1.3-beta)."""

GPU_WRITERS_ENV_VAR: Final = "ROMS_GPU_NWRITERS"
"""The environment variable that gives the model the writer ranks on each node: the
last that many ranks of every node write output (`src/shared/comm.F90`,
roms-marbl-gpu v0.1.3-beta)."""

GPU_BUILD_RECORD_KEY: Final = "gpu_build"
"""The entry of the build record that holds the `GpuBuildKey` the executable was
built for."""

GPU_RESTORING_DATA: Final[tuple[tuple[str, str, str], ...]] = (
    ("sss", "restore_sss", "SFLX_CORR"),
    ("sst", "restore_sst", "QCORRECTION"),
    ("sDIC", "restore_dic_alk", "CFLX_CORR"),
    ("sALK", "restore_dic_alk", "CFLX_CORR"),
)
"""Surface restoring data roms-marbl-gpu looks for in the forcing files, as
(variable, the `&surface_restoring_settings` switch of 0.2.0 that uses it, the
ucla-roms cpp key the switch stands in for). The model binds `sss`, `sst`, and
`sDIC` with `sALK` only when the switch is on, and warns at start-up about data
whose switch is off (`init_forcing` and `warn_unused_restoring`,
`src/host/frc_io.F90`, roms-marbl-gpu 0.2.0). The names are case-sensitive: a flux
file's upper-case `SST` and `SSS` are not restoring data."""


def fortran_double_literal(value: float) -> str:
    """Write a number as a Fortran double-precision literal.

    roms-marbl-gpu v0.1.3-beta takes its reference density from a preprocessor
    macro, ``rho0 = real(ROMS_RHO0, rp)``, and stops at start-up when the namelist's
    `rho0` differs from it by more than 1e-6 (`src/host/case_io.F90`,
    roms-marbl-gpu v0.1.3-beta). A plain ``1025.3`` is a default-real (single
    precision) literal, about 1025.30005, so it must be written ``1025.3d0``.

    Parameters
    ----------
    value : float
        The number to write.

    Returns
    -------
    str
        The shortest literal that reads back as `value` in double precision, e.g.
        ``1025.3d0``, ``1000.0d0`` or ``1d+20``.

    Raises
    ------
    ValueError
        If `value` is not finite.
    """
    if not math.isfinite(value):
        raise ValueError(f"cannot write {value!r} as a Fortran literal")
    text = repr(float(value))
    if "e" in text:
        return text.replace("e", "d")
    return f"{text}d0"


@dataclass(frozen=True)
class GpuBuildKey:
    """What a compiled GPU executable depends on, beyond its source.

    A build is reused only when its key equals the key of the simulation that
    would use it.
    """

    compiler: str
    """The Fortran compiler, e.g. ``nvfortran``."""
    gpu_arch: str
    """The GPU architecture the code is generated for, e.g. ``cc80`` (A100)."""
    rho0: float | None
    """The reference density v0.1.3-beta is compiled with; the namelist must agree.
    `None` for 0.2.0 and later, which read it at run time from `&eos_settings`."""
    passive_fp64: bool
    """Whether the MARBL and passive tracers are stored in double precision. Set
    when the run has MARBL tracers: the validated configuration for MARBL, whose
    results change with single precision. Without MARBL the passive tracers are
    stored as float32."""

    def fflags(self) -> str:
        """Compose the compile flags of `FFLAGS_GPU`.

        The flags of the README's build recipe. The Makefile itself appends
        `FFLAGS_MPI` and `NETCDF_FFLAGS`.

        Returns
        -------
        str
        """
        flags = ["-O2", "-g", "-cuda", f"-gpu={self.gpu_arch}", "-DUSE_CUDA"]
        if self.passive_fp64:
            flags.append("-DPASSIVE_FP64")
        if self.rho0 is not None:
            flags.append(f"-DROMS_RHO0={fortran_double_literal(self.rho0)}")
        flags += [
            "-Mpreprocess",
            "-Mfree",
            "-Mnofma",
            "-Isrc/shared",
        ]
        return " ".join(flags)


def _library_dirs(link_flags: str) -> list[str]:
    """List the directories that `-L` flags name, in order.

    Parameters
    ----------
    link_flags : str
        A linker flag string, e.g. a toolchain's extra link flags.

    Returns
    -------
    list[str]
    """
    tokens = shlex.split(link_flags)
    dirs: list[str] = []
    for index, token in enumerate(tokens):
        if token == "-L" and index + 1 < len(tokens):
            dirs.append(tokens[index + 1])
        elif token.startswith("-L") and len(token) > len("-L"):
            dirs.append(token[len("-L") :])
    return dirs


def fortran_mpi_libraries(mpi_lib: Path) -> tuple[str, ...]:
    """Name the MPI libraries to link, by the Fortran bindings the MPI installs.

    MPICH and Intel MPI put the Fortran bindings in ``libmpifort``. OpenMPI puts
    the ``mpif.h`` bindings, which roms-marbl-gpu's external MPI calls use, in
    ``libmpi_mpifh``. roms-marbl-gpu's own Makefile chooses by the same file test.

    Parameters
    ----------
    mpi_lib : Path
        The MPI installation's ``lib`` directory.

    Returns
    -------
    tuple[str, ...]
        ``("-lmpi_mpifh", "-lmpi")`` when the directory holds ``libmpi_mpifh`` and
        no ``libmpifort``; otherwise ``("-lmpifort", "-lmpi")``, also when the
        directory cannot be read.
    """
    try:
        has_mpifh = any(mpi_lib.glob("libmpi_mpifh.*"))
        has_mpifort = any(mpi_lib.glob("libmpifort.*"))
    except OSError:
        return ("-lmpifort", "-lmpi")
    if has_mpifh and not has_mpifort:
        return ("-lmpi_mpifh", "-lmpi")
    return ("-lmpifort", "-lmpi")


def _netcdf_lib_dir(home: Path, library: str) -> Path:
    """Return the directory under `home` that holds a NetCDF library.

    Parameters
    ----------
    home : Path
        A NetCDF installation.
    library : str
        The library's name without extension, e.g. ``libnetcdff``.

    Returns
    -------
    Path
        The first of `home`/``lib`` and `home`/``lib64`` directly holding the
        library (``.so``, ``.so.*``, ``.dylib``, ``.*.dylib`` or ``.a``, not
        ``libnetcdf.settings`` or ``.la``), or `home`/``lib`` when neither does.
    """
    patterns = (
        f"{library}.so",
        f"{library}.so.*",
        f"{library}.dylib",
        f"{library}.*.dylib",
        f"{library}.a",
    )
    for name in ("lib", "lib64"):
        if any(any((home / name).glob(pattern)) for pattern in patterns):
            return home / name
    return home / "lib"


def gpu_make_command(
    key: GpuBuildKey,
    mpi_home: Path,
    netcdff_home: Path,
    netcdf_home: Path,
    link_flags: str,
) -> str:
    """Compose the ``make gpu`` command that builds the GPU executable.

    The general form of the README's build recipe, with the MPI and NetCDF
    installations as parameters. The libraries are named explicitly (the MPI's
    Fortran library by `fortran_mpi_libraries`), with an rpath for each library
    directory, so the executable runs without
    `LD_LIBRARY_PATH` set.

    The NetCDF flags come from the installations, not from ``nf-config``: Cray's
    NetCDF modules ship an ``nf-config`` that prints no flags (their ``ftn``
    wrapper adds them). The include flag is passed as `NETCDF_FFLAGS` and the
    libraries in `LIBS`, which override the Makefile's ``nf-config`` defaults.

    Parameters
    ----------
    key : GpuBuildKey
        The compiler, GPU architecture and build constants.
    mpi_home : Path
        The MPI installation: its `include` and `lib` directories are used.
    netcdff_home : Path
        The NetCDF-Fortran installation: `netcdf.mod` in its `include` directory,
        `libnetcdff` in its `lib` or `lib64` directory.
    netcdf_home : Path
        The NetCDF-C installation, whose `lib` or `lib64` directory holds
        `libnetcdf`; the same as `netcdff_home` where both are installed together.
    link_flags : str
        Extra link flags for the GPU build, after the MPI libraries (e.g. Cray
        MPICH's GPU transport layer), with their variables already expanded.

    Returns
    -------
    str
        The shell command; run it in the root of the roms-marbl-gpu clone.
    """
    netcdf_libs = list(
        dict.fromkeys(
            [
                str(_netcdf_lib_dir(netcdff_home, "libnetcdff")),
                str(_netcdf_lib_dir(netcdf_home, "libnetcdf")),
            ]
        )
    )
    mpi_lib = mpi_home / "lib"
    rpath_dirs = dict.fromkeys([*netcdf_libs, str(mpi_lib), *_library_dirs(link_flags)])
    libs = " ".join(
        part
        for part in (
            *(f"-L{d}" for d in netcdf_libs),
            "-lnetcdff",
            "-lnetcdf",
            f"-L{mpi_lib}",
            *fortran_mpi_libraries(mpi_lib),
            link_flags.strip(),
            *(f"-Wl,-rpath,{d}" for d in rpath_dirs),
        )
        if part
    )
    variables = {
        "FC_GPU": key.compiler,
        "FFLAGS_GPU": key.fflags(),
        "FFLAGS_MPI": f"-DUSE_MPI -I{mpi_home / 'include'}",
        "NETCDF_FFLAGS": f"-I{netcdff_home / 'include'}",
        "LIBS": libs,
    }
    return "make gpu " + " ".join(
        f"{name}={shlex.quote(value)}" for name, value in variables.items()
    )


def _expand_link_flags(link_flags: str) -> str:
    """Expand the environment variables a toolchain's link flags name.

    Parameters
    ----------
    link_flags : str
        The link flags of the system's GPU toolchain, e.g.
        ``${PE_MPICH_GTL_DIR_nvidia80} ${PE_MPICH_GTL_LIBS_nvidia80}``.

    Returns
    -------
    str
        The flags with every variable replaced by its value.

    Raises
    ------
    CstarError
        If a variable is not set, which means the GPU modules that set it are not
        loaded.
    """
    expanded = os.path.expandvars(link_flags)
    if "$" in expanded:
        unset = [token for token in expanded.split() if "$" in token]
        raise CstarError(
            f"The GPU link flags {link_flags!r} name variables that are not set: "
            f"{', '.join(unset)}. The GPU toolchain's modules set them; check that "
            "they are loaded (the gpu toolchain's modules in the system file) and that "
            "the system's GPU toolchain in C-Star names the right variables."
        )
    return expanded


class ROMSGpuSimulation(ROMSSimulation):
    """A `ROMSSimulation` that builds and runs roms-marbl-gpu.

    The GPU model differs from ucla-roms where this class overrides the base:
    it is built from its own source (`ROMSGpuExternalCodeBase`, MARBL included)
    with no compile-time code, cppdefs, MARBL or ParallelIO codebases; it reads
    whole input files and writes whole outputs (a joined `io_layout`); and it
    is launched with one MPI rank per tile plus the writer ranks of
    `rank_layout`. Staging, namelist composition, pre-run and post-run are the
    base class's.

    Every method that touches the system, `setup`, `attach`, `build` and
    `_launch_command`, first switches the process to the system's `gpu`
    toolchain profile, and fails at once on a system that has none.

    Attributes
    ----------
    rank_layout : GpuRankLayout
        The compute and writer ranks of the job, from `discretization` and
        the constructor's `nodes` and `writers_per_node`.

    See Also
    --------
    ROMSSimulation : The base class, with the parameters this one shares.
    """

    def __init__(
        self,
        name: str,
        directory: str | Path,
        discretization: ROMSDiscretization,
        runtime_code: AdditionalCode,
        codebase: ROMSGpuExternalCodeBase | None = None,
        start_date: str | datetime | None = None,
        end_date: str | datetime | None = None,
        valid_start_date: str | datetime | None = None,
        valid_end_date: str | datetime | None = None,
        model_grid: ROMSModelGrid | None = None,
        initial_conditions: ROMSInitialConditions | None = None,
        tidal_forcing: ROMSTidalForcing | None = None,
        river_forcing: ROMSRiverForcing | None = None,
        cdr_forcing: ROMSCdrForcing | None = None,
        nesting_info: dict[str, ROMSNestingInfo] | None = None,
        boundary_forcing: list[ROMSBoundaryForcing] | None = None,
        surface_forcing: list[ROMSSurfaceForcing] | None = None,
        forcing_corrections: list[ROMSForcingCorrections] | None = None,
        carbonate_sensitivity: list[ROMSCarbonateSensitivity] | None = None,
        namelist_overrides: dict[str, dict[str, Any]] | None = None,
        nodes: int = 1,
        writers_per_node: int = 1,
    ):
        """Initializes a `ROMSGpuSimulation` instance.

        The parameters are those of `ROMSSimulation`, without the ones that
        have no meaning for the GPU model (`compile_time_code`, `marbl_codebase`,
        `use_pio`, `pio_codebase`, `auto_tiling`), and with the job's layout.

        Parameters
        ----------
        name : str
            The name of the simulation.
        directory : str or Path
            Path to the directory where simulation files and outputs will be stored.
        discretization : ROMSDiscretization
            The processor grid: `n_procs_x` x `n_procs_y` tiles, one GPU each.
        runtime_code : AdditionalCode
            The namelist and the MARBL settings the model reads at run time.
        codebase : ROMSGpuExternalCodeBase, optional
            The roms-marbl-gpu repository to build. If not provided, the default
            codebase is used.
        nodes : int, optional
            The nodes the job spans; the tiles are spread evenly over them.
        writers_per_node : int, optional
            The writer ranks on each node (see `GpuRankLayout`).

        Raises
        ------
        ValueError
            If `discretization` does not set `n_procs_x` and `n_procs_y`, the
            tiles and nodes do not make a valid layout (see `GpuRankLayout`),
            or `nesting_info` names more than `GPU_EXTRACT_CHILDREN_MAX` children.

        See Also
        --------
        ROMSSimulation.__init__ : The remaining parameters.
        """
        if len(nesting_info or {}) > GPU_EXTRACT_CHILDREN_MAX:
            msg = (
                f"the GPU model reads {GPU_EXTRACT_CHILDREN_MAX} child grid at most; "
                f"nesting_info names {', '.join(nesting_info or {})}"
            )
            raise ValueError(msg)

        super().__init__(
            name=name,
            directory=directory,
            discretization=discretization,
            runtime_code=runtime_code,
            compile_time_code=None,
            codebase=codebase,
            start_date=start_date,
            end_date=end_date,
            valid_start_date=valid_start_date,
            valid_end_date=valid_end_date,
            marbl_codebase=None,
            model_grid=model_grid,
            initial_conditions=initial_conditions,
            tidal_forcing=tidal_forcing,
            river_forcing=river_forcing,
            cdr_forcing=cdr_forcing,
            nesting_info=nesting_info,
            boundary_forcing=boundary_forcing,
            surface_forcing=surface_forcing,
            forcing_corrections=forcing_corrections,
            carbonate_sensitivity=carbonate_sensitivity,
            use_pio=False,
            pio_codebase=None,
            auto_tiling=False,
            namelist_overrides=namelist_overrides,
        )

        n_procs_x, n_procs_y = discretization.n_procs_x, discretization.n_procs_y
        if n_procs_x is None or n_procs_y is None:
            raise ValueError(
                "The GPU model runs one tile per GPU, so discretization.n_procs_x "
                "and n_procs_y must both be set (tiling.n_procs_x and n_procs_y "
                "in a blueprint)."
            )
        self.rank_layout = GpuRankLayout(
            tiles=n_procs_x * n_procs_y,
            nodes=nodes,
            writers_per_node=writers_per_node,
        )

        # the key of the build this process made, for the build record
        self._build_key: GpuBuildKey | None = None

    @classmethod
    def _check_compile_time_code(cls, compile_time_code: AdditionalCode | None) -> None:
        """Refuse compile-time code: the GPU model is built from its own source.

        Parameters
        ----------
        compile_time_code : AdditionalCode or None
            The compile-time code the simulation was constructed with.

        Raises
        ------
        ValueError
            If `compile_time_code` is given.
        """
        if compile_time_code is not None:
            raise ValueError(
                "roms-marbl-gpu builds from its own source and takes no compile-time "
                "code (cppdefs.opt or source files); remove the compile-time code."
            )

    def _compile_time_code_required(self) -> bool:
        """`False`: the GPU model is built from its own source."""
        return False

    @property
    def io_layout(self) -> IOLayout:
        """The GPU model reads whole input files and writes joined NetCDF-4
        outputs straight into `output`.

        Returns
        -------
        IOLayout
            Always `IOLayout.JOINED`.
        """
        return IOLayout.JOINED

    @property
    def default_codebase(self) -> ROMSGpuExternalCodeBase:
        """Returns the default roms-marbl-gpu external codebase.

        Returns
        -------
        ROMSGpuExternalCodeBase
            A default instance of the GPU ROMS external codebase.
        """
        return ROMSGpuExternalCodeBase()

    def _select_namelist_schema(self) -> type[RomsNamelistBase]:
        """Select the namelist schema for this simulation's roms-marbl-gpu pin.

        Releases before 0.2.0 read the ucla-roms 0.11.0 vocabulary; 0.2.0 and later
        read the 0.17 vocabulary (see `gpu_namelist_schema_for_ref`).
        """
        codebase_copy = self.codebase.working_copy
        return gpu_namelist_schema_for_ref(
            self.codebase.source.checkout_target,
            repo_path=codebase_copy.path if codebase_copy is not None else None,
        )

    def _gpu_environment(self) -> CStarEnvironment:
        """Switch the process to the system's GPU toolchain profile.

        Loads the profile's modules and environment file, so it is the first thing
        `setup` and `attach` do: a system with no GPU toolchain fails before
        anything is cloned or downloaded. Later calls change nothing.

        Returns
        -------
        CStarEnvironment
            The GPU environment: its MPI launch prefix, compiler and variables.

        Raises
        ------
        CstarError
            If the system registers no GPU toolchain.
        """
        return get_sysmgr().environment_for(TOOLCHAIN)

    def setup(
        self,
        clobber: bool = False,
        build_reuse: BuildReuse | None = None,
    ) -> None:
        """Prepare this simulation locally, in the system's GPU toolchain.

        Switches to the GPU toolchain profile first, so a system without one
        fails before anything is staged; then stages as `ROMSSimulation.setup`
        and checks the staged forcing's restoring data (`_check_restoring_data`).

        Parameters
        ----------
        clobber : bool
            Empty the working directory first, so a prior attempt's files are not
            reused.
        build_reuse : BuildReuse, optional
            Must be `None`: the GPU model compiles in its job and neither looks
            up, publishes nor pins a build.

        Raises
        ------
        ValueError
            If `build_reuse` is given.
        CstarError
            If the system has no GPU toolchain.
        ValueError
            If the staged forcing and the namelist's surface restoring switches
            disagree so the run would fail or restore nothing (see
            `_check_restoring_data`, which also logs a warning for restoring data
            whose switch is off).
        """
        if build_reuse is not None:
            msg = (
                f"{self.__class__.__name__} compiles in its job; it does not use "
                "the shared build cache"
            )
            raise ValueError(msg)
        self._gpu_environment()
        super().setup(clobber=clobber)
        self._check_restoring_data()

    def attach(self) -> None:
        """Adopt a previously staged and built working directory, in the system's
        GPU toolchain.

        Switches to the GPU toolchain profile first, then adopts as
        `ROMSSimulation.attach`, which also checks the executable against this
        simulation's build key (see `_validate_build_flags`).

        Raises
        ------
        CstarError
            If the system has no GPU toolchain.
        CstarExpectationFailed
            Listing every previously staged component that is missing or invalid.
        ValueError
            If the staged forcing and the namelist's surface restoring switches
            disagree so the run would fail or restore nothing (see
            `_check_restoring_data`, which also logs a warning for restoring data
            whose switch is off).
        """
        self._gpu_environment()
        super().attach()
        self._check_restoring_data()

    def _check_restoring_data(self) -> None:
        """Check the staged forcing's surface restoring data against the namelist.

        roms-marbl-gpu 0.2.0 restores sea-surface salinity, temperature or DIC/ALK
        when `&surface_restoring_settings` `restore_sss`, `restore_sst` or
        `restore_dic_alk` is on. A switch on binds `sss`; `sst`; or `sDIC` and
        `sALK`, and stops the run when a variable is missing from the forcing
        files (`init_forcing`, `src/host/frc_io.F90`, lines 294 to 316). Data
        whose switch is off make the model warn at start-up
        (`warn_unused_restoring`, lines 1206 to 1219), which this check does at
        setup instead.

        v0.1.3-beta has no such switches (its GPU-only `&surf_frc_settings`
        switches are outside C-Star's 0.11.0 namelist), so the model would ignore
        the data: any restoring data is refused.

        Reads the header of the first staged file of each forcing dataset (all
        files of one dataset come from one writer) for the variables in
        `GPU_RESTORING_DATA`. A dataset with no staged file is skipped: the base
        class reports missing inputs.

        Raises
        ------
        ValueError
            On v0.1.3-beta, naming each forcing file that holds restoring data and
            its variables; on 0.2.0, naming each switch on without the variables
            it needs.
        """
        held_by_file: list[tuple[str, set[str]]] = []
        for dataset in self._forcing_datasets:
            files = dataset._working_copy_files()
            if not files or not files[0].exists():
                continue
            names = netcdf_variable_names(files[0])
            held_by_file.append(
                (
                    files[0].name,
                    {var for var, _, _ in GPU_RESTORING_DATA if var in names},
                )
            )
        present = set().union(*(held for _, held in held_by_file))

        if self._reads_cppdefs_opt():
            found = [
                f"{name}: {', '.join(sorted(held))}"
                for name, held in held_by_file
                if held
            ]
            if not found:
                return
            raise ValueError(
                "The staged forcing holds surface restoring data that "
                f"roms-marbl-gpu {self.codebase.source.checkout_target} would "
                f"ignore: {'; '.join(found)}. Restoring needs roms-marbl-gpu 0.2.0 "
                "or later, whose &surface_restoring_settings switches turn it on, "
                "or the ucla_roms application. To run without restoring, remove "
                "the restoring file from the blueprint's forcing."
            )

        settings = self._composed_namelist().surface_restoring_settings
        switches = {
            switch: bool(getattr(settings, switch))
            for _, switch, _ in GPU_RESTORING_DATA
        }
        problems: list[str] = []
        for switch, on in switches.items():
            needed = [var for var, sw, _ in GPU_RESTORING_DATA if sw == switch]
            if on:
                missing = [var for var in needed if var not in present]
                if missing:
                    problems.append(
                        f"{switch} is on but the forcing files lack {', '.join(missing)}"
                    )
            else:
                unused = [var for var in needed if var in present]
                if unused:
                    self.log.warning(
                        f"The staged forcing holds {', '.join(unused)} (restoring "
                        f"data) but &surface_restoring_settings {switch} is off, so "
                        "roms-marbl-gpu does not restore; set it to true to restore."
                    )
        if problems:
            raise ValueError(
                "&surface_restoring_settings asks for restoring that the staged "
                f"forcing cannot give: {'; '.join(problems)}. roms-marbl-gpu stops "
                "at start-up on this. Add the variables to the forcing or switch "
                "the restoring off."
            )

    @property
    def _build_dir(self) -> Path | None:
        """The directory `make gpu` writes the executable to.

        Returns
        -------
        Path or None
            `build_gpu` in the roms-marbl-gpu clone, or `None` when the clone is
            not staged.
        """
        codebase_copy = self.codebase.working_copy
        if codebase_copy is None:
            return None
        return codebase_copy.path / GPU_BUILD_DIR_NAME

    @property
    def _executable_name(self) -> str:
        """The file name of the GPU executable in `_build_dir`."""
        return GPU_EXECUTABLE_NAME

    def _check_runtime_settings(self, nml: RomsNamelistBase) -> None:
        """Check the composed namelist against what roms-marbl-gpu needs.

        Rule F, the GPU model's start-up feature guard, and Rule G, the arrays
        it declares smaller than ucla-roms (also checked before the build), then
        the base class's rules. Of those, rule D (file names too long to read)
        mirrors the model, with ucla-roms' shorter name buffers; rule E (forcing
        files) allows ucla-roms' limit for the namelist's vocabulary (360 for
        0.11.0, 10000 for 0.17), more than the GPU's 64, which Rule G checks
        first;
        rule A (every output stream's rollover divides the restart period) the
        GPU model does not check, but it names and splits files as ucla-roms
        does, so a rollover that does not divide the restart period leaves a
        partial file at every restart that resume and `continue-from` start
        from. On the 0.11.0 vocabulary (v0.1.3-beta), with no cppdefs, rule A
        checks only the streams no ucla-roms cppdef gates and rule C never
        applies. On the 0.17 vocabulary (0.2.0) rule A checks the streams the
        namelist switches gate (`_build_switches`) and rule C applies: the
        averaged `_bgc_dia_avg` and `_cdr` streams must end on a MARBL step,
        which the model also checks at start-up (`src/host/bgc_out.F90` line 140
        and `src/host/cdr_out.F90` line 108, roms-marbl-gpu 0.2.0). Rules H, I
        and K (output periods and the MARBL step against dt, a run that writes
        nothing) are left out; see `_check_output_cadence`.

        When `rank_layout` has fewer writer ranks than
        `suggested_writers_per_node` gives, says so: a warning when one history
        record would take this run's writers longer than the rule's target to
        write, otherwise for information only.

        Parameters
        ----------
        nml : RomsNamelistBase
            The composed namelist.

        Raises
        ------
        NamelistConsistencyError
            If the namelist switches on a feature the GPU model does not have,
            gives a GPU-model array more values than the model reads, has an
            output stream whose rollover does not divide the restart period, or
            names a file too long for the model to read.
        """
        check_gpu_features(nml, type(nml))
        check_gpu_array_sizes(nml)
        super()._check_runtime_settings(nml)

        layout = self.rank_layout
        suggested = suggested_writers_per_node(nml, layout.nodes)
        if layout.writers_per_node >= suggested:
            return
        # the rule also doubles the writers when history and restart are written
        # at once; that only matters when the record itself is slow to write,
        # by the writers of one file's group
        record_gb = history_record_gb(nml)
        seconds = record_gb / (GPU_WRITER_RATE_GBPS * writers_per_file(layout.writers))
        message = (
            f"tiling.writers_per_node is {layout.writers_per_node}; roms-marbl-gpu's "
            f"tools/gpu_layout.py suggests {suggested} per node on {layout.nodes} "
            f"node(s) for this namelist's history output (~{record_gb:.2f} GB per "
            f"record, ~{seconds:.0f} s to write with this run's writers)"
        )
        if seconds > GPU_WRITER_TARGET_SECONDS:
            self.log.warning(
                f"{message}; writing a record may stall the GPUs. Raise "
                "tiling.writers_per_node."
            )
        else:
            self.log.info(message)

    def _check_output_cadence(
        self,
        nml: RomsNamelistBase,
        cppdefs: dict[str, bool],
        staged: dict[str, bool] | None,
    ) -> list[str]:
        """Check nothing: Rules H, I and K of `cstar.roms.precheck` mirror
        ucla-roms' output writer and MARBL driver, and roms-marbl-gpu has its own,
        whose period, start-up and end-of-run rules C-Star does not mirror.

        Returns
        -------
        list[str]
            No warnings.
        """
        return []

    def _cdr_lite_enabled(self) -> bool:
        """Whether the run has CDR_LITE tracers.

        On the GPU, CDR_LITE is a run-time switch, not a build feature: it is on
        when the composed namelist asks for any OAE or DOR tracer.

        Returns
        -------
        bool
            `True` when `nt_cdr_oae + nt_cdr_dor` is above zero.
        """
        param_settings = self._composed_namelist().param_settings
        n_cdr = getattr(param_settings, "nt_cdr_oae", 0) + getattr(
            param_settings, "nt_cdr_dor", 0
        )
        return n_cdr > 0

    def _gpu_build_key(self) -> GpuBuildKey:
        """Describe the build this simulation needs, beyond the source.

        Returns
        -------
        GpuBuildKey
            The system's GPU compiler and architecture, with the tracer storage
            precision the composed namelist asks for and, on v0.1.3-beta, its
            `rho0` (0.2.0 reads `rho0` at run time from `&eos_settings`, so it is
            `None`).

        Raises
        ------
        CstarError
            If the system's GPU toolchain names no GPU architecture.
        ValueError
            If the runtime namelist is not staged or fails validation.
        """
        toolchain = get_sysmgr().toolchain(TOOLCHAIN)
        if not toolchain.gpu_arch:
            raise CstarError(
                f"The {TOOLCHAIN} toolchain of {get_sysmgr().name} names no GPU "
                "architecture (gpu_arch), which the GPU build needs for -gpu=<arch>."
            )
        nml = self._composed_namelist()
        return GpuBuildKey(
            compiler=toolchain.compiler,
            gpu_arch=toolchain.gpu_arch,
            rho0=float(nml.rho0) if self._reads_cppdefs_opt(nml) else None,
            passive_fp64=nml.param_settings.nt_bgc > 0,
        )

    def _recorded_build_key(self, build_dir: Path) -> dict[str, Any] | None:
        """Read the `GpuBuildKey` the build record beside the executable holds.

        Parameters
        ----------
        build_dir : Path
            The directory holding the executable and its build record.

        Returns
        -------
        dict[str, Any] or None
            The recorded key as `dataclasses.asdict` writes it, or `None` when
            there is no readable record or it holds no key (a build by a
            C-Star without the GPU model).
        """
        try:
            record = json.loads((build_dir / BUILD_RECORD_NAME).read_text())
        except (OSError, ValueError):
            return None
        key = record.get(GPU_BUILD_RECORD_KEY) if isinstance(record, dict) else None
        return key if isinstance(key, dict) else None

    def _mpi_home(self) -> Path:
        """Find the MPI installation of the active (GPU) toolchain.

        Returns
        -------
        Path
            The value of `MPIHOME`, from the profile's environment file or the
            process environment.

        Raises
        ------
        CstarError
            If `MPIHOME` is set in neither.
        """
        mpi_home = _get_dependency_root("MPIHOME")
        if not mpi_home:
            raise CstarError(
                "MPIHOME is not set: the GPU toolchain profile of "
                f"{get_sysmgr().name} (the env of its gpu toolchain) must set MPIHOME to "
                "the MPI installation, whose include and lib directories the GPU "
                "build uses."
            )
        return Path(mpi_home)

    def _netcdf_homes(self) -> tuple[Path, Path]:
        """Find the NetCDF installations of the active (GPU) toolchain.

        `NETCDFFHOME` names the NetCDF-Fortran installation where it is apart
        from NetCDF-C; otherwise both are under `NETCDFHOME`, as build
        verification reads them. Both come from one source: the GPU profile's
        environment file when it names either, else the process environment,
        so a variable exported in the shell never mixes with the profile's.

        Returns
        -------
        tuple[Path, Path]
            The NetCDF-Fortran installation and the NetCDF-C installation.

        Raises
        ------
        CstarError
            If neither `NETCDFFHOME` nor `NETCDFHOME` is set.
        """
        profile = get_sysmgr().environment.environment_variables
        source: Mapping[str, str] = (
            profile
            if profile.get("NETCDFHOME") or profile.get("NETCDFFHOME")
            else os.environ
        )
        netcdf_home = source.get("NETCDFHOME")
        netcdff_home = source.get("NETCDFFHOME") or netcdf_home
        if not netcdff_home:
            raise CstarError(
                "NETCDFHOME is not set: the GPU toolchain profile of "
                f"{get_sysmgr().name} (the env of its gpu toolchain) must set NETCDFHOME to "
                "the NetCDF installation (and NETCDFFHOME to NetCDF-Fortran's, if "
                "it is installed apart), whose include and lib directories the GPU "
                "build uses."
            )
        return Path(netcdff_home), Path(netcdf_home or netcdff_home)

    def build(self, rebuild: bool = False) -> None:
        """Compile the GPU executable from the roms-marbl-gpu source.

        Runs ``make gpu`` in the clone, with the system's GPU compiler,
        architecture and link flags and the tracer precision (and, on v0.1.3-beta,
        the `rho0`) this simulation's namelist needs (see `GpuBuildKey`). An
        executable already built, unchanged and for the same key is reused unless
        `rebuild` is set.
        The build is verified for a single toolchain stack and consistent
        linkage, and a record of the namelist schema and the build key is written
        beside the executable for `attach`.

        Parameters
        ----------
        rebuild : bool, optional
            If True, forces recompilation even if the executable is up to date.

        Raises
        ------
        ValueError
            If the codebase is not staged, or the runtime namelist is not staged.
        CstarError
            If the GPU toolchain does not name a GPU architecture, `MPIHOME` or
            `NETCDFHOME` is not set, or a variable of the toolchain's link flags
            is not set.
        NamelistConsistencyError
            If the namelist file or the overrides give a GPU-model array more
            values than the model reads (Rule G), checked before the compile.
            The forcing files C-Star lists from the staged inputs are checked
            later, with the runtime settings, before launch.
        RuntimeError
            If an error occurs during the compilation process.

        See Also
        --------
        setup : Stages the codebase and the namelist before compilation.
        """
        codebase_copy = self.codebase.working_copy
        if codebase_copy is None:
            raise ValueError(
                "Unable to compile ROMSGpuSimulation: "
                + "\nROMSGpuSimulation.codebase is not staged locally."
                + "\n Call ROMSGpuSimulation.setup() and try again"
            )

        self._gpu_environment()
        # Rule G before the compile, on the namelist file and the overrides; the
        # forcing list derived from the staged inputs is checked before launch
        check_gpu_array_sizes(self._composed_namelist())
        key = self._gpu_build_key()

        build_dir = codebase_copy.path / GPU_BUILD_DIR_NAME
        exe_path = build_dir / self._executable_name
        if (
            (exe_path.exists())
            and (self._exe_hash is not None)
            and (_get_sha256_hash(exe_path) == self._exe_hash)
            and (self._recorded_build_key(build_dir) == dataclasses.asdict(key))
            and not rebuild
        ):
            self.log.info(
                f"The GPU model has already been built at {exe_path} for this "
                "namelist, and the source code appears not to have changed. "
                "If you would like to recompile, call "
                "ROMSGpuSimulation.build(rebuild = True)"
            )
            return

        # an executable this build replaces takes its record with it, so a
        # record never outlives the build it describes
        self._namelist_schema = None
        self._build_key = None
        try:
            (build_dir / BUILD_RECORD_NAME).unlink(missing_ok=True)
        except OSError as e:
            self.log.warning(f"Could not remove the previous GPU build record: {e}")

        assert_single_toolchain_stack(None)
        mpi_home = self._mpi_home()
        netcdff_home, netcdf_home = self._netcdf_homes()
        command = gpu_make_command(
            key,
            mpi_home=mpi_home,
            netcdff_home=netcdff_home,
            netcdf_home=netcdf_home,
            link_flags=" ".join(
                flags
                for flags in (
                    _expand_link_flags(get_sysmgr().toolchain(TOOLCHAIN).link_flags),
                    rpath_link_flags(),
                )
                if flags
            ),
        )
        # nvfortran's temporary files collide between concurrent builds in a
        # shared TMPDIR (ncarenv's on Derecho: "IILM file version error"), so
        # each build gets a unique subdirectory of the inherited one
        with tempfile.TemporaryDirectory(
            prefix="cstar-make-gpu-", ignore_cleanup_errors=True
        ) as build_tmp:
            _run_cmd(
                command,
                cwd=codebase_copy.path,
                env={**os.environ, "TMPDIR": build_tmp},
                msg_pre="Compiling roms-marbl-gpu...",
                msg_post=f"roms-marbl-gpu compiled at {build_dir}",
                msg_err="Error when compiling roms-marbl-gpu.",
                raise_on_error=True,
            )

        verify_roms_linkage(exe_path)

        self.exe_path = exe_path
        self._exe_hash = _get_sha256_hash(exe_path)
        self._namelist_schema = self._select_namelist_schema()
        self._build_key = key
        self._write_build_record(build_dir, self._namelist_schema)

    def _build_record(self, schema: type[RomsNamelistBase]) -> dict[str, Any]:
        """Describe the build for the record written beside the executable.

        Adds the `GpuBuildKey` the executable was compiled for to the base
        record, for `_validate_build_flags`.

        Parameters
        ----------
        schema : type[RomsNamelistBase]
            The namelist schema selected for the build.

        Returns
        -------
        dict[str, Any]
            The JSON-serializable record.
        """
        assert self._build_key is not None, "the build record is written by build()"
        return {
            **super()._build_record(schema),
            GPU_BUILD_RECORD_KEY: dataclasses.asdict(self._build_key),
        }

    def _validate_build_flags(self, build_dir: Path) -> None:
        """Ensure the executable was built for this simulation's build key.

        Called by `attach` before it adopts a previously compiled executable.
        Every build C-Star makes records its key, so an executable without one
        was built by hand or left by a failed rebuild (`build` removes the
        record before it compiles); it is refused, since v0.1.3-beta checks only
        `rho0` at start-up and would run with the wrong tracer precision.

        Parameters
        ----------
        build_dir : Path
            The directory holding the executable and its build record.

        Raises
        ------
        ValueError
            If there is no recorded key, or it differs from the one this
            simulation needs; the message names what differs.
        """
        recorded = self._recorded_build_key(build_dir)
        if recorded is None:
            raise ValueError(
                f"it has no GPU build record ({build_dir / BUILD_RECORD_NAME}), so "
                "C-Star cannot tell which build settings (tracer precision, and rho0 on "
                "v0.1.3-beta) it was built "
                f"for. Re-run the step with {ARG_CLOBBER} to rebuild it"
            )

        needed = dataclasses.asdict(self._gpu_build_key())
        differences = [
            f"{name} was {recorded.get(name)!r} and is now {value!r}"
            for name, value in needed.items()
            if recorded.get(name) != value
        ]
        if differences:
            raise ValueError(
                "it was built for different settings than this simulation needs ("
                + "; ".join(differences)
                + f"). Re-run the step with {ARG_CLOBBER} to rebuild it"
            )

    def _launch_command(self, namelist_name: str) -> str:
        """Build the shell command that launches the GPU model.

        One MPI rank per tile plus the writers, in the GPU toolchain's MPI
        launcher; the job lays its ranks out uniformly over the nodes, and the
        model makes the last `writers_per_node` ranks of every node writers.
        `MPICH_GPU_SUPPORT_ENABLED` comes from the GPU profile's environment
        file, not from here.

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
                "env",
                f"{GPU_WRITERS_ENV_VAR}={self.rank_layout.writers_per_node}",
                self._gpu_environment().mpi_exec_prefix,
                "-n",
                f"{self.rank_layout.tasks}",
                f"./{self._executable_name}",
                "run",
                namelist_name,
            ],
        )

    @classmethod
    def from_dict(
        cls,
        simulation_dict: dict,
        directory: str | Path,
        start_date: str | datetime | None = None,
        end_date: str | datetime | None = None,
    ) -> ROMSGpuSimulation:
        """Not supported: build a GPU simulation with `from_blueprint`.

        Raises
        ------
        NotImplementedError
            Always.
        """
        raise NotImplementedError(
            "A ROMSGpuSimulation cannot be built from a dictionary; "
            "build it with ROMSGpuSimulation.from_blueprint."
        )

    @classmethod
    def from_blueprint(cls, blueprint: str) -> ROMSGpuSimulation:
        """Create a `ROMSGpuSimulation` instance from a `ucla_roms_gpu` YAML blueprint.

        Nothing is fetched: the codebase and the input datasets are staged by
        `setup`.

        Parameters
        ----------
        blueprint : str
            The path or URL to the YAML blueprint file. Relative `location`
            values in a blueprint file resolve against the directory of that
            file.

        Returns
        -------
        ROMSGpuSimulation
            An initialized `ROMSGpuSimulation` instance based on the blueprint data.

        Raises
        ------
        ValueError
            If the blueprint file is not in YAML format or if required fields are missing.

        See Also
        --------
        ROMSSimulation.from_blueprint : The same for a ucla-roms blueprint.
        """
        if is_remote_resource(str(blueprint)):
            # a downloaded blueprint has no directory for relative locations to
            # be relative to, so they are left as authored
            source = SourceData(location=blueprint)
            data = source.retriever.read()
            bp = UclaRomsGpuBlueprint.model_validate(
                yaml.safe_load(data.decode("utf-8"))
            )
        else:
            bp = load_blueprint(blueprint, UclaRomsGpuBlueprint)

        return cls(
            name=bp.name,
            directory=bp.effective_working_dir,
            discretization=ROMSDiscretization(
                n_procs_x=bp.tiling.n_procs_x, n_procs_y=bp.tiling.n_procs_y
            ),
            runtime_code=AddtlCodeAdapter(bp, "run_time").adapt(),
            codebase=ROMSGpuExternalCodeBase(
                source_repo=str(bp.code.roms.location),
                checkout_target=bp.code.roms.checkout_target,
            ),
            start_date=bp.runtime_params.start_date,
            end_date=bp.runtime_params.end_date,
            valid_start_date=bp.valid_start_date,
            valid_end_date=bp.valid_end_date,
            namelist_overrides=bp.namelist_overrides,
            model_grid=GridAdapter(bp).adapt(),
            initial_conditions=InitialConditionAdapter(bp).adapt(),
            tidal_forcing=TidalForcingAdapter(bp).adapt(),
            river_forcing=RiverForcingAdapter(bp).adapt(),
            forcing_corrections=ForcingCorrectionAdapter(bp).adapt(),
            carbonate_sensitivity=CarbonateSensitivityAdapter(bp).adapt(),
            boundary_forcing=BoundaryForcingAdapter(bp).adapt(),
            surface_forcing=SurfaceForcingAdapter(bp).adapt(),
            cdr_forcing=CdrForcingAdapter(bp).adapt(),
            nesting_info=NestingInfoAdapter(bp).adapt(),
            nodes=bp.tiling.nodes,
            writers_per_node=bp.tiling.writers_per_node,
        )
