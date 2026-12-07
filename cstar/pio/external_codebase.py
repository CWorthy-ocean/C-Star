import os
import shutil
import typing as t
from pathlib import Path

from cstar.base.external_codebase import ExternalCodeBase
from cstar.base.utils import _run_cmd
from cstar.system.manager import get_sysmgr


class PIOExternalCodeBase(ExternalCodeBase):
    """An implementation of the ExternalCodeBase class for the NCAR Parallel IO library.

    This subclass sets unique values for ExternalCodeBase properties specific to
    ParallelIO (PIO), and configures the library by building it with CMake.

    PIO is built in-tree in a subdirectory literally named `build`, without an
    install step, because the ROMS Makedefs.inc links directly against
    `$(PIO_ROOT)/build/src/clib` and `$(PIO_ROOT)/build/src/flib`. Timing support
    (GPTL) is disabled as ROMS links only `-lpiof -lpioc`.

    Note: unlike MARBL, the built libraries carry no compiler suffix, so switching
    compilers on a system requires a fresh build (e.g. `cstar blueprint run --clobber`).
    """

    @property
    def _default_source_repo(self) -> str:
        return "https://github.com/NCAR/ParallelIO.git"

    @property
    def _default_checkout_target(self) -> str:
        return "pio2_7_0"

    @property
    def root_env_var(self) -> str:
        return "PIO_ROOT"

    @staticmethod
    def _get_dependency_root(env_var: str) -> str | None:
        """Look up a dependency location from the C-Star environment or the process
        environment.
        """
        return get_sysmgr().environment.environment_variables.get(
            env_var
        ) or os.environ.get(env_var)

    @classmethod
    def dependency_problem(cls) -> str | None:
        """Describe the libraries ParallelIO builds against that are not configured.

        Reads each location as the build does (`_get_dependency_root`). A batch
        job inherits the environment of the process that submits it, so the
        answer at submission is the answer in the job.

        Returns
        -------
        str | None
            `None` when NETCDFHOME and PNETCDFHOME are both set, in the env of the
            current system or in the process environment; otherwise a message
            naming the missing ones and how to set them. PNETCDFHOME is required
            (rather than optional, as for PIO in general) because the ROMS
            Makedefs.inc links against PnetCDF whenever PIO is enabled.
        """
        missing = [
            var
            for var in ("NETCDFHOME", "PNETCDFHOME")
            if not cls._get_dependency_root(var)
        ]
        if not missing:
            return None
        origin = get_sysmgr().environment.env_origin
        them = "it" if len(missing) == 1 else "them"
        return (
            f"Cannot build ParallelIO: {' and '.join(missing)} not set. "
            f"Set {them} in the env of {origin}, or export {them} in the shell, "
            "pointing at a PnetCDF (and netCDF) built with that toolchain's own "
            "compiler and MPI. ROMS links PnetCDF whenever ParallelIO is "
            "enabled; to run without ParallelIO, set `partitioning.use_pio: "
            "false` in the blueprint."
        )

    def check_dependencies(self) -> None:
        """Check that the libraries ParallelIO builds against are configured.

        Raises
        ------
        OSError
            If NETCDFHOME or PNETCDFHOME is not set (see `dependency_problem`).
        """
        if problem := self.dependency_problem():
            raise OSError(problem)

    def _configure(self) -> None:
        """Configure the PIO codebase on the local machine.

        This method builds the PIO C and Fortran libraries with CMake and adds
        necessary variables to the environment.

        Raises
        ------
        OSError
            If NETCDFHOME or PNETCDFHOME are not set (see `check_dependencies`,
            which `ROMSSimulation.setup` calls earlier, before anything is built).
        """
        self._export_env()

        assert self.working_copy is not None  # Has been verified by `configure()``
        pio_root = self.working_copy.path
        cstar_sysmgr = get_sysmgr()

        self.check_dependencies()
        netcdf_home = self._get_dependency_root("NETCDFHOME")
        pnetcdf_home = self._get_dependency_root("PNETCDFHOME")

        mpi_home = self._get_dependency_root("MPIHOME")
        mpicc, mpifc = "mpicc", "mpif90"
        if mpi_home and (Path(mpi_home) / "bin/mpicc").exists():
            mpicc = str(Path(mpi_home) / "bin/mpicc")
        if mpi_home and (Path(mpi_home) / "bin/mpif90").exists():
            mpifc = str(Path(mpi_home) / "bin/mpif90")

        # On macOS, CMake finishes static archives with Apple-style ranlib flags
        # (`-c`) but pairs conda's clang with llvm-ranlib, which rejects them.
        # Pin CMAKE_RANLIB to the `ranlib` on PATH (cctools in a conda env,
        # Apple's outside one), which accepts those flags.
        ranlib_clause = ""
        if cstar_sysmgr.name.startswith("darwin"):
            ranlib = shutil.which("ranlib")
            if ranlib:
                ranlib_clause = f"-DCMAKE_RANLIB:FILEPATH={ranlib} "

        # Configure. The build directory must be named `build` and the library must
        # not be installed elsewhere: ROMS' Makedefs.inc hardcodes both.
        #
        # pio2_7_0 ships no FindNetCDF.cmake: find_package(NetCDF) resolves via
        # CONFIG mode / pkg-config, and PnetCDF via `pnetcdf-config` on PATH — the
        # NetCDF_*_PATH/PnetCDF_PATH cache variables are never read. Pin
        # CMAKE_PREFIX_PATH and PKG_CONFIG_PATH to NETCDFHOME/PNETCDFHOME so PIO
        # cannot latch onto an unrelated netCDF (e.g. a conda env's): PIO compiles
        # in calls to whatever nc_* API the netcdf_meta.h it sees advertises, and
        # ROMS links $(NETCDFHOME)'s libnetcdf — a mismatch surfaces as undefined
        # nc_* references (e.g. nc_inq_filter_avail) at ROMS link time.
        netcdf_pkgconfig = Path(t.cast("str", netcdf_home)) / "lib/pkgconfig"
        pnetcdf_pkgconfig = Path(t.cast("str", pnetcdf_home)) / "lib/pkgconfig"
        _run_cmd(
            f'PKG_CONFIG_PATH="{netcdf_pkgconfig}:{pnetcdf_pkgconfig}:${{PKG_CONFIG_PATH:-}}" '
            "cmake -S . -B build "
            f"-DCMAKE_C_COMPILER={mpicc} "
            f"-DCMAKE_Fortran_COMPILER={mpifc} "
            f"-DCMAKE_PREFIX_PATH='{netcdf_home};{pnetcdf_home}' "
            f"{ranlib_clause}"
            # Preseeding HAVE_PAR_FILTERS skips PIO's filter feature test, which
            # keys off netcdf_meta.h's NC_HAS_PAR_FILTERS. That macro appears in
            # netcdf-c 4.7.4 but the inquiry API PIO then compiles against
            # (nc_inq_var_filter_ids: 4.8+, nc_inq_filter_avail: 4.9+) does not,
            # leaving undefined references at ROMS link time. ROMS never calls
            # the gated PIO filter/quantize wrappers, so disable them everywhere.
            "-DHAVE_PAR_FILTERS=FALSE "
            "-DPIO_ENABLE_TIMING=OFF "
            "-DPIO_ENABLE_TESTS=OFF "
            "-DPIO_ENABLE_EXAMPLES=OFF "
            "-DPIO_ENABLE_DOC=OFF "
            "-DBUILD_SHARED_LIBS=OFF",
            cwd=pio_root,
            msg_pre="Configuring ParallelIO...",
            msg_err="Error when configuring ParallelIO.",
            raise_on_error=True,
        )

        # Compile
        _run_cmd(
            "cmake --build build --parallel 4",
            cwd=pio_root,
            msg_pre="Compiling ParallelIO...",
            msg_post=f"ParallelIO successfully installed at {pio_root}",
            msg_err="Error when compiling ParallelIO.",
            raise_on_error=True,
        )

    def _is_built_at(self, root: Path) -> bool:
        """Confirm PIO's C and Fortran libraries exist in the in-tree build directory."""
        return all(
            (root / lib).exists()
            for lib in ("build/src/clib/libpioc.a", "build/src/flib/libpiof.a")
        )
