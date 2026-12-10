import os
from pathlib import Path
from typing import Final

from cstar.base.external_codebase import ExternalCodeBase
from cstar.base.utils import _run_cmd
from cstar.roms.build_verification import (
    assert_single_toolchain_stack,
    explicit_mpi_wrapper,
    rpath_link_flags,
)
from cstar.system.manager import get_sysmgr

RUNTIME_TOOLS: Final[tuple[str, ...]] = ("ncjoin", "extract_data_join")
"""The Tools-Roms programs C-Star runs after the model, to join its partitioned
output (`_ncjoin_wildcard` and `_extract_data_join_wildcard` in
`cstar.roms.simulation`)."""

TOOLS_ROMS_DIR_NAME: Final[str] = "Tools-Roms"
"""The directory of the ROMS checkout that holds `RUNTIME_TOOLS` once it is
configured."""

ADOPTED_TOOLS_DIR_NAME: Final[str] = "tools"
"""The directory of a build directory that holds a copy of `RUNTIME_TOOLS`, for a
step that adopted its executable instead of configuring a ROMS checkout."""


def put_tools_on_path(tools_dir: Path) -> None:
    """Prepend the Tools-Roms directory to ``PATH``, unless it is already first.

    Parameters
    ----------
    tools_dir : Path
        The Tools-Roms directory.
    """
    path = os.environ.get("PATH", "")
    if path.split(os.pathsep)[0] != str(tools_dir):
        os.environ["PATH"] = os.pathsep.join(filter(None, [str(tools_dir), path]))


class ROMSExternalCodeBase(ExternalCodeBase):
    """An implementation of the ExternalCodeBase class for the UCLA Regional Ocean
    Modeling System.

    This subclass sets unique values for ExternalCodeBase properties specific to ROMS, and overrides
    the get() method to compile ROMS-specific libraries.

    Methods:
    --------
    get()
        overrides ExternalCodeBase.get() to clone the UCLA ROMS repository, set environment, and compile libraries
    """

    @property
    def _default_source_repo(self) -> str:
        return "https://github.com/CWorthy-ocean/ucla-roms.git"

    @property
    def _default_checkout_target(self) -> str:
        return "main"

    @property
    def root_env_var(self) -> str:
        return "ROMS_ROOT"

    def _export_env(self) -> None:
        """Set ROMS_ROOT and prepend Tools-Roms to PATH."""
        super()._export_env()
        assert self.working_copy is not None  # verified by ExternalCodeBase._export_env
        roms_root = self.working_copy.path

        put_tools_on_path(roms_root / TOOLS_ROMS_DIR_NAME)

    def _configure(self) -> None:
        self._export_env()
        assert self.working_copy is not None  # verified by ExternalCodeBase.configure()
        roms_root = self.working_copy.path

        cstar_sysmgr = get_sysmgr()

        # Compile Tools-Roms
        mpi_wrapper = explicit_mpi_wrapper()
        assert_single_toolchain_stack(mpi_wrapper)
        wrapper_clause = (
            f"MPI_WRAPPER={mpi_wrapper} " if mpi_wrapper is not None else ""
        )
        rpath_flags = rpath_link_flags()
        rpath_clause = f"USER_LDFLAGS='{rpath_flags}' " if rpath_flags else ""

        _run_cmd(
            f"make {wrapper_clause}{rpath_clause}COMPILER={cstar_sysmgr.environment.compiler}",
            cwd=roms_root / TOOLS_ROMS_DIR_NAME,
            msg_pre="Compiling Tools-Roms package for UCLA ROMS...",
            msg_post="Compiled Tools-Roms",
            msg_err="Error when compiling Tools-Roms.",
            raise_on_error=True,
        )

    def _is_built_at(self, root: Path) -> bool:
        # Check fundamental Tools-Roms programs compiled
        return (root / "Tools-Roms/mpc").exists()
