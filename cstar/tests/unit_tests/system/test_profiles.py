import os
from collections.abc import Generator
from dataclasses import replace
from typing import ClassVar
from unittest import mock
from unittest.mock import patch

import pytest

from cstar.base.exceptions import CstarError
from cstar.system.environment import CStarEnvironment, LmodEnvSettings
from cstar.system.manager import (
    CStarSystemManager,
    SystemContext,
    SystemSelection,
    SystemSource,
    registered_context,
)
from cstar.system.scheduler import Scheduler
from cstar.system.toolchain import Toolchain, ToolchainName

CPU_ENV = {
    "NETCDFHOME": "/cpu/netcdf/",
    "PNETCDFHOME": "/cpu/pnetcdf/",
    "PATH": "${PATH}:/cpu/netcdf/bin",
    "LIBRARY_PATH": "/cpu/netcdf/lib",
}
GPU_ENV = {
    "NETCDFHOME": "/gpu/netcdf/",
    "PATH": "${PATH}:/gpu/netcdf/bin",
    "LIBRARY_PATH": "/gpu/netcdf/lib",
    "MPICH_GPU_SUPPORT_ENABLED": "1",
}
BASE_PATH = "/usr/bin:/bin"


@pytest.fixture
def toolchains() -> dict[ToolchainName, Toolchain]:
    """The CPU and GPU toolchains of the fake system, each loading one module."""
    return {
        "cpu": Toolchain(
            compiler="gnu", mpi_prefix="mpirun", modules=("gcc",), env=CPU_ENV
        ),
        "gpu": Toolchain(
            compiler="gnu",
            mpi_prefix="mpirun",
            profile="gpu",
            modules=("gcc",),
            env=GPU_ENV,
        ),
    }


@pytest.fixture
def fake_context(
    toolchains: dict[ToolchainName, Toolchain],
) -> type[SystemContext]:
    """A system context with CPU and GPU toolchains read from `toolchains` when asked."""

    class FakeContext(SystemContext):
        name: ClassVar[str] = "perlmutter"
        compiler: ClassVar[str] = "gnu"
        mpi_prefix: ClassVar[str] = "mpirun"

        @classmethod
        def create_scheduler(cls) -> Scheduler | None:
            return None

        @classmethod
        def toolchain(cls, name: ToolchainName) -> Toolchain:
            return toolchains[name]

    return FakeContext


@pytest.fixture
def lmod_calls() -> Generator[mock.Mock, None, None]:
    """Mock the call into Lmod, and the process environment around it."""
    env = {
        LmodEnvSettings.variable("SYSTEM_NAME"): "Perlmutter",
        "PATH": BASE_PATH,
        "LIBRARY_PATH": "/base/lib",
    }
    with (
        patch.dict(os.environ, env, clear=True),
        mock.patch.object(CStarEnvironment, "uses_lmod", True),
        mock.patch.object(CStarEnvironment, "_call_lmod") as call_lmod,
    ):
        yield call_lmod


@pytest.fixture
def manager(
    fake_context: type[SystemContext], lmod_calls: mock.Mock
) -> Generator[CStarSystemManager, None, None]:
    """A manager over the fake system, with the CPU profile active."""
    selection = SystemSelection(fake_context, SystemSource.DETECTED)
    with mock.patch("cstar.system.manager.select_system", return_value=selection):
        yield CStarSystemManager()


def make_environment(profile: str = "") -> CStarEnvironment:
    """Build an environment from the modules and env of the CPU toolchain."""
    return CStarEnvironment(
        "perlmutter", "mpirun", "gnu", profile=profile, modules=["gcc"], env=CPU_ENV
    )


class TestUnload:
    """Tests for `CStarEnvironment.unload`."""

    def test_restores_prior_value_and_removes_new_keys(
        self, lmod_calls: mock.Mock
    ) -> None:
        """Verify unload restores what existed and removes what the env added."""
        os.environ["NETCDFHOME"] = "/before/"
        env = make_environment()

        assert os.environ["NETCDFHOME"] == "/cpu/netcdf/"
        assert "PNETCDFHOME" in os.environ

        env.unload()

        assert os.environ["NETCDFHOME"] == "/before/"
        assert os.environ["PATH"] == BASE_PATH
        assert os.environ["LIBRARY_PATH"] == "/base/lib"
        assert "PNETCDFHOME" not in os.environ

    def test_is_safe_to_call_twice(self, lmod_calls: mock.Mock) -> None:
        """Verify a second unload neither fails nor undoes later changes."""
        env = make_environment()
        env.unload()

        os.environ["PNETCDFHOME"] = "/set/later/"
        env.unload()

        assert os.environ["PNETCDFHOME"] == "/set/later/"
        assert os.environ["PATH"] == BASE_PATH

    def test_keeps_loaded_variables_after_unload(self, lmod_calls: mock.Mock) -> None:
        """Verify the record of what was loaded outlives the unload."""
        env = make_environment()
        env.unload()

        assert env.environment_variables["NETCDFHOME"] == "/cpu/netcdf/"

    def test_load_after_unload_reapplies_the_env(self, lmod_calls: mock.Mock) -> None:
        """Verify a cached profile can be loaded again, modules included."""
        env = make_environment()
        env.unload()
        lmod_calls.reset_mock()
        env.load()

        assert lmod_calls.call_args_list == [
            mock.call("reset"),
            mock.call("load gcc"),
        ]
        assert os.environ["NETCDFHOME"] == "/cpu/netcdf/"
        assert os.environ["PATH"] == f"{BASE_PATH}:/cpu/netcdf/bin"

    def test_load_twice_restores_the_original(self, lmod_calls: mock.Mock) -> None:
        """Verify loading an already loaded profile does not record its own values."""
        env = make_environment()
        env.load()
        env.unload()

        assert os.environ["PATH"] == BASE_PATH
        assert "PNETCDFHOME" not in os.environ


def test_environment_for_carries_compute_node_builds(
    manager: CStarSystemManager, toolchains: dict[ToolchainName, Toolchain]
) -> None:
    """Verify each environment reports its own toolchain's `compute_node_builds`."""
    toolchains["gpu"] = replace(toolchains["gpu"], compute_node_builds=False)

    assert manager.environment.compute_node_builds is True
    assert manager.environment_for("gpu").compute_node_builds is False


class TestProfileSwitching:
    """Tests for switching the active profile of the `CStarSystemManager`."""

    def test_gpu_after_cpu_inherits_nothing_from_cpu(
        self, manager: CStarSystemManager
    ) -> None:
        """Verify the GPU profile leaves no CPU-only variable and builds its own PATH."""
        assert os.environ["PNETCDFHOME"] == "/cpu/pnetcdf/"

        gpu = manager.environment_for("gpu")

        assert gpu.profile == "gpu"
        assert "PNETCDFHOME" not in os.environ
        assert os.environ["NETCDFHOME"] == "/gpu/netcdf/"
        assert os.environ["PATH"] == f"{BASE_PATH}:/gpu/netcdf/bin"
        assert os.environ["LIBRARY_PATH"] == "/gpu/netcdf/lib"
        assert os.environ["MPICH_GPU_SUPPORT_ENABLED"] == "1"
        assert "/cpu/" not in os.environ["PATH"]

    def test_switching_back_restores_the_cpu_profile(
        self, manager: CStarSystemManager
    ) -> None:
        """Verify returning to CPU drops the GPU variables and restores the CPU ones."""
        cpu = manager.environment
        manager.environment_for("gpu")

        assert manager.environment_for("cpu") is cpu

        assert "MPICH_GPU_SUPPORT_ENABLED" not in os.environ
        assert os.environ["PNETCDFHOME"] == "/cpu/pnetcdf/"
        assert os.environ["NETCDFHOME"] == "/cpu/netcdf/"
        assert os.environ["PATH"] == f"{BASE_PATH}:/cpu/netcdf/bin"
        assert os.environ["LIBRARY_PATH"] == "/cpu/netcdf/lib"

    def test_repeated_switching_does_not_accumulate_paths(
        self, manager: CStarSystemManager
    ) -> None:
        """Verify many round trips leave the same PATH as one."""
        for _ in range(3):
            manager.environment_for("gpu")
            manager.environment_for("cpu")

        assert os.environ["PATH"] == f"{BASE_PATH}:/cpu/netcdf/bin"

    def test_active_profile_is_returned_without_reloading(
        self, manager: CStarSystemManager, lmod_calls: mock.Mock
    ) -> None:
        """Verify asking for the active profile returns the same object and loads nothing."""
        cpu = manager.environment_for("cpu")
        gpu = manager.environment_for("gpu")
        lmod_calls.reset_mock()

        assert manager.environment_for("gpu") is gpu
        assert manager.environment_for("gpu") is gpu
        assert manager.environment_for("cpu") is cpu

        # only the switch back to cpu loaded modules
        assert lmod_calls.call_args_list == [
            mock.call("reset"),
            mock.call("load gcc"),
        ]
        assert os.environ["PATH"] == f"{BASE_PATH}:/cpu/netcdf/bin"

    def test_a_failed_switch_reloads_the_previous_profile(
        self,
        manager: CStarSystemManager,
        toolchains: dict[ToolchainName, Toolchain],
        lmod_calls: mock.Mock,
    ) -> None:
        """Verify a profile that fails to load leaves the previous one loaded."""
        toolchains["gpu"] = replace(toolchains["gpu"], modules=("nvhpc",))
        cpu = manager.environment

        def lmod(command: str) -> None:
            if command == "load nvhpc":
                raise CstarError("module nvhpc not found")

        lmod_calls.side_effect = lmod

        with pytest.raises(CstarError, match="nvhpc"):
            manager.environment_for("gpu")

        assert manager.environment is cpu
        assert os.environ["PNETCDFHOME"] == "/cpu/pnetcdf/"
        assert os.environ["NETCDFHOME"] == "/cpu/netcdf/"
        assert os.environ["PATH"] == f"{BASE_PATH}:/cpu/netcdf/bin"
        assert "MPICH_GPU_SUPPORT_ENABLED" not in os.environ

    def test_a_failed_reload_keeps_the_original_error(
        self,
        manager: CStarSystemManager,
        toolchains: dict[ToolchainName, Toolchain],
        lmod_calls: mock.Mock,
    ) -> None:
        """Verify the profile's own failure, not the reload's, reaches the caller."""
        toolchains["gpu"] = replace(toolchains["gpu"], modules=("nvhpc",))

        def lmod(command: str) -> None:
            if command == "load nvhpc":
                raise CstarError("module nvhpc not found")
            if command == "load gcc":
                raise CstarError("module gcc not found")

        lmod_calls.side_effect = lmod

        with pytest.raises(CstarError, match="nvhpc"):
            manager.environment_for("gpu")

    def test_unregistered_toolchain_leaves_the_active_profile(
        self, lmod_calls: mock.Mock
    ) -> None:
        """Verify a refused request does not unload the profile in use."""
        selection = SystemSelection(
            registered_context("linux_x86_64"), SystemSource.DETECTED
        )
        with (
            mock.patch("cstar.system.manager.select_system", return_value=selection),
            mock.patch.object(CStarEnvironment, "_load_env", return_value={}),
            mock.patch.object(CStarEnvironment, "uses_lmod", False),
        ):
            manager = CStarSystemManager()
            cpu = manager.environment
            with pytest.raises(CstarError):
                manager.environment_for("gpu")

            assert manager.environment_for("cpu") is cpu
