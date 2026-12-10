"""Unit tests for `cstar.roms.build_verification`."""

import os
from pathlib import Path
from unittest import mock

import pytest

from cstar.base.env import ENV_CSTAR_DISABLE_BUILD_VERIFICATION, FLAG_OFF, FLAG_ON
from cstar.roms.build_verification import (
    DECLARED_PREFIX_VARS,
    _wrapper_version,
    assert_single_toolchain_stack,
    compiler_version,
    conda_env_prefix_problem,
    explicit_mpi_wrapper,
    resolved_mpi_wrapper,
    rpath_link_flags,
    verify_roms_linkage,
)


@pytest.fixture(autouse=True)
def _build_verification_enabled():
    """Pin the disable-flag off for every test in this module.

    `mock.patch.dict` only adds/overrides keys, so a developer's shell already
    having this variable set would otherwise silently neuter these tests.
    """
    with mock.patch.dict(os.environ, {ENV_CSTAR_DISABLE_BUILD_VERIFICATION: FLAG_OFF}):
        yield


@pytest.fixture(autouse=True)
def _no_ambient_prefix_vars(monkeypatch: pytest.MonkeyPatch) -> None:
    """Clear the prefix variables a bundled conda system may have exported into
    `os.environ`, which the Lmod prefix check also reads.
    """
    for var in DECLARED_PREFIX_VARS:
        monkeypatch.delenv(var, raising=False)


def _fake_sysmgr(
    environment_variables: dict[str, str] | None = None,
    compiler: str = "gnu",
    uses_lmod: bool = False,
    env_origin: str = "the cpu toolchain in /fake/systems/system.yaml",
) -> mock.MagicMock:
    """Build a fake `CStarSystemManager` for use with `get_sysmgr` patches."""
    sysmgr = mock.MagicMock()
    sysmgr.environment.environment_variables = environment_variables or {}
    sysmgr.environment.compiler = compiler
    sysmgr.environment.uses_lmod = uses_lmod
    sysmgr.environment.env_origin = env_origin
    return sysmgr


class TestRpathLinkFlags:
    """Tests for `rpath_link_flags`."""

    def test_returns_flags_from_declared_ld_run_path(self):
        env_vars = {"LD_RUN_PATH": "/apps/netcdff/lib:/apps/netcdf/lib"}
        sysmgr = _fake_sysmgr(environment_variables=env_vars)

        with (
            mock.patch("cstar.roms.build_verification.sys.platform", "linux"),
            mock.patch("cstar.roms.build_verification.get_sysmgr", return_value=sysmgr),
        ):
            assert rpath_link_flags() == (
                "-Wl,-rpath,/apps/netcdff/lib -Wl,-rpath,/apps/netcdf/lib"
            )

    def test_returns_none_on_non_linux(self):
        env_vars = {"LD_RUN_PATH": "/apps/netcdff/lib"}
        sysmgr = _fake_sysmgr(environment_variables=env_vars)

        with (
            mock.patch("cstar.roms.build_verification.sys.platform", "darwin"),
            mock.patch("cstar.roms.build_verification.get_sysmgr", return_value=sysmgr),
        ):
            assert rpath_link_flags() is None

    def test_returns_none_when_ld_run_path_not_declared(self):
        sysmgr = _fake_sysmgr(environment_variables={})

        with (
            mock.patch("cstar.roms.build_verification.sys.platform", "linux"),
            mock.patch("cstar.roms.build_verification.get_sysmgr", return_value=sysmgr),
        ):
            assert rpath_link_flags() is None

    def test_returns_none_when_ld_run_path_empty(self):
        sysmgr = _fake_sysmgr(environment_variables={"LD_RUN_PATH": ":"})

        with (
            mock.patch("cstar.roms.build_verification.sys.platform", "linux"),
            mock.patch("cstar.roms.build_verification.get_sysmgr", return_value=sysmgr),
        ):
            assert rpath_link_flags() is None


class TestExplicitMpiWrapper:
    """Tests for `explicit_mpi_wrapper`."""

    def test_returns_path_when_gnu_and_file_exists(self, tmp_path: Path):
        mpi_home = tmp_path / "mpi"
        (mpi_home / "bin").mkdir(parents=True)
        mpifort = mpi_home / "bin" / "mpifort"
        mpifort.touch()

        sysmgr = _fake_sysmgr(
            environment_variables={"MPIHOME": str(mpi_home)}, compiler="gnu"
        )
        with mock.patch(
            "cstar.roms.build_verification.get_sysmgr", return_value=sysmgr
        ):
            assert explicit_mpi_wrapper() == str(mpifort)

    def test_returns_none_when_file_missing(self, tmp_path: Path):
        mpi_home = tmp_path / "mpi"
        mpi_home.mkdir()

        sysmgr = _fake_sysmgr(
            environment_variables={"MPIHOME": str(mpi_home)}, compiler="gnu"
        )
        with mock.patch(
            "cstar.roms.build_verification.get_sysmgr", return_value=sysmgr
        ):
            assert explicit_mpi_wrapper() is None

    def test_returns_none_when_not_gnu(self, tmp_path: Path):
        mpi_home = tmp_path / "mpi"
        (mpi_home / "bin").mkdir(parents=True)
        (mpi_home / "bin" / "mpifort").touch()

        sysmgr = _fake_sysmgr(
            environment_variables={"MPIHOME": str(mpi_home)}, compiler="intel"
        )
        with mock.patch(
            "cstar.roms.build_verification.get_sysmgr", return_value=sysmgr
        ):
            assert explicit_mpi_wrapper() is None

    def test_returns_none_when_mpihome_unset(self):
        sysmgr = _fake_sysmgr(environment_variables={}, compiler="gnu")
        with (
            mock.patch("cstar.roms.build_verification.get_sysmgr", return_value=sysmgr),
            mock.patch.dict(os.environ, {"MPIHOME": ""}),
        ):
            assert explicit_mpi_wrapper() is None


class TestAssertSingleToolchainStack:
    """Tests for `assert_single_toolchain_stack`."""

    @pytest.mark.parametrize(
        "var", ["MPIHOME", "NETCDFHOME", "NETCDFFHOME", "PNETCDFHOME"]
    )
    def test_empty_declared_var_raises(self, var: str):
        env_vars = {var: "   "}
        sysmgr = _fake_sysmgr(environment_variables=env_vars)
        with (
            mock.patch("cstar.roms.build_verification.get_sysmgr", return_value=sysmgr),
            pytest.raises(OSError, match=var),
        ):
            assert_single_toolchain_stack(None)

    def test_missing_nf_config_raises(self):
        sysmgr = _fake_sysmgr()

        def which_side_effect(name: str) -> str | None:
            return "/usr/bin/nc-config" if name == "nc-config" else None

        with (
            mock.patch("cstar.roms.build_verification.get_sysmgr", return_value=sysmgr),
            mock.patch(
                "cstar.roms.build_verification.shutil.which",
                side_effect=which_side_effect,
            ),
            pytest.raises(OSError, match="nf-config"),
        ):
            assert_single_toolchain_stack(None)

    def test_explicit_wrapper_that_does_not_exist_raises(self, tmp_path: Path):
        sysmgr = _fake_sysmgr()
        missing_wrapper = str(tmp_path / "does-not-exist" / "mpifort")

        with (
            mock.patch("cstar.roms.build_verification.get_sysmgr", return_value=sysmgr),
            mock.patch(
                "cstar.roms.build_verification.shutil.which",
                return_value="/usr/bin/nc-config",
            ),
            pytest.raises(OSError, match="does not exist"),
        ):
            assert_single_toolchain_stack(missing_wrapper)

    def test_lmod_conda_shadowing_raises(self, tmp_path: Path, monkeypatch):
        conda_prefix = tmp_path / "conda"
        (conda_prefix / "bin").mkdir(parents=True)
        shadowed_tool = conda_prefix / "bin" / "nf-config"
        shadowed_tool.touch()

        monkeypatch.setenv("CONDA_PREFIX", str(conda_prefix))

        sysmgr = _fake_sysmgr(uses_lmod=True)

        def which_side_effect(name: str) -> str | None:
            if name == "nf-config":
                return str(shadowed_tool)
            if name == "nc-config":
                return "/opt/modules/netcdf/bin/nc-config"
            return "/opt/modules/mpi/bin/mpifort"

        with (
            mock.patch("cstar.roms.build_verification.get_sysmgr", return_value=sysmgr),
            mock.patch(
                "cstar.roms.build_verification.shutil.which",
                side_effect=which_side_effect,
            ),
            pytest.raises(OSError, match="conda deactivate"),
        ):
            assert_single_toolchain_stack(None)

    def test_lmod_happy_path_passes(self, monkeypatch):
        conda_prefix = "/some/conda/env"
        monkeypatch.setenv("CONDA_PREFIX", conda_prefix)

        sysmgr = _fake_sysmgr(uses_lmod=True)

        def which_side_effect(name: str) -> str | None:
            return f"/opt/modules/bin/{name}"

        with (
            mock.patch("cstar.roms.build_verification.get_sysmgr", return_value=sysmgr),
            mock.patch(
                "cstar.roms.build_verification.shutil.which",
                side_effect=which_side_effect,
            ),
        ):
            assert_single_toolchain_stack(None)

    def test_conda_system_tool_outside_conda_raises(self, tmp_path: Path, monkeypatch):
        conda_prefix = tmp_path / "conda"
        (conda_prefix / "bin").mkdir(parents=True)
        monkeypatch.setenv("CONDA_PREFIX", str(conda_prefix))

        sysmgr = _fake_sysmgr(uses_lmod=False)

        def which_side_effect(name: str) -> str | None:
            if name == "nf-config":
                return "/usr/bin/nf-config"  # outside conda
            if name == "nc-config":
                return str(conda_prefix / "bin" / "nc-config")
            return str(conda_prefix / "bin" / "mpifort")

        with (
            mock.patch("cstar.roms.build_verification.get_sysmgr", return_value=sysmgr),
            mock.patch(
                "cstar.roms.build_verification.shutil.which",
                side_effect=which_side_effect,
            ),
            pytest.raises(OSError, match="mixed-linkage"),
        ):
            assert_single_toolchain_stack(None)

    def test_conda_system_happy_path_passes(self, tmp_path: Path, monkeypatch):
        conda_prefix = tmp_path / "conda"
        (conda_prefix / "bin").mkdir(parents=True)
        monkeypatch.setenv("CONDA_PREFIX", str(conda_prefix))

        sysmgr = _fake_sysmgr(uses_lmod=False)

        def which_side_effect(name: str) -> str | None:
            return str(conda_prefix / "bin" / name)

        with (
            mock.patch("cstar.roms.build_verification.get_sysmgr", return_value=sysmgr),
            mock.patch(
                "cstar.roms.build_verification.shutil.which",
                side_effect=which_side_effect,
            ),
        ):
            assert_single_toolchain_stack(None)

    def test_no_conda_prefix_non_lmod_passes(self, monkeypatch):
        monkeypatch.delenv("CONDA_PREFIX", raising=False)
        sysmgr = _fake_sysmgr(uses_lmod=False)

        def which_side_effect(name: str) -> str | None:
            return f"/usr/local/bin/{name}"

        with (
            mock.patch("cstar.roms.build_verification.get_sysmgr", return_value=sysmgr),
            mock.patch(
                "cstar.roms.build_verification.shutil.which",
                side_effect=which_side_effect,
            ),
        ):
            assert_single_toolchain_stack(None)


def _which_in_modules(name: str) -> str:
    return f"/opt/modules/bin/{name}"


class TestCondaEnvPrefixProblem:
    """Tests for `conda_env_prefix_problem`."""

    def test_empty_without_conda_prefix(self, monkeypatch):
        monkeypatch.delenv("CONDA_PREFIX", raising=False)
        assert conda_env_prefix_problem({"PNETCDFHOME": "/some/conda/env"}) == ""

    def test_unset_and_blank_values_ignored(self, tmp_path: Path, monkeypatch):
        monkeypatch.setenv("CONDA_PREFIX", str(tmp_path))
        assert conda_env_prefix_problem({"NETCDFHOME": "  ", "PNETCDFHOME": ""}) == ""

    def test_names_every_offender(self, tmp_path: Path, monkeypatch):
        monkeypatch.setenv("CONDA_PREFIX", str(tmp_path))
        problem = conda_env_prefix_problem(
            {
                "MPIHOME": str(tmp_path),
                "NETCDFHOME": "/opt/modules/netcdf",
                "PNETCDFHOME": str(tmp_path / "lib"),
            }
        )
        assert f"MPIHOME={tmp_path}" in problem
        assert "PNETCDFHOME=" in problem
        assert "NETCDFHOME=/opt" not in problem
        assert "mpi_f08.mod" in problem
        assert " point inside" in problem

    def test_only_offenders_from_the_shell_are_named_as_such(
        self, tmp_path: Path, monkeypatch
    ):
        """A shell-set variable that is not inside the env is not blamed, even when
        its name is part of an offender's (NETCDFHOME in PNETCDFHOME).
        """
        monkeypatch.setenv("CONDA_PREFIX", str(tmp_path))
        monkeypatch.setenv("NETCDFHOME", "/opt/modules/netcdf")
        problem = conda_env_prefix_problem({"PNETCDFHOME": str(tmp_path)})
        assert f"PNETCDFHOME={tmp_path} points inside" in problem
        assert "came from your shell" not in problem

    def test_toolchain_value_wins_over_the_shell(self, tmp_path: Path, monkeypatch):
        """The toolchain's value is the one the build uses; the shell's only fills
        in a variable the toolchain does not set.
        """
        monkeypatch.setenv("CONDA_PREFIX", str(tmp_path))
        monkeypatch.setenv("PNETCDFHOME", str(tmp_path))
        assert conda_env_prefix_problem({"PNETCDFHOME": "/opt/modules/pnetcdf"}) == ""
        problem = conda_env_prefix_problem({})
        assert "PNETCDFHOME came from your shell" in problem


class TestPrefixVarsInsideConda:
    """Tests for the `assert_single_toolchain_stack` prefix-in-conda refusal."""

    def _run(self, sysmgr: mock.MagicMock) -> None:
        with (
            mock.patch("cstar.roms.build_verification.get_sysmgr", return_value=sysmgr),
            mock.patch(
                "cstar.roms.build_verification.shutil.which",
                side_effect=_which_in_modules,
            ),
        ):
            assert_single_toolchain_stack(None)

    def test_lmod_system_env_prefix_inside_conda_raises(
        self, tmp_path: Path, monkeypatch
    ):
        monkeypatch.setenv("CONDA_PREFIX", str(tmp_path))
        sysmgr = _fake_sysmgr(
            environment_variables={"PNETCDFHOME": str(tmp_path)}, uses_lmod=True
        )
        with pytest.raises(OSError, match="PNETCDFHOME") as excinfo:
            self._run(sysmgr)
        assert "mpi_f08.mod" in str(excinfo.value)
        assert "conda" in str(excinfo.value)
        assert "from your shell" not in str(excinfo.value)

    def test_lmod_shell_prefix_inside_conda_raises(self, tmp_path: Path, monkeypatch):
        monkeypatch.setenv("CONDA_PREFIX", str(tmp_path))
        monkeypatch.setenv("PNETCDFHOME", str(tmp_path))
        sysmgr = _fake_sysmgr(uses_lmod=True)
        with pytest.raises(OSError, match="PNETCDFHOME") as excinfo:
            self._run(sysmgr)
        assert "PNETCDFHOME came from your shell" in str(excinfo.value)

    def test_lmod_symlink_into_conda_raises(self, tmp_path: Path, monkeypatch):
        conda = tmp_path / "conda"
        conda.mkdir()
        link = tmp_path / "link"
        link.symlink_to(conda)
        monkeypatch.setenv("CONDA_PREFIX", str(conda))
        sysmgr = _fake_sysmgr(
            environment_variables={"NETCDFHOME": str(link)}, uses_lmod=True
        )
        with pytest.raises(OSError, match="NETCDFHOME"):
            self._run(sysmgr)

    def test_lmod_prefixes_outside_conda_pass(self, tmp_path: Path, monkeypatch):
        monkeypatch.setenv("CONDA_PREFIX", str(tmp_path / "conda"))
        sysmgr = _fake_sysmgr(
            environment_variables={
                var: f"/opt/modules/{var.lower()}" for var in DECLARED_PREFIX_VARS
            },
            uses_lmod=True,
        )
        self._run(sysmgr)

    def test_conda_system_prefixes_inside_conda_pass(self, tmp_path: Path, monkeypatch):
        monkeypatch.setenv("CONDA_PREFIX", str(tmp_path))
        sysmgr = _fake_sysmgr(
            environment_variables={var: str(tmp_path) for var in DECLARED_PREFIX_VARS},
            uses_lmod=False,
        )
        with (
            mock.patch("cstar.roms.build_verification.get_sysmgr", return_value=sysmgr),
            mock.patch(
                "cstar.roms.build_verification.shutil.which",
                side_effect=lambda name: str(tmp_path / "bin" / name),
            ),
        ):
            assert_single_toolchain_stack(None)


class TestVerifyRomsLinkageLinux:
    """Tests for `verify_roms_linkage` on Linux."""

    def test_ldd_unavailable_warns_and_skips(self, tmp_path: Path, caplog):
        exe = tmp_path / "roms"
        exe.touch()
        sysmgr = _fake_sysmgr(environment_variables={})

        with (
            mock.patch("cstar.roms.build_verification.sys.platform", "linux"),
            mock.patch("cstar.roms.build_verification.get_sysmgr", return_value=sysmgr),
            mock.patch("cstar.roms.build_verification.shutil.which", return_value=None),
            mock.patch("cstar.roms.build_verification._run_cmd") as mock_run_cmd,
        ):
            verify_roms_linkage(exe)

        mock_run_cmd.assert_not_called()

    def test_ldd_not_found_raises(self, tmp_path: Path):
        exe = tmp_path / "roms"
        exe.touch()
        sysmgr = _fake_sysmgr(environment_variables={})

        ldd_output = "\tlibnetcdf.so.19 => not found"

        with (
            mock.patch("cstar.roms.build_verification.sys.platform", "linux"),
            mock.patch("cstar.roms.build_verification.get_sysmgr", return_value=sysmgr),
            mock.patch(
                "cstar.roms.build_verification.shutil.which",
                return_value="/usr/bin/ldd",
            ),
            mock.patch(
                "cstar.roms.build_verification._run_cmd", return_value=ldd_output
            ),
            pytest.raises(RuntimeError, match="unresolved linkage"),
        ):
            verify_roms_linkage(exe)

    def test_ldd_conda_path_raises(self, tmp_path: Path, monkeypatch):
        exe = tmp_path / "roms"
        exe.touch()
        conda_prefix = tmp_path / "conda"
        (conda_prefix / "lib").mkdir(parents=True)
        conda_lib = conda_prefix / "lib" / "libnetcdf.so.19"
        conda_lib.touch()
        monkeypatch.setenv("CONDA_PREFIX", str(conda_prefix))

        sysmgr = _fake_sysmgr(environment_variables={}, uses_lmod=True)
        ldd_output = f"\tlibnetcdf.so.19 => {conda_lib} (0x00007f0000000000)"

        with (
            mock.patch("cstar.roms.build_verification.sys.platform", "linux"),
            mock.patch("cstar.roms.build_verification.get_sysmgr", return_value=sysmgr),
            mock.patch(
                "cstar.roms.build_verification.shutil.which",
                return_value="/usr/bin/ldd",
            ),
            mock.patch(
                "cstar.roms.build_verification._run_cmd", return_value=ldd_output
            ),
            pytest.raises(RuntimeError, match="active conda environment"),
        ):
            verify_roms_linkage(exe)

    def test_ldd_conda_path_passes_on_conda_system(self, tmp_path: Path, monkeypatch):
        """On a conda-based (non-Lmod) system the build should link the active
        env's libraries, so conda-resolved libraries must not raise.
        """
        exe = tmp_path / "roms"
        exe.touch()
        conda_prefix = tmp_path / "conda"
        (conda_prefix / "lib").mkdir(parents=True)
        conda_lib = conda_prefix / "lib" / "libnetcdf.so.19"
        conda_lib.touch()
        monkeypatch.setenv("CONDA_PREFIX", str(conda_prefix))

        sysmgr = _fake_sysmgr(environment_variables={}, uses_lmod=False)
        ldd_output = f"\tlibnetcdf.so.19 => {conda_lib} (0x00007f0000000000)"

        with (
            mock.patch("cstar.roms.build_verification.sys.platform", "linux"),
            mock.patch("cstar.roms.build_verification.get_sysmgr", return_value=sysmgr),
            mock.patch(
                "cstar.roms.build_verification.shutil.which",
                return_value="/usr/bin/ldd",
            ),
            mock.patch(
                "cstar.roms.build_verification._run_cmd", return_value=ldd_output
            ),
        ):
            verify_roms_linkage(exe)

    def test_ldd_module_stack_path_passes(self, tmp_path: Path, monkeypatch):
        """A library resolving outside CONDA_PREFIX (the module-stack case)
        should not raise.
        """
        exe = tmp_path / "roms"
        exe.touch()
        conda_prefix = tmp_path / "conda"
        conda_prefix.mkdir()
        module_lib_dir = tmp_path / "modules" / "netcdf" / "lib"
        module_lib_dir.mkdir(parents=True)
        module_lib = module_lib_dir / "libnetcdf.so.19"
        module_lib.touch()
        monkeypatch.setenv("CONDA_PREFIX", str(conda_prefix))

        sysmgr = _fake_sysmgr(environment_variables={})
        ldd_output = f"\tlibnetcdf.so.19 => {module_lib} (0x00007f0000000000)"

        with (
            mock.patch("cstar.roms.build_verification.sys.platform", "linux"),
            mock.patch("cstar.roms.build_verification.get_sysmgr", return_value=sysmgr),
            mock.patch(
                "cstar.roms.build_verification.shutil.which",
                return_value="/usr/bin/ldd",
            ),
            mock.patch(
                "cstar.roms.build_verification._run_cmd", return_value=ldd_output
            ),
        ):
            verify_roms_linkage(exe)

    def test_runpath_present_passes(self, tmp_path: Path):
        exe = tmp_path / "roms"
        exe.touch()
        netcdff_home = tmp_path / "netcdff"

        env_vars = {"LD_RUN_PATH": "somepath", "NETCDFFHOME": str(netcdff_home)}
        sysmgr = _fake_sysmgr(environment_variables=env_vars)

        readelf_output = (
            " 0x000000000000001d (RUNPATH)            "
            f"Library runpath: [{netcdff_home}/lib:/other/lib]"
        )

        def run_cmd_side_effect(cmd: str, **kwargs):
            if cmd.startswith("ldd"):
                return ""
            return readelf_output

        with (
            mock.patch("cstar.roms.build_verification.sys.platform", "linux"),
            mock.patch("cstar.roms.build_verification.get_sysmgr", return_value=sysmgr),
            mock.patch(
                "cstar.roms.build_verification.shutil.which",
                return_value="/usr/bin/tool",
            ),
            mock.patch(
                "cstar.roms.build_verification._run_cmd",
                side_effect=run_cmd_side_effect,
            ),
        ):
            verify_roms_linkage(exe)

    def test_runpath_missing_raises(self, tmp_path: Path):
        exe = tmp_path / "roms"
        exe.touch()
        netcdff_home = tmp_path / "netcdff"

        env_vars = {"LD_RUN_PATH": "somepath", "NETCDFFHOME": str(netcdff_home)}
        sysmgr = _fake_sysmgr(environment_variables=env_vars)

        readelf_output = (
            " 0x000000000000001d (RUNPATH)            Library runpath: [/other/lib]"
        )

        def run_cmd_side_effect(cmd: str, **kwargs):
            if cmd.startswith("ldd"):
                return ""
            return readelf_output

        with (
            mock.patch("cstar.roms.build_verification.sys.platform", "linux"),
            mock.patch("cstar.roms.build_verification.get_sysmgr", return_value=sysmgr),
            mock.patch(
                "cstar.roms.build_verification.shutil.which",
                return_value="/usr/bin/tool",
            ),
            mock.patch(
                "cstar.roms.build_verification._run_cmd",
                side_effect=run_cmd_side_effect,
            ),
            pytest.raises(RuntimeError, match="not self-locating"),
        ):
            verify_roms_linkage(exe)

    def test_runpath_check_skipped_when_ld_run_path_not_declared(self, tmp_path: Path):
        exe = tmp_path / "roms"
        exe.touch()
        sysmgr = _fake_sysmgr(environment_variables={})

        with (
            mock.patch("cstar.roms.build_verification.sys.platform", "linux"),
            mock.patch("cstar.roms.build_verification.get_sysmgr", return_value=sysmgr),
            mock.patch(
                "cstar.roms.build_verification.shutil.which",
                return_value="/usr/bin/ldd",
            ),
            mock.patch(
                "cstar.roms.build_verification._run_cmd", return_value=""
            ) as mock_run_cmd,
        ):
            verify_roms_linkage(exe)

        # Only the ldd call should have happened; no readelf call.
        assert mock_run_cmd.call_count == 1
        assert mock_run_cmd.call_args_list[0].args[0].startswith("ldd")

    def test_readelf_unavailable_warns_and_skips(self, tmp_path: Path):
        exe = tmp_path / "roms"
        exe.touch()
        env_vars = {"LD_RUN_PATH": "somepath", "NETCDFFHOME": "/some/netcdff"}
        sysmgr = _fake_sysmgr(environment_variables=env_vars)

        def which_side_effect(name: str) -> str | None:
            return "/usr/bin/ldd" if name == "ldd" else None

        with (
            mock.patch("cstar.roms.build_verification.sys.platform", "linux"),
            mock.patch("cstar.roms.build_verification.get_sysmgr", return_value=sysmgr),
            mock.patch(
                "cstar.roms.build_verification.shutil.which",
                side_effect=which_side_effect,
            ),
            mock.patch(
                "cstar.roms.build_verification._run_cmd", return_value=""
            ) as mock_run_cmd,
        ):
            verify_roms_linkage(exe)

        # Only the ldd call should have happened; readelf was skipped.
        assert mock_run_cmd.call_count == 1
        assert mock_run_cmd.call_args_list[0].args[0].startswith("ldd")


class TestVerifyRomsLinkageDarwin:
    """Tests for `verify_roms_linkage` on macOS."""

    def test_no_conda_prefix_skips(self, tmp_path: Path, monkeypatch):
        exe = tmp_path / "roms"
        exe.touch()
        monkeypatch.delenv("CONDA_PREFIX", raising=False)

        with (
            mock.patch("cstar.roms.build_verification.sys.platform", "darwin"),
            mock.patch("cstar.roms.build_verification._run_cmd") as mock_run_cmd,
        ):
            verify_roms_linkage(exe)

        mock_run_cmd.assert_not_called()

    def test_otool_unavailable_skips(self, tmp_path: Path, monkeypatch):
        exe = tmp_path / "roms"
        exe.touch()
        monkeypatch.setenv("CONDA_PREFIX", str(tmp_path))

        with (
            mock.patch("cstar.roms.build_verification.sys.platform", "darwin"),
            mock.patch("cstar.roms.build_verification.shutil.which", return_value=None),
            mock.patch("cstar.roms.build_verification._run_cmd") as mock_run_cmd,
        ):
            verify_roms_linkage(exe)

        mock_run_cmd.assert_not_called()

    def test_offender_raises(self, tmp_path: Path, monkeypatch):
        exe = tmp_path / "roms"
        exe.touch()
        conda_prefix = tmp_path / "conda"
        conda_prefix.mkdir()
        monkeypatch.setenv("CONDA_PREFIX", str(conda_prefix))

        otool_output = (
            f"{exe}:\n"
            f"\t{conda_prefix}/lib/libnetcdf.dylib (compatibility version 1.0.0)\n"
            "\t/opt/homebrew/lib/libmpi.40.dylib (compatibility version 1.0.0)\n"
        )

        with (
            mock.patch("cstar.roms.build_verification.sys.platform", "darwin"),
            mock.patch(
                "cstar.roms.build_verification.shutil.which",
                return_value="/usr/bin/otool",
            ),
            mock.patch(
                "cstar.roms.build_verification._run_cmd", return_value=otool_output
            ),
            pytest.raises(RuntimeError, match="libmpi.40.dylib"),
        ):
            verify_roms_linkage(exe)

    def test_happy_path_passes(self, tmp_path: Path, monkeypatch):
        exe = tmp_path / "roms"
        exe.touch()
        conda_prefix = tmp_path / "conda"
        conda_prefix.mkdir()
        monkeypatch.setenv("CONDA_PREFIX", str(conda_prefix))

        otool_output = (
            f"{exe}:\n"
            f"\t{conda_prefix}/lib/libnetcdf.dylib (compatibility version 1.0.0)\n"
            "\t/usr/lib/libSystem.B.dylib (compatibility version 1.0.0)\n"
            "\t@rpath/libsomething.dylib (compatibility version 1.0.0)\n"
        )

        with (
            mock.patch("cstar.roms.build_verification.sys.platform", "darwin"),
            mock.patch(
                "cstar.roms.build_verification.shutil.which",
                return_value="/usr/bin/otool",
            ),
            mock.patch(
                "cstar.roms.build_verification._run_cmd", return_value=otool_output
            ),
        ):
            verify_roms_linkage(exe)


class TestBuildVerificationDisabled:
    """Tests for the `CSTAR_DISABLE_BUILD_VERIFICATION` escape hatch."""

    def test_assert_single_toolchain_stack_skipped_when_disabled(self, tmp_path: Path):
        # An empty declared prefix var would normally raise `OSError`.
        env_vars = {"MPIHOME": "   "}
        sysmgr = _fake_sysmgr(environment_variables=env_vars)

        with (
            mock.patch.dict(
                os.environ, {ENV_CSTAR_DISABLE_BUILD_VERIFICATION: FLAG_ON}
            ),
            mock.patch("cstar.roms.build_verification.get_sysmgr") as mock_get_sysmgr,
        ):
            mock_get_sysmgr.return_value = sysmgr
            assert_single_toolchain_stack(None)

        mock_get_sysmgr.assert_not_called()

    def test_verify_roms_linkage_skipped_when_disabled(self, tmp_path: Path):
        exe = tmp_path / "roms"
        exe.touch()

        with (
            mock.patch.dict(
                os.environ, {ENV_CSTAR_DISABLE_BUILD_VERIFICATION: FLAG_ON}
            ),
            mock.patch(
                "cstar.roms.build_verification._verify_linkage_linux"
            ) as mock_linux,
            mock.patch(
                "cstar.roms.build_verification._verify_linkage_darwin"
            ) as mock_darwin,
        ):
            verify_roms_linkage(exe)

        mock_linux.assert_not_called()
        mock_darwin.assert_not_called()

    def test_assert_single_toolchain_stack_runs_when_flag_off(self):
        # Covered by the autouse fixture pinning the flag to FLAG_OFF: the
        # empty-prefix-var check still raises normally.
        sysmgr = _fake_sysmgr(environment_variables={"MPIHOME": "   "})
        with (
            mock.patch("cstar.roms.build_verification.get_sysmgr", return_value=sysmgr),
            pytest.raises(OSError, match="MPIHOME"),
        ):
            assert_single_toolchain_stack(None)

    def test_assert_single_toolchain_stack_runs_when_flag_unset(self, monkeypatch):
        monkeypatch.delenv(ENV_CSTAR_DISABLE_BUILD_VERIFICATION, raising=False)
        sysmgr = _fake_sysmgr(environment_variables={"MPIHOME": "   "})
        with (
            mock.patch("cstar.roms.build_verification.get_sysmgr", return_value=sysmgr),
            pytest.raises(OSError, match="MPIHOME"),
        ):
            assert_single_toolchain_stack(None)


class TestResolvedMpiWrapper:
    """Tests for `resolved_mpi_wrapper`."""

    def test_returns_an_existing_explicit_path(self, tmp_path: Path):
        """An explicit wrapper that exists is returned as it is."""
        wrapper = tmp_path / "mpifort"
        wrapper.touch()

        with mock.patch("cstar.roms.build_verification.get_sysmgr"):
            assert resolved_mpi_wrapper(str(wrapper)) == wrapper

    def test_finds_the_first_candidate_on_path(self):
        """Without an explicit path, the first of the compiler's wrappers on PATH."""
        with (
            mock.patch(
                "cstar.roms.build_verification.get_sysmgr",
                return_value=_fake_sysmgr(compiler="gnu"),
            ),
            mock.patch(
                "cstar.roms.build_verification.shutil.which",
                return_value="/usr/bin/mpifort",
            ),
        ):
            assert resolved_mpi_wrapper(None) == Path("/usr/bin/mpifort")

    def test_returns_none_when_nothing_is_found(self, tmp_path: Path):
        """No explicit wrapper and none on PATH is `None`."""
        with (
            mock.patch(
                "cstar.roms.build_verification.get_sysmgr",
                return_value=_fake_sysmgr(),
            ),
            mock.patch("cstar.roms.build_verification.shutil.which", return_value=None),
        ):
            assert resolved_mpi_wrapper(None) is None
            assert resolved_mpi_wrapper(str(tmp_path / "missing")) is None

    def test_ignores_the_disable_flag(self, monkeypatch: pytest.MonkeyPatch):
        """Unlike the toolchain check, resolution runs with verification disabled."""
        monkeypatch.setenv(ENV_CSTAR_DISABLE_BUILD_VERIFICATION, FLAG_ON)
        with (
            mock.patch(
                "cstar.roms.build_verification.get_sysmgr",
                return_value=_fake_sysmgr(),
            ),
            mock.patch(
                "cstar.roms.build_verification.shutil.which",
                return_value="/usr/bin/mpifort",
            ),
        ):
            assert resolved_mpi_wrapper(None) == Path("/usr/bin/mpifort")


class TestCompilerVersion:
    """Tests for `compiler_version`."""

    @pytest.fixture(autouse=True)
    def _fresh_cache(self):
        _wrapper_version.cache_clear()
        yield
        _wrapper_version.cache_clear()

    @staticmethod
    def _script(tmp_path: Path, body: str) -> Path:
        script = tmp_path / "mpifort"
        script.write_text(f"#!/bin/sh\n{body}\n")
        script.chmod(0o755)
        return script

    def test_no_wrapper_is_empty(self):
        """Without a wrapper there is no version."""
        assert compiler_version(None) == ""

    def test_takes_the_first_non_empty_line(self, tmp_path: Path):
        """The first non-empty line of ``--version`` is returned, stripped."""
        wrapper = self._script(tmp_path, "printf '\\n  GNU Fortran 13.2  \\nsecond\\n'")

        assert compiler_version(wrapper) == "GNU Fortran 13.2"

    def test_a_failing_wrapper_is_empty(self, tmp_path: Path):
        """A non-zero exit gives an empty string."""
        wrapper = self._script(tmp_path, "echo oops; exit 3")

        assert compiler_version(wrapper) == ""

    def test_a_missing_wrapper_is_empty(self, tmp_path: Path):
        """A wrapper that cannot be run gives an empty string."""
        assert compiler_version(tmp_path / "nothing") == ""

    def test_is_read_once_per_wrapper(self, tmp_path: Path):
        """A second call does not run the wrapper again."""
        wrapper = self._script(tmp_path, "echo first")
        assert compiler_version(wrapper) == "first"
        self._script(tmp_path, "echo second")

        assert compiler_version(wrapper) == "first"
