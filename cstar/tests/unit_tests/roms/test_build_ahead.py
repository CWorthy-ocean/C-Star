"""Tests for the shared build cache on the ROMS side: `ROMSSimulation.build_ahead`
(the submit host builds once into the cache) and `setup(prebuilt=...)` (a job
copies the build instead of compiling).

No network and no compiler: codebase staging and `make` are replaced, the build key
is a fixed `RomsBuildKey`, and every file lives under `tmp_path`.
"""

import copy
import json
import logging
import os
import shutil
from collections.abc import Callable, Iterator
from pathlib import Path
from typing import Any
from unittest import mock

import pytest

from cstar.applications.ucla_roms.models import APP_NAME
from cstar.base.exceptions import CstarError, CstarExpectationFailed
from cstar.base.external_codebase import ExternalCodeBase
from cstar.base.utils import _get_sha256_hash
from cstar.entrypoint.utils import ARG_PRE_RUN
from cstar.execution.file_system import LockTimeoutError
from cstar.io.build_cache import BUILDS_DIR_NAME, STAGING_PREFIX
from cstar.io.staged_data import StagedRepository
from cstar.marbl.external_codebase import MARBLExternalCodeBase
from cstar.roms.build_key import (
    BUILD_KEY_ENTRY,
    EXE_SHA256_ENTRY,
    RomsBuildKey,
)
from cstar.roms.external_codebase import ROMSExternalCodeBase
from cstar.roms.file_system import (
    BUILD_RECORD_NAME,
    ROMS_EXECUTABLE_NAME,
    RomsFileSystemManager,
)
from cstar.roms.simulation import (
    ROMSSimulation,
    _restored_codebase_environment,
    refuse_compiling_in_job,
)
from cstar.system.environment import CStarEnvironment
from cstar.system.toolchain import COMPUTE_NODE_BUILDS

KEY = RomsBuildKey(
    ucla_roms_commit="abc123",
    marbl_commit="marbl1",
    pio_commit=None,
    make_variables={"COMPILER": "gnu"},
    shell_make_variables={},
    system="test",
    toolchain_profile="",
    modules=(),
    prefixes={},
    compile_time_files={"file1.h": "0" * 64},
)
SCHEMA_NAME = "RomsNamelistV0_11_0"


@pytest.fixture
def cache_home(tmp_path: Path) -> Iterator[Path]:
    """A cache home under `tmp_path`."""
    home = tmp_path / "cache-home"
    home.mkdir()
    with mock.patch(
        "cstar.execution.file_system.DirectoryManager.cache_home", return_value=home
    ):
        yield home


def write_entry(
    entry: Path,
    key_record: dict[str, Any],
    *,
    exe_text: str = "binary",
) -> None:
    """Write a build cache entry: codebase directories, an executable, a record."""
    fs = RomsFileSystemManager(entry)
    for name in ("roms", "marbl"):
        (fs.codebase_subdir(name) / "src").mkdir(parents=True)
        (fs.codebase_subdir(name) / "src" / "file.txt").write_text(name)
    build_dir = fs.compile_time_code_dir
    build_dir.mkdir(parents=True, exist_ok=True)
    exe = build_dir / ROMS_EXECUTABLE_NAME
    exe.write_text(exe_text)
    exe.chmod(0o755)
    (build_dir / BUILD_RECORD_NAME).write_text(
        json.dumps(
            {
                "namelist_schema": SCHEMA_NAME,
                BUILD_KEY_ENTRY: key_record,
                EXE_SHA256_ENTRY: _get_sha256_hash(exe),
            }
        )
    )


@pytest.fixture
def step(
    stub_romssimulation: ROMSSimulation,
    stageddatacollection_remote_files: Callable[..., Any],
    monkeypatch: pytest.MonkeyPatch,
) -> Iterator[ROMSSimulation]:
    """A simulation whose codebase staging is mocked and whose key is `KEY`."""
    sim = stub_romssimulation
    for codebase in sim.codebases:
        monkeypatch.delenv(codebase.root_env_var, raising=False)

    def stage_compile_time() -> None:
        build_dir = sim.fs_manager.compile_time_code_dir
        build_dir.mkdir(parents=True, exist_ok=True)
        assert sim.compile_time_code
        for f in sim.compile_time_code.source:
            (build_dir / f.basename).write_text(f.basename)
        sim.compile_time_code._working_copy = stageddatacollection_remote_files(
            paths=[build_dir / f.basename for f in sim.compile_time_code.source]
        )

    with (
        mock.patch.object(sim, "_stage_compile_time_code", stage_compile_time),
        mock.patch.object(sim, "_refuse_missing_compile_time_code"),
        mock.patch.object(sim, "_make_variables", return_value={}),
        mock.patch.object(sim, "_compose_build_key", return_value=KEY),
        mock.patch.object(ROMSExternalCodeBase, "attach") as roms_attach,
        mock.patch.object(MARBLExternalCodeBase, "attach") as marbl_attach,
        mock.patch.object(ROMSExternalCodeBase, "setup") as roms_setup,
        mock.patch.object(MARBLExternalCodeBase, "setup") as marbl_setup,
    ):
        sim.attach_mocks = {  # type: ignore[attr-defined]
            "roms_attach": roms_attach,
            "marbl_attach": marbl_attach,
            "roms_setup": roms_setup,
            "marbl_setup": marbl_setup,
        }
        yield sim


def entry_for(tmp_path: Path, key_record: dict[str, Any] | None = None) -> Path:
    entry = tmp_path / "entries" / "entry"
    write_entry(entry, KEY.record() if key_record is None else key_record)
    return entry


class TestSetupPrebuilt:
    """`setup(prebuilt=entry)` adopts a matching entry and falls back with a warning."""

    def test_adopts_a_matching_entry(
        self, step: ROMSSimulation, tmp_path: Path, caplog: pytest.LogCaptureFixture
    ) -> None:
        """The codebases and the executable are copied, nothing is compiled."""
        entry = entry_for(tmp_path)
        caplog.set_level(logging.INFO, logger=step.log.name)

        step._setup_code(entry)

        mocks = step.attach_mocks  # type: ignore[attr-defined]
        mocks["roms_setup"].assert_not_called()
        mocks["marbl_setup"].assert_not_called()
        roms_dir = step.fs_manager.codebase_subdir("roms")
        assert (roms_dir / "src" / "file.txt").read_text() == "roms"
        assert mocks["roms_attach"].call_args.args == (roms_dir,)
        assert os.environ["ROMS_ROOT"] == str(roms_dir)
        build_dir = step.fs_manager.compile_time_code_dir
        exe = build_dir / ROMS_EXECUTABLE_NAME
        assert exe.read_text() == "binary"
        assert os.access(exe, os.X_OK)
        assert (build_dir / BUILD_RECORD_NAME).is_file()
        assert f"Adopted the ROMS build from {entry}" in caplog.text

    def test_build_then_runs_no_make(
        self, step: ROMSSimulation, tmp_path: Path
    ) -> None:
        """After adopting, `build()` finds a reusable executable and skips `make`."""
        entry = entry_for(tmp_path)
        step._setup_code(entry)

        with (
            mock.patch("cstar.roms.simulation._run_cmd") as run,
            mock.patch.object(step, "_validate_build_switches"),
            mock.patch("cstar.roms.simulation.verify_roms_linkage"),
        ):
            step.build()

        assert [c for c in run.call_args_list if c.args[0].startswith("make ")] == []
        assert step.exe_path == step.fs_manager.compile_time_code_dir / "roms"

    def test_a_different_key_is_refused_and_cleaned_up(
        self, step: ROMSSimulation, tmp_path: Path, caplog: pytest.LogCaptureFixture
    ) -> None:
        """A key differing in one field warns by name and takes the normal path."""
        record = copy.deepcopy(KEY.record())
        record["make_variables"]["BUILD_MODE"] = "debug"
        entry = entry_for(tmp_path, record)

        step._setup_code(entry)

        assert "make_variables.BUILD_MODE" in caplog.text
        assert "Building it in this job instead" in caplog.text
        assert (
            step.attach_mocks["roms_setup"].call_count == 1  # type: ignore[attr-defined]
        )
        assert not (
            step.fs_manager.compile_time_code_dir / ROMS_EXECUTABLE_NAME
        ).exists()
        assert not (step.fs_manager.compile_time_code_dir / BUILD_RECORD_NAME).exists()
        # the codebase directories the failed adoption copied are gone again
        assert not (step.fs_manager.codebase_subdir("roms") / "src").exists()

    def test_a_copy_cut_short_is_removed(
        self, step: ROMSSimulation, tmp_path: Path, caplog: pytest.LogCaptureFixture
    ) -> None:
        """A checkout copied only in part is removed before the normal path runs."""
        entry = entry_for(tmp_path)

        def copy_part(src: Path, dst: Path, **kwargs: Any) -> None:
            (dst / "src").mkdir(parents=True)
            raise OSError(28, "No space left on device")

        with mock.patch("cstar.roms.simulation.shutil.copytree", copy_part):
            step._setup_code(entry)

        assert "No space left on device" in caplog.text
        assert not (step.fs_manager.codebase_subdir("roms") / "src").exists()
        assert (
            step.attach_mocks["roms_setup"].call_count == 1  # type: ignore[attr-defined]
        )

    def test_a_refused_entry_leaves_no_codebase_attached(
        self, step: ROMSSimulation, tmp_path: Path
    ) -> None:
        """After a refusal the codebases hold no checkout, so the normal path's
        `get()` stages afresh instead of skipping into a removed copy.
        """
        record = copy.deepcopy(KEY.record())
        record["make_variables"]["BUILD_MODE"] = "debug"
        entry = entry_for(tmp_path, record)

        def attach(self: ExternalCodeBase, target_dir: Path) -> None:
            # as the real attach does: the checkout is recorded before it is checked
            self._working_copy = StagedRepository(self.source, target_dir)

        with (
            mock.patch.object(ROMSExternalCodeBase, "attach", attach),
            mock.patch.object(MARBLExternalCodeBase, "attach", attach),
        ):
            step._setup_code(entry)

        assert step.codebase.working_copy is None
        assert step.marbl_codebase is not None
        assert step.marbl_codebase.working_copy is None
        assert (
            step.attach_mocks["roms_setup"].call_count == 1  # type: ignore[attr-defined]
        )

    def test_a_missing_entry_warns(
        self, step: ROMSSimulation, tmp_path: Path, caplog: pytest.LogCaptureFixture
    ) -> None:
        """An entry that does not exist is a warning, not an error."""
        entry = tmp_path / "nowhere"

        step._setup_code(entry)

        assert "does not exist" in caplog.text
        assert str(entry) in caplog.text
        assert (
            step.attach_mocks["roms_setup"].call_count == 1  # type: ignore[attr-defined]
        )

    def test_a_lock_timeout_warns(
        self, step: ROMSSimulation, tmp_path: Path, caplog: pytest.LogCaptureFixture
    ) -> None:
        """An entry whose lock stays held is not used, and the job builds."""
        entry = entry_for(tmp_path)

        with mock.patch(
            "cstar.roms.simulation.entry_locked", side_effect=LockTimeoutError("held")
        ):
            step._setup_code(entry)

        assert "lock stayed held" in caplog.text
        assert (
            step.attach_mocks["roms_setup"].call_count == 1  # type: ignore[attr-defined]
        )
        assert not (step.fs_manager.codebase_subdir("roms") / "src").exists()

    def test_without_prebuilt_nothing_is_adopted(self, step: ROMSSimulation) -> None:
        """The normal path stages and configures as before."""
        step._setup_code()

        assert (
            step.attach_mocks["roms_setup"].call_count == 1  # type: ignore[attr-defined]
        )
        step.attach_mocks["roms_attach"].assert_not_called()  # type: ignore[attr-defined]


JOB_IDS = ("SLURM_JOB_ID", "SLURM_JOBID", "PBS_JOBID")
"""The variables that tell a process it runs in a scheduler job."""


@pytest.fixture
def no_compile_nodes() -> Iterator[None]:
    """The active toolchain says its compute nodes cannot compile."""
    with mock.patch.object(
        CStarEnvironment,
        "compute_node_builds",
        new_callable=mock.PropertyMock,
        return_value=False,
    ):
        yield


@pytest.fixture
def in_job(monkeypatch: pytest.MonkeyPatch) -> None:
    """This process runs in a SLURM job."""
    monkeypatch.setenv("SLURM_JOB_ID", "123")


@pytest.fixture
def on_login_node(monkeypatch: pytest.MonkeyPatch) -> None:
    """This process runs outside any job, with login-node runs allowed."""
    for name in JOB_IDS:
        monkeypatch.delenv(name, raising=False)
    monkeypatch.setenv("CSTAR_ALLOW_LOGIN_NODE_RUN", "1")


@pytest.mark.usefixtures("no_compile_nodes")
class TestNoCompileNodes:
    """A job on compute nodes that cannot compile copies its build or refuses."""

    @pytest.mark.usefixtures("in_job")
    def test_a_matching_entry_is_adopted(
        self, step: ROMSSimulation, tmp_path: Path
    ) -> None:
        """The job copies the build and compiles nothing."""
        step._setup_code(entry_for(tmp_path))

        mocks = step.attach_mocks  # type: ignore[attr-defined]
        mocks["roms_setup"].assert_not_called()
        mocks["marbl_setup"].assert_not_called()
        assert (step.fs_manager.compile_time_code_dir / ROMS_EXECUTABLE_NAME).exists()

    @pytest.mark.usefixtures("in_job")
    def test_a_resubmitted_step_is_cleared_and_copies_the_build(
        self, step: ROMSSimulation, tmp_path: Path
    ) -> None:
        """A failed step, re-run with --clobber and --prebuilt, loses its old files
        and copies the cached build instead of compiling.
        """
        entry = entry_for(tmp_path)
        leftover = step.fs_manager.output_dir / "from-the-failed-attempt.nc"
        leftover.parent.mkdir(parents=True, exist_ok=True)
        leftover.write_text("old")

        with (
            mock.patch.object(step, "_input_staging_names", return_value=[]),
            mock.patch.object(step, "_setup_inputs"),
        ):
            step.setup(clobber=True, prebuilt=entry)

        assert not leftover.exists()
        mocks = step.attach_mocks  # type: ignore[attr-defined]
        mocks["roms_setup"].assert_not_called()
        mocks["marbl_setup"].assert_not_called()
        exe = step.fs_manager.compile_time_code_dir / ROMS_EXECUTABLE_NAME
        assert exe.read_text() == "binary"

    @pytest.mark.usefixtures("in_job")
    def test_a_refused_entry_stops_the_job(
        self, step: ROMSSimulation, tmp_path: Path
    ) -> None:
        """A key that differs is refused with the differing field and what to do,
        and nothing is compiled or left behind.
        """
        record = copy.deepcopy(KEY.record())
        record["make_variables"]["BUILD_MODE"] = "debug"

        with pytest.raises(CstarExpectationFailed) as raised:
            step._setup_code(entry_for(tmp_path, record))

        message = str(raised.value)
        assert "make_variables.BUILD_MODE" in message
        assert f"{COMPUTE_NODE_BUILDS}: false" in message
        assert ARG_PRE_RUN in message
        step.attach_mocks["roms_setup"].assert_not_called()  # type: ignore[attr-defined]
        assert not (step.fs_manager.codebase_subdir("roms") / "src").exists()

    @pytest.mark.usefixtures("in_job")
    def test_no_entry_is_refused_before_the_clobber(self, step: ROMSSimulation) -> None:
        """A job handed no prebuilt build stops before it deletes anything."""
        with (
            mock.patch.object(step, "_input_staging_names", return_value=[]),
            mock.patch.object(step.fs_manager, "clear") as clear,
            pytest.raises(CstarExpectationFailed, match="no prebuilt build"),
        ):
            step.setup(clobber=True)

        clear.assert_not_called()
        step.attach_mocks["roms_setup"].assert_not_called()  # type: ignore[attr-defined]

    @pytest.mark.usefixtures("in_job")
    def test_a_missing_entry_is_refused_before_the_clobber(
        self, step: ROMSSimulation, tmp_path: Path
    ) -> None:
        """An entry gone by the time the job starts (the cache home emptied while
        it queued) is refused before anything is deleted.
        """
        with (
            mock.patch.object(step, "_input_staging_names", return_value=[]),
            mock.patch.object(step.fs_manager, "clear") as clear,
            pytest.raises(CstarExpectationFailed, match="does not exist"),
        ):
            step.setup(clobber=True, prebuilt=tmp_path / "emptied")

        clear.assert_not_called()

    @pytest.mark.usefixtures("in_job")
    def test_build_refuses_to_compile(self, step: ROMSSimulation) -> None:
        """`build()` with no usable executable refuses before running `make`."""
        step._stage_compile_time_code()

        with (
            mock.patch("cstar.roms.simulation._run_cmd") as run,
            mock.patch.object(step, "_validate_build_switches"),
            pytest.raises(
                CstarExpectationFailed,
                match="ROMS would be compiled at .*: it holds no executable",
            ),
        ):
            step.build()

        run.assert_not_called()

    @pytest.mark.usefixtures("on_login_node")
    def test_the_login_node_still_compiles(
        self, step: ROMSSimulation, tmp_path: Path, caplog: pytest.LogCaptureFixture
    ) -> None:
        """Outside a job (a login-node pre-run, with login-node runs allowed), a
        refused entry falls back to compiling as usual.
        """
        record = copy.deepcopy(KEY.record())
        record["make_variables"]["BUILD_MODE"] = "debug"

        step._setup_code(entry_for(tmp_path, record))

        assert "Building it in this job instead" in caplog.text
        assert (
            step.attach_mocks["roms_setup"].call_count == 1  # type: ignore[attr-defined]
        )


@pytest.mark.parametrize(
    ("compute_node_builds", "job", "refused"),
    [(False, True, True), (False, False, False), (True, True, False)],
)
def test_refuse_compiling_in_job(
    monkeypatch: pytest.MonkeyPatch, compute_node_builds: bool, job: bool, refused: bool
) -> None:
    """Only a scheduler job on compute nodes that cannot compile is refused."""
    for name in JOB_IDS:
        monkeypatch.delenv(name, raising=False)
    if job:
        monkeypatch.setenv("PBS_JOBID", "42.server")

    with mock.patch.object(
        CStarEnvironment,
        "compute_node_builds",
        new_callable=mock.PropertyMock,
        return_value=compute_node_builds,
    ):
        if refused:
            with pytest.raises(CstarExpectationFailed, match="^ROMS would be built"):
                refuse_compiling_in_job("ROMS would be built")
        else:
            refuse_compiling_in_job("ROMS would be built")


def test_from_blueprint_model_only_differs_by_directory(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    """`from_blueprint` is `_from_blueprint_model` after loading the blueprint."""
    bp = mock.MagicMock()
    created: list[dict[str, Any]] = []

    adapters = [
        "DiscretizationAdapter",
        "AddtlCodeAdapter",
        "CodebaseAdapter",
        "MARBLAdapter",
        "PIOAdapter",
        "GridAdapter",
        "InitialConditionAdapter",
        "TidalForcingAdapter",
        "RiverForcingAdapter",
        "ForcingCorrectionAdapter",
        "CarbonateSensitivityAdapter",
        "BoundaryForcingAdapter",
        "SurfaceForcingAdapter",
        "CdrForcingAdapter",
        "NestingInfoAdapter",
    ]
    for name in adapters:
        monkeypatch.setattr(f"cstar.roms.simulation.{name}", mock.MagicMock())
    bp.effective_working_dir = tmp_path / "step"

    with mock.patch.object(
        ROMSSimulation, "__init__", lambda self, **kw: created.append(kw)
    ):
        with mock.patch("cstar.roms.simulation.load_blueprint", return_value=bp):
            ROMSSimulation.from_blueprint("some.yaml")
        ROMSSimulation._from_blueprint_model(bp)
        ROMSSimulation._from_blueprint_model(bp, directory=tmp_path / "staging")

    loaded, direct, staged = created
    assert loaded.keys() == direct.keys()
    assert loaded["directory"] == direct["directory"] == tmp_path / "step"
    assert staged["directory"] == tmp_path / "staging"
    assert staged.keys() == loaded.keys()
    assert {k: v for k, v in staged.items() if k != "directory"} == {
        k: v for k, v in loaded.items() if k != "directory"
    }


@pytest.fixture
def ahead(
    step: ROMSSimulation, cache_home: Path
) -> Iterator[tuple[mock.MagicMock, list[Path]]]:
    """`build_ahead` with the simulation, its staging and its build mocked.

    Yields the counting build mock and the list of staging directories seen.
    """
    stagings: list[Path] = []
    build = mock.MagicMock()

    def from_model(
        cls: type[ROMSSimulation], bp: Any, *, directory: Path | None = None
    ) -> ROMSSimulation:
        assert directory is not None
        stagings.append(directory)
        step.fs_manager.__init__(directory)  # type: ignore[misc]
        return step

    def build_for_cache(key: RomsBuildKey) -> None:
        build(key)
        write_entry(stagings[-1], key.record())
        for codebase in step.codebases:
            os.environ[codebase.root_env_var] = str(stagings[-1])
        os.environ["PATH"] = f"{stagings[-1]}:{os.environ['PATH']}"

    with (
        mock.patch.object(
            ROMSSimulation, "_from_blueprint_model", classmethod(from_model)
        ),
        mock.patch.object(
            step,
            "_stage_build_code",
            side_effect=lambda: step._stage_compile_time_code(),
        ),
        mock.patch.object(step, "build_key", return_value=KEY),
        mock.patch.object(step, "_build_for_cache", side_effect=build_for_cache),
        mock.patch("cstar.roms.simulation.verify_roms_linkage"),
        mock.patch("cstar.roms.simulation.get_sysmgr"),
    ):
        yield build, stagings


class TestBuildAhead:
    """`build_ahead` fills the cache once per key and leaves nothing behind."""

    @staticmethod
    def entry_path(cache_home: Path) -> Path:
        return cache_home / BUILDS_DIR_NAME / APP_NAME / KEY.digest()

    def test_builds_once_then_reuses(
        self, ahead: tuple[mock.MagicMock, list[Path]], cache_home: Path
    ) -> None:
        """A second call finds a usable entry and does not build."""
        build, _ = ahead
        bp = mock.MagicMock()

        first = ROMSSimulation.build_ahead(bp)
        second = ROMSSimulation.build_ahead(bp)

        assert first == second == self.entry_path(cache_home)
        assert build.call_count == 1
        assert list((cache_home / BUILDS_DIR_NAME / APP_NAME).glob(".staging-*")) == []

    def test_rebuild_builds_again_unless_fresh(
        self, ahead: tuple[mock.MagicMock, list[Path]], cache_home: Path
    ) -> None:
        """`rebuild` replaces an entry once per submit: `fresh` entries are kept."""
        build, _ = ahead
        bp = mock.MagicMock()
        entry = ROMSSimulation.build_ahead(bp)

        ROMSSimulation.build_ahead(bp, rebuild=True)
        assert build.call_count == 2

        ROMSSimulation.build_ahead(bp, rebuild=True, fresh={entry})
        assert build.call_count == 2

    def test_a_failed_build_leaves_nothing(
        self,
        ahead: tuple[mock.MagicMock, list[Path]],
        step: ROMSSimulation,
        cache_home: Path,
    ) -> None:
        """No staging directory and no entry survive a build that raises."""
        step._build_for_cache.side_effect = CstarError("boom")  # type: ignore[attr-defined]

        with pytest.raises(CstarError, match="boom"):
            ROMSSimulation.build_ahead(mock.MagicMock())

        root = cache_home / BUILDS_DIR_NAME / APP_NAME
        assert [p.name for p in root.iterdir() if not p.name.endswith(".lock")] == []
        assert not any(p.name.startswith(STAGING_PREFIX) for p in root.iterdir())

    def test_the_environment_is_restored(
        self,
        ahead: tuple[mock.MagicMock, list[Path]],
        step: ROMSSimulation,
        monkeypatch: pytest.MonkeyPatch,
    ) -> None:
        """The codebase root variables and PATH are as they were before the call."""
        monkeypatch.setenv("PATH", "/usr/bin")
        monkeypatch.setenv("ROMS_ROOT", "/earlier/roms")
        monkeypatch.delenv("MARBL_ROOT", raising=False)

        ROMSSimulation.build_ahead(mock.MagicMock())

        assert os.environ["PATH"] == "/usr/bin"
        assert os.environ["ROMS_ROOT"] == "/earlier/roms"
        assert "MARBL_ROOT" not in os.environ

    def test_the_environment_is_restored_after_a_failure(
        self,
        ahead: tuple[mock.MagicMock, list[Path]],
        step: ROMSSimulation,
        monkeypatch: pytest.MonkeyPatch,
    ) -> None:
        """A raising build restores the environment too."""
        monkeypatch.setenv("PATH", "/usr/bin")

        def fail(key: RomsBuildKey) -> None:
            os.environ["PATH"] = "/elsewhere"
            raise CstarError("boom")

        step._build_for_cache.side_effect = fail  # type: ignore[attr-defined]
        with pytest.raises(CstarError):
            ROMSSimulation.build_ahead(mock.MagicMock())

        assert os.environ["PATH"] == "/usr/bin"


def test_restored_codebase_environment(
    step: ROMSSimulation, monkeypatch: pytest.MonkeyPatch
) -> None:
    """A variable that was unset is deleted again; one that was set is put back."""
    monkeypatch.setenv("ROMS_ROOT", "before")
    monkeypatch.delenv("MARBL_ROOT", raising=False)

    with _restored_codebase_environment(step.codebases):
        os.environ["ROMS_ROOT"] = "during"
        os.environ["MARBL_ROOT"] = "during"

    assert os.environ["ROMS_ROOT"] == "before"
    assert "MARBL_ROOT" not in os.environ


class TestCacheEntryRefusal:
    """`_cache_entry_refusal` says why an entry cannot be reused."""

    def test_a_good_entry_is_accepted(
        self, step: ROMSSimulation, tmp_path: Path
    ) -> None:
        """A matching entry with its codebases has no refusal."""
        entry = entry_for(tmp_path)
        step._setup_code()  # stages the compile-time code, as build_ahead has

        with mock.patch("cstar.roms.simulation.verify_roms_linkage"):
            assert step._cache_entry_refusal(entry, KEY) is None

    def test_a_missing_executable(self, step: ROMSSimulation, tmp_path: Path) -> None:
        """An entry without its executable is refused."""
        entry = entry_for(tmp_path)
        step._setup_code()
        (RomsFileSystemManager(entry).compile_time_code_dir / "roms").unlink()

        assert "no executable" in str(step._cache_entry_refusal(entry, KEY))

    def test_a_different_key(self, step: ROMSSimulation, tmp_path: Path) -> None:
        """A key differing in one field is refused, naming the field."""
        record = copy.deepcopy(KEY.record())
        record["marbl_commit"] = "old"
        entry = entry_for(tmp_path, record)
        step._setup_code()

        assert "marbl_commit" in str(step._cache_entry_refusal(entry, KEY))

    def test_a_missing_codebase(self, step: ROMSSimulation, tmp_path: Path) -> None:
        """An entry without a codebase directory is refused."""
        entry = entry_for(tmp_path)
        step._setup_code()
        shutil.rmtree(RomsFileSystemManager(entry).codebase_subdir("marbl"))

        with mock.patch("cstar.roms.simulation.verify_roms_linkage"):
            assert "MARBLExternalCodeBase" in str(step._cache_entry_refusal(entry, KEY))
