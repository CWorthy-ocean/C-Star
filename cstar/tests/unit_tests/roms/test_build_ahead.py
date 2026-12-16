"""Tests for the shared build cache on the ROMS side: `ROMSSimulation.build_ahead`
(the submit host builds once into the cache) and `setup(build_reuse=...)` (a job
looks the build up in the cache and copies it instead of compiling).

No network and no compiler: codebase staging and `make` are replaced, the build key
is a fixed `RomsBuildKey`, and every file lives under `tmp_path`.
"""

import copy
import json
import logging
import os
import shutil
import warnings
from collections.abc import Callable, Iterator
from contextlib import ExitStack
from pathlib import Path
from typing import Any
from unittest import mock

import pytest

from cstar.applications.ucla_roms.models import APP_NAME
from cstar.base.exceptions import CstarError
from cstar.base.utils import _get_sha256_hash
from cstar.execution.file_system import LockTimeoutError
from cstar.io.build_cache import (
    BUILDS_DIR_NAME,
    STAGING_PREFIX,
    BuildReuse,
    new_staging_dir,
    publish_build,
)
from cstar.marbl.external_codebase import MARBLExternalCodeBase
from cstar.roms.build_key import (
    BUILD_IDENTITY_ENTRY,
    BUILD_KEY_ENTRY,
    BUILD_ORIGIN_ENTRY,
    CACHE_DIGEST_ENTRY,
    EXE_SHA256_ENTRY,
    BuildOrigin,
    RomsBuildKey,
)
from cstar.roms.external_codebase import (
    ADOPTED_TOOLS_DIR_NAME,
    RUNTIME_TOOLS,
    TOOLS_ROMS_DIR_NAME,
    ROMSExternalCodeBase,
)
from cstar.roms.file_system import (
    BUILD_RECORD_NAME,
    ROMS_EXECUTABLE_NAME,
    RomsFileSystemManager,
)
from cstar.roms.simulation import ROMSSimulation, _restored_codebase_environment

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
    compiler_version="GNU Fortran 13",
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
    tools: tuple[str, ...] = RUNTIME_TOOLS,
) -> None:
    """Write a build cache entry: codebase directories (the ROMS one holds `tools` in
    its Tools-Roms), an executable, a record.
    """
    fs = RomsFileSystemManager(entry)
    for name in ("roms", "marbl"):
        (fs.codebase_subdir(name) / "src").mkdir(parents=True)
        (fs.codebase_subdir(name) / "src" / "file.txt").write_text(name)
    tools_dir = fs.codebase_subdir("roms") / TOOLS_ROMS_DIR_NAME
    tools_dir.mkdir()
    for tool in tools:
        (tools_dir / tool).write_text(f"program {tool}")
        (tools_dir / tool).chmod(0o755)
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
    monkeypatch.setenv("PATH", "/usr/bin")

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
        mock.patch("cstar.roms.simulation.verify_roms_linkage"),
        mock.patch("cstar.roms.build_entry.verify_roms_linkage"),
        mock.patch.object(ROMSExternalCodeBase, "get") as roms_get,
        mock.patch.object(MARBLExternalCodeBase, "get") as marbl_get,
        mock.patch.object(ROMSExternalCodeBase, "configure") as roms_configure,
        mock.patch.object(MARBLExternalCodeBase, "configure") as marbl_configure,
        mock.patch.object(ROMSExternalCodeBase, "setup") as roms_setup,
        mock.patch.object(MARBLExternalCodeBase, "setup") as marbl_setup,
    ):
        sim.attach_mocks = {  # type: ignore[attr-defined]
            "roms_get": roms_get,
            "marbl_get": marbl_get,
            "roms_configure": roms_configure,
            "marbl_configure": marbl_configure,
            "roms_setup": roms_setup,
            "marbl_setup": marbl_setup,
        }
        yield sim


def entry_for(cache_home: Path, key_record: dict[str, Any] | None = None) -> Path:
    """Write the entry the lookup finds for `KEY`, holding `key_record`."""
    entry = cache_home / BUILDS_DIR_NAME / APP_NAME / KEY.digest()
    write_entry(entry, KEY.record() if key_record is None else key_record)
    return entry


def plain_entry(tmp_path: Path, key_record: dict[str, Any] | None = None) -> Path:
    """Write an entry outside the cache, for a test that names it."""
    entry = tmp_path / "entries" / "entry"
    write_entry(entry, KEY.record() if key_record is None else key_record)
    return entry


def build_dir_of(step: ROMSSimulation) -> Path:
    return step.fs_manager.compile_time_code_dir


class TestSetupLookup:
    """`setup(build_reuse=...)` adopts the entry its key names and falls back with a
    warning.
    """

    def test_adopts_a_matching_entry(
        self, step: ROMSSimulation, cache_home: Path, caplog: pytest.LogCaptureFixture
    ) -> None:
        """Only the executable, its record and the tools are copied: no codebase,
        nothing compiled, and the environment is as it was apart from the tools.
        """
        entry = entry_for(cache_home)
        caplog.set_level(logging.INFO, logger=step.log.name)

        with mock.patch("cstar.roms.simulation._run_cmd") as run:
            step._setup_code(BuildReuse())

        mocks = step.attach_mocks  # type: ignore[attr-defined]
        for name in ("roms_setup", "marbl_setup", "roms_configure", "marbl_configure"):
            mocks[name].assert_not_called()
        run.assert_not_called()
        assert not step.fs_manager.codebases_dir.exists()
        assert all(c.working_copy is None for c in step.codebases)
        build_dir = build_dir_of(step)
        exe = build_dir / ROMS_EXECUTABLE_NAME
        assert exe.read_text() == "binary"
        assert os.access(exe, os.X_OK)
        record = json.loads((build_dir / BUILD_RECORD_NAME).read_text())
        assert record[BUILD_ORIGIN_ENTRY] == BuildOrigin.CACHE
        assert record[BUILD_IDENTITY_ENTRY] == step._build_identity().digest()
        assert record[CACHE_DIGEST_ENTRY] == entry.name
        assert record[BUILD_KEY_ENTRY] == KEY.record()
        for tool in RUNTIME_TOOLS:
            copy = build_dir / ADOPTED_TOOLS_DIR_NAME / tool
            assert copy.read_text() == f"program {tool}"
            assert os.access(copy, os.X_OK)
        assert os.environ["PATH"].split(os.pathsep) == [
            str(build_dir / ADOPTED_TOOLS_DIR_NAME),
            "/usr/bin",
        ]
        assert "ROMS_ROOT" not in os.environ
        assert step.exe_path == exe
        assert step._exe_hash == _get_sha256_hash(exe)
        assert step._namelist_schema is not None
        assert f"Adopted the ROMS build from {entry}" in caplog.text

    def test_the_entry_is_left_alone(
        self, step: ROMSSimulation, cache_home: Path
    ) -> None:
        """The entry's own record keeps its entries: the origin goes in the step's."""
        entry = entry_for(cache_home)
        before = RomsFileSystemManager(entry).compile_time_code_dir / BUILD_RECORD_NAME
        text = before.read_text()

        step._setup_code(BuildReuse())

        assert before.read_text() == text
        assert BUILD_ORIGIN_ENTRY not in json.loads(text)

    def test_build_then_runs_no_make(
        self, step: ROMSSimulation, cache_home: Path
    ) -> None:
        """After adopting, `build()` finds a reusable executable and skips `make`,
        with no checkout in the step.
        """
        entry_for(cache_home)
        step._setup_code(BuildReuse())

        with (
            mock.patch("cstar.roms.simulation._run_cmd") as run,
            mock.patch.object(step, "_validate_build_switches"),
            mock.patch.object(step, "_setup_codebases") as stage,
        ):
            step.build()

        assert [c for c in run.call_args_list if c.args[0].startswith("make ")] == []
        stage.assert_not_called()
        assert step.exe_path == build_dir_of(step) / "roms"

    def test_a_different_key_is_refused_and_cleaned_up(
        self, step: ROMSSimulation, cache_home: Path, caplog: pytest.LogCaptureFixture
    ) -> None:
        """A key differing in one field warns by name; the staged codebases are
        configured and the step holds nothing of the entry.
        """
        record = copy.deepcopy(KEY.record())
        record["make_variables"]["BUILD_MODE"] = "debug"
        entry_for(cache_home, record)

        step._setup_code(BuildReuse())

        assert "make_variables.BUILD_MODE" in caplog.text
        assert "Building it in this job instead" in caplog.text
        mocks = step.attach_mocks  # type: ignore[attr-defined]
        assert mocks["roms_get"].call_count == mocks["marbl_get"].call_count == 1
        assert mocks["roms_configure"].call_count == 1
        assert mocks["marbl_configure"].call_count == 1
        mocks["roms_setup"].assert_not_called()
        assert not (build_dir_of(step) / ROMS_EXECUTABLE_NAME).exists()
        assert not (build_dir_of(step) / BUILD_RECORD_NAME).exists()
        assert not (build_dir_of(step) / ADOPTED_TOOLS_DIR_NAME).exists()
        assert step.fs_manager.codebases_dir.is_dir()

    def test_an_entry_without_the_tools_is_refused(
        self, step: ROMSSimulation, cache_home: Path, caplog: pytest.LogCaptureFixture
    ) -> None:
        """An entry that lacks a runtime tool is not used and the step compiles."""
        entry = entry_of(cache_home)
        write_entry(entry, KEY.record(), tools=("ncjoin",))

        step._setup_code(BuildReuse())

        assert "extract_data_join" in caplog.text
        assert "Building it in this job instead" in caplog.text
        mocks = step.attach_mocks  # type: ignore[attr-defined]
        assert mocks["roms_configure"].call_count == 1
        assert not (build_dir_of(step) / ROMS_EXECUTABLE_NAME).exists()
        assert not (build_dir_of(step) / ADOPTED_TOOLS_DIR_NAME).exists()

    def test_a_copy_cut_short_is_removed(
        self, step: ROMSSimulation, cache_home: Path, caplog: pytest.LogCaptureFixture
    ) -> None:
        """Whatever was copied before a failure is removed before the step compiles."""
        entry_for(cache_home)
        real_copy2 = shutil.copy2
        calls: list[Path] = []

        def copy_some(src: Path, dst: Path, **kwargs: Any) -> Any:
            calls.append(Path(dst))
            if len(calls) == 2:
                Path(dst).write_text("part")
                raise OSError(28, "No space left on device")
            return real_copy2(src, dst, **kwargs)

        with mock.patch("cstar.roms.simulation.shutil.copy2", copy_some):
            step._setup_code(BuildReuse())

        assert "No space left on device" in caplog.text
        assert not (build_dir_of(step) / ROMS_EXECUTABLE_NAME).exists()
        assert not (build_dir_of(step) / ADOPTED_TOOLS_DIR_NAME).exists()
        assert step.attach_mocks["roms_configure"].call_count == 1  # type: ignore[attr-defined]
        assert os.environ["PATH"] == "/usr/bin"

    def test_a_failure_to_write_the_record_is_a_refusal(
        self, step: ROMSSimulation, cache_home: Path, caplog: pytest.LogCaptureFixture
    ) -> None:
        """The record is bookkeeping: failing to rewrite it undoes the adoption."""
        entry_for(cache_home)

        with mock.patch(
            "cstar.roms.build_entry.write_text_atomic", side_effect=OSError("read-only")
        ):
            step._setup_code(BuildReuse())

        assert "read-only" in caplog.text
        assert not (build_dir_of(step) / ROMS_EXECUTABLE_NAME).exists()
        assert not (build_dir_of(step) / ADOPTED_TOOLS_DIR_NAME).exists()
        assert step.exe_path is None
        assert step.attach_mocks["roms_configure"].call_count == 1  # type: ignore[attr-defined]

    def test_a_miss_configures(
        self, step: ROMSSimulation, cache_home: Path, caplog: pytest.LogCaptureFixture
    ) -> None:
        """A miss is logged, and the step configures and compiles."""
        caplog.set_level(logging.INFO, logger=step.log.name)
        step._setup_code(BuildReuse())

        assert "holds no ROMS build for this key" in caplog.text
        assert step.attach_mocks["roms_configure"].call_count == 1  # type: ignore[attr-defined]

    def test_a_lock_timeout_warns(
        self, step: ROMSSimulation, cache_home: Path, caplog: pytest.LogCaptureFixture
    ) -> None:
        """An entry whose lock stays held is not used, and the job builds."""
        entry_for(cache_home)

        with mock.patch(
            "cstar.roms.simulation.entry_locked",
            side_effect=LockTimeoutError("held", holder="PID 41233 on c-17 (a hint)."),
        ):
            step._setup_code(BuildReuse())

        assert "lock stayed held" in caplog.text
        assert "PID 41233 on c-17 (a hint). Building it in this job" in caplog.text
        assert step.attach_mocks["roms_configure"].call_count == 1  # type: ignore[attr-defined]
        assert not (build_dir_of(step) / ROMS_EXECUTABLE_NAME).exists()

    def test_without_build_reuse_nothing_is_adopted(self, step: ROMSSimulation) -> None:
        """The normal path stages and configures as before."""
        step._setup_code()

        mocks = step.attach_mocks  # type: ignore[attr-defined]
        assert mocks["roms_setup"].call_count == 1
        mocks["roms_get"].assert_not_called()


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
        mock.patch("cstar.roms.build_entry.verify_roms_linkage"),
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


@pytest.fixture
def compiling(step: ROMSSimulation, cache_home: Path) -> Iterator[mock.MagicMock]:
    """`build()` with `make` replaced by a function that writes the executable and
    the runtime tools, a compile that needs no staging switches and no cppdefs.

    Yields the mock standing in for `_run_cmd`, so a test counts the `make` calls.
    """

    def fake_run(cmd: str, cwd: Path | None = None, **kwargs: Any) -> None:
        if not cmd.startswith("make "):
            return
        assert cwd is not None
        exe = cwd / ROMS_EXECUTABLE_NAME
        exe.write_text("compiled")
        exe.chmod(0o755)
        tools = step.fs_manager.codebase_subdir(step.codebase.key) / TOOLS_ROMS_DIR_NAME
        tools.mkdir(parents=True, exist_ok=True)
        for tool in RUNTIME_TOOLS:
            (tools / tool).write_text(f"program {tool}")

    with (
        mock.patch("cstar.roms.simulation._run_cmd", side_effect=fake_run) as run,
        mock.patch.object(step, "_validate_build_switches"),
        mock.patch("cstar.roms.simulation.assert_single_toolchain_stack"),
        mock.patch.object(step, "_ensure_makefile"),
        mock.patch.object(step, "_prepare_to_compile", return_value=False),
        mock.patch.object(step, "_reads_cppdefs_opt", return_value=False),
    ):
        yield run


def makes(run: mock.MagicMock) -> list[Any]:
    return [c for c in run.call_args_list if c.args[0].startswith("make ")]


def entry_of(cache_home: Path) -> Path:
    return cache_home / BUILDS_DIR_NAME / APP_NAME / KEY.digest()


def leftovers(cache_home: Path) -> list[Path]:
    """The staging and unshared directories beside the entries."""
    root = cache_home / BUILDS_DIR_NAME / APP_NAME
    return [p for p in root.iterdir() if p.name.startswith((STAGING_PREFIX, "."))] + [
        p for p in root.iterdir() if ".unshared-" in p.name
    ]


class TestPublishAfterCompiling:
    """A job that compiles with a request shares the build; one without does not."""

    def test_a_miss_compiles_and_publishes(
        self, step: ROMSSimulation, compiling: mock.MagicMock, cache_home: Path
    ) -> None:
        """The entry holds the codebases, the executable and the record, and passes
        the check a reader applies.
        """
        step._setup_code(build_reuse=BuildReuse())
        step._build_reuse = BuildReuse()
        step.build()

        entry = entry_of(cache_home)
        assert len(makes(compiling)) == 1
        assert step._cache_entry_refusal(entry, KEY) is None
        for codebase in step.codebases:
            assert RomsFileSystemManager(entry).codebase_subdir(codebase.key).is_dir()
        record = json.loads(
            (step._build_entry(entry).build_dir / BUILD_RECORD_NAME).read_text()
        )
        assert record[BUILD_KEY_ENTRY] == KEY.record()
        assert leftovers(cache_home) == []

    def test_a_hit_adopts_what_a_first_job_published(
        self, step: ROMSSimulation, compiling: mock.MagicMock, cache_home: Path
    ) -> None:
        """The second job runs no `make`, holds no checkout and records `cache`."""
        step._setup_code(build_reuse=BuildReuse())
        step._build_reuse = BuildReuse()
        step.build()
        shutil.rmtree(step.fs_manager.codebases_dir)
        shutil.rmtree(step.fs_manager.compile_time_code_dir)
        step.exe_path = None

        step._setup_code(build_reuse=BuildReuse())
        step.build()

        assert len(makes(compiling)) == 1
        assert not step.fs_manager.codebases_dir.exists()
        record = json.loads((build_dir_of(step) / BUILD_RECORD_NAME).read_text())
        assert record[BUILD_ORIGIN_ENTRY] == BuildOrigin.CACHE
        assert step.exe_path == build_dir_of(step) / ROMS_EXECUTABLE_NAME

    def test_a_lookup_that_fails_configures_and_compiles(
        self,
        step: ROMSSimulation,
        compiling: mock.MagicMock,
        cache_home: Path,
        caplog: pytest.LogCaptureFixture,
    ) -> None:
        """A key that cannot be composed is a warning, not an error."""
        with mock.patch.object(step, "build_key", side_effect=ValueError("no key")):
            step._setup_code(build_reuse=BuildReuse())

        assert "no key" in caplog.text
        assert step.attach_mocks["roms_configure"].call_count == 1  # type: ignore[attr-defined]

    def test_a_release_that_reads_cppdefs_is_not_published(
        self, step: ROMSSimulation, compiling: mock.MagicMock, cache_home: Path
    ) -> None:
        step._setup_code(build_reuse=BuildReuse())
        step._build_reuse = BuildReuse()

        with mock.patch.object(step, "_reads_cppdefs_opt", return_value=True):
            step.build()

        assert len(makes(compiling)) == 1
        assert not entry_of(cache_home).exists()

    def test_without_a_request_nothing_is_looked_up_or_published(
        self, step: ROMSSimulation, compiling: mock.MagicMock, cache_home: Path
    ) -> None:
        write_entry(entry_of(cache_home), KEY.record())

        step._setup_code()
        step.build()

        assert len(makes(compiling)) == 1
        assert step.attach_mocks["roms_setup"].call_count == 1  # type: ignore[attr-defined]
        assert not (cache_home / BUILDS_DIR_NAME / APP_NAME / ".staging").exists()
        assert leftovers(cache_home) == []
        record = json.loads((build_dir_of(step) / BUILD_RECORD_NAME).read_text())
        assert record.get(BUILD_ORIGIN_ENTRY) != BuildOrigin.CACHE

    def test_a_lock_timeout_keeps_the_own_build(
        self,
        step: ROMSSimulation,
        compiling: mock.MagicMock,
        cache_home: Path,
        caplog: pytest.LogCaptureFixture,
    ) -> None:
        step._setup_code(build_reuse=BuildReuse())
        step._build_reuse = BuildReuse()

        with mock.patch(
            "cstar.io.build_cache.locked", side_effect=LockTimeoutError("held")
        ):
            step.build()

        assert "Could not share the ROMS build in the build cache" in caplog.text
        assert "this step keeps its own build" in caplog.text
        assert step.exe_path == build_dir_of(step) / ROMS_EXECUTABLE_NAME
        assert step.exe_path.read_text() == "compiled"
        assert not entry_of(cache_home).exists()
        assert leftovers(cache_home) == []

    def test_a_copy_error_keeps_the_own_build(
        self,
        step: ROMSSimulation,
        compiling: mock.MagicMock,
        cache_home: Path,
        caplog: pytest.LogCaptureFixture,
    ) -> None:
        step._setup_code(build_reuse=BuildReuse())
        step._build_reuse = BuildReuse()

        with mock.patch(
            "cstar.roms.simulation.shutil.copytree", side_effect=OSError("disk full")
        ):
            step.build()

        assert "disk full" in caplog.text
        assert step.exe_path is not None and step.exe_path.read_text() == "compiled"
        assert not entry_of(cache_home).exists()
        assert leftovers(cache_home) == []

    def test_a_race_is_won_by_the_entry_published_first(
        self, step: ROMSSimulation, compiling: mock.MagicMock, cache_home: Path
    ) -> None:
        """The step runs the entry's executable, keeps its own checkouts and
        records the cache as the origin.
        """
        step._setup_code(build_reuse=BuildReuse())
        step._build_reuse = BuildReuse()
        write_entry(entry_of(cache_home), KEY.record(), exe_text="other job")

        step.build()

        exe = build_dir_of(step) / ROMS_EXECUTABLE_NAME
        assert step.exe_path == exe
        assert exe.read_text() == "other job"
        assert step._exe_hash == _get_sha256_hash(exe)
        record = json.loads((build_dir_of(step) / BUILD_RECORD_NAME).read_text())
        assert record[BUILD_ORIGIN_ENTRY] == BuildOrigin.CACHE
        for codebase in step.codebases:
            assert step.fs_manager.codebase_subdir(codebase.key).is_dir()
        assert not list(build_dir_of(step).glob("*.own"))
        assert leftovers(cache_home) == []

    def test_a_refused_swap_puts_the_own_build_back(
        self, step: ROMSSimulation, compiling: mock.MagicMock, cache_home: Path
    ) -> None:
        step._setup_code(build_reuse=BuildReuse())
        step._build_reuse = BuildReuse()

        step.build()
        exe = build_dir_of(step) / ROMS_EXECUTABLE_NAME
        record = build_dir_of(step) / BUILD_RECORD_NAME
        text = record.read_text()

        with mock.patch.object(step, "_adopt_entry", return_value="gone"):
            step._swap_to_entry(entry_of(cache_home), KEY)

        assert exe.read_text() == "compiled"
        assert record.read_text() == text
        assert step.exe_path == exe
        assert not list(build_dir_of(step).glob("*.own"))

    @pytest.mark.parametrize("fails", [False, True])
    def test_build_for_cache_does_not_share_from_inside_build(
        self, step: ROMSSimulation, fails: bool, tmp_path: Path
    ) -> None:
        """`build_ahead` publishes the build itself, holding the pin and entry
        locks: the `build()` it runs must see no request, or it would wait on those
        locks to share the build again. A request the simulation holds is back
        afterwards, even when the build fails.
        """
        request = BuildReuse(pins_dir=Path("pins"))
        step._build_reuse = request
        seen: list[BuildReuse | None] = []

        def build() -> None:
            seen.append(step._build_reuse)
            if fails:
                raise RuntimeError("Error when compiling ROMS.")

        with ExitStack() as stack:
            for codebase in step.codebases:
                stack.enter_context(mock.patch.object(codebase, "configure"))
            stack.enter_context(mock.patch.object(step, "build", side_effect=build))
            stack.enter_context(
                mock.patch.object(
                    type(step),
                    "_build_dir",
                    new_callable=mock.PropertyMock,
                    return_value=tmp_path,
                )
            )
            stack.enter_context(
                mock.patch("cstar.roms.simulation.reuse_refusal", return_value=None)
            )
            stack.enter_context(
                mock.patch("cstar.roms.simulation.read_build_record", return_value={})
            )
            if fails:
                stack.enter_context(pytest.raises(RuntimeError))
            step._build_for_cache(mock.Mock())

        assert seen == [None]
        assert step._build_reuse is request


class TestPublishBuildKeepUnshared:
    """`publish_build(keep_unshared=False)` gives up on a held lock."""

    def test_the_default_builds_an_unshared_copy(self, cache_home: Path) -> None:
        staging = new_staging_dir(APP_NAME)
        build = mock.Mock()

        with mock.patch(
            "cstar.io.build_cache.locked", side_effect=LockTimeoutError("held")
        ):
            kept = publish_build(
                staging, "d", build=build, refusal=lambda p: None, rebuild=False
            )

        build.assert_called_once()
        assert kept.built
        assert kept.entry.exists() and ".unshared-" in kept.entry.name

    def test_false_removes_the_staging_and_raises(self, cache_home: Path) -> None:
        staging = new_staging_dir(APP_NAME)
        build = mock.Mock()

        with (
            mock.patch(
                "cstar.io.build_cache.locked", side_effect=LockTimeoutError("held")
            ),
            pytest.raises(LockTimeoutError),
        ):
            publish_build(
                staging,
                "d",
                build=build,
                refusal=lambda p: None,
                rebuild=False,
                keep_unshared=False,
            )

        build.assert_not_called()
        assert not staging.exists()


class TestAdoptedStepKeepsItsSchema:
    """After WP2, a step that adopted its build has no checkout to name a release."""

    def test_build_keeps_the_recorded_schema_without_a_warning(
        self, step: ROMSSimulation, cache_home: Path
    ) -> None:
        entry_for(cache_home)
        step._setup_code(BuildReuse())
        schema = step._namelist_schema
        assert schema is not None and schema.__name__ == SCHEMA_NAME
        assert step.codebase.working_copy is None

        with (
            warnings.catch_warnings(record=True) as caught,
            mock.patch("cstar.roms.simulation._run_cmd"),
            mock.patch.object(step, "_validate_build_switches"),
            mock.patch.object(
                step, "_select_namelist_schema", side_effect=AssertionError("pin")
            ),
        ):
            warnings.simplefilter("always")
            step.build()

        assert step._namelist_schema is schema
        assert not [w for w in caught if "is not a release tag" in str(w.message)]

    def test_staging_the_codebases_recomputes_the_key_and_variables(
        self, step: ROMSSimulation, compiling: mock.MagicMock, cache_home: Path
    ) -> None:
        """A refused executable stages the codebases, and the make variables and key
        are then read from the checkout.
        """
        entry_for(cache_home)
        step._setup_code(BuildReuse())
        exe = build_dir_of(step) / ROMS_EXECUTABLE_NAME
        exe.write_text("changed")  # its hash no longer matches the record

        with (
            mock.patch.object(step, "_prepare_to_compile", return_value=True),
            mock.patch.object(step, "_make_variables", return_value={}) as variables,
            mock.patch.object(step, "_build_key_for_record", return_value=KEY) as key,
        ):
            step.build()

        assert variables.call_count == 2
        assert key.call_count == 2
        assert len(makes(compiling)) == 1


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
        entry = plain_entry(tmp_path)
        step._setup_code()  # stages the compile-time code, as build_ahead has

        with mock.patch("cstar.roms.build_entry.verify_roms_linkage"):
            assert step._cache_entry_refusal(entry, KEY) is None

    def test_a_missing_executable(self, step: ROMSSimulation, tmp_path: Path) -> None:
        """An entry without its executable is refused."""
        entry = plain_entry(tmp_path)
        step._setup_code()
        (RomsFileSystemManager(entry).compile_time_code_dir / "roms").unlink()

        assert "no executable" in str(step._cache_entry_refusal(entry, KEY))

    def test_a_different_key(self, step: ROMSSimulation, tmp_path: Path) -> None:
        """A key differing in one field is refused, naming the field."""
        record = copy.deepcopy(KEY.record())
        record["marbl_commit"] = "old"
        entry = plain_entry(tmp_path, record)
        step._setup_code()

        assert "marbl_commit" in str(step._cache_entry_refusal(entry, KEY))

    def test_a_missing_codebase(self, step: ROMSSimulation, tmp_path: Path) -> None:
        """An entry without a codebase directory is refused."""
        entry = plain_entry(tmp_path)
        step._setup_code()
        shutil.rmtree(RomsFileSystemManager(entry).codebase_subdir("marbl"))

        with mock.patch("cstar.roms.build_entry.verify_roms_linkage"):
            assert "MARBLExternalCodeBase" in str(step._cache_entry_refusal(entry, KEY))

    def test_a_missing_runtime_tool(self, step: ROMSSimulation, tmp_path: Path) -> None:
        """An entry whose Tools-Roms lacks a runtime program is refused."""
        entry = tmp_path / "entries" / "entry"
        write_entry(entry, KEY.record(), tools=("ncjoin",))
        step._setup_code()

        assert "extract_data_join" in str(step._cache_entry_refusal(entry, KEY))
