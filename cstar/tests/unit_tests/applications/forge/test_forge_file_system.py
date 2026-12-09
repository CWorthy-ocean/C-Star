import shutil
from pathlib import Path

import pytest

from cstar.applications.forge.file_system import (
    ForgeFileSystemManager,
)
from cstar.base.exceptions import CstarExpectationFailed
from cstar.execution.file_system import DirectoryManager


@pytest.fixture
def cache(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> Path:
    """A source-data cache outside any step."""
    path = tmp_path / "cache"
    path.mkdir()
    monkeypatch.setattr(DirectoryManager, "source_data_home", lambda: path)
    return path


@pytest.fixture
def step(tmp_path: Path, cache: Path) -> Path:
    root = tmp_path / "step"
    root.mkdir()
    return root


def _populate(fs: ForgeFileSystemManager) -> None:
    for directory in (
        fs.input_data_dir,
        fs.blueprints_dir,
        fs.compile_time_dir,
        fs.run_time_dir,
        fs.templates_dir / "compile-time",
        fs.output_dir,
        fs.logs_dir,
        fs.tasks_dir,
    ):
        directory.mkdir(parents=True)
        (directory / "f.txt").write_text("x")
    (fs.root_dir / "cstar-step.yaml").write_text("step")


def test_layout(step: Path) -> None:
    fs = ForgeFileSystemManager(step)
    root = step.resolve()
    assert fs.input_data_dir == root / "input_data"
    assert fs.blueprints_dir == root / "blueprints"
    assert fs.builds_dir == root / "builds"
    assert fs.compile_time_dir == root / "builds" / "compile-time"
    assert fs.run_time_dir == root / "builds" / "run-time"
    assert fs.templates_dir == root / "templates"
    assert fs.output_dir == root / "output"


def test_clear_removes_generated_and_keeps_logs_tasks_and_root_files(
    step: Path,
) -> None:
    fs = ForgeFileSystemManager(step)
    _populate(fs)

    fs.clear()

    for gone in (
        fs.input_data_dir,
        fs.blueprints_dir,
        fs.builds_dir,
        fs.templates_dir,
    ):
        assert not gone.exists()
    assert fs.output_dir.is_dir()
    assert list(fs.output_dir.iterdir()) == []
    assert (fs.logs_dir / "f.txt").exists()
    assert (fs.tasks_dir / "f.txt").exists()
    assert (fs.root_dir / "cstar-step.yaml").exists()


def test_clear_tolerates_missing_root_and_directories(
    tmp_path: Path, step: Path
) -> None:
    ForgeFileSystemManager(tmp_path / "absent").clear()

    fs = ForgeFileSystemManager(step)
    fs.clear()
    assert fs.output_dir.is_dir()


def test_clear_refuses_a_linked_directory(tmp_path: Path, step: Path) -> None:
    fs = ForgeFileSystemManager(step)
    _populate(fs)
    elsewhere = tmp_path / "elsewhere"
    elsewhere.mkdir()
    (elsewhere / "keep.nc").write_text("x")
    # blueprints/ would already be deleted if the refusal came late
    shutil.rmtree(fs.input_data_dir)
    fs.input_data_dir.symlink_to(elsewhere)

    with pytest.raises(CstarExpectationFailed, match="link"):
        fs.clear()

    assert (elsewhere / "keep.nc").exists()
    assert (fs.blueprints_dir / "f.txt").exists()
    assert (fs.output_dir / "f.txt").exists()


def test_clear_refuses_a_file_where_a_directory_belongs(step: Path) -> None:
    fs = ForgeFileSystemManager(step)
    _populate(fs)
    shutil.rmtree(fs.builds_dir)
    fs.builds_dir.write_text("not a directory")

    with pytest.raises(CstarExpectationFailed, match="not a directory"):
        fs.clear()

    assert (fs.input_data_dir / "f.txt").exists()
    assert (fs.blueprints_dir / "f.txt").exists()


def test_clear_refuses_when_the_source_data_cache_is_inside(
    step: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    fs = ForgeFileSystemManager(step)
    _populate(fs)
    cache = fs.input_data_dir / "source-data"
    cache.mkdir()
    (cache / "glorys.nc").write_text("x")
    monkeypatch.setattr(DirectoryManager, "source_data_home", lambda: cache)

    with pytest.raises(CstarExpectationFailed, match="source-data cache"):
        fs.clear()

    assert (cache / "glorys.nc").exists()
    assert (fs.blueprints_dir / "f.txt").exists()
    assert (fs.output_dir / "f.txt").exists()


def test_clear_refuses_when_the_source_data_cache_is_a_target(
    step: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    fs = ForgeFileSystemManager(step)
    _populate(fs)
    monkeypatch.setattr(DirectoryManager, "source_data_home", lambda: fs.output_dir)

    with pytest.raises(CstarExpectationFailed, match="source-data cache"):
        fs.clear()

    assert (fs.input_data_dir / "f.txt").exists()


def test_clear_refuses_a_user_file_inside_the_step(step: Path, tmp_path: Path) -> None:
    fs = ForgeFileSystemManager(step)
    _populate(fs)
    own = fs.input_data_dir / "rivers.nc"
    own.write_text("the only copy")
    outside = tmp_path / "elsewhere.nc"

    with pytest.raises(CstarExpectationFailed, match="rivers.nc"):
        fs.clear(user_files=[outside, own])

    assert own.read_text() == "the only copy"
    assert any(fs.output_dir.iterdir())


def test_clear_allows_user_files_outside_the_step(step: Path, tmp_path: Path) -> None:
    fs = ForgeFileSystemManager(step)
    _populate(fs)

    fs.clear(user_files=[tmp_path / "elsewhere.nc", step / "logs" / "kept.nc"])

    assert not fs.input_data_dir.exists()


def test_user_file_paths_walks_models_mappings_and_lists(tmp_path: Path) -> None:
    from cstar.applications.forge.blueprint import UserProvidedFile
    from cstar.applications.forge.user_files import user_file_paths

    model = UserProvidedFile(location=str(tmp_path / "a.nc"), content_hash="h")
    settings = [
        {"custom_file": {"location": str(tmp_path / "b.nc"), "content_hash": "h"}},
        {"files": [model]},
        {"name": "GLORYS", "path": str(tmp_path / "not-a-user-file.nc")},
    ]

    assert user_file_paths(settings) == {
        (tmp_path / "a.nc").resolve(),
        (tmp_path / "b.nc").resolve(),
    }
