"""Tests for `RomsBuildEntry.copy_into`: what it creates, and what undoing it removes."""

from pathlib import Path

from cstar.roms.build_entry import BuildCopy, RomsBuildEntry
from cstar.roms.external_codebase import RUNTIME_TOOLS
from cstar.roms.file_system import (
    BUILD_RECORD_NAME,
    ROMS_EXECUTABLE_NAME,
    RomsFileSystemManager,
)
from cstar.tests.unit_tests.roms.test_build_ahead import KEY, write_entry


def entry_and_step(tmp_path: Path) -> tuple[RomsBuildEntry, Path, Path]:
    """An entry, and the build and tools directories of a step that copies from it."""
    path = tmp_path / "entry"
    write_entry(path, KEY.record())
    entry = RomsBuildEntry(
        path=path,
        build_subdir=RomsFileSystemManager(path).compile_time_code_dir.relative_to(
            RomsFileSystemManager(path).root_dir
        ),
        executable_name=ROMS_EXECUTABLE_NAME,
    )
    build_dir = tmp_path / "step" / "build"
    return entry, build_dir, build_dir / "tools"


def test_undo_removes_what_the_copy_created(tmp_path: Path) -> None:
    entry, build_dir, tools_dir = entry_and_step(tmp_path)

    copied = entry.copy_into(build_dir, tools_dir, "roms", {"origin": "cache"})

    assert isinstance(copied, BuildCopy)
    assert copied.executable == build_dir / ROMS_EXECUTABLE_NAME
    assert (build_dir / BUILD_RECORD_NAME).is_file()
    copied.undo()
    assert not (build_dir / ROMS_EXECUTABLE_NAME).exists()
    assert not (build_dir / BUILD_RECORD_NAME).exists()
    assert not tools_dir.exists()


def test_undo_keeps_a_tool_the_step_already_held(tmp_path: Path) -> None:
    entry, build_dir, tools_dir = entry_and_step(tmp_path)
    tools_dir.mkdir(parents=True)
    held = tools_dir / RUNTIME_TOOLS[0]
    held.write_text("the step's own")

    copied = entry.copy_into(build_dir, tools_dir, "roms", {})
    assert isinstance(copied, BuildCopy)
    copied.undo()

    assert held.is_file()
    assert [p.name for p in tools_dir.iterdir()] == [held.name]


def test_a_changed_executable_is_refused_and_removed(tmp_path: Path) -> None:
    entry, build_dir, tools_dir = entry_and_step(tmp_path)
    (entry.build_dir / ROMS_EXECUTABLE_NAME).write_text("changed")

    outcome = entry.copy_into(build_dir, tools_dir, "roms", {})

    assert outcome == "its executable was changed while it was copied"
    assert not (build_dir / ROMS_EXECUTABLE_NAME).exists()
    assert not tools_dir.exists()
