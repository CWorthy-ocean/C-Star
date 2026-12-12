"""Tests for the run's build pin on the ROMS side: a step adopts the build its run
pinned, pins the one it adopts or compiles, and a submit that builds ahead pins too.

They reuse the fixtures of `test_build_ahead`: no network, no compiler, a fixed
`RomsBuildKey`, and every file under `tmp_path`.
"""
# ruff: noqa: F811
# The fixtures imported from `test_build_ahead` are used by name, as parameters.

import dataclasses
import json
import logging
import shutil
from pathlib import Path
from typing import Any
from unittest import mock

import pytest

from cstar.applications.ucla_roms.models import APP_NAME
from cstar.base.utils import _get_sha256_hash
from cstar.execution.file_system import LockTimeoutError
from cstar.io.build_cache import BuildReuse, create_pin, pin_path, read_pin
from cstar.roms.build_key import BUILD_ORIGIN_ENTRY, BuildOrigin
from cstar.roms.build_pins import RomsBuildPin
from cstar.roms.file_system import (
    BUILD_RECORD_NAME,
    ROMS_EXECUTABLE_NAME,
    RomsFileSystemManager,
)
from cstar.roms.simulation import ROMSSimulation
from cstar.tests.unit_tests.roms.test_build_ahead import (  # noqa: F401
    KEY,
    SCHEMA_NAME,
    ahead,
    build_dir_of,
    cache_home,
    compiling,
    entry_of,
    leftovers,
    makes,
    step,
    write_entry,
)


@pytest.fixture
def reuse(tmp_path: Path) -> BuildReuse:
    """A run's `BuildReuse`: a pin directory in a run root under `tmp_path`."""
    return BuildReuse(pins_dir=tmp_path / "run" / "build-pins")


def pin_file_of(step: ROMSSimulation, reuse: BuildReuse) -> Path:
    assert reuse.pins_dir is not None
    return pin_path(reuse.pins_dir, APP_NAME, step._build_identity().digest())


def pin_of(step: ROMSSimulation, reuse: BuildReuse) -> RomsBuildPin:
    content = read_pin(pin_file_of(step, reuse))
    assert content is not None
    pin = RomsBuildPin.from_record(content)
    assert pin is not None
    return pin


def only_pin(reuse: BuildReuse) -> RomsBuildPin | None:
    """The one pin of the run, for a submit whose staging directory is gone."""
    assert reuse.pins_dir is not None
    files = list((reuse.pins_dir / APP_NAME).glob("*.json"))
    assert len(files) <= 1
    if not files:
        return None
    content = read_pin(files[0])
    assert content is not None
    return RomsBuildPin.from_record(content)


def first_step(step: ROMSSimulation, reuse: BuildReuse) -> None:
    """The first step of a run: it compiles, publishes and pins."""
    step._setup_code(build_reuse=reuse)
    step.build()


def start_next_step(step: ROMSSimulation) -> None:
    """Forget the first step's working directory, as another step starts empty."""
    shutil.rmtree(step.fs_manager.codebases_dir, ignore_errors=True)
    shutil.rmtree(step.fs_manager.compile_time_code_dir, ignore_errors=True)
    step.exe_path = None
    step._exe_hash = None
    step._run_pin = None
    step.codebase._working_copy = None
    for codebase in step.codebases:
        codebase._working_copy = None


class TestFirstStepPins:
    def test_it_compiles_publishes_and_pins(
        self,
        step: ROMSSimulation,
        compiling: mock.MagicMock,
        cache_home: Path,
        reuse: BuildReuse,
    ) -> None:
        first_step(step, reuse)

        assert len(makes(compiling)) == 1
        entry = entry_of(cache_home)
        pin = pin_of(step, reuse)
        assert pin.cache_digest == entry.name == KEY.digest()
        assert pin.identity_digest == step._build_identity().digest()
        assert pin.exe_sha256 == _get_sha256_hash(
            step._build_entry(entry).build_dir / ROMS_EXECUTABLE_NAME
        )
        assert pin.build_key == KEY.record()
        assert pin.namelist_schema.startswith("RomsNamelist")
        assert pin.step == step.name
        assert pin.history == ()
        assert leftovers(cache_home) == []

    def test_without_a_pin_directory_nothing_is_pinned(
        self,
        step: ROMSSimulation,
        compiling: mock.MagicMock,
        cache_home: Path,
        tmp_path: Path,
    ) -> None:
        first_step(step, BuildReuse())

        assert entry_of(cache_home).is_dir()
        assert not list(tmp_path.rglob("*.json.lock"))
        assert step._run_pin is None

    def test_an_older_release_publishes_and_pins_nothing(
        self,
        step: ROMSSimulation,
        compiling: mock.MagicMock,
        cache_home: Path,
        reuse: BuildReuse,
    ) -> None:
        step._setup_code(build_reuse=reuse)
        with mock.patch.object(step, "_reads_cppdefs_opt", return_value=True):
            step.build()

        assert not entry_of(cache_home).exists()
        assert read_pin(pin_file_of(step, reuse)) is None


class TestLaterStepAdoptsThePin:
    def test_it_adopts_without_staging_and_runs_the_same_executable(
        self,
        step: ROMSSimulation,
        compiling: mock.MagicMock,
        cache_home: Path,
        reuse: BuildReuse,
        caplog: pytest.LogCaptureFixture,
    ) -> None:
        first_step(step, reuse)
        first_hash = step._exe_hash
        start_next_step(step)
        mocks = step.attach_mocks  # type: ignore[attr-defined]
        gets = mocks["roms_get"].call_count
        caplog.set_level(logging.INFO, logger=step.log.name)

        step._setup_code(build_reuse=reuse)
        step.build()

        assert mocks["roms_get"].call_count == gets
        assert len(makes(compiling)) == 1
        assert not step.fs_manager.codebases_dir.exists()
        record = json.loads((build_dir_of(step) / BUILD_RECORD_NAME).read_text())
        assert record[BUILD_ORIGIN_ENTRY] == BuildOrigin.PINNED
        assert step._exe_hash == first_hash == pin_of(step, reuse).exe_sha256
        assert step.exe_path == build_dir_of(step) / ROMS_EXECUTABLE_NAME
        assert "environment differs" not in caplog.text
        assert pin_of(step, reuse).history == ()

    def test_a_module_difference_is_adopted_with_one_warning(
        self,
        step: ROMSSimulation,
        compiling: mock.MagicMock,
        cache_home: Path,
        reuse: BuildReuse,
        caplog: pytest.LogCaptureFixture,
    ) -> None:
        first_step(step, reuse)
        start_next_step(step)
        drifted = dataclasses.replace(KEY, modules=("gcc/14",))

        with mock.patch.object(step, "_compose_build_key", return_value=drifted):
            step._setup_code(build_reuse=reuse)

        warnings = [r for r in caplog.records if "environment differs" in r.message]
        assert len(warnings) == 1
        assert "modules" in warnings[0].message
        assert "keeps the run's ROMS build" in warnings[0].message
        assert step.exe_path == build_dir_of(step) / ROMS_EXECUTABLE_NAME
        assert len(makes(compiling)) == 1

    def test_a_build_mode_difference_is_another_identity_and_pin(
        self,
        step: ROMSSimulation,
        compiling: mock.MagicMock,
        cache_home: Path,
        reuse: BuildReuse,
        monkeypatch: pytest.MonkeyPatch,
    ) -> None:
        first_step(step, reuse)
        first_pin = pin_file_of(step, reuse)
        start_next_step(step)
        debug = dataclasses.replace(
            KEY, make_variables={**KEY.make_variables, "BUILD_MODE": "debug"}
        )
        monkeypatch.setenv("BUILD_MODE", "debug")

        with mock.patch.object(step, "_compose_build_key", return_value=debug):
            step._setup_code(build_reuse=reuse)
            step.build()

        assert len(makes(compiling)) == 2
        assert pin_file_of(step, reuse) != first_pin
        assert read_pin(first_pin) is not None
        assert pin_of(step, reuse).cache_digest == debug.digest()
        assert pin_of(step, reuse).history == ()

    def test_a_build_difference_in_the_pin_refuses_it(
        self,
        step: ROMSSimulation,
        compiling: mock.MagicMock,
        cache_home: Path,
        reuse: BuildReuse,
        caplog: pytest.LogCaptureFixture,
    ) -> None:
        """A pin whose key differs in what was built cannot be used."""
        first_step(step, reuse)
        pin_file = pin_file_of(step, reuse)
        start_next_step(step)
        content = read_pin(pin_file)
        assert content is not None
        content["build_key"]["make_variables"]["BUILD_MODE"] = "debug"
        pin_file.write_text(json.dumps(content))

        step._setup_code(build_reuse=reuse)

        assert "cannot be used" in caplog.text
        assert "make_variables.BUILD_MODE" in caplog.text


class TestPinnedEntryCannotBeUsed:
    def test_a_removed_entry_warns_compiles_and_moves_the_pin(
        self,
        step: ROMSSimulation,
        compiling: mock.MagicMock,
        cache_home: Path,
        reuse: BuildReuse,
        caplog: pytest.LogCaptureFixture,
    ) -> None:
        first_step(step, reuse)
        first = pin_of(step, reuse)
        shutil.rmtree(entry_of(cache_home))
        start_next_step(step)

        previous = compiling.side_effect

        def compile_again(cmd: str, cwd: Path | None = None, **kwargs: Any) -> None:
            previous(cmd, cwd=cwd, **kwargs)
            if cmd.startswith("make ") and cwd is not None:
                (cwd / ROMS_EXECUTABLE_NAME).write_text("compiled again")

        compiling.side_effect = compile_again

        step._setup_code(build_reuse=reuse)
        assert step.attach_mocks["roms_configure"].call_count == 2  # type: ignore[attr-defined]
        step.build()

        moved = [r for r in caplog.records if "pinned ROMS build" in r.message]
        assert len(moved) == 1
        assert "does not exist" in moved[0].message
        assert "the run's pin moves to it" in moved[0].message
        pin = pin_of(step, reuse)
        assert pin.exe_sha256 != first.exe_sha256
        assert [h["exe_sha256"] for h in pin.history] == [first.exe_sha256]
        assert pin.cache_digest == KEY.digest()

    def test_a_changed_executable_is_not_used(
        self,
        step: ROMSSimulation,
        compiling: mock.MagicMock,
        cache_home: Path,
        reuse: BuildReuse,
        caplog: pytest.LogCaptureFixture,
    ) -> None:
        first_step(step, reuse)
        (
            step._build_entry(entry_of(cache_home)).build_dir / ROMS_EXECUTABLE_NAME
        ).write_text("tampered")
        start_next_step(step)

        step._setup_code(build_reuse=reuse)

        assert "cannot be used" in caplog.text
        assert "SHA-256" in caplog.text
        assert step.attach_mocks["roms_configure"].call_count == 2  # type: ignore[attr-defined]

    def test_a_lock_timeout_leaves_the_pin(
        self,
        step: ROMSSimulation,
        compiling: mock.MagicMock,
        cache_home: Path,
        reuse: BuildReuse,
        caplog: pytest.LogCaptureFixture,
    ) -> None:
        step._setup_code(build_reuse=reuse)

        with mock.patch(
            "cstar.roms.build_pins.pin_locked", side_effect=LockTimeoutError("held")
        ):
            step.build()

        assert caplog.text.count("Could not lock the run's ROMS build pin") == 1
        assert step.exe_path is not None and step.exe_path.read_text() == "compiled"
        assert read_pin(pin_file_of(step, reuse)) is None


class TestStepsCompilingAtOnce:
    def test_the_step_that_loses_the_race_runs_the_pinned_build(
        self,
        step: ROMSSimulation,
        compiling: mock.MagicMock,
        cache_home: Path,
        reuse: BuildReuse,
    ) -> None:
        """Another step publishes and pins while this one compiles: this step swaps."""
        step._setup_code(build_reuse=reuse)
        entry = entry_of(cache_home)
        write_entry(entry, KEY.record(), exe_text="other job")
        other = RomsBuildPin.new(
            identity_digest=step._build_identity().digest(),
            cache_digest=entry.name,
            exe_sha256=_get_sha256_hash(
                RomsFileSystemManager(entry).compile_time_code_dir / "roms"
            ),
            build_key=KEY.record(),
            namelist_schema=SCHEMA_NAME,
            step="other",
        )
        assert create_pin(pin_file_of(step, reuse), other.record())

        step.build()

        exe = build_dir_of(step) / ROMS_EXECUTABLE_NAME
        assert exe.read_text() == "other job"
        assert step._exe_hash == other.exe_sha256
        record = json.loads((build_dir_of(step) / BUILD_RECORD_NAME).read_text())
        assert record[BUILD_ORIGIN_ENTRY] == BuildOrigin.PINNED
        assert pin_of(step, reuse) == other
        assert leftovers(cache_home) == []

    def test_a_lookup_hit_follows_a_pin_made_meanwhile(
        self,
        step: ROMSSimulation,
        compiling: mock.MagicMock,
        cache_home: Path,
        reuse: BuildReuse,
    ) -> None:
        """Whichever steps start together, one entry is published and one pin made."""
        first_step(step, reuse)
        pin = pin_of(step, reuse)
        start_next_step(step)
        # the lookup path: no pin is seen at first, one appears before it settles
        with mock.patch.object(step, "_adopt_run_pin", return_value=False):
            step._setup_code(build_reuse=reuse)

        assert pin_of(step, reuse) == pin
        assert step._exe_hash == pin.exe_sha256
        assert (
            len([p for p in entry_of(cache_home).parent.iterdir() if p.is_dir()]) == 1
        )


class TestBuildAheadPins:
    def test_it_pins_and_a_second_call_builds_nothing(
        self,
        ahead: tuple[mock.MagicMock, list[Path]],
        step: ROMSSimulation,
        cache_home: Path,
        reuse: BuildReuse,
        caplog: pytest.LogCaptureFixture,
    ) -> None:
        build, _ = ahead
        bp = mock.MagicMock()

        first = ROMSSimulation.build_ahead(bp, pins_dir=reuse.pins_dir)
        second = ROMSSimulation.build_ahead(bp, pins_dir=reuse.pins_dir)

        assert first == second == entry_of(cache_home)
        assert build.call_count == 1
        pin = only_pin(reuse)
        assert pin is not None
        assert pin.cache_digest == KEY.digest()
        assert pin.history == ()
        assert leftovers(cache_home) == []

    def test_without_a_pin_directory_no_pin_is_written(
        self,
        ahead: tuple[mock.MagicMock, list[Path]],
        step: ROMSSimulation,
        cache_home: Path,
        reuse: BuildReuse,
    ) -> None:
        ROMSSimulation.build_ahead(mock.MagicMock())

        assert only_pin(reuse) is None

    def test_rebuild_builds_again_and_moves_the_pin(
        self,
        ahead: tuple[mock.MagicMock, list[Path]],
        step: ROMSSimulation,
        cache_home: Path,
        reuse: BuildReuse,
    ) -> None:
        build, stagings = ahead
        bp = mock.MagicMock()
        ROMSSimulation.build_ahead(bp, pins_dir=reuse.pins_dir)
        first = only_pin(reuse)
        assert first is not None
        real = step._build_for_cache.side_effect  # type: ignore[attr-defined]

        def second_binary(key: Any) -> None:
            real(key)
            exe = RomsFileSystemManager(stagings[-1]).compile_time_code_dir / "roms"
            exe.write_text("second")
            record_path = exe.parent / BUILD_RECORD_NAME
            record = json.loads(record_path.read_text())
            record["exe_sha256"] = _get_sha256_hash(exe)
            record_path.write_text(json.dumps(record))

        step._build_for_cache.side_effect = second_binary  # type: ignore[attr-defined]
        ROMSSimulation.build_ahead(bp, rebuild=True, pins_dir=reuse.pins_dir)

        assert build.call_count == 2
        pin = only_pin(reuse)
        assert pin is not None
        assert pin.exe_sha256 != first.exe_sha256
        assert [h["exe_sha256"] for h in pin.history] == [first.exe_sha256]

    def test_a_rebuild_request_ignores_a_pin_made_for_another(
        self,
        ahead: tuple[mock.MagicMock, list[Path]],
        step: ROMSSimulation,
        cache_home: Path,
        reuse: BuildReuse,
    ) -> None:
        build, _ = ahead
        bp = mock.MagicMock()
        ROMSSimulation.build_ahead(bp, pins_dir=reuse.pins_dir)

        ROMSSimulation.build_ahead(
            bp, pins_dir=reuse.pins_dir, rebuild_request="attempt-1"
        )
        ROMSSimulation.build_ahead(
            bp, pins_dir=reuse.pins_dir, rebuild_request="attempt-1"
        )

        assert build.call_count == 2
        assert (only_pin(reuse) or pytest.fail("no pin")).rebuild_request == "attempt-1"

    def test_an_unusable_pin_is_replaced(
        self,
        ahead: tuple[mock.MagicMock, list[Path]],
        step: ROMSSimulation,
        cache_home: Path,
        reuse: BuildReuse,
        caplog: pytest.LogCaptureFixture,
    ) -> None:
        build, _ = ahead
        bp = mock.MagicMock()
        ROMSSimulation.build_ahead(bp, pins_dir=reuse.pins_dir)
        (entry_of(cache_home) / "input").rename(cache_home / "moved")  # ruin the entry

        ROMSSimulation.build_ahead(bp, pins_dir=reuse.pins_dir)

        assert build.call_count == 2
        assert "cannot be used" in caplog.text
        assert (only_pin(reuse) or pytest.fail("no pin")).cache_digest == KEY.digest()


def _pin_record(**changes):
    record = {
        "identity_digest": "i" * 8,
        "cache_digest": "c" * 8,
        "exe_sha256": "e" * 64,
        "build_key": {"ucla_roms_commit": "abc"},
        "namelist_schema": "RomsNamelistV0_17_0",
        "step": "s1",
        "pinned_at": "2026-12-10T00:00:00+00:00",
        "rebuild_request": "",
        "history": [{"cache_digest": "old"}],
    }
    record.update(changes)
    return record


def test_roms_build_pin_round_trips_through_its_record():
    pin = RomsBuildPin.from_record(_pin_record())

    assert pin is not None
    assert pin.cache_digest == "c" * 8
    assert pin.history == ({"cache_digest": "old"},)
    assert pin.record() == _pin_record()
    assert RomsBuildPin.from_record(pin.record()) == pin


def test_roms_build_pin_new_stamps_the_time():
    pin = RomsBuildPin.new(
        identity_digest="i",
        cache_digest="c",
        exe_sha256="e",
        build_key={},
        namelist_schema="S",
    )

    assert pin.step == "" and pin.rebuild_request == "" and pin.history == ()
    assert pin.pinned_at.endswith("+00:00")


@pytest.mark.parametrize(
    "changes",
    [
        {"identity_digest": ""},
        {"cache_digest": 3},
        {"exe_sha256": None},
        {"build_key": "text"},
        {"history": "text"},
        {"history": ["text"]},
        {"step": 5},
    ],
)
def test_roms_build_pin_from_record_is_none_when_malformed(changes):
    assert RomsBuildPin.from_record(_pin_record(**changes)) is None


def test_roms_build_pin_from_record_is_none_without_a_build_key():
    record = _pin_record()
    del record["build_key"]

    assert RomsBuildPin.from_record(record) is None


def test_roms_build_pin_from_record_defaults_optional_fields():
    record = _pin_record()
    for name in ("step", "pinned_at", "rebuild_request", "history"):
        del record[name]

    pin = RomsBuildPin.from_record(record)

    assert pin is not None and pin.step == "" and pin.history == ()
