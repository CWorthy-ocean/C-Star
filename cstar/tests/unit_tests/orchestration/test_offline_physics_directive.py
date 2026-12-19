"""Tests for the `offline-physics-from` directive and the history and average
output files it reads.
"""

import re
import types
import typing as t
from datetime import datetime, timedelta
from fnmatch import fnmatch
from pathlib import Path

import numpy as np
import pytest
import xarray as xr

from cstar.applications.core import ArtifactKind
from cstar.applications.ucla_roms.models import UclaRomsBlueprint
from cstar.applications.ucla_roms.transforms import (
    OfflinePhysicsDirective,
)
from cstar.base.exceptions import CstarError
from cstar.orchestration.orchestration import LiveStep, LiveWorkplan, Workplan
from cstar.orchestration.serialization import deserialize
from cstar.orchestration.transforms import collect_directive_problems
from cstar.roms.file_system import RomsFileSystemManager
from cstar.roms.outputs import (
    OUTPUT_FILE_PATTERN,
    OUTPUT_STREAMS,
    AverageFile,
    HistoryFile,
)

REF = datetime(2025, 1, 1)
SECONDS_PER_DAY = 86400.0


def _write_physics(
    path: Path,
    first: float,
    last: float,
    *,
    units: str | None = "second",
    time_name: str = "ocean_time",
) -> Path:
    """Write a small file with daily records from day `first` to `last` (days
    after 2025-01-01), the time stored in `units`.
    """
    path.parent.mkdir(parents=True, exist_ok=True)
    days = np.arange(first, last + 1.0)
    factor = SECONDS_PER_DAY if units and units.startswith("sec") else 1.0
    attrs = {} if units is None else {"units": units}
    xr.Dataset(
        {time_name: (time_name, days * factor, attrs)},
        attrs={"model_reference_date": "2025-01-01 00:00:00"},
    ).to_netcdf(path)
    return path


def _step(start: float, end: float, overrides: dict[str, t.Any] | None = None) -> t.Any:
    """A minimal step exposing the run window and the blueprint's overrides."""
    runtime = types.SimpleNamespace(
        start_date=REF + timedelta(days=start), end_date=REF + timedelta(days=end)
    )
    return types.SimpleNamespace(
        blueprint=types.SimpleNamespace(
            runtime_params=runtime, namelist_overrides=overrides or {}
        )
    )


def _verify(path: Path, start: float, end: float, **kw: t.Any) -> None:
    directive = OfflinePhysicsDirective({OfflinePhysicsDirective.KEY_PATH: str(path)})
    directive._files = HistoryFile.in_directory(path)
    directive.verify(_step(start, end, **kw))


def test_search_leaves_out_other_streams_ending_alike(tmp_path: Path) -> None:
    """`output_bgc_dia_his` is not the history the physics come from."""
    for name in (
        "output_his.20250101000000.nc",
        "output_bgc_dia_his.20250101000000.nc",
        "output_avg.20250101000000.nc",
    ):
        (tmp_path / name).write_text("x")
    assert [f.path.name for f in HistoryFile.in_directory(tmp_path)] == [
        "output_his.20250101000000.nc"
    ]
    assert [f.path.name for f in AverageFile.in_directory(tmp_path)] == [
        "output_avg.20250101000000.nc"
    ]


@pytest.mark.parametrize(
    ("name", "kind"),
    [
        ("output_his.20250101000000.nc", ArtifactKind.history),
        ("output_avg.20250101000000.nc", ArtifactKind.average),
        ("output_bgc_dia_his.20250101000000.nc", ArtifactKind.output),
    ],
)
def test_output_streams_still_classify_history_and_average(
    name: str, kind: ArtifactKind
) -> None:
    """The stems are spelled from the classes' suffixes and keep their kinds."""
    match = OUTPUT_FILE_PATTERN.match(name)
    assert match is not None
    row = next((r for r in OUTPUT_STREAMS if fnmatch(match["stem"], r[0])), None)
    assert (row[1] if row else ArtifactKind.output) is kind


def test_workplan_check_accepts_the_directive(
    tmp_path: Path, hello_world_bp_path: Path
) -> None:
    """`ucla_roms` lists the directive, so schedule-time validation (what
    `cstar workplan check` runs) accepts it and reports a bad `kind`.
    """

    def step(name: str, config: dict[str, str], depends_on: list[str]) -> LiveStep:
        return LiveStep(
            name=name,
            application="ucla_roms",
            blueprint=hello_world_bp_path.as_posix(),
            working_dir=tmp_path / name,
            depends_on=depends_on,
            directives={OfflinePhysicsDirective.key(): config},
        )

    producer = step("online", {"path": "x"}, [])
    good = step("good", {"step": "online", "kind": "average"}, ["online"])
    assert collect_directive_problems([producer, good]) == []

    bad = step("bad", {"step": "online", "kind": "bogus"}, ["online"])
    (problem,) = collect_directive_problems([producer, bad])
    assert "'kind' is 'bogus'" in problem
    assert "not a directive of application" not in problem


@pytest.mark.parametrize(
    ("config", "expected"),
    [
        pytest.param({"kind": "history"}, "supported", id="kind without a source"),
        pytest.param({"path": "p", "unknown": "x"}, "supported", id="unknown key"),
        pytest.param({"path": "p", "step": "s"}, "mutually exclusive", id="both"),
        pytest.param({"step": " ; "}, "no offline physics source", id="empty step"),
        pytest.param(
            {"path": "p", "kind": "restart"}, "'kind' is 'restart'", id="bad kind"
        ),
        pytest.param({"step": "s", "kind": None}, "'kind' is None", id="null kind"),
        pytest.param(
            {"step": "s", "kind": ["history"]}, "'kind' is ['history']", id="list kind"
        ),
    ],
)
def test_config_problems(
    config: dict[str, str | None], expected: str, single_step_workplan: Workplan
) -> None:
    step = single_step_workplan.steps[0]
    problems = OfflinePhysicsDirective.validate_directives(config, step)  # type: ignore[arg-type]
    assert len(problems) == 1
    assert expected in problems[0]
    with pytest.raises(NotImplementedError, match=re.escape(expected)):
        OfflinePhysicsDirective(config)


@pytest.mark.parametrize("config", [{"path": "p"}, {"step": "s", "kind": "average"}])
def test_config_accepts_a_source_with_or_without_kind(
    config: dict[str, str], single_step_workplan: Workplan
) -> None:
    step = single_step_workplan.steps[0]
    assert not OfflinePhysicsDirective.validate_directives(config, step)  # type: ignore[arg-type]
    assert OfflinePhysicsDirective.referenced_steps(config) == (
        [config["step"]] if "step" in config else ()
    )


@pytest.mark.parametrize(
    ("kind_config", "prefix"),
    [
        ({}, "output_his"),
        ({"kind": "history"}, "output_his"),
        ({"kind": "average"}, "output_avg"),
    ],
)
def test_path_sets_forcing_only_by_kind(
    single_step_workplan: Workplan,
    tmp_path: Path,
    kind_config: dict[str, str],
    prefix: str,
) -> None:
    """The kind picks the files; the directive sets `forcing.offline_physics` only."""
    for name in (
        "output_his.20250101000000.nc",
        "output_avg.20250101000000.nc",
        "output_bgc_dia_his.20250101000000.nc",
    ):
        (tmp_path / name).write_text("x")
    step = single_step_workplan.steps[0]
    step.blueprint_overrides.clear()
    before = deserialize(step.blueprint_path, UclaRomsBlueprint)
    assert before.forcing.offline_physics is None

    transform = OfflinePhysicsDirective({"path": str(tmp_path), **kind_config})
    assert set(transform._system_overrides) == {"forcing"}
    after = deserialize(transform(step)[0].blueprint_path, UclaRomsBlueprint)

    assert after.forcing.offline_physics is not None
    data = after.forcing.offline_physics.data
    assert [Path(d.location).name for d in data] == [f"{prefix}.20250101000000.nc"]
    assert not data[0].partitioned
    assert after.forcing.boundary == before.forcing.boundary
    assert after.forcing.carbonate_sensitivity is None


def _plan_with_producer(
    tmp_path: Path,
    bp_templates_dir: Path,
    hello_world_bp_path: Path,
    run_id: str,
    config: dict[str, str],
) -> tuple[LiveWorkplan, LiveStep, RomsFileSystemManager]:
    producer = LiveStep(
        name="online",
        application="hello_world",
        blueprint=hello_world_bp_path.as_posix(),
        working_dir=tmp_path / run_id / "online",
    )
    fsm = RomsFileSystemManager(producer.fsm.root_dir)
    fsm.prepare()
    for name in ("output_his.20250101000000.nc", "output_avg.20250101000000.nc"):
        (fsm.output_dir / name).write_text("x")

    bp_path = tmp_path / "child_bp.yaml"
    bp_path.write_text(
        (bp_templates_dir / "blueprint.yaml")
        .read_text()
        .replace("working_dir: .", f"working_dir: {tmp_path}")
    )
    child = LiveStep(
        name="child",
        application="roms_marbl",
        blueprint=bp_path.as_posix(),
        working_dir=tmp_path / run_id / "child",
        directives={OfflinePhysicsDirective.key(): dict(config)},
    )
    plan = LiveWorkplan(name="offline", description="d", steps=[producer, child])
    return plan, child, fsm


@pytest.mark.parametrize(
    ("kind_config", "name"),
    [
        ({}, "output_his.20250101000000.nc"),
        ({"kind": "average"}, "output_avg.20250101000000.nc"),
    ],
)
def test_step_source_reads_the_producers_output_by_kind(
    tmp_path: Path,
    bp_templates_dir: Path,
    hello_world_bp_path: Path,
    mock_run_id: str,
    kind_config: dict[str, str],
    name: str,
) -> None:
    config = {"step": "online", **kind_config}
    plan, child, fsm = _plan_with_producer(
        tmp_path, bp_templates_dir, hello_world_bp_path, mock_run_id, config
    )
    altered = OfflinePhysicsDirective(config, workplan=plan)(child)[0]
    bp = deserialize(altered.blueprint_path, UclaRomsBlueprint)
    assert bp.forcing.offline_physics is not None
    (entry,) = bp.forcing.offline_physics.data
    assert Path(entry.location) == fsm.output_dir / name


def test_a_source_without_files_of_the_kind_says_what_to_write(
    tmp_path: Path,
    bp_templates_dir: Path,
    hello_world_bp_path: Path,
    mock_run_id: str,
) -> None:
    config = {"step": "online", "kind": "average"}
    plan, child, fsm = _plan_with_producer(
        tmp_path, bp_templates_dir, hello_world_bp_path, mock_run_id, config
    )
    (fsm.output_dir / "output_avg.20250101000000.nc").unlink()
    with pytest.raises(FileNotFoundError, match="output_avg"):
        OfflinePhysicsDirective(config, workplan=plan)(child)


class TestVerify:
    """`verify`: a record at or before the start, one strictly after the end."""

    @pytest.mark.parametrize("units", ["second", "days"])
    def test_covering_files_pass(self, tmp_path: Path, units: str) -> None:
        _write_physics(tmp_path / "output_his.20250101000000.nc", 0, 11, units=units)
        _verify(tmp_path, 1, 10)

    def test_last_record_at_the_end_is_refused(self, tmp_path: Path) -> None:
        """Strict end: the last step reads the record after the last time step."""
        _write_physics(tmp_path / "output_his.20250101000000.nc", 0, 10)
        with pytest.raises(CstarError, match="not after end_date") as err:
            _verify(tmp_path, 1, 10)
        assert "offline physics files" in str(err.value)

    def test_first_record_after_the_start_is_refused(self, tmp_path: Path) -> None:
        _write_physics(tmp_path / "output_his.20250101000000.nc", 2, 12)
        with pytest.raises(CstarError, match="first record"):
            _verify(tmp_path, 1, 10)

    def test_first_record_at_the_start_passes(self, tmp_path: Path) -> None:
        _write_physics(tmp_path / "output_his.20250101000000.nc", 1, 12)
        _verify(tmp_path, 1, 10)

    def test_a_gap_between_files_is_refused(self, tmp_path: Path) -> None:
        _write_physics(tmp_path / "output_his.20250101000000.nc", 0, 3)
        _write_physics(tmp_path / "output_his.20250111000000.nc", 9, 12)
        with pytest.raises(CstarError, match="no record between"):
            _verify(tmp_path, 1, 10)

    def test_the_time_name_comes_from_the_overrides(self, tmp_path: Path) -> None:
        _write_physics(
            tmp_path / "output_his.20250101000000.nc", 0, 12, time_name="t_phys"
        )
        overrides = {"offline_settings": {"offline_time_name": "t_phys"}}
        _verify(tmp_path, 1, 10, overrides=overrides)

    def test_a_missing_time_variable_names_the_namelist_key(
        self, tmp_path: Path
    ) -> None:
        _write_physics(
            tmp_path / "output_his.20250101000000.nc", 0, 12, time_name="t_phys"
        )
        with pytest.raises(CstarError, match="offline_settings.offline_time_name"):
            _verify(tmp_path, 1, 10)

    @pytest.mark.parametrize("units", [None, "minutes since 1900-01-01"])
    def test_units_that_are_neither_seconds_nor_days_are_refused(
        self, tmp_path: Path, units: str | None
    ) -> None:
        _write_physics(tmp_path / "output_his.20250101000000.nc", 0, 12, units=units)
        with pytest.raises(CstarError, match="not seconds, hours or days"):
            _verify(tmp_path, 1, 10)
