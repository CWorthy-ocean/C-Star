"""Tests for the `offline-physics-from` directive and the history and average
output files it reads.
"""

import re
import types
import typing as t
from datetime import UTC, datetime, timedelta
from fnmatch import fnmatch
from pathlib import Path

import numpy as np
import pytest
import xarray as xr

from cstar.applications.core import ArtifactKind
from cstar.applications.ucla_roms.models import UclaRomsBlueprint
from cstar.applications.ucla_roms.transforms import (
    OfflinePhysicsDirective,
    step_output_files,
)
from cstar.base.exceptions import CstarError
from cstar.orchestration.manifest import Product, StepRecord, write_step_record
from cstar.orchestration.models import BlueprintIdentity
from cstar.orchestration.orchestration import LiveStep, LiveWorkplan, Workplan
from cstar.orchestration.serialization import deserialize
from cstar.orchestration.transforms import collect_directive_problems
from cstar.roms.file_system import RomsFileSystemManager
from cstar.roms.outputs import (
    OUTPUT_FILE_PATTERN,
    OUTPUT_STREAMS,
    AverageFile,
    HistoryFile,
    SurfaceFluxAverageFile,
    SurfaceFluxHistoryFile,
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


class TestSwflx:
    """The `swflx` key: the surface-flux stream holding the saved rain minus
    evaporation, listed in `forcing.offline_physics` after the physics.
    """

    FLX_HIS = "output_flx_his.20250101000000.nc"
    FLX_AVG = "output_flx_avg.20250101000000.nc"
    READ_SWFLX: t.ClassVar[dict[str, t.Any]] = {
        "offline_settings": {"offline_read_swflx": True}
    }

    @staticmethod
    def _directive(
        path: Path, swflx: str | None = "history"
    ) -> OfflinePhysicsDirective:
        """A directive that collected the physics and swflx files of `path`."""
        config = {OfflinePhysicsDirective.KEY_PATH: str(path)}
        if swflx is not None:
            config[OfflinePhysicsDirective.KEY_SWFLX] = swflx
        directive = OfflinePhysicsDirective(config)
        directive._generate_overrides()
        return directive

    @pytest.fixture
    def files(self, tmp_path: Path) -> Path:
        """Physics from day 0 to 12; swflx streams from day 1, one period later."""
        _write_physics(tmp_path / "output_his.20250101000000.nc", 0, 12)
        _write_physics(tmp_path / "output_avg.20250101000000.nc", 0, 12)
        _write_physics(tmp_path / self.FLX_HIS, 1, 12)
        _write_physics(tmp_path / self.FLX_AVG, 1, 12)
        (tmp_path / "output_bgc_dia_flx_his.20250101000000.nc").write_text("x")
        return tmp_path

    @pytest.mark.parametrize("swflx", ["history", "average"])
    def test_config_accepts_a_stream(
        self, swflx: str, single_step_workplan: Workplan
    ) -> None:
        step = single_step_workplan.steps[0]
        config = {"path": "p", "swflx": swflx}
        assert not OfflinePhysicsDirective.validate_directives(config, step)  # type: ignore[arg-type]

    @pytest.mark.parametrize("value", ["restart", None, ["history"], ""])
    def test_config_refuses_another_value(
        self, value: t.Any, single_step_workplan: Workplan
    ) -> None:
        step = single_step_workplan.steps[0]
        config = {"path": "p", "swflx": value}
        (problem,) = OfflinePhysicsDirective.validate_directives(config, step)  # type: ignore[arg-type]
        assert f"'swflx' is {value!r}; use one of history, average" in problem
        with pytest.raises(NotImplementedError, match="'swflx'"):
            OfflinePhysicsDirective(config)

    @pytest.mark.parametrize(
        ("swflx", "name"), [("history", FLX_HIS), ("average", FLX_AVG)]
    )
    def test_the_overrides_list_the_physics_then_the_swflx_files(
        self, files: Path, swflx: str, name: str
    ) -> None:
        directive = self._directive(files, swflx=swflx)
        overrides = directive._generate_overrides()
        data = overrides["forcing"]["offline_physics"]["data"]
        assert [Path(d["location"]).name for d in data] == [
            "output_his.20250101000000.nc",
            name,
        ]

    def test_without_the_key_only_the_physics_are_listed(self, files: Path) -> None:
        directive = self._directive(files, swflx=None)
        data = directive._generate_overrides()["forcing"]["offline_physics"]["data"]
        assert [Path(d["location"]).name for d in data] == [
            "output_his.20250101000000.nc"
        ]

    def test_the_stream_follows_the_swflx_key_not_the_kind(self, files: Path) -> None:
        config = {"path": str(files), "kind": "average", "swflx": "history"}
        data = OfflinePhysicsDirective(config)._generate_overrides()["forcing"][
            "offline_physics"
        ]["data"]
        assert [Path(d["location"]).name for d in data] == [
            "output_avg.20250101000000.nc",
            self.FLX_HIS,
        ]

    def test_other_streams_ending_alike_are_left_out(self, files: Path) -> None:
        assert [f.path.name for f in SurfaceFluxHistoryFile.in_directory(files)] == [
            self.FLX_HIS
        ]
        assert [f.path.name for f in SurfaceFluxAverageFile.in_directory(files)] == [
            self.FLX_AVG
        ]

    def test_a_source_without_the_stream_says_what_to_write(self, files: Path) -> None:
        (files / self.FLX_AVG).unlink()
        with pytest.raises(FileNotFoundError, match=r"output_flx_avg.*wrt_swflx"):
            self._directive(files, swflx="average")

    def test_a_record_lists_the_streams_as_output_and_only_that_stream_is_read(
        self, tmp_path: Path
    ) -> None:
        """These streams have no kind of their own: a step records them as `output`,
        beside other streams and the history, and only the named stream parses.
        """
        names = {
            ArtifactKind.output: [
                self.FLX_HIS,
                self.FLX_AVG,
                "output_bgc_dia_his.20250101000000.nc",
            ],
            ArtifactKind.history: ["output_his.20250101000000.nc"],
        }
        products = []
        for kind, kind_names in names.items():
            for name in kind_names:
                target = tmp_path / "output" / name
                target.parent.mkdir(exist_ok=True)
                target.write_bytes(b"x")
                products.append(Product(kind=kind, path=f"output/{name}"))
        write_step_record(
            tmp_path,
            StepRecord(
                step="online",
                application="ucla_roms",
                blueprint=BlueprintIdentity(
                    kind="Blueprint", application="ucla_roms", name="bp"
                ),
                outcome="completed",
                finished_at=datetime(2026, 10, 15, 12, tzinfo=UTC),
                products=products,
            ),
        )
        for file_cls, expected in (
            (SurfaceFluxHistoryFile, self.FLX_HIS),
            (SurfaceFluxAverageFile, self.FLX_AVG),
        ):
            found, source = step_output_files(
                file_cls, tmp_path, "online", (ArtifactKind.output,)
            )
            assert [f.path.name for f in found] == [expected]
            assert source.name != "output"  # read from the record, not searched

    def test_covering_files_pass(self, files: Path) -> None:
        self._directive(files).verify(_step(1, 10, self.READ_SWFLX))

    def test_a_run_starting_before_the_first_swflx_record_is_refused(
        self, files: Path
    ) -> None:
        """The first record is one output period after the online start."""
        with pytest.raises(CstarError, match="first record") as err:
            self._directive(files).verify(_step(0, 10, self.READ_SWFLX))
        assert "offline swflx files" in str(err.value)
        assert "one output period after its start" in str(err.value)

    def test_the_swflx_files_need_a_record_strictly_after_the_end(
        self, files: Path
    ) -> None:
        _write_physics(files / self.FLX_HIS, 1, 10)
        with pytest.raises(CstarError, match="not after end_date"):
            self._directive(files).verify(_step(1, 10, self.READ_SWFLX))

    def test_swflx_files_are_checked_on_their_own(self, files: Path) -> None:
        """Physics that cover do not excuse swflx files that leave a gap."""
        (files / self.FLX_HIS).unlink()
        _write_physics(files / "output_flx_his.20250101000000.nc", 1, 3)
        _write_physics(files / "output_flx_his.20250111000000.nc", 9, 12)
        with pytest.raises(CstarError, match="no record between"):
            self._directive(files).verify(_step(1, 10, self.READ_SWFLX))

    def test_swflx_without_read_swflx_is_refused(self, files: Path) -> None:
        with pytest.raises(CstarError, match="offline_read_swflx = true"):
            self._directive(files).verify(_step(1, 10))

    @pytest.mark.parametrize("value", [False, "false", 0])
    def test_swflx_with_read_swflx_not_true_is_refused(
        self, files: Path, value: t.Any
    ) -> None:
        overrides = {"offline_settings": {"offline_read_swflx": value}}
        with pytest.raises(CstarError, match="does not set"):
            self._directive(files).verify(_step(1, 10, overrides))

    @pytest.mark.parametrize("value", ["true", 1, "T"])
    def test_read_swflx_is_read_as_the_namelist_model_reads_it(
        self, files: Path, value: t.Any
    ) -> None:
        """The model coerces these to true, so they are not refused here."""
        overrides = {"offline_settings": {"offline_read_swflx": value}}
        self._directive(files).verify(_step(1, 10, overrides))
        with pytest.raises(CstarError, match="names no swflx"):
            self._directive(files, swflx=None).verify(_step(1, 10, overrides))

    def test_invalid_offline_settings_are_left_to_the_prechecks(
        self, files: Path
    ) -> None:
        overrides = {"offline_settings": {"offline_read_swflx": "maybe"}}
        self._directive(files).verify(_step(1, 10, overrides))
        self._directive(files, swflx=None).verify(_step(1, 10, overrides))

    def test_the_start_hint_is_only_for_files_that_start_late(
        self, files: Path
    ) -> None:
        """A gap, a missing time variable and a late end do not carry it."""
        with pytest.raises(CstarError) as late:
            self._directive(files).verify(_step(0, 10, self.READ_SWFLX))
        assert "one output period after its start" in str(late.value)

        (files / self.FLX_HIS).unlink()
        _write_physics(files / "output_flx_his.20250101000000.nc", 1, 3)
        _write_physics(files / "output_flx_his.20250111000000.nc", 9, 12)
        with pytest.raises(CstarError, match="no record between") as gap:
            self._directive(files).verify(_step(1, 10, self.READ_SWFLX))
        assert "output period" not in str(gap.value)

        _write_physics(files / "output_flx_his.20250101000000.nc", 1, 12)
        (files / "output_flx_his.20250111000000.nc").unlink()
        _write_physics(
            files / "output_flx_his.20250101000000.nc", 1, 12, time_name="t_phys"
        )
        with pytest.raises(CstarError, match="offline_time_name") as missing:
            self._directive(files).verify(_step(1, 10, self.READ_SWFLX))
        assert "output period" not in str(missing.value)

        _write_physics(files / "output_flx_his.20250101000000.nc", 1, 10)
        with pytest.raises(CstarError, match="not after end_date") as early:
            self._directive(files).verify(_step(1, 10, self.READ_SWFLX))
        assert "output period" not in str(early.value)

    def test_read_swflx_without_the_key_is_refused(self, files: Path) -> None:
        directive = self._directive(files, swflx=None)
        with pytest.raises(CstarError, match="names no swflx") as err:
            directive.verify(_step(1, 10, self.READ_SWFLX))
        assert "would have no swflx" in str(err.value)

    def test_neither_passes(self, files: Path) -> None:
        self._directive(files, swflx=None).verify(_step(1, 10))

    def test_a_step_source_reads_the_streams_the_record_lists_as_output(
        self,
        tmp_path: Path,
        bp_templates_dir: Path,
        hello_world_bp_path: Path,
        mock_run_id: str,
    ) -> None:
        """The record is read first, under the `output` kind: a file in the output
        directory that the record does not list is not collected (a search of the
        directory would find it).
        """
        config = {"step": "online", "swflx": "history"}
        plan, child, fsm = _plan_with_producer(
            tmp_path, bp_templates_dir, hello_world_bp_path, mock_run_id, config
        )
        listed, unlisted = self.FLX_HIS, "output_flx_his.20250201000000.nc"
        for name in (listed, unlisted):
            (fsm.output_dir / name).write_text("x")
        write_step_record(
            fsm.root_dir,
            StepRecord(
                step="online",
                application="ucla_roms",
                blueprint=BlueprintIdentity(
                    kind="Blueprint", application="ucla_roms", name="bp"
                ),
                outcome="completed",
                finished_at=datetime(2026, 10, 15, 12, tzinfo=UTC),
                products=[
                    Product(kind=ArtifactKind.output, path=f"output/{listed}"),
                    Product(
                        kind=ArtifactKind.history,
                        path="output/output_his.20250101000000.nc",
                    ),
                ],
            ),
        )
        data = OfflinePhysicsDirective(config, workplan=plan)._generate_overrides()[
            "forcing"
        ]["offline_physics"]["data"]
        assert [Path(d["location"]).name for d in data] == [
            "output_his.20250101000000.nc",
            listed,
        ]
