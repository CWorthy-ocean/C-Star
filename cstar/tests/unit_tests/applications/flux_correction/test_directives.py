"""The directives of the flux_correction step: `offline-settings-from` on the flux
step and `flux-correction-from` on the offline step.

Smoke tests of the wiring on a four-step workplan (forge, online, flux, offline).
"""

import typing as t
from datetime import UTC, datetime
from pathlib import Path

import netCDF4
import numpy as np
import pytest
import xarray as xr
import yaml

from cstar.applications.flux_correction.blueprint import FluxCorrectionBlueprint
from cstar.applications.flux_correction.directives import OfflineSettingsDirective
from cstar.applications.flux_correction.run import make_correction
from cstar.applications.ucla_roms.models import UclaRomsBlueprint
from cstar.applications.ucla_roms.transforms import FluxCorrectionDirective
from cstar.base.exceptions import CstarError
from cstar.orchestration.manifest import (
    BlueprintIdentity,
    Product,
    StepRecord,
    write_step_record,
)
from cstar.orchestration.orchestration import LiveStep, LiveWorkplan
from cstar.orchestration.serialization import load_blueprint, serialize
from cstar.orchestration.transforms import (
    DirectiveConfig,
    collect_directive_problems,
)
from cstar.roms.input_dataset import FLUX_CORRECTION_FILENAME
from cstar.roms.namelist import offline_settings_of
from cstar.roms.simulation import ROMSSimulation
from cstar.tests.unit_tests.applications.flux_correction import offline

START = datetime(2025, 1, 1)
END = datetime(2025, 1, 3)
DAY = 86400.0


def write_physics(path: Path, days: float) -> None:
    """Write a stream file with daily records from the start to `days` later."""
    path.parent.mkdir(parents=True, exist_ok=True)
    t_s = np.arange(0.0, days + 1.0) * DAY
    xr.Dataset(
        {"ocean_time": ("ocean_time", t_s, {"units": "second"})},
        attrs={"model_reference_date": "2025-01-01 00:00:00"},
    ).to_netcdf(path)


class Plan(t.NamedTuple):
    """A forge, online, flux and offline workplan, on disk."""

    workplan: LiveWorkplan
    root: Path
    flux: LiveStep
    offline: LiveStep


def make_plan(
    tmp_path: Path,
    *,
    days: float = 4.0,
    flux_depends_on: tuple[str, ...] = ("forge", "online"),
    online_depends_on: tuple[str, ...] = ("forge",),
    offline_flux: str = "flux",
    deferred: bool = False,
) -> Plan:
    root = tmp_path / "run"
    blueprint = offline.offline_blueprint("offline", root / "offline")
    blueprint["runtime_params"] = {"start_date": START, "end_date": END}
    blueprint["valid_start_date"] = datetime(2024, 12, 1)
    blueprint["valid_end_date"] = datetime(2025, 2, 1)
    blueprint["namelist_overrides"]["offline_settings"]["offline_read_swflx"] = True
    (root / "offline").mkdir(parents=True)
    (root / "forge" / "output").mkdir(parents=True)
    forge_bp = offline.write_blueprint(
        root / "forge" / "output" / "B_forge.yaml", blueprint
    )
    write_physics(root / "online" / "output" / "output_his.20250101000000.nc", days)
    write_physics(root / "online" / "output" / "output_flx_his.20250101000000.nc", days)

    flux_bp = FluxCorrectionBlueprint(
        name="flux", description="d", working_dir=root / "flux"
    )
    (root / "flux").mkdir()
    flux_bp_path = root / "flux_blueprint.yaml"
    serialize(flux_bp_path, flux_bp)

    def step(name: str, application: str, **kw: t.Any) -> LiveStep:
        kw.setdefault("blueprint", forge_bp.as_posix())
        return LiveStep(
            name=name, application=application, working_dir=root / name, **kw
        )

    steps = [
        step("forge", "hello_world"),
        step("online", "hello_world", depends_on=list(online_depends_on)),
        step(
            "flux",
            "flux_correction",
            blueprint=flux_bp_path.as_posix(),
            depends_on=list(flux_depends_on),
            directives={OfflineSettingsDirective.key(): {"step": "offline"}},
        ),
        step(
            "offline",
            "ucla_roms",
            blueprint={"from_step": "forge"} if deferred else forge_bp.as_posix(),
            depends_on=["forge", "online", "flux"],
            directives={
                "apply-overrides": {
                    "overrides": {"working_dir": str(root / "offline")},
                    "application": "ucla_roms",
                },
                "offline-physics-from": {"step": "online", "swflx": "history"},
                FluxCorrectionDirective.key(): {"step": offline_flux},
            },
        ),
    ]
    workplan = LiveWorkplan(name="plan", description="d", steps=steps)
    return Plan(workplan, root, steps[2], steps[3])


@pytest.mark.parametrize("deferred", [False, True], ids=["path", "deferred"])
def test_the_flux_step_builds_the_offline_blueprint(
    tmp_path: Path, deferred: bool
) -> None:
    plan = make_plan(tmp_path, deferred=deferred)
    directive = OfflineSettingsDirective({"step": "offline"}, workplan=plan.workplan)
    (updated,) = directive(plan.flux)

    flux = load_blueprint(updated.blueprint_path, FluxCorrectionBlueprint)
    bp = load_blueprint(Path(flux.offline_blueprint), UclaRomsBlueprint)
    assert bp.forcing.offline_physics is not None
    assert [Path(d.location).name for d in bp.forcing.offline_physics.data] == [
        "output_his.20250101000000.nc",
        "output_flx_his.20250101000000.nc",
    ]
    # the correction is what this step makes, so the blueprint has none
    assert bp.forcing.offline_flux_correction is None
    assert "offline_flux_cor" not in bp.namelist_overrides["offline_settings"]
    # every blueprint written on the way is in the flux step's directory
    assert Path(flux.offline_blueprint).is_relative_to(plan.root / "flux")
    assert list((plan.root / "offline").iterdir()) == []


def test_it_applies_inside_the_directives_of_the_flux_step(tmp_path: Path) -> None:
    """The directive applies directives itself; both go through `apply_directives`."""
    plan = make_plan(tmp_path)
    file = tmp_path / "directives.yaml"
    file.write_text(yaml.safe_dump({"directives": plan.flux.directives}))
    final = DirectiveConfig.apply_directives(
        str(file), str(plan.flux.blueprint_path), workplan=plan.workplan
    )
    flux = load_blueprint(Path(final), FluxCorrectionBlueprint)
    assert Path(flux.offline_blueprint).is_file()


def test_physics_that_does_not_cover_the_run_stops_the_flux_step(
    tmp_path: Path,
) -> None:
    plan = make_plan(tmp_path, days=1.0)  # the offline run ends after day 2
    directive = OfflineSettingsDirective({"step": "offline"}, workplan=plan.workplan)
    with pytest.raises(CstarError, match="do not cover the run"):
        directive(plan.flux)


def test_a_workplan_that_suits_the_directive_has_no_problem(tmp_path: Path) -> None:
    plan = make_plan(tmp_path)
    assert collect_directive_problems(list(plan.workplan.steps)) == []


def test_the_offline_step_must_name_the_flux_step(tmp_path: Path) -> None:
    plan = make_plan(tmp_path, offline_flux="online")
    problems = collect_directive_problems(list(plan.workplan.steps))
    assert any(
        "step 'offline' must name this step" in p and "'flux'" in p for p in problems
    ), problems


def test_the_flux_step_must_depend_on_what_the_offline_step_reads(
    tmp_path: Path,
) -> None:
    plan = make_plan(tmp_path, flux_depends_on=("forge",))
    (problem,) = collect_directive_problems(list(plan.workplan.steps))
    assert "'online'" in problem and "not an upstream dependency" in problem


def test_the_flux_step_must_depend_on_the_step_that_makes_the_offline_blueprint(
    tmp_path: Path,
) -> None:
    """An offline blueprint of ``{from_step: forge}`` is read from forge's output."""
    plan = make_plan(
        tmp_path,
        deferred=True,
        online_depends_on=(),
        flux_depends_on=("online",),
    )
    (problem,) = collect_directive_problems(list(plan.workplan.steps))
    assert "'forge'" in problem and "not an upstream dependency" in problem


@pytest.mark.parametrize(
    ("config", "expected"),
    [
        ({"step": "nowhere"}, "not a step of this workplan"),
        ({"step": "online"}, "runs 'hello_world'"),
        ({"step": "offline", "kind": "x"}, "supported configuration"),
        ({}, "supported configuration"),
    ],
)
def test_the_config_is_checked_at_schedule_time(
    tmp_path: Path, config: dict[str, str], expected: str
) -> None:
    plan = make_plan(tmp_path)
    flux = LiveStep.from_step(
        plan.flux, update={"directives": {OfflineSettingsDirective.key(): config}}
    )
    steps = [s if s.name != "flux" else flux for s in plan.workplan.steps]
    assert any(expected in p for p in collect_directive_problems(steps))


def make_correction_step(plan: Plan) -> Path:
    """Write a correction file into the flux step's output; the step has no record."""
    output = plan.root / "flux" / "output"
    output.mkdir(parents=True, exist_ok=True)
    file = output / FLUX_CORRECTION_FILENAME
    file.write_bytes(b"x")
    return file


def test_flux_correction_from_a_step(tmp_path: Path) -> None:
    plan = make_plan(tmp_path)
    file = make_correction_step(plan)
    directive = FluxCorrectionDirective({"step": "flux"}, workplan=plan.workplan)
    assert directive._system_overrides == {
        "forcing": {
            "offline_flux_correction": {
                "data": [{"location": file.as_posix(), "partitioned": False}]
            }
        },
        "namelist_overrides": {"offline_settings": {"offline_flux_cor": True}},
    }


@pytest.mark.parametrize("as_file", [True, False], ids=["file", "directory"])
def test_flux_correction_from_a_path(tmp_path: Path, as_file: bool) -> None:
    plan = make_plan(tmp_path)
    file = make_correction_step(plan)
    directive = FluxCorrectionDirective({"path": str(file if as_file else file.parent)})
    (location,) = directive._system_overrides["forcing"]["offline_flux_correction"][
        "data"
    ]
    assert location["location"] == file.as_posix()


def test_flux_correction_from_a_step_that_has_not_run(tmp_path: Path) -> None:
    plan = make_plan(tmp_path)
    (plan.root / "flux" / "output").mkdir()
    with pytest.raises(FileNotFoundError, match="writes `flux_correction.nc`"):
        FluxCorrectionDirective({"step": "flux"}, workplan=plan.workplan)


def test_flux_correction_from_the_wrong_application(tmp_path: Path) -> None:
    plan = make_plan(tmp_path)
    with pytest.raises(CstarError, match="'hello_world'.*flux_correction"):
        FluxCorrectionDirective({"step": "online"}, workplan=plan.workplan)


@pytest.mark.parametrize(
    ("config", "expected"),
    [
        ({"step": "a;b"}, "exactly one correction file"),
        ({"path": "a;b"}, "exactly one correction file"),
        ({"path": "a", "step": "b"}, "mutually exclusive"),
        ({}, "supported configuration"),
    ],
)
def test_flux_correction_from_config(
    tmp_path: Path, config: dict[str, str], expected: str
) -> None:
    plan = make_plan(tmp_path)
    problems = FluxCorrectionDirective.validate_directives(config, plan.offline)
    assert any(expected in p for p in problems)
    if config:
        with pytest.raises(NotImplementedError, match=expected):
            FluxCorrectionDirective(config, workplan=plan.workplan)


def record_products(plan: Plan, *paths: str, role: str = "flux_correction") -> None:
    """Write the flux step's record listing `paths` (made on disk) as correction files."""
    root = plan.root / "flux"
    for path in paths:
        (root / path).parent.mkdir(parents=True, exist_ok=True)
        (root / path).write_bytes(b"x")
    write_step_record(
        root,
        StepRecord(
            step="flux",
            application="flux_correction",
            blueprint=BlueprintIdentity(
                kind="Blueprint", application="flux_correction", name="flux"
            ),
            outcome="completed",
            finished_at=datetime(2026, 1, 1, tzinfo=UTC),
            products=[
                Product(
                    kind="analysis",
                    path=path,
                    metadata={"role": role},
                )
                for path in paths
            ],
        ),
    )


def test_flux_correction_from_a_recorded_step(tmp_path: Path) -> None:
    """The file the record lists is the one used, not a file of the same name elsewhere."""
    plan = make_plan(tmp_path)
    record_products(plan, "output/flux_correction.nc")
    directive = FluxCorrectionDirective({"step": "flux"}, workplan=plan.workplan)
    (location,) = directive._system_overrides["forcing"]["offline_flux_correction"][
        "data"
    ]
    assert (
        location["location"]
        == (plan.root / "flux/output/flux_correction.nc").as_posix()
    )


def test_a_record_with_two_correction_files_is_refused(tmp_path: Path) -> None:
    plan = make_plan(tmp_path)
    record_products(plan, "output/flux_correction.nc", "output/second.nc")
    with pytest.raises(CstarError, match="lists 2 flux correction files"):
        FluxCorrectionDirective({"step": "flux"}, workplan=plan.workplan)


def test_a_recorded_file_that_is_missing_is_refused(tmp_path: Path) -> None:
    plan = make_plan(tmp_path)
    record_products(plan, "output/flux_correction.nc")
    (plan.root / "flux/output/flux_correction.nc").unlink()
    with pytest.raises(CstarError, match="flux_correction.nc.*missing"):
        FluxCorrectionDirective({"step": "flux"}, workplan=plan.workplan)


@pytest.mark.parametrize(
    "order",
    [
        ("continue-from", "offline-physics-from", "flux-correction-from"),
        ("flux-correction-from", "offline-physics-from", "continue-from"),
        ("offline-physics-from", "flux-correction-from", "continue-from"),
    ],
)
def test_flux_correction_from_composes_with_the_other_offline_directives(
    tmp_path: Path, order: tuple[str, ...]
) -> None:
    """In any order, the blueprint has the physics, the restart start and the correction."""
    plan = make_plan(tmp_path)
    file = make_correction_step(plan)
    (plan.root / "online" / "output" / "output_rst.20250101120000.nc").write_bytes(b"x")
    configs = {
        "continue-from": {"step": "online"},
        "offline-physics-from": {"step": "online", "swflx": "history"},
        "flux-correction-from": {"step": "flux"},
    }
    directives: dict[str, t.Any] = {
        "apply-overrides": plan.offline.directives["apply-overrides"],
        **{key: configs[key] for key in order},
    }
    directives_file = tmp_path / "directives.yaml"
    directives_file.write_text(yaml.safe_dump({"directives": directives}))
    final = DirectiveConfig.apply_directives(
        str(directives_file), str(plan.offline.blueprint_path), workplan=plan.workplan
    )
    bp = load_blueprint(Path(final), UclaRomsBlueprint)
    assert bp.forcing.offline_flux_correction is not None
    assert [d.location for d in bp.forcing.offline_flux_correction.data] == [
        file.as_posix()
    ]
    assert bp.namelist_overrides["offline_settings"]["offline_flux_cor"] is True
    assert bp.forcing.offline_physics is not None
    assert len(bp.forcing.offline_physics.data) == 2
    assert bp.runtime_params.start_date == datetime(2025, 1, 1, 12)


def offline_check(
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
    *,
    made_with: dict[str, dict[str, t.Any]] | None = None,
    used_with: dict[str, dict[str, t.Any]] | None = None,
    edit_file: t.Callable[[Path], None] | None = None,
) -> t.Callable[[], None]:
    """Make the correction for an offline run, then return the setup check of an offline run reading it.

    The file is made with the namelist overrides `made_with`; the offline run that
    reads it has `used_with` (each a mapping of group to keys, over the run's own
    settings). `edit_file` changes the file in between.
    """
    offline.stage_namelist(monkeypatch)
    offline_dir = tmp_path / "offline"
    offline_dir.mkdir()
    blueprint = offline.write_blueprint(
        tmp_path / "offline.yaml",
        offline.offline_blueprint("offline", offline_dir, overrides=made_with),
    )
    flux_dir = tmp_path / "flux"
    flux_dir.mkdir()
    make_correction(
        FluxCorrectionBlueprint(
            name="flux",
            description="d",
            working_dir=flux_dir,
            offline_blueprint=str(blueprint),
        ),
        lambda line: None,
    )
    file = flux_dir / "output" / FLUX_CORRECTION_FILENAME
    if edit_file is not None:
        edit_file(file)
    data = offline.offline_blueprint("offline", offline_dir, overrides=used_with)
    data["forcing"]["offline_flux_correction"] = {
        "data": [{"location": str(file), "partitioned": False}]
    }
    data["namelist_overrides"]["offline_settings"]["offline_flux_cor"] = True
    simulation = ROMSSimulation._from_blueprint_model(
        UclaRomsBlueprint.model_validate(data), directory=offline_dir
    )
    simulation.runtime_code.get(simulation.fs_manager.runtime_code_dir)
    nml = simulation._composed_namelist()
    group = offline_settings_of(nml)
    assert group is not None and group.offline_flux_cor

    def check() -> None:
        simulation._validate_offline_flux_correction_file(nml, group)

    return check


def test_a_file_the_runner_wrote_passes_the_offline_steps_own_check(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    """The setup check of the offline step (header, dt, swflx source, record times) accepts the step's file."""
    offline_check(tmp_path, monkeypatch)()  # raises if refused


def test_that_check_refuses_a_file_made_for_another_time_step(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    """The guard of the test above: the same check does refuse a file that does not fit."""
    check = offline_check(
        tmp_path, monkeypatch, used_with={"time_stepping": {"dt": 2 * offline.DT}}
    )
    with pytest.raises(ValueError, match="made for dt = 900"):
        check()


@pytest.mark.parametrize(
    ("used_with", "message"),
    [
        ({"boundary_settings": {"obc_west": True}}, "open_sides = 'ESN'.*'WESN'"),
        ({"boundary_settings": {"obc_north": False}}, "open_sides = 'ESN'.*'ES'"),
        (
            {"offline_settings": {"offline_ubar_from_u": False}},
            "flux_from = 'u'.*'ubar'",
        ),
        (
            {"river_frc_settings": {"river_source": True, "nriv": 1}},
            r"no river \(river_file\).*river file 'river.nc'.*`--river <path to river.nc>`",
        ),
    ],
    ids=["open_west", "close_north", "flux_from", "river"],
)
def test_that_check_refuses_a_file_made_for_other_settings(
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
    used_with: dict[str, dict[str, t.Any]],
    message: str,
) -> None:
    """The file is the correction of one flux source, set of open sides and river: another run refuses it."""
    check = offline_check(tmp_path, monkeypatch, used_with=used_with)
    with pytest.raises(ValueError, match=message) as error:
        check()
    assert "make the correction again for this run's settings" in str(error.value)


def test_that_check_refuses_a_river_the_run_does_not_read(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    river = {"river_frc_settings": {"river_source": True, "nriv": 1}}
    check = offline_check(tmp_path, monkeypatch, made_with=river)
    with pytest.raises(
        ValueError,
        match=r"river file 'river.nc' \(river_file\).*no river.*`--river none`",
    ):
        check()


def test_that_check_accepts_the_river_the_file_was_made_with(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    river = {"river_frc_settings": {"river_source": True, "nriv": 1}}
    offline_check(tmp_path, monkeypatch, made_with=river, used_with=river)()


def test_that_check_only_warns_about_a_file_without_the_settings(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch, caplog: pytest.LogCaptureFixture
) -> None:
    """A file from an older tool names no settings: like a missing swflx_source, one warning."""

    def drop(file: Path) -> None:
        with netCDF4.Dataset(file, "a") as ds:
            for name in ("flux_from", "open_sides", "river_file"):
                ds.delncattr(name)

    check = offline_check(
        tmp_path,
        monkeypatch,
        used_with={"boundary_settings": {"obc_west": True}},
        edit_file=drop,
    )
    with caplog.at_level("WARNING"):
        check()  # raises if refused
    assert "no flux_from, open_sides, river_file attribute" in caplog.text
