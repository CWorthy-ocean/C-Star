"""The directives of the flux_correction step: `offline-settings-from` on the flux
step and `flux-correction-from` on the offline step.

Smoke tests of the wiring on a four-step workplan (forge, online, flux, offline).
"""

import typing as t
from datetime import datetime
from pathlib import Path

import numpy as np
import pytest
import xarray as xr
import yaml

from cstar.applications.flux_correction.blueprint import FluxCorrectionBlueprint
from cstar.applications.flux_correction.directives import OfflineSettingsDirective
from cstar.applications.ucla_roms.models import UclaRomsBlueprint
from cstar.applications.ucla_roms.transforms import FluxCorrectionDirective
from cstar.base.exceptions import CstarError
from cstar.orchestration.orchestration import LiveStep, LiveWorkplan
from cstar.orchestration.serialization import load_blueprint, serialize
from cstar.orchestration.transforms import (
    DirectiveConfig,
    collect_directive_problems,
)
from cstar.roms.input_dataset import FLUX_CORRECTION_FILENAME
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
        step("online", "hello_world", depends_on=["forge"]),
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
