"""The flux_correction step: the correction file it writes for an offline run.

A smoke test of the wiring; the numerics are the tool's (`tool/`).
"""

import typing as t
from pathlib import Path

import pytest

from cstar.applications.flux_correction import run as run_module
from cstar.applications.flux_correction.blueprint import FluxCorrectionBlueprint
from cstar.applications.flux_correction.run import NAMELIST_NAME, make_correction
from cstar.applications.flux_correction.tool.__main__ import main
from cstar.base.exceptions import CstarError
from cstar.roms.input_dataset import FLUX_CORRECTION_FILENAME
from cstar.tests.unit_tests.applications.flux_correction import offline
from cstar.tests.unit_tests.applications.flux_correction.tool import synthetic


@pytest.fixture(autouse=True)
def _staged_namelist(monkeypatch: pytest.MonkeyPatch) -> None:
    offline.stage_namelist(monkeypatch)


class Run(t.NamedTuple):
    """The files and directories of one flux step."""

    root: Path
    """The flux step's working directory."""
    offline_dir: Path
    """The offline step's working directory, which the step must leave empty."""
    blueprint: Path
    """The offline run's final blueprint."""


def make_run(tmp_path: Path, overrides: dict[str, t.Any] | None = None) -> Run:
    offline_dir = tmp_path / "offline"
    offline_dir.mkdir()
    blueprint = offline.write_blueprint(
        tmp_path / "offline.yaml",
        offline.offline_blueprint("offline", offline_dir, overrides=overrides),
    )
    return Run(tmp_path / "flux", offline_dir, blueprint)


def flux_blueprint(run: Run, **fields: t.Any) -> FluxCorrectionBlueprint:
    run.root.mkdir(exist_ok=True)
    return FluxCorrectionBlueprint(
        name="flux",
        description="d",
        working_dir=run.root,
        offline_blueprint=str(run.blueprint),
        **fields,
    )


def test_the_step_writes_the_correction_file(tmp_path: Path) -> None:
    run = make_run(tmp_path)
    lines: list[str] = []
    stats = make_correction(flux_blueprint(run), lines.append)

    out = run.root / "output" / FLUX_CORRECTION_FILENAME
    n = synthetic.validate_cor_file(
        out,
        dt=offline.DT,
        nsteps=12,
        start=synthetic.START,
        extra_attrs=("swflx_source",),
    )
    assert n == stats["records"]
    assert (run.root / "output" / "flux_correction.json").is_file()
    assert (run.root / "work" / NAMELIST_NAME).is_file()
    assert stats["check"]["dz_all"] <= run_module.CHECK_TOLERANCE_M
    assert any("settings that change the result" in line for line in lines)
    # nothing was written for the offline step
    assert list(run.offline_dir.iterdir()) == []


def test_the_step_equals_the_tool_command_line(tmp_path: Path) -> None:
    """Called with the same arguments, the tool writes the same arrays."""
    run = make_run(tmp_path)
    make_correction(flux_blueprint(run), lambda line: None)
    by_hand = tmp_path / "by_hand.nc"
    start = synthetic.START
    main(
        [
            "--grid", str(synthetic.GRID),
            "--phys", str(synthetic.PHYS),
            "--swflx", "none",
            "--river", str(synthetic.RIVER),
            "--time-name", "ocean_time",
            "--start", repr(start),
            "--end", repr(start + 12 * offline.DT),
            "--namelist", str(run.root / "work" / NAMELIST_NAME),
            "--out", str(by_hand),
            "--check",
        ]
    )  # fmt: skip
    synthetic.same_arrays(
        synthetic.read_cor(run.root / "output" / FLUX_CORRECTION_FILENAME),
        synthetic.read_cor(by_hand),
        rel=0.0,
    )


def test_the_correction_is_refused_before_a_file_is_written(tmp_path: Path) -> None:
    """The driver stops on offline_bulk_frc with the correction, so the step does."""
    run = make_run(
        tmp_path,
        overrides={"offline_settings": {"offline_bulk_frc": True}},
    )
    with pytest.raises(CstarError, match="offline_bulk_frc"):
        make_correction(flux_blueprint(run), lambda line: None)
    assert not (run.root / "output" / FLUX_CORRECTION_FILENAME).exists()


def test_an_unset_offline_blueprint_is_refused(tmp_path: Path) -> None:
    bp = FluxCorrectionBlueprint(name="flux", description="d", working_dir=tmp_path)
    with pytest.raises(CstarError, match="offline-settings-from"):
        make_correction(bp, lambda line: None)


def test_a_deviation_above_the_tolerance_fails_the_step(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    run = make_run(tmp_path)
    monkeypatch.setattr(run_module, "CHECK_TOLERANCE_M", -1.0)
    with pytest.raises(CstarError, match="differs from the saved one"):
        make_correction(flux_blueprint(run), lambda line: None)
    assert (run.root / "output" / FLUX_CORRECTION_FILENAME).is_file()
