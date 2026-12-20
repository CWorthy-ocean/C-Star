"""The flux_correction step: the correction file it writes for an offline run.

A smoke test of the wiring; the numerics are the tool's (`tool/`).
"""

import argparse
import json
import logging
import typing as t
from pathlib import Path

import netCDF4
import numpy as np
import pytest

from cstar.applications.flux_correction import run as run_module
from cstar.applications.flux_correction import tool
from cstar.applications.flux_correction.blueprint import FluxCorrectionBlueprint
from cstar.applications.flux_correction.run import NAMELIST_NAME, make_correction
from cstar.applications.flux_correction.tool.cli import main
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


def make_run(
    tmp_path: Path,
    overrides: dict[str, t.Any] | None = None,
    *,
    physics: t.Sequence[Path] = (synthetic.PHYS,),
    edit: "t.Callable[[dict[str, t.Any]], None] | None" = None,
) -> Run:
    """Write an offline run's blueprint; `edit` changes the mapping before it is written."""
    offline_dir = tmp_path / "offline"
    offline_dir.mkdir()
    data = offline.offline_blueprint(
        "offline", offline_dir, overrides=overrides, physics=physics
    )
    if edit is not None:
        edit(data)
    blueprint = offline.write_blueprint(tmp_path / "offline.yaml", data)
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
            "--river", "none",  # the namelist's river_source is false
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


def settings_of(run: Run) -> dict[str, t.Any]:
    """The tool's record of the run: the ``settings`` and values of ``flux_correction.json``."""
    return json.loads((run.root / "output" / "flux_correction.json").read_text())


def test_the_settings_come_from_the_namelist(tmp_path: Path) -> None:
    """The time step, flux, open sides and surface flux are the offline step's, not the tool's defaults."""
    run = make_run(
        tmp_path,
        overrides={
            "time_stepping": {"dt": 450},
            "boundary_settings": {"obc_west": True},
        },
    )
    stats = make_correction(flux_blueprint(run), lambda line: None)
    record = settings_of(run)
    assert record["dt"] == 450
    assert record["flux_from"] == "u"  # offline_ubar_from_u = true
    assert record["open_sides"] == "WESN"  # west opened
    assert record["swflx_source"] == "none"  # offline_read_swflx = false
    assert record["dt"] == stats["dt"]
    assert "namelist" in record["settings"]["dt"]["source"]


def test_the_flux_the_run_reads_is_the_namelists(tmp_path: Path) -> None:
    run = make_run(
        tmp_path, overrides={"offline_settings": {"offline_ubar_from_u": False}}
    )
    make_correction(flux_blueprint(run), lambda line: None)
    assert settings_of(run)["flux_from"] == "ubar"


def test_a_saved_swflx_is_read_when_the_run_reads_it(tmp_path: Path) -> None:
    """The surface-flux stream the directive listed is the tool's swflx source."""
    swflx = synthetic.write_swflx(
        tmp_path / "output_flx_his.20120101000000.nc",
        synthetic.START + np.arange(0.0, 4 * 3600.0 + 1, 900.0),
    )
    run = make_run(
        tmp_path,
        overrides={"offline_settings": {"offline_read_swflx": True}},
        physics=(synthetic.PHYS, swflx),
    )
    make_correction(flux_blueprint(run), lambda line: None)
    record = settings_of(run)
    assert record["swflx_source"] == "saved:swflx"
    assert record["swflx_files"] == [str(swflx)]


def test_reading_swflx_without_its_files_is_refused(tmp_path: Path) -> None:
    run = make_run(
        tmp_path, overrides={"offline_settings": {"offline_read_swflx": True}}
    )
    with pytest.raises(CstarError, match="lists no surface-flux files"):
        make_correction(flux_blueprint(run), lambda line: None)
    assert not (run.root / "output" / FLUX_CORRECTION_FILENAME).exists()


def test_more_than_one_river_file_is_refused(tmp_path: Path) -> None:
    def two_rivers(data: dict[str, t.Any]) -> None:
        data["forcing"]["river"]["data"].append({"location": str(synthetic.RIVER)})

    run = make_run(
        tmp_path,
        overrides={"river_frc_settings": {"river_source": True, "nriv": 1}},
        edit=two_rivers,
    )
    with pytest.raises(CstarError, match="2 river files"):
        make_correction(flux_blueprint(run), lambda line: None)
    assert not (run.root / "output" / FLUX_CORRECTION_FILENAME).exists()


def test_river_source_without_a_river_file_is_refused(tmp_path: Path) -> None:
    def no_river(data: dict[str, t.Any]) -> None:
        del data["forcing"]["river"]

    run = make_run(
        tmp_path,
        overrides={"river_frc_settings": {"river_source": True, "nriv": 1}},
        edit=no_river,
    )
    with pytest.raises(CstarError, match="lists no forcing.river file"):
        make_correction(flux_blueprint(run), lambda line: None)


def river_attribute(run: Run) -> str:
    """The ``river_file`` global attribute of the step's correction file."""
    with netCDF4.Dataset(run.root / "output" / FLUX_CORRECTION_FILENAME) as ds:
        return str(ds.getncattr("river_file"))


def test_a_river_the_run_does_not_read_is_not_subtracted(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    """The blueprint lists a river file, but river_source is false: the tool is told none."""
    given: list[argparse.Namespace] = []

    def spy(args: argparse.Namespace) -> dict[str, t.Any]:
        given.append(args)
        return run_tool(args)

    run_tool = run_module.run_tool
    monkeypatch.setattr(run_module, "run_tool", spy)
    run = make_run(tmp_path)  # lists the synthetic river; river_source is false
    make_correction(flux_blueprint(run), lambda line: None)
    assert [args.river for args in given] == ["none"]
    assert river_attribute(run) == "none"
    assert settings_of(run)["settings"]["river"]["value"] == "none"


def test_the_river_the_run_reads_is_subtracted(tmp_path: Path) -> None:
    run = make_run(
        tmp_path,
        overrides={"river_frc_settings": {"river_source": True, "nriv": 1}},
    )
    make_correction(flux_blueprint(run), lambda line: None)
    assert Path(river_attribute(run)).name == synthetic.RIVER.name


def test_the_run_starts_from_the_restart_not_start_date(tmp_path: Path) -> None:
    """ROMS starts from the restart file's time; the correction covers the run from there."""
    restart = "https://example.com/output_rst.20120101010000.nc"

    def from_restart(data: dict[str, t.Any]) -> None:
        data["initial_conditions"]["data"][0]["location"] = restart

    run = make_run(tmp_path, edit=from_restart)
    make_correction(flux_blueprint(run), lambda line: None)
    synthetic.validate_cor_file(
        run.root / "output" / FLUX_CORRECTION_FILENAME,
        dt=offline.DT,
        nsteps=12,
        start=synthetic.START + 3600.0,
    )


def test_the_tools_log_reaches_the_step_log_and_the_loggers_are_left_alone(
    tmp_path: Path, caplog: pytest.LogCaptureFixture
) -> None:
    """The step's handler is removed when the tool returns; the lines also propagate to root."""
    before = (tool.logger.level, tool.logger.propagate, list(tool.logger.handlers))
    lines: list[str] = []
    with caplog.at_level(logging.INFO, logger=tool.logger.name):
        make_correction(flux_blueprint(make_run(tmp_path)), lines.append)
    assert any(line.startswith("wrote ") for line in lines)
    assert any(r.getMessage().startswith("wrote ") for r in caplog.records)
    assert (tool.logger.level, tool.logger.propagate, tool.logger.handlers) == before
