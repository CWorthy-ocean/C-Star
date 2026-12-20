"""Tests for the offline flux-correction slot: its dataset and time-variable hook,
how `ROMSSimulation` lists, windows and checks its file, and the checks made of its
header and ``cor_time`` before compute.
"""

import typing as t
from datetime import datetime, timedelta
from pathlib import Path
from unittest import mock

import numpy as np
import pytest
import xarray as xr

from cstar.roms.input_dataset import (
    OFFLINE_FLUX_COR_TIME_VARIABLE,
    ROMSInputDataset,
    ROMSOfflineFluxCorrection,
    ROMSOfflinePhysics,
    ROMSSurfaceForcing,
)
from cstar.roms.namelist import RomsNamelistOfflineV0_18_0
from cstar.roms.simulation import ROMSSimulation

EXAMPLE_OFFLINE_NAMELIST = (
    Path(__file__).parent / "fixtures" / "example_namelist_offline_0_18.nml"
)
START = datetime(2025, 1, 1)
DT = 900.0
HOUR = 3600.0
DAY = 86400.0
CORRECTION_VARIABLES = (
    "du_cor0",
    "du_cor1",
    "du_cor2",
    "dv_cor0",
    "dv_cor1",
    "dv_cor2",
)
PHYSICS_VARIABLES = ("zeta", "u", "v", "AKs", "ubar", "vbar")
MATCHING = (
    "parabolic_splines=.false. passive_horizontal='u3' passive_vertical='default'"
)


def _write_correction(
    path: Path,
    records: t.Sequence[float],
    *,
    units: str | None = "second",
    dt: t.Any = DT,
    swflx_source: str | None = "none",
    run_settings: bool = True,
    variables: t.Sequence[str] = CORRECTION_VARIABLES,
    time_name: str = OFFLINE_FLUX_COR_TIME_VARIABLE,
    reference: bool = False,
) -> str:
    """Write a tiny correction file whose records are at `records` (in the unit
    `units` names) on the model's time axis, whose epoch the test namelist's
    ``reference_date`` (2025-01-01) sets; return its location.

    Like the files of the correction tool, it records no reference date unless
    `reference` is set. Unless `run_settings` is unset, it records the flux source,
    open sides and river of the test namelist, as the tool does.
    """
    path.parent.mkdir(parents=True, exist_ok=True)
    values = np.asarray(records, dtype=float)
    attrs = {"model_reference_date": "2025-01-01 00:00:00"} if reference else {}
    if dt is not None:
        attrs["dt"] = dt  # type: ignore[assignment]
    if swflx_source is not None:
        attrs["swflx_source"] = swflx_source
    if run_settings:
        nml = _namelist()
        boundary = nml.boundary_settings
        attrs["flux_from"] = "u" if nml.offline_settings.offline_ubar_from_u else "ubar"
        attrs["open_sides"] = (
            "".join(
                side
                for side, is_open in zip(
                    "WESN",
                    (
                        boundary.obc_west,
                        boundary.obc_east,
                        boundary.obc_south,
                        boundary.obc_north,
                    ),
                    strict=True,
                )
                if is_open
            )
            or "none"
        )
        attrs["river_file"] = "none"
    time_attrs = {} if units is None else {"units": units}
    xr.Dataset(
        {name: ((time_name, "x"), np.zeros((values.size, 2))) for name in variables}
        | {time_name: (time_name, values, time_attrs)},
        attrs=attrs,
    ).to_netcdf(path)
    return str(path)


def _write_physics(path: Path) -> str:
    """Write a header-sized physics file with every variable an offline run reads."""
    xr.Dataset(
        {name: (("t", "x"), np.zeros((2, 2))) for name in PHYSICS_VARIABLES}
        | {"ocean_time": ("t", np.array([0.0, DAY]), {"units": "second"})},
        attrs={"settings": MATCHING},
    ).to_netcdf(path)
    return str(path)


def _hourly(days: float = 1.0) -> list[float]:
    """Records every hour from the start to `days` later, in seconds."""
    return list(np.arange(0.0, days * DAY + 1.0, HOUR))


def _namelist(
    *,
    offline: bool = True,
    flux_cor: bool = True,
    read_swflx: bool = False,
    dt: float = DT,
) -> RomsNamelistOfflineV0_18_0:
    nml = RomsNamelistOfflineV0_18_0.read(EXAMPLE_OFFLINE_NAMELIST)
    # set directly: the check under test must not depend on the model's validators
    nml.offline_settings.offline = offline
    nml.offline_settings.offline_bulk_frc = False
    nml.offline_settings.offline_flux_cor = flux_cor
    nml.offline_settings.offline_read_swflx = read_swflx
    nml.time_stepping.dt = dt
    nml.time_stepping.reference_date = [2025, 1, 1]
    return nml


def _check(sim: ROMSSimulation, nml: t.Any) -> mock.Mock:
    """Run the offline input check against `nml`; return the simulation's logger."""
    sim._log = mock.Mock()
    with (
        mock.patch.object(
            ROMSSimulation, "_read_raw_namelist", return_value=(nml, type(nml), "test")
        ),
        mock.patch.object(
            ROMSSimulation, "_layer_namelist_overrides", side_effect=lambda n, *_: n
        ),
        mock.patch.object(ROMSSimulation, "_cdr_lite_enabled", return_value=False),
        mock.patch.object(
            ROMSSimulation,
            "_namelist_schema_and_source",
            return_value=(RomsNamelistOfflineV0_18_0, "test"),
        ),
    ):
        sim._validate_offline_inputs()
    return sim._log


@pytest.fixture
def sim(stub_romssimulation: ROMSSimulation, tmp_path: Path) -> ROMSSimulation:
    """An offline run of one day with one physics file and one valid correction."""
    stub_romssimulation.start_date = START
    stub_romssimulation.end_date = START + timedelta(days=1)
    stub_romssimulation.offline_physics = [
        ROMSOfflinePhysics(location=_write_physics(tmp_path / "his.nc"))
    ]
    stub_romssimulation.offline_flux_correction = [
        ROMSOfflineFluxCorrection(
            location=_write_correction(tmp_path / "cor.nc", _hourly())
        )
    ]
    return stub_romssimulation


def _with_correction(
    sim: ROMSSimulation, tmp_path: Path, records: t.Sequence[float], **kw: t.Any
) -> ROMSSimulation:
    sim.offline_flux_correction = [
        ROMSOfflineFluxCorrection(
            location=_write_correction(tmp_path / "other.nc", records, **kw)
        )
    ]
    return sim


class TestUnitsTimeNameHook:
    """The one hook that says which time variable ROMS reads a dataset against."""

    def test_forcing_datasets_have_none(self) -> None:
        assert ROMSInputDataset.units_time_name("t_phys") is None
        assert ROMSSurfaceForcing.units_time_name("t_phys") is None

    def test_physics_is_read_on_the_namelists_name(self) -> None:
        assert ROMSOfflinePhysics.units_time_name("t_phys") == "t_phys"

    def test_correction_is_read_on_cor_time_whatever_the_physics_name(self) -> None:
        assert ROMSOfflineFluxCorrection.units_time_name("t_phys") == "cor_time"

    def test_dataset_is_partitionable_with_a_label(self, tmp_path: Path) -> None:
        location = _write_correction(tmp_path / "cor.0.nc", [0.0, DAY])
        ds = ROMSOfflineFluxCorrection(
            location=location, source_np_xi=1, source_np_eta=1
        )
        assert isinstance(ds, ROMSInputDataset)
        assert ds.partitionable
        assert ds.label == "offline flux correction"


class TestSimulation:
    """The correction file reaches `frcfiles`, is windowed and checked on `cor_time`."""

    @staticmethod
    def _sim(
        sim: ROMSSimulation,
        spans_days: t.Sequence[tuple[int, int]],
        tmp_path: Path,
        start_day: float,
        end_day: float,
        units: str = "second",
    ) -> ROMSSimulation:
        sim.tidal_forcing = None
        sim.river_forcing = None
        sim.boundary_forcing = []
        sim.surface_forcing = []
        sim.forcing_corrections = []
        sim.carbonate_sensitivity = []
        sim.offline_physics = []
        factor = DAY if units == "second" else 1.0
        sim.offline_flux_correction = [
            ROMSOfflineFluxCorrection(
                location=_write_correction(
                    tmp_path / "src" / f"c{i}.nc",
                    np.arange(a, b + 1.0) * factor,
                    units=units,
                    reference=True,
                )
            )
            for i, (a, b) in enumerate(spans_days)
        ]
        sim.start_date = START + timedelta(days=start_day)
        sim.end_date = START + timedelta(days=end_day)
        return sim

    def test_file_reaches_the_inputs_and_frcfiles(
        self, stub_romssimulation: ROMSSimulation, tmp_path: Path
    ) -> None:
        sim = self._sim(stub_romssimulation, [(0, 9)], tmp_path, 3, 5)
        (correction,) = sim.offline_flux_correction
        assert correction in sim.input_datasets
        assert correction in sim._forcing_datasets

    @pytest.mark.parametrize("units", ["second", "days"])
    def test_files_are_windowed_on_cor_time_by_its_units(
        self,
        stub_romssimulation: ROMSSimulation,
        tmp_path: Path,
        monkeypatch: pytest.MonkeyPatch,
        units: str,
    ) -> None:
        """Read as days, seconds would put every file far outside the run."""
        monkeypatch.setenv("CSTAR_DATA_HOME", str(tmp_path))
        spans = [(0, 9), (10, 19), (20, 29)]
        sim = self._sim(stub_romssimulation, spans, tmp_path, 12.5, 14.5, units)
        forcing = sim._forcing_datasets
        names = [
            inp.source.basename
            for inp, _ in sim._input_staging_names()
            if inp in forcing
        ]
        assert names == ["c1.nc"]

    @staticmethod
    def _coverage(sim: ROMSSimulation) -> None:
        nml = RomsNamelistOfflineV0_18_0.read(EXAMPLE_OFFLINE_NAMELIST)
        nml.time_stepping.dt = DAY
        nml.time_stepping.ntimes = 10
        with (
            mock.patch.object(
                ROMSSimulation,
                "_read_raw_namelist",
                return_value=(nml, type(nml), "test"),
            ),
            mock.patch.object(
                ROMSSimulation, "_active_cppdefs_for_precheck", return_value={}
            ),
        ):
            sim._validate_forcing_coverage()

    def test_coverage_accepts_a_last_record_at_the_end(
        self, stub_romssimulation: ROMSSimulation, tmp_path: Path
    ) -> None:
        """Unlike the physics, the correction ends with a record at the run's end."""
        sim = self._sim(stub_romssimulation, [(0, 11)], tmp_path, 1, 11)
        for ds in sim.offline_flux_correction:
            ds.get(tmp_path / "staged")
        self._coverage(sim)

    def test_coverage_is_checked_on_cor_time_in_seconds(
        self, stub_romssimulation: ROMSSimulation, tmp_path: Path
    ) -> None:
        """A correction that stops before the end of the run is named; with its
        seconds read as days it could not be placed, and would pass unchecked.
        """
        sim = self._sim(stub_romssimulation, [(0, 9)], tmp_path, 1, 11)
        for ds in sim.offline_flux_correction:
            ds.get(tmp_path / "staged")
        with pytest.raises(ValueError, match="offline flux correction c0.nc") as err:
            self._coverage(sim)
        assert "ends before the run ends" in str(err.value)

    def test_coverage_names_a_late_start(
        self, stub_romssimulation: ROMSSimulation, tmp_path: Path
    ) -> None:
        sim = self._sim(stub_romssimulation, [(5, 20)], tmp_path, 1, 11)
        for ds in sim.offline_flux_correction:
            ds.get(tmp_path / "staged")
        with pytest.raises(ValueError, match="starts after the run starts"):
            self._coverage(sim)


def test_to_dict_and_from_dict(
    stub_romssimulation: ROMSSimulation, tmp_path: Path
) -> None:
    """`to_dict` writes the correction only when there is one; `from_dict` reads it."""
    assert "offline_flux_correction" not in stub_romssimulation.to_dict()

    location = _write_correction(tmp_path / "cor.nc", [0.0, DAY])
    stub_romssimulation.offline_flux_correction = [
        ROMSOfflineFluxCorrection(location=location, file_hash="abc")
    ]
    written = stub_romssimulation.to_dict()["offline_flux_correction"]
    assert written[0]["location"] == location

    with (
        mock.patch("cstar.roms.simulation.ROMSExternalCodeBase"),
        mock.patch.object(ROMSSimulation, "__init__", return_value=None) as init,
    ):
        ROMSSimulation.from_dict(
            {"offline_flux_correction": written}, directory=tmp_path
        )

    (rebuilt,) = init.call_args.kwargs["offline_flux_correction"]
    assert isinstance(rebuilt, ROMSOfflineFluxCorrection)
    assert rebuilt.source.location == location
    assert rebuilt.source.file_hash == "abc"


@pytest.mark.usefixtures("offline_remote_files")
def test_from_blueprint_builds_the_correction(
    blueprint_path: Path, tmp_path: Path
) -> None:
    """The blueprint's `forcing.offline_flux_correction` becomes the simulation's."""
    import yaml

    bp = yaml.safe_load(blueprint_path.read_text())
    bp["forcing"]["offline_flux_correction"] = {
        "data": [{"location": "https://example.com/cor.nc", "hash": "abc"}]
    }
    path = tmp_path / "with_correction.yaml"
    path.write_text(yaml.safe_dump(bp))

    built = ROMSSimulation.from_blueprint(blueprint=str(path))

    (correction,) = built.offline_flux_correction
    assert isinstance(correction, ROMSOfflineFluxCorrection)
    assert correction.source.location == "https://example.com/cor.nc"
    assert correction.source.file_hash == "abc"


class TestNamelistAgreesWithCorrection:
    """`offline_flux_cor` and the correction slot are decided together."""

    def test_valid_run_passes(self, sim: ROMSSimulation) -> None:
        log = _check(sim, _namelist())
        assert not log.warning.called

    def test_flux_cor_without_a_file_is_refused(self, sim: ROMSSimulation) -> None:
        sim.offline_flux_correction = []
        with pytest.raises(
            ValueError, match="lists no forcing.offline_flux_correction"
        ):
            _check(sim, _namelist())

    def test_a_file_with_flux_cor_off_is_refused(self, sim: ROMSSimulation) -> None:
        with pytest.raises(
            ValueError, match=r"does not set offline_settings.offline_flux_cor"
        ):
            _check(sim, _namelist(flux_cor=False))

    def test_a_file_with_a_namelist_that_is_not_offline_is_refused(
        self, sim: ROMSSimulation
    ) -> None:
        sim.offline_physics = []
        with pytest.raises(ValueError, match="is not an offline run"):
            _check(sim, _namelist(offline=False, flux_cor=False))

    def test_neither_passes(self, sim: ROMSSimulation) -> None:
        sim.offline_flux_correction = []
        _check(sim, _namelist(flux_cor=False))

    def test_more_than_one_file_is_refused(
        self, sim: ROMSSimulation, tmp_path: Path
    ) -> None:
        sim.offline_flux_correction.append(
            ROMSOfflineFluxCorrection(
                location=_write_correction(tmp_path / "two.nc", _hourly())
            )
        )
        with pytest.raises(ValueError, match="2 flux-correction files"):
            _check(sim, _namelist())


class TestHeader:
    """What ROMS stops on in the header of the correction file."""

    @pytest.mark.parametrize("name", [*CORRECTION_VARIABLES, "cor_time"])
    def test_a_missing_variable_is_named(
        self, sim: ROMSSimulation, tmp_path: Path, name: str
    ) -> None:
        variables = [v for v in CORRECTION_VARIABLES if v != name]
        time_name = "cor_time" if name != "cor_time" else "other_time"
        _with_correction(
            sim, tmp_path, _hourly(), variables=variables, time_name=time_name
        )
        with pytest.raises(ValueError, match=f"other.nc.*holds no {name}"):
            _check(sim, _namelist())

    @pytest.mark.parametrize(
        ("units", "found"),
        [(None, "no units attribute"), ("minutes", "units 'minutes'")],
    )
    def test_cor_time_units_ROMS_does_not_read_are_refused(
        self, sim: ROMSSimulation, tmp_path: Path, units: str | None, found: str
    ) -> None:
        _with_correction(sim, tmp_path, _hourly(), units=units)
        with pytest.raises(ValueError, match=f"cor_time has {found}"):
            _check(sim, _namelist())

    def test_a_missing_dt_is_refused(self, sim: ROMSSimulation, tmp_path: Path) -> None:
        _with_correction(sim, tmp_path, _hourly(), dt=None)
        with pytest.raises(ValueError, match="no global attribute 'dt'"):
            _check(sim, _namelist())

    def test_a_different_dt_is_refused(
        self, sim: ROMSSimulation, tmp_path: Path
    ) -> None:
        _with_correction(sim, tmp_path, _hourly(), dt=600.0)
        with pytest.raises(ValueError, match=r"made for dt = 600.0 s.*dt is 900.0 s"):
            _check(sim, _namelist())

    def test_a_dt_within_a_microsecond_passes(
        self, sim: ROMSSimulation, tmp_path: Path
    ) -> None:
        _with_correction(sim, tmp_path, _hourly(), dt=DT + 1e-7)
        _check(sim, _namelist())

    def test_a_text_dt_is_refused(self, sim: ROMSSimulation, tmp_path: Path) -> None:
        """ROMS reads dt into a real(8) with nf90_get_att and stops on text."""
        _with_correction(sim, tmp_path, _hourly(), dt="900")
        with pytest.raises(ValueError, match="text.*cannot read it as a number"):
            _check(sim, _namelist())

    @pytest.mark.parametrize(
        "dt", [np.float64(DT), np.array([DT]), np.float32(DT)], ids=repr
    )
    def test_a_numeric_dt_of_any_numpy_kind_passes(
        self, sim: ROMSSimulation, tmp_path: Path, dt: t.Any
    ) -> None:
        _with_correction(sim, tmp_path, _hourly(), dt=dt)
        _check(sim, _namelist())

    def test_none_with_trailing_blanks_is_none(
        self, sim: ROMSSimulation, tmp_path: Path
    ) -> None:
        """Fortran's == ignores trailing blanks, so ROMS reads 'none  ' as 'none'."""
        _with_correction(sim, tmp_path, _hourly(), swflx_source="none  ")
        _check(sim, _namelist())
        sim.offline_physics = [
            ROMSOfflinePhysics(
                location=_write_physics_with_swflx(tmp_path / "his_swflx.nc")
            )
        ]
        with pytest.raises(ValueError, match="stops with offline_read_swflx = true"):
            _check(sim, _namelist(read_swflx=True))

    def test_none_with_leading_blanks_is_unknown(
        self, sim: ROMSSimulation, tmp_path: Path
    ) -> None:
        _with_correction(sim, tmp_path, _hourly(), swflx_source="  none")
        with pytest.raises(ValueError, match="is neither 'none' nor starts"):
            _check(sim, _namelist())

    def test_saved_with_leading_blanks_is_unknown(
        self, sim: ROMSSimulation, tmp_path: Path
    ) -> None:
        """ROMS compares the first six characters, so leading blanks matter."""
        _with_correction(sim, tmp_path, _hourly(), swflx_source=" saved:swflx")
        sim.offline_physics = [
            ROMSOfflinePhysics(
                location=_write_physics_with_swflx(tmp_path / "his_swflx.nc")
            )
        ]
        with pytest.raises(ValueError, match="is neither 'none' nor starts"):
            _check(sim, _namelist(read_swflx=True))

    def test_an_unknown_swflx_source_is_refused(
        self, sim: ROMSSimulation, tmp_path: Path
    ) -> None:
        _with_correction(sim, tmp_path, _hourly(), swflx_source="bulk")
        with pytest.raises(ValueError, match="'bulk' is neither 'none' nor starts"):
            _check(sim, _namelist())

    def test_none_with_read_swflx_is_refused(
        self, sim: ROMSSimulation, tmp_path: Path
    ) -> None:
        sim.offline_physics = [
            ROMSOfflinePhysics(
                location=_write_physics_with_swflx(tmp_path / "his_swflx.nc")
            )
        ]
        with pytest.raises(ValueError, match="stops with offline_read_swflx = true"):
            _check(sim, _namelist(read_swflx=True))

    def test_saved_without_read_swflx_is_refused(
        self, sim: ROMSSimulation, tmp_path: Path
    ) -> None:
        _with_correction(sim, tmp_path, _hourly(), swflx_source="saved:swflx")
        with pytest.raises(ValueError, match="stops with offline_read_swflx = false"):
            _check(sim, _namelist())

    def test_saved_with_read_swflx_passes(
        self, sim: ROMSSimulation, tmp_path: Path
    ) -> None:
        _with_correction(sim, tmp_path, _hourly(), swflx_source="saved:swflx")
        sim.offline_physics = [
            ROMSOfflinePhysics(
                location=_write_physics_with_swflx(tmp_path / "his_swflx.nc")
            )
        ]
        _check(sim, _namelist(read_swflx=True))

    def test_a_missing_swflx_source_only_warns(
        self, sim: ROMSSimulation, tmp_path: Path
    ) -> None:
        _with_correction(sim, tmp_path, _hourly(), swflx_source=None)
        log = _check(sim, _namelist())
        log.warning.assert_called_once()
        assert "no 'swflx_source' attribute" in log.warning.call_args.args[0]

    def test_a_file_without_the_run_settings_only_warns(
        self, sim: ROMSSimulation, tmp_path: Path
    ) -> None:
        _with_correction(sim, tmp_path, _hourly(), run_settings=False)
        log = _check(sim, _namelist())
        log.warning.assert_called_once()
        assert "no flux_from, open_sides, river_file" in log.warning.call_args.args[0]

    def test_every_problem_is_listed_at_once(
        self, sim: ROMSSimulation, tmp_path: Path
    ) -> None:
        _with_correction(sim, tmp_path, _hourly(), dt=None, swflx_source="x")
        with pytest.raises(ValueError) as err:
            _check(sim, _namelist())
        assert "no global attribute 'dt'" in str(err.value)
        assert "'x' is neither" in str(err.value)

    def test_an_unreadable_header_warns_and_is_not_checked(
        self, sim: ROMSSimulation, tmp_path: Path
    ) -> None:
        (tmp_path / "cor.nc").write_text("not netcdf")
        log = _check(sim, _namelist())
        log.warning.assert_called_once()
        assert "cor.nc" in log.warning.call_args.args[0]

    def test_a_file_not_there_is_skipped(
        self, sim: ROMSSimulation, tmp_path: Path
    ) -> None:
        (tmp_path / "cor.nc").unlink()
        assert not _check(sim, _namelist()).warning.called


def _write_physics_with_swflx(path: Path) -> str:
    xr.Dataset(
        {name: (("t", "x"), np.zeros((2, 2))) for name in PHYSICS_VARIABLES}
        | {"swflx": (("t", "x"), np.zeros((2, 2)), {"units": "m/s"})}
        | {"ocean_time": ("t", np.array([0.0, DAY]), {"units": "second"})},
        attrs={"settings": MATCHING},
    ).to_netcdf(path)
    return str(path)


class TestStepGrid:
    """The records the run's steps meet lie a whole number of steps from the start."""

    def test_records_on_the_step_grid_pass(self, sim: ROMSSimulation) -> None:
        _check(sim, _namelist())

    def test_an_off_grid_record_is_refused_with_its_time(
        self, sim: ROMSSimulation, tmp_path: Path
    ) -> None:
        records = _hourly()
        records[5] += 450.0  # half a step
        _with_correction(sim, tmp_path, records)
        with pytest.raises(
            ValueError, match="stops at the first step that reads it"
        ) as err:
            _check(sim, _namelist())
        assert "other.nc" in str(err.value)
        assert "2025-01-01 05:07:30" in str(err.value)
        assert "steps from the start" in str(err.value)

    def test_one_message_names_the_first_off_grid_record_and_counts_the_rest(
        self, sim: ROMSSimulation, tmp_path: Path
    ) -> None:
        records = [r + 450.0 if 0 < r < DAY else r for r in _hourly()]
        _with_correction(sim, tmp_path, records)
        with pytest.raises(ValueError) as err:
            _check(sim, _namelist())
        message = str(err.value)
        assert message.count("steps from the start") == 1
        assert "2025-01-01 01:07:30" in message
        assert "(and 22 more off the step grid)" in message
        assert "02:07:30" not in message

    def test_the_ROMS_clock_not_the_blueprint_start_sets_the_grid(
        self, sim: ROMSSimulation, tmp_path: Path
    ) -> None:
        """A restart starts ROMS at 00:07:30 whatever the blueprint's start_date."""
        roms_start = START + timedelta(seconds=450)
        on_roms_grid = [450.0 + k * HOUR for k in range(-1, 25)]
        with mock.patch.object(ROMSSimulation, "_roms_start", return_value=roms_start):
            _with_correction(sim, tmp_path, on_roms_grid)
            _check(sim, _namelist())  # off the blueprint start's grid, on ROMS's
            _with_correction(sim, tmp_path, _hourly())
            with pytest.raises(
                ValueError, match="stops at the first step that reads it"
            ):
                _check(sim, _namelist())

    def test_the_start_of_the_run_sets_the_grid(self, sim: ROMSSimulation) -> None:
        """Records on the hour are half a step off a run that starts at 00:07:30."""
        sim.start_date = START + timedelta(seconds=450)
        sim.end_date = START + timedelta(days=1)
        with pytest.raises(ValueError, match="stops at the first step that reads it"):
            _check(sim, _namelist())

    def test_the_dt_sets_the_grid(self, sim: ROMSSimulation, tmp_path: Path) -> None:
        """Hourly records are off a grid of 7-minute steps (dt in the file matches)."""
        _with_correction(sim, tmp_path, _hourly(), dt=420.0)
        with pytest.raises(ValueError, match="stops at the first step that reads it"):
            _check(sim, _namelist(dt=420.0))

    def test_records_beyond_the_bracketing_ones_are_not_checked(
        self, sim: ROMSSimulation, tmp_path: Path
    ) -> None:
        """ROMS never meets the records before the last one at or before the start,
        nor those after the first one at or after the end of the run.
        """
        records = [
            -2 * HOUR + 300.0,
            -HOUR,
            *_hourly(),
            DAY + HOUR,
            DAY + 2 * HOUR + 300,
        ]
        _with_correction(sim, tmp_path, records)
        _check(sim, _namelist())

    def test_the_bracketing_records_are_checked(
        self, sim: ROMSSimulation, tmp_path: Path
    ) -> None:
        """The last record at or before the start and the first at or after the end."""
        first = [-HOUR + 300.0, *_hourly()[1:]]
        last = [*_hourly()[:-1], DAY + 300.0]
        for records in (first, last):
            _with_correction(sim, tmp_path, records)
            with pytest.raises(
                ValueError, match="stops at the first step that reads it"
            ):
                _check(sim, _namelist())

    def test_a_file_with_no_recorded_reference_date_is_checked(
        self, sim: ROMSSimulation, tmp_path: Path
    ) -> None:
        """The records are placed on the namelist's reference date, as ROMS does."""
        records = _hourly()
        records[5] += 450.0
        _with_correction(sim, tmp_path, records)  # no model_reference_date
        with pytest.raises(ValueError, match="stops at the first step that reads it"):
            _check(sim, _namelist())

    def test_the_namelists_reference_date_is_the_epoch(
        self, sim: ROMSSimulation
    ) -> None:
        """The same records, read from another epoch, start a day after the run."""
        nml = _namelist()
        nml.time_stepping.reference_date = [2025, 1, 2]
        with pytest.raises(ValueError, match="no record at or before the start"):
            _check(sim, nml)

    def test_no_record_at_or_before_the_start_is_refused(
        self, sim: ROMSSimulation, tmp_path: Path
    ) -> None:
        _with_correction(sim, tmp_path, _hourly()[1:])
        with pytest.raises(ValueError, match="no record at or before the start") as err:
            _check(sim, _namelist())
        assert "ROMS stops at start-up" in str(err.value)
        assert "start, end and dt" in str(err.value)

    def test_no_record_at_or_after_the_end_is_refused(
        self, sim: ROMSSimulation, tmp_path: Path
    ) -> None:
        _with_correction(sim, tmp_path, _hourly()[:-1])
        with pytest.raises(ValueError, match="no record at or after the end") as err:
            _check(sim, _namelist())
        assert "last steps" in str(err.value)

    def test_a_closing_record_exactly_at_the_end_passes(
        self, sim: ROMSSimulation, tmp_path: Path
    ) -> None:
        """Unlike the physics, no record strictly after the end is needed."""
        assert _hourly()[-1] == DAY
        _with_correction(sim, tmp_path, _hourly())
        _check(sim, _namelist())

    @pytest.mark.parametrize("shift", [0.0, 450.0])
    def test_cor_time_in_days_is_placed_by_its_units(
        self, sim: ROMSSimulation, tmp_path: Path, shift: float
    ) -> None:
        """Read as seconds, records in days would all lie at the start."""
        records = [(r + shift) / DAY for r in _hourly()]
        _with_correction(sim, tmp_path, records, units="day")
        if shift:
            with pytest.raises(
                ValueError, match="stops at the first step that reads it"
            ):
                _check(sim, _namelist())
        else:
            _check(sim, _namelist())

    def test_a_time_axis_in_units_ROMS_does_not_read_is_left_to_the_header_check(
        self, sim: ROMSSimulation, tmp_path: Path
    ) -> None:
        _with_correction(sim, tmp_path, _hourly(), units="minutes")
        with pytest.raises(ValueError, match="units 'minutes'") as err:
            _check(sim, _namelist())
        assert "start, end and dt" not in str(err.value)

    def test_only_the_time_variable_is_read(
        self, sim: ROMSSimulation, tmp_path: Path
    ) -> None:
        """The step check never opens a 2-D correction field."""
        seen: list[str] = []
        real = xr.Variable.values.fget  # type: ignore[attr-defined]

        def spy(self: xr.Variable) -> t.Any:
            seen.append(str(self.dims))
            return real(self)

        with mock.patch.object(xr.Variable, "values", property(spy)):
            _check(sim, _namelist())
        assert seen  # cor_time was read
        assert not [d for d in seen if "'x'" in d]
