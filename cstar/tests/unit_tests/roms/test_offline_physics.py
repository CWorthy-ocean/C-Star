"""Tests for the offline-physics forcing slot: its dataset, how `ROMSSimulation`
lists, windows and checks its files, and the time-variable reading behind both.
"""

from collections.abc import Sequence
from datetime import datetime, timedelta
from pathlib import Path
from unittest import mock

import numpy as np
import pytest
import xarray as xr

from cstar.roms.forcing_window import (
    files_in_window,
    read_file_times,
    uncovered_variables,
)
from cstar.roms.input_dataset import (
    ROMSInputDataset,
    ROMSOfflinePhysics,
    ROMSSurfaceForcing,
)
from cstar.roms.namelist import RomsNamelistOfflineV0_18_0
from cstar.roms.simulation import ROMSSimulation

EXAMPLE_OFFLINE_NAMELIST = (
    Path(__file__).parent / "fixtures" / "example_namelist_offline_0_18.nml"
)
START = datetime(2025, 1, 1)


def _write_physics(
    path: Path,
    first: float,
    last: float,
    units: str | None = "second",
    time_name: str = "ocean_time",
) -> str:
    """Write a tiny history-like file with daily records from day `first` to `last`
    (days since 2025-01-01), the time stored in `units`, and return its location.
    """
    path.parent.mkdir(parents=True, exist_ok=True)
    days = np.arange(first, last + 1.0)
    factor = 86400.0 if units and units.startswith("sec") else 1.0
    attrs = {} if units is None else {"units": units}
    xr.Dataset(
        {
            time_name: (time_name, days * factor, attrs),
            "zeta": ((time_name, "x"), np.zeros((days.size, 2))),
        },
        attrs={"model_reference_date": "2025-01-01 00:00:00"},
    ).to_netcdf(path)
    return str(path)


def _write_swflx(path: Path, first: float, last: float) -> str:
    """Write a tiny surface-flux file (`swflx`, m/s) with daily records from day
    `first` to `last` on ``ocean_time`` (seconds), and return its location.
    """
    path.parent.mkdir(parents=True, exist_ok=True)
    days = np.arange(first, last + 1.0)
    xr.Dataset(
        {
            "ocean_time": ("ocean_time", days * 86400.0, {"units": "second"}),
            "swflx": (("ocean_time", "x"), np.zeros((days.size, 2)), {"units": "m/s"}),
        },
        attrs={"model_reference_date": "2025-01-01 00:00:00"},
    ).to_netcdf(path)
    return str(path)


def _day(n: float) -> datetime:
    return START + timedelta(days=n)


class TestReadFileTimes:
    """Reading the time variable a namelist names, in days."""

    @pytest.mark.parametrize("units", ["second", "seconds since 2025-01-01", "days"])
    def test_seconds_and_days_give_the_same_span(
        self, tmp_path: Path, units: str
    ) -> None:
        """`ocean_time` is converted to days from its `units`."""
        path = Path(_write_physics(tmp_path / "h.nc", 10, 20, units))
        times = read_file_times(path, "ocean_time")
        assert times is not None
        assert times.raw_spans == {"ocean_time": pytest.approx((10.0, 20.0))}
        assert times.variables == {"zeta"}
        assert times.spans["ocean_time"] == (_day(10), _day(20))

    def test_a_custom_name_is_read(self, tmp_path: Path) -> None:
        """A name that does not end in `_time` still names the records."""
        path = Path(_write_physics(tmp_path / "h.nc", 3, 4, time_name="t_phys"))
        times = read_file_times(path, "t_phys")
        assert times is not None
        assert times.variables == {"zeta"}
        assert times.raw_spans == {"t_phys": pytest.approx((3.0, 4.0))}

    def test_default_reading_still_ignores_ocean_time(self, tmp_path: Path) -> None:
        """Without a name `ocean_time` is not a forcing time, as before."""
        path = Path(_write_physics(tmp_path / "h.nc", 10, 20))
        assert read_file_times(path) is None

    @pytest.mark.parametrize("units", [None, "minutes since 1900-01-01"])
    def test_unplaceable_units_leave_the_file_unchecked(
        self, tmp_path: Path, units: str | None
    ) -> None:
        """Units that are neither seconds nor days return None (kept, unchecked)."""
        path = Path(_write_physics(tmp_path / "h.nc", 10, 20, units))
        assert read_file_times(path, "ocean_time") is None

    def test_a_missing_variable_returns_none(self, tmp_path: Path) -> None:
        path = Path(_write_physics(tmp_path / "h.nc", 10, 20))
        assert read_file_times(path, "other_time") is None


class TestWindowAndCoverage:
    """`files_in_window` and `uncovered_variables` on physics files."""

    @staticmethod
    def _times(tmp_path: Path, spans: list[tuple[float, float]], units: str) -> list:
        return [
            read_file_times(
                Path(_write_physics(tmp_path / f"h{i}.nc", a, b, units)), "ocean_time"
            )
            for i, (a, b) in enumerate(spans)
        ]

    @pytest.mark.parametrize("units", ["second", "days"])
    def test_keeps_files_bracketing_the_chunk(self, tmp_path: Path, units: str) -> None:
        """From the last record at or before the start to the first one after the end."""
        times = self._times(tmp_path, [(0, 9), (10, 19), (20, 29)], units)
        assert files_in_window(times, _day(12.5), _day(14.5)) == [False, True, False]
        # the records either side of the chunk lie in the neighbouring files
        assert files_in_window(times, _day(9.5), _day(10.5)) == [True, True, False]
        assert files_in_window(times, _day(19.5), _day(25)) == [False, True, True]

    def test_end_needs_a_record_strictly_after(self, tmp_path: Path) -> None:
        """A last record at the end is short for physics only, and says which side."""
        times = self._times(tmp_path, [(0, 10)], "second")
        strict = {ROMSOfflinePhysics.label}
        kinds = [ROMSOfflinePhysics.label]
        assert uncovered_variables(times, kinds, _day(0), _day(10)) == []
        (span,) = uncovered_variables(
            times, kinds, _day(0), _day(10), record_after_end=strict
        )
        assert span.early_end
        assert not span.late_start
        assert span.needs_record_after_end

        # the same physics are fine for a run that ends before the last record
        assert (
            uncovered_variables(
                times, kinds, _day(0), _day(9.5), record_after_end=strict
            )
            == []
        )

    def test_start_needs_a_record_at_or_before(self, tmp_path: Path) -> None:
        times = self._times(tmp_path, [(5, 20)], "days")
        (span,) = uncovered_variables(
            times,
            ["offline physics"],
            _day(4),
            _day(10),
            record_after_end={"offline physics"},
        )
        assert span.late_start
        assert not span.early_end

    def test_a_gap_between_files_is_a_gap(self, tmp_path: Path) -> None:
        """Files that do not reach one another leave the run uncovered only if the
        span is not spanned; a hole inside the span is ROMS's to find, as for
        other forcing.
        """
        times = self._times(tmp_path, [(0, 4), (8, 12)], "second")
        # both ends covered although a hole lies between the files
        kinds = ["offline physics"] * 2
        strict = set(kinds)
        assert (
            uncovered_variables(
                times, kinds, _day(1), _day(11), record_after_end=strict
            )
            == []
        )
        # a run ending past the last file is reported
        spans = uncovered_variables(
            times, kinds, _day(1), _day(12), record_after_end=strict
        )
        assert [s.variables for s in spans] == [("zeta",)]


class TestSimulation:
    """`ROMSSimulation` windows, lists and checks the offline physics files."""

    @staticmethod
    def _sim(
        sim: ROMSSimulation,
        spans: Sequence[tuple[float, float]],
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
        sim.offline_physics = [
            ROMSOfflinePhysics(
                location=_write_physics(tmp_path / "src" / f"h{i}.nc", a, b, units)
            )
            for i, (a, b) in enumerate(spans)
        ]
        sim.start_date = _day(start_day)
        sim.end_date = _day(end_day)
        return sim

    @staticmethod
    def _names(sim: ROMSSimulation) -> list[str]:
        forcing = sim._forcing_datasets
        return [
            inp.source.basename
            for inp, _ in sim._input_staging_names()
            if inp in forcing
        ]

    def test_dataset_is_partitionable_with_a_label(self, tmp_path: Path) -> None:
        """Pre-partitioned sources are accepted as for other forcing."""
        location = _write_physics(tmp_path / "his.0.nc", 0, 1)
        _write_physics(tmp_path / "his.1.nc", 0, 1)
        ds = ROMSOfflinePhysics(location=location, source_np_xi=1, source_np_eta=2)
        assert isinstance(ds, ROMSInputDataset)
        assert ds.partitionable
        assert ds.label == "offline physics"
        assert ds.source_partitioning

    def test_files_reach_the_inputs_and_frcfiles(
        self, stub_romssimulation: ROMSSimulation, tmp_path: Path
    ) -> None:
        sim = self._sim(stub_romssimulation, [(0, 9), (10, 19)], tmp_path, 3, 5)
        assert all(o in sim.input_datasets for o in sim.offline_physics)
        assert all(o in sim._forcing_datasets for o in sim.offline_physics)
        with mock.patch.object(
            ROMSOfflinePhysics,
            "path_for_roms",
            new_callable=mock.PropertyMock,
            side_effect=[Path("h0.nc"), Path("h1.nc")],
        ):
            # only the file bracketing days 3 to 5 is listed
            assert sim._forcing_paths == [Path("h0.nc")]

    @pytest.mark.parametrize("units", ["second", "days"])
    def test_files_are_windowed_per_run(
        self,
        stub_romssimulation: ROMSSimulation,
        tmp_path: Path,
        monkeypatch: pytest.MonkeyPatch,
        units: str,
    ) -> None:
        monkeypatch.setenv("CSTAR_DATA_HOME", str(tmp_path))
        spans = [(0, 9), (10, 19), (20, 29), (30, 39)]
        sim = self._sim(stub_romssimulation, spans, tmp_path, 12.5, 14.5, units)
        assert self._names(sim) == ["h1.nc"]
        sim = self._sim(stub_romssimulation, spans, tmp_path, 19.5, 25.5, units)
        assert self._names(sim) == ["h1.nc", "h2.nc"]

    def test_namelist_override_names_the_time_variable(
        self,
        stub_romssimulation: ROMSSimulation,
        tmp_path: Path,
        monkeypatch: pytest.MonkeyPatch,
    ) -> None:
        """Before the namelist is read, `namelist_overrides` names the variable."""
        monkeypatch.setenv("CSTAR_DATA_HOME", str(tmp_path))
        sim = self._sim(stub_romssimulation, [(0, 9), (10, 19)], tmp_path, 3, 5)
        sim.offline_physics = [
            ROMSOfflinePhysics(
                location=_write_physics(
                    tmp_path / "src" / f"p{i}.nc", a, b, time_name="t_phys"
                )
            )
            for i, (a, b) in enumerate([(0, 9), (10, 19)])
        ]
        sim.namelist_overrides = {"offline_settings": {"offline_time_name": "t_phys"}}
        assert self._names(sim) == ["p0.nc"]

    def test_other_forcing_is_windowed_as_before(
        self,
        stub_romssimulation: ROMSSimulation,
        tmp_path: Path,
        monkeypatch: pytest.MonkeyPatch,
    ) -> None:
        """A surface file with `ocean_time` as its only time is still never read."""
        monkeypatch.setenv("CSTAR_DATA_HOME", str(tmp_path))
        sim = self._sim(stub_romssimulation, [(0, 9)], tmp_path, 3, 5)
        sim.surface_forcing = [
            ROMSSurfaceForcing(location=_write_physics(tmp_path / "s.nc", 100, 110))
        ]
        sim.offline_physics = []
        with mock.patch(
            "cstar.roms.simulation.read_file_times", wraps=read_file_times
        ) as reader:
            assert sim._forcing_outside_window() == frozenset()
        assert [c.args[1:] for c in reader.call_args_list] == [(None,)]

    @staticmethod
    def _check(sim: ROMSSimulation, time_name: str = "ocean_time") -> None:
        nml = RomsNamelistOfflineV0_18_0.read(EXAMPLE_OFFLINE_NAMELIST)
        nml.time_stepping.dt = 86400.0
        nml.time_stepping.ntimes = 10
        nml.offline_settings.offline_time_name = time_name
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

    @pytest.mark.parametrize("units", ["second", "days"])
    def test_coverage_passes_with_a_record_past_each_end(
        self, stub_romssimulation: ROMSSimulation, tmp_path: Path, units: str
    ) -> None:
        sim = self._sim(stub_romssimulation, [(0, 12)], tmp_path, 1, 11, units)
        for ds in sim.offline_physics:
            ds.get(tmp_path / "staged")
        self._check(sim)

    def test_coverage_names_the_missing_end(
        self, stub_romssimulation: ROMSSimulation, tmp_path: Path
    ) -> None:
        """Physics that stop at the end of the run have no record after it."""
        sim = self._sim(stub_romssimulation, [(0, 11)], tmp_path, 2, 12)
        for ds in sim.offline_physics:
            ds.get(tmp_path / "staged")
        with pytest.raises(ValueError, match="offline physics h0.nc") as err:
            self._check(sim)
        assert "no record after the run ends" in str(err.value)
        assert "starts after the run starts" not in str(err.value)

    def test_coverage_names_the_missing_start(
        self, stub_romssimulation: ROMSSimulation, tmp_path: Path
    ) -> None:
        sim = self._sim(stub_romssimulation, [(5, 20)], tmp_path, 1, 11)
        for ds in sim.offline_physics:
            ds.get(tmp_path / "staged")
        with pytest.raises(ValueError, match="starts after the run starts"):
            self._check(sim)

    def test_coverage_reads_the_namelists_time_name(
        self, stub_romssimulation: ROMSSimulation, tmp_path: Path
    ) -> None:
        """A name set only in the namelist file is what the files are checked on.

        The physics are the only placeable dataset and fall short of the run's
        end, so a check that ignored the namelist's name would find nothing to
        check and pass.
        """
        sim = self._sim(stub_romssimulation, [(0, 11)], tmp_path, 2, 11)
        sim.offline_physics = [
            ROMSOfflinePhysics(
                location=_write_physics(
                    tmp_path / "src" / "p.nc", 0, 11, time_name="t_phys"
                )
            )
        ]
        for ds in sim.offline_physics:
            ds.get(tmp_path / "staged")
        with pytest.raises(ValueError, match="no record after the run ends"):
            self._check(sim, "t_phys")

    @pytest.mark.parametrize(
        ("start_day", "passes"),
        [(0, False), (1, True)],
        ids=["starts-with-the-online-run", "starts-one-period-later"],
    )
    def test_swflx_has_no_record_at_the_online_start(
        self,
        stub_romssimulation: ROMSSimulation,
        tmp_path: Path,
        start_day: float,
        passes: bool,
    ) -> None:
        """The online run writes its first swflx record one output period (here a
        day) after its start, so ROMS stops unless the offline run starts at or
        after it, whatever the physics cover (`check_var_time_coverage`).
        """
        sim = self._sim(stub_romssimulation, [(0, 12)], tmp_path, start_day, 11)
        sim.offline_physics = [
            *sim.offline_physics,
            ROMSOfflinePhysics(
                location=_write_swflx(tmp_path / "src" / "flx.nc", 1, 12)
            ),
        ]
        for ds in sim.offline_physics:
            ds.get(tmp_path / "staged")
        if passes:
            self._check(sim)
            return
        with pytest.raises(ValueError, match="offline physics flx.nc") as err:
            self._check(sim)
        assert "variables swflx" in str(err.value)
        assert "h0.nc" not in str(err.value)
        assert "starts after the run starts" in str(err.value)


def test_to_dict_and_from_dict(
    stub_romssimulation: ROMSSimulation, tmp_path: Path
) -> None:
    """`to_dict` writes the physics only when there are some; `from_dict` reads them."""
    assert "offline_physics" not in stub_romssimulation.to_dict()

    location = _write_physics(tmp_path / "his.nc", 0, 1)
    stub_romssimulation.offline_physics = [
        ROMSOfflinePhysics(location=location, file_hash="abc")
    ]
    written = stub_romssimulation.to_dict()["offline_physics"]
    assert written[0]["location"] == location

    with (
        mock.patch("cstar.roms.simulation.ROMSExternalCodeBase"),
        mock.patch.object(ROMSSimulation, "__init__", return_value=None) as init,
    ):
        ROMSSimulation.from_dict({"offline_physics": written}, directory=tmp_path)

    (rebuilt,) = init.call_args.kwargs["offline_physics"]
    assert isinstance(rebuilt, ROMSOfflinePhysics)
    assert rebuilt.source.location == location
    assert rebuilt.source.file_hash == "abc"
