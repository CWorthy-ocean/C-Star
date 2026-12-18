from collections.abc import Callable
from datetime import datetime
from pathlib import Path

import numpy as np
import pytest
import xarray as xr
import yaml

from cstar.applications.ucla_roms.models import UclaRomsBlueprint
from cstar.applications.ucla_roms.resume import (
    RESUME_SUFFIX,
    find_resume_restart,
    prepare_resume_blueprint,
    resume_blueprint_from_restart,
)
from cstar.base.exceptions import CstarExpectationFailed
from cstar.orchestration.serialization import deserialize
from cstar.roms.file_system import RomsFileSystemManager

RESUME_LOGGER_NAME = "cstar.applications.ucla_roms.resume"
"""The logger name used by `cstar.applications.ucla_roms.resume`."""


NC_FILL_DOUBLE = 9.969209968386869e36
"""netCDF's default fill value for a double: what an unwritten `ocean_time` reads."""

NC_FILL_INT = -2147483647
"""netCDF's default fill value for an int, as `mpi_masking` leaves a step number."""


def _write_netcdf(
    path: Path,
    records: int = 2,
    *,
    last_time: float | None = None,
    last_step: int | None = None,
    time_units: str = "second",
    dt: float | None = 60.0,
) -> None:
    """Write a tiny, real restart file at `path`, creating parents as needed.

    Like the restarts ucla-roms writes: `ocean_time` and `time_step` (step
    number first) along an unlimited `time` dimension, one step of the `dt`
    global attribute (60 s) apart, with `records` records: by default the whole
    pair ROMS starts from; fewer for an attempt that stopped between the two.
    `last_time` or `last_step` replaces the last record's `ocean_time` or step
    number, as an attempt killed while ParallelIO wrote that record's fields
    leaves them (a fill value, or 0). `dt` `None` leaves out the `dt` global
    attribute, as roms-marbl-gpu does.
    """
    path.parent.mkdir(parents=True, exist_ok=True)
    per_unit = 86400.0 if time_units.startswith("day") else 1.0
    ocean_time = [(378694740.0 + 60.0 * i) / per_unit for i in range(records)]
    time_step = [[59 + i, i + 1, i + 1, 0, 0, 0] for i in range(records)]
    if records and last_time is not None:
        ocean_time[-1] = last_time
    if records and last_step is not None:
        time_step[-1][0] = last_step
    xr.Dataset(
        {
            "ocean_time": ("time", ocean_time, {"units": time_units}),
            "time_step": (
                ("time", "auxil"),
                np.array(time_step, dtype=np.int32).reshape(records, 6),
            ),
        },
        attrs={} if dt is None else {"dt": dt},
    ).to_netcdf(
        path,
        unlimited_dims=["time"],
        encoding={"ocean_time": {"_FillValue": None}},
    )


def _write_corrupt(path: Path) -> None:
    """Write bytes that are not valid netCDF at `path`."""
    path.parent.mkdir(parents=True, exist_ok=True)
    path.write_bytes(b"not netcdf")


SEGMENTS = ("000", "001", "002", "003", "004", "005")
"""The partition segments of a restart split over the 6 pieces the tests expect."""


def _piece_name(ts: str, seg: str) -> str:
    """Build a partitioned restart file name for timestamp `ts`, segment `seg`."""
    return f"output_rst.{ts}.{seg}.nc"


def _whole_name(ts: str) -> str:
    """Build a whole (unpartitioned) restart file name for timestamp `ts`."""
    return f"output_rst.{ts}.nc"


class TestFindResumeRestart:
    """Tests for `find_resume_restart`."""

    def test_newest_complete_partitioned_set_wins(self, tmp_path: Path) -> None:
        """The newest timestamp with a complete partition set is returned."""
        older, newer = "20200601000000", "20200701000000"
        for ts in (older, newer):
            for seg in ("000", "001", "002", "003", "004", "005"):
                _write_netcdf(tmp_path / _piece_name(ts, seg))

        result = find_resume_restart(tmp_path, expected_pieces=6)

        assert result is not None
        assert result.formatted_timestamp == newer
        assert result.partition == 0

    def test_incomplete_newest_falls_back_to_older_complete(
        self, tmp_path: Path, caplog: pytest.LogCaptureFixture
    ) -> None:
        """An incomplete newest set is skipped (with a warning) in favor of an
        older, complete set.
        """
        older, newer = "20200601000000", "20200701000000"
        for seg in ("000", "001", "002", "003", "004", "005"):
            _write_netcdf(tmp_path / _piece_name(older, seg))
        for seg in ("000", "001", "002", "003", "004"):
            _write_netcdf(tmp_path / _piece_name(newer, seg))

        with caplog.at_level("WARNING", logger=RESUME_LOGGER_NAME):
            result = find_resume_restart(tmp_path, expected_pieces=6)

        assert result is not None
        assert result.formatted_timestamp == older
        assert any("5 of 6" in r.message for r in caplog.records)

    def test_corrupt_piece_falls_back_to_older_complete(
        self, tmp_path: Path, caplog: pytest.LogCaptureFixture
    ) -> None:
        """A newest set with one unreadable piece is skipped in favor of an
        older, fully-readable set.
        """
        older, newer = "20200601000000", "20200701000000"
        for seg in ("000", "001", "002", "003", "004", "005"):
            _write_netcdf(tmp_path / _piece_name(older, seg))
        for seg in ("000", "001", "002", "003", "004"):
            _write_netcdf(tmp_path / _piece_name(newer, seg))
        _write_corrupt(tmp_path / _piece_name(newer, "005"))

        with caplog.at_level("WARNING", logger=RESUME_LOGGER_NAME):
            result = find_resume_restart(tmp_path, expected_pieces=6)

        assert result is not None
        assert result.formatted_timestamp == older
        assert any(
            f"piece {_piece_name(newer, '005')} is unreadable" in r.message
            for r in caplog.records
        )

    def test_nothing_usable_returns_none(self, tmp_path: Path) -> None:
        """`None` is returned when no timestamp has a complete piece set."""
        for seg in ("000", "001"):
            _write_netcdf(tmp_path / _piece_name("20200601000000", seg))

        assert find_resume_restart(tmp_path, expected_pieces=6) is None

    def test_empty_dir_returns_none(self, tmp_path: Path) -> None:
        """`None` is returned when the search directory has no candidates."""
        assert find_resume_restart(tmp_path, expected_pieces=6) is None
        assert find_resume_restart(tmp_path, expected_pieces=None) is None

    def test_pio_mode_picks_newest_whole_readable_file(
        self, tmp_path: Path, caplog: pytest.LogCaptureFixture
    ) -> None:
        """In ParallelIO mode (`expected_pieces=None`), the newest readable
        whole file is chosen and a corrupt newer file is skipped.
        """
        older, newer, newest = "20200601000000", "20200701000000", "20200801000000"
        _write_netcdf(tmp_path / _whole_name(older))
        _write_netcdf(tmp_path / _whole_name(newer))
        _write_corrupt(tmp_path / _whole_name(newest))

        with caplog.at_level("WARNING", logger=RESUME_LOGGER_NAME):
            result = find_resume_restart(tmp_path, expected_pieces=None)

        assert result is not None
        assert result.formatted_timestamp == newer
        assert any(
            f"{_whole_name(newest)} is unreadable" in r.message for r in caplog.records
        )

    def test_half_pair_falls_back_to_the_previous_whole_pair(
        self, tmp_path: Path, caplog: pytest.LogCaptureFixture
    ) -> None:
        """A whole file holding only the first record of its pair, left by an
        attempt cancelled between the two, is skipped with one warning naming
        it and its record count, for the previous whole pair.
        """
        whole_pair, half_pair = "20120101010000", "20120101020000"
        _write_netcdf(tmp_path / _whole_name(whole_pair))
        _write_netcdf(tmp_path / _whole_name(half_pair), records=1)

        with caplog.at_level("WARNING", logger=RESUME_LOGGER_NAME):
            result = find_resume_restart(tmp_path, expected_pieces=None)

        assert result is not None
        assert result.formatted_timestamp == whole_pair
        assert [r.message for r in caplog.records] == [
            f"restart {half_pair} in {tmp_path} skipped: {_whole_name(half_pair)} "
            "holds 1 of the 2 records ROMS starts from"
        ]

    def test_one_short_piece_falls_back_to_older_complete(
        self, tmp_path: Path, caplog: pytest.LogCaptureFixture
    ) -> None:
        """A newest set with one piece short of the pair is skipped, naming
        that piece, in favor of an older set whose pieces all hold it.
        """
        older, newer = "20200601000000", "20200701000000"
        for seg in SEGMENTS:
            _write_netcdf(tmp_path / _piece_name(older, seg))
            _write_netcdf(
                tmp_path / _piece_name(newer, seg), records=1 if seg == "003" else 2
            )

        with caplog.at_level("WARNING", logger=RESUME_LOGGER_NAME):
            result = find_resume_restart(tmp_path, expected_pieces=6)

        assert result is not None
        assert result.formatted_timestamp == older
        assert [r.message for r in caplog.records] == [
            f"restart {newer} in {tmp_path} skipped: piece "
            f"{_piece_name(newer, '003')} holds 1 of the 2 records ROMS starts from"
        ]

    @pytest.mark.parametrize(
        ("last_time", "last_step"),
        [
            pytest.param(NC_FILL_DOUBLE, 0, id="time-and-step-unwritten"),
            pytest.param(NC_FILL_DOUBLE, None, id="time-unwritten"),
            pytest.param(None, 0, id="step-unwritten"),
            pytest.param(None, NC_FILL_INT, id="step-fill-value"),
        ],
    )
    def test_unfinished_last_record_falls_back_to_the_previous_restart(
        self,
        tmp_path: Path,
        caplog: pytest.LogCaptureFixture,
        last_time: float | None,
        last_step: int | None,
    ) -> None:
        """A whole file with two records whose last one is unfinished (its time
        or step number never written, as a kill during a ParallelIO write
        leaves it) is skipped with one warning, for the previous restart.
        """
        older, newer = "20120101010000", "20120101020000"
        _write_netcdf(tmp_path / _whole_name(older))
        _write_netcdf(
            tmp_path / _whole_name(newer), last_time=last_time, last_step=last_step
        )

        with caplog.at_level("WARNING", logger=RESUME_LOGGER_NAME):
            result = find_resume_restart(tmp_path, expected_pieces=None)

        assert result is not None
        assert result.formatted_timestamp == older
        assert [r.message for r in caplog.records] == [
            f"restart {newer} in {tmp_path} skipped: {_whole_name(newer)} ends "
            "with an unfinished record (not one time step after the record "
            "before it)"
        ]

    @pytest.mark.parametrize(
        ("last_step", "usable"),
        [pytest.param(None, True, id="whole"), pytest.param(0, False, id="unfinished")],
    )
    def test_without_dt_only_the_step_numbers_are_checked(
        self, tmp_path: Path, last_step: int | None, usable: bool
    ) -> None:
        """A restart without the `dt` attribute, as roms-marbl-gpu writes it, is
        checked on its step numbers alone: a whole pair is chosen even with an
        `ocean_time` that `dt` could not confirm, and an unfinished one skipped.
        """
        _write_netcdf(
            tmp_path / _whole_name("20120101010000"),
            last_time=NC_FILL_DOUBLE if usable else None,
            last_step=last_step,
            dt=None,
        )

        result = find_resume_restart(tmp_path, expected_pieces=None)

        assert (result is not None) is usable

    def test_times_in_days_are_one_step_apart(self, tmp_path: Path) -> None:
        """`ocean_time` in days (copied from initial conditions that use days)
        is compared with `dt` in seconds, so a whole pair is still chosen.
        """
        _write_netcdf(tmp_path / _whole_name("20120101010000"), time_units="days")

        result = find_resume_restart(tmp_path, expected_pieces=None)

        assert result is not None
        assert result.formatted_timestamp == "20120101010000"

    @pytest.mark.parametrize("records", [0, 1])
    @pytest.mark.parametrize("expected_pieces", [None, 6])
    def test_only_short_restarts_leave_nothing_usable(
        self, tmp_path: Path, records: int, expected_pieces: int | None
    ) -> None:
        """With every restart short of the pair (an empty file, killed before
        its first record, or half a pair), there is no usable restart.
        """
        for ts in ("20200601000000", "20200701000000"):
            if expected_pieces is None:
                _write_netcdf(tmp_path / _whole_name(ts), records=records)
            else:
                for seg in SEGMENTS:
                    _write_netcdf(tmp_path / _piece_name(ts, seg), records=records)

        assert find_resume_restart(tmp_path, expected_pieces=expected_pieces) is None

    def test_partition_pieces_ignored_when_expected_is_none(
        self, tmp_path: Path
    ) -> None:
        """Partition pieces are ignored in ParallelIO mode; no whole file
        means no usable restart, even though pieces exist.
        """
        for seg in ("000", "001", "002"):
            _write_netcdf(tmp_path / _piece_name("20200601000000", seg))

        assert find_resume_restart(tmp_path, expected_pieces=None) is None

    def test_whole_file_ignored_when_expected_is_int(self, tmp_path: Path) -> None:
        """A whole file is ignored when a partitioned restart is expected."""
        _write_netcdf(tmp_path / _whole_name("20200601000000"))

        assert find_resume_restart(tmp_path, expected_pieces=6) is None


@pytest.fixture
def bp_factory(tmp_path: Path, bp_templates_dir: Path) -> Callable[..., Path]:
    """Return a factory that writes a ucla_roms blueprint YAML file to disk.

    Parameters
    ----------
    tmp_path : Path
        Pytest's per-test temporary directory.
    bp_templates_dir : Path
        Fixture returning the path to the blueprint templates directory.

    Returns
    -------
    Callable[..., Path]
        Factory taking `use_pio`, `n_procs_x`, and `n_procs_y` keyword
        arguments and returning the path to the written blueprint.
    """

    def _make(*, use_pio: bool = False, n_procs_x: int = 2, n_procs_y: int = 3) -> Path:
        tpl_path = bp_templates_dir / "blueprint.yaml"
        with tpl_path.open() as fp:
            data = yaml.safe_load(fp)

        working_dir = tmp_path / "run"
        data["working_dir"] = str(working_dir)
        data["partitioning"]["use_pio"] = use_pio
        data["partitioning"]["n_procs_x"] = n_procs_x
        data["partitioning"]["n_procs_y"] = n_procs_y
        data["runtime_params"]["start_date"] = "2020-01-01 00:00:00"
        data["runtime_params"]["end_date"] = "2020-12-01 00:00:00"

        bp_path = tmp_path / "blueprint.yaml"
        with bp_path.open("w") as fp:
            yaml.safe_dump(data, fp)

        return bp_path

    return _make


class TestPrepareResumeBlueprint:
    """Tests for `prepare_resume_blueprint`."""

    def test_resumes_from_complete_partitioned_restart(
        self, bp_factory: Callable[..., Path]
    ) -> None:
        """A complete restart found in `temp_output` produces a derived
        blueprint continuing from it, and leaves the original untouched.
        """
        bp_path = bp_factory(use_pio=False, n_procs_x=2, n_procs_y=3)
        before = bp_path.read_bytes()

        bp = deserialize(bp_path, UclaRomsBlueprint)
        fs = RomsFileSystemManager(bp.effective_working_dir)

        ts = "20200601000000"
        piece_paths = [
            fs.temp_output_dir / _piece_name(ts, seg)
            for seg in ("000", "001", "002", "003", "004", "005")
        ]
        for piece_path in piece_paths:
            _write_netcdf(piece_path)

        result = prepare_resume_blueprint(str(bp_path))

        expected_out = fs.run_dir / f"{bp_path.stem}.{RESUME_SUFFIX}.yaml"
        assert Path(result) == expected_out

        new_bp = deserialize(result, UclaRomsBlueprint)
        ic = new_bp.initial_conditions.data[0]
        assert Path(str(ic.location)) == piece_paths[0].resolve()
        assert ic.partitioned is True
        assert new_bp.runtime_params.start_date.strftime("%Y%m%d%H%M%S") == ts

        assert bp_path.read_bytes() == before

    def test_no_restart_found_returns_uri_unchanged(
        self, bp_factory: Callable[..., Path], caplog: pytest.LogCaptureFixture
    ) -> None:
        """No usable restart in `temp_output` leaves the blueprint untouched
        and warns.
        """
        bp_path = bp_factory(use_pio=False)

        with caplog.at_level("WARNING", logger=RESUME_LOGGER_NAME):
            result = prepare_resume_blueprint(str(bp_path))

        assert result == str(bp_path)
        assert any("No usable restart found" in r.message for r in caplog.records)

    def test_only_half_pairs_return_uri_unchanged(
        self, bp_factory: Callable[..., Path]
    ) -> None:
        """A ParallelIO run whose only restart is half a pair resumes from its
        original initial conditions: the blueprint comes back unchanged.
        """
        bp_path = bp_factory(use_pio=True)
        bp = deserialize(bp_path, UclaRomsBlueprint)
        fs = RomsFileSystemManager(bp.effective_working_dir)
        _write_netcdf(fs.output_dir / _whole_name("20200601000000"), records=1)

        assert prepare_resume_blueprint(str(bp_path)) == str(bp_path)

    def test_restart_at_or_after_end_date_raises(
        self, bp_factory: Callable[..., Path]
    ) -> None:
        """A restart at or after `end_date` raises `CstarExpectationFailed`,
        since the run appears to have already finished.
        """
        bp_path = bp_factory(use_pio=False, n_procs_x=2, n_procs_y=3)
        bp = deserialize(bp_path, UclaRomsBlueprint)
        fs = RomsFileSystemManager(bp.effective_working_dir)

        ts = "20201201000000"  # == end_date
        for seg in ("000", "001", "002", "003", "004", "005"):
            _write_netcdf(fs.temp_output_dir / _piece_name(ts, seg))

        with pytest.raises(CstarExpectationFailed):
            prepare_resume_blueprint(str(bp_path))

    def test_use_pio_searches_output_dir_and_is_not_partitioned(
        self, bp_factory: Callable[..., Path]
    ) -> None:
        """A ParallelIO blueprint searches `output` (not `temp_output`) and
        the resulting override is not marked as partitioned.
        """
        bp_path = bp_factory(use_pio=True)
        bp = deserialize(bp_path, UclaRomsBlueprint)
        fs = RomsFileSystemManager(bp.effective_working_dir)

        ts = "20200601000000"
        whole_path = fs.output_dir / _whole_name(ts)
        _write_netcdf(whole_path)

        result = prepare_resume_blueprint(str(bp_path))

        new_bp = deserialize(result, UclaRomsBlueprint)
        ic = new_bp.initial_conditions.data[0]
        assert Path(str(ic.location)) == whole_path.resolve()
        assert ic.partitioned is False

    def test_relative_locations_survive_the_move_to_the_run_directory(
        self, bp_factory: Callable[..., Path], tmp_path: Path
    ) -> None:
        """Relative locations are anchored where the original blueprint lives, so the
        derived blueprint, written into the run directory, still points at them.
        """
        bp_path = bp_factory(use_pio=True)
        data = yaml.safe_load(bp_path.read_text())
        data["grid"]["data"][0]["location"] = "../relative_grid.nc"
        nested_bp_path = tmp_path / "bps" / "blueprint.yaml"
        nested_bp_path.parent.mkdir()
        nested_bp_path.write_text(yaml.safe_dump(data))

        bp = deserialize(bp_path, UclaRomsBlueprint)
        fs = RomsFileSystemManager(bp.effective_working_dir)
        _write_netcdf(fs.output_dir / _whole_name("20200601000000"))

        result = prepare_resume_blueprint(str(nested_bp_path))

        new_bp = deserialize(result, UclaRomsBlueprint)
        assert str(new_bp.grid.data[0].location) == str(tmp_path / "relative_grid.nc")


class TestResumeBlueprintFromRestart:
    """Tests for `resume_blueprint_from_restart`, which another application
    calls with its own blueprint class and its own restart search.
    """

    @staticmethod
    def _joined(
        bp: UclaRomsBlueprint, fs: RomsFileSystemManager
    ) -> tuple[Path, int | None]:
        """Search `output` for whole files, whatever the blueprint says."""
        return fs.output_dir, None

    @staticmethod
    def _end_date(bp: UclaRomsBlueprint) -> datetime:
        return bp.runtime_params.end_date

    def test_resumes_from_where_locate_says(
        self, bp_factory: Callable[..., Path]
    ) -> None:
        """A whole restart in the directory `locate` names is found and a
        `.resume.yaml` continuing from it is written, even though the blueprint
        itself is not a ParallelIO one.
        """
        bp_path = bp_factory(use_pio=False)
        bp = deserialize(bp_path, UclaRomsBlueprint)
        fs = RomsFileSystemManager(bp.effective_working_dir)
        ts = "20200601000000"
        whole_path = fs.output_dir / _whole_name(ts)
        _write_netcdf(whole_path)
        before = bp_path.read_bytes()

        result = resume_blueprint_from_restart(
            str(bp_path), UclaRomsBlueprint, self._joined, end_date=self._end_date
        )

        assert Path(result) == fs.run_dir / f"{bp_path.stem}.{RESUME_SUFFIX}.yaml"
        new_bp = deserialize(result, UclaRomsBlueprint)
        ic = new_bp.initial_conditions.data[0]
        assert Path(str(ic.location)) == whole_path.resolve()
        assert ic.partitioned is False
        assert new_bp.runtime_params.start_date.strftime("%Y%m%d%H%M%S") == ts
        assert bp_path.read_bytes() == before

    def test_locate_is_given_the_blueprint_and_its_file_layout(
        self, bp_factory: Callable[..., Path]
    ) -> None:
        """`locate` receives the loaded blueprint and the layout of its working
        directory; with no restart there, the blueprint is returned unchanged.
        """
        bp_path = bp_factory(use_pio=False)
        seen: list[tuple[UclaRomsBlueprint, RomsFileSystemManager]] = []

        def locate(
            bp: UclaRomsBlueprint, fs: RomsFileSystemManager
        ) -> tuple[Path, int | None]:
            seen.append((bp, fs))
            return fs.output_dir, None

        result = resume_blueprint_from_restart(
            str(bp_path), UclaRomsBlueprint, locate, end_date=self._end_date
        )

        assert result == str(bp_path)
        [(bp, fs)] = seen
        assert isinstance(bp, UclaRomsBlueprint)
        assert fs.root_dir == bp.effective_working_dir

    def test_errors_from_locate_propagate(
        self, bp_factory: Callable[..., Path]
    ) -> None:
        """A blueprint `locate` cannot place a search for is refused as it says."""

        def locate(
            bp: UclaRomsBlueprint, fs: RomsFileSystemManager
        ) -> tuple[Path, int | None]:
            raise CstarExpectationFailed("cannot tell where the restarts are")

        with pytest.raises(CstarExpectationFailed, match="cannot tell where"):
            resume_blueprint_from_restart(
                str(bp_factory()), UclaRomsBlueprint, locate, end_date=self._end_date
            )

    def test_end_date_accessor_says_when_the_run_finished(
        self, bp_factory: Callable[..., Path]
    ) -> None:
        """A restart at or after the end the accessor reads is refused."""
        bp_path = bp_factory(use_pio=True)
        bp = deserialize(bp_path, UclaRomsBlueprint)
        fs = RomsFileSystemManager(bp.effective_working_dir)
        _write_netcdf(fs.output_dir / _whole_name("20200601000000"))

        with pytest.raises(CstarExpectationFailed, match="appears to have finished"):
            resume_blueprint_from_restart(
                str(bp_path),
                UclaRomsBlueprint,
                self._joined,
                # the run is taken to end before the restart
                end_date=lambda bp: bp.runtime_params.start_date,
            )
