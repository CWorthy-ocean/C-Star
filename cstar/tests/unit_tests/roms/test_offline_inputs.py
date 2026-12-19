"""Tests for the checks `ROMSSimulation` makes of an offline run's inputs before
compute: the namelist and the physics list agree, the files hold the variables ROMS
reads, and the online run advected its tracers as this run does.
"""

import types
import typing as t
from pathlib import Path
from unittest import mock

import numpy as np
import pytest
import xarray as xr

from cstar.roms.file_system import GENERATED_NAMELIST_NAME, RomsFileSystemManager
from cstar.roms.input_dataset import ROMSOfflinePhysics
from cstar.roms.namelist import (
    OFFLINE_ADVECTION_KEYS,
    OFFLINE_BULK_HEIGHT_KEYS,
    RomsNamelistOfflineV0_18_0,
    is_offline,
    offline_physics_variables,
    offline_time_name,
    online_bulk_height_differences,
)
from cstar.roms.simulation import ROMSSimulation

EXAMPLE_OFFLINE_NAMELIST = (
    Path(__file__).parent / "fixtures" / "example_namelist_offline_0_18.nml"
)
ALL_VARIABLES = ("zeta", "u", "v", "AKs", "ubar", "vbar", "temp", "salt")
MATCHING = (
    "parabolic_splines=.false. passive_horizontal='u3' passive_vertical='default'"
)


def _write(
    path: Path,
    variables: t.Sequence[str] = ALL_VARIABLES,
    settings: str | None = MATCHING,
    time_name: str = "ocean_time",
    units: str | None = "second",
    swflx_units: str | None = "m/s",
) -> str:
    """Write a header-sized physics file and return its location; a ``swflx`` in
    it has the units `swflx_units`.
    """
    attrs = {} if settings is None else {"settings": settings}
    time_attrs = {} if units is None else {"units": units}
    swflx_attrs = {} if swflx_units is None else {"units": swflx_units}
    xr.Dataset(
        {
            name: (("t", "x"), np.zeros((2, 2)), swflx_attrs if name == "swflx" else {})
            for name in variables
        }
        | {time_name: ("t", np.array([0.0, 86400.0]), time_attrs)},
        attrs=attrs,
    ).to_netcdf(path)
    return str(path)


def _namelist(
    *,
    offline: bool = True,
    bulk: bool = False,
    read_ts: bool = False,
    ubar_from_u: bool = False,
    read_swflx: bool = False,
) -> RomsNamelistOfflineV0_18_0:
    nml = RomsNamelistOfflineV0_18_0.read(EXAMPLE_OFFLINE_NAMELIST)
    # set directly: the check under test must not depend on the model's validators
    nml.offline_settings.offline = offline
    nml.offline_settings.offline_bulk_frc = bulk
    nml.offline_settings.offline_read_ts = read_ts
    nml.offline_settings.offline_ubar_from_u = ubar_from_u
    nml.offline_settings.offline_read_swflx = read_swflx
    return nml


def _with_heights(
    nml: RomsNamelistOfflineV0_18_0, heights: tuple[float, float]
) -> RomsNamelistOfflineV0_18_0:
    nml.surf_frc_settings.bulk_tair_height = heights[0]
    nml.surf_frc_settings.bulk_qair_height = heights[1]
    return nml


def _check(sim: ROMSSimulation, nml: t.Any, *, cdr_lite: bool = False) -> mock.Mock:
    """Run the check against `nml`; return the simulation's mocked logger."""
    sim._log = mock.Mock()
    with (
        mock.patch.object(
            ROMSSimulation, "_read_raw_namelist", return_value=(nml, type(nml), "test")
        ),
        mock.patch.object(
            ROMSSimulation, "_layer_namelist_overrides", side_effect=lambda n, *_: n
        ),
        mock.patch.object(ROMSSimulation, "_cdr_lite_enabled", return_value=cdr_lite),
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
    stub_romssimulation.offline_physics = [
        ROMSOfflinePhysics(location=_write(tmp_path / "his.nc"))
    ]
    return stub_romssimulation


def _with_files(sim: ROMSSimulation, tmp_path: Path, **kw: t.Any) -> ROMSSimulation:
    sim.offline_physics = [
        ROMSOfflinePhysics(location=_write(tmp_path / "physics.nc", **kw))
    ]
    return sim


class TestPureRules:
    def test_is_offline_is_one_predicate(self) -> None:
        assert is_offline(_namelist(offline=True))
        assert not is_offline(_namelist(offline=False))
        assert not is_offline(t.cast("t.Any", types.SimpleNamespace()))  # no group

    def test_time_name_from_overrides(self) -> None:
        assert offline_time_name({}) == "ocean_time"
        assert offline_time_name({"offline_settings": {}}) == "ocean_time"
        overrides = {"offline_settings": {"offline_time_name": "t_phys"}}
        assert offline_time_name(overrides) == "t_phys"

    @pytest.mark.parametrize(
        ("settings", "cdr_lite", "expected"),
        [
            ({}, False, ["zeta", "u", "v", "AKs", "ubar", "vbar"]),
            ({"ubar_from_u": True}, False, ["zeta", "u", "v", "AKs"]),
            ({"bulk": True}, False, ["zeta", "u", "v", "AKs", "ubar", "vbar", "temp"]),
            ({}, True, ["zeta", "u", "v", "AKs", "ubar", "vbar", "temp"]),
            (
                {"read_ts": True},
                False,
                ["zeta", "u", "v", "AKs", "ubar", "vbar", "salt"],
            ),
            (
                {"read_swflx": True},
                False,
                ["zeta", "u", "v", "AKs", "ubar", "vbar", "swflx"],
            ),
        ],
    )
    def test_variables(
        self, settings: dict[str, bool], cdr_lite: bool, expected: list[str]
    ) -> None:
        group = _namelist(**settings).offline_settings
        assert offline_physics_variables(group, cdr_lite_tracers=cdr_lite) == expected

    def test_advection_keys_exist_in_the_offline_namelist(self) -> None:
        nml = _namelist()
        for group, key in OFFLINE_ADVECTION_KEYS:
            assert hasattr(getattr(nml, group), key)


class TestNamelistAgreesWithPhysicsList:
    """3(a): decided once, by `is_offline`."""

    def test_offline_without_physics_is_refused(
        self, stub_romssimulation: ROMSSimulation
    ) -> None:
        stub_romssimulation.offline_physics = []
        with pytest.raises(
            ValueError,
            match="needs forcing.offline_physics, or the offline-physics-from",
        ):
            _check(stub_romssimulation, _namelist(offline=True))

    def test_physics_with_a_namelist_that_is_not_offline_is_refused(
        self, sim: ROMSSimulation
    ) -> None:
        with pytest.raises(ValueError, match="does not set offline_settings.offline"):
            _check(sim, _namelist(offline=False))

    def test_physics_with_a_tier_without_the_group_is_refused(
        self, sim: ROMSSimulation
    ) -> None:
        with pytest.raises(ValueError, match="no offline_settings group"):
            _check(sim, types.SimpleNamespace())

    def test_a_release_without_the_group_reads_no_namelist(
        self, stub_romssimulation: ROMSSimulation
    ) -> None:
        """The stub pins 0.16.0: it can never be offline, so nothing is read."""
        stub_romssimulation.offline_physics = []
        with mock.patch.object(ROMSSimulation, "_read_raw_namelist") as read:
            stub_romssimulation._validate_offline_inputs()
        read.assert_not_called()

    def test_neither_passes_and_reads_no_file(
        self, stub_romssimulation: ROMSSimulation
    ) -> None:
        stub_romssimulation.offline_physics = []
        _check(stub_romssimulation, _namelist(offline=False))


class TestVariables:
    """3(b): the union of the files' variable names, from headers."""

    def test_complete_files_pass(self, sim: ROMSSimulation) -> None:
        _check(sim, _namelist(bulk=True, read_ts=True), cdr_lite=True)

    def test_a_missing_variable_is_named(
        self, sim: ROMSSimulation, tmp_path: Path
    ) -> None:
        _with_files(sim, tmp_path, variables=("zeta", "u", "v", "ubar", "vbar"))
        with pytest.raises(ValueError, match="hold no AKs"):
            _check(sim, _namelist())

    def test_ubar_is_not_needed_when_integrated_from_u(
        self, sim: ROMSSimulation, tmp_path: Path
    ) -> None:
        _with_files(sim, tmp_path, variables=("zeta", "u", "v", "AKs"))
        _check(sim, _namelist(ubar_from_u=True))
        with pytest.raises(ValueError, match="ubar, vbar"):
            _check(sim, _namelist(ubar_from_u=False))

    @pytest.mark.parametrize(
        ("kwargs", "cdr_lite", "needed"),
        [
            ({"bulk": True}, False, "temp"),
            ({}, True, "temp"),
            ({"read_ts": True}, False, "salt"),
            ({"read_swflx": True}, False, "swflx"),
        ],
    )
    def test_temp_salt_and_swflx_are_needed_when_read(
        self,
        sim: ROMSSimulation,
        tmp_path: Path,
        kwargs: dict[str, bool],
        cdr_lite: bool,
        needed: str,
    ) -> None:
        _with_files(sim, tmp_path, variables=("zeta", "u", "v", "AKs", "ubar", "vbar"))
        with pytest.raises(ValueError, match=f"hold no {needed}"):
            _check(sim, _namelist(**kwargs), cdr_lite=cdr_lite)

    def test_variables_may_come_from_different_files(
        self, sim: ROMSSimulation, tmp_path: Path
    ) -> None:
        sim.offline_physics = [
            ROMSOfflinePhysics(location=_write(tmp_path / "a.nc", ("zeta", "u", "v"))),
            ROMSOfflinePhysics(
                location=_write(tmp_path / "b.nc", ("AKs", "ubar", "vbar"))
            ),
        ]
        _check(sim, _namelist())

    def test_an_unreadable_header_warns(
        self, sim: ROMSSimulation, tmp_path: Path
    ) -> None:
        (tmp_path / "his.nc").write_text("not netcdf")
        log = _check(sim, _namelist())
        log.warning.assert_called_once()
        text = log.warning.call_args.args[0]
        assert "his.nc" in text
        assert "were not checked" in text

    def test_a_file_not_there_is_skipped(
        self, sim: ROMSSimulation, tmp_path: Path
    ) -> None:
        """A source that is not a local file yet cannot be judged, as for coverage."""
        later = Path(_write(tmp_path / "later.nc", ("zeta",)))
        sim.offline_physics.append(ROMSOfflinePhysics(location=str(later)))
        later.unlink()
        assert not _check(sim, _namelist()).warning.called


class TestOnlineSettings:
    """3(c): the `settings` attribute of the first physics file."""

    def test_matching_settings_pass_quietly(self, sim: ROMSSimulation) -> None:
        assert not _check(sim, _namelist()).warning.called

    def test_each_mismatch_is_named_with_both_values(
        self, sim: ROMSSimulation, tmp_path: Path
    ) -> None:
        _with_files(
            sim,
            tmp_path,
            settings="parabolic_splines=.true. passive_horizontal='hsimt' "
            "passive_vertical='default'",
        )
        with pytest.raises(ValueError) as err:
            _check(sim, _namelist())
        message = str(err.value)
        assert (
            "numerics_settings.parabolic_splines is .false. here but .true." in message
        )
        assert (
            "tracer_advection_settings.passive_horizontal is 'u3' here but 'hsimt'"
            in message
        )
        assert (
            "passive_vertical is 'default' (u3) here but 'default' in the online "
            "run (hsimt)" in message
        )
        assert "namelist_overrides" in message

    def test_only_the_first_file_is_read(
        self, sim: ROMSSimulation, tmp_path: Path
    ) -> None:
        sim.offline_physics = [
            ROMSOfflinePhysics(location=_write(tmp_path / "a.nc")),
            ROMSOfflinePhysics(
                location=_write(tmp_path / "b.nc", settings="parabolic_splines=.true.")
            ),
        ]
        assert not _check(sim, _namelist()).warning.called

    def test_a_missing_attribute_warns_once(
        self, sim: ROMSSimulation, tmp_path: Path
    ) -> None:
        _with_files(sim, tmp_path, settings=None)
        log = _check(sim, _namelist())
        log.warning.assert_called_once()
        assert "physics.nc has no 'settings' attribute" in log.warning.call_args.args[0]

    def test_a_missing_key_warns_once(
        self, sim: ROMSSimulation, tmp_path: Path
    ) -> None:
        _with_files(sim, tmp_path, settings="parabolic_splines=.false. nhmg=.false.")
        log = _check(sim, _namelist())
        log.warning.assert_called_once()
        text = log.warning.call_args.args[0]
        assert "passive_horizontal" in text
        assert "passive_vertical" in text
        assert "parabolic_splines" not in text


def _online_run(
    root: Path,
    namelist_text: str | None = "&surf_frc_settings\n"
    "  bulk_tair_height = 2.0\n  bulk_qair_height = 2.0\n/\n",
) -> str:
    """Build the layout of a run (`RomsFileSystemManager`) under `root`: a physics
    file in its output directory and, unless `namelist_text` is None, the
    namelist C-Star wrote in its run directory. Return the file's location.
    """
    manager = RomsFileSystemManager(root)
    manager.output_dir.mkdir(parents=True)
    manager.run_dir.mkdir(parents=True)
    if namelist_text is not None:
        (manager.run_dir / GENERATED_NAMELIST_NAME).write_text(namelist_text)
    return _write(manager.output_dir / "output_his.20120101000000.nc")


def _heights(tair: str, qair: str) -> str:
    return (
        f"&surf_frc_settings\n  bulk_tair_height = {tair}\n"
        f"  bulk_qair_height = {qair}\n/\n"
    )


def _sim_of(sim: ROMSSimulation, *locations: str) -> ROMSSimulation:
    sim.offline_physics = [ROMSOfflinePhysics(location=loc) for loc in locations]
    return sim


class TestBulkHeights:
    """With ``offline_bulk_frc`` the offline run recomputes P - E with the heights
    of its own namelist: they must be the online run's.
    """

    def test_the_keys_exist_in_the_offline_namelist(self) -> None:
        nml = _namelist()
        for key in OFFLINE_BULK_HEIGHT_KEYS:
            assert hasattr(nml.surf_frc_settings, key)

    def test_equal_heights_pass_quietly(
        self, sim: ROMSSimulation, tmp_path: Path
    ) -> None:
        _sim_of(sim, _online_run(tmp_path / "online"))
        assert not _check(sim, _namelist(bulk=True)).warning.called

    @pytest.mark.parametrize(
        ("online", "heights", "expected"),
        [
            (("10.0", "2.0"), (2.0, 2.0), "surf_frc_settings.bulk_tair_height is 2.0"),
            (("2.0", "10.0"), (2.0, 2.0), "surf_frc_settings.bulk_qair_height is 2.0"),
        ],
    )
    def test_a_different_height_is_refused(
        self,
        sim: ROMSSimulation,
        tmp_path: Path,
        online: tuple[str, str],
        heights: tuple[float, float],
        expected: str,
    ) -> None:
        _sim_of(sim, _online_run(tmp_path / "online", _heights(*online)))
        with pytest.raises(ValueError, match="bulk heights differ") as err:
            _check(sim, _with_heights(_namelist(bulk=True), heights))
        assert expected in str(err.value)

    def test_the_message_names_the_file_both_values_and_the_fix(
        self, sim: ROMSSimulation, tmp_path: Path
    ) -> None:
        _sim_of(sim, _online_run(tmp_path / "online", _heights("10.0", "2.0")))
        with pytest.raises(ValueError) as err:
            _check(sim, _with_heights(_namelist(bulk=True), (2.0, 2.0)))
        message = str(err.value)
        online = RomsFileSystemManager(tmp_path / "online").run_dir
        assert str(online / GENERATED_NAMELIST_NAME) in message
        assert "bulk_tair_height is 2.0 here but 10.0 in the online run" in message
        assert "offline_bulk_frc" in message
        assert "namelist_overrides" in message

    def test_without_offline_bulk_frc_nothing_is_read(
        self, sim: ROMSSimulation, tmp_path: Path
    ) -> None:
        _sim_of(sim, _online_run(tmp_path / "online", _heights("10.0", "10.0")))
        with mock.patch(
            "cstar.roms.simulation.online_bulk_height_differences"
        ) as compare:
            log = _check(sim, _with_heights(_namelist(bulk=False), (2.0, 2.0)))
        compare.assert_not_called()
        assert not log.warning.called

    def test_no_namelist_beside_the_file_warns_and_passes(
        self, sim: ROMSSimulation, tmp_path: Path
    ) -> None:
        _sim_of(sim, _online_run(tmp_path / "online", None))
        log = _check(sim, _namelist(bulk=True))
        log.warning.assert_called_once()
        text = log.warning.call_args.args[0]
        assert "bulk_tair_height" in text
        assert "no namelist C-Star wrote" in text
        assert "output_his.20120101000000.nc" in text

    def test_physics_outside_an_output_directory_warns_and_passes(
        self, sim: ROMSSimulation, tmp_path: Path
    ) -> None:
        # a namelist exists where the layout would put it, but the file is not
        # in an output directory
        manager = RomsFileSystemManager(tmp_path / "online")
        manager.run_dir.mkdir(parents=True)
        (manager.run_dir / GENERATED_NAMELIST_NAME).write_text(_heights("10", "10"))
        other = tmp_path / "online" / "elsewhere"
        other.mkdir()
        _sim_of(sim, _write(other / "his.nc"))
        log = _check(sim, _with_heights(_namelist(bulk=True), (2.0, 2.0)))
        log.warning.assert_called_once()
        assert "no namelist C-Star wrote" in log.warning.call_args.args[0]

    @pytest.mark.parametrize(
        "text",
        ["&surf_frc_settings\n  surf_frc_type = 'bulk'\n/\n", "&other\n  a = 1\n/\n"],
    )
    def test_absent_keys_warn_and_pass(
        self, sim: ROMSSimulation, tmp_path: Path, text: str
    ) -> None:
        _sim_of(sim, _online_run(tmp_path / "online", text))
        log = _check(sim, _with_heights(_namelist(bulk=True), (5.0, 5.0)))
        log.warning.assert_called_once()
        message = log.warning.call_args.args[0]
        assert "does not hold a number for" in message
        assert "bulk_tair_height" in message
        assert "bulk_qair_height" in message

    def test_an_unparsable_namelist_warns_and_passes(
        self, sim: ROMSSimulation, tmp_path: Path
    ) -> None:
        _sim_of(sim, _online_run(tmp_path / "online", "&surf_frc_settings\n  = = (\n"))
        log = _check(sim, _with_heights(_namelist(bulk=True), (5.0, 5.0)))
        log.warning.assert_called_once()
        text = log.warning.call_args.args[0]
        assert "could not read" in text
        assert "does not hold a number" not in text

    def test_malformed_input_f90nml_asserts_on_warns_and_passes(
        self, sim: ROMSSimulation, tmp_path: Path
    ) -> None:
        _sim_of(
            sim,
            _online_run(
                tmp_path / "online",
                "&surf_frc_settings\n bulk_tair_height = (1,2\n/\n",
            ),
        )
        log = _check(sim, _with_heights(_namelist(bulk=True), (5.0, 5.0)))
        log.warning.assert_called_once()
        assert "could not read" in log.warning.call_args.args[0]

    def test_a_symlinked_output_directory_finds_the_namelist(
        self, sim: ROMSSimulation, tmp_path: Path
    ) -> None:
        location = _online_run(tmp_path / "real", _heights("10.0", "2.0"))
        # a run whose output directory lives elsewhere
        run = RomsFileSystemManager(tmp_path / "run")
        run.run_dir.mkdir(parents=True)
        (run.run_dir / GENERATED_NAMELIST_NAME).write_text(_heights("10.0", "2.0"))
        run.output_dir.symlink_to(Path(location).parent, target_is_directory=True)
        _sim_of(sim, str(run.output_dir / Path(location).name))
        # the real directory holds a namelist too; only the linked run's counts
        (
            RomsFileSystemManager(tmp_path / "real").run_dir / GENERATED_NAMELIST_NAME
        ).unlink()
        with pytest.raises(ValueError, match="bulk heights differ") as err:
            _check(sim, _with_heights(_namelist(bulk=True), (2.0, 2.0)))
        assert str(run.run_dir / GENERATED_NAMELIST_NAME) in str(err.value)

    def test_a_linked_output_directory_is_judged_by_the_run_that_wrote_it(
        self, sim: ROMSSimulation, tmp_path: Path
    ) -> None:
        """B/output links to A/output: A's namelist, not B's, made the files."""
        location = _online_run(tmp_path / "a", _heights("10.0", "2.0"))
        b = RomsFileSystemManager(tmp_path / "b")
        b.run_dir.mkdir(parents=True)
        (b.run_dir / GENERATED_NAMELIST_NAME).write_text(_heights("2.0", "2.0"))
        b.output_dir.symlink_to(Path(location).parent, target_is_directory=True)
        _sim_of(sim, str(b.output_dir / Path(location).name))
        with pytest.raises(ValueError, match="bulk heights differ") as err:
            _check(sim, _with_heights(_namelist(bulk=True), (2.0, 2.0)))
        a_namelist = RomsFileSystemManager(tmp_path / "a").run_dir
        assert str(a_namelist / GENERATED_NAMELIST_NAME) in str(err.value)

    def test_a_symlinked_file_in_the_output_directory_finds_the_namelist(
        self, sim: ROMSSimulation, tmp_path: Path
    ) -> None:
        run = RomsFileSystemManager(tmp_path / "run")
        run.run_dir.mkdir(parents=True)
        run.output_dir.mkdir(parents=True)
        (run.run_dir / GENERATED_NAMELIST_NAME).write_text(_heights("10.0", "2.0"))
        elsewhere = tmp_path / "elsewhere"
        elsewhere.mkdir()
        target = _write(elsewhere / "his.nc")
        (run.output_dir / "output_his.nc").symlink_to(target)
        _sim_of(sim, str(run.output_dir / "output_his.nc"))
        with pytest.raises(ValueError, match="bulk heights differ"):
            _check(sim, _with_heights(_namelist(bulk=True), (2.0, 2.0)))

    def test_a_directory_of_symlinks_to_a_runs_output_finds_the_namelist(
        self, sim: ROMSSimulation, tmp_path: Path
    ) -> None:
        location = _online_run(tmp_path / "online", _heights("10.0", "2.0"))
        gathered = tmp_path / "gathered_output"
        gathered.mkdir()
        (gathered / "his.nc").symlink_to(location)
        _sim_of(sim, str(gathered / "his.nc"))
        with pytest.raises(ValueError, match="bulk heights differ"):
            _check(sim, _with_heights(_namelist(bulk=True), (2.0, 2.0)))

    def test_a_source_that_is_not_a_local_file_warns_and_passes(
        self, sim: ROMSSimulation, tmp_path: Path
    ) -> None:
        source = Path(_write(tmp_path / "gone.nc"))
        staged = Path(_write(tmp_path / "staged.nc"))
        sim.offline_physics = [ROMSOfflinePhysics(location=str(source))]
        source.unlink()
        with (
            mock.patch.object(
                ROMSOfflinePhysics,
                "exists_locally",
                new_callable=mock.PropertyMock,
                return_value=True,
            ),
            mock.patch.object(
                ROMSOfflinePhysics, "_working_copy_files", return_value=[staged]
            ),
        ):
            log = _check(sim, _namelist(bulk=True))
        log.warning.assert_called_once()
        assert "is not a local file C-Star can read" in log.warning.call_args.args[0]

    def test_the_warning_names_one_file_and_counts_the_rest(
        self, sim: ROMSSimulation, tmp_path: Path
    ) -> None:
        _sim_of(
            sim,
            *[_online_run(tmp_path / f"r{i}", None) for i in range(3)],
        )
        text = _check(sim, _namelist(bulk=True)).warning.call_args.args[0]
        assert text.count("output_his.20120101000000.nc") == 1
        assert "and 2 more" in text

    def test_each_online_run_is_checked(
        self, sim: ROMSSimulation, tmp_path: Path
    ) -> None:
        _sim_of(
            sim,
            _online_run(tmp_path / "a", _heights("2.0", "2.0")),
            _online_run(tmp_path / "b", _heights("2.0", "10.0")),
        )
        with pytest.raises(ValueError) as err:
            _check(sim, _with_heights(_namelist(bulk=True), (2.0, 2.0)))
        assert str(tmp_path / "b") in str(err.value)
        assert str(tmp_path / "a") not in str(err.value)

    def test_one_warning_covers_every_dataset(
        self, sim: ROMSSimulation, tmp_path: Path
    ) -> None:
        _sim_of(
            sim,
            _online_run(tmp_path / "a", None),
            _online_run(tmp_path / "b", "&surf_frc_settings\n/\n"),
        )
        log = _check(sim, _namelist(bulk=True))
        log.warning.assert_called_once()


class TestOnlineBulkHeightDifferences:
    def _file(self, tmp_path: Path, text: str) -> str:
        path = tmp_path / "online.nml"
        path.write_text(text)
        return str(path)

    def test_equal_and_integer_heights_agree(self, tmp_path: Path) -> None:
        path = self._file(tmp_path, _heights("2", "10.0"))
        assert online_bulk_height_differences(
            path, _with_heights(_namelist(), (2.0, 10.0))
        ) == ([], [], False)

    def test_differences_name_both_values(self, tmp_path: Path) -> None:
        path = self._file(tmp_path, _heights("10.0", "10.0"))
        differing, unknown, bad = online_bulk_height_differences(
            path, _with_heights(_namelist(), (2.0, 10.0))
        )
        assert unknown == []
        assert not bad
        assert differing == [
            "surf_frc_settings.bulk_tair_height is 2.0 here but 10.0 in the online run"
        ]

    def test_close_floats_are_equal(self, tmp_path: Path) -> None:
        path = self._file(tmp_path, _heights("2.0000000001", "2.0"))
        assert online_bulk_height_differences(
            path, _with_heights(_namelist(), (2.0, 2.0))
        ) == ([], [], False)

    def test_absent_and_non_numeric_keys_are_unknown(self, tmp_path: Path) -> None:
        path = self._file(
            tmp_path, "&surf_frc_settings\n  bulk_qair_height = 'two'\n/\n"
        )
        assert online_bulk_height_differences(path, _namelist()) == (
            [],
            [
                "surf_frc_settings.bulk_tair_height",
                "surf_frc_settings.bulk_qair_height",
            ],
            False,
        )

    def test_a_logical_is_not_a_height(self, tmp_path: Path) -> None:
        path = self._file(tmp_path, _heights(".true.", "2.0"))
        assert online_bulk_height_differences(path, _namelist()) == (
            [],
            ["surf_frc_settings.bulk_tair_height"],
            False,
        )

    @pytest.mark.parametrize(
        "text",
        [
            # f90nml asserts on this one instead of raising its own error
            "&surf_frc_settings\n bulk_tair_height = (1,2\n/\n",
            _heights("2.0", "2.0") + _heights("3.0", "3.0"),  # the group twice
            None,  # no such file
        ],
    )
    def test_an_unreadable_file_leaves_every_key_unknown(
        self, tmp_path: Path, text: str | None
    ) -> None:
        path = (
            str(tmp_path / "missing.nml")
            if text is None
            else self._file(tmp_path, text)
        )
        differing, unknown, bad = online_bulk_height_differences(path, _namelist())
        assert differing == []
        assert len(unknown) == 2
        assert bad


class TestTimeVariable:
    """Each file holds the namelist's time variable, in units ROMS accepts."""

    def test_a_file_without_the_time_variable_is_refused(
        self, sim: ROMSSimulation, tmp_path: Path
    ) -> None:
        _with_files(sim, tmp_path, time_name="t_phys")
        with pytest.raises(ValueError, match="no time variable 'ocean_time'") as err:
            _check(sim, _namelist())
        assert "offline_settings.offline_time_name" in str(err.value)

    def test_the_namelists_name_is_the_one_required(
        self, sim: ROMSSimulation, tmp_path: Path
    ) -> None:
        _with_files(sim, tmp_path, time_name="t_phys")
        nml = _namelist()
        nml.offline_settings.offline_time_name = "t_phys"
        _check(sim, nml)

    @pytest.mark.parametrize(
        ("units", "found"),
        [
            (None, "no units attribute"),
            ("minutes since 1900-01-01", "units 'minutes since 1900-01-01'"),
            ("Seconds", "units 'Seconds'"),
        ],
    )
    def test_units_ROMS_stops_on_are_refused(
        self, sim: ROMSSimulation, tmp_path: Path, units: str | None, found: str
    ) -> None:
        _with_files(sim, tmp_path, units=units)
        with pytest.raises(ValueError, match=found):
            _check(sim, _namelist())

    @pytest.mark.parametrize(
        "units",
        ["second", "seconds since 2025-01-01", "hours since 1900-01-01", "days"],
    )
    def test_units_ROMS_reads_pass(
        self, sim: ROMSSimulation, tmp_path: Path, units: str
    ) -> None:
        _with_files(sim, tmp_path, units=units)
        _check(sim, _namelist())


class TestSwflxUnits:
    """With ``offline_read_swflx`` ROMS stops unless ``swflx`` is in m/s or m s-1."""

    @pytest.mark.parametrize("units", ["m/s", "m s-1", " m/s", "m s-1  "])
    def test_units_ROMS_accepts_pass(
        self, sim: ROMSSimulation, tmp_path: Path, units: str
    ) -> None:
        _with_files(
            sim, tmp_path, variables=(*ALL_VARIABLES, "swflx"), swflx_units=units
        )
        _check(sim, _namelist(read_swflx=True))

    @pytest.mark.parametrize(
        ("units", "found"),
        [
            (None, "no units attribute"),
            ("cm/day", "units 'cm/day'"),
            ("m/s since", "units 'm/s since'"),
            ("M/S", "units 'M/S'"),
            ("m  s-1", "units 'm  s-1'"),
        ],
    )
    def test_other_units_are_refused(
        self, sim: ROMSSimulation, tmp_path: Path, units: str | None, found: str
    ) -> None:
        _with_files(
            sim, tmp_path, variables=(*ALL_VARIABLES, "swflx"), swflx_units=units
        )
        with pytest.raises(ValueError, match=f"physics.nc: 'swflx' has {found}") as err:
            _check(sim, _namelist(read_swflx=True))
        assert "'m/s' or 'm s-1'" in str(err.value)

    def test_each_file_holding_swflx_is_checked(
        self, sim: ROMSSimulation, tmp_path: Path
    ) -> None:
        sim.offline_physics = [
            ROMSOfflinePhysics(location=_write(tmp_path / "a.nc")),
            ROMSOfflinePhysics(
                location=_write(tmp_path / "b.nc", ("swflx",), swflx_units="mm/day")
            ),
        ]
        with pytest.raises(ValueError, match="b.nc: 'swflx' has units 'mm/day'"):
            _check(sim, _namelist(read_swflx=True))

    def test_units_are_not_read_without_read_swflx(
        self, sim: ROMSSimulation, tmp_path: Path
    ) -> None:
        _with_files(
            sim, tmp_path, variables=(*ALL_VARIABLES, "swflx"), swflx_units="mm/day"
        )
        _check(sim, _namelist())


class TestStagedCopies:
    def test_the_staged_copy_of_a_remote_source_is_read(
        self, sim: ROMSSimulation, tmp_path: Path
    ) -> None:
        """A source that is not a local file is judged by its staged copy."""
        source = Path(_write(tmp_path / "gone.nc", ("zeta",)))
        staged = Path(_write(tmp_path / "staged.nc", ("zeta", "u", "v", "AKs")))
        sim.offline_physics = [ROMSOfflinePhysics(location=str(source))]
        source.unlink()
        nml = _namelist(ubar_from_u=True)
        with (
            mock.patch.object(
                ROMSOfflinePhysics,
                "exists_locally",
                new_callable=mock.PropertyMock,
                return_value=True,
            ),
            mock.patch.object(
                ROMSOfflinePhysics, "_working_copy_files", return_value=[staged]
            ),
        ):
            _check(sim, nml)  # complete: nothing refused
            nml.offline_settings.offline_read_ts = True
            with pytest.raises(ValueError, match="hold no salt"):
                _check(sim, nml)


class TestAdvectionEquivalence:
    """`'default'` and the scheme it stands for are one setting."""

    @staticmethod
    def _online(horizontal: str, vertical: str, splines: str) -> str:
        return (
            f"parabolic_splines={splines} passive_horizontal='{horizontal}' "
            f"passive_vertical='{vertical}'"
        )

    @pytest.mark.parametrize(
        ("splines", "online_vertical", "offline_vertical"),
        [
            (True, "spline", "default"),
            (True, "default", "spline"),
            (False, "u3", "default"),
            (False, "default", "u3"),
        ],
    )
    def test_default_equals_its_scheme(
        self,
        sim: ROMSSimulation,
        tmp_path: Path,
        splines: bool,
        online_vertical: str,
        offline_vertical: t.Literal["default", "u3", "c4", "spline"],
    ) -> None:
        text = ".true." if splines else ".false."
        _with_files(sim, tmp_path, settings=self._online("u3", online_vertical, text))
        nml = _namelist()
        nml.numerics_settings.parabolic_splines = splines
        nml.tracer_advection_settings.passive_vertical = offline_vertical
        assert not _check(sim, nml).warning.called

    def test_a_real_difference_is_refused(
        self, sim: ROMSSimulation, tmp_path: Path
    ) -> None:
        _with_files(sim, tmp_path, settings=self._online("u3", "c4", ".false."))
        with pytest.raises(ValueError, match="passive_vertical is 'default' \\(u3\\)"):
            _check(sim, _namelist())

    def test_default_resolves_with_the_online_splines(
        self, sim: ROMSSimulation, tmp_path: Path
    ) -> None:
        """Online 'default' with splines is 'spline', not this run's 'u3'."""
        _with_files(sim, tmp_path, settings=self._online("u3", "default", ".true."))
        nml = _namelist()
        nml.tracer_advection_settings.passive_vertical = "u3"
        with pytest.raises(ValueError, match="passive_vertical"):
            _check(sim, nml)


class TestSchemaMemo:
    def test_selection_is_made_once_until_the_clone_appears(
        self, stub_romssimulation: ROMSSimulation
    ) -> None:
        sim = stub_romssimulation
        sim._namelist_schema = None
        copy = types.SimpleNamespace(path=Path("/clone"))
        with (
            mock.patch.object(
                ROMSSimulation,
                "_select_namelist_schema",
                return_value=RomsNamelistOfflineV0_18_0,
            ) as select,
            mock.patch.object(
                type(sim.codebase),
                "working_copy",
                new_callable=mock.PropertyMock,
                return_value=None,
            ) as working_copy,
        ):
            sim._namelist_schema_and_source()
            sim._namelist_schema_and_source()
            assert select.call_count == 1
            # once the repo is staged a hash pin can resolve: select again
            working_copy.return_value = copy
            sim._namelist_schema_and_source()
            sim._namelist_schema_and_source()
            assert select.call_count == 2
