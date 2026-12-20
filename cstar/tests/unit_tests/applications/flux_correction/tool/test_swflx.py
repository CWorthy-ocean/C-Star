"""P - E (swflx): in the physics files or in files of its own with its own time axis; the explicit choice; its units."""

import json
import re
from pathlib import Path

import netCDF4 as nc
import numpy as np
import pytest

from cstar.applications.flux_correction.tool import __main__ as flux_cli
from cstar.applications.flux_correction.tool import config, correction
from cstar.applications.flux_correction.tool.grid import Grid
from cstar.tests.unit_tests.applications.flux_correction.tool.synthetic import (
    DAY,
    GRID,
    NRIVER,
    START,
    cli,
    read_cor,
    same_arrays,
    synth_sw,
    validate_cor_file,
    write_phys,
    write_river,
    write_swflx,
)

END = START + 12 * 3600.0
SEL = ["--start", START, "--end", END]  # 48 steps of 900 s
SEL6 = [*SEL, "--cadence", "6h"]  # physics records 0, 6, 12 h


@pytest.fixture()
def phys13(tmp_path, fields13):
    return write_phys(tmp_path / "phys.nc", fields13, range(13))


def fields_at(times, t, scale=1e-7):
    """Swflx linearly interpolated in time between records at `times` (computed here, point by point)"""
    times = np.asarray(times, float)
    k = min(max(int(np.searchsorted(times, t, side="right")) - 1, 0), len(times) - 2)
    w = (t - times[k]) / (times[k + 1] - times[k])
    return (1 - w) * synth_sw(times[k], scale) + w * synth_sw(times[k + 1], scale)


def accumulated_pe(times, nsteps=48, dt=900.0, scale=1e-7):
    """Max over steps and interior wet cells of |sum of dt*swflx(step midpoints)|: what a correction made without P - E
    leaves in the carried zeta of a driver that adds it
    """
    g = Grid.from_file(GRID)
    total, worst = 0.0, 0.0
    for m in range(nsteps):
        total = total + dt * fields_at(times, START + (m + 0.5) * dt, scale)
        worst = max(worst, np.abs(total[g.unk]).max())
    return worst


SERIES = {
    # finer than the physics, records at the physics records and in between
    "fine": START + 1800.0 * np.arange(25),
    # a cadence the physics does not have: 45 minutes, never at a physics record, on the step grid, starting before the run
    "unaligned": START - 1800.0 + 2700.0 * np.arange(18),
    # coarser than the correction intervals and extending beyond the run on both sides at times off the step grid
    "wide": np.array([START - 5000.37, START + 20700.0, END + 7777.77]),
}


@pytest.mark.parametrize("kind", ["fine", "unaligned", "wide"])
def test_swflx_file_with_its_own_cadence(tmp_path, phys13, kind):
    times = SERIES[kind]
    sw = write_swflx(tmp_path / f"sw_{kind}.nc", times)
    out = tmp_path / "cor.nc"
    stats = flux_cli.main(cli(out, phys13, *SEL6, "--swflx-from", sw, "--check"))
    assert stats["check"]["dz_all"] <= 1e-10 and stats["check"]["dz_rec"] <= 1e-10
    inside = [t for t in times if START < t < END]
    cuts = sorted(set(inside) | {START + 6 * 3600.0})
    assert (
        len(stats["intervals"]) == len(cuts) + 1
    )  # cut at every swflx record inside, and the physics'
    assert [row["t0"] for row in stats["intervals"]] == [START, *cuts]
    validate_cor_file(out, 900.0, 48, START)
    with nc.Dataset(out) as o:
        assert o.swflx_source == "saved:swflx" and o.swflx_files == str(sw)
    # a correction made without P - E, run by a driver that adds it: the carried zeta misses by the accumulated P - E,
    # which is computed here from the records (linear in time between them) without the tool
    none = tmp_path / "none.nc"
    flux_cli.main(cli(none, phys13, *SEL6))
    setup = config.resolve(
        flux_cli.build_parser().parse_args(cli(none, phys13, *SEL6, "--swflx-from", sw))
    )
    try:
        missed = correction.replay(none, setup, driver_swflx=True)["dz_all"]
        assert correction.replay(none, setup, driver_swflx=False)["dz_all"] <= 1e-10
    finally:
        setup.close()
    expected = accumulated_pe(times)
    assert expected > 1e-4 and missed == pytest.approx(expected, rel=1e-6)


def test_swflx_file_same_cadence_as_physics_equals_swflx_in_the_physics(
    tmp_path, fields13
):
    t = START + 3600.0 * np.arange(13)
    inside = write_phys(
        tmp_path / "in.nc",
        fields13,
        range(13),
        swflx=np.array([synth_sw(x) for x in t]),
    )
    plain = write_phys(tmp_path / "plain.nc", fields13, range(13))
    sw = write_swflx(tmp_path / "sw.nc", t)
    flux_cli.main(cli(tmp_path / "a.nc", inside, "--swflx", "swflx", "--check"))
    flux_cli.main(cli(tmp_path / "b.nc", plain, "--swflx-from", sw, "--check"))
    same_arrays(read_cor(tmp_path / "a.nc"), read_cor(tmp_path / "b.nc"), rel=1e-12)
    assert np.abs(read_cor(tmp_path / "a.nc")["du_cor0"]).max() > 1.0


def test_swflx_in_the_physics_files_and_a_river_record_inside_a_physics_interval(
    tmp_path, fields13
):
    """The climatology's river record of day 4398 falls 5.5 h into the run, in the middle of an hourly interval: the
    correction is cut there and P - E (sw0, sw1) is taken at the cut, not at the physics record
    """
    t = (fields13["t_days"][:13] + 14.75 + 0.5 / 24) * DAY
    p = write_phys(
        tmp_path / "p.nc",
        fields13,
        range(13),
        shift_days=14.75 + 0.5 / 24,
        swflx=np.array([synth_sw(x) for x in t]),
    )
    out = tmp_path / "cor.nc"
    stats = flux_cli.main(cli(out, p, "--swflx", "swflx", "--check"))
    assert len(stats["intervals"]) == 13 and any(
        abs(r["t0"] - 4398.0 * DAY) < 1e-6 for r in stats["intervals"]
    )
    assert stats["check"]["dz_all"] <= 1e-10 and stats["check"]["dz_rec"] <= 1e-10
    none = tmp_path / "none.nc"
    flux_cli.main(cli(none, p, "--swflx", "none"))
    assert np.abs(read_cor(out)["du_cor0"] - read_cor(none)["du_cor0"]).max() > 0.1
    # the same with the P - E in a file of its own, with records off the physics' (and the river's) times
    sw = write_swflx(
        tmp_path / "sw.nc",
        np.concatenate([[t[0] - 600.0], t[0] + 2700.0 * np.arange(1, 17)]),
    )
    plain = write_phys(
        tmp_path / "plain.nc", fields13, range(13), shift_days=14.75 + 0.5 / 24
    )
    stats2 = flux_cli.main(
        cli(tmp_path / "cor2.nc", plain, "--swflx-from", sw, "--check")
    )
    assert stats2["check"]["dz_all"] <= 1e-10


def test_swflx_in_several_files_with_their_own_time_name_and_units(tmp_path, phys13):
    t = START - 3600.0 + 3600.0 * np.arange(15)
    one = write_swflx(tmp_path / "one.nc", t)
    a = write_swflx(
        tmp_path / "part_a.nc", t[:6], tvar="swtime", tdim="sw_rec", tunits="hours"
    )
    b = write_swflx(
        tmp_path / "part_b.nc", t[6:], tvar="swtime", tdim="sw_rec", tunits="days"
    )
    ref = tmp_path / "ref.nc"
    flux_cli.main(cli(ref, phys13, *SEL6, "--swflx-from", one))
    out = tmp_path / "cor.nc"
    flux_cli.main(
        cli(
            out,
            phys13,
            *SEL6,
            "--swflx-from",
            tmp_path / "part_*.nc",
            "--swflx-time-name",
            "swtime",
        )
    )
    same_arrays(read_cor(ref), read_cor(out), rel=1e-12)
    with nc.Dataset(out) as o:
        assert o.swflx_files == f"{a};{b}"
    with pytest.raises(
        ValueError,
        match=r"part_a\.nc: no time variable 'ocean_time' \(--swflx-time-name\)",
    ):
        flux_cli.main(cli(tmp_path / "x.nc", phys13, *SEL6, "--swflx-from", a))
    no_units = write_swflx(tmp_path / "nounits.nc", t, tunits=None)
    with pytest.raises(
        ValueError,
        match=r"nounits\.nc:ocean_time: time units None do not start with second, hour or day; "
        r"state them with --swflx-time-units",
    ):
        flux_cli.main(cli(tmp_path / "x.nc", phys13, *SEL6, "--swflx-from", no_units))
    flux_cli.main(
        cli(
            tmp_path / "u.nc",
            phys13,
            *SEL6,
            "--swflx-from",
            no_units,
            "--swflx-time-units",
            "second",
        )
    )
    same_arrays(read_cor(ref), read_cor(tmp_path / "u.nc"), rel=1e-12)


def test_swflx_records_inside_the_run_must_be_on_the_step_grid(tmp_path, phys13):
    bad = write_swflx(
        tmp_path / "bad.nc",
        START + np.array([-3600.0, 0.0, 1800.0, 3660.0, 7200.0, 50000.0]),
    )
    with pytest.raises(
        ValueError,
        match=r"swflx record 3 of .*bad\.nc at t = .* is not on the step grid .*off by 60 s",
    ):
        flux_cli.main(cli(tmp_path / "x.nc", phys13, *SEL6, "--swflx-from", bad))
    out = write_swflx(
        tmp_path / "outside.nc", START + np.array([-3601.0, 1800.0, 50001.0])
    )  # off-grid records outside
    flux_cli.main(
        cli(tmp_path / "ok.nc", phys13, *SEL6, "--swflx-from", out, "--check")
    )


def test_swflx_must_cover_the_run(tmp_path, phys13):
    late = write_swflx(tmp_path / "late.nc", START + np.array([900.0, 3600.0, 50000.0]))
    early = write_swflx(
        tmp_path / "early.nc", START + np.array([-900.0, 3600.0, 40000.0])
    )
    with pytest.raises(
        ValueError, match=r"swflx records .*late\.nc.*do not cover the run"
    ) as e:
        flux_cli.main(cli(tmp_path / "x.nc", phys13, *SEL6, "--swflx-from", late))
    assert (
        "the first swflx record is 900 s after the run start: an online wrt_swflx file has no record at the online start "
        "(its first record is one output period later), so start the run (--start, and the offline run) at or after "
        f"t = {START + 900.0:g} s"
    ) in str(e.value) and "the last swflx record" not in str(e.value)
    with pytest.raises(
        ValueError, match=r"swflx records .*early\.nc.*do not cover the run"
    ):
        flux_cli.main(cli(tmp_path / "x.nc", phys13, *SEL6, "--swflx-from", early))
    short = write_swflx(tmp_path / "short.nc", START + np.array([0.0, 3600.0, 40000.0]))
    with pytest.raises(
        ValueError,
        match=r"short\.nc.*do not cover the run.*the last swflx record is 3200 s before the run end",
    ) as e:
        flux_cli.main(cli(tmp_path / "x.nc", phys13, *SEL6, "--swflx-from", short))
    assert "online start" not in str(e.value)
    # an online wrt_swflx file: its first record is one output period (1 h) after the online start: start the run there
    online = write_swflx(tmp_path / "online.nc", START + 3600.0 * np.arange(1, 13))
    with pytest.raises(ValueError, match="after the run start"):
        flux_cli.main(
            cli(tmp_path / "x.nc", phys13, "--end", END, "--swflx-from", online)
        )
    stats = flux_cli.main(
        cli(
            tmp_path / "x.nc",
            phys13,
            "--start",
            START + 3600.0,
            "--end",
            END,
            "--swflx-from",
            online,
        )
    )
    assert stats["start_time"] == START + 3600.0
    dup = write_swflx(
        tmp_path / "dup.nc", START + np.array([0.0, 3600.0, 3600.0005, 50000.0])
    )
    with pytest.raises(ValueError, match=r"duplicate swflx times"):
        flux_cli.main(cli(tmp_path / "x.nc", phys13, *SEL6, "--swflx-from", dup))


def test_swflx_series_interpolates_and_holds_two_records(tmp_path, phys13):
    times = START + np.array([-1800.0, 0.0, 2700.0, 5400.0, 20700.0, 50000.0])
    sw = write_swflx(tmp_path / "sw.nc", times)
    setup = config.resolve(
        flux_cli.build_parser().parse_args(
            cli(tmp_path / "x.nc", phys13, *SEL6, "--swflx-from", sw)
        )
    )
    try:
        ser = setup.swflx
        for t in (
            START,
            START + 900.0,
            START + 2700.0,
            START + 4000.0,
            START + 5400.0,
            START + 12600.0,
            START + 30000.0,
            START + 2700.0,
            START + 900.0,
        ):
            want = fields_at(times, t)
            assert np.abs((ser.at(t) - want)[setup.grid.m > 0]).max() <= 1e-12 * 1e-7
            assert len(ser._held) <= 2
        with pytest.raises(ValueError, match="swflx at t = "):
            ser.at(START - 3000.0)
        with pytest.raises(ValueError, match="swflx at t = "):
            ser.at(START + 60000.0)
    finally:
        setup.close()


@pytest.mark.parametrize(
    "units,factor",
    [
        ("centimeter day-1", 8.64e6),
        ("cm/day", 8.64e6),
        ("m/s", 1.0),
        ("meter second-1", 1.0),
    ],
)
def test_swflx_units_are_converted_to_m_per_s(tmp_path, phys13, units, factor):
    t = START + 3600.0 * np.arange(13)
    ref = write_swflx(tmp_path / "ref.nc", t)
    f = write_swflx(tmp_path / "f.nc", t, units=units, factor=factor)
    flux_cli.main(cli(tmp_path / "a.nc", phys13, "--swflx-from", ref))
    flux_cli.main(cli(tmp_path / "b.nc", phys13, "--swflx-from", f))
    same_arrays(read_cor(tmp_path / "a.nc"), read_cor(tmp_path / "b.nc"), rel=1e-12)


def test_unknown_or_missing_swflx_units_are_errors_unless_stated(
    tmp_path, phys13, fields13
):
    t = START + 3600.0 * np.arange(13)
    ref = write_swflx(tmp_path / "ref.nc", t)
    flux_cli.main(cli(tmp_path / "ref_cor.nc", phys13, "--swflx-from", ref))
    odd = write_swflx(tmp_path / "odd.nc", t, units="furlongs/fortnight")
    none = write_swflx(tmp_path / "none.nc", t, units=None)
    wrong = write_swflx(
        tmp_path / "wrong.nc", t, units="m/s", factor=8.64e6
    )  # cm/day numbers, attribute says m/s
    with pytest.raises(
        ValueError,
        match=r"odd\.nc: swflx: units 'furlongs/fortnight' are neither m/s nor cm/day; state them with --swflx-units",
    ):
        flux_cli.main(cli(tmp_path / "x.nc", phys13, "--swflx-from", odd))
    with pytest.raises(
        ValueError,
        match=r"none\.nc: swflx: no units attribute; state them with --swflx-units",
    ):
        flux_cli.main(cli(tmp_path / "x.nc", phys13, "--swflx-from", none))
    for f in (odd, none):
        flux_cli.main(
            cli(tmp_path / "u.nc", phys13, "--swflx-from", f, "--swflx-units", "m/s")
        )
        same_arrays(
            read_cor(tmp_path / "ref_cor.nc"), read_cor(tmp_path / "u.nc"), rel=1e-12
        )
    # the command line wins over a file's own (here wrong) attribute
    flux_cli.main(
        cli(tmp_path / "o.nc", phys13, "--swflx-from", wrong, "--swflx-units", "cm/day")
    )
    same_arrays(
        read_cor(tmp_path / "ref_cor.nc"), read_cor(tmp_path / "o.nc"), rel=1e-12
    )
    # the same rules for swflx saved in the physics files
    t_days = np.array([synth_sw(x) for x in t])
    p_none = write_phys(tmp_path / "pn.nc", fields13, range(13), swflx=t_days)
    with nc.Dataset(p_none, "a") as o:
        o["swflx"].delncattr("units")
    with pytest.raises(ValueError, match=r"pn\.nc: swflx: no units attribute"):
        flux_cli.main(cli(tmp_path / "x.nc", p_none, "--swflx", "swflx"))
    flux_cli.main(
        cli(tmp_path / "pn_cor.nc", p_none, "--swflx", "swflx", "--swflx-units", "m/s")
    )
    with pytest.raises(SystemExit):  # only m/s and cm/day exist
        flux_cli.build_parser().parse_args(
            cli(tmp_path / "x.nc", phys13, "--swflx-units", "knots")
        )


def test_the_choice_is_explicit_when_swflx_data_exists(tmp_path, fields13):
    sw = np.array([synth_sw(START + 3600.0 * k) for k in range(13)])
    p = write_phys(tmp_path / "p.nc", fields13, range(13), swflx=sw)
    plain = write_phys(tmp_path / "plain.nc", fields13, range(13))
    out = tmp_path / "x.nc"
    with pytest.raises(
        ValueError,
        match=r"the physics files hold swflx \(first: .*p\.nc\): pass --swflx swflx to subtract it "
        r"from the correction or --swflx none to ignore it",
    ):
        flux_cli.main(cli(out, p))
    assert not out.exists()
    flux_cli.main(cli(tmp_path / "none.nc", p, "--swflx", "none"))
    flux_cli.main(
        cli(tmp_path / "ref.nc", plain)
    )  # no swflx anywhere, no flag: P - E = 0
    same_arrays(
        read_cor(tmp_path / "none.nc"), read_cor(tmp_path / "ref.nc"), rel=1e-12
    )
    for n in ("none", "ref"):
        with nc.Dataset(tmp_path / f"{n}.nc") as o:
            assert o.swflx_source == "none" and o.swflx_files == "none"
    # one of the files holds swflx and the other does not: an error naming both, with or without the flag
    a = write_phys(tmp_path / "a.nc", fields13, range(5), swflx=sw[:5])
    b = write_phys(tmp_path / "b.nc", fields13, range(5, 13))
    with pytest.raises(
        ValueError,
        match=r"variable 'swflx' is in 1 of 2 files only: in .*a\.nc, missing from .*b\.nc",
    ):
        flux_cli.main(cli(out, [a, b]))
    with pytest.raises(ValueError, match=r"b\.nc: no variable 'swflx'"):
        flux_cli.main(cli(out, [a, b], "--swflx", "swflx"))
    flux_cli.main(
        cli(tmp_path / "ok.nc", [a, b], "--swflx", "none")
    )  # ignoring it is allowed
    # contradictory flags
    sep = write_swflx(tmp_path / "sep.nc", START + 3600.0 * np.arange(13))
    with pytest.raises(ValueError, match="--swflx auto no longer exists"):
        flux_cli.main(cli(out, p, "--swflx", "auto"))
    with pytest.raises(ValueError, match="--swflx none contradicts --swflx-from"):
        flux_cli.main(cli(out, plain, "--swflx", "none", "--swflx-from", sep))
    with pytest.raises(FileNotFoundError, match=r"--swflx-from .*nothing\*\.nc"):
        flux_cli.main(cli(out, plain, "--swflx-from", tmp_path / "nothing*.nc"))
    bare = write_swflx(tmp_path / "bare.nc", START + 3600.0 * np.arange(13), name="pme")
    with pytest.raises(ValueError, match=r"bare\.nc: no variable 'swflx'"):
        flux_cli.main(cli(out, plain, "--swflx-from", bare))
    flux_cli.main(
        cli(tmp_path / "pme.nc", plain, "--swflx-from", bare, "--swflx", "pme")
    )
    with nc.Dataset(tmp_path / "pme.nc") as o:
        assert o.swflx_source == "saved:pme"


def test_swflx_from_files_beats_swflx_in_the_physics_when_asked_for(tmp_path, fields13):
    t = START + 3600.0 * np.arange(13)
    other = np.array(
        [synth_sw(x, 5e-7) for x in t]
    )  # the physics holds a different P - E
    p = write_phys(tmp_path / "p.nc", fields13, range(13), swflx=other)
    plain = write_phys(tmp_path / "plain.nc", fields13, range(13))
    sep = write_swflx(tmp_path / "sep.nc", t)
    flux_cli.main(
        cli(tmp_path / "a.nc", p, "--swflx-from", sep)
    )  # explicit: no complaint about the physics' swflx
    flux_cli.main(cli(tmp_path / "b.nc", plain, "--swflx-from", sep))
    same_arrays(read_cor(tmp_path / "a.nc"), read_cor(tmp_path / "b.nc"), rel=1e-12)
    flux_cli.main(cli(tmp_path / "c.nc", p, "--swflx", "swflx"))  # the physics' own
    assert (
        np.abs(
            read_cor(tmp_path / "a.nc")["du_cor0"]
            - read_cor(tmp_path / "c.nc")["du_cor0"]
        ).max()
        > 0.1
    )


def test_swflx_from_the_cadence_records_when_saved_with_the_physics(tmp_path, fields13):
    """Swflx saved with the physics is the series of the records USED (the thinned physics the run reads), not of every
    record of the files: linear between 0, 6 and 12 h whatever the hourly values in between
    """
    sw = np.array([synth_sw(START + 3600.0 * k) for k in range(13)])
    p = write_phys(tmp_path / "p.nc", fields13, range(13), swflx=sw)
    flux_cli.main(cli(tmp_path / "a.nc", p, *SEL6, "--swflx", "swflx", "--check"))
    thin = write_phys(
        tmp_path / "thin.nc", fields13, range(0, 13, 6), swflx=sw[::6]
    )  # the thinned physics, as the run reads it
    flux_cli.main(cli(tmp_path / "b.nc", thin, *SEL, "--swflx", "swflx", "--check"))
    same_arrays(read_cor(tmp_path / "a.nc"), read_cor(tmp_path / "b.nc"), rel=1e-12)
    sep = write_swflx(tmp_path / "sep.nc", START + np.array([0.0, 21600.0, 43200.0]))
    flux_cli.main(cli(tmp_path / "c.nc", p, *SEL6, "--swflx-from", sep, "--check"))
    same_arrays(read_cor(tmp_path / "a.nc"), read_cor(tmp_path / "c.nc"), rel=1e-12)


def test_the_namelist_driver_switches_are_read_logged_and_stored(
    tmp_path, fields13, capsys
):
    p = write_phys(tmp_path / "p.nc", fields13, range(5))
    nl = tmp_path / "nl.nml"
    out = tmp_path / "x.nc"
    base = (
        "&TIME_STEPPING\ndt = 900\n/\n&OFFLINE_SETTINGS\noffline_ubar_from_u = .true.\n"
    )
    for body, bulk, read, src_bulk, src_read in (
        (
            base + "offline_bulk_frc = .true.\noffline_read_swflx = .true.\n/\n",
            "true",
            "true",
            "namelist",
            "namelist",
        ),
        (
            base + "offline_bulk_frc = .false.\n/\n",
            "false",
            "false",
            "namelist",
            "driver default .false., key absent",
        ),
        (
            base + "/\n",
            "true",
            "false",
            "driver default .true., key absent",
            "driver default .false., key absent",
        ),
    ):
        nl.write_text(body)
        stats = flux_cli.main(cli(out, p, "--namelist", nl, dt=None, flux_from=None))
        text = capsys.readouterr().out
        with nc.Dataset(out) as o:
            assert (o.namelist_offline_bulk_frc, o.namelist_offline_read_swflx) == (
                bulk,
                read,
            )
        assert re.search(
            rf"namelist offline_bulk_frc\s+\.{bulk}\.  \[{re.escape(src_bulk)}\]", text
        )
        assert re.search(
            rf"namelist offline_read_swflx\s+\.{read}\.  \[{re.escape(src_read)}\]",
            text,
        )
        assert stats["settings"]["namelist offline_read_swflx"] == {
            "value": f".{read}.",
            "source": src_read,
        }
    nl.write_text(base + "offline_read_swflx = 1\n/\n")
    with pytest.raises(
        ValueError, match=r"OFFLINE_SETTINGS offline_read_swflx = 1 is not a logical"
    ):
        flux_cli.main(cli(out, p, "--namelist", nl, dt=None, flux_from=None))
    flux_cli.main(cli(out, p))  # no namelist: no attributes
    with nc.Dataset(out) as o:
        assert not [a for a in o.ncattrs() if a.startswith("namelist_")]


def test_swflx_source_is_exactly_none_or_saved_and_the_name(tmp_path, fields13):
    """The driver stops on any other value (None, saved, a leading blank)"""
    sw = np.array([synth_sw(START + 3600.0 * k) for k in range(5)])
    p = write_phys(tmp_path / "p.nc", fields13, range(5), swflx=sw)
    nl = tmp_path / "nl.nml"
    nl.write_text(
        "&TIME_STEPPING\ndt = 900\n/\n&OFFLINE_SETTINGS\noffline_bulk_frc = .false.\n/\n"
    )
    for extra, want in (
        (("--swflx", "swflx"), "saved:swflx"),
        (("--swflx", "none"), "none"),
    ):
        out = tmp_path / f"{want[:4]}.nc"
        stats = flux_cli.main(cli(out, p, *extra))
        flux_cli.main(cli(out, p, *extra, "--namelist", nl, dt=None, flux_from=None))
        with nc.Dataset(out) as o:
            assert o.getncattr("swflx_source") == want and stats["swflx_source"] == want


SW_SAVED = ("--swflx", "swflx")
SW_NONE = ("--swflx", "none")


def switch_warnings(tmp_path, fields13, capsys, swflx_args, switches):
    """The WARNING lines about the driver switches for a namelist holding `switches` (lines of &OFFLINE_SETTINGS)"""
    p = write_phys(
        tmp_path / "p.nc",
        fields13,
        range(5),
        swflx=np.array([synth_sw(START + 3600.0 * k) for k in range(5)]),
    )
    nl = tmp_path / "nl.nml"
    nl.write_text(
        "&TIME_STEPPING\ndt = 900\n/\n&OFFLINE_SETTINGS\noffline_ubar_from_u = .true.\n"
        + switches
        + "/\n"
    )
    capsys.readouterr()
    flux_cli.main(
        cli(
            tmp_path / "x.nc", p, "--namelist", nl, *swflx_args, dt=None, flux_from=None
        )
    )
    return [
        ln
        for ln in capsys.readouterr().out.splitlines()
        if "WARNING: namelist" in ln and "river_source" not in ln
    ]


A = "the correction subtracts a saved swflx (saved:swflx) but offline_read_swflx = .false."
B = (
    "offline_read_swflx = .true. but the correction subtracts no swflx (swflx_source 'none'): the driver stops at start-up, "
    "because swflx_source 'none' requires offline_read_swflx = .false."
)
C = "together with offline_flux_cor: the driver stops at start-up; set offline_bulk_frc = .false."
C2 = "offline_read_swflx = .true. together with offline_bulk_frc = .true."


def test_a_saved_swflx_without_offline_read_swflx_warns(tmp_path, fields13, capsys):
    (line,) = switch_warnings(
        tmp_path,
        fields13,
        capsys,
        SW_SAVED,
        "offline_bulk_frc = .false.\noffline_read_swflx = .false.\n",
    )
    assert (
        A in line
        and "the driver then does not add the saved P - E" in line
        and "set offline_read_swflx = .true." in line
    )
    assert "The swflx contract" in line and "key absent" not in line
    (line,) = switch_warnings(
        tmp_path, fields13, capsys, SW_SAVED, "offline_bulk_frc = .false.\n"
    )  # key absent
    assert A + " (key absent: the driver default)" in line
    assert (
        switch_warnings(
            tmp_path,
            fields13,
            capsys,
            SW_SAVED,
            "offline_bulk_frc = .false.\noffline_read_swflx = .true.\n",
        )
        == []
    )
    assert (
        switch_warnings(
            tmp_path, fields13, capsys, SW_NONE, "offline_bulk_frc = .false.\n"
        )
        == []
    )  # nothing subtracted


def test_offline_read_swflx_with_no_swflx_subtracted_warns(tmp_path, fields13, capsys):
    (line,) = switch_warnings(
        tmp_path,
        fields13,
        capsys,
        SW_NONE,
        "offline_bulk_frc = .false.\noffline_read_swflx = .true.\n",
    )
    assert B in line and "--swflx / --swflx-from" in line
    assert not any(
        B in ln
        for ln in switch_warnings(
            tmp_path,
            fields13,
            capsys,
            SW_SAVED,
            "offline_bulk_frc = .false.\noffline_read_swflx = .true.\n",
        )
    )


def test_the_driver_reads_a_variable_named_swflx(tmp_path, fields13, capsys):
    """--swflx pe_rate with offline_read_swflx = .true.: the driver reads 'swflx', not 'pe_rate'"""
    sw = np.array([synth_sw(START + 3600.0 * k) for k in range(5)])
    p = write_phys(tmp_path / "p.nc", fields13, range(5), swflx=sw, swname="pe_rate")
    nl = tmp_path / "nl.nml"
    out = tmp_path / "x.nc"
    base = "&TIME_STEPPING\ndt = 900\n/\n&OFFLINE_SETTINGS\noffline_ubar_from_u = .true.\noffline_bulk_frc = .false.\n"

    def lines(read):
        nl.write_text(base + f"offline_read_swflx = .{read}.\n/\n")
        capsys.readouterr()
        flux_cli.main(
            cli(out, p, "--namelist", nl, "--swflx", "pe_rate", dt=None, flux_from=None)
        )
        return [
            ln
            for ln in capsys.readouterr().out.splitlines()
            if "WARNING: namelist" in ln
        ]

    (line,) = lines("true")
    assert (
        "offline_read_swflx = .true. and the correction used the variable 'pe_rate': the driver reads a variable named "
        "'swflx', so the files the offline run reads must hold it under that name (rename or copy 'pe_rate' to swflx"
    ) in line
    with nc.Dataset(out) as o:
        assert o.swflx_source == "saved:pe_rate"
    assert not any(
        "driver reads a variable named" in ln for ln in lines("false")
    )  # read_swflx off: only warning (a)
    q = write_phys(
        tmp_path / "q.nc", fields13, range(5), swflx=sw
    )  # the variable is called swflx
    nl.write_text(base + "offline_read_swflx = .true.\n/\n")
    capsys.readouterr()
    flux_cli.main(
        cli(out, q, "--namelist", nl, "--swflx", "swflx", dt=None, flux_from=None)
    )
    assert "WARNING: namelist" not in capsys.readouterr().out


def test_offline_bulk_frc_true_or_absent_warns_that_the_driver_stops(
    tmp_path, fields13, capsys
):
    (line,) = switch_warnings(
        tmp_path, fields13, capsys, SW_NONE, "offline_bulk_frc = .true.\n"
    )
    assert "offline_bulk_frc = .true. " + C in line and "key absent" not in line
    (line,) = switch_warnings(
        tmp_path, fields13, capsys, SW_NONE, ""
    )  # absent: the default .true.
    assert "offline_bulk_frc = .true. (key absent: the driver default) " + C in line
    assert (
        switch_warnings(
            tmp_path, fields13, capsys, SW_NONE, "offline_bulk_frc = .false.\n"
        )
        == []
    )
    both = switch_warnings(
        tmp_path,
        fields13,
        capsys,
        SW_SAVED,
        "offline_bulk_frc = .true.\noffline_read_swflx = .true.\n",
    )
    assert (
        len(both) == 2
        and any(C in ln for ln in both)
        and any(C2 in ln and "both would set P - E" in ln for ln in both)
    )
    both = switch_warnings(
        tmp_path, fields13, capsys, SW_SAVED, "offline_read_swflx = .true.\n"
    )  # bulk key absent
    assert any(
        C2 + " (key absent: the driver default): the driver stops" in ln for ln in both
    )
    assert not any(
        C2 in ln
        for ln in switch_warnings(
            tmp_path, fields13, capsys, SW_NONE, "offline_bulk_frc = .true.\n"
        )
    )


def test_nothing_in_the_tool_says_the_driver_recomputes_p_minus_e_or_sets_swflx_zero():
    here = Path(flux_cli.__file__).parent
    for f in [here / "__main__.py", here / "config.py", here / "series.py"]:
        text = " ".join(f.read_text().split())
        for old in (
            "recomputes P - E",
            "sets swflx = 0",
            "then sets swflx",
            "until S1 lifts",
            "S1 put in as an interim",
        ):
            assert old not in text, (f.name, old)
    assert "at b68a830b" in " ".join(flux_cli.build_parser().format_help().split())


def test_periodic_domains_are_refused(tmp_path, fields13):
    p = write_phys(tmp_path / "p.nc", fields13, range(5))
    nl = tmp_path / "nl.nml"
    for key in ("ew_periodic", "ns_periodic"):
        nl.write_text(
            f"&TIME_STEPPING\ndt = 900\n/\n&BOUNDARY_SETTINGS\n{key} = .true.\n/\n"
        )
        with pytest.raises(
            ValueError, match=rf"{key} = \.true\.: periodic domains are not supported"
        ):
            flux_cli.main(
                cli(tmp_path / "x.nc", p, "--namelist", nl, dt=None, flux_from=None)
            )
    nl.write_text(
        "&TIME_STEPPING\ndt = 900\n/\n&BOUNDARY_SETTINGS\new_periodic = .false.\nns_periodic = .false.\n/\n"
    )
    flux_cli.main(cli(tmp_path / "x.nc", p, "--namelist", nl, dt=None, flux_from=None))


def test_swflx_record_times_within_the_tolerance_are_snapped_and_reported(
    tmp_path, phys13, capsys
):
    t = START + np.array([-1800.0, 0.0, 1800.0 + 4e-4, 3600.0, 43200.0 - 3e-4, 45000.0])
    sw = write_swflx(tmp_path / "sw.nc", t)
    stats = flux_cli.main(
        cli(tmp_path / "cor.nc", phys13, *SEL6, "--swflx-from", sw, "--check")
    )
    assert (
        stats["time_snap_max_s"]["swflx"] == pytest.approx(4e-4, abs=1e-8)
        and stats["check"]["dz_all"] <= 1e-10
    )
    assert "swflx 4.00e-04" in capsys.readouterr().out
    setup = config.resolve(
        flux_cli.build_parser().parse_args(
            cli(tmp_path / "x.nc", phys13, *SEL6, "--swflx-from", sw)
        )
    )
    try:
        assert list(setup.swflx.times) == [
            START - 1800.0,
            START,
            START + 1800.0,
            START + 3600.0,
            END,
            START + 45000.0,
        ]
    finally:
        setup.close()


def test_intervals_are_logged_by_cause(tmp_path, phys13, capsys):
    """6 h physics with 15-minute swflx: 48 intervals, 2 of them from the physics. A river record at 3 h and swflx records at
    1 h, 3 h and 5 h: the 3 h cut is the river's, so the swflx adds 2
    """
    sw = write_swflx(tmp_path / "sw.nc", START + 900.0 * np.arange(49))
    stats = flux_cli.main(cli(tmp_path / "a.nc", phys13, *SEL6, "--swflx-from", sw))
    text = capsys.readouterr().out
    assert len(stats["intervals"]) == 48 and stats["intervals_by_cause"] == {
        "physics": 2,
        "river": 0,
        "swflx": 46,
    }
    assert (
        "48 correction intervals of 1..1 steps: 2 from the physics records used, +0 from river records, +46 from swflx records"
        in text
    )
    t = START + 3600.0 * np.array([0, 1, 3, 5, 12])
    sw2 = write_swflx(tmp_path / "sw2.nc", t)
    river = write_river(
        tmp_path / "riv.nc",
        (START + np.array([0.0, 3 * 3600.0, 12 * 3600.0])) / DAY,
        np.ones((3, NRIVER)) * 5.0,
    )
    stats = flux_cli.main(
        cli(tmp_path / "b.nc", phys13, *SEL6, "--swflx-from", sw2, river=river)
    )
    assert (
        stats["intervals_by_cause"] == {"physics": 2, "river": 1, "swflx": 2}
        and len(stats["intervals"]) == 5
    )
    assert (
        json.loads((tmp_path / "b.json").read_text())["intervals_by_cause"]
        == stats["intervals_by_cause"]
    )
    assert (
        "5 correction intervals of 4..24 steps: 2 from the physics records used, +1 from river records, +2 from swflx"
        in capsys.readouterr().out
    )


def test_the_size_warning_advises_what_can_work(
    tmp_path, phys13, fields13, capsys, monkeypatch
):
    monkeypatch.setattr(config, "SIZE_WARN", 1.0)
    fine = write_swflx(tmp_path / "fine.nc", START + 900.0 * np.arange(49))
    flux_cli.main(cli(tmp_path / "a.nc", phys13, *SEL6, "--swflx-from", fine))
    text = capsys.readouterr().out
    warn = next(
        ln for ln in text.splitlines() if "WARNING: the correction file will be" in ln
    )
    assert (
        "swflx records make 46 of its intervals: thin the swflx series (--swflx-from a coarser file, or save swflx less often)"
        in warn
    )
    assert (
        "--cadence only thins the physics" in warn and "coarser --cadence" not in warn
    )
    flux_cli.main(cli(tmp_path / "b.nc", phys13, *SEL))  # hourly physics, no swflx
    warn = next(
        ln
        for ln in capsys.readouterr().out.splitlines()
        if "WARNING: the correction file will be" in ln
    )
    assert "use a coarser --cadence or a shorter run" in warn and "swflx" not in warn
    river = write_river(
        tmp_path / "riv.nc",
        (START + 900.0 * np.arange(0, 49)) / DAY,
        np.ones((49, NRIVER)) * 5.0,
    )
    p6 = write_phys(tmp_path / "p6.nc", fields13, range(0, 13, 6))
    flux_cli.main(cli(tmp_path / "c.nc", p6, *SEL, river=river))
    warn = next(
        ln
        for ln in capsys.readouterr().out.splitlines()
        if "WARNING: the correction file will be" in ln
    )
    assert (
        "river records make 46 of its intervals" in warn
        and "a river file with fewer records" in warn
    )


def test_cadence_that_skips_physics_records_holding_swflx_is_warned(
    tmp_path, fields13, capsys
):
    sw = np.array([synth_sw(START + 3600.0 * k) for k in range(13)])
    p = write_phys(tmp_path / "p.nc", fields13, range(13), swflx=sw)
    key = "physics records that hold swflx: the P - E subtracted is linear between the 3 records used"
    flux_cli.main(cli(tmp_path / "a.nc", p, *SEL6, "--swflx", "swflx"))
    text = capsys.readouterr().out
    assert (
        "WARNING: --cadence 21600 s skips 10 " + key in text
        and "4.1 mm in 12 h" in text
    )
    flux_cli.main(
        cli(tmp_path / "b.nc", p, *SEL, "--swflx", "swflx")
    )  # native cadence: nothing skipped
    flux_cli.main(
        cli(tmp_path / "c.nc", p, *SEL6, "--swflx", "none")
    )  # no swflx subtracted
    plain = write_phys(tmp_path / "plain.nc", fields13, range(13))
    sep = write_swflx(tmp_path / "sep.nc", START + 3600.0 * np.arange(13))
    flux_cli.main(
        cli(tmp_path / "d.nc", plain, *SEL6, "--swflx-from", sep)
    )  # the series is the file's own
    assert "WARNING: --cadence" not in capsys.readouterr().out


def test_the_swflx_snap_is_reported_for_all_records_and_the_plan_is_not_changed(
    tmp_path, phys13, capsys
):
    """A record 4e-4 s off the step grid but outside the run is moved too: it is reported, and the (frozen) plan's own
    dict of snaps is left as make_plan made it
    """
    t = START + np.array([-1800.0 + 4e-4, 0.0, 3600.0, 21600.0, 43200.0, 45000.0])
    sw = write_swflx(tmp_path / "sw.nc", t)
    stats = flux_cli.main(cli(tmp_path / "cor.nc", phys13, *SEL6, "--swflx-from", sw))
    assert stats["time_snap_max_s"] == pytest.approx(
        {"physics": 0.0, "river": 0.0, "swflx": 4e-4}, abs=1e-8
    )
    assert "swflx 4.00e-04" in capsys.readouterr().out
    setup = config.resolve(
        flux_cli.build_parser().parse_args(
            cli(tmp_path / "x.nc", phys13, *SEL6, "--swflx-from", sw)
        )
    )
    try:
        assert setup.plan.snaps.get("swflx", 0.0) == 0.0 and setup.summary[
            "time_snap_max_s"
        ]["swflx"] == pytest.approx(4e-4, abs=1e-8)
        assert setup.swflx.times[0] == START - 1800.0
    finally:
        setup.close()
