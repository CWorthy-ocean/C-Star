"""Open sides, namelist, flux-from, and the errors a bad input must raise (each naming what is wrong)."""

import netCDF4 as nc
import numpy as np
import pytest

from cstar.applications.flux_correction.tool import __main__ as flux_cli
from cstar.applications.flux_correction.tool import config
from cstar.applications.flux_correction.tool.grid import Grid
from cstar.tests.unit_tests.applications.flux_correction.tool.synthetic import (
    GRID,
    NRIVER,
    START,
    cli,
    read_cor,
    same_arrays,
    validate_cor_file,
    write_phys,
    write_river,
)

NL_EN = "&TIME_STEPPING\ndt = 900\n/\n&BOUNDARY_SETTINGS\nobc_west = .false.\nobc_south = .false.\n/\n"
NL_PLAIN = "&TIME_STEPPING\ndt = 900.0d0\n/\n"


@pytest.fixture()
def phys5(tmp_path, fields13):
    return write_phys(tmp_path / "p.nc", fields13, range(5))


def resolved(*args, **kw):
    setup = config.resolve(flux_cli.build_parser().parse_args(cli(*args, **kw)))
    setup.reader.close()
    return setup


def test_open_sides_precedence(tmp_path, phys5):
    nl = tmp_path / "nl.nml"
    nl.write_text(NL_EN)
    out = tmp_path / "x.nc"
    assert resolved(out, phys5).open_sides == frozenset("ESN")  # auto-detected
    kw = dict(flux_from=None)  # the namelist says ubar (key absent)
    assert resolved(out, phys5, "--namelist", nl, **kw).open_sides == frozenset(
        "EN"
    )  # namelist beats auto
    assert resolved(
        out, phys5, "--namelist", nl, "--open", "NE", **kw
    ).open_sides == frozenset("EN")  # agrees: fine
    nl.write_text(NL_PLAIN)
    assert resolved(out, phys5, "--namelist", nl, **kw).open_sides == frozenset(
        "WESN"
    )  # absent group: all open
    s = resolved(out, phys5, "--open", "wn")
    assert s.open_sides == frozenset("WN") and s.meta["open_sides"] == "WN"


def test_a_closed_side_with_flux_raises(tmp_path, phys5):
    with pytest.raises(
        ValueError,
        match=r"side E is closed but the saved flow carries up to \d\.\d+e\+\d+ m3/s",
    ):
        flux_cli.main(cli(tmp_path / "x.nc", phys5, "--open", "none"))
    with pytest.raises(ValueError, match="side N is closed"):
        flux_cli.main(cli(tmp_path / "x.nc", phys5, "--open", "ES"))
    with pytest.raises(ValueError, match="side S is closed"):
        flux_cli.main(cli(tmp_path / "x.nc", phys5, "--open", "WEN"))
    out = tmp_path / "ok.nc"  # W holds no wet cells: open or closed is the same file
    flux_cli.main(cli(out, phys5, "--open", "ESN"))
    flux_cli.main(cli(tmp_path / "ok2.nc", phys5, "--open", "WESN"))
    same_arrays(read_cor(out), read_cor(tmp_path / "ok2.nc"), rel=1e-12)


def test_dt_and_flux_from_from_the_namelist(tmp_path, phys5):
    nl = tmp_path / "nl.nml"
    out = tmp_path / "x.nc"
    nl.write_text(NL_PLAIN)
    s = resolved(out, phys5, "--namelist", nl, dt=None, flux_from=None)
    assert (
        s.dt == 900.0 and s.meta["flux_from"] == "ubar"
    )  # offline_ubar_from_u absent = the driver default
    assert s.summary["settings"]["dt"]["source"] == f"namelist {nl}"
    assert "driver default" in s.summary["settings"]["flux-from"]["source"]
    assert (
        resolved(out, phys5, "--namelist", nl, dt=900, flux_from="ubar").dt == 900.0
    )  # agreeing sources are fine
    with pytest.raises(
        ValueError, match=r"--dt 450 disagrees with dt = 900 of the namelist .*nl\.nml"
    ):
        resolved(out, phys5, "--namelist", nl, dt=450, flux_from=None)
    with pytest.raises(ValueError, match="--dt is required"):
        resolved(out, phys5, dt=None)
    with pytest.raises(ValueError, match="--dt must be positive, got 0"):
        resolved(out, phys5, dt=0)
    with pytest.raises(ValueError, match="--dt must be positive, got -5"):
        resolved(out, phys5, dt=-5)
    with pytest.raises(
        ValueError, match=r"--flux-from u\|ubar is required unless --namelist"
    ):
        resolved(out, phys5, flux_from=None)
    # offline_ubar_from_u: .true. = u, .false. = ubar, absent = ubar; a disagreeing --flux-from is an error naming both
    nl.write_text(NL_PLAIN + "&OFFLINE_SETTINGS\noffline_ubar_from_u = .true.\n/\n")
    assert (
        resolved(out, phys5, "--namelist", nl, flux_from=None).meta["flux_from"] == "u"
    )
    with pytest.raises(
        ValueError,
        match=r"--flux-from ubar disagrees with the namelist .*nl\.nml \(offline_ubar_from_u = \.true\.",
    ):
        resolved(out, phys5, "--namelist", nl, flux_from="ubar")
    nl.write_text(NL_PLAIN + "&OFFLINE_SETTINGS\noffline_ubar_from_u = .false.\n/\n")
    assert (
        resolved(out, phys5, "--namelist", nl, flux_from=None).meta["flux_from"]
        == "ubar"
    )
    with pytest.raises(ValueError, match=r"--flux-from u disagrees with the namelist"):
        resolved(out, phys5, "--namelist", nl, flux_from="u")
    nl.write_text(NL_PLAIN)
    with pytest.raises(
        ValueError,
        match=r"--flux-from u disagrees with the namelist .*offline_ubar_from_u is absent",
    ):
        resolved(out, phys5, "--namelist", nl, flux_from="u")


def test_the_provenance_of_every_setting_is_logged_and_stored(tmp_path, phys5, capsys):
    out = tmp_path / "x.nc"
    resolved(out, phys5, "--cadence", "1h", "--time-tol", 0.01, "--start", START)
    text = capsys.readouterr().out
    assert "settings that change the result" in text
    for want in (
        "dt  ",
        "900 s  [command line]",
        "flux-from",
        "u  [command line]",
        "open sides",
        "ESN  [auto-detected",
        "swflx",
        "none  [no swflx in the physics files",
        "cadence",
        "3600 s  [command line]",
        "start",
        "[given]",
        "end",
        "[default: last used physics record]",
        "river",
        "time-tol",
        "0.01 s  [command line]",
    ):
        assert want in text, want
    st = resolved(out, phys5).summary["settings"]
    assert set(st) == {
        "dt",
        "flux-from",
        "open sides",
        "swflx",
        "cadence",
        "start",
        "end",
        "river",
        "time-tol",
    }
    assert (
        st["cadence"] == dict(value="native", source="default")
        and st["time-tol"]["source"] == "default"
    )
    assert st["start"]["source"] == "default: first physics record"


def test_time_units_and_iso_times(tmp_path, fields13):
    sec = write_phys(
        tmp_path / "sec.nc", fields13, range(5), units="seconds", seconds_round=True
    )
    day = write_phys(tmp_path / "day.nc", fields13, range(5))
    no_units = write_phys(
        tmp_path / "nounits.nc", fields13, range(5), units="hours", time_attr=False
    )
    odd_units = write_phys(
        tmp_path / "odd.nc", fields13, range(5), units="hours", units_text="fortnights"
    )
    for bad, text in ((no_units, "None"), (odd_units, "'fortnights'")):
        with pytest.raises(
            ValueError,
            match=rf"{bad.name}:ocean_time: time units {text} do not start with second, hour or day",
        ):
            flux_cli.main(cli(tmp_path / "x.nc", bad))
    flux_cli.main(cli(tmp_path / "hours_cor.nc", no_units, "--time-units", "hour"))
    flux_cli.main(
        cli(
            tmp_path / "sec_cor.nc",
            sec,
            "--start",
            "2012-01-01",
            "--end",
            "2012-01-01T04:00:00",
        )
    )
    flux_cli.main(cli(tmp_path / "day_cor.nc", day))
    ref = read_cor(tmp_path / "day_cor.nc")
    same_arrays(ref, read_cor(tmp_path / "hours_cor.nc"), rel=1e-12)
    same_arrays(ref, read_cor(tmp_path / "sec_cor.nc"), rel=1e-12)
    assert read_cor(tmp_path / "sec_cor.nc")["cor_time"][0] == START


def test_times_are_snapped_within_the_tolerance(tmp_path, fields13, capsys):
    jitter = np.array([0.0, 0.38, -0.39, 0.3, 0.2])  # seconds off the hourly records
    p = write_phys(tmp_path / "jit.nc", fields13, range(5), t_offset_s=jitter)
    out = tmp_path / "jit_cor.nc"
    sel = ["--start", START, "--end", START + 14400]
    stats = flux_cli.main(cli(out, p, *sel, "--time-tol", 0.5, "--check"))
    assert stats["check"]["dz_all"] <= 1e-10
    assert (
        validate_cor_file(out, 900.0, 16, START) == 5
    )  # exact multiples of dt despite the jitter
    text = capsys.readouterr().out
    assert (
        "time snaps onto the step grid (largest, s): physics 3.9" in text
        and "WARNING: a record time was moved by up to 3.9" in text
    )
    assert stats["time_snap_max_s"]["physics"] == pytest.approx(0.39, abs=1e-4)
    with pytest.raises(
        ValueError,
        match=r"physics record 1 of .*jit\.nc at t = .* is not on the step grid",
    ):
        flux_cli.main(cli(out, p, *sel, "--time-tol", 0.35))


def test_a_record_half_a_second_off_the_grid_is_refused_by_default(
    tmp_path, fields13, capsys
):
    off = write_phys(
        tmp_path / "off.nc",
        fields13,
        range(5),
        t_offset_s=np.array([0.0, 0.0, 0.5, 0.0, 0.0]),
    )
    out = tmp_path / "off_cor.nc"
    sel = ["--start", START, "--end", START + 14400]
    with pytest.raises(
        ValueError,
        match=r"physics record 2 of .*off\.nc at t = .* is not on the step grid .*off by 0\.5.*--time-tol 0\.001 s",
    ):
        flux_cli.main(cli(out, off, *sel))
    assert not out.exists()
    flux_cli.main(cli(out, off, *sel, "--time-tol", 1))
    assert (
        "WARNING: a record time was moved by up to 5.00e-01 s"
        in capsys.readouterr().out
    )
    on = write_phys(
        tmp_path / "on.nc",
        fields13,
        range(5),
        t_offset_s=np.array([0.0, 0.0, 2e-6, 0.0, 0.0]),
    )  # rounding noise
    flux_cli.main(cli(tmp_path / "on_cor.nc", on, *sel))
    assert "WARNING: a record time" not in capsys.readouterr().out


def test_breakpoints_off_the_step_grid_are_named(tmp_path, phys5):
    with pytest.raises(
        ValueError,
        match=r"physics record 1 of .*p\.nc at t = 3786948\d\d\.\d* s is not on the step grid",
    ):
        flux_cli.main(cli(tmp_path / "x.nc", phys5, "--end", START + 14000, dt=700))
    with pytest.raises(ValueError, match="whole number of dt"):
        flux_cli.main(cli(tmp_path / "x.nc", phys5, "--end", START + 14001))
    r = write_river(tmp_path / "r.nc", [4382.5, 4383.07, 4384.5], np.ones((3, NRIVER)))
    with pytest.raises(
        ValueError, match=r"river record 1 of .*r\.nc at t = .* is not on the step grid"
    ):
        flux_cli.main(cli(tmp_path / "x.nc", phys5, river=r))


def test_non_finite_values(tmp_path, fields13):
    g = Grid.from_file(GRID)
    jw, iw = np.argwhere(g.wet_u)[300]
    jd, id_ = np.argwhere(~g.wet_u)[0]
    jz, iz = np.argwhere(g.m > 0)[500]
    ref = write_phys(tmp_path / "ref.nc", fields13, range(5))
    flux_cli.main(cli(tmp_path / "ref_cor.nc", ref))
    for name, var, idx, wet in (
        ("u_wet", "u", (2, 3, jw, iw), True),
        ("zeta_wet", "zeta", (2, jz, iz), True),
        ("u_dry", "u", (2, 3, jd, id_), False),
    ):
        p = write_phys(tmp_path / f"{name}.nc", fields13, range(5))
        with nc.Dataset(p, "a") as o:
            o[var][idx] = np.nan
        out = tmp_path / f"{name}_cor.nc"
        if wet:
            with pytest.raises(
                ValueError,
                match=rf"{name}\.nc: {var} record 2 .* holds 1 non-finite values at wet points",
            ):
                flux_cli.main(cli(out, p))
        else:
            flux_cli.main(cli(out, p))  # NaN at a dry point is a 0
            same_arrays(read_cor(out), read_cor(tmp_path / "ref_cor.nc"), rel=1e-12)


def test_missing_variables(tmp_path, fields13):
    no_bar = write_phys(
        tmp_path / "nobar.nc", fields13, range(4), drop=("ubar", "vbar")
    )
    no_u = write_phys(tmp_path / "nou.nc", fields13, range(4), drop=("u",))
    flux_cli.main(cli(tmp_path / "ok.nc", no_bar))  # u mode does not need ubar
    with pytest.raises(ValueError, match=r"nobar\.nc: no variable 'ubar'"):
        flux_cli.main(cli(tmp_path / "x.nc", no_bar, "--flux-from", "ubar"))
    flux_cli.main(cli(tmp_path / "ok2.nc", no_u, "--flux-from", "ubar"))
    with pytest.raises(ValueError, match=r"nou\.nc: no variable 'u'"):
        flux_cli.main(cli(tmp_path / "x.nc", no_u))
    with pytest.raises(ValueError, match=r"nobar\.nc: no variable 'nope'"):
        flux_cli.main(cli(tmp_path / "x.nc", no_bar, "--swflx", "nope"))
    with pytest.raises(ValueError, match="no time variable 'time'"):
        flux_cli.main(cli(tmp_path / "x.nc", no_bar, "--time-name", "time"))
    with pytest.raises(FileNotFoundError, match="matches no file"):
        flux_cli.main(cli(tmp_path / "x.nc", tmp_path / "nothing*.nc"))


def test_ubar_mode_rejects_a_misshaped_variable(tmp_path, fields13):
    p = write_phys(tmp_path / "p.nc", fields13, range(3))
    with nc.Dataset(p, "a") as o:
        o.renameVariable("ubar", "ubar_old")
        o.createVariable("ubar", "f8", ("time", "eta_rho", "xi_rho"))[:] = (
            0.0  # xi_rho, not xi_u
        )
    with pytest.raises(ValueError, match=r"p\.nc: ubar has dimensions"):
        flux_cli.main(cli(tmp_path / "x.nc", p, "--flux-from", "ubar"))


def test_out_is_never_an_input(tmp_path, phys5):
    for out in (phys5, tmp_path / "sub" / ".." / "p.nc"):
        before = phys5.read_bytes()
        with pytest.raises(ValueError, match="is one of the input files"):
            flux_cli.main(cli(out, phys5))
        assert phys5.read_bytes() == before


def test_open_sides_that_contradict_the_namelist_are_an_error(tmp_path, phys5):
    nl = tmp_path / "nl.nml"
    nl.write_text(NL_EN)  # obc_west and obc_south closed: E and N open
    out = tmp_path / "x.nc"
    kw = {"flux_from": None}
    for letters in ("WESN", "none", "W", "ESN"):
        with pytest.raises(
            ValueError,
            match=rf"--open {letters} \(.*\) disagrees with the namelist .*nl\.nml, whose obc_west/east/"
            r"south/north open EN: .*drop --open",
        ):
            flux_cli.main(cli(out, phys5, "--namelist", nl, "--open", letters, **kw))
    assert not out.exists()  # refused before any work
    with pytest.raises(
        ValueError,
        match=r"--open auto: the saved flow crosses side\(s\) S .*that the namelist .*nl\.nml closes",
    ):
        flux_cli.main(cli(out, phys5, "--namelist", nl, "--open", "auto", **kw))
    s = resolved(
        out, phys5, "--namelist", nl, "--open", "NE", **kw
    )  # the same sides: fine, and said so
    assert (
        s.open_sides == frozenset("EN")
        and s.summary["settings"]["open sides"]["source"]
        == "command line (--open) (agrees with the namelist)"
    )
    nl.write_text(
        "&TIME_STEPPING\ndt = 900\n/\n&BOUNDARY_SETTINGS\nobc_west = .false.\n/\n"
    )
    assert resolved(
        out, phys5, "--namelist", nl, "--open", "ESN", **kw
    ).open_sides == frozenset("ESN")  # E, S, N default open
    with pytest.raises(ValueError, match="disagrees with the namelist"):
        flux_cli.main(cli(out, phys5, "--namelist", nl, "--open", "WESN", **kw))


def test_absent_obc_keys_are_logged_as_the_default_not_as_the_namelist(tmp_path, phys5):
    nl = tmp_path / "nl.nml"
    out = tmp_path / "x.nc"
    kw = {"flux_from": None}

    def source(text):
        nl.write_text(text)
        return resolved(out, phys5, "--namelist", nl, **kw).summary["settings"][
            "open sides"
        ]["source"]

    all_four = "&BOUNDARY_SETTINGS\nobc_west = .true.\nobc_east = .true.\nobc_south = .true.\nobc_north = .true.\n/\n"
    assert source("&TIME_STEPPING\ndt = 900\n/\n" + all_four) == f"namelist {nl}"
    assert (
        source("&TIME_STEPPING\ndt = 900\n/\n")
        == f"default (.true.): the namelist {nl} sets none of obc_west/east/south/north"
    )
    assert (
        source(NL_EN) == f"namelist {nl}; obc_east, obc_north absent: default (.true.)"
    )


def test_a_namelist_with_river_source_but_no_river_file_warns(tmp_path, phys5, capsys):
    nl = tmp_path / "nl.nml"
    out = tmp_path / "x.nc"
    kw = {"flux_from": None, "river": None}  # --river not given at all
    warning = "river_source = .true. but no --river file was given: the river is being treated as none"
    nl.write_text(
        "&TIME_STEPPING\ndt = 900\n/\n&RIVER_FRC_SETTINGS\nriver_source = .true.\n/\n"
    )
    s = resolved(out, phys5, "--namelist", nl, **kw)
    assert f"WARNING: namelist {nl}: {warning}" in capsys.readouterr().out
    assert s.summary["settings"]["river"] == {
        "value": "none",
        "source": "no --river given: no river flux",
    }
    s = resolved(
        out, phys5, "--namelist", nl, flux_from=None, river="none"
    )  # --river none: said on purpose
    assert "river_source" not in capsys.readouterr().out
    assert s.summary["settings"]["river"] == {
        "value": "none",
        "source": "--river none: no river flux",
    }
    resolved(
        out, phys5, "--namelist", nl, flux_from=None
    )  # with the river file: no warning
    assert "river_source" not in capsys.readouterr().out
    nl.write_text(
        "&TIME_STEPPING\ndt = 900\n/\n&RIVER_FRC_SETTINGS\nriver_source = .false.\n/\n"
    )
    resolved(out, phys5, "--namelist", nl, **kw)
    nl.write_text("&TIME_STEPPING\ndt = 900\n/\n")
    resolved(out, phys5, "--namelist", nl, **kw)
    resolved(out, phys5, flux_from="u", river=None)  # no namelist at all
    assert "river_source" not in capsys.readouterr().out
