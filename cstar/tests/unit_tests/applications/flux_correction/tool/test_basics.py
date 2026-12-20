"""Pieces that need no data: namelist reader, time axis, cadence selection, the Poisson problem on a small grid."""

import numpy as np
import pytest

from cstar.applications.flux_correction.tool import namelist, sides
from cstar.applications.flux_correction.tool.grid import Grid, Vertical
from cstar.applications.flux_correction.tool.poisson import Poisson, face_weights
from cstar.applications.flux_correction.tool.rivers import Rivers
from cstar.applications.flux_correction.tool.timeaxis import (
    Record,
    make_plan,
    parse_cadence,
    parse_time,
    select_records,
    snap_times,
    step_index,
    step_time,
    unit_seconds,
)

NAMELIST = """
! a comment line
&TIME_STEPPING
ntimes = 20   ! trailing comment
dt = 90.0d0
ndtfast = 30, ninfo = 1
reference_date = 2000, 1, 1
/

&boundary_settings
OBC_west = .false.
obc_east  =.TRUE.
title = 'a ! not a comment / and a slash'
/
&OFFLINE_SETTINGS
offline_ubar_from_u = .true.
offline_zeta_mode = 'carry'
offline_relax_zeta = 1.5e-3
/
"""


def test_namelist_reader(tmp_path):
    p = tmp_path / "nl.nml"
    p.write_text(NAMELIST)
    nl = namelist.read_namelist(p)
    assert nl["time_stepping"]["dt"] == 90.0 and isinstance(
        nl["time_stepping"]["dt"], float
    )
    assert nl["time_stepping"]["ntimes"] == 20 and isinstance(
        nl["time_stepping"]["ntimes"], int
    )
    assert nl["time_stepping"]["ndtfast"] == 30 and nl["time_stepping"]["ninfo"] == 1
    assert nl["time_stepping"]["reference_date"] == [2000, 1, 1]
    assert (
        nl["boundary_settings"]["obc_west"] is False
        and nl["boundary_settings"]["obc_east"] is True
    )
    assert nl["boundary_settings"]["title"] == "a ! not a comment / and a slash"
    assert nl["offline_settings"]["offline_ubar_from_u"] is True
    assert nl["offline_settings"]["offline_zeta_mode"] == "carry"
    assert nl["offline_settings"]["offline_relax_zeta"] == pytest.approx(1.5e-3)
    assert namelist.get(nl, "BOUNDARY_SETTINGS", "OBC_NORTH", "dflt") == "dflt"
    assert namelist.get(nl, "no_such_group", "x") is None


def test_open_sides_from_namelist(tmp_path):
    p = tmp_path / "nl.nml"
    p.write_text(NAMELIST)
    assert sides.from_namelist(namelist.read_namelist(p)) == frozenset("ESN")
    assert sides.from_namelist({}) == frozenset(
        "WESN"
    )  # absent group: ROMS default .true.
    with pytest.raises(ValueError, match="not a logical"):
        sides.from_namelist({"boundary_settings": {"obc_west": 3}})


def test_open_letters():
    assert sides.parse_letters("wsn") == frozenset("WSN")
    assert sides.parse_letters("none") == frozenset()
    with pytest.raises(ValueError, match="--open"):
        sides.parse_letters("WX")
    with pytest.raises(ValueError):
        sides.parse_letters("")


def test_time_units():
    assert unit_seconds("seconds since 2000-01-01", "x") == 1.0
    assert unit_seconds("second", "x") == 1.0
    assert unit_seconds("Hours", "x") == 3600.0
    assert unit_seconds("days", "x") == 86400.0
    assert unit_seconds("day since 2000-01-01 00:00:00", "x") == 86400.0
    with pytest.raises(ValueError, match="--time-units"):
        unit_seconds(None, "file.nc:ocean_time")
    with pytest.raises(ValueError, match="fortnights"):
        unit_seconds("fortnights", "file.nc:ocean_time")


def test_parse_time_and_cadence():
    assert parse_time("525916800") == 525916800.0
    assert parse_time("2000-01-02") == 86400.0
    assert parse_time("2012-01-01T06:30:00") == 378691200.0 + 6.5 * 3600
    with pytest.raises(ValueError):
        parse_time("yesterday")
    assert parse_cadence("native") is None
    assert (
        parse_cadence("6h"),
        parse_cadence("1d"),
        parse_cadence("3600"),
        parse_cadence("90s"),
    ) == (21600.0, 86400.0, 3600.0, 90.0)
    for bad in ("0", "-3h", "6 weeks", ""):
        with pytest.raises(ValueError):
            parse_cadence(bad)


def recs_at(times):
    return [Record("f.nc", k, float(t)) for k, t in enumerate(times)]


def test_step_grid():
    assert step_index(1000.0 + 90 * 7 + 0.4, 1000.0, 90.0, 1.0) == 7
    assert step_index(1000.0 + 90 * 7 + 1.5, 1000.0, 90.0, 1.0) is None
    assert step_time(1000.0, 90.0, 7) == 1630.0


def test_select_records_native_and_cadence():
    recs = recs_at(
        np.arange(0, 100) * 3600.0 + 1e-7 * np.arange(100)
    )  # hourly with noise
    used = select_records(recs, 5 * 3600.0, 20 * 3600.0, None, 1.0)
    assert [r.k for r in used] == list(range(5, 21))
    used = select_records(
        recs, 5.5 * 3600.0, 19.5 * 3600.0, None, 1.0
    )  # last <= start .. first >= end
    assert [r.k for r in used] == list(range(5, 21))
    used = select_records(recs, 5 * 3600.0, 29 * 3600.0, 6 * 3600.0, 1.0)
    assert [r.k for r in used] == [5, 11, 17, 23, 29]
    used = select_records(
        recs, 5 * 3600.0, 28 * 3600.0, 6 * 3600.0, 1.0
    )  # the 29 h record is needed to cover 28 h
    assert [r.k for r in used] == [5, 11, 17, 23, 29]
    with pytest.raises(ValueError, match="needs a physics record"):
        select_records(
            recs, 0.0, 10 * 3600.0, 5400.0, 1.0
        )  # 1.5 h is not in hourly records
    with pytest.raises(ValueError, match="ends at"):
        select_records(recs, 0.0, 200 * 3600.0, None, 1.0)
    with pytest.raises(ValueError, match="starts at"):
        select_records(recs[3:], 0.0, 10 * 3600.0, None, 1.0)
    with pytest.raises(ValueError, match="after start"):
        select_records(recs, 10.0, 10.0, None, 1.0)


def test_snapping_reports_the_largest_move_per_kind():
    recs = recs_at([0.0, 3600.0004, 7199.9997])
    snapped, worst = snap_times(recs, 0.0, 900.0, 1e-3)
    assert [r.t for r in snapped] == [0.0, 3600.0, 7200.0] and worst == pytest.approx(
        4e-4, abs=1e-9
    )
    kept, worst = snap_times(recs_at([0.0, 3600.5]), 0.0, 900.0, 1e-3)
    assert [r.t for r in kept] == [
        0.0,
        3600.5,
    ] and worst == 0.0  # not within tol: left alone
    plan = make_plan(
        recs_at(np.arange(0, 4) * 3600.0),
        0.0,
        10800.0,
        900.0,
        1e-3,
        extra_breaks=[
            (5400.0004, "river record 2 of r.nc", "river"),
            (9000.0003, "swflx record 5 of s.nc", "swflx"),
        ],
    )
    assert (
        plan.snaps["river"] == pytest.approx(4e-4, abs=1e-9)
        and plan.snaps["physics"] == 0.0
    )
    assert (
        "swflx" not in plan.snaps
    )  # the one swflx snap number is SwflxSeries.snap's, not the plan's


def test_plan_breakpoints_and_errors():
    recs = recs_at(np.arange(0, 7) * 3600.0)
    plan = make_plan(
        recs,
        1800.0,
        15300.0,
        900.0,
        1.0,
        extra_breaks=[(9000.0, "river record 3 of r.nc", "river")],
    )
    assert [(s.n0, s.n1, s.a) for s in plan.subs] == [
        (0, 2, 0),
        (2, 6, 1),
        (6, 8, 2),
        (8, 10, 2),
        (10, 14, 3),
        (14, 15, 4),
    ]
    assert [plan.time(s.n0) for s in plan.subs] + [plan.end] == [
        1800.0,
        3600.0,
        7200.0,
        9000.0,
        10800.0,
        14400.0,
        15300.0,
    ]
    assert all(
        plan.used[s.a].t <= plan.time(s.n0) < plan.used[s.a + 1].t for s in plan.subs
    )
    assert plan.snaps == {"physics": 0.0, "river": 0.0}
    with pytest.raises(ValueError, match="river record 3 of r.nc"):
        make_plan(
            recs,
            1800.0,
            15300.0,
            900.0,
            1.0,
            extra_breaks=[(9100.0, "river record 3 of r.nc")],
        )
    with pytest.raises(ValueError, match="physics record 1 of f.nc"):
        make_plan(recs, 1800.0, 15800.0, 700.0, 1.0)
    with pytest.raises(ValueError, match="whole number of dt"):
        make_plan(recs, 1800.0, 15250.0, 900.0, 1.0)


# ---- Poisson on a small synthetic grid --------------------------------------------------------------------------
def small_grid():
    ny, nx = 14, 17
    h = 20.0 + 10 * np.random.default_rng(1).random((ny, nx))
    pm = 1.0 / (900.0 * (1.0 + 0.2 * np.random.default_rng(2).random((ny, nx))))
    pn = 1.0 / (1100.0 * (1.0 + 0.2 * np.random.default_rng(3).random((ny, nx))))
    mask = np.ones((ny, nx))
    mask[5:8, 6:9] = 0  # an island
    mask[:3, :4] = 0  # a corner of land
    return Grid(h, pm, pn, mask)


def test_poisson_divergence_and_closed_faces():
    g = small_grid()
    rng = np.random.default_rng(4)
    rivers = Rivers(
        {(2, 10): (1, 1.0)}, {(10, 3): (1, 1.0)}, [0.0, 1.0], [[1.0]], None
    )  # one u and one v river face
    open_sides = frozenset("ES")  # W and N closed
    wu, wv = face_weights(g, open_sides, rivers)
    S = Poisson(g, wu, wv)
    rhs = [rng.normal(size=g.h.shape) * 50.0 for _ in range(3)]
    tol = 1e-12 * np.ones(int(g.unk.sum()))
    C, res, _ = S.solve_flux(rhs, tol)
    for (cu, cv), r in zip(C, rhs):
        d = g.div(cu, cv)[g.unk]
        assert np.abs(d - r[g.unk]).max() <= 1e-9 * np.abs(r[g.unk]).max()
        assert np.all(cu[:, 0] == 0) and np.all(
            cv[-1, :] == 0
        )  # closed W and N faces carry nothing
        assert cu[2, 10] == 0 and cv[10, 3] == 0  # river faces carry nothing
        assert np.all(cu[~g.wet_u] == 0) and np.all(cv[~g.wet_v] == 0)  # nor does land
        assert (
            np.abs(cu[:, -1]).max() > 0 and np.abs(cv[0, :]).max() > 0
        )  # the open E and S faces do
    assert wu[:, 0].max() == 0 and wv[-1, :].max() == 0 and wu[2, 10] == 0
    # the same problem with every side open has flux through W and N, and the weights of the open sides are the grid's
    wu2, wv2 = face_weights(g, frozenset("WESN"), Rivers.empty())
    assert np.array_equal(wu2, g.wu) and np.array_equal(wv2, g.wv)


def test_poisson_needs_an_open_side():
    g = small_grid()
    wu, wv = face_weights(g, frozenset(), Rivers.empty())
    with pytest.raises(ValueError, match="singular"):
        Poisson(g, wu, wv)


def test_vertical_sigma_sums_to_one_and_block_independent():
    v = Vertical(250.0, 5.0, 2.0, 20)
    h = np.array([[5.0, 50.0], [500.0, 4000.0]])
    whole = v.sig(h, 0, 20)
    assert np.allclose(whole.sum(0), 1.0, atol=1e-14) and np.all(whole > 0)
    parts = np.concatenate([v.sig(h, k, min(k + 7, 20)) for k in range(0, 20, 7)])
    assert np.array_equal(parts, whole)
    with pytest.raises(ValueError, match="Cs_w differs"):
        v.check_cs_w(v.cs_w + 1e-3, "file.nc")
    v.check_cs_w(v.cs_w.astype(np.float32), "file.nc")  # float32 rounding is accepted
    with pytest.raises(ValueError, match="values"):
        v.check_cs_w(v.cs_w[:-1], "file.nc")
