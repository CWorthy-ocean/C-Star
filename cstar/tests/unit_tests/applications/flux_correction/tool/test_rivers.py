"""River time axis (cyclic as ROMS find_new_record_cycle, or not), river faces, and a river record inside the run."""

import netCDF4 as nc
import numpy as np
import pytest

from cstar.applications.flux_correction.tool import __main__ as flux_cli
from cstar.applications.flux_correction.tool.grid import Grid
from cstar.applications.flux_correction.tool.rivers import Rivers
from cstar.tests.unit_tests.applications.flux_correction.tool.synthetic import (
    DAY,
    GRID,
    N_RIVER_U_FACES,
    N_RIVER_V_FACES,
    NRIVER,
    RIVER,
    cli,
    read_cor,
    write_phys,
    write_river,
)


@pytest.fixture(scope="module")
def cyc():
    return Rivers.from_file(RIVER, Grid.from_file(GRID))


def direct_cyclic(r, t):
    """The nodes tim(k) + n*L for every n, linear in between: np.interp on 40 cycles each way"""
    n = np.arange(-40, 41)
    nodes = (r.t[None, :] + n[:, None] * r.cycle).ravel()
    order = np.argsort(nodes)
    vols = np.tile(r.vol, (len(n), 1))[order]
    return np.array(
        [np.interp(t, nodes[order], vols[:, j]) for j in range(vols.shape[1])]
    )


def test_cyclic_rivers_match_a_direct_computation(cyc):
    assert cyc.cycle == pytest.approx(365.25 * DAY) and len(cyc.t) == 12
    days = [
        -100.0,
        0.0,
        5.0,
        14.9,
        15.0,
        30.0,
        349.0,
        355.0,
        365.0,
        365.25,
        366.0,
        380.25,
        1000.3,
        4383.0,
        4383.37,
        4398.0,
        4400.1,
    ]
    for d in days:
        t = d * DAY
        assert (
            np.abs(cyc.volume(t) - direct_cyclic(cyc, t)).max()
            <= 1e-9 * np.abs(cyc.vol).max()
        ), d
    # the wrap: before the first record it runs from the last record of the previous cycle (not a clamp to the first)
    wrap_before = cyc.volume(5.0 * DAY)
    assert np.abs(wrap_before - cyc.vol[0]).max() > 1e-3 * np.abs(cyc.vol).max()
    w = (5.0 * DAY - (cyc.t[-1] - cyc.cycle)) / (cyc.t[0] - (cyc.t[-1] - cyc.cycle))
    assert (
        np.abs(wrap_before - ((1 - w) * cyc.vol[-1] + w * cyc.vol[0])).max()
        <= 1e-9 * np.abs(cyc.vol).max()
    )
    after = cyc.volume(360.0 * DAY)  # after the last record: toward the first
    w = (360.0 * DAY - cyc.t[-1]) / (cyc.t[0] + cyc.cycle - cyc.t[-1])
    assert (
        np.abs(after - ((1 - w) * cyc.vol[-1] + w * cyc.vol[0])).max()
        <= 1e-9 * np.abs(cyc.vol).max()
    )
    assert (
        np.abs(cyc.volume(cyc.t[3]) - cyc.vol[3]).max() <= 1e-9 * np.abs(cyc.vol).max()
    )
    assert (
        np.abs(cyc.volume(cyc.t[3] + 7 * cyc.cycle) - cyc.vol[3]).max()
        <= 1e-6 * np.abs(cyc.vol).max()
    )


def test_cyclic_breakpoints(cyc):
    nodes = cyc.breakpoints(4390.0 * DAY, 4400.0 * DAY)
    assert (
        [b[0] for b in nodes] == [4398.0 * DAY]
        and "river record 0" in nodes[0][1]
        and nodes[0][2] == "river"
    )
    two = cyc.breakpoints(4390.0 * DAY, 4430.0 * DAY)
    assert sorted(b[0] for b in two) == [4398.0 * DAY, 4428.0 * DAY]
    assert (
        cyc.breakpoints(4383.0 * DAY, 4386.0 * DAY) == []
    )  # the 3 days of the physics hold none
    assert (
        len(cyc.breakpoints(0.0, 2 * cyc.cycle)) == 24
    )  # 12 records in each of two cycles


def test_river_faces_carry_no_correction(tmp_path, fields13):
    g = Grid.from_file(GRID)
    r = Rivers.from_file(RIVER, g)
    ju, iu = r.u[:2]
    jv, iv = r.v[:2]
    assert len(ju) == N_RIVER_U_FACES and len(jv) == N_RIVER_V_FACES
    p = write_phys(tmp_path / "p.nc", fields13, range(3))
    out = tmp_path / "cor.nc"
    flux_cli.main(cli(out, p))
    c = read_cor(out)
    for k in range(3):
        assert np.all(c[f"du_cor{k}"][:, ju, iu] == 0) and np.all(
            c[f"dv_cor{k}"][:, jv, iv] == 0
        )
    assert np.abs(c["du_cor0"]).max() > 1.0


def test_a_river_record_inside_the_run_is_a_breakpoint(tmp_path, fields13):
    """The run 4397.77..4398.27 d holds the climatology's record 0 of the next cycle (day 4398), 5.5 h in: mid-hour"""
    p = write_phys(tmp_path / "p.nc", fields13, range(13), shift_days=14.75 + 0.5 / 24)
    out = tmp_path / "cor.nc"
    stats = flux_cli.main(cli(out, p, "--check"))
    assert len(stats["intervals"]) == 13  # 12 hourly intervals, one cut by the node
    assert any(abs(row["t0"] - 4398.0 * DAY) < 1e-6 for row in stats["intervals"])
    assert stats["check"]["dz_all"] <= 1e-10
    cut = [row for row in stats["intervals"] if row["t0"] < 4398.0 * DAY < row["t1"]]
    assert cut == []


def test_noncyclic_rivers(tmp_path, fields13):
    t0 = 4383.0
    vol = np.random.default_rng(3).uniform(0.0, 500.0, (3, NRIVER))
    times = [
        t0 - 0.5,
        t0 + 0.0625,
        t0 + 1.0,
    ]  # a record at 1.5 h: on the step grid, not hourly
    f = write_river(tmp_path / "r.nc", times, vol)
    r = Rivers.from_file(f, Grid.from_file(GRID))
    assert r.cycle is None
    for d in (t0 - 0.25, t0, t0 + 0.0625, t0 + 0.25, t0 + 0.6):
        want = np.array(
            [
                np.interp(d * DAY, np.array(times) * DAY, vol[:, j])
                for j in range(NRIVER)
            ]
        )
        assert np.abs(r.volume(d * DAY) - want).max() <= 1e-9 * vol.max()
    p = write_phys(tmp_path / "p.nc", fields13, range(13))
    stats = flux_cli.main(cli(tmp_path / "cor.nc", p, "--check", river=f))
    assert stats["check"]["dz_all"] <= 1e-10
    assert len(stats["intervals"]) == 13  # the 1.5 h record cuts an hourly interval
    late = write_river(tmp_path / "late.nc", [t0 + 0.1, t0 + 1.0], vol[:2])
    with pytest.raises(
        ValueError, match=r"late\.nc: river_time .* does not cover the run"
    ):
        flux_cli.main(cli(tmp_path / "x.nc", p, river=late))
    short = write_river(tmp_path / "short.nc", [t0 - 1.0, t0 + 0.3], vol[:2])
    with pytest.raises(
        ValueError, match=r"short\.nc: river_time .* does not cover the run"
    ):
        flux_cli.main(cli(tmp_path / "x.nc", p, river=short))


def test_river_time_units_and_cycle_in_the_same_units(tmp_path, fields13):
    with nc.Dataset(RIVER) as s:
        vol = np.array(s["river_volume"][:])
        days = np.array(s["river_time"][:])
    g = Grid.from_file(GRID)
    a = Rivers.from_file(
        write_river(tmp_path / "d.nc", days, vol, cycle_days=365.25), g
    )
    b = Rivers.from_file(
        write_river(
            tmp_path / "h.nc", days * 24, vol, cycle_days=365.25 * 24, units="hours"
        ),
        g,
    )
    c = Rivers.from_file(
        write_river(
            tmp_path / "s.nc", days * DAY, vol, cycle_days=365.25 * DAY, units="seconds"
        ),
        g,
    )
    for t in (3.0 * DAY, 100.0 * DAY, 360.0 * DAY, 4383.3 * DAY):
        assert (
            np.abs(a.volume(t) - b.volume(t)).max() <= 1e-9
            and np.abs(a.volume(t) - c.volume(t)).max() <= 1e-9
        )
    assert a.cycle == b.cycle == c.cycle
