"""Robustness: atomic output, errors that name the file, the size estimate, the correction Courant number, helpers."""

import json
import os

import netCDF4 as nc
import numpy as np
import pytest

from cstar.applications.flux_correction.tool import __main__ as flux_cli
from cstar.applications.flux_correction.tool import config, correction
from cstar.applications.flux_correction.tool import disk as disk_module
from cstar.applications.flux_correction.tool.grid import Grid
from cstar.applications.flux_correction.tool.series import CM_PER_DAY_TO_M_PER_S
from cstar.applications.flux_correction.tool.timeaxis import (
    last_at_or_before,
    parse_cadence,
    seconds_per,
)
from cstar.applications.flux_correction.tool.variables import check_variables
from cstar.tests.unit_tests.applications.flux_correction.tool.synthetic import (
    GRID,
    NX,
    NY,
    RIVER,
    START,
    cli,
    copy_without,
    read_cor,
    same_arrays,
    validate_cor_file,
    write_phys,
    write_river,
    write_swflx,
)


def leftovers(out):
    return [
        p
        for p in (
            str(out),
            str(out) + ".partial",
            os.path.splitext(str(out))[0] + ".json",
        )
        if os.path.exists(p)
    ]


def nan_in_record(tmp_path, fields13, k, name="bad.nc"):
    from cstar.applications.flux_correction.tool.grid import Grid

    g = Grid.from_file(GRID)
    j, i = np.argwhere(g.m > 0)[500]
    p = write_phys(tmp_path / name, fields13, range(6))
    with nc.Dataset(p, "a") as o:
        o["zeta"][k, j, i] = np.nan
    return p


def test_a_failure_in_the_middle_leaves_no_output_no_partial_and_no_json(
    tmp_path, fields13
):
    bad = nan_in_record(tmp_path, fields13, 3)
    out = tmp_path / "cor.nc"
    with pytest.raises(
        ValueError, match=r"bad\.nc: zeta record 3 .* non-finite values at wet points"
    ):
        flux_cli.main(cli(out, bad))
    assert leftovers(out) == []
    # and an earlier good output (and its json) is not touched by the failed run
    good = write_phys(tmp_path / "good.nc", fields13, range(6))
    flux_cli.main(cli(out, good))
    before = (out.read_bytes(), out.with_suffix(".json").read_bytes())
    with pytest.raises(ValueError, match="non-finite"):
        flux_cli.main(cli(out, bad))
    assert (
        out.read_bytes(),
        out.with_suffix(".json").read_bytes(),
    ) == before and not os.path.exists(str(out) + ".partial")


def test_the_output_appears_only_when_it_is_complete(tmp_path, fields13, monkeypatch):
    p = write_phys(tmp_path / "p.nc", fields13, range(6))
    out = tmp_path / "cor.nc"
    seen = {}
    real = os.replace

    def replace(src, dst):
        seen["src"], seen["dst"] = str(src), str(dst)
        assert not os.path.exists(dst) and os.path.exists(
            src
        )  # nothing under the final name yet
        assert (
            validate_cor_file(src, 900.0, 20, START) == 6
        )  # the .partial is closed and complete
        return real(src, dst)

    monkeypatch.setattr(correction.os, "replace", replace)
    flux_cli.main(cli(out, p))
    assert seen == {"src": str(out) + ".partial", "dst": str(out)}
    assert leftovers(out) == [str(out), str(out.with_suffix(".json"))]


def test_a_failing_replay_leaves_nothing(tmp_path, fields13, monkeypatch):
    p = write_phys(tmp_path / "p.nc", fields13, range(4))
    out = tmp_path / "cor.nc"

    def boom(*a, **k):
        raise RuntimeError("replay broke")

    monkeypatch.setattr(correction, "replay", boom)
    with pytest.raises(RuntimeError, match="replay broke"):
        flux_cli.main(cli(out, p, "--check"))
    assert leftovers(out) == []


def test_errors_name_the_file_and_the_variable(tmp_path, fields13):
    # a physics file whose u has no vertical axis and that has no s_rho dimension
    nolev = tmp_path / "nolev.nc"
    with nc.Dataset(nolev, "w") as o:
        for n, s in (
            ("time", None),
            ("eta_rho", NY),
            ("xi_rho", NX),
            ("xi_u", NX - 1),
            ("eta_v", NY - 1),
        ):
            o.createDimension(n, s)
        o.createVariable("ocean_time", "f8", ("time",)).units = "days"
        o["ocean_time"][:] = [4383.0, 4383.0 + 1 / 24]
        for n, d in (
            ("zeta", ("time", "eta_rho", "xi_rho")),
            ("u", ("time", "eta_rho", "xi_u")),
            ("v", ("time", "eta_v", "xi_rho")),
        ):
            o.createVariable(n, "f8", d)[:] = 0.0
    with pytest.raises(
        ValueError,
        match=r"nolev\.nc: the number of vertical levels is unknown: no dimension 's_rho'",
    ):
        flux_cli.main(cli(tmp_path / "x.nc", nolev))
    # no u at all and no s_rho: the variable check comes first, naming file and variable
    nou = tmp_path / "nou.nc"
    with nc.Dataset(nolev) as a, nc.Dataset(nou, "w") as o:
        for n, d in a.dimensions.items():
            o.createDimension(n, None if d.isunlimited() else len(d))
        o.createVariable("ocean_time", "f8", ("time",)).units = "days"
        o["ocean_time"][:] = [4383.0, 4383.0 + 1 / 24]
        o.createVariable("zeta", "f8", ("time", "eta_rho", "xi_rho"))[:] = 0.0
    with pytest.raises(
        ValueError,
        match=r"nou\.nc: no variable 'u' \(needed by the chosen --flux-from\)",
    ):
        flux_cli.main(cli(tmp_path / "x.nc", nou))
    p = write_phys(tmp_path / "p.nc", fields13, range(3))
    for name in ("river_index", "river_fraction", "river_volume", "river_time"):
        r = copy_without(RIVER, tmp_path / f"no_{name}.nc", {name})
        with pytest.raises(
            ValueError, match=rf"no_{name}\.nc: the river file has no variable '{name}'"
        ):
            flux_cli.main(cli(tmp_path / "x.nc", p, river=r))
    for name in ("h", "pm", "pn", "mask_rho"):
        g = copy_without(GRID, tmp_path / f"grid_no_{name}.nc", {name})
        with pytest.raises(
            ValueError, match=rf"grid_no_{name}\.nc: grid file has no variable '{name}'"
        ):
            flux_cli.main(cli(tmp_path / "x.nc", p, grid=g))


def test_river_time_without_units_is_logged_as_days(tmp_path, fields13, capsys):
    p = write_phys(tmp_path / "p.nc", fields13, range(4))
    with nc.Dataset(RIVER) as s:
        vol, days = np.array(s["river_volume"][:]), np.array(s["river_time"][:])
    with_units = write_river(tmp_path / "with.nc", days, vol, cycle_days=365.25)
    without = write_river(
        tmp_path / "without.nc", days, vol, cycle_days=365.25, units=None
    )
    flux_cli.main(cli(tmp_path / "a.nc", p, river=with_units))
    assert "has no units attribute" not in capsys.readouterr().out
    flux_cli.main(cli(tmp_path / "b.nc", p, river=without))
    assert "without.nc has no units attribute; taken as days" in capsys.readouterr().out
    same_arrays(read_cor(tmp_path / "a.nc"), read_cor(tmp_path / "b.nc"), rel=1e-12)


def test_the_output_size_is_estimated_before_the_work_and_stored(
    tmp_path, fields13, capsys, monkeypatch
):
    p = write_phys(tmp_path / "p.nc", fields13, range(6))
    out = tmp_path / "cor.nc"
    stats = flux_cli.main(cli(out, p))
    text = capsys.readouterr().out
    assert (
        text.index("estimated output size") < text.index("Poisson:")
        and "WARNING: the correction file will be" not in text
    )
    ny, nx = NY, NX
    expect = (
        6 * 3 * 8 * (ny * (nx - 1) + (ny - 1) * nx)
    )  # 5 intervals + the closing record
    assert stats["estimated_output_bytes"] == expect
    assert (
        abs(stats["output_bytes"] - stats["estimated_output_bytes"])
        < 0.05 * stats["estimated_output_bytes"]
    )
    js = json.loads(out.with_suffix(".json").read_text())
    assert js["estimated_output_bytes"] == stats["estimated_output_bytes"] and js[
        "output_bytes"
    ] == os.path.getsize(out)
    monkeypatch.setattr(config, "SIZE_WARN", 1.0e5)
    flux_cli.main(cli(tmp_path / "big.nc", p))
    assert (
        "WARNING: the correction file will be about 0.0 GB (more than 0.0001 GB)"
        in capsys.readouterr().out
    )


def independent_courant(cor_path, row, dt=900.0):
    """Max over the faces and over s = 0, 1/2, 1 of |c(s)|/(h_face*width) * dt * (1/dx) for the interval `row`"""
    with nc.Dataset(GRID) as d:
        h, pm, pn, mask = (
            np.array(d[n][:], float) for n in ("h", "pm", "pn", "mask_rho")
        )
    ct = read_cor(cor_path)
    r = int(np.argmin(np.abs(ct["cor_time"] - row["t0"])))
    m = mask > 0
    best = 0.0
    for s in (0.0, 0.5, 1.0):
        cu = ct["du_cor0"][r] + s * (ct["du_cor1"][r] + s * ct["du_cor2"][r])
        cv = ct["dv_cor0"][r] + s * (ct["dv_cor1"][r] + s * ct["dv_cor2"][r])
        hu, hv = 0.5 * (h[:, 1:] + h[:, :-1]), 0.5 * (h[1:, :] + h[:-1, :])
        wu, wv = 2.0 / (pn[:, 1:] + pn[:, :-1]), 2.0 / (pm[1:, :] + pm[:-1, :])
        ok_u, ok_v = m[:, 1:] & m[:, :-1] & (hu > 0), m[1:, :] & m[:-1, :] & (hv > 0)
        best = max(
            best,
            np.abs(cu / (hu * wu) * dt * 0.5 * (pm[:, 1:] + pm[:, :-1]))[ok_u].max(),
            np.abs(cv / (hv * wv) * dt * 0.5 * (pn[1:, :] + pn[:-1, :]))[ok_v].max(),
        )
    return best


def test_the_correction_courant_number(tmp_path, fields13, capsys):
    out = tmp_path / "cor.nc"
    calm = write_phys(tmp_path / "calm.nc", fields13, range(5))
    stats = flux_cli.main(cli(out, calm))
    assert (
        0 < stats["cor_courant_max"] < 0.1
        and "correction Courant" in capsys.readouterr().out
    )
    for row in stats["intervals"]:
        assert row["cor_courant_max"] == pytest.approx(
            independent_courant(out, row), rel=1e-9
        )
    assert stats["cor_courant_max"] == max(
        r["cor_courant_max"] for r in stats["intervals"]
    )
    assert "WARNING: the correction's velocity" not in capsys.readouterr().out
    # a 50 m jump of the saved surface between two records needs a correction flow of several cells per step
    z = fields13["zeta"].copy()
    z[3] += 50.0
    wild = write_phys(tmp_path / "wild.nc", dict(fields13, zeta=z), range(5))
    stats = flux_cli.main(cli(tmp_path / "wild_cor.nc", wild))
    text = capsys.readouterr().out
    assert stats["cor_courant_max"] > 1.0
    assert (
        "WARNING: the correction's velocity exceeds one grid cell per step (Courant number above 1) in 2 of 4 intervals"
        in text
    )
    js = json.loads((tmp_path / "wild_cor.json").read_text())
    assert js["cor_courant_max"] == stats["cor_courant_max"] and [
        r["cor_courant_max"] > 1 for r in js["intervals"]
    ] == [False, False, True, True]
    for row in stats["intervals"]:
        assert row["cor_courant_max"] == pytest.approx(
            independent_courant(tmp_path / "wild_cor.nc", row), rel=1e-9
        )


def test_cor_time_long_name_and_the_out_guard_includes_the_swflx_files(
    tmp_path, fields13
):
    p = write_phys(tmp_path / "p.nc", fields13, range(4))
    out = tmp_path / "cor.nc"
    flux_cli.main(cli(out, p))
    with nc.Dataset(out) as o:
        ln = o["cor_time"].long_name
    assert "physics" in ln and "epoch" in ln and "not necessarily 2000-01-01" in ln
    sw = write_swflx(tmp_path / "sw.nc", START + 900.0 * np.arange(0, 13))
    before = sw.read_bytes()
    with pytest.raises(ValueError, match="is one of the input files"):
        flux_cli.main(cli(sw, p, "--swflx-from", sw))
    assert sw.read_bytes() == before


def test_check_variables(tmp_path, fields13):
    a = write_phys(tmp_path / "a.nc", fields13, range(2), swflx=np.zeros((2, NY, NX)))
    b = write_phys(tmp_path / "b.nc", fields13, range(2, 4))
    pa, pb = str(a), str(b)
    assert check_variables([pa], optional=("swflx", "nope")) == ["swflx"]
    assert check_variables([pb], optional=("swflx",)) == []
    assert check_variables([pa, pb], required=("zeta",)) == []
    with pytest.raises(ValueError, match=r"b\.nc: no variable 'swflx' \(why\)"):
        check_variables([pa, pb], required=("zeta", "swflx"), why="why")
    with pytest.raises(
        ValueError,
        match=r"variable 'swflx' is in 1 of 2 files only: in .*a\.nc, missing from .*b\.nc",
    ):
        check_variables([pa, pb], optional=("swflx",))


def test_one_table_of_time_units_and_one_last_at_or_before():
    assert (
        seconds_per("second") == 1.0
        and seconds_per("hour") == 3600.0
        and seconds_per("day") == 86400.0
    )
    assert parse_cadence("1d") == seconds_per("day") and parse_cadence(
        "6h"
    ) == 6 * seconds_per("hour")
    assert parse_cadence("90") == 90.0 and parse_cadence("90s") == 90.0
    assert CM_PER_DAY_TO_M_PER_S == 0.01 / seconds_per("day")
    t = np.array([0.0, 10.0, 20.0, 30.0])
    assert last_at_or_before(t, 15.0, 0.0) == 1 and last_at_or_before(t, 20.0, 0.0) == 2
    assert (
        last_at_or_before(t, 19.9995, 1e-3) == 2
        and last_at_or_before(t, 19.9, 1e-3) == 1
    )
    assert (
        last_at_or_before(t, -1.0, 0.0) == -1 and last_at_or_before(t, 99.0, 0.0) == 3
    )


class FakeDisk:
    """shutil.disk_usage that reports `free` bytes and records the path it was asked about"""

    def __init__(self, free):
        self.free, self.paths = free, []

    def __call__(self, path):
        self.paths.append(str(path))
        return type(
            "Usage",
            (),
            {"total": 10 * self.free, "used": 9 * self.free, "free": self.free},
        )()


def test_the_free_disk_is_checked_before_any_work(
    tmp_path, fields13, monkeypatch, capsys
):
    p = write_phys(tmp_path / "p.nc", fields13, range(6))
    out = tmp_path / "sub" / "cor.nc"
    out.parent.mkdir()
    est = flux_cli.main(cli(tmp_path / "ref.nc", p))["estimated_output_bytes"]
    capsys.readouterr()
    disk = FakeDisk(est * 1.05)  # more than the estimate, but not by the 10 % margin
    monkeypatch.setattr(disk_module.shutil, "disk_usage", disk)
    with pytest.raises(
        ValueError,
        match=rf"the correction file {out} needs about 0\.\d\d GB but only 0\.\d\d GB are free in "
        rf"{out.parent} \(a 10% margin is kept: at most 0\.\d\d GB may be used\); write "
        r"elsewhere or make it smaller",
    ):
        flux_cli.main(cli(out, p))
    assert (
        disk.paths == [str(out.parent)] and leftovers(out) == []
    )  # OUT's directory; nothing written
    assert "Poisson:" not in capsys.readouterr().out  # and before the factorisation
    disk.free = est / 0.9 * 1.001  # just inside the margin
    stats = flux_cli.main(cli(out, p))
    assert stats["estimated_output_bytes"] == est and out.exists()
    assert "free disk in the output directory" in capsys.readouterr().out


def test_a_missing_output_directory_is_named(tmp_path, fields13):
    p = write_phys(tmp_path / "p.nc", fields13, range(3))
    with pytest.raises(
        FileNotFoundError, match=r"the output directory .*nowhere does not exist"
    ):
        flux_cli.main(cli(tmp_path / "nowhere" / "cor.nc", p))


def test_no_disk_check_skips_the_free_disk_check_and_the_refusal_says_so(
    tmp_path, fields13, monkeypatch, capsys
):
    p = write_phys(tmp_path / "p.nc", fields13, range(6))
    out = tmp_path / "cor.nc"
    disk = FakeDisk(1000.0)
    monkeypatch.setattr(disk_module.shutil, "disk_usage", disk)
    with pytest.raises(ValueError) as e:
        flux_cli.main(cli(out, p))
    assert (
        "pass --no-disk-check if this figure is wrong (it ignores quotas and macOS purgeable space, and counts a stale "
        f"{out}.partial as used)"
        in str(e.value)
        and "old and new must fit" not in str(e.value)
    )
    out.write_bytes(b"an earlier correction")  # an OUT that the new file would replace
    with pytest.raises(
        ValueError,
        match=rf"the old {out} is replaced only after the new file is complete, so old and new "
        r"must fit together; write elsewhere",
    ):
        flux_cli.main(cli(out, p))
    assert out.read_bytes() == b"an earlier correction"
    capsys.readouterr()
    stats = flux_cli.main(cli(out, p, "--no-disk-check"))
    assert (
        stats["records"] == 6
        and "free disk check skipped (--no-disk-check)" in capsys.readouterr().out
    )
    with pytest.raises(
        FileNotFoundError, match="the output directory .*nowhere does not exist"
    ):  # still required
        flux_cli.main(cli(tmp_path / "nowhere" / "c.nc", p, "--no-disk-check"))


def test_grid_files_with_inconsistent_shapes_are_refused_naming_file_and_variable(
    tmp_path,
):
    for name, shape, text in (
        (
            "pm",
            (NY, NX - 1),
            rf"has shape \({NY}, {NX - 1}\) but 'h' has \({NY}, {NX}\)",
        ),
        (
            "mask_rho",
            (NY - 1, NX),
            rf"has shape \({NY - 1}, {NX}\) but 'h' has \({NY}, {NX}\)",
        ),
        ("pn", (NY,), rf"has shape \({NY},\), it must be 2-D"),
    ):
        bad = tmp_path / f"grid_{name}.nc"
        with nc.Dataset(GRID) as a, nc.Dataset(bad, "w") as b:
            b.setncatts({n: a.getncattr(n) for n in a.ncattrs()})
            for v in ("h", "pm", "pn", "mask_rho"):
                data = np.array(a[v][:])
                if v == name:
                    data = (
                        data[: shape[0], 0]
                        if len(shape) == 1
                        else data[: shape[0], : shape[1]]
                    )
                dims = []
                for k, s in enumerate(data.shape):
                    b.createDimension(f"{v}_d{k}", s)
                    dims.append(f"{v}_d{k}")
                b.createVariable(v, "f8", dims)[:] = data
        with pytest.raises(
            ValueError, match=rf"grid_{name}\.nc: grid variable '{name}' {text}"
        ):
            Grid.from_file(bad)
    assert Grid.from_file(GRID).h.shape == (NY, NX)
