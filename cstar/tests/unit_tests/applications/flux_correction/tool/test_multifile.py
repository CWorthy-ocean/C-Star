"""Many physics files and cadence selection."""

import argparse

import netCDF4 as nc
import numpy as np
import pytest

from cstar.applications.flux_correction.tool import __main__ as flux_cli
from cstar.applications.flux_correction.tool import config
from cstar.tests.unit_tests.applications.flux_correction.tool.synthetic import (
    GRID,
    NZ,
    PHYS,
    START,
    THREE_FILES,
    cli,
    read_cor,
    same_arrays,
    validate_cor_file,
    write_phys,
)


def split_files(tmp_path, a):
    """Records 0..12 in three files that differ in time dimension name and time units"""
    return [
        write_phys(tmp_path / "a.nc", a, range(5), tdim="time", units="days"),
        write_phys(tmp_path / "b.nc", a, range(5, 9), tdim="ocean_dim", units="hours"),
        write_phys(tmp_path / "c.nc", a, range(9, 13), tdim="rec", units="seconds"),
    ]


def test_three_files_equal_one_file_in_any_order(tmp_path, fields13):
    single = write_phys(tmp_path / "single.nc", fields13, range(13))
    parts = split_files(tmp_path, fields13)
    runs = {}
    for name, phys in (
        ("single", [single]),
        ("abc", parts),
        ("cba", parts[::-1]),
        ("glob", [str(tmp_path / "[abc].nc")]),
        ("twice", parts + parts[:1]),
    ):
        out = tmp_path / f"cor_{name}.nc"
        flux_cli.main(cli(out, phys, "--check"))
        runs[name] = read_cor(out)
    assert np.abs(runs["single"]["du_cor0"]).max() > 1.0
    for name in ("abc", "cba", "glob", "twice"):
        same_arrays(runs["single"], runs[name], rel=1e-12)


def test_overlapping_files_are_duplicates(tmp_path, fields13):
    a = write_phys(tmp_path / "a.nc", fields13, range(6))
    b = write_phys(tmp_path / "b.nc", fields13, range(5, 9))
    with pytest.raises(
        ValueError,
        match=r"duplicate physics times.*record 5 of .*a\.nc and record 0 of .*b\.nc",
    ):
        flux_cli.main(cli(tmp_path / "x.nc", [a, b]))


def test_three_files_with_records_every_90_s(tmp_path):
    """Records every 90 s in three joined files; the run crosses the first file boundary (record 240 = 21600 s)"""
    start, end = START + 236 * 90, START + 244 * 90
    sel = ["--start", start, "--end", end]
    runs = {}
    for name, order in (("fwd", THREE_FILES), ("rev", THREE_FILES[::-1])):
        out = tmp_path / f"cor_{name}.nc"
        stats = flux_cli.main(cli(out, order, *sel, "--check", dt=90, river=None))
        assert stats["check"]["dz_all"] <= 1e-10 and len(stats["intervals"]) == 8
        assert validate_cor_file(out, 90.0, 8, start) == 9
        runs[name] = read_cor(out)
    same_arrays(runs["fwd"], runs["rev"], rel=1e-12)


def test_vertical_coordinate_attributes(tmp_path, fields13):
    # the joined three files carry hc, theta_s, theta_b and Cs_w
    start, end = START + 236 * 90, START + 238 * 90
    sel = ["--start", start, "--end", end]
    flux_cli.main(cli(tmp_path / "ok.nc", THREE_FILES[0], *sel, dt=90, river=None))
    with pytest.raises(ValueError, match=r"global Cs_w differs"):
        flux_cli.main(
            cli(
                tmp_path / "bad.nc",
                THREE_FILES[0],
                *sel,
                "--theta-s",
                6.0,
                dt=90,
                river=None,
            )
        )
    # a grid without those attributes: the physics file's attributes are the fallback; none at all is an error
    bare = tmp_path / "bare_grid.nc"
    with nc.Dataset(GRID) as src, nc.Dataset(bare, "w") as o:
        for n in ("eta_rho", "xi_rho"):
            o.createDimension(n, len(src.dimensions[n]))
        for v in ("h", "pm", "pn", "mask_rho"):
            o.createVariable(v, src[v].dtype, src[v].dimensions)[:] = src[v][:]
    flux_cli.main(
        cli(tmp_path / "fb.nc", THREE_FILES[0], *sel, dt=90, river=None, grid=bare)
    )
    same_arrays(read_cor(tmp_path / "fb.nc"), read_cor(tmp_path / "ok.nc"), rel=1e-12)
    p = write_phys(tmp_path / "p.nc", fields13, range(3))
    with pytest.raises(ValueError, match="hc is in neither"):
        flux_cli.main(cli(tmp_path / "none.nc", p, grid=bare))
    flux_cli.main(
        cli(
            tmp_path / "none.nc",
            p,
            "--hc",
            "250",
            "--theta-s",
            "5",
            "--theta-b",
            "2",
            grid=bare,
        )
    )
    flux_cli.main(cli(tmp_path / "ref.nc", p))
    same_arrays(
        read_cor(tmp_path / "none.nc"), read_cor(tmp_path / "ref.nc"), rel=1e-12
    )


def select(*argv):
    parser = argparse.ArgumentParser()
    config.add_selection_arguments(parser)
    args = parser.parse_args(["--phys", str(PHYS), *map(str, argv)])
    return config.select_physics(args)[4]


def test_cadence_selection_on_the_3d_physics():
    assert [r.k for r in select("--cadence", "6h")] == list(range(0, 73, 6))
    assert [r.k for r in select("--cadence", "1d")] == [0, 24, 48, 72]
    assert [r.k for r in select("--cadence", "7200")] == list(range(0, 73, 2))
    assert [r.k for r in select()] == list(range(73))
    # t0 is the last record at or before --start, not the start itself
    assert [r.k for r in select("--cadence", "6h", "--start", START + 2.5 * 3600)] == [
        2,
        8,
        14,
        20,
        26,
        32,
        38,
        44,
        50,
        56,
        62,
        68,
    ]
    assert [
        r.k
        for r in select(
            "--cadence", "6h", "--start", "2012-01-01T07:00:00", "--end", "2012-01-02"
        )
    ] == [7, 13, 19, 25]
    with pytest.raises(ValueError, match="needs a physics record at t = 378696600"):
        select("--cadence", "5400")  # 1.5 h: every other target is not a record
    with pytest.raises(
        ValueError, match=r"needs a physics record at t = 378968400\.000 s \(record 11"
    ):
        select(
            "--cadence", "7h", "--end", START + 72 * 3600
        )  # covering 72 h takes the 77 h record
    with pytest.raises(ValueError, match="ends at"):
        select("--end", START + 80 * 3600)


def test_files_with_different_levels_are_refused(tmp_path, fields13):
    few = dict(fields13, u=fields13["u"][:, : NZ - 2], v=fields13["v"][:, : NZ - 2])
    a = write_phys(tmp_path / "a.nc", fields13, range(5))
    b = write_phys(tmp_path / "b.nc", few, range(5, 9))
    with pytest.raises(
        ValueError,
        match=rf"b\.nc: u has {NZ - 2} levels, the vertical coordinate has N = {NZ}",
    ):
        flux_cli.main(cli(tmp_path / "x.nc", [a, b], "--open", "ESN"))
