"""The replay gate: the carried zeta follows the saved zeta; P - E; k_chunk; output format."""

import json

import netCDF4 as nc
import numpy as np
import pytest

from cstar.applications.flux_correction.tool import __main__ as flux_cli
from cstar.applications.flux_correction.tool import config, correction
from cstar.applications.flux_correction.tool.grid import Grid
from cstar.tests.unit_tests.applications.flux_correction.tool.synthetic import (
    GRID,
    NX,
    NY,
    PHYS,
    cli,
    read_cor,
    same_arrays,
    validate_cor_file,
    write_phys,
)

ATTRS = (
    "open_sides",
    "flux_from",
    "swflx_source",
    "swflx_files",
    "cadence_s",
    "physics_files",
    "river_file",
    "start_time",
    "end_time",
    "tool_version",
)


@pytest.mark.parametrize("flux_from", ["u", "ubar"])
@pytest.mark.parametrize("cadence", ["native", "6h"])
def test_replay_gate_3d_with_rivers(tmp_path, cadence, flux_from):
    out = tmp_path / "cor.nc"
    stats = flux_cli.main(
        cli(out, PHYS, "--cadence", cadence, "--flux-from", flux_from, "--check")
    )
    assert stats["check"]["dz_all"] <= 1e-10 and stats["check"]["dz_rec"] <= 1e-10
    assert stats["mismatch_max_m"] > 1e-2  # the correction has something to do
    assert stats["solve_resid_max"] < 1.0
    nrec = validate_cor_file(out, 900.0, 288, 4383.0 * 86400, ATTRS)
    assert nrec == (72 if cadence == "native" else 12) + 1
    js = json.loads(
        out.with_suffix(".json").read_text()
    )  # the statistics sit next to the output
    assert (
        js["records"] == nrec
        and len(js["intervals"]) == nrec - 1
        and js["check"]["dz_all"] == stats["check"]["dz_all"]
    )
    with nc.Dataset(out) as o:
        assert (
            o.flux_from == flux_from
            and o.open_sides == "ESN"
            and o.swflx_source == "none"
        )
        assert o.cadence_s == (0.0 if cadence == "native" else 21600.0)


def test_replay_detects_a_wrong_file(tmp_path, fields13):
    p = write_phys(tmp_path / "p.nc", fields13, range(5))
    out = tmp_path / "cor.nc"
    flux_cli.main(cli(out, p))
    setup = config.resolve(flux_cli.build_parser().parse_args(cli(out, p)))
    assert correction.replay(out, setup)["dz_all"] < 1e-10
    j, i = np.argwhere(setup.grid.unk)[200]
    with nc.Dataset(out, "a") as o:
        o["du_cor1"][1, j, i] += 1e4  # 1e4 m3/s through one face
    assert correction.replay(out, setup)["dz_all"] > 1e-2


def synth_swflx(nrec, scale=1e-7):
    yy, xx = np.mgrid[0:NY, 0:NX]
    t = np.arange(nrec)[:, None, None]
    return (
        scale
        * np.cos(2 * np.pi * t / 7.0 + 2 * np.pi * xx / 40.0)
        * np.cos(2 * np.pi * yy / 55.0 + 0.3)
    )


def test_swflx_is_corrected_for_and_double_counting_is_caught(tmp_path, fields13):
    sw = synth_swflx(13)
    p = write_phys(tmp_path / "p.nc", fields13, range(13), swflx=sw)
    out = tmp_path / "cor_sw.nc"
    stats = flux_cli.main(cli(out, p, "--swflx", "swflx", "--check"))
    assert stats["swflx_source"] == "saved:swflx" and stats["check"]["dz_all"] <= 1e-10
    with nc.Dataset(out) as o:
        assert o.swflx_source == "saved:swflx"
    # the correction made without P - E, replayed with a driver that adds swflx: off by the accumulated dt*sw
    out0 = tmp_path / "cor_nosw.nc"
    flux_cli.main(cli(out0, p, "--swflx", "none"))
    with nc.Dataset(out0) as o:
        assert o.swflx_source == "none"
    setup = config.resolve(
        flux_cli.build_parser().parse_args(cli(out0, p, "--swflx", "swflx"))
    )  # swflx is read
    missed = correction.replay(out0, setup, driver_swflx=True)["dz_all"]
    assert missed > 1e-6
    assert (
        correction.replay(out0, setup, driver_swflx=False)["dz_all"] <= 1e-10
    )  # a driver without swflx: fine
    g = Grid.from_file(GRID)
    tm = (np.arange(48) + 0.5) * 900.0 / 3600.0  # step midpoints in record units
    k = np.minimum(tm.astype(int), 11)
    sw_mid = sw[k] + (tm - k)[:, None, None] * (sw[k + 1] - sw[k])
    expected = np.abs(np.cumsum(900.0 * sw_mid, axis=0))[:, g.unk].max()
    assert missed == pytest.approx(expected, rel=1e-6) and expected > 1e-4
    # and the two corrections differ
    assert np.abs(read_cor(out)["du_cor0"] - read_cor(out0)["du_cor0"]).max() > 0.1


@pytest.mark.parametrize("units", ["centimeter day-1", "cm/day", "cm day-1"])
def test_swflx_in_cm_per_day_is_converted(tmp_path, fields13, units):
    sw = synth_swflx(13)
    ref = tmp_path / "ref.nc"
    flux_cli.main(
        cli(
            ref,
            write_phys(tmp_path / "p_ms.nc", fields13, range(13), swflx=sw),
            "--swflx",
            "swflx",
        )
    )
    cm = tmp_path / "cm.nc"
    flux_cli.main(
        cli(
            cm,
            write_phys(
                tmp_path / "p_cm.nc",
                fields13,
                range(13),
                swflx=sw * 8.64e6,
                swunits=units,
            ),
            "--swflx",
            "swflx",
        )
    )
    same_arrays(read_cor(ref), read_cor(cm), rel=1e-12)
    wrong = tmp_path / "wrong.nc"  # the same numbers declared m/s are 1e9 times larger
    flux_cli.main(
        cli(
            wrong,
            write_phys(tmp_path / "p_w.nc", fields13, range(13), swflx=sw * 8.64e6),
            "--swflx",
            "swflx",
        )
    )
    assert np.abs(read_cor(wrong)["du_cor0"] - read_cor(ref)["du_cor0"]).max() > 1e3


def test_swflx_choices(tmp_path, fields13):
    sw = synth_swflx(13)
    named = write_phys(
        tmp_path / "named.nc", fields13, range(13), swflx=sw, swname="pme"
    )
    out = tmp_path / "named_cor.nc"
    flux_cli.main(cli(out, named, "--swflx", "pme"))
    with nc.Dataset(out) as o:
        assert o.swflx_source == "saved:pme" and o.swflx_files == str(named)
    none = (
        tmp_path / "none_cor.nc"
    )  # no variable called swflx and no flag: P - E is 0, said so
    flux_cli.main(cli(none, named))
    with nc.Dataset(none) as o:
        assert o.swflx_source == "none" and o.swflx_files == "none"
    assert np.abs(read_cor(out)["du_cor0"] - read_cor(none)["du_cor0"]).max() > 0.1
    with pytest.raises(ValueError, match=r"named\.nc.*no variable .swflx."):
        flux_cli.main(cli(tmp_path / "x.nc", named, "--swflx", "swflx"))


def reduce_direct(g, rec_path, k, vert):
    with nc.Dataset(rec_path) as d:
        u, v = np.array(d["u"][k]), np.array(d["v"][k])
    sig = vert.sig(g.h, 0, vert.nz)
    return (
        np.einsum("kji,kji->ji", sig[:, :, 1:], u),
        np.einsum("kji,kji->ji", sig[:, :, :-1], u),
        np.einsum("kji,kji->ji", sig[:, 1:, :], v),
        np.einsum("kji,kji->ji", sig[:, :-1, :], v),
    )


def test_k_chunk_does_not_matter(tmp_path, fields13):
    p = write_phys(tmp_path / "p.nc", fields13, range(13))
    outs = {}
    for kc in (1, 7, 20, 50):
        out = tmp_path / f"cor_{kc}.nc"
        flux_cli.main(cli(out, p, "--k-chunk", kc, "--workers", 3 if kc == 7 else 2))
        outs[kc] = read_cor(out)
    for kc in (7, 20, 50):
        same_arrays(outs[1], outs[kc], rel=1e-12)
    assert np.abs(outs[1]["du_cor0"]).max() > 1.0
    # the sums themselves, against a direct einsum over the whole sigma array
    args = flux_cli.build_parser().parse_args(cli(tmp_path / "x.nc", p, "--k-chunk", 3))
    setup = config.resolve(args)
    rec = setup.plan.used[4]
    red = setup.reader.read(rec)
    for got, want in zip(
        (red.Ap, red.Am, red.Bp, red.Bm),
        reduce_direct(setup.grid, p, rec.k, setup.vertical),
    ):
        wet = (
            setup.grid.wet_u
            if got.shape == setup.grid.wet_u.shape
            else setup.grid.wet_v
        )
        want = np.where(wet, want, 0.0)  # land holds NaN in the synthetic fields
        assert np.abs(got - want).max() <= 1e-12 * np.abs(want).max()
        assert np.abs(want).max() > 1e-3
    setup.reader.close()


def test_output_validator_can_fail(tmp_path, fields13):
    p = write_phys(tmp_path / "p.nc", fields13, range(5))
    out = tmp_path / "cor.nc"
    flux_cli.main(cli(out, p))
    assert validate_cor_file(out, 900.0, 16, 4383.0 * 86400, ATTRS) == 5
    for what in ("dt", "last", "time", "attr"):
        bad = tmp_path / f"bad_{what}.nc"
        bad.write_bytes(out.read_bytes())
        with nc.Dataset(bad, "a") as o:
            if what == "dt":
                o.dt = 450.0
            elif what == "last":
                o["dv_cor2"][-1, 3, 3] = 1.0
            elif what == "time":
                o["cor_time"][1] = o["cor_time"][1] + 450.0
            else:
                o.renameAttribute("swflx_source", "swflx")
        with pytest.raises(AssertionError):
            validate_cor_file(bad, 900.0, 16, 4383.0 * 86400, ATTRS)
