"""An independent check of the whole chain: the driver's carry steps are rebuilt here from the RAW physics file and the
correction FILE with plain numpy, sharing no code with the tool's reduction, flux or replay.

Nothing of the tool's series module, Grid.driver_flux or the tool's sigma sums is used.  Per README step 1-3:
  z_w = zeta + (zeta + h) * S(k), S = (hc*sc + Cs_w*h)/(h + hc), sc = (k - N)/N, k = 0..N   (Cs_w: the physics file's attribute)
  Hz = diff(z_w) over the full 3-D array;  DU_i = sum_k 0.5*(Hz_i + Hz_i-1)*dn_u*u_k  (ubar: ubar * sum_k 0.5*(Hz_i+Hz_i-1)*dn_u)
  fields interpolated linearly in time to t_n and t_n+1, du_h = trapezoid, river faces = river flux at t_n+1/2,
  + c(s) with s = (m + 1/2)/M from the file, zeta(n+1) = zeta(n) - dt*pm*pn*div(du_h) + dt*swflx(n+1/2).
Only the river faces (which cell faces and fractions) come from the tool's Rivers class, which has its own tests.
"""

import netCDF4 as nc
import numpy as np
import pytest

from cstar.applications.flux_correction.tool import __main__ as flux_cli
from cstar.applications.flux_correction.tool.grid import Grid
from cstar.applications.flux_correction.tool.rivers import Rivers
from cstar.tests.unit_tests.applications.flux_correction.tool.synthetic import (
    GRID,
    RIVER,
    START,
    THREE_FILES,
    cli,
    synth_sw,
    write_swflx,
)

DT = 900.0
END = START + 12 * 3600.0


def read_grid():
    """h, pm, pn, mask from the grid file; hc and Cs_w (float64, as the model wrote them) from the physics file"""
    with nc.Dataset(GRID) as d:
        d.set_auto_mask(False)
        g = {n: np.array(d[n][:], float) for n in ("h", "pm", "pn", "mask_rho")}
    with nc.Dataset(THREE_FILES[0]) as d:
        g["hc"] = float(d.hc)
        g["Cs_w"] = np.array(d.getncattr("Cs_w"), float)
    return g


def raw_record(path, k):
    with nc.Dataset(path) as d:
        d.set_auto_mask(False)
        f = {n: np.array(d[n][k], float) for n in ("zeta", "ubar", "vbar", "u", "v")}
        f["zeta"] = np.nan_to_num(f["zeta"])  # land points hold fill values
        f["t"] = float(d["ocean_time"][k]) * 86400.0
    return f


def flux_of(f, g, mode):
    """DU, DV (m3/s) of the fields f (zeta, u, v, ubar, vbar) from the full 3-D layer thicknesses"""
    N = f["u"].shape[0]
    sc = (np.arange(N + 1) - N) / N
    S = (g["hc"] * sc[:, None, None] + g["Cs_w"][:, None, None] * g["h"][None]) / (
        g["h"][None] + g["hc"]
    )
    zw = f["zeta"][None] + (f["zeta"][None] + g["h"][None]) * S
    Hz = np.diff(zw, axis=0)
    dn_u = 2.0 / (g["pn"][:, 1:] + g["pn"][:, :-1])
    dm_v = 2.0 / (g["pm"][1:, :] + g["pm"][:-1, :])
    hu = 0.5 * (Hz[:, :, 1:] + Hz[:, :, :-1]) * dn_u[None]
    hv = 0.5 * (Hz[:, 1:, :] + Hz[:, :-1, :]) * dm_v[None]
    m = g["mask_rho"] > 0
    wet_u, wet_v = m[:, 1:] & m[:, :-1], m[1:, :] & m[:-1, :]
    if mode == "u":
        du, dv = (
            (hu * np.where(wet_u, f["u"], 0.0)).sum(0),
            (hv * np.where(wet_v, f["v"], 0.0)).sum(0),
        )
    else:
        du, dv = (
            hu.sum(0) * np.where(wet_u, f["ubar"], 0.0),
            hv.sum(0) * np.where(wet_v, f["vbar"], 0.0),
        )
    return du, dv


def lerp(recs, t):
    times = np.array([r["t"] for r in recs])
    k = min(max(int(np.searchsorted(times, t, side="right")) - 1, 0), len(times) - 2)
    w = (t - times[k]) / (times[k + 1] - times[k])
    return {
        n: (1 - w) * recs[k][n] + w * recs[k + 1][n]
        for n in ("zeta", "ubar", "vbar", "u", "v")
    }


def carry(cor_path, mode, rivers, sw=None, nsteps=None):
    """Largest |zeta carried - zeta saved (interpolated in time)| over the interior wet cells and every step"""
    g = read_grid()
    recs = [
        raw_record(p, 0) for p in THREE_FILES
    ]  # the first record of each file: 0, 6, 12 h
    m = g["mask_rho"] > 0
    inner = np.zeros(m.shape, bool)
    inner[1:-1, 1:-1] = True
    unk = inner & m
    with nc.Dataset(cor_path) as o:
        o.set_auto_mask(False)
        ct = np.array(o["cor_time"][:])
        assert o.dt == DT
        zc = lerp(recs, START)["zeta"].copy()
        worst, steps = 0.0, 0
        for r in range(len(ct) - 1):
            n0, n1 = (
                round((ct[r] - START) / DT),
                round((ct[r + 1] - START) / DT),
            )
            cor = {
                n: np.array(o[n][r])
                for n in (
                    "du_cor0",
                    "du_cor1",
                    "du_cor2",
                    "dv_cor0",
                    "dv_cor1",
                    "dv_cor2",
                )
            }
            M = n1 - n0
            for i in range(M):
                tn, tp = START + (n0 + i) * DT, START + (n0 + i + 1) * DT
                du0, dv0 = flux_of(lerp(recs, tn), g, mode)
                du1, dv1 = flux_of(lerp(recs, tp), g, mode)
                du, dv = (
                    0.5 * (du0 + du1),
                    0.5 * (dv0 + dv1),
                )  # trapezoid of the two levels
                if rivers is not None:
                    du, dv = rivers.apply(
                        du, dv, tn + 0.5 * DT
                    )  # river faces: the flux at the midpoint
                s = (i + 0.5) / M
                du = du + cor["du_cor0"] + s * (cor["du_cor1"] + s * cor["du_cor2"])
                dv = dv + cor["dv_cor0"] + s * (cor["dv_cor1"] + s * cor["dv_cor2"])
                div = du[1:-1, 1:] - du[1:-1, :-1] + dv[1:, 1:-1] - dv[:-1, 1:-1]
                zc[1:-1, 1:-1] += -DT * g["pm"][1:-1, 1:-1] * g["pn"][1:-1, 1:-1] * div
                if sw is not None:
                    zc[1:-1, 1:-1] += DT * sw(tn + 0.5 * DT)[1:-1, 1:-1]
                zc = np.where(m, zc, 0.0)
                saved = lerp(recs, tp)["zeta"]
                worst = max(worst, float(np.abs(zc - saved)[unk].max()))
                steps += 1
    assert steps == (nsteps or 48)
    return worst


def swflx_records(times):
    return np.asarray(times, float), np.array([synth_sw(t) for t in times])


def make_sw(tt, F):
    """swflx(t): piecewise linear in t between the records, np.interp point by point"""

    def sw(t):
        x = float(
            np.interp(t, tt, np.arange(len(tt)))
        )  # the (fractional) record index of time t
        k = min(int(x), len(tt) - 2)
        return (1 - (x - k)) * F[k] + (x - k) * F[k + 1]

    return sw


@pytest.mark.parametrize(
    "mode,river,with_sw",
    [
        ("u", False, False),
        ("ubar", False, False),
        ("u", True, True),
        ("ubar", True, True),
    ],
)
def test_the_carried_zeta_follows_the_saved_one_in_an_independent_replay(
    tmp_path, mode, river, with_sw
):
    out = tmp_path / "cor.nc"
    extra = ["--start", START, "--end", END, "--cadence", "6h", "--flux-from", mode]
    tt = START - 1800.0 + 2700.0 * np.arange(18)  # the swflx records: 45 min, unaligned
    sw = None
    if with_sw:
        extra += ["--swflx-from", write_swflx(tmp_path / "sw.nc", tt)]
        sw = make_sw(*swflx_records(tt))
    rivers = Rivers.from_file(RIVER, Grid.from_file(GRID)) if river else None
    flux_cli.main(
        cli(out, THREE_FILES, *extra, river=RIVER if river else None, flux_from=None)
    )
    err = carry(out, mode, rivers, sw)
    assert err <= 1e-10
    # the check can fail: one face of the file changed by 1e3 m3/s is seen
    g = Grid.from_file(GRID)
    j, i = np.argwhere(g.unk)[300]
    bad = tmp_path / "bad.nc"
    bad.write_bytes(out.read_bytes())
    with nc.Dataset(bad, "a") as o:
        o["du_cor1"][1, j, i] += 1e3
    assert carry(bad, mode, rivers, sw) > 1e-4
    if with_sw:  # and so is a driver without the swflx
        assert carry(out, mode, rivers, None) > 1e-4
