"""The correction coefficients of every sub-interval, the output file, and the replay of the driver's carry steps.

Notation (README): per sub-interval [ts, te] inside the physics interval [tA, tB] (T = tB - tA, tau = te - ts,
alpha = (ts - tA)/T, beta = tau/T, dz = zeta_B - zeta_A, area = 1/(pm*pn)), s = (m + 1/2)/M for the m-th of M steps.
"""

from __future__ import annotations

import json
import os
from typing import TYPE_CHECKING, Any

import netCDF4 as nc
import numpy as np

from cstar.applications.flux_correction.tool import log, sides
from cstar.applications.flux_correction.tool.poisson import Poisson, face_weights
from cstar.applications.flux_correction.tool.timeaxis import Plan, step_index

if TYPE_CHECKING:
    from collections.abc import Callable, Sequence

    from cstar.applications.flux_correction.tool.config import Setup
    from cstar.applications.flux_correction.tool.grid import Grid
    from cstar.applications.flux_correction.tool.rivers import Rivers
    from cstar.applications.flux_correction.tool.series import (
        NoSwflx,
        PhysicsReader,
        Reduced,
        SwflxSeries,
    )

NCOEF = 3
Quad = tuple[np.ndarray, np.ndarray, np.ndarray]


def quad(
    g: Grid, a: Reduced, b: Reduced
) -> list[tuple[np.ndarray, np.ndarray, np.ndarray]]:
    """DU, DV over the record interval a..b as Q0 + Q1 s + Q2 s^2 (s = 0 at a, 1 at b); exact: DU is quadratic in time."""
    Pa = a.z + g.h
    dP = b.z - a.z
    out = []
    for (Xp, Xm, Yp, Ym), sp, sm, dd in (
        (
            (a.Ap, a.Am, b.Ap, b.Am),
            (slice(None), slice(1, None)),
            (slice(None), slice(None, -1)),
            g.dn_u,
        ),
        (
            (a.Bp, a.Bm, b.Bp, b.Bm),
            (slice(1, None), slice(None)),
            (slice(None, -1), slice(None)),
            g.dm_v,
        ),
    ):
        dXp, dXm = Yp - Xp, Ym - Xm
        q0 = 0.5 * dd * (Pa[sp] * Xp + Pa[sm] * Xm)
        q1 = 0.5 * dd * (Pa[sp] * dXp + dP[sp] * Xp + Pa[sm] * dXm + dP[sm] * Xm)
        q2 = 0.5 * dd * (dP[sp] * dXp + dP[sm] * dXm)
        out.append((q0, q1, q2))
    return out


def du_at(g: Grid, a: Reduced, b: Reduced, s: float) -> tuple[np.ndarray, np.ndarray]:
    """The driver's DU, DV at the fraction s between records a and b (direct, for the replay)."""

    def lerp(x: np.ndarray, y: np.ndarray) -> np.ndarray:
        return x + s * (y - x)

    return g.driver_flux(
        lerp(a.z, b.z),
        lerp(a.Ap, b.Ap),
        lerp(a.Am, b.Am),
        lerp(a.Bp, b.Bp),
        lerp(a.Bm, b.Bm),
    )


def flux_polynomial(
    q: tuple[np.ndarray, np.ndarray, np.ndarray], al: float, be: float, M: int
) -> list[np.ndarray]:
    """F0 + F1 s + F2 s^2 of one face family: the driver's du_h (trapezoid of DU at the two ends of the step, which
    adds F2/(2M)^2 to the quadratic's value at the step midpoint) over a sub-interval of M steps.
    """
    q0, q1, q2 = q
    c0 = q0 + al * q1 + al * al * q2
    c1 = be * (q1 + 2 * al * q2)
    c2 = be * be * q2
    return [c0 + c2 / (2.0 * M) ** 2, c1, c2]


def sub_rhs(
    g: Grid,
    rivers: Rivers,
    A: Reduced,
    B: Reduced,
    q: list[tuple[np.ndarray, np.ndarray, np.ndarray]],
    swflx: SwflxSeries | NoSwflx,
    ts: float,
    te: float,
    M: int,
) -> tuple[list[np.ndarray], np.ndarray]:
    """The right-hand sides div(c_k) of the three coefficients (README: div(c0) = -div(F0) - area*(dz/T - sw0),
    div(c1) = -div(F1) + area*sw1, div(c2) = -div(F2)) and, on the interior wet cells, the surface change (m) the
    carried zeta would miss over the sub-interval without the correction.
    """
    T, tau = B.t - A.t, te - ts
    al, be = (ts - A.t) / T, tau / T
    Fu = flux_polynomial(q[0], al, be, M)
    Fv = flux_polynomial(q[1], al, be, M)
    rivers.set_coeffs(Fu, Fv, ts, te)
    D = [g.div(Fu[k], Fv[k]) for k in range(NCOEF)]
    dz = B.z - A.z
    sw0 = swflx.at(
        ts
    )  # P - E at both ends of the sub-interval, from the swflx series' own records
    sw1 = swflx.at(te) - sw0
    rhs = [-D[0] - g.area * (dz / T - sw0), -D[1] + g.area * sw1, -D[2]]
    # mean over the M step midpoints: <s> = 1/2, <s^2> = 1/3 - 1/(12 M^2); the saved change is be*dz
    s2 = 1.0 / 3 - 1.0 / (12.0 * M * M)
    miss = (
        tau * (-g.pm * g.pn * (D[0] + 0.5 * D[1] + s2 * D[2]) + sw0 + 0.5 * sw1)
        - be * dz
    )
    return rhs, miss[g.unk]


class CorrectionWriter:
    """CDF-5 file as offline_frc.F90 reads it (README, Output)."""

    def __init__(self, path: str, grid: Grid, dt: float, attrs: dict[str, Any]) -> None:
        Ny, Nx = grid.h.shape
        self.shape = {"u": (Ny, Nx - 1), "v": (Ny - 1, Nx)}
        self.o = nc.Dataset(path, "w", format="NETCDF3_64BIT_DATA")
        self.o.set_fill_off()
        for n, length in (
            ("xi_rho", Nx),
            ("xi_u", Nx - 1),
            ("eta_rho", Ny),
            ("eta_v", Ny - 1),
        ):
            self.o.createDimension(n, length)
        self.o.createDimension("cor_time", None)
        self.t = self.o.createVariable("cor_time", "f8", ("cor_time",))
        self.t.units = "second"
        self.t.long_name = (
            "start of the correction interval, seconds on the time axis of the physics time variable "
            "(its epoch, not necessarily 2000-01-01); the last record closes the last interval"
        )
        self.V = {}
        for k in range(NCOEF):
            for name, dims in (
                (f"du_cor{k}", ("cor_time", "eta_rho", "xi_u")),
                (f"dv_cor{k}", ("cor_time", "eta_v", "xi_rho")),
            ):
                v = self.o.createVariable(name, "f8", dims)
                v.units = "meter3 second-1"
                v.long_name = f"barotropic flux correction, coefficient of s**{k}"
                self.V[name] = v
        self.o.dt = float(dt)
        for key, val in attrs.items():
            setattr(self.o, key, val)
        self.rec = 0

    def write(self, t: float, coeffs: Sequence[tuple[np.ndarray, np.ndarray]]) -> None:
        """coeffs: [(cu, cv)] for the three coefficients."""
        for k, (cu, cv) in enumerate(coeffs):
            self.V[f"du_cor{k}"][self.rec] = cu
            self.V[f"dv_cor{k}"][self.rec] = cv
        self.t[self.rec] = t
        self.rec += 1

    def close(self, t_end: float) -> int:
        """The closing all-zero record at the run end; closes the file."""
        self.write(
            t_end, [(np.zeros(self.shape["u"]), np.zeros(self.shape["v"]))] * NCOEF
        )
        self.o.close()
        return self.rec

    def abort(self) -> None:
        """Close the file if it is still open (after a failure)."""
        if self.o.isopen():
            self.o.close()


class RecordCache:
    """at most two physics records resident: the pair that brackets the current physics interval."""

    def __init__(
        self,
        reader: PhysicsReader,
        plan: Plan,
        check: Callable[[Reduced], None] | None = None,
    ) -> None:
        self.reader, self.plan, self.check = reader, plan, check
        self.held: dict[int, Reduced] = {}

    def pair(self, a: int) -> tuple[Reduced, Reduced]:
        for idx in [i for i in self.held if i not in (a, a + 1)]:
            del self.held[idx]
        for idx in (a, a + 1):
            if idx not in self.held:
                r = self.reader.read(self.plan.used[idx])
                if self.check is not None:
                    self.check(r)
                self.held[idx] = r
        return self.held[a], self.held[a + 1]


def courant(C: Sequence[Sequence[np.ndarray]], factors: Sequence[np.ndarray]) -> float:
    """Largest Courant number of the correction flow c(s) = c0 + c1 s + c2 s^2 at s = 0, 1/2, 1 (factors from
    Grid.courant_factors).
    """
    worst = 0.0
    for s in (0.0, 0.5, 1.0):
        for k, f in enumerate(factors):
            c = C[0][k] + s * (C[1][k] + s * C[2][k])
            worst = max(worst, float(np.max(np.abs(c) * f)))
    return worst


def build(setup: Setup, check: bool = False) -> dict[str, Any]:
    """Write the correction file of `setup` (config.Setup); returns the stats dict (the json is written by the caller).

    The file is written as OUT.partial and renamed to OUT only after the closing record is written, the file is closed
    and, with check, the replay has run; a failure removes the .partial and leaves OUT alone.
    """
    g, plan, rivers, dt = setup.grid, setup.plan, setup.rivers, setup.dt
    cache = RecordCache(
        setup.reader,
        plan,
        check=lambda r: sides.check_closed(
            g, r, setup.open_sides, f"{r.path} record {r.k}"
        ),
    )
    cache.pair(
        plan.subs[0].a
    )  # the first records, checked before the operator is built
    S = Poisson(g, *face_weights(g, setup.open_sides, rivers))
    cfac = g.courant_factors(dt)
    partial = setup.out + ".partial"
    writer = CorrectionWriter(partial, g, dt, setup.meta)
    stats = dict(setup.summary, intervals=[], solve_resid_max=0.0, cor_courant_max=0.0)
    cur_a: int | None = None
    q: list[Quad] = []
    done = False
    try:
        for sub in plan.subs:
            A, B = cache.pair(sub.a)
            if cur_a != sub.a:
                q, cur_a = quad(g, A, B), sub.a
            ts, te, M = plan.time(sub.n0), plan.time(sub.n1), sub.steps
            tau = te - ts
            rhs, miss = sub_rhs(g, rivers, A, B, q, setup.swflx, ts, te, M)
            tol = (
                1e-12 * g.area[g.unk] / tau / 3.0
            )  # each coefficient's residual: < 1e-12/3 m over the interval
            C, res, nit = S.solve_flux(rhs, tol)
            writer.write(ts, C)
            cour = courant(C, cfac)
            row = {
                "t0": ts,
                "t1": te,
                "steps": M,
                "mismatch_rms_m": float(np.sqrt((miss**2).mean())),
                "mismatch_max_m": float(np.abs(miss).max()),
                "solve_resid": res,
                "refine": nit,
                "cor_courant_max": cour,
            }
            stats["intervals"].append(row)
            stats["solve_resid_max"] = max(stats["solve_resid_max"], res)
            stats["cor_courant_max"] = max(stats["cor_courant_max"], cour)
            log(
                f"interval {ts:.0f}-{te:.0f} M={M} mismatch rms {row['mismatch_rms_m']:.3e} max {row['mismatch_max_m']:.3e} m"
                f" resid/tol {res:.2e} (refine {nit}) correction Courant {cour:.2e}"
            )
        stats["records"] = writer.close(plan.end)
        stats["mismatch_max_m"] = max(r["mismatch_max_m"] for r in stats["intervals"])
        if check:
            stats["check"] = replay(partial, setup)
        os.replace(partial, setup.out)
        done = True
    finally:
        writer.abort()
        if not done and os.path.exists(partial):
            os.remove(partial)
    stats["output_bytes"] = os.path.getsize(setup.out)
    if stats["solve_resid_max"] > 1.0:
        log(
            f"WARNING: the Poisson solve reached only {stats['solve_resid_max']:.2e} x the 1e-12 m tolerance"
        )
    over = [r for r in stats["intervals"] if r["cor_courant_max"] > 1.0]
    if over:
        log(
            f"WARNING: the correction's velocity exceeds one grid cell per step (Courant number above 1) in {len(over)} of "
            f"{len(stats['intervals'])} intervals, up to {stats['cor_courant_max']:.2f}, first in the interval from "
            f"t = {over[0]['t0']:.0f} s: the offline run is unlikely to stay stable there"
        )
    return stats


def replay(cor_path: str, setup: Setup, driver_swflx: bool = True) -> dict[str, float]:
    """Replay the driver's carry steps in 2-D with the correction FILE and compare the carried zeta with the saved zeta
    interpolated linearly in time: DU from the interpolated fields at t_n and t_n+1, trapezoid, river faces at the
    step midpoint, + c(s), zeta(n+1) = zeta(n) - dt*pm*pn*div(du_h) + dt*sw(n+1/2), sw read from the swflx series at the step
    midpoint.  driver_swflx False: the driver adds no swflx (the replay of a correction made without it).  Returns
    max |zeta_carried - zeta_saved_interp| (m) at the physics record times ('dz_rec') and after every step ('dz_all').
    """
    g, plan, rivers, dt = setup.grid, setup.plan, setup.rivers, setup.dt
    pmpn = g.pm * g.pn
    cache = RecordCache(setup.reader, plan)
    dz_rec = dz_all = 0.0
    zc = None
    with nc.Dataset(cor_path) as o:
        o.set_auto_mask(False)
        ct = o["cor_time"][:]
        if o.dt != dt:
            raise ValueError(
                f"{cor_path}: dt attribute {o.dt} differs from the run dt {dt}"
            )
        for r in range(len(ct) - 1):
            n0, n1 = (step_index(t, plan.start, dt, 1e-6 * dt) for t in ct[r : r + 2])
            if n0 is None or n1 is None or n1 <= n0:
                raise ValueError(
                    f"{cor_path}: cor_time records {r}, {r + 1} ({ct[r]}, {ct[r + 1]}) are not whole steps"
                )
            ts, M = plan.time(n0), n1 - n0
            A, B = cache.pair(plan.bracket(ts))
            T = B.t - A.t
            Cu = [o[f"du_cor{k}"][r] for k in range(NCOEF)]
            Cv = [o[f"dv_cor{k}"][r] for k in range(NCOEF)]
            if zc is None:
                zc = A.z + (ts - A.t) / T * (B.z - A.z)
            un, vn = du_at(g, A, B, (ts - A.t) / T)
            for m in range(M):
                tn = plan.time(n0 + m)
                tp, tm = plan.time(n0 + m + 1), tn + 0.5 * dt
                up, vp = du_at(g, A, B, (tp - A.t) / T)
                uh, vh = rivers.apply(0.5 * (un + up), 0.5 * (vn + vp), tm)
                s = (m + 0.5) / M
                cu = Cu[0] + s * (Cu[1] + s * Cu[2])
                cv = Cv[0] + s * (Cv[1] + s * Cv[2])
                sw = setup.swflx.at(tm) if driver_swflx else 0.0
                zc = (zc - dt * pmpn * g.div(uh + cu, vh + cv) + dt * sw) * g.m
                err = float(
                    np.abs(zc - (A.z + (tp - A.t) / T * (B.z - A.z)))[g.unk].max()
                )
                dz_all = max(dz_all, err)
                un, vn = up, vp
            if abs(plan.time(n1) - B.t) <= plan.tol:
                dz_rec = max(dz_rec, err)
    return {"dz_rec": dz_rec, "dz_all": dz_all}


def write_json(setup: Setup, stats: dict[str, Any]) -> str:
    path = os.path.splitext(setup.out)[0] + ".json"
    with open(path, "w") as f:
        json.dump(stats, f, indent=1, default=float)
    return path
