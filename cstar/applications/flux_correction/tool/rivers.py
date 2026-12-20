"""Rivers as the driver sees them: faces, signed fractions, and the river volume in time (README, driver step 2)."""

from __future__ import annotations

from typing import TYPE_CHECKING, Self

import netCDF4 as nc
import numpy as np

from cstar.applications.flux_correction.tool import log
from cstar.applications.flux_correction.tool.timeaxis import unit_seconds

if TYPE_CHECKING:
    from cstar.applications.flux_correction.tool.grid import Grid


class Rivers:
    """river_frc.F90: faces, signed fractions and the river of every river face; river volume in time.
    The volume is linear in time between the records; with a cycle_length attribute on river_time it is periodic
    (ROMS find_new_record_cycle): the nodes are tim(k) + n*L for every integer n and tim(1) follows tim(R) + ... - L.
    """

    def __init__(
        self,
        uf: dict[tuple[int, int], tuple[int, float]] | None = None,
        vf: dict[tuple[int, int], tuple[int, float]] | None = None,
        t: np.ndarray | None = None,
        vol: np.ndarray | None = None,
        cycle: float | None = None,
        path: str = "none",
    ) -> None:
        self.path = path
        uf, vf = uf or {}, vf or {}
        self.u = (
            np.array([k[0] for k in uf], int),
            np.array([k[1] for k in uf], int),
            np.array([v[0] - 1 for v in uf.values()], int),
            np.array([v[1] for v in uf.values()]),
        )
        self.v = (
            np.array([k[0] for k in vf], int),
            np.array([k[1] for k in vf], int),
            np.array([v[0] - 1 for v in vf.values()], int),
            np.array([v[1] for v in vf.values()]),
        )
        self.t = np.zeros(0) if t is None else np.asarray(t, float)  # seconds
        self.vol = (
            np.zeros((0, 0)) if vol is None else np.asarray(vol, float)
        )  # (time, nriver)
        self.cycle = cycle  # seconds or None

    @classmethod
    def empty(cls) -> Self:
        return cls()

    @classmethod
    def from_file(cls, path: str, grid: Grid) -> Self:
        with nc.Dataset(path) as d:
            d.set_auto_mask(False)
            for name in ("river_index", "river_fraction", "river_volume", "river_time"):
                if name not in d.variables:
                    raise ValueError(f"{path}: the river file has no variable {name!r}")
            ridx = d["river_index"][:].astype(float)
            rfrc = d["river_fraction"][:].astype(float)
            tv = d["river_time"]
            if "units" in tv.ncattrs():
                units = tv.getncattr("units")
            else:
                units = "days"
                log(
                    f"rivers: river_time of {path} has no units attribute; taken as days (the ROMS river file convention)"
                )
            scale = unit_seconds(units, f"{path}:river_time")
            t = np.asarray(tv[:], float) * scale
            cycle = (
                float(tv.getncattr("cycle_length")) * scale
                if "cycle_length" in tv.ncattrs()
                else None
            )
            vol = np.asarray(d["river_volume"][:], float)
        if ridx.shape != grid.h.shape:
            raise ValueError(
                f"{path}: river_index is {ridx.shape}, the grid is {grid.h.shape}"
            )
        if not np.isfinite(vol).all():
            raise ValueError(f"{path}: river_volume holds non-finite values")
        if len(t) < 1 or np.any(np.diff(t) <= 0):
            raise ValueError(f"{path}: river_time must be non-empty and increasing")
        if cycle is not None and not t[-1] - t[0] < cycle:
            raise ValueError(
                f"{path}: cycle_length {cycle} s is not longer than the river_time span {t[-1] - t[0]} s"
            )
        m = np.pad(grid.m, 1)  # neighbours beyond the edge: land
        uf, vf = {}, {}
        for j, i in zip(*np.nonzero(rfrc > 0)):
            r = int(ridx[j, i])  # 1-based river number
            faces = int(m[j + 1, i] + m[j + 1, i + 2] + m[j, i + 1] + m[j + 2, i + 1])
            if faces == 0:
                raise ValueError(
                    f"{path}: river cell (eta {j}, xi {i}) has no wet neighbour"
                )
            # as calc_river_flux / offline_river_du: flx = -+rfrc/faces + 10*ridx, then the driver uses
            # flx - 10*nint(flx/10) (same rounding)
            fm = -(rfrc[j, i]) / faces + float(10 * r)
            fp = (rfrc[j, i]) / faces + float(10 * r)
            fm = fm - float(10 * int(np.rint(fm / 10)))
            fp = fp - float(10 * int(np.rint(fp / 10)))
            if m[j + 1, i] > 0:
                uf[(j, i - 1)] = (r, fm)  # west face: flow toward -x
            if m[j + 1, i + 2] > 0:
                uf[(j, i)] = (r, fp)
            if m[j, i + 1] > 0:
                vf[(j - 1, i)] = (r, fm)
            if m[j + 2, i + 1] > 0:
                vf[(j, i)] = (r, fp)
        if vol.shape[1] < max(
            [v[0] for v in list(uf.values()) + list(vf.values())], default=0
        ):
            raise ValueError(
                f"{path}: river_volume has {vol.shape[1]} rivers, river_index goes higher"
            )
        log(
            f"rivers: {int((rfrc > 0).sum())} cells, {len(uf)} u faces, {len(vf)} v faces, {len(t)} records, "
            f"{f'cyclic, cycle {cycle:g} s' if cycle is not None else 'not cyclic'}"
        )
        return cls(uf, vf, t, vol, cycle, path)

    @property
    def active(self) -> bool:
        return len(self.t) > 0

    def check_covers(self, start: float, end: float, tol: float) -> None:
        if (
            self.active
            and self.cycle is None
            and (self.t[0] > start + tol or self.t[-1] < end - tol)
        ):
            raise ValueError(
                f"{self.path}: river_time {self.t[0]}..{self.t[-1]} s does not cover the run "
                f"{start}..{end} s and the file has no cycle_length"
            )

    def breakpoints(self, start: float, end: float) -> list[tuple[float, str, str]]:
        """(time, label, 'river') of the river record nodes with start <= t <= end."""
        if not self.active:
            return []
        if self.cycle is None:
            return [
                (t, f"river record {k} of {self.path}", "river")
                for k, t in enumerate(self.t)
                if start <= t <= end
            ]
        out = []
        for k, t in enumerate(self.t):
            for n in range(
                int(np.ceil((start - t) / self.cycle)),
                int(np.floor((end - t) / self.cycle)) + 1,
            ):
                out.append(
                    (
                        t + n * self.cycle,
                        f"river record {k} (cycle {n}) of {self.path}",
                        "river",
                    )
                )
        return out

    def volume(self, t: float) -> np.ndarray:
        """River volume flux (m3/s) of every river at time t (seconds)."""
        if not self.active:
            return np.zeros(0)
        tim, vol = self.t, self.vol
        if self.cycle is None:
            k = min(
                max(int(np.searchsorted(tim, t, side="right")) - 1, 0),
                max(len(tim) - 2, 0),
            )
            if len(tim) == 1:
                return vol[0].copy()
            w = (t - tim[k]) / (tim[k + 1] - tim[k])
            return (1 - w) * vol[k] + w * vol[k + 1]
        rel = tim - tim[0]
        tau = t - tim[0]
        tau = max(tau - np.floor(tau / self.cycle) * self.cycle, 0.0)
        k = int(np.searchsorted(rel, tau, side="right")) - 1
        if (
            k == len(tim) - 1
        ):  # after the last record: toward the first of the next cycle
            lo, hi, vlo, vhi = rel[k], self.cycle, vol[k], vol[0]
        else:
            lo, hi, vlo, vhi = rel[k], rel[k + 1], vol[k], vol[k + 1]
        w = (tau - lo) / (hi - lo)
        return (1 - w) * vlo + w * vhi

    def apply(
        self, fu: np.ndarray, fv: np.ndarray, t: float
    ) -> tuple[np.ndarray, np.ndarray]:
        """Set the river faces of the face fields to the river flux at time t (copies)."""
        fu, fv = fu.copy(), fv.copy()
        if self.active:
            q = self.volume(t)
            j, i, r, f = self.u
            fu[j, i] = q[r] * f
            j, i, r, f = self.v
            fv[j, i] = q[r] * f
        return fu, fv

    def set_coeffs(
        self, Fu: list[np.ndarray], Fv: list[np.ndarray], ts: float, te: float
    ) -> None:
        """In place: river faces of the coefficient fields F0 + F1 s + F2 s^2 = river flux, linear from ts to te."""
        if not self.active:
            return
        qs, qe = self.volume(ts), self.volume(te)
        for F, (j, i, r, f) in ((Fu, self.u), (Fv, self.v)):
            F[0][j, i] = qs[r] * f
            F[1][j, i] = (qe[r] - qs[r]) * f
            F[2][j, i] = 0.0
