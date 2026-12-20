"""The horizontal grid and the vertical (sigma) coordinate of the saved physics (README, driver step 1)."""

from __future__ import annotations

from typing import TYPE_CHECKING, Any, Self

import netCDF4 as nc
import numpy as np

if TYPE_CHECKING:
    import os


class Grid:
    """h, pm, pn, mask_rho on the rho points, and the face geometry the driver and the Poisson problem use."""

    def __init__(
        self,
        h: np.ndarray,
        pm: np.ndarray,
        pn: np.ndarray,
        mask: np.ndarray,
        attrs: dict[str, Any] | None = None,
    ) -> None:
        self.h = np.asarray(h, float)
        self.pm = np.asarray(pm, float)
        self.pn = np.asarray(pn, float)
        self.m = (np.asarray(mask) > 0).astype(float)
        self.attrs = dict(attrs or {})
        h, m, pm, pn = self.h, self.m, self.pm, self.pn
        self.dn_u = 2.0 / (pn[:, 1:] + pn[:, :-1])
        self.dm_v = 2.0 / (pm[1:, :] + pm[:-1, :])
        self.area = np.where(m > 0, 1.0 / (pm * pn), 0.0)
        inner = np.zeros(h.shape, bool)
        inner[1:-1, 1:-1] = True
        self.unk = inner & (m > 0)  # interior wet cells: the Poisson unknowns
        # a face is wet when both of its cells are; a wet face to a ghost cell on the edge is a Dirichlet face
        mu = m[:, 1:] * m[:, :-1]
        mv = m[1:, :] * m[:-1, :]
        self.wet_u, self.wet_v = mu > 0, mv > 0
        self.hface_u, self.hface_v = (
            0.5 * (h[:, 1:] + h[:, :-1]),
            0.5 * (h[1:, :] + h[:-1, :]),
        )
        self.pm_u, self.pn_v = (
            0.5 * (pm[:, 1:] + pm[:, :-1]),
            0.5 * (pn[1:, :] + pn[:-1, :]),
        )
        self.wu = mu * self.hface_u * self.dn_u * self.pm_u
        self.wv = mv * self.hface_v * self.dm_v * self.pn_v

    def courant_factors(self, dt: float) -> list[np.ndarray]:
        """(fu, fv): |correction flux| * f is the Courant number dt*|c|/(h_face*width)/dx of the correction's velocity,
        on wet faces of positive depth (0 elsewhere).
        """
        out = []
        for wet, hf, width, p in (
            (self.wet_u, self.hface_u, self.dn_u, self.pm_u),
            (self.wet_v, self.hface_v, self.dm_v, self.pn_v),
        ):
            area = hf * width
            out.append(
                np.where(wet & (area > 0), dt * p / np.where(area > 0, area, 1.0), 0.0)
            )
        return out

    @classmethod
    def from_file(cls, path: str | os.PathLike[str]) -> Self:
        with nc.Dataset(path) as g:
            g.set_auto_mask(False)
            attrs = {a: g.getncattr(a) for a in g.ncattrs()}
            for v in ("h", "pm", "pn", "mask_rho"):
                if v not in g.variables:
                    raise ValueError(f"{path}: grid file has no variable {v!r}")
            arrays = {v: np.asarray(g[v][:]) for v in ("h", "pm", "pn", "mask_rho")}
        for v, a in arrays.items():
            if a.ndim != 2:
                raise ValueError(
                    f"{path}: grid variable {v!r} has shape {a.shape}, it must be 2-D (eta_rho, xi_rho)"
                )
            if a.shape != arrays["h"].shape:
                raise ValueError(
                    f"{path}: grid variable {v!r} has shape {a.shape} but 'h' has {arrays['h'].shape}"
                )
        return cls(arrays["h"], arrays["pm"], arrays["pn"], arrays["mask_rho"], attrs)

    def div(self, fu: np.ndarray, fv: np.ndarray) -> np.ndarray:
        """Sum of outflow through the faces of every rho cell (m3/s); valid on interior cells."""
        d = np.zeros(self.h.shape)
        d[:, 1:-1] += fu[:, 1:] - fu[:, :-1]
        d[1:-1, :] += fv[1:, :] - fv[:-1, :]
        return d

    def driver_flux(
        self,
        z: np.ndarray,
        Ap: np.ndarray,
        Am: np.ndarray,
        Bp: np.ndarray,
        Bm: np.ndarray,
    ) -> tuple[np.ndarray, np.ndarray]:
        """The driver's DU, DV (m3/s) from zeta and the sigma-weighted vertical sums of u, v (README step 1):
        DU_i = 0.5*dn_u*(P_i*Ap + P_i-1*Am), P = zeta + h.
        """
        P = z + self.h
        return (
            0.5 * self.dn_u * (P[:, 1:] * Ap + P[:, :-1] * Am),
            0.5 * self.dm_v * (P[1:, :] * Bp + P[:-1, :] * Bm),
        )

    def edge_faces(self, side: str) -> tuple[str, tuple[slice | int, slice | int]]:
        """('u' or 'v', index) of the faces on the domain edge of side W, E, S or N."""
        faces: dict[str, tuple[str, tuple[slice | int, slice | int]]] = {
            "W": ("u", (slice(None), 0)),
            "E": ("u", (slice(None), -1)),
            "S": ("v", (0, slice(None))),
            "N": ("v", (-1, slice(None))),
        }
        return faces[side]


def csf(sc: float, ts: float, tb: float) -> float:
    """set_scoord_mod.F90 CSF."""
    csrf = (1.0 - np.cosh(ts * sc)) / (np.cosh(ts) - 1.0) if ts > 0 else -(sc**2)
    return (np.exp(tb * csrf) - 1.0) / (1.0 - np.exp(-tb)) if tb > 0 else csrf


class Vertical:
    """Vtransform 2: Hz(k) = (zeta + h)*sig(k), sig(k) = g(k) - g(k-1), g(k) = (hc*(k-N)/N + Cs_w(k)*h)/(h + hc)."""

    def __init__(self, hc: float, theta_s: float, theta_b: float, nz: int) -> None:
        self.hc, self.theta_s, self.theta_b, self.nz = (
            float(hc),
            float(theta_s),
            float(theta_b),
            int(nz),
        )
        ds = 1.0 / nz
        self.ds = ds
        self.cs_w = np.array(
            [-1.0]
            + [csf(ds * (k - nz), self.theta_s, self.theta_b) for k in range(1, nz)]
            + [0.0]
        )

    def _g(self, h: np.ndarray, kw: int) -> np.ndarray:
        if kw == 0:
            return np.full(h.shape, -1.0)  # g(0) = -1 exactly
        return (self.hc * self.ds * (kw - self.nz) + self.cs_w[kw] * h) / (h + self.hc)

    def sig(self, h: np.ndarray, k0: int, k1: int) -> np.ndarray:
        """Sig of the rho levels k0..k1-1 (0-based), shape (k1 - k0, ny, nx), float64, from h; built level by level
        so the full (nz + 1, ny, nx) array never exists.
        """
        out = np.empty((k1 - k0, *h.shape))
        low = self._g(h, k0)
        for i, kw in enumerate(range(k0 + 1, k1 + 1)):
            high = self._g(h, kw)
            np.subtract(high, low, out=out[i])
            low = high
        return out

    def check_cs_w(self, attr: Any, where: str) -> None:
        """A ROMS history file's global attribute Cs_w must equal the Cs_w recomputed from hc, theta_s, theta_b."""
        attr = np.atleast_1d(np.asarray(attr, float))
        if attr.shape != self.cs_w.shape:
            raise ValueError(
                f"{where}: global Cs_w has {attr.size} values, the vertical coordinate here has "
                f"{self.cs_w.size} (N = {self.nz})"
            )
        diff = float(np.abs(attr - self.cs_w).max())
        if diff > 1e-6:
            raise ValueError(
                f"{where}: global Cs_w differs from the Cs_w of hc={self.hc}, theta_s={self.theta_s}, "
                f"theta_b={self.theta_b} by {diff:.3g}; the grid and the physics disagree on the vertical "
                f"coordinate (use --hc/--theta-s/--theta-b)"
            )


def vertical_param(
    name: str,
    override: float | None,
    grid_attrs: dict[str, Any],
    phys_attrs: dict[str, Any],
) -> tuple[float, str]:
    """hc, theta_s or theta_b: the command line, else the grid file's global attribute, else the first physics file's."""
    for value, source in (
        (override, "command line"),
        (grid_attrs.get(name), "grid file"),
        (phys_attrs.get(name), "physics file"),
    ):
        if value is not None:
            return float(np.asarray(value).ravel()[0]), source
    raise ValueError(
        f"vertical coordinate: {name} is in neither the grid file nor the physics file attributes; "
        f"give --{name.replace('_', '-')}"
    )
