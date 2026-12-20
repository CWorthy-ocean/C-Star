"""The Poisson problem of the correction (README, 'The correction makes the carried zeta follow ...').

Each coefficient c_k is a potential flow c = w*grad(phi), w = h_face*dn/dm, with div(c) = rhs on the interior wet cells,
phi = 0 on the wet ghost cells of the open sides, and no flux through land, river or closed-side faces.
"""

from __future__ import annotations

import time
from typing import TYPE_CHECKING

import numpy as np
from scipy.sparse import coo_matrix
from scipy.sparse.linalg import splu

from cstar.applications.flux_correction.tool import log
from cstar.applications.flux_correction.tool.sides import SIDES

if TYPE_CHECKING:
    from collections.abc import Sequence

    from cstar.applications.flux_correction.tool.grid import Grid
    from cstar.applications.flux_correction.tool.rivers import Rivers


def face_weights(
    grid: Grid, open_sides: frozenset[str], rivers: Rivers
) -> tuple[np.ndarray, np.ndarray]:
    """The face weights w of the Poisson operator: 0 on closed-side faces and river faces."""
    wu, wv = grid.wu.copy(), grid.wv.copy()
    for side in SIDES:
        if side not in open_sides:
            kind, idx = grid.edge_faces(side)
            (wu if kind == "u" else wv)[idx] = 0.0
    if rivers.active:
        j, i = rivers.u[:2]
        wu[j, i] = 0.0
        j, i = rivers.v[:2]
        wv[j, i] = 0.0
    return wu, wv


class Poisson:
    """L phi = div(w grad phi) on the unknowns, phi = 0 on wet ghost cells, factorized once."""

    def __init__(self, grid: Grid, wu: np.ndarray, wv: np.ndarray) -> None:
        self.G = grid
        self.wu, self.wv = wu, wv
        idx = -np.ones(grid.h.shape, np.int64)
        jj, ii = np.nonzero(grid.unk)
        idx[jj, ii] = np.arange(len(jj))
        self.J, self.I = jj, ii
        n = len(jj)
        rows, cols, vals = [], [], []
        diag = np.zeros(n)
        dirichlet = 0
        for w, a, b in ((wu, idx[:, :-1], idx[:, 1:]), (wv, idx[:-1, :], idx[1:, :])):
            act = w > 0
            aa, bb, ww = a[act], b[act], w[act]
            for p, q in (
                (aa, bb),
                (bb, aa),
            ):  # each side that is an unknown loses w on its diagonal
                ok = p >= 0
                np.add.at(diag, p[ok], -ww[ok])
            dirichlet += int(((aa >= 0) != (bb >= 0)).sum())
            both = (aa >= 0) & (bb >= 0)
            rows += [aa[both], bb[both]]
            cols += [bb[both], aa[both]]
            vals += [ww[both], ww[both]]
        if n == 0 or dirichlet == 0:
            raise ValueError(
                "the Poisson problem has no wet unknown cell or no face to a wet ghost cell of an open "
                "side (phi = 0 there): it is singular; check --open and the grid mask"
            )
        rows = np.concatenate([*rows, np.arange(n)])
        cols = np.concatenate([*cols, np.arange(n)])
        vals = np.concatenate([*vals, diag])
        self.L = coo_matrix((vals, (rows, cols)), shape=(n, n)).tocsr()
        t0 = time.time()
        self.lu = splu((-self.L).tocsc(), permc_spec="MMD_AT_PLUS_A")
        log(
            f"Poisson: {n} unknowns, {self.L.nnz} nonzeros, LU {self.lu.L.nnz + self.lu.U.nnz} nonzeros, "
            f"{time.time() - t0:.0f} s"
        )

    def flux(self, phi: np.ndarray) -> tuple[np.ndarray, np.ndarray]:
        p = np.zeros(self.G.h.shape)
        p[self.J, self.I] = phi
        return self.wu * (p[:, 1:] - p[:, :-1]), self.wv * (p[1:, :] - p[:-1, :])

    def solve_flux(
        self, rhs: Sequence[np.ndarray], tol_flux: np.ndarray
    ) -> tuple[list[tuple[np.ndarray, np.ndarray]], float, int]:
        """rhs: list of cell divergences (Ny, Nx).  Returns the potential-flow fluxes [(cu, cv), ...] with
        div(c) = rhs on the unknowns, max |residual|/tol and the refinements done.  The refinement works on the fluxes:
        the residual is rhs - div(c) of the stored fluxes (moderate numbers), not rhs - L phi (phi is large and its
        differences lose digits), so it converges to the rounding of div(c) itself.
        """
        G = self.G
        b = np.stack([r[self.J, self.I] for r in rhs], axis=1)
        phi = -self.lu.solve(b)
        C: list[list[np.ndarray]] = [
            list(self.flux(phi[:, k])) for k in range(b.shape[1])
        ]
        err_prev = np.inf
        for it in range(6):
            r = np.stack(
                [b[:, k] - G.div(*C[k])[self.J, self.I] for k in range(len(C))], axis=1
            )
            err = float((np.abs(r) / tol_flux[:, None]).max())
            if err < 1.0 or err > 0.5 * err_prev:
                break
            err_prev = err
            d = -self.lu.solve(r)
            for k in range(len(C)):
                du, dv = self.flux(d[:, k])
                C[k][0] += du
                C[k][1] += dv
        return [(c[0], c[1]) for c in C], err, it
