"""Which sides of the domain are open (README, Poisson: phi = 0 on the wet ghost cells of the OPEN sides only)."""

from __future__ import annotations

from typing import TYPE_CHECKING

import numpy as np

from cstar.applications.flux_correction.tool import namelist

if TYPE_CHECKING:
    from collections.abc import Sequence

    from cstar.applications.flux_correction.tool.grid import Grid
    from cstar.applications.flux_correction.tool.namelist import Namelist
    from cstar.applications.flux_correction.tool.series import (
        Reduced,
    )

SIDES = "WESN"
_OBC_KEYS = {"W": "obc_west", "E": "obc_east", "S": "obc_south", "N": "obc_north"}
FLUX_EPS = 1e-12  # m3/s: a boundary flux above this is 'non-zero'


def parse_letters(text: object) -> frozenset[str]:
    """Frozenset of sides from 'none' or letters of WESN."""
    t = str(text).strip()
    if t.lower() == "none":
        return frozenset()
    letters = frozenset(t.upper())
    if not t or not letters <= set(SIDES):
        raise ValueError(f"--open {text!r}: use auto, none or letters of {SIDES}")
    return letters


def from_namelist(nl: Namelist) -> frozenset[str]:
    """&BOUNDARY_SETTINGS obc_west/east/south/north; an absent group or key keeps the ROMS default .true."""
    open_ = set()
    for side, key in _OBC_KEYS.items():
        v = namelist.get(nl, "boundary_settings", key, True)
        if not isinstance(v, bool):
            raise ValueError(
                f"namelist BOUNDARY_SETTINGS {key} = {v!r} is not a logical"
            )
        if v:
            open_.add(side)
    return frozenset(open_)


def absent_keys(nl: Namelist) -> list[str]:
    """The obc_* keys the namelist does not set (they keep the ROMS default .true.)."""
    return [
        key
        for key in _OBC_KEYS.values()
        if namelist.get(nl, "boundary_settings", key) is None
    ]


def edge_flux(grid: Grid, rec: Reduced, side: str) -> float:
    """Largest |DU| (m3/s) of the saved flow on the faces of the domain edge of `side` with two wet neighbours."""
    kind, idx = grid.edge_faces(side)
    du, dv = grid.driver_flux(rec.z, rec.Ap, rec.Am, rec.Bp, rec.Bm)
    flux, wet = (du, grid.wet_u) if kind == "u" else (dv, grid.wet_v)
    f = np.abs(flux[idx])[wet[idx]]
    return float(f.max()) if f.size else 0.0


def detect(
    grid: Grid, recs: Sequence[Reduced]
) -> tuple[frozenset[str], dict[str, float]]:
    """Open sides = those whose boundary faces carry saved flux in any of recs; also the largest flux per side."""
    flux = {s: max(edge_flux(grid, r, s) for r in recs) for s in SIDES}
    return frozenset(s for s in SIDES if flux[s] > FLUX_EPS), flux


def check_closed(
    grid: Grid, rec: Reduced, open_sides: frozenset[str], where: str
) -> None:
    """A closed side gets no correction flux and the driver has no flux there either: raise if the saved flow has some."""
    for s in SIDES:
        if s not in open_sides:
            f = edge_flux(grid, rec, s)
            if f > FLUX_EPS:
                raise ValueError(
                    f"{where}: side {s} is closed but the saved flow carries up to {f:.3e} m3/s through "
                    f"its boundary faces (t = {rec.t} s); open it with --open or the namelist "
                    f"{_OBC_KEYS[s]}"
                )


def label(open_sides: frozenset[str]) -> str:
    return "".join(s for s in SIDES if s in open_sides) or "none"
