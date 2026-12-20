"""Reading the saved fields: the physics records (zeta, the sigma-weighted vertical sums of u, v: README, driver step 1)
and the swflx series (P - E, with a time axis of its own).

Only 2-D reductions are kept.  The 3-D fields are read in blocks of k_chunk levels through dask, the sigma weights of a
block are made from h and Cs_w on the fly, and every block is cast to float64.  The swflx series holds two 2-D records.
"""

from __future__ import annotations

import re
from collections import OrderedDict
from dataclasses import dataclass
from typing import TYPE_CHECKING, Any, cast

import dask
import dask.array as da
import netCDF4 as nc
import numpy as np

from cstar.applications.flux_correction.tool.timeaxis import (
    Record,
    last_at_or_before,
    seconds_per,
    snap_times,
)

if TYPE_CHECKING:
    from collections.abc import Iterable

    from cstar.applications.flux_correction.tool.grid import Grid, Vertical

CM_PER_DAY = re.compile(
    r"^(cm|centimeters?|centimetres?)\s*(/\s*(day|days|d)|[ .*]\s*(day|days|d)\s*(\^\s*-1|\*\*\s*-1|-1))$"
)
CM_PER_DAY_TO_M_PER_S = 0.01 / seconds_per("day")
M_PER_S = (
    "m/s",
    "meter second-1",
    "meter s-1",
    "m s-1",
    "meters/second",
    "meter/second",
    "m second-1",
    "meters second-1",
    "m.s-1",
)
SWFLX_UNITS = ("m/s", "cm/day")  # the values --swflx-units takes
OPEN_FILES = 2  # datasets kept open by a reader


def swflx_factor(units: Any, override: str | None, where: str) -> tuple[float, str]:
    """(multiplier to m/s, how it was decided) of one file's swflx.  --swflx-units (override) wins over the units
    attribute; without either, or with an attribute that is neither m/s nor cm/day, it raises: P - E scaled by a guess
    would change the correction without saying so.
    """
    if override is not None:
        if override not in SWFLX_UNITS:
            raise ValueError(
                f"--swflx-units {override!r}: use one of {', '.join(SWFLX_UNITS)}"
            )
        return (
            1.0 if override == "m/s" else CM_PER_DAY_TO_M_PER_S
        ), f"--swflx-units {override}"
    if units is None:
        raise ValueError(
            f"{where}: no units attribute; state them with --swflx-units m/s or cm/day"
        )
    u = str(units).strip().lower()
    if CM_PER_DAY.match(u):
        return CM_PER_DAY_TO_M_PER_S, f"units {units!r}, converted from cm/day"
    if u in M_PER_S:
        return 1.0, f"units {units!r}, m/s"
    raise ValueError(
        f"{where}: units {units!r} are neither m/s nor cm/day; state them with --swflx-units m/s or cm/day"
    )


@dataclass
class Reduced:
    """the 2-D content of one physics record, in the units the driver works with."""

    t: float
    z: np.ndarray  # zeta
    Ap: (
        np.ndarray
    )  # sum_k sig_k(east or north cell of the face) * u_k   (ubar mode: ubar)
    Am: (
        np.ndarray
    )  # same with the west or south cell                    (ubar mode: ubar)
    Bp: np.ndarray
    Bm: np.ndarray
    path: str
    k: int


class OpenFiles:
    """the last few datasets opened, closed in turn."""

    def __init__(self, keep: int = OPEN_FILES) -> None:
        self.keep = keep
        self._open: OrderedDict[str, nc.Dataset] = OrderedDict()

    def __call__(self, path: str) -> nc.Dataset:
        if path in self._open:
            self._open.move_to_end(path)
        else:
            d = nc.Dataset(path)
            d.set_auto_mask(False)
            self._open[path] = d
            while len(self._open) > self.keep:
                self._open.popitem(last=False)[1].close()
        return self._open[path]

    def close(self) -> None:
        while self._open:
            self._open.popitem()[1].close()


def record_variable(
    d: nc.Dataset,
    name: str,
    rec: Record,
    time_name: str,
    ndim: int,
    tail: tuple[int, ...],
) -> nc.Variable:
    """Variable `name` of the open file d with the time dimension of `time_name` first and the horizontal shape `tail`."""
    if name not in d.variables:
        raise ValueError(f"{rec.path}: no variable {name!r}")
    var = d[name]
    tdim = d[time_name].dimensions[0]
    if (
        var.ndim != ndim
        or var.dimensions[0] != tdim
        or tuple(var.shape[-2:]) != tuple(tail)
    ):
        raise ValueError(
            f"{rec.path}: {name} has dimensions {var.dimensions} shape {var.shape}; expected "
            f"({tdim}, ..., {tail[0]}, {tail[1]})"
        )
    return var


def wet_field(a: Any, wet: np.ndarray, name: str, rec: Record) -> np.ndarray:
    """float64 field with non-finite values at dry points set to 0; non-finite at a wet point is an error."""
    a = np.asarray(a, dtype=np.float64)
    bad = ~np.isfinite(a) & wet
    if bad.any():
        j, i = np.argwhere(bad)[0]
        raise ValueError(
            f"{rec.path}: {name} record {rec.k} (t = {rec.t} s) holds {int(bad.sum())} non-finite "
            f"values at wet points, first at index (eta {j}, xi {i})"
        )
    return np.where(wet, a, 0.0)


def _partial(
    block: np.ndarray,
    *,
    h: np.ndarray,
    vertical: Vertical,
    axis: str,
    block_info: Any = None,
) -> np.ndarray:
    """Sums over the levels of one block of the sigma-weighted field, for both cells of every face: (1, 2, ny, nx)."""
    k0, k1 = block_info[0]["array-location"][0]
    sig = vertical.sig(h, k0, k1)
    b = block.astype(np.float64, copy=False)
    if axis == "x":
        sp, sm = sig[:, :, 1:], sig[:, :, :-1]
    else:
        sp, sm = sig[:, 1:, :], sig[:, :-1, :]
    return np.stack([np.einsum("kji,kji->ji", sp, b), np.einsum("kji,kji->ji", sm, b)])[
        None
    ]


class PhysicsReader:
    def __init__(
        self,
        grid: Grid,
        vertical: Vertical | None,
        flux_from: str,
        time_name: str,
        k_chunk: int,
        workers: int,
    ) -> None:
        self.grid, self.vertical, self.flux_from = grid, vertical, flux_from
        self.time_name, self.k_chunk, self.workers = (
            time_name,
            int(k_chunk),
            int(workers),
        )
        if flux_from not in ("u", "ubar"):
            raise ValueError(f"flux_from must be 'u' or 'ubar', got {flux_from!r}")
        if self.k_chunk < 1 or self.workers < 1:
            raise ValueError("--k-chunk and --workers must be at least 1")
        self._files = OpenFiles()

    @property
    def flux_vars(self) -> tuple[str, str]:
        return ("u", "v") if self.flux_from == "u" else ("ubar", "vbar")

    def close(self) -> None:
        self._files.close()

    def _var(
        self, d: nc.Dataset, name: str, rec: Record, ndim: int, tail: tuple[int, ...]
    ) -> nc.Variable:
        return record_variable(d, name, rec, self.time_name, ndim, tail)

    def _sums(self, var: nc.Variable, rec: Record, axis: str) -> da.Array:
        """Lazy (2, ny, nx_face) sums over the levels of record rec of var; the read of a block and its reduction are one
        task, so at most `workers` blocks are in memory.
        """
        shape = var.shape[2:]
        darr = da.from_array(var, chunks=(1, self.k_chunk, *tuple(shape)), lock=True)[
            rec.k
        ]
        nb = len(darr.chunks[0])
        part = da.map_blocks(
            _partial,
            darr,
            dtype=np.float64,
            new_axis=1,
            meta=np.empty((0, 0, 0, 0)),
            chunks=((1,) * nb, (2,), darr.chunks[1], darr.chunks[2]),
            h=self.grid.h,
            vertical=self.vertical,
            axis=axis,
        )
        return part.sum(axis=0)

    def read(self, rec: Record) -> Reduced:
        """Reduced of the physics Record rec."""
        g = self.grid
        ny, nx = g.h.shape
        d = self._files(rec.path)
        z = wet_field(
            self._var(d, "zeta", rec, 3, (ny, nx))[rec.k], g.m > 0, "zeta", rec
        )
        un, vn = self.flux_vars
        ushape, vshape = (ny, nx - 1), (ny - 1, nx)
        if self.flux_from == "ubar":
            Ap = wet_field(self._var(d, un, rec, 3, ushape)[rec.k], g.wet_u, un, rec)
            Bp = wet_field(self._var(d, vn, rec, 3, vshape)[rec.k], g.wet_v, vn, rec)
            Am, Bm = Ap, Bp
        else:
            uvar = self._var(d, un, rec, 4, ushape)
            vvar = self._var(d, vn, rec, 4, vshape)
            vertical = cast("Vertical", self.vertical)
            for var in (uvar, vvar):
                if var.shape[1] != vertical.nz:
                    raise ValueError(
                        f"{rec.path}: {var.name} has {var.shape[1]} levels, the vertical coordinate "
                        f"has N = {vertical.nz}"
                    )
            (Ap, Am), (Bp, Bm) = dask.compute(
                self._sums(uvar, rec, "x"),
                self._sums(vvar, rec, "y"),
                scheduler="threads",
                num_workers=self.workers,
            )
            Ap, Am = (wet_field(x, g.wet_u, un, rec) for x in (Ap, Am))
            Bp, Bm = (wet_field(x, g.wet_v, vn, rec) for x in (Bp, Bm))
        return Reduced(rec.t, z, Ap, Am, Bp, Bm, rec.path, rec.k)


class NoSwflx:
    """no P - E: zero at every time."""

    source = "none"
    files = ()
    separate = False

    def at(self, t: float) -> np.ndarray | float:
        return 0.0

    def snap(self, start: float, dt: float) -> float:
        return 0.0

    def check_covers(self, start: float, end: float) -> None:
        pass

    def breakpoints(self, start: float, end: float) -> list[tuple[float, str, str]]:
        return []

    def close(self) -> None:
        pass


class SwflxSeries:
    """P - E (m/s, positive for rain) as the driver reads it: piecewise linear in time on the records of its own time axis
    (the physics records used when it is saved with the physics, the records of the --swflx-from files otherwise).
    at(t) interpolates between the two records around t; only those two (2-D) records are held.
    """

    def __init__(
        self,
        grid: Grid,
        name: str,
        records: Iterable[Record],
        factors: dict[str, float],
        time_name: str,
        tol: float,
        separate: bool,
    ) -> None:
        self.grid, self.name, self.time_name, self.tol, self.separate = (
            grid,
            name,
            time_name,
            float(tol),
            separate,
        )
        self.factors = factors  # path -> multiplier to m/s
        self._set(list(records))
        self._files = OpenFiles()
        self._held: OrderedDict[int, np.ndarray] = (
            OrderedDict()
        )  # record index -> field, least recently used first

    def _set(self, records: list[Record]) -> None:
        self.records = records
        self.times = np.array([r.t for r in records])
        self.files = list(dict.fromkeys(r.path for r in records))

    @property
    def source(self) -> str:
        return f"saved:{self.name}"

    def close(self) -> None:
        self._files.close()

    def snap(self, start: float, dt: float) -> float:
        """Move record times that lie within tol of the step grid onto it; the largest move (s) of any record, inside the
        run or not (the one place the swflx snap is computed: make_plan only cuts the run at the records).
        """
        records, worst = snap_times(self.records, start, dt, self.tol)
        self._set(records)
        return worst

    def check_covers(self, start: float, end: float) -> None:
        t = self.times
        if t[0] > start + self.tol or t[-1] < end - self.tol:
            hint = ""
            if t[0] > start + self.tol:
                hint = (
                    f"; the first swflx record is {t[0] - start:g} s after the run start: an online wrt_swflx file has no "
                    f"record at the online start (its first record is one output period later), so start the run "
                    f"(--start, and the offline run) at or after t = {t[0]:g} s"
                )
            if t[-1] < end - self.tol:
                hint += f"; the last swflx record is {end - t[-1]:g} s before the run end (use a shorter --end or longer swflx files)"
            raise ValueError(
                f"swflx records {t[0]}..{t[-1]} s ({', '.join(self.files[:3])}) do not cover the run "
                f"{start}..{end} s{hint}"
            )

    def breakpoints(self, start: float, end: float) -> list[tuple[float, str, str]]:
        """(time, label, 'swflx') of the records of a separate series within [start, end]: the correction is cut there,
        P - E being linear only between its own records (those saved with the physics are cut at already).
        """
        if not self.separate:
            return []
        return [
            (r.t, f"swflx record {r.k} of {r.path}", "swflx")
            for r in self.records
            if start - self.tol <= r.t <= end + self.tol
        ]

    def _get(self, *want: int) -> list[np.ndarray]:
        missing = [i for i in want if i not in self._held]
        for idx in list(self._held):
            if len(self._held) + len(missing) <= 2:
                break
            if idx not in want:
                del self._held[idx]
        for i in missing:
            self._held[i] = self._read(self.records[i])
        for i in want:
            self._held.move_to_end(i)
        return [self._held[i] for i in want]

    def _read(self, rec: Record) -> np.ndarray:
        g = self.grid
        d = self._files(rec.path)
        var = record_variable(d, self.name, rec, self.time_name, 3, g.h.shape)
        return wet_field(var[rec.k], g.m > 0, self.name, rec) * self.factors[rec.path]

    def at(self, t: float) -> np.ndarray:
        """P - E (m/s) at time t seconds."""
        times = self.times
        k = last_at_or_before(times, t, self.tol)
        if k >= 0 and abs(t - times[k]) <= self.tol:
            return self._get(k)[0]
        if k < 0 or k + 1 >= len(times):
            raise ValueError(
                f"swflx at t = {t} s: the swflx records run {times[0]}..{times[-1]} s"
            )
        a, b = self._get(k, k + 1)
        return a + (t - times[k]) / (times[k + 1] - times[k]) * (b - a)
