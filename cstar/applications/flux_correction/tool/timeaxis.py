"""Time axis: units, the records of many physics files, cadence selection and the driver's step grid.

The driver steps at start + n*dt (README, 'What the driver does'); every breakpoint of the correction (physics
records, river records, run start and end) must be one of those times, so that each correction interval holds a whole
number of steps.  Time-unit scales and the step grid are defined here and nowhere else.
"""

from __future__ import annotations

import glob
import itertools
import os
import re
from dataclasses import dataclass
from datetime import datetime
from typing import TYPE_CHECKING, Any, NamedTuple

import netCDF4 as nc
import numpy as np

if TYPE_CHECKING:
    from collections.abc import Iterable, Sequence

ROMS_EPOCH = datetime(
    2000, 1, 1
)  # YYYY-MM-DD times on the command line are counted from here
UNIT_SECONDS = (
    ("second", 1.0),
    ("hour", 3600.0),
    ("day", 86400.0),
)  # the one table of seconds per unit
_CADENCE = re.compile(r"^\s*([0-9]*\.?[0-9]+)\s*([shd]?)\s*$")
_CADENCE_UNIT = {"": "second", "s": "second", "h": "hour", "d": "day"}


def seconds_per(name: str) -> float:
    """Seconds in one 'second', 'hour' or 'day'."""
    return dict(UNIT_SECONDS)[name]


class Record(NamedTuple):
    path: str
    k: int  # record index in its file
    t: float  # seconds


def unit_seconds(units: Any, where: str, option: str = "--time-units") -> float:
    """Seconds per time unit from a units string that starts with second, hour or day (ROMS: convert_time_units)."""
    if units is not None:
        u = str(units).strip().lower()
        for prefix, scale in UNIT_SECONDS:
            if u.startswith(prefix):
                return scale
    raise ValueError(
        f"{where}: time units {units!r} do not start with second, hour or day; "
        f"state them with {option}"
    )


def parse_time(text: str) -> float:
    """Seconds on the physics time axis from a number of seconds or 'YYYY-MM-DD[THH:MM:SS]' (since 2000-01-01 00:00)."""
    try:
        return float(text)
    except ValueError:
        pass
    try:
        d = datetime.fromisoformat(str(text))
    except ValueError:
        raise ValueError(
            f"time {text!r} is neither seconds nor 'YYYY-MM-DD[THH:MM:SS]'"
        ) from None
    if d.tzinfo is not None:
        raise ValueError(
            f"time {text!r}: give no time zone (the epoch is 2000-01-01 00:00 of the file times)"
        )
    return (d - ROMS_EPOCH).total_seconds()


def parse_cadence(text: str) -> float | None:
    """Seconds between the physics records used, None for 'native' (every record)."""
    if str(text).strip().lower() == "native":
        return None
    m = _CADENCE.match(str(text))
    if not m or float(m.group(1)) <= 0:
        raise ValueError(
            f"cadence {text!r}: use native, SECONDS or a number with s, h or d (6h, 1d, 90s)"
        )
    return float(m.group(1)) * seconds_per(_CADENCE_UNIT[m.group(2)])


def last_at_or_before(times: np.ndarray, t: float, tol: float) -> int:
    """Index of the last of the increasing `times` that is at or before t (within tol seconds after it); -1 if none."""
    return int(np.searchsorted(times, t + tol, side="right")) - 1


def expand_paths(patterns: Iterable[str], option: str = "--phys") -> list[str]:
    """Sorted unique file paths of the patterns (each a path or a glob); a pattern matching nothing is an error."""
    paths = []
    for pat in patterns:
        found = sorted(glob.glob(pat))
        if not found:
            raise FileNotFoundError(f"{option} {pat!r} matches no file")
        paths += [os.path.abspath(p) for p in found]
    return sorted(set(paths))


def time_scale(
    d: nc.Dataset,
    time_name: str,
    units: str | None,
    path: str,
    options: tuple[str, str] = ("--time-name", "--time-units"),
) -> float:
    """Seconds per unit of the time variable of the open dataset d (units overrides the file's attribute)."""
    if time_name not in d.variables:
        raise ValueError(f"{path}: no time variable {time_name!r} ({options[0]})")
    if units is None:
        units = (
            d[time_name].getncattr("units")
            if "units" in d[time_name].ncattrs()
            else None
        )
    return unit_seconds(units, f"{path}:{time_name}", options[1])


def index_records(
    paths: Iterable[str],
    time_name: str,
    units: str | None,
    tol: float,
    what: str = "physics",
    options: tuple[str, str] = ("--time-name", "--time-units"),
) -> list[Record]:
    """Every record of every file as Record(path, k, t seconds), sorted by time.  The time axis is the first
    dimension of the time variable (its name may differ between files).  Raises on times that do not increase
    within a file and on records of different files (or of one) closer than tol seconds.
    """
    recs = []
    for path in paths:
        with nc.Dataset(path) as d:
            d.set_auto_mask(False)
            scale = time_scale(d, time_name, units, path, options)
            var = d[time_name]
            if var.ndim != 1:
                raise ValueError(
                    f"{path}: time variable {time_name!r} must be 1-D, it has dimensions {var.dimensions}"
                )
            raw = np.asarray(var[:], dtype=np.float64) * scale
        bad = np.nonzero(np.diff(raw) <= 0)[0]
        if len(bad):
            raise ValueError(
                f"{path}: {time_name} does not increase at record {bad[0] + 1} "
                f"({raw[bad[0]]} then {raw[bad[0] + 1]} s)"
            )
        recs += [Record(path, k, float(t)) for k, t in enumerate(raw)]
    recs.sort(key=lambda r: r.t)
    for a, b in itertools.pairwise(recs):
        if b.t - a.t <= tol:
            raise ValueError(
                f"duplicate {what} times: record {a.k} of {a.path} and record {b.k} of {b.path} "
                f"are {b.t - a.t:g} s apart (t = {a.t} s; --time-tol {tol} s)"
            )
    if not recs:
        raise ValueError(f"no {what} records")
    return recs


def step_index(t: float, start: float, dt: float, tol: float) -> int | None:
    """N if t is within tol seconds of start + n*dt, else None."""
    n = round((t - start) / dt)
    return n if abs(t - step_time(start, dt, n)) <= tol else None


def step_time(start: float, dt: float, n: int) -> float:
    """The driver's step grid."""
    return start + int(n) * dt


def default_end(
    recs: list[Record], start: float, cadence_s: float | None, tol: float
) -> float:
    """The last record (native), or the last time t0 + n*cadence not after the last record, t0 the last record at or
    before start.
    """
    last = recs[-1].t
    if cadence_s is None:
        return last
    times = np.array([r.t for r in recs])
    t0 = times[max(last_at_or_before(times, start, tol), 0)]
    return t0 + int(np.floor((last - t0) / cadence_s + tol / cadence_s)) * cadence_s


def select_records(
    recs: list[Record], start: float, end: float, cadence_s: float | None, tol: float
) -> list[Record]:
    """The physics records the correction uses, from the last one at or before start to the first at or after end.
    cadence_s None: every record in between.  Otherwise only those at t0 + n*cadence_s (t0 the first of them),
    which must all exist (within tol).
    """
    if not end > start:
        raise ValueError(f"end ({end}) must be after start ({start})")
    times = np.array([r.t for r in recs])
    if times[0] > start + tol:
        raise ValueError(f"physics starts at {times[0]} s, after start {start} s")
    if times[-1] < end - tol:
        raise ValueError(f"physics ends at {times[-1]} s, before end {end} s")
    i0 = last_at_or_before(times, start, tol)
    if cadence_s is None:
        i1 = int(np.searchsorted(times, end - tol, side="left"))
        return recs[i0 : i1 + 1]
    t0 = times[i0]
    nmax = max(1, int(np.ceil((end - tol - t0) / cadence_s)))
    used = []
    for n in range(nmax + 1):
        target = t0 + n * cadence_s
        j = int(np.argmin(np.abs(times - target)))
        if abs(times[j] - target) > tol:
            raise ValueError(
                f"cadence {cadence_s:g} s needs a physics record at t = {target:.3f} s (record {n} after "
                f"{t0:.3f} s) but the nearest is at {times[j]:.3f} s; give a cadence the physics holds"
            )
        used.append(recs[j])
    return used


class Sub(NamedTuple):
    """one correction interval: steps n0..n1 of the run, between physics records a and a+1 of the plan."""

    n0: int
    n1: int
    a: int

    @property
    def steps(self) -> int:
        return self.n1 - self.n0


def snap_times(
    records: Iterable[Record], start: float, dt: float, tol: float
) -> tuple[list[Record], float]:
    """(records with their times moved onto the step grid where they lie within tol of it, the largest move in s)."""
    out, worst = [], 0.0
    for r in records:
        n = step_index(r.t, start, dt, tol)
        if n is None:
            out.append(r)
        else:
            t = step_time(start, dt, n)
            worst = max(worst, abs(r.t - t))
            out.append(r._replace(t=t))
    return out, worst


@dataclass(frozen=True)
class Plan:
    start: float
    dt: float
    tol: float
    nsteps: int
    used: tuple  # Records, times snapped to the step grid where they lie on it
    subs: tuple  # Subs
    times: np.ndarray  # the used records' times
    snaps: dict  # largest move (s) onto the step grid by kind of breakpoint: physics, river (swflx: SwflxSeries.snap)
    causes: dict  # intervals by cause: those the physics records make, then the ones each other kind adds

    def time(self, n: int) -> float:
        return step_time(self.start, self.dt, n)

    @property
    def end(self) -> float:
        return self.time(self.nsteps)

    def bracket(self, t: float) -> int:
        """Index of the last used record at or before t."""
        return last_at_or_before(self.times, t, self.tol)


def make_plan(
    used: Sequence[Record],
    start: float,
    end: float,
    dt: float,
    tol: float,
    extra_breaks: Iterable[tuple[float, str, str]] = (),
) -> Plan:
    """Snap the records to the step grid and cut [start, end] into correction intervals at every physics record and
    every extra break (t, label[, kind]) strictly inside; each must lie on the step grid.
    """
    if not dt > 0:
        raise ValueError(f"dt must be positive, got {dt}")
    nsteps = round((end - start) / dt)
    if nsteps < 1 or abs(end - step_time(start, dt, nsteps)) > tol:
        raise ValueError(
            f"end - start = {end - start} s is not a whole number of dt = {dt} s "
            f"(pass --end on the step grid)"
        )
    snapped, worst = snap_times(used, start, dt, tol)
    snaps = {"physics": worst}
    by_kind: dict[str, set[int]] = {}  # kind of breakpoint -> step numbers of its cuts
    inside: list[tuple[Any, ...]] = [
        (r.t, f"physics record {r.k} of {r.path}", "physics") for r in used
    ]
    for t, label, *extra in inside + [tuple(b) for b in extra_breaks]:
        if not (start + tol < t < end - tol):
            continue
        n = step_index(t, start, dt, tol)
        if n is None:
            nearest = step_time(start, dt, round((t - start) / dt))
            raise ValueError(
                f"{label} at t = {t!r} s is not on the step grid start + n*dt "
                f"(start {start}, dt {dt}; nearest step time {nearest}, off by {t - nearest:g} s, "
                f"--time-tol {tol} s)"
            )
        kind = extra[0] if extra else "other"
        if (
            kind != "swflx"
        ):  # the one swflx snap is SwflxSeries.snap (all its records, inside the run or not)
            snaps[kind] = max(snaps.get(kind, 0.0), abs(t - step_time(start, dt, n)))
        by_kind.setdefault(kind, set()).add(n)
    seen = {0, nsteps} | by_kind.pop("physics", set())
    causes = {"physics": len(seen) - 1}
    for kind in ["river", "swflx", *sorted(set(by_kind) - {"river", "swflx"})]:
        new = by_kind.get(kind, set()) - seen
        causes[kind] = len(new)
        seen |= new
    cuts = sorted(seen)
    times = np.array([r.t for r in snapped])
    subs = []
    for n0, n1 in itertools.pairwise(cuts):
        a = last_at_or_before(times, step_time(start, dt, n0), tol)
        subs.append(Sub(n0, n1, a))
    return Plan(
        start, dt, tol, nsteps, tuple(snapped), tuple(subs), times, snaps, causes
    )
