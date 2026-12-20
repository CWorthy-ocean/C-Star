"""From the command line to a Setup: every input resolved, checked and logged once (README, Interface).

Every setting that changes the result is either given explicitly or logged with where it came from (the provenance block
printed before the heavy work and stored in the json); a conflict between two sources is an error, never a silent choice.
"""

from __future__ import annotations

import os
from dataclasses import dataclass
from typing import TYPE_CHECKING, Any, cast

import netCDF4 as nc

from cstar.applications.flux_correction.tool import (
    SOURCE_COMMIT,
    __version__,
    log,
    namelist,
    sides,
)
from cstar.applications.flux_correction.tool.disk import check_free_disk
from cstar.applications.flux_correction.tool.grid import Grid, Vertical, vertical_param
from cstar.applications.flux_correction.tool.rivers import Rivers
from cstar.applications.flux_correction.tool.series import (
    NoSwflx,
    PhysicsReader,
    SwflxSeries,
    swflx_factor,
)
from cstar.applications.flux_correction.tool.timeaxis import (
    Plan,
    Record,
    default_end,
    expand_paths,
    index_records,
    make_plan,
    parse_cadence,
    parse_time,
    select_records,
)
from cstar.applications.flux_correction.tool.variables import check_variables

if TYPE_CHECKING:
    import argparse
    from collections.abc import Iterable

    from cstar.applications.flux_correction.tool.namelist import Namelist

DEFAULT_TIME_TOL = 1e-3  # s
SNAP_WARN = (
    1e-5  # s: a record time moved further than this onto the step grid is reported
)
SIZE_WARN = 5e9  # bytes: an estimated output above this is reported


def add_selection_arguments(p: argparse.ArgumentParser) -> None:
    """The arguments that choose the physics records, shared by the tool's command line and the callers of select_physics."""
    p.add_argument(
        "--phys",
        action="append",
        required=True,
        metavar="PATH_OR_GLOB",
        help="physics file(s) or glob(s) (repeatable); records of all files are merged by time",
    )
    p.add_argument(
        "--start",
        help="run start: seconds on the physics time axis or YYYY-MM-DD[THH:MM:SS] "
        "(seconds since 2000-01-01 00:00, the epoch of the ROMS files); default: first record",
    )
    p.add_argument(
        "--end", help="run end, same format as --start; default: last used record"
    )
    p.add_argument(
        "--cadence",
        help="physics records used: 'native' (all; the default) or an interval "
        "(6h, 1d, 90s, 3600 s) counted from the last record at or before --start; those records must exist",
    )
    p.add_argument(
        "--time-name",
        default="ocean_time",
        help="time variable of the physics files (default ocean_time)",
    )
    p.add_argument(
        "--time-units",
        help="second, hour or day: overrides/supplies the units attribute of the time variable",
    )
    p.add_argument(
        "--time-tol",
        type=float,
        default=DEFAULT_TIME_TOL,
        metavar="S",
        help=f"seconds within which a time counts as on the step grid / a duplicate (default {DEFAULT_TIME_TOL:g}; "
        f"file times are rounded to about 1e-6 s, so a larger value hides a real offset)",
    )


def select_physics(
    args: argparse.Namespace,
) -> tuple[list[Record], float, float, float | None, list[Record]]:
    """(all records, start, end, cadence_s, used records) of the physics chosen by the selection arguments."""
    paths = expand_paths(args.phys)
    recs = index_records(paths, args.time_name, args.time_units, args.time_tol)
    cadence_s = parse_cadence("native" if args.cadence is None else args.cadence)
    start = recs[0].t if args.start is None else parse_time(args.start)
    end = (
        default_end(recs, start, cadence_s, args.time_tol)
        if args.end is None
        else parse_time(args.end)
    )
    used = select_records(recs, start, end, cadence_s, args.time_tol)
    return recs, start, end, cadence_s, used


@dataclass
class Setup:
    grid: Grid
    vertical: Vertical | None
    reader: PhysicsReader
    swflx: SwflxSeries | NoSwflx  # SwflxSeries or NoSwflx
    plan: Plan
    rivers: Rivers
    open_sides: frozenset[str]
    dt: float
    out: str
    meta: dict[str, Any]  # global attributes of the output file
    summary: dict[str, Any]  # the same facts, and more, for the json

    def close(self) -> None:
        self.reader.close()
        self.swflx.close()


def abbreviate(paths: Iterable[str]) -> str:
    paths = list(paths)
    shown = (
        paths
        if len(paths) <= 20
        else [*paths[:1], "...", *paths[-1:], f"({len(paths)} files)"]
    )
    return ";".join(shown) or "none"


def _attrs(path: str) -> dict[str, Any]:
    with nc.Dataset(path) as d:
        return {a: d.getncattr(a) for a in d.ncattrs()}


def _fortran(value: object) -> str:
    return ".true." if value else ".false."


def _dt(args: argparse.Namespace, nl: Namelist) -> tuple[float, str]:
    """(dt, source).  --dt and the namelist's dt must agree when both are given."""
    nl_dt = namelist.get(nl, "time_stepping", "dt") if args.namelist else None
    if nl_dt is not None and (
        not isinstance(nl_dt, (int, float)) or isinstance(nl_dt, bool) or nl_dt <= 0
    ):
        raise ValueError(
            f"namelist {args.namelist}: &TIME_STEPPING dt = {nl_dt!r} is not a positive number"
        )
    if args.dt is not None:
        if not args.dt > 0:
            raise ValueError(f"--dt must be positive, got {args.dt:g}")
        if nl_dt is not None and abs(args.dt - nl_dt) > 1e-9 * nl_dt:
            raise ValueError(
                f"--dt {args.dt:g} disagrees with dt = {nl_dt:g} of the namelist {args.namelist}: the run "
                f"steps with the namelist's dt, so the correction must too (drop one of them)"
            )
        return float(args.dt), "command line" + (
            " (agrees with the namelist)" if nl_dt is not None else ""
        )
    if nl_dt is None:
        raise ValueError(
            "--dt is required (or --namelist with a numeric &TIME_STEPPING dt)"
        )
    return float(nl_dt), f"namelist {args.namelist}"


def _flux_from(args: argparse.Namespace, nl: Namelist) -> tuple[str, str]:
    """(flux_from, source): the command line, or the namelist's offline_ubar_from_u; never a silent default."""
    from_nl = None
    if args.namelist is not None:
        key = namelist.get(nl, "offline_settings", "offline_ubar_from_u")
        if key is None:
            from_nl = (
                "ubar",
                "offline_ubar_from_u is absent, the driver default .false.",
            )
        elif not isinstance(key, bool):
            raise ValueError(
                f"namelist {args.namelist}: OFFLINE_SETTINGS offline_ubar_from_u = {key!r} is not a logical"
            )
        else:
            from_nl = ("u" if key else "ubar", f"offline_ubar_from_u = {_fortran(key)}")
    if args.flux_from is None:
        if from_nl is None:
            raise ValueError(
                "--flux-from u|ubar is required unless --namelist is given (its offline_ubar_from_u then "
                "decides): the barotropic flux of the run is the vertical sum of u, v (u) or ubar, vbar (ubar)"
            )
        return from_nl[0], f"namelist {args.namelist}: {from_nl[1]}"
    if from_nl is not None and from_nl[0] != args.flux_from:
        raise ValueError(
            f"--flux-from {args.flux_from} disagrees with the namelist {args.namelist} ({from_nl[1]}, so the "
            f"run uses {from_nl[0]}): the correction must be made from the flux the run computes"
        )
    return args.flux_from, "command line" + (
        " (agrees with the namelist)" if from_nl is not None else ""
    )


def _check_namelist(
    args: argparse.Namespace, nl: Namelist
) -> dict[str, tuple[bool, bool]] | None:
    """Periodic domains are refused.  Returns the driver's P - E switches of &OFFLINE_SETTINGS as
    {key: (value, key absent)} for offline_bulk_frc (driver default .true.) and offline_read_swflx (default .false.),
    or None without a namelist.
    """
    if args.namelist is None:
        return None
    for group, keys in nl.items():
        for key in ("ew_periodic", "ns_periodic"):
            if keys.get(key) is True:
                raise ValueError(
                    f"namelist {args.namelist}: &{group.upper()} {key} = .true.: periodic domains are not "
                    f"supported (the correction assumes open or closed sides only)"
                )
    flags = {}
    for key, default in (("offline_bulk_frc", True), ("offline_read_swflx", False)):
        v = namelist.get(nl, "offline_settings", key)
        if v is not None and not isinstance(v, bool):
            raise ValueError(
                f"namelist {args.namelist}: OFFLINE_SETTINGS {key} = {v!r} is not a logical"
            )
        flags[key] = (default if v is None else v, v is None)
    return flags


def _driver_switch_warnings(
    path: str | None, flags: dict[str, tuple[bool, bool]], swflx_source: str
) -> list[str]:
    """WARNING lines for the combinations of offline_bulk_frc / offline_read_swflx the driver stops on or does not
    honour for the swflx this correction was made with (README, The swflx contract).
    """
    (bulk, bulk_absent), (read, read_absent) = (
        flags["offline_bulk_frc"],
        flags["offline_read_swflx"],
    )
    where = f"WARNING: namelist {path}: "
    bulk_text = f"offline_bulk_frc = {_fortran(bulk)}" + (
        " (key absent: the driver default)" if bulk_absent else ""
    )
    out = []
    if swflx_source != "none" and not read:
        out.append(
            f"{where}the correction subtracts a saved swflx ({swflx_source}) but offline_read_swflx = .false."
            f"{' (key absent: the driver default)' if read_absent else ''}: the driver then does not add the saved P - E, "
            f'so the carried zeta misses it; set offline_read_swflx = .true. (README, "The swflx contract")'
        )
    name = swflx_source[len("saved:") :] if swflx_source.startswith("saved:") else None
    if read and name is not None and name != "swflx":
        out.append(
            f"{where}offline_read_swflx = .true. and the correction used the variable {name!r}: the driver reads a "
            f"variable named 'swflx', so the files the offline run reads must hold it under that name (rename or copy "
            f"{name!r} to swflx in them)"
        )
    if swflx_source == "none" and read:
        out.append(
            f"{where}offline_read_swflx = .true. but the correction subtracts no swflx (swflx_source 'none'): the driver "
            f"stops at start-up, because swflx_source 'none' requires offline_read_swflx = .false.; subtract the saved "
            f"swflx (--swflx / --swflx-from) or set offline_read_swflx = .false."
        )
    if bulk:
        out.append(
            f"{where}{bulk_text} together with offline_flux_cor: the driver stops at start-up; set offline_bulk_frc = "
            f".false. (the correction is made for the saved P - E or none, never the bulk recomputation)"
        )
        if read:
            out.append(
                f"{where}offline_read_swflx = .true. together with {bulk_text}: the driver stops at start-up (both would "
                f"set P - E); set offline_bulk_frc = .false."
            )
    return out


def _levels(path: str) -> int:
    with nc.Dataset(path) as d:
        if "s_rho" in d.dimensions:
            return len(d.dimensions["s_rho"])
        if "u" in d.variables and d["u"].ndim == 4:
            return d["u"].shape[1]
    raise ValueError(
        f"{path}: the number of vertical levels is unknown: no dimension 's_rho' and no 4-D variable 'u'"
    )


def _vertical(
    args: argparse.Namespace, grid: Grid, flux_from: str, paths: list[str]
) -> Vertical | None:
    """Vertical of the first physics file's N and the grid's (or file's) hc, theta_s, theta_b; None in ubar mode, which
    needs no sigma weights (sum_k sig_k = 1).
    """
    if flux_from == "ubar":
        return None
    nz = _levels(paths[0])
    phys_attrs = _attrs(paths[0])
    vals = {}
    for name, override in (
        ("hc", args.hc),
        ("theta_s", args.theta_s),
        ("theta_b", args.theta_b),
    ):
        vals[name], source = vertical_param(name, override, grid.attrs, phys_attrs)
        log(f"vertical coordinate: {name} = {vals[name]:g} (from the {source})")
    vert = Vertical(vals["hc"], vals["theta_s"], vals["theta_b"], nz)
    for p in paths:
        attrs = _attrs(p)
        if "Cs_w" in attrs:
            vert.check_cs_w(attrs["Cs_w"], p)
    return vert


def _units_attr(path: str, name: str) -> str | None:
    with nc.Dataset(path) as d:
        return d[name].getncattr("units") if "units" in d[name].ncattrs() else None


def _swflx(
    args: argparse.Namespace, grid: Grid, paths: list[str], used: list[Record]
) -> tuple[SwflxSeries | NoSwflx, str]:
    """(SwflxSeries or NoSwflx, provenance text).  The choice is always explicit when swflx data exists: --swflx NAME /
    --swflx-from files, or --swflx none; without either, physics files holding swflx are an error.
    """
    choice = None if args.swflx is None else args.swflx.strip()
    sources = args.swflx_from or []
    if choice is not None and choice.lower() == "none":
        if sources:
            raise ValueError(
                "--swflx none contradicts --swflx-from (no P - E, and P - E from files)"
            )
        return NoSwflx(), "--swflx none: P - E = 0"
    if choice is None and not sources:
        if check_variables(paths, optional=("swflx",)):
            raise ValueError(
                f"the physics files hold swflx (first: {paths[0]}): pass --swflx swflx to subtract it from the "
                f"correction or --swflx none to ignore it"
            )
        return (
            NoSwflx(),
            "no swflx in the physics files and no --swflx / --swflx-from: P - E = 0",
        )
    if choice == "auto":
        raise ValueError(
            "--swflx auto no longer exists: name the variable (--swflx swflx) or say --swflx none"
        )
    name = choice or "swflx"
    if sources:
        files = expand_paths(sources, "--swflx-from")
        check_variables(files, required=(name,), why="--swflx / --swflx-from")
        time_name = args.swflx_time_name or args.time_name
        recs = index_records(
            files,
            time_name,
            args.swflx_time_units,
            args.time_tol,
            what="swflx",
            options=("--swflx-time-name", "--swflx-time-units"),
        )
        separate = True
    else:
        files = paths
        check_variables(files, required=(name,), why="--swflx")
        time_name, recs, separate = args.time_name, list(used), False
    factors, how = {}, {}
    for p in files:
        factors[p], how[p] = swflx_factor(
            _units_attr(p, name), args.swflx_units, f"{p}: {name}"
        )
    for h in dict.fromkeys(how.values()):
        n = sum(v == h for v in how.values())
        log(f"swflx: variable {name}, {h} ({n} file{'s' if n > 1 else ''})")
    series = SwflxSeries(grid, name, recs, factors, time_name, args.time_tol, separate)
    where = (
        f"swflx file(s) with their own time axis ({time_name})"
        if separate
        else "the physics files"
    )
    return series, f"in {len(files)} {where}: {abbreviate(files)}"


def _open_sides(
    args: argparse.Namespace,
    nl: Namelist,
    grid: Grid,
    reader: PhysicsReader,
    plan: Plan,
) -> tuple[frozenset[str], str | None]:
    """(open sides, source).  Sides given on the command line (or auto-detected) must not contradict the namelist's obc_*."""
    from_nl, nl_text = None, None
    if args.namelist is not None:
        from_nl = sides.from_namelist(nl)
        absent = sides.absent_keys(nl)
        if len(absent) == 4:
            nl_text = f"default (.true.): the namelist {args.namelist} sets none of obc_west/east/south/north"
        else:
            nl_text = f"namelist {args.namelist}" + (
                f"; {', '.join(absent)} absent: default (.true.)" if absent else ""
            )
    choice = "auto" if args.open is None and from_nl is None else args.open
    if choice is None:
        return cast("frozenset[str]", from_nl), nl_text
    if choice.lower() != "auto":
        result = sides.parse_letters(choice)
        if from_nl is not None and result != from_nl:
            raise ValueError(
                f"--open {choice} ({sides.label(result)}) disagrees with the namelist {args.namelist}, whose "
                f"obc_west/east/south/north open {sides.label(from_nl)}: the run opens the namelist's sides, so "
                f"the correction must too (drop --open, or change one of them)"
            )
        return result, "command line (--open)" + (
            " (agrees with the namelist)" if from_nl is not None else ""
        )
    n = len(plan.used)
    recs = [reader.read(plan.used[i]) for i in sorted({0, n // 2, n - 1})]
    result, flux = sides.detect(grid, recs)
    text = (
        "auto-detected from the saved flow in the first, middle and last record; largest boundary flux m3/s: "
        + ", ".join(f"{s} {flux[s]:.3g}" for s in sides.SIDES)
    )
    if from_nl is not None:
        shut = [s for s in sides.SIDES if s in result and s not in from_nl]
        if shut:
            raise ValueError(
                f"--open auto: the saved flow crosses side(s) {''.join(shut)} (largest boundary flux m3/s: "
                + ", ".join(f"{s} {flux[s]:.3g}" for s in shut)
                + f") that the namelist {args.namelist} closes "
                f"(obc_* open {sides.label(from_nl)}): the run and the saved physics disagree"
            )
        text += f"; the namelist opens {sides.label(from_nl)} (sides without saved flow carry no correction either way)"
    return result, text


def _skipped_records(recs: list[Record], used: list[Record], tol: float) -> int:
    """How many physics records between the first and last used one the cadence leaves out."""
    inside = sum(1 for r in recs if used[0].t - tol <= r.t <= used[-1].t + tol)
    return max(0, inside - len(used))


def _size_advice(causes: dict[str, int]) -> str:
    """What can shrink the file, given what makes its intervals."""
    biggest = max(causes, key=lambda k: causes[k])
    if biggest == "swflx":
        return (
            f"swflx records make {causes['swflx']} of its intervals: thin the swflx series (--swflx-from a coarser file, or "
            f"save swflx less often); --cadence only thins the physics"
        )
    if biggest == "river":
        return (
            f"river records make {causes['river']} of its intervals: use a river file with fewer records inside the run, "
            f"or a shorter run"
        )
    return "use a coarser --cadence or a shorter run"


def _estimate_bytes(grid: Grid, nrecords: int) -> int:
    ny, nx = grid.h.shape
    return (
        nrecords * 6 * 8 * (ny * (nx - 1) + (ny - 1) * nx) // 2
    )  # 3 u fields and 3 v fields per record


def resolve(args: argparse.Namespace) -> Setup:
    nl = namelist.read_namelist(args.namelist) if args.namelist else {}
    dt, dt_src = _dt(args, nl)
    flux_from, flux_src = _flux_from(args, nl)
    flags = _check_namelist(args, nl)
    recs, start, end, cadence_s, used = select_physics(args)
    paths = list(dict.fromkeys(r.path for r in used))
    log(
        f"{len(recs)} physics records in {len({r.path for r in recs})} files, {len(used)} used"
    )
    check_variables(
        paths,
        required=("zeta",) + (("u", "v") if flux_from == "u" else ("ubar", "vbar")),
        why="needed by the chosen --flux-from",
    )
    grid = Grid.from_file(args.grid)
    rivers = (
        Rivers.empty()
        if args.river is None or args.river.lower() == "none"
        else Rivers.from_file(args.river, grid)
    )
    swflx, swflx_text = _swflx(args, grid, paths, used)
    reader = None
    try:
        protect = {
            os.path.realpath(p)
            for p in [args.grid]
            + ([rivers.path] if rivers.active else [])
            + [r.path for r in recs]
            + list(swflx.files)
        }
        if (
            os.path.realpath(args.out) in protect
            or os.path.realpath(os.path.splitext(args.out)[0] + ".json") in protect
        ):
            raise ValueError(f"--out {args.out} is one of the input files")
        vertical = _vertical(args, grid, flux_from, paths)
        rivers.check_covers(start, end, args.time_tol)
        swflx.check_covers(start, end)
        plan = make_plan(
            used,
            start,
            end,
            dt,
            args.time_tol,
            rivers.breakpoints(start, end) + swflx.breakpoints(start, end),
        )
        snaps = {
            "physics": plan.snaps.get("physics", 0.0),
            "river": plan.snaps.get("river", 0.0),
            "swflx": swflx.snap(plan.start, dt),
        }  # the swflx snap is computed here only; plan is not changed
        log(
            "time snaps onto the step grid (largest, s): "
            + ", ".join(f"{k} {v:.2e}" for k, v in snaps.items())
            + f" (--time-tol {args.time_tol:g} s)"
        )
        if max(snaps.values()) > SNAP_WARN:
            log(
                f"WARNING: a record time was moved by up to {max(snaps.values()):.2e} s onto the step grid (more than "
                f"{SNAP_WARN:g} s): the offline run reads the records at their own times"
            )
        steps = [s.steps for s in plan.subs]
        c = plan.causes
        log(
            f"{len(plan.subs)} correction intervals of {min(steps)}..{max(steps)} steps: {c['physics']} from the physics "
            f"records used"
            + "".join(
                f", +{n} from {k} records" for k, n in c.items() if k != "physics"
            )
        )
        nbytes = _estimate_bytes(grid, len(plan.subs) + 1)
        log(
            f"estimated output size: {nbytes / 1e9:.2f} GB ({len(plan.subs) + 1} records of 6 fields)"
        )
        free = check_free_disk(
            args.out, nbytes, "the correction file", enabled=not args.no_disk_check
        )
        log(
            "free disk check skipped (--no-disk-check)"
            if free is None
            else f"free disk in the output directory: {free / 1e9:.1f} GB"
        )
        if nbytes > SIZE_WARN:
            log(
                f"WARNING: the correction file will be about {nbytes / 1e9:.1f} GB (more than {SIZE_WARN / 1e9:g} GB): "
                + _size_advice(c)
            )
        skipped = _skipped_records(recs, used, args.time_tol)
        if skipped and not swflx.separate and swflx.source != "none":
            log(
                f"WARNING: --cadence {cadence_s:g} s skips {skipped} physics records that hold swflx: the P - E subtracted is "
                f"linear between the {len(used)} records used, so the online P - E between them is not seen (README: hourly "
                f"swflx thinned to 6 h drifts 4.1 mm in 12 h on the GOM2 case); --swflx-from with the unthinned swflx keeps it, "
                f"at the cost of more intervals"
            )
        reader = PhysicsReader(
            grid, vertical, flux_from, args.time_name, args.k_chunk, args.workers
        )
        open_sides, sides_src = _open_sides(args, nl, grid, reader, plan)
        rows = [
            ("dt", f"{dt:g} s", dt_src),
            ("flux-from", flux_from, flux_src),
            ("open sides", sides.label(open_sides), sides_src),
            ("swflx", swflx.source, swflx_text),
            (
                "cadence",
                "native" if cadence_s is None else f"{cadence_s:g} s",
                "default" if args.cadence is None else "command line",
            ),
            (
                "start",
                f"{plan.start:.12g} s",
                "default: first physics record" if args.start is None else "given",
            ),
            (
                "end",
                f"{plan.end:.12g} s",
                "default: last used physics record" if args.end is None else "given",
            ),
            (
                "river",
                os.path.abspath(rivers.path) if rivers.active else "none",
                "command line (--river)"
                if rivers.active
                else "no --river given: no river flux"
                if args.river is None
                else "--river none: no river flux",
            ),
            (
                "time-tol",
                f"{args.time_tol:g} s",
                "default" if args.time_tol == DEFAULT_TIME_TOL else "command line",
            ),
        ]
        if flags is not None:
            for key, default in (
                ("offline_bulk_frc", ".true."),
                ("offline_read_swflx", ".false."),
            ):
                value, absent = flags[key]
                rows.append(
                    (
                        f"namelist {key}",
                        _fortran(value),
                        f"driver default {default}, key absent"
                        if absent
                        else "namelist",
                    )
                )
        width = max(len(r[0]) for r in rows)
        log(
            "settings that change the result (value, where it comes from):\n"
            + "\n".join(f"    {n:<{width}}  {v}  [{src}]" for n, v, src in rows)
        )
        for line in (
            []
            if flags is None
            else _driver_switch_warnings(args.namelist, flags, swflx.source)
        ):
            log(line)
        if (
            args.namelist is not None
            and args.river is None
            and namelist.get(nl, "river_frc_settings", "river_source") is True
        ):
            log(
                f"WARNING: namelist {args.namelist}: river_source = .true. but no --river file was given: the river is being "
                f"treated as none, so its volume is part of the mismatch the correction removes (give --river to subtract it)"
            )
        base = {
            "tool_version": __version__,
            "tool_source_commit": SOURCE_COMMIT,
            "dt": dt,
            "start_time": plan.start,
            "end_time": plan.end,
            "open_sides": sides.label(open_sides),
            "flux_from": flux_from,
            "swflx_source": swflx.source,
            "cadence_s": 0.0 if cadence_s is None else cadence_s,
        }
        summary = dict(
            base,
            out=args.out,
            estimated_output_bytes=nbytes,
            time_tol_s=args.time_tol,
            time_snap_max_s=snaps,
            intervals_by_cause=dict(plan.causes),
            swflx_files=list(swflx.files),
            settings={n: {"value": v, "source": src} for n, v, src in rows},
        )
        meta = dict(
            base,
            title="offline_flux_cor correction (cstar flux_correction tool)",
            physics_files=abbreviate(paths),
            swflx_files=abbreviate(swflx.files),
            river_file=os.path.abspath(rivers.path) if rivers.active else "none",
        )
        if flags is not None:
            for key, (value, _) in flags.items():
                meta[f"namelist_{key}"] = "true" if value else "false"
        return Setup(
            grid,
            vertical,
            reader,
            swflx,
            plan,
            rivers,
            open_sides,
            dt,
            args.out,
            meta,
            summary,
        )
    except BaseException:
        if reader is not None:
            reader.close()
        swflx.close()
        raise
