"""Barotropic flux correction for the offline driver's offline_flux_cor (README.md next to this file).

Writes the CDF-5 correction file (du_cor0/1/2, dv_cor0/1/2, cor_time, global attribute dt) that makes the zeta the driver
carries follow the saved zeta, and a .json with the per-interval statistics.  --check replays the driver's carry steps
from the file written and reports the largest deviation from the saved zeta (it only reports: a large deviation does not
stop the file being written).

Times: seconds on the physics time axis (ocean_time converted with its units attribute), or YYYY-MM-DD[THH:MM:SS]
meaning seconds since 2000-01-01 00:00, the epoch of the ROMS files.

Nothing that changes the result is chosen silently: --flux-from (or --namelist), --dt (or --namelist) and, when any file holds
swflx, --swflx / --swflx-from must be given; every resolved setting is logged with its source.  The output is written as
OUT.partial and renamed when complete; the .json is written last.  The estimated size is checked against the free disk of
OUT's directory before any work, and the log counts the correction intervals by cause (physics, river and swflx records).
With --namelist the offline_bulk_frc and offline_read_swflx keys are read, stored as global attributes and checked against
the swflx the correction subtracts: the combinations the driver stops on or does not honour are logged as WARNINGs.
"""

import argparse
import resource
import sys
import time
from typing import Any

from cstar.applications.flux_correction.tool import (
    config,
    correction,
    disk,
    log,
    print_log,
)
from cstar.applications.flux_correction.tool.series import SWFLX_UNITS


def build_parser() -> argparse.ArgumentParser:
    p = argparse.ArgumentParser(
        description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter
    )
    p.add_argument(
        "--grid",
        required=True,
        help="grid file: h, pm, pn, mask_rho; hc, theta_s, theta_b as global attributes",
    )
    config.add_selection_arguments(p)
    p.add_argument(
        "--out",
        required=True,
        help="correction file to write (an existing file is overwritten)",
    )
    p.add_argument(
        "--dt",
        type=float,
        help="the run's time step (s); optional with --namelist (its &TIME_STEPPING dt), "
        "which must agree with it when both are given",
    )
    p.add_argument(
        "--river",
        help="river file (river_index, river_fraction, river_volume, river_time) or none (the default: no "
        "river flux; say none to mean it when the namelist has river_source = .true.)",
    )
    p.add_argument(
        "--namelist",
        help="the run namelist: dt, offline_ubar_from_u, offline_bulk_frc, offline_read_swflx, obc_west/east/south/north (driver "
        "defaults and stops as of claude/offline-0.18 at b68a830b); "
        "periodic domains are refused",
    )
    p.add_argument(
        "--open",
        help="open sides: auto, none or letters of WESN. Default: from --namelist when given, "
        "else auto (a side is open iff the saved flow crosses its boundary faces)",
    )
    p.add_argument(
        "--flux-from",
        choices=("u", "ubar"),
        help="REQUIRED unless --namelist is given (offline_ubar_from_u "
        ".true. = u, .false. or absent = ubar): the barotropic flux of the run is the vertical sum of u, v "
        "(driver offline_ubar_from_u = .true.) or ubar, vbar; must agree with the namelist when both are given",
    )
    p.add_argument(
        "--swflx",
        metavar="NAME|none",
        help="P - E (m/s, + rain): the variable NAME (default name swflx), read "
        "from the --phys files or from --swflx-from; 'none' = P - E is 0. Required when the physics files hold "
        "swflx; without it and without --swflx-from P - E is 0 only if no file holds swflx",
    )
    p.add_argument(
        "--swflx-from",
        action="append",
        metavar="PATH_OR_GLOB",
        help="files holding the swflx variable with a time "
        "axis of their own (repeatable), e.g. the surface-flux output of the run; P - E is linear in time between "
        "ITS records, and the correction is cut at each of them",
    )
    p.add_argument(
        "--swflx-time-name",
        help="time variable of the --swflx-from files (default: --time-name)",
    )
    p.add_argument(
        "--swflx-time-units",
        help="second, hour or day: overrides/supplies the units attribute of their time variable",
    )
    p.add_argument(
        "--swflx-units",
        choices=SWFLX_UNITS,
        help="units of swflx, overriding its units attribute; needed when the "
        "attribute is missing or is neither m/s nor cm/day",
    )
    p.add_argument(
        "--hc",
        type=float,
        help="overrides the vertical coordinate parameter of the grid/physics attributes",
    )
    p.add_argument("--theta-s", type=float, help="see --hc")
    p.add_argument("--theta-b", type=float, help="see --hc")
    p.add_argument(
        "--k-chunk",
        type=int,
        default=10,
        help="vertical levels read per block (default 10)",
    )
    p.add_argument(
        "--workers",
        type=int,
        default=2,
        help="dask threads for the vertical sums (default 2)",
    )
    p.add_argument(
        "--check",
        action="store_true",
        help="replay the driver with the written file and report the deviation",
    )
    disk.add_argument(p)
    return p


def peak_rss_mb() -> float:
    rss = resource.getrusage(
        resource.RUSAGE_SELF
    ).ru_maxrss  # bytes on macOS, kilobytes on Linux
    return rss / 2**20 if sys.platform == "darwin" else rss / 1024.0


def run(args: argparse.Namespace) -> dict[str, Any]:
    """Resolve the settings of the parsed `args`, write the correction file and its json; return the statistics.

    The one path the command line and the C-Star step both take.
    """
    t0 = time.time()
    setup = config.resolve(args)
    try:
        stats = correction.build(setup, check=args.check)
        if args.check:
            log(
                "replay with the driver steps: max |zeta carried - zeta saved| at physics records "
                f"{stats['check']['dz_rec']:.3e} m, over all steps {stats['check']['dz_all']:.3e} m"
            )
        stats["elapsed_s"], stats["peak_rss_mb"] = time.time() - t0, peak_rss_mb()
        path = correction.write_json(
            setup, stats
        )  # only after the correction file is in place
    finally:
        setup.close()
    log(f"wrote {args.out} ({stats['records']} records) and {path}")
    log(
        f"summary: intervals {len(stats['intervals'])}, solve_resid_max {stats['solve_resid_max']:.2e}, "
        f"mismatch_max_m {stats['mismatch_max_m']:.3e}, correction Courant max {stats['cor_courant_max']:.2e}, "
        f"check {stats.get('check')}, "
        f"peak RSS {stats['peak_rss_mb']:.0f} MB, elapsed {stats['elapsed_s']:.1f} s"
    )
    return stats


def main(argv: list[str] | None = None) -> dict[str, Any]:
    """Parse the command line `argv` and `run` it, printing the log lines with a time stamp."""
    print_log()
    return run(build_parser().parse_args(argv))
