"""Tier 3: the offline nested chain, end to end through the ``cstar`` CLI.

A tiny CDR-LiTE parent and child run online and then again offline on their saved
physics, the child's export feeding the parent through the upscaler. The workplan
(`write_workplan`) has two halves on one pair of grids (the nesting example's 400 km
parent and 100 km child, 24 x 24 x 10 cells, two MPI ranks each, no MARBL, ucla-roms
``claude/offline-0.18`` by branch name):

Online (the nesting example's shape, `forge_blueprint`):

- ``parent`` (``bgc_mode: none``, one open boundary, as for ``parent_up``) runs from the registry's GLORYS record, writes the
  child's boundaries and an hourly restart. ``nest_ic`` turns its restart at `CHILD_START`
  into the child's initial conditions.
- ``child`` (CDR-LiTE, an alkalinity release in its last interior column, 2 km from the east
  open boundary) runs from `CHILD_START` to `CHILD_END`. Every time step it saves the physics
  the offline driver reads (``output_his``, and the surface flux ``output_flx_his``), it writes
  the ``_cdrtrc`` tracers every `WINDOW` and the ``_uscl`` export in `WINDOW` means, and it
  restarts every hour.
- ``upscale_on`` turns the child's ``_uscl`` into CDR forcing on the parent grid.
- ``parent_up`` is the online parent of the chain: CDR-LiTE in the ``upscaled`` CDR mode, it
  runs from the ``parent`` restart at `CHILD_START` to `CHILD_END` with that forcing, saves its
  physics every step as the child does, and restarts every hour.

Offline (`offline_step`), from the online restarts at `OFFLINE_START`, one hour after the
children start (the saved surface flux starts one step after a run does, so the offline
runs start at the first restart after it) to `OFFLINE_END`, a window before the saved
physics ends (an offline run reads the record after its end, and a window that does not
complete writes no ``_uscl`` record):

- ``child_off`` runs the child offline on the ``child`` physics with ``do_upscale``, its
  boundaries from the online ``parent`` (``nest-from``): it writes ``_uscl`` and ``_cdrtrc``.
- ``upscale_off`` turns its ``_uscl`` into CDR forcing on the parent grid.
- ``parent_off`` runs the parent offline on the ``parent_up`` physics with that forcing, from
  the ``parent_up`` restart (``continue-from``) one hour later, at `PARENT_OFFLINE_START`.
- ``parent_off_nogas`` is ``parent_off`` with a carbonate sensitivity file that gives no gas
  exchange (``ddic_dco2`` of zero, which ROMS treats as no exchange). DIC1 has the parent's own
  air-sea uptake besides what the child exports, which a 600 s snapshot cannot give to
  roundoff, so this run is where the DIC1 inventory is checked exactly.

The ROMS steps wait for one another, so the module never starts more than two MPI ranks.

The gates, for ALK (``CDR_OAE_ALK1``) and DIC (``CDR_OAE_DIC1``), derive their record counts
from the dates (`window_begins`, `record_times_s`) and compare every record:

- every step is Done and every ROMS log is clean;
- the offline child's export and column inventory against the online child's, as ucla-roms
  R7 gated them (`CHILD_EXPORT_MIN_SS`, `CHILD_INVENTORY_MIN_SS`, `child_skill`);
- the upscaled forcing carries what the offline child exported, window by window;
- the offline parent's inventory is its starting inventory plus the forcing integrated over the
  same interval, to roundoff (`parent_budget`). The parents have every side open (`PARENT_OPEN_SIDES`) and the release is far from each
  edge, so nothing leaves; the online parent obeys the same budget (the control that the
  accounting is right);
- the offline parent's CDR fields against the online parent's, by the skill of
  ``test_offline_cdr_lite_workplan`` (`PARENT_MIN_SKILL`).

A run needs the conda environment activated (``CONDA_PREFIX`` is the environment's), network
access to the ucla-roms branch on GitHub, and a few GB under pytest's ``--basetemp``. No
ucla-roms release carries the offline driver yet, so the module is skipped unless
``CSTAR_IT_ROMS_REF=claude/offline-0.18`` is set.
"""

import copy
import typing as t
from collections.abc import Iterator
from dataclasses import dataclass
from datetime import datetime, timedelta
from pathlib import Path

import numpy as np
import pytest
import yaml

from cstar.roms.file_system import GENERATED_NAMELIST_NAME
from cstar.tests.integration_tests.cases import ROMS_REF
from cstar.tests.integration_tests.cli_harness import (
    DONE,
    kill_run,
    run_log_tails,
)
from cstar.tests.integration_tests.extended.test_nesting_upscaling_cdr_lite_workplan import (
    CDR_TRACERS,
    SENSITIVITY_PERIOD,
    forge_blueprint,
    tracer_names,
)
from cstar.tests.integration_tests.extended.test_nesting_upscaling_workplan import (
    EXAMPLE_DIR,
    ROMS_FAILURE_PATTERN,
    NestingRun,
    assert_status_shows_done,
    open_dataset,
    schedule_and_wait,
)
from cstar.tests.integration_tests.extended.test_offline_cdr_lite_workplan import (
    DDIC_DCO2,
    ROMS_BRANCH,
    layer_thickness,
    read_series,
    scratch_homes,  # noqa: F401  (an autouse fixture: the test process's C-Star homes)
    tracer_skill,
    write_carbonate_sensitivity,
)

if t.TYPE_CHECKING:
    from cstar.applications.forge.namelist_model import BgcMode

pytestmark = [
    pytest.mark.requires_tools(
        "nccopy", "mpirun", "mpifort or gfortran", "GNU timeout or gtimeout"
    ),
    pytest.mark.skipif(
        ROMS_REF != ROMS_BRANCH,
        reason=(
            f"ucla-roms {ROMS_REF} has no offline driver, and no release does yet: run "
            f"this module with CSTAR_IT_ROMS_REF={ROMS_BRANCH}"
        ),
    ),
]

RUN_ID = "offline-nested-chain-it"
FORGE_STEPS = ("forge_parent", "forge_child", "forge_parent_up")
ONLINE_STEPS = ("parent", "child", "parent_up")
OFFLINE_STEPS = ("child_off", "parent_off", "parent_off_nogas")
ROMS_STEPS = (*ONLINE_STEPS, *OFFLINE_STEPS)
STEPS = (
    *FORGE_STEPS,
    "parent",
    "nest_ic",
    "child",
    "upscale_on",
    "parent_up",
    "child_off",
    "upscale_off",
    "parent_off",
    "parent_off_nogas",
)
"""The workplan's steps in the order it lists them (and, with one more edge, runs them)."""
ALL_DONE = dict.fromkeys(STEPS, DONE)
BGC_MODES: dict[str, "BgcMode"] = {
    "forge_parent": "none",
    "forge_child": "cdr_lite",
    "forge_parent_up": "cdr_lite",
}
FORGE_OF = {
    "parent": "forge_parent",
    "child": "forge_child",
    "parent_up": "forge_parent_up",
    "child_off": "forge_child",
    "parent_off": "forge_parent_up",
    "parent_off_nogas": "forge_parent_up",
}
"""The Forge step whose blueprint (and grid) each ROMS step runs."""

REFERENCE = datetime(2000, 1, 1)
"""The model reference date of the example's blueprints."""
PARENT_START = datetime(2012, 1, 1, 12)
"""The first record of the registry's GLORYS extract, where the parent starts."""
CHILD_START = PARENT_START + timedelta(hours=6)
"""Where the child and ``parent_up`` start, from the ``parent`` restart there."""
CHILD_END = CHILD_START + timedelta(hours=8)
"""Where the online child and ``parent_up`` end."""
PARENT_END = CHILD_END + timedelta(hours=1)
"""Where the online parent ends: the child's boundary file needs a record after its end."""
OFFLINE_START = CHILD_START + timedelta(hours=1)
"""Where every offline run starts: the first restart after the saved surface flux begins."""
WINDOW = timedelta(seconds=600)
"""The period of the ``_cdrtrc`` records and the length of the ``_uscl`` windows."""
PARENT_OFFLINE_START = OFFLINE_START + timedelta(hours=1)
"""Where the offline parent starts. A ucla-roms restart reuses the forcing record pair stored in
it, which for the CDR forcing is (t - 10 min, t), so a run needs a forcing record before its
start; the CDR export the offline parent reads starts at 19:00, so its first restart with a usable
pair is 20:00."""
OFFLINE_END = CHILD_END - WINDOW
"""Where every offline run stops: the history needs a record after it, and the last window ends
here."""
PARENT_DT = 60.0
CHILD_DT = 30.0
RESTART_PERIOD = 3600.0
"""The online runs' restart period. ROMS stops unless each output file's rollover (its
records times their period) divides it, so every stream has one hour per file."""
RELEASE_FLUX = 2.0e6
"""The alkalinity release (meq/s), constant over the child's run."""
PARTITIONING = {"n_procs_x": 2, "n_procs_y": 1, "auto_tiling": False, "n_cores": None}
"""Two MPI ranks."""
SIDES = ("west", "east", "south", "north")
OBC_KEYS = tuple(f"obc_{side}" for side in SIDES)
PARENT_OPEN_SIDES = SIDES
"""The open sides of the parents: all four. The release must then sit far from every parent
edge, or its tracer reaches an open side and leaves the parent, which breaks the parent's
inventory budget (ucla-roms R7 and run 1: the east rim, 92 km from the release, held 2e-4 of
the maximum). A parent with no open side segfaults in ucla-roms, and one with only the west
side open (308 km from the release) was exact but made the child export drift, so the child is
placed instead (see the comment on the child's grid in the example blueprint)."""
CHILD_CENTER = {"center_lon": -8.22, "center_lat": 59.91}
"""The child's centre, moved from the example's (6.5 W, 60.4 N), which puts the release 92 km
from the parent's east edge. The parent is 400 km square about (7.5 W, 60.0 N). The release is
2.1 km inside the child's east edge (`release_site`), about 8 km east and 12 km south of the
parent's centre, so its distances to the parent's edges are 208 km (west), 192 km (east),
188 km (south) and 212 km (north), each at least 180 km
(``test_the_release_is_far_from_every_parent_edge`` computes and prints them). The child lies
wholly inside the parent, over 600 to 1400 m of water and 790 m at the release; the example's
site has about 700 m."""
OFFLINE_PARENT_ZETA_MODE = "carry"
"""``offline_zeta_mode`` of the offline parents. The default, ``diagnose``, restarts each step
from the saved free surface, so the inventory jumps by about the sum of area * T * dzeta * Hz / H
wherever there is tracer: it does not conserve inventory by design (ucla-roms
``docs/model_settings/offline_tracers.md``, section 3). ``carry`` conserves it to roundoff, which
the budget gate needs, but its free surface drifts from the saved one (about 1.3e-3 m by 5.8 h
in ucla-roms' own check), which the parent skill gate sees. ``child_off`` stays in
``diagnose``."""
RIM_WIDTH = 3

ALK, DIC = CDR_TRACERS
USCL_GLOB = "*_uscl.*.nc"
CDRTRC_GLOB = "*_cdrtrc.*.nc"
HIS_GLOB = "output_his.*.nc"

CHILD_INVENTORY_MIN_SS = 99.95
"""The lowest skill (percent) of the offline child's column inventory (``int_z_<tracer>``) at
any record after its first hour: ucla-roms R7's level for a release at the open boundary."""
CHILD_EXPORT_MIN_SS = 99.9
"""The lowest skill (percent) of the offline child's ``_uscl`` export in any window after its
first hour: ucla-roms R7's level."""
AFTER_HOUR = timedelta(hours=1)
"""The offline child's first hour is left out of its skill, as in R7."""
MIN_EXPORT_WINDOWS = 12
"""The fewest windows after the first hour in which the online child's export is not zero: a
gate on an export that is zero compares nothing."""
PARENT_MIN_SKILL = 99.99
"""The lowest skill (percent) of the offline parent's CDR fields at any record: item 8's."""
BUDGET_RTOL = 1e-10
"""How far (relative to the mass added) the offline parent's inventory may be from its starting
inventory plus the integrated forcing, and the forcing from the child's export. ucla-roms R7
measured 2.5e-13."""
SHIFT_DETECTED_RTOL = 1e-3
"""The relative budget error a one-window shift of the forcing must cause (a control)."""


# ----------------------------------------------------------------------------------
# dates and record counts
# ----------------------------------------------------------------------------------


def model_seconds(when: datetime) -> int:
    """``when`` in seconds since the model reference date."""
    return round((when - REFERENCE).total_seconds())


def window_begins(
    start: datetime = OFFLINE_START, end: datetime = OFFLINE_END
) -> np.ndarray:
    """The model time (s) at which each `WINDOW` from ``start`` to ``end`` begins."""
    return np.arange(
        model_seconds(start), model_seconds(end), round(WINDOW.total_seconds())
    )


def record_times_s(start: datetime, end: datetime) -> np.ndarray:
    """The model times (s) of the `_cdrtrc` records of a run from ``start`` to ``end``: every
    `WINDOW` from one after its start to its end.
    """
    return window_begins(start, end) + round(WINDOW.total_seconds())


# ----------------------------------------------------------------------------------
# inputs
# ----------------------------------------------------------------------------------


def _iso(when: datetime) -> str:
    return when.isoformat(sep=" ")


def release_site(grid_kwargs: dict[str, t.Any]) -> tuple[float, float]:
    """The longitude and latitude of the child's last interior rho column, mid-way along it.

    That column is half a cell (2 km here) inside the east open boundary, where ucla-roms R7
    placed its release: the tracer leaves the domain at once, so the child's export is large
    in every window and the gates compare something.

    Returns
    -------
    tuple
        Longitude (degrees east, -180 to 180) and latitude.
    """
    from roms_tools import Grid

    keys = ("nx", "ny", "size_x", "size_y", "center_lon", "center_lat", "rot")
    ds = Grid(**{k: grid_kwargs[k] for k in keys}).ds
    eta, xi = grid_kwargs["ny"] // 2, grid_kwargs["nx"]
    lon = float(ds["lon_rho"][eta, xi])
    return (lon + 180.0) % 360.0 - 180.0, float(ds["lat_rho"][eta, xi])


def tutorial_blueprint(step: str) -> dict[str, t.Any]:
    """The example's blueprint of ``step``, changed to this test's window and outputs.

    ``forge_blueprint`` of the CDR-LiTE nesting test resolves it again from the dict. Here the
    example's run window, partitioning and output settings are replaced:

    - every online run restarts hourly, and the extract file of the parent holds one hour;
    - ``forge_child`` and ``forge_parent_up`` save the offline driver's inputs every time step
      (``output_his`` with ``wrt_aks`` and without the mixing coefficients ROMS refuses
      offline, the surface flux ``output_flx_his``, temperature and salinity), one hour per file;
    - the CDR-LiTE tracers are written as snapshots every `WINDOW` (``do_avg`` off), with the
      vertical integrals and sources, one hour per file;
    - the child's ``_uscl`` export is in `WINDOW` means, one hour per file;
    - the child's alkalinity release runs the whole `CHILD_START` to `CHILD_END` window.

    Returns
    -------
    dict
        The example's blueprint with the changes.
    """
    blueprint = copy.deepcopy(
        yaml.safe_load((EXAMPLE_DIR / f"{step}.yaml").read_text())
    )
    run, domain, settings = (
        blueprint["run"],
        blueprint["domain"],
        blueprint["model_settings"],
    )
    assert datetime.fromisoformat(run["model_reference_date"]) == REFERENCE
    start, end = {
        "forge_parent": (PARENT_START, PARENT_END),
        "forge_child": (CHILD_START, CHILD_END),
        "forge_parent_up": (PARENT_START, CHILD_END),
    }[step]
    run["start_date"], run["end_date"] = start.isoformat(), end.isoformat()
    domain["partitioning"] = dict(PARTITIONING)
    if step == "forge_child":
        domain["grid_kwargs"].update(CHILD_CENTER)
    for child in (domain.get("children") or {}).values():
        child["grid_kwargs"].update(CHILD_CENTER)
    if step != "forge_child":
        domain["open_boundaries"] = {side: side in PARENT_OPEN_SIDES for side in SIDES}

    dt = domain["dt"]
    per_hour = round(RESTART_PERIOD / dt)
    ocean = settings["ocean_vars"]
    ocean.update(wrt_file_rst=True, output_period_rst=RESTART_PERIOD, nrpf_rst=1)
    if step != "forge_parent":
        ocean.update(
            wrt_file_his=True,
            output_period_his=dt,
            nrpf_his=per_hour,
            wrt_aks=True,
            wrt_akt=False,
            wrt_avg_akt=False,
        )
        settings["surf_flux"].update(
            wrt_swflx=True, sflx_avg=False, output_period=dt, nrpf=per_hour
        )
        settings["ts_output"].update(wrt_temp=True, wrt_salt=True)
    # the `_cdrtrc` stream takes the period and file length of the `_cdr` one
    settings["cdr_output"].update(
        output_period=WINDOW.total_seconds(),
        nrpf=round(RESTART_PERIOD / WINDOW.total_seconds()),
    )
    settings["cdr_lite_output"].update(do_avg=False, wrt_tracers=True, wrt_sources=True)
    if domain["children"]:
        settings["extract_data"]["nrpf"] = 1
    if step == "forge_child":
        settings["upscale_output"].update(
            do_upscale=True,
            output_period_uscl=WINDOW.total_seconds(),
            nrpf_uscl=round(RESTART_PERIOD / WINDOW.total_seconds()),
        )
        lon, lat = release_site(domain["grid_kwargs"])
        forcing = blueprint["cdr"]["cdr_forcing"]
        forcing["start_time"], forcing["end_time"] = start.isoformat(), end.isoformat()
        (release,) = forcing["releases"]
        release.update(
            lon=lon,
            lat=lat,
            times=[start.isoformat(), end.isoformat()],
            tracer_fluxes={"ALK": [RELEASE_FLUX, RELEASE_FLUX]},
        )
    return blueprint


def roms_step(
    name: str,
    depends_on: list[str],
    *,
    directives: dict[str, t.Any] | None = None,
    blueprint_overrides: dict[str, t.Any] | None = None,
) -> dict[str, t.Any]:
    """One ``ucla_roms`` step of the workplan, running the Forge blueprint of `FORGE_OF`."""
    step: dict[str, t.Any] = {
        "name": name,
        "application": "ucla_roms",
        "blueprint": {"from_step": FORGE_OF[name]},
        "depends_on": depends_on,
        "compute_overrides": {"local": {"max_walltime": "01:00:00"}},
    }
    if directives:
        step["directives"] = directives
    if blueprint_overrides:
        step["blueprint_overrides"] = blueprint_overrides
    return step


def offline_step(
    name: str,
    depends_on: list[str],
    *,
    physics: str,
    restart: str,
    sensitivity: Path,
    start: datetime = OFFLINE_START,
    forcing: str | None = None,
    nest: str | None = None,
    zeta_mode: str = "diagnose",
) -> dict[str, t.Any]:
    """One offline ``ucla_roms`` step: the Forge blueprint run offline from `OFFLINE_START`.

    It reads the saved physics and surface flux of the online step ``physics``, starts from the
    restart of ``restart`` at ``start``, reads the carbonate sensitivities of
    ``sensitivity``, and ends at `OFFLINE_END`. ``forcing`` names the upscaler step whose
    ``upscaled_cdr.nc`` is the step's CDR forcing; ``nest`` the online parent that wrote its
    boundaries (an offline parent writes none). ``zeta_mode`` is ``offline_zeta_mode``.

    Returns
    -------
    dict
        The step as written to the workplan YAML.
    """
    directives: dict[str, t.Any] = {
        "offline-physics-from": {"step": physics, "swflx": "history"},
        "carbonate-sensitivity-from": {"path": str(sensitivity)},
        "continue-from": {"step": restart, "timestamp": _iso(start)},
    }
    if nest:
        directives["nest-from"] = {"step": nest}
    overrides: dict[str, t.Any] = {
        "namelist_overrides": {
            "offline_settings": {
                "offline": True,
                "offline_bulk_frc": False,
                "offline_read_swflx": True,
                "offline_zeta_mode": zeta_mode,
            }
        },
        "runtime_params": {"end_date": _iso(OFFLINE_END)},
    }
    if forcing:
        overrides["cdr_forcing"] = {
            "data": [{"location": f"{{{{output_dir: {forcing}}}}}/upscaled_cdr.nc"}]
        }
    return roms_step(
        name, depends_on, directives=directives, blueprint_overrides=overrides
    )


def write_workplan(path: Path, data: dict[str, Path]) -> Path:
    """Write the workplan, its Forge blueprints and the carbonate sensitivity files beside ``path``.

    The steps wait for one another where the data needs it and, besides, ``child_off`` waits
    for ``parent_up`` and ``parent_off_nogas`` for ``parent_off``, so that two ROMS steps never
    run at once.

    Returns
    -------
    Path
        ``path``.
    """
    blueprints: dict[str, dict[str, t.Any]] = {}
    for step, mode in BGC_MODES.items():
        blueprints[step] = forge_blueprint(
            tutorial_blueprint(step), mode, data, roms_ref_is_branch=True
        )
        (path.parent / f"{step}.yaml").write_text(
            yaml.safe_dump(blueprints[step], sort_keys=False)
        )
    sensitivity = {
        name: write_carbonate_sensitivity(
            path.parent / "carbonate_sensitivity" / name,
            blueprints[forge],
            ddic_dco2=0.0 if name == "parent_nogas" else DDIC_DCO2,
        )
        for name, forge in (
            ("child", "forge_child"),
            ("parent", "forge_parent_up"),
            ("parent_nogas", "forge_parent_up"),
        )
    }
    walltime = {"local": {"max_walltime": "01:00:00"}}
    forge_deps: dict[str, list[str]] = {
        "forge_parent": [],
        "forge_child": ["forge_parent"],
        "forge_parent_up": ["forge_parent"],
    }
    steps: list[dict[str, t.Any]] = [
        {
            "name": step,
            "application": "forge",
            "blueprint": str(path.parent / f"{step}.yaml"),
            "depends_on": deps,
            "compute_overrides": walltime,
        }
        for step, deps in forge_deps.items()
    ]
    for forge_step in steps:
        if not forge_step["depends_on"]:
            del forge_step["depends_on"]
    steps += [
        roms_step("parent", ["forge_parent"]),
        {
            "name": "nest_ic",
            "application": "nest_ic",
            "blueprint": "inline",
            "depends_on": ["parent", "forge_child"],
            "blueprint_overrides": {
                "parent_grid": "{{root_dir: forge_parent}}/input_data/nest-tiny-parent_grid.nc",
                "parent_rst": f"{{{{output_dir: parent}}}}/output_rst.{CHILD_START:%Y%m%d%H%M%S}.nc",
                "child_grid": "{{root_dir: forge_child}}/input_data/nest-tiny-child_grid.nc",
            },
            "compute_overrides": walltime,
        },
        roms_step(
            "child",
            ["forge_child", "nest_ic", "parent"],
            directives={
                "continue-from": {"step": "nest_ic"},
                "nest-from": {"step": "parent"},
                "carbonate-sensitivity-from": {"path": str(sensitivity["child"])},
            },
        ),
        upscaler_step("upscale_on", "child"),
        roms_step(
            "parent_up",
            ["forge_parent_up", "upscale_on", "parent"],
            directives={
                "continue-from": {"step": "parent", "timestamp": _iso(CHILD_START)},
                "carbonate-sensitivity-from": {"path": str(sensitivity["parent"])},
            },
            blueprint_overrides={
                "cdr_forcing": {
                    "data": [{"location": "{{output_dir: upscale_on}}/upscaled_cdr.nc"}]
                },
            },
        ),
        offline_step(
            "child_off",
            ["forge_child", "child", "parent", "parent_up"],
            physics="child",
            restart="child",
            sensitivity=sensitivity["child"],
            nest="parent",
        ),
        upscaler_step("upscale_off", "child_off"),
        offline_step(
            "parent_off",
            ["forge_parent_up", "parent_up", "upscale_off"],
            physics="parent_up",
            restart="parent_up",
            sensitivity=sensitivity["parent"],
            start=PARENT_OFFLINE_START,
            forcing="upscale_off",
            zeta_mode=OFFLINE_PARENT_ZETA_MODE,
        ),
        offline_step(
            "parent_off_nogas",
            ["forge_parent_up", "parent_up", "upscale_off", "parent_off"],
            physics="parent_up",
            restart="parent_up",
            sensitivity=sensitivity["parent_nogas"],
            start=PARENT_OFFLINE_START,
            forcing="upscale_off",
            zeta_mode=OFFLINE_PARENT_ZETA_MODE,
        ),
    ]
    assert [s["name"] for s in steps] == list(STEPS), [s["name"] for s in steps]
    workplan = {
        "name": RUN_ID,
        "description": (
            "A tiny CDR-LiTE parent and child, online and then offline on their saved "
            "physics, the child's export upscaled into the offline parent"
        ),
        "state": "draft",
        "compute_environment": {"launcher": "local"},
        "steps": steps,
    }
    path.write_text(yaml.safe_dump(workplan, sort_keys=False))
    return path


def upscaler_step(name: str, child: str) -> dict[str, t.Any]:
    """An ``upscaler`` step that turns the ``_uscl`` files of the ROMS step ``child``
    into CDR forcing for the parent grid.
    """
    return {
        "name": name,
        "application": "upscaler",
        "blueprint": "inline",
        "depends_on": [child],
        "blueprint_overrides": {"uscl_file_location": f"{{{{output_dir: {child}}}}}"},
        "compute_overrides": {"local": {"max_walltime": "00:30:00"}},
    }


# ----------------------------------------------------------------------------------
# the run
# ----------------------------------------------------------------------------------


@pytest.fixture(scope="module")
def run(
    integration_test_data: dict[str, Path],
    cstar_shim: Path,
    tmp_path_factory: pytest.TempPathFactory,
) -> Iterator[NestingRun]:
    """Schedule the workplan once for the module and wait for every step to finish.

    Prints the wall time from ``workplan submit`` to the last sentinel; ``-s`` shows it.

    Yields
    ------
    NestingRun
        The finished run. Any step proxy still running at teardown is stopped.
    """
    root = tmp_path_factory.mktemp("offline_nested_chain")
    state_home = root / "state"
    try:
        finished = schedule_and_wait(
            integration_test_data,
            cstar_shim,
            root,
            write=write_workplan,
            run_id=RUN_ID,
            steps=STEPS,
        )
    except BaseException:
        kill_run(state_home, RUN_ID, STEPS)
        raise
    print(
        f"\noffline nested chain: {finished.wall_seconds / 60:.1f} min "
        f"({finished.wall_seconds:.0f} s) with ucla-roms {ROMS_BRANCH}"
    )
    yield finished
    kill_run(state_home, RUN_ID, STEPS)


# ----------------------------------------------------------------------------------
# reading the run
# ----------------------------------------------------------------------------------


def forge_blueprint_of(run: NestingRun, step: str) -> dict[str, t.Any]:
    """The Forge blueprint the workplan was written with for the ROMS step ``step``."""
    return yaml.safe_load((run.data_home.parent / f"{FORGE_OF[step]}.yaml").read_text())


@dataclass(frozen=True)
class GridInfo:
    """The horizontal grid of a Forge step, as ucla-roms reads it."""

    h: np.ndarray
    area: np.ndarray
    wet: np.ndarray
    s_grid: dict[str, t.Any]


def read_grid(run: NestingRun, step: str) -> GridInfo:
    """The depth, cell area (m2), wet mask and vertical grid of the grid ``step`` ran on."""
    import xarray as xr

    forge = FORGE_OF[step]
    (path,) = (run.root(forge) / "input_data").glob("*_grid.nc")
    with xr.open_dataset(path) as ds:
        return GridInfo(
            h=ds["h"].values,
            area=1.0 / (ds["pm"].values * ds["pn"].values),
            wet=ds["mask_rho"].values > 0,
            s_grid=forge_blueprint_of(run, step)["domain"]["grid_kwargs"],
        )


def seconds(times: np.ndarray) -> np.ndarray:
    """Model times rounded to whole seconds."""
    return np.rint(times).astype(np.int64)


def positions(of: np.ndarray, in_: np.ndarray) -> np.ndarray:
    """Where each of ``of`` is in ``in_`` (both sorted whole seconds); every one must be there."""
    index = np.searchsorted(in_, of)
    assert (index < in_.size).all() and (in_[index] == of).all(), (of[:3], in_[:3])
    return index


def read_export(
    run: NestingRun, step: str, tracer: str
) -> tuple[np.ndarray, np.ndarray]:
    """The ``_uscl`` export of ``tracer`` by ``step``, window by window.

    Returns
    -------
    tuple
        The model time (s) at which each window begins, and the rate (meq/s, as the files
        hold it) of every boundary cell of every open side, shape ``(windows, cells)``.
    """
    import xarray as xr

    begins, rows = [], []
    files = run.outputs(step, USCL_GLOB)
    assert files, sorted(p.name for p in (run.root(step) / "output").iterdir())
    for path in files:
        with xr.open_dataset(path, decode_times=False) as ds:
            begins.append(seconds(ds["avg_begin_time"].values))
            parts = [
                ds[name].values.reshape(ds.sizes["time"], -1)
                for name in (f"{tracer}_add_{side}" for side in SIDES)
                if name in ds
            ]
            assert parts, f"{path.name} has no {tracer}_add_<side>"
            rows.append(np.concatenate(parts, axis=1))
    export = np.concatenate(rows)
    assert np.isfinite(export).all(), f"{step}: {tracer} export is not finite"
    return np.concatenate(begins), export


def read_fields(
    run: NestingRun, step: str, variable: str
) -> tuple[np.ndarray, np.ndarray]:
    """The ``_cdrtrc`` ``variable`` of ``step`` at every record: the model times (s) and the
    values, stacked along time.
    """
    files = run.outputs(step, CDRTRC_GLOB)
    assert files, sorted(p.name for p in (run.root(step) / "output").iterdir())
    times, fields = read_series(files, [variable])
    return seconds(times), fields[variable]


def skill_pct(online: np.ndarray, offline: np.ndarray) -> float:
    """SS = 1 - rms(online - offline) / rms(online), in percent: NaN if ``online`` is all zero.

    The rms is over every value of the record, as ucla-roms R7 took it.
    """
    norm = np.sqrt(np.mean(online**2))
    if not norm > 0:
        return float("nan")
    return float(100.0 * (1.0 - np.sqrt(np.mean((online - offline) ** 2)) / norm))


@dataclass(frozen=True)
class ChildSkill:
    """The offline child's skill against the online child's, per `_uscl` window and record."""

    window_begins: np.ndarray
    export: np.ndarray
    record_times: np.ndarray
    inventory: np.ndarray


def child_skill(run: NestingRun, tracer: str) -> ChildSkill:
    """The skill of ``child_off`` against ``child`` for ``tracer``, at every window and record.

    The export is each window's flux of every cell of every open side (``<tracer>_add_<side>``);
    the column inventory is ``int_z_<tracer>``. The online run's windows and records are matched
    to the offline run's by model time, and the offline run's must be exactly `window_begins`
    and `record_times_s`: nothing is left out. A window or record in which the online value
    is zero everywhere has no skill (NaN).
    """
    b_on, x_on = read_export(run, "child", tracer)
    b_off, x_off = read_export(run, "child_off", tracer)
    np.testing.assert_array_equal(b_off, window_begins(), err_msg="windows compared")
    i_on = positions(b_off, b_on)
    export = np.array([skill_pct(x_on[i], x_off[k]) for k, i in enumerate(i_on)])

    t_on, f_on = read_fields(run, "child", f"int_z_{tracer}")
    t_off, f_off = read_fields(run, "child_off", f"int_z_{tracer}")
    np.testing.assert_array_equal(
        t_off, record_times_s(OFFLINE_START, OFFLINE_END), err_msg="records compared"
    )
    i_on = positions(t_off, t_on)
    inventory = np.array(
        [skill_pct(f_on[i].ravel(), f_off[k].ravel()) for k, i in enumerate(i_on)]
    )
    return ChildSkill(b_off, export, t_off, inventory)


def upscaled_flux(path: Path, tracer: str) -> tuple[np.ndarray, np.ndarray]:
    """The forcing ``tracer`` flux of the upscaled CDR forcing file ``path``, summed over its
    depth and profile axes, with the model time (s) each record is held from.

    The closing record (zero flux, which ROMS never applies) is left out.

    Returns
    -------
    tuple
        The model times (s) the records begin, and the fluxes (meq/s).
    """
    column = tracer_names(path).index(tracer)
    with open_dataset(path) as ds:
        profile = ds["cdr_trcflx_profile"]
        flux = (
            profile.isel({profile.dims[2]: column})
            .sum(("s_rho", "ncdr_prof"), skipna=False)
            .values
        )
        times = ds["cdr_time"].values
    assert not flux[-1].any(), "the closing record is not zero"
    return seconds(times[:-1] * 86400.0), flux[:-1]


def integrated_forcing(
    begins: np.ndarray, flux: np.ndarray, start: int, times: np.ndarray
) -> np.ndarray:
    """The forcing integrated from ``start`` to each of ``times`` (meq).

    ``flux`` (meq/s) is held from each of ``begins`` (s) for one `WINDOW`, as ROMS holds a
    ``cdr_trcflx_profile`` record from its ``cdr_time`` to the next, so the integral over a
    window is its flux times the length of its overlap with the interval.
    """
    length = WINDOW.total_seconds()
    out = []
    for end in times:
        overlap = np.clip(
            np.minimum(begins + length, end) - np.maximum(begins, start), 0, None
        )
        out.append(float(np.sum(flux * overlap)))
    return np.array(out)


def inventory(run: NestingRun, step: str, tracer: str) -> tuple[np.ndarray, np.ndarray]:
    """The domain inventory of ``tracer`` in ``step``'s ``_cdrtrc`` records.

    It is the sum over the interior wet cells of the cell area times ``int_z_<tracer>``,
    the column integral Hz C that ROMS conserves.

    Returns
    -------
    tuple
        The model times (s), and the inventory (meq) at each.
    """
    grid = read_grid(run, step)
    times, field = read_fields(run, step, f"int_z_{tracer}")
    weight = (grid.area * grid.wet)[1:-1, 1:-1]
    return times, np.einsum(
        "tij,ij->t", field[:, 1:-1, 1:-1].astype(np.float64), weight
    )


@dataclass(frozen=True)
class Budget:
    """A parent's inventory against its starting inventory plus the integrated forcing."""

    times: np.ndarray
    added: np.ndarray
    """Inventory minus the starting inventory (meq) at each record."""
    forced: np.ndarray
    """The forcing integrated from the start to each record (meq)."""

    @property
    def error(self) -> np.ndarray:
        """``|added - forced| / added`` at each record."""
        return np.abs(self.added - self.forced) / np.abs(self.added)


def parent_budget(
    run: NestingRun,
    step: str,
    tracer: str,
    upscaled: tuple[np.ndarray, np.ndarray],
    start: datetime,
    from_step: str,
    shift_windows: int = 0,
) -> Budget:
    """The inventory budget of the parent run ``step`` for ``tracer`` from ``start``.

    The starting inventory is that of ``from_step``'s record at ``start``: the restart ``step``
    continues from. ``upscaled`` is the forcing (`upscaled_flux`) that ``step`` reads. With
    ``shift_windows`` the forcing is read that many windows late (a control).
    """
    t_from, inv_from = inventory(run, from_step, tracer)
    initial = inv_from[positions(np.array([model_seconds(start)]), t_from)][0]
    times, inv = inventory(run, step, tracer)
    begins, flux = upscaled
    forced = integrated_forcing(
        begins + shift_windows * round(WINDOW.total_seconds()),
        flux,
        model_seconds(start),
        times,
    )
    return Budget(times, inv - initial, forced)


def parent_skill(run: NestingRun, tracer: str) -> tuple[np.ndarray, np.ndarray]:
    """The skill of ``parent_off`` against ``parent_up`` for ``tracer`` at every record.

    As in ``test_offline_cdr_lite_workplan``: D = Hz C area over the wet rho cells, with Hz from
    ``parent_up``'s history ``zeta`` at the record's time for both runs.

    Returns
    -------
    tuple
        The model times (s) and the skill (percent) at each.
    """
    grid = read_grid(run, "parent_up")
    t_on, on = read_fields(run, "parent_up", tracer)
    t_off, off = read_fields(run, "parent_off", tracer)
    np.testing.assert_array_equal(
        t_off,
        record_times_s(PARENT_OFFLINE_START, OFFLINE_END),
        err_msg="records compared",
    )
    t_his, his = read_series(run.outputs("parent_up", HIS_GLOB), ["zeta"])
    i_on = positions(t_off, t_on)
    i_his = positions(t_off, seconds(t_his))
    hz = layer_thickness(his["zeta"][i_his], grid.h, grid.s_grid)
    skill = tracer_skill(on[i_on], off, hz, grid.area, grid.wet)
    return t_off, skill


# ----------------------------------------------------------------------------------
# the steps ran
# ----------------------------------------------------------------------------------


def test_all_steps_done(run: NestingRun) -> None:
    """Every step's sentinel reached ``Done``."""
    assert run.statuses == ALL_DONE, run_log_tails(run.data_home, RUN_ID)


def test_workplan_status_shows_every_step_done(run: NestingRun) -> None:
    """``cstar run status`` marks every step in its Done column."""
    assert_status_shows_done(run, STEPS)


@pytest.mark.parametrize("step", ROMS_STEPS)
def test_roms_logs_are_clean(run: NestingRun, step: str) -> None:
    """The ROMS step's stdout shows time stepping ran and contains no ROMS failure markers."""
    lines = run.log_text(step).splitlines()
    assert any("started time-stepping" in line for line in lines), "ROMS never stepped"
    hits = [line.strip() for line in lines if ROMS_FAILURE_PATTERN.search(line)]
    assert not hits, hits[:10]


@pytest.mark.parametrize("step", OFFLINE_STEPS)
def test_offline_logs_show_no_skipped_check(run: NestingRun, step: str) -> None:
    """The offline step's log shows no C-Star check was skipped, and that ROMS read the offline
    namelist, the saved physics and the saved surface flux and finished.
    """
    log = run.log_text(step)
    assert "Could not compare" not in log
    assert "were not checked" not in log
    assert "OFFLINE_SETTINGS: offline = .true." in log
    assert "offline_frc: zeta covers" in log
    assert "offline_frc: swflx covers" in log
    assert "Simulation completed successfully" in log


def test_the_offline_runs_start_at_the_online_restart(run: NestingRun) -> None:
    """Each offline step's first record is one `WINDOW` after its start (`OFFLINE_START` for
    the child, `PARENT_OFFLINE_START` for the parents): it continued from the online restart
    there and ran to `OFFLINE_END`.
    """
    for step, start in (
        ("child_off", OFFLINE_START),
        ("parent_off", PARENT_OFFLINE_START),
        ("parent_off_nogas", PARENT_OFFLINE_START),
    ):
        expected = record_times_s(start, OFFLINE_END)
        assert expected.size == round((OFFLINE_END - start) / WINDOW)
        times, _ = read_fields(run, step, f"int_z_{ALK}")
        np.testing.assert_array_equal(times, expected, err_msg=step)


# ----------------------------------------------------------------------------------
# the offline child against the online child
# ----------------------------------------------------------------------------------


@pytest.mark.parametrize("tracer", CDR_TRACERS)
def test_offline_child_export_and_inventory(
    run: NestingRun, tracer: str, capsys: pytest.CaptureFixture[str]
) -> None:
    """The offline child's export and column inventory match the online child's after hour 1.

    Every window and record of the offline run is compared (`child_skill`). After the offline
    child's first hour the export must score `CHILD_EXPORT_MIN_SS` percent in every window
    and the inventory `CHILD_INVENTORY_MIN_SS` percent at every record. At least
    `MIN_EXPORT_WINDOWS` of those windows must have an online export that is not zero, and
    in a window where it is zero the offline export must be zero too. The minima are printed.
    """
    result = child_skill(run, tracer)
    start = model_seconds(OFFLINE_START + AFTER_HOUR)
    later_windows = result.window_begins >= start
    later_records = result.record_times > start
    export, inventory_ss = result.export[later_windows], result.inventory[later_records]
    valid = np.isfinite(export)
    lines = [
        f"child {tracer}: export min SS {np.nanmin(export):.5f} % at t="
        f"{result.window_begins[later_windows][np.nanargmin(export)]} s "
        f"({valid.sum()} of {export.size} windows after hour 1, {result.export.size} in all)",
        f"child {tracer}: inventory min SS {np.nanmin(inventory_ss):.5f} % at t="
        f"{result.record_times[later_records][np.nanargmin(inventory_ss)]} s "
        f"({inventory_ss.size} records after hour 1, {result.inventory.size} in all)",
    ]
    with capsys.disabled():
        print("\n" + "\n".join(lines))
    assert valid.sum() >= MIN_EXPORT_WINDOWS, "\n".join(lines)
    assert np.isfinite(inventory_ss).all(), (
        "the online inventory is zero somewhere\n" + "\n".join(lines)
    )
    assert np.nanmin(export) >= CHILD_EXPORT_MIN_SS, "\n".join(lines)
    assert inventory_ss.min() >= CHILD_INVENTORY_MIN_SS, "\n".join(lines)
    # where the online export is zero, the offline export must be zero too
    _, x_on = read_export(run, "child", tracer)
    _, x_off = read_export(run, "child_off", tracer)
    scale = np.abs(x_on).max()
    for k in np.flatnonzero(later_windows & ~np.isfinite(result.export)):
        assert np.abs(x_off[k]).max() <= 1e-12 * scale, f"window {k}"


def test_the_child_gates_reject_swapped_tracers(run: NestingRun) -> None:
    """The control for the gates above: the online ALK export against the offline DIC export
    (a swapped column) and the online ALK inventory against the offline DIC one fail the gates.
    """
    b_on, x_on = read_export(run, "child", ALK)
    b_off, x_off = read_export(run, "child_off", DIC)
    i_on = positions(b_off, b_on)
    later = b_off >= model_seconds(OFFLINE_START + AFTER_HOUR)
    swapped = np.array([skill_pct(x_on[i], x_off[k]) for k, i in enumerate(i_on)])
    assert np.nanmax(swapped[later]) < CHILD_EXPORT_MIN_SS
    t_on, f_on = read_fields(run, "child", f"int_z_{ALK}")
    t_off, f_off = read_fields(run, "child_off", f"int_z_{DIC}")
    i_on = positions(t_off, t_on)
    swapped = np.array(
        [skill_pct(f_on[i].ravel(), f_off[k].ravel()) for k, i in enumerate(i_on)]
    )
    assert (
        swapped[t_off > model_seconds(OFFLINE_START + AFTER_HOUR)].max()
        < CHILD_INVENTORY_MIN_SS
    )


# ----------------------------------------------------------------------------------
# the upscaler and the offline parent
# ----------------------------------------------------------------------------------


@pytest.mark.parametrize("tracer", CDR_TRACERS)
def test_the_upscaled_forcing_is_what_the_offline_child_exported(
    run: NestingRun, tracer: str
) -> None:
    """In every window, the offline parent's forcing is the offline child's export, to roundoff.

    ``upscale_off``'s ``upscaled_cdr.nc`` holds one record per `WINDOW` of the offline child's
    run, beginning at `OFFLINE_START`, whose flux summed over its depth and profile axes is the
    ``_uscl`` export summed over every cell and side.
    """
    (path,) = run.outputs("upscale_off", "upscaled_cdr.nc")
    begins, flux = upscaled_flux(path, tracer)
    np.testing.assert_array_equal(begins, window_begins(), err_msg="forcing records")
    b_off, x_off = read_export(run, "child_off", tracer)
    np.testing.assert_array_equal(b_off, begins)
    exported = x_off.sum(axis=1)
    assert np.abs(exported).max() > 0
    np.testing.assert_allclose(
        flux, exported, rtol=BUDGET_RTOL, atol=BUDGET_RTOL * np.abs(exported).max()
    )


def test_the_online_parent_starts_without_cdr_tracers(run: NestingRun) -> None:
    """The ``parent`` restart ``parent_up`` continues from holds no CDR-LiTE tracer: its
    inventory at `CHILD_START` is zero, which the control budget below relies on.
    """
    import xarray as xr

    (path,) = run.outputs("parent", f"output_rst.{CHILD_START:%Y%m%d%H%M%S}.nc")
    with xr.open_dataset(path, decode_times=False) as ds:
        assert not [v for v in ds.variables if "CDR" in str(v)], sorted(ds.variables)


def test_the_online_parent_budget_is_exact(
    run: NestingRun, capsys: pytest.CaptureFixture[str]
) -> None:
    """The control for the offline budget: ``parent_up``'s ALK inventory is the integral of
    the forcing it read, from its start to every record, to `BUDGET_RTOL`.

    The online parent starts from the ``parent`` restart, with no CDR tracer. Its budget is the
    same accounting as the offline parent's, so this says the accounting is right where the
    online model, not the driver, makes the answer.
    """
    (path,) = run.outputs("upscale_on", "upscaled_cdr.nc")
    times, inv = inventory(run, "parent_up", ALK)
    forced = integrated_forcing(
        *upscaled_flux(path, ALK), model_seconds(CHILD_START), times
    )
    np.testing.assert_array_equal(
        times, record_times_s(CHILD_START, CHILD_END), err_msg="records compared"
    )
    error = np.abs(inv - forced) / forced
    with capsys.disabled():
        print(
            f"\nonline parent ALK budget: max error {error.max():.2e} over {error.size} records"
        )
    assert error.max() <= BUDGET_RTOL


@pytest.mark.parametrize(
    ("tracer", "step"), [(ALK, "parent_off"), (DIC, "parent_off_nogas")]
)
def test_the_offline_parent_inventory_is_what_the_child_exported(
    run: NestingRun, tracer: str, step: str, capsys: pytest.CaptureFixture[str]
) -> None:
    """The offline parent's inventory change is the mass the offline child exported, to roundoff.

    At every record from `PARENT_OFFLINE_START` to `OFFLINE_END`, the inventory of ``tracer``
    (`inventory`) minus its inventory in the ``parent_up`` restart the run starts from equals
    the forcing integrated over the same interval (`integrated_forcing`), which
    ``test_the_upscaled_forcing_is_what_the_offline_child_exported`` ties to the ``_uscl``
    export. The tracer has no other source or sink in the domain:

    - ALK has no gas exchange. DIC does, so DIC is checked in ``parent_off_nogas``, whose
      sensitivity file gives ROMS no gas exchange.
    - nothing leaves through the open boundaries, far from the release
      (``test_the_rim_diagnostic`` prints what reaches each side). The forcing has records from
      `OFFLINE_START`, an hour before the run starts, and only what it adds after the start counts.
    """
    (path,) = run.outputs("upscale_off", "upscaled_cdr.nc")
    budget = parent_budget(
        run,
        step,
        tracer,
        upscaled_flux(path, tracer),
        PARENT_OFFLINE_START,
        "parent_up",
    )
    np.testing.assert_array_equal(
        budget.times,
        record_times_s(PARENT_OFFLINE_START, OFFLINE_END),
        err_msg="records compared",
    )
    assert (budget.forced > 0).all()
    with capsys.disabled():
        print(
            f"\n{step} {tracer} budget: max |inventory change - forcing| / inventory change "
            f"{budget.error.max():.2e} over {budget.error.size} records "
            f"(first {budget.error[0]:.2e}, mid {budget.error[budget.error.size // 2]:.2e}, "
            f"last {budget.error[-1]:.2e}; final {budget.forced[-1]:.6e} meq)"
        )
    assert budget.error.max() <= BUDGET_RTOL


def test_the_budget_gate_rejects_a_shifted_forcing(run: NestingRun) -> None:
    """The control for the budget: reading the offline forcing one window late misses.

    The forcing grows with time, so the shifted integral differs from the inventory far above
    `BUDGET_RTOL`; if it did not, the gate would pass without the windows being right.
    """
    (path,) = run.outputs("upscale_off", "upscaled_cdr.nc")
    budget = parent_budget(
        run,
        "parent_off",
        ALK,
        upscaled_flux(path, ALK),
        PARENT_OFFLINE_START,
        "parent_up",
        1,
    )
    assert budget.error.max() > SHIFT_DETECTED_RTOL


@pytest.mark.parametrize(
    "step", ["parent", "parent_up", "parent_off", "parent_off_nogas"]
)
def test_the_parents_have_every_side_open(run: NestingRun, step: str) -> None:
    """The namelist ROMS read for each parent step opens the sides of `PARENT_OPEN_SIDES`."""
    import f90nml

    (namelist,) = run.root(step).rglob(GENERATED_NAMELIST_NAME)
    found = {
        key: value
        for group in f90nml.read(namelist).values()
        for key, value in group.items()
        if key in OBC_KEYS
    }
    assert found == {f"obc_{side}": side in PARENT_OPEN_SIDES for side in SIDES}, found


@pytest.mark.parametrize(
    ("step", "mode"),
    [
        ("child_off", "diagnose"),
        ("parent_off", OFFLINE_PARENT_ZETA_MODE),
        ("parent_off_nogas", OFFLINE_PARENT_ZETA_MODE),
    ],
)
def test_the_offline_steps_run_in_the_intended_zeta_mode(
    run: NestingRun, step: str, mode: str
) -> None:
    """The namelist ROMS read has ``offline_zeta_mode`` ``mode``: carry for the offline parents,
    diagnose for the offline child.
    """
    import f90nml

    (namelist,) = run.root(step).rglob(GENERATED_NAMELIST_NAME)
    found = [
        value
        for group in f90nml.read(namelist).values()
        for key, value in group.items()
        if key == "offline_zeta_mode"
    ]
    assert found == [mode], found


@pytest.mark.parametrize("step", ["parent_up", "parent_off", "parent_off_nogas"])
@pytest.mark.parametrize("tracer", CDR_TRACERS)
def test_the_rim_diagnostic(
    run: NestingRun, step: str, tracer: str, capsys: pytest.CaptureFixture[str]
) -> None:
    """Print the most ``tracer`` the outer `RIM_WIDTH` cells of each side hold at any record,
    relative to the most it holds anywhere. It gates nothing: it explains a budget miss.
    """
    _, field = read_fields(run, step, tracer)
    peak = np.abs(field).max()
    assert peak > 0, f"{step}: {tracer} is zero everywhere"
    rims = {
        "west": field[..., :RIM_WIDTH],
        "east": field[..., -RIM_WIDTH:],
        "south": field[..., :RIM_WIDTH, :],
        "north": field[..., -RIM_WIDTH:, :],
    }
    text = ", ".join(f"{k} {np.abs(v).max() / peak:.2e}" for k, v in rims.items())
    with capsys.disabled():
        print(f"\n{step} {tracer}: rim holds, of the maximum: {text}")


@pytest.mark.parametrize("tracer", CDR_TRACERS)
def test_offline_parent_skill(
    run: NestingRun, tracer: str, capsys: pytest.CaptureFixture[str]
) -> None:
    """The offline parent's CDR fields match the online parent's at every record.

    The online parent is ``parent_up``, fed the online child's export; the offline parent is fed
    the offline child's. The records compared are every `WINDOW` from one after `PARENT_OFFLINE_START`
    to `OFFLINE_END`. The gate is `PARENT_MIN_SKILL` percent at every record; the minimum is
    printed (``-s`` shows it).
    """
    times, skill = parent_skill(run, tracer)
    assert np.isfinite(skill).all(), "the online tracer is zero at some record"
    low = int(np.argmin(skill))
    line = (
        f"parent_off {tracer}: min SS {skill[low]:.5f} % at t={times[low]} s "
        f"({skill.size} records), last {skill[-1]:.5f} %"
    )
    with capsys.disabled():
        print("\n" + line)
    assert skill.min() >= PARENT_MIN_SKILL, line


# ----------------------------------------------------------------------------------
# the date arithmetic
# ----------------------------------------------------------------------------------


MIN_EDGE_DISTANCE_KM = 180.0
"""The nearest the release may be to an edge of the parent, so that its tracer stays inside."""


def test_the_release_is_far_from_every_parent_edge(
    capsys: pytest.CaptureFixture[str],
) -> None:
    """The release sits at least `MIN_EDGE_DISTANCE_KM` from each edge of the parent grid.

    Distances are on the plane of the (unrotated) parent grid, from the parent's centre, with
    111.2 km per degree of latitude and 111.2 km times the cosine of the latitude per degree
    of longitude: good to about a kilometre over this 400 km domain.
    """
    parent = tutorial_blueprint("forge_parent")["domain"]["grid_kwargs"]
    child = tutorial_blueprint("forge_child")["domain"]["grid_kwargs"]
    assert parent["rot"] == 0.0
    lon, lat = release_site(child)
    km = 111.2
    x = (lon - parent["center_lon"]) * km * np.cos(np.radians(lat))
    y = (lat - parent["center_lat"]) * km
    far = {
        "west": parent["size_x"] / 2 + x,
        "east": parent["size_x"] / 2 - x,
        "south": parent["size_y"] / 2 + y,
        "north": parent["size_y"] / 2 - y,
    }
    with capsys.disabled():
        print(
            "\nrelease distance to the parent's edges (km): "
            + ", ".join(f"{side} {d:.0f}" for side, d in far.items())
        )
    assert min(far.values()) >= MIN_EDGE_DISTANCE_KM, far


def test_the_windows_and_records_line_up() -> None:
    """The dates give whole windows and steps, and the counts the gates derive.

    A window ends where the next begins and the offline end is a whole number of both models'
    time steps and windows after the start, so no step or window is partial.
    """
    seconds_ = (OFFLINE_END - OFFLINE_START).total_seconds()
    assert seconds_ % WINDOW.total_seconds() == 0
    assert seconds_ % CHILD_DT == 0 and seconds_ % PARENT_DT == 0
    assert (OFFLINE_START - CHILD_START).total_seconds() == RESTART_PERIOD
    assert model_seconds(CHILD_START) % round(WINDOW.total_seconds()) == 0
    assert SENSITIVITY_PERIOD.total_seconds() % RESTART_PERIOD == 0
    begins, records = window_begins(), record_times_s(OFFLINE_START, OFFLINE_END)
    assert begins.size == records.size == 41
    assert (PARENT_OFFLINE_START - OFFLINE_START).total_seconds() == RESTART_PERIOD
    assert record_times_s(PARENT_OFFLINE_START, OFFLINE_END).size == 35
    np.testing.assert_array_equal(begins[1:], records[:-1])
    assert records[-1] == model_seconds(OFFLINE_END)
