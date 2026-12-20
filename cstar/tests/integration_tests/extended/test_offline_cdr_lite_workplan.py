"""Tier 3: an online CDR-LiTE run and offline runs on its saved physics, through the ``cstar`` CLI.

The workplan (`write_workplan`) runs the ucla-roms offline driver:

- ``forge`` writes the inputs of one tiny CDR-LiTE domain (the nesting example's parent
  grid, ERA5 and GLORYS from the registry files, one alkalinity release).
- ``online`` runs it with ucla-roms ``claude/offline-0.18`` and ``offline = .false.``. It
  saves, every time step, the physics the offline driver reads (``output_his``), the
  surface flux (``wrt_swflx``, ``output_flx_his``) and the CDR-LiTE tracers
  (``output_cdrtrc``), and a restart every hour.
- ``offline_swflx`` runs the same inputs offline on that physics: ``offline-physics-from``
  with ``swflx: history`` collects the history and the saved rain minus evaporation,
  ``offline_read_swflx`` reads it and ``offline_bulk_frc`` is off. The online run's first
  ``swflx`` record is one output period after its start, so ``continue-from`` takes the
  first online restart after that (one hour in: ROMS needs the rollover of each output
  file to divide the restart period, so restarts at the step would mean a file per
  record), which also hands the offline run the online CDR-LiTE tracers there.
- ``offline_bulk`` runs offline from the start on the Forge initial conditions, with
  ``offline_bulk_frc`` recomputing rain and evaporation with the bulk formulas (so with the
  bulk-height check on the online run's real namelist).

- ``flux_correction`` builds the barotropic flux correction of ``offline_fluxcor`` from the
  online run's saved physics and ``swflx`` (the ``flux_correction`` application, with the
  ``offline-settings-from`` directive reading the settings from the offline step).
- ``offline_fluxcor`` is ``offline_swflx`` in ``offline_zeta_mode = carry`` with that file
  (``flux-correction-from``), so it carries the online free surface instead of its own.

All offline runs stop one output period before the online run does: the last step of an
offline run reads the physics record after its end.

The tests check that every step is done and the offline runs' logs. They score each offline
run against the online one: SS = 1 - rms(D_on - D_off) / rms(D_on), with D = Hz C area over
the wet rho cells, for every CDR-LiTE tracer at every output record of the offline run.

The flux correction tests check the file (header, step grid, record), that the offline run
carries the online ``zeta`` to `ZETA_GATE` (the same run without the correction does not;
the test prints how far ``offline_swflx`` drifts), the skill of ``offline_fluxcor``, and its
log. The run directory keeps ``output/flux_correction.nc``, the step's
``work/flux_correction.nml`` and its log for a comparison with the tool's own command line,
which `test_flux_correction_matches_a_command_line_run` makes with the vendored command
line; a by-hand comparison against S3's ``make_flux_cor.py`` at offline-ccs-cdr 95bbab3, on
this fixture's output, gave byte-identical arrays.

The refusal tests run the check a user meets before ROMS computes anything on the finished
run's files with one thing changed: an edited copy of a file, a folder that leaves files
out, or an edited directive or namelist. The tests trigger these refusals:

- directive checks (`DirectiveConfig.apply_directives`): physics that start after the run
  or do not run past its end, ``swflx`` files that start after the run or are missing, and
  ``swflx`` in the directive without ``offline_read_swflx`` or the reverse;
- setup checks (`ROMSSimulation._validate_offline_inputs`, and the forcing coverage check
  that setup runs after it): physics given to a namelist that is not offline, an offline
  namelist without physics, a file without its time variable or with other time units, a
  missing variable, other advection settings, ``swflx`` in other units, and other bulk
  heights.

Left to the unit tests: refusals that read only the namelist, and the directive
configuration errors. The flux-correction refusals are not triggered here, because these
offline runs do not set ``offline_flux_cor``; unit tests cover them.

A run needs the conda environment activated (``CONDA_PREFIX`` is the environment's: an
ambient base ``CONDA_PREFIX`` breaks the ParallelIO build), network access to the ucla-roms
branch on GitHub, and about 1.5 GB (3 GB at most) under pytest's ``--basetemp``. It takes about 5 minutes on
an idle Mac with the ROMS build, several times longer on a loaded one. No ucla-roms release
carries the offline driver yet, so the module is skipped unless
``CSTAR_IT_ROMS_REF=claude/offline-0.18`` is set; the weekly job's ``roms_ref`` matrix
skips it.
"""

import contextlib
import re
import shutil
import subprocess
import sys
import time
import typing as t
from collections.abc import Callable, Iterator, Sequence
from dataclasses import dataclass
from datetime import datetime, timedelta
from pathlib import Path
from unittest import mock

import numpy as np
import pytest
import yaml

from cstar.applications.core import ArtifactKind
from cstar.base.env import (
    ENV_CSTAR_CACHE_HOME,
    ENV_CSTAR_CONFIG_HOME,
    ENV_CSTAR_DATA_HOME,
    ENV_CSTAR_STATE_HOME,
)
from cstar.base.exceptions import CstarError
from cstar.base.utils import slugify
from cstar.orchestration.manifest import recorded_files_in
from cstar.orchestration.transforms import DirectiveConfig
from cstar.roms.file_system import GENERATED_NAMELIST_NAME
from cstar.roms.input_dataset import (
    FLUX_CORRECTION_FILENAME,
    FLUX_CORRECTION_ROLE,
    OFFLINE_FLUX_COR_STEP_TOLERANCE,
    ROMSOfflinePhysics,
    days_per_unit,
)
from cstar.roms.namelist import (
    RomsNamelistOfflineV0_18_0,
    is_offline,
    offline_settings_of,
)
from cstar.roms.simulation import ROMSSimulation
from cstar.tests.integration_tests.cases import MODEL_SPEC, ROMS_REF
from cstar.tests.integration_tests.cli_harness import (
    DONE,
    TERMINAL,
    kill_run,
    make_cli_env,
    run_cstar,
    run_log_tails,
    step_root,
    wait_for_terminal,
)
from cstar.tests.integration_tests.extended.test_nesting_upscaling_workplan import (
    EXAMPLE_DIR,
    POLL_INTERVAL,
    ROMS_FAILURE_PATTERN,
    RUN_TIMEOUT,
    SCHEDULED_MESSAGE,
    open_dataset,
    with_registry_sources,
)

if t.TYPE_CHECKING:
    import xarray as xr

ROMS_BRANCH = "claude/offline-0.18"
"""The ucla-roms branch with the offline driver (CWorthy origin). Forge picks the offline
namelist tier for a branch pin."""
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

RUN_ID = "offline-cdr-lite-it"
FORGE_STEP = "forge"
ONLINE = "online"
OFFLINE_SWFLX = "offline_swflx"
OFFLINE_BULK = "offline_bulk"
OFFLINE_STEPS = (OFFLINE_SWFLX, OFFLINE_BULK)
FLUX_STEP = "flux_correction"
OFFLINE_FLUXCOR = "offline_fluxcor"
"""``offline_swflx`` in carry mode with the correction `FLUX_STEP` builds."""
STEPS = (FORGE_STEP, ONLINE, *OFFLINE_STEPS, FLUX_STEP, OFFLINE_FLUXCOR)
ALL_DONE = dict.fromkeys(STEPS, DONE)

START = datetime(2012, 1, 1, 12)
"""The first record of the registry's GLORYS extract, where a run with initial conditions starts."""
LENGTH = timedelta(hours=6)
END = START + LENGTH
PERIOD = timedelta(seconds=60)
"""The step, and the period of the history, ``swflx`` and CDR-LiTE tracer output. Restarts
are not written every `PERIOD` (see `RESTART_PERIOD`)."""
DT = PERIOD.total_seconds()
RESTART_PERIOD = timedelta(hours=1)
"""The online run's restart period. ROMS stops unless each output file's rollover (its records
times their period) divides it, so a one-hour period allows 60 records per file."""
OFFLINE_START = START + RESTART_PERIOD
"""Where ``offline_swflx`` starts: the first online restart, which is after the first
record of the online run's ``swflx`` (one `PERIOD` after its start)."""
OFFLINE_END = END - PERIOD
"""Where both offline runs stop: the history needs a record strictly after the end."""
OFFLINE_RUN_START = {
    OFFLINE_SWFLX: OFFLINE_START,
    OFFLINE_BULK: START,
    OFFLINE_FLUXCOR: OFFLINE_START,
}
"""Where each offline step starts."""
RELEASE_HOURS = 2
RELEASE_FLUX = 2.0e6
"""The alkalinity release (meq/s) the first `RELEASE_HOURS` hours, as the nesting example's."""
RELEASE = {"lat": 60.155, "lon": -5.785, "depth": 10.0, "hsc": 2500.0, "vsc": 15.0}
"""The example child's release site, which is inside the example's parent grid."""
PARTITIONING = {"n_procs_x": 2, "n_procs_y": 1, "auto_tiling": False}
"""Two MPI ranks."""

ALK_TRACER = "CDR_OAE_ALK1"
DIC_TRACER = "CDR_OAE_DIC1"
CDR_TRACERS = (ALK_TRACER, DIC_TRACER)
MIN_SKILL = 99.99
"""The lowest skill (percent) an offline run may score at any record."""
ZETA_GATE = 1e-12
"""The largest difference (m) between the free surface an offline run carries and the online
history's. Item 8 measured 3.9e-15 m with the correction; without it the carried surface
drifts by at least 3.6e-4 m (``diagnose`` mode, item 8)."""
DDIC_DCO2 = 16.0
DDIC_DALK = 0.85
"""The carbonate sensitivities of the constant file a CDR-LiTE run without MARBL reads."""
SENSITIVITY_PERIOD = timedelta(hours=1)


# ----------------------------------------------------------------------------------
# inputs
# ----------------------------------------------------------------------------------


def forge_blueprint(data: dict[str, Path]) -> dict[str, t.Any]:
    """Resolve one tiny CDR-LiTE blueprint for ucla-roms `ROMS_BRANCH`.

    The domain is the nesting example's parent (24 x 24 x 10 cells over 400 km), cut to
    two MPI ranks and `LENGTH` with ERA5 surface forcing and GLORYS initial and boundary
    conditions from the registry files (`with_registry_sources`), and the example child's
    alkalinity release at its start. ``cdr_lite`` has no MARBL.

    The outputs are the offline driver's inputs every `PERIOD`: ``wrt_aks`` writes the
    history's mixing coefficient, ``wrt_akt`` and ``wrt_avg_akt`` are off because ROMS
    stops on them with ``offline = .true.``, and ``wrt_swflx`` writes the surface flux
    to ``output_flx_his``. The CDR-LiTE tracers are written instantaneously with the same
    period, one file per hour.

    Returns
    -------
    dict
        The blueprint as written to YAML, which `ForgeBlueprint.from_yaml_data` reads.
    """
    from cstar.applications.forge.resolve import (
        build_forge_blueprint,
        extract_output_settings,
    )
    from cstar.catalog.domain_catalog import DomainCatalog

    parent = yaml.safe_load((EXAMPLE_DIR / "forge_parent.yaml").read_text())
    domain, forcing = parent["domain"], parent["forcing"]
    inputs = {
        "forcing": {
            "surface": [s for s in forcing["surface"] if s["type"] == "physics"],
            "tidal": [],
            "river": [],
            "boundary": {"source": forcing["boundary"]["source"]},
        },
        "initial_conditions": {"source": forcing["initial_conditions"]["source"]},
    }

    per_file = round(RESTART_PERIOD / PERIOD)
    outputs = extract_output_settings(parent["model_settings"])
    outputs["ocean_vars"] = {
        **outputs["ocean_vars"],
        "wrt_file_rst": True,
        "output_period_rst": RESTART_PERIOD.total_seconds(),
        "wrt_file_his": True,
        "output_period_his": PERIOD.total_seconds(),
        "nrpf_his": per_file,
        "wrt_aks": True,
        "wrt_akt": False,
        "wrt_avg_akt": False,
    }
    outputs["surf_flux"] = {
        **outputs["surf_flux"],
        "wrt_swflx": True,
        "sflx_avg": False,
        "output_period": PERIOD.total_seconds(),
        "nrpf": per_file,
    }
    outputs["ts_output"] = {**outputs["ts_output"], "wrt_temp": True, "wrt_salt": True}
    outputs["cdr_output"] = {**outputs["cdr_output"], "do_cdr_output": False}
    outputs["cdr_lite_output"] = {
        **outputs["cdr_lite_output"],
        "do_cdr_lite_output": True,
        "do_avg": False,
        "output_period": PERIOD.total_seconds(),
        "nrpf": per_file,
        "wrt_tracers": True,
        "wrt_sources": True,
    }

    reference = datetime.fromisoformat(parent["run"]["model_reference_date"])
    release = {
        "name": "oae",
        **RELEASE,
        "times": [
            START.isoformat(),
            (START + timedelta(hours=RELEASE_HOURS)).isoformat(),
            END.isoformat(),
        ],
        "time_interpolation": False,
        "release_type": "tracer_perturbation",
        "tracer_fluxes": {"ALK": [RELEASE_FLUX, 0.0, 0.0]},
    }
    blueprint = build_forge_blueprint(
        model_path=DomainCatalog().model_path(MODEL_SPEC),
        grid_name="offline-it",
        grid_kwargs=domain["grid_kwargs"],
        open_boundaries=domain["open_boundaries"],
        partitioning=PARTITIONING,
        topography_source=domain["topography_source"],
        nest_period=domain["nest_period"],
        dt=DT,
        v_sponge=domain["v_sponge"],
        start_date=START,
        end_date=END,
        model_reference_date=reference,
        name="offline-cdr-lite-it",
        forcing_inputs=inputs,
        output_settings=outputs,
        use_pio=parent["model_settings"]["cppdefs"]["use_pio"],
        bgc_mode="cdr_lite",
        roms_ref=ROMS_BRANCH,
        roms_ref_is_branch=True,
        cdr={
            "mode": "simple",
            "cdr_forcing": {
                "start_time": START.isoformat(),
                "end_time": END.isoformat(),
                "model_reference_date": reference.isoformat(),
                "releases": [release],
            },
        },
    )
    return with_registry_sources(yaml.safe_load(blueprint.to_yaml_str()), data)


def write_carbonate_sensitivity(directory: Path, blueprint: dict[str, t.Any]) -> Path:
    """Write the constant carbonate sensitivity file a CDR-LiTE run without MARBL reads.

    The file stands in for the ``_cdrgas`` output of a MARBL run. It holds ``ddic_dco2``
    and ``ddic_dalk`` on the blueprint's rho grid (the ``nx`` x ``ny`` interior cells and
    one point beyond each side), constant in space and time, at records every
    `SENSITIVITY_PERIOD` from the blueprint's ``start_date`` to its ``end_date``, and the
    matching ``*_time`` in days since its ``model_reference_date``. It is a CDF-5 file,
    which ParallelIO needs to read it. The values are arbitrary: only the layout matters
    here.

    Returns
    -------
    Path
        ``directory``, which the ``carbonate-sensitivity-from`` directive reads.
    """
    import xarray as xr

    from cstar.roms.outputs import OUTPUT_ROOT_NAME, CarbonateSensitivityFile

    run = blueprint["run"]
    start = datetime.fromisoformat(run["start_date"])
    end = datetime.fromisoformat(run["end_date"])
    reference = datetime.fromisoformat(run["model_reference_date"])
    grid = blueprint["domain"]["grid_kwargs"]
    shape = (grid["ny"] + 2, grid["nx"] + 2)
    n_records = round((end - start) / SENSITIVITY_PERIOD) + 1
    days = np.array(
        [
            (start + i * SENSITIVITY_PERIOD - reference).total_seconds() / 86400
            for i in range(n_records)
        ]
    )
    attrs = {"long_name": f"relative time: days since {reference.isoformat(' ')}"}
    dims = ("time", "eta_rho", "xi_rho")
    ds = xr.Dataset(
        {
            "ddic_dco2": (dims, np.full((n_records, *shape), DDIC_DCO2, np.float32)),
            "ddic_dalk": (dims, np.full((n_records, *shape), DDIC_DALK, np.float32)),
            "ddic_dco2_time": ("time", days, attrs),
            "ddic_dalk_time": ("time", days, attrs),
        }
    )
    name = (
        f"{OUTPUT_ROOT_NAME}{CarbonateSensitivityFile.SUFFIX}"
        f".{start.strftime(CarbonateSensitivityFile.FMT_TS)}.nc"
    )
    directory.mkdir(parents=True, exist_ok=True)
    ds.to_netcdf(directory / name, format="NETCDF3_64BIT_DATA")
    return directory


def _iso(when: datetime) -> str:
    return when.isoformat(sep=" ")


def offline_step(
    name: str,
    sensitivity: Path,
    offline_settings: dict[str, t.Any],
    *,
    swflx: bool,
    flux_step: str | None = None,
) -> dict[str, t.Any]:
    """One offline ``ucla_roms`` step of the workplan.

    The step reruns the Forge blueprint with ``offline_settings`` and the online run's saved
    physics. Its end is `OFFLINE_END`. With ``swflx`` it starts at `OFFLINE_START` from the
    online restart there and reads the saved surface flux; otherwise it starts at the Forge
    initial conditions. With ``flux_step`` it reads the correction that step builds.

    Returns
    -------
    dict
        The step as written to the workplan YAML.
    """
    physics: dict[str, t.Any] = {"step": ONLINE}
    directives: dict[str, t.Any] = {
        "offline-physics-from": physics,
        "carbonate-sensitivity-from": {"path": str(sensitivity)},
    }
    if swflx:
        physics["swflx"] = "history"
        directives["continue-from"] = {
            "step": ONLINE,
            "timestamp": _iso(OFFLINE_START),
        }
    depends_on = [FORGE_STEP, ONLINE]
    if flux_step:
        directives["flux-correction-from"] = {"step": flux_step}
        depends_on.append(flux_step)
    return {
        "name": name,
        "application": "ucla_roms",
        "blueprint": {"from_step": FORGE_STEP},
        "depends_on": depends_on,
        "blueprint_overrides": {
            "namelist_overrides": {"offline_settings": offline_settings},
            "runtime_params": {"end_date": _iso(OFFLINE_END)},
        },
        "directives": directives,
        "compute_overrides": {"local": {"max_walltime": "01:00:00"}},
    }


def write_workplan(path: Path, data: dict[str, Path]) -> Path:
    """Write the workplan, its Forge blueprint and the carbonate sensitivity file beside ``path``.

    Returns
    -------
    Path
        ``path``.
    """
    blueprint = forge_blueprint(data)
    forge = path.parent / "forge.yaml"
    forge.write_text(yaml.safe_dump(blueprint, sort_keys=False))
    sensitivity = write_carbonate_sensitivity(
        path.parent / "carbonate_sensitivity", blueprint
    )
    walltime = {"local": {"max_walltime": "01:00:00"}}
    workplan = {
        "name": RUN_ID,
        "description": "A tiny CDR-LiTE run, online and then offline on its saved physics",
        "state": "draft",
        "compute_environment": {"launcher": "local"},
        "steps": [
            {
                "name": FORGE_STEP,
                "application": "forge",
                "blueprint": str(forge),
                "compute_overrides": walltime,
            },
            {
                "name": ONLINE,
                "application": "ucla_roms",
                "blueprint": {"from_step": FORGE_STEP},
                "depends_on": [FORGE_STEP],
                "directives": {
                    "carbonate-sensitivity-from": {"path": str(sensitivity)}
                },
                "compute_overrides": walltime,
            },
            offline_step(
                OFFLINE_SWFLX,
                sensitivity,
                {
                    "offline": True,
                    "offline_bulk_frc": False,
                    "offline_read_swflx": True,
                },
                swflx=True,
            ),
            offline_step(
                OFFLINE_BULK,
                sensitivity,
                {
                    "offline": True,
                    "offline_bulk_frc": True,
                    "offline_read_swflx": False,
                },
                swflx=False,
            ),
            {
                "name": FLUX_STEP,
                "application": "flux_correction",
                "blueprint": "inline",
                "depends_on": [FORGE_STEP, ONLINE],
                "directives": {"offline-settings-from": {"step": OFFLINE_FLUXCOR}},
                "compute_overrides": walltime,
            },
            offline_step(
                OFFLINE_FLUXCOR,
                sensitivity,
                {
                    "offline": True,
                    "offline_zeta_mode": "carry",
                    "offline_bulk_frc": False,
                    "offline_read_swflx": True,
                },
                swflx=True,
                flux_step=FLUX_STEP,
            ),
        ],
    }
    path.write_text(yaml.safe_dump(workplan, sort_keys=False))
    return path


# ----------------------------------------------------------------------------------
# the run
# ----------------------------------------------------------------------------------


@dataclass(frozen=True)
class OfflineRun:
    """A finished run of the workplan and where its artifacts live."""

    env: dict[str, str]
    root_dir: Path
    statuses: dict[str, int | None]
    wall_seconds: float

    @property
    def data_home(self) -> Path:
        return self.root_dir / "data"

    def root(self, step: str) -> Path:
        """The directory ``step`` ran in; it holds ``output/`` and ``logs/``."""
        return step_root(self.data_home, RUN_ID, step)

    def outputs(self, step: str, pattern: str) -> list[Path]:
        """The files of ``step``'s ``output/`` matching ``pattern``, ordered by name."""
        return sorted((self.root(step) / "output").glob(pattern))

    def log_text(self, step: str) -> str:
        """The stdout log of ``step``."""
        return (self.root(step) / "logs" / f"{slugify(step)}.out").read_text(
            errors="replace"
        )

    @property
    def blueprint(self) -> dict[str, t.Any]:
        """The Forge blueprint the workplan was written with."""
        return yaml.safe_load((self.root_dir / "forge.yaml").read_text())


def schedule_and_wait(data: dict[str, Path], shim: Path, root: Path) -> OfflineRun:
    """Run ``cstar workplan submit`` on the workplan and poll the sentinels to the end.

    Returns
    -------
    OfflineRun
        The finished run.
    """
    workplan = write_workplan(root / "workplan.yaml", data)
    env = make_cli_env(root, shim)

    started = time.monotonic()
    proc = run_cstar(env, "workplan", "submit", str(workplan), "--run-id", RUN_ID)
    output = f"stdout:\n{proc.stdout}\nstderr:\n{proc.stderr}"
    if proc.returncode != 0:
        tails = run_log_tails(root / "data", RUN_ID)
        pytest.fail(f"workplan submit exited {proc.returncode}\n{output}\n{tails}")
    assert SCHEDULED_MESSAGE in proc.stdout, output

    statuses = wait_for_terminal(
        root / "state", RUN_ID, STEPS, timeout=RUN_TIMEOUT, poll_interval=POLL_INTERVAL
    )
    wall_seconds = time.monotonic() - started
    if not all(s in TERMINAL for s in statuses.values()):
        kill_run(root / "state", RUN_ID, STEPS)
        pytest.fail(
            f"workplan did not finish within {RUN_TIMEOUT}s: {statuses}\n"
            f"{run_log_tails(root / 'data', RUN_ID)}"
        )
    return OfflineRun(
        env=env, root_dir=root, statuses=statuses, wall_seconds=wall_seconds
    )


@pytest.fixture(scope="module", autouse=True)
def scratch_homes(
    tmp_path_factory: pytest.TempPathFactory,
) -> Iterator[None]:
    """Point the test process's own C-Star homes at scratch, as the step subprocesses' are.

    Resolving the Forge blueprint in the test process reads the catalogs through the
    configuration and data homes; none of them may be the developer's.
    """
    root = tmp_path_factory.mktemp("process_homes")
    with pytest.MonkeyPatch.context() as patch:
        for name in (
            ENV_CSTAR_DATA_HOME,
            ENV_CSTAR_STATE_HOME,
            ENV_CSTAR_CACHE_HOME,
            ENV_CSTAR_CONFIG_HOME,
        ):
            patch.setenv(name, str(root / name.split("_")[1].lower()))
        yield


@pytest.fixture(scope="module")
def run(
    integration_test_data: dict[str, Path],
    cstar_shim: Path,
    tmp_path_factory: pytest.TempPathFactory,
) -> Iterator[OfflineRun]:
    """Schedule the workplan once for the module and wait for every step to finish.

    Prints the wall time from ``workplan submit`` to the last sentinel; ``-s`` shows it.

    Yields
    ------
    OfflineRun
        The finished run. Any step proxy still running at teardown is stopped.
    """
    root = tmp_path_factory.mktemp("offline_cdr_lite")
    try:
        finished = schedule_and_wait(integration_test_data, cstar_shim, root)
    except BaseException:
        kill_run(root / "state", RUN_ID, STEPS)
        raise
    print(
        f"\noffline CDR-LiTE workplan: {finished.wall_seconds / 60:.1f} min "
        f"({finished.wall_seconds:.0f} s) with ucla-roms {ROMS_BRANCH}"
    )
    yield finished
    kill_run(root / "state", RUN_ID, STEPS)


def assert_status_shows_done(run: OfflineRun, steps: Sequence[str]) -> None:
    """Assert ``cstar run status`` succeeds and marks each of ``steps`` in its Done column.

    The table puts the same mark in whichever state column applies, ``Failed`` too, so
    the mark's column is checked, not how many marks there are. Colour codes are stripped.
    """
    # a wide terminal keeps rich from truncating step names
    proc = run_cstar({**run.env, "COLUMNS": "200"}, "run", "status", RUN_ID)
    assert proc.returncode == 0, proc.stderr
    lines = re.sub(r"\x1b\[[0-9;]*m", "", proc.stdout).splitlines()
    header = next((line for line in lines if "┃" in line and "Done" in line), None)
    assert header is not None, proc.stdout
    done = [cell.strip() for cell in header.split("┃")].index("Done")
    marked = {}
    for line in lines:
        cells = [cell.strip() for cell in line.split("│")]
        if len(cells) > done and (row := re.match(r"\d+\.\s+(\S+)\s+\(", cells[1])):
            marked[row.group(1)] = [i for i, cell in enumerate(cells) if cell == "✔"]
    assert marked == {step: [done] for step in steps}, proc.stdout


# ----------------------------------------------------------------------------------
# skill
# ----------------------------------------------------------------------------------


def record_times(ds: "xr.Dataset") -> np.ndarray:
    """The model time (s) of each record of an output file read with `open_dataset`."""
    name = "ocean_time" if "ocean_time" in ds.variables else "time"
    return np.asarray(ds[name].values, dtype=np.float64)


def read_series(
    files: Sequence[Path], names: Sequence[str]
) -> tuple[np.ndarray, dict[str, np.ndarray]]:
    """The records of ``names`` over ``files``, in time order.

    Returns
    -------
    tuple
        The model times (s), and each variable stacked along time.
    """
    times: list[np.ndarray] = []
    series: dict[str, list[np.ndarray]] = {name: [] for name in names}
    for path in files:
        with open_dataset(path) as ds:
            times.append(record_times(ds))
            for name in names:
                series[name].append(np.asarray(ds[name].values, dtype=np.float64))
    return np.concatenate(times), {k: np.concatenate(v) for k, v in series.items()}


def layer_thickness(
    zeta: np.ndarray, h: np.ndarray, grid: dict[str, t.Any]
) -> np.ndarray:
    """The thickness of each s-level, from ROMS's S-coordinate stretching.

    Parameters
    ----------
    zeta : ndarray
        The free surface, ``(time, eta, xi)``.
    h : ndarray
        The depth, ``(eta, xi)``.
    grid : dict
        The blueprint's ``grid_kwargs``: ``N``, ``theta_s``, ``theta_b`` and ``hc``.

    Returns
    -------
    ndarray
        ``(time, s_rho, eta, xi)``.
    """
    n, theta_s, theta_b, hc = (grid[k] for k in ("N", "theta_s", "theta_b", "hc"))
    sc = (np.arange(n + 1) - n) / n
    csrf = (1 - np.cosh(theta_s * sc)) / (np.cosh(theta_s) - 1)
    cs = (np.exp(theta_b * csrf) - 1) / (1 - np.exp(-theta_b))
    cs[sc == 0] = 0.0
    cs[0] = -1.0
    z_w = zeta[:, None] + (zeta[:, None] + h) * (
        hc * sc[None, :, None, None] + cs[None, :, None, None] * h
    ) / (hc + h)
    z_w[:, 0] = -h
    return np.diff(z_w, axis=1)


def tracer_skill(
    online: np.ndarray,
    offline: np.ndarray,
    hz: np.ndarray,
    area: np.ndarray,
    wet: np.ndarray,
) -> np.ndarray:
    """The skill SS = 1 - rms(D_on - D_off) / rms(D_on) (percent), at each record.

    D = Hz C area, taken over the wet rho cells. A record where the online tracer is zero
    everywhere has no skill and is NaN.

    Returns
    -------
    ndarray
        One value per record.
    """
    d_on = hz * online * area
    d_off = hz * offline * area
    wet3 = np.broadcast_to(wet, d_on.shape[1:])
    skill = np.full(d_on.shape[0], np.nan)
    for i in range(d_on.shape[0]):
        norm = np.sqrt(np.mean(d_on[i][wet3] ** 2))
        if norm > 0:
            err = np.sqrt(np.mean((d_on[i] - d_off[i])[wet3] ** 2))
            skill[i] = 100.0 * (1 - err / norm)
    return skill


def skills(run: OfflineRun, step: str) -> dict[str, tuple[np.ndarray, np.ndarray]]:
    """The skill of the offline ``step`` against the online run, per CDR-LiTE tracer.

    The records are those that the online run's history and both runs' CDR-LiTE output
    hold, matched by model time to the second. Nothing filters on the release: a record
    where the online tracer is zero everywhere has no skill (NaN). Hz comes from the online
    run's history ``zeta`` at each record, for both runs (the offline run's ``zeta`` differs
    from it by millimetres); the grid is the Forge step's.

    Returns
    -------
    dict
        For each tracer, the model times (s) of the common records and the skill (percent)
        at each.
    """
    import xarray as xr

    (grid_file,) = (run.root(FORGE_STEP) / "input_data").glob("*_grid.nc")
    with xr.open_dataset(grid_file) as grid:
        h = grid["h"].values
        area = 1.0 / (grid["pm"].values * grid["pn"].values)
        wet = grid["mask_rho"].values > 0
    glob = "*_cdrtrc.*.nc"
    t_on, on = read_series(run.outputs(ONLINE, glob), CDR_TRACERS)
    t_off, off = read_series(run.outputs(step, glob), CDR_TRACERS)
    t_his, his = read_series(run.outputs(ONLINE, "output_his.*.nc"), ["zeta"])

    def seconds(times: np.ndarray) -> np.ndarray:
        return np.rint(times).astype(np.int64)

    common = np.intersect1d(
        np.intersect1d(seconds(t_on), seconds(t_off)), seconds(t_his)
    )
    assert common.size, (t_on[:3], t_off[:3], t_his[:3])
    i_on, i_off, i_his = (
        np.searchsorted(seconds(times), common) for times in (t_on, t_off, t_his)
    )
    hz = layer_thickness(his["zeta"][i_his], h, run.blueprint["domain"]["grid_kwargs"])
    return {
        tracer: (
            common.astype(np.float64),
            tracer_skill(on[tracer][i_on], off[tracer][i_off], hz, area, wet),
        )
        for tracer in CDR_TRACERS
    }


# ----------------------------------------------------------------------------------
# tests
# ----------------------------------------------------------------------------------


def test_all_steps_done(run: OfflineRun) -> None:
    """Every step's sentinel reached ``Done``."""
    assert run.statuses == ALL_DONE, run_log_tails(run.data_home, RUN_ID)


def test_workplan_status_shows_every_step_done(run: OfflineRun) -> None:
    """``cstar run status`` marks every step in its Done column."""
    assert_status_shows_done(run, STEPS)


@pytest.mark.parametrize("step", [ONLINE, *OFFLINE_STEPS])
def test_roms_logs_are_clean(run: OfflineRun, step: str) -> None:
    """The ROMS step's stdout shows time stepping ran and contains no ROMS failure markers."""
    lines = run.log_text(step).splitlines()
    assert any("started time-stepping" in line for line in lines), "ROMS never stepped"
    hits = [line.strip() for line in lines if ROMS_FAILURE_PATTERN.search(line)]
    assert not hits, hits[:10]


def expected_records(run: OfflineRun, step: str) -> np.ndarray:
    """The model times (s) of the records ``step`` writes: every `PERIOD` from one after
    its start to `OFFLINE_END`.
    """
    reference = datetime.fromisoformat(run.blueprint["run"]["model_reference_date"])

    def model_seconds(when: datetime) -> int:
        return round((when - reference).total_seconds())

    return np.arange(
        model_seconds(OFFLINE_RUN_START[step] + PERIOD),
        model_seconds(OFFLINE_END) + 1,
        round(PERIOD.total_seconds()),
    )


@pytest.mark.parametrize("step", OFFLINE_STEPS)
def test_offline_skill(
    run: OfflineRun, step: str, capsys: pytest.CaptureFixture[str]
) -> None:
    """Each CDR-LiTE tracer of an offline run matches the online one at every record.

    The records compared are every `PERIOD` from the offline run's first record to
    `OFFLINE_END`, with no gap. The gate is `MIN_SKILL` percent at every record where the
    online tracer is not zero; the minimum per tracer is printed (``-s`` shows it).
    """
    result = skills(run, step)
    expected = expected_records(run, step)
    lines = []
    for tracer, (times, skill) in result.items():
        np.testing.assert_array_equal(
            times, expected, err_msg=f"{tracer}: records compared"
        )
        valid = np.isfinite(skill)
        assert valid.any(), f"{tracer}: the online tracer is zero at every record"
        low = int(np.nanargmin(skill))
        lines.append(
            f"{step} {tracer}: min SS {skill[low]:.4f} % at t={times[low]:.0f} s "
            f"({valid.sum()} of {skill.size} records), last {skill[valid][-1]:.4f} %"
        )
    with capsys.disabled():
        print("\n" + "\n".join(lines))
    for tracer, (times, skill) in result.items():
        assert np.nanmin(skill) >= MIN_SKILL, "\n".join(lines)


@pytest.mark.parametrize("step", OFFLINE_STEPS)
def test_offline_logs_show_no_skipped_check(run: OfflineRun, step: str) -> None:
    """The offline step's log shows no C-Star check was skipped with a warning, and that ROMS
    read the offline namelist and the saved physics and finished.

    C-Star's checks log nothing when they pass, so this cannot show that they ran: the
    refusal tests below do. A skipped check does log a warning, which would mean the
    advection settings or bulk heights of the saved physics were not compared with the
    online run's, or its headers could not be read.
    """
    log = run.log_text(step)
    assert "Could not compare" not in log
    assert "were not checked" not in log
    assert "OFFLINE_SETTINGS: offline = .true." in log
    assert "offline_frc: zeta covers" in log
    if step == OFFLINE_SWFLX:
        assert "offline_frc: swflx covers" in log
    assert "MPI_run_time" in log
    assert "Simulation completed successfully" in log


# ----------------------------------------------------------------------------------
# flux correction
# ----------------------------------------------------------------------------------


def model_seconds(run: OfflineRun, when: datetime) -> float:
    """The model time (s) of ``when``, from the blueprint's reference date."""
    reference = datetime.fromisoformat(run.blueprint["run"]["model_reference_date"])
    return (when - reference).total_seconds()


def test_flux_correction_file(run: OfflineRun) -> None:
    """The flux step wrote its file, with ``dt``, the flux source and the step grid ROMS reads.

    The file is ``output/flux_correction.nc`` with its ``.json`` beside it; the step's record
    lists it as an ``analysis`` product with the role the ``flux-correction-from`` directive
    reads. Its ``cor_time`` records lie a whole number of steps from `OFFLINE_START`, from
    at or before it to at or after `OFFLINE_END`.
    """
    output = run.root(FLUX_STEP) / "output"
    path = output / FLUX_CORRECTION_FILENAME
    assert path.is_file(), sorted(p.name for p in output.iterdir())
    assert path.with_suffix(".json").is_file()
    recorded = recorded_files_in(
        output, ArtifactKind.analysis, lambda p: p, role=FLUX_CORRECTION_ROLE
    )
    assert [p.resolve() for p in recorded] == [path.resolve()]

    with open_dataset(path) as ds:
        assert float(ds.attrs["dt"]) == DT
        assert ds.attrs["swflx_source"] == "saved:swflx"
        units = ds["cor_time"].attrs["units"]
        days = days_per_unit(units)
        assert days is not None, units
        seconds = np.asarray(ds["cor_time"].values, dtype=np.float64) * days * 86400
    steps = (seconds - model_seconds(run, OFFLINE_START)) / DT
    np.testing.assert_allclose(steps, np.rint(steps), atol=1e-6)
    # the tolerance (in steps) of the coverage check `setup` makes on the file
    tol = OFFLINE_FLUX_COR_STEP_TOLERANCE * DT
    assert seconds.min() <= model_seconds(run, OFFLINE_START) + tol, seconds[:3]
    assert seconds.max() >= model_seconds(run, OFFLINE_END) - tol, seconds[-3:]


def test_flux_correction_matches_a_command_line_run(
    run: OfflineRun, tmp_path: Path
) -> None:
    """The step's file holds the arrays the tool's command line writes for the same run.

    The command line gets the finished online run's files and every setting as an argument
    (no ``--namelist``): the grid, the saved physics and surface flux, the time step, the
    flux source and open sides ROMS read (from the namelist it wrote), no river, and the
    offline run's start and end. The seven arrays (``cor_time``, ``du_cor0`` to
    ``dv_cor2``) must be byte for byte those of ``output/flux_correction.nc``.
    """
    nml = RomsNamelistOfflineV0_18_0.read(
        run.root(OFFLINE_FLUXCOR) / "work" / GENERATED_NAMELIST_NAME
    )
    group = offline_settings_of(nml)
    assert group is not None
    boundary = nml.boundary_settings
    sides = "".join(
        side
        for side, is_open in zip(
            "WESN",
            (
                boundary.obc_west,
                boundary.obc_east,
                boundary.obc_south,
                boundary.obc_north,
            ),
            strict=True,
        )
        if is_open
    )
    (grid,) = (run.root(FORGE_STEP) / "input_data").glob("*_grid.nc")
    swflx = run.outputs(ONLINE, "output_flx_his.*.nc")
    by_hand = tmp_path / "by_hand.nc"
    argv = [sys.executable, "-m", "cstar.applications.flux_correction.tool"]
    argv += ["--grid", str(grid)]
    for path in run.outputs(ONLINE, "output_his.*.nc"):
        argv += ["--phys", str(path)]
    for path in swflx:
        argv += ["--swflx-from", str(path)]
    argv += [
        "--swflx",
        "swflx",
        "--dt",
        repr(nml.time_stepping.dt),
        "--flux-from",
        "u" if group.offline_ubar_from_u else "ubar",
        "--open",
        sides or "none",
        "--river",
        "none",
        "--start",
        repr(model_seconds(run, OFFLINE_START)),
        "--end",
        repr(model_seconds(run, OFFLINE_END)),
        "--out",
        str(by_hand),
    ]
    subprocess.run(argv, check=True, capture_output=True, text=True)

    names = ["cor_time"] + [f"d{c}_cor{k}" for c in "uv" for k in range(3)]
    with (
        open_dataset(by_hand) as hand,
        open_dataset(run.root(FLUX_STEP) / "output" / FLUX_CORRECTION_FILENAME) as step,
    ):
        for name in names:
            assert hand[name].values.tobytes() == step[name].values.tobytes(), name


def test_carried_zeta_matches_the_online_history(
    run: OfflineRun, capsys: pytest.CaptureFixture[str]
) -> None:
    """``offline_fluxcor`` carries the online free surface to `ZETA_GATE`.

    The offline and online ``output_his`` records are matched by model time to the second.
    An offline history file starts with the record at the run's start (as the online one
    does), so the records are that one and every `PERIOD` to `OFFLINE_END`, and the online
    history must hold every one of them. The maximum |zeta_offline - zeta_online|
    over them is printed (``-s`` shows it), together with ``offline_swflx``'s, which has no
    correction and carries its own free surface, as the uncorrected comparison.
    """

    def max_difference(step: str) -> tuple[float, int]:
        t_on, on = read_series(run.outputs(ONLINE, "output_his.*.nc"), ["zeta"])
        t_off, off = read_series(run.outputs(step, "output_his.*.nc"), ["zeta"])
        sec_on, sec_off = (np.rint(x).astype(np.int64) for x in (t_on, t_off))
        common = np.intersect1d(sec_on, sec_off)
        expected = np.concatenate(
            [
                [round(model_seconds(run, OFFLINE_RUN_START[step]))],
                expected_records(run, step),
            ]
        )
        np.testing.assert_array_equal(
            sec_off, expected, err_msg=f"{step}: the offline run's records"
        )
        np.testing.assert_array_equal(
            common, expected, err_msg=f"{step}: records both runs hold"
        )
        diff = np.abs(
            off["zeta"][np.searchsorted(sec_off, common)]
            - on["zeta"][np.searchsorted(sec_on, common)]
        )
        assert np.isfinite(diff).all(), step
        return float(diff.max()), common.size

    corrected, n_records = max_difference(OFFLINE_FLUXCOR)
    uncorrected, _ = max_difference(OFFLINE_SWFLX)
    with capsys.disabled():
        print(
            f"\n{OFFLINE_FLUXCOR}: max |zeta_offline - zeta_online| {corrected:.3e} m "
            f"over {n_records} records (gate {ZETA_GATE:g} m); without the correction "
            f"({OFFLINE_SWFLX}): {uncorrected:.3e} m"
        )
    assert corrected <= ZETA_GATE


def test_offline_fluxcor_skill(
    run: OfflineRun, capsys: pytest.CaptureFixture[str]
) -> None:
    """Each CDR-LiTE tracer of ``offline_fluxcor`` matches the online one at `MIN_SKILL`.

    The same check as `test_offline_skill`, for the run that carries the online free surface.
    """
    test_offline_skill(run, OFFLINE_FLUXCOR, capsys)


def test_offline_fluxcor_log(run: OfflineRun) -> None:
    """ROMS read the correction, and no check on it was skipped.

    The log shows the correction's ``dt`` and ``swflx_source``, and no skipped check. The
    namelist ROMS read carries the free surface (``offline_zeta_mode = 'carry'``), has the
    correction on, and lists the file among its forcing files.
    """
    log = run.log_text(OFFLINE_FLUXCOR)
    assert "Could not compare" not in log
    assert "were not checked" not in log
    assert re.search(rf"\bdt\s*=\s*{DT:g}\b", log), "no dt of the correction in the log"
    assert re.search(r"swflx_source\s*=\s*saved:swflx", log), (
        "no swflx_source in the log"
    )
    assert "Simulation completed successfully" in log

    nml = RomsNamelistOfflineV0_18_0.read(
        run.root(OFFLINE_FLUXCOR) / "work" / GENERATED_NAMELIST_NAME
    )
    assert is_offline(nml)
    group = offline_settings_of(nml)
    assert group is not None
    assert group.offline_zeta_mode == "carry"
    assert group.offline_flux_cor is True
    assert any(FLUX_CORRECTION_FILENAME in f for f in nml.forcing_files.frcfiles)


# ----------------------------------------------------------------------------------
# refusals
# ----------------------------------------------------------------------------------
#
# Each test copies what it needs from the finished run into a temporary directory, changes
# one thing, and runs the check a user meets before ROMS computes anything:
#
# - `apply_directives` is what a workplan step runs on its compute node first: it applies
#   the step's directives and each directive verifies the files it found against the run's
#   window and namelist overrides. The step's real ``directives.yaml`` is used, with the
#   online run's output named by ``path`` instead of ``step``.
# - `ROMSSimulation._validate_offline_inputs` is one of the checks ``setup`` runs after it
#   has staged the inputs and before it builds or runs ROMS. In ``setup`` the namelist is
#   the template plus the blueprint's overrides; the test instead reads the namelist the
#   step wrote (``cstar_generated_roms.nml``), the headers of the saved physics files, and
#   the online run's namelist beside them. `validate_forcing_coverage` does the same for
#   the coverage check ``setup`` runs next.


def forge_output_blueprint(run: OfflineRun) -> Path:
    """The blueprint the Forge step wrote, which the ROMS steps start from."""
    (path,) = (run.root(FORGE_STEP) / "output").glob("B_*.yaml")
    return path


def apply_directives(
    run: OfflineRun,
    tmp_path: Path,
    step: str,
    edit: Callable[[dict[str, t.Any]], None] = lambda directives: None,
    physics: Path | None = None,
    correction: Path | None = None,
) -> str:
    """Apply the real directives of ``step`` to the Forge blueprint, with ``edit`` applied.

    The online run's files are named by ``path`` where the workplan named the step: its
    ``output`` directory, or ``physics`` for the saved physics; the flux step's by its
    ``output`` directory, or ``correction`` (a file or its folder). ``edit`` changes the
    directives mapping.

    Returns
    -------
    str
        The final blueprint's path.

    Raises
    ------
    CstarError
        If a directive refuses the files.
    """
    real = yaml.safe_load((run.root(step) / "work" / "directives.yaml").read_text())
    directives = real["directives"]
    directives["apply-overrides"]["overrides"]["working_dir"] = str(tmp_path / "wd")
    online = run.root(ONLINE) / "output"
    sources = {
        "offline-physics-from": physics or online,
        "continue-from": online,
        "flux-correction-from": correction or run.root(FLUX_STEP) / "output",
    }
    for key, path in sources.items():
        if key in directives:
            directives[key] = {
                **{k: v for k, v in directives[key].items() if k != "step"},
                "path": str(path),
            }
    edit(directives)
    file = tmp_path / "directives.yaml"
    file.write_text(yaml.safe_dump(real))
    return DirectiveConfig.apply_directives(str(file), str(forge_output_blueprint(run)))


def set_end_date(end: datetime) -> Callable[[dict[str, t.Any]], None]:
    """An edit that ends the step at ``end``."""

    def edit(directives: dict[str, t.Any]) -> None:
        overrides = directives["apply-overrides"]["overrides"]
        overrides["runtime_params"]["end_date"] = _iso(end)

    return edit


@pytest.mark.parametrize("step", OFFLINE_STEPS)
def test_the_directives_accept_the_real_files(
    run: OfflineRun, tmp_path: Path, step: str
) -> None:
    """The control for the refusals below: the unchanged directives pass on the real files."""
    apply_directives(run, tmp_path, step)


def test_refuses_physics_that_starts_after_the_run(
    run: OfflineRun, tmp_path: Path
) -> None:
    """Without the online run's first history file, ``offline_bulk`` (which starts with the
    online run) has no physics record at or before its start.
    """
    physics = tmp_path / "physics"
    physics.mkdir()
    first = f"output_his.{START:%Y%m%d%H%M%S}.nc"
    for path in run.outputs(ONLINE, "output_his.*.nc"):
        if path.name != first:
            (physics / path.name).symlink_to(path)
    with pytest.raises(
        CstarError, match=r"the first record is at .*, after start_date"
    ):
        apply_directives(run, tmp_path, OFFLINE_BULK, physics=physics)


def test_refuses_physics_that_does_not_run_past_the_end(
    run: OfflineRun, tmp_path: Path
) -> None:
    """Ending ``offline_bulk`` where the online run ends leaves no history record after it."""
    with pytest.raises(
        CstarError, match=r"the last record is at .*, not after end_date"
    ):
        apply_directives(run, tmp_path, OFFLINE_BULK, set_end_date(END))


def test_refuses_swflx_that_starts_after_the_run(
    run: OfflineRun, tmp_path: Path
) -> None:
    """``offline_swflx`` run from the online start, without the restart that moves it on,
    needs a ``swflx`` record the online run never wrote.
    """
    with pytest.raises(
        CstarError,
        match=r"offline swflx files .*first record is at .*start the offline run",
    ):
        apply_directives(
            run,
            tmp_path,
            OFFLINE_SWFLX,
            lambda directives: directives.pop("continue-from"),
        )


def test_refuses_a_swflx_directive_without_offline_read_swflx(
    run: OfflineRun, tmp_path: Path
) -> None:
    """``swflx: history`` on ``offline_bulk``, whose namelist does not read it."""

    def edit(directives: dict[str, t.Any]) -> None:
        directives["offline-physics-from"]["swflx"] = "history"

    with pytest.raises(
        CstarError, match=r"names swflx: history, but .*offline_read_swflx"
    ):
        apply_directives(run, tmp_path, OFFLINE_BULK, edit)


def test_refuses_offline_read_swflx_without_a_swflx_directive(
    run: OfflineRun, tmp_path: Path
) -> None:
    """``offline_read_swflx`` on ``offline_swflx`` with a directive that names no ``swflx``."""

    def edit(directives: dict[str, t.Any]) -> None:
        del directives["offline-physics-from"]["swflx"]

    with pytest.raises(
        CstarError, match=r"sets offline_settings.offline_read_swflx = true"
    ):
        apply_directives(run, tmp_path, OFFLINE_SWFLX, edit)


def rewrite(path: Path, edit: Callable[["xr.Dataset"], None]) -> None:
    """Replace the netCDF file ``path`` (a copy) by itself with ``edit`` applied."""
    import xarray as xr

    with xr.open_dataset(path, decode_times=False, mask_and_scale=False) as ds:
        edited = ds.load()
    edit(edited)
    path.unlink()
    edited.to_netcdf(path)


@contextlib.contextmanager
def simulation_with_physics(
    run: OfflineRun,
    tmp_path: Path,
    step: str,
    files: Sequence[Path] | None,
    correction: Path | None = None,
) -> Iterator[ROMSSimulation]:
    """The `ROMSSimulation` of ``step``, listing ``files`` as its saved physics.

    The simulation is read from the blueprint that the step's real directives produce
    (`apply_directives`), and the namelist it reads is the one the step wrote
    (``cstar_generated_roms.nml``) with no overrides to layer. The files are named where
    they are; nothing is staged. With ``files`` ``None`` the simulation lists no physics.
    ``correction`` is where a step with ``flux-correction-from`` finds its file.

    Yields
    ------
    ROMSSimulation
        The simulation, with the namelist reads patched until the context exits.
    """
    (tmp_path / "directives").mkdir()
    blueprint = apply_directives(
        run, tmp_path / "directives", step, correction=correction
    )
    sim = ROMSSimulation.from_blueprint(blueprint)
    sim.offline_physics = [ROMSOfflinePhysics(location=str(p)) for p in files or ()]
    nml = RomsNamelistOfflineV0_18_0.read(
        run.root(step) / "work" / GENERATED_NAMELIST_NAME
    )
    with (
        mock.patch.object(
            ROMSSimulation, "_read_raw_namelist", return_value=(nml, type(nml), "test")
        ),
        mock.patch.object(
            ROMSSimulation, "_layer_namelist_overrides", side_effect=lambda n, *_: n
        ),
        mock.patch.object(
            ROMSSimulation,
            "_namelist_schema_and_source",
            return_value=(RomsNamelistOfflineV0_18_0, "test"),
        ),
        mock.patch.object(ROMSSimulation, "_cdr_lite_enabled", return_value=True),
    ):
        yield sim


def validate_offline_inputs(
    run: OfflineRun,
    tmp_path: Path,
    step: str,
    *,
    physics: bool = True,
    history: Callable[["xr.Dataset"], None] | None = None,
    surface_flux: Callable[["xr.Dataset"], None] | None = None,
    online_namelist: Callable[[str], str] | None = None,
) -> None:
    """Run the simulation's offline precheck on ``step``'s blueprint and namelist, with the
    online run's last history file and first ``swflx`` file as the saved physics.

    The files are copies of the real ones in ``tmp_path/online/output``, with the online
    run's namelist in ``tmp_path/online/work`` where the bulk-height check looks for it.
    ``history``, ``surface_flux`` and ``online_namelist`` change the copy of the history file,
    the ``swflx`` file and the online namelist's text. Without ``physics`` the simulation
    lists no saved physics.

    Raises
    ------
    ValueError
        If the precheck refuses.
    """
    online = tmp_path / "online"
    (online / "output").mkdir(parents=True)
    (online / "work").mkdir()
    files = []
    for source, edit in (
        (run.outputs(ONLINE, "output_his.*.nc")[-1], history),
        (run.outputs(ONLINE, "output_flx_his.*.nc")[0], surface_flux),
    ):
        copy = online / "output" / source.name
        shutil.copy(source, copy)
        if edit is not None:
            rewrite(copy, edit)
        files.append(copy)
    namelist = (run.root(ONLINE) / "work" / GENERATED_NAMELIST_NAME).read_text()
    (online / "work" / GENERATED_NAMELIST_NAME).write_text(
        online_namelist(namelist) if online_namelist else namelist
    )
    with simulation_with_physics(
        run, tmp_path, step, files if physics else None
    ) as sim:
        sim._validate_offline_inputs()


def validate_forcing_coverage(
    run: OfflineRun, tmp_path: Path, step: str, files: Sequence[Path]
) -> None:
    """Run the coverage check that ``setup`` makes on the staged forcing, on ``files`` as the
    saved physics of ``step``.

    ``files`` are the real files, read where they are: the check reads the time variable of
    each source, and the datasets are treated as staged.

    Raises
    ------
    ValueError
        If the files do not cover the step's run.
    """
    with (
        simulation_with_physics(run, tmp_path, step, files) as sim,
        mock.patch.object(
            ROMSOfflinePhysics,
            "exists_locally",
            new_callable=mock.PropertyMock,
            return_value=True,
        ),
    ):
        sim._validate_forcing_coverage()


def test_the_precheck_accepts_the_real_files(run: OfflineRun, tmp_path: Path) -> None:
    """The control for the refusals below: unchanged copies pass for both offline steps."""
    for step in OFFLINE_STEPS:
        validate_offline_inputs(run, tmp_path / step, step)


def _drop(ds: "xr.Dataset", name: str) -> None:
    """Remove the variable ``name`` from ``ds`` in place."""
    del ds[name]


def test_refuses_physics_without_a_variable_roms_reads(
    run: OfflineRun, tmp_path: Path
) -> None:
    """History files without ``AKs``."""
    with pytest.raises(ValueError, match=r"hold no AKs"):
        validate_offline_inputs(
            run, tmp_path, OFFLINE_SWFLX, history=lambda ds: _drop(ds, "AKs")
        )


def test_refuses_time_in_other_units(run: OfflineRun, tmp_path: Path) -> None:
    """History whose ``ocean_time`` is in minutes, which ROMS stops on."""

    def edit(ds: "xr.Dataset") -> None:
        ds["ocean_time"].attrs["units"] = "minutes since 2000-01-01"

    with pytest.raises(ValueError, match=r"ROMS stops unless they begin 'second'"):
        validate_offline_inputs(run, tmp_path, OFFLINE_SWFLX, history=edit)


def test_refuses_physics_advected_differently(run: OfflineRun, tmp_path: Path) -> None:
    """History from an online run with ``parabolic_splines`` on, offline namelist off."""

    def edit(ds: "xr.Dataset") -> None:
        settings = ds.attrs["settings"]
        assert "parabolic_splines=.false." in settings
        ds.attrs["settings"] = settings.replace(
            "parabolic_splines=.false.", "parabolic_splines=.true."
        )

    with pytest.raises(ValueError, match=r"advected its tracers differently"):
        validate_offline_inputs(run, tmp_path, OFFLINE_SWFLX, history=edit)


def test_refuses_swflx_in_other_units(run: OfflineRun, tmp_path: Path) -> None:
    """A ``swflx`` file in mm/day, which ROMS stops on."""

    def edit(ds: "xr.Dataset") -> None:
        ds["swflx"].attrs["units"] = "mm/day"

    with pytest.raises(ValueError, match=r"'swflx' has units 'mm/day'"):
        validate_offline_inputs(run, tmp_path, OFFLINE_SWFLX, surface_flux=edit)


def test_refuses_physics_made_with_other_bulk_heights(
    run: OfflineRun, tmp_path: Path
) -> None:
    """An online namelist with another ``bulk_tair_height``, for ``offline_bulk``, which
    recomputes rain and evaporation with the heights.
    """

    def edit(namelist: str) -> str:
        assert "bulk_tair_height = 2.0" in namelist
        return namelist.replace("bulk_tair_height = 2.0", "bulk_tair_height = 10.0")

    with pytest.raises(ValueError, match=r"bulk heights differ"):
        validate_offline_inputs(run, tmp_path, OFFLINE_BULK, online_namelist=edit)


def test_the_coverage_check_accepts_the_real_files(
    run: OfflineRun, tmp_path: Path
) -> None:
    """The control for the refusal below: all the online history covers ``offline_swflx``."""
    validate_forcing_coverage(
        run, tmp_path, OFFLINE_SWFLX, run.outputs(ONLINE, "output_his.*.nc")
    )


def test_refuses_physics_with_no_record_after_the_end(
    run: OfflineRun, tmp_path: Path
) -> None:
    """Without the online run's last history file, ``offline_swflx`` ends on the last record,
    and ROMS reads the one after it in its last step.
    """
    files = run.outputs(ONLINE, "output_his.*.nc")[:-1]
    with pytest.raises(ValueError, match=r"has no record after the run ends"):
        validate_forcing_coverage(run, tmp_path, OFFLINE_SWFLX, files)


def test_refuses_physics_given_to_a_run_that_is_not_offline(
    run: OfflineRun, tmp_path: Path
) -> None:
    """The online step's namelist is not offline, so it would not read the physics."""
    with pytest.raises(ValueError, match=r"does not set offline_settings.offline"):
        validate_offline_inputs(run, tmp_path, ONLINE)


def test_refuses_an_offline_run_without_physics(
    run: OfflineRun, tmp_path: Path
) -> None:
    """The ``offline_swflx`` namelist is offline, and the blueprint lists no physics."""
    with pytest.raises(ValueError, match=r"lists no forcing.offline_physics"):
        validate_offline_inputs(run, tmp_path, OFFLINE_SWFLX, physics=False)


def test_refuses_physics_without_its_time_variable(
    run: OfflineRun, tmp_path: Path
) -> None:
    """History files without ``ocean_time``, which ROMS reads the physics on."""
    with pytest.raises(ValueError, match=r"has no time variable 'ocean_time'"):
        validate_offline_inputs(
            run, tmp_path, OFFLINE_SWFLX, history=lambda ds: _drop(ds, "ocean_time")
        )


def test_refuses_swflx_when_the_online_run_saved_none(
    run: OfflineRun, tmp_path: Path
) -> None:
    """``swflx: history`` on a folder that holds only ``output_his`` files."""
    physics = tmp_path / "physics"
    physics.mkdir()
    for path in run.outputs(ONLINE, "output_his.*.nc"):
        (physics / path.name).symlink_to(path)
    with pytest.raises(
        FileNotFoundError, match=r"No surface-flux history files located"
    ):
        apply_directives(run, tmp_path, OFFLINE_SWFLX, physics=physics)


def test_refuses_a_correction_made_for_another_time_step(
    run: OfflineRun, tmp_path: Path
) -> None:
    """``offline_fluxcor`` given a copy of the correction whose ``dt`` is doubled.

    The check is the one ``setup`` runs on the file (`ROMSSimulation`'s
    ``_validate_offline_flux_correction_file``), which the directive reuses and does not
    repeat. The unchanged copy is the control.
    """
    folder = tmp_path / "correction"
    folder.mkdir()
    copy = folder / FLUX_CORRECTION_FILENAME
    shutil.copy(run.root(FLUX_STEP) / "output" / FLUX_CORRECTION_FILENAME, copy)
    nml = RomsNamelistOfflineV0_18_0.read(
        run.root(OFFLINE_FLUXCOR) / "work" / GENERATED_NAMELIST_NAME
    )
    group = offline_settings_of(nml)
    assert group is not None
    for name in ("control", "edited"):
        (tmp_path / name).mkdir()

    with simulation_with_physics(
        run, tmp_path / "control", OFFLINE_FLUXCOR, None, folder
    ) as sim:
        sim._validate_offline_flux_correction_file(nml, group)

    def double_dt(ds: "xr.Dataset") -> None:
        ds.attrs["dt"] = 2 * DT

    rewrite(copy, double_dt)
    with (
        simulation_with_physics(
            run, tmp_path / "edited", OFFLINE_FLUXCOR, None, folder
        ) as sim,
        pytest.raises(ValueError, match=rf"made for dt = {2 * DT} s, but this run's"),
    ):
        sim._validate_offline_flux_correction_file(nml, group)
