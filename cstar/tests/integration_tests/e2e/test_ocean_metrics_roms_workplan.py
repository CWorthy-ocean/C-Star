"""Tier 2: ocean-metrics checks between two UCLA-ROMS segments, through the ``cstar`` CLI.

The smoke test of the experimental ``ocean_metrics`` application on real model
output. A MARBL Forge build of the tiny test domain, with an alkalinity release, runs
as two half-hour segments, the second continuing from the first. Both write restarts
every 15 minutes and 5-minute physics, BGC and CDR averages::

    forge -> seg-1 -> check-1 -> seg-2 -> check-2
                                   |
                                   +----> check-avg

- ``check-1`` gates, in series: it reads seg-1's restarts through seg-1's step
  record, and seg-2 waits for it.
- ``check-2`` runs the shipped ``mid-run-check`` template on both segments' restarts,
  with no observation catalogs, so the observation pages are skipped.
- ``check-avg`` runs run health on the averaged files of both segments. **A
  workaround:** a check's ``outputs`` name only restart files, so its suite file names
  the averaged files with absolute globs into this run's directory.

**A second workaround:** every check judges by a limits file that reports, rather than
stops on, NaN in a variable other than the ones asserted finite here. ocean-metrics
reads the ParallelIO (CDF-5) output through a reference that gives every variable a
fill value of 0, so an exact zero in an ocean cell (MARBL's pH on the domain's edge,
a CDR source where nothing is released) reads as NaN, which the shipped limits stop on.

It compiles ROMS twice, so it takes a few minutes. The module skips where
ocean-metrics is not installed, as in CI.
"""

import json
import typing as t
from collections.abc import Callable, Iterator, Sequence
from dataclasses import dataclass
from datetime import timedelta
from pathlib import Path

import numpy as np
import pytest
import yaml

from cstar.applications.core import ArtifactKind
from cstar.orchestration.manifest import product_paths
from cstar.tests.integration_tests.cases import (
    MARBL_CDR_FORCING,
    MODEL_REFERENCE_DATE,
    RUN_START,
)
from cstar.tests.integration_tests.cli_harness import (
    DONE,
    TERMINAL,
    kill_run,
    make_cli_env,
    read_status,
    run_cstar,
    run_log_tails,
    sentinel_path,
    step_root,
    wait_for_terminal,
)

if t.TYPE_CHECKING:
    from cstar.applications.forge.blueprint import ForgeBlueprint

pytest.importorskip("ocean_metrics")

from cstar.applications import ocean_metrics as app

pytestmark = pytest.mark.requires_tools("nccopy", "mpirun", "mpifort or gfortran")

RUN_ID = "om-roms-smoke"
FORGE, SEG_1, CHECK_1, SEG_2, CHECK_2, CHECK_AVG = (
    "forge",
    "seg-1",
    "check-1",
    "seg-2",
    "check-2",
    "check-avg",
)
STEPS = (FORGE, SEG_1, CHECK_1, SEG_2, CHECK_2, CHECK_AVG)
SPLIT = RUN_START + timedelta(minutes=30)
"""Where seg-1 ends and seg-2 continues."""
RESTART_PERIOD = 900
AVERAGE_PERIOD = 300.0
RECORDS_PER_FILE = 3
SEGMENT_SECONDS = (SPLIT - RUN_START).total_seconds()
RESTARTS_PER_SEGMENT = round(SEGMENT_SECONDS / RESTART_PERIOD)
AVERAGE_FILES_PER_SEGMENT = round(SEGMENT_SECONDS / (AVERAGE_PERIOD * RECORDS_PER_FILE))
OUTPUT_OVERRIDES = {
    "ocean_vars": {
        "output_period_rst": RESTART_PERIOD,
        "nrpf_rst": 1,
        "wrt_file_avg": True,
        "output_period_avg": AVERAGE_PERIOD,
        "nrpf_avg": RECORDS_PER_FILE,
    },
    "bgc": {
        "wrt_avg": True,
        "output_period_avg": AVERAGE_PERIOD,
        "nrpf_avg": RECORDS_PER_FILE,
    },
    "cdr_output": {"output_period": AVERAGE_PERIOD, "nrpf": RECORDS_PER_FILE},
    "marbl_bgc": {"marbl_timestep": AVERAGE_PERIOD},
}
"""Restarts every 15 minutes, one per file, and 5-minute averages, three per file: every
stream's file covers a whole number of restart periods (ucla-roms' precheck), and the
``_cdr`` average ends on a MARBL step."""
AVERAGE_STREAMS = {
    "physics_avg": "output_avg",
    "bgc_avg": "output_bgc_avg",
    "cdr_avg": "output_cdr",
}
"""The averaged sources ``check-avg`` reads, and the stem of their files."""
CDF5_ZERO_LIMITS = {
    "checks": {
        "health.nonfinite": {
            "report": {"above": 0},
            "basis": (
                "WORKAROUND: ocean-metrics reads CDF-5 output with a fill value of 0, "
                "so an exact zero reads as NaN; report it until that is fixed."
            ),
        }
    }
}
"""The limits every check judges by: see the module's second workaround."""
FINITE = ("temp", "salt", "zeta", "ALK", "DIC")
"""Variables of the restarts the checks must find no NaN in, whatever the limits."""
FINITE_AVERAGES = {
    "physics_avg": ("zeta", "u", "v"),
    "bgc_avg": ("ALK", "DIC"),
    "cdr_avg": ("temp", "salt", "ALK", "DIC"),
}
"""The same, for each averaged source: what this test's output settings write."""
SCHEDULED_MESSAGE = "run scheduling has completed"
POLL_INTERVAL = 5.0
RUN_TIMEOUT = 60 * 60


@dataclass(frozen=True)
class RomsCheckRun:
    """The finished run and where its files are."""

    env: dict[str, str]
    data_home: Path
    state_home: Path
    grid: Path
    limits: Path
    statuses: dict[str, int | None]
    output: str

    def root(self, step: str) -> Path:
        """The directory ``step`` ran in."""
        return step_root(self.data_home, RUN_ID, step)

    def log(self, step: str) -> str:
        """The step's log."""
        logs = sorted((self.root(step) / "logs").glob("*.out"))
        return "\n".join(log.read_text(errors="replace") for log in logs)

    def checks(self, step: str, suite: str) -> dict[str, t.Any]:
        """The ``checks.json`` of a check step's report."""
        path = self.root(step) / "output" / suite / app.CHECKS_FILENAME
        return json.loads(path.read_text())

    def suite(self, step: str) -> dict[str, t.Any]:
        """The suite a check step ran."""
        return yaml.safe_load((self.root(step) / "work" / "suite.yaml").read_text())


def write_segment_suite(path: Path) -> Path:
    """A run-health check of one segment; ``outputs`` and ``grid`` fill its source."""
    suite = {
        "name": "segment-check",
        "refresh": {
            "catalog": "replaced.yaml",
            "sources": [
                {
                    "name": "segment",
                    "files": "replaced_rst.*.nc",
                    "ref": "replaced.parquet",
                    "keep": "latest-per-file",
                }
            ],
        },
        "defaults": {"test": "segment"},
        "pages": [{"title": "Run health", "health": {"draw": "summary"}}],
    }
    path.write_text(yaml.safe_dump(suite, sort_keys=False))
    return path


def write_averages_suite(path: Path, data_home: Path, grid: Path) -> Path:
    """A run-health check of both segments' averaged files.

    The workaround: the files are named by absolute globs into this run's step
    directories, which the step's ``outputs`` cannot name.
    """
    check_output = step_root(data_home, RUN_ID, CHECK_AVG) / "output"
    sources = [
        {
            "name": name,
            "files": [
                str(step_root(data_home, RUN_ID, seg) / "output" / f"{stem}.*.nc")
                for seg in (SEG_1, SEG_2)
            ],
            "grid": str(grid),
            "ref": str(check_output / "refs" / f"{name}.parquet"),
        }
        for name, stem in AVERAGE_STREAMS.items()
    ]
    suite = {
        "name": "averages-check",
        "refresh": {
            "catalog": str(check_output / "catalogs" / "averages.yaml"),
            "sources": sources,
        },
        "catalog_search_paths": [str(check_output / "catalogs")],
        "pages": [
            {
                "title": f"Run health of {name}",
                "health": {"source": name, "draw": "summary"},
            }
            for name in AVERAGE_STREAMS
        ],
    }
    path.write_text(yaml.safe_dump(suite, sort_keys=False))
    return path


def write_workplan(
    root: Path, forge_blueprint: Path, grid_filename: str, data_home: Path
) -> Path:
    """Write the six-step workplan beside its suites."""
    grid = f"{{{{root_dir: {FORGE}}}}}/input_data/{grid_filename}"
    grid_path = step_root(data_home, RUN_ID, FORGE) / "input_data" / grid_filename
    segment_suite = write_segment_suite(root / "segment-check.yaml")
    averages_suite = write_averages_suite(
        root / "averages-check.yaml", data_home, grid_path
    )
    limits = root / "limits.yaml"
    limits.write_text(yaml.safe_dump(CDF5_ZERO_LIMITS, sort_keys=False))

    def output_of(*segments: str) -> dict[str, t.Any]:
        return {seg: {"location": f"{{{{output_dir: {seg}}}}}"} for seg in segments}

    def check(
        name: str, depends_on: list[str], overrides: dict[str, t.Any]
    ) -> dict[str, t.Any]:
        return {
            "name": name,
            "application": "ocean_metrics",
            "blueprint": "inline",
            "depends_on": depends_on,
            "blueprint_overrides": {**overrides, "limits": {"location": str(limits)}},
            "compute_overrides": {"local": {"max_walltime": "00:20:00"}},
        }

    steps = [
        {
            "name": FORGE,
            "application": "forge",
            "blueprint": str(forge_blueprint),
            "compute_overrides": {"local": {"max_walltime": "00:30:00"}},
        },
        {
            "name": SEG_1,
            "application": "ucla_roms",
            "blueprint": {"from_step": FORGE},
            "depends_on": [FORGE],
            "blueprint_overrides": {"runtime_params": {"end_date": SPLIT.isoformat()}},
            "compute_overrides": {"local": {"max_walltime": "01:00:00"}},
        },
        check(
            CHECK_1,
            [SEG_1],
            {
                "suite_file": {"location": str(segment_suite)},
                "outputs": output_of(SEG_1),
                "grid": {"location": grid},
                "gate": True,
            },
        ),
        {
            "name": SEG_2,
            "application": "ucla_roms",
            "blueprint": {"from_step": FORGE},
            "depends_on": [FORGE, SEG_1, CHECK_1],
            "directives": {"continue-from": {"step": SEG_1}},
            "compute_overrides": {"local": {"max_walltime": "01:00:00"}},
        },
        check(
            CHECK_2,
            [SEG_1, SEG_2],
            {
                "suite": "mid-run-check",
                "outputs": output_of(SEG_1, SEG_2),
                "grid": {"location": grid},
            },
        ),
        check(
            CHECK_AVG,
            [SEG_1, SEG_2],
            {"suite_file": {"location": str(averages_suite)}},
        ),
    ]
    workplan = root / "workplan.yaml"
    workplan.write_text(
        yaml.safe_dump(
            {
                "name": RUN_ID,
                "description": "two ROMS segments checked by ocean-metrics",
                "steps": steps,
            },
            sort_keys=False,
        )
    )
    return workplan


@pytest.fixture(scope="module")
def roms_run(
    forge_blueprint_factory: Callable[..., tuple["ForgeBlueprint", Path]],
    cstar_shim: Path,
    tmp_path_factory: pytest.TempPathFactory,
) -> Iterator[RomsCheckRun]:
    """Run the workplan once for the module and wait for every step to end."""
    root = tmp_path_factory.mktemp("om-roms")
    blueprint, blueprint_path = forge_blueprint_factory(
        "unified",
        root / "forge",
        run_time_overrides=OUTPUT_OVERRIDES,
        cdr={"mode": "simple", "cdr_forcing": MARBL_CDR_FORCING},
    )
    # lazy: pulls in roms_tools
    from cstar.applications.forge.input_generator import netcdf_basename

    grid_filename = netcdf_basename(blueprint.name, "grid")
    data_home = root / "data"
    workplan = write_workplan(root, blueprint_path, grid_filename, data_home)
    env = make_cli_env(root, cstar_shim)
    env.pop("OCEAN_METRICS_CATALOGS", None)
    state_home = root / "state"
    try:
        proc = run_cstar(env, "workplan", "submit", "--run-id", RUN_ID, str(workplan))
        submitted = f"stdout:\n{proc.stdout}\nstderr:\n{proc.stderr}"
        if proc.returncode != 0 or SCHEDULED_MESSAGE not in proc.stdout:
            pytest.fail(f"workplan submit exited {proc.returncode}\n{submitted}")
        statuses = wait_for_terminal(
            state_home, RUN_ID, STEPS, timeout=RUN_TIMEOUT, poll_interval=POLL_INTERVAL
        )
        output = f"{submitted}\n{run_log_tails(data_home, RUN_ID, lines=80)}"
        if not all(status in TERMINAL for status in statuses.values()):
            pytest.fail(
                f"the run did not end within {RUN_TIMEOUT}s: {statuses}\n{output}"
            )
        yield RomsCheckRun(
            env=env,
            data_home=data_home,
            state_home=state_home,
            grid=step_root(data_home, RUN_ID, FORGE) / "input_data" / grid_filename,
            limits=root / "limits.yaml",
            statuses={
                step: read_status(sentinel_path(state_home, RUN_ID, step))
                for step in STEPS
            },
            output=output,
        )
    finally:
        kill_run(state_home, RUN_ID, STEPS)


def assert_finite(
    checks: dict[str, t.Any], source: str, names: Sequence[str] = FINITE
) -> None:
    """Assert run health found each of ``names`` in ``source`` free of NaN."""
    levels = {
        c["quantity"]: c["level"]
        for c in checks["checks"]
        if c["id"] == "health.nonfinite" and c["source"] == source
    }
    assert {name: levels.get(name) for name in names} == dict.fromkeys(names, "pass"), (
        levels
    )


def test_every_step_is_done(roms_run: RomsCheckRun) -> None:
    """The segments and the three checks all finish ``Done``."""
    assert roms_run.statuses == dict.fromkeys(STEPS, DONE), roms_run.output


def test_the_gating_check_reads_the_restarts_seg1_recorded(
    roms_run: RomsCheckRun,
) -> None:
    """check-1 reads exactly the restarts seg-1's step record lists, on the grid Forge
    wrote, and its run-health verdict on real output does not stop the run.
    """
    recorded = product_paths(roms_run.root(SEG_1), ArtifactKind.restart)
    assert len(recorded) == RESTARTS_PER_SEGMENT, recorded
    (source,) = roms_run.suite(CHECK_1)["refresh"]["sources"]
    assert source["files"] == [str(path) for path in sorted(recorded)], source
    assert source["grid"] == str(roms_run.grid), source

    checks = roms_run.checks(CHECK_1, "segment-check")
    assert checks["complete"] is True, checks
    assert checks["verdict"] != "stop", checks
    assert checks["limits"]["file"] == str(roms_run.limits), checks["limits"]
    assert_finite(checks, "segment")


def test_the_template_runs_on_both_segments(roms_run: RomsCheckRun) -> None:
    """check-2 writes ``mid-run-check`` from both segments' recorded restarts; its
    run-health pages draw, and the observation pages without catalogs are skipped.
    """
    (source,) = roms_run.suite(CHECK_2)["refresh"]["sources"]
    recorded = [
        path
        for seg in (SEG_1, SEG_2)
        for path in sorted(product_paths(roms_run.root(seg), ArtifactKind.restart))
    ]
    assert len(recorded) == 2 * RESTARTS_PER_SEGMENT, recorded
    assert source["files"] == [str(path) for path in recorded], source

    checks = roms_run.checks(CHECK_2, "mid-run-check")
    assert checks["complete"] is True, checks
    assert_finite(checks, source["name"])
    manifest = json.loads(
        (
            roms_run.root(CHECK_2) / "output" / "mid-run-check" / "manifest.json"
        ).read_text()
    )
    statuses = {page["title"]: page["status"] for page in manifest["pages"]}
    health = {
        title: s for title, s in statuses.items() if title.startswith("Run health")
    }
    assert health and set(health.values()) == {"ok"}, statuses
    assert "failed" not in statuses.values(), statuses


def test_averaged_records_sit_mid_window(
    roms_run: RomsCheckRun, monkeypatch: pytest.MonkeyPatch
) -> None:
    """Every averaged stream carries its windows, and ocean-metrics reads each record
    at the middle of its window from the catalog check-avg built (OM-4); run health
    on the averages finishes.
    """
    import xarray as xr
    from ocean_metrics import align, sources

    checks = roms_run.checks(CHECK_AVG, "averages-check")
    assert checks["complete"] is True, checks
    assert checks["verdict"] != "stop", checks
    assert {c["source"] for c in checks["checks"]} >= set(AVERAGE_STREAMS), checks[
        "counts"
    ]
    for name, finite in FINITE_AVERAGES.items():
        assert_finite(checks, name, finite)

    # the catalog is read as check-avg built it; a user's own catalogs rank above it
    user_catalogs = Path.home() / ".ocean-metrics" / "catalogs"
    if user_catalogs.exists():
        pytest.skip(f"{user_catalogs} could shadow the catalog check-avg built")
    catalogs = roms_run.root(CHECK_AVG) / "output" / "catalogs"
    monkeypatch.setenv("OCEAN_METRICS_CATALOGS", str(catalogs))
    monkeypatch.chdir(roms_run.root(CHECK_AVG))
    epoch = np.datetime64(MODEL_REFERENCE_DATE, "s")
    sources.read.cache_clear()
    try:
        for name, stem in AVERAGE_STREAMS.items():
            files = sorted(
                path
                for seg in (SEG_1, SEG_2)
                for path in (roms_run.root(seg) / "output").glob(f"{stem}.*.nc")
            )
            assert len(files) == 2 * AVERAGE_FILES_PER_SEGMENT, (name, files)
            middles = []
            for path in files:
                with xr.open_dataset(path, decode_times=False) as ds:
                    begin = ds["avg_begin_time"].values
                    end = ds["avg_end_time"].values
                assert np.allclose(end - begin, AVERAGE_PERIOD), (path, begin, end)
                middles.extend(
                    epoch + np.round((begin + end) / 2).astype("timedelta64[s]")
                )
            ds = sources.read(f"averages:{name}")
            times = ds["time"].values.astype("datetime64[s]")
            assert list(times) == middles, (name, times, middles)
            assert ds["time"].attrs[align.STAMP_ATTR] == "center", ds["time"].attrs
    finally:
        sources.read.cache_clear()
