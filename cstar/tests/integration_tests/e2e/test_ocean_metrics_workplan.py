"""Tier 2: ocean-metrics checks as workplan steps, through the ``cstar`` CLI.

The smoke test of the experimental ``ocean_metrics`` application without ROMS. Each
run is ``seg-A -> check-A -> seg-B``: two ``hello_world`` steps stand in for model
segments, and between them, in series, an ``ocean_metrics`` step checks a synthetic
segment's restarts. seg-B waits for the check, so the check can hold the chain.

- A passing check lets seg-B run, and leaves its report, ``checks.json`` and the
  limits it judged by.
- A ``stop`` verdict with ``gate: true`` fails the check, and seg-B fails without
  starting. Loosening the limits and submitting the run again with ``--run-id`` runs
  the check again and then seg-B, and not seg-A.
- The same ``stop`` with ``gate: false`` is logged, and seg-B runs.
- A project's own check, imported from ``check_paths``, reads seg-A's log through
  ``context`` and is judged by the limits; edited after a stop, the new code runs.
- ``suite: mid-run-check`` writes its suite with ``ocean-metrics-suite new`` and runs
  every page of the shipped template.

The segments are stand-ins, so the restarts are read from a directory the test
writes, not from a step's record (``outputs`` is a static path). A real segment's
record lookup, and averaged output, are covered by runs of ROMS, not here.

The module skips where ocean-metrics is not installed, or where the installed release
reports no verdict or reads no limits file, which ocean-metrics 0.2.0 adds (CI installs
the release C-Star's ``ocean-metrics`` extra names).
The ``mid-run-check`` case also needs a checkout of ocean-metrics, whose test fixture
builds the observation catalogs the template's pages read: name it with
``CSTAR_IT_OCEAN_METRICS_SRC``.
"""

import hashlib
import importlib.util
import json
import os
import sys
import time
import typing as t
from collections.abc import Sequence
from dataclasses import dataclass
from datetime import datetime
from pathlib import Path

import numpy as np
import pytest
import yaml

from cstar.base.exceptions import CstarError
from cstar.base.utils import slugify
from cstar.orchestration.manifest import read_step_record
from cstar.tests.integration_tests.cli_harness import (
    DONE,
    FAILED,
    kill_run,
    make_cli_env,
    read_status,
    run_cstar,
    run_log_tails,
    sentinel_path,
    step_root,
    wait_for_terminal,
)

pytest.importorskip("ocean_metrics")

from cstar.applications import ocean_metrics as app

try:
    _OM = app._import_ocean_metrics()
except CstarError as ex:
    pytest.skip(str(ex), allow_module_level=True)
if not (_OM.gives_verdict and _OM.reads_limits):
    pytest.skip(
        "the installed ocean-metrics reports no verdict or reads no limits file; "
        "these tests need ocean-metrics 0.2.0",
        allow_module_level=True,
    )

SEG_A, CHECK, SEG_B = "seg-A", "check-A", "seg-B"
STEPS = (SEG_A, CHECK, SEG_B)
SCHEDULED_MESSAGE = "run scheduling has completed"
DEPENDENCY_FAILED = "ended with status"
"""Part of the proxy's message when a dependency did not finish ``Done``."""
GATE_MESSAGE = "stop-level problem(s), and the step gates the run"
"""Part of the message of a gating check that found a ``stop``."""
WALLTIME = "00:05:00"
CHECK_WALLTIME = "00:10:00"
TEMPLATE_WALLTIME = "00:20:00"
RUN_TIMEOUT = 900.0
TEMPLATE_RUN_TIMEOUT = 1500.0
POLL_INTERVAL = 1.0
SOURCE_ENV = "CSTAR_IT_OCEAN_METRICS_SRC"
"""Names a checkout of ocean-metrics, for its suite fixture (``tests/_suite_fixture.py``)."""
HOOK_ID = "smoke.hello_lines"
"""The id of the project check's records."""

# ---------------------------------------------------------------------------------
# A synthetic segment: a UCLA-ROMS grid and whole restart files of two records each,
# after ocean-metrics' tests/_suite_fixture.py (write_model_grid, write_restart), cut
# down to a 12 x 16 grid of 4 levels. Every restart differs from the one before, by
# the same amount, so the run-health scan finds nothing with the shipped limits.
# ---------------------------------------------------------------------------------

LON = 200.0 + np.arange(16.0)
LAT = 10.0 + np.arange(12.0)
NS = 4
HC, THETA_S, THETA_B = 50.0, 5.0, 2.0
EPOCH = np.datetime64("2000-01-01T00:00:00")
DAYS = ("20120101", "20120102", "20120103", "20120104", "20120105")
"""One restart per day: run health needs four for its step test."""
STOP_TEMP = 10.0
"""A temperature limit the synthetic surface water (up to about 26 degC) breaks."""


def _bathymetry() -> tuple[np.ndarray, np.ndarray]:
    """Return ``(h, mask_rho)``: a slope from 200 m to 4000 m, with land in a corner."""
    lon, _ = np.meshgrid(LON, LAT)
    h = 200.0 + 3800.0 * (lon - LON[0]) / (LON[-1] - LON[0])
    mask = np.ones_like(h)
    mask[:3, :3] = 0.0
    h[mask == 0] = 5.0
    return h, mask


def _stretching(sigma: np.ndarray) -> np.ndarray:
    """ROMS ``Vstretching = 4`` ``Cs``."""
    cs = (1.0 - np.cosh(THETA_S * sigma)) / (np.cosh(THETA_S) - 1.0)
    return (np.exp(THETA_B * cs) - 1.0) / (1.0 - np.exp(-THETA_B))


def write_grid(path: Path) -> Path:
    """Write the segment's grid file."""
    import xarray as xr

    lon, lat = np.meshgrid(LON, LAT)
    h, mask = _bathymetry()
    rho = ("eta_rho", "xi_rho")
    xr.Dataset(
        {
            "lon_rho": (rho, lon, {"units": "degrees_east"}),
            "lat_rho": (rho, lat, {"units": "degrees_north"}),
            "h": (rho, h, {"units": "meter"}),
            "mask_rho": (rho, mask),
            "angle": (rho, np.zeros_like(h)),
            "pm": (rho, 1.0 / (111e3 * np.cos(np.deg2rad(lat)))),
            "pn": (rho, np.full_like(h, 1.0 / 111e3)),
        },
        attrs={"hc": HC, "theta_s": THETA_S, "theta_b": THETA_B, "Vtransform": 2},
    ).to_netcdf(path)
    return path


def write_restart(path: Path, day: str, index: int) -> Path:
    """Write one restart file of two records, an hour apart, the newer one last."""
    import xarray as xr

    stamp = np.datetime64(f"{day[:4]}-{day[4:6]}-{day[6:]}T00:00:00")
    seconds = float((stamp - EPOCH).astype("timedelta64[s]").astype(float))
    lon, lat = np.meshgrid(LON, LAT)
    h, mask = _bathymetry()
    sigma_r = (np.arange(NS) - NS + 0.5) / NS
    sigma_w = np.linspace(-1.0, 0.0, NS + 1)
    cs_r = _stretching(sigma_r)
    fields: dict[str, list[np.ndarray]] = {}
    for record in range(2):
        shift = 0.01 * (2 * index + record)
        zeta = 0.2 * np.sin(np.deg2rad(lon) * 3.0) + shift
        s = (HC * sigma_r[:, None, None] + h[None] * cs_r[:, None, None]) / (
            HC + h[None]
        )
        z = zeta[None] + (zeta[None] + h[None]) * s
        tracers = {
            "temp": 4.0 + 22.0 * np.exp(z / 300.0),
            "salt": 34.5 + 0.5 * np.exp(z / 200.0),
            "NO3": 1.0 + 30.0 * (1.0 - np.exp(z / 400.0)),
            "O2": 200.0 + 50.0 * np.exp(z / 100.0),
            "ALK": 2300.0 + 50.0 * (1.0 - np.exp(z / 800.0)),
            "DIC": 2000.0 + 200.0 * (1.0 - np.exp(z / 600.0)),
        }
        for name, values in tracers.items():
            fields.setdefault(name, []).append(
                np.where(mask[None] > 0, values + shift, 0.0)
            )
        fields.setdefault("u", []).append(0.1 * np.exp(z[:, :, :-1] / 100.0) + shift)
        fields.setdefault("v", []).append(0.05 * np.exp(z[:, :-1, :] / 100.0) + shift)
        fields.setdefault("zeta", []).append(np.where(mask > 0, zeta, 0.0))
        hbls = 20.0 + 10.0 * np.abs(np.sin(np.deg2rad(lat))) + shift
        fields.setdefault("hbls", []).append(np.where(mask > 0, hbls, 0.0))
    dims = {
        "u": ("time", "s_rho", "eta_rho", "xi_u"),
        "v": ("time", "s_rho", "eta_v", "xi_rho"),
        "zeta": ("time", "eta_rho", "xi_rho"),
        "hbls": ("time", "eta_rho", "xi_rho"),
    }
    units = {"temp": "Celsius", "salt": "PSU", "u": "m/s", "v": "m/s", "zeta": "m"}
    data = {
        name: (
            dims.get(name, ("time", "s_rho", "eta_rho", "xi_rho")),
            np.stack(values).astype("float32"),
            {"units": units.get(name, "mmol/m3")},
        )
        for name, values in fields.items()
    }
    xr.Dataset(
        {
            **data,
            "ocean_time": (
                "time",
                np.array([seconds - 3600.0, seconds]),
                {"long_name": "time since 2000-01-01 00:00:00", "units": "second"},
            ),
            "sigma_r": ("s_rho", sigma_r),
            "Cs_r": ("s_rho", cs_r),
            "sigma_w": ("s_w", sigma_w),
            "Cs_w": ("s_w", _stretching(sigma_w)),
        }
    ).to_netcdf(path, unlimited_dims=["time"])
    return path


@dataclass(frozen=True)
class Segment:
    """The synthetic segment's restarts and grid."""

    restarts: Path
    grid: Path


@pytest.fixture(scope="module")
def segment(tmp_path_factory: pytest.TempPathFactory) -> Segment:
    """Write the synthetic segment once for the module; the checks only read it."""
    root = tmp_path_factory.mktemp("segment")
    restarts = root / "output"
    restarts.mkdir()
    for index, day in enumerate(DAYS):
        write_restart(restarts / f"output_rst.{day}000000.nc", day, index)
    return Segment(restarts=restarts, grid=write_grid(root / "grid.nc"))


# ---------------------------------------------------------------------------------
# Suites, limits and a project check
# ---------------------------------------------------------------------------------

LIMITS_PASS = {
    "checks": {
        HOOK_ID: {
            "stop": {"below": 1},
            "basis": "seg-A printed its hello once: none means the step did not run.",
        }
    }
}
"""Site limits under which the synthetic segment passes."""
LIMITS_STOP = {
    **LIMITS_PASS,
    "ranges": {
        "temp": {
            "stop": {"above": STOP_TEMP},
            "basis": "Tight on purpose: the synthetic surface water is warmer.",
        }
    },
}
"""Site limits under which the synthetic segment's temperature stops the run."""

HOOK_V1 = '''"""A project check: count seg-A's hello lines in its log."""

from pathlib import Path

from ocean_metrics.checks import CheckRecord


def hello_lines(log_dir: str) -> list[CheckRecord]:
    """Count the hello lines of the step logs in ``log_dir``."""
    logs = sorted(Path(log_dir).glob("*.out"))
    count = sum(log.read_text().count("Goodbye, ") for log in logs)
    return [
        CheckRecord(
            id="smoke.hello_lines",
            source=log_dir,
            quantity="hello_lines",
            value=count,
            message=f"{count} hello line(s) in {len(logs)} log(s)",
        )
    ]
'''
"""The first version of the project check, which looks for the wrong greeting."""
HOOK_V2 = HOOK_V1.replace('"Goodbye, "', '"Hello, "').replace(
    "Count the hello lines", "Count the hello lines (fixed)"
)
"""The project check after the fix; a different size, so no stale bytecode is used."""


def write_suite(path: Path, *, hook: bool) -> Path:
    """Write a segment check with a run-health page, and the project check if asked.

    Its one ``refresh:`` source is filled from the blueprint's ``outputs`` and ``grid``,
    so the files, reference and catalog named here are placeholders C-Star replaces.
    """
    pages: list[dict[str, t.Any]] = [
        {"title": "Run health", "health": {"draw": "summary"}},
    ]
    if hook:
        pages.append(
            {
                "title": "Hello lines of seg-A",
                "check": {
                    "call": "smoke_checks.logs:hello_lines",
                    "args": {"log_dir": "{logs}"},
                },
            }
        )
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
        "pages": pages,
    }
    path.write_text(yaml.safe_dump(suite, sort_keys=False))
    return path


def write_limits(path: Path, limits: dict[str, t.Any]) -> Path:
    """Write a site limits file."""
    path.write_text(yaml.safe_dump(limits, sort_keys=False))
    return path


def write_hook(check_dir: Path, source: str) -> Path:
    """Write the project's check package and return its module."""
    package = check_dir / "smoke_checks"
    package.mkdir(parents=True, exist_ok=True)
    (package / "__init__.py").write_text("")
    module = package / "logs.py"
    module.write_text(source)
    return module


def sha256(path: Path) -> str:
    """The sha256 of a file's bytes."""
    return hashlib.sha256(path.read_bytes()).hexdigest()


# ---------------------------------------------------------------------------------
# The workplan and its run
# ---------------------------------------------------------------------------------


def hello_step(root: Path, name: str, depends_on: list[str]) -> dict[str, t.Any]:
    """A ``hello_world`` step standing in for a segment, with its blueprint."""
    blueprint = root / f"{slugify(name)}.yaml"
    blueprint.write_text(
        yaml.safe_dump(
            {
                "name": f"hello {name}",
                "description": f"stands in for segment {name}",
                "application": "hello_world",
                "state": "draft",
                "target": name,
                "schema_version": "1.0.0",
            },
            sort_keys=False,
        )
    )
    step: dict[str, t.Any] = {
        "name": name,
        "application": "hello_world",
        "blueprint": str(blueprint),
        "compute_overrides": {"local": {"max_walltime": WALLTIME}},
    }
    if depends_on:
        step["depends_on"] = depends_on
    return step


def write_workplan(
    root: Path, name: str, check: dict[str, t.Any], walltime: str = CHECK_WALLTIME
) -> Path:
    """Write ``seg-A -> check-A -> seg-B``, with the check's blueprint overrides.

    Every step sets ``max_walltime``: a ``local`` override is what wraps the step
    command in ``timeout``, so a hung step ends.
    """
    steps = [
        hello_step(root, SEG_A, []),
        {
            "name": CHECK,
            "application": "ocean_metrics",
            "blueprint": "inline",
            "depends_on": [SEG_A],
            "blueprint_overrides": check,
            "compute_overrides": {"local": {"max_walltime": walltime}},
        },
        hello_step(root, SEG_B, [SEG_A, CHECK]),
    ]
    workplan = root / "workplan.yaml"
    workplan.write_text(
        yaml.safe_dump(
            {"name": name, "description": "a check in series", "steps": steps},
            sort_keys=False,
        )
    )
    return workplan


def check_overrides(
    segment: Segment,
    suite: Path,
    limits: Path,
    *,
    gate: bool,
    **more: t.Any,
) -> dict[str, t.Any]:
    """The check's blueprint: the suite file, filled from the synthetic segment."""
    return {
        "suite_file": {"location": str(suite)},
        "outputs": {SEG_A: {"location": str(segment.restarts)}},
        "grid": {"location": str(segment.grid)},
        "limits": {"location": str(limits)},
        "gate": gate,
        **more,
    }


@dataclass
class CheckRun:
    """A submitted run of the workplan and where its files are."""

    root: Path
    run_id: str
    workplan: Path
    env: dict[str, str]

    @property
    def data_home(self) -> Path:
        return self.root / "data"

    @property
    def state_home(self) -> Path:
        return self.root / "state"

    def step_root(self, step: str) -> Path:
        """The directory ``step`` ran in."""
        return step_root(self.data_home, self.run_id, step)

    def log_text(self, step: str) -> str:
        """The step's log, or nothing when it never started."""
        log = self.step_root(step) / "logs" / f"{slugify(step)}.out"
        return log.read_text(errors="replace") if log.exists() else ""

    def statuses(self) -> dict[str, int | None]:
        """The sentinel status of each step."""
        return {
            step: read_status(sentinel_path(self.state_home, self.run_id, step))
            for step in STEPS
        }

    def finished_at(self, step: str) -> datetime | None:
        """When the step's record says it finished, or `None` without a record."""
        record = read_step_record(self.step_root(step))
        return record.finished_at if record else None

    def rotated(self, step: str) -> bool:
        """Whether the step's log was rotated, as a relaunch of the step does."""
        return (self.step_root(step) / "logs" / f"{slugify(step)}.out.1").exists()

    def report_dir(self) -> Path:
        """The check's report directory."""
        return self.step_root(CHECK) / "output" / "segment-check"

    def checks(self) -> dict[str, t.Any]:
        """The check's ``checks.json``."""
        return json.loads((self.report_dir() / app.CHECKS_FILENAME).read_text())

    def submit(self, timeout: float = RUN_TIMEOUT, rerun: Sequence[str] = ()) -> str:
        """Submit the workplan under the run's id and wait for every step to end.

        Parameters
        ----------
        timeout : float
            Seconds to wait for the steps.
        rerun : Sequence[str]
            Steps that ended in an earlier submission and must run again: their
            sentinels are terminal already, so each one's new record is waited for
            before the sentinels are read.

        Returns
        -------
        str
            The output of ``workplan submit`` and the step logs' tails, for messages.
        """
        before = {step: self.finished_at(step) for step in rerun}
        deadline = time.monotonic() + timeout
        proc = run_cstar(
            self.env, "workplan", "submit", "--run-id", self.run_id, str(self.workplan)
        )
        if SCHEDULED_MESSAGE not in proc.stdout:
            pytest.fail(
                f"workplan submit exited {proc.returncode}\n"
                f"stdout:\n{proc.stdout}\nstderr:\n{proc.stderr}"
            )
        for step, finished in before.items():
            while self.finished_at(step) in (None, finished):
                if time.monotonic() > deadline:
                    pytest.fail(
                        f"step {step!r} wrote no new record within {timeout}s\n"
                        f"{proc.stdout}\n{proc.stderr}\n"
                        f"{run_log_tails(self.data_home, self.run_id)}"
                    )
                time.sleep(POLL_INTERVAL)
        wait_for_terminal(
            self.state_home,
            self.run_id,
            STEPS,
            timeout=timeout,
            poll_interval=POLL_INTERVAL,
        )
        tails = run_log_tails(self.data_home, self.run_id, lines=60)
        output = f"stdout:\n{proc.stdout}\nstderr:\n{proc.stderr}\n{tails}"
        assert SCHEDULED_MESSAGE in proc.stdout, output
        return output

    def kill(self) -> None:
        """Stop any step proxy still running."""
        kill_run(self.state_home, self.run_id, STEPS)


def new_run(
    root: Path,
    shim: Path,
    run_id: str,
    check: dict[str, t.Any],
    walltime: str = CHECK_WALLTIME,
) -> CheckRun:
    """Write the workplan and the environment of a run; nothing is submitted yet.

    The environment drops ``OCEAN_METRICS_CATALOGS``, so a developer's catalogs
    cannot shadow the test's.
    """
    env = make_cli_env(root, shim)
    env.pop("OCEAN_METRICS_CATALOGS", None)
    workplan = write_workplan(root, run_id, check, walltime)
    return CheckRun(root=root, run_id=run_id, workplan=workplan, env=env)


@pytest.fixture
def run_root(tmp_path_factory: pytest.TempPathFactory) -> Path:
    """A fresh directory for one run's files and C-Star homes."""
    return tmp_path_factory.mktemp("om")


# ---------------------------------------------------------------------------------
# S1a: a passing check
# ---------------------------------------------------------------------------------


def test_a_passing_check_lets_the_chain_finish(
    run_root: Path, cstar_shim: Path, segment: Segment
) -> None:
    """A gating check that passes completes, seg-B runs, and the check leaves its
    report, the verdict and the limits it judged by, recorded in the step record.
    """
    suite = write_suite(run_root / "segment-check.yaml", hook=False)
    limits = write_limits(run_root / "limits.yaml", LIMITS_PASS)
    run = new_run(
        run_root,
        cstar_shim,
        "om-pass",
        check_overrides(segment, suite, limits, gate=True),
    )
    try:
        output = run.submit()
        assert run.statuses() == dict.fromkeys(STEPS, DONE), output
        assert "Hello, seg-B" in run.log_text(SEG_B), output
        assert app.EXPERIMENTAL_MESSAGE in run.log_text(CHECK), output

        checks = run.checks()
        assert checks["complete"] is True, checks
        assert checks["verdict"] == "pass", checks
        assert checks["counts"]["stop"] == 0, checks["counts"]
        assert checks["modes"] is None, checks
        assert checks["limits"]["file"] == str(limits), checks["limits"]
        assert checks["limits"]["sha256"] == sha256(limits), checks["limits"]
        manifest = json.loads((run.report_dir() / "manifest.json").read_text())
        assert manifest["limits"] == checks["limits"], manifest["limits"]
        assert (run.report_dir() / "report.pdf").stat().st_size > 0
        assert (run.report_dir() / "limits.yaml").is_file()

        # the suite C-Star ran: filled from outputs and grid, with the step's keys
        ran = yaml.safe_load((run.step_root(CHECK) / "work" / "suite.yaml").read_text())
        (source,) = ran["refresh"]["sources"]
        assert source["files"] == [
            str(path) for path in sorted(segment.restarts.iterdir())
        ], source
        assert source["grid"] == str(segment.grid), source
        assert ran["limits"] == str(limits), ran
        assert ran["cache_dir"] == str(run.step_root(CHECK) / "work" / "cache"), ran

        record = read_step_record(run.step_root(CHECK))
        assert record is not None, output
        roles = {(p.kind, p.metadata.get("role")) for p in record.products}
        assert {
            ("figure", "report"),
            ("analysis", "checks"),
            ("analysis", "manifest"),
            ("log", "suite"),
            ("config", "suite"),
        } <= roles, sorted(roles)
    finally:
        run.kill()


# ---------------------------------------------------------------------------------
# S1b and S1d: a gated stop, and the way back
# ---------------------------------------------------------------------------------


@dataclass(frozen=True)
class StoppedRun:
    """A run whose gating check stopped it, with what it left before any rerun."""

    run: CheckRun
    limits: Path
    output: str
    statuses: dict[str, int | None]
    check_log: str
    seg_b_log: str
    checks: dict[str, t.Any]
    seg_a_finished: datetime | None
    """When seg-A's record says it finished, to tell whether a rerun ran it again."""


@pytest.fixture(scope="module")
def stopped_run(
    tmp_path_factory: pytest.TempPathFactory, cstar_shim: Path, segment: Segment
) -> t.Iterator[StoppedRun]:
    """Run a gating check whose limits stop it, and keep what it left.

    The evidence is copied before any test reruns the check: a rerun empties the
    failed step.
    """
    root = tmp_path_factory.mktemp("om-stop")
    suite = write_suite(root / "segment-check.yaml", hook=False)
    limits = write_limits(root / "limits.yaml", LIMITS_STOP)
    run = new_run(
        root,
        cstar_shim,
        "om-gated-stop",
        check_overrides(segment, suite, limits, gate=True),
    )
    try:
        output = run.submit()
        checks_file = run.report_dir() / app.CHECKS_FILENAME
        yield StoppedRun(
            run=run,
            limits=limits,
            output=output,
            statuses=run.statuses(),
            check_log=run.log_text(CHECK),
            seg_b_log=run.log_text(SEG_B),
            checks=json.loads(checks_file.read_text()) if checks_file.exists() else {},
            seg_a_finished=run.finished_at(SEG_A),
        )
    finally:
        run.kill()


def test_a_gated_stop_holds_the_chain(stopped_run: StoppedRun) -> None:
    """A ``stop`` verdict with ``gate: true`` fails the check, and seg-B fails
    without starting, its log naming the failed dependency.
    """
    stopped = stopped_run
    assert stopped.statuses == {SEG_A: DONE, CHECK: FAILED, SEG_B: FAILED}, (
        stopped.output
    )
    assert GATE_MESSAGE in stopped.check_log, stopped.output
    assert "stop: health.range: temp" in stopped.check_log, stopped.output
    assert DEPENDENCY_FAILED in stopped.seg_b_log, stopped.output
    assert "Hello, seg-B" not in stopped.seg_b_log, stopped.output

    assert stopped.checks["verdict"] == "stop", stopped.checks
    (stop,) = [c for c in stopped.checks["checks"] if c["level"] == "stop"]
    assert (stop["id"], stop["quantity"]) == ("health.range", "temp"), stop
    assert stop["limit"]["from"] == str(stopped.limits), stop["limit"]


def test_new_limits_and_the_run_id_resume_the_chain(stopped_run: StoppedRun) -> None:
    """After a gated stop, loosening the limits file and submitting the run again
    with ``--run-id`` reruns the check and then seg-B, and not seg-A.
    """
    stopped = stopped_run
    run = stopped.run
    write_limits(stopped.limits, LIMITS_PASS)

    output = run.submit(rerun=[CHECK])

    assert run.statuses() == dict.fromkeys(STEPS, DONE), output
    # a relaunch rotates the log and writes a new record
    assert stopped.seg_a_finished is not None, stopped.output
    assert run.finished_at(SEG_A) == stopped.seg_a_finished, output
    assert not run.rotated(SEG_A), output
    assert run.rotated(CHECK), output
    assert "Hello, seg-B" in run.log_text(SEG_B), output
    checks = run.checks()
    assert checks["verdict"] == "pass", checks
    assert checks["limits"]["sha256"] == sha256(stopped.limits), checks["limits"]
    assert checks["limits"]["sha256"] != stopped.checks["limits"]["sha256"]


# ---------------------------------------------------------------------------------
# S1c: an advisory stop
# ---------------------------------------------------------------------------------


def test_an_advisory_stop_is_logged_and_the_chain_goes_on(
    run_root: Path, cstar_shim: Path, segment: Segment
) -> None:
    """The same ``stop`` with ``gate: false`` completes the check, which logs the
    finding, and seg-B, which waits for the check, runs.
    """
    suite = write_suite(run_root / "segment-check.yaml", hook=False)
    limits = write_limits(run_root / "limits.yaml", LIMITS_STOP)
    run = new_run(
        run_root,
        cstar_shim,
        "om-advisory",
        check_overrides(segment, suite, limits, gate=False),
    )
    try:
        output = run.submit()
        assert run.statuses() == dict.fromkeys(STEPS, DONE), output
        log = run.log_text(CHECK)
        assert "stop: health.range: temp" in log, output
        assert GATE_MESSAGE not in log, output
        assert "Hello, seg-B" in run.log_text(SEG_B), output
        assert run.checks()["verdict"] == "stop"
    finally:
        run.kill()


# ---------------------------------------------------------------------------------
# S1e: a project's own check
# ---------------------------------------------------------------------------------


def test_a_project_check_reads_context_and_its_fix_runs(
    run_root: Path, cstar_shim: Path, segment: Segment
) -> None:
    """A check imported from ``check_paths`` reads seg-A's log through ``context``,
    and the limits judge its record. Its first version finds no hello and stops the
    run; after the check is fixed, submitting the run again with ``--run-id`` runs
    the new code, which ``checks.json`` records by its sha256.

    Each step runs in a process of its own, so this does not exercise
    ocean-metrics' re-import of an edited check within one process.
    """
    suite = write_suite(run_root / "segment-check.yaml", hook=True)
    limits = write_limits(run_root / "limits.yaml", LIMITS_PASS)
    check_dir = run_root / "checks"
    module = write_hook(check_dir, HOOK_V1)
    run = new_run(
        run_root,
        cstar_shim,
        "om-hook",
        check_overrides(
            segment,
            suite,
            limits,
            gate=True,
            check_paths={"project": {"location": str(check_dir)}},
            context={"logs": {"location": f"{{{{logs_dir: {SEG_A}}}}}"}},
        ),
    )
    try:
        output = run.submit()
        assert run.statuses() == {SEG_A: DONE, CHECK: FAILED, SEG_B: FAILED}, output
        checks = run.checks()
        (hook,) = checks["hooks"]
        assert hook["call"] == "smoke_checks.logs:hello_lines", hook
        assert Path(hook["file"]).resolve() == module.resolve(), hook
        assert hook["sha256"] == sha256(module), hook
        (found,) = [c for c in checks["checks"] if c["id"] == HOOK_ID]
        assert (found["level"], found["value"]) == ("stop", 0.0), found
        assert found["source"] == str(run.step_root(SEG_A) / "logs"), found
        assert f"stop: {HOOK_ID}" in run.log_text(CHECK), output

        # the suite artifact lists the directories put on sys.path
        record = read_step_record(run.step_root(CHECK))
        assert record is not None, output
        (suite_product,) = [
            p
            for p in record.products
            if p.metadata.get("role") == "suite" and p.kind == "config"
        ]
        assert suite_product.metadata["check_paths"] == [str(check_dir)], suite_product

        seg_a_finished = run.finished_at(SEG_A)
        assert seg_a_finished is not None, output
        write_hook(check_dir, HOOK_V2)
        output = run.submit(rerun=[CHECK])
        assert run.statuses() == dict.fromkeys(STEPS, DONE), output
        assert run.finished_at(SEG_A) == seg_a_finished, output
        assert not run.rotated(SEG_A), output
        checks = run.checks()
        (hook,) = checks["hooks"]
        assert hook["sha256"] == sha256(module), hook
        (found,) = [c for c in checks["checks"] if c["id"] == HOOK_ID]
        assert (found["level"], found["value"]) == ("pass", 1.0), found
        assert checks["verdict"] == "pass", checks
    finally:
        run.kill()


# ---------------------------------------------------------------------------------
# S1f: the mid-run-check template
# ---------------------------------------------------------------------------------


def _suite_fixture() -> t.Any:
    """Import ocean-metrics' suite fixture from the checkout ``SOURCE_ENV`` names."""
    source = os.environ.get(SOURCE_ENV, "")
    if not source:
        pytest.skip(f"{SOURCE_ENV} names no ocean-metrics checkout")
    tests = Path(source).expanduser() / "tests"
    if not (tests / "_suite_fixture.py").is_file():
        pytest.skip(f"{SOURCE_ENV}={source} has no tests/_suite_fixture.py")
    spec = importlib.util.spec_from_file_location(
        "_cstar_it_om_suite_fixture", tests / "_suite_fixture.py"
    )
    assert spec is not None and spec.loader is not None, tests
    module = importlib.util.module_from_spec(spec)
    # registered first: its dataclasses look their module up while it executes
    sys.modules[spec.name] = module
    spec.loader.exec_module(module)
    return module


def test_the_mid_run_check_template_runs_on_a_run(
    run_root: Path, cstar_shim: Path
) -> None:
    """``suite: mid-run-check`` writes its suite with ``ocean-metrics-suite new`` and
    runs the shipped template's pages on ocean-metrics' synthetic run, with its
    observation catalogs. The pages draw or are skipped, and the step completes.
    """
    user_catalogs = Path.home() / ".ocean-metrics" / "catalogs"
    if user_catalogs.exists():
        pytest.skip(f"{user_catalogs} could shadow the test's observation catalogs")
    fixture = _suite_fixture()
    fx = fixture.build_fixture(run_root / "fixture")
    restarts = Path(fx.sources["pacmed_pyesper"]["files"]).parent
    run = new_run(
        run_root,
        cstar_shim,
        "om-template",
        {
            "suite": "mid-run-check",
            "outputs": {SEG_A: {"location": str(restarts)}},
            "grid": {"location": str(fx.model_grid)},
            "catalogs": {"observations": {"location": str(fx.catalog_dir)}},
            "gate": True,
        },
        walltime=TEMPLATE_WALLTIME,
    )
    try:
        output = run.submit(timeout=TEMPLATE_RUN_TIMEOUT)
        assert run.statuses() == dict.fromkeys(STEPS, DONE), output

        ran = yaml.safe_load((run.step_root(CHECK) / "work" / "suite.yaml").read_text())
        assert ran["catalog_search_paths"][0] == str(fx.catalog_dir), ran
        (source,) = ran["refresh"]["sources"]
        assert source["files"] == [
            str(path) for path in sorted(restarts.glob("output_rst.*.nc"))
        ], source

        report = run.step_root(CHECK) / "output" / "mid-run-check"
        checks = json.loads((report / app.CHECKS_FILENAME).read_text())
        assert checks["complete"] is True, checks
        # the fixture's hbls is the same in every restart: a finding, not a stop
        assert checks["verdict"] == "report", checks["counts"]
        assert "report: health.repeat" in run.log_text(CHECK), output
        manifest = json.loads((report / "manifest.json").read_text())
        statuses = {page["title"]: page["status"] for page in manifest["pages"]}
        assert len(statuses) > 1, statuses
        assert set(statuses.values()) <= {"ok", "skipped"}, statuses
        assert "ok" in statuses.values(), statuses
        assert (report / "report.pdf").stat().st_size > 0
        assert not user_catalogs.exists()
    finally:
        run.kill()
