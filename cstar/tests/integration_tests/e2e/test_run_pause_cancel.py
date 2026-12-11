"""Tier 2: ``cstar run pause`` and ``cstar run cancel`` on real local steps.

A three-step ``hello_world`` chain (``A``, ``B`` after ``A``, ``C`` after ``B``) is
submitted with its steps held at a gate: they run a shim that waits for a file, so
``A`` stays ``Running`` and ``B`` and ``C`` ``Submitted`` while the submitting CLI
itself starts at once. No ROMS is compiled and each test takes seconds.

``pause`` must cancel the queued steps and leave ``A`` to finish; ``cancel`` must stop
``A`` too. Either way the cancelled steps' sentinels must read ``Cancelled``, not
``Failed``, and submitting the workplan again must run them to ``Done``.
"""

import contextlib
import subprocess
import time
from collections.abc import Callable, Iterator
from dataclasses import dataclass
from pathlib import Path

import psutil
import pytest
import yaml

from cstar.base.utils import slugify
from cstar.orchestration.manifest import STEP_PROGRESS_NAME, read_step_progress
from cstar.orchestration.orchestration import Status
from cstar.tests.integration_tests.cli_harness import (
    CANCELLED,
    DONE,
    flat_output,
    kill_run,
    make_cli_env,
    make_shim,
    read_status,
    run_cstar,
    run_log_tails,
    sentinel_path,
    wait_for_terminal,
)
from cstar.tests.integration_tests.e2e.test_workplan_shapes import write_workplan

SHAPE = {"A": [], "B": ["A"], "C": ["B"]}
"""Each step maps to the steps it depends on."""
GATE_TIMEOUT = 60.0
"""Seconds the submit is given to leave ``A`` running and ``B`` and ``C`` queued."""
RUN_TIMEOUT = 180.0


@dataclass(frozen=True)
class GatedRun:
    """A chain submitted with its steps held at a gate."""

    run_id: str
    root: Path
    workplan: Path
    gate: Path
    """The file the gated shim waits to see exist; create it to let steps start."""
    fast_shim: Path
    slow_env: dict[str, str]
    """The environment whose ``PATH`` holds the gated shim, so steps block at the gate."""
    fast_env: dict[str, str]
    """The environment of the commands under test, and of the steps a re-entry launches."""

    @property
    def state_home(self) -> Path:
        """The ``CSTAR_STATE_HOME`` of the run."""
        return self.root / "state"

    def sentinel(self, step: str) -> Path:
        """Path of the sentinel of ``step``."""
        return sentinel_path(self.state_home, self.run_id, step)

    def statuses(self) -> dict[str, int | None]:
        """The status each sentinel records."""
        return {s: read_status(self.sentinel(s)) for s in SHAPE}

    def pids(self) -> list[int]:
        """The pids the sentinels record."""
        found = []
        for step in SHAPE:
            with contextlib.suppress(OSError, KeyError, TypeError, ValueError):
                found.append(
                    int(yaml.safe_load(self.sentinel(step).read_text())["pid"])
                )
        return found

    def cstar(self, *args: str) -> subprocess.CompletedProcess[str]:
        """Run ``cstar`` with the fast shim; a wide terminal keeps lines unwrapped."""
        return run_cstar({**self.fast_env, "COLUMNS": "200"}, *args)

    def step_dir(self, step: str) -> Path:
        """The working directory of ``step``, as its sentinel records it."""
        return Path(yaml.safe_load(self.sentinel(step).read_text())["step_dir"])

    def diagnostics(self) -> str:
        """The statuses and step logs, for the message of a failed wait."""
        return f"{self.statuses()}\n{run_log_tails(self.root / 'data', self.run_id)}"


@pytest.fixture
def gated_run(
    request: pytest.FixtureRequest, tmp_path: Path, cstar_shim: Path
) -> Iterator[GatedRun]:
    """A chain submitted gated, with `A` running and the rest queued behind it.

    The gate is created and every process still alive killed on teardown.
    """
    gate = tmp_path / "release"
    gated = make_shim(tmp_path / "gated_bin", gate=gate)
    run = GatedRun(
        run_id=slugify(request.node.name),
        root=tmp_path,
        workplan=write_workplan(tmp_path, SHAPE),
        gate=gate,
        fast_shim=cstar_shim,
        slow_env=make_cli_env(tmp_path, gated),
        fast_env=make_cli_env(tmp_path, cstar_shim),
    )
    try:
        proc = run_cstar(
            run.slow_env,
            "workplan",
            "submit",
            "--run-id",
            run.run_id,
            str(run.workplan),
            shim=cstar_shim,
        )
        assert proc.returncode == 0, f"{proc.stdout}\n{proc.stderr}"
        _wait_until(
            lambda: (
                run.statuses()
                == {
                    "A": int(Status.Running),
                    "B": int(Status.Submitted),
                    "C": int(Status.Submitted),
                }
            ),
            "A was not Running with B and C Submitted",
            run,
        )
        yield run
    finally:
        gate.touch()
        kill_run(run.state_home, run.run_id, list(SHAPE))
        for pid in run.pids():
            with contextlib.suppress(psutil.Error):
                parent = psutil.Process(pid)
                for child in [*parent.children(recursive=True), parent]:
                    with contextlib.suppress(psutil.Error):
                        child.kill()


def _wait_until(condition: Callable[[], bool], what: str, run: GatedRun) -> None:
    """Poll ``condition`` until it holds, or fail with the run's state."""
    deadline = time.monotonic() + GATE_TIMEOUT
    while not condition():
        if time.monotonic() > deadline:
            pytest.fail(f"{what} within {GATE_TIMEOUT:g}s\n{run.diagnostics()}")
        time.sleep(0.2)


def _resubmit_and_finish(run: GatedRun) -> None:
    """Submit the workplan again without the gate and wait for every step to be Done."""
    proc = run.cstar("workplan", "submit", "--run-id", run.run_id, str(run.workplan))
    assert proc.returncode == 0, f"{proc.stdout}\n{proc.stderr}"
    wait_for_terminal(run.state_home, run.run_id, list(SHAPE), timeout=RUN_TIMEOUT)
    assert run.statuses() == dict.fromkeys(SHAPE, DONE), run.diagnostics()


def test_pause_cancels_the_queued_steps_and_lets_the_running_one_finish(
    gated_run: GatedRun,
) -> None:
    """``pause`` cancels ``B`` and ``C``, leaves ``A`` running, and a new submit
    runs the cancelled steps.
    """
    run = gated_run

    proc = run.cstar("run", "pause", run.run_id)

    assert proc.returncode == 0, f"{proc.stdout}\n{proc.stderr}"
    assert "Cancelled 'B'" in proc.stdout, proc.stdout
    assert "Cancelled 'C'" in proc.stdout, proc.stdout
    assert "'A'" not in proc.stdout.split("Still running")[0], proc.stdout
    assert "Still running, and left to finish: A." in flat_output(proc.stdout)
    assert run.statuses() == {
        "A": int(Status.Running),
        "B": CANCELLED,
        "C": CANCELLED,
    }

    run.gate.touch()
    wait_for_terminal(run.state_home, run.run_id, ["A"], timeout=RUN_TIMEOUT)
    # a status read must not turn a cancelled step into a failed one
    assert run.cstar("run", "status", run.run_id).returncode == 0
    assert run.statuses() == {"A": DONE, "B": CANCELLED, "C": CANCELLED}

    _resubmit_and_finish(run)


def test_a_paused_run_continues_while_its_running_step_finishes(
    gated_run: GatedRun,
) -> None:
    """Submitting a paused run again while ``A`` still runs is accepted with ``C``
    edited, queues ``B`` and ``C`` behind ``A``, and runs them once ``A`` is done.

    This is the upgrade path ``pause`` prints: the cancelled steps never ran, so
    they may be edited before the run is submitted again.
    """
    run = gated_run
    assert run.cstar("run", "pause", run.run_id).returncode == 0

    def _edit(step: str, target: str) -> None:
        blueprint = run.root / f"{slugify(step)}.yaml"
        content = yaml.safe_load(blueprint.read_text())
        content["target"] = target
        blueprint.write_text(yaml.safe_dump(content, sort_keys=False))

    def _submit() -> subprocess.CompletedProcess[str]:
        return run.cstar(
            "workplan", "submit", "--run-id", run.run_id, str(run.workplan)
        )

    # the edit guard is live here: the running step may not be edited
    _edit("A", "A edited")
    refused = _submit()
    assert refused.returncode != 0, refused.stdout
    assert "'A'" in flat_output(refused.stdout + refused.stderr)
    _edit("A", "A")

    _edit("C", "C edited")
    proc = _submit()

    assert proc.returncode == 0, f"{proc.stdout}\n{proc.stderr}"
    _wait_until(
        lambda: (
            run.statuses()
            == {
                "A": int(Status.Running),
                "B": int(Status.Submitted),
                "C": int(Status.Submitted),
            }
        ),
        "B and C were not queued behind the running A",
        run,
    )

    run.gate.touch()
    wait_for_terminal(run.state_home, run.run_id, list(SHAPE), timeout=RUN_TIMEOUT)
    assert run.statuses() == dict.fromkeys(SHAPE, DONE), run.diagnostics()


def test_cancel_stops_the_running_step_too(gated_run: GatedRun) -> None:
    """``cancel`` stops ``A`` as well, and a new submit runs every step again."""
    run = gated_run

    proc = run.cstar("run", "cancel", "--yes", run.run_id)

    assert proc.returncode == 0, f"{proc.stdout}\n{proc.stderr}"
    for step in SHAPE:
        assert f"Cancelled {step!r}" in proc.stdout, proc.stdout
    assert "Stopped while running: 'A'" in flat_output(proc.stdout)
    assert run.statuses() == dict.fromkeys(SHAPE, CANCELLED)

    assert run.cstar("run", "status", run.run_id).returncode == 0
    assert run.statuses() == dict.fromkeys(SHAPE, CANCELLED)

    run.gate.touch()
    _resubmit_and_finish(run)


def test_resume_after_cancelling_steps_that_never_started_runs_them(
    gated_run: GatedRun,
) -> None:
    """Steps cancelled while they wait at the gate never started their runners,
    so they left no progress marker; submitting again with ``--resume`` runs them to
    ``Done``, and each finished step's marker says ``started``.

    Only the ROMS applications are resumable, so these ``hello_world`` steps
    cannot reach the ``staged`` phase or be resumed; the unit tests of
    ``apply_resume_overrides`` cover the staged branch.
    """
    run = gated_run
    dirs = {step: run.step_dir(step) for step in SHAPE}

    proc = run.cstar("run", "cancel", "--yes", run.run_id)

    assert proc.returncode == 0, f"{proc.stdout}\n{proc.stderr}"
    assert run.statuses() == dict.fromkeys(SHAPE, CANCELLED)
    assert not [s for s, d in dirs.items() if (d / STEP_PROGRESS_NAME).exists()]

    run.gate.touch()
    proc = run.cstar(
        "workplan", "submit", "--run-id", run.run_id, "--resume", str(run.workplan)
    )
    assert proc.returncode == 0, f"{proc.stdout}\n{proc.stderr}"
    wait_for_terminal(run.state_home, run.run_id, list(SHAPE), timeout=RUN_TIMEOUT)
    assert run.statuses() == dict.fromkeys(SHAPE, DONE), run.diagnostics()

    for step, directory in dirs.items():
        start = read_step_progress(directory)
        assert start is not None, step
        assert start.phase == "started", step
        assert start.step == step
        assert start.run_id == run.run_id
