import logging
import os
import signal
import subprocess
import sys
import time
from collections.abc import Callable, Generator
from datetime import UTC, datetime
from pathlib import Path
from unittest import mock

import pytest
from typer.testing import CliRunner

import cstar
from cstar.applications.core import RunnerRequest, RunnerResult
from cstar.applications.hello_world import HelloWorldBlueprint, HelloWorldRunner
from cstar.cli.blueprint.run import app
from cstar.entrypoint.config import ServiceConfiguration
from cstar.execution.handler import ExecutionStatus
from cstar.orchestration.manifest import (
    STEP_PROGRESS_NAME,
    ExecutionFacts,
    StepProgress,
    read_step_progress,
    read_step_record,
    write_step_progress,
)


@pytest.fixture
def blueprint_path(tmp_path: Path) -> Path:
    """Write a hello-world blueprint whose working directory is `tmp_path`."""
    path = tmp_path / "helloworld.yaml"
    path.write_text(
        "name: hello\n"
        "description: says hello\n"
        "application: hello_world\n"
        "state: draft\n"
        "target: world\n"
        "schema_version: '1.0.0'\n"
        f"working_dir: {tmp_path}\n"
    )
    return path


def _config() -> ServiceConfiguration:
    return ServiceConfiguration(
        as_service=False,
        loop_delay=0,
        health_check_frequency=None,
        log_level=logging.DEBUG,
        health_check_log_threshold=10,
        name="outcome_runner",
    )


class _ScriptedRunner(HelloWorldRunner):
    """A hello-world runner whose `run` and `_on_iteration_complete` are scripted."""

    run_script: "mock.Mock | None" = None
    complete_error: Exception | None = None

    async def run(self) -> RunnerResult[HelloWorldBlueprint]:
        if self.run_script is not None:
            self.run_script(self)
            return self.result
        return await super().run()

    def _on_iteration_complete(self) -> None:
        if self.complete_error is not None:
            raise self.complete_error


_Factory = Callable[[], _ScriptedRunner]


@pytest.fixture
def make_runner(blueprint_path: Path) -> Generator[_Factory, None, None]:
    """Yield a factory of runners, restoring signal handlers afterward."""
    made: list[_ScriptedRunner] = []

    def factory() -> _ScriptedRunner:
        runner = _ScriptedRunner(
            RunnerRequest(str(blueprint_path), HelloWorldBlueprint), _config()
        )
        made.append(runner)
        return runner

    yield factory
    for runner in made:
        runner._restore_signal_handlers()


def _record(tmp_path: Path) -> "tuple[str, list[str]]":
    record = read_step_record(tmp_path)
    assert record is not None
    return record.outcome, record.errors


async def test_signal_records_cancelled_and_keeps_it(
    make_runner: _Factory, tmp_path: Path
) -> None:
    """A SIGTERM during `run` records `cancelled`; the failure the interrupted
    application reports afterward does not replace it.
    """
    runner = make_runner()

    def interrupted(r: _ScriptedRunner) -> None:
        r.add_state(ExecutionStatus.RUNNING)
        r._handle_signal(signal.SIGTERM, None)
        # the interrupted model exits non-zero
        r.add_state(ExecutionStatus.FAILED, ["mpirun exited 143"])

    runner.run_script = mock.Mock(side_effect=interrupted)
    await runner.execute()

    assert runner.outcome == ExecutionStatus.CANCELLED
    assert _record(tmp_path)[0] == str(ExecutionStatus.CANCELLED)


def test_second_shutdown_writes_nothing(make_runner: _Factory, tmp_path: Path) -> None:
    """After the outcome is decided, a later shutdown neither rewrites the record
    nor logs the disposition again.
    """
    runner = make_runner()
    runner.add_state(ExecutionStatus.CANCELLED)
    runner._on_shutdown()
    runner.add_state(ExecutionStatus.FAILED, ["late"])

    with (
        mock.patch.object(runner, "_write_step_record") as write,
        mock.patch.object(runner, "_log_disposition") as disposition,
    ):
        runner._on_shutdown()

    write.assert_not_called()
    disposition.assert_not_called()
    assert runner.outcome == ExecutionStatus.CANCELLED
    assert _record(tmp_path)[0] == str(ExecutionStatus.CANCELLED)


def test_signal_during_the_first_shutdown_writes_nothing(
    make_runner: _Factory, tmp_path: Path
) -> None:
    """A signal whose handler runs after the first shutdown has decided, but
    before it has written, neither writes a record of its own nor changes the
    outcome the first shutdown decided.
    """
    runner = make_runner()
    runner.add_state(ExecutionStatus.COMPLETED)
    decide = runner._decide_outcome
    write = mock.Mock(wraps=runner._write_step_record)

    def interrupted() -> ExecutionStatus:
        decided = decide()
        runner._handle_signal(signal.SIGTERM, None)
        return decided

    with (
        mock.patch.object(runner, "_decide_outcome", side_effect=interrupted),
        mock.patch.object(runner, "_write_step_record", write),
    ):
        runner._on_shutdown()

    write.assert_called_once_with(ExecutionStatus.COMPLETED)
    assert runner.outcome == ExecutionStatus.COMPLETED
    assert _record(tmp_path)[0] == str(ExecutionStatus.COMPLETED)


def test_outcome_does_not_decide(make_runner: _Factory) -> None:
    """Reading `outcome` before shutdown follows the states and decides nothing."""
    runner = make_runner()
    runner.add_state(ExecutionStatus.RUNNING)
    assert runner.outcome == ExecutionStatus.RUNNING

    runner.add_state(ExecutionStatus.COMPLETED)
    assert runner.outcome == ExecutionStatus.COMPLETED
    assert runner._outcome is None


async def test_post_run_failure_records_failed(
    make_runner: _Factory, tmp_path: Path
) -> None:
    """An exception from `_on_iteration_complete` is a failure, not a completion."""
    runner = make_runner()
    runner.complete_error = RuntimeError("post-run blew up")

    await runner.execute()

    outcome, errors = _record(tmp_path)
    assert outcome == str(ExecutionStatus.FAILED)
    assert "post-run blew up" in errors
    assert runner.outcome == ExecutionStatus.FAILED


async def test_on_start_failure_records_failed(
    make_runner: _Factory, tmp_path: Path
) -> None:
    """An exception from `_on_start` is recorded as a failure, and still raised."""
    runner = make_runner()

    with (
        mock.patch.object(
            HelloWorldRunner, "_on_start", side_effect=RuntimeError("setup failed")
        ),
        pytest.raises(RuntimeError, match="setup failed"),
    ):
        await runner.execute()

    outcome, errors = _record(tmp_path)
    assert outcome == str(ExecutionStatus.FAILED)
    assert "setup failed" in errors


def test_completed_after_error_is_failed(make_runner: _Factory, tmp_path: Path) -> None:
    """A completion that follows an error is recorded as a failure."""
    runner = make_runner()
    runner.add_state(ExecutionStatus.RUNNING, ["something went wrong"])
    runner.add_state(ExecutionStatus.COMPLETED)

    runner._on_shutdown()

    assert runner.outcome == ExecutionStatus.FAILED
    assert _record(tmp_path)[0] == str(ExecutionStatus.FAILED)


def _invoke(blueprint_path: Path, runner_cls: type[HelloWorldRunner]) -> int:
    with mock.patch(
        "cstar.applications.hello_world.HelloWorldApplication.runner", runner_cls
    ):
        result = CliRunner().invoke(app, [str(blueprint_path)], color=False)
    return result.exit_code


def test_cli_exit_code_is_zero_for_a_clean_completion(
    blueprint_path: Path, tmp_path: Path
) -> None:
    """A clean completion exits 0 and records `completed`."""
    assert _invoke(blueprint_path, HelloWorldRunner) == 0
    assert _record(tmp_path)[0] == str(ExecutionStatus.COMPLETED)


def test_cli_exit_code_is_one_for_a_post_run_failure(
    blueprint_path: Path, tmp_path: Path
) -> None:
    """A failure in `_on_iteration_complete` exits 1 and records `failed`."""

    class PostRunFails(HelloWorldRunner):
        def _on_iteration_complete(self) -> None:
            raise RuntimeError("post-run blew up")

    assert _invoke(blueprint_path, PostRunFails) == 1
    assert _record(tmp_path)[0] == str(ExecutionStatus.FAILED)


def test_cli_exit_code_is_one_for_a_completion_after_an_error(
    blueprint_path: Path, tmp_path: Path
) -> None:
    """A completion after an earlier error exits 1, and one error is enough to
    do so however many errors there are (the code is not a count).
    """

    class ErrorThenComplete(HelloWorldRunner):
        async def run(self) -> RunnerResult[HelloWorldBlueprint]:
            for i in range(256):
                self.add_state(ExecutionStatus.RUNNING, [f"error {i}"])
            self.add_state(ExecutionStatus.COMPLETED)
            return self.result

    assert _invoke(blueprint_path, ErrorThenComplete) == 1
    assert _record(tmp_path)[0] == str(ExecutionStatus.FAILED)


@pytest.mark.parametrize(
    "status",
    [ExecutionStatus.FAILED, ExecutionStatus.CANCELLED, ExecutionStatus.TIMEOUT],
)
def test_cli_exit_code_is_one_for_a_status_without_an_error(
    blueprint_path: Path, tmp_path: Path, status: ExecutionStatus
) -> None:
    """A step that ends in a terminal status other than completed exits 1 even
    when no error was recorded with it, as when the model reports a crash only
    through its status.
    """

    class EndsWithoutError(HelloWorldRunner):
        async def run(self) -> RunnerResult[HelloWorldBlueprint]:
            self.add_state(status)
            return self.result

    assert _invoke(blueprint_path, EndsWithoutError) == 1
    assert _record(tmp_path) == (str(status), [])


async def test_signal_path_skips_the_artifact_search(
    make_runner: _Factory, tmp_path: Path
) -> None:
    """The record written for a signal does not search the step root; a normal
    shutdown does.
    """
    target = "cstar.entrypoint.runner.expand_artifacts"

    signaled = make_runner()
    signaled.add_state(ExecutionStatus.RUNNING)
    with mock.patch(target, side_effect=AssertionError("searched")) as expand:
        signaled._handle_signal(signal.SIGTERM, None)
    expand.assert_not_called()
    assert _record(tmp_path)[0] == str(ExecutionStatus.CANCELLED)

    normal = make_runner()
    normal.add_state(ExecutionStatus.COMPLETED)
    with mock.patch(target, return_value=[]) as expand:
        normal._on_shutdown()
    expand.assert_called_once()


def test_start_facts_are_read_once(make_runner: _Factory, tmp_path: Path) -> None:
    """The signal path writes the facts read at startup."""
    runner = make_runner()
    runner._on_start()
    assert runner._start_facts is not None

    with (
        mock.patch("cstar.entrypoint.runner.package_versions") as versions,
        mock.patch("cstar.entrypoint.runner.system_name") as system,
    ):
        runner._handle_signal(signal.SIGTERM, None)

    versions.assert_not_called()
    system.assert_not_called()
    assert _record(tmp_path)[0] == str(ExecutionStatus.CANCELLED)


def test_unreadable_start_facts_fall_back_to_write_time(
    make_runner: _Factory, tmp_path: Path
) -> None:
    """Facts that cannot be read at startup are read when the record is written."""
    runner = make_runner()
    with mock.patch(
        "cstar.entrypoint.runner.system_name", side_effect=RuntimeError("no system")
    ):
        runner._on_start()
    assert runner._start_facts is None

    runner.add_state(ExecutionStatus.COMPLETED)
    runner._on_shutdown()

    assert _record(tmp_path)[0] == str(ExecutionStatus.COMPLETED)


def test_start_writes_the_marker_with_the_start_facts(
    make_runner: _Factory, tmp_path: Path
) -> None:
    """The marker is written once the runner starts, as `started`, with the
    execution facts the record will repeat.
    """
    runner = make_runner()
    runner._on_start()

    start = read_step_progress(tmp_path)
    assert start is not None
    assert start.phase == "started"
    assert start.staged_at is None
    assert start.step == "hello"
    assert runner._start_facts is not None
    assert start.execution == runner._start_facts.execution


def test_the_marker_is_written_with_facts_read_late(
    make_runner: _Factory, tmp_path: Path
) -> None:
    """Facts that cannot be read at startup are read for the marker."""
    runner = make_runner()
    with mock.patch(
        "cstar.entrypoint.runner.system_name", side_effect=RuntimeError("no system")
    ):
        runner._on_start()

    assert runner._start_facts is None
    start = read_step_progress(tmp_path)
    assert start is not None
    assert start.phase == "started"


def test_unwritable_marker_never_changes_the_outcome(
    make_runner: _Factory, tmp_path: Path, caplog: pytest.LogCaptureFixture
) -> None:
    """A marker that cannot be written is a warning: the run still records its
    outcome.
    """
    runner = make_runner()
    with (
        mock.patch(
            "cstar.entrypoint.runner.write_step_progress",
            side_effect=OSError("disk full"),
        ),
        caplog.at_level(logging.WARNING),
    ):
        runner._on_start()
        runner._mark_staged()
    runner.add_state(ExecutionStatus.COMPLETED)
    runner._on_shutdown()

    assert "Unable to write the step progress marker" in caplog.text
    assert read_step_progress(tmp_path) is None
    assert runner.outcome == ExecutionStatus.COMPLETED
    assert _record(tmp_path)[0] == str(ExecutionStatus.COMPLETED)


@pytest.mark.parametrize(
    ("resume", "on_disk", "expected"),
    [
        (True, "staged", "staged"),
        (True, "started", "started"),
        (True, "none", "started"),
        (True, "unreadable", "started"),
        (False, "staged", "started"),
    ],
)
def test_a_resumed_attempt_keeps_a_staged_directory_staged(
    make_runner: _Factory,
    tmp_path: Path,
    resume: bool,
    on_disk: str,
    expected: str,
) -> None:
    """A resumed attempt that finds its directory staged writes its own marker as
    `staged`, carrying `staged_at` forward, so dying before `attach` leaves the
    directory resumable. Otherwise the marker says `started`.
    """
    earlier = datetime(2026, 10, 15, 12, 0, tzinfo=UTC)
    if on_disk in ("staged", "started"):
        write_step_progress(
            tmp_path,
            StepProgress(
                run_id="",
                step="hello",
                execution=ExecutionFacts(scheduler="pbs", job_id="100"),
                started_at=earlier,
                phase="staged" if on_disk == "staged" else "started",
                staged_at=earlier if on_disk == "staged" else None,
            ),
        )
    elif on_disk == "unreadable":
        (tmp_path / STEP_PROGRESS_NAME).write_text("{not: [valid")
    runner = make_runner()
    runner.request.resume = resume

    runner._on_start()

    start = read_step_progress(tmp_path)
    assert start is not None
    assert start.phase == expected
    assert start.execution.job_id == ""
    assert start.started_at > earlier
    assert start.staged_at == (earlier if expected == "staged" else None)


def test_mark_staged_rewrites_the_marker(make_runner: _Factory, tmp_path: Path) -> None:
    """Staging keeps the start time and adds the time it was staged."""
    runner = make_runner()
    runner._on_start()
    started = read_step_progress(tmp_path)

    runner._mark_staged()

    staged = read_step_progress(tmp_path)
    assert started is not None
    assert staged is not None
    assert staged.phase == "staged"
    assert staged.started_at == started.started_at
    assert staged.staged_at is not None


def test_unwritable_record_never_raises(make_runner: _Factory) -> None:
    """A record that cannot be written is a warning, not an error."""
    runner = make_runner()
    runner.add_state(ExecutionStatus.COMPLETED)

    with mock.patch(
        "cstar.entrypoint.runner.write_step_record", side_effect=OSError("disk full")
    ):
        runner._on_shutdown()

    assert runner.outcome == ExecutionStatus.COMPLETED


def test_real_sigterm_records_cancelled(blueprint_path: Path, tmp_path: Path) -> None:
    """A SIGTERM sent to a running runner process leaves a `cancelled` record and
    a non-zero exit code, though the interrupted application then reports failure.
    """
    marker = tmp_path / "running.marker"
    proc = subprocess.Popen(
        [
            sys.executable,
            "-m",
            "cstar.tests.unit_tests.entrypoint.signal_runner",
            str(blueprint_path),
            str(marker),
        ],
        cwd=tmp_path,
        env={**os.environ, "PYTHONPATH": str(Path(cstar.__file__).parent.parent)},
        stdout=subprocess.DEVNULL,
        stderr=subprocess.PIPE,
        text=True,
    )
    try:
        deadline = time.monotonic() + 20
        while not marker.exists():
            assert proc.poll() is None, proc.stderr.read() if proc.stderr else ""
            assert time.monotonic() < deadline, "the runner never started"
            time.sleep(0.05)

        proc.send_signal(signal.SIGTERM)
        assert proc.wait(timeout=20) != 0
    finally:
        if proc.poll() is None:
            proc.kill()
            proc.wait()
        if proc.stderr:
            proc.stderr.close()

    assert _record(tmp_path)[0] == str(ExecutionStatus.CANCELLED)


def test_a_stop_before_the_marker_leaves_a_staged_marker_staged(
    make_runner: _Factory, tmp_path: Path
) -> None:
    """A stop requested before `_on_start` writes its marker keeps the `staged`
    marker and its `staged_at`: a `started` over it would send the next `--resume`
    to start over, though the stopped attempt set nothing up.
    """
    write_step_progress(
        tmp_path,
        StepProgress(
            run_id="",
            step="hello",
            execution=ExecutionFacts(scheduler="slurm", job_id="100"),
            started_at=datetime(2026, 10, 15, 12, 0, tzinfo=UTC),
            phase="staged",
            staged_at=datetime(2026, 10, 15, 12, 5, tzinfo=UTC),
        ),
    )
    runner = make_runner()
    runner._stop_event.set()

    runner._on_start()

    progress = read_step_progress(tmp_path)
    assert progress is not None
    assert progress.phase == "staged"
    assert progress.staged_at == datetime(2026, 10, 15, 12, 5, tzinfo=UTC)


def test_a_stop_before_any_marker_marks_the_step_started(
    make_runner: _Factory, tmp_path: Path
) -> None:
    """A first attempt stopped before it marks its start still writes `started`,
    so the next `--resume` starts the step over instead of attaching to a working
    directory that was never set up.
    """
    runner = make_runner()
    runner._stop_event.set()

    runner._on_start()

    progress = read_step_progress(tmp_path)
    assert progress is not None
    assert progress.phase == "started"
