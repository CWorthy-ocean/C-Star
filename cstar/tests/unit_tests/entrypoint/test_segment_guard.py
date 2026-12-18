import typing as t
from datetime import UTC, datetime
from pathlib import Path
from unittest import mock

import pytest

from cstar.entrypoint import segment_guard
from cstar.entrypoint.segment_guard import (
    SegmentGuardError,
    SegmentGuardStop,
    check_predecessor,
)
from cstar.orchestration.launch.slurm import SlurmLauncher
from cstar.orchestration.manifest import (
    BlueprintIdentity,
    ExecutionFacts,
    StepRecord,
    write_step_record,
)
from cstar.orchestration.orchestration import Status

ARRAY_TASK = {
    "SLURM_JOB_ID": "130",
    "SLURM_ARRAY_JOB_ID": "123",
    "SLURM_ARRAY_TASK_ID": "5",
    "SLURM_ARRAY_TASK_MAX": "9",
}
STEP_DIR = Path("/runs/r1/seg-4")


class Doubles(t.NamedTuple):
    query: mock.AsyncMock
    run_cmd: mock.Mock


@pytest.fixture
def doubles(monkeypatch: pytest.MonkeyPatch) -> t.Iterator[Doubles]:
    """Stand in for the status query and the command runner; no real waiting."""
    monkeypatch.setattr(segment_guard, "ENDING_POLL_INTERVAL", 0.001)
    monkeypatch.setattr(segment_guard, "ENDING_POLL_LIMIT", 0.0)
    with (
        mock.patch.object(SlurmLauncher, "query_status", mock.AsyncMock()) as query,
        mock.patch("cstar.entrypoint.segment_guard._run_cmd") as run_cmd,
    ):
        yield Doubles(query, run_cmd)


def test_done_predecessor_lets_the_task_run(doubles: Doubles) -> None:
    doubles.query.return_value = Status.Done

    check_predecessor("123_4", STEP_DIR, ARRAY_TASK)

    doubles.run_cmd.assert_not_called()
    handle = doubles.query.call_args.args[0]
    assert (handle.pid, handle.name, handle.step_dir) == (
        "123_4",
        "seg-4",
        str(STEP_DIR),
    )
    assert handle.launcher_name == SlurmLauncher.name


@pytest.mark.parametrize(
    "status",
    [
        Status.Failed,
        Status.Cancelled,
        Status.Unsubmitted,
        Status.Submitted,
        Status.Running,
    ],
)
def test_any_other_status_cancels_this_and_later_tasks(
    doubles: Doubles, status: Status, capsys: pytest.CaptureFixture[str]
) -> None:
    doubles.query.return_value = status

    with pytest.raises(SegmentGuardStop):
        check_predecessor("123_4", STEP_DIR, ARRAY_TASK)

    doubles.run_cmd.assert_called_once()
    cmd = doubles.run_cmd.call_args.args[0]
    assert cmd == "scancel '123_[5-9]'"
    assert "123_4" not in cmd
    out = capsys.readouterr().out
    assert "seg-4" in out
    assert "123_4" in out
    assert status.name in out


def test_an_ending_predecessor_is_waited_for(
    doubles: Doubles, monkeypatch: pytest.MonkeyPatch
) -> None:
    monkeypatch.setattr(segment_guard, "ENDING_POLL_LIMIT", 0.01)
    doubles.query.side_effect = [Status.Ending, Status.Ending, Status.Done]

    check_predecessor("123_4", STEP_DIR, ARRAY_TASK)

    assert doubles.query.await_count == 3
    doubles.run_cmd.assert_not_called()


def test_a_predecessor_ending_past_the_limit_stops_the_task(
    doubles: Doubles, monkeypatch: pytest.MonkeyPatch
) -> None:
    monkeypatch.setattr(segment_guard, "ENDING_POLL_LIMIT", 0.003)
    doubles.query.return_value = Status.Ending

    with pytest.raises(SegmentGuardStop):
        check_predecessor("123_4", STEP_DIR, ARRAY_TASK)

    assert doubles.query.await_count > 1
    assert doubles.run_cmd.call_args.args[0] == "scancel '123_[5-9]'"


def test_without_a_last_index_only_this_task_is_cancelled(doubles: Doubles) -> None:
    doubles.query.return_value = Status.Failed
    environ = {k: v for k, v in ARRAY_TASK.items() if k != "SLURM_ARRAY_TASK_MAX"}

    with pytest.raises(SegmentGuardStop):
        check_predecessor("123_4", STEP_DIR, environ)

    assert doubles.run_cmd.call_args.args[0] == "scancel 123_5"


def test_a_failed_scancel_still_stops_the_task(
    doubles: Doubles, caplog: pytest.LogCaptureFixture
) -> None:
    doubles.query.return_value = Status.Failed
    doubles.run_cmd.side_effect = RuntimeError("scancel: permission denied")

    with pytest.raises(SegmentGuardStop):
        check_predecessor("123_4", STEP_DIR, ARRAY_TASK)
    assert "Unable to cancel" in caplog.text


def test_outside_an_array_task_is_an_error(doubles: Doubles) -> None:
    with pytest.raises(SegmentGuardError, match="job array"):
        check_predecessor("123_4", STEP_DIR, {"SLURM_JOB_ID": "130"})

    doubles.query.assert_not_called()
    doubles.run_cmd.assert_not_called()


@pytest.mark.parametrize(
    "job_id", ["123_4", "99_7", "456"], ids=["same-array", "other-array", "plain"]
)
def test_a_predecessor_id_that_cannot_be_cancelled_by_this_task_is_accepted(
    doubles: Doubles, job_id: str
) -> None:
    doubles.query.return_value = Status.Done

    check_predecessor(job_id, STEP_DIR, ARRAY_TASK)

    doubles.query.assert_awaited_once()


@pytest.mark.parametrize(
    "job_id",
    ["123_5;echo X", "", "abc", "123_", "123_4 456", "123_5", "123_7"],
    ids=["injection", "empty", "word", "no-index", "two", "this-task", "later-task"],
)
def test_a_bad_predecessor_id_is_refused_before_anything_runs(
    doubles: Doubles, job_id: str
) -> None:
    with pytest.raises(SegmentGuardError):
        check_predecessor(job_id, STEP_DIR, ARRAY_TASK)

    doubles.query.assert_not_called()
    doubles.run_cmd.assert_not_called()


def _record(job_id: str) -> StepRecord:
    """Build the record of a step that completed as SLURM job `job_id`."""
    return StepRecord(
        step="seg-4",
        application="hello_world",
        blueprint=BlueprintIdentity(
            kind="Blueprint", application="hello_world", name="bp"
        ),
        outcome="completed",
        finished_at=datetime(2026, 12, 17, 12, 0, tzinfo=UTC),
        execution=ExecutionFacts(scheduler="slurm", job_id=job_id),
    )


@pytest.fixture
def real_status() -> t.Iterator[mock.Mock]:
    """Use the real status rules with `squeue` (the autouse stand-in) and `sacct`
    listing nothing; only the command runner is replaced.
    """
    with (
        mock.patch(
            "cstar.orchestration.launch.slurm.get_slurm_batches",
            mock.AsyncMock(return_value={}),
        ),
        mock.patch("cstar.entrypoint.segment_guard._run_cmd") as run_cmd,
    ):
        yield run_cmd


def test_a_step_record_of_the_predecessor_lets_the_task_run(
    tmp_path: Path, real_status: mock.Mock
) -> None:
    """Verify that, with SLURM listing nothing, the predecessor's own record of
    its completion is enough.
    """
    write_step_record(tmp_path, _record("123_4"))

    check_predecessor("123_4", tmp_path, ARRAY_TASK)

    real_status.assert_not_called()


def test_a_step_record_of_another_submission_stops_the_task(
    tmp_path: Path, real_status: mock.Mock
) -> None:
    """Verify a record of another job does not vouch for the predecessor."""
    write_step_record(tmp_path, _record("123_3"))

    with pytest.raises(SegmentGuardStop):
        check_predecessor("123_4", tmp_path, ARRAY_TASK)

    assert real_status.call_args.args[0] == "scancel '123_[5-9]'"
