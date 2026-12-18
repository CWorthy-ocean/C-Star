import typing as t
from datetime import UTC, datetime, timedelta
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
    scontrol: list[str | None]
    squeue: list[str]
    nice: mock.Mock

    def commands(self) -> list[str]:
        return [c.args[0] for c in self.run_cmd.call_args_list]


def job_line(
    state: str,
    restarts: int = 0,
    requeue: int = 1,
    eligible: str = "Unknown",
) -> str:
    """Build a one-line `scontrol show job -o` output with the fields the guard reads."""
    return (
        f"JobId=124 ArrayJobId=123 ArrayTaskId=4 JobName=seg Priority=150 Nice=0 "
        f"JobState={state} Reason=None Requeue={requeue} Restarts={restarts} "
        f"SubmitTime=2026-12-17T21:38:49 EligibleTime={eligible} "
        "SubmitLine=sbatch --wrap echo JobState=FAKE Restarts=9"
    )


def future() -> str:
    return (datetime.now() + timedelta(hours=1)).strftime("%Y-%m-%dT%H:%M:%S")


def past() -> str:
    return (datetime.now() - timedelta(hours=1)).strftime("%Y-%m-%dT%H:%M:%S")


@pytest.fixture
def doubles(monkeypatch: pytest.MonkeyPatch) -> t.Iterator[Doubles]:
    """Stand in for the status query and the command runner; no real waiting.

    `scontrol` holds the successive `scontrol show job` outputs (None: unknown id;
    the last repeats) and `squeue` the nice of the successor.
    """
    monkeypatch.setattr(segment_guard, "POLL_INTERVAL", 0.001)
    monkeypatch.setattr(segment_guard, "WAIT_LIMIT", 0.0)
    scontrol: list[str | None] = [None]
    squeue = ["0"]
    calls = {"scontrol": 0}

    def run(cmd: str, **_: t.Any) -> str:
        if cmd.startswith("scontrol show job"):
            i = min(calls["scontrol"], len(scontrol) - 1)
            calls["scontrol"] += 1
            out = scontrol[i]
            if out is None:
                raise RuntimeError("slurm_load_jobs error: Invalid job id specified")
            return out
        return ""

    def nice(job_ids: t.Iterable[str]) -> dict[str, int]:
        return {str(j): int(squeue[0]) for j in job_ids}

    with (
        mock.patch.object(SlurmLauncher, "query_status", mock.AsyncMock()) as query,
        mock.patch(
            "cstar.entrypoint.segment_guard._run_cmd", side_effect=run
        ) as run_cmd,
        mock.patch(
            "cstar.entrypoint.segment_guard.get_squeue_nice_sync", side_effect=nice
        ) as nice_read,
    ):
        yield Doubles(query, run_cmd, scontrol, squeue, nice_read)


def test_done_predecessor_lets_the_task_run(doubles: Doubles) -> None:
    doubles.query.return_value = Status.Done

    check_predecessor("123_4", STEP_DIR, ARRAY_TASK)

    assert not any(c.startswith("scancel") for c in doubles.commands())
    handle = doubles.query.call_args.args[0]
    assert (handle.pid, handle.name, handle.step_dir) == (
        "123_4",
        "seg-4",
        str(STEP_DIR),
    )
    assert handle.launcher_name == SlurmLauncher.name


def test_done_with_a_niced_successor_restores_the_priority(doubles: Doubles) -> None:
    doubles.query.return_value = Status.Done
    doubles.squeue[0] = "1000000"

    check_predecessor("123_4", STEP_DIR, ARRAY_TASK)

    doubles.nice.assert_called_once_with(["123_6"])
    assert doubles.commands() == ["scontrol update JobId='123_[6-9]' Nice=0"]


def test_done_with_an_unniced_successor_changes_nothing(doubles: Doubles) -> None:
    doubles.query.return_value = Status.Done

    check_predecessor("123_4", STEP_DIR, ARRAY_TASK)

    doubles.nice.assert_called_once_with(["123_6"])
    assert doubles.commands() == []


def test_a_failing_priority_restore_is_ignored(doubles: Doubles) -> None:
    doubles.query.return_value = Status.Done
    doubles.nice.side_effect = RuntimeError("squeue: down")

    check_predecessor("123_4", STEP_DIR, ARRAY_TASK)


def test_the_last_task_never_reads_a_successor(doubles: Doubles) -> None:
    doubles.query.return_value = Status.Done
    environ = {**ARRAY_TASK, "SLURM_ARRAY_TASK_ID": "9"}

    check_predecessor("123_8", STEP_DIR, environ)

    doubles.run_cmd.assert_not_called()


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

    cmd = doubles.commands()[-1]
    assert cmd == "scancel '123_[5-9]'"
    assert "123_4" not in cmd
    out = capsys.readouterr().out
    assert "seg-4" in out
    assert "123_4" in out
    assert status.name in out


def _stops_cancelling(doubles: Doubles) -> None:
    assert doubles.commands()[-1] == "scancel '123_[5-9]'"


def _requeued(doubles: Doubles) -> None:
    assert doubles.commands()[-2:] == [
        "scontrol update JobId='123_[6-9]' Nice=1000000",
        "scontrol requeue 123_5",
    ]
    assert not any(c.startswith("scancel") for c in doubles.commands())


@pytest.fixture
def patient(doubles: Doubles, monkeypatch: pytest.MonkeyPatch) -> Doubles:
    monkeypatch.setattr(segment_guard, "WAIT_LIMIT", 1.0)
    return doubles


def test_a_completing_predecessor_pending_again_is_requeued_behind(
    patient: Doubles,
) -> None:
    patient.query.return_value = Status.Ending
    patient.scontrol[:] = [
        job_line("COMPLETING"),
        job_line("PENDING", restarts=1, eligible=past()),
    ]

    with pytest.raises(SegmentGuardStop, match="requeued behind"):
        check_predecessor("123_4", STEP_DIR, ARRAY_TASK)

    _requeued(patient)
    assert patient.query.await_count == 2


def test_a_node_failed_predecessor_is_waited_for_and_requeued_behind(
    patient: Doubles,
) -> None:
    patient.query.return_value = Status.Failed
    patient.scontrol[:] = [
        job_line("NODE_FAIL", requeue=1),
        job_line("PENDING", restarts=1),
    ]

    with pytest.raises(SegmentGuardStop, match="requeued behind"):
        check_predecessor("123_4", STEP_DIR, ARRAY_TASK)

    _requeued(patient)


def test_a_predecessor_not_yet_eligible_is_waited_for(patient: Doubles) -> None:
    patient.query.return_value = Status.Submitted
    patient.scontrol[:] = [
        job_line("PENDING", restarts=1, eligible=future()),
        job_line("PENDING", restarts=1, eligible="Unknown"),
    ]

    with pytest.raises(SegmentGuardStop, match="requeued behind"):
        check_predecessor("123_4", STEP_DIR, ARRAY_TASK)

    _requeued(patient)
    assert patient.query.await_count == 2


def test_a_pending_predecessor_that_never_restarted_stops_the_chain(
    doubles: Doubles,
) -> None:
    doubles.query.return_value = Status.Submitted
    doubles.scontrol[:] = [job_line("PENDING", restarts=0)]

    with pytest.raises(SegmentGuardStop):
        check_predecessor("123_4", STEP_DIR, ARRAY_TASK)

    _stops_cancelling(doubles)


def test_a_pending_predecessor_after_a_requeue_state_is_requeued_behind(
    patient: Doubles,
) -> None:
    patient.query.return_value = Status.Submitted
    patient.scontrol[:] = [
        job_line("REQUEUE_HOLD", restarts=0),
        job_line("PENDING", restarts=0),
    ]

    with pytest.raises(SegmentGuardStop, match="requeued behind"):
        check_predecessor("123_4", STEP_DIR, ARRAY_TASK)

    _requeued(patient)


@pytest.mark.parametrize("state", ["FAILED", "TIMEOUT", "RUNNING", "CANCELLED"])
def test_a_predecessor_in_another_state_stops_at_once(
    patient: Doubles, state: str
) -> None:
    patient.query.return_value = Status.Failed
    patient.scontrol[:] = [job_line(state)]

    with pytest.raises(SegmentGuardStop):
        check_predecessor("123_4", STEP_DIR, ARRAY_TASK)

    assert patient.query.await_count == 1
    _stops_cancelling(patient)


def test_a_node_failure_that_cannot_requeue_stops(patient: Doubles) -> None:
    patient.query.return_value = Status.Failed
    patient.scontrol[:] = [job_line("NODE_FAIL", requeue=0)]

    with pytest.raises(SegmentGuardStop):
        check_predecessor("123_4", STEP_DIR, ARRAY_TASK)

    assert patient.query.await_count == 1
    _stops_cancelling(patient)


def test_an_unknown_job_with_a_status_not_done_stops(patient: Doubles) -> None:
    patient.query.return_value = Status.Failed
    patient.scontrol[:] = [None]

    with pytest.raises(SegmentGuardStop):
        check_predecessor("123_4", STEP_DIR, ARRAY_TASK)

    assert patient.query.await_count == 1
    _stops_cancelling(patient)


def test_a_predecessor_still_completing_past_the_limit_stops(
    doubles: Doubles, monkeypatch: pytest.MonkeyPatch
) -> None:
    monkeypatch.setattr(segment_guard, "WAIT_LIMIT", 0.003)
    doubles.query.return_value = Status.Ending
    doubles.scontrol[:] = [job_line("COMPLETING")]

    with pytest.raises(SegmentGuardStop):
        check_predecessor("123_4", STEP_DIR, ARRAY_TASK)

    assert doubles.query.await_count > 1
    _stops_cancelling(doubles)


def test_a_failing_requeue_falls_back_to_the_normal_stop(
    patient: Doubles, caplog: pytest.LogCaptureFixture
) -> None:
    patient.query.return_value = Status.Submitted
    patient.scontrol[:] = [job_line("PENDING", restarts=1)]
    inner = patient.run_cmd.side_effect

    def run(cmd: str, **kw: t.Any) -> str:
        if cmd.startswith("scontrol requeue"):
            raise RuntimeError("scontrol: denied")
        return t.cast("str", inner(cmd, **kw))

    patient.run_cmd.side_effect = run

    with pytest.raises(SegmentGuardStop) as stop:
        check_predecessor("123_4", STEP_DIR, ARRAY_TASK)

    assert "requeued behind" not in str(stop.value)
    assert "Unable to requeue" in caplog.text
    _stops_cancelling(patient)


def test_the_last_task_requeues_without_setting_a_nice(patient: Doubles) -> None:
    patient.query.return_value = Status.Submitted
    patient.scontrol[:] = [job_line("PENDING", restarts=1)]
    environ = {**ARRAY_TASK, "SLURM_ARRAY_TASK_ID": "9"}

    with pytest.raises(SegmentGuardStop, match="requeued behind"):
        check_predecessor("123_8", STEP_DIR, environ)

    assert patient.commands()[-1] == "scontrol requeue 123_9"
    assert not any("Nice" in c for c in patient.commands())
    assert not any(c.startswith("scancel") for c in patient.commands())


def test_the_scontrol_line_is_parsed_from_a_real_anvil_capture() -> None:
    line = (
        "JobId=22838468 JobName=e14child Priority=150 Nice=0 JobState=COMPLETED "
        "Reason=None Requeue=1 Restarts=0 EligibleTime=2026-12-17T21:38:49 "
        'SubmitLine=sbatch --wrap echo "x" WorkDir=/w'
    )
    with mock.patch("cstar.entrypoint.segment_guard._run_cmd", return_value=line):
        fields = segment_guard._scontrol_job("22838468")

    assert fields is not None
    assert (fields["JobState"], fields["Restarts"], fields["Requeue"]) == (
        "COMPLETED",
        "0",
        "1",
    )
    assert fields["EligibleTime"] == "2026-12-17T21:38:49"


def test_without_a_last_index_only_this_task_is_cancelled(doubles: Doubles) -> None:
    doubles.query.return_value = Status.Failed
    environ = {k: v for k, v in ARRAY_TASK.items() if k != "SLURM_ARRAY_TASK_MAX"}

    with pytest.raises(SegmentGuardStop):
        check_predecessor("123_4", STEP_DIR, environ)

    assert doubles.commands()[-1] == "scancel 123_5"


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
        mock.patch(
            "cstar.entrypoint.segment_guard.get_squeue_nice_sync",
            return_value={"123_6": 0},
        ),
        mock.patch(
            "cstar.entrypoint.segment_guard._run_cmd", return_value=""
        ) as run_cmd,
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

    # Only the successor's nice is read; nothing is changed or cancelled.
    real_status.assert_not_called()


def test_a_step_record_of_another_submission_stops_the_task(
    tmp_path: Path, real_status: mock.Mock
) -> None:
    """Verify a record of another job does not vouch for the predecessor."""
    write_step_record(tmp_path, _record("123_3"))

    with pytest.raises(SegmentGuardStop):
        check_predecessor("123_4", tmp_path, ARRAY_TASK)

    assert real_status.call_args.args[0] == "scancel '123_[5-9]'"


@pytest.mark.parametrize(
    "held",
    [
        {"Reason": "JobHeldUser", "Priority": "0"},
        {"Reason": "launch_failed_requeued_held", "Priority": "150"},
        {"Reason": "None", "Priority": "0"},
    ],
    ids=["user hold", "reason only", "priority only"],
)
def test_a_held_predecessor_is_waited_for_then_stops_never_requeued(
    patient: Doubles, held: dict[str, str]
) -> None:
    patient.query.return_value = Status.Submitted
    line = job_line("PENDING", restarts=1)
    for key, value in held.items():
        line = line.replace(
            f"{key}={'None' if key == 'Reason' else '150'}", f"{key}={value}"
        )
    patient.scontrol[:] = [line]

    with pytest.raises(SegmentGuardStop) as stop:
        check_predecessor("123_4", STEP_DIR, ARRAY_TASK)

    assert "requeued behind" not in str(stop.value)
    assert patient.query.await_count > 1
    assert not any("requeue" in c for c in patient.commands())
    _stops_cancelling(patient)


def test_a_throttled_predecessor_with_unknown_eligible_time_is_requeued_behind(
    patient: Doubles,
) -> None:
    patient.query.return_value = Status.Submitted
    patient.scontrol[:] = [job_line("PENDING", restarts=1, eligible="Unknown")]

    with pytest.raises(SegmentGuardStop, match="requeued behind"):
        check_predecessor("123_4", STEP_DIR, ARRAY_TASK)

    _requeued(patient)


def test_a_task_requeued_too_often_stops_instead_of_requeuing(
    patient: Doubles,
) -> None:
    patient.query.return_value = Status.Submitted
    patient.scontrol[:] = [job_line("PENDING", restarts=1)]
    environ = {
        **ARRAY_TASK,
        "SLURM_RESTART_COUNT": str(segment_guard.MAX_REQUEUES + 1),
    }

    with pytest.raises(SegmentGuardStop) as stop:
        check_predecessor("123_4", STEP_DIR, environ)

    assert "requeued behind" not in str(stop.value)
    assert not any("requeue" in c for c in patient.commands())
    _stops_cancelling(patient)


def test_a_task_at_the_requeue_limit_may_requeue_once_more(patient: Doubles) -> None:
    patient.query.return_value = Status.Submitted
    patient.scontrol[:] = [job_line("PENDING", restarts=1)]
    environ = {**ARRAY_TASK, "SLURM_RESTART_COUNT": str(segment_guard.MAX_REQUEUES)}

    with pytest.raises(SegmentGuardStop, match="requeued behind"):
        check_predecessor("123_4", STEP_DIR, environ)

    _requeued(patient)


LAST_BUT_ONE = {**ARRAY_TASK, "SLURM_ARRAY_TASK_MAX": "6"}
"""A task with exactly one task after it."""


def test_the_priority_of_a_single_later_task_is_restored_by_its_id(
    doubles: Doubles,
) -> None:
    doubles.query.return_value = Status.Done
    doubles.squeue[0] = "1000000"

    check_predecessor("123_4", STEP_DIR, LAST_BUT_ONE)

    assert doubles.commands() == ["scontrol update JobId=123_6 Nice=0"]


def test_a_single_later_task_is_niced_by_its_id_when_requeuing(
    patient: Doubles,
) -> None:
    patient.query.return_value = Status.Ending
    patient.scontrol[:] = [job_line("PENDING", restarts=1, eligible=past())]

    with pytest.raises(SegmentGuardStop, match="requeued behind"):
        check_predecessor("123_4", STEP_DIR, LAST_BUT_ONE)

    assert patient.commands()[-2:] == [
        "scontrol update JobId=123_6 Nice=1000000",
        "scontrol requeue 123_5",
    ]


def test_a_configuring_predecessor_is_waited_for(patient: Doubles) -> None:
    patient.query.return_value = Status.Submitted
    patient.scontrol[:] = [
        job_line("CONFIGURING", restarts=1),
        job_line("PENDING", restarts=1, eligible=past()),
    ]

    with pytest.raises(SegmentGuardStop, match="requeued behind"):
        check_predecessor("123_4", STEP_DIR, ARRAY_TASK)

    _requeued(patient)
    assert patient.query.await_count == 2


def test_a_requeued_predecessor_without_an_eligible_time_is_not_eligible(
    doubles: Doubles,
) -> None:
    doubles.query.return_value = Status.Submitted
    doubles.scontrol[:] = [
        job_line("PENDING", restarts=1).replace(" EligibleTime=Unknown", "")
    ]
    assert "EligibleTime" not in doubles.scontrol[0]  # type: ignore[operator]

    with pytest.raises(SegmentGuardStop) as stop:
        check_predecessor("123_4", STEP_DIR, ARRAY_TASK)

    assert "requeued behind" not in str(stop.value)
    _stops_cancelling(doubles)
