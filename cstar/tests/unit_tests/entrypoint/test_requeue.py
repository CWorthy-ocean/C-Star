from datetime import UTC, datetime

import pytest

from cstar.entrypoint.requeue import RequeueAction, requeue_action, restart_count
from cstar.orchestration.manifest import ExecutionFacts, StepProgress

NOW = datetime(2026, 12, 17, 12, 0, tzinfo=UTC)
PLAIN = {"SLURM_JOB_ID": "555", "SLURM_RESTART_COUNT": "1"}
ARRAY = {
    "SLURM_JOB_ID": "130",
    "SLURM_ARRAY_JOB_ID": "123",
    "SLURM_ARRAY_TASK_ID": "5",
    "SLURM_RESTART_COUNT": "2",
}


def marker(job_id: str, phase: str = "staged") -> StepProgress:
    return StepProgress(
        run_id="r",
        step="s",
        execution=ExecutionFacts(scheduler="slurm", job_id=job_id),
        started_at=NOW,
        phase=phase,  # type: ignore[arg-type]
        staged_at=NOW if phase == "staged" else None,
    )


@pytest.mark.parametrize(
    ("environ", "job_id"),
    [(PLAIN, "555"), (PLAIN, "555.batch"), (ARRAY, "123_5")],
    ids=["plain", "dotted", "array"],
)
def test_a_requeued_staged_step_of_this_job_resumes(
    environ: dict[str, str], job_id: str
) -> None:
    assert (
        requeue_action(environ, marker(job_id), resumable=True) is RequeueAction.RESUME
    )


def test_a_requeued_staged_step_that_cannot_resume_is_refused() -> None:
    assert requeue_action(PLAIN, marker("555"), resumable=False) is RequeueAction.REFUSE


@pytest.mark.parametrize(
    ("environ", "progress"),
    [
        ({"SLURM_JOB_ID": "555"}, marker("555")),
        ({**PLAIN, "SLURM_RESTART_COUNT": "0"}, marker("555")),
        ({**PLAIN, "SLURM_RESTART_COUNT": "x"}, marker("555")),
        (PLAIN, marker("554")),
        (PLAIN, marker("")),
        (PLAIN, None),
        (PLAIN, marker("555", phase="started")),
        (ARRAY, marker("123_4")),
        ({k: v for k, v in PLAIN.items() if k != "SLURM_JOB_ID"}, marker("555")),
    ],
    ids=[
        "no restart count",
        "zero",
        "garbage",
        "earlier attempt",
        "marker outside a job",
        "no marker",
        "not staged",
        "other array task",
        "not in a job",
    ],
)
@pytest.mark.parametrize("resumable", [True, False])
def test_anything_else_is_left_alone(
    environ: dict[str, str], progress: StepProgress | None, resumable: bool
) -> None:
    assert (
        requeue_action(environ, progress, resumable=resumable)
        is RequeueAction.UNCHANGED
    )


@pytest.mark.parametrize(
    ("environ", "count"),
    [({}, 0), ({"SLURM_RESTART_COUNT": "2"}, 2), ({"SLURM_RESTART_COUNT": "x"}, 0)],
)
def test_restart_count_reads_slurms_variable(
    environ: dict[str, str], count: int
) -> None:
    assert restart_count(environ) == count
