"""Tests of `PBSLauncher`.

What `qstat` prints is read from output captured on NCAR's Derecho in
`cstar/tests/unit_tests/execution/fixtures/pbs/` (its README says what is not
verbatim), every job id of it through `jobs.json`.
"""

import contextlib
import logging
import os
import shlex
import typing as t
from datetime import UTC, datetime, timedelta
from pathlib import Path
from unittest import mock

import pytest

from cstar.base.utils import utc_now
from cstar.execution.handler import ExecutionStatus
from cstar.execution.scheduler_job import PBS_UNKNOWN_JOB_GRACE, PBSJob, PBSJobInfo
from cstar.orchestration.launch.pbs import QSTAT_CHUNK, PBSHandle, PBSLauncher
from cstar.orchestration.manifest import (
    ExecutionFacts,
    StepRecord,
    write_step_record,
)
from cstar.orchestration.models import BlueprintIdentity, Workplan
from cstar.orchestration.orchestration import LiveStep, Status, StepReport, Task
from cstar.orchestration.serialization import deserialize
from cstar.orchestration.state import StateRepository
from cstar.system.environment import EnvSettingsBase
from cstar.system.scheduler import PBSQueue, PBSScheduler

T0 = datetime(2026, 10, 15, 12, 0, tzinfo=UTC)
"""When the handles of these tests were submitted."""

JOB = "4012999.desched1"
"""A job id no fixture holds, for the tests that mock `get_pbs_jobs`."""

PBS = "cstar.orchestration.launch.pbs"
"""The module the launcher looks `get_pbs_jobs` up in."""


def _handle(
    pid: str = JOB,
    *,
    status: Status = Status.Submitted,
    step_dir: Path | str = "",
    submitted_at: datetime | None = T0,
    name: str = "step",
    run_id: str = "r",
    launcher_name: str = PBSLauncher.name,
) -> PBSHandle:
    """Build the handle of a PBS job."""
    return PBSHandle(
        pid=pid,
        name=name,
        run_id=run_id,
        launcher_name=launcher_name,
        status=status,
        step_dir=Path(step_dir).as_posix() if step_dir else "",
        submitted_at=submitted_at,
    )


def _record(
    *,
    outcome: str = "completed",
    job_id: str = "",
    start_at: datetime | None = None,
) -> StepRecord:
    """Build the record of a step with the fields a status read looks at."""
    return StepRecord(
        step="step",
        application="hello_world",
        blueprint=BlueprintIdentity(
            kind="Blueprint", application="hello_world", name="bp"
        ),
        outcome=outcome,
        start_at=start_at,
        finished_at=T0 + timedelta(hours=1),
        execution=ExecutionFacts(scheduler="pbs", job_id=job_id),
    )


def _qstat(stdout: str) -> mock.Mock:
    """Build a stand-in for the `subprocess.run` result of a `qstat` call."""
    return mock.Mock(returncode=0, stdout=stdout, stderr="")


@contextlib.contextmanager
def _qstat_prints(fixtures: Path, name: str) -> t.Iterator[mock.Mock]:
    """Have `qstat` print the fixture file `name`, and yield the `subprocess.run`."""
    with mock.patch(
        "subprocess.run", return_value=_qstat((fixtures / name).read_text())
    ) as run:
        yield run


def _jobs(*infos: PBSJobInfo) -> mock.AsyncMock:
    """Stand in for `get_pbs_jobs`, answering with `infos` by job id."""
    return mock.AsyncMock(return_value={i.job_id: i for i in infos})


def _forgotten(job_id: str = JOB) -> PBSJobInfo:
    """Build what `get_pbs_jobs` reports for a job the server has forgotten."""
    return PBSJobInfo(job_id=job_id, forgotten=True)


@pytest.fixture
def pbs_logs(caplog: pytest.LogCaptureFixture) -> t.Iterator[pytest.LogCaptureFixture]:
    """Capture the warnings of the launcher's module logger, which may not
    propagate to the root logger `caplog` listens on.
    """
    logger = logging.getLogger(PBS)
    logger.addHandler(caplog.handler)
    caplog.set_level(logging.WARNING, logger=PBS)
    try:
        yield caplog
    finally:
        logger.removeHandler(caplog.handler)


@pytest.mark.parametrize(
    ("status", "expected"),
    [
        pytest.param(ExecutionStatus.PENDING, Status.Submitted, id="pending"),
        pytest.param(ExecutionStatus.HELD, Status.Submitted, id="held"),
        pytest.param(ExecutionStatus.RUNNING, Status.Running, id="running"),
        pytest.param(ExecutionStatus.ENDING, Status.Ending, id="ending"),
        pytest.param(ExecutionStatus.COMPLETED, Status.Done, id="completed"),
        pytest.param(ExecutionStatus.CANCELLED, Status.Cancelled, id="cancelled"),
        pytest.param(ExecutionStatus.TIMEOUT, Status.Cancelled, id="timeout"),
        pytest.param(ExecutionStatus.FAILED, Status.Failed, id="failed"),
    ],
)
def test_pbslauncher_map_status(status: ExecutionStatus, expected: Status) -> None:
    """Verify each PBS execution status maps to its C-Star status; a job held on
    its `afterok` dependencies has not started, so it is `Submitted`.
    """
    assert PBSLauncher._map_status(status) is expected


def test_pbslauncher_map_status_does_not_map_unknown_to_unsubmitted() -> None:
    """Verify UNKNOWN maps to nothing, so it can never read as unsubmitted."""
    assert PBSLauncher._map_status(ExecutionStatus.UNKNOWN) is None
    assert PBSLauncher._map_status(ExecutionStatus.UNSUBMITTED) is Status.Unsubmitted


def test_pbslauncher_names_itself() -> None:
    """Verify the launcher records itself as `pbs` and submits to PBS."""
    assert PBSLauncher.name == "pbs"
    assert PBSLauncher.family == "PBS"
    assert PBSLauncher.handle_klass() is PBSHandle
    assert PBSLauncher.cancel_command("1.s") == "qdel 1.s"


@pytest.mark.usefixtures("read_yaml_intercept")
def test_pbslauncher_adapt_step_chains_dependencies_with_afterok(
    tmp_path: Path, wp_templates_dir: Path
) -> None:
    """Verify `adapt_step` on a PBS system makes a `PBSJob` whose `qsub` waits on
    the jobs of the step's dependencies with `-W depend=afterok:<a>:<b>`.
    """
    step = LiveStep.from_step(
        deserialize(wp_templates_dir / "single_step.yaml", Workplan).steps[0]
    )
    mock_mgr = mock.Mock()
    mock_mgr.environment.package_root = tmp_path
    mock_mgr.environment.settings_klass = EnvSettingsBase
    mock_mgr.scheduler = PBSScheduler(
        queues=[PBSQueue(name="main", max_walltime="48:00:00")],
        primary_queue_name="main",
        max_cpus_per_node=128,
    )
    dependencies = [_handle("11.desched1"), _handle("22.desched1")]

    with mock.patch("cstar.execution.scheduler_job.get_sysmgr", return_value=mock_mgr):
        job = PBSLauncher.adapt_step(step, dependencies)

    assert isinstance(job, PBSJob)
    assert job.depends_on == ["11.desched1", "22.desched1"]

    with mock.patch("subprocess.run", return_value=_qstat("5.desched1\n")) as run:
        job.submit()

    assert "-W depend=afterok:11.desched1:22.desched1" in str(run.call_args.args[0])


@pytest.mark.usefixtures("read_yaml_intercept")
def test_pbslauncher_adapt_step_keeps_the_runner_a_child_of_the_shell(
    tmp_path: Path, wp_templates_dir: Path
) -> None:
    """Verify the job script's last line has no `exec`: PBS signals every process of
    the job, so its script stays as tested on Derecho.
    """
    step = LiveStep.from_step(
        deserialize(wp_templates_dir / "single_step.yaml", Workplan).steps[0],
        update={"compute_overrides": {"scheduler": {"queue_name": "alt"}}},
    )
    mock_mgr = mock.Mock()
    mock_mgr.environment.package_root = tmp_path
    mock_mgr.environment.settings_klass = EnvSettingsBase
    mock_mgr.scheduler = PBSScheduler(
        queues=[
            PBSQueue(name="main", max_walltime="48:00:00"),
            PBSQueue(name="alt", max_walltime="48:00:00"),
        ],
        primary_queue_name="main",
        max_cpus_per_node=128,
    )

    with (
        mock.patch.dict(os.environ, {"CSTAR_SCHEDULER_QUEUE": "main"}),
        mock.patch("cstar.execution.scheduler_job.get_sysmgr", return_value=mock_mgr),
    ):
        job = PBSLauncher.adapt_step(step, [])

    last_line = [ln for ln in job.script.splitlines() if ln.strip()][-1]
    tokens = shlex.split(last_line)

    assert "exec" not in tokens
    at = tokens.index("cstar")
    assert at > 0
    assert all("=" in token for token in tokens[:at])
    assert "CSTAR_SCHEDULER_QUEUE=alt" in tokens[:at]


@pytest.mark.usefixtures("read_yaml_intercept")
async def test_pbslauncher_submit_returns_a_handle_with_the_step_dir(
    single_step: LiveStep, mock_run_id: str
) -> None:
    """Verify `_submit` returns a `PBSHandle` that names the launcher, holds the
    full job id and the step's working directory, and stamps the submission.
    """
    job_id = JOB
    before = utc_now()

    with (
        mock.patch.object(PBSLauncher, "POST_SUBMIT_DELAY", 0),
        mock.patch.object(
            PBSLauncher,
            "adapt_step",
            return_value=mock.Mock(id=job_id, commands="cstar blueprint run"),
        ),
    ):
        handle = await PBSLauncher._submit(single_step, [])

    assert isinstance(handle, PBSHandle)
    assert handle.launcher_name == "pbs"
    assert handle.pid == job_id
    assert handle.step_dir == single_step.working_dir.as_posix()
    assert handle.submitted_at is not None
    assert before <= handle.submitted_at <= utc_now()

    await StateRepository().put_sentinel(handle)
    reloaded = await StateRepository().get_sentinel(single_step.name, PBSHandle)
    assert reloaded is not None
    assert reloaded.step_dir == handle.step_dir


@pytest.mark.parametrize(
    ("job", "expected"),
    [
        pytest.param("queued", Status.Submitted, id="queued"),
        pytest.param("held_on_dependency", Status.Submitted, id="held-on-dependency"),
        pytest.param("running", Status.Running, id="running"),
    ],
)
async def test_pbslauncher_query_status_of_a_live_job(
    pbs_fixtures_dir: Path,
    pbs_jobs_index: dict[str, t.Any],
    job: str,
    expected: Status,
) -> None:
    """Verify a live job reads through the status table: queued and held jobs have
    not started, a running one has.
    """
    live = pbs_jobs_index["live"]
    handle = _handle(live["jobs"][job], status=Status.Unsubmitted)

    with _qstat_prints(pbs_fixtures_dir, live["file"]):
        assert await PBSLauncher.query_status(handle) is expected


@pytest.mark.parametrize(
    ("job", "expected"),
    [
        pytest.param("exit_0", Status.Done, id="exit-0"),
        pytest.param("exit_3", Status.Failed, id="exit-3"),
        pytest.param("deleted_running", Status.Cancelled, id="deleted-running"),
        pytest.param("deleted_held", Status.Cancelled, id="deleted-held"),
        pytest.param("walltime", Status.Cancelled, id="walltime"),
        pytest.param("dependency_failed", Status.Cancelled, id="dependency-failed"),
    ],
)
async def test_pbslauncher_query_status_of_a_finished_job(
    pbs_fixtures_dir: Path,
    pbs_jobs_index: dict[str, t.Any],
    job: str,
    expected: Status,
) -> None:
    """Verify a finished job still in the server's history reads from its exit."""
    finished = pbs_jobs_index["finished"]
    handle = _handle(finished["jobs"][job], status=Status.Running)

    with _qstat_prints(pbs_fixtures_dir, finished["file"]):
        assert await PBSLauncher.query_status(handle) is expected


@pytest.mark.parametrize(
    "recorded", [Status.Submitted, Status.Running], ids=["submitted", "running"]
)
async def test_pbslauncher_keeps_the_status_for_a_state_it_does_not_know(
    pbs_logs: pytest.LogCaptureFixture, recorded: Status
) -> None:
    """Verify a state letter missing from the table keeps the recorded status, with
    a warning, and is never read as unsubmitted (the step would be submitted again).
    """
    handle = _handle(status=recorded)

    with mock.patch(
        f"{PBS}.get_pbs_jobs", _jobs(PBSJobInfo(job_id=JOB, job_state="Z"))
    ):
        status = await PBSLauncher.query_status(handle)

    assert status is recorded
    assert "'Z'" in pbs_logs.text
    assert "does not know" in pbs_logs.text


@pytest.mark.parametrize("recorded", [Status.Done, Status.Failed])
async def test_pbslauncher_forgotten_job_keeps_a_terminal_status(
    tmp_path: Path, recorded: Status
) -> None:
    """Verify a forgotten job whose recorded status is terminal keeps it, without
    reading any record.
    """
    handle = _handle(status=recorded, step_dir=tmp_path)

    with (
        mock.patch(f"{PBS}.get_pbs_jobs", _jobs(_forgotten())),
        mock.patch.object(PBSLauncher, "step_report") as report,
    ):
        assert await PBSLauncher.query_status(handle) is recorded

    report.assert_not_called()


@pytest.mark.parametrize(
    "recorded", [Status.Submitted, Status.Unsubmitted], ids=["submitted", "sentinel"]
)
@pytest.mark.parametrize(
    ("job_id", "outcome", "expected"),
    [
        pytest.param(JOB, "completed", Status.Done, id="own-completed"),
        pytest.param(JOB, "failed", Status.Failed, id="own-failed"),
        pytest.param("4012999.other", "completed", Status.Done, id="server-suffix"),
    ],
)
async def test_pbslauncher_forgotten_job_reads_its_step_record(
    tmp_path: Path,
    recorded: Status,
    job_id: str,
    outcome: str,
    expected: Status,
) -> None:
    """Verify a forgotten job not seen to end takes its status from the record the
    step wrote, when that record is of this job (the id compared on its sequence
    number).
    """
    write_step_record(tmp_path, _record(outcome=outcome, job_id=job_id))
    handle = _handle(status=recorded, step_dir=tmp_path)

    with mock.patch(f"{PBS}.get_pbs_jobs", _jobs(_forgotten())):
        assert await PBSLauncher.query_status(handle) is expected


async def test_pbslauncher_forgotten_job_asks_step_report_for_the_record(
    tmp_path: Path,
) -> None:
    """Verify the record of a forgotten job comes through `step_report`."""
    report = StepReport(progress=None, record=_record(outcome="failed", job_id=JOB))
    handle = _handle(step_dir=tmp_path)

    with (
        mock.patch(f"{PBS}.get_pbs_jobs", _jobs(_forgotten())),
        mock.patch.object(PBSLauncher, "step_report", return_value=report) as read,
    ):
        assert await PBSLauncher.query_status(handle) is Status.Failed

    read.assert_called_once_with(handle)


def test_a_sentinel_written_without_a_step_dir_loads_empty() -> None:
    """Verify a sentinel of a release before the directory was recorded loads."""
    handle = PBSHandle.model_validate({"pid": JOB, "name": "s", "run_id": "r"})

    assert handle.step_dir == ""


async def test_pbslauncher_forgotten_job_of_an_earlier_attempt_is_cancelled(
    tmp_path: Path, pbs_logs: pytest.LogCaptureFixture
) -> None:
    """Verify a record that names another job (an earlier attempt of the step) is
    not this job's outcome: the job reads Cancelled, with a warning.
    """
    write_step_record(tmp_path, _record(job_id="3000001.desched1"))
    handle = _handle(step_dir=tmp_path)

    with mock.patch(f"{PBS}.get_pbs_jobs", _jobs(_forgotten())):
        assert await PBSLauncher.query_status(handle) is Status.Cancelled

    assert JOB in pbs_logs.text
    assert "no longer reports" in pbs_logs.text


@pytest.mark.parametrize("has_dir", [True, False], ids=["no-record", "no-step-dir"])
async def test_pbslauncher_forgotten_job_without_a_record_is_cancelled(
    tmp_path: Path, pbs_logs: pytest.LogCaptureFixture, has_dir: bool
) -> None:
    """Verify a forgotten job that left no record (or whose handle has no step
    directory) ended before the step could write one: Cancelled, with a warning.
    """
    handle = _handle(step_dir=tmp_path if has_dir else "")

    with mock.patch(f"{PBS}.get_pbs_jobs", _jobs(_forgotten())):
        assert await PBSLauncher.query_status(handle) is Status.Cancelled

    assert "left no record" in pbs_logs.text


async def test_pbslauncher_forgotten_job_ignores_a_record_from_before_submission(
    tmp_path: Path,
) -> None:
    """Verify a record that started before the handle was submitted, and names no
    job, is the step's earlier run and not this job's outcome.
    """
    write_step_record(tmp_path, _record(start_at=T0 - timedelta(hours=2)))
    handle = _handle(step_dir=tmp_path)

    with mock.patch(f"{PBS}.get_pbs_jobs", _jobs(_forgotten())):
        assert await PBSLauncher.query_status(handle) is Status.Cancelled


@pytest.mark.parametrize(
    ("recorded", "expected"),
    [
        pytest.param(Status.Unsubmitted, Status.Submitted, id="new-handle"),
        pytest.param(Status.Submitted, Status.Submitted, id="submitted"),
        pytest.param(Status.Running, Status.Running, id="running"),
    ],
)
async def test_pbslauncher_unknown_job_just_submitted_is_not_seen_yet(
    tmp_path: Path,
    pbs_logs: pytest.LogCaptureFixture,
    recorded: Status,
    expected: Status,
) -> None:
    """Verify a job submitted less than `PBS_UNKNOWN_JOB_GRACE` ago that `qstat`
    names unknown (a lagging caching `qstat`) keeps its recorded status, at least
    Submitted, and is never read as unsubmitted or Cancelled.
    """
    submitted_at = utc_now() - PBS_UNKNOWN_JOB_GRACE + timedelta(seconds=30)
    handle = _handle(status=recorded, step_dir=tmp_path, submitted_at=submitted_at)

    with mock.patch(f"{PBS}.get_pbs_jobs", _jobs(_forgotten())):
        assert await PBSLauncher.query_status(handle) is expected

    assert not pbs_logs.text


async def test_pbslauncher_unknown_job_just_submitted_still_reads_its_record(
    tmp_path: Path,
) -> None:
    """Verify the step's own record of this job wins over the grace period: a job
    that already ended and wrote it reads as it ended.
    """
    write_step_record(tmp_path, _record(outcome="failed", job_id=JOB))
    handle = _handle(step_dir=tmp_path, submitted_at=utc_now())

    with mock.patch(f"{PBS}.get_pbs_jobs", _jobs(_forgotten())):
        assert await PBSLauncher.query_status(handle) is Status.Failed


async def test_pbslauncher_dependency_a_caching_qstat_has_not_seen(
    pbs_fixtures_dir: Path, pbs_jobs_index: dict[str, t.Any]
) -> None:
    """Verify the Derecho failure of claude-docs#361: a dependency submitted a
    moment ago, which NCAR's caching `qstat` names unknown on stdout with exit
    153, is kept as a dependency rather than failing the run.
    """
    cache = pbs_jobs_index["qstat_cache"]["deleted_held"]
    dependency = _handle(
        cache["unknown"][0], status=Status.Unsubmitted, submitted_at=utc_now()
    )
    result = mock.Mock(
        returncode=pbs_jobs_index["qstat_cache"]["exit_code"],
        stdout=(pbs_fixtures_dir / cache["file"]).read_text(),
        stderr="",
    )

    with mock.patch("subprocess.run", return_value=result):
        kept = await PBSLauncher._prune_completed_dependencies([dependency])

    assert kept == [dependency]


async def test_pbslauncher_launch_adopts_a_job_pbs_has_forgotten(
    single_step: LiveStep, mock_run_id: str
) -> None:
    """Verify re-entering a run after the history window adopts a prior handle
    saved as Submitted when PBS has forgotten the job and the step's record says
    it completed: nothing is submitted.
    """
    step_dir = single_step.working_dir
    step_dir.mkdir(parents=True, exist_ok=True)
    write_step_record(step_dir, _record(job_id=JOB))
    await StateRepository().put_sentinel(
        _handle(
            name=single_step.name,
            run_id=mock_run_id,
            step_dir=step_dir,
        )
    )

    with (
        mock.patch(f"{PBS}.get_pbs_jobs", _jobs(_forgotten())),
        mock.patch.object(PBSLauncher, "adapt_step") as adapt_step,
    ):
        task = await PBSLauncher.launch(single_step, [], run_uuid="")

    adapt_step.assert_not_called()
    assert task.handle.pid == JOB
    assert task.handle.status is Status.Done


async def test_pbslauncher_launch_resubmits_a_forgotten_job_without_a_record(
    single_step: LiveStep, mock_run_id: str
) -> None:
    """Verify the same re-entry without a record submits the step again, and does
    not `qdel` the prior job: reading Cancelled, it is not in progress.
    """
    step_dir = single_step.working_dir
    step_dir.mkdir(parents=True, exist_ok=True)
    await StateRepository().put_sentinel(
        _handle(
            name=single_step.name,
            run_id=mock_run_id,
            step_dir=step_dir,
        )
    )
    run_cmd = mock.Mock()

    with (
        mock.patch(f"{PBS}.get_pbs_jobs", _jobs(_forgotten())),
        mock.patch("cstar.orchestration.launch.common._run_cmd", run_cmd),
        mock.patch.object(PBSLauncher, "POST_SUBMIT_DELAY", 0),
        mock.patch.object(
            PBSLauncher,
            "adapt_step",
            return_value=mock.Mock(id="4242.desched1", commands="cstar run"),
        ) as adapt_step,
    ):
        task = await PBSLauncher.launch(single_step, [], run_uuid="")

    adapt_step.assert_called_once()
    run_cmd.assert_not_called()
    assert task.handle.pid == "4242.desched1"
    assert isinstance(task.handle, PBSHandle)


async def test_pbslauncher_prune_completed_dependencies(
    tmp_path: Path,
) -> None:
    """Verify one `qstat` call serves all the dependencies, and a completed job and
    a forgotten one whose record says completed are pruned while a running one
    is kept.
    """
    done, gone, running = "1.desched1", "2.desched1", "3.desched1"
    write_step_record(tmp_path, _record(job_id=gone))
    dependencies = [
        _handle(done, name="a"),
        _handle(gone, name="b", step_dir=tmp_path),
        _handle(running, name="c"),
    ]
    get_jobs = _jobs(
        PBSJobInfo(job_id=done, job_state="F", substate=92, exit_status=0),
        _forgotten(gone),
        PBSJobInfo(job_id=running, job_state="R"),
    )

    with mock.patch(f"{PBS}.get_pbs_jobs", get_jobs):
        remaining = await PBSLauncher._prune_completed_dependencies(dependencies)

    get_jobs.assert_awaited_once_with([done, gone, running])
    assert [d.pid for d in remaining] == [running]


async def test_pbslauncher_prune_without_dependencies_asks_nothing() -> None:
    """Verify a step without dependencies is not looked up in PBS."""
    get_jobs = _jobs()

    with mock.patch(f"{PBS}.get_pbs_jobs", get_jobs):
        assert await PBSLauncher._prune_completed_dependencies([]) == []

    get_jobs.assert_not_awaited()


async def test_pbslauncher_cancel_runs_qdel(single_step: LiveStep) -> None:
    """Verify `cancel` runs `qdel` on the full job id and marks the task Cancelled."""
    task: Task[PBSHandle] = Task(step=single_step, handle=_handle(JOB))

    with mock.patch("cstar.orchestration.launch.common._run_cmd") as run_cmd:
        cancelled = await PBSLauncher.cancel(task)

    assert run_cmd.call_args.args[0] == f"qdel {JOB}"
    assert cancelled.status is Status.Cancelled


async def test_pbslauncher_cancel_failure_warns_and_leaves_the_status(
    single_step: LiveStep,
    caplog: pytest.LogCaptureFixture,
) -> None:
    """Verify a failing `qdel` is logged and does not change the task's status."""
    task: Task[PBSHandle] = Task(step=single_step, handle=_handle(JOB))
    before = task.status

    with (
        caplog.at_level(logging.WARNING),
        mock.patch(
            "cstar.orchestration.launch.common._run_cmd",
            side_effect=RuntimeError("qdel: Unknown Job Id"),
        ),
    ):
        await PBSLauncher.cancel(task)

    assert task.status is before
    assert f"Unable to cancel job {JOB}" in caplog.text


async def test_pbslauncher_does_not_query_the_job_of_another_launcher() -> None:
    """Verify a handle another launcher made is not asked about in PBS: its
    persisted status is returned.
    """
    handle = _handle("12345", status=Status.Running, launcher_name="slurm")
    get_jobs = _jobs()

    with mock.patch(f"{PBS}.get_pbs_jobs", get_jobs):
        assert await PBSLauncher.query_status(handle) is Status.Running

    get_jobs.assert_not_awaited()


async def test_pbslauncher_update_statuses_asks_once_for_every_job() -> None:
    """Verify one `qstat` serves many handles, and each is updated in place."""
    ids = [f"{n}.desched1" for n in (1, 2, 3)]
    handles = [_handle(i, name=f"s{i}", status=Status.Submitted) for i in ids]
    get_jobs = _jobs(*(PBSJobInfo(job_id=i, job_state="R") for i in ids))

    with mock.patch(f"{PBS}.get_pbs_jobs", get_jobs):
        updates = await PBSLauncher.update_statuses(handles)

    get_jobs.assert_awaited_once_with(ids)
    assert [(c, h.status) for c, h in updates] == [(True, Status.Running)] * 3


async def test_pbslauncher_update_statuses_asks_in_chunks() -> None:
    """Verify more jobs than `QSTAT_CHUNK` are asked about in chunks, to stay under
    the command-line limit, and each handle still gets its own answer.
    """
    handles = [
        _handle(f"{n}.desched1", name=f"s{n}") for n in range(2 * QSTAT_CHUNK + 50)
    ]

    async def get_jobs(ids: list[str]) -> dict[str, PBSJobInfo]:
        return {i: PBSJobInfo(job_id=i, job_state="R") for i in ids}

    asked = mock.AsyncMock(side_effect=get_jobs)

    with mock.patch(f"{PBS}.get_pbs_jobs", asked):
        updates = await PBSLauncher.update_statuses(handles)

    assert [len(c.args[0]) for c in asked.await_args_list] == [
        QSTAT_CHUNK,
        QSTAT_CHUNK,
        50,
    ]
    assert all(h.status is Status.Running for _, h in updates)


async def test_pbslauncher_update_statuses_of_nothing_asks_nothing() -> None:
    """Verify no handle, no `qstat`."""
    get_jobs = _jobs()

    with mock.patch(f"{PBS}.get_pbs_jobs", get_jobs):
        assert await PBSLauncher.update_statuses([]) == []

    get_jobs.assert_not_awaited()
