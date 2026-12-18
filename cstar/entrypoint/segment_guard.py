"""Guard a task of a SLURM job array chain against a predecessor that did not finish.

Task k of a chain submitted as one throttled array (`--array=k-N%1`) starts as soon
as the array's single slot frees, however task k-1 ended; this guard runs before the
task does any work.

When k-1 completed, the task runs. When k-1 failed, was cancelled, or cannot be
read, the guard cancels this task and the later ones and stops.

When SLURM is requeuing k-1 (a node failure), task k may have taken the slot first,
because it kept its queue age and k-1 lost its. The guard then waits until k-1 is
pending and eligible again, lowers the priority of the later tasks with a large
`Nice` (which keeps their age), and requeues itself. The slot frees, k-1 runs, then
k runs again; its guard finds k-1 done and the later tasks niced, and restores their
priority.
"""

import asyncio
import re
import shlex
import sys
import typing as t
from datetime import datetime
from pathlib import Path

from cstar.base.exceptions import CstarError
from cstar.base.log import get_logger
from cstar.base.utils import _run_cmd
from cstar.entrypoint.requeue import restart_count
from cstar.execution.scheduler_job import get_squeue_nice_sync
from cstar.orchestration.launch.slurm import SlurmHandle, SlurmLauncher
from cstar.orchestration.orchestration import Status
from cstar.system.scheduler import slurm_array_task

if t.TYPE_CHECKING:
    from collections.abc import Mapping

    from cstar.system.scheduler import SlurmArrayTask

log = get_logger(__name__)

POLL_INTERVAL: t.Final[float] = 30.0
"""Seconds between looks at the predecessor while it is ending or requeuing."""
WAIT_LIMIT: t.Final[float] = 1800.0
"""Seconds to wait for the predecessor before reading it as not done."""
NICE: t.Final[int] = 1_000_000
"""The `Nice` given to the later tasks while this one requeues behind its predecessor."""

MAX_REQUEUES: t.Final[int] = 3
"""The most times this task requeues itself (its restart count) before it stops,
so that no cycle of requeues can run forever."""

_WAIT_STATES: t.Final = frozenset(
    {"COMPLETING", "REQUEUED", "REQUEUE_FED", "REQUEUE_HOLD", "CONFIGURING"}
)
"""Job states from which the predecessor will soon settle or be pending again."""
_REQUEUE_STATES: t.Final = frozenset({"REQUEUED", "REQUEUE_FED", "REQUEUE_HOLD"})
_FAILURE_STATES: t.Final = frozenset({"NODE_FAIL", "BOOT_FAIL", "PREEMPTED"})
"""Job states that SLURM requeues when the job allows it (`Requeue=1`)."""

_JOB_ID = re.compile(r"[0-9]+(_[0-9]+)?")


class SegmentGuardError(CstarError):
    """The guard was asked to run where it cannot, or with an id it cannot use."""


class SegmentGuardStop(CstarError):
    """The predecessor did not complete; this task and the later ones are cancelled."""


def _scontrol_job(job_id: str) -> dict[str, str] | None:
    """Read a job's raw state with `scontrol show job -o`.

    The one-line output is whitespace-separated `Key=Value` pairs. The first
    occurrence of a key wins, so free text later in the line (`SubmitLine`, paths)
    cannot shadow a real field.

    Returns
    -------
    dict[str, str] or None
        The fields; None when SLURM has no such job or the command fails.
    """
    try:
        out = _run_cmd(
            f"scontrol show job -o {shlex.quote(job_id)}", raise_on_error=True
        )
    except RuntimeError as ex:
        log.info("scontrol cannot show job %s: %s", job_id, " ".join(str(ex).split()))
        return None
    fields: dict[str, str] = {}
    for word in out.split():
        key, sep, value = word.partition("=")
        if sep:
            fields.setdefault(key, value)
    return fields or None


def _eligible(eligible_time: str | None) -> bool:
    """Tell whether a job's `EligibleTime` is unknown or not in the future.

    The cluster prints local time without a zone, and the guard runs on that
    cluster, so it compares with naive local time.
    """
    if eligible_time is None:
        return False
    if eligible_time == "Unknown":
        return True
    try:
        return datetime.fromisoformat(eligible_time) <= datetime.now()
    except ValueError:
        return False


def _held(fields: "Mapping[str, str]") -> bool:
    """Tell whether a pending job is held: it will not run until someone releases it.

    A held job reads `EligibleTime=Unknown` like a job a `%1` throttle keeps
    waiting, so the priority (0 for a hold) and the reason tell them apart.
    """
    return fields.get("Priority") == "0" or "held" in fields.get("Reason", "").lower()


def _later_tasks(task: "SlurmArrayTask") -> str | None:
    """Name the tasks after this one as SLURM tools take them; None for the last."""
    if task.last is None or task.index >= task.last:
        return None
    first = task.index + 1
    if first == task.last:
        return f"{task.array_id}_{first}"
    return f"{task.array_id}_[{first}-{task.last}]"


def _set_nice(later: str, nice: int) -> None:
    _run_cmd(
        f"scontrol update JobId={shlex.quote(later)} Nice={nice}", raise_on_error=True
    )


def _release_later_tasks(task: "SlurmArrayTask") -> None:
    """Restore the later tasks' priority when this task requeued itself earlier.

    Only the task that requeued itself finds its successor niced, so a failed
    segment's own rerun never releases the tail early. Failures are logged and
    ignored: the segment still runs.
    """
    later = _later_tasks(task)
    if later is None:
        return
    successor = f"{task.array_id}_{task.index + 1}"
    try:
        niced = any(v > 0 for v in get_squeue_nice_sync([successor]).values())
        if niced:
            _set_nice(later, 0)
            log.info("Restored the priority of %s.", later)
    except RuntimeError as ex:
        log.warning("Could not check or restore the priority of %s: %s", later, ex)


def _requeue_behind(task: "SlurmArrayTask") -> bool:
    """Lower the later tasks' priority and requeue this task; False on failure."""
    later = _later_tasks(task)
    try:
        if later is not None:
            _set_nice(later, NICE)
        _run_cmd(f"scontrol requeue {shlex.quote(task.job_id)}", raise_on_error=True)
    except RuntimeError as ex:
        log.error("Unable to requeue %s: %s", task.job_id, " ".join(str(ex).split()))
        return False
    return True


async def _wait_for_predecessor(
    handle: SlurmHandle, task: "SlurmArrayTask"
) -> tuple[Status, bool]:
    """Wait for the predecessor to complete or to be eligible to run again.

    Returns
    -------
    tuple[Status, bool]
        The last status read, and whether the predecessor is pending again after a
        requeue (so this task should requeue behind it).
    """
    waited = 0.0
    requeue_seen = False
    while True:
        status = await SlurmLauncher.query_status(handle)
        if status is Status.Done:
            return status, False
        fields = _scontrol_job(handle.pid)
        if fields is None:
            return status, False
        state = fields.get("JobState", "")
        requeuing = state in _REQUEUE_STATES or (
            state in _FAILURE_STATES and fields.get("Requeue") == "1"
        )
        requeue_seen = requeue_seen or requeuing
        if state == "PENDING":
            restarted = fields.get("Restarts", "0") not in ("", "0")
            if not (restarted or requeue_seen):
                return status, False
            if not _held(fields) and _eligible(fields.get("EligibleTime")):
                return status, True
        elif not (requeuing or state in _WAIT_STATES):
            return status, False
        if waited >= WAIT_LIMIT:
            return status, False
        await asyncio.sleep(POLL_INTERVAL)
        waited += POLL_INTERVAL


def check_predecessor(
    job_id: str, step_dir: Path, environ: "Mapping[str, str]"
) -> None:
    """Return when the predecessor segment completed; otherwise stop this task.

    While the predecessor is ending or being requeued the guard waits, up to
    `WAIT_LIMIT` seconds. When the predecessor is pending again and eligible, the
    guard lowers the priority of the later tasks, requeues this task so the
    predecessor runs first, and raises `SegmentGuardStop` without cancelling
    anything. When the predecessor completed and this task had requeued itself, the
    later tasks get their priority back.

    Any other outcome stops: the guard prints why, cancels this task and the later
    ones of the array (not the predecessor), and raises `SegmentGuardStop` so the
    job never ends as completed. When how the predecessor ended cannot be told (no
    record of its submission, squeue has forgotten it, sacct lags), the guard stops;
    `--resume` recovers a chain stopped this way.

    Parameters
    ----------
    job_id : str
        The predecessor's job id, given by the caller.
    step_dir : Path
        The predecessor's step directory.
    environ : Mapping[str, str]
        The process's environment variables.

    Raises
    ------
    SegmentGuardError
        If this process is not a task of a job array, or `job_id` is not a job id,
        or is this task or a later one of the same array.
    SegmentGuardStop
        If the predecessor did not complete, or this task requeued itself behind it.
    """
    task = slurm_array_task(environ)
    if task is None:
        msg = "the predecessor check runs only inside a SLURM job array task"
        raise SegmentGuardError(msg)
    if not _JOB_ID.fullmatch(job_id):
        msg = f"{job_id!r} is not a job id or an array task id"
        raise SegmentGuardError(msg)
    array_id, _, k = job_id.partition("_")
    if k and array_id == task.array_id and int(k) >= task.index:
        msg = (
            f"{job_id} is this task or a later one of array {task.array_id}, "
            "not a predecessor"
        )
        raise SegmentGuardError(msg)

    handle = SlurmHandle(
        pid=job_id,
        name=step_dir.name,
        run_id="",
        launcher_name=SlurmLauncher.name,
        status=Status.Submitted,
        step_dir=str(step_dir),
    )
    status, requeued = asyncio.run(_wait_for_predecessor(handle, task))
    if status is Status.Done:
        log.info("Predecessor %s (job %s) completed.", handle.name, job_id)
        _release_later_tasks(task)
        return

    restarts = restart_count(environ)
    if requeued and restarts > MAX_REQUEUES:
        log.error(
            "This task was already requeued %d times; not requeuing again.", restarts
        )
    elif requeued and _requeue_behind(task):
        # The requeue normally kills this process; nothing is cancelled.
        raise SegmentGuardStop(
            f"requeued behind the predecessor {job_id}, which SLURM is running again"
        )

    print(
        f"Stopping: predecessor step {handle.name!r} (job {job_id}) is "
        f"{status.name}, not Done; cancelling this task and the later ones of "
        f"array {task.array_id}."
    )
    sys.stdout.flush()
    sys.stderr.flush()

    later = task.this_and_later
    try:
        _run_cmd(SlurmLauncher.cancel_command(later), raise_on_error=True)
    except RuntimeError as ex:
        log.error("Unable to cancel %s: %s", later, " ".join(str(ex).split()))
    raise SegmentGuardStop(f"predecessor {job_id} is {status.name}")
