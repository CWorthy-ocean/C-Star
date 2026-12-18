"""Stop a task of a SLURM job array chain whose predecessor segment did not finish.

Task k of a chain submitted as one throttled array starts after task k-1 however
k-1 ended; this guard runs before the task does any work.
"""

import asyncio
import re
import sys
import typing as t
from pathlib import Path

from cstar.base.exceptions import CstarError
from cstar.base.log import get_logger
from cstar.base.utils import _run_cmd
from cstar.orchestration.launch.slurm import SlurmHandle, SlurmLauncher
from cstar.orchestration.orchestration import Status
from cstar.system.scheduler import slurm_array_task

if t.TYPE_CHECKING:
    from collections.abc import Mapping

log = get_logger(__name__)

ENDING_POLL_INTERVAL: t.Final[float] = 10.0
"""Seconds between status queries while the predecessor is still ending."""
ENDING_POLL_LIMIT: t.Final[float] = 120.0
"""Seconds to wait for an ending predecessor before reading it as not done."""


_JOB_ID = re.compile(r"[0-9]+(_[0-9]+)?")


class SegmentGuardError(CstarError):
    """The guard was asked to run where it cannot, or with an id it cannot use."""


class SegmentGuardStop(CstarError):
    """The predecessor did not complete; this task and the later ones are cancelled."""


async def _settled_status(handle: SlurmHandle) -> Status:
    """Query the predecessor's status, waiting a while for an ending job to end."""
    status = await SlurmLauncher.query_status(handle)
    waited = 0.0
    while status is Status.Ending and waited < ENDING_POLL_LIMIT:
        await asyncio.sleep(ENDING_POLL_INTERVAL)
        waited += ENDING_POLL_INTERVAL
        status = await SlurmLauncher.query_status(handle)
    return status


def check_predecessor(
    job_id: str, step_dir: Path, environ: "Mapping[str, str]"
) -> None:
    """Return when the predecessor segment completed; otherwise stop this task.

    Stopping prints why, cancels this task and the later ones of the array (not
    the predecessor), and raises `SegmentGuardStop` so the job never ends as
    completed. When how the predecessor ended cannot be told (no record of its
    submission, squeue has forgotten it, sacct lags), the guard stops; `--resume`
    recovers a chain stopped this way.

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
        If the predecessor did not complete.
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
    status = asyncio.run(_settled_status(handle))
    if status is Status.Done:
        log.info("Predecessor %s (job %s) completed.", handle.name, job_id)
        return

    # A Submitted or Running predecessor may be back in the queue after a requeue;
    # the change that submits chains as arrays will handle that. Until then the
    # chain stops and `--resume` recovers it.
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
