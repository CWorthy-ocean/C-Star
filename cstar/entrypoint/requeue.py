"""Tell a step that SLURM requeued after staging from a step that starts over.

When SLURM requeues a job (a node failure with `JobRequeue=1`, or an array's
`--requeue`) it reruns the job script as written, so `cstar blueprint run` sees the
same flags as the first time. For a step that already staged its working
directory, that either stops on its own directory ("not empty, re-run with
`--clobber`") or, with `--clobber`, deletes the attempt's output. This module
decides what the rerun does instead.

Two gaps remain. A requeue during staging (marker `started`, not `staged`) keeps
the flags as given, so a ucla_roms step stops on its non-empty directory and needs
a manual rerun with `--clobber`; C-Star does not clear a directory on its own
guess. Under the local launcher inside a requeued SLURM allocation every step
records the allocation's job id, so a step rerun there with a deliberate
`--clobber` could be resumed instead.
"""

import enum
import typing as t

from cstar.base.log import get_logger
from cstar.system.scheduler import slurm_job_id

if t.TYPE_CHECKING:
    from collections.abc import Mapping

    from cstar.orchestration.manifest import StepProgress

log = get_logger(__name__)

ENV_SLURM_RESTART_COUNT: t.Final[str] = "SLURM_RESTART_COUNT"
"""SLURM's count of the requeues of the job; set in requeued jobs and tasks."""


def restart_count(environ: "Mapping[str, str]") -> int:
    """Read how many times SLURM has requeued this job.

    Returns
    -------
    int
        `SLURM_RESTART_COUNT`; 0 when it is unset or not a number.
    """
    try:
        return int(environ.get(ENV_SLURM_RESTART_COUNT, "0"))
    except ValueError:
        return 0


class RequeueAction(enum.Enum):
    """What a requeued rerun of a step does."""

    UNCHANGED = "unchanged"
    """Not a requeue of a staged step: run with the flags given."""

    RESUME = "resume"
    """Drop `--clobber` and resume from the staged working directory."""

    REFUSE = "refuse"
    """The step cannot resume and must not clobber its own output: stop."""


def requeue_action(
    environ: "Mapping[str, str]",
    progress: "StepProgress | None",
    *,
    resumable: bool,
) -> RequeueAction:
    """Decide how a step that may have been requeued by SLURM proceeds.

    The rerun resumes only when SLURM says this job was requeued, the step's
    marker says it staged, and the marker was written by this very job: a marker of
    an earlier attempt (another job id), or none, or one from before staging (a task
    the segment guard requeued never staged) leaves the flags as given.

    Parameters
    ----------
    environ : Mapping[str, str]
        The process's environment variables.
    progress : StepProgress or None
        The step's progress marker, or None when it has none.
    resumable : bool
        Whether the step's application supports `--resume`.

    Returns
    -------
    RequeueAction
        What to do; `UNCHANGED` outside a requeue of this job's own staged step.
    """
    if restart_count(environ) <= 0 or progress is None or progress.phase != "staged":
        return RequeueAction.UNCHANGED
    job_id = slurm_job_id(environ)
    recorded = progress.execution.job_id
    # compared as `record_is_of_submission` does, on the part before the first `.`
    if not job_id or recorded.split(".", 1)[0] != job_id.split(".", 1)[0]:
        return RequeueAction.UNCHANGED
    return RequeueAction.RESUME if resumable else RequeueAction.REFUSE
