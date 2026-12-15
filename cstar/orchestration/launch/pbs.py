"""The PBS launcher: each step is a PBS Pro job, chained by `afterok` dependencies.

Unverified: written from PBS Pro's documentation and the OpenPBS source, and
tested only against best-guess `qsub`/`qstat` output. No job has been submitted
through it on a PBS machine (NCAR's Derecho is the only bundled PBS system).
"""

import typing as t

from cstar.base.log import get_logger
from cstar.execution.handler import ExecutionStatus
from cstar.execution.scheduler_job import (
    PBSJobInfo,
    get_pbs_jobs,
    within_unknown_job_grace,
)
from cstar.orchestration.launch.common import SchedulerLauncher
from cstar.orchestration.orchestration import ProcessHandle, Status
from cstar.system.scheduler import SCHEDULER_PBS

if t.TYPE_CHECKING:
    from collections.abc import Sequence

log = get_logger(__name__)

QSTAT_CHUNK: t.Final[int] = 100
"""The most job ids one `qstat` is asked about, to stay under argument limits."""


class PBSHandle(ProcessHandle):
    """Handle enabling reference to a task running as a PBS job."""

    status: Status = Status.Unsubmitted
    """The current status of the task."""


class PBSLauncher(SchedulerLauncher[PBSHandle]):
    """A launcher that submits steps as jobs to a PBS Pro scheduler.

    See `SchedulerLauncher` for what every scheduler launcher shares. A PBS server
    keeps a finished job for `job_history_duration` (72 hours on NCAR's Derecho),
    then forgets it; the status of such a job comes from the step's own record.
    """

    name: t.ClassVar[str] = "pbs"
    """Value recorded as `ProcessHandle.launcher_name` on handles this launcher creates."""

    family: t.ClassVar[str] = SCHEDULER_PBS
    """The scheduler family this launcher submits to."""

    @staticmethod
    def _map_status(status: ExecutionStatus) -> Status | None:
        """Map a PBS job's execution status to its C-Star status.

        A held job has not started: on PBS a job waiting on its `afterok`
        dependencies is held, so it is `Submitted`, as a SLURM job waiting on its
        dependencies is. An exiting job (`E`) is `Ending`, not `Running`: PBS
        refuses to `qdel` it (`Request invalid for state of job`), and
        `end_attempt` waits for such a job to end rather than report a refusal.

        Parameters
        ----------
        status : ExecutionStatus
            The job's execution status (see `pbs_status_map`).

        Returns
        -------
        Status or None
            The C-Star status; `None` for `UNKNOWN` (the server did not say) or a
            status this mapping does not know, which `_status_of` never reads as
            unsubmitted.
        """
        match status:
            case ExecutionStatus.PENDING | ExecutionStatus.HELD:
                return Status.Submitted
            case ExecutionStatus.RUNNING:
                return Status.Running
            case ExecutionStatus.ENDING:
                return Status.Ending
            case ExecutionStatus.COMPLETED:
                return Status.Done
            case ExecutionStatus.CANCELLED | ExecutionStatus.TIMEOUT:
                return Status.Cancelled
            case ExecutionStatus.FAILED:
                return Status.Failed
            case ExecutionStatus.UNSUBMITTED:
                return Status.Unsubmitted
            case _:
                return None

    @classmethod
    def _status_of_forgotten(cls, handle: PBSHandle) -> Status:
        """Read the status of a job the PBS server no longer reports.

        PBS forgets only jobs that have ended. A status recorded once the job
        ended is kept. Otherwise the job ended where C-Star did not see it, and
        the step's own record says how, when it is the record of this job.
        Without one, a job submitted less than `PBS_UNKNOWN_JOB_GRACE` ago has
        not been seen yet by a lagging `qstat` (NCAR's caching one), and keeps
        its recorded status, at least `Submitted`. Any other job ended before the
        step could write its record (deleted while queued, removed when a
        dependency failed, killed), and it reads as `Cancelled`.

        Parameters
        ----------
        handle : PBSHandle
            The handle of the forgotten job.

        Returns
        -------
        Status
        """
        if Status.is_terminal(handle.status):
            return handle.status

        report = cls.step_report(handle)
        if report is not None and report.record is not None:
            record = report.record
            outcome = ExecutionStatus.__members__.get(record.outcome.upper())
            if outcome is not None and ExecutionStatus.is_terminal(outcome):
                if (status := cls._map_status(outcome)) is not None:
                    return status

        if within_unknown_job_grace(handle.submitted_at):
            log.debug(
                "qstat does not know job %s of step %r yet, submitted at %s.",
                handle.pid,
                handle.name,
                handle.submitted_at,
            )
            return max(handle.status, Status.Submitted)

        log.warning(
            "PBS no longer reports job %s of step %r, which has ended, and the step "
            "left no record of its outcome; reporting it Cancelled.",
            handle.pid,
            handle.name,
        )
        return Status.Cancelled

    @classmethod
    def _status_of(cls, handle: PBSHandle, info: PBSJobInfo) -> Status:
        """Read a job's C-Star status from what PBS reported for it.

        Parameters
        ----------
        handle : PBSHandle
            The handle of the job.
        info : PBSJobInfo
            What PBS reported for the job.

        Returns
        -------
        Status
        """
        if info.forgotten:
            return cls._status_of_forgotten(handle)
        if (status := cls._map_status(info.status)) is None:
            # a state missing from `pbs_status_map`: never read as unsubmitted,
            # which would submit a step that may still run
            log.warning(
                "PBS reports job %s of step %r in state %r, which C-Star does not "
                "know; keeping its recorded status %s.",
                handle.pid,
                handle.name,
                info.job_state,
                handle.status.name,
            )
            return handle.status
        return status

    @classmethod
    async def _query_jobs(cls, handles: "Sequence[PBSHandle]") -> list[Status]:
        """Ask PBS for the status of jobs, with one `qstat` per `QSTAT_CHUNK` of them.

        Parameters
        ----------
        handles : Sequence[PBSHandle]
            The handles of the jobs.

        Returns
        -------
        list[Status]
            One per handle, in order.
        """
        infos: dict[str, PBSJobInfo] = {}
        for i in range(0, len(handles), QSTAT_CHUNK):
            infos |= await get_pbs_jobs([h.pid for h in handles[i : i + QSTAT_CHUNK]])
        return [cls._status_of(h, infos[h.pid]) for h in handles]

    @classmethod
    async def _completed_job_ids(cls, dependencies: list[PBSHandle]) -> set[str]:
        """Return the ids of the dependency jobs that completed successfully.

        One `qstat` call asks about every dependency.

        Parameters
        ----------
        dependencies : list[PBSHandle]
            The dependency handles for a step about to be submitted.

        Returns
        -------
        set[str]
        """
        jobs = await get_pbs_jobs([d.pid for d in dependencies])
        return {
            d.pid for d in dependencies if cls._status_of(d, jobs[d.pid]) is Status.Done
        }

    @classmethod
    def cancel_command(cls, job_id: str) -> str:
        """Return the command that cancels a PBS job: `qdel <job_id>`."""
        return f"qdel {job_id}"

    @classmethod
    def handle_klass(cls) -> type[PBSHandle]:
        return PBSHandle
