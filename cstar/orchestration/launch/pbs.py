"""The PBS launcher: each step is a PBS Pro job, chained by `afterok` dependencies.

Unverified: written from PBS Pro's documentation and the OpenPBS source, and
tested only against best-guess `qsub`/`qstat` output. No job has been submitted
through it on a PBS machine (NCAR's Derecho is the only bundled PBS system).
"""

import typing as t
from pathlib import Path

from pydantic import Field

from cstar.base.exceptions import CstarError
from cstar.base.log import get_logger
from cstar.execution.handler import ExecutionStatus
from cstar.execution.scheduler_job import PBSJobInfo, get_pbs_jobs
from cstar.orchestration.launch.common import SchedulerLauncher
from cstar.orchestration.manifest import read_step_record, record_is_of_submission
from cstar.orchestration.orchestration import ProcessHandle, Status
from cstar.system.scheduler import SCHEDULER_PBS

if t.TYPE_CHECKING:
    from datetime import datetime

    from cstar.orchestration.orchestration import LiveStep

log = get_logger(__name__)


class PBSHandle(ProcessHandle):
    """Handle enabling reference to a task running as a PBS job."""

    status: Status = Status.Unsubmitted
    """The current status of the task."""

    step_dir: str = Field(default="")
    """The step's working directory, where its job writes the step record.

    Read when PBS has forgotten the job (see `PBSLauncher._status_of_forgotten`).
    """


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

    @classmethod
    def _new_handle(
        cls,
        step: "LiveStep",
        job_id: str,
        run_id: str,
        submitted_at: "datetime",
    ) -> PBSHandle:
        """Create the handle of a job just submitted, with the step's directory."""
        handle = super()._new_handle(step, job_id, run_id, submitted_at)
        handle.step_dir = step.working_dir.as_posix()
        return handle

    @staticmethod
    def _map_status(status: ExecutionStatus) -> Status | None:
        """Map a PBS job's execution status to its C-Star status.

        A held job has not started: on PBS a job waiting on its `afterok`
        dependencies is held, so it is `Submitted`, as a SLURM job waiting on its
        dependencies is.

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
            case ExecutionStatus.RUNNING | ExecutionStatus.ENDING:
                return Status.Running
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
        the step's own record says how, when it is the record of this job;
        without one the job ended before the step could write it (deleted while
        queued, removed when a dependency failed, killed), and it reads as
        `Cancelled`.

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

        record = None
        if handle.step_dir:
            try:
                record = read_step_record(Path(handle.step_dir), tolerant=True)
            except (CstarError, OSError) as ex:
                log.debug("Cannot read the record of step %r: %s", handle.name, ex)

        if record is not None and record_is_of_submission(
            record,
            launcher=cls.name,
            job_id=handle.pid,
            submitted_at=handle.submitted_at,
        ):
            outcome = ExecutionStatus.__members__.get(record.outcome.upper())
            if outcome is not None and ExecutionStatus.is_terminal(outcome):
                if (status := cls._map_status(outcome)) is not None:
                    return status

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
    async def _query_job(cls, handle: PBSHandle) -> Status:
        """Ask PBS for the status of a job.

        Parameters
        ----------
        handle : PBSHandle
            The handle of the job.

        Returns
        -------
        Status
        """
        info = (await get_pbs_jobs([handle.pid]))[handle.pid]
        log.trace(f"Retrieved status `{info.status}` for PBS job `{handle.pid}`")
        return cls._status_of(handle, info)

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
