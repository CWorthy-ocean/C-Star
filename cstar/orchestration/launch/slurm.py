import typing as t

from cstar.base.log import get_logger
from cstar.execution.handler import ExecutionStatus
from cstar.execution.scheduler_job import (
    SLURM_UNKNOWN_JOB_GRACE,
    get_slurm_batches,
    get_squeue_states,
    within_unknown_job_grace,
)
from cstar.orchestration.launch.common import SchedulerLauncher
from cstar.orchestration.orchestration import ProcessHandle, Status
from cstar.system.scheduler import SCHEDULER_SLURM

if t.TYPE_CHECKING:
    from collections.abc import Mapping, Sequence

    from cstar.execution.scheduler_job import SlurmBatch

log = get_logger(__name__)


class SlurmHandle(ProcessHandle):
    """Handle enabling reference to a task running in SLURM."""

    status: Status = Status.Unsubmitted
    """The current status of the task."""


class SlurmLauncher(SchedulerLauncher[SlurmHandle]):
    """A launcher that executes steps in a SLURM-enabled cluster.

    See `SchedulerLauncher` for what every scheduler launcher shares.
    """

    name: t.ClassVar[str] = "slurm"
    """Value recorded as `ProcessHandle.launcher_name` on handles this launcher creates."""

    family: t.ClassVar[str] = SCHEDULER_SLURM
    """The scheduler family this launcher submits to."""

    POST_SUBMIT_DELAY: t.ClassVar[float] = 1.0
    """Delay after a submission to ensure status for a SLURM job can be queried."""

    exec_runner: t.ClassVar[bool] = True
    """SLURM signals only the batch script's process on `scancel` and at the
    walltime (seen on Perlmutter, proctrack/cgroup), then kills the rest."""

    @classmethod
    async def _completed_job_ids(cls, dependencies: list[SlurmHandle]) -> set[str]:
        """Return the ids of the dependency jobs that completed.

        The dependencies `_query_jobs` reads as Done (see `_status_of`).

        Parameters
        ----------
        dependencies : list[SlurmHandle]
            The dependency handles for a step about to be submitted.

        Returns
        -------
        set[str]
        """
        statuses = await cls._query_jobs(dependencies)
        return {
            d.pid
            for d, s in zip(dependencies, statuses, strict=True)
            if s is Status.Done
        }

    @staticmethod
    def _map_status(status: ExecutionStatus) -> Status:
        """Map SLURM execution status to CSTAR status.

        Parameters
        ----------
        status : ExecutionStatus
            The raw SLURM status.

        Returns
        -------
        Status
            The C-Star status.
        """
        match status:
            case ExecutionStatus.PENDING:
                return Status.Submitted
            case ExecutionStatus.ENDING:
                return Status.Ending
            case ExecutionStatus.RUNNING | ExecutionStatus.HELD:
                return Status.Running
            case ExecutionStatus.COMPLETED:
                return Status.Done
            case ExecutionStatus.CANCELLED | ExecutionStatus.TIMEOUT:
                return Status.Cancelled
            case ExecutionStatus.FAILED:
                return Status.Failed
            case _:
                return Status.Unsubmitted

    @classmethod
    def _mapped_or_saved(
        cls,
        handle: SlurmHandle,
        exec_status: ExecutionStatus,
        *,
        at_least: Status = Status.Unsubmitted,
    ) -> Status:
        """Map a state SLURM reported (from `squeue` or `sacct`).

        A state `sacct_status_map` lacks keeps the saved status, raised to
        `at_least`, with a warning.
        """
        log.trace(f"Retrieved status `{exec_status}` for SLURM job `{handle.pid}`")
        if exec_status is ExecutionStatus.UNKNOWN:
            status = max(handle.status, at_least)
            log.warning(
                "SLURM reports job %s of step %r in a state C-Star does not "
                "know; reading it as %s.",
                handle.pid,
                handle.name,
                status.name,
            )
            return status
        return cls._map_status(exec_status)

    @classmethod
    def _status_of(
        cls,
        handle: SlurmHandle,
        live: "Mapping[str, ExecutionStatus] | None",
        batch: "SlurmBatch | None",
    ) -> Status:
        """Read a job's C-Star status from what `squeue` and `sacct` reported for it.

        `squeue` lists a job the controller holds, from submission until shortly
        after it ends; `sacct` lags behind a busy controller and may not list a job
        yet. The first rule that applies wins:

        1. `squeue` lists the job: its state.
        2. `sacct` lists a terminal state: that state.
        3. The step's own record of this submission holds an outcome: that outcome.
        4. The handle was saved in a terminal status, such as an accepted cancel:
           that status.
        5. `sacct` lists a state that is not terminal: that state.
        6. `squeue` failed (`live` is `None`) and the job was submitted less than
           `SLURM_UNKNOWN_JOB_GRACE` ago: its saved status, at least `Submitted`.
           When `squeue` answered and does not list the job, the controller no
           longer holds it, so it has ended and no grace applies; only when
           `squeue` could not be asked may `sacct`'s lag hide a live job.
        7. Otherwise `Unsubmitted`.

        A state `sacct_status_map` lacks keeps the saved status, with a warning; in
        rule 1 at least `Submitted`, since the controller holds the job. Not in
        rule 5, where the job has ended or `squeue` failed: an ended job's `sacct`
        row does not change, so a floor would keep it in progress for good. The rules take `squeue` to be the
        controller's live view: one that left out a live job (a caching wrapper, or
        a `squeue` that reaches another cluster) would hide it, as `sacct` alone
        would.

        Parameters
        ----------
        handle : SlurmHandle
            The handle of the job.
        live : Mapping[str, ExecutionStatus] | None
            The jobs `squeue` listed, by job id; `None` when `squeue` failed.
        batch : SlurmBatch | None
            What `sacct` lists for the job.

        Returns
        -------
        Status
        """
        listed = None if live is None else live.get(handle.pid.split(".")[0])
        if listed is not None:
            # the controller holds the job, so it was submitted
            return cls._mapped_or_saved(handle, listed, at_least=Status.Submitted)

        if batch is not None and ExecutionStatus.is_terminal(batch.status):
            return cls._map_status(batch.status)

        if (recorded := cls._recorded_outcome(handle)) is not None:
            return recorded

        if Status.is_terminal(handle.status):
            return handle.status

        if batch is not None:
            return cls._mapped_or_saved(handle, batch.status)

        if live is None and within_unknown_job_grace(
            handle.submitted_at, SLURM_UNKNOWN_JOB_GRACE
        ):
            log.debug(
                "SLURM cannot be asked about job %s of step %r and sacct does not "
                "list it yet, submitted at %s.",
                handle.pid,
                handle.name,
                handle.submitted_at,
            )
            return max(handle.status, Status.Submitted)

        # the job has ended and nothing says how yet (sacct lags, or its accounting
        # is gone): not Cancelled, which `resolve_prior_attempt` would clobber
        return Status.Unsubmitted

    @classmethod
    async def _query_jobs(cls, handles: "Sequence[SlurmHandle]") -> list[Status]:
        """Ask `squeue` and `sacct` for the status of jobs, in two calls at most.

        `squeue` is asked about every job, in one call. `sacct` is asked, in one
        call, about the jobs `squeue` did not list, or about all of them if
        `squeue` failed, with a warning. See `_status_of` for how the answers
        combine with the step record and the saved status.

        Parameters
        ----------
        handles : Sequence[SlurmHandle]
            The handles of the jobs.

        Returns
        -------
        list[Status]
            One per handle, in order.
        """
        if not handles:
            return []
        pids = [h.pid for h in handles]
        live: Mapping[str, ExecutionStatus] | None
        try:
            live = await get_squeue_states(pids)
        except RuntimeError as ex:
            log.warning(
                "squeue failed; reading SLURM job statuses from sacct alone: %s", ex
            )
            live = None

        unlisted = [
            pid for pid in pids if live is None or pid.split(".")[0] not in live
        ]
        batches = await get_slurm_batches(unlisted) if unlisted else {}

        return [
            cls._status_of(h, live, batches.get(h.pid.split(".")[0])) for h in handles
        ]

    @classmethod
    def cancel_command(cls, job_id: str) -> str:
        """Return the command that cancels a SLURM job: `scancel <job_id>`."""
        return f"scancel {job_id}"

    @classmethod
    def handle_klass(cls) -> type[SlurmHandle]:
        return SlurmHandle
