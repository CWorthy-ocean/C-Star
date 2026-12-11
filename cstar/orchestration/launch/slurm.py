import typing as t

from cstar.base.log import get_logger
from cstar.execution.handler import ExecutionStatus
from cstar.execution.scheduler_job import get_slurm_batch, get_slurm_batches
from cstar.orchestration.launch.common import SchedulerLauncher
from cstar.orchestration.orchestration import ProcessHandle, Status
from cstar.system.scheduler import SCHEDULER_SLURM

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

    @classmethod
    async def _completed_job_ids(cls, dependencies: list[SlurmHandle]) -> set[str]:
        """Return the ids of the dependency jobs `sacct` reports completed.

        Parameters
        ----------
        dependencies : list[SlurmHandle]
            The dependency handles for a step about to be submitted.

        Returns
        -------
        set[str]
        """
        batch_map = await get_slurm_batches([d.pid for d in dependencies])
        return {
            k for k, v in batch_map.items() if v.status == ExecutionStatus.COMPLETED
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
            case (
                ExecutionStatus.RUNNING | ExecutionStatus.ENDING | ExecutionStatus.HELD
            ):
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
    async def _query_job(cls, handle: SlurmHandle) -> Status:
        """Ask `sacct` for the status of a job.

        Parameters
        ----------
        handle : SlurmHandle
            The handle of the job.

        Returns
        -------
        Status
        """
        batch = await get_slurm_batch(handle.pid)
        exec_status = batch.status

        msg = f"Retrieved status `{exec_status}` for SLURM job `{handle.pid}`"
        log.trace(msg)

        return cls._map_status(exec_status)

    @classmethod
    def cancel_command(cls, job_id: str) -> str:
        """Return the command that cancels a SLURM job: `scancel <job_id>`."""
        return f"scancel {job_id}"

    @classmethod
    def handle_klass(cls) -> type[SlurmHandle]:
        return SlurmHandle
