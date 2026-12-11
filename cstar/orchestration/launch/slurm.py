import typing as t

from cstar.base.log import get_logger
from cstar.execution.handler import ExecutionStatus
from cstar.execution.scheduler_job import get_slurm_batches
from cstar.orchestration.launch.common import END_LABELS, Reading, SchedulerLauncher
from cstar.orchestration.orchestration import ProcessHandle, Status
from cstar.system.scheduler import SCHEDULER_SLURM

if t.TYPE_CHECKING:
    from collections.abc import Sequence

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
    async def _query_jobs(cls, handles: "Sequence[SlurmHandle]") -> list[Reading]:
        """Ask `sacct` for the status of jobs, in one call.

        A job that `sacct` lists in a state `sacct_status_map` does not know keeps
        its saved status, with a warning.

        Parameters
        ----------
        handles : Sequence[SlurmHandle]
            The handles of the jobs.

        Returns
        -------
        list[Reading]
            One per handle, in order.
        """
        if not handles:
            return []
        batches = await get_slurm_batches([h.pid for h in handles])

        readings: list[Reading] = []
        for handle in handles:
            batch = batches.get(handle.pid.split(".")[0])
            exec_status = batch.status if batch else ExecutionStatus.UNSUBMITTED
            log.trace(f"Retrieved status `{exec_status}` for SLURM job `{handle.pid}`")
            if exec_status is ExecutionStatus.UNKNOWN:
                log.warning(
                    "SLURM reports job %s of step %r in a state C-Star does not "
                    "know; keeping its recorded status %s.",
                    handle.pid,
                    handle.name,
                    handle.status.name,
                )
                readings.append(Reading(handle.status, handle.end_label))
            else:
                readings.append(
                    Reading(
                        cls._map_status(exec_status), END_LABELS.get(exec_status, "")
                    )
                )
        return readings

    @classmethod
    def cancel_command(cls, job_id: str) -> str:
        """Return the command that cancels a SLURM job: `scancel <job_id>`."""
        return f"scancel {job_id}"

    @classmethod
    def handle_klass(cls) -> type[SlurmHandle]:
        return SlurmHandle
