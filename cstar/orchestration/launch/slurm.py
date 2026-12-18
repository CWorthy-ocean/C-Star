import shlex
import typing as t

from cstar.base.exceptions import CstarExpectationFailed
from cstar.base.log import get_logger
from cstar.base.utils import _run_cmd
from cstar.entrypoint.utils import ARG_AFTER_JOB, ARG_AFTER_STEP_DIR
from cstar.execution.handler import ExecutionStatus
from cstar.execution.scheduler_job import (
    SLURM_UNKNOWN_JOB_GRACE,
    get_slurm_batches,
    get_squeue_states,
    within_unknown_job_grace,
)
from cstar.orchestration.chains import split_reused
from cstar.orchestration.launch.common import (
    SchedulerLauncher,
    keeps_prior_result,
    stranded_message,
    warn_of_clobbered_output,
)
from cstar.orchestration.orchestration import ProcessHandle, Status, Task
from cstar.system.scheduler import SCHEDULER_SLURM, array_task_ids, parse_walltime

if t.TYPE_CHECKING:
    from collections.abc import Mapping, Sequence

    from cstar.execution.scheduler_job import SlurmBatch
    from cstar.orchestration.orchestration import LiveStep

log = get_logger(__name__)

PREDECESSOR_TASK: t.Final[str] = '"${SLURM_ARRAY_JOB_ID}_$((SLURM_ARRAY_TASK_ID-1))"'
"""Shell text that names the array task before the one running it.

Written into a segment's command unquoted, so the job script's shell expands it.
"""


def _longest_walltime(walltimes: "Sequence[str]") -> str:
    """Return the largest of several walltimes; empty (the queue's maximum) if any is.

    An empty walltime asks for the queue's maximum, which no other walltime exceeds.
    """
    if not all(walltimes):
        return ""
    return max(walltimes, key=parse_walltime)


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

    submits_chains: t.ClassVar[bool] = True
    """A chain is submitted as one throttled job array (see `launch_chain`)."""

    POST_SUBMIT_DELAY: t.ClassVar[float] = 1.0
    """Delay after a submission to ensure status for a SLURM job can be queried."""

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
        """Return the command that cancels a SLURM job: `scancel <job_id>`.

        The id is shell-quoted, so an array range such as `123_[5-9]` is not
        glob-expanded; a plain id is unchanged.
        """
        return f"scancel {shlex.quote(job_id)}"

    @classmethod
    def time_limit_command(cls, job_ids: str, walltime: str) -> str:
        """Return the command that sets the time limit of pending SLURM jobs.

        The ids are shell-quoted, so an array range such as `123_[1-2]` is not
        glob-expanded; a plain id is unchanged.
        """
        return f"scontrol update JobId={shlex.quote(job_ids)} TimeLimit={walltime}"

    @classmethod
    def handle_klass(cls) -> type[SlurmHandle]:
        return SlurmHandle

    @classmethod
    async def launch_chain(
        cls,
        steps: "Sequence[LiveStep]",
        dependencies: list[SlurmHandle],
        *,
        run_uuid: str,
    ) -> list[Task[SlurmHandle]]:
        """Launch the segments of a chain as one throttled SLURM job array.

        Each segment keeps its own script and log. The array's task `k` runs
        segment `k`, one at a time (`%1`), so a task that waits in the queue
        gains age, which a job held back by `afterok` does not. Every segment
        after the first one submitted checks its predecessor when it starts (see
        `cstar.entrypoint.segment_guard`).

        On a resume the leading segments that finished are reused (their prior
        handles), and only the rest is submitted, keeping its task numbers. A
        segment that finished after one that must run again is never rerun by
        itself: the earlier segment's outputs would no longer match it.

        Parameters
        ----------
        steps : Sequence[LiveStep]
            The segments of the chain, in order.
        dependencies : list[SlurmHandle]
            The handles the chain's head waits on.
        run_uuid : str
            The uuid of the run's manifest; see `Launcher.launch`.

        Returns
        -------
        list[Task[SlurmHandle]]
            One task per segment, in chain order: those reused, then those
            submitted, whose handles name their array task (`<array>_<k>`).

        Raises
        ------
        CstarExpectationFailed
            If a segment's prior attempt is still queued or running, or a
            segment that finished must run again because an earlier one does.
        """
        head = steps[0]
        priors = [await cls._load_prior(step, run_uuid) for step in steps]
        for step, (_, status) in zip(steps, priors, strict=True):
            if Status.is_in_progress(status):
                msg = (
                    f"Segment {step.name!r} of chain {head.name!r} is still "
                    f"{status.name} in the queue or running; wait for it to end "
                    "or run `cstar run cancel`, then resume."
                )
                raise CstarExpectationFailed(msg)

        tasks: list[Task[SlurmHandle]] = []
        for step, (prior, status) in zip(steps, priors, strict=True):
            if prior is None:
                break
            waits_on = dependencies if not tasks else [tasks[-1].handle]
            reuse, _ = cls._resolve_prior(step, prior, status, waits_on)
            if not reuse:
                break
            prior.status = status
            tasks.append(Task(step=step, handle=prior))

        skipped = len(tasks)
        if skipped == len(steps):
            return tasks

        # the first segment to submit was resolved above; the rest are resolved
        # here, after refusing any that finished, before anything is written.
        # These refusals are backstops for the pre-launch check
        # (`refuse_chain_problems`), which makes the same decision
        _, stranded = split_reused(
            [step.name for step in steps],
            [
                keeps_prior_result(
                    status,
                    clobber=step.clobber,
                    prior_pre_run=bool(prior and prior.pre_run),
                    pre_run=step.pre_run,
                )
                for step, (prior, status) in zip(steps, priors, strict=True)
            ],
        )
        if stranded:
            raise CstarExpectationFailed(stranded_message(head.name, stranded[0]))
        later = list(zip(steps, priors, strict=True))[skipped + 1 :]
        for step, (prior, status) in later:
            if prior is not None:
                cls._resolve_prior(step, prior, status, [])

        tail = list(steps[skipped:])
        after = dependencies if not tasks else [tasks[-1].handle]
        after = await cls._prune_completed_dependencies(after)

        run_id = ""
        computes = []
        for i, step in enumerate(tail):
            prior = priors[skipped + i][0]
            run_id = cls._begin_attempt_log(
                step,
                after_pre_run=bool(prior and prior.pre_run and not step.pre_run),
            )
            suffix = ""
            if i > 0:
                suffix = (
                    f" {ARG_AFTER_JOB} {PREDECESSOR_TASK} {ARG_AFTER_STEP_DIR} "
                    f"{shlex.quote(tail[i - 1].working_dir.as_posix())}"
                )
            cls.adapt_step(step, [], command_suffix=suffix).save_script()
            computes.append(cls._get_compute_spec(step))

        walltimes = [c.max_walltime for c in computes]
        first = tail[0]
        logs_dir = first.fsm.logs_dir
        first_task = skipped + 1
        job = cls._create_job(
            computes[0],
            commands=cls._dispatch(tail, first_task, logs_dir.as_posix()),
            script_path=first.working_dir / "array.sh",
            job_name=head.safe_name,
            output_file=logs_dir / "array-%A_%a.out",
            walltime=_longest_walltime(walltimes),
            depends_on=[d.pid for d in after],
            array=f"{first_task}-{len(steps)}%1",
        )
        array_id, submitted_at = await cls._submit_job(job, f"chain `{head.name}`")
        cls._lower_time_limits(array_id, first_task, walltimes, job.walltime or "")

        for k, step in enumerate(tail, start=first_task):
            handle = cls._new_handle(step, f"{array_id}_{k}", run_id, submitted_at)
            warn_of_clobbered_output(step, handle, cls.cancel_command(handle.pid))
            tasks.append(Task(step=step, handle=handle))
        return tasks

    @classmethod
    def _lower_time_limits(
        cls,
        array_id: str,
        first_task: int,
        walltimes: "Sequence[str]",
        array_walltime: str,
    ) -> None:
        """Lower each array task whose own walltime is shorter than the array's.

        The array is submitted with the longest walltime of its segments, and a
        short segment should not hold that limit (a long limit is harder to
        backfill). Consecutive tasks with the same walltime share one command. A
        task that starts before its update keeps the longer limit, which is
        harmless, and a failed update leaves the array's limit: it only warns.

        Parameters
        ----------
        array_id : str
            The id `sbatch` gave the array.
        first_task : int
            The task number of the first walltime.
        walltimes : Sequence[str]
            The walltime of each submitted segment, in task order; empty is the
            queue's maximum, which is never lowered.
        array_walltime : str
            The walltime the array was submitted with, as `sbatch` got it (the
            queue's maximum when none was asked for).
        """
        if not array_walltime:
            return
        limit = parse_walltime(array_walltime)
        groups: list[tuple[str, int, int]] = []  # walltime, first task, last task
        for k, walltime in enumerate(walltimes, start=first_task):
            if not walltime or parse_walltime(walltime) >= limit:
                continue
            if groups and groups[-1][0] == walltime and groups[-1][2] == k - 1:
                groups[-1] = (walltime, groups[-1][1], k)
            else:
                groups.append((walltime, k, k))

        for walltime, a, b in groups:
            ids = array_task_ids(array_id, a, b)
            try:
                _run_cmd(
                    cls.time_limit_command(ids, walltime),
                    raise_on_error=True,
                    msg_err="Non-zero exit code when lowering a task's time limit.",
                )
            except RuntimeError as exc:
                log.warning(
                    "Unable to lower the time limit of array task(s) %s to %s; "
                    "they keep the array's longer limit: %s",
                    ids,
                    walltime,
                    " ".join(str(exc).split()),
                )

    @staticmethod
    def _dispatch(tail: "Sequence[LiveStep]", first_task: int, logs_dir: str) -> str:
        """Compose the job script body that runs the segment an array task stands for.

        Each segment's own script appends to its log, which already holds the
        attempt's header. The task ends with the segment script's exit code.
        """
        slurm_log = (
            f'"SLURM\'s own messages for this task: "{shlex.quote(logs_dir)}'
            '"/array-${SLURM_ARRAY_JOB_ID}_${SLURM_ARRAY_TASK_ID}.out"'
        )
        lines = ['case "$SLURM_ARRAY_TASK_ID" in']
        for k, step in enumerate(tail, start=first_task):
            log_file = shlex.quote(step.log_path.as_posix())
            script = shlex.quote(step.script_path.as_posix())
            lines += [
                f"{k})",
                f"  echo {slurm_log} >> {log_file}",
                f"  bash {script} >> {log_file} 2>&1",
                "  ;;",
            ]
        lines += [
            "*)",
            '  echo "array task $SLURM_ARRAY_TASK_ID is not a segment of this chain" >&2',
            "  exit 1",
            "  ;;",
            "esac",
        ]
        return "\n".join(lines)
