"""Logic shared by every launcher, and the base class of the scheduler launchers.

Every launcher (`LocalLauncher` and the scheduler launchers) reloads a step's
persisted sentinel handle when re-entering a run (`workplan submit --run-id`),
decides whether to reuse it or resubmit, cancels it when it is replaced while
still in progress, and, on resubmission, rotates the prior log out of the way
and annotates the fresh one. Centralizing that decision and the log wording here
keeps the launchers in lockstep and gives the logic a single owner and test
surface.

`SchedulerLauncher` holds what the launchers that submit batch jobs share
(`SlurmLauncher`, `PBSLauncher`); each names its scheduler and says how to ask
it about jobs and how to cancel one.
"""

import asyncio
import logging
import os
import time
import typing as t
from collections.abc import Mapping
from contextlib import contextmanager
from pathlib import Path

from cstar.applications.core import get_application
from cstar.base.adapter import CstarAdaptationError
from cstar.base.env import ENV_CSTAR_RUNID, get_env_item
from cstar.base.exceptions import CstarError, CstarExpectationFailed
from cstar.base.log import get_logger
from cstar.base.utils import _run_cmd, utc_now
from cstar.entrypoint.utils import ARG_CLOBBER, ARG_PRE_RUN, ARG_RESUME
from cstar.execution.file_system import rotate_file
from cstar.execution.handler import ExecutionStatus
from cstar.execution.scheduler_job import (
    SchedulerJob,
    create_scheduler_job,
    resolve_queue_name,
)
from cstar.orchestration.adapter import StepToRunRequestAdapter
from cstar.orchestration.compute_environment import (
    ATTEMPT_COMPUTE_KEYS,
    ATTEMPT_GPU_SETTING_ENV,
    ATTEMPT_SETTING_ENV,
    SchedulerComputeAdapter,
    SchedulerComputeSpec,
)
from cstar.orchestration.models import KEY_CLOBBER, KEY_RESUME, KEY_SCHEDULER
from cstar.orchestration.orchestration import (
    Launcher,
    RunRequestCommandFormatter,
    Status,
    Task,
)
from cstar.orchestration.state import StateRepository
from cstar.orchestration.utils import (
    ENV_CSTAR_SCHEDULER_ACCOUNT,
    ENV_CSTAR_SCHEDULER_GPU_ACCOUNT,
    ENV_CSTAR_SCHEDULER_GPU_QUEUE,
    ENV_CSTAR_SCHEDULER_MAX_WALLTIME,
    ENV_CSTAR_SCHEDULER_QUEUE,
)
from cstar.system.manager import get_sysmgr

if t.TYPE_CHECKING:
    from collections.abc import Iterator, Sequence
    from datetime import datetime

    from cstar.orchestration.models import KeyValueStore, Step, Workplan
    from cstar.orchestration.orchestration import LiveStep, ProcessHandle

log = get_logger(__name__)

_THandle = t.TypeVar("_THandle", bound="ProcessHandle")

CANCEL_TIMEOUT: t.Final[float] = 90.0
"""Seconds a cancelled prior attempt is given to end before its step is refused."""
CANCEL_POLL_DELAY: t.Final[float] = 2.0
"""Seconds between the status checks made while a cancelled prior attempt ends."""


def is_foreign_handle(handle: "ProcessHandle", launcher_name: str) -> bool:
    """Report whether a handle was created by a launcher other than `launcher_name`.

    A foreign handle cannot be queried by the calling launcher (a local pid is
    no SLURM job id, and vice versa), so only its persisted status is usable.
    An empty `launcher_name` on the handle means it was written before names
    were recorded; it is treated as the caller's own for backward compatibility.

    Parameters
    ----------
    handle : ProcessHandle
        The handle read from a persisted sentinel.
    launcher_name : str
        The name of the launcher asking.

    Returns
    -------
    bool
    """
    return bool(handle.launcher_name) and handle.launcher_name != launcher_name


def foreign_location(handle: "ProcessHandle", launcher_name: str) -> str:
    """Describe where an attempt runs when another launcher created it.

    Parameters
    ----------
    handle : ProcessHandle
        The handle read from a persisted sentinel.
    launcher_name : str
        The name of the launcher asking.

    Returns
    -------
    str
        `under the <launcher> launcher (job <pid>)` for a foreign handle (see
        `is_foreign_handle`), which `launcher_name` can neither query nor
        cancel; `on <host> under the <launcher> launcher (job <pid>)` when
        the handle also recorded the host it ran on (a local handle does);
        empty otherwise.
    """
    if not is_foreign_handle(handle, launcher_name):
        return ""
    where = f"under the {handle.launcher_name} launcher (job {handle.pid})"
    # `host` is a field of the local launcher's handle, so it is only an extra here
    host = (handle.model_extra or {}).get("host")
    return f"on {host} {where}" if host else where


def untracked_location(handle: "ProcessHandle", launcher_name: str) -> str:
    """Describe where an attempt runs when `launcher_name` can neither query nor cancel it.

    Parameters
    ----------
    handle : ProcessHandle
        The handle read from a persisted sentinel.
    launcher_name : str
        The name of the launcher asking.

    Returns
    -------
    str
        Where the attempt runs: under another launcher (see `foreign_location`),
        or on another host (`ProcessHandle.elsewhere`); empty when the launcher
        can track it.
    """
    return foreign_location(handle, launcher_name) or handle.elsewhere


def prior_of_this_run(
    handle: "_THandle | None",
    run_uuid: str,
) -> "_THandle | None":
    """Drop a persisted prior handle that belongs to another run of the same run-id.

    Sentinels are kept by run-id, so a run started under the id of one whose
    directory was removed or moved finds that run's handles. Adopting one
    would report the step done without running it. A handle is another run's
    when it records a manifest uuid other than `run_uuid`; one recording none
    (written before the uuid was recorded, or when the manifest could not be
    written) cannot be told apart and is kept.

    Parameters
    ----------
    handle : ProcessHandle | None
        The handle read from the step's sentinel, if any.
    run_uuid : str
        The uuid of the current run's manifest; empty when it could not be written.

    Returns
    -------
    ProcessHandle | None
        `handle`, or `None` when it belongs to another run.
    """
    if handle is None or not handle.run_uuid or not run_uuid:
        return handle
    if handle.run_uuid == run_uuid:
        return handle

    log.warning(
        "Step %r has a sentinel from another run of %r (%s, not %s); "
        "launching the step again.",
        handle.name,
        handle.run_id,
        handle.run_uuid,
        run_uuid,
    )
    return None


def waits_on_replaced_dependency(
    prior: "ProcessHandle",
    dependencies: "Sequence[ProcessHandle]",
) -> bool:
    """Report whether a dependency was submitted after a step's prior attempt.

    A queued attempt waits on the jobs its dependencies had when it was
    submitted (a SLURM `afterok`, the pids a local proxy polls). A dependency
    submitted since then replaced the job it waits on, which will not succeed
    for it. A prior attempt with no recorded submission time predates every
    one that has a record; a dependency with none cannot be told and is taken
    as unchanged.

    Parameters
    ----------
    prior : ProcessHandle
        The handle read from the step's sentinel.
    dependencies : Sequence[ProcessHandle]
        The handles of the step's dependencies in this launch.

    Returns
    -------
    bool
    """
    return any(
        dep.submitted_at is not None
        and (prior.submitted_at is None or dep.submitted_at > prior.submitted_at)
        for dep in dependencies
    )


async def prior_status(
    launcher: "type[Launcher[_THandle]]", handle: _THandle
) -> Status:
    """Read the status of a step's prior handle when a launch reloads it.

    A prior handle saved with a terminal status is final for its submission: it
    is not asked about again, since a scheduler that has forgotten the job would
    read it as never having run, and its step's files are not read. Only a new
    submission replaces it. This is not `query_status`, which `end_attempt` polls
    until a cancelled job has really ended.

    Parameters
    ----------
    launcher : type[Launcher]
        The launcher that reloads the handle.
    handle : ProcessHandle
        The prior handle, read from the step's sentinel.

    Returns
    -------
    Status
    """
    if Status.is_terminal(handle.status):
        return handle.status
    return await launcher.query_status(handle)


@contextmanager
def _warnings_withheld() -> "Iterator[None]":
    """Keep log records of WARNING and below from being emitted, then restore.

    For a dry pass over work that is done again for real, whose warnings would
    otherwise be logged twice.
    """
    previous = logging.root.manager.disable
    logging.disable(max(previous, logging.WARNING))
    try:
        yield
    finally:
        logging.disable(previous)


def _clobbers_after_failure(application: str) -> bool:
    """Whether a step of `application` is clobbered when its failed attempt re-runs.

    An application that is not registered keeps the clobber, the safe default.
    """
    try:
        return get_application(application).clobber_after_failure
    except ValueError:
        return True


def keeps_prior_result(
    prior_status: Status,
    *,
    clobber: bool,
    prior_pre_run: bool,
    pre_run: bool = False,
) -> bool:
    """Whether a step's finished prior attempt stands (see `resolve_prior_attempt`).

    Parameters
    ----------
    prior_status : Status
        The status of the step's prior handle.
    clobber : bool
        Whether the step is to be run again from scratch.
    prior_pre_run : bool
        Whether the prior attempt was a pre-run, which a real run attaches to
        instead of keeping.
    pre_run : bool
        Whether this launch is itself a pre-run.

    Returns
    -------
    bool
        `True` when the step is finished and not run again.
    """
    return (
        prior_status is Status.Done
        and not clobber
        and not (prior_pre_run and not pre_run)
    )


def stranded_message(head: str, name: str) -> str:
    """Say why a chain cannot be submitted again around a finished segment.

    Parameters
    ----------
    head : str
        The chain's first step.
    name : str
        The finished segment that an earlier one would replace.

    Returns
    -------
    str
    """
    return (
        f"Segment {name!r} of chain {head!r} finished, but an earlier segment "
        "must run again and would replace its outputs. Rerun it too with "
        f"{ARG_CLOBBER}, or leave the earlier segment be."
    )


def resolve_prior_attempt(
    step: "LiveStep",
    prior_status: Status,
    *,
    prior_pre_run: bool = False,
    prior_untracked: str = "",
    replaced_dependency: bool = False,
) -> bool:
    """Decide whether a step's persisted prior handle should be reused.

    Parameters
    ----------
    step : LiveStep
        The step being (re-)launched. When the prior attempt failed and the
        step is not marked for resume, this mutates `step.workflow_overrides`
        to force a clobbered re-run, unless its application sets
        `clobber_after_failure` to `False` (or is not registered, which
        keeps the clobber); when the prior attempt was a completed
        pre-run and this launch is not, it marks the step for resume so the
        step attaches to the prepared working directory.
    prior_status : Status
        The freshly-queried status of the step's persisted prior handle.
    prior_pre_run : bool
        Whether the prior attempt ran in pre-run mode (`ProcessHandle.pre_run`).
    prior_untracked : str
        Where the prior attempt runs when this launch can neither query nor
        cancel it, so its `prior_status` is only the persisted one: under
        another launcher (see `foreign_location`), or as a local process on
        another host. Empty when this launch can track it.
    replaced_dependency : bool
        Whether a dependency was submitted after the prior attempt (see
        `waits_on_replaced_dependency`). A prior attempt still queued then
        waits on a job that no longer stands for the dependency, and is
        replaced; one already running has passed its dependencies and is not.

    Returns
    -------
    bool
        `True` when the prior handle should be adopted in place of
        submitting a new one. A prior attempt that is in progress and not
        adopted must be cancelled before the step is submitted again (see
        `cancel_prior_attempt`).

    Raises
    ------
    CstarExpectationFailed
        If the prior attempt is still in progress and this launch cannot
        adopt it. Three cases:

        - A pre-run that `prior_untracked` places where this launch can
          neither track nor stop it (a pre-run is a local process on a login
          node, and a SLURM launch cannot reach it): always, clobbered or
          not, since clobbering would queue the step beside it. The pre-run
          has to be waited for, or followed or started over with a pre-run
          launch on the host that started it.
        - A pre-run this launch tracks, when this launch is a real run
          (adopting it would report the step done without the model ever
          launching), unless the step is clobbered, which stops it.
        - Any other attempt `prior_untracked` places out of reach, unless the
          step is clobbered; that is the only way past a local run recorded on
          a host no one can reach again.
    """
    reuse: bool

    in_progress = Status.is_in_progress(prior_status)
    if in_progress and prior_pre_run and prior_untracked:
        msg = (
            f"The pre-run of step {step.name!r} is still {prior_status.name} "
            f"{prior_untracked}. Wait for it to finish, then submit again. To "
            f"follow it, or to start it over, submit with {ARG_PRE_RUN} (or "
            f"{ARG_PRE_RUN} {ARG_CLOBBER}) on the host that started it; "
            f"{ARG_CLOBBER} cannot stop it from here."
        )
        raise CstarExpectationFailed(msg)
    if in_progress and (prior_untracked or (prior_pre_run and not step.pre_run)):
        if not step.clobber:
            if prior_untracked:
                msg = (
                    f"Step {step.name!r} has an attempt still {prior_status.name} "
                    f"{prior_untracked}, which this launch cannot track; wait for "
                    f"it to finish, or re-run with {ARG_CLOBBER} to start over."
                )
            else:
                msg = (
                    f"The pre-run of step {step.name!r} is still "
                    f"{prior_status.name}. Wait for it to finish, then submit "
                    f"again; submitting with {ARG_PRE_RUN} follows it until it "
                    f"does. {ARG_CLOBBER} stops it and starts the step over."
                )
            raise CstarExpectationFailed(msg)
        reuse = False
        log.debug("Prior attempt of %r in progress; clobbering.", step.name)
    elif (
        prior_status is Status.Done
        and not step.clobber
        and not keeps_prior_result(
            prior_status,
            clobber=step.clobber,
            prior_pre_run=prior_pre_run,
            pre_run=step.pre_run,
        )
    ):
        log.debug(
            "Prior run of %r was a pre-run; attaching to its prepared working "
            "directory (%s).",
            step.name,
            ARG_RESUME,
        )
        step.workflow_overrides[KEY_RESUME] = True
        reuse = False
    elif Status.is_failure(prior_status):
        if step.resume:
            log.debug(
                "Prior run of %r in %r state; resuming in place (--resume).",
                step.name,
                prior_status.name,
            )
        elif _clobbers_after_failure(step.application):
            log.debug("Prior run of %r in fail state. Re-running.", step.name)
            step.workflow_overrides[KEY_CLOBBER] = True
        else:
            log.debug(
                "Prior run of %r in fail state. Re-running without clobber: its "
                "application reuses only complete work.",
                step.name,
            )
        reuse = False
    elif prior_status is Status.Submitted and replaced_dependency:
        log.debug(
            "Prior run of %r is queued behind a dependency submitted since; "
            "replacing it.",
            step.name,
        )
        reuse = False
    elif Status.is_terminal(prior_status) or Status.is_in_progress(prior_status):
        # re-use the result from a run that terminated successfully, or adopt
        # a job that is still queued/running instead of submitting a
        # duplicate, unless the step is configured to be clobbered
        reuse = (
            keeps_prior_result(
                prior_status,
                clobber=step.clobber,
                prior_pre_run=prior_pre_run,
                pre_run=step.pre_run,
            )
            if prior_status is Status.Done
            else not step.clobber
        )
        log.debug(
            "Prior run of %r in %r state. Re-use: %s",
            step.name,
            prior_status.name,
            reuse,
        )
    else:
        reuse = False
        log.debug(
            "Prior run of %r in %r state; treating as unsubmitted.",
            step.name,
            prior_status.name,
        )

    return reuse


class _CancelRefused(CstarExpectationFailed):
    """A cancel that was not accepted while the attempt is still in progress."""


class _CancelTimedOut(CstarExpectationFailed):
    """An accepted cancel whose attempt did not end within `CANCEL_TIMEOUT`."""


async def end_attempt(
    launcher: "type[Launcher[_THandle]]",
    step: "LiveStep",
    handle: _THandle,
) -> Status:
    """Cancel a step's attempt and wait for it to end.

    An attempt that had already ended is not an error: its status is returned.
    Nor is one that is `Ending` when its cancel is refused, as PBS refuses to
    delete an exiting job: it is waited for, and its final status returned.
    After an accepted cancel the handle's status is `Cancelled`, which keeps a
    later status read of an attempt the cancel killed from reporting it Failed.
    An attempt seen queued after its cancel was accepted, then running, is
    cancelled once more: otherwise it would be waited for until it ended on its
    own, or until `CANCEL_TIMEOUT`, and run on after the cancel.

    Parameters
    ----------
    launcher : type[Launcher]
        The launcher that created the attempt.
    step : LiveStep
        The step the attempt belongs to.
    handle : ProcessHandle
        The handle of the attempt.

    Returns
    -------
    Status
        The final status `launcher` reports for the attempt: `Cancelled` after
        an accepted cancel, or the status it ended with on its own.

    Raises
    ------
    CstarExpectationFailed
        If the cancel was refused and the attempt is still in progress and not
        ending, or the attempt was still in progress `CANCEL_TIMEOUT` seconds
        after it was cancelled.
    """
    task: Task[_THandle] = Task(step=step, handle=handle)
    accepted = (await launcher.cancel(task)).status is Status.Cancelled
    seen_queued = cancelled_again = False
    deadline = time.monotonic() + CANCEL_TIMEOUT
    while Status.is_in_progress(status := await launcher.query_status(handle)):
        log.debug(
            "Job %s of step %r is %s after its cancel (%s)",
            handle.pid,
            step.name,
            status.name,
            "accepted" if accepted else "refused",
        )
        if not accepted and status is not Status.Ending:
            msg = (
                f"Could not cancel job {handle.pid} of step {step.name!r}, which "
                f"is still {status.name}"
            )
            raise _CancelRefused(msg)
        seen_queued = seen_queued or status is Status.Submitted
        if (
            accepted
            and seen_queued
            and status is Status.Running
            and not cancelled_again
        ):
            # the scheduler accepted the cancel of a queued job, then started it
            log.warning(
                "Job %s of step %r started after its cancel was accepted; "
                "cancelling it again.",
                handle.pid,
                step.name,
            )
            cancelled_again = True
            await launcher.cancel(task)
        if time.monotonic() > deadline:
            what = "was cancelled but" if accepted else "is ending on its own and"
            msg = (
                f"Job {handle.pid} of step {step.name!r} {what} is still "
                f"{status.name} after {CANCEL_TIMEOUT:g}s"
            )
            raise _CancelTimedOut(msg)
        await asyncio.sleep(CANCEL_POLL_DELAY)
    if accepted and not Status.is_terminal(status):
        # the scheduler stopped reporting a job it accepted to cancel (a state
        # C-Star does not map, or one its accounting dropped): it was cancelled
        return Status.Cancelled
    return status


async def cancel_prior_attempt(
    launcher: "type[Launcher[_THandle]]",
    step: "LiveStep",
    handle: _THandle,
    *,
    untracked: str,
) -> None:
    """Cancel a step's prior attempt that is still in progress, before it is replaced.

    Submitting the step again without this leaves two jobs sharing its working
    directory, or a queued job that runs the step's old definition. The step is
    submitted only once the attempt has ended, so the replacement cannot clear
    the directory under it. An attempt `launcher` cannot cancel (one created by
    another launcher, as a local pid is no SLURM job id and vice versa, or a
    local process on another host; never a pre-run, which `resolve_prior_attempt`
    refuses) is named in a warning and left alone.

    Parameters
    ----------
    launcher : type[Launcher]
        The launcher replacing the attempt.
    step : LiveStep
        The step whose attempt is replaced.
    handle : ProcessHandle
        The handle of the prior attempt, read from the step's sentinel.
    untracked : str
        Where the attempt runs when `launcher` cannot cancel it (see
        `resolve_prior_attempt`); empty when it can. Required, so no caller
        cancels an attempt it cannot track by leaving it out.

    Raises
    ------
    CstarExpectationFailed
        If the attempt could not be cancelled, or did not end within
        `CANCEL_TIMEOUT` seconds of being cancelled.
    """
    if untracked:
        log.warning(
            "Step %r has an attempt still %s %s, which the %s launcher cannot "
            "cancel from here; stop it yourself, as the step is submitted again "
            "beside it.",
            step.name,
            handle.status.name,
            untracked,
            launcher.name,
        )
        return

    try:
        status = await end_attempt(launcher, step, handle)
    except _CancelRefused as exc:
        msg = f"{exc}; cancel it yourself, then submit again"
        raise CstarExpectationFailed(msg) from exc
    except _CancelTimedOut as exc:
        msg = f"{exc}; submit again once it has ended"
        raise CstarExpectationFailed(msg) from exc

    if status is Status.Cancelled:
        log.info(
            "Cancelled job %s of step %r to submit it again.", handle.pid, step.name
        )


def build_attempt_log_header(
    step_name: str,
    run_id: str,
    rotated_log: Path | None,
    *,
    resume: bool,
    after_pre_run: bool = False,
) -> str:
    """Compose the first line written to a step's log for this attempt.

    Parameters
    ----------
    step_name : str
        The name of the step being (re-)launched.
    run_id : str
        The run-id the step is executing under.
    rotated_log : Path | None
        The path a prior log was rotated to, or `None` when no prior log
        existed to rotate.
    resume : bool
        Whether this attempt resumes a failed prior attempt in place.
    after_pre_run : bool
        Whether this attempt launches a real run from a completed pre-run.

    Returns
    -------
    str
        A single line, including a trailing newline, to write as the first
        line of the fresh log.
    """
    if rotated_log is None:
        return f"ready for run {run_id!r} step {step_name!r}!\n"

    if after_pre_run:
        return (
            f"launching step {step_name!r} for run {run_id!r} from its pre-run; "
            f"prior log: {rotated_log.name}\n"
        )

    if resume:
        return (
            f"resuming step {step_name!r} for run {run_id!r} after a failed "
            f"prior attempt; prior log: {rotated_log.name}\n"
        )

    return (
        f"re-running step {step_name!r} for run {run_id!r}; "
        f"prior log: {rotated_log.name}\n"
    )


def warn_of_clobbered_output(
    step: "LiveStep", handle: "ProcessHandle", cancel: str
) -> None:
    """Warn that a freshly submitted attempt will delete an earlier attempt's files.

    A clobbered step empties the directories its application names
    (`ApplicationDefinition.clobbered_dirs`) when its job starts, which can be
    well after submission. The warning names what will go and how to stop the
    job first. It is a diagnostic and never raises, so it cannot fail a
    submission.

    Parameters
    ----------
    step : LiveStep
        The step that was just submitted.
    handle : ProcessHandle
        The handle of the new attempt.
    cancel : str
        The command that stops the new attempt before it starts.
    """
    if not step.clobber:
        return

    # the job is already submitted: a failure here must not lose its handle
    try:
        app = get_application(step.application)
        counts = {
            d: sum(1 for _ in d.iterdir())
            for d in app.clobbered_dirs(step.fsm.root_dir)
            if d.is_dir()
        }
        resumable = app.resumable
    except (OSError, ValueError) as ex:
        log.debug("Cannot count the files of step %r: %s", step.name, ex)
        return
    count = sum(counts.values())
    if not count:
        return

    where = ", ".join(str(d) for d, n in counts.items() if n)
    # a plain submit after the cancel clobbers the cancelled step again
    if resumable:
        advice = (
            f"To keep them, cancel the job first ({cancel}) and submit again "
            f"with {ARG_RESUME}; submitting again without {ARG_RESUME} runs the "
            "step from scratch again."
        )
    else:
        advice = f"To keep them, cancel the job first ({cancel})."
    log.warning(
        "Step '%s' runs again from scratch: when its job (%s) starts, the %d "
        "files in %s from an earlier attempt are deleted. %s",
        step.name,
        handle.pid,
        count,
        where,
        advice,
    )


class SchedulerLauncher(Launcher[_THandle]):
    """A launcher that submits each step as a batch job to the system's scheduler.

    What every scheduler launcher shares lives here: the compute spec a step asks
    for (`compute_environment.scheduler` and `compute_overrides.scheduler`, over the
    `CSTAR_SCHEDULER_*` settings), the job script, reuse of a prior attempt, the
    pruning of finished dependencies, and cancellation. A subclass names its
    scheduler and says how to ask it about jobs and how to cancel one.
    """

    name: t.ClassVar[str]
    """Value recorded as `ProcessHandle.launcher_name` on handles this launcher creates."""

    family: t.ClassVar[str]
    """The scheduler family this launcher submits to (`Scheduler.family`)."""

    supports_foreign_dependencies: t.ClassVar[bool] = True
    """A batch job can depend on a job submitted by another run."""

    POST_SUBMIT_DELAY: t.ClassVar[float] = 1.0
    """Delay after a submission to ensure the scheduler can report the new job."""

    @staticmethod
    def configured_queue() -> str:
        """Get the queue to use for scheduler jobs.

        Read from the environment variable `CSTAR_SCHEDULER_QUEUE`.

        Returns
        -------
        str
            The queue to use for scheduler jobs.
        """
        return get_env_item(ENV_CSTAR_SCHEDULER_QUEUE).value

    @staticmethod
    def configured_gpu_queue() -> str:
        """Get the queue to use for GPU scheduler jobs.

        Read from the environment variable `CSTAR_SCHEDULER_GPU_QUEUE`.

        Returns
        -------
        str
            The queue to use for GPU jobs; empty when unset, in which case the
            system's registered GPU queue applies.
        """
        return get_env_item(ENV_CSTAR_SCHEDULER_GPU_QUEUE).value

    @staticmethod
    def configured_gpu_account() -> str:
        """Get the account to charge for GPU scheduler jobs.

        Read from the environment variable `CSTAR_SCHEDULER_GPU_ACCOUNT`.

        Returns
        -------
        str
            The account for GPU jobs; empty when unset, in which case GPU jobs
            use `configured_account()`.
        """
        return get_env_item(ENV_CSTAR_SCHEDULER_GPU_ACCOUNT).value

    @classmethod
    def workplan_settings(cls, workplan: "Workplan") -> frozenset[str]:
        """Return the environment variables the workplan supplies scheduler values for.

        A variable counts as supplied when the workplan's
        `compute_environment.scheduler` sets the matching field, or when every
        step's `compute_overrides.scheduler` does. Overrides that do not form a
        valid spec supply nothing here; scheduling reports them.

        Parameters
        ----------
        workplan : Workplan
            The workplan about to run.

        Returns
        -------
        frozenset[str]
        """

        def supplied(store: "KeyValueStore") -> set[str]:
            try:
                spec = SchedulerComputeAdapter().adapt(store)
            except (CstarExpectationFailed, CstarAdaptationError):
                return set()
            # only the CPU settings: a GPU step takes its queue from the system
            # when none is configured, so a workplan's CPU steps still need these
            return {
                var
                for field, var in ATTEMPT_SETTING_ENV.items()
                if getattr(spec, field)
            }

        per_step = (
            set[str].intersection(
                *(supplied(s.compute_overrides) for s in workplan.steps)
            )
            if workplan.steps
            else set[str]()
        )
        return frozenset(supplied(workplan.compute_environment) | per_step)

    @staticmethod
    def configured_walltime() -> str:
        """Get the max-walltime to use for scheduler jobs.

        Read from the environment variable `CSTAR_SCHEDULER_MAX_WALLTIME`.

        Returns
        -------
        str
            The max-walltime to use for scheduler jobs.
        """
        return get_env_item(ENV_CSTAR_SCHEDULER_MAX_WALLTIME).value

    @staticmethod
    def configured_account() -> str:
        """Get the account to use for scheduler jobs.

        Read from the environment variable `CSTAR_SCHEDULER_ACCOUNT`.

        Returns
        -------
        str
            The account to use for scheduler jobs.
        """
        return get_env_item(ENV_CSTAR_SCHEDULER_ACCOUNT).value

    @classmethod
    def effective_queue(cls, step: "Step") -> str:
        """Name the queue a step is submitted to.

        Parameters
        ----------
        step : Step
            The step, with its compute defaults merged.

        Returns
        -------
        str
            The step's `queue_name`, else `CSTAR_SCHEDULER_QUEUE` (a GPU step's
            queue setting), else the system's default queue, as a job resolves it.

        Raises
        ------
        CstarError
            If the step's overrides are not a valid compute spec, or it asks for
            GPUs on a system with no GPU nodes registered.
        """
        compute = cls._get_compute_spec(step)
        scheduler = get_sysmgr().scheduler
        if scheduler is None:
            return compute.queue_name
        return resolve_queue_name(scheduler, compute.queue_name, compute.num_gpus)

    @classmethod
    def _get_default_compute_spec(cls, step: "Step") -> SchedulerComputeSpec:
        """Create the default CPU compute spec for a scheduler job.

        A GPU step does not use this default; see `_get_compute_spec`.

        `num_cpus` here is only a floor: the workplan transformer records
        each step's actual cpu requirement into
        `compute_overrides["scheduler"]["num_cpus"]` at schedule time (read from
        the blueprint where it can be), and `_get_compute_spec` overlays
        those `compute_overrides` on top of this default. The launcher
        itself never inspects blueprint content, so this stays correct for
        both ordinary and deferred steps.

        Parameters
        ----------
        step : LiveStep
            The step being scheduled. Reserved for parity with the rest of
            the compute-spec API; not consulted for `num_cpus`.

        Returns
        -------
        SchedulerComputeSpec
        """
        return SchedulerComputeSpec(
            max_walltime=cls.configured_walltime(),
            queue_name=cls.configured_queue(),
            account_name=cls.configured_account(),
        )

    @classmethod
    def _get_compute_spec(cls, step: "Step") -> SchedulerComputeSpec:
        """Return a compute spec that has been customized with any
        overrides specified in the step.

        Parameters
        ----------
        step : LiveStep
            The step to use for configuring overrides

        Returns
        -------
        SchedulerComputeSpec
        """
        overrides: SchedulerComputeSpec | None = None
        if step.compute_overrides:
            try:
                overrides = SchedulerComputeAdapter().adapt(step.compute_overrides)
            except CstarExpectationFailed:
                # overrides carry nothing for this launcher; keep the default
                msg = (
                    f"No {cls.family} overrides for step {step.name!r}; using defaults"
                )
                log.debug(msg)
            except CstarAdaptationError as ex:
                # the default spec is only a 1-cpu floor; submitting with it
                # in place of the declared resources must fail, not warn
                msg = f"{cls.family} overrides did not result in valid compute spec: {step.compute_overrides}"
                raise CstarError(msg) from ex

        if overrides is None:
            return cls._get_default_compute_spec(step)

        # A GPU step is charged to the GPU account (else the CPU account) and
        # submitted to the GPU queue; with none configured the queue stays empty
        # and the job takes the system's registered GPU queue.
        default_compute = (
            SchedulerComputeSpec(
                max_walltime=cls.configured_walltime(),
                queue_name=cls.configured_gpu_queue(),
                account_name=cls.configured_gpu_account() or cls.configured_account(),
            )
            if overrides.num_gpus > 0
            else cls._get_default_compute_spec(step)
        )
        return default_compute.model_copy(
            update=overrides.model_dump(exclude_defaults=True)
        )

    @staticmethod
    def _check_toolchain(step: "LiveStep") -> None:
        """Refuse a step whose application needs a toolchain this system lacks.

        The step's runner would stop in its setup on the compute node, after the
        job had waited in the queue; here it fails before submission. A CPU
        application needs nothing beyond the system's default profile.

        Parameters
        ----------
        step : LiveStep
            The step about to be submitted.

        Raises
        ------
        CstarError
            If the system registers no toolchain of the kind the step's
            application builds and runs with (e.g. ``gpu`` on Anvil).
        """
        toolchain = get_application(step.application).toolchain
        if toolchain == "cpu":
            return
        try:
            get_sysmgr().toolchain(toolchain)
        except CstarError as ex:
            msg = (
                f"Step {step.name!r} ({step.application}) cannot run here: {ex}. "
                f"Submit it from a system with a {toolchain} toolchain (see the "
                "supported machines in the deployment docs)."
            )
            raise CstarError(msg) from ex

    @classmethod
    def adapt_step(
        cls,
        step: "LiveStep",
        dependencies: "list[_THandle]",
        *,
        command_suffix: str = "",
    ) -> SchedulerJob:
        """Create a `SchedulerJob` that will execute the desired command for a
        `Step` while also waiting for any dependencies to complete.

        Parameters
        ----------
        step : LiveStep
            The step the job runs.
        dependencies : list[ProcessHandle]
            The tasks that must complete before the job starts.
        command_suffix : str
            Text appended to the formatted command as it is, unquoted, so the
            job script's shell expands it (a segment of a job array names its
            predecessor's array task this way).

        Returns
        -------
        SchedulerJob

        Raises
        ------
        CstarError
            If the step's application needs a toolchain the system lacks.
        """
        cls._check_toolchain(step)
        compute = cls._get_compute_spec(step)

        request_adapter = StepToRunRequestAdapter()
        run_request = request_adapter.adapt(step)
        if compute.environment:
            run_request.environment.update(compute.environment)

        command = RunRequestCommandFormatter().format(run_request) + command_suffix

        return cls._create_job(
            compute,
            commands=command,
            script_path=step.script_path,
            job_name=step.safe_name,
            output_file=step.log_path,
            walltime=compute.max_walltime,
            depends_on=[d.pid for d in dependencies],
        )

    @staticmethod
    def _create_job(
        compute: SchedulerComputeSpec,
        *,
        commands: str,
        script_path: Path,
        job_name: str,
        output_file: Path,
        walltime: str,
        depends_on: "Sequence[str]",
        array: str | None = None,
    ) -> SchedulerJob:
        """Create a job that asks for the resources of a compute spec.

        The one place a compute spec becomes a `SchedulerJob`, for a step's own
        job and for the array a chain is submitted as.
        """
        return create_scheduler_job(
            commands=commands,
            account_key=compute.account_name,
            cpus=compute.num_cpus,
            nodes=compute.num_nodes,
            cpus_per_node=compute.cpus_per_node,
            single_node=compute.single_node,
            gpus=compute.num_gpus,
            gpus_per_node=compute.gpus_per_node,
            script_path=script_path,
            run_path=script_path.parent,
            job_name=job_name,
            output_file=output_file,
            queue_name=compute.queue_name,
            walltime=walltime,
            depends_on=depends_on,
            array=array,
        )

    @classmethod
    def _setting_sources(cls, step: "LiveStep") -> list[str]:
        """Say where each of a step's walltime, queue and account comes from.

        Parameters
        ----------
        step : LiveStep
            The step whose settings to describe.

        Returns
        -------
        list[str]
            One `<setting> <value> (from <source>)` entry per setting that is set;
            empty when the step's compute spec cannot be built.
        """
        try:
            compute = cls._get_compute_spec(step)
        except CstarError:
            return []

        declared = step.compute_overrides.get(KEY_SCHEDULER, {})
        env_names = dict(ATTEMPT_SETTING_ENV)
        if compute.num_gpus > 0:
            # as `_get_compute_spec` resolves a GPU step's queue and account
            env_names["queue_name"] = ATTEMPT_GPU_SETTING_ENV["queue_name"]
            if cls.configured_gpu_account():
                env_names["account_name"] = ATTEMPT_GPU_SETTING_ENV["account_name"]
        entries: list[str] = []
        for key in ATTEMPT_COMPUTE_KEYS:
            if not (value := getattr(compute, key)):
                continue
            if isinstance(declared, Mapping) and key in declared:
                # a workplan-wide default is copied into each step's overrides
                source = (
                    "the workplan (the step's compute_overrides.scheduler or "
                    "compute_environment.scheduler)"
                )
            elif env_names[key] in os.environ:
                source = env_names[key]
            else:
                source = f"C-Star's default for {env_names[key]}"
            entries.append(f"{key} {value!r} (from {source})")
        return entries

    @classmethod
    def submission_problems(cls, steps: "Sequence[LiveStep]") -> list[str]:
        """Name what would stop each step from being submitted as a job.

        Each step goes through `adapt_step`, which builds its job object under
        the rules submission applies (the queue exists on the system, the walltime
        fits the queue, an account is given where required, the toolchain is
        there). Nothing is written or submitted: the step's directives, the only
        file `adapt_step` writes, do not bear on those rules and are left out.
        The scheduler is asked for each step's queue limit, as submission asks it
        again; the warnings building a job logs are left to submission.

        Parameters
        ----------
        steps : Sequence[LiveStep]
            The steps about to be submitted.

        Returns
        -------
        list[str]
            One message per refused step, naming where its settings come from and
            how to change them.
        """
        problems: list[str] = []
        for step in steps:
            try:
                with _warnings_withheld():
                    cls.adapt_step(step.model_copy(update={"directives": {}}), [])
            except (CstarError, ValueError) as ex:
                sources = cls._setting_sources(step)
                used = f" Settings in use: {', '.join(sources)}." if sources else ""
                problems.append(
                    f"Step {step.name!r} cannot be submitted on system "
                    f"{get_sysmgr().name!r}: {str(ex).rstrip('.')}.{used} Edit the step's (or the "
                    "workplan's) setting and resume with that workplan, or change "
                    "the shell or config setting, then resume."
                )
        return problems

    @classmethod
    def _new_handle(
        cls,
        step: "LiveStep",
        job_id: str,
        run_id: str,
        submitted_at: "datetime",
    ) -> _THandle:
        """Create the handle of a job just submitted for a step, with the step's directory.

        Parameters
        ----------
        step : LiveStep
            The step the job runs.
        job_id : str
            The id the scheduler gave the job.
        run_id : str
            The run-id the step executes under.
        submitted_at : datetime
            When the job was submitted.

        Returns
        -------
        ProcessHandle
        """
        return cls.handle_klass()(
            pid=job_id,
            name=step.name,
            run_id=run_id,
            launcher_name=cls.name,
            pre_run=step.pre_run,
            submitted_at=submitted_at,
            step_dir=step.working_dir.as_posix(),
        )

    @staticmethod
    def _begin_attempt_log(step: "LiveStep", *, after_pre_run: bool = False) -> str:
        """Rotate a step's prior log away and write the header of this attempt.

        Parameters
        ----------
        step : LiveStep
            The step about to be submitted.
        after_pre_run : bool
            Whether this submission launches a real run from a completed pre-run.

        Returns
        -------
        str
            The run-id the step executes under.
        """
        step.script_path.parent.mkdir(parents=True, exist_ok=True)
        step.log_path.parent.mkdir(parents=True, exist_ok=True)

        run_id = os.getenv(ENV_CSTAR_RUNID, "")
        rotated_log = rotate_file(step.log_path)
        header = build_attempt_log_header(
            step.name,
            run_id,
            rotated_log,
            resume=step.resume,
            after_pre_run=after_pre_run,
        )
        step.log_path.write_text(header)
        return run_id

    @classmethod
    async def _submit_job(cls, job: SchedulerJob, what: str) -> tuple[str, "datetime"]:
        """Submit a job, wait for the scheduler to know it, and return its id.

        Parameters
        ----------
        job : SchedulerJob
            The job to submit.
        what : str
            What the job runs, for messages: "step `name`".

        Returns
        -------
        tuple[str, datetime]
            The id the scheduler gave the job, and when it was submitted.

        Raises
        ------
        RuntimeError
            If the scheduler gave no job id.
        """
        short_command = job.commands.replace("\n", "")[:40]  # shorten and omit newlines

        msg = f"Submitting command `{short_command}...` for {what}."
        log.debug(msg)
        job.submit()
        # stamped before the delay below, which can run to seconds
        submitted_at = utc_now()

        if job.id:
            # introduce slight delay so the scheduler can report this job
            await asyncio.sleep(cls.POST_SUBMIT_DELAY)

            log.debug("Submission of %s created Job ID `%s`", what, job.id)
            return str(job.id), submitted_at

        msg = f"Unable to retrieve job ID for {what}. Job `{job}` failed"
        raise RuntimeError(msg)

    @classmethod
    async def _submit(
        cls,
        step: "LiveStep",
        dependencies: "list[_THandle]",
        *,
        after_pre_run: bool = False,
    ) -> _THandle:
        """Submit a step to the scheduler as a new batch job.

        Parameters
        ----------
        step : LiveStep
            The step to submit.
        dependencies : list[ProcessHandle]
            The list of tasks that must complete prior to execution of the submitted Step.
        after_pre_run : bool
            Whether this submission launches a real run from a completed pre-run.

        Returns
        -------
        ProcessHandle
            A ProcessHandle identifying the newly submitted job.
        """
        run_id = cls._begin_attempt_log(step, after_pre_run=after_pre_run)
        job = cls.adapt_step(step, dependencies)
        job_id, submitted_at = await cls._submit_job(job, f"step `{step.name}`")
        return cls._new_handle(step, job_id, run_id, submitted_at)

    @classmethod
    async def _completed_job_ids(cls, dependencies: "list[_THandle]") -> set[str]:
        """Return the ids of the dependency jobs that have completed successfully.

        Parameters
        ----------
        dependencies : list[ProcessHandle]
            The dependency handles for a step about to be submitted.

        Returns
        -------
        set[str]
        """
        raise NotImplementedError

    @classmethod
    async def _prune_completed_dependencies(
        cls,
        dependencies: "list[_THandle]",
    ) -> "list[_THandle]":
        """Remove dependencies whose jobs have already completed successfully.

        A scheduler cannot use dependencies on previously completed jobs:
        submitting with an `afterok` dependency on a job that already finished
        (e.g. a step satisfied by a prior run and not resubmitted) causes the
        submission to fail or the job to be killed for an invalid dependency.
        Such dependencies are already satisfied and can be dropped.

        Parameters
        ----------
        dependencies : list[ProcessHandle]
            The dependency handles for a step about to be submitted.

        Returns
        -------
        list[ProcessHandle]
            The dependencies whose jobs have not yet completed.
        """
        if not dependencies:
            return dependencies

        successes = await cls._completed_job_ids(dependencies)
        if not successes:
            return dependencies

        satisfied = {d.pid for d in dependencies}.intersection(successes)
        msg = f"Dependencies previously satisfied: {', '.join(sorted(satisfied))}"
        log.info(msg)

        # only keep dependencies that are not already satisfied
        return [d for d in dependencies if d.pid not in successes]

    @classmethod
    async def _load_prior(
        cls, step: "LiveStep", run_uuid: str
    ) -> "tuple[_THandle | None, Status]":
        """Read a step's prior handle of this run and ask for its current status.

        Parameters
        ----------
        step : LiveStep
            The step being launched.
        run_uuid : str
            The uuid of the run's manifest; see `Launcher.launch`.

        Returns
        -------
        tuple[ProcessHandle | None, Status]
            The prior handle, `None` when the step has none of this run, and its
            status, `Unsubmitted` without a handle. The persisted handle is the
            sentinel only; the scheduler is asked for the up-to-date status.
        """
        prior = prior_of_this_run(
            await StateRepository().get_sentinel(step.name, cls.handle_klass()),
            run_uuid,
        )
        if prior is None:
            return None, Status.Unsubmitted
        return prior, await prior_status(cls, prior)

    @classmethod
    def _resolve_prior(
        cls,
        step: "LiveStep",
        prior: _THandle,
        status: Status,
        dependencies: "Sequence[_THandle]",
    ) -> tuple[bool, str]:
        """Decide whether a step's prior handle is reused (see `resolve_prior_attempt`).

        Returns
        -------
        tuple[bool, str]
            Whether to adopt the prior handle, and where the prior attempt runs
            when this launcher cannot track it (see `untracked_location`).
        """
        untracked = untracked_location(prior, cls.name)
        reuse = resolve_prior_attempt(
            step,
            status,
            prior_pre_run=prior.pre_run,
            prior_untracked=untracked,
            replaced_dependency=waits_on_replaced_dependency(prior, dependencies),
        )
        return reuse, untracked

    @classmethod
    async def launch(
        cls,
        step: "LiveStep",
        dependencies: "list[_THandle]",
        *,
        run_uuid: str,
    ) -> "Task[_THandle]":
        """Launch a step as a batch job.

        Parameters
        ----------
        step : LiveStep
            The step to submit.
        dependencies : list[ProcessHandle]
            The list of tasks that must complete prior to execution of the submitted Step.
        run_uuid : str
            The uuid of the run's manifest; see `Launcher.launch`.

        Returns
        -------
        Task[ProcessHandle]
            A Task containing information about the newly submitted job.

        Raises
        ------
        CstarExpectationFailed
            If a prior attempt still in progress is replaced and cannot be
            cancelled (see `cancel_prior_attempt`).
        """
        prior_handle, last_status = await cls._load_prior(step, run_uuid)
        submit_fn = cls._submit
        reuse_prior: bool = False

        if prior_handle:
            reuse_prior, untracked = cls._resolve_prior(
                step, prior_handle, last_status, dependencies
            )
            if not reuse_prior and Status.is_in_progress(last_status):
                await cancel_prior_attempt(cls, step, prior_handle, untracked=untracked)

        if not reuse_prior or not prior_handle:
            dependencies = await cls._prune_completed_dependencies(dependencies)
            handle = await submit_fn(
                step,
                dependencies,
                after_pre_run=bool(
                    prior_handle and prior_handle.pre_run and not step.pre_run
                ),
            )
            warn_of_clobbered_output(step, handle, cls.cancel_command(handle.pid))
        else:
            handle = prior_handle
            handle.status = last_status

        return Task(
            step=step,
            handle=handle,
        )

    @staticmethod
    def _map_status(status: ExecutionStatus) -> Status | None:
        """Map the scheduler's execution status to a C-Star status.

        Parameters
        ----------
        status : ExecutionStatus
            The status the scheduler reported.

        Returns
        -------
        Status | None
            `None` for a state the launcher does not map.
        """
        raise NotImplementedError

    @classmethod
    def _recorded_outcome(cls, handle: _THandle) -> Status | None:
        """Read the terminal outcome the step's own record holds for this submission.

        Parameters
        ----------
        handle : ProcessHandle
            The handle of the job.

        Returns
        -------
        Status | None
            `None` when the step left no record of this submission or the record
            holds no terminal outcome.
        """
        report = cls.step_report(handle)
        if report is None or report.record is None:
            return None
        outcome = ExecutionStatus.__members__.get(report.record.outcome.upper())
        if outcome is None or not ExecutionStatus.is_terminal(outcome):
            return None
        return cls._map_status(outcome)

    @classmethod
    async def _query_jobs(cls, handles: "Sequence[_THandle]") -> list[Status]:
        """Ask the scheduler for the status of jobs this launcher submitted, in one call.

        Parameters
        ----------
        handles : Sequence[ProcessHandle]
            The handles of the jobs; none of them another launcher's.

        Returns
        -------
        list[Status]
            One per handle, in order.
        """
        raise NotImplementedError

    @classmethod
    async def _statuses(cls, handles: "Sequence[_THandle]") -> list[Status]:
        """Read each handle's status: the scheduler's for the launcher's own jobs, in
        one call, and the persisted one for a handle another launcher made.
        """
        own = [h for h in handles if not is_foreign_handle(h, cls.name)]
        queried = iter(await cls._query_jobs(own) if own else [])
        statuses: list[Status] = []
        for handle in handles:
            if is_foreign_handle(handle, cls.name):
                log.debug(
                    "Handle for %r was created by the %r launcher; using its "
                    "persisted status",
                    handle.name,
                    handle.launcher_name,
                )
                statuses.append(handle.status)
            else:
                statuses.append(next(queried))
        return statuses

    @classmethod
    async def query_status(
        cls,
        item: "Task[_THandle] | _THandle",
    ) -> Status:
        """Retrieve the status of an item.

        This asks about a handle whatever its saved status: after an accepted
        cancel the saved status is `Cancelled` while the job is still exiting, and
        `end_attempt` polls here until it has ended.

        Parameters
        ----------
        item : Task[ProcessHandle] | ProcessHandle
            An item with a handle to be used to execute a status query.

        Returns
        -------
        Status
            The current status of the item.
        """
        handle = item.handle if isinstance(item, Task) else item
        return (await cls._statuses([handle]))[0]

    @classmethod
    async def update_statuses(
        cls,
        handles: "Sequence[_THandle]",
    ) -> "list[tuple[bool, _THandle]]":
        """Query and update the status of many tasks in one scheduler call.

        Parameters
        ----------
        handles : Sequence[ProcessHandle]
            The handles to query.

        Returns
        -------
        list[tuple[bool, ProcessHandle]]
            For each handle, in order: whether its status changed, and the handle.
        """
        updates: list[tuple[bool, _THandle]] = []
        for handle, status in zip(handles, await cls._statuses(handles)):
            changed = handle.status != status
            handle.status = status
            updates.append((changed, handle))
        return updates

    @classmethod
    async def update_status(
        cls,
        item: "Task[_THandle] | _THandle",
    ) -> "tuple[bool, _THandle]":
        """Query and update the status for a running task.

        Parameters
        ----------
        item : Task[ProcessHandle] | ProcessHandle
            An item with a handle to be used to execute a status query.

        Returns
        -------
        tuple[bool, ProcessHandle]
            Whether the status changed, and the handle.
        """
        handle = item.handle if isinstance(item, Task) else item
        return (await cls.update_statuses([handle]))[0]

    @classmethod
    def cancel_command(cls, job_id: str) -> str:
        """Return the shell command that cancels a job of this scheduler.

        Parameters
        ----------
        job_id : str
            The id of the job.

        Returns
        -------
        str
        """
        raise NotImplementedError

    @classmethod
    async def cancel(cls, item: "Task[_THandle]") -> "Task[_THandle]":
        """Cancel a task, if possible.

        Parameters
        ----------
        item : Task[ProcessHandle]
            A task to cancel.

        Returns
        -------
        Task[ProcessHandle]
            The task after the cancellation attempt has completed.
        """
        handle = item.handle

        try:
            _run_cmd(
                cls.cancel_command(handle.pid),
                cwd=None,
                raise_on_error=True,
                msg_post=f"Job {handle.pid} cancelled",
                msg_err="Non-zero exit code when cancelling job.",
            )
            item.status = Status.Cancelled
        except RuntimeError as exc:
            log.warning(
                "Unable to cancel job %s: %s", handle.pid, " ".join(str(exc).split())
            )

        return item
