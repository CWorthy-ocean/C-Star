"""Prior-attempt reuse logic shared by every launcher.

Both `SlurmLauncher` and `LocalLauncher` reload a step's persisted sentinel
handle when re-entering a run (`workplan submit --run-id`), decide whether to
reuse it or resubmit, cancel it when it is replaced while still in progress,
and, on resubmission, rotate the prior log out of the way and annotate the
fresh one. Centralizing that decision and the log wording here keeps the two
launchers in lockstep and gives the logic a single owner and test surface.
"""

import asyncio
import time
import typing as t
from pathlib import Path

from cstar.applications.core import get_application
from cstar.base.exceptions import CstarExpectationFailed
from cstar.base.log import get_logger
from cstar.entrypoint.utils import ARG_CLOBBER, ARG_PRE_RUN, ARG_RESUME
from cstar.orchestration.models import KEY_CLOBBER, KEY_RESUME
from cstar.orchestration.orchestration import Status, Task

if t.TYPE_CHECKING:
    from collections.abc import Sequence

    from cstar.orchestration.orchestration import Launcher, LiveStep, ProcessHandle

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


def _clobbers_after_failure(application: str) -> bool:
    """Whether a step of `application` is clobbered when its failed attempt re-runs.

    An application that is not registered keeps the clobber, the safe default.
    """
    try:
        return get_application(application).clobber_after_failure
    except ValueError:
        return True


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
        and prior_pre_run
        and not step.pre_run
        and not step.clobber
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
        reuse = not step.clobber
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
    After an accepted cancel the handle's status is `Cancelled`, which keeps a
    later status read of an attempt the cancel killed from reporting it Failed.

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
        If the cancel was refused and the attempt is still in progress, or the
        attempt was still in progress `CANCEL_TIMEOUT` seconds after it was
        cancelled.
    """
    cancelled = await launcher.cancel(Task(step=step, handle=handle))
    deadline = time.monotonic() + CANCEL_TIMEOUT
    while Status.is_in_progress(status := await launcher.query_status(handle)):
        if cancelled.status is not Status.Cancelled:
            msg = (
                f"Could not cancel job {handle.pid} of step {step.name!r}, which "
                f"is still {status.name}"
            )
            raise _CancelRefused(msg)
        if time.monotonic() > deadline:
            msg = (
                f"Job {handle.pid} of step {step.name!r} was cancelled but is "
                f"still {status.name} after {CANCEL_TIMEOUT:g}s"
            )
            raise _CancelTimedOut(msg)
        await asyncio.sleep(CANCEL_POLL_DELAY)
    if cancelled.status is Status.Cancelled and not Status.is_terminal(status):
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
