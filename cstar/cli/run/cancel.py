import asyncio
import typing as t

import typer

from cstar.applications.core import get_application
from cstar.base.adapter import CstarAdaptationError
from cstar.base.exceptions import CstarError, CstarExpectationFailed
from cstar.base.log import get_logger
from cstar.cli.common import get_from_ctxmap
from cstar.cli.workplan.run import workplan_resubmit
from cstar.cli.workplan.shared import KEY_RUN, RunRecordArgument
from cstar.entrypoint.utils import (
    ARG_DRY_RUN,
    ARG_RESUME,
    ARG_RUN_ID,
    ARG_YES,
)
from cstar.orchestration.dag_runner import (
    CancelOutcome,
    DagStatus,
    cancel_run_steps,
    get_launcher,
    load_run_state,
    refresh_run_manifest,
    unfinished_dependencies,
)
from cstar.orchestration.orchestration import LiveWorkplan, Status
from cstar.orchestration.tracking import WorkplanRun, require_writable

log = get_logger(__name__)
app = typer.Typer()

COMMAND_PAUSE: t.Final[str] = "pause"
COMMAND_CANCEL: t.Final[str] = "cancel"

HELP_PAUSE_SHORT = "Cancel the queued steps of a run; running steps finish."
HELP_PAUSE_LONG = f"""\
{HELP_PAUSE_SHORT}

Steps that are waiting in the queue are cancelled. Steps that are running keep
running until they finish. To continue, submit the workplan again with the
same run-id: finished steps are kept and the cancelled ones are submitted again.
Use this to move a run to a new C-Star or ucla-roms release.

{ARG_DRY_RUN} lists what would be cancelled and cancels nothing. It also reports
the steps that cannot be cancelled from this machine.

Exit code 0: every queued step was cancelled, or none was queued. 1: a step
could not be cancelled.
"""

HELP_CANCEL_SHORT = "Cancel the queued and running steps of a run."
HELP_CANCEL_LONG = f"""\
{HELP_CANCEL_SHORT}

Steps that are waiting in the queue are cancelled and steps that are running
are stopped; the command asks before stopping a running step unless {ARG_YES}
is given. A stopped step starts over when the workplan is submitted again with the same
run-id, or continues from its last restart when {ARG_RESUME} is added.

{ARG_DRY_RUN} lists what would be cancelled and cancels nothing. It also reports
the steps that cannot be cancelled from this machine.

Exit code 0: every step was cancelled, or none needed it. 1: a step could not
be cancelled, or the question was answered no.
"""

HELP_DRY_RUN = "List what would be cancelled and cancel nothing."
HELP_YES = "Stop running steps without asking."


def _state(status: Status) -> str:
    """Name a step's state as `cstar run status` shows it."""
    return "running" if Status.is_running(status) else "queued"


def _describe(outcome: CancelOutcome, state: str = "") -> str:
    """Name a step and its job, and the state given, as `'step' (local job 1, queued)`."""
    detail = f", {state}" if state else ""
    return f"{outcome.step!r} ({outcome.launcher} job {outcome.job_id}{detail})"


def _fail(message: str) -> t.NoReturn:
    typer.echo(message, err=True)
    raise typer.Exit(1)


def _print_outcome(outcome: CancelOutcome, *, dry_run: bool) -> None:
    state = _state(outcome.before)
    if outcome.failed:
        typer.echo(f"Could not cancel {outcome.step!r}: {outcome.error}", err=True)
    elif dry_run:
        typer.echo(f"Would cancel {_describe(outcome, state)}")
    elif outcome.after is Status.Cancelled:
        typer.echo(f"Cancelled {_describe(outcome, f'was {state}')}")
    else:
        name = outcome.after.name if outcome.after else "unknown"
        typer.echo(f"{outcome.step!r} had already ended ({name})")


def _resubmit_command(run: WorkplanRun) -> str:
    try:
        source = str(run.workplan_path)
    except CstarError:
        source = "<workplan>"
    return f"{workplan_resubmit(source)} {ARG_RUN_ID} {run.run_id}"


def _never_started(
    workplan: LiveWorkplan, outcomes: list[CancelOutcome], status: DagStatus
) -> list[str]:
    """Name the steps cancelled while queued that `--resume` would try to resume."""
    queued = {
        o.step for o in outcomes if o.after is Status.Cancelled and not o.was_running
    }
    return [
        step.name
        for step in workplan.steps
        if step.name in queued
        and get_application(step.application).resumable
        and not unfinished_dependencies(step, status)
    ]


def _print_hint(
    run: WorkplanRun,
    workplan: LiveWorkplan,
    outcomes: list[CancelOutcome],
    status: DagStatus | None,
    *,
    include_running: bool,
) -> None:
    cancelled = [o for o in outcomes if o.after is Status.Cancelled]
    if not cancelled:
        return
    command = _resubmit_command(run)
    if not include_running:
        typer.echo(
            f"To continue the run, submit it again: `{command}`. Finished steps are "
            "kept and the cancelled steps are submitted again; a step still "
            "running is left to finish and the submitted steps queue behind it. "
            "You can submit from a new C-Star environment after editing the "
            "remaining steps."
        )
        return

    typer.echo(f"To run the cancelled steps again, submit the run: `{command}`.")
    stopped = sorted(o.step for o in cancelled if o.was_running)
    if not stopped:
        return
    typer.echo(
        f"Stopped while running: {', '.join(map(repr, stopped))}. Add {ARG_RESUME} "
        f"to continue {'it' if len(stopped) == 1 else 'them'} from the last "
        "restart; without it a stopped step starts over, and a UCLA-ROMS step's "
        "output is deleted when it starts again."
    )
    if status is not None and (unstarted := _never_started(workplan, outcomes, status)):
        typer.echo(
            f"Warning: {ARG_RESUME} would also try to resume "
            f"{', '.join(map(repr, unstarted))}, which never started, and that "
            "fails for them. Submitting without it starts every cancelled step "
            "over instead.",
            err=True,
        )


def _confirm_stop(preview: list[CancelOutcome]) -> None:
    """Ask before stopping running steps; leave with exit code 1 on no."""
    running = [o for o in preview if o.was_running and not o.failed]
    if not running:
        return
    for outcome in running:
        typer.echo(f"  {_describe(outcome)}")
    try:
        agreed = typer.confirm(
            f"Stop {len(running)} running step(s)? They start over or resume "
            "when the run is submitted again.",
            default=False,
        )
    except typer.Abort:
        agreed = False
    if not agreed:
        _fail("Nothing was cancelled.")


def _load(run: WorkplanRun) -> tuple[LiveWorkplan, t.Any]:
    workplan = LiveWorkplan.load(run.trx_workplan_path, tolerant=True)
    # a pre-run's steps are local processes, whatever the system scheduler
    launcher = get_launcher(workplan, force_local=workplan.pre_run, for_launch=False)
    return workplan, launcher


def _cancel_run(
    ctx: typer.Context,
    *,
    verb: str,
    include_running: bool,
    yes: bool,
    dry_run: bool,
) -> None:
    """Cancel the queued steps of the run named in the context, and if asked its running ones.

    `verb` names the command in its messages.
    """
    run = get_from_ctxmap(ctx, KEY_RUN, WorkplanRun)
    if run.attached:
        _fail(
            f"Run {run.run_id!r} was attached from elsewhere: its steps run where "
            f"it was scheduled and cannot be paused or cancelled from this machine."
        )
    try:
        require_writable(run, action=verb)
        workplan, launcher = _load(run)
    except (
        CstarError,
        CstarExpectationFailed,
        CstarAdaptationError,
        FileNotFoundError,
    ) as ex:
        log.debug("The run could not be loaded", exc_info=True)
        _fail(f"Unable to {verb} run {run.run_id!r}: {ex}")

    def _cancel(*, dry: bool) -> list[CancelOutcome]:
        try:
            return asyncio.run(
                cancel_run_steps(
                    run.run_id,
                    launcher,
                    workplan,
                    include_running=include_running,
                    dry_run=dry,
                )
            )
        except Exception as ex:  # such as a scheduler that cannot be queried
            log.debug("Cancelling the steps of the run failed", exc_info=True)
            _fail(f"Unable to {verb} run {run.run_id!r}: {ex}")

    if include_running and not (yes or dry_run):
        _confirm_stop(_cancel(dry=True))
    outcomes = _cancel(dry=dry_run)

    if not outcomes:
        what = "queued or running" if include_running else "queued"
        typer.echo(f"Nothing to {verb}: no step of run {run.run_id!r} is {what}.")
        raise typer.Exit(0)

    for outcome in outcomes:
        _print_outcome(outcome, dry_run=dry_run)

    status: DagStatus | None = None
    try:
        status = asyncio.run(load_run_state(run.run_id, launcher, persist=not dry_run))
        if not dry_run:
            refresh_run_manifest(run.output_path, run.run_id, status)
    except Exception as ex:  # record-keeping never stops the command
        log.warning(f"Could not refresh the records of run {run.run_id!r}: {ex}")

    if not include_running and status is not None:
        left = sorted(n for n, s in status.details.items() if Status.is_running(s))
        if left:
            typer.echo(f"Still running, and left to finish: {', '.join(left)}.")

    if not dry_run:
        _print_hint(run, workplan, outcomes, status, include_running=include_running)

    if any(o.failed for o in outcomes):
        raise typer.Exit(1)


@app.command(name=COMMAND_PAUSE, help=HELP_PAUSE_LONG, short_help=HELP_PAUSE_SHORT)
def pause(
    ctx: typer.Context,
    run_id: RunRecordArgument,
    dry_run: t.Annotated[bool, typer.Option(ARG_DRY_RUN, help=HELP_DRY_RUN)] = False,
) -> None:
    """Cancel the queued steps of a run."""
    _cancel_run(
        ctx, verb=COMMAND_PAUSE, include_running=False, yes=False, dry_run=dry_run
    )


@app.command(name=COMMAND_CANCEL, help=HELP_CANCEL_LONG, short_help=HELP_CANCEL_SHORT)
def cancel(
    ctx: typer.Context,
    run_id: RunRecordArgument,
    dry_run: t.Annotated[bool, typer.Option(ARG_DRY_RUN, help=HELP_DRY_RUN)] = False,
    yes: t.Annotated[bool, typer.Option(ARG_YES, help=HELP_YES)] = False,
) -> None:
    """Cancel the queued and running steps of a run."""
    _cancel_run(
        ctx, verb=COMMAND_CANCEL, include_running=True, yes=yes, dry_run=dry_run
    )
