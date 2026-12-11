import json
import os
import typing as t
from dataclasses import dataclass
from datetime import datetime
from pathlib import Path

import typer
import yaml
from rich.table import Column, Table

from cstar.base.exceptions import CstarError
from cstar.base.log import get_logger
from cstar.cli.common import (
    cb_pipeline,
    console,
    get_from_ctxmap,
    refuse_workplan_file,
    set_ctxmap,
)
from cstar.cli.run.shared import refresh_tracked_run, resolve_by_handle
from cstar.cli.workplan.shared import KEY_RUN, list_runs
from cstar.entrypoint.utils import (
    ARG_FORMAT,
    ARG_FORMAT_HELP,
    ARG_NO_REFRESH,
    ARG_NO_REFRESH_HELP,
)
from cstar.execution.file_system import JobFileSystemManager
from cstar.orchestration.manifest import (
    RUN_MANIFEST_NAME,
    RunManifest,
    StepEntry,
    StepRecord,
    fold_step_records,
    read_run_manifest,
    record_is_of_submission,
)
from cstar.orchestration.orchestration import LiveWorkplan
from cstar.orchestration.serialization import dump_yaml
from cstar.orchestration.tracking import WorkplanRun

if t.TYPE_CHECKING:
    from cstar.orchestration.dag_runner import DagStatus

log = get_logger(__name__)
app = typer.Typer()

COMMAND_SHOW: t.Final[str] = "show"
"""Name of the command that shows a run's manifest."""

KEY_TARGET: t.Final[str] = "show_target"
"""Context-map key under which the resolved target is stored."""

FORMATS = t.Literal["table", "yaml", "json"]
"""The output formats of the command."""

HELP_SHORT = "Show what a run was and what it produced."
HELP_LONG = f"""\
{HELP_SHORT}

The target is a run-id, `run://<uuid>`, or the path of a directory holding a
run manifest (`{RUN_MANIFEST_NAME}`). The manifest lists each attempt to run the
workplan, each step's status and outcome, the products the steps recorded, and
each step's job with how long it waited and ran.

For a run tracked on this machine the step statuses are refreshed from the run
first, as `cstar run status` does, and the manifest is updated. A step the
scheduler ended for running past its walltime shows `Cancelled (timeout)`;
{ARG_NO_REFRESH} shows it as last recorded. A directory, and a run found only by
its manifest in the data home or the project area, are read as they are: step
records written since the manifest was last refreshed are shown, nothing is
written.

Exit code 0: shown. 1: the run has no readable manifest. 2: bad arguments.
"""


@dataclass(frozen=True)
class ShowTarget:
    """What the `target` argument resolved to."""

    root: Path
    """The run root, which holds the manifest."""
    run_id: str | None
    """The run-id, when the run is tracked on this machine."""


def _directory_target(target: str) -> ShowTarget:
    """Resolve a target spelled as the path of a directory holding a manifest.

    Parameters
    ----------
    target : str
        The user-supplied path.

    Returns
    -------
    ShowTarget

    Raises
    ------
    typer.BadParameter
        Raised when the path is not a directory holding a run manifest.
    """
    root = Path(os.path.abspath(Path(target).expanduser()))
    if not root.is_dir():
        raise typer.BadParameter(f"{str(root)!r} is not a directory.")
    if not (root / RUN_MANIFEST_NAME).is_file():
        msg = f"{str(root)!r} holds no {RUN_MANIFEST_NAME}."
        if JobFileSystemManager(root).tasks_dir.is_dir():
            msg += (
                " The run predates the manifest: re-entering it with "
                "`cstar workplan submit --run-id <run-id>` records one."
            )
        raise typer.BadParameter(msg)

    return ShowTarget(root, None)


def _tracked_target(run: WorkplanRun) -> ShowTarget:
    """Resolve a run tracked on this machine, which is refreshed before it is shown."""
    return ShowTarget(run.output_path, run.run_id)


def resolve_show_target(context: typer.Context, target: str) -> str:
    """Resolve the target to a run root and store it in the context map.

    Parameters
    ----------
    context : typer.Context
        The typer context; receives the run record when the run is tracked on
        this machine.
    target : str
        The user-supplied run-id, `run://<uuid>`, or directory path.

    Returns
    -------
    str
        The target, unchanged.

    Raises
    ------
    typer.BadParameter
        Raised when the target does not identify a run.
    """
    resolved = resolve_by_handle(
        context,
        target,
        verb=COMMAND_SHOW,
        directory=_directory_target,
        tracked=_tracked_target,
    )
    set_ctxmap(context, KEY_TARGET, resolved)
    return target


def _when(moment: datetime | None) -> str:
    """Format a moment in local time, or a dash when there is none."""
    return f"{moment.astimezone():%Y-%m-%d %H:%M}" if moment else "-"


def _duration(start: datetime | None, end: datetime | None) -> str:
    """Format the time from `start` to `end` as `H:MM:SS`, or a dash.

    The hours are not wrapped into days. A dash stands for a missing moment, or
    for a negative span, which clocks that disagree can produce.
    """
    if start is None or end is None:
        return "-"
    seconds = int((end - start).total_seconds())
    if seconds < 0:
        return "-"
    hours, remainder = divmod(seconds, 3600)
    return f"{hours}:{remainder // 60:02d}:{remainder % 60:02d}"


def _submitted_record(entry: StepEntry) -> StepRecord | None:
    """The record of the step's latest submission, when the entry holds it.

    An entry can pair a new submission with the record of an earlier run of the
    step: when a directory is shown without statuses, under `--no-refresh`, or
    when the new run died before writing its own. A record that started before
    the submission, or that names another scheduler job, is such an earlier one
    (see `record_is_of_submission`).
    """
    record = entry.record
    if record is None or record_is_of_submission(
        record.start_at,
        record.execution.job_id,
        launcher=entry.launcher,
        job_id=entry.job_id,
        submitted_at=entry.submitted_at,
    ):
        return record
    return None


def _end_labels_of(status: "DagStatus | None") -> dict[str, str]:
    """The label of how each step ended, from the state a refresh loaded, for the
    steps that have one.
    """
    if status is None:
        return {}
    return {n: h.end_label for n, h in status.handles.items() if h.end_label}


def _status_text(status: str, label: str | None) -> str:
    """A step's status as the table shows it: `Cancelled (timeout)`."""
    if not label:
        return status or "-"
    return f"{status} ({label})"


def _structured(
    text: str, labels: dict[str, str], load: "t.Callable[[str], t.Any]"
) -> t.Any:
    """Add `end_label` to the steps of the manifest as `load` read it from `text`."""
    data = load(text)
    for entry in data.get("steps", []):
        if label := labels.get(entry["name"]):
            entry["end_label"] = label
    return data


def _size(nbytes: int) -> str:
    """Format a number of bytes with a binary unit."""
    size = float(nbytes)
    for unit in ("B", "KiB", "MiB", "GiB"):
        if size < 1024:
            return f"{size:.0f} {unit}" if unit == "B" else f"{size:.1f} {unit}"
        size /= 1024
    return f"{size:.1f} TiB"


def _tables(manifest: RunManifest, labels: dict[str, str] | None = None) -> list[Table]:
    """Lay the manifest out as tables.

    Parameters
    ----------
    manifest : RunManifest
        The manifest to lay out.
    labels : dict[str, str] | None
        The label of how each step ended, by step name, shown beside its status.

    Returns
    -------
    list[Table]
        The identity, attempts, steps, the steps' jobs and, when there are any,
        external runs.
    """
    identity = Table(title=f"Run {manifest.run_id}", show_header=False)
    identity.add_column(justify="right", style="bold")
    identity.add_column()
    for label, value in (
        ("Name", manifest.name),
        ("Kind", manifest.kind),
        ("Run-id", manifest.run_id),
        ("Id", manifest.id),
        ("System", manifest.system or "-"),
        ("Created", _when(manifest.created_at)),
        ("Observed", _when(manifest.observed_at)),
    ):
        identity.add_row(label, value)

    attempts = Table(
        Column("Started", no_wrap=True),
        Column("Finished", no_wrap=True),
        "Status",
        "Clobbered",
        "Resumed",
        "Pre-run",
        Column("cstar-ocean", no_wrap=True),
        "Inputs",
        title="Attempts",
    )
    for attempt in manifest.attempts:
        attempts.add_row(
            _when(attempt.start_at),
            _when(attempt.finished_at),
            attempt.status.value,
            ", ".join(attempt.clobbered) or "-",
            ", ".join(attempt.resumed) or "-",
            "yes" if attempt.pre_run else "no",
            attempt.versions.get("cstar-ocean", "-"),
            # every attempt directory is under `attempts/`; its name is the column
            Path(attempt.directory).name if attempt.directory else "-",
        )

    steps = Table(
        "Step",
        "Application",
        "Status",
        "Outcome",
        "Products",
        "Size",
        "Record",
        title="Steps",
    )
    # a table of its own: beside the steps' columns it would not fit 80 columns
    jobs = Table(
        "Step",
        Column("Job", no_wrap=True),
        Column("Waited", no_wrap=True),
        Column("Wall", no_wrap=True),
        title="Jobs",
    )
    for entry in manifest.steps:
        record = entry.record
        steps.add_row(
            entry.name,
            entry.application,
            _status_text(entry.status, (labels or {}).get(entry.name)),
            record.outcome if record else "-",
            str(len(record.products)) if record else "-",
            _size(sum(p.size_bytes for p in record.products)) if record else "-",
            "yes" if record else "no",
        )
        ran = _submitted_record(entry)
        jobs.add_row(
            entry.name,
            f"{entry.launcher} {entry.job_id}".strip() if entry.job_id else "-",
            _duration(entry.submitted_at, ran.start_at) if ran else "-",
            _duration(ran.start_at, ran.finished_at) if ran else "-",
        )

    tables = [identity, attempts, steps, jobs]
    if manifest.external.runs:
        external = Table("Alias", "Run-id", "Uuid", "Start", title="External runs")
        for ref in manifest.external.runs:
            external.add_row(ref.alias, ref.run_id, ref.id, _when(ref.start_at))
        tables.append(external)

    return tables


def _read_manifest(resolved: ShowTarget) -> RunManifest:
    """Read the manifest of a run, or end the command when there is none.

    Parameters
    ----------
    resolved : ShowTarget
        The run to read.

    Returns
    -------
    RunManifest

    Raises
    ------
    typer.Exit
        With code 1 when the manifest is missing, corrupt or too new.
    """
    try:
        manifest = read_run_manifest(resolved.root, tolerant=True)
    except CstarError as ex:
        typer.echo(str(ex), err=True)
        raise typer.Exit(1) from ex

    if manifest is None:
        typer.echo(
            f"Run {resolved.run_id or str(resolved.root)!r} has no manifest: it "
            "predates the manifest, and re-entering it with "
            "`cstar workplan submit --run-id <run-id>` records one.",
            err=True,
        )
        raise typer.Exit(1)

    return manifest


@app.command(name=COMMAND_SHOW, help=HELP_LONG, short_help=HELP_SHORT)
def show(
    context: typer.Context,
    target: t.Annotated[
        str,
        typer.Argument(
            help=(
                "A run-id, `run://<uuid>`, or the path of a directory holding a "
                "run manifest."
            ),
            autocompletion=list_runs,
            callback=cb_pipeline(refuse_workplan_file, resolve_show_target),
        ),
    ],
    no_refresh: t.Annotated[
        bool, typer.Option(ARG_NO_REFRESH, help=ARG_NO_REFRESH_HELP)
    ] = False,
    format: t.Annotated[
        FORMATS, typer.Option(ARG_FORMAT, help=ARG_FORMAT_HELP)
    ] = "table",
) -> None:
    """Show what a run was and what it produced."""
    resolved = get_from_ctxmap(context, KEY_TARGET, ShowTarget)
    root = resolved.root
    manifest = _read_manifest(resolved)
    labels: dict[str, str] = {}

    if resolved.run_id is None:
        # a copied run's manifest may never have been refreshed: fold what its
        # steps recorded, in memory only
        fold_step_records(manifest, root, tolerant=True)
    elif not no_refresh:
        run = get_from_ctxmap(context, KEY_RUN, WorkplanRun)
        workplan_path = run.try_trx_workplan_path()
        workplan = (
            LiveWorkplan.try_load(workplan_path, tolerant=True)
            if workplan_path
            else None
        )
        if workplan is None:
            where = str(workplan_path) if workplan_path else f"of run {run.run_id!r}"
            typer.echo(
                f"Unable to load the transformed workplan {where}; "
                "showing the manifest as last recorded.",
                err=True,
            )
        else:
            refreshed, status = refresh_tracked_run(root, resolved.run_id, workplan)
            manifest = refreshed or manifest
            labels = _end_labels_of(status)

    if format == "yaml":
        text = dump_yaml(manifest)
        if labels:
            data = _structured(text, labels, yaml.safe_load)
            text = yaml.dump(data, sort_keys=False)
        typer.echo(text)
    elif format == "json":
        text = manifest.model_dump_json(indent=2)
        if labels:
            text = json.dumps(_structured(text, labels, json.loads), indent=2)
        typer.echo(text)
    else:
        for table in _tables(manifest, labels):
            console.print(table)


if __name__ == "__main__":
    app()
