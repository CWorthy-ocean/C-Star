"""Blueprints emitted by runs of a producing application.

A producing application's run can publish a blueprint for a downstream
application (a ``forge`` run publishes the ``ucla_roms`` blueprint
``B_<name>.yaml``). :func:`find_blueprint_outputs` finds those blueprints, from
runs of the catalog's entries, standalone runs in the data home, workplan runs
tracked on this machine and, when asked, the other workplan runs the run
directories hold, and :class:`BlueprintOutput` says how each one's recorded
producer compares with the catalog entry it came from. Reached through
:meth:`cstar.catalog.domain_catalog.LayeredCatalog.blueprint_outputs`, which does
not scan the run directories, and by ``cstar blueprint ls``; imported on first use
so that ``import cstar.catalog`` stays light.
"""

import asyncio
import logging
import typing as t
from collections.abc import Collection, Mapping, Sequence
from datetime import UTC, datetime
from enum import StrEnum
from pathlib import Path

import yaml
from pydantic import Field, ValidationError

from cstar.base.application_names import canonical_application
from cstar.base.digest import digest_scheme
from cstar.orchestration.models import (
    BlueprintCore,
    BlueprintIdentity,
    ConfiguredBaseModel,
    Provenance,
    RequiredString,
)

if t.TYPE_CHECKING:
    from cstar.catalog.domain_catalog import LayeredCatalog
    from cstar.orchestration.index import ManifestRecord
    from cstar.orchestration.orchestration import LiveWorkplan
    from cstar.orchestration.tracking import WorkplanRun

logger = logging.getLogger(__name__)


class OutputStatus(StrEnum):
    """How an emitted blueprint's recorded producer compares with the catalog."""

    CURRENT = "current"
    """The recorded producer equals the catalog entry's current producer reference:
    same name and content hash."""

    CHANGED = "changed"
    """The producer is a catalog entry, but its content hash differs from the recorded
    one: the entry was edited since, or the run applied overrides."""

    UNCATALOGED = "uncataloged"
    """The recorded producer is not an entry in the catalog."""

    UNVERIFIED = "unverified"
    """The output cannot be checked against the catalog: it records no producer
    (e.g. it was emitted before provenance existed), it records its producer's
    content hash under another hash scheme (another release's recipe), or the
    catalog entry of its recorded producer could not be loaded."""


class BlueprintOutput(ConfiguredBaseModel):
    """A blueprint emitted by a run of a catalog entry's application."""

    path: Path
    """The emitted blueprint file."""

    name: RequiredString
    """The emitted blueprint's own name, the one `cstar blueprint run` uses."""

    application: RequiredString
    """The emitted blueprint's own application, e.g. `ucla_roms`."""

    producer: BlueprintIdentity
    """The blueprint that produced it: the one its provenance records or, when it
    records none, the one it was found under (a guess, as `status` says)."""

    status: OutputStatus
    """How `producer` compares with the catalog; read it rather than re-comparing."""

    generated_at: datetime | None = Field(default=None)
    """When the emitted blueprint was generated; `None` if it records no time."""

    run_id: str = Field(default="")
    """The workplan run that emitted it; empty for a standalone run."""

    step: str = Field(default="")
    """The workplan step that emitted it; empty for a standalone run."""

    where: str = Field(default="")
    """Where the workplan run is kept when this machine does not track it, as
    `cstar.orchestration.index.where_kept` says (e.g. `project`); empty for a
    tracked or standalone run."""


class _Candidate(t.NamedTuple):
    """A file that may be an emitted blueprint, and where it was found.

    `producer_name` names the producer when the file records none: set for a
    standalone run, where the catalog entry says; empty for a workplan step.
    `where` is set for a workplan run this machine does not track.
    """

    path: Path
    run_id: str
    step: str
    producer_name: str
    where: str = ""


class _RunOrigin(t.NamedTuple):
    """A workplan run whose steps are listed, and where it is kept if untracked."""

    run_id: str
    where: str = ""


def _log_skipped(reason: str, skipped: Sequence[object]) -> None:
    """Log the skipped items in one debug message; log nothing if there are none."""
    if skipped:
        logger.debug("%d %s: %s", len(skipped), reason, ", ".join(map(str, skipped)))


def _recency(output: BlueprintOutput) -> tuple[bool, datetime]:
    """Order outputs newest first (as a reversed sort key), undated ones last.

    A naive timestamp is taken as UTC, so it compares with an aware one.
    """
    moment = output.generated_at
    if moment is None:
        return False, datetime.min.replace(tzinfo=UTC)
    return True, moment if moment.tzinfo else moment.replace(tzinfo=UTC)


def _entry_candidates(
    catalog: "LayeredCatalog", application: str
) -> tuple[dict[str, BlueprintIdentity], list[_Candidate], frozenset[str]]:
    """Read the catalog's ``application`` entries.

    Returns
    -------
    tuple[dict[str, BlueprintIdentity], list[_Candidate], frozenset[str]]
        The current producer reference of each entry that emits a blueprint, keyed
        by the name outputs record it under; the blueprint files that exist where a
        standalone run of such an entry publishes it; and the names of the entries
        that could not be loaded (as the catalog names them, since an unreadable
        entry has no blueprint name to give).
    """
    from cstar.applications.core import get_application
    from cstar.execution.file_system import JobFileSystemManager
    from cstar.orchestration.serialization import deserialize

    app = get_application(application)
    current: dict[str, BlueprintIdentity] = {}
    candidates: list[_Candidate] = []
    unloadable: list[str] = []
    unlocatable: list[str] = []

    for name in catalog.blueprint_names(application):
        try:
            blueprint = deserialize(
                catalog.blueprint_path(application, name), app.blueprint
            )
        except Exception:  # a file the user edits: any way it can be unreadable
            unloadable.append(name)
            continue

        # Not guarded: a failing hook is a broken application or environment, which
        # must not look like an entry that emitted nothing.
        emitted = app.emitted_blueprint(blueprint)
        if emitted is None:
            continue
        current[emitted.producer.name] = emitted.producer

        try:
            published = (
                JobFileSystemManager(blueprint.effective_working_dir).output_dir
                / emitted.filename
            )
            exists = published.is_file()
        except (OSError, ValueError):  # e.g. an unreadable or oddly named directory
            unlocatable.append(name)
            continue
        if exists:
            candidates.append(_Candidate(published, "", "", emitted.producer.name))

    _log_skipped("catalog entries could not be loaded and were skipped", unloadable)
    _log_skipped(
        "catalog entries have no readable working directory; their standalone "
        "runs were skipped",
        unlocatable,
    )
    return current, candidates, frozenset(unloadable)


def _default_dir_candidates(application: str) -> list[_Candidate]:
    """List the blueprint files in the output directory of each standalone run
    under the data home's default run directory of ``application``.

    The directory of each earlier name of the application is listed too. One
    level only: the run directories, then the files in each one's output directory.
    """
    from cstar.base.application_names import legacy_names
    from cstar.execution.file_system import JobFileSystemManager, StateDirectoryManager

    runs_dir = StateDirectoryManager.blueprint_runs_dir()
    candidates: list[_Candidate] = []
    unreadable: list[Path] = []
    for app_name in (application, *legacy_names(application)):
        app_dir = runs_dir / app_name
        try:
            run_dirs = sorted(p for p in app_dir.iterdir() if p.is_dir())
        except FileNotFoundError:
            continue
        except OSError:
            unreadable.append(app_dir)
            continue
        for run_dir in run_dirs:
            output_dir = JobFileSystemManager(run_dir).output_dir
            try:
                files = sorted([*output_dir.glob("*.yaml"), *output_dir.glob("*.yml")])
            except OSError:
                unreadable.append(output_dir)
                continue
            candidates.extend(_Candidate(f, "", "", run_dir.name) for f in files)
    _log_skipped(
        "default run directories could not be read and were skipped", unreadable
    )
    return candidates


def _step_candidates(
    runs: Sequence[_RunOrigin],
    workplans: Sequence["LiveWorkplan | None"],
    application: str,
) -> tuple[list[_Candidate], list[str], list[str]]:
    """List the blueprint files in the output directories of the ``application``
    steps of the runs' workplans, in the order of ``runs``.

    ``workplans`` are the runs' own, in the same order; ``None`` marks one that
    could not be read.

    Returns
    -------
    tuple[list[_Candidate], list[str], list[str]]
        The files found; the ids of the runs whose workplan could not be read; and
        the ids of the runs with an output directory that could not be listed.
    """
    candidates: list[_Candidate] = []
    unreadable: list[str] = []
    denied: list[str] = []
    for run, workplan in zip(runs, workplans, strict=True):
        if workplan is None:  # e.g. the run was purged
            unreadable.append(run.run_id)
            continue
        for step in workplan.steps:
            if step.application != application:
                continue
            output_dir = step.fsm.output_dir
            files = sorted([*output_dir.glob("*.yaml"), *output_dir.glob("*.yml")])
            if not files and run.run_id not in denied:
                # glob swallows a listing error; an unlistable directory is
                # told apart from an empty or absent one by listing it
                try:
                    next(iter(output_dir.iterdir()), None)
                except PermissionError:
                    denied.append(run.run_id)
                except OSError:  # absent, or not a directory: nothing to list
                    pass
            candidates.extend(
                _Candidate(path, run.run_id, step.name, "", run.where) for path in files
            )
    return candidates, unreadable, denied


async def _run_candidates(application: str) -> list[_Candidate]:
    """Find the blueprint files in the output directories of the ``application``
    steps of every tracked workplan run, in run-id order.
    """
    from cstar.base.utils import MAX_CONCURRENCY
    from cstar.orchestration.orchestration import LiveWorkplan
    from cstar.orchestration.tracking import TrackingRepository

    runs = sorted(
        await TrackingRepository().list_latest_runs(), key=lambda run: run.run_id
    )
    # a run whose directory holds no transformed workplan is as unreadable as one
    # whose workplan fails to load
    readable: list[WorkplanRun] = []
    paths: list[Path] = []
    unlocated: list[str] = []
    for run in runs:
        if (path := run.try_trx_workplan_path()) is None:
            unlocated.append(run.run_id)
        else:
            paths.append(path)
            readable.append(run)
    workplans = await LiveWorkplan.load_all(paths, MAX_CONCURRENCY)

    # Listing each step's directory blocks, so it runs off the event loop.
    candidates, unreadable, denied = await asyncio.to_thread(
        _step_candidates,
        [_RunOrigin(run.run_id) for run in readable],
        workplans,
        application,
    )

    _log_skipped(
        "runs have no readable workplan and were skipped",
        sorted([*unlocated, *unreadable]),
    )
    _log_skipped("runs have an unreadable output directory", sorted(denied))
    return candidates


def _untracked_records(
    tracked: Sequence["WorkplanRun"],
) -> tuple[list["ManifestRecord"], list[Path], list[str]]:
    """Scan the run directories for the workplan runs this machine does not track.

    Reads one manifest per run directory, as `cstar run ls --all` does, and
    the manifest of each untracked run again to find its transformed workplan.

    Parameters
    ----------
    tracked : Sequence[WorkplanRun]
        Every workplan run tracked on this machine; a found run in the directory
        of one of them, or with its uuid, is that run.

    Returns
    -------
    tuple[list[ManifestRecord], list[Path], list[str]]
        The untracked runs whose transformed workplan was found, in run-id order;
        their workplans, in the same order; and the ids of the runs whose
        directory holds no readable transformed workplan.
    """
    from cstar.base.exceptions import CstarError
    from cstar.orchestration.index import (
        ManifestRecord,
        RunIndex,
        untracked_locations,
    )

    # a standalone blueprint run has no workplan steps to list
    found = [loc for loc in RunIndex().locations() if loc.kind == "workplan"]
    # a run kept in more than one place is one run; the project's copy, found
    # after the data home's, is the durable one
    found = list({loc.uuid: loc for loc in found}.values())
    records = sorted(
        (ManifestRecord(loc) for loc in untracked_locations(found, tracked)),
        key=lambda record: record.run_id,
    )
    readable: list[ManifestRecord] = []
    paths: list[Path] = []
    unlocated: list[str] = []
    for record in records:
        try:
            paths.append(record.trx_workplan_path)
        except CstarError:
            unlocated.append(record.run_id)
        else:
            readable.append(record)
    return readable, paths, unlocated


async def _untracked_run_candidates(application: str) -> list[_Candidate]:
    """Find the blueprint files in the output directories of the ``application``
    steps of every workplan run in the run directories (the data home and the
    project's runs area) that this machine does not track, in run-id order.
    """
    from cstar.base.utils import MAX_CONCURRENCY
    from cstar.orchestration.index import where_kept
    from cstar.orchestration.orchestration import LiveWorkplan
    from cstar.orchestration.tracking import TrackingRepository

    tracked = await TrackingRepository().list_latest_runs()
    try:
        # Scanning the run directories blocks, so it runs off the event loop.
        records, paths, unlocated = await asyncio.to_thread(_untracked_records, tracked)
    except Exception as ex:  # a failed scan must not lose the catalog and tracked rows
        logger.warning(
            "The untracked runs could not be scanned and were skipped: %s", ex
        )
        logger.debug("The scan of the untracked runs failed", exc_info=True)
        return []
    workplans = await LiveWorkplan.load_all(paths, MAX_CONCURRENCY)
    candidates, unreadable, denied = await asyncio.to_thread(
        _step_candidates,
        [_RunOrigin(r.run_id, where_kept(r.location)) for r in records],
        workplans,
        application,
    )

    # The scan was asked for, so a run it cannot read is said, not hidden.
    if skipped := sorted([*unlocated, *unreadable]):
        logger.warning(
            "%d untracked %s no readable workplan and %s skipped: %s",
            len(skipped),
            "run has" if len(skipped) == 1 else "runs have",
            "was" if len(skipped) == 1 else "were",
            ", ".join(skipped),
        )
    if denied:
        logger.warning(
            "%d untracked %s an unreadable output directory and %s skipped: %s",
            len(denied),
            "run has" if len(denied) == 1 else "runs have",
            "was" if len(denied) == 1 else "were",
            ", ".join(sorted(denied)),
        )
    return candidates


async def _no_candidates() -> list[_Candidate]:
    """Stand in for a scan that was not asked for."""
    return []


def _compare(recorded: BlueprintIdentity, current: BlueprintIdentity) -> OutputStatus:
    """Compare an output's recorded producer with the catalog entry's current one.

    A content hash recorded under another scheme than the current one was computed
    by another recipe, so the two cannot be compared.
    """
    if digest_scheme(recorded.content_hash) != digest_scheme(current.content_hash):
        return OutputStatus.UNVERIFIED
    return OutputStatus.CURRENT if recorded == current else OutputStatus.CHANGED


def _describe(
    candidates: Sequence[_Candidate],
    application: str,
    current: Mapping[str, BlueprintIdentity],
    unloadable: Collection[str],
) -> list[BlueprintOutput]:
    """Describe the candidates that are blueprints, one output per file.

    A recorded producer that is not among the ``current`` ones reads as
    uncataloged, unless it names one of the ``unloadable`` entries: that one is in
    the catalog, so the output is unverified.
    """
    outputs: list[BlueprintOutput] = []
    seen: set[Path] = set()
    not_blueprints: list[Path] = []
    malformed: list[Path] = []

    for candidate in candidates:
        resolved = candidate.path.resolve()
        if resolved in seen:
            continue
        seen.add(resolved)

        try:
            data = yaml.safe_load(candidate.path.read_text(encoding="utf-8"))
            core = BlueprintCore.model_validate(data)
        except (OSError, ValueError, yaml.YAMLError):
            not_blueprints.append(candidate.path)
            continue

        # The provenance is read apart, so a malformed one costs only the
        # file's verification, not the file.
        try:
            provenance = Provenance.model_validate(data.get("provenance") or {})
        except ValidationError:
            malformed.append(candidate.path)
            provenance = Provenance()

        recorded = next(
            (
                ref
                for ref in provenance.derived_from
                if isinstance(ref, BlueprintIdentity) and ref.application == application
            ),
            None,
        )
        if recorded is None:
            producer = BlueprintIdentity(
                kind="Blueprint",
                application=application,
                name=candidate.producer_name or core.name,
            )
            status = OutputStatus.UNVERIFIED
        else:
            producer = recorded
            if recorded.name in current:
                status = _compare(recorded, current[recorded.name])
            elif recorded.name in unloadable:
                status = OutputStatus.UNVERIFIED
            else:
                status = OutputStatus.UNCATALOGED

        outputs.append(
            BlueprintOutput(
                path=candidate.path,
                name=core.name,
                application=core.application,
                producer=producer,
                status=status,
                generated_at=provenance.generated_at,
                run_id=candidate.run_id,
                step=candidate.step,
                where=candidate.where,
            )
        )

    _log_skipped("files are not blueprints and were skipped", not_blueprints)
    _log_skipped("blueprints have a malformed provenance and are unverified", malformed)
    return sorted(outputs, key=_recency, reverse=True)


async def find_blueprint_outputs(
    catalog: "LayeredCatalog", application: str, *, untracked: bool = False
) -> list[BlueprintOutput]:
    """Find the blueprints emitted by runs of the ``application``.

    Read-only, and without walking directories: a standalone run of a catalog
    entry is found where the application publishes the blueprint under the
    entry's working directory; any other standalone run in the data home's
    default run directories by one listing of each run's output directory (its
    producer is uncataloged unless it is a catalog entry); and a workplan run
    through run tracking, in the output directory of each of its ``application``
    steps. With ``untracked``, the run directories of the data home and the
    project's runs area are scanned too, one manifest per run, for the workplan
    runs this machine does not track. Nothing is written into the catalog.

    Parameters
    ----------
    catalog : LayeredCatalog
        The catalog whose entries are the producers.
    application : str
        The producing application, e.g. ``forge``. An earlier name of an
        application is read as its current name.
    untracked : bool
        Whether to scan the run directories for workplan runs this machine does
        not track: runs kept only in the project's runs area, attached elsewhere,
        or left in the data home after its state was reset. Their outputs carry
        `BlueprintOutput.where`.

    Returns
    -------
    list[BlueprintOutput]
        The emitted blueprints, newest first; those that record no time last.
        Equally recent ones keep the order they were found in: standalone runs
        of entries, then other standalone runs in the data home, then tracked
        workplan runs by run id, then untracked ones by run id. A file found
        more than once is listed once, as its first finder describes it.

    Raises
    ------
    ValueError
        If ``application`` is not a registered application.

    Notes
    -----
    Entries are matched to outputs by the producer name the application's
    ``emitted_blueprint`` reports. An entry that cannot be loaded, a run whose
    workplan cannot be read (it was purged, say) and a file that is not a
    blueprint are skipped, each kind noted in one debug message. An output whose
    recorded producer is an entry that could not be loaded (matched by the entry's
    name in the catalog, as its own blueprint name is unreadable) reads as
    `OutputStatus.UNVERIFIED`, not `OutputStatus.UNCATALOGED`: the entry exists,
    only the output cannot be checked against it. An error in the application's
    ``emitted_blueprint`` is not skipped but propagates.
    """
    # The step and provenance applications compared against below are canonical
    # (the models canonicalise them on load), so the parameter must be too.
    application = canonical_application(application)
    # Loading the entries (the application's first use imports its dependencies)
    # and reading the files block, so they run off the event loop: the wizard
    # awaits this on the kernel's loop. The scans do not depend on each other,
    # so they overlap.
    (
        (current, candidates, unloadable),
        default_candidates,
        run_candidates,
        untracked_candidates,
    ) = await asyncio.gather(
        asyncio.to_thread(_entry_candidates, catalog, application),
        asyncio.to_thread(_default_dir_candidates, application),
        _run_candidates(application),
        _untracked_run_candidates(application) if untracked else _no_candidates(),
    )
    candidates.extend(default_candidates)
    candidates.extend(run_candidates)
    candidates.extend(untracked_candidates)
    return await asyncio.to_thread(
        _describe, candidates, application, current, unloadable
    )
