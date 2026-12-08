"""Compress a run's data files in place, as a `CompressBlueprint` says.

`compress_run` matches the run's data files to the blueprint's settings,
compresses them in a process pool (each into `<name>.partial`, verified against
its source before it replaces it), and records the new sizes in the run's step
records, each file as it finishes, so a killed run leaves the files it finished
recorded. Whatever happens to one file, the outcomes gathered so far are always
recorded and reported. The report at the run root gathers the files of every
pass; a pass that compresses nothing leaves it as it was.
"""

import multiprocessing
import os
import typing as t
from collections.abc import Iterator, Sequence
from concurrent.futures import ProcessPoolExecutor, as_completed
from dataclasses import dataclass, field
from pathlib import Path

import yaml

from cstar.applications.compress.blueprint import CompressBlueprint, FileTypeSettings
from cstar.applications.compress.detect import (
    Candidate,
    DataFile,
    FileType,
    FileTypeDetector,
)
from cstar.base.application_names import canonical_application
from cstar.base.env import ENV_CSTAR_ALLOW_LOGIN_NODE_RUN
from cstar.base.log import get_logger
from cstar.base.netcdf_compress import (
    VERIFIED_RECORDS,
    Encoding,
    compress_netcdf,
    verify_compressed,
)
from cstar.execution.file_system import write_text_atomic
from cstar.orchestration.manifest import (
    Product,
    RunManifest,
    fold_step_records,
    manifest_lock,
    product_digest,
    read_run_manifest,
    update_products,
)

if t.TYPE_CHECKING:
    from cstar.system.manager import OutsideSchedulerJob

log = get_logger(__name__)

PARTIAL_SUFFIX: t.Final[str] = ".partial"
"""Appended to a file being written; renamed away once verified."""
ORIGINALS_DIR_NAME: t.Final[str] = "uncompressed_originals"
"""Where originals are kept, under the run root, when they are not deleted."""
REPORT_NAME: t.Final[str] = "compress-report.yaml"
"""The per-file report at the run root, merged across passes."""
COMPRESSION_KEY: t.Final[str] = "compression"
"""The product metadata key recording how a file was compressed."""
_SKIPPED_DIRS: t.Final[frozenset[str]] = frozenset(
    {"input", "temp_output", ORIGINALS_DIR_NAME}
)
"""Step directories never searched for data files: staged inputs, per-rank
pieces, and kept originals."""


@dataclass
class FileJob:
    """One file to compress, as handed to a worker process."""

    step: str
    step_root: Path
    relative_path: str
    file_type: str
    encoding: Encoding
    originals_dir: Path | None
    """Where to move the original; `None` deletes it."""


@dataclass
class FileOutcome:
    """What happened to one file."""

    step: str
    relative_path: str
    file_type: str
    status: t.Literal["compressed", "failed"]
    size_before: int
    size_after: int = 0
    reduced: list[str] = field(default_factory=list)
    problems: list[str] = field(default_factory=list)


def _canonical(manifest: RunManifest) -> dict[str, str]:
    """The canonical application of each step, by step name."""
    return {e.name: canonical_application(e.application) for e in manifest.steps}


def _walk_data_candidates(step_root: Path) -> Iterator[tuple[str, int]]:
    """The `*.nc` files under a step root that has recorded no products.

    Symlinks and the staged-input, per-rank and kept-originals directories are skipped.
    """
    for dirpath, dirnames, filenames in os.walk(step_root):
        here = Path(dirpath)
        dirnames[:] = sorted(
            d
            for d in dirnames
            if d not in _SKIPPED_DIRS and not (here / d).is_symlink()
        )
        for name in sorted(filenames):
            path = here / name
            if name.endswith(".nc") and not path.is_symlink():
                yield path.relative_to(step_root).as_posix(), path.stat().st_size


def run_data_files(
    root: Path, manifest: RunManifest, detector: FileTypeDetector
) -> list[DataFile]:
    """The data files of a run's completed steps.

    A step's recorded products are its files, each with its recorded kind; a
    step recorded without products (C-Star 0.17 and earlier) is searched for
    `*.nc` files instead.

    Parameters
    ----------
    root : Path
        The run root.
    manifest : RunManifest
        The run manifest, with step records folded in.
    detector : FileTypeDetector
        Reads the headers.

    Returns
    -------
    list[DataFile]
    """
    applications = _canonical(manifest)
    candidates: list[Candidate] = []
    for entry in manifest.steps:
        if entry.record is None or entry.record.outcome != "completed":
            log.warning(
                f"Step {entry.name!r} did not complete; its files are left as they are"
            )
            continue
        step_root = root / entry.working_dir
        application = applications[entry.name]
        if entry.record.products:
            candidates.extend(
                Candidate(
                    entry.name,
                    application,
                    step_root,
                    p.path,
                    p.size_bytes or (step_root / p.path).stat().st_size,
                    p.kind,
                )
                for p in entry.record.products
                if (step_root / p.path).is_file()
            )
        else:
            candidates.extend(
                Candidate(entry.name, application, step_root, rel, size)
                for rel, size in _walk_data_candidates(step_root)
            )
    return detector.data_files(candidates)


def settings_for(
    data_file: DataFile, file_types: Sequence[FileTypeSettings]
) -> FileTypeSettings | None:
    """The most specific settings whose application and match fit a file, or `None`.

    Among the settings that match, the one requiring the most variables wins
    (a type split from the same template requires the variables that tell it
    from its siblings); ties go to the earlier entry.
    """
    matching = [
        s
        for s in file_types
        if canonical_application(s.application) == data_file.application
        and s.match.matches(data_file.relative_path, data_file.header)
    ]
    return max(matching, key=lambda s: len(s.match.requires_variables), default=None)


def default_settings(file_type: FileType, protected: Sequence[str]) -> FileTypeSettings:
    """The settings `cstar run compress` proposes for a detected type, before any answer."""
    return FileTypeSettings(
        name=file_type.name,
        application=file_type.application,
        match=file_type.match,
        protected=list(protected),
    )


def _compress_one(job: FileJob) -> FileOutcome:
    """Compress, verify and replace one file (runs in a worker process).

    Whatever goes wrong, from reading the source to the final rename, becomes a
    `failed` outcome: one bad file must not stop the others, and the caller
    must learn of every file it touched. An original already moved aside when
    the rename fails is moved back, so a failed file is always where it was.
    """
    src = job.step_root / job.relative_path
    partial = src.with_name(src.name + PARTIAL_SUFFIX)
    kept = (
        None
        if job.originals_dir is None
        else job.originals_dir / job.step / job.relative_path
    )
    outcome = FileOutcome(job.step, job.relative_path, job.file_type, "failed", 0)
    try:
        outcome.size_before = src.stat().st_size
        result = compress_netcdf(src, partial, job.encoding)
        problems = verify_compressed(src, partial, job.encoding)
        if problems:
            partial.unlink(missing_ok=True)
            outcome.problems = problems
            return outcome
        if kept is not None:
            kept.parent.mkdir(parents=True, exist_ok=True)
            os.replace(src, kept)
        try:
            os.replace(partial, src)
        except OSError:
            if kept is not None and not src.exists():
                os.replace(kept, src)
            raise
        outcome.status = "compressed"
        outcome.size_after = src.stat().st_size
        outcome.reduced = list(result.reduced)
    except Exception as ex:
        partial.unlink(missing_ok=True)
        outcome.problems.append(f"{type(ex).__name__}: {ex}")
        if not src.exists():
            where = (
                f"moved to {kept}" if kept is not None and kept.exists() else "missing"
            )
            outcome.problems.append(f"original {where}")
    return outcome


def plan_jobs(
    blueprint: CompressBlueprint, files: Sequence[DataFile]
) -> tuple[list[FileJob], list[DataFile]]:
    """Match the run's files to the blueprint's settings.

    Returns
    -------
    tuple[list[FileJob], list[DataFile]]
        The files to compress, and the files no settings match.
    """
    root = blueprint.run
    originals = None if blueprint.originals == "delete" else root / ORIGINALS_DIR_NAME
    jobs, unmatched = [], []
    for data_file in files:
        settings = settings_for(data_file, blueprint.file_types)
        if settings is None:
            unmatched.append(data_file)
        elif settings.compress and data_file.header.deflated:
            log.info(
                f"{data_file.step}/{data_file.relative_path} is already compressed"
            )
        elif settings.compress:
            jobs.append(
                FileJob(
                    step=data_file.step,
                    step_root=data_file.step_root,
                    relative_path=data_file.relative_path,
                    file_type=settings.name,
                    encoding=settings.encoding(blueprint.deflate_level),
                    originals_dir=originals,
                )
            )
    return jobs, unmatched


def _record(root: Path, run_id: str, outcomes: Sequence[FileOutcome]) -> int:
    """Record the compressed files' sizes, digests and compression in the step records.

    A product whose values changed (float32) gets a fresh digest; a lossless
    rewrite keeps its digest, which does not depend on the encoding. Digests
    (a bounded read per file) are computed before the manifest lock is taken.

    Returns
    -------
    int
        The number of products updated.
    """
    done = {(o.step, o.relative_path): o for o in outcomes if o.status == "compressed"}
    if not done:
        return 0
    manifest = read_run_manifest(root)
    if manifest is None:
        return 0
    step_dirs = {e.name: e.working_dir for e in manifest.steps}
    digests = {
        key: product_digest(root / step_dirs[key[0]] / key[1])
        for key, o in done.items()
        if o.reduced and key[0] in step_dirs
    }

    def update(step: str, product: Product) -> bool:
        outcome = done.get((step, product.path))
        if outcome is None:
            return False
        product.size_bytes = outcome.size_after
        if product.digest and (step, product.path) in digests:
            product.digest = digests[step, product.path]
        product.metadata[COMPRESSION_KEY] = (
            f"netcdf4;float32 x{len(outcome.reduced)}"
            if outcome.reduced
            else "netcdf4;lossless"
        )
        return True

    with manifest_lock(run_id):
        return update_products(root, update)


def _file_entry(outcome: FileOutcome) -> dict[str, t.Any]:
    """One file's entry in the report."""
    return {
        "step": outcome.step,
        "path": outcome.relative_path,
        "type": outcome.file_type,
        "status": outcome.status,
        "bytes_before": outcome.size_before,
        "bytes_after": outcome.size_after,
        "float32_variables": len(outcome.reduced),
        **({"problems": outcome.problems} if outcome.problems else {}),
    }


def _is_entry(entry: object) -> t.TypeGuard[dict[str, t.Any]]:
    """Whether an earlier report's file entry has the fields the merge reads."""
    return (
        isinstance(entry, dict)
        and isinstance(entry.get("step"), str)
        and isinstance(entry.get("path"), str)
        and entry.get("status") in ("compressed", "failed")
        and type(entry.get("bytes_before")) is int
        and type(entry.get("bytes_after")) is int
    )


def _earlier_entries(path: Path) -> list[dict[str, t.Any]]:
    """The file entries of the report an earlier pass wrote, if there is one.

    A report whose content cannot be parsed, and an entry without the fields
    the merge reads, are passed over with a warning: record-keeping never stops
    a run. Any other error reading it (a permission or I/O error) is raised, so
    the caller leaves the report as it is rather than replacing it.
    """
    try:
        report = yaml.safe_load(path.read_text())
    except FileNotFoundError:
        return []
    except (yaml.YAMLError, UnicodeDecodeError) as ex:
        log.warning(f"Could not parse {path} ({ex}); this pass's report replaces it")
        return []
    files = report.get("files") if isinstance(report, dict) else None
    if not isinstance(files, list):
        log.warning(f"{path} has no list of files; this pass's report replaces it")
        return []
    entries = [e for e in files if _is_entry(e)]
    if dropped := len(files) - len(entries):
        log.warning(f"Dropped {dropped} unreadable file entries from {path}")
    return entries


def _write_report(
    root: Path, outcomes: Sequence[FileOutcome], unmatched: Sequence[DataFile]
) -> None:
    """Merge this pass's outcomes into the report at the run root.

    This pass's outcome for a file replaces an earlier pass's entry for it,
    other earlier entries are kept, and the summary is counted from the merged
    entries; `unmatched` is this pass's. A pass with no outcomes leaves an
    existing report as it was.
    """
    path = root / REPORT_NAME
    if not outcomes and path.exists():
        log.info(f"Nothing compressed in this pass; kept {path} as it was")
        return
    merged: dict[tuple[str, str], dict[str, t.Any]] = {}
    for entry in [*_earlier_entries(path), *map(_file_entry, outcomes)]:
        # a file this pass reports replaces its earlier entry, in place
        merged[entry["step"], entry["path"]] = entry
    files = list(merged.values())
    done = [e for e in files if e["status"] == "compressed"]
    before = sum(e["bytes_before"] for e in done)
    after = sum(e["bytes_after"] for e in done)
    report = {
        "summary": {
            "compressed": len(done),
            "failed": sum(e["status"] == "failed" for e in files),
            "unmatched": len(unmatched),
            "bytes_before": before,
            "bytes_after": after,
            "ratio": round(before / after, 2) if after else None,
            "verified": VERIFIED_RECORDS,
        },
        "files": files,
        "unmatched": [f"{f.step}/{f.relative_path}" for f in unmatched],
    }
    write_text_atomic(path, yaml.safe_dump(report, sort_keys=False))
    log.info(f"Wrote {path}")


def login_node_warning(where: "OutsideSchedulerJob", submit_hint: str) -> str:
    """The warning for compressing outside a scheduler job.

    Parameters
    ----------
    where : OutsideSchedulerJob
        Where the process runs (`outside_scheduler_job`).
    submit_hint : str
        How to submit the compression as a job from the caller's interface;
        offered only on a system C-Star can submit to.
    """
    allocation = "run it inside an allocation (salloc, qsub -I)"
    if where.certain:
        place = f"on a login node of {where.system}"
        remedy = f"{submit_hint}, {allocation}"
    else:
        place = (
            f"outside a scheduler job on a machine with a {where.unsupported_scheduler} "
            f"scheduler, which the system {where.system} cannot submit to"
        )
        remedy = allocation
    return (
        f"This compresses {place}. Login nodes may stop long or memory-heavy "
        f"processes: {remedy}, or keep the session alive with tmux or screen "
        f"(closing the SSH session stops it). Set {ENV_CSTAR_ALLOW_LOGIN_NODE_RUN}=1 "
        "to silence this warning."
    )


def _remove_partials(files: Sequence[DataFile]) -> int:
    """Remove the `.partial` files an interrupted run left next to its data files.

    One stat per listed file, no directory walk. Two compress runs of the same
    run at once would remove each other's in-progress copies (that file then
    fails verification and keeps its original).

    Returns
    -------
    int
        The number of files removed.
    """
    removed = 0
    for f in files:
        partial = f.path.with_name(f.path.name + PARTIAL_SUFFIX)
        if partial.is_file():
            partial.unlink()
            removed += 1
    return removed


def compress_run(blueprint: CompressBlueprint) -> list[FileOutcome]:
    """Compress the data files of a run as the blueprint says.

    Each file is recorded in the step records as it finishes, and the report
    covers every file whose outcome is known, even when the pool is interrupted
    part way, along with the files earlier passes reported. Unfinished
    `.partial` files an earlier interrupted run left are removed first.

    Parameters
    ----------
    blueprint : CompressBlueprint
        The run and the per-type settings.

    Returns
    -------
    list[FileOutcome]
        One outcome per file compressed or attempted.
    """
    root = blueprint.run
    manifest = read_run_manifest(root)
    if manifest is None:
        msg = f"{str(root)!r} holds no run manifest"
        raise FileNotFoundError(msg)
    fold_step_records(manifest, root)

    files = run_data_files(root, manifest, FileTypeDetector())
    if n := _remove_partials(files):
        log.info(
            f"Removed {n} unfinished {PARTIAL_SUFFIX} file(s) left by an interrupted run"
        )
    jobs, unmatched = plan_jobs(blueprint, files)
    for f in unmatched:
        log.warning(
            f"No file type in the blueprint matches {f.step}/{f.relative_path}; left as it is"
        )
    log.info(f"Compressing {len(jobs)} file(s) with {blueprint.workers} worker(s)")

    outcomes: list[FileOutcome] = []
    unrecorded: list[FileOutcome] = []
    record_error: Exception | None = None

    def record() -> Exception | None:
        """Record the finished files not yet recorded; the error if that fails."""
        try:
            _record(root, manifest.run_id, unrecorded)
        except Exception as ex:
            return ex
        unrecorded.clear()
        return None

    try:
        # one start method everywhere: Linux forks on Python 3.12/3.13 and uses
        # forkserver on 3.14, macOS spawns, and spawn is the one the tests run
        with ProcessPoolExecutor(
            max_workers=blueprint.workers,
            mp_context=multiprocessing.get_context("spawn"),
        ) as pool:
            # results are taken as they finish, so a broken pool loses none
            futures = [pool.submit(_compress_one, job) for job in jobs]
            for future in as_completed(futures):
                outcome = future.result()
                outcomes.append(outcome)
                if outcome.status == "compressed":
                    log.info(
                        f"{outcome.step}/{outcome.relative_path}: "
                        f"{outcome.size_before:,} -> {outcome.size_after:,} bytes"
                    )
                    unrecorded.append(outcome)
                    # after one failure (a held lock costs its full timeout each
                    # time) the rest wait for the single attempt at the end
                    if record_error is None and (record_error := record()):
                        log.debug(
                            f"Recording files as they finish failed ({record_error}); "
                            "the rest are recorded at the end"
                        )
                else:
                    log.error(
                        f"{outcome.step}/{outcome.relative_path} kept: {outcome.problems}"
                    )
    finally:
        # record-keeping never stops the run, nor the report of what happened
        if unrecorded and (error := record()):
            log.warning(
                f"The step records of {manifest.run_id!r} were not updated for "
                f"{len(unrecorded)} file(s): {error}"
            )
        try:
            _write_report(root, outcomes, unmatched)
        except Exception as ex:
            log.warning(f"{root / REPORT_NAME} was not updated: {ex}")
    return outcomes
