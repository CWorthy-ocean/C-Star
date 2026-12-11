"""Tests of `Launcher.step_report`, the one reader of a step's own files for status."""

from datetime import UTC, datetime, timedelta
from pathlib import Path

import pytest

from cstar.orchestration.launch.local import LocalLauncher
from cstar.orchestration.launch.pbs import PBSLauncher
from cstar.orchestration.manifest import (
    STEP_PROGRESS_NAME,
    STEP_RECORD_NAME,
    ExecutionFacts,
    StepProgress,
    StepRecord,
    write_step_progress,
    write_step_record,
)
from cstar.orchestration.models import BlueprintIdentity
from cstar.orchestration.orchestration import ProcessHandle, StepReport

SUBMITTED = datetime(2026, 10, 15, 12, 0, tzinfo=UTC)
JOB = "4012999.desched1"


def _handle(step_dir: Path | str, *, launcher: str = PBSLauncher.name) -> ProcessHandle:
    return ProcessHandle(
        pid=JOB,
        name="step",
        run_id="r",
        launcher_name=launcher,
        submitted_at=SUBMITTED,
        step_dir=Path(step_dir).as_posix() if step_dir else "",
    )


def _progress(started_at: datetime, job_id: str = JOB) -> StepProgress:
    return StepProgress(
        run_id="r",
        step="step",
        execution=ExecutionFacts(scheduler="pbs", job_id=job_id),
        started_at=started_at,
        phase="started",
    )


def _record(started_at: datetime, job_id: str = JOB) -> StepRecord:
    return StepRecord(
        step="step",
        application="hello_world",
        blueprint=BlueprintIdentity(
            kind="Blueprint", application="hello_world", name="bp"
        ),
        outcome="completed",
        start_at=started_at,
        finished_at=started_at + timedelta(minutes=1),
        execution=ExecutionFacts(scheduler="pbs", job_id=job_id),
    )


def test_a_handle_without_a_step_dir_cannot_be_reported_on() -> None:
    """Verify an old sentinel, which names no directory, gives `None`."""
    assert PBSLauncher.step_report(_handle("")) is None


def test_a_directory_with_no_files_holds_nothing(tmp_path: Path) -> None:
    """Verify looking and finding nothing is a report, not `None`."""
    assert PBSLauncher.step_report(_handle(tmp_path)) == StepReport(None, None, False)


def test_the_marker_and_the_record_of_the_submission_are_kept(tmp_path: Path) -> None:
    """Verify both files of this job are returned."""
    ran = SUBMITTED + timedelta(minutes=2)
    write_step_progress(tmp_path, _progress(ran))
    write_step_record(tmp_path, _record(ran))

    report = PBSLauncher.step_report(_handle(tmp_path))

    assert report is not None
    assert report.progress == _progress(ran)
    assert report.record == _record(ran)


def test_a_marker_of_an_earlier_submission_is_dropped(tmp_path: Path) -> None:
    """Verify a marker an earlier job left is not this job's, and does not hide
    the record that is.
    """
    write_step_progress(tmp_path, _progress(SUBMITTED - timedelta(hours=1), "4012001"))
    ran = SUBMITTED + timedelta(minutes=2)
    write_step_record(tmp_path, _record(ran))

    report = PBSLauncher.step_report(_handle(tmp_path))

    assert report is not None
    assert report.progress is None
    assert report.record == _record(ran)


def test_a_marker_that_names_another_job_is_dropped(tmp_path: Path) -> None:
    """Verify a marker of a later-started other job (or none) is not this job's."""
    write_step_progress(
        tmp_path, _progress(SUBMITTED + timedelta(minutes=1), "5.desched1")
    )

    assert PBSLauncher.step_report(_handle(tmp_path)) == StepReport(None, None, False)


def test_a_local_step_is_matched_on_time_alone(tmp_path: Path) -> None:
    """Verify a local step's marker, which names no job, is kept."""
    ran = SUBMITTED + timedelta(seconds=3)
    progress = StepProgress(
        run_id="r",
        step="step",
        execution=ExecutionFacts(),
        started_at=ran,
        phase="staged",
        staged_at=ran,
    )
    write_step_progress(tmp_path, progress)

    report = LocalLauncher.step_report(_handle(tmp_path, launcher=LocalLauncher.name))

    assert report == StepReport(progress, None, True)


@pytest.mark.parametrize("name", [STEP_PROGRESS_NAME, STEP_RECORD_NAME])
def test_an_unreadable_file_counts_as_absent(tmp_path: Path, name: str) -> None:
    """Verify a corrupt file is logged at debug and read as not there."""
    ran = SUBMITTED + timedelta(minutes=2)
    write_step_progress(tmp_path, _progress(ran))
    write_step_record(tmp_path, _record(ran))
    (tmp_path / name).write_text("{not: [valid")

    report = PBSLauncher.step_report(_handle(tmp_path))

    assert report is not None
    assert (report.progress is None) is (name == STEP_PROGRESS_NAME)
    assert (report.record is None) is (name == STEP_RECORD_NAME)


def _staged(tmp_path: Path, scenario: str) -> bool | None:
    """The `staged` of a report on a directory in `scenario`, read for a job that
    did not write its marker (job `JOB`; the files are of job `4.desched1`).
    """
    earlier = SUBMITTED - timedelta(hours=1)
    if scenario in ("staged", "started"):
        progress = _progress(earlier, "4.desched1")
        progress.phase = "staged" if scenario == "staged" else "started"
        write_step_progress(tmp_path, progress)
    elif scenario == "record-only":
        write_step_record(tmp_path, _record(earlier, "4.desched1"))
    elif scenario == "unreadable":
        (tmp_path / STEP_PROGRESS_NAME).write_text("{not: [valid")
    report = PBSLauncher.step_report(_handle(tmp_path))
    assert report is not None
    return report.staged


@pytest.mark.parametrize(
    ("scenario", "staged"),
    [
        ("staged", True),
        ("started", False),
        ("nothing", False),
        ("record-only", None),
        ("unreadable", None),
    ],
)
def test_staged_describes_the_directory_whoever_wrote_the_marker(
    tmp_path: Path, scenario: str, staged: bool | None
) -> None:
    """Verify `staged` reads the marker of an earlier submission, and is `None`
    when it cannot be told.
    """
    assert _staged(tmp_path, scenario) is staged


def test_an_earlier_marker_is_not_evidence_but_still_stages_the_directory(
    tmp_path: Path,
) -> None:
    """Verify the marker of an earlier job is dropped from `progress`, while
    `staged` still says the directory is staged.
    """
    progress = _progress(SUBMITTED - timedelta(hours=1), "4.desched1")
    progress.phase = "staged"
    write_step_progress(tmp_path, progress)

    report = PBSLauncher.step_report(_handle(tmp_path))

    assert report is not None
    assert report.progress is None
    assert report.staged is True
