"""Tests of `cstar run cancel` racing a PBS job's exit (claude-docs#363).

On NCAR's Derecho, a run of two steps, `second` held on `first` by `afterok`,
was cancelled as `first` exited: PBS refused to delete the exiting `first`
(`qdel` rc 168), `first` then finished and released `second`, and `second` ran
after the cancel had returned. The states come from that session
(`fixtures/cancel_race_t4a.json`); the order they are replayed in here is
inferred, since the cancel's own `qdel` and `qstat` answers were not logged.

`fixtures/cancel_race_t4c2.json` is the 2026-12-17 case of a `qdel` landing as a
step exits 0.
"""

import json
import typing as t
from dataclasses import dataclass, field
from datetime import UTC, datetime
from pathlib import Path
from unittest import mock

import pytest

from cstar.cli.run.cancel import _print_outcome
from cstar.execution.scheduler_job import PBSJobInfo
from cstar.orchestration.dag_runner import CancelOutcome, cancel_run_steps
from cstar.orchestration.launch.pbs import PBSHandle, PBSLauncher
from cstar.orchestration.manifest import (
    Attempt,
    BlueprintIdentity,
    RunManifest,
    StepEntry,
    StepRecord,
    fold_step_records,
    write_step_record,
)
from cstar.orchestration.models import Application
from cstar.orchestration.orchestration import LiveStep, LiveWorkplan, Status
from cstar.orchestration.state import StateRepository

RUN_ID = "pbs-t4a-cancel"

CAPTURE: t.Final = json.loads(
    (Path(__file__).parent / "fixtures" / "cancel_race_t4a.json").read_text()
)
FIRST: t.Final[str] = CAPTURE["jobs"]["first"]
SECOND: t.Final[str] = CAPTURE["jobs"]["second"]


LATE_CAPTURE: t.Final = json.loads(
    (Path(__file__).parent / "fixtures" / "cancel_race_t4c2.json").read_text()
)
"""The 2026-12-17 capture, of a `qdel` that landed as the script exited 0."""


def _state(name: str) -> dict[str, t.Any]:
    return {**CAPTURE["qstat"], **LATE_CAPTURE["qstat"]}[name]


@dataclass
class _Job:
    """One PBS job: what each `qstat` reports in turn, and what each `qdel` does."""

    answers: list[str]
    """The `qstat` states reported in turn; the last is reported from then on."""
    qdels: list[tuple[int, list[str]]]
    """Per `qdel`, in turn (the last repeats): its return code, and the states
    `qstat` reports from then on (none: unchanged)."""
    deleted: int = 0
    """How many times `qdel` was run on the job."""


@dataclass
class _FakePBS:
    """Stands in for `qstat` (through `get_pbs_jobs`) and `qdel`."""

    jobs: dict[str, _Job]
    events: list[str] = field(default_factory=list)

    async def get_pbs_jobs(self, job_ids: t.Iterable[str]) -> dict[str, PBSJobInfo]:
        infos = {}
        for job_id in job_ids:
            job = self.jobs[job_id]
            name = job.answers.pop(0) if len(job.answers) > 1 else job.answers[0]
            self.events.append(f"qstat {job_id} {name}")
            infos[job_id] = PBSJobInfo.from_attributes(job_id, _state(name))
        return infos

    def run_cmd(self, cmd: str, **kwargs: t.Any) -> str:
        verb, job_id = cmd.split()
        assert verb == "qdel", cmd
        job = self.jobs[job_id]
        rc, answers = job.qdels[min(job.deleted, len(job.qdels) - 1)]
        job.deleted += 1
        self.events.append(f"qdel {job_id} rc={rc}")
        if answers:
            job.answers = list(answers)
        if rc:
            stderr = CAPTURE["qdel_exiting"]["stderr"].format(job_id=job_id)
            msg = f"{kwargs['msg_err']} Return Code: `{rc}`. STDERR:\n{stderr}"
            raise RuntimeError(msg)
        return ""


def _first_exiting() -> _Job:
    """`first` as the cancel found it: running, exiting by the time of its qdel,
    which PBS refused, then finished with exit 0.
    """
    return _Job(
        answers=["first_running", "first_exiting"],
        qdels=[
            (
                CAPTURE["qdel_exiting"]["returncode"],
                ["first_exiting", "first_exiting", "first_finished"],
            )
        ],
    )


@pytest.fixture
def state_home(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> Path:
    """Point the state and data directories at scratch locations, and poll at once."""
    monkeypatch.setenv("CSTAR_STATE_HOME", str(tmp_path / "state"))
    monkeypatch.setenv("CSTAR_DATA_HOME", str(tmp_path / "data"))
    monkeypatch.setenv("CSTAR_RUNID", RUN_ID)
    monkeypatch.setattr("cstar.orchestration.launch.common.CANCEL_POLL_DELAY", 0)
    return tmp_path / "state"


def _workplan(tmp_path: Path) -> LiveWorkplan:
    bp = tmp_path / "blueprint.yaml"
    bp.touch()
    steps = [
        LiveStep(
            name=name,
            application=Application.HELLO_WORLD,
            blueprint=bp,
            working_dir=tmp_path / "work" / name,
        )
        for name in ("first", "second")
    ]
    return mock.Mock(spec=LiveWorkplan, steps=steps)


def _handle(name: str, pid: str, status: Status) -> PBSHandle:
    return PBSHandle(
        pid=pid,
        name=name,
        run_id=RUN_ID,
        launcher_name=PBSLauncher.name,
        status=status,
    )


async def _cancel(
    tmp_path: Path, pbs: _FakePBS, *, include_running: bool = True
) -> dict[str, CancelOutcome]:
    """Write the run's sentinels as the cancel found them, and cancel the run."""
    repo = StateRepository()
    await repo.put_sentinel(_handle("first", FIRST, Status.Running))
    await repo.put_sentinel(_handle("second", SECOND, Status.Submitted))
    with (
        mock.patch("cstar.orchestration.launch.pbs.get_pbs_jobs", pbs.get_pbs_jobs),
        mock.patch("cstar.orchestration.launch.common._run_cmd", pbs.run_cmd),
    ):
        outcomes = await cancel_run_steps(
            RUN_ID,
            PBSLauncher,
            _workplan(tmp_path),
            include_running=include_running,
            dry_run=False,
        )
    return {o.step: o for o in outcomes}


async def _sentinels() -> dict[str, Status]:
    found = await StateRepository().list_sentinels(PBSHandle)
    return {h.name: h.status for h in found}


def test_an_exiting_job_is_ending() -> None:
    """Verify the state PBS refuses a `qdel` in reads as `Ending`, not `Running`."""
    info = PBSJobInfo.from_attributes(FIRST, _state("first_exiting"))

    assert PBSLauncher._status_of(_handle("first", FIRST, Status.Running), info) is (
        Status.Ending
    )


@pytest.mark.usefixtures("state_home")
async def test_an_exiting_dependency_is_waited_for_not_refused(
    tmp_path: Path,
) -> None:
    """Verify a refused `qdel` of an exiting job waits for how it ends, and the
    held dependent PBS deleted is cancelled.
    """
    pbs = _FakePBS(
        {
            FIRST: _first_exiting(),
            SECOND: _Job(answers=["second_held"], qdels=[(0, ["deleted_held"])]),
        }
    )

    outcomes = await _cancel(tmp_path, pbs)

    assert {n: (o.after, o.error) for n, o in outcomes.items()} == {
        "first": (Status.Done, ""),
        "second": (Status.Cancelled, ""),
    }
    assert await _sentinels() == {"first": Status.Done, "second": Status.Cancelled}


@pytest.mark.usefixtures("state_home")
async def test_a_dependent_that_starts_after_its_accepted_cancel_is_cancelled_again(
    tmp_path: Path,
) -> None:
    """Verify a held job PBS accepted the `qdel` of, then started once its
    dependency finished, is deleted again rather than left to run.
    """
    pbs = _FakePBS(
        {
            FIRST: _first_exiting(),
            # an accepted qdel that did not take: still held, then released
            SECOND: _Job(
                answers=["second_held"],
                qdels=[
                    (0, ["second_held", "second_running", "second_killed"]),
                    (0, ["deleted_running"]),
                ],
            ),
        }
    )

    outcomes = await _cancel(tmp_path, pbs)

    assert pbs.jobs[SECOND].deleted == 2
    assert {n: (o.after, o.error) for n, o in outcomes.items()} == {
        "first": (Status.Done, ""),
        "second": (Status.Cancelled, ""),
    }


@pytest.mark.usefixtures("state_home")
async def test_a_dependent_read_as_ended_too_early_is_cancelled_once_it_is_held(
    tmp_path: Path,
) -> None:
    """Verify a held dependent read as ended while PBS still holds it (as on
    Derecho, where `second` read as Failed and then ran) is asked about again
    once its dependency has ended, and deleted.
    """
    pbs = _FakePBS(
        {
            FIRST: _first_exiting(),
            SECOND: _Job(
                answers=["second_held"],
                qdels=[
                    (0, ["second_killed", "second_held"]),
                    (0, ["deleted_held"]),
                ],
            ),
        }
    )

    outcomes = await _cancel(tmp_path, pbs)

    assert pbs.jobs[SECOND].deleted == 2
    assert {n: (o.after, o.error) for n, o in outcomes.items()} == {
        "first": (Status.Done, ""),
        "second": (Status.Cancelled, ""),
    }
    assert await _sentinels() == {"first": Status.Done, "second": Status.Cancelled}


@pytest.mark.usefixtures("state_home")
async def test_a_dependent_that_ran_after_the_cancel_is_a_failure(
    tmp_path: Path,
) -> None:
    """Verify a queued step that ended other than cancelled is reported as not
    cancelled, never as one that had ended by itself.
    """
    pbs = _FakePBS(
        {
            FIRST: _first_exiting(),
            # every qdel accepted, none taken: it runs and is killed
            SECOND: _Job(
                answers=["second_held"],
                qdels=[(0, ["second_held", "second_running", "second_killed"])],
            ),
        }
    )

    outcomes = await _cancel(tmp_path, pbs)

    second = outcomes["second"]
    assert second.failed
    assert second.after is Status.Failed
    assert second.error == (
        f"Job {SECOND} of step 'second' was queued and is reported Failed, not "
        "cancelled; check that the scheduler no longer holds it"
    )
    assert not outcomes["first"].failed


@pytest.mark.usefixtures("state_home")
@pytest.mark.parametrize("include_running", [True, False], ids=["cancel", "pause"])
async def test_a_dependent_still_read_as_ended_is_deleted_again(
    tmp_path: Path, include_running: bool
) -> None:
    """Verify a held dependent that every read reports as ended, while PBS
    holds it, is deleted again rather than trusted, under `cancel` and `pause`.
    """
    pbs = _FakePBS(
        {
            FIRST: _first_exiting(),
            SECOND: _Job(
                answers=["second_held"],
                qdels=[(0, ["second_killed"]), (0, ["deleted_held"])],
            ),
        }
    )

    outcomes = await _cancel(tmp_path, pbs, include_running=include_running)

    assert pbs.jobs[SECOND].deleted == 2
    assert (outcomes["second"].after, outcomes["second"].error) == (
        Status.Cancelled,
        "",
    )
    assert (await _sentinels())["second"] is Status.Cancelled


@pytest.mark.usefixtures("state_home")
async def test_a_dependent_held_again_whose_cancel_is_refused_is_recorded_held(
    tmp_path: Path,
) -> None:
    """Verify a dependent seen held again, whose second `qdel` is refused, is a
    failure and is recorded as queued, not as the ended status first read.
    """
    pbs = _FakePBS(
        {
            FIRST: _first_exiting(),
            SECOND: _Job(
                answers=["second_held"],
                qdels=[
                    (0, ["second_killed", "second_held"]),
                    (CAPTURE["qdel_exiting"]["returncode"], []),
                ],
            ),
        }
    )

    outcomes = await _cancel(tmp_path, pbs)

    assert outcomes["second"].failed
    assert "which is still Submitted" in outcomes["second"].error
    assert (await _sentinels())["second"] is Status.Submitted


@pytest.mark.usefixtures("state_home")
async def test_a_dependent_read_as_ended_whose_cancel_again_fails_is_recorded_queued(
    tmp_path: Path,
) -> None:
    """Verify a queued step read as ended, whose second `qdel` is refused while
    PBS holds it, is recorded as queued, which is asked about again, and not
    as the ended status, which never is.
    """
    pbs = _FakePBS(
        {
            FIRST: _first_exiting(),
            SECOND: _Job(
                answers=["second_held"],
                qdels=[
                    (0, ["second_killed", "second_killed", "second_held"]),
                    (CAPTURE["qdel_exiting"]["returncode"], []),
                ],
            ),
        }
    )

    outcomes = await _cancel(tmp_path, pbs)

    assert outcomes["second"].failed
    assert "which is still Submitted" in outcomes["second"].error
    assert (await _sentinels())["second"] is Status.Submitted


@pytest.mark.usefixtures("state_home")
async def test_a_running_step_deleted_as_it_exits_zero_ended_on_its_own(
    tmp_path: Path, capsys: pytest.CaptureFixture[str]
) -> None:
    """Verify a `qdel` that landed as a running step's script exited 0 (PBS
    substate 91 with exit status 0, as on Derecho) reads as the step having ended
    on its own: Done, reported so by `cstar run cancel`, and its `completed`
    record is kept.
    """
    first, second = LATE_CAPTURE["jobs"]["first"], LATE_CAPTURE["jobs"]["second"]
    pbs = _FakePBS(
        {
            first: _Job(answers=["first_finished"], qdels=[(0, [])]),
            second: _Job(
                answers=["second_running"],
                qdels=[(0, ["second_exited_then_deleted"])],
            ),
        }
    )
    repo = StateRepository()
    await repo.put_sentinel(_handle("first", first, Status.Done))
    await repo.put_sentinel(_handle("second", second, Status.Running))
    with (
        mock.patch("cstar.orchestration.launch.pbs.get_pbs_jobs", pbs.get_pbs_jobs),
        mock.patch("cstar.orchestration.launch.common._run_cmd", pbs.run_cmd),
    ):
        outcomes = await cancel_run_steps(
            RUN_ID,
            PBSLauncher,
            _workplan(tmp_path),
            include_running=True,
            dry_run=False,
        )

    by_step = {o.step: o for o in outcomes}
    assert pbs.jobs[second].deleted == 1
    assert (by_step["second"].after, by_step["second"].error) == (Status.Done, "")
    _print_outcome(by_step["second"], dry_run=False)
    assert capsys.readouterr().out == "'second' ended on its own (Done)\n"

    # the run's status for the step, and the record the step wrote itself
    sentinels = await _sentinels()
    assert sentinels["second"] is Status.Done
    now = datetime(2026, 12, 17, 23, 31, tzinfo=UTC)
    write_step_record(
        tmp_path / "tasks" / "second",
        StepRecord(
            step="second",
            application="hello_world",
            blueprint=BlueprintIdentity(
                kind="Blueprint",
                application="hello_world",
                name="bp",
                content_hash="abc",
            ),
            outcome="completed",
            finished_at=now,
        ),
    )
    manifest = RunManifest(
        run_id=RUN_ID,
        name=RUN_ID,
        kind="workplan",
        created_at=now,
        attempts=[Attempt(start_at=now)],
        steps=[
            StepEntry(
                name="second", application="hello_world", working_dir="tasks/second"
            )
        ],
    )

    fold_step_records(manifest, tmp_path, {"second": sentinels["second"].name})

    entry = manifest.step("second")
    assert entry is not None
    assert entry.status == "Done"
    assert entry.record is not None
    assert entry.record.outcome == "completed"
