"""Tests for cancelling a run's steps through its launcher."""

import logging
import typing as t
from pathlib import Path
from unittest import mock

import pytest

from cstar.orchestration import dag_runner
from cstar.orchestration.dag_runner import cancel_run_steps, load_run_state
from cstar.orchestration.models import Application
from cstar.orchestration.orchestration import (
    Launcher,
    LiveStep,
    LiveWorkplan,
    ProcessHandle,
    Status,
    Task,
)
from cstar.orchestration.state import StateRepository

RUN_ID = "cancel-run"


class _FakeLauncher(Launcher[ProcessHandle]):
    """A launcher whose per-step behaviour the test sets, and which records its calls."""

    name = "fake"

    refuse: t.ClassVar[set[str]]
    """The steps whose cancel is not accepted."""
    ends_itself: t.ClassVar[dict[str, Status]]
    """The steps that end with this status on their own before the cancel takes effect."""
    events: t.ClassVar[list[str]]
    """`cancel:<step>` for each cancel, in order."""
    in_flight: t.ClassVar[dict[str, Status]]
    """What each step's attempt is, as a query reports it."""

    @classmethod
    def handle_klass(cls) -> type[ProcessHandle]:
        return ProcessHandle

    @classmethod
    async def update_status(
        cls, item: Task[ProcessHandle] | ProcessHandle
    ) -> tuple[bool, ProcessHandle]:
        handle = item.handle if isinstance(item, Task) else item
        return False, handle

    @classmethod
    async def cancel(cls, item: Task[ProcessHandle]) -> Task[ProcessHandle]:
        name = item.handle.name
        cls.events.append(f"cancel:{name}")
        if name in cls.ends_itself:
            cls.in_flight[name] = cls.ends_itself[name]
        elif name not in cls.refuse:
            cls.in_flight[name] = Status.Cancelled
            item.status = Status.Cancelled
        return item

    @classmethod
    async def query_status(cls, item: Task[ProcessHandle] | ProcessHandle) -> Status:
        handle = item.handle if isinstance(item, Task) else item
        return cls.in_flight[handle.name]


@pytest.fixture
def launcher() -> type[_FakeLauncher]:
    """A fake launcher with its own record of the calls made to it."""

    class _Launcher(_FakeLauncher):
        pass

    _Launcher.refuse = set()
    _Launcher.ends_itself = {}
    _Launcher.events = []
    _Launcher.in_flight = {}
    return _Launcher


@pytest.fixture
def state_home(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> Path:
    """Point the state and data directories at scratch locations."""
    monkeypatch.setenv("CSTAR_STATE_HOME", str(tmp_path / "state"))
    monkeypatch.setenv("CSTAR_DATA_HOME", str(tmp_path / "data"))
    monkeypatch.setenv("CSTAR_RUNID", RUN_ID)
    return tmp_path / "state"


def _workplan(tmp_path: Path, names: t.Iterable[str]) -> LiveWorkplan:
    """A workplan that holds the named steps."""
    bp = tmp_path / "blueprint.yaml"
    bp.touch()
    steps = [
        LiveStep(
            name=name,
            application=Application.HELLO_WORLD,
            blueprint=bp,
            working_dir=tmp_path / "work" / name,
        )
        for name in names
    ]
    return mock.Mock(spec=LiveWorkplan, steps=steps)


async def _write(
    launcher: type[_FakeLauncher],
    statuses: dict[str, Status],
    *,
    launcher_name: str = "",
) -> None:
    """Persist a sentinel per step, and let the launcher report the same status."""
    repo = StateRepository()
    for name, status in statuses.items():
        launcher.in_flight[name] = status
        handle = ProcessHandle(
            pid=f"job-{name}",
            name=name,
            run_id=RUN_ID,
            launcher_name=launcher_name,
            status=status,
        )
        await repo.put_sentinel(handle)


async def _sentinel_statuses() -> dict[str, Status]:
    found = await StateRepository().list_sentinels(ProcessHandle)
    return {h.name: h.status for h in found}


MIXED = {
    "queued": Status.Submitted,
    "running": Status.Running,
    "ending": Status.Ending,
    "done": Status.Done,
    "failed": Status.Failed,
    "cancelled": Status.Cancelled,
    "fresh": Status.Unsubmitted,
}


@pytest.mark.usefixtures("state_home")
async def test_cancels_only_the_queued_steps_by_default(
    tmp_path: Path, launcher: type[_FakeLauncher]
) -> None:
    """Verify running steps are left alone and every other status is untouched."""
    await _write(launcher, MIXED)

    outcomes = await cancel_run_steps(
        RUN_ID,
        launcher,
        _workplan(tmp_path, MIXED),
        include_running=False,
        dry_run=False,
    )

    assert launcher.events == ["cancel:queued"]
    assert [(o.step, o.after, o.failed) for o in outcomes] == [
        ("queued", Status.Cancelled, False)
    ]
    assert (await _sentinel_statuses()) == {**MIXED, "queued": Status.Cancelled}


@pytest.mark.usefixtures("state_home")
async def test_include_running_adds_running_and_ending(
    tmp_path: Path, launcher: type[_FakeLauncher]
) -> None:
    """Verify running steps are cancelled too, after the queued ones."""
    await _write(launcher, MIXED)

    outcomes = await cancel_run_steps(
        RUN_ID,
        launcher,
        _workplan(tmp_path, MIXED),
        include_running=True,
        dry_run=False,
    )

    assert launcher.events == ["cancel:queued", "cancel:ending", "cancel:running"]
    assert [(o.step, o.was_running) for o in outcomes] == [
        ("queued", False),
        ("ending", True),
        ("running", True),
    ]
    assert all(o.after is Status.Cancelled and not o.failed for o in outcomes)
    assert (await _sentinel_statuses()) == {
        **MIXED,
        "queued": Status.Cancelled,
        "running": Status.Cancelled,
        "ending": Status.Cancelled,
    }


@pytest.mark.usefixtures("state_home")
async def test_queued_steps_are_cancelled_before_any_running_step_starts(
    tmp_path: Path, launcher: type[_FakeLauncher]
) -> None:
    """Verify the queued phase has finished when the running phase begins."""
    statuses = {"a": Status.Running, "b": Status.Submitted, "c": Status.Submitted}
    await _write(launcher, statuses)

    await cancel_run_steps(
        RUN_ID,
        launcher,
        _workplan(tmp_path, statuses),
        include_running=True,
        dry_run=False,
    )

    assert launcher.events[-1] == "cancel:a"
    assert sorted(launcher.events[:2]) == ["cancel:b", "cancel:c"]


@pytest.mark.usefixtures("state_home")
async def test_a_dry_run_cancels_and_writes_nothing(
    tmp_path: Path, launcher: type[_FakeLauncher]
) -> None:
    """Verify a dry run reports the steps it would cancel and changes nothing."""
    await _write(launcher, MIXED)

    outcomes = await cancel_run_steps(
        RUN_ID,
        launcher,
        _workplan(tmp_path, MIXED),
        include_running=True,
        dry_run=True,
    )

    assert launcher.events == []
    assert [o.step for o in outcomes] == ["queued", "ending", "running"]
    assert all(o.after is None and not o.failed for o in outcomes)
    assert (await _sentinel_statuses()) == MIXED


@pytest.mark.usefixtures("state_home")
async def test_a_step_of_another_launcher_is_never_cancelled(
    tmp_path: Path, launcher: type[_FakeLauncher]
) -> None:
    """Verify a handle this launcher cannot track is a failure, and never cancelled."""
    await _write(launcher, {"theirs": Status.Submitted}, launcher_name="slurm")

    outcomes = await cancel_run_steps(
        RUN_ID,
        launcher,
        _workplan(tmp_path, ["theirs"]),
        include_running=True,
        dry_run=False,
    )

    assert launcher.events == []
    assert len(outcomes) == 1
    assert outcomes[0].failed
    assert "under the slurm launcher (job job-theirs)" in outcomes[0].error
    assert "cannot be cancelled from here" in outcomes[0].error
    assert (await _sentinel_statuses()) == {"theirs": Status.Submitted}


@pytest.mark.usefixtures("state_home")
async def test_a_refused_cancel_fails_one_step_and_not_the_others(
    tmp_path: Path, launcher: type[_FakeLauncher]
) -> None:
    """Verify one step that cannot be cancelled leaves the others cancelled."""
    statuses = {"a": Status.Submitted, "b": Status.Submitted}
    await _write(launcher, statuses)
    launcher.refuse.add("a")

    outcomes = await cancel_run_steps(
        RUN_ID,
        launcher,
        _workplan(tmp_path, statuses),
        include_running=False,
        dry_run=False,
    )

    by_step = {o.step: o for o in outcomes}
    assert by_step["a"].failed
    assert "Could not cancel job job-a of step 'a'" in by_step["a"].error
    assert by_step["a"].after is None
    assert not by_step["b"].failed
    assert by_step["b"].after is Status.Cancelled
    assert (await _sentinel_statuses()) == {
        "a": Status.Submitted,
        "b": Status.Cancelled,
    }


@pytest.mark.usefixtures("state_home")
async def test_a_scheduler_error_fails_one_step_and_not_the_others(
    tmp_path: Path, launcher: type[_FakeLauncher]
) -> None:
    """Verify an unexpected error while cancelling one step leaves the others cancelled."""
    statuses = {"a": Status.Submitted, "b": Status.Submitted}
    await _write(launcher, statuses)
    original = launcher.cancel.__func__  # type: ignore[attr-defined]

    async def _cancel(
        cls: type[_FakeLauncher], item: Task[ProcessHandle]
    ) -> Task[ProcessHandle]:
        if item.handle.name == "a":
            raise RuntimeError("scancel: command not found")
        return await original(cls, item)

    with mock.patch.object(launcher, "cancel", classmethod(_cancel)):
        outcomes = await cancel_run_steps(
            RUN_ID,
            launcher,
            _workplan(tmp_path, statuses),
            include_running=False,
            dry_run=False,
        )

    by_step = {o.step: o for o in outcomes}
    assert by_step["a"].failed
    assert "scancel: command not found" in by_step["a"].error
    assert by_step["b"].after is Status.Cancelled


@pytest.mark.usefixtures("state_home")
@pytest.mark.parametrize("ended", [Status.Done, Status.Failed])
async def test_a_step_that_ended_by_itself_is_not_a_failure(
    tmp_path: Path, launcher: type[_FakeLauncher], ended: Status
) -> None:
    """Verify a step that finished before the cancel took effect reports how it ended."""
    await _write(launcher, {"a": Status.Running})
    launcher.ends_itself["a"] = ended

    outcomes = await cancel_run_steps(
        RUN_ID,
        launcher,
        _workplan(tmp_path, ["a"]),
        include_running=True,
        dry_run=False,
    )

    assert [(o.failed, o.after) for o in outcomes] == [(False, ended)]
    assert (await _sentinel_statuses()) == {"a": ended}


@pytest.mark.usefixtures("state_home")
@pytest.mark.parametrize("ended", [Status.Done, Status.Failed])
async def test_a_queued_step_that_ended_other_than_cancelled_is_a_failure(
    tmp_path: Path, launcher: type[_FakeLauncher], ended: Status
) -> None:
    """Verify a queued step that ran instead of being cancelled is not reported
    as one that ended by itself.
    """
    await _write(launcher, {"a": Status.Submitted})
    launcher.ends_itself["a"] = ended

    outcomes = await cancel_run_steps(
        RUN_ID,
        launcher,
        _workplan(tmp_path, ["a"]),
        include_running=True,
        dry_run=False,
    )

    assert [(o.failed, o.after) for o in outcomes] == [(True, ended)]
    assert outcomes[0].error == (
        f"Job job-a of step 'a' was queued and is reported {ended.name}, not "
        "cancelled; check that the scheduler no longer holds it"
    )


@pytest.mark.usefixtures("state_home")
async def test_a_queued_step_that_finished_keeps_its_final_record(
    tmp_path: Path, launcher: type[_FakeLauncher], monkeypatch: pytest.MonkeyPatch
) -> None:
    """Verify a queued step that finished is never recorded as queued again
    while it is cancelled again: a local step's final status is read back from
    that record.
    """
    await _write(launcher, {"a": Status.Submitted})
    launcher.ends_itself["a"] = Status.Done
    recorded: list[Status] = []

    async def _spy(handle: ProcessHandle) -> None:
        recorded.append(handle.status)

    monkeypatch.setattr(dag_runner, "on_status_changed", _spy)

    await cancel_run_steps(
        RUN_ID,
        launcher,
        _workplan(tmp_path, ["a"]),
        include_running=True,
        dry_run=False,
    )

    assert recorded == [Status.Done, Status.Done]


@pytest.mark.usefixtures("state_home")
async def test_a_step_missing_from_the_workplan_is_a_failure(
    tmp_path: Path, launcher: type[_FakeLauncher]
) -> None:
    """Verify a handle with no step is named with its job id, and not cancelled."""
    await _write(launcher, {"orphan": Status.Submitted})

    outcomes = await cancel_run_steps(
        RUN_ID,
        launcher,
        _workplan(tmp_path, []),
        include_running=True,
        dry_run=False,
    )

    assert launcher.events == []
    assert outcomes[0].failed
    assert "'orphan' is not in the workplan" in outcomes[0].error
    assert "job-orphan" in outcomes[0].error


@pytest.mark.usefixtures("state_home")
async def test_a_failure_to_persist_is_a_warning(
    tmp_path: Path,
    launcher: type[_FakeLauncher],
    monkeypatch: pytest.MonkeyPatch,
    caplog: pytest.LogCaptureFixture,
) -> None:
    """Verify a sentinel that cannot be written does not stop the command or
    hide that the step was cancelled.
    """
    statuses = {"a": Status.Submitted, "b": Status.Submitted}
    await _write(launcher, statuses)
    monkeypatch.setattr(
        dag_runner, "on_status_changed", mock.AsyncMock(side_effect=OSError("disk"))
    )

    with caplog.at_level(logging.WARNING):
        outcomes = await cancel_run_steps(
            RUN_ID,
            launcher,
            _workplan(tmp_path, statuses),
            include_running=False,
            dry_run=False,
        )

    assert [(o.step, o.after, o.failed) for o in outcomes] == [
        ("a", Status.Cancelled, False),
        ("b", Status.Cancelled, False),
    ]
    warnings = [r.getMessage() for r in caplog.records if r.levelname == "WARNING"]
    assert len(warnings) == 2
    assert all("disk" in m for m in warnings)


@pytest.mark.usefixtures("state_home")
async def test_load_run_state_reports_every_step(
    launcher: type[_FakeLauncher],
) -> None:
    """Verify the run state still maps each step to its status."""
    await _write(launcher, MIXED)

    state = await load_run_state(RUN_ID, launcher)  # type: ignore[arg-type]

    assert state.details == MIXED
