"""Tests of how a refresh of a run's sentinels asks the scheduler."""

from pathlib import Path
from unittest import mock

import pytest

from cstar.orchestration.dag_runner import _refresh_sentinels, load_run_state
from cstar.orchestration.launch.slurm import SlurmHandle, SlurmLauncher
from cstar.orchestration.orchestration import Launcher, ProcessHandle, Status, Task
from cstar.orchestration.state import StateRepository

RUN_ID = "refresh-run"
SLURM = "cstar.orchestration.launch.slurm"


@pytest.fixture
def state_home(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> Path:
    """Point the state and data directories at scratch locations."""
    monkeypatch.setenv("CSTAR_STATE_HOME", str(tmp_path / "state"))
    monkeypatch.setenv("CSTAR_DATA_HOME", str(tmp_path / "data"))
    monkeypatch.setenv("CSTAR_RUNID", RUN_ID)
    return tmp_path / "state"


async def _write(statuses: dict[str, Status]) -> None:
    repo = StateRepository()
    for i, (name, status) in enumerate(statuses.items()):
        await repo.put_sentinel(
            SlurmHandle(
                pid=str(100 + i),
                name=name,
                run_id=RUN_ID,
                launcher_name=SlurmLauncher.name,
                status=status,
            )
        )


def _batch(state: str) -> mock.Mock:
    return mock.Mock(status=state)


@pytest.mark.usefixtures("state_home")
async def test_a_refresh_makes_one_scheduler_call_for_the_steps_in_progress() -> None:
    """Verify k steps in progress are asked about in one `squeue` and, those it
    does not list, in one `sacct`, and the steps with a terminal status are neither
    asked about nor have their files read.
    """
    from cstar.execution.handler import ExecutionStatus

    statuses = {
        "a": Status.Submitted,
        "b": Status.Running,
        "c": Status.Running,
        "done": Status.Done,
        "failed": Status.Failed,
        "cancelled": Status.Cancelled,
    }
    await _write(statuses)
    # the controller still holds job 100, so its record is not read
    live = mock.AsyncMock(return_value={"100": ExecutionStatus.RUNNING})
    batches = {
        "101": mock.Mock(status=ExecutionStatus.COMPLETED),
        "102": mock.Mock(status=ExecutionStatus.TIMEOUT),
    }
    get_batches = mock.AsyncMock(return_value=batches)

    with (
        mock.patch(f"{SLURM}.get_squeue_states", live),
        mock.patch(f"{SLURM}.get_slurm_batches", get_batches),
        mock.patch.object(Launcher, "step_report") as report,
    ):
        handles = await _refresh_sentinels(RUN_ID, SlurmLauncher, persist=True)  # type: ignore[arg-type]

    live.assert_awaited_once()
    assert live.await_args is not None
    assert sorted(live.await_args.args[0]) == ["100", "101", "102"]
    get_batches.assert_awaited_once()
    assert get_batches.await_args is not None
    assert sorted(get_batches.await_args.args[0]) == ["101", "102"]
    report.assert_not_called()
    by_name = {h.name: h for h in handles}
    assert {n: h.status for n, h in by_name.items()} == {
        "a": Status.Running,
        "b": Status.Done,
        "c": Status.Cancelled,
        "done": Status.Done,
        "failed": Status.Failed,
        "cancelled": Status.Cancelled,
    }

    # the changes were saved
    saved = {h.name: h for h in await StateRepository().list_sentinels(SlurmHandle)}
    assert saved["c"].status is Status.Cancelled
    assert saved["b"].status is Status.Done


@pytest.mark.usefixtures("state_home")
async def test_a_refresh_of_only_terminal_steps_asks_nothing() -> None:
    """Verify a run whose steps have all ended is read without a scheduler call."""
    await _write({"a": Status.Done, "b": Status.Failed})
    get_batches = mock.AsyncMock(return_value={})

    with mock.patch(f"{SLURM}.get_slurm_batches", get_batches):
        state = await load_run_state(RUN_ID, SlurmLauncher)  # type: ignore[arg-type]

    get_batches.assert_not_awaited()
    assert state.details == {"a": Status.Done, "b": Status.Failed}


@pytest.mark.usefixtures("state_home")
async def test_a_refresh_fails_with_the_schedulers_error() -> None:
    """Verify a scheduler that cannot be asked stops the refresh, as before."""
    await _write({"a": Status.Running})

    with (
        mock.patch(
            f"{SLURM}.get_slurm_batches",
            mock.AsyncMock(side_effect=RuntimeError("sacct failed")),
        ),
        pytest.raises(RuntimeError, match="sacct failed"),
    ):
        await _refresh_sentinels(RUN_ID, SlurmLauncher, persist=True)  # type: ignore[arg-type]


@pytest.mark.usefixtures("state_home")
async def test_a_launcher_without_a_batched_query_is_asked_about_each_step() -> None:
    """Verify the default `update_statuses` asks `update_status` of each handle in
    order, so a launcher that does not batch (the local one) keeps working.
    """
    seen: list[str] = []

    class _Launcher(Launcher[ProcessHandle]):
        name = "fake"

        @classmethod
        def handle_klass(cls) -> type[ProcessHandle]:
            return ProcessHandle

        @classmethod
        async def update_status(
            cls, item: Task[ProcessHandle] | ProcessHandle
        ) -> tuple[bool, ProcessHandle]:
            handle = item.handle if isinstance(item, Task) else item
            seen.append(handle.name)
            return False, handle

    handles = [
        ProcessHandle(pid=str(i), name=n, run_id=RUN_ID)
        for i, n in enumerate(["x", "y"])
    ]

    updates = await _Launcher.update_statuses(handles)

    assert seen == ["x", "y"]
    assert [h for _, h in updates] == handles
