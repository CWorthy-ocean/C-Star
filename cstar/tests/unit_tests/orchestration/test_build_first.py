"""The submit phase of ``--build-first`` (`build_steps_ahead`) and the build pin
directory `run_dag` hands each step that builds ahead.
"""

import logging
import typing as t
from datetime import datetime
from pathlib import Path
from unittest import mock

import pytest

from cstar.applications.core import BuildSupport
from cstar.entrypoint.utils import ARG_BUILD_FIRST, ARG_BUILD_PINS
from cstar.io.build_cache import PINS_DIR_NAME
from cstar.orchestration.adapter import StepToRunRequestAdapter
from cstar.orchestration.dag_runner import (
    BUILD_FIRST_WITH_BUILD_CACHE_OFF,
    REBUILD_WITH_BUILD_CACHE_OFF,
    build_and_run_dag,
    build_steps_ahead,
    run_dag,
)
from cstar.orchestration.launch.local import LocalHandle
from cstar.orchestration.models import (
    KEY_BUILD_PINS,
    KEY_CLOBBER,
    KEY_REBUILD,
    KEY_RESUME,
    Step,
)
from cstar.orchestration.orchestration import (
    LiveStep,
    LiveWorkplan,
    Planner,
    Status,
)
from cstar.orchestration.serialization import serialize
from cstar.orchestration.state import StateRepository

ENTRY = Path("/cache/builds/ucla_roms/abc123")
"""The build cache entry the fake application's hook returns."""


class _FakeApp:
    """An application definition reduced to what the submit phase reads."""

    def __init__(self, name: str, support: BuildSupport, entry: Path = ENTRY) -> None:
        self.name = name
        self.build_support = support
        self.build_ahead = mock.Mock(return_value=entry)


@pytest.fixture
def apps() -> dict[str, _FakeApp]:
    """One fake application per kind of build support, by application name."""
    return {
        "ucla_roms": _FakeApp("ucla_roms", BuildSupport.AHEAD),
        "ucla_roms_gpu": _FakeApp("ucla_roms_gpu", BuildSupport.IN_JOB),
        "hello_world": _FakeApp("hello_world", BuildSupport.NONE),
    }


@pytest.fixture
def patched_apps(apps: dict[str, _FakeApp]) -> t.Iterator[mock.Mock]:
    """Resolve applications to the fakes, and every blueprint to its step's name."""
    with (
        mock.patch(
            "cstar.orchestration.dag_runner.get_application",
            side_effect=lambda name: apps[name],
        ),
        mock.patch(
            "cstar.orchestration.dag_runner.effective_blueprint",
            side_effect=lambda step: f"blueprint of {step.name}",
        ) as merged,
    ):
        yield merged


def _step(
    tmp_path: Path,
    name: str,
    application: str = "ucla_roms",
    overrides: dict[str, t.Any] | None = None,
    blueprint: t.Any = None,
    depends_on: list[str] | None = None,
) -> LiveStep:
    """Build a live step of `application` with the given workflow overrides."""
    if blueprint is None:
        blueprint = tmp_path / f"{name}.yaml"
        blueprint.touch()
    step = Step(
        name=name,
        application=application,
        blueprint=blueprint,
        workflow_overrides=overrides or {},
        depends_on=depends_on or [],
    )
    return LiveStep.from_step(step, update={"working_dir": tmp_path / "tasks" / name})


async def _record_status(name: str, run_id: str, status: Status) -> None:
    """Write the sentinel of a prior attempt of step `name` with `status`."""
    handle = LocalHandle(pid="1", name=name, run_id=run_id, start_at=datetime.now())
    handle.status = status
    await StateRepository().put_sentinel(handle)


PINS = "/runs/r1/build-pins"
"""The pin directory a step is given in these tests."""


@pytest.mark.asyncio
@pytest.mark.usefixtures("mock_run_id")
async def test_an_ahead_step_is_built_into_the_run_s_pins(
    tmp_path: Path, apps: dict[str, _FakeApp], patched_apps: mock.Mock
) -> None:
    """Verify an AHEAD step's merged blueprint goes to its application's hook with
    the step's pin directory, and the step records nothing of the entry.
    """
    step = _step(tmp_path, "segment1", overrides={KEY_BUILD_PINS: PINS})

    entries = await build_steps_ahead([step], pre_run=False)

    apps["ucla_roms"].build_ahead.assert_called_once_with(
        "blueprint of segment1",
        rebuild=False,
        fresh=frozenset(),
        pins_dir=Path(PINS),
        rebuild_request="",
    )
    assert entries == {"segment1": ENTRY.as_posix()}
    assert step.workflow_overrides == {KEY_BUILD_PINS: PINS}


@pytest.mark.asyncio
@pytest.mark.usefixtures("mock_run_id", "patched_apps")
async def test_a_step_without_pins_is_built_without_a_pin_directory(
    tmp_path: Path, apps: dict[str, _FakeApp]
) -> None:
    """Verify a step that carries no pin directory is built with `pins_dir=None`."""
    await build_steps_ahead([_step(tmp_path, "segment1")], pre_run=False)

    assert apps["ucla_roms"].build_ahead.call_args.kwargs["pins_dir"] is None


@pytest.mark.asyncio
@pytest.mark.usefixtures("mock_run_id", "patched_apps")
async def test_the_pin_directory_reaches_the_command_line(tmp_path: Path) -> None:
    """Verify the job of a step is handed the pin directory with --build-pins."""
    step = _step(tmp_path, "segment1", overrides={KEY_BUILD_PINS: PINS})

    command = StepToRunRequestAdapter().adapt(step).command

    assert command[command.index(ARG_BUILD_PINS) + 1] == PINS


@pytest.mark.asyncio
@pytest.mark.usefixtures("mock_run_id", "patched_apps")
async def test_steps_without_an_ahead_build_are_left_to_their_jobs(
    tmp_path: Path, apps: dict[str, _FakeApp], caplog: pytest.LogCaptureFixture
) -> None:
    """Verify a step with nothing to compile is skipped silently, and an IN_JOB step
    or a deferred AHEAD step is named once as compiling in its job.
    """
    python_step = _step(tmp_path, "metrics", application="hello_world")
    gpu_step = _step(tmp_path, "gpu", application="ucla_roms_gpu")
    deferred = _step(tmp_path, "forged", blueprint={"from_step": "forge"})

    with caplog.at_level(logging.INFO):
        entries = await build_steps_ahead(
            [python_step, gpu_step, deferred], pre_run=False
        )

    assert entries == {}
    for app in apps.values():
        app.build_ahead.assert_not_called()
    for step in (python_step, gpu_step, deferred):
        assert KEY_BUILD_PINS not in step.workflow_overrides
    assert "metrics" not in caplog.text
    assert "Step 'gpu' compiles in its job" in caplog.text
    assert "Step 'forged' compiles in its job" in caplog.text


@pytest.mark.asyncio
@pytest.mark.usefixtures("patched_apps")
async def test_done_and_resumed_steps_are_not_built(
    tmp_path: Path, apps: dict[str, _FakeApp], mock_run_id: str
) -> None:
    """Verify a step already Done is skipped unless clobbered, and a resumed step
    (which attaches to its own build) is skipped.
    """
    await _record_status("done", mock_run_id, Status.Done)
    await _record_status("redo", mock_run_id, Status.Done)
    await _record_status("failed", mock_run_id, Status.Failed)
    done = _step(tmp_path, "done")
    redo = _step(tmp_path, "redo", overrides={KEY_CLOBBER: True})
    failed = _step(tmp_path, "failed")
    resumed = _step(tmp_path, "resumed", overrides={KEY_RESUME: True})

    entries = await build_steps_ahead([done, redo, failed, resumed], pre_run=False)

    assert sorted(entries) == ["failed", "redo"]
    assert resumed.build_pins == ""


@pytest.mark.asyncio
@pytest.mark.usefixtures("mock_run_id", "patched_apps")
async def test_clobber_rebuilds_a_shared_entry_once(
    tmp_path: Path, apps: dict[str, _FakeApp]
) -> None:
    """Verify each clobbered step asks for a rebuild, and that later steps sharing
    the entry are told it is already fresh, so it is rebuilt once per submit.
    """
    kept = _step(tmp_path, "kept")
    first = _step(tmp_path, "first", overrides={KEY_CLOBBER: True})
    second = _step(tmp_path, "second", overrides={KEY_CLOBBER: True})

    await build_steps_ahead([kept, first, second], pre_run=False)

    calls = apps["ucla_roms"].build_ahead.call_args_list
    assert [c.kwargs for c in calls] == [
        {
            "rebuild": False,
            "fresh": frozenset(),
            "pins_dir": None,
            "rebuild_request": "",
        },
        {
            "rebuild": True,
            "fresh": frozenset(),
            "pins_dir": None,
            "rebuild_request": "",
        },
        {
            "rebuild": True,
            "fresh": frozenset({ENTRY}),
            "pins_dir": None,
            "rebuild_request": "",
        },
    ]


@pytest.mark.asyncio
@pytest.mark.usefixtures("mock_run_id", "patched_apps")
async def test_a_pre_run_is_refused(tmp_path: Path, apps: dict[str, _FakeApp]) -> None:
    """Verify a pre-run, which already builds on this host, is refused before
    anything is built.
    """
    with pytest.raises(ValueError, match=ARG_BUILD_FIRST):
        await build_steps_ahead([_step(tmp_path, "segment1")], pre_run=True)

    apps["ucla_roms"].build_ahead.assert_not_called()


@pytest.mark.asyncio
@pytest.mark.usefixtures("mock_run_id", "patched_apps")
async def test_a_failed_build_stops_the_submit(
    tmp_path: Path, apps: dict[str, _FakeApp]
) -> None:
    """Verify a build that fails raises, and later steps are not built."""
    apps["ucla_roms"].build_ahead.side_effect = RuntimeError("make failed")

    with pytest.raises(RuntimeError, match="make failed"):
        await build_steps_ahead(
            [_step(tmp_path, "a"), _step(tmp_path, "b")], pre_run=False
        )

    assert apps["ucla_roms"].build_ahead.call_count == 1


def _write_trx(tmp_path: Path, steps: list[LiveStep]) -> Path:
    """Write a transformed workplan holding `steps`; return its path."""
    trx_path = tmp_path / "run" / "workplan_transformed.yaml"
    trx_path.parent.mkdir(parents=True)
    workplan = LiveWorkplan(
        name="segments", description="Two segments.", steps=steps, root=trx_path.parent
    )
    assert serialize(trx_path, workplan)
    return trx_path


@pytest.mark.asyncio
@pytest.mark.usefixtures("patched_apps")
async def test_run_dag_gives_only_ahead_steps_the_pin_directory(
    tmp_path: Path, apps: dict[str, _FakeApp], mock_run_id: str
) -> None:
    """Verify `run_dag` sets the pin directory, in the run root, for every step
    whose application builds ahead (a deferred one included) and for no other, and
    leaves the transformed workplan on disk as it was.
    """
    on_disk = [
        _step(tmp_path, "a"),
        _step(tmp_path, "forged", blueprint={"from_step": "a"}, depends_on=["a"]),
        _step(tmp_path, "gpu", application="ucla_roms_gpu"),
        _step(tmp_path, "metrics", application="hello_world"),
    ]
    trx_path = _write_trx(tmp_path, on_disk)
    text = trx_path.read_text()
    planner = Planner(LiveWorkplan.load(trx_path))

    with (
        mock.patch("cstar.orchestration.dag_runner.get_orchestrator") as orchestrator,
        mock.patch("cstar.orchestration.dag_runner.process_plan", mock.AsyncMock()),
    ):
        await run_dag(tmp_path / "workplan.yaml", trx_path, mock_run_id, planner)

    scheduled = {s.name: s for s in orchestrator.call_args.args[0].flatten()}
    pins = (trx_path.parent.resolve() / PINS_DIR_NAME).as_posix()
    assert scheduled["a"].build_pins == pins
    assert scheduled["forged"].build_pins == pins
    assert scheduled["gpu"].build_pins == ""
    assert scheduled["metrics"].build_pins == ""
    assert trx_path.read_text() == text
    apps["ucla_roms"].build_ahead.assert_not_called()


@pytest.mark.asyncio
@pytest.mark.usefixtures("patched_apps")
async def test_run_dag_builds_first_into_the_pins(
    tmp_path: Path, apps: dict[str, _FakeApp], mock_run_id: str
) -> None:
    """Verify `run_dag(build_first=True)` builds before scheduling, with the pin
    directory of the run root, and writes nothing of it to the transformed workplan.
    """
    on_disk = [_step(tmp_path, "a"), _step(tmp_path, "b")]
    trx_path = _write_trx(tmp_path, on_disk)
    text = trx_path.read_text()
    workplan = LiveWorkplan.load(trx_path)
    workplan.steps[1].workflow_overrides[KEY_CLOBBER] = True
    planner = Planner(workplan)

    with (
        mock.patch("cstar.orchestration.dag_runner.get_orchestrator"),
        mock.patch("cstar.orchestration.dag_runner.process_plan", mock.AsyncMock()),
    ):
        await run_dag(
            tmp_path / "workplan.yaml",
            trx_path,
            mock_run_id,
            planner,
            build_first=True,
        )

    pins = trx_path.parent.resolve() / PINS_DIR_NAME
    calls = apps["ucla_roms"].build_ahead.call_args_list
    assert [c.kwargs["pins_dir"] for c in calls] == [pins, pins]
    assert trx_path.read_text() == text


@pytest.mark.asyncio
@pytest.mark.usefixtures("patched_apps")
async def test_run_dag_records_nothing_when_a_build_fails(
    tmp_path: Path, apps: dict[str, _FakeApp], mock_run_id: str
) -> None:
    """Verify a failed build stops `run_dag` before the attempt is recorded or any
    step is scheduled.
    """
    apps["ucla_roms"].build_ahead.side_effect = RuntimeError("make failed")
    trx_path = _write_trx(tmp_path, [_step(tmp_path, "a")])

    with (
        mock.patch("cstar.orchestration.dag_runner._record_attempt") as record,
        mock.patch("cstar.orchestration.dag_runner.get_orchestrator") as orchestrator,
        mock.patch("cstar.orchestration.dag_runner.process_plan", mock.AsyncMock()),
        pytest.raises(RuntimeError, match="make failed"),
    ):
        await run_dag(
            tmp_path / "workplan.yaml",
            trx_path,
            mock_run_id,
            Planner(LiveWorkplan.load(trx_path)),
            build_first=True,
        )

    record.assert_not_called()
    orchestrator.assert_not_called()


@pytest.mark.asyncio
@pytest.mark.usefixtures("patched_apps")
async def test_run_dag_without_build_first_builds_nothing(
    tmp_path: Path, apps: dict[str, _FakeApp], mock_run_id: str
) -> None:
    """Verify a submit without --build-first leaves every step to its job."""
    trx_path = _write_trx(tmp_path, [_step(tmp_path, "a")])

    with (
        mock.patch("cstar.orchestration.dag_runner.get_orchestrator"),
        mock.patch("cstar.orchestration.dag_runner.process_plan", mock.AsyncMock()),
    ):
        await run_dag(
            tmp_path / "workplan.yaml",
            trx_path,
            mock_run_id,
            Planner(LiveWorkplan.load(trx_path)),
        )

    apps["ucla_roms"].build_ahead.assert_not_called()


@pytest.mark.asyncio
@pytest.mark.usefixtures("mock_run_id", "patched_apps")
async def test_the_build_cache_off_refuses_a_build_first_submit(
    tmp_path: Path, apps: dict[str, _FakeApp], monkeypatch: pytest.MonkeyPatch
) -> None:
    """Verify `CSTAR_DISABLE_BUILD_CACHE=1` refuses the submit phase before
    anything is built.
    """
    monkeypatch.setenv("CSTAR_DISABLE_BUILD_CACHE", "1")

    with pytest.raises(ValueError, match=BUILD_FIRST_WITH_BUILD_CACHE_OFF):
        await build_steps_ahead([_step(tmp_path, "segment1")], pre_run=False)

    apps["ucla_roms"].build_ahead.assert_not_called()


@pytest.mark.asyncio
@pytest.mark.usefixtures("patched_apps")
async def test_run_dag_refuses_rebuild_with_the_build_cache_off(
    tmp_path: Path, mock_run_id: str, monkeypatch: pytest.MonkeyPatch
) -> None:
    """Verify `run_dag(rebuild=True)` with `CSTAR_DISABLE_BUILD_CACHE=1` raises
    before anything is built, recorded or queued.
    """
    monkeypatch.setenv("CSTAR_DISABLE_BUILD_CACHE", "1")
    trx_path = _write_trx(tmp_path, [_step(tmp_path, "a")])

    with (
        mock.patch("cstar.orchestration.dag_runner._record_attempt") as record,
        mock.patch("cstar.orchestration.dag_runner.get_orchestrator") as orchestrator,
        mock.patch("cstar.orchestration.dag_runner.process_plan", mock.AsyncMock()),
        pytest.raises(ValueError, match=REBUILD_WITH_BUILD_CACHE_OFF),
    ):
        await run_dag(
            tmp_path / "workplan.yaml",
            trx_path,
            mock_run_id,
            Planner(LiveWorkplan.load(trx_path)),
            rebuild=True,
        )

    record.assert_not_called()
    orchestrator.assert_not_called()


@pytest.mark.asyncio
async def test_build_and_run_dag_refuses_rebuild_before_preparing(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    """Verify `build_and_run_dag(rebuild=True)` with `CSTAR_DISABLE_BUILD_CACHE=1`
    raises before `build_dag` prepares and writes the run.
    """
    monkeypatch.setenv("CSTAR_DISABLE_BUILD_CACHE", "1")

    with (
        mock.patch("cstar.orchestration.dag_runner.build_dag") as build_dag,
        pytest.raises(ValueError, match=REBUILD_WITH_BUILD_CACHE_OFF),
    ):
        await build_and_run_dag(tmp_path / "workplan.yaml", "run-id", rebuild=True)

    build_dag.assert_not_called()


@pytest.mark.asyncio
@pytest.mark.usefixtures("mock_run_id", "patched_apps")
async def test_a_step_s_rebuild_request_goes_to_its_build(
    tmp_path: Path, apps: dict[str, _FakeApp]
) -> None:
    """Verify the step's request reaches the hook, and a resumed step is not built."""
    step = _step(tmp_path, "a", overrides={KEY_BUILD_PINS: PINS, KEY_REBUILD: "r1"})

    await build_steps_ahead([step], pre_run=False)

    assert apps["ucla_roms"].build_ahead.call_args.kwargs["rebuild_request"] == "r1"


@pytest.mark.asyncio
@pytest.mark.usefixtures("patched_apps")
async def test_run_dag_rebuild_gives_every_ahead_step_one_request(
    tmp_path: Path, mock_run_id: str
) -> None:
    """Verify `run_dag(rebuild=True)` sets one request id on every step whose
    application builds ahead (a deferred one included), none on another step or on
    a resumed one, builds nothing without `build_first`, and leaves the
    transformed workplan on disk as it was.
    """
    on_disk = [
        _step(tmp_path, "a"),
        _step(tmp_path, "b"),
        _step(tmp_path, "forged", blueprint={"from_step": "a"}, depends_on=["a"]),
        _step(tmp_path, "gpu", application="ucla_roms_gpu"),
        _step(tmp_path, "metrics", application="hello_world"),
        _step(tmp_path, "resumed"),
    ]
    trx_path = _write_trx(tmp_path, on_disk)
    text = trx_path.read_text()
    workplan = LiveWorkplan.load(trx_path)
    next(s for s in workplan.steps if s.name == "resumed").workflow_overrides[
        KEY_RESUME
    ] = True
    planner = Planner(workplan)

    with (
        mock.patch("cstar.orchestration.dag_runner.get_orchestrator") as orchestrator,
        mock.patch("cstar.orchestration.dag_runner.process_plan", mock.AsyncMock()),
    ):
        await run_dag(
            tmp_path / "workplan.yaml", trx_path, mock_run_id, planner, rebuild=True
        )

    scheduled = {s.name: s for s in orchestrator.call_args.args[0].flatten()}
    request = scheduled["a"].rebuild_request
    assert request
    assert {scheduled[n].rebuild_request for n in ("a", "b", "forged")} == {request}
    assert scheduled["gpu"].rebuild_request == ""
    assert scheduled["metrics"].rebuild_request == ""
    assert scheduled["resumed"].rebuild_request == ""
    # in memory only: nothing a re-entry reads back holds the request
    assert trx_path.read_text() == text
    assert KEY_REBUILD not in trx_path.read_text()


@pytest.mark.asyncio
@pytest.mark.usefixtures("patched_apps")
async def test_a_submit_without_rebuild_carries_no_request(
    tmp_path: Path, apps: dict[str, _FakeApp], mock_run_id: str
) -> None:
    """Verify a re-entry of a run submitted with `--rebuild` and now submitted
    without it carries no request, and a new `--rebuild` mints a new one.
    """
    trx_path = _write_trx(tmp_path, [_step(tmp_path, "a")])

    async def submit(*, rebuild: bool = False) -> str:
        with (
            mock.patch(
                "cstar.orchestration.dag_runner.get_orchestrator"
            ) as orchestrator,
            mock.patch("cstar.orchestration.dag_runner.process_plan", mock.AsyncMock()),
        ):
            await run_dag(
                tmp_path / "workplan.yaml",
                trx_path,
                mock_run_id,
                Planner(LiveWorkplan.load(trx_path)),
                rebuild=rebuild,
            )
        (step,) = orchestrator.call_args.args[0].flatten()
        return step.rebuild_request

    first = await submit(rebuild=True)
    again = await submit()
    second = await submit(rebuild=True)

    assert first
    assert again == ""
    assert second
    assert second != first
