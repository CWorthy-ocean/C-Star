"""The submit phase that builds ahead (`build_steps_ahead`, `record_prebuilt`) and its
place in `run_dag`: with ``--build-first``, and on its own on a system whose jobs
cannot compile, where it also refuses the steps it cannot build.
"""

import logging
import typing as t
from datetime import datetime
from pathlib import Path
from unittest import mock

import pytest

from cstar.applications.core import BuildSupport
from cstar.base.exceptions import CstarError, CstarExpectationFailed
from cstar.entrypoint.utils import (
    ARG_BUILD_FIRST,
    ARG_CLOBBER,
    ARG_PRE_RUN,
    ARG_PREBUILT,
)
from cstar.orchestration.adapter import StepToRunRequestAdapter
from cstar.orchestration.dag_runner import (
    build_steps_ahead,
    jobs_compile,
    record_prebuilt,
    run_dag,
)
from cstar.orchestration.launch.common import resolve_prior_attempt
from cstar.orchestration.launch.local import LocalHandle
from cstar.orchestration.models import (
    KEY_CLOBBER,
    KEY_PREBUILT,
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
from cstar.system.toolchain import COMPUTE_NODE_BUILDS, Toolchain

ENTRY = Path("/cache/builds/ucla_roms/abc123")
"""The build cache entry the fake application's hook returns."""


class _FakeApp:
    """An application definition reduced to what the submit phase reads."""

    def __init__(self, name: str, support: BuildSupport, entry: Path = ENTRY) -> None:
        self.name = name
        self.build_support = support
        self.build_ahead = mock.Mock(return_value=entry)
        self.toolchain = "cpu"
        self.pre_runnable = True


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
    )
    return LiveStep.from_step(step, update={"working_dir": tmp_path / "tasks" / name})


async def _record_status(name: str, run_id: str, status: Status) -> None:
    """Write the sentinel of a prior attempt of step `name` with `status`."""
    handle = LocalHandle(pid="1", name=name, run_id=run_id, start_at=datetime.now())
    handle.status = status
    await StateRepository().put_sentinel(handle)


@pytest.mark.asyncio
@pytest.mark.usefixtures("mock_run_id")
async def test_an_ahead_step_is_built_and_gets_its_entry(
    tmp_path: Path, apps: dict[str, _FakeApp], patched_apps: mock.Mock
) -> None:
    """Verify an AHEAD step's merged blueprint goes to its application's hook, and
    the entry it returns becomes the step's prebuilt override.
    """
    step = _step(tmp_path, "segment1")

    entries = await build_steps_ahead([step], pre_run=False, build_first=True)

    apps["ucla_roms"].build_ahead.assert_called_once_with(
        "blueprint of segment1", rebuild=False, fresh=frozenset()
    )
    assert entries == {"segment1": ENTRY.as_posix()}
    assert step.workflow_overrides[KEY_PREBUILT] == ENTRY.as_posix()
    assert step.prebuilt == ENTRY.as_posix()


@pytest.mark.asyncio
@pytest.mark.usefixtures("mock_run_id", "patched_apps")
async def test_the_entry_reaches_the_command_line(tmp_path: Path) -> None:
    """Verify the job of a step built ahead is handed its entry with --prebuilt."""
    step = _step(tmp_path, "segment1")

    await build_steps_ahead([step], pre_run=False, build_first=True)
    command = StepToRunRequestAdapter().adapt(step).command

    assert command[command.index(ARG_PREBUILT) + 1] == ENTRY.as_posix()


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
            [python_step, gpu_step, deferred], pre_run=False, build_first=True
        )

    assert entries == {}
    for app in apps.values():
        app.build_ahead.assert_not_called()
    for step in (python_step, gpu_step, deferred):
        assert KEY_PREBUILT not in step.workflow_overrides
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

    entries = await build_steps_ahead(
        [done, redo, failed, resumed], pre_run=False, build_first=True
    )

    assert sorted(entries) == ["failed", "redo"]
    assert KEY_PREBUILT not in done.workflow_overrides
    assert KEY_PREBUILT not in resumed.workflow_overrides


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

    await build_steps_ahead([kept, first, second], pre_run=False, build_first=True)

    calls = apps["ucla_roms"].build_ahead.call_args_list
    assert [c.kwargs for c in calls] == [
        {"rebuild": False, "fresh": frozenset()},
        {"rebuild": True, "fresh": frozenset()},
        {"rebuild": True, "fresh": frozenset({ENTRY})},
    ]


@pytest.mark.asyncio
@pytest.mark.usefixtures("mock_run_id", "patched_apps")
async def test_a_pre_run_is_refused(tmp_path: Path, apps: dict[str, _FakeApp]) -> None:
    """Verify a pre-run, which already builds on this host, is refused before
    anything is built.
    """
    with pytest.raises(ValueError, match=ARG_BUILD_FIRST):
        await build_steps_ahead(
            [_step(tmp_path, "segment1")], pre_run=True, build_first=True
        )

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
            [_step(tmp_path, "a"), _step(tmp_path, "b")],
            pre_run=False,
            build_first=True,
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


def test_record_prebuilt_writes_only_the_entries(tmp_path: Path) -> None:
    """Verify the entries are written into the transformed workplan on disk, and
    the in-memory selections of a re-entry (clobber, resume) are not.
    """
    trx_path = _write_trx(tmp_path, [_step(tmp_path, "a"), _step(tmp_path, "b")])

    record_prebuilt(trx_path, {"a": ENTRY.as_posix()})

    reloaded = {s.name: s for s in LiveWorkplan.load(trx_path).steps}
    assert reloaded["a"].workflow_overrides == {KEY_PREBUILT: ENTRY.as_posix()}
    assert reloaded["b"].workflow_overrides == {}


def test_record_prebuilt_warns_instead_of_raising(
    tmp_path: Path, caplog: pytest.LogCaptureFixture
) -> None:
    """Verify a transformed workplan that cannot be rewritten is warned about."""
    with caplog.at_level(logging.WARNING):
        record_prebuilt(tmp_path / "missing.yaml", {"a": ENTRY.as_posix()})

    assert "Could not record the prebuilt builds" in caplog.text


@pytest.mark.asyncio
@pytest.mark.usefixtures("patched_apps")
async def test_run_dag_builds_first_and_records_the_entries(
    tmp_path: Path, apps: dict[str, _FakeApp], mock_run_id: str
) -> None:
    """Verify `run_dag(build_first=True)` builds before scheduling, hands the steps
    their entries, and records them in the transformed workplan, while a clobber
    selected only in memory stays off disk.
    """
    on_disk = [_step(tmp_path, "a"), _step(tmp_path, "b")]
    trx_path = _write_trx(tmp_path, on_disk)
    workplan = LiveWorkplan.load(trx_path)
    workplan.steps[1].workflow_overrides[KEY_CLOBBER] = True
    planner = Planner(workplan)

    with (
        mock.patch("cstar.orchestration.dag_runner.get_orchestrator") as orchestrator,
        mock.patch("cstar.orchestration.dag_runner.process_plan", mock.AsyncMock()),
    ):
        await run_dag(
            tmp_path / "workplan.yaml",
            trx_path,
            mock_run_id,
            planner,
            build_first=True,
        )

    scheduled = orchestrator.call_args.args[0]
    assert {s.name: s.prebuilt for s in scheduled.flatten()} == {
        "a": ENTRY.as_posix(),
        "b": ENTRY.as_posix(),
    }
    reloaded = {s.name: s for s in LiveWorkplan.load(trx_path).steps}
    assert reloaded["a"].workflow_overrides == {KEY_PREBUILT: ENTRY.as_posix()}
    assert reloaded["b"].workflow_overrides == {KEY_PREBUILT: ENTRY.as_posix()}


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


# --- a system whose jobs cannot compile (compute_node_builds: false) -----------


@pytest.fixture
def no_compile_nodes() -> t.Iterator[mock.Mock]:
    """A system whose toolchains say their compute nodes cannot compile."""
    sysmgr = mock.Mock()
    sysmgr.name = "elja"
    sysmgr.toolchain.return_value = Toolchain(
        compiler="gnu", mpi_prefix="mpirun", compute_node_builds=False
    )
    with mock.patch("cstar.orchestration.dag_runner.get_sysmgr", return_value=sysmgr):
        yield sysmgr


@pytest.mark.asyncio
@pytest.mark.usefixtures("mock_run_id", "patched_apps")
async def test_ahead_steps_are_built_without_the_option_where_jobs_cannot_compile(
    tmp_path: Path,
    apps: dict[str, _FakeApp],
    no_compile_nodes: mock.Mock,
    caplog: pytest.LogCaptureFixture,
) -> None:
    """Verify an AHEAD step is built on the submit host with no --build-first, and
    the log says why.
    """
    step = _step(tmp_path, "segment1")

    with caplog.at_level(logging.INFO):
        entries = await build_steps_ahead([step], pre_run=False, build_first=False)

    assert entries == {"segment1": ENTRY.as_posix()}
    assert step.prebuilt == ENTRY.as_posix()
    apps["ucla_roms"].build_ahead.assert_called_once()
    no_compile_nodes.toolchain.assert_called_with("cpu")
    assert f"Jobs on elja cannot compile ({COMPUTE_NODE_BUILDS}: false)" in caplog.text


@pytest.mark.asyncio
@pytest.mark.usefixtures("mock_run_id", "patched_apps", "no_compile_nodes")
async def test_the_option_is_not_an_error_where_jobs_cannot_compile(
    tmp_path: Path, apps: dict[str, _FakeApp]
) -> None:
    """Verify --build-first on such a system builds the same steps, once."""
    entries = await build_steps_ahead(
        [_step(tmp_path, "segment1")], pre_run=False, build_first=True
    )

    assert entries == {"segment1": ENTRY.as_posix()}
    apps["ucla_roms"].build_ahead.assert_called_once()


@pytest.mark.asyncio
@pytest.mark.usefixtures("mock_run_id", "patched_apps", "no_compile_nodes")
async def test_a_pre_run_builds_and_refuses_nothing_where_jobs_cannot_compile(
    tmp_path: Path, apps: dict[str, _FakeApp]
) -> None:
    """Verify a pre-run, which builds on this host already, is left alone: nothing
    is built ahead and no step is refused.
    """
    steps = [
        _step(tmp_path, "segment1"),
        _step(tmp_path, "gpu", application="ucla_roms_gpu"),
        _step(tmp_path, "forged", blueprint={"from_step": "forge"}),
    ]

    entries = await build_steps_ahead(steps, pre_run=True, build_first=False)

    assert entries == {}
    for app in apps.values():
        app.build_ahead.assert_not_called()


@pytest.mark.asyncio
@pytest.mark.usefixtures("mock_run_id", "patched_apps", "no_compile_nodes")
async def test_steps_that_cannot_be_built_here_are_refused_before_any_build(
    tmp_path: Path, apps: dict[str, _FakeApp]
) -> None:
    """Verify an IN_JOB step and a deferred AHEAD step are refused together, each
    with what to do, before the AHEAD step listed first is built; a step with
    nothing to compile is not named.
    """
    apps["forge"] = _FakeApp("forge", BuildSupport.NONE)
    steps = [
        _step(tmp_path, "segment1"),
        _step(tmp_path, "forge", application="forge"),
        _step(tmp_path, "forged", blueprint={"from_step": "forge"}),
        _step(tmp_path, "gpu", application="ucla_roms_gpu"),
        _step(tmp_path, "metrics", application="hello_world"),
    ]

    with pytest.raises(CstarExpectationFailed) as raised:
        await build_steps_ahead(steps, pre_run=False, build_first=False)

    message = str(raised.value)
    assert f"{COMPUTE_NODE_BUILDS}: false" in message
    assert "step 'forged': its blueprint is produced by step 'forge'" in message
    assert "cstar blueprint submit" in message
    assert "step 'gpu': application 'ucla_roms_gpu' does not build ahead" in message
    assert ARG_PRE_RUN in message
    assert "metrics" not in message
    assert "segment1" not in message
    for app in apps.values():
        app.build_ahead.assert_not_called()


@pytest.mark.asyncio
@pytest.mark.usefixtures("mock_run_id", "patched_apps", "no_compile_nodes")
async def test_steps_with_nothing_to_compile_are_never_refused(
    tmp_path: Path,
) -> None:
    """Verify a plan of Python steps passes on a system whose jobs cannot compile."""
    steps = [
        _step(tmp_path, "metrics", application="hello_world"),
        _step(tmp_path, "more", application="hello_world"),
    ]

    assert await build_steps_ahead(steps, pre_run=False, build_first=False) == {}


@pytest.mark.asyncio
@pytest.mark.usefixtures("patched_apps", "no_compile_nodes")
async def test_done_and_resumed_steps_are_not_refused(
    tmp_path: Path, mock_run_id: str
) -> None:
    """Verify a step that will not compile again is not refused: one Done (for
    example by a pre-run, which the launch then resumes) and one resumed.
    """
    await _record_status("prepared", mock_run_id, Status.Done)
    await _record_status("forged", mock_run_id, Status.Done)
    steps = [
        _step(tmp_path, "prepared", application="ucla_roms_gpu"),
        _step(tmp_path, "forged", blueprint={"from_step": "forge"}),
        _step(
            tmp_path,
            "resumed",
            application="ucla_roms_gpu",
            overrides={KEY_RESUME: True},
        ),
    ]

    assert await build_steps_ahead(steps, pre_run=False, build_first=False) == {}


@pytest.mark.asyncio
@pytest.mark.usefixtures("patched_apps", "no_compile_nodes")
async def test_a_failed_step_is_resubmitted_with_the_cached_build(
    tmp_path: Path, apps: dict[str, _FakeApp], mock_run_id: str
) -> None:
    """Verify a failed step is handed the cached entry without rebuilding it, and
    its relaunch, clobbered after the failure, copies that build: its job gets both
    --clobber and --prebuilt.
    """
    await _record_status("segment1", mock_run_id, Status.Failed)
    step = _step(tmp_path, "segment1")

    await build_steps_ahead([step], pre_run=False, build_first=False)
    reuse = resolve_prior_attempt(step, Status.Failed)
    command = StepToRunRequestAdapter().adapt(step).command

    assert apps["ucla_roms"].build_ahead.call_args.kwargs["rebuild"] is False
    assert reuse is False
    assert ARG_CLOBBER in command
    assert command[command.index(ARG_PREBUILT) + 1] == ENTRY.as_posix()


def test_jobs_compile_reads_the_applications_toolchain() -> None:
    """Verify the toolchain the application builds with decides, and a toolchain the
    system lacks counts as compiling (the job reports the missing toolchain).
    """
    app = _FakeApp("ucla_roms_gpu", BuildSupport.IN_JOB)
    app.toolchain = "gpu"
    sysmgr = mock.Mock()

    with mock.patch("cstar.orchestration.dag_runner.get_sysmgr", return_value=sysmgr):
        sysmgr.toolchain.return_value = Toolchain(
            compiler="nvfortran", mpi_prefix="srun", compute_node_builds=False
        )
        assert jobs_compile(app) is False  # type: ignore[arg-type]
        sysmgr.toolchain.assert_called_with("gpu")

        sysmgr.toolchain.side_effect = CstarError("elja has no GPU toolchain")
        assert jobs_compile(app) is True  # type: ignore[arg-type]


@pytest.mark.asyncio
@pytest.mark.usefixtures("patched_apps")
async def test_run_dag_builds_where_jobs_cannot_compile(
    tmp_path: Path, apps: dict[str, _FakeApp], mock_run_id: str
) -> None:
    """Verify `run_dag` without --build-first builds ahead on such a system and
    records the entries in the transformed workplan.
    """
    trx_path = _write_trx(tmp_path, [_step(tmp_path, "a")])

    with (
        mock.patch("cstar.orchestration.dag_runner.jobs_compile", return_value=False),
        mock.patch("cstar.orchestration.dag_runner.get_orchestrator"),
        mock.patch("cstar.orchestration.dag_runner.process_plan", mock.AsyncMock()),
    ):
        await run_dag(
            tmp_path / "workplan.yaml",
            trx_path,
            mock_run_id,
            Planner(LiveWorkplan.load(trx_path)),
        )

    apps["ucla_roms"].build_ahead.assert_called_once()
    reloaded = LiveWorkplan.load(trx_path).steps[0]
    assert reloaded.workflow_overrides == {KEY_PREBUILT: ENTRY.as_posix()}


@pytest.mark.asyncio
@pytest.mark.usefixtures("patched_apps")
async def test_run_dag_refuses_before_recording_or_building(
    tmp_path: Path, apps: dict[str, _FakeApp], mock_run_id: str
) -> None:
    """Verify a refused step stops `run_dag` before any build, before the attempt is
    recorded, and before anything is scheduled.
    """
    trx_path = _write_trx(
        tmp_path,
        [_step(tmp_path, "a"), _step(tmp_path, "gpu", application="ucla_roms_gpu")],
    )

    with (
        mock.patch("cstar.orchestration.dag_runner.jobs_compile", return_value=False),
        mock.patch("cstar.orchestration.dag_runner._record_attempt") as record,
        mock.patch("cstar.orchestration.dag_runner.get_orchestrator") as orchestrator,
        mock.patch("cstar.orchestration.dag_runner.process_plan", mock.AsyncMock()),
        pytest.raises(CstarExpectationFailed, match="step 'gpu'"),
    ):
        await run_dag(
            tmp_path / "workplan.yaml",
            trx_path,
            mock_run_id,
            Planner(LiveWorkplan.load(trx_path)),
        )

    apps["ucla_roms"].build_ahead.assert_not_called()
    record.assert_not_called()
    orchestrator.assert_not_called()
