import asyncio
import contextlib
import datetime
import shlex
import subprocess
import threading
import time
import typing as t
from collections.abc import Iterator
from pathlib import Path
from unittest import mock

import psutil
import pytest
from psutil import NoSuchProcess

from cstar.base.exceptions import CstarError, CstarExpectationFailed
from cstar.entrypoint.utils import ARG_CLOBBER, ARG_PRE_RUN, ARG_RESUME
from cstar.orchestration.launch.local import (
    LocalComputeSpec,
    LocalHandle,
    LocalLauncher,
    ProxiedRunRequestFormatter,
    TimeConstrainedRunRequestEnricher,
    _still_running,
)
from cstar.orchestration.launch.slurm import SlurmHandle, SlurmLauncher
from cstar.orchestration.models import KEY_CLOBBER, KEY_PRE_RUN, KEY_RESUME, Step
from cstar.orchestration.orchestration import (
    LiveStep,
    RunRequest,
    RunRequestCommandFormatter,
    Status,
    Task,
    Workplan,
)
from cstar.orchestration.serialization import deserialize, model_to_yaml
from cstar.orchestration.state import StateRepository

WHICH = "cstar.orchestration.launch.local.shutil.which"
"""Where the timeout executable is looked up."""

HOSTNAME = "cstar.orchestration.launch.local.socket.gethostname"
"""Where the local launcher looks up the host it runs on."""

T0 = datetime.datetime(2026, 10, 15, 12, 0, tzinfo=datetime.UTC)
"""When the prior attempt of the re-entry tests was submitted."""


@pytest.mark.parametrize(
    ("exit_code", "expected"),
    [
        pytest.param(0, Status.Done, id="clean exit"),
        pytest.param(3, Status.Failed, id="failure exit"),
    ],
)
async def test_locallauncher_query_status_observes_exit(
    exit_code: int,
    expected: Status,
) -> None:
    """Verify a process that exits on its own is reported as terminal.

    Popen only records an exit when it is polled; a status query that reads
    `returncode` without polling reports the task as running forever.
    """
    process = subprocess.Popen(["sh", "-c", f"exit {exit_code}"])
    handle = LocalHandle(
        pid=str(process.pid),
        name="observed",
        run_id="test-run",
        start_at=datetime.datetime.now(tz=datetime.UTC),
        status=Status.Running,
    )
    handle.process = process

    status = Status.Running
    for _ in range(100):
        status = await LocalLauncher.query_status(handle)
        if status != Status.Running:
            break
        await asyncio.sleep(0.05)

    assert status == expected


@pytest.mark.parametrize(
    ("dep_status", "exp_rc", "exp_status", "exp_ran"),
    [
        pytest.param(Status.Done, 0, Status.Done, True, id="done dependency runs"),
        pytest.param(
            Status.Failed, 1, Status.Failed, False, id="failed dependency aborts"
        ),
        pytest.param(
            Status.Running, 1, Status.Failed, False, id="vanished dependency aborts"
        ),
    ],
)
def test_proxy_script_propagates_dependency_outcome(
    tmp_path: Path,
    wp_templates_dir: Path,
    dep_status: Status,
    exp_rc: int,
    exp_status: Status,
    exp_ran: bool,
) -> None:
    """Verify the proxy script inspects a finished dependency's recorded outcome.

    A dependency whose process exited without reaching `Done` (it failed, or
    died before recording a terminal status) must abort the step instead of
    running it against incomplete upstream output.
    """
    wp_path = wp_templates_dir / "single_step.yaml"
    workplan = deserialize(wp_path, Workplan)
    live_step = LiveStep.from_step(workplan.steps[0])

    dep_process = subprocess.Popen(["sh", "-c", "exit 0"])
    dep_process.wait()
    dep_handle = LocalHandle(
        pid=str(dep_process.pid),
        name="dep",
        run_id="fake-run-id",
        start_at=datetime.datetime.now(tz=datetime.UTC),
        status=dep_status,
    )

    dep_sentinel = StateRepository.sentinel_path("dep")
    dep_sentinel.parent.mkdir(parents=True, exist_ok=True)
    dep_sentinel.write_text(f"name: dep\nstatus: {dep_status.value}\n")

    marker = tmp_path / "step-ran.txt"
    script = ProxiedRunRequestFormatter(live_step, [dep_handle]).format(
        RunRequest(command=["touch", str(marker)])
    )
    script_path = tmp_path / "script.sh"
    script_path.write_text(script)

    proxy = subprocess.Popen(["sh", str(script_path)], stdout=subprocess.DEVNULL)
    own_sentinel = _record_proxy(live_step.name, proxy.pid)

    assert proxy.wait(timeout=30) == exp_rc
    assert marker.exists() == exp_ran
    assert f"status: {exp_status.value}" in own_sentinel.read_text()


def _record_proxy(step_name: str, pid: int) -> Path:
    """Write a step's sentinel as the launcher does once its proxy has started."""
    sentinel = StateRepository.sentinel_path(step_name)
    sentinel.parent.mkdir(parents=True, exist_ok=True)
    sentinel.write_text(
        f"pid: '{pid}'\nname: {step_name}\nstatus: {Status.Submitted.value}\n"
    )
    return sentinel


def test_proxy_script_records_running_only_after_its_sentinel(
    tmp_path: Path, wp_templates_dir: Path
) -> None:
    """Verify the proxy waits for the launcher to record it in the sentinel
    before it records the step running: written earlier, the launcher's record
    would replace it and leave the running step recorded as queued.
    """
    live_step = LiveStep.from_step(
        deserialize(wp_templates_dir / "single_step.yaml", Workplan).steps[0]
    )
    script = ProxiedRunRequestFormatter(live_step).format(
        RunRequest(command=["sleep", "3"])
    )
    script_path = tmp_path / "script.sh"
    script_path.write_text(script)

    proxy = subprocess.Popen(["sh", str(script_path)], stdout=subprocess.DEVNULL)
    try:
        time.sleep(0.5)
        sentinel = _record_proxy(live_step.name, proxy.pid)

        for _ in range(40):
            if f"status: {Status.Running.value}" in sentinel.read_text():
                break
            time.sleep(0.05)
        assert f"status: {Status.Running.value}" in sentinel.read_text()
        assert proxy.wait(timeout=30) == 0
        assert f"status: {Status.Done.value}" in sentinel.read_text()
    finally:
        with contextlib.suppress(NoSuchProcess):
            for child in psutil.Process(proxy.pid).children(recursive=True):
                child.kill()
        proxy.kill()
        proxy.wait()


@pytest.mark.parametrize(
    "overrides",
    [
        pytest.param({"local": {}}, id="empty local overrides"),
        pytest.param({}, id="no overrides"),
        pytest.param(
            {"scheduler": {"num_cpus": 4}},
            id="foreign launcher overrides ignored",
        ),
    ],
)
def test_locallauncher_adapt_step_formatter_selection(
    wp_templates_dir: Path,
    overrides: dict[str, dict[str, str]],
) -> None:
    """Verify that the `LocalLauncher` converts a step into a proxied command script.

    The compute overrides are parameterized to ensure that empty overrides and not
    specifying overrides result in the same behavior.

    TODO: consider evaluating an empty overrides block as a configuration failure, instead.
    """
    wp_path = wp_templates_dir / "single_step.yaml"
    workplan = deserialize(wp_path, Workplan)
    live_step = LiveStep.from_step(
        workplan.steps[0],
        update={
            "compute_overrides": overrides,
        },
    )

    step_command = LocalLauncher.adapt_step(live_step, [])

    assert "update_status" in step_command

    # confirm that compute overrides are required to modify the command
    assert "timeout" not in step_command


@pytest.mark.parametrize(
    ("overrides", "exp_timeout", "exp_fk_timeout"),
    [
        pytest.param(
            {"local": {"max_walltime": "01:30"}},
            "90s",
            "2s",
            id="default fk-timeout",
        ),
        pytest.param(
            {"local": {"force_kill_timeout": "00:00:05"}},
            "600s",
            "5s",
            id="default duration",
        ),
        pytest.param(
            {"local": {"max_walltime": "00:01:00", "force_kill_timeout": "00:00:42"}},
            "60s",
            "42s",
            id="no defaults",
        ),
        pytest.param(
            {"local": {"max_walltime": "00:60:00", "force_kill_timeout": "00:00:00"}},
            "3600s",
            "0s",
            id="zero fk-timeout",
        ),
    ],
)
def test_locallauncher_adapt_step_with_compute_overrides(
    wp_templates_dir: Path,
    overrides: dict[str, dict[str, str]],
    exp_timeout: str,
    exp_fk_timeout: str,
) -> None:
    """Verify that the `LocalLauncher.adapt` results in the appropriate change
    to the underlying command and user-specified overrides are honored.
    """
    wp_path = wp_templates_dir / "single_step.yaml"
    workplan = deserialize(wp_path, Workplan)
    live_step = LiveStep.from_step(
        workplan.steps[0],
        update={
            "compute_overrides": overrides,
        },
    )

    with mock.patch(
        WHICH, side_effect=lambda exe: f"/usr/bin/{exe}" if exe == "timeout" else None
    ):
        step_command = LocalLauncher.adapt_step(live_step, [])

    # confirm that compute overrides are required to modify the command
    assert f"timeout -k {exp_fk_timeout} {exp_timeout}" in step_command


@pytest.mark.parametrize(
    ("available", "expected"),
    [
        pytest.param({"timeout": "/bin/timeout"}, "/bin/timeout", id="timeout"),
        pytest.param({"gtimeout": "/brew/gtimeout"}, "/brew/gtimeout", id="gtimeout"),
        pytest.param(
            {"timeout": "/bin/timeout", "gtimeout": "/brew/gtimeout"},
            "/bin/timeout",
            id="timeout preferred",
        ),
    ],
)
def test_timeout_enricher_uses_resolved_executable(
    available: dict[str, str], expected: str
) -> None:
    """Verify the enricher prefixes the command with whichever executable resolves."""
    enricher = TimeConstrainedRunRequestEnricher(LocalComputeSpec())

    with mock.patch(WHICH, side_effect=available.get):
        request = enricher.enrich(RunRequest(command=["echo", "hi"]))

    assert request.command[:2] == [expected, "-k"]
    assert request.command[-2:] == ["echo", "hi"]


def test_timeout_enricher_executable_path_survives_rendering() -> None:
    """Verify a path with a space survives the quoting of the rendered command."""
    enricher = TimeConstrainedRunRequestEnricher(LocalComputeSpec())
    path = "/Users/First Last/envs/cstar-env/bin/timeout"

    with mock.patch(WHICH, side_effect={"timeout": path}.get):
        request = enricher.enrich(RunRequest(command=["echo", "hi"]))

    assert request.command[0] == path
    rendered = RunRequestCommandFormatter().format(request)
    assert shlex.split(rendered)[0] == path


def test_timeout_enricher_raises_without_executable() -> None:
    """Verify the enricher refuses to build a command when no timeout resolves."""
    enricher = TimeConstrainedRunRequestEnricher(LocalComputeSpec())

    with (
        mock.patch(WHICH, return_value=None),
        pytest.raises(CstarExpectationFailed, match="coreutils"),
    ):
        enricher.enrich(RunRequest(command=["echo", "hi"]))


def _workplan(overrides_by_step: dict[str, dict[str, dict[str, str]]]) -> Workplan:
    """Build a workplan whose steps carry the given compute overrides."""
    return Workplan(
        name="timeout-check",
        description="steps with and without a local walltime",
        steps=[
            Step(
                name=name,
                application="hello_world",
                blueprint="blueprint.yaml",
                compute_overrides=overrides,
            )
            for name, overrides in overrides_by_step.items()
        ],
    )


WALLTIME = {"local": {"max_walltime": "00:05:00"}}


def test_check_preconditions_names_every_walltime_step() -> None:
    """Verify a missing timeout is reported once, naming all steps that need it."""
    workplan = _workplan({"a": WALLTIME, "b": {}, "c": WALLTIME})

    with (
        mock.patch(WHICH, return_value=None),
        pytest.raises(CstarExpectationFailed) as exc_info,
    ):
        LocalLauncher.check_preconditions(workplan)

    msg = str(exc_info.value)
    assert "'a'" in msg
    assert "'b'" not in msg
    assert "'c'" in msg
    assert "coreutils" in msg


def test_check_preconditions_names_force_kill_only_step() -> None:
    """Verify a step overriding only the grace period is named: it gets the default walltime."""
    workplan = _workplan(
        {"kill-only": {"local": {"force_kill_timeout": "00:00:05"}}, "none": {}}
    )

    with (
        mock.patch(WHICH, return_value=None),
        pytest.raises(CstarExpectationFailed, match="'kill-only'") as exc_info,
    ):
        LocalLauncher.check_preconditions(workplan)

    assert "'none'" not in str(exc_info.value)


def test_check_preconditions_ignores_malformed_local_overrides() -> None:
    """Verify a step whose local overrides are invalid is not named: it runs without timeout."""
    workplan = _workplan({"bad": {"local": {"max_walltime": "not-a-time"}}})

    with mock.patch(WHICH, return_value=None):
        LocalLauncher.check_preconditions(workplan)


@pytest.mark.parametrize(
    ("overrides_by_step", "available"),
    [
        pytest.param({"a": WALLTIME}, {"gtimeout": "/brew/gtimeout"}, id="resolves"),
        pytest.param(
            {"a": {}, "b": {"scheduler": {"num_cpus": 4}}}, {}, id="no walltime"
        ),
    ],
)
def test_check_preconditions_passes(
    overrides_by_step: dict[str, dict[str, dict[str, str]]],
    available: dict[str, str],
) -> None:
    """Verify no error when a timeout resolves or no step needs one."""
    with mock.patch(WHICH, side_effect=available.get):
        LocalLauncher.check_preconditions(_workplan(overrides_by_step))


def test_check_preconditions_without_workplan() -> None:
    """Verify the absence of a workplan is a no-op."""
    with mock.patch(WHICH, return_value=None):
        LocalLauncher.check_preconditions(None)


@pytest.mark.usefixtures("read_yaml_intercept")
async def test_locallauncher_launch_reuses_done_prior_handle(
    wp_templates_dir: Path,
    mock_run_id: str,
) -> None:
    """Verify a prior handle that terminated successfully is adopted instead
    of resubmitting the step.
    """
    wp_path = wp_templates_dir / "single_step.yaml"
    workplan = deserialize(wp_path, Workplan)
    live_step = LiveStep.from_step(workplan.steps[0])

    prior_handle = LocalHandle(
        pid="12345",
        name=live_step.name,
        run_id=mock_run_id,
        start_at=datetime.datetime.now(tz=datetime.UTC),
        status=Status.Done,
    )
    await StateRepository().put_sentinel(prior_handle)

    with (
        mock.patch.object(LocalLauncher, "_submit", mock.AsyncMock()) as mock_submit,
        mock.patch(
            "cstar.orchestration.launch.local.warn_of_clobbered_output"
        ) as mock_warn,
    ):
        task = await LocalLauncher.launch(live_step, [], run_uuid="")

    mock_submit.assert_not_awaited()
    mock_warn.assert_not_called()
    assert task.handle.pid == prior_handle.pid
    assert task.handle.status == Status.Done


@pytest.mark.parametrize(
    ("prior_uuid", "adopted"),
    [
        pytest.param("earlier", False, id="another-run"),
        pytest.param("this", True, id="this-run"),
        pytest.param("", True, id="sentinel-before-uuids"),
    ],
)
@pytest.mark.usefixtures("read_yaml_intercept")
async def test_locallauncher_launch_ignores_the_sentinel_of_another_run(
    wp_templates_dir: Path,
    mock_run_id: str,
    prior_uuid: str,
    adopted: bool,
) -> None:
    """Verify an expired Done prior handle recording another run's manifest uuid
    is not adopted and the step is submitted again; a handle of this run, or
    one whose run cannot be told, is adopted.
    """
    workplan = deserialize(wp_templates_dir / "single_step.yaml", Workplan)
    live_step = LiveStep.from_step(workplan.steps[0])
    prior_handle = LocalHandle(
        pid="12345",
        name=live_step.name,
        run_id=mock_run_id,
        start_at=datetime.datetime.now(tz=datetime.UTC),
        status=Status.Done,
        run_uuid=prior_uuid,
    )
    await StateRepository().put_sentinel(prior_handle)
    new_handle = LocalHandle(
        pid="999",
        name=live_step.name,
        run_id=mock_run_id,
        start_at=datetime.datetime.now(tz=datetime.UTC),
        status=Status.Submitted,
    )

    with mock.patch.object(
        LocalLauncher, "_submit", mock.AsyncMock(return_value=new_handle)
    ) as mock_submit:
        task = await LocalLauncher.launch(live_step, [], run_uuid="this")

    assert mock_submit.await_count == (0 if adopted else 1)
    assert task.handle.pid == ("12345" if adopted else "999")
    if not adopted:
        # a stale pre-run or failure must not steer the new submission
        assert mock_submit.await_args is not None
        assert mock_submit.await_args.kwargs["after_pre_run"] is False
        assert KEY_CLOBBER not in mock_submit.await_args.args[0].workflow_overrides


@pytest.mark.usefixtures("read_yaml_intercept")
async def test_locallauncher_launch_resubmits_failed_prior_handle_with_clobber(
    wp_templates_dir: Path,
    mock_run_id: str,
) -> None:
    """Verify a failed prior handle causes a resubmission with clobber set,
    when the step is not marked for resume.
    """
    wp_path = wp_templates_dir / "single_step.yaml"
    workplan = deserialize(wp_path, Workplan)
    live_step = LiveStep.from_step(workplan.steps[0])

    prior_handle = LocalHandle(
        pid="12345",
        name=live_step.name,
        run_id=mock_run_id,
        start_at=datetime.datetime.now(tz=datetime.UTC),
        status=Status.Failed,
    )
    await StateRepository().put_sentinel(prior_handle)

    fake_new_handle = LocalHandle(
        pid="999",
        name=live_step.name,
        run_id=mock_run_id,
        start_at=datetime.datetime.now(tz=datetime.UTC),
        status=Status.Submitted,
    )
    with (
        mock.patch.object(
            LocalLauncher, "_submit", mock.AsyncMock(return_value=fake_new_handle)
        ) as mock_submit,
        mock.patch(
            "cstar.orchestration.launch.local.warn_of_clobbered_output"
        ) as mock_warn,
    ):
        task = await LocalLauncher.launch(live_step, [], run_uuid="")

    mock_submit.assert_awaited_once()
    assert mock_submit.await_args is not None
    submitted_step = mock_submit.await_args.args[0]
    assert submitted_step.workflow_overrides.get(KEY_CLOBBER, False) is True
    mock_warn.assert_called_once_with(submitted_step, fake_new_handle, "kill 999")
    assert task.handle is fake_new_handle


@pytest.mark.usefixtures("read_yaml_intercept")
async def test_locallauncher_launch_failed_prior_with_resume_no_clobber(
    wp_templates_dir: Path,
    mock_run_id: str,
) -> None:
    """Verify a failed prior handle for a step marked for resume is resubmitted
    without clobber, and the rendered command includes `--resume`.
    """
    wp_path = wp_templates_dir / "single_step.yaml"
    workplan = deserialize(wp_path, Workplan)
    live_step = LiveStep.from_step(
        workplan.steps[0],
        update={"workflow_overrides": {KEY_RESUME: True}},
    )

    prior_handle = LocalHandle(
        pid="12345",
        name=live_step.name,
        run_id=mock_run_id,
        start_at=datetime.datetime.now(tz=datetime.UTC),
        status=Status.Failed,
    )
    await StateRepository().put_sentinel(prior_handle)

    fake_process = mock.Mock(pid=999999)
    with mock.patch.object(subprocess, "Popen", return_value=fake_process):
        task = await LocalLauncher.launch(live_step, [], run_uuid="")

    submitted_step = task.step
    assert submitted_step.workflow_overrides.get(KEY_CLOBBER, False) is False
    assert ARG_RESUME in submitted_step.script_path.read_text()


@pytest.mark.parametrize("pre_run", [True, False])
@pytest.mark.usefixtures("read_yaml_intercept")
async def test_locallauncher_submit_records_pre_run_on_handle(
    wp_templates_dir: Path,
    mock_run_id: str,
    pre_run: bool,
) -> None:
    """Verify the submitted handle records whether the step ran in pre-run mode,
    and that the flag survives a round-trip through the sentinel file.
    """
    wp_path = wp_templates_dir / "single_step.yaml"
    workplan = deserialize(wp_path, Workplan)
    live_step = LiveStep.from_step(
        workplan.steps[0],
        update={"workflow_overrides": {KEY_PRE_RUN: True} if pre_run else {}},
    )

    fake_process = mock.Mock(pid=777777)
    with mock.patch.object(subprocess, "Popen", return_value=fake_process):
        handle = await LocalLauncher._submit(live_step, [])

    assert handle.pre_run is pre_run
    assert handle.launcher_name == LocalLauncher.name
    assert handle.step_dir == live_step.working_dir.as_posix()
    assert (ARG_PRE_RUN in live_step.script_path.read_text()) is pre_run

    await StateRepository().put_sentinel(handle)
    reloaded = await StateRepository().get_sentinel(live_step.name, LocalHandle)
    assert reloaded is not None
    assert reloaded.pre_run is pre_run
    assert reloaded.launcher_name == LocalLauncher.name
    assert reloaded.step_dir == handle.step_dir


@pytest.mark.usefixtures("read_yaml_intercept")
async def test_locallauncher_submit_records_when_the_process_was_started(
    wp_templates_dir: Path,
    mock_run_id: str,
) -> None:
    """Verify the submission is the wall-clock time the launcher started the
    process, not its creation time (up to a second early on Linux), which
    `start_at` keeps; and that it survives the sentinel as a time, whatever form
    `start_at` takes later.
    """
    live_step = LiveStep.from_step(
        deserialize(wp_templates_dir / "single_step.yaml", Workplan).steps[0]
    )
    created = 1_800_000_000.5
    expected = datetime.datetime(2027, 1, 15, 8, 0, 0, 750000, tzinfo=datetime.UTC)

    with (
        mock.patch.object(subprocess, "Popen", return_value=mock.Mock(pid=777777)),
        mock.patch(
            "cstar.orchestration.launch.local.PsProcess",
            return_value=mock.Mock(create_time=mock.Mock(return_value=created)),
        ),
        mock.patch("cstar.orchestration.launch.local.utc_now", return_value=expected),
    ):
        handle = await LocalLauncher._submit(live_step, [])

    assert handle.submitted_at == expected
    assert handle.start_ts == created  # turns `start_at` into a float, not the stamp
    assert handle.submitted_at == expected

    await StateRepository().put_sentinel(handle)
    reloaded = await StateRepository().get_sentinel(live_step.name, LocalHandle)
    assert reloaded is not None
    assert reloaded.submitted_at == expected


@pytest.mark.usefixtures("read_yaml_intercept")
async def test_locallauncher_submit_falls_back_to_now_for_an_unknown_process(
    wp_templates_dir: Path,
    mock_run_id: str,
) -> None:
    """Verify a process that exits before its creation time is read is submitted
    at the moment it was started.
    """
    live_step = LiveStep.from_step(
        deserialize(wp_templates_dir / "single_step.yaml", Workplan).steps[0]
    )

    before = datetime.datetime.now(tz=datetime.UTC)
    with (
        mock.patch.object(subprocess, "Popen", return_value=mock.Mock(pid=777777)),
        mock.patch(
            "cstar.orchestration.launch.local.PsProcess",
            side_effect=NoSuchProcess(777777),
        ),
    ):
        handle = await LocalLauncher._submit(live_step, [])
    after = datetime.datetime.now(tz=datetime.UTC)

    assert handle.submitted_at is not None
    assert before <= handle.submitted_at <= after


@pytest.mark.parametrize(
    "recorded",
    [datetime.datetime(2026, 10, 15, 12, 0, 3, 123456, tzinfo=datetime.UTC), None],
    ids=["recorded", "sentinel-before-submission-times"],
)
@pytest.mark.usefixtures("read_yaml_intercept")
async def test_locallauncher_launch_adopts_the_submission_of_a_prior_handle(
    wp_templates_dir: Path,
    mock_run_id: str,
    recorded: datetime.datetime | None,
) -> None:
    """Verify an adopted handle keeps the submission time it was persisted with,
    or none: the launcher stamps nothing when it submits nothing.
    """
    live_step = LiveStep.from_step(
        deserialize(wp_templates_dir / "single_step.yaml", Workplan).steps[0]
    )
    await StateRepository().put_sentinel(
        LocalHandle(
            pid="12345",
            name=live_step.name,
            run_id=mock_run_id,
            launcher_name=LocalLauncher.name,
            start_at=datetime.datetime.now(tz=datetime.UTC),
            status=Status.Done,
            submitted_at=recorded,
        )
    )

    with mock.patch.object(LocalLauncher, "_submit", mock.AsyncMock()) as mock_submit:
        task = await LocalLauncher.launch(live_step, [], run_uuid="")

    mock_submit.assert_not_awaited()
    assert task.handle.pid == "12345"
    assert task.handle.submitted_at == recorded


@pytest.mark.usefixtures("read_yaml_intercept")
async def test_locallauncher_launch_attaches_to_done_pre_run(
    wp_templates_dir: Path,
    mock_run_id: str,
) -> None:
    """Verify a completed pre-run prior handle leads a real (non pre-run) launch
    to resubmit the step for resume, without clobber, so it attaches to the
    prepared working directory.
    """
    wp_path = wp_templates_dir / "single_step.yaml"
    workplan = deserialize(wp_path, Workplan)
    live_step = LiveStep.from_step(workplan.steps[0])

    prior_handle = LocalHandle(
        pid="12345",
        name=live_step.name,
        run_id=mock_run_id,
        start_at=datetime.datetime.now(tz=datetime.UTC),
        status=Status.Done,
        pre_run=True,
    )
    await StateRepository().put_sentinel(prior_handle)

    fake_process = mock.Mock(pid=999999)
    with mock.patch.object(subprocess, "Popen", return_value=fake_process):
        task = await LocalLauncher.launch(live_step, [], run_uuid="")

    assert task.handle.pid != prior_handle.pid
    assert task.handle.pre_run is False
    assert task.step.workflow_overrides.get(KEY_CLOBBER, False) is False
    script = task.step.script_path.read_text()
    assert ARG_RESUME in script
    assert ARG_PRE_RUN not in script


@pytest.mark.usefixtures("read_yaml_intercept")
async def test_locallauncher_submit_rotates_prior_log(
    wp_templates_dir: Path,
    mock_run_id: str,
) -> None:
    """Verify a prior log is rotated to `.1` and the fresh log's first line
    mentions it, when a step is (re)submitted.
    """
    wp_path = wp_templates_dir / "single_step.yaml"
    workplan = deserialize(wp_path, Workplan)
    live_step = LiveStep.from_step(workplan.steps[0])

    live_step.fsm.prepare()
    live_step.log_path.write_text("prior attempt output\n")

    fake_process = mock.Mock(pid=888888)
    with mock.patch.object(subprocess, "Popen", return_value=fake_process):
        await LocalLauncher._submit(live_step, [])

    rotated = live_step.log_path.with_name(f"{live_step.log_path.name}.1")
    assert rotated.exists()
    assert rotated.read_text() == "prior attempt output\n"

    new_content = live_step.log_path.read_text()
    assert rotated.name in new_content.splitlines()[0]


@pytest.mark.parametrize(
    ("persisted", "alive", "expected"),
    [
        pytest.param(Status.Running, True, "RUNNING", id="process_alive"),
        pytest.param(Status.Running, False, "FAILED", id="process_gone"),
        pytest.param(Status.Submitted, True, "PENDING", id="queued_process_alive"),
        pytest.param(Status.Submitted, False, "FAILED", id="queued_process_gone"),
    ],
)
async def test_status_expired_nonterminal_handle_checks_process_liveness(
    mock_run_id: str, persisted: Status, alive: bool, expected: str
) -> None:
    """A deserialized handle whose sentinel was never finalized is RUNNING only
    while its OS process is alive, or PENDING if it was persisted as submitted
    (its proxy has not yet recorded that it is running); a dead process is
    reported as FAILED so the step is re-run instead of adopted forever.
    """
    handle = LocalHandle(
        pid="12345",
        name="step",
        run_id=mock_run_id,
        start_at=datetime.datetime.now(tz=datetime.UTC),
        status=persisted,
    )

    with mock.patch.object(LocalLauncher, "_is_alive", return_value=alive):
        assert await LocalLauncher._status(handle) == expected


_STARTED = datetime.datetime(2026, 10, 27, 12, tzinfo=datetime.UTC)
"""When the handle of the sentinel re-read tests started."""


@pytest.mark.parametrize(
    ("on_disk", "expected"),
    [
        pytest.param({"status": Status.Done}, "COMPLETED", id="done"),
        pytest.param({"status": Status.Failed}, "FAILED", id="failed"),
        pytest.param({"status": Status.Cancelled}, "CANCELLED", id="cancelled"),
        pytest.param({"status": Status.Running}, "FAILED", id="not_terminal"),
        pytest.param(
            {"pid": "54321", "status": Status.Done}, "FAILED", id="another_process"
        ),
        pytest.param(
            {
                "start_at": _STARTED + datetime.timedelta(seconds=5),
                "status": Status.Done,
            },
            "FAILED",
            id="recycled_pid",
        ),
        pytest.param(None, "FAILED", id="missing"),
        pytest.param("status: [unclosed", "FAILED", id="corrupt_yaml"),
        pytest.param("just text", "FAILED", id="not_a_handle"),
    ],
)
async def test_status_expired_handle_rereads_sentinel_of_gone_process(
    mock_run_id: str, on_disk: dict[str, t.Any] | str | None, expected: str
) -> None:
    """A status read that loaded a handle while the step ran can find the process
    gone after the proxy recorded its final status (it writes before it exits):
    the sentinel on disk decides, so the stale status is not persisted over it.
    A missing or unreadable sentinel, a non-terminal status or one written for
    another process (another pid, or the same pid started later) leaves the step
    failed.
    """
    handle = LocalHandle(
        pid="12345",
        name="step",
        run_id=mock_run_id,
        start_at=_STARTED,
        status=Status.Running,
    )
    match on_disk:
        case dict():
            await StateRepository().put_sentinel(handle.model_copy(update=on_disk))
        case str():
            path = StateRepository.sentinel_path(handle)
            path.parent.mkdir(parents=True, exist_ok=True)
            path.write_text(on_disk)

    with mock.patch.object(LocalLauncher, "_is_alive", return_value=False):
        assert await LocalLauncher._status(handle) == expected


async def test_status_expired_handle_reads_sentinel_of_its_own_run(
    mock_run_id: str,
) -> None:
    """The sentinel is looked up under the handle's run-id, not the ambient one."""
    handle = LocalHandle(
        pid="12345",
        name="step",
        run_id=f"{mock_run_id}-other",
        start_at=datetime.datetime.now(tz=datetime.UTC),
        status=Status.Running,
    )
    path = StateRepository.sentinel_path(handle, run_id=handle.run_id)
    path.parent.mkdir(parents=True, exist_ok=True)
    path.write_text(model_to_yaml(handle.model_copy(update={"status": Status.Done})))

    with mock.patch.object(LocalLauncher, "_is_alive", return_value=False):
        assert await LocalLauncher._status(handle) == "COMPLETED"


async def test_update_status_adopts_status_finalized_after_the_handle_was_read(
    mock_run_id: str,
) -> None:
    """Verify a handle read as running is reported changed, and ends up Done,
    when the proxy finished and exited before the status was queried.
    """
    handle = LocalHandle(
        pid="12345",
        name="step",
        run_id=mock_run_id,
        start_at=datetime.datetime.now(tz=datetime.UTC),
        status=Status.Running,
    )
    await StateRepository().put_sentinel(
        handle.model_copy(update={"status": Status.Done})
    )

    with mock.patch.object(LocalLauncher, "_is_alive", return_value=False):
        changed, updated = await LocalLauncher.update_status(handle)

    assert changed
    assert updated.status == Status.Done


@pytest.mark.parametrize(
    ("persisted", "expected"),
    [
        pytest.param(Status.Submitted, Status.Submitted, id="queued"),
        pytest.param(Status.Running, Status.Running, id="running"),
    ],
)
async def test_query_status_of_a_deserialized_handle_with_a_live_process(
    mock_run_id: str, persisted: Status, expected: Status
) -> None:
    """Verify a step whose proxy is alive but still waiting on its dependencies
    reads as Submitted, so a launcher can tell it from one that is running.
    """
    handle = LocalHandle(
        pid="12345",
        name="step",
        run_id=mock_run_id,
        launcher_name=LocalLauncher.name,
        start_at=datetime.datetime.now(tz=datetime.UTC),
        status=persisted,
    )

    with mock.patch.object(LocalLauncher, "_is_alive", return_value=True):
        assert await LocalLauncher.query_status(handle) is expected


def test_is_alive_matches_pid_and_start_time(mock_run_id: str) -> None:
    """`_is_alive` requires a live, non-zombie process whose creation time
    matches the handle, so a recycled PID is not mistaken for the step.
    """
    start = datetime.datetime.now(tz=datetime.UTC)
    handle = LocalHandle(
        pid="12345",
        name="step",
        run_id=mock_run_id,
        start_at=start,
        status=Status.Running,
    )

    ps_process = mock.Mock()
    ps_process.status.return_value = "running"
    ps_process.create_time.return_value = start.timestamp()
    with mock.patch(
        "cstar.orchestration.launch.local.PsProcess", return_value=ps_process
    ):
        assert LocalLauncher._is_alive(handle) is True

    ps_process.create_time.return_value = start.timestamp() + 3600
    with mock.patch(
        "cstar.orchestration.launch.local.PsProcess", return_value=ps_process
    ):
        assert LocalLauncher._is_alive(handle) is False

    with mock.patch(
        "cstar.orchestration.launch.local.PsProcess", side_effect=NoSuchProcess(12345)
    ):
        assert LocalLauncher._is_alive(handle) is False


@pytest.mark.parametrize(
    ("recorded", "current", "live", "expected"),
    [
        pytest.param("login01", "login01", False, True, id="same"),
        pytest.param("", "login03", False, True, id="not_recorded"),
        pytest.param("login01", "login03", False, False, id="another"),
        pytest.param("Mac.local", "mac.lan", False, True, id="domain_changed"),
        pytest.param("login01.a.edu", "login03.a.edu", False, False, id="another_fqdn"),
        pytest.param("Mac.local", "other-name", True, True, id="started_here"),
    ],
)
def test_localhandle_on_this_host(
    mock_run_id: str, recorded: str, current: str, live: bool, expected: bool
) -> None:
    """A handle is on this host when its short host name matches, has none
    recorded, or holds the process this one started, whatever the host is
    called now.
    """
    handle = _expired_handle(mock_run_id)
    handle.host = recorded
    if live:
        handle.process = mock.Mock()

    with mock.patch(HOSTNAME, return_value=current):
        assert handle.on_this_host is expected


@pytest.mark.parametrize(
    "recorded_host",
    [
        pytest.param("login01", id="same_host"),
        pytest.param("", id="host_not_recorded"),
    ],
)
@pytest.mark.parametrize(
    ("persisted", "alive", "expected"),
    [
        pytest.param(Status.Running, True, "RUNNING", id="alive"),
        pytest.param(Status.Submitted, True, "PENDING", id="queued"),
        pytest.param(Status.Running, False, "FAILED", id="gone"),
    ],
)
async def test_status_of_a_step_on_this_host_checks_its_process(
    mock_run_id: str,
    recorded_host: str,
    persisted: Status,
    alive: bool,
    expected: str,
) -> None:
    """A step recorded on this host, or with no host (a sentinel written before
    hosts were recorded), is looked up, and fails once its process is gone.
    """
    handle = _expired_handle(mock_run_id, status=persisted)
    handle.host = recorded_host

    with (
        mock.patch(HOSTNAME, return_value="login01"),
        mock.patch.object(LocalLauncher, "_is_alive", return_value=alive) as is_alive,
    ):
        assert await LocalLauncher._status(handle) == expected

    is_alive.assert_called_once()


@pytest.mark.parametrize(
    ("persisted", "expected"),
    [
        pytest.param(Status.Submitted, "PENDING", id="queued"),
        pytest.param(Status.Running, "RUNNING", id="running"),
        pytest.param(Status.Done, "COMPLETED", id="done"),
        pytest.param(Status.Failed, "FAILED", id="failed"),
    ],
)
async def test_status_of_a_step_on_another_host_is_its_recorded_one(
    mock_run_id: str,
    persisted: Status,
    expected: str,
    caplog: pytest.LogCaptureFixture,
) -> None:
    """A step on another host cannot be looked up here, and a process here with
    its pid is not the step's: its recorded status is reported, never a failure
    made up from a process this host cannot see, and one still in progress is
    named in a warning.
    """
    handle = _expired_handle(mock_run_id, status=persisted)
    handle.host = "login01"

    with (
        mock.patch(HOSTNAME, return_value="login03"),
        mock.patch("cstar.orchestration.launch.local.PsProcess") as ps_process,
    ):
        assert await LocalLauncher._status(handle) == expected

    ps_process.assert_not_called()
    warnings = [r.getMessage() for r in caplog.records if r.levelname == "WARNING"]
    if Status.is_terminal(persisted):
        assert warnings == []
    else:
        assert len(warnings) == 1
        assert "login01" in warnings[0]
        assert "login03" in warnings[0]


async def test_update_status_of_a_step_on_another_host_changes_nothing(
    mock_run_id: str,
) -> None:
    """Verify a status read on another host than the step's reports no change,
    so nothing is written over the step's sentinel.
    """
    handle = _expired_handle(mock_run_id, status=Status.Running)
    handle.host = "login01"

    with mock.patch(HOSTNAME, return_value="login03"):
        changed, updated = await LocalLauncher.update_status(handle)

    assert not changed
    assert updated.status == Status.Running


@pytest.mark.usefixtures("read_yaml_intercept")
async def test_locallauncher_launch_clobbers_failed_slurm_sentinel_for_pre_run(
    wp_templates_dir: Path,
    mock_run_id: str,
) -> None:
    """Verify a pre-run reads a failed SLURM attempt's sentinel using its
    persisted status (a SLURM job id is no local pid) and relaunches the step
    clobbered.
    """
    wp_path = wp_templates_dir / "single_step.yaml"
    workplan = deserialize(wp_path, Workplan)
    live_step = LiveStep.from_step(
        workplan.steps[0],
        update={"workflow_overrides": {KEY_PRE_RUN: True}},
    )

    prior_handle = SlurmHandle(
        pid="12345",
        name=live_step.name,
        run_id=mock_run_id,
        launcher_name=SlurmLauncher.name,
        status=Status.Failed,
    )
    await StateRepository().put_sentinel(prior_handle)

    fake_process = mock.Mock(pid=999999)
    with (
        mock.patch.object(subprocess, "Popen", return_value=fake_process),
        mock.patch.object(LocalLauncher, "_status", mock.AsyncMock()) as mock_status,
    ):
        task = await LocalLauncher.launch(live_step, [], run_uuid="")

    mock_status.assert_not_awaited()
    assert task.handle.pid != prior_handle.pid
    assert task.handle.launcher_name == LocalLauncher.name
    script = task.step.script_path.read_text()
    assert ARG_CLOBBER in script
    assert ARG_PRE_RUN in script


@pytest.mark.usefixtures("read_yaml_intercept")
async def test_locallauncher_launch_refuses_running_slurm_sentinel(
    wp_templates_dir: Path,
    mock_run_id: str,
) -> None:
    """Verify a pre-run neither adopts nor duplicates a SLURM attempt that is
    still in progress.
    """
    wp_path = wp_templates_dir / "single_step.yaml"
    workplan = deserialize(wp_path, Workplan)
    live_step = LiveStep.from_step(
        workplan.steps[0],
        update={"workflow_overrides": {KEY_PRE_RUN: True}},
    )

    prior_handle = SlurmHandle(
        pid="12345",
        name=live_step.name,
        run_id=mock_run_id,
        launcher_name=SlurmLauncher.name,
        status=Status.Running,
    )
    await StateRepository().put_sentinel(prior_handle)

    with (
        mock.patch.object(LocalLauncher, "_submit", mock.AsyncMock()) as mock_submit,
        pytest.raises(CstarExpectationFailed, match="under the slurm launcher"),
    ):
        await LocalLauncher.launch(live_step, [], run_uuid="")

    mock_submit.assert_not_awaited()


@pytest.mark.parametrize(
    ("launcher_name", "run_id", "same_run"),
    [
        pytest.param("local", "spinup", False, id="local step of another run"),
        pytest.param("slurm", "", True, id="slurm job of this run"),
    ],
)
@pytest.mark.usefixtures("read_yaml_intercept")
async def test_locallauncher_launch_refuses_dependency_it_cannot_wait_on(
    wp_templates_dir: Path,
    mock_run_id: str,
    launcher_name: str,
    run_id: str,
    same_run: bool,
) -> None:
    """Verify the local launcher refuses to wait on a handle created by another
    run or by another launcher, rather than waiting on an unrelated pid.
    """
    workplan = deserialize(wp_templates_dir / "single_step.yaml", Workplan)
    live_step = LiveStep.from_step(workplan.steps[0])
    foreign = LocalHandle(
        pid="12345",
        name="outer",
        run_id=mock_run_id if same_run else run_id,
        launcher_name=launcher_name,
        start_at=datetime.datetime.now(tz=datetime.UTC),
        status=Status.Running,
    )

    with (
        mock.patch.object(LocalLauncher, "_submit", mock.AsyncMock()) as mock_submit,
        pytest.raises(CstarError, match="another run"),
    ):
        await LocalLauncher.launch(live_step, [foreign], run_uuid="")

    mock_submit.assert_not_awaited()


@pytest.mark.usefixtures("read_yaml_intercept")
async def test_locallauncher_launch_waits_on_dependency_of_this_run(
    wp_templates_dir: Path,
    mock_run_id: str,
) -> None:
    """Verify a dependency created by this run's local launcher is still accepted."""
    workplan = deserialize(wp_templates_dir / "single_step.yaml", Workplan)
    live_step = LiveStep.from_step(workplan.steps[0])
    dependency = LocalHandle(
        pid="12345",
        name="outer",
        run_id=mock_run_id,
        launcher_name=LocalLauncher.name,
        start_at=datetime.datetime.now(tz=datetime.UTC),
        status=Status.Running,
    )
    submitted = LocalHandle(pid="777", name=live_step.name, run_id=mock_run_id)

    with (
        mock.patch.object(
            LocalLauncher, "query_status", mock.AsyncMock(return_value=Status.Running)
        ),
        mock.patch.object(
            LocalLauncher, "_submit", mock.AsyncMock(return_value=submitted)
        ) as mock_submit,
    ):
        task = await LocalLauncher.launch(live_step, [dependency], run_uuid="")

    assert task.handle.pid == "777"
    assert mock_submit.await_args is not None
    assert mock_submit.await_args.args[1] == [dependency]


def test_localhandle_start_ts_requires_start_time(mock_run_id: str) -> None:
    """A handle deserialized from another launcher's sentinel has no start
    time, and must not report a made-up one.
    """
    handle = LocalHandle(pid="12345", name="step", run_id=mock_run_id)

    assert handle.start_at is None
    with pytest.raises(CstarExpectationFailed, match="no start time"):
        _ = handle.start_ts


@pytest.fixture
def quick_cancel(instant_cancel: None, monkeypatch: pytest.MonkeyPatch) -> None:
    """Shorten the grace a cancelled step's processes get, besides `instant_cancel`."""
    monkeypatch.setattr("cstar.orchestration.launch.local.CANCEL_GRACE", 2)


@pytest.fixture
def process_tree() -> Iterator[tuple[subprocess.Popen[bytes], int]]:
    """A shell and the `sleep` it started, both running until the test ends."""
    shell = subprocess.Popen(["sh", "-c", "sleep 60 & wait"])
    sleeper = 0
    try:
        for _ in range(100):
            if children := psutil.Process(shell.pid).children():
                sleeper = children[0].pid
                break
            time.sleep(0.05)
        assert sleeper, "the shell did not start its child"
        yield shell, sleeper
    finally:
        with contextlib.suppress(NoSuchProcess):
            psutil.Process(sleeper).kill()
        shell.kill()
        shell.wait()


def _is_gone(pid: int) -> bool:
    """Report whether a process has exited, though its parent may not have
    collected it yet.
    """
    try:
        return psutil.Process(pid).status() == psutil.STATUS_ZOMBIE
    except NoSuchProcess:
        return True


def _expired_handle(run_id: str, *, status: Status = Status.Running) -> LocalHandle:
    """Build a handle as it is read from a sentinel, of a process no
    one has looked up.
    """
    return LocalHandle(
        pid="12345",
        name="step",
        run_id=run_id,
        launcher_name=LocalLauncher.name,
        start_at=datetime.datetime.now(tz=datetime.UTC),
        status=status,
        submitted_at=T0,
    )


def _handle_of(
    shell: subprocess.Popen[bytes],
    run_id: str,
    *,
    status: Status = Status.Running,
    live: bool = False,
) -> LocalHandle:
    """Build the handle of a shell, as the launcher would have: with its
    creation time, and the `Popen` only when `live`; one read from a sentinel
    has none.
    """
    created = psutil.Process(shell.pid).create_time()
    handle = LocalHandle(
        pid=str(shell.pid),
        name="step",
        run_id=run_id,
        launcher_name=LocalLauncher.name,
        start_at=datetime.datetime.fromtimestamp(created, tz=datetime.UTC),
        status=status,
    )
    if live:
        handle.process = shell
        handle.status = status
    return handle


@pytest.mark.parametrize("live", [False, True], ids=["from-sentinel", "live-popen"])
async def test_locallauncher_cancel_stops_the_proxy_and_what_it_started(
    single_step: LiveStep,
    mock_run_id: str,
    process_tree: tuple[subprocess.Popen[bytes], int],
    quick_cancel: None,
    live: bool,
) -> None:
    """Verify cancelling a step ends its proxy and every process the proxy
    started, whether the handle was created by this process or deserialized
    from a sentinel, and marks the task cancelled.
    """
    shell, sleeper = process_tree
    handle = _handle_of(shell, mock_run_id, live=live)
    assert handle.is_expired is not live

    task = await LocalLauncher.cancel(Task(step=single_step, handle=handle))

    assert task.status is Status.Cancelled
    assert _is_gone(shell.pid)
    assert _is_gone(sleeper)
    if live:
        assert shell.returncode is not None  # reaped through the Popen


@pytest.mark.usefixtures("quick_cancel")
async def test_locallauncher_cancel_leaves_a_finished_live_process_alone(
    single_step: LiveStep, mock_run_id: str
) -> None:
    """Verify nothing is terminated, and the status stays, for a task whose
    process this launcher started and has since exited.
    """
    shell = subprocess.Popen(["sh", "-c", "exit 0"])
    shell.wait()
    handle = _expired_handle(mock_run_id)
    handle.pid = str(shell.pid)
    handle.process = shell
    assert not handle.is_expired

    with mock.patch.object(LocalLauncher, "_terminate") as terminate:
        task = await LocalLauncher.cancel(Task(step=single_step, handle=handle))

    terminate.assert_not_called()
    assert task.status is Status.Submitted


async def test_locallauncher_cancel_of_a_process_that_is_gone(
    single_step: LiveStep, mock_run_id: str
) -> None:
    """Verify a process that is no longer running cannot be stopped, so the
    task is not marked cancelled.
    """
    handle = LocalHandle(
        pid="12345",
        name="step",
        run_id=mock_run_id,
        launcher_name=LocalLauncher.name,
        start_at=datetime.datetime.now(tz=datetime.UTC),
        status=Status.Running,
    )

    with mock.patch.object(LocalLauncher, "_process_of", return_value=None):
        assert LocalLauncher._terminate(handle) is False
        task = await LocalLauncher.cancel(Task(step=single_step, handle=handle))

    assert task.status is Status.Running


def test_locallauncher_terminate_stops_the_proxy_before_its_children(
    mock_run_id: str,
) -> None:
    """Verify the proxy is suspended and its descendants listed before any of
    them is signalled, and killed only once they have exited: running, it would
    record the step failed in the sentinel when they exit.
    """
    manager = mock.Mock()
    proxy, first, second = manager.proxy, manager.first, manager.second
    proxy.children.return_value = [first, second]
    manager.still_running.return_value = []

    with (
        mock.patch.object(LocalLauncher, "_process_of", return_value=proxy),
        mock.patch(
            "cstar.orchestration.launch.local._still_running", manager.still_running
        ),
    ):
        stopped = LocalLauncher._terminate(_expired_handle(mock_run_id))

    assert stopped is True
    proxy.children.assert_called_once_with(recursive=True)
    assert [c[0] for c in manager.mock_calls] == [
        "proxy.suspend",
        "proxy.children",
        "first.terminate",
        "second.terminate",
        "still_running",
        "proxy.kill",
        "still_running",
    ]


@pytest.mark.parametrize("survives_kill", [False, True])
def test_locallauncher_terminate_kills_a_child_that_ignores_terminate(
    mock_run_id: str, survives_kill: bool
) -> None:
    """Verify a descendant still running after the grace period is killed, and
    the step is reported stopped only once it has exited; while it runs on, the
    proxy is left stopped, so the step still reads as in progress.
    """
    manager = mock.Mock()
    proxy, stubborn = manager.proxy, manager.stubborn
    proxy.children.return_value = [stubborn]
    manager.still_running.side_effect = [
        [stubborn],
        [stubborn] if survives_kill else [],
        [],
    ]

    with (
        mock.patch.object(LocalLauncher, "_process_of", return_value=proxy),
        mock.patch(
            "cstar.orchestration.launch.local._still_running", manager.still_running
        ),
    ):
        stopped = LocalLauncher._terminate(_expired_handle(mock_run_id))

    stubborn.kill.assert_called_once_with()
    assert stopped is not survives_kill
    assert proxy.kill.called is not survives_kill


def test_still_running_counts_a_zombie_as_exited() -> None:
    """Verify a child that exited under a stopped parent, which cannot reap it,
    does not count as running, and a running one does until the time is up.
    """
    shell = subprocess.Popen(["sh", "-c", "sleep 60 & wait"])
    try:
        proxy = psutil.Process(shell.pid)
        for _ in range(100):
            if children := proxy.children():
                break
            time.sleep(0.05)
        proxy.suspend()
        assert _still_running(children, 0.2) == children

        children[0].terminate()

        assert _still_running(children, 5) == []
    finally:
        with contextlib.suppress(NoSuchProcess):
            for child in proxy.children():
                child.kill()
        shell.kill()
        shell.wait()


@pytest.mark.usefixtures("quick_cancel")
async def test_locallauncher_launch_cancels_the_prior_process_of_a_clobbered_step(
    single_step: LiveStep, mock_run_id: str
) -> None:
    """Verify a clobbered step whose prior process is still running has it
    stopped first, then is submitted as a new process.
    """
    single_step.workflow_overrides[KEY_CLOBBER] = True
    prior = _expired_handle(mock_run_id)
    prior.name = single_step.name
    await StateRepository().put_sentinel(prior)
    events: list[str] = []

    def terminate(handle: LocalHandle) -> bool:
        events.append("terminate")
        return True

    def popen(*args: t.Any, **kwargs: t.Any) -> t.Any:
        events.append("submit")
        return mock.Mock(pid=999999)

    with (
        mock.patch.object(LocalLauncher, "_is_alive", return_value=True),
        mock.patch.object(
            LocalLauncher, "_terminate", mock.Mock(side_effect=terminate)
        ) as mock_terminate,
        mock.patch.object(subprocess, "Popen", side_effect=popen),
    ):
        task = await LocalLauncher.launch(single_step, [], run_uuid="")

    mock_terminate.assert_called_once()
    assert mock_terminate.call_args.args[0].pid == prior.pid
    assert events == ["terminate", "submit"]
    assert task.handle.pid == "999999"


async def test_locallauncher_launch_pre_run_adopts_a_pre_run_in_progress_here(
    single_step: LiveStep, mock_run_id: str
) -> None:
    """Verify a pre-run launch on the host that started a pre-run still in
    progress follows it instead of starting another: the way out of a SLURM
    launch refused while that pre-run runs.
    """
    single_step.workflow_overrides[KEY_PRE_RUN] = True
    prior = _expired_handle(mock_run_id)
    prior.name = single_step.name
    prior.pre_run = True
    prior.host = "login01"
    await StateRepository().put_sentinel(prior)

    with (
        mock.patch(HOSTNAME, return_value="login01"),
        mock.patch.object(LocalLauncher, "_is_alive", return_value=True),
        mock.patch.object(LocalLauncher, "_terminate") as terminate,
        mock.patch.object(subprocess, "Popen") as popen,
    ):
        task = await LocalLauncher.launch(single_step, [], run_uuid="")

    terminate.assert_not_called()
    popen.assert_not_called()
    assert task.handle.pid == prior.pid
    assert task.handle.pre_run is True


async def test_locallauncher_launch_pre_run_prepares_again_after_a_dead_pre_run(
    single_step: LiveStep, mock_run_id: str
) -> None:
    """Verify a pre-run whose process is gone without a final status reads as
    failed on its host, so a pre-run launch there prepares the step again.
    """
    single_step.workflow_overrides[KEY_PRE_RUN] = True
    prior = _expired_handle(mock_run_id)
    prior.name = single_step.name
    prior.pre_run = True
    prior.host = "login01"
    await StateRepository().put_sentinel(prior)

    with (
        mock.patch(HOSTNAME, return_value="login01"),
        mock.patch.object(LocalLauncher, "_is_alive", return_value=False),
        mock.patch.object(subprocess, "Popen", return_value=mock.Mock(pid=999999)),
    ):
        task = await LocalLauncher.launch(single_step, [], run_uuid="")

    assert task.handle.pid == "999999"
    assert task.handle.pre_run is True


@pytest.mark.usefixtures("quick_cancel")
async def test_locallauncher_launch_pre_run_clobber_stops_a_pre_run_in_progress_here(
    single_step: LiveStep, mock_run_id: str
) -> None:
    """Verify `--pre-run --clobber` on the host that started a pre-run still in
    progress stops it, then prepares the step again.
    """
    single_step.workflow_overrides[KEY_PRE_RUN] = True
    single_step.workflow_overrides[KEY_CLOBBER] = True
    prior = _expired_handle(mock_run_id)
    prior.name = single_step.name
    prior.pre_run = True
    prior.host = "login01"
    await StateRepository().put_sentinel(prior)
    events: list[str] = []

    def terminate(handle: LocalHandle) -> bool:
        events.append("terminate")
        return True

    def popen(*args: t.Any, **kwargs: t.Any) -> t.Any:
        events.append("submit")
        return mock.Mock(pid=999999)

    with (
        mock.patch(HOSTNAME, return_value="login01"),
        mock.patch.object(LocalLauncher, "_is_alive", return_value=True),
        mock.patch.object(
            LocalLauncher, "_terminate", mock.Mock(side_effect=terminate)
        ) as mock_terminate,
        mock.patch.object(subprocess, "Popen", side_effect=popen),
    ):
        task = await LocalLauncher.launch(single_step, [], run_uuid="")

    mock_terminate.assert_called_once()
    assert mock_terminate.call_args.args[0].pid == prior.pid
    assert events == ["terminate", "submit"]
    assert task.handle.pid == "999999"


@pytest.mark.usefixtures("quick_cancel")
async def test_locallauncher_launch_refuses_when_the_prior_process_survives(
    single_step: LiveStep, mock_run_id: str
) -> None:
    """Verify a clobbered step is not submitted while its prior process cannot
    be stopped, and the process is named.
    """
    single_step.workflow_overrides[KEY_CLOBBER] = True
    prior = _expired_handle(mock_run_id)
    prior.name = single_step.name
    await StateRepository().put_sentinel(prior)

    with (
        mock.patch.object(LocalLauncher, "_is_alive", return_value=True),
        mock.patch.object(LocalLauncher, "_terminate", return_value=False),
        mock.patch.object(subprocess, "Popen") as popen,
        pytest.raises(CstarExpectationFailed, match="12345"),
    ):
        await LocalLauncher.launch(single_step, [], run_uuid="")

    popen.assert_not_called()


@pytest.mark.parametrize(
    ("dependency_at", "requeued"),
    [
        pytest.param(T0 + datetime.timedelta(hours=1), True, id="newer-dependency"),
        pytest.param(T0 - datetime.timedelta(hours=1), False, id="older-dependency"),
    ],
)
@pytest.mark.usefixtures("quick_cancel")
async def test_locallauncher_launch_requeues_a_process_behind_a_replaced_dependency(
    single_step: LiveStep,
    mock_run_id: str,
    dependency_at: datetime.datetime,
    requeued: bool,
) -> None:
    """Verify a prior process still waiting on its dependencies is stopped and
    submitted again, though the step is not clobbered, when a dependency was
    submitted after it, and is adopted when none was.
    """
    prior = _expired_handle(mock_run_id, status=Status.Submitted)
    prior.name = single_step.name
    await StateRepository().put_sentinel(prior)
    dependency = _expired_handle(mock_run_id, status=Status.Submitted)
    dependency.pid = "555"
    dependency.name = "upstream"
    dependency.submitted_at = dependency_at

    with (
        mock.patch.object(LocalLauncher, "_is_alive", return_value=True),
        mock.patch.object(
            LocalLauncher, "_terminate", return_value=True
        ) as mock_terminate,
        mock.patch.object(
            subprocess, "Popen", return_value=mock.Mock(pid=999999)
        ) as popen,
    ):
        task = await LocalLauncher.launch(single_step, [dependency], run_uuid="")

    assert not single_step.clobber
    if requeued:
        mock_terminate.assert_called_once()
        assert mock_terminate.call_args.args[0].pid == prior.pid
        popen.assert_called_once()
        assert task.handle.pid == "999999"
        assert '"555"' in task.step.script_path.read_text()
    else:
        mock_terminate.assert_not_called()
        popen.assert_not_called()
        assert task.handle.pid == prior.pid


def test_localhandle_start_ts_does_not_change_start_at(mock_run_id: str) -> None:
    """Reading `start_ts` must not turn an ISO `start_at` into a float, which
    would change what is written the next time the sentinel is saved.
    """
    start = datetime.datetime(2026, 10, 15, 12, 0, 3, tzinfo=datetime.UTC)
    handle = LocalHandle(pid="12345", name="step", run_id=mock_run_id, start_at=start)

    assert handle.start_ts == start.timestamp()
    assert handle.start_at == start


@pytest.mark.parametrize(
    ("stored", "expected"),
    [
        pytest.param(Status.Submitted, Status.Submitted, id="submitted stays"),
        pytest.param(Status.Unsubmitted, Status.Submitted, id="unsubmitted waits"),
        pytest.param(Status.Running, Status.Running, id="running stays"),
        pytest.param(Status.Ending, Status.Running, id="ending is running"),
    ],
)
async def test_update_status_of_live_expired_handle_keeps_stored_phase(
    mock_run_id: str, stored: Status, expected: Status
) -> None:
    """A step whose proxy is alive but waiting on dependencies must not be
    rewritten from Submitted to Running by a status read.
    """
    handle = LocalHandle(
        pid="12345",
        name="step",
        run_id=mock_run_id,
        start_at=datetime.datetime.now(tz=datetime.UTC),
        status=stored,
    )

    with mock.patch.object(LocalLauncher, "_is_alive", return_value=True):
        changed, updated = await LocalLauncher.update_status(handle)

    assert updated.status == expected
    assert changed == (stored != expected)


@pytest.mark.usefixtures("read_yaml_intercept")
async def test_locallauncher_submit_starts_a_new_session(
    wp_templates_dir: Path,
    mock_run_id: str,
) -> None:
    """Verify the proxy is detached from the launching terminal's session."""
    live_step = LiveStep.from_step(
        deserialize(wp_templates_dir / "single_step.yaml", Workplan).steps[0]
    )

    with (
        mock.patch.object(
            subprocess, "Popen", return_value=mock.Mock(pid=777777)
        ) as popen,
        mock.patch("cstar.orchestration.launch.local.PsProcess"),
    ):
        await LocalLauncher._submit(live_step, [])

    assert popen.call_args.kwargs["start_new_session"] is True


def test_proxy_script_announces_each_dependency_once(
    tmp_path: Path, wp_templates_dir: Path
) -> None:
    """Verify a dependency still running is announced once, however long the
    proxy polls for it.
    """
    live_step = LiveStep.from_step(
        deserialize(wp_templates_dir / "single_step.yaml", Workplan).steps[0]
    )
    dep_sentinel = StateRepository.sentinel_path("dep")
    dep_sentinel.parent.mkdir(parents=True, exist_ok=True)
    dep_sentinel.write_text(f"name: dep\nstatus: {Status.Done.value}\n")

    dep_process = subprocess.Popen(["sleep", "1.5"])
    # reap the dependency as soon as it exits: a zombie still answers `kill -0`
    reaper = threading.Thread(target=dep_process.wait)
    reaper.start()
    dep_handle = LocalHandle(
        pid=str(dep_process.pid),
        name="dep",
        run_id="fake-run-id",
        start_at=datetime.datetime.now(tz=datetime.UTC),
        status=Status.Running,
    )
    # poll often: a message per poll would repeat several times in 1.5s
    with mock.patch("cstar.orchestration.launch.local.PROXY_POLL_DELAY", 0.2):
        script = ProxiedRunRequestFormatter(live_step, [dep_handle]).format(
            RunRequest(command=["true"])
        )
    script_path = tmp_path / "script.sh"
    script_path.write_text(script)

    proxy = subprocess.Popen(
        ["sh", str(script_path)], stdout=subprocess.PIPE, text=True
    )
    _record_proxy(live_step.name, proxy.pid)
    out, _ = proxy.communicate(timeout=30)
    reaper.join()

    assert proxy.returncode == 0
    assert "sleep 0.2" in script
    assert out.count(f"Awaiting process {dep_process.pid}") == 1


def test_locallauncher_terminate_leaves_a_process_of_another_host_alone(
    process_tree: tuple[subprocess.Popen[bytes], int], mock_run_id: str
) -> None:
    """Verify a handle recorded on another host is neither looked up nor
    stopped, even when a process here has its pid and start time: that process
    is not the step's.
    """
    shell, sleeper = process_tree
    handle = _handle_of(shell, mock_run_id)
    handle.host = "login01"

    with mock.patch(HOSTNAME, return_value="login03"):
        assert LocalLauncher._process_of(handle) is None
        assert LocalLauncher._terminate(handle) is False

    assert shell.poll() is None
    assert not _is_gone(sleeper)


@pytest.mark.usefixtures("read_yaml_intercept")
async def test_locallauncher_submit_records_the_host(
    wp_templates_dir: Path,
    mock_run_id: str,
) -> None:
    """Verify the submitted handle records the host its process runs on, and
    that it survives the sentinel.
    """
    live_step = LiveStep.from_step(
        deserialize(wp_templates_dir / "single_step.yaml", Workplan).steps[0]
    )

    with (
        mock.patch.object(subprocess, "Popen", return_value=mock.Mock(pid=777777)),
        mock.patch(HOSTNAME, return_value="login01"),
    ):
        handle = await LocalLauncher._submit(live_step, [])

    assert handle.host == "login01"
    await StateRepository().put_sentinel(handle)
    reloaded = await StateRepository().get_sentinel(live_step.name, LocalHandle)
    assert reloaded is not None
    assert reloaded.host == "login01"


@pytest.mark.parametrize("persisted", [Status.Submitted, Status.Running])
async def test_locallauncher_launch_refuses_an_attempt_in_progress_on_another_host(
    single_step: LiveStep, mock_run_id: str, persisted: Status
) -> None:
    """Verify a step still in progress on another host is neither adopted (its
    dependents would wait on a pid this host cannot see) nor run again beside
    it, and the refusal names the host.
    """
    prior = _expired_handle(mock_run_id, status=persisted)
    prior.name = single_step.name
    prior.host = "login01"
    await StateRepository().put_sentinel(prior)

    with (
        mock.patch(HOSTNAME, return_value="login03"),
        mock.patch.object(LocalLauncher, "_terminate") as terminate,
        mock.patch.object(subprocess, "Popen") as popen,
        pytest.raises(CstarExpectationFailed, match=r"on login01 \(process 12345\)"),
    ):
        await LocalLauncher.launch(single_step, [], run_uuid="")

    terminate.assert_not_called()
    popen.assert_not_called()


async def test_locallauncher_launch_clobbered_step_starts_over_beside_another_host(
    single_step: LiveStep, mock_run_id: str, caplog: pytest.LogCaptureFixture
) -> None:
    """Verify a clobbered step still running on another host, which this host
    can neither check nor stop, is submitted again here, with a warning to stop
    the other one.
    """
    single_step.workflow_overrides[KEY_CLOBBER] = True
    prior = _expired_handle(mock_run_id)
    prior.name = single_step.name
    prior.host = "login01"
    await StateRepository().put_sentinel(prior)

    with (
        mock.patch(HOSTNAME, return_value="login03"),
        mock.patch.object(LocalLauncher, "_terminate") as terminate,
        mock.patch.object(subprocess, "Popen", return_value=mock.Mock(pid=999999)),
    ):
        task = await LocalLauncher.launch(single_step, [], run_uuid="")

    terminate.assert_not_called()
    assert task.handle.pid == "999999"
    assert task.handle.host == "login03"
    warnings = [r.getMessage() for r in caplog.records if r.levelname == "WARNING"]
    assert any(
        "on login01 (process 12345)" in w and "stop it yourself" in w for w in warnings
    )


async def test_locallauncher_launch_adopts_an_attempt_finished_on_another_host(
    single_step: LiveStep, mock_run_id: str
) -> None:
    """Verify a step that finished on another host is adopted: its outcome is
    recorded on the shared file system.
    """
    prior = _expired_handle(mock_run_id, status=Status.Done)
    prior.name = single_step.name
    prior.host = "login01"
    await StateRepository().put_sentinel(prior)

    with (
        mock.patch(HOSTNAME, return_value="login03"),
        mock.patch.object(LocalLauncher, "_submit", mock.AsyncMock()) as mock_submit,
    ):
        task = await LocalLauncher.launch(single_step, [], run_uuid="")

    mock_submit.assert_not_awaited()
    assert task.handle.status == Status.Done


@pytest.mark.parametrize(
    ("status", "refused"),
    [
        pytest.param(Status.Submitted, True, id="queued"),
        pytest.param(Status.Running, True, id="running"),
        pytest.param(Status.Done, False, id="done"),
    ],
)
async def test_locallauncher_launch_waits_only_on_dependencies_of_this_host(
    single_step: LiveStep, mock_run_id: str, status: Status, refused: bool
) -> None:
    """Verify a dependency in progress on another host is refused, as the step's
    process could not wait on it, while one finished there is accepted.
    """
    dependency = _expired_handle(mock_run_id, status=status)
    dependency.name = "outer"
    dependency.host = "login01"
    submitted = LocalHandle(pid="777", name=single_step.name, run_id=mock_run_id)

    with (
        mock.patch(HOSTNAME, return_value="login03"),
        mock.patch.object(
            LocalLauncher, "_submit", mock.AsyncMock(return_value=submitted)
        ) as mock_submit,
        pytest.raises(CstarError, match="'outer' \\(on login01\\)")
        if refused
        else contextlib.nullcontext(),
    ):
        await LocalLauncher.launch(single_step, [dependency], run_uuid="")

    assert mock_submit.await_count == (0 if refused else 1)
