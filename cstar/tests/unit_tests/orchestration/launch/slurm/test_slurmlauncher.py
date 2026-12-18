import asyncio
import contextlib
import logging
import os
import typing as t
from datetime import UTC, datetime, timedelta
from pathlib import Path
from unittest import mock

import pytest
from pydantic import ValidationError

from cstar.base.exceptions import (
    BlueprintDeferredError,
    CstarError,
    CstarExpectationFailed,
)
from cstar.base.utils import utc_now
from cstar.entrypoint.utils import ARG_CLOBBER, ARG_PRE_RUN, ARG_RESUME
from cstar.execution.handler import ExecutionStatus
from cstar.execution.scheduler_job import SlurmBatch, SlurmStep
from cstar.orchestration.adapter import StepToRunRequestAdapter
from cstar.orchestration.compute_environment import (
    ComputeEnvironment,
    SchedulerComputeSpec,
)
from cstar.orchestration.launch.common import end_attempt
from cstar.orchestration.launch.local import LocalLauncher
from cstar.orchestration.launch.slurm import (
    SlurmHandle,
    SlurmLauncher,
    _longest_walltime,
)
from cstar.orchestration.manifest import (
    ExecutionFacts,
    StepRecord,
    write_step_record,
)
from cstar.orchestration.models import (
    KEY_CLOBBER,
    KEY_PRE_RUN,
    BlueprintIdentity,
    ComputeNeeds,
    Step,
)
from cstar.orchestration.orchestration import LiveStep, Status, Workplan
from cstar.orchestration.serialization import deserialize
from cstar.orchestration.state import StateRepository
from cstar.orchestration.transforms import _inject_compute, inject_compute_defaults
from cstar.orchestration.utils import (
    ENV_CSTAR_SCHEDULER_ACCOUNT,
    ENV_CSTAR_SCHEDULER_GPU_ACCOUNT,
    ENV_CSTAR_SCHEDULER_GPU_QUEUE,
    ENV_CSTAR_SCHEDULER_MAX_WALLTIME,
    ENV_CSTAR_SCHEDULER_QUEUE,
)
from cstar.system.environment import EnvSettingsBase
from cstar.system.manager import registered_context
from cstar.system.scheduler import SlurmPartition, SlurmScheduler
from cstar.system.toolchain import GpuNodes


class FakePartition(SlurmPartition):
    """A partition that cannot be queried; per-node CPU capacity falls back to the
    scheduler-wide value.
    """

    @property
    def max_cpus_per_node(self) -> int | None:
        return None


def fake_get_queue(name: str = "fake-queue") -> t.Any:
    return FakePartition(name, "cannot-query", lambda x: "48:00:00")


@pytest.mark.usefixtures("read_yaml_intercept")
def test_proxiedrunrequestformatter_wp_intercept(wp_templates_dir: Path) -> None:
    """Verify that a formatter is initialized correctly when only a step is supplied."""
    wp_path = wp_templates_dir / "single_step.yaml"
    workplan = deserialize(wp_path, Workplan)
    live_step = LiveStep.from_step(workplan.steps[0])

    assert live_step


@pytest.mark.usefixtures("read_yaml_intercept")
def test_slurmlauncher_adapt_step_no_overrides(
    tmp_path: Path,
    wp_templates_dir: Path,
) -> None:
    """Verify that the `SlurmLauncher` correctly converts a step into a `SchedulerJob`."""
    wp_path = wp_templates_dir / "single_step.yaml"
    workplan = deserialize(wp_path, Workplan)
    live_step = LiveStep.from_step(
        workplan.steps[0],
    )
    minimum_spec = SlurmLauncher._get_default_compute_spec(live_step)  # type: ignore

    mock_mgr = mock.Mock()
    mock_mgr.environment.package_root = tmp_path
    mock_mgr.environment.settings_klass = EnvSettingsBase
    mock_mgr.scheduler = SlurmScheduler(
        queues=[fake_get_queue("default-q"), fake_get_queue("alt-q")],
        primary_queue_name="default-q",
        other_scheduler_directives={},
        requires_task_distribution=False,
        documentation="fake slurm scheduduler",
        max_cpus_per_node=128,
    )
    mock_getsysmgr = mock.Mock(return_value=mock_mgr)

    with (
        mock.patch("cstar.execution.scheduler_job.get_sysmgr", mock_getsysmgr),
        mock.patch.object(mock_mgr.scheduler, "get_queue", fake_get_queue),
    ):
        job = SlurmLauncher.adapt_step(live_step, [])

    # confirm that no job attributes have been overridden from the minimal spec;
    # an unset queue submits to the scheduler's primary queue
    assert minimum_spec.account_name == job.account_key
    assert minimum_spec.num_cpus == job.cpus
    assert (minimum_spec.queue_name or "default-q") == job.queue_name
    assert minimum_spec.max_walltime == job.walltime

    # confirm default behaviors of `create_scheduler_job` for unspecified spec
    # attributes: the node count is derived (1 cpu fits on one node), while
    # cpus_per_node stays unset
    assert minimum_spec.num_nodes is None
    assert job.nodes == 1
    assert minimum_spec.cpus_per_node == job.cpus_per_node


@pytest.mark.usefixtures("read_yaml_intercept")
def test_slurmlauncher_adapt_step_unset_queue_on_elja(
    monkeypatch: pytest.MonkeyPatch,
    tmp_path: Path,
    wp_templates_dir: Path,
) -> None:
    """On Elja, where the queue is optional, a step with `CSTAR_SCHEDULER_QUEUE` and
    `CSTAR_SCHEDULER_ACCOUNT` unset is submitted to the primary `any_cpu` partition.
    """
    monkeypatch.delenv(ENV_CSTAR_SCHEDULER_ACCOUNT, raising=False)
    monkeypatch.delenv(ENV_CSTAR_SCHEDULER_QUEUE, raising=False)
    wp_path = wp_templates_dir / "single_step.yaml"
    workplan = deserialize(wp_path, Workplan)
    live_step = LiveStep.from_step(workplan.steps[0])

    mock_mgr = mock.Mock()
    mock_mgr.environment.package_root = tmp_path
    mock_mgr.environment.settings_klass = registered_context("elja").settings_klass()
    mock_mgr.scheduler = registered_context("elja").create_scheduler()
    mock_getsysmgr = mock.Mock(return_value=mock_mgr)

    with (
        mock.patch("cstar.execution.scheduler_job.get_sysmgr", mock_getsysmgr),
        mock.patch.object(mock_mgr.scheduler, "get_queue", fake_get_queue),
    ):
        job = SlurmLauncher.adapt_step(live_step, [])

    assert job.queue_name == "any_cpu"
    assert job.account_key == ""
    assert "--partition=any_cpu" in job.script
    assert "--account" not in job.script


@pytest.mark.usefixtures("read_yaml_intercept")
def test_slurmlauncher_adapt_step_single_node_clamps_cpus(
    tmp_path: Path,
    wp_templates_dir: Path,
) -> None:
    """A `single_node` compute override (recorded by the workplan transformer from
    the blueprint) reaches the job: it is pinned to one node and its cpu request
    is clamped to the per-node capacity instead of spilling onto a second node.
    """
    wp_path = wp_templates_dir / "single_step.yaml"
    workplan = deserialize(wp_path, Workplan)
    live_step = LiveStep.from_step(
        workplan.steps[0],
        update={
            "compute_overrides": {"scheduler": {"num_cpus": 300, "single_node": True}}
        },
    )

    mock_mgr = mock.Mock()
    mock_mgr.environment.package_root = tmp_path
    mock_mgr.environment.settings_klass = EnvSettingsBase
    mock_mgr.scheduler = SlurmScheduler(
        queues=[fake_get_queue("default-q")],
        primary_queue_name="default-q",
        other_scheduler_directives={},
        requires_task_distribution=False,
        documentation="fake slurm scheduduler",
        max_cpus_per_node=128,
    )
    mock_getsysmgr = mock.Mock(return_value=mock_mgr)

    with (
        mock.patch("cstar.execution.scheduler_job.get_sysmgr", mock_getsysmgr),
        mock.patch.object(mock_mgr.scheduler, "get_queue", fake_get_queue),
    ):
        spec = SlurmLauncher._get_compute_spec(live_step)  # type: ignore
        job = SlurmLauncher.adapt_step(live_step, [])

    assert spec.single_node is True
    assert spec.num_cpus == 300
    assert job.nodes == 1
    assert job.cpus == 128
    assert job.cpus_per_node == 128


@pytest.mark.usefixtures("read_yaml_intercept")
@pytest.mark.parametrize(
    (
        "overrides",
        "exp_account",
        "exp_queue",
        "exp_walltime",
        "exp_ncpus",
        "exp_nnodes",
        "exp_cpus_per_node",
    ),
    [
        pytest.param(
            {"scheduler": {"queue_name": "alt-q"}},
            "default-account",
            "alt-q",
            "42:00:00",
            1,
            1,
            None,
            id="queue-name",
        ),
        pytest.param(
            {"scheduler": {"num_cpus": "42"}},
            "default-account",
            "default-q",
            "42:00:00",
            42,
            1,
            None,
            id="num-cpus",
        ),
        pytest.param(
            {"scheduler": {"num_nodes": "99"}},
            "default-account",
            "default-q",
            "42:00:00",
            1,
            99,
            None,
            id="num-nodes",
        ),
        pytest.param(
            {"scheduler": {"max_walltime": "01:00:00"}},
            "default-account",
            "default-q",
            "01:00:00",
            1,
            1,
            None,
            id="walltime",
        ),
        pytest.param(
            {"scheduler": {"cpus_per_node": "32"}},
            "default-account",
            "default-q",
            "42:00:00",
            1,
            1,
            32,
            id="cpus-per-node",
        ),
        pytest.param(
            {"scheduler": {"account_name": "alt-account"}},
            "alt-account",
            "default-q",
            "42:00:00",
            1,
            1,
            None,
            id="account-name",
        ),
        pytest.param(
            {
                "scheduler": {
                    "account_name": "alt-account",
                    "queue_name": "alt-q",
                    "num_cpus": 10,
                    "num_nodes": 20,
                    "max_walltime": "02:00:00",
                    "cpus_per_node": 30,
                }
            },
            "alt-account",
            "alt-q",
            "02:00:00",
            10,
            20,
            30,
            id="all",
        ),
    ],
)
def test_slurmlauncher_adapt_step_with_overrides(
    tmp_path: Path,
    wp_templates_dir: Path,
    overrides: dict[str, dict[str, str]],
    exp_account: str,
    exp_queue: str,
    exp_walltime: str,
    exp_ncpus: int,
    exp_nnodes: int | None,
    exp_cpus_per_node: int | None,
) -> None:
    """Verify that the `SlurmLauncher` correctly converts a step into a `SchedulerJob`
    that includes any provided per-step compute overrides.

    NOTE: the launcher no longer reads the blueprint to determine `num_cpus`;
    the default compute spec's `num_cpus` is a literal floor of 1. The
    workplan transformer is responsible for injecting the real cpu
    requirement into `compute_overrides["scheduler"]["num_cpus"]` at schedule
    time, so cases below that do not declare `num_cpus` in their overrides
    fall back to that floor of 1.
    """
    wp_path = wp_templates_dir / "single_step.yaml"
    workplan = deserialize(wp_path, Workplan)
    live_step = LiveStep.from_step(
        workplan.steps[0],
        update={"compute_overrides": overrides},
    )

    mock_mgr = mock.Mock()
    mock_mgr.environment.package_root = tmp_path
    mock_mgr.environment.settings_klass = EnvSettingsBase
    mock_mgr.scheduler = SlurmScheduler(
        queues=[fake_get_queue("default-q"), fake_get_queue("alt-q")],
        primary_queue_name="default-q",
        other_scheduler_directives={},
        requires_task_distribution=False,
        documentation="fake slurm scheduduler",
        max_cpus_per_node=128,
    )
    mock_getsysmgr = mock.Mock(return_value=mock_mgr)

    with (
        mock.patch.dict(
            os.environ,
            {
                ENV_CSTAR_SCHEDULER_ACCOUNT: "default-account",
                ENV_CSTAR_SCHEDULER_MAX_WALLTIME: "42:00:00",
                ENV_CSTAR_SCHEDULER_QUEUE: "default-q",
            },
        ),
        mock.patch("cstar.execution.scheduler_job.get_sysmgr", mock_getsysmgr),
        mock.patch.object(mock_mgr.scheduler, "get_queue", fake_get_queue),
    ):
        minimum_spec = SlurmLauncher._get_default_compute_spec(live_step)  # type: ignore
        job = SlurmLauncher.adapt_step(live_step, [])

    # confirm defaults as baseline
    assert minimum_spec.account_name == "default-account"
    assert minimum_spec.cpus_per_node is None
    assert minimum_spec.max_walltime == "42:00:00"
    assert minimum_spec.num_cpus == 1
    assert minimum_spec.num_nodes is None
    assert minimum_spec.queue_name == "default-q"

    # confirm the job varies from defaults as expected
    assert job.account_key == exp_account
    assert job.cpus == exp_ncpus
    assert job.walltime == exp_walltime
    assert job.cpus_per_node == exp_cpus_per_node
    assert job.nodes == exp_nnodes
    assert job.queue.name == exp_queue

    # confirm slurm-specific env vars are captured in the command
    if exp_queue != minimum_spec.queue_name:
        assert f"{ENV_CSTAR_SCHEDULER_QUEUE}={exp_queue!r}" in job.commands

    if exp_account != minimum_spec.account_name:
        assert f"{ENV_CSTAR_SCHEDULER_ACCOUNT}={exp_account!r}" in job.commands

    if exp_walltime != minimum_spec.max_walltime:
        assert f"{ENV_CSTAR_SCHEDULER_MAX_WALLTIME}={exp_walltime!r}" in job.commands


@pytest.fixture
def deferred_live_step(tmp_path: Path) -> LiveStep:
    """Create a LiveStep whose blueprint is deferred to an upstream step.

    Parameters
    ----------
    tmp_path : Path
        Temporary directory for test outputs

    Returns
    -------
    LiveStep
    """
    return LiveStep.model_validate(
        {
            "name": "consumer",
            "application": "hello_world",
            "blueprint": {"from_step": "producer"},
            "depends_on": ["producer"],
            "working_dir": tmp_path / "consumer",
        },
    )


def test_default_compute_spec_is_a_floor_for_deferred_steps(
    deferred_live_step: LiveStep,
) -> None:
    """Verify the default compute spec is a literal floor, independent of the
    blueprint, since a deferred step's blueprint cannot be read at schedule time.

    Parameters
    ----------
    deferred_live_step : LiveStep
        A step whose blueprint is deferred to an upstream step.
    """
    with pytest.raises(BlueprintDeferredError):
        _ = deferred_live_step.blueprint

    spec = SlurmLauncher._get_default_compute_spec(deferred_live_step)  # type: ignore

    assert spec.num_cpus == 1


def test_compute_spec_invalid_overrides_fail_loudly(
    deferred_live_step: LiveStep,
) -> None:
    """Verify invalid compute overrides abort submission instead of silently
    falling back to the 1-cpu default spec.

    Parameters
    ----------
    deferred_live_step : LiveStep
        A step whose blueprint is deferred to an upstream step.
    """
    step = LiveStep.from_step(
        deferred_live_step,
        update={"compute_overrides": {"scheduler": {"max_walltime": "not-a-walltime"}}},
    )

    with pytest.raises(CstarError):
        _ = SlurmLauncher._get_compute_spec(step)  # type: ignore


@pytest.mark.parametrize(
    ("env", "exp_queue", "exp_account"),
    [
        pytest.param({}, "", "cpu-account", id="gpu-settings-unset"),
        pytest.param(
            {ENV_CSTAR_SCHEDULER_GPU_QUEUE: "gpu-q"}, "gpu-q", "cpu-account", id="queue"
        ),
        pytest.param(
            {ENV_CSTAR_SCHEDULER_GPU_ACCOUNT: "gpu-account"},
            "",
            "gpu-account",
            id="account",
        ),
    ],
)
def test_compute_spec_gpu_step_takes_gpu_defaults(
    monkeypatch: pytest.MonkeyPatch,
    deferred_live_step: LiveStep,
    env: dict[str, str],
    exp_queue: str,
    exp_account: str,
) -> None:
    """A step asking for GPUs defaults to the GPU queue and account, never the CPU
    queue; the account falls back to the CPU one, and an unset queue stays empty
    so the job takes the system's GPU queue.
    """
    monkeypatch.setenv(ENV_CSTAR_SCHEDULER_ACCOUNT, "cpu-account")
    monkeypatch.setenv(ENV_CSTAR_SCHEDULER_QUEUE, "cpu-q")
    monkeypatch.setenv(ENV_CSTAR_SCHEDULER_MAX_WALLTIME, "04:00:00")
    monkeypatch.delenv(ENV_CSTAR_SCHEDULER_GPU_ACCOUNT, raising=False)
    monkeypatch.delenv(ENV_CSTAR_SCHEDULER_GPU_QUEUE, raising=False)
    for name, value in env.items():
        monkeypatch.setenv(name, value)
    step = LiveStep.from_step(
        deferred_live_step,
        update={"compute_overrides": {"scheduler": {"num_cpus": 8, "num_gpus": 2}}},
    )

    spec = SlurmLauncher._get_compute_spec(step)  # type: ignore

    assert spec.num_gpus == 2
    assert spec.num_cpus == 8
    assert spec.queue_name == exp_queue
    assert spec.account_name == exp_account
    assert spec.max_walltime == "04:00:00"


def test_compute_spec_gpu_step_override_beats_gpu_defaults(
    monkeypatch: pytest.MonkeyPatch, deferred_live_step: LiveStep
) -> None:
    """A queue or account in the step's own overrides wins over the GPU settings."""
    monkeypatch.setenv(ENV_CSTAR_SCHEDULER_GPU_QUEUE, "gpu-q")
    monkeypatch.setenv(ENV_CSTAR_SCHEDULER_GPU_ACCOUNT, "gpu-account")
    step = LiveStep.from_step(
        deferred_live_step,
        update={
            "compute_overrides": {
                "scheduler": {
                    "num_cpus": 2,
                    "num_gpus": 2,
                    "queue_name": "debug-q",
                    "account_name": "step-account",
                }
            }
        },
    )

    spec = SlurmLauncher._get_compute_spec(step)  # type: ignore

    assert spec.queue_name == "debug-q"
    assert spec.account_name == "step-account"


def test_compute_spec_cpu_step_ignores_gpu_settings(
    monkeypatch: pytest.MonkeyPatch, deferred_live_step: LiveStep
) -> None:
    """A CPU step, with or without overrides, keeps the CPU queue and account."""
    monkeypatch.setenv(ENV_CSTAR_SCHEDULER_ACCOUNT, "cpu-account")
    monkeypatch.setenv(ENV_CSTAR_SCHEDULER_QUEUE, "cpu-q")
    monkeypatch.setenv(ENV_CSTAR_SCHEDULER_GPU_QUEUE, "gpu-q")
    monkeypatch.setenv(ENV_CSTAR_SCHEDULER_GPU_ACCOUNT, "gpu-account")
    with_overrides = LiveStep.from_step(
        deferred_live_step,
        update={"compute_overrides": {"scheduler": {"num_cpus": 8}}},
    )

    for step in (deferred_live_step, with_overrides):
        spec = SlurmLauncher._get_compute_spec(step)  # type: ignore

        assert spec.num_gpus == 0
        assert spec.queue_name == "cpu-q"
        assert spec.account_name == "cpu-account"


def test_compute_spec_unknown_override_key_fails_loudly(
    deferred_live_step: LiveStep,
) -> None:
    """A misspelt override aborts submission rather than running a CPU job."""
    step = LiveStep.from_step(
        deferred_live_step,
        update={"compute_overrides": {"scheduler": {"num_gpu": 2}}},
    )

    with pytest.raises(CstarError):
        _ = SlurmLauncher._get_compute_spec(step)  # type: ignore


def _gpu_system_manager(tmp_path: Path) -> mock.Mock:
    """A system manager whose SLURM scheduler offers four-GPU nodes on `gpu-q`."""
    mock_mgr = mock.Mock()
    mock_mgr.environment.package_root = tmp_path
    mock_mgr.environment.settings_klass = EnvSettingsBase
    mock_mgr.scheduler = SlurmScheduler(
        queues=[fake_get_queue("cpu-q"), fake_get_queue("gpu-q")],
        primary_queue_name="cpu-q",
        other_scheduler_directives={"-C": "cpu"},
        requires_task_distribution=False,
        max_cpus_per_node=64,
        gpu=GpuNodes(4, "gpu-q", {"-C": "gpu"}, 64),
    )
    return mock_mgr


@pytest.mark.usefixtures("read_yaml_intercept")
def test_slurmlauncher_adapt_step_gpu_job(
    monkeypatch: pytest.MonkeyPatch,
    tmp_path: Path,
    wp_templates_dir: Path,
) -> None:
    """A step asking for GPUs becomes a job on the system's GPU nodes."""
    monkeypatch.setenv(ENV_CSTAR_SCHEDULER_ACCOUNT, "cpu-account")
    monkeypatch.delenv(ENV_CSTAR_SCHEDULER_QUEUE, raising=False)
    monkeypatch.delenv(ENV_CSTAR_SCHEDULER_GPU_ACCOUNT, raising=False)
    monkeypatch.delenv(ENV_CSTAR_SCHEDULER_GPU_QUEUE, raising=False)
    workplan = deserialize(wp_templates_dir / "single_step.yaml", Workplan)
    live_step = LiveStep.from_step(
        workplan.steps[0],
        update={"compute_overrides": {"scheduler": {"num_cpus": 6, "num_gpus": 6}}},
    )

    mock_mgr = _gpu_system_manager(tmp_path)

    with (
        mock.patch(
            "cstar.execution.scheduler_job.get_sysmgr",
            mock.Mock(return_value=mock_mgr),
        ),
        mock.patch.object(mock_mgr.scheduler, "get_queue", fake_get_queue),
    ):
        job = SlurmLauncher.adapt_step(live_step, [])

    assert job.queue_name == "gpu-q"
    assert job.account_key == "cpu-account"
    assert (job.gpus, job.gpus_per_node, job.nodes) == (6, 3, 2)
    assert "#SBATCH --gpus-per-node=3" in job.script
    assert "#SBATCH --ntasks-per-node=3" in job.script
    assert "#SBATCH -C gpu" in job.script


@pytest.fixture
def gpu_account(monkeypatch: pytest.MonkeyPatch) -> None:
    """Settings for a GPU job: an account, and no queue so the system's applies."""
    monkeypatch.setenv(ENV_CSTAR_SCHEDULER_ACCOUNT, "cpu-account")
    monkeypatch.delenv(ENV_CSTAR_SCHEDULER_QUEUE, raising=False)
    monkeypatch.delenv(ENV_CSTAR_SCHEDULER_GPU_ACCOUNT, raising=False)
    monkeypatch.delenv(ENV_CSTAR_SCHEDULER_GPU_QUEUE, raising=False)


def _scheduled_step(workplan_step: Step, needs: ComputeNeeds) -> LiveStep:
    """The step as the workplan transformer leaves it: the blueprint's compute needs,
    then the workplan-wide defaults, which set `num_nodes: 5`.
    """
    env = ComputeEnvironment(
        scheduler=SchedulerComputeSpec(num_nodes=5, max_walltime="01:00:00")
    )
    return inject_compute_defaults(
        _inject_compute(LiveStep.from_step(workplan_step), needs), env
    )


@pytest.mark.usefixtures("read_yaml_intercept", "gpu_account")
@pytest.mark.parametrize(
    "needs",
    [
        pytest.param(ComputeNeeds(tasks=10, gpu_tasks=8, nodes=2), id="with-writers"),
        pytest.param(ComputeNeeds(tasks=8, gpu_tasks=8, nodes=2), id="without-writers"),
    ],
)
def test_slurmlauncher_adapt_step_passes_blueprint_node_count(
    wp_templates_dir: Path, needs: ComputeNeeds
) -> None:
    """A node count a blueprint's compute needs fix reaches `create_scheduler_job`,
    with its GPUs and tasks, through the workplan's own `num_nodes` default.
    """
    workplan = deserialize(wp_templates_dir / "single_step.yaml", Workplan)
    live_step = _scheduled_step(workplan.steps[0], needs)

    with mock.patch(
        "cstar.orchestration.launch.common.create_scheduler_job"
    ) as create_job:
        SlurmLauncher.adapt_step(live_step, [])

    kwargs = create_job.call_args.kwargs
    assert (kwargs["nodes"], kwargs["gpus"], kwargs["cpus"]) == (
        2,
        needs.gpu_tasks,
        needs.tasks,
    )


@pytest.mark.usefixtures("read_yaml_intercept", "gpu_account")
def test_slurmlauncher_adapt_step_gpu_job_spans_the_blueprint_node_count(
    tmp_path: Path, wp_templates_dir: Path
) -> None:
    """A GPU job takes its node count from the blueprint's needs, not the fewest
    nodes that hold its GPUs, and spreads its ranks evenly over them.
    """
    workplan = deserialize(wp_templates_dir / "single_step.yaml", Workplan)
    live_step = _scheduled_step(
        workplan.steps[0], ComputeNeeds(tasks=12, gpu_tasks=8, nodes=4)
    )
    mock_mgr = _gpu_system_manager(tmp_path)

    with (
        mock.patch(
            "cstar.execution.scheduler_job.get_sysmgr",
            mock.Mock(return_value=mock_mgr),
        ),
        mock.patch.object(mock_mgr.scheduler, "get_queue", fake_get_queue),
    ):
        job = SlurmLauncher.adapt_step(live_step, [])

    # eight GPUs would fit on two four-GPU nodes
    assert (job.gpus, job.gpus_per_node, job.nodes) == (8, 2, 4)
    assert "#SBATCH --nodes=4" in job.script
    assert "#SBATCH --gpus-per-node=2" in job.script
    assert "#SBATCH --ntasks-per-node=3" in job.script


def test_compute_spec_single_node_rejects_multiple_nodes() -> None:
    """A `single_node` spec that also asks for more than one node is contradictory
    and is rejected by the spec itself, before any job is built.
    """
    with pytest.raises(ValidationError, match="single_node is set but num_nodes=2"):
        SchedulerComputeSpec(num_cpus=64, num_nodes=2, single_node=True)

    # one node, or an unset node count, is consistent
    assert (
        SchedulerComputeSpec(num_cpus=64, num_nodes=1, single_node=True).num_nodes == 1
    )
    assert SchedulerComputeSpec(num_cpus=64, single_node=True).num_nodes is None


def test_compute_spec_single_node_multiple_nodes_fails_loudly(
    deferred_live_step: LiveStep,
) -> None:
    """The contradiction surfaces through the launcher's compute-spec adaptation as
    a `CstarError`, aborting submission rather than falling back to defaults.
    """
    step = LiveStep.from_step(
        deferred_live_step,
        update={
            "compute_overrides": {
                "scheduler": {"num_cpus": 64, "num_nodes": 2, "single_node": True}
            }
        },
    )

    with pytest.raises(CstarError):
        _ = SlurmLauncher._get_compute_spec(step)  # type: ignore


def test_compute_spec_deferred_with_overrides(deferred_live_step: LiveStep) -> None:
    """Verify compute_overrides predict the cpu needs of a deferred step.

    Parameters
    ----------
    deferred_live_step : LiveStep
        A step whose blueprint is deferred to an upstream step.
    """
    step = LiveStep.from_step(
        deferred_live_step,
        update={"compute_overrides": {"scheduler": {"num_cpus": 8}}},
    )

    spec = SlurmLauncher._get_compute_spec(step)  # type: ignore

    assert spec.num_cpus == 8


def _capture_command_job(
    captured: dict[str, list[str]], events: list[str] | None = None
) -> t.Callable[..., t.Any]:
    """Build a stand-in for `SlurmLauncher.adapt_step` that records the command
    the step would run and the ids of its dependencies, notes the submission in
    `events`, and returns a job that "submits" as job id 4242.
    """

    def fake_adapt_step(step: LiveStep, dependencies: list[SlurmHandle]) -> t.Any:
        captured["command"] = StepToRunRequestAdapter().adapt(step).command
        captured["dependencies"] = [d.pid for d in dependencies]
        if events is not None:
            events.append("submit")
        return mock.Mock(id=4242, commands="cstar blueprint run")

    return fake_adapt_step


@pytest.mark.parametrize("pre_run", [True, False])
@pytest.mark.usefixtures("read_yaml_intercept")
async def test_slurmlauncher_submit_records_pre_run_on_handle(
    wp_templates_dir: Path,
    mock_run_id: str,
    pre_run: bool,
) -> None:
    """Verify the submitted handle records whether the step is a pre-run step."""
    workplan = deserialize(wp_templates_dir / "single_step.yaml", Workplan)
    live_step = LiveStep.from_step(
        workplan.steps[0],
        update={"workflow_overrides": {KEY_PRE_RUN: True} if pre_run else {}},
    )
    captured: dict[str, list[str]] = {}

    with (
        mock.patch.object(SlurmLauncher, "POST_SUBMIT_DELAY", 0),
        mock.patch.object(SlurmLauncher, "adapt_step", _capture_command_job(captured)),
    ):
        handle = await SlurmLauncher._submit(live_step, [])

    assert handle.pre_run is pre_run
    assert handle.launcher_name == SlurmLauncher.name
    assert handle.step_dir == live_step.working_dir.as_posix()
    assert (ARG_PRE_RUN in captured["command"]) is pre_run

    await StateRepository().put_sentinel(handle)
    reloaded = await StateRepository().get_sentinel(live_step.name, SlurmHandle)
    assert reloaded is not None
    assert reloaded.launcher_name == SlurmLauncher.name
    assert reloaded.step_dir == handle.step_dir


@pytest.mark.usefixtures("read_yaml_intercept")
async def test_slurmlauncher_submit_stamps_the_submission_before_the_delay(
    wp_templates_dir: Path,
    mock_run_id: str,
) -> None:
    """Verify the submission time is taken as `sbatch` returns, not after the
    delay that lets `sacct` find the job: that wait is not queue time.
    """
    live_step = LiveStep.from_step(
        deserialize(wp_templates_dir / "single_step.yaml", Workplan).steps[0]
    )
    real_sleep = asyncio.sleep
    entered: list[datetime] = []

    async def sleep(delay: float) -> None:
        entered.append(utc_now())
        await real_sleep(0.02)

    before = utc_now()
    with (
        mock.patch.object(SlurmLauncher, "POST_SUBMIT_DELAY", 0.5),
        mock.patch.object(SlurmLauncher, "adapt_step", _capture_command_job({})),
        mock.patch("cstar.orchestration.launch.common.asyncio.sleep", sleep),
    ):
        handle = await SlurmLauncher._submit(live_step, [])

    assert len(entered) == 1
    assert handle.submitted_at is not None
    assert handle.submitted_at.utcoffset() is not None
    assert before <= handle.submitted_at <= entered[0]

    await StateRepository().put_sentinel(handle)
    reloaded = await StateRepository().get_sentinel(live_step.name, SlurmHandle)
    assert reloaded is not None
    assert reloaded.submitted_at == handle.submitted_at


@pytest.mark.parametrize(
    "recorded",
    [datetime(2026, 10, 15, 12, 0, 3, 123456, tzinfo=UTC), None],
    ids=["recorded", "sentinel-before-submission-times"],
)
@pytest.mark.usefixtures("read_yaml_intercept")
async def test_slurmlauncher_launch_adopts_the_submission_of_a_prior_handle(
    wp_templates_dir: Path,
    mock_run_id: str,
    recorded: datetime | None,
) -> None:
    """Verify an adopted handle keeps the submission time it was persisted with,
    or none, and the launcher stamps no new one.
    """
    live_step = LiveStep.from_step(
        deserialize(wp_templates_dir / "single_step.yaml", Workplan).steps[0]
    )
    await StateRepository().put_sentinel(
        SlurmHandle(
            pid="12345",
            name=live_step.name,
            run_id=mock_run_id,
            launcher_name=SlurmLauncher.name,
            status=Status.Running,
            submitted_at=recorded,
        )
    )
    running = mock.Mock(status=ExecutionStatus.RUNNING)

    with (
        mock.patch(
            "cstar.orchestration.launch.slurm.get_slurm_batches",
            mock.AsyncMock(return_value={"12345": running}),
        ),
        mock.patch.object(SlurmLauncher, "adapt_step") as adapt_step,
        mock.patch("cstar.orchestration.launch.common.utc_now") as now,
    ):
        task = await SlurmLauncher.launch(live_step, [], run_uuid="")

    adapt_step.assert_not_called()
    now.assert_not_called()
    assert task.handle.pid == "12345"
    assert task.handle.submitted_at == recorded


@pytest.mark.parametrize(
    ("prior_uuid", "run_uuid", "adopted"),
    [
        pytest.param("earlier", "this", False, id="another-run"),
        pytest.param("this", "this", True, id="this-run"),
        pytest.param("", "this", True, id="sentinel-before-uuids"),
        pytest.param("earlier", "", True, id="manifest-not-written"),
    ],
)
@pytest.mark.usefixtures("read_yaml_intercept")
async def test_slurmlauncher_launch_ignores_the_sentinel_of_another_run(
    wp_templates_dir: Path,
    mock_run_id: str,
    prior_uuid: str,
    run_uuid: str,
    adopted: bool,
    caplog: pytest.LogCaptureFixture,
) -> None:
    """Verify a Done prior handle recording another run's manifest uuid is not
    adopted, though SLURM still reports its job COMPLETED, and the step is
    submitted again; a handle of this run, or one whose run cannot be told,
    is adopted.
    """
    live_step = LiveStep.from_step(
        deserialize(wp_templates_dir / "single_step.yaml", Workplan).steps[0]
    )
    await StateRepository().put_sentinel(
        SlurmHandle(
            pid="12345",
            name=live_step.name,
            run_id=mock_run_id,
            launcher_name=SlurmLauncher.name,
            status=Status.Done,
            run_uuid=prior_uuid,
        )
    )
    completed = mock.Mock(status=ExecutionStatus.COMPLETED)
    captured: dict[str, list[str]] = {}

    with (
        mock.patch(
            "cstar.orchestration.launch.slurm.get_slurm_batches",
            mock.AsyncMock(return_value={"12345": completed}),
        ),
        mock.patch.object(SlurmLauncher, "POST_SUBMIT_DELAY", 0),
        mock.patch.object(SlurmLauncher, "adapt_step", _capture_command_job(captured)),
    ):
        task = await SlurmLauncher.launch(live_step, [], run_uuid=run_uuid)

    assert task.handle.pid == ("12345" if adopted else "4242")
    warnings = [r.getMessage() for r in caplog.records if r.levelname == "WARNING"]
    assert any("another run" in w for w in warnings) is not adopted


@pytest.mark.usefixtures("read_yaml_intercept")
async def test_slurmlauncher_launch_attaches_to_done_pre_run(
    wp_templates_dir: Path,
    mock_run_id: str,
) -> None:
    """Verify a completed pre-run prior handle leads a real launch to resubmit
    the step with `--resume`, trusting the persisted outcome rather than asking
    SLURM about a pid that was never a SLURM job.
    """
    workplan = deserialize(wp_templates_dir / "single_step.yaml", Workplan)
    live_step = LiveStep.from_step(workplan.steps[0])

    prior_handle = SlurmHandle(
        pid="12345",
        name=live_step.name,
        run_id=mock_run_id,
        launcher_name=LocalLauncher.name,
        status=Status.Done,
        pre_run=True,
    )
    await StateRepository().put_sentinel(prior_handle)

    # SLURM knows nothing (or something unrelated) about the local pre-run pid
    unrelated = mock.Mock(status=ExecutionStatus.FAILED)
    captured: dict[str, list[str]] = {}

    with (
        mock.patch(
            "cstar.orchestration.launch.slurm.get_slurm_batches",
            mock.AsyncMock(return_value={"12345": unrelated}),
        ) as mock_batch,
        mock.patch.object(SlurmLauncher, "POST_SUBMIT_DELAY", 0),
        mock.patch.object(SlurmLauncher, "adapt_step", _capture_command_job(captured)),
    ):
        task = await SlurmLauncher.launch(live_step, [], run_uuid="")

    mock_batch.assert_not_awaited()
    assert task.handle.pid == "4242"
    assert task.handle.pre_run is False
    assert ARG_RESUME in captured["command"]
    assert ARG_PRE_RUN not in captured["command"]


@pytest.mark.usefixtures("read_yaml_intercept")
async def test_slurmlauncher_launch_queries_unnamed_pre_run_sentinel(
    wp_templates_dir: Path,
    mock_run_id: str,
) -> None:
    """Verify a sentinel written before launcher names were recorded is treated
    as the SLURM launcher's own: a pre-run saved as running is queried, and
    SLURM's verdict (failed) overrides the persisted status.
    """
    workplan = deserialize(wp_templates_dir / "single_step.yaml", Workplan)
    live_step = LiveStep.from_step(workplan.steps[0])

    prior_handle = SlurmHandle(
        pid="12345",
        name=live_step.name,
        run_id=mock_run_id,
        status=Status.Running,
        pre_run=True,
    )
    assert prior_handle.launcher_name == ""
    await StateRepository().put_sentinel(prior_handle)

    failed = mock.Mock(status=ExecutionStatus.FAILED)
    captured: dict[str, list[str]] = {}

    with (
        mock.patch(
            "cstar.orchestration.launch.slurm.get_slurm_batches",
            mock.AsyncMock(return_value={"12345": failed}),
        ) as mock_batch,
        mock.patch.object(SlurmLauncher, "POST_SUBMIT_DELAY", 0),
        mock.patch.object(SlurmLauncher, "adapt_step", _capture_command_job(captured)),
    ):
        await SlurmLauncher.launch(live_step, [], run_uuid="")

    mock_batch.assert_awaited_once_with(["12345"])
    assert ARG_CLOBBER in captured["command"]
    assert ARG_RESUME not in captured["command"]


@pytest.mark.usefixtures("read_yaml_intercept")
async def test_slurmlauncher_launch_depends_on_running_foreign_job(
    wp_templates_dir: Path,
    mock_run_id: str,
) -> None:
    """Verify a step is submitted with a dependency on an in-progress job that
    another run submitted: its id survives the completed-job prune and reaches
    the job being created.
    """
    workplan = deserialize(wp_templates_dir / "single_step.yaml", Workplan)
    live_step = LiveStep.from_step(workplan.steps[0])
    foreign = SlurmHandle(
        pid="9001",
        name="outer",
        run_id="spinup",
        launcher_name=SlurmLauncher.name,
        status=Status.Running,
    )
    seen: dict[str, list[str]] = {}

    def fake_adapt_step(step: LiveStep, dependencies: list[SlurmHandle]) -> t.Any:
        seen["ids"] = [d.pid for d in dependencies]
        return mock.Mock(id=4242, commands="cstar blueprint run")

    running = mock.Mock(status=ExecutionStatus.RUNNING)

    with (
        mock.patch(
            "cstar.orchestration.launch.slurm.get_slurm_batches",
            mock.AsyncMock(return_value={"9001": running}),
        ),
        mock.patch.object(SlurmLauncher, "POST_SUBMIT_DELAY", 0),
        mock.patch.object(SlurmLauncher, "adapt_step", fake_adapt_step),
    ):
        task = await SlurmLauncher.launch(live_step, [foreign], run_uuid="")

    assert seen["ids"] == ["9001"]
    assert task.handle.pid == "4242"
    assert task.handle.run_id == mock_run_id


@pytest.mark.usefixtures("read_yaml_intercept")
def test_slurmlauncher_adapt_step_waits_on_foreign_job(
    wp_templates_dir: Path,
    mock_run_id: str,
) -> None:
    """Verify the scheduler job is created depending on the foreign job's id."""
    workplan = deserialize(wp_templates_dir / "single_step.yaml", Workplan)
    live_step = LiveStep.from_step(workplan.steps[0])
    foreign = SlurmHandle(
        pid="9001",
        name="outer",
        run_id="spinup",
        launcher_name=SlurmLauncher.name,
        status=Status.Running,
    )

    with mock.patch(
        "cstar.orchestration.launch.common.create_scheduler_job"
    ) as create_job:
        SlurmLauncher.adapt_step(live_step, [foreign])

    assert create_job.call_args.kwargs["depends_on"] == ["9001"]


T0 = datetime(2026, 10, 15, 12, 0, tzinfo=UTC)
"""When the prior attempt of the re-entry tests was submitted."""


class _Doubles(t.NamedTuple):
    """The stand-ins `_slurm_doubles` installs."""

    batch: mock.AsyncMock
    """Answers each SLURM status query with the next of the given statuses."""
    scancel: mock.Mock
    """Stands in for the shell command that runs `scancel`."""
    adapt_step: mock.Mock
    """Wraps the stand-in that "submits" the step, noting it in the events."""


class _Queries(t.NamedTuple):
    """The `squeue` and `sacct` stand-ins `_poll_doubles` builds."""

    squeue: mock.AsyncMock
    sacct: mock.AsyncMock


def _poll_doubles(job_id: str, statuses: t.Iterable[ExecutionStatus]) -> _Queries:
    """Stand in for SLURM answering, to each query about `job_id`, the next of
    `statuses`: `squeue` lists the job while it is not terminal, and `sacct`
    lists it once it is, as the controller forgets a job that has ended.
    """
    answers = iter(statuses)
    current: list[ExecutionStatus] = []

    async def squeue(job_ids: t.Iterable[str]) -> dict[str, ExecutionStatus]:
        if job_id not in job_ids:
            return {}
        current[:] = [next(answers)]
        return (
            {job_id: current[0]} if not ExecutionStatus.is_terminal(current[0]) else {}
        )

    async def sacct(job_ids: t.Iterable[str]) -> dict[str, t.Any]:
        return {job_id: mock.Mock(status=current[0])} if job_id in job_ids else {}

    return _Queries(
        mock.AsyncMock(side_effect=squeue), mock.AsyncMock(side_effect=sacct)
    )


@contextlib.contextmanager
def _slurm_doubles(
    statuses: list[ExecutionStatus],
    events: list[str],
    captured: dict[str, list[str]],
    *,
    scancel_error: Exception | None = None,
) -> t.Iterator[_Doubles]:
    """Stand in for SLURM: its status answers for the prior job 12345 (a query
    beyond them fails), the jobs it does not list, its `scancel`, and a
    submission that is job 4242. `events` lists, in order, the `scancel` and the
    submission that happened.
    """

    def scancel(*args: t.Any, **kwargs: t.Any) -> None:
        events.append("scancel")
        if scancel_error:
            raise scancel_error

    queries = _poll_doubles("12345", statuses)

    doubles = _Doubles(
        batch=queries.sacct,
        scancel=mock.Mock(side_effect=scancel),
        adapt_step=mock.Mock(side_effect=_capture_command_job(captured, events)),
    )
    with (
        mock.patch("cstar.orchestration.launch.slurm.get_slurm_batches", doubles.batch),
        mock.patch(
            "cstar.orchestration.launch.slurm.get_squeue_states", queries.squeue
        ),
        mock.patch("cstar.orchestration.launch.common._run_cmd", doubles.scancel),
        mock.patch.object(SlurmLauncher, "POST_SUBMIT_DELAY", 0),
        mock.patch.object(SlurmLauncher, "adapt_step", doubles.adapt_step),
    ):
        yield doubles


async def _persist_prior(
    step: LiveStep,
    run_id: str,
    *,
    status: Status = Status.Submitted,
    launcher_name: str = SlurmLauncher.name,
    submitted_at: datetime | None = T0,
) -> None:
    """Persist job 12345 as the step's prior attempt."""
    await StateRepository().put_sentinel(
        SlurmHandle(
            pid="12345",
            name=step.name,
            run_id=run_id,
            launcher_name=launcher_name,
            status=status,
            submitted_at=submitted_at,
        )
    )


def _dependency(run_id: str, submitted_at: datetime | None) -> SlurmHandle:
    """Build a dependency of the step, job 777."""
    return SlurmHandle(
        pid="777",
        name="upstream",
        run_id=run_id,
        launcher_name=SlurmLauncher.name,
        status=Status.Submitted,
        submitted_at=submitted_at,
    )


@pytest.mark.parametrize(
    "in_progress",
    [ExecutionStatus.PENDING, ExecutionStatus.RUNNING],
    ids=["queued", "running"],
)
async def test_slurmlauncher_launch_cancels_the_prior_job_of_a_clobbered_step(
    single_step: LiveStep,
    mock_run_id: str,
    in_progress: ExecutionStatus,
) -> None:
    """Verify a clobbered step whose prior job is still in progress has that job
    cancelled with `scancel`, once and before the step is submitted again, and
    is submitted after SLURM reports the job cancelled.
    """
    single_step.workflow_overrides[KEY_CLOBBER] = True
    await _persist_prior(single_step, mock_run_id)
    events: list[str] = []

    with (
        _slurm_doubles([in_progress, ExecutionStatus.CANCELLED], events, {}) as doubles,
        mock.patch(
            "cstar.orchestration.launch.common.warn_of_clobbered_output"
        ) as mock_warn,
    ):
        task = await SlurmLauncher.launch(single_step, [], run_uuid="")

    doubles.scancel.assert_called_once()
    assert doubles.scancel.call_args.args[0] == "scancel 12345"
    assert events == ["scancel", "submit"]
    assert doubles.batch.await_count == 1
    assert task.handle.pid == "4242"
    # the new job is the one to cancel to keep the old output
    mock_warn.assert_called_once_with(single_step, task.handle, "scancel 4242")


async def test_slurmlauncher_launch_refuses_when_scancel_fails(
    single_step: LiveStep,
    mock_run_id: str,
) -> None:
    """Verify a clobbered step whose prior job `scancel` cannot cancel is not
    submitted again, and the job is named.
    """
    single_step.workflow_overrides[KEY_CLOBBER] = True
    await _persist_prior(single_step, mock_run_id)
    events: list[str] = []

    with (
        _slurm_doubles(
            [ExecutionStatus.PENDING, ExecutionStatus.PENDING],
            events,
            {},
            scancel_error=RuntimeError("scancel failed"),
        ) as doubles,
        pytest.raises(CstarExpectationFailed, match="12345"),
    ):
        await SlurmLauncher.launch(single_step, [], run_uuid="")

    assert events == ["scancel"]
    doubles.adapt_step.assert_not_called()


@pytest.mark.usefixtures("instant_cancel")
async def test_slurmlauncher_launch_refuses_when_the_cancelled_job_does_not_end(
    single_step: LiveStep,
    mock_run_id: str,
) -> None:
    """Verify a step is not submitted again while SLURM still reports the job it
    cancelled as running once the time for it to end is up.
    """
    single_step.workflow_overrides[KEY_CLOBBER] = True
    await _persist_prior(single_step, mock_run_id)
    events: list[str] = []

    with (
        _slurm_doubles(
            [ExecutionStatus.PENDING, ExecutionStatus.RUNNING], events, {}
        ) as doubles,
        pytest.raises(CstarExpectationFailed, match="12345.*still Running"),
    ):
        await SlurmLauncher.launch(single_step, [], run_uuid="")

    assert events == ["scancel"]
    doubles.adapt_step.assert_not_called()


@pytest.mark.parametrize("clobber", [False, True])
async def test_slurmlauncher_launch_refuses_a_local_pre_run_in_progress(
    single_step: LiveStep,
    mock_run_id: str,
    clobber: bool,
) -> None:
    """Verify a pre-run still running as a local process on a login node is
    refused, clobbered or not: SLURM cannot stop it, and submitting beside it
    would have two writers in one working directory.
    """
    if clobber:
        single_step.workflow_overrides[KEY_CLOBBER] = True
    await StateRepository().put_sentinel(
        SlurmHandle(
            pid="12345",
            name=single_step.name,
            run_id=mock_run_id,
            launcher_name="local",
            status=Status.Running,
            pre_run=True,
            host="login12",  # type: ignore[call-arg]
        )
    )
    events: list[str] = []

    with (
        _slurm_doubles([], events, {}) as doubles,
        pytest.raises(
            CstarExpectationFailed,
            match=r"pre-run of step .* on login12 under the local launcher",
        ),
    ):
        await SlurmLauncher.launch(single_step, [], run_uuid="")

    assert events == []
    doubles.scancel.assert_not_called()
    doubles.adapt_step.assert_not_called()


async def test_slurmlauncher_launch_requeues_a_job_behind_a_replaced_dependency(
    single_step: LiveStep,
    mock_run_id: str,
) -> None:
    """Verify a queued job whose dependency was submitted after it is cancelled
    and submitted again, waiting on the dependency's new job, though the step
    is not clobbered.
    """
    await _persist_prior(single_step, mock_run_id)
    dependency = _dependency(mock_run_id, T0 + timedelta(hours=1))
    events: list[str] = []
    captured: dict[str, list[str]] = {}

    with _slurm_doubles(
        [ExecutionStatus.PENDING, ExecutionStatus.CANCELLED], events, captured
    ) as doubles:
        task = await SlurmLauncher.launch(single_step, [dependency], run_uuid="")

    doubles.scancel.assert_called_once()
    assert doubles.scancel.call_args.args[0] == "scancel 12345"
    assert events == ["scancel", "submit"]
    assert captured["dependencies"] == ["777"]
    assert not single_step.clobber
    assert task.handle.pid == "4242"


@pytest.mark.parametrize(
    ("in_progress", "dependency_at"),
    [
        pytest.param(
            ExecutionStatus.PENDING, T0 - timedelta(hours=1), id="queued-older"
        ),
        pytest.param(
            ExecutionStatus.PENDING, T0, id="queued-submitted-with-dependency"
        ),
        pytest.param(
            ExecutionStatus.RUNNING, T0 + timedelta(hours=1), id="running-newer"
        ),
    ],
)
async def test_slurmlauncher_launch_adopts_a_job_that_waits_on_no_replaced_dependency(
    single_step: LiveStep,
    mock_run_id: str,
    in_progress: ExecutionStatus,
    dependency_at: datetime,
) -> None:
    """Verify a prior job is adopted, not cancelled, when its dependency is no
    newer than it, or when it is running and has passed its dependencies.
    """
    await _persist_prior(single_step, mock_run_id)
    dependency = _dependency(mock_run_id, dependency_at)
    events: list[str] = []

    with _slurm_doubles([in_progress], events, {}) as doubles:
        task = await SlurmLauncher.launch(single_step, [dependency], run_uuid="")

    doubles.scancel.assert_not_called()
    doubles.adapt_step.assert_not_called()
    assert events == []
    assert task.handle.pid == "12345"


async def test_slurmlauncher_launch_leaves_the_prior_job_of_another_launcher(
    single_step: LiveStep,
    mock_run_id: str,
    caplog: pytest.LogCaptureFixture,
) -> None:
    """Verify a clobbered step whose in-progress prior attempt was a local
    process is submitted again without `scancel` being asked to cancel a pid
    that is no SLURM job, and a warning names the attempt left behind.
    """
    single_step.workflow_overrides[KEY_CLOBBER] = True
    await _persist_prior(
        single_step,
        mock_run_id,
        status=Status.Running,
        launcher_name=LocalLauncher.name,
    )
    events: list[str] = []

    with (
        caplog.at_level(logging.WARNING),
        _slurm_doubles([], events, {}) as doubles,
    ):
        task = await SlurmLauncher.launch(single_step, [], run_uuid="")

    doubles.scancel.assert_not_called()
    doubles.batch.assert_not_awaited()
    assert events == ["submit"]
    assert task.handle.pid == "4242"
    warnings = [r.getMessage() for r in caplog.records if r.levelname == "WARNING"]
    assert any("12345" in w and LocalLauncher.name in w for w in warnings)


def _gpu_step(wp_templates_dir: Path) -> LiveStep:
    """A `ucla_roms_gpu` step, scheduled as the workplan transformer leaves it."""
    workplan = deserialize(wp_templates_dir / "single_step.yaml", Workplan)
    step = _scheduled_step(
        workplan.steps[0], ComputeNeeds(tasks=5, gpu_tasks=4, nodes=1)
    )
    return LiveStep.from_step(step, update={"application": "ucla_roms_gpu"})


@pytest.mark.usefixtures("read_yaml_intercept", "gpu_account")
def test_slurmlauncher_refuses_a_gpu_step_where_no_gpu_toolchain_is_registered(
    wp_templates_dir: Path,
) -> None:
    """A system with GPU nodes but no GPU toolchain (Anvil) refuses the step before
    submission, rather than after the job waits in the queue.
    """
    live_step = _gpu_step(wp_templates_dir)
    sysmgr = mock.Mock()
    sysmgr.toolchain.side_effect = CstarError(
        "anvil has no GPU toolchain registered with C-Star"
    )

    with (
        mock.patch("cstar.orchestration.launch.common.get_sysmgr", return_value=sysmgr),
        mock.patch(
            "cstar.orchestration.launch.common.create_scheduler_job"
        ) as create_job,
        pytest.raises(CstarError, match=r"ucla_roms_gpu.*no GPU toolchain"),
    ):
        SlurmLauncher.adapt_step(live_step, [])

    sysmgr.toolchain.assert_called_once_with("gpu")
    create_job.assert_not_called()


@pytest.mark.usefixtures("read_yaml_intercept", "gpu_account")
def test_slurmlauncher_submits_a_gpu_step_where_the_toolchain_exists(
    wp_templates_dir: Path,
) -> None:
    live_step = _gpu_step(wp_templates_dir)
    sysmgr = mock.Mock()

    with (
        mock.patch("cstar.orchestration.launch.common.get_sysmgr", return_value=sysmgr),
        mock.patch(
            "cstar.orchestration.launch.common.create_scheduler_job"
        ) as create_job,
    ):
        SlurmLauncher.adapt_step(live_step, [])

    sysmgr.toolchain.assert_called_once_with("gpu")
    assert create_job.call_args.kwargs["gpus"] == 4


def _job_handle(pid: str) -> SlurmHandle:
    """Create the handle of a dependency submitted as SLURM job `pid`."""
    return SlurmHandle(
        pid=pid,
        name=f"step-{pid}",
        run_id="r",
        launcher_name=SlurmLauncher.name,
        status=Status.Running,
    )


@pytest.mark.parametrize(
    ("states", "kept"),
    [
        pytest.param(
            {"1": "COMPLETED", "2": "RUNNING", "3": "COMPLETED", "4": "PENDING"},
            ["2", "4"],
            id="mixed",
        ),
        pytest.param({"1": "COMPLETED", "2": "COMPLETED"}, [], id="all-completed"),
        pytest.param({"1": "RUNNING", "2": "PENDING"}, ["1", "2"], id="none-completed"),
    ],
)
async def test_prune_completed_dependencies(
    states: dict[str, str], kept: list[str]
) -> None:
    """Verify only the dependencies whose jobs SLURM reports as completed are
    dropped, and the rest are kept in their original order.
    """
    dependencies = [_job_handle(pid) for pid in states]
    batches = {
        pid: mock.Mock(status=ExecutionStatus[state]) for pid, state in states.items()
    }
    get_batches = mock.AsyncMock(return_value=batches)

    with mock.patch("cstar.orchestration.launch.slurm.get_slurm_batches", get_batches):
        remaining = await SlurmLauncher._prune_completed_dependencies(dependencies)

    get_batches.assert_awaited_once_with(list(states))
    assert [d.pid for d in remaining] == kept
    assert all(d in dependencies for d in remaining)


async def test_prune_completed_dependencies_without_dependencies() -> None:
    """Verify a step without dependencies is not looked up in SLURM."""
    get_batches = mock.AsyncMock(return_value={})

    with mock.patch("cstar.orchestration.launch.slurm.get_slurm_batches", get_batches):
        remaining = await SlurmLauncher._prune_completed_dependencies([])

    assert remaining == []
    get_batches.assert_not_awaited()


SLURM = "cstar.orchestration.launch.slurm"
"""The module the launcher looks `get_slurm_batches` up in."""

JOB = "12345"
"""The job the status tests ask about."""


def _sacct(job_id: str, state: str) -> SlurmBatch:
    """Build the batch `sacct` reports for a job in `state`, from its output."""
    output = (
        f"{job_id}  step 2026-03-05T14:43:39 2026-03-05T14:44:05 "
        f"2026-03-05T14:44:07 {state}\n"
        f"{job_id}.batch  batch 2026-03-05T14:44:05 2026-03-05T14:44:05 "
        f"2026-03-05T14:44:07 {state}\n"
    )
    return SlurmBatch(SlurmStep.many_from_sacct(output))


def _job(
    pid: str = JOB,
    *,
    status: Status = Status.Running,
    name: str = "step",
    submitted_at: datetime | None = None,
    step_dir: Path | None = None,
) -> SlurmHandle:
    """Build the handle of a SLURM job."""
    return SlurmHandle(
        pid=pid,
        name=name,
        run_id="r",
        launcher_name=SlurmLauncher.name,
        status=status,
        submitted_at=submitted_at,
        step_dir=step_dir.as_posix() if step_dir else "",
    )


@pytest.mark.parametrize(
    ("state", "expected"),
    [
        pytest.param("COMPLETED", Status.Done, id="completed"),
        pytest.param("CANCELLED by 1000", Status.Cancelled, id="cancelled"),
        pytest.param("FAILED", Status.Failed, id="failed"),
        pytest.param("TIMEOUT", Status.Cancelled, id="timeout"),
        pytest.param("DEADLINE", Status.Cancelled, id="deadline"),
    ],
)
async def test_slurmlauncher_update_status_maps_how_a_job_ended(
    state: str, expected: Status
) -> None:
    """Verify `update_status` saves the C-Star status of how SLURM says a job
    ended; a job ended for its walltime is Cancelled.
    """
    handle = _job()

    with mock.patch(
        f"{SLURM}.get_slurm_batches",
        mock.AsyncMock(return_value={JOB: _sacct(JOB, state)}),
    ):
        changed, updated = await SlurmLauncher.update_status(handle)

    assert changed
    assert updated.status is expected


async def test_slurmlauncher_keeps_the_saved_status_for_a_state_it_does_not_know(
    caplog: pytest.LogCaptureFixture,
) -> None:
    """Verify a state missing from `sacct_status_map` keeps the saved status, with
    a warning, instead of failing the whole refresh.
    """
    handle = _job(status=Status.Running)

    with (
        caplog.at_level(logging.WARNING, logger=SLURM),
        mock.patch(
            f"{SLURM}.get_slurm_batches",
            mock.AsyncMock(return_value={JOB: _sacct(JOB, "REVOKED")}),
        ),
    ):
        changed, updated = await SlurmLauncher.update_status(handle)

    assert not changed
    assert updated.status is Status.Running
    assert "does not know" in caplog.text


async def test_slurmlauncher_update_statuses_makes_one_sacct_call() -> None:
    """Verify k jobs are asked about in one `sacct`, each handle gets its own answer,
    and a handle another launcher made keeps its saved status unasked.
    """
    handles = [_job(str(n), name=f"s{n}", status=Status.Submitted) for n in (1, 2)]
    foreign = _job("9", name="other", status=Status.Running)
    foreign.launcher_name = "local"
    batches = {"1": _sacct("1", "COMPLETED"), "2": _sacct("2", "RUNNING")}
    get_batches = mock.AsyncMock(return_value=batches)

    with mock.patch(f"{SLURM}.get_slurm_batches", get_batches):
        updates = await SlurmLauncher.update_statuses([*handles, foreign])

    get_batches.assert_awaited_once_with(["1", "2"])
    assert [(c, h.status) for c, h in updates] == [
        (True, Status.Done),
        (True, Status.Running),
        (False, Status.Running),
    ]


async def test_slurmlauncher_update_statuses_of_nothing_asks_nothing() -> None:
    """Verify no handle, no `sacct`."""
    get_batches = mock.AsyncMock(return_value={})

    with mock.patch(f"{SLURM}.get_slurm_batches", get_batches):
        assert await SlurmLauncher.update_statuses([]) == []

    get_batches.assert_not_awaited()


async def test_slurmlauncher_query_status_asks_about_a_cancelled_job_until_it_ends(
    single_step: LiveStep,
) -> None:
    """Verify `query_status` asks SLURM about a handle saved as terminal: after an
    accepted `scancel` the handle reads `Cancelled` while the job is still exiting,
    and `end_attempt` polls until it has ended. A shortcut here would end that wait
    at once and let a `--clobber` clear the directory under the job.
    """
    handle = _job(status=Status.Cancelled)
    queries = _poll_doubles(
        JOB,
        [ExecutionStatus.RUNNING, ExecutionStatus.RUNNING, ExecutionStatus.CANCELLED],
    )

    with (
        mock.patch(f"{SLURM}.get_slurm_batches", queries.sacct),
        mock.patch(f"{SLURM}.get_squeue_states", queries.squeue),
        mock.patch("cstar.orchestration.launch.common._run_cmd"),
        mock.patch("cstar.orchestration.launch.common.CANCEL_POLL_DELAY", 0),
    ):
        final = await end_attempt(SlurmLauncher, single_step, handle)

    assert queries.squeue.await_count == 3
    assert final is Status.Cancelled


async def test_slurmlauncher_launch_does_not_submit_again_a_done_step_that_left_accounting(
    single_step: LiveStep, mock_run_id: str
) -> None:
    """Verify re-entering a run adopts a step saved as Done whose job `sacct` no
    longer lists: the sentinel is final, so nothing is asked and nothing is
    submitted (it used to be written back as Unsubmitted and submitted again).
    """
    await StateRepository().put_sentinel(
        SlurmHandle(
            pid=JOB,
            name=single_step.name,
            run_id=mock_run_id,
            launcher_name=SlurmLauncher.name,
            status=Status.Done,
        )
    )
    # a purged job: sacct lists nothing
    sacct = mock.AsyncMock(return_value={})

    with (
        mock.patch(f"{SLURM}.get_slurm_batches", sacct),
        mock.patch.object(SlurmLauncher, "adapt_step") as adapt_step,
    ):
        task = await SlurmLauncher.launch(single_step, [], run_uuid="")

    adapt_step.assert_not_called()
    sacct.assert_not_awaited()
    assert task.handle.pid == JOB
    assert task.handle.status is Status.Done


def _queue_manager(tmp_path: Path, *queues: str) -> mock.Mock:
    """A system manager whose SLURM scheduler lists `queues`, each allowing 48 hours."""
    mock_mgr = mock.Mock()
    mock_mgr.name = "fake-system"
    mock_mgr.environment.package_root = tmp_path
    mock_mgr.environment.settings_klass = EnvSettingsBase
    mock_mgr.scheduler = SlurmScheduler(
        queues=[FakePartition(q, "cannot-query", lambda x: "48:00:00") for q in queues],
        primary_queue_name=queues[0],
        other_scheduler_directives={},
        requires_task_distribution=False,
        documentation="fake slurm scheduduler",
        max_cpus_per_node=128,
    )
    return mock_mgr


def _step_with(single_step: LiveStep, **scheduler: t.Any) -> LiveStep:
    """`single_step` with `scheduler` as its scheduler compute overrides."""
    return LiveStep.from_step(
        single_step, update={"compute_overrides": {"scheduler": scheduler}}
    )


def test_submission_problems_default_finds_none(single_step: LiveStep) -> None:
    """Verify a launcher that does not override `submission_problems` (the local
    one) reports nothing, whatever the step asks for.
    """
    step = _step_with(single_step, queue_name="no-such-queue")

    assert LocalLauncher.submission_problems([step]) == []


def test_submission_problems_name_an_unknown_queue_and_its_source(
    monkeypatch: pytest.MonkeyPatch, tmp_path: Path, single_step: LiveStep
) -> None:
    """Verify a queue the system does not list is reported with the step, the
    value, the setting it came from and how to change it, and a listed one is not.
    """
    monkeypatch.setenv(ENV_CSTAR_SCHEDULER_QUEUE, "128cpu_256mem")
    monkeypatch.setenv(ENV_CSTAR_SCHEDULER_ACCOUNT, "acct")
    mock_mgr = _queue_manager(tmp_path, "any_cpu")

    with (
        mock.patch("cstar.execution.scheduler_job.get_sysmgr", return_value=mock_mgr),
        mock.patch(
            "cstar.orchestration.launch.common.get_sysmgr", return_value=mock_mgr
        ),
    ):
        problems = SlurmLauncher.submission_problems([single_step])
        fine = SlurmLauncher.submission_problems(
            [_step_with(single_step, queue_name="any_cpu")]
        )

    assert fine == []
    assert len(problems) == 1
    problem = problems[0]
    assert f"Step {single_step.name!r}" in problem
    assert "'fake-system'" in problem
    assert "128cpu_256mem not found in list of queues" in problem
    assert f"queue_name '128cpu_256mem' (from {ENV_CSTAR_SCHEDULER_QUEUE})" in problem
    assert "resume with that workplan" in problem


def test_submission_problems_name_a_walltime_over_the_queue_limit(
    monkeypatch: pytest.MonkeyPatch, tmp_path: Path, single_step: LiveStep
) -> None:
    """Verify a walltime over the queue's limit is reported as coming from the
    step's compute overrides when the step declares it, other steps untouched.
    """
    monkeypatch.setenv(ENV_CSTAR_SCHEDULER_QUEUE, "any_cpu")
    monkeypatch.setenv(ENV_CSTAR_SCHEDULER_ACCOUNT, "acct")
    over = _step_with(single_step, max_walltime="96:00:00")
    mock_mgr = _queue_manager(tmp_path, "any_cpu")

    with (
        mock.patch("cstar.execution.scheduler_job.get_sysmgr", return_value=mock_mgr),
        mock.patch(
            "cstar.orchestration.launch.common.get_sysmgr", return_value=mock_mgr
        ),
    ):
        problems = SlurmLauncher.submission_problems([over, single_step])

    assert len(problems) == 1
    assert "exceeds maximum walltime" in problems[0]
    assert "max_walltime '96:00:00' (from the workplan" in problems[0]


def test_submission_problems_name_the_gpu_setting_of_a_gpu_step(
    monkeypatch: pytest.MonkeyPatch, tmp_path: Path, single_step: LiveStep
) -> None:
    """Verify a GPU step's queue is attributed to the GPU queue setting."""
    monkeypatch.setenv(ENV_CSTAR_SCHEDULER_QUEUE, "any_cpu")
    monkeypatch.setenv(ENV_CSTAR_SCHEDULER_ACCOUNT, "acct")
    monkeypatch.setenv(ENV_CSTAR_SCHEDULER_GPU_QUEUE, "no-such-gpu-queue")
    gpu_step = _step_with(single_step, num_cpus=2, num_gpus=2)
    mock_mgr = _queue_manager(tmp_path, "any_cpu")

    with (
        mock.patch("cstar.execution.scheduler_job.get_sysmgr", return_value=mock_mgr),
        mock.patch(
            "cstar.orchestration.launch.common.get_sysmgr", return_value=mock_mgr
        ),
    ):
        problems = SlurmLauncher.submission_problems([gpu_step])

    assert len(problems) == 1
    assert (
        f"queue_name 'no-such-gpu-queue' (from {ENV_CSTAR_SCHEDULER_GPU_QUEUE})"
        in problems[0]
    )


def test_submission_problems_write_nothing(
    monkeypatch: pytest.MonkeyPatch, tmp_path: Path, single_step: LiveStep
) -> None:
    """Verify the check leaves the step's directory as it was, though the step
    has directives that `adapt_step` would write to a file.
    """
    monkeypatch.setenv(ENV_CSTAR_SCHEDULER_QUEUE, "any_cpu")
    monkeypatch.setenv(ENV_CSTAR_SCHEDULER_ACCOUNT, "acct")
    working = tmp_path / "work"
    step = LiveStep.from_step(
        single_step,
        update={
            "directives": {"apply-overrides": {"overrides": {}}},
            "working_dir": working,
        },
    )
    mock_mgr = _queue_manager(tmp_path, "any_cpu")

    with (
        mock.patch("cstar.execution.scheduler_job.get_sysmgr", return_value=mock_mgr),
        mock.patch(
            "cstar.orchestration.launch.common.get_sysmgr", return_value=mock_mgr
        ),
    ):
        assert SlurmLauncher.submission_problems([step]) == []
        # `adapt_step` itself does write the directives, so the check is not vacuous
        SlurmLauncher.adapt_step(step, [])

    assert any(working.rglob("*")), "adapt_step was expected to write the directives"
    for path in sorted(working.rglob("*"), reverse=True):
        path.unlink() if path.is_file() else path.rmdir()
    working.rmdir()

    with (
        mock.patch("cstar.execution.scheduler_job.get_sysmgr", return_value=mock_mgr),
        mock.patch(
            "cstar.orchestration.launch.common.get_sysmgr", return_value=mock_mgr
        ),
    ):
        assert SlurmLauncher.submission_problems([step]) == []
    assert not working.exists()


def test_setting_sources_name_cstars_default_for_an_unset_variable(
    monkeypatch: pytest.MonkeyPatch, single_step: LiveStep
) -> None:
    """Verify a walltime that no step or shell sets is attributed to C-Star's
    default for its variable, and a queue the shell sets to that variable.
    """
    monkeypatch.delenv(ENV_CSTAR_SCHEDULER_MAX_WALLTIME, raising=False)
    monkeypatch.setenv(ENV_CSTAR_SCHEDULER_QUEUE, "any_cpu")
    monkeypatch.setenv(ENV_CSTAR_SCHEDULER_ACCOUNT, "acct")

    sources = SlurmLauncher._setting_sources(single_step)

    assert (
        f"max_walltime '48:00:00' (from C-Star's default for "
        f"{ENV_CSTAR_SCHEDULER_MAX_WALLTIME})" in sources
    )
    assert f"queue_name 'any_cpu' (from {ENV_CSTAR_SCHEDULER_QUEUE})" in sources

    monkeypatch.setenv(ENV_CSTAR_SCHEDULER_MAX_WALLTIME, "05:00:00")
    assert (
        f"max_walltime '05:00:00' (from {ENV_CSTAR_SCHEDULER_MAX_WALLTIME})"
        in SlurmLauncher._setting_sources(single_step)
    )


def test_submission_problems_log_no_warnings_and_restore_logging(
    monkeypatch: pytest.MonkeyPatch, tmp_path: Path, single_step: LiveStep
) -> None:
    """Verify building the job for the check logs none of the warnings building it
    for submission logs (here, a queue whose walltime limit is unknown), and that
    warnings are logged again afterwards.
    """
    monkeypatch.setenv(ENV_CSTAR_SCHEDULER_QUEUE, "any_cpu")
    monkeypatch.setenv(ENV_CSTAR_SCHEDULER_ACCOUNT, "acct")
    mock_mgr = _queue_manager(tmp_path, "any_cpu")
    mock_mgr.scheduler.queues[0] = FakePartition(
        "any_cpu", "cannot-query", lambda x: None
    )
    records: list[logging.LogRecord] = []

    class _Keep(logging.Handler):
        def emit(self, record: logging.LogRecord) -> None:
            records.append(record)

    logger = logging.getLogger("cstar.execution.scheduler_job")
    handler = _Keep(logging.DEBUG)
    logger.addHandler(handler)
    level = logger.level
    logger.setLevel(logging.DEBUG)
    disabled = logging.root.manager.disable
    try:
        with (
            mock.patch(
                "cstar.execution.scheduler_job.get_sysmgr", return_value=mock_mgr
            ),
            mock.patch(
                "cstar.orchestration.launch.common.get_sysmgr", return_value=mock_mgr
            ),
        ):
            # the warning is real: submission's own build logs it
            SlurmLauncher.adapt_step(single_step, [])
            assert [r for r in records if r.levelno == logging.WARNING]
            records.clear()

            assert SlurmLauncher.submission_problems([single_step]) == []
            assert not [r for r in records if r.levelno >= logging.WARNING]

        assert logging.root.manager.disable == disabled
        logger.warning("after the check")
        assert [r.getMessage() for r in records] == ["after the check"]
    finally:
        logger.removeHandler(handler)
        logger.setLevel(level)


def _squeue(**states: ExecutionStatus) -> mock.AsyncMock:
    """Stand in for `get_squeue_states`, listing the jobs `states` names by id."""
    return mock.AsyncMock(
        return_value={k.removeprefix("j"): v for k, v in states.items()}
    )


def _record(outcome: str) -> StepRecord:
    """Build the record of a step that ended in `outcome` as SLURM job `JOB`."""
    return StepRecord(
        step="step",
        application="hello_world",
        blueprint=BlueprintIdentity(
            kind="Blueprint", application="hello_world", name="bp"
        ),
        outcome=outcome,
        finished_at=T0 + timedelta(hours=1),
        execution=ExecutionFacts(scheduler="slurm", job_id=JOB),
    )


async def _status(
    handle: SlurmHandle,
    *,
    squeue: mock.AsyncMock | None = None,
    sacct: dict[str, SlurmBatch] | None = None,
) -> Status:
    """Read a handle's status with `squeue` and `sacct` answering as given."""
    with (
        mock.patch(f"{SLURM}.get_squeue_states", squeue or _squeue()),
        mock.patch(
            f"{SLURM}.get_slurm_batches", mock.AsyncMock(return_value=sacct or {})
        ),
    ):
        return await SlurmLauncher.query_status(handle)


@pytest.mark.parametrize(
    ("state", "expected"),
    [
        pytest.param(ExecutionStatus.PENDING, Status.Submitted, id="pending"),
        pytest.param(ExecutionStatus.RUNNING, Status.Running, id="running"),
        pytest.param(ExecutionStatus.ENDING, Status.Ending, id="completing"),
        pytest.param(ExecutionStatus.COMPLETED, Status.Done, id="completed"),
        pytest.param(ExecutionStatus.FAILED, Status.Failed, id="failed"),
    ],
)
async def test_slurmlauncher_status_rule_1_takes_the_state_squeue_lists(
    state: ExecutionStatus, expected: Status
) -> None:
    """Verify a job `squeue` lists reads as its state there, whatever `sacct` says."""
    handle = _job(status=Status.Submitted)

    status = await _status(
        handle,
        squeue=_squeue(**{f"j{JOB}": state}),
        sacct={JOB: _sacct(JOB, "FAILED")},
    )

    assert status is expected


async def test_slurmlauncher_status_rule_1_keeps_the_saved_status_for_a_state_it_does_not_know(
    caplog: pytest.LogCaptureFixture,
) -> None:
    """Verify a state `squeue` lists that C-Star does not know keeps the saved status
    with a warning.
    """
    handle = _job(status=Status.Running)

    with caplog.at_level(logging.WARNING):
        status = await _status(
            handle, squeue=_squeue(**{f"j{JOB}": ExecutionStatus.UNKNOWN})
        )

    assert status is Status.Running
    assert "does not know" in caplog.text


@pytest.mark.parametrize("state", ["COMPLETED", "FAILED", "CANCELLED"])
async def test_slurmlauncher_status_rule_2_takes_a_terminal_row_of_sacct(
    state: str,
) -> None:
    """Verify a job `squeue` does not list but `sacct` lists as ended reads as that
    state, ahead of the step record and the saved status.
    """
    handle = _job(status=Status.Submitted)

    status = await _status(handle, sacct={JOB: _sacct(JOB, state)})

    assert status is SlurmLauncher._map_status(ExecutionStatus[state])


@pytest.mark.parametrize(
    ("outcome", "expected"),
    [("completed", Status.Done), ("failed", Status.Failed)],
)
async def test_slurmlauncher_status_rule_3_takes_the_outcome_in_the_step_record(
    tmp_path: Path, outcome: str, expected: Status
) -> None:
    """Verify a job neither command lists takes the outcome the step recorded for
    this job.
    """
    write_step_record(tmp_path, _record(outcome))
    handle = _job(status=Status.Submitted, submitted_at=T0, step_dir=tmp_path)

    assert await _status(handle) is expected


async def test_slurmlauncher_status_rule_4_keeps_a_saved_terminal_status(
    tmp_path: Path,
) -> None:
    """Verify a job neither command lists, saved in a terminal status (an accepted
    cancel), keeps it, though it is inside the grace.
    """
    handle = _job(status=Status.Cancelled, submitted_at=utc_now(), step_dir=tmp_path)

    assert await _status(handle) is Status.Cancelled


async def test_slurmlauncher_status_rule_5_takes_a_row_of_sacct_not_yet_ended() -> None:
    """Verify a job only `sacct` lists, in a state that is not terminal, reads as
    that state: `squeue` has forgotten it and `sacct` has not yet recorded its end.
    """
    handle = _job(status=Status.Submitted, submitted_at=utc_now())

    status = await _status(handle, sacct={JOB: _sacct(JOB, "RUNNING")})

    assert status is Status.Running


async def test_slurmlauncher_status_rule_5_keeps_the_saved_status_for_a_state_it_does_not_know(
    caplog: pytest.LogCaptureFixture,
) -> None:
    """Verify a state `sacct` lists that C-Star does not know keeps the saved
    status with a warning.
    """
    handle = _job(status=Status.Running)

    with caplog.at_level(logging.WARNING):
        status = await _status(handle, sacct={JOB: _sacct(JOB, "REVOKED")})

    assert status is Status.Running
    assert "does not know" in caplog.text


async def test_slurmlauncher_status_rule_5_does_not_raise_an_ended_job_to_submitted() -> (
    None
):
    """Verify a job `squeue` no longer holds, which `sacct` lists in a state C-Star
    does not know, keeps a saved `Unsubmitted`: the job has ended and its `sacct`
    row will not change, so reading it as submitted would keep it in progress for
    good.
    """
    handle = _job(status=Status.Unsubmitted)

    status = await _status(handle, sacct={JOB: _sacct(JOB, "REVOKED")})

    assert status is Status.Unsubmitted


def _squeue_fails() -> mock.AsyncMock:
    """Stand in for a `get_squeue_states` that cannot reach the controller."""
    return mock.AsyncMock(side_effect=RuntimeError("Socket timed out"))


@pytest.mark.parametrize(
    ("saved", "expected"),
    [
        pytest.param(Status.Unsubmitted, Status.Submitted, id="sentinel"),
        pytest.param(Status.Submitted, Status.Submitted, id="submitted"),
        pytest.param(Status.Running, Status.Running, id="running"),
    ],
)
async def test_slurmlauncher_status_rule_6_keeps_the_saved_status_while_squeue_is_down(
    saved: Status, expected: Status
) -> None:
    """Verify a job `sacct` does not list, submitted inside
    `SLURM_UNKNOWN_JOB_GRACE`, keeps its saved status, at least `Submitted`, when
    `squeue` could not be asked.
    """
    handle = _job(status=saved, submitted_at=utc_now() - timedelta(minutes=1))

    assert await _status(handle, squeue=_squeue_fails()) is expected


async def test_slurmlauncher_status_rule_6_ends_with_the_grace() -> None:
    """Verify a job `sacct` does not list, submitted 2 h ago, reads `Unsubmitted`
    when `squeue` could not be asked.
    """
    handle = _job(status=Status.Submitted, submitted_at=utc_now() - timedelta(hours=2))

    assert await _status(handle, squeue=_squeue_fails()) is Status.Unsubmitted


async def test_slurmlauncher_status_has_no_grace_when_squeue_answered() -> None:
    """Verify a job `squeue` answered about and does not list, submitted a minute
    ago, with nothing in `sacct` or a record, reads `Unsubmitted`: the controller no
    longer holds it, so it has ended.
    """
    handle = _job(
        status=Status.Submitted, submitted_at=utc_now() - timedelta(minutes=1)
    )

    assert await _status(handle) is Status.Unsubmitted


async def test_slurmlauncher_launch_submits_again_a_job_squeue_does_not_hold(
    wp_templates_dir: Path, mock_run_id: str
) -> None:
    """Verify a prior handle saved Submitted a minute ago, which `squeue` answers
    does not list and `sacct` lists nothing for, is not adopted: it has ended
    without a trace, so the step is submitted.
    """
    live_step = LiveStep.from_step(
        deserialize(wp_templates_dir / "single_step.yaml", Workplan).steps[0]
    )
    await StateRepository().put_sentinel(
        SlurmHandle(
            pid=JOB,
            name=live_step.name,
            run_id=mock_run_id,
            launcher_name=SlurmLauncher.name,
            status=Status.Submitted,
            submitted_at=utc_now() - timedelta(minutes=1),
        )
    )

    with (
        mock.patch(f"{SLURM}.get_squeue_states", _squeue()),
        mock.patch(f"{SLURM}.get_slurm_batches", mock.AsyncMock(return_value={})),
        mock.patch.object(SlurmLauncher, "adapt_step") as adapt_step,
        mock.patch.object(SlurmLauncher, "POST_SUBMIT_DELAY", 0),
    ):
        adapt_step.return_value = mock.MagicMock(submit=mock.Mock(return_value=4242))
        await SlurmLauncher.launch(live_step, [], run_uuid="")

    adapt_step.assert_called_once()


@pytest.mark.parametrize(
    ("age", "adopted"),
    [(timedelta(minutes=1), True), (timedelta(hours=2), False)],
    ids=["inside-the-grace", "past-the-grace"],
)
async def test_slurmlauncher_launch_while_squeue_is_down_adopts_a_new_job(
    wp_templates_dir: Path, mock_run_id: str, age: timedelta, adopted: bool
) -> None:
    """Verify, when `squeue` cannot be asked and `sacct` lists nothing, a prior
    handle submitted a minute ago is adopted, and one submitted 2 h ago is not.
    """
    live_step = LiveStep.from_step(
        deserialize(wp_templates_dir / "single_step.yaml", Workplan).steps[0]
    )
    await StateRepository().put_sentinel(
        SlurmHandle(
            pid=JOB,
            name=live_step.name,
            run_id=mock_run_id,
            launcher_name=SlurmLauncher.name,
            status=Status.Submitted,
            submitted_at=utc_now() - age,
        )
    )

    with (
        mock.patch(f"{SLURM}.get_squeue_states", _squeue_fails()),
        mock.patch(f"{SLURM}.get_slurm_batches", mock.AsyncMock(return_value={})),
        mock.patch.object(SlurmLauncher, "adapt_step") as adapt_step,
        mock.patch.object(SlurmLauncher, "POST_SUBMIT_DELAY", 0),
    ):
        adapt_step.return_value = mock.MagicMock(submit=mock.Mock(return_value=4242))
        await SlurmLauncher.launch(live_step, [], run_uuid="")

    assert adapt_step.called is not adopted


async def test_slurmlauncher_status_rule_4_keeps_a_saved_terminal_status_when_squeue_answered() -> (
    None
):
    """Verify a job `squeue` answered about and does not list, saved Cancelled,
    with nothing in `sacct` or a record, stays `Cancelled`.
    """
    handle = _job(status=Status.Cancelled, submitted_at=utc_now())

    assert await _status(handle) is Status.Cancelled


async def test_slurmlauncher_status_rule_2_beats_the_record_and_the_saved_status(
    tmp_path: Path,
) -> None:
    """Verify a terminal row of `sacct` (`TIMEOUT`) outranks a step record saying
    completed and a saved `Done` of another kind.
    """
    write_step_record(tmp_path, _record("completed"))
    handle = _job(status=Status.Submitted, submitted_at=T0, step_dir=tmp_path)

    status = await _status(handle, sacct={JOB: _sacct(JOB, "TIMEOUT")})

    assert status is Status.Cancelled


async def test_slurmlauncher_status_rule_1_reads_an_unmapped_state_as_submitted(
    caplog: pytest.LogCaptureFixture,
) -> None:
    """Verify a state `squeue` lists that `sacct_status_map` lacks reads
    `Submitted` for a handle saved `Unsubmitted`, with a warning: the controller
    holds the job, so it was submitted.
    """
    handle = _job(status=Status.Unsubmitted)

    with caplog.at_level(logging.WARNING):
        status = await _status(
            handle, squeue=_squeue(**{f"j{JOB}": ExecutionStatus.UNKNOWN})
        )

    assert status is Status.Submitted
    assert "does not know" in caplog.text


async def test_slurmlauncher_status_matches_a_pid_with_a_suffix_to_its_squeue_row() -> (
    None
):
    """Verify a handle pid `12345.batch` takes the state of the squeue row `12345`."""
    handle = _job(f"{JOB}.batch", status=Status.Submitted)

    status = await _status(
        handle, squeue=_squeue(**{f"j{JOB}": ExecutionStatus.RUNNING})
    )

    assert status is Status.Running


@pytest.mark.usefixtures("instant_cancel")
async def test_end_attempt_waits_for_a_completing_job_whose_cancel_is_refused(
    single_step: LiveStep,
) -> None:
    """Verify an attempt `squeue` lists as `COMPLETING`, whose `scancel` is refused,
    is waited for, not refused, and its final status is returned.
    """
    handle = _job(status=Status.Running)
    queries = _poll_doubles(
        JOB,
        [ExecutionStatus.ENDING, ExecutionStatus.ENDING, ExecutionStatus.COMPLETED],
    )

    with (
        mock.patch(f"{SLURM}.get_slurm_batches", queries.sacct),
        mock.patch(f"{SLURM}.get_squeue_states", queries.squeue),
        mock.patch(
            "cstar.orchestration.launch.common._run_cmd",
            side_effect=RuntimeError("Job is already completing"),
        ),
        mock.patch("cstar.orchestration.launch.common.CANCEL_POLL_DELAY", 0),
        mock.patch("cstar.orchestration.launch.common.CANCEL_TIMEOUT", 60),
    ):
        final = await end_attempt(SlurmLauncher, single_step, handle)

    assert final is Status.Done
    assert queries.squeue.await_count == 3


async def test_end_attempt_returns_cancelled_when_squeue_reports_the_cancelled_job(
    single_step: LiveStep,
) -> None:
    """Verify an accepted cancel, then `squeue` listing the job `CANCELLED` (it is
    held for `MinJobAge` after it ends), returns `Cancelled`.
    """
    handle = _job(status=Status.Running)
    squeue = _squeue(**{f"j{JOB}": ExecutionStatus.CANCELLED})

    with (
        mock.patch(f"{SLURM}.get_squeue_states", squeue),
        mock.patch(f"{SLURM}.get_slurm_batches", mock.AsyncMock(return_value={})),
        mock.patch("cstar.orchestration.launch.common._run_cmd"),
    ):
        final = await end_attempt(SlurmLauncher, single_step, handle)

    assert final is Status.Cancelled


async def test_slurmlauncher_reads_a_queued_job_before_sacct_lists_it() -> None:
    """Verify a queued job `squeue` lists as pending while `sacct` lists nothing
    reads `Submitted`, not `Unsubmitted`.
    """
    handle = _job(status=Status.Unsubmitted, submitted_at=T0)

    status = await _status(
        handle, squeue=_squeue(**{f"j{JOB}": ExecutionStatus.PENDING}), sacct={}
    )

    assert status is Status.Submitted


async def test_slurmlauncher_launch_adopts_a_prior_job_inside_the_sacct_lag(
    wp_templates_dir: Path,
    mock_run_id: str,
) -> None:
    """Verify a prior handle saved Submitted whose job `squeue` lists as pending,
    while `sacct` lists nothing, is adopted and the step is not submitted again.
    """
    live_step = LiveStep.from_step(
        deserialize(wp_templates_dir / "single_step.yaml", Workplan).steps[0]
    )
    await StateRepository().put_sentinel(
        SlurmHandle(
            pid=JOB,
            name=live_step.name,
            run_id=mock_run_id,
            launcher_name=SlurmLauncher.name,
            status=Status.Submitted,
            submitted_at=T0,
        )
    )

    with (
        mock.patch(
            f"{SLURM}.get_squeue_states",
            _squeue(**{f"j{JOB}": ExecutionStatus.PENDING}),
        ),
        mock.patch(f"{SLURM}.get_slurm_batches", mock.AsyncMock(return_value={})),
        mock.patch.object(SlurmLauncher, "adapt_step") as adapt_step,
    ):
        task = await SlurmLauncher.launch(live_step, [], run_uuid="")

    adapt_step.assert_not_called()
    assert task.handle.pid == JOB
    assert task.handle.status is Status.Submitted


async def test_prune_completed_dependencies_prunes_a_job_squeue_lists_completed() -> (
    None
):
    """Verify a dependency `squeue` still lists as completed is pruned though
    `sacct` does not list it yet.
    """
    done, queued = _job_handle("1"), _job_handle("2")

    with (
        mock.patch(
            f"{SLURM}.get_squeue_states",
            _squeue(j1=ExecutionStatus.COMPLETED, j2=ExecutionStatus.PENDING),
        ),
        mock.patch(
            f"{SLURM}.get_slurm_batches", mock.AsyncMock(return_value={})
        ) as sacct,
    ):
        remaining = await SlurmLauncher._prune_completed_dependencies([done, queued])

    assert remaining == [queued]
    sacct.assert_not_awaited()


async def test_prune_completed_dependencies_prunes_a_job_whose_record_says_completed(
    tmp_path: Path,
) -> None:
    """Verify a dependency neither `squeue` nor `sacct` lists, whose step record
    says it completed, is pruned: `afterok` on a purged job is refused.
    """
    write_step_record(tmp_path, _record("completed"))
    done = _job(JOB, status=Status.Submitted, submitted_at=T0, step_dir=tmp_path)

    remaining = await _prune([done])

    assert remaining == []


async def _prune(dependencies: list[SlurmHandle]) -> list[SlurmHandle]:
    """Prune `dependencies` with `squeue` and `sacct` listing nothing."""
    with (
        mock.patch(f"{SLURM}.get_squeue_states", _squeue()),
        mock.patch(f"{SLURM}.get_slurm_batches", mock.AsyncMock(return_value={})),
    ):
        return await SlurmLauncher._prune_completed_dependencies(dependencies)


async def test_slurmlauncher_update_statuses_asks_sacct_only_about_unlisted_jobs() -> (
    None
):
    """Verify one `squeue` call covers every job and `sacct` is asked, once, only
    about the jobs `squeue` did not list.
    """
    handles = [_job(str(n), name=f"s{n}", status=Status.Submitted) for n in (1, 2, 3)]
    squeue = _squeue(j1=ExecutionStatus.RUNNING)
    sacct = mock.AsyncMock(
        return_value={"2": _sacct("2", "COMPLETED"), "3": _sacct("3", "FAILED")}
    )

    with (
        mock.patch(f"{SLURM}.get_squeue_states", squeue),
        mock.patch(f"{SLURM}.get_slurm_batches", sacct),
    ):
        updates = await SlurmLauncher.update_statuses(handles)

    squeue.assert_awaited_once_with(["1", "2", "3"])
    sacct.assert_awaited_once_with(["2", "3"])
    assert [h.status for _, h in updates] == [
        Status.Running,
        Status.Done,
        Status.Failed,
    ]


async def test_slurmlauncher_update_statuses_skips_sacct_when_squeue_lists_every_job() -> (
    None
):
    """Verify no `sacct` call is made when `squeue` lists every job."""
    handles = [_job(str(n), name=f"s{n}", status=Status.Submitted) for n in (1, 2)]
    squeue = _squeue(j1=ExecutionStatus.RUNNING, j2=ExecutionStatus.PENDING)
    sacct = mock.AsyncMock(return_value={})

    with (
        mock.patch(f"{SLURM}.get_squeue_states", squeue),
        mock.patch(f"{SLURM}.get_slurm_batches", sacct),
    ):
        await SlurmLauncher.update_statuses(handles)

    squeue.assert_awaited_once()
    sacct.assert_not_awaited()


async def test_slurmlauncher_status_falls_back_to_sacct_when_squeue_fails(
    caplog: pytest.LogCaptureFixture,
) -> None:
    """Verify a failed `squeue` logs a warning and the jobs are read from `sacct`
    alone: all of them asked about, and a job it does not list `Unsubmitted`.
    """
    handles = [_job(str(n), name=f"s{n}", status=Status.Submitted) for n in (1, 2)]
    squeue = mock.AsyncMock(side_effect=RuntimeError("Socket timed out"))
    sacct = mock.AsyncMock(return_value={"1": _sacct("1", "RUNNING")})

    with (
        caplog.at_level(logging.WARNING),
        mock.patch(f"{SLURM}.get_squeue_states", squeue),
        mock.patch(f"{SLURM}.get_slurm_batches", sacct),
    ):
        updates = await SlurmLauncher.update_statuses(handles)

    sacct.assert_awaited_once_with(["1", "2"])
    assert [h.status for _, h in updates] == [Status.Running, Status.Unsubmitted]
    assert "squeue failed" in caplog.text
    assert "sacct alone" in caplog.text


# captured on Anvil 2026-12-16 with C-Star's own sacct command: task 2 of array
# 22799753 running, task 1 requeued and pending
ARRAY_SACCT = """\
          22799753_2   e11  2026-12-16T11:56:19  2026-12-16T12:23:43  Unknown  RUNNING
    22799753_2.batch batch  2026-12-16T12:23:43  2026-12-16T12:23:43  Unknown  RUNNING
   22799753_2.extern extern  2026-12-16T12:23:43  2026-12-16T12:23:43  Unknown  RUNNING
          22799753_1   e11  2026-12-16T12:18:00  Unknown  Unknown  PENDING
"""


def _array_handle(pid: str) -> SlurmHandle:
    return SlurmHandle(
        pid=pid,
        name="e11",
        run_id="",
        launcher_name=SlurmLauncher.name,
        status=Status.Submitted,
    )


@pytest.mark.parametrize(
    ("pid", "expected"),
    [("22799753_2", Status.Running), ("22799753_1", Status.Submitted)],
)
async def test_slurmlauncher_reads_an_array_task_from_squeue(
    pid: str, expected: Status
) -> None:
    """Verify a handle holding `<array>_<k>` is found in the `squeue -r` rows, which
    list each task of an array under that id.
    """
    listing = "22799753_2 RUNNING\n22799753_1 PENDING\n"
    with mock.patch("cstar.execution.scheduler_job._run_squeue", return_value=listing):
        assert await SlurmLauncher.query_status(_array_handle(pid)) is expected


@pytest.mark.parametrize(
    ("pid", "expected"),
    [("22799753_2", Status.Running), ("22799753_1", Status.Submitted)],
)
async def test_slurmlauncher_reads_an_array_task_from_sacct(
    pid: str, expected: Status
) -> None:
    """Verify, when `squeue` lists nothing, a handle holding `<array>_<k>` is read
    from the `sacct` rows of its task, whose `.batch` and `.extern` steps fold into it.
    """
    with mock.patch("cstar.execution.scheduler_job._run_cmd", return_value=ARRAY_SACCT):
        assert await SlurmLauncher.query_status(_array_handle(pid)) is expected


@pytest.mark.parametrize(
    ("job_id", "expected"),
    [("12345", "scancel 12345"), ("123_[5-9]", "scancel '123_[5-9]'")],
    ids=["plain", "array-range"],
)
def test_slurmlauncher_cancel_command_quotes_the_id(job_id: str, expected: str) -> None:
    """Verify a plain id is unchanged and an array range is quoted against the shell."""
    assert SlurmLauncher.cancel_command(job_id) == expected


# --- launching a chain as one job array ---------------------------------------

ARRAY_JOB = 4242
"""The id the fake `sbatch` gives the array."""


def _chain_steps(
    single_step: LiveStep, *walltimes: str, **overrides: t.Any
) -> list[LiveStep]:
    """Build a chain of `seg-1`, `seg-2`, ... each depending on the one before."""
    steps: list[LiveStep] = []
    for i, walltime in enumerate(walltimes, start=1):
        steps.append(
            LiveStep.from_step(
                single_step,
                update={
                    "name": f"seg-{i}",
                    "depends_on": [f"seg-{i - 1}"] if i > 1 else [],
                    "compute_overrides": {
                        "scheduler": {
                            # an empty walltime is left unset: the queue's maximum
                            **({"max_walltime": walltime} if walltime else {}),
                            "chain_submission": "array",
                            "queue_name": "fake-q",
                        }
                    },
                    **overrides,
                },
            )
        )
    return steps


async def _save_prior(
    step: LiveStep, run_id: str, status: Status, pid: str, **fields: t.Any
) -> SlurmHandle:
    handle = SlurmHandle(
        pid=pid,
        name=step.name,
        run_id=run_id,
        launcher_name=SlurmLauncher.name,
        status=status,
        step_dir=step.working_dir.as_posix(),
        **fields,
    )
    await StateRepository().put_sentinel(handle)
    return handle


@contextlib.contextmanager
def _sbatch(tmp_path: Path) -> t.Iterator[mock.Mock]:
    """Run launches against a SLURM system whose `sbatch` makes array `ARRAY_JOB`."""
    sbatch = mock.Mock(return_value=f"Submitted batch job {ARRAY_JOB}")
    sbatch.scontrol = mock.Mock(return_value="")  # the time-limit updates
    with (
        mock.patch(
            "cstar.execution.scheduler_job.get_sysmgr",
            mock.Mock(return_value=_queue_manager(tmp_path, "fake-q")),
        ),
        mock.patch("cstar.execution.scheduler_job._run_cmd", sbatch),
        mock.patch(f"{SLURM}._run_cmd", sbatch.scontrol),
        mock.patch(f"{SLURM}.get_slurm_batches", mock.AsyncMock(return_value={})),
        mock.patch.object(SlurmLauncher, "POST_SUBMIT_DELAY", 0),
    ):
        yield sbatch


GUARD = '--after-job "${SLURM_ARRAY_JOB_ID}_$((SLURM_ARRAY_TASK_ID-1))"'


@pytest.mark.usefixtures("read_yaml_intercept")
async def test_launch_chain_submits_a_fresh_chain_as_one_array(
    single_step: LiveStep, mock_run_id: str, tmp_path: Path
) -> None:
    """Verify a fresh chain is one `sbatch` of `array.sh`, `1-3%1`, that runs each
    segment's own script, appending to its log, and the later segments get the
    guard flags with the shell text unexpanded; the walltime is the largest.
    """
    steps = _chain_steps(single_step, "01:00:00", "03:00:00", "02:00:00")

    with _sbatch(tmp_path) as sbatch:
        tasks = await SlurmLauncher.launch_chain(steps, [], run_uuid="")

    sbatch.assert_called_once()
    array_sh = steps[0].working_dir / "array.sh"
    assert sbatch.call_args.args[0] == f"sbatch {array_sh}"
    script = array_sh.read_text()
    assert "#SBATCH --array=1-3%1" in script
    assert "#SBATCH --requeue" in script
    assert "#SBATCH --open-mode=append" in script
    assert f"#SBATCH --output={steps[0].working_dir}/logs/array-%A_%a.out" in script
    assert "#SBATCH --job-name=seg-1" in script
    assert "#SBATCH --time=03:00:00" in script
    for k, step in enumerate(steps, start=1):
        assert f"\n{k})\n" in script
        assert f"bash {step.script_path} >> {step.log_path} 2>&1" in script
        assert f">> {step.log_path}\n" in script  # the pointer to SLURM's own file

    scripts = [s.script_path.read_text() for s in steps]
    assert GUARD not in scripts[0]
    assert all(GUARD in s for s in scripts[1:])
    assert f"--after-step-dir {steps[0].working_dir}" in scripts[1]
    assert f"--after-step-dir {steps[1].working_dir}" in scripts[2]
    assert all("--after-job" not in s for s in scripts[:1])

    assert [x.handle.pid for x in tasks] == [f"{ARRAY_JOB}_{k}" for k in (1, 2, 3)]
    assert [x.step.name for x in tasks] == [s.name for s in steps]
    assert len({x.handle.submitted_at for x in tasks}) == 1
    assert {x.handle.step_dir for x in tasks} == {
        s.working_dir.as_posix() for s in steps
    }
    assert all(x.handle.launcher_name == SlurmLauncher.name for x in tasks)


@pytest.mark.usefixtures("read_yaml_intercept")
async def test_launch_chain_resumes_after_a_done_segment(
    single_step: LiveStep, mock_run_id: str, tmp_path: Path
) -> None:
    """Verify a resume with segment 1 Done and 2 Failed reuses 1, submits `2-3%1`
    keeping the task numbers, resumes 2 without a guard, and guards 3.
    """
    steps = _chain_steps(single_step, "01:00:00", "01:00:00", "01:00:00")
    steps[1].workflow_overrides["resume"] = True
    done = await _save_prior(steps[0], mock_run_id, Status.Done, "777_1")
    await _save_prior(steps[1], mock_run_id, Status.Failed, "777_2")

    with _sbatch(tmp_path) as sbatch:
        tasks = await SlurmLauncher.launch_chain(steps, [], run_uuid="")

    sbatch.assert_called_once()
    assert "#SBATCH --array=2-3%1" in (steps[1].working_dir / "array.sh").read_text()
    assert tasks[0].handle.pid == done.pid
    assert tasks[0].status is Status.Done
    assert [x.handle.pid for x in tasks[1:]] == [f"{ARRAY_JOB}_2", f"{ARRAY_JOB}_3"]
    assert "--after-job" not in steps[1].script_path.read_text()
    assert GUARD in steps[2].script_path.read_text()
    assert "--resume" in steps[1].script_path.read_text()
    # the Done predecessor is no `afterok` of the array
    assert "--dependency" not in sbatch.call_args.args[0]


@pytest.mark.parametrize("status", [Status.Running, Status.Submitted, Status.Ending])
@pytest.mark.usefixtures("read_yaml_intercept")
async def test_launch_chain_refuses_a_segment_in_flight(
    single_step: LiveStep, mock_run_id: str, tmp_path: Path, status: Status
) -> None:
    """Verify a segment still queued or running stops the launch before any `sbatch`."""
    steps = _chain_steps(single_step, "01:00:00", "01:00:00")
    await _save_prior(steps[1], mock_run_id, status, "777_2")

    with (
        _sbatch(tmp_path) as sbatch,
        mock.patch.object(
            SlurmLauncher, "query_status", mock.AsyncMock(return_value=status)
        ),
        pytest.raises(CstarExpectationFailed, match="seg-2.*seg-1.*cstar run cancel"),
    ):
        await SlurmLauncher.launch_chain(steps, [], run_uuid="")

    sbatch.assert_not_called()


@pytest.mark.usefixtures("read_yaml_intercept")
async def test_launch_chain_refuses_a_done_segment_behind_one_that_reruns(
    single_step: LiveStep, mock_run_id: str, tmp_path: Path
) -> None:
    """Verify a Done segment after a Failed one is never rerun by itself."""
    steps = _chain_steps(single_step, "01:00:00", "01:00:00", "01:00:00")
    await _save_prior(steps[0], mock_run_id, Status.Failed, "777_1")
    await _save_prior(steps[1], mock_run_id, Status.Done, "777_2")

    with (
        _sbatch(tmp_path) as sbatch,
        pytest.raises(CstarExpectationFailed, match=f"seg-2.*{ARG_CLOBBER}"),
    ):
        await SlurmLauncher.launch_chain(steps, [], run_uuid="")

    sbatch.assert_not_called()
    assert not steps[0].script_path.exists()


@pytest.mark.usefixtures("read_yaml_intercept")
async def test_launch_chain_head_dependency_is_afterok_on_the_array(
    single_step: LiveStep, mock_run_id: str, tmp_path: Path
) -> None:
    """Verify the head's external dependency becomes the array's `afterok`."""
    steps = _chain_steps(single_step, "01:00:00", "01:00:00")
    forge = SlurmHandle(
        pid="555", name="forge", run_id=mock_run_id, launcher_name=SlurmLauncher.name
    )

    with _sbatch(tmp_path) as sbatch:
        await SlurmLauncher.launch_chain(steps, [forge], run_uuid="")

    assert (
        sbatch.call_args.args[0]
        == f"sbatch --dependency=afterok:555 --kill-on-invalid-dep=yes "
        f"{steps[0].working_dir / 'array.sh'}"
    )


@pytest.mark.usefixtures("read_yaml_intercept")
async def test_launch_without_the_chain_setting_is_a_plain_job(
    single_step: LiveStep, mock_run_id: str, tmp_path: Path
) -> None:
    """Verify `launch` still submits one plain job: no array directives, no guard."""
    step = _step_with(single_step, queue_name="fake-q", max_walltime="01:00:00")

    with _sbatch(tmp_path) as sbatch:
        task = await SlurmLauncher.launch(step, [], run_uuid="")

    sbatch.assert_called_once()
    assert sbatch.call_args.args[0] == f"sbatch {step.script_path}"
    script = step.script_path.read_text()
    assert "--array" not in script
    assert "--requeue" not in script
    assert "--after-job" not in script
    assert task.handle.pid == str(ARRAY_JOB)


@pytest.mark.parametrize(
    ("walltimes", "expected"),
    [
        (["01:00:00", "03:00:00", "02:00:00"], "03:00:00"),
        (["01:00:00", "", "02:00:00"], ""),
        (["", ""], ""),
    ],
)
def test_longest_walltime_is_empty_when_any_member_asks_for_the_queue_maximum(
    walltimes: list[str], expected: str
) -> None:
    """Verify an empty walltime (the queue's maximum) wins over any set one."""
    assert _longest_walltime(walltimes) == expected


@pytest.mark.usefixtures("read_yaml_intercept")
async def test_launch_chain_of_all_done_segments_submits_nothing(
    single_step: LiveStep, mock_run_id: str, tmp_path: Path
) -> None:
    """Verify a chain whose segments all finished returns their prior handles."""
    steps = _chain_steps(single_step, "01:00:00", "01:00:00", "01:00:00")
    for k, step in enumerate(steps, start=1):
        await _save_prior(step, mock_run_id, Status.Done, f"777_{k}")

    with _sbatch(tmp_path) as sbatch:
        tasks = await SlurmLauncher.launch_chain(steps, [], run_uuid="")

    sbatch.assert_not_called()
    assert [x.handle.pid for x in tasks] == ["777_1", "777_2", "777_3"]
    assert [x.step.name for x in tasks] == [s.name for s in steps]
    assert all(x.status is Status.Done for x in tasks)


@pytest.mark.parametrize(
    ("completed", "expected"),
    [
        (set(), "sbatch --dependency=afterok:777_1 --kill-on-invalid-dep=yes "),
        ({"777_1"}, "sbatch "),
    ],
    ids=["reused-not-yet-pruned", "reused-completed-is-pruned"],
)
@pytest.mark.usefixtures("read_yaml_intercept")
async def test_launch_chain_tail_waits_on_the_last_reused_segment_not_the_head_deps(
    single_step: LiveStep,
    mock_run_id: str,
    tmp_path: Path,
    completed: set[str],
    expected: str,
) -> None:
    """Verify the tail's array waits on the last reused handle (dropped when it
    completed), and not on what the reused head waited on.
    """
    steps = _chain_steps(single_step, "01:00:00", "01:00:00")
    forge = SlurmHandle(
        pid="555", name="forge", run_id=mock_run_id, launcher_name=SlurmLauncher.name
    )
    await _save_prior(steps[0], mock_run_id, Status.Done, "777_1")
    await _save_prior(steps[1], mock_run_id, Status.Failed, "777_2")

    with (
        _sbatch(tmp_path) as sbatch,
        mock.patch.object(
            SlurmLauncher, "_completed_job_ids", mock.AsyncMock(return_value=completed)
        ),
    ):
        await SlurmLauncher.launch_chain(steps, [forge], run_uuid="")

    assert sbatch.call_args.args[0] == f"{expected}{steps[1].working_dir / 'array.sh'}"


@pytest.mark.usefixtures("read_yaml_intercept")
async def test_launch_chain_resolves_the_prior_attempts_of_later_segments(
    single_step: LiveStep, mock_run_id: str, tmp_path: Path
) -> None:
    """Verify a later segment that failed before is resolved like the first one:
    it is rerun with the override a failed prior attempt gets.
    """
    steps = _chain_steps(single_step, "01:00:00", "01:00:00", "01:00:00")
    await _save_prior(steps[0], mock_run_id, Status.Failed, "777_1")
    await _save_prior(steps[1], mock_run_id, Status.Failed, "777_2")

    with _sbatch(tmp_path):
        await SlurmLauncher.launch_chain(steps, [], run_uuid="")

    assert ARG_CLOBBER in steps[0].script_path.read_text()
    assert ARG_CLOBBER in steps[1].script_path.read_text()
    assert ARG_CLOBBER not in steps[2].script_path.read_text()


def _update_ids(sbatch: mock.Mock) -> list[str]:
    """Return the commands the launch sent to `scontrol`."""
    return [c.args[0] for c in sbatch.scontrol.call_args_list]


@pytest.mark.usefixtures("read_yaml_intercept")
async def test_launch_chain_lowers_shorter_segments_to_their_own_walltime(
    single_step: LiveStep, mock_run_id: str, tmp_path: Path
) -> None:
    """Verify the array takes the longest walltime, and each shorter task that is
    not adjacent to another with the same walltime gets its own command.
    """
    steps = _chain_steps(single_step, "04:00:00", "06:00:00", "04:00:00")

    with _sbatch(tmp_path) as sbatch:
        await SlurmLauncher.launch_chain(steps, [], run_uuid="")

    assert "#SBATCH --time=06:00:00" in (steps[0].working_dir / "array.sh").read_text()
    assert _update_ids(sbatch) == [
        f"scontrol update JobId={ARRAY_JOB}_1 TimeLimit=04:00:00",
        f"scontrol update JobId={ARRAY_JOB}_3 TimeLimit=04:00:00",
    ]
    assert all(c.kwargs["raise_on_error"] for c in sbatch.scontrol.call_args_list)


@pytest.mark.usefixtures("read_yaml_intercept")
async def test_launch_chain_groups_consecutive_equal_walltimes_in_a_range(
    single_step: LiveStep, mock_run_id: str, tmp_path: Path
) -> None:
    """Verify consecutive tasks with one walltime are one quoted range command."""
    steps = _chain_steps(single_step, "02:00:00", "02:00:00", "06:00:00")

    with _sbatch(tmp_path) as sbatch:
        await SlurmLauncher.launch_chain(steps, [], run_uuid="")

    assert _update_ids(sbatch) == [
        f"scontrol update JobId='{ARRAY_JOB}_[1-2]' TimeLimit=02:00:00"
    ]


@pytest.mark.usefixtures("read_yaml_intercept")
async def test_launch_chain_of_equal_walltimes_lowers_nothing(
    single_step: LiveStep, mock_run_id: str, tmp_path: Path
) -> None:
    """Verify no `scontrol` command is run when no segment is shorter."""
    steps = _chain_steps(single_step, "03:00:00", "03:00:00", "03:00:00")

    with _sbatch(tmp_path) as sbatch:
        await SlurmLauncher.launch_chain(steps, [], run_uuid="")

    sbatch.scontrol.assert_not_called()


@pytest.mark.usefixtures("read_yaml_intercept")
async def test_launch_chain_with_a_queue_maximum_segment_lowers_the_others(
    single_step: LiveStep, mock_run_id: str, tmp_path: Path
) -> None:
    """Verify an empty walltime makes the array ask for the queue's maximum, the
    other segments are lowered to their own, and the empty one is left alone.
    """
    steps = _chain_steps(single_step, "02:00:00", "", "03:00:00")

    with _sbatch(tmp_path) as sbatch:
        await SlurmLauncher.launch_chain(steps, [], run_uuid="")

    # the fake queue's maximum
    assert "#SBATCH --time=48:00:00" in (steps[0].working_dir / "array.sh").read_text()
    assert _update_ids(sbatch) == [
        f"scontrol update JobId={ARRAY_JOB}_1 TimeLimit=02:00:00",
        f"scontrol update JobId={ARRAY_JOB}_3 TimeLimit=03:00:00",
    ]


@pytest.mark.usefixtures("read_yaml_intercept")
@pytest.mark.parametrize(
    ("walltimes", "expected"),
    [
        (("", "12:00:00"), [f"scontrol update JobId={ARRAY_JOB}_2 TimeLimit=12:00:00"]),
    ],
)
async def test_launch_chain_compares_with_the_walltime_the_array_got(
    single_step: LiveStep,
    mock_run_id: str,
    tmp_path: Path,
    walltimes: tuple[str, ...],
    expected: list[str],
) -> None:
    """Verify a task is compared with the walltime the array got (the queue's
    maximum when a segment is empty).
    """
    steps = _chain_steps(single_step, *walltimes)

    with _sbatch(tmp_path) as sbatch:
        await SlurmLauncher.launch_chain(steps, [], run_uuid="")

    assert _update_ids(sbatch) == expected


@pytest.mark.usefixtures("read_yaml_intercept")
async def test_launch_chain_goes_on_when_lowering_a_time_limit_fails(
    single_step: LiveStep,
    mock_run_id: str,
    tmp_path: Path,
    caplog: pytest.LogCaptureFixture,
) -> None:
    """Verify a failed `scontrol` only warns: every task is still returned."""
    steps = _chain_steps(single_step, "01:00:00", "03:00:00")

    with _sbatch(tmp_path) as sbatch:
        sbatch.scontrol.side_effect = RuntimeError("scontrol: invalid")
        with caplog.at_level(logging.WARNING):
            tasks = await SlurmLauncher.launch_chain(steps, [], run_uuid="")

    assert [x.handle.pid for x in tasks] == [f"{ARRAY_JOB}_1", f"{ARRAY_JOB}_2"]
    warnings = [r.getMessage() for r in caplog.records if r.levelname == "WARNING"]
    assert any(
        f"{ARRAY_JOB}_1" in w and "keep the array's longer limit" in w for w in warnings
    )


@pytest.mark.usefixtures("read_yaml_intercept")
async def test_launch_chain_lowers_a_resumed_tail_by_segment_number(
    single_step: LiveStep, mock_run_id: str, tmp_path: Path
) -> None:
    """Verify a tail numbered from 2 updates `<array>_2` and `<array>_3`."""
    steps = _chain_steps(single_step, "01:00:00", "01:00:00", "03:00:00")
    steps[1].workflow_overrides["resume"] = True
    await _save_prior(steps[0], mock_run_id, Status.Done, "777_1")
    await _save_prior(steps[1], mock_run_id, Status.Failed, "777_2")

    with _sbatch(tmp_path) as sbatch:
        await SlurmLauncher.launch_chain(steps, [], run_uuid="")

    assert _update_ids(sbatch) == [
        f"scontrol update JobId={ARRAY_JOB}_2 TimeLimit=01:00:00"
    ]


def test_time_limit_command_quotes_the_ids() -> None:
    """Verify a plain id is unchanged and an array range is quoted."""
    assert (
        SlurmLauncher.time_limit_command("12_3", "01:00:00")
        == "scontrol update JobId=12_3 TimeLimit=01:00:00"
    )
    assert (
        SlurmLauncher.time_limit_command("12_[1-2]", "01:00:00")
        == "scontrol update JobId='12_[1-2]' TimeLimit=01:00:00"
    )


def test_lower_time_limits_never_raises_a_limit() -> None:
    """Verify a task longer than the array's resolved walltime is not touched."""
    with mock.patch(f"{SLURM}._run_cmd") as run:
        SlurmLauncher._lower_time_limits(  # type: ignore[attr-defined]
            "9", 1, ["", "72:00:00", "48:00:00"], "48:00:00"
        )

    run.assert_not_called()
