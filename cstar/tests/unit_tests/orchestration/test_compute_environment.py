import typing as t

import pytest
from pydantic import ValidationError

from cstar.base.adapter import CstarAdaptationError
from cstar.base.exceptions import CstarExpectationFailed
from cstar.orchestration.compute_environment import (
    ATTEMPT_GPU_SETTING_ENV,
    ATTEMPT_SETTING_ENV,
    ComputeEnvironment,
    ComputeEnvironmentAdapter,
    SchedulerComputeSpec,
    resolve_compute_environment,
)
from cstar.orchestration.models import (
    COMPUTE_OVERRIDE_KEYS,
    KEY_SCHEDULER,
    LAUNCHER_NAMES,
)


def test_adapter_empty_not_expected() -> None:
    """Verify an empty mapping is "nothing for this adapter"."""
    with pytest.raises(CstarExpectationFailed):
        ComputeEnvironmentAdapter().adapt({})


def test_adapter_adapts_complete_environment() -> None:
    """Verify every documented key is adapted."""
    env = ComputeEnvironmentAdapter().adapt(
        {
            "launcher": "slurm",
            "system": "anvil",
            "scheduler": {
                "account_name": "x-ees250129",
                "queue_name": "wholenode",
                "max_walltime": "04:00:00",
            },
        }
    )

    assert env.launcher == "slurm"
    assert env.system == "anvil"
    assert env.scheduler == SchedulerComputeSpec(
        account_name="x-ees250129", queue_name="wholenode", max_walltime="04:00:00"
    )


def test_adapter_defaults() -> None:
    """Verify unset keys take their defaults."""
    env = ComputeEnvironmentAdapter().adapt({"system": "anvil"})

    assert env.launcher == ""
    assert env.scheduler is None


@pytest.mark.parametrize("launcher", ["local", "slurm", ""])
def test_launcher_names_are_accepted(launcher: str) -> None:
    """Verify the launcher names match those a step's compute overrides use."""
    assert ComputeEnvironment(launcher=launcher).launcher == launcher


def test_launcher_names_are_the_launcher_specific_override_keys() -> None:
    """Verify every launcher name is selectable, and every compute-override key but
    `scheduler` is a launcher name.
    """
    assert {n for n in LAUNCHER_NAMES if ComputeEnvironment(launcher=n).launcher} == (
        LAUNCHER_NAMES
    )
    assert COMPUTE_OVERRIDE_KEYS - {KEY_SCHEDULER} <= LAUNCHER_NAMES


@pytest.mark.parametrize(
    ("content", "expected"),
    [
        pytest.param({"bogus": 1}, "bogus", id="unknown-key"),
        pytest.param({"launcher": "lsf"}, "lsf", id="bad-launcher"),
        pytest.param(
            {"scheduler": {"max_walltime": "soon"}}, "max_walltime", id="bad-walltime"
        ),
    ],
)
def test_adapter_invalid_content(content: dict[str, t.Any], expected: str) -> None:
    """Verify invalid content raises an adaptation error naming the problem."""
    with pytest.raises(CstarAdaptationError, match=expected):
        ComputeEnvironmentAdapter().adapt(content)


def test_adapter_reports_all_problems() -> None:
    """Verify every problem is listed in the one error."""
    with pytest.raises(CstarAdaptationError) as ex:
        ComputeEnvironmentAdapter().adapt({"launcher": "lsf", "bogus": 1})

    assert "lsf" in str(ex.value)
    assert "bogus" in str(ex.value)


def test_resolve_empty_is_default() -> None:
    """Verify an empty mapping resolves to the default environment."""
    assert resolve_compute_environment({}) == ComputeEnvironment()


def test_resolve_invalid_raises() -> None:
    """Verify an invalid mapping is not defaulted."""
    with pytest.raises(CstarAdaptationError):
        resolve_compute_environment({"bogus": 1})


def test_legacy_template_keys_are_dropped_with_a_warning(caplog) -> None:
    """The pre-0.16 template keys never did anything; they load, warn, and vanish."""
    import logging

    with caplog.at_level(logging.WARNING):
        env = ComputeEnvironmentAdapter().adapt(
            {"num_nodes": 4, "num_cpus_per_process": 16, "launcher": "local"}
        )
    assert env.launcher == "local"
    assert "num_cpus_per_process" in caplog.text and "num_nodes" in caplog.text
    assert "legacy" in caplog.text


def test_adapter_rejects_unknown_slurm_key() -> None:
    """A misspelt `scheduler` key is reported, not dropped: a typo'd `num_gpus` would
    otherwise run a CPU job.
    """
    with pytest.raises(CstarAdaptationError, match="num_gpu"):
        ComputeEnvironmentAdapter().adapt({"scheduler": {"num_gpu": 2}})


def test_slurm_spec_unknown_key_is_rejected() -> None:
    """The spec forbids keys it does not define."""
    with pytest.raises(ValidationError, match="num_gpu"):
        SchedulerComputeSpec.model_validate({"num_cpus": 4, "num_gpu": 2})


def test_slurm_spec_gpus_per_node_needs_gpus() -> None:
    """Naming GPUs per node for a CPU job is a contradiction."""
    with pytest.raises(ValidationError, match="gpus_per_node is set .* num_gpus=0"):
        SchedulerComputeSpec(gpus_per_node=4)


def test_slurm_spec_single_node_gpus_must_fit_one_node() -> None:
    """A single-node job cannot ask for more GPUs than the planned node holds."""
    with pytest.raises(ValidationError, match="num_gpus=5 exceeds gpus_per_node=4"):
        SchedulerComputeSpec(num_cpus=5, num_gpus=5, gpus_per_node=4, single_node=True)

    spec = SchedulerComputeSpec(
        num_cpus=4, num_gpus=4, gpus_per_node=4, single_node=True
    )
    assert spec.num_gpus == 4


def test_slurm_spec_gpus_need_a_task_each() -> None:
    """More GPUs than tasks is rejected, naming `num_cpus`."""
    with pytest.raises(
        ValidationError, match=r"num_gpus=8 exceeds num_cpus=1.*num_cpus"
    ):
        SchedulerComputeSpec(num_gpus=8)

    assert SchedulerComputeSpec(num_cpus=8, num_gpus=8).num_gpus == 8


@pytest.mark.parametrize(
    "content",
    [{"num_gpus": -1}, {"num_gpus": 2, "gpus_per_node": 0}],
    ids=["negative-gpus", "zero-gpus-per-node"],
)
def test_slurm_spec_gpu_counts_are_bounded(content: dict[str, int]) -> None:
    """GPU counts must be non-negative (and `gpus_per_node` positive)."""
    with pytest.raises(ValidationError):
        SchedulerComputeSpec.model_validate(content)


def test_slurm_spec_gpus_round_trip() -> None:
    """A GPU request survives the non-default dump the launcher overlays on its
    defaults, and a CPU spec dumps no GPU keys.
    """
    spec = SchedulerComputeSpec(num_cpus=8, num_gpus=2)

    dumped = spec.model_dump(exclude_defaults=True)

    assert dumped == {"num_cpus": 8, "num_gpus": 2}
    assert SchedulerComputeSpec.model_validate(dumped) == spec
    assert "num_gpus" not in SchedulerComputeSpec(num_cpus=8).model_dump(
        exclude_defaults=True
    )


def test_attempt_settings_name_fields_of_the_scheduler_spec() -> None:
    """Verify each attempt setting is a `SchedulerComputeSpec` field, and each GPU
    setting replaces a CPU one.
    """
    assert set(ATTEMPT_SETTING_ENV) <= set(SchedulerComputeSpec.model_fields)
    assert set(ATTEMPT_GPU_SETTING_ENV) <= set(ATTEMPT_SETTING_ENV)


def test_chain_submission_defaults_to_jobs() -> None:
    """Verify a spec submits plain jobs unless it opts in."""
    assert SchedulerComputeSpec().chain_submission == "jobs"


@pytest.mark.parametrize("value", ["jobs", "array"])
def test_chain_submission_accepts_both_values(value: str) -> None:
    """Verify both values load."""
    spec = SchedulerComputeSpec.model_validate({"chain_submission": value})

    assert spec.chain_submission == value


def test_chain_submission_refuses_another_value() -> None:
    """Verify a typo'd value is refused rather than read as `jobs`."""
    with pytest.raises(ValidationError, match="chain_submission"):
        SchedulerComputeSpec.model_validate({"chain_submission": "arrays"})


def test_chain_submission_is_not_an_attempt_setting() -> None:
    """Verify a resume cannot flip how a chain is submitted."""
    assert "chain_submission" not in ATTEMPT_SETTING_ENV
