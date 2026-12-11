import typing as t
from collections.abc import Callable, Generator
from pathlib import Path

import pytest
import yaml

from cstar.orchestration.compute_environment import (
    ComputeEnvironment,
    SchedulerComputeSpec,
)
from cstar.orchestration.launch.slurm import SlurmLauncher
from cstar.orchestration.models import (
    KEY_LEGACY_SLURM,
    KEY_SCHEDULER,
    Step,
    Workplan,
    rename_legacy_scheduler_key,
)
from cstar.orchestration.orchestration import LiveStep, LiveWorkplan
from cstar.orchestration.serialization import model_to_yaml, serialize
from cstar.orchestration.tracking import WorkplanRun
from cstar.orchestration.utils import (
    ENV_CSTAR_SCHEDULER_ACCOUNT,
    ENV_CSTAR_SCHEDULER_QUEUE,
)

OLD_VERSIONS = [None, "1.0.0", "1.2.0"]
"""Workplan schemas older than the one that reads resources from `scheduler`."""

ENV_BLOCK = {"account_name": "acct", "queue_name": "q"}
STEP_BLOCK = {"num_cpus": 4}


def _document(
    steps: list[Step],
    version: str | None,
    env_key: str | None,
    step_key: str | None,
) -> dict[str, t.Any]:
    """Build a workplan document that holds its resources under the given keys."""
    dumped = [step.model_dump(by_alias=True) for step in steps]
    for step in dumped:
        step["compute_overrides"] = {step_key: dict(STEP_BLOCK)} if step_key else {}
    data: dict[str, t.Any] = {"name": "plan", "description": "d", "steps": dumped}
    if version is not None:
        data["schema_version"] = version
    if env_key:
        data["compute_environment"] = {"launcher": "slurm", env_key: dict(ENV_BLOCK)}
    return data


@pytest.mark.parametrize("version", OLD_VERSIONS)
def test_old_documents_read_slurm_as_scheduler(
    gen_fake_steps: Callable[[int], Generator[Step, None, None]],
    version: str | None,
) -> None:
    """Verify an older document's `slurm` keys are stored as `scheduler` in the raw dicts."""
    data = _document(list(gen_fake_steps(2)), version, KEY_LEGACY_SLURM, "slurm")

    wp = Workplan.model_validate(data)

    assert wp.compute_environment == {"launcher": "slurm", "scheduler": ENV_BLOCK}
    for step in wp.steps:
        assert dict(step.compute_overrides) == {"scheduler": STEP_BLOCK}
    assert KEY_LEGACY_SLURM in data["compute_environment"]
    assert KEY_LEGACY_SLURM in data["steps"][0]["compute_overrides"]


def test_current_document_with_scheduler_loads_unchanged(
    gen_fake_steps: Callable[[int], Generator[Step, None, None]],
) -> None:
    """Verify a 1.3.0 document that uses `scheduler` loads as written."""
    data = _document(list(gen_fake_steps(1)), "1.3.0", KEY_SCHEDULER, KEY_SCHEDULER)

    wp = Workplan.model_validate(data)

    assert wp.schema_version == "1.3.0"
    assert wp.compute_environment == {"launcher": "slurm", "scheduler": ENV_BLOCK}
    assert dict(wp.steps[0].compute_overrides) == {"scheduler": STEP_BLOCK}


@pytest.mark.parametrize(
    ("env_key", "step_key", "named"),
    [
        pytest.param("slurm", None, ["compute_environment"], id="environment"),
        pytest.param(None, "slurm", ["step-000", "step-001"], id="steps"),
        pytest.param(
            "slurm",
            "slurm",
            ["compute_environment", "step-000", "step-001"],
            id="both",
        ),
    ],
)
def test_current_document_refuses_slurm_naming_every_place(
    gen_fake_steps: Callable[[int], Generator[Step, None, None]],
    env_key: str | None,
    step_key: str | None,
    named: list[str],
) -> None:
    """Verify a 1.3.0+ document using `slurm` is refused, naming `scheduler` and each place."""
    data = _document(list(gen_fake_steps(2)), "1.3.0", env_key, step_key)

    with pytest.raises(ValueError, match="scheduler") as caught:
        Workplan.model_validate(data)

    message = str(caught.value)
    assert "'slurm'" in message
    assert all(name in message for name in named)


@pytest.mark.parametrize("version", [None, "1.2.0", "1.3.0"])
@pytest.mark.parametrize("where", ["environment", "step"])
def test_block_with_both_keys_is_refused(
    gen_fake_steps: Callable[[int], Generator[Step, None, None]],
    version: str | None,
    where: str,
) -> None:
    """Verify a block that sets both `slurm` and `scheduler` is refused, naming both."""
    data = _document(list(gen_fake_steps(1)), version, None, None)
    both = {"slurm": {"num_cpus": 1}, "scheduler": {"num_cpus": 2}}
    if where == "environment":
        data["compute_environment"] = both
    else:
        data["steps"][0]["compute_overrides"] = both

    with pytest.raises(ValueError, match="'slurm' and 'scheduler'") as caught:
        Workplan.model_validate(data)

    assert "keep only 'scheduler'" in str(caught.value)


def test_rename_legacy_scheduler_key_does_not_mutate_its_input() -> None:
    """Verify the rename returns a new dict and leaves the input as it was."""
    block = {"slurm": {"num_cpus": 4}, "local": {"max_walltime": "00:10:00"}}

    renamed = rename_legacy_scheduler_key(block, "compute_overrides")

    assert renamed == {
        "scheduler": {"num_cpus": 4},
        "local": {"max_walltime": "00:10:00"},
    }
    assert block == {"slurm": {"num_cpus": 4}, "local": {"max_walltime": "00:10:00"}}
    assert renamed is not block


@pytest.mark.parametrize("block", [None, "text", {}, {"scheduler": {}}])
def test_rename_legacy_scheduler_key_leaves_other_blocks_alone(block: t.Any) -> None:
    """Verify a block without a `slurm` key is returned as it is."""
    assert rename_legacy_scheduler_key(block, "compute_overrides") is block


def test_workplan_settings_reads_an_older_workplans_slurm_block(
    gen_fake_steps: Callable[[int], Generator[Step, None, None]],
) -> None:
    """Verify the launcher sees the account and queue a 1.2.0 workplan's `slurm` block supplies."""
    data = _document(list(gen_fake_steps(1)), "1.2.0", KEY_LEGACY_SLURM, None)

    supplied = SlurmLauncher.workplan_settings(Workplan.model_validate(data))

    assert {ENV_CSTAR_SCHEDULER_ACCOUNT, ENV_CSTAR_SCHEDULER_QUEUE} <= supplied


def test_recorded_run_from_before_the_rename_still_loads(
    tmp_path: Path,
    gen_fake_steps: Callable[[int], Generator[Step, None, None]],
) -> None:
    """Verify a run directory holding a 1.2.0 transformed workplan with `slurm` keys loads."""
    run_dir = tmp_path / "output"
    run_dir.mkdir()
    steps = [
        LiveStep.from_step(
            step,
            update={"compute_overrides": {"scheduler": {"num_cpus": 4 + i}}},
        )
        for i, step in enumerate(gen_fake_steps(2))
    ]
    live = LiveWorkplan(
        name="old-run",
        description="d",
        steps=steps,
        compute_environment={"launcher": "slurm", "scheduler": dict(ENV_BLOCK)},
    )
    path = run_dir / "old-run_transformed.yaml"
    assert serialize(path, live)
    recorded = yaml.safe_load(path.read_text())
    recorded["schema_version"] = "1.2.0"
    recorded["compute_environment"]["slurm"] = recorded["compute_environment"].pop(
        "scheduler"
    )
    for step in recorded["steps"]:
        step["compute_overrides"]["slurm"] = step["compute_overrides"].pop("scheduler")
    path.write_text(yaml.safe_dump(recorded))
    record = WorkplanRun(output_path=run_dir, run_id="old-run")

    loaded = LiveWorkplan.load(record.trx_workplan_path, tolerant=True)

    assert loaded.schema_version == "1.2.0"
    assert loaded.compute_environment["scheduler"] == ENV_BLOCK
    assert KEY_LEGACY_SLURM not in loaded.compute_environment
    assert [dict(s.compute_overrides) for s in loaded.steps] == [
        {"scheduler": {"num_cpus": 4}},
        {"scheduler": {"num_cpus": 5}},
    ]


def test_writing_an_older_workplan_stamps_it_current_with_scheduler_keys(
    gen_fake_steps: Callable[[int], Generator[Step, None, None]],
) -> None:
    """Verify an older workplan is written at 1.3.0 with `scheduler` keys and reloads."""
    data = _document(list(gen_fake_steps(1)), "1.2.0", KEY_LEGACY_SLURM, "slurm")
    wp = Workplan.model_validate(data)

    text = model_to_yaml(wp)

    written = yaml.safe_load(text)
    assert written["schema_version"] == "1.3.0"
    assert written["compute_environment"]["scheduler"] == ENV_BLOCK
    assert written["steps"][0]["compute_overrides"] == {"scheduler": STEP_BLOCK}
    assert KEY_LEGACY_SLURM not in text.replace("launcher: slurm", "")
    assert (
        Workplan.model_validate(written).compute_environment == wp.compute_environment
    )


def test_compute_environment_reads_slurm_as_scheduler_and_keeps_launcher_names() -> (
    None
):
    """Verify `ComputeEnvironment` holds a `slurm` block as `.scheduler`, accepts
    the `pbs` launcher and still refuses a launcher C-Star does not have.
    """
    env = ComputeEnvironment.model_validate({"slurm": {"num_cpus": 3}})

    assert env.scheduler == SchedulerComputeSpec(num_cpus=3)
    assert ComputeEnvironment.model_validate({"launcher": "pbs"}).launcher == "pbs"
    with pytest.raises(ValueError, match="unknown launcher 'lsf'"):
        ComputeEnvironment.model_validate({"launcher": "lsf"})
