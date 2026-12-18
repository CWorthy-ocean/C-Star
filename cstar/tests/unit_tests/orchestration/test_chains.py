import typing as t
from datetime import datetime
from pathlib import Path
from unittest.mock import MagicMock, patch

import pytest

from cstar.orchestration.chains import (
    ArrayChain,
    chain_problems,
    find_array_chains,
)
from cstar.orchestration.launch.local import LocalLauncher
from cstar.orchestration.launch.pbs import PBSLauncher
from cstar.orchestration.launch.registry import chosen_launcher_name
from cstar.orchestration.launch.slurm import SlurmLauncher
from cstar.orchestration.models import Step, Workplan
from cstar.orchestration.patterns import chunk_steps
from cstar.orchestration.transforms import WorkplanTransformer
from cstar.system.scheduler import SCHEDULER_SLURM

ARRAY = {"chain_submission": "array"}


def step(
    name: str,
    *deps: str,
    app: str = "hello_world",
    flag: bool = True,
    **scheduler: t.Any,
) -> Step:
    """Build a step whose scheduler overrides are already merged."""
    spec = {**scheduler, **(ARRAY if flag else {})}
    return Step(
        name=name,
        application=app,
        blueprint=f"/path/{name}.yaml",
        depends_on=list(deps),
        compute_overrides={"scheduler": spec} if spec else {},
    )


def test_a_flagged_chain_is_found() -> None:
    chains, problems = find_array_chains([step("a"), step("b", "a"), step("c", "b")])

    assert chains == [ArrayChain(("a", "b", "c"))]
    assert chains[0].head == "a"
    assert problems == []


def test_a_hello_world_chain_without_directives_is_found() -> None:
    steps = [
        step("h-1", queue_name="debug"),
        step("h-2", "h-1", queue_name="debug", max_walltime="00:10:00"),
        step("h-3", "h-2", queue_name="debug"),
    ]

    chains, problems = find_array_chains(steps)

    assert [c.members for c in chains] == [("h-1", "h-2", "h-3")]
    assert problems == []


def test_a_lone_flagged_step_is_no_chain() -> None:
    assert find_array_chains([step("a")]) == ([], [])


def test_unflagged_steps_are_no_chain() -> None:
    steps = [step("a", flag=False), step("b", "a", flag=False)]

    assert find_array_chains(steps) == ([], [])


def test_the_head_may_depend_on_other_steps() -> None:
    steps = [
        step("forge", app="forge", flag=False),
        step("a", "forge"),
        step("b", "a"),
    ]

    chains, problems = find_array_chains(steps)

    assert [c.members for c in chains] == [("a", "b")]
    assert problems == []


def test_an_external_dependency_does_not_make_a_head_a_link() -> None:
    chains, problems = find_array_chains([step("a", "up@other"), step("b", "a")])

    assert [c.members for c in chains] == [("a", "b")]
    assert problems == []


def test_two_chains_are_found_separately() -> None:
    steps = [step("a"), step("b", "a"), step("x"), step("y", "x")]

    chains, _ = find_array_chains(steps)

    assert [c.members for c in chains] == [("a", "b"), ("x", "y")]


def test_a_segment_with_another_dependency_is_a_problem() -> None:
    steps = [step("a"), step("other", flag=False), step("b", "a", "other")]

    chains, problems = find_array_chains(steps)

    assert chains == []
    assert len(problems) == 1
    assert "'b'" in problems[0] and "a, other" in problems[0]
    assert "linear chain" in problems[0]


def test_a_child_chain_after_a_parent_chain_is_a_problem() -> None:
    steps = [
        step("p1"),
        step("p2", "p1"),
        step("c1", "p2", "p1"),
        step("c2", "c1"),
    ]

    chains, problems = find_array_chains(steps)

    assert [c.members for c in chains] == [("p1", "p2"), ("c1", "c2")]
    assert len(problems) == 1


def test_a_fork_is_a_problem() -> None:
    steps = [step("a"), step("b", "a"), step("c", "a")]

    chains, problems = find_array_chains(steps)

    assert chains == []
    assert len(problems) == 1
    assert "'b', 'c'" in problems[0] and "'a'" in problems[0]


@pytest.mark.parametrize("flag_first", [True, False])
def test_a_flag_on_only_some_segments_is_a_problem(flag_first: bool) -> None:
    steps = [
        step("a", flag=flag_first),
        step("b", "a", flag=not flag_first),
    ]

    _, problems = find_array_chains(steps)

    assert len(problems) == 1
    assert (
        "set chain_submission on every segment of the chain, or on none"
        in (problems[0])
    )


def test_a_flagged_step_after_a_different_unflagged_one_is_fine() -> None:
    steps = [step("forge", app="forge", flag=False), step("a", "forge")]

    assert find_array_chains(steps) == ([], [])


def test_unflagged_segments_may_differ_in_walltime_only_to_count_as_one_chain() -> None:
    steps = [
        step("a", flag=False, max_walltime="01:00:00"),
        step("b", "a", max_walltime="02:00:00"),
    ]

    _, problems = find_array_chains(steps)

    assert len(problems) == 1


def test_members_with_different_scheduler_settings_are_a_problem() -> None:
    steps = [step("a", num_cpus=4), step("b", "a", num_cpus=8)]

    chains, problems = find_array_chains(steps)

    assert len(chains) == 1
    assert len(problems) == 1
    assert "scheduler num_cpus" in problems[0] and "'b'" in problems[0]


def test_members_with_different_walltimes_are_fine() -> None:
    steps = [step("a", max_walltime="01:00:00"), step("b", "a", max_walltime="9:00:00")]

    assert find_array_chains(steps)[1] == []


def test_members_with_different_applications_are_a_problem() -> None:
    steps = [step("a"), step("b", "a", app="roms_marbl")]

    chains, problems = find_array_chains(steps)

    assert len(chains) == 1
    assert len(problems) == 1
    assert "application" in problems[0]


def test_a_chain_from_chunk_steps_is_one_chain() -> None:
    base = Step(name="run", application="hello_world", blueprint="/path/h.yaml")
    windows = [(datetime(2023, 1, d), datetime(2023, 1, d + 1)) for d in (1, 2, 3)]

    generated = chunk_steps(
        base,
        windows,
        prefix="h",
        walltime="01:00:00",
        chain_directive=False,
        chain_submission="array",
    )

    chains, problems = find_array_chains(generated.steps)
    assert [c.members for c in chains] == [("h-01", "h-02", "h-03")]
    assert problems == []


def test_non_slurm_launcher_is_refused() -> None:
    steps = [step("a"), step("b", "a")]

    assert chain_problems(steps, SlurmLauncher) == []
    for launcher in (PBSLauncher, LocalLauncher):
        problems = chain_problems(steps, launcher)
        assert len(problems) == 1
        assert f"submits job arrays (slurm); {launcher.name} was chosen" in problems[0]


def test_an_unflagged_workplan_has_no_problems_on_any_launcher() -> None:
    assert chain_problems([step("a", flag=False)], PBSLauncher) == []


def _sysmgr_with_limit(limit: int | None, *, known: bool = True) -> MagicMock:
    sysmgr = MagicMock()
    if known:
        sysmgr.scheduler.get_queue.return_value.max_submit_per_user = limit
    else:
        sysmgr.scheduler.get_queue.side_effect = ValueError("no such queue")
    return sysmgr


def test_a_chain_longer_than_the_submit_limit_is_refused() -> None:
    steps = [
        step("a", queue_name="debug"),
        step("b", "a", queue_name="debug"),
        step("c", "b", queue_name="debug"),
    ]

    with patch(
        "cstar.orchestration.chains.get_sysmgr", return_value=_sysmgr_with_limit(2)
    ):
        problems = chain_problems(steps, SlurmLauncher)

    assert problems == [
        "chain 'a'..'c' has 3 segments, more than the 2 jobs queue debug "
        "lets one user submit"
    ]


@pytest.mark.parametrize(
    "sysmgr",
    [
        _sysmgr_with_limit(3),
        _sysmgr_with_limit(None),
        _sysmgr_with_limit(None, known=False),
        MagicMock(scheduler=None),
    ],
    ids=["fits", "no-limit", "unknown-queue", "no-scheduler"],
)
def test_the_submit_limit_is_skipped_when_it_does_not_apply(sysmgr: MagicMock) -> None:
    steps = [
        step("a", queue_name="debug"),
        step("b", "a", queue_name="debug"),
        step("c", "b", queue_name="debug"),
    ]

    with patch("cstar.orchestration.chains.get_sysmgr", return_value=sysmgr):
        assert chain_problems(steps, SlurmLauncher) == []


def test_no_queue_name_skips_the_submit_limit() -> None:
    sysmgr = _sysmgr_with_limit(1)

    with patch("cstar.orchestration.chains.get_sysmgr", return_value=sysmgr):
        assert chain_problems([step("a"), step("b", "a")], SlurmLauncher) == []

    sysmgr.scheduler.get_queue.assert_not_called()


def _flagged_workplan(bp: Path, *, directives: bool = False) -> Workplan:
    steps = [
        Step(
            name=n,
            application="hello_world",
            blueprint=bp.as_posix(),
            depends_on=deps,
            compute_overrides={"scheduler": ARRAY},
            directives={"not-a-directive": {"k": "v"}}
            if directives and n == "a"
            else {},
        )
        for n, deps in (("a", []), ("b", ["a"]))
    ]
    return Workplan(
        name="array-on-local",
        description="a flagged chain on the local launcher",
        steps=steps,
        compute_environment={"launcher": "local"},
    )


def test_workplan_transformer_reports_chain_problems(
    hello_world_bp_path: Path,
) -> None:
    """Verify `apply` refuses a flagged chain on a launcher that cannot array it."""
    wp = _flagged_workplan(hello_world_bp_path)

    with pytest.raises(ValueError, match=r"1 chain problem\(s\) found") as error:
        WorkplanTransformer(wp).apply()

    assert "submits job arrays" in str(error.value)


def test_directive_problems_are_reported_before_chain_problems(
    hello_world_bp_path: Path,
) -> None:
    """Verify a workplan with both kinds reports the directive problem."""
    wp = _flagged_workplan(hello_world_bp_path, directives=True)

    with pytest.raises(ValueError, match=r"1 directive problem\(s\) found"):
        WorkplanTransformer(wp).apply()


def test_chosen_launcher_name_prefers_the_requested_one() -> None:
    assert chosen_launcher_name("pbs") == "pbs"


def test_chosen_launcher_name_follows_the_system() -> None:
    with patch(
        "cstar.orchestration.launch.registry.get_sysmgr",
        return_value=MagicMock(scheduler=MagicMock(family=SCHEDULER_SLURM)),
    ):
        assert chosen_launcher_name("") == "slurm"
    with patch(
        "cstar.orchestration.launch.registry.get_sysmgr",
        return_value=MagicMock(scheduler=None),
    ):
        assert chosen_launcher_name("") == "local"
