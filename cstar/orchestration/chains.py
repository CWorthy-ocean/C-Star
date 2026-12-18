"""Find the chains of steps that a workplan asks to submit as one job array.

A step opts in with `chain_submission: array` in its scheduler spec
(`SchedulerComputeSpec.chain_submission`). This module is the one place that
reads the setting and decides which steps form a chain, so the check and the
launcher agree on them.
"""

import typing as t
from collections.abc import Mapping, Sequence
from dataclasses import dataclass

from cstar.base.exceptions import CstarError
from cstar.orchestration.compute_environment import KEY_CHAIN_SUBMISSION
from cstar.orchestration.models import KEY_SCHEDULER, StepRef
from cstar.system.manager import get_sysmgr

if t.TYPE_CHECKING:
    from cstar.orchestration.models import Step
    from cstar.orchestration.orchestration import Launcher

_ARRAY: t.Final[str] = "array"
"""The `chain_submission` value that asks for a job array."""

_KEY_WALLTIME: t.Final[str] = "max_walltime"
_SEGMENT_KEYS: t.Final[frozenset[str]] = frozenset(
    {KEY_CHAIN_SUBMISSION, _KEY_WALLTIME}
)
"""The scheduler keys that may differ between segments of one chain."""


@dataclass(frozen=True)
class ArrayChain:
    """Steps submitted as one job array: each depends only on the one before."""

    members: tuple[str, ...]
    """The step names in order; at least two."""

    @property
    def head(self) -> str:
        """The first step, which has no predecessor in the chain."""
        return self.members[0]


def _scheduler(step: "Step") -> Mapping[str, t.Any]:
    """The step's merged scheduler overrides (workplan defaults already applied)."""
    spec = step.compute_overrides.get(KEY_SCHEDULER, {})
    return spec if isinstance(spec, Mapping) else {}


def _flagged(step: "Step") -> bool:
    return _scheduler(step).get(KEY_CHAIN_SUBMISSION) == _ARRAY


def _same_shape(a: "Step", b: "Step", *, ignore: frozenset[str]) -> list[str]:
    """What differs between two steps, ignoring the given scheduler keys.

    Compares the keys the merged specs carry, so a key one step leaves at its
    default and the other sets to that same default counts as a difference.
    """
    diffs: list[str] = []
    if a.application != b.application:
        diffs.append(f"application ({a.application} vs {b.application})")
    sa, sb = _scheduler(a), _scheduler(b)
    diffs.extend(
        f"scheduler {key}"
        for key in sorted((set(sa) | set(sb)) - ignore)
        if sa.get(key) != sb.get(key)
    )
    return diffs


def find_array_chains(steps: Sequence["Step"]) -> tuple[list[ArrayChain], list[str]]:
    """Find the chains of steps that ask for submission as one job array.

    Parameters
    ----------
    steps : Sequence[Step]
        The workplan's steps after the workplan's compute defaults are merged,
        so each step's scheduler overrides are complete.

    Returns
    -------
    tuple[list[ArrayChain], list[str]]
        The chains (maximal paths of two or more flagged steps, each depending
        only on the one before it), and one message per misconfiguration found.
        A step without the flag is a plain job wherever it sits, never a member.
    """
    by_name = {s.name: s for s in steps}
    flagged = {s.name for s in steps if _flagged(s)}
    problems: list[str] = []

    previous: dict[str, str] = {}
    for step in steps:
        if step.name not in flagged:
            continue
        local = [
            d
            for d in step.depends_on
            if not StepRef.parse(d).is_external and d in flagged
        ]
        if not local:
            continue  # a head; its other dependencies (a Forge step) are fine
        if len(step.depends_on) != 1:
            problems.append(
                f"step {step.name!r} depends on more than the step before it: "
                f"{', '.join(step.depends_on)}; only a linear chain can be "
                "submitted as one array"
            )
            continue
        previous[step.name] = step.depends_on[0]

    successors: dict[str, list[str]] = {}
    for name, prev in previous.items():
        successors.setdefault(prev, []).append(name)
    for prev, names in successors.items():
        if len(names) > 1:
            problems.append(
                f"steps {', '.join(map(repr, names))} each follow step {prev!r}; "
                "only a linear chain can be submitted as one array"
            )
            for name in names:  # each starts its own chain, no more reports
                del previous[name]
    successors = {p: n for p, n in successors.items() if len(n) == 1}

    chains: list[ArrayChain] = []
    for head in (s.name for s in steps if s.name in flagged and s.name not in previous):
        members = [head]
        while members[-1] in successors:
            members.append(successors[members[-1]][0])
        if len(members) < 2:
            continue
        chains.append(ArrayChain(tuple(members)))
        problems.extend(
            f"chain {members[0]!r}..{members[-1]!r}: step {name!r} differs from "
            f"{head!r} in {', '.join(diffs)}; a chain is one array, so its "
            "segments may differ only in max_walltime"
            for name in members[1:]
            if (
                diffs := _same_shape(by_name[head], by_name[name], ignore=_SEGMENT_KEYS)
            )
        )

    return chains, problems


def chain_problems(
    steps: Sequence["Step"], launcher: "type[Launcher[t.Any]]"
) -> list[str]:
    """List what `cstar workplan check` refuses about `chain_submission`.

    Parameters
    ----------
    steps : Sequence[Step]
        The workplan's steps with the compute defaults merged (see
        `find_array_chains`).
    launcher : type[Launcher[Any]]
        The launcher that will submit the steps.

    Returns
    -------
    list[str]
        One message per problem; empty when the workplan is fine.
    """
    chains, problems = find_array_chains(steps)

    flagged = [s.name for s in steps if _flagged(s)]
    if flagged and not launcher.submits_chains:
        problems.append(
            f"chain_submission: array needs a launcher that submits job arrays "
            f"(slurm); {launcher.name} was chosen (set on: {', '.join(flagged)})"
        )

    by_name = {s.name: s for s in steps}
    scheduler = get_sysmgr().scheduler if chains else None
    for chain in chains:
        if scheduler is None:
            break
        try:
            queue_name = launcher.effective_queue(by_name[chain.head])
        except CstarError:
            continue  # submission reports what the step cannot be submitted with
        if not queue_name:
            continue
        try:
            limit = scheduler.get_queue(queue_name).max_submit_per_user
        except ValueError:
            continue  # an unknown queue is reported where queues are checked
        if limit is not None and len(chain.members) > limit:
            problems.append(
                f"chain {chain.head!r}..{chain.members[-1]!r} has "
                f"{len(chain.members)} segments, more than the {limit} jobs "
                f"queue {queue_name} lets one user submit"
            )
    return problems


def split_reused(
    members: Sequence[str], settled: Sequence[bool]
) -> tuple[int, list[str]]:
    """Split a chain being submitted again into the segments it keeps and the tail.

    The leading segments that are settled (finished, and not to run again) are
    reused. The first other one starts the tail, which is submitted as one new
    array. A settled segment after it is stranded: it would run after a segment
    that replaces the outputs it was made from, and is never rerun by itself.

    Parameters
    ----------
    members : Sequence[str]
        The step names of the chain, in order.
    settled : Sequence[bool]
        Whether each member keeps its prior result, in the same order (see
        `cstar.orchestration.launch.common.keeps_prior_result`).

    Returns
    -------
    tuple[int, list[str]]
        How many leading segments are reused, and the names of the stranded ones.
    """
    reused = 0
    while reused < len(members) and settled[reused]:
        reused += 1
    stranded = [m for m, keep in zip(members[reused:], settled[reused:]) if keep]
    return reused, stranded
