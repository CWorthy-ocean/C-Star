"""The launchers C-Star has, by name and by the scheduler family they submit to.

A launcher for another kind of batch system (a cloud batch service, say) is one
more entry here; `get_launcher` (`cstar.orchestration.dag_runner`) reads these
tables rather than naming launchers itself.
"""

import typing as t
from collections.abc import Mapping

from cstar.orchestration.launch.common import SchedulerLauncher
from cstar.orchestration.launch.local import LocalLauncher
from cstar.orchestration.launch.pbs import PBSLauncher
from cstar.orchestration.launch.slurm import SlurmLauncher
from cstar.system.manager import get_sysmgr

if t.TYPE_CHECKING:
    from cstar.orchestration.orchestration import Launcher

SCHEDULER_LAUNCHERS: t.Final[tuple[type[SchedulerLauncher[t.Any]], ...]] = (
    SlurmLauncher,
    PBSLauncher,
)
"""The launchers that submit each step as a batch job to a scheduler.

Their names are `cstar.orchestration.models.SCHEDULER_LAUNCHER_NAMES`, and their
families `cstar.system.scheduler.SUBMITTABLE_FAMILIES`; those modules cannot import
launchers, so a test keeps the three in step.
"""

_ALL_LAUNCHERS: t.Final[tuple["type[Launcher[t.Any]]", ...]] = (
    LocalLauncher,
    *SCHEDULER_LAUNCHERS,
)

LAUNCHERS: t.Final[Mapping[str, "type[Launcher[t.Any]]"]] = {
    launcher.name: launcher for launcher in _ALL_LAUNCHERS
}
"""Every launcher, by the name `compute_environment.launcher` gives it."""

LAUNCHER_FOR_FAMILY: t.Final[Mapping[str, type[SchedulerLauncher[t.Any]]]] = {
    launcher.family: launcher for launcher in SCHEDULER_LAUNCHERS
}
"""The launcher a workplan uses on a system of each scheduler family, unless it
names another."""


def native_launcher() -> type[SchedulerLauncher[t.Any]] | None:
    """The launcher for the current system's scheduler family.

    Returns
    -------
    type[SchedulerLauncher[Any]] or None
        `None` when the system has no scheduler, or one C-Star has no launcher for.
    """
    scheduler = get_sysmgr().scheduler
    return LAUNCHER_FOR_FAMILY.get(scheduler.family) if scheduler else None


def chosen_launcher(requested: str) -> "type[Launcher[t.Any]]":
    """The launcher a workplan uses, before the system vets the choice.

    Parameters
    ----------
    requested : str
        The workplan's `compute_environment.launcher`; empty when unset.

    Returns
    -------
    type[Launcher[Any]]
        The launcher `requested` names, else the native launcher, else the local one.
    """
    if requested:
        return LAUNCHERS[requested]
    return native_launcher() or LocalLauncher


def chosen_launcher_name(requested: str) -> str:
    """The name of the launcher a workplan uses, before the system vets the choice.

    Parameters
    ----------
    requested : str
        The workplan's `compute_environment.launcher`; empty when unset.

    Returns
    -------
    str
        `requested`, else the native launcher's name, else the local launcher's.
    """
    return requested or chosen_launcher(requested).name
