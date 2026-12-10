import os
import typing as t

from cstar.base.env import ENV_CSTAR_RUNID, EnvVar, generate_run_id

_GROUP_ORCH: t.Final[str] = "Orchestration"
_GROUP_DEV: t.Final[str] = "Developer Only"


ENV_CSTAR_SCHEDULER_ACCOUNT: t.Annotated[
    t.Literal["CSTAR_SCHEDULER_ACCOUNT"],
    EnvVar(
        "Account charged for the jobs C-Star submits.",
        _GROUP_ORCH,
        "",
    ),
] = "CSTAR_SCHEDULER_ACCOUNT"
"""Environment variable containing the account charged for submitted jobs."""

ENV_CSTAR_SCHEDULER_MAX_WALLTIME: t.Annotated[
    t.Literal["CSTAR_SCHEDULER_MAX_WALLTIME"],
    EnvVar(
        "Walltime each submitted job asks for, `HH:MM:SS`.",
        _GROUP_ORCH,
        "48:00:00",
    ),
] = "CSTAR_SCHEDULER_MAX_WALLTIME"
"""Environment variable containing the walltime each submitted job asks for."""

ENV_CSTAR_SCHEDULER_QUEUE: t.Annotated[
    t.Literal["CSTAR_SCHEDULER_QUEUE"],
    EnvVar(
        "Queue (partition or QOS) C-Star submits jobs to.",
        _GROUP_ORCH,
        "",
    ),
] = "CSTAR_SCHEDULER_QUEUE"
"""Environment variable containing the queue (partition or QOS) jobs are submitted to."""

ENV_CSTAR_SCHEDULER_GPU_ACCOUNT: t.Annotated[
    t.Literal["CSTAR_SCHEDULER_GPU_ACCOUNT"],
    EnvVar(
        "Account charged for GPU jobs; unset, GPU jobs use CSTAR_SCHEDULER_ACCOUNT. "
        "On Perlmutter GPU projects end in `_g`.",
        _GROUP_ORCH,
        "",
    ),
] = "CSTAR_SCHEDULER_GPU_ACCOUNT"
"""Environment variable containing the account charged for GPU jobs."""

ENV_CSTAR_SCHEDULER_GPU_QUEUE: t.Annotated[
    t.Literal["CSTAR_SCHEDULER_GPU_QUEUE"],
    EnvVar(
        "Partition or QOS for GPU jobs; unset, the system's registered GPU queue.",
        _GROUP_ORCH,
        "",
    ),
] = "CSTAR_SCHEDULER_GPU_QUEUE"
"""Environment variable containing the partition or QOS used for GPU jobs."""


def get_run_id() -> str:
    """Retrieve the current run-id.

    Generate a new run-id if not found in the environment.

    Returns
    -------
    str
    """
    return os.getenv(ENV_CSTAR_RUNID, generate_run_id())
