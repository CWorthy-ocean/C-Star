import os
import typing as t
from collections.abc import Mapping
from types import MappingProxyType

from pydantic import (
    BaseModel,
    ConfigDict,
    Field,
    ValidationError,
    field_validator,
    model_validator,
)

from cstar.base.adapter import ConfiguredModelAdapter, CstarAdaptationError
from cstar.base.exceptions import CstarExpectationFailed
from cstar.base.log import get_logger
from cstar.base.utils import WALLTIME_RE
from cstar.orchestration.models import (
    KEY_SCHEDULER,
    LAUNCHER_NAMES,
    ConfiguredBaseModel,
    KeyValueStore,
    rename_legacy_scheduler_key,
)
from cstar.orchestration.utils import (
    ENV_CSTAR_SCHEDULER_ACCOUNT,
    ENV_CSTAR_SCHEDULER_GPU_ACCOUNT,
    ENV_CSTAR_SCHEDULER_GPU_QUEUE,
    ENV_CSTAR_SCHEDULER_MAX_WALLTIME,
    ENV_CSTAR_SCHEDULER_QUEUE,
)

log = get_logger(__name__)

LEGACY_KEYS: t.Final[frozenset[str]] = frozenset({"num_nodes", "num_cpus_per_process"})
"""Keys the pre-0.16 workplan templates placed under `compute_environment`.

Nothing ever read them. They are dropped with a warning so workplans and
recorded runs written against those templates still load."""


ChainSubmission: t.TypeAlias = t.Literal["jobs", "array"]
"""The values of `SchedulerComputeSpec.chain_submission`."""

KEY_CHAIN_SUBMISSION: t.Final[str] = "chain_submission"
"""The scheduler key that holds a `ChainSubmission` (the field's name)."""


class SchedulerComputeSpec(BaseModel):
    """The resources a step asks of the scheduler launcher that submits it.

    That launcher is SLURM's or PBS's. The fields name no scheduler, though
    values such as a queue or an account fit only one machine, and on the wrong
    machine they fail before anything is queued.

    A launcher that cannot honour a field (an account on a service that has
    none, say) refuses the workplan at `cstar workplan check`; it never drops
    the field. SLURM honours every field; PBS refuses `chain_submission`.
    """

    num_cpus: int = Field(default=1)
    """Total number of CPUs required by the job."""
    num_nodes: int | None = None
    """The number of nodes to request.

    When unset, C-Star derives the minimum node count from the queue's CPUs
    per node so jobs that fit on one node stay on one node.
    """
    cpus_per_node: int | None = None
    """The number of CPUs to request per node.

    Also used as the assumed per-node capacity when deriving the node count,
    e.g. to target a partition's larger node types instead of its smallest.
    """
    single_node: bool = False
    """Whether the job is confined to a single node.

    Set from the blueprint's `single_node` at schedule time. The job is pinned
    to one node and `num_cpus` is clamped to the queue's CPUs per node rather
    than spilling onto nodes a single-process application cannot use.
    """
    max_walltime: str = Field(default="", pattern=WALLTIME_RE)
    """The maximum walltime for the job, `HH:MM:SS` or SLURM's `D-HH:MM:SS`."""
    num_gpus: int = Field(default=0, ge=0)
    """GPU-bearing tasks: each needs one GPU; zero for a CPU job.

    The node count follows from the system's GPUs per node.
    """
    gpus_per_node: int | None = Field(default=None, ge=1)
    """GPUs per node to plan against; unset, the system's registered value."""
    queue_name: str = ""
    """The queue (partition or QOS) the job is submitted to."""
    account_name: str = ""
    """The account the job is charged to."""
    chain_submission: ChainSubmission = "jobs"
    """How a chain of steps is submitted: `"array"` submits a chain of steps (each
    step after the first depends only on the one before it) to SLURM as one
    throttled job array, so the waiting steps gain queue age.

    A single step, or a step not in such a chain, is submitted as a plain job.
    Only the SLURM launcher accepts `"array"`. Not an attempt setting: a resume
    never changes it.
    """

    model_config: t.ClassVar[ConfigDict] = ConfigDict(
        extra="forbid", str_strip_whitespace=True
    )
    """Configure model to ignore empty strings.

    Unknown keys are rejected: they would otherwise be dropped silently, and a
    typo'd `num_gpus` would run a CPU job.
    """

    @model_validator(mode="after")
    def _single_node_needs_one_node(self) -> "SchedulerComputeSpec":
        """Reject a `single_node` spec that also asks for more than one node, so
        the contradiction surfaces when the workplan is checked rather than at
        submission.
        """
        if self.single_node and self.num_nodes is not None and self.num_nodes != 1:
            msg = (
                f"single_node is set but num_nodes={self.num_nodes}; a single-node "
                "job must use num_nodes=1 (or leave num_nodes unset)"
            )
            raise ValueError(msg)
        return self

    @model_validator(mode="after")
    def _gpus_per_node_needs_gpus(self) -> "SchedulerComputeSpec":
        """Reject GPU planning values that contradict the rest of the spec, so
        the contradiction surfaces when the workplan is checked rather than at
        submission.
        """
        if self.gpus_per_node is None:
            return self
        if self.num_gpus == 0:
            msg = (
                f"gpus_per_node is set ({self.gpus_per_node}) but num_gpus=0; "
                "set num_gpus, or drop gpus_per_node for a CPU job"
            )
            raise ValueError(msg)
        if self.single_node and self.num_gpus > self.gpus_per_node:
            msg = (
                f"single_node is set but num_gpus={self.num_gpus} exceeds "
                f"gpus_per_node={self.gpus_per_node}; a single-node job cannot "
                "span more than one node's GPUs"
            )
            raise ValueError(msg)
        return self

    @model_validator(mode="after")
    def _gpus_need_tasks(self) -> "SchedulerComputeSpec":
        """Reject more GPUs than tasks, so the contradiction surfaces when the
        workplan is checked rather than at submission.
        """
        if self.num_gpus > self.num_cpus:
            msg = (
                f"num_gpus={self.num_gpus} exceeds num_cpus={self.num_cpus}; "
                "a GPU job needs at least one task per GPU, so set num_cpus"
            )
            raise ValueError(msg)
        return self

    @property
    def environment(self) -> dict[str, str]:
        environment: dict[str, str] = {}
        if self.account_name and self.account_name != os.getenv(
            ENV_CSTAR_SCHEDULER_ACCOUNT
        ):
            environment[ENV_CSTAR_SCHEDULER_ACCOUNT] = self.account_name

        if self.queue_name and self.queue_name != os.getenv(ENV_CSTAR_SCHEDULER_QUEUE):
            environment[ENV_CSTAR_SCHEDULER_QUEUE] = self.queue_name

        if self.max_walltime and self.max_walltime != os.getenv(
            ENV_CSTAR_SCHEDULER_MAX_WALLTIME
        ):
            environment[ENV_CSTAR_SCHEDULER_MAX_WALLTIME] = self.max_walltime

        return environment


ATTEMPT_SETTING_ENV: t.Final[Mapping[str, str]] = MappingProxyType(
    {
        "max_walltime": ENV_CSTAR_SCHEDULER_MAX_WALLTIME,
        "queue_name": ENV_CSTAR_SCHEDULER_QUEUE,
        "account_name": ENV_CSTAR_SCHEDULER_ACCOUNT,
    }
)
"""The `SchedulerComputeSpec` fields that schedule one attempt without changing
what the step computes, each with the setting that gives a CPU step its default
(the scheduler launchers' `configured_*`). A resume may change these fields, and
nothing else, in an edited workplan; a re-entry leaves these settings, and those
in `ATTEMPT_GPU_SETTING_ENV`, to the current shell and configuration file."""

ATTEMPT_GPU_SETTING_ENV: t.Final[Mapping[str, str]] = MappingProxyType(
    {
        "queue_name": ENV_CSTAR_SCHEDULER_GPU_QUEUE,
        "account_name": ENV_CSTAR_SCHEDULER_GPU_ACCOUNT,
    }
)
"""The settings that give a GPU step its queue, and its account when set, in
place of the `ATTEMPT_SETTING_ENV` ones."""

ATTEMPT_COMPUTE_KEYS: t.Final[tuple[str, ...]] = tuple(ATTEMPT_SETTING_ENV)
"""The fields of `ATTEMPT_SETTING_ENV`, in the order messages list them."""


class SchedulerComputeAdapter(
    ConfiguredModelAdapter[KeyValueStore, SchedulerComputeSpec]
):
    """Adapts a `KeyValueStore` containing optional overrides into a `SchedulerComputeSpec`."""

    def adapt(self, model: KeyValueStore) -> SchedulerComputeSpec:
        """Adapt the input into a `SchedulerComputeSpec`.

        Parameters
        ----------
        model : KeyValueStore
            The `KeyValueStore` to be adapted.

        Returns
        -------
        SchedulerComputeSpec

        Raises
        ------
        CstarExpectationFailed
            If the input cannot be used to attempt adaptation.
        CstarAdaptationError
            If the input cannot be successfully adapted to the target type.
        """
        if not model:
            msg = "Compute overrides were not supplied to the SchedulerComputeAdapter"
            raise CstarExpectationFailed(msg)

        overrides_ = t.cast("dict[str, str | int]", model.get(KEY_SCHEDULER, {}))
        if not overrides_:
            msg = "No scheduler overrides were supplied to the SchedulerComputeAdapter"
            raise CstarExpectationFailed(msg)

        try:
            compute = SchedulerComputeSpec.model_validate(overrides_)

            if not compute.model_dump(exclude_defaults=True):
                msg = "Non-default scheduler compute overrides were not specified."
                log.debug(msg)

            return compute
        except ValidationError as ex:
            msg = f"Unable to adapt model {model!r} into SchedulerComputeSpec"
            raise CstarAdaptationError(msg) from ex


class ComputeEnvironment(ConfiguredBaseModel):
    """The compute environment a workplan asks to run in."""

    launcher: str = Field(default="")
    """The launcher to run steps with; unset selects the launcher matching the
    current system (SLURM when the system has a scheduler, otherwise local)."""

    system: str = Field(default="")
    """The name of the system the workplan was written for. Informational: a
    mismatch with the current system produces a warning."""

    scheduler: SchedulerComputeSpec | None = Field(default=None)
    """Workplan-wide scheduler defaults, overridden by a step's own
    `compute_overrides["scheduler"]`."""

    @model_validator(mode="before")
    @classmethod
    def _rename_legacy_scheduler_key(cls, data: t.Any) -> t.Any:
        """Read a legacy `slurm` block as `scheduler`."""
        return rename_legacy_scheduler_key(data, "compute_environment")

    @model_validator(mode="before")
    @classmethod
    def _drop_legacy_keys(cls, data: t.Any) -> t.Any:
        """Drop the never-read legacy template keys, warning once per load."""
        if not isinstance(data, dict) or not (legacy := LEGACY_KEYS.intersection(data)):
            return data
        log.warning(
            "compute_environment key(s) %s are legacy and ignored; remove them",
            ", ".join(sorted(legacy)),
        )
        return {k: v for k, v in data.items() if k not in LEGACY_KEYS}

    @field_validator("launcher", mode="after")
    @classmethod
    def _known_launcher(cls, value: str) -> str:
        """Reject a launcher name that no launcher answers to."""
        if value and value not in LAUNCHER_NAMES:
            raise ValueError(
                f"unknown launcher {value!r}: expected one of "
                f"{', '.join(sorted(LAUNCHER_NAMES))} or unset"
            )
        return value


class ComputeEnvironmentAdapter(
    ConfiguredModelAdapter[KeyValueStore, ComputeEnvironment]
):
    """Adapts a workplan's `compute_environment` mapping into a `ComputeEnvironment`."""

    def adapt(self, model: KeyValueStore) -> ComputeEnvironment:
        """Adapt the input into a `ComputeEnvironment`.

        Parameters
        ----------
        model : KeyValueStore
            The `compute_environment` mapping to be adapted.

        Returns
        -------
        ComputeEnvironment

        Raises
        ------
        CstarExpectationFailed
            If the mapping is empty.
        CstarAdaptationError
            If the mapping contains unknown keys or invalid values; the
            message lists every problem.
        """
        if not model:
            msg = "No compute environment was supplied to the ComputeEnvironmentAdapter"
            raise CstarExpectationFailed(msg)

        try:
            return ComputeEnvironment.model_validate(model)
        except ValidationError as ex:
            problems = "; ".join(
                f"{'.'.join(str(loc) for loc in err['loc']) or '<root>'}: {err['msg']}"
                for err in ex.errors()
            )
            msg = f"Invalid compute_environment: {problems}"
            raise CstarAdaptationError(msg) from ex


def resolve_compute_environment(model: KeyValueStore) -> ComputeEnvironment:
    """Adapt a `compute_environment` mapping, treating an empty one as the
    default (no launcher or scheduler defaults requested).

    Parameters
    ----------
    model : KeyValueStore
        The workplan's `compute_environment` mapping.

    Returns
    -------
    ComputeEnvironment

    Raises
    ------
    CstarAdaptationError
        If the mapping is present but invalid.
    """
    try:
        return ComputeEnvironmentAdapter().adapt(model)
    except CstarExpectationFailed:
        return ComputeEnvironment()
