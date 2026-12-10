import asyncio
import os
import typing as t

from pydantic import BaseModel, ConfigDict, Field, ValidationError, model_validator

from cstar.applications.core import get_application
from cstar.base.adapter import ConfiguredModelAdapter, CstarAdaptationError
from cstar.base.env import ENV_CSTAR_RUNID, get_env_item
from cstar.base.exceptions import CstarError, CstarExpectationFailed
from cstar.base.log import get_logger
from cstar.base.utils import WALLTIME_RE, _run_cmd, utc_now
from cstar.execution.file_system import rotate_file
from cstar.execution.handler import ExecutionStatus
from cstar.execution.scheduler_job import (
    SchedulerJob,
    create_scheduler_job,
    get_slurm_batch,
    get_slurm_batches,
)
from cstar.orchestration.adapter import StepToRunRequestAdapter
from cstar.orchestration.launch.common import (
    build_attempt_log_header,
    cancel_prior_attempt,
    is_foreign_handle,
    prior_of_this_run,
    resolve_prior_attempt,
    untracked_location,
    waits_on_replaced_dependency,
    warn_of_clobbered_output,
)
from cstar.orchestration.models import KeyValueStore
from cstar.orchestration.orchestration import (
    Launcher,
    ProcessHandle,
    RunRequestCommandFormatter,
    Status,
    Task,
)
from cstar.orchestration.state import StateRepository
from cstar.orchestration.utils import (
    ENV_CSTAR_SLURM_ACCOUNT,
    ENV_CSTAR_SLURM_GPU_ACCOUNT,
    ENV_CSTAR_SLURM_GPU_QUEUE,
    ENV_CSTAR_SLURM_MAX_WALLTIME,
    ENV_CSTAR_SLURM_QUEUE,
)
from cstar.system.manager import get_sysmgr

if t.TYPE_CHECKING:
    from cstar.orchestration.models import Workplan
    from cstar.orchestration.orchestration import LiveStep

log = get_logger(__name__)


class SlurmComputeSpec(BaseModel):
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
    """The priority of the job."""
    account_name: str = ""
    """The SLURM account to run the job under."""

    model_config: t.ClassVar[ConfigDict] = ConfigDict(
        extra="forbid", str_strip_whitespace=True
    )
    """Configure model to ignore empty strings.

    Unknown keys are rejected: they would otherwise be dropped silently, and a
    typo'd `num_gpus` would run a CPU job.
    """

    @model_validator(mode="after")
    def _single_node_needs_one_node(self) -> "SlurmComputeSpec":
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
    def _gpus_per_node_needs_gpus(self) -> "SlurmComputeSpec":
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
    def _gpus_need_tasks(self) -> "SlurmComputeSpec":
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
            ENV_CSTAR_SLURM_ACCOUNT
        ):
            environment[ENV_CSTAR_SLURM_ACCOUNT] = self.account_name

        if self.queue_name and self.queue_name != os.getenv(ENV_CSTAR_SLURM_QUEUE):
            environment[ENV_CSTAR_SLURM_QUEUE] = self.queue_name

        if self.max_walltime and self.max_walltime != os.getenv(
            ENV_CSTAR_SLURM_MAX_WALLTIME
        ):
            environment[ENV_CSTAR_SLURM_MAX_WALLTIME] = self.max_walltime

        return environment


class SlurmComputeAdapter(ConfiguredModelAdapter[KeyValueStore, SlurmComputeSpec]):
    """Adapts a `KeyValueStore` containing optional overrides into a `SlurmComputeSpec`."""

    def adapt(self, model: KeyValueStore) -> SlurmComputeSpec:
        """Adapt the input into a `SlurmComputeSpec`.

        Parameters
        ----------
        model : KeyValueStore
            The `KeyValueStore` to be adapted.

        Returns
        -------
        SlurmComputeSpec

        Raises
        ------
        CstarExpectationFailed
            If the input cannot be used to attempt adaptation.
        CstarAdaptationError
            If the input cannot be successfully adapted to the target type.
        """
        if not model:
            msg = "Compute overrides were not supplied to the SlurmComputeAdapter"
            raise CstarExpectationFailed(msg)

        overrides_ = t.cast("dict[str, str | int]", model.get("slurm", {}))
        if not overrides_:
            msg = "No SLURM overrides were supplied to the SlurmComputeAdapter"
            raise CstarExpectationFailed(msg)

        try:
            compute = SlurmComputeSpec.model_validate(overrides_)

            if not compute.model_dump(exclude_defaults=True):
                msg = "Non-default SLURM compute overrides were not specified."
                log.debug(msg)

            return compute
        except ValidationError as ex:
            msg = f"Unable to adapt model {model!r} into SlurmComputeSpec"
            raise CstarAdaptationError(msg) from ex


class SlurmHandle(ProcessHandle):
    """Handle enabling reference to a task running in SLURM."""

    status: Status = Status.Unsubmitted
    """The current status of the task."""


class SlurmLauncher(Launcher[SlurmHandle]):
    """A launcher that executes steps in a SLURM-enabled cluster."""

    name: t.ClassVar[str] = "slurm"
    """Value recorded as `ProcessHandle.launcher_name` on handles this launcher creates."""

    supports_foreign_dependencies: t.ClassVar[bool] = True
    """A SLURM job can depend on a job submitted by another run."""

    POST_SUBMIT_DELAY: t.Final[float] = 1.0
    """Delay after a submission to ensure status for a SLURM job can be queried."""

    @staticmethod
    def configured_queue() -> str:
        """Get the queue to use for SLURM jobs.

        Read from the environment variable `CSTAR_SLURM_QUEUE`.

        Returns
        -------
        str
            The queue to use for SLURM jobs.
        """
        return get_env_item(ENV_CSTAR_SLURM_QUEUE).value

    @staticmethod
    def configured_gpu_queue() -> str:
        """Get the queue to use for GPU SLURM jobs.

        Read from the environment variable `CSTAR_SLURM_GPU_QUEUE`.

        Returns
        -------
        str
            The queue to use for GPU jobs; empty when unset, in which case the
            system's registered GPU queue applies.
        """
        return get_env_item(ENV_CSTAR_SLURM_GPU_QUEUE).value

    @staticmethod
    def configured_gpu_account() -> str:
        """Get the account to charge for GPU SLURM jobs.

        Read from the environment variable `CSTAR_SLURM_GPU_ACCOUNT`.

        Returns
        -------
        str
            The account for GPU jobs; empty when unset, in which case GPU jobs
            use `configured_account()`.
        """
        return get_env_item(ENV_CSTAR_SLURM_GPU_ACCOUNT).value

    _SPEC_ENV: t.ClassVar[dict[str, str]] = {
        "account_name": ENV_CSTAR_SLURM_ACCOUNT,
        "queue_name": ENV_CSTAR_SLURM_QUEUE,
        "max_walltime": ENV_CSTAR_SLURM_MAX_WALLTIME,
    }
    """The `SlurmComputeSpec` field each `configured_*` environment variable backs.

    Only the CPU settings are listed: a GPU step takes its queue from the system
    when none is configured, so a workplan's CPU steps still need these set.
    """

    @classmethod
    def workplan_settings(cls, workplan: "Workplan") -> frozenset[str]:
        """Return the environment variables the workplan supplies SLURM values for.

        A variable counts as supplied when the workplan's
        `compute_environment.slurm` sets the matching field, or when every
        step's `compute_overrides.slurm` does. Overrides that do not form a
        valid spec supply nothing here; scheduling reports them.

        Parameters
        ----------
        workplan : Workplan
            The workplan about to run.

        Returns
        -------
        frozenset[str]
        """

        def supplied(store: KeyValueStore) -> set[str]:
            try:
                spec = SlurmComputeAdapter().adapt(store)
            except (CstarExpectationFailed, CstarAdaptationError):
                return set()
            return {var for field, var in cls._SPEC_ENV.items() if getattr(spec, field)}

        per_step = (
            set[str].intersection(
                *(supplied(s.compute_overrides) for s in workplan.steps)
            )
            if workplan.steps
            else set[str]()
        )
        return frozenset(supplied(workplan.compute_environment) | per_step)

    @staticmethod
    def configured_walltime() -> str:
        """Get the max-walltime to use for SLURM jobs.

        Read from the environment variable `CSTAR_SLURM_MAX_WALLTIME`.

        Returns
        -------
        str
            The max-walltime to use for SLURM jobs.
        """
        return get_env_item(ENV_CSTAR_SLURM_MAX_WALLTIME).value

    @staticmethod
    def configured_account() -> str:
        """Get the account to use for SLURM jobs.

        Read from the environment variable `CSTAR_SLURM_ACCOUNT`.

        Returns
        -------
        str
            The account to use for SLURM jobs.
        """
        return get_env_item(ENV_CSTAR_SLURM_ACCOUNT).value

    @staticmethod
    def _get_default_compute_spec(step: "LiveStep") -> SlurmComputeSpec:
        """Create the default CPU compute spec for SLURM.

        A GPU step does not use this default; see `_get_compute_spec`.

        `num_cpus` here is only a floor: the workplan transformer records
        each step's actual cpu requirement into
        `compute_overrides["slurm"]["num_cpus"]` at schedule time (read from
        the blueprint where it can be), and `_get_compute_spec` overlays
        those `compute_overrides` on top of this default. The launcher
        itself never inspects blueprint content, so this stays correct for
        both ordinary and deferred steps.

        Parameters
        ----------
        step : LiveStep
            The step being scheduled. Reserved for parity with the rest of
            the compute-spec API; not consulted for `num_cpus`.

        Returns
        -------
        SlurmComputeSpec
        """
        return SlurmComputeSpec(
            max_walltime=SlurmLauncher.configured_walltime(),
            queue_name=SlurmLauncher.configured_queue(),
            account_name=SlurmLauncher.configured_account(),
        )

    @staticmethod
    def _get_compute_spec(step: "LiveStep") -> SlurmComputeSpec:
        """Return a compute spec that has been customized with any
        overrides specified in the step.

        Parameters
        ----------
        step : LiveStep
            The step to use for configuring overrides

        Returns
        -------
        SlurmComputeSpec
        """
        overrides: SlurmComputeSpec | None = None
        if step.compute_overrides:
            try:
                overrides = SlurmComputeAdapter().adapt(step.compute_overrides)
            except CstarExpectationFailed:
                # overrides carry nothing for this launcher; keep the default
                msg = f"No SLURM overrides for step {step.name!r}; using defaults"
                log.debug(msg)
            except CstarAdaptationError as ex:
                # the default spec is only a 1-cpu floor; submitting with it
                # in place of the declared resources must fail, not warn
                msg = f"SLURM overrides did not result in valid compute spec: {step.compute_overrides}"
                raise CstarError(msg) from ex

        if overrides is None:
            return SlurmLauncher._get_default_compute_spec(step)

        # A GPU step is charged to the GPU account (else the CPU account) and
        # submitted to the GPU queue; with none configured the queue stays empty
        # and the job takes the system's registered GPU queue.
        default_compute = (
            SlurmComputeSpec(
                max_walltime=SlurmLauncher.configured_walltime(),
                queue_name=SlurmLauncher.configured_gpu_queue(),
                account_name=SlurmLauncher.configured_gpu_account()
                or SlurmLauncher.configured_account(),
            )
            if overrides.num_gpus > 0
            else SlurmLauncher._get_default_compute_spec(step)
        )
        return default_compute.model_copy(
            update=overrides.model_dump(exclude_defaults=True)
        )

    @staticmethod
    def _check_toolchain(step: "LiveStep") -> None:
        """Refuse a step whose application needs a toolchain this system lacks.

        The step's runner would stop in its setup on the compute node, after the
        job had waited in the queue; here it fails before submission. A CPU
        application needs nothing beyond the system's default profile.

        Parameters
        ----------
        step : LiveStep
            The step about to be submitted.

        Raises
        ------
        CstarError
            If the system registers no toolchain of the kind the step's
            application builds and runs with (e.g. ``gpu`` on Anvil).
        """
        toolchain = get_application(step.application).toolchain
        if toolchain == "cpu":
            return
        try:
            get_sysmgr().toolchain(toolchain)
        except CstarError as ex:
            msg = (
                f"Step {step.name!r} ({step.application}) cannot run here: {ex}. "
                f"Submit it from a system with a {toolchain} toolchain (see the "
                "supported machines in the deployment docs)."
            )
            raise CstarError(msg) from ex

    @staticmethod
    def adapt_step(
        step: "LiveStep",
        dependencies: list[SlurmHandle],
    ) -> SchedulerJob:
        """Create a `SchedulerJob` that will execute the desired command for a
        `Step` while also waiting for any dependencies to complete.

        Returns
        -------
        str

        Raises
        ------
        CstarError
            If the step's application needs a toolchain the system lacks.
        """
        SlurmLauncher._check_toolchain(step)
        compute = SlurmLauncher._get_compute_spec(step)

        job_dep_ids = [d.pid for d in dependencies]
        request_adapter = StepToRunRequestAdapter()
        run_request = request_adapter.adapt(step)
        if compute.environment:
            run_request.environment.update(compute.environment)

        command = RunRequestCommandFormatter().format(run_request)

        return create_scheduler_job(
            commands=command,
            account_key=compute.account_name,
            cpus=compute.num_cpus,
            nodes=compute.num_nodes,
            cpus_per_node=compute.cpus_per_node,
            single_node=compute.single_node,
            gpus=compute.num_gpus,
            gpus_per_node=compute.gpus_per_node,
            script_path=step.script_path,
            run_path=step.script_path.parent,
            job_name=step.safe_name,
            output_file=step.log_path,
            queue_name=compute.queue_name,
            walltime=compute.max_walltime,
            depends_on=job_dep_ids,
        )

    @staticmethod
    async def _submit(
        step: "LiveStep",
        dependencies: list[SlurmHandle],
        *,
        after_pre_run: bool = False,
    ) -> SlurmHandle:
        """Submit a step to SLURM as a new batch allocation.

        Parameters
        ----------
        step : LiveStep
            The step to submit to SLURM.
        dependencies : list[SlurmHandle]
            The list of tasks that must complete prior to execution of the submitted Step.
        after_pre_run : bool
            Whether this submission launches a real run from a completed pre-run.

        Returns
        -------
        SlurmHandle
            A ProcessHandle identifying the newly submitted job.
        """
        step.script_path.parent.mkdir(parents=True, exist_ok=True)
        step.log_path.parent.mkdir(parents=True, exist_ok=True)

        run_id = os.getenv(ENV_CSTAR_RUNID, "")
        rotated_log = rotate_file(step.log_path)
        header = build_attempt_log_header(
            step.name,
            run_id,
            rotated_log,
            resume=step.resume,
            after_pre_run=after_pre_run,
        )
        step.log_path.write_text(header)

        job = SlurmLauncher.adapt_step(step, dependencies)
        short_command = job.commands.replace("\n", "")[:40]  # shorten and omit newlines

        msg = f"Submitting command `{short_command}...` for step `{step.name}`."
        log.debug(msg)
        job.submit()
        # stamped before the delay below, which can run to seconds
        submitted_at = utc_now()

        if job.id:
            # introduce slight delay so `sacct` queries can locate this job
            await asyncio.sleep(SlurmLauncher.POST_SUBMIT_DELAY)

            log.debug("Submission of `%s` created Job ID `%s`", step.name, job.id)
            return SlurmHandle(
                pid=str(job.id),
                name=step.name,
                run_id=run_id,
                launcher_name=SlurmLauncher.name,
                pre_run=step.pre_run,
                submitted_at=submitted_at,
            )

        msg = f"Unable to retrieve job ID for step `{step.name}`. Job `{job}` failed"
        raise RuntimeError(msg)

    @staticmethod
    async def _prune_completed_dependencies(
        dependencies: list[SlurmHandle],
    ) -> list[SlurmHandle]:
        """Remove dependencies whose SLURM jobs have already completed successfully.

        SLURM cannot use dependencies on previously completed jobs: submitting
        with `--dependency=afterok:<jobid>` referencing a job that already
        finished (e.g. a step satisfied by a prior run and not resubmitted)
        causes the submission to fail or the job to be killed for an invalid
        dependency. Such dependencies are already satisfied and can be dropped.

        Parameters
        ----------
        dependencies : list[SlurmHandle]
            The dependency handles for a step about to be submitted.

        Returns
        -------
        list[SlurmHandle]
            The dependencies whose jobs have not yet completed.
        """
        if not dependencies:
            return dependencies

        batch_map = await get_slurm_batches([d.pid for d in dependencies])
        successes = {
            k for k, v in batch_map.items() if v.status == ExecutionStatus.COMPLETED
        }

        if not successes:
            return dependencies

        satisfied = {d.pid for d in dependencies}.intersection(successes)
        msg = f"Dependencies previously satisfied: {', '.join(sorted(satisfied))}"
        log.info(msg)

        # only keep dependencies that are not already satisfied
        return [d for d in dependencies if d.pid not in successes]

    @classmethod
    async def launch(
        cls,
        step: "LiveStep",
        dependencies: list[SlurmHandle],
        *,
        run_uuid: str,
    ) -> Task[SlurmHandle]:
        """Launch a step in SLURM.

        Parameters
        ----------
        step : LiveStep
            The step to submit to SLURM.
        dependencies : list[SlurmHandle]
            The list of tasks that must complete prior to execution of the submitted Step.
        run_uuid : str
            The uuid of the run's manifest; see `Launcher.launch`.

        Returns
        -------
        Task[SlurmHandle]
            A Task containing information about the newly submitted job.

        Raises
        ------
        CstarExpectationFailed
            If a prior attempt still in progress is replaced and cannot be
            cancelled (see `cancel_prior_attempt`).
        """
        state_repo = StateRepository()

        prior_handle = prior_of_this_run(
            await state_repo.get_sentinel(step.name, SlurmHandle), run_uuid
        )
        submit_fn = SlurmLauncher._submit
        last_status: Status = Status.Unsubmitted
        reuse_prior: bool = False

        if prior_handle:
            # use persisted task as sentinel only; query SLURM for up-to-date status
            last_status = await SlurmLauncher.query_status(prior_handle)
            untracked = untracked_location(prior_handle, cls.name)
            reuse_prior = resolve_prior_attempt(
                step,
                last_status,
                prior_pre_run=prior_handle.pre_run,
                prior_untracked=untracked,
                replaced_dependency=waits_on_replaced_dependency(
                    prior_handle, dependencies
                ),
            )
            if not reuse_prior and Status.is_in_progress(last_status):
                await cancel_prior_attempt(cls, step, prior_handle, untracked=untracked)

        if not reuse_prior or not prior_handle:
            dependencies = await cls._prune_completed_dependencies(dependencies)
            handle = await submit_fn(
                step,
                dependencies,
                after_pre_run=bool(
                    prior_handle and prior_handle.pre_run and not step.pre_run
                ),
            )
            warn_of_clobbered_output(step, handle, f"scancel {handle.pid}")
        else:
            handle = prior_handle
            handle.status = last_status

        return Task(
            step=step,
            handle=handle,
        )

    @staticmethod
    def _map_status(status: ExecutionStatus) -> Status:
        """Map SLURM execution status to CSTAR status.

        Parameters
        ----------
        status : ExecutionStatus
            The raw SLURM status.

        Returns
        -------
        Status
            The C-Star status.
        """
        match status:
            case ExecutionStatus.PENDING:
                return Status.Submitted
            case (
                ExecutionStatus.RUNNING | ExecutionStatus.ENDING | ExecutionStatus.HELD
            ):
                return Status.Running
            case ExecutionStatus.COMPLETED:
                return Status.Done
            case ExecutionStatus.CANCELLED | ExecutionStatus.TIMEOUT:
                return Status.Cancelled
            case ExecutionStatus.FAILED:
                return Status.Failed
            case _:
                return Status.Unsubmitted

    @classmethod
    async def query_status(
        cls,
        item: Task[SlurmHandle] | SlurmHandle,
    ) -> Status:
        """Retrieve the status of an item.

        Parameters
        ----------
        item : Task[SlurmHandle] | SlurmHandle
            An item with a handle to be used to execute a status query.

        Returns
        -------
        Status
            The current status of the item.
        """
        handle = item.handle if isinstance(item, Task) else item
        if is_foreign_handle(handle, cls.name):
            msg = (
                f"Handle for {handle.name!r} was created by the "
                f"{handle.launcher_name!r} launcher; using its persisted status"
            )
            log.debug(msg)
            return handle.status

        batch = await get_slurm_batch(handle.pid)
        exec_status = batch.status

        msg = f"Retrieved status `{exec_status}` for SLURM job `{handle.pid}`"
        log.trace(msg)

        return SlurmLauncher._map_status(exec_status)

    @classmethod
    async def update_status(
        cls,
        item: Task[SlurmHandle] | SlurmHandle,
    ) -> tuple[bool, SlurmHandle]:
        """Query and update the status for a running task.

        Parameters
        ----------
        item : Task[SlurmHandle] | SlurmHandle
            An item with a handle to be used to execute a status query.

        Returns
        -------
        Task[SlurmHandle] | SlurmHandle
        """
        handle = item.handle if isinstance(item, Task) else item
        prior = handle.status
        current = await SlurmLauncher.query_status(item)

        if changed := (prior != current):
            handle.status = current

        return changed, handle

    @classmethod
    async def cancel(cls, item: Task[SlurmHandle]) -> Task[SlurmHandle]:
        """Cancel a task, if possible.

        Parameters
        ----------
        item : Task[SlurmHandle]
            A task to cancel.

        Returns
        -------
        Task[SlurmHandle]
            The task after the cancellation attempt has completed.
        """
        handle = item.handle

        try:
            _run_cmd(
                f"scancel {handle.pid}",
                cwd=None,
                raise_on_error=True,
                msg_post=f"Job {handle.pid} cancelled",
                msg_err="Non-zero exit code when cancelling job.",
            )
            item.status = Status.Cancelled
        except RuntimeError as exc:
            log.warning(
                "Unable to cancel job %s: %s", handle.pid, " ".join(str(exc).split())
            )

        return item

    @classmethod
    def handle_klass(cls) -> type[SlurmHandle]:
        return SlurmHandle
