import argparse
import dataclasses
import os
import socket
import threading
import typing as t
from pathlib import Path
from urllib.parse import urlsplit

from cstar.applications.core import (
    HasApplication,
    RunnerRequest,
    RunnerResult,
    RunnerState,
    XRunner,
    get_application,
)
from cstar.base.env import ENV_CSTAR_LOG_LEVEL, ENV_CSTAR_RUNID, get_env_item
from cstar.base.log import LogLevelChoices, get_logger
from cstar.base.provenance import package_versions, system_name
from cstar.base.utils import utc_now
from cstar.entrypoint.service import Service
from cstar.entrypoint.utils import (
    ARG_BUILD_PINS,
    ARG_CLOBBER,
    ARG_CLOBBER_HELP,
    ARG_DIRECTIVES_URI_LONG,
    ARG_DIRECTIVES_URI_SHORT,
    ARG_LOGLEVEL_HELP,
    ARG_LOGLEVEL_LONG,
    ARG_LOGLEVEL_SHORT,
    ARG_PRE_RUN,
    ARG_PRE_RUN_HELP,
    ARG_REBUILD_REQUEST,
    ARG_RESUME,
    ARG_RESUME_HELP,
    ARG_STEP,
    ARG_STEP_HELP,
    ARG_URI_LONG,
    ARG_URI_SHORT,
)
from cstar.execution.handler import ExecutionStatus
from cstar.orchestration.manifest import (
    DOCUMENT_READ_ERRORS,
    ExecutionFacts,
    StepProgress,
    StepRecord,
    expand_artifacts,
    merge_products,
    read_step_progress,
    write_step_progress,
    write_step_record,
)
from cstar.orchestration.models import BlueprintIdentity
from cstar.system.scheduler import slurm_job_id

if t.TYPE_CHECKING:
    from collections.abc import Mapping
    from datetime import datetime

    from cstar.entrypoint.config import ServiceConfiguration
    from cstar.orchestration.manifest import Product
    from cstar.orchestration.models import Blueprint


log = get_logger(__name__)

TBlueprint = t.TypeVar("TBlueprint", bound=HasApplication)


def _count(environ: "Mapping[str, str]", name: str) -> int:
    """Read a count from an environment variable.

    A record that says what ran a step must never change the outcome of the
    run, so a value that is not an integer, such as `2(x3)`, is logged and
    counts as not reported.

    Parameters
    ----------
    environ : Mapping[str, str]
        The process's environment variables.
    name : str
        The variable to read.

    Returns
    -------
    int
        The count; zero when the variable is unset, empty or not an integer.
    """
    value = environ.get(name, "").strip()
    if not value:
        return 0
    try:
        return int(value)
    except ValueError:
        log.debug(f"Ignoring {name}={value!r}: it is not a count")
        return 0


def _nodefile_hosts(environ: "Mapping[str, str]") -> list[str]:
    """Read the host lines of the file `PBS_NODEFILE` names.

    A missing or unreadable file gives no hosts: the record of what ran a step
    must never change the outcome of the run.

    Parameters
    ----------
    environ : Mapping[str, str]
        The process's environment variables.

    Returns
    -------
    list[str]
        The non-empty lines, one per MPI rank when the job set `mpiprocs`.
    """
    path = environ.get("PBS_NODEFILE", "")
    if not path:
        return []
    try:
        lines = Path(path).read_text().splitlines()
    except OSError as ex:
        log.debug(f"Ignoring PBS_NODEFILE={path!r}: {ex}")
        return []
    return [line.strip() for line in lines if line.strip()]


def _pbs_facts(
    environ: "Mapping[str, str]", job_id: str, host: str, pid: int
) -> ExecutionFacts:
    """Describe a PBS job's allocation from its environment.

    The PBS variables are a best guess, unverified on a PBS machine: `NCPUS` is
    the CPUs of the chunk on the first node, and the node file lists a host once
    per MPI rank.

    Parameters
    ----------
    environ : Mapping[str, str]
        The process's environment variables.
    job_id : str
        The value of `PBS_JOBID`.
    host : str
        This machine's host name.
    pid : int
        This process's id.

    Returns
    -------
    ExecutionFacts
    """
    hosts = _nodefile_hosts(environ)
    return ExecutionFacts(
        scheduler="pbs",
        job_id=job_id,
        host=host,
        pid=pid,
        nodes=len(set(hosts)),
        tasks=len(hosts),
        cpus=_count(environ, "NCPUS"),
        partition=environ.get("PBS_QUEUE", ""),
        account=environ.get("PBS_ACCOUNT", ""),
    )


def execution_facts(environ: "Mapping[str, str]") -> ExecutionFacts:
    """Describe what is running this process, from its environment.

    Inside a SLURM job, including a standalone run in an `salloc`, the facts are
    the allocation the job was granted. Inside a PBS job, they are read from
    the PBS variables and the job's node file. Outside either, the step runs as
    a local process: its record says so and leaves the counts at zero, since the
    step does not know the compute it was asked for.

    Parameters
    ----------
    environ : Mapping[str, str]
        The process's environment variables.

    Returns
    -------
    ExecutionFacts
    """
    host = socket.gethostname()
    pid = os.getpid()

    if not (job_id := slurm_job_id(environ)):
        if pbs_id := environ.get("PBS_JOBID", ""):
            return _pbs_facts(environ, pbs_id, host, pid)
        return ExecutionFacts(scheduler="local", host=host, pid=pid)

    return ExecutionFacts(
        scheduler="slurm",
        job_id=job_id,
        host=host,
        pid=pid,
        nodes=_count(environ, "SLURM_JOB_NUM_NODES"),
        tasks=_count(environ, "SLURM_NTASKS"),
        cpus=_count(environ, "SLURM_CPUS_ON_NODE"),
        partition=environ.get("SLURM_JOB_PARTITION", ""),
        account=environ.get("SLURM_JOB_ACCOUNT", ""),
    )


@dataclasses.dataclass(frozen=True)
class _StartFacts:
    """The facts of a step's record that cannot change once the step has started.

    They are read once at startup so that the record written when a termination
    signal arrives needs no more work than the products reported so far.
    """

    system: str
    """The C-Star system the step runs on."""
    versions: dict[str, str]
    """The installed versions of the packages that produced the step."""
    execution: ExecutionFacts
    """What is running the step: the scheduler and the allocation it was granted."""
    blueprint: BlueprintIdentity
    """The application, name and content hash of the blueprint."""
    blueprint_schema_version: str
    """The schema version of the blueprint."""
    blueprint_file: str
    """The blueprint's file within the step root; empty when it is not there."""


class BlueprintRunner(Service, XRunner[TBlueprint]):
    """A service that executes a blueprint."""

    _request: RunnerRequest[TBlueprint]
    """The instigating request."""
    _result: RunnerResult[TBlueprint]
    """The result produced by the application."""
    _started_at: "datetime | None"
    """When the service started, recorded as the start of the step."""
    products: "list[Product]"
    """The products the application reports while it runs."""
    _outcome: ExecutionStatus | None
    """How the step ended, decided once at the first shutdown."""
    _start_facts: _StartFacts | None
    """The record facts read at startup; `None` when they could not be read."""
    _signal_cancel: bool
    """Whether the shutdown in progress was requested by a termination signal."""
    _recording: threading.Lock
    """Held by the first shutdown, which alone decides and records the outcome."""

    def __init__(
        self,
        request: RunnerRequest[TBlueprint],
        service_cfg: "ServiceConfiguration",
    ) -> None:
        """Initialize the instance with the supplied configuration.

        Parameters
        ----------
        request: RunnerRequest[TBlueprint]
            A request containing information about the blueprint to run.
        service_cfg: ServiceConfiguration
            Configuration for modifying behavior of the service process.
        """
        Service.__init__(self, service_cfg)
        self._request = request
        self._result = RunnerResult(
            request,
            RunnerState(ExecutionStatus.UNSUBMITTED),
        )
        self.products = []
        self._started_at = None
        self._outcome = None
        self._start_facts = None
        self._signal_cancel = False
        self._recording = threading.Lock()

    @property
    def request(self) -> RunnerRequest[TBlueprint]:
        return self._request

    @property
    def state(self) -> RunnerState:
        return self._result.states[-1]

    @property
    def result(self) -> RunnerResult[TBlueprint]:
        return self._result

    @property
    def blueprint(self) -> TBlueprint:
        return self._request.blueprint

    @property
    def blueprint_uri(self) -> str:
        """Return the URI of the blueprint to run."""
        return self._request.blueprint_uri

    def _decide_outcome(self) -> ExecutionStatus:
        """Decide how the step ended from the states recorded so far.

        Returns
        -------
        ExecutionStatus
            The current status, except that a completion that follows an error
            counts as a failure.
        """
        status = self.state.status
        if status == ExecutionStatus.COMPLETED and self.result.errors:
            return ExecutionStatus.FAILED
        return status

    @property
    def outcome(self) -> ExecutionStatus:
        """How the step ended, as its record says.

        The outcome is decided once, when the service first shuts down, and
        does not change afterward even if the application later reports
        another state. Before that, it is what the recorded states say now.
        """
        if self._outcome is not None:
            return self._outcome
        return self._decide_outcome()

    def _log_disposition(self) -> None:
        """Log how the step ended."""
        outcome = self.outcome

        if outcome == ExecutionStatus.COMPLETED:
            self.log.info("Simulation completed successfully.")
        elif outcome == ExecutionStatus.FAILED:
            err_clause = ""
            if self.result.errors:
                err_clause = f" Errors: {', '.join(self.result.errors)}"
            msg = f"Simulation failed.{err_clause}"
            self.log.error(msg)  # raise SimulationError(err_clause)
        else:
            msg = f"Simulation ended with status: {outcome}."
            self.log.warning(msg)

    def _blueprint_file(self, root: Path) -> str:
        """Locate the blueprint this run loaded within the step root.

        Parameters
        ----------
        root : Path
            The step root, the blueprint's effective working directory.

        Returns
        -------
        str
            The POSIX path of the blueprint relative to `root`; empty for a
            remote blueprint or one outside `root`.
        """
        uri = self.blueprint_uri.strip()
        if not uri or urlsplit(uri).scheme:
            return ""

        path = Path(uri).expanduser().resolve()
        root = root.resolve()
        return path.relative_to(root).as_posix() if path.is_relative_to(root) else ""

    def _read_start_facts(self) -> _StartFacts:
        """Read the facts of the step's record that do not change during the run.

        Returns
        -------
        _StartFacts
        """
        bp = t.cast("Blueprint", self.blueprint)
        return _StartFacts(
            system=system_name(),
            versions=package_versions(),
            execution=execution_facts(os.environ),
            blueprint=BlueprintIdentity.of(bp),
            blueprint_schema_version=bp.schema_version,
            blueprint_file=self._blueprint_file(bp.effective_working_dir),
        )

    def _write_step_progress(self, phase: t.Literal["started", "staged"]) -> None:
        """Write the progress marker beside the step's record.

        Best effort: a marker that cannot be written (the blueprint did not
        load, the directory is unwritable) is logged and skipped, and never
        changes the outcome of the run.

        A resumed attempt that finds the directory already marked `staged` keeps
        it `staged` (and its `staged_at`) under its own execution facts: its
        working directory is still ready to resume from, and a marker that went
        back to `started` would send the next `--resume` to a start over that
        deletes the output if this attempt died before `attach`. So does an
        attempt stopped before it marks its start, which then sets nothing up
        (`_stopping`); with no `staged` marker it writes `started`, so the next
        `--resume` starts over rather than attach to a directory never set up.

        Parameters
        ----------
        phase : {"started", "staged"}
            How far the step got.
        """
        try:
            bp = t.cast("Blueprint", self.blueprint)
            staged_at = utc_now() if phase == "staged" else None
            if phase == "started" and (
                self.request.resume or self._stop_event.is_set()
            ):
                try:
                    prior = read_step_progress(bp.effective_working_dir, tolerant=True)
                except DOCUMENT_READ_ERRORS:
                    prior = None
                if prior is not None and prior.phase == "staged":
                    phase, staged_at = "staged", prior.staged_at
            # only the execution facts are needed, so a failure to read the others
            # (the system, the package versions) does not cost the marker
            execution = (
                self._start_facts.execution
                if self._start_facts
                else execution_facts(os.environ)
            )
            started_at = self._started_at or utc_now()
            write_step_progress(
                bp.effective_working_dir,
                StepProgress(
                    run_id=os.getenv(ENV_CSTAR_RUNID, ""),
                    step=self.request.step or bp.name,
                    execution=execution,
                    started_at=started_at,
                    phase=phase,
                    staged_at=staged_at,
                ),
            )
        except Exception as ex:
            self.log.warning(f"Unable to write the step progress marker: {ex}")

    def _mark_staged(self) -> None:
        """Record that the step's working directory is ready to resume from.

        An application that can resume a step calls this once its working
        directory is ready for `attach`, so that `--resume` picks the step up
        in place only when that held.
        """
        self._write_step_progress("staged")

    def _write_step_record(self, outcome: ExecutionStatus) -> None:
        """Record what this step did in its working directory.

        A normal shutdown records the products its application declares merged
        with those reported while it ran. A shutdown for a termination signal
        records only the products reported so far: the scheduler allows seconds
        between the signal and a kill, too little to search a large step root.

        A record that cannot be written (the blueprint did not load, the
        directory is unwritable) is logged and skipped: it never changes the
        outcome of the run.

        Parameters
        ----------
        outcome : ExecutionStatus
            How the step ended.
        """
        try:
            bp = t.cast("Blueprint", self.blueprint)
            root = bp.effective_working_dir
            facts = self._start_facts or self._read_start_facts()
            products = list(self.products)
            if not self._signal_cancel:
                try:
                    declared = expand_artifacts(
                        root, get_application(bp.application).artifacts(bp)
                    )
                    products = merge_products(declared, self.products)
                except Exception as ex:
                    self.log.warning(f"Unable to expand the declared products: {ex}")
            record = StepRecord(
                run_id=os.getenv(ENV_CSTAR_RUNID, ""),
                step=self.request.step or bp.name,
                application=bp.application,
                blueprint=facts.blueprint,
                blueprint_schema_version=facts.blueprint_schema_version,
                blueprint_file=facts.blueprint_file,
                outcome=str(outcome),
                start_at=self._started_at,
                finished_at=utc_now(),
                system=facts.system,
                versions=facts.versions,
                execution=facts.execution,
                products=products,
                errors=list(self.result.errors),
            )
            path = write_step_record(root, record)
            self.log.debug(f"Wrote the step record to {path}")
        except Exception as ex:
            self.log.warning(f"Unable to write the step record: {ex}")

    @t.override
    def _can_shutdown(self) -> bool:
        """Determine if the service can shutdown.

        Returns
        -------
        bool
            `True` if the service can shutdown, `False` otherwise.
        """
        if ExecutionStatus.is_terminal(self.state.status) or self.state.errors:
            msg = f"BlueprintRunner reached a terminal state {str(self.state.status)!r}"
            self.log.info(msg)
            return True

        return False

    @t.override
    def _on_start(self) -> None:
        """Prepare the runner for execution.

        Performs validation of arguments received via CLI.
        """
        self._started_at = utc_now()
        super()._on_start()
        if not self.blueprint_uri:
            msg = "No blueprint URI provided"
            raise ValueError(msg)

        # best effort: the record is still written, with these read late
        try:
            self._start_facts = self._read_start_facts()
        except Exception as ex:
            self.log.warning(f"Unable to read the facts of the step record: {ex}")

        self._write_step_progress("started")

    @t.override
    async def _on_iteration(self) -> None:
        """Execute an application as specified in the blueprint."""
        try:
            self._result = await self.run()
        except Exception as ex:
            msg = f"An error occurred while running blueprint: {self.blueprint_uri!r}"
            self.log.exception(msg)
            self.add_state(ExecutionStatus.FAILED, [msg, str(ex)])

    @t.override
    def _on_error(self, ex: Exception) -> None:
        """Record an exception that escaped the service loop as a failure."""
        msg = f"The service failed while running blueprint: {self.blueprint_uri!r}"
        self.add_state(ExecutionStatus.FAILED, [msg, str(ex)])

    @t.override
    def _on_shutdown(self) -> None:
        """Perform actions required when shutting down the service.

        By default, a `BlueprintRunner` decides the step's outcome, records it
        in its working directory and logs the work disposition before shutdown.
        It does so once: a signal can shut the service down while the
        interrupted application is still reporting, and the first outcome
        stands.
        """
        # a non-blocking acquire is one step a signal handler cannot split, so a
        # shutdown the handler runs mid-way through this one returns at once
        if not self._recording.acquire(blocking=False):
            return
        self._outcome = self._decide_outcome()
        self._write_step_record(self._outcome)
        self._log_disposition()

    @t.override
    def _cancel(self) -> None:
        """Handle a request to cancel the service."""
        self._signal_cancel = True
        self.add_state(
            ExecutionStatus.CANCELLED,
            ["The service was terminated on demand. Shutting down..."],
        )
        super()._cancel()

    def add_state(
        self,
        status: ExecutionStatus,
        errors: str | list[str] | None = None,
    ) -> RunnerState:
        """Create a RunnerResult instance and store the value.

        Uses

        Returns
        -------
        RunnerResult
        """
        if ExecutionStatus.is_terminal(status):
            self._stop_event.set()

        if isinstance(errors, str) and errors:
            errors = [errors]

        self.result.add_state(RunnerState(status, errors or []))
        return self.result.state


def create_parser() -> argparse.ArgumentParser:
    """Create a parser for CLI arguments expected by a blueprint runner.

    Returns
    -------
    argparse.ArgumentParser
        An argument parser configured with the expected arguments for the
        blueprint runner service.
    """
    parser = argparse.ArgumentParser(
        description="Run a c-star simulation.",
        exit_on_error=True,
    )
    parser.add_argument(
        ARG_URI_SHORT,
        ARG_URI_LONG,
        type=str,
        required=True,
        help="The URI of a blueprint.",
    )
    parser.add_argument(
        ARG_LOGLEVEL_SHORT,
        ARG_LOGLEVEL_LONG,
        default=get_env_item(ENV_CSTAR_LOG_LEVEL).value,
        type=str.upper,
        required=False,
        help=ARG_LOGLEVEL_HELP,
        choices=list(LogLevelChoices),
    )
    parser.add_argument(
        ARG_DIRECTIVES_URI_LONG,
        ARG_DIRECTIVES_URI_SHORT,
        type=str,
        required=False,
        help="The URI of a file containing directive configuration.",
    )
    parser.add_argument(
        ARG_RESUME,
        action="store_true",
        help=ARG_RESUME_HELP,
    )
    parser.add_argument(
        ARG_PRE_RUN,
        action="store_true",
        help=ARG_PRE_RUN_HELP,
    )
    parser.add_argument(
        ARG_BUILD_PINS,
        type=Path,
        default=None,
        help=argparse.SUPPRESS,
    )
    parser.add_argument(
        ARG_REBUILD_REQUEST,
        type=str,
        default="",
        help=argparse.SUPPRESS,
    )
    parser.add_argument(
        ARG_CLOBBER,
        action="store_true",
        help=ARG_CLOBBER_HELP,
    )
    parser.add_argument(
        ARG_STEP,
        type=str,
        default="",
        required=False,
        help=ARG_STEP_HELP,
    )
    return parser
