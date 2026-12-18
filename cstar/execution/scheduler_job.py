import asyncio
import enum
import json
import os
import re
import shlex
import subprocess
import typing as t
from abc import ABC, abstractmethod
from collections import defaultdict
from collections.abc import Iterable, Iterator, Mapping
from datetime import datetime, timedelta
from math import ceil
from pathlib import Path

from pydantic import BaseModel, Field, PrivateAttr

from cstar.base.env import ENV_CSTAR_SLURM_DISABLE_MT
from cstar.base.exceptions import CstarError
from cstar.base.feature import is_flag_enabled
from cstar.base.log import get_logger
from cstar.base.utils import _run_cmd, utc_now
from cstar.execution.handler import ExecutionHandler, ExecutionStatus
from cstar.orchestration.utils import (
    ENV_CSTAR_SCHEDULER_ACCOUNT,
    ENV_CSTAR_SCHEDULER_QUEUE,
)
from cstar.system.environment import SchedulerSettingsBase
from cstar.system.manager import get_sysmgr
from cstar.system.scheduler import (
    PBSScheduler,
    SlurmPartition,
    SlurmQOS,
    SlurmScheduler,
    parse_walltime,
)

if t.TYPE_CHECKING:
    from cstar.system.scheduler import Queue, Scheduler

log = get_logger(__name__)


sacct_status_map = defaultdict(
    lambda: ExecutionStatus.UNKNOWN,
    {
        "PENDING": ExecutionStatus.PENDING,
        "RUNNING": ExecutionStatus.RUNNING,
        "COMPLETED": ExecutionStatus.COMPLETED,
        "CANCELLED": ExecutionStatus.CANCELLED,
        "FAILED": ExecutionStatus.FAILED,
        "TIMEOUT": ExecutionStatus.TIMEOUT,
        "OUT_OF_MEMORY": ExecutionStatus.FAILED,
        "NODE_FAIL": ExecutionStatus.FAILED,
        "BOOT_FAIL": ExecutionStatus.FAILED,
        "PREEMPTED": ExecutionStatus.CANCELLED,
        "DEADLINE": ExecutionStatus.TIMEOUT,
        "REQUEUED": ExecutionStatus.PENDING,
        "SUSPENDED": ExecutionStatus.HELD,
        "RESIZING": ExecutionStatus.RUNNING,
        "COMPLETING": ExecutionStatus.ENDING,
        "CONFIGURING": ExecutionStatus.RUNNING,
    },
)
"""Map SLURM job state names, as `sacct` and `squeue` print them, to ExecutionStatus."""


PBS_FINISHED_STATES: t.Final = frozenset({"F", "X"})
"""The `job_state` of a PBS job that has ended (`X`: an array subjob).

Its row in `pbs_status_map` follows from its substate and exit status; see
`pbs_execution_status`.
"""

PBS_SUBSTATE_TERMINATED: t.Final = 91
"""The `substate` of a finished PBS job that a delete request ended.

OpenPBS `JOB_SUBSTATE_TERMINATED`; the server sets it for a `qdel` of a running
or a queued job (`src/server/req_delete.c`), and it keeps `Exit_status` as the
job had it: none for a job that never ran, 271 (256 + SIGTERM) for one `qdel`
killed, and 0 for one whose script had already finished when the `qdel` landed.
"""

PBS_EXIT_WALLTIME: t.Final = -29
"""The `Exit_status` of a PBS job killed for running past its walltime.

OpenPBS `JOB_EXEC_KILL_WALLTIME` (`src/resmom/mom_main.c`).
"""

pbs_status_map: t.Final[Mapping[str, ExecutionStatus]] = {
    # job_state letters: PBS Pro Reference Guide, "Job States"; OpenPBS
    # src/include/job.h, JOB_STATE_LTR_*
    "Q": ExecutionStatus.PENDING,  # queued
    "W": ExecutionStatus.PENDING,  # waiting for its start time (`qsub -a`)
    "T": ExecutionStatus.PENDING,  # in transit to a new location
    # moved to another server, which C-Star does not ask: waiting on it is safe,
    # submitting the step again could run it twice
    "M": ExecutionStatus.PENDING,
    "H": ExecutionStatus.HELD,  # held; a job waiting on its afterok dependencies
    "R": ExecutionStatus.RUNNING,
    "B": ExecutionStatus.RUNNING,  # an array job with a subjob started
    "S": ExecutionStatus.RUNNING,  # suspended after it started (preempted)
    "U": ExecutionStatus.RUNNING,  # suspended because its workstation is busy
    "E": ExecutionStatus.ENDING,  # exiting after having run
    # a finished job (job_state F, or X), in the order `pbs_execution_status`
    # reads them:
    # the script finished, even if a `qdel` landed as it exited (substate 91)
    "finished:exit-0": ExecutionStatus.COMPLETED,
    "finished:deleted": ExecutionStatus.CANCELLED,  # substate 91: `qdel`
    # it never ran, e.g. its afterok dependency failed
    "finished:no-exit-status": ExecutionStatus.CANCELLED,
    "finished:walltime": ExecutionStatus.TIMEOUT,  # Exit_status -29
    # any other Exit_status: the script's own non-zero code, 256 + n for a job
    # killed by signal n, or a negative JOB_EXEC_* code for a job PBS could not run
    "finished:exit-other": ExecutionStatus.FAILED,
}
"""Map what PBS reports for a job to its `ExecutionStatus`.

Checked against `qstat -x -f -F json` output captured on NCAR's Derecho (PBS
2024.1.6) in December 2026: every row below was seen there, except the letters
`W`, `T`, `M`, `B`, `S`, `U` and `X`, which come from PBS Pro's documentation and
the OpenPBS source. The captures are in
`cstar/tests/unit_tests/execution/fixtures/pbs/`.

A state missing from the table, or a job the server has forgotten, reads as
`ExecutionStatus.UNKNOWN`: the server did not say. A launcher keeps the status it
last recorded for such a job, and never reads it as unsubmitted, which would
submit a step that may still be running.
"""


def pbs_execution_status(
    job_state: str,
    substate: int | None,
    exit_status: int | None,
) -> ExecutionStatus:
    """Read a PBS job's `ExecutionStatus` from `pbs_status_map`.

    Parameters
    ----------
    job_state : str
        The job's `job_state` letter.
    substate : int or None
        The job's `substate`, if reported.
    exit_status : int or None
        The job's `Exit_status`, if reported.

    Returns
    -------
    ExecutionStatus
    """
    if job_state not in PBS_FINISHED_STATES:
        return pbs_status_map.get(job_state, ExecutionStatus.UNKNOWN)

    if exit_status == 0:
        key = "finished:exit-0"
    elif substate == PBS_SUBSTATE_TERMINATED:
        key = "finished:deleted"
    elif exit_status is None:
        key = "finished:no-exit-status"
    elif exit_status == PBS_EXIT_WALLTIME:
        key = "finished:walltime"
    else:
        key = "finished:exit-other"
    return pbs_status_map[key]


class SacctFieldMeta(enum.Enum):
    STEP_ID = ("JobID", 20)
    JOB_NAME = ("JobName", 100)
    SUBMIT_TS = ("Submit", 20)
    START_TS = ("Start", 20)
    END_TS = ("End", 20)
    RAW_STATE = ("State", 30)

    @staticmethod
    def as_format_string() -> str:
        return ",".join(f"{x.value[0]}%{x.value[1]}" for x in SacctFieldMeta)


class SlurmStep(BaseModel):
    """Metadata for a SLURM job submission."""

    step_id: t.Annotated[str, Field(alias="JobID")]
    """The SLURM job-id."""
    job_name: t.Annotated[str, Field(alias="JobName")]
    """The unique name of the step."""
    submit_ts: t.Annotated[str, Field(alias="Submit")]
    """The timestamp for the time of submission."""
    start_ts: t.Annotated[str | None, Field(alias="Start")]
    """The timestamp for the time the job started."""
    end_ts: t.Annotated[str | None, Field(alias="End")]
    """The timestamp for the time the job ended."""
    raw_state: t.Annotated[str, Field(alias="State")]
    """The status of the job."""

    _state: t.Annotated[str, PrivateAttr("Unsubmitted")]
    """The short-form state of the job."""

    TS_UNKNOWN: t.ClassVar[t.Literal["Unknown"]] = "Unknown"
    """The value returned by SLURM when a timestamp is not yet set."""

    @property
    def state(self) -> str:
        """Return the short-form SLURM state of the step.

        This is the status as reported by SLURM, such as `PENDING` or `RUNNING`.

        See `raw_state` for full status string (e.g. CANCELLED by Username).

        Returns
        -------
        str
        """
        if self._state == "Unsubmitted":
            self._state = self.raw_state.split(" ", maxsplit=1)[0]
        return self._state

    @classmethod
    def from_sacct(cls, sacct_stdout: str) -> "SlurmStep":
        """Instantiate a `SlurmStep` by parsing attributes from a single line of sacct output.

        Returns
        -------
        SlurmStep
        """
        num_fields = len(SlurmStep.model_fields)

        alias_map = [v.alias or k for k, v in SlurmStep.model_fields.items()]
        data = [item.strip() for item in sacct_stdout.split(maxsplit=num_fields - 1)]
        data_map: dict[str, str | None] = dict(zip(alias_map, data))

        if data_map["Start"] == cls.TS_UNKNOWN:
            data_map["Start"] = None
        if data_map["End"] == cls.TS_UNKNOWN:
            data_map["End"] = None

        # TODO: parse the time strings from the format:
        #  2026-03-02T20:36:32
        #  YYYY-MM-DDTHH:MM:SS

        return SlurmStep(**data_map, by_alias=True)

    @property
    def is_job(self) -> bool:
        """Return `True` when this job is the parent job of a batch.

        Returns
        -------
        bool
        """
        return self.job_id == self.step_id

    @property
    def status(self) -> ExecutionStatus:
        """Return the current status of the step.

        Returns
        -------
        ExecutionStatus
            `ExecutionStatus.UNKNOWN` for a state `sacct_status_map` does not list.
        """
        state_base = self.raw_state.split(" ", maxsplit=1)[0]
        # `.get` on a `defaultdict` skips its default factory
        return sacct_status_map.get(state_base, ExecutionStatus.UNKNOWN)

    @property
    def job_id(self) -> str:
        """The batch job ID the step was run under.

        Returns
        -------
        str
        """
        if "." not in self.step_id:
            return self.step_id

        return self.step_id.split(".")[0]

    @classmethod
    def many_from_sacct(cls, sacct_stdout: str) -> "tuple[SlurmStep, ...]":
        """Parse sacct output into a collection of details items.

        Returns
        -------
        tuple[SlurmStep, ...]
        """
        return tuple(
            cls.from_sacct(line) for line in sacct_stdout.split("\n") if line.strip()
        )


class SlurmBatch:
    """Metadata for all steps in a SLURM batch."""

    steps: Iterable[SlurmStep]
    """The collection of steps running in a batch."""

    _job: SlurmStep | None = None
    """The parent step for the batch."""

    def __init__(self, steps: Iterable[SlurmStep]) -> None:
        """Initialize the instance.

        Parameters
        ----------
        steps: Iterable[SlurmStep]
            The steps belonging to the batch.
        """
        job_ids = {x.job_id for x in steps}
        if len(job_ids) > 1:
            raise ValueError("Attempted to create batch from multiple batches")

        self._job = None
        self.steps = []

        if all_steps := list(steps):
            try:
                # a queued job will not have any steps, default to using first result
                self._job = next((t for t in all_steps if t.is_job), all_steps[0])
                self.steps = list(t for t in all_steps if not t.is_job) or all_steps
            except (StopIteration, IndexError):
                pass  # if batch status is retrieved too quickly, steps may be empty

    @property
    def status(self) -> ExecutionStatus:
        """Return the status of the parent job."""
        if self._job is not None:
            return self._job.status
        return ExecutionStatus.UNSUBMITTED

    @property
    def job_id(self) -> str | None:
        """Return the ID of the parent job.

        Returns
        -------
        str
        """
        if self._job is None:
            return None
        return self._job.job_id

    @classmethod
    def from_multi_query(cls, steps: Iterable[SlurmStep]) -> dict[str, "SlurmBatch"]:
        """Create a mapping of job-id to Batch for all discovered job-ids
        resulting from a multi-job query.

        Parameters
        ----------
        steps: Iterable[SlurmStep]
            The steps belonging to 1-to-many batches.

        Returns
        -------
        dict[str, SlurmBatch]
        """
        multi_map: dict[str, list[SlurmStep]] = defaultdict(lambda: [])
        for item in steps:
            multi_map[item.job_id].append(item)

        return {k: SlurmBatch(multi_map[k]) for k in multi_map}

    def __iter__(self) -> Iterator["SlurmStep"]:
        """Iterate through the steps associated with the batch.

        Returns
        -------
        Iterator[SlurmStep]
        """
        yield from self.steps


def get_slurm_steps_sync(job_id: str | int) -> tuple[SlurmStep, ...]:
    """Retrieve job metadata from SLURM.

    Parameters
    ----------
    job_id: str | int
        The job_id to check

    Returns
    -------
    tuple[SlurmStep, ...]
        All step metadata retrieved for the job_id
    """
    format_string = SacctFieldMeta.as_format_string()
    sacct_cmd = f"sacct -j {job_id} --format={format_string} --noheader"
    msg_err = f"Failed to retrieve job status using {sacct_cmd}."
    stdout = _run_cmd(sacct_cmd, msg_err=msg_err, raise_on_error=True)

    return SlurmStep.many_from_sacct(stdout)


async def get_slurm_steps(job_id: str | int) -> tuple[SlurmStep, ...]:
    """Retrieve job metadata from SLURM.

    Parameters
    ----------
    job_id: str | int
        The job_id to check

    Returns
    -------
    tuple[SlurmStep, ...]
        All step metadata retrieved for the job_id
    """
    return await asyncio.to_thread(get_slurm_steps_sync, job_id)


async def get_slurm_batch(job_id: str | int) -> SlurmBatch:
    """Retrieve batch job metadata from SLURM.

    Parameters
    ----------
    job_id : str | int

    Returns
    -------
    SlurmBatch
    """
    steps = await get_slurm_steps(job_id)
    return SlurmBatch(steps)


def get_slurm_batch_sync(job_id: str | int) -> SlurmBatch:
    """Retrieve batch job metadata from SLURM.

    Parameters
    ----------
    job_id : str | int

    Returns
    -------
    SlurmBatch
    """
    steps = get_slurm_steps_sync(job_id)
    return SlurmBatch(steps)


async def get_slurm_batches(
    job_ids: Iterable[str | int],
) -> Mapping[str, SlurmBatch]:
    """Query SLURM for job status.

    Parameters
    ----------
    job_ids: Iterable[str | int]
        A collection containing batch job ID's

    Returns
    -------
    Mapping[str, SlurmBatch]:
        A mapping of job-id to SlurmBatch for the supplied job ID's
    """
    batch_ids = {str(x).split(".")[0] for x in job_ids}
    jobid_query = ",".join(batch_ids)

    # gross to send `jobid_query` as job_id, but making another method is... grosser?
    all_steps = await get_slurm_steps(jobid_query)
    return SlurmBatch.from_multi_query(all_steps)


SLURM_UNKNOWN_JOB_GRACE: t.Final = timedelta(hours=1)
"""How long after submission a job is read as submitted when `squeue` cannot be
asked and `sacct` does not list it yet.

`sacct` lagged 16-19 minutes behind submissions on Anvil while the controller's
queue to the accounting database was backed up; an hour leaves margin over that.
`squeue` forgets a job `MinJobAge` (300 s by default) after it ends, so a short job
that ended inside the lag is listed by neither.
"""


def _run_squeue(job_ids: Iterable[str | int], field: str = "%T") -> str:
    """Ask the SLURM controller for the state of the jobs it still holds.

    `squeue` lists a job from submission until `MinJobAge` after it ends. It
    prints nothing for ids it does not know, except that a single unknown id is
    an error (exit code 1, "Invalid job id specified"), read here as nothing
    listed; the same error for a list of ids raises. The command is run here, as
    `_run_qstat` runs `qstat`, to see its exit code and standard error.

    Parameters
    ----------
    job_ids : Iterable[str | int]
        The job ids to query; a server or job-step part after a `.` is dropped
        (SLURM array tasks use `_`).
    field : str
        The `squeue` format specifier printed after each job id; `%T` is the
        state, `%y` the nice value.

    Returns
    -------
    str
        One `<id> <field>` line per job listed, for every array task.

    Raises
    ------
    RuntimeError
        If `squeue` failed for any other reason, such as an unreachable controller.
    """
    id_list = [shlex.quote(str(x).split(".")[0]) for x in job_ids]
    if not id_list:
        return ""
    cmd = f"squeue -h -r -t all -j {','.join(id_list)} -o '%i {field}'"
    log.trace(f"Running command: {cmd}")
    result = subprocess.run(cmd, shell=True, capture_output=True, text=True)
    stderr = result.stderr or ""
    # Anvil (SLURM 26.05) exits 1 only when the one id asked about is unknown; for
    # a list of ids it prints the jobs it knows and exits 0, so an error for a list
    # is not read as "none listed"
    if (
        result.returncode == 1
        and len(id_list) == 1
        and "Invalid job id specified" in stderr
    ):
        return ""
    if result.returncode != 0:
        msg = (
            f"Failed to retrieve job status using {cmd}. Return Code: "
            f"`{result.returncode}`. STDERR:\n{stderr.strip()}"
        )
        raise RuntimeError(msg)
    return result.stdout or ""


def get_squeue_states_sync(job_ids: Iterable[str | int]) -> dict[str, ExecutionStatus]:
    """Read the state of the jobs the SLURM controller still holds.

    Parameters
    ----------
    job_ids : Iterable[str | int]
        The job ids to query.

    Returns
    -------
    dict[str, ExecutionStatus]
        The status of each job `squeue` lists, by job id;
        `ExecutionStatus.UNKNOWN` for a state `sacct_status_map` does not list.

    Raises
    ------
    RuntimeError
        If `squeue` failed; see `_run_squeue`.
    """
    states: dict[str, ExecutionStatus] = {}
    for line in _run_squeue(job_ids).splitlines():
        if not line.strip():
            continue
        job_id, _, state = line.strip().partition(" ")
        # `.get` on a `defaultdict` skips its default factory
        states[job_id] = sacct_status_map.get(state.strip(), ExecutionStatus.UNKNOWN)
    return states


async def get_squeue_states(job_ids: Iterable[str | int]) -> dict[str, ExecutionStatus]:
    """Read the state of the jobs the SLURM controller still holds.

    See `get_squeue_states_sync`.
    """
    return await asyncio.to_thread(get_squeue_states_sync, job_ids)


def get_squeue_nice_sync(job_ids: Iterable[str | int]) -> dict[str, int]:
    """Read the nice value of the jobs the SLURM controller still holds.

    A guard that stops an array chain lowers the priority of the tasks behind
    it (`scontrol update nice`); a nice value above 0 on a task that is queued
    again shows that.

    Parameters
    ----------
    job_ids : Iterable[str | int]
        The job ids to query.

    Returns
    -------
    dict[str, int]
        The nice value of each job `squeue` lists, by job id.

    Raises
    ------
    RuntimeError
        If `squeue` failed; see `_run_squeue`.
    """
    nice: dict[str, int] = {}
    for line in _run_squeue(job_ids, "%y").splitlines():
        job_id, _, value = line.strip().partition(" ")
        if job_id and (value_int := _as_int(value)) is not None:
            nice[job_id] = value_int
    return nice


async def get_squeue_nice(job_ids: Iterable[str | int]) -> dict[str, int]:
    """Read the nice value of the jobs the SLURM controller still holds.

    See `get_squeue_nice_sync`.
    """
    return await asyncio.to_thread(get_squeue_nice_sync, job_ids)


PBS_UNKNOWN_JOB: t.Final = re.compile(r"Unknown Job Id\s+(\S+)")
"""A `qstat` error line for a job id the server does not know.

OpenPBS `prt_job_err` writes `qstat: Unknown Job Id <id>` (PBSE_UNKJOBID) for a
job that left the server's history (`job_history_duration`) or never existed.
"""

PBS_UNKNOWN_JOB_STDOUT: t.Final = re.compile(r"qstat: Unknown Job Id (\S+)\n?")
"""The same error as NCAR's caching `qstat` prints it, on standard output.

The wrapper prints it where the record would have gone, glued to the end of the
previous line of the JSON (captured on Derecho, exit code 153, empty stderr), so
it is removed as text, not as a line, and only for an id that was asked about.
"""

ENV_QSCACHE_BYPASS: t.Final = "QSCACHE_BYPASS"
"""The variable that makes NCAR's caching `qstat` call the real one.

On Derecho `qstat` is NCAR's qstat-cache wrapper, which answers `qstat -x` from
a copy of the server's job history refreshed about every minute, and names a job
submitted since then an unknown id. The wrapper calls the real `qstat` when this
variable is set, to any value; PBS's own `qstat` ignores it. C-Star sets it only
for its own `qstat` calls, never in its own environment, which `#PBS -V` would
copy into every job.

The cost: every C-Star `qstat` reaches the PBS server, after a 1 s pause the
wrapper adds. The launcher asks about up to `QSTAT_CHUNK` jobs per call, when it
submits or resumes a run's steps, shows a run, or waits for a cancelled job to
end; `PBSJob.status` asks each time it is read.
"""

PBS_UNKNOWN_JOB_GRACE: t.Final = timedelta(minutes=15)
"""How long after submission an id `qstat` calls unknown is read as not seen yet.

A server knows a job once `qsub` returns, but a caching `qstat` that ignores
`ENV_QSCACHE_BYPASS` lags; NCAR's serves job history up to 10 minutes old (its
default `[history] MaxAge`), counted from after the time it takes to write
it, before it calls the real `qstat` itself.
"""


def within_unknown_job_grace(submitted_at: datetime | None, grace: timedelta) -> bool:
    """Whether a job submitted at `submitted_at` is too new to be read as forgotten.

    Parameters
    ----------
    submitted_at : datetime | None
        When the job was submitted.
    grace : timedelta
        How long after submission the job is too new, such as
        `PBS_UNKNOWN_JOB_GRACE` or `SLURM_UNKNOWN_JOB_GRACE`.

    Returns
    -------
    bool
        `False` for a job with no submission time.
    """
    return submitted_at is not None and utc_now() - submitted_at < grace


PBS_JOB_ID: t.Final = re.compile(r"^\d+(\.[\w.-]+)?$")
"""A PBS job id as `qsub` prints it: `<sequence>.<server>`, e.g. `1234567.desched1`."""

_QSTAT_TEXT_JOB: t.Final = re.compile(r"^Job Id:\s*(\S+)")
_QSTAT_TEXT_ATTRIBUTE: t.Final = re.compile(
    r"^\s+(job_state|substate|Exit_status) = (\S+)"
)


def _as_int(value: object) -> int | None:
    """Read an attribute qstat reports as a number or a string; `None` if absent."""
    if value is None:
        return None
    try:
        return int(str(value).strip())
    except ValueError:
        return None


def pbs_sequence_number(job_id: str | int) -> str:
    """Return the sequence number of a PBS job id: `1234567` of `1234567.desched1`.

    The server part of an id can differ between what `qsub` printed and what
    `qstat` reports (a short or a fully qualified host name), so ids are matched
    on their sequence numbers.
    """
    return str(job_id).split(".", 1)[0]


class PBSJobInfo(BaseModel):
    """What a PBS server reports for one job, or that it has forgotten the job."""

    job_id: str
    """The job id as the caller gave it."""
    job_state: str = ""
    """The job's `job_state` letter; empty for a forgotten job."""
    substate: int | None = None
    """The job's `substate`, if reported."""
    exit_status: int | None = None
    """The job's `Exit_status`, if reported (only once it has finished)."""
    forgotten: bool = False
    """Whether the server no longer knows the job.

    A finished job stays in the server's history for `job_history_duration` (a
    server setting), then `qstat -x` names it an unknown job id. A caching `qstat`
    can name a job unknown too, before it has seen it; a caller that submitted
    the job reads it as not seen yet for `PBS_UNKNOWN_JOB_GRACE`.
    """

    @property
    def status(self) -> ExecutionStatus:
        """The job's status; `ExecutionStatus.UNKNOWN` for a forgotten job."""
        if self.forgotten:
            return ExecutionStatus.UNKNOWN
        return pbs_execution_status(self.job_state, self.substate, self.exit_status)

    @classmethod
    def from_attributes(
        cls, job_id: str, attributes: Mapping[str, t.Any]
    ) -> "PBSJobInfo":
        """Read a job's record from `qstat -f` output.

        Parameters
        ----------
        job_id : str
            The job id as the caller gave it.
        attributes : Mapping[str, Any]
            The job's attributes, by their `qstat -f` names.

        Returns
        -------
        PBSJobInfo
        """
        return cls(
            job_id=job_id,
            job_state=str(attributes.get("job_state", "")),
            substate=_as_int(attributes.get("substate")),
            exit_status=_as_int(attributes.get("Exit_status")),
        )


def _run_qstat(job_ids: list[str], *, as_json: bool) -> tuple[str, set[str]]:
    """Ask PBS for the full records of jobs, live and finished.

    `qstat` reports each id on its own: it writes an error line for an id the
    server does not know, prints the records of the others, and exits with the
    last error code. `_run_cmd` would keep only one of those, so the command is
    run here, with `ENV_QSCACHE_BYPASS` set so that a caching `qstat` asks the
    server. A caching `qstat` that answers anyway writes its error lines on
    standard output (see `PBS_UNKNOWN_JOB_STDOUT`); they are read as unknown
    ids and removed from the output returned.

    Parameters
    ----------
    job_ids : list[str]
        The job ids to query.
    as_json : bool
        Ask for `-F json` output, else qstat's plain `-f` output.

    Returns
    -------
    tuple[str, set[str]]
        The command's standard output without unknown-id lines, and the sequence
        numbers of the ids it named as unknown.

    Raises
    ------
    RuntimeError
        If qstat failed for any reason other than unknown job ids, such as an
        unreachable server.
    """
    output_format = " -F json" if as_json else ""
    cmd = f"qstat -x -f{output_format} {' '.join(map(shlex.quote, job_ids))}"
    log.trace(f"Running command: {cmd}")
    result = subprocess.run(
        cmd,
        shell=True,
        capture_output=True,
        text=True,
        env={**os.environ, ENV_QSCACHE_BYPASS: "1"},
    )

    # the wrapper's error text, counted only for an id asked about, so the same
    # text for another id inside a record (an exported variable) is left alone
    asked = {pbs_sequence_number(job_id) for job_id in job_ids}
    unknown: set[str] = set()

    def _take_unknown(match: re.Match[str]) -> str:
        sequence = pbs_sequence_number(match.group(1))
        if sequence not in asked:
            return match.group(0)
        unknown.add(sequence)
        return ""

    stdout = PBS_UNKNOWN_JOB_STDOUT.sub(_take_unknown, result.stdout or "")

    stderr = result.stderr or ""
    errors: list[str] = []
    for line in filter(str.strip, stderr.splitlines()):
        if match := PBS_UNKNOWN_JOB.search(line):
            unknown.add(pbs_sequence_number(match.group(1)))
        else:
            errors.append(line.strip())

    if result.returncode != 0 and (errors or not unknown):
        msg = (
            f"Failed to retrieve job status using {cmd}. Return Code: "
            f"`{result.returncode}`. STDERR:\n{stderr.strip()}"
        )
        raise RuntimeError(msg)

    return stdout, unknown


def _parse_qstat_json(stdout: str) -> dict[str, Mapping[str, t.Any]]:
    """Read the job records from `qstat -f -F json` output, by job id.

    `strict=False` accepts control characters inside strings, such as a newline
    in an exported shell function (`#PBS -V` copies the whole environment into
    each job's `Variable_List`).

    Raises
    ------
    json.JSONDecodeError
        If the output is not JSON.
    """
    data = json.loads(stdout, strict=False) if stdout.strip() else {}
    return dict(data.get("Jobs") or {})


def _parse_qstat_text(stdout: str) -> dict[str, Mapping[str, t.Any]]:
    """Read the job records from plain `qstat -f` output, by job id.

    Only the single-line attributes C-Star reads are kept, so a long or oddly
    quoted value elsewhere in a record (a wrapped `Variable_List`) cannot break it.
    """
    records: dict[str, dict[str, str]] = {}
    current: dict[str, str] | None = None
    for line in stdout.splitlines():
        if match := _QSTAT_TEXT_JOB.match(line):
            current = records.setdefault(match.group(1), {})
        elif current is not None and (match := _QSTAT_TEXT_ATTRIBUTE.match(line)):
            current[match.group(1)] = match.group(2)
    return dict(records)


def get_pbs_jobs_sync(job_ids: Iterable[str | int]) -> dict[str, PBSJobInfo]:
    """Ask PBS for the status of jobs, in one `qstat` call.

    Parameters
    ----------
    job_ids : Iterable[str | int]
        The job ids to query, with or without their server part.

    Returns
    -------
    dict[str, PBSJobInfo]
        The record of each job, keyed by its id as given. A job the server has
        forgotten has `forgotten` set, rather than raising.

    Raises
    ------
    RuntimeError
        If qstat fails for another reason, if its output cannot be read, or if it
        neither reports a job nor names it unknown.
    """
    ids = list(dict.fromkeys(str(x) for x in job_ids))
    if not ids:
        return {}

    stdout, unknown = _run_qstat(ids, as_json=True)
    try:
        records = _parse_qstat_json(stdout)
    except json.JSONDecodeError as ex:
        # Derecho's PBS kept a `-V` job's record, shell functions included, valid
        # JSON; this plain-output fallback is a guard for other versions
        log.warning(
            "Could not parse qstat's JSON output (%s); reading its plain output "
            "instead. An exported environment variable (`#PBS -V`) whose value PBS "
            "did not escape can cause this.",
            ex,
        )
        stdout, unknown = _run_qstat(ids, as_json=False)
        records = _parse_qstat_text(stdout)
        if not records and not unknown:
            msg = f"Failed to parse JSON from qstat output: {ex}"
            raise RuntimeError(msg) from ex

    by_sequence = {pbs_sequence_number(k): v for k, v in records.items()}
    jobs: dict[str, PBSJobInfo] = {}
    for job_id in ids:
        sequence = pbs_sequence_number(job_id)
        if (record := records.get(job_id, by_sequence.get(sequence))) is not None:
            jobs[job_id] = PBSJobInfo.from_attributes(job_id, record)
        elif sequence in unknown:
            jobs[job_id] = PBSJobInfo(job_id=job_id, forgotten=True)
        else:
            raise RuntimeError(f"Job ID {job_id} not found in qstat output.")
    return jobs


async def get_pbs_jobs(job_ids: Iterable[str | int]) -> dict[str, PBSJobInfo]:
    """Ask PBS for the status of jobs, in one `qstat` call.

    See `get_pbs_jobs_sync`.

    Parameters
    ----------
    job_ids : Iterable[str | int]
        The job ids to query, with or without their server part.

    Returns
    -------
    dict[str, PBSJobInfo]
        The record of each job, keyed by its id as given.
    """
    return await asyncio.to_thread(get_pbs_jobs_sync, list(job_ids))


def create_scheduler_job(
    commands: str,
    account_key: str,
    cpus: int,
    nodes: int | None = None,
    cpus_per_node: int | None = None,
    single_node: bool = False,
    script_path: str | Path | None = None,
    run_path: str | Path | None = None,
    job_name: str | None = None,
    output_file: str | Path | None = None,
    queue_name: str = "",
    send_email: bool | None = True,
    walltime: str = "",
    depends_on: Iterable[str] = (),
    gpus: int = 0,
    gpus_per_node: int | None = None,
    array: str | None = None,
) -> "SchedulerJob":
    """Create a scheduler job for either SLURM or PBS based on the system's active
    scheduler.

    Parameters
    ----------
    commands : str
        The commands to execute within the job script.
    account_key : str
        The account key to associate with the job for resource tracking.
    cpus : int
        The total number of CPUs required for the job.
    nodes : int, optional
        The number of nodes to request. Defaults to None.
        If not provided and a specific nodes x cpus distribution is required,
        C-Star will attempt to calculate an appropriate number of nodes.
    cpus_per_node : int, optional
        The number of CPUs per node to request. Defaults to None.
        If not provided and a specific nodes x cpus distribution is required,
        C-Star will attempt to calculate an appropriate number of nodes.
        On systems that do not require an explicit distribution, this value is
        used as the assumed per-node CPU capacity when calculating the minimum
        node count (e.g. to target a partition's larger node types).
    single_node : bool, optional
        Whether the job is confined to one node. When `True`, `nodes` is pinned
        to 1 and `cpus` is clamped to the per-node capacity (`cpus_per_node`,
        else the queue's CPUs per node, else the system maximum). Defaults to False.
    script_path : str or Path, optional
        The file path to save the job script. Defaults to the current directory with
        an auto-generated name.
    run_path : str or Path, optional
        The directory to execute the job. Defaults to the directory containing the job script.
    job_name : str, optional
        The name of the job. Defaults to an auto-generated name.
    output_file : str or Path, optional
        The file path for job output. Defaults to an auto-generated filename in the run path.
    queue_name : str, optional
        The name of the queue to submit the job to. When empty, the scheduler's
        primary queue, unless the system requires a queue to be set.
    send_email : bool, optional
        Whether to send email notifications about job status. Defaults to True.
    walltime : str, optional
        The maximum walltime for the job, in the format "HH:MM:SS". When empty,
        the queue's maximum.
    depends_on: Iterable[str], optional
        An iterable of job ids to pass as dependencies to the scheduler. Defaults to ().
    gpus : int, optional
        The number of GPU-bearing tasks, each needing one GPU; zero for a CPU job.
        The node count follows from the GPUs per node, and `cpus` is then the
        total task count. Defaults to 0.
    gpus_per_node : int, optional
        The GPUs a node holds, which the node count is planned against. When unset,
        the system's registered value. Only meaningful when `gpus` is positive.
    array : str, optional
        A SLURM job array specification such as `2-3%1`, which makes the job an
        array whose tasks are throttled and requeueable (see `SlurmJob.array`).
        Defaults to None, a plain job.

    Returns
    -------
    job: SchedulerJob
        An instance of `SlurmJob` or `PBSJob`, depending on the active scheduler.

    Raises
    ------
    TypeError
        If the active scheduler is not SLURM or PBS, or is not SLURM and `array`
        is given.
    CstarError
        If the system requires a SLURM account or queue and it is empty. An empty
        queue is accepted for a GPU job on a system with GPU nodes registered,
        which takes the system's GPU queue. A GPU job with an empty account is
        also refused on a system whose GPU nodes require one.
    """
    # mypy assigns type based on first condition, assigning explicitly:
    job_type: type[SlurmJob] | type[PBSJob]
    sysmgr = get_sysmgr()
    scheduler = sysmgr.scheduler

    if isinstance(scheduler, SlurmScheduler):
        job_type = SlurmJob
    elif isinstance(scheduler, PBSScheduler):
        job_type = PBSJob
    else:
        raise TypeError(f"Unsupported scheduler type: {type(scheduler).__name__}")

    klass = sysmgr.environment.settings_klass
    if klass is not None and issubclass(klass, SchedulerSettingsBase):
        # a GPU job on a system with GPU nodes takes that system's GPU queue
        supplied = {
            ENV_CSTAR_SCHEDULER_ACCOUNT: bool(account_key),
            ENV_CSTAR_SCHEDULER_QUEUE: bool(queue_name)
            or (gpus > 0 and scheduler.gpu is not None),
        }
        required = klass.required_settings()
        if missing := [n for n, ok in supplied.items() if n in required and not ok]:
            msg = (
                f"Unable to submit a job: {' and '.join(missing)} must be set on "
                "this system. Run `cstar init` to save your scheduler settings, or "
                "export them in your shell."
            )
            raise CstarError(msg)

    if (
        gpus > 0
        and scheduler.gpu is not None
        and scheduler.gpu.account_required
        and not account_key
    ):
        raise CstarError(
            "GPU jobs on this system need an account: set CSTAR_SCHEDULER_GPU_ACCOUNT "
            "(or CSTAR_SCHEDULER_ACCOUNT), run `cstar init`, or give `account_name` "
            "in the step's compute_overrides.scheduler (a GPU step does not take the "
            "workplan-wide account_name)."
        )

    if job_type is PBSJob and array is not None:
        raise TypeError("A job array can only be submitted to SLURM")

    settings: dict[str, t.Any] = {
        "scheduler": scheduler,
        "commands": commands,
        "cpus": cpus,
        "nodes": nodes,
        "cpus_per_node": cpus_per_node,
        "single_node": single_node,
        "account_key": account_key,
        "script_path": script_path,
        "run_path": run_path,
        "job_name": job_name,
        "output_file": output_file,
        "queue_name": queue_name,
        "send_email": send_email,
        "walltime": walltime,
        "depends_on": depends_on,
        "gpus": gpus,
        "gpus_per_node": gpus_per_node,
    }
    if job_type is PBSJob:
        return PBSJob(**settings)
    return SlurmJob(**settings, array=array)


def resolve_queue_name(scheduler: "Scheduler", queue_name: str, gpus: int) -> str:
    """Name the queue a job is submitted to.

    Parameters
    ----------
    scheduler : Scheduler
        The scheduler the job is submitted to.
    queue_name : str
        The queue the job asks for; empty for the system's default.
    gpus : int
        The GPUs the job asks for; a GPU job's default is the system's GPU queue.

    Returns
    -------
    str
        `queue_name`, else the GPU queue (for a GPU job) or the primary queue.

    Raises
    ------
    CstarError
        If `gpus` is positive and the scheduler has no GPU nodes registered.
    """
    if gpus > 0:
        if scheduler.gpu is None:
            msg = (
                "This system has no GPU nodes registered with C-Star; "
                f"a job asking for {gpus} GPUs cannot be submitted"
            )
            raise CstarError(msg)
        return queue_name or scheduler.gpu.queue
    return queue_name or scheduler.primary_queue_name


class SchedulerJob(ExecutionHandler, ABC):
    """Abstract base class for representing a job submitted to a scheduler.

    This class defines the structure and common behavior for jobs managed by
    schedulers such as SLURM and PBS. Subclasses must implement methods for
    submitting jobs and retrieving job status.

    Attributes
    ----------
    scheduler : Scheduler
        The scheduler managing this job (e.g., a SlurmScheduler or PBSScheduler instance)
    commands : str
        The commands to execute within the job script.
    account_key : str
        The account key associated with the job for resource tracking.
    cpus : int
        The total number of CPUs required for the job.
    nodes : int or None
        The number of nodes to request.
        If not provided and a specific nodes x cpus distribution is required,
        C-Star will attempt to calculate an appropriate number of nodes.
    cpus_per_node : int or None
        The number of CPUs per node to request.
        If not provided and a specific nodes x cpus distribution is required,
        C-Star will attempt to calculate an appropriate number of nodes.
    script_path : Path
        The file path where the job script will be saved.
    run_path : Path
        The directory where the job will be executed.
    job_name : str
        The name of the job.
    output_file : Path
        The file path for job output.
    queue_name : str
        The name of the queue to which the job will be submitted.
    queue : Queue
        The queue object corresponding to `queue_name`.
    walltime : str
        The maximum walltime for the job, in the format "HH:MM:SS".
    id : int, str or None
        The unique job ID assigned by the scheduler: an int for SLURM, the full
        `<sequence>.<server>` string for PBS. None if the job has not been submitted.
    status: ExecutionStatus
        A representation of the current status of the job, e.g. RUNNING or CANCELLED
    script: str
        The job script to be submitted to the scheduler.

    Methods
    -------
    save_script()
        Save the job script to the specified file path.
    submit()
        Abstract method for submitting the job to the scheduler.
    updates(seconds=10)
        Stream live updates from the job's output file for the specified duration.
    """

    def __init__(
        self,
        scheduler: "Scheduler",
        commands: str,
        account_key: str,
        cpus: int,
        nodes: int | None = None,
        cpus_per_node: int | None = None,
        single_node: bool = False,
        script_path: str | Path | None = None,
        run_path: str | Path | None = None,
        job_name: str | None = None,
        output_file: str | Path | None = None,
        queue_name: str = "",
        send_email: bool | None = True,
        walltime: str = "",
        depends_on: Iterable[str] = (),
        gpus: int = 0,
        gpus_per_node: int | None = None,
    ):
        """Initialize a SchedulerJob instance.

        Parameters
        ----------
        scheduler : Scheduler
            The scheduler managing this job (e.g., a SlurmScheduler or PBSScheduler instance).
        commands : str
            The commands to execute within the job script.
        account_key : str
            The account key associated with the job for resource tracking.
        cpus : int
            The total number of CPUs required for the job.
        nodes : int, optional
            The number of nodes to request. If not provided and a specific nodes x CPUs
            distribution is required, C-Star will attempt to calculate an appropriate
            number of nodes.
        cpus_per_node : int, optional
            The number of CPUs per node to request. If not provided and a specific nodes x CPUs
            distribution is required, C-Star will attempt to calculate an appropriate
            number of CPUs per node.
        single_node : bool, optional
            Whether the job is confined to one node (a single-process application
            rather than an MPI job). When `True`, the node count is pinned to 1 and
            `cpus` is clamped to the per-node capacity: `cpus_per_node` if given,
            else the queue's CPUs per node, else the system maximum. Defaults to False.
        script_path : str or Path, optional
            The file path to save the job script. Defaults to the current directory with
            an auto-generated name.
        run_path : str or Path, optional
            The directory where the job will be executed. Defaults to the directory containing
            the job script.
        job_name : str, optional
            The name of the job. Defaults to an auto-generated name.
        output_file : str or Path, optional
            The file path for job output. Defaults to an auto-generated file in the run path.
        queue_name : str, optional
            The name of the queue to which the job will be submitted. When empty, the
            scheduler's primary queue.
        send_email : bool, optional
            Whether to send email notifications about job status. Defaults to True.
        walltime : str, optional
            The maximum walltime for the job, in the format "HH:MM:SS". When empty, the
            queue's maximum walltime.
        depends_on: Iterable[str], optional
            An iterable of job ids to pass as dependencies to the scheduler. Defaults to ().
        gpus : int, optional
            The number of GPU-bearing tasks, each needing one GPU; zero for a CPU job.
            For a GPU job `cpus` is the total task count and the node count follows
            from the GPUs per node. Defaults to 0.
        gpus_per_node : int, optional
            The GPUs a node holds, which the node count is planned against. When
            unset, the scheduler's registered GPU nodes decide. The GPUs requested
            on each node are `gpus` over the node count. Only meaningful when
            `gpus` is positive.

        Raises
        ------
        CstarError
            If `gpus` is positive and the scheduler has no GPU nodes registered.
        ValueError
            If no walltime is provided and the queue's maximum walltime is unavailable, or
            if the provided walltime exceeds the queue's maximum allowed walltime, or if
            `single_node` is set alongside a `nodes` count other than 1, or if the GPUs
            do not fit the requested layout.
        EnvironmentError
            If neither `nodes` nor `cpus_per_node` are provided and the scheduler cannot
            determine the system's CPUs per node automatically.
        """
        self._scheduler = scheduler
        self._commands = commands
        self._cpus = cpus
        self._gpus = gpus
        self._gpus_per_node_planned = gpus_per_node
        self._gpus_per_node_requested: int | None = None

        self._default_name = (
            f"cstar_job_{datetime.strftime(datetime.now(), '%Y%m%d_%H%M%S')}"
        )

        self.script_path = (
            Path.cwd() / f"{self._default_name}.sh"
            if script_path is None
            else Path(script_path)
        )
        self.run_path = self.script_path.parent if run_path is None else Path(run_path)
        self._job_name = self._default_name if job_name is None else job_name
        self._output_file = (
            Path(output_file) if output_file is not None else output_file
        )
        self._queue_name = resolve_queue_name(scheduler, queue_name, gpus)
        self._walltime = walltime

        self.depends_on = depends_on

        # read once: each read asks the scheduler, and warns if it cannot answer
        max_walltime = self.queue.max_walltime
        if not walltime and max_walltime is None:
            raise ValueError(
                "Cannot create scheduler job: walltime parameter not provided "
                + "and C-Star cannot default to the max walltime for the queue "
                + f"{self.queue_name!r} as it cannot be determined"
            )
        elif max_walltime is None:
            self.log.warning(
                f"Unable to determine the maximum allowed walltime for chosen queue {self.queue_name!r}. "
                f"If your chosen walltime {walltime!r} exceeds the (unknown) limit, this job may be "
                "rejected by your system's job scheduler."
            )
        elif not walltime:
            self.log.warning(
                "Walltime parameter unspecified. Creating scheduler job with maximum walltime "
                + f"for queue {self.queue_name!r}, {max_walltime!r}"
            )
            self._walltime = max_walltime
        else:
            # Check walltimes
            wt_h, wt_m, wt_s = parse_walltime(walltime)
            mw_h, mw_m, mw_s = parse_walltime(max_walltime)

            walltime_delta = timedelta(hours=wt_h, minutes=wt_m, seconds=wt_s)
            max_walltime_delta = timedelta(hours=mw_h, minutes=mw_m, seconds=mw_s)

            if walltime_delta > max_walltime_delta:
                raise ValueError(
                    f"Selected walltime {walltime} exceeds maximum "
                    + f"walltime for selected queue {self.queue_name}: "
                    + f"{max_walltime}"
                )

        self._cpus, self._nodes, self._cpus_per_node = self._resolve_distribution(
            cpus, nodes, cpus_per_node, single_node
        )

        self._account_key = account_key
        self._id: int | str | None = None

    @property
    def output_file(self) -> Path:
        """The file in which to write this job's STDOUT and STDERR."""
        return (
            self.run_path / f"{self._default_name}.out"
            if self._output_file is None
            else self._output_file
        )

    @property
    def account_key(self) -> str:
        """The account key associated with the job for resource tracking."""
        return self._account_key

    @property
    def nodes(self) -> int | None:
        """The number of nodes to request."""
        return self._nodes

    @property
    def cpus_per_node(self) -> int | None:
        """The number of CPUs per node to request."""
        return self._cpus_per_node

    @property
    def cpus(self) -> int:
        """The total number of CPUs required for the job."""
        return self._cpus

    @property
    def gpus(self) -> int:
        """The number of GPU-bearing tasks; zero for a CPU job."""
        return self._gpus

    @property
    def gpus_per_node(self) -> int | None:
        """The GPUs the job requests on each of its nodes (`gpus / nodes`);
        `None` for a CPU job.
        """
        return self._gpus_per_node_requested

    @property
    def requests_gpus(self) -> bool:
        """Whether the job script asks the scheduler for GPUs: a GPU job does,
        unless the system's GPU nodes are reached through their queue alone
        (`GpuNodes.request_gpus`).
        """
        gpu = self._scheduler.gpu
        return self._gpus > 0 and (gpu is None or gpu.request_gpus)

    @property
    def scheduler_directives(self) -> Mapping[str, str]:
        """The extra scheduler directives for this job: the system's GPU
        directives for a GPU job, else its CPU `other_scheduler_directives`.
        """
        if self._gpus > 0 and self._scheduler.gpu is not None:
            return self._scheduler.gpu.directives
        return self._scheduler.other_scheduler_directives

    @property
    def job_name(self) -> str:
        """The name of the job.

        Defaults to an auto-generated name.
        """
        return self._job_name

    @property
    def walltime(self) -> str | None:
        """The maximum walltime for the job, as requested (`HH:MM:SS` or `D-HH:MM:SS`)."""
        return self._walltime

    @property
    def queue_name(self) -> str:
        """The name of the queue to which the job will be submitted."""
        return self._queue_name

    @property
    def queue(self) -> "Queue":
        """The queue to which the job will be submitted."""
        return self.scheduler.get_queue(self.queue_name)

    @property
    def scheduler(self) -> "Scheduler":
        """The scheduler managing this job (e.g., a SlurmScheduler or PBSScheduler
        instance)
        """
        return self._scheduler

    @property
    def commands(self) -> str:
        """The commands to execute within the job script."""
        return self._commands

    @property
    def id(self) -> int | str | None:
        """Retrieve the unique job ID assigned by the scheduler.

        The job ID is assigned when the job is successfully submitted to the scheduler.
        If the job has not been submitted, a message will be displayed indicating that
        the ID is not yet available.

        Returns
        -------
        id: int, str or None
            The unique job ID assigned by the scheduler (an int for SLURM, the full
            `<sequence>.<server>` string for PBS), or `None` if the job has not
            been submitted.
        """
        if self._id is None:
            self.log.warning(
                "No Job ID found. Submit this job with SchedulerJob.submit()"
            )
        return self._id

    @property
    @abstractmethod
    def script(self) -> str:
        """Generate the job script to be submitted to the scheduler.

        This property constructs the job script as a string, incorporating scheduler-specific
        directives (e.g., SLURM or PBS) and the commands provided during initialization. The
        script includes information such as job name, output file, walltime, and resource
        requirements.

        Returns
        -------
        script: str
            The complete job script as a string, ready for submission.
        """
        pass

    def save_script(self):
        """Save the job script to a file.

        Writes the generated job script to the file specified by the `script_path` attribute.
        The file can then be used to submit the job to the scheduler.
        """
        self.script_path.parent.mkdir(parents=True, exist_ok=True)
        with open(self.script_path, "w") as f:
            f.write(self.script)
        self.log.debug(f"Job script written to: {self.script_path}")

    @abstractmethod
    def submit(self):
        """Submit the job to the scheduler.

        This method is responsible for submitting the generated job script to the
        underlying scheduler (e.g., SLURM or PBS). Subclasses must implement this method
        to handle the specifics of the submission process.

        This method updates the 'id' attribute
        """
        pass

    @property
    @abstractmethod
    def status(self) -> ExecutionStatus:
        """Retrieve the current status of the job.

        This method queries the underlying scheduler to determine the current status of
        the job (e.g., PENDING, RUNNING, COMPLETED). Subclasses must implement this method
        to interact with the specific scheduler and map its state to a `ExecutionStatus` enum.

        Parameters
        ----------
        None

        Returns
        -------
        status: ExecutionStatus
            An enumeration value representing the current status of the job.
        """
        pass

    def _per_node_capacity(self, cpus_per_node: int | None) -> int | None:
        """The CPUs per node to plan against: a user-supplied `cpus_per_node`
        (e.g. to target a heterogeneous partition's larger node types), else the
        queue's own value, else the scheduler-wide maximum. `None` when unknown.
        """
        return (
            cpus_per_node
            or self.queue.max_cpus_per_node
            or self._scheduler.global_max_cpus_per_node
            or None
        )

    def _resolve_distribution(
        self,
        cpus: int,
        nodes: int | None,
        cpus_per_node: int | None,
        single_node: bool,
    ) -> tuple[int, int | None, int | None]:
        """Settle the job's (cpus, nodes, cpus_per_node) request.

        Four regimes, in order of precedence:

        0. A GPU job (`gpus > 0`): see `_gpu_distribution`.
        1. `single_node`: pin to one node and clamp `cpus` to the per-node capacity.
        2. An explicit `nodes` count is honored as-is; where the scheduler requires
           a task distribution and `cpus_per_node` is missing, it is derived.
        3. No `nodes` count: derive the minimum node count from the per-node
           capacity so jobs that fit on one node stay on one node.

        Returns
        -------
        tuple[int, int | None, int | None]
            The (possibly clamped) cpus, node count, and cpus per node to request.
        """
        if self._gpus > 0:
            return self._gpu_distribution(cpus, nodes, cpus_per_node, single_node)

        if single_node:
            return self._single_node_distribution(cpus, nodes, cpus_per_node)

        if nodes is not None:
            if cpus_per_node is None and self._scheduler.requires_task_distribution:
                cpus_per_node = int(cpus / nodes)
            return cpus, nodes, cpus_per_node

        if self._scheduler.requires_task_distribution:
            if cpus_per_node is not None:
                return cpus, ceil(cpus / cpus_per_node), cpus_per_node
            return self._mandatory_distribution(cpus)

        # Without a node count the scheduler is free to scatter tasks across
        # nodes, which strands non-MPI (single-process) steps on a fraction
        # of their CPUs; pin the minimum node count whenever capacity is known.
        capacity = self._per_node_capacity(cpus_per_node)
        if capacity is None:
            self.log.warning(
                f"C-Star cannot determine the CPUs per node for queue "
                f"{self._queue_name!r} and no 'cpus_per_node' was provided; "
                "submitting without a node count. The scheduler may spread "
                "this job's tasks across multiple nodes."
            )
            return cpus, None, cpus_per_node
        return cpus, ceil(cpus / capacity), cpus_per_node

    def _gpu_distribution(
        self,
        cpus: int,
        nodes: int | None,
        cpus_per_node: int | None,
        single_node: bool,
    ) -> tuple[int, int, int | None]:
        """Distribution for a GPU job.

        A GPU job is uniform per node: PBS names one task count for every node
        and SLURM's `--ntasks-per-node` is uniform, so a GPU job carries the same
        tasks and the same GPUs on every node. Unless `nodes` is given, the node
        count is the fewest nodes that hold the GPUs, `ceil(gpus / capacity)`,
        where the capacity is the GPUs a node holds: the job's `gpus_per_node`,
        else the scheduler's registered GPU nodes. `cpus` is the total task count
        and is never clamped; the tasks per node are `cpus_per_node` if given,
        else `cpus / nodes`. The GPUs requested on each node, `gpus / nodes`, are
        stored back on the job.

        Returns
        -------
        tuple[int, int, int | None]
            The cpus (tasks), node count, and tasks per node to request.

        Raises
        ------
        ValueError
            If `single_node` is set and the GPUs exceed one node's, or the node
            count is not 1, or the GPUs do not fit on the requested nodes, or the
            GPUs or tasks cannot be spread evenly over the nodes, or the tasks
            per node exceed the GPU node's cores.
        """
        gpu_nodes = self._scheduler.gpu
        if gpu_nodes is None:  # guarded at construction; narrows the type
            raise CstarError("This system has no GPU nodes registered with C-Star")
        per_node = self._gpus_per_node_planned or gpu_nodes.gpus_per_node

        if single_node:
            if self._gpus > per_node:
                raise ValueError(
                    f"Cannot create scheduler job: 'single_node' is set but "
                    f"{self._gpus} GPUs do not fit on one node of {per_node}."
                )
            if nodes is not None and nodes != 1:
                raise ValueError(
                    f"Cannot create scheduler job: 'single_node' is set but "
                    f"nodes={nodes} was requested. A single-node job must use "
                    "nodes=1 (or leave 'nodes' unset)."
                )

        nodes = nodes if nodes is not None else ceil(self._gpus / per_node)
        if self._gpus > nodes * per_node:
            raise ValueError(
                f"Cannot create scheduler job: {self._gpus} GPUs do not fit on "
                f"{nodes} node(s) of {per_node}."
            )

        if self._gpus % nodes:
            raise ValueError(
                f"Cannot create scheduler job: {self._gpus} GPUs cannot be spread "
                f"evenly over {nodes} node(s); a GPU job carries the same number "
                "of GPUs on every node"
            )
        if cpus % nodes:
            raise ValueError(
                f"Cannot create scheduler job: {cpus} tasks cannot be spread "
                f"evenly over {nodes} node(s); a GPU job carries the same number "
                "of tasks on every node; adjust num_cpus or num_nodes"
            )
        self._gpus_per_node_requested = self._gpus // nodes

        if cpus_per_node is None:
            cpus_per_node = cpus // nodes
        elif cpus_per_node * nodes != cpus:
            raise ValueError(
                f"Cannot create scheduler job: {cpus_per_node} tasks per node do not "
                f"place {cpus} tasks on {nodes} node(s); a GPU job carries the same "
                f"number of tasks on every node ({cpus // nodes} here); correct "
                "cpus_per_node or leave it out"
            )
        cores = gpu_nodes.cores_per_node
        if cores is not None and cpus_per_node > cores:
            raise ValueError(
                f"Cannot create scheduler job: {cpus_per_node} tasks per node "
                f"exceed the {cores} cores of a GPU node"
            )
        return cpus, nodes, cpus_per_node

    def _single_node_distribution(
        self, cpus: int, nodes: int | None, cpus_per_node: int | None
    ) -> tuple[int, int, int]:
        """Distribution for a single-process application (threads / local dask):
        one node, with the cpu request clamped to that node's capacity instead
        of spilling onto nodes the job would never touch.

        Raises
        ------
        ValueError
            If a node count other than 1 was requested.
        """
        if nodes is not None and nodes != 1:
            raise ValueError(
                f"Cannot create scheduler job: 'single_node' is set but "
                f"nodes={nodes} was requested. A single-node job must use "
                "nodes=1 (or leave 'nodes' unset)."
            )
        capacity = self._per_node_capacity(cpus_per_node)
        if capacity is None:
            self.log.warning(
                f"C-Star cannot determine the CPUs per node for queue "
                f"{self._queue_name!r} and no 'cpus_per_node' was provided; "
                f"submitting the single-node job with all {cpus} requested "
                "CPUs on one node. The scheduler will reject the job if "
                "that exceeds a node's capacity."
            )
        elif cpus > capacity:
            self.log.warning(
                f"Single-node job requested {cpus} CPUs but queue "
                f"{self._queue_name!r} provides {capacity} CPUs per node; "
                f"clamping the request to {capacity}."
            )
            cpus = capacity
        # a per-node ceiling equal to the total keeps every task on the one
        # node (and is required where a distribution is mandatory)
        return cpus, 1, cpus

    def _mandatory_distribution(self, cpus: int) -> tuple[int, int, int]:
        """Distribution when the scheduler requires an explicit nodes x cpus
        layout but neither was supplied: spread `cpus` evenly over the fewest
        nodes the per-node capacity allows (the queue's own CPUs per node, else
        the scheduler-wide maximum).

        Raises
        ------
        EnvironmentError
            If the CPUs per node cannot be determined.
        """
        max_cpus = self._per_node_capacity(None)
        if max_cpus is None:
            raise OSError(
                "You attempted to create a scheduler job without 'nodes', and "
                + "'cpus_per_node' parameters, but your scheduler explicitly "
                + "requires a task distribution. C-Star is unable to determine "
                + "your system's CPUs per node automatically and cannot continue"
            )

        nnodes, ncpus = self._calculate_node_distribution(cpus, max_cpus)
        self.log.warning(
            (
                "Attempting to create scheduler job without 'nodes' and 'cpus_per_node' "
                + "parameters, but your system requires an explicitly specified task distribution."
                + "\n C-Star will attempt "
                + f"\nto use a distribution of {nnodes} nodes with {ncpus} CPUs each, "
                + f"\nbased on {max_cpus} CPUs per node "
                + f"\nand your job requirement of {cpus} CPUS."
            ),
        )
        return cpus, nnodes, ncpus

    def _calculate_node_distribution(
        self, n_cores_required: int, tot_cores_per_node: int
    ) -> tuple[int, int]:
        """Determine how many nodes and cores per node to request from a job scheduler.

        For example, if requiring 192 cores for a job on a system with 128 cores per node,
        this method advises requesting 2 nodes with 96 cores each.

        Parameters:
        -----------
        n_cores_required: int
            The number of cores required for the job
        tot_cores_per_node: int
            The number of cores per node on the target system

        Returns:
        --------
        n_nodes_to_request: int
            The number of nodes to request from the scheduler
        cores_to_request_per_node: int
            The number of cores per node to request from the scheduler
        """
        n_nodes_to_request = ceil(n_cores_required / tot_cores_per_node)
        cores_to_request_per_node = ceil(
            tot_cores_per_node
            - ((n_nodes_to_request * tot_cores_per_node) - n_cores_required)
            / n_nodes_to_request
        )

        return n_nodes_to_request, cores_to_request_per_node


class SlurmJob(SchedulerJob):
    """Represents a job submitted to the SLURM scheduler.

    This class extends `SchedulerJob` to handle SLURM-specific functionality for
    job submission, status retrieval, and script generation.

    Attributes
    ----------
    scheduler : SlurmScheduler
        The SLURM scheduler managing this job.
    commands : str
        The commands to execute within the job script.
    account_key : str
        The account key associated with the job for resource tracking.
    cpus : int
        The total number of CPUs required for the job.
    nodes : int or None
        The number of nodes to request.
        If not provided and a specific nodes x CPUs distribution is required,
        C-Star will attempt to calculate an appropriate number of nodes.
    cpus_per_node : int or None
        The number of CPUs per node to request.
        If not provided and a specific nodes x CPUs distribution is required,
        C-Star will attempt to calculate an appropriate number of CPUs per node.
    script_path : Path
        The file path where the job script will be saved.
    run_path : Path
        The directory where the job will be executed.
    job_name : str
        The name of the job.
    output_file : Path
        The file path for job output.
    queue_name : str
        The name of the SLURM queue (partition or QOS) to which the job will be submitted.
    walltime : str
        The maximum walltime for the job, in the format "HH:MM:SS".
    id : int or None
        The unique job ID assigned by the SLURM scheduler. None if the job has not been submitted.
    status : ExecutionStatus
        The current status of the job, retrieved from SLURM.
    script : str
        The SLURM-specific job script, including directives and commands.

    Methods
    -------
    submit()
        Submit the job to the SLURM scheduler.
    cancel()
        Cancel the job using the SLURM `scancel` command.
    """

    _batch: SlurmBatch | None = None
    _final_status: ExecutionStatus | None = None
    _submitted_at: datetime | None = None

    array: str | None
    """The job's array specification (`--array`), such as `2-3%1`; `None` for a plain job.

    An array job is also requeueable and appends to its output file, since a
    requeued task writes to the file its first run did, and its `output_file`
    may name `%A` (the array's job id) and `%a` (the task index).
    """

    def __init__(self, *args: t.Any, array: str | None = None, **kwargs: t.Any) -> None:
        """Initialize a SlurmJob; the parameters are `SchedulerJob`'s, plus `array`.

        Parameters
        ----------
        *args : Any
            Passed to `SchedulerJob`.
        array : str, optional
            The `--array` specification; `None` makes a plain job.
        **kwargs : Any
            Passed to `SchedulerJob`.
        """
        super().__init__(*args, **kwargs)
        self.array = array

    @property
    def status(self) -> ExecutionStatus:
        """Retrieve the current status of the job from the SLURM scheduler.

        A job read as ended keeps that status, whichever command said so.
        Otherwise the job is looked up with `squeue`, which lists a job from
        submission until shortly after it ends, then with `sacct`, which lags
        behind a busy controller. A job neither lists reads `UNSUBMITTED`, as the
        controller no longer holds it. If `squeue` fails, only `sacct` is used, with
        a warning, and a job it does not list reads `PENDING` for
        `SLURM_UNKNOWN_JOB_GRACE` after submission.

        Returns
        -------
        status: ExecutionStatus
            The current status of the job. Possible values include:
            - `ExecutionStatus.PENDING`: The job has been submitted but is waiting to start.
            - `ExecutionStatus.RUNNING`: The job is currently executing.
            - `ExecutionStatus.ENDING`: The job is completing.
            - `ExecutionStatus.COMPLETED`: The job finished successfully.
            - `ExecutionStatus.CANCELLED`: The job was cancelled before completion.
            - `ExecutionStatus.FAILED`: The job finished unsuccessfully.
            - `ExecutionStatus.UNSUBMITTED`: The job has no id, or no command lists it.
            - `ExecutionStatus.UNKNOWN`: The job state could not be determined.

        Raises
        ------
        RuntimeError
            If `sacct` fails or returns an unexpected result; a failing `squeue`
            does not raise.
        """
        if self._final_status is not None:
            return self._final_status
        status = self._read_status()
        if ExecutionStatus.is_terminal(status):
            self._final_status = status
        return status

    def _read_status(self) -> ExecutionStatus:
        """Read the job's status from `squeue`, then `sacct`, then the grace."""
        if self.id is None:
            return ExecutionStatus.UNSUBMITTED

        live: dict[str, ExecutionStatus] | None
        try:
            live = get_squeue_states_sync([self.id])
        except RuntimeError as ex:
            self.log.warning(f"squeue failed; reading the job status from sacct: {ex}")
            live = None
        if live is not None and (state := live.get(str(self.id))) is not None:
            return state

        batch = self.get_batch()
        if batch is not None and batch.steps:
            return batch.status

        if live is None and within_unknown_job_grace(
            self._submitted_at, SLURM_UNKNOWN_JOB_GRACE
        ):
            return ExecutionStatus.PENDING
        return ExecutionStatus.UNSUBMITTED

    def get_batch(self) -> SlurmBatch | None:
        if self.id is None:
            return None

        # avoid refreshing status if the job is done
        if self._batch is None or not ExecutionStatus.is_terminal(
            self._batch.status,
        ):
            self._batch = get_slurm_batch_sync(self.id)
        return self._batch

    @property
    def script(self) -> str:
        """Generate the SLURM-specific job script to be submitted to the scheduler.
        Includes standard Slurm scheduler directives as well as scheduler-specific
        directives specified by the scheduler.other_scheduler_directives attribute.

        Returns
        -------
        scheduler_script: str
            The complete SLURM job script as a string, ready for submission.
        """
        scheduler_script = "#!/bin/bash"
        scheduler_script += f"\n#SBATCH --job-name={self.job_name}"
        scheduler_script += f"\n#SBATCH --output={self.output_file}"
        if self.array is not None:
            scheduler_script += f"\n#SBATCH --array={self.array}"
            scheduler_script += "\n#SBATCH --requeue"
            scheduler_script += "\n#SBATCH --open-mode=append"
        if isinstance(self.queue, SlurmQOS):
            scheduler_script += f"\n#SBATCH --qos={self.queue_name}"
        elif isinstance(self.queue, SlurmPartition):
            scheduler_script += f"\n#SBATCH --partition={self.queue_name}"
        if self.gpus > 0:
            # PBS names one task count for every node and `--ntasks-per-node` is
            # uniform, so a GPU job carries the same tasks and GPUs on every node
            scheduler_script += f"\n#SBATCH --nodes={self.nodes}"
            scheduler_script += f"\n#SBATCH --ntasks-per-node={self.cpus_per_node}"
            scheduler_script += f"\n#SBATCH --ntasks={self.cpus}"
            if self.requests_gpus:
                scheduler_script += f"\n#SBATCH --gpus-per-node={self.gpus_per_node}"
        elif self.scheduler.requires_task_distribution:
            scheduler_script += f"\n#SBATCH --nodes={self.nodes}"
            scheduler_script += f"\n#SBATCH --ntasks-per-node={self.cpus_per_node}"
        else:
            # a bare --ntasks lets SLURM scatter tasks across nodes; pin the
            # node count whenever it is known (combined with --ntasks,
            # --ntasks-per-node acts as a per-node ceiling)
            if self.nodes is not None:
                scheduler_script += f"\n#SBATCH --nodes={self.nodes}"
            if self.cpus_per_node is not None:
                scheduler_script += f"\n#SBATCH --ntasks-per-node={self.cpus_per_node}"
            scheduler_script += f"\n#SBATCH --ntasks={self.cpus}"
        if self.account_key:
            account = self.scheduler.account_name(self.account_key)
            scheduler_script += f"\n#SBATCH --account={account}"
        if is_flag_enabled(ENV_CSTAR_SLURM_DISABLE_MT):
            scheduler_script += "\n#SBATCH --hint=nomultithread"

        # scheduler_script += "\n#SBATCH --mem-per-cpu=3900"

        scheduler_script += "\n#SBATCH --export=ALL"
        scheduler_script += "\n#SBATCH --mail-type=ALL"
        scheduler_script += f"\n#SBATCH --time={self.walltime}"
        for key, value in self.scheduler_directives.items():
            scheduler_script += f"\n#SBATCH {key} {value}"

        scheduler_script += "\n\nset -e"
        # Fortran automatic arrays overflow the default 8 MB stack at larger tile
        # sizes; srun propagates the limits in effect where it is invoked, so this
        # must precede the commands.
        scheduler_script += "\nulimit -s unlimited"
        # Add roms command to scheduler script
        scheduler_script += f"\n{self.commands}"
        return scheduler_script

    def submit(self) -> int | None:
        """Submit the job to the SLURM scheduler.

        This method saves the job script to the specified `script_path` and submits it
        to the SLURM scheduler using the `sbatch` command. It extracts and stores the
        job ID assigned by SLURM to the 'id' attribute.

        Returns
        -------
        job_id : int
            The unique job ID assigned by the SLURM scheduler.

        Raises
        ------
        RuntimeError
            If the `sbatch` command fails or if the job ID cannot be extracted from the
            submission output.
        """
        self.save_script()
        self.run_path.mkdir(parents=True, exist_ok=True)
        # remove any slurm variables in case submitting from inside another slurm job
        env_vars_to_exclude: list[str] = []
        for k in os.environ.keys():
            if k.startswith("SLURM_"):
                if k not in {"SLURM_CONF", "SLURM_VERSION"}:
                    env_vars_to_exclude.append(k)

        slurm_env = {
            k: v for k, v in os.environ.items() if k not in env_vars_to_exclude
        }

        deps = ":".join(str(d) for d in self.depends_on)
        dep_clause = (
            f" --dependency=afterok:{deps} --kill-on-invalid-dep=yes" if deps else ""
        )

        cmd = f"sbatch{dep_clause} {self.script_path}"

        self.log.debug(f"Submitting job: {cmd}")
        stdout = _run_cmd(
            cmd,
            cwd=self.run_path,
            env=slurm_env,
            msg_err="Non-zero exit code when submitting job.",
            raise_on_error=True,
        )

        # Extract the job ID from the output
        matches = re.search(r"Submitted batch job (\d+)", stdout)
        if matches:
            self._id = int(matches.group(1))
            self._submitted_at = utc_now()
            return self._id
        else:
            raise RuntimeError(f"Failed to parse job ID from sbatch output: {stdout}")

    def cancel(self):
        """Cancel the job in the SLURM scheduler.

        This method cancels the job using the SLURM `scancel` command and provides
        feedback about the cancellation process.

        It can only be used on jobs with RUNNING or PENDING status.

        Raises
        ------
        RuntimeError
            If the `scancel` command fails or returns a non-zero exit code.
        """
        if self.status not in {ExecutionStatus.RUNNING, ExecutionStatus.PENDING}:
            self.log.info(f"Cannot cancel job with status '{self.status}'")
            return

        _run_cmd(
            f"scancel {self.id}",
            cwd=self.run_path,
            raise_on_error=True,
            msg_post=f"Job {self.id} cancelled",
            msg_err="Non-zero exit code when cancelling job.",
        )


class PBSJob(SchedulerJob):
    """Represents a job submitted to the PBS (Portable Batch System) scheduler.

    This class extends `SchedulerJob` to handle PBS-specific functionality for
    job submission, status retrieval, and script generation. It targets PBS Pro
    (and OpenPBS); Torque is not supported.

    Tested on NCAR's Derecho (PBS 2024.1.6): submission, `afterok` dependencies,
    `qdel`, walltime kills and the status mapping (`pbs_status_map`), with the
    captured `qstat` output behind the unit tests.

    Attributes
    ----------
    scheduler : PBSScheduler
        The PBS scheduler managing this job.
    commands : str
        The commands to execute within the job script.
    account_key : str
        The account key associated with the job for resource tracking.
    cpus : int
        The total number of CPUs required for the job.
    nodes : int or None
        The number of nodes to request.
        If not provided and a specific nodes x CPUs distribution is required,
        C-Star will attempt to calculate an appropriate number of nodes.
    cpus_per_node : int or None
        The number of CPUs per node to request.
        If not provided and a specific nodes x CPUs distribution is required,
        C-Star will attempt to calculate an appropriate number of CPUs per node.
    script_path : Path
        The file path where the job script will be saved.
    run_path : Path
        The directory where the job will be executed.
    job_name : str
        The name of the job.
    output_file : Path
        The file path for job output.
    queue_name : str
        The name of the PBS queue to which the job will be submitted.
    walltime : str
        The maximum walltime for the job, in the format "HH:MM:SS".
    id : str or None
        The full job ID `qsub` printed (e.g. `1234567.desched1`). None if the job
        has not been submitted.
    status : ExecutionStatus
        The current status of the job, retrieved from PBS.
    script : str
        The PBS-specific job script, including directives and commands.

    Methods
    -------
    submit()
        Submit the job to the PBS scheduler.
    cancel()
        Cancel the job using the PBS `qdel` command.
    """

    _info: PBSJobInfo | None = None
    _submitted_at: datetime | None = None

    @property
    def script(self) -> str:
        """Generate the PBS-specific job script to be submitted to the scheduler.

        Includes standard PBS directives as well as scheduler-specific directives
        specified by the scheduler.other_scheduler_directives attribute.

        Returns
        -------
        scheduler_script : str
            The complete PBS job script as a string, ready for submission.
        """
        scheduler_script = "#PBS -S /bin/bash"
        scheduler_script += f"\n#PBS -N {self.job_name}"
        scheduler_script += f"\n#PBS -o {self.output_file}"
        if self.account_key:
            # unset, PBS charges the default project (e.g. NCAR's `PBS_ACCOUNT`)
            account = self.scheduler.account_name(self.account_key)
            scheduler_script += f"\n#PBS -A {account}"
        # PBS has no day form; fold a `D-HH:MM:SS` request into hours
        walltime = "{:02d}:{:02d}:{:02d}".format(*parse_walltime(self.walltime or ""))
        if self.gpus > 0:
            # `_gpu_distribution` sets a uniform `cpus_per_node` and `gpus_per_node`
            ncpus = (
                self.scheduler.gpu.cores_per_node if self.scheduler.gpu else None
            ) or self.cpus_per_node
            select = f"select={self.nodes}:ncpus={ncpus}:mpiprocs={self.cpus_per_node}"
            if self.requests_gpus:
                select += f":ngpus={self.gpus_per_node}"
        else:
            # `mpiprocs` lists each host that many times in PBS_NODEFILE, which
            # places the MPI ranks and gives `ranks_per_node` its count; without
            # it each host is listed once
            select = (
                f"select={self.nodes}:ncpus={self.cpus_per_node}"
                f":mpiprocs={self.cpus_per_node}"
            )
        scheduler_script += f"\n#PBS -l {select},walltime={walltime}"
        scheduler_script += f"\n#PBS -q {self.queue_name}"
        scheduler_script += "\n#PBS -j oe"
        scheduler_script += "\n#PBS -k eod"
        scheduler_script += "\n#PBS -V"
        for key, value in self.scheduler_directives.items():
            scheduler_script += f"\n#PBS {key} {value}"

        scheduler_script += "\n\nset -e"
        # Fortran automatic arrays overflow the default 8 MB stack at larger tile
        # sizes, so this must precede the commands. Not checked on Derecho: whether the
        # MPI launcher carries the limit to the ranks on other nodes.
        scheduler_script += "\nulimit -s unlimited"
        # a PBS job starts in the user's home directory
        scheduler_script += "\ncd ${PBS_O_WORKDIR}"
        scheduler_script += f"\n{self.commands}"
        return scheduler_script

    @property
    def status(self) -> ExecutionStatus:
        """Retrieve the current status of the job from the PBS scheduler.

        This property queries PBS with `qstat -x` (see `get_pbs_jobs_sync`), which
        also reports a finished job while the server keeps its history, and maps
        its state through `pbs_status_map`. A job that has finished, or that the
        server has forgotten, is not asked about again; a job submitted here that
        `qstat` names unknown within `PBS_UNKNOWN_JOB_GRACE` is.

        Returns
        -------
        status : ExecutionStatus
            The current status of the job. Possible values include:
            - `ExecutionStatus.PENDING`: The job has been submitted but is waiting to
              start, or `qstat` has not seen it yet (it names a job submitted here
              less than `PBS_UNKNOWN_JOB_GRACE` ago unknown).
            - `ExecutionStatus.HELD`: The job is held, as it is while it waits on its
              dependencies.
            - `ExecutionStatus.RUNNING`: The job is currently executing.
            - `ExecutionStatus.ENDING`: The job is in the process of ending.
            - `ExecutionStatus.COMPLETED`: The job finished successfully.
            - `ExecutionStatus.CANCELLED`: The job was deleted, or never ran.
            - `ExecutionStatus.TIMEOUT`: The job ran past its walltime.
            - `ExecutionStatus.FAILED`: The job finished unsuccessfully.
            - `ExecutionStatus.UNKNOWN`: The server has forgotten the job (it left
              the server's history), or reported a state C-Star does not know.

        Raises
        ------
        RuntimeError
            If the `qstat` command fails for a reason other than an unknown job,
            or its output cannot be read.
        """
        if self._id is None:
            return ExecutionStatus.UNSUBMITTED

        # a finished job's status cannot change, and a job the server has
        # forgotten does not come back
        info = self._info
        if info is None or not (
            info.forgotten or ExecutionStatus.is_terminal(info.status)
        ):
            job_id = str(self._id)
            info = get_pbs_jobs_sync([job_id])[job_id]
            if info.forgotten and within_unknown_job_grace(
                self._submitted_at, PBS_UNKNOWN_JOB_GRACE
            ):
                # a lagging `qstat` has not seen the job yet; ask again next time
                return ExecutionStatus.PENDING
            self._info = info
        return info.status

    def submit(self) -> str:
        """Submit the job to the PBS scheduler.

        This method saves the job script to the specified `script_path` and submits it
        to the PBS scheduler using the `qsub` command, after the jobs in
        `depends_on` succeed (`-W depend=afterok`). PBS Pro deletes a job whose
        `afterok` dependency fails. It stores the full job ID PBS assigns.

        Returns
        -------
        job_id : str
            The full job ID, e.g. `1234567.desched1`.

        Raises
        ------
        RuntimeError
            If the `qsub` command fails or if the job ID cannot be parsed from the
            submission output.
        """
        self.save_script()
        self.run_path.mkdir(parents=True, exist_ok=True)

        deps = ":".join(str(d) for d in self.depends_on)
        dep_clause = f" -W {shlex.quote(f'depend=afterok:{deps}')}" if deps else ""
        cmd = f"qsub{dep_clause} {shlex.quote(str(self.script_path))}"

        self.log.debug(f"Submitting job: {cmd}")
        stdout = _run_cmd(
            cmd,
            cwd=self.run_path,
            raise_on_error=True,
            msg_err="Non-zero exit code when submitting job.",
        )

        # the id is the last line; a site's submit filter may print others first
        lines = [line.strip() for line in stdout.splitlines() if line.strip()]
        job_id = lines[-1] if lines else ""
        if not PBS_JOB_ID.match(job_id):
            raise RuntimeError(f"Unexpected job ID format from qsub: {stdout}")

        self._id = job_id
        self._submitted_at = utc_now()
        return job_id

    def cancel(self):
        """Cancel the job in the PBS scheduler.

        This method cancels the job using the PBS `qdel` command and provides feedback
        about the cancellation process. The job must be in a state that allows cancellation
        (i.e., PENDING, HELD or RUNNING).

        Raises
        ------
        RuntimeError
            If the `qdel` command fails or returns a non-zero exit code.
        """
        status = self.status
        if status not in {
            ExecutionStatus.RUNNING,
            ExecutionStatus.PENDING,
            ExecutionStatus.HELD,
        }:
            self.log.info(f"Cannot cancel job with status {status}")
            return

        _run_cmd(
            f"qdel {self.id}",
            cwd=self.run_path,
            msg_err="Non-zero exit code when cancelling job.",
            msg_post=f"Job {self.id} cancelled",
            raise_on_error=True,
        )
