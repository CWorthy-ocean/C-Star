"""Tests of `PBSJob` and the `qstat` reading behind it.

What PBS prints is read from output captured on NCAR's Derecho, kept in
`fixtures/pbs/` (the README there says what is not verbatim); every job id is
read through `jobs.json`.
"""

import json
import logging
import os
from datetime import timedelta
from pathlib import Path
from typing import Any
from unittest.mock import MagicMock, PropertyMock, patch

import pytest

from cstar.execution import scheduler_job
from cstar.execution.scheduler_job import (
    ENV_QSCACHE_BYPASS,
    PBS_UNKNOWN_JOB_GRACE,
    ExecutionStatus,
    PBSJob,
    get_pbs_jobs,
    get_pbs_jobs_sync,
    pbs_execution_status,
    pbs_sequence_number,
)
from cstar.system.scheduler import PBSQueue, PBSScheduler

LIVE_EXPECTED = {
    "queued": ExecutionStatus.PENDING,
    "held_on_dependency": ExecutionStatus.HELD,
    "running": ExecutionStatus.RUNNING,
}
FINISHED_EXPECTED = {
    "exit_0": ExecutionStatus.COMPLETED,
    "exit_3": ExecutionStatus.FAILED,
    "deleted_running": ExecutionStatus.CANCELLED,
    "deleted_held": ExecutionStatus.CANCELLED,
    "walltime": ExecutionStatus.TIMEOUT,
    "dependency_failed": ExecutionStatus.CANCELLED,
}
ROOT_ONLY = json.dumps(
    {"timestamp": 1, "pbs_version": "2022.1.1", "pbs_server": "desched1"}
)


def completed(stdout: str = "", stderr: str = "", returncode: int = 0) -> MagicMock:
    """Build a stand-in for a `subprocess.run` result."""
    return MagicMock(returncode=returncode, stdout=stdout, stderr=stderr)


def read_fixture(fixtures: Path, name: str) -> str:
    """Read a fixture file by the name `jobs.json` gives it."""
    return (fixtures / name).read_text()


def qstat_command(mock_run: MagicMock, call: int = 0) -> str:
    """Return the command line of a mocked `subprocess.run` call."""
    return str(mock_run.call_args_list[call].args[0])


class TestPBSJob:
    """Tests for the `PBSJob` class: script, submit, cancel and status."""

    def setup_method(self, method: Any) -> None:
        """Set up a PBS queue, scheduler and common job parameters.

        Parameters
        ----------
        method : Callable
            The test method being executed (unused).
        """
        self.mock_queue = PBSQueue(name="test_queue", max_walltime="02:00:00")
        self.scheduler = PBSScheduler(
            queues=[self.mock_queue],
            primary_queue_name="test_queue",
            other_scheduler_directives={"mock_directive": "mock_value"},
        )
        self.common_job_params: dict[str, Any] = {
            "scheduler": self.scheduler,
            "commands": "echo Hello, World",
            "account_key": "test_account",
            "cpus": 4,
            "nodes": 2,
            "walltime": "02:00:00",
            "job_name": "test_pbs_job",
            "output_file": "/test/pbs_output.log",
            "queue_name": "test_queue",
        }

    def make_job(self, tmp_path: Path, **extra: Any) -> PBSJob:
        """Build a `PBSJob` with the common parameters and paths in `tmp_path`."""
        return PBSJob(
            **{
                **self.common_job_params,
                "script_path": tmp_path / "test_pbs_job.sh",
                "run_path": tmp_path,
                **extra,
            }
        )

    def test_script(self) -> None:
        """The script carries the directives, then `set -e`, `ulimit` and `cd`."""
        job = PBSJob(**self.common_job_params)

        expected = (
            "#PBS -S /bin/bash\n"
            "#PBS -N test_pbs_job\n"
            "#PBS -o /test/pbs_output.log\n"
            "#PBS -A test_account\n"
            "#PBS -l select=2:ncpus=2:mpiprocs=2,walltime=02:00:00\n"
            "#PBS -q test_queue\n"
            "#PBS -j oe\n"
            "#PBS -k eod\n"
            "#PBS -V\n"
            "#PBS mock_directive mock_value\n"
            "\n"
            "set -e\n"
            "ulimit -s unlimited\n"
            "cd ${PBS_O_WORKDIR}\n"
            "echo Hello, World"
        )
        assert job.script.strip() == expected

    def test_script_omits_an_empty_account(self):
        """Without an account the script carries no `-A`, so PBS charges the user's
        default project (NCAR's `PBS_ACCOUNT`) instead of rejecting an empty one.
        """
        job = PBSJob(**{**self.common_job_params, "account_key": ""})

        assert "#PBS -A" not in job.script

    def test_script_folds_a_day_form_walltime_into_hours(self):
        """PBS has no `D-HH:MM:SS` form, so the directive carries plain hours."""
        queue = PBSQueue(name="long", max_walltime="72:00:00")
        scheduler = PBSScheduler(queues=[queue], primary_queue_name="long")
        params = {
            **self.common_job_params,
            "scheduler": scheduler,
            "queue_name": "long",
        }
        job = PBSJob(**{**params, "walltime": "1-06:30:00"})

        assert "walltime=30:30:00" in job.script
        assert job.walltime == "1-06:30:00"

    def test_submit(
        self, tmp_path: Path, pbs_fixtures_dir: Path, pbs_jobs_index: dict[str, Any]
    ) -> None:
        """`submit` keeps the full id `qsub` prints and runs `qsub <script>`."""
        qsub = pbs_jobs_index["qsub"]
        job = self.make_job(tmp_path)
        with patch("subprocess.run") as run:
            run.return_value = completed(read_fixture(pbs_fixtures_dir, qsub["file"]))
            returned = job.submit()

        assert returned == qsub["job_id"]
        assert job.id == qsub["job_id"]
        assert isinstance(job.id, str)
        assert qstat_command(run) == f"qsub {job.script_path}"
        assert job.script_path.exists()

    def test_submit_with_dependencies(
        self, tmp_path: Path, pbs_jobs_index: dict[str, Any]
    ) -> None:
        """`depends_on` becomes `-W depend=afterok:<a>:<b>`."""
        a = pbs_jobs_index["finished"]["jobs"]["exit_0"]
        b = pbs_jobs_index["finished"]["jobs"]["exit_3"]
        job = self.make_job(tmp_path, depends_on=[a, b])
        with patch("subprocess.run") as run:
            run.return_value = completed(f"{pbs_jobs_index['qsub']['job_id']}\n")
            job.submit()

        assert f"-W depend=afterok:{a}:{b}" in qstat_command(run)

    def test_submit_takes_last_line(self, tmp_path: Path) -> None:
        """A submit filter's extra output before the id is ignored."""
        job = self.make_job(tmp_path)
        stdout = "note from a submit filter\n123.desched1.hsn.de.hpc.ucar.edu\n"
        with patch("subprocess.run") as run:
            run.return_value = completed(stdout)
            job.submit()

        assert job.id == "123.desched1.hsn.de.hpc.ucar.edu"

    @pytest.mark.parametrize(
        "returncode, stdout, stderr, match_message",
        [
            (1, "", "Error submitting job", "Non-zero exit code when submitting job"),
            (0, "InvalidJobIDFormat", "", "Unexpected job ID format from qsub"),
        ],
    )
    @patch("subprocess.run")
    def test_submit_raises(
        self,
        mock_subprocess: MagicMock,
        returncode: int,
        stdout: str,
        stderr: str,
        match_message: str,
        tmp_path: Path,
    ) -> None:
        """`submit` raises for a failed `qsub` or an id it cannot read."""
        mock_subprocess.return_value = completed(stdout, stderr, returncode)
        job = self.make_job(tmp_path)

        with pytest.raises(RuntimeError, match=match_message):
            job.submit()

    @patch("subprocess.run")
    @patch("cstar.execution.scheduler_job.PBSJob.status", new_callable=PropertyMock)
    def test_cancel_running_job(
        self, mock_status: MagicMock, mock_subprocess: MagicMock, tmp_path: Path
    ) -> None:
        """Cancelling a running job runs `qdel` with the full id."""
        mock_status.return_value = ExecutionStatus.RUNNING
        mock_subprocess.return_value = completed()
        job = PBSJob(**self.common_job_params, run_path=tmp_path)
        job._id = "12345.desched1"

        job.cancel()

        mock_subprocess.assert_called_once_with(
            "qdel 12345.desched1",
            shell=True,
            cwd=tmp_path,
            capture_output=True,
            text=True,
        )

    @patch("subprocess.run")
    @patch("cstar.execution.scheduler_job.PBSJob.status", new_callable=PropertyMock)
    def test_cancel_completed_job(
        self,
        mock_status: MagicMock,
        mock_subprocess: MagicMock,
        tmp_path: Path,
        caplog: pytest.LogCaptureFixture,
    ) -> None:
        """A job that already finished is not sent to `qdel`."""
        mock_status.return_value = "completed"
        job = PBSJob(**self.common_job_params, run_path=tmp_path)
        job._id = "12345.desched1"
        caplog.set_level(logging.INFO, logger=job.log.name)

        job.cancel()

        assert "Cannot cancel job with status completed" in caplog.text
        mock_subprocess.assert_not_called()

    @patch("subprocess.run")
    @patch("cstar.execution.scheduler_job.PBSJob.status", new_callable=PropertyMock)
    def test_cancel_failure(
        self, mock_status: MagicMock, mock_subprocess: MagicMock, tmp_path: Path
    ) -> None:
        """A failing `qdel` raises."""
        mock_status.return_value = ExecutionStatus.RUNNING
        mock_subprocess.return_value = completed(
            stderr="Error cancelling job", returncode=1
        )
        job = PBSJob(**self.common_job_params, run_path=tmp_path)
        job._id = "12345.desched1"

        with pytest.raises(
            RuntimeError, match="Non-zero exit code when cancelling job"
        ):
            job.cancel()

    @patch("subprocess.run")
    def test_status_of_a_finished_job(
        self,
        mock_subprocess: MagicMock,
        pbs_fixtures_dir: Path,
        pbs_jobs_index: dict[str, Any],
    ) -> None:
        """`PBSJob.status` maps a finished job's record."""
        finished = pbs_jobs_index["finished"]
        mock_subprocess.return_value = completed(
            read_fixture(pbs_fixtures_dir, finished["file"])
        )
        job = PBSJob(**self.common_job_params)
        job._id = finished["jobs"]["walltime"]

        assert job.status == ExecutionStatus.TIMEOUT

    @patch("subprocess.run")
    def test_status_caches_a_terminal_status(
        self,
        mock_subprocess: MagicMock,
        pbs_fixtures_dir: Path,
        pbs_jobs_index: dict[str, Any],
    ) -> None:
        """A terminal status is not asked for again."""
        finished = pbs_jobs_index["finished"]
        mock_subprocess.return_value = completed(
            read_fixture(pbs_fixtures_dir, finished["file"])
        )
        job = PBSJob(**self.common_job_params)
        job._id = finished["jobs"]["exit_0"]

        assert job.status == ExecutionStatus.COMPLETED
        assert job.status == ExecutionStatus.COMPLETED
        assert mock_subprocess.call_count == 1

    @patch("subprocess.run")
    def test_status_of_a_forgotten_job(
        self, mock_subprocess: MagicMock, pbs_fixtures_dir: Path, pbs_jobs_index: dict
    ) -> None:
        """`PBSJob.status` is UNKNOWN, not an error, for a forgotten job."""
        forgotten = pbs_jobs_index["forgotten"]
        mock_subprocess.return_value = completed(
            ROOT_ONLY,
            read_fixture(pbs_fixtures_dir, forgotten["stderr_file"]),
            forgotten["exit_code"],
        )
        job = PBSJob(**self.common_job_params)
        job._id = forgotten["job_id"]

        assert job.status == ExecutionStatus.UNKNOWN
        assert job.status == ExecutionStatus.UNKNOWN
        assert mock_subprocess.call_count == 1

    def test_status_of_a_job_qstat_has_not_seen_yet(
        self, tmp_path: Path, pbs_fixtures_dir: Path, pbs_jobs_index: dict
    ) -> None:
        """A job submitted here that a caching `qstat` names unknown is PENDING and
        asked about again, until `PBS_UNKNOWN_JOB_GRACE` has passed.
        """
        cache = pbs_jobs_index["qstat_cache"]
        job_id = cache["deleted_held"]["unknown"][0]
        job = self.make_job(tmp_path)
        with patch("subprocess.run") as run:
            run.return_value = completed(f"{job_id}\n")
            job.submit()
            run.return_value = completed(
                read_fixture(pbs_fixtures_dir, cache["deleted_held"]["file"]),
                "",
                cache["exit_code"],
            )

            assert job.status == ExecutionStatus.PENDING
            assert job.status == ExecutionStatus.PENDING
            assert run.call_count == 3

            assert job._submitted_at is not None
            job._submitted_at -= PBS_UNKNOWN_JOB_GRACE + timedelta(seconds=1)
            assert job.status == ExecutionStatus.UNKNOWN
            assert job.status == ExecutionStatus.UNKNOWN
            assert run.call_count == 4


@pytest.mark.parametrize("scenario", list(LIVE_EXPECTED))
def test_live_jobs(
    scenario: str, pbs_fixtures_dir: Path, pbs_jobs_index: dict[str, Any]
) -> None:
    """Live jobs map to PENDING, HELD or RUNNING."""
    live = pbs_jobs_index["live"]
    job_id = live["jobs"][scenario]
    with patch("subprocess.run") as run:
        run.return_value = completed(read_fixture(pbs_fixtures_dir, live["file"]))
        jobs = get_pbs_jobs_sync([job_id])

    assert jobs[job_id].status == LIVE_EXPECTED[scenario]


@pytest.mark.parametrize("scenario", list(FINISHED_EXPECTED))
def test_finished_jobs(
    scenario: str, pbs_fixtures_dir: Path, pbs_jobs_index: dict[str, Any]
) -> None:
    """Finished jobs map by substate and exit status."""
    finished = pbs_jobs_index["finished"]
    job_id = finished["jobs"][scenario]
    with patch("subprocess.run") as run:
        run.return_value = completed(read_fixture(pbs_fixtures_dir, finished["file"]))
        jobs = get_pbs_jobs_sync([job_id])

    assert jobs[job_id].status == FINISHED_EXPECTED[scenario]


@pytest.mark.parametrize(
    "state, substate, exit_status, expected",
    [
        ("W", None, None, ExecutionStatus.PENDING),
        ("T", None, None, ExecutionStatus.PENDING),
        ("M", None, None, ExecutionStatus.PENDING),
        ("B", None, None, ExecutionStatus.RUNNING),
        ("S", None, None, ExecutionStatus.RUNNING),
        ("U", None, None, ExecutionStatus.RUNNING),
        ("E", None, None, ExecutionStatus.ENDING),
        ("X", None, 0, ExecutionStatus.COMPLETED),
        # substate 91 (a `qdel`): exit 0 means the script had finished (Derecho)
        ("F", 91, 0, ExecutionStatus.COMPLETED),
        ("F", 91, None, ExecutionStatus.CANCELLED),
        ("F", 91, 271, ExecutionStatus.CANCELLED),
        ("C", None, None, ExecutionStatus.UNKNOWN),
    ],
)
def test_pbs_execution_status(
    state: str, substate: int | None, exit_status: int | None, expected: ExecutionStatus
) -> None:
    """State letters the fixtures do not cover map as documented."""
    assert pbs_execution_status(state, substate, exit_status) == expected


def test_batch_is_one_call(
    pbs_fixtures_dir: Path, pbs_jobs_index: dict[str, Any]
) -> None:
    """Several ids cost one `qstat` call and come back keyed as given."""
    finished = pbs_jobs_index["finished"]
    ids = list(finished["jobs"].values())
    with patch("subprocess.run") as run:
        run.return_value = completed(read_fixture(pbs_fixtures_dir, finished["file"]))
        jobs = get_pbs_jobs_sync(ids)

    assert run.call_count == 1
    command = qstat_command(run)
    assert all(job_id in command for job_id in ids)
    assert list(jobs) == ids
    assert {s: jobs[finished["jobs"][s]].status for s in finished["jobs"]} == (
        FINISHED_EXPECTED
    )


def test_short_id_matches_by_sequence_number(
    pbs_fixtures_dir: Path, pbs_jobs_index: dict[str, Any]
) -> None:
    """An id without its server part is matched on its sequence number."""
    finished = pbs_jobs_index["finished"]
    short = pbs_sequence_number(finished["jobs"]["exit_3"])
    assert short != finished["jobs"]["exit_3"]
    with patch("subprocess.run") as run:
        run.return_value = completed(read_fixture(pbs_fixtures_dir, finished["file"]))
        jobs = get_pbs_jobs_sync([short])

    assert list(jobs) == [short]
    assert jobs[short].status == ExecutionStatus.FAILED


def test_forgotten_job(pbs_fixtures_dir: Path, pbs_jobs_index: dict[str, Any]) -> None:
    """An id the server names unknown is `forgotten`, with status UNKNOWN."""
    forgotten = pbs_jobs_index["forgotten"]
    with patch("subprocess.run") as run:
        run.return_value = completed(
            ROOT_ONLY,
            read_fixture(pbs_fixtures_dir, forgotten["stderr_file"]),
            forgotten["exit_code"],
        )
        jobs = get_pbs_jobs_sync([forgotten["job_id"]])

    assert jobs[forgotten["job_id"]].forgotten is True
    assert jobs[forgotten["job_id"]].status == ExecutionStatus.UNKNOWN


def test_mixed_batch(pbs_fixtures_dir: Path, pbs_jobs_index: dict[str, Any]) -> None:
    """A known id and a forgotten one in one call: one record, one forgotten."""
    finished = pbs_jobs_index["finished"]
    forgotten = pbs_jobs_index["forgotten"]
    known = finished["jobs"]["exit_0"]
    with patch("subprocess.run") as run:
        run.return_value = completed(
            read_fixture(pbs_fixtures_dir, finished["file"]),
            read_fixture(pbs_fixtures_dir, forgotten["stderr_file"]),
            forgotten["exit_code"],
        )
        jobs = get_pbs_jobs_sync([known, forgotten["job_id"]])

    assert jobs[known].forgotten is False
    assert jobs[known].status == ExecutionStatus.COMPLETED
    assert jobs[forgotten["job_id"]].forgotten is True


def test_server_down(pbs_fixtures_dir: Path, pbs_jobs_index: dict[str, Any]) -> None:
    """An unreachable server raises rather than reading as a forgotten job."""
    down = pbs_jobs_index["server_down"]
    with patch("subprocess.run") as run:
        run.return_value = completed(
            ROOT_ONLY,
            read_fixture(pbs_fixtures_dir, down["stderr_file"]),
            down["exit_code"],
        )
        with pytest.raises(RuntimeError, match="Failed to retrieve job status using"):
            get_pbs_jobs_sync(["1.desched1"])


@pytest.mark.parametrize("scenario", ["just_submitted", "deleted_held"])
def test_caching_qstat_unknown_ids_on_stdout(
    scenario: str, pbs_fixtures_dir: Path, pbs_jobs_index: dict[str, Any]
) -> None:
    """NCAR's caching `qstat` names unknown ids on stdout, inside the JSON, with
    exit 153 and empty stderr (captured on Derecho): each id reads as unknown,
    not as a failed query, and the JSON left parses without the plain fallback.
    """
    cache = pbs_jobs_index["qstat_cache"]
    ids = cache[scenario]["unknown"]
    with patch("subprocess.run") as run:
        run.return_value = completed(
            read_fixture(pbs_fixtures_dir, cache[scenario]["file"]),
            "",
            cache["exit_code"],
        )
        jobs = get_pbs_jobs_sync(ids)

    assert run.call_count == 1
    assert list(jobs) == ids
    assert all(jobs[job_id].forgotten for job_id in ids)


def test_caching_qstat_known_and_unknown_ids(
    pbs_fixtures_dir: Path, pbs_jobs_index: dict[str, Any]
) -> None:
    """With known and unknown ids in one call, the wrapper's unknown-id lines are
    taken out of the JSON around the record it prints.
    """
    mixed = pbs_jobs_index["qstat_cache"]["mixed"]
    (known, state), *_ = mixed["known"].items()
    ids = [mixed["unknown"][0], known, mixed["unknown"][1]]
    with patch("subprocess.run") as run:
        run.return_value = completed(
            read_fixture(pbs_fixtures_dir, mixed["file"]),
            "",
            pbs_jobs_index["qstat_cache"]["exit_code"],
        )
        jobs = get_pbs_jobs_sync(ids)

    assert run.call_count == 1
    assert jobs[known].forgotten is False
    assert jobs[known].job_state == state
    assert jobs[known].status == ExecutionStatus.RUNNING
    assert all(jobs[job_id].forgotten for job_id in mixed["unknown"])


def test_unknown_job_text_inside_a_record_is_kept() -> None:
    """The wrapper's error text inside a record (an exported variable's value)
    names no id asked about: it is neither an unknown id nor removed.
    """
    job_id = "12345.desched1"
    text = "qstat: Unknown Job Id 999.desched1"
    record = {"Jobs": {job_id: {"job_state": "R", "Variable_List": {"NOTE": text}}}}
    with patch("subprocess.run") as run:
        run.return_value = completed(json.dumps(record))
        jobs = get_pbs_jobs_sync([job_id])

    assert run.call_count == 1
    assert jobs[job_id].status == ExecutionStatus.RUNNING


def test_qstat_bypasses_a_caching_qstat(
    pbs_fixtures_dir: Path, pbs_jobs_index: dict[str, Any]
) -> None:
    """`qstat` runs with `ENV_QSCACHE_BYPASS` in its own environment only, never
    in C-Star's, which `#PBS -V` would copy into every job.
    """
    finished = pbs_jobs_index["finished"]
    with (
        patch.dict(os.environ, {"CSTAR_TEST_MARKER": "kept"}),
        patch("subprocess.run") as run,
    ):
        os.environ.pop(ENV_QSCACHE_BYPASS, None)
        run.return_value = completed(read_fixture(pbs_fixtures_dir, finished["file"]))
        get_pbs_jobs_sync([finished["jobs"]["exit_0"]])

        env = run.call_args.kwargs["env"]
        assert env[ENV_QSCACHE_BYPASS] == "1"
        assert env["CSTAR_TEST_MARKER"] == "kept"
        assert ENV_QSCACHE_BYPASS not in os.environ


def test_generic_qstat_failure() -> None:
    """Any other non-zero qstat exit raises."""
    with patch("subprocess.run") as run:
        run.return_value = completed("", "Error: qstat command failed", 1)
        with pytest.raises(RuntimeError, match="Failed to retrieve job status using"):
            get_pbs_jobs_sync(["12345.desched1"])


def test_job_missing_from_output() -> None:
    """An id neither reported nor named unknown raises."""
    with patch("subprocess.run") as run:
        run.return_value = completed(json.dumps({"Jobs": {}}))
        with pytest.raises(RuntimeError, match="Job ID 12345.desched1 not found"):
            get_pbs_jobs_sync(["12345.desched1"])


def test_json_fallback_to_plain_output(
    pbs_fixtures_dir: Path,
    pbs_jobs_index: dict[str, Any],
    caplog: pytest.LogCaptureFixture,
) -> None:
    """Unparseable JSON falls back to `qstat -x -f` plain output, with a warning."""
    finished = pbs_jobs_index["finished"]
    ids = list(finished["jobs"].values())
    scheduler_job.log.addHandler(caplog.handler)
    caplog.set_level(logging.WARNING, logger=scheduler_job.log.name)
    try:
        with patch("subprocess.run") as run:
            run.side_effect = [
                completed("Invalid JSON"),
                completed(read_fixture(pbs_fixtures_dir, finished["text_file"])),
            ]
            jobs = get_pbs_jobs_sync(ids)
    finally:
        scheduler_job.log.removeHandler(caplog.handler)

    assert {s: jobs[finished["jobs"][s]].status for s in finished["jobs"]} == (
        FINISHED_EXPECTED
    )
    assert "-F json" in qstat_command(run, 0)
    assert "-F json" not in qstat_command(run, 1)
    assert "-V" in caplog.text


def test_json_fallback_finding_nothing() -> None:
    """If the plain output holds no job either, the JSON error is raised."""
    with patch("subprocess.run") as run:
        run.side_effect = [completed("Invalid JSON"), completed("Invalid JSON")]
        with pytest.raises(RuntimeError, match="Failed to parse JSON from qstat"):
            get_pbs_jobs_sync(["12345.desched1"])


def test_newline_inside_a_string_value() -> None:
    """A raw newline in a `Variable_List` value (an exported function) parses."""
    job_id = "12345.desched1"
    record = {
        "Jobs": {
            job_id: {
                "job_state": "R",
                "Variable_List": {"BASH_FUNC_f%%": "() {  echo a\n echo b\n}"},
            }
        }
    }
    raw = json.dumps(record).replace("\\n", "\n")
    assert "\n" in raw.split('"BASH_FUNC_f%%"')[1]
    with patch("subprocess.run") as run:
        run.return_value = completed(raw)
        jobs = get_pbs_jobs_sync([job_id])

    assert jobs[job_id].status == ExecutionStatus.RUNNING


@pytest.mark.parametrize("exit_status", ["0", 0])
def test_exit_status_as_string_or_number(exit_status: str | int) -> None:
    """`Exit_status` may be a string or a number."""
    job_id = "12345.desched1"
    record = {"Jobs": {job_id: {"job_state": "F", "Exit_status": exit_status}}}
    with patch("subprocess.run") as run:
        run.return_value = completed(json.dumps(record))
        jobs = get_pbs_jobs_sync([job_id])

    assert jobs[job_id].status == ExecutionStatus.COMPLETED


async def test_async_matches_sync(
    pbs_fixtures_dir: Path, pbs_jobs_index: dict[str, Any]
) -> None:
    """`get_pbs_jobs` returns what the sync version does."""
    finished = pbs_jobs_index["finished"]
    ids = list(finished["jobs"].values())
    with patch("subprocess.run") as run:
        run.return_value = completed(read_fixture(pbs_fixtures_dir, finished["file"]))
        sync = get_pbs_jobs_sync(ids)
        result = await get_pbs_jobs(ids)

    assert result == sync


def test_no_ids_no_call() -> None:
    """No ids means no `qstat`."""
    with patch("subprocess.run") as run:
        assert get_pbs_jobs_sync([]) == {}
    run.assert_not_called()
