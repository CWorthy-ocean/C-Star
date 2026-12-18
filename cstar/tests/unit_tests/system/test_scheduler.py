import logging
from pathlib import Path
from unittest.mock import MagicMock, PropertyMock, patch

import pytest

from cstar.system.scheduler import (
    PBSQueue,
    PBSScheduler,
    Queue,
    QueueNotFoundError,
    SlurmArrayTask,
    SlurmPartition,
    SlurmQOS,
    SlurmScheduler,
    array_task_ids,
    format_walltime,
    in_scheduler_job,
    is_array_task_id,
    query_max_cpus_per_node_via_sinfo,
    query_max_submit_via_sacctmgr,
    query_max_walltime_via_sacctmgr,
    query_max_walltime_via_sinfo,
    ranks_per_node,
    scheduler_job_id,
    slurm_array_task,
    slurm_job_id,
)

################################################################################


class MockQueue(Queue):
    """Mock subclass of the Queue ABC used for testing."""

    def _default_max_walltime_method(self):
        """Mock implementation of the max_walltime abstractmethod for Queue."""
        pass


class TestQueue:
    """Unit tests for the Queue and its subclasses (SlurmQueue, PBSQueue).

    These tests cover the initialization and functionality of the base Queue class
    and its specific implementations for Slurm and PBS job schedulers.

    Tests
    -----
    test_queue_initialization
        Verify initialization of a basic Queue object.
    test_queue_initialization_with_query_name
        Ensure query_name is correctly set when explicitly provided.
    test_slurmqos_max_walltime
        Test the max_walltime property of SlurmQOS, ensuring correct system call.
    test_slurmpartition_max_walltime
        Test the max_walltime property of SlurmQOS, ensuring correct system call.
    test_slurmqueue_max_nodes
        Test the max_nodes property of SlurmQueue, ensuring correct system call.
    test_pbsqueue_initialization
        Test initialization of a PBSQueue with max_walltime.

    Fixtures
    --------
    mock_subprocess_run
        Mocks subprocess.run to simulate system commands without actual execution.
    """

    @pytest.fixture
    def mock_subprocess_run(self):
        """Mock subprocess.run for testing system command execution.

        This fixture ensures that subprocess.run calls are intercepted,
        allowing tests to simulate their outputs or errors without running
        actual commands.

        Yields
        ------
        mock_run : unittest.mock.MagicMock
            A mock object for subprocess.run.
        """
        with patch("subprocess.run") as mock_run:
            yield mock_run

    def test_queue_initialization(self):
        """Verify initialization of a basic Queue object."""
        queue = MockQueue(name="general")
        assert queue.name == "general"
        assert queue.query_name == "general"  # Default to the same name

    def test_queue_initialization_with_query_name(self):
        """Ensure query_name is correctly set when explicitly provided."""
        queue = MockQueue(name="general", query_name="specific")
        assert queue.name == "general"
        assert queue.query_name == "specific"

    def test_slurmqos_max_walltime(self, mock_subprocess_run):
        """Test the max_walltime property of SlurmQOS.

        Simulates a successful system command to retrieve the maximum walltime.
        """
        mock_subprocess_run.return_value = MagicMock(
            returncode=0, stdout="general|02:00:00", stderr=""
        )
        slurm_qos = SlurmQOS(name="general")
        assert slurm_qos.max_walltime == "02:00:00"

        mock_subprocess_run.assert_called_once_with(
            "sacctmgr show qos general format=Name,MaxWall --noheader --parsable2",
            shell=True,
            text=True,
            capture_output=True,
        )

    def test_slurmpartition_max_walltime(self, mock_subprocess_run):
        """Test the max_walltime property of SlurmPartition.

        Simulates a successful system command to retrieve the maximum walltime.
        """
        mock_subprocess_run.return_value = MagicMock(
            returncode=0, stdout="2-01:00:00", stderr=""
        )
        slurm_ptn = SlurmPartition(name="general")
        assert slurm_ptn.max_walltime == "49:00:00"

        mock_subprocess_run.assert_called_once_with(
            "sinfo --noheader --format='%l' --partition=general",
            shell=True,
            text=True,
            capture_output=True,
        )

    def test_pbsqueue_initialization(self):
        """Test initialization of a PBSQueue with max_walltime."""
        pbs_queue = PBSQueue(name="batch", max_walltime="72:00:00")
        assert pbs_queue.name == "batch"
        assert pbs_queue.query_name == "batch"  # Default to name
        assert pbs_queue.max_walltime == "72:00:00"


################################################################################


class TestScheduler:
    """Unit tests for Scheduler class and its subclasses (SlurmScheduler, PBSScheduler).

    Tests
    -----
    test_scheduler_initialization
        Verify initialization of a Scheduler instance from a list of queues
    test_scheduler_get_queue
        Ensure that queues can be retrieved by name, and missing queues raise a ValueError.
    test_slurmscheduler_global_max_cpus_per_node_success
        Confirm SlurmScheduler queries and sets the maximum CPUs per node successfully.
    test_slurmscheduler_global_max_cpus_per_node_failure
        Validate SlurmScheduler handles subprocess failures when querying CPUs.
    test_slurmscheduler_global_max_mem_per_node_gb_success
        Confirm SlurmScheduler queries and sets maximum memory per node in GB successfully.
    test_slurmscheduler_global_max_mem_per_node_gb_failure
        Validate SlurmScheduler handles subprocess failures when querying memory.
    test_pbsscheduler_global_max_cpus_per_node_success
        Confirm PBSScheduler rqueries and sets the maximum CPUs per node successfully.
    test_pbsscheduler_global_max_cpus_per_node_failure
        Validate PBSScheduler handles subprocess failures when querying CPUs.
    test_pbsscheduler_global_max_mem_per_node_gb
        Parameterized test for PBSScheduler.global_max_mem_per_node_gb, covering
        various memory formats (kb, mb, gb) and invalid cases.
    test_pbsscheduler_global_max_mem_per_node_gb_failure
        Validate PBSScheduler handles subprocess failures when querying memory.

    Fixtures
    --------
    mock_subprocess_run
        Mocks subprocess.run to simulate system commands without actual execution.
    """

    @pytest.fixture
    def mock_subprocess_run(self):
        """Mock subprocess.run for testing system command execution.

        This fixture ensures that subprocess.run calls are intercepted,
        allowing tests to simulate their outputs or errors without running
        actual commands.

        Yields
        ------
        mock_run : unittest.mock.MagicMock
            A mock object for subprocess.run.
        """
        with patch("subprocess.run") as mock_run:
            yield mock_run

    def test_scheduler_initialization(self):
        """Verify initialization of a Scheduler instance from a list of queues."""
        queue1 = MockQueue(name="general")
        queue2 = MockQueue(name="batch")
        scheduler = SlurmScheduler(
            queues=[queue1, queue2], primary_queue_name="general"
        )

        assert scheduler.queues == [queue1, queue2]
        assert scheduler.primary_queue_name == "general"
        assert scheduler.queue_names == ["general", "batch"]
        assert scheduler.other_scheduler_directives == {}

    def test_scheduler_get_queue(self):
        """Ensure that queues can be retrieved by name, and missing queues raise a
        ValueError.
        """
        queue1 = MockQueue(name="general")
        queue2 = MockQueue(name="batch")
        scheduler = SlurmScheduler(
            queues=[queue1, queue2], primary_queue_name="general"
        )

        result = scheduler.get_queue("batch")
        assert result == queue2

        with pytest.raises(ValueError, match="not found in list of queues"):
            scheduler.get_queue("nonexistent")

    def test_slurmscheduler_global_max_cpus_per_node_success(self, mock_subprocess_run):
        """Confirm SlurmScheduler queries and sets the maximum CPUs per node
        successfully.

        Uses mock_subprocess_run to simulate a successful system command output.
        """
        mock_subprocess_run.return_value = MagicMock(
            returncode=0, stdout="48 1\n128 1\n", stderr=""
        )
        scheduler = SlurmScheduler(queues=[], primary_queue_name="general")

        result = scheduler.global_max_cpus_per_node
        assert result == 128

        mock_subprocess_run.assert_called_once_with(
            "sinfo --noheader --exact --format='%c %Z'",
            shell=True,
            text=True,
            capture_output=True,
        )

    def test_slurmscheduler_global_max_cpus_per_node_counts_physical_cores(
        self, mock_subprocess_run
    ):
        """The scheduler-wide fallback counts physical cores: a 256-CPU node with 2
        threads per core has 128 cores, fewer than a 192-core node.
        """
        mock_subprocess_run.return_value = MagicMock(
            returncode=0, stdout="256 2\n192 1\n", stderr=""
        )
        scheduler = SlurmScheduler(queues=[], primary_queue_name="general")

        assert scheduler.global_max_cpus_per_node == 192

    def test_slurmscheduler_global_max_cpus_per_node_failure(
        self, mock_subprocess_run, caplog: pytest.LogCaptureFixture
    ):
        """Validate SlurmScheduler handles subprocess failures when querying CPUs.

        Captures printed error messages to ensure the failure is logged correctly.

        Mocks and Fixtures
        ------------------
        caplog (pytest.LogCaptureFixture)
            Builtin fixture to capture log messages

        Asserts
        -------
        - Appropriate error messages are logged
        """
        caplog.set_level(logging.INFO, logger="cstar.utils.log")

        mock_subprocess_run.return_value = MagicMock(
            returncode=2, stdout="", stderr="Error querying CPUs"
        )
        scheduler = SlurmScheduler(queues=[], primary_queue_name="general")

        result = scheduler.global_max_cpus_per_node
        assert result is None

        captured = caplog.text
        assert "Error querying the cores per node of any partition." in captured
        assert "STDERR:\nError querying CPUs" in captured

    def test_slurmscheduler_global_max_mem_per_node_gb_success(
        self, mock_subprocess_run
    ):
        """Confirm SlurmScheduler queries and sets maximum memory per node in GB
        successfully.

        Uses mock_subprocess_run to simulate a successful system command output.
        """
        mock_subprocess_run.return_value = MagicMock(
            returncode=0, stdout="131072", stderr=""
        )
        scheduler = SlurmScheduler(queues=[], primary_queue_name="general")

        result = scheduler.global_max_mem_per_node_gb
        assert result == 128.0  # 131072 MB -> 128 GB

        mock_subprocess_run.assert_called_once_with(
            'scontrol show nodes | grep -o "RealMemory=[0-9]*" | cut -d= -f2 | sort -nr | head -1',
            shell=True,
            text=True,
            capture_output=True,
        )

    def test_slurmscheduler_global_max_mem_per_node_gb_failure(
        self, mock_subprocess_run, caplog: pytest.LogCaptureFixture
    ):
        """Validate SlurmScheduler handles subprocess failures when querying memory.

        Captures printed error messages to ensure the failure is logged correctly.

        Mocks and Fixtures
        ------------------
        caplog (pytest.LogCaptureFixture)
            captures log messages

        Asserts
        -------
        - Appropriate error messages are logged
        """
        caplog.set_level(logging.DEBUG, logger="cstar.base.utils.log")

        mock_subprocess_run.return_value = MagicMock(
            returncode=1, stdout="", stderr="Error querying memory"
        )
        scheduler = SlurmScheduler(queues=[], primary_queue_name="general")

        result = scheduler.global_max_mem_per_node_gb
        assert result is None

        captured = caplog.text
        assert "Error querying node property." in captured
        assert "STDERR:\nError querying memory" in captured

    def test_pbsscheduler_global_max_cpus_per_node_success(self, mock_subprocess_run):
        """Confirm PBSScheduler queries and sets the maximum CPUs per node successfully.

        Uses mock_subprocess_run to simulate a successful system command output.
        """
        mock_subprocess_run.return_value = MagicMock(
            returncode=0, stdout="128", stderr=""
        )
        scheduler = PBSScheduler(queues=[], primary_queue_name="batch")

        result = scheduler.global_max_cpus_per_node
        assert result == 128

        mock_subprocess_run.assert_called_once_with(
            'pbsnodes -a | grep "resources_available.ncpus" | cut -d= -f2 | sort -nr | head -1',
            shell=True,
            text=True,
            capture_output=True,
        )

    def test_pbsscheduler_global_max_cpus_per_node_failure(
        self, mock_subprocess_run, caplog: pytest.LogCaptureFixture
    ):
        """Validate PBSScheduler handles subprocess failures when querying CPUs.

        Captures printed error messages to ensure the failure is logged correctly.

        Mocks and Fixtures
        ------------------
        caplog (pytest.LogCaptureFixture)
            captures log messages
        mock_subprocess_run (unittest.mock.MagicMock)
            Mocks the subprocess.run method

        Asserts
        -------
        - An appropriate error message is logged
        """
        caplog.set_level(logging.DEBUG, logger="cstar.base.utils.log")

        mock_subprocess_run.return_value = MagicMock(
            returncode=1, stdout="", stderr="Error querying CPUs"
        )
        scheduler = PBSScheduler(queues=[], primary_queue_name="batch")

        result = scheduler.global_max_cpus_per_node
        assert result is None

        captured = caplog.text
        assert "Error querying node property." in captured
        assert "STDERR:\nError querying CPUs" in captured

    def test_pbsscheduler_global_max_mem_per_node_gb_failure(
        self, mock_subprocess_run, caplog: pytest.LogCaptureFixture
    ):
        """Validate PBSScheduler handles subprocess failures when querying memory.

        Captures printed error messages to ensure the failure is logged correctly.

        Mocks and Fixtures
        ------------------
        caplog (pytest.LogCaptureFixture)
            captures log messages
        mock_subprocess_run (unittest.mock.MagicMock)
            Mocks the subprocess.run method

        Asserts
        -------
        - An appropriate error message is logged
        """
        caplog.set_level(logging.DEBUG, logger="cstar.base.utils.log")

        mock_subprocess_run.return_value = MagicMock(
            returncode=1, stdout="", stderr="Error querying memory"
        )
        scheduler = PBSScheduler(queues=[], primary_queue_name="batch")

        result = scheduler.global_max_mem_per_node_gb
        assert result is None

        captured = caplog.text
        assert "Error querying node property." in captured
        assert "STDERR:\nError querying memory" in captured

    @pytest.mark.parametrize(
        "stdout,expected",
        [
            ("1048576kb", 1.0),  # Kilobytes to gigabytes
            ("1024mb", 1.0),  # Megabytes to gigabytes
            ("2gb", 2.0),  # Already in gigabytes
            ("1234tb", None),  # Invalid format
            ("", None),  # Empty output
        ],
    )
    def test_pbsscheduler_global_max_mem_per_node_gb(self, stdout, expected):
        """Parameterized test for PBSScheduler.global_max_mem_per_node_gb.

        Tests various memory formats (kb, mb, gb) and ensures correct conversions or
        handling of invalid formats.
        """
        with patch("subprocess.run") as mock_subprocess_run:
            mock_subprocess_run.return_value = MagicMock(
                returncode=0, stdout=stdout, stderr=""
            )
            scheduler = PBSScheduler(queues=[], primary_queue_name="batch")

            result = scheduler.global_max_mem_per_node_gb
            assert result == expected

            mock_subprocess_run.assert_called_once_with(
                'pbsnodes -a | grep "resources_available.mem" | cut -d== -f2 | sort -nr | head -1',
                shell=True,
                text=True,
                capture_output=True,
            )


class TestStrAndRepr:
    """Unit tests for the __str__ and __repr__ methods of Queue and its subclasses."""

    def test_slurmqos_str(self):
        """Test __str__ for SlurmQueue."""
        queue = SlurmQOS(name="main")
        with (
            patch.object(
                type(queue),
                "max_walltime",
                new_callable=PropertyMock,
                return_value="09:00:00",
            ),
        ):
            expected = "SlurmQOS:\n--------\nname: main\nmax_walltime: 09:00:00\n"
            assert str(queue) == expected

    def test_slurmqos_repr(self):
        """Test __repr__ for SlurmQOS."""
        queue = SlurmQOS(name="main")
        expected = "SlurmQOS(name='main', query_name='main')"
        assert repr(queue) == expected

    def test_slurmpartition_str(self):
        """Test __str__ for SlurmPartition."""
        queue = SlurmPartition(name="main")
        with (
            patch.object(
                type(queue),
                "max_walltime",
                new_callable=PropertyMock,
                return_value="09:00:00",
            ),
        ):
            expected = (
                "SlurmPartition:\n--------------\nname: main\nmax_walltime: 09:00:00\n"
            )
            assert str(queue) == expected

    def test_slurmpartition_repr(self):
        """Test __repr__ for SlurmPartition."""
        queue = SlurmPartition(name="main")
        expected = "SlurmPartition(name='main', query_name='main')"
        assert repr(queue) == expected

    def test_pbsqueue_str(self):
        """Test __str__ for PBSQueue."""
        queue = PBSQueue(name="batch", max_walltime="72:00:00")
        expected = "PBSQueue:\n--------\nname: batch\nmax_walltime: 72:00:00\n"
        assert str(queue) == expected

    def test_pbsqueue_repr(self):
        """Test __repr__ for PBSQueue."""
        queue = PBSQueue(name="batch", max_walltime="72:00:00")
        expected = "PBSQueue(name='batch', query_name='batch', max_walltime='72:00:00')"
        assert repr(queue) == expected


@pytest.mark.parametrize(
    ("value", "expected"),
    [
        pytest.param("00:00:00", "00:00:00", id="no time"),
        pytest.param("00:00:01", "00:00:01", id="one second"),
        pytest.param("00:01:00", "00:01:00", id="one minute"),
        pytest.param("01:00:00", "01:00:00", id="one hour"),
        pytest.param("99:00:00", "99:00:00", id="NINE NINE!"),
        pytest.param("00:00:90", "00:00:90", id="overflow seconds"),
        pytest.param("00:90:00", "00:90:00", id="overflow minutes"),
        pytest.param("42:00:00", "42:00:00", id="overflow hours"),
        pytest.param("2-00:00:00", "48:00:00", id="dashed days only"),
        pytest.param("2-4:00:00", "52:00:00", id="add to dashed days"),
        pytest.param("1-24:00:00", "48:00:00", id="dashed plus exact day hours"),
        pytest.param("00:00", "00:00:00", id="mm:ss to hh:mm:ss w/no time"),
        pytest.param("42:00", "00:42:00", id="mm:ss to hh:mm:ss"),
        pytest.param("99:00", "00:99:00", id="mm:ss to hh:mm:ss w/overflow"),
        pytest.param(" 1-00:00:00 ", "24:00:00", id="surrounding whitespace"),
        pytest.param("infinite", None, id="sinfo unlimited"),
        pytest.param("UNLIMITED", None, id="sacctmgr unlimited"),
        pytest.param("n/a", None, id="not applicable"),
    ],
)
def test_parse_walltime(value: str, expected: str | None) -> None:
    """Verify `_parse_walltime` correctly parses all three available formats:
    - hh:mm:ss
    - N-hh:mm:ss
    - mm:ss

    and returns `None` for SLURM's unlimited-walltime values.
    """
    actual = format_walltime(value)

    assert actual == expected


@pytest.mark.parametrize(
    "value",
    [
        pytest.param("garbage", id="not a walltime"),
        pytest.param("1-00:00:00\n1-00:00:00", id="multi-line sinfo output"),
        pytest.param("12", id="no colons"),
        pytest.param("aa:bb:cc", id="non-numeric fields"),
    ],
)
def test_parse_walltime_unrecognized(value: str) -> None:
    """An unrecognized walltime raises rather than reading as unlimited or as
    zero; `Queue.max_walltime` turns it into an unknown limit at run time.
    """
    with pytest.raises(ValueError):
        format_walltime(value)


def test_query_max_walltime_via_sinfo() -> None:
    """Verify the maximum walltime is correctly returned from the query method,
    and that a failing sinfo raises rather than reading as an empty answer.
    """
    with patch(
        "cstar.system.scheduler._run_cmd", MagicMock(return_value="2-00:00:00")
    ) as mock_sinfo:
        result = query_max_walltime_via_sinfo("mock-partition-name")

        assert result == "48:00:00"
        mock_sinfo.assert_called_once_with(
            "sinfo --noheader --format='%l' --partition=mock-partition-name",
            raise_on_error=True,
        )


def test_query_max_walltime_via_sinfo_repeats_one_limit_per_node_group() -> None:
    """Sinfo may print the limit once per group of nodes; one value is one limit."""
    with patch(
        "cstar.system.scheduler._run_cmd",
        MagicMock(return_value="1-00:00:00\n1-00:00:00\n"),
    ):
        assert query_max_walltime_via_sinfo("mock-partition-name") == "24:00:00"


def test_query_max_walltime_via_sinfo_partition_not_valid() -> None:
    """A partition sinfo does not list is an error, not a queue with no limit.

    e.g `sinfo --noheader --format='%l' --partition=garbage-name` prints
    nothing and exits 0 (seen on Perlmutter 2026-11-17).
    """
    with patch(
        "cstar.system.scheduler._run_cmd", MagicMock(return_value="")
    ) as mock_sinfo:
        with pytest.raises(QueueNotFoundError, match="no partition named"):
            query_max_walltime_via_sinfo("mock-partition-name")

        mock_sinfo.assert_called_once()


def test_query_max_walltime_via_sinfo_unlimited() -> None:
    """Verify a null max walltime is returned when the partition has no limit.

    e.g. Bouchet's `mpi` partition, where sinfo reports `infinite` and the
    actual limit is enforced via QOS.
    """
    with patch(
        "cstar.system.scheduler._run_cmd", MagicMock(return_value="infinite")
    ) as mock_sinfo:
        result = query_max_walltime_via_sinfo("mock-partition-name")

        assert result is None
        mock_sinfo.assert_called_once()


@pytest.fixture
def clear_cpus_per_node_cache() -> None:
    """Reset the per-partition CPUs-per-node cache so parametrized cases that reuse
    a partition name do not see each other's answers.
    """
    from cstar.system.scheduler import _cpus_per_node_via_sinfo

    _cpus_per_node_via_sinfo.cache_clear()


@pytest.mark.usefixtures("clear_cpus_per_node_cache")
@pytest.mark.parametrize(
    ("sinfo_output", "expected"),
    [
        pytest.param("64 1", 64, id="single node type"),
        pytest.param("256 2", 128, id="two threads per core count physical cores"),
        pytest.param("48 1\n128 1\n64 1", 48, id="heterogeneous partition returns min"),
        pytest.param("256 2\n48 1", 48, id="mixed threads per core"),
        pytest.param("256 2\n192 1", 128, id="threads decide the smallest"),
        pytest.param("64+ 1", 64, id="grouped row suffix"),
        pytest.param("", None, id="no output"),
        pytest.param("\n  \n", None, id="blank output"),
        pytest.param("64", None, id="missing threads column"),
        pytest.param("garbage 1", None, id="unparseable output"),
    ],
)
def test_query_max_cpus_per_node_via_sinfo(
    sinfo_output: str, expected: int | None
) -> None:
    """Verify physical cores per node are parsed from sinfo's CPUs and threads
    per core, taking the smallest node type on a heterogeneous partition, and
    fall back to None when unavailable.
    """
    with patch(
        "cstar.system.scheduler._run_cmd", MagicMock(return_value=sinfo_output)
    ) as mock_sinfo:
        result = query_max_cpus_per_node_via_sinfo("mock-partition-name")

        assert result == expected
        mock_sinfo.assert_called_once()
        cmd = mock_sinfo.call_args.args[0]
        assert "--exact" in cmd
        assert "--format='%c %Z'" in cmd
        assert "--partition=mock-partition-name" in cmd


@pytest.mark.usefixtures("clear_cpus_per_node_cache")
def test_query_max_cpus_per_node_via_sinfo_caches_successes_only() -> None:
    """A successful lookup is cached per partition (sinfo runs once for repeated
    queries), while an unknown result is retried on the next call rather than
    pinned for the life of the process.
    """
    # a transient failure is not cached: the next call queries sinfo again
    with patch(
        "cstar.system.scheduler._run_cmd", MagicMock(return_value="")
    ) as mock_sinfo:
        assert query_max_cpus_per_node_via_sinfo("flaky-partition") is None
        assert query_max_cpus_per_node_via_sinfo("flaky-partition") is None
        assert mock_sinfo.call_count == 2

    # a successful lookup is cached: repeated queries do not re-run sinfo
    with patch(
        "cstar.system.scheduler._run_cmd", MagicMock(return_value="64 1")
    ) as mock_sinfo:
        assert query_max_cpus_per_node_via_sinfo("flaky-partition") == 64
        assert query_max_cpus_per_node_via_sinfo("flaky-partition") == 64
        assert mock_sinfo.call_count == 1

    # the cache is keyed by partition name
    with patch(
        "cstar.system.scheduler._run_cmd", MagicMock(return_value="128 1")
    ) as mock_sinfo:
        assert query_max_cpus_per_node_via_sinfo("other-partition") == 128
        assert query_max_cpus_per_node_via_sinfo("flaky-partition") == 64
        assert mock_sinfo.call_count == 1


@pytest.mark.usefixtures("clear_cpus_per_node_cache")
def test_partition_cpus_per_node_asks_sinfo_by_partition_name() -> None:
    """A partition whose walltime query names its QOS (TACC Stampede3's `icx`,
    capped by QOS `qicx`) asks sinfo about the partition itself: sinfo lists no
    partition named after the QOS.
    """
    queue = SlurmPartition(
        name="icx",
        query_name="qicx",
        max_walltime_method=query_max_walltime_via_sacctmgr,
    )
    with patch(
        "cstar.system.scheduler._run_cmd", MagicMock(return_value="80 1")
    ) as mock_sinfo:
        assert queue.max_cpus_per_node == 80

    cmd = mock_sinfo.call_args.args[0]
    assert "--partition=icx" in cmd
    assert "qicx" not in cmd


def test_qos_cpus_per_node_is_unknown() -> None:
    """A QOS has no CPUs per node of its own, so nothing is queried and a job
    falls back to the scheduler-wide value.
    """
    queue = SlurmQOS(name="regular", query_name="regular_1")
    with patch("cstar.system.scheduler._run_cmd") as mock_run:
        assert queue.max_cpus_per_node is None

    mock_run.assert_not_called()


def test_query_max_walltime_via_sacctmgr() -> None:
    """Verify the maximum walltime is correctly returned from the query method."""
    with patch(
        "cstar.system.scheduler._run_cmd",
        MagicMock(return_value="mock-qos-name|2-00:00:00"),
    ) as mock_sinfo:
        result = query_max_walltime_via_sacctmgr("mock-qos-name")

        assert result == "48:00:00"
        mock_sinfo.assert_called_once_with(
            "sacctmgr show qos mock-qos-name format=Name,MaxWall --noheader --parsable2",
            raise_on_error=True,
        )


def test_query_max_walltime_via_sacctmgr_unlimited() -> None:
    """A QOS that exists with an empty MaxWall has no limit.

    e.g. `sacctmgr show qos normal format=Name,MaxWall --noheader --parsable2`
    prints `normal|` on Perlmutter (2026-11-17).
    """
    with patch("cstar.system.scheduler._run_cmd", MagicMock(return_value="normal|")):
        assert query_max_walltime_via_sacctmgr("normal") is None


def test_query_max_walltime_via_sacctmgr_qos_not_valid() -> None:
    """A QOS sacctmgr does not list is an error, not a queue with no limit.

    e.g. `sacctmgr show qos garbage-name ...` prints nothing and exits 0.
    """
    with patch(
        "cstar.system.scheduler._run_cmd", MagicMock(return_value="")
    ) as mock_sinfo:
        with pytest.raises(QueueNotFoundError, match="no QOS named"):
            query_max_walltime_via_sacctmgr("mock-qos-name")

        mock_sinfo.assert_called_once()


@pytest.mark.parametrize(
    ("run_cmd", "said"),
    [
        (MagicMock(return_value=""), "lists no"),
        (MagicMock(side_effect=RuntimeError("sinfo failed")), "failed"),
        (MagicMock(return_value="nope|garbage"), "Unrecognized walltime format"),
    ],
)
@pytest.mark.parametrize("klass", [SlurmQOS, SlurmPartition])
def test_max_walltime_of_a_queue_that_cannot_be_asked_is_none(
    run_cmd: MagicMock,
    said: str,
    klass: type[SlurmQOS] | type[SlurmPartition],
    caplog: pytest.LogCaptureFixture,
) -> None:
    """At run time a missing queue or a failed query reads as an unknown limit,
    with a warning, as before; only `query_max_walltime` raises.
    """
    queue = klass(name="nope")
    with patch("cstar.system.scheduler._run_cmd", run_cmd):
        with caplog.at_level(logging.WARNING):
            assert queue.max_walltime is None
        with pytest.raises((QueueNotFoundError, RuntimeError, ValueError)):
            queue.query_max_walltime()

    assert any(said in m and "'nope'" in m for m in caplog.messages)


ARRAY_TASK = {
    "SLURM_JOB_ID": "22832360",
    "SLURM_ARRAY_JOB_ID": "22832356",
    "SLURM_ARRAY_TASK_ID": "1",
    "SLURM_ARRAY_TASK_MAX": "4",
}


def test_slurm_job_id_inside_an_array_task_is_the_array_form() -> None:
    """Verify a task of a job array reads as `<array>_<k>`, the id its handle holds,
    not as its own raw job id.
    """
    assert slurm_job_id(ARRAY_TASK) == "22832356_1"


def test_slurm_job_id_outside_an_array_is_the_raw_id() -> None:
    """Verify a job that is not an array task keeps its `SLURM_JOB_ID`."""
    assert slurm_job_id({"SLURM_JOB_ID": "22832360"}) == "22832360"


@pytest.mark.parametrize(
    "missing",
    ["SLURM_ARRAY_JOB_ID", "SLURM_ARRAY_TASK_ID"],
    ids=["no-array", "no-task"],
)
def test_slurm_job_id_needs_both_array_variables(missing: str) -> None:
    """Verify one array variable alone does not make the job an array task."""
    environ = {k: v for k, v in ARRAY_TASK.items() if k != missing}
    assert slurm_job_id(environ) == "22832360"
    assert slurm_array_task(environ) is None


def test_slurm_array_task_reads_its_fields() -> None:
    """Verify the array id, index and last index are read, and form the job id."""
    task = slurm_array_task(ARRAY_TASK)
    assert task == SlurmArrayTask(array_id="22832356", index=1, last=4)
    assert task is not None
    assert task.job_id == "22832356_1"


@pytest.mark.parametrize(
    "last", [None, "", "many"], ids=["unset", "empty", "unparsable"]
)
def test_slurm_array_task_last_is_none_when_unreadable(last: str | None) -> None:
    """Verify an absent or unparsable `SLURM_ARRAY_TASK_MAX` leaves `last` None."""
    environ = {k: v for k, v in ARRAY_TASK.items() if k != "SLURM_ARRAY_TASK_MAX"}
    if last is not None:
        environ["SLURM_ARRAY_TASK_MAX"] = last
    task = slurm_array_task(environ)
    assert task is not None
    assert task.last is None


@pytest.mark.parametrize(
    ("array_id", "task_id"),
    [("", "1"), ("22832356", ""), ("22832356", "x")],
    ids=["empty-array", "empty-task", "unparsable-task"],
)
def test_slurm_array_task_is_none_for_unusable_values(
    array_id: str, task_id: str
) -> None:
    """Verify an empty array id, or an empty or non-integer task id, is no task."""
    environ = {"SLURM_ARRAY_JOB_ID": array_id, "SLURM_ARRAY_TASK_ID": task_id}
    assert slurm_array_task(environ) is None


@pytest.mark.parametrize(
    ("last", "expected"), [(4, "22832356_[1-4]"), (None, "22832356_1")]
)
def test_slurm_array_task_this_and_later(last: int | None, expected: str) -> None:
    """Verify the tasks from this one to the last are named as `scancel` takes
    them, and just this one when the last is unknown.
    """
    task = SlurmArrayTask(array_id="22832356", index=1, last=last)
    assert task.this_and_later == expected


def test_ranks_per_node_in_an_array_task_reads_the_task_counts() -> None:
    """Verify the array form of the job id only tells `ranks_per_node` it is in a job."""
    environ = {**ARRAY_TASK, "SLURM_TASKS_PER_NODE": "4(x2)"}
    assert ranks_per_node(environ, 8) == 4


@pytest.mark.parametrize(
    ("environ", "expected"),
    [
        ({"SLURM_JOB_ID": "123"}, "123"),
        ({"SLURM_JOBID": "456"}, "456"),
        ({"SLURM_JOB_ID": "123", "SLURM_JOBID": "456"}, "123"),
        ({"SLURM_JOB_ID": "", "SLURM_JOBID": "456"}, "456"),
        ({"SLURM_JOBID": ""}, ""),
        ({"SLURM_NTASKS": "4"}, ""),
        ({}, ""),
    ],
    ids=["job-id", "older-alias", "both", "empty-job-id", "empty", "no-job", "none"],
)
def test_slurm_job_id(environ: dict[str, str], expected: str) -> None:
    """Verify the job id is read from either spelling, and is empty outside a job."""
    assert slurm_job_id(environ) == expected


@pytest.mark.parametrize(
    ("environ", "expected"),
    [
        ({"SLURM_JOB_ID": "123"}, True),
        ({"SLURM_JOBID": "456"}, True),
        ({"PBS_JOBID": "789.server"}, True),
        ({"SLURM_JOB_ID": "123", "PBS_JOBID": "789.server"}, True),
        ({"SLURM_JOB_ID": "", "SLURM_JOBID": "", "PBS_JOBID": ""}, False),
        ({"SLURM_JOBID": ""}, False),
        ({"PBS_JOBID": ""}, False),
        ({"SLURM_NTASKS": "4", "PBS_O_WORKDIR": "/work"}, False),
        ({}, False),
    ],
    ids=[
        "slurm-job-id",
        "slurm-older-alias",
        "pbs-job-id",
        "slurm-and-pbs",
        "all-empty",
        "empty-slurm-alias",
        "empty-pbs",
        "no-job-id",
        "none",
    ],
)
def test_in_scheduler_job(environ: dict[str, str], expected: bool) -> None:
    """Verify a SLURM or PBS job id marks a job, and an empty or absent one does not."""
    assert in_scheduler_job(environ) is expected


@pytest.mark.parametrize(
    ("environ", "expected"),
    [
        ({"SLURM_JOB_ID": "123"}, "123"),
        ({"SLURM_JOBID": "456"}, "456"),
        ({"PBS_JOBID": "789.server"}, "789.server"),
        ({"SLURM_JOB_ID": "123", "PBS_JOBID": "789.server"}, "123"),
        ({"SLURM_JOB_ID": "", "PBS_JOBID": "789.server"}, "789.server"),
        ({"PBS_JOBID": ""}, ""),
        ({}, ""),
    ],
)
def test_scheduler_job_id(environ: dict[str, str], expected: str) -> None:
    """Verify the SLURM id wins over the PBS id, and no job gives an empty id."""
    assert scheduler_job_id(environ) == expected


@pytest.mark.parametrize(
    ("environ", "n_ranks", "expected"),
    [
        ({}, 512, 512),
        ({"SLURM_JOB_ID": "1", "SLURM_TASKS_PER_NODE": "128(x4)"}, 512, 128),
        ({"SLURM_JOB_ID": "1", "SLURM_TASKS_PER_NODE": "128(x3),72"}, 456, 128),
        ({"SLURM_JOB_ID": "1", "SLURM_TASKS_PER_NODE": "64"}, 64, 64),
        ({"SLURM_JOB_ID": "1", "SLURM_TASKS_PER_NODE": "1(x4)"}, 512, 128),
        ({"SLURM_JOB_ID": "1", "SLURM_TASKS_PER_NODE": "abc"}, 512, None),
        ({"SLURM_JOB_ID": "1"}, 512, None),
    ],
    ids=[
        "no-job",
        "slurm-uniform",
        "slurm-uneven-last-node",
        "slurm-single-node",
        "slurm-counts-miss-ranks",
        "slurm-garbage",
        "slurm-no-placement",
    ],
)
def test_ranks_per_node(
    environ: dict[str, str], n_ranks: int, expected: int | None
) -> None:
    """Verify the fullest node's rank count is read from the scheduler, or None."""
    assert ranks_per_node(environ, n_ranks) == expected


def test_ranks_per_node_pbs(tmp_path: Path) -> None:
    """Verify PBS slots are counted per host from `PBS_NODEFILE`."""
    nodefile = tmp_path / "nodes"
    nodefile.write_text("n1\n" * 128 + "n2\n" * 72)
    environ = {"PBS_JOBID": "1.server", "PBS_NODEFILE": str(nodefile)}
    assert ranks_per_node(environ, 200) == 128


def test_ranks_per_node_pbs_without_readable_nodefile(tmp_path: Path) -> None:
    """Verify a missing variable or file reads as an unknown placement."""
    assert ranks_per_node({"PBS_JOBID": "1.server"}, 8) is None
    missing = {"PBS_JOBID": "1.server", "PBS_NODEFILE": str(tmp_path / "absent")}
    assert ranks_per_node(missing, 8) is None


@pytest.mark.parametrize(
    ("stdout", "limit"),
    [("part-debug|2", 2), ("part-standard|2500", 2500), ("part-shared|", None)],
)
def test_query_max_submit_via_sacctmgr(stdout: str, limit: int | None) -> None:
    """Verify the per-user submit limit is read, and an empty field is no limit."""
    with patch(
        "cstar.system.scheduler._run_cmd", MagicMock(return_value=stdout)
    ) as mock_run:
        assert query_max_submit_via_sacctmgr("part-x") == limit

    mock_run.assert_called_once_with(
        "sacctmgr show qos part-x format=Name,MaxSubmitPU --noheader --parsable2",
        raise_on_error=True,
    )


def test_query_max_submit_via_sacctmgr_unknown_qos() -> None:
    """Verify a QOS sacctmgr does not list is an error, not a queue with no limit."""
    with patch("cstar.system.scheduler._run_cmd", MagicMock(return_value="")):
        with pytest.raises(QueueNotFoundError, match="no QOS named"):
            query_max_submit_via_sacctmgr("garbage")


@pytest.mark.parametrize("klass", [SlurmQOS, SlurmPartition])
def test_max_submit_per_user_of_a_slurm_queue(klass: type) -> None:
    """Verify a SLURM queue asks about its `query_name`."""
    with patch(
        "cstar.system.scheduler._run_cmd", MagicMock(return_value="qos-x|2")
    ) as mock_run:
        assert klass(name="debug", query_name="qos-x").max_submit_per_user == 2

    assert "show qos qos-x " in mock_run.call_args.args[0]


@pytest.mark.parametrize(
    "run_cmd",
    [
        MagicMock(return_value=""),
        MagicMock(side_effect=RuntimeError("sacctmgr failed")),
        MagicMock(return_value="x|many"),
    ],
)
def test_max_submit_per_user_that_cannot_be_asked_is_none(run_cmd: MagicMock) -> None:
    """Verify a missing queue, a failed query or a bad answer is an unknown limit."""
    with patch("cstar.system.scheduler._run_cmd", run_cmd):
        assert SlurmQOS(name="debug").max_submit_per_user is None


def test_max_submit_per_user_of_a_pbs_queue_is_none() -> None:
    """Verify a PBS queue reports no limit and runs no command."""
    with patch("cstar.system.scheduler._run_cmd") as mock_run:
        assert (
            PBSQueue(name="main", max_walltime="12:00:00").max_submit_per_user is None
        )

    mock_run.assert_not_called()


@pytest.mark.parametrize(
    ("job_id", "expected"),
    [("123_4", True), ("123", False), ("", False), ("_4", False), ("123_x", False)],
)
def test_is_array_task_id(job_id: str, expected: bool) -> None:
    assert is_array_task_id(job_id) is expected


@pytest.mark.parametrize(
    ("first", "last", "expected"),
    [(3, 3, "77_3"), (2, 5, "77_[2-5]")],
)
def test_array_task_ids(first: int, last: int, expected: str) -> None:
    """Verify one task is `<id>_<k>` and several are a bracketed range."""
    assert array_task_ids("77", first, last) == expected
