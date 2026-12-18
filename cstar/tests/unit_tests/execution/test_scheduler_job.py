import logging
import textwrap
from collections.abc import Iterator
from unittest.mock import MagicMock, PropertyMock, patch

import pytest

from cstar.base.exceptions import CstarError
from cstar.execution.handler import ExecutionStatus
from cstar.execution.scheduler_job import (
    PBSJob,
    SchedulerJob,
    SlurmJob,
    create_scheduler_job,
    get_slurm_batch,
    get_slurm_batch_sync,
    get_slurm_batches,
    get_slurm_steps,
    get_squeue_nice_sync,
    get_squeue_states,
    get_squeue_states_sync,
    resolve_queue_name,
)
from cstar.execution.scheduler_job import _run_squeue as run_squeue
from cstar.orchestration.utils import (
    ENV_CSTAR_SCHEDULER_ACCOUNT,
    ENV_CSTAR_SCHEDULER_QUEUE,
)
from cstar.system.environment import EnvSettingsBase
from cstar.system.manager import registered_context
from cstar.system.scheduler import (
    PBSQueue,
    PBSScheduler,
    Scheduler,
    SlurmPartition,
    SlurmQOS,
    SlurmScheduler,
    _cpus_per_node_via_sinfo,
)
from cstar.system.toolchain import GpuNodes

ANVIL_SETTINGS = registered_context("anvil").settings_klass()
ELJA_SETTINGS = registered_context("elja").settings_klass()
EXPANSE_SETTINGS = registered_context("expanse").settings_klass()
PERLMUTTER_SETTINGS = registered_context("perlmutter").settings_klass()


class MockSchedulerJob(SchedulerJob):
    """Mock implementation of the `SchedulerJob` ABC for testing purposes.

    This class provides minimal functionality required for testing, including
    mocked implementations of the `status` and `submit` methods.

    Attributes
    ----------
    status : str
        A mocked status string, always returning "mock_status".
    submit : str
        A mocked method returning "mock_submit".
    """

    @property
    def status(self):
        return "mock_status"

    def submit(self):
        return "mock_submit"

    def script(self):
        pass


class MockScheduler(Scheduler):
    """Mock implementation of the `Scheduler` ABC for testing purposes.

    This class simulates a scheduler with predefined attributes and behaviors,
    including mocked queues, maximum CPUs per node, and maximum memory per node.

    Attributes
    ----------
    queues : List[MagicMock]
        A list containing a mocked queue object with a max_walltime property of 02:00:00
    primary_queue_name : str
        The name of the primary queue, set to "default_queue", the mocked queue object
    other_scheduler_directives : dict
        Mocked scheduler directives, including example mock values.
    global_max_cpus_per_node : int
        The maximum number of CPUs per node, mocked as 64.
    global_max_mem_per_node_gb : int
        The maximum memory per node in GB, mocked as 128.
    """

    def __init__(self):
        # Initialize with mock values
        super().__init__(
            queues=[MagicMock(name="default_queue", max_walltime="02:00:00")],
            primary_queue_name="default_queue",
            other_scheduler_directives={"-mock_directive": "mock_value"},
        )

    def get_queue(self, name: str | None):
        # Return a mocked queue with default properties
        return MagicMock(name=name, max_walltime="02:00:00", max_cpus_per_node=None)

    @property
    def global_max_cpus_per_node(self) -> int | None:
        return 64  # Mocked maximum CPUs per node

    @property
    def global_max_mem_per_node_gb(self) -> float | None:
        return 128  # Mocked maximum memory in GB


def gpu_mock_scheduler(gpus_per_node: int = 4) -> MockScheduler:
    """A `MockScheduler` that also has GPU nodes of `gpus_per_node` GPUs."""
    scheduler = MockScheduler()
    scheduler.gpu = GpuNodes(
        gpus_per_node, "gpu-queue", {"-C": "gpu", "--gpu-bind": "none"}, 64
    )
    return scheduler


class TestSchedulerJobBase:
    """Tests for the base behavior of the `SchedulerJob` class using a mocked
    implementation.

    Tests
    -----
    test_initialization_defaults
        Validates that default values are correctly applied during job initialization.
    test_init_no_walltime_and_no_queue_max_walltime
        Ensures that a `ValueError` is raised when no walltime is provided, and the queue's
        max walltime is also unavailable.
    test_init_walltime_provided_but_no_queue_max_walltime
        Verifies that a user-provided walltime is used when the queue's max walltime is unavailable,
        and a warning is issued.
    test_init_no_walltime_but_queue_max_walltime_provided
        Ensures that the queue's max walltime is applied if no walltime is specified by the user.
    test_init_walltime_exceeds_max_walltime
        Confirms that a `ValueError` is raised if the provided walltime exceeds the queue's limit.
    test_init_without_nodes_but_with_cpus_per_node
        Tests automatic node calculation when nodes are not specified but `cpus_per_node` is provided.
    test_init_with_nodes_but_without_cpus_per_node
        Verifies that `cpus_per_node` is calculated automatically when nodes are provided.
    test_init_without_nodes_or_cpus_per_node
        Ensures that both nodes and `cpus_per_node` are calculated when neither is provided, using
        system defaults.
    test_init_cpus_without_distribution_requirement
        Confirms that task distribution is skipped if the scheduler does not require it.
    """

    def setup_method(self, method):
        """Sets up common job parameters for tests in `TestSchedulerJobBase`.

        This method initializes a dictionary of parameters that are shared across
        multiple test cases to initialize a MockSchedulerJob instance.

        Parameters
        ----------
        method : Callable
            The test method being executed. This parameter is part of the pytest
            `setup_method` signature but is not used in this setup.
        """
        # Define common job parameters
        self.common_job_params = {
            "scheduler": MockScheduler(),
            "commands": "echo Hello, World",
            "account_key": "test_account",
            "cpus": 4,
            "nodes": 1,
            "walltime": "01:00:00",
        }

    @pytest.mark.filterwarnings("ignore:Walltime parameter unspecified")
    def test_initialization_defaults(self):
        """Validates that default values are correctly applied during job
        initialization.

        This test checks that when certain parameters (e.g., walltime) are omitted,
        the job uses default values, such as the queue's maximum walltime.

        Notes
        -----
        - This test suppresses warnings about unspecified walltime using
          `@pytest.mark.filterwarnings`.
        """
        params = {
            key: value
            for key, value in self.common_job_params.items()
            if key != "walltime"
        }
        job = MockSchedulerJob(**params)

        assert job.job_name.startswith("cstar_job_")
        assert job.script_path.name.endswith(".sh")
        assert job.queue_name == "default_queue"
        assert job.walltime == "02:00:00"
        assert job.cpus == 4

    def test_init_no_walltime_and_no_queue_max_walltime(self):
        """Ensures that a `ValueError` is raised when no walltime is provided, and the
        queue's maximum walltime is also unavailable.

        This test verifies that job initialization fails when both the walltime parameter
        and the queue's maximum walltime are undefined.

        Mocks
        -----
        MockScheduler.get_queue
            Returns a mocked queue object with `max_walltime=None`.

        Asserts
        -------
        - That a `ValueError` is raised with an appropriate error message indicating
          that no walltime could be determined.
        """
        with patch.object(
            MockScheduler, "get_queue", return_value=MagicMock(max_walltime=None)
        ):
            params = {
                key: value
                for key, value in self.common_job_params.items()
                if key != "walltime"
            }
            with pytest.raises(
                ValueError,
                match="Cannot create scheduler job: walltime parameter not provided",
            ):
                MockSchedulerJob(**params)

    def test_init_walltime_provided_but_no_queue_max_walltime(self, caplog):
        """Verifies that a user-provided walltime is applied when the queue's max
        walltime is unavailable, and a warning is logged that the user walltime cannot
        be checked.

        Mocks
        -----
        MockScheduler.get_queue
            Returns a mocked queue object with `max_walltime=None`.

        Fixtures
        --------
        caplog (pytest.LogCaptureFixture)
            Builtin fixture to capture log messages

        Asserts
        -------
        - That a warning is logged about the missing queue walltime.
        - That the job's walltime matches the user-provided value ("01:00:00").
        """
        with patch.object(
            MockScheduler, "get_queue", return_value=MagicMock(max_walltime=None)
        ):
            job = MockSchedulerJob(**self.common_job_params)
            caplog.set_level(logging.INFO, job.log.name)
            assert job.walltime == "01:00:00"
            assert (
                "Unable to determine the maximum allowed walltime for chosen queue"
                in caplog.text
            )

    def test_init_no_walltime_but_queue_max_walltime_provided(self, caplog):
        """Ensures that the queue's max walltime is applied when no walltime is provided
        by the user.

        This test verifies that if the user does not specify a walltime, the job uses
        the queue's maximum walltime and issues a warning about the unspecified walltime.

        Mocks & Fixtures
        ----------------
        caplog (pytest.LogCaptureFixture)
            Builtin fixture to capture log messages
        MockScheduler.get_queue
            Returns a mocked queue object with `max_walltime="02:00:00"`.

        Asserts
        -------
        - That a warning is logged about the unspecified walltime.
        - That the job's walltime matches the queue's maximum walltime ("02:00:00").
        """
        with patch.object(
            MockScheduler, "get_queue", return_value=MagicMock(max_walltime="02:00:00")
        ):
            params = {
                key: value
                for key, value in self.common_job_params.items()
                if key != "walltime"
            }
            job = MockSchedulerJob(**params)
            caplog.set_level(logging.INFO, logger=job.log.name)
            assert job.walltime == "02:00:00"
            assert "Walltime parameter unspecified" in caplog.text

    def test_init_walltime_exceeds_max_walltime(self):
        """Ensures that a `ValueError` is raised if the user-provided walltime exceeds
        the queue's maximum allowed walltime.

        This test checks that job initialization fails when the walltime exceeds
        the queue's `max_walltime`.

        Asserts
        -------
        - That a `ValueError` is raised with an appropriate error message indicating
          the walltime exceeds the allowed maximum.
        """
        with pytest.raises(
            ValueError, match="Selected walltime 04:00:00 exceeds maximum"
        ):
            params = {
                key: value
                for key, value in self.common_job_params.items()
                if key != "walltime"
            }
            MockSchedulerJob(**params, walltime="04:00:00")

    def test_init_walltime_day_form_is_compared_against_the_queue(self):
        """A `D-HH:MM:SS` request is measured, not rejected as unparsable, and
        exceeds a queue maximum that is itself expressed in hours past 24.
        """
        params = {k: v for k, v in self.common_job_params.items() if k != "walltime"}
        long_queue = MagicMock(max_walltime="72:00:00", max_cpus_per_node=None)
        with patch.object(MockScheduler, "get_queue", return_value=long_queue):
            assert (
                MockSchedulerJob(**params, walltime="2-03:00:00").walltime
                == "2-03:00:00"
            )
            with pytest.raises(
                ValueError, match="Selected walltime 3-00:00:01 exceeds"
            ):
                MockSchedulerJob(**params, walltime="3-00:00:01")

    ## Cpu distribution tests
    def test_init_without_nodes_but_with_cpus_per_node(self):
        """Tests automatic node calculation when nodes are not specified but
        `cpus_per_node` is provided.

        This test ensures that the number of nodes is correctly calculated as the
        ceiling of `cpus / cpus_per_node`.

        Asserts
        -------
        - That the calculated number of nodes matches the expected value.
        - That the `cpus_per_node` is assigned the provided value (16).
        """
        params = self.common_job_params.copy()
        params.update(
            {
                "nodes": None,
                "cpus_per_node": 16,  # Explicit cpus_per_node
            }
        )

        job = MockSchedulerJob(**params)

        # Nodes should be calculated as ceil(cpus / cpus_per_node)
        assert job.nodes == 1  # cpus=4, cpus_per_node=16
        assert job.cpus_per_node == 16

    def test_init_with_nodes_but_without_cpus_per_node(self):
        """Verifies automatic `cpus_per_node` calculation when nodes are provided, but
        `cpus_per_node` is not specified.

        This test ensures that `cpus_per_node` is calculated as the total `cpus`
        divided by the number of nodes.

        Asserts
        -------
        - That the number of nodes matches the provided value (2).
        - That the `cpus_per_node` is correctly calculated as `cpus / nodes` (2).
        """
        params = self.common_job_params.copy()
        params.update(
            {
                "nodes": 2,  # Explicit nodes
                "cpus_per_node": None,  # cpus_per_node not specified
            }
        )

        job = MockSchedulerJob(**params)

        # cpus_per_node should be calculated as cpus / nodes
        assert job.nodes == 2
        assert job.cpus_per_node == 2  # cpus=4, nodes=2

    def test_init_without_nodes_or_cpus_per_node(self, caplog):
        """Ensures that both `nodes` and `cpus_per_node` are automatically calculated
        when neither is provided.

        This test verifies that the job uses the system's maximum CPUs per node to
        calculate the required task distribution.

        Mocks
        -----
        MockScheduler.get_queue
            Returns a mocked queue object with `max_walltime` set to a valid value.
        MockScheduler.global_max_cpus_per_node
            Provides the system's maximum CPUs per node (64).

        Fixtures
        --------
        caplog (pytest.LogCaptureFixture)
            Builtin fixture to capture log messages

        Asserts
        -------
        - That the calculated number of nodes matches the expected value (2).
        - That the calculated `cpus_per_node` matches the expected value (64).
        - An expected info message is logged
        """
        params = self.common_job_params.copy()
        params.update(
            {
                "nodes": None,
                "cpus_per_node": None,  # Both nodes and cpus_per_node are missing
                "cpus": 128,
            }
        )
        job = MockSchedulerJob(**params)
        caplog.set_level(logging.INFO, logger=job.log.name)
        # Check the calculated values from _calculate_node_distribution
        # cpus=128, max_cpus_per_node=64
        assert job.nodes == 2
        assert job.cpus_per_node == 64
        assert (
            "Attempting to create scheduler job without 'nodes' and 'cpus_per_node'"
            in caplog.text
        )

    def test_init_without_nodes_or_cpus_per_node_prefers_queue_capacity(self):
        """Where the scheduler requires a task distribution, the queue's own CPUs
        per node wins over the scheduler-wide value (64 here).
        """
        scheduler = MockScheduler()
        scheduler.get_queue = lambda name=None: MagicMock(
            name=name, max_walltime="02:00:00", max_cpus_per_node=80
        )
        params = self.common_job_params | {
            "scheduler": scheduler,
            "nodes": None,
            "cpus_per_node": None,
            "cpus": 160,
        }
        job = MockSchedulerJob(**params)

        assert job.nodes == 2
        assert job.cpus_per_node == 80

    def test_init_partition_capped_by_qos_uses_partition_capacity(self):
        """A partition whose walltime query names its QOS (TACC Stampede3's
        `icx`, 80 cores, capped by QOS `qicx`) lays jobs out by the partition's
        CPUs per node, not by the system file's `max_cpus_per_node` (48).
        """
        scheduler = SlurmScheduler(
            queues=[SlurmPartition(name="icx", query_name="qicx")],
            primary_queue_name="icx",
            requires_task_distribution=True,
            max_cpus_per_node=48,
        )
        params = self.common_job_params | {
            "scheduler": scheduler,
            "nodes": None,
            "cpus_per_node": None,
            "cpus": 160,
        }
        sinfo = {"--partition=icx": "80 1"}  # sinfo lists no partition "qicx"

        def answer(cmd: str, **_: object) -> str:
            return next((out for key, out in sinfo.items() if key in cmd), "")

        _cpus_per_node_via_sinfo.cache_clear()
        try:
            with patch("cstar.system.scheduler._run_cmd", side_effect=answer):
                job = MockSchedulerJob(**params)
        finally:
            _cpus_per_node_via_sinfo.cache_clear()

        assert job.nodes == 2
        assert job.cpus_per_node == 80

    @pytest.mark.parametrize("requires_distribution", [True, False])
    def test_init_single_node_clamps_cpus_to_capacity(
        self, caplog, requires_distribution
    ):
        """A `single_node` job is pinned to one node and its cpu request is clamped
        to the per-node capacity (here the scheduler-wide 64), whether or not the
        scheduler requires an explicit task distribution.
        """
        params = self.common_job_params.copy()
        scheduler = MockScheduler()
        scheduler.requires_task_distribution = requires_distribution
        params.update(
            {
                "scheduler": scheduler,
                "nodes": None,
                "cpus_per_node": None,
                "cpus": 128,
                "single_node": True,
            }
        )
        job = MockSchedulerJob(**params)
        caplog.set_level(logging.INFO, logger=job.log.name)

        assert job.nodes == 1
        assert job.cpus == 64
        assert job.cpus_per_node == 64
        assert "clamping the request to 64" in caplog.text

    def test_init_single_node_within_capacity_keeps_cpus(self):
        """A `single_node` request that already fits on one node is pinned to one
        node and otherwise passed through unchanged.
        """
        params = self.common_job_params | {
            "nodes": None,
            "cpus_per_node": None,
            "cpus": 40,
            "single_node": True,
        }
        job = MockSchedulerJob(**params)

        assert job.nodes == 1
        assert job.cpus == 40
        assert job.cpus_per_node == 40

    def test_init_single_node_prefers_queue_capacity(self):
        """The queue's own CPUs per node wins over the scheduler-wide value when
        clamping a `single_node` request.
        """
        params = self.common_job_params.copy()
        scheduler = MockScheduler()
        scheduler.get_queue = lambda name=None: MagicMock(
            name=name, max_walltime="02:00:00", max_cpus_per_node=48
        )
        params.update(
            {
                "scheduler": scheduler,
                "nodes": None,
                "cpus_per_node": None,
                "cpus": 128,
                "single_node": True,
            }
        )
        job = MockSchedulerJob(**params)

        assert job.nodes == 1
        assert job.cpus == 48

    def test_init_single_node_explicit_cpus_per_node_is_capacity(self):
        """A user-supplied `cpus_per_node` is the capacity of record for a
        `single_node` job, overriding the queried values.
        """
        params = self.common_job_params | {
            "nodes": None,
            "cpus_per_node": 96,
            "cpus": 128,
            "single_node": True,
        }
        job = MockSchedulerJob(**params)

        assert job.nodes == 1
        assert job.cpus == 96
        assert job.cpus_per_node == 96

    def test_init_single_node_unknown_capacity_warns(self, caplog):
        """When no per-node capacity can be determined, a `single_node` job is still
        pinned to one node with its full request, and a warning is logged.
        """
        params = self.common_job_params.copy()
        scheduler = MockScheduler()
        with patch.object(
            type(scheduler),
            "global_max_cpus_per_node",
            new_callable=PropertyMock,
            return_value=None,
        ):
            params.update(
                {
                    "scheduler": scheduler,
                    "nodes": None,
                    "cpus_per_node": None,
                    "cpus": 128,
                    "single_node": True,
                }
            )
            job = MockSchedulerJob(**params)
            caplog.set_level(logging.INFO, logger=job.log.name)

        assert job.nodes == 1
        assert job.cpus == 128
        assert "cannot determine the CPUs per node" in caplog.text

    def test_init_single_node_rejects_multiple_nodes(self):
        """Requesting more than one node for a `single_node` job is a contradiction
        and fails loudly.
        """
        params = self.common_job_params | {
            "nodes": 2,
            "cpus_per_node": None,
            "cpus": 128,
            "single_node": True,
        }
        with pytest.raises(ValueError, match="'single_node' is set but nodes=2"):
            MockSchedulerJob(**params)

    @pytest.mark.parametrize(
        "nodes, cpus_per_node, expected_nodes, expected_cpus_per_node",
        [
            (3, 8, 3, 8),  # Both provided as integers
            (None, 8, 1, 8),  # Only cpus_per_node provided: acts as capacity
            (3, None, 3, None),  # Only nodes provided
            (None, None, 1, None),  # Neither provided: capacity from scheduler (64)
        ],
    )
    def test_init_cpus_without_distribution_requirement(
        self, nodes, cpus_per_node, expected_nodes, expected_cpus_per_node
    ):
        """Confirms node derivation when the scheduler does not require an explicit
        task distribution.

        Even when a distribution is not required, C-Star pins the minimum node
        count (so jobs that fit on one node are not scattered across several),
        deriving it from a user-supplied `cpus_per_node` or the system's CPUs
        per node. Explicitly provided values are assigned directly.

        Mocks
        -----
        MockScheduler.requires_task_distribution
            Set to `False` to simulate a scheduler that does not require task distribution.

        Asserts
        -------
        - That the `nodes` attribute matches the provided or derived value.
        - That the `cpus_per_node` attribute matches the provided value.
        """
        params = self.common_job_params.copy()
        scheduler = MockScheduler()
        scheduler.requires_task_distribution = False
        params.update(
            {
                "scheduler": scheduler,
                "nodes": nodes,
                "cpus_per_node": cpus_per_node,
            }
        )

        job = MockSchedulerJob(**params)

        # Ensure nodes and cpus_per_node are correctly assigned
        assert job.nodes == expected_nodes
        assert job.cpus_per_node == expected_cpus_per_node

    def test_init_without_distribution_requirement_unknown_capacity(self, caplog):
        """Confirms the job is created without a node count, with a warning, when the
        scheduler does not require a task distribution and the CPUs per node cannot
        be determined from any source.
        """
        params = self.common_job_params.copy()
        scheduler = MockScheduler()
        scheduler.requires_task_distribution = False
        params.update({"scheduler": scheduler, "nodes": None})

        with patch.object(
            MockScheduler,
            "global_max_cpus_per_node",
            new_callable=PropertyMock,
            return_value=None,
        ):
            job = MockSchedulerJob(**params)

        caplog.set_level(logging.INFO, logger=job.log.name)
        assert job.nodes is None
        assert job.cpus_per_node is None
        assert "C-Star cannot determine the CPUs per node" in caplog.text

    @pytest.mark.parametrize(
        (
            "gpus",
            "cpus",
            "gpu_capacity",
            "expected_nodes",
            "expected_cpus_per_node",
            "expected_gpus_per_node",
        ),
        [
            (4, 4, None, 1, 4, 4),  # fills one 4-GPU node
            (1, 4, None, 1, 4, 1),  # one GPU is requested, not the node's four
            (2, 2, None, 1, 2, 2),  # two GPUs on a 4-GPU node
            (8, 8, None, 2, 4, 4),
            (6, 6, None, 2, 3, 3),  # six GPUs spread over two nodes, three each
            (6, 6, 2, 3, 2, 2),  # a 2-GPU capacity plans 3 nodes
        ],
    )
    def test_init_gpu_node_math(
        self,
        gpus,
        cpus,
        gpu_capacity,
        expected_nodes,
        expected_cpus_per_node,
        expected_gpus_per_node,
    ):
        """The node count of a GPU job follows from the GPUs a node holds, which
        is the system's unless overridden; the tasks and the GPUs requested are
        spread uniformly over the nodes.
        """
        params = self.common_job_params | {
            "scheduler": gpu_mock_scheduler(),
            "nodes": None,
            "cpus": cpus,
            "gpus": gpus,
            "gpus_per_node": gpu_capacity,
        }
        job = MockSchedulerJob(**params)

        assert job.gpus == gpus
        assert job.nodes == expected_nodes
        assert job.cpus == cpus
        assert job.cpus_per_node == expected_cpus_per_node
        assert job.gpus_per_node == expected_gpus_per_node

    def test_init_gpu_gpus_not_even_over_nodes(self):
        """GPUs that do not divide over the nodes are rejected."""
        params = self.common_job_params | {
            "scheduler": gpu_mock_scheduler(),
            "nodes": None,
            "cpus": 6,
            "gpus": 5,  # two nodes of a 4-GPU system
        }
        with pytest.raises(ValueError, match="5 GPUs cannot be spread evenly over 2"):
            MockSchedulerJob(**params)

    @pytest.mark.parametrize("cpus_per_node", [3, 5])
    def test_init_gpu_explicit_cpus_per_node_must_match_the_layout(self, cpus_per_node):
        """A step's own `cpus_per_node` must place exactly its tasks on its nodes:
        8 tasks on 2 nodes are 4 per node, so 3 or 5 per node is refused.
        """
        params = self.common_job_params | {
            "scheduler": gpu_mock_scheduler(),
            "nodes": 2,
            "cpus": 8,
            "cpus_per_node": cpus_per_node,
            "gpus": 8,
        }
        with pytest.raises(
            ValueError, match=rf"{cpus_per_node} tasks per node .* 8 tasks on 2 node"
        ):
            MockSchedulerJob(**params)

    def test_init_gpu_explicit_cpus_per_node_that_matches_is_kept(self):
        params = self.common_job_params | {
            "scheduler": gpu_mock_scheduler(),
            "nodes": 2,
            "cpus": 8,
            "cpus_per_node": 4,
            "gpus": 8,
        }
        job = MockSchedulerJob(**params)

        assert (job.nodes, job.cpus_per_node, job.cpus) == (2, 4, 8)

    def test_init_gpu_tasks_not_even_over_nodes(self):
        """Tasks that do not divide over the nodes are rejected."""
        params = self.common_job_params | {
            "scheduler": gpu_mock_scheduler(),
            "nodes": 2,
            "cpus": 5,
            "gpus": 4,
        }
        with pytest.raises(
            ValueError, match="5 tasks cannot be spread evenly over 2 node"
        ):
            MockSchedulerJob(**params)

    def test_init_gpu_tasks_exceed_gpu_node_cores(self):
        """Tasks per node beyond the GPU node's cores are rejected."""
        params = self.common_job_params | {
            "scheduler": gpu_mock_scheduler(),  # 64-core nodes
            "nodes": None,
            "cpus": 256,
            "gpus": 4,
        }
        with pytest.raises(ValueError, match="256 tasks per node.*64 cores"):
            MockSchedulerJob(**params)

    def test_init_gpu_job_uses_gpu_queue_and_directives(self):
        """A GPU job defaults to the system's GPU queue and directives; an explicit
        queue wins, and a CPU job on the same scheduler is unchanged.
        """
        scheduler = gpu_mock_scheduler()
        params = self.common_job_params | {"scheduler": scheduler, "nodes": None}

        gpu_job = MockSchedulerJob(**params | {"gpus": 1})
        explicit = MockSchedulerJob(**params | {"gpus": 1, "queue_name": "other"})
        cpu_job = MockSchedulerJob(**params)

        assert gpu_job.queue_name == "gpu-queue"
        assert gpu_job.scheduler_directives == {"-C": "gpu", "--gpu-bind": "none"}
        assert explicit.queue_name == "other"
        assert cpu_job.queue_name == "default_queue"
        assert cpu_job.scheduler_directives == {"-mock_directive": "mock_value"}
        assert cpu_job.gpus == 0

    def test_init_gpu_explicit_nodes_too_few_for_gpus(self):
        """Fewer nodes than the GPUs need is rejected."""
        params = self.common_job_params | {
            "scheduler": gpu_mock_scheduler(),
            "nodes": 1,
            "cpus": 5,
            "gpus": 5,
        }
        with pytest.raises(ValueError, match="5 GPUs do not fit on 1 node"):
            MockSchedulerJob(**params)

    def test_init_gpu_single_node_over_one_nodes_gpus(self):
        """A single-node job cannot ask for more GPUs than one node has."""
        params = self.common_job_params | {
            "scheduler": gpu_mock_scheduler(),
            "nodes": None,
            "cpus": 5,
            "gpus": 5,
            "single_node": True,
        }
        with pytest.raises(ValueError, match="'single_node' is set but 5 GPUs"):
            MockSchedulerJob(**params)

    def test_init_gpu_single_node_rejects_multiple_nodes(self):
        """A single-node GPU job with a node count other than 1 is a contradiction."""
        params = self.common_job_params | {
            "scheduler": gpu_mock_scheduler(),
            "nodes": 2,
            "cpus": 4,
            "gpus": 4,
            "single_node": True,
        }
        with pytest.raises(ValueError, match="'single_node' is set but nodes=2"):
            MockSchedulerJob(**params)

    def test_init_gpus_without_gpu_nodes(self):
        """A GPU request on a system with no GPU nodes registered fails loudly."""
        params = self.common_job_params | {"nodes": None, "gpus": 2}
        with pytest.raises(CstarError, match="no GPU nodes registered"):
            MockSchedulerJob(**params)


##
@pytest.mark.filterwarnings(
    r"ignore:WARNING.*Attempting to create scheduler job.*:UserWarning"
)
class TestCalculateNodeDistribution:
    """Tests for the method `_calculate_node_distribution`.

    The method calculates how to distribute a parallel job amongst a system's
    nodes when the user does not explicitly provide a node x cpu
    breakdown.

    These tests ensure that the correct number of nodes and CPUs per node are calculated
    based on the job's requirements and the system's maximum CPUs per node.

    Tests
    -----
    test_exact_division
        Validates that when the total required cores are an exact multiple of the cores
        per node, the calculation produces the correct number of nodes and cores per node.
    test_partial_division
        Ensures that when the total required cores are not an exact multiple of the cores
        per node, the calculation rounds up to the nearest node and adjusts the cores per
        node accordingly.
    test_single_node
        Confirms that a single node is used when the total required cores are less than or
        equal to the cores available on one node.
    test_minimum_cores
        Tests the edge case where only one core is required, ensuring that one node with
        one core is requested.
    """

    def setup_method(self):
        # Use the MockScheduler for testing
        self.mock_job = MockSchedulerJob(
            scheduler=MockScheduler(),
            commands="echo Test",
            account_key="test_account",
            walltime="00:20:00",
            cpus=1,
        )

    def test_exact_division(self):
        """Test when `n_cores_required` is an exact multiple of `tot_cores_per_node`."""
        n_cores_required = 256
        tot_cores_per_node = 64

        result = self.mock_job._calculate_node_distribution(
            n_cores_required, tot_cores_per_node
        )
        assert result == (4, 64), f"Expected (4, 64), got {result}"

    def test_partial_division(self):
        """Test when `n_cores_required` is not an exact multiple of
        `tot_cores_per_node`.
        """
        n_cores_required = 300
        tot_cores_per_node = 64

        result = self.mock_job._calculate_node_distribution(
            n_cores_required, tot_cores_per_node
        )
        assert result == (5, 60), f"Expected (5, 60), got {result}"

    def test_single_node(self):
        """Test when `n_cores_required` is less than or equal to
        `tot_cores_per_node`.
        """
        n_cores_required = 50
        tot_cores_per_node = 64

        result = self.mock_job._calculate_node_distribution(
            n_cores_required, tot_cores_per_node
        )
        assert result == (1, 50), f"Expected (1, 50), got {result}"

    def test_minimum_cores(self):
        """Test the edge case where `n_cores_required` is very low, such as 1."""
        n_cores_required = 1
        tot_cores_per_node = 64

        result = self.mock_job._calculate_node_distribution(
            n_cores_required, tot_cores_per_node
        )
        assert result == (1, 1), f"Expected (1, 1), got {result}"


##
class TestCreateSchedulerJob:
    """Tests for the `create_scheduler_job` function.

    These tests ensure that the `create_scheduler_job` function correctly creates
    instances of `SchedulerJob` subclasses (`SlurmJob` or `PBSJob`) based on the
    scheduler type and validates the provided arguments.

    Tests
    -----
    test_create_slurm_job
        Ensures that a `SlurmJob` is created when a SLURM scheduler is active, with
        all provided attributes correctly assigned.
    test_create_pbs_job
        Ensures that a `PBSJob` is created when a PBS scheduler is active, with
        all provided attributes correctly assigned.
    test_unsupported_scheduler
        Confirms that a `TypeError` is raised when the scheduler type is unsupported.
    test_missing_arguments
        Ensures that a `TypeError` is raised when required arguments are missing.
    """

    @patch(
        "cstar.system.manager.CStarSystemManager.scheduler", new_callable=PropertyMock
    )
    @patch("cstar.system.scheduler.SlurmQOS.max_walltime", new_callable=PropertyMock)
    def test_create_slurm_job(self, mock_max_walltime, mock_scheduler):
        """Ensures that a `SlurmJob` is created when a SLURM scheduler is active.

        This test verifies that the `create_scheduler_job` function correctly creates a
        `SlurmJob` instance with the provided attributes when the active scheduler is SLURM.

        Mocks
        -----
        SlurmQOS.max_walltime
            Mocked to return a maximum walltime of "02:00:00" for the queue.
        CStarSystemManager.scheduler
            Mocked to simulate a SLURM scheduler in use by the system.

        Asserts
        -------
        - That the created job is an instance of `SlurmJob`.
        - That the job's attributes (e.g., commands, CPUs, nodes, walltime) are assigned
          correctly based on the provided parameters.
        """
        # Mock max_walltime for the queue
        mock_max_walltime.return_value = "02:00:00"

        # Mock the scheduler to be a SlurmScheduler with a valid queue
        mock_queue = SlurmQOS(name="test_queue", query_name="test_queue")
        mock_scheduler.return_value = SlurmScheduler(
            queues=[mock_queue],
            primary_queue_name="test_queue",
        )

        # Explicitly provide `queue_name`
        job = create_scheduler_job(
            commands="echo Hello, World",
            cpus=4,
            nodes=1,
            account_key="test_account",
            walltime="01:00:00",
            queue_name="test_queue",  # Explicitly specify queue_name
        )

        # Ensure the returned job is a SlurmJob instance
        assert isinstance(job, SlurmJob), f"Expected SlurmJob, got {type(job).__name__}"
        assert job.commands == "echo Hello, World"
        assert job.cpus == 4
        assert job.nodes == 1
        assert job.cpus_per_node == 4
        assert job.account_key == "test_account"
        assert job.walltime == "01:00:00"  # Ensure the provided walltime is used

    @patch(
        "cstar.system.manager.CStarSystemManager.scheduler", new_callable=PropertyMock
    )
    @patch(
        "cstar.system.scheduler.PBSScheduler.global_max_cpus_per_node",
        new_callable=PropertyMock,
    )
    def test_create_pbs_job(self, mock_global_max_cpus, mock_scheduler):
        """Ensures that a `PBSJob` is created when a PBS scheduler is active.

        This test verifies that the `create_scheduler_job` function correctly creates a
        `PBSJob` instance with the provided attributes when the active scheduler is PBS.

        Mocks
        -----
        PBSScheduler.global_max_cpus_per_node
            Mocked to return a maximum of 128 CPUs per node for the system.
        CStarSystemManager.scheduler
            Mocked to simulate a PBS scheduler on the current system.

        Asserts
        -------
        - That the created job is an instance of `PBSJob`.
        - That the job's attributes (e.g., commands, CPUs, nodes, walltime) are assigned
          correctly based on the provided parameters.
        """
        # Mock global_max_cpus_per_node for the scheduler
        mock_global_max_cpus.return_value = 128

        # Mock the scheduler to be a PBSScheduler with a valid queue
        mock_queue = PBSQueue(name="test_queue", max_walltime="02:00:00")
        mock_scheduler.return_value = PBSScheduler(
            queues=[mock_queue],
            primary_queue_name="test_queue",
        )

        # Explicitly provide `queue_name`
        job = create_scheduler_job(
            commands="echo Hello, World",
            cpus=8,
            account_key="pbs_account",
            walltime="02:00:00",
            nodes=1,
            cpus_per_node=8,
            queue_name="test_queue",  # Explicitly specify queue_name
        )

        # Ensure the returned job is a PBSJob instance
        assert isinstance(job, PBSJob), f"Expected PBSJob, got {type(job).__name__}"
        assert job.commands == "echo Hello, World"
        assert job.cpus == 8
        assert job.account_key == "pbs_account"
        assert job.walltime == "02:00:00"  # Ensure the provided walltime is used

    @patch(
        "cstar.system.manager.CStarSystemManager.scheduler", new_callable=PropertyMock
    )
    @patch("cstar.system.scheduler.SlurmQOS.max_walltime", new_callable=PropertyMock)
    def test_create_slurm_gpu_job(self, mock_max_walltime, mock_scheduler):
        """`gpus` and `gpus_per_node` reach the job, which takes the GPU queue."""
        mock_max_walltime.return_value = "02:00:00"
        mock_scheduler.return_value = SlurmScheduler(
            queues=[
                SlurmQOS(name="test_queue", query_name="test_queue"),
                SlurmQOS(name="regular", query_name="regular"),
            ],
            primary_queue_name="test_queue",
            gpu=GpuNodes(4, "regular", {"-C": "gpu"}, 64),
        )

        job = create_scheduler_job(
            commands="echo Hello, World",
            cpus=6,
            gpus=6,
            gpus_per_node=3,
            account_key="test_account",
            walltime="01:00:00",
        )

        assert isinstance(job, SlurmJob)
        assert job.gpus == 6
        assert job.gpus_per_node == 3
        assert job.nodes == 2
        assert job.cpus_per_node == 3
        assert job.queue_name == "regular"

    @patch(
        "cstar.system.manager.CStarSystemManager.scheduler", new_callable=PropertyMock
    )
    @patch(
        "cstar.system.scheduler.PBSScheduler.global_max_cpus_per_node",
        new_callable=PropertyMock,
    )
    def test_create_pbs_gpu_job(self, mock_global_max_cpus, mock_scheduler):
        """A PBS GPU job selects whole GPU nodes: the node's cores, the tasks per
        node and the GPUs per node.
        """
        mock_global_max_cpus.return_value = 128
        mock_scheduler.return_value = PBSScheduler(
            queues=[
                PBSQueue(name="test_queue", max_walltime="02:00:00"),
                PBSQueue(name="gpu_q", max_walltime="02:00:00"),
            ],
            primary_queue_name="test_queue",
            gpu=GpuNodes(4, "gpu_q", {"-l": "place=scatter"}, 64),
        )

        job = create_scheduler_job(
            commands="echo Hello, World",
            cpus=8,
            gpus=8,
            account_key="pbs_account",
            walltime="02:00:00",
        )

        assert isinstance(job, PBSJob)
        assert (
            "#PBS -l select=2:ncpus=64:mpiprocs=4:ngpus=4,walltime=02:00:00"
            in job.script.split("\n")
        )
        assert "#PBS -q gpu_q" in job.script.split("\n")
        assert "#PBS -l place=scatter" in job.script.split("\n")

    @patch(
        "cstar.system.manager.CStarSystemManager.scheduler", new_callable=PropertyMock
    )
    def test_create_pbs_gpu_job_without_gpu_resource(self, mock_scheduler):
        """Where the GPU nodes define no GPU resource, the select line leaves
        out `ngpus` and keeps the rest of the layout.
        """
        mock_scheduler.return_value = PBSScheduler(
            queues=[PBSQueue(name="gpu_q", max_walltime="02:00:00")],
            primary_queue_name="gpu_q",
            gpu=GpuNodes(4, "gpu_q", {}, 64, request_gpus=False),
        )

        job = create_scheduler_job(
            commands="echo Hello, World",
            cpus=8,
            gpus=8,
            account_key="pbs_account",
            walltime="02:00:00",
        )

        assert (
            "#PBS -l select=2:ncpus=64:mpiprocs=4,walltime=02:00:00"
            in job.script.split("\n")
        )

    @patch(
        "cstar.system.manager.CStarSystemManager.scheduler", new_callable=PropertyMock
    )
    def test_create_pbs_gpu_job_needs_uniform_tasks(self, mock_scheduler):
        """PBS needs the same task count on every node of a GPU job."""
        mock_scheduler.return_value = PBSScheduler(
            queues=[PBSQueue(name="gpu_q", max_walltime="02:00:00")],
            primary_queue_name="gpu_q",
            gpu=GpuNodes(4, "gpu_q", {}, 64),
        )

        with pytest.raises(ValueError, match="7 tasks cannot be spread evenly"):
            create_scheduler_job(
                commands="echo Hello, World",
                cpus=7,
                gpus=8,
                account_key="pbs_account",
                walltime="02:00:00",
            )

    @patch(
        "cstar.system.manager.CStarSystemManager.scheduler", new_callable=PropertyMock
    )
    def test_unsupported_scheduler(self, mock_scheduler):
        """Confirms that a `TypeError` is raised when calling create_scheduler_job
        without a scheduler.

        This test verifies that the `create_scheduler_job` function raises an appropriate
        error if the active scheduler is not recognized or is set to `None`.

        Mocks
        -----
        CStarSystemManager.scheduler
            Mocked to return `None`, simulating the absence of a valid scheduler.

        Asserts
        -------
        - That a `TypeError` is raised with an error message indicating the unsupported
          scheduler type.
        """
        # Mock an unsupported scheduler type
        mock_scheduler.return_value = None  # No scheduler set

        with pytest.raises(TypeError, match="Unsupported scheduler type: NoneType"):
            create_scheduler_job(
                commands="echo Hello, World",
                cpus=4,
                account_key="test_account",
                walltime="01:00:00",
            )

    def test_missing_arguments(self):
        """Ensures a `TypeError` is raised when required arguments are missing from
        create_scheduler_job.

        This test verifies that the `create_scheduler_job` function raises an error
        when called without the mandatory parameters.

        Asserts
        -------
        - That a `TypeError` is raised with a message indicating the missing
          required arguments.
        """
        with pytest.raises(TypeError, match="missing .* required positional argument"):
            create_scheduler_job(
                cpus=4,
                account_key="test_account",
                walltime="01:00:00",
            )


@pytest.fixture
def slurm_system() -> Iterator[None]:
    """Make the active system a SLURM system with one queue, `test_queue`, whose
    maximum walltime is 02:00:00.
    """
    scheduler = SlurmScheduler(
        queues=[SlurmQOS(name="test_queue", query_name="test_queue")],
        primary_queue_name="test_queue",
    )
    with (
        patch(
            "cstar.system.manager.CStarSystemManager.scheduler",
            new_callable=PropertyMock,
            return_value=scheduler,
        ),
        patch(
            "cstar.system.scheduler.SlurmQOS.max_walltime",
            new_callable=PropertyMock,
            return_value="02:00:00",
        ),
    ):
        yield


@pytest.mark.parametrize(
    ("settings_klass", "account_key", "queue_name", "missing"),
    [
        pytest.param(
            ANVIL_SETTINGS,
            "",
            "test_queue",
            [ENV_CSTAR_SCHEDULER_ACCOUNT],
            id="account",
        ),
        pytest.param(
            ANVIL_SETTINGS, "acct", "", [ENV_CSTAR_SCHEDULER_QUEUE], id="queue"
        ),
        pytest.param(
            ANVIL_SETTINGS,
            "",
            "",
            [ENV_CSTAR_SCHEDULER_ACCOUNT, ENV_CSTAR_SCHEDULER_QUEUE],
            id="both",
        ),
        pytest.param(
            EXPANSE_SETTINGS,
            "",
            "",
            [ENV_CSTAR_SCHEDULER_ACCOUNT],
            id="expanse-account",
        ),
    ],
)
@pytest.mark.usefixtures("slurm_system")
def test_create_scheduler_job_requires_slurm_settings(
    settings_klass: type[EnvSettingsBase],
    account_key: str,
    queue_name: str,
    missing: list[str],
) -> None:
    """Verify a job is refused, naming every missing setting and `cstar init`, when
    a setting the system requires is empty.

    Anvil requires the account and the queue; Expanse only the account.
    """
    with (
        patch(
            "cstar.system.environment.CStarEnvironment.settings_klass",
            settings_klass,
        ),
        pytest.raises(CstarError) as ex,
    ):
        create_scheduler_job(
            commands="echo Hello, World",
            cpus=4,
            account_key=account_key,
            queue_name=queue_name,
            walltime="01:00:00",
        )

    msg = str(ex.value)
    assert f"{' and '.join(missing)} must be set" in msg
    assert "cstar init" in msg
    unset = {ENV_CSTAR_SCHEDULER_ACCOUNT, ENV_CSTAR_SCHEDULER_QUEUE}.difference(missing)
    assert not any(name in msg for name in unset)


@pytest.mark.parametrize(
    ("settings_klass", "account_key", "queue_name"),
    [
        pytest.param(ANVIL_SETTINGS, "acct", "test_queue", id="set"),
        pytest.param(ELJA_SETTINGS, "", "test_queue", id="no-acct"),
        pytest.param(ELJA_SETTINGS, "", "", id="elja-primary-q"),
        pytest.param(EXPANSE_SETTINGS, "acct", "", id="expanse-primary-q"),
        pytest.param(PERLMUTTER_SETTINGS, "", "", id="perlmutter-primary-q"),
        pytest.param(EnvSettingsBase, "", "", id="no-rules"),
    ],
)
@pytest.mark.usefixtures("slurm_system")
def test_create_scheduler_job_with_required_settings(
    settings_klass: type[EnvSettingsBase],
    account_key: str,
    queue_name: str,
) -> None:
    """Verify a job is created when every setting the system requires is supplied.

    Elja does not use SLURM accounts, a system without SLURM settings requires
    none, and an empty queue selects the primary queue where the system does not
    require one.
    """
    with patch(
        "cstar.system.environment.CStarEnvironment.settings_klass", settings_klass
    ):
        job = create_scheduler_job(
            commands="echo Hello, World",
            cpus=4,
            nodes=1,
            account_key=account_key,
            queue_name=queue_name,
            walltime="01:00:00",
        )

    assert job.account_key == account_key
    assert job.queue_name == "test_queue"


@pytest.mark.usefixtures("slurm_system")
def test_create_scheduler_job_empty_walltime_uses_queue_maximum() -> None:
    """Verify an empty walltime requests the queue's maximum walltime."""
    with patch(
        "cstar.system.environment.CStarEnvironment.settings_klass", ELJA_SETTINGS
    ):
        job = create_scheduler_job(
            commands="echo Hello, World",
            cpus=4,
            nodes=1,
            account_key="",
            queue_name="",
            walltime="",
        )

    assert job.queue_name == "test_queue"
    assert job.walltime == "02:00:00"


@pytest.fixture
def gpu_slurm_system() -> Iterator[None]:
    """Make the active system a SLURM system with a CPU queue, `test_queue`, and
    registered GPU nodes whose queue is `gpu_queue`.
    """
    scheduler = SlurmScheduler(
        queues=[
            SlurmQOS(name="test_queue", query_name="test_queue"),
            SlurmQOS(name="gpu_queue", query_name="gpu_queue"),
        ],
        primary_queue_name="test_queue",
        gpu=GpuNodes(4, "gpu_queue", {"--gpu-bind": "none"}, 128),
    )
    with (
        patch(
            "cstar.system.manager.CStarSystemManager.scheduler",
            new_callable=PropertyMock,
            return_value=scheduler,
        ),
        patch(
            "cstar.system.scheduler.SlurmQOS.max_walltime",
            new_callable=PropertyMock,
            return_value="02:00:00",
        ),
        patch(
            "cstar.system.environment.CStarEnvironment.settings_klass",
            ANVIL_SETTINGS,
        ),
    ):
        yield


@pytest.mark.usefixtures("gpu_slurm_system")
def test_create_scheduler_job_gpu_job_takes_system_queue() -> None:
    """Verify a GPU job needs no queue where the system requires one: it goes to
    the system's GPU queue, while a CPU job without a queue is still refused.
    """
    job = create_scheduler_job(
        commands="echo Hello, World",
        cpus=4,
        gpus=4,
        account_key="acct",
        queue_name="",
        walltime="01:00:00",
    )
    assert job.queue_name == "gpu_queue"

    with pytest.raises(CstarError, match=f"{ENV_CSTAR_SCHEDULER_QUEUE} must be set"):
        create_scheduler_job(
            commands="echo Hello, World",
            cpus=4,
            account_key="acct",
            queue_name="",
            walltime="01:00:00",
        )


@pytest.mark.usefixtures("gpu_slurm_system")
def test_create_scheduler_job_gpu_job_still_needs_account() -> None:
    """Verify a GPU job is refused without the account the system requires."""
    with pytest.raises(CstarError, match=f"{ENV_CSTAR_SCHEDULER_ACCOUNT} must be set"):
        create_scheduler_job(
            commands="echo Hello, World",
            cpus=4,
            gpus=4,
            account_key="",
            queue_name="",
            walltime="01:00:00",
        )


@pytest.fixture
def account_required_gpu_system() -> Iterator[None]:
    """Make the active system a SLURM system with a CPU queue and GPU nodes that
    require an account, on settings that do not themselves require one.
    """
    scheduler = SlurmScheduler(
        queues=[
            SlurmQOS(name="test_queue", query_name="test_queue"),
            SlurmQOS(name="gpu_queue", query_name="gpu_queue"),
        ],
        primary_queue_name="test_queue",
        max_cpus_per_node=64,
        gpu=GpuNodes(4, "gpu_queue", {"-C": "gpu"}, 64, account_required=True),
    )
    with (
        patch(
            "cstar.system.manager.CStarSystemManager.scheduler",
            new_callable=PropertyMock,
            return_value=scheduler,
        ),
        patch(
            "cstar.system.scheduler.SlurmQOS.max_walltime",
            new_callable=PropertyMock,
            return_value="02:00:00",
        ),
        patch(
            "cstar.system.environment.CStarEnvironment.settings_klass",
            None,
        ),
    ):
        yield


@pytest.mark.usefixtures("account_required_gpu_system")
def test_create_scheduler_job_gpu_account_required() -> None:
    """Verify a GPU job without an account is refused where the GPU nodes need one,
    builds once it has one, and a CPU job without an account is unaffected.
    """
    with pytest.raises(CstarError, match="CSTAR_SCHEDULER_GPU_ACCOUNT"):
        create_scheduler_job(
            commands="echo Hello, World",
            cpus=4,
            gpus=4,
            account_key="",
            walltime="01:00:00",
        )

    gpu_job = create_scheduler_job(
        commands="echo Hello, World",
        cpus=4,
        gpus=4,
        account_key="acct",
        walltime="01:00:00",
    )
    assert gpu_job.account_key == "acct"

    cpu_job = create_scheduler_job(
        commands="echo Hello, World",
        cpus=4,
        account_key="",
        walltime="01:00:00",
    )
    assert cpu_job.account_key == ""


@pytest.mark.usefixtures("slurm_system")
def test_create_scheduler_job_gpu_job_without_gpu_nodes() -> None:
    """Verify a GPU job on a system with no GPU nodes is refused, even when it
    names a queue.
    """
    with (
        patch(
            "cstar.system.environment.CStarEnvironment.settings_klass",
            ANVIL_SETTINGS,
        ),
        pytest.raises(CstarError, match="no GPU nodes registered"),
    ):
        create_scheduler_job(
            commands="echo Hello, World",
            cpus=4,
            gpus=4,
            account_key="acct",
            queue_name="test_queue",
            walltime="01:00:00",
        )


@pytest.mark.asyncio
@pytest.mark.parametrize(("job_id"), ["15527988", 15527988])
async def test_get_slurm_steps_job_id_type(job_id: int | str) -> None:
    """Verify both integer and string job ID values are accepted."""
    job_id = "15527988"
    slurm_output = textwrap.dedent(
        """15527988      cstar_wor+ 2026-03-06T15:03:24 2026-03-06T15:04:46 2026-03-06T15:05:09 COMPLETED"""
    )

    with patch("cstar.execution.scheduler_job._run_cmd", return_value=slurm_output):
        results = await get_slurm_steps(job_id)

    assert results


@pytest.mark.asyncio
@pytest.mark.parametrize(
    ("sacct_output", "exp_num_steps"),
    [
        (
            "15527988      cstar_wor+ 2026-03-06T15:03:24 2026-03-06T15:04:46 2026-03-06T15:05:09 COMPLETED",
            1,
        ),
        (
            "15527988      cstar_wor+ 2026-03-06T15:03:24 2026-03-06T15:04:46 2026-03-06T15:05:09 COMPLETED\n",
            1,
        ),
        (
            """\
            15527988      cstar_wor+  2026-03-06T15:03:24 2026-03-06T15:04:46 2026-03-06T15:05:09 COMPLETED
            15527988.ba+       batch  2026-03-06T15:04:46 2026-03-06T15:04:46 2026-03-06T15:05:09 COMPLETED
            15527988.ex+      extern  2026-03-06T15:04:46 2026-03-06T15:04:46 2026-03-06T15:05:09 COMPLETED
            15527988.0          roms  2026-03-06T15:04:48 2026-03-06T15:04:48 2026-03-06T15:05:09 COMPLETED
            """,
            4,
        ),
    ],
)
async def test_get_slurm_steps_single_job_id(
    sacct_output: str, exp_num_steps: int
) -> None:
    """Verify steps for single job are parsed correctly from sacct std output."""
    job_id = "15527988"

    with patch("cstar.execution.scheduler_job._run_cmd", return_value=sacct_output):
        results = await get_slurm_steps(job_id)

    step_ids = {x.step_id for x in results}
    assert len(step_ids) == exp_num_steps


@pytest.mark.asyncio
async def test_get_slurm_steps_multi_job_id() -> None:
    """Verify multiple jobs are parsed correctly from sacct std output"""
    job_id = "1552798,15527988"
    sacct_output = textwrap.dedent("""\
        15514059     001_1-wee+  2026-03-05T14:43:39 2026-03-05T14:44:05 2026-03-05T14:44:07    FAILED
        15514059.ba+      batch  2026-03-05T14:44:05 2026-03-05T14:44:05 2026-03-05T14:44:07    FAILED
        15514059.ex+     extern  2026-03-05T14:44:05 2026-03-05T14:44:05 2026-03-05T14:44:08 COMPLETED
        15527988     cstar_wor+  2026-03-06T15:03:24 2026-03-06T15:04:46 2026-03-06T15:05:09 COMPLETED
        15527988.ba+      batch  2026-03-06T15:04:46 2026-03-06T15:04:46 2026-03-06T15:05:09 COMPLETED
        15527988.ex+     extern  2026-03-06T15:04:46 2026-03-06T15:04:46 2026-03-06T15:05:09 COMPLETED
        15527988.0         roms  2026-03-06T15:04:48 2026-03-06T15:04:48 2026-03-06T15:05:09 COMPLETED
        """)

    exp_num_steps = 7
    exp_num_jobs = 2

    with patch("cstar.execution.scheduler_job._run_cmd", return_value=sacct_output):
        results = await get_slurm_steps(job_id)

    step_ids = {x.step_id for x in results}
    assert len(step_ids) == exp_num_steps

    # confirm each step correctly parses it's job ID from the step ID
    job_ids = {x.job_id for x in results}
    assert len(job_ids) == exp_num_jobs


@pytest.mark.asyncio
@pytest.mark.parametrize(
    "job_id",
    [
        15514059,
        "15514059",
    ],
)
async def test_get_slurm_batch(job_id: int | str) -> None:
    """Verify multiple steps are parsed correctly from sacct std output with
    both a string and integer job-id.
    """
    sacct_output = textwrap.dedent("""\
        15514059     001_1-wee+ 2026-03-05T14:43:39 2026-03-05T14:44:05 2026-03-05T14:44:07 FAILED
        15514059.ba+      batch 2026-03-05T14:44:05 2026-03-05T14:44:05 2026-03-05T14:44:07 FAILED
        15514059.ex+     extern 2026-03-05T14:44:05 2026-03-05T14:44:05 2026-03-05T14:44:08 COMPLETED
        """)

    exp_num_steps = 2
    exp_num_jobs = 1

    with patch("cstar.execution.scheduler_job._run_cmd", return_value=sacct_output):
        result = await get_slurm_batch(job_id)

    step_ids = {x.step_id for x in result}
    assert len(step_ids) == exp_num_steps

    # confirm each step correctly parses it's job ID from the step ID
    job_ids = {x.job_id for x in result}
    assert len(job_ids) == exp_num_jobs

    assert result.job_id == str(job_id)
    assert result.status == ExecutionStatus.FAILED


@pytest.mark.asyncio
@pytest.mark.parametrize(
    "job_id",
    [
        15514059,
        "15514059",
    ],
)
async def test_get_slurm_batch_timeout(job_id: int | str) -> None:
    """Verify that a SLURM batch that times out is considered terminal"""
    sacct_output = textwrap.dedent("""\
        15514059        001_1-wee+ 2026-03-05T14:43:39 2026-03-05T14:44:05 2026-03-05T14:44:07    TIMEOUT
        15514059.ba+         batch 2026-03-05T14:44:05 2026-03-05T14:44:05 2026-03-05T14:44:07  CANCELLED
        15514059.ex+        extern 2026-03-05T14:45:05 2026-03-05T14:44:05 2026-03-05T14:44:08  COMPLETED
        15514059.0            roms 2026-03-05T14:46:05 2026-03-05T14:44:05 2026-03-05T14:44:08  COMPLETED
        """)

    exp_num_steps = 3
    exp_num_jobs = 1

    with patch("cstar.execution.scheduler_job._run_cmd", return_value=sacct_output):
        result = await get_slurm_batch(job_id)

    step_ids = {x.step_id for x in result}
    assert len(step_ids) == exp_num_steps

    # confirm each step correctly parses it's job ID from the step ID
    job_ids = {x.job_id for x in result}
    assert len(job_ids) == exp_num_jobs

    assert result.job_id == str(job_id)
    assert result.status == ExecutionStatus.TIMEOUT
    assert ExecutionStatus.is_terminal(result.status)


@pytest.mark.asyncio
async def test_get_slurm_batches() -> None:
    """Verify multiple steps are parsed correctly from sacct std output with
    both a string and integer job-id.
    """
    job_id_1, job_id_2 = 15514059, 15527988
    sacct_output = textwrap.dedent("""\
        15514059         FAILED 2026-03-05T14:43:39 2026-03-05T14:44:05 2026-03-05T14:44:07 001_1-wee+
        15514059.ba+     FAILED 2026-03-05T14:44:05 2026-03-05T14:44:05 2026-03-05T14:44:07      batch
        15514059.ex+  COMPLETED 2026-03-05T14:44:05 2026-03-05T14:44:05 2026-03-05T14:44:08     extern
        15527988      COMPLETED 2026-03-06T15:03:24 2026-03-06T15:04:46 2026-03-06T15:05:09 cstar_wor+
        15527988.ba+  COMPLETED 2026-03-06T15:04:46 2026-03-06T15:04:46 2026-03-06T15:05:09      batch
        15527988.ex+  COMPLETED 2026-03-06T15:04:46 2026-03-06T15:04:46 2026-03-06T15:05:09     extern
        15527988.0    COMPLETED 2026-03-06T15:04:48 2026-03-06T15:04:48 2026-03-06T15:05:09       roms
        """)

    with patch("cstar.execution.scheduler_job._run_cmd", return_value=sacct_output):
        result = await get_slurm_batches((job_id_1, job_id_2))

    assert str(job_id_1) in result
    assert str(job_id_2) in result

    job_id = str(job_id_1)
    batch = result[job_id]
    # confirm the "job record" is not in the steps
    assert len(list(batch.steps)) == 2

    job_id = str(job_id_2)
    batch = result[job_id]
    # confirm the "job record" is not in the steps
    assert len(list(batch.steps)) == 3


@pytest.mark.parametrize(
    ("exp_status", "raw_status"),
    [
        (ExecutionStatus.PENDING, "PENDING"),
        (ExecutionStatus.RUNNING, "RUNNING"),
        (ExecutionStatus.COMPLETED, "COMPLETED"),
        (ExecutionStatus.CANCELLED, "CANCELLED"),
        (ExecutionStatus.FAILED, "FAILED"),
        (ExecutionStatus.TIMEOUT, "TIMEOUT"),
        (ExecutionStatus.FAILED, "OUT_OF_MEMORY"),
        (ExecutionStatus.FAILED, "NODE_FAIL"),
        (ExecutionStatus.FAILED, "BOOT_FAIL"),
        (ExecutionStatus.CANCELLED, "PREEMPTED"),
        (ExecutionStatus.TIMEOUT, "DEADLINE"),
        (ExecutionStatus.PENDING, "REQUEUED"),
        (ExecutionStatus.HELD, "SUSPENDED"),
        (ExecutionStatus.RUNNING, "RESIZING"),
    ],
)
def test_get_slurm_batch_sync(exp_status: ExecutionStatus, raw_status: str) -> None:
    """Verify all known slurm statuses are mapped to an ExecutionStatus and the batch status
    is correctly set after retrieving sacct output.

    Parameters
    ----------
    job_id : str | int
        Parameterized job ID to verify correct handling of [int|str] Union type
    """
    sacct_output = textwrap.dedent(f"""\
        15514059        001_1-wee+ 2026-03-05T14:43:39 2026-03-05T14:44:05 2026-03-05T14:44:07  {raw_status}
        15514059.ba+         batch 2026-03-05T14:44:05 2026-03-05T14:44:05 2026-03-05T14:44:07  FAILED
        15514059.ex+        extern 2026-03-05T14:45:05 2026-03-05T14:44:05 2026-03-05T14:44:08  CANCELLED
        15514059.0            roms 2026-03-05T14:46:05 2026-03-05T14:44:05 2026-03-05T14:44:08  COMPLETED
        """)

    job_id = "15514059"

    with patch("cstar.execution.scheduler_job._run_cmd", return_value=sacct_output):
        result = get_slurm_batch_sync(job_id)

    # confirm each step correctly parses it's job ID and status from the step ID,
    assert result.job_id == str(job_id)
    assert result.status == exp_status


def test_get_slurm_batch_sync_no_steps() -> None:
    """Verify retrieving a batch does not blow up if no steps are located.

    This is possible when the query occurs too quickly after a job is submitted.
    """
    sacct_output = ""
    job_id = 15514059

    with patch("cstar.execution.scheduler_job._run_cmd", return_value=sacct_output):
        result = get_slurm_batch_sync(job_id)

    # confirm that job_id and steps are accessible (but empty/null)
    assert result.job_id is None
    assert not result.steps

    # confirm that status is reported as unsubmitted
    assert result.status == ExecutionStatus.UNSUBMITTED


def test_get_slurm_batch_sync_unknown_status() -> None:
    """Verify a batch with a state `sacct_status_map` does not list reads as
    `UNKNOWN`: the scheduler did not say, so no mapping can raise.
    """
    sacct_output = "15514059        001_1-wee+ 2026-03-05T14:43:39 2026-03-05T14:44:05 2026-03-05T14:44:07  unknown-raw-status"
    job_id = 15514059

    with patch("cstar.execution.scheduler_job._run_cmd", return_value=sacct_output):
        result = get_slurm_batch_sync(job_id)

    assert result.status == ExecutionStatus.UNKNOWN


def _squeue_ran(returncode: int, stdout: str = "", stderr: str = "") -> MagicMock:
    """Build a stand-in for the `subprocess.run` result of a `squeue` call."""
    return MagicMock(returncode=returncode, stdout=stdout, stderr=stderr)


# The squeue outputs below were captured on Anvil, Slurm 26.05.
@pytest.mark.parametrize(
    ("ids", "stdout", "stderr", "returncode", "expected"),
    [
        pytest.param(
            ["22801806"],
            "22801806 PENDING\n",
            "",
            0,
            "22801806 PENDING\n",
            id="pending",
        ),
        pytest.param(
            ["22801806"],
            "22801806 COMPLETED\n",
            "",
            0,
            "22801806 COMPLETED\n",
            id="ended-within-minjobage",
        ),
        pytest.param(
            ["22599158"],
            "",
            "slurm_load_jobs error: Invalid job id specified\n",
            1,
            "",
            id="one-unknown-id",
        ),
        pytest.param(["22599158", "22775195"], "", "", 0, "", id="unknown-ids"),
        pytest.param(
            ["22599158", "22801806"],
            "22801806 COMPLETED\n",
            "",
            0,
            "22801806 COMPLETED\n",
            id="mixed",
        ),
    ],
)
def test_run_squeue_reads_what_slurm_prints(
    ids: list[str], stdout: str, stderr: str, returncode: int, expected: str
) -> None:
    """Verify `squeue` is asked about the ids for jobs in every state, and its
    listing is returned: nothing for unknown ids, a lone unknown id's error
    included.
    """
    # `run_squeue` is the real function; the autouse stand-in replaced the module's
    with patch(
        "subprocess.run", return_value=_squeue_ran(returncode, stdout, stderr)
    ) as run:
        assert run_squeue(ids) == expected

    assert run.call_args.args[0] == (
        f"squeue -h -r -t all -j {','.join(ids)} -o '%i %T'"
    )
    assert run.call_args.kwargs["shell"] is True


# captured on Anvil, Slurm 26.05, 2026-12-17, for the purged array task 22832356_1
@pytest.mark.parametrize(
    ("ids", "stderr", "returncode"),
    [
        pytest.param(
            ["22832356_1"],
            "slurm_load_jobs error: Invalid job id specified\n",
            1,
            id="one-purged-task",
        ),
        pytest.param(["22832356_1", "22832356_2"], "", 0, id="purged-tasks"),
        pytest.param(["22832356_1", "99999999"], "", 0, id="purged-task-and-unknown"),
    ],
)
def test_run_squeue_reads_nothing_for_unknown_array_tasks(
    ids: list[str], stderr: str, returncode: int
) -> None:
    """Verify array task ids are queried as given, and tasks the controller no
    longer holds list nothing.
    """
    with patch(
        "subprocess.run", return_value=_squeue_ran(returncode, "", stderr)
    ) as run:
        assert run_squeue(ids) == ""

    assert run.call_args.args[0] == (
        f"squeue -h -r -t all -j {','.join(ids)} -o '%i %T'"
    )


def test_run_squeue_without_ids_runs_nothing() -> None:
    """Verify no ids, no `squeue` command, and nothing listed."""
    with patch("subprocess.run") as run:
        assert run_squeue([]) == ""

    run.assert_not_called()


def test_run_squeue_drops_a_step_suffix_from_an_id() -> None:
    """Verify an id given as an int or with a `.batch` suffix is queried by its
    job id.
    """
    with patch("subprocess.run", return_value=_squeue_ran(0)) as run:
        run_squeue(["101", 102, "103.batch"])

    assert "-j 101,102,103 " in run.call_args.args[0]


def test_run_squeue_raises_for_any_other_failure() -> None:
    """Verify a failure other than an unknown id raises, naming the command, the
    return code and the error.
    """
    stderr = "slurm_load_jobs error: Socket timed out on send/recv operation"

    with (
        patch("subprocess.run", return_value=_squeue_ran(1, "", stderr)),
        pytest.raises(
            RuntimeError, match=r"(?s)squeue.*Return Code: `1`.*Socket timed out"
        ),
    ):
        run_squeue(["101"])


def test_get_squeue_states_sync_maps_each_listed_state() -> None:
    """Verify each listed job is mapped through `sacct_status_map`: a job in
    `COMPLETING` is ending, a state the map lacks is `UNKNOWN`, and blank lines are
    ignored.
    """
    listing = "101 PENDING\n\n102 COMPLETING\n103 CONFIGURING\n104 STAGE_OUT\n"

    with patch("cstar.execution.scheduler_job._run_squeue", return_value=listing):
        states = get_squeue_states_sync(["101", "102", "103", "104"])

    assert states == {
        "101": ExecutionStatus.PENDING,
        "102": ExecutionStatus.ENDING,
        "103": ExecutionStatus.RUNNING,
        "104": ExecutionStatus.UNKNOWN,
    }


def test_run_squeue_raises_for_an_unknown_id_error_on_a_list() -> None:
    """Verify the unknown-id error is read as "none listed" only for a single id:
    for a list, `squeue` prints the jobs it knows and exits 0, so an error there
    is a failure.
    """
    stderr = "slurm_load_jobs error: Invalid job id specified\n"

    with (
        patch("subprocess.run", return_value=_squeue_ran(1, "", stderr)),
        pytest.raises(RuntimeError, match="Invalid job id specified"),
    ):
        run_squeue(["22599158", "22801806"])


# captured on Anvil, Slurm 26.05: a list of unknown ids prints nothing, rc 0; a
# mixed list prints the job it knows
@pytest.mark.parametrize(
    ("stdout", "expected"),
    [
        pytest.param("", {}, id="unknown-ids"),
        pytest.param(
            "22801806 COMPLETED\n",
            {"22801806": ExecutionStatus.COMPLETED},
            id="mixed",
        ),
    ],
)
async def test_get_squeue_states_reads_what_squeue_lists(
    stdout: str, expected: dict[str, ExecutionStatus]
) -> None:
    """Verify the async form, driving the real `_run_squeue`, maps the jobs `squeue`
    lists and nothing else.
    """
    with (
        patch("cstar.execution.scheduler_job._run_squeue", run_squeue),
        patch("subprocess.run", return_value=_squeue_ran(0, stdout)),
    ):
        assert await get_squeue_states(["22599158", "22801806"]) == expected


def test_get_squeue_nice_reads_the_nice_value_of_each_task() -> None:
    """Verify the nice values are read with `%y`, by job id, and a job the
    controller does not list is absent.
    """
    with (
        patch("cstar.execution.scheduler_job._run_squeue", wraps=run_squeue),
        patch(
            "subprocess.run",
            return_value=_squeue_ran(0, "22832356_2 10000\n22832356_3 0\n"),
        ) as run,
    ):
        nice = get_squeue_nice_sync(["22832356_2", "22832356_3", "22832356_4"])

    assert nice == {"22832356_2": 10000, "22832356_3": 0}
    assert run.call_args.args[0] == (
        "squeue -h -r -t all -j 22832356_2,22832356_3,22832356_4 -o '%i %y'"
    )


def test_get_squeue_nice_reads_nothing_for_a_purged_task() -> None:
    """Verify the unknown-id handling of `_run_squeue` carries over."""
    stderr = "slurm_load_jobs error: Invalid job id specified\n"
    with (
        patch("cstar.execution.scheduler_job._run_squeue", wraps=run_squeue),
        patch("subprocess.run", return_value=_squeue_ran(1, "", stderr)),
    ):
        assert get_squeue_nice_sync(["22832356_1"]) == {}


def test_get_squeue_nice_raises_when_squeue_fails() -> None:
    """Verify a failed `squeue` raises, so the caller can drop the note."""
    with (
        patch("cstar.execution.scheduler_job._run_squeue", wraps=run_squeue),
        patch("subprocess.run", return_value=_squeue_ran(1, "", "Socket timed out")),
        pytest.raises(RuntimeError, match="Socket timed out"),
    ):
        get_squeue_nice_sync(["1", "2"])


@patch("cstar.system.manager.CStarSystemManager.scheduler", new_callable=PropertyMock)
@patch(
    "cstar.system.scheduler.PBSScheduler.global_max_cpus_per_node",
    new_callable=PropertyMock,
)
def test_create_pbs_job_refuses_a_job_array(mock_global_max_cpus, mock_scheduler):
    """Verify only SLURM takes `array`; PBS refuses it rather than dropping it."""
    mock_global_max_cpus.return_value = 128
    mock_scheduler.return_value = PBSScheduler(
        queues=[PBSQueue(name="test_queue", max_walltime="02:00:00")],
        primary_queue_name="test_queue",
    )

    with pytest.raises(TypeError, match="job array can only be submitted to SLURM"):
        create_scheduler_job(
            commands="echo Hello, World",
            cpus=8,
            account_key="pbs_account",
            walltime="02:00:00",
            nodes=1,
            cpus_per_node=8,
            queue_name="test_queue",
            array="1-2%1",
        )


def test_resolve_queue_name_refuses_a_gpu_job_without_gpu_nodes() -> None:
    """Verify a GPU job on a system with no GPU nodes is an error, not the
    primary queue.
    """
    scheduler = SlurmScheduler(
        queues=[SlurmQOS(name="main", query_name="main")], primary_queue_name="main"
    )

    with pytest.raises(CstarError, match="no GPU nodes registered"):
        resolve_queue_name(scheduler, "", 2)
    assert resolve_queue_name(scheduler, "", 0) == "main"
