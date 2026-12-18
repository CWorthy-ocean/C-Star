import logging
from datetime import timedelta
from unittest.mock import MagicMock, PropertyMock, patch

import pytest

from cstar.base.env import ENV_CSTAR_SLURM_DISABLE_MT, FLAG_OFF, FLAG_ON
from cstar.base.feature import ENV_FF_DEVELOPER_MODE
from cstar.base.utils import utc_now
from cstar.execution.scheduler_job import ExecutionStatus, SlurmBatch, SlurmJob
from cstar.system.scheduler import Queue, SlurmPartition, SlurmQOS, SlurmScheduler
from cstar.system.toolchain import GpuNodes

SCHEDULER_JOB = "cstar.execution.scheduler_job"
"""The module `SlurmJob.status` looks `squeue` and `sacct` up in."""


class TestSlurmJob:
    """Tests for the `SlurmJob` class.

    These tests cover the functionality of the `SlurmJob` class, including job script
    generation, submission, cancellation, status retrieval, and script saving.

    Tests
    -----
    test_script_task_distribution_not_required
        Verifies the job script is correctly generated when the system does not explicitly require
        the user to specify requested nodes and cpus
    test_script_task_distribution_required
        Verifies the job script is correctly generated when the system explicitly requires
        the user to specify requested nodes and cpus
    test_submit
        Ensures that the job is properly submitted and the job ID is extracted.
    test_submit_raises
        Confirms that a `RuntimeError` is raised for invalid submission scenarios.
    test_cancel
        Tests that the `cancel` method works correctly, raising an exception if cancellation fails.
    test_save_script
        Ensures that the job script is saved to the specified path and matches the expected content.
    test_status
        Verifies the status retrieval logic for various job states and scenarios.
    """

    def setup_method(self, method):
        """Sets up the common parameters and objects needed for tests in `TestSlurmJob`.

        This method initializes a mocked SLURM queue and scheduler, along with a set of
        common job parameters and mock environment variables, to be used across multiple tests.

        Parameters
        ----------
        method : Callable
            The test method being executed. This parameter is part of the pytest
            `setup_method` signature but is not used in this setup.

        Attributes
        ----------
        - mock_qos: A mocked `SlurmQOS` object with a maximum walltime of "02:00:00".
        - mock_partition: A mocked `SlurmPartition` object with a maximum walltime of "02:00:00".
        - scheduler: A `SlurmScheduler` object initialized with the mocked queue and
          task distribution set to `False`.
        - common_job_params: A dictionary containing common job parameters, such as
          `scheduler`, `commands`, `account_key`, `cpus`, `walltime`, and more.
        - mock_env_vars: A dictionary simulating environment variables.
        """
        # Create a SlurmQOS and patch its max_walltime property
        self.mock_qos = SlurmQOS(name="test_queue", query_name="test_queue")
        self.mock_partition = SlurmPartition(name="test_queue")
        self.patch_qos_properties = patch.object(
            type(self.mock_qos),
            "max_walltime",
            new_callable=PropertyMock,
            return_value="02:00:00",
        )
        self.mock_max_qos_walltime = self.patch_qos_properties.start()

        self.patch_partition_properties = patch.object(
            type(self.mock_partition),
            "max_walltime",
            new_callable=PropertyMock,
            return_value="02:00:00",
        )
        self.mock_max_partition_walltime = self.patch_partition_properties.start()

        # Create the SlurmScheduler with the patched queue
        self.scheduler = SlurmScheduler(
            queues=[self.mock_qos],
            primary_queue_name="test_queue",
            other_scheduler_directives={"-mock_directive": "mock_value"},
            requires_task_distribution=False,
            max_cpus_per_node=64,
        )

        # Define common job parameters
        self.common_job_params = {
            "scheduler": self.scheduler,
            "commands": "echo Hello, World",
            "account_key": "test_account",
            "cpus": 4,
            "walltime": "01:00:00",
            "job_name": "test_job",
            "output_file": "/test/output.log",
            "queue_name": "test_queue",
        }

        self.mock_env_vars = {
            "MPIHOME": "/mock/mpi",
            "NETCDFHOME": "/mock/netcdf",
            "LD_LIBRARY_PATH": "/mock/lib",
        }

    def teardown_method(self, method):
        self.patch_qos_properties.stop()  # Stop the patch_queue_properties to restore the original behavior
        self.patch_partition_properties.stop()

    def test_script_task_distribution_not_required(self):
        """Verifies that the correct script is generated when the node x cpu breakdown
        is not required.

        The node count is still pinned (derived from the system's CPUs per node) so
        that jobs which fit on a single node are not scattered across several.
        """
        # Initialize the job
        job = SlurmJob(
            **self.common_job_params,
        )

        required_content = {
            "#!/bin/bash",
            "#SBATCH --job-name=test_job",
            "#SBATCH --output=/test/output.log",
            "#SBATCH --qos=test_queue",
            "#SBATCH --nodes=1",
            "#SBATCH --ntasks=4",
            "#SBATCH --account=test_account",
            "#SBATCH --export=ALL",
            "#SBATCH --mail-type=ALL",
            "#SBATCH --time=01:00:00",
            "#SBATCH -mock_directive mock_value",
            "set -e",
            "ulimit -s unlimited",
            "echo Hello, World",
        }
        actual_content = set(job.script.strip().split("\n"))
        missing_content = ", ".join(list(required_content.difference(actual_content)))

        assert not missing_content, (
            f"The SBATCH script is missing required content: {missing_content}"
        )
        assert "#SBATCH --ntasks-per-node" not in job.script

    @pytest.mark.parametrize(
        ("value", "expected"), [(FLAG_ON, True), (FLAG_OFF, False), (None, False)]
    )
    def test_script_multithread_hint(
        self,
        value: str | None,
        expected: bool,
        monkeypatch: pytest.MonkeyPatch,
    ) -> None:
        """Verifies `CSTAR_SLURM_DISABLE_MT=1` adds `--hint=nomultithread`, and that
        developer mode no longer does.
        """
        monkeypatch.setenv(ENV_FF_DEVELOPER_MODE, FLAG_ON)
        if value is None:
            monkeypatch.delenv(ENV_CSTAR_SLURM_DISABLE_MT, raising=False)
        else:
            monkeypatch.setenv(ENV_CSTAR_SLURM_DISABLE_MT, value)

        job = SlurmJob(**self.common_job_params)

        assert ("#SBATCH --hint=nomultithread" in job.script) is expected

    def test_script_of_an_array_job(self):
        """Verifies an array job adds `--array`, `--requeue` and `--open-mode=append`
        and passes `%A_%a` in its output file through; a plain job has none of them.
        """
        job = SlurmJob(
            **self.common_job_params | {"output_file": "/run/logs/array-%A_%a.out"}
        )
        plain = job.script
        job.array = "2-3%1"
        lines = job.script.split("\n")

        assert "#SBATCH --array=2-3%1" in lines
        assert "#SBATCH --requeue" in lines
        assert "#SBATCH --open-mode=append" in lines
        assert "#SBATCH --output=/run/logs/array-%A_%a.out" in lines
        assert "--array" not in plain
        assert "--requeue" not in plain
        assert "--open-mode" not in plain
        # nothing else changes
        assert [
            line
            for line in lines
            if line
            not in {
                "#SBATCH --array=2-3%1",
                "#SBATCH --requeue",
                "#SBATCH --open-mode=append",
            }
        ] == plain.split("\n")

    def test_script_task_distribution_not_required_with_cpus_per_node(self):
        """Verifies that a user-supplied `cpus_per_node` acts as the per-node capacity
        when the node x cpu breakdown is not required.

        This lets a user target a heterogeneous partition's larger node types: the
        node count is derived from their value instead of the queue's smallest node,
        and a matching per-node task ceiling is emitted.
        """
        params = self.common_job_params | {"cpus": 96, "cpus_per_node": 96}
        job = SlurmJob(**params)

        required_content = {
            "#SBATCH --nodes=1",
            "#SBATCH --ntasks-per-node=96",
            "#SBATCH --ntasks=96",
        }
        actual_content = set(job.script.strip().split("\n"))
        missing_content = ", ".join(list(required_content.difference(actual_content)))

        assert not missing_content, (
            f"The SBATCH script is missing required content: {missing_content}"
        )

    def test_script_single_node_clamps_to_queue_capacity(self):
        """A `single_node` job that asks for more CPUs than the queue's nodes have
        is pinned to one node with its request clamped to that capacity.
        """
        with patch.object(
            type(self.mock_partition),
            "max_cpus_per_node",
            new_callable=PropertyMock,
            return_value=8,
        ):
            self.scheduler.queues = [self.mock_partition]
            job = SlurmJob(**self.common_job_params | {"cpus": 16, "single_node": True})

        required_content = {
            "#SBATCH --nodes=1",
            "#SBATCH --ntasks-per-node=8",
            "#SBATCH --ntasks=8",
        }
        actual_content = set(job.script.strip().split("\n"))
        missing_content = ", ".join(list(required_content.difference(actual_content)))

        assert not missing_content, (
            f"The SBATCH script is missing required content: {missing_content}"
        )
        assert "#SBATCH --ntasks=16" not in job.script

    def test_script_task_distribution_not_required_queue_capacity(self):
        """Verifies the node count is derived from the queue's own CPUs per node when
        available, in preference to the scheduler-wide value.
        """
        with patch.object(
            type(self.mock_partition),
            "max_cpus_per_node",
            new_callable=PropertyMock,
            return_value=8,
        ):
            self.scheduler.queues = [self.mock_partition]
            job = SlurmJob(**self.common_job_params | {"cpus": 16})

        # queue capacity (8) wins over the scheduler-wide 64
        assert job.nodes == 2
        assert "#SBATCH --nodes=2" in job.script
        assert "#SBATCH --ntasks=16" in job.script

    def _gpu_scheduler(
        self,
        queues: list[Queue],
        gpu: GpuNodes | None = None,
    ) -> SlurmScheduler:
        """A scheduler with CPU nodes (`-C cpu`) and, by default, 4-GPU nodes
        (`-C gpu`).
        """
        return SlurmScheduler(
            queues=queues,
            primary_queue_name=queues[0].name,
            other_scheduler_directives={"-C": "cpu"},
            requires_task_distribution=False,
            max_cpus_per_node=64,
            gpu=gpu or GpuNodes(4, "regular", {"-C": "gpu", "--gpu-bind": "none"}, 64),
        )

    def test_script_gpu_job_on_qos_scheduler(self):
        """A GPU job replaces the task distribution with a uniform per-node layout
        and takes the system's GPU directives in place of its CPU ones.
        """
        scheduler = self._gpu_scheduler(
            [SlurmQOS(name="regular", query_name="regular")]
        )
        job = SlurmJob(
            **self.common_job_params
            | {"scheduler": scheduler, "queue_name": "", "cpus": 6, "gpus": 1}
        )

        assert job.script.split("\n") == [
            "#!/bin/bash",
            "#SBATCH --job-name=test_job",
            "#SBATCH --output=/test/output.log",
            "#SBATCH --qos=regular",
            "#SBATCH --nodes=1",
            "#SBATCH --ntasks-per-node=6",
            "#SBATCH --ntasks=6",
            "#SBATCH --gpus-per-node=1",
            "#SBATCH --account=test_account",
            "#SBATCH --export=ALL",
            "#SBATCH --mail-type=ALL",
            "#SBATCH --time=01:00:00",
            "#SBATCH -C gpu",
            "#SBATCH --gpu-bind none",
            "",
            "set -e",
            "ulimit -s unlimited",
            "echo Hello, World",
        ]
        assert "-C cpu" not in job.script

    def test_script_gpu_job_requests_only_its_gpus_per_node(self):
        """Two GPUs on a 4-GPU node request two, not the node's four."""
        scheduler = self._gpu_scheduler(
            [SlurmQOS(name="regular", query_name="regular")]
        )
        job = SlurmJob(
            **self.common_job_params
            | {"scheduler": scheduler, "queue_name": "", "cpus": 2, "gpus": 2}
        )

        lines = job.script.split("\n")
        assert "#SBATCH --gpus-per-node=2" in lines
        assert "#SBATCH --ntasks-per-node=2" in lines

    def test_script_gpu_job_without_gres_omits_gpus_per_node(self):
        """Where the GPU nodes are reached by partition alone, the layout stays
        and no `--gpus-per-node` is written.
        """
        scheduler = self._gpu_scheduler(
            [SlurmQOS(name="regular", query_name="regular")],
            gpu=GpuNodes(4, "regular", {}, 64, request_gpus=False),
        )
        job = SlurmJob(
            **self.common_job_params
            | {"scheduler": scheduler, "queue_name": "", "cpus": 8, "gpus": 8}
        )

        lines = job.script.split("\n")
        assert not any("--gpus-per-node" in line for line in lines)
        assert "#SBATCH --nodes=2" in lines
        assert "#SBATCH --ntasks-per-node=4" in lines

    @pytest.mark.parametrize(
        ("upper_case", "expected"), [(True, "TG-ABC123"), (False, "tg-abc123")]
    )
    def test_script_writes_the_account_the_scheduler_wants(
        self, upper_case: bool, expected: str
    ):
        """An upper-case site gets `TG-ABC123` from `tg-abc123`; others are
        unchanged.
        """
        queues: list[Queue] = [SlurmQOS(name="regular", query_name="regular")]
        scheduler = SlurmScheduler(
            queues=queues,
            primary_queue_name="regular",
            requires_task_distribution=False,
            max_cpus_per_node=64,
            upper_case_account=upper_case,
        )
        job = SlurmJob(
            **self.common_job_params
            | {"scheduler": scheduler, "queue_name": "", "account_key": "tg-abc123"}
        )

        assert f"#SBATCH --account={expected}" in job.script.split("\n")
        assert job.account_key == "tg-abc123"

    def test_script_gpu_job_spans_nodes_uniformly(self):
        """Eight GPUs on 4-GPU nodes take two nodes, with the same tasks and GPUs
        on each.
        """
        scheduler = self._gpu_scheduler(
            [SlurmQOS(name="regular", query_name="regular")]
        )
        job = SlurmJob(
            **self.common_job_params
            | {"scheduler": scheduler, "queue_name": "", "cpus": 8, "gpus": 8}
        )

        lines = job.script.split("\n")
        assert "#SBATCH --nodes=2" in lines
        assert "#SBATCH --ntasks-per-node=4" in lines
        assert "#SBATCH --ntasks=8" in lines
        assert "#SBATCH --gpus-per-node=4" in lines

    def test_script_gpu_job_rejects_uneven_tasks(self):
        """Tasks that do not divide over the nodes are refused on SLURM too."""
        scheduler = self._gpu_scheduler(
            [SlurmQOS(name="regular", query_name="regular")]
        )
        with pytest.raises(ValueError, match="5 tasks cannot be spread evenly"):
            SlurmJob(
                **self.common_job_params
                | {
                    "scheduler": scheduler,
                    "queue_name": "",
                    "cpus": 5,
                    "gpus": 4,
                    "nodes": 2,
                }
            )

    def test_script_gpu_job_uses_system_gpu_partition(self):
        """On a partition scheduler an unset queue becomes the GPU queue the
        system registers, and an explicit queue wins.
        """
        scheduler = self._gpu_scheduler(
            [
                self.mock_partition,
                SlurmPartition(name="gpu"),
                SlurmPartition(name="gpu-debug"),
            ],
            gpu=GpuNodes(4, "gpu", {"--gpu-bind": "none"}, 128),  # as Anvil has it
        )

        params = self.common_job_params | {
            "scheduler": scheduler,
            "queue_name": "",
            "cpus": 4,
            "gpus": 4,
        }
        default = SlurmJob(**params)
        explicit = SlurmJob(**params | {"queue_name": "gpu-debug"})

        assert "#SBATCH --partition=gpu" in default.script.split("\n")
        assert "#SBATCH --partition=gpu-debug" in explicit.script.split("\n")
        assert "#SBATCH --gpu-bind none" in default.script
        assert "#SBATCH -C" not in default.script

    @pytest.mark.filterwarnings(
        r"ignore:.* Attempting to create scheduler job.*:UserWarning"
    )
    @patch(
        "cstar.system.scheduler.SlurmScheduler.global_max_cpus_per_node",
        new_callable=PropertyMock,
    )
    def test_script_task_distribution_required(
        self,
        mock_global_max_cpus,
    ):
        """Verifies the job script is correctly generated when the nodes x cpu
        distribution is required by the system.

        This test ensures that the `SlurmJob.script` property includes the appropriate SLURM
        directives for a job where task distribution is required by the scheduler. It validates
        that nodes and tasks-per-node directives are correctly calculated and included.

        Mocks
        -----
        SlurmScheduler.global_max_cpus_per_node
            Mocked to return the system's maximum CPUs per node (64).

        Asserts
        -------
        - That the generated job script matches a pre-specified expected script
        """
        mock_global_max_cpus.return_value = 64

        params = self.common_job_params
        new_scheduler = self.scheduler
        new_scheduler.queues = [
            self.mock_partition,
        ]
        new_scheduler.requires_task_distribution = True
        params.update({"scheduler": new_scheduler})

        # Initialize the job
        job = SlurmJob(
            **params,
        )

        required_content = {
            "#!/bin/bash",
            "#SBATCH --job-name=test_job",
            "#SBATCH --output=/test/output.log",
            "#SBATCH --partition=test_queue",
            "#SBATCH --nodes=1",
            "#SBATCH --ntasks-per-node=4",
            "#SBATCH --account=test_account",
            "#SBATCH --export=ALL",
            "#SBATCH --mail-type=ALL",
            "#SBATCH --time=01:00:00",
            "#SBATCH -mock_directive mock_value",
            "set -e",
            "ulimit -s unlimited",
            "echo Hello, World",
        }
        actual_content = set(job.script.strip().split("\n"))
        missing_content = ", ".join(list(required_content.difference(actual_content)))

        assert not missing_content, (
            f"The SBATCH script is missing required content: {missing_content}"
        )

    @patch(
        "cstar.system.manager.CStarSystemManager.environment", new_callable=PropertyMock
    )
    @patch.dict(
        "os.environ",
        {
            "SLURM_JOB_ID": "123",
            "SLURM_NODELIST": "mock_node",
            # submitted from inside an array task: a C-Star job must not inherit
            # these, or `slurm_job_id` would record the outer task's id
            "SLURM_ARRAY_JOB_ID": "777",
            "SLURM_ARRAY_TASK_ID": "3",
            "SLURM_ARRAY_TASK_MAX": "10",
            "SOME_ENV_VAR": "value",
        },
        clear=True,
    )
    @patch("subprocess.run")
    def test_submit(self, mock_subprocess, mock_environment, tmp_path):
        """Ensures that the `submit` method properly submits a SLURM job and sets the
        job ID.

        This test validates that the `SlurmJob.submit` method:
        - Saves the job script to the specified path.
        - Executes the `sbatch` command to submit the job.
        - Extracts and sets the job ID from the `sbatch` output.

        Mocks
        -----
        subprocess.run
            Mocked to simulate the `sbatch` command's execution and output.
        CStarSystemManager.environment
            Mocked to provide environment variables and Lmod settings.
        os.environ
            Mocked to include specific SLURM-related environment variables.

        Asserts
        -------
        - That the job script file is created and its content matches the expected script.
        - That the `sbatch` command is executed with the correct arguments.
        - That the job ID is correctly extracted and assigned.
        """
        # Mock environment
        mock_environment.return_value.environment_variables = self.mock_env_vars
        mock_environment.return_value.uses_lmod = False

        # Create temporary directory for the job script
        script_path = tmp_path / "test_job.sh"
        run_path = tmp_path

        # Mock the subprocess.run behavior for sbatch
        mock_subprocess.return_value = MagicMock(
            returncode=0, stdout="Submitted batch job 12345\n", stderr=""
        )

        # Initialize the job
        job = SlurmJob(
            **self.common_job_params,
            script_path=script_path,
            run_path=run_path,
        )

        job.submit()

        # Check that the script file is saved and matches job.script
        assert script_path.exists()
        with script_path.open() as f:
            script_content = f.read()
        assert script_content.strip() == job.script.strip(), (
            f"Script content mismatch!\nExpected:\n{job.script}\nGot:\n{script_content}"
        )

        # Hardcoded expected environment (excluding SLURM_ variables)
        expected_env = {"SOME_ENV_VAR": "value"}

        # Check that sbatch was called correctly
        mock_subprocess.assert_called_once_with(
            f"sbatch {script_path}",
            shell=True,
            cwd=run_path,
            env=expected_env,
            capture_output=True,
            text=True,
        )

        # Check that the job ID was set
        assert job.id == 12345

        # the submission time is recorded: while `squeue` cannot be asked and
        # `sacct` does not list the job yet, it reads as pending
        with (
            patch(
                "cstar.execution.scheduler_job.get_squeue_states_sync",
                side_effect=RuntimeError("Socket timed out"),
            ),
            patch(
                "cstar.execution.scheduler_job.get_slurm_batch_sync",
                return_value=SlurmBatch([]),
            ),
        ):
            assert job.status == ExecutionStatus.PENDING

    @pytest.mark.parametrize(
        "subprocess_stdout, subprocess_returncode, expected_exception_message",
        [
            # Case 1: Non-zero return code from subprocess.run
            (
                "",
                1,
                "Non-zero exit code when submitting job. Return Code: `1`. STDERR:",
            ),
            # Case 2: Missing job ID in subprocess stdout
            (
                "Submitted job without ID",
                0,
                "Failed to parse job ID from sbatch output",
            ),
        ],
    )
    @patch("subprocess.run")
    def test_submit_raises(
        self,
        mock_subprocess,
        tmp_path,
        subprocess_stdout,
        subprocess_returncode,
        expected_exception_message,
    ):
        """Ensures that `submit` raises a `RuntimeError` for invalid `sbatch` responses
        or errors.

        This test validates that the `SlurmJob.submit` method handles errors correctly
        by raising a `RuntimeError` in the following scenarios:
        - The `sbatch` command exits with a non-zero return code.
        - The job ID is missing or malformed in the `sbatch` output.

        The test uses parameterization to evaluate multiple failure scenarios.

        Mocks
        -----
        subprocess.run
            Mocked to simulate various `sbatch` command responses, including failures
            and invalid output.

        Asserts
        -------
        - That a `RuntimeError` is raised with the expected message for each failure scenario.
        """
        # Mock the subprocess.run behavior
        mock_subprocess.return_value = MagicMock(
            returncode=subprocess_returncode,
            stdout=subprocess_stdout,
            stderr="Error" if subprocess_returncode != 0 else "",
        )

        # Create temporary directory for the job script
        script_path = tmp_path / "test_job.sh"
        run_path = tmp_path

        # Initialize the job
        job = SlurmJob(
            **self.common_job_params,
            script_path=script_path,
            run_path=run_path,
        )

        # Assert that the correct exception is raised with the expected message
        with pytest.raises(RuntimeError, match=expected_exception_message):
            job.submit()

    @patch("subprocess.run")
    @patch("cstar.execution.scheduler_job.SlurmJob.status", new_callable=PropertyMock)
    def test_cancel(self, mock_status, mock_subprocess, tmp_path, log: logging.Logger):
        """Verifies that the `cancel` method cancels a SLURM job and raises an exception
        if it fails.

        This test ensures that the `SlurmJob.cancel` method:
        - Executes the `scancel` command with the correct job ID and parameters.
        - Successfully cancels the job when `scancel` returns a zero exit code.
        - Raises a `RuntimeError` when `scancel` fails (non-zero exit code).

        Mocks
        -----
        subprocess.run
            Mocked to simulate the `scancel` command, including both successful and
            failed executions.
        SlurmJob.status
            Mocked to simulate the job status as RUNNING

        Asserts
        -------
        - That `scancel` is called with the correct job ID and working directory.
        - That the job is successfully canceled when `scancel` succeeds.
        - That a `RuntimeError` is raised with an appropriate error message when `scancel` fails.
        """
        # Create a temporary directory for the job run path
        run_path = tmp_path

        # Mock the status to simulate a running job
        mock_status.return_value = ExecutionStatus.RUNNING

        # Mock the subprocess.run behavior for successful cancellation
        mock_subprocess.return_value = MagicMock(returncode=0, stdout="", stderr="")

        # Initialize the job with a set job ID
        job = SlurmJob(
            **self.common_job_params,
            run_path=run_path,
        )
        job._id = 12345  # Manually set the job ID

        # Call cancel
        job.cancel()

        # Log mock call arguments
        log.info(f"Mock call args after success: {mock_subprocess.call_args_list}")

        # Check that scancel was called correctly
        mock_subprocess.assert_called_once_with(
            "scancel 12345",
            shell=True,
            cwd=run_path,
            capture_output=True,
            text=True,
        )

        # Reset the mock for the next scenario
        mock_subprocess.reset_mock()

        # Mock the subprocess.run behavior for failed cancellation
        mock_subprocess.return_value = MagicMock(
            returncode=1, stdout="", stderr="Error: Job not found"
        )

        # Call cancel and expect a RuntimeError
        with pytest.raises(
            RuntimeError, match="Non-zero exit code when cancelling job."
        ):
            job.cancel()

        # Verify that scancel was still called
        mock_subprocess.assert_called_once_with(
            "scancel 12345",
            shell=True,
            cwd=run_path,
            capture_output=True,
            text=True,
        )

    def test_save_script(self, tmp_path):
        """Tests the `save_script` method, creating a temporary job script file and
        checking its content.

        This test validates that the `SlurmJob.save_script` method:
        - Saves the job script to the specified file path.
        - Writes the content of the `script` property to the file.

        Asserts
        -------
        - That the job script file is created at the specified path.
        - That the content of the created file matches the expected script.
        """
        # Define paths for the script file
        script_path = tmp_path / "test_job.sh"

        # Initialize the job
        job = SlurmJob(
            **self.common_job_params,
            script_path=script_path,
        )

        # Call save_script
        job.save_script()

        # Check that the file was created
        assert script_path.exists(), "The script file was not created."

        # Verify the file content matches job.script
        with script_path.open() as f:
            file_content = f.read()

        assert file_content.strip() == job.script.strip(), (
            f"Script content mismatch!\nExpected:\n{job.script}\nGot:\n{file_content}"
        )

    @patch("subprocess.run")
    @pytest.mark.parametrize(
        "job_id, sacct_output, return_code, expected_status, should_raise",
        [
            (None, "", 0, ExecutionStatus.UNSUBMITTED, False),  # Unsubmitted job
            (
                12345,
                "15514059 2026-03-05T14:43:39 2026-03-05T14:44:05 2026-03-05T14:44:07 001_1-wee+ PENDING\n",
                0,
                ExecutionStatus.PENDING,
                False,
            ),  # Pending job
            (
                12345,
                "15514059 2026-03-05T14:43:39 2026-03-05T14:44:05 2026-03-05T14:44:07 001_1-wee+ RUNNING\n",
                0,
                ExecutionStatus.RUNNING,
                False,
            ),  # Running job
            (
                12345,
                "15514059 2026-03-05T14:43:39 2026-03-05T14:44:05 2026-03-05T14:44:07 001_1-wee+ COMPLETED\n",
                0,
                ExecutionStatus.COMPLETED,
                False,
            ),  # Completed job
            (
                12345,
                "15514059 2026-03-05T14:43:39 2026-03-05T14:44:05 2026-03-05T14:44:07 001_1-wee+ CANCELLED\n",
                0,
                ExecutionStatus.CANCELLED,
                False,
            ),  # Cancelled job
            (
                12345,
                "15514059 2026-03-05T14:43:39 2026-03-05T14:44:05 2026-03-05T14:44:07 001_1-wee+ FAILED\n",
                0,
                ExecutionStatus.FAILED,
                False,
            ),  # Failed job
            (12345, "", 1, None, True),  # sacct command failure
        ],
    )
    def test_status(
        self,
        mock_subprocess,
        job_id,
        sacct_output,
        return_code,
        expected_status,
        should_raise,
    ):
        """Verifies the status retrieval logic for a SLURM job using the `sacct`
        command.

        This test ensures that the `SlurmJob.status` property:
        - Retrieves the correct job status from `sacct` output for various job states.
        - Raises an exception when `sacct` fails or produces invalid output.

        The test uses parameterization to evaluate:
        - Valid job states like `PENDING`, `RUNNING`, `COMPLETED`, etc.
        - Error scenarios such as `sacct` command failures.

        Mocks
        -----
        subprocess.run
            Mocked to simulate the `sacct` command, returning various outputs and return codes.

        Asserts
        -------
        - That the job status matches the expected state for valid `sacct` outputs.
        - That a `RuntimeError` is raised when `sacct` fails or returns invalid data.
        """
        # Initialize the job
        job = SlurmJob(**self.common_job_params)

        # Set the job ID if provided
        if job_id is not None:
            job._id = job_id

        # Mock subprocess.run behavior
        mock_subprocess.return_value = MagicMock(
            returncode=return_code,
            stdout=sacct_output,
            stderr="Error: sacct command failed" if return_code != 0 else "",
        )

        # Check the expected outcome
        if should_raise:
            with pytest.raises(
                RuntimeError, match="Failed to retrieve job status using sacct"
            ):
                job.status
        else:
            assert job.status == expected_status, (
                f"Expected status '{expected_status}' but got '{job.status}'"
            )

    def _job(self, *, submitted_at=None) -> SlurmJob:
        """Build a job with id 123, submitted at `submitted_at`."""
        job = SlurmJob(**self.common_job_params)
        job._id = 123
        job._submitted_at = submitted_at
        return job

    def test_squeue_lists_a_queued_job_sacct_does_not_know(self):
        """Verify a job `squeue` lists as pending reads `PENDING` though `sacct`
        lists nothing yet.
        """
        job = self._job()

        with (
            patch(
                f"{SCHEDULER_JOB}.get_squeue_states_sync",
                return_value={"123": ExecutionStatus.PENDING},
            ),
            patch(f"{SCHEDULER_JOB}.get_slurm_batch_sync") as sacct,
        ):
            assert job.status == ExecutionStatus.PENDING

        sacct.assert_not_called()

    @pytest.mark.parametrize(
        ("squeue_fails", "age", "expected"),
        [
            (False, timedelta(0), ExecutionStatus.UNSUBMITTED),
            (True, timedelta(0), ExecutionStatus.PENDING),
            (True, timedelta(hours=2), ExecutionStatus.UNSUBMITTED),
        ],
        ids=["squeue-answered", "squeue-down-in-grace", "squeue-down-past-grace"],
    )
    def test_neither_command_lists_the_job(self, squeue_fails, age, expected):
        """Verify a job neither `squeue` nor `sacct` lists reads `UNSUBMITTED`,
        except that when `squeue` failed it reads `PENDING` inside
        `SLURM_UNKNOWN_JOB_GRACE`.
        """
        job = self._job(submitted_at=utc_now() - age)
        squeue = (
            {"side_effect": RuntimeError("Socket timed out")}
            if squeue_fails
            else {"return_value": {}}
        )

        with (
            patch(f"{SCHEDULER_JOB}.get_squeue_states_sync", **squeue),
            patch(
                f"{SCHEDULER_JOB}.get_slurm_batch_sync",
                return_value=SlurmBatch([]),
            ),
        ):
            assert job.status == expected

    def test_a_failing_squeue_falls_back_to_sacct(self, caplog):
        """Verify a `squeue` that fails is logged and `sacct` answers."""
        job = self._job()
        sacct = MagicMock(status=ExecutionStatus.RUNNING, steps=[object()])

        with (
            caplog.at_level(logging.WARNING),
            patch(
                f"{SCHEDULER_JOB}.get_squeue_states_sync",
                side_effect=RuntimeError("Socket timed out"),
            ),
            patch(f"{SCHEDULER_JOB}.get_slurm_batch_sync", return_value=sacct),
        ):
            assert job.status == ExecutionStatus.RUNNING

        assert "squeue failed" in caplog.text

    def test_a_finished_job_is_not_asked_about_again(self):
        """Verify a job last read as ended returns that status without a query."""
        job = self._job()
        job._final_status = ExecutionStatus.COMPLETED

        with patch(f"{SCHEDULER_JOB}.get_squeue_states_sync") as squeue:
            assert job.status == ExecutionStatus.COMPLETED

        squeue.assert_not_called()

    def test_a_job_read_as_ended_from_squeue_does_not_go_back(self):
        """Verify a job `squeue` reported COMPLETED stays COMPLETED once `squeue`
        forgets it and `sacct` lists nothing yet, inside the grace, and no command
        is run for the later read.
        """
        job = self._job(submitted_at=utc_now())

        with patch(
            f"{SCHEDULER_JOB}.get_squeue_states_sync",
            return_value={"123": ExecutionStatus.COMPLETED},
        ):
            assert job.status == ExecutionStatus.COMPLETED

        with (
            patch(
                f"{SCHEDULER_JOB}.get_squeue_states_sync",
                side_effect=RuntimeError("Socket timed out"),
            ) as squeue,
            patch(
                f"{SCHEDULER_JOB}.get_slurm_batch_sync", return_value=SlurmBatch([])
            ) as sacct,
        ):
            assert job.status == ExecutionStatus.COMPLETED

        squeue.assert_not_called()
        sacct.assert_not_called()
