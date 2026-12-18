import itertools
import json
import logging
import os
import shutil
import signal
import sys
import textwrap
import typing as t
from collections.abc import Generator
from pathlib import Path
from unittest import mock

import pytest

from cstar.applications.core import RunnerRequest, RunnerResult, RunnerState
from cstar.applications.ucla_roms.app import (
    RomsSimulationRunner,
    UclaRomsRunner,
    main,
)
from cstar.applications.ucla_roms.models import UclaRomsBlueprint
from cstar.applications.ucla_roms.transforms import ContinuanceDirective
from cstar.base.exceptions import BlueprintError, CstarError, CstarExpectationFailed
from cstar.entrypoint.config import ServiceConfiguration, get_service_config
from cstar.entrypoint.runner import (
    BlueprintRunner,
    create_parser,
)
from cstar.entrypoint.utils import (
    ARG_BUILD_PINS,
    ARG_CLOBBER,
    ARG_DIRECTIVES_URI_LONG,
    ARG_LOGLEVEL_LONG,
    ARG_LOGLEVEL_SHORT,
    ARG_PRE_RUN,
    ARG_REBUILD_REQUEST,
    ARG_RESUME,
    ARG_URI_LONG,
    ARG_URI_SHORT,
)
from cstar.execution.handler import ExecutionHandler, ExecutionStatus
from cstar.io.build_cache import BuildReuse
from cstar.orchestration.manifest import (
    STEP_PROGRESS_NAME,
    STEP_RECORD_NAME,
    read_step_progress,
)
from cstar.orchestration.orchestration import LiveStep, LiveWorkplan
from cstar.orchestration.serialization import deserialize
from cstar.roms.build_key import recorded_key_digest
from cstar.roms.file_system import RomsFileSystemManager
from cstar.roms.simulation import ROMSSimulation

DEFAULT_LOOP_DELAY = 5
DEFAULT_HEALTH_CHECK_FREQUENCY: int | None = None


@pytest.fixture(scope="module", autouse=True)
def clean_up_logs() -> Generator[None, None, None]:
    """
    UclaRomsRunner sets up a log file during init. I could try to mock it out, but
    it's a bit hard to get at. For now, just clean things up after the module is done.
    """
    yield
    shutil.rmtree("temp_out_dir", ignore_errors=True)


@pytest.fixture
def valid_args() -> dict[str, str]:
    """Fixture to provide valid arguments for the UclaRomsRunner."""
    return {
        ARG_URI_LONG: "blueprint.yaml",
        ARG_LOGLEVEL_LONG: "INFO",
    }


@pytest.fixture
def valid_args_short() -> dict[str, str]:
    """Fixture to provide valid arguments for the UclaRomsRunner."""
    return {
        ARG_URI_SHORT: "blueprint.yaml",
        ARG_LOGLEVEL_SHORT: "INFO",
    }


@pytest.fixture
def sim_runner(
    blueprint_path: Path,
    patch_romssimulation_init_sourcedata,
) -> UclaRomsRunner:
    """Fixture to create a UclaRomsRunner instance.

    Returns
    -------
    UclaRomsRunner
        An initialized instance of UclaRomsRunner, configured via blueprint.
    """
    request = RunnerRequest(
        str(blueprint_path),
        UclaRomsBlueprint,
    )

    service_config = ServiceConfiguration(
        as_service=False,
        loop_delay=0,
        health_check_frequency=0,  # None
        log_level=logging.DEBUG,
        health_check_log_threshold=10,
        name="test_simulation_runner",
    )

    with patch_romssimulation_init_sourcedata(from_worker=True):
        runner = UclaRomsRunner(request, service_config)

    output_dir = runner.simulation.fs_manager.output_dir

    runner.blueprint.working_dir = output_dir
    runner.simulation.directory = output_dir

    return runner


@pytest.fixture
def continuance_directive_path(
    mocked_simulation_outputs: tuple[Path, Path, Path],
) -> Path:
    """Fixture to return a Path pointing to a file containing directive
    configuration that causes the `ContinuanceTransform` to execute.

    Parameters
    ----------
    mocked_simulation_outputs : tuple[Path, Path, Path]
        Used to create the mock run outputs that the directive config file will
        refer to (to locate reset files).

    Returns
    -------
    Path
        The path to the directive configuration file.
    """
    _, step_dir, _ = mocked_simulation_outputs

    directives = textwrap.dedent(
        f"""\
        directives:
            continue-from:
                path: {step_dir}
        """,
    )
    directive_path = step_dir / "test-directives.yaml"
    directive_path.write_text(directives)
    return directive_path


def test_create_parser_happy_path() -> None:
    """Verify that a help argument is present in the parser."""
    parser = create_parser()

    assert ARG_URI_LONG in parser._option_string_actions
    assert ARG_LOGLEVEL_LONG in parser._option_string_actions


def test_create_parser_accepts_resume_flag() -> None:
    """Verify the parser accepts `--resume` as a boolean flag, defaulting to
    `False` when omitted.
    """
    parser = create_parser()

    assert ARG_RESUME in parser._option_string_actions

    parsed_default = parser.parse_args([ARG_URI_LONG, "blueprint.yaml"])
    assert parsed_default.resume is False

    parsed_resume = parser.parse_args([ARG_URI_LONG, "blueprint.yaml", ARG_RESUME])
    assert parsed_resume.resume is True


def test_create_parser_accepts_pre_run_flag() -> None:
    """Verify the parser accepts `--pre-run` as a boolean flag, defaulting to
    `False` when omitted.
    """
    parser = create_parser()

    assert ARG_PRE_RUN in parser._option_string_actions

    parsed_default = parser.parse_args([ARG_URI_LONG, "blueprint.yaml"])
    assert parsed_default.pre_run is False

    parsed_pre_run = parser.parse_args([ARG_URI_LONG, "blueprint.yaml", ARG_PRE_RUN])
    assert parsed_pre_run.pre_run is True


def test_create_parser_accepts_clobber_flag() -> None:
    """Verify the parser accepts `--clobber` as a boolean flag, defaulting to
    `False` when omitted.
    """
    parser = create_parser()

    assert ARG_CLOBBER in parser._option_string_actions

    parsed_default = parser.parse_args([ARG_URI_LONG, "blueprint.yaml"])
    assert parsed_default.clobber is False

    parsed_clobber = parser.parse_args([ARG_URI_LONG, "blueprint.yaml", ARG_CLOBBER])
    assert parsed_clobber.clobber is True


def test_create_parser_accepts_build_pins_option() -> None:
    """Verify the parser reads `--build-pins` as a `Path`, `None` when omitted, and
    keeps it out of `--help`.
    """
    parser = create_parser()

    assert parser.parse_args([ARG_URI_LONG, "blueprint.yaml"]).build_pins is None
    parsed = parser.parse_args([ARG_URI_LONG, "blueprint.yaml", ARG_BUILD_PINS, "/x"])
    assert parsed.build_pins == Path("/x")
    assert ARG_BUILD_PINS not in parser.format_help()


def test_create_parser_accepts_rebuild_request_option() -> None:
    """Verify the parser reads `--rebuild-request` as text, empty when omitted, and
    keeps it out of `--help`.
    """
    parser = create_parser()

    assert parser.parse_args([ARG_URI_LONG, "blueprint.yaml"]).rebuild_request == ""
    parsed = parser.parse_args(
        [ARG_URI_LONG, "blueprint.yaml", ARG_REBUILD_REQUEST, "abc123"]
    )
    assert parsed.rebuild_request == "abc123"
    assert ARG_REBUILD_REQUEST not in parser.format_help()


def test_runner_request_build_pins_defaults_to_none_and_allows_resume() -> None:
    """Verify `build_pins` defaults to `None` and is not exclusive with `resume`."""
    assert RunnerRequest("bp.yaml", UclaRomsBlueprint).build_pins is None
    request = RunnerRequest(
        "bp.yaml", UclaRomsBlueprint, resume=True, build_pins=Path("/x")
    )
    assert request.build_pins == Path("/x")


def test_runner_request_rejects_resume_with_pre_run() -> None:
    """Verify the request itself refuses resume together with pre-run, so the
    argparse entrypoint (which has no CLI-level exclusion) cannot reach a
    runner that would attach and then launch.
    """
    with pytest.raises(ValueError, match="pre_run"):
        RunnerRequest("blueprint.yaml", UclaRomsBlueprint, resume=True, pre_run=True)


@pytest.mark.parametrize(
    ("log_level", "expected_level", "args_fixture_name"),
    [
        ("DEBUG", logging.DEBUG, "valid_args"),
        ("INFO", logging.INFO, "valid_args"),
        ("WARNING", logging.WARNING, "valid_args"),
        ("ERROR", logging.ERROR, "valid_args"),
        ("DEBUG", logging.DEBUG, "valid_args_short"),
        ("INFO", logging.INFO, "valid_args_short"),
        ("WARNING", logging.WARNING, "valid_args_short"),
        ("ERROR", logging.ERROR, "valid_args_short"),
    ],
)
def test_parser_good_log_level(
    request: pytest.FixtureRequest,
    log_level: str,
    expected_level: int,
    args_fixture_name: str,
) -> None:
    """Verify that a log level is parsed correctly."""
    valid_args: dict[str, str] = request.getfixturevalue(args_fixture_name)
    valid_args = valid_args.copy()
    if ARG_LOGLEVEL_LONG in valid_args:
        valid_args[ARG_LOGLEVEL_LONG] = log_level
    else:
        valid_args[ARG_LOGLEVEL_SHORT] = log_level

    arg_tuples = [(k, v) for k, v in valid_args.items()]
    args = list(itertools.chain.from_iterable(arg_tuples))

    parser = create_parser()
    parsed_args = parser.parse_args(args)

    assert getattr(parsed_args, "log_level", None) == logging.getLevelName(
        expected_level
    )


@pytest.mark.parametrize(
    "log_level",
    [
        ("debug",),
        ("info",),
        ("warning",),
        ("error",),
        ("critical",),
    ],
)
def test_parser_lowercase_log_level(
    valid_args: dict[str, str],
    log_level: str,
) -> None:
    """Verify that lower-case log levels are parsed correctly."""
    valid_args = valid_args.copy()
    valid_args[ARG_LOGLEVEL_LONG] = log_level

    arg_tuples = [(k, v) for k, v in valid_args.items()]
    args = list(itertools.chain.from_iterable(arg_tuples))

    parser = create_parser()

    # unable to parse the lower-case log levels
    with pytest.raises(SystemExit):
        parser.parse_args(args)


def test_parser_bad_log_level(valid_args: dict[str, str]) -> None:
    """Verify that a bad log level fails to parse."""
    valid_args = valid_args.copy()
    valid_args[ARG_LOGLEVEL_LONG] = "INVALID"

    valid_args_tuples = ((k, v) for k, v in valid_args.items())
    args = list(itertools.chain.from_iterable(valid_args_tuples))

    parser = create_parser()

    with pytest.raises(SystemExit):
        _ = parser.parse_args(args)


@pytest.mark.parametrize(
    ("blueprint_uri", "log_level"),
    [
        (
            f"{ARG_URI_SHORT} blueprint1.yaml",
            f"{ARG_LOGLEVEL_SHORT} DEBUG",
        ),
        (
            f"{ARG_URI_LONG} blueprint2.yaml",
            f"{ARG_LOGLEVEL_LONG} INFO",
        ),
        (
            f"{ARG_URI_SHORT} blueprint3.yaml",
            f"{ARG_LOGLEVEL_SHORT} WARNING",
        ),
        (
            f"{ARG_URI_LONG} blueprint1.yaml",
            f"{ARG_LOGLEVEL_LONG} ERROR",
        ),
    ],
)
def test_get_service_config(
    blueprint_uri: str,
    log_level: str,
) -> None:
    """Verify that the expected values are set on the service config."""
    arg_b, val_b = blueprint_uri.split(" ", maxsplit=1)
    arg_l, val_l = log_level.split(" ", maxsplit=1)

    parser = create_parser()
    parsed_args = parser.parse_args(
        [
            arg_b,
            val_b,
            arg_l,
            val_l,
        ],
    )

    config = get_service_config(parsed_args.log_level, name="UclaRomsRunner")

    # some values are currently hardcoded for the worker service
    assert config.as_service
    assert config.loop_delay == DEFAULT_LOOP_DELAY
    assert config.health_check_frequency == DEFAULT_HEALTH_CHECK_FREQUENCY

    # log level is dynamic. verify.
    assert logging._levelToName[config.log_level] == parsed_args.log_level


@pytest.mark.parametrize(
    "blueprint_uri",
    [
        "blueprint1.yaml",
        "blueprint2.yaml",
        "blueprint3.yaml",
    ],
)
def test_get_request(
    blueprint_uri: str,
) -> None:
    """Verify that the expected values are set on the blueprint request."""
    parser = create_parser()
    parsed_args = parser.parse_args(
        [
            ARG_URI_LONG,
            blueprint_uri,
            ARG_LOGLEVEL_LONG,
            "INFO",
        ],
    )

    config = RunnerRequest(
        parsed_args.blueprint_uri,
        UclaRomsBlueprint,
    )

    assert config.blueprint_uri == blueprint_uri


def test_start_runner(
    blueprint_path: Path,
    patch_romssimulation_init_sourcedata,
) -> None:
    """Test creating a UclaRomsRunner and starting it.

    Parameters
    ----------
    blueprint_path: Path
        The path to the blueprint yaml file created by the fixture.
    """
    request = RunnerRequest(
        str(blueprint_path),
        UclaRomsBlueprint,
    )

    service_config = ServiceConfiguration(
        as_service=False,
        health_check_frequency=0,  # None
        log_level=logging.DEBUG,
        name="test_start_runner",
        loop_delay=0,
        health_check_log_threshold=10,
    )

    with patch_romssimulation_init_sourcedata(from_worker=True):
        runner = UclaRomsRunner(request, service_config)

    assert runner.request.blueprint_uri == request.blueprint_uri


def test_runner_directory_check_ignore_logs(
    sim_runner: UclaRomsRunner,
) -> None:
    """Test the simulation runner's file system preparation.

    Verify that the worker ignores a populated output directory if it only
    contains log files.

    Parameters
    ----------
    sim_runner: UclaRomsRunner
        An instance of UclaRomsRunner to be used for the test.
    """
    output_dir = sim_runner.simulation.fs_manager.output_dir

    output_dir.mkdir(parents=True, exist_ok=True)
    logs_dir = output_dir / "logs"
    logs_dir.mkdir(parents=True, exist_ok=False)

    # A file in the logs directory should be ignored
    (logs_dir / "any-name.txt").touch()


def test_runner_directory_prep(
    sim_runner: UclaRomsRunner,
) -> None:
    """Test the simulation runner's file system preparation.

    Verifies that the output directories are created and empty.

    Parameters
    ----------
    sim_runner: UclaRomsRunner
        An instance of UclaRomsRunner to be used for the test.
    """
    output_dir = sim_runner.simulation.fs_manager.output_dir

    # an empty output dir should be ok
    output_dir.mkdir(parents=True, exist_ok=True)

    actual_working_dir = sim_runner.blueprint.effective_working_dir
    # Confirm the output directory is created...
    assert actual_working_dir.exists()
    assert actual_working_dir.is_dir()

    # ...and is empty so no conflicts will occur.
    output_content = [x for x in actual_working_dir.iterdir() if x.is_file()]
    assert not output_content, "Output directory should be empty after prep."


@pytest.mark.asyncio
async def test_runner_can_shutdown_as_task(
    sim_runner: UclaRomsRunner,
) -> None:
    """Test the shutdown override of the base Service class.

    Verifies that a UclaRomsRunner configured as a task will
    automatically exit after a single event loop.

    Parameters
    ----------
    sim_runner: UclaRomsRunner
        An instance of UclaRomsRunner to be used for the test.
    """
    # Configure the UclaRomsRunner to run as a task
    sim_runner._config.as_service = False

    # don't let it perform any real work
    with (
        mock.patch.object(sim_runner, "_on_start", mock.Mock),
        mock.patch.object(sim_runner, "_on_iteration", mock.Mock),
        mock.patch.object(sim_runner, "_on_shutdown", mock.Mock),
        mock.patch.object(sim_runner, "_can_shutdown", mock.Mock(return_value=True)),
    ):
        # And confirm it already says it can exit
        assert sim_runner.can_shutdown

        # but, the (mocked) internal method says it should keep running
        assert sim_runner._can_shutdown()


@pytest.mark.parametrize(
    "status",
    [
        ExecutionStatus.COMPLETED,
        ExecutionStatus.CANCELLED,
        ExecutionStatus.FAILED,
    ],
)
@pytest.mark.asyncio
async def test_runner_shutdown_handler_complete(
    sim_runner: UclaRomsRunner,
    status: ExecutionStatus,
) -> None:
    """Test the shutdown criteria of the UclaRomsRunner.

    This test verifies that the UclaRomsRunner will
    shut down if the update handler reports that it is completed.

    Parameters
    ----------
    sim_runner: UclaRomsRunner
        An instance of UclaRomsRunner to be used for the test.
    status : ExecutionStatus
        The execution status to test the shutdown criteria with.
    """
    # Configure the UclaRomsRunner to run as a service
    sim_runner._config.as_service = True

    mock_status_attr = mock.PropertyMock(return_value=status)

    mock_handler = mock.Mock(spec=ExecutionHandler)
    type(mock_handler).status = mock_status_attr

    # don't let it perform any real work
    with (
        mock.patch.object(sim_runner, "_on_start", mock.Mock()),
        mock.patch.object(sim_runner, "_on_shutdown", mock.Mock()),
        mock.patch.object(sim_runner, "_handler", mock_handler),
        mock.patch.object(sim_runner.simulation, "post_run", mock.Mock()),
        mock.patch.object(sim_runner.simulation, "_execution_handler", mock_handler),
    ):
        # make the simulation go through the main loop...
        await sim_runner._on_iteration()

        # and confirm it already says it can exit
        assert sim_runner.can_shutdown

        # ... and confirm the can_shutdown didn't short-circuit before looking
        # the handler.status property by checking the call count
        assert mock_status_attr.call_count > 0


@pytest.mark.parametrize(
    "status",
    [
        ExecutionStatus.RUNNING,
        ExecutionStatus.PENDING,
        ExecutionStatus.UNSUBMITTED,
    ],
)
@pytest.mark.asyncio
async def test_runner_shutdown_handler_not_complete(
    sim_runner: UclaRomsRunner,
    status: ExecutionStatus,
) -> None:
    """Test the shutdown criteria of the UclaRomsRunner.

    This test verifies that the UclaRomsRunner will not
    shut down if the update handler reports that it is not done.

    Parameters
    ----------
    sim_runner: UclaRomsRunner
        An instance of UclaRomsRunner to be used for the test.
    status : ExecutionStatus
        The execution status to test the shutdown criteria with.
    """
    # Configure the UclaRomsRunner to run as a service
    sim_runner._config.as_service = True

    state = RunnerState(status)
    result = RunnerResult[UclaRomsBlueprint](
        mock.MagicMock(),
        state=state,
    )

    # confirm the runner uses the result object for state queries
    with mock.patch.object(sim_runner, "_result", result):
        # and confirm it does not say it can exit
        assert not sim_runner.can_shutdown
        assert sim_runner.state.status == status

        # ... and sanity-check it didn't short-circuit fail during startup
        assert not sim_runner.state.errors


@pytest.mark.parametrize(
    "status",
    [
        ExecutionStatus.FAILED,
        ExecutionStatus.UNKNOWN,
        ExecutionStatus.CANCELLED,
    ],
)
@pytest.mark.asyncio
async def test_runner_shutdown_side_effects(
    sim_runner: UclaRomsRunner,
    status: ExecutionStatus,
) -> None:
    """Test the shutdown behavior of the UclaRomsRunner.

    This test verifies that the UclaRomsRunner executes the desired
    behaviors during shutdown.

    Parameters
    ----------
    sim_runner: UclaRomsRunner
        An instance of UclaRomsRunner to be used for the test.
    status : ExecutionStatus
        The execution status to test the shutdown criteria with.
    """
    mock_handler = mock.Mock(spec=ExecutionHandler, status=status)
    mock_disposition = mock.Mock()
    mock_simulation = mock.Mock()

    # don't let it perform any real work
    with (
        mock.patch.object(sim_runner, "_on_start", mock.Mock()),
        mock.patch.object(sim_runner, "_on_iteration", mock.AsyncMock()),
        mock.patch.object(sim_runner, "_handler", mock_handler),
        mock.patch.object(sim_runner, "_log_disposition", mock_disposition),
        mock.patch.object(sim_runner, "simulation", mock_simulation),
    ):
        # Trigger a run through the lifecycle as a task. This should trigger
        # the complete set of shutdown behaviors.
        await sim_runner.execute()

        # Now confirm that my target behaviors were executed
        assert mock_disposition.call_count == 1


@pytest.mark.asyncio
async def test_runner_on_start_without_uri(
    sim_runner: UclaRomsRunner,
) -> None:
    """Test the error handling behavior of the UclaRomsRunner.

    This test verifies that the simulation runner will raise an error
    if a URI for a blueprint is not provided.

    Parameters
    ----------
    sim_runner: UclaRomsRunner
        An instance of UclaRomsRunner to be used for the test.
    """
    mock_handler = mock.Mock(spec=ExecutionHandler, status=ExecutionStatus.COMPLETED)
    mock_iter = mock.Mock()
    mock_simulation = mock.Mock()
    mock_shutdown = mock.Mock()

    # don't let it perform any real work
    with (
        mock.patch.object(sim_runner, "_on_iteration", mock_iter),
        mock.patch.object(sim_runner, "_on_shutdown", mock_shutdown),
        mock.patch.object(sim_runner, "_handler", mock_handler),
        mock.patch.object(sim_runner, "simulation", mock_simulation),
    ):
        # clear blueprint URI from the default UclaRomsRunner from the fixture
        # use `setattr` to force-change the Final
        setattr(sim_runner.request, "blueprint_uri", None)

        # Trigger a run through the lifecycle as a task. Without a blueprint URI,
        # this should fail but it should still shutdown gracefully.
        with pytest.raises(Exception, match="blueprint"):
            await sim_runner.execute()

        # Now confirm that my target start-up behaviors were executed
        assert mock_iter.call_count == 0
        assert mock_shutdown.call_count == 1


@pytest.mark.asyncio
async def test_runner_on_start_without_simulation(
    sim_runner: UclaRomsRunner,
) -> None:
    """Test the error handling behavior of the UclaRomsRunner.

    This test verifies that the simulation runner will raise an error
    if the Blueprint URI isn't provided, but it will fail gracefully and
    call shutdown to release resources.

    Parameters
    ----------
    sim_runner: UclaRomsRunner
        An instance of UclaRomsRunner to be used for the test.
    """
    mock_handler = mock.Mock(spec=ExecutionHandler, status=ExecutionStatus.COMPLETED)
    mock_iter = mock.Mock()
    # mock_simulation = mock.Mock()
    mock_shutdown = mock.Mock()

    # don't let it perform any real work
    with (
        mock.patch.object(sim_runner, "_on_shutdown", mock_shutdown),
        mock.patch.object(sim_runner, "_handler", mock_handler),
        mock.patch.object(sim_runner, "simulation", None),
    ):
        # Trigger a run through the lifecycle as a task. Without a Simulation,
        # this should fail but it should still shutdown gracefully.
        with pytest.raises(RuntimeError, match="creation failed"):
            await sim_runner.execute()

        # Now confirm that my target start-up behaviors were executed
        assert mock_iter.call_count == 0
        assert mock_shutdown.call_count == 1


@pytest.mark.asyncio
async def test_runner_on_start_user_unhandled_setup(
    sim_runner: UclaRomsRunner,
) -> None:
    """Test the error handling behavior of the UclaRomsRunner.

    This test verifies that the simulation runner will raise an error
    if the simulation setup fails, but it will fail gracefully and
    call shutdown to release resources.

    Parameters
    ----------
    sim_runner: UclaRomsRunner
        An instance of UclaRomsRunner to be used for the test.
    """
    # configure the simulation to raise an exception during SETUP
    mock_handler = mock.Mock(spec=ExecutionHandler, status=ExecutionStatus.COMPLETED)
    mock_run = mock.Mock(return_value=mock_handler)
    mocked_error_msg = "Mock setup failure"
    mock_setup = mock.Mock(side_effect=CstarExpectationFailed(mocked_error_msg))

    mock_simulation = mock.Mock(setup=mock_setup, run=mock_run, initial_conditions=None)
    mock_shutdown = mock.Mock()
    mock_runner_run = mock.AsyncMock()

    # don't let it perform any real work
    with (
        mock.patch.object(sim_runner, "_on_shutdown", mock_shutdown),
        mock.patch.object(sim_runner, "run", mock_runner_run),
        mock.patch.object(sim_runner, "simulation", mock_simulation),
        pytest.raises(Exception, match=mocked_error_msg),
    ):
        # the exception thrown during simulation.setup should be handled
        await sim_runner.execute()

    # Now confirm that my target start-up behaviors were executed
    assert mock_simulation.setup.call_count == 1
    assert mock_shutdown.call_count == 1

    # confirm the sim isn't executed if there is a setup failure
    mock_run.assert_not_called()

    # ... and confirm that the failure occurred before `run` was executed
    mock_runner_run.assert_not_called()


@pytest.mark.asyncio
async def test_runner_on_start_resume_attaches_instead_of_setup(
    sim_runner: UclaRomsRunner,
) -> None:
    """A resumed runner adopts the existing working directory via `attach()`
    and never stages, builds or partitions.
    """
    mock_handler = mock.Mock(spec=ExecutionHandler, status=ExecutionStatus.COMPLETED)
    mock_simulation = mock.Mock(
        run=mock.Mock(return_value=mock_handler), initial_conditions=None
    )
    sim_runner.request.resume = True

    with (
        mock.patch.object(sim_runner, "_on_shutdown", mock.Mock()),
        mock.patch.object(sim_runner, "run", mock.AsyncMock()),
        mock.patch.object(sim_runner, "simulation", mock_simulation),
    ):
        await sim_runner.execute()

    mock_simulation.attach.assert_called_once_with()
    mock_simulation.setup.assert_not_called()
    mock_simulation.build.assert_not_called()
    mock_simulation.pre_run.assert_not_called()
    mock_simulation.run.assert_called_once()


@pytest.mark.asyncio
@pytest.mark.parametrize("clobber", [False, True])
async def test_runner_on_start_passes_clobber_to_setup(
    sim_runner: UclaRomsRunner,
    clobber: bool,
) -> None:
    """The runner stages the simulation with the clobber choice of its request.

    Parameters
    ----------
    sim_runner : UclaRomsRunner
        A runner whose simulation is replaced for the test.
    clobber : bool
        The value of `clobber` on the request.
    """
    mock_handler = mock.Mock(spec=ExecutionHandler, status=ExecutionStatus.COMPLETED)
    mock_simulation = mock.Mock(
        run=mock.Mock(return_value=mock_handler), initial_conditions=None
    )
    sim_runner.request.clobber = clobber

    with (
        mock.patch.object(sim_runner, "_on_shutdown", mock.Mock()),
        mock.patch.object(sim_runner, "run", mock.AsyncMock()),
        mock.patch.object(sim_runner, "simulation", mock_simulation),
    ):
        await sim_runner.execute()

    mock_simulation.setup.assert_called_once_with(
        clobber=clobber, build_reuse=BuildReuse()
    )


async def _setup_kwargs(sim_runner: UclaRomsRunner) -> dict[str, t.Any]:
    """Start `sim_runner` over a mocked simulation; return what `setup` was given."""
    mock_handler = mock.Mock(spec=ExecutionHandler, status=ExecutionStatus.COMPLETED)
    mock_simulation = mock.Mock(
        run=mock.Mock(return_value=mock_handler), initial_conditions=None
    )
    with (
        mock.patch.object(sim_runner, "_on_shutdown", mock.Mock()),
        mock.patch.object(sim_runner, "run", mock.AsyncMock()),
        mock.patch.object(sim_runner, "simulation", mock_simulation),
    ):
        await sim_runner.execute()
    return dict(mock_simulation.setup.call_args.kwargs)


@pytest.mark.asyncio
async def test_runner_passes_the_rebuild_request_in_build_reuse(
    sim_runner: UclaRomsRunner,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """The submit's rebuild request rides the request into `BuildReuse`."""
    monkeypatch.delenv("CSTAR_DISABLE_BUILD_CACHE", raising=False)
    sim_runner.request.rebuild_request = "abc123"

    kwargs = await _setup_kwargs(sim_runner)

    assert kwargs["build_reuse"] == BuildReuse(rebuild_request="abc123")


@pytest.mark.asyncio
async def test_runner_passes_no_build_reuse_when_the_build_cache_is_off(
    sim_runner: UclaRomsRunner,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """With `CSTAR_DISABLE_BUILD_CACHE=1` the job compiles: `build_reuse` is `None`
    even for a request that holds pins and a rebuild.
    """
    monkeypatch.setenv("CSTAR_DISABLE_BUILD_CACHE", "1")
    sim_runner.request.build_pins = Path("/runs/r1/build-pins")
    sim_runner.request.rebuild_request = "abc123"

    kwargs = await _setup_kwargs(sim_runner)

    assert kwargs["build_reuse"] is None


def _build_runner_simulation(
    tmp_path: Path, record: dict[str, t.Any] | None
) -> mock.Mock:
    """A simulation whose step root holds a built executable and, if given, its record."""
    build_dir = tmp_path / "code" / "compile_time"
    build_dir.mkdir(parents=True)
    (build_dir / "roms").write_text("exe")
    if record is not None:
        (build_dir / "cstar_build.json").write_text(json.dumps(record))
    return mock.Mock(
        exe_path=build_dir / "roms",
        fs_manager=mock.Mock(root_dir=tmp_path),
    )


_KEY_RECORD = {"key_version": 2, "ucla_roms_commit": "abc"}


@pytest.mark.parametrize(
    "extra",
    [
        {"build_origin": "compiled", "build_identity": "idd"},
        {"build_origin": "adopted", "cache_digest": "cd", "build_identity": "idd"},
    ],
)
def test_runner_reports_the_build_it_compiled_or_adopted(
    sim_runner: UclaRomsRunner, tmp_path: Path, extra: dict[str, str]
) -> None:
    """The step's executable is reported with its digest and where it came from."""
    record = {"build_key": _KEY_RECORD, "exe_sha256": "ff00", **extra}
    sim = _build_runner_simulation(tmp_path, record)

    with mock.patch.object(sim_runner, "simulation", sim):
        sim_runner._report_build()

    (product,) = [p for p in sim_runner.products if p.kind == "build"]
    assert product.path == "code/compile_time/roms"
    assert product.digest == "sha256:ff00"
    assert product.metadata == {
        "build_key_digest": recorded_key_digest(_KEY_RECORD),
        **extra,
    }


def test_runner_reports_nothing_without_a_build_record(
    sim_runner: UclaRomsRunner, tmp_path: Path
) -> None:
    """A missing, digestless or unreadable record reports no product and no error."""
    before = list(sim_runner.products)
    for name, record in (("missing", None), ("digestless", {"build_key": _KEY_RECORD})):
        sim = _build_runner_simulation(tmp_path / name, record)
        with mock.patch.object(sim_runner, "simulation", sim):
            sim_runner._report_build()
    with mock.patch.object(sim_runner, "simulation", mock.Mock(exe_path=None)):
        sim_runner._report_build()  # a simulation with no executable yet

    assert sim_runner.products == before


@pytest.mark.asyncio
async def test_runner_on_start_resume_reports_the_attached_build(
    sim_runner: UclaRomsRunner,
) -> None:
    """A resumed run reports its build after `attach()`, a fresh one after `build()`."""
    mock_handler = mock.Mock(spec=ExecutionHandler, status=ExecutionStatus.COMPLETED)
    mock_simulation = mock.Mock(
        run=mock.Mock(return_value=mock_handler), initial_conditions=None
    )
    sim_runner.request.resume = True

    with (
        mock.patch.object(sim_runner, "_on_shutdown", mock.Mock()),
        mock.patch.object(sim_runner, "run", mock.AsyncMock()),
        mock.patch.object(sim_runner, "simulation", mock_simulation),
        mock.patch.object(sim_runner, "_report_build") as report,
    ):
        await sim_runner.execute()

    report.assert_called_once_with()


@pytest.mark.asyncio
async def test_runner_on_start_pre_run_prepares_without_launching(
    sim_runner: UclaRomsRunner,
) -> None:
    """A pre-run request stages, builds, partitions and prepares the launch,
    then completes cleanly without launching or post-processing.
    """
    mock_simulation = mock.Mock(initial_conditions=None)
    mock_simulation.prepare_launch.return_value = mock.Mock(
        command="mpirun -n 1 ./roms cstar_generated_roms.nml", run_path=Path("run")
    )
    sim_runner.request.pre_run = True

    with (
        mock.patch.object(sim_runner, "_on_shutdown", mock.Mock()),
        mock.patch.object(sim_runner, "run", mock.AsyncMock()) as mock_runner_run,
        mock.patch.object(sim_runner, "simulation", mock_simulation),
    ):
        await sim_runner.execute()

    assert [c[0] for c in mock_simulation.method_calls] == [
        "setup",
        "build",
        "pre_run",
        "prepare_launch",
    ]
    mock_simulation.run.assert_not_called()
    mock_simulation.post_run.assert_not_called()
    mock_runner_run.assert_not_called()
    assert sim_runner.state.status == ExecutionStatus.COMPLETED
    assert not sim_runner.result.errors


@pytest.mark.asyncio
async def test_runner_on_start_without_pre_run_launches(
    sim_runner: UclaRomsRunner,
) -> None:
    """Without `pre_run` the launch is not prepared separately; `run` launches."""
    mock_handler = mock.Mock(spec=ExecutionHandler, status=ExecutionStatus.COMPLETED)
    mock_simulation = mock.Mock(
        run=mock.Mock(return_value=mock_handler), initial_conditions=None
    )

    with (
        mock.patch.object(sim_runner, "_on_shutdown", mock.Mock()),
        mock.patch.object(sim_runner, "run", mock.AsyncMock()),
        mock.patch.object(sim_runner, "simulation", mock_simulation),
    ):
        await sim_runner.execute()

    mock_simulation.run.assert_called_once()
    mock_simulation.prepare_launch.assert_not_called()


def _phase(runner: UclaRomsRunner) -> str | None:
    """Read the phase of the progress marker in the runner's working directory."""
    start = read_step_progress(runner.blueprint.effective_working_dir)
    return start.phase if start else None


@pytest.mark.asyncio
@pytest.mark.parametrize(
    ("resume", "pre_run"),
    [(False, False), (False, True), (True, False)],
    ids=["fresh", "pre-run", "resume"],
)
async def test_runner_marks_started_before_setup_and_staged_when_ready(
    sim_runner: UclaRomsRunner, resume: bool, pre_run: bool
) -> None:
    """The marker says `started` while the application sets up, and `staged`
    once the working directory is ready for `attach` (after `pre_run`, or after
    `attach` on a resumed attempt, and in pre-run mode before the runner
    returns).
    """
    seen: dict[str, str | None] = {}
    mock_handler = mock.Mock(spec=ExecutionHandler, status=ExecutionStatus.COMPLETED)
    mock_simulation = mock.Mock(
        run=mock.Mock(return_value=mock_handler), initial_conditions=None
    )
    mock_simulation.prepare_launch.return_value = mock.Mock(command="x", run_path="y")
    for name in ("setup", "attach"):
        getattr(mock_simulation, name).side_effect = lambda *a, _n=name, **k: (
            seen.__setitem__(_n, _phase(sim_runner))
        )
    mock_simulation.pre_run.side_effect = lambda: seen.__setitem__(
        "pre_run", _phase(sim_runner)
    )
    sim_runner.request.resume = resume
    sim_runner.request.pre_run = pre_run

    with (
        mock.patch.object(sim_runner, "_on_shutdown", mock.Mock()),
        mock.patch.object(sim_runner, "run", mock.AsyncMock()),
        mock.patch.object(sim_runner, "simulation", mock_simulation),
    ):
        await sim_runner.execute()

    assert set(seen.values()) == {"started"}
    assert _phase(sim_runner) == "staged"
    start = read_step_progress(sim_runner.blueprint.effective_working_dir)
    assert start is not None
    assert start.staged_at is not None
    assert start.staged_at >= start.started_at


@pytest.mark.asyncio
async def test_runner_that_fails_in_setup_stays_started(
    sim_runner: UclaRomsRunner,
) -> None:
    """A step that dies during setup leaves a marker that says `started`."""
    mock_simulation = mock.Mock(initial_conditions=None)
    mock_simulation.setup.side_effect = RuntimeError("no disk")

    with (
        mock.patch.object(sim_runner, "_on_shutdown", mock.Mock()),
        mock.patch.object(sim_runner, "simulation", mock_simulation),
        pytest.raises(RuntimeError, match="no disk"),
    ):
        await sim_runner.execute()

    assert _phase(sim_runner) == "started"


@pytest.mark.asyncio
async def test_a_failing_marker_write_only_warns(
    sim_runner: UclaRomsRunner, caplog: pytest.LogCaptureFixture
) -> None:
    """A marker that cannot be written is a warning: the run goes on, stages and
    finishes as it would have.
    """
    mock_handler = mock.Mock(spec=ExecutionHandler, status=ExecutionStatus.COMPLETED)
    mock_simulation = mock.Mock(
        run=mock.Mock(return_value=mock_handler), initial_conditions=None
    )

    with (
        mock.patch.object(sim_runner, "_on_shutdown", mock.Mock()),
        mock.patch.object(sim_runner, "run", mock.AsyncMock()),
        mock.patch.object(sim_runner, "simulation", mock_simulation),
        mock.patch(
            "cstar.entrypoint.runner.write_step_progress",
            side_effect=OSError("disk full"),
        ),
        caplog.at_level(logging.WARNING),
    ):
        await sim_runner.execute()

    assert "Unable to write the step progress marker" in caplog.text
    mock_simulation.run.assert_called_once()


@pytest.mark.usefixtures("login_node")
def test_a_launch_refused_in_init_writes_no_marker(
    blueprint_path: Path, working_dir: Path
) -> None:
    """A launch refused while the runner is built never reaches `_on_start`, so it
    leaves no marker and reads as never started.
    """
    request, service_config = _runner_request(blueprint_path)

    with pytest.raises(CstarError, match="Refusing to launch ROMS"):
        UclaRomsRunner(request, service_config)

    assert not (working_dir / STEP_PROGRESS_NAME).exists()


def _runner_request(
    blueprint_path: Path, *, resume: bool = False, pre_run: bool = False
) -> tuple[RunnerRequest[UclaRomsBlueprint], ServiceConfiguration]:
    """Build the arguments of a `UclaRomsRunner` for a blueprint."""
    request = RunnerRequest(
        str(blueprint_path), UclaRomsBlueprint, resume=resume, pre_run=pre_run
    )
    service_config = ServiceConfiguration(
        as_service=False, loop_delay=0, health_check_frequency=0, name="launch-rule"
    )
    return request, service_config


@pytest.mark.usefixtures("login_node")
@pytest.mark.parametrize("resume", [False, True])
def test_runner_init_refuses_outside_scheduler_job(
    blueprint_path: Path, resume: bool
) -> None:
    """On a system with a scheduler, outside a scheduler job, constructing the
    runner raises before it derives a resumed blueprint or builds a simulation.
    """
    request, service_config = _runner_request(blueprint_path, resume=resume)

    with (
        mock.patch(
            "cstar.applications.ucla_roms.app.prepare_resume_blueprint"
        ) as mock_prepare,
        mock.patch.object(ROMSSimulation, "from_blueprint") as mock_from_blueprint,
        pytest.raises(CstarError, match="Refusing to launch ROMS"),
    ):
        UclaRomsRunner(request, service_config)

    mock_prepare.assert_not_called()
    mock_from_blueprint.assert_not_called()


@pytest.mark.usefixtures("login_node")
def test_runner_init_pre_run_is_allowed_outside_scheduler_job(
    blueprint_path: Path,
) -> None:
    """A pre-run never launches the model, so a login node may prepare one."""
    request, service_config = _runner_request(blueprint_path, pre_run=True)

    with mock.patch.object(ROMSSimulation, "from_blueprint") as mock_from_blueprint:
        mock_from_blueprint.return_value.name = "sim"
        UclaRomsRunner(request, service_config)

    mock_from_blueprint.assert_called_once_with(str(blueprint_path))


@pytest.mark.usefixtures("login_node", "offline_remote_files")
def test_worker_main_refusal_leaves_the_step_record_untouched(
    blueprint_path: Path,
    working_dir: Path,
    capsys: pytest.CaptureFixture[str],
) -> None:
    """A launch refused outside a scheduler job exits non-zero with its message,
    and does not replace the step record a prior attempt left in the working
    directory (as the shutdown of a started runner would).
    """
    record_path = working_dir / STEP_RECORD_NAME
    record_path.write_text("a prior attempt's record")
    args = ["cstar.applications.ucla_roms", ARG_URI_LONG, str(blueprint_path)]

    with mock.patch.object(sys, "argv", args):
        return_code = main()

    assert return_code == 1
    assert "Refusing to launch ROMS" in capsys.readouterr().out
    assert record_path.read_text() == "a prior attempt's record"


def test_runner_init_resume_builds_simulation_from_resume_blueprint(
    blueprint_path: Path,
) -> None:
    """A resume request derives the blueprint through `prepare_resume_blueprint`
    and builds the simulation from the derived path, not the original.
    """
    resumed_uri = str(blueprint_path.with_stem(f"{blueprint_path.stem}.resume"))
    mock_sim_instance = mock.Mock()
    mock_sim_instance.name = "sim"
    mock_sim_class = mock.Mock()
    mock_sim_class.from_blueprint.return_value = mock_sim_instance
    request = RunnerRequest(str(blueprint_path), UclaRomsBlueprint, resume=True)
    service_config = ServiceConfiguration(
        as_service=False, loop_delay=0, health_check_frequency=0, name="resume"
    )

    with (
        mock.patch(
            "cstar.applications.ucla_roms.app.prepare_resume_blueprint",
            return_value=resumed_uri,
        ) as mock_prepare,
        mock.patch("cstar.roms.simulation.ROMSSimulation", mock_sim_class),
    ):
        UclaRomsRunner(request, service_config)

    mock_prepare.assert_called_once_with(str(blueprint_path))
    mock_sim_class.from_blueprint.assert_called_once_with(resumed_uri)
    assert request.blueprint_uri == str(blueprint_path)


def _stub_roms_runner(
    simulation_class: mock.Mock,
) -> type[RomsSimulationRunner[UclaRomsBlueprint]]:
    """Return a `RomsSimulationRunner` whose hooks are stubs: it builds
    `simulation_class` and resumes any blueprint as `<uri>.derived`.
    """

    class _StubRunner(RomsSimulationRunner[UclaRomsBlueprint]):
        @classmethod
        def _simulation_class(cls) -> mock.Mock:  # type: ignore[override]
            return simulation_class

        @classmethod
        def _resume_blueprint(cls, blueprint_uri: str) -> str:
            return f"{blueprint_uri}.derived"

    return _StubRunner


def test_roms_runner_needs_its_hooks(blueprint_path: Path) -> None:
    """The generic runner cannot be built without naming its simulation class
    and how its blueprint is resumed.
    """
    request, service_config = _runner_request(blueprint_path)

    with pytest.raises(TypeError, match="abstract"):
        RomsSimulationRunner(request, service_config)  # type: ignore[abstract]


@pytest.mark.parametrize("resume", [False, True])
def test_roms_runner_builds_the_simulation_its_hooks_name(
    blueprint_path: Path, resume: bool
) -> None:
    """The runner checks the launch location through, and builds the
    simulation from, the class its `_simulation_class` hook names, from the
    blueprint its `_resume_blueprint` hook derives when it resumes.
    """
    request, service_config = _runner_request(blueprint_path, resume=resume)
    simulation_class = mock.Mock()
    simulation_class.from_blueprint.return_value.name = "My Simulation"

    runner = _stub_roms_runner(simulation_class)(request, service_config)

    simulation_class.check_launch_location.assert_called_once_with()
    expected_uri = f"{blueprint_path}.derived" if resume else str(blueprint_path)
    simulation_class.from_blueprint.assert_called_once_with(expected_uri)
    assert runner.simulation is simulation_class.from_blueprint.return_value
    assert runner.simulation.name == "my-simulation"


def test_roms_runner_pre_run_skips_the_launch_check(blueprint_path: Path) -> None:
    """A pre-run never launches the model, so the launch location is not checked."""
    request, service_config = _runner_request(blueprint_path, pre_run=True)
    simulation_class = mock.Mock()
    simulation_class.from_blueprint.return_value.name = "sim"

    _stub_roms_runner(simulation_class)(request, service_config)

    simulation_class.check_launch_location.assert_not_called()
    simulation_class.from_blueprint.assert_called_once_with(str(blueprint_path))


@pytest.mark.asyncio
async def test_runner_on_start_user_unhandled_build(
    sim_runner: UclaRomsRunner,
) -> None:
    """Test the error handling behavior of the UclaRomsRunner.

    This test verifies that the simulation runner will raise an error
    if the simulation setup fails, but it will fail gracefully and
    call shutdown to release resources.

    Parameters
    ----------
    sim_runner: UclaRomsRunner
        An instance of UclaRomsRunner to be used for the test.
    """
    mock_handler = mock.Mock(spec=ExecutionHandler, status=ExecutionStatus.COMPLETED)
    mock_iter = mock.AsyncMock()
    mocked_error_msg = "Mock build failure"
    mock_build = mock.Mock(side_effect=RuntimeError(mocked_error_msg))
    mock_sim_run = mock.Mock(return_value=mock_handler)

    # configure the simulation to raise an exception during BUILD
    mock_simulation = mock.Mock(
        build=mock_build, run=mock_sim_run, initial_conditions=None
    )
    mock_runner_run = mock.AsyncMock()

    # don't let it perform any real work
    with (
        mock.patch.object(sim_runner, "simulation", mock_simulation),
        mock.patch.object(sim_runner, "run", mock_runner_run),
        pytest.raises(Exception, match=mocked_error_msg),
    ):
        # Trigger a run through the lifecycle as a task.
        await sim_runner.execute()

    # Now confirm that my target start-up behaviors (setup, build) occurred
    mock_simulation.setup.assert_called()
    mock_simulation.build.assert_called()
    mock_iter.assert_not_called()

    # confirm the sim isn't executed if there is a setup failure
    mock_sim_run.assert_not_called()

    # confirm sim_runner.run never got executed due to failure in _on_start
    mock_runner_run.assert_not_called()


@pytest.mark.asyncio
async def test_runner_on_start_user_unhandled_pre_run(
    sim_runner: UclaRomsRunner,
) -> None:
    """Test the error handling behavior of the UclaRomsRunner.

    This test verifies that the simulation runner will raise an error
    if the simulation setup fails, but it will fail gracefully and
    call shutdown to release resources.

    Parameters
    ----------
    sim_runner: UclaRomsRunner
        An instance of UclaRomsRunner to be used for the test.
    """
    mock_handler = mock.Mock(spec=ExecutionHandler, status=ExecutionStatus.COMPLETED)
    mock_iter = mock.AsyncMock()
    mocked_error_msg = "Mock pre-run failure"
    mock_setup = mock.Mock(side_effect=RuntimeError(mocked_error_msg))
    mock_sim_run = mock.Mock(return_value=mock_handler)

    # configure the simulation to raise an exception during BUILD
    mock_simulation = mock.Mock(
        run=mock_sim_run, pre_run=mock_setup, initial_conditions=None
    )
    mock_runner_run = mock.AsyncMock()

    # don't let it perform any real work
    with (
        mock.patch.object(sim_runner, "simulation", mock_simulation),
        mock.patch.object(sim_runner, "run", mock_runner_run),
        pytest.raises(Exception, match=mocked_error_msg),
    ):
        # Trigger a run through the lifecycle as a task.
        await sim_runner.execute()

    # Now confirm that my target start-up behaviors (setup, build) occurred
    mock_simulation.setup.assert_called()
    mock_simulation.build.assert_called()
    mock_simulation.pre_run.assert_called()
    mock_iter.assert_not_called()

    # confirm the sim isn't executed if there is a setup failure
    mock_sim_run.assert_not_called()

    # confirm sim_runner.run never got executed due to failure in _on_start
    mock_runner_run.assert_not_called()


@pytest.mark.asyncio
async def test_runner_on_iteration(
    sim_runner: UclaRomsRunner,
    tmp_path: Path,
) -> None:
    """Test the main iteration behavior of the UclaRomsRunner.

    This test verifies that the UclaRomsRunner triggers
    execution of the simulation.

    Parameters
    ----------
    sim_runner: UclaRomsRunner
        An instance of UclaRomsRunner to be used for the test.
    tmp_path : Path
        The step root, holding one joined output file.
    """
    mock_handler = mock.Mock(spec=ExecutionHandler, status=ExecutionStatus.COMPLETED)
    mock_sim_run = mock.Mock(return_value=mock_handler)

    output_dir = tmp_path / "output"
    output_dir.mkdir()
    (output_dir / "output_rst.20120101000000.nc").touch()
    sim_runner.blueprint.working_dir = tmp_path
    mock_simulation = mock.Mock(
        run=mock_sim_run,
        initial_conditions=None,
        use_pio=True,
        fs_manager=mock.Mock(output_dir=output_dir),
    )
    mock_shutdown = mock.Mock()

    # don't let it perform any real work
    with (
        mock.patch.object(sim_runner, "_start_healthcheck", mock.Mock()),
        mock.patch.object(sim_runner, "_on_shutdown", mock_shutdown),
        mock.patch.object(sim_runner, "simulation", mock_simulation),
    ):
        # Trigger a run through the lifecycle as a task.
        await sim_runner.execute()

        # Now confirm that my target lifecycle behaviors were all executed
        assert mock_simulation.setup.call_count == 1
        assert mock_simulation.build.call_count == 1
        assert mock_simulation.pre_run.call_count == 1
        assert mock_simulation.run.call_count == 1
        assert mock_shutdown.call_count == 1

        assert sim_runner.result.state.status == ExecutionStatus.COMPLETED

        # post-run reported the joined output files, classified by stream
        assert [(p.kind, p.path, p.metadata) for p in sim_runner.products] == [
            (
                "restart",
                "output/output_rst.20120101000000.nc",
                {"stream": "rst", "timestamp": "20120101000000", "format": "pio"},
            )
        ]


def test_worker_main(tmp_path: Path, sim_runner: UclaRomsRunner) -> None:
    """Test the main entrypoint of the worker service.

    This test verifies that the the main function will fail to run when called without
    supplying a path to a blueprint.
    """
    mock_execute = mock.Mock()

    bp_path = tmp_path / "blueprint.yaml"
    bp_path.touch()

    output_dir = sim_runner.simulation.fs_manager.output_dir
    output_dir.mkdir(parents=True, exist_ok=True)

    args = ["cstar.applications.ucla_roms.py"]

    with (
        mock.patch.dict(os.environ, {}),
        mock.patch.object(sys, "argv", args),
    ):
        return_code = main()

    # Confirm an error code is returned
    assert return_code > 0

    # Confirm the runner didn't try to run a simulation without arguments
    assert mock_execute.call_count == 0


async def _complete(
    self: BlueprintRunner[UclaRomsBlueprint],
) -> RunnerResult[UclaRomsBlueprint]:
    """Stand in for `execute`: complete the runner without doing any work."""
    self.add_state(ExecutionStatus.COMPLETED)
    return self.result


@pytest.mark.usefixtures("offline_remote_files")
def test_worker_main_exec(
    blueprint_path: Path,
) -> None:
    """Test the main entrypoint of the worker service.

    This test verifies that the main function will run the simulation when called
    with properly formatted arguments.
    """
    args = [
        "cstar.applications.ucla_roms",
        ARG_URI_LONG,
        str(blueprint_path),
        ARG_LOGLEVEL_LONG,
        "DEBUG",
    ]

    # don't let it perform any real work; mock out runner.execute
    with (
        mock.patch.object(
            UclaRomsRunner,
            "execute",
            side_effect=_complete,
            autospec=True,
        ) as mock_execute,
        mock.patch.object(sys, "argv", args),
    ):
        # This should run the simulation and return a success code
        return_code = main()

    # Confirm an error code is returned
    assert return_code == 0

    # Confirm the runner ran the simulation
    assert mock_execute.call_count == 1


@pytest.mark.usefixtures("offline_remote_files")
def test_worker_main_exec_passes_resume_flag(
    blueprint_path: Path,
) -> None:
    """Verify `main()` passes `--resume` through to the `RunnerRequest` given
    to `UclaRomsRunner`.
    """
    args = [
        "cstar.applications.ucla_roms",
        ARG_URI_LONG,
        str(blueprint_path),
        ARG_RESUME,
    ]

    with (
        mock.patch.object(
            UclaRomsRunner, "execute", side_effect=_complete, autospec=True
        ),
        mock.patch.object(sys, "argv", args),
        mock.patch(
            "cstar.applications.ucla_roms.app.RunnerRequest",
            wraps=RunnerRequest,
        ) as mock_request_cls,
    ):
        return_code = main()

    assert return_code == 0
    mock_request_cls.assert_called_once()
    assert mock_request_cls.call_args.kwargs["resume"] is True


def test_worker_main_exec_continue_from(
    blueprint_path: Path,
    continuance_directive_path: Path,
    tmp_path: Path,
) -> None:
    """Verify that the continuance transform is executed when included in
    the directives file.
    """
    mock_sim_instance = mock.Mock()
    mock_sim_instance.name = "test simulation"
    mock_roms_sim_class = mock.Mock()
    mock_roms_sim_class.from_blueprint.return_value = mock_sim_instance

    args = [
        "cstar.applications.ucla_roms",
        ARG_URI_LONG,
        str(blueprint_path),
        ARG_LOGLEVEL_LONG,
        "DEBUG",
        ARG_DIRECTIVES_URI_LONG,
        str(continuance_directive_path),
    ]

    async def modify_runner(
        self: BlueprintRunner[UclaRomsBlueprint],
    ) -> RunnerResult[UclaRomsBlueprint]:
        """Mock the main execution method to avoid `real work` and ensure the result
        attribute is updated.
        """
        self.add_state(ExecutionStatus.COMPLETED)
        assert ContinuanceDirective.suffix() in str(self.request.blueprint_uri)
        return self.result

    # don't let it perform any real work; mock out UclaRomsRunner
    with (
        mock.patch.object(sys, "argv", args),
        mock.patch.object(
            UclaRomsRunner,
            "execute",
            side_effect=modify_runner,
            autospec=True,
        ) as mock_exec_runner,
        mock.patch(
            "cstar.roms.simulation.ROMSSimulation",
            mock_roms_sim_class,
        ),
        mock.patch(
            "cstar.orchestration.transforms.DirectiveConfig.load_workplan",
            mock.Mock(
                return_value=LiveWorkplan(
                    name="test-workplan",
                    description="a live workplan used to create a `WorkplanRun` to test directives",
                    steps=[
                        LiveStep(
                            name="test-step",
                            application="roms_marbl",
                            blueprint=blueprint_path,
                            working_dir=tmp_path / "test-step",
                        )
                    ],
                )
            ),
        ),
    ):
        # This should run the simulation and return a success code
        return_code = main()

    # Confirm an error code is returned
    assert return_code == 0

    # Confirm the runner ran the simulation
    mock_exec_runner.assert_called_once()


@pytest.mark.usefixtures("offline_remote_files")
@pytest.mark.parametrize("exception_type", [CstarError, BlueprintError, Exception])
def test_worker_main_cstar_error(
    blueprint_path: Path,
    exception_type: type[Exception],
) -> None:
    """Test the main entrypoint of the worker service.

    This test verifies that the main function catches CStarXxxErrors and shuts down
    gracefully.
    """
    args = [
        "cstar.applications.ucla_roms",
        ARG_URI_LONG,
        str(blueprint_path),
        ARG_LOGLEVEL_LONG,
        "DEBUG",
    ]

    # don't let it perform any real work; mock out runner.execute
    with (
        mock.patch.object(sys, "argv", args),
        mock.patch.object(
            UclaRomsRunner,
            "execute",
            mock.AsyncMock(side_effect=exception_type),
        ),
    ):
        # This should run the simulation and return a failure code.
        return_code = main()

    assert return_code > 0


def test_worker_main_directive_args_parsed(
    mocked_simulation_outputs: tuple[Path, Path, Path],
    continuance_directive_path: Path,
    tmp_path: Path,
) -> None:
    """Verify that the worker receives directives and they are supplied
    to the runner.

    Parameters
    ----------
    mock_sim_output_dir : tuple[Path, Path, Path]
        Creates files/directories mimicking output of a prior simulation run.
    """
    *_, step_dir, bp_path = mocked_simulation_outputs

    reset_dir = RomsFileSystemManager(step_dir).output_dir

    mock_sim_instance = mock.Mock()
    mock_sim_instance.name = "test simulation"
    mock_roms_sim_class = mock.Mock()
    mock_roms_sim_class.from_blueprint.return_value = mock_sim_instance

    args = [
        "cstar.applications.ucla_roms",
        ARG_URI_LONG,
        str(bp_path),
        ARG_DIRECTIVES_URI_LONG,
        str(continuance_directive_path),
    ]

    async def modify_runner(
        self: BlueprintRunner[UclaRomsBlueprint],
    ) -> RunnerResult[UclaRomsBlueprint]:
        """Mock the main execution method to avoid `real work` and ensure the result
        attribute is updated.
        """
        self.add_state(ExecutionStatus.COMPLETED)
        return self.result

    with (
        mock.patch.object(sys, "argv", args),
        mock.patch.object(
            UclaRomsRunner,
            "execute",
            side_effect=modify_runner,
            autospec=True,
        ) as mock_exec_runner,
        mock.patch(
            "cstar.roms.simulation.ROMSSimulation",
            mock_roms_sim_class,
        ),
        mock.patch(
            "cstar.orchestration.transforms.DirectiveConfig.load_workplan",
            mock.Mock(
                return_value=LiveWorkplan(
                    name="test-workplan",
                    description="a live workplan used to create a `WorkplanRun` to test directives",
                    steps=[
                        LiveStep(
                            name="step-for-testing",
                            application="roms_marbl",
                            blueprint=bp_path,
                            working_dir=tmp_path / "step-for-testing",
                            directives={
                                "continue-from": {"path": step_dir.as_posix()},
                            },
                        )
                    ],
                )
            ),
        ),
    ):
        _ = main()

    mock_exec_runner.assert_called_once()

    modified_uri = mock_roms_sim_class.from_blueprint.mock_calls[0].args[0]

    # verify the blueprint uri was modified by preprocessing prior to invocation
    assert modified_uri != str(bp_path)
    assert ContinuanceDirective.suffix() in modified_uri

    # verify initial conditions now point to the --continue-from location
    blueprint = deserialize(modified_uri, UclaRomsBlueprint)
    assert str(reset_dir) in str(blueprint.initial_conditions.data[0].location)


@pytest.mark.parametrize(
    "runner_state",
    [
        pytest.param(RunnerState(ExecutionStatus.COMPLETED), id="happy path"),
        pytest.param(RunnerState(ExecutionStatus.CANCELLED), id="cancel (state only)"),
        pytest.param(RunnerState(ExecutionStatus.FAILED), id="failed (state only)"),
        pytest.param(
            RunnerState(ExecutionStatus.RUNNING, ["runtime error"]),
            id="errors reported",
        ),
    ],
)
@pytest.mark.asyncio
async def test_bluerintrunner_can_shutdown(
    sim_runner: UclaRomsRunner,
    runner_state: RunnerState,
) -> None:
    """Test that the runner recognizes it should shut down if terminal
    statuses are encountered or if the runner reports an error.

    Parameters
    ----------
    sim_runner: UclaRomsRunner
        An instance of UclaRomsRunner to be used for the test.
    runner_state : RunnerState
        A runner state that should trigger shutdown.
    """
    result = RunnerResult[UclaRomsBlueprint](
        mock.MagicMock(),
        state=runner_state,
    )

    # confirm the runner uses the result object for state queries
    with mock.patch.object(sim_runner, "_result", result):
        # and confirm it does not say it can exit
        assert sim_runner.can_shutdown


@pytest.mark.parametrize(
    ("handler_status", "expect_errors"),
    [
        (ExecutionStatus.FAILED, True),
        (ExecutionStatus.COMPLETED, False),
    ],
)
@pytest.mark.asyncio
async def test_run_records_error_on_failed_handler_status(
    sim_runner: UclaRomsRunner,
    handler_status: ExecutionStatus,
    expect_errors: bool,
) -> None:
    """Regression: when the execution handler reports a FAILED status (e.g. ROMS
    crashed under Slurm but the job ran to completion), `run()` must record the FAILED
    state *with* an error message rather than silently, so the failure surfaces in
    `result.errors`. A non-failed status must not gain spurious errors.
    """
    mock_handler = mock.Mock(spec=ExecutionHandler)
    type(mock_handler).status = mock.PropertyMock(return_value=handler_status)
    mock_handler.updates = mock.AsyncMock()

    with mock.patch.object(sim_runner, "_handler", mock_handler):
        result = await sim_runner.run()

    assert result.state.status == handler_status
    assert bool(result.errors) == expect_errors


@pytest.mark.usefixtures("offline_remote_files")
@pytest.mark.parametrize(
    "status",
    [ExecutionStatus.FAILED, ExecutionStatus.CANCELLED, ExecutionStatus.TIMEOUT],
)
def test_worker_main_returns_nonzero_on_failed_status(
    blueprint_path: Path,
    status: ExecutionStatus,
) -> None:
    """Regression: `main()` returns a non-zero exit code when the runner ends in a
    terminal state other than COMPLETED, even if `result.errors` is empty (e.g. a
    ROMS/Slurm job that runs to completion but reports failure). Previously the exit
    code keyed only off `result.errors`, so a FAILED-but-error-less run incorrectly
    exited 0, and a CANCELLED or TIMEOUT one still did.
    """

    async def fail_runner(
        self: BlueprintRunner[UclaRomsBlueprint],
    ) -> RunnerResult[UclaRomsBlueprint]:
        # terminal state with NO errors recorded
        self.add_state(status)
        return self.result

    args = [
        "cstar.applications.ucla_roms",
        ARG_URI_LONG,
        str(blueprint_path),
        ARG_LOGLEVEL_LONG,
        "DEBUG",
    ]

    with (
        mock.patch.object(
            UclaRomsRunner,
            "execute",
            side_effect=fail_runner,
            autospec=True,
        ) as mock_execute,
        mock.patch.object(sys, "argv", args),
    ):
        return_code = main()

    assert return_code == 1
    assert mock_execute.call_count == 1


class _StubRunner(BlueprintRunner[UclaRomsBlueprint]):
    """A BlueprintRunner run as a service, whose `run` raises on demand.

    It never loads its blueprint: `_on_shutdown` is a no-op, so no step record
    is written. Constructing it installs SIGINT/SIGTERM handlers; the
    `stub_runner` fixture puts the prior handlers back after each test.
    """

    def __init__(self) -> None:
        super().__init__(
            RunnerRequest("unused-blueprint.yaml", UclaRomsBlueprint),
            ServiceConfiguration(
                as_service=True,
                loop_delay=0,
                health_check_frequency=None,
                log_level=logging.DEBUG,
                health_check_log_threshold=10,
                name="stub_runner",
            ),
        )
        self.run_error: Exception | None = None

    async def run(self) -> RunnerResult[UclaRomsBlueprint]:
        if self.run_error is not None:
            raise self.run_error
        self.add_state(ExecutionStatus.COMPLETED)
        return self.result

    def _on_shutdown(self) -> None:
        """Skip the step record and disposition."""


@pytest.fixture
def stub_runner() -> Generator[_StubRunner, None, None]:
    """Yield a `_StubRunner`, restoring the signal handlers it replaced."""
    runner = _StubRunner()
    try:
        yield runner
    finally:
        runner._restore_signal_handlers()


def test_runner_cancel_records_cancelled(stub_runner: _StubRunner) -> None:
    """Verify a cancelled runner records CANCELLED, not FAILED, and stops."""
    stub_runner._cancel()

    assert stub_runner.state.status == ExecutionStatus.CANCELLED
    assert stub_runner._stop_event.is_set()


def test_runner_with_errors_can_shut_down_while_running(
    stub_runner: _StubRunner,
) -> None:
    """Verify a runner that recorded an error stops even though its status is not
    terminal, and one without errors keeps running.
    """
    stub_runner.add_state(ExecutionStatus.RUNNING)
    assert stub_runner.can_shutdown is False

    stub_runner.add_state(ExecutionStatus.RUNNING, ["x"])
    assert stub_runner.can_shutdown is True


async def test_runner_on_iteration_records_a_raising_run_as_failed(
    stub_runner: _StubRunner,
) -> None:
    """Verify an exception from `run` is recorded as FAILED with its message
    instead of escaping the iteration.
    """
    stub_runner.run_error = RuntimeError("model blew up")

    await stub_runner._on_iteration()

    assert stub_runner.state.status == ExecutionStatus.FAILED
    assert "model blew up" in stub_runner.result.errors


@pytest.mark.asyncio
async def test_runner_on_start_passes_build_pins_to_setup(
    sim_runner: UclaRomsRunner, tmp_path: Path
) -> None:
    """The runner stages the simulation with the pin directory of its request."""
    mock_handler = mock.Mock(spec=ExecutionHandler, status=ExecutionStatus.COMPLETED)
    mock_simulation = mock.Mock(
        run=mock.Mock(return_value=mock_handler), initial_conditions=None
    )
    sim_runner.request.build_pins = tmp_path / "build-pins"

    with (
        mock.patch.object(sim_runner, "_on_shutdown", mock.Mock()),
        mock.patch.object(sim_runner, "run", mock.AsyncMock()),
        mock.patch.object(sim_runner, "simulation", mock_simulation),
    ):
        await sim_runner.execute()

    mock_simulation.setup.assert_called_once_with(
        clobber=False, build_reuse=BuildReuse(pins_dir=tmp_path / "build-pins")
    )


@pytest.mark.asyncio
@pytest.mark.parametrize(
    ("resume", "stop_during", "expected_calls"),
    [
        (False, None, []),
        (False, "setup", ["setup"]),
        (False, "build", ["setup", "build"]),
        (False, "pre_run", ["setup", "build", "pre_run"]),
        (True, None, []),
        (True, "attach", ["attach"]),
    ],
)
async def test_runner_on_start_stops_at_the_next_step_after_a_stop(
    sim_runner: UclaRomsRunner,
    resume: bool,
    stop_during: str | None,
    expected_calls: list[str],
) -> None:
    """A stop before start-up, or one that arrives during a start-up step, ends
    start-up at the next check: nothing later runs and the model is not launched.
    The progress marker says `staged` only when the pre-run or attach finished,
    and `started` otherwise, so the next `--resume` does not attach to a working
    directory that was never set up.
    """
    sim_runner.request.resume = resume
    mock_simulation = mock.Mock(initial_conditions=None)

    def stop(*args: t.Any, **kwargs: t.Any) -> None:
        sim_runner._handle_signal(signal.SIGTERM, None)

    if stop_during is None:
        sim_runner._handle_signal(signal.SIGTERM, None)
    else:
        getattr(mock_simulation, stop_during).side_effect = stop

    with (
        mock.patch.object(sim_runner, "_on_shutdown", mock.Mock()),
        mock.patch.object(sim_runner, "run", mock.AsyncMock()) as mock_runner_run,
        mock.patch.object(sim_runner, "simulation", mock_simulation),
    ):
        await sim_runner.execute()

    assert [c[0] for c in mock_simulation.method_calls] == expected_calls
    mock_runner_run.assert_not_called()
    progress = read_step_progress(sim_runner.blueprint.effective_working_dir)
    assert progress is not None
    staged = stop_during in ("pre_run", "attach")
    assert progress.phase == ("staged" if staged else "started")


@pytest.mark.parametrize("resume", [False, True])
def test_runner_on_start_does_nothing_when_stopped_before_setup(
    sim_runner: UclaRomsRunner, resume: bool
) -> None:
    """A stop that arrives while the runner creates its start-up state ends
    `_on_start` before it sets up or attaches the simulation.
    """
    sim_runner.request.resume = resume
    mock_simulation = mock.Mock(initial_conditions=None)
    sim_runner._handle_signal(signal.SIGTERM, None)

    with mock.patch.object(sim_runner, "simulation", mock_simulation):
        sim_runner._on_start()

    assert mock_simulation.method_calls == []
