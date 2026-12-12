import os
import shlex
import shutil
import typing as t
from pathlib import Path
from unittest import mock

import pytest
from pydantic import ValidationError

from cstar.applications.ucla_roms.models import UclaRomsBlueprint
from cstar.applications.ucla_roms.transforms import ContinuanceDirective
from cstar.entrypoint.utils import (
    ARG_BUILD_PINS,
    ARG_CLOBBER,
    ARG_DIRECTIVES_URI_LONG,
    ARG_PRE_RUN,
    ARG_REBUILD_REQUEST,
    ARG_RESUME,
    ARG_STEP,
)
from cstar.orchestration.adapter import (
    StepToPlaceholderAdapter,
    StepToRunRequestAdapter,
)
from cstar.orchestration.models import (
    KEY_BUILD_PINS,
    KEY_CLOBBER,
    KEY_PRE_RUN,
    KEY_REBUILD,
    KEY_RESUME,
    Application,
)
from cstar.orchestration.orchestration import LiveStep, RunRequestCommandFormatter
from cstar.orchestration.serialization import deserialize
from cstar.roms.file_system import RomsFileSystemManager


@pytest.mark.parametrize(
    ("target_application"),
    [
        Application.UCLA_ROMS,
        Application.HELLO_WORLD,
    ],
)
def test_converter_defaults(
    tmp_path: Path,
    target_application: Application,
) -> None:
    """Verify that the registration of a converter is not required for the default apps.

    Parameters
    ----------
    tmp_path : Path
        Temporary path fixture for writing per-test outputs.
    target_application: Application
        The application type to locate a mapping for
    """
    bp_path = tmp_path / "blueprint.yaml"
    bp_path.touch()

    step = LiveStep(
        name="test step",
        application=target_application,
        blueprint=bp_path,
        working_dir=tmp_path / "unit-test-work-dir",
    )

    # confirm a command was returned
    adapter = StepToRunRequestAdapter()
    assert adapter.adapt(step)


@pytest.mark.parametrize(
    ("target_application"),
    [
        Application.UCLA_ROMS,
        Application.HELLO_WORLD,
    ],
)
def test_converter_steptoplaceholderadapter(
    tmp_path: Path,
    target_application: Application,
) -> None:
    """Verify that the placeholder adapter produces a placeholder script
    instead of the original command.

    Parameters
    ----------
    tmp_path : Path
        Temporary path fixture for writing per-test outputs.
    target_application: Application
        The application type to locate a mapping for
    """
    bp_path = tmp_path / "blueprint.yaml"
    bp_path.touch()

    step = LiveStep(
        name="test step",
        application=target_application,
        blueprint=bp_path,
        working_dir=tmp_path / "unit-test-work-dir",
    )

    adapter = StepToPlaceholderAdapter()
    ph_request = adapter.adapt(step)

    # confirm placeholder executes an alternative script
    ph_command = RunRequestCommandFormatter().format(ph_request)
    assert ph_command == f"sh {step.fsm.run_dir / adapter.SCRIPTFILE_NAME}"

    # confirm the placeholder script was written
    ph_path = Path(ph_command.split(" ", maxsplit=1)[1])
    assert ph_path.exists()

    # confirm the original script is documented in placeholder
    cmd_adapter = StepToRunRequestAdapter()
    cmd_request = cmd_adapter.adapt(step)
    cmd = RunRequestCommandFormatter().format(cmd_request)

    ph_content = ph_path.read_text()
    assert f"replacing: {cmd}" in ph_content


def test_convert_step_with_directives(
    preprocessable_roms_livestep: LiveStep,
) -> None:
    """Verify that a Step containing directives in it's configuration results in
    the directive file being created and passed as an argument in the command.

    Parameters
    ----------
    preprocessable_roms_livestep: LiveStep
        A `LiveStep` preconfigured with a continue-from preprocessing directive.
    """
    step = preprocessable_roms_livestep
    bp_path = str(step.blueprint_path)

    result = StepToRunRequestAdapter().adapt(step)

    # confirm the parameter is sent
    assert ARG_DIRECTIVES_URI_LONG in result.command

    # confirm the run request includes the directives
    cmd = RunRequestCommandFormatter().format(result)

    dir_path = cmd.split(ARG_DIRECTIVES_URI_LONG)[1].split(" ", maxsplit=1)[0]
    assert bp_path in cmd, "The blueprint path should be unchanged"
    assert Path(dir_path).exists()


def test_convert_step_to_preprocessed_roms_sim_no_reset_files(
    preprocessable_roms_livestep: LiveStep,
) -> None:
    """Verify that a Step containing directives in it's configuration specifying
    a directory that does not include any reset files results in an exception.

    Parameters
    ----------
    preprocessable_roms_livestep: LiveStep
        A `LiveStep` preconfigured with a continue-from preprocessing directive.
    """
    step = preprocessable_roms_livestep

    # delete any mocked reset files to trigger validation failure
    assert step.working_dir, "Fixture failed to set `working_dir` on step"
    fsm = RomsFileSystemManager(step.working_dir)
    shutil.rmtree(fsm.output_dir, ignore_errors=True)
    fsm.output_dir.mkdir(parents=True)

    assert not step.blueprint_overrides, "Empty overrides expected"
    assert step.working_dir, "Ensure fixture sets workdir"

    config = {ContinuanceDirective.KEY_PATH: fsm.output_dir}

    with pytest.raises(FileNotFoundError, match="No restart files"):
        _ = ContinuanceDirective(config)


def test_continuance_transform(
    preprocessable_roms_livestep: LiveStep,
) -> None:
    """Verify that the `ContinuanceTransform` materially modifies blueprint content
    to include a path to an initial conditions file located in the directory
    passed to the transform.

    Parameters
    ----------
    preprocessable_roms_livestep: LiveStep
        A `LiveStep` preconfigured with a continue-from preprocessing directive.
    """
    step = preprocessable_roms_livestep
    assert not step.blueprint_overrides, "Empty overrides expected"
    assert step.working_dir, "Ensure fixture sets workdir"

    bp_path_before = step.blueprint_path
    fsm = RomsFileSystemManager(step.working_dir)

    original_bp = deserialize(bp_path_before, UclaRomsBlueprint)
    assert original_bp.initial_conditions.data, "data list is unexpectedly empty"
    original_ic = original_bp.initial_conditions.data[0].location

    trx = ContinuanceDirective(
        config={ContinuanceDirective.KEY_PATH: str(fsm.output_dir)}
    )

    transformed_step = next(iter(trx(step)), None)
    assert transformed_step, "Transform didn't return a transformed step"

    # confirm overrides aren empty after the transformation is applied
    assert not transformed_step.blueprint_overrides

    # confirm the blueprint path is changed
    bp_path_after = transformed_step.blueprint_path
    assert bp_path_after != bp_path_before, "New step must reference a new blueprint"

    # confirm the path includes a suffix specified by the transform
    assert ContinuanceDirective.suffix() in str(bp_path_after)

    bp = deserialize(bp_path_after, UclaRomsBlueprint)
    assert bp.initial_conditions.data, "data list is unexpectedly empty"

    # confirm the location has been swapped to match the fixture
    transformed_ic = Path(str(bp.initial_conditions.data[0].location))
    assert str(original_ic) != str(transformed_ic)

    # confirm the path has been expanded and resolved
    assert transformed_ic.expanduser().resolve() == transformed_ic


def test_adapt_appends_clobber_for_targeted_step(tmp_path: Path) -> None:
    """Verify `--clobber` is appended when the step's `workflow_overrides`
    mark it for per-step clobber.
    """
    bp_path = tmp_path / "blueprint.yaml"
    bp_path.touch()

    step = LiveStep(
        name="test step",
        application=Application.HELLO_WORLD,
        blueprint=bp_path,
        working_dir=tmp_path / "unit-test-work-dir",
        workflow_overrides={KEY_CLOBBER: True},
    )

    with mock.patch.dict(os.environ, {}, clear=True):
        request = StepToRunRequestAdapter().adapt(step)

    assert ARG_CLOBBER in request.command


def test_adapt_omits_clobber_for_untargeted_step(tmp_path: Path) -> None:
    """Verify `--clobber` is not appended when the step's `workflow_overrides`
    do not mark it for per-step clobber.
    """
    bp_path = tmp_path / "blueprint.yaml"
    bp_path.touch()

    step = LiveStep(
        name="test step",
        application=Application.HELLO_WORLD,
        blueprint=bp_path,
        working_dir=tmp_path / "unit-test-work-dir",
    )

    with mock.patch.dict(os.environ, {}, clear=True):
        request = StepToRunRequestAdapter().adapt(step)

    assert ARG_CLOBBER not in request.command


def test_adapt_appends_resume_for_targeted_step(tmp_path: Path) -> None:
    """Verify `--resume` is appended when the step's `workflow_overrides`
    mark it for resume.
    """
    bp_path = tmp_path / "blueprint.yaml"
    bp_path.touch()

    step = LiveStep(
        name="test step",
        application=Application.HELLO_WORLD,
        blueprint=bp_path,
        working_dir=tmp_path / "unit-test-work-dir",
        workflow_overrides={KEY_RESUME: True},
    )

    request = StepToRunRequestAdapter().adapt(step)

    assert ARG_RESUME in request.command
    assert ARG_CLOBBER not in request.command


def test_adapt_omits_resume_for_untargeted_step(tmp_path: Path) -> None:
    """Verify `--resume` is not appended when the step's `workflow_overrides`
    do not mark it for resume.
    """
    bp_path = tmp_path / "blueprint.yaml"
    bp_path.touch()

    step = LiveStep(
        name="test step",
        application=Application.HELLO_WORLD,
        blueprint=bp_path,
        working_dir=tmp_path / "unit-test-work-dir",
    )

    request = StepToRunRequestAdapter().adapt(step)

    assert ARG_RESUME not in request.command


def test_clobber_and_resume_are_mutually_exclusive(tmp_path: Path) -> None:
    """Verify a step cannot be marked for both clobber and resume, so the
    generated command can never carry both `--clobber` and `--resume`.
    """
    bp_path = tmp_path / "blueprint.yaml"
    bp_path.touch()

    with pytest.raises(ValidationError, match="mutually exclusive"):
        LiveStep(
            name="test step",
            application=Application.HELLO_WORLD,
            blueprint=bp_path,
            working_dir=tmp_path / "unit-test-work-dir",
            workflow_overrides={KEY_CLOBBER: True, KEY_RESUME: True},
        )


@pytest.mark.parametrize("pre_run", [True, False])
def test_adapt_appends_pre_run_iff_step_is_pre_run(
    tmp_path: Path, pre_run: bool
) -> None:
    """Verify `--pre-run` is appended exactly when the step's
    `workflow_overrides` mark it for pre-run.
    """
    bp_path = tmp_path / "blueprint.yaml"
    bp_path.touch()

    step = LiveStep(
        name="test step",
        application=Application.HELLO_WORLD,
        blueprint=bp_path,
        working_dir=tmp_path / "unit-test-work-dir",
        workflow_overrides={KEY_PRE_RUN: True} if pre_run else {},
    )

    request = StepToRunRequestAdapter().adapt(step)

    assert (ARG_PRE_RUN in request.command) is pre_run


@pytest.mark.parametrize("step_name", ["A", "Spin Up", "it's here"])
def test_convert_step_passes_its_name(tmp_path: Path, step_name: str) -> None:
    """Verify the step's name follows the blueprint path and survives rendering.

    Parameters
    ----------
    tmp_path : Path
        Temporary path fixture for writing per-test outputs.
    step_name : str
        The name of the step; may hold spaces or quotes.
    """
    bp_dir = tmp_path / "with space"
    bp_dir.mkdir()
    bp_path = bp_dir / "blueprint.yaml"
    bp_path.touch()
    step = LiveStep(
        name=step_name,
        application=Application.HELLO_WORLD,
        blueprint=bp_path,
        working_dir=tmp_path / "unit-test-work-dir",
    )

    request = StepToRunRequestAdapter().adapt(step)

    assert request.command[3:6] == [str(bp_path), ARG_STEP, step_name]
    rendered = RunRequestCommandFormatter().format(request)
    assert shlex.split(rendered) == request.command


def _pins_command(tmp_path: Path, overrides: dict[str, t.Any]) -> list[str]:
    """Adapt a step carrying `overrides` and return its command."""
    bp_path = tmp_path / "blueprint.yaml"
    bp_path.touch()

    step = LiveStep(
        name="test step",
        application=Application.UCLA_ROMS,
        blueprint=bp_path,
        working_dir=tmp_path / "unit-test-work-dir",
        workflow_overrides=overrides,
    )
    return list(StepToRunRequestAdapter().adapt(step).command)


def test_adapt_appends_build_pins(tmp_path: Path) -> None:
    """Verify `--build-pins <dir>` is appended for a step with the override."""
    command = _pins_command(tmp_path, {KEY_BUILD_PINS: "/runs/r1/build-pins"})

    assert command[command.index(ARG_BUILD_PINS) + 1] == "/runs/r1/build-pins"


def test_adapt_omits_build_pins_without_override(tmp_path: Path) -> None:
    """Verify `--build-pins` is not appended when the step has no such override."""
    assert ARG_BUILD_PINS not in _pins_command(tmp_path, {})


def test_adapt_omits_build_pins_for_resumed_step(tmp_path: Path) -> None:
    """Verify a resumed step gets `--resume` and no `--build-pins`."""
    command = _pins_command(
        tmp_path, {KEY_BUILD_PINS: "/runs/r1/build-pins", KEY_RESUME: True}
    )

    assert ARG_RESUME in command
    assert ARG_BUILD_PINS not in command


def test_adapt_appends_rebuild_request(tmp_path: Path) -> None:
    """Verify `--rebuild-request <id>` is appended for a step with the override."""
    command = _pins_command(tmp_path, {KEY_REBUILD: "abc123"})

    assert command[command.index(ARG_REBUILD_REQUEST) + 1] == "abc123"


def test_adapt_omits_rebuild_request_without_override_or_when_resumed(
    tmp_path: Path,
) -> None:
    """Verify no `--rebuild-request` is appended without the override, nor to a
    resumed step.
    """
    assert ARG_REBUILD_REQUEST not in _pins_command(tmp_path, {})
    resumed = _pins_command(tmp_path, {KEY_REBUILD: "abc123", KEY_RESUME: True})
    assert ARG_RESUME in resumed
    assert ARG_REBUILD_REQUEST not in resumed
