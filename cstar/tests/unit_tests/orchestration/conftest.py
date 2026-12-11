import json
import os
import shutil
import textwrap
import typing as t
from collections.abc import AsyncGenerator, Callable, Generator
from datetime import datetime
from pathlib import Path
from unittest import mock

import pytest

from cstar.applications.ucla_roms.models import UclaRomsBlueprint
from cstar.base.env import ENV_CSTAR_RUNID
from cstar.execution import file_system
from cstar.execution.file_system import (
    JobFileSystemManager,
    StateDirectoryManager,
)
from cstar.orchestration.launch.local import LocalHandle
from cstar.orchestration.models import Application, RunRef, Step, Workplan
from cstar.orchestration.orchestration import LiveStep, ProcessHandle, Status, Task
from cstar.orchestration.serialization import deserialize
from cstar.orchestration.state import StateRepository
from cstar.orchestration.tracking import TrackingRepository, WorkplanRun
from cstar.tests.unit_tests.orchestration.manifest_runs import write_identity


@pytest.fixture
def fake_blueprint_path(tmp_path: Path) -> Path:
    """Create an empty blueprint yaml file.

    Parameters
    ----------
    tmp_path : Path
        Unique path for test-specific files
    """
    path = tmp_path / "blueprint.yml"
    path.touch()
    return path


@pytest.fixture
def gen_fake_steps(tmp_path: Path) -> Callable[[int], Generator[Step, None, None]]:
    """Create fake steps for testing purposes.

    Parameters
    ----------
    tmp_path : Path
        Unique path for test-specific files
    """

    def _gen_fake_steps(num_steps: int) -> Generator[Step, None, None]:
        """Create `num_steps` fake steps."""
        for i in range(num_steps):
            step_name = f"step-{i:03d}"
            app_name = f"app-{i:03d}"
            path = tmp_path / f"dummy-blueprint-{i:03d}.yml"
            path.touch()

            yield Step(
                name=step_name,
                application=app_name,
                blueprint=path,
            )

    return _gen_fake_steps


@pytest.fixture
def complete_workplan_template_input() -> dict[str, t.Any]:
    """Create a dictionary containing all attributes required to deserialize
    a valid workplan, each populated with a valid value (no steps).
    """
    return {
        "name": "test-workplan",
        "description": "This is the description of my test workplan",
        "state": "draft",
        "compute_environment": {
            "scheduler": {"max_walltime": "00:10:00"},
        },
        "runtime_vars": ["var1", "var2"],
        "steps": [],
    }


@pytest.fixture
def empty_workplan_template_input() -> dict[str, t.Any]:
    """Create a dictionary containing all attributes required to deserialize
    a valid workplan, but with each field being an empty or unset value.
    """
    return {
        "name": "",
        "description": "",
        "state": "",
        "compute_environment": {},
        "runtime_vars": [],
        "steps": [],
    }


@pytest.fixture
def complete_blueprint_template_input() -> dict[str, t.Any]:
    """Create a dictionary containing all attributes required to deserialize
    a valid blueprint, each populated with a valid value.
    """
    return {
        "name": "Test Blueprint",
        # "description": "This is the description of my test workplan",
        # "state": "draft",
        # "compute_environment": {
        #     "num_nodes": 4,
        #     "num_cpus_per_process": 16,
        # },
        # "runtime_vars": ["var1", "var2"],
        # "steps": [],
    }


@pytest.fixture
def empty_blueprint_template_input() -> dict[str, t.Any]:
    """Create a dictionary containing all attributes required to deserialize
    a valid blueprint, but with each field being an empty or unset value.
    """
    return {
        "name": "",
        # "description": "",
        # "state": "",
        # "compute_environment": {},
        # "runtime_vars": [],
        # "steps": [],
    }


@pytest.fixture
def workplan_schema_path(tmp_path: Path) -> Path:
    """Create a schema file that can be referenced in a yaml document."""
    # yaml-language-server: $schema=/this/path.json
    path = tmp_path / "schema.json"
    schema = json.dumps(Workplan.model_json_schema())
    path.write_text(schema)
    return path


@pytest.fixture
def blueprint_schema_path(tmp_path: Path) -> Path:
    """Create a schema file that can be referenced in a yaml document."""
    # yaml-language-server: $schema=/this/path.json
    path = tmp_path / "schema.json"
    schema = json.dumps(UclaRomsBlueprint.model_json_schema())
    path.write_text(schema)
    return path


@pytest.fixture
def fill_workplan_template(
    empty_workplan_template_input: dict[str, t.Any],
    workplan_schema_path: Path,
) -> Callable[[dict[str, t.Any]], str]:
    """Create a function to populate a raw workplan yaml document template."""

    def _get_workplan_template(
        input_data: dict[str, t.Any],
        list_form: int = 0,
    ) -> str:
        """Populate the template with the supplied data."""
        dedent = "                "  # depth of populated dedent below...
        l1_indent = " " * 4
        # l2_indent = l1_indent * 2

        fill_vals = empty_workplan_template_input

        if "name" in input_data:
            fill_vals["name"] = input_data["name"]
        if "description" in input_data:
            fill_vals["description"] = input_data["description"]
        if "state" in input_data:
            fill_vals["state"] = input_data["state"]

        for dict_key in ["compute_environment"]:
            user_supplied = input_data.get(dict_key, "")

            if user_supplied:
                clauses = [
                    f"{dedent}{l1_indent}{k}: {v}" for k, v in user_supplied.items()
                ]
                clause = "\n" + "\n".join(clauses)
            else:
                clause = " {}"

            fill_vals[dict_key] = clause

        rtvs = input_data.get("runtime_vars", [])
        if list_form == 0:
            fill_vals["runtime_vars"] = f"[{', '.join(rtvs)}]"
        elif list_form == 1:
            fill_vals["runtime_vars"] = "\n" + "\n".join(
                f"{dedent}{l1_indent}- {rtv}" for rtv in rtvs
            )

        # NOTE: using __file__ for blueprint path to give an existing path to pass validator
        steps_str = textwrap.dedent(
            f"""\
            steps:
                - name: Test Step
                  application: roms_marbl
                  depends_on: []
                  blueprint: {__file__}
                  blueprint_overrides: {{}}
                  workflow_overrides:
                      segment_length: 16
                  compute_overrides:
                      scheduler:
                          max_walltime: 00:10:00
                          num_nodes: 4
                - name: Test Another Step
                  application: roms_marbl
                  depends_on: []
                  blueprint: {__file__}
                  blueprint_overrides: {{}}
                  workflow_overrides:
                      segment_length: 16
                  compute_overrides:
                      scheduler:
                          max_walltime: 00:05:00
                          num_nodes: 2
            """,
        )

        if input_data.get("steps", ""):
            steps: list[dict[str, t.Any]] = input_data["steps"]
            steps_str = "steps:\n" if steps else "steps: []\n"

            for step in steps:
                steps_str += textwrap.dedent(f"""\
                    - name: {step["name"]}
                      application: {step["application"]}
                      depends_on: []
                      blueprint: {step["blueprint"]}
                      blueprint_overrides: {{}}
                """)

        populated = (
            textwrap.dedent(
                f"""\
                # yaml-language-server: $schema={workplan_schema_path.as_posix()}
                name: {fill_vals["name"]}
                description: {fill_vals["description"]}
                state: {fill_vals["state"]}
                compute_environment: {fill_vals["compute_environment"]}
                    # num_nodes: 4
                    # num_cpus_per_process: 16
                runtime_vars: {fill_vals.get("runtime_vars", "")}
                """,
            )
            + steps_str
        )

        print(f"populated workplan template:\n{populated}\n")

        return populated

    return _get_workplan_template


@pytest.fixture
def fill_blueprint_template(
    empty_workplan_template_input: dict[str, t.Any],
    blueprint_schema_path: Path,
) -> Callable[[dict[str, t.Any]], str]:
    """Create a function to populate a raw workplan yaml document template."""

    def _get_blueprint_template(
        input_data: dict[str, t.Any],
        list_form: int = 0,
    ) -> str:
        """Populate the template with the supplied data."""
        dedent = "            "  # depth of populated dedent below...
        l1_indent = " " * 4
        # l2_indent = l1_indent * 2

        fill_vals = empty_workplan_template_input

        if "name" in input_data:
            fill_vals["name"] = input_data["name"]
        if "description" in input_data:
            fill_vals["description"] = input_data["description"]
        if "state" in input_data:
            fill_vals["state"] = input_data["state"]

        for dict_key in ["compute_environment"]:
            user_supplied = input_data.get(dict_key, "")

            if user_supplied:
                clauses = [
                    f"{dedent}{l1_indent}{k}: {v}" for k, v in user_supplied.items()
                ]
                clause = "\n" + "\n".join(clauses)
            else:
                clause = " {}"

            fill_vals[dict_key] = clause

        rtvs = input_data.get("runtime_vars", [])
        if list_form == 0:
            fill_vals["runtime_vars"] = f"[{', '.join(rtvs)}]"
        elif list_form == 1:
            fill_vals["runtime_vars"] = "\n" + "\n".join(
                f"{dedent}{l1_indent}- {rtv}" for rtv in rtvs
            )

        # NOTE: using __file__ for blueprint path to give an existing path to pass validator
        populated = textwrap.dedent(
            f"""\
            # yaml-language-server: $schema={blueprint_schema_path.as_posix()}
            name: {fill_vals["name"]}
            description: This is the description of my test blueprint
            application: roms_marbl
            state: draft
            valid_start_date: 2020-01-01 00:00:00
            valid_end_date: 2020-02-01 00:00:00
            schema_version: 2.0.0
            working_dir: .
            code:
              roms:
                location: https://github.com/CWorthy-ocean/ucla-roms.git
                branch: main
                filter: null
              run_time:
                location: https://github.com/CWorthy-ocean/ucla-roms.git
                branch: main
                filter: null
              compile_time:
                location: https://github.com/CWorthy-ocean/ucla-roms.git
                branch: main
                filter: null
              marbl: null
            forcing:
              boundary:
                data:
                  - location: http://mockdoc.com/partitioning1.nc
                    hash: abc
                  - location: http://mockdoc.com/partitioning2.nc
                    hash: pqr
                  - location: http://mockdoc.com/partitioning3.nc
                    hash: xyz
              surface:
                documentation: http://mockdoc.com/partitioning
                locked: false
                data:
                  - location: http://mockdoc.com/partitioning.nc
                    hash: abc123
              corrections:
                documentation: http://mockdoc.com/partitioning
                locked: false
                data:
                  - location: http://mockdoc.com/partitioning.nc
                    hash: abc123
              tidal:
                documentation: http://mockdoc.com/partitioning
                locked: false
                data:
                  location: http://mockdoc.com/partitioning.nc
                  hash: abc123
              river:
                documentation: http://mockdoc.com/partitioning
                locked: false
                data:
                  location: http://mockdoc.com/partitioning.nc
                  hash: abc123
            partitioning:
              documentation: http://mockdoc.com/partitioning
              hash: null
              locked: false
              n_procs_x: 16
              n_procs_y: 8
            runtime_params:
              documentation: http://mockdoc.com/runtime-params
              hash: null
              locked: false
              start_date: 2020-01-01 00:00:00
              end_date: 2020-01-02 00:00:00
              checkpoint_frequency: 1d
            grid:
              documentation: http://mockdoc.com/model-params
              data:
                location: http://mockdoc.com/grid
            initial_conditions:
              data:
                location: http://mockdoc.com/grid
            namelist_overrides:
              time_stepping:
                dt: 1
            """,
        )

        print(f"populated blueprint template:\n{populated}\n")

        return populated

    return _get_blueprint_template


@pytest.fixture
def default_blueprint_path() -> str:
    """Return the blueprint path found in template workplans.

    Returns
    -------
    str
    """
    return "~/code/cstar/cstar/additional_files/templates/blueprint.yaml"


@pytest.fixture
def single_step_workplan(
    tmp_path: Path,
    bp_templates_dir: Path,
) -> Workplan:
    """Generate a workplan that contains a single step.

    Parameters
    ----------
    tmp_path : Path
        Temporary directory for test outputs
    bp_templates_dir : Path
        Fixture returning the path to the directory containing blueprint template files

    Returns
    -------
    Workplan
    """
    bp_tpl_path = bp_templates_dir / "blueprint.yaml"
    default_working_dir = "working_dir: ."

    bp_path = tmp_path / "blueprint.yaml"
    bp_content = bp_tpl_path.read_text()
    bp_content = bp_content.replace(default_working_dir, f"working_dir: {tmp_path}")
    bp_path.write_text(bp_content)

    return Workplan(
        name="single-step-workplan",
        description="A workplan with a single step.",
        steps=[
            Step(
                name="s-00",
                application=Application.UCLA_ROMS,
                blueprint=bp_path,
            ),
        ],
    )


@pytest.fixture
def remote_workplan_uri() -> str:
    """Fixture for returning a URL to a valid remote workplan for testing."""
    return "https://raw.githubusercontent.com/CWorthy-ocean/C-Star/refs/heads/main/cstar/additional_files/templates/wp/workplan.yaml"


@pytest.fixture(autouse=True)
def serve_remote_files(
    wp_templates_dir: Path, monkeypatch: pytest.MonkeyPatch
) -> dict[str, Path]:
    """Answer remote-file downloads from local files, without network access.

    The bundled workplan templates are served for their GitHub `main` URLs, so
    tests run against this checkout's templates instead of whatever `main`
    holds. Tests add other `URL -> local file` entries to the returned dict
    (URLs match case-insensitively). Every other URL is answered with a 404.
    """
    marker = "/c-star/refs/heads/main/cstar/additional_files/templates/wp/"
    served: dict[str, Path] = {}

    def serve(method: str, url: str, **kwargs: t.Any) -> t.Any:
        folded = url.casefold()
        path: Path | None
        if marker in folded:
            path = wp_templates_dir / folded.rsplit("/", maxsplit=1)[1]
        else:
            path = {k.casefold(): v for k, v in served.items()}.get(folded)

        if path is not None and path.is_file():
            return mock.Mock(status_code=200, text=path.read_text())
        return mock.Mock(status_code=404, text="")

    monkeypatch.setattr(file_system, "request", serve)
    return served


@pytest.fixture
def hello_world_default_target() -> str:
    """Return the default target for the hello world blueprint."""
    return "@ankona"


@pytest.fixture
def hello_world_bp_content(hello_world_default_target: str) -> str:
    """Return the minimal content for a HW blueprint.

    Parameters
    ----------
    hello_world_default_target : str
        The default target for the hello world blueprint.
    """
    return textwrap.dedent(f"""\
        name: Say hello to my little friend!
        description: This blueprint says hello to a very nice guy
        application: hello_world
        state: draft
        target: '{hello_world_default_target}'
        schema_version: '1.0.0'
        """)


@pytest.fixture
def hello_world_bp_path(tmp_path: Path, hello_world_bp_content: str) -> Path:
    """Return a fresh copy of the HW blueprint in the current test's temp dir."""
    path = tmp_path / "helloworld.yaml"
    path.write_text(hello_world_bp_content)
    return path


@pytest.fixture
def plotter_v1_0_0_model() -> dict[str, t.Any]:
    return {
        "name": "Plotter Unit Test Blueprint",
        "schema_version": "1.0.0",
        "application": "plotter",
        "description": "plot outputs",
        "output_dir": "~/cstar/wales_plotter/plots-test",
        "state": "draft",
        "input_dir": "~/cstar/wales_toy_blueprint/output",
        "variables": ["ALK", "pH_3D"],
        "time_indices": [-1],
        "s_indices": [0, -1],
        "grid_file_path": "~/cstar/wales_toy_blueprint/input/input_datasets/roms_grd.nc",
        "file_glob": "*bgc*.nc",
    }


@pytest.fixture
def plotter_v2_0_0_model() -> dict[str, t.Any]:
    return {
        "name": "Plotter Unit Test Blueprint",
        "schema_version": "2.0.0",
        "application": "plotter",
        "description": "plot outputs",
        "working_dir": "~/cstar/wales_plotter/plots-test",
        "state": "draft",
        "input_dir": "~/cstar/wales_toy_blueprint/output",
        "variables": ["ALK", "pH_3D"],
        "time_indices": [-1],
        "s_indices": [0, -1],
        "grid_file_path": "~/cstar/wales_toy_blueprint/input/input_datasets/roms_grd.nc",
        "file_glob": "*bgc*.nc",
    }


@pytest.fixture
def plotter_v1_0_0_bp(tmp_path: Path, plotter_v1_0_0_model: dict[str, t.Any]) -> Path:
    content = json.dumps(plotter_v1_0_0_model)

    bp_path = tmp_path / "test-blueprints" / "plotter_1.0.0.json"
    bp_path.parent.mkdir(parents=True, exist_ok=True)
    bp_path.write_text(content)
    return bp_path


@pytest.fixture
def plotter_v2_0_0_bp(tmp_path: Path, plotter_v2_0_0_model: dict[str, t.Any]) -> Path:
    content = json.dumps(plotter_v2_0_0_model)

    bp_path = tmp_path / "test-blueprints" / "plotter_2.0.0.json"
    bp_path.parent.mkdir(parents=True, exist_ok=True)
    bp_path.write_text(content)
    return bp_path


@pytest.fixture(autouse=True)
def mock_env(
    mock_xdg_dirs: dict[str, Path],
    mock_run_id: str,
) -> Generator[tuple[dict[str, Path], str]]:
    """Aggregate all env manipulation fixtures."""
    yield mock_xdg_dirs, mock_run_id


@pytest.fixture(params=["fanout", "linear", "parallel", "single_step"])
def prepared_workplan(
    request: pytest.FixtureRequest,
    wp_templates_dir: Path,
    read_yaml_intercept: None,
) -> tuple[Path, Workplan]:
    """Verify that CLI plan action generates an output image from a workplan.

    Parameters
    ----------
    tmp_path : Path
        Temporary directory for test outputs
    wp_templates_dir: Path
        Fixture returning the path to the directory containing workplan template files
    """
    workplan_name = request.param
    template_file = f"{workplan_name}.yaml"
    wp_path = wp_templates_dir / template_file

    wp = deserialize(wp_path, Workplan)

    return wp_path, wp


@pytest.fixture
async def executed_workplan(
    tmp_path: Path,
    prepared_workplan: tuple[Path, Workplan],
) -> AsyncGenerator[tuple[Path, Workplan, str]]:
    """Create a WorkplanRun record for the prepared workplan."""
    wp_path, wp = prepared_workplan
    fake_run_id = "fake-run-id"

    with mock.patch.dict(os.environ, {ENV_CSTAR_RUNID: fake_run_id}):
        repo = TrackingRepository()
        output_path = tmp_path / "mock-output"
        output_path.mkdir(parents=True, exist_ok=True)
        # the run directory holds the transformed workplan the record derives
        shutil.copy(wp_path, output_path / f"{wp_path.stem}_transformed.yaml")
        write_identity(output_path, fake_run_id, workplan=wp_path)
        wp_run = WorkplanRun(
            output_path=output_path,
            run_id=fake_run_id,
        )
        await repo.put_workplan_run(wp_run)

        mock_get_wp = mock.AsyncMock(return_value=wp_run)

        with (
            mock.patch(
                "cstar.orchestration.tracking.TrackingRepository.get_workplan_run",
                mock_get_wp,
            ),
        ):
            yield wp_path, wp, fake_run_id


@pytest.fixture
async def executed_workplan_with_sideeffects(
    executed_workplan: tuple[Path, Workplan, str],
) -> AsyncGenerator[tuple[Path, Workplan, str]]:
    """Create a WorkplanRun record for the prepared workplan and populate
    the run directories with logs.
    """
    wp_path, wp, fake_run_id = executed_workplan
    root_fsm = JobFileSystemManager(StateDirectoryManager.data_dir())

    for i, step in enumerate(wp.steps):
        step_fsm = root_fsm.get_subtask_manager(step.safe_name)
        step_fsm.prepare()
        log_path = step_fsm.logs_dir / f"{step.safe_name}.out"
        log_path.write_text(f"{step.name} message {i}")

        handle = LocalHandle(
            pid=f"100{i}",
            name=step.name,
            run_id=fake_run_id,
            start_at=datetime.now(),
        )

        run_repo = StateRepository()
        await run_repo.put_sentinel(handle)

    yield wp_path, wp, fake_run_id


@pytest.fixture
async def read_yaml_intercept(
    tmp_path: Path,
    default_blueprint_path: str,
    bp_templates_dir: Path,
) -> AsyncGenerator[None]:
    """Intercept calls to read yaml files from disk to inspect if the content is
    a Workplan that should be modified to enable the test to run.

    If the `default_blueprint_path` is found, an empty blueprint is created
    and the associated `Step` is updated.

    If a relative blueprint path is found, the relative path is rewritten as an
    absolute path. When the relative path does not lead to a local file (e.g. a
    test with a remote workplan), an empty blueprint file is stubbed out.
    """
    import typing as t

    from cstar.orchestration.serialization import read_yaml_to_raw

    default_rm_bp_path = bp_templates_dir / "blueprint.yaml"
    rm_bp_content = default_rm_bp_path.read_text()
    default_hw_bp_path = bp_templates_dir / "hello_world/blueprint.1.0.0.yaml"
    hw_bp_content = default_hw_bp_path.read_text()

    def handle_yaml_read(
        _fn: Callable[[Path], dict[str, t.Any]],
    ) -> Callable[[Path], dict[str, t.Any]]:
        def create_blueprints(path: Path) -> dict[str, t.Any]:
            """When testing with a workplan that references local blueprints that don't exist
            (because it's a test), we will automatically create a blueprint and adjust the
            workplan content to a test-relative path.
            """
            original_dict = _fn(path)

            # if the we're loading a workplan, create test-local blueprints.
            if set(original_dict.keys()).intersection({"steps", "runtime_vars"}):
                steps = original_dict["steps"]
                for step_dict in steps:
                    if str(step_dict["blueprint"]).startswith("."):
                        og_path = Path(step_dict["blueprint"])
                        bp_path = og_path.parent / og_path
                        if not bp_path.exists():
                            bp_path = tmp_path / og_path.name
                        step_dict["blueprint"] = bp_path.resolve()
                    else:
                        bp_path = tmp_path / "blueprint.yaml"
                        step_dict["blueprint"] = bp_path

                    bp_path = step_dict["blueprint"]
                    if step_dict["application"] == "hello_world":
                        bp_path.write_text(hw_bp_content)
                    else:
                        # default to ucla_roms blueprint ....
                        bp_path.write_text(rm_bp_content)
            # else:
            return original_dict

        return create_blueprints

    with mock.patch(
        "cstar.orchestration.serialization.read_yaml_to_raw",
        side_effect=handle_yaml_read(read_yaml_to_raw),
    ):
        yield


EXTERNAL_TOKEN: t.Final[str] = "outer@spinup"
"""The token naming the external step in `external_workplan`."""

ExternalTaskFactory = Callable[[Status], Task[ProcessHandle]]
"""Builds a task standing in for a step of another run, in a given status."""


@pytest.fixture
def external_task(tmp_path: Path, hello_world_bp_path: Path) -> ExternalTaskFactory:
    """Create a factory fabricating the task of a step of another run.

    Parameters
    ----------
    tmp_path : Path
        Temporary directory for test outputs.
    hello_world_bp_path : Path
        Fixture returning the path to a hello-world blueprint file.
    """

    def _make(status: Status) -> Task[ProcessHandle]:
        step = LiveStep(
            name="outer",
            application="hello_world",
            blueprint=hello_world_bp_path.as_posix(),
            working_dir=tmp_path / "spinup" / "outer",
        )
        handle = ProcessHandle(
            pid="9001",
            name="outer",
            run_id="spinup",
            launcher_name="slurm",
            status=status,
        )
        return Task(step=step, handle=handle)

    return _make


@pytest.fixture
def external_workplan(hello_world_bp_path: Path) -> Workplan:
    """A workplan whose steps `first` and `second` depend on `outer@spinup`,
    `second` also on `first`.

    Parameters
    ----------
    hello_world_bp_path : Path
        Fixture returning the path to a hello-world blueprint file.
    """
    bp = hello_world_bp_path.as_posix()
    return Workplan(
        name="consumer",
        description="Depends on a step of another run.",
        runs={"spinup": RunRef(run_id="spinup")},
        steps=[
            Step(
                name="first",
                application="hello_world",
                blueprint=bp,
                depends_on=[EXTERNAL_TOKEN],
            ),
            Step(
                name="second",
                application="hello_world",
                blueprint=bp,
                depends_on=["first", EXTERNAL_TOKEN],
            ),
        ],
    )
