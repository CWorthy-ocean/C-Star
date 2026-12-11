"""Tests for the `cstar run schemas` and `cstar workplan schemas` commands and
the shared schema writer.
"""

import json
from pathlib import Path

import pytest
import typer
from typer.testing import CliRunner

import cstar
from cstar.applications.core import get_application
from cstar.applications.hello_world import HelloWorldBlueprint
from cstar.base.utils import generate_schema_ref
from cstar.cli.blueprint.schemas import all_applications, generate_schema
from cstar.cli.common import write_model_schema
from cstar.cli.run.schemas import CMD_NAME
from cstar.cli.run.schemas import app as app_schemas
from cstar.cli.workplan.schemas import CMD_NAME as WP_CMD_NAME
from cstar.cli.workplan.schemas import app as app_wp_schemas
from cstar.orchestration.manifest import RunManifest, StepProgress, StepRecord
from cstar.orchestration.models import Workplan

# a sub-app with one command is invoked without its name; a group needs a parent
app_run = typer.Typer()
app_run.add_typer(app_schemas)


def test_run_schemas_writes_every_schema(tmp_path: Path) -> None:
    """Verify every schema is written, versioned, as JSON schema documents."""
    output = tmp_path / "out" / "run"

    result = CliRunner().invoke(app_run, [CMD_NAME, output.as_posix()], color=False)

    assert result.exit_code == 0, result.output
    expected = {
        f"run_manifest_schema.{RunManifest.model_fields['schema_version'].default}.json",
        f"step_record_schema.{StepRecord.model_fields['schema_version'].default}.json",
        f"step_progress_schema.{StepProgress.model_fields['schema_version'].default}.json",
    }
    assert {p.name for p in output.iterdir()} == expected
    for name in expected:
        assert name in " ".join(result.output.split())
        schema = json.loads((output / name).read_text())
        assert "properties" in schema


def test_the_published_step_progress_schema_matches_the_model(tmp_path: Path) -> None:
    """Verify the step progress marker schema in `docs/schemas/run` is the model's."""
    version = StepProgress.model_fields["schema_version"].default
    name = f"step_progress_schema.{version}.json"
    repo_root = Path(cstar.__file__).resolve().parents[1]

    write_model_schema(StepProgress, tmp_path / name)

    published = repo_root / "docs" / "schemas" / "run" / name
    assert json.loads(published.read_text()) == json.loads(
        (tmp_path / name).read_text()
    )


def test_write_model_schema_creates_the_directory(tmp_path: Path) -> None:
    """Verify the writer makes missing parents and ends the file with a newline."""
    path = tmp_path / "a" / "b" / "schema.json"

    assert write_model_schema(RunManifest, path) == path
    assert path.read_text().endswith("}\n")


def test_generate_schema_keeps_its_layout(tmp_path: Path) -> None:
    """Verify the blueprint schema is still written under its application's directory."""
    path = generate_schema(HelloWorldBlueprint, tmp_path)

    assert path.parent == tmp_path / "hello_world"
    assert path.name.startswith("hello_world_schema.")
    assert "properties" in json.loads(path.read_text())


@pytest.mark.parametrize("app_name", all_applications())
def test_current_blueprint_schema_is_published(app_name: str) -> None:
    """Verify each built-in application's current blueprint schema is published
    where the `$schema` header of the blueprints it writes points.
    """
    version = get_application(app_name).schema_version
    published = generate_schema_ref(app_name, version).split("/docs/schemas/bp/")[1]

    repo_root = Path(cstar.__file__).resolve().parents[1]
    assert (repo_root / "docs" / "schemas" / "bp" / published).is_file()


def test_workplan_schemas_writes_the_current_version(tmp_path: Path) -> None:
    """Verify `cstar workplan schemas` writes the workplan schema named for the
    version on the model.
    """
    app_wp = typer.Typer()
    app_wp.add_typer(app_wp_schemas)
    output = tmp_path / "wp"

    result = CliRunner().invoke(app_wp, [WP_CMD_NAME, output.as_posix()], color=False)

    assert result.exit_code == 0, result.output
    version = Workplan.model_fields["schema_version"].default
    schema = json.loads((output / f"workplan_schema.{version}.json").read_text())
    assert schema["properties"]["schema_version"]["default"] == version
