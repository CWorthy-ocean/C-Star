from importlib import resources
from pathlib import Path
from typing import Any

import pytest
import yaml
from click.testing import Result
from typer.testing import CliRunner

from cstar.applications.forge.blueprint import ForgeBlueprint
from cstar.applications.forge.stack import PIN_COMMAND
from cstar.cli.blueprint.pin import COMMAND_PIN, app
from cstar.entrypoint.utils import ARG_CLOBBER, ARG_ROMS_TOOLS

INSTALLED = "5.5.0"


def bundled(*parts: str) -> str:
    """Return the text of a bundled blueprint."""
    root = resources.files("cstar.catalog.bundled.blueprints")
    return root.joinpath(*parts).read_text()


@pytest.fixture
def forge_bp(tmp_path: Path) -> Path:
    path = tmp_path / "forge.yaml"
    path.write_text(bundled("forge", "wio-toy-simple.yaml"))
    return path


@pytest.fixture(autouse=True)
def installed(monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.setattr(
        "cstar.applications.forge.stack.installed_roms_tools", lambda: INSTALLED
    )


def run_pin(path: Path, *extra: str) -> Result:
    return CliRunner().invoke(app, [str(path), *extra], color=False)


def mapping(path: Path) -> dict[str, Any]:
    return yaml.safe_load(path.read_text())


def test_command_names() -> None:
    assert PIN_COMMAND == f"cstar blueprint {COMMAND_PIN}"
    result = CliRunner().invoke(app, ["--help"], color=False)
    assert ARG_ROMS_TOOLS in result.stdout


def test_default_pins_installed_version(forge_bp: Path) -> None:
    result = run_pin(forge_bp)

    assert result.exit_code == 0, result.output
    assert "was not pinned" in result.stdout
    assert ARG_CLOBBER in result.stdout
    bp = ForgeBlueprint.from_yaml(forge_bp)
    assert bp.code.roms_tools is not None
    assert bp.code.roms_tools.version == INSTALLED
    assert bp.integrity_problem() is None
    assert bp.provenance.generated_by is not None
    assert bp.provenance.generated_by.tool == PIN_COMMAND


def test_explicit_version_and_repin_reports_old_pin(forge_bp: Path) -> None:
    assert run_pin(forge_bp).exit_code == 0

    result = run_pin(forge_bp, ARG_ROMS_TOOLS, "5.3.2")

    assert result.exit_code == 0, result.output
    assert f"was {INSTALLED}" in result.stdout
    bp = ForgeBlueprint.from_yaml(forge_bp)
    assert bp.code.roms_tools is not None
    assert bp.code.roms_tools.version == "5.3.2"


def test_same_pin_does_not_rewrite(forge_bp: Path) -> None:
    run_pin(forge_bp)
    before = forge_bp.read_bytes()

    result = run_pin(forge_bp)

    assert result.exit_code == 0
    assert "already pinned" in result.stdout
    assert forge_bp.read_bytes() == before


def test_development_build_pins_public_version_and_warns(
    forge_bp: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    monkeypatch.setattr(
        "cstar.applications.forge.stack.installed_roms_tools",
        lambda: "5.5.1.dev3+gabc",
    )

    result = run_pin(forge_bp)

    assert result.exit_code == 0, result.output
    bp = ForgeBlueprint.from_yaml(forge_bp)
    assert bp.code.roms_tools is not None
    assert bp.code.roms_tools.version == "5.5.1.dev3"
    assert "development build" in result.stderr


def test_not_installed_needs_a_version(
    forge_bp: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    monkeypatch.setattr(
        "cstar.applications.forge.stack.installed_roms_tools", lambda: None
    )
    before = forge_bp.read_bytes()

    result = run_pin(forge_bp)

    assert result.exit_code == 1
    assert "not installed" in result.stderr
    assert ARG_ROMS_TOOLS in result.stderr
    assert forge_bp.read_bytes() == before
    assert run_pin(forge_bp, ARG_ROMS_TOOLS, "5.4.0").exit_code == 0


@pytest.mark.parametrize("value", ["abc", "5.5.0+g1"])
def test_invalid_version_leaves_file_unchanged(forge_bp: Path, value: str) -> None:
    before = forge_bp.read_bytes()

    result = run_pin(forge_bp, ARG_ROMS_TOOLS, value)

    assert result.exit_code != 0
    assert value in result.stderr
    assert forge_bp.read_bytes() == before


def test_missing_file(tmp_path: Path) -> None:
    result = run_pin(tmp_path / "nope.yaml")

    assert result.exit_code != 0
    assert "not found" in result.stderr


def test_non_forge_blueprint_refused(tmp_path: Path) -> None:
    path = tmp_path / "roms.yaml"
    path.write_text(bundled("ucla_roms", "wales-toy.yaml"))
    before = path.read_bytes()

    result = run_pin(path)

    assert result.exit_code == 1
    assert "only Forge blueprints pin" in result.stderr
    assert path.read_bytes() == before


def test_only_pin_and_provenance_change(forge_bp: Path) -> None:
    original = mapping(forge_bp)

    run_pin(forge_bp)

    rewritten = mapping(forge_bp)
    assert rewritten["code"]["roms_tools"] == {"version": INSTALLED}
    for data in (original, rewritten):
        data["code"].pop("roms_tools", None)
        data.pop("provenance")
    assert rewritten == original


def test_relative_location_stays_relative(forge_bp: Path) -> None:
    data = mapping(forge_bp)
    data["domain"]["grid_kwargs"] = {}
    data["domain"]["grid_file"] = {"location": "grids/grid.nc", "content_hash": "x"}
    forge_bp.write_text(yaml.safe_dump(data, sort_keys=False))

    result = run_pin(forge_bp)

    assert result.exit_code == 0, result.output
    assert mapping(forge_bp)["domain"]["grid_file"]["location"] == "grids/grid.nc"
