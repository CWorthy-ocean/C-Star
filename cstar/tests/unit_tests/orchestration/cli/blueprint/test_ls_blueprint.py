import json
from pathlib import Path

import pytest
import yaml
from typer.testing import CliRunner

from cstar.cli.blueprint.ls import BlueprintListing, app
from cstar.execution.file_system import StateDirectoryManager

runner = CliRunner()


@pytest.fixture(autouse=True)
def _empty_user_catalog(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> None:
    root = tmp_path / "user-catalog"
    root.mkdir()
    monkeypatch.setenv("CSTAR_CATALOG", str(root))


@pytest.fixture
def emitted() -> Path:
    """A ROMS blueprint a standalone Forge run of ``mydomain`` wrote."""
    path = (
        StateDirectoryManager.blueprint_run_dir("forge", "mydomain")
        / "output"
        / "B_mydomain.yaml"
    )
    path.parent.mkdir(parents=True)
    path.write_text(yaml.safe_dump({"name": "mydomain", "application": "roms_marbl"}))
    return path


def _json(args: list[str]) -> list[dict]:
    result = runner.invoke(app, ["ls", "--format", "json", *args])
    assert result.exit_code == 0, result.output
    return json.loads(result.stdout)


def test_table_lists_catalog_entries_and_emitted_blueprints(emitted: Path) -> None:
    result = runner.invoke(app, ["ls"], env={"COLUMNS": "300"})

    assert result.exit_code == 0, result.output
    assert "wio-toy-simple" in result.stdout
    assert "catalog (bundled)" in result.stdout
    assert "B_mydomain.yaml" in result.stdout
    assert "forge run" in result.stdout
    assert "unverified" in result.stdout


def test_json_carries_the_fields(emitted: Path) -> None:
    rows = _json([])

    [row] = [r for r in rows if r["name"] == "mydomain"]
    assert row["application"] == "ucla_roms"
    assert row["path"] == str(emitted)
    assert row["producer"] == "mydomain"
    assert row["status"] == "unverified"
    assert row["catalog"] == ""
    entry = next(r for r in rows if r["name"] == "wio-toy-simple")
    assert (entry["application"], entry["catalog"]) == ("forge", "bundled")


@pytest.mark.parametrize("spelling", ["ucla_roms", "roms_marbl"])
def test_application_filter(emitted: Path, spelling: str) -> None:
    rows = _json(["-a", spelling])

    names = {r["name"] for r in rows}
    assert {"mydomain", "wales-toy"} <= names
    assert "wio-toy-simple" not in names
    assert {r["application"] for r in rows} == {"ucla_roms"}
    # catalog entries come before the emitted ones
    assert [r["name"] for r in rows][-1] == "mydomain"


def test_unknown_application_is_a_usage_error() -> None:
    result = runner.invoke(app, ["ls", "-a", "no-such-app"])

    assert result.exit_code == 2


def test_nothing_found() -> None:
    """The plotter application is registered but has no blueprint to list."""
    table = runner.invoke(app, ["ls", "-a", "plotter"])
    as_json = runner.invoke(app, ["ls", "-a", "plotter", "--format", "json"])

    assert table.exit_code == 0
    assert "No blueprints found." in table.stdout
    assert json.loads(as_json.stdout) == []


def test_list_alias_works(emitted: Path) -> None:
    result = runner.invoke(app, ["list", "--format", "json"])

    assert result.exit_code == 0, result.output
    assert any(r["name"] == "mydomain" for r in json.loads(result.stdout))


@pytest.mark.parametrize(
    ("fields", "origin"),
    [
        ({"catalog": "user"}, "catalog (user)"),
        ({"producer": "wio"}, "forge run"),
        ({"producer": "other"}, "forge run of other"),
        ({"producer": "wio", "run_id": "r1", "step": "make"}, "run r1, step make"),
        (
            {"producer": "other", "run_id": "r1", "step": "make"},
            "run r1, step make (forge other)",
        ),
    ],
)
def test_origin_names_the_producer_only_when_it_differs(
    fields: dict[str, str], origin: str
) -> None:
    row = BlueprintListing(
        application="ucla_roms", name="wio", path=Path("B_wio.yaml"), **fields
    )

    assert row.origin == origin
