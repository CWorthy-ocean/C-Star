import json
import typing as t
from datetime import UTC, datetime
from pathlib import Path

import pytest
import yaml
from typer.testing import CliRunner

from cstar.cli.blueprint import ls as ls_module
from cstar.cli.blueprint.ls import (
    APPLICATION_STYLES,
    CATALOG_STYLE,
    BlueprintListing,
    app,
    application_styles,
)
from cstar.execution.file_system import StateDirectoryManager
from cstar.orchestration.manifest import (
    Attempt,
    RunManifest,
    StepEntry,
    write_run_manifest,
)
from cstar.orchestration.orchestration import LiveStep, LiveWorkplan
from cstar.orchestration.serialization import serialize

if t.TYPE_CHECKING:
    from rich.table import Table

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


def _emit(slug: str, name: str) -> Path:
    path = StateDirectoryManager.blueprint_run_dir("forge", slug) / "output" / "B.yaml"
    path.parent.mkdir(parents=True)
    path.write_text(yaml.safe_dump({"name": name, "application": "roms_marbl"}))
    return path


def _json(args: list[str]) -> list[dict]:
    result = runner.invoke(app, ["ls", "--format", "json", *args])
    assert result.exit_code == 0, result.output
    return json.loads(result.stdout)


def test_table_lists_catalog_entries_and_emitted_blueprints(emitted: Path) -> None:
    result = runner.invoke(app, ["ls"])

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
        (
            {"producer": "wio", "run_id": "r1", "step": "make", "where": "project"},
            "run r1, step make, project",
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


def test_application_styles_go_in_sorted_order_and_cycle() -> None:
    names = [f"app{i}" for i in range(len(APPLICATION_STYLES) + 1)]

    styles = application_styles([*reversed(names), names[0]])

    assert [styles[n] for n in names] == [*APPLICATION_STYLES, APPLICATION_STYLES[0]]


def _cell_styles(table: "Table") -> dict[tuple[str, str], tuple[str, str]]:
    """Map each row's (application, name) to its application and origin styles."""
    application, name, origin = (table.columns[i].cells for i in range(3))
    return {
        (a.plain, n.plain): (str(a.style), str(o.style))
        for a, n, o in zip(application, name, origin, strict=True)
    }


def test_table_colors(emitted: Path, monkeypatch: pytest.MonkeyPatch) -> None:
    """An application keeps its style under a filter; catalog rows get their own."""
    tables: list[Table] = []
    monkeypatch.setattr(ls_module.console, "print", tables.append)

    for args in (["ls"], ["ls", "-a", "ucla_roms"]):
        result = runner.invoke(app, args)
        assert result.exit_code == 0, result.output
    unfiltered, filtered = (_cell_styles(table) for table in tables)

    assert filtered.items() <= unfiltered.items()
    forge_entry = unfiltered["forge", "wio-toy-simple"]
    roms_emitted = unfiltered["ucla_roms", "mydomain"]
    assert forge_entry[1] == CATALOG_STYLE
    assert roms_emitted[1] == ""
    assert forge_entry[0] != roms_emitted[0]


def test_brackets_in_a_name_print_as_written() -> None:
    """Rich reads `[...]` in a plain string as markup; the table must not."""
    _emit("odd", "[bold]odd")

    result = runner.invoke(app, ["ls", "-a", "ucla_roms"])

    assert result.exit_code == 0, result.output
    assert "[bold]odd" in result.stdout


def test_all_lists_an_untracked_project_run(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    """`--all` finds a Forge step's blueprint in a run only the project area holds."""
    monkeypatch.setenv("CSTAR_PROJECT_HOME", str(tmp_path / "project"))
    root = tmp_path / "project" / "cstar" / "runs" / "shared"
    step = LiveStep(
        name="make",
        application="forge",
        blueprint=(tmp_path / "unused.yaml").as_posix(),
        working_dir=root / "tasks" / "make",
    )
    plan = LiveWorkplan(name="shared", description="A run.", steps=[step], root=root)
    assert serialize(root / "shared_transformed.yaml", plan)
    write_run_manifest(
        root,
        RunManifest(
            id="11111111-2222-4333-8444-555555555555",
            run_id="shared",
            name="shared",
            kind="workplan",
            created_at=datetime(2026, 10, 15, tzinfo=UTC),
            attempts=[Attempt(start_at=datetime(2026, 10, 15, tzinfo=UTC))],
            steps=[
                StepEntry(name="make", application="forge", working_dir="tasks/make")
            ],
        ),
    )
    emitted = step.fsm.output_dir / "B_wio.yaml"
    emitted.parent.mkdir(parents=True)
    emitted.write_text(yaml.safe_dump({"name": "wio", "application": "ucla_roms"}))

    assert not any(r["name"] == "wio" for r in _json([]))
    [row] = [r for r in _json(["--all"]) if r["name"] == "wio"]
    assert (row["path"], row["run_id"], row["where"]) == (
        str(emitted),
        "shared",
        "project",
    )
