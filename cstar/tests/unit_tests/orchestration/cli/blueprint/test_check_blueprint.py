import json
import typing as t
from pathlib import Path

import pytest
import yaml
from typer.testing import CliRunner

from cstar.applications.core import get_application
from cstar.applications.plotter import APP_NAME as APP_PLOTTER
from cstar.cli.blueprint.check import app


def test_blueprint_check_file_dne(
    tmp_path: Path,
) -> None:
    """Verify that a path to a non-existent blueprint fails a validity check.

    Parameters
    ----------
    tmp_path : Path
        Temporary directory to read/write test inputs and outputs
    """
    blueprint_path = tmp_path / "blueprint-dne.yml"
    args = [str(blueprint_path)]

    runner = CliRunner()
    result = runner.invoke(app, args, color=False)

    assert "not found" in result.stderr


def test_blueprint_check_file_no_content(
    tmp_path: Path,
) -> None:
    """Verify that an empty blueprint file fails a validity check.

    Parameters
    ----------
    tmp_path : Path
        Temporary directory to read/write test inputs and outputs
    """
    blueprint_path = tmp_path / "empty_blueprint.yml"
    blueprint_path.touch()
    args = [str(blueprint_path)]

    runner = CliRunner()
    result = runner.invoke(app, args, color=False)

    assert "is invalid" in result.stderr


@pytest.mark.parametrize(
    "content",
    [" ", "", "\n", '{"foo": "bar"}'],
)
def test_blueprint_check_file_bad_content(
    tmp_path: Path,
    content: str,
) -> None:
    """Verify that an empty blueprint fails a validity check.

    Parameters
    ----------
    tmp_path : Path
        Temporary directory to read/write test inputs and outputs
    """
    blueprint_path = tmp_path / "invalid_blueprint.yml"
    blueprint_path.write_text(content)
    args = [str(blueprint_path)]

    runner = CliRunner()
    result = runner.invoke(app, args, color=False)

    assert "is invalid" in result.stderr


@pytest.mark.parametrize(
    "repo_relative_path",
    [
        Path("cstar/tests/integration_tests/blueprints/blueprint_template.yaml"),
        Path("cstar/tests/integration_tests/blueprints/blueprint_complete.yaml"),
        Path("docs/tutorials/wales_toy_blueprint.yaml"),
        Path("docs/tutorials/wio_toy_blueprint.yaml"),
    ],
)
def test_blueprint_valid_input(
    repo_relative_path: Path,
    package_path: Path,
) -> None:
    """Verify that a valid blueprint passes the CLI check.

    NOTE: This test also serves a practical purpose of confirming the continued
    validity of tutorial and sample blueprints.

    Parameters
    ----------
    repo_relative_path : Path
        Relative path to a blueprint within the c-star repo
    package_path : Path
        Absolute path to the c-star package on disk
    """
    blueprint_path = package_path / repo_relative_path
    args = [str(blueprint_path)]

    runner = CliRunner()
    result = runner.invoke(app, args, color=False)

    assert "is valid" in result.stdout, (
        f"`{blueprint_path}` does not contain a valid blueprint"
    )


def test_blueprint_check_accepts_shipped_forge_blueprints(
    shipped_forge_blueprint: Path,
) -> None:
    """Forge's settings checks pass every forge blueprint C-Star ships."""
    result = CliRunner().invoke(app, [str(shipped_forge_blueprint)], color=False)

    assert result.exit_code == 0, result.output
    assert "is valid" in result.stdout


def test_blueprint_check_runs_forge_settings_checks(
    refused_forge_blueprint: tuple[Path, str],
) -> None:
    """A forge blueprint that passes the schema but that `cstar forge run` refuses
    is reported as a listed error, without a traceback.
    """
    path, expected = refused_forge_blueprint

    result = CliRunner().invoke(app, [str(path)], color=False)

    assert result.exit_code == 1
    assert isinstance(result.exception, SystemExit)
    assert "has invalid values:" in result.stderr
    assert expected in result.stderr
    assert "is valid" not in result.stdout
    assert "Traceback" not in result.output


@pytest.mark.parametrize(
    ("start_removal", "end_removal"),
    [
        ("name:", None),
        ("description:", None),
        ("valid_start_date:", None),
        ("valid_end_date:", None),
        ("code:", "grid:"),
        ("grid:", "initial_conditions:"),
        ("initial_conditions:", "forcing"),
        ("forcing:", "partitioning"),
        ("partitioning:", "namelist_overrides:"),
        ("runtime_params:", "<EOF>"),
        ("run_time:", "compile_time:"),
        ("location:", None),
        ("branch", None),
        ("roms:", "marbl:"),
        ("directory:", None),
    ],
)
def test_blueprint_incomplete_input(
    start_removal: str,
    end_removal: str | None,
    tests_path: Path,
    tmp_path: Path,
) -> None:
    """Verify that an incomplete blueprint fails the CLI check.

    Starts with a sample blueprint and removes a piece of required information in each test.

    Parameters
    ----------
    start_removal : Path
        A string that will trigger content skipping to begin when building a test blueprint
    end_removal : Path
       A string that will trigger content skipping to end when building a test blueprint
    tests_path : Path
        Path to the c-star tests directory
    tmp_path : Path
        Temporary directory to read/write test inputs and outputs
    """
    blueprint_path = tests_path / "integration_tests/blueprints/blueprint_complete.yaml"

    content = blueprint_path.read_text().splitlines()
    remaining_content: list[str] = []
    cutting = False
    cut_once = False

    for line in content:
        if start_removal in line and not cut_once:
            cutting = True
            cut_once = True
        elif end_removal and end_removal in line:
            cutting = False

        if not cutting:
            remaining_content.append(line)

        if end_removal is None or end_removal in line:
            cutting = False
            remaining_content.append(line)

    bp_path = tmp_path / "bp.yaml"
    bp_path.write_text("\n".join(remaining_content))
    args = [str(bp_path)]

    runner = CliRunner()
    result = runner.invoke(app, args, color=False)

    err_msg = f"{bp_path} should not pass validation"
    assert "is invalid" in result.stderr, err_msg


@pytest.mark.parametrize(
    ("start_removal", "end_removal"),
    [
        ("state:", None),
        ("filter:", "compile_time"),
        ("files:", "directory:"),
        # the blueprint pins ucla-roms `main`, which reads no cppdefs.opt
        ("compile_time:", "grid:"),
    ],
)
def test_blueprint_optional_input(
    start_removal: str,
    end_removal: str | None,
    tests_path: Path,
    tmp_path: Path,
) -> None:
    """Verify that an incomplete blueprint passes the CLI check if the missing information
    is not required.

    Starts with a sample blueprint and removes a piece of optional information in each test.

    Parameters
    ----------
    start_removal : Path
        A string that will trigger content skipping to begin when building a test blueprint
    end_removal : Path
       A string that will trigger content skipping to end when building a test blueprint
    tests_path : Path
        Path to the c-star tests directory
    tmp_path : Path
        Temporary directory to read/write test inputs and outputs
    """
    blueprint_path = tests_path / "integration_tests/blueprints/blueprint_complete.yaml"

    content = blueprint_path.read_text().splitlines()
    remaining_content: list[str] = []
    cutting, cut_once = False, False

    for line in content:
        if start_removal in line and not cut_once:
            cutting = True
            cut_once = True
        elif end_removal and end_removal in line:
            cutting = False

        if not cutting:
            remaining_content.append(line)

        if end_removal is None or end_removal in line:
            cutting = False

    bp_path = tmp_path / "bp.yaml"
    bp_path.write_text("\n".join(remaining_content))
    args = [str(bp_path)]

    runner = CliRunner()
    result = runner.invoke(app, args, color=False)

    err_msg = f"{bp_path} should not pass validation"
    assert "is valid" in result.stdout, err_msg


@pytest.mark.parametrize(
    ("branch", "valid"),
    [("0.16.0", False), ("0.17.0", True), ("main", True)],
)
def test_blueprint_compile_time_code_is_required_by_releases_that_read_cppdefs(
    branch: str, valid: bool, tests_path: Path, tmp_path: Path
) -> None:
    """A blueprint without `code.compile_time` is invalid when it pins a ucla-roms
    release that reads `cppdefs.opt`, valid for one that does not (or a branch,
    which `build` checks once the pin is resolved).
    """
    blueprint_path = tests_path / "integration_tests/blueprints/blueprint_complete.yaml"
    content = yaml.safe_load(blueprint_path.read_text())
    content["code"]["roms"]["branch"] = branch
    del content["code"]["compile_time"]
    bp_path = tmp_path / "bp.yaml"
    bp_path.write_text(yaml.safe_dump(content))

    result = CliRunner().invoke(app, [str(bp_path)], color=False)

    if valid:
        assert "is valid" in result.stdout
    else:
        assert "is invalid" in result.stderr
        assert "code.compile_time is required" in result.stderr


def test_blueprint_check_remote_blueprint_dne() -> None:
    """Verify that a URL to a remote blueprint is handled properly and the
    blueprint is not executed if the URL is invalid.
    """
    bp_path = "https://raw.githubusercontent.com/CWorthy-ocean/cstar_blueprint_roms_marbl_example/refs/heads/main/wales-toy-domain/wales_toy_blueprint-X.yaml"
    args = [str(bp_path)]

    runner = CliRunner()
    result = runner.invoke(app, args, color=False)

    assert "not found" in result.stderr


@pytest.mark.parametrize(
    "bp_uri",
    [
        "https://raw.githubusercontent.com/CWorthy-ocean/cstar_blueprint_roms_marbl_example/refs/heads/main/wales-toy-domain/wales_toy_blueprint.yaml",
        "HTTPS://raw.githubusercontent.com/CWorthy-ocean/cstar_blueprint_roms_marbl_example/refs/heads/main/wales-toy-domain/wales_toy_blueprint.yaml",
    ],
)
def test_blueprint_check_remote_blueprint(
    bp_uri: str,
    serve_remote_files: dict[str, Path],
    bp_templates_dir: Path,
) -> None:
    """Verify that a URL to a remote blueprint is handled properly and the
    blueprint is executed.

    Parameters
    ----------
    bp_uri : str
        A working URL referencing a valid blueprint
    serve_remote_files : dict[str, Path]
        Fixture serving the URL from the bundled blueprint template
    bp_templates_dir : Path
        Directory containing the bundled blueprint templates
    """
    serve_remote_files[bp_uri] = bp_templates_dir / "blueprint.yaml"
    args = [bp_uri]

    runner = CliRunner()
    result = runner.invoke(app, args, color=False)

    assert "is valid" in result.stdout


def test_blueprint_check_too_new(
    tmp_path: Path,
    plotter_v1_0_0_model: dict[str, t.Any],
) -> None:
    """Verify that a blueprint newer than this build reads is refused with the
    upgrade message before its content is validated.
    """
    bp_path = tmp_path / "plotter_9.9.9.json"
    bp_path.write_text(json.dumps({**plotter_v1_0_0_model, "schema_version": "9.9.9"}))

    runner = CliRunner()
    result = runner.invoke(app, [str(bp_path)], color=False)

    latest = get_application(APP_PLOTTER).schema_version
    output = " ".join(result.stdout.split())
    assert result.exit_code == 1
    assert f"Blueprint {str(bp_path)!r}: {APP_PLOTTER} schema 9.9.9 is newer" in output
    assert f"reads ({latest}). Upgrade cstar-ocean" in output
    assert "is valid" not in output


def _newer_minor() -> str:
    """Name a minor version of the plotter schema that is newer than this build's."""
    major, minor, _ = get_application(APP_PLOTTER).schema_version.split(".")
    return f"{major}.{int(minor) + 1}.0"


def test_blueprint_check_newer_minor_without_new_keys(
    tmp_path: Path,
    plotter_v2_0_0_model: dict[str, t.Any],
) -> None:
    """Verify a blueprint a newer minor release wrote passes the check when it
    holds nothing this build does not know.
    """
    bp_path = tmp_path / "plotter_newer_minor.json"
    bp_path.write_text(
        json.dumps({**plotter_v2_0_0_model, "schema_version": _newer_minor()})
    )

    runner = CliRunner()
    result = runner.invoke(app, [str(bp_path)], color=False)

    assert result.exit_code == 0, result.output
    assert "is valid" in result.stdout


def test_blueprint_check_newer_minor_with_a_new_key(
    tmp_path: Path,
    plotter_v2_0_0_model: dict[str, t.Any],
) -> None:
    """Verify a blueprint a newer minor release wrote that sets a key this build
    does not know is refused with the upgrade message naming the key, as a
    newer major is, rather than reported as an invalid blueprint.
    """
    bp_path = tmp_path / "plotter_newer_minor_key.json"
    bp_path.write_text(
        json.dumps(
            {
                **plotter_v2_0_0_model,
                "schema_version": _newer_minor(),
                "future_field": True,
            }
        )
    )

    runner = CliRunner()
    result = runner.invoke(app, [str(bp_path)], color=False)

    latest = get_application(APP_PLOTTER).schema_version
    output = " ".join(result.stdout.split())
    assert result.exit_code == 1, result.output
    assert (
        f"Blueprint {str(bp_path)!r}: {APP_PLOTTER} schema {_newer_minor()} is newer"
        in output
    )
    assert f"reads ({latest}) and sets future_field" in output
    assert "Upgrade cstar-ocean to read this file." in output
    assert "is valid" not in output


def test_blueprint_check_manual_migration(
    tmp_path: Path,
    plotter_v1_0_0_model: dict[str, t.Any],
) -> None:
    """Verify that a blueprint with no automatic migration is refused."""
    bp_path = tmp_path / "plotter_0.5.0.json"
    bp_path.write_text(json.dumps({**plotter_v1_0_0_model, "schema_version": "0.5.0"}))

    runner = CliRunner()
    result = runner.invoke(app, [str(bp_path)], color=False)

    output = " ".join(result.stdout.split())
    assert result.exit_code == 1
    assert f"Blueprint {str(bp_path)!r}: " in output
    assert "has no automatic migration" in output


def test_blueprint_check_needs_migration(plotter_v1_0_0_bp: Path) -> None:
    """Verify that an older major version with an automatic migration is
    reported as needing migration, naming the command to run.
    """
    latest = get_application(APP_PLOTTER).schema_version

    runner = CliRunner()
    result = runner.invoke(app, [str(plotter_v1_0_0_bp)], color=False)

    output = " ".join(result.stdout.split())
    assert result.exit_code == 1
    assert f"is {APP_PLOTTER} schema 1.0.0 and needs migration to {latest}" in output
    assert f"run: cstar blueprint migrate {plotter_v1_0_0_bp}" in output
    assert "is valid" not in output


def test_blueprint_check_refuses_local_codebase(
    tmp_path: Path, package_path: Path
) -> None:
    """A blueprint whose `code.roms` is a local checkout fails the check and the
    output names the problem.
    """
    source = package_path / "cstar/tests/integration_tests/blueprints"
    data = yaml.safe_load((source / "blueprint_complete.yaml").read_text())
    data["code"]["roms"]["location"] = "/home/user/ucla-roms"
    blueprint_path = tmp_path / "local-roms.yaml"
    blueprint_path.write_text(yaml.safe_dump(data))

    result = CliRunner().invoke(app, [str(blueprint_path)], color=False)

    assert result.exit_code != 0
    assert "is not a remote repository URL" in result.stderr
    assert "is valid" not in result.stdout


@pytest.mark.usefixtures("no_pnetcdf")
def test_blueprint_check_reports_missing_pnetcdf(
    tmp_path: Path, complete_blueprint_path: Path
) -> None:
    """On a machine that sets no PNETCDFHOME, a ucla_roms blueprint with ParallelIO
    on fails the check with the build's message.
    """
    data = yaml.safe_load(complete_blueprint_path.read_text())
    data["partitioning"]["use_pio"] = True
    blueprint_path = tmp_path / "pio.yaml"
    blueprint_path.write_text(yaml.safe_dump(data))

    result = CliRunner().invoke(app, [str(blueprint_path)], color=False)

    assert result.exit_code == 1, result.output
    assert "Cannot build ParallelIO: PNETCDFHOME not set" in result.stderr
    assert "partitioning.use_pio: false" in result.stderr
    assert "is valid" not in result.stdout


def _carbonate_blueprint(folder: Path, forcing: str) -> Path:
    """Write a carbonate_process_model blueprint whose forcing is at `forcing`."""
    path = folder / "carbonate.yaml"
    path.write_text(
        yaml.safe_dump(
            {
                "application": "carbonate_process_model",
                "name": "relative-forcing",
                "description": "A blueprint with a relative input location.",
                "code": {
                    "location": "https://github.com/CWorthy-ocean/carbonate-process-model.git",
                    "commit": "0" * 40,
                },
                "forcing": {"location": forcing},
            }
        )
    )
    return path


def test_blueprint_check_anchors_relative_locations(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    """Verify the application checks a relative location as a run reads it:
    against the blueprint file's folder, not the working directory.
    """
    folder = tmp_path / "blueprints"
    folder.mkdir()
    (folder / "forcing.csv").write_text("hour\n0\n")
    elsewhere = tmp_path / "elsewhere"
    elsewhere.mkdir()
    monkeypatch.chdir(elsewhere)
    seen: list[str] = []

    def problems(blueprint: t.Any) -> list[str]:
        seen.append(blueprint.forcing["location"])
        return []

    monkeypatch.setattr(
        "cstar.applications.carbonate_process_model.app.model_problems", problems
    )
    path = _carbonate_blueprint(folder, "forcing.csv")

    result = CliRunner().invoke(app, [str(path)], color=False)

    assert result.exit_code == 0, result.output
    assert seen == [str(folder / "forcing.csv")]


def test_blueprint_check_reports_a_location_left_in_the_working_directory(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    """Verify a relative location found only beside the working directory is
    reported as an invalid blueprint, without a traceback.
    """
    folder = tmp_path / "blueprints"
    folder.mkdir()
    monkeypatch.chdir(tmp_path)
    (tmp_path / "forcing.csv").write_text("hour\n0\n")
    monkeypatch.setattr(
        "cstar.applications.carbonate_process_model.app.model_problems",
        lambda blueprint: [],
    )
    path = _carbonate_blueprint(folder, "forcing.csv")

    result = CliRunner().invoke(app, [str(path)], color=False)

    assert result.exit_code != 0
    assert "resolve against the directory of the blueprint file" in result.output
    assert "Traceback" not in result.output


def test_blueprint_check_anchors_a_remote_blueprint_to_the_working_directory(
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
    serve_remote_files: dict[str, Path],
) -> None:
    """Verify the relative locations of a downloaded blueprint are checked
    against the working directory, as `cstar blueprint run` reads them.
    """
    source = tmp_path / "source"
    source.mkdir()
    workdir = tmp_path / "workdir"
    workdir.mkdir()
    (workdir / "forcing.csv").write_text("hour\n0\n")
    monkeypatch.chdir(workdir)
    uri = "https://example.org/blueprints/carbonate.yaml"
    serve_remote_files[uri] = _carbonate_blueprint(source, "forcing.csv")
    seen: list[str] = []

    def problems(blueprint: t.Any) -> list[str]:
        seen.append(blueprint.forcing["location"])
        return []

    monkeypatch.setattr(
        "cstar.applications.carbonate_process_model.app.model_problems", problems
    )

    result = CliRunner().invoke(app, [uri], color=False)

    assert result.exit_code == 0, result.output
    assert seen == [str(workdir.resolve() / "forcing.csv")]
