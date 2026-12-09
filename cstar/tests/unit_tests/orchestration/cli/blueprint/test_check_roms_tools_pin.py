"""The roms-tools pin at `cstar blueprint check`, schedule time and in the banner."""

import logging
import typing as t
from importlib import resources
from pathlib import Path

import pytest
import yaml
from typer.testing import CliRunner

from cstar.applications.forge.blueprint import ForgeBlueprint
from cstar.applications.forge.runtime import _version_banner_lines
from cstar.applications.forge.stack import PIN_COMMAND
from cstar.cli.blueprint.check import app
from cstar.orchestration.check import deep_check
from cstar.orchestration.manifest import describe_steps
from cstar.orchestration.models import Step, Workplan
from cstar.orchestration.transforms import WorkplanTransformer

_INSTALLED_FN = "cstar.applications.forge.stack.installed_roms_tools"


def _write(path: Path, pin: str | None) -> Path:
    root = resources.files("cstar.catalog.bundled.blueprints")
    data = yaml.safe_load(root.joinpath("forge", "wio-toy-simple.yaml").read_text())
    if pin is not None:
        data["code"]["roms_tools"] = {"version": pin}
    path.write_text(yaml.safe_dump(data, sort_keys=False))
    return path


@pytest.fixture
def installed(monkeypatch: pytest.MonkeyPatch) -> t.Callable[[str | None], None]:
    """Set the installed roms-tools version."""

    def _set(version: str | None) -> None:
        monkeypatch.setattr(_INSTALLED_FN, lambda: version)

    _set("5.5.0")
    return _set


def _check(path: Path) -> t.Any:
    return CliRunner().invoke(app, [str(path)], color=False)


def test_check_matched_is_silent(
    tmp_path: Path, installed: t.Callable[[str | None], None]
) -> None:
    """An exact match passes with no warning."""
    result = _check(_write(tmp_path / "bp.yaml", "5.5.0"))
    assert result.exit_code == 0, result.output
    assert "Warning" not in result.stderr
    assert "is valid" in result.stdout


def test_check_unpinned_warns_on_stderr(
    tmp_path: Path, installed: t.Callable[[str | None], None]
) -> None:
    """An unpinned blueprint passes and the warning names the pin command."""
    result = _check(_write(tmp_path / "bp.yaml", None))
    assert result.exit_code == 0, result.output
    assert "Warning: " in result.stderr
    assert PIN_COMMAND in result.stderr
    assert "is valid" in result.stdout


def test_check_patch_difference_warns(
    tmp_path: Path, installed: t.Callable[[str | None], None]
) -> None:
    """A patch difference passes with a warning."""
    installed("5.5.1")
    result = _check(_write(tmp_path / "bp.yaml", "5.5.0"))
    assert result.exit_code == 0, result.output
    assert "different patch release" in result.stderr


def test_check_mismatch_fails(
    tmp_path: Path, installed: t.Callable[[str | None], None]
) -> None:
    """A mismatch exits 1 and names both versions."""
    installed("5.6.0")
    result = _check(_write(tmp_path / "bp.yaml", "5.5.0"))
    assert result.exit_code == 1
    assert "5.5.0" in result.stderr
    assert "5.6.0" in result.stderr
    assert "is valid" not in result.stdout


def test_check_not_installed_fails(
    tmp_path: Path, installed: t.Callable[[str | None], None]
) -> None:
    """A pin with roms-tools missing exits 1."""
    installed(None)
    result = _check(_write(tmp_path / "bp.yaml", "5.5.0"))
    assert result.exit_code == 1
    assert "not installed" in result.stderr


def _workplan(
    bp: Path, overrides: dict[str, t.Any] | None = None, name: str = "gen"
) -> Workplan:
    return Workplan(
        name="pin-workplan",
        description="A workplan with a Forge step.",
        steps=[
            Step(
                name=name,
                application="forge",
                blueprint=bp.as_posix(),
                blueprint_overrides=overrides or {},
            )
        ],
    )


def test_schedule_refuses_a_mismatched_pin(
    tmp_path: Path, installed: t.Callable[[str | None], None]
) -> None:
    """Scheduling a step whose blueprint pin mismatches names the step and pin."""
    installed("5.6.0")
    wp = _workplan(_write(tmp_path / "bp.yaml", "5.5.0"))
    with pytest.raises(ValueError, match="Step 'gen' cannot run:") as excinfo:
        WorkplanTransformer(wp).apply()
    assert "roms-tools 5.5.0" in str(excinfo.value)


async def test_deep_check_reports_a_mismatched_pin(
    tmp_path: Path, installed: t.Callable[[str | None], None]
) -> None:
    """`cstar workplan check` lists the mismatch as a problem."""
    installed("5.6.0")
    wp = _workplan(_write(tmp_path / "bp.yaml", "5.5.0"))
    transformed, problems = await deep_check(
        wp, None, lambda: t.cast("t.Any", None), wp_path=None
    )
    assert transformed is None
    assert len(problems) == 1
    assert "Step 'gen' cannot run" in problems[0]
    assert "roms-tools 5.5.0" in problems[0]


def test_schedule_override_repins(
    tmp_path: Path, installed: t.Callable[[str | None], None]
) -> None:
    """A `blueprint_overrides` pin of the installed version is honoured."""
    installed("5.6.0")
    wp = _workplan(
        _write(tmp_path / "bp.yaml", "5.5.0"),
        {"code": {"roms_tools": {"version": "5.6.0"}}},
    )
    WorkplanTransformer(wp).apply()


def test_schedule_logs_warnings_with_the_step_name(
    tmp_path: Path,
    installed: t.Callable[[str | None], None],
    caplog: pytest.LogCaptureFixture,
) -> None:
    """A patch difference is logged, prefixed with the step."""
    installed("5.5.1")
    wp = _workplan(_write(tmp_path / "bp.yaml", "5.5.0"))
    with caplog.at_level(logging.WARNING):
        WorkplanTransformer(wp).apply()
    assert "Step 'gen': " in caplog.text
    assert "different patch release" in caplog.text


def test_repin_changes_the_step_definition_hash(tmp_path: Path) -> None:
    """Re-pinning changes the Forge step's definition hash, so it reruns."""
    hashes = {}
    for pin in ("5.5.0", "5.5.1"):
        wp = _workplan(_write(tmp_path / f"bp-{pin}.yaml", pin))
        hashes[pin] = describe_steps(wp, tmp_path)["gen"].definition_hash
    assert hashes["5.5.0"] != hashes["5.5.1"]


@pytest.mark.parametrize(
    ("pin", "expected"),
    [
        ("5.5.0", "  roms-tools==5.5.0 (pinned 5.5.0)"),
        (None, "  roms-tools==5.5.0 (not pinned)"),
    ],
)
def test_banner_shows_the_pin(
    monkeypatch: pytest.MonkeyPatch, tmp_path: Path, pin: str | None, expected: str
) -> None:
    """The run-log banner shows the pin beside the installed roms-tools."""
    monkeypatch.setattr(
        "cstar.applications.forge.runtime._installed_version",
        lambda name: f"{name}==5.5.0",
    )
    cfg = ForgeBlueprint.from_yaml(_write(tmp_path / "bp.yaml", pin))
    assert expected in _version_banner_lines(cfg)
