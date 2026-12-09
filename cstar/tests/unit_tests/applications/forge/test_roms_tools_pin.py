"""The exact roms-tools pin in a Forge blueprint: comparison, model, engine, app."""

from __future__ import annotations

import copy
import logging
from importlib import resources
from pathlib import Path
from typing import Any

import pytest
import yaml
from pydantic import ValidationError

import cstar.catalog
from cstar.applications.core import get_application
from cstar.applications.forge.blueprint import (
    FORGE_BLUEPRINT_VERSION,
    ForgeBlueprint,
    PackagePin,
)
from cstar.applications.forge.engine import blueprint_problems, process_forge_blueprint
from cstar.applications.forge.stack import (
    PIN_COMMAND,
    PinStatus,
    check_roms_tools_pin,
)
from cstar.base.exceptions import InvalidForgeBlueprintError
from cstar.orchestration.serialization import model_to_yaml

_BUNDLED_FORGE = (
    Path(cstar.catalog.__file__).parent / "bundled" / "blueprints" / "forge"
)
_BLUEPRINTS = sorted(_BUNDLED_FORGE.glob("*.yaml"))
_INSTALLED_FN = "cstar.applications.forge.stack.installed_roms_tools"


def _data(name: str = "wio-toy-simple.yaml") -> dict[str, Any]:
    root = resources.files("cstar.catalog.bundled.blueprints")
    return yaml.safe_load(root.joinpath("forge", name).read_text())


def _blueprint(pin: str | None = None) -> ForgeBlueprint:
    data = _data()
    if pin is not None:
        data["code"]["roms_tools"] = {"version": pin}
    return ForgeBlueprint.from_yaml_data(data)


@pytest.fixture
def installed(monkeypatch: pytest.MonkeyPatch) -> Any:
    """Set the installed roms-tools version (None for not installed)."""

    def _set(version: str | None) -> None:
        monkeypatch.setattr(_INSTALLED_FN, lambda: version)

    _set("5.5.0")
    return _set


@pytest.mark.parametrize(
    ("pinned", "installed_version", "status"),
    [
        ("5.5.0", "5.5.0", PinStatus.MATCHED),
        ("5.5", "5.5.0", PinStatus.MATCHED),
        ("5.5.0", "5.5", PinStatus.MATCHED),
        ("5.5.0", "5.5.0+local.build", PinStatus.MATCHED),
        ("5.5.1.dev3", "5.5.1.dev3+gabc.d20261209", PinStatus.MATCHED),
        ("5.5.0", "5.5.1", PinStatus.PATCH),
        ("5.5.2", "5.5.0", PinStatus.PATCH),
        ("5.5.0", "5.6.0", PinStatus.MISMATCH),
        ("5.5.0", "5.4.9", PinStatus.MISMATCH),
        ("5.5.0", "6.5.0", PinStatus.MISMATCH),
        ("5.5.0", "5.5.1.dev3+gabc", PinStatus.MISMATCH),
        ("5.5.0rc1", "5.5.0", PinStatus.MISMATCH),
        ("5.5.0", "5.5.0rc1", PinStatus.MISMATCH),
        (None, "5.5.0", PinStatus.UNPINNED),
        ("5.5.0", None, PinStatus.NOT_INSTALLED),
    ],
)
def test_check_status(
    pinned: str | None, installed_version: str | None, status: PinStatus
) -> None:
    """Each pair lands on the documented status."""
    assert check_roms_tools_pin(pinned, installed_version).status is status


def test_refusals_name_both_versions_and_the_ways_out() -> None:
    """A mismatch names the pin, the installed version, and both fixes."""
    problem = check_roms_tools_pin("5.5.0", "5.6.0").problem("bp")
    assert problem
    assert "5.5.0" in problem
    assert "5.6.0" in problem
    assert PIN_COMMAND in problem
    assert "blueprint_overrides" in problem


def test_not_installed_refuses_and_names_the_pin() -> None:
    """A pin with no roms-tools installed refuses with the pin in the message."""
    check = check_roms_tools_pin("5.5.0", None)
    assert check.refuses
    assert "not installed" in (check.problem("bp") or "")
    assert "5.5.0" in (check.problem("bp") or "")


@pytest.mark.parametrize(
    ("pinned", "installed_version", "needles"),
    [
        (None, "5.5.0", [PIN_COMMAND, "5.5.0"]),
        ("5.5.0", "5.5.1", ["5.5.0", "5.5.1", "patch", PIN_COMMAND]),
        ("5.5.1.dev3", "5.5.1.dev3+gabc", ["development build"]),
    ],
)
def test_warnings_name_what_the_user_needs(
    pinned: str | None, installed_version: str, needles: list[str]
) -> None:
    """The warnings carry the versions and the command that records the pin."""
    check = check_roms_tools_pin(pinned, installed_version)
    assert not check.refuses
    assert check.problem("bp") is None
    text = "\n".join(check.warnings("bp"))
    for needle in needles:
        assert needle in text


def test_exact_release_match_has_no_warnings() -> None:
    """An exact match of a release is silent."""
    check = check_roms_tools_pin("5.5.0", "5.5.0")
    assert check.warnings("bp") == []
    assert check.problem("bp") is None


@pytest.mark.parametrize("version", ["not-a-version", "", "5.5.0+gabc"])
def test_package_pin_rejects_bad_versions(version: str) -> None:
    """A malformed version and a `+local` label fail validation."""
    with pytest.raises(ValidationError):
        PackagePin(version=version)


def test_package_pin_normalizes() -> None:
    """Whitespace is stripped and the spelling normalized."""
    assert PackagePin(version=" 5.5.0 ").version == "5.5.0"
    assert PackagePin(version="5.5.1-dev3").version == "5.5.1.dev3"


@pytest.mark.parametrize("path", _BLUEPRINTS, ids=lambda p: p.name)
def test_bundled_blueprints_keep_their_hash(path: Path) -> None:
    """Adding the optional field leaves a bundled blueprint's recorded hash valid."""
    bp = ForgeBlueprint.from_yaml(path)
    assert bp.content_hash() == bp.provenance.content_hash


def test_pin_changes_the_content_hash() -> None:
    """Adding a pin, and changing its version, each change the hash."""
    unpinned, pinned, repinned = _blueprint(), _blueprint("5.5.0"), _blueprint("5.5.1")
    assert (
        len({unpinned.content_hash(), pinned.content_hash(), repinned.content_hash()})
        == 3
    )


def test_unpinned_yaml_has_no_roms_tools_key() -> None:
    """An unpinned blueprint writes no `roms_tools` line, by either serializer."""
    bp = _blueprint()
    assert "roms_tools" not in yaml.safe_load(bp.to_yaml_str())["code"]
    assert "roms_tools" not in yaml.safe_load(model_to_yaml(bp))["code"]


def test_pinned_round_trip_and_version() -> None:
    """A pinned blueprint round-trips and the file declares the current version."""
    bp = _blueprint("5.5.0")
    written = yaml.safe_load(bp.to_yaml_str())
    assert written["forge_blueprint_version"] == FORGE_BLUEPRINT_VERSION
    assert written["code"]["roms_tools"] == {"version": "5.5.0"}
    again = ForgeBlueprint.from_yaml_data(written)
    assert again.code.roms_tools == PackagePin(version="5.5.0")


def test_newer_blueprint_version_is_refused() -> None:
    """A file from a newer build says to upgrade cstar-ocean."""
    data = copy.deepcopy(_data())
    data["forge_blueprint_version"] = FORGE_BLUEPRINT_VERSION + 1
    with pytest.raises(ValueError, match="upgrade cstar-ocean"):
        ForgeBlueprint.from_yaml_data(data)


class _Reached(Exception):
    """Raised by the spy factory: the engine got past the pin check."""


def _spy() -> tuple[list[object], Any]:
    calls: list[object] = []

    def factory(*args: object, **kwargs: object) -> Any:
        calls.append(args)
        raise _Reached

    return calls, factory


@pytest.mark.parametrize("validate", [True, False])
def test_process_refuses_a_mismatch_before_the_executor(
    installed: Any, validate: bool
) -> None:
    """A pin mismatch refuses with validate on or off, before the factory runs."""
    installed("5.6.0")
    calls, factory = _spy()
    with pytest.raises(
        InvalidForgeBlueprintError, match=r"pinned to roms-tools 5\.5\.0"
    ):
        process_forge_blueprint(
            _blueprint("5.5.0"), validate=validate, executor_factory=factory
        )
    assert calls == []


def test_process_refuses_when_not_installed(installed: Any) -> None:
    """A pin with roms-tools not installed refuses even with validate off."""
    installed(None)
    calls, factory = _spy()
    with pytest.raises(InvalidForgeBlueprintError, match="not installed"):
        process_forge_blueprint(
            _blueprint("5.5.0"), validate=False, executor_factory=factory
        )
    assert calls == []


def test_process_patch_difference_warns_and_proceeds(
    installed: Any, caplog: pytest.LogCaptureFixture
) -> None:
    """A patch difference logs the warning and reaches the executor factory."""
    installed("5.5.1")
    calls, factory = _spy()
    with caplog.at_level(logging.WARNING), pytest.raises(_Reached):
        process_forge_blueprint(_blueprint("5.5.0"), executor_factory=factory)
    assert len(calls) == 1
    assert "different patch release" in caplog.text


def test_blueprint_problems_lists_the_pin_first(installed: Any) -> None:
    """The pin problem leads the list, ahead of any settings problem."""
    installed("5.6.0")
    bp = _blueprint("5.5.0")
    bp.model_settings["botom_drag"] = {"rdrg2": 1.0e-3}
    problems = blueprint_problems(bp)
    assert "roms-tools 5.5.0" in problems[0]
    assert len(problems) > 1


def test_blueprint_problems_clean_when_matched(installed: Any) -> None:
    """An exact match adds no problem."""
    assert blueprint_problems(_blueprint("5.5.0")) == []


def test_blueprint_problems_keeps_pin_problem_with_namelist_ref_error(
    installed: Any, monkeypatch: pytest.MonkeyPatch
) -> None:
    """The early namelist-ref return still carries the pin problem."""
    installed("5.6.0")

    def boom(*args: object, **kwargs: object) -> str:
        raise ValueError("no such release")

    monkeypatch.setattr(
        "cstar.applications.forge.engine.namelist_ref_for_application", boom
    )
    problems = blueprint_problems(_blueprint("5.5.0"))
    assert len(problems) == 2
    assert "roms-tools 5.5.0" in problems[0]
    assert problems[1] == "no such release"


@pytest.mark.parametrize(
    ("pin", "version", "expected"),
    [
        (None, "5.5.0", ["does not pin"]),
        ("5.5.0", "5.5.1", ["different patch release"]),
        ("5.5.1.dev3", "5.5.1.dev3+gabc", ["development build"]),
        ("5.5.0", "5.5.0", []),
    ],
)
def test_application_blueprint_warnings(
    installed: Any, pin: str | None, version: str, expected: list[str]
) -> None:
    """`ForgeApplication.blueprint_warnings` reports the pin outcome."""
    installed(version)
    warnings = get_application("forge").blueprint_warnings(_blueprint(pin))
    assert len(warnings) == len(expected)
    for needle, warning in zip(expected, warnings, strict=True):
        assert needle in warning
