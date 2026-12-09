"""The Forge wizard's roms-tools pin: a new blueprint pins the installed version, a
loaded one keeps its own pin (or none) through every edit and save, and one button
on the review card moves it to the installed version.
"""

from pathlib import Path

import pytest
import yaml

from cstar.applications.forge.blueprint import PackagePin
from cstar.tests.unit_tests.wizard.helpers import _new_wizard
from cstar.wizard.wizard import ForgeBlueprintWizard

_REPO = Path(__file__).resolve().parents[4]
_UNPINNED = _REPO / "cstar/catalog/bundled/blueprints/forge/wio-toy-example.yaml"
_INSTALLED = "5.5.1.dev3+gabc"


@pytest.fixture(autouse=True)
def installed(monkeypatch):
    monkeypatch.setattr(
        "cstar.applications.forge.stack.installed_roms_tools", lambda: _INSTALLED
    )


def _pin_of(path: Path) -> object:
    return (yaml.safe_load(path.read_text()).get("code") or {}).get("roms_tools")


def _save(wiz: ForgeBlueprintWizard, path: Path) -> Path:
    wiz.review_card.save_path.value = str(path)
    wiz.review_card._on_save(None)
    assert "Saved" in wiz.review_card.save_status.value
    return path


def _load(wiz: ForgeBlueprintWizard, path: Path) -> None:
    wiz.load_path.value = str(path)
    wiz._on_load_path(None)
    assert "Loaded" in wiz.load_status.value, wiz.load_status.value
    assert wiz.config is not None


def _pinned_file(tmp_path: Path, version: str) -> Path:
    wiz = _new_wizard()
    wiz._carried_roms_tools_pin = PackagePin(version=version)
    wiz._rebuild()
    return _save(wiz, tmp_path / "pinned.yaml")


def _edit_and_save(wiz: ForgeBlueprintWizard, path: Path) -> None:
    wiz.review_card.description.value = "an edited description"
    wiz.run_card.end.value = wiz.run_card.end.value.replace(
        day=wiz.run_card.end.value.day + 1
    )
    assert wiz.config is not None
    _save(wiz, path)


def test_a_new_blueprint_pins_the_installed_public_version(tmp_path):
    wiz = _new_wizard()
    assert wiz.config.code.roms_tools == PackagePin(version="5.5.1.dev3")
    assert _pin_of(_save(wiz, tmp_path / "new.yaml")) == {"version": "5.5.1.dev3"}


def test_a_new_blueprint_is_unpinned_without_roms_tools(monkeypatch):
    monkeypatch.setattr(
        "cstar.applications.forge.stack.installed_roms_tools", lambda: None
    )
    assert _new_wizard().config.code.roms_tools is None


def test_a_non_pep440_installed_version_leaves_a_new_blueprint_unpinned(monkeypatch):
    monkeypatch.setattr(
        "cstar.applications.forge.stack.installed_roms_tools", lambda: "not-a-version"
    )
    assert _new_wizard().config.code.roms_tools is None


def test_a_loaded_pin_survives_edits_and_saves(tmp_path):
    source = _pinned_file(tmp_path, "5.4.0")
    wiz = _new_wizard()
    _load(wiz, source)
    assert wiz.config.code.roms_tools == PackagePin(version="5.4.0")
    out = tmp_path / "out.yaml"
    _edit_and_save(wiz, out)
    assert wiz.config.code.roms_tools == PackagePin(version="5.4.0")
    assert _pin_of(out) == {"version": "5.4.0"}
    assert _pin_of(_save(wiz, tmp_path / "again.yaml")) == {"version": "5.4.0"}


def test_a_loaded_pin_survives_an_upload(tmp_path):
    wiz = _new_wizard()
    wiz._load_bytes(_pinned_file(tmp_path, "5.4.0").read_bytes())
    assert wiz.config.code.roms_tools == PackagePin(version="5.4.0")


def test_a_loaded_unpinned_blueprint_stays_unpinned(tmp_path):
    wiz = _new_wizard()
    _load(wiz, _UNPINNED)
    assert wiz.config.code.roms_tools is None
    out = tmp_path / "out.yaml"
    _edit_and_save(wiz, out)
    assert wiz.config.code.roms_tools is None
    assert _pin_of(out) is None


def test_a_pinned_load_after_an_unpinned_one_takes_the_new_pin(tmp_path):
    wiz = _new_wizard()
    _load(wiz, _UNPINNED)
    _load(wiz, _pinned_file(tmp_path, "5.4.0"))
    assert wiz.config.code.roms_tools == PackagePin(version="5.4.0")


def test_the_button_pins_a_loaded_blueprint_to_the_installed_version(tmp_path):
    wiz = _new_wizard()
    _load(wiz, _UNPINNED)
    card = wiz.review_card
    assert not card.pin_btn.disabled
    card.pin_btn.click()
    assert wiz.config.code.roms_tools == PackagePin(version="5.5.1.dev3")
    assert _pin_of(_save(wiz, tmp_path / "out.yaml")) == {"version": "5.5.1.dev3"}
    assert card.pin_btn.disabled


def test_the_button_is_disabled_when_the_pin_matches():
    card = _new_wizard().review_card
    assert card.pin_btn.disabled


def test_the_button_is_disabled_without_roms_tools(monkeypatch):
    monkeypatch.setattr(
        "cstar.applications.forge.stack.installed_roms_tools", lambda: None
    )
    assert _new_wizard().review_card.pin_btn.disabled


def test_the_readout_shows_the_pin_and_the_installed_version(tmp_path):
    wiz = _new_wizard()
    readout = wiz.review_card.pin_readout
    assert "roms-tools 5.5.1.dev3+gabc installed" in readout.value
    assert "pinned 5.5.1.dev3" in readout.value
    assert "matches" in readout.value

    _load(wiz, _UNPINNED)
    assert "not pinned" in readout.value

    _load(wiz, _pinned_file(tmp_path, "5.4.0"))
    assert "pinned 5.4.0" in readout.value
    assert "refused" in readout.value
    assert 'title="' in readout.value
