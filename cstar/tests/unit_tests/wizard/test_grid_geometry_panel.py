"""Tests for the Grid card's "Enter exact values" toggle and "Copy its geometry"
button: the toggle unlocks the seven read-only geometry boxes, and the copy fills
the grid fields from a roms-tools grid file without attaching it.
"""

import re
from pathlib import Path
from typing import Any

import pytest
from roms_tools.constants import MAXIMUM_GRID_SIZE

from cstar.tests.unit_tests.wizard.helpers import _new_wizard, _write_tiny_netcdf
from cstar.wizard.domain_card import _read_grid_file_geometry
from cstar.wizard.ui import components
from cstar.wizard.wizard import ForgeBlueprintWizard

_KEYS = ("center_lon", "center_lat", "size_x", "size_y", "rot", "nx", "ny")
_EDITING = "forge-geo-shown--editing"
_GRID = {
    "nx": 6,
    "ny": 5,
    "size_x": 500.0,
    "size_y": 400.0,
    "center_lon": -120.5,
    "center_lat": 35.0,
    "rot": 12.0,
}
_VERTICAL = {"N": 7, "theta_s": 6.5, "theta_b": 1.5, "hc": 150.0}


@pytest.fixture(scope="module")
def grid_file(tmp_path_factory: pytest.TempPathFactory) -> Path:
    """A real roms-tools grid file (the bundled ETOPO5 needs no download)."""
    import roms_tools as rt

    grid = rt.Grid(**_GRID, **_VERTICAL, topography_source={"name": "ETOPO5"})
    path = tmp_path_factory.mktemp("grid") / "grid.nc"
    grid.save(path)
    return path


@pytest.fixture
def rebuilds(monkeypatch: pytest.MonkeyPatch) -> list[int]:
    calls: list[int] = []
    orig = ForgeBlueprintWizard._rebuild_now

    def spy(self: ForgeBlueprintWizard) -> None:
        calls.append(1)
        orig(self)

    monkeypatch.setattr(ForgeBlueprintWizard, "_rebuild_now", spy)
    return calls


def _fields(card: Any) -> dict[str, Any]:
    return {k: card.grid_w[k].value for k in _KEYS}


def _boxes_disabled(card: Any) -> list[bool]:
    return [card.grid_w[k].disabled for k in _KEYS]


def _set_path(wiz: ForgeBlueprintWizard, path: Path) -> None:
    """Fill the path box without the auto-attach a typed path triggers."""
    with wiz._suspend():
        wiz.domain_card.grid_file_path.value = str(path)


def _drafts(card: Any) -> dict[str, str]:
    return {k: card.exact_w[k].value for k in _KEYS}


def _type(card: Any, **values: Any) -> None:
    card.geo_edit_chk.value = True
    for k, v in values.items():
        card.exact_w[k].value = str(v)


def test_toggle_shows_drafts_and_locks_the_map(rebuilds: list[int]) -> None:
    wiz = _new_wizard()
    card = wiz.domain_card
    f = _fields(card)
    assert card.geo_exact.layout.display == "none" and not card.geo_edit_chk.value
    assert card.geo_readonly.layout.display == ""
    assert _EDITING not in card.geo_shown._dom_classes
    assert not card.domain_map.locked and card.domain_map.lock_note == ""

    rebuilds.clear()
    card.geo_edit_chk.value = True
    assert _drafts(card) == {
        k: str(v) if k in ("nx", "ny") else f"{v:.10g}" for k, v in f.items()
    }
    assert card.geo_exact.layout.display == ""
    assert card.geo_readonly.layout.display == "none"
    assert {"forge-geo-shown", _EDITING} <= set(card.geo_shown._dom_classes)
    assert card.domain_map.locked and "press Update map" in card.domain_map.lock_note
    assert all(w.disabled for w in card.spacing_w.values())

    geometry = dict(card.domain_map.geometry)
    card.exact_w["center_lat"].value = "12.5"
    card.exact_w["nx"].value = "abc"
    assert rebuilds == [] and _fields(card) == f
    assert card.domain_map.geometry == geometry


def test_update_applies_once(rebuilds: list[int]) -> None:
    wiz = _new_wizard()
    card = wiz.domain_card
    _type(card, center_lat=12.5, size_x=1000, nx=20)
    rebuilds.clear()
    card._on_exact_update(None)
    assert len(rebuilds) == 1
    f = _fields(card)
    assert (f["center_lat"], f["size_x"], f["nx"]) == (12.5, 1000.0, 20)
    assert card.domain_map.geometry == f
    assert card.spacing_w["dx"].value == pytest.approx(50.0)
    assert "\u2713" in card.exact_status.value
    assert card.geo_edit_chk.value  # stays on for further refining
    rebuilds.clear()
    card._on_exact_update(None)  # same values: success, no rebuild
    assert rebuilds == [] and "\u2713" in card.exact_status.value


@pytest.mark.parametrize(
    ("key", "text", "caption"),
    [
        ("center_lon", "", "Center longitude is missing"),
        ("size_x", "abc", "Domain length, east\u2013west is not a number"),
        ("size_y", "inf", "Domain length, north\u2013south is not a number"),
        ("nx", "1.5", "Grid cells, east\u2013west must be a whole number"),
        ("nx", "1", "Grid cells, east\u2013west must be a whole number"),
        ("size_x", "0", "Domain length, east\u2013west must be above 0"),
        ("size_y", str(MAXIMUM_GRID_SIZE + 1), "must be above 0 and at most"),
        ("center_lat", "95", "Center latitude must be between \u221290 and 90"),
        ("center_lat", "90", "Center latitude must be between"),
        ("center_lon", "400", "Center longitude must be between"),
        ("rot", "nan", "Rotation is not a number"),
    ],
)
def test_update_rejects_bad_drafts(
    rebuilds: list[int], key: str, text: str, caption: str
) -> None:
    card = _new_wizard().domain_card
    card.geo_edit_chk.value = True
    before, geometry = _fields(card), dict(card.domain_map.geometry)
    card.exact_w[key].value = text
    rebuilds.clear()
    card._on_exact_update(None)
    assert caption in card.exact_status.value
    assert components.status_class("err") in card.exact_status.value
    assert rebuilds == [] and _fields(card) == before
    assert card.domain_map.geometry == geometry


def test_update_lists_every_problem(rebuilds: list[int]) -> None:
    card = _new_wizard().domain_card
    _type(card, center_lat=95, nx=1.5)
    card.exact_w["size_x"].value = ""
    rebuilds.clear()
    card._on_exact_update(None)
    status = card.exact_status.value
    for part in (
        "Center latitude must be",
        "Grid cells, east\u2013west must be",
        "Domain length, east\u2013west is missing",
    ):
        assert part in status
    assert status.count(" \u00b7 ") == 2 and rebuilds == []


def test_toggle_off_discards_the_drafts(rebuilds: list[int]) -> None:
    card = _new_wizard().domain_card
    before = _fields(card)
    _type(card, center_lat=12.5)
    rebuilds.clear()
    card.geo_edit_chk.value = False
    assert _fields(card) == before and rebuilds == []
    assert card.geo_readonly.layout.display == "" and not card.domain_map.locked
    assert not any(w.disabled for w in card.spacing_w.values())
    assert _EDITING not in card.geo_shown._dom_classes
    card.geo_edit_chk.value = True  # a fresh start, not the old draft
    assert card.exact_w["center_lat"].value == f"{before['center_lat']:.10g}"


def test_catalog_pick_refreshes_the_drafts() -> None:
    card = _new_wizard().domain_card
    _type(card, center_lat=12.5)
    card.domain_dd.value = "gulf-guinea-toy"
    assert _drafts(card) == {
        k: str(v) if k in ("nx", "ny") else f"{v:.10g}"
        for k, v in _fields(card).items()
    }
    assert card.exact_w["center_lat"].value != "12.5"


def test_attached_grid_file_turns_the_toggle_off_and_disables_it(
    monkeypatch: pytest.MonkeyPatch, tmp_path: Path
) -> None:
    import roms_tools

    class Grid:
        nx, ny, N = 10, 8, 5
        center_lon, center_lat, rot = 12.0, 34.0, 0.0
        size_x, size_y = 300.0, 250.0
        theta_s, theta_b, hc = 6.0, 3.0, 200.0

        def __init__(self, **_kw: Any) -> None:
            pass

    monkeypatch.setattr(roms_tools, "Grid", Grid)
    wiz = _new_wizard()
    card = wiz.domain_card
    card.geo_edit_chk.value = True
    _set_path(wiz, _write_tiny_netcdf(tmp_path / "g.nc"))
    card._on_grid_file_attach(None)
    assert not card.geo_edit_chk.value and card.geo_edit_chk.disabled
    assert card.geo_exact.layout.display == "none"
    assert card.domain_map.locked and "Grid file attached" in card.domain_map.lock_note

    card._on_grid_file_detach(None)
    assert not card.geo_edit_chk.disabled and not card.geo_edit_chk.value
    assert not card.domain_map.locked and card.domain_map.lock_note == ""
    assert not any(w.disabled for w in card.spacing_w.values())


def test_toggle_is_invisible_to_the_blueprint_state() -> None:
    wiz = _new_wizard()
    card = wiz.domain_card
    assert "geo_edit_chk" not in card.grid_w
    before = (card.grid_fingerprint, wiz._domain_snapshot())
    card.geo_edit_chk.value = True
    card.exact_w["nx"].value = "99"
    assert (card.grid_fingerprint, wiz._domain_snapshot()) == before


def test_reader_agrees_with_roms_tools(grid_file: Path) -> None:
    import roms_tools as rt

    found = _read_grid_file_geometry(grid_file)
    grid = rt.Grid(filename=str(grid_file))
    assert set(found) == {*_KEYS, *_VERTICAL}
    for k, v in found.items():
        assert v == pytest.approx(getattr(grid, k)), k
    assert {k: found[k] for k in _GRID} == _GRID
    assert {k: found[k] for k in _VERTICAL} == _VERTICAL


def test_copy_geometry_fills_the_fields_with_one_rebuild(
    grid_file: Path, rebuilds: list[int]
) -> None:
    wiz = _new_wizard()
    card = wiz.domain_card
    card.scoord_chk.value = False
    _set_path(wiz, grid_file)
    rebuilds.clear()
    card._on_grid_file_copy(None)

    assert len(rebuilds) == 1
    assert _fields(card) == _GRID
    assert {k: card.grid_w[k].value for k in _VERTICAL} == _VERTICAL
    assert card.scoord_chk.value is True
    assert card.domain_map.geometry == _fields(card)
    assert card.spacing_w["dx"].value == pytest.approx(500.0 / 6, abs=5e-4)
    assert card._grid_file is None and card._grid_file_grid is None
    assert not card.grid_file_attached and not card.domain_map.locked
    assert not card.grid_w["N"].disabled


def test_copy_while_attached_detaches_and_copies(grid_file: Path) -> None:
    wiz = _new_wizard()
    card = wiz.domain_card
    card._grid_file = {"location": str(grid_file), "content_hash": "x"}
    card._set_grid_widgets_locked(True)
    _set_path(wiz, grid_file)
    card._on_grid_file_copy(None)
    assert card._grid_file is None and not card.domain_map.locked
    assert _fields(card) == _GRID


def test_copy_from_a_partial_file_names_what_is_missing(
    tmp_path: Path, grid_file: Path
) -> None:
    import xarray as xr

    with xr.open_dataset(grid_file) as ds:
        attrs = {k: v for k, v in ds.attrs.items() if k not in ("size_x", "size_y")}
        for k in ("theta_s", "theta_b", "hc"):
            attrs.pop(k)
        path = tmp_path / "partial.nc"
        xr.Dataset(attrs=attrs, coords={"xi_rho": range(8), "eta_rho": range(7)}).pipe(
            lambda d: d.assign(z=(("eta_rho", "xi_rho"), [[0.0] * 8] * 7))
        ).to_netcdf(path)
    wiz = _new_wizard()
    card = wiz.domain_card
    before = _fields(card)
    _set_path(wiz, path)
    card._on_grid_file_copy(None)

    after = _fields(card)
    assert (after["nx"], after["ny"]) == (6, 5)
    assert after["center_lon"] == -120.5 and after["rot"] == 12.0
    assert (after["size_x"], after["size_y"]) == (before["size_x"], before["size_y"])
    status = card.grid_file_status.value
    assert "size_x" in status and "size_y" in status and "theta_s" in status
    assert "center_lon" not in status


def test_copy_from_an_unreadable_file_changes_nothing(
    tmp_path: Path, rebuilds: list[int]
) -> None:
    wiz = _new_wizard()
    card = wiz.domain_card
    before = _fields(card)
    rebuilds.clear()
    bad = tmp_path / "bad.nc"
    bad.write_text("not netcdf")
    for path in (bad, _write_tiny_netcdf(tmp_path / "tiny.nc"), tmp_path / "none.nc"):
        _set_path(wiz, path)
        card._on_grid_file_copy(None)
        assert components.status_class("err") in card.grid_file_status.value
        assert _fields(card) == before
    assert rebuilds == []
    assert card._grid_file is None


def test_stylesheet_restores_captions_and_asterisks_while_editing() -> None:
    def declarations(selector: str) -> str:
        match = re.search(
            re.escape(selector) + r"\s*\{([^}]*)\}", components.WIZARD_CSS
        )
        assert match, f"no rule for {selector}"
        return match.group(1)

    base = ".forge-app .forge-geo-shown--editing .forge-field .w"
    assert "color: inherit;" in declarations(base)
    assert "display: inline;" in declarations(base + " .req")
    # After the read-only rules, which they override at equal specificity.
    css = components.WIZARD_CSS
    assert css.index(base) > css.index(".forge-app .forge-geo-shown .forge-field .w")


def test_domain_map_has_a_lock_note_the_script_shows() -> None:
    from cstar.wizard.ui.domain_map import _STATIC, DomainMap

    assert DomainMap().lock_note == ""
    assert DomainMap().traits()["lock_note"].metadata["sync"] is True
    js = (_STATIC / "domain_map.js").read_text()
    assert 'model.get("lock_note")' in js and "change:lock_note" in js
