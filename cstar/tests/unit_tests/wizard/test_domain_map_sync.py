"""Tests that the Grid card's domain map and its numeric geometry fields stay in
step: typed edits, catalog picks, blueprint loads and grid-file attaches move the
map, and a map commit (the browser's one write per drag) updates the fields with a
single rebuild.
"""

from typing import Any

import pytest

from cstar.base.env import BUNDLED_CATALOG_ROOT
from cstar.tests.unit_tests.wizard.helpers import (
    _descendants,
    _is_in_tree,
    _new_wizard,
    _write_tiny_netcdf,
)
from cstar.wizard.wizard import ForgeBlueprintWizard

_KEYS = ("center_lon", "center_lat", "size_x", "size_y", "rot", "nx", "ny")
_INT_KEYS = ("nx", "ny")
_NEW = {
    "center_lon": -120.5,
    "center_lat": 35.25,
    "size_x": 800.0,
    "size_y": 600.0,
    "rot": 15.0,
    "nx": 80,
    "ny": 60,
}


def _fields(wiz: ForgeBlueprintWizard) -> dict[str, Any]:
    return {k: wiz.domain_card.grid_w[k].value for k in _KEYS}


def _assert_typed(geometry: dict[str, Any]) -> None:
    assert set(geometry) == set(_KEYS)
    for k, v in geometry.items():
        assert type(v) is (int if k in _INT_KEYS else float), k


@pytest.fixture
def rebuilds(monkeypatch: pytest.MonkeyPatch) -> list[int]:
    """One entry per call the wizard makes to ``_rebuild_now`` after this point."""
    # The wizard is built per test, so this is patched on the class and counts
    # every instance; each test makes one.
    calls: list[int] = []
    orig = ForgeBlueprintWizard._rebuild_now

    def spy(self: ForgeBlueprintWizard) -> None:
        calls.append(1)
        orig(self)

    monkeypatch.setattr(ForgeBlueprintWizard, "_rebuild_now", spy)
    return calls


class _FakeGrid:
    nx, ny, N = 10, 8, 5
    center_lon, center_lat, rot = 12.0, 34.0, 0.0
    size_x, size_y = 300.0, 250.0
    theta_s, theta_b, hc = 6.0, 3.0, 200.0

    def __init__(self, **_kwargs: Any) -> None:
        pass


def test_map_starts_at_the_field_values() -> None:
    wiz = _new_wizard()
    geo = wiz.domain_card.domain_map.geometry
    _assert_typed(geo)
    assert geo == _fields(wiz)


def test_typing_in_a_field_moves_the_map() -> None:
    wiz = _new_wizard()
    wiz.domain_card.grid_w["center_lat"].value = 12.5
    wiz.domain_card.grid_w["nx"].value = 77
    geo = wiz.domain_card.domain_map.geometry
    _assert_typed(geo)
    assert geo["center_lat"] == 12.5
    assert geo["nx"] == 77
    assert geo == _fields(wiz)


def test_map_commit_updates_every_field_with_one_rebuild(rebuilds: list[int]) -> None:
    wiz = _new_wizard()
    card = wiz.domain_card
    card._boundaries_derived = True
    card.derive_status.value = "derived"
    rebuilds.clear()

    card.domain_map.geometry = dict(_NEW)

    assert _fields(wiz) == _NEW
    assert len(rebuilds) == 1
    assert card._boundaries_derived is False
    # Cleared, then the rebuild's own "not derived yet" warning shows (as for a typed edit).
    assert card.derive_status.value != "derived"
    assert "not derived yet" in card.derive_status.value
    assert card.domain_map.geometry == _NEW
    assert wiz.config is not None


def test_map_commit_coerces_whole_numbers_to_int() -> None:
    wiz = _new_wizard()
    wiz.domain_card.domain_map.geometry = {**_NEW, "nx": 80.0, "ny": 60.0}
    for k in _INT_KEYS:
        assert type(wiz.domain_card.grid_w[k].value) is int


def test_map_commit_equal_to_the_fields_does_not_rebuild(rebuilds: list[int]) -> None:
    wiz = _new_wizard()
    rebuilds.clear()
    wiz.domain_card.domain_map.geometry = dict(_fields(wiz))
    assert rebuilds == []


def test_picking_a_catalog_domain_moves_the_map() -> None:
    wiz = _new_wizard()
    before = dict(wiz.domain_card.domain_map.geometry)
    names = sorted(
        p.stem for p in (BUNDLED_CATALOG_ROOT / "specs" / "DomainSpec").glob("*.yaml")
    )
    wiz.domain_card.domain_dd.value = "gulf-guinea-toy"
    assert "gulf-guinea-toy" in names
    geo = wiz.domain_card.domain_map.geometry
    _assert_typed(geo)
    assert geo != before
    assert geo == {
        "center_lon": 4.0,
        "center_lat": -1.0,
        "size_x": 4000.0,
        "size_y": 2000.0,
        "rot": 0.0,
        "nx": 10,
        "ny": 10,
    }
    assert geo == _fields(wiz)


def test_loading_a_blueprint_moves_the_map() -> None:
    src = _new_wizard()
    for k, v in _NEW.items():
        src.domain_card.grid_w[k].value = v
    src._rebuild()
    assert src.config is not None

    wiz = ForgeBlueprintWizard()
    wiz._populate_from(src.config)

    assert wiz.domain_card.domain_map.geometry == _NEW
    assert wiz.domain_card.domain_map.geometry == _fields(wiz)


def test_grid_file_locks_the_map_and_shows_the_file(
    monkeypatch: pytest.MonkeyPatch, tmp_path: Any
) -> None:
    import roms_tools

    monkeypatch.setattr(roms_tools, "Grid", _FakeGrid)
    wiz = _new_wizard()
    card = wiz.domain_card
    before = _fields(wiz)
    assert card.domain_map.locked is False

    card.grid_file_path.value = str(_write_tiny_netcdf(tmp_path / "grid.nc"))
    card._on_grid_file_attach(None)

    assert card.domain_map.locked is True
    assert card.domain_map.geometry == {
        "center_lon": 12.0,
        "center_lat": 34.0,
        "size_x": 300.0,
        "size_y": 250.0,
        "rot": 0.0,
        "nx": 10,
        "ny": 8,
    }

    card._on_grid_file_detach(None)

    assert card.domain_map.locked is False
    assert card.domain_map.geometry == before == _fields(wiz)


def test_map_sits_in_the_geometry_subsection_above_the_preview() -> None:
    wiz = _new_wizard()
    card = wiz.domain_card
    box = next(
        w
        for w in _descendants(wiz.widget)
        if _is_in_tree(w, card.domain_map)
        and _is_in_tree(w, card.plot_img)
        and _is_in_tree(w, card.grid_w["nx"])
        and not _is_in_tree(w, card.scoord_chk)
        and not _is_in_tree(w, card.hmin)
    )
    order = list(_descendants(box))
    assert order.index(card.domain_map) < order.index(card.plot_img)
