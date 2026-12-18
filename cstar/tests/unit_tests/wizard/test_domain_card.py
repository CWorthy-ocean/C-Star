"""Tests for the wizard's Domain and grid card: the grid and topography widgets,
the three grid previews, the nested grids' topography and extraction period, and
the lock a pre-made grid file puts on the grid fields.
"""

import copy
import logging
import shutil
from typing import ClassVar

import pytest

from cstar.base.env import BUNDLED_CATALOG_ROOT
from cstar.catalog.domain_catalog import _DEFAULT_CATALOG_ROOT, DomainCatalog
from cstar.roms.outputs import EXTRACT_CHILDREN_MAX
from cstar.tests.unit_tests.wizard.helpers import (
    _nested_config_at_1800,
    _new_wizard,
    _write_tiny_netcdf,
)
from cstar.wizard.fields import _dd_values
from cstar.wizard.wizard import ForgeBlueprintWizard


def test_topo_source_dropdowns_offer_every_source():
    """This grid's, the parent's and a child's topography-source dropdowns offer
    EMOD and the custom file alongside ETOPO5/SRTM15.
    """
    card = ForgeBlueprintWizard().domain_card
    card.nest_enable.value = True
    for dropdown in (
        card.topo_source,
        card.parent_topo_source,
        card._child_rows[0].topo_source,
    ):
        assert {"ETOPO5", "SRTM15", "EMOD", "custom"} <= set(dropdown.options)


def test_custom_topography_preview_compares_the_data_with_the_grid(
    monkeypatch, tmp_path
):
    """Refresh preview draws ``plot_compare`` for a custom topography file, and
    the grid alone when that file is not on this machine (ETOPO5 stands in), the
    source is another one, or a grid file is attached.
    """
    import roms_tools

    calls: list[tuple[str, dict | None]] = []

    class _FakeGrid:
        def __init__(self, **kwargs):
            self.topography_source = kwargs.get("topography_source")

        def plot(self):
            calls.append(("plot", self.topography_source))

        def plot_compare(self):
            calls.append(("plot_compare", self.topography_source))

    monkeypatch.setattr(roms_tools, "Grid", _FakeGrid)
    survey = tmp_path / "survey.csv"
    survey.write_text("lat,lon,z\n55,0,-10\n")
    card = ForgeBlueprintWizard().domain_card

    card.topo_source.value = "custom"
    card.topo_path.value = str(survey)
    card.on_plot(None)
    assert calls.pop() == ("plot_compare", {"name": "custom", "path": str(survey)})
    assert "✓" in card.plot_status.value

    card.topo_path.value = "/hpc/only/survey.csv"
    card.on_plot(None)
    assert calls.pop() == ("plot", None)
    assert "file not found here" in card.plot_status.value

    card.topo_source.value = "EMOD"
    card.topo_path.value = str(survey)
    card.on_plot(None)
    assert calls.pop()[0] == "plot"

    card.topo_source.value = "custom"
    card._grid_file = {"location": "/data/grid.nc", "content_hash": "0"}
    card._grid_file_grid = _FakeGrid()
    card.on_plot(None)
    assert calls.pop() == ("plot", None)


def _previews(card):
    """Each Refresh preview button's handler, status line and image."""
    card.nest_enable.value = True
    card.parent_enable.value = True
    row = card._child_rows[0]
    return (
        (lambda: card.on_plot(None), card.plot_status, card.plot_img),
        (lambda: card._on_nest_plot(row), row.plot_status, row.plot_img),
        (
            lambda: card.on_parent_plot(None),
            card.parent_plot_status,
            card.parent_plot_img,
        ),
    )


def test_failed_preview_hides_the_old_plot(monkeypatch):
    """A Refresh preview whose grid build fails shows the error and no plot, and
    "Zoom to child" does not bring the old one back.
    """
    import roms_tools

    class _PlottableGrid(_FakeGrid):
        def plot(self):
            pass

    def _outside(**kwargs):
        raise ValueError("data does not cover the grid domain")

    monkeypatch.setattr(roms_tools, "plot_nesting", lambda *a, **k: None)
    card = ForgeBlueprintWizard().domain_card
    for refresh, status, img in _previews(card):
        monkeypatch.setattr(roms_tools, "Grid", _PlottableGrid)
        refresh()
        assert "✓" in status.value
        assert img.layout.display != "none"

        monkeypatch.setattr(roms_tools, "Grid", _outside)
        refresh()
        assert "ValueError" in status.value
        assert "✓" not in status.value
        assert img.layout.display == "none"

    row = card._child_rows[0]
    for zoom in (True, False):
        row.zoom_btn.value = zoom
        assert row.plot_img.layout.display == "none"


def test_child_preview_asks_to_fix_the_main_grid_first(monkeypatch):
    """When the main grid can't be built, the child preview says to fix it first
    instead of showing its error; the child's own error is shown as is.
    """
    import roms_tools

    def _grid(**kwargs):
        if kwargs["nx"] == bad_nx:
            raise ValueError("data does not cover the grid domain")
        return _FakeGrid(**kwargs)

    monkeypatch.setattr(roms_tools, "Grid", _grid)
    monkeypatch.setattr(roms_tools, "plot_nesting", lambda *a, **k: None)
    card = ForgeBlueprintWizard().domain_card
    card.nest_enable.value = True
    row = card._child_rows[0]
    card.grid_w["nx"].value, row.w["nx"].value = 10, 20

    bad_nx = 10
    card._on_nest_plot(row)
    assert "Fix the main grid before previewing this child" in row.plot_status.value
    assert "does not cover" not in row.plot_status.value

    bad_nx = 20
    card._on_nest_plot(row)
    assert "does not cover the grid domain" in row.plot_status.value


def test_preview_shows_topography_coverage_warnings(monkeypatch, tmp_path):
    """What roms-tools' topography module logs during a grid build is shown beside
    each Refresh preview, naming the grid (just "Grid" when it is the only one);
    a grid file attached later has none.
    """
    import roms_tools

    def _log(module, message):
        logging.getLogger().handle(
            logging.LogRecord(
                "root", logging.WARNING, f"{module}.py", 1, message, None, None
            )
        )

    class _PartlyCoveredGrid(_FakeGrid):
        def __init__(self, **kwargs):
            super().__init__(**kwargs)
            _log("topography", "5 of 90 water grid points lie outside the data")
            _log("grid", "unrelated")

        def plot(self):
            pass

    monkeypatch.setattr(roms_tools, "Grid", _PartlyCoveredGrid)
    monkeypatch.setattr(roms_tools, "plot_nesting", lambda *a, **k: None)
    card = ForgeBlueprintWizard().domain_card
    previews = _previews(card)
    card._child_rows[0].name.value = "inner"
    handlers = list(logging.getLogger().handlers)
    for (refresh, status, _), names in zip(
        previews,
        (["Main grid"], ["Main grid", "inner"], ["Main grid", "Parent grid"]),
        strict=True,
    ):
        refresh()
        for name in names:
            assert f"⚠ {name}: 5 of 90 water grid points" in status.value
        assert status.value.count("5 of 90") == len(names)
        assert "unrelated" not in status.value
    assert logging.getLogger().handlers == handlers

    card.parent_enable.value = card.nest_enable.value = False
    card.on_plot(None)
    assert "⚠ Grid: 5 of 90" in card.plot_status.value

    card._grid_file = {"location": "/data/grid.nc", "content_hash": "0"}
    card._grid_file_grid = _PartlyCoveredGrid()
    card.on_plot(None)
    assert "5 of 90" not in card.plot_status.value


_BUNDLED_DOMAINS = sorted(
    p.stem for p in (BUNDLED_CATALOG_ROOT / "specs" / "DomainSpec").glob("*.yaml")
)
assert _BUNDLED_DOMAINS, "no bundled DomainSpec files: the glob is stale"


@pytest.mark.parametrize("name", _BUNDLED_DOMAINS)
def test_grid_previews_build_every_bundled_domain(monkeypatch, name):
    """Each bundled DomainSpec previews as this grid, as the nesting child and as
    the parent: every Grid the three Refresh preview buttons build gets only
    keywords ``roms_tools.Grid`` takes. GoA-10th_deg's and NEP-4th_deg's
    ``metadata`` block, kept from the loaded spec, once reached ``Grid(...)``.
    """
    import inspect

    import roms_tools

    grid_signature = inspect.signature(roms_tools.Grid)
    built: list[dict] = []

    class _SignatureGrid:
        def __init__(self, **kwargs):
            grid_signature.bind(**kwargs)  # the real Grid's TypeError
            built.append(kwargs)

        def plot(self):
            pass

    monkeypatch.setattr(roms_tools, "Grid", _SignatureGrid)
    monkeypatch.setattr(roms_tools, "plot_nesting", lambda *a, **k: None)

    wiz = ForgeBlueprintWizard()
    wiz.domain_card.domain_dd.value = name
    wiz.domain_card.nest_enable.value = True
    row = wiz.domain_card._child_rows[0]
    row.domain_dd.value = name
    wiz.domain_card.parent_domain_dd.value = name
    wiz.domain_card.on_plot(None)
    wiz.domain_card._on_nest_plot(row)
    wiz.domain_card.on_parent_plot(None)

    for status in (
        wiz.domain_card.plot_status,
        row.plot_status,
        wiz.domain_card.parent_plot_status,
    ):
        assert "✓" in status.value, status.value
    assert len(built) >= 5  # this grid x3, the child and the parent


def test_parent_plot_is_always_grid_plot_only(monkeypatch):
    """The Grid section's plot is parent-only regardless of nesting state -- the
    parent+child overlay lives in its own Nesting-section plot (see _on_nest_plot).
    """
    import roms_tools

    calls = []

    class _FakeGrid:
        def __init__(self, **kwargs):
            self.kwargs = kwargs

        def plot(self):
            calls.append("plot")

    monkeypatch.setattr(roms_tools, "Grid", _FakeGrid)

    wiz = ForgeBlueprintWizard()
    for nest_enabled in (False, True):
        calls.clear()
        wiz.domain_card.nest_enable.value = nest_enabled
        wiz.domain_card.on_plot(None)
        assert calls == ["plot"], (nest_enabled, wiz.domain_card.plot_status.value)


def test_nest_plot_button_renders_parent_and_child_via_plot_nesting(monkeypatch):
    """Item 1 (revised): a dedicated 'Refresh plot' button in the Nesting section
    builds both grids and renders them via plot_nesting, independent of the parent
    Grid section's plot.
    """
    import roms_tools

    calls = []

    class _FakeGrid:
        def __init__(self, **kwargs):
            self.kwargs = kwargs

        def plot(self):
            calls.append(("plot", self.kwargs))

    def _fake_plot_nesting(parent, child, **kw):
        calls.append(("plot_nesting", parent.kwargs, child.kwargs))

    monkeypatch.setattr(roms_tools, "Grid", _FakeGrid)
    monkeypatch.setattr(roms_tools, "plot_nesting", _fake_plot_nesting, raising=False)

    wiz = ForgeBlueprintWizard()
    wiz.domain_card.nest_enable.value = True
    row = wiz.domain_card._child_rows[0]
    wiz.domain_card._on_nest_plot(row)

    assert any(c[0] == "plot_nesting" for c in calls), row.plot_status.value
    assert not any(c[0] == "plot" for c in calls)  # doesn't touch the parent plot
    assert len(row.plot_img.value) > 0
    # The parent plot/status are untouched by the nesting-section refresh
    # (plot_status still carries its initial empty-state hint).
    assert (
        wiz.domain_card.plot_status.value == "Click Refresh preview to draw the grid."
    )
    assert wiz.domain_card.plot_img.value == b""


def test_nest_plot_zoom_toggle_redraws_without_rebuilding(monkeypatch):
    import cartopy.crs as ccrs
    import matplotlib.pyplot as plt
    import numpy as np
    import roms_tools
    import xarray as xr

    built = []
    lon, lat = np.meshgrid([10.0, 12.0], [40.0, 41.0])

    class _FakeGrid:
        def __init__(self, **kwargs):
            built.append(kwargs)
            dims = ("eta_rho", "xi_rho")
            self.ds = xr.Dataset({"lon_rho": (dims, lon), "lat_rho": (dims, lat)})

    def _fake_plot_nesting(parent, child, **kw):
        _, ax = plt.subplots(subplot_kw={"projection": ccrs.PlateCarree()})
        ax.set_xlim(0, 30)
        ax.set_ylim(30, 50)

    limits = []
    real_savefig = plt.Figure.savefig

    def _spy_savefig(self, *a, **kw):
        limits.append((self.axes[0].get_xlim(), self.axes[0].get_ylim()))
        return real_savefig(self, *a, **kw)

    monkeypatch.setattr(roms_tools, "Grid", _FakeGrid)
    monkeypatch.setattr(roms_tools, "plot_nesting", _fake_plot_nesting, raising=False)
    monkeypatch.setattr(plt.Figure, "savefig", _spy_savefig)

    wiz = ForgeBlueprintWizard()
    wiz.domain_card.nest_enable.value = True
    row = wiz.domain_card._child_rows[0]
    row.zoom_btn.value = True
    assert limits == []

    wiz.domain_card._on_nest_plot(row)
    n_built = len(built)
    xlim, ylim = limits[-1]
    assert xlim == pytest.approx((9.9, 12.1))
    assert ylim == pytest.approx((39.95, 41.05))

    row.zoom_btn.value = False
    assert limits[-1] == ((0, 30), (30, 50))
    assert len(built) == n_built


def test_nest_plot_figure_survives_inline_backend_show(monkeypatch):
    """Regression: plot_nesting calls plt.show() internally (no way to suppress it,
    no return value). Under Jupyter's inline backend, show() renders-and-closes the
    current figure immediately, so a plain plt.gcf() call right after plot_nesting
    returns would grab a fresh *blank* figure instead of the one just drawn -- the
    bug report ("existing plot disappears"). _on_nest_plot must neutralize
    plt.show for the duration of the plot_nesting call so the real figure survives
    to be saved.
    """
    import matplotlib.pyplot as plt
    import roms_tools

    class _FakeGrid:
        def __init__(self, **kwargs):
            self.kwargs = kwargs

    def _fake_plot_nesting(parent, child, **kw):
        fig, ax = plt.subplots()
        ax.plot([0, 1], [0, 1])  # something identifiable on the "real" figure
        plt.show()  # exercises the real plt.show, patched below

    def _inline_backend_show(*a, **kw):
        # Mimic Jupyter's inline backend: render then close the current figure.
        plt.close(plt.gcf())

    captured = {}
    real_savefig = plt.Figure.savefig

    def _spy_savefig(self, *a, **kw):
        captured["axes"] = list(self.axes)
        return real_savefig(self, *a, **kw)

    monkeypatch.setattr(roms_tools, "Grid", _FakeGrid)
    monkeypatch.setattr(roms_tools, "plot_nesting", _fake_plot_nesting, raising=False)
    monkeypatch.setattr(plt, "show", _inline_backend_show)
    monkeypatch.setattr(plt.Figure, "savefig", _spy_savefig)

    wiz = ForgeBlueprintWizard()
    wiz.domain_card.nest_enable.value = True
    row = wiz.domain_card._child_rows[0]
    wiz.domain_card._on_nest_plot(row)

    assert not row.plot_status.value.startswith("<span class='forge-st-err'>"), (
        row.plot_status.value
    )
    # A blank new figure (created after a premature close) would have zero axes;
    # the real drawn figure has one axis with the plotted line.
    assert captured.get("axes"), "expected the drawn figure's axes, got a blank figure"
    assert captured["axes"][0].lines, "the plotted line did not survive plt.show()"


class TestNestedTopographyWidgets:
    """Parent/child grids carry their own topography (see
    ForgeExecutor._nested_topography_pair); the wizard's parent/child pick copies
    the spec's topography, gather emits the keys, and load-back restores them.
    """

    _SPEC: ClassVar[dict] = {
        "grid_kwargs": {"nx": 30, "ny": 40, "size_x": 300.0, "size_y": 400.0},
        "topography_source": "SRTM15",
        "topography_path": "/hpc/data/srtm15_west.nc",
    }

    def _pick_parent(self, wiz, monkeypatch, spec):
        monkeypatch.setattr(wiz.catalog, "domain_data", lambda _name: dict(spec))
        monkeypatch.setattr(wiz.domain_card, "on_parent_plot", lambda _b: None)
        wiz.domain_card.parent_domain_dd.value = (
            wiz.domain_card.parent_domain_dd.options[1]
        )

    def test_parent_pick_copies_spec_topography_and_gather_emits_it(self, monkeypatch):
        wiz = _new_wizard()
        assert wiz.domain_card.parent_topo_source.value == "(same as this grid)"
        self._pick_parent(wiz, monkeypatch, self._SPEC)

        assert wiz.domain_card.parent_enable.value is True
        assert wiz.domain_card.parent_w["nx"].value == 30
        assert wiz.domain_card.parent_topo_source.value == "SRTM15"
        assert wiz.domain_card.parent_topo_path.value == "/hpc/data/srtm15_west.nc"

        pk = wiz._gather()["grid_kwargs_parent"]
        assert pk["topography_source"] == "SRTM15"
        assert pk["topography_path"] == "/hpc/data/srtm15_west.nc"
        assert wiz.config is not None, wiz.review_card.derived.value
        assert wiz.config.domain.grid_kwargs_parent["topography_source"] == "SRTM15"
        assert "SRTM15" in wiz.config.datasets

    def test_parent_pick_with_default_topography_is_explicit_etopo5(self, monkeypatch):
        """A parent spec built with the default dataset says so explicitly: the
        parent must NOT silently inherit this grid's (e.g. EMOD) topography.
        """
        wiz = _new_wizard()
        wiz.domain_card.topo_source.value = "EMOD"
        wiz.domain_card.topo_path.value = "/hpc/data/EMODnet_C2.nc"
        spec = {"grid_kwargs": self._SPEC["grid_kwargs"]}  # no topography keys
        self._pick_parent(wiz, monkeypatch, spec)

        assert wiz.domain_card.parent_topo_source.value == "ETOPO5"
        assert wiz.domain_card.parent_topo_path.value == ""
        pk = wiz._gather()["grid_kwargs_parent"]
        assert pk["topography_source"] == "ETOPO5"
        assert "topography_path" not in pk

    def test_inherit_sentinel_emits_no_keys(self):
        wiz = _new_wizard()
        wiz.domain_card.parent_enable.value = True
        wiz.domain_card.nest_enable.value = True
        wiz.domain_card._child_rows[0].name.value = "inner"
        kw = wiz._gather()
        for gk in (kw["grid_kwargs_parent"], kw["children"]["inner"]["grid_kwargs"]):
            assert "topography_source" not in gk
            assert "topography_path" not in gk

    def test_round_trips_through_populate_from(self, monkeypatch):
        wiz = _new_wizard()
        self._pick_parent(wiz, monkeypatch, self._SPEC)
        wiz.domain_card.nest_enable.value = True
        wiz.domain_card._child_rows[0].name.value = "inner"
        wiz.domain_card._child_rows[0].topo_path.value = "/hpc/data/child_tile.nc"
        wiz._rebuild()
        cfg = wiz.config
        assert cfg is not None, wiz.review_card.derived.value
        child_gk = cfg.domain.children["inner"].grid_kwargs
        assert child_gk["topography_path"] == "/hpc/data/child_tile.nc"
        assert "topography_source" not in child_gk

        wiz2 = ForgeBlueprintWizard()
        wiz2._populate_from(cfg)

        assert wiz2.domain_card.parent_topo_source.value == "SRTM15"
        assert wiz2.domain_card.parent_topo_path.value == "/hpc/data/srtm15_west.nc"
        row2 = wiz2.domain_card._child_rows[0]
        assert row2.topo_source.value == "(same as this grid)"
        assert row2.topo_path.value == "/hpc/data/child_tile.nc"
        assert (
            wiz2._gather()["grid_kwargs_parent"] == wiz._gather()["grid_kwargs_parent"]
        )

    def test_plot_topography_falls_back_when_file_not_local(self, tmp_path):
        from cstar.wizard.domain_card import (
            _effective_nested_topo,
            _plot_topography_source,
        )

        assert _plot_topography_source("ETOPO5", "") == (None, "")
        topo, note = _plot_topography_source("EMOD", "/hpc/only/EMODnet_C2.nc")
        assert topo is None and "EMOD" in note and "not found here" in note
        topo, note = _plot_topography_source("EMOD", "")
        assert topo is None and "no local file" in note
        local = _write_tiny_netcdf(tmp_path / "topo.nc")
        assert _plot_topography_source("EMOD", str(local)) == (
            {"name": "EMOD", "path": str(local)},
            "",
        )
        # inherit: domain pair; source set: domain path is NOT inherited
        assert _effective_nested_topo("(same as this grid)", "", "EMOD", "/d/e.nc") == (
            "EMOD",
            "/d/e.nc",
        )
        assert _effective_nested_topo("SRTM15", "", "EMOD", "/d/e.nc") == ("SRTM15", "")
        assert _effective_nested_topo(
            "(same as this grid)", "/p.nc", "EMOD", "/d/e.nc"
        ) == (
            "EMOD",
            "/p.nc",
        )

    def test_parent_plot_builds_parent_with_its_own_topography(
        self, monkeypatch, tmp_path
    ):
        """The parent plot builds the parent grid with the parent's topography
        (when the file is available here) -- so a parent falling outside its
        dataset's coverage fails in the preview, not only at executor time.
        """
        import roms_tools

        calls: list[dict] = []

        class _G:
            def __init__(self, **kw):
                calls.append(kw)

        monkeypatch.setattr(roms_tools, "Grid", _G)
        monkeypatch.setattr(roms_tools, "plot_nesting", lambda *a, **k: None)
        wiz = _new_wizard()
        local = _write_tiny_netcdf(tmp_path / "parent_topo.nc")
        wiz.domain_card.parent_enable.value = True
        wiz.domain_card.parent_topo_source.value = "EMOD"
        wiz.domain_card.parent_topo_path.value = str(local)
        wiz.domain_card.topo_source.value = (
            "SRTM15"  # this grid: no local file -> fallback
        )

        wiz.domain_card.on_parent_plot(None)

        parent_kw, this_kw = calls[0], calls[1]
        assert parent_kw["topography_source"] == {"name": "EMOD", "path": str(local)}
        assert "topography_source" not in this_kw
        assert (
            "SRTM15" in wiz.domain_card.parent_plot_status.value
        )  # fallback note for this grid
        assert "EMOD" not in wiz.domain_card.parent_plot_status.value


def test_nest_period_loads_from_the_domain_over_a_stale_snapshot():
    """A stored extract_period that differs from ``domain.nest_period`` (a
    workplan override of the domain's period, a hand edit) is a stale copy: the
    run writes nest_period, so the wizard shows and keeps that.
    """
    cfg = _nested_config_at_1800()
    settings = copy.deepcopy(cfg.model_settings)
    settings["extract_data"]["extract_period"] = 3600.0
    wiz2 = _new_wizard()
    wiz2._populate_from(cfg.model_copy(update={"model_settings": settings}))

    assert wiz2.domain_card.nest_period.value == 1800.0
    assert wiz2.config.model_settings["extract_data"]["extract_period"] == 1800.0
    assert wiz2._gather()["nest_period"] == 1800.0


def test_nest_period_loads_without_an_extract_period():
    wiz = _new_wizard()
    wiz.domain_card.nest_enable.value = True
    wiz.domain_card._child_rows[0].name.value = "inner"
    wiz.domain_card.nest_period.value = 1800.0
    wiz._rebuild()
    cfg = wiz.config
    settings = copy.deepcopy(cfg.model_settings)
    del settings["extract_data"]["extract_period"]

    wiz2 = _new_wizard()
    wiz2._populate_from(cfg.model_copy(update={"model_settings": settings}))
    assert wiz2.domain_card.nest_period.value == 1800.0
    assert wiz2.config.model_settings["extract_data"]["extract_period"] == 1800.0


def test_set_grid_widgets_locked_toggles_grid_lock_banner():
    wiz = ForgeBlueprintWizard()
    assert wiz.domain_card.grid_lock_banner.layout.display == "none"

    wiz.domain_card._set_grid_widgets_locked(True)
    assert wiz.domain_card.grid_lock_banner.layout.display == ""

    wiz.domain_card._set_grid_widgets_locked(False)
    assert wiz.domain_card.grid_lock_banner.layout.display == "none"


def test_child_boundary_boxes_are_read_only():
    wiz = _new_wizard()
    bnd = wiz.domain_card.bnd
    assert not any(w.disabled for w in bnd.values())
    wiz.domain_card.parent_enable.value = True
    assert all(w.disabled for w in bnd.values())
    wiz.domain_card.parent_enable.value = False
    assert not any(w.disabled for w in bnd.values())


class TestChildRows:
    @staticmethod
    def _two_children():
        wiz = _new_wizard()
        card = wiz.domain_card
        card.nest_enable.value = True
        first = card._child_rows[0]
        first.name.value = "monterey"
        first.w["nx"].value = 14
        card._add_child_row()
        second = card._child_rows[1]
        second.name.value = "sf-bay"
        second.pressure_fluxes.value = True
        card.nest_period.value = 1800.0
        return wiz

    def test_ticking_the_checkbox_adds_one_row_and_no_more(self):
        wiz = _new_wizard()
        card = wiz.domain_card
        assert card._child_rows == []

        card.nest_enable.value = True
        card.nest_enable.value = False
        card.nest_enable.value = True

        assert len(card._child_rows) == 1
        assert card.child_rows_box.children == (card._child_rows[0].widget,)

    def test_ticking_the_checkbox_names_the_first_child(self):
        wiz = _new_wizard()

        wiz.domain_card.nest_enable.value = True

        assert wiz.domain_card._child_rows[0].name.value == "child"
        assert wiz.config is not None
        assert list(wiz.config.domain.children) == ["child"]

    def test_children_are_gathered_in_row_order(self):
        wiz = self._two_children()

        kw = wiz._gather()

        assert list(kw["children"]) == ["monterey", "sf-bay"]
        assert kw["children"]["monterey"]["grid_kwargs"]["nx"] == 14
        assert kw["children"]["monterey"]["include_pressure_fluxes"] is False
        assert kw["children"]["sf-bay"]["include_pressure_fluxes"] is True
        assert kw["nest_period"] == 1800.0
        assert list(wiz.config.domain.children) == ["monterey", "sf-bay"]

    def test_removing_a_row_drops_its_child(self):
        wiz = self._two_children()
        card = wiz.domain_card

        card._remove_child_row(card._child_rows[0])

        assert list(wiz._gather()["children"]) == ["sf-bay"]
        assert len(card.child_rows_box.children) == 1

        card._remove_child_row(card._child_rows[0])

        assert card.nest_enable.value is False
        assert "children" not in wiz._gather()

    @pytest.mark.parametrize("name", ["salish_sea", "a" * 21, ""])
    def test_a_bad_name_is_refused_with_the_message(self, name):
        wiz = self._two_children()
        rows = wiz.domain_card._child_rows

        rows[1].name.value = name

        with pytest.raises(ValueError, match="child"):
            wiz._gather()
        assert wiz.config is None
        if name:
            assert name in rows[1].name_status.value
        assert rows[0].name_status.value == ""

    def test_unequal_n_warns_only_without_pio(self):
        wiz = self._two_children()
        card = wiz.domain_card
        first, second = card._child_rows
        wiz.run_card.use_pio_chk.value = True
        second.w["N"].value = first.w["N"].value + 5
        assert card.child_n_status.value == ""

        wiz.run_card.use_pio_chk.value = False
        assert "same N" in card.child_n_status.value

        second.w["N"].value = first.w["N"].value
        assert card.child_n_status.value == ""

    def test_a_duplicate_name_is_refused_on_both_rows(self):
        wiz = self._two_children()
        rows = wiz.domain_card._child_rows

        rows[1].name.value = "monterey"

        with pytest.raises(ValueError, match="more than one"):
            wiz._gather()
        assert wiz.config is None
        for row in rows:
            assert "more than one" in row.name_status.value

    def test_two_children_round_trip_through_populate_from(self):
        wiz = self._two_children()
        cfg = wiz.config
        assert cfg is not None, wiz.review_card.derived.value

        wiz2 = _new_wizard()
        wiz2._populate_from(cfg)

        card2 = wiz2.domain_card
        assert card2.nest_enable.value is True
        assert [r.name.value for r in card2._child_rows] == ["monterey", "sf-bay"]
        assert card2._child_rows[0].w["nx"].value == 14
        assert card2._child_rows[1].pressure_fluxes.value is True
        assert card2.nest_period.value == 1800.0
        assert wiz2._gather()["children"] == wiz._gather()["children"]

    def test_the_add_button_disables_at_the_maximum(self):
        wiz = _new_wizard()
        card = wiz.domain_card
        card.nest_enable.value = True

        for _ in range(EXTRACT_CHILDREN_MAX - 1):
            assert card.add_child_btn.disabled is False
            card._add_child_row()

        assert len(card._child_rows) == EXTRACT_CHILDREN_MAX
        assert card.add_child_btn.disabled is True

        card._remove_child_row(card._child_rows[-1])

        assert card.add_child_btn.disabled is False

    def test_a_child_presets_metadata_block_is_dropped(self, monkeypatch):
        spec = {
            "grid_kwargs": {
                "nx": 30,
                "ny": 40,
                "size_x": 300.0,
                "size_y": 400.0,
                "metadata": {"period": 1800.0},
            }
        }
        wiz = _new_wizard()
        card = wiz.domain_card
        monkeypatch.setattr(wiz.catalog, "domain_data", lambda _name: dict(spec))
        monkeypatch.setattr(card, "_on_nest_plot", lambda _row: None)
        card.nest_enable.value = True
        row = card._child_rows[0]
        row.name.value = "inner"
        row.domain_dd.value = _dd_values(row.domain_dd)[1]

        cfg = wiz.config
        assert cfg is not None, wiz.review_card.derived.value
        assert cfg.domain.children["inner"].grid_kwargs["nx"] == 30
        assert "metadata" not in cfg.domain.children["inner"].grid_kwargs
        assert "metadata" not in row.grid_kwargs()


class _FakeGrid:
    def __init__(self, **kwargs):
        self.kwargs = kwargs


def _set_cells(widgets, size_x, size_y, n=10):
    widgets["nx"].value = n
    widgets["ny"].value = n
    widgets["size_x"].value = size_x
    widgets["size_y"].value = size_y


@pytest.mark.parametrize(
    ("child_size", "expected"),
    [((10.0, 40.0), "5.0:1 in x"), ((40.0, 10.0), "5.0:1 in y"), ((12.5, 12.5), "")],
)
def test_child_plot_warns_past_4_to_1(monkeypatch, child_size, expected):
    import roms_tools

    monkeypatch.setattr(roms_tools, "Grid", _FakeGrid)
    monkeypatch.setattr(roms_tools, "plot_nesting", lambda *a, **k: None)
    wiz = _new_wizard()
    card = wiz.domain_card
    _set_cells(card.grid_w, 50.0, 50.0)  # 5 km cells
    card.nest_enable.value = True
    row = card._child_rows[0]
    _set_cells(row.w, *child_size)

    card._on_nest_plot(row)

    assert "✓" in row.plot_status.value
    if expected:
        assert expected in row.plot_status.value
        assert row.plot_status.value.count(":1 in") == 1
    else:
        assert "⚠" not in row.plot_status.value


def test_parent_preview_warns_when_this_grid_is_past_4_to_1(monkeypatch):
    import roms_tools

    monkeypatch.setattr(roms_tools, "Grid", _FakeGrid)
    monkeypatch.setattr(roms_tools, "plot_nesting", lambda *a, **k: None)
    wiz = _new_wizard()
    card = wiz.domain_card
    _set_cells(card.grid_w, 50.0, 50.0)  # 5 km cells
    card.parent_enable.value = True
    _set_cells(card.parent_w, 100.0, 300.0)  # 2:1 in x, 6:1 in y

    card.on_parent_plot(None)

    assert "6.0:1 in y" in card.parent_plot_status.value
    assert "in x" not in card.parent_plot_status.value


_CHILD_ROW_SETTINGS = {
    "nx": 14,
    "ny": 9,
    "N": 7,
    "size_x": 120.0,
    "size_y": 80.0,
    "center_lon": -122.5,
    "center_lat": 36.8,
    "rot": -15.0,
    "theta_s": 6.5,
    "theta_b": 1.5,
    "hc": 150.0,
}


def test_parent_preview_draws_nothing_unless_this_is_a_child_grid(monkeypatch):
    import roms_tools

    def no_grid(**_kwargs):
        raise AssertionError("no grid should be built")

    monkeypatch.setattr(roms_tools, "Grid", no_grid)
    card = _new_wizard().domain_card
    card.parent_plot_img.layout.display = ""

    card.on_parent_plot(None)

    assert card.parent_plot_img.layout.display == "none"
    assert "This is a child grid" in card.parent_plot_status.value


def test_a_child_row_saves_a_spec_that_loads_it_as_a_child(tmp_path, monkeypatch):
    """Every grid setting of a saved child row comes back when the spec is picked
    as the main grid of a fresh wizard and as another child row's preset.
    """
    root = tmp_path / "catalog"
    shutil.copytree(_DEFAULT_CATALOG_ROOT, root)
    catalog = DomainCatalog(catalog_root=root)
    wiz = ForgeBlueprintWizard(catalog=catalog)
    card = wiz.domain_card
    card.grid_w["nx"].value = 30
    card.topo_source.value = "SRTM15"
    card.nest_enable.value = True
    row = card._child_rows[0]
    row.name.value = "inner"
    for key, value in _CHILD_ROW_SETTINGS.items():
        assert row.w[key].value != value
        row.w[key].value = value
    row.topo_source.value = "EMOD"
    row.topo_path.value = "/data/emod.nc"
    row.save_name.value = "my-child"
    saved = row.grid_kwargs()

    card._on_save_child(row)

    assert "Saved 'my-child'" in row.save_status.value, row.save_status.value
    data = catalog.domain_data("my-child")
    assert data["grid_name"] == "my-child"
    assert "children" not in data
    assert "partitioning" not in data
    assert data["grid_kwargs_parent"]["nx"] == 30
    assert data["grid_kwargs_parent"]["topography_source"] == "SRTM15"

    main = ForgeBlueprintWizard(catalog=catalog).domain_card
    main.domain_dd.value = "my-child"
    loaded = main._base_grid_kwargs()
    assert {k: loaded.get(k) for k in _CHILD_ROW_SETTINGS} == _CHILD_ROW_SETTINGS
    assert (main.topo_source.value, main.topo_path.value) == ("EMOD", "/data/emod.nc")
    assert main.parent_enable.value is True
    assert main.parent_w["nx"].value == 30
    assert main.parent_topo_source.value == "SRTM15"

    other = ForgeBlueprintWizard(catalog=catalog).domain_card
    monkeypatch.setattr(other, "_on_nest_plot", lambda _row: None)
    other.nest_enable.value = True
    other_row = other._child_rows[0]
    other_row.domain_dd.value = "my-child"
    assert other_row.grid_kwargs() == saved


def test_a_child_spec_save_refuses_a_bad_name():
    wiz = _new_wizard()
    card = wiz.domain_card
    card.nest_enable.value = True
    row = card._child_rows[0]
    row.save_name.value = "a/b"

    card._on_save_child(row)

    assert "Invalid name" in row.save_status.value


def test_a_child_spec_save_keeps_the_edits_of_a_picked_domain(tmp_path):
    root = tmp_path / "catalog"
    shutil.copytree(_DEFAULT_CATALOG_ROOT, root)
    catalog = DomainCatalog(catalog_root=root)
    wiz = ForgeBlueprintWizard(catalog=catalog)
    card = wiz.domain_card
    picked = _dd_values(card.domain_dd)[1]
    card.domain_dd.value = picked
    card.grid_w["nx"].value += 7
    nx = card.grid_w["nx"].value
    card.nest_enable.value = True
    row = card._child_rows[0]
    row.name.value = "inner"
    row.save_name.value = "my-child"

    card._on_save_child(row)

    assert "Saved 'my-child'" in row.save_status.value, row.save_status.value
    assert card.domain_dd.value == picked
    assert "my-child" in _dd_values(card.domain_dd)
    assert card.grid_w["nx"].value == nx
    assert card._child_rows == [row]
    assert card.nest_enable.value is True


def test_a_saved_child_builds_on_as_a_middle_grid(tmp_path):
    """Outer -> middle -> inner: a child spec saved from the outer grid loads as a
    child, with only its boundary boxes locked (the parent sets them); adding its
    own child makes it a child and a parent at once.
    """
    root = tmp_path / "catalog"
    shutil.copytree(_DEFAULT_CATALOG_ROOT, root)
    catalog = DomainCatalog(catalog_root=root)
    outer = ForgeBlueprintWizard(catalog=catalog)
    outer.domain_card.grid_w["nx"].value = 30
    outer.domain_card.nest_enable.value = True
    row = outer.domain_card._child_rows[0]
    row.name.value = "middle"
    row.w["nx"].value = 14
    row.save_name.value = "middle"
    outer.domain_card._on_save_child(row)
    assert "Saved 'middle'" in row.save_status.value, row.save_status.value

    wiz = ForgeBlueprintWizard(catalog=catalog)
    card = wiz.domain_card
    card.domain_dd.value = "middle"

    assert card.parent_enable.value is True
    assert card.parent_w["nx"].value == 30
    assert card.grid_w["nx"].value == 14
    assert card.nest_enable.value is False
    assert all(w.disabled for w in card.bnd.values())
    editable = [
        *card.grid_w.values(),
        *card.parent_w.values(),
        card.parent_enable,
        card.nest_enable,
    ]
    assert not any(w.disabled for w in editable)

    card.nest_enable.value = True
    inner = card._child_rows[0]
    inner.name.value = "inner"

    assert all(w.disabled for w in card.bnd.values())
    editable = [
        *inner.w.values(),
        inner.name,
        inner.topo_source,
        inner.topo_path,
        inner.pressure_fluxes,
        card.nest_period,
        card.add_child_btn,
        card.parent_enable,
    ]
    assert not any(w.disabled for w in editable)
    cfg = wiz.config
    assert cfg is not None, wiz.review_card.derived.value
    assert cfg.domain.is_child and cfg.domain.is_parent
    assert cfg.domain.grid_kwargs_parent["nx"] == 30
    assert list(cfg.domain.children) == ["inner"]
    assert cfg.forcing.boundary is None
    assert "extract_data" in cfg.model_settings
