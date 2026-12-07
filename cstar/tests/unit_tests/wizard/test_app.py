"""Tests for the wizard behind its catalog bar (cstar.wizard.app), and for the
Blueprint page the shell builds around it (``cstar.wizard.ui.shell.blueprint_app``).
"""

import shutil
from pathlib import Path

import pytest

from cstar.base.env import BUNDLED_CATALOG_ROOT
from cstar.wizard.app import ForgeBlueprintWizardApp
from cstar.wizard.review_card import WorkplanHooks
from cstar.wizard.wizard import ForgeBlueprintWizard


def test_wizard_app_widget_is_outer_and_holds_a_catalog_bar():
    from cstar.wizard.app import ForgeBlueprintWizardApp

    app = ForgeBlueprintWizardApp()
    assert app.widget is app._outer
    assert app._bar.widget in app._outer.children
    assert "forge-catalog-bar" in app._bar.widget._dom_classes


def test_catalog_bar_loads_a_single_url_as_one_read_only_store(monkeypatch):
    """A URL typed in the catalog bar is one store, not split at its ``:``."""
    import ipywidgets as w

    from cstar.wizard import wizard as wizard_module
    from cstar.wizard.app import ForgeBlueprintWizardApp

    app = ForgeBlueprintWizardApp()
    store_calls = []
    stack_calls = []
    store = object()

    def fake_store(**kwargs):
        store_calls.append(kwargs)
        return store

    def fake_stack(entries):
        stack_calls.append(entries)
        return object()

    class FakeWizard:
        def __init__(self, catalog):
            self.catalog = catalog
            self.widget = w.Label("inner")

        def set_workplan_hooks(self, hooks):
            pass

    monkeypatch.setattr("cstar.catalog.domain_catalog.DomainCatalog", fake_store)
    monkeypatch.setattr("cstar.catalog.domain_catalog.build_catalog_stack", fake_stack)
    monkeypatch.setattr(wizard_module, "ForgeBlueprintWizard", FakeWizard)
    monkeypatch.setattr(app._bar, "set_status_for", lambda cat: None)

    app._load("https://github.com/o/r")

    assert store_calls == [{"catalog_root": "https://github.com/o/r"}]
    assert stack_calls == []
    assert app.inner.catalog is store


def test_blueprint_app_from_shell_builds():
    from cstar.wizard.ui.shell import blueprint_app

    shell = blueprint_app()
    assert shell.stack.children  # must not raise, and must hold the page


def test_open_in_builder_is_hidden_without_hooks(tmp_path):
    assert ForgeBlueprintWizard().review_card.open_workplan_btn.layout.display == "none"
    app = ForgeBlueprintWizardApp(str(tmp_path / "catalog"))
    assert app.inner is not None
    assert app.inner.review_card.open_workplan_btn.layout.display == "none"
    hooks = WorkplanHooks(open_steps=lambda p, n: None, saved=lambda: None)
    app.set_workplan_hooks(hooks)
    assert app.inner.review_card.open_workplan_btn.layout.display == ""
    app._load(str(tmp_path / "catalog"))
    assert app.inner.review_card._workplan_hooks is hooks
    assert app.inner.review_card.open_workplan_btn.layout.display == ""


@pytest.fixture
def removed_layout_catalog(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> Path:
    """A catalog holding a spec in the layout removed in 0.20.0, set as ``CSTAR_CATALOG``.

    The default catalog stack, which a blank catalog bar loads, refuses it.
    """
    root = tmp_path / "old-catalog"
    (root / "ForcingSpec").mkdir(parents=True)
    shutil.copy(
        BUNDLED_CATALOG_ROOT / "specs" / "ForcingSpec" / "glorys-era5-physics.yaml",
        root / "ForcingSpec" / "test.yaml",
    )
    monkeypatch.setenv("CSTAR_CATALOG", str(root))
    return root


def test_failed_first_load_shows_the_bar_and_the_whole_error(removed_layout_catalog):
    app = ForgeBlueprintWizardApp()

    assert app.inner is None
    style, bar, banner = app.widget.children
    # Styled, though the stylesheet usually comes in the wizard's own widget.
    assert "forge-style" in style._dom_classes
    assert bar is app._bar.widget
    assert "forge-banner-w" in banner._dom_classes
    # The whole message, which the bar's one-line status cuts short.
    assert "removed in cstar-ocean 0.20.0" in banner.value
    # The way out shows as code.
    assert "<code>cstar admin migrate-catalog " in banner.value
    # Escaped, so the browser shows the layout instead of hiding it as tags.
    assert "specs/&lt;Kind&gt;/&lt;name&gt;.yaml" in banner.value
    status = app._bar._cat_status.value
    assert "specs/&lt;Kind&gt;/&lt;name&gt;.yaml" in status
    assert "&amp;lt;" not in status  # the hover text is escaped once, not twice


def test_reload_after_a_failed_first_load_shows_the_wizard(
    removed_layout_catalog, tmp_path
):
    app = ForgeBlueprintWizardApp()
    app._bar._cat_input.value = str(tmp_path / "catalog")
    app._bar._on_reload_click(None)  # arms the reload
    app._bar._on_reload_click(None)  # confirms it

    assert app.inner is not None
    assert list(app.widget.children) == [app._bar.widget, app.inner.widget]


def test_shell_connects_the_wizard_loaded_after_a_failed_first_load(
    removed_layout_catalog, tmp_path
):
    from cstar.wizard.ui.shell import app as shell_app

    shell = shell_app()
    blueprint = shell.pages[0][1]
    assert blueprint.inner is None
    assert shell.stack.children[0] is blueprint.widget

    blueprint._load(str(tmp_path / "catalog"))

    assert blueprint.inner is not None
    assert blueprint.inner.review_card._workplan_hooks is not None
    assert shell.stack.children[0] is blueprint.widget


def test_failed_reload_keeps_the_loaded_wizard(removed_layout_catalog, tmp_path):
    app = ForgeBlueprintWizardApp(str(tmp_path / "catalog"))
    inner = app.inner
    children = app.widget.children

    app._load(str(removed_layout_catalog))

    assert app.inner is inner
    assert app.widget.children == children
    assert "removed in cstar-ocean 0.20.0" in app._bar._cat_status.value
