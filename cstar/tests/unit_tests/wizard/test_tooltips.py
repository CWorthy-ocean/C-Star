"""Every widget tooltip in the wizard is visible on hover (ipywidgets 8.1 rules)."""

import html

import ipywidgets as W

from cstar.tests.unit_tests.wizard.helpers import (
    _descendants,
    _new_wizard,
    _strip_bgc_forcing,
)
from cstar.wizard.forcing_editor import _ROW_CATEGORIES
from cstar.wizard.ui.components import TIP_HOST_CLASS, titled

_TITLE_WHEN_UNLABELLED = (
    W.Text,
    W.Textarea,
    W.Dropdown,
    W.Select,
    W.SelectMultiple,
    W.Checkbox,
)


def _visible(widget) -> bool | None:
    """Whether a browser shows ``widget``'s tooltip; ``None`` if not measured."""
    tip = widget.tooltip
    escaped = html.escape(tip, quote=True)
    if isinstance(widget, (W.Button, W.ToggleButton)):
        return True
    if isinstance(widget, (W.FileUpload, W.ToggleButtons)):
        return None
    if isinstance(widget, _TITLE_WHEN_UNLABELLED):
        return widget.description == "" or (
            widget.description_allow_html and f'title="{escaped}"' in widget.description
        )
    label_widget = getattr(widget, "forge_label_widget", None)
    return widget.description != "" or (
        label_widget is not None and escaped in label_widget.value
    )


def _hidden_tips(root) -> list[str]:
    failures = []
    for w in _descendants(root):
        tip = getattr(w, "tooltip", None)
        if isinstance(w, W.Box) or not (tip and tip.strip()):
            continue
        if _visible(w) is False:
            failures.append(
                f"{type(w).__name__} desc={getattr(w, 'description', '')!r} "
                f"tip={tip[:60]!r}"
            )
    return failures


def test_default_page_tooltips_visible():
    assert _hidden_tips(_new_wizard().widget) == []


def test_tooltips_visible_after_adding_every_forcing_row():
    wiz = _new_wizard()
    root = wiz.widget
    for cat in _ROW_CATEGORIES:
        wiz._forcing_editor._add(cat)
    assert _hidden_tips(root) == []


def test_tooltips_visible_after_switching_to_cdr_lite():
    # The page is built before the switch, so the widgets the switch rebuilds
    # (the Advanced settings editor) land in an already-watched page.
    wiz = _new_wizard()
    root = wiz.widget
    wiz.run_card.use_pio_chk.value = False
    _strip_bgc_forcing(wiz)
    wiz.model_card.bgc_dd.value = "cdr_lite"
    wiz.run_card.cdr_mode_dd.value = "simple"
    assert _hidden_tips(root) == []
    forced = [
        w
        for w in _descendants(root)
        if isinstance(w, W.Checkbox) and "Forced on" in (w.tooltip or "")
    ]
    assert forced
    assert all(_visible(w) for w in forced)


def _converted(root):
    return next(
        w
        for w in _descendants(root)
        if isinstance(w, W.Text) and w.tooltip and w.forge_label.strip()
    )


def test_tooltip_changes_rerender():
    widget = _converted(_new_wizard().widget)
    label = widget.forge_label
    orig_html = widget._forge_orig_html
    widget.tooltip = 'new "tip"'
    assert 'title="new &quot;tip&quot;"' in widget.description
    widget.tooltip = ""
    assert widget.description == label
    assert widget.description_allow_html == orig_html

    widget.tooltip = "again"
    widget.description = "Relabelled"
    assert widget.forge_label == "Relabelled"
    assert 'title="again"' in widget.description
    assert "Relabelled" in widget.description

    widget.description = ""
    assert widget.description == ""


def test_labelled_checkbox_gets_the_click_through_class():
    root = _new_wizard().widget
    boxes = [
        w
        for w in _descendants(root)
        if isinstance(w, W.Checkbox) and w.description and (w.tooltip or "").strip()
    ]
    assert boxes
    assert all(TIP_HOST_CLASS in w._dom_classes for w in boxes)


def test_titled_escapes_and_passes_through():
    out = titled("<b>x</b>", 'a"b<c>&d')
    assert 'title="a&quot;b&lt;c&gt;&amp;d"' in out
    assert out.endswith("<b>x</b></span>")
    assert titled("<b>x</b>", "  ") == "<b>x</b>"
    assert titled("<b>x</b>", None) == "<b>x</b>"


def test_no_box_has_a_tooltip():
    bad = [
        type(w).__name__
        for w in _descendants(_new_wizard().widget)
        if isinstance(w, W.Box) and (w.tooltip or "").strip()
    ]
    assert bad == []
