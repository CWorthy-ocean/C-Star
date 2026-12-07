"""Tests for the helpers the wizard's modules share (cstar.wizard.fields)."""

import pytest

from cstar.wizard.fields import (
    _base_type,
    _is_optional_numeric,
    _make_field_widget,
    _tip,
)


def test_non_optional_int_field_keeps_number_box():
    """Only ``Optional[int]`` / ``Optional[float]`` get the blank-able box; a union
    of several types keeps following the field's value (``list[str] | str``).
    """
    import ipywidgets as W

    assert isinstance(_make_field_widget(W, "n", int, 3), W.IntText)
    assert not _is_optional_numeric(int)
    assert _is_optional_numeric(int | None)
    assert _is_optional_numeric(float | None)
    assert not _is_optional_numeric(str | None)
    assert _base_type(list[str] | str, "all") is str
    assert _base_type(list[str] | str, ["PH"]) is list


@pytest.mark.parametrize(
    ("context", "field"),
    [
        ("grid", "topography_source"),
        ("cdr", "mode"),
        ("cdr", "simple_name"),
        ("cdr", "simple_lat"),
        ("cdr", "simple_lon"),
        ("cdr", "simple_depth"),
        ("cdr", "simple_hsc"),
        ("cdr", "simple_vsc"),
        ("cdr", "simple_flux"),
        ("cdr", "simple_start"),
        ("cdr", "simple_end"),
        ("surface", "co2_mode"),
        ("options", "options"),
        ("boundary_bgc", "name"),
    ],
)
def test_help_text_entries_resolve(context, field):
    assert _tip(context, field)
