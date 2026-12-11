"""``upscale_output.do_upscale`` vs ``bgc_mode`` across ucla-roms tiers."""

import pytest

from cstar.applications.forge.namelist_model import (
    check_marbl_only_outputs,
    validate_run_time_sections,
)

_UPSCALE = {"upscale_output": {"do_upscale": True}}
_NEW, _OLD = "0.17.0", "0.16.0"
_MARBL_REASON = "upscale_output.F90 only under MARBL && MARBL_DIAGS"
_TIER_REASON = "stops without MARBL or CDR_LITE tracers"


def _check(mode: str, roms_ref: str | None) -> None:
    check_marbl_only_outputs(
        _UPSCALE,
        bgc_mode_is_marbl=mode == "marbl",
        cdr_lite_tracers=mode == "cdr_lite",
        roms_ref=roms_ref,
    )


@pytest.mark.parametrize("roms_ref", [_NEW, _OLD])
def test_marbl_upscale_passes_on_every_tier(roms_ref: str) -> None:
    _check("marbl", roms_ref)


def test_cdr_lite_upscale_passes_on_0_17() -> None:
    _check("cdr_lite", _NEW)


@pytest.mark.parametrize("roms_ref", ["main", None])
def test_cdr_lite_upscale_passes_on_a_non_tag_ref(roms_ref: str | None) -> None:
    _check("cdr_lite", roms_ref)


def test_cdr_lite_upscale_refused_before_0_17_with_marbl_reason() -> None:
    with pytest.raises(ValueError, match=_MARBL_REASON):
        _check("cdr_lite", _OLD)


def test_no_bgc_upscale_refused_on_both_tiers_with_the_tier_reason() -> None:
    with pytest.raises(ValueError, match=_MARBL_REASON):
        _check("none", _OLD)
    with pytest.raises(ValueError, match=_TIER_REASON) as exc_info:
        _check("none", _NEW)
    assert "MARBL_DIAGS" not in str(exc_info.value)


@pytest.mark.parametrize(("roms_ref", "refused"), [(_NEW, False), (_OLD, True)])
def test_stored_cdr_lite_blueprint_sections(roms_ref: str, refused: bool) -> None:
    errors = validate_run_time_sections(
        {"cppdefs": {"cdr_lite": True, "marbl": False}, "param": {}, **_UPSCALE},
        roms_ref=roms_ref,
    )
    assert any("do_upscale=True but bgc_mode" in e for e in errors) is refused
