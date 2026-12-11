"""Tests for `cstar.roms.precheck` -- C-Star's ROMS namelist-consistency rules.

Mirrors ucla-roms' `src/precheck.F90::do_precheck`/`check_output_divides_rst`:
for every *enabled* output stream, `nrpf * output_period` must be positive and
must evenly divide `basic_output_settings.output_period_rst`, when restarts
are on (`wrt_file_rst`). Six stream groups are additionally gated on a
compile-time cppdef. Also covers `check_restart_period_divisible_by_dt` (a
C-Star reproducibility convention, not a ucla-roms abort), `applies_to`
(the >= 0.5.0 schema gate for the output-streams rule), and
`check_averages_end_on_marbl_step` with its release and schema gates (ucla-roms >=
0.13.0's `check_avg_ends_on_marbl_step`).

Operates on C-Star's canonical namelist vocabulary (RomsNamelistBase group
field names + real Fortran namelist keys), NOT forge's settings-dict
vocabulary -- every settings dict built here uses e.g.
`frc_output_settings.output_period_frc`, not forge's `frc_output.output_period`.
"""

from datetime import datetime
from pathlib import Path

import pytest

from cstar.roms.namelist import (
    NAMELIST_SCHEMA_REGISTRY,
    RomsNamelist,
    RomsNamelistV0_4_0,
    RomsNamelistV0_5_0,
    RomsNamelistV0_6_0,
    RomsNamelistV0_7_0,
    RomsNamelistV0_9_0,
    RomsNamelistV0_11_0,
    RomsNamelistV0_12_0,
    RomsNamelistV0_13_0,
    RomsNamelistV0_14_0,
    RomsNamelistV0_15_0,
    RomsNamelistV0_16_0,
    RomsNamelistV0_17_0,
)
from cstar.roms.precheck import (
    _STREAM_CHECKS,
    MAX_FORCING_FILES,
    MAX_FORCING_FILES_BEFORE_0_13_0,
    MAX_NAMELIST_FILE_NAME_LENGTH,
    MAX_OUTPUT_ROOT_NAME_LENGTH,
    NamelistConsistencyError,
    applies_to,
    averages_end_on_marbl_step_applies_to,
    averages_end_on_marbl_step_applies_to_schema,
    check_averages_end_on_marbl_step,
    check_file_name_lengths,
    check_forcing_file_count,
    check_output_streams_divide_rst,
    check_output_written_in_window,
    check_restart_period_divisible_by_dt,
    max_forcing_files,
)

V0_5_0_NAMELIST = Path(__file__).parent / "fixtures" / "example_namelist_v0_5_0.nml"
V0_9_0_NAMELIST = Path(__file__).parent / "fixtures" / "example_namelist_v0_9_0.nml"
V0_12_0_NAMELIST = Path(__file__).parent / "fixtures" / "example_namelist_v0_12_0.nml"
V0_13_0_NAMELIST = Path(__file__).parent / "fixtures" / "example_namelist_v0_13_0.nml"
V0_14_0_NAMELIST = Path(__file__).parent / "fixtures" / "example_namelist_v0_14_0.nml"
V0_15_0_NAMELIST = Path(__file__).parent / "fixtures" / "example_namelist_v0_15_0.nml"
V0_16_0_NAMELIST = Path(__file__).parent / "fixtures" / "example_namelist_v0_16_0.nml"
V0_17_0_NAMELIST = Path(__file__).parent / "fixtures" / "example_namelist_v0_17_0.nml"


def _base_settings(**overrides):
    """A minimal, conforming settings mapping: restarts on, daily period,
    every stream disabled (so the per-stream gates all skip) except what a
    test overrides.
    """
    settings = {
        "basic_output_settings": {
            "wrt_file_rst": True,
            "output_period_rst": 86400,
            "wrt_file_his": False,
            "output_period_his": 86400,
            "nrpf_his": 1,
            "wrt_file_avg": False,
            "output_period_avg": 86400,
            "nrpf_avg": 1,
        },
        "frc_output_settings": {
            "wrt_frc": False,
            "output_period_frc": 3600,
            "nrpf_frc": 4,
        },
        "extract_data_settings": {
            "do_extract": False,
            "output_period_extract": 3600,
            "nrpf_extract": 24,
        },
        "cdr_output_settings": {
            "do_cdr_output": False,
            "output_period_cdr": 3600,
            "nrpf_cdr": 24,
        },
        "cdr_tracer_output_settings": {
            "do_cdr_tracer_output": False,
            "output_period_cdr_trc": 3600,
            "nrpf_cdr_trc": 4,
        },
        "cdr_gas_exch_output_settings": {
            "do_cdr_gas_exch_output": False,
            "output_period_cdr_gas": 3600,
            "nrpf_cdr_gas": 4,
        },
        "upscale_settings": {
            "do_upscale": False,
            "output_period_uscl": 3600,
            "nrpf_uscl": 24,
        },
        "bgc_settings": {
            "wrt_bgc_his": False,
            "output_period_bgc_his": 86400,
            "nrpf_bgc_his": 1,
            "wrt_bgc_avg": False,
            "output_period_bgc_avg": 86400,
            "nrpf_bgc_avg": 1,
            "wrt_bgc_dia_his": False,
            "output_period_bgc_his_dia": 86400,
            "nrpf_bgc_his_dia": 1,
            "wrt_bgc_dia_avg": False,
            "output_period_bgc_avg_dia": 86400,
            "nrpf_bgc_avg_dia": 1,
        },
    }
    settings.update(overrides)
    return settings


def test_conforming_config_passes():
    """A stream whose `nrpf * output_period` evenly divides `output_period_rst`
    raises nothing.
    """
    settings = _base_settings()
    settings["frc_output_settings"] = {
        "wrt_frc": True,
        "output_period_frc": 3600,
        "nrpf_frc": 4,
    }
    # 4 * 3600 = 14400 s; 86400 / 14400 = 6 -> evenly divides.
    check_output_streams_divide_rst(settings, cppdefs={})


def test_cppdef_inactive_skips_even_when_it_would_fail():
    """A cppdef-gated stream that would otherwise violate the rule is skipped
    entirely when its guarding cppdef is not active -- ucla-roms never
    compiles that stream's write calls in that build.
    """
    settings = _base_settings()
    # 24 * 3600 = 86400 s doesn't matter here -- pick a genuinely non-dividing
    # combination to prove it's really skipped, not accidentally conforming.
    settings["cdr_output_settings"] = {
        "do_cdr_output": True,
        "output_period_cdr": 1000,
        "nrpf_cdr": 3,
    }
    # cppdefs omits "cdr_forcing" (and "marbl_diags") -> guard unsatisfied.
    check_output_streams_divide_rst(settings, cppdefs={"marbl": True})


def test_enabled_cppdef_active_non_dividing_raises():
    """An enabled, cppdef-active stream whose frequency doesn't evenly divide
    the restart period raises.
    """
    settings = _base_settings()
    settings["cdr_output_settings"] = {
        "do_cdr_output": True,
        "output_period_cdr": 1000,
        "nrpf_cdr": 3,
    }
    with pytest.raises(ValueError, match="cdr_output_settings"):
        check_output_streams_divide_rst(
            settings,
            cppdefs={"marbl": True, "marbl_diags": True, "cdr_forcing": True},
        )


def test_cdr_tracer_cppdef_inactive_skips_even_when_it_would_fail():
    """`cdrtrc` is skipped entirely when its guarding cppdefs (`marbl` and
    `cdr_forcing`) are not both active, even with a genuinely non-dividing
    config.
    """
    settings = _base_settings()
    settings["cdr_tracer_output_settings"] = {
        "do_cdr_tracer_output": True,
        "output_period_cdr_trc": 1000,
        "nrpf_cdr_trc": 3,
    }
    # cppdefs omits "cdr_forcing" -> guard unsatisfied.
    check_output_streams_divide_rst(settings, cppdefs={"marbl": True})


def test_cdr_tracer_enabled_cppdef_active_non_dividing_raises():
    """An enabled, cppdef-active `cdrtrc` stream whose frequency doesn't evenly
    divide the restart period raises.
    """
    settings = _base_settings()
    settings["cdr_tracer_output_settings"] = {
        "do_cdr_tracer_output": True,
        "output_period_cdr_trc": 1000,
        "nrpf_cdr_trc": 3,
    }
    with pytest.raises(ValueError, match="cdrtrc"):
        check_output_streams_divide_rst(
            settings, cppdefs={"marbl": True, "cdr_forcing": True}
        )


def test_cdr_tracer_disabled_stream_passes():
    """A disabled `cdrtrc` stream (`do_cdr_tracer_output` false) passes even
    with a non-dividing frequency and active cppdef guard.
    """
    settings = _base_settings()
    settings["cdr_tracer_output_settings"] = {
        "do_cdr_tracer_output": False,
        "output_period_cdr_trc": 1000,
        "nrpf_cdr_trc": 3,
    }
    check_output_streams_divide_rst(
        settings, cppdefs={"marbl": True, "cdr_forcing": True}
    )


def test_cdr_lite_enabled_non_dividing_raises_without_any_cppdefs():
    """ucla-roms >= 0.9.0 compiles `cdr_lite_output` unconditionally, so an
    enabled `cdrtrc` stream on `cdr_lite_output_settings` with a non-dividing
    frequency raises even with no cppdefs active at all.
    """
    settings = _base_settings()
    settings["cdr_lite_output_settings"] = {
        "do_cdr_lite_output": True,
        "output_period_cdr_lite": 1000,
        "nrpf_cdr_lite": 3,
    }
    with pytest.raises(NamelistConsistencyError, match="cdrtrc") as excinfo:
        check_output_streams_divide_rst(settings, cppdefs={})
    assert excinfo.value.rule == "output_streams_divide_rst"
    assert excinfo.value.section == "cdr_lite_output_settings"
    assert excinfo.value.keys == ("nrpf_cdr_lite", "output_period_cdr_lite")


def test_cdr_lite_conforming_stream_passes_without_any_cppdefs():
    """An enabled `cdr_lite_output_settings` stream whose frequency evenly
    divides the restart period raises nothing (3600 s * 4 = 14400 s; 6 files
    per day).
    """
    settings = _base_settings()
    settings["cdr_lite_output_settings"] = {
        "do_cdr_lite_output": True,
        "output_period_cdr_lite": 3600,
        "nrpf_cdr_lite": 4,
    }
    check_output_streams_divide_rst(settings, cppdefs={})


def test_cdr_lite_disabled_stream_passes():
    """A disabled `cdr_lite_output_settings` stream (`do_cdr_lite_output`
    false) passes even with a non-dividing frequency.
    """
    settings = _base_settings()
    settings["cdr_lite_output_settings"] = {
        "do_cdr_lite_output": False,
        "output_period_cdr_lite": 1000,
        "nrpf_cdr_lite": 3,
    }
    check_output_streams_divide_rst(settings, cppdefs={})


def test_cdr_tracer_row_still_guarded_alongside_cdr_lite_row():
    """The 0.7/0.8 `cdr_tracer_output_settings` row stays cppdef-guarded when
    the unguarded 0.9.0 row exists: the same non-dividing, enabled stream is
    skipped with no cppdefs and raises once `marbl` and `cdr_forcing` are on.
    The two rows coexist because a namelist carries only one of the groups.
    """
    settings = _base_settings()
    settings["cdr_tracer_output_settings"] = {
        "do_cdr_tracer_output": True,
        "output_period_cdr_trc": 1000,
        "nrpf_cdr_trc": 3,
    }
    check_output_streams_divide_rst(settings, cppdefs={})
    with pytest.raises(NamelistConsistencyError) as excinfo:
        check_output_streams_divide_rst(
            settings, cppdefs={"marbl": True, "cdr_forcing": True}
        )
    assert excinfo.value.section == "cdr_tracer_output_settings"


def test_cdr_gas_exch_cppdef_inactive_skips_even_when_it_would_fail():
    """`cdrgas` is skipped entirely when its guarding cppdefs (`marbl` and
    `cdr_forcing`) are not both active, even with a genuinely non-dividing
    config.
    """
    settings = _base_settings()
    settings["cdr_gas_exch_output_settings"] = {
        "do_cdr_gas_exch_output": True,
        "output_period_cdr_gas": 1000,
        "nrpf_cdr_gas": 3,
    }
    # cppdefs omits "cdr_forcing" -> guard unsatisfied.
    check_output_streams_divide_rst(settings, cppdefs={"marbl": True})


def test_cdr_gas_exch_enabled_cppdef_active_non_dividing_raises():
    """An enabled, cppdef-active `cdrgas` stream whose frequency doesn't evenly
    divide the restart period raises.
    """
    settings = _base_settings()
    settings["cdr_gas_exch_output_settings"] = {
        "do_cdr_gas_exch_output": True,
        "output_period_cdr_gas": 1000,
        "nrpf_cdr_gas": 3,
    }
    with pytest.raises(ValueError, match="cdrgas"):
        check_output_streams_divide_rst(
            settings, cppdefs={"marbl": True, "cdr_forcing": True}
        )


def test_cdr_gas_exch_disabled_stream_passes():
    """A disabled `cdrgas` stream (`do_cdr_gas_exch_output` false) passes even
    with a non-dividing frequency and active cppdef guard.
    """
    settings = _base_settings()
    settings["cdr_gas_exch_output_settings"] = {
        "do_cdr_gas_exch_output": False,
        "output_period_cdr_gas": 1000,
        "nrpf_cdr_gas": 3,
    }
    check_output_streams_divide_rst(
        settings, cppdefs={"marbl": True, "cdr_forcing": True}
    )


def test_non_positive_newfile_freq_raises():
    """`newfile_freq <= 0` (e.g. `nrpf == 0`) raises even though `0` divides
    everything arithmetically -- ucla-roms treats it as a distinct violation
    (a stream that never rolls a file at all).
    """
    settings = _base_settings()
    settings["frc_output_settings"] = {
        "wrt_frc": True,
        "output_period_frc": 3600,
        "nrpf_frc": 0,
    }
    with pytest.raises(ValueError, match="frc_output_settings"):
        check_output_streams_divide_rst(settings, cppdefs={})


def test_wrt_file_rst_false_never_raises():
    """The global gate: `wrt_file_rst` false means nothing is checked, no
    matter how badly a stream would otherwise violate the rule.
    """
    settings = _base_settings()
    settings["basic_output_settings"]["wrt_file_rst"] = False
    settings["frc_output_settings"] = {
        "wrt_frc": True,
        "output_period_frc": 1000,
        "nrpf_frc": 3,
    }
    check_output_streams_divide_rst(settings, cppdefs={})


def test_output_period_rst_zero_passes_trivially():
    """`output_period_rst == 0` (the monthly-restart convention) passes
    trivially for every stream, since `mod(0, x) == 0`.
    """
    settings = _base_settings()
    settings["basic_output_settings"]["output_period_rst"] = 0
    settings["frc_output_settings"] = {
        "wrt_frc": True,
        "output_period_frc": 1000,
        "nrpf_frc": 3,
    }
    check_output_streams_divide_rst(settings, cppdefs={})


def test_bgc_stream_gated_on_marbl_or_bec2():
    """The four `bgc_*` streams are gated on `MARBL || BIOLOGY_BEC2`, not on
    `marbl_diags` (unlike `cdr`/`upscale`).
    """
    settings = _base_settings()
    settings["bgc_settings"]["wrt_bgc_his"] = True
    settings["bgc_settings"]["output_period_bgc_his"] = 1000
    settings["bgc_settings"]["nrpf_bgc_his"] = 3
    # Not active under either MARBL or BIOLOGY_BEC2 -> skipped.
    check_output_streams_divide_rst(settings, cppdefs={})
    # Active under BIOLOGY_BEC2 alone -> now checked, and it violates.
    with pytest.raises(ValueError, match="bgc_settings"):
        check_output_streams_divide_rst(settings, cppdefs={"biology_bec2": True})


def test_missing_section_is_skipped_not_an_error():
    """A settings mapping that omits a stream's section entirely (a partial
    dict) is skipped for that stream rather than raising an unrelated error --
    field/section presence is owned by schema validation upstream.
    """
    settings = {
        "basic_output_settings": {
            "wrt_file_rst": True,
            "output_period_rst": 86400,
        }
    }
    check_output_streams_divide_rst(settings, cppdefs={"marbl": True})


def test_sflx_or_gate_fires_when_only_one_field_present():
    """Regression: a missing OR-partner gate field must not skip the check.
    `sflx`'s gate is `wrt_smflx .or. wrt_stflx`; only `wrt_smflx` is present
    (True) here, `wrt_stflx` is entirely absent -- the stream must still be
    treated as enabled (a missing field reads as False, not "unknown").
    """
    settings = {
        "basic_output_settings": {"wrt_file_rst": True, "output_period_rst": 86400},
        "surf_flx_output_settings": {
            "wrt_smflx": True,
            "output_period_sflx": 1000,
            "nrpf_sflx": 3,
        },
    }
    # 3 * 1000 = 3000 s; 86400 % 3000 = 2400 != 0 -> non-dividing.
    with pytest.raises(ValueError, match="surf_flx_output_settings"):
        check_output_streams_divide_rst(settings, cppdefs={})


def test_diagnostics_or_gate_fires_when_only_one_field_present():
    """Same OR-gate regression as `sflx`, for `diagnostics` (`diag_uv .or.
    diag_trc`) -- also confirms the `diagnostics` cppdef guard is satisfiable.
    """
    settings = {
        "basic_output_settings": {"wrt_file_rst": True, "output_period_rst": 86400},
        "diagnostics_settings": {
            "diag_trc": True,
            "output_period_diag": 1000,
            "nrpf_diag": 3,
        },
    }
    with pytest.raises(ValueError, match="diagnostics_settings"):
        check_output_streams_divide_rst(settings, cppdefs={"diagnostics": True})


def test_output_streams_error_carries_canonical_section_and_keys():
    """`NamelistConsistencyError` carries the canonical section/keys of the
    violating stream, not just a message -- this is what lets a consumer in a
    different vocabulary (e.g. Forge's settings dict) point a user at the
    field it actually exposes.
    """
    settings = _base_settings()
    settings["frc_output_settings"] = {
        "wrt_frc": True,
        "output_period_frc": 3600,
        "nrpf_frc": 0,
    }
    with pytest.raises(NamelistConsistencyError) as excinfo:
        check_output_streams_divide_rst(settings, cppdefs={})
    assert excinfo.value.rule == "output_streams_divide_rst"
    assert excinfo.value.section == "frc_output_settings"
    assert excinfo.value.keys == ("nrpf_frc", "output_period_frc")


# --- Table-driven coverage of every `_STREAM_CHECKS` row -------------------
#
# `_section` silently returns None on a wrong/renamed field name, and the row
# then just `continue`s (skipped) -- so a field-name/alias drift in an
# untested row would otherwise disable that row's check with no test
# failure. These two parametrized tests exercise all 18 rows directly from
# the table itself, proving every row's section/gate/period/nrpf field names
# actually resolve against a real settings dict.

_DIVIDING_NRPF, _DIVIDING_PERIOD = 24, 3600  # 24 * 3600 = 86400 -> divides evenly
_NON_DIVIDING_NRPF, _NON_DIVIDING_PERIOD = 3, 1000  # 3000 -> does not divide 86400
_RST_PERIOD = 86400


def _settings_for_row(row, *, nrpf, period):
    """Minimal settings dict enabling exactly `row`'s stream, with its
    section holding every gate field True plus the given nrpf/period.
    """
    settings = {
        "basic_output_settings": {
            "wrt_file_rst": True,
            "output_period_rst": _RST_PERIOD,
        }
    }
    section = settings.setdefault(row.section, {})
    for field in row.gate_fields:
        section[field] = True
    section[row.nrpf_field] = nrpf
    section[row.period_field] = period
    return settings


def _schema_for_row(row):
    """The newest registered namelist schema whose call list has `row`."""
    return next(
        schema
        for *_, schema in reversed(NAMELIST_SCHEMA_REGISTRY)
        if row.applies_to(schema)
    )


def _cppdefs_for_row(row):
    """A cppdefs mapping that satisfies `row`'s cppdef guard (empty if none)."""
    cppdefs = {}
    for name in row.cppdef_guard:
        # "marbl_or_bec2" (`MARBL || BIOLOGY_BEC2`) and "marbl_or_cdr_lite" are
        # synthetic names (see `_cppdef_guard_satisfied`) -- satisfy them via
        # `marbl`.
        synthetic = name in ("marbl_or_bec2", "marbl_or_cdr_lite")
        cppdefs["marbl" if synthetic else name] = True
    return cppdefs


@pytest.mark.parametrize("row", _STREAM_CHECKS, ids=lambda r: r.label)
def test_every_stream_row_raises_when_enabled_active_and_non_dividing(row):
    settings = _settings_for_row(
        row, nrpf=_NON_DIVIDING_NRPF, period=_NON_DIVIDING_PERIOD
    )
    with pytest.raises(ValueError, match=row.label):
        check_output_streams_divide_rst(
            settings, cppdefs=_cppdefs_for_row(row), schema=_schema_for_row(row)
        )


@pytest.mark.parametrize("row", _STREAM_CHECKS, ids=lambda r: r.label)
def test_every_stream_row_passes_when_enabled_active_and_dividing(row):
    settings = _settings_for_row(row, nrpf=_DIVIDING_NRPF, period=_DIVIDING_PERIOD)
    check_output_streams_divide_rst(
        settings, cppdefs=_cppdefs_for_row(row), schema=_schema_for_row(row)
    )


@pytest.mark.parametrize(
    "row", [r for r in _STREAM_CHECKS if r.cppdef_guard], ids=lambda r: r.label
)
def test_every_guarded_row_skipped_when_cppdef_inactive(row):
    """Every cppdef-gated row (diagnostics, cdr, cdrtrc, cdrgas, upscale, the
    four bgc_* streams) is skipped -- even with a genuinely non-dividing
    config -- when its guard is not satisfied.
    """
    settings = _settings_for_row(
        row, nrpf=_NON_DIVIDING_NRPF, period=_NON_DIVIDING_PERIOD
    )
    check_output_streams_divide_rst(settings, cppdefs={}, schema=_schema_for_row(row))


@pytest.mark.parametrize("switch", ["wrt_swflx", "wrt_rstflx"])
@pytest.mark.parametrize(
    ("schema", "checked"),
    [
        (RomsNamelistV0_12_0, False),
        (RomsNamelistV0_13_0, True),
        (RomsNamelistV0_14_0, True),
        (RomsNamelistV0_15_0, True),
        (RomsNamelistV0_16_0, True),
        (RomsNamelistV0_17_0, True),
        (None, True),
    ],
)
def test_sflx_gate_counts_every_switch_from_0_13_0(switch, schema, checked):
    """ucla-roms >= 0.13.0 (PR #407) writes the surface-flux file, and checks its
    period, for any of its four switches; earlier releases only for
    `wrt_smflx` or `wrt_stflx`. No schema counts as the newest.
    """
    settings = {
        "basic_output_settings": {"wrt_file_rst": True, "output_period_rst": 86400},
        "surf_flx_output_settings": {
            switch: True,
            "output_period_sflx": 1000,
            "nrpf_sflx": 3,
        },
    }
    if checked:
        with pytest.raises(NamelistConsistencyError, match="surf_flx_output_settings"):
            check_output_streams_divide_rst(settings, cppdefs={}, schema=schema)
    else:
        check_output_streams_divide_rst(settings, cppdefs={}, schema=schema)


@pytest.mark.parametrize(
    ("schema", "fixture", "checked"),
    [
        (RomsNamelistV0_12_0, V0_12_0_NAMELIST, False),
        (RomsNamelistV0_13_0, V0_13_0_NAMELIST, True),
        (RomsNamelistV0_14_0, V0_14_0_NAMELIST, True),
        (RomsNamelistV0_15_0, V0_15_0_NAMELIST, True),
        (RomsNamelistV0_16_0, V0_16_0_NAMELIST, True),
        (RomsNamelistV0_17_0, V0_17_0_NAMELIST, True),
    ],
)
def test_live_namelist_sflx_gate_follows_its_schema(schema, fixture, checked):
    """A live namelist selects its rows by its own type."""
    nml = schema.read(fixture)
    nml.basic_output_settings.wrt_file_rst = True
    nml.basic_output_settings.output_period_rst = 86400
    nml.surf_flx_output_settings.wrt_swflx = True
    nml.surf_flx_output_settings.nrpf_sflx = 3
    nml.surf_flx_output_settings.output_period_sflx = 1000
    if checked:
        with pytest.raises(NamelistConsistencyError, match="surf_flx_output_settings"):
            check_output_streams_divide_rst(nml, cppdefs={})
    else:
        check_output_streams_divide_rst(nml, cppdefs={})


def test_live_namelist_conforming_passes():
    """`check_output_streams_divide_rst` accepts a live `RomsNamelistBase`
    directly (not just a mapping/`model_dump()`) -- the widened top-level
    input this module's commit added.
    """
    nml = RomsNamelistV0_5_0.read(V0_5_0_NAMELIST)
    check_output_streams_divide_rst(nml, cppdefs={})


def test_live_namelist_non_dividing_raises():
    nml = RomsNamelistV0_5_0.read(V0_5_0_NAMELIST)
    nml.frc_output_settings.wrt_frc = True
    nml.frc_output_settings.nrpf_frc = 3
    nml.frc_output_settings.output_period_frc = 1000  # 3000 s doesn't divide 86400
    with pytest.raises(ValueError, match="frc_output_settings"):
        check_output_streams_divide_rst(nml, cppdefs={})


def test_live_v0_9_0_namelist_checks_cdr_lite_stream():
    """A live `RomsNamelistV0_9_0` has no `cdr_tracer_output_settings` attribute
    (that row is skipped via `_section`'s `getattr(..., None)`), and its
    `cdr_lite_output_settings` stream is checked with no cppdefs.
    """
    nml = RomsNamelistV0_9_0.read(V0_9_0_NAMELIST)
    check_output_streams_divide_rst(nml, cppdefs={})

    nml.cdr_lite_output_settings.do_cdr_lite_output = True
    nml.cdr_lite_output_settings.nrpf_cdr_lite = 3
    nml.cdr_lite_output_settings.output_period_cdr_lite = 1000.0
    with pytest.raises(NamelistConsistencyError) as excinfo:
        check_output_streams_divide_rst(nml, cppdefs={})
    assert excinfo.value.section == "cdr_lite_output_settings"


# ---------------------------------------------------------------------------
# check_restart_period_divisible_by_dt
# ---------------------------------------------------------------------------
# Ported from `cstar.applications.forge.namelist_model`'s
# `test_rst_period_*` cases (forge vocabulary, via `RunTimeSettings.
# model_validate`) -- same four scenarios, canonical vocabulary, calling the
# function directly.


def _restart_settings(
    *, dt, output_period_rst, monthly_restarts=False, wrt_file_rst=True
):
    return {
        "time_stepping": {"dt": dt},
        "basic_output_settings": {
            "wrt_file_rst": wrt_file_rst,
            "monthly_restarts": monthly_restarts,
            "output_period_rst": output_period_rst,
        },
    }


def test_restart_period_not_divisible_by_dt_rejected():
    settings = _restart_settings(dt=100.0, output_period_rst=150.0)
    with pytest.raises(ValueError, match="output_period_rst"):
        check_restart_period_divisible_by_dt(settings)


def test_restart_period_divisible_by_dt_accepted():
    settings = _restart_settings(dt=100.0, output_period_rst=200.0)
    check_restart_period_divisible_by_dt(settings)


def test_restart_period_not_divisible_accepted_with_monthly_restarts():
    settings = _restart_settings(
        dt=100.0, output_period_rst=150.0, monthly_restarts=True
    )
    check_restart_period_divisible_by_dt(settings)


def test_restart_period_not_divisible_accepted_with_rst_writing_off():
    settings = _restart_settings(dt=100.0, output_period_rst=150.0, wrt_file_rst=False)
    check_restart_period_divisible_by_dt(settings)


def test_restart_period_error_carries_canonical_section_and_keys():
    settings = _restart_settings(dt=100.0, output_period_rst=150.0)
    with pytest.raises(NamelistConsistencyError) as excinfo:
        check_restart_period_divisible_by_dt(settings)
    assert excinfo.value.rule == "restart_period_divisible_by_dt"
    assert excinfo.value.section == "basic_output_settings"
    assert excinfo.value.keys == ("output_period_rst",)


def test_restart_period_live_namelist_non_dividing_raises():
    """Same rule, fed a live `RomsNamelistV0_5_0` (the fixture's own dt=2160.0/
    output_period_rst=86400.0 divides evenly; mutate to a non-multiple).
    """
    nml = RomsNamelistV0_5_0.read(V0_5_0_NAMELIST)
    assert nml.basic_output_settings.wrt_file_rst is True
    nml.basic_output_settings.output_period_rst = 86500.0  # not a multiple of dt
    with pytest.raises(ValueError, match="output_period_rst"):
        check_restart_period_divisible_by_dt(nml)


def test_restart_period_live_namelist_conforming_passes():
    nml = RomsNamelistV0_5_0.read(V0_5_0_NAMELIST)
    check_restart_period_divisible_by_dt(nml)  # fixture's dt/output_period_rst divide


# ---------------------------------------------------------------------------
# applies_to -- the >= 0.5.0 schema gate for check_output_streams_divide_rst
# ---------------------------------------------------------------------------


def test_applies_to_legacy_schema_is_false():
    assert applies_to(RomsNamelist) is False


def test_applies_to_v0_4_0_schema_is_false():
    """`RomsNamelistV0_4_0` (< 0.5.0) subclasses `RomsNamelist`, so it is still
    below the >= 0.5.0 gate even though it adds the CDR tracer counts.
    """
    assert applies_to(RomsNamelistV0_4_0) is False


@pytest.mark.parametrize(
    "schema",
    [
        RomsNamelistV0_5_0,
        RomsNamelistV0_6_0,
        RomsNamelistV0_7_0,
        RomsNamelistV0_9_0,
        RomsNamelistV0_11_0,
        RomsNamelistV0_12_0,
        RomsNamelistV0_13_0,
        RomsNamelistV0_14_0,
        RomsNamelistV0_15_0,
        RomsNamelistV0_16_0,
        RomsNamelistV0_17_0,
    ],
)
def test_applies_to_versioned_schemas_is_true(schema):
    assert applies_to(schema) is True


# ---- check_averages_end_on_marbl_step (ucla-roms >= 0.13.0) ----

_MARBL_CDR_BUILD = {"marbl": True, "marbl_diags": True, "cdr_forcing": True}


def _averaging_settings(
    *,
    dt: float = 60.0,
    marbl_timestep: float = 3600.0,
    cdr: dict | None = None,
    bgc: dict | None = None,
) -> dict:
    """Canonical settings with the ``_cdr`` average on at an hourly period and
    the ``_bgc_dia_avg`` average off, restarts off (Rule C ignores them).
    """
    return {
        "time_stepping": {"dt": dt},
        "marbl_biogeochemistry_settings": {"marbl_timestep": marbl_timestep},
        "basic_output_settings": {"wrt_file_rst": False},
        "cdr_output_settings": {
            "do_cdr_output": True,
            "wrt_cdr_avg": True,
            "cdr_monthly_averages": False,
            "output_period_cdr": 3600.0,
            **(cdr or {}),
        },
        "bgc_settings": {
            "wrt_bgc_dia_avg": False,
            "output_period_bgc_avg_dia": 3600.0,
            **(bgc or {}),
        },
    }


def test_averages_on_marbl_steps_pass():
    check_averages_end_on_marbl_step(_averaging_settings(), _MARBL_CDR_BUILD)
    check_averages_end_on_marbl_step(
        _averaging_settings(cdr={"output_period_cdr": 86400.0}), _MARBL_CDR_BUILD
    )


def test_cdr_average_shorter_than_the_marbl_step_raises():
    """C-Star's own Tier 2 e2e ran 900 s ``_cdr`` windows with hourly MARBL steps,
    which ucla-roms 0.13.0 stops on; the error ignores ``wrt_file_rst``.
    """
    settings = _averaging_settings(cdr={"output_period_cdr": 900.0})
    with pytest.raises(NamelistConsistencyError) as excinfo:
        check_averages_end_on_marbl_step(settings, _MARBL_CDR_BUILD)
    err = excinfo.value
    assert err.rule == "averages_end_on_marbl_step"
    assert err.section == "cdr_output_settings"
    assert err.keys == ("output_period_cdr",)
    assert "3600.0 s" in str(err)
    assert ">= 0.13.0" in str(err)


def test_marbl_timestep_is_rounded_down_to_a_multiple_of_dt():
    """With ``dt`` 480 s ROMS steps MARBL every 7 * 480 = 3360 s, so an hourly
    average no longer ends on a MARBL step; a 3360 s one does.
    """
    with pytest.raises(NamelistConsistencyError, match="3360.0 s"):
        check_averages_end_on_marbl_step(
            _averaging_settings(dt=480.0), _MARBL_CDR_BUILD
        )
    check_averages_end_on_marbl_step(
        _averaging_settings(dt=480.0, cdr={"output_period_cdr": 3360.0}),
        _MARBL_CDR_BUILD,
    )


def test_marbl_timestep_below_dt_is_one_dt():
    check_averages_end_on_marbl_step(
        _averaging_settings(
            dt=600.0, marbl_timestep=300.0, cdr={"output_period_cdr": 1800.0}
        ),
        _MARBL_CDR_BUILD,
    )


@pytest.mark.parametrize(
    "cdr",
    [
        {"do_cdr_output": False},
        {"wrt_cdr_avg": False},
        {"cdr_monthly_averages": True},
    ],
)
def test_cdr_average_not_written_is_not_checked(cdr):
    settings = _averaging_settings(cdr={"output_period_cdr": 900.0, **cdr})
    check_averages_end_on_marbl_step(settings, _MARBL_CDR_BUILD)


@pytest.mark.parametrize("inactive", ["marbl", "marbl_diags", "cdr_forcing"])
def test_cdr_average_not_compiled_is_not_checked(inactive):
    settings = _averaging_settings(cdr={"output_period_cdr": 900.0})
    check_averages_end_on_marbl_step(settings, {**_MARBL_CDR_BUILD, inactive: False})


def test_bgc_diagnostics_average_raises():
    """The ``standard`` OutputSpec's 60 s ``_bgc_dia_avg`` period, once turned on."""
    settings = _averaging_settings(
        bgc={"wrt_bgc_dia_avg": True, "output_period_bgc_avg_dia": 60.0}
    )
    build = {"marbl": True, "marbl_diags": True}
    with pytest.raises(NamelistConsistencyError) as excinfo:
        check_averages_end_on_marbl_step(settings, build)
    assert excinfo.value.section == "bgc_settings"
    assert excinfo.value.keys == ("output_period_bgc_avg_dia",)
    check_averages_end_on_marbl_step(settings, {"marbl": True})


def test_live_v0_12_0_namelist_with_cdr_output_raises():
    """The 0.12.0 fixture's ``dt`` of 2160 s makes ROMS step MARBL every 2160 s,
    so its hourly ``_cdr`` average fails once ``do_cdr_output`` is on.
    """
    nml = RomsNamelistV0_12_0.read(V0_12_0_NAMELIST)
    check_averages_end_on_marbl_step(nml, _MARBL_CDR_BUILD)
    nml.cdr_output_settings.do_cdr_output = True
    with pytest.raises(NamelistConsistencyError, match="2160.0 s"):
        check_averages_end_on_marbl_step(nml, _MARBL_CDR_BUILD)


@pytest.mark.parametrize(
    ("roms_ref", "applies"),
    [
        ("0.12.0", False),
        ("v0.12.0", False),
        ("0.13.0", True),
        ("v0.13.1", True),
        ("main", True),
        ("3220b701", False),
        (None, True),
    ],
)
def test_averages_check_applies_from_0_13_0(roms_ref, applies):
    """Releases before 0.13.0 do not check; a branch counts as the latest release,
    and an unresolved commit hash is left to the callers that resolve it.
    """
    assert averages_end_on_marbl_step_applies_to(roms_ref) is applies


@pytest.mark.parametrize(
    ("schema", "applies"),
    [
        (RomsNamelist, False),
        (RomsNamelistV0_9_0, False),
        (RomsNamelistV0_12_0, False),
        (RomsNamelistV0_13_0, True),
        (RomsNamelistV0_14_0, True),
        (RomsNamelistV0_15_0, True),
        (RomsNamelistV0_16_0, True),
        (RomsNamelistV0_17_0, True),
    ],
)
def test_averages_check_schema_gate_applies_from_0_13_0(schema, applies):
    """The ``ucla_roms`` path, which has resolved its schema, gates on it."""
    assert averages_end_on_marbl_step_applies_to_schema(schema) is applies


@pytest.mark.parametrize(
    ("lower", "schema"),
    [
        (lower, schema)
        for lower, _, schema in NAMELIST_SCHEMA_REGISTRY
        if lower is not None
    ],
)
def test_averages_check_schema_gate_agrees_with_the_release_gate(lower, schema):
    """Each registered tier is on the same side of the boundary gated by its schema
    as by the release tag that starts it, so a later tier, which subclasses the
    last, stays in step with the release gate.
    """
    tag = ".".join(str(part) for part in lower)
    assert averages_end_on_marbl_step_applies_to_schema(
        schema
    ) is averages_end_on_marbl_step_applies_to(tag)


def test_file_name_lengths_accepts_the_longest_name_that_fits():
    settings = {
        "grid_settings": {"grdname": "g" * MAX_NAMELIST_FILE_NAME_LENGTH},
        "forcing_files": {"frcfiles": ["f" * MAX_NAMELIST_FILE_NAME_LENGTH]},
        "simulation_name_settings": {
            "output_root_name": "o" * MAX_OUTPUT_ROOT_NAME_LENGTH
        },
    }
    check_file_name_lengths(settings)


def test_file_name_lengths_reports_every_offender():
    """Each too-long key, with its value and length, is in the one error; a list
    key names the offending entry, and per-child ``extract_*`` lists are checked.
    """
    long_name = "x" * (MAX_NAMELIST_FILE_NAME_LENGTH + 1)
    long_root = "r" * (MAX_OUTPUT_ROOT_NAME_LENGTH + 1)
    settings = {
        "grid_settings": {"grdname": long_name},
        "forcing_files": {"frcfiles": ["short.nc", long_name]},
        "extract_data_settings": {
            "extract_file": ["a.nc", long_name],
            "extract_root_name": long_root,
        },
        "simulation_name_settings": {"output_root_name": "out"},
    }
    with pytest.raises(NamelistConsistencyError) as excinfo:
        check_file_name_lengths(settings)
    message = str(excinfo.value)
    for label in (
        "grid_settings.grdname",
        "forcing_files.frcfiles[1]",
        "extract_data_settings.extract_file[1]",
        "extract_data_settings.extract_root_name",
    ):
        assert label in message
    assert "forcing_files.frcfiles[0]" not in message
    assert f"({len(long_name)} > {MAX_NAMELIST_FILE_NAME_LENGTH})" in message
    assert excinfo.value.rule == "file_name_lengths"
    # one error for every group, as NamelistConsistencyError documents for this rule
    assert excinfo.value.section == (
        "grid_settings, forcing_files, extract_data_settings"
    )
    assert excinfo.value.keys == (
        "grdname",
        "frcfiles",
        "extract_file",
        "extract_root_name",
    )


def test_file_name_lengths_checks_a_live_namelist():
    nml = RomsNamelistV0_13_0.read(V0_13_0_NAMELIST)
    check_file_name_lengths(nml)
    nml.marbl_biogeochemistry_settings.marbl_config_file = "m" * 251
    with pytest.raises(NamelistConsistencyError, match="marbl_config_file"):
        check_file_name_lengths(nml)


@pytest.mark.parametrize(
    ("schema", "limit"),
    [
        (RomsNamelistV0_12_0, MAX_FORCING_FILES_BEFORE_0_13_0),
        (RomsNamelistV0_13_0, MAX_FORCING_FILES),
    ],
)
def test_forcing_file_count_accepts_exactly_the_limit(schema, limit):
    check_forcing_file_count({"forcing_files": {"frcfiles": ["f.nc"] * limit}}, schema)


@pytest.mark.parametrize(
    ("schema", "limit", "mentions_pin"),
    [
        (RomsNamelistV0_12_0, MAX_FORCING_FILES_BEFORE_0_13_0, True),
        (RomsNamelistV0_13_0, MAX_FORCING_FILES, False),
    ],
)
def test_forcing_file_count_refuses_one_over_the_limit(schema, limit, mentions_pin):
    settings = {"forcing_files": {"frcfiles": ["f.nc"] * (limit + 1)}}
    with pytest.raises(NamelistConsistencyError) as excinfo:
        check_forcing_file_count(settings, schema)

    assert excinfo.value.rule == "forcing_file_count"
    assert excinfo.value.section == "forcing_files"
    assert excinfo.value.keys == ("frcfiles",)
    message = str(excinfo.value)
    assert f"{limit + 1} forcing files" in message
    assert f"at most {limit}" in message
    assert "Cannot match namelist object name" in message
    assert "nrpf_extract" in message
    assert ("0.13.0" in message) is mentions_pin


@pytest.mark.parametrize(
    "settings", [{}, {"forcing_files": {}}, {"forcing_files": None}]
)
def test_forcing_file_count_skips_a_missing_group_or_key(settings):
    check_forcing_file_count(settings, RomsNamelistV0_12_0)


def test_forcing_file_count_checks_a_live_namelist():
    nml = RomsNamelistV0_13_0.read(V0_13_0_NAMELIST)
    nml.forcing_files.frcfiles = ["f.nc"] * (MAX_FORCING_FILES + 1)
    with pytest.raises(NamelistConsistencyError, match="forcing files"):
        check_forcing_file_count(nml, type(nml))


@pytest.mark.parametrize(
    ("schema", "expected"),
    [
        (RomsNamelist, MAX_FORCING_FILES_BEFORE_0_13_0),
        (RomsNamelistV0_12_0, MAX_FORCING_FILES_BEFORE_0_13_0),
        (RomsNamelistV0_13_0, MAX_FORCING_FILES),
        (RomsNamelistV0_14_0, MAX_FORCING_FILES),
        (RomsNamelistV0_15_0, MAX_FORCING_FILES),
        (RomsNamelistV0_16_0, MAX_FORCING_FILES),
        (RomsNamelistV0_17_0, MAX_FORCING_FILES),
    ],
)
def test_max_forcing_files_follows_the_schema(schema, expected):
    assert max_forcing_files(schema) == expected
    assert (MAX_FORCING_FILES, MAX_FORCING_FILES_BEFORE_0_13_0) == (10000, 360)


# ---- ucla-roms 0.17.0: renamed stream keys and monthly restarts ----

_V0_17_0_STREAM_NAMES = {
    "upscale_settings": (
        {"do_upscale": True, "output_period_upscale": 7200, "nrpf_upscale": 5},
        ("nrpf_upscale", "output_period_upscale"),
    ),
    "bgc_his_dia": (
        {
            "wrt_bgc_dia_his": True,
            "output_period_bgc_dia_his": 7200,
            "nrpf_bgc_dia_his": 5,
        },
        ("nrpf_bgc_dia_his", "output_period_bgc_dia_his"),
    ),
    "bgc_avg_dia": (
        {
            "wrt_bgc_dia_avg": True,
            "output_period_bgc_dia_avg": 7200,
            "nrpf_bgc_dia_avg": 5,
        },
        ("nrpf_bgc_dia_avg", "output_period_bgc_dia_avg"),
    ),
}
_ALL_ON = {"marbl": True, "marbl_diags": True, "upscaling": True, "cdr_forcing": True}


@pytest.mark.parametrize("stream", list(_V0_17_0_STREAM_NAMES))
def test_v0_17_0_stream_rows_use_the_new_key_names(stream):
    """Rule A reads `*_upscale` and `*_bgc_dia_*` from 0.17.0 on (5 x 7200 s does
    not divide a day), where the older names belong to the older releases.
    """
    keys, expected = _V0_17_0_STREAM_NAMES[stream]
    group = "upscale_settings" if stream == "upscale_settings" else "bgc_settings"
    settings = _base_settings()
    settings["upscale_settings"] = {"do_upscale": False}
    settings["bgc_settings"] = {}
    settings[group] = keys
    with pytest.raises(NamelistConsistencyError) as info:
        check_output_streams_divide_rst(
            settings, cppdefs=_ALL_ON, schema=RomsNamelistV0_17_0
        )
    assert info.value.keys == expected
    # The older schemas read the older names: these keys mean nothing there.
    check_output_streams_divide_rst(
        settings, cppdefs=_ALL_ON, schema=RomsNamelistV0_16_0
    )


def test_pre_0_17_0_stream_rows_keep_the_old_key_names():
    settings = _base_settings()
    settings["upscale_settings"] = {
        "do_upscale": True,
        "output_period_uscl": 7200,
        "nrpf_uscl": 5,
    }
    with pytest.raises(NamelistConsistencyError) as info:
        check_output_streams_divide_rst(
            settings, cppdefs=_ALL_ON, schema=RomsNamelistV0_16_0
        )
    assert info.value.keys == ("nrpf_uscl", "output_period_uscl")
    check_output_streams_divide_rst(
        settings, cppdefs=_ALL_ON, schema=RomsNamelistV0_17_0
    )


# ucla-roms 0.17.0 writes the upscaling output for MARBL or CDR_LITE tracers:
# `_build_switches` gives a 0.17 run without MARBL `cdr_lite` from its tracer count.
_CDR_LITE_ONLY = {
    "marbl": False,
    "marbl_diags": False,
    "cdr_lite": True,
    "upscaling": True,
    "cdr_forcing": True,
    "diagnostics": True,
}
_NO_TRACERS = {**_CDR_LITE_ONLY, "cdr_lite": False}


def _upscale_only_settings(**upscale):
    """Weekly restarts and the upscaling output, which writes at the end of the run,
    in a one-day run of 12 steps.
    """
    settings = _base_settings()
    settings["basic_output_settings"]["output_period_rst"] = 604800.0
    settings["basic_output_settings"]["monthly_restarts"] = False
    settings["time_stepping"] = {"dt": 7200.0, "ntimes": 12}
    settings["upscale_settings"] = {"do_upscale": True, **upscale}
    return settings


def test_v0_17_0_upscale_counts_with_cdr_lite_tracers_only():
    """Rule K counts a CDR_LITE-only 0.17 run's upscaling output as a write; a run
    with neither MARBL nor CDR_LITE tracers (ROMS stops at start-up) does not.
    """
    settings = _upscale_only_settings(output_period_upscale=86400, nrpf_upscale=1)
    check_output_written_in_window(
        settings,
        _CDR_LITE_ONLY,
        start_date=datetime(2012, 1, 1),
        schema=RomsNamelistV0_17_0,
    )
    with pytest.raises(NamelistConsistencyError, match="No output stream writes"):
        check_output_written_in_window(
            settings,
            _NO_TRACERS,
            start_date=datetime(2012, 1, 1),
            schema=RomsNamelistV0_17_0,
        )


def test_v0_17_0_upscale_period_checked_with_cdr_lite_tracers_only():
    """Rule A checks a CDR_LITE-only 0.17 run's upscaling period (5 x 7200 s does
    not divide the weekly restart period), as ROMS does; earlier releases compile
    upscaling only with MARBL and MARBL_DIAGS.
    """
    settings = _upscale_only_settings(output_period_upscale=7200, nrpf_upscale=5)
    with pytest.raises(NamelistConsistencyError) as info:
        check_output_streams_divide_rst(
            settings, cppdefs=_CDR_LITE_ONLY, schema=RomsNamelistV0_17_0
        )
    assert info.value.keys == ("nrpf_upscale", "output_period_upscale")
    check_output_streams_divide_rst(
        settings, cppdefs=_NO_TRACERS, schema=RomsNamelistV0_17_0
    )
    settings["upscale_settings"] = {
        "do_upscale": True,
        "output_period_uscl": 7200,
        "nrpf_uscl": 5,
    }
    check_output_streams_divide_rst(
        settings, cppdefs=_CDR_LITE_ONLY, schema=RomsNamelistV0_16_0
    )


def test_v0_17_0_average_check_reads_the_new_diagnostics_period():
    settings = _averaging_settings(
        bgc={"wrt_bgc_dia_avg": True, "output_period_bgc_dia_avg": 60.0}
    )
    settings["bgc_settings"].pop("output_period_bgc_avg_dia")
    with pytest.raises(NamelistConsistencyError) as excinfo:
        check_averages_end_on_marbl_step(settings, {"marbl": True, "marbl_diags": True})
    assert excinfo.value.keys == ("output_period_bgc_dia_avg",)


@pytest.mark.parametrize(
    ("schema", "raises"),
    [
        (RomsNamelistV0_16_0, True),
        (RomsNamelistV0_13_0, True),
        (RomsNamelistV0_17_0, False),
        (None, False),
    ],
)
def test_monthly_restarts_skip_rule_a_from_0_17_0(schema, raises):
    """ROMS 0.17.0 (PR #557) does not check the streams against
    `output_period_rst` with `monthly_restarts`; earlier releases do.
    """
    settings = _base_settings()
    settings["basic_output_settings"]["monthly_restarts"] = True
    settings["frc_output_settings"] = {
        "wrt_frc": True,
        "output_period_frc": 7000,
        "nrpf_frc": 3,
    }
    if raises:
        with pytest.raises(NamelistConsistencyError, match="frc_output_settings"):
            check_output_streams_divide_rst(settings, cppdefs={}, schema=schema)
    else:
        check_output_streams_divide_rst(settings, cppdefs={}, schema=schema)


def test_monthly_restarts_of_a_live_0_17_0_namelist_skip_rule_a():
    nml = RomsNamelistV0_17_0.read(V0_17_0_NAMELIST)
    basic = nml.basic_output_settings
    basic.wrt_file_rst = True
    basic.output_period_rst = 86400
    nml.frc_output_settings.wrt_frc = True
    nml.frc_output_settings.output_period_frc = 7000
    nml.frc_output_settings.nrpf_frc = 3
    with pytest.raises(NamelistConsistencyError, match="frc_output_settings"):
        check_output_streams_divide_rst(nml, cppdefs={})
    basic.monthly_restarts = True
    check_output_streams_divide_rst(nml, cppdefs={})


def test_stream_rows_gate_on_release_not_on_inheritance():
    """A row's `since`/`before` are release tuples, so a schema that does not
    subclass the earlier ones (0.17.0) still sorts after them.
    """
    sflx_rows = [row for row in _STREAM_CHECKS if row.label == "sflx"]
    for schema in (RomsNamelistV0_12_0, RomsNamelistV0_13_0, RomsNamelistV0_17_0):
        assert sum(row.applies_to(schema) for row in sflx_rows) == 1
    assert all(row.applies_to(RomsNamelistV0_17_0) for row in sflx_rows if row.since)
