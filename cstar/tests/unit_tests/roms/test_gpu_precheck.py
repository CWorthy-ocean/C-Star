"""Tests for Rules F and G, `cstar.roms.precheck.check_gpu_features` and
`check_gpu_array_sizes`.

Mirrors the GPU model's start-up guard (roms-marbl-gpu ``src/host/feature_guard.F90``
at v0.1.3-beta): sixteen switches stop the run, five more only warn. The v0.2.0
guard (``main``, commit 19e6557) has stops only. The tables below restate
upstream's calls as literals, so that a drift in the module's data shows up as a
failing test.
"""

import warnings
from pathlib import Path

import pytest

from cstar.roms.namelist import (
    RomsNamelistV0_5_0,
    RomsNamelistV0_11_0,
    RomsNamelistV0_17_0,
)
from cstar.roms.precheck import (
    _GPU_ARRAY_SIZES,
    _GPU_MARBL_DIAGNOSTICS,
    _GPU_STOP_SWITCHES_V0_1_3,
    _GPU_STOP_SWITCHES_V0_2_0,
    _GPU_VALUE_STOPS_V0_2_0,
    _GPU_WARN_SWITCHES_V0_1_3,
    NamelistConsistencyError,
    check_gpu_array_sizes,
    check_gpu_features,
)

FIXTURES = Path(__file__).parent / "fixtures"
V0_5_0_NAMELIST = FIXTURES / "example_namelist_v0_5_0.nml"
V0_11_0_NAMELIST = FIXTURES / "example_namelist_v0_11_0.nml"
V0_17_0_NAMELIST = FIXTURES / "example_namelist_v0_17_0.nml"
V0_1_3 = RomsNamelistV0_11_0  # the schema of roms-marbl-gpu v0.1.3-beta
V0_2_0 = RomsNamelistV0_17_0  # the schema of roms-marbl-gpu v0.2.0 (main)

# (group, key, what, gate) for each `need_off` call, in upstream's order. The gate is
# the `(group, key)` of the `is_true` around the call, or None.
STOP = [
    ("river_frc_settings", "river_analytical", "analytical river forcing",
     ("river_frc_settings", "river_source")),
    ("pipe_frc_settings", "pipe_source", "pipe (point source) forcing", None),
    ("cdr_output_settings", "cdr_monthly_averages", "monthly CDR averages",
     ("cdr_output_settings", "do_cdr_output")),
    ("cdr_tracer_output_settings", "do_cdr_tracer_output", "CDR tracer output", None),
    ("cdr_gas_exch_output_settings", "cdr_gas_monthly_averages",
     "monthly CDR gas-exchange averages",
     ("cdr_gas_exch_output_settings", "do_cdr_gas_exch_output")),
    ("cdr_lite_output_settings", "cdr_lite_monthly_averages",
     "monthly CDR_LITE averages", ("cdr_lite_output_settings", "do_cdr_lite_output")),
    ("zslice_settings", "do_zslice", "z-slice output", None),
    ("particles_settings", "floats", "particles (floats)", None),
    ("frc_output_settings", "wrt_frc", "forcing output", None),
    ("surf_flx_output_settings", "wrt_smflx", "surface momentum flux output", None),
    ("surf_flx_output_settings", "wrt_stflx", "surface tracer flux output", None),
    ("surf_flx_output_settings", "wrt_rstflx", "surface restoring flux output", None),
    ("basic_output_settings", "monthly_restarts", "monthly restarts", None),
    ("bgc_settings", "wrt_bgc_dia_avg", "BGC diagnostic averages output", None),
    ("tidal_frc_settings", "ana_tides", "analytical tides", None),
    ("tides_settings", "ana_tides", "analytical tides", None),
]  # fmt: skip

# (group, key, the model's warning sentence) for each `warn_on` call, in order.
WARN = [
    ("diagnostics_settings", "diag_uv",
     "momentum budget diagnostics (DIAGNOSTICS cpp key on the CPU) are not on the GPU"),
    ("diagnostics_settings", "diag_trc",
     "tracer budget diagnostics (DIAGNOSTICS cpp key on the CPU) are not on the GPU"),
    ("sponge_tune_settings", "ub_tune",
     "sponge tuning (SPONGE_TUNE cpp key on the CPU) is not on the GPU"),
    ("sponge_tune_settings", "wrt_sponge",
     "sponge tuning output (SPONGE_TUNE cpp key on the CPU) is not on the GPU"),
    ("calc_pflx_settings", "calc_pflx",
     "pressure-flux fields for nesting are not computed; restarts will not hold them"),
]  # fmt: skip


def _on(*switches):
    """A settings mapping with each ``(group, key)`` switched on."""
    settings: dict[str, dict[str, bool]] = {}
    for group, key in switches:
        settings.setdefault(group, {})[key] = True
    return settings


def _with_gate(group, key, gate):
    """The switches to turn on for ``group.key`` to count: it, and its gate."""
    return [(group, key), *([gate] if gate else [])]


def _no_warnings(settings, schema=V0_1_3):
    """Run the check, failing the test on any warning."""
    with warnings.catch_warnings():
        warnings.simplefilter("error")
        check_gpu_features(settings, schema)


@pytest.fixture
def v0_11_0_namelist() -> RomsNamelistV0_11_0:
    """The 0.11.0 fixture with the one warn switch it has on (``calc_pflx``) off."""
    nml = RomsNamelistV0_11_0.read(V0_11_0_NAMELIST)
    nml.calc_pflx_settings.calc_pflx = False
    return nml


def test_tables_restate_upstream():
    assert [(s.group, s.key, s.what, s.when) for s in _GPU_STOP_SWITCHES_V0_1_3] == STOP
    assert [(s.group, s.key, s.what, s.when) for s in _GPU_WARN_SWITCHES_V0_1_3] == [
        (g, k, what, None) for g, k, what in WARN
    ]


@pytest.mark.parametrize(("group", "key", "what", "gate"), STOP)
def test_each_stop_switch_alone_raises(group, key, what, gate):
    with pytest.raises(NamelistConsistencyError) as raised:
        check_gpu_features(_on(*_with_gate(group, key, gate)), V0_1_3)
    assert f"&{group} {key} = .true.: {what} is not available on the GPU model." in str(
        raised.value
    )
    assert raised.value.rule == "gpu_features"
    assert raised.value.section == group
    assert raised.value.keys == (key,)


@pytest.mark.parametrize(
    ("group", "key", "what", "gate"), [row for row in STOP if row[3]]
)
def test_a_gated_switch_counts_only_when_its_gate_is_on(group, key, what, gate):
    _no_warnings(_on((group, key)))  # gate absent
    _no_warnings({gate[0]: {gate[1]: False, key: True}})


def test_analytical_rivers_pass_while_river_source_is_off():
    _no_warnings(
        {"river_frc_settings": {"river_source": False, "river_analytical": True}}
    )


def test_a_gate_alone_is_not_a_violation():
    _no_warnings(
        _on(
            ("river_frc_settings", "river_source"),
            ("cdr_output_settings", "do_cdr_output"),
            ("cdr_gas_exch_output_settings", "do_cdr_gas_exch_output"),
            ("cdr_lite_output_settings", "do_cdr_lite_output"),
        )
    )


def test_every_stop_switch_on_at_once_is_listed_in_one_error():
    everything = [
        pair for group, key, _, gate in STOP for pair in _with_gate(group, key, gate)
    ]
    with pytest.raises(NamelistConsistencyError) as raised:
        check_gpu_features(_on(*everything), V0_1_3)
    message = str(raised.value)
    lines = [ln for ln in message.splitlines() if ln.startswith("  &")]
    assert lines == [
        f"  &{g} {k} = .true.: {what} is not available on the GPU model."
        for g, k, what, _ in STOP
    ]
    assert message.endswith("Set them to .false. to run on the GPU.")
    # the first offender, in the model's order
    assert (raised.value.section, raised.value.keys) == (
        "river_frc_settings",
        ("river_analytical",),
    )


def test_two_offenders_are_both_reported_in_upstream_order():
    with pytest.raises(NamelistConsistencyError) as raised:
        check_gpu_features(
            _on(("zslice_settings", "do_zslice"), ("pipe_frc_settings", "pipe_source")),
            V0_1_3,
        )
    message = str(raised.value)
    assert message.index("&pipe_frc_settings") < message.index("&zslice_settings")
    assert raised.value.section == "pipe_frc_settings"


def test_a_switch_is_on_only_when_it_is_true():
    _no_warnings(
        {
            "pipe_frc_settings": {"pipe_source": False},
            "zslice_settings": {"do_zslice": None},
            "particles_settings": {"floats": 1},  # not the boolean True
        }
    )


@pytest.mark.parametrize(
    "settings", [{}, {"unrelated": {"x": True}}, {"zslice_settings": {}}]
)
def test_absent_groups_and_keys_are_off(settings):
    _no_warnings(settings)


@pytest.mark.parametrize(("group", "key", "sentence"), WARN)
def test_each_warn_switch_warns_without_raising(group, key, sentence):
    with pytest.warns(UserWarning) as record:
        check_gpu_features(_on((group, key)), V0_1_3)
    assert len(record) == 1
    assert f"&{group} {key} = .true.: {sentence}" in str(record[0].message)
    assert record[0].filename == __file__


def test_all_warn_switches_make_one_warning():
    with pytest.warns(UserWarning) as record:
        check_gpu_features(_on(*[(g, k) for g, k, _ in WARN]), V0_1_3)
    assert len(record) == 1
    for group, key, sentence in WARN:
        assert f"&{group} {key} = .true.: {sentence}" in str(record[0].message)


def test_warnings_are_emitted_before_the_error_when_both_apply():
    with (
        pytest.warns(UserWarning, match="calc_pflx"),
        pytest.raises(NamelistConsistencyError, match="do_zslice"),
    ):
        check_gpu_features(
            _on(("zslice_settings", "do_zslice"), ("calc_pflx_settings", "calc_pflx")),
            V0_1_3,
        )


def test_live_namelist_passes(v0_11_0_namelist):
    _no_warnings(v0_11_0_namelist)


def test_live_namelist_with_calc_pflx_on_warns():
    nml = RomsNamelistV0_11_0.read(V0_11_0_NAMELIST)  # the fixture has it on
    with pytest.warns(UserWarning, match="calc_pflx"):
        check_gpu_features(nml, V0_1_3)


def test_live_namelist_with_stop_switches_on_raises(v0_11_0_namelist):
    v0_11_0_namelist.pipe_frc_settings.pipe_source = True
    v0_11_0_namelist.river_frc_settings.river_source = True
    v0_11_0_namelist.river_frc_settings.river_analytical = True
    v0_11_0_namelist.cdr_lite_output_settings.do_cdr_lite_output = True
    v0_11_0_namelist.cdr_lite_output_settings.cdr_lite_monthly_averages = True
    v0_11_0_namelist.basic_output_settings.monthly_restarts = True
    with pytest.raises(NamelistConsistencyError) as raised:
        check_gpu_features(v0_11_0_namelist, V0_1_3)
    listed = [ln.split(" = ")[0] for ln in str(raised.value).splitlines() if "&" in ln]
    assert listed == [
        "  &river_frc_settings river_analytical",
        "  &pipe_frc_settings pipe_source",
        "  &cdr_lite_output_settings cdr_lite_monthly_averages",
        "  &basic_output_settings monthly_restarts",
    ]


def test_live_namelist_of_a_schema_without_the_group_is_fine():
    """The 0.5.0 schema has no ``cdr_lite_output_settings`` or ``pio_settings``."""
    nml = RomsNamelistV0_5_0.read(V0_5_0_NAMELIST)
    nml.calc_pflx_settings.calc_pflx = False
    _no_warnings(nml)


# Rule G: (group, key, size, remedy) of the arrays the GPU model declares smaller
# than ucla-roms, restated from upstream (`frcfiles(max_frc)`, `max_frc = 64`,
# src/host/frc_io.F90:29 at v0.1.3-beta).
ARRAY_SIZES = [
    (
        "forcing_files",
        "frcfiles",
        64,
        "Use fewer, larger forcing files (for nest-from boundary files, a larger "
        "nrpf_extract in the parent run).",
    )
]


def _frcfiles(n: int) -> dict[str, dict[str, list[str]]]:
    return {"forcing_files": {"frcfiles": [f"roms_frc.{i}.nc" for i in range(n)]}}


def test_array_size_table_matches_upstream():
    assert list(_GPU_ARRAY_SIZES) == ARRAY_SIZES


@pytest.mark.parametrize("n", [1, 64])
def test_forcing_files_within_the_gpu_limit_pass(n):
    check_gpu_array_sizes(_frcfiles(n))


@pytest.mark.parametrize(
    "settings",
    [
        {"forcing_files": {"frcfiles": "roms_frc.nc"}},
        {"forcing_files": {}},
        {},
    ],
)
def test_a_scalar_or_missing_frcfiles_passes(settings):
    check_gpu_array_sizes(settings)


def test_more_forcing_files_than_the_gpu_reads_raise():
    with pytest.raises(NamelistConsistencyError) as raised:
        check_gpu_array_sizes(_frcfiles(65))
    assert raised.value.rule == "gpu_array_sizes"
    assert raised.value.section == "forcing_files"
    assert raised.value.keys == ("frcfiles",)
    message = str(raised.value)
    assert (
        "&forcing_files frcfiles: 65 values; the GPU model reads at most 64" in message
    )
    assert "Use fewer, larger forcing files" in message


@pytest.mark.parametrize("n", [3, 28, 512])
def test_one_akt_bak_and_tnu2_per_tracer_passes(n):
    """v0.1.3-beta reads ``akt_bak`` and ``tnu2`` one value per tracer, as ucla-roms."""
    check_gpu_array_sizes(
        {
            "vertical_mixing_settings": {"akt_bak": [0.0] * n},
            "tracer_diff2": {"tnu2": [0.0] * n},
        }
    )


def test_a_live_cpu_namelist_passes(v0_11_0_namelist):
    """A CPU 0.11.0 namelist, one `akt_bak` per tracer, is one the GPU reads."""
    assert len(v0_11_0_namelist.vertical_mixing_settings.akt_bak) > 2
    check_gpu_array_sizes(v0_11_0_namelist)


def test_a_live_namelist_with_too_many_forcing_files_raises(v0_11_0_namelist):
    v0_11_0_namelist.forcing_files.frcfiles = [f"f{i}.nc" for i in range(65)]
    with pytest.raises(NamelistConsistencyError, match="frcfiles: 65 values"):
        check_gpu_array_sizes(v0_11_0_namelist)


# Rule F on v0.2.0 (roms-marbl-gpu main, commit 19e6557): (group, key, what, gate) of
# each `need_off` call in src/host/feature_guard.F90:39-64, in order.
STOP_V0_2_0 = [
    ("river_frc_settings", "river_analytical", "analytical river forcing",
     ("river_frc_settings", "river_source")),
    ("pipe_frc_settings", "pipe_source", "pipe (point source) forcing", None),
    ("cdr_output_settings", "cdr_monthly_averages", "monthly CDR averages",
     ("cdr_output_settings", "do_cdr_output")),
    ("cdr_gas_exch_output_settings", "cdr_gas_monthly_averages",
     "monthly CDR gas-exchange averages",
     ("cdr_gas_exch_output_settings", "do_cdr_gas_exch_output")),
    ("cdr_lite_output_settings", "cdr_lite_monthly_averages",
     "monthly CDR_LITE averages", ("cdr_lite_output_settings", "do_cdr_lite_output")),
    ("zslice_settings", "do_zslice", "z-slice output", None),
    ("particles_settings", "floats", "particles (floats)", None),
    ("frc_output_settings", "wrt_frc", "forcing output", None),
    ("surf_flx_output_settings", "wrt_smflx", "surface momentum flux output", None),
    ("surf_flx_output_settings", "wrt_stflx", "surface tracer flux output", None),
    ("surf_flx_output_settings", "wrt_rstflx", "surface restoring flux output", None),
    ("surf_flx_output_settings", "wrt_swflx", "surface water flux (P-E) output", None),
    ("basic_output_settings", "monthly_restarts", "monthly restarts", None),
    ("ts_output_settings", "wrt_temp_dia", "temperature budget diagnostics output",
     None),
    ("ts_output_settings", "wrt_salt_dia", "salinity budget diagnostics output",
     None),
    ("tidal_frc_settings", "ana_tides", "analytical tides", None),
    ("tides_settings", "ana_tides", "analytical tides", None),
    ("diagnostics_settings", "diag_uv", "momentum budget diagnostics", None),
    ("diagnostics_settings", "diag_trc", "tracer budget diagnostics", None),
    ("nhmg_settings", "nhmg", "the non-hydrostatic solver (NHMG)", None),
]  # fmt: skip

# A V0_17_0 namelist's open boundaries and periodicity, to override per test.
CLOSED = {
    "open_boundary_settings": {
        "obc_west": False,
        "obc_east": False,
        "obc_south": False,
        "obc_north": False,
    }
}

_LMD = ("lmd_mixing", "lmd_kpp", "lmd_bkpp", "lmd_nonlocal", "lmd_rimix")

# (id, settings that make the GPU stop, the group and key the error names first)
VALUE_STOPS = [
    ("salinity", {"param_settings": {"salinity": False}}, "param_settings", "salinity"),
    ("parallel_io", {"pio_settings": {"parallel_io": False}}, "pio_settings",
     "parallel_io"),
    ("ana_grid", {"grid_settings": {"ana_grid": True}}, "grid_settings", "ana_grid"),
    ("spherical", {"grid_settings": {"spherical": False, "curvgrid": True}},
     "grid_settings", "spherical"),
    ("curvgrid", {"grid_settings": {"spherical": True, "curvgrid": False}},
     "grid_settings", "spherical"),
    ("ana_initial", {"initial_conditions": {"ana_initial": True}},
     "initial_conditions", "ana_initial"),
    ("v_sponge", {"v_sponge_settings": {"v_sponge": -1.0}}, "v_sponge_settings",
     "v_sponge"),
    ("sponge_profile", {"v_sponge_settings": {"sponge_profile": "gauss"}},
     "v_sponge_settings", "sponge_profile"),
    ("adv_isoneutral", {"numerics_settings": {"adv_isoneutral": True}},
     "numerics_settings", "adv_isoneutral"),
    ("parabolic_splines", {"numerics_settings": {"parabolic_splines": True}},
     "numerics_settings", "parabolic_splines"),
    ("eos_linear", {"numerics_settings": {"eos": "linear"}}, "numerics_settings", "eos"),
    ("eos_unknown", {"numerics_settings": {"eos": "teos10"}}, "numerics_settings",
     "eos"),
    ("uv_adv", {"numerics_settings": {"uv_adv": False, "uv_cor": True}},
     "numerics_settings", "uv_adv"),
    ("uv_cor", {"numerics_settings": {"uv_adv": True, "uv_cor": False}},
     "numerics_settings", "uv_adv"),
    ("ana_vmix", {"vertical_mixing_settings": {"ana_vmix": True}},
     "vertical_mixing_settings", "ana_vmix"),
    *[
        (key, {"vertical_mixing_settings": dict.fromkeys(_LMD, True) | {key: False}},
         "vertical_mixing_settings", "lmd_mixing")
        for key in _LMD
    ],
    ("lmd_convec", {"vertical_mixing_settings": {"lmd_convec": True}},
     "vertical_mixing_settings", "lmd_convec"),
    *[
        (f"{corr}_not_bulk",
         {"surf_frc_settings": {"sflx_corr": False, "qcorrection": False,
                                "cflx_corr": False, corr: True,
                                "surf_frc_type": "flux"}},
         "surf_frc_settings", "sflx_corr")
        for corr in ("sflx_corr", "qcorrection", "cflx_corr")
    ],
    ("gamma2", {"gamma2_settings": {"gamma2": 2.0}}, "gamma2_settings", "gamma2"),
    ("obc_m2", {"open_boundary_settings": {"obc_m2": "specified"}},
     "open_boundary_settings", "obc_m2"),
    ("obc_m3", {"open_boundary_settings": {"obc_m3": "gradient"}},
     "open_boundary_settings", "obc_m3"),
    ("obc_t", {"open_boundary_settings": {"obc_t": "gradient"}},
     "open_boundary_settings", "obc_t"),
    ("obc_rad", {"open_boundary_settings": {"obc_rad": "npo"}},
     "open_boundary_settings", "obc_rad"),
    ("use_m3_boundary_data", {"open_boundary_settings": {"use_m3_boundary_data": False}},
     "open_boundary_settings", "use_m3_boundary_data"),
    ("use_t_boundary_data", {"open_boundary_settings": {"use_t_boundary_data": False}},
     "open_boundary_settings", "use_t_boundary_data"),
    ("nt_bgc_without_marbl",
     {"param_settings": {"nt_bgc": 32},
      "marbl_biogeochemistry_settings": {"use_marbl": False}},
     "param_settings", "nt_bgc"),
    ("marbl_without_tracers",
     {"param_settings": {"nt_bgc": 0},
      "marbl_biogeochemistry_settings": {"use_marbl": True}},
     "param_settings", "nt_bgc"),
    *[
        (f"diagnostic_{name}_{stream}",
         {"marbl_biogeochemistry_settings": {"use_marbl": True,
                                             "marbl_diagnostics_to_write": ["PH", name]},
          "bgc_settings": {"wrt_bgc_dia_his": stream == "his",
                           "wrt_bgc_dia_avg": stream == "avg"}},
         "marbl_biogeochemistry_settings", "marbl_diagnostics_to_write")
        for name in ("O2_ZOOPLANKTON", "ph")
        for stream in ("his", "avg")
    ],
]  # fmt: skip


def _v0_2_0_namelist() -> RomsNamelistV0_17_0:
    """The 0.17.0 fixture: it passes the v0.2.0 guard, with ``calc_pflx`` on."""
    return RomsNamelistV0_17_0.read(V0_17_0_NAMELIST)


def _merged(base, overrides):
    """``base`` with the groups of ``overrides`` merged in, key by key."""
    merged = {group: dict(keys) for group, keys in base.items()}
    for group, keys in overrides.items():
        merged.setdefault(group, {}).update(keys)
    return merged


def test_v0_2_0_switch_table_restates_upstream():
    assert [(s.group, s.key, s.what, s.when) for s in _GPU_STOP_SWITCHES_V0_2_0] == (
        STOP_V0_2_0
    )


@pytest.mark.parametrize(("group", "key", "what", "gate"), STOP_V0_2_0)
def test_each_v0_2_0_stop_switch_alone_raises(group, key, what, gate):
    with pytest.raises(NamelistConsistencyError) as raised:
        check_gpu_features(_on(*_with_gate(group, key, gate)), V0_2_0)
    assert f"&{group} {key} = .true.: {what} is not available on the GPU model." in str(
        raised.value
    )
    assert (raised.value.rule, raised.value.section) == ("gpu_features", group)
    assert raised.value.keys == (key,)


def test_the_v0_2_0_guard_has_no_warnings():
    _no_warnings(_on(("sponge_tune_settings", "ub_tune")), V0_2_0)


@pytest.mark.parametrize(
    ("group", "key"), [("diagnostics_settings", "diag_uv"),
                       ("diagnostics_settings", "diag_trc")]
)  # fmt: skip
def test_budget_diagnostics_warn_on_v0_1_3_and_stop_on_v0_2_0(group, key):
    with pytest.warns(UserWarning, match=key):
        check_gpu_features(_on((group, key)), V0_1_3)
    with pytest.raises(NamelistConsistencyError, match=key):
        check_gpu_features(_on((group, key)), V0_2_0)


@pytest.mark.parametrize(
    "switch",
    [
        ("calc_pflx_settings", "calc_pflx"),
        ("sponge_tune_settings", "wrt_sponge"),
        ("sponge_tune_settings", "ub_tune"),
        ("bgc_settings", "wrt_bgc_dia_avg"),
        ("cdr_tracer_output_settings", "do_cdr_tracer_output"),
    ],
)
def test_supported_on_v0_2_0(switch):
    _no_warnings(_on(switch), V0_2_0)


@pytest.mark.parametrize(
    ("settings", "group", "key"), [row[1:] for row in VALUE_STOPS],
    ids=[row[0] for row in VALUE_STOPS],
)  # fmt: skip
def test_each_v0_2_0_value_stop_fires(settings, group, key):
    settings = _merged(
        {
            "periodic_settings": {"ew_periodic": False, "ns_periodic": False},
            "open_boundary_settings": {
                "obc_west": True,
                "obc_east": True,
                "obc_south": True,
                "obc_north": True,
            },
        },
        settings,
    )
    with pytest.raises(NamelistConsistencyError) as raised:
        check_gpu_features(settings, V0_2_0)
    assert (raised.value.rule, raised.value.section) == ("gpu_features", group)
    assert raised.value.keys[0] == key


def test_every_value_stop_row_is_tested():
    assert {(r.group, r.keys[0]) for r in _GPU_VALUE_STOPS_V0_2_0} == {
        (group, key) for _, _, group, key in VALUE_STOPS
    }


def test_value_stops_name_the_gpu_models_wording():
    with pytest.raises(NamelistConsistencyError) as raised:
        check_gpu_features({"pio_settings": {"parallel_io": False}}, V0_2_0)
    assert (
        "&pio_settings parallel_io = .false.: per-rank (partitioned) files are "
        "UCLA ROMS only" in str(raised.value)
    )


def test_the_v0_2_0_fixture_passes_the_v0_2_0_guard():
    _no_warnings(_v0_2_0_namelist(), V0_2_0)


def test_values_at_the_gpu_defaults_pass():
    _no_warnings(
        {
            "param_settings": {"salinity": True},
            "numerics_settings": {"eos": "nonlinear", "uv_adv": True, "uv_cor": True},
            "v_sponge_settings": {"v_sponge": 0.0, "sponge_profile": "cosine"},
            "surf_frc_settings": {
                "sflx_corr": True,
                "qcorrection": False,
                "cflx_corr": False,
                "surf_frc_type": "bulk",
            },
            "gamma2_settings": {"gamma2": 1.0},
        },
        V0_2_0,
    )


@pytest.mark.parametrize(
    "diagnostics", [[], "", ["PH", "co3_sat_arag"], list(_GPU_MARBL_DIAGNOSTICS)]
)
def test_marbl_diagnostics_the_gpu_computes_pass(diagnostics):
    _no_warnings(
        {
            "marbl_biogeochemistry_settings": {
                "use_marbl": True,
                "marbl_diagnostics_to_write": diagnostics,
            },
            "bgc_settings": {"wrt_bgc_dia_his": True, "wrt_bgc_dia_avg": True},
        },
        V0_2_0,
    )


@pytest.mark.parametrize(
    ("use_marbl", "his", "avg"),
    [(False, True, True), (True, False, False)],
)
def test_other_diagnostics_pass_when_marbl_or_the_streams_are_off(use_marbl, his, avg):
    _no_warnings(
        {
            "marbl_biogeochemistry_settings": {
                "use_marbl": use_marbl,
                "marbl_diagnostics_to_write": ["O2_ZOOPLANKTON"],
            },
            "bgc_settings": {"wrt_bgc_dia_his": his, "wrt_bgc_dia_avg": avg},
        },
        V0_2_0,
    )


@pytest.mark.parametrize(
    "boundaries",
    [
        CLOSED["open_boundary_settings"],
        {"obc_west": True, "obc_east": True, "obc_south": False, "obc_north": False},
    ],
    ids=["all sides closed", "open sides periodic"],
)
def test_obc_schemes_pass_without_an_open_side(boundaries):
    periodic = {"ew_periodic": True, "ns_periodic": False}
    _no_warnings(
        {
            "open_boundary_settings": boundaries
            | {
                "obc_m2": "specified",
                "obc_m3": "gradient",
                "obc_t": "gradient",
                "obc_rad": "npo",
                "use_m3_boundary_data": False,
                "use_t_boundary_data": False,
            },
            "periodic_settings": periodic,
        },
        V0_2_0,
    )


def test_obc_schemes_stop_when_only_the_periodic_direction_is_closed():
    with pytest.raises(NamelistConsistencyError, match="obc_m2"):
        check_gpu_features(
            {
                "open_boundary_settings": {
                    "obc_west": True,
                    "obc_east": False,
                    "obc_south": True,
                    "obc_north": False,
                    "obc_m2": "specified",
                },
                "periodic_settings": {"ew_periodic": True, "ns_periodic": False},
            },
            V0_2_0,
        )


@pytest.mark.parametrize(
    "settings",
    [
        {"grid_settings": {"spherical": False}},  # curvgrid comes from the file
        {"numerics_settings": {"uv_cor": False}},
        {"open_boundary_settings": {"obc_m2": "specified"}},  # sides and periodicity
        {"param_settings": {"nt_bgc": 32}},  # use_marbl comes from the file
        {"marbl_biogeochemistry_settings": {"use_marbl": True}},
        {"surf_frc_settings": {"sflx_corr": True}},  # surf_frc_type: from the file
        {
            "marbl_biogeochemistry_settings": {
                "use_marbl": True,
                "marbl_diagnostics_to_write": ["O2_ZOOPLANKTON"],
            }
        },  # which streams are on: from the file
    ],
)
def test_a_row_with_a_value_missing_does_not_fire(settings):
    _no_warnings(settings, V0_2_0)


def test_one_error_lists_every_hit_and_names_the_first_switch():
    with pytest.raises(NamelistConsistencyError) as raised:
        check_gpu_features(
            {
                "grid_settings": {"ana_grid": True},
                "nhmg_settings": {"nhmg": True},
                "pio_settings": {"parallel_io": False},
                "zslice_settings": {"do_zslice": True},
            },
            V0_2_0,
        )
    lines = [
        ln.split()[1].rstrip(":")
        for ln in str(raised.value).splitlines()
        if "  &" in ln
    ]
    # the switches in the model's order, then the value stops in table order
    assert lines == ["do_zslice", "nhmg", "parallel_io", "ana_grid"]
    assert (raised.value.section, raised.value.keys) == (
        "zslice_settings",
        ("do_zslice",),
    )


def test_a_value_stop_names_the_first_row_when_no_switch_is_on():
    with pytest.raises(NamelistConsistencyError) as raised:
        check_gpu_features(
            {
                "grid_settings": {"ana_grid": True},
                "pio_settings": {"parallel_io": False},
            },
            V0_2_0,
        )
    assert (raised.value.section, raised.value.keys) == (
        "pio_settings",
        ("parallel_io",),
    )


def test_a_live_v0_2_0_namelist_with_value_stops_raises():
    nml = _v0_2_0_namelist()
    nml.numerics_settings.eos = "linear"
    nml.grid_settings.ana_grid = True
    nml.diagnostics_settings.diag_uv = True
    with pytest.raises(NamelistConsistencyError) as raised:
        check_gpu_features(nml, type(nml))
    listed = [
        ln.split()[1].rstrip(":")
        for ln in str(raised.value).splitlines()
        if "  &" in ln
    ]
    assert listed == ["diag_uv", "ana_grid", "eos"]
