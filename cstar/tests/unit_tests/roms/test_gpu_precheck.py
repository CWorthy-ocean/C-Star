"""Tests for Rules F and G, `cstar.roms.precheck.check_gpu_features` and
`check_gpu_array_sizes`.

Rule F mirrors the GPU model's start-up checks of the namelist, one guard per era:
v0.1.3-beta's ``src/host/feature_guard.F90`` (sixteen switches stop the run, five
more only warn) and 0.2.0's ``src/host/cpu_only_groups.F90`` with its namelist
readers (switches and values stop the run), and 0.3.1's, which adds the
ucla-roms 0.18.0 setting it reads but does not implement (parabolic splines). The tables below restate upstream's
calls as literals, so that a drift in the module's data shows up as a failing test.
"""

import warnings
from pathlib import Path

import pytest

from cstar.roms.namelist import (
    RomsGpuNamelistV0_2_0,
    RomsGpuNamelistV0_3_1,
    RomsNamelistV0_5_0,
    RomsNamelistV0_11_0,
    RomsNamelistV0_18_0,
)
from cstar.roms.precheck import (
    _GPU_ARRAY_SIZES,
    _GPU_MARBL_DIAGNOSTICS,
    _GPU_STOP_SWITCHES_V0_1_3,
    _GPU_STOP_SWITCHES_V0_2_0,
    _GPU_VALUE_STOPS_V0_2_0,
    _GPU_VALUE_STOPS_V0_3_1,
    _GPU_WARN_SWITCHES_V0_1_3,
    NamelistConsistencyError,
    _gpu_guard,
    check_gpu_array_sizes,
    check_gpu_features,
)

FIXTURES = Path(__file__).parent / "fixtures"
V0_5_0_NAMELIST = FIXTURES / "example_namelist_v0_5_0.nml"
V0_11_0_NAMELIST = FIXTURES / "example_namelist_v0_11_0.nml"
V0_17_0_NAMELIST = FIXTURES / "example_namelist_v0_17_0.nml"

# The schema of the GPU release that has each guard.
V0_1_3 = RomsNamelistV0_11_0
V0_2_0 = RomsGpuNamelistV0_2_0
V0_3_1 = RomsGpuNamelistV0_3_1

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
    assert [
        (s.group, s.key, s.what, s.when[0] if s.when else None)
        for s in _GPU_STOP_SWITCHES_V0_1_3
    ] == STOP
    assert [(s.group, s.key, s.what, s.when) for s in _GPU_WARN_SWITCHES_V0_1_3] == [
        (g, k, what, ()) for g, k, what in WARN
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
    assert "(feature_guard)" in message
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


# ---- 0.2.0: cpu_only_groups.F90 and the namelist readers ----

# (group, key, what, gates) for each switch that stops the model, in the module's
# order: `read_cpu_only_groups`'s `nml_off` calls (src/host/cpu_only_groups.F90:59-93),
# then the readers of the features the GPU has in some settings. A gate is an
# alternative: one of them being true is enough.
STOP_V0_2_0 = [
    ("diagnostics_settings", "diag_uv", "momentum budget diagnostics", ()),
    ("diagnostics_settings", "diag_trc", "tracer budget diagnostics", ()),
    ("particles_settings", "floats", "particles (floats)", ()),
    ("zslice_settings", "do_zslice", "z-slice output", ()),
    ("pipe_frc_settings", "pipe_source", "pipe (point source) forcing", ()),
    ("nhmg_settings", "nhmg", "the non-hydrostatic solver (NHMG)", ()),
    ("frc_output_settings", "wrt_frc", "forcing output", ()),
    ("surf_flx_output_settings", "wrt_smflx", "surface momentum flux output", ()),
    ("surf_flx_output_settings", "wrt_stflx", "surface tracer flux output", ()),
    ("surf_flx_output_settings", "wrt_rstflx", "surface restoring flux output", ()),
    ("surf_flx_output_settings", "wrt_swflx", "surface water flux (P-E) output", ()),
    ("river_frc_settings", "river_analytical", "analytical river forcing",
     (("river_frc_settings", "river_source"),)),
    ("tidal_frc_settings", "ana_tides", "analytical tides",
     (("tidal_frc_settings", "pot_tides"), ("tidal_frc_settings", "bry_tides"))),
    ("basic_output_settings", "monthly_restarts", "monthly restarts", ()),
    ("cdr_output_settings", "cdr_monthly_averages", "monthly CDR averages",
     (("cdr_output_settings", "do_cdr_output"),)),
    ("cdr_gas_exch_output_settings", "cdr_gas_monthly_averages",
     "monthly CDR gas-exchange averages",
     (("cdr_gas_exch_output_settings", "do_cdr_gas_exch_output"),)),
    ("cdr_lite_output_settings", "cdr_lite_monthly_averages",
     "monthly CDR_LITE averages",
     (("cdr_lite_output_settings", "do_cdr_lite_output"),)),
]  # fmt: skip

_SIDES = ("obc_west", "obc_east", "obc_south", "obc_north")
_BOUNDARY_ALL_OPEN = {
    **dict.fromkeys(_SIDES, True),
    "ew_periodic": False,
    "ns_periodic": False,
}
_BOUNDARY_CLOSED = {**_BOUNDARY_ALL_OPEN, **dict.fromkeys(_SIDES, False)}
_BOUNDARY_PERIODIC = {**_BOUNDARY_ALL_OPEN, "ew_periodic": True, "ns_periodic": True}
_LMD_FLAGS = ("lmd_kpp", "lmd_bkpp", "lmd_nonlocal", "lmd_rimix")
_RESTORING = ("restore_sss", "restore_sst", "restore_dic_alk")
_EXTRACT_ARRAYS = {
    "extract_file": ["a.nc", "b.nc"],
    "extract_root_name": ["a", "b"],
    "n_chd": [10, 10],
    "theta_s_chd": [5.0, 5.0],
    "theta_b_chd": [2.0, 2.0],
    "hc_chd": [250.0, 250.0],
}


def _dia(names, *, his=True, avg=False, use_marbl=True):
    """Settings with a MARBL diagnostics list and the diagnostics streams."""
    return {
        "marbl_biogeochemistry_settings": {
            "use_marbl": use_marbl,
            "marbl_diagnostics_to_write": names,
        },
        "bgc_settings": {"wrt_bgc_dia_his": his, "wrt_bgc_dia_avg": avg},
    }


# (id, settings, first section, first keys, text in the error): every value stop
# alone. `RomsGpuNamelistV0_2_0` accepts each of them, which is why the rule has it.
VALUE_STOPS_V0_2_0 = [
    ("salinity", {"param_settings": {"salinity": False}},
     "param_settings", ("salinity",), "&param_settings salinity = .false.:"),
    ("ana_grid", {"grid_settings": {"ana_grid": True}},
     "grid_settings", ("ana_grid",), "&grid_settings ana_grid = .true.:"),
    ("spherical", {"grid_settings": {"spherical": False, "curvgrid": True}},
     "grid_settings", ("spherical", "curvgrid"), "&grid_settings spherical, curvgrid:"),
    ("curvgrid", {"grid_settings": {"spherical": True, "curvgrid": False}},
     "grid_settings", ("spherical", "curvgrid"), "&grid_settings spherical, curvgrid:"),
    ("ana_initial", {"initial_conditions": {"ana_initial": True}},
     "initial_conditions", ("ana_initial",),
     "&initial_conditions ana_initial = .true.:"),
    ("adv_isoneutral", {"numerics_settings": {"adv_isoneutral": True}},
     "numerics_settings", ("adv_isoneutral",),
     "&numerics_settings adv_isoneutral = .true.:"),
    ("parabolic_splines", {"numerics_settings": {"parabolic_splines": True}},
     "numerics_settings", ("parabolic_splines",),
     "&numerics_settings parabolic_splines = .true.:"),
    ("uv_adv", {"numerics_settings": {"uv_adv": False, "uv_cor": True}},
     "numerics_settings", ("uv_adv", "uv_cor"), "&numerics_settings uv_adv, uv_cor:"),
    ("uv_cor", {"numerics_settings": {"uv_adv": True, "uv_cor": False}},
     "numerics_settings", ("uv_adv", "uv_cor"), "&numerics_settings uv_adv, uv_cor:"),
    ("eos", {"eos_settings": {"eos": "linear"}},
     "eos_settings", ("eos",), "&eos_settings eos is not 'nonlinear'"),
    ("vmix_background", {"vertical_mixing_settings": {"vmix_scheme": "background"}},
     "vertical_mixing_settings", ("vmix_scheme",),
     "&vertical_mixing_settings vmix_scheme is not 'lmd'"),
    ("vmix_analytical", {"vertical_mixing_settings": {"vmix_scheme": "analytical"}},
     "vertical_mixing_settings", ("vmix_scheme",),
     "&vertical_mixing_settings vmix_scheme is not 'lmd'"),
    *[
        (
            flag,
            {"vertical_mixing_settings": {**dict.fromkeys(_LMD_FLAGS, True),
                                          flag: False}},
            "vertical_mixing_settings",
            _LMD_FLAGS,
            "&vertical_mixing_settings lmd_kpp, lmd_bkpp, lmd_nonlocal, lmd_rimix:",
        )
        for flag in _LMD_FLAGS
    ],
    ("lmd_convec", {"vertical_mixing_settings": {"lmd_convec": True}},
     "vertical_mixing_settings", ("lmd_convec",),
     "&vertical_mixing_settings lmd_convec = .true.:"),
    ("gamma2", {"horizontal_mixing_settings": {"gamma2": 0.5},
                "boundary_settings": _BOUNDARY_ALL_OPEN},
     "horizontal_mixing_settings", ("gamma2",),
     "&horizontal_mixing_settings only gamma2 = 1"),
    ("gamma2_periodic_in_one_direction",
     {"horizontal_mixing_settings": {"gamma2": 0.5},
      "boundary_settings": {**_BOUNDARY_ALL_OPEN, "ew_periodic": True}},
     "horizontal_mixing_settings", ("gamma2",),
     "&horizontal_mixing_settings only gamma2 = 1"),
    *[
        (
            key,
            {"boundary_settings": {**_BOUNDARY_ALL_OPEN, key: value}},
            "boundary_settings",
            (key,),
            f"&boundary_settings {key} is not at its default",
        )
        for key, value in (
            ("obc_m2", "specified"),
            ("obc_m3", "gradient"),
            ("obc_t", "gradient"),
            ("obc_rad", "normal"),
            ("use_m3_boundary_data", False),
            ("use_t_boundary_data", False),
        )
    ],
    ("obc_scheme_with_one_side_open",
     {"boundary_settings": {**_BOUNDARY_CLOSED, "obc_north": True,
                            "obc_m2": "gradient"}},
     "boundary_settings", ("obc_m2",), "&boundary_settings obc_m2 is not at its"),
    ("obc_scheme_with_a_side_open_in_the_other_direction",
     {"boundary_settings": {**_BOUNDARY_ALL_OPEN, "ew_periodic": True,
                            "obc_t": "gradient"}},
     "boundary_settings", ("obc_t",), "&boundary_settings obc_t is not at its"),
    *[
        (
            f"{switch}_with_{frc_type}_forcing",
            {"surface_restoring_settings": {switch: True},
             "surf_frc_settings": {"surf_frc_type": frc_type}},
            "surface_restoring_settings",
            (switch,),
            f"&surface_restoring_settings {switch} = .true. needs surf_frc_settings",
        )
        for switch in _RESTORING
        for frc_type in ("flux", "none")
    ],
    ("restore_dic_alk_without_marbl",
     {"surface_restoring_settings": {"restore_dic_alk": True},
      "marbl_biogeochemistry_settings": {"use_marbl": False}},
     "surface_restoring_settings", ("restore_dic_alk",),
     "&surface_restoring_settings restore_dic_alk = .true. needs MARBL"),
    ("rivers_ew_periodic",
     {"river_frc_settings": {"river_source": True},
      "boundary_settings": {**_BOUNDARY_ALL_OPEN, "ew_periodic": True}},
     "river_frc_settings", ("river_source",),
     "&river_frc_settings river_source = .true. on a periodic grid"),
    ("rivers_ns_periodic",
     {"river_frc_settings": {"river_source": True},
      "boundary_settings": {**_BOUNDARY_ALL_OPEN, "ns_periodic": True}},
     "river_frc_settings", ("river_source",),
     "&river_frc_settings river_source = .true. on a periodic grid"),
    ("nt_bgc_without_marbl",
     {"param_settings": {"nt_bgc": 32},
      "marbl_biogeochemistry_settings": {"use_marbl": False}},
     "param_settings", ("nt_bgc",), "&param_settings nt_bgc > 0 but"),
    ("marbl_without_tracers",
     {"param_settings": {"nt_bgc": 0},
      "marbl_biogeochemistry_settings": {"use_marbl": True}},
     "param_settings", ("nt_bgc",), "&param_settings nt_bgc does not match"),
    ("marbl_diagnostic_outside_the_set", _dia(["PH", "photoC_TOT"]),
     "marbl_biogeochemistry_settings", ("marbl_diagnostics_to_write",),
     "&marbl_biogeochemistry_settings marbl_diagnostics_to_write names"),
    ("marbl_diagnostic_of_the_average_stream",
     _dia(["photoC_TOT"], his=False, avg=True),
     "marbl_biogeochemistry_settings", ("marbl_diagnostics_to_write",),
     "&marbl_biogeochemistry_settings marbl_diagnostics_to_write names"),
    ("marbl_diagnostic_in_the_wrong_case", _dia("ph"),
     "marbl_biogeochemistry_settings", ("marbl_diagnostics_to_write",),
     "&marbl_biogeochemistry_settings marbl_diagnostics_to_write names"),
    ("second_extract_child", {"extract_data_settings": _EXTRACT_ARRAYS},
     "extract_data_settings", tuple(_EXTRACT_ARRAYS),
     "&extract_data_settings extract_file, extract_root_name"),
]  # fmt: skip
_IDS = [row[0] for row in VALUE_STOPS_V0_2_0]
_ROWS = [row[1:] for row in VALUE_STOPS_V0_2_0]


@pytest.fixture
def v0_2_0_namelist() -> RomsGpuNamelistV0_2_0:
    """The 0.17.0 fixture, the namelist the 0.2.0 GPU release shares."""
    return RomsGpuNamelistV0_2_0.read(V0_17_0_NAMELIST)


def _stops(settings):
    """The error ``check_gpu_features`` raises for ``settings`` on 0.2.0."""
    with pytest.raises(NamelistConsistencyError) as raised:
        check_gpu_features(settings, V0_2_0)
    return raised.value


def test_v0_2_0_switch_table_restates_upstream():
    assert [
        (s.group, s.key, s.what, s.when) for s in _GPU_STOP_SWITCHES_V0_2_0
    ] == STOP_V0_2_0


@pytest.mark.parametrize(("group", "key", "what", "gates"), STOP_V0_2_0)
def test_each_v0_2_0_stop_switch_alone_raises(group, key, what, gates):
    error = _stops(_on((group, key), *gates[:1]))
    assert f"&{group} {key} = .true.: {what} is not available on the GPU model." in str(
        error
    )
    assert "(cpu_only_groups and the namelist readers)" in str(error)
    assert "feature_guard" not in str(error)
    assert (error.rule, error.section, error.keys) == ("gpu_features", group, (key,))


@pytest.mark.parametrize(
    ("group", "key", "what", "gates"), [row for row in STOP_V0_2_0 if row[3]]
)
def test_a_gated_v0_2_0_switch_counts_only_when_a_gate_is_on(group, key, what, gates):
    _no_warnings(_on((group, key)), V0_2_0)  # no gate
    _no_warnings(
        {**{g: {k: False} for g, k in gates}, group: {key: True}}, V0_2_0
    )  # every gate off
    for gate in gates:  # any one gate does
        assert _stops(_on((group, key), gate)).keys == (key,)


@pytest.mark.parametrize(("settings", "section", "keys", "text"), _ROWS, ids=_IDS)
def test_each_v0_2_0_value_stop_raises(settings, section, keys, text):
    error = _stops(settings)
    assert text in str(error)
    assert (error.rule, error.section, error.keys) == ("gpu_features", section, keys)


@pytest.mark.parametrize(("settings", "section", "keys", "text"), _ROWS, ids=_IDS)
def test_a_v0_2_0_value_stop_is_one_the_schema_accepts(
    v0_2_0_namelist, settings, section, keys, text
):
    """The rule does not copy a refusal the schema makes: the value validates."""
    dump = v0_2_0_namelist.model_dump()
    for group, values in settings.items():
        dump[group] = {**dump[group], **values}
    nml = RomsGpuNamelistV0_2_0.model_validate(dump)
    assert text in str(_stops(nml))


def test_every_v0_2_0_value_stop_is_tested():
    tested = {(row[2], row[3]) for row in VALUE_STOPS_V0_2_0}
    assert {(r.group, r.keys) for r in _GPU_VALUE_STOPS_V0_2_0} <= tested


def test_the_gpu_diagnostic_set_is_the_one_the_model_computes():
    assert len(_GPU_MARBL_DIAGNOSTICS) == 13  # NDIA2 = 9, NDIA3 = 4
    assert {"PH", "pCO2SURF", "zsatcalc", "CO3", "co3_sat_arag"} <= set(
        _GPU_MARBL_DIAGNOSTICS
    )


def test_the_fixture_namelist_passes_on_v0_2_0_without_a_warning(v0_2_0_namelist):
    _no_warnings(v0_2_0_namelist, V0_2_0)


def test_diag_uv_warns_on_v0_1_3_and_stops_on_v0_2_0():
    settings = _on(("diagnostics_settings", "diag_uv"))
    with pytest.warns(UserWarning, match="momentum budget diagnostics"):
        check_gpu_features(settings, V0_1_3)
    with warnings.catch_warnings():
        warnings.simplefilter("error")
        error = _stops(settings)
    assert "&diagnostics_settings diag_uv = .true.: momentum budget diagnostics" in str(
        error
    )


@pytest.mark.parametrize(
    "boundary",
    [
        {**_BOUNDARY_CLOSED, "obc_m2": "specified", "obc_t": "gradient"},
        {**_BOUNDARY_PERIODIC, "obc_m3": "gradient", "use_t_boundary_data": False},
        {**_BOUNDARY_CLOSED, "ew_periodic": True, "obc_m2": "gradient"},
        {**_BOUNDARY_ALL_OPEN, "ns_periodic": True, "ew_periodic": True,
         "obc_rad": "normal"},
        {**_BOUNDARY_ALL_OPEN, "ew_periodic": True, "obc_south": False,
         "obc_north": False, "obc_m2": "gradient"},
    ],
    ids=["all sides closed", "doubly periodic", "closed", "periodic", "open sides periodic"],
)  # fmt: skip
def test_obc_schemes_pass_when_no_side_stays_open(boundary):
    _no_warnings({"boundary_settings": boundary}, V0_2_0)


def test_the_default_obc_schemes_pass_with_open_sides():
    _no_warnings({"boundary_settings": _BOUNDARY_ALL_OPEN}, V0_2_0)


@pytest.mark.parametrize("gamma2", [0.5, 2.0])
def test_gamma2_passes_when_the_grid_is_doubly_periodic(gamma2):
    _no_warnings(
        {
            "horizontal_mixing_settings": {"gamma2": gamma2},
            "boundary_settings": _BOUNDARY_PERIODIC,
        },
        V0_2_0,
    )


def test_gamma2_of_one_passes_on_a_closed_grid():
    _no_warnings(
        {
            "horizontal_mixing_settings": {"gamma2": 1.0},
            "boundary_settings": _BOUNDARY_ALL_OPEN,
        },
        V0_2_0,
    )


@pytest.mark.parametrize(
    "settings",
    [
        {"numerics_settings": {"uv_adv": False}},
        {"grid_settings": {"spherical": False}},
        {"vertical_mixing_settings": {"lmd_kpp": False}},
        {"horizontal_mixing_settings": {"gamma2": 0.5}},
        {"horizontal_mixing_settings": {"gamma2": 0.5},
         "boundary_settings": {"ew_periodic": False}},
        {"boundary_settings": {"obc_m2": "gradient"}},
        {"param_settings": {"nt_bgc": 32}},
        {"param_settings": {"nt_bgc": 0}},
        {"surface_restoring_settings": {"restore_sss": True}},
        {"river_frc_settings": {"river_source": True}},
        {"marbl_biogeochemistry_settings": {"marbl_diagnostics_to_write": "foo"}},
        {"extract_data_settings": {"extract_file": ["a.nc", "b.nc"]}},
    ],
)  # fmt: skip
def test_a_partial_mapping_without_every_value_of_a_row_does_not_fire(settings):
    """The composed namelist, which has every value, is checked again before launch."""
    _no_warnings(settings, V0_2_0)


@pytest.mark.parametrize(
    "names",
    [[], "", ["PH", "CO3"], list(_GPU_MARBL_DIAGNOSTICS), ["PH", ""], "PH"],
)
def test_marbl_diagnostics_in_the_gpu_set_pass(names):
    _no_warnings(_dia(names), V0_2_0)


@pytest.mark.parametrize(
    "settings",
    [
        _dia(["photoC_TOT"], his=False, avg=False),
        _dia(["photoC_TOT"], use_marbl=False),
    ],
    ids=["streams off", "no MARBL"],
)
def test_marbl_diagnostics_outside_the_set_pass_without_a_diagnostics_stream(settings):
    _no_warnings(settings, V0_2_0)


def test_restoring_passes_with_bulk_forcing_and_marbl():
    _no_warnings(
        {
            "surface_restoring_settings": dict.fromkeys(_RESTORING, True),
            "surf_frc_settings": {"surf_frc_type": "bulk"},
            "marbl_biogeochemistry_settings": {"use_marbl": True},
        },
        V0_2_0,
    )


def test_extract_arrays_of_one_child_pass():
    _no_warnings(
        {
            "extract_data_settings": {
                **dict.fromkeys(_EXTRACT_ARRAYS, 1),
                "extract_file": ["a.nc"],
                "n_chd": [10],
                "extract_root_name": "a",
            },
        },
        V0_2_0,
    )


def test_one_error_lists_every_hit_switches_first_and_names_the_first():
    error = _stops(
        {
            "numerics_settings": {"uv_adv": False, "uv_cor": True},
            "eos_settings": {"eos": "linear"},
            "diagnostics_settings": {"diag_trc": True},
            "nhmg_settings": {"nhmg": True},
        }
    )
    lines = [ln for ln in str(error).splitlines() if ln.startswith("  &")]
    assert [ln.split(" ")[3] for ln in lines] == [
        "diag_trc",
        "nhmg",
        "uv_adv,",
        "eos",
    ]
    assert (error.section, error.keys) == ("diagnostics_settings", ("diag_trc",))
    assert str(error).endswith(
        "Set the switches to .false., and the other settings to values the GPU "
        "model supports, to run on the GPU."
    )


def test_a_value_stop_names_the_first_when_no_switch_is_on():
    error = _stops(
        {
            "eos_settings": {"eos": "linear"},
            "numerics_settings": {"adv_isoneutral": True},
        }
    )
    assert (error.section, error.keys) == ("numerics_settings", ("adv_isoneutral",))


def test_a_live_v0_2_0_namelist_with_hits_raises_and_lists_them(v0_2_0_namelist):
    v0_2_0_namelist.eos_settings.eos = "linear"
    v0_2_0_namelist.eos_settings.tcoef = 0.2
    v0_2_0_namelist.eos_settings.t0 = 10.0
    v0_2_0_namelist.eos_settings.scoef = 0.8
    v0_2_0_namelist.eos_settings.s0 = 35.0
    v0_2_0_namelist.particles_settings.floats = True
    error = _stops(v0_2_0_namelist)
    assert "&particles_settings floats = .true." in str(error)
    assert "&eos_settings eos is not 'nonlinear'" in str(error)


def test_the_guard_follows_the_schema_not_the_values():
    """A 0.1.3 schema knows nothing of the 0.2.0 value stops, nor 0.2.0 of 0.1.3's."""
    _no_warnings({"eos_settings": {"eos": "linear"}}, V0_1_3)
    _no_warnings(_on(("cdr_tracer_output_settings", "do_cdr_tracer_output")), V0_2_0)


# ---- 0.3.1: 0.2.0's guard and the spline stops of the 0.18.0 namelist ----

SPLINE_BLOCKS = ["active_vertical", "passive_vertical"]


def _stops_v0_3_1(settings):
    """The error ``check_gpu_features`` raises for ``settings`` on 0.3.1."""
    with pytest.raises(NamelistConsistencyError) as raised:
        check_gpu_features(settings, V0_3_1)
    return raised.value


def test_the_guard_is_selected_by_the_release_the_schema_reads():
    assert _gpu_guard(V0_1_3).source == "feature_guard"
    # roms-marbl-gpu 0.3.0 reads the 0.17.0 namelist (RomsGpuNamelistV0_2_0)
    assert _gpu_guard(V0_2_0).value_stops == _GPU_VALUE_STOPS_V0_2_0
    assert _gpu_guard(V0_3_1).value_stops == _GPU_VALUE_STOPS_V0_3_1
    assert _gpu_guard(V0_3_1).stop_switches == _gpu_guard(V0_2_0).stop_switches
    assert _GPU_VALUE_STOPS_V0_3_1[: len(_GPU_VALUE_STOPS_V0_2_0)] == (
        _GPU_VALUE_STOPS_V0_2_0
    )
    assert len(_GPU_VALUE_STOPS_V0_3_1) == len(_GPU_VALUE_STOPS_V0_2_0) + 3


@pytest.mark.parametrize("key", SPLINE_BLOCKS)
def test_a_spline_vertical_scheme_stops_on_0_3_1(key):
    error = _stops_v0_3_1({"tracer_advection_settings": {key: "spline"}})
    assert (
        f"&tracer_advection_settings {key} = 'spline': parabolic splines are UCLA"
        in (str(error))
    )
    assert (error.rule, error.section, error.keys) == (
        "gpu_features",
        "tracer_advection_settings",
        (key,),
    )


def test_both_blocks_on_spline_are_listed_in_one_error():
    error = _stops_v0_3_1(
        {"tracer_advection_settings": dict.fromkeys(SPLINE_BLOCKS, "spline")}
    )
    assert all(f"{key} = 'spline'" in str(error) for key in SPLINE_BLOCKS)


@pytest.mark.parametrize("key", SPLINE_BLOCKS)
@pytest.mark.parametrize("scheme", ["default", "u3", "c4"])
def test_the_other_vertical_schemes_pass_on_0_3_1(key, scheme):
    _no_warnings({"tracer_advection_settings": {key: scheme}}, V0_3_1)


@pytest.mark.parametrize("key", SPLINE_BLOCKS)
def test_a_spline_vertical_scheme_is_not_a_stop_of_0_2_0(key):
    """0.2.0 and 0.3.0 do not read the group (their schema has none), so no such stop."""
    _no_warnings({"tracer_advection_settings": {key: "spline"}}, V0_2_0)


def test_live_0_18_0_namelists_pass_on_0_3_1_but_for_a_spline_scheme():
    """The GPU reads ``lmd_vsmooth`` from 0.3.1, either value."""
    gpu = V0_3_1.read(FIXTURES / "gpu_namelist_template_0_3_1.nml")
    _no_warnings(gpu, V0_3_1)
    cpu = RomsNamelistV0_18_0.read(FIXTURES / "example_namelist_v0_18_0.nml")
    cpu.vertical_mixing_settings.lmd_vsmooth = False
    _no_warnings(cpu, V0_3_1)
    cpu.tracer_advection_settings.passive_vertical = "spline"
    assert "passive_vertical = 'spline'" in str(_stops_v0_3_1(cpu))


def _mpdata_settings(
    scheme="mpdata", passive=0, bgc=0, oae=0, dor=0
) -> dict[str, dict[str, object]]:
    return {
        "tracer_advection_settings": {"passive_horizontal": scheme},
        "param_settings": {
            "nt_passive": passive,
            "nt_bgc": bgc,
            "nt_cdr_oae": oae,
            "nt_cdr_dor": dor,
        },
    }


@pytest.mark.parametrize(
    "counts",
    [
        {"passive": 128},
        {"passive": 96, "bgc": 32},
        {"passive": 100, "bgc": 20, "oae": 2, "dor": 4},  # 100 + 20 + 4 + 4 = 128
    ],
)
def test_mpdata_runs_on_128_passive_tracers(counts):
    _no_warnings(_mpdata_settings(**counts), V0_3_1)


@pytest.mark.parametrize(
    "counts",
    [
        {"passive": 129},
        {"passive": 97, "bgc": 32},
        {"bgc": 32, "oae": 48, "dor": 1},  # 32 + 96 + 1 = 129
        {"passive": 100, "bgc": 20, "oae": 2, "dor": 5},  # 129
    ],
)
def test_mpdata_stops_on_more_than_128_passive_tracers(counts):
    error = _stops_v0_3_1(_mpdata_settings(**counts))
    assert "passive_horizontal = 'mpdata': MPDATA runs at most 128 passive" in str(
        error
    )
    assert (error.section, error.keys) == (
        "tracer_advection_settings",
        ("passive_horizontal",),
    )


@pytest.mark.parametrize("scheme", ["u3", "hsimt"])
def test_other_horizontal_schemes_have_no_tracer_limit(scheme):
    _no_warnings(_mpdata_settings(scheme, passive=300), V0_3_1)


def test_the_mpdata_limit_needs_every_count():
    """A partial mapping without a count does not fire (the composed namelist is
    checked again before launch).
    """
    settings = _mpdata_settings(passive=300)
    del settings["param_settings"]["nt_cdr_dor"]
    _no_warnings(settings, V0_3_1)


def test_the_mpdata_limit_is_no_stop_of_0_2_0():
    _no_warnings(_mpdata_settings(passive=300), V0_2_0)


def test_the_0_3_1_guard_keeps_every_0_2_0_value_stop():
    error = _stops_v0_3_1({"eos_settings": {"eos": "linear"}})
    assert "&eos_settings eos is not 'nonlinear'" in str(error)


# Rule G: (group, key, size, remedy) of the arrays the GPU model declares smaller
# than ucla-roms, restated from upstream (`frcfiles(max_frc)`, `max_frc = 64`,
# src/host/frc_io.F90:29 at v0.1.3-beta, :31 at 0.2.0).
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
