"""
Tests for ``cstar.applications.forge.settings.write_roms_namelist`` (the ``namelist.nml``
writer) and its MARBL string-list helper / bounds guard.

These exercise the heart of the namelist refactor end-to-end: a populated flat
run-time settings dict is written to ``namelist.nml`` and read back with
``f90nml`` to assert the key renames, per-tracer array expansion, forcing-file
assembly, MARBL string-array emission, and the array-bounds warning.
"""

import warnings
from pathlib import Path

import f90nml
import pytest
import yaml

import cstar.catalog
from cstar.applications.forge.namelist_model import (
    RunTimeSettings,
    drop_shared_ts_output_keys,
    n_tracers_from_param,
)
from cstar.applications.forge.resolve import load_model_spec_data
from cstar.applications.forge.settings import write_roms_namelist
from cstar.catalog.domain_catalog import default_catalog
from cstar.roms.namelist import (
    MARBL_DIAGNOSTICS_TO_WRITE_MAX,
    MARBL_TRACERS_TO_WRITE_MAX,
    RomsNamelistV0_4_0,
    RomsNamelistV0_7_0,
    RomsNamelistV0_9_0,
    _namelist_str_list,
)

_MODEL_PATH = (
    Path(cstar.catalog.__file__).parent
    / "bundled"
    / "specs"
    / "ModelSpec"
    / "cson_roms-marbl_v0.1.yaml"
)


def _base_settings():
    """A complete flat run-time settings dict: the ModelSpec's model_settings
    (physics/numerics defaults) deep-merged with the bundled 'daily-restarts' OutputSpec's
    output sections, plus the dynamic fields ``generate_inputs()`` /
    ``_init_settings_run_time`` would populate (title/s_coord/grid/initial/
    output_root_name/time_stepping/v_sponge, and a null-placeholder ``forcing``
    dict ready for the ``nml`` fixture to fill in) -- a complete dict ready for
    ``write_roms_namelist``.
    """
    model = load_model_spec_data(_MODEL_PATH)["model"]
    rt = yaml.safe_load(yaml.safe_dump(model["model_settings"]))  # deep copy
    # As the resolver does for the oldest tier, so the dict validates against
    # every tier; tests of ucla-roms >= 0.14.0's averages switches set them.
    output = drop_shared_ts_output_keys(
        default_catalog.output_data("daily-restarts"), RunTimeSettings
    )
    for k, v in output.items():
        if isinstance(v, dict) and isinstance(rt.get(k), dict):
            rt[k].update(v)
        else:
            rt[k] = v
    rt["title"] = {"casename": "test_case"}
    rt["output_root_name"] = {"output_root_name": "/run/out"}
    rt["reference_date_settings"] = {"reference_date": [2000, 1, 1]}
    rt["s_coord"] = {"theta_s": 5.0, "theta_b": 2.0, "tcline": 250.0}
    rt["grid"] = {"grid_file": "/in/grid.nc"}
    rt["initial"] = {"initial_file": "/in/init.nc"}
    rt["time_stepping"] = {"ntimes": 12, "dt": 7200, "ndtfast": 60, "ninfo": 1}
    rt["v_sponge"] = {"v_sponge": 8333.33}
    # param's grid/partitioning dims, tides.ntides, river_frc/cdr_frc, and
    # extract_data are likewise resolver-derived (from Domain/Forcing/a nesting
    # child domain, not a ModelSpec default) -- fill in representative values for
    # this direct-model fixture.
    rt["param"].update({"llm": 512, "mmm": 512, "n": 60, "np_xi": 16, "np_eta": 16})
    rt["tides"]["ntides"] = 15
    rt["extract_data"] = {
        "do_extract": False,
        "extract_file": "sample_edata.nc",
        "nrpf": 24,
        "n_chd": 90,
        "theta_s_chd": 5.0,
        "theta_b_chd": 2.0,
        "hc_chd": 250.0,
        "extract_period": 3600.0,
    }
    rt["river_frc"] = {
        "river_source": False,
        "analytical": False,
        "nriv": 0,
        "rvol_vname": "river_volume",
        "rvol_tname": "river_time",
        "rtrc_vname": "river_tracer",
        "rtrc_tname": "river_time",
    }
    rt["cdr_frc"] = {
        "cdr_source": False,
        "cdr_file": "cdr.nc",
        "ncdr_parm": 1,
        "forcing_depth_profiles": False,
        "forcing_3d": False,
        "forcing_parameterized": True,
        "time_interpolation": False,
        "relocate_to_wet_pts": True,
        "cdr_volume": False,
        "cdrvol_vname": "cdr_volume",
        "cdrvol_tname": "cdr_time",
        "cdrtrc_vname": "cdr_tracer",
        "cdrtrc_tname": "cdr_time",
        "cdrflx_vname": "cdr_trcflx",
        "cdrflx_tname": "cdr_time",
        "cdr_loc_lon": "cdr_lon",
        "cdr_loc_lat": "cdr_lat",
        "cdr_loc_dep": "cdr_dep",
        "cdr_scl_hor": "cdr_hsc",
        "cdr_scl_vrt": "cdr_vsc",
        "nz_chd": 50,
    }
    rt["forcing"] = {
        "surface_forcing_path": None,
        "surface_forcing_bgc_path": None,
        "boundary_forcing_path": None,
        "boundary_forcing_bgc_path": None,
        "tidal_forcing_path": None,
        "river_path": None,
    }
    return rt


def _write_and_read(tmp_path, rt, n_tracers=34):
    write_roms_namelist(settings_run_time=rt, output_dir=tmp_path, n_tracers=n_tracers)
    return f90nml.read(tmp_path / "namelist.nml")


@pytest.fixture
def nml(tmp_path):
    rt = _base_settings()
    rt["forcing"]["surface_forcing_path"] = "/in/surf.nc"
    rt["forcing"]["boundary_forcing_path"] = "/in/bry.nc"
    rt["forcing"]["river_path"] = "/in/river.nc"
    return _write_and_read(tmp_path, rt)


# ---------------------------------------------------------------------------
# Structure
# ---------------------------------------------------------------------------
def test_namelist_file_written(tmp_path):
    rt = _base_settings()
    write_roms_namelist(rt, tmp_path, n_tracers=34)
    assert (tmp_path / "namelist.nml").is_file()


def test_core_groups_present(nml):
    # The ``nml`` fixture writes with the default (legacy, pre-0.5.0) schema --
    # ``pio_settings`` is version-gated to ucla-roms >= 0.6.0 (see
    # test_pio_stride_defaults_when_omitted / test_pio_stride_override_is_written
    # below) and ``cdr_tracer_output_settings``/``cdr_gas_exch_output_settings``
    # to >= 0.7.0 (see the cdr_tracer_gas_exch_output_* tests below); none of the
    # three may appear here.
    for group in (
        "simulation_name_settings",
        "time_stepping",
        "s_coord",
        "param_settings",
        "initial_conditions",
        "forcing_files",
        "bgc_settings",
        "marbl_biogeochemistry_settings",
    ):
        assert group in nml, f"missing &{group}"
    assert "pio_settings" not in nml
    assert "cdr_tracer_output_settings" not in nml
    assert "cdr_gas_exch_output_settings" not in nml


# ---------------------------------------------------------------------------
# Key renames (dict/YAML key -> namelist key)
# ---------------------------------------------------------------------------
def test_key_renames(nml):
    assert nml["s_coord"]["hc"] == 250.0  # tcline -> hc
    assert nml["grid_settings"]["grdname"] == "/in/grid.nc"  # grid_file -> grdname
    assert (
        nml["initial_conditions"]["inifile"] == "/in/init.nc"
    )  # initial_file -> inifile
    assert nml["simulation_name_settings"]["title"] == "test_case"  # casename -> title
    # blk_frc.interp_frc (0) -> interp_bulk_frc (logical False) in merged surf_frc_settings
    assert nml["surf_frc_settings"]["interp_bulk_frc"] is False
    # bgc.interp_frc (0) -> interp_bgc_frc (logical False); wrt_his -> wrt_bgc_his
    assert nml["bgc_settings"]["interp_bgc_frc"] is False
    assert nml["bgc_settings"]["wrt_bgc_his"] is False
    # river_frc.analytical -> river_analytical
    assert nml["river_frc_settings"]["river_analytical"] is False
    # cdr_output.do_cdr_output passes through unrenamed; do_avg -> wrt_cdr_avg
    assert nml["cdr_output_settings"]["do_cdr_output"] is False
    assert nml["cdr_output_settings"]["wrt_cdr_avg"] is True
    # param dims
    assert nml["param_settings"]["np_xi"] == 16
    assert nml["param_settings"]["llm"] == 512


def test_reference_date_round_trips(tmp_path):
    rt = _base_settings()
    rt["reference_date_settings"] = {"reference_date": [2012, 3, 15]}
    nml = _write_and_read(tmp_path, rt)
    assert nml["reference_date_settings"]["reference_date"] == [2012, 3, 15]


def test_code_check_mode_in_stdout_diag_not_diagnostics(tmp_path):
    rt = _base_settings()
    rt["stdout_diag"]["code_check_mode"] = True
    nml = _write_and_read(tmp_path, rt)
    # code_check_mode belongs to &stdout_diag_settings (matches ROMS), and must
    # NOT leak into &diagnostics_settings (ROMS would reject the unknown key).
    assert nml["stdout_diag_settings"]["code_check_mode"] is True
    assert "code_check_mode" not in nml["diagnostics_settings"]


def test_calc_pflx_from_section(nml):
    assert nml["calc_pflx_settings"]["calc_pflx"] is True
    assert nml["calc_pflx_settings"]["pflx_timescale"] == 86400.0


def test_extract_root_name_defaults_when_omitted(nml):
    # ``_base_settings()`` builds ``rt["extract_data"]`` without ``extract_root_name``
    # (representative of a pre-existing settings dict/blueprint) -- the
    # ``ExtractDataCfg`` Pydantic default must still land in the written namelist,
    # since the Fortran declaration has no initializer and requires the key.
    assert nml["extract_data_settings"]["extract_root_name"] == "child"


def test_pio_stride_defaults_when_omitted(tmp_path):
    # &PIO_SETTINGS is version-gated to ucla-roms >= 0.6.0 (RunTimeSettingsV0_6_0).
    # ``_base_settings()`` (built from the cson ModelSpec, which has no
    # ``pio_settings`` key at all -- it predates &PIO_SETTINGS) is representative
    # of a pre-existing settings dict/blueprint pinned forward to 0.6.0 -- the
    # ``PioSettingsCfg`` Pydantic default must still land in the written namelist,
    # since ucla-roms >= 0.6.0 requires the group.
    rt = _base_settings()
    assert "pio_settings" not in rt
    write_roms_namelist(
        settings_run_time=rt, output_dir=tmp_path, n_tracers=34, roms_ref="0.6.0"
    )
    nml = f90nml.read(tmp_path / "namelist.nml")
    assert nml["pio_settings"]["pio_stride"] == 1


def test_pio_stride_override_is_written(tmp_path):
    rt = _base_settings()
    rt["pio_settings"] = {"pio_stride": 4}
    write_roms_namelist(
        settings_run_time=rt, output_dir=tmp_path, n_tracers=34, roms_ref="0.6.0"
    )
    nml = f90nml.read(tmp_path / "namelist.nml")
    assert nml["pio_settings"]["pio_stride"] == 4


def test_pio_stride_none_is_written_as_the_empty_value(tmp_path):
    # ``None`` means "C-Star sets the stride at launch": f90nml writes it as the
    # Fortran empty value, so ucla-roms keeps its own default until then.
    rt = _base_settings()
    rt["pio_settings"] = {"pio_stride": None}
    write_roms_namelist(
        settings_run_time=rt, output_dir=tmp_path, n_tracers=34, roms_ref="0.6.0"
    )
    text = (tmp_path / "namelist.nml").read_text()
    assert "pio_stride = ," in text
    assert f90nml.read(tmp_path / "namelist.nml")["pio_settings"]["pio_stride"] is None


def test_pio_settings_ignored_before_0_6_0(tmp_path):
    # ``RunTimeSettings``/``RunTimeSettingsV0_5_0`` inherit ``_SettingsSection``'s
    # ``extra="ignore"`` (not "forbid") at the top level, same as any other
    # unmodeled key -- a settings dict that carries ``pio_settings`` under a
    # pre-0.6.0 pin is silently dropped, not rejected, and the written namelist
    # has no &pio_settings group (the pre-0.6.0 C-Star namelist schemas reject
    # the group outright, so it must never be emitted for them).
    rt = _base_settings()
    rt["pio_settings"] = {"pio_stride": 1}
    write_roms_namelist(
        settings_run_time=rt, output_dir=tmp_path, n_tracers=34, roms_ref="0.5.0"
    )
    nml = f90nml.read(tmp_path / "namelist.nml")
    assert "pio_settings" not in nml


def test_cdr_lite_gas_exch_output_defaults_when_omitted(tmp_path):
    # &CDR_TRACER_OUTPUT_SETTINGS/&CDR_GAS_EXCH_OUTPUT_SETTINGS are version-gated
    # to ucla-roms >= 0.7.0 (PR #351). Unlike pio_settings (a ModelSpec physics
    # section), these two live in the shared "daily-restarts" OutputSpec that
    # ``_base_settings()`` merges in -- drop them explicitly here to simulate a
    # settings dict/blueprint saved before OutputSpecs grew these sections. The
    # Cfg defaults must still land in the written namelist, since ucla-roms
    # >= 0.7.0 requires both groups.
    rt = _base_settings()
    del rt["cdr_lite_output"]
    del rt["cdr_gas_exch_output"]
    write_roms_namelist(
        settings_run_time=rt, output_dir=tmp_path, n_tracers=34, roms_ref="0.7.0"
    )
    nml = f90nml.read(tmp_path / "namelist.nml")
    assert nml["cdr_tracer_output_settings"]["do_cdr_tracer_output"] is False
    assert nml["cdr_tracer_output_settings"]["nrpf_cdr_trc"] == 4
    assert nml["cdr_gas_exch_output_settings"]["do_cdr_gas_exch_output"] is False
    assert nml["cdr_gas_exch_output_settings"]["nrpf_cdr_gas"] == 4


def test_cdr_lite_gas_exch_output_override_is_written(tmp_path):
    # forge's cdr_lite_output.do_cdr_lite_output serializes to the 0.7/0.8
    # &CDR_TRACER_OUTPUT_SETTINGS names.
    rt = _base_settings()
    rt["cdr_lite_output"]["do_cdr_lite_output"] = True
    rt["cdr_lite_output"]["nrpf"] = 8
    rt["cdr_gas_exch_output"]["do_cdr_gas_exch_output"] = True
    rt["cdr_gas_exch_output"]["nrpf"] = 8
    write_roms_namelist(
        settings_run_time=rt, output_dir=tmp_path, n_tracers=34, roms_ref="0.7.0"
    )
    nml = f90nml.read(tmp_path / "namelist.nml")
    assert nml["cdr_tracer_output_settings"]["do_cdr_tracer_output"] is True
    assert nml["cdr_tracer_output_settings"]["nrpf_cdr_trc"] == 8
    assert nml["cdr_gas_exch_output_settings"]["do_cdr_gas_exch_output"] is True
    assert nml["cdr_gas_exch_output_settings"]["nrpf_cdr_gas"] == 8


def test_cdr_lite_gas_exch_output_ignored_before_0_7_0(tmp_path):
    # RunTimeSettingsV0_6_0 (0.6.0 <= ucla-roms < 0.7.0) has no
    # cdr_lite_output/cdr_gas_exch_output fields -- ``extra="ignore"`` at the
    # top level silently drops them, same as pio_settings pre-0.6.0 (see
    # test_pio_settings_ignored_before_0_6_0 above); the 0.6.x namelist schema
    # (``extra="forbid"``) would otherwise reject the unmodeled groups.
    rt = _base_settings()
    rt["cdr_lite_output"]["do_cdr_lite_output"] = True
    rt["cdr_gas_exch_output"]["do_cdr_gas_exch_output"] = True
    write_roms_namelist(
        settings_run_time=rt, output_dir=tmp_path, n_tracers=34, roms_ref="0.6.1"
    )
    nml = f90nml.read(tmp_path / "namelist.nml")
    assert "cdr_tracer_output_settings" not in nml
    assert "cdr_lite_output_settings" not in nml
    assert "cdr_gas_exch_output_settings" not in nml


def test_cdr_lite_gas_exch_output_round_trip(tmp_path):
    rt = _base_settings()
    rt["cdr_lite_output"]["do_cdr_lite_output"] = True
    rt["cdr_lite_output"]["nrpf"] = 6
    rt["cdr_gas_exch_output"]["do_cdr_gas_exch_output"] = True
    rt["cdr_gas_exch_output"]["nrpf"] = 6
    write_roms_namelist(
        settings_run_time=rt, output_dir=tmp_path, n_tracers=34, roms_ref="0.7.0"
    )
    nml = RomsNamelistV0_7_0.read(tmp_path / "namelist.nml")
    assert nml.cdr_tracer_output_settings.do_cdr_tracer_output is True
    assert nml.cdr_tracer_output_settings.nrpf_cdr_trc == 6
    assert nml.cdr_gas_exch_output_settings.do_cdr_gas_exch_output is True
    assert nml.cdr_gas_exch_output_settings.nrpf_cdr_gas == 6


def test_cdr_lite_sections_written_with_the_0_9_0_names(tmp_path):
    rt = _base_settings()
    rt["cdr_lite"] = {"cdr_online_carbonate_sensitivity": True}
    rt["cdr_lite_output"].update(do_cdr_lite_output=True, nrpf=6, wrt_gas_exchange=True)
    write_roms_namelist(
        settings_run_time=rt, output_dir=tmp_path, n_tracers=34, roms_ref="0.9.0"
    )
    nml = f90nml.read(tmp_path / "namelist.nml")
    assert "cdr_tracer_output_settings" not in nml
    assert nml["cdr_lite_settings"]["cdr_online_carbonate_sensitivity"] is True
    assert nml["cdr_lite_output_settings"]["do_cdr_lite_output"] is True
    assert nml["cdr_lite_output_settings"]["nrpf_cdr_lite"] == 6
    assert nml["cdr_lite_output_settings"]["wrt_gas_exchange"] is True

    back = RomsNamelistV0_9_0.read(tmp_path / "namelist.nml")
    assert back.cdr_lite_output_settings.wrt_gas_exchange is True
    assert back.cdr_lite_settings.cdr_online_carbonate_sensitivity is True


# ---------------------------------------------------------------------------
# Per-tracer array expansion
# ---------------------------------------------------------------------------
def test_per_tracer_arrays_expand_to_n_tracers(tmp_path):
    rt = _base_settings()
    rt["tracer_diff2"]["tnu2_default"] = 1.5
    rt["vertical_mixing"]["akt_default"] = 2.5
    rt["vertical_mixing"]["akv"] = 9.0
    nml = _write_and_read(tmp_path, rt, n_tracers=5)
    assert nml["tracer_diff2"]["tnu2"] == [1.5] * 5
    assert nml["vertical_mixing_settings"]["akt_bak"] == [2.5] * 5
    assert nml["vertical_mixing_settings"]["akv_bak"] == 9.0  # scalar, not expanded


# ---------------------------------------------------------------------------
# Forcing file assembly
# ---------------------------------------------------------------------------
def test_frcfile_canonical_order_non_none(nml):
    # surface, boundary, river set (surface_bgc/boundary_bgc/tidal left None)
    assert nml["forcing_files"]["frcfiles"] == [
        "/in/surf.nc",
        "/in/bry.nc",
        "/in/river.nc",
    ]


def test_frcfile_omitted_when_all_none(tmp_path):
    rt = _base_settings()  # all forcing paths default to null
    nml = _write_and_read(tmp_path, rt)
    assert "frcfiles" not in nml["forcing_files"]


# ---------------------------------------------------------------------------
# MARBL string lists
# ---------------------------------------------------------------------------
def test_marbl_lists_emit_fortran_arrays(tmp_path):
    rt = _base_settings()
    rt["marbl_bgc"]["marbl_tracers_to_write"] = ["DIC", "ALK", "O2"]
    rt["marbl_bgc"]["marbl_diagnostics_to_write"] = ["PH", "FG_CO2"]
    nml = _write_and_read(tmp_path, rt)
    g = nml["marbl_biogeochemistry_settings"]
    assert g["marbl_tracers_to_write"] == ["DIC", "ALK", "O2"]
    assert g["marbl_diagnostics_to_write"] == ["PH", "FG_CO2"]


def test_marbl_empty_list_renders_as_empty_string(tmp_path):
    rt = _base_settings()
    rt["marbl_bgc"]["marbl_tracers_to_write"] = []
    nml = _write_and_read(tmp_path, rt)
    assert nml["marbl_biogeochemistry_settings"]["marbl_tracers_to_write"] == ""


def test_marbl_over_bounds_warns(tmp_path):
    rt = _base_settings()
    rt["marbl_bgc"]["marbl_tracers_to_write"] = [
        f"T{i}" for i in range(MARBL_TRACERS_TO_WRITE_MAX + 1)
    ]
    with pytest.warns(UserWarning, match="marbl_tracers_to_write.*overflow"):
        write_roms_namelist(rt, tmp_path, n_tracers=34)


def test_marbl_within_bounds_does_not_warn(tmp_path):
    rt = _base_settings()
    rt["marbl_bgc"]["marbl_diagnostics_to_write"] = [
        f"D{i}" for i in range(MARBL_DIAGNOSTICS_TO_WRITE_MAX)
    ]
    with warnings.catch_warnings():
        warnings.simplefilter("error", UserWarning)
        write_roms_namelist(rt, tmp_path, n_tracers=34)  # must not raise


# ---------------------------------------------------------------------------
# _namelist_str_list helper (unit)
# ---------------------------------------------------------------------------
def test_str_list_passthrough_list():
    assert _namelist_str_list(["a", "b"]) == ["a", "b"]


def test_str_list_stringifies_elements():
    assert _namelist_str_list([1, 2]) == ["1", "2"]


def test_str_list_empty_and_none_become_empty_string():
    assert _namelist_str_list([]) == ""
    assert _namelist_str_list(None) == ""


def test_str_list_scalar_passthrough():
    assert _namelist_str_list("solo") == "solo"


def test_str_list_warns_over_max_len():
    with pytest.warns(UserWarning, match="overflow"):
        _namelist_str_list(["x"] * 3, max_len=2, name="field_x")


def test_str_list_no_warn_at_max_len(recwarn):
    _namelist_str_list(["x"] * 2, max_len=2, name="field_x")
    assert len(recwarn) == 0


# ---------------------------------------------------------------------------
# roms_ref -- versioned namelist schema selection
# ---------------------------------------------------------------------------
def test_write_roms_namelist_roms050_drops_nrpf_rst_and_renames_particles(tmp_path):
    rt = _base_settings()
    write_roms_namelist(rt, tmp_path, n_tracers=34, roms_ref="0.5.0")
    text = (tmp_path / "namelist.nml").read_text()
    assert "nrpf_rst" not in text
    assert "output_period_particles" in text
    assert "nrpf_particles" in text


def test_write_roms_namelist_none_ref_matches_legacy_ref(tmp_path):
    """``roms_ref=None`` preserves forge's historical (legacy, < 0.4.0) behavior
    -- it must write byte-identical output to an explicit pre-0.4.0 ref.
    """
    rt = _base_settings()
    none_dir = tmp_path / "none_ref"
    legacy_dir = tmp_path / "legacy_ref"
    none_dir.mkdir()
    legacy_dir.mkdir()
    write_roms_namelist(rt, none_dir, n_tracers=34, roms_ref=None)
    write_roms_namelist(rt, legacy_dir, n_tracers=34, roms_ref="0.3.0")
    assert (none_dir / "namelist.nml").read_text() == (
        legacy_dir / "namelist.nml"
    ).read_text()


# ---------------------------------------------------------------------------
# param.nt_cdr_oae / param.nt_cdr_dor -- gated to ucla-roms >= 0.4.0
# ---------------------------------------------------------------------------
def test_write_roms_namelist_pre_0_4_0_has_no_cdr_tracer_text(tmp_path):
    """Below 0.4.0, `&PARAM_SETTINGS` has no `nt_cdr_oae`/`nt_cdr_dor` keys at
    all -- ucla-roms < 0.4.0 aborts on an unknown namelist member.
    """
    rt = _base_settings()
    write_roms_namelist(rt, tmp_path, n_tracers=34, roms_ref="0.3.0")
    text = (tmp_path / "namelist.nml").read_text()
    assert "nt_cdr_oae" not in text
    assert "nt_cdr_dor" not in text


@pytest.mark.parametrize(
    ("roms_ref", "namelist_cls"),
    [("0.4.1", RomsNamelistV0_4_0), ("0.7.0", RomsNamelistV0_7_0)],
)
def test_write_roms_namelist_v0_4_0_and_later_defaults_cdr_tracer_counts(
    tmp_path, roms_ref, namelist_cls
):
    """>= 0.4.0, a settings dict that omits `nt_cdr_oae`/`nt_cdr_dor` (as every
    pre-existing ModelSpec/blueprint does) still writes both keys as `0` (the
    Fortran initializer), and the file reads back through the matching schema.
    """
    rt = _base_settings()
    write_roms_namelist(rt, tmp_path, n_tracers=34, roms_ref=roms_ref)
    nml = f90nml.read(tmp_path / "namelist.nml")
    assert nml["param_settings"]["nt_cdr_oae"] == 0
    assert nml["param_settings"]["nt_cdr_dor"] == 0

    read_back = namelist_cls.read(tmp_path / "namelist.nml")
    assert read_back.param_settings.nt_cdr_oae == 0
    assert read_back.param_settings.nt_cdr_dor == 0


def test_write_roms_namelist_non_zero_cdr_tracer_counts_expand_tracer_arrays(
    tmp_path,
):
    """Non-zero CDR tracer counts round-trip into the written namelist, and
    when `n_tracers` is derived via `n_tracers_from_param` (mirroring what the
    executor does), the per-tracer arrays (`tnu2`/`akt_bak`) grow to match:
    2 (T+S) + ntrc_bio (32) + nt_passive (0) + 2*nt_cdr_oae (2*2) + nt_cdr_dor (1).
    """
    rt = _base_settings()
    rt["param"]["nt_cdr_oae"] = 2
    rt["param"]["nt_cdr_dor"] = 1
    rt["tracer_diff2"]["tnu2_default"] = 1.5
    rt["vertical_mixing"]["akt_default"] = 2.5
    n_tracers = n_tracers_from_param(rt["param"])
    assert n_tracers == 39

    write_roms_namelist(rt, tmp_path, n_tracers=n_tracers, roms_ref="0.7.0")
    nml = f90nml.read(tmp_path / "namelist.nml")
    assert nml["param_settings"]["nt_cdr_oae"] == 2
    assert nml["param_settings"]["nt_cdr_dor"] == 1
    assert nml["tracer_diff2"]["tnu2"] == [1.5] * 39
    assert nml["vertical_mixing_settings"]["akt_bak"] == [2.5] * 39

    read_back = RomsNamelistV0_7_0.read(tmp_path / "namelist.nml")
    assert read_back.param_settings.nt_cdr_oae == 2
    assert read_back.param_settings.nt_cdr_dor == 1
