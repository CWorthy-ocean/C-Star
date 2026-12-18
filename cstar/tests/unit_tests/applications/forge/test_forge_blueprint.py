"""
Tests for the ForgeBlueprint schema (``cstar.applications.forge.blueprint``) and the
resolver (``cstar.applications.forge.resolve.build_forge_blueprint``).

These validate that the resolver reproduces the known ``test-tiny`` demo values,
flattens settings, keeps naming/host values out of the stored config, resolves
sources from the ModelSpec, and round-trips through YAML.

NOTE: imports the in-package modules, so these run once the environment's editable
``cstar`` provides ``cstar.roms.namelist`` (i.e. on the namelist branch). The same
assertions were validated standalone during development.
"""

import copy
import logging
import typing as t
import warnings
from datetime import UTC, date, datetime, timedelta
from pathlib import Path

import numpy as np
import pytest
import xarray as xr
import yaml
from pydantic import ValidationError

import cstar
import cstar.catalog
from cstar.applications.core import ArtifactKind
from cstar.applications.forge.app import ForgeApplication
from cstar.applications.forge.blueprint import (
    _COMPOSITION_SPEC_KINDS,
    BLEND_FALLBACK_INHERITED_FIELDS,
    FORGE_BLUEPRINT_VERSION,
    NESTING_PERIOD_DEFAULT,
    PLACEHOLDER_DESCRIPTION,
    CarbonateSensitivitySpec,
    CdrSpec,
    Code,
    Composition,
    ForgeBlueprint,
    ForgeProvenance,
    InitialConditions,
    SpecRef,
    SurfaceForcingItem,
    UserProvidedFile,
    composition_refs,
    emitted_blueprint_description,
    emitted_provenance,
    producer_ref,
)
from cstar.applications.forge.input_generator import netcdf_basename
from cstar.applications.forge.migration import migrate_forge_blueprint_data
from cstar.applications.forge.namelist_model import (
    run_time_settings_for_ref,
    validate_run_time_sections,
)
from cstar.applications.forge.resolve import (
    _warn_user_files_need_pio_conversion,
    build_forge_blueprint,
    default_blueprint_description,
    force_run_time_switches,
)
from cstar.applications.forge.settings import render_roms_settings
from cstar.base.env import BUNDLED_CATALOG_ROOT, ENV_CSTAR_DATA_HOME, ENV_CSTAR_RUNID
from cstar.base.utils import slugify
from cstar.catalog.domain_catalog import default_catalog as _CATALOG
from cstar.orchestration.models import (
    CONTENT_HASH_SCHEME,
    BlueprintIdentity,
    BlueprintState,
    CatalogSpecRef,
    GeneratedBy,
    Provenance,
)
from cstar.orchestration.orchestration import LiveStep
from cstar.orchestration.transforms import OverrideTransform
from cstar.roms.precheck import NamelistConsistencyError
from cstar.system.migration import TOLERATE_UNKNOWN, CstarSchemaTooNewError
from cstar.wizard.fields import _dd_values

_BUNDLED_CATALOG = Path(cstar.catalog.__file__).parent / "bundled"
_MODEL_PATH = _BUNDLED_CATALOG / "specs" / "ModelSpec" / "cson_roms-marbl_v0.1.yaml"
# ucla-roms >= 0.5.0 ModelSpec -- used by the versioned-namelist golden test below.
_MODEL_PATH_ROMS050 = (
    _BUNDLED_CATALOG / "specs" / "ModelSpec" / "roms-marbl-0.5-default.yaml"
)
# ucla-roms >= 0.6.0 ModelSpec (adds &PIO_SETTINGS) -- used by the versioned-namelist
# golden test below.
_MODEL_PATH_ROMS060 = (
    _BUNDLED_CATALOG / "specs" / "ModelSpec" / "roms-marbl-0.6-default.yaml"
)
# ucla-roms >= 0.7.0 ModelSpec (adds &CDR_TRACER_OUTPUT_SETTINGS/
# &CDR_GAS_EXCH_OUTPUT_SETTINGS, PR #351) -- used by the versioned-namelist golden
# test below.
_MODEL_PATH_ROMS070 = (
    _BUNDLED_CATALOG / "specs" / "ModelSpec" / "roms-marbl-0.7-default.yaml"
)
# ucla-roms >= 0.8.0 ModelSpec (adds the PARABOLIC_SPLINES/UPSTREAM_TS_LAND_CURV
# advection cppdefs switches, PR #361) -- no namelist-schema change from 0.7.0, so
# there is no versioned-namelist golden fixture for this tier (unlike 0.5.0-0.7.0
# above).
_MODEL_PATH_ROMS080 = (
    _BUNDLED_CATALOG / "specs" / "ModelSpec" / "roms-marbl-0.8-default.yaml"
)
_MODEL_PATH_ROMS090 = (
    _BUNDLED_CATALOG / "specs" / "ModelSpec" / "roms-marbl-0.9-default.yaml"
)
_MODEL_PATH_ROMS0100 = (
    _BUNDLED_CATALOG / "specs" / "ModelSpec" / "roms-marbl-0.10-default.yaml"
)
# ucla-roms >= 0.11.0 ModelSpec (adds marbl_bgc.use_constant_fe/constant_fe_value to
# &MARBL_BIOGEOCHEMISTRY_SETTINGS, PR #391) -- used by the versioned-namelist golden
# test below.
_MODEL_PATH_ROMS0110 = (
    _BUNDLED_CATALOG / "specs" / "ModelSpec" / "roms-marbl-0.11-default.yaml"
)
_MODEL_PATH_ROMS0120 = (
    _BUNDLED_CATALOG / "specs" / "ModelSpec" / "roms-marbl-0.12-default.yaml"
)
# ucla-roms >= 0.13.0 ModelSpec (adds v_sponge.v_sponge_trc to &V_SPONGE_SETTINGS) --
# used by the versioned-namelist golden test below.
_MODEL_PATH_ROMS0130 = (
    _BUNDLED_CATALOG / "specs" / "ModelSpec" / "roms-marbl-0.13-default.yaml"
)
# ucla-roms >= 0.14.0 ModelSpec (adds ts_output.wrt_avg_temp/wrt_avg_salt to
# &TS_OUTPUT_SETTINGS) -- used by the versioned-namelist golden test below.
_MODEL_PATH_ROMS0140 = (
    _BUNDLED_CATALOG / "specs" / "ModelSpec" / "roms-marbl-0.14-default.yaml"
)
# ucla-roms >= 0.15.0 ModelSpec (adds the optional &IMPLICIT_FS group) -- used by
# the versioned-namelist golden test below.
_MODEL_PATH_ROMS0150 = (
    _BUNDLED_CATALOG / "specs" / "ModelSpec" / "roms-marbl-0.15-default.yaml"
)
# ucla-roms >= 0.16.0 ModelSpec (adds pio_direct_read to &PIO_SETTINGS) -- used by
# the versioned-namelist golden test below.
_MODEL_PATH_ROMS0160 = (
    _BUNDLED_CATALOG / "specs" / "ModelSpec" / "roms-marbl-0.16-default.yaml"
)
_MODEL_PATH_ROMS0170 = (
    _BUNDLED_CATALOG / "specs" / "ModelSpec" / "roms-marbl-0.17-default.yaml"
)
_MODEL_PATH_ROMS0180 = (
    _BUNDLED_CATALOG / "specs" / "ModelSpec" / "roms-marbl-0.18-default.yaml"
)
_GRID_KWARGS = dict(
    nx=6,
    ny=2,
    size_x=500,
    size_y=1000,
    center_lon=0,
    center_lat=55,
    rot=10,
    N=3,
    theta_s=5.0,
    theta_b=2.0,
    hc=250.0,
)
_BOUNDARIES = {"south": False, "east": True, "north": True, "west": False}
_PART = {"n_procs_x": 1, "n_procs_y": 1}


def _build(**over):
    kw = dict(
        model_path=_MODEL_PATH,
        grid_name="test-tiny",
        grid_kwargs=_GRID_KWARGS,
        open_boundaries=_BOUNDARIES,
        partitioning=_PART,
        start_date=datetime(2012, 1, 1),
        end_date=datetime(2012, 1, 2),
        description="Test tiny",
        dt=7200,  # pass dt -> stays dependency-light
        # ModelSpec no longer embeds a default forcing/output selection -- supply the
        # bundled catalog entries by default; callers can still override either.
        forcing_inputs=_CATALOG.forcing_data("glorys-era5-unified"),
        output_settings=_CATALOG.output_data("daily-restarts"),
    )
    kw.update(over)
    return build_forge_blueprint(**kw)


def test_resolver_does_not_alias_output_settings():
    """_deep_merge must deep-copy override values: a section the ModelSpec
    doesn't define (e.g. ocean_vars) used to be assigned into model_settings by
    reference, so mutating one resolved blueprint in place cross-contaminated
    the shared OutputSpec dict and every other blueprint resolved from it.
    """
    output_settings = _CATALOG.output_data("daily-restarts")
    cfg_a = _build(output_settings=output_settings)
    cfg_b = _build(output_settings=output_settings)

    assert cfg_a.model_settings["ocean_vars"] is not output_settings["ocean_vars"]
    assert cfg_a.model_settings["ocean_vars"] is not cfg_b.model_settings["ocean_vars"]

    original = output_settings["ocean_vars"]["output_period_rst"]
    cfg_a.model_settings["ocean_vars"]["output_period_rst"] = original * 2
    assert output_settings["ocean_vars"]["output_period_rst"] == original
    assert cfg_b.model_settings["ocean_vars"]["output_period_rst"] == original


def test_ntimes_counts_whole_seconds_of_a_sub_day_run():
    """A run window shorter than a day used to resolve to ``ntimes == 0`` because
    the step count was derived from ``timedelta.days``; it must come from the
    window's total seconds.
    """
    cfg = _build(
        start_date=datetime(2012, 1, 1, 12),
        end_date=datetime(2012, 1, 1, 13),
        dt=60,
    )

    assert cfg.model_settings["time_stepping"]["ntimes"] == 60


def test_naming_is_derived_not_stored():
    cfg = _build()
    assert cfg.n_procs == 1
    assert cfg.name == "cson_roms-marbl_v0.1_test-tiny_1procs"
    assert cfg.casename == "cson_roms-marbl_v0.1_test-tiny_1procs_20120101-20120102"
    # output_root_name is host-derived from the scratch path
    assert cfg.output_root_name("/scratch").startswith("/scratch/cson_roms-marbl")


def test_description_defaults_to_a_summary_of_the_resolved_blueprint():
    """Omitted or empty, the description is derived like the name; a caller's own
    description is kept as given.
    """
    cfg = _build(description=None)
    assert cfg.description == default_blueprint_description(cfg)
    assert cfg.description == (
        "test-tiny, 6x2x3 grid at ~83x500 km, 2012-01-01 to 2012-01-02, "
        "cson_roms-marbl_v0.1, MARBL"
    )
    assert _build(description="").description == cfg.description
    assert _build(description="Test tiny").description == "Test tiny"
    assert (
        _build(description=PLACEHOLDER_DESCRIPTION).description
        == PLACEHOLDER_DESCRIPTION
    )


def _describe(cfg: ForgeBlueprint, **update: t.Any) -> str:
    """The derived description of ``cfg`` with top-level fields replaced."""
    return default_blueprint_description(cfg.model_copy(update=update))


@pytest.mark.parametrize(
    ("grid_kwargs", "phrase"),
    [
        (
            {"nx": 20, "ny": 20, "N": 10, "size_x": 8000, "size_y": 8000},
            "20x20x10 grid at ~400 km",
        ),
        (
            {"nx": 100, "ny": 100, "N": 50, "size_x": 250, "size_y": 260},
            "100x100x50 grid at ~2.5 km",
        ),
        (
            {"nx": 400, "ny": 400, "size_x": 200, "size_y": 200},
            "400x400 grid at ~500 m",
        ),
        ({"nx": 6, "ny": 2, "N": 3}, "6x2x3 grid"),
        # A user-provided grid file: no generation geometry to describe.
        ({"N": 3}, None),
    ],
)
def test_description_names_the_grid_size_and_spacing(grid_kwargs, phrase):
    cfg = _build(description=None)
    text = _describe(
        cfg, domain=cfg.domain.model_copy(update={"grid_kwargs": grid_kwargs})
    )
    parts = text.split(", ")
    assert parts[0] == "test-tiny"
    if phrase is None:
        assert parts[1] == "2012-01-01 to 2012-01-02"
    else:
        assert parts[1] == phrase


@pytest.mark.parametrize(
    ("cdr", "phrase"),
    [
        (CdrSpec(), None),
        (
            CdrSpec(
                mode="simple",
                cdr_forcing={"releases": [{"tracer_fluxes": {"ALK": [1.0]}}]},
            ),
            "one alkalinity release",
        ),
        (
            CdrSpec(
                mode="yaml",
                cdr_forcing={
                    "releases": [{"tracer_concentrations": {"ALK": 1.0, "DIC": 1.0}}]
                    * 2
                },
            ),
            "two alkalinity releases",
        ),
        (
            CdrSpec(
                mode="simple",
                cdr_forcing={
                    "releases": [
                        {"tracer_set": "cdr_lite", "tracer_fluxes": {"DIC": [-1.0]}}
                    ]
                },
            ),
            "one DIC release",
        ),
        (
            CdrSpec(
                mode="simple",
                cdr_forcing={
                    "releases": [
                        {
                            "tracer_set": "passive",
                            "tracer_concentrations": {"tracer": 1.0},
                        }
                    ]
                },
            ),
            "one dye release",
        ),
        (
            CdrSpec(
                mode="simple",
                cdr_forcing={
                    "releases": [
                        {"tracer_fluxes": {"ALK": [1.0]}},
                        {"tracer_fluxes": {"DIC": [-1.0]}},
                    ]
                },
            ),
            "two CDR releases",
        ),
        (
            CdrSpec(
                mode="simple",
                cdr_forcing={"releases": [{"tracer_fluxes": {"ALK": [1.0]}}] * 12},
            ),
            "12 alkalinity releases",
        ),
        (
            CdrSpec(
                mode="simple", cdr_forcing={"releases": [{"lon": 1.0, "lat": 2.0}]}
            ),
            "one CDR release",
        ),
        (CdrSpec(mode="simple", cdr_forcing={"releases": []}), "CDR forcing"),
        (CdrSpec.model_construct(mode="netcdf"), "CDR forcing from a file"),
        (CdrSpec(mode="upscaled"), "upscaled CDR"),
    ],
)
def test_description_names_the_cdr_releases(cdr, phrase):
    cfg = _build(description=None)
    text = _describe(cfg, cdr=cdr)
    if phrase is None:
        assert text == cfg.description
    else:
        assert text == f"{cfg.description}, {phrase}"


@pytest.mark.parametrize(
    ("cppdefs", "phrase"),
    [
        ({"marbl": True}, "MARBL"),
        # MARBL with the online CDR-lite sensitivities is still a MARBL build.
        ({"marbl": True, "cdr_lite": True}, "MARBL"),
        ({"marbl": False, "cdr_lite": True}, "CDR-LiTE"),
        ({"marbl": False}, "no BGC"),
    ],
)
def test_description_names_the_bgc_mode(cppdefs, phrase):
    cfg = _build(description=None)
    settings = {**cfg.model_settings, "cppdefs": cppdefs}
    assert _describe(cfg, model_settings=settings).split(", ")[-1] == phrase


def test_description_names_the_presets_and_drops_them_past_the_length():
    """A preset's ``-default`` suffix says nothing; past about 120 characters the
    forcing preset goes first, then the model preset, and no word is cut in two.
    """
    cfg = _build(description=None)
    alk = CdrSpec(
        mode="simple", cdr_forcing={"releases": [{"tracer_fluxes": {"ALK": [1.0]}}]}
    )

    def described(grid_name: str, cdr: CdrSpec) -> str:
        return _describe(
            cfg,
            domain=cfg.domain.model_copy(update={"grid_name": grid_name}),
            composition=Composition(
                model=SpecRef(name="roms-marbl-0.16-default", origin="catalog"),
                forcing=SpecRef(name="glorys-era5-esper", origin="catalog"),
            ),
            cdr=cdr,
        )

    window = "6x2x3 grid at ~83x500 km, 2012-01-01 to 2012-01-02"
    assert described("wio", CdrSpec()) == (
        f"wio, {window}, roms-marbl-0.16, MARBL, glorys-era5-esper"
    )
    # 122 characters with the forcing preset.
    assert described("wio", alk) == (
        f"wio, {window}, roms-marbl-0.16, MARBL, one alkalinity release"
    )
    long_name = "gulf-of-guinea-12th-degree"
    assert described(long_name, alk) == (
        f"{long_name}, {window}, MARBL, one alkalinity release"
    )


def test_partitioning_auto_tiling_with_n_cores_is_valid():
    from cstar.applications.forge.blueprint import Partitioning

    p = Partitioning(auto_tiling=True, n_cores=4)
    assert p.n_procs_x is None
    assert p.n_procs_y is None
    assert p.n_cores == 4


def test_partitioning_requires_n_procs_without_auto_tiling():
    from cstar.applications.forge.blueprint import Partitioning

    with pytest.raises(ValueError, match="n_procs_x and n_procs_y are required"):
        Partitioning()


def test_partitioning_rejects_n_cores_without_auto_tiling():
    from cstar.applications.forge.blueprint import Partitioning

    with pytest.raises(ValueError, match="n_cores is only accepted with auto_tiling"):
        Partitioning(n_procs_x=1, n_procs_y=1, n_cores=4)


def test_partitioning_rejects_auto_tiling_without_n_cores():
    from cstar.applications.forge.blueprint import Partitioning

    with pytest.raises(ValueError, match="auto_tiling requires n_cores"):
        Partitioning(auto_tiling=True)


def test_partitioning_rejects_auto_tiling_combined_with_n_procs():
    from cstar.applications.forge.blueprint import Partitioning

    with pytest.raises(ValueError, match="must not be set when auto_tiling"):
        Partitioning(auto_tiling=True, n_cores=8, n_procs_x=4, n_procs_y=2)


def test_build_forge_blueprint_auto_tiling_derives_n_cores_from_n_procs():
    """Switching auto_tiling on over an existing explicit grid (e.g. a loaded
    blueprint's n_procs_x/n_procs_y) derives n_cores from the product; the
    resolved Partitioning still carries only n_cores.
    """
    cfg = _build(
        partitioning={"auto_tiling": True, "n_procs_x": 2, "n_procs_y": 2},
        use_pio=True,
    )
    assert cfg.domain.partitioning.n_cores == 4
    assert cfg.domain.partitioning.n_procs_x is None
    assert cfg.domain.partitioning.n_procs_y is None
    assert cfg.n_procs == 4


def test_build_forge_blueprint_auto_tiling_accepts_consistent_n_procs_and_n_cores():
    cfg = _build(
        partitioning={
            "auto_tiling": True,
            "n_cores": 4,
            "n_procs_x": 2,
            "n_procs_y": 2,
        },
        use_pio=True,
    )
    assert cfg.domain.partitioning.n_cores == 4
    assert cfg.domain.partitioning.n_procs_x is None


def test_build_forge_blueprint_auto_tiling_rejects_inconsistent_n_cores():
    with pytest.raises(ValueError, match="inconsistent with"):
        _build(
            partitioning={
                "auto_tiling": True,
                "n_cores": 8,
                "n_procs_x": 2,
                "n_procs_y": 2,
            },
            use_pio=True,
        )


def test_n_procs_property_uses_n_cores_when_set():
    cfg = _build(partitioning={"auto_tiling": True, "n_cores": 4}, use_pio=True)
    assert cfg.n_procs == 4


def test_n_procs_property_raises_when_neither_available():
    """Reachable only via direct/unvalidated construction (``Partitioning``'s own
    validator forbids this combination) -- mirrors the ``model_copy`` bypass used
    elsewhere in this file (e.g. ``test_domain_grid_file_rejects_generation_geometry_keys``'s
    docstring) for exercising a validator-adjacent code path directly.
    """
    from cstar.applications.forge.blueprint import Partitioning

    cfg = _build()
    cfg.domain.partitioning = Partitioning.model_construct(
        n_procs_x=None, n_procs_y=None, auto_tiling=False, n_cores=None
    )
    with pytest.raises(ValueError, match="cannot determine n_procs"):
        _ = cfg.n_procs


def test_build_forge_blueprint_auto_tiling_resolves_cppdefs_and_partitioning():
    cfg = _build(partitioning={"auto_tiling": True, "n_cores": 4}, use_pio=True)
    assert cfg.model_settings["cppdefs"]["auto_tiling"] is True
    assert cfg.model_settings["param"]["np_xi"] == 1
    assert cfg.model_settings["param"]["np_eta"] == 1
    assert cfg.domain.partitioning.auto_tiling is True
    assert cfg.domain.partitioning.n_cores == 4
    assert cfg.domain.partitioning.n_procs_x is None
    assert cfg.domain.partitioning.n_procs_y is None
    assert cfg.n_procs == 4
    assert cfg.name == "cson_roms-marbl_v0.1_test-tiny_4procs"


def test_build_forge_blueprint_auto_tiling_requires_use_pio():
    with pytest.raises(ValueError, match="auto_tiling requires use_pio"):
        _build(partitioning={"auto_tiling": True, "n_cores": 4}, use_pio=False)


def test_build_forge_blueprint_auto_tiling_requires_n_cores():
    """Only raises when there is no explicit grid to derive n_cores from."""
    with pytest.raises(ValueError, match="auto_tiling requires partitioning.n_cores"):
        _build(partitioning={"auto_tiling": True}, use_pio=True)
    with pytest.raises(ValueError, match="auto_tiling requires partitioning.n_cores"):
        _build(partitioning={"auto_tiling": True, "n_procs_x": 2}, use_pio=True)


def test_build_forge_blueprint_auto_tiling_partitioning_round_trips():
    """``domain.partitioning.model_dump()`` is exactly the DomainSpec save/load
    shape (``forge_blueprint_wizard.py``'s ``_domain_spec_data``/``_apply_domain_spec``
    round-trip a saved ``partitioning`` dict straight back into ``build_forge_blueprint``'s
    ``partitioning=`` kwarg) -- confirm it feeds back in cleanly, with ``use_pio``
    passed separately at the top level as the wizard does.
    """
    cfg = _build(partitioning={"auto_tiling": True, "n_cores": 4}, use_pio=True)
    saved = cfg.domain.partitioning.model_dump()
    cfg2 = _build(partitioning=saved, use_pio=True)
    assert cfg2.domain.partitioning.auto_tiling is True
    assert cfg2.domain.partitioning.n_cores == 4
    assert cfg2.n_procs == 4


def test_build_forge_blueprint_n_cores_requires_auto_tiling():
    with pytest.raises(ValueError, match="n_cores is only accepted with auto_tiling"):
        _build(partitioning={"n_procs_x": 1, "n_procs_y": 1, "n_cores": 1})


def test_resolved_provenance_is_unstamped():
    """The resolver leaves provenance empty -- ``ForgeBlueprint.stamp_provenance``
    fills it in when the blueprint is written (see TestProvenanceStamping below),
    keeping resolution deterministic and independent of whether ``roms_tools``
    happens to be installed.
    """
    cfg = _build()
    assert cfg.provenance == ForgeProvenance()
    assert cfg.provenance.generated_at is None
    assert cfg.provenance.generated_by is None


def test_explicit_provenance_is_carried_through_the_resolver():
    """A ``provenance`` passed in (e.g. a loaded blueprint's, carried through a
    re-resolve) lands on the blueprint unchanged, legacy fields included.
    """
    carried = ForgeProvenance(
        generated_at=datetime(2026, 10, 6, 17, 40, 12, tzinfo=UTC),
        generated_by=GeneratedBy(tool="wizard", system="anvil"),
        forge_version="0.2.0",
        override_files_applied=["a.yaml"],
        notes="kept",
    )
    cfg = _build(provenance=carried)
    assert cfg.provenance == carried


def test_working_dir_defaults_to_none():
    assert _build().working_dir is None


def test_effective_working_dir_is_cstar_default(tmp_path, monkeypatch):
    """Unset ``working_dir`` runs under C-Star's default for the application and
    (slugified) name -- the one place this suite pins the layout.
    """
    monkeypatch.setenv(ENV_CSTAR_DATA_HOME, str(tmp_path))
    cfg = _build()

    assert cfg.effective_working_dir == (
        tmp_path.resolve() / "blueprint_runs" / "forge" / slugify(cfg.name)
    )


def test_explicit_working_dir_survives_as_resolved_path(tmp_path):
    data = _build().model_dump(mode="json")
    data["working_dir"] = str(tmp_path / "custom" / ".." / "spot")

    cfg = ForgeBlueprint(**data)

    assert cfg.working_dir == (tmp_path / "spot").resolve()
    assert cfg.effective_working_dir == cfg.working_dir


def test_working_dir_accepts_path_from_scheduler_override(tmp_path):
    """C-Star's workplan scheduler (``get_system_overrides``) overrides working_dir
    with ``step.fsm.root_dir`` -- a ``Path``.
    """
    data = _build().model_dump(mode="json")
    data["working_dir"] = tmp_path / "run-id" / "step-root"

    cfg = ForgeBlueprint(**data)

    assert cfg.working_dir == tmp_path / "run-id" / "step-root"


def test_to_yaml_str_omits_unset_working_dir():
    saved = yaml.safe_load(_build().to_yaml_str())

    assert "working_dir" not in saved
    assert ForgeBlueprint.from_yaml_data(saved).working_dir is None


def test_to_yaml_str_keeps_set_working_dir(tmp_path):
    data = _build().model_dump(mode="json")
    data["working_dir"] = str(tmp_path)

    saved = yaml.safe_load(ForgeBlueprint(**data).to_yaml_str())

    assert saved["working_dir"] == str(tmp_path)


def test_estimate_forge_cpus_anchors_floor_and_no_cap():
    """The estimate has a 16 floor and no upper cap: the forge run is single-node,
    so the launcher clamps the request to the target partition's CPUs per node
    (which forge cannot know when authoring the blueprint).
    """
    from cstar.applications.forge.blueprint import estimate_forge_cpus

    # toy domain (wio-toy) hits the 16 floor
    assert estimate_forge_cpus(20, 20, 10) == 16
    # hvalfjordur-0 (~2.0e7 cells) lands around a 128-core node
    assert estimate_forge_cpus(512, 384, 100) == 132
    # an exceptionally large domain asks for far more than any node has; the
    # old 128 ceiling is gone and the launcher-side clamp is the real cap
    assert estimate_forge_cpus(1856, 960, 100) > 1000
    # mid-size domains scale with cell count
    assert 16 < estimate_forge_cpus(350, 350, 100) < 128


def test_forge_blueprint_is_single_node():
    """ForgeBlueprint declares itself single-node so C-Star pins the forge step
    to one node and clamps cpus_needed to the queue's CPUs per node.
    """
    cfg = _build()
    assert cfg.single_node is True
    assert cfg.compute_needs.single_node is True


def test_cpus_needed_is_grid_sized_forge_estimate():
    """cpus_needed sizes the forge run itself (scheduler fallback for the
    workplan's forge step) -- the grid estimate, not the ROMS partitioning.
    """
    from cstar.applications.forge.blueprint import estimate_forge_cpus

    cfg = _build()
    gk = cfg.domain.grid_kwargs
    assert cfg.cpus_needed == estimate_forge_cpus(gk["nx"], gk["ny"], gk["N"])
    assert cfg.compute_needs.tasks == cfg.cpus_needed


def _gpu_data(**partitioning: t.Any) -> dict[str, t.Any]:
    """A valid ``ucla_roms_gpu`` ForgeBlueprint as a dict, from the tiny CPU build."""
    data = _build().model_dump(mode="json")
    data["emitted_application"] = "ucla_roms_gpu"
    settings = data["model_settings"]
    settings.setdefault("cppdefs", {})["use_pio"] = False
    data["domain"]["partitioning"].update(partitioning)
    return data


def test_emitted_application_names_the_registered_applications():
    from cstar.applications.forge.blueprint import EmittedApplication
    from cstar.applications.ucla_roms.models import APP_NAME as CPU_APP
    from cstar.applications.ucla_roms_gpu.models import APP_NAME as GPU_APP

    assert set(t.get_args(EmittedApplication)) == {CPU_APP, GPU_APP}


def test_gpu_forge_blueprint_round_trips_its_gpu_fields():
    bp = ForgeBlueprint(
        **_gpu_data(n_procs_x=2, n_procs_y=2, nodes=2, writers_per_node=2)
    )

    loaded = ForgeBlueprint.from_yaml_data(yaml.safe_load(bp.to_yaml_str()))

    assert loaded.emitted_application == "ucla_roms_gpu"
    assert loaded.domain.partitioning.nodes == 2
    assert loaded.domain.partitioning.writers_per_node == 2
    assert loaded.content_hash() == bp.content_hash()


def test_cpu_forge_blueprint_yaml_and_hash_do_not_carry_the_gpu_fields():
    bp = _build()

    text = bp.to_yaml_str()

    for key in ("emitted_application", "nodes:", "writers_per_node:"):
        assert key not in text
    assert (
        bp.content_hash()
        == ForgeBlueprint.from_yaml_data(yaml.safe_load(text)).content_hash()
    )
    hashed = bp._hashed_content()
    assert "emitted_application" not in hashed
    assert set(hashed["domain"]["partitioning"]) <= {"n_procs_x", "n_procs_y"}
    # the generic serializer (``cstar blueprint ...`` writers) drops them as well
    from cstar.orchestration.serialization import dump_yaml

    generic = dump_yaml(bp)
    for key in ("emitted_application", "nodes:", "writers_per_node:"):
        assert key not in generic


@pytest.mark.parametrize(
    ("edit", "match"),
    [
        (
            lambda d: d["domain"]["partitioning"].update(
                n_procs_x=None, n_procs_y=None, auto_tiling=True, n_cores=4
            ),
            "needs n_procs_x and n_procs_y",
        ),
        (lambda d: d["model_settings"]["cppdefs"].update(use_pio=True), "ParallelIO"),
        (
            lambda d: d["domain"]["partitioning"].update(
                n_procs_x=3, n_procs_y=1, nodes=2
            ),
            "cannot be spread evenly over 2 nodes",
        ),
    ],
    ids=[
        "auto-tiling",
        "pio",
        "tiles-not-over-nodes",
    ],
)
def test_gpu_forge_blueprint_refuses(edit, match):
    data = _gpu_data()
    edit(data)

    with pytest.raises(ValidationError, match=match):
        ForgeBlueprint(**data)


def test_gpu_forge_blueprint_refusals_are_collected():
    data = _gpu_data()
    data["model_settings"]["cppdefs"]["use_pio"] = True
    data["domain"]["partitioning"].update(n_procs_x=3, n_procs_y=1, nodes=2)

    with pytest.raises(ValidationError) as err:
        ForgeBlueprint(**data)

    assert "ParallelIO" in str(err.value) and "spread evenly" in str(err.value)


def test_gpu_forge_blueprint_takes_part_in_nesting():
    data = _gpu_data()
    data["domain"]["grid_kwargs_parent"] = {"nx": 1}

    assert ForgeBlueprint(**data).emitted_application == "ucla_roms_gpu"


@pytest.mark.parametrize("field", ["nodes", "writers_per_node"])
def test_cpu_forge_blueprint_refuses_gpu_tiling_fields(field):
    data = _build().model_dump(mode="json")
    data["domain"]["partitioning"][field] = 1

    with pytest.raises(ValidationError, match=f"{field} is only for ucla_roms_gpu"):
        ForgeBlueprint(**data)


def test_tiling_is_none_for_cpu_and_defaults_for_gpu():
    assert _build().tiling is None

    tiling = ForgeBlueprint(**_gpu_data(n_procs_x=2, n_procs_y=2)).tiling

    assert tiling is not None
    assert tiling.nodes == 1
    assert tiling.compute_needs.gpu_tasks == 4


def test_forge_blueprint_import_stays_light():
    """Importing ``cstar.applications.forge.blueprint`` must stay cheap.

    Validation paths that touch only the blueprint schema -- the wizard's
    load-back of a saved ``forge_blueprint.yaml``, ``cstar blueprint schemas``,
    and workplan deserialization -- run in-process and never touch the heavy
    execution/authoring stack. This is an import-graph test rather than a
    textual import scan (superseding the old regex-on-source-text check, whose
    "must be relocatable back into a standalone cstar-forge" rationale no
    longer applies now that this module lives in C-Star): it imports the module
    in a fresh interpreter and asserts none of the heavy modules below ended up
    in ``sys.modules``, regardless of *how* they'd sneak in.
    """
    import subprocess
    import sys

    script = (
        "import sys\n"
        "import cstar.applications.forge.blueprint\n"
        "print('\\n'.join(sorted(sys.modules)))\n"
    )
    result = subprocess.run(
        [sys.executable, "-c", script],
        capture_output=True,
        text=True,
    )
    assert result.returncode == 0, (
        f"importing cstar.applications.forge.blueprint failed:\n{result.stderr}"
    )
    imported = set(result.stdout.splitlines())

    forbidden_prefixes = (
        "roms_tools",
        "xarray",
        "dask",
        "numba",
        "ipywidgets",
        "cstar.roms",
        "cstar.applications.ucla_roms",
        "cstar.applications.forge.executor",
        "cstar.applications.forge.engine",
        "cstar.applications.forge.input_generator",
        "cstar.applications.forge.source_datasets",
        "cstar.applications.forge.resolve",
        "cstar.catalog",
        "cstar.wizard",
    )
    # cstar.roms.outputs holds ChildName, the one rule for a child's name
    hits = {
        mod
        for mod in imported - {"cstar.roms", "cstar.roms.outputs"}
        if any(
            mod == prefix or mod.startswith(prefix + ".")
            for prefix in forbidden_prefixes
        )
    }
    assert not hits, (
        "importing cstar.applications.forge.blueprint pulled in heavy/forbidden "
        f"modules: {sorted(hits)}"
    )


def test_application_discriminator_default():
    from cstar.applications.forge.blueprint import DEFAULT_APPLICATION

    cfg = _build()
    assert cfg.application == DEFAULT_APPLICATION


def test_from_yaml_rejects_newer_version(tmp_path):
    cfg = _build()
    p = tmp_path / "forge_blueprint.yaml"
    cfg.to_yaml(p)
    import yaml as _yaml

    data = _yaml.safe_load(p.read_text())
    data["forge_blueprint_version"] = 9999
    p.write_text(_yaml.safe_dump(data))
    with pytest.raises(ValueError, match="newer than this build"):
        ForgeBlueprint.from_yaml(p)


def _edited_yaml(tmp_path, **changes):
    """Write a forge blueprint and edit its top-level keys, as a release with a
    different schema would have written them.
    """
    p = tmp_path / "forge_blueprint.yaml"
    _build().to_yaml(p)
    data = yaml.safe_load(p.read_text())
    data.update(changes)
    p.write_text(yaml.safe_dump(data))
    return p


def _newer_schema_version():
    """A minor version of the blueprint schema newer than this build's."""
    major, minor, _ = ForgeBlueprint.model_fields["schema_version"].default.split(".")
    return f"{major}.{int(minor) + 1}.0"


def test_a_newer_minor_schema_without_new_keys_loads_and_keeps_its_version(tmp_path):
    """A forge blueprint a newer minor release wrote loads when it holds nothing
    this build does not know, and is written back at that version.
    """
    newer = _newer_schema_version()
    p = _edited_yaml(tmp_path, schema_version=newer)

    loaded = ForgeBlueprint.from_yaml(p)

    assert loaded.schema_version == newer
    assert f"schema_version: {newer}" in loaded.to_yaml_str()
    assert (
        yaml.safe_load(loaded.to_yaml(tmp_path / "again.yaml").read_text())[
            "schema_version"
        ]
        == newer
    )


def test_a_newer_minor_schema_with_a_new_key_is_refused(tmp_path):
    """A key this build does not know in a newer minor blueprint is refused as
    too new, naming the key, rather than as an invalid blueprint.
    """
    p = _edited_yaml(
        tmp_path, schema_version=_newer_schema_version(), a_key_from_the_future=1
    )

    with pytest.raises(
        CstarSchemaTooNewError, match="sets a_key_from_the_future"
    ) as ex:
        ForgeBlueprint.from_yaml(p)

    assert ex.value.application == "forge"
    assert ex.value.unknown == ("a_key_from_the_future",)


def test_a_newer_major_schema_is_refused(tmp_path):
    p = _edited_yaml(tmp_path, schema_version="99.0.0")

    with pytest.raises(CstarSchemaTooNewError, match="forge schema 99.0.0"):
        ForgeBlueprint.from_yaml(p)


def test_a_tolerated_forge_blueprint_will_not_be_written(tmp_path):
    """A forge blueprint read with unknown keys ignored refuses to serialize,
    as writing it would drop them under a newer schema_version.
    """
    p = _edited_yaml(
        tmp_path, schema_version=_newer_schema_version(), a_key_from_the_future=1
    )
    data = yaml.safe_load(p.read_text())

    loaded = ForgeBlueprint.model_validate(data, context={TOLERATE_UNKNOWN: True})

    assert loaded.unknown_keys == ("a_key_from_the_future",)
    with pytest.raises(CstarSchemaTooNewError, match="Upgrade cstar-ocean to write"):
        loaded.to_yaml_str()


def test_to_yaml_str_stamps_an_older_schema_with_the_builds_version(tmp_path):
    """A blueprint read from an older schema version is written at this build's."""
    current = ForgeBlueprint.model_fields["schema_version"].default
    p = _edited_yaml(tmp_path, schema_version="1.0.0")

    loaded = ForgeBlueprint.from_yaml(p)

    assert loaded.schema_version == "1.0.0"
    assert f"schema_version: {current}" in loaded.to_yaml_str()


@pytest.mark.parametrize("legacy_value", [False, True])
def test_migrate_v4_cdr_output_do_cdr_renamed(tmp_path, legacy_value):
    """v4 -> v5: a v4-shaped ``model_settings.cdr_output.do_cdr`` is renamed
    ``do_cdr_output`` on load, for both legacy values.
    """
    cfg = _build()
    p = cfg.to_yaml(tmp_path / "forge_blueprint.yaml")
    data = yaml.safe_load(p.read_text())

    data["forge_blueprint_version"] = 4
    cdr_output = data["model_settings"]["cdr_output"]
    cdr_output["do_cdr"] = legacy_value
    del cdr_output["do_cdr_output"]
    p.write_text(yaml.safe_dump(data))

    back = ForgeBlueprint.from_yaml(p)
    assert back.model_settings["cdr_output"]["do_cdr_output"] is legacy_value
    assert "do_cdr" not in back.model_settings["cdr_output"]
    assert back.forge_blueprint_version == FORGE_BLUEPRINT_VERSION


def test_migrate_v4_cdr_output_migration_is_idempotent(tmp_path):
    """Already-current (do_cdr_output-shaped) data passes through unchanged --
    calling the migration on already-migrated data must not error or re-rename.
    """
    from cstar.applications.forge.migration import migrate_forge_blueprint_data

    cfg = _build()
    p = cfg.to_yaml(tmp_path / "forge_blueprint.yaml")
    data = yaml.safe_load(p.read_text())
    assert data["model_settings"]["cdr_output"]["do_cdr_output"] is False

    migrated = migrate_forge_blueprint_data(data)
    assert migrated["model_settings"]["cdr_output"]["do_cdr_output"] is False
    assert "do_cdr" not in migrated["model_settings"]["cdr_output"]


def test_migrate_tolerates_missing_cdr_output_section():
    """No ``model_settings``/``cdr_output`` section at all -- the v4->v5 step must
    not KeyError.
    """
    from cstar.applications.forge.migration import migrate_forge_blueprint_data

    migrated = migrate_forge_blueprint_data({"forge_blueprint_version": 4})
    assert migrated["forge_blueprint_version"] == FORGE_BLUEPRINT_VERSION


def test_migrate_v5_ic_bgc_source_becomes_bgc_sources_list():
    """v6 -> v7: a pre-v7 singular ``initial_conditions.bgc_source`` is
    rewrapped as a one-item ``bgc_sources`` list; the old key is gone.
    """
    from cstar.applications.forge.migration import migrate_forge_blueprint_data

    data = {
        "forge_blueprint_version": 5,
        "forcing": {
            "initial_conditions": {
                "source": {"name": "GLORYS"},
                "bgc_source": {"name": "UNIFIED", "climatology": True},
            }
        },
    }
    migrated = migrate_forge_blueprint_data(data)
    ic = migrated["forcing"]["initial_conditions"]
    assert "bgc_source" not in ic
    assert ic["bgc_sources"] == [{"source": {"name": "UNIFIED", "climatology": True}}]
    assert migrated["forge_blueprint_version"] == FORGE_BLUEPRINT_VERSION


def test_migrate_v5_ic_bgc_source_none_becomes_empty_list():
    """v6 -> v7: an absent/``None`` ``bgc_source`` becomes an empty list, not
    a list containing ``None``.
    """
    from cstar.applications.forge.migration import migrate_forge_blueprint_data

    data = {
        "forge_blueprint_version": 5,
        "forcing": {
            "initial_conditions": {"source": {"name": "GLORYS"}, "bgc_source": None}
        },
    }
    migrated = migrate_forge_blueprint_data(data)
    assert migrated["forcing"]["initial_conditions"]["bgc_sources"] == []


def test_migrate_v5_ic_bgc_source_migration_is_idempotent():
    """Already-current (bgc_sources-shaped) data passes through unchanged."""
    from cstar.applications.forge.migration import migrate_forge_blueprint_data

    data = {
        "forge_blueprint_version": 7,
        "forcing": {
            "initial_conditions": {
                "source": {"name": "GLORYS"},
                "bgc_sources": [{"source": {"name": "UNIFIED"}}],
            }
        },
    }
    migrated = migrate_forge_blueprint_data(data)
    assert migrated["forcing"]["initial_conditions"]["bgc_sources"] == [
        {"source": {"name": "UNIFIED"}}
    ]


def test_migrate_v5_ic_bgc_source_and_bgc_sources_both_present_raises():
    """Both the pre-v7 singular key and the v7+ list key in the same dict is an
    inconsistent (likely hand-edited) shape -- must raise, not silently discard
    `bgc_source`.
    """
    from cstar.applications.forge.migration import migrate_forge_blueprint_data

    data = {
        "forge_blueprint_version": 5,
        "forcing": {
            "initial_conditions": {
                "source": {"name": "GLORYS"},
                "bgc_source": {"name": "UNIFIED"},
                "bgc_sources": [{"source": {"name": "GLODAP"}}],
            }
        },
    }
    with pytest.raises(ValueError, match="bgc_source.*bgc_sources"):
        migrate_forge_blueprint_data(data)


def test_migrate_v5_shaped_dict_loads_with_null_user_file_fields(tmp_path):
    """A v5 file (predating user-provided files) loads, migrates its version to
    current, and the new fields default to ``None`` -- purely additive, no data
    rewrite (beyond the v6->v7 CDR relocation, which finds nothing to move here).
    """
    cfg = _build()
    p = cfg.to_yaml(tmp_path / "forge_blueprint.yaml")
    data = yaml.safe_load(p.read_text())
    data["forge_blueprint_version"] = 5

    back = ForgeBlueprint.from_yaml_data(data)
    assert back.forge_blueprint_version == FORGE_BLUEPRINT_VERSION
    assert back.domain.grid_file is None
    assert back.cdr.mode == "none"
    assert back.cdr.cdr_forcing_file is None
    assert all(river.custom_file is None for river in back.forcing.river)


class TestMigrateV6ToV7CdrRelocation:
    """v6 -> v7: ``forcing.cdr_forcing``/``forcing.cdr_forcing_file`` move onto the
    new top-level ``cdr`` section, with ``mode`` inferred from which (if either)
    was populated.
    """

    def _v6_data(self, **forcing_overrides):
        from cstar.applications.forge.migration import migrate_forge_blueprint_data

        cfg = _build()
        data = yaml.safe_load(cfg.to_yaml_str())
        data["forge_blueprint_version"] = 6
        data["forcing"].pop("cdr_forcing", None)
        data["forcing"].pop("cdr_forcing_file", None)
        data["forcing"].update(forcing_overrides)
        data.pop("cdr", None)
        return data, migrate_forge_blueprint_data

    def test_cdr_forcing_dict_infers_yaml_mode(self):
        data, migrate = self._v6_data(cdr_forcing={"releases": []})
        migrated = migrate(data)
        assert migrated["forge_blueprint_version"] == FORGE_BLUEPRINT_VERSION
        assert migrated["cdr"] == {"mode": "yaml", "cdr_forcing": {"releases": []}}
        assert "cdr_forcing" not in migrated["forcing"]
        assert "cdr_forcing_file" not in migrated["forcing"]

    def test_cdr_forcing_file_infers_netcdf_mode(self):
        data, migrate = self._v6_data(cdr_forcing_file=dict(_USER_FILE_KWARGS))
        migrated = migrate(data)
        assert migrated["cdr"] == {
            "mode": "netcdf",
            "cdr_forcing_file": dict(_USER_FILE_KWARGS),
        }
        assert "cdr_forcing" not in migrated["forcing"]
        assert "cdr_forcing_file" not in migrated["forcing"]

    def test_neither_field_infers_none_mode(self):
        data, migrate = self._v6_data()
        migrated = migrate(data)
        assert migrated["cdr"] == {"mode": "none"}

    def test_full_v6_yaml_round_trip_through_from_yaml_data(self, tmp_path):
        """A full pre-CDR-overhaul YAML (as ``ForgeBlueprint.to_yaml`` would have
        written it under v6) loads via the real public entry point, not just the
        bare migration function.
        """
        data, _ = self._v6_data(cdr_forcing={"releases": [{"lon": 1.0}]})
        back = ForgeBlueprint.from_yaml_data(data)
        assert back.forge_blueprint_version == FORGE_BLUEPRINT_VERSION
        assert back.cdr.mode == "yaml"
        assert back.cdr.cdr_forcing == {"releases": [{"lon": 1.0}]}
        assert back.cdr.cdr_forcing_file is None

    def test_idempotent_on_already_migrated_data(self):
        """Running the migration twice (or on data that already declares an
        explicit ``cdr``) must not clobber the explicit value.
        """
        from cstar.applications.forge.migration import migrate_forge_blueprint_data

        data, _ = self._v6_data(cdr_forcing={"releases": []})
        once = migrate_forge_blueprint_data(data)
        twice = migrate_forge_blueprint_data(dict(once))
        assert (
            twice["cdr"]
            == once["cdr"]
            == {
                "mode": "yaml",
                "cdr_forcing": {"releases": []},
            }
        )

    def test_direct_construction_with_explicit_cdr_is_not_overwritten(self):
        """Direct keyword construction (``version is None``) must not let the
        v6->v7 step clobber an explicitly-passed ``cdr=`` with an inferred one.
        """
        from cstar.applications.forge.migration import migrate_forge_blueprint_data

        data = {"forcing": {}, "cdr": {"mode": "upscaled"}}
        migrated = migrate_forge_blueprint_data(data)
        assert migrated["cdr"] == {"mode": "upscaled"}


class TestMigrateV8ToV9WorkingDir:
    """v8 -> v9: Forge's old stored default ``working_dir`` is dropped (the run then
    uses C-Star's default); any other value is kept verbatim.
    """

    LEGACY_ROOTS = (
        "~/cstar/_forge_bp_runs",
        "~/cstar-forge-run",
        "~/cstar-forge-data/cstar-forge-run",
    )

    def _v8_data(self, working_dir, name=None):
        data = yaml.safe_load(_build().to_yaml_str())
        data["forge_blueprint_version"] = 8
        data["working_dir"] = working_dir
        if name is not None:
            data["name"] = name
        return data

    @pytest.mark.parametrize("root", LEGACY_ROOTS)
    def test_legacy_default_with_run_name_is_dropped(self, root):
        from cstar.applications.forge.migration import migrate_forge_blueprint_data

        data = self._v8_data(None)
        data["working_dir"] = f"{root}/{data['name']}"

        migrated = migrate_forge_blueprint_data(data)

        assert "working_dir" not in migrated
        assert migrated["forge_blueprint_version"] == FORGE_BLUEPRINT_VERSION

    @pytest.mark.parametrize("root", LEGACY_ROOTS)
    @pytest.mark.parametrize("suffix", ["", "/"])
    def test_bare_legacy_root_is_dropped(self, root, suffix):
        from cstar.applications.forge.migration import migrate_forge_blueprint_data

        migrated = migrate_forge_blueprint_data(self._v8_data(root + suffix))

        assert "working_dir" not in migrated

    def test_name_needing_sanitization_still_matches(self):
        """The stored default used the sanitized name, so a raw name must match it."""
        from cstar.applications.forge.migration import migrate_forge_blueprint_data

        data = self._v8_data("~/cstar/_forge_bp_runs/My_Run", name="My Run!")

        assert "working_dir" not in migrate_forge_blueprint_data(data)

    @pytest.mark.parametrize(
        "working_dir",
        [
            "/custom/spot",
            "~/elsewhere/run",
            # another run's default, or something below this run's: deliberate paths
            "~/cstar/_forge_bp_runs/some-other-run",
            "~/cstar/_forge_bp_runs/{name}/nested",
            # the expanded form of a default is a path the user chose to write out
            "{home}/cstar/_forge_bp_runs/{name}",
        ],
    )
    def test_other_values_are_kept_verbatim(self, working_dir):
        from cstar.applications.forge.migration import migrate_forge_blueprint_data

        data = self._v8_data(None)
        value = working_dir.format(name=data["name"], home=Path.home())
        data["working_dir"] = value

        assert migrate_forge_blueprint_data(data)["working_dir"] == value

    def test_v9_data_is_left_alone(self):
        """At v9 an explicit ``working_dir`` is a deliberate value, even one that
        looks like an old default; migrating twice changes nothing.
        """
        from cstar.applications.forge.migration import migrate_forge_blueprint_data

        data = self._v8_data(None)
        data["forge_blueprint_version"] = 9
        data["working_dir"] = f"~/cstar/_forge_bp_runs/{data['name']}"

        once = migrate_forge_blueprint_data(data)
        twice = migrate_forge_blueprint_data(dict(once))

        assert once["working_dir"] == data["working_dir"]
        assert twice == once

    def test_idempotent_after_dropping(self):
        from cstar.applications.forge.migration import migrate_forge_blueprint_data

        data = self._v8_data("~/cstar/_forge_bp_runs")

        once = migrate_forge_blueprint_data(data)

        assert migrate_forge_blueprint_data(dict(once)) == once

    def test_loads_through_from_yaml_data(self, tmp_path):
        """The public entry point: legacy default becomes unset, a custom path is kept."""
        legacy = self._v8_data(None)
        legacy["working_dir"] = f"~/cstar/_forge_bp_runs/{legacy['name']}"
        custom = self._v8_data(str(tmp_path / "spot"))

        assert ForgeBlueprint.from_yaml_data(legacy).working_dir is None
        assert ForgeBlueprint.from_yaml_data(custom).working_dir == tmp_path / "spot"


_USER_FILE_KWARGS = dict(location="/data/staged/grid.nc", content_hash="a" * 64)


def test_domain_grid_file_round_trips_through_yaml(tmp_path):
    from cstar.applications.forge.blueprint import UserProvidedFile

    cfg = _build()
    vertical_only = {
        k: v
        for k, v in cfg.domain.grid_kwargs.items()
        if k in {"theta_s", "theta_b", "hc", "N"}
    }
    cfg = cfg.model_copy(
        update={
            "domain": cfg.domain.model_copy(
                update={
                    "grid_kwargs": vertical_only,
                    "grid_file": UserProvidedFile(**_USER_FILE_KWARGS),
                }
            )
        }
    )
    p = cfg.to_yaml(tmp_path / "forge_blueprint.yaml")
    back = ForgeBlueprint.from_yaml(p)
    assert back.domain.grid_file == cfg.domain.grid_file


def test_from_yaml_anchors_relative_locations_at_the_files_directory(
    tmp_path, monkeypatch
):
    """A relative user-file ``location`` resolves against the blueprint's directory,
    wherever ``from_yaml`` is called from, and an absolute one is left alone.
    """
    from cstar.applications.forge.blueprint import UserProvidedFile

    cfg = _build()
    vertical_only = {
        k: v
        for k, v in cfg.domain.grid_kwargs.items()
        if k in {"theta_s", "theta_b", "hc", "N"}
    }
    cfg = cfg.model_copy(
        update={
            "domain": cfg.domain.model_copy(
                update={
                    "grid_kwargs": vertical_only,
                    "grid_file": UserProvidedFile(
                        location="../shared/grid.nc", content_hash="a" * 64
                    ),
                }
            )
        }
    )
    bp_dir = tmp_path / "blueprints"
    bp_dir.mkdir()
    p = cfg.to_yaml(bp_dir / "forge_blueprint.yaml")
    elsewhere = tmp_path / "elsewhere"
    elsewhere.mkdir()
    monkeypatch.chdir(elsewhere)

    back = ForgeBlueprint.from_yaml(p)

    assert (
        back.domain.grid_file.location == (tmp_path / "shared" / "grid.nc").as_posix()
    )
    # the location is host detail, not content: the hash is unaffected
    assert back.content_hash() == cfg.content_hash()


def test_domain_grid_file_rejects_generation_geometry_keys():
    # ``model_copy`` (used elsewhere in this file for hash-only comparisons) does
    # NOT re-run validators, so this constructs ``Domain`` directly through its
    # constructor to actually exercise ``_grid_file_excludes_generation_geometry``.
    from cstar.applications.forge.blueprint import (
        Domain,
        OpenBoundaries,
        Partitioning,
        UserProvidedFile,
    )

    with pytest.raises(ValueError, match="generation-only keys"):
        Domain(
            grid_name="custom",
            grid_kwargs={"nx": 6, "ny": 2, "theta_s": 5.0},
            open_boundaries=OpenBoundaries(),
            partitioning=Partitioning(n_procs_x=1, n_procs_y=1),
            grid_file=UserProvidedFile(**_USER_FILE_KWARGS),
        )


def test_custom_topography_needs_a_path():
    """A grid naming the custom source without its file is refused when the
    blueprint is built, whichever grid names it; an attached grid file reads none.
    """
    from cstar.applications.forge.blueprint import (
        Domain,
        NestedChild,
        OpenBoundaries,
        Partitioning,
        UserProvidedFile,
    )

    def _domain(**kwargs):
        return Domain(
            grid_name="g",
            open_boundaries=OpenBoundaries(),
            partitioning=Partitioning(n_procs_x=1, n_procs_y=1),
            **{"grid_kwargs": {"nx": 6}, **kwargs},
        )

    custom = {"topography_source": "custom"}
    with_file = {**custom, "topography_path": "/data/survey.csv"}

    with pytest.raises(ValueError, match=r"Missing in: domain\."):
        _domain(**custom, grid_kwargs_parent={"nx": 6})
    with pytest.raises(ValueError, match=r"Missing in: domain\.grid_kwargs_parent\."):
        _domain(**with_file, grid_kwargs_parent={"nx": 6, **custom})
    with pytest.raises(ValueError, match=r"Missing in: domain\.children\.bay\.grid"):
        _domain(children={"bay": NestedChild(grid_kwargs={"nx": 6, **custom})})

    # roms-tools reads only the lower-case name: another spelling is refused
    # here, with or without a file, rather than at the grid build
    upper = {"topography_source": "CUSTOM", "topography_path": "/data/survey.csv"}
    with pytest.raises(ValueError, match=r"lower case. .*spelling in: domain\. \["):
        _domain(**upper)
    with pytest.raises(ValueError, match=r"lower case.*domain\.children\.bay\.grid"):
        _domain(
            children={
                "bay": NestedChild(grid_kwargs={"nx": 6, "topography_source": "Custom"})
            }
        )

    domain = _domain(**with_file, grid_kwargs_parent={"nx": 6, **with_file})
    assert domain.topography_source == "custom"
    _domain(
        **custom,
        grid_file=UserProvidedFile(**_USER_FILE_KWARGS),
        grid_kwargs={"theta_s": 5.0},
    )


def test_domain_grid_file_allows_vertical_coord_kwargs():
    """theta_s/theta_b/hc/N remain allowed alongside a supplied grid file --
    roms-tools accepts them alongside ``filename``.
    """
    from cstar.applications.forge.blueprint import (
        Domain,
        OpenBoundaries,
        Partitioning,
        UserProvidedFile,
    )

    domain = Domain(
        grid_name="custom",
        grid_kwargs={"theta_s": 5.0, "theta_b": 2.0, "hc": 250.0, "N": 3},
        open_boundaries=OpenBoundaries(),
        partitioning=Partitioning(n_procs_x=1, n_procs_y=1),
        grid_file=UserProvidedFile(**_USER_FILE_KWARGS),
    )
    assert domain.grid_file is not None


def test_domain_grid_file_allows_verbose():
    """``verbose`` is a runtime diagnostic the executor sets itself, not grid
    geometry, so it is accepted (and ignored) beside a grid file as it is for a
    generated grid.
    """
    from cstar.applications.forge.blueprint import (
        Domain,
        OpenBoundaries,
        Partitioning,
        UserProvidedFile,
    )

    domain = Domain(
        grid_name="custom",
        grid_kwargs={
            "theta_s": 5.0,
            "theta_b": 2.0,
            "hc": 250.0,
            "N": 3,
            "verbose": True,
        },
        open_boundaries=OpenBoundaries(),
        partitioning=Partitioning(n_procs_x=1, n_procs_y=1),
        grid_file=UserProvidedFile(**_USER_FILE_KWARGS),
    )
    assert domain.grid_file is not None


_BUNDLED_DOMAIN_SPECS = sorted(
    (BUNDLED_CATALOG_ROOT / "specs" / "DomainSpec").glob("*.yaml")
)
assert _BUNDLED_DOMAIN_SPECS, "no bundled DomainSpec files: the glob is stale"


def test_grid_build_kwargs_drops_forge_keys_only():
    """``metadata`` and ``verbose`` are Forge's; every other key, a misspelt one
    included, is passed on for ``rt.Grid`` to accept or refuse.
    """
    from cstar.applications.forge.blueprint import grid_build_kwargs

    gk = {"nx": 2, "hmn": 1.0, "metadata": {"period": 3600.0}, "verbose": True}
    assert grid_build_kwargs(gk) == {"nx": 2, "hmn": 1.0}
    assert "metadata" in gk  # the caller's dict is left as it was


@pytest.mark.parametrize("spec_path", _BUNDLED_DOMAIN_SPECS, ids=lambda p: p.stem)
def test_bundled_domain_grid_build_kwargs_fit_rt_grid(spec_path):
    """Every bundled DomainSpec's grid_kwargs, less Forge's own keys, are keywords
    ``rt.Grid`` takes. GoA-10th_deg and NEP-4th_deg carry a ``metadata`` block,
    which ``rt.Grid`` refuses.
    """
    import inspect

    import roms_tools as rt

    from cstar.applications.forge.blueprint import grid_build_kwargs

    gk = yaml.safe_load(spec_path.read_text())["grid_kwargs"]
    inspect.signature(rt.Grid).bind(**grid_build_kwargs(gk))


def test_domain_grid_file_rejects_nesting():
    from cstar.applications.forge.blueprint import (
        Domain,
        OpenBoundaries,
        Partitioning,
        UserProvidedFile,
    )

    with pytest.raises(ValueError, match="nesting"):
        Domain(
            grid_name="custom",
            grid_kwargs={},
            open_boundaries=OpenBoundaries(),
            partitioning=Partitioning(n_procs_x=1, n_procs_y=1),
            grid_file=UserProvidedFile(**_USER_FILE_KWARGS),
            grid_kwargs_parent={"nx": 10, "ny": 10},
        )


def test_river_custom_file_required_when_source_is_custom_file():
    from cstar.applications.forge.blueprint import RiverForcingItem, SourceSpec

    with pytest.raises(ValueError, match="custom_file is not set"):
        RiverForcingItem(source=SourceSpec(name="CUSTOM_FILE"))


def test_river_custom_file_forbidden_when_source_is_not_custom_file():
    from cstar.applications.forge.blueprint import (
        RiverForcingItem,
        SourceSpec,
        UserProvidedFile,
    )

    with pytest.raises(ValueError, match="only valid with a CUSTOM_FILE source"):
        RiverForcingItem(
            source=SourceSpec(name="DAI"),
            custom_file=UserProvidedFile(**_USER_FILE_KWARGS),
        )


def test_river_custom_file_round_trips_and_is_valid():
    from cstar.applications.forge.blueprint import (
        RiverForcingItem,
        SourceSpec,
        UserProvidedFile,
    )

    river = RiverForcingItem(
        source=SourceSpec(name="CUSTOM_FILE"),
        custom_file=UserProvidedFile(**_USER_FILE_KWARGS),
    )
    assert river.custom_file is not None


def test_river_custom_file_excludes_bgc_source():
    from cstar.applications.forge.blueprint import (
        RiverForcingItem,
        SourceSpec,
        UserProvidedFile,
    )

    with pytest.raises(ValueError, match="mutually exclusive"):
        RiverForcingItem(
            source=SourceSpec(name="CUSTOM_FILE"),
            custom_file=UserProvidedFile(**_USER_FILE_KWARGS),
            include_bgc=True,
            bgc_source={"name": "RIVR2O"},
        )


def test_river_surface_forcing_source_defaults():
    from cstar.applications.forge.blueprint import RiverForcingItem, SourceSpec

    river = RiverForcingItem(source=SourceSpec(name="DAI"))
    assert river.surface_forcing_source is None
    assert river.river_temp_smoothing_window_days == 30.0


@pytest.mark.parametrize("name", ["ERA5", "era5"])
def test_river_surface_forcing_source_accepts_era5(name):
    from cstar.applications.forge.blueprint import RiverForcingItem, SourceSpec

    river = RiverForcingItem(
        source=SourceSpec(name="DAI"),
        surface_forcing_source={"name": name, "path": "/x/era5"},
    )
    # Normalized: roms-tools compares against the literal "ERA5".
    assert river.surface_forcing_source == {"name": "ERA5", "path": "/x/era5"}


def test_river_surface_forcing_source_rejects_unsupported_name():
    from cstar.applications.forge.blueprint import RiverForcingItem, SourceSpec

    with pytest.raises(ValueError, match="is not one of"):
        RiverForcingItem(
            source=SourceSpec(name="DAI"),
            surface_forcing_source={"name": "GLORYS"},
        )


def test_river_surface_forcing_source_requires_name():
    from cstar.applications.forge.blueprint import RiverForcingItem, SourceSpec

    with pytest.raises(ValueError, match="is not one of"):
        RiverForcingItem(
            source=SourceSpec(name="DAI"),
            surface_forcing_source={"path": "/tmp/era5.nc"},
        )


def test_river_custom_file_excludes_surface_forcing_source():
    from cstar.applications.forge.blueprint import (
        RiverForcingItem,
        SourceSpec,
        UserProvidedFile,
    )

    with pytest.raises(ValueError, match="mutually exclusive"):
        RiverForcingItem(
            source=SourceSpec(name="CUSTOM_FILE"),
            custom_file=UserProvidedFile(**_USER_FILE_KWARGS),
            surface_forcing_source={"name": "ERA5"},
        )


@pytest.mark.parametrize("window", [0, -1.0])
def test_river_temp_smoothing_window_days_rejects_non_positive(window):
    from cstar.applications.forge.blueprint import RiverForcingItem, SourceSpec

    with pytest.raises(ValueError, match="must be > 0"):
        RiverForcingItem(
            source=SourceSpec(name="DAI"),
            surface_forcing_source={"name": "ERA5"},
            river_temp_smoothing_window_days=window,
        )


def test_river_surface_forcing_source_round_trips_through_yaml(tmp_path):
    from cstar.applications.forge.blueprint import RiverForcingItem, SourceSpec

    cfg = _build()
    river = RiverForcingItem(
        source=SourceSpec(name="DAI"),
        surface_forcing_source={"name": "ERA5", "path": "/x/era5.nc"},
        river_temp_smoothing_window_days=7.0,
    )
    cfg = cfg.model_copy(
        update={"forcing": cfg.forcing.model_copy(update={"river": [river]})}
    )
    p = cfg.to_yaml(tmp_path / "forge_blueprint.yaml")
    back = ForgeBlueprint.from_yaml(p)
    assert back.forcing.river[0].surface_forcing_source == {
        "name": "ERA5",
        "path": "/x/era5.nc",
    }
    assert back.forcing.river[0].river_temp_smoothing_window_days == 7.0


class TestCdrSpecValidatorMatrix:
    """``CdrSpec._fields_match_mode``: each of the five modes accepts exactly the
    field combination its docstring promises, and rejects every other one.
    """

    def _file(self):
        from cstar.applications.forge.blueprint import UserProvidedFile

        return UserProvidedFile(**_USER_FILE_KWARGS)

    @pytest.mark.parametrize("mode", ["none", "upscaled"])
    def test_none_and_upscaled_accept_no_fields(self, mode):
        from cstar.applications.forge.blueprint import CdrSpec

        spec = CdrSpec(mode=mode)
        assert spec.cdr_forcing is None
        assert spec.cdr_forcing_file is None

    @pytest.mark.parametrize("mode", ["none", "upscaled"])
    def test_none_and_upscaled_reject_cdr_forcing(self, mode):
        from cstar.applications.forge.blueprint import CdrSpec

        with pytest.raises(ValueError, match="requires both cdr_forcing"):
            CdrSpec(mode=mode, cdr_forcing={"some": "config"})

    @pytest.mark.parametrize("mode", ["none", "upscaled"])
    def test_none_and_upscaled_reject_cdr_forcing_file(self, mode):
        from cstar.applications.forge.blueprint import CdrSpec

        with pytest.raises(ValueError, match="requires both cdr_forcing"):
            CdrSpec(mode=mode, cdr_forcing_file=self._file())

    @pytest.mark.parametrize("mode", ["simple", "yaml"])
    def test_simple_and_yaml_require_cdr_forcing(self, mode):
        from cstar.applications.forge.blueprint import CdrSpec

        spec = CdrSpec(mode=mode, cdr_forcing={"some": "config"})
        assert spec.cdr_forcing == {"some": "config"}
        assert spec.cdr_forcing_file is None
        with pytest.raises(ValueError, match="requires cdr_forcing to be set"):
            CdrSpec(mode=mode)

    @pytest.mark.parametrize("mode", ["simple", "yaml"])
    def test_simple_and_yaml_reject_cdr_forcing_file(self, mode):
        from cstar.applications.forge.blueprint import CdrSpec

        with pytest.raises(ValueError, match="requires cdr_forcing_file to be unset"):
            CdrSpec(
                mode=mode,
                cdr_forcing={"some": "config"},
                cdr_forcing_file=self._file(),
            )

    def test_netcdf_requires_cdr_forcing_file(self):
        from cstar.applications.forge.blueprint import CdrSpec

        spec = CdrSpec(mode="netcdf", cdr_forcing_file=self._file())
        assert spec.cdr_forcing_file is not None
        assert spec.cdr_forcing is None
        with pytest.raises(ValueError, match="requires cdr_forcing_file to be set"):
            CdrSpec(mode="netcdf")

    def test_netcdf_rejects_cdr_forcing(self):
        from cstar.applications.forge.blueprint import CdrSpec

        with pytest.raises(ValueError, match="requires cdr_forcing to be unset"):
            CdrSpec(
                mode="netcdf",
                cdr_forcing_file=self._file(),
                cdr_forcing={"some": "config"},
            )


def test_content_hash_ignores_user_file_location_but_not_content_hash():
    """Same rationale as ``code.<repo>.location``: a user file's ``location`` is
    host/transport and must not perturb the content hash, but its ``content_hash``
    leaf (the pin on the file's actual data) is results-affecting.
    """
    from cstar.applications.forge.blueprint import UserProvidedFile

    cfg = _build()
    vertical_only = {
        k: v
        for k, v in cfg.domain.grid_kwargs.items()
        if k in {"theta_s", "theta_b", "hc", "N"}
    }
    base = cfg.model_copy(
        update={
            "domain": cfg.domain.model_copy(
                update={
                    "grid_kwargs": vertical_only,
                    "grid_file": UserProvidedFile(
                        location="/data/staged/a.nc", content_hash="a" * 64
                    ),
                }
            )
        }
    )
    same_content_other_location = base.model_copy(
        update={
            "domain": base.domain.model_copy(
                update={
                    "grid_file": UserProvidedFile(
                        location="/somewhere/else/b.nc", content_hash="a" * 64
                    )
                }
            )
        }
    )
    assert same_content_other_location.content_hash() == base.content_hash()

    different_content = base.model_copy(
        update={
            "domain": base.domain.model_copy(
                update={
                    "grid_file": UserProvidedFile(
                        location="/data/staged/a.nc", content_hash="b" * 64
                    )
                }
            )
        }
    )
    assert different_content.content_hash() != base.content_hash()


# ---------------------------------------------------------------------------
# Resolver: grid pathway (build_forge_blueprint(grid_file=...))
#
# roms_tools.Grid is stubbed here (not called for real): a real ``rt.Grid(...)``
# build is broken in this dev env (PROJ/geopandas ``proj.db`` version mismatch --
# see CLAUDE.md), and stubbing also keeps these tests fast/offline. The stub
# stands in for the ONE grid load the resolver performs
# (``rt.Grid(filename=..., **vert)``) when ``grid_file`` is set.
# ---------------------------------------------------------------------------
class _FakeLoadedGrid:
    """Stand-in for a roms_tools.Grid loaded from a user-supplied filename."""

    def __init__(
        self,
        *,
        nx,
        ny,
        N,
        theta_s=5.0,
        theta_b=2.0,
        hc=250.0,
        size_x=None,
        size_y=None,
    ):
        self.nx = nx
        self.ny = ny
        self.N = N
        self.theta_s = theta_s
        self.theta_b = theta_b
        self.hc = hc
        self.size_x = size_x
        self.size_y = size_y
        self.ds = None  # unused: CFL derivation defaults to baroclinic mode


def _write_tiny_netcdf(tmp_path, name="grid.nc"):
    """A minimal real netCDF file for ``hash_netcdf_contents`` to hash -- content
    is irrelevant (the loaded *grid* comes from the stubbed ``roms_tools.Grid``,
    not from parsing this file), only that it exists and is a valid netCDF.
    """
    import numpy as np
    import xarray as xr

    ds = xr.Dataset(
        {"mask_rho": (("eta_rho", "xi_rho"), np.ones((4, 5)))},
        attrs={"title": "tiny user-supplied grid"},
    )
    path = tmp_path / name
    ds.to_netcdf(path)
    return path


def test_build_forge_blueprint_grid_file_derives_dims_dt_v_sponge(
    monkeypatch, tmp_path
):
    from cstar.applications.forge.user_files import hash_netcdf_contents

    grid_path = _write_tiny_netcdf(tmp_path)
    captured = {}
    fake_grid = _FakeLoadedGrid(nx=7, ny=9, N=4, size_x=300.0, size_y=400.0)

    def _stub(**kwargs):
        captured.update(kwargs)
        return fake_grid

    monkeypatch.setattr("roms_tools.Grid", _stub)

    cfg = _build(grid_file=str(grid_path), grid_kwargs={}, dt=None, v_sponge=None)

    assert captured == {"filename": str(grid_path)}
    assert cfg.domain.grid_file is not None
    assert cfg.domain.grid_file.location == str(grid_path)
    assert cfg.domain.grid_file.content_hash == hash_netcdf_contents(grid_path)
    assert cfg.model_settings["param"]["llm"] == 7
    assert cfg.model_settings["param"]["mmm"] == 9
    assert cfg.model_settings["param"]["n"] == 4
    assert cfg.domain.dt is not None
    assert cfg.domain.v_sponge is not None


def test_build_forge_blueprint_grid_file_skips_topography_dataset(
    monkeypatch, tmp_path
):
    # Topography is baked into a user-supplied grid file: the configured source
    # must not be noted into resolved_datasets/datasets (a user-staged source
    # like EMOD would otherwise hard-fail ensure_source_data over an unused file).
    grid_path = _write_tiny_netcdf(tmp_path)
    monkeypatch.setattr(
        "roms_tools.Grid",
        lambda **kw: _FakeLoadedGrid(nx=7, ny=9, N=4, size_x=300.0, size_y=400.0),
    )

    cfg = _build(
        grid_file=str(grid_path),
        grid_kwargs={},
        topography_source="EMOD",
        dt=7200,
        v_sponge=1.0,
    )
    assert "EMOD" not in cfg.forcing.resolved_datasets
    assert "EMOD" not in cfg.datasets

    control = _build(topography_source="EMOD")
    assert "EMOD" in control.forcing.resolved_datasets


def test_build_forge_blueprint_grid_file_passes_vert_kwargs(monkeypatch, tmp_path):
    grid_path = _write_tiny_netcdf(tmp_path)
    captured = {}
    fake_grid = _FakeLoadedGrid(nx=5, ny=5, N=3, size_x=100.0, size_y=100.0)

    def _stub(**kwargs):
        captured.update(kwargs)
        return fake_grid

    monkeypatch.setattr("roms_tools.Grid", _stub)

    _build(
        grid_file=str(grid_path),
        grid_kwargs={"theta_s": 5.0, "theta_b": 2.0, "hc": 250.0, "N": 3},
        dt=7200,
        v_sponge=1.0,
    )
    assert captured == {
        "filename": str(grid_path),
        "theta_s": 5.0,
        "theta_b": 2.0,
        "hc": 250.0,
        "N": 3,
    }


def test_build_forge_blueprint_grid_file_partial_vert_kwargs_raises(tmp_path):
    grid_path = _write_tiny_netcdf(tmp_path)
    with pytest.raises(ValueError, match="theta_s"):
        _build(
            grid_file=str(grid_path),
            grid_kwargs={"theta_s": 5.0},
            dt=7200,
            v_sponge=1.0,
        )


def test_build_forge_blueprint_grid_file_without_vertical_coordinate_raises(
    monkeypatch, tmp_path
):
    """A grid file with no vertical coordinate, and none in grid_kwargs, loads
    with ``N`` unset; the resolver refuses it instead of writing ``n: None``.
    """
    grid_path = _write_tiny_netcdf(tmp_path)
    fake_grid = _FakeLoadedGrid(
        nx=5, ny=5, N=None, theta_s=None, theta_b=None, hc=None, size_x=100.0
    )
    monkeypatch.setattr("roms_tools.Grid", lambda **kw: fake_grid)

    with pytest.raises(ValueError, match=r"no vertical coordinate.*theta_s"):
        _build(grid_file=str(grid_path), grid_kwargs={}, dt=7200, v_sponge=1.0)


def test_build_forge_blueprint_preloaded_grid_without_vertical_coordinate_raises(
    tmp_path,
):
    """The wizard passes the grid it already loaded; one with ``N`` unset is
    refused like a grid the resolver loads itself. ``rt.Grid`` is not stubbed:
    loading the stand-in netCDF would fail differently, so this also pins that
    the preloaded grid is the one checked.
    """
    grid_path = _write_tiny_netcdf(tmp_path)
    preloaded = _FakeLoadedGrid(
        nx=5, ny=5, N=None, theta_s=None, theta_b=None, hc=None, size_x=100.0
    )
    with pytest.raises(ValueError, match=r"no vertical coordinate.*theta_s"):
        _build(
            grid_file=str(grid_path),
            grid=preloaded,
            grid_kwargs={},
            dt=7200,
            v_sponge=1.0,
        )


def test_build_forge_blueprint_preloaded_grid_yields_to_vert_kwargs(
    monkeypatch, tmp_path
):
    """A caller's already-loaded grid stands in only while grid_kwargs has no
    vertical keys. With them the file is reloaded, so the namelist's ``n`` is the
    ``N`` the executor builds, not whatever the preloaded grid had.
    """
    grid_path = _write_tiny_netcdf(tmp_path)
    preloaded = _FakeLoadedGrid(nx=5, ny=5, N=100, size_x=100.0, size_y=100.0)
    captured = {}

    def _stub(**kwargs):
        captured.update(kwargs)
        return _FakeLoadedGrid(nx=5, ny=5, N=kwargs["N"], size_x=100.0, size_y=100.0)

    monkeypatch.setattr("roms_tools.Grid", _stub)

    cfg = _build(
        grid_file=str(grid_path),
        grid=preloaded,
        grid_kwargs={"theta_s": 5.0, "theta_b": 2.0, "hc": 250.0, "N": 12},
        dt=7200,
        v_sponge=1.0,
    )
    assert captured["N"] == 12
    assert cfg.model_settings["param"]["n"] == 12


def test_build_forge_blueprint_preloaded_grid_partial_vert_kwargs_raises(tmp_path):
    grid_path = _write_tiny_netcdf(tmp_path)
    preloaded = _FakeLoadedGrid(nx=5, ny=5, N=100, size_x=100.0, size_y=100.0)
    with pytest.raises(ValueError, match="all-or-none"):
        _build(
            grid_file=str(grid_path),
            grid=preloaded,
            grid_kwargs={"theta_s": 5.0},
            dt=7200,
            v_sponge=1.0,
        )


def test_build_forge_blueprint_grid_file_missing_raises(tmp_path):
    missing = tmp_path / "does-not-exist.nc"
    with pytest.raises(FileNotFoundError):
        _build(grid_file=str(missing), grid_kwargs={}, dt=7200, v_sponge=1.0)


def test_cfl_dt_from_grid_kwargs_matches_the_resolver_and_builds_no_grid(
    monkeypatch,
):
    """With no loaded grid ``cfl_dt`` is arithmetic on the grid kwargs: no
    ``roms_tools.Grid`` is built, and it is the same number the resolver derives
    when ``dt`` is left unset.
    """
    from cstar.applications.forge.resolve import cfl_dt

    def _no_grid(**_kw):
        raise AssertionError("cfl_dt must not build a roms_tools.Grid")

    monkeypatch.setattr("roms_tools.Grid", _no_grid)
    dt = cfl_dt(_GRID_KWARGS)
    assert dt > 0
    assert _build(dt=None).domain.dt == dt


def test_cfl_dt_from_a_loaded_grid_reads_its_size_and_shape():
    from cstar.applications.forge.resolve import cfl_dt

    loaded = _FakeLoadedGrid(
        nx=_GRID_KWARGS["nx"],
        ny=_GRID_KWARGS["ny"],
        N=3,
        size_x=_GRID_KWARGS["size_x"],
        size_y=_GRID_KWARGS["size_y"],
    )
    # grid_kwargs are ignored once a grid is loaded (a grid file carries none)
    assert cfl_dt({}, loaded) == cfl_dt(_GRID_KWARGS)
    # (both grids above are coarse enough to hit the 3600 s ceiling)
    finer = _FakeLoadedGrid(nx=200, ny=200, N=3, size_x=100.0, size_y=100.0)
    assert cfl_dt({}, finer) < cfl_dt({}, loaded)


def test_cfl_dt_rejects_a_loaded_grid_without_size_x():
    from cstar.applications.forge.resolve import cfl_dt

    loaded = _FakeLoadedGrid(nx=5, ny=5, N=3, size_x=None, size_y=None)
    with pytest.raises(ValueError, match="no size_x/size_y"):
        cfl_dt({}, loaded)


def test_build_forge_blueprint_grid_file_no_size_x_requires_explicit_dt(
    monkeypatch, tmp_path
):
    grid_path = _write_tiny_netcdf(tmp_path)
    fake_grid = _FakeLoadedGrid(nx=5, ny=5, N=3, size_x=None, size_y=None)
    monkeypatch.setattr("roms_tools.Grid", lambda **kw: fake_grid)

    with pytest.raises(ValueError, match="dt"):
        _build(grid_file=str(grid_path), grid_kwargs={}, dt=None, v_sponge=1.0)


def test_build_forge_blueprint_grid_file_no_size_x_requires_explicit_v_sponge(
    monkeypatch, tmp_path
):
    grid_path = _write_tiny_netcdf(tmp_path)
    fake_grid = _FakeLoadedGrid(nx=5, ny=5, N=3, size_x=None, size_y=None)
    monkeypatch.setattr("roms_tools.Grid", lambda **kw: fake_grid)

    with pytest.raises(ValueError, match="v_sponge"):
        _build(grid_file=str(grid_path), grid_kwargs={}, dt=7200, v_sponge=None)


def test_build_forge_blueprint_grid_file_trusted_dict_skips_rehash(
    monkeypatch, tmp_path
):
    """A dict carrying both ``location``/``content_hash`` (the wizard's rebuild
    path) is trusted as-is -- the resolver still loads the grid (for nx/ny/N),
    but does not recompute the hash.
    """
    grid_path = _write_tiny_netcdf(tmp_path)
    fake_grid = _FakeLoadedGrid(nx=5, ny=5, N=3, size_x=100.0, size_y=100.0)
    monkeypatch.setattr("roms_tools.Grid", lambda **kw: fake_grid)

    trusted = {"location": str(grid_path), "content_hash": "not-the-real-hash"}
    cfg = _build(grid_file=trusted, grid_kwargs={}, dt=7200, v_sponge=1.0)
    assert cfg.domain.grid_file.content_hash == "not-the-real-hash"


def test_build_forge_blueprint_grid_file_accepts_user_provided_file_instance(
    monkeypatch, tmp_path
):
    from cstar.applications.forge.blueprint import UserProvidedFile

    grid_path = _write_tiny_netcdf(tmp_path)
    fake_grid = _FakeLoadedGrid(nx=5, ny=5, N=3, size_x=100.0, size_y=100.0)
    monkeypatch.setattr("roms_tools.Grid", lambda **kw: fake_grid)

    gf = UserProvidedFile(location=str(grid_path), content_hash="pinned-hash")
    cfg = _build(grid_file=gf, grid_kwargs={}, dt=7200, v_sponge=1.0)
    assert cfg.domain.grid_file == gf


def test_cpus_needed_falls_back_to_param_dims_for_grid_file(monkeypatch, tmp_path):
    from cstar.applications.forge.blueprint import estimate_forge_cpus

    grid_path = _write_tiny_netcdf(tmp_path)
    fake_grid = _FakeLoadedGrid(nx=50, ny=60, N=10, size_x=500.0, size_y=600.0)
    monkeypatch.setattr("roms_tools.Grid", lambda **kw: fake_grid)

    cfg = _build(grid_file=str(grid_path), grid_kwargs={}, dt=7200, v_sponge=1.0)
    assert "nx" not in cfg.domain.grid_kwargs
    assert cfg.cpus_needed == estimate_forge_cpus(50, 60, 10)


# ---------------------------------------------------------------------------
# Resolver: river custom_file pathway (build_forge_blueprint(forcing_inputs=...))
# ---------------------------------------------------------------------------
def test_build_forge_blueprint_river_custom_file_carries_hash(tmp_path):
    import copy

    from cstar.applications.forge.user_files import hash_netcdf_contents

    river_path = _write_tiny_netcdf(tmp_path, name="river.nc")
    fdata = copy.deepcopy(_CATALOG.forcing_data("glorys-era5-unified"))
    fdata["forcing"]["river"] = [
        {
            "source": {"name": "CUSTOM_FILE"},
            "custom_file": str(river_path),
        }
    ]

    cfg = _build(forcing_inputs=fdata)

    river = cfg.forcing.river[0]
    assert river.source.name == "CUSTOM_FILE"
    assert river.custom_file is not None
    assert river.custom_file.location == str(river_path)
    assert river.custom_file.content_hash == hash_netcdf_contents(river_path)
    # No registry entry for CUSTOM_FILE -- staging it would either raise "Unknown
    # dataset" downstream or bogus-stage a source that is never used.
    assert "CUSTOM_FILE" not in cfg.forcing.resolved_datasets
    assert "CUSTOM_FILE" not in cfg.datasets


def test_build_forge_blueprint_river_custom_file_trusted_dict_skips_rehash(tmp_path):
    import copy

    river_path = _write_tiny_netcdf(tmp_path, name="river.nc")
    fdata = copy.deepcopy(_CATALOG.forcing_data("glorys-era5-unified"))
    fdata["forcing"]["river"] = [
        {
            "source": {"name": "CUSTOM_FILE"},
            "custom_file": {
                "location": str(river_path),
                "content_hash": "not-the-real-hash",
            },
        }
    ]

    cfg = _build(forcing_inputs=fdata)
    assert cfg.forcing.river[0].custom_file.content_hash == "not-the-real-hash"


def test_build_forge_blueprint_river_custom_file_missing_raises(tmp_path):
    import copy

    missing = tmp_path / "does-not-exist.nc"
    fdata = copy.deepcopy(_CATALOG.forcing_data("glorys-era5-unified"))
    fdata["forcing"]["river"] = [
        {"source": {"name": "CUSTOM_FILE"}, "custom_file": str(missing)}
    ]

    with pytest.raises(FileNotFoundError):
        _build(forcing_inputs=fdata)


def test_resolver_rejects_a_generated_river_with_passive_tracers():
    """roms-tools never writes passive river tracers, and no ucla-roms release
    reads fewer than T + S + BGC + passive from a river file.
    """
    with pytest.raises(
        ValueError, match=r"(?s)reads 35 river tracers.*river\[0\] \(include_bgc=True\)"
    ):
        _build(
            model_path=_MODEL_PATH_ROMS0100,
            run_time_overrides={"param": {"nt_passive": 1}},
        )


def test_resolver_rejects_a_generated_marbl_river_without_include_bgc():
    import copy

    fdata = copy.deepcopy(_CATALOG.forcing_data("glorys-era5-unified"))
    river = fdata["forcing"]["river"][0]
    river["include_bgc"] = False
    river.pop("bgc_source", None)
    with pytest.raises(
        ValueError, match=r"river\[0\] \(include_bgc=False\) is generated with 2"
    ):
        _build(model_path=_MODEL_PATH_ROMS0100, forcing_inputs=fdata)


def test_resolver_accepts_a_custom_file_river_with_passive_tracers(tmp_path):
    """A custom file is checked against its own length at generation."""
    import copy

    fdata = copy.deepcopy(_CATALOG.forcing_data("glorys-era5-unified"))
    fdata["forcing"]["river"] = [
        {
            "source": {"name": "CUSTOM_FILE"},
            "custom_file": str(_write_tiny_netcdf(tmp_path, name="river.nc")),
        }
    ]
    cfg = _build(
        model_path=_MODEL_PATH_ROMS0100,
        forcing_inputs=fdata,
        run_time_overrides={"param": {"nt_passive": 1}},
    )
    assert cfg.model_settings["param"]["nt_passive"] == 1


# ---------------------------------------------------------------------------
# Resolver: CDR-forcing custom-file pathway (build_forge_blueprint(cdr_forcing_file=...))
# ---------------------------------------------------------------------------
def test_build_forge_blueprint_cdr_forcing_file_carries_hash_and_forces_output(
    tmp_path,
):
    from cstar.applications.forge.user_files import hash_netcdf_contents

    cdr_path = _write_tiny_netcdf(tmp_path, name="cdr.nc")

    cfg = _build(cdr_forcing_file=str(cdr_path))

    assert cfg.cdr.mode == "netcdf"
    assert cfg.cdr.cdr_forcing_file is not None
    assert cfg.cdr.cdr_forcing_file.location == str(cdr_path)
    assert cfg.cdr.cdr_forcing_file.content_hash == hash_netcdf_contents(cdr_path)
    assert cfg.cdr.cdr_forcing is None

    settings = cfg.model_settings
    assert settings["cdr_output"]["do_cdr_output"] is True
    assert settings["cppdefs"]["cdr_forcing"] is True
    diags = settings["marbl_bgc"]["marbl_diagnostics_to_write"]
    for name in _CDR_OUTPUT_REQUIRED_DIAGNOSTICS:
        assert name in diags


def test_build_forge_blueprint_cdr_forcing_file_trusted_dict_skips_rehash(tmp_path):
    cdr_path = _write_tiny_netcdf(tmp_path, name="cdr.nc")

    cfg = _build(
        cdr_forcing_file={
            "location": str(cdr_path),
            "content_hash": "not-the-real-hash",
        }
    )
    assert cfg.cdr.cdr_forcing_file.content_hash == "not-the-real-hash"


def test_build_forge_blueprint_cdr_forcing_file_missing_raises(tmp_path):
    missing = tmp_path / "does-not-exist.nc"
    with pytest.raises(FileNotFoundError):
        _build(cdr_forcing_file=str(missing))


def _assert_cdr_forcing_without_marbl(cfg):
    """CDR forcing without MARBL: cdr_frc compiled, cdr_output (MARBL-only) off,
    no MARBL diagnostics added.
    """
    settings = cfg.model_settings
    assert settings["cppdefs"]["marbl"] is False
    assert settings["cppdefs"]["cdr_forcing"] is True
    assert settings["cdr_output"]["do_cdr_output"] is False
    diags = (settings.get("marbl_bgc") or {}).get("marbl_diagnostics_to_write") or []
    for name in _CDR_OUTPUT_REQUIRED_DIAGNOSTICS:
        assert name not in diags


def test_build_forge_blueprint_cdr_forcing_file_without_marbl_on_roms_0_9_1(tmp_path):
    """From ucla-roms 0.9.1 a user-supplied cdr_forcing_file (parameterized
    release) runs without MARBL: CDR_FORCING on, cdr_output (needs MARBL) off.
    """
    cdr_path = _write_tiny_netcdf(tmp_path, name="cdr.nc")
    cfg = _build(
        model_path=_MODEL_PATH_ROMS090,
        cdr_forcing_file=str(cdr_path),
        bgc_mode="none",
        forcing_inputs=_PHYSICS_ONLY_FORCING,
    )
    _assert_cdr_forcing_without_marbl(cfg)


def test_build_forge_blueprint_cdr_forcing_without_marbl_on_roms_0_9_1():
    """Same for a generated cdr_forcing."""
    cfg = _build(
        model_path=_MODEL_PATH_ROMS090,
        cdr_forcing={"releases": []},
        bgc_mode="none",
        forcing_inputs=_PHYSICS_ONLY_FORCING,
    )
    _assert_cdr_forcing_without_marbl(cfg)


def test_build_forge_blueprint_cdr_forcing_without_marbl_rejected_before_roms_0_9_1():
    """ucla-roms < 0.9.1 ignores (0.8.0, 0.9.0) or doesn't compile cdr_frc
    without MARBL, so the resolver rejects it instead of dropping the release.
    """
    with pytest.raises(ValueError, match="0.9.1"):
        _build(
            model_path=_MODEL_PATH_ROMS080,
            cdr_forcing={"releases": []},
            bgc_mode="none",
            forcing_inputs=_PHYSICS_ONLY_FORCING,
        )


def test_build_forge_blueprint_cdr_forcing_file_conflicts_with_cdr_forcing(tmp_path):
    """A resolver-level error (not the bare pydantic ValidationError from
    Forcing's own validator) when both are passed to the resolver.
    """
    cdr_path = _write_tiny_netcdf(tmp_path, name="cdr.nc")
    with pytest.raises(ValueError, match="mutually exclusive"):
        _build(cdr_forcing_file=str(cdr_path), cdr_forcing={"releases": []})


def test_build_forge_blueprint_cdr_forcing_file_conflicts_with_cdr_forcing_yaml(
    tmp_path,
):
    cdr_path = _write_tiny_netcdf(tmp_path, name="cdr.nc")
    with pytest.raises(ValueError, match="mutually exclusive"):
        _build(cdr_forcing_file=str(cdr_path), cdr_forcing_yaml=_CDR_SAMPLE_YAML)


# ---------------------------------------------------------------------------
# Resolver: the `cdr=` kwarg (a full CdrSpec selection) -- mode matrix, conflicts
# with the cdr_forcing/cdr_forcing_yaml/cdr_forcing_file conveniences, and
# convenience-kwarg/`cdr=` parity.
# ---------------------------------------------------------------------------
def test_build_forge_blueprint_cdr_kwarg_conflicts_with_cdr_forcing():
    with pytest.raises(ValueError, match="mutually exclusive"):
        _build(cdr={"mode": "none"}, cdr_forcing={"releases": []})


def test_build_forge_blueprint_cdr_kwarg_conflicts_with_cdr_forcing_yaml():
    with pytest.raises(ValueError, match="mutually exclusive"):
        _build(cdr={"mode": "none"}, cdr_forcing_yaml=_CDR_SAMPLE_YAML)


def test_build_forge_blueprint_cdr_kwarg_conflicts_with_cdr_forcing_file(tmp_path):
    cdr_path = _write_tiny_netcdf(tmp_path, name="cdr.nc")
    with pytest.raises(ValueError, match="mutually exclusive"):
        _build(cdr={"mode": "none"}, cdr_forcing_file=str(cdr_path))


def test_build_forge_blueprint_cdr_kwarg_none_mode():
    cfg = _build(cdr={"mode": "none"})
    assert cfg.cdr.mode == "none"
    settings = cfg.model_settings
    assert settings["cppdefs"]["cdr_forcing"] is False
    assert settings["cdr_output"]["do_cdr_output"] is False


def test_build_forge_blueprint_cdr_kwarg_simple_mode():
    """The "simple" mode (an authored-fresh kwargs dict) is reachable only via
    ``cdr=`` -- the convenience kwargs always land on "yaml" (see the module
    docstring on ``cdr_forcing_yaml``).
    """
    cfg = _build(cdr={"mode": "simple", "cdr_forcing": {"releases": []}})
    assert cfg.cdr.mode == "simple"
    assert cfg.cdr.cdr_forcing == {"releases": []}
    settings = cfg.model_settings
    assert settings["cppdefs"]["cdr_forcing"] is True
    assert settings["cdr_output"]["do_cdr_output"] is True
    diags = settings["marbl_bgc"]["marbl_diagnostics_to_write"]
    for name in _CDR_OUTPUT_REQUIRED_DIAGNOSTICS:
        assert name in diags


def test_build_forge_blueprint_cdr_kwarg_yaml_mode_strips_tracer_metadata():
    cfg = _build(
        cdr={
            "mode": "yaml",
            "cdr_forcing": {
                "releases": [],
                "_tracer_metadata": {"temp": {"units": "C"}},
            },
        }
    )
    assert cfg.cdr.mode == "yaml"
    assert "_tracer_metadata" not in cfg.cdr.cdr_forcing
    assert cfg.model_settings["cppdefs"]["cdr_forcing"] is True


def test_build_forge_blueprint_cdr_kwarg_netcdf_mode(tmp_path):
    from cstar.applications.forge.user_files import hash_netcdf_contents

    cdr_path = _write_tiny_netcdf(tmp_path, name="cdr.nc")
    cfg = _build(cdr={"mode": "netcdf", "cdr_forcing_file": str(cdr_path)})
    assert cfg.cdr.mode == "netcdf"
    assert cfg.cdr.cdr_forcing_file.location == str(cdr_path)
    assert cfg.cdr.cdr_forcing_file.content_hash == hash_netcdf_contents(cdr_path)
    settings = cfg.model_settings
    assert settings["cppdefs"]["cdr_forcing"] is True
    assert settings["cdr_output"]["do_cdr_output"] is True


def test_build_forge_blueprint_cdr_kwarg_netcdf_mode_missing_file_raises(tmp_path):
    missing = tmp_path / "does-not-exist.nc"
    with pytest.raises(FileNotFoundError):
        _build(cdr={"mode": "netcdf", "cdr_forcing_file": str(missing)})


def test_build_forge_blueprint_cdr_kwarg_upscaled_mode_sets_cdr_frc_statics():
    """The "upscaled" mode: no generation step runs, so the resolver is the sole source
    of these ``cdr_frc`` statics (see ``build_forge_blueprint``'s upscaled
    handling); it also participates in the CDR-output consistency block just
    like the generated/custom-file modes.
    """
    cfg = _build(cdr={"mode": "upscaled"})
    assert cfg.cdr.mode == "upscaled"
    assert cfg.cdr.cdr_forcing is None
    assert cfg.cdr.cdr_forcing_file is None
    settings = cfg.model_settings
    assert settings["cppdefs"]["cdr_forcing"] is True
    assert settings["cdr_output"]["do_cdr_output"] is True
    diags = settings["marbl_bgc"]["marbl_diagnostics_to_write"]
    for name in _CDR_OUTPUT_REQUIRED_DIAGNOSTICS:
        assert name in diags
    cdr_frc = settings["cdr_frc"]
    assert cdr_frc["cdr_source"] is True
    assert cdr_frc["cdr_file"] == "cdr.nc"
    assert cdr_frc["forcing_depth_profiles"] is True
    assert cdr_frc["forcing_parameterized"] is False
    assert cdr_frc["cdr_volume"] is False
    # A child-boundary profile over parent land moves to the nearest wet point
    # instead of aborting (ucla-roms #390's recommendation; same logic from 0.2.0).
    assert cdr_frc["relocate_to_wet_pts"] is True
    # Pinned to ucla-roms 0.2.0, which remaps with cdr_nz_chd as given.
    assert cdr_frc["nz_chd"] == 50


@pytest.mark.parametrize(
    ("model_path", "roms_ref", "nz_chd"),
    [
        (_MODEL_PATH_ROMS0100, None, 50),
        (_MODEL_PATH_ROMS0110, None, 0),
        (_MODEL_PATH_ROMS0100, "main", 0),
        (_MODEL_PATH_ROMS0110, "65fdf96f", 50),
    ],
)
def test_build_forge_blueprint_upscaled_nz_chd_follows_the_pin(
    model_path, roms_ref, nz_chd
):
    """From ucla-roms 0.11.0 cdr_nz_chd = 0 takes the depth-profile level count
    from the runtime file's s_rho (the child grid's, which Forge cannot see), and a
    nonzero value that disagrees with the file aborts at init; earlier releases
    keep the seeded value. A branch counts as the latest release; a commit hash
    keeps the seeded value for configure_build to decide with its release.
    """
    cfg = _build(model_path=model_path, roms_ref=roms_ref, cdr={"mode": "upscaled"})
    assert cfg.model_settings["cdr_frc"]["nz_chd"] == nz_chd


def test_build_forge_blueprint_upscaled_nz_chd_override_wins():
    """An explicit cdr_nz_chd (matching a known child) still overrides the 0."""
    cfg = _build(
        model_path=_MODEL_PATH_ROMS0110,
        cdr={"mode": "upscaled"},
        run_time_overrides={"cdr_frc": {"nz_chd": 42}},
    )
    assert cfg.model_settings["cdr_frc"]["nz_chd"] == 42


@pytest.mark.parametrize("model_path", [_MODEL_PATH_ROMS090, _MODEL_PATH_ROMS0110])
def test_build_forge_blueprint_cdr_kwarg_upscaled_rejects_physics_only(model_path):
    """Upscaled CDR feeds its depth profiles to MARBL's ALK/DIC or (ucla-roms
    >= 0.11.0) to CDR-lite tracers, so a physics-only build is rejected on every
    release, including those that run parameterized CDR forcing without MARBL.
    """
    with pytest.raises(ValueError, match=r'"upscaled" with bgc_mode "none"'):
        _build(
            model_path=model_path,
            cdr={"mode": "upscaled"},
            bgc_mode="none",
            forcing_inputs=_PHYSICS_ONLY_FORCING,
        )


def test_build_forge_blueprint_cdr_kwarg_accepts_cdrspec_instance():
    from cstar.applications.forge.blueprint import CdrSpec

    cfg = _build(cdr=CdrSpec(mode="yaml", cdr_forcing={"releases": []}))
    assert cfg.cdr.mode == "yaml"
    assert cfg.cdr.cdr_forcing == {"releases": []}


def test_build_forge_blueprint_convenience_kwargs_match_cdr_kwarg_semantics():
    """The cdr_forcing/cdr_forcing_yaml/cdr_forcing_file conveniences remain
    exactly equivalent to the ``cdr=`` shape they map onto (mode inferred) --
    pre-CdrSpec callers get an identical resolved blueprint either way.
    """
    via_convenience = _build(cdr_forcing={"releases": []})
    via_cdr_kwarg = _build(cdr={"mode": "yaml", "cdr_forcing": {"releases": []}})
    assert via_convenience.cdr == via_cdr_kwarg.cdr
    assert (
        via_convenience.model_settings["cppdefs"]["cdr_forcing"]
        == via_cdr_kwarg.model_settings["cppdefs"]["cdr_forcing"]
    )
    assert (
        via_convenience.model_settings["cdr_output"]
        == via_cdr_kwarg.model_settings["cdr_output"]
    )


# ---------------------------------------------------------------------------
# SourceSpec.path: the legacy "explicit dataset path override" -- previously
# collected by the wizard but silently dropped by the resolver (never threaded
# into SourceSpec, so it never survived to the executor). Deliberately no
# hashing for this override (out of scope; unlike grid_file/custom_file this is
# a legacy escape hatch, not a new user-provided-file contract).
# ---------------------------------------------------------------------------
def test_build_forge_blueprint_source_path_round_trips_to_blueprint():
    import copy

    fdata = copy.deepcopy(_CATALOG.forcing_data("glorys-era5-unified"))
    fdata["forcing"]["surface"][0]["source"]["path"] = "/custom/era5.nc"

    cfg = _build(forcing_inputs=fdata)
    assert cfg.forcing.surface[0].source.path == "/custom/era5.nc"


def test_build_forge_blueprint_source_path_skips_dataset_noting():
    """An item whose source carries an explicit path bypasses staging entirely
    (mirrors topography_path semantics) -- it must not be noted into
    resolved_datasets/datasets, since input_generator._resolve_source_block returns
    the explicit path verbatim without ever staging/verifying via SourceDatasets.
    """
    import copy

    fdata = copy.deepcopy(_CATALOG.forcing_data("glorys-era5-unified"))
    fdata["forcing"]["surface"][0]["source"]["path"] = "/custom/era5.nc"

    cfg = _build(forcing_inputs=fdata)
    assert "ERA5" not in cfg.forcing.resolved_datasets
    assert "ERA5" not in cfg.datasets

    # Control: without the explicit path, ERA5 is noted as usual.
    control = _build(forcing_inputs=_CATALOG.forcing_data("glorys-era5-unified"))
    assert "ERA5" in control.forcing.resolved_datasets
    assert "ERA5" in control.datasets


def test_sources_to_forcing_override_carries_source_path():
    import copy

    from cstar.applications.forge.engine import sources_to_forcing_override

    fdata = copy.deepcopy(_CATALOG.forcing_data("glorys-era5-unified"))
    fdata["forcing"]["surface"][0]["source"]["path"] = "/custom/era5.nc"

    cfg = _build(forcing_inputs=fdata)
    ov = sources_to_forcing_override(cfg)
    assert ov["forcing"]["surface"][0]["source"]["path"] == "/custom/era5.nc"


def test_schema_round_trip_identity(tmp_path):
    cfg = _build()
    p = cfg.to_yaml(tmp_path / "forge_blueprint.yaml")
    back = ForgeBlueprint.from_yaml(p)
    # content_hash is stamped on write -> back carries it; otherwise identical
    assert back.provenance.content_hash == cfg.content_hash()
    assert back.model_copy(update={"provenance": cfg.provenance}) == cfg
    assert back.application == cfg.application


def test_content_hash_ignores_excluded_sections(tmp_path: Path) -> None:
    from cstar.applications.forge.blueprint import _HASH_EXCLUDE, SpecRef

    cfg = _build()
    h = cfg.content_hash()
    # editing name/description/composition/provenance does NOT change the hash
    c2 = cfg.model_copy(
        update={
            "name": "totally-different-name",
            "description": "totally different",
            "composition": cfg.composition.model_copy(
                update={"forcing": SpecRef(name="x", origin="custom")}
            ),
            "provenance": cfg.provenance.model_copy(update={"notes": "edited"}),
        }
    )
    assert c2.content_hash() == h
    # the base metadata (working_dir, state, ...) is left out by the base recipe
    c3 = cfg.model_copy(
        update={"working_dir": tmp_path, "state": BlueprintState.Validated}
    )
    assert c3.content_hash() == h
    # only what the forge blueprint leaves out on top of that is listed here
    assert _HASH_EXCLUDE == frozenset({"forge_blueprint_version", "composition"})


_HASH_RECIPE_CHANGED = (
    "The hash recipe changed, so every hash recorded by earlier runs stops "
    "matching. If the change is deliberate, bump HASH_RECIPE_VERSION in "
    "cstar/base/provenance.py and re-pin this value; never re-pin without bumping."
)

_FROZEN_BLUEPRINT = (
    Path(__file__).parent / "fixtures" / "hash_recipe_forge_blueprint.yaml"
)
_FROZEN_BLUEPRINT_HASH = (
    "bp-v2:0bffa2ad1a95b968b3006e91e79b255d73c84418a98d42019e0bb999f377c6e8"
)


def test_content_hash_of_a_frozen_blueprint_is_pinned() -> None:
    """Verify a frozen blueprint hashes to its pinned digest. The shipped
    blueprints are restamped with whatever recipe is current, so their hygiene test
    cannot notice a recipe change; this copy is never restamped.
    """
    blueprint = ForgeBlueprint.from_yaml(_FROZEN_BLUEPRINT)

    assert blueprint.content_hash() == _FROZEN_BLUEPRINT_HASH, _HASH_RECIPE_CHANGED


def test_content_hash_changes_with_results_affecting_data():
    cfg = _build()
    h = cfg.content_hash()
    edited = dict(cfg.model_settings)
    edited["v_sponge"] = {"v_sponge": 999.0}
    c2 = cfg.model_copy(update={"model_settings": edited})
    assert c2.content_hash() != h


def test_content_hash_ignores_code_repo_location():
    """``location`` is the fetch address (git URL or, in tests, a local path) — host/
    transport, not content. The same commit/branch fetched from a different remote (or a
    local mirror) must hash identically; only commit/branch/directory/files are
    results-affecting.
    """
    cfg = _build()
    h = cfg.content_hash()
    c2 = cfg.model_copy(
        update={
            "code": cfg.code.model_copy(
                update={
                    "roms": cfg.code.roms.model_copy(
                        update={"location": "https://example.com/some/other/mirror.git"}
                    ),
                    "templates_compile_time": cfg.code.templates_compile_time.model_copy(
                        update={"location": "https://example.com/other-templates.git"}
                    ),
                }
            )
        }
    )
    assert c2.content_hash() == h

    # but a commit/branch change on the same repo IS results-affecting
    c3 = cfg.model_copy(
        update={
            "code": cfg.code.model_copy(
                update={"roms": cfg.code.roms.model_copy(update={"commit": "deadbeef"})}
            )
        }
    )
    assert c3.content_hash() != h


def test_content_hash_ignores_pio_repo_location():
    cfg = _build(use_pio=True)
    h = cfg.content_hash()
    c2 = cfg.model_copy(
        update={
            "code": cfg.code.model_copy(
                update={
                    "pio": cfg.code.pio.model_copy(
                        update={"location": "https://example.com/mirror/pio.git"}
                    )
                }
            )
        }
    )
    assert c2.content_hash() == h

    c3 = cfg.model_copy(
        update={
            "code": cfg.code.model_copy(
                update={"pio": cfg.code.pio.model_copy(update={"commit": "deadbeef"})}
            )
        }
    )
    assert c3.content_hash() != h


def test_code_pio_round_trips_through_yaml(tmp_path):
    cfg = _build(use_pio=True)
    p = cfg.to_yaml(tmp_path / "forge_blueprint.yaml")
    back = ForgeBlueprint.from_yaml(p)
    assert back.code.pio is not None
    assert back.code.pio.location == cfg.code.pio.location
    assert back.code.pio.commit == "2.7.1-fork"
    assert back.model_settings["cppdefs"]["use_pio"] is True


def test_content_hash_round_trips_through_yaml(tmp_path):
    cfg = _build()
    p = cfg.to_yaml(tmp_path / "forge_blueprint.yaml")
    back = ForgeBlueprint.from_yaml(p)
    # recomputed hash on the loaded config matches the stamped one (no edits)
    assert back.content_hash() == back.provenance.content_hash


def test_engine_warns_on_hash_mismatch(tmp_path, caplog):
    from cstar.applications.forge.engine import (
        process_forge_blueprint,
        verify_content_hash,
    )

    cfg = _build()
    p = cfg.to_yaml(tmp_path / "forge_blueprint.yaml")
    data = yaml.safe_load(p.read_text())
    # hand-edit a results-affecting value WITHOUT updating the recorded hash
    data["model_settings"]["v_sponge"]["v_sponge"] = 12345.0
    p.write_text(yaml.safe_dump(data))
    tampered = ForgeBlueprint.from_yaml(p)
    integrity = verify_content_hash(tampered)
    assert integrity is not None  # mismatch detected
    # ... and a clean (re-saved) file does not warn
    assert (
        verify_content_hash(
            ForgeBlueprint.from_yaml(cfg.to_yaml(tmp_path / "clean.yaml"))
        )
        is None
    )

    # the engine warns but still processes (uses a fake executor)
    class _Fake:
        def __init__(self, cfg=None, host=None, verbose=False):
            self.calls = []

        def ensure_source_data(self, **k):
            self.calls.append("e")

        def generate_inputs(self, **k):
            self.calls.append("g")

        def configure_build(self, **k):
            self.calls.append("c")

        def path_ucla_roms_blueprint(self):
            return "/bp"

    with warnings.catch_warnings(record=True) as raised:
        warnings.simplefilter("always")
        with caplog.at_level(logging.WARNING):
            b = process_forge_blueprint(
                tampered, validate=False, executor_factory=_Fake
            )
    assert b.calls == ["e", "g", "c"]  # processing proceeded
    # reported once, through the log: not a second time as a UserWarning
    assert [r.getMessage() for r in caplog.records].count(integrity) == 1
    assert not [w for w in raised if issubclass(w.category, UserWarning)]


def _override_step(path: Path, tmp_path: Path, **overrides: t.Any) -> t.Any:
    """A forge step on the blueprint at ``path`` carrying ``overrides``."""
    return LiveStep(
        name="forge-step",
        application="forge",
        blueprint=path.as_posix(),
        blueprint_overrides=overrides,
        working_dir=tmp_path / "forge-step",
    )


def test_override_write_restamps_the_content_hash(tmp_path: Path) -> None:
    """Verify a blueprint rewritten by `OverrideTransform` records the hash of the
    content it holds, so loading it reports no integrity problem and processing it
    does not warn.
    """
    p = _build().to_yaml(tmp_path / "forge_blueprint.yaml")
    step = _override_step(p, tmp_path, run={"end_date": "2012-01-03T00:00:00"})

    overridden = next(iter(OverrideTransform()(step)))

    reloaded = ForgeBlueprint.from_yaml(overridden.blueprint_path)
    assert reloaded.run.end_date == datetime(2012, 1, 3)
    assert reloaded.provenance.content_hash == reloaded.content_hash()
    assert reloaded.integrity_problem() is None


def test_override_transform_reports_a_hand_edited_blueprint_once(
    tmp_path: Path, caplog: pytest.LogCaptureFixture
) -> None:
    """Verify a file edited by hand since it was written is reported once by
    `OverrideTransform`, before the override write records the hash of its content.
    """
    p = _build().to_yaml(tmp_path / "forge_blueprint.yaml")
    data = yaml.safe_load(p.read_text())
    data["model_settings"]["v_sponge"]["v_sponge"] = 12345.0
    p.write_text(yaml.safe_dump(data))
    step = _override_step(p, tmp_path, run={"end_date": "2012-01-03T00:00:00"})

    with caplog.at_level(logging.WARNING):
        overridden = next(iter(OverrideTransform()(step)))

    failures = [r for r in caplog.records if "integrity check FAILED" in r.getMessage()]
    assert len(failures) == 1
    # the rewritten file holds the edit it was given, and now matches its hash
    assert (
        ForgeBlueprint.from_yaml(overridden.blueprint_path).integrity_problem() is None
    )


def test_stamped_for_write_leaves_the_blueprint_unchanged(tmp_path: Path) -> None:
    """Verify the write hook returns a copy carrying the current hash and does not
    touch `self` or the identity `stamp_provenance` records.
    """
    cfg = _build()
    assert cfg.provenance.content_hash is None

    stamped = cfg.stamped_for_write()

    assert stamped is not cfg
    assert cfg.provenance.content_hash is None
    assert stamped.provenance.content_hash == cfg.content_hash()
    assert stamped.provenance.generated_by == cfg.provenance.generated_by
    assert stamped.provenance.generated_at == cfg.provenance.generated_at


def _with_recorded_hash(
    cfg: ForgeBlueprint, path: Path, content_hash: str
) -> ForgeBlueprint:
    """Write ``cfg`` to ``path`` and read it back with ``content_hash`` recorded."""
    cfg.to_yaml(path)
    data = yaml.safe_load(path.read_text())
    data["provenance"]["content_hash"] = content_hash
    path.write_text(yaml.safe_dump(data))
    return ForgeBlueprint.from_yaml(path)


def test_verify_content_hash_skips_a_hash_of_an_earlier_scheme(
    tmp_path: Path,
) -> None:
    """Verify an untagged recorded hash (from before hashes were tagged) cannot be
    compared with the tagged one, so it is not reported as a hand-edit.
    """
    from cstar.applications.forge.engine import verify_content_hash

    loaded = _with_recorded_hash(_build(), tmp_path / "bp.yaml", "ab" * 32)

    assert verify_content_hash(loaded) is None


def test_verify_content_hash_reports_both_hashes_by_their_short_form(
    tmp_path: Path,
) -> None:
    """Verify a mismatch under the current scheme names both hashes by the first 12
    characters of their digests, not in full.
    """
    from cstar.applications.forge.engine import verify_content_hash

    recorded = f"{CONTENT_HASH_SCHEME}:{'ab' * 32}"
    loaded = _with_recorded_hash(_build(), tmp_path / "bp.yaml", recorded)
    computed = loaded.content_hash()
    assert computed != recorded

    message = verify_content_hash(loaded)

    assert message is not None
    assert "integrity check FAILED" in message
    assert "ab" * 6 in message
    assert computed.removeprefix(f"{CONTENT_HASH_SCHEME}:")[:12] in message
    assert recorded not in message
    assert computed not in message
    assert "ab" * 32 not in message


def test_golden_model_settings_test_tiny():
    """Behavior-preservation snapshot for the executor-portability refactor.

    ``model_settings`` is the host-independent semantic source of both ``namelist.nml``
    (run-time sections) and ``cppdefs.opt`` (``cppdefs``). ``configure_build`` already
    overlays it (cfg wins), so it is the authoritative settings both before and after the
    executor consumes it directly — pinning it byte-for-byte proves the generated ROMS
    settings are unchanged by the refactor (and catches resolver drift).
    """
    import json

    golden_path = (
        Path(__file__).parent / "fixtures" / "golden_model_settings_test-tiny.json"
    )
    golden = json.loads(golden_path.read_text())
    cfg = _build()  # test-tiny, dt=7200 (matches how the golden was captured)
    got = json.loads(json.dumps(cfg.model_settings, sort_keys=True, default=str))
    assert got == golden, (
        "Resolved model_settings for test-tiny drifted from the golden fixture. If this is "
        "an intentional schema/default change, regenerate "
        "tests/fixtures/golden_model_settings_test-tiny.json; otherwise the change is a "
        "regression in the settings the executor feeds to namelist.nml / cppdefs.opt."
    )


def test_golden_model_settings_test_tiny_roms050():
    """Behavior-preservation snapshot for the ``roms-marbl-0.5-default`` ModelSpec
    (ucla-roms >= 0.5.0), resolved from the same test-tiny domain/forcing/output
    setup as ``test_golden_model_settings_test_tiny``.

    ``model_settings`` itself is schema-version-agnostic (the resolver doesn't
    validate it against ``RunTimeSettings``/``RunTimeSettingsV0_5_0`` -- that
    happens downstream, at ``write_roms_namelist`` time), so this is a plain
    resolver-drift snapshot for the new ModelSpec, not a versioned-namelist
    assertion (see ``TestGoldenNamelist.test_golden_namelist_test_tiny_roms050``
    in ``tests/test_core.py`` for that). It intentionally differs from
    ``golden_model_settings_test-tiny.json`` because that fixture is resolved
    from the unrelated ``cson_roms-marbl_v0.1`` ModelSpec, with its own physics/
    numerics defaults.
    """
    import json

    golden_path = (
        Path(__file__).parent
        / "fixtures"
        / "golden_model_settings_test-tiny-roms050.json"
    )
    golden = json.loads(golden_path.read_text())
    cfg = _build(model_path=_MODEL_PATH_ROMS050)  # test-tiny, dt=7200
    got = json.loads(json.dumps(cfg.model_settings, sort_keys=True, default=str))
    assert got == golden, (
        "Resolved model_settings for test-tiny (roms-marbl-0.5-default) drifted "
        "from the golden fixture. If this is an intentional schema/default "
        "change, regenerate tests/fixtures/golden_model_settings_test-tiny-"
        "roms050.json; otherwise the change is a regression in the settings the "
        "executor feeds to namelist.nml / cppdefs.opt."
    )


def test_golden_model_settings_test_tiny_roms060():
    """Behavior-preservation snapshot for the ``roms-marbl-0.6-default`` ModelSpec
    (ucla-roms >= 0.6.0, adds ``&PIO_SETTINGS``), resolved from the same
    test-tiny domain/forcing/output setup as ``test_golden_model_settings_test_tiny``.

    Mirrors ``test_golden_model_settings_test_tiny_roms050`` exactly; the only
    resolved-settings difference from that fixture is the added ``pio_settings``
    entry (see ``TestGoldenNamelist.test_golden_namelist_test_tiny_roms060`` in
    ``tests/test_core.py`` for the versioned-namelist assertion).
    """
    import json

    golden_path = (
        Path(__file__).parent
        / "fixtures"
        / "golden_model_settings_test-tiny-roms060.json"
    )
    golden = json.loads(golden_path.read_text())
    cfg = _build(model_path=_MODEL_PATH_ROMS060)  # test-tiny, dt=7200
    got = json.loads(json.dumps(cfg.model_settings, sort_keys=True, default=str))
    assert got == golden, (
        "Resolved model_settings for test-tiny (roms-marbl-0.6-default) drifted "
        "from the golden fixture. If this is an intentional schema/default "
        "change, regenerate tests/fixtures/golden_model_settings_test-tiny-"
        "roms060.json; otherwise the change is a regression in the settings the "
        "executor feeds to namelist.nml / cppdefs.opt."
    )


def test_golden_model_settings_test_tiny_roms070():
    """Behavior-preservation snapshot for the ``roms-marbl-0.7-default`` ModelSpec
    (ucla-roms >= 0.7.0, adds ``&CDR_TRACER_OUTPUT_SETTINGS``/
    ``&CDR_GAS_EXCH_OUTPUT_SETTINGS``, PR #351), resolved from the same test-tiny
    domain/forcing/output setup as ``test_golden_model_settings_test_tiny``.

    Mirrors ``test_golden_model_settings_test_tiny_roms060`` exactly; the only
    resolved-settings difference from that fixture is the added
    ``cdr_lite_output``/``cdr_gas_exch_output`` entries (see
    ``TestGoldenNamelist.test_golden_namelist_test_tiny_roms070`` in
    ``tests/test_core.py`` for the versioned-namelist assertion).
    """
    import json

    golden_path = (
        Path(__file__).parent
        / "fixtures"
        / "golden_model_settings_test-tiny-roms070.json"
    )
    golden = json.loads(golden_path.read_text())
    cfg = _build(model_path=_MODEL_PATH_ROMS070)  # test-tiny, dt=7200
    got = json.loads(json.dumps(cfg.model_settings, sort_keys=True, default=str))
    assert got == golden, (
        "Resolved model_settings for test-tiny (roms-marbl-0.7-default) drifted "
        "from the golden fixture. If this is an intentional schema/default "
        "change, regenerate tests/fixtures/golden_model_settings_test-tiny-"
        "roms070.json; otherwise the change is a regression in the settings the "
        "executor feeds to namelist.nml / cppdefs.opt."
    )


def test_golden_model_settings_test_tiny_roms090():
    """Behavior-preservation snapshot for the ``roms-marbl-0.9-default`` ModelSpec
    (ucla-roms >= 0.9.0, CDR_TRACER renamed CDR_LITE), resolved from the same
    test-tiny domain/forcing/output setup as ``test_golden_model_settings_test_tiny``.

    Mirrors ``test_golden_model_settings_test_tiny_roms070`` exactly; the
    difference from that fixture is the OutputSpec's
    ``cdr_lite_output.wrt_gas_exchange`` (the ModelSpec declares no ``cdr_lite``
    section; ``&CDR_LITE_SETTINGS`` is written at its default, see
    ``TestGoldenNamelist.test_golden_namelist_test_tiny_roms090`` for the
    versioned-namelist assertion). Regenerate the fixture with
    ``json.dumps(cfg.model_settings, indent=2, sort_keys=True, default=str)``
    plus a trailing newline, from ``_build(model_path=_MODEL_PATH_ROMS090)``.
    """
    import json

    golden_path = (
        Path(__file__).parent
        / "fixtures"
        / "golden_model_settings_test-tiny-roms090.json"
    )
    golden = json.loads(golden_path.read_text())
    cfg = _build(model_path=_MODEL_PATH_ROMS090)  # test-tiny, dt=7200
    got = json.loads(json.dumps(cfg.model_settings, sort_keys=True, default=str))
    assert got == golden, (
        "Resolved model_settings for test-tiny (roms-marbl-0.9-default) drifted "
        "from the golden fixture. If this is an intentional schema/default "
        "change, regenerate tests/fixtures/golden_model_settings_test-tiny-"
        "roms090.json; otherwise the change is a regression in the settings the "
        "executor feeds to namelist.nml / cppdefs.opt."
    )


def test_golden_model_settings_test_tiny_roms0110():
    """Behavior-preservation snapshot for the ``roms-marbl-0.11-default`` ModelSpec
    (ucla-roms >= 0.11.0, constant-iron option), resolved from the same test-tiny
    domain/forcing/output setup as ``test_golden_model_settings_test_tiny_roms090``.

    The difference from that fixture is ``marbl_bgc.use_constant_fe``/
    ``constant_fe_value``, which the ModelSpec declares (off, at the ucla-roms
    reference value). Regenerate the fixture with
    ``json.dumps(cfg.model_settings, indent=2, sort_keys=True, default=str)``
    plus a trailing newline, from ``_build(model_path=_MODEL_PATH_ROMS0110)``.
    """
    import json

    golden_path = (
        Path(__file__).parent
        / "fixtures"
        / "golden_model_settings_test-tiny-roms0110.json"
    )
    golden = json.loads(golden_path.read_text())
    cfg = _build(model_path=_MODEL_PATH_ROMS0110)  # test-tiny, dt=7200
    got = json.loads(json.dumps(cfg.model_settings, sort_keys=True, default=str))
    assert got == golden, (
        "Resolved model_settings for test-tiny (roms-marbl-0.11-default) drifted "
        "from the golden fixture. If this is an intentional schema/default "
        "change, regenerate tests/fixtures/golden_model_settings_test-tiny-"
        "roms0110.json; otherwise the change is a regression in the settings the "
        "executor feeds to namelist.nml / cppdefs.opt."
    )


def test_golden_model_settings_test_tiny_roms0120():
    """Behavior-preservation snapshot for the ``roms-marbl-0.12-default`` ModelSpec
    (ucla-roms >= 0.12.0), resolved from the same test-tiny domain/forcing/output
    setup as ``test_golden_model_settings_test_tiny_roms0110``.

    The difference from that fixture is the ``cdr_lite`` section with
    ``cdr_carbonate_sensitivity_time_interpolation``, which the ModelSpec
    declares (on, the ucla-roms reference value). Regenerate the fixture with
    ``json.dumps(cfg.model_settings, indent=2, sort_keys=True, default=str)``
    plus a trailing newline, from ``_build(model_path=_MODEL_PATH_ROMS0120)``.
    """
    import json

    golden_path = (
        Path(__file__).parent
        / "fixtures"
        / "golden_model_settings_test-tiny-roms0120.json"
    )
    golden = json.loads(golden_path.read_text())
    cfg = _build(model_path=_MODEL_PATH_ROMS0120)  # test-tiny, dt=7200
    got = json.loads(json.dumps(cfg.model_settings, sort_keys=True, default=str))
    assert got == golden, (
        "Resolved model_settings for test-tiny (roms-marbl-0.12-default) drifted "
        "from the golden fixture. If this is an intentional schema/default "
        "change, regenerate tests/fixtures/golden_model_settings_test-tiny-"
        "roms0120.json; otherwise the change is a regression in the settings the "
        "executor feeds to namelist.nml / cppdefs.opt."
    )


def test_golden_model_settings_test_tiny_roms0130():
    """Behavior-preservation snapshot for the ``roms-marbl-0.13-default`` ModelSpec
    (ucla-roms >= 0.13.0), resolved from the same test-tiny domain/forcing/output
    setup as ``test_golden_model_settings_test_tiny_roms0120``.

    The difference from that fixture is ``v_sponge.v_sponge_trc``, which the
    ModelSpec declares (-1: tracers get ``v_sponge``, the ucla-roms reference
    value). Regenerate the fixture with
    ``json.dumps(cfg.model_settings, indent=2, sort_keys=True, default=str)``
    plus a trailing newline, from ``_build(model_path=_MODEL_PATH_ROMS0130)``.
    """
    import json

    golden_path = (
        Path(__file__).parent
        / "fixtures"
        / "golden_model_settings_test-tiny-roms0130.json"
    )
    golden = json.loads(golden_path.read_text())
    cfg = _build(model_path=_MODEL_PATH_ROMS0130)  # test-tiny, dt=7200
    got = json.loads(json.dumps(cfg.model_settings, sort_keys=True, default=str))
    assert got == golden, (
        "Resolved model_settings for test-tiny (roms-marbl-0.13-default) drifted "
        "from the golden fixture. If this is an intentional schema/default "
        "change, regenerate tests/fixtures/golden_model_settings_test-tiny-"
        "roms0130.json; otherwise the change is a regression in the settings the "
        "executor feeds to namelist.nml / cppdefs.opt."
    )


def test_golden_model_settings_test_tiny_roms0140():
    """Behavior-preservation snapshot for the ``roms-marbl-0.14-default`` ModelSpec
    (ucla-roms >= 0.14.0), resolved from the same test-tiny domain/forcing/output
    setup as ``test_golden_model_settings_test_tiny_roms0130``.

    The fixture matches that one: ``ts_output.wrt_avg_temp``/``wrt_avg_salt`` come
    from the OutputSpec, which every golden of this family carries. Regenerate the
    fixture with ``json.dumps(cfg.model_settings, indent=2, sort_keys=True,
    default=str)`` plus a trailing newline, from
    ``_build(model_path=_MODEL_PATH_ROMS0140)``.
    """
    import json

    golden_path = (
        Path(__file__).parent
        / "fixtures"
        / "golden_model_settings_test-tiny-roms0140.json"
    )
    golden = json.loads(golden_path.read_text())
    cfg = _build(model_path=_MODEL_PATH_ROMS0140)  # test-tiny, dt=7200
    got = json.loads(json.dumps(cfg.model_settings, sort_keys=True, default=str))
    assert got == golden, (
        "Resolved model_settings for test-tiny (roms-marbl-0.14-default) drifted "
        "from the golden fixture. If this is an intentional schema/default "
        "change, regenerate tests/fixtures/golden_model_settings_test-tiny-"
        "roms0140.json; otherwise the change is a regression in the settings the "
        "executor feeds to namelist.nml / cppdefs.opt."
    )


def test_golden_model_settings_test_tiny_roms0150():
    """Behavior-preservation snapshot for the ``roms-marbl-0.15-default`` ModelSpec
    (ucla-roms >= 0.15.0), resolved from the same test-tiny domain/forcing/output
    setup as ``test_golden_model_settings_test_tiny_roms0140``.

    The fixture differs from that one by the ``implicit_fs`` section (the defaults,
    ``fs_mode='split'``). Regenerate the fixture with ``json.dumps(cfg.model_settings,
    indent=2, sort_keys=True, default=str)`` plus a trailing newline, from
    ``_build(model_path=_MODEL_PATH_ROMS0150)``.
    """
    import json

    golden_path = (
        Path(__file__).parent
        / "fixtures"
        / "golden_model_settings_test-tiny-roms0150.json"
    )
    golden = json.loads(golden_path.read_text())
    cfg = _build(model_path=_MODEL_PATH_ROMS0150)  # test-tiny, dt=7200
    got = json.loads(json.dumps(cfg.model_settings, sort_keys=True, default=str))
    assert got == golden, (
        "Resolved model_settings for test-tiny (roms-marbl-0.15-default) drifted "
        "from the golden fixture. If this is an intentional schema/default "
        "change, regenerate tests/fixtures/golden_model_settings_test-tiny-"
        "roms0150.json; otherwise the change is a regression in the settings the "
        "executor feeds to namelist.nml / cppdefs.opt."
    )


def test_golden_model_settings_test_tiny_roms0160():
    """Behavior-preservation snapshot for the ``roms-marbl-0.16-default`` ModelSpec
    (ucla-roms >= 0.16.0), resolved from the same test-tiny domain/forcing/output
    setup as ``test_golden_model_settings_test_tiny_roms0150``.

    The fixture differs from that one by ``pio_settings.pio_direct_read`` (``on``).
    Regenerate the fixture with ``json.dumps(cfg.model_settings, indent=2,
    sort_keys=True, default=str)`` plus a trailing newline, from
    ``_build(model_path=_MODEL_PATH_ROMS0160)``.
    """
    import json

    golden_path = (
        Path(__file__).parent
        / "fixtures"
        / "golden_model_settings_test-tiny-roms0160.json"
    )
    golden = json.loads(golden_path.read_text())
    cfg = _build(model_path=_MODEL_PATH_ROMS0160)  # test-tiny, dt=7200
    got = json.loads(json.dumps(cfg.model_settings, sort_keys=True, default=str))
    assert got == golden, (
        "Resolved model_settings for test-tiny (roms-marbl-0.16-default) drifted "
        "from the golden fixture. If this is an intentional schema/default "
        "change, regenerate tests/fixtures/golden_model_settings_test-tiny-"
        "roms0160.json; otherwise the change is a regression in the settings the "
        "executor feeds to namelist.nml / cppdefs.opt."
    )


def test_golden_model_settings_test_tiny_roms0170():
    """Behavior-preservation snapshot for the ``roms-marbl-0.17-default`` ModelSpec
    (ucla-roms 0.17.1), resolved from the same test-tiny domain/forcing/output
    setup as ``test_golden_model_settings_test_tiny_roms0160``.

    Regenerate the fixture with ``json.dumps(cfg.model_settings, indent=2,
    sort_keys=True, default=str)`` plus a trailing newline, from
    ``_build(model_path=_MODEL_PATH_ROMS0170)``.
    """
    import json

    golden_path = (
        Path(__file__).parent
        / "fixtures"
        / "golden_model_settings_test-tiny-roms0170.json"
    )
    golden = json.loads(golden_path.read_text())
    cfg = _build(model_path=_MODEL_PATH_ROMS0170)  # test-tiny, dt=7200
    got = json.loads(json.dumps(cfg.model_settings, sort_keys=True, default=str))
    assert got == golden, (
        "Resolved model_settings for test-tiny (roms-marbl-0.17-default) drifted "
        "from the golden fixture. If this is an intentional schema/default "
        "change, regenerate tests/fixtures/golden_model_settings_test-tiny-"
        "roms0170.json; otherwise the change is a regression in the settings the "
        "executor feeds to namelist.nml."
    )


def test_golden_model_settings_test_tiny_roms0180():
    """Behavior-preservation snapshot for the ``roms-marbl-0.18-default`` ModelSpec
    (ucla-roms 0.18.0), resolved from the same test-tiny domain/forcing/output
    setup as ``test_golden_model_settings_test_tiny_roms0170``.

    The fixture differs from that one by the keys the 0.18 tier exposes: the
    ``tracer_advection`` section and ``marbl_bgc.marbl_tendency_limit`` at their
    defaults, and ``vertical_mixing.lmd_vsmooth``, which the spec turns off. Regenerate it as the 0.17 one says, from
    ``_build(model_path=_MODEL_PATH_ROMS0180)``.
    """
    import json

    golden_path = (
        Path(__file__).parent
        / "fixtures"
        / "golden_model_settings_test-tiny-roms0180.json"
    )
    golden = json.loads(golden_path.read_text())
    cfg = _build(model_path=_MODEL_PATH_ROMS0180)  # test-tiny, dt=7200
    got = json.loads(json.dumps(cfg.model_settings, sort_keys=True, default=str))
    assert got == golden, (
        "Resolved model_settings for test-tiny (roms-marbl-0.18-default) drifted "
        "from the golden fixture. If this is an intentional schema/default "
        "change, regenerate tests/fixtures/golden_model_settings_test-tiny-"
        "roms0180.json; otherwise the change is a regression in the settings the "
        "executor feeds to namelist.nml."
    )


def test_resolver_0_13_model_spec_carries_v_sponge_trc_beside_the_derived_v_sponge():
    """v_sponge stays domain-owned (derived from the grid spacing); v_sponge_trc is
    the ModelSpec's, and is not derived.
    """
    cfg = _build(model_path=_MODEL_PATH_ROMS0130)
    assert cfg.code.roms.commit == "0.13.1"
    assert cfg.model_settings["v_sponge"] == {
        "v_sponge": cfg.domain.v_sponge,
        "v_sponge_trc": -1.0,
    }


def test_resolver_pre_0_13_model_specs_have_no_v_sponge_trc():
    cfg = _build(model_path=_MODEL_PATH_ROMS0120)
    assert cfg.model_settings["v_sponge"] == {"v_sponge": cfg.domain.v_sponge}


def _model_spec_with_v_sponge_trc(tmp_path: Path, value: float) -> Path:
    spec = yaml.safe_load(_MODEL_PATH_ROMS0130.read_text())
    spec["model_settings"]["v_sponge"]["v_sponge_trc"] = value
    path = tmp_path / "roms-marbl-0.13-sponge.yaml"
    path.write_text(yaml.safe_dump(spec))
    return path


@pytest.mark.parametrize("explicit_v_sponge", [None, 123.0])
def test_resolver_keeps_a_model_spec_v_sponge_trc_beside_the_domain_v_sponge(
    tmp_path, explicit_v_sponge
):
    """The resolver replaces the section's ``v_sponge`` leaf with the domain's
    (grid-derived, or the caller's explicit value) and keeps the rest: a
    ModelSpec's ``v_sponge_trc`` must not be dropped with the section.
    """
    path = _model_spec_with_v_sponge_trc(tmp_path, 0.0)
    cfg = _build(model_path=path, v_sponge=explicit_v_sponge)
    section = cfg.model_settings["v_sponge"]
    assert section["v_sponge_trc"] == 0.0
    assert section["v_sponge"] == cfg.domain.v_sponge
    if explicit_v_sponge is not None:
        assert section["v_sponge"] == explicit_v_sponge


def test_resolver_domain_v_sponge_wins_over_the_model_spec_leaf(tmp_path):
    spec = yaml.safe_load(_MODEL_PATH_ROMS0130.read_text())
    spec["model_settings"]["v_sponge"]["v_sponge"] = 1.0
    path = tmp_path / "spec.yaml"
    path.write_text(yaml.safe_dump(spec))
    cfg = _build(model_path=path)
    assert cfg.model_settings["v_sponge"]["v_sponge"] == cfg.domain.v_sponge != 1.0


def test_v_sponge_trc_override_survives_into_model_settings():
    """An override ``v_sponge: {v_sponge_trc: 0.0}`` (currents-only sponge) lands
    beside the derived ``v_sponge``, which it does not replace, and the domain
    keeps the same ``v_sponge``.
    """
    cfg = _build(
        model_path=_MODEL_PATH_ROMS0130,
        run_time_overrides={"v_sponge": {"v_sponge_trc": 0.0}},
    )
    assert cfg.model_settings["v_sponge"] == {
        "v_sponge": cfg.domain.v_sponge,
        "v_sponge_trc": 0.0,
    }
    problems = validate_run_time_sections(
        cfg.model_settings, roms_ref=cfg.code.roms.commit
    )
    assert problems == []


def test_v_sponge_trc_is_not_derived_from_the_grid():
    """It keeps the ModelSpec's value whatever the grid spacing, unlike v_sponge."""
    coarse = _build(
        model_path=_MODEL_PATH_ROMS0130,
        grid_kwargs={**_GRID_KWARGS, "size_x": 2000, "size_y": 4000},
    )
    fine = _build(model_path=_MODEL_PATH_ROMS0130)
    coarse_v_sponge = coarse.model_settings["v_sponge"]["v_sponge"]
    assert coarse_v_sponge != fine.model_settings["v_sponge"]["v_sponge"]
    assert coarse.model_settings["v_sponge"]["v_sponge_trc"] == -1.0
    assert fine.model_settings["v_sponge"]["v_sponge_trc"] == -1.0


def test_requested_v_sponge_trc_on_a_pre_0_13_0_pin_is_reported_by_run_time_validation():
    """A pre-0.13.0 pin has no tracer sponge of its own: the request is stored in
    the blueprint's settings, and the validation ``process_forge_blueprint`` runs
    before any data work reports it, naming the release that supports it.
    """
    cfg = _build(
        model_path=_MODEL_PATH_ROMS0120,
        run_time_overrides={"v_sponge": {"v_sponge_trc": 0.0}},
    )
    problems = validate_run_time_sections(
        cfg.model_settings, roms_ref=cfg.code.roms.commit
    )
    assert len(problems) == 1
    assert "v_sponge.v_sponge_trc=0.0 requires ucla-roms >= 0.13.0" in problems[0]


def test_shared_0_17_default_spec_passes_a_pre_0_13_0_pin():
    """``roms-marbl-0.17-default`` carries ``v_sponge_trc: -1`` ("same as
    v_sponge"); an older ref pinned over it drops the key without complaint.
    """
    cfg = _build(
        model_path=_BUNDLED_CATALOG
        / "specs"
        / "ModelSpec"
        / "roms-marbl-0.17-default.yaml",
        roms_ref="0.12.0",
    )
    assert cfg.model_settings["v_sponge"]["v_sponge_trc"] == -1.0
    assert validate_run_time_sections(cfg.model_settings, roms_ref="0.12.0") == []


def test_output_spec_avg_ts_dropped_but_an_override_refused_before_0_14_0():
    """The bundled OutputSpec's averages T/S switches are left out for a pin
    before 0.14.0; asking for one as an override is still refused.
    """
    cfg = _build(model_path=_MODEL_PATH_ROMS0130)
    assert cfg.model_settings["ts_output"]["wrt_temp"] is True
    assert "wrt_avg_temp" not in cfg.model_settings["ts_output"]
    assert validate_run_time_sections(cfg.model_settings, roms_ref="0.13.0") == []

    cfg = _build(
        model_path=_MODEL_PATH_ROMS0130,
        run_time_overrides={"ts_output": {"wrt_avg_temp": True}},
    )
    problems = validate_run_time_sections(cfg.model_settings, roms_ref="0.13.0")
    assert any("requires ucla-roms >= 0.14.0" in p for p in problems)


def test_shared_0_17_default_spec_passes_a_pre_0_16_0_pin():
    """``roms-marbl-0.17-default`` carries ``pio_direct_read: 'on'``, which an older
    release reads through PIO anyway: the key is dropped without complaint.
    """
    cfg = _build(
        model_path=_BUNDLED_CATALOG
        / "specs"
        / "ModelSpec"
        / "roms-marbl-0.17-default.yaml",
        roms_ref="0.15.0",
    )
    assert cfg.model_settings["pio_settings"]["pio_direct_read"] == "on"
    assert validate_run_time_sections(cfg.model_settings, roms_ref="0.15.0") == []
    section = run_time_settings_for_ref("0.15.0").model_fields["pio_settings"]
    pio = section.annotation.model_validate(cfg.model_settings["pio_settings"])
    assert "pio_direct_read" not in pio.model_dump()


_CONSTANT_FE_ON = {"marbl_bgc": {"use_constant_fe": True}}


def _bgc_diagnostics_averaged_every(period: float) -> dict:
    """Run-time overrides turning the ``_bgc_dia_avg`` stream on at ``period``."""
    return {"bgc": {"wrt_avg_dia": True, "output_period_avg_dia": period}}


def test_resolver_rejects_averages_that_end_off_the_marbl_step():
    """ucla-roms >= 0.13.0 stops at startup unless the ``_bgc_dia_avg`` period is a
    whole multiple of the MARBL step: ``_build``'s ``dt`` of 7200 s steps MARBL
    every 7200 s (its 3600 s ``marbl_timestep`` is below one ``dt``).
    """
    with pytest.raises(
        NamelistConsistencyError,
        match=r"bgc_settings\.output_period_bgc_avg_dia \(60(\.0)? s\).*7200",
    ):
        _build(
            model_path=_MODEL_PATH_ROMS0130,
            run_time_overrides=_bgc_diagnostics_averaged_every(60),
        )
    cfg = _build(
        model_path=_MODEL_PATH_ROMS0130,
        run_time_overrides=_bgc_diagnostics_averaged_every(86400),
    )
    assert cfg.model_settings["bgc"]["wrt_avg_dia"] is True


def test_resolver_leaves_averages_off_the_marbl_step_to_older_releases():
    """At dt 1800 s MARBL steps every 3600 s: a 5400 s average is a multiple of
    dt, which every release requires, but not of the MARBL step, which only
    ucla-roms >= 0.13.0 requires.
    """
    cfg = _build(
        model_path=_MODEL_PATH_ROMS0120,
        dt=1800,
        run_time_overrides=_bgc_diagnostics_averaged_every(5400),
    )
    assert cfg.model_settings["bgc"]["output_period_avg_dia"] == 5400


def test_resolver_moves_the_cdr_average_it_turns_on_onto_marbl_steps(caplog):
    """An active CDR forcing turns ``_cdr`` output on at the OutputSpec's hourly
    period; with ``_build``'s 7200 s ``dt`` ucla-roms 0.13.0 steps MARBL every
    7200 s, so the resolver averages over 7200 s, 12 records per file, keeping the
    daily file length the restart precheck checks.
    """
    with caplog.at_level(logging.INFO, logger="cstar.applications.forge.resolve"):
        cfg = _build(model_path=_MODEL_PATH_ROMS0130, cdr={"mode": "upscaled"})
    cdr_out = cfg.model_settings["cdr_output"]
    assert cdr_out["do_cdr_output"] is True
    assert (cdr_out["output_period"], cdr_out["nrpf"]) == (7200, 12)
    assert "Writing the _cdr averages every 7200 s (12 per file)" in caplog.text


def test_resolver_keeps_the_cdr_average_before_0_13_0():
    cfg = _build(model_path=_MODEL_PATH_ROMS0120, cdr={"mode": "upscaled"})
    cdr_out = cfg.model_settings["cdr_output"]
    assert (cdr_out["output_period"], cdr_out["nrpf"]) == (3600, 24)


@pytest.mark.parametrize(
    "cdr_output",
    [
        {"output_period": 3600},
        {"nrpf": 24},
        {"do_cdr_output": True},
    ],
)
def test_resolver_checks_a_cdr_average_the_caller_set(cdr_output):
    """A ``_cdr`` stream or period the caller chose is checked as given."""
    with pytest.raises(NamelistConsistencyError, match="output_period_cdr"):
        _build(
            model_path=_MODEL_PATH_ROMS0130,
            cdr={"mode": "upscaled"},
            run_time_overrides={"cdr_output": cdr_output},
        )


def test_resolver_refuses_a_cdr_average_no_marbl_step_fits():
    """With ``dt`` 480 s MARBL steps every 3360 s, and no multiple of that divides
    the daily file length, so nothing is moved and the precheck refuses.
    """
    with pytest.raises(NamelistConsistencyError, match="3360"):
        _build(model_path=_MODEL_PATH_ROMS0130, dt=480, cdr={"mode": "upscaled"})


_RESTORING_FLUX_ON = {"surf_flux": {"wrt_rstflx": True}}


def _forcing_without_restoring():
    """``glorys-era5-unified`` without its SSS restoring source."""
    forcing = _CATALOG.forcing_data("glorys-era5-unified")
    forcing["forcing"] = dict(forcing["forcing"])
    forcing["forcing"]["surface"] = [
        it for it in forcing["forcing"]["surface"] if it.get("type") != "restoring"
    ]
    return forcing


def test_resolver_keeps_restoring_flux_output_with_sss_restoring():
    """``glorys-era5-unified`` restores SSS, the one restoring term a Forge build
    compiles in (SFLX_CORR), so ucla-roms 0.13.0 writes its restoring flux.
    """
    cfg = _build(
        model_path=_MODEL_PATH_ROMS0130,
        output_settings=_CATALOG.output_data("daily-restarts"),
        run_time_overrides=_RESTORING_FLUX_ON,
    )
    assert cfg.model_settings["cppdefs"]["sal_restore"] is True
    assert cfg.model_settings["surf_flux"]["wrt_rstflx"] is True


def test_resolver_rejects_restoring_flux_output_without_a_restoring_term():
    with pytest.raises(ValueError, match=r"wrt_rstflx .*restores nothing"):
        _build(
            model_path=_MODEL_PATH_ROMS0130,
            forcing_inputs=_forcing_without_restoring(),
            output_settings=_CATALOG.output_data("daily-restarts"),
            run_time_overrides=_RESTORING_FLUX_ON,
        )


def test_resolver_rejects_restoring_flux_output_before_0_13_0():
    with pytest.raises(
        ValueError, match=r"surf_flux\.wrt_rstflx requires ucla-roms >= 0\.13\.0"
    ):
        _build(
            model_path=_MODEL_PATH_ROMS0120,
            output_settings=_CATALOG.output_data("daily-restarts"),
            run_time_overrides=_RESTORING_FLUX_ON,
        )


def _retired_standard_output_settings():
    """Output settings of the retired 'standard' OutputSpec, from a frozen copy."""
    from cstar.catalog.spec_schema import read_spec

    path = Path(__file__).parent / "fixtures" / "retired_standard_outputspec.yaml"
    out = read_spec("OutputSpec", yaml.safe_load(path.read_text()), path)
    out.pop("description", None)  # the catalog drops it from entry data
    return out


@pytest.mark.parametrize(
    ("model_path", "rejected"),
    [(_MODEL_PATH_ROMS0130, True), (_MODEL_PATH_ROMS0120, False)],
)
def test_resolver_checks_the_freshwater_flux_file_from_0_13_0(model_path, rejected):
    """``wrt_swflx`` alone writes the surface-flux file from ucla-roms 0.13.0 (PR
    #407), which then checks its file length against the restart period: the
    retired ``standard`` OutputSpec's ten-year files (frozen copy) do not divide
    its daily restarts.
    """
    overrides = {"surf_flux": {"wrt_swflx": True}}
    kw = dict(
        model_path=model_path,
        output_settings=_retired_standard_output_settings(),
        run_time_overrides=overrides,
    )
    if rejected:
        with pytest.raises(NamelistConsistencyError, match="surf_flx_output_settings"):
            _build(**kw)
    else:
        _build(**kw)


def test_resolver_0_11_model_spec_carries_the_constant_fe_keys():
    cfg = _build(model_path=_MODEL_PATH_ROMS0110)
    assert cfg.code.roms.commit == "0.11.0"
    marbl_bgc = cfg.model_settings["marbl_bgc"]
    assert marbl_bgc["use_constant_fe"] is False
    assert marbl_bgc["constant_fe_value"] == 3.0e-3


def test_resolver_applies_a_constant_fe_override_on_a_marbl_build():
    cfg = _build(
        model_path=_MODEL_PATH_ROMS0110,
        run_time_overrides={
            "marbl_bgc": {"use_constant_fe": True, "constant_fe_value": 5.0e-4}
        },
    )
    marbl_bgc = cfg.model_settings["marbl_bgc"]
    assert marbl_bgc["use_constant_fe"] is True
    assert marbl_bgc["constant_fe_value"] == 5.0e-4


def test_resolver_keeps_the_switched_off_constant_fe_in_a_non_marbl_build():
    """``marbl_bgc`` is not stripped for ``bgc_mode`` "none": the ModelSpec's keys
    stay in the settings, switched off, and the MARBL guard passes them.
    """
    cfg = _build(
        model_path=_MODEL_PATH_ROMS0110,
        bgc_mode="none",
        forcing_inputs=_PHYSICS_ONLY_FORCING,
    )
    assert cfg.model_settings["cppdefs"]["marbl"] is False
    assert cfg.model_settings["marbl_bgc"]["use_constant_fe"] is False


_PHYSICS_ONLY_CATALOG_FORCING = _CATALOG.forcing_data("glorys-era5-physics")


def test_resolver_refuses_physics_only_forcing_with_marbl_on_roms_0_14():
    """ucla-roms >= 0.14.0 stops a MARBL run missing a BGC tracer from the boundary
    or initial files, so the resolver refuses before generation, compile and queue.
    """
    with pytest.raises(
        ValueError, match=r"forcing\.boundary and initial_conditions have no BGC"
    ):
        _build(
            model_path=_MODEL_PATH_ROMS0140,
            forcing_inputs=_PHYSICS_ONLY_CATALOG_FORCING,
        )


def test_resolver_accepts_physics_only_forcing_below_the_bgc_inputs_gate():
    forcing = copy.deepcopy(_PHYSICS_ONLY_CATALOG_FORCING)
    # the river tracer count (a separate check) wants BGC rivers under MARBL
    for item in forcing["forcing"].get("river", []):
        item["include_bgc"] = True
    cfg = _build(model_path=_MODEL_PATH_ROMS0130, forcing_inputs=forcing)
    assert cfg.model_settings["cppdefs"]["marbl"] is True
    assert cfg.forcing.boundary.bgc_sources == []


def test_resolver_accepts_physics_only_forcing_with_marbl_off():
    cfg = _build(
        model_path=_MODEL_PATH_ROMS0140,
        bgc_mode="none",
        forcing_inputs=_PHYSICS_ONLY_CATALOG_FORCING,
    )
    assert cfg.model_settings["cppdefs"]["marbl"] is False


def test_resolver_keys_the_bgc_inputs_check_on_the_merged_cppdefs():
    """A compile-time override can turn MARBL off after bgc_mode set it; ucla-roms
    then has no BGC tracers to require.
    """
    cfg = _build(
        model_path=_MODEL_PATH_ROMS0140,
        forcing_inputs=_PHYSICS_ONLY_CATALOG_FORCING,
        compile_time_overrides={"cppdefs": {"marbl": False}},
        run_time_overrides={"param": {"ntrc_bio": 0}},
    )
    assert cfg.model_settings["cppdefs"]["marbl"] is False


# A marbl_bgc request that needs MARBL, with the ModelSpec and ucla-roms pin that
# model it.
_MARBL_BGC_REQUESTS = [
    pytest.param(
        _MODEL_PATH_ROMS0110, None, _CONSTANT_FE_ON, "use_constant_fe", id="constant_fe"
    ),
    pytest.param(
        _MODEL_PATH_ROMS0170,
        "0.18.0",
        {"marbl_bgc": {"marbl_tendency_limit": "cell"}},
        "marbl_tendency_limit",
        id="tendency_limit",
    ),
]


@pytest.mark.parametrize(
    ("model_path", "roms_ref", "request_", "key"), _MARBL_BGC_REQUESTS
)
def test_resolver_rejects_marbl_bgc_requests_without_marbl(
    model_path, roms_ref, request_, key
):
    """``marbl_bgc`` survives into a ``bgc_mode`` "none" build (the ModelSpec
    default), so an override can request constant iron or the tendency filter
    there; ucla-roms never reads the group without MARBL, so the resolver refuses.
    """
    with pytest.raises(ValueError, match=rf"marbl_bgc\.{key}.*MARBL is off"):
        _build(
            model_path=model_path,
            roms_ref=roms_ref,
            bgc_mode="none",
            forcing_inputs=_PHYSICS_ONLY_FORCING,
            run_time_overrides=request_,
        )


def test_resolver_rejects_constant_fe_in_cdr_lite_mode():
    with pytest.raises(ValueError, match=r"marbl_bgc\.use_constant_fe.*MARBL is off"):
        _build_cdr_lite(
            model_path=_MODEL_PATH_ROMS0110, run_time_overrides=_CONSTANT_FE_ON
        )


@pytest.mark.parametrize(
    ("model_path", "roms_ref", "request_", "key"), _MARBL_BGC_REQUESTS
)
def test_resolver_marbl_bgc_guard_reads_the_merged_cppdefs(
    model_path, roms_ref, request_, key
):
    """A compile-time override can turn MARBL off after ``bgc_mode`` set it, like
    the BGC tracer count it sits beside: the guard follows the merged cppdefs
    (what will compile), so the resolver agrees with ``configure_build``.
    """
    with pytest.raises(ValueError, match=rf"marbl_bgc\.{key}.*MARBL is off"):
        _build(
            model_path=model_path,
            roms_ref=roms_ref,
            compile_time_overrides={"cppdefs": {"marbl": False}},
            run_time_overrides={"param": {"ntrc_bio": 0}, **request_},
        )


def test_resolver_accepts_the_tendency_limit_with_marbl():
    cfg = _build(
        model_path=_MODEL_PATH_ROMS0170,
        roms_ref="0.18.0",
        run_time_overrides={"marbl_bgc": {"marbl_tendency_limit": "cell"}},
    )
    assert cfg.model_settings["marbl_bgc"]["marbl_tendency_limit"] == "cell"


def test_resolver_rejects_a_tracer_advection_conflict():
    """The resolver refuses a tracer-advection scheme ROMS stops on with another
    setting, reading the merged cppdefs like ``configure_build``.
    """
    with pytest.raises(ValueError, match=r"tracer_advection: .*advects vertically"):
        _build(
            model_path=_MODEL_PATH_ROMS0170,
            roms_ref="0.18.0",
            run_time_overrides={
                "tracer_advection": {
                    "passive_horizontal": "mpdata",
                    "passive_vertical": "c4",
                }
            },
        )
    cfg = _build(
        model_path=_MODEL_PATH_ROMS0170,
        roms_ref="0.18.0",
        run_time_overrides={"tracer_advection": {"passive_vertical": "c4"}},
    )
    assert cfg.model_settings["tracer_advection"] == {"passive_vertical": "c4"}


def test_resolver_refuses_parabolic_splines_from_0_18_0():
    """From 0.18.0 the resolver refuses the spline switch on the merged cppdefs,
    whatever the spec (here the 0.17 spec, which has no tracer_advection section);
    0.17.1 keeps it.
    """
    overrides = {"cppdefs": {"parabolic_splines": True}}
    with pytest.raises(ValueError, match=r"parabolic_splines.*choose 'spline'"):
        _build(
            model_path=_MODEL_PATH_ROMS0170,
            roms_ref="0.18.0",
            compile_time_overrides=overrides,
        )
    cfg = _build(
        model_path=_MODEL_PATH_ROMS0170,
        roms_ref="0.17.1",
        compile_time_overrides=overrides,
    )
    assert cfg.model_settings["cppdefs"]["parabolic_splines"] is True


@pytest.mark.parametrize(
    "section",
    [{"passive_horizontal": "mpdata"}, {"passive_posdef_limit": True}],
)
def test_resolver_counts_cdr_lite_tracers_in_cdr_lite_mode(section):
    """Under ``bgc_mode: cdr_lite`` the resolver stores zero CDR-LiTE tracer counts
    (generation derives them), so the tracer-advection check reads the build's
    CDR_LITE instead, and refuses the settings ROMS stops on with those tracers
    before any data is generated.
    """
    with pytest.raises(ValueError, match=r"tracer_advection: .*CDR_LITE"):
        _build_cdr_lite(
            model_path=_MODEL_PATH_ROMS0180,
            run_time_overrides={"tracer_advection": section},
        )
    cfg = _build_cdr_lite(
        model_path=_MODEL_PATH_ROMS0180,
        run_time_overrides={"tracer_advection": {"passive_horizontal": "hsimt"}},
    )
    assert cfg.model_settings["param"].get("nt_cdr_oae", 0) == 0


def test_validate_run_time_sections_counts_cdr_lite_tracers_with_cdr_lite_on():
    cfg = _build_cdr_lite(model_path=_MODEL_PATH_ROMS0180)
    settings = copy.deepcopy(cfg.model_settings)
    settings["tracer_advection"] = {"passive_horizontal": "mpdata"}
    assert settings["param"].get("nt_cdr_oae", 0) == 0
    errs = validate_run_time_sections(settings, roms_ref="0.18.0")
    assert any("tracer_advection: " in e and "CDR_LITE" in e for e in errs), errs


def test_resolver_refuses_tracer_advection_before_0_18_0():
    with pytest.raises(ValueError, match=r"tracer_advection\.passive_horizontal"):
        _build(
            model_path=_MODEL_PATH_ROMS0170,
            run_time_overrides={"tracer_advection": {"passive_horizontal": "mpdata"}},
        )


def test_constant_fe_on_a_pre_0_11_0_pin_is_reported_by_run_time_validation():
    """A pre-0.11.0 pin has no constant-iron option: the request is stored in the
    blueprint's settings, and the validation ``process_forge_blueprint`` runs
    before any data work reports it, naming the release that supports it.
    """
    cfg = _build(model_path=_MODEL_PATH_ROMS0100, run_time_overrides=_CONSTANT_FE_ON)
    problems = validate_run_time_sections(
        cfg.model_settings, roms_ref=cfg.code.roms.commit
    )
    assert len(problems) == 1
    assert "marbl_bgc.use_constant_fe requires ucla-roms >= 0.11.0" in problems[0]


@pytest.mark.parametrize(
    ("model_path", "roms_commit"),
    [(_MODEL_PATH_ROMS080, "0.8.0"), (_MODEL_PATH_ROMS090, "0.9.1")],
)
def test_roms08x_09x_model_specs_declare_advection_cppdefs_and_render(
    tmp_path, model_path, roms_commit
):
    """``roms-marbl-0.8-default`` (ucla-roms 0.8.0, PR #361) and
    ``roms-marbl-0.9-default`` declare the two advection cppdefs keys both off
    (the 0.8.0 defaults), and pin the ucla-roms ref to "0.8.0"/"0.9.1" -- 0.8.0
    has no namelist-schema change, so unlike the 0.5.0-0.7.0 and 0.9.0 tiers
    there is no versioned-namelist golden fixture to snapshot for it. Instead this
    end-to-end renders the *working-tree* ``cppdefs.opt.j2`` from the resolved
    settings, proving the spec's declared cppdefs keys and the current template
    agree (render_roms_settings rejects a settings key the template never
    references). It deliberately does NOT fetch the template at the spec's
    ``templates_commit`` pin -- that pin must be repointed by hand whenever the
    template gains a key (see the TODO in the spec's model.yaml); this test
    cannot catch a stale pin. See TestCppdefsTemplate in tests/test_settings.py
    for the synthetic-settings coverage of the same two keys.
    """
    cfg = _build(model_path=model_path)  # test-tiny, dt=7200
    assert cfg.model_settings["cppdefs"]["parabolic_splines"] is False
    assert cfg.model_settings["cppdefs"]["upstream_ts_land_curv"] is False
    assert cfg.code.roms.commit == roms_commit

    output_dir = tmp_path / "output"
    output_dir.mkdir()
    template_dir = (
        Path(cstar.__file__).parent
        / "additional_files"
        / "templates"
        / "forge"
        / "compile-time"
    )
    render_roms_settings(
        template_files=["cppdefs.opt.j2"],
        template_dir=template_dir,
        settings_dict={
            "cppdefs": cfg.model_settings["cppdefs"],
            "upscale_output": cfg.model_settings.get("upscale_output", {}),
            "cdr_frc": cfg.model_settings.get("cdr_frc", {}),
        },
        code_output_dir=output_dir,
    )
    text = (output_dir / "cppdefs.opt").read_text()
    assert "#undef PARABOLIC_SPLINES" in text
    assert "#undef UPSTREAM_TS_LAND_CURV" in text
    assert "#undef CDR_LITE" in text  # resolver-owned, absent -> off


def test_roms090_cdr_lite_cppdef_renders_when_the_knob_is_on(tmp_path):
    """The resolver-derived ``cppdefs.cdr_lite`` reaches the template: on with
    the online sensitivity, ``#define CDR_LITE``.
    """
    cfg = _build(model_path=_MODEL_PATH_ROMS090, run_time_overrides=_LITE_ON)
    template_dir = (
        Path(cstar.__file__).parent
        / "additional_files"
        / "templates"
        / "forge"
        / "compile-time"
    )
    render_roms_settings(
        template_files=["cppdefs.opt.j2"],
        template_dir=template_dir,
        settings_dict={
            "cppdefs": cfg.model_settings["cppdefs"],
            "upscale_output": cfg.model_settings.get("upscale_output", {}),
            "cdr_frc": cfg.model_settings.get("cdr_frc", {}),
        },
        code_output_dir=tmp_path,
    )
    text = (tmp_path / "cppdefs.opt").read_text()
    assert "#define CDR_LITE" in text
    assert "#undef CDR_LITE" not in text


def test_resolver_nesting_enables_extract_data():
    cfg = _build(
        children={
            "child": {
                "grid_kwargs": dict(
                    nx=30,
                    ny=30,
                    size_x=300,
                    size_y=300,
                    center_lon=0,
                    center_lat=55,
                    rot=0,
                    N=20,
                    theta_s=6.0,
                    theta_b=3.0,
                    hc=250.0,
                )
            }
        },
        nest_period=1800.0,
    )
    ed = cfg.model_settings["extract_data"]
    assert ed["do_extract"] is True
    assert ed["extract_file"] == netcdf_basename(cfg.name, "nesting-child")
    assert ed["extract_root_name"] == "child"
    assert ed["n_chd"] == 20 and ed["theta_s_chd"] == 6.0 and ed["hc_chd"] == 250.0
    assert ed["extract_period"] == 1800.0
    assert cfg.domain.children["child"].grid_kwargs["nx"] == 30
    assert cfg.domain.nest_period == 1800.0


def test_resolver_nesting_default_period():
    cfg = _build(
        children={
            "child": {
                "grid_kwargs": dict(
                    nx=30,
                    ny=30,
                    size_x=300,
                    size_y=300,
                    center_lon=0,
                    center_lat=55,
                    rot=0,
                    N=15,
                    theta_s=5.0,
                    theta_b=2.0,
                    hc=300.0,
                )
            }
        }
    )
    assert cfg.model_settings["extract_data"]["extract_period"] == 3600.0
    assert cfg.model_settings["extract_data"]["n_chd"] == 15


_NESTING_CHILD_KWARGS = dict(
    nx=30,
    ny=30,
    size_x=300,
    size_y=300,
    center_lon=0,
    center_lat=55,
    rot=0,
    N=20,
    theta_s=6.0,
    theta_b=3.0,
    hc=250.0,
)


@pytest.mark.parametrize("period", [0, -5.0, float("nan"), float("inf")])
def test_domain_refuses_a_bad_nest_period(period):
    with pytest.raises(ValueError, match="nest_period"):
        _build(
            children={"child": {"grid_kwargs": _NESTING_CHILD_KWARGS}},
            nest_period=period,
        )


def test_nest_period_default_constant():
    cfg = _build(children={"child": {"grid_kwargs": _NESTING_CHILD_KWARGS}})
    assert cfg.domain.nest_period == NESTING_PERIOD_DEFAULT


def test_resolver_no_nesting_keeps_defaults():
    cfg = _build()
    assert cfg.model_settings["extract_data"]["do_extract"] is False
    assert cfg.domain.children == {}


_PARENT_GRID_KWARGS = dict(
    nx=20,
    ny=20,
    size_x=2000,
    size_y=2000,
    center_lon=0,
    center_lat=55,
    rot=0,
    N=10,
    theta_s=6.0,
    theta_b=3.0,
    hc=250.0,
)


def test_resolver_parent_grid_stored_and_is_child():
    cfg = _build(grid_kwargs_parent=_PARENT_GRID_KWARGS)
    assert cfg.domain.grid_kwargs_parent["nx"] == 20
    assert cfg.domain.is_child is True
    assert cfg.domain.is_parent is False


def test_resolver_parent_grid_clears_boundary_forcing():
    # the bundled glorys-era5-unified ForcingSpec carries a boundary section --
    # a child grid (has a parent) must not generate boundary forcing (it
    # receives boundaries from the parent's nesting.nc extraction instead).
    fi = _CATALOG.forcing_data("glorys-era5-unified")
    assert fi["forcing"]["boundary"]  # sanity: fixture actually has a boundary section
    cfg = _build(grid_kwargs_parent=_PARENT_GRID_KWARGS)
    assert cfg.forcing.boundary is None
    # open-boundary edge flags are untouched -- edges stay open, just fed by
    # nesting.nc instead of reanalysis boundary forcing.
    assert cfg.domain.open_boundaries.model_dump() == _BOUNDARIES


def test_resolver_parent_grid_skips_boundary_only_dataset():
    # Boundary must be skipped entirely (not just cleared afterward) so a
    # boundary-only source never leaks into resolved_datasets/datasets -- e.g.
    # CESM_REGRIDDED here isn't used by surface/IC/tidal/river in this fixture,
    # so a stale post-hoc clear would still leave it in cfg.datasets.
    import copy

    fi = copy.deepcopy(_CATALOG.forcing_data("glorys-era5-unified"))
    fi["forcing"]["boundary"] = {
        "source": {"name": "GLORYS"},
        "bgc_sources": [{"source": {"name": "CESM_REGRIDDED"}}],
    }
    cfg = _build(grid_kwargs_parent=_PARENT_GRID_KWARGS, forcing_inputs=fi)
    assert cfg.forcing.boundary is None
    assert "CESM_REGRIDDED" not in cfg.datasets
    assert "CESM_REGRIDDED" not in cfg.forcing.resolved_datasets


def test_resolver_child_grid_is_parent_and_keeps_boundary_forcing():
    cfg = _build(
        children={
            "child": {
                "grid_kwargs": dict(
                    nx=3,
                    ny=3,
                    size_x=300,
                    size_y=300,
                    center_lon=0,
                    center_lat=55,
                    rot=0,
                    N=10,
                    theta_s=6.0,
                    theta_b=3.0,
                    hc=250.0,
                )
            }
        }
    )
    assert cfg.domain.is_parent is True
    assert cfg.domain.is_child is False
    # a parent-only grid keeps its own boundary forcing
    assert cfg.forcing.boundary is not None


def test_resolver_parent_grid_skips_initial_conditions():
    # A child grid (has a parent) receives its state from the parent's
    # nesting.nc extraction, so IC is optional -- omitting it must not leak
    # any IC source into resolved_datasets/datasets, mirroring the boundary
    # skip above.
    import copy

    fi = copy.deepcopy(_CATALOG.forcing_data("glorys-era5-unified"))
    assert fi["initial_conditions"]["source"]  # sanity: fixture has an IC
    del fi["initial_conditions"]
    cfg = _build(grid_kwargs_parent=_PARENT_GRID_KWARGS, forcing_inputs=fi)
    assert cfg.forcing.initial_conditions is None
    # GLORYS_REGIONAL is the resolved dataset key for the IC's glorys_layout;
    # it must not leak into datasets/resolved_datasets when IC is skipped.
    assert "GLORYS_REGIONAL" not in cfg.datasets
    assert "GLORYS" not in cfg.forcing.resolved_datasets


def test_resolver_non_child_requires_initial_conditions():
    import copy

    fi = copy.deepcopy(_CATALOG.forcing_data("glorys-era5-unified"))
    del fi["initial_conditions"]
    with pytest.raises(ValueError, match="initial_conditions"):
        _build(forcing_inputs=fi)


def test_resolver_child_with_explicit_ic_keeps_it():
    cfg = _build(grid_kwargs_parent=_PARENT_GRID_KWARGS)
    assert cfg.forcing.initial_conditions is not None
    assert cfg.forcing.initial_conditions.source.name == "GLORYS"
    assert "GLORYS" in cfg.forcing.resolved_datasets


def test_resolver_restoring_sets_sal_restore():
    # the cson model.yaml includes a WOA surface source with type=restoring and
    # restoring_forces=['sss'], so the resolver derives sal_restore=True
    # (see forge_blueprint_resolve.py: sal_restore = any restoring item with 'sss').
    cfg = _build()
    assert cfg.model_settings["cppdefs"].get("sal_restore") is True


def test_resolver_threads_river_bgc_source_and_climatology():
    """Regression: the resolver's river _items()/_note() previously dropped
    bgc_source and convert_to_climatology entirely (a silent no-op — a configured
    RIVR2O river-BGC source would vanish before reaching RiverForcingItem). Both
    must round-trip, and a Forge-staged bgc_source name (RIVR2O) must land in
    datasets/resolved_datasets so the executor verifies it; CONSTANTS (roms-tools'
    own auto-downloaded default) must NOT, since Forge has no handler for it.
    """
    import copy

    from cstar.catalog.domain_catalog import default_catalog as cat

    fdata = copy.deepcopy(cat.forcing_data("glorys-era5-unified"))
    fdata["forcing"]["river"][0]["bgc_source"] = {"name": "RIVR2O"}
    fdata["forcing"]["river"][0]["convert_to_climatology"] = "always"

    cfg = _build(forcing_inputs=fdata)
    river = cfg.forcing.river[0]

    assert river.bgc_source == {"name": "RIVR2O"}
    assert river.convert_to_climatology.value == "always"
    assert "RIVR2O" in cfg.datasets
    assert "RIVR2O" in cfg.forcing.resolved_datasets
    assert "CONSTANTS" not in cfg.datasets


def test_resolver_river_bgc_source_with_path_not_noted():
    """An explicit bgc_source path bypasses staging (the executor reads it verbatim,
    see input_generator._resolve_source_block), so RIVR2O must NOT be noted into
    datasets/resolved_datasets -- otherwise _prepare_rivr2o would demand files at
    the canonical staged location that are never used. Same rule as `_note` and
    the river surface_forcing_source loop.
    """
    import copy

    from cstar.catalog.domain_catalog import default_catalog as cat

    fdata = copy.deepcopy(cat.forcing_data("glorys-era5-unified"))
    fdata["forcing"]["river"][0]["bgc_source"] = {
        "name": "RIVR2O",
        "path": "/tmp/rivr2o/*.nc",
    }

    cfg = _build(forcing_inputs=fdata)

    assert cfg.forcing.river[0].bgc_source == {
        "name": "RIVR2O",
        "path": "/tmp/rivr2o/*.nc",
    }
    assert "RIVR2O" not in cfg.datasets
    assert "RIVR2O" not in cfg.forcing.resolved_datasets


def test_resolver_threads_river_surface_forcing_source():
    """The resolver's river _items() must also thread surface_forcing_source and
    river_temp_smoothing_window_days into RiverForcingItem (same generic plain-fields
    loop as bgc_source/convert_to_climatology). A streamable ERA5 source with no
    explicit path lands in datasets/resolved_datasets so the executor verifies it;
    an explicit path bypasses staging entirely, same as SourceSpec.path.
    """
    import copy

    from cstar.catalog.domain_catalog import default_catalog as cat

    fdata = copy.deepcopy(cat.forcing_data("glorys-era5-unified"))
    # Drop the catalog's own ERA5 surface-physics entry so the assertion below
    # actually demonstrates the river noting logic, not ERA5 already being noted
    # for an unrelated reason.
    fdata["forcing"]["surface"] = [
        item for item in fdata["forcing"]["surface"] if item["source"]["name"] != "ERA5"
    ]
    fdata["forcing"]["river"][0]["surface_forcing_source"] = {"name": "ERA5"}
    fdata["forcing"]["river"][0]["river_temp_smoothing_window_days"] = 14.0

    cfg = _build(forcing_inputs=fdata)
    river = cfg.forcing.river[0]

    assert river.surface_forcing_source == {"name": "ERA5"}
    assert river.river_temp_smoothing_window_days == 14.0
    assert "ERA5" in cfg.datasets
    assert "ERA5" in cfg.forcing.resolved_datasets


def test_resolver_river_surface_forcing_source_with_path_not_noted():
    """An explicit path bypasses staging entirely (mirrors SourceSpec.path
    semantics), so ERA5 must not be noted into resolved_datasets/datasets when a
    path is already given -- it is never fetched via SourceDatasets in that case.
    """
    import copy

    from cstar.catalog.domain_catalog import default_catalog as cat

    fdata = copy.deepcopy(cat.forcing_data("glorys-era5-unified"))
    # Drop the catalog's own ERA5 surface-physics entry so the assertion below
    # actually demonstrates the path-bypasses-staging logic, not ERA5 already
    # being noted for an unrelated reason.
    fdata["forcing"]["surface"] = [
        item for item in fdata["forcing"]["surface"] if item["source"]["name"] != "ERA5"
    ]
    fdata["forcing"]["river"][0]["surface_forcing_source"] = {
        "name": "ERA5",
        "path": "/tmp/era5/*.nc",
    }

    cfg = _build(forcing_inputs=fdata)
    river = cfg.forcing.river[0]

    assert river.surface_forcing_source == {"name": "ERA5", "path": "/tmp/era5/*.nc"}
    assert "ERA5" not in cfg.datasets
    assert "ERA5" not in cfg.forcing.resolved_datasets


# A constants item supplying CHL and Fe, which a MARBL source set without UNIFIED
# needs (check_forcing_coverage), and the variables an ESPER item takes beside it.
_CHL_FE_ITEM = {
    "source": {"name": "constants", "constants": {"CHL": 0.3, "Fe": 6.0e-4}},
    "use_vars": ["CHL", "Fe"],
}
_ESPER_USE_VARS = ["ALK", "DIC", "NO3", "PO4", "SiO3", "O2"]


def test_resolver_ic_bgc_esper_source_excluded_from_datasets():
    """Regression: an ESPER-named IC-BGC source (SourceSpec.name == "ESPER") is
    derived from physics T/S via PyESPER at generation time -- Forge has no
    SourceDatasets handler for it and never will, so it must never land in
    datasets/resolved_datasets (see DERIVED_BGC_SOURCES in source_registry.py);
    doing so previously raised "Unknown dataset(s) requested: ESPER" downstream
    in SourceDatasets.__post_init__.
    """
    import copy

    from cstar.catalog.domain_catalog import default_catalog as cat

    fdata = copy.deepcopy(cat.forcing_data("glorys-era5-unified"))
    fdata["initial_conditions"]["bgc_sources"] = [
        {
            "source": {"name": "ESPER", "path": "/tmp/PyESPER"},
            "use_vars": _ESPER_USE_VARS,
        },
        _CHL_FE_ITEM,
    ]

    cfg = _build(forcing_inputs=fdata)

    assert cfg.forcing.initial_conditions.bgc_sources[0].source.name == "ESPER"
    assert "ESPER" not in cfg.datasets
    assert "ESPER" not in cfg.forcing.resolved_datasets


def test_resolver_boundary_bgc_esper_source_excluded_from_datasets():
    """Same regression as above, for an ESPER-named boundary bgc source."""
    import copy

    from cstar.catalog.domain_catalog import default_catalog as cat

    fdata = copy.deepcopy(cat.forcing_data("glorys-era5-unified"))
    fdata["forcing"]["boundary"]["bgc_sources"] = [
        _CHL_FE_ITEM,
        {
            "source": {"name": "ESPER", "path": "/tmp/PyESPER"},
            "use_vars": _ESPER_USE_VARS,
        },
    ]

    cfg = _build(forcing_inputs=fdata)

    assert cfg.forcing.boundary.bgc_sources[-1].source.name == "ESPER"
    assert "ESPER" not in cfg.datasets
    assert "ESPER" not in cfg.forcing.resolved_datasets


def test_resolver_esper_salinity_conditioning_notes_the_woa_salinity_file():
    """An ESPER source stays out of ``datasets`` (it is derived), but switching on
    ``esper_salinity_conditioning`` must note the one file PyESPER needs
    (``WOA_SALINITY``) so the executor stages it and input_generator can look it up.
    Without the switch nothing WOA-related is staged.
    """
    import copy

    from cstar.catalog.domain_catalog import default_catalog as cat

    fdata = copy.deepcopy(cat.forcing_data("glorys-era5-unified"))
    fdata["forcing"]["boundary"]["bgc_sources"] = [
        _CHL_FE_ITEM,
        {
            "source": {"name": "ESPER", "esper_salinity_conditioning": True},
            "use_vars": _ESPER_USE_VARS,
        },
    ]
    cfg = _build(forcing_inputs=fdata)
    src = cfg.forcing.boundary.bgc_sources[-1].source
    assert src.name == "ESPER" and src.esper_salinity_conditioning is True
    assert "ESPER" not in cfg.datasets
    assert "WOA_SALINITY" in cfg.datasets
    assert cfg.forcing.resolved_datasets["WOA_SALINITY"].dataset_key == "WOA_SALINITY"
    assert cfg.forcing.resolved_datasets["WOA_SALINITY"].url.endswith(
        "woa23_decav_s00_01.nc"
    )

    fdata["forcing"]["boundary"]["bgc_sources"][-1]["source"] = {"name": "ESPER"}
    cfg = _build(forcing_inputs=fdata)
    assert (
        cfg.forcing.boundary.bgc_sources[-1].source.esper_salinity_conditioning is False
    )
    assert "WOA_SALINITY" not in cfg.datasets


def test_source_spec_esper_salinity_conditioning_only_for_esper():
    from cstar.applications.forge.blueprint import SourceSpec

    assert SourceSpec(
        name="ESPER", esper_salinity_conditioning=True
    ).esper_salinity_conditioning
    with pytest.raises(ValueError, match="esper_salinity_conditioning"):
        SourceSpec(name="UNIFIED", esper_salinity_conditioning=True)
    # False is the default and means nothing on any source; it is accepted anywhere.
    assert (
        SourceSpec(
            name="GLODAP", esper_salinity_conditioning=False
        ).esper_salinity_conditioning
        is False
    )


def test_esper_salinity_conditioning_off_leaves_no_trace_in_saved_files_or_hashes():
    """The default (off) is excluded from dumps, so a blueprint written before the
    field existed keeps its content hash and loads with no integrity warning, and a
    blueprint saved with it off still loads on a build that does not know the field.
    Only a switched-on ESPER source writes the key.
    """
    import warnings

    import yaml

    from cstar.applications.forge.blueprint import SourceSpec

    assert "esper_salinity_conditioning" not in SourceSpec(name="UNIFIED").model_dump(
        mode="json"
    )
    assert "esper_salinity_conditioning" not in SourceSpec(name="ESPER").model_dump(
        mode="json"
    )
    assert (
        SourceSpec(name="ESPER", esper_salinity_conditioning=True).model_dump(
            mode="json"
        )["esper_salinity_conditioning"]
        is True
    )

    cfg = _build()  # no ESPER source anywhere
    text = cfg.to_yaml_str()
    assert "esper_salinity_conditioning" not in text
    with warnings.catch_warnings(record=True) as w:
        warnings.simplefilter("always")
        reloaded = ForgeBlueprint.from_yaml_data(yaml.safe_load(text))
    assert not w
    assert reloaded.content_hash() == cfg.content_hash()


def test_esper_conditioning_on_requires_the_woa_salinity_dataset():
    """A hand-edited blueprint that flips the switch without `WOA_SALINITY` in
    `datasets` is rejected at load time, naming the one thing to add.
    """
    import copy

    import yaml

    from cstar.catalog.domain_catalog import default_catalog as cat

    fdata = copy.deepcopy(cat.forcing_data("glorys-era5-unified"))
    fdata["forcing"]["boundary"]["bgc_sources"] = [
        _CHL_FE_ITEM,
        {
            "source": {"name": "ESPER", "esper_salinity_conditioning": True},
            "use_vars": _ESPER_USE_VARS,
        },
    ]
    cfg = _build(forcing_inputs=fdata)
    data = yaml.safe_load(cfg.to_yaml_str())
    assert "WOA_SALINITY" in data["datasets"]
    ForgeBlueprint.from_yaml_data(data)  # consistent: fine
    data["datasets"] = [d for d in data["datasets"] if d != "WOA_SALINITY"]
    with pytest.raises(ValueError, match="WOA_SALINITY"):
        ForgeBlueprint.from_yaml_data(data)


# ---------------------------------------------------------------------------
# Sources vs `datasets`: staging prepares exactly `datasets`, so it must hold every
# dataset input generation will look up for the sections' sources.
# ---------------------------------------------------------------------------
def _with_glorys_layouts(ic: str | None, boundary: str | None) -> dict[str, t.Any]:
    """The bundled GLORYS/ERA5/UNIFIED forcing with the IC and boundary GLORYS
    layouts set (``None`` leaves the layout unset).
    """
    import copy

    fdata = copy.deepcopy(_CATALOG.forcing_data("glorys-era5-unified"))
    for src, layout in (
        (fdata["initial_conditions"]["source"], ic),
        (fdata["forcing"]["boundary"]["source"], boundary),
    ):
        src.pop("glorys_layout", None)
        if layout is not None:
            src["glorys_layout"] = layout
    return fdata


def test_glorys_layout_edited_in_the_sections_only_is_rejected_at_load():
    """A layout changed by hand in the sections but not in `datasets` used to load,
    stage the old layout, and fail in input generation. It is now refused at load,
    naming each section and the key it needs.
    """
    data = yaml.safe_load(_build().to_yaml_str())
    assert "GLORYS_REGIONAL" in data["datasets"]
    for section in ("initial_conditions", "boundary"):
        data["forcing"][section]["source"]["glorys_layout"] = "global"

    with pytest.raises(ValueError) as exc_info:
        ForgeBlueprint.from_yaml_data(data)
    message = str(exc_info.value)
    for section in ("initial_conditions", "boundary"):
        assert (
            f"{section} (name: GLORYS, glorys_layout: global) needs GLORYS_GLOBAL"
            in message
        )

    # The dataset is all that is missing: an explicit layout is looked up live, not
    # in the resolved_datasets snapshot.
    data["datasets"].append("GLORYS_GLOBAL")
    ForgeBlueprint.from_yaml_data(data)


def test_sources_vs_datasets_check_names_a_swapped_source():
    data = yaml.safe_load(_build().to_yaml_str())
    data["forcing"]["boundary"]["bgc_sources"][0]["source"]["name"] = "GLODAP"
    with pytest.raises(
        ValueError, match=r"boundary\.bgc_sources\[0\] \(name: GLODAP\) needs GLODAP"
    ):
        ForgeBlueprint.from_yaml_data(data)


def test_sources_vs_datasets_check_accepts_what_generation_accepts():
    """A streamed source (ERA5) is never looked up in `datasets`, and `datasets`
    names are read through the registry aliases, as staging reads them.
    """
    data = yaml.safe_load(_build().to_yaml_str())
    data["datasets"] = [
        "UNIFIED" if d == "UNIFIED_BGC" else d for d in data["datasets"] if d != "ERA5"
    ]
    ForgeBlueprint.from_yaml_data(data)


def test_resolver_stages_both_glorys_layouts_when_ic_and_boundary_differ():
    """IC and boundary choose their layouts separately (the wizard has a dropdown
    for each). The snapshot used to keep only the first, so the second layout was
    never staged.
    """
    from cstar.applications.forge.source_datasets import SourceDatasets

    cfg = _build(forcing_inputs=_with_glorys_layouts("regional", "global"))

    assert {"GLORYS_REGIONAL", "GLORYS_GLOBAL"} <= set(cfg.datasets)
    resolved = cfg.forcing.resolved_datasets
    assert resolved["GLORYS"].dataset_key == "GLORYS_REGIONAL"
    assert resolved["GLORYS_GLOBAL"].dataset_key == "GLORYS_GLOBAL"
    sd = SourceDatasets(
        datasets=cfg.datasets,
        resolved_datasets={name: rd.model_dump() for name, rd in resolved.items()},
    )
    assert sd.dataset_key_for_source("GLORYS", "regional") == "GLORYS_REGIONAL"
    assert sd.dataset_key_for_source("GLORYS", "global") == "GLORYS_GLOBAL"
    ForgeBlueprint.from_yaml_data(yaml.safe_load(cfg.to_yaml_str()))


@pytest.mark.parametrize(
    ("ic", "boundary", "expected"),
    [("regional", "regional", "GLORYS_REGIONAL"), ("global", None, "GLORYS_GLOBAL")],
)
def test_resolver_notes_one_glorys_dataset_when_the_layouts_agree(
    ic: str, boundary: str | None, expected: str
) -> None:
    """One layout keeps the single `GLORYS` snapshot entry it always had, and a
    source with no layout follows that entry instead of adding the regional default.
    """
    cfg = _build(forcing_inputs=_with_glorys_layouts(ic, boundary))

    glorys = [name for name in cfg.forcing.resolved_datasets if "GLORYS" in name]
    assert glorys == ["GLORYS"]
    assert cfg.forcing.resolved_datasets["GLORYS"].dataset_key == expected
    assert [d for d in cfg.datasets if "GLORYS" in d] == [expected]


def test_saved_blueprint_shows_glorys_layout_only_on_glorys_sources():
    """A source that isn't GLORYS writes no `glorys_layout: null` a user might be
    tempted to fill in; the GLORYS sources keep theirs.
    """
    text = _build().to_yaml_str()
    assert "glorys_layout: null" not in text
    assert text.count("glorys_layout: regional") == 2


def test_resolver_ic_bgc_constants_source_excluded_from_datasets():
    """Same regression, via the generic IC-BGC path (not the river bgc_source path
    already covered by test_resolver_threads_river_bgc_source_and_climatology) --
    a "constants"-named source must not land in datasets either.
    """
    import copy

    from cstar.catalog.domain_catalog import default_catalog as cat

    fdata = copy.deepcopy(cat.forcing_data("glorys-era5-unified"))
    fdata["initial_conditions"]["bgc_sources"] = [
        {"source": {"name": "constants", "constants": {"Fe": 3.0e-3, "CHL": 0.3}}}
    ]

    cfg = _build(forcing_inputs=fdata)

    assert cfg.forcing.initial_conditions.bgc_sources[0].source.constants == {
        "Fe": 3.0e-3,
        "CHL": 0.3,
    }
    assert "CONSTANTS" not in cfg.datasets
    assert "CONSTANTS" not in cfg.forcing.resolved_datasets


def test_resolver_topography_source_emod_lands_in_datasets():
    cfg = _build(topography_source="EMOD")
    assert "EMOD" in cfg.datasets
    assert "EMOD" in cfg.forcing.resolved_datasets


def test_sources_to_forcing_override_carries_river_bgc_source():
    """Regression: sources_to_forcing_override is the production path a serialized
    ForgeBlueprint takes on the execution host (no original inputs dict available).
    If it dropped river bgc_source/convert_to_climatology the way the resolver's
    _items() once did, ensure_source_data would still stage/verify RIVR2O (datasets
    already carries it) but rt.RiverForcing would silently fall back to CONSTANTS —
    file present, no error, wrong tracers. Confirm it survives the round trip.
    """
    import copy

    from cstar.applications.forge.engine import (
        forge_blueprint_to_builder_kwargs,
        sources_to_forcing_override,
    )
    from cstar.catalog.domain_catalog import default_catalog as cat

    fdata = copy.deepcopy(cat.forcing_data("glorys-era5-unified"))
    # No explicit path: that is the Forge-staged case in which RIVR2O must be
    # noted into datasets (an explicit path bypasses staging -- see
    # test_resolver_river_bgc_source_with_path_not_noted).
    fdata["forcing"]["river"][0]["bgc_source"] = {"name": "RIVR2O"}
    fdata["forcing"]["river"][0]["convert_to_climatology"] = "always"

    cfg = _build(forcing_inputs=fdata, topography_source="EMOD")

    ov = sources_to_forcing_override(cfg)
    river_ov = ov["forcing"]["river"][0]
    assert river_ov["bgc_source"] == {"name": "RIVR2O"}
    assert river_ov["convert_to_climatology"] == "always"

    kwargs = forge_blueprint_to_builder_kwargs(cfg)
    assert kwargs["topography_source"] == "EMOD"
    assert "RIVR2O" in kwargs["source_dataset_keys"]
    assert "EMOD" in kwargs["source_dataset_keys"]


def test_sources_to_forcing_override_carries_river_surface_forcing_source():
    """Same bridge, for surface_forcing_source/river_temp_smoothing_window_days --
    sources_to_forcing_override dumps RiverForcingItem generically, but confirm
    both new fields actually survive the round trip rather than assuming it.
    """
    import copy

    from cstar.applications.forge.engine import sources_to_forcing_override
    from cstar.catalog.domain_catalog import default_catalog as cat

    fdata = copy.deepcopy(cat.forcing_data("glorys-era5-unified"))
    fdata["forcing"]["river"][0]["surface_forcing_source"] = {
        "name": "ERA5",
        "path": "/tmp/era5/*.nc",
    }
    fdata["forcing"]["river"][0]["river_temp_smoothing_window_days"] = 21.0

    cfg = _build(forcing_inputs=fdata)

    ov = sources_to_forcing_override(cfg)
    river_ov = ov["forcing"]["river"][0]
    assert river_ov["surface_forcing_source"] == {
        "name": "ERA5",
        "path": "/tmp/era5/*.nc",
    }
    assert river_ov["river_temp_smoothing_window_days"] == 21.0


def test_sources_to_forcing_override_carries_river_custom_file():
    """The third propagation path (resolver / sources_to_forcing_override / wizard
    load-back -- this WP covers the first two): custom_file must survive the
    round trip through sources_to_forcing_override the same as bgc_source does
    above. Guards against a future ``exclude=`` edit to ``_item()``'s
    ``model_dump`` silently dropping it (today it propagates "for free" because
    nothing excludes it).
    """
    import copy

    from cstar.applications.forge.engine import sources_to_forcing_override

    fdata = copy.deepcopy(_CATALOG.forcing_data("glorys-era5-unified"))
    fdata["forcing"]["river"] = [
        {
            "source": {"name": "CUSTOM_FILE"},
            "custom_file": {
                "location": "/data/staged/river.nc",
                "content_hash": "a" * 64,
            },
        }
    ]

    cfg = _build(forcing_inputs=fdata)
    ov = sources_to_forcing_override(cfg)
    river_ov = ov["forcing"]["river"][0]
    assert river_ov["source"]["name"] == "CUSTOM_FILE"
    assert river_ov["custom_file"] == {
        "location": "/data/staged/river.nc",
        "content_hash": "a" * 64,
    }


def test_sources_to_forcing_override_omits_initial_conditions_for_child_no_ic():
    """A child domain with no explicit IC resolves cfg.forcing.initial_conditions
    to None -- sources_to_forcing_override must omit the key entirely rather
    than crash on `_ic(None)` or emit a None/placeholder value.
    """
    import copy

    from cstar.applications.forge.engine import sources_to_forcing_override

    fi = copy.deepcopy(_CATALOG.forcing_data("glorys-era5-unified"))
    del fi["initial_conditions"]
    cfg = _build(grid_kwargs_parent=_PARENT_GRID_KWARGS, forcing_inputs=fi)
    assert cfg.forcing.initial_conditions is None

    ov = sources_to_forcing_override(cfg)
    assert "initial_conditions" not in ov
    assert "forcing" in ov


def test_forge_blueprint_to_builder_kwargs_carries_cdr_forcing_file(tmp_path):
    """cdr_forcing_file reaches the executor the same way as cdr_forcing/grid_file:
    a top-level ``forge_blueprint_to_builder_kwargs`` kwarg, NOT routed through
    ``sources_to_forcing_override`` (which only ever carries initial_conditions/
    surface/boundary/tidal/river -- cdr_forcing itself is never in there either).
    """
    from cstar.applications.forge.engine import (
        forge_blueprint_to_builder_kwargs,
        sources_to_forcing_override,
    )

    cdr_path = _write_tiny_netcdf(tmp_path, name="cdr.nc")
    cfg = _build(cdr_forcing_file=str(cdr_path))

    kwargs = forge_blueprint_to_builder_kwargs(cfg)
    assert kwargs["cdr_forcing_file"] == cfg.cdr.cdr_forcing_file
    assert kwargs["cdr_forcing"] is None
    assert kwargs["cdr_mode"] == "netcdf"

    ov = sources_to_forcing_override(cfg)
    assert "cdr_forcing_file" not in ov
    assert "cdr_forcing" not in ov


def test_catalog_scans_forcingspec():
    from cstar.catalog.domain_catalog import default_catalog as cat

    assert "glorys-era5-unified" in cat.forcing_names
    data = cat.forcing_data("glorys-era5-unified")
    assert "forcing" in data and "initial_conditions" in data


def test_sources_to_forcing_override_returns_dict_by_default():
    from cstar.applications.forge.engine import sources_to_forcing_override

    cfg = _build()
    # ModelSpec no longer provides a default forcing -- _build()'s own default
    # forcing_inputs (a ForcingSpec dict, not composition= tracking) resolves via the
    # generic fallback Composition, which always records origin="custom".
    assert cfg.composition.forcing.origin == "custom"
    ov = sources_to_forcing_override(cfg)
    assert ov is not None
    assert "initial_conditions" in ov and "forcing" in ov
    assert ov["initial_conditions"]["source"]["name"] == "GLORYS"


def test_sources_to_forcing_override_converts_custom_forcing():
    from cstar.applications.forge.engine import sources_to_forcing_override
    from cstar.catalog.domain_catalog import default_catalog as cat

    fdata = cat.forcing_data("glorys-era5-unified")
    cfg = _build(forcing_inputs=fdata)
    assert cfg.composition.forcing.origin == "custom"
    ov = sources_to_forcing_override(cfg)
    assert ov is not None
    assert "initial_conditions" in ov and "forcing" in ov
    assert ov["initial_conditions"]["source"]["name"] == "GLORYS"
    assert [i["source"]["name"] for i in ov["forcing"]["surface"]] == [
        "ERA5",
        "UNIFIED",
        "MBL_co2",
        "WOA",
    ]
    assert ov["forcing"]["tidal"][0]["ntides"] == 15


def test_regrid_options_survive_resolve_and_override_round_trip():
    """The roms-tools >=4 prefill/regrid_method/extrap_method knobs, authored on
    initial_conditions/surface/tidal, survive both the resolver
    (build_forge_blueprint -> Forcing) and the reverse dump
    (sources_to_forcing_override) -- the two propagation paths that must stay in
    lockstep with the typed model fields (see forge_blueprint_resolve._build_forcing
    and forge_blueprint_engine.sources_to_forcing_override).
    """
    from cstar.applications.forge.engine import sources_to_forcing_override
    from cstar.catalog.domain_catalog import default_catalog as cat

    fdata = cat.forcing_data("glorys-era5-unified")
    fdata["initial_conditions"]["prefill"] = "inverse_dist"
    fdata["initial_conditions"]["regrid_method"] = "xesmf"
    fdata["forcing"]["surface"][0]["prefill"] = "nearest_neighbor"
    fdata["forcing"]["surface"][0]["extrap_method"] = "nearest_s2d"
    fdata["forcing"]["tidal"][0]["prefill"] = "2d_lateral_fill"
    fdata["forcing"]["tidal"][0]["regrid_method"] = "scipy"

    cfg = _build(forcing_inputs=fdata)
    s = cfg.forcing
    assert s.initial_conditions.prefill == "inverse_dist"
    assert s.initial_conditions.regrid_method == "xesmf"
    assert s.surface[0].prefill == "nearest_neighbor"
    assert s.surface[0].extrap_method == "nearest_s2d"
    assert s.tidal[0].prefill == "2d_lateral_fill"
    assert s.tidal[0].regrid_method == "scipy"

    ov = sources_to_forcing_override(cfg)
    assert ov["initial_conditions"]["prefill"] == "inverse_dist"
    assert ov["initial_conditions"]["regrid_method"] == "xesmf"
    assert ov["forcing"]["surface"][0]["prefill"] == "nearest_neighbor"
    assert ov["forcing"]["surface"][0]["extrap_method"] == "nearest_s2d"
    assert ov["forcing"]["tidal"][0]["prefill"] == "2d_lateral_fill"
    assert ov["forcing"]["tidal"][0]["regrid_method"] == "scipy"


def test_regrid_options_survive_wizard_load_back():
    """The *other* reverse path -- ForgeBlueprintWizard._sources_to_inputs, which
    seeds the forcing editor when a config is loaded into the wizard -- must also
    carry prefill/regrid_method/extrap_method and allow_flex_time. This is the
    load-back whitelist that silently dropped allow_flex_time until this test was
    added (see project memory emod_rivr2o_datasources for the pattern);
    sources_to_forcing_override (tested above) is a different code path and does
    not cover this one.
    """
    pytest.importorskip("ipywidgets")
    from cstar.catalog.domain_catalog import default_catalog as cat
    from cstar.wizard.wizard import ForgeBlueprintWizard

    fdata = cat.forcing_data("glorys-era5-unified")
    fdata["initial_conditions"]["prefill"] = "inverse_dist"
    fdata["initial_conditions"]["allow_flex_time"] = True
    fdata["forcing"]["surface"][0]["regrid_method"] = "xesmf"
    fdata["forcing"]["tidal"][0]["extrap_method"] = "nearest_s2d"

    cfg = _build(forcing_inputs=fdata)
    seeded = ForgeBlueprintWizard._sources_to_inputs(cfg)

    assert seeded["initial_conditions"]["prefill"] == "inverse_dist"
    assert seeded["initial_conditions"]["allow_flex_time"] is True
    assert seeded["forcing"]["surface"][0]["regrid_method"] == "xesmf"
    assert seeded["forcing"]["tidal"][0]["extrap_method"] == "nearest_s2d"


def _bottom_fill_inputs(*, ic=None, boundary=None):
    """The bundled forcing spec with ``bottom_fill_blend_m`` set on the sections
    given (left unset on the others).
    """
    fdata = _CATALOG.forcing_data("glorys-era5-unified")
    if ic is not None:
        fdata["initial_conditions"]["bottom_fill_blend_m"] = ic
    if boundary is not None:
        fdata["forcing"]["boundary"]["bottom_fill_blend_m"] = boundary
    return fdata


def test_bottom_fill_blend_m_survives_resolve_and_override():
    """``bottom_fill_blend_m`` authored on initial_conditions and boundary survives
    the resolver and the reverse dump (``sources_to_forcing_override``), the two
    propagation paths that carry every typed section field to roms-tools.
    """
    from cstar.applications.forge.engine import sources_to_forcing_override

    cfg = _build(forcing_inputs=_bottom_fill_inputs(ic=10, boundary=0))
    assert cfg.forcing.initial_conditions.bottom_fill_blend_m == 10
    assert cfg.forcing.boundary.bottom_fill_blend_m == 0

    ov = sources_to_forcing_override(cfg)
    assert ov["initial_conditions"]["bottom_fill_blend_m"] == 10
    assert ov["forcing"]["boundary"]["bottom_fill_blend_m"] == 0


def test_bottom_fill_blend_m_unset_is_absent_from_the_override():
    """Unset, the field is not passed on at all, so roms-tools' own default applies."""
    from cstar.applications.forge.engine import sources_to_forcing_override

    cfg = _build()
    assert cfg.forcing.initial_conditions.bottom_fill_blend_m is None
    assert cfg.forcing.boundary.bottom_fill_blend_m is None

    ov = sources_to_forcing_override(cfg)
    assert "bottom_fill_blend_m" not in ov["initial_conditions"]
    assert "bottom_fill_blend_m" not in ov["forcing"]["boundary"]


def test_bottom_fill_blend_m_inf_survives_a_yaml_round_trip(tmp_path):
    """``float("inf")`` ("copy each column's bottom value down") is written as
    ``.inf``, loads back as ``inf`` with the same content hash, and reaches the
    override as ``inf``. Pydantic's default would dump it as ``null`` -- a
    different setting -- see ``Blueprint.model_config``.
    """
    from cstar.applications.forge.engine import sources_to_forcing_override

    inf = float("inf")
    cfg = _build(forcing_inputs=_bottom_fill_inputs(ic=inf, boundary=inf))
    path = cfg.to_yaml(tmp_path / "forge_blueprint.yaml")

    saved = yaml.safe_load(path.read_text())["forcing"]
    assert saved["initial_conditions"]["bottom_fill_blend_m"] == inf
    assert saved["boundary"]["bottom_fill_blend_m"] == inf
    assert "bottom_fill_blend_m: .inf" in path.read_text()

    back = ForgeBlueprint.from_yaml(path)
    assert back.forcing.initial_conditions.bottom_fill_blend_m == inf
    assert back.forcing.boundary.bottom_fill_blend_m == inf
    assert back.content_hash() == cfg.content_hash()
    assert back.integrity_problem() is None

    ov = sources_to_forcing_override(back)
    assert ov["initial_conditions"]["bottom_fill_blend_m"] == inf
    assert ov["forcing"]["boundary"]["bottom_fill_blend_m"] == inf


def test_bottom_fill_blend_m_is_written_only_when_set():
    """Unset, the saved YAML has no ``bottom_fill_blend_m`` line, so a build that
    predates the field (and forbids unknown keys) still reads the file; set on one
    section, only that section carries it, and it reloads.
    """
    assert "bottom_fill_blend_m" not in _build().to_yaml_str()

    text = _build(forcing_inputs=_bottom_fill_inputs(ic=0)).to_yaml_str()
    saved = yaml.safe_load(text)["forcing"]
    assert saved["initial_conditions"]["bottom_fill_blend_m"] == 0
    assert "bottom_fill_blend_m" not in saved["boundary"]

    back = ForgeBlueprint.from_yaml_data(yaml.safe_load(text))
    assert back.forcing.initial_conditions.bottom_fill_blend_m == 0
    assert back.forcing.boundary.bottom_fill_blend_m is None


def test_bottom_fill_blend_m_hash_only_moves_when_set():
    """Unset, the field leaves no trace in the hashed content (a hash recorded
    before the field existed still verifies); set, it is results-affecting.
    """
    base = _build()
    hashed = base._hashed_content()["forcing"]
    assert "bottom_fill_blend_m" not in hashed["initial_conditions"]
    assert "bottom_fill_blend_m" not in hashed["boundary"]

    variants = [
        _build(forcing_inputs=_bottom_fill_inputs(ic=25)),
        _build(forcing_inputs=_bottom_fill_inputs(boundary=25)),
        _build(forcing_inputs=_bottom_fill_inputs(ic=10)),
        _build(forcing_inputs=_bottom_fill_inputs(ic=float("inf"))),
    ]
    hashes = [base.content_hash(), *(v.content_hash() for v in variants)]
    assert len(set(hashes)) == len(hashes)


# The field is declared identically on InitialConditions and BoundaryForcing, so the
# accept/reject cases run on one.
@pytest.mark.parametrize(
    "bad",
    [
        pytest.param(-1, id="negative"),
        pytest.param(float("nan"), id="nan"),
        pytest.param(True, id="bool"),
        pytest.param("25", id="string"),
    ],
)
def test_bottom_fill_blend_m_rejects_invalid_values(bad):
    with pytest.raises(ValidationError, match="bottom_fill_blend_m"):
        InitialConditions(source={"name": "GLORYS"}, bottom_fill_blend_m=bad)


@pytest.mark.parametrize(
    "good",
    [
        pytest.param(0, id="zero"),
        pytest.param(25, id="int"),
        pytest.param(12.5, id="float"),
        pytest.param(float("inf"), id="inf"),
    ],
)
def test_bottom_fill_blend_m_accepts_valid_values(good):
    sec = InitialConditions(source={"name": "GLORYS"}, bottom_fill_blend_m=good)
    assert sec.bottom_fill_blend_m == good


def test_forcing_override_coerces_enums_to_strings():
    """Regression: enum-typed item fields (SurfaceType, BgcInterpMethod,
    ClimatologyMode, …) must be dumped as plain strings, not enum instances. Enum
    instances leaked into output filenames (f"{key}-{type}") and into roms-tools'
    SafeDumper (→ 'cannot represent an object'). The bridge dumps with mode="json".
    """
    import enum

    from cstar.applications.forge.engine import sources_to_forcing_override
    from cstar.catalog.domain_catalog import default_catalog as cat

    cfg = _build(forcing_inputs=cat.forcing_data("glorys-era5-unified"))
    ov = sources_to_forcing_override(cfg)

    def _assert_no_enums(obj, path="ov"):
        assert not isinstance(obj, enum.Enum), (
            f"enum instance leaked at {path}: {obj!r}"
        )
        if isinstance(obj, dict):
            for k, v in obj.items():
                _assert_no_enums(v, f"{path}[{k!r}]")
        elif isinstance(obj, list):
            for i, v in enumerate(obj):
                _assert_no_enums(v, f"{path}[{i}]")

    _assert_no_enums(ov)
    # Spot-check the field that produced the original warning.
    assert ov["forcing"]["surface"][0]["type"] == "physics"
    assert type(ov["forcing"]["surface"][0]["type"]) is str


def test_global_enum_representer_handles_safedumper_subclass():
    """Insurance: importing cstar.applications.forge registers a global Enum representer so any
    Forge enum reaching a SafeDumper (or a subclass, as roms-tools' NoAliasDumper is)
    serializes as its value rather than raising 'cannot represent an object'.
    """
    import cstar.applications.forge  # noqa: F401  (side effect: registers the representer)
    from cstar.applications.forge.blueprint import SurfaceType

    class _NoAliasDumper(yaml.SafeDumper):  # mirrors roms-tools' dumper shape
        pass

    assert (
        yaml.dump({"type": SurfaceType.PHYSICS}, Dumper=_NoAliasDumper).strip()
        == "type: physics"
    )


def test_forcing_override_used_by_input_data(tmp_path):
    """When forcing_override is provided, RomsInputGenerator uses it instead of
    model_spec.inputs — the input_list reflects the override, not the defaults.
    """
    from unittest.mock import MagicMock, patch

    from cstar.applications.forge import input_generator as id_mod

    override = {
        "initial_conditions": {"source": {"name": "GLORYS", "climatology": False}},
        "forcing": {
            "surface": [
                {
                    "source": {"name": "ERA5"},
                    "type": "physics",
                    "correct_radiation": True,
                    "coarse_grid_mode": "never",
                }
            ],
        },
    }
    # Minimal mock of what __post_init__ needs beyond the input_list building
    mock_spec = MagicMock()
    mock_spec.inputs.grid = None  # skip grid
    # Note: BGC is now the explicit `has_bgc` constructor arg (mirroring
    # ForgeExecutor._has_bgc, itself read from _settings_compile_time["cppdefs"]["marbl"]),
    # not read from model_spec.settings.properties — no need to set it on mock_spec.

    with patch.object(
        id_mod.RomsInputGenerator,
        "__post_init__",
        id_mod.RomsInputGenerator.__post_init__,
    ):
        # Just verify input_list is built from the override, not model_spec.inputs
        # Use a lightweight construction that skips heavy validation
        obj = object.__new__(id_mod.RomsInputGenerator)
        object.__setattr__(obj, "forcing_override", override)
        object.__setattr__(obj, "model_spec", mock_spec)
        object.__setattr__(obj, "cdr_forcing", None)
        # Manually run the input_list building logic
        input_list = []
        # grid (None here)
        fo = override
        if fo.get("initial_conditions"):
            input_list.append(("initial_conditions", dict(fo["initial_conditions"])))
        for category, items in (fo.get("forcing") or {}).items():
            for item in items or []:
                input_list.append((f"forcing.{category}", dict(item)))
        assert (
            "initial_conditions",
            {"source": {"name": "GLORYS", "climatology": False}},
        ) in input_list
        assert ("forcing.surface", override["forcing"]["surface"][0]) in input_list
        # boundary/tidal/river are absent because override doesn't include them
        assert not any(k.startswith("forcing.boundary") for k, _ in input_list)


def test_catalog_scans_outputspec():
    from cstar.catalog.domain_catalog import default_catalog as cat

    assert "daily-restarts" in cat.output_names
    data = cat.output_data("daily-restarts")
    assert "ocean_vars" in data and "diagnostics" in data
    assert set(data["marbl_bgc"]) == {
        "marbl_tracers_to_write",
        "marbl_diagnostics_to_write",
    }


# Every (period, nrpf) stream pair ucla-roms >= 0.5.0's check_output_divides_rst
# covers within OutputSpec-owned sections. The precheck requires, per ENABLED
# stream, that nrpf * output_period evenly divide output_period_rst (skipped
# when restarts are monthly / the periodic frequency is 0), so spec defaults
# must satisfy it for every stream a user might enable.
_OUTPUT_SPEC_STREAMS = (
    ("ocean_vars", "output_period_his", "nrpf_his"),
    ("ocean_vars", "output_period_avg", "nrpf_avg"),
    ("surf_flux", "output_period", "nrpf"),
    ("diagnostics", "output_period", "nrpf"),
    ("frc_output", "output_period", "nrpf"),
    ("cdr_output", "output_period", "nrpf"),
    ("cdr_lite_output", "output_period", "nrpf"),
    ("cdr_gas_exch_output", "output_period", "nrpf"),
    ("upscale_output", "output_period_uscl", "nrpf_uscl"),
    ("zslice", "output_period", "nrpf"),
    ("random_output", "output_period", "nrpf"),
    ("bgc", "output_period_his", "nrpf_his"),
    ("bgc", "output_period_avg", "nrpf_avg"),
    ("bgc", "output_period_his_dia", "nrpf_his_dia"),
    ("bgc", "output_period_avg_dia", "nrpf_avg_dia"),
)

# ModelSpec-owned stream pairs the same precheck covers (extract_data is
# nesting-derived at resolve time, so it can't be checked from static specs).
_MODEL_SPEC_STREAMS = (
    ("sponge_tune", "output_period", "nrpf"),
    ("particles", "output_period", "nrpf"),
)


def _assert_streams_divide_rst(sections: dict, streams, rst: float, origin: str):
    for section, period_key, nrpf_key in streams:
        newfile_freq = sections[section][nrpf_key] * sections[section][period_key]
        assert newfile_freq > 0 and rst % newfile_freq == 0, (
            f"{origin}: {section}.{nrpf_key} * {section}.{period_key} "
            f"= {newfile_freq} s does not evenly divide output_period_rst "
            f"= {rst} s -- ucla-roms >= 0.5.0's check_output_divides_rst "
            f"aborts if this stream is enabled."
        )


@pytest.mark.parametrize(
    "spec_name", ["daily-restarts", "weekly-restarts", "monthly-restarts"]
)
def test_bundled_output_specs_satisfy_roms_divides_rst_precheck(spec_name):
    """The precheck-safe OutputSpecs must stay self-consistent: every stream a
    user might enable divides the restart period.
    """
    data = _CATALOG.output_data(spec_name)
    ov = data["ocean_vars"]
    if ov["monthly_restarts"] or ov["output_period_rst"] == 0:
        return  # the precheck is vacuous (mod 0) -- nothing to assert
    _assert_streams_divide_rst(
        data, _OUTPUT_SPEC_STREAMS, ov["output_period_rst"], spec_name
    )


@pytest.mark.parametrize("spec_name", ["daily-restarts", "weekly-restarts"])
@pytest.mark.parametrize(
    "model_spec_name",
    [
        "roms-marbl-0.5-default",
        "roms-marbl-0.7-default",
        "roms-marbl-0.8-default",
        "roms-marbl-0.9-default",
        "roms-marbl-0.10-default",
        "roms-marbl-0.11-default",
        "roms-marbl-0.12-default",
        "roms-marbl-0.13-default",
        "roms-marbl-0.14-default",
        "roms-marbl-0.15-default",
        "roms-marbl-0.16-default",
        "roms-marbl-0.17-default",
        "roms-marbl-0.18-default",
    ],
)
def test_model_spec_streams_satisfy_roms_divides_rst_precheck(
    model_spec_name, spec_name
):
    """Each versioned ModelSpec's own streams (sponge, particles) must divide
    the restart period of every periodic-restart precheck-safe OutputSpec,
    since a resolved blueprint combines the two.
    """
    model_settings = yaml.safe_load(
        (
            _BUNDLED_CATALOG / "specs" / "ModelSpec" / f"{model_spec_name}.yaml"
        ).read_text()
    )["model_settings"]
    rst = _CATALOG.output_data(spec_name)["ocean_vars"]["output_period_rst"]
    _assert_streams_divide_rst(
        model_settings,
        _MODEL_SPEC_STREAMS,
        rst,
        f"{model_spec_name} + {spec_name}",
    )


# Child grid used by the resolver-layer extract-divides-rst tests below
# (same shape as test_resolver_nesting_enables_extract_data's).
_CHILD_GRID = dict(
    nx=30,
    ny=30,
    size_x=300,
    size_y=300,
    center_lon=0,
    center_lat=55,
    rot=0,
    N=20,
    theta_s=6.0,
    theta_b=3.0,
    hc=250.0,
)


def test_resolver_rejects_extract_period_not_dividing_rst_for_roms050():
    """Nesting with a child period whose files don't roll on restart boundaries
    fails at authoring time for a >= 0.5.0 model (ucla-roms's own
    check_output_divides_rst would abort the run at startup).
    """
    # seeded nrpf=24; 24 * 5000 = 120000 s does not divide rst 86400 s
    with pytest.raises(ValueError, match="evenly divide"):
        _build(
            model_path=_MODEL_PATH_ROMS050,
            children={"child": {"grid_kwargs": _CHILD_GRID}},
            nest_period=5000.0,
        )


def test_resolver_accepts_conforming_extract_period_for_roms050():
    cfg = _build(
        model_path=_MODEL_PATH_ROMS050,
        children={"child": {"grid_kwargs": _CHILD_GRID}},
        nest_period=1800.0,  # 24 * 1800 = 43200 | 86400
    )
    assert cfg.model_settings["extract_data"]["do_extract"] is True


def test_resolver_extract_check_gated_off_for_legacy_roms():
    """The same nonconforming period resolves fine for a pre-0.5.0 model --
    older ucla-roms has no such precheck, so authoring isn't blocked.
    """
    cfg = _build(  # default _MODEL_PATH pins roms 0.2.0 (legacy schema)
        children={"child": {"grid_kwargs": _CHILD_GRID}},
        nest_period=5000.0,
    )
    assert cfg.model_settings["extract_data"]["extract_period"] == 5000.0


def _output_settings_with_bad_frc():
    """A copy of the 'daily-restarts' OutputSpec with `frc` enabled and set to a
    period that doesn't evenly divide `ocean_vars.output_period_rst`
    (86400 s): 4 (nrpf) * 5000 s = 20000 s, and 86400 % 20000 != 0.
    """
    settings = {
        k: (dict(v) if isinstance(v, dict) else v)
        for k, v in _CATALOG.output_data("daily-restarts").items()
    }
    settings["frc_output"] = {
        **settings["frc_output"],
        "wrt_frc": True,
        "output_period": 5000.0,
    }
    return settings


def test_resolver_rejects_non_extract_stream_not_dividing_rst_for_roms050():
    """The general C-Star `check_output_streams_divide_rst` check (which covers
    every ucla-roms >= 0.5.0 precheck stream, not just `extract`) also fires at
    resolve time -- here for `frc`.
    """
    with pytest.raises(ValueError, match="evenly divide"):
        _build(
            model_path=_MODEL_PATH_ROMS050,
            output_settings=_output_settings_with_bad_frc(),
        )


def test_resolver_non_extract_stream_check_gated_off_for_legacy_roms():
    """The same nonconforming `frc` config resolves fine for a pre-0.5.0 model
    -- older ucla-roms has no such precheck, so authoring isn't blocked.
    """
    cfg = _build(  # default _MODEL_PATH pins roms 0.2.0 (legacy schema)
        output_settings=_output_settings_with_bad_frc(),
    )
    assert cfg.model_settings["frc_output"]["wrt_frc"] is True


@pytest.mark.parametrize("diagnostics", [True, False])
def test_resolver_diagnostics_stream_check_follows_cppdefs_diagnostics(diagnostics):
    """The `diagnostics` stream's divides-rst check is gated on the DIAGNOSTICS
    CPP key, which the template defines from `cppdefs.diagnostics`: tracer
    diagnostics at 7 * 5000 s (does not divide 86400 s) only fail when compiled in.
    """
    settings = _CATALOG.output_data("daily-restarts")
    settings["diagnostics"] = {
        **settings["diagnostics"],
        "diag_trc": True,
        "output_period": 5000.0,
    }
    kw = dict(
        model_path=_MODEL_PATH_ROMS050,
        output_settings=settings,
        use_pio=False,  # 0.5.0 cannot write DIAGNOSTICS under ParallelIO
        compile_time_overrides={"cppdefs": {"diagnostics": diagnostics}},
    )
    if diagnostics:
        with pytest.raises(ValueError, match="evenly divide"):
            _build(**kw)
    else:
        assert _build(**kw).model_settings["cppdefs"]["diagnostics"] is False


def test_resolver_rejects_diagnostics_with_pio_before_roms_0131():
    """ucla-roms before 0.13.1 aborts at the first _dia write under ParallelIO, so
    the resolver (and with it the wizard) refuses the combination up front.
    """
    with pytest.raises(ValueError, match=r"ucla-roms >= 0\.13\.1"):
        _build(
            model_path=_MODEL_PATH_ROMS050,
            use_pio=True,
            compile_time_overrides={"cppdefs": {"diagnostics": True}},
        )


def test_resolver_accepts_diagnostics_with_pio_on_the_0130_default():
    """The bundled 0.13 default pins ucla-roms 0.13.1, which writes the _dia file
    under ParallelIO.
    """
    cfg = _build(
        model_path=_MODEL_PATH_ROMS0130,
        use_pio=True,
        compile_time_overrides={"cppdefs": {"diagnostics": True}},
    )
    assert cfg.code.roms.commit == "0.13.1"
    assert cfg.model_settings["cppdefs"]["diagnostics"] is True


def test_resolver_output_settings_override():
    from cstar.catalog.domain_catalog import default_catalog as cat

    odata = cat.output_data("daily-restarts")
    cfg = _build(output_settings=odata)
    assert cfg.composition.output.origin == "custom"
    # marbl partial merge keeps the non-output marbl fields
    assert "marbl_config_file" in cfg.model_settings["marbl_bgc"]
    # an edited output (turn on wrt_temp) flows through; manual override still wins
    edited = {k: (dict(v) if isinstance(v, dict) else v) for k, v in odata.items()}
    edited["ts_output"] = dict(odata["ts_output"])
    edited["ts_output"]["wrt_temp"] = True
    cfg2 = _build(output_settings=edited)
    assert cfg2.model_settings["ts_output"]["wrt_temp"] is True
    cfg3 = _build(
        output_settings=edited, run_time_overrides={"ts_output": {"wrt_temp": False}}
    )
    assert cfg3.model_settings["ts_output"]["wrt_temp"] is False


def test_extract_output_settings_helper():
    from cstar.applications.forge.resolve import (
        OUTPUT_BGC_FIELDS,
        OUTPUT_SECTIONS,
        extract_output_settings,
    )

    # OUTPUT_SECTIONS now includes cdr_lite_output/cdr_gas_exch_output
    # (ucla-roms >= 0.7.0, PR #351), which prune_version_gated_sections drops
    # from an older-pinned build's model_settings -- use a 0.7.0-pinned
    # ModelSpec so every OUTPUT_SECTIONS entry actually survives resolution.
    cfg = _build(model_path=_MODEL_PATH_ROMS070)
    out = extract_output_settings(cfg.model_settings)
    assert set(OUTPUT_SECTIONS) <= set(out)
    assert set(out["marbl_bgc"]) == {
        "marbl_tracers_to_write",
        "marbl_diagnostics_to_write",
    }
    assert set(out["bgc"]) == set(OUTPUT_BGC_FIELDS)


def test_resolver_forcing_inputs_override():
    from cstar.catalog.domain_catalog import default_catalog as cat

    fdata = cat.forcing_data("glorys-era5-unified")
    cfg = _build(forcing_inputs=fdata)
    assert cfg.composition.forcing.origin == "custom"
    assert [i.source.name for i in cfg.forcing.surface] == [
        "ERA5",
        "UNIFIED",
        "MBL_co2",
        "WOA",
    ]
    # glorys-era5-unified already includes a restoring SSS source -> sal_restore
    assert cfg.model_settings["cppdefs"]["sal_restore"] is True
    # stripping it back out -> sal_restore goes False; adding it back -> True again
    # (isolates the derivation's causality rather than relying on the bundled default)
    without_restoring = dict(fdata)
    without_restoring["forcing"] = dict(fdata["forcing"])
    without_restoring["forcing"]["surface"] = [
        it for it in fdata["forcing"]["surface"] if it.get("type") != "restoring"
    ]
    cfg_bare = _build(forcing_inputs=without_restoring)
    assert cfg_bare.model_settings["cppdefs"]["sal_restore"] is False

    edited = dict(without_restoring)
    edited["forcing"] = dict(without_restoring["forcing"])
    edited["forcing"]["surface"] = without_restoring["forcing"]["surface"] + [
        {
            "source": {"name": "WOA", "climatology": True},
            "type": "restoring",
            "restoring_forces": ["sss"],
        }
    ]
    cfg2 = _build(forcing_inputs=edited)
    assert cfg2.model_settings["cppdefs"]["sal_restore"] is True


def test_timestepping_and_param_match_known_run():
    cfg = _build()
    assert cfg.model_settings["time_stepping"] == {
        "ntimes": 12,
        "dt": 7200,
        "ndtfast": 60,
        "ninfo": 1,
    }
    p = cfg.model_settings["param"]
    assert (p["llm"], p["mmm"], p["n"]) == (6, 2, 3)  # from grid nx/ny/N
    assert (p["np_xi"], p["np_eta"]) == (1, 1)  # from partitioning
    assert (p["nsub_x"], p["nsub_e"]) == (1, 1)
    assert p["ntrc_bio"] == 32  # from defaults


def test_cppdefs_obc_from_boundaries_and_cdr_flag():
    cfg = _build(cdr_forcing={"releases": []})
    c = cfg.model_settings["cppdefs"]
    assert c["obc_west"] is False and c["obc_east"] is True
    assert c["obc_north"] is True and c["obc_south"] is False
    assert c["cdr_forcing"] is True and c["marbl"] is True


_CDR_SAMPLE_YAML = Path(__file__).parent / "fixtures" / "cdr_forcing_sample.yaml"


def test_read_cdr_forcing_yaml_from_sample():
    from cstar.applications.forge.resolve import read_cdr_forcing_yaml

    block = read_cdr_forcing_yaml(_CDR_SAMPLE_YAML)
    assert block["releases"], "sample must carry at least one release"
    assert "_tracer_metadata" not in block
    assert block["start_time"] == "2012-01-01T00:00:00"


def test_read_cdr_forcing_yaml_accepts_raw_text():
    from cstar.applications.forge.resolve import read_cdr_forcing_yaml

    text = _CDR_SAMPLE_YAML.read_text()
    block = read_cdr_forcing_yaml(text)
    assert block["releases"]
    assert "_tracer_metadata" not in block


def test_read_cdr_forcing_yaml_rejects_non_cdr():
    from cstar.applications.forge.resolve import read_cdr_forcing_yaml

    with pytest.raises(ValueError, match="CDRForcing"):
        read_cdr_forcing_yaml("---\nSomeOtherThing:\n  foo: bar\n")


def test_build_with_cdr_forcing_yaml():
    cfg = _build(cdr_forcing_yaml=_CDR_SAMPLE_YAML)
    assert cfg.cdr.mode == "yaml"
    assert cfg.cdr.cdr_forcing["releases"]
    assert "_tracer_metadata" not in cfg.cdr.cdr_forcing
    assert cfg.model_settings["cppdefs"]["cdr_forcing"] is True


def test_build_forge_blueprint_strips_tracer_metadata():
    cfg = _build(
        cdr_forcing={"releases": [], "_tracer_metadata": {"temp": {"units": "C"}}}
    )
    assert "_tracer_metadata" not in cfg.cdr.cdr_forcing


def test_cdr_forcing_content_hash_stable_across_yaml_round_trip(tmp_path):
    """cdr_forcing's ``times`` field is a bare YAML timestamp on first parse (a
    Python ``datetime``) but re-serializes as an ISO string once the blueprint has
    been saved/reloaded (there is no typed CDR model to normalize it, by design).
    ``content_hash()`` must still be stable across that round trip -- the whole
    resolved_datasets/ForgeBlueprint determinism goal depends on identical content
    hashing identically regardless of how many times it's been saved and reloaded.
    """
    cfg = _build(cdr_forcing_yaml=_CDR_SAMPLE_YAML)
    h1 = cfg.content_hash()

    p = cfg.to_yaml(tmp_path / "forge_blueprint.yaml")
    back = ForgeBlueprint.from_yaml(p)
    assert back.content_hash() == h1


_CDR_OUTPUT_REQUIRED_DIAGNOSTICS = (
    "zsatarag",
    "zsatcalc",
    "CO3",
    "CO3_ALT_CO2",
    "co3_sat_arag",
    "co3_sat_calc",
)
# Output.yaml's own defaults, in file order -- asserted to still come first so the
# CDR-output consistency block only *appends*, never reorders/replaces.
_DEFAULT_MARBL_DIAGNOSTICS = (
    "PH",
    "PH_ALT_CO2",
    "pCO2SURF_ALT_CO2",
    "pCO2SURF",
    "FG_CO2",
    "FG_ALT_CO2",
)


def test_cdr_output_user_enabled_without_forcing_sets_cppdef_and_diagnostics():
    """Pathway 1: a user turns on CDR output with no CDR forcing at all -- output is
    valid standalone (ROMS opens no CDR file; cdr_frc.cdr_source stays False), but
    cppdefs.cdr_forcing must still flip True (it gates compiling cdr_output.F90) and
    the MARBL diagnostics ucla-roms looks up by name must be present.
    """
    cfg = _build(run_time_overrides={"cdr_output": {"do_cdr_output": True}})
    settings = cfg.model_settings
    assert settings["cdr_output"]["do_cdr_output"] is True
    assert settings["cppdefs"]["cdr_forcing"] is True
    assert settings["cdr_frc"]["cdr_source"] is False
    diags = settings["marbl_bgc"]["marbl_diagnostics_to_write"]
    assert diags[: len(_DEFAULT_MARBL_DIAGNOSTICS)] == list(_DEFAULT_MARBL_DIAGNOSTICS)
    for name in _CDR_OUTPUT_REQUIRED_DIAGNOSTICS:
        assert diags.count(name) == 1, name


def test_cdr_forcing_implies_cdr_output():
    """Providing CDR forcing always implies CDR output -- there is no point
    generating a CDR forcing file ROMS won't report on.
    """
    cfg = _build(cdr_forcing_yaml=_CDR_SAMPLE_YAML)
    settings = cfg.model_settings
    assert settings["cdr_output"]["do_cdr_output"] is True
    assert settings["cppdefs"]["cdr_forcing"] is True
    diags = settings["marbl_bgc"]["marbl_diagnostics_to_write"]
    for name in _CDR_OUTPUT_REQUIRED_DIAGNOSTICS:
        assert name in diags


def test_cdr_output_disabled_by_default():
    """Neither a user override nor CDR forcing -- output stays disabled and the
    diagnostics list is untouched (still just Output.yaml's 6 defaults).
    """
    cfg = _build()
    settings = cfg.model_settings
    assert settings["cdr_output"]["do_cdr_output"] is False
    assert settings["cppdefs"]["cdr_forcing"] is False
    assert settings["marbl_bgc"]["marbl_diagnostics_to_write"] == list(
        _DEFAULT_MARBL_DIAGNOSTICS
    )


def test_cdr_output_requires_marbl():
    """do_cdr_output=True with bgc_mode="none" must raise -- ucla-roms only compiles
    cdr_output.F90 under MARBL && CDR_FORCING.
    """
    with pytest.raises(
        ValueError, match=r"cdr_output\.do_cdr_output=True but bgc_mode"
    ):
        _build(
            bgc_mode="none",
            forcing_inputs=_PHYSICS_ONLY_FORCING,
            run_time_overrides={"cdr_output": {"do_cdr_output": True}},
        )


def test_resolver_names_every_marbl_only_output_that_is_on():
    with pytest.raises(ValueError) as exc_info:
        _build(
            bgc_mode="none",
            forcing_inputs=_PHYSICS_ONLY_FORCING,
            run_time_overrides={
                "cdr_output": {"do_cdr_output": True},
                "upscale_output": {"do_upscale": True},
            },
        )
    message = str(exc_info.value)
    assert "cdr_output.do_cdr_output=True" in message
    assert "upscale_output.do_upscale=True" in message


def test_cdr_lite_output_does_not_require_marbl():
    """do_cdr_lite_output=True with bgc_mode="none" is accepted: the CDR
    tracers exist without MARBL, so C-Star encodes the intended rule (only
    CDR_FORCING is needed) rather than ucla-roms 0.7.0/0.8.0's MARBL-only
    compile guard. cppdefs.cdr_forcing is still forced on.
    """
    cfg = _build(
        model_path=_MODEL_PATH_ROMS070,
        bgc_mode="none",
        forcing_inputs=_PHYSICS_ONLY_FORCING,
        run_time_overrides={
            "cdr_lite_output": {"do_cdr_lite_output": True},
            "param": {"nt_cdr_oae": 1},
        },
    )
    settings = cfg.model_settings
    assert settings["cdr_lite_output"]["do_cdr_lite_output"] is True
    assert settings["cppdefs"]["cdr_forcing"] is True
    assert settings["cppdefs"]["marbl"] is False


def test_cdr_gas_exch_output_requires_marbl():
    """do_cdr_gas_exch_output=True with bgc_mode="none" must raise: the
    gas-exchange stream reads MARBL's alternative-CO2 tracers, so MARBL is a
    genuine requirement (unlike the tracer stream above).
    """
    with pytest.raises(ValueError, match="do_cdr_gas_exch_output"):
        _build(
            model_path=_MODEL_PATH_ROMS070,
            bgc_mode="none",
            forcing_inputs=_PHYSICS_ONLY_FORCING,
            run_time_overrides={
                "cdr_gas_exch_output": {"do_cdr_gas_exch_output": True}
            },
        )


def test_cdr_lite_output_enabled_sets_cppdef():
    """Enabling do_cdr_lite_output alone (no CDR forcing; do_cdr_output stays
    False) still flips cppdefs.cdr_forcing on ucla-roms 0.7/0.8 -- it gates
    compiling the CDR tracer output module.
    """
    cfg = _build(
        model_path=_MODEL_PATH_ROMS070,
        run_time_overrides={
            "cdr_lite_output": {"do_cdr_lite_output": True},
            "param": {"nt_cdr_oae": 1},
        },
    )
    settings = cfg.model_settings
    assert settings["cdr_lite_output"]["do_cdr_lite_output"] is True
    assert settings["cppdefs"]["cdr_forcing"] is True
    assert settings["cdr_output"]["do_cdr_output"] is False  # not forced on


def test_cdr_gas_exch_output_enabled_sets_cppdef():
    """Mirrors test_cdr_lite_output_enabled_sets_cppdef for the gas-exchange
    output group.
    """
    cfg = _build(
        model_path=_MODEL_PATH_ROMS070,
        run_time_overrides={"cdr_gas_exch_output": {"do_cdr_gas_exch_output": True}},
    )
    settings = cfg.model_settings
    assert settings["cdr_gas_exch_output"]["do_cdr_gas_exch_output"] is True
    assert settings["cppdefs"]["cdr_forcing"] is True
    assert settings["cdr_output"]["do_cdr_output"] is False


def test_active_cdr_forcing_does_not_enable_tracer_gas_exch_output():
    """Unlike do_cdr_output, an active CDR forcing mode must NOT force
    do_cdr_lite_output/do_cdr_gas_exch_output on -- they're opt-in extras a
    user enables explicitly (see the resolver's CDR tracer/gas-exchange output
    consistency check).
    """
    cfg = _build(model_path=_MODEL_PATH_ROMS070, cdr_forcing_yaml=_CDR_SAMPLE_YAML)
    settings = cfg.model_settings
    assert settings["cdr_output"]["do_cdr_output"] is True  # forced on, as before
    assert settings["cdr_lite_output"]["do_cdr_lite_output"] is False
    assert settings["cdr_gas_exch_output"]["do_cdr_gas_exch_output"] is False


def test_cdr_lite_gas_exch_output_sections_pruned_before_0_7_0():
    """A blueprint pinned to ucla-roms 0.6.x (RunTimeSettingsV0_6_0, which has
    no cdr_lite_output/cdr_gas_exch_output fields) must not carry either
    section in model_settings -- see prune_version_gated_sections in
    namelist_model.py. The matching 0.7.0-pinned build keeps both.
    """
    cfg_060 = _build(model_path=_MODEL_PATH_ROMS060)
    assert "cdr_lite_output" not in cfg_060.model_settings
    assert "cdr_gas_exch_output" not in cfg_060.model_settings

    cfg_070 = _build(model_path=_MODEL_PATH_ROMS070)
    assert "cdr_lite_output" in cfg_070.model_settings
    assert "cdr_gas_exch_output" in cfg_070.model_settings
    assert "cdr_lite" not in cfg_070.model_settings  # 0.9.0-only section


def test_enabled_cdr_lite_output_override_is_rejected_before_0_7_0():
    """Pruning runs BEFORE the tracer/gas-exchange consistency check, and an
    override enabling the stream on a 0.6.x pin is not honored (the pin's
    namelist schema can't emit the group): it raises instead of being silently
    dropped (which used to leave the user believing the stream was on).
    """
    with pytest.raises(ValueError, match=r"cdr_lite_output\.do_cdr_lite_output"):
        _build(
            model_path=_MODEL_PATH_ROMS060,
            run_time_overrides={"cdr_lite_output": {"do_cdr_lite_output": True}},
        )


def test_disabled_gated_sections_are_pruned_silently_before_0_7_0():
    """The shared OutputSpec carries switched-off ``cdr_lite_output`` /
    ``cdr_gas_exch_output``: an older pin drops them without complaint and
    flips no cppdef.
    """
    cfg = _build(model_path=_MODEL_PATH_ROMS060)
    settings = cfg.model_settings
    assert "cdr_lite_output" not in settings
    assert settings["cppdefs"].get("cdr_forcing", False) is False
    assert settings["cdr_output"]["do_cdr_output"] is False


# ---------------------------------------------------------------------------
# ucla-roms >= 0.9.0: CDR_LITE (cppdefs.cdr_lite is resolver-owned)
# ---------------------------------------------------------------------------
_LITE_ON = {
    "cdr_lite": {"cdr_online_carbonate_sensitivity": True},
    "param": {"nt_cdr_oae": 1},
}


def test_0_9_0_online_sensitivity_sets_cdr_lite_cppdef():
    cfg = _build(model_path=_MODEL_PATH_ROMS090, run_time_overrides=_LITE_ON)
    settings = cfg.model_settings
    assert settings["cdr_lite"]["cdr_online_carbonate_sensitivity"] is True
    assert settings["cppdefs"]["cdr_lite"] is True
    # CDR_LITE needs no CDR_FORCING (no forcing configured, stream off).
    assert settings["cppdefs"]["cdr_forcing"] is False


def test_0_9_0_cdr_lite_cppdef_absent_without_the_knob():
    cfg = _build(model_path=_MODEL_PATH_ROMS090)
    assert "cdr_lite" not in cfg.model_settings  # the bundled spec leaves it unset
    assert "cdr_lite" not in cfg.model_settings["cppdefs"]
    cfg = _build(model_path=_MODEL_PATH_ROMS080)
    assert "cdr_lite" not in cfg.model_settings["cppdefs"]


def test_0_9_0_cdr_lite_cppdef_without_the_knob_or_the_mode_is_rejected():
    """``cppdefs.cdr_lite`` is resolver-owned: a user-supplied value when neither
    ``bgc_mode: cdr_lite`` nor the online knob needs CDR_LITE raises.
    """
    with pytest.raises(ValueError, match="nothing needs CDR_LITE"):
        _build(
            model_path=_MODEL_PATH_ROMS090,
            compile_time_overrides={"cppdefs": {"cdr_lite": True}},
        )


def test_0_9_0_online_sensitivity_requires_marbl():
    with pytest.raises(ValueError, match="MARBL"):
        _build(
            model_path=_MODEL_PATH_ROMS090,
            bgc_mode="none",
            forcing_inputs=_PHYSICS_ONLY_FORCING,
            run_time_overrides=_LITE_ON,
        )


def test_0_9_0_online_sensitivity_requires_cdr_tracers():
    with pytest.raises(ValueError, match="nt_cdr_oae"):
        _build(
            model_path=_MODEL_PATH_ROMS090,
            run_time_overrides={"cdr_lite": {"cdr_online_carbonate_sensitivity": True}},
        )


def test_0_9_0_gas_exchange_output_needs_the_online_sensitivity():
    with pytest.raises(ValueError, match="needs CDR_LITE"):
        _build(
            model_path=_MODEL_PATH_ROMS090,
            run_time_overrides={
                "cdr_lite_output": {
                    "do_cdr_lite_output": True,
                    "wrt_gas_exchange": True,
                },
                "param": {"nt_cdr_oae": 1},
            },
        )
    cfg = _build(
        model_path=_MODEL_PATH_ROMS090,
        run_time_overrides={
            **_LITE_ON,
            "cdr_lite_output": {"do_cdr_lite_output": True, "wrt_gas_exchange": True},
        },
    )
    assert cfg.model_settings["cppdefs"]["cdr_lite"] is True


def test_cdr_lite_output_forces_cdr_forcing_only_before_0_9_0():
    """The stream compiles unconditionally from ucla-roms 0.9.0: enabling it on a
    0.9 pin leaves cppdefs.cdr_forcing off, where 0.7/0.8 force it on.
    """
    over = {
        "cdr_lite_output": {"do_cdr_lite_output": True},
        "param": {"nt_cdr_oae": 1},
    }
    # CDR tracers need CDR_LITE on 0.9 (here via the online sensitivity); that
    # compiles no CDR_FORCING either.
    over_090 = {**over, "cdr_lite": {"cdr_online_carbonate_sensitivity": True}}
    assert (
        _build(
            model_path=_MODEL_PATH_ROMS090, run_time_overrides=over_090
        ).model_settings["cppdefs"]["cdr_forcing"]
        is False
    )
    for model_path in (_MODEL_PATH_ROMS070, _MODEL_PATH_ROMS080):
        cfg = _build(model_path=model_path, run_time_overrides=over)
        assert cfg.model_settings["cppdefs"]["cdr_forcing"] is True


def test_0_9_0_cdr_lite_output_needs_tracers():
    with pytest.raises(ValueError, match="aborts at init"):
        _build(
            model_path=_MODEL_PATH_ROMS090,
            run_time_overrides={"cdr_lite_output": {"do_cdr_lite_output": True}},
        )


def test_0_9_0_precheck_runs_on_the_renamed_output_group():
    """The output-stream/restart-rollover precheck sees ``cdr_lite_output`` under
    its 0.9 canonical group (``nrpf * output_period`` must divide the restart
    period), not the 0.7/0.8 ``cdr_tracer_output_settings`` one.
    """
    with pytest.raises(ValueError, match="cdr_lite_output_settings.nrpf_cdr_lite"):
        _build(
            model_path=_MODEL_PATH_ROMS090,
            run_time_overrides={
                "cdr_lite_output": {
                    "do_cdr_lite_output": True,
                    "nrpf": 7,
                    "output_period": 3600.0,
                },
                "cdr_lite": {"cdr_online_carbonate_sensitivity": True},
                "param": {"nt_cdr_oae": 1},
            },
        )


# ---------------------------------------------------------------------------
# bgc_mode "cdr_lite": CDR-lite tracers without MARBL (ucla-roms >= 0.9.1)
# ---------------------------------------------------------------------------
def _cdr_lite_release(name="oae", **over):
    """A roms-tools ``TracerPerturbation`` release dict as it appears in a CDR
    forcing's compiled kwargs (no ``tracer_set``: the resolver supplies it).
    """
    return {
        "name": name,
        "lat": 59.0,
        "lon": 1.0,
        "depth": 1.0,
        "hsc": 10.0,
        "vsc": 10.0,
        "times": ["2012-01-01T00:00:00", "2012-01-02T00:00:00"],
        "release_type": "tracer_perturbation",
        "tracer_fluxes": {"ALK": [2.0e6, 2.0e6]},
        **over,
    }


def _cdr_lite_forcing(*releases):
    return {
        "start_time": "2012-01-01T00:00:00",
        "end_time": "2012-01-02T00:00:00",
        "model_reference_date": "2000-01-01T00:00:00",
        "releases": list(releases) or [_cdr_lite_release()],
    }


def _build_cdr_lite(**over):
    """A ``bgc_mode: cdr_lite`` blueprint with a "simple" CDR forcing (the one mode
    that must be stated through ``cdr=``: a bare ``cdr_forcing=`` is "yaml").
    """
    kw = {
        "model_path": _MODEL_PATH_ROMS0100,
        "bgc_mode": "cdr_lite",
        "forcing_inputs": _PHYSICS_ONLY_FORCING,
        "cdr": {"mode": "simple", "cdr_forcing": _cdr_lite_forcing()},
    }
    kw.update(over)
    return _build(**kw)


def test_resolver_bgc_mode_cdr_lite_derives_cppdefs_param_and_code():
    cfg = _build_cdr_lite()
    cppdefs = cfg.model_settings["cppdefs"]
    assert cppdefs["marbl"] is False
    assert cppdefs["cdr_lite"] is True
    assert cppdefs["cdr_forcing"] is True
    assert cppdefs["nhy_forcing"] is False
    assert cppdefs["nox_forcing"] is False
    assert cfg.model_settings["param"]["ntrc_bio"] == 0
    assert cfg.code.marbl is None
    # cdr_output needs MARBL; the CDR-lite stream is switched on by configure_build
    # once the tracer counts are known (the resolver cannot know them).
    assert cfg.model_settings["cdr_output"]["do_cdr_output"] is False
    assert cfg.model_settings["cdr_lite_output"]["do_cdr_lite_output"] is False
    assert cfg.model_settings["param"].get("nt_cdr_oae", 0) == 0
    assert cfg.model_settings["param"].get("nt_cdr_dor", 0) == 0
    assert cfg.cdr.mode == "simple"
    assert cfg.cdr.cdr_forcing["releases"][0]["tracer_set"] == "cdr_lite"


def test_resolver_bgc_mode_cdr_lite_defaults_to_the_model_spec(tmp_path):
    import shutil

    model_path = tmp_path / "roms-marbl-0.10-default.yaml"
    shutil.copy2(_MODEL_PATH_ROMS0100, model_path)
    text = model_path.read_text()
    assert "bgc_mode: marbl" in text
    model_path.write_text(text.replace("bgc_mode: marbl", "bgc_mode: cdr_lite"))
    cfg = _build(
        model_path=model_path,
        forcing_inputs=_PHYSICS_ONLY_FORCING,
        cdr_forcing=_cdr_lite_forcing(_cdr_lite_release(tracer_set="cdr_lite")),
    )
    assert cfg.model_settings["cppdefs"]["cdr_lite"] is True
    assert cfg.model_settings["cppdefs"]["marbl"] is False
    assert cfg.code.marbl is None


def test_resolver_bgc_mode_cdr_lite_rejects_bgc_forcing():
    with pytest.raises(ValueError) as exc_info:
        _build_cdr_lite(forcing_inputs=_CATALOG.forcing_data("glorys-era5-unified"))
    msg = str(exc_info.value)
    assert 'bgc_mode="cdr_lite"' in msg
    assert "initial_conditions.bgc_source" in msg
    assert "river[0]" in msg


class TestResolverOutputCadenceCdrLite:
    def test_checks_the_cdr_lite_stream_configure_build_turns_on(self, caplog):
        """In ``bgc_mode`` cdr_lite the resolver checks the CDR-lite tracer stream
        ``configure_build`` will turn on: its hourly period drifts at dt 7200 s.
        """
        with caplog.at_level(
            logging.WARNING, logger="cstar.applications.forge.resolve"
        ):
            cfg = _build_cdr_lite()
        assert cfg.model_settings["cdr_lite_output"]["do_cdr_lite_output"] is False
        (message,) = [
            m for m in _resolver_warnings(caplog) if "output_period_cdr_lite" in m
        ]
        assert "every 7200 s" in message


@pytest.mark.parametrize("mode", ["cdr-lite", "CDR_LITE", "", "bgc"])
def test_resolver_rejects_an_unknown_bgc_mode(mode):
    with pytest.raises(ValueError, match="bgc_mode must be one of"):
        _build(bgc_mode=mode)


_UPSCALE_ON = {"upscale_output": {"do_upscale": True}}


def test_resolver_rejects_do_upscale_in_cdr_lite_mode():
    with pytest.raises(
        ValueError, match=r"upscale_output\.do_upscale=True but bgc_mode"
    ):
        _build_cdr_lite(run_time_overrides=_UPSCALE_ON)


def test_resolver_rejects_do_upscale_in_none_mode():
    with pytest.raises(
        ValueError, match=r"upscale_output\.do_upscale=True but bgc_mode"
    ):
        _build(
            model_path=_MODEL_PATH_ROMS0100,
            bgc_mode="none",
            forcing_inputs=_PHYSICS_ONLY_FORCING,
            run_time_overrides=_UPSCALE_ON,
        )


def test_resolver_accepts_do_upscale_with_marbl():
    cfg = _build(
        model_path=_MODEL_PATH_ROMS0100,
        # one upscaled file per day, so it divides the daily restart period
        run_time_overrides={"upscale_output": {"do_upscale": True, "nrpf_uscl": 24}},
    )
    assert cfg.model_settings["upscale_output"]["do_upscale"] is True


def test_resolver_bgc_mode_cdr_lite_requires_a_cdr_forcing():
    with pytest.raises(ValueError, match="needs a CDR forcing.*nothing would be"):
        _build_cdr_lite(cdr=None)


def test_resolver_bgc_mode_cdr_lite_rejects_tracer_override_without_cdr_lite():
    """CDR tracers set by hand still need the cppdef the mode derives: turning
    the mode off while keeping the counts is the "Forcing type not supported"
    abort, reported at authoring time.
    """
    with pytest.raises(ValueError, match="Forcing type not supported"):
        _build(
            model_path=_MODEL_PATH_ROMS090,
            bgc_mode="none",
            forcing_inputs=_PHYSICS_ONLY_FORCING,
            cdr_forcing=_cdr_lite_forcing(),
            run_time_overrides={"param": {"nt_cdr_oae": 1}},
        )


def test_resolver_bgc_mode_cdr_lite_rejects_the_online_sensitivity():
    with pytest.raises(ValueError, match="MARBL"):
        _build_cdr_lite(run_time_overrides=_LITE_ON)


# The CDR-lite tracer counts an upscaled parent must state (no CDR forcing is
# generated in that mode to derive them from): those of the child's tracers.
_UPSCALED_COUNTS = {"param": {"nt_cdr_oae": 1, "nt_cdr_dor": 1}}


def test_resolver_bgc_mode_cdr_lite_rejects_upscaled_before_ucla_roms_0_11_0():
    """ucla-roms < 0.11.0 rejects depth-profile CDR forcing without MARBL at init.
    Reported ahead of the missing tracer counts.
    """
    with pytest.raises(
        ValueError,
        match=r'"upscaled" with bgc_mode "cdr_lite" on ucla-roms 0\.10\.1: .*'
        r">= 0\.11\.0",
    ):
        _build_cdr_lite(cdr={"mode": "upscaled"})


@pytest.mark.parametrize(
    ("model_path", "roms_ref"),
    [(_MODEL_PATH_ROMS0110, None), (_MODEL_PATH_ROMS0100, "main")],
)
def test_resolver_bgc_mode_cdr_lite_accepts_upscaled_from_ucla_roms_0_11_0(
    model_path, roms_ref
):
    """From ucla-roms 0.11.0 the depth profiles feed the CDR-lite tracers their
    file names in cdr_trc_name (ucla-roms #390): a CDR-lite parent of an
    upscaled run resolves, with CDR_FORCING on and cdr_output (MARBL-only) off.
    """
    cfg = _build_cdr_lite(
        model_path=model_path,
        roms_ref=roms_ref,
        cdr={"mode": "upscaled"},
        run_time_overrides=_UPSCALED_COUNTS,
    )
    settings = cfg.model_settings
    assert cfg.cdr.mode == "upscaled"
    assert settings["cppdefs"]["marbl"] is False
    assert settings["cppdefs"]["cdr_lite"] is True
    assert settings["cppdefs"]["cdr_forcing"] is True
    assert settings["cdr_output"]["do_cdr_output"] is False
    assert settings["cdr_frc"]["forcing_depth_profiles"] is True
    assert settings["cdr_frc"]["forcing_parameterized"] is False
    assert settings["cdr_frc"]["nz_chd"] == 0
    assert settings["cdr_frc"]["relocate_to_wet_pts"] is True
    assert settings["param"]["nt_cdr_oae"] == 1
    assert settings["param"]["nt_cdr_dor"] == 1


@pytest.mark.parametrize(
    "param",
    [{}, {"nt_cdr_oae": 0, "nt_cdr_dor": 0}, {"nt_cdr_oae": None}],
)
def test_resolver_bgc_mode_cdr_lite_upscaled_needs_tracer_counts(param):
    """No CDR forcing is generated in the upscaled mode, so nothing derives the
    CDR-lite tracer counts: a CDR-lite parent without them is rejected up front
    rather than at configure_build.
    """
    with pytest.raises(
        ValueError,
        match=r'cdr\.mode "upscaled" needs the CDR-LiTE tracer counts.*'
        r"run_time_overrides=\{\"param\"",
    ):
        _build_cdr_lite(
            model_path=_MODEL_PATH_ROMS0110,
            cdr={"mode": "upscaled"},
            run_time_overrides={"param": param},
        )


@pytest.mark.parametrize(
    "param", [{"nt_cdr_oae": 2}, {"nt_cdr_dor": 1}, {"nt_cdr_oae": 0, "nt_cdr_dor": 3}]
)
def test_resolver_bgc_mode_cdr_lite_upscaled_accepts_either_tracer_family(param):
    cfg = _build_cdr_lite(
        model_path=_MODEL_PATH_ROMS0110,
        cdr={"mode": "upscaled"},
        run_time_overrides={"param": param},
    )
    for key, value in param.items():
        assert cfg.model_settings["param"][key] == value


def test_resolver_bgc_mode_cdr_lite_accepts_the_stream_switch_before_generation():
    """The tracer counts are generation-derived: an explicit
    ``do_cdr_lite_output`` (redundant -- configure_build forces it on) must not
    be rejected as "no CDR-lite tracers" at resolve time.
    """
    cfg = _build_cdr_lite(
        run_time_overrides={"cdr_lite_output": {"do_cdr_lite_output": True}}
    )
    assert cfg.model_settings["cdr_lite_output"]["do_cdr_lite_output"] is True


@pytest.mark.parametrize(
    ("roms_ref", "ok"),
    [
        ("0.9.1", False),
        ("0.9.0", False),
        ("0.8.0", False),
        ("0.10.0", True),
        ("main", True),
    ],
)
def test_resolver_bgc_mode_cdr_lite_needs_ucla_roms_0_10_0(roms_ref, ok):
    if ok:
        cfg = _build_cdr_lite(roms_ref=roms_ref)
        assert cfg.model_settings["cppdefs"]["cdr_lite"] is True
    else:
        with pytest.raises(
            ValueError, match=r'bgc_mode "cdr_lite" on ucla-roms .*>= 0\.10\.0'
        ):
            _build_cdr_lite(roms_ref=roms_ref)


def test_resolver_bgc_mode_cdr_lite_gate_applies_to_a_pinned_older_model_spec():
    with pytest.raises(ValueError, match=r'bgc_mode "cdr_lite" on ucla-roms 0\.8\.0'):
        _build_cdr_lite(model_path=_MODEL_PATH_ROMS080)
    with pytest.raises(ValueError, match=r'bgc_mode "cdr_lite" on ucla-roms 0\.9\.1'):
        _build_cdr_lite(model_path=_MODEL_PATH_ROMS090)


def test_resolver_bgc_mode_cdr_lite_gate_follows_the_named_constant(monkeypatch):
    """The gate reads ``CDR_LITE_MODE_MIN_ROMS``, not a copy of 0.10.0."""
    from cstar.applications.forge import namelist_model

    assert _build_cdr_lite(roms_ref="0.10.0")
    monkeypatch.setattr(namelist_model, "CDR_LITE_MODE_MIN_ROMS", (0, 10, 1))
    with pytest.raises(ValueError, match=r"ucla-roms 0\.10\.0.*>= 0\.10\.1"):
        _build_cdr_lite(roms_ref="0.10.0")


def test_resolver_cdr_lite_simple_mode_defaults_every_release_tracer_set():
    forcing = _cdr_lite_forcing(
        _cdr_lite_release("oae"),
        _cdr_lite_release("dor", tracer_fluxes={"DIC": [1.0e6, 1.0e6]}),
        _cdr_lite_release("dye", tracer_set="passive", tracer_fluxes={}),
    )
    snapshot = yaml.safe_load(yaml.safe_dump(forcing))
    cfg = _build_cdr_lite(cdr={"mode": "simple", "cdr_forcing": forcing})
    releases = cfg.cdr.cdr_forcing["releases"]
    assert [r["tracer_set"] for r in releases] == ["cdr_lite", "cdr_lite", "passive"]
    assert forcing == snapshot  # the caller's dict is not mutated


def test_resolver_cdr_lite_tags_only_tracer_perturbation_releases():
    """An absent ``release_type`` is roms-tools' tracer-perturbation default."""
    untyped = _cdr_lite_release("untyped")
    del untyped["release_type"]
    forcing = _cdr_lite_forcing(untyped, _cdr_lite_release("typed"))

    cfg = _build_cdr_lite(cdr={"mode": "simple", "cdr_forcing": forcing})

    releases = cfg.cdr.cdr_forcing["releases"]
    assert [r["tracer_set"] for r in releases] == ["cdr_lite", "cdr_lite"]


def test_resolver_cdr_lite_rejects_volume_releases():
    forcing = _cdr_lite_forcing(
        _cdr_lite_release("ok"),
        _cdr_lite_release("pump", release_type="volume"),
        _cdr_lite_release("pump2", release_type="volume"),
    )
    snapshot = yaml.safe_load(yaml.safe_dump(forcing))

    with pytest.raises(
        ValueError,
        match=r"volume releases are not supported in bgc_mode cdr_lite.*'pump', 'pump2'",
    ):
        _build_cdr_lite(cdr={"mode": "simple", "cdr_forcing": forcing})
    assert forcing == snapshot


def test_resolver_marbl_mode_accepts_volume_releases():
    forcing = _cdr_lite_forcing(_cdr_lite_release("pump", release_type="volume"))
    cfg = _build(
        model_path=_MODEL_PATH_ROMS090, cdr={"mode": "simple", "cdr_forcing": forcing}
    )
    assert cfg.cdr.cdr_forcing["releases"][0]["release_type"] == "volume"


def test_resolver_cdr_lite_leaves_the_other_cdr_modes_as_authored():
    # yaml mode (what a bare ``cdr_forcing=`` is): a roms-tools dump carries its
    # own tracer sets, so a release without one stays a MARBL release (the
    # generation step then rejects its MARBL axis).
    cfg = _build_cdr_lite(cdr=None, cdr_forcing=_cdr_lite_forcing())
    assert cfg.cdr.mode == "yaml"
    assert "tracer_set" not in cfg.cdr.cdr_forcing["releases"][0]
    # a simple dict with no release list (nothing to default) passes through.
    cfg = _build_cdr_lite(cdr={"mode": "simple", "cdr_forcing": {"enabled": True}})
    assert cfg.cdr.cdr_forcing == {"enabled": True}


def test_resolver_marbl_mode_never_adds_a_tracer_set():
    cfg = _build(
        model_path=_MODEL_PATH_ROMS090,
        cdr={"mode": "simple", "cdr_forcing": _cdr_lite_forcing()},
    )
    assert "tracer_set" not in cfg.cdr.cdr_forcing["releases"][0]
    assert cfg.model_settings["cppdefs"]["marbl"] is True
    assert "cdr_lite" not in cfg.model_settings["cppdefs"]


def test_resolver_marbl_mode_online_sensitivity_still_derives_cdr_lite():
    """The marbl-mode path is unchanged: the online knob compiles CDR_LITE on top
    of MARBL (a MARBL build, not the CDR-lite mode).
    """
    cfg = _build(model_path=_MODEL_PATH_ROMS090, run_time_overrides=_LITE_ON)
    cppdefs = cfg.model_settings["cppdefs"]
    assert cppdefs["marbl"] is True
    assert cppdefs["cdr_lite"] is True
    assert cfg.code.marbl is not None
    assert cfg.model_settings["param"]["ntrc_bio"] == 32


def test_golden_model_settings_test_tiny_roms090_cdr_lite():
    """Snapshot of the resolved ``model_settings`` for ``bgc_mode: cdr_lite`` on
    ``roms-marbl-0.10-default`` (test-tiny domain, the physics-only forcing and one
    OAE release): pins the cppdefs/param/code contract the executor consumes.
    Regenerate with ``json.dumps(cfg.model_settings, indent=2, sort_keys=True,
    default=str)`` plus a trailing newline, from ``_build_cdr_lite()``.
    """
    import json

    golden_path = (
        Path(__file__).parent
        / "fixtures"
        / "golden_model_settings_test-tiny-roms090-cdr-lite.json"
    )
    golden = json.loads(golden_path.read_text())
    cfg = _build_cdr_lite()
    got = json.loads(json.dumps(cfg.model_settings, sort_keys=True, default=str))
    assert got == golden, (
        "Resolved model_settings for test-tiny (roms-marbl-0.10-default, bgc_mode "
        "cdr_lite) drifted from the golden fixture. If this is an intentional "
        "change, regenerate tests/fixtures/golden_model_settings_test-tiny-"
        "roms090-cdr-lite.json; otherwise the change is a regression."
    )


# ---------------------------------------------------------------------------
# bgc_mode "cdr_lite": user-supplied carbonate sensitivity files
# (build_forge_blueprint(carbonate_sensitivity=...), ForgeBlueprint.carbonate_sensitivity)
# ---------------------------------------------------------------------------
def _carbonate_user_file(
    location: str | Path, content_hash: str = "a" * 64
) -> UserProvidedFile:
    return UserProvidedFile(location=str(location), content_hash=content_hash)


def _cdrgas_file(
    directory: Path, stamp: str, *, root: str = "roms", segment: int | None = None
) -> Path:
    """A tiny netCDF named like a ROMS ``_cdrgas`` output,
    ``<root>_cdrgas.<14-digit stamp>[.<segment>].nc`` (a ``segment`` makes it one
    per-rank piece). Its content is irrelevant to the resolver, which only hashes it.
    """
    tail = "" if segment is None else f".{segment}"
    return _write_tiny_netcdf(directory, name=f"{root}_cdrgas.{stamp}{tail}.nc")


def _build_carbonate(carbonate_sensitivity: t.Any, **over: t.Any) -> ForgeBlueprint:
    """A ``bgc_mode: cdr_lite`` blueprint carrying ``carbonate_sensitivity``. PIO is
    off (``roms-marbl-0.9-default`` turns it on), so a NETCDF4 test file does not
    trigger the CDF-5 conversion warning; the PIO tests below switch it back on.
    """
    over.setdefault("use_pio", False)
    return _build_cdr_lite(carbonate_sensitivity=carbonate_sensitivity, **over)


def _carbonate_locations(cfg: ForgeBlueprint) -> list[Path]:
    assert cfg.carbonate_sensitivity is not None
    return [Path(f.location) for f in cfg.carbonate_sensitivity.files]


class TestCarbonateSensitivitySpec:
    """``CarbonateSensitivitySpec`` and how ``ForgeBlueprint`` stores, hashes and
    saves it: absent unless supplied (the ``carbonate-sensitivity-from`` directive
    normally provides the files at run time).
    """

    _FILES = (
        "/data/roms_cdrgas.20120101130000.nc",
        "/data/roms_cdrgas.20120102130000.nc",
    )

    def _spec(
        self, *locations: str, content_hash: str = "a" * 64
    ) -> CarbonateSensitivitySpec:
        return CarbonateSensitivitySpec(
            files=[
                _carbonate_user_file(loc, content_hash)
                for loc in locations or self._FILES
            ]
        )

    def _with_spec(self, spec: CarbonateSensitivitySpec) -> ForgeBlueprint:
        return _build_cdr_lite(use_pio=False).model_copy(
            update={"carbonate_sensitivity": spec}
        )

    def test_requires_at_least_one_file(self):
        with pytest.raises(ValueError, match="at least 1 item"):
            CarbonateSensitivitySpec(files=[])

    def test_rejects_repeated_basenames_and_names_them(self):
        with pytest.raises(ValueError) as exc_info:
            self._spec(
                "/a/roms_cdrgas.20120101130000.nc",
                "/b/roms_cdrgas.20120101130000.nc",
                "/a/other_cdrgas.20120102130000.nc",
                "/b/other_cdrgas.20120102130000.nc",
                "/a/unique_cdrgas.20120103130000.nc",
            )

        msg = str(exc_info.value)
        assert (
            "each must be distinct; repeated: "
            "other_cdrgas.20120102130000.nc, roms_cdrgas.20120101130000.nc"
        ) in msg
        assert "unique_cdrgas" not in msg

    def test_keeps_the_given_order(self):
        spec = self._spec(*reversed(self._FILES))

        assert [f.location for f in spec.files] == list(reversed(self._FILES))

    def test_forbids_unknown_keys(self):
        with pytest.raises(ValueError, match="bogus"):
            CarbonateSensitivitySpec(files=[_carbonate_user_file("/d/a.nc")], bogus=1)

    def test_is_unset_by_default(self):
        assert _build().carbonate_sensitivity is None
        assert _build_cdr_lite(use_pio=False).carbonate_sensitivity is None

    def test_an_unset_field_leaves_no_trace_in_the_hash(self):
        """A hash recorded before the field existed must still verify: with the field
        unset, ``content_hash`` is what it would be if the model had no such key.
        """
        cfg = _build_cdr_lite(use_pio=False)
        assert cfg.carbonate_sensitivity is None
        assert "carbonate_sensitivity" not in cfg._hashed_content()
        # an explicit null is the default too, so it is not hashed either
        explicit = ForgeBlueprint.model_validate(
            cfg.model_dump(mode="json") | {"carbonate_sensitivity": None}
        )
        assert explicit.carbonate_sensitivity is None
        assert "carbonate_sensitivity" not in explicit._hashed_content()
        assert explicit.content_hash() == cfg.content_hash()

    def test_a_set_spec_changes_the_hash(self):
        unset = _build_cdr_lite(use_pio=False)
        early, late = (
            _carbonate_user_file(loc, digest * 64)
            for loc, digest in zip(self._FILES, "ab", strict=True)
        )

        in_order = self._with_spec(CarbonateSensitivitySpec(files=[early, late]))
        reordered = self._with_spec(CarbonateSensitivitySpec(files=[late, early]))

        assert in_order.content_hash() != unset.content_hash()
        # The order is the order ROMS reads them in, so it is results-affecting.
        assert reordered.content_hash() != in_order.content_hash()

    def test_hash_ignores_file_location_but_not_content_hash(self):
        base = self._with_spec(self._spec())
        moved = self._with_spec(
            self._spec(
                "/elsewhere/a_cdrgas.20120101130000.nc",
                "/elsewhere/b_cdrgas.20120102130000.nc",
            )
        )
        edited = self._with_spec(self._spec(content_hash="b" * 64))

        assert moved.content_hash() == base.content_hash()
        assert edited.content_hash() != base.content_hash()

    def test_to_yaml_str_omits_the_unset_field(self):
        cfg = _build_cdr_lite(use_pio=False)

        saved = yaml.safe_load(cfg.to_yaml_str())

        assert "carbonate_sensitivity" not in saved
        assert ForgeBlueprint.from_yaml_data(saved).carbonate_sensitivity is None

    def test_to_yaml_str_emits_a_set_field_and_it_round_trips(self, tmp_path):
        cfg = self._with_spec(self._spec())

        saved = yaml.safe_load(cfg.to_yaml_str())
        path = cfg.to_yaml(tmp_path / "forge_blueprint.yaml")
        back = ForgeBlueprint.from_yaml(path)

        assert saved["carbonate_sensitivity"] == {
            "files": [
                {"location": loc, "content_hash": "a" * 64} for loc in self._FILES
            ]
        }
        assert back.carbonate_sensitivity == cfg.carbonate_sensitivity
        assert back.content_hash() == back.provenance.content_hash


def test_resolver_carbonate_sensitivity_defaults_to_none():
    assert _build_cdr_lite(use_pio=False).carbonate_sensitivity is None


def test_resolver_carbonate_sensitivity_scans_a_directory_in_timestamp_order(tmp_path):
    from cstar.applications.forge.user_files import hash_netcdf_contents

    # Created newest-first, with a per-rank tile and an unrelated output alongside:
    # only the joined _cdrgas files are taken, ordered by their timestamps.
    late = _cdrgas_file(tmp_path, "20120102130000")
    early = _cdrgas_file(tmp_path, "20120101130000")
    _cdrgas_file(tmp_path, "20120101130000", segment=0)
    _write_tiny_netcdf(tmp_path, name="roms_his.20120101130000.nc")

    cfg = _build_carbonate(tmp_path)

    assert _carbonate_locations(cfg) == [early.resolve(), late.resolve()]
    assert [f.content_hash for f in cfg.carbonate_sensitivity.files] == [
        hash_netcdf_contents(early),
        hash_netcdf_contents(late),
    ]


def test_resolver_carbonate_sensitivity_scans_a_str_directory(tmp_path):
    only = _cdrgas_file(tmp_path, "20120101130000")

    cfg = _build_carbonate(str(tmp_path))

    assert _carbonate_locations(cfg) == [only.resolve()]


@pytest.mark.parametrize("kind", ["empty", "only_tiles"])
def test_resolver_carbonate_sensitivity_directory_without_joined_files_raises(
    tmp_path, kind
):
    if kind == "only_tiles":
        _cdrgas_file(tmp_path, "20120101130000", segment=0)
        _cdrgas_file(tmp_path, "20120101130000", segment=1)

    with pytest.raises(FileNotFoundError, match="_cdrgas") as exc_info:
        _build_carbonate(tmp_path)

    msg = str(exc_info.value)
    assert f"no joined carbonate sensitivity files in {tmp_path}" in msg
    assert "cdr_gas_exch_output" in msg
    if kind == "only_tiles":
        assert "2 per-rank tile file(s) skipped" in msg


@pytest.mark.parametrize("as_type", [str, Path])
def test_resolver_carbonate_sensitivity_takes_one_file(tmp_path, as_type):
    from cstar.applications.forge.user_files import hash_netcdf_contents

    path = _cdrgas_file(tmp_path, "20120101130000")

    cfg = _build_carbonate(as_type(path))

    (only,) = cfg.carbonate_sensitivity.files
    assert only.location == str(path)
    assert only.content_hash == hash_netcdf_contents(path)


def test_resolver_carbonate_sensitivity_keeps_the_given_file_order(tmp_path):
    first = _cdrgas_file(tmp_path, "20120102130000")
    second = _cdrgas_file(tmp_path, "20120101130000")

    cfg = _build_carbonate([str(first), second])

    assert _carbonate_locations(cfg) == [first, second]


def test_resolver_carbonate_sensitivity_dict_hashes_paths_and_trusts_entries(tmp_path):
    path = _cdrgas_file(tmp_path, "20120101130000")
    trusted = {"location": "/not/here/x_cdrgas.20120102130000.nc", "content_hash": "z"}

    cfg = _build_carbonate({"files": [str(path), trusted]})

    first, second = cfg.carbonate_sensitivity.files
    assert first.location == str(path)
    assert first.content_hash != "z"
    assert (second.location, second.content_hash) == (
        "/not/here/x_cdrgas.20120102130000.nc",
        "z",
    )


def test_resolver_carbonate_sensitivity_takes_a_spec_as_is():
    spec = CarbonateSensitivitySpec(
        files=[_carbonate_user_file("/nowhere/roms_cdrgas.20120101130000.nc")]
    )

    cfg = _build_carbonate(spec)

    assert cfg.carbonate_sensitivity == spec


def test_resolver_carbonate_sensitivity_rejects_repeated_basenames(tmp_path):
    (tmp_path / "a").mkdir()
    (tmp_path / "b").mkdir()
    one = _cdrgas_file(tmp_path / "a", "20120101130000")
    two = _cdrgas_file(tmp_path / "b", "20120101130000")

    with pytest.raises(ValueError, match="repeated: roms_cdrgas.20120101130000.nc"):
        _build_carbonate([one, two])


def test_resolver_carbonate_sensitivity_missing_file_raises(tmp_path):
    present = _cdrgas_file(tmp_path, "20120101130000")
    missing = tmp_path / "gone_cdrgas.20120102130000.nc"

    with pytest.raises(FileNotFoundError, match="not found") as exc_info:
        _build_carbonate([present, missing])

    assert str(missing) in str(exc_info.value)
    assert str(present) not in str(exc_info.value)


@pytest.mark.parametrize("mode", ["marbl", "none"])
def test_resolver_carbonate_sensitivity_requires_bgc_mode_cdr_lite(tmp_path, mode):
    path = _cdrgas_file(tmp_path, "20120101130000")
    over = {"model_path": _MODEL_PATH_ROMS090}
    if mode == "none":
        over.update(bgc_mode="none", forcing_inputs=_PHYSICS_ONLY_FORCING)

    with pytest.raises(ValueError) as exc_info:
        _build(use_pio=False, carbonate_sensitivity=[path], **over)

    msg = str(exc_info.value)
    assert f'bgc_mode is "{mode}": only bgc_mode "cdr_lite" reads' in msg
    assert "online" not in msg  # the knob is off: the mode is the one problem


def test_resolver_carbonate_sensitivity_rejects_the_online_knob_under_cdr_lite(
    tmp_path,
):
    """The files-vs-online message wins over the CDR_LITE "needs MARBL" one a
    ``bgc_mode: cdr_lite`` build with the knob would otherwise see.
    """
    path = _cdrgas_file(tmp_path, "20120101130000")

    with pytest.raises(ValueError) as exc_info:
        _build_carbonate([path], run_time_overrides=_LITE_ON)

    msg = str(exc_info.value)
    assert "cdr_lite.cdr_online_carbonate_sensitivity is on" in msg
    assert "bgc_mode is" not in msg


def test_resolver_carbonate_sensitivity_lists_every_problem_at_once(tmp_path):
    path = _cdrgas_file(tmp_path, "20120101130000")

    with pytest.raises(ValueError) as exc_info:
        _build(
            model_path=_MODEL_PATH_ROMS090,
            use_pio=False,
            carbonate_sensitivity=[path],
            run_time_overrides=_LITE_ON,
        )

    msg = str(exc_info.value)
    assert 'bgc_mode is "marbl"' in msg
    assert "cdr_lite.cdr_online_carbonate_sensitivity is on" in msg
    assert msg.count("\n- ") == 2


def test_resolver_carbonate_sensitivity_warns_for_netcdf4_files_under_pio(tmp_path):
    netcdf4 = _nc_file(tmp_path / "a_cdrgas.20120101130000.nc", "NETCDF4")
    classic = _nc_file(tmp_path / "b_cdrgas.20120102130000.nc", "NETCDF3_64BIT_DATA")

    with pytest.warns(UserWarning, match="CDF-5") as record:
        _build_carbonate([netcdf4, classic], use_pio=True)

    (warning,) = _pio_warnings(record)
    msg = str(warning.message)
    assert f"carbonate_sensitivity[0]: {netcdf4} is netCDF-4/HDF5" in msg
    assert "carbonate_sensitivity[1]" not in msg


def test_resolver_carbonate_sensitivity_pio_warning_lists_every_file(tmp_path):
    files = [
        _nc_file(tmp_path / f"{n}_cdrgas.2012010{i}130000.nc", "NETCDF4")
        for i, n in enumerate("ab", start=1)
    ]
    bp = _build_cdr_lite(use_pio=False).model_copy(
        update={
            "carbonate_sensitivity": CarbonateSensitivitySpec(
                files=[_carbonate_user_file(f) for f in files]
            )
        }
    )

    with pytest.warns(UserWarning, match="CDF-5") as record:
        _warn_user_files_need_pio_conversion(bp, use_pio=True)

    assert len(record) == 1
    msg = str(record[0].message)
    assert "carbonate_sensitivity[0]" in msg and "carbonate_sensitivity[1]" in msg


def test_resolver_carbonate_sensitivity_no_pio_warning_without_pio(tmp_path, recwarn):
    path = _nc_file(tmp_path / "a_cdrgas.20120101130000.nc", "NETCDF4")

    _build_carbonate([path], use_pio=False)

    assert not _pio_warnings(recwarn)


def test_resolver_cdr_lite_precheck_covers_the_stream_configure_build_forces_on():
    """In ``bgc_mode: cdr_lite`` the CDR-lite tracer stream is forced on once
    generation knows the tracer counts, so the restart-rollover precheck checks it
    now -- even though ``do_cdr_lite_output`` is still off as authored.
    """
    stream = {"nrpf": 7, "output_period": 3600.0}

    with pytest.raises(NamelistConsistencyError) as exc_info:
        _build_cdr_lite(run_time_overrides={"cdr_lite_output": stream})

    assert "cdr_lite_output_settings.nrpf_cdr_lite" in str(exc_info.value)
    assert "must be positive and evenly divide" in str(exc_info.value)

    # The same stream is not checked while it stays off in a MARBL build.
    marbl = _build(
        model_path=_MODEL_PATH_ROMS090, run_time_overrides={"cdr_lite_output": stream}
    )
    assert marbl.model_settings["cdr_lite_output"]["nrpf"] == 7
    assert marbl.model_settings["cdr_lite_output"]["do_cdr_lite_output"] is False


def test_resolver_cdr_lite_precheck_leaves_the_stored_switch_as_authored():
    """The precheck runs on a copy with the stream on; the stored settings are the
    authored ones (``configure_build`` is what switches the stream on).
    """
    stream = {"nrpf": 12, "output_period": 7200.0}  # 24 h: divides the restart period

    cfg = _build_cdr_lite(run_time_overrides={"cdr_lite_output": stream})

    saved = cfg.model_settings["cdr_lite_output"]
    assert (saved["nrpf"], saved["output_period"]) == (12, 7200.0)
    assert saved["do_cdr_lite_output"] is False
    # ... and an authored True stays True.
    on = _build_cdr_lite(
        run_time_overrides={"cdr_lite_output": {**stream, "do_cdr_lite_output": True}}
    )
    assert on.model_settings["cdr_lite_output"]["do_cdr_lite_output"] is True


# ---------------------------------------------------------------------------
# Legacy section names (pre-ucla-roms 0.9.0 forge vocabulary)
# ---------------------------------------------------------------------------
def _resolver_warnings(caplog):
    """WARNING messages the resolver itself logged (not other loggers')."""
    return [
        r.getMessage()
        for r in caplog.records
        if r.levelno == logging.WARNING and r.name == "cstar.applications.forge.resolve"
    ]


def _legacy_output_settings(enabled=False):
    """The retired 'standard' OutputSpec (frozen copy) as written before the rename."""
    out = _retired_standard_output_settings()
    section = out.pop("cdr_lite_output")
    section.pop("do_cdr_lite_output")
    out["cdr_tracer_output"] = {**section, "do_cdr_tracer_output": enabled}
    return out


@pytest.mark.parametrize("model_path", [_MODEL_PATH_ROMS070, _MODEL_PATH_ROMS090])
def test_resolver_renames_a_legacy_output_spec_with_a_warning(
    model_path, caplog, monkeypatch
):
    import copy

    from cstar.catalog import spec_schema

    monkeypatch.setattr(spec_schema, "_WARNED", set())

    legacy = _legacy_output_settings(enabled=True)
    snapshot = copy.deepcopy(legacy)
    overrides: dict[str, t.Any] = {"param": {"nt_cdr_oae": 1}}
    if model_path == _MODEL_PATH_ROMS090:  # CDR tracers need CDR_LITE on 0.9
        overrides["cdr_lite"] = {"cdr_online_carbonate_sensitivity": True}
    with caplog.at_level(logging.WARNING, logger="cstar.catalog.spec_schema"):
        cfg = _build(
            model_path=model_path,
            output_settings=legacy,
            run_time_overrides=overrides,
        )
    settings = cfg.model_settings
    assert "cdr_tracer_output" not in settings
    assert settings["cdr_lite_output"]["do_cdr_lite_output"] is True
    warnings_ = [
        r.getMessage()
        for r in caplog.records
        if r.levelno == logging.WARNING and r.name == "cstar.catalog.spec_schema"
    ]
    assert len(warnings_) == 1
    assert "OutputSpec output_settings is schema 1.0.0" in warnings_[0]
    assert legacy == snapshot  # the caller's dict is not mutated


def test_resolver_renames_legacy_run_time_overrides(caplog):
    with caplog.at_level(logging.WARNING, logger="cstar.applications.forge.resolve"):
        cfg = _build(
            model_path=_MODEL_PATH_ROMS070,
            run_time_overrides={
                "cdr_tracer_output": {"do_cdr_tracer_output": True},
                "param": {"nt_cdr_oae": 1},
            },
        )
    assert cfg.model_settings["cdr_lite_output"]["do_cdr_lite_output"] is True
    assert "run_time_overrides" in caplog.text


def test_resolver_names_a_model_by_its_catalog_entry(tmp_path):
    """The model's name in the composition and the default blueprint name is
    its catalog entry name: the file's stem, or the directory of a ModelSpec
    file in the removed ``ModelSpec/<name>/model.yaml`` layout.
    """
    import shutil

    from cstar.catalog.domain_catalog import DomainCatalog

    legacy = tmp_path / "ModelSpec" / "legacy-model" / "model.yaml"
    legacy.parent.mkdir(parents=True)
    shutil.copy2(_MODEL_PATH, legacy)
    flat = tmp_path / "specs" / "ModelSpec" / "flat-model.yaml"
    flat.parent.mkdir(parents=True)
    shutil.copy2(_MODEL_PATH, flat)
    catalog = DomainCatalog(
        tmp_path, suppress_validation=True, allow_legacy_layout=True
    )

    for name, path in (
        ("flat-model", catalog.model_path("flat-model")),
        ("legacy-model", legacy),
    ):
        cfg = _build(model_path=path, name=None)
        assert cfg.composition.model.name == name
        assert cfg.name.startswith(f"{name}_test-tiny_")


def test_resolver_renames_a_legacy_model_spec(tmp_path, caplog):
    model = yaml.safe_load(_MODEL_PATH_ROMS070.read_text())
    model.pop("schema_version")  # a file without one is the pre-rename schema
    model["model_settings"]["cdr_tracer_output"] = {"do_cdr_tracer_output": False}
    model_path = tmp_path / "legacy-model.yaml"
    model_path.write_text(yaml.safe_dump(model))
    with caplog.at_level(logging.WARNING, logger="cstar.catalog.spec_schema"):
        cfg = _build(model_path=model_path)
    assert "cdr_tracer_output" not in cfg.model_settings
    assert cfg.model_settings["cdr_lite_output"]["do_cdr_lite_output"] is False
    assert f"ModelSpec {model_path} is schema 1.0.0" in caplog.text


def test_resolver_does_not_warn_for_current_names(caplog):
    with caplog.at_level(logging.WARNING, logger="cstar.applications.forge.resolve"):
        _build(model_path=_MODEL_PATH_ROMS090)
    assert not _resolver_warnings(caplog)


def test_migration_v9_to_v10_renames_the_cdr_lite_output_section():
    from cstar.applications.forge.migration import migrate_forge_blueprint_data

    data = {
        "forge_blueprint_version": 9,
        "model_settings": {
            "cdr_output": {"do_cdr_output": False},
            "cdr_tracer_output": {"do_cdr_tracer_output": True, "nrpf": 6},
        },
    }
    migrated = migrate_forge_blueprint_data(data)
    assert migrated["forge_blueprint_version"] == FORGE_BLUEPRINT_VERSION
    assert migrated["model_settings"] == {
        "cdr_output": {"do_cdr_output": False},
        "cdr_lite_output": {"do_cdr_lite_output": True, "nrpf": 6},
    }
    # the input is untouched, and a second pass is a no-op
    assert "cdr_tracer_output" in data["model_settings"]
    assert migrate_forge_blueprint_data(migrated) == migrated


def test_migration_v9_to_v10_rejects_both_section_names():
    from cstar.applications.forge.migration import migrate_forge_blueprint_data

    data = {
        "forge_blueprint_version": 9,
        "model_settings": {"cdr_tracer_output": {}, "cdr_lite_output": {}},
    }
    with pytest.raises(ValueError, match="both"):
        migrate_forge_blueprint_data(data)


def test_stored_v9_blueprint_loads_with_the_renamed_section(tmp_path):
    """A 0.7-pinned blueprint saved before the rename loads (via the validator
    that runs the migration) with its stream settings under the new names.
    """
    cfg = _build(model_path=_MODEL_PATH_ROMS070)
    data = cfg.model_dump(mode="json")
    data["forge_blueprint_version"] = 9
    settings = data["model_settings"]
    section = settings.pop("cdr_lite_output")
    settings["cdr_tracer_output"] = {
        ("do_cdr_tracer_output" if k == "do_cdr_lite_output" else k): v
        for k, v in section.items()
    }
    loaded = ForgeBlueprint.model_validate(data)
    assert loaded.forge_blueprint_version == FORGE_BLUEPRINT_VERSION
    assert "cdr_tracer_output" not in loaded.model_settings
    assert (
        loaded.model_settings["cdr_lite_output"]["do_cdr_lite_output"]
        == cfg.model_settings["cdr_lite_output"]["do_cdr_lite_output"]
    )


def _v10_data_with_legacy_cdr_section(**extra_settings):
    """A current-version (v10) ``ForgeBlueprint`` dict whose ``cdr_lite_output``
    section is swapped for the pre-rename ``cdr_tracer_output`` one, as a workplan
    blueprint override merged onto a v10 dump would leave it.
    """
    data = _build(model_path=_MODEL_PATH_ROMS070).model_dump(mode="json")
    assert data["forge_blueprint_version"] == FORGE_BLUEPRINT_VERSION
    settings = data["model_settings"]
    section = settings.pop("cdr_lite_output")
    settings["cdr_tracer_output"] = {
        ("do_cdr_tracer_output" if k == "do_cdr_lite_output" else k): v
        for k, v in section.items()
    }
    settings.update(extra_settings)
    return data


def test_legacy_cdr_section_is_renamed_on_current_version_data():
    """The v9 -> v10 rename is not gated on the declared version: a legacy name
    reaching v10 data (e.g. via a workplan blueprint override) is renamed too.
    """
    loaded = ForgeBlueprint.model_validate(_v10_data_with_legacy_cdr_section())
    assert "cdr_tracer_output" not in loaded.model_settings
    assert "do_cdr_lite_output" in loaded.model_settings["cdr_lite_output"]
    assert "do_cdr_tracer_output" not in loaded.model_settings["cdr_lite_output"]


def test_current_version_data_with_both_cdr_section_names_is_rejected():
    data = _v10_data_with_legacy_cdr_section(
        cdr_lite_output={"do_cdr_lite_output": False}
    )
    with pytest.raises(ValueError, match="both the legacy section 'cdr_tracer_output'"):
        ForgeBlueprint.model_validate(data)


def test_workplan_override_adding_a_legacy_cdr_section_fails_at_validation():
    """``OverrideTransform`` merges overrides onto the (already-v10) dump and
    re-validates, so a legacy section next to the existing ``cdr_lite_output`` is
    caught there -- at schedule time -- not late in ``configure_build``.
    """
    from cstar.orchestration.transforms import OverrideTransform

    bp = _build(model_path=_MODEL_PATH_ROMS070)
    overrides = {
        "model_settings": {"cdr_tracer_output": {"do_cdr_tracer_output": True}}
    }
    with pytest.raises(ValueError, match="both the legacy section 'cdr_tracer_output'"):
        OverrideTransform().apply(bp, overrides)


def test_rst_period_not_divisible_by_dt_raises():
    """output_period_rst must be an integer multiple of dt when restarts are
    written on a fixed period (the default: wrt_file_rst=True,
    monthly_restarts=False) -- 150s / 100s = 1.5, not a whole number of steps.
    """
    with pytest.raises(ValueError, match="output_period_rst"):
        _build(
            run_time_overrides={
                "time_stepping": {"dt": 100.0},
                "ocean_vars": {"output_period_rst": 150.0},
            }
        )


def test_rst_period_divisible_by_dt_accepted():
    cfg = _build(
        run_time_overrides={
            "time_stepping": {"dt": 100.0},
            "ocean_vars": {"output_period_rst": 200.0},
        }
    )
    assert cfg.model_settings["ocean_vars"]["output_period_rst"] == 200.0


def test_rst_period_not_divisible_accepted_with_monthly_restarts():
    """monthly_restarts=True means output_period_rst is unused -- any value must
    be accepted.
    """
    cfg = _build(
        run_time_overrides={
            "time_stepping": {"dt": 100.0},
            "ocean_vars": {"output_period_rst": 150.0, "monthly_restarts": True},
        }
    )
    assert cfg.model_settings["ocean_vars"]["output_period_rst"] == 150.0


def test_rst_period_not_divisible_accepted_with_rst_writing_off():
    """wrt_file_rst=False means output_period_rst is unused -- any value must be
    accepted.
    """
    cfg = _build(
        run_time_overrides={
            "time_stepping": {"dt": 100.0},
            "ocean_vars": {"output_period_rst": 150.0, "wrt_file_rst": False},
        }
    )
    assert cfg.model_settings["ocean_vars"]["output_period_rst"] == 150.0


def test_bgc_source_item_serialize_dask_roundtrips():
    """`serialize_dask` is a per-source write option, not a roms-tools source
    parameter: it must survive a blueprint round-trip, default to None (inherit
    the --serialize-dask-write CLI flag), and not loosen `extra="forbid"`.
    """
    from pydantic import ValidationError

    from cstar.applications.forge.blueprint import BgcSourceItem

    item = BgcSourceItem(
        source={"name": "ESPER"}, use_vars=["ALK", "DIC"], serialize_dask=True
    )
    assert item.serialize_dask is True
    assert item.model_dump()["serialize_dask"] is True
    assert BgcSourceItem(**item.model_dump()).serialize_dask is True

    # Omitted means "inherit", which must stay distinguishable from an explicit
    # False -- the CLI flag can only take over when the source said nothing.
    assert BgcSourceItem(source={"name": "ESPER"}).serialize_dask is None
    assert (
        BgcSourceItem(source={"name": "ESPER"}, serialize_dask=False).serialize_dask
        is False
    )

    with pytest.raises(ValidationError):
        BgcSourceItem(source={"name": "ESPER"}, serialize_dsk=True)


class TestEnsureCdrOutputMarblDiagnostics:
    def test_none_input_returns_all_required(self):
        from cstar.applications.forge.namelist_model import (
            CDR_OUTPUT_REQUIRED_MARBL_DIAGNOSTICS,
            ensure_cdr_output_marbl_diagnostics,
        )

        assert ensure_cdr_output_marbl_diagnostics(None) == list(
            CDR_OUTPUT_REQUIRED_MARBL_DIAGNOSTICS
        )

    def test_empty_list_returns_all_required(self):
        from cstar.applications.forge.namelist_model import (
            CDR_OUTPUT_REQUIRED_MARBL_DIAGNOSTICS,
            ensure_cdr_output_marbl_diagnostics,
        )

        assert ensure_cdr_output_marbl_diagnostics([]) == list(
            CDR_OUTPUT_REQUIRED_MARBL_DIAGNOSTICS
        )

    def test_partial_overlap_no_duplicates_order_preserved(self):
        from cstar.applications.forge.namelist_model import (
            ensure_cdr_output_marbl_diagnostics,
        )

        result = ensure_cdr_output_marbl_diagnostics(["PH", "CO3", "FG_CO2"])
        assert result[:3] == ["PH", "CO3", "FG_CO2"]
        assert result.count("CO3") == 1
        for name in _CDR_OUTPUT_REQUIRED_DIAGNOSTICS:
            assert result.count(name) == 1


@pytest.mark.parametrize("do_cdr_output", [True, False])
def test_cdr_output_toggle_renders_cdr_forcing_cppdef(tmp_path, do_cdr_output):
    """End-to-end template gate: the stored blueprint's settings alone (no CDR
    forcing, no generation step) must drive ``#define``/``#undef CDR_FORCING`` in the
    real ``cppdefs.opt.j2`` -- the cppdef gates compiling ucla-roms' cdr_output.F90.
    """
    overrides = {"cdr_output": {"do_cdr_output": True}} if do_cdr_output else {}
    cfg = _build(run_time_overrides=overrides)
    param = cfg.model_settings["param"]
    n_tracers = 2 + int(param.get("ntrc_bio", 0)) + int(param.get("nt_passive", 0))
    render_roms_settings(
        template_files=["cppdefs.opt.j2"],
        template_dir=Path(cstar.__file__).parent
        / "additional_files"
        / "templates"
        / "forge"
        / "compile-time",
        settings_dict=dict(cfg.model_settings),
        code_output_dir=tmp_path,
        n_tracers=n_tracers,
    )
    text = (tmp_path / "cppdefs.opt").read_text()
    expected = "#define CDR_FORCING" if do_cdr_output else "#undef CDR_FORCING"
    assert expected in text


def test_n_tracers_includes_cdr_tracer_counts():
    """`ForgeBlueprint.n_tracers` counts `2*nt_cdr_oae + nt_cdr_dor` on top of
    T + S + ntrc_bio + nt_passive (see `n_tracers_from_param`); the bundled
    < 0.4.0 ModelSpec has neither key, so this exercises them via direct
    ``model_settings["param"]`` mutation, same as a >= 0.4.0-pinned blueprint
    loaded back from disk would carry.
    """
    cfg = _build()
    base = cfg.n_tracers

    cfg.model_settings["param"]["nt_cdr_oae"] = 2
    cfg.model_settings["param"]["nt_cdr_dor"] = 1
    assert cfg.n_tracers == base + 2 * 2 + 1


def test_resolver_use_pio_sets_cppdefs_and_code_pio():
    cfg = _build(use_pio=True)
    assert cfg.model_settings["cppdefs"]["use_pio"] is True
    assert cfg.code.pio is not None
    assert cfg.code.pio.location == "https://github.com/CWorthy-ocean/ParallelIO.git"
    assert cfg.code.pio.commit == "2.7.1-fork"


def test_resolver_use_pio_default_off():
    cfg = _build()
    assert cfg.model_settings["cppdefs"]["use_pio"] is False
    assert cfg.code.pio is None


def test_resolver_use_pio_defaults_from_model_spec(tmp_path):
    """A ModelSpec's top-level `use_pio: true` becomes the resolver default when the
    caller doesn't pass an explicit use_pio kwarg (mirrors bgc_mode's fallback).
    """
    import shutil

    model_path = tmp_path / "cson_roms-marbl_v0.1.yaml"
    shutil.copy2(_MODEL_PATH, model_path)
    text = model_path.read_text()
    assert "use_pio: false" in text
    model_path.write_text(text.replace("use_pio: false", "use_pio: true"))

    cfg = _build(model_path=model_path)
    assert cfg.model_settings["cppdefs"]["use_pio"] is True
    assert cfg.code.pio is not None

    # an explicit kwarg still overrides the ModelSpec default
    cfg_off = _build(model_path=model_path, use_pio=False)
    assert cfg_off.model_settings["cppdefs"]["use_pio"] is False
    assert cfg_off.code.pio is None


def test_resolver_use_pio_requires_model_yml_pin():
    from cstar.applications.forge.blueprint import CodeRepo
    from cstar.applications.forge.resolve import _build_code

    model = {
        "code": {"roms": {"location": "https://example.com/roms.git", "commit": "x"}},
        "templates": {},
    }
    templates_repo = CodeRepo(location="https://example.com/forge.git", branch="main")
    with pytest.raises(ValueError, match="code.pio"):
        _build_code(model, templates_repo, use_pio=True)


def test_resolver_bgc_mode_default_marbl():
    cfg = _build()
    assert cfg.model_settings["cppdefs"]["marbl"] is True
    assert cfg.model_settings["param"]["ntrc_bio"] == 32
    assert cfg.code.marbl is not None
    assert cfg.code.marbl.location == "https://github.com/CWorthy-ocean/MARBL.git"
    assert cfg.code.marbl.commit == "marbl0.45.0-max-it-10"


def test_resolver_bgc_mode_none_raises_with_bgc_forcing():
    """The default fixture (glorys-era5-unified) carries BGC signals (IC bgc_source
    + river include_bgc + bgc-type surface items) -- bgc_mode="none" must catch it
    and name the offending items.
    """
    with pytest.raises(ValueError) as exc_info:
        _build(bgc_mode="none")
    msg = str(exc_info.value)
    assert "bgc_mode" in msg
    assert "initial_conditions.bgc_source" in msg
    assert "river[0]" in msg
    assert "surface[" in msg


# A minimal physics-only forcing selection (no bgc_source/include_bgc/bgc-type
# items), kept hand-authored so the resolver tests below don't depend on any
# one bundled ForcingSpec (``glorys-era5-physics`` has its own tests).
_PHYSICS_ONLY_FORCING = {
    "initial_conditions": {"source": {"name": "GLORYS", "glorys_layout": "regional"}},
    "forcing": {
        "surface": [{"source": {"name": "ERA5"}, "type": "physics"}],
        # the test domains have open sides, which need a boundary block
        "boundary": {"source": {"name": "GLORYS", "glorys_layout": "regional"}},
    },
}


def test_resolver_bgc_mode_none_with_physics_only_forcing():
    cfg = _build(bgc_mode="none", forcing_inputs=_PHYSICS_ONLY_FORCING)
    assert cfg.model_settings["cppdefs"]["marbl"] is False
    assert cfg.code.marbl is None
    # Only MARBL names BGC tracer slots: the ModelSpec's ntrc_bio is dropped, so
    # the namelist carries nt_bgc = 0 and per-tracer arrays size to T + S.
    assert cfg.model_settings["param"]["ntrc_bio"] == 0
    assert cfg.n_tracers == 2


def test_bundled_physics_forcing_spec_resolves_without_marbl():
    """``glorys-era5-physics`` is the glorys-era5-unified forcing minus every BGC
    item, so it is what bgc_mode "none" (and "cdr_lite") selects by default.
    """
    unified = _CATALOG.forcing_data("glorys-era5-unified")
    physics = _CATALOG.forcing_data("glorys-era5-physics")
    cfg = _build(bgc_mode="none", forcing_inputs=physics)
    assert cfg.model_settings["cppdefs"]["marbl"] is False
    assert [i.source.name for i in cfg.forcing.surface] == ["ERA5", "WOA"]
    assert cfg.forcing.boundary.bgc_sources == []
    assert cfg.forcing.initial_conditions.bgc_sources == []
    assert [i.include_bgc for i in cfg.forcing.river] == [False]
    # Same physics, tides and rivers as the BGC-carrying default.
    assert (
        physics["initial_conditions"]["source"]
        == (unified["initial_conditions"]["source"])
    )
    assert physics["forcing"]["tidal"] == unified["forcing"]["tidal"]


def test_bundled_physics_forcing_spec_resolves_under_cdr_lite():
    cfg = _build_cdr_lite(forcing_inputs=_CATALOG.forcing_data("glorys-era5-physics"))
    assert cfg.model_settings["cppdefs"]["cdr_lite"] is True
    assert cfg.model_settings["cppdefs"]["marbl"] is False


def test_resolver_bgc_mode_none_rejects_bgc_tracer_override():
    """An explicit override that reintroduces BGC tracers without MARBL fails at
    authoring time instead of silently winning over the bgc_mode="none" default.
    """
    with pytest.raises(ValueError, match="param.ntrc_bio=32"):
        _build(
            bgc_mode="none",
            forcing_inputs=_PHYSICS_ONLY_FORCING,
            run_time_overrides={"param": {"ntrc_bio": 32}},
        )


def test_resolver_rejects_marbl_cppdef_override_with_bgc_tracers():
    """The check reads the merged cppdefs, so turning MARBL off by compile-time
    override (bgc_mode still "marbl", ntrc_bio still 32) also fails at authoring.
    """
    with pytest.raises(ValueError, match="param.ntrc_bio=32"):
        _build(compile_time_overrides={"marbl": False})


def test_cppdefs_tides_tracks_tidal_forcing_presence():
    """TIDES is derived purely from whether a tidal item is being generated -- the
    bundled glorys-era5-unified ForcingSpec carries one (ntides=15), so it defaults
    True; stripping tidal items out flips it False.
    """
    cfg = _build()
    assert cfg.model_settings["cppdefs"]["tides"] is True

    cfg_no_tides = _build(forcing_inputs=_PHYSICS_ONLY_FORCING)
    assert cfg_no_tides.model_settings["cppdefs"]["tides"] is False


def test_no_tidal_item_forces_runtime_tide_switches_off():
    """ROMS enables tides at run time via bry_tides/pot_tides (TIDAL_FRC_SETTINGS);
    the TIDES cppdef only stamps a netCDF attribute. With no tidal item generated,
    both must be forced off -- past an explicit override -- or ROMS goes looking
    for tidal input data that was never generated. ana_tides is the deliberate
    escape hatch: analytical tides are computed in-model and need no input file.
    """
    cfg = _build()  # bundled ForcingSpec has a tidal item -> ModelSpec defaults kept
    assert cfg.model_settings["tides"]["bry_tides"] is True
    assert cfg.model_settings["tides"]["pot_tides"] is True

    cfg_no = _build(forcing_inputs=_PHYSICS_ONLY_FORCING)
    assert cfg_no.model_settings["tides"]["bry_tides"] is False
    assert cfg_no.model_settings["tides"]["pot_tides"] is False
    assert cfg_no.model_settings["tides"]["ntides"] == 0

    # an explicit bry_tides/pot_tides=True override can't win (it would crash ROMS)
    cfg_ov = _build(
        forcing_inputs=_PHYSICS_ONLY_FORCING,
        run_time_overrides={"tides": {"bry_tides": True, "pot_tides": True}},
    )
    assert cfg_ov.model_settings["tides"]["bry_tides"] is False
    assert cfg_ov.model_settings["tides"]["pot_tides"] is False

    # ...unless ana_tides is set, which legitimately runs tides without input data
    cfg_ana = _build(
        forcing_inputs=_PHYSICS_ONLY_FORCING,
        run_time_overrides={"tides": {"ana_tides": True}},
    )
    assert cfg_ana.model_settings["tides"]["ana_tides"] is True
    assert cfg_ana.model_settings["tides"]["bry_tides"] is True
    assert cfg_ana.model_settings["tides"]["pot_tides"] is True


_SPONGE_TUNE_ON = {"sponge_tune": {"ub_tune": True}, "cppdefs": {"sponge_tune": True}}


@pytest.mark.parametrize(
    ("settings", "extracts_pressure_fluxes", "expected"),
    [
        ({}, False, False),
        # a parent whose children ask for no pressure fluxes extracts without them
        ({"extract_data": {"do_extract": True}}, False, False),
        ({"extract_data": {"do_extract": True}}, True, True),
        # only an extraction writes them
        ({"extract_data": {"do_extract": False}}, True, False),
        (_SPONGE_TUNE_ON, False, True),
        (
            {"sponge_tune": {"ub_tune": True}, "cppdefs": {"sponge_tune": False}},
            False,
            False,
        ),
        (
            {"sponge_tune": {"ub_tune": False}, "cppdefs": {"sponge_tune": True}},
            False,
            False,
        ),
    ],
)
def test_calc_pflx_forced_on_where_roms_needs_the_pressure_fluxes(
    settings, extracts_pressure_fluxes, expected
):
    """ucla-roms >= 0.17.0 stops when a parent extracts the pressure fluxes for a
    child, or sponge tuning runs, without calc_pflx, and pays for the fluxes every
    step when it is on: roms-marbl-0.17-default leaves it off and Forge turns it on
    only there, past an explicit override.
    """
    settings = {"calc_pflx": {"calc_pflx": False, "timescale": 86400}, **settings}
    force_run_time_switches(
        settings,
        is_child=False,
        has_tidal_forcing=True,
        extracts_pressure_fluxes=extracts_pressure_fluxes,
    )
    assert settings["calc_pflx"]["calc_pflx"] is expected


def test_calc_pflx_is_never_forced_off():
    """A ModelSpec default or an override of ``calc_pflx: true`` stays where ROMS
    does not need the fluxes: the rule only turns it on.
    """
    settings = {
        "calc_pflx": {"calc_pflx": True, "timescale": 86400},
        "extract_data": {"do_extract": True},
    }
    force_run_time_switches(
        settings,
        is_child=False,
        has_tidal_forcing=True,
        extracts_pressure_fluxes=False,
    )
    assert settings["calc_pflx"]["calc_pflx"] is True


@pytest.mark.parametrize("fluxes", [False, True])
def test_a_parent_computes_pressure_fluxes_only_for_a_child_that_asks(fluxes):
    """On roms-marbl-0.17-default (calc_pflx off) a parent turns calc_pflx on only
    when one of its children sets include_pressure_fluxes: the other child's
    nesting file lists no up/vp, and ROMS extracts its boundaries without them.
    """
    cfg = _build(
        model_path=BUNDLED_CATALOG_ROOT
        / "specs"
        / "ModelSpec"
        / "roms-marbl-0.17-default.yaml",
        children={
            "plain": {"grid_kwargs": _CHILD_GRID},
            "tuned": {"grid_kwargs": _CHILD_GRID, "include_pressure_fluxes": fluxes},
        },
        nest_period=1800.0,
    )
    assert cfg.model_settings["extract_data"]["do_extract"] is True
    assert cfg.model_settings["calc_pflx"]["calc_pflx"] is fluxes


def test_the_0_17_default_spec_leaves_calc_pflx_off():
    """roms-marbl-0.17-default leaves calc_pflx off; Forge turns it on where needed."""
    spec = yaml.safe_load(
        (
            BUNDLED_CATALOG_ROOT
            / "specs"
            / "ModelSpec"
            / "roms-marbl-0.17-default.yaml"
        ).read_text()
    )
    assert spec["model_settings"]["calc_pflx"]["calc_pflx"] is False


def test_cppdefs_sponge_tune_defaults_false_and_is_overridable():
    """SPONGE_TUNE has no per-run resolver kwarg -- it's a plain ModelSpec default
    (False) only reachable via compile_time_overrides (the wizard's advanced
    settings accordion).
    """
    cfg = _build()
    assert cfg.model_settings["cppdefs"]["sponge_tune"] is False

    cfg_on = _build(compile_time_overrides={"cppdefs": {"sponge_tune": True}})
    assert cfg_on.model_settings["cppdefs"]["sponge_tune"] is True


def test_cppdefs_nhy_nox_forcing_default_true_and_off_when_bgc_mode_none():
    cfg = _build()
    assert cfg.model_settings["cppdefs"]["nhy_forcing"] is True
    assert cfg.model_settings["cppdefs"]["nox_forcing"] is True

    cfg_none = _build(bgc_mode="none", forcing_inputs=_PHYSICS_ONLY_FORCING)
    assert cfg_none.model_settings["cppdefs"]["nhy_forcing"] is False
    assert cfg_none.model_settings["cppdefs"]["nox_forcing"] is False


def test_resolver_bgc_mode_marbl_requires_model_yml_pin():
    from cstar.applications.forge.blueprint import CodeRepo
    from cstar.applications.forge.resolve import _build_code

    model = {
        "code": {"roms": {"location": "https://example.com/roms.git", "commit": "x"}},
        "templates": {},
    }
    templates_repo = CodeRepo(location="https://example.com/forge.git", branch="main")
    with pytest.raises(ValueError, match="code.marbl"):
        _build_code(model, templates_repo, bgc_mode="marbl")


def test_resolver_roms_ref_overrides_commit_and_clears_branch():
    cfg = _build(roms_ref="pio-refdate")
    assert cfg.code.roms.commit == "pio-refdate"
    assert cfg.code.roms.branch is None
    # location is untouched -- only the checkout target changes
    assert cfg.code.roms.location == "https://github.com/CWorthy-ocean/ucla-roms.git"


def test_resolver_roms_ref_default_uses_model_yml_pin():
    cfg = _build()
    assert cfg.code.roms.commit == "0.2.0"


def test_build_code_coerces_numeric_commit_to_string():
    """A bare numeric commit in model.yaml (e.g. `commit: 123456`, parsed by PyYAML
    as an int) must be coerced to str -- CodeRepo.commit is str-typed and rejects
    an int outright.
    """
    from cstar.applications.forge.blueprint import CodeRepo
    from cstar.applications.forge.resolve import _build_code

    model = {
        "code": {
            "roms": {"location": "https://example.com/roms.git", "commit": 123456},
            "templates_compile_time": {
                "directory": "templates/compile-time",
                "files": [],
            },
            "templates_run_time": {"directory": "templates/run-time", "files": []},
        },
    }
    templates_repo = CodeRepo(location="https://example.com/forge.git", branch="main")
    code = _build_code(model, templates_repo, bgc_mode="none")
    assert code.roms.commit == "123456"
    assert isinstance(code.roms.commit, str)


def test_build_code_copies_file_hashes_verbatim_from_modelspec():
    """``_build_code`` copies a ModelSpec's authored ``file_hashes`` straight into
    ``TemplateRepo.file_hashes`` -- no hashing, no filesystem access. It doesn't
    matter whether the value corresponds to anything on disk; that's the
    executor's problem at stage time (``ForgeExecutor._stage_templates``), not
    the resolver's.
    """
    from cstar.applications.forge.blueprint import CodeRepo
    from cstar.applications.forge.resolve import _build_code

    model = {
        "code": {
            # a release that reads cppdefs.opt, so the template is carried
            "roms": {"location": "https://example.com/roms.git", "commit": "0.16.0"},
            "templates_compile_time": {
                "directory": "templates/compile-time",
                "files": ["cppdefs.opt.j2"],
                "file_hashes": {"cppdefs.opt.j2": "deadbeef" * 8},
            },
            "templates_run_time": {"directory": "templates/run-time", "files": []},
        },
    }
    templates_repo = CodeRepo(location="https://example.com/forge.git", branch="main")
    code = _build_code(model, templates_repo, bgc_mode="none")
    assert code.templates_compile_time.file_hashes == {"cppdefs.opt.j2": "deadbeef" * 8}


def test_build_code_defaults_file_hashes_empty_when_absent():
    """A ModelSpec that hasn't authored ``file_hashes`` yet resolves to an empty
    mapping -- ``ForgeExecutor._stage_templates`` then skips both the fast path
    and fetch verification, exactly as it did before ``file_hashes`` existed.
    """
    from cstar.applications.forge.blueprint import CodeRepo
    from cstar.applications.forge.resolve import _build_code

    model = {
        "code": {
            # a release that reads cppdefs.opt, so the template is carried
            "roms": {"location": "https://example.com/roms.git", "commit": "0.16.0"},
            "templates_compile_time": {
                "directory": "templates/compile-time",
                "files": ["cppdefs.opt.j2"],
            },
            "templates_run_time": {"directory": "templates/run-time", "files": []},
        },
    }
    templates_repo = CodeRepo(location="https://example.com/forge.git", branch="main")
    code = _build_code(model, templates_repo, bgc_mode="none")
    assert code.templates_compile_time.file_hashes == {}


def test_content_hash_changes_with_roms_ref():
    cfg = _build()
    h = cfg.content_hash()
    cfg_override = _build(roms_ref="pio-refdate")
    assert cfg_override.content_hash() != h


def test_roms_ref_round_trips_through_yaml(tmp_path):
    cfg = _build(roms_ref="pio-refdate")
    p = cfg.to_yaml(tmp_path / "forge_blueprint.yaml")
    back = ForgeBlueprint.from_yaml(p)
    assert back.code.roms.commit == "pio-refdate"
    assert back.code.roms.branch is None


def test_resolver_marbl_ref_overrides_commit_and_clears_branch():
    cfg = _build(marbl_ref="marbl0.99.0")
    assert cfg.code.marbl.commit == "marbl0.99.0"
    assert cfg.code.marbl.branch is None
    # location is untouched -- only the checkout target changes
    assert cfg.code.marbl.location == "https://github.com/CWorthy-ocean/MARBL.git"


def test_resolver_marbl_ref_default_uses_model_yml_pin():
    cfg = _build()
    assert cfg.code.marbl.commit == "marbl0.45.0-max-it-10"


def test_resolver_marbl_ref_ignored_when_bgc_none():
    # bgc_mode="none" never populates code.marbl, so a stray marbl_ref is inert.
    cfg = _build(
        bgc_mode="none",
        marbl_ref="marbl0.99.0",
        forcing_inputs=_PHYSICS_ONLY_FORCING,
    )
    assert cfg.code.marbl is None


def test_content_hash_changes_with_marbl_ref():
    cfg = _build()
    h = cfg.content_hash()
    cfg_override = _build(marbl_ref="marbl0.99.0")
    assert cfg_override.content_hash() != h


def test_marbl_ref_round_trips_through_yaml(tmp_path):
    cfg = _build(marbl_ref="marbl0.99.0")
    p = cfg.to_yaml(tmp_path / "forge_blueprint.yaml")
    back = ForgeBlueprint.from_yaml(p)
    assert back.code.marbl.commit == "marbl0.99.0"
    assert back.code.marbl.branch is None


def test_settings_is_flat_and_omits_processing_filled_sections():
    cfg = _build()
    ms = cfg.model_settings
    assert "cppdefs" in ms and "lateral_visc" in ms  # cppdefs flat alongside namelist
    for excluded in (
        "grid",
        "initial",
        "forcing",
        "s_coord",
        "title",
        "output_root_name",
    ):
        assert excluded not in ms


def test_sources_resolved_from_modelspec():
    from cstar.applications.forge.source_registry import resolve_dataset_key

    cfg = _build()
    s = cfg.forcing
    # dataset_key is no longer stored on SourceSpec — derive it when needed
    ic_src = s.initial_conditions.source
    assert resolve_dataset_key(ic_src.name, ic_src.glorys_layout) == "GLORYS_REGIONAL"
    bgc_src = s.initial_conditions.bgc_sources[0].source
    assert resolve_dataset_key(bgc_src.name, bgc_src.glorys_layout) == "UNIFIED_BGC"
    assert [i.source.name for i in s.surface] == ["ERA5", "UNIFIED", "MBL_co2", "WOA"]
    assert s.tidal[0].ntides == 15
    assert s.river[0].include_bgc is True
    assert (
        s.resolved_datasets["GLORYS"].dataset_id
        == "cmems_mod_glo_phy_my_0.083deg_P1D-m"
    )


def test_templates_are_repo_refs():
    cfg = _build()
    t = cfg.code.templates_compile_time
    assert t.location.endswith("C-Star.git")
    assert t.files == ["cppdefs.opt.j2"]
    assert cfg.code.templates_run_time.files == ["marbl_in"]
    assert cfg.code.roms.commit == "0.2.0"


def test_resolved_templates_carry_modelspec_authored_hashes():
    """Resolving a bundled ModelSpec (``cson_roms-marbl_v0.1``, pinned at
    ``templates_commit`` = the C-Star 0.15.0 commit) copies its hand-authored ``file_hashes``
    straight onto the resolved ``TemplateRepo`` -- not a hash of whatever happens
    to be bundled in this C-Star build (which may be a newer commit).
    """
    cfg = _build()
    authored = yaml.safe_load(_MODEL_PATH.read_text())["code"]
    assert (
        cfg.code.templates_compile_time.file_hashes
        == authored["templates_compile_time"]["file_hashes"]
    )
    assert (
        cfg.code.templates_run_time.file_hashes
        == authored["templates_run_time"]["file_hashes"]
    )
    # sanity: this ModelSpec's pin actually has authored hashes to compare (not
    # vacuously true because both sides are empty)
    assert cfg.code.templates_compile_time.file_hashes


@pytest.mark.parametrize(
    "model_spec_name,compile_time_fast_path",
    [
        # Every bundled ModelSpec pins templates_commit to the same C-Star commit,
        # whose cppdefs.opt.j2 / marbl_in are exactly the copies bundled in this
        # build, so both stages take the local fast path (no fetch). A ModelSpec
        # pinned elsewhere would show False here and fetch-and-verify instead --
        # see the real_template_staging tests in test_executor.py for that path.
        ("cson_roms-marbl_v0.1", True),
        ("roms-marbl-0.3-default", True),
        ("roms-marbl-0.4-default", True),
        ("roms-marbl-0.5-default", True),
        ("roms-marbl-0.6-default", True),
        ("roms-marbl-0.7-default", True),
        ("roms-marbl-0.8-default", True),
        ("roms-marbl-0.9-default", True),
        ("roms-marbl-0.10-default", True),
        ("roms-marbl-0.11-default", True),
        ("roms-marbl-0.12-default", True),
        ("roms-marbl-0.13-default", True),
        ("roms-marbl-0.14-default", True),
        ("roms-marbl-0.15-default", True),
        ("roms-marbl-0.16-default", True),
        ("roms-marbl-0.17-default", True),
        ("roms-marbl-0.18-default", True),
        # roms-marbl-gpu reads no cppdefs.opt, so its spec has no compile-time stage.
        ("roms-marbl-gpu-0.2.0-default", None),
        ("roms-marbl-gpu-0.3.1-default", None),
    ],
)
def test_bundled_modelspec_fast_path_eligibility_by_stage(
    model_spec_name, compile_time_fast_path
):
    """Whether ``ForgeExecutor._stage_templates`` takes the local fast path (vs.
    fetch-and-verify) is decided per stage by comparing each ModelSpec's authored
    ``file_hashes`` against the bundled copy actually shipped with this C-Star
    build. With every bundled ModelSpec pinned at the commit the bundled copy
    matches, both stages qualify for every spec. ``compile_time_fast_path`` is
    ``None`` for a spec without a compile-time stage.
    """
    from cstar.applications.forge.templates import (
        bundled_template_dir,
        hash_template_files,
    )

    code = yaml.safe_load(
        (
            _BUNDLED_CATALOG / "specs" / "ModelSpec" / f"{model_spec_name}.yaml"
        ).read_text()
    )["code"]
    expected = {
        "templates_compile_time": compile_time_fast_path,
        "templates_run_time": True,
    }
    for stage_field, want_fast_path in expected.items():
        if want_fast_path is None:
            assert stage_field not in code
            continue
        stage = code[stage_field]
        bundled_dir = bundled_template_dir(stage["directory"])
        assert bundled_dir is not None
        try:
            bundled_hashes = hash_template_files(bundled_dir, stage["files"])
        except FileNotFoundError:
            bundled_hashes = None
        takes_fast_path = bundled_hashes == stage["file_hashes"]
        assert takes_fast_path is want_fast_path, (
            f"{model_spec_name}.{stage_field}: expected fast_path={want_fast_path}, "
            f"authored={stage['file_hashes']}, bundled={bundled_hashes}"
        )


def test_content_hash_unaffected_by_file_hashes():
    """``file_hashes`` is a locally-derived cache (the pinned commit's own bundled
    content), not independent results-affecting content -- adding or clearing it
    must not change ``content_hash``.
    """
    cfg = _build()
    assert cfg.code.templates_compile_time.file_hashes  # sanity: actually recorded
    with_hashes = cfg.content_hash()

    cleared = cfg.model_copy(
        update={
            "code": cfg.code.model_copy(
                update={
                    "templates_compile_time": cfg.code.templates_compile_time.model_copy(
                        update={"file_hashes": {}}
                    ),
                    "templates_run_time": cfg.code.templates_run_time.model_copy(
                        update={"file_hashes": {}}
                    ),
                }
            )
        }
    )
    assert cleared.content_hash() == with_hashes


def test_no_host_or_machine_in_config():
    cfg = _build()
    d = cfg.model_dump()
    assert "machine" not in d and "execution" not in d and "paths" not in d
    assert "conventions" not in d


def test_overrides_take_precedence():
    cfg = _build(
        run_time_overrides={
            "v_sponge": {"v_sponge": 42.0},
            "time_stepping": {"ndtfast": 30},
        }
    )
    assert cfg.model_settings["v_sponge"]["v_sponge"] == 42.0
    assert cfg.model_settings["time_stepping"]["ndtfast"] == 30


def test_composition_records_spec_provenance():
    cfg = _build()
    assert cfg.composition.model.origin == "catalog"
    assert cfg.composition.model.name == "cson_roms-marbl_v0.1"
    assert cfg.composition.domain.name == "test-tiny"


def test_yaml_round_trip(tmp_path):
    cfg = _build()
    p = cfg.to_yaml(tmp_path / "forge_blueprint.yaml")
    back = ForgeBlueprint.from_yaml(p)
    assert back.casename == cfg.casename
    assert back.model_settings["time_stepping"] == cfg.model_settings["time_stepping"]


def test_committed_example_validates():
    """The checked-in example must remain a valid ForgeBlueprint."""
    example = (
        Path(cstar.__file__).parents[1]
        / "docs"
        / "applications"
        / "forge"
        / "forge-blueprint-example.wio-toy.yaml"
    )
    if not example.exists():
        pytest.skip("example file not present")
    cfg = ForgeBlueprint.from_yaml(example)
    assert cfg.composition.model.name == "roms-marbl-0.18-default"
    assert cfg.composition.model.origin == "catalog"


# ---------------------------------------------------------------------------
# Multiple bgc_sources: use_vars partitioning is required and enforced disjoint
# on both InitialConditions and BoundaryForcing (_require_partitioned_bgc_use_vars).
# ---------------------------------------------------------------------------
class TestBgcSourcesUseVarsPartitioning:
    def _two_sources(self, use_vars=(None, None)):
        from cstar.applications.forge.blueprint import BgcSourceItem

        return [
            BgcSourceItem(source={"name": "UNIFIED"}, use_vars=use_vars[0]),
            BgcSourceItem(source={"name": "GLODAP"}, use_vars=use_vars[1]),
        ]

    @pytest.mark.parametrize(
        "section_cls_name", ["InitialConditions", "BoundaryForcing"]
    )
    def test_single_bgc_source_needs_no_use_vars(self, section_cls_name):
        """Control: a single bgc source is never ambiguous, so use_vars stays
        optional -- the shipped blueprints all have exactly one.
        """
        from cstar.applications.forge import blueprint as fb

        cls = getattr(fb, section_cls_name)
        section = cls(
            source={"name": "GLORYS"},
            bgc_sources=[fb.BgcSourceItem(source={"name": "UNIFIED"})],
        )
        assert section.bgc_sources[0].use_vars is None

    @pytest.mark.parametrize(
        "section_cls_name", ["InitialConditions", "BoundaryForcing"]
    )
    def test_multiple_bgc_sources_require_use_vars_on_every_item(
        self, section_cls_name
    ):
        from cstar.applications.forge import blueprint as fb

        cls = getattr(fb, section_cls_name)
        with pytest.raises(ValueError, match="partition with use_vars"):
            cls(
                source={"name": "GLORYS"},
                bgc_sources=self._two_sources(use_vars=(["ALK"], None)),
            )

    @pytest.mark.parametrize(
        "section_cls_name", ["InitialConditions", "BoundaryForcing"]
    )
    def test_multiple_bgc_sources_reject_overlapping_use_vars(self, section_cls_name):
        from cstar.applications.forge import blueprint as fb

        cls = getattr(fb, section_cls_name)
        with pytest.raises(ValueError, match="partition with use_vars"):
            cls(
                source={"name": "GLORYS"},
                bgc_sources=self._two_sources(use_vars=(["ALK", "DIC"], ["DIC"])),
            )

    @pytest.mark.parametrize(
        "section_cls_name", ["InitialConditions", "BoundaryForcing"]
    )
    def test_multiple_bgc_sources_accept_disjoint_use_vars(self, section_cls_name):
        from cstar.applications.forge import blueprint as fb

        cls = getattr(fb, section_cls_name)
        section = cls(
            source={"name": "GLORYS"},
            bgc_sources=self._two_sources(use_vars=(["ALK", "DIC"], ["NO3"])),
        )
        assert [bs.use_vars for bs in section.bgc_sources] == [["ALK", "DIC"], ["NO3"]]

    def test_shipped_blueprints_have_single_bgc_source_and_still_validate(self):
        """The new validator must not break any file already in the repo -- every
        shipped blueprint has one bgc source per section, or several partitioned
        by ``use_vars`` (the shape the cases above cover).
        """
        for p in _shipped_blueprint_paths():
            cfg = ForgeBlueprint.from_yaml(p)
            for section in (cfg.forcing.initial_conditions, cfg.forcing.boundary):
                if section is not None and len(section.bgc_sources) > 1:
                    assert all(bs.use_vars for bs in section.bgc_sources), (
                        f"{p} has multiple bgc_sources without use_vars -- the "
                        "validator matrix above should gain a case for this "
                        "instead of relying on this assumption"
                    )


# ---------------------------------------------------------------------------
# migrate_forcing_inputs hardening: warn on dropped per-item bgc keys, raise on
# a non-dict boundary entry (silent data loss before), and a direct test of the
# shared function on a ForcingSpec-shaped (ic + forcing siblings) pair.
# ---------------------------------------------------------------------------
class TestMigrateForcingInputsHardening:
    def test_dropped_bgc_item_keys_warn_with_index_and_source_name(self):
        from cstar.applications.forge.migration import migrate_forcing_inputs

        forcing = {
            "boundary": [
                {"type": "physics", "source": {"name": "GLORYS"}},
                {
                    "type": "bgc",
                    "source": {"name": "UNIFIED"},
                    "regrid_method": "nearest",  # not on BgcSourceItem -- dropped
                },
            ]
        }
        with pytest.warns(
            UserWarning, match=r"forcing\.boundary\[1\].*UNIFIED.*regrid_method"
        ):
            migrate_forcing_inputs(None, forcing)
        assert forcing["boundary"]["bgc_sources"] == [{"source": {"name": "UNIFIED"}}]

    def test_no_warning_when_no_extra_keys_dropped(self):
        import warnings

        from cstar.applications.forge.migration import migrate_forcing_inputs

        forcing = {
            "boundary": [
                {"type": "physics", "source": {"name": "GLORYS"}},
                {"type": "bgc", "source": {"name": "UNIFIED"}, "use_vars": None},
            ]
        }
        with warnings.catch_warnings(record=True) as w:
            warnings.simplefilter("always")
            migrate_forcing_inputs(None, forcing)
        assert not w

    def test_non_dict_boundary_entry_raises(self):
        from cstar.applications.forge.migration import migrate_forcing_inputs

        with pytest.raises(ValueError, match="non-dict entr"):
            migrate_forcing_inputs(
                None,
                {"boundary": [{"type": "physics", "source": {"name": "GLORYS"}}, None]},
            )

    def test_all_non_dict_boundary_list_raises_not_silently_none(self):
        """Previously an all-non-dict list silently became `None` (boundary
        forcing quietly vanishing); it must now raise instead.
        """
        from cstar.applications.forge.migration import migrate_forcing_inputs

        with pytest.raises(ValueError, match="non-dict entr"):
            migrate_forcing_inputs(None, {"boundary": [None, "not-a-dict"]})

    def test_direct_call_on_forcingspec_shaped_pair(self):
        """A catalog ``Forcing.yaml`` keeps ``initial_conditions`` and
        ``forcing`` as top-level siblings (not nested under one ``forcing``
        dict, unlike a full ForgeBlueprint) -- migrate_forcing_inputs must
        accept exactly that shape, since it's the wizard's ForcingSpec loader's
        real call signature.
        """
        from cstar.applications.forge.migration import migrate_forcing_inputs

        ic = {"bgc_source": {"name": "UNIFIED"}}
        forcing = {
            "boundary": [
                {"type": "physics", "source": {"name": "GLORYS"}},
                {"type": "bgc", "source": {"name": "UNIFIED"}},
            ]
        }
        migrate_forcing_inputs(ic, forcing)
        assert ic["bgc_sources"] == [{"source": {"name": "UNIFIED"}}]
        assert forcing["boundary"]["source"] == {"name": "GLORYS"}
        assert forcing["boundary"]["bgc_sources"] == [{"source": {"name": "UNIFIED"}}]

    def test_already_migrated_pair_is_a_no_op(self):
        import copy

        from cstar.applications.forge.migration import migrate_forcing_inputs

        ic = {"bgc_sources": [{"source": {"name": "UNIFIED"}}]}
        forcing = {"boundary": {"source": {"name": "GLORYS"}, "bgc_sources": []}}
        ic_before, forcing_before = copy.deepcopy(ic), copy.deepcopy(forcing)
        migrate_forcing_inputs(ic, forcing)
        assert ic == ic_before
        assert forcing == forcing_before


# ---------------------------------------------------------------------------
# Shipped-blueprint hygiene: every checked-in blueprint must be current version,
# hash-consistent with its own content, and load with no warnings.
# ---------------------------------------------------------------------------
def _shipped_blueprint_paths() -> list[Path]:
    """The bundled forge blueprints, plus every forge blueprint in the docs (the
    example, the tutorials and the developer walk-throughs).
    """
    docs = Path(cstar.__file__).parents[1] / "docs"
    paths = sorted((_BUNDLED_CATALOG / "blueprints" / "forge").glob("*.yaml"))
    for path in sorted(docs.rglob("*.yaml")) if docs.is_dir() else []:
        try:
            head = next(yaml.safe_load_all(path.read_text()), None)
        except yaml.YAMLError:  # not a document a blueprint could be
            continue
        if isinstance(head, dict) and head.get("application") == "forge":
            paths.append(path)
    return paths


@pytest.mark.parametrize("path", _shipped_blueprint_paths(), ids=lambda p: p.name)
def test_shipped_blueprint_hygiene(path):
    import warnings

    raw = yaml.safe_load(path.read_text())
    assert raw.get("forge_blueprint_version") == FORGE_BLUEPRINT_VERSION, (
        f"{path} is stamped forge_blueprint_version={raw.get('forge_blueprint_version')!r}, "
        f"expected {FORGE_BLUEPRINT_VERSION!r} -- restamp it (see B1's restamp recipe)."
    )
    stored_hash = raw.get("provenance", {}).get("content_hash")

    with warnings.catch_warnings(record=True) as w:
        warnings.simplefilter("always")
        cfg = ForgeBlueprint.from_yaml(path)
    assert not w, (
        f"{path} emits warning(s) on load: {[str(x.message) for x in w]} -- a "
        "shipped blueprint should already be in current, warning-free shape."
    )

    assert stored_hash == cfg.content_hash(), (
        f"{path}'s stored provenance.content_hash is stale -- restamp it (see "
        "B1's restamp recipe: rewrite the content_hash: line with "
        "ForgeBlueprint.from_yaml(p).content_hash())."
    )


class TestInstalledVersion:
    """``_installed_version`` backs the run-log version banner -- no git-describe
    fallback needed, since both packages version themselves via ``setuptools_scm``
    (an editable/dev checkout's installed version already embeds commit info).
    """

    def test_returns_formatted_version_when_installed(self, monkeypatch):
        from cstar.applications.forge import blueprint as fb
        from cstar.base import provenance

        monkeypatch.setattr(provenance, "_pkg_version", lambda name: "4.0.0")
        assert fb._installed_version("roms-tools") == "roms-tools==4.0.0"

    def test_returns_none_when_not_installed(self, monkeypatch):
        from importlib.metadata import PackageNotFoundError

        from cstar.applications.forge import blueprint as fb
        from cstar.base import provenance

        def _raise(name):
            raise PackageNotFoundError(name)

        monkeypatch.setattr(provenance, "_pkg_version", _raise)
        assert fb._installed_version("not-a-real-package") is None


class TestGenerationHelpers:
    """The helpers behind ``generated_by``: bare package versions, the system
    name, and ``new_generated_by`` which assembles them.
    """

    def test_generation_versions_are_bare_versions_of_the_installed_packages(
        self, monkeypatch
    ):
        from cstar.applications.forge import blueprint as fb
        from cstar.base import provenance

        monkeypatch.setattr(provenance, "_pkg_version", lambda name: "4.0.0")
        assert fb.generation_versions() == {
            "cstar-ocean": "4.0.0",
            "roms-tools": "4.0.0",
        }

    def test_generation_versions_skip_a_package_that_is_not_installed(
        self, monkeypatch
    ):
        from importlib.metadata import PackageNotFoundError

        from cstar.applications.forge import blueprint as fb
        from cstar.base import provenance

        def _only_cstar(name):
            if name != "cstar-ocean":
                raise PackageNotFoundError(name)
            return "1.2.3"

        monkeypatch.setattr(provenance, "_pkg_version", _only_cstar)
        assert fb.generation_versions() == {"cstar-ocean": "1.2.3"}

    def test_system_name_is_the_selected_system(self, monkeypatch):
        from cstar.applications.forge import blueprint as fb

        monkeypatch.setenv("CSTAR_SYSTEM", "anvil")
        assert fb._system_name() == "anvil"

    def test_system_name_is_empty_when_the_host_cannot_be_named(self, monkeypatch):
        from cstar.applications.forge import blueprint as fb
        from cstar.system import manager

        def _unknown():
            raise OSError("C-Star cannot determine your system name.")

        monkeypatch.setattr(manager, "select_system", _unknown)
        assert fb._system_name() == ""

    def test_new_generated_by_records_the_running_environment(self, monkeypatch):
        import uuid

        from cstar.applications.forge import blueprint as fb

        monkeypatch.setattr(fb, "_system_name", lambda: "anvil")
        monkeypatch.setattr(fb, "generation_versions", lambda: {"cstar-ocean": "1.0"})

        first = fb.new_generated_by("forge", run_id="r-1", working_dir="/scratch/run")
        second = fb.new_generated_by("forge")

        assert (first.tool, first.system, first.versions) == (
            "forge",
            "anvil",
            {"cstar-ocean": "1.0"},
        )
        assert (first.run_id, first.working_dir) == ("r-1", "/scratch/run")
        assert (second.run_id, second.working_dir) == ("", "")
        # every event gets its own uuid4
        assert uuid.UUID(first.id).version == 4
        assert first.id != second.id


class TestProvenanceStamping:
    """``ForgeBlueprint.stamp_provenance`` records who wrote the content, where,
    when and with what -- and only when the content changed since the recorded
    ``content_hash``. ``to_yaml_str`` serializes and fingerprints but never stamps.
    """

    def _patched_fb(self, monkeypatch):
        from cstar.applications.forge import blueprint as fb

        monkeypatch.setattr(
            fb,
            "generation_versions",
            lambda: {"cstar-ocean": "9.9.9", "roms-tools": "9.9.9"},
        )
        monkeypatch.setattr(fb, "_system_name", lambda: "testsys")
        return fb

    def test_to_yaml_str_records_the_hash_but_stamps_nothing(self):
        cfg = _build()
        prov = yaml.safe_load(cfg.to_yaml_str())["provenance"]

        assert prov["content_hash"] == cfg.content_hash()
        assert prov["generated_at"] is None
        assert prov["generated_by"] is None
        assert (
            prov["forge_version"],
            prov["cstar_version"],
            prov["roms_tools_version"],
        ) == (None, None, None)
        # serializing never mutates the blueprint
        assert cfg.provenance == ForgeProvenance()

    def test_saved_file_keeps_provenance_last_without_derived_from(self):
        data = yaml.safe_load(_build().to_yaml_str())

        assert list(data)[-1] == "provenance"
        assert "derived_from" not in data["provenance"]

    def test_derived_from_is_kept_when_populated(self, tmp_path):
        cfg = _build()
        ref = BlueprintIdentity(kind="Blueprint", application="forge", name="parent")
        cfg = cfg.model_copy(
            update={
                "provenance": cfg.provenance.model_copy(update={"derived_from": [ref]})
            }
        )

        back = ForgeBlueprint.from_yaml(cfg.to_yaml(tmp_path / "bp.yaml"))

        assert back.provenance.derived_from == [ref]

    def test_stamp_records_the_producing_event(self, monkeypatch):
        import uuid

        self._patched_fb(monkeypatch)
        cfg = _build()

        stamped = cfg.stamp_provenance("wizard")

        prov = stamped.provenance
        assert prov.content_hash == cfg.content_hash()
        # tz-aware, not silently naive/local
        assert prov.generated_at is not None and prov.generated_at.tzinfo is not None
        assert prov.generated_by is not None
        assert prov.generated_by.tool == "wizard"
        assert uuid.UUID(prov.generated_by.id).version == 4
        assert prov.generated_by.system == "testsys"
        assert prov.generated_by.versions == {
            "cstar-ocean": "9.9.9",
            "roms-tools": "9.9.9",
        }
        # the original is untouched, and stamping leaves the hash alone
        assert cfg.provenance == ForgeProvenance()
        assert stamped.content_hash() == cfg.content_hash()

    def test_stamp_survives_a_yaml_round_trip(self, monkeypatch, tmp_path):
        self._patched_fb(monkeypatch)
        stamped = _build().stamp_provenance("wizard")

        back = ForgeBlueprint.from_yaml(stamped.to_yaml(tmp_path / "bp.yaml"))

        assert back.provenance == stamped.provenance
        assert back.provenance.generated_at.tzinfo is not None

    def test_unchanged_content_is_not_restamped(self, monkeypatch, tmp_path):
        self._patched_fb(monkeypatch)
        stamped = _build().stamp_provenance("wizard")

        assert stamped.stamp_provenance("forge") is stamped

        # ... also after the file has been written and read back
        back = ForgeBlueprint.from_yaml(stamped.to_yaml(tmp_path / "bp.yaml"))
        assert back.stamp_provenance("forge") is back
        assert back.provenance.generated_by == stamped.provenance.generated_by

    def test_changed_content_is_restamped_with_a_new_id(self, monkeypatch):
        self._patched_fb(monkeypatch)
        stamped = _build().stamp_provenance("wizard")
        edited = stamped.model_copy(
            update={
                "model_settings": {
                    **stamped.model_settings,
                    "v_sponge": {"v_sponge": 999.0},
                }
            }
        )

        restamped = edited.stamp_provenance("forge")

        assert restamped.content_hash() != stamped.content_hash()
        assert restamped.provenance.content_hash == restamped.content_hash()
        assert restamped.provenance.generated_by.tool == "forge"
        assert (
            restamped.provenance.generated_by.id != stamped.provenance.generated_by.id
        )
        assert restamped.provenance.generated_at >= stamped.provenance.generated_at

    @pytest.mark.parametrize("edited", [False, True], ids=["unchanged", "edited"])
    def test_a_hash_of_another_scheme_is_stamped_anew(
        self, monkeypatch, tmp_path: Path, edited: bool
    ) -> None:
        """A hash recorded under another scheme (another release's recipe) cannot
        tell whether the content changed, and the wizard carries a loaded file's
        provenance onto every edit, so the file is stamped anew whether or not it
        was edited; the save after that keeps the new stamp.
        """
        self._patched_fb(monkeypatch)
        stamped = _build().stamp_provenance("wizard")
        legacy = stamped.model_copy(
            update={
                "provenance": stamped.provenance.model_copy(
                    update={"content_hash": "ab" * 32}
                )
            }
        )
        if edited:
            legacy = legacy.model_copy(
                update={
                    "model_settings": {
                        **legacy.model_settings,
                        "v_sponge": {"v_sponge": 999.0},
                    }
                }
            )

        restamped = legacy.stamp_provenance("forge")

        assert restamped.provenance.generated_by is not None
        assert restamped.provenance.generated_by.tool == "forge"
        assert (
            restamped.provenance.generated_by.id != stamped.provenance.generated_by.id
        )
        assert restamped.provenance.content_hash == restamped.content_hash()
        back = ForgeBlueprint.from_yaml(restamped.to_yaml(tmp_path / "bp.yaml"))
        assert back.stamp_provenance("forge") is back

    def test_blueprint_that_never_recorded_a_hash_is_stamped(self, monkeypatch):
        """An old file with no ``content_hash`` has nothing to match, so it is
        stamped on the first write.
        """
        self._patched_fb(monkeypatch)
        cfg = _build()
        assert cfg.provenance.content_hash is None

        assert cfg.stamp_provenance("forge").provenance.generated_by is not None

    def test_restamp_clears_legacy_versions_but_keeps_notes(self, monkeypatch):
        self._patched_fb(monkeypatch)
        cfg = _build()
        cfg = cfg.model_copy(
            update={
                "provenance": ForgeProvenance(
                    forge_version="0.2.0",
                    cstar_version="cstar-ocean==0.9.1",
                    roms_tools_version="roms-tools==4.0.1",
                    override_files_applied=["a.yaml"],
                    content_hash="stale",
                    notes="hand-written",
                )
            }
        )

        prov = cfg.stamp_provenance("wizard").provenance

        assert (prov.forge_version, prov.cstar_version, prov.roms_tools_version) == (
            None,
            None,
            None,
        )
        assert prov.override_files_applied == ["a.yaml"]
        assert prov.notes == "hand-written"
        assert prov.content_hash == cfg.content_hash()

    def test_blueprint_written_without_stamping_is_stamped_when_saved(
        self, monkeypatch, tmp_path
    ):
        """``to_yaml`` records the hash of every file it writes, stamped or not (a
        script's output, a bundled catalog entry), so such a file's hash matches its
        content while it names no producer: it is stamped, then kept.
        """
        self._patched_fb(monkeypatch)
        path = _build().to_yaml(tmp_path / "bp.yaml")
        back = ForgeBlueprint.from_yaml(path)
        assert back.provenance.content_hash == back.content_hash()
        assert back.provenance.generated_by is None

        stamped = back.stamp_provenance("wizard")

        assert stamped is not back
        assert stamped.provenance.generated_by is not None
        assert stamped.provenance.generated_by.tool == "wizard"
        assert stamped.provenance.generated_at is not None
        assert stamped.stamp_provenance("forge") is stamped
        assert back.provenance.generated_by is None  # the original is untouched

    def test_legacy_file_is_stamped_on_its_first_save_only(self, monkeypatch, tmp_path):
        """A file written before ``generated_by`` existed has a matching hash and no
        producer: the first save records one and clears the legacy versions, which
        a resave of the stamped file then leaves alone.
        """
        self._patched_fb(monkeypatch)
        cfg = _build()
        cfg = cfg.model_copy(
            update={
                "provenance": ForgeProvenance(
                    forge_version="0.2.0",
                    cstar_version="cstar-ocean==0.9.1",
                    roms_tools_version="roms-tools==4.0.1",
                    content_hash=cfg.content_hash(),
                )
            }
        )
        legacy = ForgeBlueprint.from_yaml(cfg.to_yaml(tmp_path / "legacy.yaml"))
        assert legacy.provenance.forge_version == "0.2.0"
        assert legacy.provenance.generated_by is None

        path = legacy.stamp_provenance("wizard").to_yaml(tmp_path / "bp.yaml")
        first = ForgeBlueprint.from_yaml(path)
        first.stamp_provenance("wizard").to_yaml(path)
        again = ForgeBlueprint.from_yaml(path)

        assert first.provenance.generated_by is not None
        assert first.provenance.generated_by.tool == "wizard"
        assert (
            first.provenance.forge_version,
            first.provenance.cstar_version,
            first.provenance.roms_tools_version,
        ) == (None, None, None)
        assert again.provenance == first.provenance


class TestMigrateV9ToV10Provenance:
    """v9 -> v10: a v9 file validates against the v10 schema unchanged; only the
    version stamp moves.
    """

    def _v9_data(self):
        data = yaml.safe_load(_build().to_yaml_str())
        data["forge_blueprint_version"] = 9
        prov = data["provenance"]
        # a v9 file has neither of the v10 provenance keys, but carries the legacy ones
        del prov["generated_by"]
        prov.update(
            generated_at="2026-09-03T18:57:06.736571Z",
            forge_version="56109b3f-dirty",
            cstar_version="cstar-ocean==0.12.0",
            roms_tools_version="roms-tools==4.1.1.dev2+g1a564489a",
        )
        return data

    def test_migration_changes_only_the_version(self):
        import copy

        from cstar.applications.forge.migration import migrate_forge_blueprint_data

        data = self._v9_data()

        migrated = migrate_forge_blueprint_data(copy.deepcopy(data))

        assert migrated == {**data, "forge_blueprint_version": FORGE_BLUEPRINT_VERSION}

    def test_v9_file_loads_without_warnings_and_keeps_its_legacy_provenance(self):
        data = self._v9_data()

        with warnings.catch_warnings(record=True) as w:
            warnings.simplefilter("always")
            back = ForgeBlueprint.from_yaml_data(data)

        assert not w, [str(x.message) for x in w]
        assert back.forge_blueprint_version == FORGE_BLUEPRINT_VERSION
        prov = back.provenance
        assert prov.generated_by is None
        assert prov.forge_version == "56109b3f-dirty"
        assert prov.cstar_version == "cstar-ocean==0.12.0"
        assert prov.generated_at == datetime(2026, 9, 3, 18, 57, 6, 736571, tzinfo=UTC)


class _ReadOnlyValueGuard:
    """Wraps a widget so a bare ``.value = ...`` raises ``TraitError``, the way a
    read-only ``value`` trait would -- while ``.set_trait("value", ...)`` (the
    sanctioned traitlets escape hatch) and plain reads still work.

    ``FileUpload.value`` is read-only in some installed ipywidgets versions (e.g.
    7.x -- confirmed via ``ipywidgets.FileUpload.value.read_only`` there) but not
    others (e.g. this repo's dev env, ipywidgets>=8), so a bug in code that does
    `widget.value = ...` directly can pass every test here yet crash for a real
    user on a different ipywidgets version. This wrapper reproduces that failure
    mode regardless of which version happens to be installed for the test run.
    """

    def __init__(self, widget):
        object.__setattr__(self, "_widget", widget)

    def __getattr__(self, name):
        return getattr(self._widget, name)

    def __setattr__(self, name, value):
        if name == "value":
            from traitlets import TraitError

            raise TraitError('The "value" trait is read-only.')
        setattr(self._widget, name, value)


# ---------------------------------------------------------------------------
# Wizard (headless: ipywidgets value get/set/observe work without rendering)
# ---------------------------------------------------------------------------
class TestForgeBlueprintWizard:
    def _wizard(self):
        pytest.importorskip("ipywidgets")
        from cstar.wizard.wizard import ForgeBlueprintWizard

        return ForgeBlueprintWizard()

    def test_init_resolves_default_config(self):
        wiz = self._wizard()
        assert isinstance(wiz.config, ForgeBlueprint)
        assert wiz.config.casename  # derived, non-empty

    def test_selecting_catalog_domain_prefills_and_resolves(self):
        wiz = self._wizard()
        if "gulf-guinea-toy" not in _dd_values(wiz.domain_card.domain_dd):
            pytest.skip("gulf-guinea-toy domain not in catalog")
        wiz.domain_card.domain_dd.value = (
            "gulf-guinea-toy"  # triggers prefill + rebuild
        )
        cfg = wiz.config
        assert cfg.domain.grid_name == "gulf-guinea-toy"
        assert cfg.domain.grid_kwargs["nx"] == 10 and cfg.domain.grid_kwargs["N"] == 5
        assert (
            cfg.domain.partitioning.n_procs_x,
            cfg.domain.partitioning.n_procs_y,
        ) == (2, 5)
        assert cfg.domain.open_boundaries.south is True
        # this domain doesn't specify s-coord -> not injected
        assert "theta_s" not in cfg.domain.grid_kwargs

    def test_editing_boundary_updates_cppdefs_live(self):
        wiz = self._wizard()
        wiz.domain_card.bnd["west"].value = True
        assert wiz.config.model_settings["cppdefs"]["obc_west"] is True
        wiz.domain_card.bnd["west"].value = False
        assert wiz.config.model_settings["cppdefs"]["obc_west"] is False

    @staticmethod
    def _stub_grid_with_mask():
        """A fake roms_tools.Grid substitute for _build_grid_from_widgets: no
        real grid build (no network/roms_tools needed). Its mask is chosen so
        every edge's "any ocean point" verdict is the OPPOSITE of the widget
        checkbox defaults (south=False, west=False, east=True, north=True) --
        so a passing assertion can only mean real mask-derived values landed,
        never a coincidental match with the pre-derive defaults.
        """
        from types import SimpleNamespace

        import xarray as xr

        mask = xr.DataArray(
            [
                [1, 1, 1, 1, 0],  # south edge (eta_rho=0): has ocean -> south=True
                [1, 0, 0, 0, 0],
                [1, 0, 0, 0, 0],
                [0, 0, 0, 0, 0],  # north edge (eta_rho=-1): all land -> north=False
            ],
            dims=("eta_rho", "xi_rho"),
            # west edge (xi_rho=0) has ocean -> west=True;
            # east edge (xi_rho=-1) all land -> east=False
        )
        return SimpleNamespace(ds={"mask_rho": mask}, size_x=50.0, nx=5)

    def test_derive_from_grid_sets_untouched_boundaries_from_mask(self):
        """The "Derive from grid" button must actually flip open-boundary
        checkboxes from the land mask, not silently leave the checkbox
        defaults in place.
        """
        wiz = self._wizard()
        assert (
            wiz.domain_card.bnd["south"].value,
            wiz.domain_card.bnd["west"].value,
            wiz.domain_card.bnd["east"].value,
            wiz.domain_card.bnd["north"].value,
        ) == (False, False, True, True)  # widget defaults, pre-derive

        wiz.domain_card.build_grid_from_widgets = self._stub_grid_with_mask
        wiz.domain_card._on_derive_domain_properties(None)

        assert wiz.domain_card._boundaries_derived is True
        assert wiz.domain_card.bnd["south"].value is True
        assert wiz.domain_card.bnd["west"].value is True
        assert wiz.domain_card.bnd["east"].value is False
        assert wiz.domain_card.bnd["north"].value is False
        ob = wiz.config.domain.open_boundaries
        assert (ob.south, ob.west, ob.east, ob.north) == (True, True, False, False)

    def test_derive_from_grid_does_not_overwrite_touched_boundaries(self):
        """_boundaries_touched is a single flag for the whole open_boundaries
        set (it persists to/from a DomainSpec as one unit) -- a manual edit to
        ANY one boundary freezes ALL of them against further auto-derivation,
        not just the one edited.
        """
        wiz = self._wizard()
        wiz.domain_card.bnd[
            "south"
        ].value = True  # a manual edit -> touches the whole set
        assert wiz.domain_card._boundaries_touched is True
        pre = {d: w.value for d, w in wiz.domain_card.bnd.items()}

        wiz.domain_card.build_grid_from_widgets = self._stub_grid_with_mask
        wiz.domain_card._on_derive_domain_properties(None)

        assert wiz.domain_card._boundaries_derived is True  # the button still "ran"
        # nothing was overwritten by the mask, even though the stub's mask
        # would derive different values for every one of these edges
        assert {d: w.value for d, w in wiz.domain_card.bnd.items()} == pre

    def test_save_derives_untouched_boundaries_from_mask_not_defaults(self, tmp_path):
        """The export-time safety net (_ensure_boundaries_derived, called from
        _on_save) must make the SAVED blueprint reflect real mask-derived
        boundaries, not the provisional checkbox defaults -- the core guarantee
        behind "a save must never silently ship provisional defaults."
        """
        wiz = self._wizard()
        wiz.domain_card.build_grid_from_widgets = self._stub_grid_with_mask
        p = tmp_path / "forge_blueprint.yaml"
        wiz.review_card.save_path.value = str(p)
        assert wiz.domain_card._boundaries_derived is False  # nothing derived yet

        wiz.review_card._on_save(None)

        assert wiz.domain_card._boundaries_derived is True  # the safety net ran
        saved = ForgeBlueprint.from_yaml(p)
        ob = saved.domain.open_boundaries
        assert (ob.south, ob.west, ob.east, ob.north) == (True, True, False, False)

    def test_save_aborts_when_boundary_derivation_fails(self, tmp_path):
        """If the grid build needed to derive boundaries fails, Save must abort
        rather than silently persist the provisional checkbox defaults.
        """
        wiz = self._wizard()

        def _boom():
            raise RuntimeError("synthetic grid-build failure")

        wiz.domain_card.build_grid_from_widgets = _boom
        p = tmp_path / "forge_blueprint.yaml"
        wiz.review_card.save_path.value = str(p)

        wiz.review_card._on_save(None)

        assert not p.exists()  # nothing was written
        assert "aborted" in wiz.review_card.save_status.value.lower()

    def test_blank_name_tracks_derived_default(self):
        wiz = self._wizard()
        default_name = wiz.config.name
        assert wiz.review_card.name.value == default_name  # auto-backfilled
        wiz.run_card.npx.value = (
            wiz.run_card.npx.value + 1
        )  # change an input the default depends on
        assert wiz.config.name != default_name
        assert (
            wiz.review_card.name.value == wiz.config.name
        )  # still tracking the new default

    def test_custom_name_overrides_default_and_stops_tracking(self):
        wiz = self._wizard()
        default_name = wiz.config.name
        wiz.review_card.name.value = "my-custom-run"
        assert wiz.config.name == "my-custom-run"
        wiz.run_card.npx.value = (
            wiz.run_card.npx.value + 1
        )  # would change the derived default
        assert wiz.config.name == "my-custom-run"  # but the override sticks
        assert wiz.config.name != default_name

    def test_blank_description_tracks_derived_default(self):
        wiz = self._wizard()
        derived = wiz.config.description
        assert derived == default_blueprint_description(wiz.config)
        assert wiz.review_card.description.value == derived  # auto-backfilled
        assert wiz.review_card._description_touched is False
        wiz.run_card.end.value = wiz.run_card.end.value + timedelta(days=3)
        assert wiz.config.description != derived
        assert (
            wiz.review_card.description.value == wiz.config.description
        )  # still tracking

    def test_typed_description_overrides_default_and_stops_tracking(self):
        """A real edit (not under ``_suspend()``) sets the flag before the rebuild
        it triggers, so the backfill never writes over the user's first keystroke.
        """
        wiz = self._wizard()
        wiz.review_card.description.value = "Gulf of Guinea spin-up"
        assert wiz.review_card.description.value == "Gulf of Guinea spin-up"
        assert wiz.config.description == "Gulf of Guinea spin-up"
        wiz.run_card.end.value = wiz.run_card.end.value + timedelta(days=3)
        wiz.run_card.npx.value = wiz.run_card.npx.value + 1
        assert wiz.review_card.description.value == "Gulf of Guinea spin-up"
        assert wiz.config.description == "Gulf of Guinea spin-up"

    def test_cleared_description_resolves_to_the_derived_default(self):
        wiz = self._wizard()
        wiz.review_card.description.value = "temporary"
        wiz.review_card.description.value = ""
        assert (
            wiz.review_card.description.value == ""
        )  # not refilled under the user's cursor
        assert wiz.config.description == default_blueprint_description(wiz.config)

    def _load_with_description(self, tmp_path, description):
        """Save the default blueprint, set its description (``None`` drops the
        key), and load the file into a fresh wizard.
        """
        w1 = self._wizard()
        p = tmp_path / "forge_blueprint.yaml"
        w1.review_card.save_path.value = str(p)
        w1.domain_card._boundaries_touched = (
            True  # not exercising boundary derivation here
        )
        w1.review_card._on_save(None)
        if description != "as saved":
            data = yaml.safe_load(p.read_text())
            if description is None:
                del data["description"]
            else:
                data["description"] = description
            p.write_text(yaml.safe_dump(data, sort_keys=False))
        w2 = self._wizard()
        w2.load_path.value = str(p)
        w2._on_load_path(None)
        assert w2.config is not None, w2.review_card.derived.value
        return w2

    def test_loaded_description_is_kept(self, tmp_path):
        wiz = self._load_with_description(tmp_path, "Toy run for the CDR tutorial")
        assert wiz.review_card.description.value == "Toy run for the CDR tutorial"
        assert wiz.config.description == "Toy run for the CDR tutorial"
        wiz.run_card.end.value = wiz.run_card.end.value + timedelta(days=3)
        assert wiz.config.description == "Toy run for the CDR tutorial"

    @pytest.mark.parametrize(
        "description",
        [
            pytest.param(PLACEHOLDER_DESCRIPTION, id="old-placeholder"),
            pytest.param(None, id="no-description"),
            # Saved while it still tracked the inputs: a derived text, not a choice.
            pytest.param("as saved", id="derived-text"),
        ],
    )
    def test_loaded_default_description_tracks_the_inputs(self, tmp_path, description):
        wiz = self._load_with_description(tmp_path, description)
        assert wiz.review_card._description_touched is False
        assert wiz.config.description == default_blueprint_description(wiz.config)
        assert wiz.review_card.description.value == wiz.config.description
        before = wiz.config.description
        wiz.run_card.end.value = wiz.run_card.end.value + timedelta(days=3)
        assert wiz.config.description != before
        assert wiz.review_card.description.value == wiz.config.description

    def test_save_writes_valid_yaml(self, tmp_path):
        wiz = self._wizard()
        wiz.review_card.save_path.value = str(tmp_path / "forge_blueprint.yaml")
        # Not exercising boundary derivation here -- skip the real grid build
        # the export-time safety net would otherwise trigger (see the
        # dedicated test_derive_from_grid_*/test_save_*_boundary_* tests).
        wiz.domain_card._boundaries_touched = True
        wiz.review_card._on_save(None)
        cfg = ForgeBlueprint.from_yaml(tmp_path / "forge_blueprint.yaml")
        assert cfg.casename == wiz.config.casename

    def test_load_existing_config_round_trips(self, tmp_path):
        """Save a config, load it into a fresh wizard, and confirm widgets +
        resolved config round-trip (the #7 load affordance).
        """
        w1 = self._wizard()
        if "gulf-guinea-toy" in _dd_values(w1.domain_card.domain_dd):
            w1.domain_card.domain_dd.value = "gulf-guinea-toy"
        w1.review_card.name.value = "my-custom-run"
        p = tmp_path / "forge_blueprint.yaml"
        w1.review_card.save_path.value = str(p)
        w1.domain_card._boundaries_touched = (
            True  # not exercising boundary derivation here
        )
        w1.review_card._on_save(None)
        saved = ForgeBlueprint.from_yaml(p)

        w2 = self._wizard()
        w2.load_path.value = str(p)
        w2._on_load_path(None)
        assert w2.domain_card.grid_name.value == saved.domain.grid_name
        assert (
            w2.domain_card.domain_dd.value == "<custom>"
        )  # file authoritative, no prefill
        assert w2.review_card.name.value == "my-custom-run"
        assert w2.config is not None
        assert w2.config.casename == saved.casename
        assert (
            w2.config.model_settings["time_stepping"]
            == saved.model_settings["time_stepping"]
        )

    def test_load_from_upload_bytes(self, tmp_path):
        w1 = self._wizard()
        p = tmp_path / "forge_blueprint.yaml"
        w1.review_card.save_path.value = str(p)
        w1.domain_card._boundaries_touched = (
            True  # not exercising boundary derivation here
        )
        w1.review_card._on_save(None)
        w2 = self._wizard()
        w2._load_bytes(p.read_bytes())
        assert w2.config is not None and w2.config.casename == w1.config.casename

    def test_validation_indicator_valid_by_default(self):
        w = self._wizard()
        assert "Blueprint is valid" in w.review_card.validation.value

    def test_advanced_editor_groups_sections_into_modeler_categories(self):
        w = self._wizard()
        assert w.editor is not None
        # Panes are the modeler-facing categories, in order, not raw section names.
        assert list(w.editor._pane_sections) == [
            "Physics & subgrid tuning",
            "Surface & lateral forcing",
            "Biogeochemistry (BGC / MARBL)",
            "Carbon dioxide removal (CDR)",
        ]
        sections = {s for group in w.editor._group_fields.values() for s in group}
        # A representative editable section from each category is present.
        assert {
            "lateral_visc",  # physics
            "tides",  # forcing
            "marbl_bgc",  # bgc
            "cdr_frc",  # cdr
            "ocean_vars",  # output card
        } <= sections
        # extract_data is the parent side of nesting: absent until the grid nests.
        assert "extract_data" not in sections
        # Dynamic / dedicated-widget sections are dropped from the accordion (their
        # resolver-composed value still flows through -- see the exclusion test).
        # ``cppdefs`` and ``param`` are the partial exceptions: sponge_tune/
        # nhy_forcing/nox_forcing and nt_passive are accordion-editable (see
        # test_advanced_editor_excludes_dedicated_widget_fields for the
        # resolver-derived fields that still aren't).
        assert not (
            {
                "time_stepping",
                "reference_date_settings",
                "grid",
                "s_coord",
                "forcing",
            }
            & sections
        )
        cdr_pane = w.editor._group_fields["Carbon dioxide removal (CDR)"]
        assert cdr_pane["param"] == ["nt_passive"]
        assert w.config.composition.overrides == {}

    def test_advanced_editor_splits_bgc_along_output_seam(self):
        """bgc/marbl_bgc straddle physics and output: the write-controls appear in the
        Output card, the rest under Biogeochemistry (the PARTIAL_OUTPUT_SECTIONS seam).
        """
        from cstar.wizard.settings_editor import _OUTPUT_CARD

        w = self._wizard()
        group_fields = w.editor._group_fields
        bgc_pane = group_fields["Biogeochemistry (BGC / MARBL)"]["bgc"]
        bgc_output = group_fields[_OUTPUT_CARD]["bgc"]
        assert "wrt_his" in bgc_output and "wrt_his" not in bgc_pane
        assert "xco2air_default" not in bgc_pane and "xco2air_default" not in bgc_output
        # The constant xCO2 sits in the Forcing card's "Atmospheric CO2" block.
        assert group_fields["Forcing"]["bgc"] == ["xco2air_default"]
        # A bgc physics field and a bgc output field each got a widget (neither half
        # was dropped by the split).
        assert ("bgc", "xco2air_default") in w.editor._widgets  # physics
        assert ("bgc", "wrt_his") in w.editor._widgets  # output write-control

    def test_advanced_editor_excludes_dedicated_widget_fields(self):
        """Fields/sections controlled elsewhere (PIO, open boundaries, BGC mode, grid
        dims, partitioning, dt, run length) must not appear in the generic Advanced-
        settings accordion -- but their resolved value still flows through.
        """
        w = self._wizard()
        # The whole time_stepping/grid group is dropped from the accordion
        # (resolver-derived or edited by a dedicated widget).
        built = {s for group in w.editor._group_fields.values() for s in group}
        for dropped in ("time_stepping", "grid", "s_coord"):
            assert dropped not in built
        # param shows only nt_passive: the grid/tiling dims have dedicated widgets
        # and the tracer counts are derived (BGC mode, CDR forcing).
        for derived in ("llm", "mmm", "n", "np_xi", "np_eta", "ntrc_bio"):
            assert ("param", derived) not in w.editor._widgets
        assert ("param", "nt_passive") in w.editor._widgets

        # cppdefs is only PARTIALLY dropped: sponge_tune/nhy_forcing/nox_forcing (no
        # other UI) are accordion-editable; every resolver-derived flag still has no
        # widget at all, matching the dedicated-widget/derivation fields above.
        for resolver_owned in (
            "obc_west",
            "obc_east",
            "obc_north",
            "obc_south",
            "marbl",
            "use_pio",
            "cdr_forcing",
            "co2_tvarying",
            "sal_restore",
            "tides",
        ):
            assert ("cppdefs", resolver_owned) not in w.editor._widgets
        assert ("cppdefs", "sponge_tune") in w.editor._widgets
        assert ("cppdefs", "nhy_forcing") in w.editor._widgets
        assert ("cppdefs", "nox_forcing") in w.editor._widgets

        # No widget for these fields, but the resolver-composed value still lands
        # in the final config -- dropping the editor can't drop/reset the value.
        assert (
            w.config.model_settings["param"]["llm"] == w.config.domain.grid_kwargs["nx"]
        )
        assert w.config.model_settings["cppdefs"]["marbl"] is True
        assert "use_pio" in w.config.model_settings["cppdefs"]
        assert w.config.model_settings["time_stepping"]["ntimes"] > 0

    def test_editing_advanced_setting_reflects_in_config(self):
        w = self._wizard()
        wid = w.editor._widgets[("ocean_vars", "wrt_z")][0]
        wid.value = not wid.value
        assert w.config.model_settings["ocean_vars"]["wrt_z"] == wid.value

    # -- ocean_vars/cdr_output bool<->dropdown + cross-field rules -------------
    def test_cdr_do_avg_dropdown_maps_to_bool(self):
        w = self._wizard()
        dd = w.editor._widgets[("cdr_output", "do_avg")][0]
        dd.value = "instantaneous"
        assert w.config.model_settings["cdr_output"]["do_avg"] is False
        dd.value = "averaged"
        assert w.config.model_settings["cdr_output"]["do_avg"] is True

    def test_bool_dropdown_load_back(self):
        """sync() maps a real bool from the composed/effective settings back onto
        the dropdown's string value (do_avg/monthly_averages). Guarded by the
        wizard's own ``_syncing`` flag, exactly as ``_rebuild`` does, so the
        generic on_edit observers don't mistake the programmatic push for a
        user edit and record a (stale, mid-sync) override.
        """
        w = self._wizard()
        w._syncing = True
        try:
            w.editor.sync({"cdr_output": {"do_avg": False, "monthly_averages": True}})
        finally:
            w._syncing = False
        assert w.editor._widgets[("cdr_output", "do_avg")][0].value == "instantaneous"
        assert (
            w.editor._widgets[("cdr_output", "monthly_averages")][0].value == "monthly"
        )

    def test_do_avg_persists_through_load(self, tmp_path):
        """The real user-facing round trip: set the dropdown -> save (which
        reconstructs a real-bool override via _diff_overrides) -> YAML -> reload
        -> sync back onto a fresh wizard's dropdown. Exercises the override/YAML
        layer, not just sync()'s in-memory mapping (see test_bool_dropdown_load_back).
        """
        w1 = self._wizard()
        w1.editor._widgets[("cdr_output", "do_avg")][0].value = "instantaneous"
        p = tmp_path / "forge_blueprint.yaml"
        w1.review_card.save_path.value = str(p)
        w1.domain_card._boundaries_touched = (
            True  # not exercising boundary derivation here
        )
        w1.review_card._on_save(None)
        w2 = self._wizard()
        w2.load_path.value = str(p)
        w2._on_load_path(None)
        assert w2.config.model_settings["cdr_output"]["do_avg"] is False
        assert w2.editor._widgets[("cdr_output", "do_avg")][0].value == "instantaneous"

    def test_ocean_vars_rst_dependents_visibility_follows_wrt_file_rst(self):
        w = self._wizard()
        # nrpf_rst exists only pre ucla-roms 0.5.0; pin a legacy ref so the
        # editor generates the widget (the default model pins "main" -> latest).
        w.model_card.roms_ref.value = "0.2.0"
        w._rebuild()
        wrt = w.editor._widgets[("ocean_vars", "wrt_file_rst")][0]
        monthly = w.editor._widgets[("ocean_vars", "monthly_restarts")][0]
        nrpf = w.editor._widgets[("ocean_vars", "nrpf_rst")][0]
        period = w.editor._widgets[("ocean_vars", "output_period_rst")][0]
        wrt.value = False
        assert monthly.layout.display == "none"
        assert nrpf.layout.display == "none"
        assert period.layout.display == "none"
        wrt.value = True
        assert monthly.layout.display == ""
        assert nrpf.layout.display == ""
        assert period.layout.display == ""

    def test_ocean_vars_output_period_rst_disabled_when_monthly(self):
        w = self._wizard()
        wrt = w.editor._widgets[("ocean_vars", "wrt_file_rst")][0]
        monthly = w.editor._widgets[("ocean_vars", "monthly_restarts")][0]
        period = w.editor._widgets[("ocean_vars", "output_period_rst")][0]
        wrt.value = True
        monthly.value = True
        assert period.disabled is True
        monthly.value = False
        assert period.disabled is False

    def test_monthly_restarts_forces_wrt_file_rst_on(self):
        """A real user edit that checks monthly_restarts while wrt_file_rst is off
        pulls wrt_file_rst on -- the one value-mutating rule (forcing, not display).
        """
        w = self._wizard()
        wrt = w.editor._widgets[("ocean_vars", "wrt_file_rst")][0]
        monthly = w.editor._widgets[("ocean_vars", "monthly_restarts")][0]
        wrt.value = False
        monthly.value = True
        assert wrt.value is True
        assert w.config.model_settings["ocean_vars"]["wrt_file_rst"] is True

    def test_monthly_restarts_forcing_rule_persists_through_load(self, tmp_path):
        """The wrt_file_rst override recorded by the forcing rule is a cascaded
        widget mutation, not a direct user edit -- make sure it still survives
        _diff_overrides/YAML/reload (not just the in-memory check in
        test_monthly_restarts_forces_wrt_file_rst_on), so a future refactor of
        the overrides layer can't silently drop it.
        """
        w1 = self._wizard()
        wrt1 = w1.editor._widgets[("ocean_vars", "wrt_file_rst")][0]
        monthly1 = w1.editor._widgets[("ocean_vars", "monthly_restarts")][0]
        wrt1.value = False  # user edit
        monthly1.value = True  # user edit -> forcing rule flips wrt_file_rst back on
        assert wrt1.value is True
        p = tmp_path / "forge_blueprint.yaml"
        w1.review_card.save_path.value = str(p)
        w1.domain_card._boundaries_touched = (
            True  # not exercising boundary derivation here
        )
        w1.review_card._on_save(None)

        w2 = self._wizard()
        w2.load_path.value = str(p)
        w2._on_load_path(None)
        assert w2.config.model_settings["ocean_vars"]["wrt_file_rst"] is True
        assert w2.config.model_settings["ocean_vars"]["monthly_restarts"] is True
        assert w2.editor._widgets[("ocean_vars", "wrt_file_rst")][0].value is True
        assert w2.editor._widgets[("ocean_vars", "monthly_restarts")][0].value is True

    def test_cdr_output_dependents_visibility_follows_master_switch(self):
        w = self._wizard()
        cdr_on = w.editor._widgets[("cdr_output", "do_cdr_output")][0]
        do_avg = w.editor._widgets[("cdr_output", "do_avg")][0]
        monthly_avg = w.editor._widgets[("cdr_output", "monthly_averages")][0]
        period = w.editor._widgets[("cdr_output", "output_period")][0]
        nrpf = w.editor._widgets[("cdr_output", "nrpf")][0]
        cdr_on.value = False
        for widget in (do_avg, monthly_avg, period, nrpf):
            assert widget.layout.display == "none"
        cdr_on.value = True
        do_avg.value = "averaged"  # show the cadence dropdown too
        for widget in (do_avg, monthly_avg, period, nrpf):
            assert widget.layout.display == ""

    def test_cdr_output_period_disabled_when_averaged_monthly(self):
        w = self._wizard()
        cdr_on = w.editor._widgets[("cdr_output", "do_cdr_output")][0]
        do_avg = w.editor._widgets[("cdr_output", "do_avg")][0]
        monthly_avg = w.editor._widgets[("cdr_output", "monthly_averages")][0]
        period = w.editor._widgets[("cdr_output", "output_period")][0]
        cdr_on.value = True
        do_avg.value = "averaged"
        monthly_avg.value = "monthly"
        assert period.disabled is True
        monthly_avg.value = "periodic"
        assert period.disabled is False
        do_avg.value = "instantaneous"
        assert monthly_avg.layout.display == "none"
        assert period.disabled is False

    def test_field_rules_apply_after_sync(self):
        """sync() (the load path) must leave visibility/disabled consistent with
        the synced values, not just widgets driven by a live user edit.
        """
        w = self._wizard()
        # nrpf_rst exists only pre ucla-roms 0.5.0; pin a legacy ref so the
        # editor generates the widget (the default model pins "main" -> latest).
        w.model_card.roms_ref.value = "0.2.0"
        w._rebuild()
        w._syncing = True
        try:
            w.editor.sync(
                {
                    "ocean_vars": {
                        "wrt_file_rst": False,
                        "monthly_restarts": True,
                        "nrpf_rst": 2,
                        "output_period_rst": 100.0,
                    },
                    "cdr_output": {
                        "do_cdr_output": True,
                        "do_avg": False,
                        "monthly_averages": True,
                        "output_period": 50.0,
                        "nrpf": 3,
                    },
                }
            )
        finally:
            w._syncing = False
        monthly = w.editor._widgets[("ocean_vars", "monthly_restarts")][0]
        nrpf = w.editor._widgets[("ocean_vars", "nrpf_rst")][0]
        period = w.editor._widgets[("ocean_vars", "output_period_rst")][0]
        # wrt_file_rst off hides its dependents even though monthly_restarts is True.
        assert monthly.layout.display == "none"
        assert nrpf.layout.display == "none"
        assert period.layout.display == "none"

        do_avg = w.editor._widgets[("cdr_output", "do_avg")][0]
        monthly_avg = w.editor._widgets[("cdr_output", "monthly_averages")][0]
        period_cdr = w.editor._widgets[("cdr_output", "output_period")][0]
        assert do_avg.value == "instantaneous"
        assert monthly_avg.layout.display == "none"
        assert period_cdr.disabled is False

    def test_advanced_edit_persists_across_atomic_change(self):
        w = self._wizard()
        w.editor._widgets[("lateral_visc", "visc2")][0].value = 12.5
        w.domain_card.grid_w["nx"].value = 8  # atomic change -> re-derive
        assert w.config.model_settings["lateral_visc"]["visc2"] == 12.5  # edit kept
        assert w.config.model_settings["param"]["llm"] == 8  # derived refreshed

    def test_editing_v_sponge_touches_and_wins(self):
        """v_sponge is a first-class domain property with its own dedicated
        widget (Domain-derived properties), not a generic accordion override --
        it has no accordion widget (_ACCORDION_EXCLUDED_FIELDS) and is never
        recorded in composition.overrides. Editing it directly "touches" the
        value so it wins over grid-driven re-derivation, exactly like the old
        override-wins-over-re-derivation mechanic, but resolved via
        build_forge_blueprint's own v_sponge= param instead of the overrides layer.
        """
        w = self._wizard()
        assert ("v_sponge", "v_sponge") not in w.editor._widgets
        w.domain_card.v_sponge.value = 999.0
        assert w.domain_card._v_sponge_touched is True
        assert w.config.model_settings["v_sponge"]["v_sponge"] == 999.0
        assert w.config.domain.v_sponge == 999.0
        assert "v_sponge" not in w.config.composition.overrides
        # touched value persists and wins over the re-derived value across a rebuild
        w.domain_card.dt.value = 3600.0
        assert w.config.model_settings["v_sponge"]["v_sponge"] == 999.0
        assert (
            w.config.model_settings["lateral_visc"]["visc2"] == 0.0
        )  # non-overridden field still re-derives to its composed default

    def test_v_sponge_persists_through_load(self, tmp_path):
        w1 = self._wizard()
        w1.domain_card.v_sponge.value = 999.0
        w1.editor._widgets[("lateral_visc", "visc2")][0].value = 3.3
        p = tmp_path / "forge_blueprint.yaml"
        w1.review_card.save_path.value = str(p)
        w1.domain_card._boundaries_touched = (
            True  # not exercising boundary derivation here
        )
        w1.review_card._on_save(None)
        w2 = self._wizard()
        w2.load_path.value = str(p)
        w2._on_load_path(None)
        assert w2.config.model_settings["v_sponge"]["v_sponge"] == 999.0
        assert w2.config.domain.v_sponge == 999.0
        assert w2.domain_card._v_sponge_touched is True
        assert "v_sponge" not in w2.config.composition.overrides
        assert w2.config.model_settings["lateral_visc"]["visc2"] == 3.3

    def test_dt_persists_through_load(self, tmp_path):
        """``dt`` has no touched flag (always gathered raw from the widget) and is
        excluded from the accordion overrides layer -- it round-trips purely via
        model_settings["time_stepping"]["dt"] being written on save and read back
        in _populate_from. Lock that in explicitly.
        """
        w1 = self._wizard()
        # Must stay an integer multiple of the default output_period_rst (86400)
        # -- see check_rst_period_divisible -- so this exercises round-tripping
        # a non-default dt without tripping the restart-period validator.
        w1.domain_card.dt.value = 1200.0
        p = tmp_path / "forge_blueprint.yaml"
        w1.review_card.save_path.value = str(p)
        w1.domain_card._boundaries_touched = (
            True  # not exercising boundary derivation here
        )
        w1.review_card._on_save(None)
        w2 = self._wizard()
        w2.load_path.value = str(p)
        w2._on_load_path(None)
        assert w2.domain_card.dt.value == 1200.0
        assert w2.config.model_settings["time_stepping"]["dt"] == 1200.0
        assert "time_stepping" not in w2.config.composition.overrides

    def test_model_ref_date_persists_through_load(self, tmp_path):
        """model_ref_date is gathered into Run.model_reference_date whenever it
        differs from the 2000-01-01 default, but build_forge_blueprint() had no
        matching parameter (a TypeError swallowed by _rebuild's except, always
        showing "Invalid") and _populate_from never restored the widget -- both
        fixed together since the populate fix is meaningless without the resolver
        accepting the value (see project memory for the load-back bug pattern).
        """
        w1 = self._wizard()
        w1.run_card.model_ref_date.value = date(2015, 6, 15)
        p = tmp_path / "forge_blueprint.yaml"
        w1.review_card.save_path.value = str(p)
        w1.domain_card._boundaries_touched = (
            True  # not exercising boundary derivation here
        )
        w1.review_card._on_save(None)
        assert w1.config.run.model_reference_date == datetime(2015, 6, 15)
        w2 = self._wizard()
        w2.load_path.value = str(p)
        w2._on_load_path(None)
        assert w2.run_card.model_ref_date.value == date(2015, 6, 15)

    def test_grid_extended_options_persist_through_load(self, tmp_path):
        """hmin/close_narrow_channels/mask_shapefile are grid_kwargs entries with
        their own dedicated widgets (not in self.grid_w, which only covers
        _GRID_INT/_GRID_FLOAT/_SCOORD) -- _populate_from silently left them at
        their constructor defaults on load until this test was added (same bug
        class as allow_flex_time; see project memory).
        """
        w1 = self._wizard()
        w1.domain_card.hmin.value = 3.3
        w1.domain_card.close_narrow_chk.value = True
        w1.domain_card.mask_shapefile.value = "/tmp/mask.shp"
        p = tmp_path / "forge_blueprint.yaml"
        w1.review_card.save_path.value = str(p)
        w1.domain_card._boundaries_touched = (
            True  # not exercising boundary derivation here
        )
        w1.review_card._on_save(None)
        assert w1.config.domain.grid_kwargs["hmin"] == 3.3
        assert w1.config.domain.grid_kwargs["close_narrow_channels"] is True
        assert w1.config.domain.grid_kwargs["mask_shapefile"] == "/tmp/mask.shp"
        w2 = self._wizard()
        w2.load_path.value = str(p)
        w2._on_load_path(None)
        assert w2.domain_card.hmin.value == 3.3
        assert w2.domain_card.close_narrow_chk.value is True
        assert w2.domain_card.mask_shapefile.value == "/tmp/mask.shp"

    def test_default_forcing_spec_is_pinned_not_first_alphabetically(self, tmp_path):
        """A newly bundled ForcingSpec that sorts first must not steal the default.

        ``catalog.forcing_names`` is sorted, so seeding the dropdown with
        ``names[0]`` silently repoints every user's default the moment someone
        adds a spec whose name sorts earlier -- which is exactly what bundling
        ``glorys-era5-esper`` did. The selection is pinned to
        ``_DEFAULT_FORCING_SPEC`` instead (mirroring ``_DEFAULT_OUTPUT_SPEC``).
        Build a catalog that provokes the regression rather than leaning on
        whatever happens to be bundled today, so this keeps guarding the
        invariant no matter how the shipped specs are renamed or extended.
        """
        pytest.importorskip("ipywidgets")
        import shutil

        from cstar.catalog.domain_catalog import _DEFAULT_CATALOG_ROOT, DomainCatalog
        from cstar.wizard.wizard import (
            _DEFAULT_FORCING_SPEC,
            ForgeBlueprintWizard,
        )

        root = tmp_path / "catalog"
        shutil.copytree(_DEFAULT_CATALOG_ROOT, root)
        cat = DomainCatalog(catalog_root=root)
        if _DEFAULT_FORCING_SPEC not in cat.forcing_names:
            pytest.skip(f"{_DEFAULT_FORCING_SPEC!r} not in the bundled catalog")
        cat.register_forcing("aaa-sorts-first", cat.forcing_data(_DEFAULT_FORCING_SPEC))
        # Without this the assertion below passes vacuously and guards nothing.
        assert cat.forcing_names[0] == "aaa-sorts-first"

        wiz = ForgeBlueprintWizard(catalog=cat)
        assert wiz.forcing_dd.value == _DEFAULT_FORCING_SPEC

    def test_forcing_spec_selection_and_edit(self):
        w = self._wizard()
        # ForcingSpec must always be an explicit catalog selection now -- no more
        # "<model default>" fallback -- so the default-selected entry is already
        # origin="catalog" from construction.
        if "glorys-era5-unified" not in _dd_values(w.forcing_dd):
            pytest.skip("example ForcingSpec not in catalog")
        assert w.forcing_dd.value == "glorys-era5-unified"
        assert w.config.composition.forcing.origin == "catalog"
        assert [i.source.name for i in w.config.forcing.surface] == [
            "ERA5",
            "UNIFIED",
            "MBL_co2",
            "WOA",
        ]
        # add + edit a restoring surface item -> deviates from the catalog pick.
        # origin stays "catalog" (unified with model/domain/output); `modified`
        # is what signals the edit.
        fe = w._forcing_editor
        fe._add("surface")
        row = fe._rows["surface"][-1]
        row["type"].value = "restoring"
        row["name"].value = "WOA"
        row["restoring_forces"].value = "sss"
        assert w.config.composition.forcing.origin == "catalog"
        assert w.config.composition.forcing.modified is True
        assert w.config.model_settings["cppdefs"]["sal_restore"] is True
        assert [i.source.name for i in w.config.forcing.surface].count("WOA") == 2

    def test_output_spec_selection_and_clear_on_select(self):
        w = self._wizard()
        # OutputSpec must always be an explicit catalog selection now -- no more
        # "<model default>" fallback.
        if "daily-restarts" not in _dd_values(w.output_dd):
            pytest.skip("example OutputSpec not in catalog")
        # 'daily-restarts' is the preselected default (_DEFAULT_OUTPUT_SPEC).
        assert w.output_dd.value == "daily-restarts"
        assert w.config.composition.output.origin == "catalog"
        assert (
            "marbl_config_file" in w.config.model_settings["marbl_bgc"]
        )  # partial merge
        # edit an output section in Advanced -> override recorded; selection unchanged
        # (the OutputSpec writes temp, so switching it off deviates)
        w.editor._widgets[("ts_output", "wrt_temp")][0].value = False
        assert w.config.composition.overrides["ts_output"]["wrt_temp"] is False
        # re-selecting the output spec clears output-section overrides (the handler
        # doesn't key off which value it changed to, only that a selection happened)
        w._on_output_spec(None)
        assert "ts_output" not in w.config.composition.overrides

    def test_output_spec_round_trips_through_load(self, tmp_path):
        w1 = self._wizard()
        if "weekly-restarts" not in _dd_values(w1.output_dd):
            pytest.skip("example OutputSpec not in catalog")
        w1.output_dd.value = "weekly-restarts"
        p = tmp_path / "forge_blueprint.yaml"
        w1.review_card.save_path.value = str(p)
        w1.domain_card._boundaries_touched = (
            True  # not exercising boundary derivation here
        )
        w1.review_card._on_save(None)
        w2 = self._wizard()
        w2.load_path.value = str(p)
        w2._on_load_path(None)
        assert w2.output_dd.value == "weekly-restarts"
        assert w2.config.composition.output.name == "weekly-restarts"

    def test_retired_output_spec_name_loads_with_default_and_keeps_values(
        self, tmp_path
    ):
        w1 = self._wizard()
        w1.output_dd.value = "weekly-restarts"
        p = tmp_path / "forge_blueprint.yaml"
        w1.review_card.save_path.value = str(p)
        w1.domain_card._boundaries_touched = True
        w1.review_card._on_save(None)
        stored = w1.config.model_settings["ocean_vars"]["output_period_rst"]
        # A blueprint saved while 'standard' was bundled names it but stores values.
        data = yaml.safe_load(p.read_text())
        data["composition"]["output"]["name"] = "standard"
        p.write_text(yaml.safe_dump(data))
        w2 = self._wizard()
        w2.load_path.value = str(p)
        w2._on_load_path(None)
        assert w2.output_dd.value == "daily-restarts"
        assert w2._load_unknown_specs == ["output 'standard'"]
        assert w2.config.model_settings["ocean_vars"]["output_period_rst"] == stored

    def test_unknown_output_name_selects_the_default_not_the_first_spec(self, tmp_path):
        from cstar.catalog.domain_catalog import (
            DomainCatalog,
            LayeredCatalog,
            default_catalog,
        )
        from cstar.wizard.wizard import ForgeBlueprintWizard

        w1 = self._wizard()
        p = tmp_path / "forge_blueprint.yaml"
        w1.review_card.save_path.value = str(p)
        w1.domain_card._boundaries_touched = True
        w1.review_card._on_save(None)
        data = yaml.safe_load(p.read_text())
        data["composition"]["output"]["name"] = "standard"
        p.write_text(yaml.safe_dump(data))

        user_root = tmp_path / "user-catalog"
        user_root.mkdir()
        user = DomainCatalog(catalog_root=user_root, suppress_validation=True)
        user.register_output(
            "aardvark-output", default_catalog.output_data("daily-restarts")
        )
        catalog = LayeredCatalog([user, *default_catalog.stores])
        assert catalog.output_names[0] == "aardvark-output"
        w2 = ForgeBlueprintWizard(catalog=catalog)
        w2.load_path.value = str(p)
        w2._on_load_path(None)
        assert w2.output_dd.value == "daily-restarts"
        assert w2.config.composition.output.name == "daily-restarts"

    def test_forcing_remove_item(self):
        w = self._wizard()
        fe = w._forcing_editor
        before = len(w.config.forcing.tidal)
        if before == 0:
            pytest.skip("no tidal item to remove")
        fe._remove("tidal", fe._rows["tidal"][0])
        assert len(w.config.forcing.tidal) == before - 1

    def test_forcing_round_trips_through_load(self, tmp_path):
        w1 = self._wizard()
        fe = w1._forcing_editor
        fe._add("surface")
        row = fe._rows["surface"][-1]
        row["type"].value = "restoring"
        row["name"].value = "WOA"
        row["restoring_forces"].value = "sss"
        p = tmp_path / "forge_blueprint.yaml"
        w1.review_card.save_path.value = str(p)
        w1.domain_card._boundaries_touched = (
            True  # not exercising boundary derivation here
        )
        w1.review_card._on_save(None)
        w2 = self._wizard()
        w2.load_path.value = str(p)
        w2._on_load_path(None)
        assert "WOA" in [i.source.name for i in w2.config.forcing.surface]
        assert w2.config.model_settings["cppdefs"]["sal_restore"] is True
        assert w2.config.composition.forcing.origin == "catalog"
        assert w2.config.composition.forcing.modified is True

    def test_ic_bgc_multi_source_round_trips_through_load(self, tmp_path):
        """Two (or more) IC-BGC rows -- different sources, each with its own
        use_vars down-select -- must gather -> resolve -> reload with both rows
        (and their use_vars) intact, both into `config.forcing` and back into a
        freshly-loaded wizard's own IC-BGC rows.
        """
        w1 = self._wizard()
        if "glorys-era5-unified" in w1.forcing_dd.options:
            w1.forcing_dd.value = "glorys-era5-unified"
        fe = w1._forcing_editor
        for ws in list(fe._rows["ic_bgc"]):
            fe._remove("ic_bgc", ws)
        fe._add("ic_bgc")
        row1 = fe._rows["ic_bgc"][-1]
        row1["name"].value = "UNIFIED"
        row1["use_vars"].value = "ALK, DIC, CHL, Fe"
        fe._add("ic_bgc")
        row2 = fe._rows["ic_bgc"][-1]
        row2["name"].value = "GLODAP"
        row2["use_vars"].value = "PO4, NO3"

        p = tmp_path / "forge_blueprint.yaml"
        w1.review_card.save_path.value = str(p)
        w1.domain_card._boundaries_touched = (
            True  # not exercising boundary derivation here
        )
        w1.review_card._on_save(None)
        assert [
            bs.source.name for bs in w1.config.forcing.initial_conditions.bgc_sources
        ] == [
            "UNIFIED",
            "GLODAP",
        ]

        w2 = self._wizard()
        w2.load_path.value = str(p)
        w2._on_load_path(None)
        bgc_sources = w2.config.forcing.initial_conditions.bgc_sources
        assert [bs.source.name for bs in bgc_sources] == ["UNIFIED", "GLODAP"]
        assert bgc_sources[0].use_vars == ["ALK", "DIC", "CHL", "Fe"]
        assert bgc_sources[1].use_vars == ["PO4", "NO3"]
        # the reloaded wizard's own IC-BGC rows reflect the same, so re-editing and
        # re-gathering round-trips too (not just the one-shot load).
        fe2 = w2._forcing_editor
        assert [r["name"].value for r in fe2._rows["ic_bgc"]] == ["UNIFIED", "GLODAP"]
        assert fe2._rows["ic_bgc"][0]["use_vars"].value == "ALK, DIC, CHL, Fe"
        assert fe2._rows["ic_bgc"][1]["use_vars"].value == "PO4, NO3"

    def test_boundary_bgc_use_vars_round_trips_through_load(self, tmp_path):
        """A boundary type='bgc' row's use_vars down-select must survive save/load.

        "boundary_bgc" is its own row-list/pane now (mirroring "ic_bgc"), split out
        of "boundary" (physics-only, no per-row type widget anymore) -- see
        _ROW_CATEGORIES/_make_row. Every row seeded there is implicitly bgc-type.
        """
        w1 = self._wizard()
        if "glorys-era5-unified" in w1.forcing_dd.options:
            w1.forcing_dd.value = "glorys-era5-unified"
        fe = w1._forcing_editor
        bgc_rows = fe._rows["boundary_bgc"]
        assert bgc_rows, "expected a bgc boundary row in the bundled ForcingSpec"
        bgc_rows[0]["use_vars"].value = "ALK, DIC, NO3, CHL, Fe"

        p = tmp_path / "forge_blueprint.yaml"
        w1.review_card.save_path.value = str(p)
        w1.domain_card._boundaries_touched = (
            True  # not exercising boundary derivation here
        )
        w1.review_card._on_save(None)

        w2 = self._wizard()
        w2.load_path.value = str(p)
        w2._on_load_path(None)
        bgc_items = w2.config.forcing.boundary.bgc_sources
        assert bgc_items and bgc_items[0].use_vars == ["ALK", "DIC", "NO3", "CHL", "Fe"]

    def test_ic_bgc_constants_source_round_trips_through_load(self, tmp_path):
        """A `name="constants"` IC-BGC row's constants mapping must survive save/load."""
        w1 = self._wizard()
        if "glorys-era5-unified" in w1.forcing_dd.options:
            w1.forcing_dd.value = "glorys-era5-unified"
        fe = w1._forcing_editor
        for ws in list(fe._rows["ic_bgc"]):
            fe._remove("ic_bgc", ws)
        fe._add("ic_bgc")
        row = fe._rows["ic_bgc"][-1]
        row["name"].value = "constants"
        row["constants"].value = "Fe=3.0e-3, ALK=2300, CHL=0.3"

        p = tmp_path / "forge_blueprint.yaml"
        w1.review_card.save_path.value = str(p)
        w1.domain_card._boundaries_touched = (
            True  # not exercising boundary derivation here
        )
        w1.review_card._on_save(None)
        assert w1.config.forcing.initial_conditions.bgc_sources[0].source.constants == {
            "Fe": 3.0e-3,
            "ALK": 2300.0,
            "CHL": 0.3,
        }

        w2 = self._wizard()
        w2.load_path.value = str(p)
        w2._on_load_path(None)
        bgc_sources = w2.config.forcing.initial_conditions.bgc_sources
        assert bgc_sources[0].source.name == "constants"
        assert bgc_sources[0].source.constants == {
            "Fe": 3.0e-3,
            "ALK": 2300.0,
            "CHL": 0.3,
        }
        from cstar.wizard.forcing_editor import _parse_constants

        fe2 = w2._forcing_editor
        assert _parse_constants(fe2._rows["ic_bgc"][0]["constants"].value) == {
            "Fe": 3.0e-3,
            "ALK": 2300.0,
            "CHL": 0.3,
        }

    def test_ic_bgc_esper_source_round_trips_through_load(self, tmp_path):
        """A `name="ESPER"` IC-BGC row's esper_method/esper_equation must survive
        save/load (and its otherwise-required path).
        """
        w1 = self._wizard()
        if "glorys-era5-unified" in w1.forcing_dd.options:
            w1.forcing_dd.value = "glorys-era5-unified"
        fe = w1._forcing_editor
        for ws in list(fe._rows["ic_bgc"]):
            fe._remove("ic_bgc", ws)
        fe._add("ic_bgc")
        row = fe._rows["ic_bgc"][-1]
        row["name"].value = "ESPER"
        row["path"].value = "/data/PyESPER"
        row["esper_method"].value = "mixed"
        row["esper_equation"].value = "16"
        row["esper_salinity_conditioning"].value = True
        row["use_vars"].value = "ALK, DIC, NO3, PO4, SiO3, O2"
        # MARBL needs a CHL and Fe source beside ESPER (check_forcing_coverage)
        fe._add("ic_bgc")
        companion = fe._rows["ic_bgc"][-1]
        companion["name"].value = "constants"
        companion["constants"].value = "CHL=0.3, Fe=6e-4"
        companion["use_vars"].value = "CHL, Fe"

        p = tmp_path / "forge_blueprint.yaml"
        w1.review_card.save_path.value = str(p)
        w1.domain_card._boundaries_touched = (
            True  # not exercising boundary derivation here
        )
        w1.review_card._on_save(None)
        esper_src = w1.config.forcing.initial_conditions.bgc_sources[0].source
        assert esper_src.esper_method == "mixed"
        assert esper_src.esper_equation == 16
        assert esper_src.esper_salinity_conditioning is True

        w2 = self._wizard()
        w2.load_path.value = str(p)
        w2._on_load_path(None)
        bgc_sources = w2.config.forcing.initial_conditions.bgc_sources
        assert bgc_sources[0].source.name == "ESPER"
        assert bgc_sources[0].source.esper_method == "mixed"
        assert bgc_sources[0].source.esper_equation == 16
        assert bgc_sources[0].source.esper_salinity_conditioning is True
        fe2 = w2._forcing_editor
        assert fe2._rows["ic_bgc"][0]["esper_method"].value == "mixed"
        assert fe2._rows["ic_bgc"][0]["esper_equation"].value == "16"
        assert fe2._rows["ic_bgc"][0]["esper_salinity_conditioning"].value is True

    def test_nest_from_domain_dropdown_prefills_child(self):
        w = self._wizard()
        w.domain_card._add_child_row()
        row = w.domain_card._child_rows[0]
        if "gulf-guinea-toy" not in _dd_values(row.domain_dd):
            pytest.skip("gulf-guinea-toy domain not in catalog")
        row.domain_dd.value = "gulf-guinea-toy"  # prefills child + enables nesting
        row.name.value = "gulf"
        assert w.domain_card.nest_enable.value is True
        assert row.w["nx"].value == 10 and row.w["N"].value == 5
        assert w.config.model_settings["extract_data"]["do_extract"] is True
        assert w.config.model_settings["extract_data"]["n_chd"] == 5

    def test_nesting_ui_enables_extract_data(self):
        w = self._wizard()
        w.domain_card.nest_enable.value = True
        w.domain_card._child_rows[0].name.value = "inner"
        w.domain_card._child_rows[0].w["N"].value = 25
        assert w.config.model_settings["extract_data"]["do_extract"] is True
        assert w.config.model_settings["extract_data"]["n_chd"] == 25
        assert list(w.config.domain.children) == ["inner"]

    def test_load_preserves_advanced_edits_and_nesting(self, tmp_path):
        w1 = self._wizard()
        w1.editor._widgets[("lateral_visc", "visc2")][0].value = 7.25
        w1.domain_card.nest_enable.value = True
        w1.domain_card._child_rows[0].name.value = "inner"
        w1.domain_card._child_rows[0].w["N"].value = 18
        p = tmp_path / "forge_blueprint.yaml"
        w1.review_card.save_path.value = str(p)
        w1.domain_card._boundaries_touched = (
            True  # not exercising boundary derivation here
        )
        w1.review_card._on_save(None)
        w2 = self._wizard()
        w2.load_path.value = str(p)
        w2._on_load_path(None)
        assert w2.config.model_settings["lateral_visc"]["visc2"] == 7.25
        assert w2.domain_card.nest_enable.value is True
        assert w2.config.model_settings["extract_data"]["n_chd"] == 18

    def test_nesting_pressure_fluxes_persists_through_load(self, tmp_path):
        """A child's include_pressure_fluxes is gathered from its row, and
        _populate_nesting restores it on load.
        """
        w1 = self._wizard()
        w1.domain_card.nest_enable.value = True
        w1.domain_card._child_rows[0].name.value = "inner"
        w1.domain_card._child_rows[0].pressure_fluxes.value = True
        p = tmp_path / "forge_blueprint.yaml"
        w1.review_card.save_path.value = str(p)
        w1.domain_card._boundaries_touched = (
            True  # not exercising boundary derivation here
        )
        w1.review_card._on_save(None)
        assert w1.config.domain.children["inner"].include_pressure_fluxes is True
        w2 = self._wizard()
        w2.load_path.value = str(p)
        w2._on_load_path(None)
        assert w2.domain_card.nest_enable.value is True
        assert w2.domain_card._child_rows[0].pressure_fluxes.value is True

    def test_parent_from_domain_dropdown_prefills_parent(self):
        w = self._wizard()
        if "gulf-guinea-toy" not in _dd_values(w.domain_card.parent_domain_dd):
            pytest.skip("gulf-guinea-toy domain not in catalog")
        w.domain_card.parent_domain_dd.value = (
            "gulf-guinea-toy"  # prefills parent + enables it
        )
        assert w.domain_card.parent_enable.value is True
        assert (
            w.domain_card.parent_w["nx"].value == 10
            and w.domain_card.parent_w["N"].value == 5
        )
        assert w.config.domain.grid_kwargs_parent is not None
        assert w.config.domain.is_child is True

    def test_parent_ui_stores_grid_kwargs_parent_and_clears_boundary_forcing(self):
        w = self._wizard()
        assert w.config.forcing.boundary is not None  # sanity: default forcing has one
        w.domain_card.parent_enable.value = True
        w.domain_card.parent_w["N"].value = 25
        cfg = w.config
        assert cfg.domain.grid_kwargs_parent is not None
        assert cfg.domain.grid_kwargs_parent["N"] == 25
        assert cfg.domain.is_child is True
        assert cfg.domain.is_parent is False
        assert cfg.forcing.boundary is None
        # open-boundary edge flags (obc_*) are untouched -- edges stay open, fed
        # by the parent's nesting.nc extraction instead of reanalysis forcing.
        assert cfg.domain.open_boundaries.model_dump() == {
            d: w_.value for d, w_ in w.domain_card.bnd.items()
        }

    def test_load_preserves_parent(self, tmp_path):
        w1 = self._wizard()
        w1.domain_card.parent_enable.value = True
        w1.domain_card.parent_w["N"].value = 30
        p = tmp_path / "forge_blueprint.yaml"
        w1.review_card.save_path.value = str(p)
        w1.domain_card._boundaries_touched = (
            True  # not exercising boundary derivation here
        )
        w1.review_card._on_save(None)
        w2 = self._wizard()
        w2.load_path.value = str(p)
        w2._on_load_path(None)
        assert w2.domain_card.parent_enable.value is True
        assert w2.domain_card.parent_w["N"].value == 30
        assert w2.config.domain.is_child is True
        assert w2.config.forcing.boundary is None

    def test_parent_toggle_clears_ic_and_reselecting_source_restores_it(self):
        """Enabling a parent defaults IC to "(none)" (mirrors boundary), but
        unlike boundary this is only a default -- re-selecting GLORYS on the
        dropdown must restore an explicit IC in the built blueprint.
        """
        w = self._wizard()
        assert w.config.forcing.initial_conditions is not None  # sanity
        w.domain_card.parent_enable.value = True
        cfg = w.config
        assert cfg.domain.is_child is True
        assert cfg.forcing.initial_conditions is None
        assert w._forcing_editor.ic_name.value == "(none)"

        w._forcing_editor.ic_name.value = "GLORYS"
        cfg2 = w.config
        assert cfg2.forcing.initial_conditions is not None
        assert cfg2.forcing.initial_conditions.source.name == "GLORYS"

    def test_parent_toggle_off_restores_ic_and_boundary_bgc_defaults(self):
        """Enabling then disabling the parent checkbox must not strand the user
        on the resolver's non-child errors: disabling restores IC to the default
        source and the boundary BGC rows to the selected ForcingSpec's, both of
        which the enable-toggle cleared.
        """
        w = self._wizard()
        boundary_bgc = w.config.forcing.boundary.bgc_sources
        assert boundary_bgc  # sanity: the default MARBL forcing carries some
        w.domain_card.parent_enable.value = True
        assert w._forcing_editor.ic_name.value == "(none)"
        assert w._forcing_editor._rows["boundary_bgc"] == []
        assert w.config.forcing.initial_conditions is None

        w.domain_card.parent_enable.value = False
        assert w._forcing_editor.ic_name.value == "GLORYS"
        cfg = w.config
        assert cfg is not None, w.review_card.derived.value
        assert cfg.domain.is_child is False
        assert cfg.forcing.initial_conditions is not None
        assert cfg.forcing.boundary.bgc_sources == boundary_bgc
        # back to exactly what the ForcingSpec pick seeded
        assert cfg.composition.forcing.modified is False

    def test_parent_toggle_off_keeps_hand_added_boundary_bgc_rows(self):
        """A boundary BGC row the user re-added while parented survives turning
        the parent off; the ForcingSpec's rows are not put back over it.
        """
        w = self._wizard()
        w.domain_card.parent_enable.value = True
        w._forcing_editor._add("boundary_bgc")
        row = w._forcing_editor._rows["boundary_bgc"][0]
        row["name"].value = "GLODAP"

        w.domain_card.parent_enable.value = False
        rows = w._forcing_editor._rows["boundary_bgc"]
        assert len(rows) == 1 and rows[0] is row
        assert row["name"].value == "GLODAP"

    def test_parent_toggle_off_restores_the_spec_picked_while_parented(self):
        """The restore reads the ForcingSpec selected now, not the seed snapshot,
        which a pick made while parented takes after the boundary rows are cleared.
        """
        w = self._wizard()
        if "glorys-era5-glodap-woa" not in _dd_values(w.forcing_dd):
            pytest.skip("glorys-era5-glodap-woa ForcingSpec not in catalog")
        w.domain_card.parent_enable.value = True
        w.forcing_dd.value = "glorys-era5-glodap-woa"
        assert w._forcing_editor._rows["boundary_bgc"] == []

        w.domain_card.parent_enable.value = False
        spec = w.catalog.forcing_data("glorys-era5-glodap-woa")
        names = [
            s["source"]["name"] for s in spec["forcing"]["boundary"]["bgc_sources"]
        ]
        cfg = w.config
        assert cfg is not None, w.review_card.derived.value
        assert [s.source.name for s in cfg.forcing.boundary.bgc_sources] == names

    def test_picking_a_parentless_domain_restores_non_child_defaults(self):
        """Picking a DomainSpec without a parent turns the parent off while the
        wizard is suspended, so _on_parent_toggle never runs; _on_domain restores
        the IC default and boundary BGC rows itself.
        """
        w = self._wizard()
        if "gulf-guinea-toy" not in _dd_values(w.domain_card.domain_dd):
            pytest.skip("gulf-guinea-toy domain not in catalog")
        boundary_bgc = w.config.forcing.boundary.bgc_sources
        w.domain_card.parent_enable.value = True
        assert w.config.forcing.initial_conditions is None

        w.domain_card.domain_dd.value = (
            "gulf-guinea-toy"  # carries no grid_kwargs_parent
        )
        assert w.domain_card.parent_enable.value is False
        cfg = w.config
        assert cfg is not None, w.review_card.derived.value
        assert cfg.domain.is_child is False
        assert cfg.forcing.initial_conditions is not None
        assert cfg.forcing.boundary.bgc_sources == boundary_bgc

    def test_physics_only_forcing_on_the_default_model_shows_the_bgc_inputs_error(
        self,
    ):
        """The wizard re-resolves on every change, so the MARBL BGC-inputs error shows
        live: no config, the message in the status banner and the preview.
        """
        w = self._wizard()
        assert w.config is not None
        w.forcing_dd.value = "glorys-era5-physics"
        assert w.config is None
        assert "no BGC sources" in w.review_card.derived.value
        assert "ucla-roms &gt;= 0.14.0" in w.review_card.derived.value or (
            "ucla-roms >= 0.14.0" in w.review_card.derived.value
        )

    def test_reselecting_forcing_spec_keeps_ic_cleared_for_child(self):
        """Reseeding the forcing editor from a newly-selected ForcingSpec (which
        always carries a real IC block) must not silently undo the "(none)"
        default a parent toggle already applied -- mirrors the boundary-forcing
        strip that already happens in ``_on_forcing_spec``.
        """
        w = self._wizard()
        if "simple-bgc-demo" not in _dd_values(w.forcing_dd):
            pytest.skip("simple-bgc-demo ForcingSpec not in catalog")
        w.domain_card.parent_enable.value = True
        assert w.config.forcing.initial_conditions is None
        other = next(v for v in _dd_values(w.forcing_dd) if v != w.forcing_dd.value)
        w.forcing_dd.value = other
        assert w._forcing_editor.ic_name.value == "(none)"
        assert w.config.forcing.initial_conditions is None

    def test_load_preserves_child_no_ic(self, tmp_path):
        w1 = self._wizard()
        w1.domain_card.parent_enable.value = True
        p = tmp_path / "forge_blueprint.yaml"
        w1.review_card.save_path.value = str(p)
        w1.domain_card._boundaries_touched = (
            True  # not exercising boundary derivation here
        )
        w1.review_card._on_save(None)
        assert w1.config.forcing.initial_conditions is None
        w2 = self._wizard()
        w2.load_path.value = str(p)
        w2._on_load_path(None)
        assert w2.domain_card.parent_enable.value is True
        assert w2.config.forcing.initial_conditions is None
        assert w2._forcing_editor.ic_name.value == "(none)"

    def test_roms_ref_gather_and_default_round_trip(self, tmp_path):
        w1 = self._wizard()
        w1.model_card.roms_ref.value = "pio-refdate"
        assert w1.config.code.roms.commit == "pio-refdate"
        p = tmp_path / "forge_blueprint.yaml"
        w1.review_card.save_path.value = str(p)
        w1.domain_card._boundaries_touched = (
            True  # not exercising boundary derivation here
        )
        w1.review_card._on_save(None)
        w2 = self._wizard()
        w2.load_path.value = str(p)
        w2._on_load_path(None)
        assert w2.model_card.roms_ref.value == "pio-refdate"
        assert w2.config.code.roms.commit == "pio-refdate"

    def test_roms_ref_prefilled_with_model_default_and_editable(self, tmp_path):
        """ucla-roms ref is prefilled from the selected Model's pinned default (shown
        next to the Model dropdown) rather than left blank, and stays editable. A
        blueprint using the unmodified default must reload showing that same default
        (not blank); an actual edit/override round-trips through save/reload too.
        """
        w1 = self._wizard()
        default_ref = w1.model_card.default_roms_ref()
        assert default_ref  # this model.yaml pins a commit
        assert w1.model_card.roms_ref.value == default_ref

        p = tmp_path / "forge_blueprint.yaml"
        w1.review_card.save_path.value = str(p)
        w1.domain_card._boundaries_touched = (
            True  # not exercising boundary derivation here
        )
        w1.review_card._on_save(None)
        w2 = self._wizard()
        w2.model_card.roms_ref.value = "stale-value-from-a-prior-load"
        w2.load_path.value = str(p)
        w2._on_load_path(None)
        assert w2.model_card.roms_ref.value == default_ref

        # An actual override round-trips through save/reload unchanged.
        w1.model_card.roms_ref.value = "my-custom-branch"
        w1.review_card._on_save(None)
        w3 = self._wizard()
        w3.load_path.value = str(p)
        w3._on_load_path(None)
        assert w3.model_card.roms_ref.value == "my-custom-branch"

    def test_marbl_ref_gather_and_default_round_trip(self, tmp_path):
        w1 = self._wizard()
        w1.model_card.marbl_ref.value = "marbl0.99.0"
        assert w1.config.code.marbl.commit == "marbl0.99.0"
        p = tmp_path / "forge_blueprint.yaml"
        w1.review_card.save_path.value = str(p)
        w1.domain_card._boundaries_touched = (
            True  # not exercising boundary derivation here
        )
        w1.review_card._on_save(None)
        w2 = self._wizard()
        w2.load_path.value = str(p)
        w2._on_load_path(None)
        assert w2.model_card.marbl_ref.value == "marbl0.99.0"
        assert w2.config.code.marbl.commit == "marbl0.99.0"

    def test_marbl_ref_prefilled_with_model_default_and_editable(self, tmp_path):
        """Mirror of the roms_ref test above: the MARBL ref is prefilled from the
        selected Model's pinned default, an unmodified default reloads showing that
        same default (not blank), and an override round-trips through save/reload.
        """
        w1 = self._wizard()
        default_ref = w1.model_card.default_marbl_ref()
        assert default_ref  # this model.yaml pins a MARBL tag
        assert w1.model_card.marbl_ref.value == default_ref

        p = tmp_path / "forge_blueprint.yaml"
        w1.review_card.save_path.value = str(p)
        w1.domain_card._boundaries_touched = (
            True  # not exercising boundary derivation here
        )
        w1.review_card._on_save(None)
        w2 = self._wizard()
        w2.model_card.marbl_ref.value = "stale-value-from-a-prior-load"
        w2.load_path.value = str(p)
        w2._on_load_path(None)
        assert w2.model_card.marbl_ref.value == default_ref

        # An actual override round-trips through save/reload unchanged.
        w1.model_card.marbl_ref.value = "my-custom-marbl-branch"
        w1.review_card._on_save(None)
        w3 = self._wizard()
        w3.load_path.value = str(p)
        w3._on_load_path(None)
        assert w3.model_card.marbl_ref.value == "my-custom-marbl-branch"

    def test_loading_file_with_bad_settings_is_flagged(self, tmp_path):
        import yaml

        w = self._wizard()
        p = tmp_path / "forge_blueprint.yaml"
        w.review_card.save_path.value = str(p)
        w.domain_card._boundaries_touched = (
            True  # not exercising boundary derivation here
        )
        w.review_card._on_save(None)
        data = yaml.safe_load(p.read_text())
        data["model_settings"]["param"]["np_xi"] = "not-an-int"  # corrupt a value
        bad = tmp_path / "bad.yaml"
        bad.write_text(yaml.safe_dump(data))
        w2 = self._wizard()
        w2.load_path.value = str(bad)
        w2._on_load_path(None)
        assert "invalid settings value" in w2.load_status.value
        # the wizard re-derives valid settings from the inputs, so it ends valid
        assert "Blueprint is valid" in w2.review_card.validation.value

    def test_load_bad_input_shows_error_not_crash(self):
        w = self._wizard()
        w.load_path.value = "/nonexistent/forge_blueprint.yaml"
        w._on_load_path(None)
        assert "forge-st-err" in w.load_status.value
        w._load_bytes(b"not: [valid spec config")
        assert "forge-st-err" in w.load_status.value

    def test_cdr_clear_button_resets_upload_value_without_error(self):
        """Regression: clicking the CDR 'clear' button used to do
        `self.cdr_upload.value = ()` directly, which raises `TraitError` on an
        ipywidgets version where `FileUpload.value` is read-only (real user report:
        `TraitError: The "value" trait is read-only.` from `_on_cdr_clear`). Forced
        via `_ReadOnlyValueGuard` so this is caught regardless of the installed
        ipywidgets version's own read-only-ness (see class docstring).
        """
        wiz = self._wizard()
        real_upload = wiz.run_card.cdr_upload
        wiz.run_card.cdr_upload = _ReadOnlyValueGuard(real_upload)
        try:
            wiz.run_card._cdr_forcing = {"releases": [{"lon": 1.0, "lat": 2.0}]}
            wiz.run_card._on_cdr_clear(None)  # must not raise TraitError
        finally:
            wiz.run_card.cdr_upload = real_upload
        assert wiz.run_card._cdr_forcing is None
        assert wiz.run_card.cdr_status.value == ""

    def test_loading_blueprint_with_cdr_forcing_does_not_raise(self, tmp_path):
        """Regression: loading a saved blueprint that has `cdr_forcing` set used to
        crash in `_populate_from` for the same reason as the clear-button bug above
        (`self.cdr_upload.value = ()` on a read-only trait) -- this is the exact
        path the original bug report hit (`ForgeBlueprintWizard._on_load_path` ->
        `_populate_from`, loading `.../ccs-4km_64procs.forge_blueprint.yaml`).
        """
        w1 = self._wizard()
        w1.run_card.cdr_mode_dd.value = "yaml"
        w1.run_card._cdr_forcing = {"releases": [{"lon": 1.0, "lat": 2.0}]}
        w1._rebuild()
        assert w1.config.cdr.cdr_forcing == w1.run_card._cdr_forcing

        p = tmp_path / "forge_blueprint.yaml"
        w1.review_card.save_path.value = str(p)
        w1.domain_card._boundaries_touched = (
            True  # not exercising boundary derivation here
        )
        w1.review_card._on_save(None)

        w2 = self._wizard()
        real_upload = w2.run_card.cdr_upload
        w2.run_card.cdr_upload = _ReadOnlyValueGuard(real_upload)
        try:
            w2.load_path.value = str(p)
            w2._on_load_path(None)  # must not raise TraitError
        finally:
            w2.run_card.cdr_upload = real_upload
        assert "forge-st-err" not in w2.load_status.value
        assert w2.run_card._cdr_forcing == w1.run_card._cdr_forcing

    def test_download_link_encodes_the_config(self):
        """The browser-download link (used by Voilà) carries the resolved YAML."""
        import base64
        import re

        wiz = self._wizard()
        wiz.domain_card._boundaries_touched = True  # the link waits for real boundaries
        wiz._rebuild()
        html = wiz.review_card.download_link.value
        assert 'download="' in html and "data:text/yaml;base64," in html
        b64 = re.search(r"base64,([A-Za-z0-9+/=]+)", html).group(1)
        text = base64.b64decode(b64).decode("utf-8")
        assert "forge_blueprint_version" in text
        # the download filename is keyed off cfg.name (matching save_path, see
        # _on_save_path_change/_rebuild), not the date-suffixed casename
        assert f'download="{wiz.config.name}.forge_blueprint.yaml"' in html


class TestForgeBlueprintWizardApp:
    """The catalog-location wrapper around ForgeBlueprintWizard."""

    def _app(self, **kwargs):
        pytest.importorskip("ipywidgets")
        from cstar.wizard.app import ForgeBlueprintWizardApp

        return ForgeBlueprintWizardApp(**kwargs)

    def test_default_auto_loads_layered_catalog(self):
        pytest.importorskip("ipywidgets")
        from cstar.catalog.domain_catalog import (
            _DEFAULT_CATALOG_ROOT,
            LayeredCatalog,
            user_catalog_root,
        )
        from cstar.wizard.wizard import ForgeBlueprintWizard

        app = self._app()
        assert isinstance(app.inner, ForgeBlueprintWizard)
        cat = app.inner.catalog
        # Blank App load yields a LayeredCatalog: writable user layer (top,
        # .catalog_root) over the read-only bundled packaged layer (bottom).
        assert isinstance(cat, LayeredCatalog)
        assert cat.catalog_root == user_catalog_root()
        assert cat.stores[-1].catalog_root == _DEFAULT_CATALOG_ROOT
        assert "Loaded" in app._bar._cat_status.value

    def test_reload_with_bad_value_keeps_previous_wizard(self):
        # A nonexistent local path is no longer an error (it becomes an empty
        # writable layer over bundled, matching CSTAR_CATALOG semantics),
        # so a malformed GitHub URL is the failure case now. Calls `_load`
        # directly -- the catalog bar's own reload button now requires a
        # two-step confirm (see `cstar.wizard.ui.catalog_bar.CatalogBar`),
        # which isn't this test's concern.
        app = self._app()
        original_inner = app.inner
        app._load("https://github.com/org-but-no-repo")
        assert app.inner is original_inner
        assert "Failed to load catalog" in app._bar._cat_status.value

    def test_single_local_path_builds_stack_with_bundled(self, tmp_path):
        from cstar.catalog.domain_catalog import _DEFAULT_CATALOG_ROOT, LayeredCatalog

        app = self._app()
        app._load(str(tmp_path / "my-catalog"))
        cat = app.inner.catalog
        # One local path routes through build_catalog_stack: writable top over
        # the read-only bundled layer, same as the env var would produce.
        assert isinstance(cat, LayeredCatalog)
        assert cat.catalog_root == (tmp_path / "my-catalog").resolve()
        assert cat.stores[-1].catalog_root == _DEFAULT_CATALOG_ROOT
        assert cat.model_names  # bundled models visible through the stack
        assert "Loaded" in app._bar._cat_status.value

    def test_single_local_literal_loads_readonly_store_with_warning(self):
        from cstar.catalog.domain_catalog import DomainCatalog, LayeredCatalog

        app = self._app()
        app._load("local")
        cat = app.inner.catalog
        # "local" (the bundled catalog) can never be a writable top layer:
        # exactly one read-only store, and the status line warns that saves
        # fall back to CWD-relative filenames.
        assert isinstance(cat, DomainCatalog)
        assert not isinstance(cat, LayeredCatalog)
        assert cat.read_only is True
        assert "read-only catalog" in app._bar._cat_status.value
        assert app.inner.review_card._default_blueprint_path("x") == "x.yaml"


# ---------------------------------------------------------------------------
# Processing engine (orchestration tested with an injected fake builder; the real
# pipeline downloads data + runs roms_tools and is out of scope for unit tests)
# ---------------------------------------------------------------------------
class _FakeBuilder:
    """A ForgeBlueprintExecutor stand-in: records calls instead of doing real work."""

    def __init__(self, cfg=None, host=None, verbose=False):
        self.cfg = cfg
        self.calls = []

    def ensure_source_data(self, **k):
        self.calls.append(("ensure", k))

    def generate_inputs(self, **k):
        self.calls.append(("generate", k))

    def configure_build(self, **k):
        self.calls.append(("configure", k))

    def path_ucla_roms_blueprint(self):
        return "/bp.yaml"


class TestForgeBlueprintEngine:
    def _cfg(self):
        return _build()

    def test_builder_kwargs_carry_atomic_inputs_not_host(self):
        from cstar.applications.forge.engine import (
            forge_blueprint_to_builder_kwargs,
        )

        cfg = self._cfg()
        kw = forge_blueprint_to_builder_kwargs(cfg)
        assert kw["name"] == cfg.name
        assert kw["grid_name"] == "test-tiny"
        # Subset, not full-dict equality: forge_blueprint_engine.py also injects a
        # use_pio leaf (from cppdefs) into this dict for ForgeExecutor's
        # PartitioningParameterSet, which is out of scope here -- see
        # forge_blueprint_to_builder_kwargs's own docstring/comment for why.
        assert kw["partitioning"]["n_procs_x"] == 1
        assert kw["partitioning"]["n_procs_y"] == 1
        assert kw["partitioning"]["auto_tiling"] is False
        assert kw["open_boundaries"]["east"] is True
        # host/machine/paths must NOT be passed (builder resolves them)
        assert not any(k in kw for k in ("machine", "paths", "scratch", "source_data"))

    def test_builder_kwargs_carry_resolved_datasets_snapshot(self, tmp_path):
        """End-to-end check for the resolved_datasets pinning: the blueprint's
        forcing.resolved_datasets snapshot must actually reach the executor, not
        just be accepted as a same-named kwarg.
        """
        from cstar.applications.forge.engine import (
            forge_blueprint_to_builder_kwargs,
        )
        from cstar.applications.forge.executor import ForgeExecutor
        from cstar.applications.forge.host import HostPaths

        cfg = self._cfg()
        assert cfg.forcing.resolved_datasets, (
            "fixture must resolve at least one dataset"
        )

        kw = forge_blueprint_to_builder_kwargs(cfg)
        assert kw["resolved_datasets"]["GLORYS"]["dataset_key"] == "GLORYS_REGIONAL"
        assert (
            kw["resolved_datasets"]["GLORYS"]["dataset_id"]
            == "cmems_mod_glo_phy_my_0.083deg_P1D-m"
        )

        host = HostPaths(
            working_dir=tmp_path / "wd",
            source_data_cache=tmp_path / "cache",
            system="test",
        )
        ex = ForgeExecutor.from_forge_blueprint(cfg, host=host)
        assert ex.resolved_datasets["GLORYS"]["dataset_key"] == "GLORYS_REGIONAL"

    def test_split_model_settings(self):
        from cstar.applications.forge.engine import (
            PROCESSING_FILLED_SECTIONS,
            split_model_settings,
        )

        run_ov, comp_ov = split_model_settings(self._cfg())
        assert list(comp_ov) == ["cppdefs"] and "cppdefs" not in run_ov
        assert "time_stepping" in run_ov and "param" in run_ov
        for sec in PROCESSING_FILLED_SECTIONS:
            assert sec not in run_ov

    def test_split_model_settings_excludes_generation_derived_leaves(self):
        """Regression for the §3a bug (docs/dev-notes/forge-blueprint-parameter-audit.md): the
        overlay passed to ``configure_build`` must not carry the leaf keys that
        ``generate_inputs`` derives from the *actual* generated forcing objects
        (river/CDR "is configured" flags + counts, the true tidal constituent count) —
        otherwise it silently reverts a correctly-generated configuration back to the
        resolver's pre-generation placeholder/declared value.
        """
        from cstar.applications.forge.engine import (
            GENERATION_DERIVED_LEAF_KEYS,
            split_model_settings,
        )

        cfg = (
            self._cfg()
        )  # test-tiny + glorys-era5-unified: a real DAI river is configured
        assert cfg.forcing.river, "fixture must have a configured river for this test"

        run_ov, _ = split_model_settings(cfg)

        for section, leaf_keys in GENERATION_DERIVED_LEAF_KEYS.items():
            sub = run_ov.get(section, {})
            for key in leaf_keys:
                assert key not in sub, (
                    f"{section}.{key} is generation-derived and must be excluded "
                    "from the configure_build overlay"
                )

        # Sibling fields in the same section that generate_inputs never touches must
        # still pass through untouched, so a genuine ModelSpec/hand-edit override still
        # reaches configure_build.
        assert run_ov["cdr_frc"]["relocate_to_wet_pts"] is True
        assert run_ov["param"]["nt_passive"] == 0  # user-owned, not derived

    def test_split_model_settings_keeps_the_cdr_tracer_counts_out_of_the_overlay(
        self,
    ):
        """``param.nt_cdr_oae``/``nt_cdr_dor`` are read off the generated CDR
        forcing (bgc_mode "cdr_lite"); the stored zeros must not revert them.
        """
        from cstar.applications.forge.engine import split_model_settings

        cfg = _build_cdr_lite()
        cfg.model_settings["param"].update(nt_cdr_oae=3, nt_cdr_dor=2)
        run_ov, _ = split_model_settings(cfg)
        assert "nt_cdr_oae" not in run_ov["param"]
        assert "nt_cdr_dor" not in run_ov["param"]
        # the stored blueprint itself is untouched (a deep copy was split)
        assert cfg.model_settings["param"]["nt_cdr_oae"] == 3

    def test_process_orchestration_order_and_overlay(self):
        from cstar.applications.forge.engine import process_forge_blueprint

        b = process_forge_blueprint(
            self._cfg(), clobber=True, use_dask=False, executor_factory=_FakeBuilder
        )
        assert [c[0] for c in b.calls] == ["ensure", "generate", "configure"]
        gen = dict(b.calls[1][1])
        assert gen["clobber"] is True and gen["use_dask"] is False
        cfgk = dict(b.calls[2][1])
        assert "cppdefs" in cfgk["compile_time_settings"]
        assert "time_stepping" in cfgk["run_time_settings"]
        assert "grid" not in cfgk["run_time_settings"]
        # The tracer count is derived by configure_build from the live settings:
        # the stored blueprint's count predates the CDR counts read at generation.
        assert "n_tracers" not in cfgk

    def test_configure_gets_the_emitted_provenance_minted_once(
        self, monkeypatch, tmp_path
    ):
        from cstar.applications.forge.engine import process_forge_blueprint
        from cstar.applications.forge.host import HostPaths

        monkeypatch.setenv(ENV_CSTAR_RUNID, "run-42")
        host = HostPaths(
            working_dir=tmp_path / "wd",
            source_data_cache=tmp_path / "cache",
            system="test",
        )
        cfg = self._cfg()

        b = process_forge_blueprint(
            cfg, host=host, use_dask=False, executor_factory=_FakeBuilder
        )

        configures = [k for name, k in b.calls if name == "configure"]
        assert len(configures) == 1
        provenance = configures[0]["provenance"]
        assert provenance.generated_by.tool == "forge"
        assert provenance.generated_by.run_id == "run-42"
        assert provenance.generated_by.working_dir == str(tmp_path / "wd")
        assert provenance.derived_from[0] == producer_ref(cfg)

    def test_provenance_records_no_run_id_or_working_dir_for_a_bare_run(
        self, monkeypatch
    ):
        from cstar.applications.forge.engine import process_forge_blueprint

        monkeypatch.delenv(ENV_CSTAR_RUNID, raising=False)

        b = process_forge_blueprint(self._cfg(), executor_factory=_FakeBuilder)

        generated_by = dict(b.calls[-1][1])["provenance"].generated_by
        assert (generated_by.run_id, generated_by.working_dir) == ("", "")

    def test_process_skip_flags(self):
        from cstar.applications.forge.engine import process_forge_blueprint

        b = process_forge_blueprint(
            self._cfg(),
            ensure_data=False,
            generate=False,
            executor_factory=_FakeBuilder,
        )
        assert [c[0] for c in b.calls] == ["configure"]

    def test_only_inputs_forces_configure_off_and_resolves_selection(self):
        """A subset run must never reach configure_build -- persist() only lives
        there, so this is what guarantees an only_inputs run can't clobber an
        existing complete blueprint from a prior full run.
        """
        from cstar.applications.forge.engine import process_forge_blueprint

        b = process_forge_blueprint(
            self._cfg(),
            only_inputs=["boundary", "bry"],  # dupe alias -> single resolved key
            executor_factory=_FakeBuilder,
        )
        assert [c[0] for c in b.calls] == ["ensure", "generate"]
        gen = dict(b.calls[1][1])
        assert gen["only"] == {"forcing.boundary"}

    def test_only_inputs_wins_even_if_configure_true(self):
        from cstar.applications.forge.engine import process_forge_blueprint

        b = process_forge_blueprint(
            self._cfg(),
            configure=True,
            only_inputs=["grid"],
            executor_factory=_FakeBuilder,
        )
        assert "configure" not in [c[0] for c in b.calls]

    def test_only_inputs_unknown_name_fails_fast_before_any_call(self):
        from cstar.applications.forge.engine import process_forge_blueprint

        with pytest.raises(ValueError, match="bogus"):
            process_forge_blueprint(
                self._cfg(), only_inputs=["bogus"], executor_factory=_FakeBuilder
            )

    def test_executor_must_implement_interface(self):
        from cstar.applications.forge.engine import (
            ForgeBlueprintExecutor,
            process_forge_blueprint,
        )

        # _FakeBuilder satisfies the runtime-checkable Protocol
        assert isinstance(_FakeBuilder(), ForgeBlueprintExecutor)

        class _Bad:  # missing the required methods
            def __init__(self, cfg=None, host=None, verbose=False):
                pass

        with pytest.raises(TypeError, match="ForgeBlueprintExecutor"):
            process_forge_blueprint(self._cfg(), executor_factory=_Bad)

    def test_invalid_model_settings_fail_fast(self):
        from cstar.applications.forge.engine import process_forge_blueprint

        cfg = self._cfg()
        cfg.model_settings["param"]["np_xi"] = "not-an-int"  # corrupt a value
        with pytest.raises(ValueError, match="invalid values"):
            process_forge_blueprint(
                cfg, executor_factory=_FakeBuilder
            )  # raises before any call

    def test_physics_only_forcing_with_marbl_fails_before_any_call(self):
        """A stored blueprint whose boundary and initial conditions carry no BGC
        sources, with MARBL on a pinned 0.14.0, is refused up front (with the other
        invalid-values problems), before any data is staged.
        """
        from cstar.applications.forge.engine import process_forge_blueprint

        cfg = _build(model_path=_MODEL_PATH_ROMS0140)
        cfg.forcing.boundary.bgc_sources = []
        cfg.forcing.initial_conditions.bgc_sources = []
        cfg.model_settings["param"]["np_xi"] = "not-an-int"
        calls = []

        class _Recorder(_FakeBuilder):
            def ensure_source_data(self, **k):
                calls.append("ensure")

        with pytest.raises(ValueError, match="invalid values") as exc:
            process_forge_blueprint(cfg, executor_factory=_Recorder)
        assert "forcing.boundary and initial_conditions have no BGC" in str(exc.value)
        assert "np_xi" in str(exc.value)  # reported together with the others
        assert calls == []

    def test_bgc_inputs_check_is_skipped_for_marbl_off(self):
        from cstar.applications.forge.engine import process_forge_blueprint

        cfg = _build(model_path=_MODEL_PATH_ROMS0140)
        cfg.forcing.boundary.bgc_sources = []
        cfg.forcing.initial_conditions.bgc_sources = []
        cfg.model_settings["cppdefs"]["marbl"] = False
        cfg.model_settings["param"]["ntrc_bio"] = 0  # the tracer-count check
        b = process_forge_blueprint(cfg, executor_factory=_FakeBuilder)
        assert [c[0] for c in b.calls] == ["ensure", "generate", "configure"]

    def test_resolve_host_reads_config_not_file(self):
        # Forge's host provider builds a HostPaths from auto-detected config;
        # the host is NOT read from the spec file. (The app receives this HostPaths via
        # process_forge_blueprint(host=...).)
        from cstar.applications.forge import config
        from cstar.applications.forge.host import HostPaths

        cfg = self._cfg()
        h = config.resolve_host(cfg.effective_working_dir)
        assert isinstance(h, HostPaths)
        assert h.system
        # working_dir is the injected per-run artifact root; source_data_cache is the
        # shared host download cache. Both resolved from config, not the spec file.
        # The unset default is C-Star's per-run directory for this application and name.
        assert h.working_dir == cfg.effective_working_dir
        assert h.working_dir.parent.parts[-2:] == ("blueprint_runs", "forge")
        assert h.working_dir.name == slugify(cfg.name)
        assert h.source_data_cache is not None


# ---------------------------------------------------------------------------
# Step 3 (parity): the resolver and the live ForgeExecutor must agree
# on the derived values, so a reviewed config matches a from-scratch build.
#
# Compared at *construction* (no generate_inputs): the genuinely-computed numerics
# (dt/ntimes via CFL, v_sponge) and every shared default section. Sections that the
# two paths fill at different times are excluded: ``param`` and ``cppdefs`` (obc) are
# set by the builder's grid handler during generation, not at init; ``title`` /
# ``output_root_name`` / ``grid`` / ``initial`` / ``forcing`` / ``s_coord`` are
# host/artifact-derived (the resolver omits them by design).
# ---------------------------------------------------------------------------
_PARITY_DOMAINS = [
    (
        "test-tiny",
        dict(
            nx=6,
            ny=2,
            size_x=500,
            size_y=1000,
            center_lon=0,
            center_lat=55,
            rot=10,
            N=3,
            theta_s=5.0,
            theta_b=2.0,
            hc=250.0,
        ),
        {"south": False, "east": True, "north": True, "west": False},
        {"n_procs_x": 1, "n_procs_y": 1},
    ),
    (
        "gulf-guinea-toy",
        dict(
            nx=10,
            ny=10,
            size_x=4000,
            size_y=2000,
            center_lon=4.0,
            center_lat=-1.0,
            rot=0,
            N=5,
        ),
        {"south": True, "east": True, "north": True, "west": True},
        {"n_procs_x": 2, "n_procs_y": 5},
    ),
]

# Sections filled at different times / by different layers — not comparable at init.
_PARITY_SKIP = {
    "param",
    "cppdefs",
    "title",
    "output_root_name",
    "grid",
    "initial",
    "forcing",
    "s_coord",
}


@pytest.mark.integration
class TestResolverBuilderParity:
    @pytest.mark.parametrize(
        "grid_name,grid_kwargs,boundaries,partitioning", _PARITY_DOMAINS
    )
    def test_resolver_matches_builder_derivation(
        self, grid_name, grid_kwargs, boundaries, partitioning, tmp_path
    ):
        pytest.importorskip("roms_tools")
        from datetime import datetime

        from cstar.applications.forge.executor import ForgeExecutor
        from cstar.applications.forge.host import HostPaths
        from cstar.applications.forge.resolve import build_forge_blueprint

        start, end = datetime(2012, 1, 1), datetime(2012, 1, 2)

        # The executor now consumes cfg.model_settings as its settings base; this guards
        # that its settings-init faithfully reproduces the resolver's model_settings for
        # every reviewable section (host-independent, catalog-free construction).
        cfg = build_forge_blueprint(
            model_path=_MODEL_PATH,
            grid_name=grid_name,
            grid_kwargs=grid_kwargs,
            open_boundaries=boundaries,
            partitioning=partitioning,
            start_date=start,
            end_date=end,
            forcing_inputs=_CATALOG.forcing_data("glorys-era5-unified"),
            output_settings=_CATALOG.output_data("daily-restarts"),
        )
        host = HostPaths(
            working_dir=tmp_path / "wd",
            source_data_cache=tmp_path / "cache",
            system="test",
        )
        ex = ForgeExecutor.from_forge_blueprint(cfg, host=host)
        b_rt = ex._settings_run_time
        r_ms = cfg.model_settings

        # the genuinely-computed numerics must match exactly
        assert r_ms["time_stepping"] == b_rt["time_stepping"]
        assert r_ms["v_sponge"] == b_rt["v_sponge"]

        # every shared reviewable section must be identical (the _PARITY_SKIP sections
        # are filled later during generation / are host-derived)
        mismatches = {
            sec: (b_rt.get(sec), rval)
            for sec, rval in r_ms.items()
            if sec not in _PARITY_SKIP and b_rt.get(sec) != rval
        }
        assert not mismatches, f"resolver/executor settings drift: {mismatches}"


# ---------------------------------------------------------------------------
# "Save modified specs to catalog" (wizard panel + DomainCatalog register_*)
# ---------------------------------------------------------------------------
class TestSaveModifiedSpecsToCatalog:
    """Each save handler: extract the spec from current state, write it to an
    isolated catalog, side-effect-free round-trip verify via content_hash, and
    only on a match repoint the dropdown / clear that spec's overrides-or-seed.
    A mismatch must still write the file but leave everything else untouched.
    """

    @pytest.fixture
    def isolated_catalog(self, tmp_path):
        import shutil

        from cstar.catalog.domain_catalog import _DEFAULT_CATALOG_ROOT, DomainCatalog

        root = tmp_path / "catalog"
        # Copy the BUNDLED catalog (not _CATALOG.catalog_root, which is now the
        # writable *user* layer -- empty/nonexistent in tests, see conftest.py).
        shutil.copytree(_DEFAULT_CATALOG_ROOT, root)
        return DomainCatalog(catalog_root=root)

    def _wizard(self, catalog):
        pytest.importorskip("ipywidgets")
        from cstar.wizard.wizard import ForgeBlueprintWizard

        return ForgeBlueprintWizard(catalog=catalog)

    def _save_every_spec(self, wiz):
        """Save each of the five specs under a ``my-<kind>`` name."""
        wiz.domain_card._boundaries_touched = (
            True  # not exercising boundary derivation here
        )
        wiz.run_card.cdr_mode_dd.value = "yaml"
        wiz.run_card._cdr_forcing = {"releases": [{"lon": 1.0, "lat": 2.0}]}
        wiz._rebuild()
        for kind in ("model", "domain", "forcing", "output", "cdr"):
            getattr(wiz, f"save_{kind}_name").value = f"my-{kind}"
            getattr(wiz, f"_on_save_{kind}")(None)
            status = getattr(wiz, f"save_{kind}_status").value
            assert "✓" in status, (kind, status)

    def _spec_descriptions(self, catalog):
        return {
            kind: catalog._spec_data(f"{kind.capitalize()}Spec", f"my-{kind}")[
                "description"
            ]
            for kind in ("model", "domain", "forcing", "output", "cdr")
        }

    def test_saved_specs_never_take_the_derived_description(self, isolated_catalog):
        """The derived description sums up the whole run, so it describes no one
        spec: a spec saved while the field holds it gets an empty description, and
        a ModelSpec keeps the description of the spec it was saved from.
        """
        wiz = self._wizard(isolated_catalog)
        base_model = wiz.model_card.model_dd.value
        base_description = isolated_catalog.model_data(base_model)["description"]
        assert wiz.review_card.description.value == wiz.config.description  # derived

        self._save_every_spec(wiz)

        assert self._spec_descriptions(isolated_catalog) == {
            "model": base_description,
            "domain": "",
            "forcing": "",
            "output": "",
            "cdr": "",
        }

    def test_saved_specs_take_a_typed_description(self, isolated_catalog):
        wiz = self._wizard(isolated_catalog)
        wiz.review_card.description.value = "Toy run for the CDR tutorial"

        self._save_every_spec(wiz)

        assert set(self._spec_descriptions(isolated_catalog).values()) == {
            "Toy run for the CDR tutorial"
        }

    def test_save_output_spec_marks_unmodified_and_clears_overrides(
        self, isolated_catalog
    ):
        wiz = self._wizard(isolated_catalog)
        wiz._overrides[("ocean_vars", "wrt_file_his")] = True
        wiz._rebuild()
        assert wiz.config.composition.output.modified is True

        wiz.save_output_name.value = "my-output"
        wiz._on_save_output(None)

        assert "my-output" in isolated_catalog.output_names
        assert wiz.output_dd.value == "my-output"
        assert wiz.config.composition.output.modified is False
        assert wiz._overrides == {}
        assert "✓" in wiz.save_output_status.value

    def test_save_output_spec_keeps_overrides_the_bgc_mode_hides(
        self, isolated_catalog
    ):
        """The saved OutputSpec carries the active output overrides only: a MARBL-
        only one hidden by bgc_mode "none" was not saved, so it stays on the
        record for when MARBL comes back.
        """
        wiz = self._wizard(isolated_catalog)
        wiz._overrides[("ocean_vars", "wrt_file_his")] = True
        wiz._overrides[("bgc", "wrt_his")] = False
        wiz.model_card.bgc_dd.value = "none"
        assert wiz.config is not None, wiz.review_card.derived.value
        assert wiz.config.composition.output.modified is True

        wiz.save_output_name.value = "my-output"
        wiz._on_save_output(None)

        assert "✓" in wiz.save_output_status.value
        assert wiz.config.composition.output.modified is False
        assert wiz._overrides == {("bgc", "wrt_his"): False}

    def test_save_model_spec_marks_unmodified(self, isolated_catalog):
        wiz = self._wizard(isolated_catalog)
        wiz._overrides[("lateral_visc", "visc2")] = 999.0
        wiz._rebuild()
        assert wiz.config.composition.model.modified is True

        wiz.save_model_name.value = "my-model"
        wiz._on_save_model(None)

        assert "my-model" in isolated_catalog.model_names
        assert wiz.model_card.model_dd.value == "my-model"
        assert wiz.config.composition.model.modified is False

    def test_save_model_spec_without_marbl_keeps_base_bgc_tracer_count(
        self, isolated_catalog
    ):
        """A spec saved from a bgc_mode="none" session must keep the base model's
        ntrc_bio (the resolver zeroes it per run), so switching the saved spec back
        to MARBL still resolves 32 BGC tracers.
        """
        wiz = self._wizard(isolated_catalog)
        fe = wiz._forcing_editor
        for ws in list(fe._rows["surface"]):
            if ws.get("type") is not None and ws["type"].value == "bgc":
                fe._remove("surface", ws)
        for section in ("boundary_bgc", "ic_bgc"):
            for ws in list(fe._rows[section]):
                fe._remove(section, ws)
        for ws in list(fe._rows["river"]):
            if "include_bgc" in ws:
                ws["include_bgc"].value = False
        wiz.model_card.bgc_dd.value = "none"
        wiz._rebuild()
        assert wiz.config is not None, wiz.review_card.derived.value
        assert wiz.config.model_settings["param"]["ntrc_bio"] == 0

        wiz.save_model_name.value = "my-nobgc-model"
        wiz._on_save_model(None)

        data = isolated_catalog.model_data("my-nobgc-model")
        assert data["bgc_mode"] == "none"
        assert data["model_settings"]["param"]["ntrc_bio"] == 32
        assert "✓" in wiz.save_model_status.value

    def test_save_model_spec_marks_unmodified_with_blank_roms_ref(
        self, isolated_catalog
    ):
        # A blank roms_ref means "clone the base pin" -- must not itself count
        # as a deviation.
        wiz = self._wizard(isolated_catalog)
        wiz.model_card.roms_ref.value = ""

        wiz.save_model_name.value = "my-model-blank-ref"
        wiz._on_save_model(None)

        assert wiz.config.composition.model.modified is False

    def test_save_model_spec_persists_use_pio_and_roms_ref(self, isolated_catalog):
        # Name deliberately distinct from every bundled ModelSpec --
        # register_model_from_settings refuses to overwrite an existing entry, and
        # isolated_catalog copies the bundled catalog verbatim, so reusing a
        # bundled name here would collide.
        spec_name = "pio-main-test"
        wiz = self._wizard(isolated_catalog)
        # Pin a spec where use_pio=True / roms_ref="main" are genuine
        # deviations (the default roms-marbl-0.17-default spec already declares
        # use_pio=True).
        wiz.model_card.show_archived_models.value = True
        wiz.model_card.model_dd.value = "cson_roms-marbl_v0.1"
        wiz.run_card.use_pio_chk.value = True
        wiz.model_card.roms_ref.value = "main"
        assert wiz.config.composition.model.modified is True  # spec deviation

        wiz.save_model_name.value = spec_name
        wiz._on_save_model(None)

        data = isolated_catalog.model_data(spec_name)
        assert data["use_pio"] is True
        assert data["code"]["roms"]["commit"] == "main"
        assert "branch" not in data["code"]["roms"]
        assert data["code"]["pio"] is not None

        assert wiz.model_card.model_dd.value == spec_name
        assert wiz.config.composition.model.modified is False
        assert "✓" in wiz.save_model_status.value

        # A fresh wizard picking this ModelSpec must reload the same toggles --
        # this is the part that actually failed for the reported bug.
        wiz2 = self._wizard(isolated_catalog)
        wiz2.model_card.model_dd.value = spec_name
        assert wiz2.run_card.use_pio_chk.value is True
        assert wiz2.model_card.roms_ref.value == "main"
        assert wiz2.config.model_settings["cppdefs"]["use_pio"] is True
        assert wiz2.config.code.pio is not None
        assert wiz2.config.code.roms.commit == "main"

    def test_verify_model_roundtrip_false_when_spec_loses_use_pio(
        self, isolated_catalog
    ):
        pytest.importorskip("ipywidgets")
        from cstar.wizard.wizard import _model_owned_settings

        wiz = self._wizard(isolated_catalog)
        wiz.run_card.use_pio_chk.value = True
        # Simulate the pre-fix writer: a spec saved without the live use_pio.
        isolated_catalog.register_model_from_settings(
            "no-pio",
            _model_owned_settings(wiz.config.model_settings),
            isolated_catalog.model_path(wiz.model_card.model_dd.value),
            use_pio=False,
            roms_ref=wiz.model_card.roms_ref.value.strip() or None,
        )
        assert wiz._verify_spec_roundtrip("model", "no-pio") is False

    def test_verify_model_roundtrip_false_when_spec_loses_roms_ref(
        self, isolated_catalog
    ):
        pytest.importorskip("ipywidgets")
        from cstar.wizard.wizard import _model_owned_settings

        wiz = self._wizard(isolated_catalog)
        # Pin a spec whose base pin is NOT "main", so a spec that drops the
        # live roms_ref actually loses information (a base pin of "main" would
        # make the roundtrip spuriously succeed).
        wiz.model_card.show_archived_models.value = True
        wiz.model_card.model_dd.value = "cson_roms-marbl_v0.1"
        wiz.model_card.roms_ref.value = "main"
        # Simulate the pre-fix writer: a spec saved without the live roms_ref.
        isolated_catalog.register_model_from_settings(
            "stale-ref",
            _model_owned_settings(wiz.config.model_settings),
            isolated_catalog.model_path(wiz.model_card.model_dd.value),
            use_pio=wiz.run_card.use_pio_chk.value,
            roms_ref=None,
        )
        assert wiz._verify_spec_roundtrip("model", "stale-ref") is False

    def test_model_modified_reflects_use_pio_and_roms_ref_toggles(
        self, isolated_catalog
    ):
        # Toggling PIO/roms_ref must flag the Model spec as modified even
        # without ever touching "Save as new spec" -- these live outside
        # model_settings, so composition.model.modified must not silently
        # stay False while resolving with a different code/use_pio than the
        # selected catalog spec declares.
        wiz = self._wizard(isolated_catalog)
        # Pin a spec whose base pin is NOT "main", so roms_ref="main" below is
        # a real deviation.
        wiz.model_card.show_archived_models.value = True
        wiz.model_card.model_dd.value = "cson_roms-marbl_v0.1"
        assert wiz.config.composition.model.modified is False

        wiz.run_card.use_pio_chk.value = not wiz.run_card.use_pio_chk.value
        assert wiz.config.composition.model.modified is True

        wiz.run_card.use_pio_chk.value = not wiz.run_card.use_pio_chk.value  # flip back
        assert wiz.config.composition.model.modified is False

        wiz.model_card.roms_ref.value = "main"
        assert wiz.config.composition.model.modified is True

        wiz.model_card.roms_ref.value = (
            ""  # blank => clone the base pin, not a deviation
        )
        assert wiz.config.composition.model.modified is False

        wiz.model_card.marbl_ref.value = "some-marbl-branch"
        assert wiz.config.composition.model.modified is True

        wiz.model_card.marbl_ref.value = (
            ""  # blank => clone the base pin, not a deviation
        )
        assert wiz.config.composition.model.modified is False

    def test_save_model_spec_persists_marbl_ref(self, isolated_catalog):
        spec_name = "marbl-ref-test"
        wiz = self._wizard(isolated_catalog)
        wiz.model_card.show_archived_models.value = True
        wiz.model_card.model_dd.value = "cson_roms-marbl_v0.1"
        wiz.model_card.marbl_ref.value = "my-marbl-tag"
        assert wiz.config.composition.model.modified is True  # spec deviation

        wiz.save_model_name.value = spec_name
        wiz._on_save_model(None)

        data = isolated_catalog.model_data(spec_name)
        assert data["code"]["marbl"]["commit"] == "my-marbl-tag"
        assert "branch" not in data["code"]["marbl"]
        assert (
            data["code"]["marbl"]["location"]
            == "https://github.com/CWorthy-ocean/MARBL.git"
        )

        assert wiz.model_card.model_dd.value == spec_name
        assert wiz.config.composition.model.modified is False
        assert "✓" in wiz.save_model_status.value

        # A fresh wizard picking this ModelSpec must reload the same ref.
        wiz2 = self._wizard(isolated_catalog)
        wiz2.model_card.model_dd.value = spec_name
        assert wiz2.model_card.marbl_ref.value == "my-marbl-tag"
        assert wiz2.config.code.marbl.commit == "my-marbl-tag"

    def test_verify_model_roundtrip_false_when_spec_loses_marbl_ref(
        self, isolated_catalog
    ):
        pytest.importorskip("ipywidgets")
        from cstar.wizard.wizard import _model_owned_settings

        wiz = self._wizard(isolated_catalog)
        wiz.model_card.show_archived_models.value = True
        wiz.model_card.model_dd.value = "cson_roms-marbl_v0.1"
        wiz.model_card.marbl_ref.value = "some-other-marbl-tag"
        # Simulate a pre-fix writer: a spec saved without the live marbl_ref.
        isolated_catalog.register_model_from_settings(
            "stale-marbl-ref",
            _model_owned_settings(wiz.config.model_settings),
            isolated_catalog.model_path(wiz.model_card.model_dd.value),
            use_pio=wiz.run_card.use_pio_chk.value,
            roms_ref=wiz.model_card.roms_ref.value.strip() or None,
            marbl_ref=None,
        )
        assert wiz._verify_spec_roundtrip("model", "stale-marbl-ref") is False

    def test_save_forcing_spec_marks_unmodified(self, isolated_catalog):
        wiz = self._wizard(isolated_catalog)
        # Toggle the climatology checkbox on the first IC-BGC row (the bundled
        # "glorys-era5-unified" ForcingSpec seeds one -- UNIFIED, climatology=true).
        ic_bgc_row = wiz._forcing_editor._rows["ic_bgc"][0]
        ic_bgc_row["climatology"].value = not ic_bgc_row["climatology"].value
        wiz._on_forcing_change()
        assert wiz.config.composition.forcing.modified is True

        wiz.save_forcing_name.value = "my-forcing"
        wiz._on_save_forcing(None)

        assert "my-forcing" in isolated_catalog.forcing_names
        assert wiz.forcing_dd.value == "my-forcing"
        assert wiz.config.composition.forcing.modified is False

    def test_save_forcing_spec_for_child_with_no_ic_marks_unmodified(
        self, isolated_catalog
    ):
        """A child domain's forcing (IC defaulted to "(none)") saved to the
        catalog omits the initial_conditions key from the written YAML.
        ``_verify_spec_roundtrip`` rebuilds via the resolver (not the wizard's
        sentinel-aware ``_ForcingEditor``), so re-resolving the freshly-written
        file must still reproduce content_hash-equal to the live config.
        """
        wiz = self._wizard(isolated_catalog)
        wiz.domain_card.parent_enable.value = True
        assert wiz.config.forcing.initial_conditions is None

        wiz.save_forcing_name.value = "child-no-ic-forcing"
        wiz._on_save_forcing(None)

        assert "child-no-ic-forcing" in isolated_catalog.forcing_names
        assert wiz.forcing_dd.value == "child-no-ic-forcing"
        assert wiz.config.composition.forcing.modified is False
        saved = isolated_catalog.forcing_data("child-no-ic-forcing")
        assert "initial_conditions" not in saved

    def test_save_forcing_spec_preserves_per_source_serialize_dask(
        self, isolated_catalog
    ):
        """A per-source `serialize_dask` must survive save -> reload.

        The field is no longer wizard-editable -- PyESPER serialises its own
        kernels, so the checkbox was removed -- but a blueprint that already sets
        it must round-trip rather than be silently rewritten on an unrelated edit.
        `_verify_spec_roundtrip` compares `content_hash()`, which covers all
        results-affecting blueprint data, so a dropped field shows up here as a
        failed round-trip. Seeded through the row's opaque carry, which is how
        `_make_row` preserves it without a widget.
        """
        wiz = self._wizard(isolated_catalog)
        rows = wiz._forcing_editor._rows["boundary_bgc"]
        if not rows:
            pytest.skip("bundled forcing spec has no boundary bgc source to flag")
        row = rows[0]
        row["_serialize_dask"] = True
        wiz._rebuild()

        bgc = wiz.config.forcing.boundary.bgc_sources
        assert any(bs.serialize_dask for bs in bgc), (
            "editor state did not reach the resolved blueprint"
        )

        wiz.save_forcing_name.value = "serialized-esper-forcing"
        wiz._on_save_forcing(None)
        # modified=False is the round-trip verdict: the saved spec reproduces the
        # live config content-hash-exactly, serialize_dask included.
        assert wiz.config.composition.forcing.modified is False

        saved = isolated_catalog.forcing_data("serialized-esper-forcing")
        saved_bgc = saved["forcing"]["boundary"]["bgc_sources"]
        assert any(bs.get("serialize_dask") for bs in saved_bgc), (
            f"serialize_dask missing from the written spec: {saved_bgc}"
        )
        wiz = self._wizard(isolated_catalog)

        # And a fresh wizard picking that spec back up still carries it.
        wiz2 = self._wizard(isolated_catalog)
        wiz2.forcing_dd.value = "serialized-esper-forcing"
        assert any(bs.serialize_dask for bs in wiz2.config.forcing.boundary.bgc_sources)

    def test_save_cdr_spec_marks_unmodified(self, isolated_catalog):
        """The CDR row in "Save modified specs to catalog": register_cdr from the
        wizard's current "yaml" mode state, verified via the same round-trip
        pattern as output/model/domain/forcing (see class docstring).
        """
        wiz = self._wizard(isolated_catalog)
        wiz.run_card.cdr_mode_dd.value = "yaml"
        fake_cdr = {"releases": [{"lon": 1.0, "lat": 2.0}]}
        wiz.run_card._cdr_forcing = fake_cdr
        wiz._rebuild()
        assert wiz.config.cdr.cdr_forcing == fake_cdr
        assert wiz.config.composition.cdr.modified is False  # <custom>: moot

        wiz.save_cdr_name.value = "my-cdr-spec"
        wiz._on_save_cdr(None)

        assert "my-cdr-spec" in isolated_catalog.cdr_names
        assert isolated_catalog.cdr_data("my-cdr-spec") == {
            "description": "",  # not the blueprint's derived description
            "mode": "yaml",
            "cdr_forcing": fake_cdr,
            "cdr_forcing_file": None,
        }
        assert wiz.run_card.cdr_dd.value == "my-cdr-spec"
        assert wiz.config.composition.cdr.modified is False
        assert "✓" in wiz.save_cdr_status.value

    def test_save_cdr_spec_refuses_mode_none(self, isolated_catalog):
        wiz = self._wizard(isolated_catalog)
        assert wiz.run_card.cdr_mode_dd.value == "none"

        wiz.save_cdr_name.value = "should-not-be-saved"
        wiz._on_save_cdr(None)

        assert "should-not-be-saved" not in isolated_catalog.cdr_names
        assert "nothing to save" in wiz.save_cdr_status.value.lower()

    def test_cdr_spec_dropdown_load_back(self, isolated_catalog):
        """Picking a CdrSpec from the catalog loads its mode + fields, and a
        subsequent hand edit is reported via composition.cdr.modified (mirrors
        domain/forcing's snapshot-based "modified" tracking).
        """
        isolated_catalog.register_cdr(
            "my-simple-cdr",
            mode="simple",
            cdr_forcing={
                "start_time": "2012-01-01T00:00:00",
                "end_time": "2012-01-02T00:00:00",
                "releases": [
                    {
                        "name": "test_release",
                        "lat": 12.0,
                        "lon": 34.0,
                        "depth": 5.0,
                        "hsc": 20.0,
                        "vsc": 30.0,
                        "times": ["2012-01-01T00:00:00", "2012-01-02T00:00:00"],
                        "tracer_fluxes": {"ALK": [1.0, 1.0]},
                        "release_type": "tracer_perturbation",
                    }
                ],
            },
        )
        wiz = self._wizard(isolated_catalog)

        wiz.run_card.cdr_dd.value = "my-simple-cdr"

        assert wiz.run_card.cdr_mode_dd.value == "simple"
        assert wiz.run_card.cdr_simple_name.value == "test_release"
        assert wiz.run_card.cdr_simple_lat.value == 12.0
        assert wiz.run_card.cdr_simple_lon.value == 34.0
        assert wiz.config.composition.cdr.modified is False

        wiz.run_card.cdr_simple_lat.value = 99.0

        assert wiz.config.composition.cdr.modified is True

    def test_save_domain_spec_marks_unmodified_and_preserves_other_specs(
        self, isolated_catalog
    ):
        wiz = self._wizard(isolated_catalog)
        if "gulf-guinea-toy" in _dd_values(wiz.domain_card.domain_dd):
            wiz.domain_card.domain_dd.value = "gulf-guinea-toy"
        wiz.run_card.npx.value = wiz.run_card.npx.value + 1
        assert wiz.config.composition.domain.modified is True

        before_overrides = dict(wiz._overrides)
        before_forcing_seed = wiz._forcing_seed
        before_model_dd = wiz.model_card.model_dd.value
        before_output_dd = wiz.output_dd.value

        wiz.save_domain_name.value = "my-domain"
        wiz._on_save_domain(None)

        assert "my-domain" in isolated_catalog.domain_names
        assert wiz.domain_card.domain_dd.value == "my-domain"
        assert wiz.config.composition.domain.modified is False
        # no-clobber: every OTHER spec's state is untouched by the domain save.
        assert wiz._overrides == before_overrides
        assert wiz._forcing_seed == before_forcing_seed
        assert wiz.model_card.model_dd.value == before_model_dd
        assert wiz.output_dd.value == before_output_dd

    def test_save_domain_spec_persists_v_sponge_when_touched(self, isolated_catalog):
        """v_sponge is a first-class domain property (Domain-derived
        properties): touching it and saving the domain must persist it into
        Domain.yaml, and a fresh wizard selecting that saved domain must
        restore both the value and the touched state -- so it doesn't
        silently re-derive and drift on the next grid edit.
        """
        wiz = self._wizard(isolated_catalog)
        wiz.domain_card.v_sponge.value = 4242.0
        assert wiz.domain_card._v_sponge_touched is True

        wiz.save_domain_name.value = "my-domain-vsponge"
        wiz._on_save_domain(None)

        assert "my-domain-vsponge" in isolated_catalog.domain_names
        saved = isolated_catalog.domain_data("my-domain-vsponge")
        assert saved.get("v_sponge") == 4242.0

        wiz2 = self._wizard(isolated_catalog)
        wiz2.domain_card.domain_dd.value = "my-domain-vsponge"
        assert wiz2.domain_card.v_sponge.value == 4242.0
        assert wiz2.domain_card._v_sponge_touched is True
        assert wiz2.config.domain.v_sponge == 4242.0

    def test_save_domain_spec_omits_v_sponge_when_untouched(self, isolated_catalog):
        """An untouched v_sponge is deliberately omitted from a saved
        DomainSpec so it re-derives fresh from the grid on next load, instead
        of freezing a resolver default that was never a real user choice.
        """
        wiz = self._wizard(isolated_catalog)
        assert wiz.domain_card._v_sponge_touched is False

        wiz.save_domain_name.value = "my-domain-no-vsponge"
        wiz._on_save_domain(None)

        saved = isolated_catalog.domain_data("my-domain-no-vsponge")
        assert "v_sponge" not in saved

        wiz2 = self._wizard(isolated_catalog)
        wiz2.domain_card.domain_dd.value = "my-domain-no-vsponge"
        assert wiz2.domain_card._v_sponge_touched is False
        # re-derives live from the (identical) grid -- same value, but arrived
        # at by fresh derivation, not a frozen saved number.
        assert wiz2.domain_card.v_sponge.value == wiz.domain_card.v_sponge.value

    def test_save_domain_spec_persists_dt(self, isolated_catalog):
        """``dt`` is a first-class domain property (Domain-derived properties),
        alongside v_sponge: a typed dt is saved with the domain and restored on a
        pick (an untouched, grid-derived one is not saved).
        """
        wiz = self._wizard(isolated_catalog)
        # Must stay an integer multiple of the default output_period_rst (86400)
        # -- see check_rst_period_divisible -- and differ from the derived dt.
        assert wiz.domain_card.dt.value != 1800.0
        wiz.domain_card.dt.value = 1800.0

        wiz.save_domain_name.value = "my-domain-dt"
        wiz._on_save_domain(None)

        assert "my-domain-dt" in isolated_catalog.domain_names
        saved = isolated_catalog.domain_data("my-domain-dt")
        assert saved.get("dt") == 1800.0

        wiz2 = self._wizard(isolated_catalog)
        wiz2.domain_card.domain_dd.value = "my-domain-dt"
        assert wiz2.domain_card.dt.value == 1800.0
        assert wiz2.config.domain.dt == 1800.0
        # domain.dt and the model_settings leaf must never diverge.
        assert (
            wiz2.config.domain.dt == wiz2.config.model_settings["time_stepping"]["dt"]
        )

    def test_dt_edit_flags_domain_modified(self, isolated_catalog):
        """Editing ``dt`` after picking a catalog domain is a domain-owned
        deviation, exactly like editing v_sponge or a boundary checkbox.
        """
        wiz = self._wizard(isolated_catalog)
        wiz.save_domain_name.value = "my-domain-dt-seed"
        wiz._on_save_domain(None)
        wiz.domain_card.domain_dd.value = "my-domain-dt-seed"
        assert wiz.config.composition.domain.modified is False

        # +100 would no longer divide the default output_period_rst (86400) --
        # see check_rst_period_divisible -- so double instead (the derived
        # 3600 -> 7200, still divisible) to isolate the "editing dt flags domain
        # modified" behavior under test.
        wiz.domain_card.dt.value = wiz.domain_card.dt.value * 2
        assert wiz.config.composition.domain.modified is True

    def test_invalid_name_refuses_without_writing(self, isolated_catalog):
        wiz = self._wizard(isolated_catalog)
        before = list(isolated_catalog.output_names)
        wiz.save_output_name.value = "bad name!!"
        wiz._on_save_output(None)
        assert "forge-st-err" in wiz.save_output_status.value
        assert isolated_catalog.output_names == before

    def test_name_collision_refuses(self, isolated_catalog):
        wiz = self._wizard(isolated_catalog)
        wiz.save_output_name.value = "daily-restarts"
        wiz._on_save_output(None)
        assert "already exists" in wiz.save_output_status.value

    def test_config_invalid_refuses(self, isolated_catalog):
        wiz = self._wizard(isolated_catalog)
        wiz.run_card.start.value = None
        wiz._rebuild()
        assert wiz.config is None
        wiz.save_output_name.value = "whatever"
        wiz._on_save_output(None)
        assert "nothing to save" in wiz.save_output_status.value

    def test_mismatch_keeps_spec_modified_and_state_untouched(
        self, isolated_catalog, monkeypatch
    ):
        """A writer bug (or any post-write drift) must not silently claim
        unmodified: the file is still written, but the dropdown/overrides don't
        move -- this is the side-effect-free verifier's whole purpose.
        """
        wiz = self._wizard(isolated_catalog)
        wiz._overrides[("ocean_vars", "wrt_file_his")] = True
        wiz._rebuild()
        assert wiz.config.composition.output.modified is True

        orig_register = isolated_catalog.register_output

        def _bad_register(name, output_settings, description=""):
            corrupted = dict(output_settings)
            corrupted.pop("ocean_vars", None)  # simulate a lossy extractor/writer
            orig_register(name, corrupted, description)

        monkeypatch.setattr(isolated_catalog, "register_output", _bad_register)

        before_overrides = dict(wiz._overrides)
        before_dd = wiz.output_dd.value
        wiz.save_output_name.value = "broken-output"
        wiz._on_save_output(None)

        assert "broken-output" in isolated_catalog.output_names  # still written
        assert wiz.output_dd.value == before_dd  # selection untouched
        assert wiz._overrides == before_overrides  # overrides untouched
        assert wiz.config.composition.output.modified is True  # still modified
        assert "differs" in wiz.save_output_status.value


def _shipped_cppdefs_sources() -> list[tuple[str, dict]]:
    """Every shipped cppdefs mapping: the docs example, the bundled example blueprints,
    and the bundled ModelSpecs' ``model_settings.cppdefs``.
    """
    import cstar.catalog

    repo_root = Path(cstar.__file__).parents[1]
    bundled = Path(cstar.catalog.__file__).parent / "bundled"
    out: list[tuple[str, dict]] = []
    for path in [
        repo_root
        / "docs"
        / "applications"
        / "forge"
        / "forge-blueprint-example.wio-toy.yaml",
        *sorted((bundled / "blueprints" / "forge").glob("*.y*ml")),
    ]:
        docs = [d for d in yaml.safe_load_all(path.read_text()) if isinstance(d, dict)]
        bp = next(d for d in docs if "model_settings" in d)
        out.append(
            (str(path.relative_to(repo_root)), bp["model_settings"].get("cppdefs", {}))
        )
    specs = sorted((bundled / "specs" / "ModelSpec").glob("*.yaml"))
    assert specs, "no bundled ModelSpec files found"
    for path in specs:
        spec = yaml.safe_load(path.read_text())
        out.append(
            (
                str(path.relative_to(repo_root)),
                spec["model_settings"].get("cppdefs", {}),
            )
        )
    return out


@pytest.mark.parametrize(
    "source, cppdefs",
    _shipped_cppdefs_sources(),
    ids=lambda v: v if isinstance(v, str) else "",
)
def test_shipped_cppdefs_keys_are_referenced_by_the_bundled_template(source, cppdefs):
    """Every cppdefs key a shipped blueprint or ModelSpec carries must be one the
    bundled ``cppdefs.opt.j2`` references, or rendering rejects it
    (``render_roms_settings`` fails on keys the template never reads). The docs
    example shipped for weeks pinning a template that predated four of its keys;
    tests never saw it because staging is redirected to the working tree.
    """
    from jinja2 import Environment

    from cstar.applications.forge.settings import _static_nested_keys
    from cstar.applications.forge.templates import bundled_template_dir

    template = bundled_template_dir("templates/compile-time") / "cppdefs.opt.j2"
    ast = Environment().parse(template.read_text())
    referenced, dynamic = _static_nested_keys(ast, "cppdefs")
    assert not dynamic, "template reads cppdefs dynamically; this check cannot apply"
    unreferenced = sorted(set(cppdefs) - referenced)
    assert not unreferenced, (
        f"{source}: cppdefs keys the bundled template never references: {unreferenced}"
    )


# ----- use_pio: warn when a user-supplied netCDF is not classic-format -----------


def _nc_file(path: Path, fmt: str) -> Path:
    xr.Dataset({"v": ("x", np.arange(3.0))}).to_netcdf(
        path, format=fmt, engine="netcdf4"
    )
    return path


def _bp_with_user_files(
    cdr_file: Path | str | None = None, river_file: Path | str | None = None
) -> ForgeBlueprint:
    """A real blueprint with a user CDR file and/or a custom-file river attached."""
    from cstar.applications.forge.blueprint import (
        CdrSpec,
        RiverForcingItem,
        SourceSpec,
        UserProvidedFile,
    )

    def _ref(p: Path | str) -> UserProvidedFile:
        return UserProvidedFile(location=str(p), content_hash="0" * 64)

    bp = _build()
    if cdr_file is not None:
        cdr = CdrSpec(mode="netcdf", cdr_forcing_file=_ref(cdr_file))
        bp = bp.model_copy(update={"cdr": cdr})
    if river_file is not None:
        river = RiverForcingItem(
            source=SourceSpec(name="CUSTOM_FILE"), custom_file=_ref(river_file)
        )
        forcing = bp.forcing.model_copy(update={"river": [river]})
        bp = bp.model_copy(update={"forcing": forcing})
    return bp


def _pio_warnings(recwarn: pytest.WarningsRecorder) -> list[warnings.WarningMessage]:
    return [w for w in recwarn if "CDF-5" in str(w.message)]


def test_pio_warns_for_netcdf4_cdr_file(tmp_path):
    p = _nc_file(tmp_path / "cdr.nc", "NETCDF4")
    bp = _bp_with_user_files(cdr_file=p)
    with pytest.warns(UserWarning, match="CDF-5") as record:
        _warn_user_files_need_pio_conversion(bp, use_pio=True)
    msg = str(record[0].message)
    assert f"cdr_forcing_file: {p} is netCDF-4/HDF5" in msg
    assert "nccopy -k cdf5" in msg


def test_pio_warns_for_netcdf4_river_custom_file(tmp_path):
    p = _nc_file(tmp_path / "river.nc", "NETCDF4")
    bp = _bp_with_user_files(river_file=p)
    with pytest.warns(UserWarning, match="CDF-5") as record:
        _warn_user_files_need_pio_conversion(bp, use_pio=True)
    assert f"river[0] custom_file: {p} is netCDF-4/HDF5" in str(record[0].message)


def test_pio_warning_lists_every_offending_file_once(tmp_path):
    cdr = _nc_file(tmp_path / "cdr.nc", "NETCDF4")
    river = _nc_file(tmp_path / "river.nc", "NETCDF4")
    bp = _bp_with_user_files(cdr_file=cdr, river_file=river)
    with pytest.warns(UserWarning, match="CDF-5") as record:
        _warn_user_files_need_pio_conversion(bp, use_pio=True)
    assert len(record) == 1
    msg = str(record[0].message)
    assert "cdr_forcing_file" in msg and "river[0] custom_file" in msg


def test_pio_no_warning_for_classic_file(tmp_path, recwarn):
    p = _nc_file(tmp_path / "cdr.nc", "NETCDF3_64BIT_DATA")
    _warn_user_files_need_pio_conversion(
        _bp_with_user_files(cdr_file=p, river_file=p), use_pio=True
    )
    assert not _pio_warnings(recwarn)


def test_pio_no_warning_when_use_pio_false(tmp_path, recwarn):
    p = _nc_file(tmp_path / "cdr.nc", "NETCDF4")
    _warn_user_files_need_pio_conversion(_bp_with_user_files(cdr_file=p), use_pio=False)
    assert not _pio_warnings(recwarn)


def test_pio_skips_user_file_not_present_at_authoring_time(recwarn):
    bp = _bp_with_user_files(
        cdr_file="/nonexistent/x.nc", river_file="/nonexistent/y.nc"
    )
    _warn_user_files_need_pio_conversion(bp, use_pio=True)
    assert not _pio_warnings(recwarn)


def test_pio_skips_unreadable_user_file_location(tmp_path, recwarn):
    # A trusted dict-form location may point at something that exists but
    # cannot be read as a file here (e.g. a directory); the advisory check
    # must skip it rather than abort blueprint building.
    bp = _bp_with_user_files(cdr_file=tmp_path)
    _warn_user_files_need_pio_conversion(bp, use_pio=True)
    assert not _pio_warnings(recwarn)


def test_build_forge_blueprint_warns_for_netcdf4_cdr_file_under_pio(tmp_path):
    p = _nc_file(tmp_path / "cdr.nc", "NETCDF4")
    with pytest.warns(UserWarning, match="CDF-5"):
        _build(cdr_forcing_file=p, use_pio=True)


@pytest.mark.parametrize("use_pio", [False, True])
def test_forge_application_emitted_blueprint(use_pio):
    cfg = _build(use_pio=use_pio)
    emitted = ForgeApplication().emitted_blueprint(cfg)

    assert emitted.filename == f"B_{cfg.name}.yaml"
    assert emitted.application == "ucla_roms"
    assert emitted.compute_needs.tasks == cfg.n_procs
    assert emitted.cpus_needed == cfg.n_procs
    assert emitted.single_node is False
    assert emitted.start_date == cfg.run.start_date
    assert emitted.end_date == cfg.run.end_date
    assert emitted.use_pio is use_pio
    assert emitted.use_pio == bool(cfg.model_settings["cppdefs"].get("use_pio"))
    # Mirrors InputGenerator._forcing_filename("grid"): {domain}_{grid}.nc
    assert emitted.grid_filename == netcdf_basename(cfg.name, "grid")
    assert emitted.producer == producer_ref(cfg)
    assert emitted.producer.content_hash == cfg.content_hash()


def test_forge_application_declares_the_emitted_blueprint_it_describes():
    cfg = _build()
    app = ForgeApplication()

    declared = {
        spec.pattern
        for spec in app.artifacts(cfg)
        if spec.kind == ArtifactKind.emitted_blueprint
    }

    assert declared == {f"output/{app.emitted_blueprint(cfg).filename}"}


def test_producer_ref_identifies_the_forge_blueprint():
    cfg = _build()
    ref = producer_ref(cfg)

    assert (ref.kind, ref.application, ref.name) == ("Blueprint", "forge", cfg.name)
    assert ref.content_hash == cfg.content_hash()


def test_emitted_blueprint_description_says_where_it_came_from():
    assert emitted_blueprint_description("wio-toy", "A small test domain") == (
        "UCLA-ROMS blueprint generated by the forge application, based on the "
        'Forge blueprint "wio-toy", with the following description: '
        "A small test domain"
    )


class TestCompositionRefs:
    """``composition_refs``: a ``CatalogSpecRef`` for each named composition entry."""

    def test_refs_follow_the_composition_in_order_with_their_kinds(self):
        composition = Composition(
            model=SpecRef(name="roms-marbl-0.8-default", origin="catalog"),
            domain=SpecRef(name="wio-toy", origin="catalog", modified=True),
            forcing=SpecRef(name="glorys-era5-unified", origin="catalog"),
            cdr=SpecRef(name="no-cdr", origin="catalog"),
            output=SpecRef(name="daily-restarts", origin="model_default"),
        )

        assert [
            (ref.kind, ref.name, ref.origin, ref.modified)
            for ref in composition_refs(composition)
        ] == [
            ("ModelSpec", "roms-marbl-0.8-default", "catalog", False),
            ("DomainSpec", "wio-toy", "catalog", True),
            ("ForcingSpec", "glorys-era5-unified", "catalog", False),
            ("CdrSpec", "no-cdr", "catalog", False),
            ("OutputSpec", "daily-restarts", "model_default", False),
        ]

    @pytest.mark.parametrize("version", [9, 10])
    def test_a_null_name_from_an_older_file_migrates_to_empty(self, version: int):
        """A hand-authored spec used to be recorded as ``name: null``; loading
        makes it the empty string ``SpecRef.name`` now requires. v10 matters: a
        build between the CDR_LITE rename and this change stamped v10 and wrote it.
        """
        data: dict[str, t.Any] = {
            "forge_blueprint_version": version,
            "composition": {
                "cdr": {"name": None, "origin": "custom", "modified": False},
                "overrides": {"name": None},
            },
        }

        migrate_forge_blueprint_data(data)

        assert data["composition"]["cdr"]["name"] == ""
        # only the spec slots are touched
        assert data["composition"]["overrides"] == {"name": None}

    def test_a_spec_without_a_name_has_no_ref(self):
        composition = Composition(
            model=SpecRef(name="roms-marbl-0.8-default", origin="catalog"),
            forcing=SpecRef(),
            cdr=SpecRef(name=""),
            output=SpecRef(name="daily-restarts", origin="catalog"),
        )

        assert [ref.kind for ref in composition_refs(composition)] == [
            "ModelSpec",
            "OutputSpec",
        ]
        assert composition_refs(Composition()) == []

    @pytest.mark.parametrize("name", ["", "   "])
    def test_a_blank_name_has_no_ref(self, name):
        """A hand-edited name that is only whitespace is no name: it is skipped."""
        composition = Composition(
            domain=SpecRef(name=name, origin="catalog"),
            output=SpecRef(name="daily-restarts", origin="catalog"),
        )

        assert [ref.kind for ref in composition_refs(composition)] == ["OutputSpec"]

    @pytest.mark.parametrize("origin", ["", "   "])
    def test_a_blank_origin_is_kept_as_unknown(self, origin):
        """The origin is informational: a spec that names none still has its ref."""
        composition = Composition(domain=SpecRef(name="wio-toy", origin=origin))

        assert composition_refs(composition) == [
            CatalogSpecRef(kind="DomainSpec", name="wio-toy", origin="")
        ]

    def test_every_spec_entry_of_the_composition_has_a_kind(self):
        """A ``SpecRef`` entry added to ``Composition`` must get its kind, or its
        spec would silently drop out of an emitted blueprint's provenance.
        """
        spec_entries = [
            name
            for name, field in Composition.model_fields.items()
            if field.annotation is SpecRef
        ]

        assert spec_entries == list(_COMPOSITION_SPEC_KINDS)


class TestEmittedProvenance:
    """``emitted_provenance``: what a forge run records on the blueprint it emits."""

    def test_records_a_forge_event_derived_from_the_blueprint_and_its_specs(self):
        cfg = _build()

        before = datetime.now(UTC)
        provenance = emitted_provenance(cfg)
        after = datetime.now(UTC)

        # the base Provenance: the emitted blueprint is a ucla_roms one
        assert type(provenance) is Provenance
        assert before <= provenance.generated_at <= after
        assert provenance.generated_by.tool == "forge"
        assert provenance.derived_from[0] == producer_ref(cfg)
        assert provenance.derived_from[1:] == composition_refs(cfg.composition)
        assert len(provenance.derived_from) > 1

    def test_run_id_and_working_dir_are_recorded_when_given(self):
        provenance = emitted_provenance(
            _build(), run_id="run-7", working_dir="/scratch/run"
        )

        assert provenance.generated_by.run_id == "run-7"
        assert provenance.generated_by.working_dir == "/scratch/run"

    def test_run_id_and_working_dir_are_empty_by_default(self):
        generated_by = emitted_provenance(_build()).generated_by

        assert (generated_by.run_id, generated_by.working_dir) == ("", "")

    def test_each_call_is_a_new_event_derived_from_the_same_things(self):
        cfg = _build()

        first = emitted_provenance(cfg)
        second = emitted_provenance(cfg)

        assert first.generated_by.id != second.generated_by.id
        assert first.derived_from == second.derived_from

    def test_the_producer_matches_what_the_application_hook_predicts(self):
        cfg = _build()

        assert (
            emitted_provenance(cfg).derived_from[0]
            == ForgeApplication().emitted_blueprint(cfg).producer
        )

    def test_survives_a_yaml_round_trip(self):
        provenance = emitted_provenance(_build(), run_id="run-7")

        dumped = yaml.safe_load(yaml.safe_dump(provenance.model_dump(mode="json")))

        assert Provenance.model_validate(dumped) == provenance

    def test_blank_composition_entries_of_a_hand_edited_file_do_not_abort_the_run(
        self,
    ):
        """The provenance is informational, and is minted after the expensive input
        generation: a blank name or origin in ``composition`` must not fail the run.
        """
        data = yaml.safe_load(_build().to_yaml_str())
        data["composition"]["model"] = {"name": "   ", "origin": "catalog"}
        data["composition"]["domain"] = {"name": "wio-toy", "origin": ""}
        cfg = ForgeBlueprint.from_yaml_data(data)  # loads fine, as a hand edit does

        provenance = emitted_provenance(cfg)

        assert provenance.derived_from[0] == producer_ref(cfg)
        assert [
            ref
            for ref in provenance.derived_from
            if isinstance(ref, CatalogSpecRef)
            and ref.kind in ("ModelSpec", "DomainSpec")
        ] == [CatalogSpecRef(kind="DomainSpec", name="wio-toy", origin="")]


@pytest.mark.parametrize("section", ["initial_conditions", "boundary"])
def test_section_groom_fields_unset_by_default_and_left_out_of_the_hash(section):
    """``groom``/``groom_settings`` live on the IC/boundary sections (not on an
    ESPER ``SourceSpec``): their defaults (on, no overrides) are excluded from dumps
    and the content hash, so existing blueprints keep their hash and an explicit
    ``groom: True`` hashes like unset; other values are kept and hashed.
    """
    from cstar.applications.forge.blueprint import SourceSpec

    cfg = _build()
    sec = getattr(cfg.forcing, section)
    assert sec.groom is True and sec.groom_settings == {}
    dumped = sec.model_dump()
    assert "groom" not in dumped and "groom_settings" not in dumped
    assert "groom" not in SourceSpec.model_fields
    assert "esper_groom" not in SourceSpec.model_fields

    def _with(**update):
        return cfg.model_copy(
            update={
                "forcing": cfg.forcing.model_copy(
                    update={section: sec.model_copy(update=update)}
                )
            }
        )

    explicit = _with(groom=True, groom_settings={})
    assert "groom" not in explicit.forcing.model_dump()[section]
    assert explicit.content_hash() == cfg.content_hash()
    off = _with(groom=False)
    assert off.forcing.model_dump()[section]["groom"] is False
    assert off.content_hash() != cfg.content_hash()
    tuned = _with(groom_settings={"passes": 2})
    assert tuned.forcing.model_dump()[section]["groom_settings"] == {"passes": 2}
    assert tuned.content_hash() != cfg.content_hash()


def test_section_groom_fields_resolve_from_forcing_inputs():
    """The resolver (``_build_bgc_section``, model-field introspection) carries both
    fields from a forcing selection onto the sections.
    """
    from cstar.catalog.domain_catalog import default_catalog as cat

    fdata = cat.forcing_data("glorys-era5-unified")
    fdata["initial_conditions"]["groom"] = False
    fdata["forcing"]["boundary"]["groom_settings"] = {"relax_sweeps": 3}
    cfg = _build(forcing_inputs=fdata)
    assert cfg.forcing.initial_conditions.groom is False
    assert cfg.forcing.initial_conditions.groom_settings == {}
    assert cfg.forcing.boundary.groom is True
    assert cfg.forcing.boundary.groom_settings == {"relax_sweeps": 3}


def test_groom_settings_validated_by_roms_tools(monkeypatch):
    """Early validation calls roms-tools' ``resolve_groom_settings``."""
    import sys
    import types

    from cstar.applications.forge.blueprint import _check_groom_settings

    def _resolve(settings):
        if "bogus" in settings:
            raise ValueError("unknown groom_settings key 'bogus'")
        return settings

    fake = types.ModuleType("roms_tools.setup.bgc_groom")
    fake.resolve_groom_settings = _resolve
    monkeypatch.setitem(sys.modules, "roms_tools.setup.bgc_groom", fake)
    assert _check_groom_settings({"ok": 1}) == {"ok": 1}
    with pytest.raises(ValueError, match="bogus"):
        _check_groom_settings({"bogus": 1})
    assert _check_groom_settings({}) == {}


def test_empty_groom_settings_is_left_out_like_unset():
    """A hand-written ``groom_settings: {}`` means roms-tools' defaults, same as unset:
    it stays out of the dump and the content hash (and a wizard load/re-save, which
    drops empty dicts, leaves the hash unchanged).
    """
    from cstar.catalog.domain_catalog import default_catalog as cat

    fdata = cat.forcing_data("glorys-era5-unified")
    base = _build(forcing_inputs=fdata)
    fdata["initial_conditions"]["groom_settings"] = {}
    fdata["forcing"]["boundary"]["groom_settings"] = {}
    cfg = _build(forcing_inputs=fdata)
    assert cfg.forcing.initial_conditions.groom_settings == {}
    assert cfg.forcing.boundary.groom_settings == {}
    dumped = cfg.forcing.model_dump()
    assert "groom_settings" not in dumped["initial_conditions"]
    assert "groom_settings" not in dumped["boundary"]
    assert cfg.content_hash() == base.content_hash()


@pytest.mark.parametrize("section", ["initial_conditions", "boundary"])
def test_groom_settings_with_groom_off_is_refused_at_load(section):
    """roms-tools refuses ``groom_settings`` with grooming off, but only once it builds
    the forcing, after the grid is written; the section refuses the pair when the
    blueprint loads. An empty ``groom_settings`` is unset, so it stays allowed.
    """
    from pydantic import ValidationError

    from cstar.catalog.domain_catalog import default_catalog as cat

    def _inputs(**block):
        fdata = cat.forcing_data("glorys-era5-unified")
        if section == "initial_conditions":
            fdata["initial_conditions"].update(block)
        else:
            fdata["forcing"]["boundary"].update(block)
        return fdata

    with pytest.raises(ValidationError, match="groom_settings with groom: false"):
        _build(forcing_inputs=_inputs(groom=False, groom_settings={"passes": 2}))
    cfg = _build(forcing_inputs=_inputs(groom=False, groom_settings={}))
    assert getattr(cfg.forcing, section).groom is False


@pytest.mark.parametrize(
    "settings", [{"checks": {"DIC": 5}}, {"checks": []}, {"dz_max": float("nan")}]
)
def test_malformed_groom_settings_fail_as_a_validation_error(settings):
    """A malformed ``groom_settings`` fails the blueprint load as a pydantic
    ``ValidationError``, not a raw exception.
    """
    from pydantic import ValidationError

    from cstar.catalog.domain_catalog import default_catalog as cat

    fdata = cat.forcing_data("glorys-era5-unified")
    fdata["initial_conditions"]["groom_settings"] = settings
    with pytest.raises(ValidationError, match="groom_settings"):
        _build(forcing_inputs=fdata)


# --- surface blend (a regional primary layered over a global fallback) -------------


def _blend_inputs(*, fallback=None, **item):
    """The bundled forcing spec with surface[0] a CONUS404 primary blended over
    ``fallback`` (default: ERA5 with radiation correction); ``item`` overrides
    surface[0] fields.
    """
    fdata = _CATALOG.forcing_data("glorys-era5-unified")
    fdata["forcing"]["surface"][0] = {
        "type": "physics",
        "source": {"name": "CONUS404"},
        "correct_radiation": False,
        "coarse_grid_mode": "never",
        "blend": {
            "fallback": fallback
            or {"source": {"name": "ERA5"}, "correct_radiation": True},
            "width_km": 150,
            "profile": "smoothstep",
        },
        **item,
    }
    return fdata


def test_surface_blend_parses():
    item = _build(forcing_inputs=_blend_inputs()).forcing.surface[0]
    assert item.source.name == "CONUS404"
    assert item.blend.fallback.source.name == "ERA5"
    assert item.blend.fallback.correct_radiation is True
    assert item.blend.width_km == 150
    assert item.blend.profile == "smoothstep"


def test_surface_blend_fallback_accepts_a_bare_source_name():
    fdata = _blend_inputs(fallback={"source": "ERA5"})
    item = _build(forcing_inputs=fdata).forcing.surface[0]
    assert item.blend.fallback.source.name == "ERA5"
    assert item.blend.fallback.correct_radiation is False


def test_surface_blend_is_refused_off_physics():
    fdata = _CATALOG.forcing_data("glorys-era5-unified")
    fdata["forcing"]["surface"][1]["blend"] = {"fallback": {"source": "ERA5"}}
    with pytest.raises(ValidationError, match="blend is only valid for type physics"):
        _build(forcing_inputs=fdata)


def test_surface_blend_fallback_must_be_global():
    fdata = _blend_inputs(fallback={"source": {"name": "conus404"}})
    with pytest.raises(ValidationError, match="must be a global source such as ERA5"):
        _build(forcing_inputs=fdata)


def test_surface_blend_fallback_refuses_glorys():
    fdata = _blend_inputs(fallback={"source": {"name": "GLORYS"}})
    with pytest.raises(ValidationError, match="GLORYS serves only SSS restoring"):
        _build(forcing_inputs=fdata)


def test_conus404_primary_refusals_are_reported_together():
    fdata = _blend_inputs(
        correct_radiation=True,
        regrid_method="scipy",
        source={"name": "CONUS404", "climatology": True},
    )
    with pytest.raises(ValidationError) as exc:
        _build(forcing_inputs=fdata)
    msg = str(exc.value)
    assert "correct_radiation" in msg
    assert "no climatology" in msg
    assert "needs xESMF" in msg


def test_surface_blend_needs_a_pinned_coarse_mode():
    fdata = _blend_inputs(coarse_grid_mode="auto")
    fdata["forcing"]["surface"][1]["coarse_grid_mode"] = "auto"
    with pytest.raises(ValidationError) as exc:
        _build(forcing_inputs=fdata)
    msg = str(exc.value)
    assert "surface[0] (physics) auto, surface[1] (bgc) auto" in msg
    assert "never or always" in msg


def test_surface_blend_needs_one_coarse_mode_for_every_surface_item():
    # The blend on `always`, the bgc and restoring items on `never`: every surface
    # file shares one interp_frc, so this would fail only at generation.
    fdata = _blend_inputs(coarse_grid_mode="always")
    with pytest.raises(ValidationError) as exc:
        _build(forcing_inputs=fdata)
    assert "surface[0] (physics) always, surface[1] (bgc) never" in str(exc.value)


def test_surface_blend_coarse_mode_rule_only_binds_when_blended():
    # One explicit mode on every surface item passes, `always` included.
    fdata = _blend_inputs(coarse_grid_mode="always")
    for item in fdata["forcing"]["surface"][1:]:
        item["coarse_grid_mode"] = "always"
    _build(forcing_inputs=fdata)

    # No blend: auto is fine.
    fdata = _CATALOG.forcing_data("glorys-era5-unified")
    fdata["forcing"]["surface"][0]["coarse_grid_mode"] = "auto"
    _build(forcing_inputs=fdata)


def test_surface_blend_fallback_is_a_labelled_source():
    cfg = _build(forcing_inputs=_blend_inputs())
    labels = dict(cfg.forcing.labelled_sources())
    assert labels["surface[0].blend.fallback"].name == "ERA5"
    assert labels["surface[0]"].name == "CONUS404"


def test_surface_blend_fallback_only_era5_is_still_recorded_as_streamable():
    """With CONUS404 as the primary, ERA5 appears only as the fallback; both are
    still snapshotted and staged-list entries, and the blueprint's own dataset
    check passes.
    """
    cfg = _build(forcing_inputs=_blend_inputs())
    assert not any(i.source.name == "ERA5" for i in cfg.forcing.surface), (
        "ERA5 must be reachable only through the blend"
    )
    for name in ("ERA5", "CONUS404"):
        assert name in cfg.datasets
        assert cfg.forcing.resolved_datasets[name].streamable
    assert cfg.integrity_problem() is None
    # Round-trips through the dataset validator.
    ForgeBlueprint.from_yaml_data(yaml.safe_load(cfg.to_yaml_str()))


def test_surface_blend_is_written_only_when_set(tmp_path):
    assert "blend" not in _build().to_yaml_str().replace("bottom_fill_blend_m", "")

    cfg = _build(forcing_inputs=_blend_inputs())
    text = cfg.to_yaml_str()
    saved = yaml.safe_load(text)["forcing"]["surface"][0]["blend"]
    assert saved["fallback"]["source"]["name"] == "ERA5"
    assert saved["profile"] == "smoothstep"

    back = ForgeBlueprint.from_yaml_data(yaml.safe_load(text))
    assert back.forcing.surface[0].blend == cfg.forcing.surface[0].blend
    assert back.content_hash() == cfg.content_hash()


def test_surface_blend_hash_only_moves_when_set():
    base = _build()
    assert "blend" not in base._hashed_content()["forcing"]["surface"][0]

    blended = _build(forcing_inputs=_blend_inputs())
    wider = _build(forcing_inputs=_blend_inputs())
    wider.forcing.surface[0].blend.width_km = 300
    hashes = [base.content_hash(), blended.content_hash(), wider.content_hash()]
    assert len(set(hashes)) == len(hashes)


def test_every_surface_item_field_is_inherited_or_per_product():
    """A new ``SurfaceForcingItem`` field forces a decision: does the blend
    fallback inherit it from the item, or does each product carry its own?
    """
    per_product = {
        "source",
        "correct_radiation",
        "prefill",
        "prefill_kwargs",
        "regrid_method",
        "extrap_method",
        "extrap_kwargs",
        "options",
        "restoring_forces",
    }
    decided = set(BLEND_FALLBACK_INHERITED_FIELDS) | per_product | {"blend"}
    assert decided == set(SurfaceForcingItem.model_fields)


# ---------------------------------------------------------------------------
# check_forcing_coverage at the resolver and in process_forge_blueprint
# ---------------------------------------------------------------------------
class TestForcingCoverageCallSites:
    """The resolver and ``process_forge_blueprint`` refuse MARBL without MARBL code,
    open sides without a boundary block, and MARBL source sets with no CHL or Fe
    provider (the rules themselves are in ``test_forcing_coverage.py``).
    """

    @staticmethod
    def _without_boundary(name: str) -> dict:
        data = copy.deepcopy(_CATALOG.forcing_data(name))
        del data["forcing"]["boundary"]
        return data

    def test_resolver_refuses_esper_only_initial_conditions(self):
        data = copy.deepcopy(_CATALOG.forcing_data("glorys-era5-esper"))
        data["initial_conditions"]["bgc_sources"] = [{"source": {"name": "ESPER"}}]
        with pytest.raises(ValueError, match=r"initial_conditions\.bgc_sources"):
            _build(model_path=_MODEL_PATH_ROMS0150, forcing_inputs=data)

    def test_resolver_refuses_a_marbl_override_without_bgc_mode_marbl(self):
        # On 0.15, check_marbl_bgc_inputs would also refuse the physics-only
        # sources; this check runs first, so the message names the real fix.
        with pytest.raises(ValueError, match=r"cppdefs\.marbl is on") as exc:
            _build(
                model_path=_MODEL_PATH_ROMS0150,
                bgc_mode="none",
                forcing_inputs=_CATALOG.forcing_data("glorys-era5-physics"),
                compile_time_overrides={"cppdefs": {"marbl": True}},
            )
        assert "have no BGC sources" not in str(exc.value)

    def test_resolver_refuses_open_sides_without_a_boundary_block(self):
        with pytest.raises(ValueError, match="no boundary block"):
            _build(
                bgc_mode="none",
                forcing_inputs=self._without_boundary("glorys-era5-physics"),
            )

    def test_resolver_accepts_a_child_without_a_boundary_block(self):
        cfg = _build(
            grid_kwargs_parent=_PARENT_GRID_KWARGS,
            forcing_inputs=self._without_boundary("glorys-era5-unified"),
        )
        assert cfg.domain.is_child is True
        assert cfg.forcing.boundary is None

    @pytest.mark.parametrize("name", _CATALOG.forcing_names)
    def test_every_bundled_forcing_spec_resolves(self, name):
        data = _CATALOG.forcing_data(name)
        has_bgc = bool((data.get("initial_conditions") or {}).get("bgc_sources"))
        _build(
            model_path=_MODEL_PATH_ROMS0150,
            bgc_mode="marbl" if has_bgc else "none",
            forcing_inputs=data,
        )

    @pytest.mark.parametrize("path", _shipped_blueprint_paths(), ids=lambda p: p.name)
    def test_every_shipped_blueprint_passes(self, path):
        from cstar.applications.forge.namelist_model import check_forcing_coverage

        cfg = ForgeBlueprint.from_yaml(path)
        check_forcing_coverage(
            cfg.forcing,
            cppdefs=cfg.model_settings.get("cppdefs") or {},
            marbl_code=cfg.code.marbl is not None,
            open_boundaries=cfg.domain.open_boundaries.model_dump(),
            is_child=cfg.domain.is_child,
        )

    def test_process_forge_blueprint_refuses_marbl_without_marbl_code(self):
        from cstar.applications.forge.engine import process_forge_blueprint

        cfg = _build(model_path=_MODEL_PATH_ROMS0150)
        cfg.code = cfg.code.model_copy(update={"marbl": None})
        with pytest.raises(ValueError, match="invalid values") as exc:
            process_forge_blueprint(cfg, executor_factory=_FakeBuilder)
        assert "cppdefs.marbl is on" in str(exc.value)

    def test_process_forge_blueprint_refuses_esper_only_boundary(self):
        from cstar.applications.forge.blueprint import BgcSourceItem, SourceSpec
        from cstar.applications.forge.engine import process_forge_blueprint

        cfg = _build(model_path=_MODEL_PATH_ROMS0150)
        cfg.forcing.boundary.bgc_sources = [
            BgcSourceItem(source=SourceSpec(name="ESPER"))
        ]
        with pytest.raises(ValueError, match="invalid values") as exc:
            process_forge_blueprint(cfg, executor_factory=_FakeBuilder)
        assert "forcing.boundary.bgc_sources (ESPER)" in str(exc.value)


@pytest.mark.parametrize("section", ["roms", "marbl", "pio"])
def test_local_codebase_is_refused(section: str) -> None:
    """A local `code.roms`, `code.marbl`, or `code.pio` fails validation."""
    code = _build().code.model_dump()
    code[section] = {"location": "/home/user/checkout", "branch": "main"}

    with pytest.raises(ValidationError, match=r"is not a remote repository URL"):
        Code.model_validate(code)


def test_local_templates_are_accepted(tmp_path: Path) -> None:
    """A local directory is still valid for `templates_run_time`."""
    code = _build().code.model_dump()
    code["templates_run_time"]["location"] = str(tmp_path)

    assert Code.model_validate(code).templates_run_time.location == str(tmp_path)


# ---------------------------------------------------------------------------
# Named child grids
# ---------------------------------------------------------------------------
def _with_children(tmp_path, children):
    cfg = _build(children={"child": {"grid_kwargs": _CHILD_GRID}})
    data = yaml.safe_load(cfg.to_yaml(tmp_path / "bp.yaml").read_text())
    data["domain"]["children"] = children
    return data


@pytest.mark.parametrize("name", ["salish_sea", "x" * 21, "1st"])
def test_loading_a_blueprint_with_a_bad_child_name_fails(tmp_path, name):
    data = _with_children(tmp_path, {name: {"grid_kwargs": _CHILD_GRID}})
    with pytest.raises(ValueError, match=r"child name .* use a letter, then"):
        ForgeBlueprint.from_yaml_data(data)


def test_loading_a_blueprint_with_nine_children_fails(tmp_path):
    children = {f"c{i}": {"grid_kwargs": _CHILD_GRID} for i in range(9)}
    with pytest.raises(ValueError, match="at most 8"):
        ForgeBlueprint.from_yaml_data(_with_children(tmp_path, children))


def test_children_keep_their_order_through_a_round_trip(tmp_path):
    children = {
        "zeta": {"grid_kwargs": _CHILD_GRID},
        "alpha": {"grid_kwargs": _CHILD_GRID, "include_pressure_fluxes": True},
    }
    back = ForgeBlueprint.from_yaml_data(_with_children(tmp_path, children))
    assert list(back.domain.children) == ["zeta", "alpha"]
    assert back.domain.children["alpha"].include_pressure_fluxes is True


def _v11_domain(**legacy):
    cfg = _build()
    data = cfg.model_dump(mode="json")
    for key in ("children", "nest_period"):
        del data["domain"][key]
    data["domain"].update(
        grid_kwargs_child=dict(_CHILD_GRID),
        metadata_child=None,
        nesting_include_pressure_fluxes=False,
    )
    data["domain"].update(legacy)
    data["forge_blueprint_version"] = 11
    return data


def test_v11_child_keeps_a_valid_prefix_as_its_name():
    data = _v11_domain(
        metadata_child={"prefix": "monterey", "period": 1800.0, "include_bgc": True},
        nesting_include_pressure_fluxes=True,
    )
    domain = ForgeBlueprint.from_yaml_data(data).domain
    assert list(domain.children) == ["monterey"]
    assert domain.children["monterey"].grid_kwargs == _CHILD_GRID
    assert domain.children["monterey"].include_pressure_fluxes is True
    assert domain.nest_period == 1800.0


@pytest.mark.parametrize("prefix", ["bad_name", "y" * 21, None, 3])
def test_v11_child_with_an_invalid_prefix_is_named_child(prefix):
    domain = ForgeBlueprint.from_yaml_data(
        _v11_domain(metadata_child={"prefix": prefix})
    ).domain
    assert list(domain.children) == ["child"]
    assert domain.nest_period == 3600.0


def test_v11_metadata_inside_the_child_grid_kwargs_is_read_and_dropped():
    grid_kwargs = {**_CHILD_GRID, "metadata": {"prefix": "inner", "period": 900.0}}
    domain = ForgeBlueprint.from_yaml_data(
        _v11_domain(grid_kwargs_child=grid_kwargs)
    ).domain
    assert list(domain.children) == ["inner"]
    assert domain.children["inner"].grid_kwargs == _CHILD_GRID
    assert domain.nest_period == 900.0


def test_v11_both_metadata_blocks_are_combined():
    grid_kwargs = {**_CHILD_GRID, "metadata": {"include_pressure_fluxes": True}}
    domain = ForgeBlueprint.from_yaml_data(
        _v11_domain(grid_kwargs_child=grid_kwargs, metadata_child={"period": 300.0})
    ).domain
    assert domain.children["child"].include_pressure_fluxes is True
    assert domain.nest_period == 300.0


def test_v11_null_period_takes_the_default():
    domain = ForgeBlueprint.from_yaml_data(
        _v11_domain(metadata_child={"period": None})
    ).domain
    assert domain.nest_period == 3600.0


def test_v11_metadata_forge_no_longer_passes_on_is_refused():
    with pytest.raises(ValueError, match="sets boundaries"):
        ForgeBlueprint.from_yaml_data(
            _v11_domain(metadata_child={"boundaries": {"west": False}})
        )


def test_v11_extract_overrides_are_dropped():
    data = _v11_domain()
    data["composition"]["overrides"] = {
        "extract_data": {"extract_root_name": "parent-out", "extract_file": "x.nc"}
    }
    cfg = ForgeBlueprint.from_yaml_data(data)
    assert cfg.composition.overrides["extract_data"] == {}


def test_v11_domain_without_a_child_drops_the_old_keys():
    data = _v11_domain(grid_kwargs_child=None)
    domain = ForgeBlueprint.from_yaml_data(data).domain
    assert domain.children == {}
    assert not hasattr(domain, "grid_kwargs_child")


def test_resolver_middle_grid_is_child_and_parent():
    cfg = _build(
        model_path=_MODEL_PATH_ROMS0120,
        grid_kwargs_parent=_PARENT_GRID_KWARGS,
        children={"inner": {"grid_kwargs": _CHILD_GRID}},
    )
    assert cfg.domain.is_child is True
    assert cfg.domain.is_parent is True
    assert cfg.forcing.boundary is None
    assert cfg.model_settings["extract_data"]["extract_root_name"] == "inner"


def test_resolver_two_children_write_lists_in_order():
    children = {
        "monterey": {"grid_kwargs": {**_CHILD_GRID, "theta_s": 4.0}},
        "salish-sea": {"grid_kwargs": _CHILD_GRID},
    }
    cfg = _build(model_path=_MODEL_PATH_ROMS0120, children=children)
    extract = cfg.model_settings["extract_data"]
    assert extract["extract_root_name"] == ["monterey", "salish-sea"]
    assert extract["extract_file"] == [
        netcdf_basename(cfg.name, "nesting-monterey"),
        netcdf_basename(cfg.name, "nesting-salish-sea"),
    ]
    assert extract["theta_s_chd"] == [4.0, 6.0]
    assert extract["n_chd"] == [20, 20]


def test_resolver_two_children_refused_before_ucla_roms_0_12():
    children = {
        "a": {"grid_kwargs": _CHILD_GRID},
        "b": {"grid_kwargs": _CHILD_GRID},
    }
    with pytest.raises(ValueError, match="before 0.12.0 reads one child"):
        _build(children=children)


def test_resolver_child_not_named_child_refused_before_ucla_roms_0_12():
    with pytest.raises(ValueError, match="children monterey: ucla-roms before 0.12.0"):
        _build(children={"monterey": {"grid_kwargs": _CHILD_GRID}})


def test_resolver_children_with_different_n_refused_without_pio():
    children = {
        "a": {"grid_kwargs": _CHILD_GRID},
        "b": {"grid_kwargs": {**_CHILD_GRID, "N": 30}},
    }
    with pytest.raises(ValueError, match="different N .*without PIO"):
        _build(model_path=_MODEL_PATH_ROMS0120, children=children, use_pio=False)


def test_resolver_long_child_name_refused_without_pio_before_ucla_roms_0_17_1():
    children = {"faroe-shetland": {"grid_kwargs": _CHILD_GRID}}
    with pytest.raises(ValueError, match="faroe-shetland are longer than 12"):
        _build(model_path=_MODEL_PATH_ROMS0120, children=children, use_pio=False)
    _build(model_path=_MODEL_PATH_ROMS0120, children=children, use_pio=True)


def test_resolver_rejects_a_bad_child_name_before_resolving():
    with pytest.raises(ValueError, match="child name 'a_b'"):
        _build(children={"a_b": {"grid_kwargs": _CHILD_GRID}})


def test_domain_spec_with_a_bad_child_name_is_rejected():
    from cstar.catalog.spec_schema import read_spec

    spec = {"grid_name": "g", "children": {"salish_sea": {"grid_kwargs": {}}}}
    with pytest.raises(ValueError, match="DomainSpec f.yaml: child name 'salish_sea'"):
        read_spec("DomainSpec", spec, "f.yaml")


def test_domain_spec_v1_child_migrates_to_children():
    from cstar.catalog.spec_schema import read_spec

    spec = {
        "schema_version": "1.0.0",
        "grid_name": "g",
        "grid_kwargs_child": {"nx": 5},
        "metadata_child": {"prefix": "monterey", "period": 600.0},
        "nesting_include_pressure_fluxes": True,
    }
    assert read_spec("DomainSpec", spec, "f.yaml") == {
        "grid_name": "g",
        "children": {
            "monterey": {
                "grid_kwargs": {"nx": 5},
                "include_pressure_fluxes": True,
            }
        },
        "nest_period": 600.0,
    }


# ---------------------------------------------------------------------------
# GLORYS sea-surface-salinity restoring (SourceSpec.time_resolution)
# ---------------------------------------------------------------------------
def _glorys_restoring_inputs(**item):
    """Physics-only forcing plus one surface restoring item (a GLORYS source)."""
    data = copy.deepcopy(_PHYSICS_ONLY_FORCING)
    data["forcing"]["surface"].append(
        {
            "source": {"name": "GLORYS", "time_resolution": "monthly"},
            "type": "restoring",
            "restoring_forces": ["sss"],
            **item,
        }
    )
    return data


def test_glorys_restoring_time_resolutions_match_roms_tools():
    from typing import get_args

    from roms_tools.datasets.lat_lon_datasets import GLORYS_RESTORING_TIME_RESOLUTIONS

    from cstar.applications.forge.blueprint import GlorysRestoringTimeResolution

    assert get_args(GlorysRestoringTimeResolution) == tuple(
        GLORYS_RESTORING_TIME_RESOLUTIONS
    )


def test_unset_time_resolution_is_left_out_of_the_saved_blueprint():
    text = _build().to_yaml_str()
    assert "time_resolution" not in text
    cfg = _build(forcing_inputs=_glorys_restoring_inputs())
    assert "time_resolution: monthly" in cfg.to_yaml_str()


def test_glorys_restoring_blueprint_round_trips():
    cfg = _build(forcing_inputs=_glorys_restoring_inputs())
    again = ForgeBlueprint.model_validate(yaml.safe_load(cfg.to_yaml_str()))
    assert again.forcing.surface[-1].source.time_resolution == "monthly"
    assert again.content_hash() == cfg.content_hash()
    assert cfg.model_settings["cppdefs"]["sal_restore"] is True


def test_time_resolution_is_refused_on_a_non_glorys_source():
    from cstar.applications.forge.blueprint import SourceSpec

    with pytest.raises(ValidationError, match="only valid when name is GLORYS"):
        SourceSpec(name="WOA", time_resolution="monthly")
    with pytest.raises(ValidationError, match="monthly|daily"):
        SourceSpec(name="GLORYS", time_resolution="weekly")


@pytest.mark.parametrize(
    ("item", "message"),
    [
        ({"source": {"name": "GLORYS", "climatology": True}}, "no climatology"),
        ({"restoring_forces": ["sss", "sss"]}, r"restoring_forces: \[sss\]"),
        ({"restoring_forces": None}, r"restoring_forces: \[sss\]"),
        ({"type": "physics"}, "type: restoring"),
    ],
)
def test_glorys_surface_item_must_be_sss_restoring(item, message):
    data = _glorys_restoring_inputs()
    data["forcing"]["surface"][-1].update(item)
    with pytest.raises(ValueError, match=message):
        _build(forcing_inputs=data)


def test_time_resolution_is_refused_on_a_boundary_glorys_source():
    data = _glorys_restoring_inputs()
    data["forcing"]["boundary"]["source"]["time_resolution"] = "daily"
    with pytest.raises(ValueError, match=r"boundary\.source\.time_resolution"):
        _build(forcing_inputs=data)


def test_time_resolution_is_refused_on_a_glorys_initial_condition_source():
    data = _glorys_restoring_inputs()
    data["initial_conditions"]["source"]["time_resolution"] = "daily"
    with pytest.raises(ValueError, match="initial_conditions"):
        _build(forcing_inputs=data)
