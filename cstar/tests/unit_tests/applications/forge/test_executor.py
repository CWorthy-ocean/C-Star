"""
Tests for the ForgeExecutor (cstar.applications.forge.executor).

The executor is now config/authoring-free: it is constructed the canonical way via
``ForgeExecutor.from_forge_blueprint(cfg, host=host)`` where ``cfg`` is a resolved
``ForgeBlueprint`` (built by ``build_forge_blueprint``) and ``host`` is an injected
``HostPaths``. All produced-artifact paths route under ``host.working_dir``.

Tests cover:
- ForgeExecutor initialization and validation
- Properties (name, input_data_dir, ucla_roms_blueprint_dir, path_ucla_roms_blueprint, datasets)
- Model post-init behavior
- Blueprint persist / path_ucla_roms_blueprint
- get_ds method
- ensure_source_data
- generate_inputs
- configure_build / build
- deep-merge helper
"""

import asyncio
import contextlib
import copy
import io
import logging
import os
import re
import sys
import tempfile
import warnings
from datetime import UTC, datetime
from pathlib import Path
from types import SimpleNamespace
from typing import Any, ClassVar
from unittest.mock import MagicMock, patch

import f90nml
import numpy as np
import pytest
import xarray as xr
import yaml
from pydantic import ValidationError

import cstar.applications.ucla_roms.models as cstar_models
import cstar.catalog
from cstar.applications.core import RunnerRequest
from cstar.applications.forge import models as forge_models
from cstar.applications.forge import runtime as forge_run
from cstar.applications.forge.app import ForgeApplication, ForgeRunner, input_products
from cstar.applications.forge.blueprint import (
    ForgeBlueprint,
    SurfaceForcingItem,
    emitted_blueprint_description,
    producer_ref,
)
from cstar.applications.forge.engine import (
    forge_blueprint_to_builder_kwargs,
    process_forge_blueprint,
)
from cstar.applications.forge.executor import ForgeExecutor, _deep_merge_settings_dict
from cstar.applications.forge.host import HostPaths
from cstar.applications.forge.input_generator import (
    CHILD_IC_PLACEHOLDER_LOCATION,
    RomsInputGenerator,
    netcdf_basename,
)
from cstar.applications.forge.namelist_model import n_tracers_from_param
from cstar.applications.forge.resolve import build_forge_blueprint
from cstar.applications.forge.templates import bundled_template_dir
from cstar.base.env import ENV_CSTAR_RUNID
from cstar.base.exceptions import CstarExpectationFailed
from cstar.catalog.domain_catalog import default_catalog as _CATALOG
from cstar.entrypoint.config import get_service_config
from cstar.execution.file_system import DirectoryManager
from cstar.execution.handler import ExecutionStatus
from cstar.orchestration.manifest import expand_artifacts
from cstar.orchestration.models import (
    BlueprintIdentity,
    CatalogSpecRef,
    GeneratedBy,
    Provenance,
    Resource,
)
from cstar.orchestration.serialization import (
    deserialize,
    load_blueprint,
    read_blueprint_raw,
)
from cstar.roms.namelist import (
    RomsNamelistV0_9_0,
    RomsNamelistV0_11_0,
    RomsNamelistV0_12_0,
    RomsNamelistV0_13_0,
    RomsNamelistV0_14_0,
    RomsNamelistV0_15_0,
    RomsNamelistV0_16_0,
    RomsNamelistV0_17_0,
    RomsNamelistV0_18_0,
    TracerAdvectionSettings,
)
from cstar.system.scheduler import SCHEDULER_PBS, SCHEDULER_SLURM

requires_cstar_pio = pytest.mark.skipif(
    "pio" not in cstar_models.ROMSCompositeCodeRepository.model_fields
    or "use_pio" not in cstar_models.PartitioningParameterSet.model_fields,
    reason=(
        "installed C-Star predates ParallelIO support "
        "(code.pio / partitioning.use_pio fields, cstar #594)"
    ),
)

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
# ucla-roms >= 0.9.0 ModelSpec (CDR_TRACER renamed CDR_LITE: &CDR_LITE_SETTINGS/
# &CDR_LITE_OUTPUT_SETTINGS, PR #372) -- used by the versioned-namelist golden
# test below.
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
# ucla-roms >= 0.17.0 ModelSpec (no cppdefs.opt; the 0.17 namelist) -- used by
# the versioned-namelist golden test below.
_MODEL_PATH_ROMS0170 = (
    _BUNDLED_CATALOG / "specs" / "ModelSpec" / "roms-marbl-0.17-default.yaml"
)
# ucla-roms >= 0.18.0 ModelSpec (adds &TRACER_ADVECTION_SETTINGS and four keys) --
# used by the versioned-namelist golden test below.
_MODEL_PATH_ROMS0180 = (
    _BUNDLED_CATALOG / "specs" / "ModelSpec" / "roms-marbl-0.18-default.yaml"
)
# The default roms-marbl-gpu ModelSpec (0.3.1, the 0.18.0 namelist).
_MODEL_PATH_GPU0310 = (
    _BUNDLED_CATALOG / "specs" / "ModelSpec" / "roms-marbl-gpu-0.3.1-default.yaml"
)
# ModelSpec no longer embeds a default forcing/output selection -- these tests just
# need a valid, representative pair from the bundled catalog.
_FORCING_INPUTS = _CATALOG.forcing_data("glorys-era5-unified")
_OUTPUT_SETTINGS = _CATALOG.output_data("daily-restarts")
# A minimal physics-only forcing selection (no bgc items), mirroring the one in
# test_forge_blueprint.py -- no catalog ForcingSpec is physics-only today.
_PHYSICS_ONLY_FORCING = {
    "initial_conditions": {"source": {"name": "GLORYS", "glorys_layout": "regional"}},
    "forcing": {
        "surface": [{"source": {"name": "ERA5"}, "type": "physics"}],
        # the test domains have open sides, which need a boundary block
        "boundary": {"source": {"name": "GLORYS", "glorys_layout": "regional"}},
    },
}


# glorys-era5-unified without any BGC (IC/boundary bgc sources, bgc surface items,
# river include_bgc), for bgc_mode "cdr_lite"; keeps the boundary/tidal/river
# generation steps every non-child domain runs.
_CDR_LITE_FORCING_INPUTS = {
    "initial_conditions": {"source": {"name": "GLORYS", "glorys_layout": "regional"}},
    "forcing": {
        "surface": [
            {
                "source": {"name": "ERA5"},
                "type": "physics",
                "correct_radiation": True,
                "coarse_grid_mode": "never",
            }
        ],
        "boundary": {"source": {"name": "GLORYS", "glorys_layout": "regional"}},
        "tidal": [{"source": {"name": "TPXO"}, "ntides": 15}],
        "river": [{"source": {"name": "DAI", "climatology": False}}],
    },
}


# Joined, these exceed the 40-character tag limit, yet a file name made from them
# still fits a filesystem's name limit (unlike a 25-tracer list). Mixed case, as
# MARBL names are, with the detail an older C-Star wrote for them pinned literally.
_LONG_USE_VARS = [
    "ALK",
    "DIC",
    "DOC",
    "DON",
    "DOP",
    "Fe",
    "NO3",
    "PO4",
    "SiO3",
    "O2",
    "diatC",
    "zooC",
]
_LONG_USE_VARS_LEGACY_DETAIL = (
    "bgc-unified-alk_dic_doc_don_dop_fe_no3_o2_po4_sio3_diatc_zooc"
)


def _make_builder(args, **overrides):
    """Single construction point: build a resolved ForgeBlueprint from the bundled ModelSpec
    plus a temp host, then construct the executor the canonical way.
    """
    merged = {**args, **overrides}
    ob = merged["open_boundaries"]
    part = merged["partitioning"]
    cfg = build_forge_blueprint(
        model_path=_MODEL_PATH,
        grid_name=merged["grid_name"],
        grid_kwargs=merged["grid_kwargs"],
        open_boundaries=ob.model_dump() if hasattr(ob, "model_dump") else ob,
        partitioning=part.model_dump() if hasattr(part, "model_dump") else part,
        start_date=merged["start_date"],
        end_date=merged["end_date"],
        description=merged.get("description", "Generated blueprint"),
        name=merged.get("name"),
        use_pio=merged.get("use_pio", False),
        dt=7200,
        forcing_inputs=merged.get("forcing_inputs", _FORCING_INPUTS),
        output_settings=merged.get("output_settings", _OUTPUT_SETTINGS),
    )
    tmp = Path(tempfile.mkdtemp(prefix="forge-test-core-"))
    host = HostPaths(working_dir=tmp, source_data_cache=tmp, system="test")
    return ForgeExecutor.from_forge_blueprint(cfg, host=host)


def _create_empty_dataset(tmp_path):
    """Helper to create an empty Dataset with a placeholder resource."""
    placeholder_file = tmp_path / "placeholder.nc"
    placeholder_file.touch()
    return cstar_models.Dataset(
        data=[Resource(location=str(placeholder_file), partitioned=False)]
    )


def _create_grid_mock():
    """Helper function to create a proper grid mock with required attributes."""
    mock_grid_instance = MagicMock()
    # Add grid dimensions and sizes (needed for CFL calculation)
    mock_grid_instance.size_x = 100.0  # km
    mock_grid_instance.size_y = 100.0  # km
    mock_grid_instance.nx = 100
    mock_grid_instance.ny = 100

    # Create a proper dataset mock for CFL calculation
    # The 'h' variable is bathymetry (depth) at RHO-points
    mock_h_array = MagicMock()
    mock_h_max_result = MagicMock()
    mock_h_max_result.values = 1000.0  # Max depth in meters
    mock_h_array.max.return_value = mock_h_max_result

    # Create a dataset mock that supports 'h' in ds and ds['h']
    class MockDataset:
        def __contains__(self, key):
            return key == "h"

        def __getitem__(self, key):
            if key == "h":
                return mock_h_array
            return MagicMock()

    mock_grid_instance.ds = MockDataset()

    return mock_grid_instance


@pytest.fixture(autouse=True)
def mock_grid():
    """Autouse: the executor still builds the grid in model_post_init via rt.Grid,
    so keep it mocked. Tests that need the mock can request it by name.
    """
    # The input record fingerprints a real rt.Grid's dataclass fields, which a
    # MagicMock does not have; the record has its own tests.
    with (
        patch("cstar.applications.forge.executor.rt.Grid") as mg,
        patch(
            "cstar.applications.forge.input_generator.RomsInputGenerator._grid_parameters",
            return_value={},
        ),
    ):
        mg.return_value = _create_grid_mock()
        yield mg


@pytest.fixture
def sample_grid_kwargs():
    """Sample grid keyword arguments."""
    return {
        "nx": 3,
        "ny": 4,
        "size_x": 500,
        "size_y": 1000,
        "center_lon": 0,
        "center_lat": 55,
        "rot": 10,
        "N": 3,
        "theta_s": 5.0,
        "theta_b": 2.0,
        "hc": 250.0,
    }


@pytest.fixture
def sample_open_boundaries():
    """Sample open boundaries configuration."""
    return forge_models.OpenBoundaries(north=True, south=True, east=True, west=True)


@pytest.fixture
def sample_partitioning():
    """Sample partitioning parameters."""
    return cstar_models.PartitioningParameterSet(n_procs_x=2, n_procs_y=2)


@pytest.fixture
def sample_runtime_params():
    """Sample runtime parameters."""
    return cstar_models.RuntimeParameterSet(
        start_date=datetime(2012, 1, 1),
        end_date=datetime(2012, 1, 2),
        checkpoint_frequency="1d",
    )


@pytest.fixture
def minimal_cstar_spec_builder_args(
    sample_grid_kwargs,
    sample_open_boundaries,
    sample_partitioning,
):
    """Minimal arguments for creating a ForgeExecutor."""
    return {
        "model_name": "cson_roms-marbl_v0.1",
        "grid_name": "test-grid",
        "grid_kwargs": sample_grid_kwargs,
        "open_boundaries": sample_open_boundaries,
        "partitioning": sample_partitioning,
        "start_date": datetime(2012, 1, 1),
        "end_date": datetime(2012, 1, 2),
    }


class TestForgeExecutorInitialization:
    """Tests for ForgeExecutor initialization and validation."""

    def test_initialization_minimal(self, minimal_cstar_spec_builder_args):
        """Test creating ForgeExecutor with minimal required fields."""
        builder = _make_builder(minimal_cstar_spec_builder_args)

        assert builder.name.startswith("cson_roms-marbl_v0.1_")
        assert builder.grid_name == "test-grid"
        assert builder.description == "Generated blueprint"  # Default value

    def test_initialization_with_description(self, minimal_cstar_spec_builder_args):
        """Test creating ForgeExecutor with custom description."""
        minimal_cstar_spec_builder_args["description"] = "Custom description"
        builder = _make_builder(minimal_cstar_spec_builder_args)
        assert builder.description == "Custom description"

    def test_initialization_prints_planned_netcdf_outputs(
        self,
        minimal_cstar_spec_builder_args,
        capsys,
    ):
        """Test initialization prints planned NetCDF output list (from the resolved
        forcing_override, not the catalog ModelSpec).
        """
        _make_builder(minimal_cstar_spec_builder_args)

        stdout = capsys.readouterr().out
        assert "ForgeExecutor: planned NetCDF outputs" in stdout
        assert "_grid.nc" in stdout
        assert "_initial_conditions.nc" in stdout
        # Forcing stems come from the resolved forcing categories/types. The type is the
        # enum *value* (e.g. "physics"/"bgc"), not the enum repr — the bridge dumps with
        # mode="json", so filenames no longer leak "SurfaceType.PHYSICS".
        assert "_surface-physics.nc" in stdout
        assert "_surface-bgc-unified.nc" in stdout
        assert "_surface-bgc-mbl_co2.nc" in stdout
        assert "_boundary-physics.nc" in stdout
        assert "_tidal.nc" in stdout
        planned_section = stdout.split("ForgeExecutor: planned NetCDF outputs", 1)[
            1
        ].split("ForgeExecutor: output locations", 1)[0]
        assert "v0.1" not in planned_section, (
            "Planned paths must match on-disk NetCDF naming (dots in model name → underscores)"
        )

    def test_validation_end_date_before_start_date(
        self, minimal_cstar_spec_builder_args
    ):
        """Test that validation raises error when end_date is before start_date."""
        minimal_cstar_spec_builder_args["end_date"] = datetime(2012, 1, 1)
        minimal_cstar_spec_builder_args["start_date"] = datetime(2012, 1, 2)

        with pytest.raises(ValidationError) as exc_info:
            _make_builder(minimal_cstar_spec_builder_args)
        assert "start_date must precede end_date" in str(
            exc_info.value
        ) or "end_date must be after start_date" in str(exc_info.value)

    def test_validation_end_date_equals_start_date(
        self, minimal_cstar_spec_builder_args
    ):
        """Test that validation raises error when end_date equals start_date."""
        minimal_cstar_spec_builder_args["end_date"] = datetime(2012, 1, 1)
        minimal_cstar_spec_builder_args["start_date"] = datetime(2012, 1, 1)

        with pytest.raises(ValidationError) as exc_info:
            _make_builder(minimal_cstar_spec_builder_args)
        assert "start_date must precede end_date" in str(
            exc_info.value
        ) or "end_date must be after start_date" in str(exc_info.value)

    @pytest.mark.parametrize("period", [0.0, -60.0])
    def test_validation_nest_period_must_be_positive(
        self, minimal_cstar_spec_builder_args, tmp_path, period
    ):
        args = minimal_cstar_spec_builder_args
        cfg = build_forge_blueprint(
            model_path=_MODEL_PATH,
            grid_name=args["grid_name"],
            grid_kwargs=args["grid_kwargs"],
            open_boundaries=args["open_boundaries"].model_dump(),
            partitioning=args["partitioning"].model_dump(),
            start_date=args["start_date"],
            end_date=args["end_date"],
            dt=7200,
            forcing_inputs=_FORCING_INPUTS,
            output_settings=_OUTPUT_SETTINGS,
        )
        kwargs = {**forge_blueprint_to_builder_kwargs(cfg), "nest_period": period}
        host = HostPaths(
            working_dir=tmp_path, source_data_cache=tmp_path, system="test"
        )

        with pytest.raises(
            ValidationError, match=r"nest_period\s+Input should be greater than 0"
        ):
            ForgeExecutor(**kwargs, host=host)


class TestVSpongeDefault:
    """Tests for default v_sponge (resolved by build_forge_blueprint from grid_kwargs)."""

    def test_v_sponge_default_from_grid_on_init(self, minimal_cstar_spec_builder_args):
        builder = _make_builder(minimal_cstar_spec_builder_args)

        # v_sponge default = (size_x / nx) * 1000 / 10 (grid spacing in m / 10).
        # size_x=500, nx=3 -> (500/3)*1000/10.
        expected = (500 / 3) * 1000.0 / 10.0
        assert builder._settings_run_time["v_sponge"]["v_sponge"] == pytest.approx(
            expected
        )

    def test_v_sponge_explicit_run_time_settings_override(
        self, minimal_cstar_spec_builder_args
    ):
        builder = _make_builder(minimal_cstar_spec_builder_args)

        builder._update_settings_run_time({"v_sponge": {"v_sponge": 42.0}})
        assert builder._settings_run_time["v_sponge"]["v_sponge"] == 42.0


class TestUpdateSettingsRunTime:
    """Edge cases for the run-time settings merge entry point."""

    def test_empty_update_is_a_noop(self, minimal_cstar_spec_builder_args):
        builder = _make_builder(minimal_cstar_spec_builder_args)
        before = copy.deepcopy(builder._settings_run_time)

        builder._update_settings_run_time({})
        assert builder._settings_run_time == before

    def test_unknown_top_level_key_raises(self, minimal_cstar_spec_builder_args):
        builder = _make_builder(minimal_cstar_spec_builder_args)

        with pytest.raises(ValueError, match="nothing-shared"):
            builder._update_settings_run_time({"nothing-shared": "foo"})


class TestForgeExecutorProperties:
    """Tests for ForgeExecutor properties."""

    def test_name_property(self, minimal_cstar_spec_builder_args):
        """Test the name property (now the stored ForgeBlueprint.name,
        which defaults to {model_name}_{grid_name}_{n_procs}procs).
        """
        builder = _make_builder(minimal_cstar_spec_builder_args)
        n_procs = builder.partitioning.n_procs_x * builder.partitioning.n_procs_y
        expected_name = f"cson_roms-marbl_v0.1_{builder.grid_name}_{n_procs}procs"
        assert builder.name == expected_name

    def test_input_data_dir_property(self, minimal_cstar_spec_builder_args):
        """Test that the input data dir routes under host.working_dir."""
        builder = _make_builder(minimal_cstar_spec_builder_args)
        assert builder.input_data_dir == builder.host.working_dir / "input_data"

    def test_planned_boundary_bgc_names_match_the_generator(
        self, minimal_cstar_spec_builder_args
    ):
        """A long ``use_vars`` list is planned under the same shortened name
        ``RomsInputGenerator`` writes.
        """
        builder = _make_builder(minimal_cstar_spec_builder_args)
        use_vars = [f"TRACER_{i}" for i in range(25)]
        builder.forcing_override = {
            "forcing": {
                "boundary": {
                    "source": {"name": "GLORYS"},
                    "bgc_sources": [
                        {"source": {"name": "UNIFIED"}, "use_vars": use_vars}
                    ],
                }
            }
        }
        builder.open_boundaries = forge_models.OpenBoundaries(
            north=True, south=True, east=True, west=True
        )
        detail = RomsInputGenerator._forcing_detail_suffix("bgc", "UNIFIED", use_vars)
        expected = builder.input_data_dir / netcdf_basename(
            builder.name, f"boundary-{detail}"
        )

        assert expected.resolve() in builder._planned_netcdf_outputs()
        assert re.search(r"boundary-bgc-unified-25vars_[0-9a-f]{8}\.nc$", expected.name)

    @pytest.mark.parametrize(
        ("source_name", "use_vars", "expected_detail"),
        [
            ("MBL_co2", None, "bgc-mbl_co2"),
            ("GLODAP", ["DIC", "ALK"], "bgc-glodap-alk_dic"),
            ("UNIFIED", [f"TRACER_{i}" for i in range(25)], None),
        ],
    )
    def test_planned_surface_bgc_names_match_the_generator(
        self, minimal_cstar_spec_builder_args, source_name, use_vars, expected_detail
    ):
        """Surface bgc files are planned under the name ``RomsInputGenerator``
        writes (``surface-bgc-{source}[-{use_vars}]``). The executor used to plan
        ``surface-bgc`` / ``surface-bgc-co2`` instead, so ``input_products`` (which
        only registers planned paths that exist) skipped the real files.
        """
        builder = _make_builder(minimal_cstar_spec_builder_args)
        entry: dict[str, Any] = {"type": "bgc", "source": {"name": source_name}}
        if use_vars:
            entry["use_vars"] = use_vars
        builder.forcing_override = {"forcing": {"surface": [entry]}}
        detail = RomsInputGenerator._forcing_detail_suffix("bgc", source_name, use_vars)
        if expected_detail is not None:
            assert detail == expected_detail

        planned = builder._planned_netcdf_outputs()

        expected = builder.input_data_dir / netcdf_basename(
            builder.name, f"surface-{detail}"
        )
        assert expected.resolve() in planned

    @pytest.mark.parametrize("as_model", [False, True])
    def test_planned_blended_surface_name_matches_the_generator(
        self, minimal_cstar_spec_builder_args, as_model
    ):
        """A blended surface item is planned as ``surface-physics-{primary}-
        {fallback}``, whether the entry is a kwargs dict or a model.
        """
        builder = _make_builder(minimal_cstar_spec_builder_args)
        entry: Any = {
            "type": "physics",
            "source": {"name": "CONUS404"},
            "blend": {"fallback": {"source": {"name": "ERA5"}}},
        }
        if as_model:
            entry = SurfaceForcingItem.model_validate(
                {
                    "type": "physics",
                    "source": {"name": "CONUS404"},
                    "coarse_grid_mode": "never",
                    "blend": {"fallback": {"source": {"name": "ERA5"}}},
                }
            )
        builder.forcing_override = {"forcing": {"surface": [entry]}}
        detail = RomsInputGenerator._forcing_detail_suffix(
            "physics", "CONUS404", blend_fallback_name="ERA5"
        )
        assert detail == "physics-conus404-era5"

        planned = builder._planned_netcdf_outputs()

        expected = builder.input_data_dir / netcdf_basename(
            builder.name, f"surface-{detail}"
        )
        assert expected.resolve() in planned

    @pytest.mark.parametrize("category", ["boundary", "surface"])
    @pytest.mark.parametrize("on_disk", ["legacy", "none", "both"])
    def test_planned_bgc_names_honour_a_legacy_file(
        self, minimal_cstar_spec_builder_args, category, on_disk
    ):
        """A file under the pre-shortening name is planned (and so registered) as
        before; with none, or with both, the short name is planned.
        """
        builder = _make_builder(minimal_cstar_spec_builder_args)
        use_vars = _LONG_USE_VARS
        bgc = {"source": {"name": "UNIFIED"}, "use_vars": use_vars}
        if category == "surface":
            builder.forcing_override = {
                "forcing": {"surface": [{"type": "bgc", **bgc}]}
            }
        else:
            builder.forcing_override = {
                "forcing": {
                    "boundary": {"source": {"name": "GLORYS"}, "bgc_sources": [bgc]}
                }
            }
            builder.open_boundaries = forge_models.OpenBoundaries(
                north=True, south=True, east=True, west=True
            )
        short = RomsInputGenerator._forcing_detail_suffix("bgc", "UNIFIED", use_vars)
        legacy = _LONG_USE_VARS_LEGACY_DETAIL
        builder.input_data_dir.mkdir(parents=True, exist_ok=True)
        present = {"legacy": [legacy], "none": [], "both": [legacy, short]}[on_disk]
        for detail in present:
            # a grouped time-chunk file, as roms-tools may write
            (
                builder.input_data_dir
                / netcdf_basename(builder.name, f"{category}-{detail}_202001")
            ).touch()

        planned = builder._planned_netcdf_outputs()

        chosen = legacy if on_disk == "legacy" else short
        other = short if chosen == legacy else legacy
        assert (
            builder.input_data_dir
            / netcdf_basename(builder.name, f"{category}-{chosen}")
        ).resolve() in planned
        assert (
            builder.input_data_dir
            / netcdf_basename(builder.name, f"{category}-{other}")
        ).resolve() not in planned

    def test_legacy_named_boundary_bgc_file_is_registered_as_a_product(
        self, minimal_cstar_spec_builder_args
    ):
        builder = _make_builder(minimal_cstar_spec_builder_args)
        use_vars = _LONG_USE_VARS
        builder.forcing_override = {
            "forcing": {
                "boundary": {
                    "source": {"name": "GLORYS"},
                    "bgc_sources": [
                        {"source": {"name": "UNIFIED"}, "use_vars": use_vars}
                    ],
                }
            }
        }
        builder.open_boundaries = forge_models.OpenBoundaries(
            north=True, south=True, east=True, west=True
        )
        legacy = _LONG_USE_VARS_LEGACY_DETAIL
        builder.input_data_dir.mkdir(parents=True, exist_ok=True)
        name = netcdf_basename(builder.name, f"boundary-{legacy}")
        (builder.input_data_dir / name).touch()

        products = input_products(builder)

        assert [(p.kind, Path(p.path).name) for p in products] == [
            ("boundary_forcing", name)
        ]

    def test_ucla_roms_blueprint_dir_property(self, minimal_cstar_spec_builder_args):
        """Test the ucla_roms_blueprint_dir property (under host.working_dir)."""
        builder = _make_builder(minimal_cstar_spec_builder_args)
        assert (
            builder.ucla_roms_blueprint_dir == builder.host.working_dir / "blueprints"
        )

    def test_path_ucla_roms_blueprint_method(self, minimal_cstar_spec_builder_args):
        """Test the path_ucla_roms_blueprint method (host-based)."""
        builder = _make_builder(minimal_cstar_spec_builder_args)
        expected_path = builder.ucla_roms_blueprint_dir / f"B_{builder.name}.yaml"
        assert builder.path_ucla_roms_blueprint() == expected_path

    def test_datasets_property_auto_populates(
        self, minimal_cstar_spec_builder_args, tmp_path
    ):
        """Test that datasets property auto-populates from blueprint."""
        # Create test files
        grid_file = tmp_path / "grid.nc"
        grid_file.touch()
        ic_file = tmp_path / "ic.nc"
        ic_file.touch()

        builder = _make_builder(minimal_cstar_spec_builder_args)

        # Set blueprint with data
        builder.ucla_roms_blueprint.grid = cstar_models.Dataset(
            data=[Resource(location=str(grid_file), partitioned=False)]
        )
        builder.ucla_roms_blueprint.initial_conditions = cstar_models.Dataset(
            data=[Resource(location=str(ic_file), partitioned=False)]
        )

        with patch("cstar.applications.forge.executor.xr.open_dataset") as mock_open:
            mock_ds = MagicMock(spec=xr.Dataset)
            mock_open.return_value = mock_ds

            result = builder.datasets

            assert isinstance(result, dict)
            assert "grid" in result
            assert "initial_conditions" in result


class TestForgeExecutorModelPostInit:
    """Tests for model_post_init behavior."""

    def test_model_post_init_initializes_ucla_roms_blueprint(
        self, minimal_cstar_spec_builder_args
    ):
        """Test that model_post_init initializes the blueprint."""
        builder = _make_builder(minimal_cstar_spec_builder_args)

        assert builder.ucla_roms_blueprint is not None
        assert isinstance(builder.ucla_roms_blueprint, cstar_models.UclaRomsBlueprint)
        assert builder.ucla_roms_blueprint.name == builder.name

    def test_model_post_init_creates_grid(
        self, minimal_cstar_spec_builder_args, mock_grid
    ):
        """Test that model_post_init creates the grid via rt.Grid(**grid_kwargs)."""
        builder = _make_builder(minimal_cstar_spec_builder_args)

        mock_grid.assert_called_once_with(
            **builder.grid_kwargs, verbose=builder.verbose
        )
        assert builder.grid == mock_grid.return_value

    def test_model_post_init_etopo5_leaves_grid_kwargs_untouched(
        self, minimal_cstar_spec_builder_args, mock_grid
    ):
        """The default ETOPO5 source injects nothing — roms-tools fetches ETOPO5 itself,
        so grid_kwargs must reach rt.Grid without a ``topography_source`` key.
        """
        builder = _make_builder(minimal_cstar_spec_builder_args)

        assert builder.topography_source == "ETOPO5"
        _, kwargs = mock_grid.call_args
        assert "topography_source" not in kwargs

    def test_model_post_init_srtm15_injects_topography_source(
        self, minimal_cstar_spec_builder_args, mock_grid
    ):
        """SRTM15 is staged and its {'name','path'} dict is injected into grid_kwargs
        BEFORE rt.Grid is called. This is the load-bearing wiring whose failure is silent
        (roms-tools would otherwise fall back to ETOPO5).
        """
        args = minimal_cstar_spec_builder_args
        cfg = build_forge_blueprint(
            model_path=_MODEL_PATH,
            grid_name=args["grid_name"],
            grid_kwargs=args["grid_kwargs"],
            open_boundaries=args["open_boundaries"].model_dump(),
            partitioning=args["partitioning"].model_dump(),
            start_date=args["start_date"],
            end_date=args["end_date"],
            dt=7200,
            forcing_inputs=_FORCING_INPUTS,
            output_settings=_OUTPUT_SETTINGS,
        )
        # Drive an SRTM15 spec (the bundled ModelSpec defaults to ETOPO5).
        cfg = cfg.model_copy(
            update={
                "domain": cfg.domain.model_copy(update={"topography_source": "SRTM15"})
            }
        )
        tmp = Path(tempfile.mkdtemp(prefix="forge-test-srtm15-"))
        host = HostPaths(working_dir=tmp, source_data_cache=tmp, system="test")
        staged = tmp / "SRTM15" / "SRTM15_V2.7.nc"
        # Mock the staging download: prepare_all() is a no-op, path_for_source returns the path.
        with patch(
            "cstar.applications.forge.executor.source_datasets.SourceDatasets"
        ) as mock_sd:
            inst = mock_sd.return_value
            inst.prepare_all.return_value = inst
            inst.path_for_source.return_value = staged
            builder = ForgeExecutor.from_forge_blueprint(cfg, host=host)

        assert builder.topography_source == "SRTM15"
        _, kwargs = mock_grid.call_args
        assert kwargs["topography_source"] == {"name": "SRTM15", "path": str(staged)}
        # name must be a plain str, never the TopographySource enum (so grid.to_yaml is safe).
        assert type(kwargs["topography_source"]["name"]) is str

    def test_model_post_init_custom_topography_path_used_verbatim(
        self, minimal_cstar_spec_builder_args, mock_grid
    ):
        """An explicit ``topography_path`` is injected verbatim with no staging call —
        it overrides the derive-from-SourceDatasets behavior for any source name.
        """
        args = minimal_cstar_spec_builder_args
        cfg = build_forge_blueprint(
            model_path=_MODEL_PATH,
            grid_name=args["grid_name"],
            grid_kwargs=args["grid_kwargs"],
            open_boundaries=args["open_boundaries"].model_dump(),
            partitioning=args["partitioning"].model_dump(),
            start_date=args["start_date"],
            end_date=args["end_date"],
            topography_path="/custom/my_topo.nc",
            dt=7200,
            forcing_inputs=_FORCING_INPUTS,
            output_settings=_OUTPUT_SETTINGS,
        )
        cfg = cfg.model_copy(
            update={
                "domain": cfg.domain.model_copy(update={"topography_source": "SRTM15"})
            }
        )
        assert cfg.domain.topography_path == "/custom/my_topo.nc"
        tmp = Path(tempfile.mkdtemp(prefix="forge-test-topopath-"))
        host = HostPaths(working_dir=tmp, source_data_cache=tmp, system="test")
        # Staging must NOT be invoked when an explicit path is given.
        with patch(
            "cstar.applications.forge.executor.source_datasets.SourceDatasets"
        ) as mock_sd:
            builder = ForgeExecutor.from_forge_blueprint(cfg, host=host)
            mock_sd.assert_not_called()

        assert builder.topography_path == "/custom/my_topo.nc"
        _, kwargs = mock_grid.call_args
        assert kwargs["topography_source"] == {
            "name": "SRTM15",
            "path": "/custom/my_topo.nc",
        }

    def test_model_post_init_does_not_persist(self, minimal_cstar_spec_builder_args):
        """model_post_init only builds the in-memory blueprint; the executor now
        persists exactly once, at the end of configure_build(). Nothing should be
        on disk yet, so ucla_roms_blueprint_from_file finds nothing to load.
        """
        builder = _make_builder(minimal_cstar_spec_builder_args)

        assert not builder.path_ucla_roms_blueprint().exists()
        assert builder.ucla_roms_blueprint_from_file is None

    def test_configure_build_blueprint_loads_back_from_file(
        self, minimal_cstar_spec_builder_args
    ):
        """After configure_build() persists the blueprint, ucla_roms_blueprint_from_file
        loads it back from disk.
        """
        builder = _make_builder(minimal_cstar_spec_builder_args)

        with (
            patch(
                "cstar.applications.forge.executor.render_roms_settings"
            ) as mock_render,
            patch("cstar.applications.forge.executor.write_roms_namelist"),
        ):
            mock_render.return_value = {
                "location": str(builder.compile_time_code_dir),
                "filter": {"files": ["test.opt"]},
                "branch": "main",
            }
            builder.configure_build()

        assert builder.ucla_roms_blueprint_from_file is not None
        assert isinstance(
            builder.ucla_roms_blueprint_from_file, cstar_models.UclaRomsBlueprint
        )


class TestForgeExecutorModelPostInitGridFile:
    """Tests for the ``domain.grid_file`` pathway in ``model_post_init``: a
    user-supplied pre-made grid netCDF loaded via ``rt.Grid(filename=...)``
    instead of one built from ``grid_kwargs``.

    ``cfg`` is built normally (``_make_builder``, no ``grid_file``) and then
    ``model_copy``'d to inject ``domain.grid_file`` -- mirrors
    ``test_model_post_init_srtm15_injects_topography_source``'s pattern of
    exercising an exotic domain value without re-running validators. The
    resolver-level ``grid_file=...`` normalization/derivation itself is covered
    in ``tests/test_forge_blueprint.py``.
    """

    @staticmethod
    def _write_tiny_netcdf(tmp_path, name="grid.nc"):
        import numpy as np
        import xarray as xr

        ds = xr.Dataset(
            {"mask_rho": (("eta_rho", "xi_rho"), np.ones((4, 5)))},
            attrs={"title": "tiny user-supplied grid"},
        )
        path = tmp_path / name
        ds.to_netcdf(path)
        return path

    def _cfg_with_grid_file(self, minimal_cstar_spec_builder_args, tmp_path, gf):
        args = minimal_cstar_spec_builder_args
        cfg = build_forge_blueprint(
            model_path=_MODEL_PATH,
            grid_name=args["grid_name"],
            grid_kwargs=args["grid_kwargs"],
            open_boundaries=args["open_boundaries"].model_dump(),
            partitioning=args["partitioning"].model_dump(),
            start_date=args["start_date"],
            end_date=args["end_date"],
            dt=7200,
            forcing_inputs=_FORCING_INPUTS,
            output_settings=_OUTPUT_SETTINGS,
        )
        return cfg.model_copy(
            update={
                "domain": cfg.domain.model_copy(
                    update={"grid_kwargs": {}, "grid_file": gf}
                )
            }
        )

    def test_grid_file_builds_via_filename(
        self, minimal_cstar_spec_builder_args, mock_grid, tmp_path
    ):
        from cstar.applications.forge.blueprint import UserProvidedFile
        from cstar.applications.forge.user_files import hash_netcdf_contents

        grid_path = self._write_tiny_netcdf(tmp_path)
        gf = UserProvidedFile(
            location=str(grid_path), content_hash=hash_netcdf_contents(grid_path)
        )
        cfg = self._cfg_with_grid_file(minimal_cstar_spec_builder_args, tmp_path, gf)

        tmp = Path(tempfile.mkdtemp(prefix="forge-test-gridfile-"))
        host = HostPaths(working_dir=tmp, source_data_cache=tmp, system="test")
        builder = ForgeExecutor.from_forge_blueprint(cfg, host=host)

        mock_grid.assert_called_once_with(
            filename=str(grid_path.resolve()), verbose=builder.verbose
        )
        assert builder.grid == mock_grid.return_value

    def test_grid_file_missing_raises_file_not_found(
        self, minimal_cstar_spec_builder_args, tmp_path
    ):
        from cstar.applications.forge.blueprint import UserProvidedFile

        missing = tmp_path / "does-not-exist.nc"
        gf = UserProvidedFile(location=str(missing), content_hash="x" * 64)
        cfg = self._cfg_with_grid_file(minimal_cstar_spec_builder_args, tmp_path, gf)

        tmp = Path(tempfile.mkdtemp(prefix="forge-test-gridfile-missing-"))
        host = HostPaths(working_dir=tmp, source_data_cache=tmp, system="test")
        with pytest.raises(FileNotFoundError, match="grid"):
            ForgeExecutor.from_forge_blueprint(cfg, host=host)

    def test_grid_file_without_vertical_coordinate_raises(
        self, minimal_cstar_spec_builder_args, mock_grid, tmp_path
    ):
        from cstar.applications.forge.blueprint import UserProvidedFile
        from cstar.applications.forge.user_files import hash_netcdf_contents

        grid_path = self._write_tiny_netcdf(tmp_path)
        gf = UserProvidedFile(
            location=str(grid_path), content_hash=hash_netcdf_contents(grid_path)
        )
        cfg = self._cfg_with_grid_file(minimal_cstar_spec_builder_args, tmp_path, gf)
        mock_grid.return_value.N = None

        host = HostPaths(
            working_dir=tmp_path / "work",
            source_data_cache=tmp_path / "cache",
            system="test",
        )
        with pytest.raises(ValueError, match=r"no vertical coordinate.*theta_s"):
            ForgeExecutor.from_forge_blueprint(cfg, host=host)

    def test_grid_file_hash_mismatch_warns(
        self, minimal_cstar_spec_builder_args, mock_grid, tmp_path
    ):
        from cstar.applications.forge.blueprint import UserProvidedFile
        from cstar.applications.forge.user_files import HASH_SCHEME

        grid_path = self._write_tiny_netcdf(tmp_path)
        gf = UserProvidedFile(
            location=str(grid_path), content_hash=f"{HASH_SCHEME}:not-the-real-hash"
        )
        cfg = self._cfg_with_grid_file(minimal_cstar_spec_builder_args, tmp_path, gf)

        tmp = Path(tempfile.mkdtemp(prefix="forge-test-gridfile-mismatch-"))
        host = HostPaths(working_dir=tmp, source_data_cache=tmp, system="test")
        with pytest.warns(UserWarning, match="grid"):
            ForgeExecutor.from_forge_blueprint(cfg, host=host)

    def test_grid_file_rejects_nesting_kwargs(
        self, minimal_cstar_spec_builder_args, tmp_path
    ):
        """Defensive check on the executor itself: even though the ForgeBlueprint
        schema already forbids ``grid_file`` + nesting (``Domain``), the executor
        (a separate Pydantic model, fed by ``forge_blueprint_to_builder_kwargs``)
        raises too rather than silently building a nested grid from a
        user-supplied file.
        """
        from cstar.applications.forge.blueprint import UserProvidedFile

        grid_path = self._write_tiny_netcdf(tmp_path)
        gf = UserProvidedFile(location=str(grid_path), content_hash="x" * 64)
        cfg = self._cfg_with_grid_file(minimal_cstar_spec_builder_args, tmp_path, gf)
        cfg = cfg.model_copy(
            update={
                "domain": cfg.domain.model_copy(
                    update={"grid_kwargs_parent": {"nx": 10, "ny": 10}}
                )
            }
        )

        tmp = Path(tempfile.mkdtemp(prefix="forge-test-gridfile-nesting-"))
        host = HostPaths(working_dir=tmp, source_data_cache=tmp, system="test")
        with pytest.raises(ValueError, match="nesting"):
            ForgeExecutor.from_forge_blueprint(cfg, host=host)


class TestNestedGridTopography:
    """A nested parent/child grid_kwargs dict may carry its own
    ``topography_source``/``topography_path`` (Forge inputs, never rt.Grid
    kwargs). Resolution rule -- see ForgeExecutor._nested_topography_pair:
    neither key -> inherit the domain pair; source only -> that dataset at its
    default location (domain *path* NOT inherited); path only -> domain dataset
    from that file; both -> as given.
    """

    _PARENT: ClassVar[dict] = {
        "nx": 20,
        "ny": 20,
        "size_x": 2000,
        "size_y": 2000,
        "center_lon": 0,
        "center_lat": 55,
        "rot": 0,
        "N": 3,
        "theta_s": 5.0,
        "theta_b": 2.0,
        "hc": 250.0,
    }

    def _cfg(self, args, parent_extra, topo_source="EMOD", topo_path="/data/emod.nc"):
        return build_forge_blueprint(
            model_path=_MODEL_PATH,
            grid_name=args["grid_name"],
            grid_kwargs=args["grid_kwargs"],
            grid_kwargs_parent={**self._PARENT, **parent_extra},
            open_boundaries=args["open_boundaries"].model_dump(),
            partitioning=args["partitioning"].model_dump(),
            start_date=args["start_date"],
            end_date=args["end_date"],
            dt=7200,
            forcing_inputs=_FORCING_INPUTS,
            output_settings=_OUTPUT_SETTINGS,
            topography_source=topo_source,
            topography_path=topo_path,
        )

    def _build(self, cfg, tmp_path, mock_grid, staged=None):
        host = HostPaths(
            working_dir=tmp_path, source_data_cache=tmp_path, system="test"
        )
        with (
            patch(
                "cstar.applications.forge.executor.rt.align_grids",
                return_value=_create_grid_mock(),
            ),
            patch(
                "cstar.applications.forge.executor.source_datasets.SourceDatasets"
            ) as mock_sd,
        ):
            inst = mock_sd.return_value
            inst.prepare_all.return_value = inst
            inst.path_for_source.return_value = staged
            builder = ForgeExecutor.from_forge_blueprint(cfg, host=host)
        # Child-but-not-parent order: Grid(parent) then Grid(self).
        parent_call, self_call = mock_grid.call_args_list[:2]
        return builder, parent_call.kwargs, self_call.kwargs, mock_sd

    def test_resolver_notes_nested_source_and_keeps_keys(
        self, minimal_cstar_spec_builder_args
    ):
        cfg = self._cfg(
            minimal_cstar_spec_builder_args, {"topography_source": "SRTM15"}
        )
        assert cfg.domain.grid_kwargs_parent["topography_source"] == "SRTM15"
        assert "SRTM15" in cfg.datasets and "EMOD" in cfg.datasets
        assert "SRTM15" in cfg.forcing.resolved_datasets

    def test_parent_source_only_uses_its_own_dataset_not_domain_path(
        self, minimal_cstar_spec_builder_args, mock_grid, tmp_path
    ):
        cfg = self._cfg(
            minimal_cstar_spec_builder_args, {"topography_source": "SRTM15"}
        )
        staged = tmp_path / "SRTM15" / "SRTM15_V2.7.nc"
        builder, parent_kw, self_kw, mock_sd = self._build(
            cfg, tmp_path, mock_grid, staged
        )

        # Parent: SRTM15 staged at its default location -- the domain's EMOD
        # path is NOT inherited alongside a different dataset name.
        assert parent_kw["topography_source"] == {
            "name": "SRTM15",
            "path": str(staged),
        }
        mock_sd.assert_called_once()  # exactly one staging call (SRTM15)
        # This grid: the domain pair, verbatim path -> no staging.
        assert self_kw["topography_source"] == {"name": "EMOD", "path": "/data/emod.nc"}
        # Forge-level keys never reach rt.Grid.
        assert "topography_path" not in parent_kw and "topography_path" not in self_kw
        assert "topography_path" not in builder.grid_kwargs_parent
        # ensure_source_data drop set: EMOD is only ever used via an explicit
        # path -> dropped; SRTM15 relies on the conventional location -> kept.
        assert builder._explicit_path_topography_names() == {"EMOD"}

    def test_parent_path_only_inherits_domain_dataset_name(
        self, minimal_cstar_spec_builder_args, mock_grid, tmp_path
    ):
        cfg = self._cfg(
            minimal_cstar_spec_builder_args,
            {"topography_path": "/data/emod_west_tile.nc"},
        )
        builder, parent_kw, self_kw, mock_sd = self._build(cfg, tmp_path, mock_grid)

        assert parent_kw["topography_source"] == {
            "name": "EMOD",
            "path": "/data/emod_west_tile.nc",
        }
        assert self_kw["topography_source"] == {"name": "EMOD", "path": "/data/emod.nc"}
        mock_sd.assert_not_called()
        assert (
            "SRTM15" not in cfg.datasets
        )  # nothing new noted for a path-only override
        assert builder._explicit_path_topography_names() == {"EMOD"}

    def test_parent_without_keys_inherits_both_as_before(
        self, minimal_cstar_spec_builder_args, mock_grid, tmp_path
    ):
        cfg = self._cfg(minimal_cstar_spec_builder_args, {})
        _builder, parent_kw, self_kw, _ = self._build(cfg, tmp_path, mock_grid)
        assert (
            parent_kw["topography_source"]
            == self_kw["topography_source"]
            == {
                "name": "EMOD",
                "path": "/data/emod.nc",
            }
        )

    def test_domain_source_without_path_is_not_dropped_when_parent_has_path(
        self, minimal_cstar_spec_builder_args, mock_grid, tmp_path
    ):
        """Domain EMOD relies on the conventional cache location while the parent
        reads EMOD from an explicit file: EMOD must stay in the
        ensure_source_data pass (one use still needs the conventional path).
        """
        cfg = self._cfg(
            minimal_cstar_spec_builder_args,
            {"topography_path": "/data/emod_west_tile.nc"},
            topo_path=None,
        )
        staged = tmp_path / "EMOD" / "EMODnet.nc"
        builder, parent_kw, self_kw, _ = self._build(cfg, tmp_path, mock_grid, staged)
        assert self_kw["topography_source"] == {"name": "EMOD", "path": str(staged)}
        assert parent_kw["topography_source"]["path"] == "/data/emod_west_tile.nc"
        assert builder._explicit_path_topography_names() == set()

    def test_etopo5_parent_gets_no_topography_key(
        self, minimal_cstar_spec_builder_args, mock_grid, tmp_path
    ):
        cfg = self._cfg(
            minimal_cstar_spec_builder_args, {"topography_source": "ETOPO5"}
        )
        _b, parent_kw, self_kw, mock_sd = self._build(cfg, tmp_path, mock_grid)
        assert "topography_source" not in parent_kw  # roms-tools fetches ETOPO5
        assert self_kw["topography_source"]["name"] == "EMOD"
        mock_sd.assert_not_called()


class TestGridBuildErrorLabels:
    """The executor builds up to three grids (parent / this / child) against the
    same topography; roms-tools' "NaN values found in regridded topography"
    message doesn't say which one fell outside the dataset. The executor re-raises
    naming the grid, its kwargs and an approximate footprint.
    """

    _TOPO_NAN_MSG = (
        "NaN values found in regridded topography. This likely occurs because the "
        "ROMS grid, including a small safety margin for interpolation, is not fully "
        "contained within the topography dataset's longitude/latitude range."
    )

    def test_parent_grid_nan_failure_names_the_parent(
        self, mock_grid, minimal_cstar_spec_builder_args, tmp_path
    ):
        parent_kwargs = {
            "nx": 512,
            "ny": 384,
            "size_x": 384.0,
            "size_y": 288.0,
            "center_lon": -22.6,
            "center_lat": 63.55,
            "rot": 0.0,
            "N": 60,
            "theta_s": 5.0,
            "theta_b": 2.0,
            "hc": 300.0,
        }
        args = minimal_cstar_spec_builder_args
        cfg = build_forge_blueprint(
            model_path=_MODEL_PATH,
            grid_name=args["grid_name"],
            grid_kwargs=args["grid_kwargs"],
            grid_kwargs_parent=parent_kwargs,
            open_boundaries=args["open_boundaries"].model_dump(),
            partitioning=args["partitioning"].model_dump(),
            start_date=args["start_date"],
            end_date=args["end_date"],
            dt=7200,
            forcing_inputs=_FORCING_INPUTS,
            output_settings=_OUTPUT_SETTINGS,
            topography_source="EMOD",
            topography_path="/data/EMODnet_C2.nc",
        )

        def _grid(**kwargs):
            if kwargs.get("nx") == parent_kwargs["nx"]:
                raise ValueError(self._TOPO_NAN_MSG)
            return _create_grid_mock()

        mock_grid.side_effect = _grid
        host = HostPaths(
            working_dir=tmp_path, source_data_cache=tmp_path, system="test"
        )

        # model_post_init runs inside pydantic validation, so the ValueError
        # surfaces as a ValidationError (exactly as in the user-facing report).
        with pytest.raises(ValidationError) as excinfo:
            ForgeExecutor.from_forge_blueprint(cfg, host=host)

        msg = str(excinfo.value)
        assert "parent grid (domain.grid_kwargs_parent)" in msg
        assert self._TOPO_NAN_MSG in msg  # roms-tools' own text is preserved
        assert "size_x=384.0" in msg and "center_lon=-22.6" in msg
        assert "EMODnet_C2.nc" in msg
        # Footprint: 192 km at 63.55N is ~3.9 deg of longitude -> west edge ~ -26.5
        assert "approx. footprint lon [-26.4" in msg or "lon [-26.5" in msg

    @pytest.mark.parametrize(
        "message",
        [
            "The custom topography data does not cover",
            "Selected latitude range does not intersect with dataset.",
            "The points of the custom scattered data provided near the grid domain "
            "do not span an area (they lie on a line or coincide)",
        ],
    )
    @pytest.mark.parametrize(
        ("label", "parent", "children", "named"),
        [
            ("self", None, {}, "grid"),
            ("self", {"nx": 9}, {}, "main grid"),
            ("self", None, {"inner": {}}, "main grid"),
            ("child inner", None, {"inner": {}}, "child inner"),
        ],
    )
    def test_topography_failure_names_the_grid(
        self, mock_grid, label, parent, children, named, message
    ):
        """A grid its topography data does not cover, or custom points that cannot
        be interpolated, is named too.
        """
        mock_grid.side_effect = ValueError(message)
        executor = SimpleNamespace(
            verbose=False, grid_kwargs_parent=parent, children=children
        )
        with pytest.raises(ValueError, match=rf"^Building {named} (\(|failed)"):
            ForgeExecutor._build_grid(executor, label, {})

    @pytest.mark.parametrize(
        ("name", "message", "advised"),
        [
            # custom scattered points: roms-tools states the rule itself
            ("custom", "The custom topography data does not cover the grid", False),
            (
                "custom",
                "The points ... do not span an area (they lie on a line)",
                False,
            ),
            # a gridded custom file fails like a named dataset
            (
                "custom",
                "Selected longitude range does not intersect with dataset.",
                True,
            ),
            ("custom", "NaN values found in regridded topography", True),
            ("EMOD", "NaN values found in regridded topography", True),
        ],
    )
    def test_coverage_advice_unless_roms_tools_explains_it(
        self, mock_grid, name, message, advised
    ):
        """Forge's coverage advice is left out only where roms-tools' own message
        already says what is wrong with custom scattered points.
        """
        mock_grid.side_effect = ValueError(message)
        executor = SimpleNamespace(verbose=False, grid_kwargs_parent=None, children={})
        topo = {"topography_source": {"name": name, "path": "/data/topo.nc"}}
        with pytest.raises(ValueError) as ei:
            ForgeExecutor._build_grid(executor, "self", topo)
        assert ("must lie fully inside" in str(ei.value)) is advised
        assert "A nested parent/child grid can name" in str(ei.value)

    def test_unrelated_grid_valueerror_passes_through_unchanged(
        self, mock_grid, minimal_cstar_spec_builder_args, tmp_path
    ):
        args = minimal_cstar_spec_builder_args
        cfg = build_forge_blueprint(
            model_path=_MODEL_PATH,
            grid_name=args["grid_name"],
            grid_kwargs=args["grid_kwargs"],
            open_boundaries=args["open_boundaries"].model_dump(),
            partitioning=args["partitioning"].model_dump(),
            start_date=args["start_date"],
            end_date=args["end_date"],
            dt=7200,
            forcing_inputs=_FORCING_INPUTS,
            output_settings=_OUTPUT_SETTINGS,
        )
        mock_grid.side_effect = ValueError("something else entirely")
        host = HostPaths(
            working_dir=tmp_path, source_data_cache=tmp_path, system="test"
        )

        with pytest.raises(ValidationError, match="something else entirely") as ei:
            ForgeExecutor.from_forge_blueprint(cfg, host=host)
        assert "Building " not in str(ei.value)  # not re-labelled


class TestGridKwargsForgeKeys:
    """grid_kwargs keys that are Forge's, not ``rt.Grid``'s, never reach it.

    A ``verbose`` key (the bundled hvalfjordur-0 and ccs-12km DomainSpecs carried
    ``verbose: true``) once reached ``rt.Grid(**grid_kwargs,
    verbose=self.verbose)`` as a second ``verbose`` and failed the executor build
    with a TypeError; the executor's own flag wins. A ``metadata`` block (the
    bundled GoA-10th_deg and NEP-4th_deg carried one) reached ``rt.Grid`` on every
    path that builds this grid from its own grid_kwargs unfiltered.
    """

    _PARENT: ClassVar[dict] = {
        "nx": 20,
        "ny": 20,
        "size_x": 2000,
        "size_y": 2000,
        "center_lon": 0,
        "center_lat": 55,
        "rot": 0,
        "N": 3,
        "theta_s": 5.0,
        "theta_b": 2.0,
        "hc": 250.0,
    }
    _CHILD: ClassVar[dict] = {
        "nx": 2,
        "ny": 2,
        "size_x": 100,
        "size_y": 100,
        "center_lon": 0,
        "center_lat": 55,
        "rot": 10,
        "N": 4,
        "theta_s": 6.0,
        "theta_b": 3.0,
        "hc": 200.0,
    }

    @pytest.mark.parametrize(
        ("file_verbose", "flag"), [(True, False), (False, True)], ids=["on", "off"]
    )
    def test_domain_grid_kwargs_verbose_yields_to_the_flag(
        self, mock_grid, minimal_cstar_spec_builder_args, tmp_path, file_verbose, flag
    ):
        args = minimal_cstar_spec_builder_args
        cfg = build_forge_blueprint(
            model_path=_MODEL_PATH,
            grid_name=args["grid_name"],
            grid_kwargs={**args["grid_kwargs"], "verbose": file_verbose},
            open_boundaries=args["open_boundaries"].model_dump(),
            partitioning=args["partitioning"].model_dump(),
            start_date=args["start_date"],
            end_date=args["end_date"],
            dt=7200,
            forcing_inputs=_FORCING_INPUTS,
            output_settings=_OUTPUT_SETTINGS,
        )
        host = HostPaths(
            working_dir=tmp_path, source_data_cache=tmp_path, system="test"
        )

        ForgeExecutor.from_forge_blueprint(cfg, host=host, verbose=flag)

        (call,) = mock_grid.call_args_list
        assert call.kwargs["verbose"] is flag
        assert call.kwargs["nx"] == args["grid_kwargs"]["nx"]

    def test_nested_grid_kwargs_verbose_yields_to_the_flag(
        self, mock_grid, minimal_cstar_spec_builder_args, tmp_path
    ):
        """Parent, this grid and child each carry ``verbose: true``; all three
        rt.Grid calls get the executor's ``verbose=False``.
        """
        args = minimal_cstar_spec_builder_args
        cfg = build_forge_blueprint(
            model_path=_MODEL_PATH,
            grid_name=args["grid_name"],
            grid_kwargs={**args["grid_kwargs"], "verbose": True},
            grid_kwargs_parent={**self._PARENT, "verbose": True},
            children={"child": {"grid_kwargs": {**self._CHILD, "verbose": True}}},
            open_boundaries=args["open_boundaries"].model_dump(),
            partitioning=args["partitioning"].model_dump(),
            start_date=args["start_date"],
            end_date=args["end_date"],
            dt=7200,
            forcing_inputs=_FORCING_INPUTS,
            output_settings=_OUTPUT_SETTINGS,
        )
        host = HostPaths(
            working_dir=tmp_path, source_data_cache=tmp_path, system="test"
        )

        with patch(
            "cstar.applications.forge.executor.rt.align_grids",
            return_value=_create_grid_mock(),
        ):
            ForgeExecutor.from_forge_blueprint(cfg, host=host)

        built_nx = [c.kwargs["nx"] for c in mock_grid.call_args_list]
        assert built_nx == [
            self._PARENT["nx"],
            self._CHILD["nx"],
            args["grid_kwargs"]["nx"],
        ]
        assert [c.kwargs["verbose"] for c in mock_grid.call_args_list] == [False] * 3

    @pytest.mark.parametrize("has_child", [False, True], ids=["alone", "with-child"])
    def test_domain_grid_kwargs_metadata_never_reaches_rt_grid(
        self, mock_grid, minimal_cstar_spec_builder_args, tmp_path, has_child
    ):
        """This grid's own ``metadata`` (a wizard save of GoA-10th_deg keeps it)
        is left out of ``rt.Grid`` with no nesting and as a child's parent, the
        two paths that passed this grid's grid_kwargs through unfiltered.
        """
        args = minimal_cstar_spec_builder_args
        nesting: dict = (
            {"children": {"child": {"grid_kwargs": self._CHILD}}} if has_child else {}
        )
        cfg = build_forge_blueprint(
            model_path=_MODEL_PATH,
            grid_name=args["grid_name"],
            grid_kwargs={
                **args["grid_kwargs"],
                "metadata": {"prefix": "child", "period": 3600.0},
            },
            open_boundaries=args["open_boundaries"].model_dump(),
            partitioning=args["partitioning"].model_dump(),
            start_date=args["start_date"],
            end_date=args["end_date"],
            dt=7200,
            forcing_inputs=_FORCING_INPUTS,
            output_settings=_OUTPUT_SETTINGS,
            **nesting,
        )
        host = HostPaths(
            working_dir=tmp_path, source_data_cache=tmp_path, system="test"
        )

        with patch(
            "cstar.applications.forge.executor.rt.align_grids",
            return_value=_create_grid_mock(),
        ):
            ForgeExecutor.from_forge_blueprint(cfg, host=host)

        calls = mock_grid.call_args_list
        assert [c.kwargs["nx"] for c in calls][-1] == args["grid_kwargs"]["nx"]
        assert len(calls) == (2 if has_child else 1)
        assert not [c.kwargs for c in calls if "metadata" in c.kwargs]

    def test_nest_period_reaches_the_executor(
        self, mock_grid, minimal_cstar_spec_builder_args, tmp_path
    ):
        """``domain.nest_period`` reaches the executor as the one period: the
        namelist's ``extract_period`` and the one given to ``make_nesting_info``.
        """
        args = minimal_cstar_spec_builder_args
        cfg = build_forge_blueprint(
            model_path=_MODEL_PATH,
            grid_name=args["grid_name"],
            grid_kwargs=args["grid_kwargs"],
            children={"child": {"grid_kwargs": self._CHILD}},
            nest_period=1800.0,
            open_boundaries=args["open_boundaries"].model_dump(),
            partitioning=args["partitioning"].model_dump(),
            start_date=args["start_date"],
            end_date=args["end_date"],
            dt=7200,
            forcing_inputs=_FORCING_INPUTS,
            output_settings=_OUTPUT_SETTINGS,
        )
        host = HostPaths(
            working_dir=tmp_path, source_data_cache=tmp_path, system="test"
        )

        with patch(
            "cstar.applications.forge.executor.rt.align_grids",
            return_value=_create_grid_mock(),
        ):
            builder = ForgeExecutor.from_forge_blueprint(cfg, host=host)

        assert builder.nest_period == 1800.0
        assert (
            builder.nest_period == cfg.model_settings["extract_data"]["extract_period"]
        )


class TestChildOpenBoundaries:
    """A child's open sides follow its grid after alignment to the parent (what
    the parent's make_nesting_info extracts), not the blueprint.
    """

    def _build(self, args, tmp_path, *, open_boundaries, grid_kwargs_parent=None):
        cfg = build_forge_blueprint(
            model_path=_MODEL_PATH,
            grid_name=args["grid_name"],
            grid_kwargs=args["grid_kwargs"],
            grid_kwargs_parent=grid_kwargs_parent,
            open_boundaries=open_boundaries,
            partitioning=args["partitioning"].model_dump(),
            start_date=args["start_date"],
            end_date=args["end_date"],
            dt=7200,
            forcing_inputs=_FORCING_INPUTS,
            output_settings=_OUTPUT_SETTINGS,
        )
        mask = np.ones((4, 4))
        mask[:, -1] = 0
        aligned = _create_grid_mock()
        aligned.ds = {"mask_rho": xr.DataArray(mask, dims=("eta_rho", "xi_rho"))}
        host = HostPaths(
            working_dir=tmp_path, source_data_cache=tmp_path, system="test"
        )
        with patch(
            "cstar.applications.forge.executor.rt.align_grids", return_value=aligned
        ):
            return ForgeExecutor.from_forge_blueprint(cfg, host=host)

    def test_child_closes_an_all_land_side(
        self, minimal_cstar_spec_builder_args, tmp_path, caplog
    ):
        all_open = dict.fromkeys(("north", "south", "east", "west"), True)
        with caplog.at_level(logging.WARNING):
            builder = self._build(
                minimal_cstar_spec_builder_args,
                tmp_path,
                open_boundaries=all_open,
                grid_kwargs_parent=TestGridKwargsForgeKeys._PARENT,
            )
        assert builder.open_boundaries.model_dump() == {**all_open, "east": False}
        cppdefs = builder._settings_compile_time["cppdefs"]
        assert cppdefs["obc_east"] is False
        assert cppdefs["obc_west"] is True
        assert "open_boundaries of child domain" in caplog.text

    def test_non_child_keeps_the_blueprint(
        self, minimal_cstar_spec_builder_args, tmp_path
    ):
        sides = {"north": True, "south": True, "east": False, "west": False}
        builder = self._build(
            minimal_cstar_spec_builder_args, tmp_path, open_boundaries=sides
        )
        assert builder.open_boundaries.model_dump() == sides
        assert builder._settings_compile_time["cppdefs"]["obc_north"] is True
        assert builder._settings_compile_time["cppdefs"]["obc_east"] is False


class TestForgeExecutorGetDs:
    """Tests for the get_ds method."""

    def test_get_ds_grid_from_ucla_roms_blueprint(
        self,
        minimal_cstar_spec_builder_args,
        sample_runtime_params,
        tmp_path,
    ):
        """Test getting grid dataset from blueprint."""
        # Create a mock dataset file
        test_file = tmp_path / "test_grid.nc"
        test_file.touch()

        ic_file = tmp_path / "ic.nc"
        ic_file.touch()
        boundary_file = tmp_path / "boundary.nc"
        boundary_file.touch()
        surface_file = tmp_path / "surface.nc"
        surface_file.touch()

        builder = _make_builder(minimal_cstar_spec_builder_args)

        grid_dataset = cstar_models.Dataset(
            data=[Resource(location=str(test_file), partitioned=False)]
        )
        ucla_roms_blueprint = cstar_models.UclaRomsBlueprint(
            name="test",
            description="Test",
            valid_start_date=datetime(2012, 1, 1),
            valid_end_date=datetime(2012, 1, 2),
            code=builder.ucla_roms_blueprint.code,
            grid=grid_dataset,
            initial_conditions=cstar_models.Dataset(
                data=[Resource(location=str(ic_file), partitioned=False)]
            ),
            forcing=cstar_models.ForcingConfiguration(
                boundary=cstar_models.Dataset(
                    data=[Resource(location=str(boundary_file), partitioned=False)]
                ),
                surface=cstar_models.Dataset(
                    data=[Resource(location=str(surface_file), partitioned=False)]
                ),
            ),
            partitioning=minimal_cstar_spec_builder_args["partitioning"],
            runtime_params=sample_runtime_params,
        )
        builder.ucla_roms_blueprint = ucla_roms_blueprint

        with patch("cstar.applications.forge.executor.xr.open_dataset") as mock_open:
            mock_ds = MagicMock(spec=xr.Dataset)
            mock_open.return_value = mock_ds

            result = builder.get_ds("grid", from_file=False)

            # get_ds returns a list of datasets
            assert isinstance(result, list)
            assert len(result) == 1
            assert result[0] == mock_ds
            mock_open.assert_called_once_with(str(test_file), decode_timedelta=False)

    def test_get_ds_returns_none_when_ucla_roms_blueprint_none(
        self, minimal_cstar_spec_builder_args
    ):
        """Test that get_ds returns None when blueprint is None."""
        builder = _make_builder(minimal_cstar_spec_builder_args)
        builder.ucla_roms_blueprint = None

        result = builder.get_ds("grid", from_file=False)
        assert result is None

    def test_get_ds_returns_none_when_field_not_found(
        self, minimal_cstar_spec_builder_args
    ):
        """Test that get_ds returns None when field doesn't exist."""
        builder = _make_builder(minimal_cstar_spec_builder_args)

        result = builder.get_ds("nonexistent_field", from_file=False)
        assert result is None

    def test_get_ds_forcing_surface(
        self,
        minimal_cstar_spec_builder_args,
        sample_runtime_params,
        tmp_path,
    ):
        """Test getting forcing.surface dataset."""
        test_file = tmp_path / "test_surface.nc"
        test_file.touch()
        grid_file = tmp_path / "grid.nc"
        grid_file.touch()
        ic_file = tmp_path / "ic.nc"
        ic_file.touch()
        boundary_file = tmp_path / "boundary.nc"
        boundary_file.touch()

        builder = _make_builder(minimal_cstar_spec_builder_args)

        surface_dataset = cstar_models.Dataset(
            data=[Resource(location=str(test_file), partitioned=False)]
        )
        ucla_roms_blueprint = cstar_models.UclaRomsBlueprint(
            name="test",
            description="Test",
            valid_start_date=datetime(2012, 1, 1),
            valid_end_date=datetime(2012, 1, 2),
            code=builder.ucla_roms_blueprint.code,
            grid=cstar_models.Dataset(
                data=[Resource(location=str(grid_file), partitioned=False)]
            ),
            initial_conditions=cstar_models.Dataset(
                data=[Resource(location=str(ic_file), partitioned=False)]
            ),
            forcing=cstar_models.ForcingConfiguration(
                boundary=cstar_models.Dataset(
                    data=[Resource(location=str(boundary_file), partitioned=False)]
                ),
                surface=surface_dataset,
            ),
            partitioning=minimal_cstar_spec_builder_args["partitioning"],
            runtime_params=sample_runtime_params,
        )
        builder.ucla_roms_blueprint = ucla_roms_blueprint

        with patch("cstar.applications.forge.executor.xr.open_dataset") as mock_open:
            mock_ds = MagicMock(spec=xr.Dataset)
            mock_open.return_value = mock_ds

            result = builder.get_ds("forcing.surface", from_file=False)

            assert isinstance(result, list)
            assert len(result) == 1
            assert result[0] == mock_ds
            mock_open.assert_called_once_with(str(test_file), decode_timedelta=False)


class TestForgeExecutorEnsureSourceData:
    """Tests for the ensure_source_data method."""

    def test_ensure_source_data_raises_when_grid_none(
        self, minimal_cstar_spec_builder_args
    ):
        """Test that ensure_source_data raises when grid is None."""
        builder = _make_builder(minimal_cstar_spec_builder_args)
        builder.grid = None

        with pytest.raises(RuntimeError) as exc_info:
            builder.ensure_source_data()
        assert "Grid must be created" in str(exc_info.value)

    def test_ensure_source_data_calls_source_data_prepare_all(
        self, minimal_cstar_spec_builder_args
    ):
        """Test that ensure_source_data calls SourceDatasets.prepare_all."""
        with patch(
            "cstar.applications.forge.executor.source_datasets.SourceDatasets"
        ) as mock_source_data_class:
            mock_source_data_instance = MagicMock()
            mock_source_data_class.return_value = mock_source_data_instance
            mock_source_data_instance.prepare_all.return_value = (
                mock_source_data_instance
            )

            builder = _make_builder(minimal_cstar_spec_builder_args)
            builder.ensure_source_data()

            mock_source_data_class.assert_called_once()
            mock_source_data_instance.prepare_all.assert_called_once_with(
                include_streamable=False
            )


class TestForgeExecutorGenerateInputs:
    """Tests for the generate_inputs method."""

    def test_generate_inputs_raises_when_ucla_roms_blueprint_none(
        self, minimal_cstar_spec_builder_args
    ):
        """Test that generate_inputs raises when blueprint is None."""
        builder = _make_builder(minimal_cstar_spec_builder_args)
        builder.ucla_roms_blueprint = None

        with pytest.raises(RuntimeError) as exc_info:
            builder.generate_inputs()
        assert "Blueprint must be initialized" in str(exc_info.value)


class TestForgeExecutorBuildAndRun:
    """Tests for configure_build."""

    def test_configure_build_refuses_missing_compile_time_templates(
        self, minimal_cstar_spec_builder_args
    ):
        """A pre-0.17 tier with no compile-time templates stops before rendering.

        ``model_copy`` skips the validation that refuses this at load time, which is
        how the backstop in ``configure_build`` is reached.
        """
        builder = _make_builder(minimal_cstar_spec_builder_args)
        builder.code_spec = builder.code_spec.model_copy(
            update={"templates_compile_time": None}
        )

        with (
            patch(
                "cstar.applications.forge.executor.render_roms_settings"
            ) as mock_render,
            patch("cstar.applications.forge.executor.write_roms_namelist"),
            pytest.raises(ValueError, match="templates_compile_time is required"),
        ):
            builder.configure_build()
        mock_render.assert_not_called()

    def test_build_updates_compile_time_location(self, minimal_cstar_spec_builder_args):
        """Test that configure_build() updates compile_time.location in blueprint."""
        builder = _make_builder(minimal_cstar_spec_builder_args)

        expected_code_output_dir = builder.compile_time_code_dir
        expected_location = str(expected_code_output_dir.resolve())

        with (
            patch(
                "cstar.applications.forge.executor.render_roms_settings"
            ) as mock_render,
            patch("cstar.applications.forge.executor.write_roms_namelist"),
        ):
            mock_render.return_value = {
                "location": expected_location,
                "filter": {"files": ["test.opt"]},
                "branch": "main",
            }

            builder.configure_build()

            assert builder.ucla_roms_blueprint is not None
            assert builder.ucla_roms_blueprint.code is not None
            assert builder.ucla_roms_blueprint.code.compile_time is not None
            assert (
                builder.ucla_roms_blueprint.code.compile_time.location
                == expected_location
            )

    def test_build_persists_ucla_roms_blueprint(self, minimal_cstar_spec_builder_args):
        """Test that configure_build() persists the blueprint to file -- the only
        time the executor writes it to disk.
        """
        builder = _make_builder(minimal_cstar_spec_builder_args)

        # Nothing is persisted before configure_build() runs.
        assert not builder.path_ucla_roms_blueprint().exists()

        with (
            patch(
                "cstar.applications.forge.executor.render_roms_settings"
            ) as mock_render,
            patch("cstar.applications.forge.executor.write_roms_namelist"),
        ):
            mock_render.return_value = {
                "location": str(builder.compile_time_code_dir),
                "filter": {"files": ["test.opt"]},
                "branch": "main",
            }

            builder.configure_build()

            expected_bp_path = builder.path_ucla_roms_blueprint()
            assert expected_bp_path.exists()

            with open(expected_bp_path) as f:
                ucla_roms_blueprint_data = yaml.safe_load(f)
                assert ucla_roms_blueprint_data is not None
                assert "code" in ucla_roms_blueprint_data
                assert "compile_time" in ucla_roms_blueprint_data["code"]
                assert "location" in ucla_roms_blueprint_data["code"]["compile_time"]

    def test_emitted_blueprint_leaves_working_dir_unset(
        self, minimal_cstar_spec_builder_args
    ):
        """The ucla_roms blueprint carries no ``working_dir``, in memory or on disk,
        so C-Star places the run under its own default or the workplan step directory.
        """
        builder = _make_builder(minimal_cstar_spec_builder_args)

        with (
            patch(
                "cstar.applications.forge.executor.render_roms_settings"
            ) as mock_render,
            patch("cstar.applications.forge.executor.write_roms_namelist"),
        ):
            mock_render.return_value = {
                "location": str(builder.compile_time_code_dir),
                "filter": {"files": ["test.opt"]},
                "branch": "main",
            }
            builder.configure_build()

        assert builder.ucla_roms_blueprint.working_dir is None
        emitted = yaml.safe_load(builder.path_ucla_roms_blueprint().read_text())
        assert "working_dir" not in emitted

    def test_configure_build_writes_exactly_one_blueprint_and_sidecar(
        self, minimal_cstar_spec_builder_args
    ):
        """No preconfig/postconfig/run stage artifacts are ever written -- the
        stages concept is gone. `ucla_roms_blueprint_dir` holds exactly one
        `B_{name}.yaml` and one `settings_B_{name}.yaml` after configure_build().
        """
        builder = _make_builder(minimal_cstar_spec_builder_args)

        with (
            patch(
                "cstar.applications.forge.executor.render_roms_settings"
            ) as mock_render,
            patch("cstar.applications.forge.executor.write_roms_namelist"),
        ):
            mock_render.return_value = {
                "location": str(builder.compile_time_code_dir),
                "filter": {"files": ["test.opt"]},
                "branch": "main",
            }
            builder.configure_build()

        bp_files = sorted(builder.ucla_roms_blueprint_dir.glob("B_*.yaml"))
        settings_files = sorted(
            builder.ucla_roms_blueprint_dir.glob("settings_B_*.yaml")
        )
        assert bp_files == [builder.path_ucla_roms_blueprint()]
        assert settings_files == [
            builder.path_ucla_roms_blueprint().parent
            / f"settings_{builder.path_ucla_roms_blueprint().name}"
        ]
        for suffix in ("_preconfig", "_postconfig", "_run"):
            assert suffix not in bp_files[0].name

    def test_build_stages_compile_time_templates(self, minimal_cstar_spec_builder_args):
        """configure_build() stages the compile-time templates (via C-Star
        AdditionalCode) and renders from that staged directory.
        """
        builder = _make_builder(minimal_cstar_spec_builder_args)

        with (
            patch(
                "cstar.applications.forge.executor.render_roms_settings"
            ) as mock_render,
            patch("cstar.applications.forge.executor.write_roms_namelist"),
        ):
            mock_render.return_value = {
                "location": str(builder.compile_time_code_dir),
                "filter": {"files": ["test.opt"]},
                "branch": "main",
            }

            builder.configure_build()

            assert mock_render.called
            compile_time_calls = [
                call
                for call in mock_render.call_args_list
                if "compile_time" in str(call.kwargs.get("template_dir", ""))
            ]
            assert len(compile_time_calls) > 0
            template_dir = compile_time_calls[0].kwargs.get("template_dir")
            assert template_dir is not None
            assert "templates" in str(template_dir)
            # Staging really ran (offline, from the working tree): the template file
            # was materialized into the staged directory.
            assert (Path(template_dir) / "cppdefs.opt.j2").exists()

    @pytest.mark.real_template_staging
    def test_stage_templates_uses_bundled_fast_path_when_hashes_match(
        self, minimal_cstar_spec_builder_args
    ):
        """When a ModelSpec's authored ``file_hashes`` match the bundled copy --
        true for ``cson_roms-marbl_v0.1``'s run-time stage (``marbl_in`` is
        identical across both pinned forge commits; see
        ``test_bundled_modelspec_fast_path_eligibility_by_stage`` in
        test_forge_blueprint.py for the full per-ModelSpec/stage matrix) --
        staging copies directly from
        ``cstar/additional_files/templates/forge/<stage>`` and never constructs
        :class:`AdditionalCode`, no git fetch. ``real_template_staging`` opts out
        of the offline fixture so this exercises the real fast-path check, not
        the working-tree redirect.
        """
        builder = _make_builder(minimal_cstar_spec_builder_args)
        repo = builder.code_spec.templates_run_time
        assert repo.file_hashes, "sanity: ModelSpec should have authored hashes"

        with patch("cstar.applications.forge.executor.AdditionalCode") as mock_ac:
            template_dir = builder._stage_templates("run_time")

        mock_ac.assert_not_called()
        assert (template_dir / "marbl_in").exists()

    def test_stage_templates_falls_back_to_additional_code_when_hashes_empty(
        self, minimal_cstar_spec_builder_args
    ):
        """Empty ``file_hashes`` (old blueprints, or no matching bundled copy at
        resolve time) stages exactly as before this fast path existed: via
        :class:`AdditionalCode`, with no verification.
        """
        builder = _make_builder(minimal_cstar_spec_builder_args)
        builder.code_spec = builder.code_spec.model_copy(
            update={
                "templates_compile_time": builder.code_spec.templates_compile_time.model_copy(
                    update={"file_hashes": {}}
                )
            }
        )

        with patch("cstar.applications.forge.executor.AdditionalCode") as mock_ac:
            mock_ac.return_value.get.side_effect = lambda local_dir: (
                Path(local_dir).mkdir(parents=True, exist_ok=True),
                (Path(local_dir) / "cppdefs.opt.j2").write_text("staged"),
            )
            template_dir = builder._stage_templates("compile_time")

        mock_ac.assert_called_once()
        assert (template_dir / "cppdefs.opt.j2").read_text() == "staged"

    @pytest.mark.real_template_staging
    def test_stage_templates_raises_on_fetched_content_mismatch(
        self, minimal_cstar_spec_builder_args
    ):
        """If ``file_hashes`` is non-empty but the bundled copy doesn't match
        (forcing the ``AdditionalCode`` fetch path), a fetched file's content that
        doesn't match the pinned hash raises ``ValueError`` naming the file and
        both digests -- the blueprint pins template content the fetched commit
        doesn't match. ``real_template_staging`` opts out of the offline
        fixture's ``_verify_template_hashes`` no-op so this exercises the real
        check.
        """
        builder = _make_builder(minimal_cstar_spec_builder_args)
        # Every bundled ModelSpec now pins the commit whose templates are bundled,
        # so the fast path would fire; hide the bundled copy (as an installed-only
        # environment would) to force the AdditionalCode fetch path below.
        assert builder.code_spec.templates_compile_time.file_hashes

        with (
            patch(
                "cstar.applications.forge.executor.bundled_template_dir",
                return_value=None,
            ),
            patch("cstar.applications.forge.executor.AdditionalCode") as mock_ac,
        ):
            mock_ac.return_value.get.side_effect = lambda local_dir: (
                Path(local_dir).mkdir(parents=True, exist_ok=True),
                (Path(local_dir) / "cppdefs.opt.j2").write_text(
                    "not the pinned content"
                ),
            )
            with pytest.raises(ValueError, match="cppdefs.opt.j2"):
                builder._stage_templates("compile_time")

    @pytest.mark.real_template_staging
    def test_stage_templates_cache_miss_then_hit(self, minimal_cstar_spec_builder_args):
        """A commit pin with authored ``file_hashes`` fetches via
        ``AdditionalCode`` on a cache miss and populates the staging cache; a
        second ``_stage_templates`` call for the same pin (a fresh working
        directory, as a second run would have) copies from the cache instead of
        fetching again -- ``AdditionalCode`` is constructed exactly once across
        both calls.
        """
        builder = _make_builder(minimal_cstar_spec_builder_args)
        stage = "compile_time"
        repo = builder.code_spec.templates_compile_time
        assert repo.commit and repo.file_hashes
        real_bundled = bundled_template_dir(repo.directory)
        assert real_bundled is not None
        cache_dir = builder._template_cache_dir(stage)
        assert cache_dir is not None

        def _fake_get(local_dir):
            Path(local_dir).mkdir(parents=True, exist_ok=True)
            for f in repo.files:
                (Path(local_dir) / f).write_bytes((real_bundled / f).read_bytes())

        with (
            patch(
                "cstar.applications.forge.executor.bundled_template_dir",
                return_value=None,
            ),
            patch("cstar.applications.forge.executor.AdditionalCode") as mock_ac,
        ):
            mock_ac.return_value.get.side_effect = _fake_get
            first = builder._stage_templates(stage)
            assert mock_ac.call_count == 1
            second = builder._stage_templates(stage)
            assert mock_ac.call_count == 1  # served from cache, not re-fetched

        for d in (first, second):
            assert (d / repo.files[0]).read_bytes() == (
                real_bundled / repo.files[0]
            ).read_bytes()
        assert (cache_dir / repo.files[0]).read_bytes() == (
            real_bundled / repo.files[0]
        ).read_bytes()

    @pytest.mark.real_template_staging
    def test_stage_templates_cache_corruption_triggers_refetch(
        self, minimal_cstar_spec_builder_args
    ):
        """A cache entry whose content no longer matches the blueprint's
        ``file_hashes`` -- corrupted, or left partial by an interrupted earlier
        run -- is treated as a miss: re-fetched via ``AdditionalCode`` rather
        than trusted, and the entry is overwritten with the fresh, verified
        content instead of being left mixed with stale files.
        """
        builder = _make_builder(minimal_cstar_spec_builder_args)
        stage = "compile_time"
        repo = builder.code_spec.templates_compile_time
        real_bundled = bundled_template_dir(repo.directory)
        assert real_bundled is not None
        cache_dir = builder._template_cache_dir(stage)
        assert cache_dir is not None

        cache_dir.mkdir(parents=True)
        for f in repo.files:
            (cache_dir / f).write_text("corrupted, not the pinned content")

        def _fake_get(local_dir):
            Path(local_dir).mkdir(parents=True, exist_ok=True)
            for f in repo.files:
                (Path(local_dir) / f).write_bytes((real_bundled / f).read_bytes())

        with (
            patch(
                "cstar.applications.forge.executor.bundled_template_dir",
                return_value=None,
            ),
            patch("cstar.applications.forge.executor.AdditionalCode") as mock_ac,
        ):
            mock_ac.return_value.get.side_effect = _fake_get
            dest = builder._stage_templates(stage)

        mock_ac.assert_called_once()
        assert (dest / repo.files[0]).read_bytes() == (
            real_bundled / repo.files[0]
        ).read_bytes()
        assert (cache_dir / repo.files[0]).read_bytes() == (
            real_bundled / repo.files[0]
        ).read_bytes()

    @pytest.mark.real_template_staging
    def test_stage_templates_branch_pin_never_cached(
        self, minimal_cstar_spec_builder_args
    ):
        """A branch pin (``commit`` unset, ``branch`` set) is fetched every run
        even when ``file_hashes`` is authored -- a branch's content can move
        without the blueprint changing, so it is never content-addressed enough
        to cache.
        """
        builder = _make_builder(minimal_cstar_spec_builder_args)
        stage = "compile_time"
        repo = builder.code_spec.templates_compile_time
        branch_repo = repo.model_copy(update={"commit": None, "branch": "main"})
        builder.code_spec = builder.code_spec.model_copy(
            update={"templates_compile_time": branch_repo}
        )
        assert builder._template_cache_dir(stage) is None
        real_bundled = bundled_template_dir(repo.directory)
        assert real_bundled is not None

        def _fake_get(local_dir):
            Path(local_dir).mkdir(parents=True, exist_ok=True)
            for f in branch_repo.files:
                (Path(local_dir) / f).write_bytes((real_bundled / f).read_bytes())

        with (
            patch(
                "cstar.applications.forge.executor.bundled_template_dir",
                return_value=None,
            ),
            patch("cstar.applications.forge.executor.AdditionalCode") as mock_ac,
        ):
            mock_ac.return_value.get.side_effect = _fake_get
            builder._stage_templates(stage)
            builder._stage_templates(stage)

        assert mock_ac.call_count == 2  # fetched every run, never cached
        assert not (DirectoryManager.cache_home() / "forge-templates").exists()

    @pytest.mark.real_template_staging
    def test_stage_templates_hashless_pin_never_cached(
        self, minimal_cstar_spec_builder_args
    ):
        """A commit pin with no authored ``file_hashes`` (old blueprints, or a
        ModelSpec that hasn't authored hashes yet) is fetched every run -- there
        is nothing to verify a cache entry against before trusting it.
        """
        builder = _make_builder(minimal_cstar_spec_builder_args)
        stage = "compile_time"
        builder.code_spec = builder.code_spec.model_copy(
            update={
                "templates_compile_time": builder.code_spec.templates_compile_time.model_copy(
                    update={"file_hashes": {}}
                )
            }
        )
        repo = builder.code_spec.templates_compile_time
        assert builder._template_cache_dir(stage) is None
        real_bundled = bundled_template_dir(repo.directory)
        assert real_bundled is not None

        def _fake_get(local_dir):
            Path(local_dir).mkdir(parents=True, exist_ok=True)
            for f in repo.files:
                (Path(local_dir) / f).write_bytes((real_bundled / f).read_bytes())

        with patch("cstar.applications.forge.executor.AdditionalCode") as mock_ac:
            mock_ac.return_value.get.side_effect = _fake_get
            builder._stage_templates(stage)
            builder._stage_templates(stage)

        assert mock_ac.call_count == 2  # fetched every run, never cached
        assert not (DirectoryManager.cache_home() / "forge-templates").exists()

    @pytest.mark.real_template_staging
    def test_stage_templates_survives_unwritable_cache_home(
        self, minimal_cstar_spec_builder_args, tmp_path
    ):
        """A build must not fail just because the staging cache couldn't be
        written (e.g. an over-quota or read-only ``CSTAR_CACHE_HOME`` on a
        shared HPC filesystem): the fetch already verified and staged ``dest``,
        so a failure populating the cache is logged and swallowed, not raised.
        """
        builder = _make_builder(minimal_cstar_spec_builder_args)
        stage = "compile_time"
        repo = builder.code_spec.templates_compile_time
        real_bundled = bundled_template_dir(repo.directory)
        assert real_bundled is not None

        # A regular file where the cache directory needs to go: any attempt to
        # mkdir/write under it raises NotADirectoryError (an OSError).
        unwritable = tmp_path / "not-a-directory"
        unwritable.write_text("")

        def _fake_get(local_dir):
            Path(local_dir).mkdir(parents=True, exist_ok=True)
            for f in repo.files:
                (Path(local_dir) / f).write_bytes((real_bundled / f).read_bytes())

        with (
            patch(
                "cstar.applications.forge.executor.bundled_template_dir",
                return_value=None,
            ),
            patch(
                "cstar.execution.file_system.DirectoryManager.cache_home",
                return_value=unwritable,
            ),
            patch("cstar.applications.forge.executor.AdditionalCode") as mock_ac,
        ):
            mock_ac.return_value.get.side_effect = _fake_get
            dest = builder._stage_templates(stage)

        mock_ac.assert_called_once()
        assert (dest / repo.files[0]).read_bytes() == (
            real_bundled / repo.files[0]
        ).read_bytes()

    @requires_cstar_pio
    def test_build_with_use_pio_emits_code_pio_and_partitioning_use_pio(
        self, minimal_cstar_spec_builder_args
    ):
        """With use_pio, the emitted UclaRomsBlueprint carries code.pio and
        partitioning.use_pio: true.
        """
        builder = _make_builder(minimal_cstar_spec_builder_args, use_pio=True)

        assert builder._use_pio is True

        with (
            patch(
                "cstar.applications.forge.executor.render_roms_settings"
            ) as mock_render,
            patch("cstar.applications.forge.executor.write_roms_namelist"),
        ):
            mock_render.return_value = {
                "location": str(builder.compile_time_code_dir),
                "filter": {"files": ["test.opt"]},
                "branch": "main",
            }

            builder.configure_build()

        bp_path = builder.path_ucla_roms_blueprint()
        with open(bp_path) as f:
            data = yaml.safe_load(f)
        assert data["partitioning"]["use_pio"] is True
        assert data["code"]["pio"]["location"] == (
            "https://github.com/CWorthy-ocean/ParallelIO.git"
        )
        assert data["code"]["pio"]["commit"] == "2.7.1-fork"

    def test_build_without_use_pio_sets_partitioning_use_pio_false(
        self, minimal_cstar_spec_builder_args
    ):
        """Without use_pio, partitioning.use_pio is stamped False and code.pio is
        unset (keeps non-PIO blueprints loadable by main-branch C-Star).
        """
        builder = _make_builder(minimal_cstar_spec_builder_args)

        assert builder._use_pio is False

        with (
            patch(
                "cstar.applications.forge.executor.render_roms_settings"
            ) as mock_render,
            patch("cstar.applications.forge.executor.write_roms_namelist"),
        ):
            mock_render.return_value = {
                "location": str(builder.compile_time_code_dir),
                "filter": {"files": ["test.opt"]},
                "branch": "main",
            }

            builder.configure_build()

        bp_path = builder.path_ucla_roms_blueprint()
        with open(bp_path) as f:
            data = yaml.safe_load(f)
        assert data["partitioning"]["use_pio"] is False
        assert data["code"].get("pio") is None

    @requires_cstar_pio
    def test_build_with_auto_tiling_partitioning_persists_auto_tiling_and_n_cores(
        self, minimal_cstar_spec_builder_args
    ):
        """An auto_tiling partitioning (n_procs_x/y omitted, n_cores set) round-trips
        through configure_build into the persisted YAML, alongside the cppdefs-derived
        partitioning.use_pio it requires.
        """
        builder = _make_builder(
            minimal_cstar_spec_builder_args,
            partitioning={
                "n_procs_x": None,
                "n_procs_y": None,
                "auto_tiling": True,
                "n_cores": 8,
            },
            use_pio=True,
        )

        assert builder._use_pio is True

        with (
            patch(
                "cstar.applications.forge.executor.render_roms_settings"
            ) as mock_render,
            patch("cstar.applications.forge.executor.write_roms_namelist"),
        ):
            mock_render.return_value = {
                "location": str(builder.compile_time_code_dir),
                "filter": {"files": ["test.opt"]},
                "branch": "main",
            }

            builder.configure_build()

        bp_path = builder.path_ucla_roms_blueprint()
        with open(bp_path) as f:
            data = yaml.safe_load(f)
        assert data["partitioning"]["auto_tiling"] is True
        assert data["partitioning"]["n_cores"] == 8
        assert data["partitioning"]["use_pio"] is True
        assert builder.n_procs == 8

    def test_configure_build_does_not_clobber_generated_river_and_tidal_settings(
        self, sample_grid_kwargs, sample_open_boundaries, sample_partitioning
    ):
        """Regression for the §3a bug (docs/dev-notes/forge-blueprint-parameter-audit.md): before
        the fix, ``configure_build``'s overlay applied the *entire* stored
        ``ForgeBlueprint.model_settings`` snapshot on top of whatever ``generate_inputs``
        had just derived from the real generated forcing objects — silently reverting a
        correctly-generated river configuration back to "disabled" and a real tidal
        constituent count back to the merely-declared one.

        Drives the exact real call chain ``process_forge_blueprint`` uses
        (``split_model_settings(cfg)`` -> ``ForgeExecutor.configure_build``), with the
        ``generate_inputs`` step simulated (as input_generator.py's ``_generate_river_forcing``/
        ``_generate_tidal_forcing`` would) rather than actually downloading/generating
        real forcing data.
        """
        from cstar.applications.forge.engine import split_model_settings
        from cstar.applications.forge.resolve import build_forge_blueprint

        cfg = build_forge_blueprint(
            model_path=_MODEL_PATH,
            grid_name="test-grid",
            grid_kwargs=sample_grid_kwargs,
            open_boundaries=sample_open_boundaries.model_dump(),
            partitioning=sample_partitioning.model_dump(),
            start_date=datetime(2012, 1, 1),
            end_date=datetime(2012, 1, 2),
            dt=7200,
            forcing_inputs=_FORCING_INPUTS,
            output_settings=_OUTPUT_SETTINGS,
        )
        assert cfg.forcing.river, "fixture must have a configured river for this test"
        # The ForcingSpec declares ntides=15; simulate a real TPXO extraction that
        # actually yields a different constituent count, to prove the *real* value wins.
        assert cfg.model_settings["tides"]["ntides"] == 15

        tmp = Path(tempfile.mkdtemp(prefix="forge-test-core-clobber-"))
        host = HostPaths(working_dir=tmp, source_data_cache=tmp, system="test")
        builder = ForgeExecutor.from_forge_blueprint(cfg, host=host)

        # Before the fix, this pre-generation snapshot is exactly what configure_build's
        # overlay would clobber the post-generation values back to.
        assert builder._settings_run_time["river_frc"]["river_source"] is False
        assert builder._settings_run_time["river_frc"]["nriv"] == 0

        # Simulate generate_inputs having derived the *actual* generated values.
        builder._update_settings_run_time(
            {
                "river_frc": {
                    "river_source": True,
                    "analytical": False,
                    "nriv": 3,
                    "rvol_vname": "river_volume",
                    "rvol_tname": "river_time",
                    "rtrc_vname": "river_tracer",
                    "rtrc_tname": "river_time",
                },
                "tides": {
                    "ntides": 7,
                    "bry_tides": True,
                    "pot_tides": True,
                    "ana_tides": False,
                },
            },
        )

        run_ov, compile_ov = split_model_settings(cfg)
        with (
            patch(
                "cstar.applications.forge.executor.render_roms_settings"
            ) as mock_render,
            patch("cstar.applications.forge.executor.write_roms_namelist"),
        ):
            mock_render.return_value = {
                "location": str(builder.compile_time_code_dir),
                "filter": {"files": ["test.opt"]},
                "branch": "main",
            }
            builder.configure_build(
                compile_time_settings=compile_ov, run_time_settings=run_ov
            )

        assert builder._settings_run_time["river_frc"]["river_source"] is True
        assert builder._settings_run_time["river_frc"]["nriv"] == 3
        assert builder._settings_run_time["tides"]["ntides"] == 7

    def _cdr_cfg_and_builder(
        self,
        sample_grid_kwargs,
        sample_open_boundaries,
        sample_partitioning,
        **build_over,
    ):
        """Resolver cfg + executor for the CDR configure_build tests (same shape as
        the clobber test above).
        """
        kwargs = dict(
            model_path=_MODEL_PATH,
            grid_name="test-grid",
            grid_kwargs=sample_grid_kwargs,
            open_boundaries=sample_open_boundaries.model_dump(),
            partitioning=sample_partitioning.model_dump(),
            start_date=datetime(2012, 1, 1),
            end_date=datetime(2012, 1, 2),
            dt=7200,
            forcing_inputs=_FORCING_INPUTS,
            output_settings=_OUTPUT_SETTINGS,
        )
        kwargs.update(build_over)
        cfg = build_forge_blueprint(**kwargs)
        tmp = Path(tempfile.mkdtemp(prefix="forge-test-core-cdr-"))
        host = HostPaths(working_dir=tmp, source_data_cache=tmp, system="test")
        return cfg, host

    def _run_configure_build(self, cfg, host):
        from cstar.applications.forge.engine import split_model_settings

        builder = ForgeExecutor.from_forge_blueprint(cfg, host=host)
        run_ov, compile_ov = split_model_settings(cfg)
        with (
            patch(
                "cstar.applications.forge.executor.render_roms_settings"
            ) as mock_render,
            patch("cstar.applications.forge.executor.write_roms_namelist"),
        ):
            mock_render.return_value = {
                "location": str(builder.compile_time_code_dir),
                "filter": {"files": ["test.opt"]},
                "branch": "main",
            }
            builder.configure_build(
                compile_time_settings=compile_ov, run_time_settings=run_ov
            )
        return builder

    def test_configure_build_user_cdr_output_without_forcing(
        self, sample_grid_kwargs, sample_open_boundaries, sample_partitioning
    ):
        """Pathway 1 (CDR output, no CDR forcing), in the wizard-override shape: the
        wizard applies accordion overrides *after* the resolver, so a stored blueprint
        can carry ``cdr_output.do_cdr_output=True`` alongside a stale
        ``cppdefs.cdr_forcing=False`` and a diagnostics list without the CDR names.
        ``configure_build``'s consistency net must force the CPP flag and the
        required MARBL diagnostics, while ``cdr_frc.cdr_source`` stays False (no
        forcing file exists for ROMS to open).
        """
        from cstar.applications.forge.namelist_model import (
            CDR_OUTPUT_REQUIRED_MARBL_DIAGNOSTICS,
        )

        cfg, host = self._cdr_cfg_and_builder(
            sample_grid_kwargs, sample_open_boundaries, sample_partitioning
        )
        # Post-resolve wizard-style toggle: runtime switch on, cppdefs/diagnostics
        # untouched (the resolver's consistency block never saw it).
        cfg.model_settings["cdr_output"]["do_cdr_output"] = True
        assert cfg.model_settings["cppdefs"]["cdr_forcing"] is False
        assert not set(CDR_OUTPUT_REQUIRED_MARBL_DIAGNOSTICS) & set(
            cfg.model_settings["marbl_bgc"]["marbl_diagnostics_to_write"]
        )

        builder = self._run_configure_build(cfg, host)

        assert builder._settings_run_time["cdr_output"]["do_cdr_output"] is True
        assert builder._settings_compile_time["cppdefs"]["cdr_forcing"] is True
        assert builder._settings_run_time["cdr_frc"]["cdr_source"] is False
        diags = builder._settings_run_time["marbl_bgc"]["marbl_diagnostics_to_write"]
        for name in CDR_OUTPUT_REQUIRED_MARBL_DIAGNOSTICS:
            assert diags.count(name) == 1, name

    def test_configure_build_rejects_cdr_output_without_marbl(
        self, sample_grid_kwargs, sample_open_boundaries, sample_partitioning
    ):
        """The resolver's CDR-requires-MARBL guard re-checked at configure_build: a
        stored/hand-edited blueprint reaches here without re-resolving, and
        CDR_FORCING without MARBL must not silently bake into cppdefs.opt.
        """
        cfg, host = self._cdr_cfg_and_builder(
            sample_grid_kwargs, sample_open_boundaries, sample_partitioning
        )
        cfg.model_settings["cdr_output"]["do_cdr_output"] = True
        cfg.model_settings["cppdefs"]["marbl"] = False

        with pytest.raises(
            ValueError, match=r"cdr_output\.do_cdr_output=True but bgc_mode"
        ):
            self._run_configure_build(cfg, host)

    def test_configure_build_rejects_diagnostics_with_pio(
        self, sample_grid_kwargs, sample_open_boundaries, sample_partitioning
    ):
        """DIAGNOSTICS switched on after the resolver ran (a stored or hand-edited
        blueprint) is refused here too while ParallelIO is on, for a ucla-roms pin
        (this fixture's) before 0.13.1.
        """
        cfg, host = self._cdr_cfg_and_builder(
            sample_grid_kwargs, sample_open_boundaries, sample_partitioning
        )
        cfg.model_settings["cppdefs"]["diagnostics"] = True
        cfg.model_settings["cppdefs"]["use_pio"] = True

        with pytest.raises(ValueError, match=r"ucla-roms >= 0\.13\.1"):
            self._run_configure_build(cfg, host)

    def test_configure_build_rejects_upscale_without_marbl(
        self, sample_grid_kwargs, sample_open_boundaries, sample_partitioning
    ):
        """``upscale_output.do_upscale`` without MARBL, set after the resolver ran
        (a wizard accordion edit or a stored blueprint), is rejected here too.
        """
        cfg, host = self._cdr_cfg_and_builder(
            sample_grid_kwargs, sample_open_boundaries, sample_partitioning
        )
        cfg.model_settings["upscale_output"]["do_upscale"] = True
        cfg.model_settings["cppdefs"]["marbl"] = False

        with pytest.raises(
            ValueError, match=r"upscale_output\.do_upscale=True but bgc_mode"
        ):
            self._run_configure_build(cfg, host)

    def test_configure_build_cdr_forcing_without_marbl_on_roms_0_9_1(
        self, sample_grid_kwargs, sample_open_boundaries, sample_partitioning
    ):
        """From ucla-roms 0.9.1 a parameterized CDR release runs without MARBL:
        configure_build keeps CDR_FORCING on and leaves cdr_output (MARBL-only) off.
        """
        cfg, host = self._cdr_cfg_and_builder(
            sample_grid_kwargs,
            sample_open_boundaries,
            sample_partitioning,
            model_path=_MODEL_PATH_ROMS090,
            bgc_mode="none",
            forcing_inputs=_PHYSICS_ONLY_FORCING,
            cdr_forcing={"enabled": True},
        )

        # This helper skips generate_inputs(), so the 0.9 tier's generated sections
        # (grid, s_coord, ...) are absent; the output-stream precheck would
        # validate them and is unrelated to the CDR rule under test.
        with patch(
            "cstar.applications.forge.executor.output_precheck_applies_to",
            return_value=False,
        ):
            builder = self._run_configure_build(cfg, host)

        assert builder._settings_compile_time["cppdefs"]["cdr_forcing"] is True
        assert builder._settings_compile_time["cppdefs"]["marbl"] is False
        assert builder._settings_run_time["cdr_output"]["do_cdr_output"] is False

    def test_configure_build_rejects_upscaled_cdr_without_marbl(
        self, sample_grid_kwargs, sample_open_boundaries, sample_partitioning
    ):
        """A stored "upscaled" blueprint whose MARBL was turned off after the
        resolver ran is rejected: depth-profile CDR forcing needs MARBL at init.
        """
        cfg, host = self._cdr_cfg_and_builder(
            sample_grid_kwargs,
            sample_open_boundaries,
            sample_partitioning,
            cdr={"mode": "upscaled"},
        )
        cfg.model_settings["cppdefs"]["marbl"] = False
        cfg.model_settings["param"]["ntrc_bio"] = 0

        with pytest.raises(ValueError, match="upscaled"):
            self._run_configure_build(cfg, host)

    def _upscaled_cdr_lite_cfg_and_builder(
        self, sample_grid_kwargs, sample_open_boundaries, sample_partitioning
    ):
        """A ucla-roms 0.11 CDR-lite parent of an upscaled run. Its CDR-lite
        tracer counts (which no generation step derives in this mode) are set
        by hand to the child's.
        """
        return self._cdr_cfg_and_builder(
            sample_grid_kwargs,
            sample_open_boundaries,
            sample_partitioning,
            model_path=_MODEL_PATH_ROMS0110,
            bgc_mode="cdr_lite",
            forcing_inputs=_PHYSICS_ONLY_FORCING,
            cdr={"mode": "upscaled"},
            run_time_overrides={"param": {"nt_cdr_oae": 1, "nt_cdr_dor": 1}},
        )

    def test_configure_build_upscaled_cdr_lite_on_roms_0_11_0(
        self, sample_grid_kwargs, sample_open_boundaries, sample_partitioning
    ):
        """From ucla-roms 0.11.0 a CDR-lite build runs upscaled CDR forcing
        (ucla-roms #390): CDR_FORCING on, the _cdrtrc stream forced on, cdr_output
        (MARBL-only) off, cdr_nz_chd 0 and the stated tracer counts kept.
        """
        cfg, host = self._upscaled_cdr_lite_cfg_and_builder(
            sample_grid_kwargs, sample_open_boundaries, sample_partitioning
        )

        # This helper skips generate_inputs(), so the tier's generated sections
        # (grid, s_coord, ...) are absent; the output-stream precheck would
        # validate them and is unrelated to the CDR rule under test.
        with patch(
            "cstar.applications.forge.executor.output_precheck_applies_to",
            return_value=False,
        ):
            builder = self._run_configure_build(cfg, host)

        cppdefs = builder._settings_compile_time["cppdefs"]
        run_time = builder._settings_run_time
        assert cppdefs["cdr_forcing"] is True
        assert cppdefs["cdr_lite"] is True
        assert cppdefs["marbl"] is False
        assert run_time["cdr_output"]["do_cdr_output"] is False
        assert run_time["cdr_lite_output"]["do_cdr_lite_output"] is True
        assert run_time["cdr_frc"]["forcing_depth_profiles"] is True
        assert run_time["cdr_frc"]["nz_chd"] == 0
        assert run_time["cdr_frc"]["relocate_to_wet_pts"] is True
        assert run_time["param"]["nt_cdr_oae"] == 1
        assert run_time["param"]["nt_cdr_dor"] == 1

    def test_configure_build_rejects_upscaled_cdr_lite_before_roms_0_11_0(
        self, sample_grid_kwargs, sample_open_boundaries, sample_partitioning
    ):
        """The build-time net for a stored CDR-lite "upscaled" blueprint whose pin
        was moved below 0.11.0 after the resolver ran.
        """
        cfg, host = self._upscaled_cdr_lite_cfg_and_builder(
            sample_grid_kwargs, sample_open_boundaries, sample_partitioning
        )
        cfg.code.roms.commit = "0.10.1"

        with pytest.raises(
            ValueError,
            match=r'"upscaled" with bgc_mode "cdr_lite" on ucla-roms 0\.10\.1: '
            r".*>= 0\.11\.0",
        ):
            self._run_configure_build(cfg, host)

    def test_configure_build_resolves_a_hash_pin_to_its_release(
        self,
        sample_grid_kwargs,
        sample_open_boundaries,
        sample_partitioning,
        tagged_ucla_roms_clone,
        https_url_for,
    ):
        """A commit-hash pin selects the namelist tier of the release it descends
        from (the one ucla_roms reads it with), while the emitted blueprint
        keeps pinning the hash itself.
        """
        from cstar.applications.forge.engine import split_model_settings

        info = tagged_ucla_roms_clone
        cfg, host = self._cdr_cfg_and_builder(
            sample_grid_kwargs, sample_open_boundaries, sample_partitioning
        )
        cfg.code.roms.commit = info["hash_0_4_2"]
        cfg.code.roms.location = https_url_for(info["repo"])

        builder = ForgeExecutor.from_forge_blueprint(cfg, host=host)
        run_ov, compile_ov = split_model_settings(cfg)
        with (
            patch(
                "cstar.applications.forge.executor.render_roms_settings"
            ) as mock_render,
            patch(
                "cstar.applications.forge.executor.write_roms_namelist"
            ) as mock_write,
        ):
            mock_render.return_value = {
                "location": str(builder.compile_time_code_dir),
                "filter": {"files": ["test.opt"]},
                "branch": "main",
            }
            builder.configure_build(
                compile_time_settings=compile_ov, run_time_settings=run_ov
            )

        assert mock_write.call_args.kwargs["roms_ref"] == "0.4.2"
        assert builder.ucla_roms_blueprint.code.roms["commit"] == info["hash_0_4_2"]

    @pytest.mark.parametrize(
        ("hash_key", "nz_chd"),
        [("hash_after_0_10_1", 50), ("hash_0_11_0", 0)],
    )
    def test_configure_build_upscaled_nz_chd_follows_a_hash_pins_release(
        self,
        sample_grid_kwargs,
        sample_open_boundaries,
        sample_partitioning,
        tagged_ucla_roms_0_11_clone,
        https_url_for,
        hash_key,
        nz_chd,
    ):
        """The resolver leaves an upscaled run's cdr_nz_chd at its seeded value
        for a commit-hash pin; configure_build sets 0 (level count from the file)
        only if the release the hash resolves to reads it, and an earlier release
        keeps the seeded value it remaps with.
        """
        info = tagged_ucla_roms_0_11_clone
        with warnings.catch_warnings():
            warnings.simplefilter("ignore", UserWarning)
            cfg, host = self._cdr_cfg_and_builder(
                sample_grid_kwargs,
                sample_open_boundaries,
                sample_partitioning,
                model_path=_MODEL_PATH_ROMS0110,
                cdr={"mode": "upscaled"},
                roms_ref=info[hash_key],
            )
            assert cfg.model_settings["cdr_frc"]["nz_chd"] == 50
            cfg.code.roms.location = https_url_for(info["repo"])

            # This helper skips generate_inputs(), so the tier's generated sections
            # are absent; the output-stream precheck is unrelated to the rule.
            with patch(
                "cstar.applications.forge.executor.output_precheck_applies_to",
                return_value=False,
            ):
                builder = self._run_configure_build(cfg, host)

        assert builder._settings_run_time["cdr_frc"]["nz_chd"] == nz_chd

    def test_configure_build_keeps_an_explicit_nz_chd_on_a_tag_pin(
        self, sample_grid_kwargs, sample_open_boundaries, sample_partitioning
    ):
        """configure_build's cdr_nz_chd rule is for commit-hash pins only: on a
        0.11.0 tag pin an explicit cdr_nz_chd (matching a known child) still wins.
        """
        cfg, host = self._cdr_cfg_and_builder(
            sample_grid_kwargs,
            sample_open_boundaries,
            sample_partitioning,
            model_path=_MODEL_PATH_ROMS0110,
            cdr={"mode": "upscaled"},
            run_time_overrides={"cdr_frc": {"nz_chd": 42}},
        )
        with patch(
            "cstar.applications.forge.executor.output_precheck_applies_to",
            return_value=False,
        ):
            builder = self._run_configure_build(cfg, host)

        assert builder._settings_run_time["cdr_frc"]["nz_chd"] == 42

    def test_configure_build_leaves_nz_chd_alone_without_upscaled_cdr(
        self,
        sample_grid_kwargs,
        sample_open_boundaries,
        sample_partitioning,
        tagged_ucla_roms_0_11_clone,
        https_url_for,
    ):
        """Without upscaled CDR forcing there is no depth-profile level count to
        take from a file, so a hash pin of 0.11.0 keeps the seeded cdr_nz_chd.
        """
        info = tagged_ucla_roms_0_11_clone
        with warnings.catch_warnings():
            warnings.simplefilter("ignore", UserWarning)
            cfg, host = self._cdr_cfg_and_builder(
                sample_grid_kwargs,
                sample_open_boundaries,
                sample_partitioning,
                model_path=_MODEL_PATH_ROMS0110,
                roms_ref=info["hash_0_11_0"],
            )
            cfg.code.roms.location = https_url_for(info["repo"])
            with patch(
                "cstar.applications.forge.executor.output_precheck_applies_to",
                return_value=False,
            ):
                builder = self._run_configure_build(cfg, host)

        assert builder._settings_run_time["cdr_frc"]["nz_chd"] == 50

    def test_configure_build_rejects_upscaled_cdr_lite_without_tracer_counts(
        self, sample_grid_kwargs, sample_open_boundaries, sample_partitioning
    ):
        """The build-time net for a stored CDR-lite "upscaled" blueprint whose
        stated tracer counts were removed after the resolver ran: the
        upscaled-specific message, not the generic "use releases with
        tracer_set=cdr_lite" one.
        """
        cfg, host = self._upscaled_cdr_lite_cfg_and_builder(
            sample_grid_kwargs, sample_open_boundaries, sample_partitioning
        )
        cfg.model_settings["param"]["nt_cdr_oae"] = 0
        cfg.model_settings["param"]["nt_cdr_dor"] = 0

        with pytest.raises(
            ValueError, match=r'cdr\.mode "upscaled" needs the CDR-LiTE tracer counts'
        ):
            self._run_configure_build(cfg, host)

    def test_configure_build_rejects_non_divisible_rst_period(
        self, sample_grid_kwargs, sample_open_boundaries, sample_partitioning
    ):
        """The resolver's restart-period guard re-checked at configure_build: a
        stored/hand-edited blueprint reaches here without re-resolving, so a
        hand-mutated output_period_rst that no longer divides evenly by dt must
        still be caught before any build side effects.
        """
        cfg, host = self._cdr_cfg_and_builder(
            sample_grid_kwargs, sample_open_boundaries, sample_partitioning
        )
        assert cfg.model_settings["time_stepping"]["dt"] == 7200
        # Reassign rather than mutate in place: ocean_vars isn't in the ModelSpec's
        # own model_settings, so the resolver's deep-merge aliases this dict
        # straight from the (test-module-shared) OutputSpec dict -- mutating it
        # in place would leak into every other test using the default fixture.
        cfg.model_settings["ocean_vars"] = {
            **cfg.model_settings["ocean_vars"],
            "output_period_rst": 10000.0,
        }

        with pytest.raises(ValueError, match="output_period_rst"):
            self._run_configure_build(cfg, host)

    def test_configure_build_generated_cdr_forcing_wins_over_stored_disabled(
        self, sample_grid_kwargs, sample_open_boundaries, sample_partitioning
    ):
        """Pathway 2 back-compat: a pre-rename blueprint stores
        ``do_cdr_output=False`` (migrated from the always-False ``do_cdr``) yet a CDR
        forcing IS configured/generated. Now that the overlay carries the stored
        value (``do_cdr_output`` left ``GENERATION_DERIVED_LEAF_KEYS``), the
        consistency net must re-assert output=True for the run that generated
        forcing -- the guarantee the old leaf-exclusion used to provide.
        """
        cfg, host = self._cdr_cfg_and_builder(
            sample_grid_kwargs,
            sample_open_boundaries,
            sample_partitioning,
            cdr_forcing={"enabled": True},
        )
        assert cfg.model_settings["cdr_output"]["do_cdr_output"] is True
        # Simulate the pre-rename stored shape.
        cfg.model_settings["cdr_output"]["do_cdr_output"] = False

        builder = self._run_configure_build(cfg, host)

        assert builder.cdr_forcing == {"enabled": True}
        assert builder._settings_run_time["cdr_output"]["do_cdr_output"] is True
        assert builder._settings_compile_time["cppdefs"]["cdr_forcing"] is True

    def test_configure_build_does_not_clobber_upscaled_cdr_frc_statics(
        self, sample_grid_kwargs, sample_open_boundaries, sample_partitioning
    ):
        """The "upscaled" CDR mode: the resolver's static ``cdr_frc`` values (no
        generation step runs to derive them for this mode -- see
        ``build_forge_blueprint``'s upscaled handling) must survive
        ``configure_build``'s overlay unchanged, exactly like the generated-river/
        real-tidal-count values in
        ``test_configure_build_does_not_clobber_generated_river_and_tidal_settings``
        above. Also asserts the CDR-output consistency net fires for "upscaled"
        even though neither ``cdr_forcing`` nor ``cdr_forcing_file`` is set.
        """
        cfg, host = self._cdr_cfg_and_builder(
            sample_grid_kwargs,
            sample_open_boundaries,
            sample_partitioning,
            cdr={"mode": "upscaled"},
        )
        assert cfg.cdr.mode == "upscaled"
        assert cfg.cdr.cdr_forcing is None
        assert cfg.cdr.cdr_forcing_file is None
        # Resolver-set statics (see forge_blueprint_resolve.build_forge_blueprint's
        # upscaled handling), already present before configure_build ever runs.
        cdr_frc = cfg.model_settings["cdr_frc"]
        assert cdr_frc["cdr_source"] is True
        assert cdr_frc["cdr_file"] == "cdr.nc"
        assert cdr_frc["forcing_depth_profiles"] is True
        assert cdr_frc["forcing_parameterized"] is False
        assert cdr_frc["cdr_volume"] is False
        assert cdr_frc["relocate_to_wet_pts"] is True
        assert cfg.model_settings["cdr_output"]["do_cdr_output"] is True
        assert cfg.model_settings["cppdefs"]["cdr_forcing"] is True

        builder = self._run_configure_build(cfg, host)

        assert builder.cdr_mode == "upscaled"
        # No generation step ran (no rt.CDRForcing call, no custom-file staging)
        # -- these leaves are NOT in GENERATION_DERIVED_LEAF_KEYS for a reason:
        # resolved_settings IS the base the overlay applies, so the statics must
        # come through byte-identical.
        run_cdr_frc = builder._settings_run_time["cdr_frc"]
        assert run_cdr_frc["cdr_source"] is True
        assert run_cdr_frc["cdr_file"] == "cdr.nc"
        assert run_cdr_frc["forcing_depth_profiles"] is True
        assert run_cdr_frc["forcing_parameterized"] is False
        assert run_cdr_frc["cdr_volume"] is False
        assert run_cdr_frc["relocate_to_wet_pts"] is True
        # The consistency net (executor.py) fires for "upscaled" even without
        # cdr_forcing/cdr_forcing_file being set.
        assert builder._settings_run_time["cdr_output"]["do_cdr_output"] is True
        assert builder._settings_compile_time["cppdefs"]["cdr_forcing"] is True

    def test_upscaled_cdr_mode_emits_placeholder_resource(self, tmp_path):
        """The "upscaled" CDR mode schedules no CDR generation step at all (unlike
        "simple"/"yaml"/"netcdf", where ``cdr_forcing``/``cdr_forcing_file`` puts
        "cdr_forcing" into ``input_list``) -- ``RomsInputGenerator.__post_init__``
        must instead emit a placeholder ``Resource`` directly onto
        ``ucla_roms_blueprint_elements.cdr_forcing``, mirroring the child-IC
        placeholder pattern (``CHILD_IC_PLACEHOLDER_LOCATION``).

        Constructs ``RomsInputGenerator`` directly (bypassing the executor/grid/
        source-data machinery entirely) -- ``__post_init__`` only needs the
        constructor-time attributes, not a real grid or dataset.
        """
        from cstar.applications.forge.input_generator import (
            UPSCALED_CDR_PLACEHOLDER_LOCATION,
            RomsInputGenerator,
        )

        obj = RomsInputGenerator(
            domain_name="upscaled-test",
            start_date=datetime(2012, 1, 1),
            end_date=datetime(2012, 1, 2),
            input_data_dir=tmp_path,
            grid=MagicMock(),
            boundaries=forge_models.OpenBoundaries(),
            source_data=MagicMock(),
            ucla_roms_blueprint_dir=tmp_path,
            partitioning=cstar_models.PartitioningParameterSet(
                n_procs_x=1, n_procs_y=1
            ),
            cdr_mode="upscaled",
            forcing_override={
                "initial_conditions": {
                    "source": {"name": "GLORYS", "climatology": False}
                }
            },
        )

        assert not any(key == "cdr_forcing" for key, _ in obj.input_list)
        cdr_elem = obj.ucla_roms_blueprint_elements.cdr_forcing
        assert cdr_elem is not None
        assert len(cdr_elem.data) == 1
        assert cdr_elem.data[0].location == UPSCALED_CDR_PLACEHOLDER_LOCATION

    @pytest.mark.real_template_staging
    def test_template_repo_args_map_from_code_spec(
        self, minimal_cstar_spec_builder_args
    ):
        """The (unpatched) cfg->AdditionalCode-args mapping forwards the git ref from
        code.templates_* verbatim — the Forge side of the fetch that CI can't run live.
        """
        builder = _make_builder(minimal_cstar_spec_builder_args)

        for stage in ("compile_time", "run_time"):
            repo = getattr(builder.code_spec, f"templates_{stage}")
            args = builder._template_repo_args(stage)
            assert args["location"] == str(repo.location)
            assert args["subdir"] == (repo.directory or "")
            assert args["checkout_target"] == (repo.commit or repo.branch or "")
            assert args["files"] == list(repo.files)
        # Resolver default: github repo pinned at the ModelSpec code.templates_commit,
        # repo-root-relative directory.
        pinned = yaml.safe_load(_MODEL_PATH.read_text())["code"]["templates_commit"]
        ct = builder._template_repo_args("compile_time")
        assert ct["location"].endswith("C-Star.git")
        assert ct["subdir"] == "cstar/additional_files/templates/forge/compile-time"
        assert ct["checkout_target"] == pinned
        assert ct["files"] == ["cppdefs.opt.j2"]


class TestForgeBlueprintToBuilderKwargsPartitioning:
    """Tests for forge_blueprint_engine.forge_blueprint_to_builder_kwargs' partitioning
    handling. These belong conceptually with test_forge_blueprint.py's other engine
    tests, but that file is owned by another workstream on this branch -- kept here.
    """

    def test_injects_use_pio_from_cppdefs_into_partitioning(
        self, minimal_cstar_spec_builder_args
    ):
        """Forge's own Partitioning model has no use_pio field; the engine must
        derive PartitioningParameterSet.use_pio from model_settings.cppdefs.use_pio
        so ForgeExecutor construction (which validates auto_tiling requires use_pio)
        doesn't reject a use_pio=True blueprint.
        """
        cfg = build_forge_blueprint(
            model_path=_MODEL_PATH,
            grid_name=minimal_cstar_spec_builder_args["grid_name"],
            grid_kwargs=minimal_cstar_spec_builder_args["grid_kwargs"],
            open_boundaries=minimal_cstar_spec_builder_args[
                "open_boundaries"
            ].model_dump(),
            partitioning=minimal_cstar_spec_builder_args["partitioning"].model_dump(),
            start_date=minimal_cstar_spec_builder_args["start_date"],
            end_date=minimal_cstar_spec_builder_args["end_date"],
            use_pio=True,
            dt=7200,
            forcing_inputs=_FORCING_INPUTS,
            output_settings=_OUTPUT_SETTINGS,
        )

        from cstar.applications.forge.engine import (
            forge_blueprint_to_builder_kwargs,
        )

        kwargs = forge_blueprint_to_builder_kwargs(cfg)

        assert kwargs["partitioning"]["use_pio"] is True

    def test_omits_use_pio_when_cppdefs_use_pio_false(
        self, minimal_cstar_spec_builder_args
    ):
        """Without use_pio in cppdefs, the injected partitioning.use_pio is False."""
        cfg = build_forge_blueprint(
            model_path=_MODEL_PATH,
            grid_name=minimal_cstar_spec_builder_args["grid_name"],
            grid_kwargs=minimal_cstar_spec_builder_args["grid_kwargs"],
            open_boundaries=minimal_cstar_spec_builder_args[
                "open_boundaries"
            ].model_dump(),
            partitioning=minimal_cstar_spec_builder_args["partitioning"].model_dump(),
            start_date=minimal_cstar_spec_builder_args["start_date"],
            end_date=minimal_cstar_spec_builder_args["end_date"],
            use_pio=False,
            dt=7200,
            forcing_inputs=_FORCING_INPUTS,
            output_settings=_OUTPUT_SETTINGS,
        )

        from cstar.applications.forge.engine import (
            forge_blueprint_to_builder_kwargs,
        )

        kwargs = forge_blueprint_to_builder_kwargs(cfg)

        assert kwargs["partitioning"]["use_pio"] is False


class TestForgeExecutorPathUclaRomsBlueprint:
    """Tests for path_ucla_roms_blueprint method."""

    def test_path_ucla_roms_blueprint(self, minimal_cstar_spec_builder_args):
        """path_ucla_roms_blueprint returns the single B_{name}.yaml path -- there
        is no stage suffix and no stage/run_params arguments to pass.
        """
        builder = _make_builder(minimal_cstar_spec_builder_args)
        path = builder.path_ucla_roms_blueprint()

        assert path == builder.ucla_roms_blueprint_dir / f"B_{builder.name}.yaml"
        assert path.suffix == ".yaml"


class TestForgeExecutorPersist:
    """Tests for persist method."""

    def test_persist_writes_blueprint_and_sidecar(
        self, minimal_cstar_spec_builder_args
    ):
        """persist() writes the single B_{name}.yaml plus its settings sidecar."""
        builder = _make_builder(minimal_cstar_spec_builder_args)

        builder.persist()

        bp_path = builder.path_ucla_roms_blueprint()
        assert bp_path.exists()

        with bp_path.open("r") as f:
            first_line = f.readline()
            f.seek(0)
            data = yaml.safe_load(f)
            assert data is not None
            assert "name" in data

        # "$schema" must travel as the yaml-language-server comment (the
        # canonical C-Star format), never as a document key -- a key would be
        # rejected as an extra field by extra="forbid" C-Star deserializers
        # that don't strip it before validating.
        assert "$schema" not in data
        assert first_line.startswith("# yaml-language-server: $schema=")

        settings_path = bp_path.parent / f"settings_{bp_path.name}"
        assert settings_path.exists()

    @staticmethod
    def _builder_with_locations(args):
        """A builder whose in-memory blueprint names files inside and outside its
        working directory, and a URL.
        """
        builder = _make_builder(args)
        work = builder.host.working_dir
        blueprint = builder.ucla_roms_blueprint
        builder.ucla_roms_blueprint = blueprint.model_copy(
            update={
                "grid": cstar_models.Dataset.model_construct(
                    data=[Resource(location=str(work / "input_data" / "grid.nc"))]
                ),
                "initial_conditions": cstar_models.Dataset.model_construct(
                    data=[Resource(location="https://example.com/ic.nc")]
                ),
                "forcing": blueprint.forcing.model_copy(
                    update={
                        "boundary": cstar_models.Dataset.model_construct(
                            data=[Resource(location="/elsewhere/bry.nc")]
                        )
                    }
                ),
                "code": blueprint.code.model_copy(
                    update={
                        "run_time": cstar_models.CodeRepository(
                            location=str(builder.run_time_code_dir), branch="main"
                        ),
                        "compile_time": cstar_models.CodeRepository(
                            location=str(builder.compile_time_code_dir), branch="main"
                        ),
                    }
                ),
            }
        )
        return builder

    def test_persist_writes_locations_in_the_working_dir_relative_to_the_blueprint(
        self, minimal_cstar_spec_builder_args
    ):
        """Locations under the working directory are written relative to the
        blueprints directory; URLs and paths elsewhere are left as they are, and
        the in-memory blueprint keeps its absolute paths.
        """
        builder = self._builder_with_locations(minimal_cstar_spec_builder_args)

        builder.persist()

        data = yaml.safe_load(builder.path_ucla_roms_blueprint().read_text())
        assert data["grid"]["data"][0]["location"] == "../input_data/grid.nc"
        assert data["code"]["run_time"]["location"] == "../builds/run-time"
        assert data["code"]["compile_time"]["location"] == "../builds/compile-time"
        assert data["initial_conditions"]["data"][0]["location"] == (
            "https://example.com/ic.nc"
        )
        assert data["forcing"]["boundary"]["data"][0]["location"] == (
            "/elsewhere/bry.nc"
        )

        in_memory = builder.ucla_roms_blueprint
        assert in_memory.grid.data[0].location == str(
            builder.host.working_dir / "input_data" / "grid.nc"
        )

    def test_persisted_relative_locations_load_back_absolute(
        self, minimal_cstar_spec_builder_args
    ):
        """Whichever way the persisted blueprint is read back, its locations are
        anchored against the blueprints directory.
        """
        builder = self._builder_with_locations(minimal_cstar_spec_builder_args)
        builder.persist()
        resolved_work = builder.host.working_dir.resolve()

        loaded = builder.ucla_roms_blueprint_from_file

        assert loaded is not None
        grid = loaded.grid
        data = grid["data"] if isinstance(grid, dict) else grid.data
        first = data[0]
        location = first["location"] if isinstance(first, dict) else first.location
        assert str(location) == str(resolved_work / "input_data" / "grid.nc")

    def test_a_location_found_only_in_the_working_directory_loads_leniently(
        self, minimal_cstar_spec_builder_args, tmp_path, monkeypatch
    ):
        """A relative location that exists only relative to the working directory
        fails the strict load's check, which falls back to the lenient load rather
        than crashing; the location is anchored next to the blueprint all the same.
        """
        builder = self._builder_with_locations(minimal_cstar_spec_builder_args)
        builder.persist()
        bp_path = builder.path_ucla_roms_blueprint()
        data = yaml.safe_load(bp_path.read_text())
        data["grid"]["data"][0]["location"] = "data/grid.nc"
        bp_path.write_text(yaml.safe_dump(data))
        cwd = tmp_path / "cwd"
        (cwd / "data").mkdir(parents=True)
        (cwd / "data" / "grid.nc").touch()
        monkeypatch.chdir(cwd)
        with pytest.raises(CstarExpectationFailed):
            load_blueprint(bp_path, cstar_models.UclaRomsBlueprint)

        loaded = builder.ucla_roms_blueprint_from_file

        assert loaded is not None
        grid = loaded.grid
        first = (grid["data"] if isinstance(grid, dict) else grid.data)[0]
        location = first["location"] if isinstance(first, dict) else first.location
        assert str(location) == str(bp_path.parent.resolve() / "data" / "grid.nc")

    def test_persist_raises_when_ucla_roms_blueprint_none(
        self, minimal_cstar_spec_builder_args
    ):
        """Test persist raises error when blueprint is None."""
        builder = _make_builder(minimal_cstar_spec_builder_args)
        builder.ucla_roms_blueprint = None

        with pytest.raises(ValueError) as exc_info:
            builder.persist()
        assert "blueprint is not initialized" in str(exc_info.value)

    def test_persist_leaves_out_a_provenance_that_records_nothing(
        self, minimal_cstar_spec_builder_args
    ):
        """A direct use of the executor (no engine to supply a provenance) must not
        write an empty ``provenance`` block: a C-Star that predates the field
        rejects the key.
        """
        builder = _make_builder(minimal_cstar_spec_builder_args)

        builder.persist()

        data = yaml.safe_load(builder.path_ucla_roms_blueprint().read_text())
        assert "provenance" not in data

    def test_persist_writes_a_provenance_that_records_something(
        self, minimal_cstar_spec_builder_args
    ):
        builder = _make_builder(minimal_cstar_spec_builder_args)
        derived_from = BlueprintIdentity(
            kind="Blueprint", application="forge", name="demo", content_hash="abc"
        )
        builder.ucla_roms_blueprint = builder.ucla_roms_blueprint.model_copy(
            update={"provenance": Provenance(derived_from=[derived_from])}
        )

        builder.persist()

        data = yaml.safe_load(builder.path_ucla_roms_blueprint().read_text())
        assert data["provenance"] == {
            "derived_from": [
                {
                    "kind": "Blueprint",
                    "application": "forge",
                    "name": "demo",
                    "content_hash": "abc",
                }
            ]
        }


class TestEmittedBlueprintIdentity:
    """What the emitted ``ucla_roms`` blueprint says about itself: a description
    of where it came from and, when the engine supplies one, its provenance.
    """

    @staticmethod
    def _configure(builder, **kwargs):
        """Run ``configure_build`` (templates mocked) and return the emitted YAML."""
        with (
            patch(
                "cstar.applications.forge.executor.render_roms_settings"
            ) as mock_render,
            patch("cstar.applications.forge.executor.write_roms_namelist"),
        ):
            mock_render.return_value = {
                "location": str(builder.compile_time_code_dir),
                "filter": {"files": ["test.opt"]},
                "branch": "main",
            }
            builder.configure_build(**kwargs)
        return yaml.safe_load(builder.path_ucla_roms_blueprint().read_text())

    @staticmethod
    def _provenance(working_dir):
        return Provenance(
            generated_at=datetime(2026, 10, 6, 12, 30, tzinfo=UTC),
            generated_by=GeneratedBy(
                tool="forge",
                system="test",
                versions={"cstar-ocean": "1.0"},
                run_id="run-1",
                working_dir=str(working_dir),
            ),
            derived_from=[
                BlueprintIdentity(
                    kind="Blueprint",
                    application="forge",
                    name="demo",
                    content_hash="abc",
                ),
                CatalogSpecRef(kind="ModelSpec", name="spec", origin="catalog"),
            ],
        )

    def test_description_says_which_forge_blueprint_it_came_from(
        self, minimal_cstar_spec_builder_args
    ):
        minimal_cstar_spec_builder_args["description"] = "My domain"
        builder = _make_builder(minimal_cstar_spec_builder_args)

        emitted = self._configure(builder)

        assert emitted["description"] == emitted_blueprint_description(
            builder.name, "My domain"
        )
        # The forge blueprint's own description is unchanged: it is what a catalog
        # registration of the domain records.
        assert builder.description == "My domain"

    def test_the_given_provenance_is_written(self, minimal_cstar_spec_builder_args):
        builder = _make_builder(minimal_cstar_spec_builder_args)
        provenance = self._provenance(builder.host.working_dir)

        emitted = self._configure(builder, provenance=provenance)

        assert Provenance.model_validate(emitted["provenance"]) == provenance
        assert builder.ucla_roms_blueprint.provenance is provenance

    def test_a_complete_blueprint_loads_back_with_the_given_provenance(
        self, minimal_cstar_spec_builder_args, tmp_path
    ):
        """With real inputs the blueprint is re-validated at emit time and loads
        strictly, so the provenance must survive both.
        """
        builder = _make_builder(minimal_cstar_spec_builder_args)
        input_file = tmp_path / "input.nc"
        input_file.touch()
        dataset = cstar_models.Dataset(
            data=[Resource(location=str(input_file), partitioned=False)]
        )
        builder.ucla_roms_blueprint = builder.ucla_roms_blueprint.model_copy(
            update={
                "grid": dataset,
                "initial_conditions": dataset,
                "forcing": cstar_models.ForcingConfiguration(
                    boundary=dataset, surface=dataset
                ),
            }
        )
        builder._inputs_generated = True
        provenance = self._provenance(builder.host.working_dir)

        self._configure(builder, provenance=provenance)

        loaded = deserialize(
            builder.path_ucla_roms_blueprint(), cstar_models.UclaRomsBlueprint
        )
        assert loaded.provenance == provenance
        assert builder.ucla_roms_blueprint.provenance == provenance

    def test_no_provenance_block_is_written_without_one(
        self, minimal_cstar_spec_builder_args
    ):
        builder = _make_builder(minimal_cstar_spec_builder_args)

        emitted = self._configure(builder)

        assert "provenance" not in emitted


class TestValidatedUclaRomsBlueprint:
    """Tests for the emit-time validation gate (_validated_ucla_roms_blueprint).

    The blueprint is assembled with model_construct (placeholder stages are
    deliberately partial), so an extra field smuggled onto a cstar model --
    they are extra="forbid" -- would otherwise only fail when C-Star loads the
    persisted file. configure_build re-validates the final blueprint whenever
    generate_inputs has filled in real data.
    """

    def _complete_blueprint(self, builder, tmp_path, runtime_params_extra=None):
        """Overlay real-looking data on the placeholder blueprint, mimicking
        what generate_inputs + configure_build assemble.
        """
        placeholder_file = tmp_path / "input.nc"
        placeholder_file.touch()
        ds = cstar_models.Dataset(
            data=[Resource(location=str(placeholder_file), partitioned=False)]
        )
        bp_dict = builder.ucla_roms_blueprint.model_dump()
        bp_dict.pop("$schema", None)
        bp_dict.update(
            grid=ds,
            initial_conditions=ds,
            forcing=cstar_models.ForcingConfiguration(boundary=ds, surface=ds),
            runtime_params={
                "start_date": builder.start_date,
                "end_date": builder.end_date,
                **(runtime_params_extra or {}),
            },
        )
        return cstar_models.UclaRomsBlueprint.model_construct(**bp_dict)

    def test_validated_blueprint_round_trips(
        self, minimal_cstar_spec_builder_args, tmp_path
    ):
        """A complete blueprint validates and comes back as a real (validated)
        UclaRomsBlueprint instance.
        """
        builder = _make_builder(minimal_cstar_spec_builder_args)
        builder.ucla_roms_blueprint = self._complete_blueprint(builder, tmp_path)

        validated = builder._validated_ucla_roms_blueprint()

        assert isinstance(validated, cstar_models.UclaRomsBlueprint)
        assert validated.runtime_params.start_date == builder.start_date
        # model_params (schema < 3.0.0) is gone; time_step now comes solely
        # from the namelist. partitioning survives the round trip instead.
        assert validated.partitioning.n_procs_x == 2
        assert validated.partitioning.n_procs_y == 2

    def test_validated_blueprint_rejects_smuggled_extra_field(
        self, minimal_cstar_spec_builder_args, tmp_path
    ):
        """An undeclared key on a cstar sub-model (the old runtime_params.output_dir
        bug) fails at emit time with a clear error, not at C-Star load time.
        """
        builder = _make_builder(minimal_cstar_spec_builder_args)
        builder.ucla_roms_blueprint = self._complete_blueprint(
            builder, tmp_path, runtime_params_extra={"output_dir": str(tmp_path)}
        )

        with pytest.raises(ValueError) as exc_info:
            builder._validated_ucla_roms_blueprint()
        assert "does not validate against the installed C-Star" in str(exc_info.value)
        assert "output_dir" in str(exc_info.value)


class TestForgeExecutorDefaultRuntimeParams:
    """Tests for default_runtime_params property."""

    def test_default_runtime_params(self, minimal_cstar_spec_builder_args):
        """Test default_runtime_params property (dates only; the run output
        location travels on the blueprint ``working_dir``, not runtime_params).
        """
        builder = _make_builder(minimal_cstar_spec_builder_args)
        runtime_params = builder.default_runtime_params

        assert runtime_params.start_date == builder.start_date
        assert runtime_params.end_date == builder.end_date
        # output_dir is a pre-2.0.0 field: it must not be emitted (the cstar
        # models are extra="forbid").
        assert "output_dir" not in runtime_params.model_dump()


class TestCaptureOutput:
    """Tests for cstar.applications.forge.runtime._capture_output (tees print + logging into
    <working_dir>/logs/forge_<timestamp>.log, in addition to the existing screen
    output).
    """

    def test_tees_print_and_logging_into_log_file(self, tmp_path, capsys):
        test_logger = logging.getLogger("cstar.applications.forge.test_capture_output")
        with forge_run._capture_output(tmp_path, verbose=False) as log_path:
            print("hello from print")
            test_logger.info("hello from logging")

        assert log_path.parent == tmp_path / "logs"
        assert log_path.exists()
        content = log_path.read_text()
        assert "hello from print" in content
        assert "hello from logging" in content

        # Screen output is teed, not redirected -- print() still shows on screen.
        assert "hello from print" in capsys.readouterr().out

    def test_restores_streams_and_logger_levels_on_exit(self, tmp_path):
        old_out, old_err = sys.stdout, sys.stderr
        prev_level = logging.getLogger("cstar").level
        root_handlers_before = list(logging.getLogger().handlers)
        try:
            with forge_run._capture_output(tmp_path):
                assert sys.stdout is not old_out
                assert sys.stderr is not old_err
        finally:
            logging.getLogger("cstar").setLevel(prev_level)

        assert sys.stdout is old_out
        assert sys.stderr is old_err
        assert logging.getLogger("cstar").level == prev_level
        # The file handler added for the run is removed again -- no leak onto root.
        assert logging.getLogger().handlers == root_handlers_before

    def test_lowers_info_level_so_app_path_logs_reach_the_file(self, tmp_path):
        """The C-Star app path never calls logging.basicConfig, so the whole
        cstar.* hierarchy sits at NOTSET and inherits root's default
        (WARNING) -- _capture_output must lower the cstar logger itself or
        an INFO message never reaches the file.

        The root logger's own level is also forced back to WARNING for the
        duration of the check: importing the heavy roms-tools/xarray/dask stack
        (pulled in transitively via ForgeExecutor) can leave root at INFO as a
        side effect of *their* import-time logging setup, which would otherwise
        make the "unconfigured" sanity check flaky depending on import order.
        """
        root = logging.getLogger()
        parent = logging.getLogger("cstar")
        child = logging.getLogger("cstar.applications.forge.test_capture_output")
        prev_root_level = root.level
        prev_parent_level, prev_child_level = parent.level, child.level
        root.setLevel(logging.WARNING)
        parent.setLevel(logging.NOTSET)
        child.setLevel(logging.NOTSET)
        try:
            # Sanity: unconfigured, INFO wouldn't clear root's WARNING default.
            assert child.getEffectiveLevel() >= logging.WARNING
            with forge_run._capture_output(tmp_path, verbose=False) as log_path:
                child.info("info-level message")
        finally:
            root.setLevel(prev_root_level)
            parent.setLevel(prev_parent_level)
            child.setLevel(prev_child_level)

        assert "info-level message" in log_path.read_text()

    def test_late_write_through_tee_after_exit_does_not_raise(self, tmp_path, capsys):
        """Something (a logging handler, tqdm, a background thread) can grab
        sys.stdout/sys.stderr by reference while the block is open and keep writing
        through it afterwards. That write must not blow up on the now-closed log
        file -- it should just reach the real screen stream.
        """
        with forge_run._capture_output(tmp_path) as log_path:
            tee = sys.stdout

        tee.write("late write\n")
        tee.flush()

        assert "late write" in capsys.readouterr().out
        assert "late write" not in log_path.read_text()

    def test_escaping_exception_traceback_is_written_to_log(self, tmp_path):
        """An exception that escapes the block is pretty-printed by typer/rich only
        after the capture context has restored stderr and closed the file, so
        _capture_output itself must record the traceback before re-raising.
        """
        with pytest.raises(ValueError, match="boom"):
            with forge_run._capture_output(tmp_path) as log_path:
                raise ValueError("boom")

        content = log_path.read_text()
        assert "Traceback (most recent call last)" in content
        assert "ValueError: boom" in content

    def test_bar_cut_off_by_a_failure_is_logged_before_the_traceback(self, tmp_path):
        """A download that fails mid-bar never closes it; the log keeps the bar's
        last state, ahead of the traceback.
        """
        with pytest.raises(ValueError, match="boom"):
            with forge_run._capture_output(tmp_path) as log_path:
                sys.stderr.write("\r 10%")
                sys.stderr.write("\r 47%")  # held: well inside the interval
                raise ValueError("boom")

        content = log_path.read_text()
        assert " 10%\n 47%\nTraceback (most recent call last)" in content

    def test_logging_handler_created_during_capture_survives_exit(
        self, tmp_path, capsys
    ):
        """Mimics cstar.base.log.get_logger, which lazily attaches a
        logging.StreamHandler(sys.stdout) to a logger the first time it's used.
        If that first use happens inside the capture block, the handler captures
        the tee and must not error (as '--- Logging error ---' on stderr) when the
        logger is used again after the block exits.
        """
        logger = logging.getLogger("cstar.applications.forge.test_late_handler")
        handler = None
        try:
            with forge_run._capture_output(tmp_path):
                handler = logging.StreamHandler(sys.stdout)
                logger.addHandler(handler)
                logger.warning("during capture")

            logger.warning("after capture")

            assert "--- Logging error ---" not in capsys.readouterr().err
        finally:
            if handler is not None:
                logger.removeHandler(handler)


class _FakeClock:
    """A clock the test advances by hand."""

    def __init__(self) -> None:
        self.now = 100.0

    def __call__(self) -> float:
        return self.now


class _TtyStringIO(io.StringIO):
    def isatty(self) -> bool:
        return True


class TestProgressLines:
    """``_ProgressLines`` turns progress-bar redraws into throttled lines."""

    def test_throttles_redraws_and_keeps_final_state(self) -> None:
        clock = _FakeClock()
        lines = forge_run._ProgressLines(clock)

        assert lines.feed("\r 10%  ") == " 10%\n"
        clock.now += 1
        assert lines.feed("\r 20%  ") == ""
        assert lines.feed("\r 30%  ") == ""
        clock.now += forge_run._REDRAW_INTERVAL_S
        assert lines.feed("\r 40%  ") == " 40%\n"
        clock.now += 1
        assert lines.feed("\r100%  ") == ""
        # The closing newline writes the held final state once, with no blank line.
        assert lines.feed("\n") == "100%\n"
        assert lines.feed("after\n") == "after\n"

    def test_ordinary_text_passes_through(self) -> None:
        lines = forge_run._ProgressLines(_FakeClock())
        assert lines.feed("hello\n") == "hello\n"
        assert lines.feed("\n") == "\n"
        assert lines.feed("") == ""

    def test_next_bar_emits_first_redraw_at_once(self) -> None:
        clock = _FakeClock()
        lines = forge_run._ProgressLines(clock)
        assert lines.feed("\r1/2") == "1/2\n"
        assert lines.feed("\n") == ""
        clock.now += 1
        assert lines.feed("\rnew 0%") == "new 0%\n"

    @pytest.mark.parametrize("blank", ["\r", "\r    "])
    def test_blank_redraw_emits_nothing(self, blank: str) -> None:
        lines = forge_run._ProgressLines(_FakeClock())
        assert lines.feed(blank) == ""
        assert lines.feed("\n") == ""

    def test_clearing_a_bar_drops_the_held_state(self) -> None:
        clock = _FakeClock()
        lines = forge_run._ProgressLines(clock)
        lines.feed("\r50%")
        clock.now += 1
        lines.feed("\r60%")
        assert lines.feed("\r      ") == ""
        assert lines.feed("done\n") == "done\n"


class TestTeeProgress:
    """``_Tee`` sends live bars to a terminal and throttled lines everywhere else."""

    @staticmethod
    def _write_bar(tee: forge_run._Tee, clock: _FakeClock) -> None:
        tee.write("start\n")
        tee.write("\r10%")
        clock.now += 1
        tee.write("\r20%")
        tee.write("\r30%")
        tee.write("\n")
        tee.write("end\n")

    def test_non_tty_screen_and_file_get_throttled_text(self) -> None:
        clock = _FakeClock()
        screen, fh = io.StringIO(), io.StringIO()
        tee = forge_run._Tee(screen, fh, clock=clock)

        self._write_bar(tee, clock)

        expected = "start\n10%\n30%\nend\n"
        assert screen.getvalue() == expected
        assert fh.getvalue() == expected

    def test_tty_screen_gets_raw_redraws(self) -> None:
        clock = _FakeClock()
        screen, fh = _TtyStringIO(), io.StringIO()
        tee = forge_run._Tee(screen, fh, clock=clock)

        self._write_bar(tee, clock)

        assert screen.getvalue() == "start\n\r10%\r20%\r30%\nend\n"
        assert fh.getvalue() == "start\n10%\n30%\nend\n"

    def test_write_returns_length_of_input(self) -> None:
        tee = forge_run._Tee(io.StringIO(), io.StringIO())
        assert tee.write("\r50%   ") == len("\r50%   ")

    @pytest.mark.parametrize("tty", [False, True])
    def test_finish_writes_a_cut_off_bars_last_state(self, tty: bool) -> None:
        """A bar that never writes its closing newline (gdown on a failed download)
        still leaves its last state in the log; a terminal already shows it.
        """
        clock = _FakeClock()
        screen = _TtyStringIO() if tty else io.StringIO()
        fh = io.StringIO()
        tee = forge_run._Tee(screen, fh, clock=clock)
        tee.write("\r10%")
        clock.now += 1
        tee.write("\r47%")

        tee.finish()
        tee.finish()  # nothing left the second time

        assert fh.getvalue() == "10%\n47%\n"
        assert screen.getvalue() == ("\r10%\r47%" if tty else "10%\n47%\n")

    def test_finish_after_a_closed_bar_writes_nothing(self) -> None:
        screen, fh = io.StringIO(), io.StringIO()
        tee = forge_run._Tee(screen, fh, clock=_FakeClock())
        tee.write("\r100%")
        tee.write("\n")
        tee.finish()
        assert screen.getvalue() == fh.getvalue() == "100%\n"


class TestProcessCapturesRunOutput:
    """Verifies cstar.applications.forge.runtime.process wraps the engine call in _capture_output, so
    both entry points (CLI ``main()`` and the C-Star app's ``ForgeRunner`` -> process())
    get a per-run log under the resolved host's working_dir.
    """

    def test_process_writes_log_under_host_working_dir(
        self,
        tmp_path,
        sample_grid_kwargs,
        sample_open_boundaries,
        sample_partitioning,
    ):
        cfg = build_forge_blueprint(
            model_path=_MODEL_PATH,
            grid_name="test-grid",
            grid_kwargs=sample_grid_kwargs,
            open_boundaries=sample_open_boundaries.model_dump(),
            partitioning=sample_partitioning.model_dump(),
            start_date=datetime(2012, 1, 1),
            end_date=datetime(2012, 1, 2),
            description="capture-output test",
            dt=7200,
            forcing_inputs=_FORCING_INPUTS,
            output_settings=_OUTPUT_SETTINGS,
        )

        captured_host = {}

        def fake_process_forge_blueprint(spec, *, host=None, **kwargs):
            logging.getLogger("cstar.applications.forge.fake_engine").info("engine ran")
            captured_host["host"] = host
            return object()

        with patch(
            "cstar.applications.forge.runtime.process_forge_blueprint",
            side_effect=fake_process_forge_blueprint,
        ):
            forge_run.process(cfg, working_dir=str(tmp_path))

        host = captured_host["host"]
        log_files = list((Path(host.working_dir) / "logs").glob("forge_*.log"))
        assert len(log_files) == 1
        assert "engine ran" in log_files[0].read_text()


class TestPublishEmittedBlueprint:
    """``forge_run.publish_emitted_blueprint``: the one place the emitted
    ``ucla_roms`` blueprint is copied into ``<working root>/output/``.
    """

    @staticmethod
    def _executor(working_dir):
        """A stand-in executor whose emitted blueprint (and settings sidecar) exist."""
        blueprint = working_dir / "blueprints" / "B_demo.yaml"
        blueprint.parent.mkdir(parents=True)
        blueprint.write_text("name: demo\n")
        (blueprint.parent / "settings_B_demo.yaml").write_text("compile_time: {}\n")
        return SimpleNamespace(path_ucla_roms_blueprint=lambda: blueprint)

    def test_copies_only_the_blueprint_into_output(self, tmp_path):
        published = forge_run.publish_emitted_blueprint(self._executor(tmp_path / "wd"))

        assert published == (tmp_path / "wd" / "output" / "B_demo.yaml").resolve()
        assert published.read_text() == "name: demo\n"
        # not the settings sidecar, so a deferred reference resolves to one file
        assert [p.name for p in published.parent.iterdir()] == ["B_demo.yaml"]

    def test_published_copy_keeps_relative_locations_valid(self, tmp_path):
        """The copy sits at the same depth as the original, so a location written
        relative to the blueprints directory still names the same file from it.
        """
        working_dir = tmp_path / "wd"
        executor = self._executor(working_dir)
        data_file = working_dir / "input_data" / "grid.nc"
        data_file.parent.mkdir()
        data_file.touch()
        original = executor.path_ucla_roms_blueprint()
        original.write_text(
            "name: demo\ngrid:\n  data:\n    - location: ../input_data/grid.nc\n"
        )

        published = forge_run.publish_emitted_blueprint(executor)

        assert published.read_text() == original.read_text()
        assert (published.parent / "../input_data/grid.nc").resolve() == (
            data_file.resolve()
        )
        anchored = read_blueprint_raw(published)["grid"]["data"][0]["location"]
        assert anchored == data_file.resolve().as_posix()

    def test_publishing_again_replaces_the_copy(self, tmp_path):
        executor = self._executor(tmp_path / "wd")
        forge_run.publish_emitted_blueprint(executor)
        executor.path_ucla_roms_blueprint().write_text("name: changed\n")

        published = forge_run.publish_emitted_blueprint(executor)

        assert published.read_text() == "name: changed\n"


class TestRunBlueprintPublishes:
    """``forge_run.run_blueprint`` (``cstar forge run``) publishes the emitted
    blueprint to ``output/`` like ``ForgeRunner.run`` does, and prints that copy
    as the blueprint to run. Host resolution and the engine are stubbed.
    """

    @pytest.fixture
    def wd(self, tmp_path):
        return tmp_path / "wd"

    @pytest.fixture
    def forge_yaml(
        self,
        tmp_path,
        sample_grid_kwargs,
        sample_open_boundaries,
        sample_partitioning,
    ):
        cfg = build_forge_blueprint(
            model_path=_MODEL_PATH,
            grid_name="test-grid",
            grid_kwargs=sample_grid_kwargs,
            open_boundaries=sample_open_boundaries.model_dump(),
            partitioning=sample_partitioning.model_dump(),
            start_date=datetime(2012, 1, 1),
            end_date=datetime(2012, 1, 2),
            description="run_blueprint test",
            dt=7200,
            forcing_inputs=_FORCING_INPUTS,
            output_settings=_OUTPUT_SETTINGS,
        )
        return cfg.to_yaml(tmp_path / "forge_blueprint.yaml")

    @pytest.fixture
    def run(self, wd, forge_yaml):
        """Call ``run_blueprint``; the stub engine writes the emitted blueprint only
        when it would configure the build (as the real one does).
        """
        host = HostPaths(working_dir=wd, source_data_cache=wd, system="test")

        def fake_process(cfg, *, host, configure, only_inputs, **_kwargs):
            blueprint = host.working_dir / "blueprints" / f"B_{cfg.name}.yaml"
            if configure and not only_inputs:
                blueprint.parent.mkdir(parents=True, exist_ok=True)
                blueprint.write_text("name: demo\n")
            return SimpleNamespace(path_ucla_roms_blueprint=lambda: blueprint)

        def _run(scheduler=None, sysmgr_error=None, **kwargs):
            with (
                patch(
                    "cstar.applications.forge.runtime.get_sysmgr",
                    return_value=SimpleNamespace(scheduler=scheduler),
                    side_effect=sysmgr_error,
                ),
                patch("cstar.applications.forge.runtime.config.ensure_data_dirs"),
                patch(
                    "cstar.applications.forge.runtime.config.resolve_host",
                    return_value=host,
                ),
                # force=True would strip the root logger's handlers (pytest's own)
                patch("cstar.applications.forge.runtime.logging.basicConfig"),
                patch(
                    "cstar.applications.forge.runtime.process_forge_blueprint",
                    side_effect=fake_process,
                ),
            ):
                return forge_run.run_blueprint(
                    forge_blueprint=str(forge_yaml), **kwargs
                )

        return _run

    def test_publishes_and_prints_the_published_blueprint(self, run, wd, capsys):
        assert run() == 0

        published = list((wd.resolve() / "output").glob("B_*.yaml"))
        assert len(published) == 1
        out = capsys.readouterr().out
        assert f"\nBlueprint: {published[0]}\n" in out
        assert f"Run it with:  cstar blueprint run {published[0]}\n" in out
        assert "cstar blueprint submit" not in out

    def test_names_the_submit_command_on_a_cluster(self, run, wd, capsys):
        """A system with a scheduler is also told how to submit the blueprint, the
        two commands lined up under their labels.
        """
        assert run(scheduler=SimpleNamespace(family=SCHEDULER_SLURM)) == 0

        published = list((wd.resolve() / "output").glob("B_*.yaml"))
        out = capsys.readouterr().out
        assert f"\nRun it with:      cstar blueprint run {published[0]}\n" in out
        assert f"\nOn this cluster:  cstar blueprint submit {published[0]}\n" in out

    def test_a_pbs_cluster_is_told_to_submit(self, run, wd, capsys):
        """C-Star submits to PBS, so a PBS system is told how, like a SLURM one."""
        assert run(scheduler=SimpleNamespace(family=SCHEDULER_PBS)) == 0

        published = list((wd.resolve() / "output").glob("B_*.yaml"))
        out = capsys.readouterr().out
        assert f"\nOn this cluster:  cstar blueprint submit {published[0]}\n" in out

    def test_a_cluster_without_a_launcher_is_not_told_to_submit(self, run, wd, capsys):
        """C-Star cannot submit to an LSF system, so it gets only the run command."""
        assert run(scheduler=SimpleNamespace(family="LSF")) == 0

        published = list((wd.resolve() / "output").glob("B_*.yaml"))
        out = capsys.readouterr().out
        assert f"Run it with:  cstar blueprint run {published[0]}\n" in out
        assert "cstar blueprint submit" not in out

    def test_an_unrecognized_host_is_not_told_about_a_scheduler(self, run, wd, capsys):
        """A host C-Star cannot identify has no scheduler to name, and the run that
        has finished is not failed by the lookup.
        """
        error = OSError("C-Star cannot determine your system name")

        assert run(sysmgr_error=error) == 0

        published = list((wd.resolve() / "output").glob("B_*.yaml"))
        out = capsys.readouterr().out
        assert f"Run it with:  cstar blueprint run {published[0]}\n" in out
        assert "cstar blueprint submit" not in out

    @pytest.mark.parametrize(
        "skips", [{"no_configure": True}, {"only_inputs": ["grid"]}]
    )
    def test_publishes_nothing_when_the_build_is_not_configured(
        self, run, wd, capsys, skips
    ):
        assert run(**skips) == 0

        assert not (wd / "output").exists()
        assert "Blueprint:" not in capsys.readouterr().out


class TestForgeExecutorGenerateInputsComprehensive:
    """Comprehensive tests for generate_inputs method covering full workflow."""

    @patch("cstar.applications.forge.executor.input_generator.RomsInputGenerator")
    def test_generate_inputs_creates_input_data_instance(
        self,
        mock_input_data_class,
        minimal_cstar_spec_builder_args,
    ):
        """Test generate_inputs creates RomsInputGenerator with correct parameters."""
        mock_input_data_instance = MagicMock()
        mock_ucla_roms_blueprint_elements = MagicMock()
        mock_ucla_roms_blueprint_elements.grid = MagicMock()
        mock_ucla_roms_blueprint_elements.initial_conditions = MagicMock()
        mock_ucla_roms_blueprint_elements.forcing = MagicMock()
        mock_ucla_roms_blueprint_elements.cdr_forcing = None
        mock_input_data_instance.generate_all.return_value = (
            mock_ucla_roms_blueprint_elements
        )
        mock_input_data_class.return_value = mock_input_data_instance

        with patch.object(ForgeExecutor, "ensure_source_data"):
            builder = _make_builder(minimal_cstar_spec_builder_args)
            builder.generate_inputs(clobber=True, test=True)

            mock_input_data_class.assert_called_once()
            call_kwargs = mock_input_data_class.call_args[1]
            assert call_kwargs["domain_name"] == builder.name
            assert call_kwargs["start_date"] == builder.start_date
            assert call_kwargs["end_date"] == builder.end_date
            assert call_kwargs["use_pio"] is False
            # The resolved compile-time/run-time settings dicts are handed to input
            # generation BY REFERENCE (executor-owned, mutated in place by the
            # generation steps) -- steps read e.g. cppdefs.marbl (has_bgc) to
            # set include_bgc on make_nesting_info.
            assert (
                call_kwargs["settings_compile_time"] is builder._settings_compile_time
            )
            assert call_kwargs["settings_run_time"] is builder._settings_run_time
            assert "cppdefs" in call_kwargs["settings_compile_time"]
            # The minimal fixture is a marbl (BGC) model.
            assert call_kwargs["has_bgc"] is True

    @patch("cstar.applications.forge.executor.input_generator.RomsInputGenerator")
    @requires_cstar_pio
    def test_generate_inputs_use_pio_forwards_use_pio(
        self,
        mock_input_data_class,
        minimal_cstar_spec_builder_args,
    ):
        """With use_pio, RomsInputGenerator is told to do its own CDF-5 conversion."""
        mock_input_data_instance = MagicMock()
        mock_ucla_roms_blueprint_elements = MagicMock()
        mock_ucla_roms_blueprint_elements.grid = MagicMock()
        mock_ucla_roms_blueprint_elements.initial_conditions = MagicMock()
        mock_ucla_roms_blueprint_elements.forcing = MagicMock()
        mock_ucla_roms_blueprint_elements.cdr_forcing = None
        mock_input_data_instance.generate_all.return_value = (
            mock_ucla_roms_blueprint_elements
        )
        mock_input_data_class.return_value = mock_input_data_instance

        with patch.object(ForgeExecutor, "ensure_source_data"):
            builder = _make_builder(minimal_cstar_spec_builder_args, use_pio=True)
            builder.generate_inputs(clobber=True, test=True)

            call_kwargs = mock_input_data_class.call_args[1]
            assert call_kwargs["use_pio"] is True

    @patch("cstar.applications.forge.executor.input_generator.RomsInputGenerator")
    def test_generate_inputs_does_not_persist(
        self,
        mock_input_data_class,
        minimal_cstar_spec_builder_args,
    ):
        """generate_inputs() only updates the in-memory blueprint -- it never persists
        (regardless of the `test` flag). The blueprint is written to disk exactly
        once, at the end of configure_build().
        """
        mock_input_data_instance = MagicMock()
        mock_ucla_roms_blueprint_elements = MagicMock()
        mock_ucla_roms_blueprint_elements.grid = MagicMock()
        mock_ucla_roms_blueprint_elements.initial_conditions = MagicMock()
        mock_ucla_roms_blueprint_elements.forcing = MagicMock()
        mock_ucla_roms_blueprint_elements.cdr_forcing = None
        mock_input_data_instance.generate_all.return_value = (
            mock_ucla_roms_blueprint_elements
        )
        mock_input_data_class.return_value = mock_input_data_instance

        with patch.object(ForgeExecutor, "ensure_source_data"):
            builder = _make_builder(minimal_cstar_spec_builder_args)

            with patch(
                "cstar.applications.forge.executor.ForgeExecutor.persist"
            ) as mock_persist:
                builder.generate_inputs(clobber=True, test=True)

                mock_persist.assert_not_called()

    @patch("cstar.applications.forge.executor.input_generator.RomsInputGenerator")
    def test_generate_inputs_raises_when_ucla_roms_blueprint_elements_none(
        self,
        mock_input_data_class,
        minimal_cstar_spec_builder_args,
    ):
        """Test generate_inputs raises RuntimeError when ucla_roms_blueprint_elements is None."""
        mock_input_data_instance = MagicMock()
        mock_input_data_instance.generate_all.return_value = None
        mock_input_data_class.return_value = mock_input_data_instance

        with patch.object(ForgeExecutor, "ensure_source_data"):
            builder = _make_builder(minimal_cstar_spec_builder_args)

            with pytest.raises(RuntimeError) as exc_info:
                builder.generate_inputs(clobber=True)
            assert "_settings_compile_time" in str(
                exc_info.value
            ) or "Blueprint mismatch" in str(exc_info.value)

    @patch("cstar.applications.forge.executor.input_generator.RomsInputGenerator")
    def test_generate_inputs_nesting_info_serialized_to_ucla_roms_blueprint_dict(
        self,
        mock_input_data_class,
        minimal_cstar_spec_builder_args,
        tmp_path,
    ):
        """Test that nesting_info from ucla_roms_blueprint_elements is written into the blueprint dict."""
        nesting_file = tmp_path / "nesting.nc"
        nesting_file.touch()
        nesting_dataset = cstar_models.Dataset(
            data=[Resource(location=str(nesting_file), partitioned=False)]
        )

        mock_ucla_roms_blueprint_elements = MagicMock()
        mock_ucla_roms_blueprint_elements.grid = MagicMock()
        mock_ucla_roms_blueprint_elements.grid.model_dump.return_value = {}
        mock_ucla_roms_blueprint_elements.initial_conditions = MagicMock()
        mock_ucla_roms_blueprint_elements.initial_conditions.model_dump.return_value = {}
        mock_ucla_roms_blueprint_elements.forcing = MagicMock()
        mock_ucla_roms_blueprint_elements.forcing.model_dump.return_value = {}
        mock_ucla_roms_blueprint_elements.cdr_forcing = None
        mock_ucla_roms_blueprint_elements.nesting_info = {"child": nesting_dataset}

        mock_input_data_instance = MagicMock()
        mock_input_data_instance.generate_all.return_value = (
            mock_ucla_roms_blueprint_elements
        )
        mock_input_data_class.return_value = mock_input_data_instance

        with patch.object(ForgeExecutor, "ensure_source_data"):
            with patch("cstar.applications.forge.executor.ForgeExecutor.persist"):
                builder = _make_builder(minimal_cstar_spec_builder_args)
                # Manually set settings so the guard passes
                builder._settings_compile_time = {"cppdefs": {}}
                builder._settings_run_time = {"time_stepping": {}}

                builder.generate_inputs(clobber=True, test=False)

            # blueprint is built via model_construct (no validation), so nesting_info
            # is the raw dict from model_dump(), not a Dataset instance
            nesting_info = builder.ucla_roms_blueprint.nesting_info
            assert nesting_info["child"]["data"][0]["location"] == str(nesting_file)

    @patch("cstar.applications.forge.executor.input_generator.RomsInputGenerator")
    def test_generate_inputs_nesting_info_none_in_ucla_roms_blueprint_dict(
        self,
        mock_input_data_class,
        minimal_cstar_spec_builder_args,
        tmp_path,
    ):
        """Test that nesting_info is empty in blueprint when elements.nesting_info is empty."""
        mock_ucla_roms_blueprint_elements = MagicMock()
        mock_ucla_roms_blueprint_elements.grid = MagicMock()
        mock_ucla_roms_blueprint_elements.grid.model_dump.return_value = {}
        mock_ucla_roms_blueprint_elements.initial_conditions = MagicMock()
        mock_ucla_roms_blueprint_elements.initial_conditions.model_dump.return_value = {}
        mock_ucla_roms_blueprint_elements.forcing = MagicMock()
        mock_ucla_roms_blueprint_elements.forcing.model_dump.return_value = {}
        mock_ucla_roms_blueprint_elements.cdr_forcing = None
        mock_ucla_roms_blueprint_elements.nesting_info = {}

        mock_input_data_instance = MagicMock()
        mock_input_data_instance.generate_all.return_value = (
            mock_ucla_roms_blueprint_elements
        )
        mock_input_data_class.return_value = mock_input_data_instance

        with patch.object(ForgeExecutor, "ensure_source_data"):
            with patch("cstar.applications.forge.executor.ForgeExecutor.persist"):
                builder = _make_builder(minimal_cstar_spec_builder_args)
                builder._settings_compile_time = {"cppdefs": {}}
                builder._settings_run_time = {"time_stepping": {}}

                builder.generate_inputs(clobber=True, test=False)

            assert builder.ucla_roms_blueprint.nesting_info == {}


class TestForgeExecutorGetDsComprehensive:
    """Comprehensive tests for get_ds method."""

    def test_get_ds_returns_list(self, minimal_cstar_spec_builder_args, tmp_path):
        """Test get_ds returns list of datasets."""
        test_file1 = tmp_path / "test1.nc"
        test_file1.touch()

        builder = _make_builder(minimal_cstar_spec_builder_args)

        boundary_dataset = cstar_models.Dataset(
            data=[Resource(location=str(test_file1), partitioned=False)]
        )
        ucla_roms_blueprint = cstar_models.UclaRomsBlueprint(
            name="test",
            description="Test",
            valid_start_date=datetime(2012, 1, 1),
            valid_end_date=datetime(2012, 1, 2),
            code=builder.ucla_roms_blueprint.code,
            grid=_create_empty_dataset(tmp_path),
            initial_conditions=_create_empty_dataset(tmp_path),
            forcing=cstar_models.ForcingConfiguration(
                boundary=boundary_dataset,
                surface=_create_empty_dataset(tmp_path),
            ),
            partitioning=minimal_cstar_spec_builder_args["partitioning"],
            runtime_params=cstar_models.RuntimeParameterSet(
                start_date=datetime(2012, 1, 1),
                end_date=datetime(2012, 1, 2),
                checkpoint_frequency="1d",
            ),
        )
        builder.ucla_roms_blueprint = ucla_roms_blueprint

        with patch("cstar.applications.forge.executor.xr.open_dataset") as mock_open:
            mock_ds1 = MagicMock(spec=xr.Dataset)
            mock_open.return_value = mock_ds1

            result = builder.get_ds("forcing.boundary", from_file=False)

            assert isinstance(result, list)
            assert len(result) == 1
            assert result[0] == mock_ds1
            assert mock_open.call_count == 1

    def test_get_ds_returns_none_when_no_locations(
        self, minimal_cstar_spec_builder_args, tmp_path
    ):
        """Test get_ds propagates FileNotFoundError when file doesn't exist."""
        placeholder_file = tmp_path / "placeholder_grid.nc"
        placeholder_file.touch()

        builder = _make_builder(minimal_cstar_spec_builder_args)

        grid_dataset = cstar_models.Dataset(
            data=[Resource(location=str(placeholder_file), partitioned=False)]
        )
        ucla_roms_blueprint = cstar_models.UclaRomsBlueprint(
            name="test",
            description="Test",
            valid_start_date=datetime(2012, 1, 1),
            valid_end_date=datetime(2012, 1, 2),
            code=builder.ucla_roms_blueprint.code,
            grid=grid_dataset,
            initial_conditions=_create_empty_dataset(tmp_path),
            forcing=cstar_models.ForcingConfiguration(
                boundary=_create_empty_dataset(tmp_path),
                surface=_create_empty_dataset(tmp_path),
            ),
            partitioning=minimal_cstar_spec_builder_args["partitioning"],
            runtime_params=cstar_models.RuntimeParameterSet(
                start_date=datetime(2012, 1, 1),
                end_date=datetime(2012, 1, 2),
                checkpoint_frequency="1d",
            ),
        )
        builder.ucla_roms_blueprint = ucla_roms_blueprint

        with patch("cstar.applications.forge.executor.xr.open_dataset") as mock_open:
            mock_open.side_effect = FileNotFoundError("File not found")
            with pytest.raises(FileNotFoundError):
                builder.get_ds("grid", from_file=False)

    def test_get_ds_filters_none_locations(
        self, minimal_cstar_spec_builder_args, tmp_path
    ):
        """Test get_ds filters out resources with None location."""
        test_file = tmp_path / "test.nc"
        test_file.touch()

        builder = _make_builder(minimal_cstar_spec_builder_args)

        grid_dataset = cstar_models.Dataset(
            data=[Resource(location=str(test_file), partitioned=False)]
        )
        ucla_roms_blueprint = cstar_models.UclaRomsBlueprint(
            name="test",
            description="Test",
            valid_start_date=datetime(2012, 1, 1),
            valid_end_date=datetime(2012, 1, 2),
            code=builder.ucla_roms_blueprint.code,
            grid=grid_dataset,
            initial_conditions=_create_empty_dataset(tmp_path),
            forcing=cstar_models.ForcingConfiguration(
                boundary=_create_empty_dataset(tmp_path),
                surface=_create_empty_dataset(tmp_path),
            ),
            partitioning=minimal_cstar_spec_builder_args["partitioning"],
            runtime_params=cstar_models.RuntimeParameterSet(
                start_date=datetime(2012, 1, 1),
                end_date=datetime(2012, 1, 2),
                checkpoint_frequency="1d",
            ),
        )
        builder.ucla_roms_blueprint = ucla_roms_blueprint

        with patch("cstar.applications.forge.executor.xr.open_dataset") as mock_open:
            mock_ds = MagicMock(spec=xr.Dataset)
            mock_open.return_value = mock_ds

            result = builder.get_ds("grid", from_file=False)

            assert len(result) == 1
            mock_open.assert_called_once_with(str(test_file), decode_timedelta=False)


class TestDeepMergeSettingsDict:
    """Regression tests for recursive run/compile settings merge."""

    def test_preserves_sibling_keys_under_time_stepping(self):
        """Verify that merging dictionaries does not remove/not copy any upstream dict entries"""
        target = {
            "time_stepping": {
                "ntimes": 100,
                "dt": 60,
                "ndtfast": 30,
                "ninfo": 1,
            },
        }
        update = {"time_stepping": {"dt": 1800}}
        _deep_merge_settings_dict(target, update)
        ts = target["time_stepping"]
        assert ts["dt"] == 1800
        assert ts["ntimes"] == 100
        assert ts["ndtfast"] == 30
        assert ts["ninfo"] == 1

    def test_preserves_sibling_keys_under_forcing(self):
        """Verify that merging dictionaries does not replace the shared ancestor"""
        target = {
            "forcing": {
                "surface_forcing_path": "/a",
                "boundary_forcing_path": "/b",
            },
        }
        update = {"forcing": {"surface_forcing_path": "/c"}}
        _deep_merge_settings_dict(target, update)
        f = target["forcing"]
        assert f["surface_forcing_path"] == "/c"
        assert f["boundary_forcing_path"] == "/b"

    def test_non_dict_replaces_existing(self):
        """Verify that a non-dict value replaces an existing dict value"""
        target = {"blk": {"nested": {"x": 1}}}
        _deep_merge_settings_dict(target, {"blk": {"nested": "scalar"}})
        assert target["blk"]["nested"] == "scalar"


class TestGoldenNamelist:
    """Byte-level golden test for the rendered ``namelist.nml``.

    This is the deterministic, mocked-forcing golden referenced in the Follow-ups
    section of ``docs/dev-notes/forge-blueprint-parameter-audit.md`` and in
    ``docs/developers/forge_internals.rst`` Sec 6 — it is NOT the real-generated-data integration
    test those docs separately name as still deferred (this one mocks every
    roms-tools construction class; a real run against GLORYS/ERA5/TPXO/DAI data is a
    different, heavier test that doesn't exist yet).

    It drives the real ``ForgeExecutor.generate_inputs()`` -> ``configure_build()``
    chain (real ``write_roms_namelist``), mocking out only the roms-tools
    construction classes (grid geometry + river/tidal/CDR derived counts are given
    concrete, non-placeholder values via the mocks). That means it exercises exactly
    the settings-merge path the §3a fix (``GENERATION_DERIVED_LEAF_KEYS`` /
    ``split_model_settings`` in ``forge_blueprint_engine.py``) protects: river/CDR/tides
    values must reach the namelist as their *generated* values, not the resolver's
    placeholders — so this test doubles as the byte-level proof of that fix.

    To regenerate the fixture after an intentional schema/default/template change,
    rerun with ``UPDATE_GOLDEN=1`` set, review the resulting diff, and commit it.
    """

    _GRID_KWARGS: ClassVar[dict] = dict(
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
    _BOUNDARIES: ClassVar[dict] = {
        "south": False,
        "east": True,
        "north": True,
        "west": False,
    }
    _CHILD_KWARGS: ClassVar[dict] = dict(
        nx=4,
        ny=4,
        size_x=100,
        size_y=100,
        center_lon=0,
        center_lat=55,
        rot=10,
        N=3,
        theta_s=5.0,
        theta_b=2.0,
        hc=250.0,
    )
    _PARTITIONING: ClassVar[dict] = {"n_procs_x": 1, "n_procs_y": 1}
    _CDR_FORCING: ClassVar[dict] = {"enabled": True}
    # Real roms-tools CDRForcing kwargs for the bgc_mode "cdr_lite" case: one OAE
    # release (an ALK/DIC pair) and one DOR release, so the tracer axis is
    # temp, salt, CDR_OAE_ALK1, CDR_OAE_DIC1, CDR_DOR_DIC1 (nt = 5). No
    # ``tracer_set``: the "simple" CDR mode gets "cdr_lite" from the resolver.
    _CDR_LITE_FORCING: ClassVar[dict] = {
        "start_time": "2012-01-01T00:00:00",
        "end_time": "2012-01-02T00:00:00",
        "releases": [
            {
                "name": name,
                "lat": 59.0,
                "lon": 1.0,
                "depth": 1.0,
                "hsc": 10.0,
                "vsc": 10.0,
                "times": ["2012-01-01T00:00:00", "2012-01-02T00:00:00"],
                "release_type": "tracer_perturbation",
                "tracer_fluxes": {role: [2.0e6, 2.0e6]},
            }
            for name, role in (("oae", "ALK"), ("dor", "DIC"))
        ],
    }

    @staticmethod
    def _touch_save(path, **_kw):
        Path(path).parent.mkdir(parents=True, exist_ok=True)
        Path(path).touch()
        return path

    @staticmethod
    def _touch_save_list(path, **_kw):
        Path(path).parent.mkdir(parents=True, exist_ok=True)
        Path(path).touch()
        return [path]

    @staticmethod
    def _mock_source_data(tmp_path):
        """A SourceDatasets stand-in covering every source name the glorys-era5-unified
        ForcingSpec references (GLORYS/UNIFIED/ERA5/TPXO/DAI/MBL_co2/WOA); mirrors
        ``sample_source_data`` in tests/test_input_generator.py.
        """
        mock_sd = MagicMock()
        source_file = tmp_path / "source.nc"
        source_file.touch()

        def _dks(name, glorys_layout=None):
            if name == "GLORYS":
                return (
                    "GLORYS_GLOBAL" if glorys_layout == "global" else "GLORYS_REGIONAL"
                )
            return {
                "UNIFIED": "UNIFIED_BGC",
                "ERA5": "ERA5",
                "TPXO": "TPXO",
                "DAI": "DAI",
            }.get(name, name.upper())

        mock_sd.path_for_source = MagicMock(return_value=source_file)
        mock_sd.dataset_key_for_source = MagicMock(side_effect=_dks)
        mock_sd.streamable_for_source = MagicMock(
            side_effect=lambda name, glorys_layout=None: name.upper() in {"ERA5", "DAI"}
        )
        mock_sd.derived_for_source = MagicMock(
            side_effect=lambda name: name.upper() in {"ESPER", "CONSTANTS"}
        )
        return mock_sd

    def _run_golden_namelist_case(
        self,
        mock_grid,
        tmp_path,
        model_path,
        golden_filename: str | None,
        param_overrides: dict[str, int] | None = None,
        *,
        cdr_lite: bool = False,
        carbonate_sensitivity: Any = None,
        capture: dict[str, Any] | None = None,
        run_time_overrides: dict[str, Any] | None = None,
        children: dict[str, Any] | None = None,
        grid_kwargs_parent: dict[str, Any] | None = None,
        roms_ref: str | None = None,
    ) -> str:
        """Shared body for the golden namelist tests: drives the real
        ``generate_inputs()`` -> ``configure_build()`` chain against ``model_path``
        and diffs the rendered ``namelist.nml`` against
        ``tests/fixtures/<golden_filename>``.

        Factored out (rather than ``pytest.mark.parametrize``) so
        ``UPDATE_GOLDEN=1 pytest -k <test name>`` regenerates exactly one fixture
        at a time -- the two golden tests stay independently selectable and the
        pre-existing fixture is never at risk from a run targeting the other.

        Returns the normalized rendered namelist text (workdir paths replaced by
        ``<WORKDIR>``) so callers can layer additional assertions on top of the
        byte-for-byte golden comparison. ``param_overrides`` is merged into the
        blueprint's ``model_settings["param"]`` before processing; pass
        ``golden_filename=None`` to skip the golden comparison.

        ``cdr_lite=True`` runs ``bgc_mode: cdr_lite`` instead: a physics-only
        forcing and a "simple" CDR forcing built by the REAL
        ``rt.CDRForcing`` (grid-less, saved to a real netCDF) rather than a mock,
        so the tracer counts the namelist carries are read off roms-tools' own
        generated tracer axis -- exactly what the ``CDR_LITE`` build sees.

        ``carbonate_sensitivity`` is handed to ``build_forge_blueprint`` as is (a
        ``cdr_lite`` case's user-supplied ``_cdrgas`` files). ``capture``, if given,
        receives the run's objects -- ``cfg`` (the resolved ForgeBlueprint),
        ``builder`` (the ForgeExecutor) and ``emitted`` (the ucla_roms blueprint
        ``generate_inputs`` returned) -- for assertions beyond the namelist.
        ``run_time_overrides``, ``children``, ``grid_kwargs_parent`` and
        ``roms_ref`` (a per-run override of the spec's ucla-roms pin) are handed
        to ``build_forge_blueprint`` as is; each grid built from the kwargs is a
        mock of those dimensions.
        """
        mode_kwargs: dict[str, Any] = (
            {
                "bgc_mode": "cdr_lite",
                "cdr": {"mode": "simple", "cdr_forcing": self._CDR_LITE_FORCING},
            }
            if cdr_lite
            else {"cdr_forcing": self._CDR_FORCING}
        )
        cfg = build_forge_blueprint(
            model_path=model_path,
            grid_name="test-tiny",
            grid_kwargs=self._GRID_KWARGS,
            open_boundaries=self._BOUNDARIES,
            partitioning=self._PARTITIONING,
            start_date=datetime(2012, 1, 1),
            end_date=datetime(2012, 1, 2),
            description="Golden namelist test",
            dt=7200,
            forcing_inputs=_CDR_LITE_FORCING_INPUTS if cdr_lite else _FORCING_INPUTS,
            output_settings=_OUTPUT_SETTINGS,
            carbonate_sensitivity=carbonate_sensitivity,
            run_time_overrides=run_time_overrides,
            children=children,
            grid_kwargs_parent=grid_kwargs_parent,
            roms_ref=roms_ref,
            **mode_kwargs,
            # Explicit False (matches cson_roms-marbl_v0.1's own default) so both
            # golden cases stay decoupled from PIO: roms-marbl-0.5-default bakes in
            # use_pio: true, which would otherwise route grid generation through
            # the real ``nccopy`` CDF-5 conversion (_pio_finalize) -- unrelated to
            # the versioned-namelist behavior this test targets, and incompatible
            # with the mocked (empty-file) grid.save() used here.
            use_pio=False,
        )
        if param_overrides:
            cfg.model_settings["param"].update(param_overrides)

        grid_mock = _create_grid_mock()
        grid_mock.nx = self._GRID_KWARGS["nx"]
        grid_mock.ny = self._GRID_KWARGS["ny"]
        grid_mock.N = self._GRID_KWARGS["N"]
        grid_mock.theta_s = self._GRID_KWARGS["theta_s"]
        grid_mock.theta_b = self._GRID_KWARGS["theta_b"]
        grid_mock.hc = self._GRID_KWARGS["hc"]
        grid_mock.save.side_effect = self._touch_save
        mock_grid.return_value = grid_mock

        def _nested_grid(**kwargs):
            nested = _create_grid_mock()
            for key in ("nx", "ny", "N", "theta_s", "theta_b", "hc"):
                setattr(nested, key, kwargs[key])
            nested.save.side_effect = self._touch_save
            return nested

        if children or grid_kwargs_parent:
            mock_grid.side_effect = _nested_grid

        run_dir = tmp_path / "run"
        host = HostPaths(
            working_dir=run_dir,
            source_data_cache=run_dir,
            system="test",
        )
        with patch(
            "cstar.applications.forge.executor.rt.align_grids",
            side_effect=lambda _parent, grid, **_kw: grid,
        ):
            builder = ForgeExecutor.from_forge_blueprint(cfg, host=host)
        builder.src_data = self._mock_source_data(tmp_path)

        with (
            patch(
                "cstar.applications.forge.input_generator.rt.InitialConditions"
            ) as mock_ic,
            patch(
                "cstar.applications.forge.input_generator.rt.SurfaceForcing"
            ) as mock_surface,
            patch(
                "cstar.applications.forge.input_generator.rt.BoundaryForcing"
            ) as mock_boundary,
            patch(
                "cstar.applications.forge.input_generator.rt.TidalForcing"
            ) as mock_tidal,
            patch(
                "cstar.applications.forge.input_generator.rt.RiverForcing"
            ) as mock_river,
            (
                contextlib.nullcontext(MagicMock())
                if cdr_lite
                else patch("cstar.applications.forge.input_generator.rt.CDRForcing")
            ) as mock_cdr,
            # the grid is a mock: no release positions to check it against
            patch(
                "cstar.applications.forge.input_generator.check_cdr_release_positions"
            ),
            patch(
                "cstar.applications.forge.input_generator.source_datasets.STREAMABLE_SOURCES",
                {"ERA5"},
            ),
            patch(
                "cstar.applications.forge.input_generator.rt.make_nesting_info",
                side_effect=lambda _grid, _child, path, **_kw: Path(path).touch(),
            ) as mock_nesting,
        ):
            mock_ic_instance = MagicMock()
            mock_ic_instance.save.side_effect = self._touch_save_list
            mock_ic.return_value = mock_ic_instance

            mock_surface_instance = MagicMock()
            mock_surface_instance.save.side_effect = self._touch_save
            mock_surface_instance.use_coarse_grid = False
            mock_surface.return_value = mock_surface_instance

            # rt.BoundaryForcing is a container, not one merged save: `.physics`
            # plus one `.bgc` entry per bgc source, each written by its OWN
            # `.save()` call -- _generate_boundary_forcing drives them separately
            # so serialization can be set per source (BgcSourceItem.serialize_dask).
            # The bundled glorys-era5-unified ForcingSpec has one boundary bgc source.
            mock_boundary_instance = MagicMock()
            mock_boundary_instance.physics.save.side_effect = self._touch_save_list
            mock_boundary_bgc = MagicMock()
            mock_boundary_bgc.save.side_effect = self._touch_save_list
            mock_boundary_instance.bgc = [] if cdr_lite else [mock_boundary_bgc]
            mock_boundary.return_value = mock_boundary_instance

            mock_tidal_instance = MagicMock()
            mock_tidal_instance.save.side_effect = self._touch_save
            mock_tidal_instance.ntides = 15
            mock_tidal.return_value = mock_tidal_instance

            mock_river_instance = MagicMock()
            mock_river_instance.save.side_effect = self._touch_save
            mock_river_instance.ds = xr.Dataset(
                {
                    "river_volume": (["nriver", "time"], np.zeros((3, 2))),
                    "river_tracer": (
                        ["nriver", "time", "tracer"],
                        np.zeros((3, 2, 2)),
                    ),
                }
            )
            mock_river.return_value = mock_river_instance

            mock_cdr_instance = MagicMock()
            mock_cdr_instance.save.side_effect = self._touch_save
            mock_releases = MagicMock()
            mock_releases.__len__.return_value = 2
            mock_releases.release_type = "volume"
            mock_cdr_instance.releases = mock_releases
            mock_cdr.return_value = mock_cdr_instance

            emitted = builder.generate_inputs(clobber=True, use_dask=False, test=False)

        if capture is not None:
            capture.update(
                cfg=cfg, builder=builder, emitted=emitted, nesting=mock_nesting
            )

        # The §3a fix's whole point: these generation-derived values must survive
        # configure_build's overlay, not get reverted to resolver-time placeholders.
        assert builder._settings_run_time["river_frc"]["nriv"] == 3
        assert builder._settings_run_time["tides"]["ntides"] == 15
        assert builder._settings_run_time["cdr_frc"]["ncdr_parm"] == 2
        if cdr_lite:
            # No MARBL: no cdr_output. The tracer counts are read off the CDR
            # forcing's axis during generation and must survive the overlay below.
            assert builder._settings_run_time["cdr_output"]["do_cdr_output"] is False
            assert builder._settings_run_time["param"]["nt_cdr_oae"] == 1
            assert builder._settings_run_time["param"]["nt_cdr_dor"] == 1
        else:
            assert builder._settings_run_time["cdr_output"]["do_cdr_output"] is True

        from cstar.applications.forge.engine import split_model_settings

        run_ov, compile_ov = split_model_settings(cfg)
        with patch(
            "cstar.applications.forge.executor.render_roms_settings"
        ) as mock_render:
            mock_render.return_value = {
                "location": str(builder.compile_time_code_dir),
                "filter": {"files": ["cppdefs.opt"]},
                "branch": "main",
            }
            builder.configure_build(
                compile_time_settings=compile_ov, run_time_settings=run_ov
            )

        assert builder._settings_run_time["river_frc"]["nriv"] == 3
        assert builder._settings_run_time["tides"]["ntides"] == 15
        assert builder._settings_run_time["cdr_frc"]["ncdr_parm"] == 2
        if cdr_lite:
            # configure_build sized the per-tracer arrays and the cppdefs.opt
            # render from the generation-derived counts, not the stored zeros.
            assert mock_render.call_args_list[0].kwargs["n_tracers"] == 5
            assert builder._settings_compile_time["cppdefs"]["cdr_lite"] is True
            assert (
                builder._settings_run_time["cdr_lite_output"]["do_cdr_lite_output"]
                is True
            )

        namelist_path = builder.run_time_code_dir / "namelist.nml"
        assert namelist_path.exists()
        raw = namelist_path.read_text()

        # Host-rooted absolute paths (grdname/inifile/frcfiles/output_root_name/...)
        # are the only non-deterministic content; normalize both the raw and the
        # OS-resolved (e.g. macOS /private-prefixed) forms of the working dir.
        normalized = raw.replace(str(run_dir.resolve()), "<WORKDIR>").replace(
            str(run_dir), "<WORKDIR>"
        )

        if golden_filename is None:
            return normalized
        golden_path = Path(__file__).parent / "fixtures" / golden_filename

        if os.environ.get("UPDATE_GOLDEN"):
            golden_path.write_text(normalized)
            pytest.fail(
                f"UPDATE_GOLDEN=1: wrote {golden_path}. Review the diff and commit "
                "it, then rerun without UPDATE_GOLDEN to confirm the test passes."
            )

        golden = golden_path.read_text()
        assert normalized == golden, (
            f"Rendered namelist.nml drifted from "
            f"cstar/tests/unit_tests/applications/forge/fixtures/{golden_filename}. "
            "If this is an intentional schema/default/template change, regenerate "
            "with UPDATE_GOLDEN=1 pytest "
            "cstar/tests/unit_tests/applications/forge/test_executor.py -k "
            "<this test name>, "
            "review the diff, and commit the updated fixture; otherwise this is a "
            "regression."
        )
        return normalized

    def _generate_inputs_no_cdr_forcing(
        self,
        mock_grid,
        tmp_path,
        model_path=_MODEL_PATH_ROMS070,
        stored_model_settings=None,
        param_overrides=None,
        roms_ref=None,
    ):
        """Builds against ``model_path`` (default: the 0.7.0-pinned
        ``_MODEL_PATH_ROMS070``, so ``cdr_lite_output``/``cdr_gas_exch_output``
        exist in ``model_settings``) and runs the real ``generate_inputs()``, but --
        unlike ``_run_golden_namelist_case`` -- with NO CDR forcing configured
        (no ``_CDR_FORCING`` kwarg), so ``cdr_output.do_cdr_output`` and
        ``cppdefs.cdr_forcing`` both stay False. That isolates the CDR
        tracer/gas-exchange output tests below from the ``do_cdr_output`` net:
        with CDR forcing on, that net would flip ``cdr_forcing`` first and the
        tracer/gas-exchange net's own effect couldn't be observed.

        Reuses the same mocked roms-tools construction classes as
        ``_run_golden_namelist_case``, minus ``rt.CDRForcing`` (never invoked
        here -- no CDR forcing is configured). Returns ``(cfg, builder)`` after
        ``generate_inputs()`` -- callers mutate ``cfg.model_settings`` (as a
        wizard accordion edit would, after the resolver and generation both
        already ran) and then drive ``configure_build`` themselves.

        ``stored_model_settings`` sections are written into
        ``cfg.model_settings`` *before* the executor is constructed, i.e. as a
        stored (hand-edited or older) blueprint carries them rather than as a
        post-resolve edit. ``param_overrides`` (e.g. CDR tracer counts) are merged
        into ``model_settings["param"]`` the same way, so the executor's tracer
        count sees them. ``roms_ref`` overrides the spec's ucla-roms pin.
        """
        cfg = build_forge_blueprint(
            model_path=model_path,
            roms_ref=roms_ref,
            grid_name="test-tiny",
            grid_kwargs=self._GRID_KWARGS,
            open_boundaries=self._BOUNDARIES,
            partitioning=self._PARTITIONING,
            start_date=datetime(2012, 1, 1),
            end_date=datetime(2012, 1, 2),
            dt=7200,
            forcing_inputs=_FORCING_INPUTS,
            output_settings=_OUTPUT_SETTINGS,
            use_pio=False,
        )
        assert cfg.model_settings["cdr_output"]["do_cdr_output"] is False
        assert cfg.model_settings["cppdefs"]["cdr_forcing"] is False
        cfg.model_settings.update(copy.deepcopy(stored_model_settings or {}))
        cfg.model_settings["param"].update(param_overrides or {})

        grid_mock = _create_grid_mock()
        grid_mock.nx = self._GRID_KWARGS["nx"]
        grid_mock.ny = self._GRID_KWARGS["ny"]
        grid_mock.N = self._GRID_KWARGS["N"]
        grid_mock.theta_s = self._GRID_KWARGS["theta_s"]
        grid_mock.theta_b = self._GRID_KWARGS["theta_b"]
        grid_mock.hc = self._GRID_KWARGS["hc"]
        grid_mock.save.side_effect = self._touch_save
        mock_grid.return_value = grid_mock

        run_dir = tmp_path / "run"
        host = HostPaths(working_dir=run_dir, source_data_cache=run_dir, system="test")
        builder = ForgeExecutor.from_forge_blueprint(cfg, host=host)
        builder.src_data = self._mock_source_data(tmp_path)

        with (
            patch(
                "cstar.applications.forge.input_generator.rt.InitialConditions"
            ) as mock_ic,
            patch(
                "cstar.applications.forge.input_generator.rt.SurfaceForcing"
            ) as mock_surface,
            patch(
                "cstar.applications.forge.input_generator.rt.BoundaryForcing"
            ) as mock_boundary,
            patch(
                "cstar.applications.forge.input_generator.rt.TidalForcing"
            ) as mock_tidal,
            patch(
                "cstar.applications.forge.input_generator.rt.RiverForcing"
            ) as mock_river,
            patch(
                "cstar.applications.forge.input_generator.source_datasets.STREAMABLE_SOURCES",
                {"ERA5"},
            ),
        ):
            mock_ic_instance = MagicMock()
            mock_ic_instance.save.side_effect = self._touch_save_list
            mock_ic.return_value = mock_ic_instance

            mock_surface_instance = MagicMock()
            mock_surface_instance.save.side_effect = self._touch_save
            mock_surface_instance.use_coarse_grid = False
            mock_surface.return_value = mock_surface_instance

            mock_boundary_instance = MagicMock()
            mock_boundary_instance.physics.save.side_effect = self._touch_save_list
            mock_boundary_bgc = MagicMock()
            mock_boundary_bgc.save.side_effect = self._touch_save_list
            mock_boundary_instance.bgc = [mock_boundary_bgc]
            mock_boundary.return_value = mock_boundary_instance

            mock_tidal_instance = MagicMock()
            mock_tidal_instance.save.side_effect = self._touch_save
            mock_tidal_instance.ntides = 15
            mock_tidal.return_value = mock_tidal_instance

            mock_river_instance = MagicMock()
            mock_river_instance.save.side_effect = self._touch_save
            mock_river_instance.ds = xr.Dataset(
                {
                    "river_volume": (["nriver", "time"], np.zeros((3, 2))),
                    "river_tracer": (
                        ["nriver", "time", "tracer"],
                        np.zeros((3, 2, 2)),
                    ),
                }
            )
            mock_river.return_value = mock_river_instance

            builder.generate_inputs(clobber=True, use_dask=False, test=False)

        assert builder._settings_run_time["cdr_output"]["do_cdr_output"] is False
        assert builder._settings_compile_time["cppdefs"]["cdr_forcing"] is False
        return cfg, builder

    def _configure_build_for(self, cfg, builder):
        """Drives ``configure_build`` from ``cfg.model_settings`` (post any test
        mutation), mirroring the second half of ``_run_golden_namelist_case``.
        """
        from cstar.applications.forge.engine import split_model_settings

        run_ov, compile_ov = split_model_settings(cfg)
        with patch(
            "cstar.applications.forge.executor.render_roms_settings"
        ) as mock_render:
            mock_render.return_value = {
                "location": str(builder.compile_time_code_dir),
                "filter": {"files": ["cppdefs.opt"]},
                "branch": "main",
            }
            builder.configure_build(
                compile_time_settings=compile_ov, run_time_settings=run_ov
            )

    def test_configure_build_emits_no_pydantic_serializer_warnings(
        self, mock_grid, tmp_path, recwarn
    ):
        """After ``generate_inputs()`` the in-memory blueprint is built with
        ``model_construct`` from plain dicts, and ``configure_build`` dumps it
        before re-validating. The ``Blueprint`` wrap serializer attributes the
        resulting Pydantic serializer warnings to ``cstar.orchestration.models``,
        so a filter keyed on ``module="pydantic"`` let every one reach the user.
        """
        cfg, builder = self._generate_inputs_no_cdr_forcing(
            mock_grid, tmp_path, model_path=_MODEL_PATH_ROMS0110
        )
        recwarn.clear()

        self._configure_build_for(cfg, builder)

        assert not [
            w for w in recwarn if "Pydantic serializer warnings" in str(w.message)
        ]

    def test_configure_build_cdr_lite_output_forces_cdr_forcing_end_to_end(
        self, mock_grid, tmp_path
    ):
        """The CDR tracer/gas-exchange output net added alongside the
        do_cdr_output net (see TestForgeExecutorBuildAndRun): a 0.7.0-pinned
        blueprint where a wizard accordion edit sets
        ``cdr_lite_output.do_cdr_lite_output=True`` *after* the resolver
        (and generation) ran -- ``cppdefs.cdr_forcing`` stays at its
        resolved-False value -- must still get ``cdr_forcing`` forced True at
        ``configure_build`` time. Before the fix, configure_build never
        re-checked this, so CDR_FORCING stayed undefined and ucla-roms
        silently never compiled the tracer output module the namelist
        enables.
        """
        cfg, builder = self._generate_inputs_no_cdr_forcing(
            mock_grid, tmp_path, param_overrides={"nt_cdr_oae": 1}
        )
        cfg.model_settings["cdr_lite_output"]["do_cdr_lite_output"] = True
        assert cfg.model_settings["cppdefs"]["cdr_forcing"] is False

        self._configure_build_for(cfg, builder)

        assert (
            builder._settings_run_time["cdr_lite_output"]["do_cdr_lite_output"] is True
        )
        assert builder._settings_compile_time["cppdefs"]["cdr_forcing"] is True
        namelist = (builder.run_time_code_dir / "namelist.nml").read_text()
        assert "do_cdr_tracer_output = .true." in namelist

    def test_configure_build_cdr_gas_exch_output_forces_cdr_forcing_end_to_end(
        self, mock_grid, tmp_path
    ):
        """Mirrors test_configure_build_cdr_lite_output_forces_cdr_forcing_end_to_end
        for the gas-exchange output stream.
        """
        cfg, builder = self._generate_inputs_no_cdr_forcing(mock_grid, tmp_path)
        cfg.model_settings["cdr_gas_exch_output"]["do_cdr_gas_exch_output"] = True
        assert cfg.model_settings["cppdefs"]["cdr_forcing"] is False

        self._configure_build_for(cfg, builder)

        assert (
            builder._settings_run_time["cdr_gas_exch_output"]["do_cdr_gas_exch_output"]
            is True
        )
        assert builder._settings_compile_time["cppdefs"]["cdr_forcing"] is True

    def test_configure_build_accepts_cdr_lite_output_without_marbl_end_to_end(
        self, mock_grid, tmp_path
    ):
        """The tracer stream needs CDR_FORCING but not MARBL (the CDR tracers
        exist without BGC), so a stored/hand-edited blueprint that turns MARBL
        off and enables tracer output still builds, with CDR_FORCING forced on.
        C-Star encodes this intended rule rather than ucla-roms 0.7.0/0.8.0's
        MARBL-only compile guard.
        """
        cfg, builder = self._generate_inputs_no_cdr_forcing(
            mock_grid, tmp_path, param_overrides={"nt_cdr_oae": 1}
        )
        cfg.model_settings["cdr_lite_output"]["do_cdr_lite_output"] = True
        cfg.model_settings["cppdefs"]["marbl"] = False
        cfg.model_settings["param"]["ntrc_bio"] = 0  # no BGC tracers without MARBL

        self._configure_build_for(cfg, builder)

        assert builder._settings_compile_time["cppdefs"]["marbl"] is False
        assert builder._settings_compile_time["cppdefs"]["cdr_forcing"] is True

    def test_configure_build_rejects_cdr_gas_exch_output_without_marbl_end_to_end(
        self, mock_grid, tmp_path
    ):
        """Mirrors test_configure_build_rejects_cdr_output_without_marbl (in
        TestForgeExecutorBuildAndRun) for the gas-exchange output stream, which
        genuinely needs MARBL: a stored/hand-edited blueprint that turns MARBL
        off after the resolver ran must not bake CDR_FORCING into cppdefs.opt
        for a module ucla-roms cannot compile without MARBL.
        """
        cfg, builder = self._generate_inputs_no_cdr_forcing(mock_grid, tmp_path)
        cfg.model_settings["cdr_gas_exch_output"]["do_cdr_gas_exch_output"] = True
        cfg.model_settings["cppdefs"]["marbl"] = False

        with pytest.raises(ValueError, match="do_cdr_gas_exch_output"):
            self._configure_build_for(cfg, builder)

    def test_configure_build_rejects_bgc_tracers_without_marbl_end_to_end(
        self, mock_grid, tmp_path
    ):
        """A stored blueprint with MARBL off but the ModelSpec's ntrc_bio still set
        (what the resolver wrote for bgc_mode="none" before it zeroed ntrc_bio)
        must fail at configure_build: ROMS would allocate the BGC tracers but
        nothing would name them.
        """
        cfg, builder = self._generate_inputs_no_cdr_forcing(mock_grid, tmp_path)
        cfg.model_settings["cppdefs"]["marbl"] = False
        assert cfg.model_settings["param"]["ntrc_bio"] > 0

        with pytest.raises(ValueError, match="param.ntrc_bio"):
            self._configure_build_for(cfg, builder)

    @pytest.mark.parametrize(
        ("model_path", "roms_ref", "request_key", "value"),
        [
            (_MODEL_PATH_ROMS0110, None, "use_constant_fe", True),
            (_MODEL_PATH_ROMS0170, "0.18.0", "marbl_tendency_limit", "cell"),
        ],
    )
    def test_configure_build_rejects_marbl_bgc_requests_without_marbl_end_to_end(
        self, mock_grid, tmp_path, model_path, roms_ref, request_key, value
    ):
        """A stored blueprint with MARBL off but constant iron or the tendency
        filter requested must fail at configure_build: ucla-roms never reads
        ``&MARBL_BIOGEOCHEMISTRY_SETTINGS`` without MARBL, so the request would
        be silently ignored. ``ntrc_bio`` is zeroed so the tracer-count net, which
        runs first, does not fire instead.
        """
        cfg, builder = self._generate_inputs_no_cdr_forcing(
            mock_grid, tmp_path, model_path=model_path, roms_ref=roms_ref
        )
        cfg.model_settings["cppdefs"]["marbl"] = False
        cfg.model_settings["param"]["ntrc_bio"] = 0
        cfg.model_settings["marbl_bgc"][request_key] = value

        with pytest.raises(
            ValueError, match=rf"marbl_bgc\.{request_key}.*MARBL is off"
        ):
            self._configure_build_for(cfg, builder)

    def test_configure_build_names_roms_marbl_gpu_for_a_0_18_setting_end_to_end(
        self, mock_grid, tmp_path
    ):
        """A stored GPU blueprint on roms-marbl-gpu 0.3.0 (the 0.17.0 namelist) that
        turns the smoother off, as the default GPU spec does, or asks for a tracer
        advection scheme, fails at configure_build naming the roms-marbl-gpu
        release that reads them.
        """
        cfg, builder = self._generate_inputs_no_cdr_forcing(
            mock_grid,
            tmp_path,
            model_path=_MODEL_PATH_GPU0310,
            roms_ref="0.3.0",
        )
        assert cfg.model_settings["vertical_mixing"]["lmd_vsmooth"] is False
        with pytest.raises(
            ValueError,
            match=r"lmd_vsmooth=False requires roms-marbl-gpu >= 0\.3\.1; the pinned",
        ):
            self._configure_build_for(cfg, builder)

        # A section the 0.17.0 namelist lacks, in the overrides and in the stored
        # settings the executor is built from: each is pruned on its own.
        tracer_advection = {"passive_horizontal": "hsimt"}
        cfg.model_settings["vertical_mixing"]["lmd_vsmooth"] = True
        cfg.model_settings["tracer_advection"] = tracer_advection
        refused = r"tracer_advection needs roms-marbl-gpu >= 0\.3\.1\."
        with pytest.raises(ValueError, match=refused):
            self._configure_build_for(cfg, builder)
        (tmp_path / "stored").mkdir()
        cfg, builder = self._generate_inputs_no_cdr_forcing(
            mock_grid,
            tmp_path / "stored",
            model_path=_MODEL_PATH_GPU0310,
            roms_ref="0.3.0",
            stored_model_settings={
                "vertical_mixing": {**cfg.model_settings["vertical_mixing"]},
                "tracer_advection": tracer_advection,
            },
        )
        with pytest.raises(ValueError, match=refused):
            self._configure_build_for(cfg, builder)

    def test_configure_build_rejects_tracer_advection_conflicts_end_to_end(
        self, mock_grid, tmp_path
    ):
        """A stored blueprint whose tracer-advection settings ROMS stops on (a
        vertical scheme with mpdata), or with the spline switch Forge refuses from
        0.18.0, must fail at configure_build, before the build is spent.
        """
        cfg, builder = self._generate_inputs_no_cdr_forcing(
            mock_grid,
            tmp_path,
            model_path=_MODEL_PATH_ROMS0170,
            roms_ref="0.18.0",
            stored_model_settings={"tracer_advection": {"passive_vertical": "c4"}},
        )
        self._configure_build_for(cfg, builder)  # parabolic_splines is off in the spec

        cfg.model_settings["cppdefs"]["parabolic_splines"] = True
        with pytest.raises(ValueError, match=r"parabolic_splines.*choose 'spline'"):
            self._configure_build_for(cfg, builder)

        cfg.model_settings["cppdefs"]["parabolic_splines"] = False
        cfg.model_settings["tracer_advection"]["passive_horizontal"] = "mpdata"
        with pytest.raises(ValueError, match=r"tracer_advection: .*advects vertically"):
            self._configure_build_for(cfg, builder)

    @pytest.mark.parametrize(
        ("model_path", "rejected"),
        [(_MODEL_PATH_ROMS0140, True), (_MODEL_PATH_ROMS0130, False)],
    )
    def test_configure_build_rejects_physics_only_forcing_with_marbl_end_to_end(
        self, mock_grid, tmp_path, model_path, rejected
    ):
        """The net for stored or hand-edited blueprints run with validate=False: a
        MARBL build whose boundary and initial conditions carry no BGC sources is
        refused on ucla-roms >= 0.14.0, which stops on it at startup, and accepted
        below it. The sources are stripped from the executor's forcing after
        generation, which the mocked roms-tools objects would not survive before.
        """
        cfg, builder = self._generate_inputs_no_cdr_forcing(
            mock_grid, tmp_path, model_path=model_path
        )
        builder.forcing.boundary.bgc_sources = []
        builder.forcing.initial_conditions.bgc_sources = []

        if rejected:
            with pytest.raises(ValueError, match=r"have no BGC sources"):
                self._configure_build_for(cfg, builder)
        else:
            self._configure_build_for(cfg, builder)

    @pytest.mark.parametrize(
        ("model_path", "rejected"),
        [(_MODEL_PATH_ROMS0130, True), (_MODEL_PATH_ROMS0120, False)],
    )
    def test_configure_build_checks_averages_against_the_marbl_step_end_to_end(
        self, mock_grid, tmp_path, model_path, rejected
    ):
        """The net for stored blueprints: an accordion edit after the resolver ran
        turns on a ``_bgc_dia_avg`` window that does not end on a MARBL step
        (5400 s at dt 1800 s, so MARBL steps every 3600 s), which ucla-roms >=
        0.13.0 stops on at startup and 0.12.0 runs.
        """
        cfg, builder = self._generate_inputs_no_cdr_forcing(
            mock_grid, tmp_path, model_path=model_path
        )
        cfg.model_settings["time_stepping"]["dt"] = 1800
        cfg.model_settings["bgc"].update(wrt_avg_dia=True, output_period_avg_dia=5400)

        if rejected:
            with pytest.raises(
                ValueError, match=r"bgc_settings\.output_period_bgc_avg_dia"
            ):
                self._configure_build_for(cfg, builder)
        else:
            self._configure_build_for(cfg, builder)

    @pytest.mark.parametrize(
        ("sal_restore", "rejected"), [(False, True), (True, False)]
    )
    def test_configure_build_checks_restoring_flux_output_end_to_end(
        self, mock_grid, tmp_path, sal_restore, rejected
    ):
        """The net for stored blueprints: ``wrt_rstflx`` on a 0.13.0 build that
        restores nothing, which ucla-roms stops on at startup.
        """
        cfg, builder = self._generate_inputs_no_cdr_forcing(
            mock_grid, tmp_path, model_path=_MODEL_PATH_ROMS0130
        )
        rst_period = cfg.model_settings["ocean_vars"]["output_period_rst"]
        cfg.model_settings["surf_flux"].update(
            wrt_rstflx=True, output_period=rst_period, nrpf=1
        )
        cfg.model_settings["cppdefs"]["sal_restore"] = sal_restore

        if rejected:
            with pytest.raises(ValueError, match=r"wrt_rstflx .*restores nothing"):
                self._configure_build_for(cfg, builder)
        else:
            self._configure_build_for(cfg, builder)
            nml = f90nml.read(builder.run_time_code_dir / "namelist.nml")
            assert nml["surf_flx_output_settings"]["wrt_rstflx"] is True

    def test_configure_build_accepts_constant_fe_with_marbl_end_to_end(
        self, mock_grid, tmp_path
    ):
        cfg, builder = self._generate_inputs_no_cdr_forcing(
            mock_grid, tmp_path, model_path=_MODEL_PATH_ROMS0110
        )
        cfg.model_settings["marbl_bgc"].update(
            use_constant_fe=True, constant_fe_value=5.0e-4
        )

        self._configure_build_for(cfg, builder)

        nml = f90nml.read(builder.run_time_code_dir / "namelist.nml")
        assert nml["marbl_biogeochemistry_settings"]["use_constant_fe"] is True
        assert nml["marbl_biogeochemistry_settings"]["constant_fe_value"] == 5.0e-4

    def test_configure_build_rejects_constant_fe_on_a_pre_0_11_0_pin_end_to_end(
        self, mock_grid, tmp_path
    ):
        """The tier gate's net: a blueprint pinned to ucla-roms 0.10.1 that asks
        for constant iron (a hand edit, or an override the resolver does not
        validate against the tier) must not build a namelist that silently
        drops the request.
        """
        cfg, builder = self._generate_inputs_no_cdr_forcing(
            mock_grid, tmp_path, model_path=_MODEL_PATH_ROMS0100
        )
        cfg.model_settings["marbl_bgc"]["use_constant_fe"] = True

        with pytest.raises(ValueError, match=r"requires ucla-roms >= 0\.11\.0"):
            self._configure_build_for(cfg, builder)

    def test_configure_build_prunes_version_gated_sections_for_0_6_pin_end_to_end(
        self, mock_grid, tmp_path, caplog
    ):
        """The build-time twin of the resolver's version-gated pruning: a
        0.6.x-pinned blueprint (``RunTimeSettingsV0_6_0``, no CDR tracer/
        gas-exchange streams) whose stored settings gained the 0.7.0-only
        ``cdr_lite_output``/``cdr_gas_exch_output`` sections (switched off, as
        the shared OutputSpecs carry them) -- a hand edit, or a snapshot taken
        before the resolver pruned them -- builds without them. Before the fix,
        the stale sections still reached the CDR output net.
        """
        stale = {
            "cdr_lite_output": {
                "do_cdr_lite_output": False,
                "output_period": 3600.0,
                "nrpf": 4,
            },
            "cdr_gas_exch_output": {
                "do_cdr_gas_exch_output": False,
                "output_period": 3600.0,
                "nrpf": 4,
            },
        }
        cfg, builder = self._generate_inputs_no_cdr_forcing(
            mock_grid,
            tmp_path,
            model_path=_MODEL_PATH_ROMS060,
            stored_model_settings=stale,
        )

        with caplog.at_level(logging.INFO, logger="cstar.applications.forge.executor"):
            self._configure_build_for(cfg, builder)

        assert "cdr_lite_output" not in builder._settings_run_time
        assert "cdr_gas_exch_output" not in builder._settings_run_time
        assert builder._settings_compile_time["cppdefs"]["cdr_forcing"] is False
        namelist = (builder.run_time_code_dir / "namelist.nml").read_text()
        assert "&cdr_tracer_output_settings" not in namelist
        assert "&cdr_gas_exch_output_settings" not in namelist
        prune_logs = [
            r.getMessage()
            for r in caplog.records
            if r.levelno == logging.INFO and "pruned" in r.getMessage()
        ]
        assert len(prune_logs) == 1
        assert "cdr_gas_exch_output" in prune_logs[0]
        assert "cdr_lite_output" in prune_logs[0]
        assert "RunTimeSettingsV0_6_0" in prune_logs[0]

        # Re-entry: the incoming overrides still carry the stale sections, so
        # they are pruned too, not rejected by the unknown-key merge guard.
        self._configure_build_for(cfg, builder)
        assert "cdr_lite_output" not in builder._settings_run_time

    def test_configure_build_rejects_enabled_version_gated_section_for_0_6_pin(
        self, mock_grid, tmp_path
    ):
        """A 0.6.x pin cannot honor an enabled 0.7.0-only stream: configure_build
        raises rather than silently dropping the request (the stale enabled
        flag used to force ``cdr_forcing`` on for a stream the release cannot
        write).
        """
        stale = {"cdr_lite_output": {"do_cdr_lite_output": True}}
        cfg, builder = self._generate_inputs_no_cdr_forcing(
            mock_grid,
            tmp_path,
            model_path=_MODEL_PATH_ROMS060,
            stored_model_settings=stale,
        )

        with pytest.raises(
            ValueError,
            match=r"cdr_lite_output\.do_cdr_lite_output.*RunTimeSettingsV0_6_0",
        ):
            self._configure_build_for(cfg, builder)

    def test_configure_build_keeps_version_gated_sections_for_0_7_pin_end_to_end(
        self, mock_grid, tmp_path, caplog
    ):
        """Counterpart of the 0.6.x pruning test: a 0.7.0-pinned blueprint's
        schema models ``cdr_lite_output``/``cdr_gas_exch_output``, so
        ``configure_build`` keeps both sections (and the enabled tracer stream
        still forces ``cppdefs.cdr_forcing``) and logs no prune.
        """
        cfg, builder = self._generate_inputs_no_cdr_forcing(
            mock_grid, tmp_path, param_overrides={"nt_cdr_oae": 1}
        )
        cfg.model_settings["cdr_lite_output"]["do_cdr_lite_output"] = True

        with caplog.at_level(logging.INFO, logger="cstar.applications.forge.executor"):
            self._configure_build_for(cfg, builder)

        assert (
            builder._settings_run_time["cdr_lite_output"]["do_cdr_lite_output"] is True
        )
        assert "cdr_gas_exch_output" in builder._settings_run_time
        assert builder._settings_compile_time["cppdefs"]["cdr_forcing"] is True
        namelist = (builder.run_time_code_dir / "namelist.nml").read_text()
        assert "&cdr_tracer_output_settings" in namelist
        assert "&cdr_gas_exch_output_settings" in namelist
        assert not [r for r in caplog.records if "pruned" in r.getMessage()]

    def test_configure_build_rejects_cdr_lite_output_without_tracers(
        self, mock_grid, tmp_path
    ):
        """ucla-roms aborts at init when the CDR-lite output stream is on with
        ``nt_cdr_oae + nt_cdr_dor == 0``; the build-time net says so first.
        """
        cfg, builder = self._generate_inputs_no_cdr_forcing(mock_grid, tmp_path)
        cfg.model_settings["cdr_lite_output"]["do_cdr_lite_output"] = True

        with pytest.raises(ValueError, match="param.nt_cdr_oae"):
            self._configure_build_for(cfg, builder)

    def test_configure_build_renames_legacy_override_sections(
        self, mock_grid, tmp_path
    ):
        """A programmatic ``run_time_settings`` override still using the pre-0.9.0
        ``cdr_tracer_output`` names is renamed (on a copy -- the caller's dict is
        untouched) instead of rejected as an unknown key or silently dropped.
        """
        cfg, builder = self._generate_inputs_no_cdr_forcing(
            mock_grid, tmp_path, param_overrides={"nt_cdr_oae": 1}
        )
        from cstar.applications.forge.engine import split_model_settings

        run_ov, compile_ov = split_model_settings(cfg)
        run_ov.pop("cdr_lite_output")
        legacy = {"cdr_tracer_output": {"do_cdr_tracer_output": True}}
        run_ov.update(legacy)
        with patch(
            "cstar.applications.forge.executor.render_roms_settings"
        ) as mock_render:
            mock_render.return_value = {
                "location": str(builder.compile_time_code_dir),
                "filter": {"files": ["cppdefs.opt"]},
                "branch": "main",
            }
            builder.configure_build(
                compile_time_settings=compile_ov, run_time_settings=run_ov
            )

        assert legacy == {"cdr_tracer_output": {"do_cdr_tracer_output": True}}
        assert "cdr_tracer_output" not in builder._settings_run_time
        assert (
            builder._settings_run_time["cdr_lite_output"]["do_cdr_lite_output"] is True
        )
        assert builder._settings_compile_time["cppdefs"]["cdr_forcing"] is True

    def test_golden_namelist_test_tiny(self, mock_grid, tmp_path):
        self._run_golden_namelist_case(
            mock_grid, tmp_path, _MODEL_PATH, "golden_namelist_test-tiny.nml"
        )

    def test_cdr_tracer_counts_reach_namelist_and_tracer_arrays(
        self, mock_grid, tmp_path
    ):
        """Non-zero ``param.nt_cdr_oae``/``nt_cdr_dor`` on a >= 0.4.0 pin flow
        through the real generate_inputs -> configure_build chain into
        ``&param_settings``, and the per-tracer ``tnu2``/``akt_bak`` arrays are
        sized for the extra tracers (2 + 32 BGC + 2*2 OAE + 1 DOR = 39).
        """
        normalized = self._run_golden_namelist_case(
            mock_grid,
            tmp_path,
            _MODEL_PATH_ROMS070,
            None,
            param_overrides={"nt_cdr_oae": 2, "nt_cdr_dor": 1},
        )
        nml = f90nml.reads(normalized)
        assert nml["param_settings"]["nt_cdr_oae"] == 2
        assert nml["param_settings"]["nt_cdr_dor"] == 1
        assert len(nml["tracer_diff2"]["tnu2"]) == 39
        assert len(nml["vertical_mixing_settings"]["akt_bak"]) == 39

    def test_golden_namelist_test_tiny_roms050(self, mock_grid, tmp_path):
        """Same test-tiny domain/forcing/output, but resolved against the
        ``roms-marbl-0.5-default`` ModelSpec (ucla-roms >= 0.5.0) -- proves the
        versioned namelist path end to end: ``configure_build`` threads
        ``code_spec.roms.commit`` ("0.5.0") through to ``write_roms_namelist``,
        which selects ``RunTimeSettingsV0_5_0``/``RomsNamelistV0_5_0``.

        The two schema-visible differences from the < 0.5.0 golden are: no
        ``nrpf_rst`` in ``&basic_output_settings``, and
        ``output_period_particles``/``nrpf_particles`` (not ``output_period``/
        ``nrpf``) in ``&particles_settings``.
        """
        normalized = self._run_golden_namelist_case(
            mock_grid,
            tmp_path,
            _MODEL_PATH_ROMS050,
            "golden_namelist_test-tiny-roms050.nml",
        )

        basic_output = normalized.split("&basic_output_settings")[1].split("/", 1)[0]
        assert "nrpf_rst" not in basic_output

        particles = normalized.split("&particles_settings")[1].split("/", 1)[0]
        assert "output_period_particles" in particles
        assert "nrpf_particles" in particles
        assert "output_period =" not in particles
        assert "nrpf =" not in particles

    def test_golden_namelist_test_tiny_roms060(self, mock_grid, tmp_path):
        """Same test-tiny domain/forcing/output, but resolved against the
        ``roms-marbl-0.6-default`` ModelSpec (ucla-roms >= 0.6.0) -- proves the
        versioned namelist path selects ``RunTimeSettingsV0_6_0``/
        ``RomsNamelistV0_6_0`` end to end.

        The one schema-visible difference from the roms050 golden is the added
        ``&pio_settings`` group (``pio_stride``); everything else about the
        0.5.0 schema (no ``nrpf_rst``, renamed particles output keys) carries
        forward unchanged since ``RunTimeSettingsV0_6_0``/``RomsNamelistV0_6_0``
        subclass the 0.5.0 variants.

        Test name note: this must NOT contain ``roms050`` -- the legacy golden
        is selected with ``-k "golden_namelist_test_tiny and not roms050 and not
        roms060"`` (see ``docs/developers/forge_internals.rst`` Sec 7), which would
        otherwise also catch this test.
        """
        normalized = self._run_golden_namelist_case(
            mock_grid,
            tmp_path,
            _MODEL_PATH_ROMS060,
            "golden_namelist_test-tiny-roms060.nml",
        )

        basic_output = normalized.split("&basic_output_settings")[1].split("/", 1)[0]
        assert "nrpf_rst" not in basic_output

        particles = normalized.split("&particles_settings")[1].split("/", 1)[0]
        assert "output_period_particles" in particles
        assert "nrpf_particles" in particles

        assert "&pio_settings" in normalized
        pio_settings = normalized.split("&pio_settings")[1].split("/", 1)[0]
        assert "pio_stride = 1" in pio_settings

    def test_golden_namelist_test_tiny_roms070(self, mock_grid, tmp_path):
        """Same test-tiny domain/forcing/output, but resolved against the
        ``roms-marbl-0.7-default`` ModelSpec (ucla-roms >= 0.7.0) -- proves the
        versioned namelist path selects ``RunTimeSettingsV0_7_0``/
        ``RomsNamelistV0_7_0`` end to end.

        The two schema-visible differences from the roms060 golden are the
        added ``&cdr_tracer_output_settings`` (forge's ``cdr_lite_output``, written
        under its 0.7/0.8 names)/``&cdr_gas_exch_output_settings``
        groups; everything else (``&pio_settings``, no ``nrpf_rst``, renamed
        particles output keys) carries forward unchanged since
        ``RunTimeSettingsV0_7_0``/``RomsNamelistV0_7_0`` subclass the 0.6.0
        variants.

        Test name note: this must NOT contain ``roms050``/``roms060`` -- the
        legacy golden is selected with ``-k "golden_namelist_test_tiny and not
        roms050 and not roms060 and not roms070 and not roms090 and not
        roms0110 and not roms0120 and not roms0130 and not roms0140 and not
        roms0150 and not roms0160 and not roms0170 and not roms0180"``, which
        would
        otherwise also catch this test.
        """
        normalized = self._run_golden_namelist_case(
            mock_grid,
            tmp_path,
            _MODEL_PATH_ROMS070,
            "golden_namelist_test-tiny-roms070.nml",
        )

        basic_output = normalized.split("&basic_output_settings")[1].split("/", 1)[0]
        assert "nrpf_rst" not in basic_output

        particles = normalized.split("&particles_settings")[1].split("/", 1)[0]
        assert "output_period_particles" in particles
        assert "nrpf_particles" in particles

        assert "&pio_settings" in normalized
        pio_settings = normalized.split("&pio_settings")[1].split("/", 1)[0]
        assert "pio_stride = 1" in pio_settings

        # nrpf_cdr_trc/nrpf_cdr_gas = 24 (not the Cfg default of 4) -- the
        # "daily-restarts" OutputSpec sets both to match its cdr_output.nrpf.
        assert "&cdr_tracer_output_settings" in normalized
        cdr_trc = normalized.split("&cdr_tracer_output_settings")[1].split("/", 1)[0]
        assert "do_cdr_tracer_output = .false." in cdr_trc
        assert "nrpf_cdr_trc = 24" in cdr_trc

        assert "&cdr_gas_exch_output_settings" in normalized
        cdr_gas = normalized.split("&cdr_gas_exch_output_settings")[1].split("/", 1)[0]
        assert "do_cdr_gas_exch_output = .false." in cdr_gas
        assert "nrpf_cdr_gas = 24" in cdr_gas

    def test_golden_namelist_test_tiny_roms090(self, mock_grid, tmp_path):
        """Same test-tiny domain/forcing/output, but resolved against the
        ``roms-marbl-0.9-default`` ModelSpec (ucla-roms >= 0.9.0) -- proves the
        versioned namelist path selects ``RunTimeSettingsV0_9_0``/
        ``RomsNamelistV0_9_0`` end to end.

        The schema-visible differences from the roms070 golden: forge's
        ``cdr_lite_output`` is written as ``&cdr_lite_output_settings`` (the
        0.9.0 key names, plus ``wrt_gas_exchange``) instead of
        ``&cdr_tracer_output_settings``, and the optional ``&cdr_lite_settings``
        group is added; everything else carries forward.

        Test name note: contains ``roms090`` so the legacy golden's ``-k``
        selector (``... and not roms090``) excludes it, like the other tiers.
        """
        normalized = self._run_golden_namelist_case(
            mock_grid,
            tmp_path,
            _MODEL_PATH_ROMS090,
            "golden_namelist_test-tiny-roms090.nml",
        )

        assert "&cdr_tracer_output_settings" not in normalized
        assert "&cdr_lite_output_settings" in normalized
        cdr_lite_out = normalized.split("&cdr_lite_output_settings")[1].split("/", 1)[0]
        assert "do_cdr_lite_output = .false." in cdr_lite_out
        assert "nrpf_cdr_lite = 24" in cdr_lite_out
        assert "wrt_gas_exchange = .false." in cdr_lite_out
        assert "&cdr_lite_settings" in normalized
        cdr_lite = normalized.split("&cdr_lite_settings")[1].split("/", 1)[0]
        assert "cdr_online_carbonate_sensitivity = .false." in cdr_lite
        assert "&cdr_gas_exch_output_settings" in normalized

        # Read back through the 0.9 schema: every group validates (extra="forbid").
        namelist_path = tmp_path / "golden_roms090.nml"
        namelist_path.write_text(normalized)
        nml = RomsNamelistV0_9_0.read(namelist_path)
        assert nml.cdr_lite_output_settings.nrpf_cdr_lite == 24
        assert nml.cdr_lite_settings.cdr_online_carbonate_sensitivity is False

    def test_golden_namelist_test_tiny_roms090_cdr_lite(self, mock_grid, tmp_path):
        """``bgc_mode: cdr_lite`` on ``roms-marbl-0.10-default``: CDR-lite tracers
        without MARBL, the test-tiny domain, a physics-only forcing, and a real
        roms-tools CDR forcing with one OAE and one DOR release.

        The schema-visible differences from the roms090 golden: ``nt_bgc = 0``,
        ``nt_cdr_oae = 1``/``nt_cdr_dor = 1`` (read off the CDR forcing's tracer
        axis during generation -- the blueprint stores zeros), the per-tracer
        arrays sized to the five tracers (T, S, ALK1, DIC1, DOR1), and the
        CDR-lite output stream forced on (the only output the CDR tracers appear
        in). The counts reach the namelist because ``GENERATION_DERIVED_LEAF_KEYS``
        keeps the overlay from reverting them and ``configure_build`` sizes
        ``n_tracers`` from the live settings.

        The generation step is real (only the other roms-tools classes are
        mocked), so this also pins the roms-tools >= 5.1 tracer-axis contract.
        Name contains ``roms090`` so the legacy golden's ``-k`` selector
        excludes it.
        """
        normalized = self._run_golden_namelist_case(
            mock_grid,
            tmp_path,
            _MODEL_PATH_ROMS0100,
            "golden_namelist_test-tiny-roms090-cdr-lite.nml",
            cdr_lite=True,
        )

        namelist_path = tmp_path / "golden_roms090_cdr_lite.nml"
        namelist_path.write_text(normalized)
        nml = RomsNamelistV0_9_0.read(namelist_path)
        assert nml.param_settings.nt_cdr_oae == 1
        assert nml.param_settings.nt_cdr_dor == 1
        assert nml.param_settings.nt_bgc == 0
        assert nml.cdr_lite_output_settings.do_cdr_lite_output is True
        assert nml.cdr_lite_settings.cdr_online_carbonate_sensitivity is False
        assert nml.cdr_output_settings.do_cdr_output is False
        assert len(nml.tracer_diff2.tnu2) == 5
        assert nml.cdr_frc_settings.cdr_source is True
        assert nml.cdr_frc_settings.cdr_ncdr_parm == 2

    def test_golden_namelist_test_tiny_roms0110(self, mock_grid, tmp_path):
        """Same test-tiny domain/forcing/output, but resolved against the
        ``roms-marbl-0.11-default`` ModelSpec (ucla-roms >= 0.11.0) -- proves the
        versioned namelist path selects ``RunTimeSettingsV0_11_0``/
        ``RomsNamelistV0_11_0`` end to end.

        The one schema-visible difference from the roms090 golden is the pair of
        constant-iron keys in ``&marbl_biogeochemistry_settings``, always written
        (here at their off/default values) -- the ModelSpec declares both.

        Test name note: contains ``roms0110`` so the legacy golden's ``-k``
        selector (``... and not roms0110``) excludes it, like the other tiers.
        """
        normalized = self._run_golden_namelist_case(
            mock_grid,
            tmp_path,
            _MODEL_PATH_ROMS0110,
            "golden_namelist_test-tiny-roms0110.nml",
        )

        assert "&marbl_biogeochemistry_settings" in normalized
        marbl = normalized.split("&marbl_biogeochemistry_settings")[1].split("/", 1)[0]
        assert "use_constant_fe = .false." in marbl
        assert "constant_fe_value = 0.003" in marbl

        # Read back through the 0.11 schema: every group validates (extra="forbid").
        namelist_path = tmp_path / "golden_roms0110.nml"
        namelist_path.write_text(normalized)
        nml = RomsNamelistV0_11_0.read(namelist_path)
        assert nml.marbl_biogeochemistry_settings.use_constant_fe is False
        assert nml.marbl_biogeochemistry_settings.constant_fe_value == 3.0e-3
        assert nml.cdr_lite_settings.cdr_online_carbonate_sensitivity is False

    def test_golden_namelist_test_tiny_roms0120(self, mock_grid, tmp_path):
        """Same test-tiny domain/forcing/output, but resolved against the
        ``roms-marbl-0.12-default`` ModelSpec (ucla-roms >= 0.12.0) -- proves the
        versioned namelist path selects ``RunTimeSettingsV0_12_0``/
        ``RomsNamelistV0_12_0`` end to end.

        The one schema-visible difference from the roms0110 golden is
        ``cdr_carbonate_sensitivity_time_interpolation`` in
        ``&cdr_lite_settings``, always written (here at its default, on) -- the
        ModelSpec declares it. ``&extract_data_settings`` keeps its single-child
        values.

        Test name note: contains ``roms0120`` so the legacy golden's ``-k``
        selector (``... and not roms0120``) excludes it, like the other tiers.
        """
        normalized = self._run_golden_namelist_case(
            mock_grid,
            tmp_path,
            _MODEL_PATH_ROMS0120,
            "golden_namelist_test-tiny-roms0120.nml",
        )

        cdr_lite = normalized.split("&cdr_lite_settings")[1].split("/", 1)[0]
        assert "cdr_carbonate_sensitivity_time_interpolation = .true." in cdr_lite

        # Read back through the 0.12 schema: every group validates (extra="forbid").
        namelist_path = tmp_path / "golden_roms0120.nml"
        namelist_path.write_text(normalized)
        nml = RomsNamelistV0_12_0.read(namelist_path)
        assert nml.cdr_lite_settings.cdr_carbonate_sensitivity_time_interpolation
        assert nml.marbl_biogeochemistry_settings.use_constant_fe is False
        assert isinstance(nml.extract_data_settings.extract_file, str)

    def test_golden_namelist_test_tiny_roms0120_two_children(self, mock_grid, tmp_path):
        """Two named children on the 0.12.0 tier: every per-child key of
        ``&extract_data_settings`` is a list in child order (``output_period_extract``
        and ``nrpf_extract`` are shared), and the namelist reads back through the
        0.12 schema.
        """
        capture: dict[str, Any] = {}
        normalized = self._run_golden_namelist_case(
            mock_grid,
            tmp_path,
            _MODEL_PATH_ROMS0120,
            "golden_namelist_test-tiny-roms0120-two-children.nml",
            capture=capture,
            children={
                "monterey": {
                    "grid_kwargs": {**self._CHILD_KWARGS, "theta_s": 4.0},
                    "include_pressure_fluxes": True,
                },
                "salish-sea": {"grid_kwargs": {**self._CHILD_KWARGS, "hc": 300.0}},
            },
        )
        name = capture["cfg"].name

        calls = capture["nesting"].call_args_list
        assert [c.kwargs["prefix"] for c in calls] == ["monterey", "salish-sea"]
        assert [c.kwargs["include_pressure_fluxes"] for c in calls] == [True, False]
        assert list(capture["emitted"].nesting_info) == ["monterey", "salish-sea"]

        namelist_path = tmp_path / "golden_roms0120_two_children.nml"
        namelist_path.write_text(normalized)
        nml = RomsNamelistV0_12_0.read(namelist_path)
        extract = nml.extract_data_settings
        assert extract.do_extract is True
        assert [Path(f).name for f in extract.extract_file] == [
            netcdf_basename(name, "nesting-monterey"),
            netcdf_basename(name, "nesting-salish-sea"),
        ]
        assert [Path(f).name for f in extract.extract_root_name] == [
            "monterey",
            "salish-sea",
        ]

    def test_middle_grid_is_child_and_parent(self, mock_grid, tmp_path):
        capture: dict[str, Any] = {}
        self._run_golden_namelist_case(
            mock_grid,
            tmp_path,
            _MODEL_PATH_ROMS0120,
            None,
            capture=capture,
            grid_kwargs_parent=self._CHILD_KWARGS,
            children={"inner": {"grid_kwargs": self._CHILD_KWARGS}},
        )

        builder = capture["builder"]
        assert builder.grid_parent is not None
        assert list(builder.grid_children) == ["inner"]
        names = sorted(p.name for p in builder.input_data_dir.glob("*.nc"))
        name = capture["cfg"].name
        assert netcdf_basename(name, "grid") in names
        assert netcdf_basename(name, "grid_child-inner") in names
        assert netcdf_basename(name, "nesting-inner") in names
        assert not [n for n in names if "boundary" in n]
        assert list(capture["emitted"].nesting_info) == ["inner"]
        extract = builder._settings_run_time["extract_data"]
        assert extract["do_extract"] is True
        assert extract["extract_root_name"] == "inner"

    def test_golden_namelist_test_tiny_roms0130(self, mock_grid, tmp_path):
        """Same test-tiny domain/forcing/output, but resolved against the
        ``roms-marbl-0.13-default`` ModelSpec (ucla-roms >= 0.13.0) -- proves the
        versioned namelist path selects ``RunTimeSettingsV0_13_0``/
        ``RomsNamelistV0_13_0`` end to end.

        The one schema-visible difference from the roms0120 golden is
        ``v_sponge_trc`` in ``&v_sponge_settings``, always written (here at its
        default, -1: tracers get ``v_sponge``) -- the ModelSpec declares it.

        Test name note: contains ``roms0130`` so the legacy golden's ``-k``
        selector (``... and not roms0130``) excludes it, like the other tiers.
        """
        normalized = self._run_golden_namelist_case(
            mock_grid,
            tmp_path,
            _MODEL_PATH_ROMS0130,
            "golden_namelist_test-tiny-roms0130.nml",
        )

        v_sponge = normalized.split("&v_sponge_settings")[1].split("/", 1)[0]
        assert "v_sponge_trc = -1.0" in v_sponge

        # Read back through the 0.13 schema: every group validates (extra="forbid").
        namelist_path = tmp_path / "golden_roms0130.nml"
        namelist_path.write_text(normalized)
        nml = RomsNamelistV0_13_0.read(namelist_path)
        assert nml.v_sponge_settings.v_sponge_trc == -1.0
        assert nml.cdr_lite_settings.cdr_carbonate_sensitivity_time_interpolation

    def test_v_sponge_trc_override_reaches_the_written_namelist(
        self, mock_grid, tmp_path
    ):
        """A ``v_sponge: {v_sponge_trc: 0.0}`` override (a currents-only sponge) is
        carried by the blueprint's ``model_settings`` and written to
        ``&v_sponge_settings`` beside the grid-derived ``v_sponge``.
        """
        capture: dict[str, Any] = {}
        normalized = self._run_golden_namelist_case(
            mock_grid,
            tmp_path,
            _MODEL_PATH_ROMS0130,
            None,
            run_time_overrides={"v_sponge": {"v_sponge_trc": 0.0}},
            capture=capture,
        )

        assert capture["cfg"].model_settings["v_sponge"]["v_sponge_trc"] == 0.0
        v_sponge = normalized.split("&v_sponge_settings")[1].split("/", 1)[0]
        assert "v_sponge_trc = 0.0" in v_sponge
        assert f"v_sponge = {capture['cfg'].domain.v_sponge}" in v_sponge

    def test_golden_namelist_test_tiny_roms0140(self, mock_grid, tmp_path):
        """Same test-tiny domain/forcing/output, but resolved against the
        ``roms-marbl-0.14-default`` ModelSpec (ucla-roms >= 0.14.0) -- proves the
        versioned namelist path selects ``RunTimeSettingsV0_14_0``/
        ``RomsNamelistV0_14_0`` end to end.

        The one schema-visible difference from the roms0130 golden is
        ``wrt_avg_temp``/``wrt_avg_salt`` in ``&ts_output_settings``, always
        written (here both true) -- the OutputSpec declares them.

        Test name note: contains ``roms0140`` so the legacy golden's ``-k``
        selector (``... and not roms0140``) excludes it, like the other tiers.
        """
        normalized = self._run_golden_namelist_case(
            mock_grid,
            tmp_path,
            _MODEL_PATH_ROMS0140,
            "golden_namelist_test-tiny-roms0140.nml",
        )

        ts_output = normalized.split("&ts_output_settings")[1].split("/", 1)[0]
        assert "wrt_avg_temp = .true." in ts_output
        assert "wrt_avg_salt = .true." in ts_output

        # Read back through the 0.14 schema: every group validates (extra="forbid").
        namelist_path = tmp_path / "golden_roms0140.nml"
        namelist_path.write_text(normalized)
        nml = RomsNamelistV0_14_0.read(namelist_path)
        assert nml.ts_output_settings.wrt_avg_temp is True
        assert nml.ts_output_settings.wrt_avg_salt is True
        assert nml.v_sponge_settings.v_sponge_trc == -1.0

    def test_golden_namelist_test_tiny_roms0150(self, mock_grid, tmp_path):
        """Same test-tiny domain/forcing/output, but resolved against the
        ``roms-marbl-0.15-default`` ModelSpec (ucla-roms >= 0.15.0) -- proves the
        versioned namelist path selects ``RunTimeSettingsV0_15_0``/
        ``RomsNamelistV0_15_0`` end to end.

        The one schema-visible difference from the roms0140 golden is the
        ``&implicit_fs`` group, always written (here the defaults, ``split``).

        Test name note: contains ``roms0150`` so the legacy golden's ``-k``
        selector (``... and not roms0150``) excludes it, like the other tiers.
        """
        normalized = self._run_golden_namelist_case(
            mock_grid,
            tmp_path,
            _MODEL_PATH_ROMS0150,
            "golden_namelist_test-tiny-roms0150.nml",
        )

        implicit_fs = normalized.split("&implicit_fs")[1].split("/", 1)[0]
        assert "fs_mode = 'split'" in implicit_fs

        # Read back through the 0.15 schema: every group validates (extra="forbid").
        namelist_path = tmp_path / "golden_roms0150.nml"
        namelist_path.write_text(normalized)
        nml = RomsNamelistV0_15_0.read(namelist_path)
        assert nml.implicit_fs.fs_mode == "split"
        assert nml.implicit_fs.fs_nsub == 2

    def test_golden_namelist_test_tiny_roms0160(self, mock_grid, tmp_path):
        """Same test-tiny domain/forcing/output, but resolved against the
        ``roms-marbl-0.16-default`` ModelSpec (ucla-roms >= 0.16.0) -- proves the
        versioned namelist path selects ``RunTimeSettingsV0_16_0``/
        ``RomsNamelistV0_16_0`` end to end.

        The one schema-visible difference from the roms0150 golden is
        ``pio_direct_read`` in ``&pio_settings``, always written (here ``on``).

        Test name note: contains ``roms0160`` so the legacy golden's ``-k``
        selector (``... and not roms0160``) excludes it, like the other tiers.
        """
        capture: dict[str, Any] = {}
        normalized = self._run_golden_namelist_case(
            mock_grid,
            tmp_path,
            _MODEL_PATH_ROMS0160,
            "golden_namelist_test-tiny-roms0160.nml",
            capture=capture,
        )
        # A release that reads cppdefs.opt still renders compile-time code.
        assert capture["builder"].ucla_roms_blueprint.code.compile_time is not None

        pio_settings = normalized.split("&pio_settings")[1].split("/", 1)[0]
        assert "pio_direct_read = 'on'" in pio_settings

        # Read back through the 0.16 schema: every group validates (extra="forbid").
        namelist_path = tmp_path / "golden_roms0160.nml"
        namelist_path.write_text(normalized)
        nml = RomsNamelistV0_16_0.read(namelist_path)
        assert nml.pio_settings.pio_direct_read == "on"

    def test_golden_namelist_test_tiny_roms0160_main(self, mock_grid, tmp_path):
        """The 0.16 ModelSpec's case on ucla-roms ``main`` (>= 0.18.0, no
        ``cppdefs.opt``): the cppdefs are written to the namelist and nothing is
        compiled-in, so no ``cppdefs.opt`` and no ``compile_time`` code.

        Differs from the roms0160 golden by the 0.17.0 namelist: the groups and
        keys the schema renamed or moved (``RETIRED_IN_0_17_0``) are written at
        their new names, the keys it adds at their defaults except the ones the
        case's ``cppdefs`` set, and ``parallel_io`` is gone (the build decides).
        """
        capture: dict[str, Any] = {}
        normalized = self._run_golden_namelist_case(
            mock_grid,
            tmp_path,
            _MODEL_PATH_ROMS0160,
            "golden_namelist_test-tiny-roms0160-main.nml",
            roms_ref="main",
            capture=capture,
        )
        builder = capture["builder"]
        assert "ub_tune" not in normalized
        assert not builder.compile_time_code_dir.exists()
        assert not list((tmp_path / "run").rglob("cppdefs.opt"))
        # The emitted blueprint is a valid ucla_roms blueprint without it.
        validated = builder._validated_ucla_roms_blueprint()
        assert validated.code.compile_time is None
        assert builder.ucla_roms_blueprint.code.compile_time is None

        namelist_path = tmp_path / "golden_roms0160_main.nml"
        namelist_path.write_text(normalized)
        nml = RomsNamelistV0_18_0.read(namelist_path)
        assert not hasattr(nml.pio_settings, "parallel_io")
        assert nml.sponge_tune_settings.apply_sponge_tune is False
        assert nml.cdr_frc_settings.cdr_forcing_type == "parameterized"
        assert nml.eos_settings.rho0 == 1000.0
        assert (nml.boundary_settings.obc_east, nml.boundary_settings.obc_west) == (
            True,
            False,
        )
        assert nml.surface_restoring_settings.restore_sss is True
        for retired in (
            "rho0_settings",
            "ubind_settings",
            "sss_correction",
            "reference_date_settings",
            "stdout_diag_settings",
            "lateral_visc_settings",
            "tracer_diff2",
            "gamma2_settings",
        ):
            assert retired not in normalized
        assert nml.reference_date == [2000, 1, 1]
        assert nml.time_stepping.code_check_mode is False
        assert nml.horizontal_mixing_settings.gamma2 == 1.0
        assert nml.horizontal_mixing_settings.visc2 == 0.0
        assert len(nml.horizontal_mixing_settings.tnu2) == 34

    def test_golden_namelist_test_tiny_roms0170(self, mock_grid, tmp_path):
        """Same test-tiny domain/forcing/output, but resolved against the
        ``roms-marbl-0.17-default`` ModelSpec (ucla-roms 0.17.1) -- proves the
        versioned namelist path selects ``RunTimeSettingsV0_17_0``/
        ``RomsNamelistV0_17_0`` end to end, with no ``cppdefs.opt``.

        The pinned 0.17 golden: a later tier's golden diffs against it.

        Test name note: contains ``roms0170`` so the legacy golden's ``-k``
        selector (``... and not roms0170``) excludes it, like the other tiers.
        """
        capture: dict[str, Any] = {}
        normalized = self._run_golden_namelist_case(
            mock_grid,
            tmp_path,
            _MODEL_PATH_ROMS0170,
            "golden_namelist_test-tiny-roms0170.nml",
            capture=capture,
        )
        assert capture["builder"].ucla_roms_blueprint.code.compile_time is None

        # Read back through the 0.17 schema: every group validates (extra="forbid").
        namelist_path = tmp_path / "golden_roms0170.nml"
        namelist_path.write_text(normalized)
        nml = RomsNamelistV0_17_0.read(namelist_path)
        assert nml.eos_settings.rho0 == 1000.0

    def test_golden_namelist_test_tiny_roms0180(self, mock_grid, tmp_path):
        """Same test-tiny domain/forcing/output, but resolved against the
        ``roms-marbl-0.18-default`` ModelSpec (ucla-roms 0.18.0) -- proves the
        versioned namelist path selects ``RunTimeSettingsV0_18_0``/
        ``RomsNamelistV0_18_0`` end to end.

        Differs from the roms0170 golden by the keys the 0.18.0 schema adds
        (``&TRACER_ADVECTION_SETTINGS``, ``bulk_tair_height``,
        ``bulk_qair_height``, ``lmd_vsmooth`` and ``marbl_tendency_limit``), all at
        their defaults except ``lmd_vsmooth``, which the spec turns off.

        Test name note: contains ``roms0180`` so the legacy golden's ``-k``
        selector (``... and not roms0180``) excludes it, like the other tiers.
        """
        normalized = self._run_golden_namelist_case(
            mock_grid,
            tmp_path,
            _MODEL_PATH_ROMS0180,
            "golden_namelist_test-tiny-roms0180.nml",
        )

        # Read back through the 0.18 schema: every group validates (extra="forbid").
        namelist_path = tmp_path / "golden_roms0180.nml"
        namelist_path.write_text(normalized)
        nml = RomsNamelistV0_18_0.read(namelist_path)
        assert nml.eos_settings.rho0 == 1000.0
        assert nml.tracer_advection_settings == TracerAdvectionSettings()

    @staticmethod
    def _cdrgas_sources(directory: Path) -> list[Path]:
        """Two real ``_cdrgas`` files (the variables a CDR-LiTE build reads) under
        ``directory``, outside the run's working tree.
        """
        from test_input_generator import _write_cdrgas_netcdf

        directory.mkdir()
        return [
            _write_cdrgas_netcdf(directory / f"roms_cdrgas.{stamp}.nc", fill=fill)
            for stamp, fill in (("20120101130000", 1.0), ("20120102130000", 2.0))
        ]

    def test_cdr_lite_carbonate_sensitivity_files_are_staged_and_recorded(
        self, mock_grid, tmp_path
    ):
        """User-supplied ``_cdrgas`` files travel blueprint -> executor ->
        ``forcing.carbonate_sensitivity`` step: staged under their basenames next to
        the generated inputs, listed (unpartitioned, in order) in the emitted
        ucla_roms blueprint and among the executor's planned outputs. The rendered
        namelist is the golden one: C-Star adds the files to ``frcfiles`` from the
        blueprint when the run starts, so Forge's namelist does not list them.
        """
        from cstar.applications.forge.engine import forge_blueprint_to_builder_kwargs

        sources = self._cdrgas_sources(tmp_path / "cdrgas")
        captured: dict[str, Any] = {}

        self._run_golden_namelist_case(
            mock_grid,
            tmp_path,
            _MODEL_PATH_ROMS0100,
            "golden_namelist_test-tiny-roms090-cdr-lite.nml",
            cdr_lite=True,
            carbonate_sensitivity=sources,
            capture=captured,
        )

        cfg, builder, emitted = (captured[k] for k in ("cfg", "builder", "emitted"))
        staged = [builder.input_data_dir / p.name for p in sources]
        assert [Path(f.location) for f in cfg.carbonate_sensitivity.files] == sources
        kwargs = forge_blueprint_to_builder_kwargs(cfg)
        assert kwargs["carbonate_sensitivity"] == cfg.carbonate_sensitivity
        assert builder.carbonate_sensitivity == cfg.carbonate_sensitivity
        for source, dest in zip(sources, staged, strict=True):
            assert dest.read_bytes() == source.read_bytes()
        recorded = emitted.forcing["carbonate_sensitivity"]["data"]
        assert [Path(r["location"]) for r in recorded] == staged
        assert [r["partitioned"] for r in recorded] == [False, False]
        # the persisted blueprint names the staged files relative to itself
        written = yaml.safe_load(builder.path_ucla_roms_blueprint().read_text())
        assert [
            r["location"] for r in written["forcing"]["carbonate_sensitivity"]["data"]
        ] == [f"../input_data/{p.name}" for p in sources]
        assert builder._planned_netcdf_outputs()[-2:] == [p.resolve() for p in staged]

    def test_cdr_lite_without_carbonate_sensitivity_emits_none(
        self, mock_grid, tmp_path
    ):
        """The default (the ``carbonate-sensitivity-from`` directive supplies the
        files at run time): no step runs, nothing is staged or planned, and the
        emitted blueprint's ``forcing.carbonate_sensitivity`` is ``None``.
        """
        captured: dict[str, Any] = {}

        self._run_golden_namelist_case(
            mock_grid,
            tmp_path,
            _MODEL_PATH_ROMS0100,
            "golden_namelist_test-tiny-roms090-cdr-lite.nml",
            cdr_lite=True,
            capture=captured,
        )

        cfg, builder, emitted = (captured[k] for k in ("cfg", "builder", "emitted"))
        assert cfg.carbonate_sensitivity is None
        assert builder.carbonate_sensitivity is None
        assert emitted.forcing["carbonate_sensitivity"] is None
        written = yaml.safe_load(builder.path_ucla_roms_blueprint().read_text())
        assert written["forcing"].get("carbonate_sensitivity") is None
        assert not any("_cdrgas" in p.name for p in builder._planned_netcdf_outputs())
        assert not list(builder.input_data_dir.glob("*_cdrgas*"))

    def test_configure_build_0_9_pin_cdr_lite_output_forces_no_cdr_forcing(
        self, mock_grid, tmp_path
    ):
        """From ucla-roms 0.9.0 the CDR-lite output stream compiles
        unconditionally: enabling it (with tracers, which need CDR_LITE -- here
        from the online sensitivity) leaves ``cppdefs.cdr_forcing`` alone and
        writes the 0.9 group.
        """
        cfg, builder = self._generate_inputs_no_cdr_forcing(
            mock_grid,
            tmp_path,
            model_path=_MODEL_PATH_ROMS090,
            stored_model_settings={
                "cdr_lite": {"cdr_online_carbonate_sensitivity": True}
            },
            param_overrides={"nt_cdr_oae": 1},
        )
        cfg.model_settings["cdr_lite_output"]["do_cdr_lite_output"] = True

        self._configure_build_for(cfg, builder)

        cppdefs = builder._settings_compile_time["cppdefs"]
        assert cppdefs["cdr_forcing"] is False
        assert cppdefs["cdr_lite"] is True
        namelist = (builder.run_time_code_dir / "namelist.nml").read_text()
        assert "do_cdr_lite_output = .true." in namelist
        assert "&cdr_tracer_output_settings" not in namelist

    def test_configure_build_derives_cdr_lite_cppdef_from_the_knob(
        self, mock_grid, tmp_path
    ):
        """``cppdefs.cdr_lite`` is derived from
        ``cdr_lite.cdr_online_carbonate_sensitivity`` at build time, so a wizard
        edit that flips the knob after resolve time wins over a stale cppdef. The
        bundled ModelSpecs do not declare ``cdr_lite``, so the blueprint stores it.
        """
        cfg, builder = self._generate_inputs_no_cdr_forcing(
            mock_grid,
            tmp_path,
            model_path=_MODEL_PATH_ROMS090,
            stored_model_settings={
                "cdr_lite": {"cdr_online_carbonate_sensitivity": False}
            },
            param_overrides={"nt_cdr_oae": 1},
        )
        cppdefs = builder._settings_compile_time["cppdefs"]
        assert "cdr_lite" not in cppdefs

        # Knob switched on after the resolver ran -> CDR_LITE compiles.
        cfg.model_settings["cdr_lite"]["cdr_online_carbonate_sensitivity"] = True
        self._configure_build_for(cfg, builder)
        assert cppdefs["cdr_lite"] is True

        # ... and off again, with the earlier-derived True still stored in the
        # compile-time overrides: recomputed, not rejected. (CDR tracers without
        # CDR_LITE are rejected, so the tracers go too; the counts are
        # generation-derived, so they are set on the live settings.)
        cfg.model_settings["cdr_lite"]["cdr_online_carbonate_sensitivity"] = False
        cfg.model_settings["cppdefs"]["cdr_lite"] = True
        builder._settings_run_time["param"]["nt_cdr_oae"] = 0
        self._configure_build_for(cfg, builder)
        assert cppdefs["cdr_lite"] is False
        namelist = (builder.run_time_code_dir / "namelist.nml").read_text()
        assert "cdr_online_carbonate_sensitivity = .false." in namelist

    def test_configure_build_rejects_cdr_lite_knob_without_marbl(
        self, mock_grid, tmp_path
    ):
        cfg, builder = self._generate_inputs_no_cdr_forcing(
            mock_grid,
            tmp_path,
            model_path=_MODEL_PATH_ROMS090,
            stored_model_settings={
                "cdr_lite": {"cdr_online_carbonate_sensitivity": True}
            },
            param_overrides={"nt_cdr_oae": 1, "ntrc_bio": 0},
        )
        cfg.model_settings["cppdefs"]["marbl"] = False

        with pytest.raises(ValueError, match="MARBL"):
            self._configure_build_for(cfg, builder)

    def test_configure_build_rejects_cdr_lite_knob_on_an_older_pin(
        self, mock_grid, tmp_path
    ):
        """The online sensitivity needs ucla-roms >= 0.9.0: on a 0.7.0 pin the
        ``cdr_lite`` section is pruned, and since its switch is on, rejected.
        """
        cfg, builder = self._generate_inputs_no_cdr_forcing(
            mock_grid, tmp_path, param_overrides={"nt_cdr_oae": 1}
        )
        cfg.model_settings["cdr_lite"] = {"cdr_online_carbonate_sensitivity": True}

        with pytest.raises(ValueError, match="RunTimeSettingsV0_7_0"):
            self._configure_build_for(cfg, builder)

    # -- bgc_mode "cdr_lite" build-time net --------------------------------
    def _cdr_lite_builder(
        self,
        mock_grid,
        tmp_path,
        *,
        nt_cdr_oae=1,
        nt_cdr_dor=0,
        cdr_active=True,
    ):
        """A 0.10.1-pinned builder past (mocked) generation whose stored blueprint
        says ``bgc_mode: cdr_lite`` (``marbl`` off, ``cdr_lite`` on, no BGC
        tracers). ``nt_cdr_*`` stand in for what the CDR generation step derives
        from the CDR forcing's tracer axis, and ``cdr_active`` for that forcing
        having been configured (the unit-level mock has none).
        """
        cfg, builder = self._generate_inputs_no_cdr_forcing(
            mock_grid, tmp_path, model_path=_MODEL_PATH_ROMS0100
        )
        cfg.model_settings["cppdefs"].update(marbl=False, cdr_lite=True)
        cfg.model_settings["param"]["ntrc_bio"] = 0
        builder._settings_run_time["param"].update(
            nt_cdr_oae=nt_cdr_oae, nt_cdr_dor=nt_cdr_dor
        )
        if cdr_active:
            builder.cdr_forcing = {"releases": []}
            builder.cdr_mode = "simple"
        return cfg, builder

    def test_configure_build_cdr_lite_forces_the_stream_and_the_cppdefs(
        self, mock_grid, tmp_path, caplog
    ):
        cfg, builder = self._cdr_lite_builder(mock_grid, tmp_path, nt_cdr_dor=1)
        assert (
            builder._settings_run_time["cdr_lite_output"]["do_cdr_lite_output"] is False
        )
        with caplog.at_level(logging.INFO, logger="cstar.applications.forge.executor"):
            self._configure_build_for(cfg, builder)

        run_time = builder._settings_run_time
        cppdefs = builder._settings_compile_time["cppdefs"]
        assert run_time["cdr_lite_output"]["do_cdr_lite_output"] is True
        assert run_time["cdr_output"]["do_cdr_output"] is False  # needs MARBL
        assert cppdefs["cdr_forcing"] is True
        assert cppdefs["cdr_lite"] is True
        assert cppdefs["marbl"] is False
        assert "forcing cdr_lite_output.do_cdr_lite_output=True" in caplog.text
        nml = RomsNamelistV0_9_0.read(builder.run_time_code_dir / "namelist.nml")
        assert nml.cdr_lite_output_settings.do_cdr_lite_output is True
        assert (nml.param_settings.nt_cdr_oae, nml.param_settings.nt_cdr_dor) == (1, 1)
        # nt = T + S + 2 * OAE + DOR, from the live (generation-derived) counts
        assert len(nml.tracer_diff2.tnu2) == 5

    def test_configure_build_cdr_lite_needs_cdr_lite_tracers(self, mock_grid, tmp_path):
        cfg, builder = self._cdr_lite_builder(
            mock_grid, tmp_path, nt_cdr_oae=0, nt_cdr_dor=0
        )
        with pytest.raises(
            ValueError, match=r"defines no CDR-LiTE tracers.*tracer_set=cdr_lite"
        ):
            self._configure_build_for(cfg, builder)

    def test_configure_build_cdr_lite_needs_a_cdr_forcing(self, mock_grid, tmp_path):
        cfg, builder = self._cdr_lite_builder(mock_grid, tmp_path, cdr_active=False)
        with pytest.raises(ValueError, match="no CDR forcing is configured"):
            self._configure_build_for(cfg, builder)

    def test_configure_build_cdr_lite_needs_ucla_roms_0_10_0(self, mock_grid, tmp_path):
        """The build-time net for a stored blueprint pinned below the minimum
        (the resolver's gate does not run for a stored blueprint).
        """
        cfg, builder = self._cdr_lite_builder(mock_grid, tmp_path)
        builder.code_spec.roms.commit = "0.9.1"
        with pytest.raises(
            ValueError, match=r'bgc_mode "cdr_lite" on ucla-roms 0\.9\.1'
        ):
            self._configure_build_for(cfg, builder)

    def test_configure_build_cdr_lite_gate_follows_the_named_constant(
        self, mock_grid, tmp_path, monkeypatch
    ):
        from cstar.applications.forge import namelist_model

        cfg, builder = self._cdr_lite_builder(mock_grid, tmp_path)
        monkeypatch.setattr(namelist_model, "CDR_LITE_MODE_MIN_ROMS", (0, 10, 2))
        with pytest.raises(ValueError, match=r"ucla-roms 0\.10\.1.*>= 0\.10\.2"):
            self._configure_build_for(cfg, builder)

    def test_configure_build_cdr_lite_leaves_an_enabled_stream_as_is(
        self, mock_grid, tmp_path, caplog
    ):
        cfg, builder = self._cdr_lite_builder(mock_grid, tmp_path)
        cfg.model_settings["cdr_lite_output"]["do_cdr_lite_output"] = True
        with caplog.at_level(logging.INFO, logger="cstar.applications.forge.executor"):
            self._configure_build_for(cfg, builder)

        assert (
            builder._settings_run_time["cdr_lite_output"]["do_cdr_lite_output"] is True
        )
        assert "forcing cdr_lite_output" not in caplog.text

    def test_configure_build_marbl_mode_never_forces_the_cdr_lite_stream(
        self, mock_grid, tmp_path
    ):
        """The forced stream is a cdr_lite-mode rule: a MARBL build with an active
        CDR forcing keeps ``do_cdr_lite_output`` as authored.
        """
        cfg, builder = self._generate_inputs_no_cdr_forcing(
            mock_grid, tmp_path, model_path=_MODEL_PATH_ROMS090
        )
        builder.cdr_forcing = {"releases": []}
        builder.cdr_mode = "simple"
        self._configure_build_for(cfg, builder)
        run_time = builder._settings_run_time
        assert run_time["cdr_lite_output"]["do_cdr_lite_output"] is False
        assert run_time["cdr_output"]["do_cdr_output"] is True

    # ----- river tracer count net (ucla-roms PR #369) ----------------------
    def _river_builder(
        self, mock_grid, tmp_path, ntracers_offset, cdr_tracers=False, **kw
    ):
        """Generated inputs whose river file (the mocked save only touches it)
        is rewritten with ``n_tracers + ntracers_offset`` tracers, so
        configure_build's net reads a real length.
        """
        if cdr_tracers:
            # 2*1 OAE + 1 DOR. CDR tracers on a >= 0.9.0 pin need CDR_LITE; the
            # online carbonate sensitivity knob is the MARBL route to it.
            kw["param_overrides"] = {"nt_cdr_oae": 1, "nt_cdr_dor": 1}
            kw["stored_model_settings"] = {
                "cdr_lite": {"cdr_online_carbonate_sensitivity": True}
            }
        cfg, builder = self._generate_inputs_no_cdr_forcing(mock_grid, tmp_path, **kw)
        n_tracers = n_tracers_from_param(builder._settings_run_time["param"])
        river_path = Path(builder._settings_run_time["forcing"]["river_path"])
        ntracers = n_tracers + ntracers_offset
        xr.Dataset(
            {
                "river_volume": (("river_time", "nriver"), np.ones((2, 3))),
                "river_tracer": (
                    ("river_time", "ntracers", "nriver"),
                    np.ones((2, ntracers, 3)),
                ),
            }
        ).to_netcdf(river_path)
        return cfg, builder, river_path

    @pytest.mark.parametrize("offset", [0, -3])
    def test_configure_build_accepts_river_with_or_without_cdr_tracers(
        self, mock_grid, tmp_path, offset
    ):
        cfg, builder, _ = self._river_builder(
            mock_grid,
            tmp_path,
            offset,
            model_path=_MODEL_PATH_ROMS090,
            cdr_tracers=True,
        )
        self._configure_build_for(cfg, builder)

    @pytest.mark.parametrize("offset", [1, -1, -4])
    def test_configure_build_rejects_other_river_tracer_counts(
        self, mock_grid, tmp_path, offset
    ):
        cfg, builder, river_path = self._river_builder(
            mock_grid,
            tmp_path,
            offset,
            model_path=_MODEL_PATH_ROMS090,
            cdr_tracers=True,
        )
        n_tracers = n_tracers_from_param(builder._settings_run_time["param"])
        with pytest.raises(ValueError) as exc:
            self._configure_build_for(cfg, builder)
        msg = str(exc.value)
        assert f"river forcing {river_path} has {n_tracers + offset} tracers" in msg
        assert f"accepts only {n_tracers} (" in msg
        assert f"or {n_tracers - 3} (" in msg

    def test_configure_build_old_pin_only_warns_on_extra_river_tracers(
        self, mock_grid, tmp_path
    ):
        """Before ucla-roms 0.9.0 the extra tracers are read past, not rejected."""
        cfg, builder, _ = self._river_builder(
            mock_grid, tmp_path, 5, model_path=_MODEL_PATH_ROMS070
        )
        with pytest.warns(UserWarning, match=r"ucla-roms 0\.7\.0 reads the first"):
            self._configure_build_for(cfg, builder)


class TestConfigureBuildOutputCadence:
    """The ``configure_build`` net for stored blueprints: output periods and the
    MARBL step against dt, and a window in which nothing writes.
    """

    _golden = TestGoldenNamelist()

    def _stored(self, mock_grid, tmp_path):
        return self._golden._generate_inputs_no_cdr_forcing(
            mock_grid, tmp_path, model_path=_MODEL_PATH_ROMS0130
        )

    def test_hourly_history_with_dt_960_is_refused(self, mock_grid, tmp_path):
        cfg, builder = self._stored(mock_grid, tmp_path)
        cfg.model_settings["time_stepping"]["dt"] = 960
        cfg.model_settings["ocean_vars"].update(
            wrt_file_his=True, output_period_his=3600, nrpf_his=24
        )
        with pytest.raises(ValueError, match=r"output_period_his \(3600(\.0)? s\)"):
            self._golden._configure_build_for(cfg, builder)

    def test_dt_28800_with_marbl_is_refused(self, mock_grid, tmp_path):
        cfg, builder = self._stored(mock_grid, tmp_path)
        cfg.model_settings["time_stepping"]["dt"] = 28800
        cfg.model_settings["ocean_vars"]["output_period_rst"] = 86400 * 2
        with pytest.raises(ValueError, match="MARBL step would be 28800"):
            self._golden._configure_build_for(cfg, builder)

    def test_window_writing_nothing_warns(self, mock_grid, tmp_path, caplog):
        cfg, builder = self._stored(mock_grid, tmp_path)
        cfg.model_settings["ocean_vars"]["output_period_rst"] = 604800
        with caplog.at_level(
            logging.WARNING, logger="cstar.applications.forge.executor"
        ):
            self._golden._configure_build_for(cfg, builder)
        assert any(
            r.getMessage().startswith("No output stream writes") for r in caplog.records
        )


class TestChildDomainNoInitialConditionsValidatesAtEmit:
    """End-to-end proof that a child domain with no explicit initial conditions
    (``Forcing.initial_conditions=None``; see
    ``forge_blueprint_resolve._build_forcing``) survives the real
    ``generate_inputs()`` -> ``configure_build()`` chain (the same
    roms-tools-mocked chain ``TestGoldenNamelist`` drives) and emits a
    schema-valid ucla_roms blueprint plus a valid namelist.

    C-Star's ``UclaRomsBlueprint.initial_conditions`` requires a non-empty
    Dataset (min_length=1), and its orchestrator validates the emitted
    blueprint eagerly -- before the runtime 'nest-from' directive can replace
    it with the parent-derived initial state -- so ``RomsInputGenerator`` must
    emit a schema-valid PLACEHOLDER resource for a child with no generated IC
    (``CHILD_IC_PLACEHOLDER_LOCATION`` in input_generator.py). This closes the gap
    ``_validated_ucla_roms_blueprint`` would otherwise hit at emit time.

    Separately, C-Star's namelist ``InitialConditions.inifile`` is also
    required non-None, and ``_generate_initial_conditions`` (the only code
    that normally populates the run-time "initial" settings section) never
    runs for this child -- so ``RomsInputGenerator.__init__`` seeds the same
    sentinel into ``self._settings_run_time["initial"]`` up front. The
    run-time namelist gets regenerated downstream from the blueprint once the
    'nest-from' directive supplies the real parent-derived IC.
    """

    _GRID_KWARGS: ClassVar[dict] = TestGoldenNamelist._GRID_KWARGS
    _BOUNDARIES: ClassVar[dict] = TestGoldenNamelist._BOUNDARIES
    _PARTITIONING: ClassVar[dict] = TestGoldenNamelist._PARTITIONING
    _PARENT_GRID_KWARGS: ClassVar[dict] = dict(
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

    def test_configure_build_succeeds_with_ic_placeholder(self, mock_grid, tmp_path):
        import copy

        forcing_inputs = copy.deepcopy(_FORCING_INPUTS)
        assert forcing_inputs["initial_conditions"]["source"]  # sanity: fixture has IC
        del forcing_inputs["initial_conditions"]

        cfg = build_forge_blueprint(
            model_path=_MODEL_PATH,
            grid_name="test-tiny",
            grid_kwargs=self._GRID_KWARGS,
            grid_kwargs_parent=self._PARENT_GRID_KWARGS,
            open_boundaries=self._BOUNDARIES,
            partitioning=self._PARTITIONING,
            start_date=datetime(2012, 1, 1),
            end_date=datetime(2012, 1, 2),
            description="Child domain, no IC",
            dt=7200,
            forcing_inputs=forcing_inputs,
            output_settings=_OUTPUT_SETTINGS,
        )
        assert cfg.domain.is_child is True
        assert cfg.forcing.initial_conditions is None

        grid_mock = _create_grid_mock()
        grid_mock.nx = self._GRID_KWARGS["nx"]
        grid_mock.ny = self._GRID_KWARGS["ny"]
        grid_mock.N = self._GRID_KWARGS["N"]
        grid_mock.theta_s = self._GRID_KWARGS["theta_s"]
        grid_mock.theta_b = self._GRID_KWARGS["theta_b"]
        grid_mock.hc = self._GRID_KWARGS["hc"]
        grid_mock.save.side_effect = TestGoldenNamelist._touch_save
        mock_grid.return_value = grid_mock

        run_dir = tmp_path / "run"
        host = HostPaths(working_dir=run_dir, source_data_cache=run_dir, system="test")

        # A child (has a parent, but is not itself a parent) makes the executor
        # build grid_parent + align this grid to it -- align_grids is a real
        # roms-tools function that expects real xarray Grid internals, which the
        # autouse rt.Grid mock doesn't provide, so it's stubbed too.
        with patch(
            "cstar.applications.forge.executor.rt.align_grids", return_value=grid_mock
        ):
            builder = ForgeExecutor.from_forge_blueprint(cfg, host=host)
        builder.src_data = TestGoldenNamelist._mock_source_data(tmp_path)

        with (
            patch(
                "cstar.applications.forge.input_generator.rt.InitialConditions"
            ) as mock_ic,
            patch(
                "cstar.applications.forge.input_generator.rt.SurfaceForcing"
            ) as mock_surface,
            patch(
                "cstar.applications.forge.input_generator.rt.BoundaryForcing"
            ) as mock_boundary,
            patch(
                "cstar.applications.forge.input_generator.rt.TidalForcing"
            ) as mock_tidal,
            patch(
                "cstar.applications.forge.input_generator.rt.RiverForcing"
            ) as mock_river,
            patch(
                "cstar.applications.forge.input_generator.source_datasets.STREAMABLE_SOURCES",
                {"ERA5"},
            ),
        ):
            mock_surface_instance = MagicMock()
            mock_surface_instance.save.side_effect = TestGoldenNamelist._touch_save
            mock_surface_instance.use_coarse_grid = False
            mock_surface.return_value = mock_surface_instance

            mock_tidal_instance = MagicMock()
            mock_tidal_instance.save.side_effect = TestGoldenNamelist._touch_save
            mock_tidal_instance.ntides = 15
            mock_tidal.return_value = mock_tidal_instance

            mock_river_instance = MagicMock()
            mock_river_instance.save.side_effect = TestGoldenNamelist._touch_save
            mock_river_instance.ds = xr.Dataset(
                {
                    "river_volume": (["nriver", "time"], np.zeros((3, 2))),
                    "river_tracer": (
                        ["nriver", "time", "tracer"],
                        np.zeros((3, 2, 2)),
                    ),
                }
            )
            mock_river.return_value = mock_river_instance

            builder.generate_inputs(clobber=True, use_dask=False, test=False)

        # Neither IC nor boundary generation is planned for this child: IC has no
        # explicit source, and boundary is skipped for a child by the resolver.
        mock_ic.assert_not_called()
        mock_boundary.assert_not_called()
        assert builder._inputs_generated is True

        # Right after generate_inputs the in-memory blueprint is a plain dict
        # (model_construct round-tripped via model_dump -- see generate_inputs);
        # the typed-model assertion comes after configure_build re-validates.
        ic_elem = builder.ucla_roms_blueprint.initial_conditions
        assert len(ic_elem["data"]) == 1
        assert ic_elem["data"][0]["location"] == CHILD_IC_PLACEHOLDER_LOCATION
        assert (
            builder._settings_run_time["initial"]["initial_file"]
            == CHILD_IC_PLACEHOLDER_LOCATION
        )

        from cstar.applications.forge.engine import split_model_settings

        run_ov, compile_ov = split_model_settings(cfg)
        with patch(
            "cstar.applications.forge.executor.render_roms_settings"
        ) as mock_render:
            mock_render.return_value = {
                "location": str(builder.compile_time_code_dir),
                "filter": {"files": ["cppdefs.opt"]},
                "branch": "main",
            }
            builder.configure_build(
                compile_time_settings=compile_ov, run_time_settings=run_ov
            )

        validated = builder.ucla_roms_blueprint
        assert isinstance(validated, cstar_models.UclaRomsBlueprint)
        assert len(validated.initial_conditions.data) == 1
        assert (
            validated.initial_conditions.data[0].location
            == CHILD_IC_PLACEHOLDER_LOCATION
        )

        namelist_path = builder.run_time_code_dir / "namelist.nml"
        assert namelist_path.exists()
        raw = namelist_path.read_text()
        assert CHILD_IC_PLACEHOLDER_LOCATION in raw


class TestForgeRunnerEndToEnd:
    """Proves forge is a real, C-Star-discoverable application (see
    ``cstar.applications.forge.app.ForgeRunner``): drives ``ForgeRunner`` -- C-Star's own
    ``BlueprintRunner``/``RunnerRequest`` machinery -- all the way down to real
    ``ForgeExecutor.generate_inputs()``/``configure_build()``, the same
    roms-tools-mocked chain ``TestGoldenNamelist`` exercises directly.

    ``ForgeRunner.run()`` delegates to ``cstar.applications.forge.runtime.process`` (the disposable
    host-resolution glue), which this test intercepts to inject a fake ``HostPaths``
    and an ``executor_factory`` that stands in ``src_data`` (avoiding real dataset
    downloads) -- mirroring how ``TestGoldenNamelist`` swaps ``builder.src_data``
    after construction. Everything else (``ForgeExecutor``, ``process_forge_blueprint``,
    roms-tools construction classes) is real.
    """

    _GRID_KWARGS: ClassVar[dict] = TestGoldenNamelist._GRID_KWARGS
    _BOUNDARIES: ClassVar[dict] = TestGoldenNamelist._BOUNDARIES
    _PARTITIONING: ClassVar[dict] = TestGoldenNamelist._PARTITIONING

    def _make_blueprint_yaml(self, tmp_path) -> Path:
        cfg = build_forge_blueprint(
            model_path=_MODEL_PATH,
            grid_name="test-tiny",
            grid_kwargs=self._GRID_KWARGS,
            open_boundaries=self._BOUNDARIES,
            partitioning=self._PARTITIONING,
            start_date=datetime(2012, 1, 1),
            end_date=datetime(2012, 1, 2),
            description="ForgeRunner e2e test",
            dt=7200,
            forcing_inputs=_FORCING_INPUTS,
            output_settings=_OUTPUT_SETTINGS,
        )
        bp_path = tmp_path / "forge_blueprint.yaml"
        cfg.to_yaml(bp_path)
        return bp_path

    def test_forge_runner_generates_inputs_and_completes(
        self, mock_grid, tmp_path, monkeypatch
    ):
        # Not inside a workplan step: no inherited run id to record.
        monkeypatch.delenv(ENV_CSTAR_RUNID, raising=False)
        grid_mock = _create_grid_mock()
        grid_mock.nx = self._GRID_KWARGS["nx"]
        grid_mock.ny = self._GRID_KWARGS["ny"]
        grid_mock.N = self._GRID_KWARGS["N"]
        grid_mock.theta_s = self._GRID_KWARGS["theta_s"]
        grid_mock.theta_b = self._GRID_KWARGS["theta_b"]
        grid_mock.hc = self._GRID_KWARGS["hc"]
        grid_mock.save.side_effect = TestGoldenNamelist._touch_save
        mock_grid.return_value = grid_mock

        bp_path = self._make_blueprint_yaml(tmp_path)
        run_dir = tmp_path / "run"
        fake_host = HostPaths(
            working_dir=run_dir,
            source_data_cache=run_dir,
            system="test",
        )

        def fake_process(spec, **_kwargs):
            def factory(cfg, host, verbose):
                builder = ForgeExecutor.from_forge_blueprint(
                    cfg, host=host, verbose=verbose
                )
                builder.src_data = TestGoldenNamelist._mock_source_data(tmp_path)
                return builder

            # ensure_data=False: skip real dataset staging (ForgeExecutor.ensure_source_data
            # is exercised elsewhere; this test's scope is the ForgeRunner -> engine wiring).
            return process_forge_blueprint(
                spec,
                host=fake_host,
                executor_factory=factory,
                use_dask=False,
                ensure_data=False,
            )

        with (
            patch("cstar.applications.forge.runtime.process", side_effect=fake_process),
            patch(
                "cstar.applications.forge.input_generator.rt.InitialConditions"
            ) as mock_ic,
            patch(
                "cstar.applications.forge.input_generator.rt.SurfaceForcing"
            ) as mock_surface,
            patch(
                "cstar.applications.forge.input_generator.rt.BoundaryForcing"
            ) as mock_boundary,
            patch(
                "cstar.applications.forge.input_generator.rt.TidalForcing"
            ) as mock_tidal,
            patch(
                "cstar.applications.forge.input_generator.rt.RiverForcing"
            ) as mock_river,
            patch("cstar.applications.forge.input_generator.rt.CDRForcing") as mock_cdr,
            patch(
                "cstar.applications.forge.input_generator.source_datasets.STREAMABLE_SOURCES",
                {"ERA5"},
            ),
            patch(
                "cstar.applications.forge.executor.render_roms_settings"
            ) as mock_render,
        ):
            mock_ic_instance = MagicMock()
            mock_ic_instance.save.side_effect = TestGoldenNamelist._touch_save_list
            mock_ic.return_value = mock_ic_instance

            mock_surface_instance = MagicMock()
            mock_surface_instance.save.side_effect = TestGoldenNamelist._touch_save
            mock_surface_instance.use_coarse_grid = False
            mock_surface.return_value = mock_surface_instance

            # rt.BoundaryForcing is a container, not one merged save: `.physics`
            # plus one `.bgc` entry per bgc source, each written by its OWN
            # `.save()` call -- _generate_boundary_forcing drives them separately
            # so serialization can be set per source (BgcSourceItem.serialize_dask).
            # The bundled glorys-era5-unified ForcingSpec has one boundary bgc source.
            mock_boundary_instance = MagicMock()
            mock_boundary_instance.physics.save.side_effect = (
                TestGoldenNamelist._touch_save_list
            )
            mock_boundary_bgc = MagicMock()
            mock_boundary_bgc.save.side_effect = TestGoldenNamelist._touch_save_list
            mock_boundary_instance.bgc = [mock_boundary_bgc]
            mock_boundary.return_value = mock_boundary_instance

            mock_tidal_instance = MagicMock()
            mock_tidal_instance.save.side_effect = TestGoldenNamelist._touch_save
            mock_tidal_instance.ntides = 15
            mock_tidal.return_value = mock_tidal_instance

            mock_river_instance = MagicMock()
            mock_river_instance.save.side_effect = TestGoldenNamelist._touch_save
            mock_river_instance.ds = xr.Dataset(
                {
                    "river_volume": (["nriver", "time"], np.zeros((3, 2))),
                    "river_tracer": (
                        ["nriver", "time", "tracer"],
                        np.zeros((3, 2, 2)),
                    ),
                }
            )
            mock_river.return_value = mock_river_instance

            mock_cdr_instance = MagicMock()
            mock_cdr_instance.save.side_effect = TestGoldenNamelist._touch_save
            mock_releases = MagicMock()
            mock_releases.__len__.return_value = 2
            mock_releases.release_type = "volume"
            mock_cdr_instance.releases = mock_releases
            mock_cdr.return_value = mock_cdr_instance

            mock_render.return_value = {
                "location": str(run_dir),
                "filter": {"files": ["cppdefs.opt"]},
                "branch": "main",
            }

            service_cfg = get_service_config("INFO", name="ForgeRunnerTest")
            request = RunnerRequest(str(bp_path), ForgeBlueprint)
            runner = ForgeRunner(request, service_cfg)

            asyncio.run(runner.execute())

        assert runner.state.status == ExecutionStatus.COMPLETED, runner.result.errors
        assert not runner.result.errors

        namelist_path = run_dir / "builds" / "run-time" / "namelist.nml"
        assert namelist_path.exists()

        blueprint_yaml_paths = list((run_dir / "blueprints").glob("B_*.yaml"))
        assert blueprint_yaml_paths, "expected an emitted ucla_roms B_{name}.yaml"

        # ForgeRunner also publishes a copy to <working root>/output/ -- where
        # C-Star's deferred-blueprint resolution looks for a producer step's
        # artifact. Only the blueprint (no settings sidecar), so a filename-less
        # deferred reference resolves to a unique candidate.
        published = list((run_dir / "output").glob("*.yaml"))
        assert [p.name for p in published] == [blueprint_yaml_paths[0].name]
        assert published[0].read_bytes() == blueprint_yaml_paths[0].read_bytes()

        # The emitted blueprint loads strictly and records what produced it: the
        # forge run that generated it, derived from the forge blueprint it read.
        cfg = ForgeBlueprint.from_yaml(bp_path)
        emitted = deserialize(published[0], cstar_models.UclaRomsBlueprint)
        assert emitted.description == emitted_blueprint_description(
            cfg.name, cfg.description
        )
        generated_by = emitted.provenance.generated_by
        assert generated_by.tool == "forge"
        assert (generated_by.run_id, generated_by.working_dir) == ("", str(run_dir))
        assert emitted.provenance.derived_from[0] == producer_ref(cfg)

        # The run reported its generated inputs, and the application declares every
        # one of them (and the published blueprint), so the step record keeps them.
        assert runner.products, "expected the generated inputs to be reported"
        declared = {
            p.path: p.kind
            for p in expand_artifacts(run_dir, ForgeApplication().artifacts(cfg))
        }
        assert {p.path: p.kind for p in runner.products}.items() <= declared.items()
        assert declared[f"output/{published[0].name}"] == "emitted_blueprint"
        assert {p.kind for p in runner.products} >= {"grid", "initial_conditions"}


class TestOnlyInputsReuseIsIdempotent:
    """Proves the `--only-inputs` design's load-bearing assumption: no state file
    is needed between a piecemeal run and a later full run, because settings and
    the downstream blueprint are fully re-derived from the grid object + whatever
    is already on disk -- not read back from anywhere in memory.

    Drives the real ``generate_inputs()`` -> ``configure_build()`` chain (as
    ``TestGoldenNamelist`` does) TWICE against the *same* working directory, each
    time against a brand-new ``ForgeExecutor`` (so nothing carries over in
    memory between passes -- only the files on disk do), and asserts pass 2
    (pure reuse) produces a byte-identical ``namelist.nml`` and ``B_{name}.yaml``
    to pass 1.

    Unlike ``TestGoldenNamelist``, the roms-tools mocks here write REAL sidecar
    files (YAML + NetCDF), not no-ops -- specifically so pass 2 takes each
    input's *cheapest* reuse branch (the one the real piecemeal-then-full
    workflow actually exercises, since a one-off run leaves its sidecars on
    disk), not just the "sidecar missing -> reconstruct" fallback:

    - tidal: ``to_yaml`` writes a real multi-doc YAML with ``TidalForcing.ntides``,
      so pass 2 reads ``ntides`` straight from it (``yaml.safe_load_all``), never
      touching ``rt.TidalForcing`` again.
    - river: ``save`` writes a real minimal NetCDF (river_volume/river_tracer over
      a 3-sized ``nriver`` dim), so pass 2 reads ``nriv`` straight from it via
      ``xr.open_dataset``, never touching ``rt.RiverForcing`` again.
    - boundary: ``to_yaml`` writes a real (empty) sidecar file, so pass 2 reuses
      the existing NetCDF with no reconstruction at all (boundary's cheap path
      needs no read-back).
    - surface: ``to_yaml`` writes a real (empty) sidecar file. Its cheap path
      (``_interp_frc_surface_reuse``) peeks at the real NetCDF for
      ``xi_coarse``/``eta_coarse`` dims and falls back to 0 on any read error;
      since the mocked ``.save()`` only touches an empty placeholder file, this
      peek harmlessly no-ops to the same ``interp_frc=0`` the mock's
      ``use_coarse_grid=False`` would have given a fresh construction -- so this
      exercises the "no reconstruction" code path, not the value derivation
      itself.
    - cdr_forcing: ``save`` writes a real minimal NetCDF, because pass 2 reads
      the reused file's tracer axis (``xr.open_dataset``) to size the CDR tracers;
      the rest of its settings still come from the live object.
    - grid/initial_conditions: unconditionally re-derive settings from the live
      (grid/reconstructed) object on every run regardless of reuse -- there is
      no separate "cheap" branch to distinguish for these.
    """

    _GRID_KWARGS: ClassVar[dict] = dict(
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
    _BOUNDARIES: ClassVar[dict] = {
        "south": False,
        "east": True,
        "north": True,
        "west": False,
    }
    _PARTITIONING: ClassVar[dict] = {"n_procs_x": 1, "n_procs_y": 1}
    _CDR_FORCING: ClassVar[dict] = {"enabled": True}

    @staticmethod
    def _touch_save(path, **_kw):
        Path(path).parent.mkdir(parents=True, exist_ok=True)
        Path(path).touch()
        return path

    @staticmethod
    def _touch_save_list(path, **_kw):
        Path(path).parent.mkdir(parents=True, exist_ok=True)
        Path(path).touch()
        return [path]

    @staticmethod
    def _touch_yaml(path, **_kw):
        """A real (empty-content) sidecar write -- enough to satisfy the
        ``yaml_path.exists()`` gate that routes reuse to the cheap branch.
        """
        Path(path).parent.mkdir(parents=True, exist_ok=True)
        Path(path).touch()

    @staticmethod
    def _write_tidal_yaml(path, **_kw):
        """A real multi-doc sidecar matching what tidal's cheap-reuse parser
        (``yaml.safe_load_all`` looking for a ``TidalForcing`` doc) expects.
        """
        Path(path).parent.mkdir(parents=True, exist_ok=True)
        with Path(path).open("w") as f:
            yaml.safe_dump_all(
                [{"roms_tools_version": "test"}, {"TidalForcing": {"ntides": 15}}], f
            )

    @staticmethod
    def _river_dataset():
        return xr.Dataset(
            {
                "river_volume": (["nriver", "time"], np.zeros((3, 2))),
                "river_tracer": (
                    ["nriver", "time", "tracer"],
                    np.zeros((3, 2, 2)),
                ),
            }
        )

    @classmethod
    def _write_river_netcdf(cls, path, **_kw):
        """A real minimal NetCDF matching what river's cheap-reuse read
        (``xr.open_dataset`` -> ``ds.sizes["nriver"]``) expects.
        """
        Path(path).parent.mkdir(parents=True, exist_ok=True)
        cls._river_dataset().to_netcdf(path)
        return path

    @staticmethod
    def _write_cdr_netcdf(path, **_kw):
        """A real minimal CDR forcing NetCDF (no ``tracer_name`` axis) for the
        reuse branch's axis read.
        """
        Path(path).parent.mkdir(parents=True, exist_ok=True)
        xr.Dataset({"cdr_volume": (["ncdr", "time"], np.zeros((2, 2)))}).to_netcdf(path)
        return path

    @staticmethod
    def _mock_source_data(tmp_path):
        mock_sd = MagicMock()
        source_file = tmp_path / "source.nc"
        source_file.touch()

        def _dks(name, glorys_layout=None):
            if name == "GLORYS":
                return (
                    "GLORYS_GLOBAL" if glorys_layout == "global" else "GLORYS_REGIONAL"
                )
            return {
                "UNIFIED": "UNIFIED_BGC",
                "ERA5": "ERA5",
                "TPXO": "TPXO",
                "DAI": "DAI",
            }.get(name, name.upper())

        mock_sd.path_for_source = MagicMock(return_value=source_file)
        mock_sd.dataset_key_for_source = MagicMock(side_effect=_dks)
        mock_sd.streamable_for_source = MagicMock(
            side_effect=lambda name, glorys_layout=None: name.upper() in {"ERA5", "DAI"}
        )
        mock_sd.derived_for_source = MagicMock(
            side_effect=lambda name: name.upper() in {"ESPER", "CONSTANTS"}
        )
        return mock_sd

    def _run_one_pass(self, cfg, host, mock_grid, tmp_path):
        """One full generate_inputs() -> configure_build() pass against `host`'s
        working_dir. Returns (namelist_text, blueprint_text). Uses clobber=False
        both times -- pass 1 has nothing on disk yet (generates fresh); pass 2
        (a fresh executor against the same working_dir) finds pass 1's files
        already there and takes the reuse branches.
        """
        grid_mock = _create_grid_mock()
        grid_mock.nx = self._GRID_KWARGS["nx"]
        grid_mock.ny = self._GRID_KWARGS["ny"]
        grid_mock.N = self._GRID_KWARGS["N"]
        grid_mock.theta_s = self._GRID_KWARGS["theta_s"]
        grid_mock.theta_b = self._GRID_KWARGS["theta_b"]
        grid_mock.hc = self._GRID_KWARGS["hc"]
        grid_mock.save.side_effect = self._touch_save
        mock_grid.return_value = grid_mock

        builder = ForgeExecutor.from_forge_blueprint(cfg, host=host)
        builder.src_data = self._mock_source_data(tmp_path)

        with (
            patch(
                "cstar.applications.forge.input_generator.rt.InitialConditions"
            ) as mock_ic,
            patch(
                "cstar.applications.forge.input_generator.rt.SurfaceForcing"
            ) as mock_surface,
            patch(
                "cstar.applications.forge.input_generator.rt.BoundaryForcing"
            ) as mock_boundary,
            patch(
                "cstar.applications.forge.input_generator.rt.TidalForcing"
            ) as mock_tidal,
            patch(
                "cstar.applications.forge.input_generator.rt.RiverForcing"
            ) as mock_river,
            patch("cstar.applications.forge.input_generator.rt.CDRForcing") as mock_cdr,
            patch(
                "cstar.applications.forge.input_generator.source_datasets.STREAMABLE_SOURCES",
                {"ERA5"},
            ),
        ):
            mock_ic_instance = MagicMock()
            mock_ic_instance.save.side_effect = self._touch_save_list
            mock_ic.return_value = mock_ic_instance

            mock_surface_instance = MagicMock()
            mock_surface_instance.save.side_effect = self._touch_save
            mock_surface_instance.to_yaml.side_effect = self._touch_yaml
            mock_surface_instance.use_coarse_grid = False
            mock_surface.return_value = mock_surface_instance

            mock_boundary_instance = MagicMock()
            mock_boundary_instance.physics.save.side_effect = self._touch_save_list
            mock_boundary_instance.to_yaml.side_effect = self._touch_yaml
            # The bundled glorys-era5-unified ForcingSpec has one boundary bgc
            # source (UNIFIED) -- its own yaml sidecar must be real too (see
            # _generate_boundary_forcing's per-bgc-source to_yaml loop), or pass
            # 2's reuse check treats it as missing and rebuilds unnecessarily.
            mock_boundary_bgc_instance = MagicMock()
            mock_boundary_bgc_instance.to_yaml.side_effect = self._touch_yaml
            mock_boundary_bgc_instance.save.side_effect = self._touch_save_list
            mock_boundary_instance.bgc = [mock_boundary_bgc_instance]
            mock_boundary.return_value = mock_boundary_instance

            mock_tidal_instance = MagicMock()
            mock_tidal_instance.save.side_effect = self._touch_save
            mock_tidal_instance.to_yaml.side_effect = self._write_tidal_yaml
            mock_tidal_instance.ntides = 15
            mock_tidal.return_value = mock_tidal_instance

            mock_river_instance = MagicMock()
            mock_river_instance.save.side_effect = self._write_river_netcdf
            mock_river_instance.to_yaml.side_effect = self._touch_yaml
            mock_river_instance.ds = self._river_dataset()
            mock_river.return_value = mock_river_instance

            mock_cdr_instance = MagicMock()
            mock_cdr_instance.save.side_effect = self._write_cdr_netcdf
            mock_releases = MagicMock()
            mock_releases.__len__.return_value = 2
            mock_releases.release_type = "volume"
            mock_cdr_instance.releases = mock_releases
            mock_cdr.return_value = mock_cdr_instance

            builder.generate_inputs(clobber=False, use_dask=False, test=False)

        from cstar.applications.forge.engine import split_model_settings

        run_ov, compile_ov = split_model_settings(cfg)
        with patch(
            "cstar.applications.forge.executor.render_roms_settings"
        ) as mock_render:
            mock_render.return_value = {
                "location": str(builder.compile_time_code_dir),
                "filter": {"files": ["cppdefs.opt"]},
                "branch": "main",
            }
            builder.configure_build(
                compile_time_settings=compile_ov, run_time_settings=run_ov
            )

        namelist_text = (builder.run_time_code_dir / "namelist.nml").read_text()
        blueprint_text = builder.path_ucla_roms_blueprint().read_text()
        return namelist_text, blueprint_text

    def test_second_pass_reuse_matches_first_pass_byte_for_byte(
        self, mock_grid, tmp_path
    ):
        cfg = build_forge_blueprint(
            model_path=_MODEL_PATH,
            grid_name="test-tiny",
            grid_kwargs=self._GRID_KWARGS,
            open_boundaries=self._BOUNDARIES,
            partitioning=self._PARTITIONING,
            start_date=datetime(2012, 1, 1),
            end_date=datetime(2012, 1, 2),
            description="Only-inputs idempotence test",
            dt=7200,
            forcing_inputs=_FORCING_INPUTS,
            output_settings=_OUTPUT_SETTINGS,
            cdr_forcing=self._CDR_FORCING,
        )

        run_dir = tmp_path / "run"
        host = HostPaths(
            working_dir=run_dir,
            source_data_cache=run_dir,
            system="test",
        )

        namelist_1, blueprint_1 = self._run_one_pass(cfg, host, mock_grid, tmp_path)
        namelist_2, blueprint_2 = self._run_one_pass(cfg, host, mock_grid, tmp_path)

        assert namelist_2 == namelist_1, (
            "A second full run against a working_dir that already has all "
            "inputs must re-derive a byte-identical namelist.nml -- otherwise "
            "the piecemeal-then-full workflow (generate a subset, verify, then "
            "run the rest) cannot be trusted to produce a correct build."
        )
        assert blueprint_2 == blueprint_1, (
            "A second full run against a working_dir that already has all "
            "inputs must re-derive a byte-identical B_{name}.yaml."
        )


class TestConfigureBuildRefusesUnsupportedSettings:
    """``configure_build`` is the net for a blueprint that reaches it unvalidated:
    unknown keys, pipe forcing and tiles with no grid points are refused there
    too, before any template is rendered, both when the stored ``model_settings``
    carry them and when they arrive as overrides only (a wizard edit after
    generation), where the run-time merge would otherwise refuse an unknown
    section without suggesting the intended one.
    """

    _GRID_KWARGS: ClassVar[dict] = TestGoldenNamelist._GRID_KWARGS
    _BOUNDARIES: ClassVar[dict] = TestGoldenNamelist._BOUNDARIES
    _PARTITIONING: ClassVar[dict] = TestGoldenNamelist._PARTITIONING
    _touch_save = staticmethod(TestGoldenNamelist._touch_save)
    _touch_save_list = staticmethod(TestGoldenNamelist._touch_save_list)
    _mock_source_data = staticmethod(TestGoldenNamelist._mock_source_data)
    _generate_inputs_no_cdr_forcing = TestGoldenNamelist._generate_inputs_no_cdr_forcing
    _configure_build_for = TestGoldenNamelist._configure_build_for

    @pytest.mark.parametrize(
        ("edit", "pattern"),
        [
            ({"botom_drag": {"rdrg": 0.0}}, r"botom_drag \(did you mean bottom_drag"),
            (
                {"ocean_vars": {"wrt_fiel_his": True}},
                r"ocean_vars\.wrt_fiel_his \(did you mean ocean_vars\.wrt_file_his",
            ),
            ({"pipe_frc": {"pipe_source": True}}, r"pipe_frc\.pipe_source is on"),
        ],
    )
    @pytest.mark.parametrize("stored", [True, False], ids=["stored", "override"])
    def test_refused(self, mock_grid, tmp_path, edit, pattern, stored):
        if stored:
            cfg, builder = self._generate_inputs_no_cdr_forcing(
                mock_grid, tmp_path, stored_model_settings=edit
            )
        else:
            cfg, builder = self._generate_inputs_no_cdr_forcing(mock_grid, tmp_path)
            for section, value in edit.items():
                cfg.model_settings.setdefault(section, {}).update(value)
        with pytest.raises(ValueError, match=pattern):
            self._configure_build_for(cfg, builder)

    def test_misspelled_cppdef_refused(self, mock_grid, tmp_path):
        cfg, builder = self._generate_inputs_no_cdr_forcing(mock_grid, tmp_path)
        cfg.model_settings["cppdefs"]["diagnostic"] = True
        with pytest.raises(ValueError, match=r"cppdefs\.diagnostic \(did you mean"):
            self._configure_build_for(cfg, builder)

    def test_too_many_tiles_refused(self, mock_grid, tmp_path):
        cfg, builder = self._generate_inputs_no_cdr_forcing(mock_grid, tmp_path)
        # What the grid step writes for a stored blueprint whose
        # domain.partitioning says n_procs_x: 16 (the resolver refuses it, so it
        # cannot be built that way); a stored param.np_xi no longer reaches the
        # namelist, since the partitioning wins over the snapshot.
        builder._settings_run_time["param"]["np_xi"] = 16
        with pytest.raises(
            ValueError,
            match=r"param\.np_xi=16 \(partitioning\.n_procs_x\) cannot split the 6 xi",
        ):
            self._configure_build_for(cfg, builder)


class TestConfigureBuildForcingCoverage:
    """``configure_build``'s net for stored or hand-edited blueprints run with
    validate=False: ``check_forcing_coverage`` refuses MARBL without MARBL code and
    a MARBL source set with no CHL or Fe provider. Reuses ``TestGoldenNamelist``'s
    generation helpers; the edits are made after generation, which the mocked
    roms-tools objects would not survive before.
    """

    def test_refuses_marbl_without_marbl_code(self, mock_grid, tmp_path):
        host = TestGoldenNamelist()
        cfg, builder = host._generate_inputs_no_cdr_forcing(mock_grid, tmp_path)
        builder.code_spec = builder.code_spec.model_copy(update={"marbl": None})
        with pytest.raises(ValueError, match=r"cppdefs\.marbl is on"):
            host._configure_build_for(cfg, builder)

    def test_refuses_esper_only_initial_conditions(self, mock_grid, tmp_path):
        from cstar.applications.forge.blueprint import BgcSourceItem, SourceSpec

        host = TestGoldenNamelist()
        cfg, builder = host._generate_inputs_no_cdr_forcing(mock_grid, tmp_path)
        builder.forcing.initial_conditions.bgc_sources = [
            BgcSourceItem(source=SourceSpec(name="ESPER"))
        ]
        with pytest.raises(ValueError, match="no source provides CHL or Fe"):
            host._configure_build_for(cfg, builder)
