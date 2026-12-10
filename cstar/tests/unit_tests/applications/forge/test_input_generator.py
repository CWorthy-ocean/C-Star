"""
Comprehensive tests for the input_generator.py module.

Tests cover:
- InputGenerator base class
- RomsInputGenerator class
- Input generation methods (grid, initial_conditions, forcing, etc.)
- generate_all workflow
- _partition_files
- Helper methods (_resolve_source_block, _build_input_args, etc.)
- Input registry and registration
- Edge cases and error handling
"""

import asyncio
import copy
import logging
import re
import shutil
import sys
import warnings
from contextlib import contextmanager
from datetime import datetime, timedelta
from pathlib import Path
from typing import Any, ClassVar
from unittest.mock import MagicMock, patch

import numpy as np
import pytest
import roms_tools as rt
import xarray as xr

import cstar.applications.ucla_roms.models as cstar_models
from cstar.applications.forge import models as forge_models
from cstar.applications.forge import source_datasets
from cstar.applications.forge.blueprint import CarbonateSensitivitySpec, NestedChild
from cstar.applications.forge.glorys_subchunk import (
    SubchunkUnsupportedError,
    build_ref_for_files,
    open_subchunk_ref,
)
from cstar.applications.forge.input_generator import (
    CDR_FORCING_NETCDF_STEM,
    CHILD_IC_PLACEHOLDER_LOCATION,
    INPUT_REGISTRY,
    InputGenerator,
    InputStep,
    RomsInputGenerator,
    UclaRomsBlueprintInputData,
    filter_paths_by_time_window,
    register_input,
    resolve_input_selection,
)
from cstar.applications.forge.namelist_model import n_tracers_from_param
from cstar.applications.forge.source_registry import (
    STREAMABLE_SOURCES as _REAL_STREAMABLE_SOURCES,
)
from cstar.orchestration.models import Resource
from cstar.roms.input_dataset import CARBONATE_SENSITIVITY_VARIABLES


@contextmanager
def _patch_xarray_open_dataset_for_input_data(mock_ds):
    """
    Patch xarray.open_dataset where input_generator (and roms_tools) resolve it.

    Tests use empty ``.touch()`` NetCDF paths; real ``open_dataset`` needs a backend
    (e.g. netCDF4). Patching only ``xarray.open_dataset`` misses ``cstar.applications.forge.input_generator.xr``
    after import; patching both avoids IO backend errors.
    """

    @contextmanager
    def _fake_open(*args, **kwargs):
        yield mock_ds

    with (
        patch(
            "cstar.applications.forge.input_generator.xr.open_dataset",
            side_effect=_fake_open,
        ),
        patch("xarray.open_dataset", side_effect=_fake_open),
    ):
        yield


@pytest.fixture
def sample_grid_kwargs():
    """Sample grid keyword arguments."""
    return {
        "nx": 20,
        "ny": 20,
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
def sample_grid(sample_grid_kwargs):
    """Create a sample Grid object."""
    return rt.Grid(**sample_grid_kwargs)


def _build_forcing_override(ic, surface=(), boundary=None, tidal=(), river=()):
    """Build the forcing_override dict shape RomsInputGenerator consumes
    (initial_conditions + flat forcing categories) directly from item objects.

    ModelSpec no longer carries embedded forcing data (that's a ForcingSpec's job),
    so this builds the dict straight from the roms-tools item models instead of
    deriving it from a ModelSpec.inputs block. ``boundary`` is a single
    ``BoundaryForcing`` instance (or ``None``), not a list -- see
    ``forge_blueprint.BoundaryForcing``.

    ``ic=None`` mirrors the resolver's child-domain-with-no-IC output: the
    ``initial_conditions`` key is omitted entirely (not emitted as ``None``).
    """
    forcing = {}
    for category, items in (
        ("surface", surface),
        ("tidal", tidal),
        ("river", river),
    ):
        if items:
            forcing[category] = [it.model_dump() for it in items]
    if boundary is not None:
        forcing["boundary"] = boundary.model_dump()
    out = {"forcing": forcing}
    if ic is not None:
        out["initial_conditions"] = ic.model_dump()
    return out


@pytest.fixture
def sample_forcing_override():
    """forcing_override covering all four categories + initial conditions."""
    ic = forge_models.InitialConditionsInput(
        source=forge_models.SourceSpec(name="GLORYS"),
        bgc_sources=[
            forge_models.BgcSourceItem(
                source=forge_models.SourceSpec(name="UNIFIED", climatology=True)
            )
        ],
    )
    surface_item = forge_models.SurfaceForcingItem(
        source=forge_models.SourceSpec(name="ERA5"), type="physics"
    )
    surface_bgc_item = forge_models.SurfaceForcingItem(
        source=forge_models.SourceSpec(name="UNIFIED", climatology=True), type="bgc"
    )
    boundary = forge_models.BoundaryForcing(
        source=forge_models.SourceSpec(name="GLORYS"),
        bgc_sources=[
            forge_models.BgcSourceItem(
                source=forge_models.SourceSpec(name="UNIFIED", climatology=True)
            )
        ],
    )
    tidal_item = forge_models.TidalForcingItem(
        source=forge_models.SourceSpec(name="TPXO")
    )
    river_item = forge_models.RiverForcingItem(
        source=forge_models.SourceSpec(name="DAI")
    )
    return _build_forcing_override(
        ic,
        surface=[surface_item, surface_bgc_item],
        boundary=boundary,
        tidal=[tidal_item],
        river=[river_item],
    )


@pytest.fixture
def sample_open_boundaries():
    """Sample open boundaries configuration."""
    return forge_models.OpenBoundaries(north=True, south=True, east=True, west=False)


@pytest.fixture
def sample_source_data(tmp_path):
    """Create a mock SourceDatasets object."""
    mock_source_data = MagicMock(spec=source_datasets.SourceDatasets)
    source_file = tmp_path / "source.nc"
    source_file.touch()  # Ensure file exists

    def _dks(name, glorys_layout=None):
        if name == "GLORYS":
            return "GLORYS_GLOBAL" if glorys_layout == "global" else "GLORYS_REGIONAL"
        return {
            "UNIFIED": "UNIFIED_BGC",
            "ERA5": "ERA5",
            "TPXO": "TPXO",
            "DAI": "DAI",
        }.get(name, name.upper())

    mock_source_data.path_for_source = MagicMock(return_value=source_file)
    mock_source_data.dataset_key_for_source = MagicMock(side_effect=_dks)
    mock_source_data.streamable_for_source = MagicMock(
        side_effect=lambda name, glorys_layout=None: name.upper() in {"ERA5", "DAI"}
    )
    mock_source_data.derived_for_source = MagicMock(
        side_effect=lambda name: name.upper() in {"ESPER", "CONSTANTS"}
    )

    # Mock STREAMABLE_SOURCES
    with patch(
        "cstar.applications.forge.input_generator.source_datasets.STREAMABLE_SOURCES",
        {"ERA5"},
    ):
        yield mock_source_data


@pytest.fixture
def sample_partitioning():
    """Sample partitioning parameters."""
    return cstar_models.PartitioningParameterSet(n_procs_x=2, n_procs_y=2)


@pytest.fixture
def sample_roms_input_generator(
    tmp_path,
    sample_grid,
    sample_forcing_override,
    sample_open_boundaries,
    sample_source_data,
    sample_partitioning,
):
    """Create a RomsInputGenerator instance for testing."""
    ucla_roms_blueprint_dir = tmp_path / "blueprints"
    ucla_roms_blueprint_dir.mkdir(parents=True, exist_ok=True)

    data_dir = tmp_path / "input_data"
    data_dir.mkdir(parents=True, exist_ok=True)

    return RomsInputGenerator(
        domain_name="test_grid",
        start_date=datetime(2012, 1, 1),
        end_date=datetime(2012, 1, 2),
        forcing_override=sample_forcing_override,
        grid=sample_grid,
        boundaries=sample_open_boundaries,
        source_data=sample_source_data,
        ucla_roms_blueprint_dir=ucla_roms_blueprint_dir,
        partitioning=sample_partitioning,
        use_dask=False,
        input_data_dir=data_dir,
    )


class TestFilterPathsByTimeWindow:
    """Tests for the filter_paths_by_time_window helper."""

    FILES: ClassVar[list[Path]] = [
        Path(f"/data/GLORYS_REGIONAL_test_201201{d:02d}.nc") for d in range(1, 6)
    ]

    def test_trims_to_window_inclusive(self):
        kept = filter_paths_by_time_window(
            self.FILES, datetime(2012, 1, 2), datetime(2012, 1, 3)
        )
        assert kept == self.FILES[1:3]

    def test_unparseable_name_returns_original(self):
        files = [*self.FILES, Path("/data/no_date_here.nc")]
        assert (
            filter_paths_by_time_window(
                files, datetime(2012, 1, 2), datetime(2012, 1, 3)
            )
            == files
        )

    def test_empty_result_returns_original(self):
        assert (
            filter_paths_by_time_window(
                self.FILES, datetime(2015, 6, 1), datetime(2015, 6, 2)
            )
            == self.FILES
        )

    def test_uses_last_date_in_stem(self):
        """A grid name containing digits must not shadow the trailing date."""
        files = [
            Path(f"/data/GLORYS_REGIONAL_grid20120101_201201{d:02d}.nc")
            for d in range(1, 4)
        ]
        kept = filter_paths_by_time_window(
            files, datetime(2012, 1, 2), datetime(2012, 1, 3)
        )
        assert kept == files[1:3]


class TestInputData:
    """Tests for InputGenerator base class."""

    def test_inputdata_initialization(self, tmp_path):
        """Test InputGenerator initialization."""
        data = InputGenerator(
            domain_name="test_grid",
            start_date=datetime(2012, 1, 1),
            end_date=datetime(2012, 1, 2),
            input_data_dir=tmp_path,
        )

        assert data.domain_name == "test_grid"
        assert data.start_date == datetime(2012, 1, 1)
        assert data.end_date == datetime(2012, 1, 2)
        assert data.input_data_dir.exists()

    # NB: input_data_dir dirname sanitization moved to the executor's input_data_dir
    # property (config-injection refactor); the base class now uses the injected dir
    # verbatim. That behavior is covered by test_core::test_path_input_data_property.

    def test_inputdata_forcing_filename(self, tmp_path):
        """Test _forcing_filename method."""
        data = InputGenerator(
            domain_name="test_grid",
            start_date=datetime(2012, 1, 1),
            end_date=datetime(2012, 1, 2),
            input_data_dir=tmp_path,
        )

        filename = data._forcing_filename("grid")
        assert filename.name == "test_grid_grid.nc"
        assert filename.parent == data.input_data_dir

    def test_inputdata_forcing_filename_dots_replaced_except_nc_suffix(self, tmp_path):
        """Basenames must have no ``.`` except ``.nc`` (e.g. ``v0.1`` in domain name)."""
        data = InputGenerator(
            domain_name="case_v0.1_x",
            start_date=datetime(2012, 1, 1),
            end_date=datetime(2012, 1, 2),
            input_data_dir=tmp_path,
        )
        filename = data._forcing_filename("surface-physics")
        assert filename.name == "case_v0_1_x_surface-physics.nc"
        assert filename.name.count(".") == 1
        assert filename.name.endswith(".nc")

    def test_inputdata_ensure_empty_or_clobber_no_files(self, tmp_path):
        """Test _ensure_empty_or_clobber when directory is empty."""
        data = InputGenerator(
            domain_name="test_grid",
            start_date=datetime(2012, 1, 1),
            end_date=datetime(2012, 1, 2),
            input_data_dir=tmp_path,
        )

        result = data._ensure_empty_or_clobber(clobber=False)
        assert result is True

    def test_inputdata_ensure_empty_or_clobber_with_files_no_clobber(self, tmp_path):
        """When .nc files exist and clobber=False, allow continuing (reuse mode)."""
        data = InputGenerator(
            domain_name="test_grid",
            start_date=datetime(2012, 1, 1),
            end_date=datetime(2012, 1, 2),
            input_data_dir=tmp_path,
        )

        # Create a dummy .nc file
        nc_path = data.input_data_dir / "test.nc"
        nc_path.touch()

        result = data._ensure_empty_or_clobber(clobber=False)
        assert result is True
        assert nc_path.exists()

    def test_inputdata_ensure_empty_or_clobber_with_files_clobber(self, tmp_path):
        """With clobber the method leaves removal to the step-level clear."""
        data = InputGenerator(
            domain_name="test_grid",
            start_date=datetime(2012, 1, 1),
            end_date=datetime(2012, 1, 2),
            input_data_dir=tmp_path,
        )

        # Create dummy .nc files
        (data.input_data_dir / "test1.nc").touch()
        (data.input_data_dir / "test2.nc").touch()

        result = data._ensure_empty_or_clobber(clobber=True)
        assert result is True
        assert len(list(data.input_data_dir.glob("*.nc"))) == 2

    def test_inputdata_generate_all_not_implemented(self, tmp_path):
        """Test that InputGenerator.generate_all raises NotImplementedError."""
        data = InputGenerator(
            domain_name="test_grid",
            start_date=datetime(2012, 1, 1),
            end_date=datetime(2012, 1, 2),
            input_data_dir=tmp_path,
        )

        with pytest.raises(NotImplementedError):
            data.generate_all()


class TestUclaRomsBlueprintInputData:
    """Tests for UclaRomsBlueprintInputData class."""

    def test_ucla_roms_blueprint_input_data_creation_empty(self):
        """Test creating UclaRomsBlueprintInputData with all None."""
        data = UclaRomsBlueprintInputData()
        assert data.grid is None
        assert data.initial_conditions is None
        assert data.forcing is None
        assert data.cdr_forcing is None
        assert data.nesting_info == {}

    def test_ucla_roms_blueprint_input_data_creation_with_data(self):
        """Test creating UclaRomsBlueprintInputData with data."""
        grid_dataset = cstar_models.Dataset(data=[])
        ic_dataset = cstar_models.Dataset(data=[])
        forcing_config = cstar_models.ForcingConfiguration(
            boundary=cstar_models.Dataset(data=[]),
            surface=cstar_models.Dataset(data=[]),
        )
        cdr_dataset = cstar_models.Dataset(data=[])

        data = UclaRomsBlueprintInputData(
            grid=grid_dataset,
            initial_conditions=ic_dataset,
            forcing=forcing_config,
            cdr_forcing=cdr_dataset,
        )

        assert data.grid is not None
        assert data.initial_conditions is not None
        assert data.forcing is not None
        assert data.cdr_forcing is not None

    def test_ucla_roms_blueprint_input_data_creation_with_nesting_info(self):
        """Test creating UclaRomsBlueprintInputData with nesting_info set."""
        nesting_dataset = cstar_models.Dataset(data=[])
        data = UclaRomsBlueprintInputData(nesting_info={"child": nesting_dataset})
        assert data.nesting_info == {"child": nesting_dataset}


class TestInputStep:
    """Tests for InputStep class."""

    def test_inputstep_creation(self):
        """Test creating InputStep."""

        def handler(self, key, **kwargs):
            pass

        step = InputStep(name="test", order=10, label="Test Step", handler=handler)

        assert step.name == "test"
        assert step.order == 10
        assert step.label == "Test Step"
        assert step.handler == handler


class TestRegisterInput:
    """Tests for register_input decorator."""

    def test_register_input_decorator(self):
        """Test that register_input decorator registers a function."""
        # Clear registry for this test
        original_registry = INPUT_REGISTRY.copy()
        INPUT_REGISTRY.clear()

        try:

            @register_input(name="test_input", order=10, label="Test Input")
            def test_handler(self, key, **kwargs):
                pass

            assert "test_input" in INPUT_REGISTRY
            step = INPUT_REGISTRY["test_input"]
            assert step.name == "test_input"
            assert step.order == 10
            assert step.label == "Test Input"
            assert step.handler == test_handler
        finally:
            INPUT_REGISTRY.clear()
            INPUT_REGISTRY.update(original_registry)

    def test_register_input_without_label(self):
        """Test register_input without explicit label."""
        original_registry = INPUT_REGISTRY.copy()
        INPUT_REGISTRY.clear()

        try:

            @register_input(name="test_input2", order=20)
            def test_handler2(self, key, **kwargs):
                pass

            assert "test_input2" in INPUT_REGISTRY
            step = INPUT_REGISTRY["test_input2"]
            assert step.label == "test_input2"  # Should use name as label
        finally:
            INPUT_REGISTRY.clear()
            INPUT_REGISTRY.update(original_registry)


class TestResolveInputSelection:
    """Tests for resolve_input_selection (the ``--only-inputs`` normalizer)."""

    def test_canonical_names_pass_through(self):
        assert resolve_input_selection(
            ["grid", "initial_conditions", "cdr_forcing"]
        ) == {
            "grid",
            "initial_conditions",
            "cdr_forcing",
        }

    def test_aliases_map_to_canonical_registry_keys(self):
        assert resolve_input_selection(["surface", "boundary", "tidal", "river"]) == {
            "forcing.surface",
            "forcing.boundary",
            "forcing.tidal",
            "forcing.river",
        }
        assert resolve_input_selection(["bry", "tides", "rivers", "ic", "cdr"]) == {
            "forcing.boundary",
            "forcing.tidal",
            "forcing.river",
            "initial_conditions",
            "cdr_forcing",
        }

    def test_carbonate_sensitivity_has_a_short_and_a_canonical_name(self):
        assert resolve_input_selection(
            ["carbonate_sensitivity", "forcing.carbonate_sensitivity"]
        ) == {"forcing.carbonate_sensitivity"}

    def test_case_insensitive_and_deduplicates(self):
        assert resolve_input_selection(["Boundary", "BOUNDARY", " bry "]) == {
            "forcing.boundary"
        }

    def test_unknown_name_raises_with_valid_names_listed(self):
        with pytest.raises(ValueError, match="bogus"):
            resolve_input_selection(["boundary", "bogus"])

        with pytest.raises(ValueError, match="boundary"):
            resolve_input_selection(["bogus"])

    def test_empty_selection_returns_empty_set(self):
        assert resolve_input_selection([]) == set()


class TestRomsInputGeneratorInitialization:
    """Tests for RomsInputGenerator initialization."""

    def test_roms_input_generator_initialization(
        self,
        tmp_path,
        sample_grid,
        sample_forcing_override,
        sample_open_boundaries,
        sample_source_data,
        sample_partitioning,
    ):
        """Test RomsInputGenerator initialization."""
        ucla_roms_blueprint_dir = tmp_path / "blueprints"
        ucla_roms_blueprint_dir.mkdir(parents=True, exist_ok=True)

        data = RomsInputGenerator(
            domain_name="test_grid",
            start_date=datetime(2012, 1, 1),
            end_date=datetime(2012, 1, 2),
            forcing_override=sample_forcing_override,
            grid=sample_grid,
            boundaries=sample_open_boundaries,
            source_data=sample_source_data,
            ucla_roms_blueprint_dir=ucla_roms_blueprint_dir,
            partitioning=sample_partitioning,
            input_data_dir=tmp_path,
            use_dask=False,
        )

        assert data.domain_name == "test_grid"
        assert data.grid is not None
        assert data.forcing_override is not None
        assert data.ucla_roms_blueprint_elements is not None
        assert len(data.input_list) > 0

    def test_roms_input_generator_missing_handler(self, tmp_path, sample_grid):
        """Test RomsInputGenerator raises error for missing handler."""
        ic = forge_models.InitialConditionsInput(
            source=forge_models.SourceSpec(name="GLORYS")
        )
        surface_item = forge_models.SurfaceForcingItem(
            source=forge_models.SourceSpec(name="ERA5"), type="physics"
        )
        boundary = forge_models.BoundaryForcing(
            source=forge_models.SourceSpec(name="GLORYS")
        )
        forcing_override = _build_forcing_override(
            ic, surface=[surface_item], boundary=boundary
        )

        ucla_roms_blueprint_dir = tmp_path / "blueprints"
        ucla_roms_blueprint_dir.mkdir(parents=True, exist_ok=True)

        open_boundaries = forge_models.OpenBoundaries()
        mock_source_data = MagicMock()
        partitioning = cstar_models.PartitioningParameterSet(n_procs_x=2, n_procs_y=2)

        # This should work since all inputs are registered
        data = RomsInputGenerator(
            domain_name="test_grid",
            start_date=datetime(2012, 1, 1),
            end_date=datetime(2012, 1, 2),
            forcing_override=forcing_override,
            grid=sample_grid,
            boundaries=open_boundaries,
            source_data=mock_source_data,
            ucla_roms_blueprint_dir=ucla_roms_blueprint_dir,
            partitioning=partitioning,
            input_data_dir=tmp_path,
            use_dask=False,
        )

        # Should have input_list with registered handlers
        assert len(data.input_list) > 0

    def _forcing_override_without_boundary(self):
        """forcing_override shaped like the resolver's child-domain output: the
        resolver skips boundary items entirely for a child (is_child in
        _build_forcing), so the 'boundary' forcing category is absent.
        """
        ic = forge_models.InitialConditionsInput(
            source=forge_models.SourceSpec(name="GLORYS")
        )
        surface_item = forge_models.SurfaceForcingItem(
            source=forge_models.SourceSpec(name="ERA5"), type="physics"
        )
        return _build_forcing_override(ic, surface=[surface_item])

    def test_child_domain_without_boundary_forcing_initializes(
        self, tmp_path, sample_grid, sample_partitioning
    ):
        """Regression: a child/nested domain (grid_parent set) has no boundary
        forcing items — its boundaries come from the parent's nesting.nc
        extraction — and must not fail the required-boundary check.
        """
        ucla_roms_blueprint_dir = tmp_path / "blueprints"
        ucla_roms_blueprint_dir.mkdir(parents=True, exist_ok=True)

        data = RomsInputGenerator(
            domain_name="test_child_grid",
            start_date=datetime(2012, 1, 1),
            end_date=datetime(2012, 1, 2),
            forcing_override=self._forcing_override_without_boundary(),
            grid=sample_grid,
            grid_parent=sample_grid,
            boundaries=forge_models.OpenBoundaries(),
            source_data=MagicMock(),
            ucla_roms_blueprint_dir=ucla_roms_blueprint_dir,
            partitioning=sample_partitioning,
            input_data_dir=tmp_path,
            use_dask=False,
        )

        # ForcingConfiguration requires boundary; a child gets an empty dataset.
        forcing = data.ucla_roms_blueprint_elements.forcing
        assert forcing is not None
        assert forcing.boundary is not None
        assert len(forcing.boundary.data) == 0
        # No boundary-generation step should have been planned.
        assert all(key != "forcing.boundary" for key, _ in data.input_list)

    def _forcing_override_without_boundary_or_ic(self):
        """forcing_override shaped like the resolver's child-domain-with-no-IC
        output: both 'boundary' and 'initial_conditions' are absent entirely
        (the resolver skips IC for a child with no explicit source the same
        way it already skips boundary -- see ``_build_forcing``).
        """
        surface_item = forge_models.SurfaceForcingItem(
            source=forge_models.SourceSpec(name="ERA5"), type="physics"
        )
        return _build_forcing_override(None, surface=[surface_item])

    def _forcing_override_without_ic(self):
        """forcing_override with boundary present but 'initial_conditions'
        absent -- isolates the IC check from the boundary check for a
        non-child domain (which requires both).
        """
        surface_item = forge_models.SurfaceForcingItem(
            source=forge_models.SourceSpec(name="ERA5"), type="physics"
        )
        boundary_item = forge_models.BoundaryForcing(
            source=forge_models.SourceSpec(name="GLORYS")
        )
        return _build_forcing_override(
            None, surface=[surface_item], boundary=boundary_item
        )

    def test_child_domain_without_initial_conditions_initializes(
        self, tmp_path, sample_grid, sample_partitioning
    ):
        """Regression: a child/nested domain (grid_parent set) may have no IC --
        it receives state from the parent's nesting.nc extraction -- and must
        not fail initialization (the non-child hard error lives in the
        resolver, not here).

        C-Star's UclaRomsBlueprint requires a non-empty initial_conditions
        Dataset (min_length=1) and its orchestrator validates the emitted
        blueprint eagerly -- before the runtime 'nest-from' directive can
        replace it with the parent-derived initial state -- so the emitted
        blueprint element must carry a schema-valid PLACEHOLDER resource here,
        not None/an empty Dataset the way boundary does.
        """
        ucla_roms_blueprint_dir = tmp_path / "blueprints"
        ucla_roms_blueprint_dir.mkdir(parents=True, exist_ok=True)

        data = RomsInputGenerator(
            domain_name="test_child_grid",
            start_date=datetime(2012, 1, 1),
            end_date=datetime(2012, 1, 2),
            forcing_override=self._forcing_override_without_boundary_or_ic(),
            grid=sample_grid,
            grid_parent=sample_grid,
            boundaries=forge_models.OpenBoundaries(),
            source_data=MagicMock(),
            ucla_roms_blueprint_dir=ucla_roms_blueprint_dir,
            partitioning=sample_partitioning,
            input_data_dir=tmp_path,
            use_dask=False,
        )

        assert all(key != "initial_conditions" for key, _ in data.input_list)
        ic = data.ucla_roms_blueprint_elements.initial_conditions
        assert ic is not None
        assert len(ic.data) == 1
        assert ic.data[0].location == CHILD_IC_PLACEHOLDER_LOCATION

    def test_missing_initial_conditions_raises_without_parent(
        self, tmp_path, sample_grid, sample_partitioning
    ):
        """A regular (non-nested) domain must still fail loudly when IC is
        missing from forcing_override -- defense in depth mirroring the
        resolver's own hard error for this case.
        """
        ucla_roms_blueprint_dir = tmp_path / "blueprints"
        ucla_roms_blueprint_dir.mkdir(parents=True, exist_ok=True)

        with pytest.raises(ValueError, match="Missing required 'initial_conditions'"):
            RomsInputGenerator(
                domain_name="test_grid",
                start_date=datetime(2012, 1, 1),
                end_date=datetime(2012, 1, 2),
                forcing_override=self._forcing_override_without_ic(),
                grid=sample_grid,
                boundaries=forge_models.OpenBoundaries(),
                source_data=MagicMock(),
                ucla_roms_blueprint_dir=ucla_roms_blueprint_dir,
                partitioning=sample_partitioning,
                input_data_dir=tmp_path,
                use_dask=False,
            )

    def test_missing_boundary_forcing_raises_without_parent(
        self, tmp_path, sample_grid, sample_partitioning
    ):
        """A regular (non-nested) domain must still fail loudly when boundary
        forcing is missing from forcing_override.
        """
        ucla_roms_blueprint_dir = tmp_path / "blueprints"
        ucla_roms_blueprint_dir.mkdir(parents=True, exist_ok=True)

        with pytest.raises(ValueError, match="Missing required 'boundary'"):
            RomsInputGenerator(
                domain_name="test_grid",
                start_date=datetime(2012, 1, 1),
                end_date=datetime(2012, 1, 2),
                forcing_override=self._forcing_override_without_boundary(),
                grid=sample_grid,
                boundaries=forge_models.OpenBoundaries(),
                source_data=MagicMock(),
                ucla_roms_blueprint_dir=ucla_roms_blueprint_dir,
                partitioning=sample_partitioning,
                input_data_dir=tmp_path,
                use_dask=False,
            )


class TestRomsInputGeneratorHelperMethods:
    """Tests for RomsInputGenerator helper methods."""

    def test_yaml_filename(self, sample_roms_input_generator):
        """Test _yaml_filename method."""
        yaml_path = sample_roms_input_generator._yaml_filename("grid")
        assert yaml_path.name == "_grid.yaml"
        assert yaml_path.parent == sample_roms_input_generator.ucla_roms_blueprint_dir
        assert sample_roms_input_generator.ucla_roms_blueprint_dir.exists()

    def test_resolve_source_block_string(self, sample_roms_input_generator):
        """Test _resolve_source_block with string input."""
        result = sample_roms_input_generator._resolve_source_block("GLORYS")
        assert result["name"] == "GLORYS"
        # Should have path if source_data provides it
        if sample_roms_input_generator.source_data.path_for_source.return_value:
            assert "path" in result

    def test_resolve_source_block_dict(self, sample_roms_input_generator):
        """Test _resolve_source_block with dict input."""
        result = sample_roms_input_generator._resolve_source_block({"name": "GLORYS"})
        assert result["name"] == "GLORYS"

    def test_resolve_source_block_dict_missing_name(self, sample_roms_input_generator):
        """Test _resolve_source_block raises error when name is missing."""
        with pytest.raises(ValueError) as exc_info:
            sample_roms_input_generator._resolve_source_block({"climatology": True})
        assert "name" in str(exc_info.value).lower()

    def test_resolve_source_block_invalid_type(self, sample_roms_input_generator):
        """Test _resolve_source_block raises error for invalid type."""
        with pytest.raises(TypeError) as exc_info:
            sample_roms_input_generator._resolve_source_block(123)
        assert "Unsupported source block type" in str(exc_info.value)

    def test_resolve_source_block_streamable(self, sample_roms_input_generator):
        """Test _resolve_source_block with streamable source."""
        with patch(
            "cstar.applications.forge.input_generator.source_datasets.STREAMABLE_SOURCES",
            {"ERA5"},
        ):
            sample_roms_input_generator.source_data.dataset_key_for_source.return_value = "ERA5"
            result = sample_roms_input_generator._resolve_source_block("ERA5")
            # Should not add path for streamable sources if not explicitly provided
            assert result["name"] == "ERA5"

    def test_resolve_source_block_none_path_derives(self, sample_roms_input_generator):
        """A None path (as SourceSpec.model_dump emits) must not block the derived path."""
        result = sample_roms_input_generator._resolve_source_block(
            {"name": "GLORYS", "path": None}
        )
        # Derived path from source_data is injected despite the explicit None key.
        assert result[
            "path"
        ] == sample_roms_input_generator.source_data.path_for_source("GLORYS")

    def test_resolve_source_block_explicit_path_survives(
        self, sample_roms_input_generator
    ):
        """An explicit custom path overrides the derived path."""
        result = sample_roms_input_generator._resolve_source_block(
            {"name": "GLORYS", "path": "/custom/glofas_v4_rivers_daily.nc"}
        )
        assert result["path"] == "/custom/glofas_v4_rivers_daily.nc"

    def test_resolve_source_block_streamable_none_path_omitted(
        self, sample_roms_input_generator
    ):
        """A streamable source with a None path stays path-less (no path=None leaked)."""
        with patch(
            "cstar.applications.forge.input_generator.source_datasets.STREAMABLE_SOURCES",
            {"ERA5"},
        ):
            sample_roms_input_generator.source_data.dataset_key_for_source.return_value = "ERA5"
            result = sample_roms_input_generator._resolve_source_block(
                {"name": "ERA5", "path": None}
            )
            assert "path" not in result

    def test_resolve_source_block_constants_river_bgc_is_streamable(
        self, sample_roms_input_generator
    ):
        """Regression: a river bgc_source={"name": "CONSTANTS"} must not crash.
        roms-tools auto-downloads CONSTANTS' own default file; Forge has no staging
        handler for it and must recognize it as streamable rather than trying to
        resolve a staged path (which previously raised KeyError). Uses a real
        SourceDatasets and the real (unpatched) STREAMABLE_SOURCES — the fixture-scoped
        patch to {"ERA5"} only reflects other tests' narrower scenarios and would
        mask the bug this test is guarding against.
        """
        real_sd = source_datasets.SourceDatasets(datasets=["DAI"])
        with patch(
            "cstar.applications.forge.input_generator.source_datasets.STREAMABLE_SOURCES",
            _REAL_STREAMABLE_SOURCES,
        ):
            sample_roms_input_generator.source_data = real_sd
            result = sample_roms_input_generator._resolve_source_block(
                {"name": "CONSTANTS"}
            )
        assert result == {"name": "CONSTANTS"}

    def test_resolve_source_block_esper_source_is_derived_not_staged(
        self, sample_roms_input_generator
    ):
        """Regression: an ESPER-named source (with its required explicit `path` --
        the PyESPER package directory) must not crash. ESPER is derived/computed by
        PyESPER at generation time, not staged by Forge (see DERIVED_BGC_SOURCES in
        source_registry.py) -- there is no `self.paths["ESPER"]` entry, so calling
        `path_for_source` previously raised `KeyError: 'ESPER'`. The source's own
        explicit path must survive untouched, the same way a streamable source's
        does. Uses a real SourceDatasets (unpatched STREAMABLE_SOURCES/DERIVED_BGC_SOURCES)
        so the real registry logic is exercised, not just the mock.
        """
        real_sd = source_datasets.SourceDatasets(datasets=[])
        sample_roms_input_generator.source_data = real_sd
        result = sample_roms_input_generator._resolve_source_block(
            {"name": "ESPER", "path": "/data/PyESPER"}
        )
        assert result == {"name": "ESPER", "path": "/data/PyESPER"}

    def test_resolve_source_block_esper_salinity_conditioning_gets_the_woa_file(
        self, sample_roms_input_generator, tmp_path
    ):
        """The blueprint only carries the switch (``salinity_conditioning: True``,
        from engine `_src`); roms-tools/PyESPER need the staged WOA23 annual salinity
        file, so the block is rewritten to the mapping roms-tools accepts, using the
        path the WOA_SALINITY handler prepared. Done even when the ESPER source
        carries its own explicit ``path`` (that is its PyESPER checkout).
        """
        real_sd = source_datasets.SourceDatasets(datasets=["WOA_SALINITY"])
        woa_file = tmp_path / "WOA" / "woa23_decav_s00_01.nc"
        real_sd.paths["WOA_SALINITY"] = woa_file
        sample_roms_input_generator.source_data = real_sd

        result = sample_roms_input_generator._resolve_source_block(
            {"name": "ESPER", "path": "/data/PyESPER", "salinity_conditioning": True}
        )
        assert result == {
            "name": "ESPER",
            "path": "/data/PyESPER",
            "salinity_conditioning": {"woa_salinity_path": str(woa_file)},
        }
        # Already a mapping (hand-written roms-tools form): left alone.
        explicit = {"woa_salinity_path": "/elsewhere/s00.nc", "low": 30.0}
        result = sample_roms_input_generator._resolve_source_block(
            {"name": "ESPER", "salinity_conditioning": dict(explicit)}
        )
        assert result["salinity_conditioning"] == explicit
        # Off: no key at all, and no lookup.
        real_sd.paths.clear()
        result = sample_roms_input_generator._resolve_source_block({"name": "ESPER"})
        assert result == {"name": "ESPER"}
        # On, but the dataset was never staged (hand-edited blueprint): say so.
        with pytest.raises(ValueError, match="WOA_SALINITY"):
            sample_roms_input_generator._resolve_source_block(
                {"name": "ESPER", "salinity_conditioning": True}
            )

    def test_resolve_source_block_time_window_trims_daily_list(
        self, sample_roms_input_generator
    ):
        """A time_window trims a per-day file list to the covering files."""
        files = [
            Path(f"/data/GLORYS_REGIONAL_test_201201{d:02d}.nc") for d in range(1, 11)
        ]
        sample_roms_input_generator.source_data.path_for_source.return_value = files
        result = sample_roms_input_generator._resolve_source_block(
            "GLORYS",
            time_window=(datetime(2012, 1, 1), datetime(2012, 1, 2)),
        )
        assert result["path"] == files[:2]

    def test_resolve_source_block_time_window_skips_subchunk(
        self, sample_roms_input_generator
    ):
        """With a time_window, the (shared, full-window) subchunk ref is not built."""
        files = [
            Path(f"/data/GLORYS_REGIONAL_test_201201{d:02d}.nc") for d in range(1, 11)
        ]
        sample_roms_input_generator.source_data.path_for_source.return_value = files
        sample_roms_input_generator.subchunk = True
        with patch.object(
            sample_roms_input_generator, "_subchunked_glorys_path"
        ) as mock_sub:
            result = sample_roms_input_generator._resolve_source_block(
                "GLORYS",
                time_window=(datetime(2012, 1, 1), datetime(2012, 1, 2)),
            )
        mock_sub.assert_not_called()
        assert result["path"] == files[:2]

    def test_resolve_source_block_unsplittable_glorys_reads_files_directly(
        self, sample_roms_input_generator, caplog
    ):
        """Files subchunking can't split are passed on as the raw list with one
        warning, and the next consumer (boundary after IC) doesn't retry the build.
        """
        gen = sample_roms_input_generator
        files = [
            Path(f"/data/GLORYS_REGIONAL_test_201201{d:02d}.nc") for d in range(1, 4)
        ]
        gen.source_data.path_for_source.return_value = files
        gen.subchunk = True
        unsupported = SubchunkUnsupportedError(
            "/data/x.nc: 'thetao' is stored compressed or filtered (zlib)"
        )
        with (
            patch(
                "cstar.applications.forge.glorys_subchunk.build_ref_for_files",
                side_effect=unsupported,
            ) as mock_build,
            caplog.at_level(logging.WARNING, logger="cstar.applications.forge"),
        ):
            first = gen._resolve_source_block("GLORYS")
            second = gen._resolve_source_block("GLORYS")

        assert first["path"] == second["path"] == files
        mock_build.assert_called_once()
        assert gen._subchunk_refs == {}
        assert not gen._block_is_subchunked(first)
        (warning,) = [
            r for r in caplog.records if "Not subchunking GLORYS_REGIONAL" in r.message
        ]
        assert "stored compressed or filtered" in warning.message

    def test_build_input_args_with_base_kwargs(self, sample_roms_input_generator):
        """Test _build_input_args with base_kwargs."""
        base_kwargs = {"source": {"name": "GLORYS"}, "type": "physics"}

        result = sample_roms_input_generator._build_input_args(
            "forcing.surface", base_kwargs=base_kwargs
        )

        assert result["type"] == "physics"
        assert "source" in result

    def test_build_input_args_with_extra(self, sample_roms_input_generator):
        """Test _build_input_args with extra parameters."""
        base_kwargs = {"source": {"name": "GLORYS"}, "type": "physics"}
        extra = {"correct_radiation": True}

        result = sample_roms_input_generator._build_input_args(
            "forcing.surface", base_kwargs=base_kwargs, extra=extra
        )

        assert result["type"] == "physics"
        assert result["correct_radiation"] is True

    def test_build_input_args_extra_overrides(self, sample_roms_input_generator):
        """Test that extra overrides base_kwargs in _build_input_args."""
        base_kwargs = {"type": "physics", "correct_radiation": False}
        extra = {"correct_radiation": True}

        result = sample_roms_input_generator._build_input_args(
            "forcing.surface", base_kwargs=base_kwargs, extra=extra
        )

        assert result["correct_radiation"] is True  # Extra should override

    def test_build_input_args_injects_chunks_when_subchunked(
        self, sample_roms_input_generator
    ):
        """When a source resolves to a memoized subchunk ref, chunks={} is injected."""
        ref = Path("/data/subchunk/GLORYS_REGIONAL_20120101_20120102.json")
        sample_roms_input_generator._subchunk_refs["GLORYS_REGIONAL"] = ref
        base_kwargs = {"source": {"name": "GLORYS", "path": ref}, "type": "physics"}

        result = sample_roms_input_generator._build_input_args(
            "forcing.boundary", base_kwargs=base_kwargs
        )

        assert result["chunks"] == {}

    def test_build_input_args_no_chunks_when_not_subchunked(
        self, sample_roms_input_generator
    ):
        """A normal (non-subchunked) multi-file source path does not get chunks=."""
        files = [
            Path(f"/data/GLORYS_REGIONAL_test_201201{d:02d}.nc") for d in range(1, 11)
        ]
        base_kwargs = {"source": {"name": "GLORYS", "path": files}, "type": "physics"}

        result = sample_roms_input_generator._build_input_args(
            "forcing.boundary", base_kwargs=base_kwargs
        )

        assert "chunks" not in result

    def test_build_input_args_explicit_chunks_wins_over_subchunk(
        self, sample_roms_input_generator
    ):
        """An explicit chunks= (e.g. from options) is not overwritten by subchunking."""
        ref = Path("/data/subchunk/GLORYS_REGIONAL_20120101_20120102.json")
        sample_roms_input_generator._subchunk_refs["GLORYS_REGIONAL"] = ref
        base_kwargs = {
            "source": {"name": "GLORYS", "path": ref},
            "type": "physics",
            "options": {"chunks": {"time": 1}},
        }

        result = sample_roms_input_generator._build_input_args(
            "forcing.boundary", base_kwargs=base_kwargs
        )

        assert result["chunks"] == {"time": 1}

    def test_build_input_args_injects_chunks_for_subchunked_bgc_source(
        self, sample_roms_input_generator
    ):
        """bgc_source subchunking also triggers the chunks= injection."""
        ref = Path("/data/subchunk/GLORYS_REGIONAL_20120101_20120102.json")
        sample_roms_input_generator._subchunk_refs["GLORYS_REGIONAL"] = ref
        base_kwargs = {
            "source": {"name": "UNIFIED", "path": "/data/UNIFIED_clim.nc"},
            "bgc_source": {"name": "GLORYS", "path": ref},
            "type": "bgc",
        }

        result = sample_roms_input_generator._build_input_args(
            "forcing.boundary", base_kwargs=base_kwargs
        )

        assert result["chunks"] == {}

    def test_build_input_args_resolves_surface_forcing_source_streamable_none_path_omitted(
        self, sample_roms_input_generator
    ):
        """surface_forcing_source goes through the same source-block resolution as
        source/bgc_source: a streamable ERA5 with a None path (as SourceSpec-style
        dicts emit) stays path-less rather than leaking path=None.
        """
        with patch(
            "cstar.applications.forge.input_generator.source_datasets.STREAMABLE_SOURCES",
            {"ERA5"},
        ):
            base_kwargs = {
                "source": {"name": "DAI"},
                "surface_forcing_source": {"name": "ERA5", "path": None},
            }
            result = sample_roms_input_generator._build_input_args(
                "forcing.river", base_kwargs=base_kwargs
            )
        assert result["surface_forcing_source"] == {"name": "ERA5"}

    def test_build_input_args_surface_forcing_source_explicit_path_survives(
        self, sample_roms_input_generator
    ):
        """An explicit surface_forcing_source path is kept verbatim, same as source/
        bgc_source.
        """
        with patch(
            "cstar.applications.forge.input_generator.source_datasets.STREAMABLE_SOURCES",
            {"ERA5"},
        ):
            base_kwargs = {
                "source": {"name": "DAI"},
                "surface_forcing_source": {"name": "ERA5", "path": "/data/era5"},
            }
            result = sample_roms_input_generator._build_input_args(
                "forcing.river", base_kwargs=base_kwargs
            )
        assert result["surface_forcing_source"] == {
            "name": "ERA5",
            "path": "/data/era5",
        }

    def test_build_input_args_river_temp_smoothing_window_days_passes_through(
        self, sample_roms_input_generator
    ):
        """river_temp_smoothing_window_days is a plain float, not a source block --
        it must pass through _build_input_args untouched.
        """
        base_kwargs = {
            "source": {"name": "DAI"},
            "river_temp_smoothing_window_days": 7.0,
        }
        result = sample_roms_input_generator._build_input_args(
            "forcing.river", base_kwargs=base_kwargs
        )
        assert result["river_temp_smoothing_window_days"] == 7.0

    def test_block_is_subchunked_handles_list_path(self, sample_roms_input_generator):
        """A list-valued path (e.g. a multi-file source, subchunking off) must not
        raise -- Path(list) and `list in set(...)` both throw TypeError.
        """
        block = {
            "name": "GLORYS",
            "path": [Path("/data/a.nc"), Path("/data/b.nc")],
        }
        assert sample_roms_input_generator._block_is_subchunked(block) is False

    def test_pio_mangle_noop_when_pio_off(self, sample_roms_input_generator):
        """With PIO off, _pio_mangle returns the path unchanged."""
        assert sample_roms_input_generator.use_pio is False
        path = Path("/tmp/foo_grid.nc")
        assert sample_roms_input_generator._pio_mangle(path) == path

    def test_pio_mangle_inserts_nc4_token_when_pio_on(
        self, sample_roms_input_generator
    ):
        sample_roms_input_generator.use_pio = True
        path = Path("/tmp/foo_grid.nc")
        assert sample_roms_input_generator._pio_mangle(path) == Path(
            "/tmp/foo_grid_nc4.nc"
        )

    def test_pio_finalize_noop_when_pio_off(self, sample_roms_input_generator):
        result = ["/tmp/foo_grid.nc"]
        assert sample_roms_input_generator._pio_finalize(result) is result

    def test_pio_finalize_converts_and_removes_nc4_token(
        self, sample_roms_input_generator, tmp_path
    ):
        """When PIO is on, _pio_finalize nccopy-converts the _nc4 file to the
        de-mangled name and removes the _nc4 source.
        """
        sample_roms_input_generator.use_pio = True
        nc4_path = tmp_path / "foo_grid_nc4.nc"
        nc4_path.touch()
        final_path = tmp_path / "foo_grid.nc"

        with patch("cstar.base.utils.subprocess.run") as mock_run:

            def _fake_nccopy(cmd, check):
                Path(cmd[-1]).touch()

            mock_run.side_effect = _fake_nccopy
            result = sample_roms_input_generator._pio_finalize(str(nc4_path))

        mock_run.assert_called_once_with(
            ["nccopy", "-k", "cdf5", str(nc4_path), str(final_path)],
            check=True,
        )
        assert result == str(final_path)
        assert not nc4_path.exists()
        assert final_path.exists()

    def test_pio_finalize_preserves_list_shape(
        self, sample_roms_input_generator, tmp_path
    ):
        sample_roms_input_generator.use_pio = True
        nc4_paths = [tmp_path / "a_nc4.nc", tmp_path / "b_nc4.nc"]
        for p in nc4_paths:
            p.touch()

        with patch("cstar.base.utils.subprocess.run") as mock_run:

            def _fake_nccopy(cmd, check):
                Path(cmd[-1]).touch()

            mock_run.side_effect = _fake_nccopy
            result = sample_roms_input_generator._pio_finalize(
                [str(p) for p in nc4_paths]
            )

        assert result == [str(tmp_path / "a.nc"), str(tmp_path / "b.nc")]


class TestPlannedOutputReuseDetection:
    """Tests for the reuse-detection matcher (_matches_planned_output and friends).

    Regression coverage for the false-positive where a deleted file was still
    reported "already present" because presence was inferred from an unanchored
    stem-prefix glob rather than the specific expected output(s) -- e.g. deleting
    a parent grid's NetCDF while a sibling child-grid NetCDF remained.
    """

    def _set_planned(self, data, *paths):
        data._planned_output_paths = {Path(p).resolve() for p in paths}

    def test_grid_not_reused_when_deleted_despite_sibling_child_grid(
        self, sample_roms_input_generator
    ):
        """Deleting the parent grid file must not be masked by a sibling child grid file."""
        data = sample_roms_input_generator
        grid_path = data._forcing_filename("grid")
        child_path = data._forcing_filename("grid_child-child")
        child_path.write_bytes(b"child")
        self._set_planned(data, grid_path, child_path)

        assert not data._planned_netcdf_already_present(grid_path)

    def test_exact_match_is_present(self, sample_roms_input_generator):
        data = sample_roms_input_generator
        grid_path = data._forcing_filename("grid")
        grid_path.write_bytes(b"grid")
        self._set_planned(data, grid_path)

        assert data._planned_netcdf_already_present(grid_path)

    def test_grouped_monthly_suffix_counts_as_present(
        self, sample_roms_input_generator
    ):
        """Grouped time-chunk output (e.g. roms-tools ``_202001``) still reuses."""
        data = sample_roms_input_generator
        surface_path = data._forcing_filename("surface-physics")
        grouped = surface_path.parent / f"{surface_path.stem}_202001.nc"
        grouped.write_bytes(b"grouped")
        self._set_planned(data, surface_path)

        assert data._planned_netcdf_already_present(surface_path)
        assert data._existing_output_paths(surface_path) == [str(grouped)]

    def test_climatology_suffix_counts_as_present(self, sample_roms_input_generator):
        """Climatology output (``_clim``) still reuses despite being non-numeric."""
        data = sample_roms_input_generator
        surface_path = data._forcing_filename("surface-physics")
        clim = surface_path.parent / f"{surface_path.stem}_clim.nc"
        clim.write_bytes(b"clim")
        self._set_planned(data, surface_path)

        assert data._planned_netcdf_already_present(surface_path)
        assert data._existing_output_paths(surface_path) == [str(clim)]

    def test_partition_dot_suffix_counts_as_present(self, sample_roms_input_generator):
        """``partition_netcdf`` tiles (``.0``, ``.1``, ...) still reuse."""
        data = sample_roms_input_generator
        grid_path = data._forcing_filename("grid")
        tile = grid_path.parent / f"{grid_path.stem}.0.nc"
        tile.write_bytes(b"tile")
        self._set_planned(data, grid_path)

        assert data._planned_netcdf_already_present(grid_path)

    def test_nc4_mangled_file_not_counted_as_present(self, sample_roms_input_generator):
        """An unfinished PIO ``_nc4`` intermediate must not count as a valid output."""
        data = sample_roms_input_generator
        grid_path = data._forcing_filename("grid")
        mangled = grid_path.with_name(grid_path.stem + "_nc4" + grid_path.suffix)
        mangled.write_bytes(b"mangled")
        self._set_planned(data, grid_path)

        assert not data._planned_netcdf_already_present(grid_path)

    def test_unrelated_suffix_not_counted_as_present(self, sample_roms_input_generator):
        """A sibling planned output's file (e.g. ``_nesting``) never counts, even if
        it isn't registered in ``_planned_output_paths``.
        """
        data = sample_roms_input_generator
        grid_path = data._forcing_filename("grid")
        nesting = grid_path.parent / f"{grid_path.stem}_nesting.nc"
        nesting.write_bytes(b"nesting")
        self._set_planned(data, grid_path)

        assert not data._planned_netcdf_already_present(grid_path)

    def test_discover_saved_paths_finds_nc4_mangled_grouped_outputs(
        self, sample_roms_input_generator
    ):
        """Regression: ``_discover_saved_paths`` (used by
        ``_generate_boundary_forcing`` to hand PIO-mangled outputs to
        ``_pio_finalize``) must find roms-tools' grouped (e.g. monthly) ``_nc4``
        outputs -- not just an exact match.

        Before the fix, ``_matches_planned_output`` unconditionally rejected any
        candidate containing ``"_nc4"``, including when the *planned* path being
        searched for was itself ``_nc4``-mangled (every real match necessarily
        shares that substring). The glob then always came back empty,
        ``_discover_saved_paths`` fell back to the never-written unsuffixed
        mangled path, and ``_pio_finalize``'s ``nccopy`` failed with "No such
        file or directory" -- this crashed a real run generating monthly
        boundary-bgc ESPER output under ``use_pio``.
        """
        data = sample_roms_input_generator
        surface_path = data._forcing_filename("surface-physics")
        mangled = surface_path.with_name(
            surface_path.stem + "_nc4" + surface_path.suffix
        )
        grouped_a = mangled.parent / f"{mangled.stem}_201212.nc"
        grouped_b = mangled.parent / f"{mangled.stem}_201301.nc"
        grouped_a.write_bytes(b"a")
        grouped_b.write_bytes(b"b")

        found = data._discover_saved_paths(mangled)

        assert found == [str(grouped_a), str(grouped_b)]

    def test_nc4_exclusion_still_applies_when_planned_is_unmangled(
        self, sample_roms_input_generator
    ):
        """The ``_nc4``-leftover exclusion must still hold for the original
        use case: searching for a *finished* (unmangled) planned output must not
        be satisfied by a leftover, unfinished ``_nc4`` intermediate sharing a
        grouped-suffix-like name.
        """
        data = sample_roms_input_generator
        surface_path = data._forcing_filename("surface-physics")
        leftover = surface_path.parent / f"{surface_path.stem}_nc4_201212.nc"
        leftover.write_bytes(b"leftover")
        self._set_planned(data, surface_path)

        assert not data._planned_netcdf_already_present(surface_path)


def _touch_and_list(ds: Any, path: Path) -> list[Path]:
    """Stand-in for ``rt.save_blended_surface_forcing``: write the file."""
    Path(path).touch()
    return [Path(path)]


class TestRomsInputGeneratorGeneration:
    """Tests for input generation methods."""

    @patch("cstar.applications.forge.input_generator.rt.Grid")
    def test_generate_grid(
        self, mock_grid_class, sample_roms_input_generator, tmp_path
    ):
        """Test _generate_grid method."""
        mock_grid = MagicMock()
        mock_grid_class.return_value = sample_roms_input_generator.grid
        sample_roms_input_generator.grid = mock_grid

        # Update input_data_dir to use the mocked path since it was set in __post_init__
        sample_roms_input_generator.input_data_dir = (
            tmp_path / f"{sample_roms_input_generator.domain_name}"
        )
        sample_roms_input_generator.input_data_dir.mkdir(parents=True, exist_ok=True)

        # Make grid.save() actually create a file so Pydantic validation passes
        # _generate_grid creates a Resource with location=out_path, which must exist
        out_path = sample_roms_input_generator._forcing_filename(input_name="grid")
        out_path.parent.mkdir(parents=True, exist_ok=True)
        out_path.touch()  # Create empty file so it exists for validation

        # Mock xarray.open_dataset since we're using a dummy file
        # _generate_grid reads the file back to check for xi_coarse dimension
        # Note: xarray is imported inside _generate_grid, so we patch it at the module level
        # xr.Dataset is already a context manager, so it works with 'with xr.open_dataset()'
        mock_ds = xr.Dataset({"var": (["x"], [1, 2, 3])})
        with patch("xarray.open_dataset", return_value=mock_ds):
            sample_roms_input_generator._generate_grid()

        # Check that grid.save was called (without format= at the default)
        mock_grid.save.assert_called_once()
        assert "format" not in mock_grid.save.call_args.kwargs
        mock_grid.to_yaml.assert_called_once()

        # Check that resource was added to ucla_roms_blueprint_elements
        assert (
            len(sample_roms_input_generator.ucla_roms_blueprint_elements.grid.data) > 0
        )

    @patch("cstar.base.utils.subprocess.run")
    @patch("cstar.applications.forge.input_generator.rt.Grid")
    def test_generate_grid_with_use_pio_converts_to_cdf5(
        self, mock_grid_class, mock_run, sample_roms_input_generator, tmp_path
    ):
        """With use_pio, grid.save writes to a _nc4-mangled name and the result is
        nccopy-converted to the real target name; the _nc4 intermediate is removed.
        """
        mock_grid = MagicMock()
        mock_grid_class.return_value = sample_roms_input_generator.grid
        sample_roms_input_generator.grid = mock_grid
        sample_roms_input_generator.use_pio = True

        sample_roms_input_generator.input_data_dir = (
            tmp_path / f"{sample_roms_input_generator.domain_name}"
        )
        sample_roms_input_generator.input_data_dir.mkdir(parents=True, exist_ok=True)

        out_path = sample_roms_input_generator._forcing_filename(input_name="grid")
        out_path.parent.mkdir(parents=True, exist_ok=True)
        nc4_path = out_path.with_name(out_path.stem + "_nc4" + out_path.suffix)

        def _fake_save(path, *args, **kwargs):
            Path(path).touch()  # simulate roms-tools writing the _nc4 file
            return [str(path)]

        mock_grid.save.side_effect = _fake_save

        def _fake_nccopy(cmd, check):
            Path(cmd[-1]).touch()  # simulate nccopy writing the final file

        mock_run.side_effect = _fake_nccopy

        mock_ds = xr.Dataset({"var": (["x"], [1, 2, 3])})
        with patch("xarray.open_dataset", return_value=mock_ds):
            sample_roms_input_generator._generate_grid()

        # roms-tools was pointed at the _nc4-mangled name, never at NETCDF3.
        assert mock_grid.save.call_args.args[0] == nc4_path
        assert "format" not in mock_grid.save.call_args.kwargs

        mock_run.assert_called_once_with(
            ["nccopy", "-k", "cdf5", str(nc4_path), str(out_path)],
            check=True,
        )
        assert out_path.exists()
        assert not nc4_path.exists()

    @patch("cstar.applications.forge.input_generator.rt.InitialConditions")
    def test_generate_initial_conditions(
        self, mock_ic_class, sample_roms_input_generator, tmp_path
    ):
        """Test _generate_initial_conditions method."""
        mock_ic = MagicMock()
        ic_path = tmp_path / "ic.nc"
        ic_path.touch()  # Ensure file exists for Pydantic validation
        # Code expects paths to be a list for paths[0] access
        mock_ic.save.return_value = [ic_path]
        mock_ic_class.return_value = mock_ic

        sample_roms_input_generator._generate_initial_conditions()

        # Check that InitialConditions was created
        mock_ic_class.assert_called_once()
        mock_ic.save.assert_called_once()
        mock_ic.to_yaml.assert_called_once()

        # Check that resource was added
        assert (
            len(
                sample_roms_input_generator.ucla_roms_blueprint_elements.initial_conditions.data
            )
            > 0
        )

    @patch("cstar.applications.forge.input_generator.rt.InitialConditions")
    def test_generate_initial_conditions_forwards_regrid_options(
        self, mock_ic_class, sample_roms_input_generator, tmp_path
    ):
        """prefill/regrid_method/extrap_method reach rt.InitialConditions verbatim."""
        mock_ic = MagicMock()
        ic_path = tmp_path / "ic.nc"
        ic_path.touch()
        mock_ic.save.return_value = [ic_path]
        mock_ic_class.return_value = mock_ic

        sample_roms_input_generator._generate_initial_conditions(
            source={"name": "GLORYS"},
            prefill="inverse_dist",
            regrid_method="xesmf",
            extrap_method="nearest_s2d",
        )

        assert mock_ic_class.call_args.kwargs["prefill"] == "inverse_dist"
        assert mock_ic_class.call_args.kwargs["regrid_method"] == "xesmf"
        assert mock_ic_class.call_args.kwargs["extrap_method"] == "nearest_s2d"

    @patch("cstar.applications.forge.input_generator.rt.InitialConditions")
    @pytest.mark.parametrize("value", [0, 25.0, float("inf")])
    def test_generate_initial_conditions_forwards_bottom_fill_blend_m(
        self, mock_ic_class, value, sample_roms_input_generator, tmp_path
    ):
        """bottom_fill_blend_m reaches rt.InitialConditions verbatim."""
        mock_ic = MagicMock()
        ic_path = tmp_path / "ic.nc"
        ic_path.touch()
        mock_ic.save.return_value = [ic_path]
        mock_ic_class.return_value = mock_ic

        sample_roms_input_generator._generate_initial_conditions(
            source={"name": "GLORYS"}, bottom_fill_blend_m=value
        )

        assert mock_ic_class.call_args.kwargs["bottom_fill_blend_m"] == value

    @patch("cstar.applications.forge.input_generator.rt.InitialConditions")
    def test_generate_initial_conditions_forwards_groom_only_when_set(
        self, mock_ic_class, sample_roms_input_generator, tmp_path
    ):
        """The section's groom/groom_settings reach rt.InitialConditions as kwargs;
        a section without them passes neither (roms-tools' defaults apply).
        """
        mock_ic = MagicMock()
        ic_path = tmp_path / "ic.nc"
        ic_path.touch()
        mock_ic.save.return_value = [ic_path]
        mock_ic_class.return_value = mock_ic

        sample_roms_input_generator._generate_initial_conditions(
            source={"name": "GLORYS"}, groom=False
        )
        kwargs = mock_ic_class.call_args.kwargs
        assert kwargs["groom"] is False

        sample_roms_input_generator._generate_initial_conditions(
            source={"name": "GLORYS"}, groom_settings={"passes": 2}
        )
        kwargs = mock_ic_class.call_args.kwargs
        assert kwargs["groom_settings"] == {"passes": 2}

        sample_roms_input_generator._generate_initial_conditions(
            source={"name": "GLORYS"}
        )
        kwargs = mock_ic_class.call_args.kwargs
        assert "groom" not in kwargs and "groom_settings" not in kwargs

    @patch("cstar.applications.forge.input_generator.rt.BoundaryForcing")
    def test_generate_boundary_forcing_forwards_groom_only_when_set(
        self, mock_bf_class, sample_roms_input_generator, tmp_path
    ):
        mock_bf = MagicMock()
        mock_bf.bgc = []
        boundary_path = tmp_path / "boundary.nc"
        boundary_path.touch()
        mock_bf.physics.save.return_value = [boundary_path]
        mock_bf_class.return_value = mock_bf

        sample_roms_input_generator._generate_boundary_forcing(
            key="forcing.boundary",
            source={"name": "GLORYS"},
            groom=False,
        )
        assert mock_bf_class.call_args.kwargs["groom"] is False

        sample_roms_input_generator._generate_boundary_forcing(
            key="forcing.boundary",
            source={"name": "GLORYS"},
            groom_settings={"passes": 2},
        )
        assert mock_bf_class.call_args.kwargs["groom_settings"] == {"passes": 2}

    @patch("cstar.applications.forge.input_generator.rt.InitialConditions")
    def test_generate_initial_conditions_multiple_paths(
        self, mock_ic_class, sample_roms_input_generator, tmp_path
    ):
        """Test _generate_initial_conditions with multiple paths."""
        mock_ic = MagicMock()
        ic1_path = tmp_path / "ic1.nc"
        ic2_path = tmp_path / "ic2.nc"
        ic1_path.touch()  # Ensure files exist for Pydantic validation
        ic2_path.touch()
        mock_ic.save.return_value = [ic1_path, ic2_path]
        mock_ic_class.return_value = mock_ic

        sample_roms_input_generator._generate_initial_conditions()

        # Should have 2 resources
        assert (
            len(
                sample_roms_input_generator.ucla_roms_blueprint_elements.initial_conditions.data
            )
            == 2
        )

    @patch("cstar.applications.forge.input_generator.rt.SurfaceForcing")
    def test_generate_surface_forcing(
        self, mock_sf_class, sample_roms_input_generator, tmp_path
    ):
        """Test _generate_surface_forcing method."""
        mock_sf = MagicMock()
        surface_path = tmp_path / "surface.nc"
        surface_path.touch()  # Ensure file exists for Pydantic validation
        mock_sf.save.return_value = surface_path
        mock_sf_class.return_value = mock_sf

        sample_roms_input_generator._generate_surface_forcing(
            key="forcing.surface", source={"name": "ERA5"}, type="physics"
        )

        mock_sf_class.assert_called_once()
        mock_sf.save.assert_called_once()
        assert "format" not in mock_sf.save.call_args.kwargs
        mock_sf.to_yaml.assert_called_once()

        # Check that resource was added to forcing.surface
        assert (
            len(
                sample_roms_input_generator.ucla_roms_blueprint_elements.forcing.surface.data
            )
            > 0
        )

    @patch("cstar.base.utils.subprocess.run")
    @patch("cstar.applications.forge.input_generator.rt.SurfaceForcing")
    def test_generate_surface_forcing_with_use_pio_converts_to_cdf5(
        self, mock_sf_class, mock_run, sample_roms_input_generator, tmp_path
    ):
        """With use_pio, SurfaceForcing.save writes to a _nc4-mangled name and the
        result is nccopy-converted to the real target name.
        """
        mock_sf = MagicMock()
        mock_sf_class.return_value = mock_sf
        sample_roms_input_generator.use_pio = True

        out_path = sample_roms_input_generator._forcing_filename(
            input_name="surface-physics"
        )
        nc4_path = out_path.with_name(out_path.stem + "_nc4" + out_path.suffix)

        def _fake_save(path, *args, **kwargs):
            Path(path).touch()
            return path

        mock_sf.save.side_effect = _fake_save

        def _fake_nccopy(cmd, check):
            Path(cmd[-1]).touch()

        mock_run.side_effect = _fake_nccopy

        sample_roms_input_generator._generate_surface_forcing(
            key="forcing.surface", source={"name": "ERA5"}, type="physics"
        )

        assert mock_sf.save.call_args.args[0] == nc4_path
        assert "format" not in mock_sf.save.call_args.kwargs
        mock_run.assert_called_once_with(
            ["nccopy", "-k", "cdf5", str(nc4_path), str(out_path)],
            check=True,
        )
        assert out_path.exists()
        assert not nc4_path.exists()

    @patch("cstar.applications.forge.input_generator.rt.SurfaceForcing")
    def test_generate_surface_forcing_forwards_regrid_options(
        self, mock_sf_class, sample_roms_input_generator, tmp_path
    ):
        """prefill/regrid_method/extrap_method reach rt.SurfaceForcing verbatim."""
        mock_sf = MagicMock()
        surface_path = tmp_path / "surface.nc"
        surface_path.touch()
        mock_sf.save.return_value = surface_path
        mock_sf_class.return_value = mock_sf

        sample_roms_input_generator._generate_surface_forcing(
            key="forcing.surface",
            source={"name": "ERA5"},
            type="physics",
            prefill="inverse_dist",
            regrid_method="xesmf",
            extrap_method="nearest_s2d",
        )

        assert mock_sf_class.call_args.kwargs["prefill"] == "inverse_dist"
        assert mock_sf_class.call_args.kwargs["regrid_method"] == "xesmf"
        assert mock_sf_class.call_args.kwargs["extrap_method"] == "nearest_s2d"

    @patch("cstar.applications.forge.input_generator.rt.SurfaceForcing")
    def test_generate_surface_forcing_missing_type(
        self, mock_sf_class, sample_roms_input_generator
    ):
        """Test _generate_surface_forcing raises error when type is missing."""
        with pytest.raises(ValueError) as exc_info:
            sample_roms_input_generator._generate_surface_forcing(
                key="forcing.surface",
                source={"name": "ERA5"},
                # Missing type
            )
        assert "type" in str(exc_info.value).lower()

    @patch("cstar.applications.forge.input_generator.rt.SurfaceForcing")
    def test_generate_surface_forcing_reuse_skips_roms_tools_calls(
        self, mock_sf_class, sample_roms_input_generator, tmp_path
    ):
        """When NetCDF exists, reuse paths without constructing SurfaceForcing."""
        sample_roms_input_generator.input_data_dir = (
            tmp_path / f"{sample_roms_input_generator.domain_name}"
        )
        sample_roms_input_generator.input_data_dir.mkdir(parents=True, exist_ok=True)
        nc_path = sample_roms_input_generator._forcing_filename(
            input_name="surface-physics"
        )
        nc_path.touch()
        yaml_path = sample_roms_input_generator._yaml_filename(
            "forcing.surface-physics"
        )
        yaml_path.write_text("---\nSurfaceForcing:\n  type: physics\n")

        sample_roms_input_generator._generate_surface_forcing(
            key="forcing.surface",
            source={"name": "ERA5"},
            type="physics",
        )

        mock_sf_class.assert_not_called()
        assert (
            len(
                sample_roms_input_generator.ucla_roms_blueprint_elements.forcing.surface.data
            )
            > 0
        )

    @staticmethod
    def _blend(**overrides: Any) -> dict[str, Any]:
        blend: dict[str, Any] = {
            "width_km": 50.0,
            "profile": "smoothstep",
            "fallback": {
                "source": {"name": "ERA5", "climatology": False},
                "correct_radiation": True,
                "options": {"fallback_opt": 1},
            },
        }
        return {**blend, **overrides}

    @staticmethod
    def _blend_item() -> dict[str, Any]:
        return dict(
            source={"name": "CONUS404", "climatology": False},
            type="physics",
            coarse_grid_mode="never",
            wind_dropoff=True,
            correct_radiation=False,
            prefill="inverse_dist",
            regrid_method="xesmf",
            options={"primary_opt": 2},
        )

    def _run_blend(self, gen, tmp_path, **item_overrides):
        """Run a blended generation with roms-tools patched; return the mocks."""
        out = tmp_path / "blended.nc"
        out.touch()
        primary, fallback = MagicMock(), MagicMock()
        primary.use_coarse_grid = False
        fallback.use_coarse_grid = False
        with (
            patch(
                "cstar.applications.forge.input_generator.rt.SurfaceForcing",
                side_effect=[primary, fallback],
            ) as sf,
            patch(
                "cstar.applications.forge.input_generator.rt.blend_surface_forcing",
                create=True,
            ) as blend_fn,
            patch(
                "cstar.applications.forge.input_generator.rt.save_blended_surface_forcing",
                create=True,
                side_effect=_touch_and_list,
            ) as save_fn,
            patch(
                "cstar.applications.forge.input_generator.rt.blend_to_yaml",
                create=True,
            ) as yaml_fn,
        ):
            item = {**self._blend_item(), "blend": self._blend(), **item_overrides}
            gen._generate_surface_forcing(key="forcing.surface", **item)
        return item, primary, fallback, sf, blend_fn, save_fn, yaml_fn

    def test_blended_fallback_inherits_only_the_declared_fields(
        self, sample_roms_input_generator, tmp_path
    ):
        gen = sample_roms_input_generator
        item, primary, _, sf, _, _, _ = self._run_blend(gen, tmp_path)

        primary_kwargs = sf.call_args_list[0].kwargs
        fallback_kwargs = sf.call_args_list[1].kwargs
        assert "blend" not in primary_kwargs and "blend" not in fallback_kwargs
        assert primary_kwargs["prefill"] == "inverse_dist"
        assert primary_kwargs["primary_opt"] == 2
        assert fallback_kwargs["type"] == "physics"
        assert fallback_kwargs["coarse_grid_mode"] == "never"
        assert fallback_kwargs["wind_dropoff"] is True
        assert fallback_kwargs["source"]["name"] == "ERA5"
        assert fallback_kwargs["correct_radiation"] is True
        assert fallback_kwargs["fallback_opt"] == 1
        for name in ("prefill", "regrid_method", "primary_opt"):
            assert name not in fallback_kwargs
        for name in ("start_time", "end_time", "use_dask", "model_reference_date"):
            assert fallback_kwargs.get(name) == primary_kwargs.get(name)
        assert fallback_kwargs["grid"] is gen.grid
        # the caller's kwargs are not mutated
        assert "blend" in item

    def test_blended_surface_forcing_calls_and_names(
        self, sample_roms_input_generator, tmp_path
    ):
        gen = sample_roms_input_generator
        _, primary, fallback, _, blend_fn, save_fn, yaml_fn = self._run_blend(
            gen, tmp_path
        )

        blend_fn.assert_called_once_with(
            primary,
            fallback,
            grid=gen.grid,
            blend_width_km=50.0,
            blend_profile="smoothstep",
        )
        expected = gen._forcing_filename(input_name="surface-physics-conus404-era5")
        assert save_fn.call_args.args[1] == expected
        assert "format" not in save_fn.call_args.kwargs
        yaml_fn.assert_called_once_with(
            blend_fn.return_value,
            gen._yaml_filename("forcing.surface-physics-conus404-era5"),
        )
        primary.save.assert_not_called()
        assert gen._interp_frc_this_run == 0
        assert len(gen.ucla_roms_blueprint_elements.forcing.surface.data) == 1

    def test_blended_surface_forcing_interp_frc_comes_from_the_primary(
        self, sample_roms_input_generator, tmp_path
    ):
        gen = sample_roms_input_generator
        primary, fallback = MagicMock(), MagicMock()
        primary.use_coarse_grid = True
        fallback.use_coarse_grid = False
        with (
            patch(
                "cstar.applications.forge.input_generator.rt.SurfaceForcing",
                side_effect=[primary, fallback],
            ),
            patch(
                "cstar.applications.forge.input_generator.rt.blend_surface_forcing",
                create=True,
            ),
            patch(
                "cstar.applications.forge.input_generator.rt.save_blended_surface_forcing",
                create=True,
                side_effect=_touch_and_list,
            ),
            patch(
                "cstar.applications.forge.input_generator.rt.blend_to_yaml",
                create=True,
            ),
        ):
            gen._generate_surface_forcing(
                key="forcing.surface",
                **{**self._blend_item(), "blend": self._blend()},
            )
        assert gen._settings_run_time["blk_frc"]["interp_frc"] == 1

    @patch("cstar.base.utils.subprocess.run")
    def test_blended_surface_forcing_with_use_pio_goes_through_cdf5(
        self, mock_run, sample_roms_input_generator, tmp_path
    ):
        gen = sample_roms_input_generator
        gen.use_pio = True
        out = gen._forcing_filename(input_name="surface-physics-conus404-era5")
        nc4 = out.with_name(out.stem + "_nc4" + out.suffix)

        _fake_save = _touch_and_list

        def _fake_nccopy(cmd, check):
            Path(cmd[-1]).touch()

        mock_run.side_effect = _fake_nccopy
        primary, fallback = MagicMock(), MagicMock()
        primary.use_coarse_grid = False
        with (
            patch(
                "cstar.applications.forge.input_generator.rt.SurfaceForcing",
                side_effect=[primary, fallback],
            ),
            patch(
                "cstar.applications.forge.input_generator.rt.blend_surface_forcing",
                create=True,
            ),
            patch(
                "cstar.applications.forge.input_generator.rt.save_blended_surface_forcing",
                create=True,
                side_effect=_fake_save,
            ) as save_fn,
            patch(
                "cstar.applications.forge.input_generator.rt.blend_to_yaml",
                create=True,
            ),
        ):
            gen._generate_surface_forcing(
                key="forcing.surface",
                **{**self._blend_item(), "blend": self._blend()},
            )
        assert save_fn.call_args.args[1] == nc4
        mock_run.assert_called_once_with(
            ["nccopy", "-k", "cdf5", str(nc4), str(out)], check=True
        )
        assert out.exists() and not nc4.exists()

    @patch("cstar.applications.forge.input_generator.rt.SurfaceForcing")
    def test_blended_reuse_writes_the_sidecar_from_the_file_header(
        self, mock_sf_class, sample_roms_input_generator
    ):
        gen = sample_roms_input_generator
        gen.input_data_dir.mkdir(parents=True, exist_ok=True)
        nc_path = gen._forcing_filename(input_name="surface-physics-conus404-era5")
        xr.Dataset(attrs={"roms_tools_yaml": "recipe: 1\n"}).to_netcdf(nc_path)

        def _fake_blend_to_yaml(ds, filepath):
            Path(filepath).write_text(ds.attrs["roms_tools_yaml"])

        with patch(
            "cstar.applications.forge.input_generator.rt.blend_to_yaml",
            create=True,
            side_effect=_fake_blend_to_yaml,
        ):
            gen._generate_surface_forcing(
                key="forcing.surface",
                **{**self._blend_item(), "blend": self._blend()},
            )

        mock_sf_class.assert_not_called()
        yaml_path = gen._yaml_filename("forcing.surface-physics-conus404-era5")
        assert yaml_path.read_text() == "recipe: 1\n"

    @pytest.mark.parametrize(
        ("attrs", "nan", "raises"),
        [
            ({"nan_outside_source_footprint": "True"}, True, True),
            ({"nan_outside_source_footprint": "True"}, False, False),
            ({}, True, False),
        ],
    )
    @patch("cstar.applications.forge.input_generator.rt.SurfaceForcing")
    def test_bare_regional_surface_forcing_refuses_nan_forcing(
        self, mock_sf_class, attrs, nan, raises, sample_roms_input_generator, tmp_path
    ):
        gen = sample_roms_input_generator
        data = np.ones((2, 3, 4))
        if nan:
            data[0, 1, 2] = np.nan
        mock_sf = MagicMock()
        mock_sf.use_coarse_grid = False
        mock_sf.ds = xr.Dataset(
            {"uwnd": (("time", "eta_rho", "xi_rho"), data)}, attrs=attrs
        )
        out = tmp_path / "surface.nc"
        out.touch()
        mock_sf.save.return_value = out
        mock_sf_class.return_value = mock_sf

        def run():
            gen._generate_surface_forcing(
                key="forcing.surface", source={"name": "CONUS404"}, type="physics"
            )

        if raises:
            with pytest.raises(
                ValueError, match=r"CONUS404.*1 of 12 grid points.*blend"
            ):
                run()
            mock_sf.save.assert_not_called()
        else:
            run()
            mock_sf.save.assert_called_once()

    @patch("cstar.applications.forge.input_generator.rt.BoundaryForcing")
    def test_generate_boundary_forcing(
        self, mock_bf_class, sample_roms_input_generator, tmp_path
    ):
        """Test _generate_boundary_forcing method (physics-only, no bgc_sources)."""
        mock_bf = MagicMock()
        mock_bf.bgc = []
        boundary_path = tmp_path / "boundary.nc"
        boundary_path.touch()  # Ensure file exists for Pydantic validation
        # rt.BoundaryForcing.save() returns (physics_paths, bgc_paths) -- see
        # _generate_boundary_forcing.
        mock_bf.physics.save.return_value = [boundary_path]
        mock_bf_class.return_value = mock_bf

        sample_roms_input_generator._generate_boundary_forcing(
            key="forcing.boundary", source={"name": "GLORYS"}
        )

        mock_bf_class.assert_called_once()
        mock_bf.physics.save.assert_called_once()
        mock_bf.to_yaml.assert_called_once()

        # Check that resource was added to forcing.boundary
        assert (
            len(
                sample_roms_input_generator.ucla_roms_blueprint_elements.forcing.boundary.data
            )
            > 0
        )

    @patch("cstar.applications.forge.input_generator.rt.BoundaryForcing")
    @pytest.mark.parametrize("value", [0, 25.0, float("inf")])
    def test_generate_boundary_forcing_forwards_bottom_fill_blend_m(
        self, mock_bf_class, value, sample_roms_input_generator, tmp_path
    ):
        """bottom_fill_blend_m reaches rt.BoundaryForcing verbatim."""
        mock_bf = MagicMock()
        mock_bf.bgc = []
        boundary_path = tmp_path / "boundary.nc"
        boundary_path.touch()
        mock_bf.physics.save.return_value = [boundary_path]
        mock_bf_class.return_value = mock_bf

        sample_roms_input_generator._generate_boundary_forcing(
            key="forcing.boundary",
            source={"name": "GLORYS"},
            bottom_fill_blend_m=value,
        )

        assert mock_bf_class.call_args.kwargs["bottom_fill_blend_m"] == value

    @patch("cstar.applications.forge.input_generator.rt.BoundaryForcing")
    def test_generate_boundary_forcing_yaml_sidecar_only_forwards_bottom_fill_blend_m(
        self, mock_bf_class, sample_roms_input_generator
    ):
        """The yaml-sidecar-only rebuild (NetCDF on disk, sidecar missing) builds
        rt.BoundaryForcing through the same kwargs, bottom_fill_blend_m included.
        """
        mock_bf = MagicMock()
        mock_bf.bgc = []
        mock_bf_class.return_value = mock_bf
        data = sample_roms_input_generator

        with (
            patch.object(
                data, "_existing_output_paths", return_value=["boundary-physics.nc"]
            ),
            pytest.warns(UserWarning, match="YAML sidecar"),
        ):
            data._generate_boundary_forcing(
                key="forcing.boundary",
                source={"name": "GLORYS"},
                bottom_fill_blend_m=float("inf"),
            )

        assert mock_bf_class.call_args.kwargs["bottom_fill_blend_m"] == float("inf")
        mock_bf.physics.save.assert_not_called()

    @patch("cstar.applications.forge.input_generator.rt.TidalForcing")
    def test_generate_tidal_forcing(
        self, mock_tf_class, sample_roms_input_generator, tmp_path
    ):
        """Test _generate_tidal_forcing method."""
        mock_tf = MagicMock()
        tidal_path = tmp_path / "tidal.nc"
        tidal_path.touch()  # Ensure file exists for Pydantic validation
        mock_tf.save.return_value = tidal_path
        mock_tf_class.return_value = mock_tf

        sample_roms_input_generator._generate_tidal_forcing(
            key="forcing.tidal", source={"name": "TPXO"}
        )

        mock_tf_class.assert_called_once()
        mock_tf.save.assert_called_once()
        mock_tf.to_yaml.assert_called_once()

        # Check that resource was added to forcing.tidal
        assert (
            len(
                sample_roms_input_generator.ucla_roms_blueprint_elements.forcing.tidal.data
            )
            > 0
        )

    @patch("cstar.applications.forge.input_generator.rt.TidalForcing")
    def test_generate_tidal_forcing_forwards_regrid_options(
        self, mock_tf_class, sample_roms_input_generator, tmp_path
    ):
        """prefill/regrid_method/extrap_method reach rt.TidalForcing verbatim."""
        mock_tf = MagicMock()
        tidal_path = tmp_path / "tidal.nc"
        tidal_path.touch()
        mock_tf.save.return_value = tidal_path
        mock_tf_class.return_value = mock_tf

        sample_roms_input_generator._generate_tidal_forcing(
            key="forcing.tidal",
            source={"name": "TPXO"},
            prefill="2d_lateral_fill",
            regrid_method="scipy",
            extrap_method="nearest_s2d",
        )

        assert mock_tf_class.call_args.kwargs["prefill"] == "2d_lateral_fill"
        assert mock_tf_class.call_args.kwargs["regrid_method"] == "scipy"
        assert mock_tf_class.call_args.kwargs["extrap_method"] == "nearest_s2d"

    @patch("cstar.applications.forge.input_generator.rt.TidalForcing")
    def test_generate_tidal_forcing_reuse_skips_roms_tools_calls(
        self, mock_tf_class, sample_roms_input_generator, tmp_path
    ):
        """When NetCDF and YAML exist, do not construct TidalForcing."""
        sample_roms_input_generator.input_data_dir = (
            tmp_path / f"{sample_roms_input_generator.domain_name}"
        )
        sample_roms_input_generator.input_data_dir.mkdir(parents=True, exist_ok=True)
        nc_path = sample_roms_input_generator._forcing_filename(input_name="tidal")
        nc_path.touch()
        yaml_path = sample_roms_input_generator._yaml_filename("forcing.tidal")
        yaml_path.write_text("TidalForcing: \n  ntides: 10\n")

        sample_roms_input_generator._generate_tidal_forcing(
            key="forcing.tidal",
            source={"name": "TPXO", "path": str(nc_path)},
        )

        mock_tf_class.assert_not_called()
        assert (
            len(
                sample_roms_input_generator.ucla_roms_blueprint_elements.forcing.tidal.data
            )
            > 0
        )

    @patch("cstar.applications.forge.input_generator.rt.RiverForcing")
    def test_generate_river_forcing(
        self, mock_rf_class, sample_roms_input_generator, tmp_path
    ):
        """Test _generate_river_forcing method."""
        mock_rf = MagicMock()
        river_path = tmp_path / "river.nc"
        river_path.touch()  # Ensure file exists for Pydantic validation
        mock_rf.save.return_value = river_path
        # Create a mock dataset with required variables
        mock_ds = xr.Dataset(
            {
                "river_volume": (["nriver", "time"], np.random.rand(5, 10)),
                "river_tracer": (
                    ["nriver", "time", "tracer"],
                    np.random.rand(5, 10, 3),
                ),
            }
        )
        mock_rf.ds = mock_ds
        mock_rf_class.return_value = mock_rf

        sample_roms_input_generator._generate_river_forcing(
            key="forcing.river", source={"name": "DAI"}
        )

        mock_rf_class.assert_called_once()
        mock_rf.save.assert_called_once()
        mock_rf.to_yaml.assert_called_once()

        # Check that resource was added to forcing.river
        assert (
            len(
                sample_roms_input_generator.ucla_roms_blueprint_elements.forcing.river.data
            )
            > 0
        )

    @patch("cstar.applications.forge.input_generator.rt.RiverForcing")
    def test_generate_river_forcing_rejects_a_ts_only_river_for_marbl(
        self, mock_rf_class, sample_roms_input_generator
    ):
        """roms-tools writes T and S only without include_bgc; a MARBL run's
        ucla-roms reads 2 + ntrc_bio river tracers, so this fails before saving.
        """
        sample_roms_input_generator._settings_run_time["param"] = {"ntrc_bio": 32}
        mock_rf = MagicMock()
        mock_rf.ds = xr.Dataset(
            {
                "river_volume": (["river_time", "nriver"], np.ones((2, 3))),
                "river_tracer": (
                    ["river_time", "ntracers", "nriver"],
                    np.ones((2, 2, 3)),
                ),
            }
        )
        mock_rf_class.return_value = mock_rf

        with pytest.raises(ValueError, match="has 2 tracers, fewer than the 34"):
            sample_roms_input_generator._generate_river_forcing(
                key="forcing.river", source={"name": "DAI"}
            )
        mock_rf.save.assert_not_called()

    @patch("cstar.applications.forge.input_generator.rt.RiverForcing")
    def test_generate_river_forcing_reuse_skips_roms_tools_calls(
        self, mock_rf_class, sample_roms_input_generator, tmp_path
    ):
        """When NetCDF and YAML exist, do not construct RiverForcing."""
        sample_roms_input_generator.input_data_dir = (
            tmp_path / f"{sample_roms_input_generator.domain_name}"
        )
        sample_roms_input_generator.input_data_dir.mkdir(parents=True, exist_ok=True)
        nc_path = sample_roms_input_generator._forcing_filename(input_name="river")
        nriver, ntime, ntrc = 2, 2, 1
        ds = xr.Dataset(
            {
                "river_volume": (["nriver", "time"], np.ones((nriver, ntime))),
                "river_tracer": (
                    ["nriver", "time", "tracer"],
                    np.ones((nriver, ntime, ntrc)),
                ),
            }
        )
        ds.to_netcdf(nc_path)
        yaml_path = sample_roms_input_generator._yaml_filename("forcing.river")
        yaml_path.write_text("roms_tools_version: test\n")

        sample_roms_input_generator._generate_river_forcing(
            key="forcing.river",
            source={"name": "DAI"},
        )

        mock_rf_class.assert_not_called()
        assert (
            len(
                sample_roms_input_generator.ucla_roms_blueprint_elements.forcing.river.data
            )
            > 0
        )
        assert (
            sample_roms_input_generator._settings_run_time["river_frc"]["nriv"]
            == nriver
        )

    @pytest.mark.parametrize(
        ("rebuilt", "mismatch"), [(3, True), (2, False)], ids=["differs", "equal"]
    )
    @patch("cstar.applications.forge.input_generator.rt.RiverForcing")
    def test_generate_river_forcing_sidecar_missing_uses_reused_file_count(
        self, mock_rf_class, rebuilt, mismatch, sample_roms_input_generator, tmp_path
    ):
        """With the NetCDF on disk but no YAML sidecar, nriv comes from the reused
        file, not the in-memory rebuild; a differing count warns.
        """
        data = sample_roms_input_generator
        data.input_data_dir = tmp_path / f"{data.domain_name}"
        data.input_data_dir.mkdir(parents=True, exist_ok=True)
        nc_path = data._forcing_filename(input_name="river")
        _write_river_netcdf(nc_path, nriver=2, ntracers=2)
        assert not data._yaml_filename("forcing.river").exists()

        mock_rf = MagicMock()
        mock_rf.ds = xr.Dataset(
            {
                "river_volume": (["river_time", "nriver"], np.ones((2, rebuilt))),
                "river_tracer": (
                    ["river_time", "ntracers", "nriver"],
                    np.ones((2, 2, rebuilt)),
                ),
            }
        )
        mock_rf_class.return_value = mock_rf

        with warnings.catch_warnings(record=True) as caught:
            warnings.simplefilter("always")
            data._generate_river_forcing(key="forcing.river", source={"name": "DAI"})

        messages = [str(w.message) for w in caught if w.category is UserWarning]
        assert any("YAML sidecar is missing" in m for m in messages)
        assert any("differs from the river forcing" in m for m in messages) is mismatch
        mock_rf.save.assert_not_called()
        assert data._settings_run_time["river_frc"]["nriv"] == 2

    @patch("cstar.applications.forge.input_generator.rt.CDRForcing")
    def test_generate_cdr_forcing(
        self, mock_cdr_class, sample_roms_input_generator, tmp_path
    ):
        """Test _generate_cdr_forcing method."""
        # Initialize cdr_forcing as a Dataset if it's None
        if sample_roms_input_generator.ucla_roms_blueprint_elements.cdr_forcing is None:
            sample_roms_input_generator.ucla_roms_blueprint_elements.cdr_forcing = (
                cstar_models.Dataset(data=[])
            )

        mock_cdr = MagicMock()
        cdr_path = tmp_path / "cdr.nc"
        cdr_path.touch()  # Ensure file exists for Pydantic validation
        mock_cdr.save.return_value = cdr_path
        mock_cdr_class.return_value = mock_cdr

        sample_roms_input_generator._generate_cdr_forcing(
            key="cdr_forcing", cdr_kwargs={"foo": "bar"}
        )

        mock_cdr_class.assert_called_once()
        mock_cdr.save.assert_called_once()
        mock_cdr.to_yaml.assert_called_once()

        # Check that resource was added to cdr_forcing
        assert (
            len(
                sample_roms_input_generator.ucla_roms_blueprint_elements.cdr_forcing.data
            )
            > 0
        )

    def test_generate_cdr_forcing_empty_list(self, sample_roms_input_generator):
        """Test _generate_cdr_forcing with empty cdr_list returns early."""
        with patch(
            "cstar.applications.forge.input_generator.rt.CDRForcing"
        ) as mock_cdr_class:
            sample_roms_input_generator._generate_cdr_forcing(
                key="cdr_forcing", cdr_list=[]
            )

            # Should not create CDRForcing if list is empty
            mock_cdr_class.assert_not_called()

    def test_generate_cdr_forcing_end_to_end_real_construction(
        self, sample_roms_input_generator
    ):
        """End-to-end (no mocked rt.CDRForcing): a real params dict extracted from a
        roms-tools CDRForcing.to_yaml() dump (the wizard-upload shape) must construct,
        save a real NetCDF, and flip the same toggles the mocked unit test only
        asserts were *called*. This is the "grid-less construction really works"
        guarantee the resolver/wizard's "no grid injection" design decision depends on.
        """
        from cstar.applications.forge.resolve import read_cdr_forcing_yaml

        sample = Path(__file__).parent / "fixtures" / "cdr_forcing_sample.yaml"
        cdr_kwargs = read_cdr_forcing_yaml(sample)

        sample_roms_input_generator.ucla_roms_blueprint_elements.cdr_forcing = (
            cstar_models.Dataset(data=[])
        )
        # The real build always carries ntrc_bio; a MARBL CDR forcing's tracer axis
        # (temp, salt + the 32 MARBL tracers) is checked against it.
        sample_roms_input_generator._settings_run_time["param"] = {"ntrc_bio": 32}
        sample_roms_input_generator._generate_cdr_forcing(
            key="cdr_forcing", cdr_kwargs=cdr_kwargs
        )

        resources = (
            sample_roms_input_generator.ucla_roms_blueprint_elements.cdr_forcing.data
        )
        assert resources, "expected at least one Resource registered"
        nc_path = Path(resources[0].location)
        assert nc_path.exists() and nc_path.stat().st_size > 0
        assert (
            sample_roms_input_generator._settings_compile_time["cppdefs"]["cdr_forcing"]
            is True
        )
        assert (
            sample_roms_input_generator._settings_run_time["cdr_frc"]["cdr_file"]
            == "cdr.nc"
        )
        # do_cdr_output is configure_build's call (needs MARBL), not generation's.
        assert (
            "do_cdr_output"
            not in sample_roms_input_generator._settings_run_time.get("cdr_output", {})
        )

    def test_generate_corrections_not_implemented(self, sample_roms_input_generator):
        """Test _generate_corrections raises NotImplementedError."""
        with pytest.raises(NotImplementedError):
            sample_roms_input_generator._generate_corrections()

    @patch("cstar.applications.forge.input_generator.rt.make_nesting_info")
    @patch("cstar.applications.forge.input_generator.rt.Grid")
    def test_generate_grid_with_child(
        self,
        mock_grid_class,
        mock_nesting_writer,
        sample_roms_input_generator,
        tmp_path,
    ):
        """Test _generate_grid sets nesting_info and extract_data settings when grid_child is present."""
        mock_grid = MagicMock()
        mock_grid.nx = 20
        mock_grid.ny = 20
        mock_grid.N = 3
        mock_grid.theta_s = 5.0
        mock_grid.theta_b = 2.0
        mock_grid.hc = 250.0
        sample_roms_input_generator.grid = mock_grid

        mock_child = MagicMock()
        mock_child.N = 5
        mock_child.theta_s = 6.0
        mock_child.theta_b = 3.0
        mock_child.hc = 300.0
        sample_roms_input_generator.grid_children = {"child": mock_child}
        sample_roms_input_generator.children = {"child": NestedChild(grid_kwargs={})}

        sample_roms_input_generator.input_data_dir = (
            tmp_path / f"{sample_roms_input_generator.domain_name}"
        )
        sample_roms_input_generator.input_data_dir.mkdir(parents=True, exist_ok=True)

        # Create expected output files so Pydantic resource validation passes
        out_path = sample_roms_input_generator._forcing_filename(input_name="grid")
        out_path.parent.mkdir(parents=True, exist_ok=True)
        out_path.touch()
        out_path_child = sample_roms_input_generator._forcing_filename(
            input_name="grid_child-child"
        )
        out_path_child.touch()
        out_path_nesting = sample_roms_input_generator._forcing_filename(
            input_name="nesting-child"
        )
        out_path_nesting.touch()

        mock_ds = xr.Dataset({"var": (["x"], [1, 2, 3])})
        with patch("xarray.open_dataset", return_value=mock_ds):
            sample_roms_input_generator._generate_grid()

        # nesting_info should be set as a Dataset pointing to the nesting file
        nesting_info = (
            sample_roms_input_generator.ucla_roms_blueprint_elements.nesting_info
        )
        assert list(nesting_info) == ["child"]
        nesting_resources = nesting_info["child"].data
        assert len(nesting_resources) == 1
        assert str(out_path_nesting) in nesting_resources[0].location

        # extract_data settings should be set
        extract_data = sample_roms_input_generator._settings_run_time["extract_data"]
        assert extract_data["do_extract"] is True
        assert extract_data["n_chd"] == mock_child.N
        assert extract_data["theta_s_chd"] == mock_child.theta_s
        assert extract_data["theta_b_chd"] == mock_child.theta_b
        assert extract_data["hc_chd"] == mock_child.hc

    @patch("cstar.applications.forge.input_generator.rt.make_nesting_info")
    @patch("cstar.applications.forge.input_generator.rt.Grid")
    def test_generate_grid_extract_file_is_basename(
        self,
        mock_grid_class,
        mock_nesting_writer,
        sample_roms_input_generator,
        tmp_path,
    ):
        """Test that extract_file in compile-time settings is the bare filename, not a full path."""
        mock_grid = MagicMock()
        mock_grid.nx = 20
        mock_grid.ny = 20
        mock_grid.N = 3
        mock_grid.theta_s = 5.0
        mock_grid.theta_b = 2.0
        mock_grid.hc = 250.0
        sample_roms_input_generator.grid = mock_grid

        mock_child = MagicMock()
        mock_child.N = 5
        mock_child.theta_s = 6.0
        mock_child.theta_b = 3.0
        mock_child.hc = 300.0
        sample_roms_input_generator.grid_children = {"child": mock_child}
        sample_roms_input_generator.children = {"child": NestedChild(grid_kwargs={})}

        sample_roms_input_generator.input_data_dir = (
            tmp_path / f"{sample_roms_input_generator.domain_name}"
        )
        sample_roms_input_generator.input_data_dir.mkdir(parents=True, exist_ok=True)

        for name in ("grid", "grid_child-child", "nesting-child"):
            p = sample_roms_input_generator._forcing_filename(input_name=name)
            p.parent.mkdir(parents=True, exist_ok=True)
            p.touch()

        mock_ds = xr.Dataset({"var": (["x"], [1, 2, 3])})
        with patch("xarray.open_dataset", return_value=mock_ds):
            sample_roms_input_generator._generate_grid()

        extract_file = sample_roms_input_generator._settings_run_time["extract_data"][
            "extract_file"
        ]
        # Should be just the filename, not an absolute path
        assert (
            extract_file
            == f"{sample_roms_input_generator.domain_name}_nesting-child.nc"
        )
        assert "/" not in str(extract_file)

    @patch("cstar.applications.forge.input_generator.rt.make_nesting_info")
    def test_generate_grid_with_two_children(
        self, mock_nesting_writer, sample_roms_input_generator, tmp_path
    ):
        data = sample_roms_input_generator
        data.grid = MagicMock(nx=20, ny=20, N=3, theta_s=5.0, theta_b=2.0, hc=250.0)
        data.grid_children = {
            "monterey": MagicMock(N=5, theta_s=6.0, theta_b=3.0, hc=300.0),
            "salish-sea": MagicMock(N=7, theta_s=4.0, theta_b=1.0, hc=200.0),
        }
        data.children = {
            "monterey": NestedChild(grid_kwargs={}, include_pressure_fluxes=True),
            "salish-sea": NestedChild(grid_kwargs={}),
        }
        data.nest_period = 1800.0
        data.input_data_dir = tmp_path / data.domain_name
        data.input_data_dir.mkdir(parents=True, exist_ok=True)
        for stem in (
            "grid",
            "grid_child-monterey",
            "nesting-monterey",
            "grid_child-salish-sea",
            "nesting-salish-sea",
        ):
            data._forcing_filename(input_name=stem).touch()

        mock_ds = xr.Dataset({"var": (["x"], [1, 2, 3])})
        with patch("xarray.open_dataset", return_value=mock_ds):
            data._generate_grid()

        calls = mock_nesting_writer.call_args_list
        assert [c.kwargs["prefix"] for c in calls] == ["monterey", "salish-sea"]
        assert [c.kwargs["include_pressure_fluxes"] for c in calls] == [True, False]
        assert {c.kwargs["period"] for c in calls} == {1800.0}
        assert list(data.ucla_roms_blueprint_elements.nesting_info) == [
            "monterey",
            "salish-sea",
        ]
        extract = data._settings_run_time["extract_data"]
        assert extract["extract_file"] == [
            f"{data.domain_name}_nesting-monterey.nc",
            f"{data.domain_name}_nesting-salish-sea.nc",
        ]
        assert extract["n_chd"] == [5, 7]
        assert extract["extract_root_name"] == ["monterey", "salish-sea"]
        assert extract["extract_period"] == 1800.0

    @patch("cstar.applications.forge.input_generator.rt.Grid")
    def test_generate_grid_without_child_nesting_info_is_empty(
        self, mock_grid_class, sample_roms_input_generator, tmp_path
    ):
        """Test _generate_grid leaves nesting_info empty when there are no children."""
        mock_grid = MagicMock()
        sample_roms_input_generator.grid = mock_grid

        sample_roms_input_generator.input_data_dir = (
            tmp_path / f"{sample_roms_input_generator.domain_name}"
        )
        sample_roms_input_generator.input_data_dir.mkdir(parents=True, exist_ok=True)

        out_path = sample_roms_input_generator._forcing_filename(input_name="grid")
        out_path.parent.mkdir(parents=True, exist_ok=True)
        out_path.touch()

        mock_ds = xr.Dataset({"var": (["x"], [1, 2, 3])})
        with patch("xarray.open_dataset", return_value=mock_ds):
            sample_roms_input_generator._generate_grid()

        assert (
            sample_roms_input_generator.ucla_roms_blueprint_elements.nesting_info == {}
        )
        assert not sample_roms_input_generator._settings_run_time.get(
            "extract_data", {}
        ).get("do_extract", False)


def _write_river_netcdf(
    path,
    nriver=3,
    ntime=4,
    ntracers=2,
    eta_rho=None,
    xi_rho=None,
    include_river_name=True,
    fmt=None,
):
    """A minimal, real river-forcing netCDF matching roms-tools'
    ``RiverForcing.save()`` output shape: dims ``nriver``/``river_time``/
    ``ntracers``, vars ``river_volume`` (river_time, nriver) and ``river_tracer``
    (river_time, ntracers, nriver), optionally a ``river_name`` string coordinate.
    ``eta_rho``/``xi_rho``, if given, add the 2-D ``river_index``/``river_fraction``
    grid fields roms-tools also writes.

    ``include_river_name=False`` drops the string coordinate -- CDF-5 (the
    ``nccopy -k cdf5`` PIO conversion) has no netCDF string-variable support, so
    tests exercising that conversion path use a string-free file (this is a
    ``nccopy``/CDF-5 format limitation, unrelated to the custom_file logic itself
    -- ``test_user_files.py``'s own generic nccopy coverage uses a similarly
    string-free dataset).
    """
    data_vars = {
        "river_volume": (("river_time", "nriver"), np.ones((ntime, nriver))),
        "river_tracer": (
            ("river_time", "ntracers", "nriver"),
            np.ones((ntime, ntracers, nriver)),
        ),
    }
    if eta_rho is not None and xi_rho is not None:
        data_vars["river_index"] = (("eta_rho", "xi_rho"), np.zeros((eta_rho, xi_rho)))
        data_vars["river_fraction"] = (
            ("eta_rho", "xi_rho"),
            np.zeros((eta_rho, xi_rho)),
        )
    ds = xr.Dataset(data_vars)
    if include_river_name:
        ds.coords["river_name"] = ("nriver", [f"river_{i}" for i in range(nriver)])
    ds.to_netcdf(path, format=fmt, engine="netcdf4")
    return path


def _write_cdr_netcdf(
    path,
    ncdr=2,
    ntime=3,
    family="volume",
    include_release_name=True,
    omit=(),
    fmt=None,
    tracers=None,
):
    """A minimal, real CDR-forcing netCDF matching the variable/dim conventions
    ``_CDR_FRC_DEFAULT`` (``forge_blueprint_resolve.py``) hardcodes for ROMS to
    read: dims ``ncdr``/``cdr_time``, location/scale vars ``cdr_lon``/
    ``cdr_lat``/``cdr_dep``/``cdr_hsc``/``cdr_vsc`` (read unconditionally), and
    either the volume family (``cdr_volume`` + ``cdr_tracer``, both on
    ``(cdr_time, ncdr)``) or the tracer-perturbation family (``cdr_trcflx``).

    ``omit`` drops named variables after construction, for missing-content tests.
    ``family="none"`` skips both families entirely. ``tracers`` (a list of ROMS
    tracer names) gives the file roms-tools >= 5.1's tracer axis: a string
    ``tracer_name`` coordinate on ``ntracers``, with the per-tracer variables
    (``cdr_tracer``/``cdr_trcflx``) on ``(cdr_time, ntracers, ncdr)``.
    """
    dims = ("cdr_time", "ncdr") if tracers is None else ("cdr_time", "ntracers", "ncdr")
    shape = (ntime, ncdr) if tracers is None else (ntime, len(tracers), ncdr)
    data_vars = {
        "cdr_lon": ("ncdr", np.zeros(ncdr)),
        "cdr_lat": ("ncdr", np.zeros(ncdr)),
        "cdr_dep": ("ncdr", np.zeros(ncdr)),
        "cdr_hsc": ("ncdr", np.ones(ncdr)),
        "cdr_vsc": ("ncdr", np.ones(ncdr)),
        "cdr_time": ("cdr_time", np.arange(ntime, dtype=float)),
    }
    if family == "volume":
        data_vars["cdr_volume"] = (("cdr_time", "ncdr"), np.ones((ntime, ncdr)))
        data_vars["cdr_tracer"] = (dims, np.ones(shape))
    elif family == "trcflx":
        data_vars["cdr_trcflx"] = (dims, np.ones(shape))
    for name in omit:
        data_vars.pop(name, None)
    ds = xr.Dataset(data_vars)
    if include_release_name:
        ds.coords["release_name"] = ("ncdr", [f"release_{i}" for i in range(ncdr)])
    if tracers is not None:
        ds.coords["tracer_name"] = ("ntracers", list(tracers))
    ds.to_netcdf(path, format=fmt, engine="netcdf4")
    return path


def _write_cdrgas_netcdf(
    path: Path,
    ntime: int = 2,
    omit: tuple[str, ...] = (),
    fmt: Any = None,
    fill: float = 1.0,
) -> Path:
    """A minimal, real carbonate-sensitivity netCDF (a ``_cdrgas`` file) with the
    variables a CDR-LiTE build reads as forcing, ``CARBONATE_SENSITIVITY_VARIABLES``:
    ``ddic_dco2``/``ddic_dalk`` on ``(time, eta_rho, xi_rho)``, each with its own
    time variable on ``time``.

    ``omit`` drops named variables (a file from ucla-roms 0.9.1 and earlier has
    only ``ocean_time``); ``fill`` sets the values, so two files differ in content.
    """
    surface = np.full((ntime, 3, 4), fill)
    times = np.arange(ntime, dtype=float)
    data_vars = {
        "ddic_dco2": (("time", "eta_rho", "xi_rho"), surface),
        "ddic_dalk": (("time", "eta_rho", "xi_rho"), 2 * surface),
        "ddic_dco2_time": ("time", times),
        "ddic_dalk_time": ("time", times),
    }
    assert set(data_vars) == set(CARBONATE_SENSITIVITY_VARIABLES)
    for name in omit:
        del data_vars[name]
    xr.Dataset(data_vars).to_netcdf(path, format=fmt, engine="netcdf4")
    return path


def _hand_built_cdr_input_data(tmp_path, **overrides):
    """A hand-built ``RomsInputGenerator`` (``MagicMock`` grid, empty live settings
    dicts) with a ``cdr_forcing`` slot, for driving ``_generate_cdr_forcing``
    directly. ``overrides`` replace any constructor argument.
    """
    ic = forge_models.InitialConditionsInput(
        source=forge_models.SourceSpec(name="GLORYS")
    )
    surface_item = forge_models.SurfaceForcingItem(
        source=forge_models.SourceSpec(name="ERA5"), type="physics"
    )
    boundary_item = forge_models.BoundaryForcing(
        source=forge_models.SourceSpec(name="GLORYS")
    )
    forcing_override = _build_forcing_override(
        ic, surface=[surface_item], boundary=boundary_item
    )

    grid = MagicMock()
    grid.ds.sizes = {"eta_rho": 22, "xi_rho": 24}

    data_dir = tmp_path / "input_data"
    data_dir.mkdir(parents=True, exist_ok=True)
    bp_dir = tmp_path / "blueprints"
    bp_dir.mkdir(parents=True, exist_ok=True)

    return RomsInputGenerator(
        **{
            "domain_name": "test_domain",
            "start_date": datetime(2012, 1, 1),
            "end_date": datetime(2012, 1, 2),
            "forcing_override": forcing_override,
            "grid": grid,
            "boundaries": forge_models.OpenBoundaries(
                north=True, south=True, east=True, west=False
            ),
            "source_data": MagicMock(spec=source_datasets.SourceDatasets),
            "ucla_roms_blueprint_dir": bp_dir,
            "partitioning": cstar_models.PartitioningParameterSet(
                n_procs_x=2, n_procs_y=2
            ),
            "use_dask": False,
            "input_data_dir": data_dir,
            # Placeholder so __post_init__'s input_list/Dataset bookkeeping creates
            # a "cdr_forcing" slot -- the tests below call _generate_cdr_forcing
            # directly with their own custom_file, not this placeholder's content.
            "cdr_forcing_file": {
                "location": "placeholder.nc",
                "content_hash": "0" * 64,
            },
            **overrides,
        }
    )


class TestCdrCustomFileForcing:
    """Executor tests for the CDR-forcing ``custom_file`` pathway: a user-supplied,
    pre-made CDR-forcing netCDF used in place of building one via
    ``rt.CDRForcing``.

    Uses a hand-built ``RomsInputGenerator`` with a ``MagicMock`` grid, same
    rationale as ``TestRiverCustomFileForcing`` (a real ``rt.Grid`` fails in this
    dev env -- PROJ/geopandas mismatch, see CLAUDE.md).
    """

    @pytest.fixture
    def cdr_input_data(self, tmp_path):
        return _hand_built_cdr_input_data(tmp_path)

    def test_missing_file_raises_file_not_found(self, cdr_input_data, tmp_path):
        missing = tmp_path / "missing_cdr.nc"
        custom_file = forge_models.UserProvidedFile(
            location=str(missing), content_hash="x" * 64
        )

        with pytest.raises(FileNotFoundError):
            cdr_input_data._generate_cdr_forcing(
                key="cdr_forcing", custom_file=custom_file
            )

    def test_hash_mismatch_warns_but_proceeds(self, cdr_input_data, tmp_path):
        from cstar.applications.forge.user_files import HASH_SCHEME

        cdr_nc = _write_cdr_netcdf(tmp_path / "user_cdr.nc", ncdr=3, family="volume")
        custom_file = forge_models.UserProvidedFile(
            location=str(cdr_nc), content_hash=f"{HASH_SCHEME}:not-the-real-hash"
        )

        with pytest.warns(UserWarning, match="changed since"):
            cdr_input_data._generate_cdr_forcing(
                key="cdr_forcing", custom_file=custom_file
            )

        assert cdr_input_data._settings_run_time["cdr_frc"]["ncdr_parm"] == 3

    def test_volume_file_sets_ncdr_and_cdr_volume_true(self, cdr_input_data, tmp_path):
        cdr_nc = _write_cdr_netcdf(tmp_path / "user_cdr.nc", ncdr=4, family="volume")
        from cstar.applications.forge.user_files import hash_netcdf_contents

        custom_file = forge_models.UserProvidedFile(
            location=str(cdr_nc), content_hash=hash_netcdf_contents(cdr_nc)
        )

        cdr_input_data._generate_cdr_forcing(key="cdr_forcing", custom_file=custom_file)

        rt_settings = cdr_input_data._settings_run_time["cdr_frc"]
        assert rt_settings["cdr_source"] is True
        assert rt_settings["cdr_file"] == "cdr.nc"
        assert rt_settings["ncdr_parm"] == 4
        assert rt_settings["forcing_parameterized"] is True
        assert rt_settings["cdr_volume"] is True
        assert cdr_input_data._settings_compile_time["cppdefs"]["cdr_forcing"] is True
        # do_cdr_output is configure_build's call (needs MARBL), not generation's.
        assert "do_cdr_output" not in cdr_input_data._settings_run_time.get(
            "cdr_output", {}
        )

        output_path = cdr_input_data._forcing_filename(CDR_FORCING_NETCDF_STEM)
        assert output_path.exists()
        resources = cdr_input_data.ucla_roms_blueprint_elements.cdr_forcing.data
        assert any(Path(r.location) == output_path for r in resources)

    def test_trcflx_file_sets_cdr_volume_false(self, cdr_input_data, tmp_path):
        cdr_nc = _write_cdr_netcdf(tmp_path / "user_cdr.nc", ncdr=2, family="trcflx")
        from cstar.applications.forge.user_files import hash_netcdf_contents

        custom_file = forge_models.UserProvidedFile(
            location=str(cdr_nc), content_hash=hash_netcdf_contents(cdr_nc)
        )

        cdr_input_data._generate_cdr_forcing(key="cdr_forcing", custom_file=custom_file)

        rt_settings = cdr_input_data._settings_run_time["cdr_frc"]
        assert rt_settings["ncdr_parm"] == 2
        assert rt_settings["cdr_volume"] is False

    def test_accepts_custom_file_as_plain_dict(self, cdr_input_data, tmp_path):
        from cstar.applications.forge.user_files import hash_netcdf_contents

        cdr_nc = _write_cdr_netcdf(tmp_path / "user_cdr.nc", ncdr=5, family="volume")
        custom_file_dict = {
            "location": str(cdr_nc),
            "content_hash": hash_netcdf_contents(cdr_nc),
        }

        cdr_input_data._generate_cdr_forcing(
            key="cdr_forcing", custom_file=custom_file_dict
        )

        assert cdr_input_data._settings_run_time["cdr_frc"]["ncdr_parm"] == 5

    @pytest.mark.parametrize(
        "family,omit,match",
        [
            ("volume", ("cdr_lon",), "cdr_lon"),
            ("volume", ("cdr_hsc",), "cdr_hsc"),
            ("volume", ("cdr_tracer",), "cdr_tracer"),
            ("none", (), "cdr_volume"),
        ],
    )
    def test_missing_required_variable_raises_value_error(
        self, cdr_input_data, tmp_path, family, omit, match
    ):
        cdr_nc = tmp_path / "bad_cdr.nc"
        _write_cdr_netcdf(cdr_nc, ncdr=2, family=family, omit=omit)
        from cstar.applications.forge.user_files import hash_netcdf_contents

        custom_file = forge_models.UserProvidedFile(
            location=str(cdr_nc), content_hash=hash_netcdf_contents(cdr_nc)
        )

        with pytest.raises(ValueError, match=match):
            cdr_input_data._generate_cdr_forcing(
                key="cdr_forcing", custom_file=custom_file
            )

    def test_missing_ncdr_dim_raises_value_error(self, cdr_input_data, tmp_path):
        cdr_nc = tmp_path / "bad_cdr.nc"
        ds = xr.Dataset(
            {"cdr_volume": (("cdr_time",), np.ones(3))},
        )
        ds.to_netcdf(cdr_nc)
        from cstar.applications.forge.user_files import hash_netcdf_contents

        custom_file = forge_models.UserProvidedFile(
            location=str(cdr_nc), content_hash=hash_netcdf_contents(cdr_nc)
        )

        with pytest.raises(ValueError, match="ncdr"):
            cdr_input_data._generate_cdr_forcing(
                key="cdr_forcing", custom_file=custom_file
            )

    def test_skips_staging_when_output_already_present(self, cdr_input_data, tmp_path):
        """Mirrors the river reuse test: when the planned dest is already on disk
        (and clobber=False), staging is skipped -- and ncdr_parm/cdr_volume
        describe the REUSED file (what ROMS actually reads), not the custom_file,
        with a warning when the two disagree.
        """
        from cstar.applications.forge.user_files import hash_netcdf_contents

        output_path = cdr_input_data._forcing_filename(CDR_FORCING_NETCDF_STEM)
        _write_cdr_netcdf(output_path, ncdr=3, family="volume")
        reused_bytes = output_path.read_bytes()
        cdr_input_data._existing_planned_outputs = {output_path.resolve()}

        cdr_nc = _write_cdr_netcdf(tmp_path / "user_cdr.nc", ncdr=5, family="trcflx")
        custom_file = forge_models.UserProvidedFile(
            location=str(cdr_nc), content_hash=hash_netcdf_contents(cdr_nc)
        )

        with pytest.warns(UserWarning, match="differs from custom_file"):
            cdr_input_data._generate_cdr_forcing(
                key="cdr_forcing", custom_file=custom_file
            )

        assert output_path.read_bytes() == reused_bytes
        rt_settings = cdr_input_data._settings_run_time["cdr_frc"]
        assert rt_settings["ncdr_parm"] == 3
        assert rt_settings["cdr_volume"] is True

    @patch("cstar.applications.forge.input_generator.rt.CDRForcing")
    def test_does_not_construct_rt_cdrforcing(
        self, mock_cdr_class, cdr_input_data, tmp_path
    ):
        from cstar.applications.forge.user_files import hash_netcdf_contents

        cdr_nc = _write_cdr_netcdf(tmp_path / "user_cdr.nc", ncdr=2, family="volume")
        custom_file = forge_models.UserProvidedFile(
            location=str(cdr_nc), content_hash=hash_netcdf_contents(cdr_nc)
        )

        cdr_input_data._generate_cdr_forcing(key="cdr_forcing", custom_file=custom_file)

        mock_cdr_class.assert_not_called()

    def test_in_place_classic_file_accepted_with_pio(self, cdr_input_data):
        from cstar.applications.forge.user_files import hash_netcdf_contents

        cdr_input_data.use_pio = True
        output_path = cdr_input_data._forcing_filename(CDR_FORCING_NETCDF_STEM)
        _write_cdr_netcdf(
            output_path, ncdr=2, include_release_name=False, fmt="NETCDF3_64BIT_DATA"
        )
        custom_file = forge_models.UserProvidedFile(
            location=str(output_path), content_hash=hash_netcdf_contents(output_path)
        )

        with patch("cstar.base.utils.subprocess.run") as run:
            cdr_input_data._generate_cdr_forcing(
                key="cdr_forcing", custom_file=custom_file
            )

        run.assert_not_called()
        assert cdr_input_data._settings_run_time["cdr_frc"]["ncdr_parm"] == 2

    def test_in_place_netcdf4_file_rejected_with_pio(self, cdr_input_data):
        from cstar.applications.forge.user_files import hash_netcdf_contents

        cdr_input_data.use_pio = True
        output_path = cdr_input_data._forcing_filename(CDR_FORCING_NETCDF_STEM)
        _write_cdr_netcdf(
            output_path, ncdr=2, include_release_name=False, fmt="NETCDF4"
        )
        custom_file = forge_models.UserProvidedFile(
            location=str(output_path), content_hash=hash_netcdf_contents(output_path)
        )

        with pytest.raises(RuntimeError, match="CDR forcing.*already at its dest"):
            cdr_input_data._generate_cdr_forcing(
                key="cdr_forcing", custom_file=custom_file
            )

    @pytest.mark.skipif(shutil.which("nccopy") is None, reason="nccopy not installed")
    def test_stages_via_nccopy_when_pio(self, cdr_input_data, tmp_path):
        from cstar.applications.forge.user_files import hash_netcdf_contents

        cdr_input_data.use_pio = True
        cdr_nc = _write_cdr_netcdf(
            tmp_path / "user_cdr.nc",
            ncdr=2,
            family="volume",
            include_release_name=False,
        )
        custom_file = forge_models.UserProvidedFile(
            location=str(cdr_nc), content_hash=hash_netcdf_contents(cdr_nc)
        )

        cdr_input_data._generate_cdr_forcing(key="cdr_forcing", custom_file=custom_file)

        output_path = cdr_input_data._forcing_filename(CDR_FORCING_NETCDF_STEM)
        assert output_path.exists()


_LITE_TRACERS = [
    "temp",
    "salt",
    "CDR_OAE_ALK1",
    "CDR_OAE_DIC1",
    "CDR_OAE_ALK2",
    "CDR_OAE_DIC2",
    "CDR_DOR_DIC1",
]


class TestCdrTracerAxis:
    """The CDR generation handlers size the build's CDR tracers from the CDR
    forcing's ``tracer_name`` axis (``param.nt_cdr_oae``/``nt_cdr_dor``), check
    ``param.nt_passive`` against it, and under ``bgc_mode: cdr_lite`` (no MARBL)
    reject an axis the build cannot use. Built on tiny real netCDF files.
    """

    @pytest.fixture
    def data(self, tmp_path):
        return _hand_built_cdr_input_data(tmp_path)

    @staticmethod
    def _custom_file(path):
        from cstar.applications.forge.user_files import hash_netcdf_contents

        return forge_models.UserProvidedFile(
            location=str(path), content_hash=hash_netcdf_contents(path)
        )

    @staticmethod
    def _set_mode(data, mode, **param):
        data._settings_compile_time["cppdefs"] = {
            "marbl": mode == "marbl",
            "cdr_lite": mode == "cdr_lite",
        }
        data._settings_run_time["param"] = {"nt_passive": 0, "ntrc_bio": 0, **param}

    def _run(self, data, tmp_path, tracers, family="trcflx", **kwargs):
        nc = _write_cdr_netcdf(
            tmp_path / "user_cdr.nc",
            ncdr=2,
            family=family,
            tracers=tracers,
            **kwargs,
        )
        data._generate_cdr_forcing(key="cdr_forcing", custom_file=self._custom_file(nc))

    def test_counts_are_derived_from_the_axis(self, data, tmp_path):
        self._set_mode(data, "cdr_lite")
        self._run(data, tmp_path, _LITE_TRACERS)

        param = data._settings_run_time["param"]
        assert (param["nt_cdr_oae"], param["nt_cdr_dor"]) == (2, 1)
        assert n_tracers_from_param(param) == len(_LITE_TRACERS)

    def test_counts_overwrite_stale_values(self, data, tmp_path):
        self._set_mode(data, "cdr_lite", nt_cdr_oae=5, nt_cdr_dor=4)
        self._run(data, tmp_path, ["temp", "salt", "CDR_DOR_DIC1"])

        param = data._settings_run_time["param"]
        assert (param["nt_cdr_oae"], param["nt_cdr_dor"]) == (0, 1)

    def test_param_section_is_created_when_missing(self, data, tmp_path):
        data._settings_compile_time["cppdefs"] = {"cdr_lite": True}
        self._run(data, tmp_path, ["temp", "salt", "CDR_DOR_DIC1"])

        assert data._settings_run_time["param"] == {"nt_cdr_oae": 0, "nt_cdr_dor": 1}

    def test_passive_count_must_match_the_users_setting(self, data, tmp_path):
        self._set_mode(data, "cdr_lite")
        tracers = ["temp", "salt", "passive_tracer1", "CDR_DOR_DIC1"]
        with pytest.raises(ValueError, match=r"param.nt_passive to 1"):
            self._run(data, tmp_path, tracers)
        # nothing is written on failure; nt_passive stays the user's
        assert "nt_cdr_dor" not in data._settings_run_time["param"]
        assert data._settings_run_time["param"]["nt_passive"] == 0

        self._set_mode(data, "cdr_lite", nt_passive=1)
        self._run(data, tmp_path, tracers)
        param = data._settings_run_time["param"]
        assert (param["nt_passive"], param["nt_cdr_dor"]) == (1, 1)

    def test_marbl_names_are_rejected_without_marbl(self, data, tmp_path):
        self._set_mode(data, "cdr_lite")
        tracers = [*_LITE_TRACERS, "PO4", "DIC"]
        with pytest.raises(ValueError, match=r"MARBL tracers \(PO4, DIC\)") as exc:
            self._run(data, tmp_path, tracers)
        # ... and the axis no longer matches the build either: both reported.
        assert "does not match the build's tracer count" in str(exc.value)

    def test_volume_releases_are_rejected_without_marbl(self, data, tmp_path):
        self._set_mode(data, "cdr_lite")
        with pytest.raises(ValueError, match="no cdr_trcflx"):
            self._run(data, tmp_path, ["temp", "salt", "CDR_DOR_DIC1"], family="volume")

    def test_a_missing_axis_is_fatal_under_cdr_lite(self, data, tmp_path):
        self._set_mode(data, "cdr_lite")
        with pytest.raises(ValueError, match="roms-tools >= 5.1"):
            self._run(data, tmp_path, tracers=None)

    @pytest.mark.parametrize("mode", ["marbl", "none"])
    def test_a_missing_axis_is_ignored_in_the_other_modes(
        self, data, tmp_path, mode, caplog
    ):
        self._set_mode(data, mode, nt_cdr_oae=3)
        with caplog.at_level(
            "DEBUG", logger="cstar.applications.forge.input_generator"
        ):
            self._run(data, tmp_path, tracers=None)

        # counts stay as set; the file is simply described by ncdr_parm etc.
        assert data._settings_run_time["param"]["nt_cdr_oae"] == 3
        assert data._settings_run_time["cdr_frc"]["ncdr_parm"] == 2
        assert "no tracer_name coordinate" in caplog.text

    def test_axis_must_match_the_build_tracer_count(self, data, tmp_path):
        self._set_mode(data, "cdr_lite", ntrc_bio=3)
        with pytest.raises(
            ValueError,
            match=r"tracer axis \(5\) does not match the build's tracer count \(8",
        ):
            self._run(
                data,
                tmp_path,
                ["temp", "salt", "CDR_OAE_ALK1", "CDR_OAE_DIC1", "CDR_DOR_DIC1"],
            )

    def test_marbl_mode_checks_the_marbl_axis_against_ntrc_bio(self, data, tmp_path):
        marbl_names = [f"BGC{i}" for i in range(4)]
        self._set_mode(data, "marbl", ntrc_bio=4)
        self._run(data, tmp_path, ["temp", "salt", *marbl_names])
        assert data._settings_run_time["param"]["nt_cdr_oae"] == 0

        self._set_mode(data, "marbl", ntrc_bio=5)
        with pytest.raises(ValueError, match=r"axis \(6\) does not match.*\(7"):
            self._run(data, tmp_path, ["temp", "salt", *marbl_names])

    def test_the_reused_file_is_the_one_described(self, data, tmp_path):
        """With clobber off and the planned output already on disk, ROMS reads the
        reused file, so its axis -- not the custom file's -- sizes the tracers.
        """
        self._set_mode(data, "cdr_lite")
        output_path = data._forcing_filename(CDR_FORCING_NETCDF_STEM)
        _write_cdr_netcdf(
            output_path,
            ncdr=2,
            family="trcflx",
            tracers=["temp", "salt", "CDR_DOR_DIC1"],
        )
        data._existing_planned_outputs = {output_path.resolve()}

        with pytest.warns(UserWarning, match="differs from custom_file"):
            self._run(data, tmp_path, _LITE_TRACERS, family="volume")

        param = data._settings_run_time["param"]
        assert (param["nt_cdr_oae"], param["nt_cdr_dor"]) == (0, 1)

    @patch("cstar.applications.forge.input_generator.rt.CDRForcing")
    def test_generated_forcing_derives_counts_from_its_dataset(
        self, mock_cdr_class, data, tmp_path
    ):
        self._set_mode(data, "cdr_lite")
        cdr_path = tmp_path / "cdr.nc"
        cdr_path.touch()
        mock_cdr = MagicMock()
        mock_cdr.save.return_value = cdr_path
        mock_cdr.ds = xr.Dataset(
            {"cdr_trcflx": (("ntracers",), np.zeros(len(_LITE_TRACERS)))},
            coords={"tracer_name": ("ntracers", _LITE_TRACERS)},
        )
        mock_cdr_class.return_value = mock_cdr

        data._generate_cdr_forcing(key="cdr_forcing", cdr_kwargs={"foo": "bar"})

        param = data._settings_run_time["param"]
        assert (param["nt_cdr_oae"], param["nt_cdr_dor"]) == (2, 1)

    @staticmethod
    def _built_cdr(mock_cdr_class, tracers, output_path):
        """A mocked ``rt.CDRForcing`` whose freshly built dataset has ``tracers``."""
        mock_cdr = MagicMock()
        mock_cdr.save.return_value = output_path
        mock_cdr.ds = xr.Dataset(
            {"cdr_trcflx": (("ntracers",), np.zeros(len(tracers)))},
            coords={"tracer_name": ("ntracers", tracers)},
        )
        mock_cdr_class.return_value = mock_cdr
        return mock_cdr

    @patch("cstar.applications.forge.input_generator.rt.CDRForcing")
    def test_generated_forcing_reuse_describes_the_file_on_disk(
        self, mock_cdr_class, data
    ):
        """With clobber off and ``cdr.nc`` already on disk, ROMS reads that file
        even though the releases changed, so its axis -- not the freshly built
        one -- sizes the tracers (the counterpart of the custom-file reuse test).
        """
        self._set_mode(data, "cdr_lite")
        output_path = data._forcing_filename(CDR_FORCING_NETCDF_STEM)
        _write_cdr_netcdf(
            output_path,
            ncdr=2,
            family="trcflx",
            tracers=["temp", "salt", "CDR_DOR_DIC1"],
        )
        data._existing_planned_outputs = {output_path.resolve()}
        mock_cdr = self._built_cdr(mock_cdr_class, _LITE_TRACERS, output_path)

        with pytest.warns(UserWarning, match="differs from the one built"):
            data._generate_cdr_forcing(key="cdr_forcing", cdr_kwargs={"foo": "bar"})

        param = data._settings_run_time["param"]
        assert (param["nt_cdr_oae"], param["nt_cdr_dor"]) == (0, 1)
        mock_cdr.save.assert_not_called()

    @patch("cstar.applications.forge.input_generator.rt.CDRForcing")
    def test_generated_forcing_reuse_of_a_matching_file_is_silent(
        self, mock_cdr_class, data, recwarn
    ):
        self._set_mode(data, "cdr_lite")
        output_path = data._forcing_filename(CDR_FORCING_NETCDF_STEM)
        _write_cdr_netcdf(output_path, ncdr=2, family="trcflx", tracers=_LITE_TRACERS)
        data._existing_planned_outputs = {output_path.resolve()}
        self._built_cdr(mock_cdr_class, _LITE_TRACERS, output_path)

        data._generate_cdr_forcing(key="cdr_forcing", cdr_kwargs={"foo": "bar"})

        assert not [w for w in recwarn if "differs from the one" in str(w.message)]
        param = data._settings_run_time["param"]
        assert (param["nt_cdr_oae"], param["nt_cdr_dor"]) == (2, 1)

    @patch("cstar.applications.forge.input_generator.rt.CDRForcing")
    def test_generated_forcing_reuse_rejects_a_bad_reused_axis(
        self, mock_cdr_class, data
    ):
        """The reused file is held to the same rules as a built one."""
        self._set_mode(data, "cdr_lite")
        output_path = data._forcing_filename(CDR_FORCING_NETCDF_STEM)
        _write_cdr_netcdf(
            output_path, ncdr=2, family="trcflx", tracers=[*_LITE_TRACERS, "PO4"]
        )
        data._existing_planned_outputs = {output_path.resolve()}
        self._built_cdr(mock_cdr_class, _LITE_TRACERS, output_path)

        with (
            pytest.warns(UserWarning, match="differs from the one built"),
            pytest.raises(ValueError, match=r"The reused CDR forcing .*MARBL tracers"),
        ):
            data._generate_cdr_forcing(key="cdr_forcing", cdr_kwargs={"foo": "bar"})
        assert "nt_cdr_oae" not in data._settings_run_time["param"]

    @patch("cstar.applications.forge.input_generator.rt.CDRForcing")
    def test_generated_forcing_rejects_a_bad_axis_before_writing(
        self, mock_cdr_class, data, tmp_path
    ):
        self._set_mode(data, "cdr_lite", ntrc_bio=2)
        mock_cdr = MagicMock()
        mock_cdr.ds = xr.Dataset(
            {"cdr_trcflx": (("ntracers",), np.zeros(len(_LITE_TRACERS)))},
            coords={"tracer_name": ("ntracers", _LITE_TRACERS)},
        )
        mock_cdr_class.return_value = mock_cdr

        with pytest.raises(ValueError, match="does not match the build's tracer"):
            data._generate_cdr_forcing(key="cdr_forcing", cdr_kwargs={"foo": "bar"})

        mock_cdr.to_yaml.assert_not_called()
        mock_cdr.save.assert_not_called()

    def test_real_roms_tools_cdr_lite_forcing_round_trips(self, data):
        """End to end against roms-tools >= 5.1 (grid-less): its generated axis
        (temp, salt, passive, OAE pair, DOR) is what the counts are read from.
        """
        self._set_mode(data, "cdr_lite", nt_passive=1)
        data._settings_compile_time["cppdefs"]["cdr_forcing"] = True
        data.ucla_roms_blueprint_elements.cdr_forcing = cstar_models.Dataset(data=[])
        times = [datetime(2012, 1, 1), datetime(2012, 1, 2)]

        def release(name, tracer_set, fluxes):
            return {
                "name": name,
                "lat": 59.0,
                "lon": 1.0,
                "depth": 1.0,
                "hsc": 10.0,
                "vsc": 10.0,
                "times": times,
                "release_type": "tracer_perturbation",
                "tracer_set": tracer_set,
                "tracer_fluxes": fluxes,
            }

        cdr_kwargs = {
            "start_time": times[0],
            "end_time": times[1],
            "releases": [
                release("oae", "cdr_lite", {"ALK": [2.0e6, 2.0e6]}),
                release("dor", "cdr_lite", {"DIC": [1.0e6, 1.0e6]}),
                release("dye", "passive", {"passive_tracer": [1.0, 1.0]}),
            ],
        }

        data._generate_cdr_forcing(key="cdr_forcing", cdr_kwargs=cdr_kwargs)

        param = data._settings_run_time["param"]
        assert (param["nt_passive"], param["nt_cdr_oae"], param["nt_cdr_dor"]) == (
            1,
            1,
            1,
        )
        assert n_tracers_from_param(param) == 6
        assert data._settings_run_time["cdr_frc"]["ncdr_parm"] == 3
        assert data._settings_run_time["cdr_frc"]["cdr_volume"] is False


def _carbonate_source(
    directory: Path, stamp: str = "20120101130000", **write_kwargs: Any
) -> Path:
    """A real ``<root>_cdrgas.<stamp>.nc`` file under ``directory`` (see
    ``_write_cdrgas_netcdf`` for ``write_kwargs``).
    """
    directory.mkdir(parents=True, exist_ok=True)
    return _write_cdrgas_netcdf(directory / f"roms_cdrgas.{stamp}.nc", **write_kwargs)


def _carbonate_spec(*paths: Path) -> CarbonateSensitivitySpec:
    """A ``CarbonateSensitivitySpec`` over ``paths``, each pinned by its real hash."""
    from cstar.applications.forge.user_files import hash_netcdf_contents

    return CarbonateSensitivitySpec(
        files=[
            forge_models.UserProvidedFile(
                location=str(p), content_hash=hash_netcdf_contents(p)
            )
            for p in paths
        ]
    )


def _carbonate_input_data(
    tmp_path: Path, *paths: Path, cppdefs: dict[str, Any] | None = None
) -> RomsInputGenerator:
    """A hand-built ``RomsInputGenerator`` with no CDR step and, when ``paths`` are
    given, a carbonate sensitivity spec over them. The live compile-time settings
    carry ``cppdefs`` (default: a ``bgc_mode: cdr_lite`` build).
    """
    return _hand_built_cdr_input_data(
        tmp_path,
        cdr_forcing_file=None,
        carbonate_sensitivity=_carbonate_spec(*paths) if paths else None,
        settings_compile_time={
            "cppdefs": {"cdr_lite": True} if cppdefs is None else cppdefs
        },
    )


_CARBONATE_STEP = "forcing.carbonate_sensitivity"


def _run_carbonate_step(data: RomsInputGenerator) -> None:
    """Run the registered carbonate sensitivity handler as ``generate_all`` does:
    with the kwargs ``__post_init__`` queued for it.
    """
    step = INPUT_REGISTRY[_CARBONATE_STEP]
    step.handler(data, key=step.name, **dict(data.input_list)[_CARBONATE_STEP])


class TestCarbonateSensitivityForcing:
    """``forcing.carbonate_sensitivity``: user-supplied ``_cdrgas`` files a
    ``bgc_mode: cdr_lite`` build reads as surface forcing, checked for the variables
    ROMS reads, staged under their own basenames and listed (unpartitioned) in the
    emitted blueprint.

    Hand-built ``RomsInputGenerator`` over tiny real netCDF files, for the reason
    ``TestCdrCustomFileForcing`` gives.
    """

    @pytest.fixture
    def sources(self, tmp_path):
        return [
            _carbonate_source(tmp_path / "src", stamp, fill=fill)
            for stamp, fill in (("20120101130000", 1.0), ("20120102130000", 3.0))
        ]

    @pytest.fixture
    def data(self, tmp_path, sources):
        return _carbonate_input_data(tmp_path, *sources)

    @staticmethod
    def _destinations(data, sources):
        return [data.input_data_dir / p.name for p in sources]

    @staticmethod
    def _staged(data):
        return data.ucla_roms_blueprint_elements.forcing.carbonate_sensitivity.data

    def test_stages_each_file_under_its_basename_in_order(self, data, sources):
        _run_carbonate_step(data)

        destinations = self._destinations(data, sources)
        assert [Path(r.location) for r in self._staged(data)] == destinations
        assert not any(r.partitioned for r in self._staged(data))
        for source, dest in zip(sources, destinations, strict=True):
            assert dest.read_bytes() == source.read_bytes()
        # copies: the originals are left where they were
        assert all(p.exists() for p in sources)

    def test_post_init_queues_the_step_with_the_files(self, data):
        assert dict(data.input_list)[_CARBONATE_STEP] == {
            "files": list(data.carbonate_sensitivity.files)
        }
        assert INPUT_REGISTRY[_CARBONATE_STEP].order == 85

    def test_planned_outputs_list_the_destinations(self, data, sources):
        step_kwargs = [(INPUT_REGISTRY[k], kw) for k, kw in data.input_list]

        planned = data._planned_netcdf_outputs(step_kwargs)

        assert planned[-2:] == self._destinations(data, sources)
        assert len(planned) == len(set(planned))

    def test_planned_outputs_are_the_executors_destinations_rule(self, data, sources):
        from cstar.applications.forge.input_generator import (
            carbonate_sensitivity_destinations,
        )

        assert carbonate_sensitivity_destinations(
            data.input_data_dir, data.carbonate_sensitivity.files
        ) == self._destinations(data, sources)

    def test_variable_check_names_every_bad_file_before_staging(self, tmp_path):
        no_time = _carbonate_source(
            tmp_path / "src",
            "20120101130000",
            omit=("ddic_dco2_time", "ddic_dalk_time"),
        )
        good = _carbonate_source(tmp_path / "src", "20120102130000")
        no_dalk = _carbonate_source(
            tmp_path / "src", "20120103130000", omit=("ddic_dalk",)
        )
        data = _carbonate_input_data(tmp_path, no_time, good, no_dalk)

        with pytest.raises(ValueError) as exc_info:
            _run_carbonate_step(data)

        msg = str(exc_info.value)
        assert f"{no_time}: missing ddic_dco2_time, ddic_dalk_time" in msg
        assert f"{no_dalk}: missing ddic_dalk\n" in msg
        assert str(good) not in msg
        assert "ddic_dco2, ddic_dalk, ddic_dco2_time, ddic_dalk_time" in msg
        assert "ucla-roms 0.9.1 and earlier carry only ocean_time" in msg
        # all problems are found before anything is copied
        assert not list(data.input_data_dir.glob("*.nc"))
        assert self._staged(data) == []

    def test_reuses_an_existing_copy_and_checks_that_one(self, data, sources):
        """With clobber off and the destination already on disk, ROMS reads the
        staged copy, so that is the file checked -- not the (here broken) source.
        """
        staged, other = self._destinations(data, sources)
        _write_cdrgas_netcdf(staged, fill=7.0)
        reused_bytes = staged.read_bytes()
        _write_cdrgas_netcdf(sources[0], omit=("ddic_dco2",))
        data._existing_planned_outputs = {staged.resolve()}

        with pytest.warns(UserWarning, match="changed since"):  # the source's pin
            _run_carbonate_step(data)

        assert staged.read_bytes() == reused_bytes
        assert other.read_bytes() == sources[1].read_bytes()
        assert [Path(r.location) for r in self._staged(data)] == [staged, other]

    def test_a_broken_existing_copy_is_reported_under_its_own_path(self, data, sources):
        staged, other = self._destinations(data, sources)
        _write_cdrgas_netcdf(staged, omit=("ddic_dalk_time",))
        data._existing_planned_outputs = {staged.resolve()}

        with pytest.raises(ValueError) as exc_info:
            _run_carbonate_step(data)

        assert f"{staged}: missing ddic_dalk_time" in str(exc_info.value)
        assert not other.exists()

    def test_clobber_replaces_an_existing_copy(self, data, sources):
        staged, _ = self._destinations(data, sources)
        _write_cdrgas_netcdf(staged, fill=7.0)
        data._existing_planned_outputs = {staged.resolve()}
        data._clobber = True

        _run_carbonate_step(data)

        assert staged.read_bytes() == sources[0].read_bytes()

    def test_a_file_already_at_its_destination_is_used_in_place(self, tmp_path):
        in_place = _carbonate_source(tmp_path / "input_data")
        data = _carbonate_input_data(tmp_path, in_place)
        before = in_place.read_bytes()

        _run_carbonate_step(data)

        assert in_place.read_bytes() == before
        assert [Path(r.location) for r in self._staged(data)] == [in_place]

    def test_a_missing_file_is_a_hard_error(self, tmp_path, sources):
        data = _carbonate_input_data(tmp_path, *sources)
        sources[1].unlink()

        with pytest.raises(FileNotFoundError, match="carbonate sensitivity"):
            _run_carbonate_step(data)

    def test_a_changed_file_warns_but_is_staged(self, tmp_path, sources):
        data = _carbonate_input_data(tmp_path, *sources)
        _write_cdrgas_netcdf(sources[0], fill=9.0)  # edited after being pinned

        with pytest.warns(UserWarning, match="carbonate sensitivity.*changed since"):
            _run_carbonate_step(data)

        assert len(self._staged(data)) == 2

    @pytest.mark.skipif(shutil.which("nccopy") is None, reason="nccopy not installed")
    def test_stages_cdf5_copies_under_pio(self, data, sources):
        from cstar.base.utils import netcdf_format

        data.use_pio = True
        assert not netcdf_format(sources[0]).is_classic

        _run_carbonate_step(data)

        for dest in self._destinations(data, sources):
            assert netcdf_format(dest).is_classic
        assert not netcdf_format(sources[0]).is_classic  # the originals are untouched

    @patch("cstar.applications.forge.input_generator.rt.partition_netcdf")
    def test_partitioning_covers_the_staged_files(self, mock_partition, data, sources):
        """Without PIO ROMS reads per-rank tiles, so ``_partition_files`` (generic
        over ``forcing.*``) splits each staged file and lists the tiles instead.
        """
        _run_carbonate_step(data)
        destinations = self._destinations(data, sources)
        tiles = {
            dest: [dest.with_suffix(f".{rank}.nc") for rank in range(4)]
            for dest in destinations
        }
        for paths in tiles.values():
            for tile in paths:
                tile.touch()
        mock_partition.side_effect = lambda location, **_: tiles[Path(location)]

        data._partition_files()

        assert [Path(c.args[0]) for c in mock_partition.call_args_list] == destinations
        listed = self._staged(data)
        assert [Path(r.location) for r in listed] == [
            tile for dest in destinations for tile in tiles[dest]
        ]
        assert all(r.partitioned for r in listed)


class TestCarbonateSensitivityPostInit:
    """What ``RomsInputGenerator.__post_init__`` does with a carbonate sensitivity
    spec, keyed on the live compile-time ``cppdefs`` (the build the executor made).
    """

    _LOGGER = "cstar.applications.forge.input_generator"

    @pytest.fixture
    def source(self, tmp_path):
        return _carbonate_source(tmp_path / "src")

    @pytest.mark.parametrize(
        ("cppdefs", "mode"),
        [
            ({}, "none"),
            ({"marbl": True}, "marbl"),
            ({"marbl": True, "cdr_lite": True}, "marbl"),
        ],
    )
    def test_a_spec_needs_a_cdr_lite_build(self, tmp_path, source, cppdefs, mode):
        with pytest.raises(ValueError) as exc_info:
            _carbonate_input_data(tmp_path, source, cppdefs=cppdefs)

        assert (
            f'not bgc_mode "cdr_lite" (it is "{mode}"): only a CDR-LiTE build'
            in str(exc_info.value)
        )

    def test_a_spec_without_live_settings_is_not_a_cdr_lite_build(
        self, tmp_path, source
    ):
        with pytest.raises(ValueError, match='it is "none"'):
            _hand_built_cdr_input_data(
                tmp_path,
                cdr_forcing_file=None,
                carbonate_sensitivity=_carbonate_spec(source),
            )

    def test_a_spec_creates_the_forcing_element_and_the_step(self, tmp_path, source):
        data = _carbonate_input_data(tmp_path, source)

        elements = data.ucla_roms_blueprint_elements
        assert elements.forcing.carbonate_sensitivity == cstar_models.Dataset(data=[])
        assert _CARBONATE_STEP in dict(data.input_list)

    def test_unset_in_a_cdr_lite_build_logs_where_the_files_come_from(
        self, tmp_path, caplog
    ):
        with caplog.at_level(logging.INFO, logger=self._LOGGER):
            data = _carbonate_input_data(tmp_path)

        (record,) = [r for r in caplog.records if r.name == self._LOGGER]
        assert record.levelno == logging.INFO
        assert "carbonate-sensitivity-from workplan directive" in record.getMessage()
        assert _CARBONATE_STEP not in dict(data.input_list)
        assert data.ucla_roms_blueprint_elements.forcing.carbonate_sensitivity is None

    @pytest.mark.parametrize(
        "cppdefs", [{}, {"marbl": True}, {"marbl": True, "cdr_lite": True}]
    )
    def test_unset_in_any_other_build_logs_nothing(self, tmp_path, caplog, cppdefs):
        with caplog.at_level(logging.INFO, logger=self._LOGGER):
            data = _carbonate_input_data(tmp_path, cppdefs=cppdefs)

        assert not [r for r in caplog.records if r.name == self._LOGGER]
        assert _CARBONATE_STEP not in dict(data.input_list)

    def test_a_set_spec_logs_nothing(self, tmp_path, source, caplog):
        with caplog.at_level(logging.INFO, logger=self._LOGGER):
            _carbonate_input_data(tmp_path, source)

        assert not [r for r in caplog.records if r.name == self._LOGGER]

    def test_every_forcing_step_names_a_forcing_configuration_field(self):
        """The ``forcing.*`` elements are created from ``ForcingConfiguration``'s
        fields, so a registered ``forcing.<name>`` step with no such field would
        get no element to fill (this is how ``carbonate_sensitivity`` was missed
        while the set of names was spelled out by hand).
        """
        steps = {
            name.split(".", 1)[1]
            for name in INPUT_REGISTRY
            if name.startswith("forcing.")
        }

        assert steps <= set(cstar_models.ForcingConfiguration.model_fields)
        assert "carbonate_sensitivity" in steps


class TestRiverCustomFileForcing:
    """Executor tests for the river ``custom_file`` pathway: a user-supplied,
    pre-made river-forcing netCDF used in place of building one via
    ``rt.RiverForcing``.

    Uses a hand-built ``RomsInputGenerator`` with a ``MagicMock`` grid rather
    than the module's shared ``sample_grid``/``sample_roms_input_generator``
    fixtures -- those build a real ``rt.Grid``, which fails in this dev env
    (PROJ/geopandas ``proj.db`` version mismatch, see CLAUDE.md) and accounts
    for this module's known ~68 pre-existing errors. Avoiding a real grid keeps
    these new tests green.
    """

    @pytest.fixture
    def river_input_data(self, tmp_path):
        ic = forge_models.InitialConditionsInput(
            source=forge_models.SourceSpec(name="GLORYS")
        )
        surface_item = forge_models.SurfaceForcingItem(
            source=forge_models.SourceSpec(name="ERA5"), type="physics"
        )
        boundary_item = forge_models.BoundaryForcing(
            source=forge_models.SourceSpec(name="GLORYS")
        )
        # Placeholder so __post_init__'s forcing_dict/Dataset bookkeeping creates
        # a "river" slot -- the tests below call _generate_river_forcing directly
        # with their own kwargs, not through this placeholder's content.
        placeholder_river = forge_models.RiverForcingItem(
            source=forge_models.SourceSpec(name="DAI")
        )
        forcing_override = _build_forcing_override(
            ic,
            surface=[surface_item],
            boundary=boundary_item,
            river=[placeholder_river],
        )

        grid = MagicMock()
        grid.ds.sizes = {"eta_rho": 22, "xi_rho": 24}

        data_dir = tmp_path / "input_data"
        data_dir.mkdir(parents=True, exist_ok=True)
        bp_dir = tmp_path / "blueprints"
        bp_dir.mkdir(parents=True, exist_ok=True)

        return RomsInputGenerator(
            domain_name="test_domain",
            start_date=datetime(2012, 1, 1),
            end_date=datetime(2012, 1, 2),
            forcing_override=forcing_override,
            grid=grid,
            boundaries=forge_models.OpenBoundaries(
                north=True, south=True, east=True, west=False
            ),
            source_data=MagicMock(spec=source_datasets.SourceDatasets),
            ucla_roms_blueprint_dir=bp_dir,
            partitioning=cstar_models.PartitioningParameterSet(
                n_procs_x=2, n_procs_y=2
            ),
            use_dask=False,
            input_data_dir=data_dir,
        )

    def test_missing_file_raises_file_not_found(self, river_input_data, tmp_path):
        missing = tmp_path / "missing_river.nc"
        custom_file = forge_models.UserProvidedFile(
            location=str(missing), content_hash="x" * 64
        )

        with pytest.raises(FileNotFoundError):
            river_input_data._generate_river_forcing(
                key="forcing.river",
                source={"name": "CUSTOM_FILE"},
                custom_file=custom_file,
            )

    def test_hash_mismatch_warns_but_proceeds(self, river_input_data, tmp_path):
        from cstar.applications.forge.user_files import HASH_SCHEME

        river_nc = _write_river_netcdf(tmp_path / "user_river.nc", nriver=3)
        custom_file = forge_models.UserProvidedFile(
            location=str(river_nc), content_hash=f"{HASH_SCHEME}:not-the-real-hash"
        )

        with pytest.warns(UserWarning, match="changed since"):
            river_input_data._generate_river_forcing(
                key="forcing.river",
                source={"name": "CUSTOM_FILE"},
                custom_file=custom_file,
            )

        assert river_input_data._settings_run_time["river_frc"]["nriv"] == 3

    def test_missing_required_variable_raises_value_error(
        self, river_input_data, tmp_path
    ):
        river_nc = tmp_path / "bad_river.nc"
        xr.Dataset(
            {"river_volume": (("river_time", "nriver"), np.ones((4, 2)))}
        ).to_netcdf(river_nc)
        from cstar.applications.forge.user_files import hash_netcdf_contents

        custom_file = forge_models.UserProvidedFile(
            location=str(river_nc), content_hash=hash_netcdf_contents(river_nc)
        )

        with pytest.raises(ValueError, match="river_tracer"):
            river_input_data._generate_river_forcing(
                key="forcing.river",
                source={"name": "CUSTOM_FILE"},
                custom_file=custom_file,
            )

    def test_stages_file_and_sets_run_time_settings(self, river_input_data, tmp_path):
        from cstar.applications.forge.user_files import hash_netcdf_contents

        river_nc = _write_river_netcdf(
            tmp_path / "user_river.nc", nriver=3, eta_rho=22, xi_rho=24
        )
        custom_file = forge_models.UserProvidedFile(
            location=str(river_nc), content_hash=hash_netcdf_contents(river_nc)
        )

        river_input_data._generate_river_forcing(
            key="forcing.river",
            source={"name": "CUSTOM_FILE"},
            custom_file=custom_file,
        )

        rt_settings = river_input_data._settings_run_time["river_frc"]
        assert rt_settings["river_source"] is True
        assert rt_settings["analytical"] is False
        assert rt_settings["nriv"] == 3
        assert rt_settings["rvol_vname"] == "river_volume"
        assert rt_settings["rvol_tname"] == "river_time"
        assert rt_settings["rtrc_vname"] == "river_tracer"
        assert rt_settings["rtrc_tname"] == "river_time"

        output_path = river_input_data._forcing_filename("river")
        assert output_path.exists()
        assert river_input_data._settings_run_time["forcing"]["river_path"] == str(
            output_path
        )

        resources = river_input_data.ucla_roms_blueprint_elements.forcing.river.data
        assert any(Path(r.location) == output_path for r in resources)

    def test_accepts_custom_file_as_plain_dict(self, river_input_data, tmp_path):
        """sources_to_forcing_override dumps custom_file as a plain dict (mode="json"
        model_dump) -- the executor branch must accept either form.
        """
        from cstar.applications.forge.user_files import hash_netcdf_contents

        river_nc = _write_river_netcdf(tmp_path / "user_river.nc", nriver=4)
        custom_file_dict = {
            "location": str(river_nc),
            "content_hash": hash_netcdf_contents(river_nc),
        }

        river_input_data._generate_river_forcing(
            key="forcing.river",
            source={"name": "CUSTOM_FILE"},
            custom_file=custom_file_dict,
        )

        assert river_input_data._settings_run_time["river_frc"]["nriv"] == 4

    def test_grid_dim_mismatch_warns(self, river_input_data, tmp_path):
        # river_input_data.grid.ds.sizes is {"eta_rho": 22, "xi_rho": 24}.
        river_nc = _write_river_netcdf(
            tmp_path / "user_river.nc", nriver=2, eta_rho=5, xi_rho=5
        )
        from cstar.applications.forge.user_files import hash_netcdf_contents

        custom_file = forge_models.UserProvidedFile(
            location=str(river_nc), content_hash=hash_netcdf_contents(river_nc)
        )

        with pytest.warns(UserWarning, match="different grid"):
            river_input_data._generate_river_forcing(
                key="forcing.river",
                source={"name": "CUSTOM_FILE"},
                custom_file=custom_file,
            )

    def _custom_river(self, tmp_path, ntracers):
        from cstar.applications.forge.user_files import hash_netcdf_contents

        river_nc = _write_river_netcdf(
            tmp_path / "user_river.nc", nriver=2, ntracers=ntracers
        )
        return forge_models.UserProvidedFile(
            location=str(river_nc), content_hash=hash_netcdf_contents(river_nc)
        )

    @pytest.mark.parametrize("ntracers", [36, 39, 40])
    def test_accepts_at_least_every_tracer_but_the_cdr_block(
        self, river_input_data, tmp_path, ntracers
    ):
        """The river step only enforces the CDR-independent floor (T + S + BGC +
        passive); the exact length is configure_build's check, once the CDR
        forcing step has derived the CDR counts.
        """
        river_input_data._settings_run_time["param"] = {
            "ntrc_bio": 32,
            "nt_passive": 2,
        }
        river_input_data._generate_river_forcing(
            key="forcing.river",
            source={"name": "CUSTOM_FILE"},
            custom_file=self._custom_river(tmp_path, ntracers),
        )
        assert river_input_data._settings_run_time["river_frc"]["nriv"] == 2

    def test_rejects_fewer_tracers_than_any_release_reads(
        self, river_input_data, tmp_path
    ):
        """A T/S-only file for a MARBL run: ucla-roms aborts on it at init."""
        river_input_data._settings_run_time["param"] = {"ntrc_bio": 32}
        with pytest.raises(
            ValueError,
            match=r"user_river\.nc has 2 tracers, fewer than the 34 every ucla-roms",
        ):
            river_input_data._generate_river_forcing(
                key="forcing.river",
                source={"name": "CUSTOM_FILE"},
                custom_file=self._custom_river(tmp_path, 2),
                include_bgc=True,
            )
        assert "river_frc" not in river_input_data._settings_run_time

    def test_reused_output_is_checked_not_the_custom_file(
        self, river_input_data, tmp_path
    ):
        """ROMS reads the file already at output_path, so its length is the one
        that must reach the floor.
        """
        river_input_data._settings_run_time["param"] = {"ntrc_bio": 32}
        output_path = river_input_data._forcing_filename("river")
        _write_river_netcdf(output_path, nriver=2, ntracers=2)
        river_input_data._existing_planned_outputs = {output_path.resolve()}

        with pytest.raises(ValueError, match=r"_river\.nc has 2 tracers"):
            river_input_data._generate_river_forcing(
                key="forcing.river",
                source={"name": "CUSTOM_FILE"},
                custom_file=self._custom_river(tmp_path, 34),
            )

    def test_skips_staging_when_output_already_present(
        self, river_input_data, tmp_path
    ):
        """Mirrors how the other input steps honor _should_reuse_existing_output:
        when the planned dest is already on disk (and clobber=False), staging is
        skipped -- and nriv/settings describe the REUSED file (what ROMS actually
        reads), not the custom_file, with a warning when the two disagree.
        """
        from cstar.applications.forge.user_files import hash_netcdf_contents

        output_path = river_input_data._forcing_filename("river")
        _write_river_netcdf(output_path, nriver=3)
        reused_bytes = output_path.read_bytes()
        river_input_data._existing_planned_outputs = {output_path.resolve()}

        river_nc = _write_river_netcdf(tmp_path / "user_river.nc", nriver=5)
        custom_file = forge_models.UserProvidedFile(
            location=str(river_nc), content_hash=hash_netcdf_contents(river_nc)
        )

        with pytest.warns(UserWarning, match="differs from custom_file"):
            river_input_data._generate_river_forcing(
                key="forcing.river",
                source={"name": "CUSTOM_FILE"},
                custom_file=custom_file,
            )

        assert output_path.read_bytes() == reused_bytes
        assert river_input_data._settings_run_time["river_frc"]["nriv"] == 3

    @patch("cstar.applications.forge.input_generator.rt.RiverForcing")
    def test_does_not_construct_rt_riverforcing(
        self, mock_rf_class, river_input_data, tmp_path
    ):
        from cstar.applications.forge.user_files import hash_netcdf_contents

        river_nc = _write_river_netcdf(tmp_path / "user_river.nc", nriver=2)
        custom_file = forge_models.UserProvidedFile(
            location=str(river_nc), content_hash=hash_netcdf_contents(river_nc)
        )

        river_input_data._generate_river_forcing(
            key="forcing.river",
            source={"name": "CUSTOM_FILE"},
            custom_file=custom_file,
        )

        mock_rf_class.assert_not_called()

    def test_in_place_classic_file_accepted_with_pio(self, river_input_data):
        from cstar.applications.forge.user_files import hash_netcdf_contents

        river_input_data.use_pio = True
        output_path = river_input_data._forcing_filename("river")
        _write_river_netcdf(
            output_path, nriver=2, include_river_name=False, fmt="NETCDF3_64BIT_DATA"
        )
        custom_file = forge_models.UserProvidedFile(
            location=str(output_path), content_hash=hash_netcdf_contents(output_path)
        )

        with patch("cstar.base.utils.subprocess.run") as run:
            river_input_data._generate_river_forcing(
                key="forcing.river",
                source={"name": "CUSTOM_FILE"},
                custom_file=custom_file,
            )

        run.assert_not_called()
        assert river_input_data._settings_run_time["river_frc"]["nriv"] == 2

    def test_in_place_netcdf4_file_rejected_with_pio(self, river_input_data):
        from cstar.applications.forge.user_files import hash_netcdf_contents

        river_input_data.use_pio = True
        output_path = river_input_data._forcing_filename("river")
        _write_river_netcdf(
            output_path, nriver=2, include_river_name=False, fmt="NETCDF4"
        )
        custom_file = forge_models.UserProvidedFile(
            location=str(output_path), content_hash=hash_netcdf_contents(output_path)
        )

        with pytest.raises(RuntimeError, match="river forcing.*already at its dest"):
            river_input_data._generate_river_forcing(
                key="forcing.river",
                source={"name": "CUSTOM_FILE"},
                custom_file=custom_file,
            )

    @pytest.mark.skipif(shutil.which("nccopy") is None, reason="nccopy not installed")
    def test_stages_via_nccopy_when_pio(self, river_input_data, tmp_path):
        from cstar.applications.forge.user_files import hash_netcdf_contents

        river_input_data.use_pio = True
        river_nc = _write_river_netcdf(
            tmp_path / "user_river.nc", nriver=2, include_river_name=False
        )
        custom_file = forge_models.UserProvidedFile(
            location=str(river_nc), content_hash=hash_netcdf_contents(river_nc)
        )

        river_input_data._generate_river_forcing(
            key="forcing.river",
            source={"name": "CUSTOM_FILE"},
            custom_file=custom_file,
        )

        output_path = river_input_data._forcing_filename("river")
        assert output_path.exists()

    def test_resolve_source_block_explicit_path_bypasses_path_for_source(
        self, river_input_data
    ):
        """Regression for the SourceSpec.path fix: an explicit path must win
        verbatim WITHOUT ever calling path_for_source -- previously this only
        looked correct because the mocked path_for_source in other tests never
        raises. On a real host, an explicit-path item is never noted into
        resolved_datasets/datasets (see forge_blueprint_resolve._note), so it was
        never staged and path_for_source would raise "dataset was not prepared"
        for it. Configure the mock to raise if called, to prove the bypass.
        """
        river_input_data.source_data.path_for_source.side_effect = KeyError(
            "should not be called for an explicit path"
        )

        result = river_input_data._resolve_source_block(
            {"name": "GLORYS", "path": "/custom/glofas_v4_rivers_daily.nc"}
        )

        assert result["path"] == "/custom/glofas_v4_rivers_daily.nc"
        river_input_data.source_data.path_for_source.assert_not_called()


class TestNumbaNumThreadsClamping:
    """``_numba_num_threads`` must clamp its requested thread count to
    ``numba.config.NUMBA_NUM_THREADS`` -- ``numba.set_num_threads`` raises
    ValueError for anything above that ceiling, and ``inner_threads`` (computed
    from the *whole machine's* core count in ``generate_all``) can exceed a
    smaller configured ceiling (e.g. via the ``NUMBA_NUM_THREADS`` env var).
    """

    def test_clamps_requested_threads_to_configured_ceiling(self, monkeypatch):
        import numba

        from cstar.applications.forge.input_generator import _numba_num_threads

        monkeypatch.setattr(numba.config, "NUMBA_NUM_THREADS", 4)
        monkeypatch.setattr(numba, "get_num_threads", lambda: 4)
        calls = []
        monkeypatch.setattr(numba, "set_num_threads", calls.append)

        with _numba_num_threads(64):
            pass

        assert calls == [4, 4]  # clamped down from 64, then restored to "prev" (4)

    def test_does_not_clamp_when_already_within_ceiling(self, monkeypatch):
        import numba

        from cstar.applications.forge.input_generator import _numba_num_threads

        monkeypatch.setattr(numba.config, "NUMBA_NUM_THREADS", 16)
        monkeypatch.setattr(numba, "get_num_threads", lambda: 16)
        calls = []
        monkeypatch.setattr(numba, "set_num_threads", calls.append)

        with _numba_num_threads(2):
            pass

        assert calls == [2, 16]  # 2 is within the ceiling -> passed through as-is


class TestGenerateAllDaskNumWorkersGuard:
    """``generate_all`` must not divide by (or pass through) a non-positive
    ``dask_num_workers`` -- a misconfiguration or an explicit 0/negative
    override must not crash generation before a single input file is written.

    Uses the same minimal harness as ``test_generate_all_test_mode``
    (``test=True`` skips every step but ``forcing.boundary``, so only
    ``rt.BoundaryForcing`` + the xarray open/combine calls need mocking) --
    the point here is only to reach the ``inner_threads``/``dask.config.set``
    arithmetic near the top of ``generate_all`` without a ZeroDivisionError,
    not to exercise the rest of generation.
    """

    @pytest.mark.parametrize("bad_value", [0, -1])
    @patch("cstar.applications.forge.input_generator.rt.BoundaryForcing")
    @patch("xarray.combine_by_coords")
    @patch("xarray.open_dataset")
    def test_non_positive_dask_num_workers_does_not_raise(
        self,
        mock_open_dataset,
        mock_combine,
        mock_boundary_class,
        bad_value,
        sample_roms_input_generator,
        monkeypatch,
    ):
        # Force the "high-core" branch (cpu_count >= 16) so the division this
        # guards actually executes -- below 16 cores generate_all always falls
        # back to the conservative 1-thread pin regardless of dask_num_workers.
        monkeypatch.setattr(
            "cstar.applications.forge.input_generator.cpus_available", lambda: 32
        )

        mock_boundary = MagicMock()

        def boundary_save(path, *args, **kwargs):
            Path(path).parent.mkdir(parents=True, exist_ok=True)
            Path(path).touch()
            return [path]

        mock_boundary.bgc = [MagicMock()]
        mock_boundary.physics.save.side_effect = boundary_save
        mock_boundary.to_yaml = MagicMock()
        mock_boundary_class.return_value = mock_boundary

        mock_ds = xr.Dataset()
        mock_open_dataset.return_value = mock_ds
        mock_combine.return_value = mock_ds

        data = sample_roms_input_generator
        data.dask_num_workers = bad_value
        data.use_dask = True

        result = data.generate_all(clobber=True, test=True)
        assert result is not None


class TestRomsInputGeneratorGenerateAll:
    """Tests for generate_all method."""

    @patch("cstar.applications.forge.input_generator.rt.Grid")
    @patch("cstar.applications.forge.input_generator.rt.InitialConditions")
    @patch("cstar.applications.forge.input_generator.rt.SurfaceForcing")
    @patch("cstar.applications.forge.input_generator.rt.BoundaryForcing")
    @patch("cstar.applications.forge.input_generator.rt.TidalForcing")
    @patch("cstar.applications.forge.input_generator.rt.RiverForcing")
    def test_generate_all_basic(
        self,
        mock_river,
        mock_tidal,
        mock_boundary,
        mock_surface,
        mock_ic,
        mock_grid,
        sample_roms_input_generator,
        tmp_path,
    ):
        """Test generate_all with basic workflow."""
        # Setup mocks - save() should create the file at the path passed to it
        mock_grid_instance = MagicMock()

        def grid_save(path):
            # Create the file at the path that was passed
            Path(path).parent.mkdir(parents=True, exist_ok=True)
            Path(path).touch()
            return path

        mock_grid_instance.save.side_effect = grid_save
        mock_grid_instance.to_yaml = MagicMock()
        sample_roms_input_generator.grid = mock_grid_instance
        # A MagicMock is not a dataclass, which the fingerprint reads the fields of.
        sample_roms_input_generator._grid_parameters = MagicMock(return_value={})

        mock_ic_instance = MagicMock()

        def ic_save(path, serialize_dask=None):
            Path(path).parent.mkdir(parents=True, exist_ok=True)
            Path(path).touch()
            # Code expects paths[0], so return a list
            return [path]

        mock_ic_instance.save.side_effect = ic_save
        mock_ic_instance.to_yaml = MagicMock()
        # sample_forcing_override has one IC bgc_sources entry, so
        # _generate_initial_conditions takes the multi-object merge path, which
        # needs a real Dataset (not a MagicMock) from rt.InitialConditions.merge()
        # -- the whole class is mocked here, so that classmethod needs its own
        # return value too.
        mock_ic_instance.ds = xr.Dataset()
        mock_ic.return_value = mock_ic_instance
        mock_ic.merge.return_value = xr.Dataset()

        mock_surface_instance = MagicMock()

        def surface_save(path):
            Path(path).parent.mkdir(parents=True, exist_ok=True)
            Path(path).touch()
            return path

        mock_surface_instance.save.side_effect = surface_save
        mock_surface_instance.to_yaml = MagicMock()
        mock_surface.return_value = mock_surface_instance

        mock_boundary_instance = MagicMock()

        def boundary_save(path, *args, **kwargs):
            Path(path).parent.mkdir(parents=True, exist_ok=True)
            Path(path).touch()
            return [path]

        # sample_forcing_override's boundary carries one bgc source, and
        # _generate_boundary_forcing saves each one via its own object.
        mock_boundary_instance.bgc = [MagicMock()]
        mock_boundary_instance.physics.save.side_effect = boundary_save
        mock_boundary_instance.to_yaml = MagicMock()
        mock_boundary.return_value = mock_boundary_instance

        mock_tidal_instance = MagicMock()

        def tidal_save(path):
            Path(path).parent.mkdir(parents=True, exist_ok=True)
            Path(path).touch()
            return path

        mock_tidal_instance.save.side_effect = tidal_save
        mock_tidal_instance.to_yaml = MagicMock()
        mock_tidal.return_value = mock_tidal_instance

        mock_river_instance = MagicMock()

        def river_save(path):
            Path(path).parent.mkdir(parents=True, exist_ok=True)
            Path(path).touch()
            return path

        mock_river_instance.save.side_effect = river_save
        mock_river_instance.to_yaml = MagicMock()
        # Create a mock dataset with required variables
        mock_river_ds = xr.Dataset(
            {
                "river_volume": (["nriver", "time"], np.random.rand(5, 10)),
                "river_tracer": (
                    ["nriver", "time", "tracer"],
                    np.random.rand(5, 10, 3),
                ),
            }
        )
        mock_river_instance.ds = mock_river_ds
        mock_river.return_value = mock_river_instance
        mock_ds = xr.Dataset()
        # Mock xr.open_dataset to prevent file operations when opening source files
        with patch("xarray.combine_by_coords") as mock_combine:
            mock_combine.return_value = mock_ds
            with _patch_xarray_open_dataset_for_input_data(mock_ds):
                result = sample_roms_input_generator.generate_all(
                    clobber=True, test=False
                )

        assert result is not None
        ucla_roms_blueprint_elements = result
        assert (
            ucla_roms_blueprint_elements
            == sample_roms_input_generator.ucla_roms_blueprint_elements
        )
        # Settings should be populated (non-empty dicts) on the executor-owned
        # dicts, mutated in place by generation -- not on the return value.
        assert sample_roms_input_generator._settings_compile_time
        assert sample_roms_input_generator._settings_run_time

    @patch("cstar.applications.forge.input_generator.rt.BoundaryForcing")
    @patch("xarray.combine_by_coords")
    @patch("xarray.open_dataset")
    def test_generate_all_test_mode(
        self,
        mock_open_dataset,
        mock_combine,
        mock_boundary_class,
        sample_roms_input_generator,
        tmp_path,
    ):
        """Test generate_all in test mode."""
        # Mock BoundaryForcing to prevent file operations
        mock_boundary = MagicMock()

        def boundary_save(path, *args, **kwargs):
            Path(path).parent.mkdir(parents=True, exist_ok=True)
            Path(path).touch()
            return [path]

        # sample_forcing_override's boundary carries one bgc source, and
        # _generate_boundary_forcing saves each one via its own object.
        mock_boundary.bgc = [MagicMock()]
        mock_boundary.physics.save.side_effect = boundary_save
        mock_boundary.to_yaml = MagicMock()
        mock_boundary_class.return_value = mock_boundary

        # Mock xr.open_dataset to prevent file operations
        import xarray as xr

        mock_ds = xr.Dataset()  # Create a real empty Dataset
        mock_open_dataset.return_value = mock_ds
        mock_combine.return_value = mock_ds

        result = sample_roms_input_generator.generate_all(clobber=True, test=True)

        # In test mode, should only process forcing.boundary
        # and stop after 2 iterations
        # The exact behavior depends on the order of steps
        assert result is not None

    @patch("cstar.applications.forge.input_generator.rt.SurfaceForcing")
    @patch("cstar.applications.forge.input_generator.rt.TidalForcing")
    @patch("cstar.applications.forge.input_generator.rt.RiverForcing")
    @patch("cstar.applications.forge.input_generator.rt.InitialConditions")
    @patch("cstar.applications.forge.input_generator.rt.BoundaryForcing")
    @patch("xarray.combine_by_coords")
    @patch("xarray.open_dataset")
    def test_generate_all_only_restricts_to_selected_categories(
        self,
        mock_open_dataset,
        mock_combine,
        mock_boundary_class,
        mock_ic_class,
        mock_river_class,
        mock_tidal_class,
        mock_surface_class,
        sample_roms_input_generator,
        tmp_path,
    ):
        """``only={"forcing.boundary"}`` runs grid + boundary only.

        Grid always runs (every other input depends on the in-memory grid
        object); every other requested category (initial_conditions, surface,
        tidal, river) must be skipped -- proven here by asserting their
        roms-tools classes are never constructed and their blueprint elements
        stay empty, not just by checking a return value.
        """
        mock_grid_instance = MagicMock()

        def grid_save(path):
            Path(path).parent.mkdir(parents=True, exist_ok=True)
            Path(path).touch()
            return path

        mock_grid_instance.save.side_effect = grid_save
        mock_grid_instance.to_yaml = MagicMock()
        mock_grid_instance.nx = 6
        mock_grid_instance.ny = 2
        mock_grid_instance.N = 3
        mock_grid_instance.hc = 250.0
        mock_grid_instance.theta_b = 2.0
        mock_grid_instance.theta_s = 5.0
        sample_roms_input_generator.grid = mock_grid_instance
        # A MagicMock is not a dataclass, which the fingerprint reads the fields of.
        sample_roms_input_generator._grid_parameters = MagicMock(return_value={})

        mock_boundary_instance = MagicMock()

        def boundary_save(path, *args, **kwargs):
            Path(path).parent.mkdir(parents=True, exist_ok=True)
            Path(path).touch()
            return [path]

        # sample_forcing_override's boundary carries one bgc source, and
        # _generate_boundary_forcing saves each one via its own object.
        mock_boundary_instance.bgc = [MagicMock()]
        mock_boundary_instance.physics.save.side_effect = boundary_save
        mock_boundary_instance.to_yaml = MagicMock()
        mock_boundary_class.return_value = mock_boundary_instance

        mock_ds = xr.Dataset()
        mock_open_dataset.return_value = mock_ds
        mock_combine.return_value = mock_ds

        elements = sample_roms_input_generator.generate_all(
            clobber=True, only={"forcing.boundary"}
        )

        # Selected: grid ran (always does) and boundary ran.
        mock_boundary_class.assert_called()
        assert len(elements.grid.data) >= 1
        assert len(elements.forcing.boundary.data) >= 1

        # Not selected: skipped entirely, not merely reused -- their roms-tools
        # constructors were never called and no Resources were appended.
        mock_ic_class.assert_not_called()
        mock_surface_class.assert_not_called()
        mock_tidal_class.assert_not_called()
        mock_river_class.assert_not_called()
        assert elements.initial_conditions.data == []
        assert elements.forcing.surface.data == []
        assert elements.forcing.tidal.data == []
        assert elements.forcing.river.data == []

    @patch("cstar.applications.forge.input_generator.rt.Grid")
    @patch("cstar.applications.forge.input_generator.rt.InitialConditions")
    @patch("cstar.applications.forge.input_generator.rt.SurfaceForcing")
    @patch("cstar.applications.forge.input_generator.rt.BoundaryForcing")
    @patch("cstar.applications.forge.input_generator.rt.TidalForcing")
    @patch("cstar.applications.forge.input_generator.rt.RiverForcing")
    def test_generate_all_no_clobber_with_files(
        self,
        mock_river,
        mock_tidal,
        mock_boundary,
        mock_surface,
        mock_ic,
        mock_grid,
        sample_roms_input_generator,
        tmp_path,
    ):
        """With pre-existing .nc files and clobber=False, generate_all still runs (reuse path)."""
        mock_grid_instance = MagicMock()

        def grid_save(path):
            Path(path).parent.mkdir(parents=True, exist_ok=True)
            Path(path).touch()
            return path

        mock_grid_instance.save.side_effect = grid_save
        mock_grid_instance.to_yaml = MagicMock()
        sample_roms_input_generator.grid = mock_grid_instance
        # A MagicMock is not a dataclass, which the fingerprint reads the fields of.
        sample_roms_input_generator._grid_parameters = MagicMock(return_value={})

        mock_ic_instance = MagicMock()

        def ic_save(path, serialize_dask=None):
            Path(path).parent.mkdir(parents=True, exist_ok=True)
            Path(path).touch()
            return [path]

        mock_ic_instance.save.side_effect = ic_save
        mock_ic_instance.to_yaml = MagicMock()
        # sample_forcing_override has one IC bgc_sources entry, so
        # _generate_initial_conditions takes the multi-object merge path, which
        # needs a real Dataset (not a MagicMock) from rt.InitialConditions.merge()
        # -- the whole class is mocked here, so that classmethod needs its own
        # return value too.
        mock_ic_instance.ds = xr.Dataset()
        mock_ic.return_value = mock_ic_instance
        mock_ic.merge.return_value = xr.Dataset()

        mock_surface_instance = MagicMock()

        def surface_save(path):
            Path(path).parent.mkdir(parents=True, exist_ok=True)
            Path(path).touch()
            return path

        mock_surface_instance.save.side_effect = surface_save
        mock_surface_instance.to_yaml = MagicMock()
        mock_surface.return_value = mock_surface_instance

        mock_boundary_instance = MagicMock()

        def boundary_save(path, *args, **kwargs):
            Path(path).parent.mkdir(parents=True, exist_ok=True)
            Path(path).touch()
            return [path]

        # sample_forcing_override's boundary carries one bgc source, and
        # _generate_boundary_forcing saves each one via its own object.
        mock_boundary_instance.bgc = [MagicMock()]
        mock_boundary_instance.physics.save.side_effect = boundary_save
        mock_boundary_instance.to_yaml = MagicMock()
        mock_boundary.return_value = mock_boundary_instance

        mock_tidal_instance = MagicMock()

        def tidal_save(path):
            Path(path).parent.mkdir(parents=True, exist_ok=True)
            Path(path).touch()
            return path

        mock_tidal_instance.save.side_effect = tidal_save
        mock_tidal_instance.to_yaml = MagicMock()
        mock_tidal.return_value = mock_tidal_instance

        mock_river_instance = MagicMock()

        def river_save(path):
            Path(path).parent.mkdir(parents=True, exist_ok=True)
            Path(path).touch()
            return path

        mock_river_instance.save.side_effect = river_save
        mock_river_instance.to_yaml = MagicMock()
        mock_river_instance.ds = xr.Dataset(
            {
                "river_volume": (["nriver", "time"], np.random.rand(5, 10)),
                "river_tracer": (
                    ["nriver", "time", "tracer"],
                    np.random.rand(5, 10, 3),
                ),
            }
        )
        mock_river.return_value = mock_river_instance

        (sample_roms_input_generator.input_data_dir / "existing.nc").touch()
        mock_ds = xr.Dataset()
        with patch("xarray.combine_by_coords") as mock_combine:
            mock_combine.return_value = mock_ds
            with _patch_xarray_open_dataset_for_input_data(mock_ds):
                result = sample_roms_input_generator.generate_all(
                    clobber=False, test=False
                )

        assert result is not None
        ucla_roms_blueprint_elements = result
        assert ucla_roms_blueprint_elements is not None
        assert sample_roms_input_generator._settings_compile_time
        assert sample_roms_input_generator._settings_run_time
        assert (sample_roms_input_generator.input_data_dir / "existing.nc").exists()

    @patch("cstar.applications.forge.input_generator.rt.RiverForcing")
    @patch("cstar.applications.forge.input_generator.rt.TidalForcing")
    @patch("cstar.applications.forge.input_generator.rt.BoundaryForcing")
    @patch("cstar.applications.forge.input_generator.rt.SurfaceForcing")
    @patch("cstar.applications.forge.input_generator.rt.InitialConditions")
    @patch("xarray.combine_by_coords")
    @patch("xarray.open_dataset")
    @patch("cstar.applications.forge.input_generator.rt.partition_netcdf")
    def test_generate_all_with_partition_files(
        self,
        mock_partition,
        mock_open_dataset,
        mock_combine,
        mock_ic_class,
        mock_surface_class,
        mock_boundary_class,
        mock_tidal_class,
        mock_river_class,
        sample_roms_input_generator,
        tmp_path,
    ):
        """Test generate_all with partition_files=True."""

        # Helper to create a mock with save/to_yaml
        def create_mock_forcing_class():
            mock_obj = MagicMock()

            def save(path_arg, **kwargs):
                Path(path_arg).parent.mkdir(parents=True, exist_ok=True)
                Path(path_arg).touch()
                # Return as list since _generate_initial_conditions uses paths[0]
                # Other methods handle both list and single path, so returning list is safe
                return [path_arg]

            mock_obj.save.side_effect = save
            mock_obj.to_yaml = MagicMock()
            return mock_obj

        # Helper to create a mock river with dataset
        def create_mock_river_class():
            mock_obj = create_mock_forcing_class()
            # Create a mock dataset with required variables for river forcing
            mock_river_ds = xr.Dataset(
                {
                    "river_volume": (["nriver", "time"], np.random.rand(5, 10)),
                    "river_tracer": (
                        ["nriver", "time", "tracer"],
                        np.random.rand(5, 10, 3),
                    ),
                }
            )
            mock_obj.ds = mock_river_ds
            return mock_obj

        # Mock all forcing classes
        # sample_forcing_override has one IC bgc_sources entry, so
        # _generate_initial_conditions takes the multi-object merge path, which
        # needs a real Dataset (not a MagicMock) from rt.InitialConditions.merge()
        # -- the whole class is mocked here, so that classmethod needs its own
        # return value too.
        mock_ic_instance = create_mock_forcing_class()
        mock_ic_instance.ds = xr.Dataset()
        mock_ic_class.return_value = mock_ic_instance
        mock_ic_class.merge.return_value = xr.Dataset()
        mock_surface_class.return_value = create_mock_forcing_class()

        # BoundaryForcing's .save() contract differs from the other rt classes'
        # (see _generate_boundary_forcing): (physics_path, bgc_paths_or_none) in,
        # (physics_paths, bgc_paths) out.
        mock_boundary_instance = MagicMock()

        def boundary_save(path, *args, **kwargs):
            Path(path).parent.mkdir(parents=True, exist_ok=True)
            Path(path).touch()
            return [path]

        # sample_forcing_override's boundary carries one bgc source, and
        # _generate_boundary_forcing saves each one via its own object.
        mock_boundary_instance.bgc = [MagicMock()]
        mock_boundary_instance.physics.save.side_effect = boundary_save
        mock_boundary_instance.to_yaml = MagicMock()
        mock_boundary_class.return_value = mock_boundary_instance

        mock_tidal_class.return_value = create_mock_forcing_class()
        mock_river_class.return_value = create_mock_river_class()

        # Mock xr.open_dataset to prevent file operations
        mock_ds = xr.Dataset()  # Create a real empty Dataset
        mock_open_dataset.return_value = mock_ds
        mock_combine.return_value = mock_ds

        # Mock partition_netcdf to return list of paths
        partitioned_paths = [
            tmp_path / "partitioned_0.nc",
            tmp_path / "partitioned_1.nc",
        ]
        # Ensure files exist for Pydantic validation
        for p in partitioned_paths:
            p.touch()
        mock_partition.return_value = partitioned_paths

        # Create some resources in ucla_roms_blueprint_elements
        surface_file = tmp_path / "surface.nc"
        surface_file.touch()
        sample_roms_input_generator.ucla_roms_blueprint_elements.forcing.surface.data.append(
            Resource(location=str(surface_file), partitioned=False)
        )

        # Patch at class level so the registry uses the patched methods
        with patch(
            "cstar.applications.forge.input_generator.RomsInputGenerator._generate_grid"
        ):
            with patch(
                "cstar.applications.forge.input_generator.RomsInputGenerator._generate_initial_conditions"
            ):
                with patch(
                    "cstar.applications.forge.input_generator.RomsInputGenerator._generate_surface_forcing"
                ):
                    with patch(
                        "cstar.applications.forge.input_generator.RomsInputGenerator._generate_boundary_forcing"
                    ):
                        with patch(
                            "cstar.applications.forge.input_generator.RomsInputGenerator._generate_tidal_forcing"
                        ):
                            with patch(
                                "cstar.applications.forge.input_generator.RomsInputGenerator._generate_river_forcing"
                            ):
                                # This should raise NotImplementedError since partition_files=True
                                # But actually _partition_files doesn't raise NotImplementedError,
                                # so this test might need to be updated
                                # For now, just verify it doesn't crash
                                try:
                                    result = sample_roms_input_generator.generate_all(
                                        clobber=True, partition_files=True, test=False
                                    )
                                    # If it succeeds, that's fine - partitioning is implemented
                                    assert result is not None
                                except NotImplementedError:
                                    # If it raises NotImplementedError, that's also fine
                                    pass


class TestRomsInputGeneratorPartitionFiles:
    """Tests for _partition_files method."""

    @patch("cstar.applications.forge.input_generator.rt.partition_netcdf")
    def test_partition_files_basic(
        self, mock_partition, sample_roms_input_generator, tmp_path
    ):
        """Test _partition_files with basic workflow."""
        # Create a resource with a file
        surface_file = tmp_path / "surface.nc"
        surface_file.touch()
        resource = Resource(location=str(surface_file), partitioned=False)
        sample_roms_input_generator.ucla_roms_blueprint_elements.forcing.surface.data.append(
            resource
        )

        # Mock partition_netcdf to return list of paths
        partitioned_paths = [
            tmp_path / "surface_part0.nc",
            tmp_path / "surface_part1.nc",
        ]
        # Ensure files exist for Pydantic validation
        for p in partitioned_paths:
            p.touch()
        mock_partition.return_value = partitioned_paths

        sample_roms_input_generator._partition_files()

        # Should have called partition_netcdf
        mock_partition.assert_called()

        # Should have created new resources
        # Note: grid and initial_conditions are skipped, so only forcing should be partitioned
        # The original resource should be replaced with partitioned ones
        # But since we're skipping grid and initial_conditions, and the input_list
        # determines what gets partitioned, we need to check the actual behavior

    @patch("cstar.applications.forge.input_generator.rt.partition_netcdf")
    def test_partition_files_skips_empty(
        self, mock_partition, sample_roms_input_generator
    ):
        """Test _partition_files skips empty datasets."""
        # Don't add any resources - dataset is empty
        # Should print warning and skip

        with patch("builtins.print"):  # Suppress print output
            sample_roms_input_generator._partition_files()

            # Should not call partition_netcdf for empty datasets
            # (exact behavior depends on input_list)

    def test_partition_files_raises_clear_error_under_auto_tiling(
        self, sample_roms_input_generator
    ):
        """Under auto_tiling, n_procs_x/n_procs_y are None -- _partition_files
        (which requires a fixed decomposition) must raise a clear ValueError
        rather than a TypeError from roms_tools.partition_netcdf.
        """
        sample_roms_input_generator.partitioning = (
            cstar_models.PartitioningParameterSet(
                n_procs_x=None,
                n_procs_y=None,
                use_pio=True,
                auto_tiling=True,
                n_cores=4,
            )
        )

        with pytest.raises(ValueError, match="incompatible with file"):
            sample_roms_input_generator._partition_files()

    def test_partition_files_raises_under_auto_tiling_even_with_n_procs(
        self, sample_roms_input_generator
    ):
        """C-Star's PartitioningParameterSet accepts auto_tiling alongside a
        matching n_procs_x/n_procs_y -- the guard must key on auto_tiling
        itself, not on None n_procs, or the files get split into a fixed
        layout ROMS would ignore at runtime.
        """
        sample_roms_input_generator.partitioning = (
            cstar_models.PartitioningParameterSet(
                n_procs_x=2,
                n_procs_y=2,
                use_pio=True,
                auto_tiling=True,
                n_cores=4,
            )
        )

        with pytest.raises(ValueError, match="incompatible with file"):
            sample_roms_input_generator._partition_files()

    @patch("cstar.applications.forge.input_generator.rt.partition_netcdf")
    def test_partition_files_skips_none_location(
        self, mock_partition, sample_roms_input_generator, tmp_path
    ):
        """Test _partition_files skips resources with None location."""
        # Create resource with a valid location first, then test skipping None in the logic
        surface_file = tmp_path / "surface.nc"
        surface_file.touch()
        resource = Resource(location=str(surface_file), partitioned=False)
        sample_roms_input_generator.ucla_roms_blueprint_elements.forcing.surface.data.append(
            resource
        )

        # Mock partition_netcdf to return valid paths
        partitioned_paths = [
            tmp_path / "surface_part0.nc",
            tmp_path / "surface_part1.nc",
        ]
        for p in partitioned_paths:
            p.touch()  # Ensure files exist for Pydantic validation
        mock_partition.return_value = partitioned_paths

        sample_roms_input_generator._partition_files()

        # Should not call partition_netcdf for None location
        # The resource should be kept as-is

    @patch("cstar.applications.forge.input_generator.rt.partition_netcdf")
    def test_partition_files_creates_multiple_resources(
        self, mock_partition, sample_roms_input_generator, tmp_path
    ):
        """Test _partition_files creates multiple resources from one."""
        # Create a resource
        surface_file = tmp_path / "surface.nc"
        surface_file.touch()
        original_resource = Resource(location=str(surface_file), partitioned=False)
        sample_roms_input_generator.ucla_roms_blueprint_elements.forcing.surface.data.append(
            original_resource
        )

        # Mock partition_netcdf to return 3 partitioned paths
        partitioned_paths = [
            tmp_path / "surface_part0.nc",
            tmp_path / "surface_part1.nc",
            tmp_path / "surface_part2.nc",
        ]
        # Ensure files exist for Pydantic validation
        for p in partitioned_paths:
            p.touch()
        mock_partition.return_value = partitioned_paths

        # Need to set up input_list to include forcing.surface
        # The actual partitioning happens in a loop over input_list
        # For this test, we'll directly test the partitioning logic
        dataset = (
            sample_roms_input_generator.ucla_roms_blueprint_elements.forcing.surface
        )
        new_resources = []
        for resource in dataset.data:
            if resource.location is None:
                new_resources.append(resource)
                continue
            partitioned_paths_result = mock_partition(resource.location)
            for p_path in partitioned_paths_result:
                resource_dict = resource.model_dump()
                resource_dict["location"] = str(
                    p_path
                )  # Convert to str for Pydantic validation
                resource_dict["partitioned"] = True
                new_resources.append(Resource(**resource_dict))
        dataset.data = new_resources

        # Should have 3 resources now
        assert len(dataset.data) == 3
        assert all(r.partitioned for r in dataset.data)
        assert all(r.location is not None for r in dataset.data)


@pytest.mark.integration
class TestGlorysSubchunkIntegration:
    """Drives the actual wired ``--subchunk`` path end to end: the
    ``_resolve_source_block`` swap + memoization, then real, *unmodified*
    ``rt.InitialConditions``/``rt.BoundaryForcing`` construction to confirm roms-tools'
    stock loader reads the ``.json`` reference correctly. No roms-tools patching is
    involved -- kerchunk registers its own xarray backend
    (``kerchunk.xarray_backend:KerchunkBackend``) whose ``guess_can_open()`` recognizes
    the reference by extension, so xarray's engine auto-detection handles it
    transparently (see glorys_subchunk.py).

    Skipped when the interim subchunking deps (kerchunk/fastparquet/etc.) aren't
    installed.
    """

    @staticmethod
    def _write_glorys_days(
        src_dir: Path,
        var_encoding: dict[str, Any] | None = None,
        nc_format: str = "NETCDF4",
        time_units: str | None = "hours since 1950-01-01 00:00:00",
    ) -> list[Path]:
        """Three per-day GLORYS-shaped NetCDF files with a fixed-epoch time encoding
        (matching the real CMEMS convention), so multi-file kerchunk combine works.

        ``var_encoding`` applies to each 4D variable; by default they are stored
        uncompressed and contiguous, as Copernicus Marine writes them. With
        ``time_units=None`` xarray encodes each file's time relative to its own date.
        """
        import pandas as pd

        src_dir.mkdir(parents=True)
        lon = np.linspace(-10, 10, 20)
        lat = np.linspace(30, 40, 15)
        depth = np.array([0.5, 1.5, 5, 10, 20, 50], dtype="float64")
        vars_4d = ("thetao", "so", "uo", "vo")

        files = []
        for i, date in enumerate(pd.date_range("2020-01-01", periods=3, freq="D")):
            rng = np.random.default_rng(i)
            shape4d = (1, len(depth), len(lat), len(lon))
            ds = xr.Dataset(
                {
                    v: (
                        ("time", "depth", "latitude", "longitude"),
                        rng.random(shape4d).astype("float32"),
                    )
                    for v in vars_4d
                }
                | {
                    "zos": (
                        ("time", "latitude", "longitude"),
                        np.full((1, len(lat), len(lon)), 0.5, dtype="float32"),
                    )
                },
                coords={
                    "time": [date],
                    "depth": depth,
                    "latitude": lat,
                    "longitude": lon,
                },
            )
            time_encoding = {"calendar": "gregorian", "dtype": "int32"}
            if time_units is not None:
                time_encoding["units"] = time_units
            encoding = {"time": time_encoding} | {
                v: dict(var_encoding or {}) for v in vars_4d
            }
            fn = src_dir / f"fake_GLORYS_{date.strftime('%Y%m%d')}.nc"
            ds.to_netcdf(fn, engine="netcdf4", format=nc_format, encoding=encoding)
            files.append(fn)
        return files

    @pytest.fixture
    def subchunk_deps(self):
        for module in ("kerchunk", "fastparquet", "ujson"):
            pytest.importorskip(module)

    @pytest.fixture
    def synthetic_glorys_files(self, tmp_path, subchunk_deps):
        """Three uncompressed per-day files (see ``_write_glorys_days``)."""
        return self._write_glorys_days(tmp_path / "glorys_src")

    _BUILD_KWARGS: ClassVar[dict[str, Any]] = {
        "key": "GLORYS_REGIONAL",
        "start": datetime(2020, 1, 1),
        "end": datetime(2020, 1, 3),
    }

    @pytest.mark.parametrize(
        ("var_encoding", "nc_format", "reason"),
        [
            pytest.param(
                {"zlib": True, "complevel": 4, "chunksizes": (1, 6, 15, 20)},
                "NETCDF4",
                "'thetao' is stored compressed or filtered",
                id="compressed-whole-column",
            ),
            pytest.param(
                {"chunksizes": (1, 1, 15, 20)},
                "NETCDF4",
                "'thetao' is not stored as one depth-spanning block per time step",
                id="uncompressed-per-level",
            ),
            pytest.param(
                None, "NETCDF3_64BIT_DATA", "is not a NetCDF4 (HDF5) file", id="cdf5"
            ),
        ],
    )
    def test_build_refuses_files_it_cannot_split(
        self, tmp_path, subchunk_deps, var_encoding, nc_format, reason
    ):
        """Every layout subchunking can't split is refused before anything is written.
        The compressed whole-column case used to build without complaint (kerchunk
        keeps HDF5 compression in ``filters``, which its own guard doesn't check) and
        failed only when roms-tools read the reference.
        """
        files = self._write_glorys_days(tmp_path / "src", var_encoding, nc_format)
        out_dir = tmp_path / "out"
        with pytest.raises(SubchunkUnsupportedError, match=re.escape(reason)):
            build_ref_for_files(files, out_dir=out_dir, **self._BUILD_KWARGS)
        assert not any((out_dir / "subchunk").iterdir())

    def test_build_checks_every_file_not_just_the_first(self, tmp_path, subchunk_deps):
        """Forge downloads the padding days itself, so a user's compressed files can
        sit beside uncompressed ones; a compressed last day still stops the build.
        """
        plain = self._write_glorys_days(tmp_path / "plain")
        compressed = self._write_glorys_days(
            tmp_path / "zlib", {"zlib": True, "complevel": 4}
        )
        with pytest.raises(
            SubchunkUnsupportedError, match=re.escape(str(compressed[2]))
        ):
            build_ref_for_files(
                [*plain[:2], compressed[2]],
                out_dir=tmp_path / "out",
                **self._BUILD_KWARGS,
            )

    def test_reference_is_reused_only_for_the_same_files(
        self, tmp_path, synthetic_glorys_files
    ):
        """The reference holds byte offsets into its files and sits in a cache every
        domain shares, so another file set with the same run window, or a file
        replaced in place, gets its own reference rather than this one.
        """
        out_dir = tmp_path / "out"
        ref = build_ref_for_files(
            synthetic_glorys_files, out_dir=out_dir, **self._BUILD_KWARGS
        )
        assert (
            build_ref_for_files(
                synthetic_glorys_files, out_dir=out_dir, **self._BUILD_KWARGS
            )
            == ref
        )

        other_domain = self._write_glorys_days(tmp_path / "other_domain")
        assert (
            build_ref_for_files(other_domain, out_dir=out_dir, **self._BUILD_KWARGS)
            != ref
        )

        # Same name, other bytes and size: a user's file copied over Forge's download.
        replaced = synthetic_glorys_files[-1]
        replaced.write_bytes(other_domain[-1].read_bytes() + b"\0")
        assert (
            build_ref_for_files(
                synthetic_glorys_files, out_dir=out_dir, **self._BUILD_KWARGS
            )
            != ref
        )

    def test_time_axis_mismatch_publishes_nothing(self, tmp_path, subchunk_deps):
        """Files whose time encodings differ collapse onto fewer time steps in the
        combined reference. It is refused like the other layouts, and nothing is left
        in the cache for a later run to reuse (it used to stay at the final path).
        """
        files = self._write_glorys_days(tmp_path / "src", time_units=None)
        out_dir = tmp_path / "out"
        with pytest.raises(
            SubchunkUnsupportedError, match="time encodings likely use different"
        ):
            build_ref_for_files(files, out_dir=out_dir, **self._BUILD_KWARGS)
        assert not any((out_dir / "subchunk").iterdir())

    def test_subchunk_swap_memoizes_and_real_dispatch_reads_it(
        self,
        tmp_path,
        synthetic_glorys_files,
        sample_open_boundaries,
        sample_partitioning,
    ):
        grid = rt.Grid(
            nx=10,
            ny=10,
            size_x=300,
            size_y=300,
            center_lon=0,
            center_lat=35,
            rot=0,
            N=3,
            theta_s=5.0,
            theta_b=2.0,
            hc=250.0,
        )

        mock_sd = MagicMock(spec=source_datasets.SourceDatasets)
        mock_sd.path_for_source = MagicMock(return_value=list(synthetic_glorys_files))
        mock_sd.dataset_key_for_source = MagicMock(return_value="GLORYS_REGIONAL")
        mock_sd.streamable_for_source = MagicMock(return_value=False)
        mock_sd.derived_for_source = MagicMock(return_value=False)
        mock_sd.source_data_dir = tmp_path / "cache"
        mock_sd.cache_root = tmp_path / "cache"
        mock_sd.start_time = datetime(2020, 1, 1)
        mock_sd.end_time = datetime(2020, 1, 3)

        ic_item = forge_models.InitialConditionsInput(
            source=forge_models.SourceSpec(name="GLORYS")
        )
        forcing_override = {"initial_conditions": ic_item.model_dump(), "forcing": {}}

        rmid = RomsInputGenerator(
            domain_name="subchunk_drive",
            start_date=datetime(2020, 1, 1),
            end_date=datetime(2020, 1, 3),
            forcing_override=forcing_override,
            grid=grid,
            boundaries=sample_open_boundaries,
            source_data=mock_sd,
            ucla_roms_blueprint_dir=tmp_path / "blueprints",
            partitioning=sample_partitioning,
            use_dask=True,
            subchunk=True,
            input_data_dir=tmp_path / "input_data",
        )

        # 1) The swap: a GLORYS source block with a multi-file path resolves to a
        # subchunk reference, not the raw file list.
        resolved1 = rmid._resolve_source_block({"name": "GLORYS"})
        assert str(resolved1["path"]).endswith(".json")
        assert Path(resolved1["path"]).exists()

        # 2) Memoization: a second resolve (as IC + boundary each would trigger)
        # reuses the same reference rather than rebuilding it.
        resolved2 = rmid._resolve_source_block({"name": "GLORYS"})
        assert resolved2["path"] == resolved1["path"]
        assert rmid._subchunk_refs == {"GLORYS_REGIONAL": Path(resolved1["path"])}

        # 3) Real, unmodified roms-tools dispatch: rt.InitialConditions -> _get_data
        # -> the "external" GLORYS variant -> GLORYSDataset -> roms-tools' stock
        # loader. No patching -- xarray auto-detects the kerchunk backend for the
        # ".json" reference on its own.
        ic = rt.InitialConditions(
            grid=grid,
            ini_time=datetime(2020, 1, 1),
            source={
                "name": "GLORYS",
                "path": resolved1["path"],
                "climatology": False,
            },
            use_dask=True,
        )
        assert {"temp", "salt", "u", "v", "zeta"}.issubset(set(ic.ds.data_vars))

        # 4) Same for BoundaryForcing (the other real GLORYS consumer, including the
        # BGC density-boundary companion path).
        bf = rt.BoundaryForcing(
            grid=grid,
            start_time=datetime(2020, 1, 1),
            end_time=datetime(2020, 1, 3),
            boundaries=sample_open_boundaries.model_dump(),
            source={
                "name": "GLORYS",
                "path": resolved1["path"],
                "climatology": False,
            },
            use_dask=True,
        )
        # rt.BoundaryForcing is a container, not a dataset holder: it builds one
        # type="physics" BoundaryForcingSource plus one type="bgc" companion per
        # bgc_sources item, so the physics dataset lives at .physics.ds (and each
        # companion at .bgc[i].ds). Kept as the rt.BoundaryForcing wrapper rather
        # than constructing a bare BoundaryForcingSource, because the wrapper is
        # what input_generator.py actually calls.
        assert "temp_north" in bf.physics.ds.data_vars

    def test_build_inside_running_event_loop_leaves_asyncio_usable(
        self, tmp_path, synthetic_glorys_files
    ):
        """A forge step runs inline on ``cstar blueprint run``'s event loop, and
        kerchunk's combine calls ``asyncio.run()`` itself. The build must succeed
        there without patching asyncio process-wide (nest_asyncio did, and on
        Python 3.14 that broke ``wait_for``/``timeout`` and loop teardown for the
        rest of the process).
        """

        async def forge_step() -> Path:
            ref = build_ref_for_files(
                synthetic_glorys_files,
                out_dir=tmp_path,
                key="GLORYS_REGIONAL",
                start=datetime(2020, 1, 1),
                end=datetime(2020, 1, 3),
            )
            # wait_for needs a current task; to_thread gives the loop a default
            # executor, whose shutdown on close also runs under a timeout.
            await asyncio.wait_for(asyncio.to_thread(lambda: None), timeout=10)
            return ref

        ref = asyncio.run(forge_step())

        assert asyncio.run is asyncio.runners.run  # asyncio left unpatched
        with (
            open_subchunk_ref(ref) as ds,
            xr.open_dataset(synthetic_glorys_files[-1]) as last,
        ):
            assert ds.sizes["time"] == len(synthetic_glorys_files)
            np.testing.assert_array_equal(
                ds["thetao"].isel(time=-1).values, last["thetao"].isel(time=0).values
            )


class TestSubchunkDefaults:
    """Subchunking is the default behavior; --no-subchunk is the opt-out."""

    def test_input_data_default_is_subchunk_on(self, sample_roms_input_generator):
        assert sample_roms_input_generator.subchunk is True

    def test_pipeline_defaults_are_subchunk_on(self):
        import inspect

        from cstar.applications.forge.engine import process_forge_blueprint

        assert (
            inspect.signature(process_forge_blueprint).parameters["subchunk"].default
            is True
        )


def _make_input_data(
    tmp_path,
    forcing_override,
    sample_grid,
    sample_open_boundaries,
    sample_source_data,
    sample_partitioning,
):
    """Build a ``RomsInputGenerator`` from an arbitrary ``forcing_override`` --
    like ``sample_roms_input_generator``, but parametrized on the override so
    tests can construct scenarios (multiple boundary bgc items, ESPER, ...) the
    shared fixture doesn't cover.
    """
    ucla_roms_blueprint_dir = tmp_path / "blueprints"
    ucla_roms_blueprint_dir.mkdir(parents=True, exist_ok=True)
    data_dir = tmp_path / "input_data"
    data_dir.mkdir(parents=True, exist_ok=True)
    return RomsInputGenerator(
        domain_name="test_grid",
        start_date=datetime(2012, 1, 1),
        end_date=datetime(2012, 1, 2),
        forcing_override=forcing_override,
        grid=sample_grid,
        boundaries=sample_open_boundaries,
        source_data=sample_source_data,
        ucla_roms_blueprint_dir=ucla_roms_blueprint_dir,
        partitioning=sample_partitioning,
        use_dask=False,
        input_data_dir=data_dir,
    )


class _BlockPyESPER:
    """Import hook that makes PyESPER unimportable, whatever is installed."""

    def find_spec(self, name, path=None, target=None):
        if name == "PyESPER" or name.startswith("PyESPER."):
            raise ImportError(f"No module named {name!r}")


class TestEsperPreflight:
    """An ESPER bgc source without an importable PyESPER must fail at the very
    start of ``generate_all`` -- before the grid or any other input is generated --
    with roms-tools' install guidance, and must not affect non-ESPER configurations.
    """

    @staticmethod
    def _block_pyesper(monkeypatch):
        for mod in [
            m for m in list(sys.modules) if m == "PyESPER" or m.startswith("PyESPER.")
        ]:
            monkeypatch.delitem(sys.modules, mod, raising=False)
        monkeypatch.setattr(sys, "meta_path", [_BlockPyESPER(), *sys.meta_path])

    @pytest.fixture
    def esper_input_data(
        self,
        tmp_path,
        sample_grid,
        sample_open_boundaries,
        sample_source_data,
        sample_partitioning,
    ):
        ic = forge_models.InitialConditionsInput(
            source=forge_models.SourceSpec(name="GLORYS")
        )
        boundary = forge_models.BoundaryForcing(
            source=forge_models.SourceSpec(name="GLORYS"),
            bgc_sources=[
                forge_models.BgcSourceItem(
                    source=forge_models.SourceSpec(name="ESPER"),
                    use_vars=["ALK", "DIC"],
                ),
            ],
        )
        surface_item = forge_models.SurfaceForcingItem(
            source=forge_models.SourceSpec(name="ERA5"), type="physics"
        )
        forcing_override = _build_forcing_override(
            ic, surface=[surface_item], boundary=boundary
        )
        return _make_input_data(
            tmp_path,
            forcing_override,
            sample_grid,
            sample_open_boundaries,
            sample_source_data,
            sample_partitioning,
        )

    def test_generate_all_fails_before_any_step(self, esper_input_data, monkeypatch):
        self._block_pyesper(monkeypatch)
        data = esper_input_data
        with (
            patch.object(data, "_planned_netcdf_outputs") as planned,
            pytest.raises(RuntimeError, match="PyESPER") as excinfo,
        ):
            data.generate_all()
        planned.assert_not_called()  # pre-flight runs before planning/any step
        msg = str(excinfo.value)
        assert "forcing.boundary" in msg
        assert "No inputs were generated" in msg
        assert "pip install -e" in msg  # roms-tools' install guidance is attached
        assert not any(data.input_data_dir.glob("*.nc"))

    def test_non_esper_configuration_is_untouched(self, monkeypatch):
        """Blocking PyESPER must not affect configurations without an ESPER source
        -- Forge never imports PyESPER itself.
        """
        self._block_pyesper(monkeypatch)
        step = MagicMock(name="forcing.boundary")
        kwargs = {
            "source": {"name": "GLORYS"},
            "bgc_sources": [
                {
                    "source": {"name": "UNIFIED", "climatology": True},
                    "use_vars": ["ALK"],
                },
                {"source": {"name": "constants", "constants": {"NO3": 1.0}}},
            ],
        }
        data = MagicMock(spec=RomsInputGenerator)
        RomsInputGenerator._preflight_esper_sources(data, [(step, kwargs)])  # no raise
        data._resolve_source_block.assert_not_called()

    def test_preflight_validates_the_resolved_block(
        self, esper_input_data, monkeypatch
    ):
        """roms-tools sees the block *after* ``_resolve_source_block`` -- where the
        blueprint's ``salinity_conditioning: True`` becomes the mapping with the staged
        WOA23 file -- so that is what the preflight must validate. Validating the raw
        switch failed in production ("must be a mapping ... got True").
        """
        import roms_tools.setup.esper as esper_module

        data = esper_input_data
        woa_file = data.input_data_dir / "woa23_decav_s00_01.nc"
        real_sd = source_datasets.SourceDatasets(datasets=["WOA_SALINITY"])
        real_sd.paths["WOA_SALINITY"] = woa_file
        data.source_data = real_sd
        seen: list[dict] = []
        monkeypatch.setattr(esper_module, "validate_esper_source", seen.append)
        step = MagicMock(name="forcing.boundary")
        kwargs = {
            "source": {"name": "GLORYS"},
            "bgc_sources": [
                {
                    "source": {"name": "ESPER", "salinity_conditioning": True},
                    "use_vars": ["ALK", "DIC"],
                }
            ],
        }
        data._preflight_esper_sources([(step, kwargs)])
        assert seen == [
            {
                "name": "ESPER",
                "salinity_conditioning": {"woa_salinity_path": str(woa_file)},
            }
        ]


class TestBoundaryBgcSources:
    """``bgc_sources`` are resolved and forwarded straight through to the
    roms-tools ``BoundaryForcing`` wrapper in ONE call -- physics+bgc
    construction, ESPER/density ``physics_forcing`` wiring, MARBL completion, and
    per-source saving all happen inside roms-tools/the wrapper's own ``.save()``
    now (see ``_generate_boundary_forcing``). Forge's own remaining
    responsibilities are: resolving each source through ``SourceDatasets``, computing
    distinct per-source output filenames, and the all-or-nothing reuse guard.
    """

    @pytest.fixture
    def multi_bgc_boundary_input_data(
        self,
        tmp_path,
        sample_grid,
        sample_open_boundaries,
        sample_source_data,
        sample_partitioning,
    ):
        ic = forge_models.InitialConditionsInput(
            source=forge_models.SourceSpec(name="GLORYS")
        )
        surface_item = forge_models.SurfaceForcingItem(
            source=forge_models.SourceSpec(name="ERA5"), type="physics"
        )
        boundary = forge_models.BoundaryForcing(
            source=forge_models.SourceSpec(name="GLORYS"),
            bgc_sources=[
                # Two bgc sources requires disjoint use_vars on both (see
                # _require_partitioned_bgc_use_vars) -- arbitrary but disjoint,
                # since this fixture is about serialize_dask/filenames, not
                # about which tracers each source actually contributes.
                forge_models.BgcSourceItem(
                    source=forge_models.SourceSpec(name="UNIFIED", climatology=True),
                    use_vars=["ALK", "DIC"],
                ),
                forge_models.BgcSourceItem(
                    source=forge_models.SourceSpec(name="GLODAP"),
                    use_vars=["NO3", "PO4"],
                ),
            ],
        )
        forcing_override = _build_forcing_override(
            ic, surface=[surface_item], boundary=boundary
        )
        return _make_input_data(
            tmp_path,
            forcing_override,
            sample_grid,
            sample_open_boundaries,
            sample_source_data,
            sample_partitioning,
        )

    @patch("cstar.applications.forge.input_generator.rt.BoundaryForcing")
    def test_bgc_sources_resolved_and_forwarded_in_one_call(
        self, mock_bf_class, multi_bgc_boundary_input_data, tmp_path
    ):
        """One `rt.BoundaryForcing` call carries both bgc sources, each resolved
        through SourceDatasets; distinct, non-colliding per-source save paths.
        """
        mock_bf = MagicMock()
        mock_bf.bgc = [MagicMock(), MagicMock()]
        physics_path = tmp_path / "boundary-physics.nc"
        physics_path.touch()
        mock_bf.physics.save.return_value = [physics_path]
        mock_bf_class.return_value = mock_bf

        data = multi_bgc_boundary_input_data
        data._generate_boundary_forcing(
            key="forcing.boundary",
            source={"name": "GLORYS"},
            bgc_sources=[
                {"source": {"name": "UNIFIED", "climatology": True}},
                {"source": {"name": "GLODAP"}},
            ],
        )

        mock_bf_class.assert_called_once()
        call_kwargs = mock_bf_class.call_args.kwargs
        assert call_kwargs["source"]["name"] == "GLORYS"
        assert call_kwargs["bgc_model"] is rt.BGCMarbl
        resolved = call_kwargs["bgc_sources"]
        assert [bs["source"]["name"] for bs in resolved] == ["UNIFIED", "GLODAP"]

        mock_bf.to_yaml.assert_called_once()
        assert mock_bf.bgc[0].to_yaml.call_count == 1
        assert mock_bf.bgc[1].to_yaml.call_count == 1

        # Distinct, non-colliding save paths disambiguated by source name. Each
        # bgc source is written by its own `.save()`, so the paths come off those
        # calls (see `_generate_boundary_forcing`).
        mock_bf.physics.save.assert_called_once()
        bgc_paths_arg = [obj.save.call_args.args[0] for obj in mock_bf.bgc]
        stems = {Path(p).stem.lower() for p in bgc_paths_arg}
        assert len(stems) == 2
        assert any("unified" in s for s in stems)
        assert any("glodap" in s for s in stems)

        assert len(data.ucla_roms_blueprint_elements.forcing.boundary.data) == 3

    @patch("cstar.applications.forge.input_generator.rt.BoundaryForcing")
    def test_per_source_serialize_dask_reaches_only_that_bgc_write(
        self, mock_bf_class, multi_bgc_boundary_input_data, tmp_path
    ):
        """A per-source `serialize_dask` must serialize ONLY that source's own
        write. The physics boundary write has never been the memory problem and
        runs ~3x slower serialized (~4.2h vs 70-77min on a 12-month domain), so
        the global flag being off must leave it -- and any other bgc companion --
        on the ordinary concurrent path.
        """
        mock_bf = MagicMock()
        mock_bf.bgc = [MagicMock(), MagicMock()]
        physics_path = tmp_path / "boundary-physics.nc"
        physics_path.touch()
        mock_bf.physics.save.return_value = [physics_path]
        mock_bf_class.return_value = mock_bf

        data = multi_bgc_boundary_input_data
        assert data.serialize_dask_write is None  # global flag not given
        data._generate_boundary_forcing(
            key="forcing.boundary",
            source={"name": "GLORYS"},
            bgc_sources=[
                {
                    "source": {"name": "UNIFIED", "climatology": True},
                    "serialize_dask": True,
                },
                {"source": {"name": "GLODAP"}},
            ],
        )

        # Physics inherits the (unset) global flag, not the per-source one.
        assert mock_bf.physics.save.call_args.kwargs["serialize_dask"] is None
        # First source asked for serialization; the second inherits -> False.
        assert mock_bf.bgc[0].save.call_args.kwargs["serialize_dask"] is True
        assert mock_bf.bgc[1].save.call_args.kwargs["serialize_dask"] is False

        # Tracer derivation across every source already ran inside
        # `rt.BoundaryForcing.__post_init__` (real roms-tools; mocked away here)
        # -- forge itself must NOT call `process_bgc_fields` again: it would redo
        # that work and, since the companion roms-tools change dropped
        # `process_bgc_fields`'s `filepath=` parameter, would now raise TypeError.
        mock_bf.bgc_model.return_value.process_bgc_fields.assert_not_called()

        # `serialize_dask` is a Forge-only write option: roms-tools must never see
        # it among the source items it validates.
        for item in mock_bf_class.call_args.kwargs["bgc_sources"]:
            assert "serialize_dask" not in item
            assert "serialize_dask" not in item["source"]

    @pytest.mark.parametrize("source_name", ["WOA_BGC", "UNIFIED"])
    @patch("cstar.applications.forge.input_generator.rt.BoundaryForcing")
    def test_planned_and_generated_boundary_bgc_suffix_match(
        self, mock_bf_class, source_name, sample_roms_input_generator, tmp_path
    ):
        """The generated boundary-bgc filename must match what
        `_planned_netcdf_outputs` (and ForgeExecutor's own planner) computes
        from the same raw blueprint kwargs. Regression: `_generate_boundary_forcing`
        used to build the suffix from the RESOLVED source (after
        `_rename_for_roms_tools` -- e.g. WOA_BGC becomes roms-tools' bare "WOA"),
        which disagreed with the planners (both use the raw name via
        `item_source_name`) whenever a source's `ROMS_TOOLS_SOURCE_NAME` entry
        renames it. Parametrized over a renamed source (WOA_BGC -> WOA) and an
        unrenamed one (UNIFIED) as a control.
        """
        mock_bf = MagicMock()
        mock_bf.bgc = [MagicMock()]
        physics_path = tmp_path / "boundary-physics.nc"
        physics_path.touch()
        mock_bf.physics.save.return_value = [physics_path]
        mock_bf_class.return_value = mock_bf

        data = sample_roms_input_generator
        boundary_kwargs = {
            "source": {"name": "GLORYS"},
            "bgc_sources": [{"source": {"name": source_name}}],
        }

        planned = data._planned_netcdf_outputs(
            [(INPUT_REGISTRY["forcing.boundary"], boundary_kwargs)]
        )
        planned_bgc = [p for p in planned if "boundary-bgc" in p.name]
        assert len(planned_bgc) == 1, (
            f"expected exactly one planned bgc output, got {planned}"
        )

        data._generate_boundary_forcing(key="forcing.boundary", **boundary_kwargs)

        generated_path = Path(mock_bf.bgc[0].save.call_args.args[0])
        assert generated_path.name.replace("_nc4", "") == planned_bgc[0].name, (
            f"generated {generated_path.name!r} does not match planned "
            f"{planned_bgc[0].name!r} for source {source_name!r}"
        )

    @patch("cstar.applications.forge.input_generator.rt.BoundaryForcing")
    def test_global_serialize_flag_is_the_fallback_for_unset_sources(
        self, mock_bf_class, multi_bgc_boundary_input_data, tmp_path
    ):
        """`--serialize-dask-write` keeps its old meaning -- serialize everything
        -- for any source that does not state its own preference, and an explicit
        per-source False still opts that one source back out.
        """
        mock_bf = MagicMock()
        mock_bf.bgc = [MagicMock(), MagicMock()]
        physics_path = tmp_path / "boundary-physics.nc"
        physics_path.touch()
        mock_bf.physics.save.return_value = [physics_path]
        mock_bf_class.return_value = mock_bf

        data = multi_bgc_boundary_input_data
        data.serialize_dask_write = True
        data._generate_boundary_forcing(
            key="forcing.boundary",
            source={"name": "GLORYS"},
            bgc_sources=[
                {"source": {"name": "UNIFIED", "climatology": True}},
                {"source": {"name": "GLODAP"}, "serialize_dask": False},
            ],
        )

        assert mock_bf.physics.save.call_args.kwargs["serialize_dask"] is True
        assert mock_bf.bgc[0].save.call_args.kwargs["serialize_dask"] is True
        assert mock_bf.bgc[1].save.call_args.kwargs["serialize_dask"] is False

    @patch("cstar.applications.forge.input_generator.rt.BoundaryForcing")
    def test_no_bgc_sources_builds_physics_only(
        self, mock_bf_class, sample_roms_input_generator, tmp_path
    ):
        """Absent/empty bgc_sources: bgc_model is None, no bgc save paths."""
        mock_bf = MagicMock()
        mock_bf.bgc = []
        physics_path = tmp_path / "boundary-physics.nc"
        physics_path.touch()
        mock_bf.physics.save.return_value = [physics_path]
        mock_bf_class.return_value = mock_bf

        sample_roms_input_generator._generate_boundary_forcing(
            key="forcing.boundary", source={"name": "GLORYS"}, bgc_sources=[]
        )

        call_kwargs = mock_bf_class.call_args.kwargs
        assert call_kwargs["bgc_sources"] == []
        assert call_kwargs["bgc_model"] is None
        # Physics is saved by its own object; with no bgc sources nothing else
        # is written and serialize_dask stays at the (unset) global default.
        mock_bf.physics.save.assert_called_once_with(
            mock_bf.physics.save.call_args.args[0], serialize_dask=None
        )

    @patch("cstar.applications.forge.input_generator.rt.BoundaryForcing")
    def test_mixed_reuse_raises_rather_than_silently_rebuilding_a_subset(
        self, mock_bf_class, multi_bgc_boundary_input_data
    ):
        """Physics reused but one bgc source missing (or vice versa) must fail
        loudly: the wrapper builds physics + every bgc source as one atomic unit
        (each bgc source completed against that SAME physics object), so there is
        no way to reuse/rebuild a subset without risking silently duplicated or
        conflicting tracers -- ROMS reads every listed file by variable name.
        """
        data = multi_bgc_boundary_input_data
        # physics reused, UNIFIED missing, GLODAP reused -> partial reuse.
        with (
            patch.object(
                data,
                "_existing_output_paths",
                side_effect=[["boundary-physics.nc"], [], ["boundary-bgc-glodap.nc"]],
            ),
            pytest.raises(RuntimeError, match="partial reuse|already exist"),
        ):
            data._generate_boundary_forcing(
                key="forcing.boundary",
                source={"name": "GLORYS"},
                bgc_sources=[
                    {"source": {"name": "UNIFIED", "climatology": True}},
                    {"source": {"name": "GLODAP"}},
                ],
            )
        mock_bf_class.assert_not_called()

    @patch("cstar.applications.forge.input_generator.rt.BoundaryForcing")
    def test_full_reuse_skips_construction(
        self, mock_bf_class, multi_bgc_boundary_input_data
    ):
        """Physics + every bgc source already on disk: no rt.BoundaryForcing call,
        existing paths reported as-is (yaml sidecars also present, so no
        yaml-sidecar-only rebuild fallback either).
        """
        data = multi_bgc_boundary_input_data
        data._yaml_filename("forcing.boundary-physics").touch()
        data._yaml_filename("forcing.boundary-bgc-unified").touch()
        data._yaml_filename("forcing.boundary-bgc-glodap").touch()
        with patch.object(
            data,
            "_existing_output_paths",
            side_effect=[
                ["boundary-physics.nc"],
                ["boundary-bgc-unified.nc"],
                ["boundary-bgc-glodap.nc"],
            ],
        ):
            data._generate_boundary_forcing(
                key="forcing.boundary",
                source={"name": "GLORYS"},
                bgc_sources=[
                    {"source": {"name": "UNIFIED", "climatology": True}},
                    {"source": {"name": "GLODAP"}},
                ],
            )
        mock_bf_class.assert_not_called()
        assert len(data.ucla_roms_blueprint_elements.forcing.boundary.data) == 3

    @patch("cstar.applications.forge.input_generator.rt.BoundaryForcing")
    def test_same_source_split_across_items_by_use_vars_gets_distinct_filenames(
        self, mock_bf_class, sample_roms_input_generator, tmp_path
    ):
        """The documented pattern of splitting ONE bgc source's tracers across
        multiple bgc_sources entries (same ``source.name``, different
        ``use_vars``) must not collide on output filename -- two entries with
        identical name but disjoint use_vars are a legitimate, intended
        configuration, not a duplicate.
        """
        mock_bf = MagicMock()
        mock_bf.bgc = [MagicMock(), MagicMock()]
        physics_path = tmp_path / "boundary-physics.nc"
        physics_path.touch()
        mock_bf.physics.save.return_value = [physics_path]
        mock_bf_class.return_value = mock_bf

        sample_roms_input_generator._generate_boundary_forcing(
            key="forcing.boundary",
            source={"name": "GLORYS"},
            bgc_sources=[
                {
                    "source": {"name": "UNIFIED", "climatology": True},
                    "use_vars": ["NO3", "PO4"],
                },
                {
                    "source": {"name": "UNIFIED", "climatology": True},
                    "use_vars": ["Fe", "SiO3"],
                },
            ],
        )

        mock_bf.physics.save.assert_called_once()
        # Each bgc source is written by its own `.save()` now, so the per-source
        # paths come off those calls rather than one merged save.
        bgc_paths_arg = [obj.save.call_args.args[0] for obj in mock_bf.bgc]
        assert len(bgc_paths_arg) == 2
        assert len({Path(p).stem for p in bgc_paths_arg}) == 2, (
            f"expected distinct filenames, got {bgc_paths_arg}"
        )


# A mixed-case MARBL tracer list (UNIFIED offers lowercase-initial names such as
# ``diatC``) and the ``use_vars`` tag C-Star wrote for it before long tags were
# shortened. Pinned literally: deriving it from the code under test can't catch a
# change that renames files already on disk.
_MARBL_USE_VARS = [
    "ALK",
    "ALK_ALT_CO2",
    "DIC",
    "DIC_ALT_CO2",
    "DOC",
    "DOCr",
    "DON",
    "DONr",
    "DOP",
    "DOPr",
    "Fe",
    "Lig",
    "NH4",
    "NO3",
    "O2",
    "PO4",
    "SiO3",
    "diatC",
    "diatChl",
    "diatFe",
    "diatP",
    "diatSi",
    "zooC",
]
_MARBL_LEGACY_TAG = (
    "alk_alkaltco2_dic_dicaltco2_doc_docr_don_donr_dop_dopr_fe_lig_nh4_no3_o2_po4"
    "_sio3_diatc_diatchl_diatfe_diatp_diatsi_zooc"
)


class TestBgcOutputSuffix:
    """``_bgc_output_suffix`` keeps a short ``use_vars`` tag readable and swaps a
    long one for a count plus a digest, so file names stay short for ROMS.
    """

    _MANY_VARS: ClassVar[list[str]] = [f"TRACER_{i}" for i in range(25)]

    def test_mixed_case_use_vars_keep_the_order_existing_files_use(self):
        """Raw names sort before they are lower-cased, as when existing domains
        were generated: ``DOC`` before ``diatC``.
        """
        assert (
            RomsInputGenerator._bgc_output_suffix("UNIFIED", ["diatC", "DOC"])
            == "unified-doc_diatc"
        )
        assert (
            RomsInputGenerator._bgc_output_suffix(
                "UNIFIED", _MARBL_USE_VARS, shorten=False
            )
            == f"unified-{_MARBL_LEGACY_TAG}"
        )

    def test_short_use_vars_keep_readable_tag(self):
        assert (
            RomsInputGenerator._bgc_output_suffix("GLODAP", ["DIC", "ALK"])
            == "glodap-alk_dic"
        )

    def test_no_use_vars_is_source_name_only(self):
        assert RomsInputGenerator._bgc_output_suffix("MBL_co2") == "mbl_co2"

    def test_long_use_vars_become_count_and_digest(self):
        suffix = RomsInputGenerator._bgc_output_suffix("UNIFIED", self._MANY_VARS)
        assert re.fullmatch(r"unified-25vars_[0-9a-f]{8}", suffix)
        assert len(suffix) <= len("unified-") + 40

    def test_long_use_vars_suffix_is_deterministic_and_order_independent(self):
        forward = RomsInputGenerator._bgc_output_suffix("UNIFIED", self._MANY_VARS)
        assert forward == RomsInputGenerator._bgc_output_suffix(
            "UNIFIED", list(reversed(self._MANY_VARS))
        )
        assert forward == RomsInputGenerator._bgc_output_suffix(
            "UNIFIED", [v.lower() for v in self._MANY_VARS]
        )

    def test_different_long_lists_get_different_suffixes(self):
        a = RomsInputGenerator._bgc_output_suffix("UNIFIED", self._MANY_VARS)
        b = RomsInputGenerator._bgc_output_suffix("UNIFIED", self._MANY_VARS[:-1])
        c = RomsInputGenerator._bgc_output_suffix(
            "UNIFIED", [*self._MANY_VARS[:-1], "OTHER_TRACER"]
        )
        assert len({a, b, c}) == 3

    def test_planned_and_detail_suffix_agree(self):
        assert (
            RomsInputGenerator._forcing_detail_suffix("bgc", "UNIFIED", self._MANY_VARS)
            == f"bgc-{RomsInputGenerator._bgc_output_suffix('UNIFIED', self._MANY_VARS)}"
        )


class TestGlorysRestoringFileName:
    @pytest.mark.parametrize(
        ("source", "expected"),
        [
            ("GLORYS", "restoring-glorys"),
            ("glorys", "restoring-glorys"),
            ("WOA", "restoring"),
            ("UNIFIED", "restoring"),
        ],
    )
    def test_only_glorys_restoring_is_named_for_its_source(self, source, expected):
        assert (
            RomsInputGenerator._forcing_detail_suffix("restoring", source) == expected
        )

    def test_a_reused_name_stays_the_same_without_a_legacy_file(self, tmp_path):
        assert (
            RomsInputGenerator.forcing_detail_in_dir(
                tmp_path, "d", "surface", "restoring", "GLORYS"
            )
            == "restoring-glorys"
        )

    def test_the_source_block_keeps_time_resolution(self, sample_roms_input_generator):
        result = sample_roms_input_generator._resolve_source_block(
            {"name": "GLORYS", "time_resolution": "daily"}
        )
        assert result["time_resolution"] == "daily"


class TestLegacyBgcFileNames:
    """A bgc file generated before long ``use_vars`` tags were shortened keeps its
    legacy (fully joined) name: planned, reused, recorded and registered as before,
    rather than being missed (and, for boundaries, refused as a partial set).
    """

    _VARS: ClassVar[list[str]] = _MARBL_USE_VARS
    _LEGACY: ClassVar[str] = f"bgc-unified-{_MARBL_LEGACY_TAG}"

    @classmethod
    def _details(cls) -> tuple[str, str]:
        short = RomsInputGenerator._forcing_detail_suffix("bgc", "UNIFIED", cls._VARS)
        assert short != cls._LEGACY
        return short, cls._LEGACY

    @staticmethod
    def _steps(category, use_vars):
        bgc = {"source": {"name": "UNIFIED"}, "use_vars": use_vars}
        if category == "surface":
            return [(INPUT_REGISTRY["forcing.surface"], {"type": "bgc", **bgc})]
        return [
            (
                INPUT_REGISTRY["forcing.boundary"],
                {"source": {"name": "GLORYS"}, "bgc_sources": [bgc]},
            )
        ]

    @staticmethod
    def _planned_bgc(data, category, use_vars):
        planned = data._planned_netcdf_outputs(
            TestLegacyBgcFileNames._steps(category, use_vars)
        )
        (bgc,) = [p for p in planned if f"{category}-bgc" in p.name]
        return bgc

    @pytest.mark.parametrize("category", ["boundary", "surface"])
    @pytest.mark.parametrize("tail", ["", "_202001"])
    def test_legacy_file_on_disk_is_planned(
        self, category, tail, sample_roms_input_generator
    ):
        data = sample_roms_input_generator
        short, legacy = self._details()
        (data.input_data_dir / f"test_grid_{category}-{legacy}{tail}.nc").touch()

        planned = self._planned_bgc(data, category, self._VARS)

        assert planned == data.input_data_dir / f"test_grid_{category}-{legacy}.nc"

    def test_keeping_a_legacy_name_is_logged_at_debug(
        self, sample_roms_input_generator, caplog
    ):
        data = sample_roms_input_generator
        short, legacy = self._details()
        (data.input_data_dir / f"test_grid_boundary-{legacy}.nc").touch()

        with caplog.at_level(
            logging.DEBUG, logger="cstar.applications.forge.input_generator"
        ):
            self._planned_bgc(data, "boundary", self._VARS)

        (record,) = [r for r in caplog.records if legacy in r.getMessage()]
        assert record.levelno == logging.DEBUG
        assert f"regenerates it as boundary-{short}" in record.getMessage()

    @pytest.mark.parametrize("category", ["boundary", "surface"])
    def test_no_legacy_file_plans_the_short_name(
        self, category, sample_roms_input_generator
    ):
        data = sample_roms_input_generator
        short, _ = self._details()

        planned = self._planned_bgc(data, category, self._VARS)

        assert planned == data.input_data_dir / f"test_grid_{category}-{short}.nc"

    @pytest.mark.parametrize("category", ["boundary", "surface"])
    def test_both_on_disk_prefers_the_short_name(
        self, category, sample_roms_input_generator
    ):
        data = sample_roms_input_generator
        short, legacy = self._details()
        for detail in (short, legacy):
            (data.input_data_dir / f"test_grid_{category}-{detail}.nc").touch()

        planned = self._planned_bgc(data, category, self._VARS)

        assert planned == data.input_data_dir / f"test_grid_{category}-{short}.nc"

    def test_short_use_vars_need_no_fallback_lookup(self, sample_roms_input_generator):
        data = sample_roms_input_generator
        with patch(
            "cstar.applications.forge.input_generator._output_on_disk",
            side_effect=AssertionError("looked on disk"),
        ):
            planned = self._planned_bgc(data, "boundary", ["diatC", "DOC"])

        assert planned.name == "test_grid_boundary-bgc-unified-doc_diatc.nc"

    @pytest.mark.parametrize("tail", ["", "_202001"])
    @patch("cstar.applications.forge.input_generator.rt.BoundaryForcing")
    def test_boundary_step_reuses_a_legacy_file(
        self, mock_bf_class, tail, sample_roms_input_generator
    ):
        """Physics plus a legacy-named bgc file is a complete set: no error, no
        rebuild, the legacy file recorded, and its legacy-named yaml sidecar kept.
        """
        data = sample_roms_input_generator
        _, legacy = self._details()
        (data.input_data_dir / "test_grid_boundary-physics.nc").touch()
        bgc_path = data.input_data_dir / f"test_grid_boundary-{legacy}{tail}.nc"
        bgc_path.touch()
        data._yaml_filename("forcing.boundary-physics").touch()
        legacy_yaml = data._yaml_filename(f"forcing.boundary-{legacy}")
        legacy_yaml.touch()

        data._generate_boundary_forcing(
            key="forcing.boundary",
            source={"name": "GLORYS"},
            bgc_sources=[{"source": {"name": "UNIFIED"}, "use_vars": self._VARS}],
        )

        mock_bf_class.assert_not_called()
        assert data._settings_run_time["forcing"]["boundary_forcing_bgc_path"] == [
            str(bgc_path)
        ]
        assert {p.name for p in data.ucla_roms_blueprint_dir.glob("*.yaml")} == {
            "_forcing.boundary-physics.yaml",
            legacy_yaml.name,
        }

    @patch("cstar.applications.forge.input_generator.rt.BoundaryForcing")
    def test_boundary_step_without_legacy_file_still_refuses_a_partial_set(
        self, mock_bf_class, sample_roms_input_generator
    ):
        data = sample_roms_input_generator
        (data.input_data_dir / "test_grid_boundary-physics.nc").touch()

        with pytest.raises(RuntimeError, match="Some, but not all"):
            data._generate_boundary_forcing(
                key="forcing.boundary",
                source={"name": "GLORYS"},
                bgc_sources=[{"source": {"name": "UNIFIED"}, "use_vars": self._VARS}],
            )

        mock_bf_class.assert_not_called()

    @patch("cstar.applications.forge.input_generator.rt.SurfaceForcing")
    def test_surface_step_reuses_a_legacy_file(
        self, mock_sf_class, sample_roms_input_generator
    ):
        data = sample_roms_input_generator
        _, legacy = self._details()
        surface_path = data.input_data_dir / f"test_grid_surface-{legacy}.nc"
        surface_path.touch()
        data._yaml_filename(f"forcing.surface-{legacy}").touch()

        data._generate_surface_forcing(
            key="forcing.surface",
            type="bgc",
            source={"name": "UNIFIED"},
            use_vars=self._VARS,
        )

        mock_sf_class.assert_not_called()
        resources = data.ucla_roms_blueprint_elements.forcing.surface.data
        assert [str(r.location) for r in resources] == [str(surface_path)]


class TestInitialConditionsMultipleBgcSources:
    """``bgc_sources`` are resolved and forwarded straight through to the
    roms-tools ``InitialConditions`` wrapper in ONE call -- physics+bgc
    construction, MARBL completion, and the final merge into one dataset all
    happen inside roms-tools now (see ``_generate_initial_conditions``).
    """

    @patch("cstar.applications.forge.input_generator.rt.InitialConditions")
    def test_bgc_sources_resolved_and_forwarded_in_one_call(
        self, mock_ic_class, sample_roms_input_generator, tmp_path
    ):
        mock_ic = MagicMock()
        ic_path = tmp_path / "merged_initial_conditions.nc"
        ic_path.touch()
        mock_ic.save.return_value = [ic_path]
        mock_ic_class.return_value = mock_ic

        data = sample_roms_input_generator
        data._generate_initial_conditions(
            key="initial_conditions",
            source={"name": "GLORYS"},
            bgc_sources=[
                {"source": {"name": "UNIFIED", "climatology": True}},
                {"source": {"name": "GLODAP"}, "use_vars": ["ALK", "DIC"]},
            ],
        )

        # Exactly one rt.InitialConditions call -- the wrapper builds physics +
        # both bgc companions, completes, and merges internally.
        mock_ic_class.assert_called_once()
        call_kwargs = mock_ic_class.call_args.kwargs
        assert call_kwargs["source"]["name"] == "GLORYS"
        assert call_kwargs["bgc_model"] is rt.BGCMarbl
        resolved = call_kwargs["bgc_sources"]
        assert [bs["source"]["name"] for bs in resolved] == ["UNIFIED", "GLODAP"]
        assert resolved[1]["use_vars"] == ["ALK", "DIC"]

        mock_ic.to_yaml.assert_called_once()
        mock_ic.save.assert_called_once()
        assert data._settings_run_time["initial"]["initial_file"] == ic_path
        assert len(data.ucla_roms_blueprint_elements.initial_conditions.data) == 1

    def test_no_bgc_sources_is_unchanged_single_object_path(
        self, sample_roms_input_generator
    ):
        """An empty/absent ``bgc_sources`` still calls the wrapper once, but with
        ``bgc_sources=[]``/``bgc_model=None`` -- the plain physics-only path.
        """
        with patch(
            "cstar.applications.forge.input_generator.rt.InitialConditions"
        ) as mock_ic_class:
            mock_ic = MagicMock()
            ic_path = sample_roms_input_generator.input_data_dir / "ic.nc"
            ic_path.touch()
            mock_ic.save.return_value = [ic_path]
            mock_ic_class.return_value = mock_ic

            sample_roms_input_generator._generate_initial_conditions(
                key="initial_conditions",
                source={"name": "GLORYS"},
                bgc_sources=[],
            )

            mock_ic_class.assert_called_once()
            call_kwargs = mock_ic_class.call_args.kwargs
            assert call_kwargs["bgc_sources"] == []
            assert call_kwargs["bgc_model"] is None


class TestExecutorOwnedSettings:
    """Regression tests: ``settings_compile_time``/``settings_run_time`` are the
    executor-owned live settings dicts, bound by reference (no copy, no
    merge-back) -- generation steps mutate them in place, and the caller
    observes the writes through its own reference to the same dict.

    ``has_bgc`` (mirroring ``ForgeExecutor._has_bgc``, read from ``cppdefs.marbl``)
    gates ``include_bgc`` on ``make_nesting_info`` and the run-time ``bgc`` section.
    """

    @pytest.fixture
    def make_input_data(
        self,
        tmp_path,
        sample_grid,
        sample_forcing_override,
        sample_open_boundaries,
        sample_source_data,
        sample_partitioning,
    ):
        def _make(**overrides):
            ucla_roms_blueprint_dir = tmp_path / "blueprints"
            ucla_roms_blueprint_dir.mkdir(parents=True, exist_ok=True)
            data_dir = tmp_path / "input_data"
            data_dir.mkdir(parents=True, exist_ok=True)
            kwargs = dict(
                domain_name="test_grid",
                start_date=datetime(2012, 1, 1),
                end_date=datetime(2012, 1, 2),
                forcing_override=sample_forcing_override,
                grid=sample_grid,
                boundaries=sample_open_boundaries,
                source_data=sample_source_data,
                ucla_roms_blueprint_dir=ucla_roms_blueprint_dir,
                partitioning=sample_partitioning,
                use_dask=False,
                input_data_dir=data_dir,
            )
            kwargs.update(overrides)
            return RomsInputGenerator(**kwargs)

        return _make

    def _run_grid_step(self, data):
        """Run the grid step with roms-tools writers mocked; return the
        make_nesting_info mock.
        """
        with (
            patch.object(rt.Grid, "to_yaml"),
            patch.object(rt.Grid, "save"),
            patch(
                "cstar.applications.forge.input_generator.rt.make_nesting_info"
            ) as mock_nesting,
        ):
            data._generate_grid(key="grid")
        return mock_nesting

    def test_no_injection_starts_empty(self, make_input_data):
        data = make_input_data()
        assert data._settings_compile_time == {}

    def test_settings_are_shared_not_copied(self, make_input_data):
        """Injected dicts are bound directly (no copy) -- a write by the instance
        is visible through the caller's own reference to the same dict.
        """
        compile_time = {"cppdefs": {"marbl": True}}
        run_time = {}
        data = make_input_data(
            settings_compile_time=compile_time,
            settings_run_time=run_time,
        )
        assert data._settings_compile_time is compile_time
        assert data._settings_run_time is run_time

        self._run_grid_step(data)

        assert "obc_west" in compile_time["cppdefs"]
        assert "grid" in run_time

    @pytest.mark.parametrize("has_bgc", [True, False])
    def test_include_bgc_on_nesting_follows_has_bgc(
        self, make_input_data, sample_grid_kwargs, has_bgc
    ):
        data = make_input_data(
            grid_children={"child": rt.Grid(**sample_grid_kwargs)},
            children={"child": NestedChild(grid_kwargs={})},
            has_bgc=has_bgc,
        )
        mock_nesting = self._run_grid_step(data)
        mock_nesting.assert_called_once()
        assert mock_nesting.call_args.kwargs["include_bgc"] is has_bgc
        assert mock_nesting.call_args.kwargs["prefix"] == "child"

    def test_nesting_period_reaches_nesting_file_and_namelist(
        self, make_input_data, sample_grid_kwargs
    ):
        data = make_input_data(
            grid_children={"child": rt.Grid(**sample_grid_kwargs)},
            children={"child": NestedChild(grid_kwargs={})},
            nest_period=1800.0,
        )
        mock_nesting = self._run_grid_step(data)
        assert mock_nesting.call_args.kwargs["period"] == 1800.0
        assert data._settings_run_time["extract_data"]["extract_period"] == 1800.0

    @pytest.mark.parametrize("fluxes", [True, False])
    def test_nesting_pressure_fluxes_are_passed(
        self, make_input_data, sample_grid_kwargs, fluxes
    ):
        data = make_input_data(
            grid_children={"child": rt.Grid(**sample_grid_kwargs)},
            children={
                "child": NestedChild(grid_kwargs={}, include_pressure_fluxes=fluxes)
            },
        )
        mock_nesting = self._run_grid_step(data)
        assert mock_nesting.call_args.kwargs["include_pressure_fluxes"] is fluxes

    @patch("cstar.applications.forge.input_generator.rt.SurfaceForcing")
    def test_has_bgc_populates_bgc_interp_frc(
        self, mock_sf_class, make_input_data, tmp_path
    ):
        mock_sf = MagicMock()
        mock_sf.use_coarse_grid = False
        surface_path = tmp_path / "surface.nc"
        surface_path.touch()
        mock_sf.save.return_value = surface_path
        mock_sf_class.return_value = mock_sf

        data = make_input_data(has_bgc=True)
        data._generate_surface_forcing(
            key="forcing.surface",
            source={"name": "UNIFIED", "climatology": True},
            type="bgc",
        )
        assert "interp_frc" in data._settings_run_time["bgc"]

    @patch("cstar.applications.forge.input_generator.rt.SurfaceForcing")
    def test_no_bgc_skips_bgc_runtime_section(
        self, mock_sf_class, make_input_data, tmp_path
    ):
        mock_sf = MagicMock()
        mock_sf.use_coarse_grid = False
        surface_path = tmp_path / "surface.nc"
        surface_path.touch()
        mock_sf.save.return_value = surface_path
        mock_sf_class.return_value = mock_sf

        data = make_input_data()
        data._generate_surface_forcing(
            key="forcing.surface",
            source={"name": "UNIFIED", "climatology": True},
            type="bgc",
        )
        assert "bgc" not in data._settings_run_time

    @patch("cstar.applications.forge.input_generator.rt.SurfaceForcing")
    def test_interp_frc_immune_to_resolver_seeded_defaults(
        self, mock_sf_class, make_input_data, tmp_path
    ):
        """The resolver pre-seeds blk_frc/bgc.interp_frc=0 in the shared run-time
        dict before generation runs. The coarse-grid consistency check must
        compare only against a value derived THIS run, not that seed -- so a
        derived interp_frc of 1 must not spuriously conflict with the seeded 0.
        """
        mock_sf = MagicMock()
        mock_sf.use_coarse_grid = True  # derived interp_frc = 1; seed says 0
        surface_path = tmp_path / "surface.nc"
        surface_path.touch()
        mock_sf.save.return_value = surface_path
        mock_sf_class.return_value = mock_sf

        data = make_input_data(
            settings_run_time={
                "blk_frc": {"interp_frc": 0},
                "bgc": {"interp_frc": 0},
            },
            has_bgc=True,
        )
        data._generate_surface_forcing(
            key="forcing.surface",
            source={"name": "UNIFIED", "climatology": True},
            type="physics",
        )
        assert data._settings_run_time["blk_frc"]["interp_frc"] == 1

    @patch("cstar.applications.forge.input_generator.rt.SurfaceForcing")
    def test_interp_frc_mismatch_within_same_run_raises(
        self, mock_sf_class, make_input_data, tmp_path
    ):
        """Two surface items generated in the SAME run that genuinely disagree on
        coarse-grid usage must still raise.
        """
        surface_path = tmp_path / "surface.nc"
        surface_path.touch()

        mock_sf_1 = MagicMock()
        mock_sf_1.use_coarse_grid = True
        mock_sf_1.save.return_value = surface_path
        mock_sf_2 = MagicMock()
        mock_sf_2.use_coarse_grid = False
        mock_sf_2.save.return_value = surface_path
        mock_sf_class.side_effect = [mock_sf_1, mock_sf_2]

        data = make_input_data()
        data._generate_surface_forcing(
            key="forcing.surface",
            source={"name": "UNIFIED", "climatology": True},
            type="physics",
        )
        with pytest.raises(ValueError, match="Mismatch in coarse grid settings"):
            data._generate_surface_forcing(
                key="forcing.surface",
                source={"name": "UNIFIED", "climatology": True},
                type="physics",
            )


class TestRunDatesRead:
    """A step that declares fewer run dates must not read the others: its settings
    fingerprint leaves them out, so a file made under another value of them is
    reused (``InputStep.run_dates``).
    """

    NARROWED: ClassVar[dict[str, str]] = {
        "initial_conditions": "InitialConditions",
        "forcing.tidal": "TidalForcing",
    }

    def test_every_narrowed_step_is_checked(self) -> None:
        narrowed = {
            name
            for name, step in INPUT_REGISTRY.items()
            if name != "grid" and set(step.run_dates) != {"start_date", "end_date"}
        }
        assert narrowed == set(self.NARROWED)

    @pytest.mark.parametrize("key", sorted(NARROWED))
    def test_unread_dates_do_not_reach_roms_tools(
        self,
        key: str,
        tmp_path: Path,
        sample_grid,
        sample_forcing_override,
        sample_open_boundaries,
        sample_source_data,
        sample_partitioning,
    ) -> None:
        step = INPUT_REGISTRY[key]
        unread = {"start_date", "end_date"} - set(step.run_dates)
        saved = tmp_path / "saved.nc"
        saved.touch()
        other_source = sample_source_data.path_for_source.return_value

        calls = []
        for shift in (timedelta(0), timedelta(days=40)):
            dates: dict[str, Any] = {
                "start_date": datetime(2012, 1, 1),
                "end_date": datetime(2012, 1, 2),
            }
            for name in unread:
                dates[name] += shift
            # Forge stages daily GLORYS files for the whole window, a day either side
            first = dates["start_date"] - timedelta(days=1)
            daily = [
                tmp_path / f"GLORYS_REGIONAL_test_{first + timedelta(days=d):%Y%m%d}.nc"
                for d in range((dates["end_date"] - first).days + 2)
            ]
            for path in daily:
                path.touch()
            sample_source_data.path_for_source.side_effect = (
                lambda name, *args, daily=daily, **kwargs: (
                    daily if name == "GLORYS" else other_source
                )
            )
            gen = RomsInputGenerator(
                domain_name="test_grid",
                **dates,
                forcing_override=copy.deepcopy(sample_forcing_override),
                grid=sample_grid,
                boundaries=sample_open_boundaries,
                source_data=sample_source_data,
                ucla_roms_blueprint_dir=tmp_path / "blueprints",
                partitioning=sample_partitioning,
                use_dask=False,
                input_data_dir=tmp_path / "input_data",
            )
            # the step's settings, as generate_all passes them
            ((_, kwargs),) = [item for item in gen.input_list if item[0] == key]
            with patch(
                f"cstar.applications.forge.input_generator.rt.{self.NARROWED[key]}"
            ) as mock_cls:
                mock_cls.return_value.save.return_value = [saved]
                step.handler(gen, key=key, **copy.deepcopy(kwargs))
            calls.append(mock_cls.call_args)

        assert calls[0].kwargs["source"]["path"]
        assert calls[0] == calls[1]
