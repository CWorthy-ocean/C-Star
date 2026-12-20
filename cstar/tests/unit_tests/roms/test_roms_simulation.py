import copy
import json
import logging
import os
import pickle
import re
import shutil
import tempfile
import warnings
from collections.abc import Callable, Iterator
from concurrent.futures import ThreadPoolExecutor
from contextlib import ExitStack
from dataclasses import dataclass
from datetime import datetime, timedelta
from pathlib import Path
from typing import Any, ClassVar, cast
from unittest import mock

import f90nml
import numpy as np
import pytest
import xarray as xr
from pydantic import ValidationError

from cstar.base.additional_code import AdditionalCode
from cstar.base.env import (
    ENV_CSTAR_ALLOW_LOGIN_NODE_RUN,
    ENV_CSTAR_DATA_HOME,
    ENV_CSTAR_DEBUG_BUILD_MODE,
    ENV_CSTAR_SYSTEM,
    FLAG_OFF,
    FLAG_ON,
)
from cstar.base.exceptions import CstarError, CstarExpectationFailed
from cstar.base.external_codebase import ExternalCodeBase
from cstar.base.feature import ENV_FF_DEVELOPER_MODE
from cstar.base.input_dataset import InputDataset
from cstar.base.utils import _get_sha256_hash as _real_sha256
from cstar.execution.handler import ExecutionStatus
from cstar.io.source_data import SourceData
from cstar.io.staged_data import StagedFile
from cstar.marbl.external_codebase import MARBLExternalCodeBase
from cstar.pio.external_codebase import PIOExternalCodeBase
from cstar.roms.build_key import (
    BUILD_IDENTITY_ENTRY,
    BUILD_KEY_ENTRY,
    BUILD_ORIGIN_ENTRY,
    BUILT_AT_ENTRY,
    BUILT_ON_ENTRY,
    CACHE_DIGEST_ENTRY,
    EXE_SHA256_ENTRY,
    MAKEDEFS_USER_OPTIONS,
    ROMS_BUILD_KEY_VERSION,
    build_provenance,
)
from cstar.roms.discretization import ROMSDiscretization
from cstar.roms.external_codebase import (
    ADOPTED_TOOLS_DIR_NAME,
    RUNTIME_TOOLS,
    ROMSExternalCodeBase,
)
from cstar.roms.file_system import BUILD_RECORD_NAME, CPPDEFS_FILE_NAME
from cstar.roms.forcing_window import read_file_times
from cstar.roms.input_dataset import (
    CARBONATE_SENSITIVITY_REMEDY,
    CARBONATE_SENSITIVITY_VARIABLES,
    RecordedReferenceDate,
    ROMSBoundaryForcing,
    ROMSCarbonateSensitivity,
    ROMSCdrForcing,
    ROMSForcingCorrections,
    ROMSInitialConditions,
    ROMSInputDataset,
    ROMSModelGrid,
    ROMSNestingInfo,
    ROMSPartitioning,
    ROMSRiverForcing,
    ROMSSurfaceForcing,
    ROMSTidalForcing,
    missing_carbonate_sensitivity_variables,
)
from cstar.roms.namelist import (
    UNRELEASED_NAMELIST_SCHEMA,
    ExtractDataSettingsV0_12_0,
    RomsNamelist,
    RomsNamelistBase,
    RomsNamelistV0_5_0,
    RomsNamelistV0_6_0,
    RomsNamelistV0_9_0,
    RomsNamelistV0_12_0,
    RomsNamelistV0_13_0,
    RomsNamelistV0_15_0,
    RomsNamelistV0_16_0,
    RomsNamelistV0_17_0,
    namelist_schema_for_ref,
)
from cstar.roms.precheck import (
    MAX_FORCING_FILES_BEFORE_0_13_0,
    MAX_NAMELIST_FILE_NAME_LENGTH,
    MAX_OUTPUT_ROOT_NAME_LENGTH,
    NamelistConsistencyError,
)
from cstar.roms.simulation import (
    IOLayout,
    ROMSSimulation,
    _extract_data_join_wildcard,
    _join_workers,
)
from cstar.system.manager import (
    DOCS_MACHINES_URL,
    SystemContext,
    SystemSelection,
    SystemSource,
    get_sysmgr,
    registered_context,
)
from cstar.system.scheduler import SCHEDULER_PBS

# A complete, forge-produced runtime namelist used to back the
# roms_runtime_settings tests (RomsNamelist is a strict 40-group schema).
EXAMPLE_NAMELIST = Path(__file__).parent / "fixtures" / "example_namelist.nml"
# Its ucla-roms >= 0.5.0 counterpart (nrpf_rst dropped, particles keys renamed).
EXAMPLE_NAMELIST_V0_5_0 = (
    Path(__file__).parent / "fixtures" / "example_namelist_v0_5_0.nml"
)
# Captured before any test patches the namelist read machinery, so side_effects
# can read a fixture from disk without re-entering the mock (which would recurse).
EXAMPLE_NAMELIST_V0_6_0 = (
    Path(__file__).parent / "fixtures" / "example_namelist_v0_6_0.nml"
)
EXAMPLE_NAMELIST_V0_9_0 = (
    Path(__file__).parent / "fixtures" / "example_namelist_v0_9_0.nml"
)
EXAMPLE_NAMELIST_V0_12_0 = (
    Path(__file__).parent / "fixtures" / "example_namelist_v0_12_0.nml"
)
EXAMPLE_NAMELIST_V0_13_0 = (
    Path(__file__).parent / "fixtures" / "example_namelist_v0_13_0.nml"
)
EXAMPLE_NAMELIST_V0_15_0 = (
    Path(__file__).parent / "fixtures" / "example_namelist_v0_15_0.nml"
)
EXAMPLE_NAMELIST_V0_16_0 = (
    Path(__file__).parent / "fixtures" / "example_namelist_v0_16_0.nml"
)
EXAMPLE_NAMELIST_V0_17_0 = (
    Path(__file__).parent / "fixtures" / "example_namelist_v0_17_0.nml"
)
_MARBL_CPPDEFS = {"marbl": True, "marbl_diags": True, "cdr_forcing": True}
_REAL_NAMELIST_READ = RomsNamelist.read
_REAL_NAMELIST_READ_V0_5_0 = RomsNamelistV0_5_0.read


class _JoinedLayoutSimulation(ROMSSimulation):
    """A simulation whose model always reads and writes whole files, without
    ParallelIO: the second implementation of the `io_layout` override point.
    """

    @property
    def io_layout(self) -> IOLayout:
        return IOLayout.JOINED


def _rebuilt_as(
    cls: type[ROMSSimulation], sim: ROMSSimulation, **overrides: Any
) -> ROMSSimulation:
    """Construct a `cls` from the components of `sim` (a `stub_romssimulation`),
    with any constructor arguments in `overrides` replacing them.
    """
    kwargs: dict[str, Any] = {
        "name": sim.name,
        "directory": sim.directory,
        "discretization": sim.discretization,
        "runtime_code": sim.runtime_code,
        "compile_time_code": sim.compile_time_code,
        "codebase": sim.codebase,
        "start_date": sim.start_date,
        "end_date": sim.end_date,
        "valid_start_date": sim.valid_start_date,
        "valid_end_date": sim.valid_end_date,
        "marbl_codebase": sim.marbl_codebase,
        "model_grid": sim.model_grid,
        "initial_conditions": sim.initial_conditions,
        "tidal_forcing": sim.tidal_forcing,
        "river_forcing": sim.river_forcing,
        "cdr_forcing": sim.cdr_forcing,
        "nesting_info": sim.nesting_info,
        "boundary_forcing": sim.boundary_forcing,
        "surface_forcing": sim.surface_forcing,
        "forcing_corrections": sim.forcing_corrections,
        "carbonate_sensitivity": sim.carbonate_sensitivity,
    }
    return cls(**{**kwargs, **overrides})


@dataclass
class _BuildRig:
    """A `stub_romssimulation` staged so that `build()` runs with `make` mocked."""

    sim: ROMSSimulation
    build_dir: Path
    run: mock.MagicMock
    verify_linkage: mock.MagicMock

    @property
    def make_commands(self) -> list[str]:
        """The `make` commands that compiled the executable (not `compile_clean`)."""
        commands = [c.args[0] for c in self.run.call_args_list]
        return [
            c for c in commands if c.startswith("make ") and "compile_clean" not in c
        ]

    @property
    def record_path(self) -> Path:
        return self.build_dir / BUILD_RECORD_NAME

    def fresh(self) -> ROMSSimulation:
        """Return a new simulation on the same directory, as a new process would."""
        fresh = _rebuilt_as(ROMSSimulation, self.sim)
        assert fresh._exe_hash is None
        return fresh

    def edit_record(self, edit: Callable[[dict[str, Any]], None]) -> None:
        """Apply `edit` to the build record on disk."""
        record = json.loads(self.record_path.read_text())
        edit(record)
        self.record_path.write_text(json.dumps(record))


@pytest.fixture
def build_rig(
    stub_romssimulation: ROMSSimulation,
    stageddatacollection_remote_files,
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
) -> Iterator[_BuildRig]:
    """A staged ucla-roms 0.16.0 simulation (at commit ``abc123``, MARBL at
    ``marbl1``) whose `make` is mocked to create the executable, with the toolchain
    checks patched out and no Makedefs option in the environment. Hashes are real.
    """
    for name in MAKEDEFS_USER_OPTIONS:
        monkeypatch.delenv(name, raising=False)
    sim = stub_romssimulation
    build_dir = sim.fs_manager.compile_time_code_dir
    build_dir.mkdir(parents=True, exist_ok=True)
    assert sim.compile_time_code
    for f in sim.compile_time_code.source:
        (build_dir / f.basename).write_text(f"contents of {f.basename}")
    sim.compile_time_code._working_copy = stageddatacollection_remote_files(
        paths=[build_dir / f.basename for f in sim.compile_time_code.source]
    )
    repo = tmp_path / "ucla-roms-clone"
    (repo / "Work").mkdir(parents=True)
    (repo / "Work" / "Makefile").touch()

    def _run(cmd: str, **kwargs: Any) -> mock.MagicMock:
        if cmd.startswith("make ") and "compile_clean" not in cmd:
            (build_dir / "roms").write_text(f"binary built by {cmd}")
        return mock.MagicMock(returncode=0, stderr="")

    with (
        mock.patch("cstar.roms.simulation.rpath_link_flags", return_value=None),
        mock.patch("cstar.roms.simulation.assert_single_toolchain_stack"),
        mock.patch("cstar.roms.simulation.explicit_mpi_wrapper", return_value=None),
        mock.patch("cstar.roms.simulation.verify_roms_linkage") as verify,
        mock.patch("subprocess.run", side_effect=_run) as run,
        mock.patch.object(
            ROMSExternalCodeBase,
            "working_copy",
            new_callable=mock.PropertyMock,
            return_value=mock.MagicMock(path=repo, checkout_hash="abc123"),
        ),
        mock.patch.object(
            MARBLExternalCodeBase,
            "working_copy",
            new_callable=mock.PropertyMock,
            return_value=mock.MagicMock(checkout_hash="marbl1"),
        ),
    ):
        yield _BuildRig(sim=sim, build_dir=build_dir, run=run, verify_linkage=verify)


@pytest.fixture
def joined_simulation(stub_romssimulation: ROMSSimulation) -> ROMSSimulation:
    """The `stub_romssimulation` as a joined-layout simulation without ParallelIO."""
    sim = _rebuilt_as(_JoinedLayoutSimulation, stub_romssimulation)
    assert not sim.use_pio
    return sim


class TestROMSSimulationInitialization:
    """Unit tests for initializing a `ROMSSimulation` instance.

    This test class verifies that the `ROMSSimulation` object is correctly initialized
    with required and optional parameters, handles errors appropriately, and assigns
    default values where necessary.
    """

    def test_init(self, stub_romssimulation):
        """Test correct initialization of a `ROMSSimulation` instance.

        This test ensures that a `ROMSSimulation` object is properly instantiated
        when provided with all required parameters.
        """
        sim = stub_romssimulation

        assert sim.name == "ROMSTest"
        assert sim.directory.is_dir()
        assert sim.discretization.__dict__ == {
            "n_procs_x": 2,
            "n_procs_y": 3,
            "n_cores": None,
        }

        assert sim.codebase.source.location == "https://github.com/roms/repo.git"
        assert sim.codebase.source.checkout_target == "0.16.0"
        assert all(
            [
                Path(s.location).parent == Path("/some/local/dir/subdir")
                for s in sim.runtime_code.source
            ]
        )
        assert [s.basename for s in sim.runtime_code.source] == [
            "file1",
            "namelist.nml",
            "marbl_in",
            "marbl_tracer_output_list",
            "marbl_diagnostic_output_list",
        ]
        assert all(
            [
                Path(s.location).parent == Path("/some/local/dir/subdir")
                for s in sim.compile_time_code.source
            ]
        )
        assert [s.basename for s in sim.compile_time_code.source] == [
            "file1.h",
            "file2.opt",
        ]

        assert sim.marbl_codebase.source.location == "https://marbl.com/repo.git"
        assert sim.marbl_codebase.source.checkout_target == "v1"

        assert sim.start_date == datetime(2025, 1, 1)
        assert sim.end_date == datetime(2025, 12, 31)
        assert sim.valid_start_date == datetime(2024, 1, 1)
        assert sim.valid_end_date == datetime(2026, 1, 1)

        assert isinstance(sim.model_grid, ROMSModelGrid)
        assert sim.model_grid.source.location == "http://my.files/grid.nc"
        assert sim.model_grid.source.file_hash == "123"

        assert isinstance(sim.initial_conditions, ROMSInitialConditions)
        assert sim.initial_conditions.source.location == "http://my.files/initial.nc"
        assert sim.initial_conditions.source.file_hash == "234"

        assert isinstance(sim.tidal_forcing, ROMSTidalForcing)
        assert sim.tidal_forcing.source.location == "http://my.files/tidal.nc"
        assert sim.tidal_forcing.source.file_hash == "345"

        assert isinstance(sim.cdr_forcing, ROMSCdrForcing)
        assert sim.cdr_forcing.source.location == "http://my.files/cdr.nc"
        assert sim.cdr_forcing.source.file_hash == "542"

        assert isinstance(sim.nesting_info["child"], ROMSNestingInfo)
        assert sim.nesting_info["child"].source.location == "http://my.files/nesting.nc"
        assert sim.nesting_info["child"].source.file_hash == "543"

        assert isinstance(sim.boundary_forcing, list)
        assert [isinstance(x, ROMSBoundaryForcing) for x in sim.boundary_forcing]
        assert sim.boundary_forcing[0].source.location == "http://my.files/boundary.nc"
        assert sim.boundary_forcing[0].source.file_hash == "456"

        assert isinstance(sim.surface_forcing, list)
        assert [isinstance(x, ROMSSurfaceForcing) for x in sim.surface_forcing]
        assert sim.surface_forcing[0].source.location == "http://my.files/surface.nc"
        assert sim.surface_forcing[0].source.file_hash == "567"

        assert isinstance(sim.carbonate_sensitivity, list)
        assert all(
            isinstance(x, ROMSCarbonateSensitivity) for x in sim.carbonate_sensitivity
        )
        assert (
            sim.carbonate_sensitivity[0].source.location == "http://my.files/cdrgas.nc"
        )
        assert sim.carbonate_sensitivity[0].source.file_hash == "321"

        # Uninitialized at outset/private
        assert sim.exe_path is None
        assert sim._exe_hash is None
        assert sim._execution_handler is None

    def test_init_raises_if_no_discretization(self, additionalcode_local, tmp_path):
        """Ensure that `ROMSSimulation` raises a `ValueError` if no discretization is
        provided.

        This test verifies that an attempt to instantiate `ROMSSimulation` without
        a required `discretization` parameter results in a `ValueError`.
        """
        with pytest.raises(ValueError, match="could not find 'discretization' entry"):
            ROMSSimulation(
                name="test",
                directory=tmp_path,
                discretization=None,
                runtime_code=additionalcode_local,
                compile_time_code=additionalcode_local,
                start_date="2012-01-01",
                end_date="2012-01-02",
                valid_start_date="2012-01-01",
                valid_end_date="2012-01-02",
            )

    def test_init_raises_if_no_runtime_code(self, additionalcode_local, tmp_path):
        """Ensure that `ROMSSimulation` raises a `ValueError` if no runtime code is
        provided.

        This test checks that instantiating `ROMSSimulation` without a `runtime_code`
        parameter results in a `ValueError` with an expected message substring.
        """
        with pytest.raises(ValueError, match="could not find 'runtime_code' entry"):
            ROMSSimulation(
                name="test",
                directory=tmp_path,
                discretization=ROMSDiscretization(),
                runtime_code=None,
                compile_time_code=additionalcode_local,
                start_date="2012-01-01",
                end_date="2012-01-02",
                valid_start_date="2012-01-01",
                valid_end_date="2012-01-02",
            )

    def test_init_accepts_no_compile_time_code(self, tmp_path, roms_runtime_code):
        """A `ROMSSimulation` can be constructed without compile-time code: whether
        the build needs it depends on the ucla-roms release, which `build()` checks.
        """
        sim = ROMSSimulation(
            name="test",
            directory=tmp_path,
            discretization=ROMSDiscretization(),
            runtime_code=roms_runtime_code,
            compile_time_code=None,
            start_date="2012-01-01",
            end_date="2012-01-02",
            valid_start_date="2012-01-01",
            valid_end_date="2012-01-02",
        )

        assert sim.compile_time_code is None

    def test_default_codebase_assignment(
        self, roms_runtime_code, roms_compile_time_code, tmp_path, caplog
    ):
        """Ensure `ROMSSimulation` reverts to default codebases when not provided.

        This test verifies that if no `codebase` or `marbl_codebase` is explicitly
        passed to `ROMSSimulation`, the instance correctly assigns default values.

        Assertions
        ----------
        - An information message is logged
        - Ensures that `sim.codebase` is an instance of `ROMSExternalCodeBase`.
        - Ensures that `sim.codebase.source_repo` and `sim.codebase.checkout_target` match
          the default ROMS repository settings.
        - Ensures that `sim.marbl_codebase` is an instance of `MARBLExternalCodeBase`.
        - Ensures that `sim.marbl_codebase.source_repo` and `sim.marbl_codebase.checkout_target`
          match the default MARBL repository settings.
        - A `UserWarning` is issued when no explicit MARBL codebase is provided.

        Mocks & Fixtures
        ----------------
        - tmp_path (pathlib.Path)
            Builtin fixture providing a temporary filepath
        - caplog (pytest.LogCaptureFixture)
            Builtin fixture capturing log messages
        """
        sim = ROMSSimulation(
            name="test",
            directory=tmp_path,
            discretization=ROMSDiscretization(),
            runtime_code=roms_runtime_code,
            compile_time_code=roms_compile_time_code,
            start_date="2012-01-01",
            end_date="2012-01-02",
            valid_start_date="2012-01-01",
            valid_end_date="2012-01-02",
        )
        caplog.set_level(logging.INFO, logger=sim.log.name)
        assert "default codebase will be used" in caplog.text

        assert isinstance(sim.codebase, ROMSExternalCodeBase)
        assert (
            sim.codebase.source.location
            == "https://github.com/CWorthy-ocean/ucla-roms.git"
        )
        assert sim.codebase.source.checkout_target == "main"

        assert sim.marbl_codebase is None

    def test_find_namelist_file(self, stub_romssimulation):
        """Test that the `_find_namelist_file` helper function correctly finds and sets
        the `_namelist_file` non-public attribute to the `.nml` file.
        """
        sim = stub_romssimulation
        assert sim._namelist_file == "namelist.nml"

    def test_find_namelist_file_raises_if_no_nml_files(
        self, stub_romssimulation, additionalcode_local
    ):
        """Test that the `_find_namelist_file` helper function correctly raises a
        RuntimeError if a single `.nml` file is not found.
        """
        sim = stub_romssimulation
        sim.runtime_code = additionalcode_local(
            location="some/dir", files=["no", "nml.files", "here"]
        )
        with pytest.raises(RuntimeError):
            sim._find_namelist_file()

    @pytest.mark.parametrize(
        "attrname, expected_type_name",
        [
            ("surface_forcing", "ROMSSurfaceForcing"),
            ("boundary_forcing", "ROMSBoundaryForcing"),
            ("forcing_corrections", "ROMSForcingCorrections"),
            ("carbonate_sensitivity", "ROMSCarbonateSensitivity"),
            ("offline_flux_correction", "ROMSOfflineFluxCorrection"),
        ],
    )
    def test_check_inputdataset_types(
        self,
        tmp_path: Path,
        attrname: str,
        expected_type_name: str,
        roms_runtime_code,
        roms_compile_time_code,
    ) -> None:
        """Ensure a TypeError is raised when attributes of ROMSSimulation that should be
        lists of ROMSInputDatasets (e.g., ROMSSurfaceForcing, ROMSBoundaryForcing,
        ROMSForcingCorrections) are not.

        Parameters
        ----------
        attrname : str
            The attribute being checked (e.g., "surface_forcing").
        expected_type_name : str
            The name of the expected input dataset class for elements of the attribute.
        """
        expected_msg = f"must be a list of {expected_type_name} instances"
        test_args = cast("dict[str, Any]", {attrname: ["this", "is", "not", "valid"]})

        with pytest.raises(TypeError) as exception_info:
            ROMSSimulation(
                name="test",
                directory=tmp_path,
                discretization=ROMSDiscretization(),
                codebase=ROMSExternalCodeBase(),
                runtime_code=roms_runtime_code,
                compile_time_code=roms_compile_time_code,
                start_date="2012-01-01",
                end_date="2012-01-02",
                valid_start_date="2012-01-01",
                valid_end_date="2012-01-02",
                **test_args,
            )

            assert expected_msg in str(exception_info.value)

    def test_codebases(self, stub_romssimulation):
        """Test that the `codebases` property correctly lists the `ExternalCodeBase`
        instances.

        This test verifies that the `codebases` property returns a list containing
        both the ROMS and MARBL external codebases associated with the `ROMSSimulation`
        instance.

        Assertions
        ----------
        - `codebases` is a list.
        - The first element in the list is an instance of `ROMSExternalCodeBase`.
        - The second element in the list is an instance of `MARBLExternalCodeBase`.

        Mocks & Fixtures
        ----------------
        - `stub_romssimulation` : A fixture providing an initialized
          `ROMSSimulation` instance.
        """
        sim = stub_romssimulation
        assert isinstance(sim.codebases, list)
        assert isinstance(sim.codebases[0], ROMSExternalCodeBase)
        assert isinstance(sim.codebases[1], MARBLExternalCodeBase)
        assert sim.codebases[0] == sim.codebase
        assert sim.codebases[1] == sim.marbl_codebase

    @mock.patch.object(ROMSInputDataset, "path_for_roms")
    def test_forcing_paths(self, mock_path_for_roms, stub_romssimulation):
        """Test that the `_forcing_paths` property correctly takes any forcing-related
        InputDatasets associated with the ROMSSimulation and returns a list of paths to
        the relevant forcing files.
        """
        sim = stub_romssimulation
        fake_paths = [
            Path("tidal.nc"),
            [Path("surface.nc"), Path("surface2.nc")],
            Path("boundary.nc"),
            Path("sw_corr.nc"),
            Path("cdrgas.nc"),
        ]
        datasets = [
            sim.tidal_forcing,
            sim.surface_forcing,
            sim.boundary_forcing,
            sim.forcing_corrections,
            sim.carbonate_sensitivity,
        ]

        # Set at least one forcing type to None to check handling
        sim.river_forcing = None

        # Set working paths of forcing types to fake paths
        for ds, fake_path in zip(datasets, fake_paths):
            for d in ds if isinstance(ds, list) else [ds]:
                d.path_for_roms = fake_path

        # Flatten list of fake paths (contains a list as an entry)
        flat_paths = [
            i
            for item in fake_paths
            for i in (item if isinstance(item, list) else [item])
        ]
        assert sim._forcing_paths == flat_paths

    def test_forcing_paths_raises_if_path_missing(self, stub_romssimulation):
        sim = stub_romssimulation
        with pytest.raises(FileNotFoundError):
            sim._forcing_paths

    @mock.patch("cstar.roms.simulation.namelist_schema_for_ref")
    @mock.patch.object(ROMSSimulation, "_forcing_paths", new_callable=mock.PropertyMock)
    @mock.patch.object(
        ROMSInitialConditions, "path_for_roms", new_callable=mock.PropertyMock
    )
    @mock.patch.object(ROMSModelGrid, "path_for_roms", new_callable=mock.PropertyMock)
    def test_roms_runtime_settings(
        self,
        mock_grid_path,
        mock_ini_path,
        mock_forcing_paths,
        mock_schema_for_ref,
        stub_romssimulation,
        additionalcode_local,
        stageddatacollection_remote_files,
    ):
        """Test that the ROMSSimulation.roms_runtime_settings property correctly returns
        a RomsNamelist with parameters overridden from the simulation configuration
        (e.g. number of timesteps, grid path, forcing paths).
        """
        sim = stub_romssimulation

        # Everything staged within the simulation's root is named relative to the
        # run directory ROMS executes in.
        fs = sim.fs_manager
        input_datasets = fs.input_datasets_dir
        sim.runtime_code._working_copy = stageddatacollection_remote_files(
            paths=[fs.runtime_code_dir / f.basename for f in sim.runtime_code.source],
            sources=sim.runtime_code.source,
        )
        mock_grid_path.return_value = [input_datasets / "grid.nc"]
        mock_ini_path.return_value = [input_datasets / "fake_ini.nc"]
        mock_forcing_paths.return_value = [
            input_datasets / "forcing1.nc",
            input_datasets / "forcing2.nc",
        ]

        # Each property access mutates the returned model, so hand out a fresh
        # RomsNamelist read from the fixture on every call.
        mock_schema_for_ref.return_value.read.side_effect = lambda _: (
            _REAL_NAMELIST_READ(EXAMPLE_NAMELIST)
        )

        # Set up fake staged working copies for CDR forcing (within the simulation)
        # and nesting info (outside it, which keeps its absolute path)
        fake_cdr_path = input_datasets / "cdr.nc"
        fake_nesting_path = Path("/staged/input_datasets/nesting.nc")
        sim.cdr_forcing._working_copy = mock.Mock()
        sim.cdr_forcing._working_copy.path = fake_cdr_path
        sim.nesting_info["child"]._working_copy = mock.Mock()
        sim.nesting_info["child"]._working_copy.path = fake_nesting_path

        tested_settings = sim.roms_runtime_settings

        assert tested_settings.simulation_name_settings.title == "test_settings"
        # dt is not derived: it keeps the fixture namelist's own value.
        assert tested_settings.time_stepping.dt == 2160.0
        # ntimes is derived from the run length and that (unoverridden) dt.
        run_length_seconds = int((sim.end_date - sim.start_date).total_seconds())
        assert tested_settings.time_stepping.ntimes == run_length_seconds // 2160.0
        assert tested_settings.param_settings.np_xi == sim.discretization.n_procs_x
        assert tested_settings.param_settings.np_eta == sim.discretization.n_procs_y
        assert tested_settings.grid_settings.grdname == (
            "../input/input_datasets/grid.nc"
        )
        assert tested_settings.initial_conditions.inifile == (
            "../input/input_datasets/fake_ini.nc"
        )
        assert tested_settings.forcing_files.frcfiles == [
            "../input/input_datasets/forcing1.nc",
            "../input/input_datasets/forcing2.nc",
        ]

        assert tested_settings.marbl_biogeochemistry_settings.marbl_config_file == (
            "../input/runtime_code/marbl_in"
        )

        assert tested_settings.cdr_frc_settings.cdr_file == (
            "../input/input_datasets/cdr.nc"
        )
        assert tested_settings.extract_data_settings.extract_file == str(
            fake_nesting_path
        )
        assert (
            tested_settings.extract_data_settings.extract_root_name
            == "../temp_output/child"
        )

        # Test with no MARBL files — marbl_config_file keeps the namelist's value
        sim.runtime_code = additionalcode_local(
            location="nowhere",
            files=["onefile.nml"],
        )
        sim.runtime_code._working_copy = stageddatacollection_remote_files()
        result_no_marbl = sim.roms_runtime_settings
        assert (
            result_no_marbl.marbl_biogeochemistry_settings.marbl_config_file
            == "marbl_in"  # unchanged fixture default
        )

        # Test with no grid — grdname keeps the namelist's value (empty)
        sim.model_grid = None
        result_no_grid = sim.roms_runtime_settings
        assert result_no_grid.grid_settings.grdname == ""

        # Test with no CDR forcing — cdr_file keeps the namelist's value
        sim.cdr_forcing = None
        result_no_cdr = sim.roms_runtime_settings
        assert result_no_cdr.cdr_frc_settings.cdr_file == "cdr.nc"

        # Test with no nesting info — extract_file keeps the namelist's value,
        # but extract_root_name is still overridden (it is set unconditionally)
        sim.nesting_info = {}
        result_no_nesting = sim.roms_runtime_settings
        assert result_no_nesting.extract_data_settings.extract_file == "sample_edata.nc"
        assert (
            result_no_nesting.extract_data_settings.extract_root_name
            == "../temp_output/child"
        )

    def test_namelist_path(
        self,
        stub_romssimulation: ROMSSimulation,
        tmp_path_factory: pytest.TempPathFactory,
    ) -> None:
        """Paths inside the simulation's root are named relative to the run directory;
        staged links are named rather than followed, and other paths stay absolute.
        """
        sim = stub_romssimulation
        fs = sim.fs_manager
        source = tmp_path_factory.mktemp("elsewhere") / "grid.nc"
        source.touch()
        fs.input_datasets_dir.mkdir(parents=True, exist_ok=True)
        staged = fs.input_datasets_dir / "grid.nc"
        staged.symlink_to(source)

        assert sim._namelist_path(staged) == "../input/input_datasets/grid.nc"
        assert sim._namelist_path(fs.temp_output_dir) == "../temp_output"
        assert sim._namelist_path(fs.run_dir / "marbl_in") == "marbl_in"
        assert sim._namelist_path(source) == str(source)

    def test_roms_runtime_settings_raises_if_no_runtime_code_working_copy(
        self, stub_romssimulation
    ):
        """Test that the ROMSSimulation.roms_runtime_settings property raises a
        ValueError if the runtime namelist has not been retrieved locally.
        """
        sim = stub_romssimulation
        with pytest.raises(
            ValueError, match="Cannot access runtime settings without local"
        ):
            sim.roms_runtime_settings

    def test_roms_runtime_settings_raises_if_namelist_missing_section(
        self,
        tmp_path,
        stub_romssimulation,
        stageddatacollection_remote_files,
    ):
        """Test that ``roms_runtime_settings`` wraps the pydantic ``ValidationError``
        in a ``ValueError`` naming the missing group when the runtime namelist omits
        a section C-Star must populate. ``RomsNamelist`` is a strict schema, so an
        incomplete namelist fails validation on read rather than producing a partial
        object.
        """
        sim = stub_romssimulation
        sim.runtime_code._working_copy = stageddatacollection_remote_files()

        # An empty namelist file is missing every required group, including
        # &time_stepping (the first one C-Star overrides).
        empty_nml = tmp_path / "empty.nml"
        empty_nml.write_text("")

        with mock.patch("cstar.roms.simulation.namelist_schema_for_ref") as mock_schema:
            mock_schema.return_value.__name__ = "MockRomsNamelistSchema"
            mock_schema.return_value.read.side_effect = lambda _: _REAL_NAMELIST_READ(
                empty_nml
            )
            with pytest.raises(ValueError, match="failed validation against") as exc:
                sim.roms_runtime_settings

        assert isinstance(exc.value.__cause__, ValidationError)
        assert "time_stepping" in str(exc.value.__cause__)

    @mock.patch("cstar.roms.namelist.RomsNamelistBase.read")
    @mock.patch(
        "cstar.roms.simulation.namelist_schema_for_ref", wraps=namelist_schema_for_ref
    )
    @mock.patch.object(ROMSSimulation, "_forcing_paths", new_callable=mock.PropertyMock)
    @mock.patch.object(
        ROMSInitialConditions, "path_for_roms", new_callable=mock.PropertyMock
    )
    @mock.patch.object(ROMSModelGrid, "path_for_roms", new_callable=mock.PropertyMock)
    def test_roms_runtime_settings_consults_checkout_target(
        self,
        mock_grid_path,
        mock_ini_path,
        mock_forcing_paths,
        mock_schema_for_ref,
        mock_base_read,
        stub_romssimulation,
        stageddatacollection_remote_files,
    ):
        """Test that ``roms_runtime_settings`` consults the codebase's
        ``checkout_target`` to select a namelist schema, and that a non-release
        ``checkout_target`` (as set up by the ``stub_romssimulation`` fixture)
        surfaces the ``namelist_schema_for_ref`` fallback warning through the
        property, actually selects the unreleased-ref schema
        (``RomsNamelistOfflineV0_18_0``),
        while still returning a valid namelist.

        The read is stubbed (the stub's working copy has no real files on
        disk) to always perform a genuine ``RomsNamelistV0_5_0`` validation of
        the 0.5.0-style fixture — so the property's overrides are exercised
        against a real versioned schema, not the legacy one — but which class
        was actually *selected* is captured separately via the
        ``namelist_schema_for_ref`` wrap below, since ``RomsNamelistOfflineV0_18_0``
        is a subclass of ``RomsNamelistV0_5_0`` and the stubbed read makes
        ``isinstance(result, RomsNamelistV0_5_0)`` true regardless of which
        class was selected.
        """
        sim = stub_romssimulation
        sim.codebase.source._identifier = "roms_branch"
        sim.runtime_code._working_copy = stageddatacollection_remote_files()
        mock_grid_path.return_value = [Path("grid.nc")]
        mock_ini_path.return_value = [Path("fake_ini.nc")]
        mock_forcing_paths.return_value = [Path("forcing1.nc"), Path("forcing2.nc")]
        mock_base_read.side_effect = lambda _: _REAL_NAMELIST_READ_V0_5_0(
            EXAMPLE_NAMELIST_V0_5_0
        )

        # namelist_schema_for_ref is wrapped (not stubbed), so it still runs
        # the real selection logic; capture what it actually returns so we can
        # assert on the selected class itself, not just on isinstance() of the
        # (separately stubbed) read result.
        selected_schemas = []

        def _select_and_record(*args, **kwargs):
            cls = namelist_schema_for_ref(*args, **kwargs)
            selected_schemas.append(cls)
            return cls

        mock_schema_for_ref.side_effect = _select_and_record

        checkout_target = sim.codebase.source.checkout_target
        assert checkout_target == "roms_branch"  # not a release tag

        with pytest.warns(UserWarning, match="use at your own risk"):
            result = sim.roms_runtime_settings

        # the stub's codebase has no working copy, so no repo path is available
        # for commit-hash-to-release-tag resolution
        mock_schema_for_ref.assert_called_once_with(checkout_target, repo_path=None)
        assert selected_schemas == [UNRELEASED_NAMELIST_SCHEMA]
        assert isinstance(result, RomsNamelistV0_5_0)
        run_length_seconds = int((sim.end_date - sim.start_date).total_seconds())
        assert result.time_stepping.ntimes == run_length_seconds // 2160.0

    def _prepare_sim_for_runtime_settings(
        self,
        sim,
        stageddatacollection_remote_files,
        mock_grid_path,
        mock_ini_path,
        mock_forcing_paths,
        mock_schema_for_ref,
    ):
        """Shared setup for `roms_runtime_settings` override tests: stages the
        runtime code, mocks path resolution for grid/initial conditions/
        forcing, and hands out a fresh `RomsNamelist` read from the example
        fixture on every schema read (properties mutate the returned model).
        """
        sim.runtime_code._working_copy = stageddatacollection_remote_files()
        mock_grid_path.return_value = [Path("grid.nc")]
        mock_ini_path.return_value = [Path("fake_ini.nc")]
        mock_forcing_paths.return_value = [Path("forcing1.nc"), Path("forcing2.nc")]
        mock_schema_for_ref.return_value.__name__ = "RomsNamelist"
        mock_schema_for_ref.return_value.read.side_effect = lambda _: (
            _REAL_NAMELIST_READ(EXAMPLE_NAMELIST)
        )
        return sim

    @pytest.fixture
    def namelist_mocks(self):
        with (
            mock.patch("cstar.roms.simulation.namelist_schema_for_ref") as schema_ref,
            mock.patch.object(
                ROMSSimulation, "_forcing_paths", new_callable=mock.PropertyMock
            ) as forcing,
            mock.patch.object(
                ROMSInitialConditions, "path_for_roms", new_callable=mock.PropertyMock
            ) as ini,
            mock.patch.object(
                ROMSModelGrid, "path_for_roms", new_callable=mock.PropertyMock
            ) as grid,
        ):
            yield grid, ini, forcing, schema_ref

    @staticmethod
    def _two_child_namelist(_):
        nml = RomsNamelistV0_12_0.read(EXAMPLE_NAMELIST_V0_12_0)
        nml.extract_data_settings = ExtractDataSettingsV0_12_0(
            do_extract=True,
            output_period_extract=3600.0,
            nrpf_extract=24,
            extract_file=["a.nc", "b.nc"],
            n_chd=[90, 50],
            theta_s_chd=[5.0, 6.0],
            theta_b_chd=[2.0, 3.0],
            hc_chd=[250.0, 300.0],
            extract_root_name=["north", "south"],
        )
        return nml

    @staticmethod
    def _stage_children(sim, names):
        children = {}
        for name in names:
            child = copy.copy(sim.nesting_info["child"])
            child._working_copy = mock.Mock()
            child._working_copy.path = Path(f"/staged/{name}.nc")
            children[name] = child
        sim.nesting_info = children

    def test_runtime_settings_write_each_child_in_order(
        self, stub_romssimulation, stageddatacollection_remote_files, namelist_mocks
    ):
        sim = self._prepare_sim_for_runtime_settings_with_schema(
            stub_romssimulation,
            stageddatacollection_remote_files,
            *namelist_mocks,
            RomsNamelistV0_12_0,
            EXAMPLE_NAMELIST_V0_12_0,
        )
        namelist_mocks[3].return_value.read.side_effect = self._two_child_namelist
        self._stage_children(sim, ["north", "south"])

        settings = sim.roms_runtime_settings.extract_data_settings

        assert settings.extract_file == ["/staged/north.nc", "/staged/south.nc"]
        assert [r.rsplit("/", 1)[-1] for r in settings.extract_root_name] == [
            "north",
            "south",
        ]

    def test_runtime_settings_refuse_children_out_of_namelist_order(
        self, stub_romssimulation, stageddatacollection_remote_files, namelist_mocks
    ):
        sim = self._prepare_sim_for_runtime_settings_with_schema(
            stub_romssimulation,
            stageddatacollection_remote_files,
            *namelist_mocks,
            RomsNamelistV0_12_0,
            EXAMPLE_NAMELIST_V0_12_0,
        )
        namelist_mocks[3].return_value.read.side_effect = self._two_child_namelist
        self._stage_children(sim, ["south", "north"])

        with pytest.raises(ValueError, match="south, north.*north, south"):
            sim.roms_runtime_settings

    def test_runtime_settings_refuse_long_child_names_before_0_17_1(
        self, stub_romssimulation, stageddatacollection_remote_files, namelist_mocks
    ):
        sim = self._prepare_sim_for_runtime_settings_with_schema(
            stub_romssimulation,
            stageddatacollection_remote_files,
            *namelist_mocks,
            RomsNamelistV0_12_0,
            EXAMPLE_NAMELIST_V0_12_0,
        )
        self._stage_children(sim, ["faroe-shetland"])

        with (
            mock.patch.object(
                type(sim.codebase.source),
                "checkout_target",
                new_callable=mock.PropertyMock,
                return_value="0.16.0",
            ),
            pytest.raises(ValueError, match="faroe-shetland are longer than 12"),
        ):
            sim.roms_runtime_settings

    def test_runtime_settings_refuse_one_root_name_for_several_children(
        self, stub_romssimulation, stageddatacollection_remote_files, namelist_mocks
    ):
        sim = self._prepare_sim_for_runtime_settings_with_schema(
            stub_romssimulation,
            stageddatacollection_remote_files,
            *namelist_mocks,
            RomsNamelistV0_12_0,
            EXAMPLE_NAMELIST_V0_12_0,
        )

        def one_root(path):
            nml = self._two_child_namelist(path)
            nml.extract_data_settings.extract_root_name = "north"
            return nml

        namelist_mocks[3].return_value.read.side_effect = one_root
        self._stage_children(sim, ["north", "south"])

        with pytest.raises(ValueError, match="gives one extract_root_name"):
            sim.roms_runtime_settings

    def test_runtime_settings_accept_the_templates_blank_root_name(
        self, stub_romssimulation, stageddatacollection_remote_files, namelist_mocks
    ):
        """ucla-roms 0.17.1's template has `extract_root_name = ""`."""
        sim = self._prepare_sim_for_runtime_settings_with_schema(
            stub_romssimulation,
            stageddatacollection_remote_files,
            *namelist_mocks,
            RomsNamelistV0_12_0,
            EXAMPLE_NAMELIST_V0_12_0,
        )

        def blank_root(_):
            nml = RomsNamelistV0_12_0.read(EXAMPLE_NAMELIST_V0_12_0)
            nml.extract_data_settings.do_extract = True
            nml.extract_data_settings.extract_root_name = ""
            return nml

        namelist_mocks[3].return_value.read.side_effect = blank_root
        self._stage_children(sim, ["north"])

        settings = sim.roms_runtime_settings.extract_data_settings

        assert settings.extract_root_name.endswith("/north")

    def test_runtime_settings_refuse_a_bad_root_name_override(
        self, stub_romssimulation, stageddatacollection_remote_files, namelist_mocks
    ):
        sim = self._prepare_sim_for_runtime_settings_with_schema(
            stub_romssimulation,
            stageddatacollection_remote_files,
            *namelist_mocks,
            RomsNamelistV0_12_0,
            EXAMPLE_NAMELIST_V0_12_0,
        )
        namelist_mocks[3].return_value.read.side_effect = self._two_child_namelist
        self._stage_children(sim, ["north", "south"])
        sim.namelist_overrides = {
            "extract_data_settings": {"extract_root_name": ["out/north", "out/a_b"]}
        }

        with pytest.raises(
            ValueError, match=r"namelist_overrides: extract_root_name entry 1"
        ):
            sim.roms_runtime_settings

    def test_runtime_settings_write_one_child_as_scalars(
        self, stub_romssimulation, stageddatacollection_remote_files, namelist_mocks
    ):
        sim = self._prepare_sim_for_runtime_settings_with_schema(
            stub_romssimulation,
            stageddatacollection_remote_files,
            *namelist_mocks,
            RomsNamelistV0_12_0,
            EXAMPLE_NAMELIST_V0_12_0,
        )
        self._stage_children(sim, ["north"])

        settings = sim.roms_runtime_settings.extract_data_settings

        assert settings.extract_file == "/staged/north.nc"
        assert settings.extract_root_name.endswith("/north")

    def test_runtime_settings_reject_several_children_before_0_12_0(
        self, stub_romssimulation, stageddatacollection_remote_files, namelist_mocks
    ):
        sim = self._prepare_sim_for_runtime_settings_with_schema(
            stub_romssimulation,
            stageddatacollection_remote_files,
            *namelist_mocks,
            RomsNamelistV0_9_0,
            EXAMPLE_NAMELIST_V0_9_0,
        )
        self._stage_children(sim, ["north", "south"])

        with pytest.raises(ValueError, match="need a ucla-roms >= 0.12.0 namelist"):
            sim.roms_runtime_settings

    def test_nesting_info_dict_roundtrip_with_two_children(
        self, stub_romssimulation, patch_romssimulation_init_sourcedata
    ):
        sim = stub_romssimulation
        child = sim.nesting_info["child"]
        sim.nesting_info = {"north": child, "south": child}
        as_dict = sim.to_dict()
        assert list(as_dict["nesting_info"]) == ["north", "south"]

        built = []

        def build(**kwargs):
            built.append(child if built else ROMSNestingInfo(**kwargs))
            return built[-1]

        with (
            patch_romssimulation_init_sourcedata(),
            mock.patch("cstar.roms.simulation.ROMSNestingInfo", side_effect=build),
        ):
            reread = sim.from_dict(
                simulation_dict=as_dict,
                directory=sim.directory,
                start_date=sim.start_date,
                end_date=sim.end_date,
            )
        assert list(reread.nesting_info) == ["north", "south"]
        assert reread.to_dict() == as_dict

    def _prepare_sim_for_runtime_settings_v0_5_0(
        self,
        sim,
        stageddatacollection_remote_files,
        mock_grid_path,
        mock_ini_path,
        mock_forcing_paths,
        mock_schema_for_ref,
    ):
        """Same as `_prepare_sim_for_runtime_settings`, but reads a genuine
        `RomsNamelistV0_5_0` from the 0.5.0 fixture instead of the legacy
        `RomsNamelist` -- needed to exercise `roms_runtime_settings`'
        output-stream precheck, which is version-gated to run only for
        ucla-roms >= 0.5.0 schemas (the legacy `RomsNamelist` skips it).
        """
        sim.runtime_code._working_copy = stageddatacollection_remote_files()
        mock_grid_path.return_value = [Path("grid.nc")]
        mock_ini_path.return_value = [Path("fake_ini.nc")]
        mock_forcing_paths.return_value = [Path("forcing1.nc"), Path("forcing2.nc")]
        mock_schema_for_ref.return_value.__name__ = "RomsNamelistV0_5_0"
        mock_schema_for_ref.return_value.read.side_effect = lambda _: (
            _REAL_NAMELIST_READ_V0_5_0(EXAMPLE_NAMELIST_V0_5_0)
        )
        return sim

    def _prepare_sim_for_runtime_settings_with_schema(
        self,
        sim,
        stageddatacollection_remote_files,
        mock_grid_path,
        mock_ini_path,
        mock_forcing_paths,
        mock_schema_for_ref,
        schema,
        fixture,
    ):
        """Same as `_prepare_sim_for_runtime_settings_v0_5_0`, but reads a genuine
        `schema` namelist from `fixture` -- for the 0.13.0 startup checks, whose
        gate is the schema class itself.
        """
        sim.runtime_code._working_copy = stageddatacollection_remote_files()
        mock_grid_path.return_value = [Path("grid.nc")]
        mock_ini_path.return_value = [Path("fake_ini.nc")]
        mock_forcing_paths.return_value = [Path("forcing1.nc"), Path("forcing2.nc")]
        mock_schema_for_ref.return_value.__name__ = schema.__name__
        mock_schema_for_ref.return_value.read.side_effect = lambda _: schema.read(
            fixture
        )
        return sim

    @mock.patch("cstar.roms.simulation.namelist_schema_for_ref")
    @mock.patch.object(ROMSSimulation, "_forcing_paths", new_callable=mock.PropertyMock)
    @mock.patch.object(
        ROMSInitialConditions, "path_for_roms", new_callable=mock.PropertyMock
    )
    @mock.patch.object(ROMSModelGrid, "path_for_roms", new_callable=mock.PropertyMock)
    def test_namelist_overrides_derived_value_wins(
        self,
        mock_grid_path,
        mock_ini_path,
        mock_forcing_paths,
        mock_schema_for_ref,
        stub_romssimulation,
        stageddatacollection_remote_files,
    ):
        """An override of a value C-Star derives (`output_root_name`) wins over
        the derived value.
        """
        sim = self._prepare_sim_for_runtime_settings(
            stub_romssimulation,
            stageddatacollection_remote_files,
            mock_grid_path,
            mock_ini_path,
            mock_forcing_paths,
            mock_schema_for_ref,
        )
        sim.namelist_overrides = {
            "simulation_name_settings": {"output_root_name": "custom/output_root"}
        }

        result = sim.roms_runtime_settings

        assert result.simulation_name_settings.output_root_name == (
            "custom/output_root"
        )

    @pytest.mark.parametrize(
        ("use_pio", "expected_output_root", "expected_extract_root"),
        [
            pytest.param(True, "../output/output", "../output/child", id="pio"),
            pytest.param(
                False,
                "../temp_output/output",
                "../temp_output/child",
                id="non_pio",
            ),
        ],
    )
    @mock.patch("cstar.roms.simulation.namelist_schema_for_ref")
    @mock.patch.object(ROMSSimulation, "_forcing_paths", new_callable=mock.PropertyMock)
    @mock.patch.object(
        ROMSInitialConditions,
        "path_for_roms_unpartitioned",
        new_callable=mock.PropertyMock,
    )
    @mock.patch.object(
        ROMSInitialConditions, "path_for_roms", new_callable=mock.PropertyMock
    )
    @mock.patch.object(
        ROMSModelGrid, "path_for_roms_unpartitioned", new_callable=mock.PropertyMock
    )
    @mock.patch.object(ROMSModelGrid, "path_for_roms", new_callable=mock.PropertyMock)
    def test_roms_runtime_settings_output_root_by_pio_mode(
        self,
        mock_grid_path,
        mock_grid_path_unpartitioned,
        mock_ini_path,
        mock_ini_path_unpartitioned,
        mock_forcing_paths,
        mock_schema_for_ref,
        use_pio,
        expected_output_root,
        expected_extract_root,
        stub_romssimulation,
        stageddatacollection_remote_files,
    ):
        """`output_root_name`/`extract_root_name` derive from `use_pio`.

        With ParallelIO, ROMS writes whole files directly into `output`; a
        non-PIO run stages partitioned pieces in `temp_output` first, joined
        by `post_run` into `output`.
        """
        sim = self._prepare_sim_for_runtime_settings(
            stub_romssimulation,
            stageddatacollection_remote_files,
            mock_grid_path,
            mock_ini_path,
            mock_forcing_paths,
            mock_schema_for_ref,
        )
        # PIO reads the unpartitioned dataset path instead; mock it too so
        # both branches of the `self.use_pio` check resolve to a real path.
        mock_grid_path_unpartitioned.return_value = [Path("grid.nc")]
        mock_ini_path_unpartitioned.return_value = [Path("fake_ini.nc")]
        sim.use_pio = use_pio

        result = sim.roms_runtime_settings

        assert result.simulation_name_settings.output_root_name == (
            expected_output_root
        )
        assert result.extract_data_settings.extract_root_name == (expected_extract_root)

    @mock.patch("cstar.roms.simulation.namelist_schema_for_ref")
    @mock.patch.object(ROMSSimulation, "_forcing_paths", new_callable=mock.PropertyMock)
    @mock.patch.object(
        ROMSInitialConditions, "path_for_roms", new_callable=mock.PropertyMock
    )
    @mock.patch.object(ROMSModelGrid, "path_for_roms", new_callable=mock.PropertyMock)
    def test_roms_runtime_settings_forcing_file_count(
        self,
        mock_grid_path,
        mock_ini_path,
        mock_forcing_paths,
        mock_schema_for_ref,
        stub_romssimulation,
        stageddatacollection_remote_files,
    ):
        """More forcing files than a pre-0.13.0 ROMS reads are refused when the
        namelist is built; exactly the limit is accepted.
        """
        sim = self._prepare_sim_for_runtime_settings(
            stub_romssimulation,
            stageddatacollection_remote_files,
            mock_grid_path,
            mock_ini_path,
            mock_forcing_paths,
            mock_schema_for_ref,
        )
        limit = MAX_FORCING_FILES_BEFORE_0_13_0
        mock_forcing_paths.return_value = [Path("f.nc")] * limit
        assert len(sim.roms_runtime_settings.forcing_files.frcfiles) == limit

        mock_forcing_paths.return_value = [Path("f.nc")] * (limit + 1)
        with pytest.raises(ValueError, match="at most 360") as exc:
            _ = sim.roms_runtime_settings
        assert f"{limit + 1} forcing files" in str(exc.value)

    @mock.patch("cstar.roms.simulation.namelist_schema_for_ref")
    @mock.patch.object(ROMSSimulation, "_forcing_paths", new_callable=mock.PropertyMock)
    @mock.patch.object(
        ROMSInitialConditions, "path_for_roms", new_callable=mock.PropertyMock
    )
    @mock.patch.object(ROMSModelGrid, "path_for_roms", new_callable=mock.PropertyMock)
    def test_roms_runtime_settings_file_name_length(
        self,
        mock_grid_path,
        mock_ini_path,
        mock_forcing_paths,
        mock_schema_for_ref,
        stub_romssimulation,
        stageddatacollection_remote_files,
    ):
        """A file name ROMS cannot read is refused when the namelist is built,
        so a pre-run (which never starts ROMS) catches it too; the longest name
        that fits is accepted.
        """
        sim = self._prepare_sim_for_runtime_settings(
            stub_romssimulation,
            stageddatacollection_remote_files,
            mock_grid_path,
            mock_ini_path,
            mock_forcing_paths,
            mock_schema_for_ref,
        )

        def forcing_path(length: int) -> Path:
            return Path("/" + "a" * (length - 4) + ".nc")

        mock_forcing_paths.return_value = [forcing_path(MAX_NAMELIST_FILE_NAME_LENGTH)]
        assert len(sim.roms_runtime_settings.forcing_files.frcfiles[0]) == (
            MAX_NAMELIST_FILE_NAME_LENGTH
        )

        too_long = forcing_path(MAX_NAMELIST_FILE_NAME_LENGTH + 1)
        mock_forcing_paths.return_value = [Path("forcing1.nc"), too_long]
        with pytest.raises(ValueError, match="Shorten these file names") as exc:
            _ = sim.roms_runtime_settings
        message = str(exc.value)
        assert "forcing_files.frcfiles[1]" in message
        assert f"({MAX_NAMELIST_FILE_NAME_LENGTH + 1} > " in message
        assert str(too_long) in message

        # names as written: an override that lengthens one is caught as well
        mock_forcing_paths.return_value = [Path("forcing1.nc")]
        sim.namelist_overrides = {
            "grid_settings": {"grdname": "g" * (MAX_NAMELIST_FILE_NAME_LENGTH + 1)}
        }
        with pytest.raises(ValueError, match=r"grid_settings\.grdname"):
            _ = sim.roms_runtime_settings

    @mock.patch("cstar.roms.simulation.namelist_schema_for_ref")
    @mock.patch.object(ROMSSimulation, "_forcing_paths", new_callable=mock.PropertyMock)
    @mock.patch.object(
        ROMSInitialConditions,
        "path_for_roms_unpartitioned",
        new_callable=mock.PropertyMock,
    )
    @mock.patch.object(
        ROMSInitialConditions, "path_for_roms", new_callable=mock.PropertyMock
    )
    @mock.patch.object(
        ROMSModelGrid, "path_for_roms_unpartitioned", new_callable=mock.PropertyMock
    )
    @mock.patch.object(ROMSModelGrid, "path_for_roms", new_callable=mock.PropertyMock)
    def test_roms_runtime_settings_joined_layout(
        self,
        mock_grid_path,
        mock_grid_path_unpartitioned,
        mock_ini_path,
        mock_ini_path_unpartitioned,
        mock_forcing_paths,
        mock_schema_for_ref,
        joined_simulation,
        stageddatacollection_remote_files,
    ):
        """A joined `io_layout` without ParallelIO names the whole grid and
        initial-condition files and writes its output straight into `output`.
        """
        sim = self._prepare_sim_for_runtime_settings(
            joined_simulation,
            stageddatacollection_remote_files,
            mock_grid_path,
            mock_ini_path,
            mock_forcing_paths,
            mock_schema_for_ref,
        )
        # the partitioned paths differ, so naming either one is detectable
        mock_grid_path.return_value = [Path("partitioned_grid.nc")]
        mock_ini_path.return_value = [Path("partitioned_ini.nc")]
        mock_grid_path_unpartitioned.return_value = [Path("whole_grid.nc")]
        mock_ini_path_unpartitioned.return_value = [Path("whole_ini.nc")]
        assert not sim.use_pio

        result = sim.roms_runtime_settings

        assert result.grid_settings.grdname == "whole_grid.nc"
        assert result.initial_conditions.inifile == "whole_ini.nc"
        assert result.simulation_name_settings.output_root_name == "../output/output"
        assert result.extract_data_settings.extract_root_name == "../output/child"

    @mock.patch("cstar.roms.simulation.namelist_schema_for_ref")
    @mock.patch.object(ROMSSimulation, "_forcing_paths", new_callable=mock.PropertyMock)
    @mock.patch.object(
        ROMSInitialConditions, "path_for_roms", new_callable=mock.PropertyMock
    )
    @mock.patch.object(ROMSModelGrid, "path_for_roms", new_callable=mock.PropertyMock)
    def test_check_runtime_settings_is_an_override_point(
        self,
        mock_grid_path,
        mock_ini_path,
        mock_forcing_paths,
        mock_schema_for_ref,
        stub_romssimulation,
        stageddatacollection_remote_files,
    ):
        """`roms_runtime_settings` runs the start-up checks through
        `_check_runtime_settings`, so a subclass that replaces it is honoured:
        a file name too long for ucla-roms is refused by the base class and
        accepted by one whose model has no such rule.
        """
        too_long = [Path("/" + "a" * MAX_NAMELIST_FILE_NAME_LENGTH + ".nc")]

        checked: list[RomsNamelistBase] = []

        class _NoChecks(ROMSSimulation):
            def _check_runtime_settings(self, nml: RomsNamelistBase) -> None:
                checked.append(nml)

        for cls, expect_refusal in ((ROMSSimulation, True), (_NoChecks, False)):
            sim = _rebuilt_as(cls, stub_romssimulation)
            self._prepare_sim_for_runtime_settings(
                sim,
                stageddatacollection_remote_files,
                mock_grid_path,
                mock_ini_path,
                mock_forcing_paths,
                mock_schema_for_ref,
            )
            mock_forcing_paths.return_value = too_long

            if expect_refusal:
                with pytest.raises(ValueError, match="Shorten these file names"):
                    _ = sim.roms_runtime_settings
            else:
                nml = sim.roms_runtime_settings
                assert checked == [nml]

    @mock.patch("cstar.roms.simulation.namelist_schema_for_ref")
    @mock.patch.object(ROMSSimulation, "_forcing_paths", new_callable=mock.PropertyMock)
    @mock.patch.object(
        ROMSInitialConditions, "path_for_roms", new_callable=mock.PropertyMock
    )
    @mock.patch.object(ROMSModelGrid, "path_for_roms", new_callable=mock.PropertyMock)
    def test_roms_runtime_settings_output_root_name_length(
        self,
        mock_grid_path,
        mock_ini_path,
        mock_forcing_paths,
        mock_schema_for_ref,
        stub_romssimulation,
        stageddatacollection_remote_files,
    ):
        """An `output_root_name` over ROMS's 220-character limit is refused."""
        sim = self._prepare_sim_for_runtime_settings(
            stub_romssimulation,
            stageddatacollection_remote_files,
            mock_grid_path,
            mock_ini_path,
            mock_forcing_paths,
            mock_schema_for_ref,
        )
        sim.namelist_overrides = {
            "simulation_name_settings": {
                "output_root_name": "o" * (MAX_OUTPUT_ROOT_NAME_LENGTH + 1)
            }
        }
        with pytest.raises(ValueError, match=r"simulation_name_settings\.output_root"):
            _ = sim.roms_runtime_settings

    @mock.patch("cstar.roms.simulation.namelist_schema_for_ref")
    @mock.patch.object(ROMSSimulation, "_forcing_paths", new_callable=mock.PropertyMock)
    @mock.patch.object(
        ROMSInitialConditions, "path_for_roms", new_callable=mock.PropertyMock
    )
    @mock.patch.object(ROMSModelGrid, "path_for_roms", new_callable=mock.PropertyMock)
    def test_namelist_overrides_nested_partial_override(
        self,
        mock_grid_path,
        mock_ini_path,
        mock_forcing_paths,
        mock_schema_for_ref,
        stub_romssimulation,
        stageddatacollection_remote_files,
    ):
        """A nested partial override only touches the named key: sibling keys
        in the same group keep the namelist file's values.
        """
        sim = self._prepare_sim_for_runtime_settings(
            stub_romssimulation,
            stageddatacollection_remote_files,
            mock_grid_path,
            mock_ini_path,
            mock_forcing_paths,
            mock_schema_for_ref,
        )
        file_namelist = _REAL_NAMELIST_READ(EXAMPLE_NAMELIST)
        sim.namelist_overrides = {"time_stepping": {"ndtfast": 5}}

        result = sim.roms_runtime_settings

        assert result.time_stepping.ndtfast == 5
        assert result.time_stepping.ninfo == file_namelist.time_stepping.ninfo
        assert result.time_stepping.dt == file_namelist.time_stepping.dt

    @mock.patch("cstar.roms.simulation.namelist_schema_for_ref")
    @mock.patch.object(ROMSSimulation, "_forcing_paths", new_callable=mock.PropertyMock)
    @mock.patch.object(
        ROMSInitialConditions, "path_for_roms", new_callable=mock.PropertyMock
    )
    @mock.patch.object(ROMSModelGrid, "path_for_roms", new_callable=mock.PropertyMock)
    def test_namelist_overrides_dt_recomputes_ntimes(
        self,
        mock_grid_path,
        mock_ini_path,
        mock_forcing_paths,
        mock_schema_for_ref,
        stub_romssimulation,
        stageddatacollection_remote_files,
    ):
        """Overriding `time_stepping.dt` recomputes `ntimes` from the new,
        effective `dt` and the run length.
        """
        sim = self._prepare_sim_for_runtime_settings(
            stub_romssimulation,
            stageddatacollection_remote_files,
            mock_grid_path,
            mock_ini_path,
            mock_forcing_paths,
            mock_schema_for_ref,
        )
        sim.namelist_overrides = {"time_stepping": {"dt": 100.0}}

        result = sim.roms_runtime_settings

        run_length_seconds = int((sim.end_date - sim.start_date).total_seconds())
        assert result.time_stepping.dt == 100.0
        assert result.time_stepping.ntimes == run_length_seconds // 100.0

    @mock.patch("cstar.roms.simulation.namelist_schema_for_ref")
    @mock.patch.object(ROMSSimulation, "_forcing_paths", new_callable=mock.PropertyMock)
    @mock.patch.object(
        ROMSInitialConditions, "path_for_roms", new_callable=mock.PropertyMock
    )
    @mock.patch.object(ROMSModelGrid, "path_for_roms", new_callable=mock.PropertyMock)
    def test_namelist_overrides_explicit_ntimes_stands(
        self,
        mock_grid_path,
        mock_ini_path,
        mock_forcing_paths,
        mock_schema_for_ref,
        stub_romssimulation,
        stageddatacollection_remote_files,
    ):
        """Overriding both `dt` and `ntimes` leaves the explicit `ntimes` as-is
        (it is not recomputed from the overridden `dt`).
        """
        sim = self._prepare_sim_for_runtime_settings(
            stub_romssimulation,
            stageddatacollection_remote_files,
            mock_grid_path,
            mock_ini_path,
            mock_forcing_paths,
            mock_schema_for_ref,
        )
        sim.namelist_overrides = {"time_stepping": {"dt": 100.0, "ntimes": 42}}

        result = sim.roms_runtime_settings

        assert result.time_stepping.dt == 100.0
        assert result.time_stepping.ntimes == 42

    @mock.patch("cstar.roms.simulation.namelist_schema_for_ref")
    @mock.patch.object(ROMSSimulation, "_forcing_paths", new_callable=mock.PropertyMock)
    @mock.patch.object(
        ROMSInitialConditions, "path_for_roms", new_callable=mock.PropertyMock
    )
    @mock.patch.object(ROMSModelGrid, "path_for_roms", new_callable=mock.PropertyMock)
    def test_namelist_overrides_nonpositive_dt_raises_even_with_ntimes(
        self,
        mock_grid_path,
        mock_ini_path,
        mock_forcing_paths,
        mock_schema_for_ref,
        stub_romssimulation,
        stageddatacollection_remote_files,
    ):
        """A non-positive effective `dt` is rejected even when `ntimes` is also
        overridden (the check must not be skipped with the ntimes derivation).
        """
        sim = self._prepare_sim_for_runtime_settings(
            stub_romssimulation,
            stageddatacollection_remote_files,
            mock_grid_path,
            mock_ini_path,
            mock_forcing_paths,
            mock_schema_for_ref,
        )
        sim.namelist_overrides = {"time_stepping": {"dt": -10.0, "ntimes": 100}}

        with pytest.raises(ValueError, match="must be positive"):
            _ = sim.roms_runtime_settings

    @mock.patch("cstar.roms.simulation.namelist_schema_for_ref")
    @mock.patch.object(ROMSSimulation, "_forcing_paths", new_callable=mock.PropertyMock)
    @mock.patch.object(
        ROMSInitialConditions, "path_for_roms", new_callable=mock.PropertyMock
    )
    @mock.patch.object(ROMSModelGrid, "path_for_roms", new_callable=mock.PropertyMock)
    def test_namelist_overrides_non_dividing_output_stream_raises(
        self,
        mock_grid_path,
        mock_ini_path,
        mock_forcing_paths,
        mock_schema_for_ref,
        stub_romssimulation,
        stageddatacollection_remote_files,
    ):
        """An override that enables an output stream whose file-rollover
        frequency doesn't evenly divide the restart period is rejected --
        ucla-roms >= 0.5.0's `check_output_divides_rst` (`precheck.F90`) would
        abort the run at startup otherwise. Uses `frc` (not cppdef-gated), so
        it fires with no staged `cppdefs.opt` (`compile_time_code` unset on
        `stub_romssimulation` -> `_active_cppdefs_for_precheck` returns `{}`).
        """
        sim = self._prepare_sim_for_runtime_settings_v0_5_0(
            stub_romssimulation,
            stageddatacollection_remote_files,
            mock_grid_path,
            mock_ini_path,
            mock_forcing_paths,
            mock_schema_for_ref,
        )
        # basic_output_settings.output_period_rst is 86400 s in the fixture;
        # 3 * 1000 = 3000 s does not evenly divide it.
        sim.namelist_overrides = {
            "frc_output_settings": {
                "wrt_frc": True,
                "output_period_frc": 1000.0,
                "nrpf_frc": 3,
            }
        }

        with pytest.raises(ValueError, match="evenly divide"):
            _ = sim.roms_runtime_settings

    @mock.patch("cstar.roms.simulation.namelist_schema_for_ref")
    @mock.patch.object(ROMSSimulation, "_forcing_paths", new_callable=mock.PropertyMock)
    @mock.patch.object(
        ROMSInitialConditions, "path_for_roms", new_callable=mock.PropertyMock
    )
    @mock.patch.object(ROMSModelGrid, "path_for_roms", new_callable=mock.PropertyMock)
    def test_namelist_overrides_dividing_output_stream_passes(
        self,
        mock_grid_path,
        mock_ini_path,
        mock_forcing_paths,
        mock_schema_for_ref,
        stub_romssimulation,
        stageddatacollection_remote_files,
    ):
        """Companion to the non-dividing case: enabling `frc` with the
        fixture's own (conforming) `nrpf_frc`/`output_period_frc` does not
        raise.
        """
        sim = self._prepare_sim_for_runtime_settings_v0_5_0(
            stub_romssimulation,
            stageddatacollection_remote_files,
            mock_grid_path,
            mock_ini_path,
            mock_forcing_paths,
            mock_schema_for_ref,
        )
        # Fixture values: nrpf_frc=4, output_period_frc=3600.0 -> 14400 s,
        # which evenly divides output_period_rst=86400 s -- only enable it.
        sim.namelist_overrides = {"frc_output_settings": {"wrt_frc": True}}

        result = sim.roms_runtime_settings

        assert result.frc_output_settings.wrt_frc is True

    @mock.patch("cstar.roms.simulation.namelist_schema_for_ref")
    @mock.patch.object(ROMSSimulation, "_forcing_paths", new_callable=mock.PropertyMock)
    @mock.patch.object(
        ROMSInitialConditions, "path_for_roms", new_callable=mock.PropertyMock
    )
    @mock.patch.object(ROMSModelGrid, "path_for_roms", new_callable=mock.PropertyMock)
    def test_namelist_overrides_off_marbl_step_cdr_average_raises(
        self,
        mock_grid_path,
        mock_ini_path,
        mock_forcing_paths,
        mock_schema_for_ref,
        stub_romssimulation,
        stageddatacollection_remote_files,
    ):
        """An override that turns the `_cdr` average on with a period that is not
        a whole multiple of the MARBL step is rejected -- ucla-roms >= 0.13.0's
        `check_avg_ends_on_marbl_step` (`precheck.F90`) would abort the run at
        startup otherwise. The fixture's `dt` is 2160 s and its `marbl_timestep`
        3600 s, which ROMS rounds down to one `dt`: a 2160 s MARBL step.
        """
        sim = self._prepare_sim_for_runtime_settings_with_schema(
            stub_romssimulation,
            stageddatacollection_remote_files,
            mock_grid_path,
            mock_ini_path,
            mock_forcing_paths,
            mock_schema_for_ref,
            RomsNamelistV0_13_0,
            EXAMPLE_NAMELIST_V0_13_0,
        )
        # the fixture's 3600 s `_cdr` period (nrpf_cdr 24) divides the restart
        # period, so only the MARBL-step rule fires
        sim.namelist_overrides = {"cdr_output_settings": {"do_cdr_output": True}}

        with (
            mock.patch.object(
                ROMSSimulation,
                "_active_cppdefs_for_precheck",
                return_value={"marbl": True, "marbl_diags": True, "cdr_forcing": True},
            ),
            pytest.raises(ValueError, match="output_period_cdr.*3600.0 s"),
        ):
            _ = sim.roms_runtime_settings

    @mock.patch("cstar.roms.simulation.namelist_schema_for_ref")
    @mock.patch.object(ROMSSimulation, "_forcing_paths", new_callable=mock.PropertyMock)
    @mock.patch.object(
        ROMSInitialConditions, "path_for_roms", new_callable=mock.PropertyMock
    )
    @mock.patch.object(ROMSModelGrid, "path_for_roms", new_callable=mock.PropertyMock)
    def test_namelist_overrides_on_marbl_step_cdr_average_passes(
        self,
        mock_grid_path,
        mock_ini_path,
        mock_forcing_paths,
        mock_schema_for_ref,
        stub_romssimulation,
        stageddatacollection_remote_files,
    ):
        """Companion to the off-step case: a `_cdr` period of two MARBL steps
        (4320 s; `nrpf_cdr` 20 keeps the file rollover dividing the restart
        period) does not raise.
        """
        sim = self._prepare_sim_for_runtime_settings_with_schema(
            stub_romssimulation,
            stageddatacollection_remote_files,
            mock_grid_path,
            mock_ini_path,
            mock_forcing_paths,
            mock_schema_for_ref,
            RomsNamelistV0_13_0,
            EXAMPLE_NAMELIST_V0_13_0,
        )
        sim.namelist_overrides = {
            "cdr_output_settings": {
                "do_cdr_output": True,
                "output_period_cdr": 4320.0,
                "nrpf_cdr": 20,
            }
        }

        with mock.patch.object(
            ROMSSimulation,
            "_active_cppdefs_for_precheck",
            return_value={"marbl": True, "marbl_diags": True, "cdr_forcing": True},
        ):
            result = sim.roms_runtime_settings

        assert result.cdr_output_settings.output_period_cdr == 4320.0

    @mock.patch("cstar.roms.simulation.namelist_schema_for_ref")
    @mock.patch.object(ROMSSimulation, "_forcing_paths", new_callable=mock.PropertyMock)
    @mock.patch.object(
        ROMSInitialConditions, "path_for_roms", new_callable=mock.PropertyMock
    )
    @mock.patch.object(ROMSModelGrid, "path_for_roms", new_callable=mock.PropertyMock)
    def test_namelist_overrides_off_marbl_step_cdr_average_not_checked_before_0_13_0(
        self,
        mock_grid_path,
        mock_ini_path,
        mock_forcing_paths,
        mock_schema_for_ref,
        stub_romssimulation,
        stageddatacollection_remote_files,
    ):
        """The same off-step override on a 0.12.0 schema is not checked: those
        releases do not abort on it.
        """
        sim = self._prepare_sim_for_runtime_settings_with_schema(
            stub_romssimulation,
            stageddatacollection_remote_files,
            mock_grid_path,
            mock_ini_path,
            mock_forcing_paths,
            mock_schema_for_ref,
            RomsNamelistV0_12_0,
            EXAMPLE_NAMELIST_V0_12_0,
        )
        sim.namelist_overrides = {"cdr_output_settings": {"do_cdr_output": True}}

        with mock.patch.object(
            ROMSSimulation,
            "_active_cppdefs_for_precheck",
            return_value={"marbl": True, "marbl_diags": True, "cdr_forcing": True},
        ):
            result = sim.roms_runtime_settings

        assert result.cdr_output_settings.do_cdr_output is True

    @mock.patch("cstar.roms.simulation.namelist_schema_for_ref")
    @mock.patch.object(ROMSSimulation, "_forcing_paths", new_callable=mock.PropertyMock)
    @mock.patch.object(
        ROMSInitialConditions, "path_for_roms", new_callable=mock.PropertyMock
    )
    @mock.patch.object(ROMSModelGrid, "path_for_roms", new_callable=mock.PropertyMock)
    def test_namelist_overrides_list_value_replaces_wholesale(
        self,
        mock_grid_path,
        mock_ini_path,
        mock_forcing_paths,
        mock_schema_for_ref,
        stub_romssimulation,
        stageddatacollection_remote_files,
    ):
        """A list-valued override replaces the existing list wholesale — a
        shorter override list must not be padded with the file's trailing values.
        """
        sim = self._prepare_sim_for_runtime_settings(
            stub_romssimulation,
            stageddatacollection_remote_files,
            mock_grid_path,
            mock_ini_path,
            mock_forcing_paths,
            mock_schema_for_ref,
        )
        sim.namelist_overrides = {"tracer_diff2": {"tnu2": [2.0, 2.0]}}

        result = sim.roms_runtime_settings

        assert result.tracer_diff2.tnu2 == [2.0, 2.0]

    @mock.patch("cstar.roms.simulation.namelist_schema_for_ref")
    @mock.patch.object(ROMSSimulation, "_forcing_paths", new_callable=mock.PropertyMock)
    @mock.patch.object(
        ROMSInitialConditions, "path_for_roms", new_callable=mock.PropertyMock
    )
    @mock.patch.object(ROMSModelGrid, "path_for_roms", new_callable=mock.PropertyMock)
    def test_namelist_overrides_unknown_group_raises(
        self,
        mock_grid_path,
        mock_ini_path,
        mock_forcing_paths,
        mock_schema_for_ref,
        stub_romssimulation,
        stageddatacollection_remote_files,
    ):
        """An unknown namelist group in `namelist_overrides` raises a
        `ValueError` naming the schema (the strict, `extra="forbid"` model
        rejects it on `model_validate`).
        """
        sim = self._prepare_sim_for_runtime_settings(
            stub_romssimulation,
            stageddatacollection_remote_files,
            mock_grid_path,
            mock_ini_path,
            mock_forcing_paths,
            mock_schema_for_ref,
        )
        sim.namelist_overrides = {"not_a_real_group": {"foo": 1}}

        with pytest.raises(ValueError, match="failed validation against") as exc:
            sim.roms_runtime_settings

        assert isinstance(exc.value.__cause__, ValidationError)

    @mock.patch("cstar.roms.simulation.namelist_schema_for_ref")
    @mock.patch.object(ROMSSimulation, "_forcing_paths", new_callable=mock.PropertyMock)
    @mock.patch.object(
        ROMSInitialConditions, "path_for_roms", new_callable=mock.PropertyMock
    )
    @mock.patch.object(ROMSModelGrid, "path_for_roms", new_callable=mock.PropertyMock)
    def test_namelist_overrides_unknown_key_raises(
        self,
        mock_grid_path,
        mock_ini_path,
        mock_forcing_paths,
        mock_schema_for_ref,
        stub_romssimulation,
        stageddatacollection_remote_files,
    ):
        """An unknown key within a known namelist group raises a `ValueError`
        naming the schema.
        """
        sim = self._prepare_sim_for_runtime_settings(
            stub_romssimulation,
            stageddatacollection_remote_files,
            mock_grid_path,
            mock_ini_path,
            mock_forcing_paths,
            mock_schema_for_ref,
        )
        sim.namelist_overrides = {"time_stepping": {"not_a_real_key": 1}}

        with pytest.raises(ValueError, match="failed validation against") as exc:
            sim.roms_runtime_settings

        assert isinstance(exc.value.__cause__, ValidationError)

    @mock.patch("cstar.roms.simulation.namelist_schema_for_ref")
    @mock.patch.object(ROMSSimulation, "_forcing_paths", new_callable=mock.PropertyMock)
    @mock.patch.object(
        ROMSInitialConditions, "path_for_roms", new_callable=mock.PropertyMock
    )
    @mock.patch.object(ROMSModelGrid, "path_for_roms", new_callable=mock.PropertyMock)
    def test_namelist_overrides_np_xi_superseded_by_discretization(
        self,
        mock_grid_path,
        mock_ini_path,
        mock_forcing_paths,
        mock_schema_for_ref,
        stub_romssimulation,
        stageddatacollection_remote_files,
    ):
        """The discretization is authoritative for the processor grid: an
        `np_xi` override is superseded with a warning (blueprint validation
        rejects conflicts earlier; this covers the direct-API path).
        """
        sim = self._prepare_sim_for_runtime_settings(
            stub_romssimulation,
            stageddatacollection_remote_files,
            mock_grid_path,
            mock_ini_path,
            mock_forcing_paths,
            mock_schema_for_ref,
        )
        assert sim.discretization.n_procs_x == 2
        sim.namelist_overrides = {"param_settings": {"np_xi": 99}}

        with pytest.warns(UserWarning, match="np_xi.*superseded by the partitioning"):
            result = sim.roms_runtime_settings

        assert result.param_settings.np_xi == 2

    @mock.patch("cstar.roms.simulation.namelist_schema_for_ref")
    @mock.patch.object(ROMSSimulation, "_forcing_paths", new_callable=mock.PropertyMock)
    @mock.patch.object(
        ROMSInitialConditions,
        "path_for_roms_unpartitioned",
        new_callable=mock.PropertyMock,
    )
    @mock.patch.object(
        ROMSInitialConditions, "path_for_roms", new_callable=mock.PropertyMock
    )
    @mock.patch.object(
        ROMSModelGrid, "path_for_roms_unpartitioned", new_callable=mock.PropertyMock
    )
    @mock.patch.object(ROMSModelGrid, "path_for_roms", new_callable=mock.PropertyMock)
    @pytest.mark.parametrize(
        ("use_pio", "override", "env", "login_node", "expected"),
        [
            (True, None, {"SLURM_TASKS_PER_NODE": "4,2"}, False, 4),
            (True, 3, {"SLURM_TASKS_PER_NODE": "4,2"}, False, 3),
            (False, None, {"SLURM_TASKS_PER_NODE": "4,2"}, False, None),
            (True, None, None, False, 6),
            (True, None, None, True, None),
        ],
        ids=[
            "in-job",
            "explicit-kept",
            "non-pio-untouched",
            "no-scheduler",
            "login-node-left-empty",
        ],
    )
    def test_pio_stride_filled_at_launch(
        self,
        mock_grid_path,
        mock_grid_path_unpartitioned,
        mock_ini_path,
        mock_ini_path_unpartitioned,
        mock_forcing_paths,
        mock_schema_for_ref,
        stub_romssimulation,
        stageddatacollection_remote_files,
        monkeypatch,
        use_pio,
        override,
        env,
        login_node,
        expected,
    ):
        """An unset `pio_stride` becomes the most ranks on one node for a PIO
        build; an explicit value and a non-PIO build are left alone, and a
        cluster's login node (a pre-run) leaves it for the launch to set.
        """
        for var in ("SLURM_JOB_ID", "SLURM_JOBID", "PBS_JOBID", "SLURM_TASKS_PER_NODE"):
            monkeypatch.delenv(var, raising=False)
        monkeypatch.setattr(
            "cstar.roms.simulation.outside_scheduler_job",
            lambda _sysmgr: object() if login_node else None,
        )
        if env is not None:
            monkeypatch.setenv("SLURM_JOB_ID", "1")
            for key, value in env.items():
                monkeypatch.setenv(key, value)
        sim = self._prepare_sim_for_runtime_settings_with_schema(
            stub_romssimulation,
            stageddatacollection_remote_files,
            mock_grid_path,
            mock_ini_path,
            mock_forcing_paths,
            mock_schema_for_ref,
            RomsNamelistV0_13_0,
            EXAMPLE_NAMELIST_V0_13_0,
        )
        assert sim.discretization.n_procs_tot == 6
        mock_grid_path_unpartitioned.return_value = [Path("grid.nc")]
        mock_ini_path_unpartitioned.return_value = [Path("fake_ini.nc")]
        sim.use_pio = use_pio
        sim.namelist_overrides = {"pio_settings": {"pio_stride": override}}

        result = sim.roms_runtime_settings

        assert result.pio_settings.pio_stride == expected

    @mock.patch("cstar.roms.simulation.namelist_schema_for_ref")
    @mock.patch.object(ROMSSimulation, "_forcing_paths", new_callable=mock.PropertyMock)
    @mock.patch.object(
        ROMSInitialConditions,
        "path_for_roms_unpartitioned",
        new_callable=mock.PropertyMock,
    )
    @mock.patch.object(
        ROMSInitialConditions, "path_for_roms", new_callable=mock.PropertyMock
    )
    @mock.patch.object(
        ROMSModelGrid, "path_for_roms_unpartitioned", new_callable=mock.PropertyMock
    )
    @mock.patch.object(ROMSModelGrid, "path_for_roms", new_callable=mock.PropertyMock)
    def test_pio_stride_fill_keeps_pio_direct_read(
        self,
        mock_grid_path,
        mock_grid_path_unpartitioned,
        mock_ini_path,
        mock_ini_path_unpartitioned,
        mock_forcing_paths,
        mock_schema_for_ref,
        stub_romssimulation,
        stageddatacollection_remote_files,
        monkeypatch,
        tmp_path,
    ):
        """Filling an empty `pio_stride` at launch leaves the other `&PIO_SETTINGS`
        key, `pio_direct_read`, as the user set it, in the model and the file.
        """
        for var in ("SLURM_JOB_ID", "SLURM_JOBID", "PBS_JOBID", "SLURM_TASKS_PER_NODE"):
            monkeypatch.delenv(var, raising=False)
        monkeypatch.setattr(
            "cstar.roms.simulation.outside_scheduler_job", lambda _sysmgr: None
        )
        monkeypatch.setenv("SLURM_JOB_ID", "1")
        monkeypatch.setenv("SLURM_TASKS_PER_NODE", "4,2")
        sim = self._prepare_sim_for_runtime_settings_with_schema(
            stub_romssimulation,
            stageddatacollection_remote_files,
            mock_grid_path,
            mock_ini_path,
            mock_forcing_paths,
            mock_schema_for_ref,
            RomsNamelistV0_16_0,
            EXAMPLE_NAMELIST_V0_16_0,
        )
        mock_grid_path_unpartitioned.return_value = [Path("grid.nc")]
        mock_ini_path_unpartitioned.return_value = [Path("fake_ini.nc")]
        sim.use_pio = True
        sim.namelist_overrides = {
            "pio_settings": {"pio_stride": None, "pio_direct_read": "off"}
        }

        result = sim.roms_runtime_settings

        assert result.pio_settings.pio_stride == 4
        assert result.pio_settings.pio_direct_read == "off"
        written = tmp_path / "roms.nml"
        result.write(written)
        assert re.search(r"pio_direct_read\s*=\s*'off'", written.read_text())

    @mock.patch("cstar.roms.simulation.namelist_schema_for_ref")
    @mock.patch.object(ROMSSimulation, "_forcing_paths", new_callable=mock.PropertyMock)
    @mock.patch.object(
        ROMSInitialConditions,
        "path_for_roms_unpartitioned",
        new_callable=mock.PropertyMock,
    )
    @mock.patch.object(
        ROMSInitialConditions, "path_for_roms", new_callable=mock.PropertyMock
    )
    @mock.patch.object(
        ROMSModelGrid, "path_for_roms_unpartitioned", new_callable=mock.PropertyMock
    )
    @mock.patch.object(ROMSModelGrid, "path_for_roms", new_callable=mock.PropertyMock)
    def test_pio_stride_unreadable_placement_warns_and_uses_one(
        self,
        mock_grid_path,
        mock_grid_path_unpartitioned,
        mock_ini_path,
        mock_ini_path_unpartitioned,
        mock_forcing_paths,
        mock_schema_for_ref,
        stub_romssimulation,
        stageddatacollection_remote_files,
        monkeypatch,
    ):
        """Inside a job whose placement C-Star cannot read, `pio_stride` is 1
        with a warning rather than an error.
        """
        monkeypatch.delenv("SLURM_TASKS_PER_NODE", raising=False)
        monkeypatch.delenv("SLURM_JOBID", raising=False)
        monkeypatch.delenv("PBS_JOBID", raising=False)
        monkeypatch.setenv("SLURM_JOB_ID", "1")
        sim = self._prepare_sim_for_runtime_settings_with_schema(
            stub_romssimulation,
            stageddatacollection_remote_files,
            mock_grid_path,
            mock_ini_path,
            mock_forcing_paths,
            mock_schema_for_ref,
            RomsNamelistV0_13_0,
            EXAMPLE_NAMELIST_V0_13_0,
        )
        mock_grid_path_unpartitioned.return_value = [Path("grid.nc")]
        mock_ini_path_unpartitioned.return_value = [Path("fake_ini.nc")]
        sim.use_pio = True
        sim.namelist_overrides = {"pio_settings": {"pio_stride": None}}

        with pytest.warns(UserWarning, match="could not read how this job places"):
            result = sim.roms_runtime_settings

        assert result.pio_settings.pio_stride == 1

    @mock.patch("cstar.roms.simulation.namelist_schema_for_ref")
    @mock.patch.object(ROMSSimulation, "_forcing_paths", new_callable=mock.PropertyMock)
    @mock.patch.object(
        ROMSInitialConditions, "path_for_roms", new_callable=mock.PropertyMock
    )
    @mock.patch.object(ROMSModelGrid, "path_for_roms", new_callable=mock.PropertyMock)
    def test_namelist_overrides_np_xi_matching_value_no_warning(
        self,
        mock_grid_path,
        mock_ini_path,
        mock_forcing_paths,
        mock_schema_for_ref,
        stub_romssimulation,
        stageddatacollection_remote_files,
    ):
        """An `np_xi` override matching the discretization is applied without a
        supersession warning.
        """
        sim = self._prepare_sim_for_runtime_settings(
            stub_romssimulation,
            stageddatacollection_remote_files,
            mock_grid_path,
            mock_ini_path,
            mock_forcing_paths,
            mock_schema_for_ref,
        )
        assert sim.discretization.n_procs_x == 2
        sim.namelist_overrides = {"param_settings": {"np_xi": 2}}

        with warnings.catch_warnings():
            warnings.simplefilter("error")
            result = sim.roms_runtime_settings

        assert result.param_settings.np_xi == 2

    def test_input_datasets(self, stub_romssimulation):
        """Test that the `input_datasets` property returns the correct list of
        `ROMSInputDataset` instances.

        This test ensures that `input_datasets` correctly aggregates all input datasets
        associated with the simulation, including the model grid, initial conditions,
        tidal forcing, boundary forcing, and surface forcing.

        Assertions
        ----------
        - The `input_datasets` property returns a list containing:
          - `model_grid`
          - `initial_conditions`
          - `tidal_forcing`
          - All entries in `boundary_forcing`
          - All entries in `surface_forcing`
          - All entries in `forcing_corrections`
          - All entries in `carbonate_sensitivity`
        - The order of elements in the list matches the expected order.

        Mocks & Fixtures
        ----------------
        - `stub_romssimulation` : A fixture providing an initialized
          `ROMSSimulation` instance.
        """
        sim = stub_romssimulation
        mg = sim.model_grid
        ic = sim.initial_conditions
        td = sim.tidal_forcing
        rf = sim.river_forcing
        bc = sim.boundary_forcing[0]
        sf = sim.surface_forcing[0]
        fc = sim.forcing_corrections[0]
        cs = sim.carbonate_sensitivity[0]
        cdr = sim.cdr_forcing
        ni = sim.nesting_info["child"]

        assert sim.input_datasets == [mg, ic, td, rf, cdr, ni, bc, sf, fc, cs]

    @pytest.mark.parametrize(
        "start_date, valid_start_date, end_date, valid_end_date, substring",
        [
            (
                "1992-02-11",
                "1993-05-15",
                "2000-01-01",
                "2000-01-01",
                "before the earliest",
            ),
            (
                "1992-02-11",
                "1992-02-11",
                "2001-01-01",
                "2000-01-01",
                "after the latest",
            ),
            ("1993-05-15", "1900-01-01", "1992-02-11", "2000-01-01", "after end_date"),
        ],
    )
    def test_validate_date_range(
        self,
        tmp_path,
        start_date,
        valid_start_date,
        end_date,
        valid_end_date,
        substring,
    ):
        """Test the _validate_date_range function.

        This test ensures the _validate_date_range function correctly raises
        a ValueError in each of the following cases:
        - The start date is before the valid_start_date
        - The end date is after the valid_end_date
        - The start date is after the end date


        Parameters
        ----------
        start_date : str
           The requested simulation start date.
        valid_start_date : str
           The earliest valid start date for the simulation.
        end_date : str
           The requested simulation end date.
        valid_end_date : str
           The latest valid end date for the simulation.
        substring : str
           A substring expected to be found in the raised error message.

        Mocks & Fixtures
        ----------------
        - `tmp_path` : A pytest fixture providing a temporary directory for filesystem-safe tests.

        Assertions
        ----------
        - Checks that `ROMSSimulation` raises a `ValueError` when the provided dates are invalid.
        - Asserts that the error message contains a specific substring identifying the issue.
        """
        with pytest.raises(ValueError) as exception_info:
            ROMSSimulation(
                name="test",
                directory=tmp_path,
                runtime_code=[],
                compile_time_code=[],
                discretization=ROMSDiscretization(),
                start_date=start_date,
                end_date=end_date,
                valid_start_date=valid_start_date,
                valid_end_date=valid_end_date,
            )

            assert substring in str(exception_info.value)

    def test_check_inputdataset_dates_raises_for_mismatched_netcdf(
        self, stub_romssimulation, roms_river_forcing
    ):
        """Test that `_check_inputdataset_dates` raises for a single dataset
        whose `start_date` mismatches the simulation's.

        Dates are never corrected any more (only roms-tools YAML sources used
        to be correctable, and `ROMSInputDataset.validate` now rejects YAML
        sources outright), so any mismatch is uncorrectable.
        """
        sim = stub_romssimulation
        sim.river_forcing = roms_river_forcing(start_date="1999-01-01")

        with pytest.raises(ValueError, match="does not match that of ROMSSimulation"):
            sim._check_inputdataset_dates(sim.river_forcing)

    @pytest.mark.parametrize(
        "spans",
        [
            pytest.param(
                [("2025-01-01", "2025-12-31"), ("2025-06-01", "2025-12-31")],
                id="second file starts late",
            ),
            pytest.param(
                [("2025-02-01", "2025-06-01"), ("2025-06-01", "2025-12-31")],
                id="sequence starts after the simulation",
            ),
        ],
    )
    def test_check_inputdataset_dates_raises_for_a_list_with_an_unmatched_start(
        self, stub_romssimulation, roms_river_forcing, spans
    ):
        """Test that a list of datasets raises when one starts neither at the
        simulation's start nor where another dataset in the list ends.

        The simulation runs 2025-01-01 to 2025-12-31.
        """
        sim = stub_romssimulation
        datasets = [roms_river_forcing(start_date=sd, end_date=ed) for sd, ed in spans]

        with pytest.raises(ValueError, match="Start date of ROMSRiverForcing"):
            sim._check_inputdataset_dates(datasets)

    def test_check_inputdataset_dates_accepts_a_contiguous_list(
        self, stub_romssimulation, roms_river_forcing
    ):
        """Test that a list of datasets covering the simulation end to end, each
        starting where the previous one ends, passes the check.
        """
        sim = stub_romssimulation
        datasets = [
            roms_river_forcing(start_date="2025-01-01", end_date="2025-06-01"),
            roms_river_forcing(start_date="2025-06-01", end_date="2025-12-31"),
        ]

        sim._check_inputdataset_dates(datasets)

    @mock.patch(
        "cstar.roms.simulation.ROMSInputDataset.source_partitioning",
        new_callable=mock.PropertyMock,
    )
    def test_check_inputdataset_partitioning(
        self, mock_source_partitioning, stub_romssimulation
    ):
        """
        Test that ROMSSimulation fails to initialize if one of its input datasets
        has a different partitioning to the simulation
        """
        mock_source_partitioning.return_value = (120, 360)
        with pytest.raises(ValueError, match="Cannot instantiate ROMSSimulation"):
            sim = stub_romssimulation
            sim._check_inputdataset_partitioning(sim.model_grid)


class TestTree:
    """Test class for the `tree` method of `ROMSSimulation`.

    This test suite ensures that the tree structure output of `ROMSSimulation`
    instances is correctly formatted and contains the expected information.

    Tests
    -----
    - `test_tree()`: Confirms that the `tree` method correctly formats a hierarchical
      directory structure representing runtime code, compile-time code, and input datasets.

    Mocks & Fixtures
    ----------------
    - `stub_romssimulation`: A fixture providing an initialized `ROMSSimulation`
      instance with a populated directory structure.
    """

    def test_tree(self, stub_romssimulation, log: logging.Logger):
        """Test the `tree` method of `ROMSSimulation`.

        Ensures that calling `tree()` on a `ROMSSimulation` instance correctly
        returns a hierarchical string representation of the simulation's directory
        structure, including runtime code, compile-time code, and input datasets.

        Parameters
        ----------
        stub_romssimulation : fixture
            A fixture providing an initialized `ROMSSimulation` instance.

        Assertions
        ----------
        - The output of tree() matches a predefined string
        """
        sim = stub_romssimulation
        expected_tree = f"""\
{sim.directory}
└── ROMS
    ├── input_datasets
    │   ├── grid.nc
    │   ├── initial.nc
    │   ├── tidal.nc
    │   ├── river.nc
    │   ├── cdr.nc
    │   ├── nesting.nc
    │   ├── boundary.nc
    │   ├── surface.nc
    │   ├── sw_corr.nc
    │   └── cdrgas.nc
    ├── runtime_code
    │   ├── file1
    │   ├── namelist.nml
    │   ├── marbl_in
    │   ├── marbl_tracer_output_list
    │   └── marbl_diagnostic_output_list
    └── compile_time_code
        ├── file1.h
        └── file2.opt
"""

        assert sim.tree() == expected_tree


class TestToAndFromDictAndBlueprint:
    """Tests for the `to_dict`, `from_dict`, `to_blueprint`, and `from_blueprint`
    methods of `ROMSSimulation`.

    This test class ensures that `ROMSSimulation` instances can be correctly serialized
    to dictionaries and YAML blueprints, and that they can be reconstructed accurately
    from these representations.
    """

    def test_to_dict(self, stub_romssimulation, stub_romssimulation_dict):
        """Tests that `to_dict()` correctly represents a `ROMSSimulation` instance in a
        dictionary.

        This test ensures that the dictionary returned by `to_dict()` contains all expected
        key-value pairs unique to `ROMSSimulation` (excluding those inherited from `Simulation`,
        which are tested separately).
        """
        sim = stub_romssimulation
        tested_dict = sim.to_dict()
        target_dict = stub_romssimulation_dict

        assert tested_dict.get("marbl_codebase") == target_dict.get("marbl_codebase")
        assert tested_dict.get("model_grid") == target_dict.get("model_grid")
        assert tested_dict.get("initial_conditions") == target_dict.get(
            "initial_conditions"
        )
        assert tested_dict.get("tidal_forcing") == target_dict.get("tidal_forcing")
        assert tested_dict.get("boundary_forcing") == target_dict.get(
            "boundary_forcing"
        )
        assert tested_dict.get("surface_forcing") == target_dict.get("surface_forcing")
        assert tested_dict.get("carbonate_sensitivity") == target_dict.get(
            "carbonate_sensitivity"
        )

    def test_from_dict(
        self,
        stub_romssimulation,
        stub_romssimulation_dict,
        patch_romssimulation_init_sourcedata,
    ):
        """Tests that `from_dict()` correctly reconstructs a `ROMSSimulation` instance.

        This test verifies that calling `from_dict()` with a valid simulation dictionary
        results in an instance matching the expected `ROMSSimulation`.

        Assertions
        --------------
        - The reconstructed instance matches the expected instance byte-for-byte.
        - The properties of the new instance are identical to the expected instance.

        Mocks & Fixtures
        ---------------------
        - mock_source_data_factory: A fixture to return a custom mocked SourceData instance
        - `stub_romssimulation`: A fixture providing a pre-configured `ROMSSimulation` instance.
        - mock_source_data_factory: A fixture to return a custom mocked SourceData instance
        """
        sim = stub_romssimulation
        sim_dict = stub_romssimulation_dict

        with patch_romssimulation_init_sourcedata():
            sim2 = ROMSSimulation.from_dict(
                sim_dict,
                directory=sim.directory,
                start_date=sim.start_date,
                end_date=sim.end_date,
            )
            assert sim2.to_dict() == sim_dict
            assert pickle.dumps(sim2) == pickle.dumps(sim), (
                "Instances are not identical"
            )

    def test_from_dict_with_single_forcing_entries(
        self,
        stub_romssimulation_dict_no_forcing_lists,
        patch_romssimulation_init_sourcedata,
        tmp_path,
    ):
        """Tests that `from_dict()` works with single surface and boundary forcing or
        forcing correction entries.

        This test ensures that when `surface_forcing` and `boundary_forcing` are provided
        as dictionaries (instead of lists), they are correctly converted into lists of
        `ROMSSurfaceForcing` and `ROMSBoundaryForcing` instances.

        Assertions
        ----------
        - The `boundary_forcing` attribute is a list.
        - The `surface_forcing` attribute is a list.
        - The `forcing_corrections` attribute is a list
        - The `carbonate_sensitivity` attribute is a list
        - Each item in `boundary_forcing` is an instance of `ROMSBoundaryForcing`.
        - Each item in `surface_forcing` is an instance of `ROMSSurfaceForcing`.
        - Each item in `forcing_corrections` is an instance of `ROMSForcingCorrections`.
        - Each item in `carbonate_sensitivity` is an instance of `ROMSCarbonateSensitivity`.
        - The properties of the reconstructed instances match the input data.

        Mocks & Fixtures
        ----------------
        - mock_source_data_factory: A fixture to return a custom mocked SourceData instance
        - `tmp_path`: A pytest fixture providing a temporary directory for testing.
        """
        sim_dict = stub_romssimulation_dict_no_forcing_lists
        with patch_romssimulation_init_sourcedata():
            sim = ROMSSimulation.from_dict(
                sim_dict,
                directory=tmp_path,
                start_date="2024-01-01",
                end_date="2024-01-02",
            )

        assert isinstance(sim.boundary_forcing, list)
        assert [isinstance(x, ROMSBoundaryForcing) for x in sim.boundary_forcing]
        assert sim.boundary_forcing[0].source.location == "http://my.files/boundary.nc"
        assert sim.boundary_forcing[0].source.file_hash == "456"

        assert isinstance(sim.surface_forcing, list)
        assert [isinstance(x, ROMSSurfaceForcing) for x in sim.surface_forcing]
        assert sim.surface_forcing[0].source.location == "http://my.files/surface.nc"
        assert sim.surface_forcing[0].source.file_hash == "567"

        assert isinstance(sim.forcing_corrections, list)
        assert [isinstance(x, ROMSForcingCorrections) for x in sim.forcing_corrections]
        assert (
            sim.forcing_corrections[0].source.location == "http://my.files/sw_corr.nc"
        )
        assert sim.forcing_corrections[0].source.file_hash == "890"

        assert isinstance(sim.carbonate_sensitivity, list)
        assert all(
            isinstance(x, ROMSCarbonateSensitivity) for x in sim.carbonate_sensitivity
        )
        assert (
            sim.carbonate_sensitivity[0].source.location == "http://my.files/cdrgas.nc"
        )
        assert sim.carbonate_sensitivity[0].source.file_hash == "321"

    def test_dict_roundtrip(
        self, stub_romssimulation, patch_romssimulation_init_sourcedata
    ):
        """Tests that `to_dict()` and `from_dict()` produce consistent results.

        This test ensures that converting a `ROMSSimulation` instance to a dictionary
        and then reconstructing it using `from_dict()` results in an equivalent object.

        Assertions
        ----------
        - The dictionary produced by `to_dict()` matches the dictionary of the
          reconstructed instance from `from_dict()`, ensuring data integrity.

        Mocks & Fixtures
        ----------------
        - `stub_romssimulation`: A fixture providing a pre-configured `ROMSSimulation` instance.
        - mock_source_data_factory: A fixture to return a custom mocked SourceData instance
        """
        sim = stub_romssimulation
        sim_to_dict = sim.to_dict()
        with patch_romssimulation_init_sourcedata():
            sim_from_dict = sim.from_dict(
                simulation_dict=sim_to_dict,
                directory=sim.directory,
                start_date=sim.start_date,
                end_date=sim.end_date,
            )
        assert sim_from_dict.to_dict() == sim_to_dict
        assert pickle.dumps(sim_from_dict) == pickle.dumps(sim), (
            "Instances are not identical"
        )

        assert sim_from_dict.to_dict() == sim_to_dict

    @pytest.mark.usefixtures("offline_remote_files")
    def test_from_blueprint_valid_file(self, blueprint_path: Path) -> None:
        """Tests that `from_blueprint()` correctly loads a `ROMSSimulation` from a valid
        YAML file.

        This test mocks the output of yaml.safe_load to return the expected dictionary
        and then verifies that this output is properly processed.

         Assertions
         ----------
         - The returned object is an instance of `ROMSSimulation`.
         - `open()` is called exactly once with the expected file path in read mode.

        """
        sim = ROMSSimulation.from_blueprint(
            blueprint=str(blueprint_path),
        )

        # Assertions
        assert isinstance(sim, ROMSSimulation)

    @pytest.mark.usefixtures("offline_remote_files")
    def test_from_blueprint_anchors_relative_locations(
        self,
        blueprint_path: Path,
        tmp_path: Path,
        monkeypatch: pytest.MonkeyPatch,
    ) -> None:
        """Tests that a relative `location` resolves against the blueprint file's
        directory, not the working directory.
        """
        grid_url = (
            "https://github.com/CWorthy-ocean/cstar_blueprint_roms_marbl_example/"
            "raw/refs/heads/main/wales-toy-domain/input_datasets_netcdf/roms_grd.nc"
        )
        data_dir = tmp_path / "relative_data"
        data_dir.mkdir()
        xr.Dataset({"h": ("xi_rho", [1.0])}).to_netcdf(data_dir / "roms_grd.nc")
        bp_dir = tmp_path / "blueprints"
        bp_dir.mkdir()
        relative_bp = bp_dir / "bp.yaml"
        relative_bp.write_text(
            blueprint_path.read_text().replace(grid_url, "../relative_data/roms_grd.nc")
        )
        elsewhere = tmp_path / "elsewhere"
        elsewhere.mkdir()
        monkeypatch.chdir(elsewhere)

        sim = ROMSSimulation.from_blueprint(blueprint=str(relative_bp))

        assert sim.model_grid is not None
        assert sim.model_grid.source.location == str(data_dir / "roms_grd.nc")


class TestProcessingAndExecution:
    """Tests processing steps and execution methods of `ROMSSimulation`.

    This test class covers functionality related to modifying runtime code,
    preparing input datasets, executing the simulation, and handling post-run
    processes.
    """

    @mock.patch.object(ROMSInputDataset, "get")
    @mock.patch.object(AdditionalCode, "get")
    @mock.patch.object(ExternalCodeBase, "setup")
    def test_setup(
        self,
        mock_externalcodebase_setup,
        mock_additionalcode_get,
        mock_inputdataset_get,
        stub_romssimulation,
    ):
        """Tests that `setup` correctly fetches and organizes simulation components."""
        sim = stub_romssimulation

        sim.setup()

        assert mock_externalcodebase_setup.call_count == 2
        assert mock_additionalcode_get.call_count == 2
        assert mock_inputdataset_get.call_count == 10

    @pytest.mark.parametrize("clobber", [False, True])
    @mock.patch.object(ROMSInputDataset, "get")
    @mock.patch.object(AdditionalCode, "get")
    @mock.patch.object(ExternalCodeBase, "setup")
    def test_setup_clears_working_directory_only_when_clobbering(
        self,
        mock_externalcodebase_setup: mock.Mock,
        mock_additionalcode_get: mock.Mock,
        mock_inputdataset_get: mock.Mock,
        stub_romssimulation: ROMSSimulation,
        clobber: bool,
    ) -> None:
        """Tests that `setup` empties the working directory only when asked to.

        Parameters
        ----------
        clobber : bool
            The value passed to `setup`.
        """
        sim = stub_romssimulation

        with mock.patch.object(sim.fs_manager, "clear") as mock_clear:
            sim.setup(clobber=clobber)

        assert mock_clear.call_count == int(clobber)

    @mock.patch.object(ExternalCodeBase, "setup")
    def test_setup_refuses_missing_pio_dependencies_before_clobbering(
        self,
        mock_externalcodebase_setup: mock.Mock,
        stub_romssimulation: ROMSSimulation,
        pioexternalcodebase,
    ) -> None:
        """Tests that a PIO simulation without PNETCDFHOME is refused before the
        working directory is cleared or any codebase is set up.
        """
        sim = stub_romssimulation
        sim.use_pio = True
        sim.pio_codebase = pioexternalcodebase

        with (
            mock.patch.object(sim.fs_manager, "clear") as mock_clear,
            mock.patch.object(
                PIOExternalCodeBase,
                "_get_dependency_root",
                side_effect=lambda var: None if var == "PNETCDFHOME" else "/netcdf",
            ),
            pytest.raises(OSError, match="PNETCDFHOME"),
        ):
            sim.setup(clobber=True)

        mock_clear.assert_not_called()
        mock_externalcodebase_setup.assert_not_called()

    @mock.patch.object(ROMSInputDataset, "get")
    @mock.patch.object(AdditionalCode, "get")
    @mock.patch.object(ExternalCodeBase, "setup")
    def test_setup_into_populated_directory_requires_clobber(
        self,
        mock_externalcodebase_setup: mock.Mock,
        mock_additionalcode_get: mock.Mock,
        mock_inputdataset_get: mock.Mock,
        stub_romssimulation: ROMSSimulation,
    ) -> None:
        """Tests that `setup` refuses an already-staged directory and names
        `--clobber` as the way to continue, and that clobbering then succeeds.
        """
        sim = stub_romssimulation
        sim.setup()

        with pytest.raises(CstarExpectationFailed, match="Re-run with --clobber"):
            sim.setup()

        sim.setup(clobber=True)

    @mock.patch.object(ROMSInputDataset, "get")
    @mock.patch.object(AdditionalCode, "get")
    @mock.patch.object(ExternalCodeBase, "setup")
    def test_setup_clobber_deletes_earlier_output(
        self,
        mock_externalcodebase_setup: mock.Mock,
        mock_additionalcode_get: mock.Mock,
        mock_inputdataset_get: mock.Mock,
        stub_romssimulation: ROMSSimulation,
    ) -> None:
        """`setup(clobber=True)` deletes the output an earlier attempt left."""
        sim = stub_romssimulation
        sim.setup()
        stale = sim.fs_manager.output_dir / "output_his.20120101000000.nc"
        stale.parent.mkdir(parents=True, exist_ok=True)
        stale.touch()

        sim.setup(clobber=True)

        assert not stale.exists()

    @mock.patch.object(ROMSSimulation, "build")
    @mock.patch.object(ROMSInputDataset, "get")
    @mock.patch.object(AdditionalCode, "get")
    @mock.patch.object(ExternalCodeBase, "setup")
    def test_setup_rejects_missing_carbonate_sensitivities(
        self,
        mock_externalcodebase_setup,
        mock_additionalcode_get,
        mock_inputdataset_get,
        mock_build,
        stub_romssimulation,
    ):
        """`setup` fails once everything is staged if a CDR-LiTE build reads its
        carbonate sensitivities from forcing files but has none -- so the run
        stops before `build` would compile ROMS.
        """
        sim = stub_romssimulation
        sim.carbonate_sensitivity = []
        nml = RomsNamelistV0_9_0.read(EXAMPLE_NAMELIST_V0_9_0)
        nml.cdr_lite_settings.cdr_online_carbonate_sensitivity = False

        with (
            mock.patch.object(
                ROMSSimulation,
                "_active_cppdefs_for_precheck",
                return_value={"cdr_lite": True},
            ),
            mock.patch.object(
                ROMSSimulation,
                "_read_raw_namelist",
                return_value=(nml, RomsNamelistV0_9_0, "0.9.0"),
            ),
            pytest.raises(ValueError, match="carbonate-sensitivity-from"),
        ):
            sim.setup()

        # all inputs were staged first (the check needs them), and nothing built
        assert mock_additionalcode_get.call_count == 2
        assert mock_inputdataset_get.call_count == 9
        mock_build.assert_not_called()

    @pytest.mark.parametrize(
        "codebase_status, marbl_status, expected",
        [
            (True, True, True),  # T Both correctly configured → should return True
            (True, False, False),  # F Codebase not configured
            (False, True, False),  # F MARBL codebase not configured
            (False, False, False),  # F Both not configured
        ],
    )
    @mock.patch.object(
        AdditionalCode,
        "exists_locally",
        new_callable=mock.PropertyMock,
        return_value=True,
    )
    def test_is_setup_external_codebases(
        self,
        mock_exists_locally,
        codebase_status,
        marbl_status,
        expected,
        stub_romssimulation,
    ):
        """Tests that `is_setup` correctly checks external codebase configuration.

        This test verifies that `is_setup` correctly evaluates the setup status based
        on the configuration of the ROMS and MARBL external codebases. It parametrizes
        the configuration status of each codebase and verifies different combinations.
        """
        sim = stub_romssimulation

        with (
            mock.patch.object(
                ROMSExternalCodeBase, "is_configured", new_callable=mock.PropertyMock
            ) as mock_codebase_status,
            mock.patch.object(
                MARBLExternalCodeBase, "is_configured", new_callable=mock.PropertyMock
            ) as mock_marbl_status,
            mock.patch.object(
                type(sim),
                "input_datasets",
                new_callable=mock.PropertyMock,
                return_value=[],
            ),
        ):
            mock_codebase_status.return_value = codebase_status
            mock_marbl_status.return_value = marbl_status

            assert sim.is_setup == expected

    @pytest.mark.parametrize(
        "runtime_exists, compile_exists, expected",
        [
            (True, True, True),  # T Both exist → is_setup should be True
            (False, True, False),  # F Runtime code missing
            (True, False, False),  # F Compile-time code missing
            (False, False, False),  # F Both missing
        ],
    )
    @mock.patch.object(AdditionalCode, "exists_locally", new_callable=mock.PropertyMock)
    def test_is_setup_additional_code(
        self,
        mock_additionalcode_exists,
        runtime_exists,
        compile_exists,
        expected,
        stub_romssimulation,
    ):
        """Tests that `is_setup` correctly checks for the presence of runtime and
        compile-time code.

        This test ensures that `is_setup` evaluates the setup status correctly based on whether
        runtime and compile-time code components exist locally. It parametrizes the `exists_locally`
        property on different AdditionalCode instances and checks different combinations.
        """
        sim = stub_romssimulation

        mock_additionalcode_exists.side_effect = [runtime_exists, compile_exists]
        with (
            mock.patch.object(
                ROMSExternalCodeBase, "is_configured", new_callable=mock.PropertyMock
            ) as mock_codebase_status,
            mock.patch.object(
                MARBLExternalCodeBase, "is_configured", new_callable=mock.PropertyMock
            ) as mock_marbl_status,
            mock.patch.object(
                type(sim),
                "input_datasets",
                new_callable=mock.PropertyMock,
                return_value=[],
            ),
        ):
            mock_codebase_status.return_value = True
            mock_marbl_status.return_value = True
            assert sim.is_setup == expected

        # 1 call if one False, 2 if both True, but never 0 or 3+
        assert mock_additionalcode_exists.call_count in [1, 2]

    @pytest.mark.parametrize(
        "dataset_exists, dataset_start, dataset_end, sim_start, sim_end, expected",
        [
            (True, None, None, None, None, True),
            (False, None, None, None, None, False),
            (False, datetime(2025, 1, 1), datetime(2025, 12, 31), None, None, False),
            (
                False,
                datetime(2025, 1, 1),
                datetime(2025, 12, 31),
                datetime(2025, 6, 1),
                datetime(2025, 6, 30),
                False,
            ),
            (
                False,
                datetime(2025, 1, 1),
                datetime(2025, 3, 31),
                datetime(2025, 6, 1),
                datetime(2025, 6, 30),
                False,
            ),
            (
                False,
                datetime(2025, 8, 1),
                datetime(2025, 9, 30),
                datetime(2025, 6, 1),
                datetime(2025, 6, 30),
                True,
            ),
        ],
    )
    @mock.patch.object(
        AdditionalCode,
        "exists_locally",
        new_callable=mock.PropertyMock,
        return_value=True,
    )
    def test_is_setup_input_datasets(
        self,
        mock_additionalcode_exists,
        dataset_exists,
        dataset_start,
        dataset_end,
        sim_start,
        sim_end,
        expected,
        stub_romssimulation,
    ):
        """Test the `is_setup` property of `ROMSSimulation` with different
        configurations of input datasets, mocking any ExternalCodeBase and
        AdditionalCode instances as correctly setup.

        This test verifies whether a ROMS simulation is considered "set up" based on
        the presence of required input datasets and their date ranges.

        Parameters
        ----------
        dataset_exists : bool
            Whether the dataset is found locally.
        dataset_start : datetime or None
            The start date of the dataset, if defined.
        dataset_end : datetime or None
            The end date of the dataset, if defined.
        sim_start : datetime or None
            The start date of the simulation, if defined.
        sim_end : datetime or None
            The end date of the simulation, if defined.
        expected : bool
            The expected result of `sim.is_setup`.
        stub_romssimulation : fixture
            A fixture providing a pre-configured `ROMSSimulation` instance.

        Test Cases
        ----------
        |Case|dataset_exists|dataset_start|dataset_end|sim_start |sim_end   |Expected|
        |----|--------------|-------------|-----------|----------|----------|--------|
        | 1  |True          |None         |None       |None      |None      |False   |
        | 2  |False         |None         |None       |None      |None      |False   |
        | 3  |False         |2025-01-01   |2025-12-31 |None      |None      |False   |
        | 4  |False         |2025-01-01   |2025-12-31 |2025-06-01|2025-06-30|False   |
        | 5  |False         |2025-01-01   |2025-03-31 |2025-06-01|2025-06-30|False   |
        | 6  |False         |2025-08-01   |2025-09-30 |2025-06-01|2025-06-30|True    |
        """
        sim = stub_romssimulation

        # Create a mock dataset
        with (
            mock.patch.object(
                ROMSExternalCodeBase, "is_configured", new_callable=mock.PropertyMock
            ),
            mock.patch.object(
                MARBLExternalCodeBase, "is_configured", new_callable=mock.PropertyMock
            ),
            mock.patch("cstar.roms.input_dataset.ROMSInputDataset") as MockDataset,
        ):
            mock_dataset = MockDataset()
            mock_dataset.exists_locally = dataset_exists
            mock_dataset.start_date = dataset_start
            mock_dataset.end_date = dataset_end

            # Patch input_datasets list
            with mock.patch.object(
                ROMSSimulation,
                "input_datasets",
                new_callable=mock.PropertyMock,
                return_value=[mock_dataset],
            ):
                sim.start_date = sim_start
                sim.end_date = sim_end
                assert sim.is_setup == expected

    @mock.patch("cstar.roms.simulation.rpath_link_flags", return_value=None)
    @mock.patch("cstar.roms.simulation.verify_roms_linkage")
    @mock.patch("cstar.roms.simulation.assert_single_toolchain_stack")
    @mock.patch("cstar.roms.simulation.explicit_mpi_wrapper", return_value=None)
    @mock.patch("cstar.roms.simulation._get_sha256_hash", return_value="dummy_hash")
    @mock.patch("subprocess.run")
    def test_build(
        self,
        mock_subprocess,
        mock_get_hash,
        mock_explicit_mpi_wrapper,
        mock_assert_toolchain,
        mock_verify_linkage,
        mock_rpath_flags,
        stub_romssimulation: ROMSSimulation,
        stageddatacollection_remote_files,
    ):
        """Tests that `build` correctly compiles the ROMS executable.

        This test ensures that the `build` method performs the following steps:
        - Cleans the build directory if necessary.
        - Calls `make compile_clean` and `make` to compile the executable.
        - Stores the executable path and hash after a successful build.
        """
        sim = stub_romssimulation
        build_dir = sim.fs_manager.compile_time_code_dir
        (build_dir / "Compile").mkdir(exist_ok=True, parents=True)

        assert sim.compile_time_code
        sim.compile_time_code._working_copy = stageddatacollection_remote_files(
            paths=[build_dir / f.basename for f in sim.compile_time_code.source]
        )
        mock_subprocess.return_value = mock.MagicMock(returncode=0, stderr="")
        mock_get_hash.return_value = "mockhash123"

        with tempfile.TemporaryDirectory() as tmpdir:
            sim.codebase = mock.MagicMock()
            sim.codebase.working_copy = mock.MagicMock()
            sim.codebase.working_copy.path = Path(tmpdir)
            sim.codebase.source.checkout_target = "v0.12.0"
            sim.codebase.working_copy.checkout_hash = "abc123"
            (Path(tmpdir) / "Work").mkdir(exist_ok=True, parents=True)
            (Path(tmpdir) / "Work" / "Makefile").touch()
            sim.build()

        assert mock_subprocess.call_count == 2
        mock_subprocess.assert_any_call(
            "make compile_clean",
            cwd=build_dir,
            shell=True,
            capture_output=True,
            text=True,
        )
        cstar_sysmgr = get_sysmgr()
        mock_subprocess.assert_any_call(
            f"make COMPILER={cstar_sysmgr.environment.compiler}",
            cwd=build_dir,
            shell=True,
            capture_output=True,
            text=True,
        )
        mock_assert_toolchain.assert_called_once_with(None)
        mock_verify_linkage.assert_called_once_with(build_dir / "roms")

        assert sim.exe_path == build_dir / "roms"
        assert sim._exe_hash == "mockhash123"

    @pytest.mark.parametrize(
        ("value", "expected_clause"),
        [(FLAG_ON, "BUILD_MODE=debug "), (FLAG_OFF, ""), (None, "")],
    )
    @mock.patch("cstar.roms.simulation.rpath_link_flags", return_value=None)
    @mock.patch("cstar.roms.simulation.verify_roms_linkage")
    @mock.patch("cstar.roms.simulation.assert_single_toolchain_stack")
    @mock.patch("cstar.roms.simulation.explicit_mpi_wrapper", return_value=None)
    @mock.patch("cstar.roms.simulation._get_sha256_hash", return_value="dummy_hash")
    @mock.patch("subprocess.run")
    def test_build_debug_mode_setting(
        self,
        mock_subprocess,
        mock_get_hash,
        mock_explicit_mpi_wrapper,
        mock_assert_toolchain,
        mock_verify_linkage,
        mock_rpath_flags,
        value: str | None,
        expected_clause: str,
        stub_romssimulation: ROMSSimulation,
        stageddatacollection_remote_files,
        monkeypatch: pytest.MonkeyPatch,
    ):
        """Tests that `CSTAR_DEBUG_BUILD_MODE=1` adds `BUILD_MODE=debug` to the
        `make` command, and that it is the only thing that does: developer mode,
        exported throughout, no longer enables it.
        """
        monkeypatch.setenv(ENV_FF_DEVELOPER_MODE, FLAG_ON)
        if value is None:
            monkeypatch.delenv(ENV_CSTAR_DEBUG_BUILD_MODE, raising=False)
        else:
            monkeypatch.setenv(ENV_CSTAR_DEBUG_BUILD_MODE, value)
        sim = stub_romssimulation
        build_dir = sim.fs_manager.compile_time_code_dir
        (build_dir / "Compile").mkdir(exist_ok=True, parents=True)

        assert sim.compile_time_code
        sim.compile_time_code._working_copy = stageddatacollection_remote_files(
            paths=[build_dir / f.basename for f in sim.compile_time_code.source]
        )
        mock_subprocess.return_value = mock.MagicMock(returncode=0, stderr="")

        with tempfile.TemporaryDirectory() as tmpdir:
            sim.codebase = mock.MagicMock()
            sim.codebase.working_copy = mock.MagicMock()
            sim.codebase.working_copy.path = Path(tmpdir)
            sim.codebase.source.checkout_target = "v0.12.0"
            sim.codebase.working_copy.checkout_hash = "abc123"
            (Path(tmpdir) / "Work").mkdir(exist_ok=True, parents=True)
            (Path(tmpdir) / "Work" / "Makefile").touch()
            sim.build()

        compiler = get_sysmgr().environment.compiler
        mock_subprocess.assert_any_call(
            f"make {expected_clause}COMPILER={compiler}",
            cwd=build_dir,
            shell=True,
            capture_output=True,
            text=True,
        )

    @mock.patch("cstar.roms.simulation.rpath_link_flags", return_value=None)
    @mock.patch("cstar.roms.simulation.verify_roms_linkage")
    @mock.patch("cstar.roms.simulation.assert_single_toolchain_stack")
    @mock.patch("cstar.roms.simulation.explicit_mpi_wrapper", return_value=None)
    @mock.patch("cstar.roms.simulation._get_sha256_hash", return_value="dummy_hash")
    @mock.patch("subprocess.run")
    @mock.patch.object(ROMSSimulation, "_validate_cppdef_flag")
    def test_build_validates_parallel_io_mpi_masking_and_cdr_forcing_cppdefs(
        self,
        mock_validate_cppdef_flag,
        mock_subprocess,
        mock_get_hash,
        mock_explicit_mpi_wrapper,
        mock_assert_toolchain,
        mock_verify_linkage,
        mock_rpath_flags,
        stub_romssimulation: ROMSSimulation,
        stageddatacollection_remote_files,
    ):
        """Test that `build` checks the `PARALLEL_IO` cppdef against `use_pio`,
        the `MPI_MASKING` cppdef against `auto_tiling`, and the `CDR_FORCING`
        cppdef against the presence of CDR forcing.
        """
        sim = stub_romssimulation
        build_dir = sim.fs_manager.compile_time_code_dir
        (build_dir / "Compile").mkdir(exist_ok=True, parents=True)

        assert sim.compile_time_code
        sim.compile_time_code._working_copy = stageddatacollection_remote_files(
            paths=[build_dir / f.basename for f in sim.compile_time_code.source]
        )
        mock_subprocess.return_value = mock.MagicMock(returncode=0, stderr="")
        mock_get_hash.return_value = "mockhash123"

        with tempfile.TemporaryDirectory() as tmpdir:
            sim.codebase = mock.MagicMock()
            sim.codebase.working_copy = mock.MagicMock()
            sim.codebase.working_copy.path = Path(tmpdir)
            sim.codebase.source.checkout_target = "v0.12.0"
            sim.codebase.working_copy.checkout_hash = "abc123"
            (Path(tmpdir) / "Work").mkdir(exist_ok=True, parents=True)
            (Path(tmpdir) / "Work" / "Makefile").touch()
            sim.build()

        assert mock_validate_cppdef_flag.call_count == 3
        defines = [
            call.kwargs["define"] for call in mock_validate_cppdef_flag.call_args_list
        ]
        enabled = [
            call.kwargs["enabled"] for call in mock_validate_cppdef_flag.call_args_list
        ]
        assert defines == ["PARALLEL_IO", "MPI_MASKING", "CDR_FORCING"]
        assert enabled == [
            sim.use_pio,
            sim.auto_tiling,
            sim.cdr_forcing is not None,
        ]

    @mock.patch("cstar.roms.simulation.rpath_link_flags", return_value=None)
    @mock.patch("cstar.roms.simulation.verify_roms_linkage")
    @mock.patch("cstar.roms.simulation.assert_single_toolchain_stack")
    @mock.patch("cstar.roms.simulation._get_sha256_hash", return_value="dummy_hash")
    @mock.patch("subprocess.run")
    def test_build_uses_explicit_mpi_wrapper(
        self,
        mock_subprocess,
        mock_get_hash,
        mock_assert_toolchain,
        mock_verify_linkage,
        mock_rpath_flags,
        stub_romssimulation: ROMSSimulation,
        stageddatacollection_remote_files,
        tmp_path: Path,
    ):
        """Tests that `build` includes an `MPI_WRAPPER=` clause in the `make`
        command when `explicit_mpi_wrapper` resolves a wrapper path.
        """
        sim = stub_romssimulation
        build_dir = sim.fs_manager.compile_time_code_dir
        (build_dir / "Compile").mkdir(exist_ok=True, parents=True)

        assert sim.compile_time_code
        sim.compile_time_code._working_copy = stageddatacollection_remote_files(
            paths=[build_dir / f.basename for f in sim.compile_time_code.source]
        )
        mock_subprocess.return_value = mock.MagicMock(returncode=0, stderr="")
        mock_get_hash.return_value = "mockhash123"

        wrapper_path = str(tmp_path / "bin" / "mpifort")

        with (
            mock.patch(
                "cstar.roms.simulation.explicit_mpi_wrapper",
                return_value=wrapper_path,
            ),
            tempfile.TemporaryDirectory() as tmpdir,
        ):
            sim.codebase = mock.MagicMock()
            sim.codebase.working_copy = mock.MagicMock()
            sim.codebase.working_copy.path = Path(tmpdir)
            sim.codebase.source.checkout_target = "v0.12.0"
            sim.codebase.working_copy.checkout_hash = "abc123"
            (Path(tmpdir) / "Work").mkdir(exist_ok=True, parents=True)
            (Path(tmpdir) / "Work" / "Makefile").touch()
            sim.build()

        cstar_sysmgr = get_sysmgr()
        mock_subprocess.assert_any_call(
            f"make MPI_WRAPPER={wrapper_path} COMPILER={cstar_sysmgr.environment.compiler}",
            cwd=build_dir,
            shell=True,
            capture_output=True,
            text=True,
        )
        mock_assert_toolchain.assert_called_once_with(wrapper_path)

    @mock.patch("cstar.roms.simulation.rpath_link_flags")
    @mock.patch("cstar.roms.simulation.verify_roms_linkage")
    @mock.patch("cstar.roms.simulation.assert_single_toolchain_stack")
    @mock.patch("cstar.roms.simulation.explicit_mpi_wrapper", return_value=None)
    @mock.patch("cstar.roms.simulation._get_sha256_hash", return_value="dummy_hash")
    @mock.patch("subprocess.run")
    def test_build_uses_rpath_link_flags(
        self,
        mock_subprocess,
        mock_get_hash,
        mock_explicit_mpi_wrapper,
        mock_assert_toolchain,
        mock_verify_linkage,
        mock_rpath_flags,
        stub_romssimulation: ROMSSimulation,
        stageddatacollection_remote_files,
    ):
        """Tests that `build` includes a `USER_LDFLAGS=` clause in the `make`
        command when `rpath_link_flags` returns link flags.
        """
        sim = stub_romssimulation
        build_dir = sim.fs_manager.compile_time_code_dir
        (build_dir / "Compile").mkdir(exist_ok=True, parents=True)

        assert sim.compile_time_code
        sim.compile_time_code._working_copy = stageddatacollection_remote_files(
            paths=[build_dir / f.basename for f in sim.compile_time_code.source]
        )
        mock_subprocess.return_value = mock.MagicMock(returncode=0, stderr="")
        mock_get_hash.return_value = "mockhash123"

        rpath_flags = "-Wl,-rpath,/apps/netcdff/lib -Wl,-rpath,/apps/netcdf/lib"
        mock_rpath_flags.return_value = rpath_flags

        with tempfile.TemporaryDirectory() as tmpdir:
            sim.codebase = mock.MagicMock()
            sim.codebase.working_copy = mock.MagicMock()
            sim.codebase.working_copy.path = Path(tmpdir)
            sim.codebase.source.checkout_target = "v0.12.0"
            sim.codebase.working_copy.checkout_hash = "abc123"
            (Path(tmpdir) / "Work").mkdir(exist_ok=True, parents=True)
            (Path(tmpdir) / "Work" / "Makefile").touch()
            sim.build()

        cstar_sysmgr = get_sysmgr()
        mock_subprocess.assert_any_call(
            f"make USER_LDFLAGS='{rpath_flags}' "
            f"COMPILER={cstar_sysmgr.environment.compiler}",
            cwd=build_dir,
            shell=True,
            capture_output=True,
            text=True,
        )

    def test_build_no_rebuild(
        self, build_rig: _BuildRig, caplog: pytest.LogCaptureFixture
    ):
        """Tests that `build` does not recompile if the executable exists and its
        build record holds this simulation's build key and the executable's hash.

        The executable, hash and namelist schema are then adopted from the record.
        """
        sim = build_rig.sim
        exe = build_rig.build_dir / "roms"
        exe.write_text("binary")
        record = {
            "namelist_schema": RomsNamelistV0_12_0.__name__,
            **build_provenance(sim.build_key(), _real_sha256(exe)),
        }
        build_rig.record_path.write_text(json.dumps(record))
        fresh = build_rig.fresh()
        caplog.set_level(logging.INFO, logger=fresh.log.name)

        fresh.build(rebuild=False)

        build_rig.run.assert_not_called()
        assert (
            f"ROMS has already been built at {exe} with the same "
            "code and build settings (its build record matches). "
            "If you would like to recompile, call "
            "ROMSSimulation.build(rebuild = True)"
        ) in caplog.text
        assert fresh.exe_path == exe
        assert fresh._exe_hash == _real_sha256(exe)
        assert fresh._namelist_schema is RomsNamelistV0_12_0
        build_rig.verify_linkage.assert_called_once_with(exe)

    @mock.patch("cstar.roms.simulation._get_sha256_hash", return_value="dummy_hash")
    @mock.patch("subprocess.run")
    def test_build_raises_if_make_clean_error(
        self,
        mock_subprocess,
        mock_get_hash,
        stub_romssimulation: ROMSSimulation,
        stageddatacollection_remote_files,
    ):
        """Tests that `build` raises an error if `make compile_clean` fails.

        This test ensures that if `make compile_clean` returns a nonzero exit code,
        a `RuntimeError` is raised with the appropriate error message.
        """
        sim = stub_romssimulation
        build_dir = sim.fs_manager.compile_time_code_dir
        (build_dir / "Compile").mkdir(exist_ok=True, parents=True)
        assert sim.compile_time_code
        sim.compile_time_code._working_copy = stageddatacollection_remote_files(
            paths=[build_dir / f.basename for f in sim.compile_time_code.source]
        )

        mock_subprocess.return_value = mock.MagicMock(returncode=1, stderr="")
        mock_get_hash.return_value = "mockhash123"

        with tempfile.TemporaryDirectory() as tmpdir:
            sim.codebase = mock.MagicMock()
            sim.codebase.working_copy = mock.MagicMock()
            sim.codebase.working_copy.path = Path(tmpdir)
            sim.codebase.source.checkout_target = "v0.12.0"
            sim.codebase.working_copy.checkout_hash = "abc123"
            (Path(tmpdir) / "Work").mkdir(exist_ok=True, parents=True)
            (Path(tmpdir) / "Work" / "Makefile").touch()
            with pytest.raises(
                RuntimeError, match="Error when cleaning existing ROMS compilation."
            ):
                sim.build()
        assert mock_subprocess.call_count == 1
        mock_subprocess.assert_any_call(
            "make compile_clean",
            cwd=build_dir,
            shell=True,
            capture_output=True,
            text=True,
        )

    @mock.patch("cstar.roms.simulation.rpath_link_flags", return_value=None)
    @mock.patch("cstar.roms.simulation.assert_single_toolchain_stack")
    @mock.patch("cstar.roms.simulation.explicit_mpi_wrapper", return_value=None)
    @mock.patch("cstar.roms.simulation._get_sha256_hash", return_value="dummy_hash")
    @mock.patch("subprocess.run")
    def test_build_raises_if_make_error(
        self,
        mock_subprocess,
        mock_get_hash,
        mock_explicit_mpi_wrapper,
        mock_assert_toolchain,
        mock_rpath_flags,
        stub_romssimulation,
        stageddatacollection_remote_files,
    ):
        """Tests that `build` raises an error if `make` fails during compilation.

        This test ensures that if `make` returns a nonzero exit code during the ROMS
        compilation process, a `RuntimeError` is raised with the appropriate error message.
        """
        sim = stub_romssimulation
        build_dir = sim.directory / "ROMS/compile_time_code"
        build_dir.mkdir(exist_ok=True, parents=True)

        sim.compile_time_code._working_copy = stageddatacollection_remote_files(
            paths=[build_dir / f.basename for f in sim.compile_time_code.source]
        )

        mock_subprocess.return_value = mock.MagicMock(returncode=1, stderr="")
        mock_get_hash.return_value = "mockhash123"

        with tempfile.TemporaryDirectory() as tmpdir:
            sim.codebase = mock.MagicMock()
            sim.codebase.working_copy = mock.MagicMock()
            sim.codebase.working_copy.path = Path(tmpdir)
            sim.codebase.source.checkout_target = "v0.12.0"
            sim.codebase.working_copy.checkout_hash = "abc123"
            (Path(tmpdir) / "Work").mkdir(exist_ok=True, parents=True)
            (Path(tmpdir) / "Work" / "Makefile").touch()
            with pytest.raises(RuntimeError, match="Error when compiling ROMS"):
                sim.build()

        assert mock_subprocess.call_count == 1
        cstar_sysmgr = get_sysmgr()
        mock_subprocess.assert_any_call(
            f"make COMPILER={cstar_sysmgr.environment.compiler}",
            cwd=build_dir,
            shell=True,
            capture_output=True,
            text=True,
        )

    def test_build_raises_if_no_build_dir(self, stub_romssimulation):
        """Tests that `build` raises an error if no build directory is set.

        This test verifies that calling `build` without a valid `compile_time_code.working_path`
        results in a `ValueError`, as the build process requires a designated directory.

        Mocks & Fixtures
        ----------------
        - `stub_romssimulation` : Provides a pre-configured `ROMSSimulation` instance.

        Assertions
        ----------
        - Ensures that calling `build` without a build directory raises a `ValueError`.
        """
        sim = stub_romssimulation
        with pytest.raises(ValueError, match="Unable to compile ROMSSimulation"):
            sim.build()

    @mock.patch.object(ROMSSimulation, "_validate_reference_dates")
    @mock.patch.object(ROMSInputDataset, "partition")  # Mock partition method
    def test_pre_run(
        self, mock_partition, mock_validate_reference_dates, stub_romssimulation
    ):
        """Tests that `pre_run` partitions any locally available input datasets.

        This test verifies that `pre_run` correctly calls `partition()` on input datasets
        that exist locally, while skipping those that do not.

        `_validate_reference_dates` is mocked out: this test is only about
        partitioning, and the mock input datasets below have no real files to
        read a reference date from.
        """
        sim = stub_romssimulation

        # Mock some input datasets
        dataset_1 = mock.MagicMock(spec=ROMSInputDataset, exists_locally=True)
        dataset_2 = mock.MagicMock(
            spec=ROMSInputDataset, exists_locally=False
        )  # Should be ignored
        dataset_3 = mock.MagicMock(spec=ROMSInputDataset, exists_locally=True)
        with mock.patch.object(
            ROMSSimulation, "input_datasets", new_callable=mock.PropertyMock
        ) as mock_partitionable_datasets:
            mock_partitionable_datasets.return_value = [dataset_1, dataset_2, dataset_3]

            # Call the method
            sim.pre_run()

            # Assert that partition() was called only on datasets that exist locally
            dataset_1.partition.assert_called_once_with(
                np_xi=2, np_eta=3, overwrite_existing_files=False
            )
            dataset_2.partition.assert_not_called()  # Does not exist → shouldn't be partitioned
            dataset_3.partition.assert_called_once_with(
                np_xi=2, np_eta=3, overwrite_existing_files=False
            )

    def test_run_raises_if_no_runtime_code_working_copy(self, stub_romssimulation):
        """Confirm that ROMSSimulation.run() raises a FileNotFoundError if
        ROMSSimulation.runtime_code does not exist locally.
        """
        sim = stub_romssimulation
        sim.exe_path = Path("madeup.exe")
        with pytest.raises(
            FileNotFoundError,
            match="Local copy of ROMSSimulation.runtime_code does not exist.",
        ):
            sim.run()

    def test_run_raises_if_no_executable(self, stub_romssimulation):
        """Tests that `run` raises an error if no executable is found.

        This test ensures that calling `run` without a defined `exe_path` results in
        a `ValueError`, preventing execution when the ROMS executable is missing.

        Mocks & Fixtures
        ----------------
        - `stub_romssimulation` : Provides a pre-configured `ROMSSimulation` instance.

        Assertions
        ----------
        - Ensures `ValueError` is raised with the expected error message when `exe_path` is `None`.
        """
        sim = stub_romssimulation
        with pytest.raises(ValueError, match="unable to find ROMS executable"):
            sim.run()

    def test_run_raises_if_no_node_distribution(self, stub_romssimulation):
        """Tests that `run` raises an error if node distribution is not set.

        This test ensures that if `n_procs_tot` is `None`, calling `run` will
        raise a `ValueError`, preventing execution without a valid node distribution.
        """
        sim = stub_romssimulation
        sim.exe_path = sim.directory / "ROMS/compile_time_code/roms"
        with (
            mock.patch(
                "cstar.roms.simulation.ROMSDiscretization.n_procs_tot",
                new_callable=mock.PropertyMock,
                return_value=None,
            ),
            pytest.raises(ValueError, match="Unable to calculate node distribution"),
        ):
            sim.run()

    @mock.patch.object(
        ROMSSimulation, "roms_runtime_settings", new_callable=mock.PropertyMock
    )
    def test_run_local_execution(
        self,
        mock_runtime_settings,
        stub_romssimulation: ROMSSimulation,
        stageddatacollection_remote_files,
    ):
        """Tests that `run` correctly starts a local process when no scheduler is
        available.

        This test verifies that if a scheduler is not present, `run` initiates
        local execution using `LocalProcess`. The method should construct the appropriate
        command and set the execution handler correctly.
        """
        sim = stub_romssimulation

        # Mock no scheduler
        with (
            mock.patch("cstar.roms.simulation.LocalProcess") as mock_local_process,
            mock.patch(
                "cstar.system.manager.CStarSystemManager.scheduler",
                new_callable=mock.PropertyMock,
                return_value=None,
            ),
            mock.patch("pathlib.Path.rename", new_callable=mock.Mock),
        ):
            sim.exe_path = sim.fs_manager.compile_time_code_dir / "roms"
            mock_process_instance = mock.MagicMock()
            mock_local_process.return_value = mock_process_instance
            runtime_code_dir = sim.fs_manager.runtime_code_dir
            sim.runtime_code._working_copy = stageddatacollection_remote_files(
                paths=[runtime_code_dir / f.basename for f in sim.runtime_code.source],
                sources=sim.runtime_code.source,
            )

            execution_handler = sim.run()

            # Check LocalProcess was instantiated correctly
            cstar_sysmgr = get_sysmgr()
            mock_local_process.assert_called_once_with(
                commands=f"{cstar_sysmgr.environment.mpi_exec_prefix} -n {sim.discretization.n_procs_tot} ./roms cstar_generated_roms.nml",
                run_path=sim.fs_manager.run_dir,
                output_file=sim.fs_manager.logs_dir / "romstest.out",
            )

            # Ensure process was started
            mock_process_instance.start.assert_called_once()

            # Ensure execution handler was set correctly
            assert execution_handler == mock_process_instance

    @mock.patch.object(
        ROMSSimulation, "roms_runtime_settings", new_callable=mock.PropertyMock
    )
    def test_prepare_launch_links_an_executable_outside_the_run_absolutely(
        self,
        mock_runtime_settings,
        stub_romssimulation: ROMSSimulation,
        stageddatacollection_remote_files,
        tmp_path_factory: pytest.TempPathFactory,
    ):
        """An executable built outside the simulation's root is linked by absolute path."""
        sim = stub_romssimulation
        sim.exe_path = tmp_path_factory.mktemp("prebuilt") / "roms"
        sim.exe_path.write_text("binary")
        runtime_code_dir = sim.fs_manager.runtime_code_dir
        sim.runtime_code._working_copy = stageddatacollection_remote_files(
            paths=[runtime_code_dir / f.basename for f in sim.runtime_code.source],
            sources=sim.runtime_code.source,
        )

        with mock.patch("cstar.roms.simulation.LocalProcess"):
            sim.prepare_launch()

        symlink_path = sim.fs_manager.run_dir / "roms"
        assert symlink_path.readlink() == sim.exe_path.resolve()

    def test_prepare_launch_raises_if_no_executable(self, stub_romssimulation):
        """`prepare_launch` guards the same preconditions as `run`."""
        with pytest.raises(ValueError, match="unable to find ROMS executable"):
            stub_romssimulation.prepare_launch()

    @mock.patch.object(
        ROMSSimulation, "roms_runtime_settings", new_callable=mock.PropertyMock
    )
    def test_prepare_launch_prepares_without_launching(
        self,
        mock_runtime_settings,
        stub_romssimulation: ROMSSimulation,
        stageddatacollection_remote_files,
    ):
        """`prepare_launch` writes the namelist, links the executable and
        returns the launch command, but does not start a local process.
        """
        sim = stub_romssimulation

        with mock.patch("cstar.roms.simulation.LocalProcess") as mock_local_process:
            sim.exe_path = sim.fs_manager.compile_time_code_dir / "roms"
            sim.exe_path.parent.mkdir(parents=True, exist_ok=True)
            sim.exe_path.write_text("binary")
            runtime_code_dir = sim.fs_manager.runtime_code_dir
            sim.runtime_code._working_copy = stageddatacollection_remote_files(
                paths=[runtime_code_dir / f.basename for f in sim.runtime_code.source],
                sources=sim.runtime_code.source,
            )

            plan = sim.prepare_launch()

        run_dir = sim.fs_manager.run_dir
        namelist_path = run_dir / "cstar_generated_roms.nml"
        mock_runtime_settings.return_value.write.assert_called_once_with(namelist_path)

        symlink_path = run_dir / "roms"
        assert symlink_path.is_symlink()
        assert symlink_path.readlink() == Path("../input/compile_time_code/roms")
        assert symlink_path.resolve() == sim.exe_path.resolve()

        mpi_exec_prefix = get_sysmgr().environment.mpi_exec_prefix
        assert plan.command == (
            f"{mpi_exec_prefix} -n {sim.discretization.n_procs_tot} "
            "./roms cstar_generated_roms.nml"
        )
        assert plan.run_path == run_dir
        assert plan.runtime_settings_file == namelist_path
        assert plan.output_file == sim.fs_manager.logs_dir / "romstest.out"

        mock_local_process.assert_not_called()

    @pytest.mark.parametrize(
        ("use_pio", "expect_temp_output"),
        [
            pytest.param(False, True, id="non_pio_creates_temp_output"),
            pytest.param(True, False, id="pio_skips_temp_output"),
        ],
    )
    @mock.patch.object(
        ROMSSimulation, "roms_runtime_settings", new_callable=mock.PropertyMock
    )
    def test_run_creates_temp_output_dir_only_when_not_pio(
        self,
        mock_runtime_settings,
        use_pio,
        expect_temp_output,
        stub_romssimulation: ROMSSimulation,
        stageddatacollection_remote_files,
    ):
        """`run` creates `temp_output_dir` for a non-PIO simulation, where
        ROMS writes partitioned pieces there before `post_run` joins them
        into `output`; a PIO simulation writes whole files directly into
        `output` and never needs `temp_output`.
        """
        sim = stub_romssimulation
        sim.use_pio = use_pio

        with (
            mock.patch("cstar.roms.simulation.LocalProcess") as mock_local_process,
            mock.patch(
                "cstar.system.manager.CStarSystemManager.scheduler",
                new_callable=mock.PropertyMock,
                return_value=None,
            ),
            mock.patch("pathlib.Path.rename", new_callable=mock.Mock),
        ):
            sim.exe_path = sim.fs_manager.compile_time_code_dir / "roms"
            mock_local_process.return_value = mock.MagicMock()
            runtime_code_dir = sim.fs_manager.runtime_code_dir
            sim.runtime_code._working_copy = stageddatacollection_remote_files(
                paths=[runtime_code_dir / f.basename for f in sim.runtime_code.source],
                sources=sim.runtime_code.source,
            )

            sim.run()

        assert sim.fs_manager.temp_output_dir.exists() == expect_temp_output

    @mock.patch.object(
        ROMSSimulation, "roms_runtime_settings", new_callable=mock.PropertyMock
    )
    def test_run_rotates_previous_attempt_files(
        self,
        mock_runtime_settings,
        stub_romssimulation: ROMSSimulation,
        stageddatacollection_remote_files,
    ):
        """`run` rotates a previous attempt's namelist and ROMS stdout out of
        the way (`.1`, `.2`, ...) instead of silently overwriting them, and
        re-creates the exe symlink instead of raising `FileExistsError` when
        one is already there from a previous attempt.
        """
        sim = stub_romssimulation

        with (
            mock.patch("cstar.roms.simulation.LocalProcess") as mock_local_process,
            mock.patch(
                "cstar.system.manager.CStarSystemManager.scheduler",
                new_callable=mock.PropertyMock,
                return_value=None,
            ),
        ):
            sim.exe_path = sim.fs_manager.compile_time_code_dir / "roms"
            sim.exe_path.parent.mkdir(parents=True, exist_ok=True)
            sim.exe_path.write_text("binary")
            mock_local_process.return_value = mock.MagicMock()
            runtime_code_dir = sim.fs_manager.runtime_code_dir
            sim.runtime_code._working_copy = stageddatacollection_remote_files(
                paths=[runtime_code_dir / f.basename for f in sim.runtime_code.source],
                sources=sim.runtime_code.source,
            )

            run_dir = sim.fs_manager.run_dir
            run_dir.mkdir(parents=True, exist_ok=True)
            sim.fs_manager.logs_dir.mkdir(parents=True, exist_ok=True)

            namelist_path = run_dir / "cstar_generated_roms.nml"
            namelist_path.write_text("old namelist")

            output_file = sim.fs_manager.logs_dir / "romstest.out"
            output_file.write_text("old output")

            symlink_path = run_dir / sim.exe_path.name
            symlink_path.symlink_to(Path("old-roms-binary"))

            sim.run()

        assert (run_dir / "cstar_generated_roms.nml.1").read_text() == "old namelist"
        assert (sim.fs_manager.logs_dir / "romstest.out.1").read_text() == "old output"
        assert symlink_path.is_symlink()
        assert symlink_path.resolve() == sim.exe_path.resolve()

    def test_run_refuses_outside_scheduler_job(
        self,
        login_node: None,
        stub_romssimulation: ROMSSimulation,
    ):
        """`run` refuses, before it prepares anything, to launch ROMS outside a
        scheduler job on a system that has a scheduler.
        """
        with (
            mock.patch("cstar.roms.simulation.LocalProcess") as mock_local_process,
            mock.patch.object(ROMSSimulation, "prepare_launch") as mock_prepare,
            pytest.raises(CstarError) as excinfo,
        ):
            stub_romssimulation.run()

        message = str(excinfo.value)
        assert "Refusing to launch ROMS outside a scheduler job on fake_hpc" in message
        assert "cstar blueprint submit" in message
        assert f"{ENV_CSTAR_ALLOW_LOGIN_NODE_RUN}=1" in message
        mock_prepare.assert_not_called()
        mock_local_process.assert_not_called()

    def test_refusal_on_a_scheduler_without_a_launcher_does_not_suggest_submitting(
        self,
        login_node: None,
        stub_romssimulation: ROMSSimulation,
    ):
        """On a system whose scheduler C-Star cannot submit to, the refusal says to
        run inside a job of that scheduler instead of naming `cstar blueprint submit`.
        """
        with (
            mock.patch(
                "cstar.system.manager.CStarSystemManager.scheduler",
                new_callable=mock.PropertyMock,
                return_value=mock.MagicMock(family="LSF"),
            ),
            mock.patch.object(ROMSSimulation, "prepare_launch"),
            pytest.raises(CstarError) as excinfo,
        ):
            stub_romssimulation.run()

        message = str(excinfo.value)
        assert "cstar blueprint submit" not in message
        assert "inside a LSF job" in message
        assert f"{ENV_CSTAR_ALLOW_LOGIN_NODE_RUN}=1" in message

    def test_refusal_on_pbs_suggests_submitting(
        self,
        login_node: None,
        stub_romssimulation: ROMSSimulation,
    ):
        """C-Star submits to PBS, so the refusal names `cstar blueprint submit`."""
        with (
            mock.patch(
                "cstar.system.manager.CStarSystemManager.scheduler",
                new_callable=mock.PropertyMock,
                return_value=mock.MagicMock(family=SCHEDULER_PBS),
            ),
            mock.patch.object(ROMSSimulation, "prepare_launch"),
            pytest.raises(CstarError) as excinfo,
        ):
            stub_romssimulation.run()

        assert "cstar blueprint submit" in str(excinfo.value)

    @pytest.mark.parametrize("job_id_var", ["SLURM_JOB_ID", "SLURM_JOBID", "PBS_JOBID"])
    def test_run_inside_scheduler_job_runs_locally(
        self,
        login_node: None,
        monkeypatch: pytest.MonkeyPatch,
        stub_romssimulation: ROMSSimulation,
        job_id_var: str,
    ):
        """Inside a scheduler job, `run` starts ROMS as a local process of the job."""
        monkeypatch.setenv(job_id_var, "12345")

        with (
            mock.patch("cstar.roms.simulation.LocalProcess") as mock_local_process,
            mock.patch.object(ROMSSimulation, "prepare_launch") as mock_prepare,
        ):
            execution_handler = stub_romssimulation.run(job_name="a_job")

        mock_prepare.assert_called_once_with("a_job")
        mock_local_process.assert_called_once()
        mock_local_process.return_value.start.assert_called_once()
        assert execution_handler is mock_local_process.return_value

    def test_run_with_login_node_flag_runs_locally(
        self,
        login_node: None,
        monkeypatch: pytest.MonkeyPatch,
        stub_romssimulation: ROMSSimulation,
    ):
        """`CSTAR_ALLOW_LOGIN_NODE_RUN=1` lets `run` start ROMS outside a scheduler job."""
        monkeypatch.setenv(ENV_CSTAR_ALLOW_LOGIN_NODE_RUN, FLAG_ON)

        with (
            mock.patch("cstar.roms.simulation.LocalProcess") as mock_local_process,
            mock.patch.object(ROMSSimulation, "prepare_launch"),
        ):
            execution_handler = stub_romssimulation.run()

        mock_local_process.return_value.start.assert_called_once()
        assert execution_handler is mock_local_process.return_value

    def test_run_with_empty_job_id_still_refuses(
        self,
        login_node: None,
        monkeypatch: pytest.MonkeyPatch,
        stub_romssimulation: ROMSSimulation,
    ):
        """An empty job-id variable does not count as being inside a job."""
        monkeypatch.setenv("SLURM_JOB_ID", "")

        with pytest.raises(CstarError, match="Refusing to launch ROMS"):
            stub_romssimulation.run()

    @pytest.fixture
    def unrecognised_cluster(self, monkeypatch: pytest.MonkeyPatch) -> mock.Mock:
        """Put the process outside any job on a cluster C-Star does not recognise:
        the generic context in use, no scheduler of its own, and SLURM visible.
        """
        for name in (
            "SLURM_JOB_ID",
            "SLURM_JOBID",
            "PBS_JOBID",
            ENV_CSTAR_ALLOW_LOGIN_NODE_RUN,
        ):
            monkeypatch.delenv(name, raising=False)

        sysmgr = mock.Mock()
        sysmgr.name = registered_context("linux_x86_64").name
        sysmgr.scheduler = None
        sysmgr.selection = SystemSelection(
            registered_context("linux_x86_64"), SystemSource.FALLBACK, "frontera"
        )
        monkeypatch.setattr("cstar.roms.simulation.get_sysmgr", lambda: sysmgr)
        monkeypatch.setattr("cstar.system.manager.visible_scheduler", lambda _: "SLURM")
        return sysmgr

    @staticmethod
    def launch_warnings(caplog: pytest.LogCaptureFixture) -> list[str]:
        """Return the logged warnings that ROMS will run outside a scheduler job."""
        return [
            record.getMessage()
            for record in caplog.records
            if record.levelno == logging.WARNING
            and record.getMessage().startswith("ROMS will run outside a scheduler job")
        ]

    def test_check_launch_location_warns_once_on_an_unrecognised_cluster(
        self, unrecognised_cluster: mock.Mock, caplog: pytest.LogCaptureFixture
    ) -> None:
        """Outside a job on a cluster that fell back to the generic context but shows
        a scheduler, C-Star warns, once per process, naming the scheduler, the
        system, `CSTAR_SYSTEM`, the login-node flag and the docs, and does not refuse.
        """
        with caplog.at_level(logging.WARNING):
            ROMSSimulation.check_launch_location()
            ROMSSimulation.check_launch_location()

        (message,) = self.launch_warnings(caplog)
        assert message.startswith(
            "ROMS will run outside a scheduler job on a machine with a SLURM scheduler, "
            f"which the system {unrecognised_cluster.selection.describe()} cannot "
            "submit to."
        )
        assert "'frontera'" in message
        assert registered_context("linux_x86_64").name in message
        assert ENV_CSTAR_SYSTEM in message
        assert f"{ENV_CSTAR_ALLOW_LOGIN_NODE_RUN}=1" in message
        assert DOCS_MACHINES_URL in message

    def test_run_warns_then_launches_on_an_unrecognised_cluster(
        self,
        unrecognised_cluster: mock.Mock,
        stub_romssimulation: ROMSSimulation,
        caplog: pytest.LogCaptureFixture,
    ) -> None:
        """`run` on an unrecognised cluster's login node warns and then goes on to
        prepare and start the local process, as it does anywhere else.
        """
        with (
            caplog.at_level(logging.WARNING),
            mock.patch("cstar.roms.simulation.LocalProcess") as mock_local_process,
            mock.patch.object(ROMSSimulation, "prepare_launch") as mock_prepare,
        ):
            execution_handler = stub_romssimulation.run()

        assert len(self.launch_warnings(caplog)) == 1
        mock_prepare.assert_called_once()
        mock_local_process.return_value.start.assert_called_once()
        assert execution_handler is mock_local_process.return_value

    @pytest.mark.parametrize("job_id_var", ["SLURM_JOB_ID", "SLURM_JOBID", "PBS_JOBID"])
    def test_check_launch_location_allows_a_job_on_an_unrecognised_cluster(
        self,
        unrecognised_cluster: mock.Mock,
        monkeypatch: pytest.MonkeyPatch,
        caplog: pytest.LogCaptureFixture,
        job_id_var: str,
    ) -> None:
        """Inside a scheduler job, an unrecognised cluster is allowed without a warning."""
        monkeypatch.setenv(job_id_var, "12345")

        with caplog.at_level(logging.WARNING):
            ROMSSimulation.check_launch_location()

        assert self.launch_warnings(caplog) == []

    def test_check_launch_location_allows_the_login_node_flag_on_an_unrecognised_cluster(
        self,
        unrecognised_cluster: mock.Mock,
        monkeypatch: pytest.MonkeyPatch,
        caplog: pytest.LogCaptureFixture,
    ) -> None:
        """`CSTAR_ALLOW_LOGIN_NODE_RUN=1` lets ROMS launch on an unrecognised cluster
        without the warning.
        """
        monkeypatch.setenv(ENV_CSTAR_ALLOW_LOGIN_NODE_RUN, FLAG_ON)

        with caplog.at_level(logging.WARNING):
            ROMSSimulation.check_launch_location()

        assert self.launch_warnings(caplog) == []

    def test_check_launch_location_allows_an_unrecognised_machine_without_a_scheduler(
        self,
        unrecognised_cluster: mock.Mock,
        monkeypatch: pytest.MonkeyPatch,
        caplog: pytest.LogCaptureFixture,
    ) -> None:
        """A fallback to the generic context on a machine that shows no scheduler, a
        laptop or a workstation, launches without a warning.
        """
        monkeypatch.setattr("cstar.system.manager.visible_scheduler", lambda _: "")

        with caplog.at_level(logging.WARNING):
            ROMSSimulation.check_launch_location()

        assert self.launch_warnings(caplog) == []

    def test_check_launch_location_warns_for_a_generic_context_pinned_by_the_setting(
        self, unrecognised_cluster: mock.Mock, caplog: pytest.LogCaptureFixture
    ) -> None:
        """Pinning the generic context with `CSTAR_SYSTEM`, to silence the fallback
        warning, does not silence the login-node warning: it says the context was set.
        """
        unrecognised_cluster.selection = SystemSelection(
            registered_context("linux_x86_64"), SystemSource.SETTING
        )

        with caplog.at_level(logging.WARNING):
            ROMSSimulation.check_launch_location()

        (message,) = self.launch_warnings(caplog)
        assert "SLURM scheduler" in message
        assert f"set by {ENV_CSTAR_SYSTEM}" in message
        assert registered_context("linux_x86_64").name in message

    @pytest.mark.parametrize(
        ("context", "source"),
        [
            pytest.param(
                registered_context("linux_x86_64"), SystemSource.DETECTED, id="generic"
            ),
            pytest.param(
                registered_context("anvil"), SystemSource.DETECTED, id="slurm"
            ),
            pytest.param(
                registered_context("anvil"), SystemSource.SETTING, id="set-slurm"
            ),
        ],
    )
    def test_check_launch_location_trusts_a_detected_system_or_one_that_submits(
        self,
        unrecognised_cluster: mock.Mock,
        caplog: pytest.LogCaptureFixture,
        context: type[SystemContext],
        source: SystemSource,
    ) -> None:
        """A system C-Star detected, or one `CSTAR_SYSTEM` names that has a scheduler
        of its own, launches without a warning even where a scheduler is visible.
        """
        unrecognised_cluster.selection = SystemSelection(context, source)

        with caplog.at_level(logging.WARNING):
            ROMSSimulation.check_launch_location()

        assert self.launch_warnings(caplog) == []

    def test_post_run_raises_if_called_before_run(self, stub_romssimulation):
        """Tests that `post_run` raises a `RuntimeError` if called before `run`.

        This test ensures that attempting to execute `post_run` before the simulation has been run
        results in an appropriate error, preventing unexpected behavior.

        Mocks & Fixtures
        ----------------
        - `stub_romssimulation` : Provides a pre-configured `ROMSSimulation` instance.

        Assertions
        ----------
        - Confirms that calling `post_run` without a prior `run` invocation raises `RuntimeError`.
        - Checks the error message to verify it correctly informs the user of the issue.
        """
        sim = stub_romssimulation
        with pytest.raises(
            RuntimeError,
            match=re.escape(
                "Cannot call 'ROMSSimulation.post_run()' before calling 'ROMSSimulation.run()'"
            ),
        ):
            sim.post_run()

    def test_post_run_raises_if_still_running(self, stub_romssimulation):
        """Tests that `post_run` raises a `RuntimeError` if the simulation is still
        running.

        This test ensures that calling `post_run` while the execution status is not `COMPLETED`
        results in an appropriate error, preventing premature post-processing.
        """
        sim = stub_romssimulation

        # Mock `_execution_handler` and set its `status` attribute to something *not* COMPLETED
        sim._execution_handler = mock.MagicMock()
        sim._execution_handler.status = ExecutionStatus.RUNNING

        # Ensure RuntimeError is raised
        with pytest.raises(
            RuntimeError,
            match=re.escape(
                "Cannot call 'ROMSSimulation.post_run()' until the ROMS run is completed"
            ),
        ):
            sim.post_run()

    @mock.patch("subprocess.run")  # Mock ncjoin execution
    def test_post_run_merges_netcdf_files(
        self, mock_subprocess, stub_romssimulation: ROMSSimulation
    ) -> None:
        """Tests that `post_run` correctly merges partitioned NetCDF output files.

        This test verifies that `post_run` identifies partitioned NetCDF output
        files in `temp_output`, executes `ncjoin` to merge them, moves the
        joined result into `output`, and removes every partition piece
        (restarts included). It creates mock netCDF files in a temporary
        directory (using touch) and then checks these are correctly handled.
        """
        # Setup
        sim = stub_romssimulation
        sim.fs_manager.prepare()
        output_dir = sim.fs_manager.output_dir
        temp_output_dir = sim.fs_manager.temp_output_dir

        # Create fake partitioned NetCDF files
        (temp_output_dir / "ocean_his.20240101000000.001.nc").touch()
        (temp_output_dir / "ocean_his.20240101000000.002.nc").touch()
        (temp_output_dir / "ocean_rst.20240101000000.001.nc").touch()

        # Create fake partitioned ext files which shouldn't be joined
        (temp_output_dir / "ocean_ext.20240101000000.001.nc").touch()

        # Create fake output of join process (what `ncjoin`/`extract_data_join`
        # would have written into `temp_output`) to make sure it gets moved
        (temp_output_dir / "ocean_his.20240101000000.nc").touch()
        (temp_output_dir / "ocean_rst.20240101000000.nc").touch()
        (temp_output_dir / "child_bry.20240101000000.nc").touch()

        # Mock execution handler
        sim._execution_handler = mock.MagicMock()
        sim._execution_handler.status = (
            ExecutionStatus.COMPLETED
        )  # Ensure run is complete

        mock_subprocess.return_value = mock.MagicMock(returncode=0, stderr="")
        # Call post_run
        sim.post_run()

        # Check that ncjoin was called correctly
        mock_subprocess.assert_any_call(
            "ncjoin ocean_his.20240101000000.*.nc",
            cwd=temp_output_dir,
            capture_output=True,
            text=True,
            shell=True,
        )
        mock_subprocess.assert_any_call(
            "ncjoin ocean_rst.20240101000000.*.nc",
            cwd=temp_output_dir,
            capture_output=True,
            text=True,
            shell=True,
        )

        mock_subprocess.assert_any_call(
            "extract_data_join ocean_ext.20240101000000.*.nc",
            cwd=temp_output_dir,
            capture_output=True,
            text=True,
            shell=True,
        )

        # Check that the joined output files landed in `output`
        assert output_dir.exists()
        assert (output_dir / "ocean_his.20240101000000.nc").exists()
        assert (output_dir / "ocean_rst.20240101000000.nc").exists()
        assert (output_dir / "child_bry.20240101000000.nc").exists()

        # assert all partitioned files got cleaned up, restarts included
        assert not (temp_output_dir / "ocean_his.20240101000000.001.nc").exists()
        assert not (temp_output_dir / "ocean_his.20240101000000.002.nc").exists()
        assert not (temp_output_dir / "ocean_ext.20240101000000.001.nc").exists()
        assert not (temp_output_dir / "ocean_rst.20240101000000.001.nc").exists()

    @pytest.mark.parametrize(
        ("available", "n_procs", "expected"),
        [
            pytest.param(128, 4, 4, id="capped-by-the-ranks"),
            pytest.param(12, 64, 3, id="a-quarter-of-the-cpus"),
            pytest.param(3, 64, 1, id="at-least-one"),
        ],
    )
    def test_join_workers_is_a_quarter_of_the_cpus_up_to_the_rank_count(
        self,
        monkeypatch: pytest.MonkeyPatch,
        available: int,
        n_procs: int,
        expected: int,
    ) -> None:
        """The join pool takes a quarter of the CPUs the process may use, but no more
        threads than the model had ranks, and never fewer than one.
        """
        monkeypatch.setattr("cstar.roms.simulation.cpus_available", lambda: available)

        assert _join_workers(n_procs) == expected

    @pytest.mark.parametrize(
        ("cores", "expected_workers"),
        [
            pytest.param(128, 6, id="capped-by-the-ranks"),
            pytest.param(12, 3, id="twelve-cores"),
            pytest.param(2, 1, id="two-cores"),
        ],
    )
    def test_post_run_sizes_the_join_pool_from_the_cpus_and_ranks(
        self,
        monkeypatch: pytest.MonkeyPatch,
        stub_romssimulation: ROMSSimulation,
        cores: int,
        expected_workers: int,
    ) -> None:
        """`post_run` joins with as many threads as `_join_workers` allows for the
        simulation's ranks, so a process with two cores joins with one thread
        rather than none.
        """
        monkeypatch.setattr("cstar.roms.simulation.cpus_available", lambda: cores)
        sim = stub_romssimulation
        sim.fs_manager.prepare()
        (sim.fs_manager.temp_output_dir / "ocean_his.20240101000000.001.nc").touch()
        sim._execution_handler = mock.MagicMock()
        sim._execution_handler.status = ExecutionStatus.COMPLETED

        with (
            mock.patch(
                "cstar.roms.simulation.ThreadPoolExecutor", wraps=ThreadPoolExecutor
            ) as mock_pool,
            mock.patch("cstar.roms.simulation._ncjoin_wildcard") as mock_ncjoin,
        ):
            sim.post_run()

        mock_pool.assert_called_once_with(max_workers=expected_workers)
        mock_ncjoin.assert_called_once()

    @mock.patch.object(Path, "glob", return_value=[])  # Mock glob to return no files
    def test_post_run_prints_message_if_no_files(
        self,
        mock_glob,
        stub_romssimulation,
        caplog: pytest.LogCaptureFixture,
    ) -> None:
        """Tests that `post_run` prints a log message and exits early if no output files are
        found.

        This test ensures that when `post_run` is called and no partitioned NetCDF files
        exist, a log message is printed indicating that no suitable output was found.
        """
        # Setup
        sim = stub_romssimulation
        sim._execution_handler = mock.MagicMock()
        sim._execution_handler.status = (
            ExecutionStatus.COMPLETED
        )  # Ensure simulation is complete
        caplog.set_level(logging.WARNING)

        # Call post_run
        sim.post_run()

        # Check that the expected messages were logged
        captured = caplog.text
        assert "No suitable output found" in captured

        # Ensure glob was called once
        mock_glob.assert_called_once()

    @mock.patch("subprocess.run")  # Mock subprocess.run to simulate a failure
    @mock.patch.object(Path, "glob")  # Mock glob to return fake files
    def test_post_run_raises_error_if_ncjoin_fails(
        self, mock_glob, mock_subprocess, stub_romssimulation: ROMSSimulation
    ):
        """Tests that `post_run` raises a `RuntimeError` if `ncjoin` fails during file
        merging.

        This test verifies that when `ncjoin` encounters an error while attempting to join
        partitioned NetCDF output files, a `RuntimeError` is raised, ensuring the failure
        is correctly handled.
        """
        # Setup
        sim = stub_romssimulation
        temp_output_dir = sim.fs_manager.temp_output_dir
        temp_output_dir.mkdir(exist_ok=True, parents=True)

        # Fake file paths to match ncjoin pattern
        fake_files = [
            temp_output_dir / "ocean_his.20240101000000.001.nc",
            temp_output_dir / "ocean_his.20240101000000.002.nc",
        ]
        mock_glob.return_value = fake_files

        # Simulate ncjoin failure
        mock_subprocess.return_value.returncode = 1  # Non-zero exit code
        mock_subprocess.return_value.stderr = "ncjoin error message"

        # Mock execution handler
        sim._execution_handler = mock.MagicMock()
        sim._execution_handler.status = (
            ExecutionStatus.COMPLETED
        )  # Ensure run is complete

        # Call post_run and expect error
        with pytest.raises(
            RuntimeError, match="Command `ncjoin ocean_his.20240101000000.*.nc` failed."
        ):
            sim.post_run()

        mock_subprocess.assert_called_once_with(
            "ncjoin ocean_his.20240101000000.*.nc",
            cwd=temp_output_dir,
            capture_output=True,
            text=True,
            shell=True,
        )


class TestBuildReuse:
    """`build()` reuses an executable only for the build key and hash it recorded."""

    @staticmethod
    def _build_then_fresh(
        rig: _BuildRig, caplog: pytest.LogCaptureFixture
    ) -> ROMSSimulation:
        """Build once, then return a fresh simulation on the same directory, its
        INFO log captured (set after its logger is created, which resets the
        capture handler's level).
        """
        rig.sim.build()
        assert len(rig.make_commands) == 1
        fresh = rig.fresh()
        caplog.set_level(logging.INFO, logger=fresh.log.name)
        return fresh

    def test_a_fresh_simulation_reuses_the_build(
        self, build_rig: _BuildRig, caplog: pytest.LogCaptureFixture
    ):
        """A new simulation on the directory of a finished build does not run make."""
        fresh = self._build_then_fresh(build_rig, caplog)
        build_rig.run.reset_mock()

        fresh.build()

        assert build_rig.make_commands == []
        assert "ROMS has already been built at" in caplog.text
        assert fresh.exe_path == build_rig.build_dir / "roms"
        assert fresh._exe_hash == _real_sha256(build_rig.build_dir / "roms")
        assert fresh._namelist_schema is build_rig.sim._namelist_schema

    @pytest.mark.parametrize(
        ("field", "edit"),
        [
            ("ucla_roms_commit", lambda k: k.update(ucla_roms_commit="old")),
            ("marbl_commit", lambda k: k.update(marbl_commit="old")),
            (
                "make_variables.COMPILER",
                lambda k: k["make_variables"].update(COMPILER="x"),
            ),
            (
                "make_variables.BUILD_MODE",
                lambda k: k["make_variables"].update(BUILD_MODE="debug"),
            ),
            (
                "shell_make_variables.TARGET_FLAGS",
                lambda k: k["shell_make_variables"].update(TARGET_FLAGS=""),
            ),
            ("system", lambda k: k.update(system="other")),
            ("toolchain_profile", lambda k: k.update(toolchain_profile="gpu")),
            ("modules", lambda k: k.update(modules=["other"])),
            ("prefixes.NETCDFHOME", lambda k: k["prefixes"].update(NETCDFHOME="/old")),
            (
                "compile_time_files.file1.h",
                lambda k: k["compile_time_files"].update({"file1.h": "0" * 64}),
            ),
            ("key_version", lambda k: k.update(key_version=ROMS_BUILD_KEY_VERSION + 1)),
        ],
        ids=lambda v: v if isinstance(v, str) else "",
    )
    def test_a_changed_key_field_forces_a_rebuild(
        self,
        build_rig: _BuildRig,
        caplog: pytest.LogCaptureFixture,
        field: str,
        edit: Callable[[dict[str, Any]], None],
    ):
        """A recorded key that differs in any field rebuilds, and the log names the field."""
        fresh = self._build_then_fresh(build_rig, caplog)
        build_rig.edit_record(lambda record: edit(record[BUILD_KEY_ENTRY]))

        fresh.build()

        assert len(build_rig.make_commands) == 2
        (message,) = [
            r.message for r in caplog.records if "Rebuilding ROMS" in r.message
        ]
        assert field in message
        assert json.loads(build_rig.record_path.read_text())[BUILD_KEY_ENTRY] == (
            fresh.build_key().record()
        )

    def test_a_changed_executable_forces_a_rebuild(
        self, build_rig: _BuildRig, caplog: pytest.LogCaptureFixture
    ):
        """An executable whose hash is not the recorded one is rebuilt."""
        fresh = self._build_then_fresh(build_rig, caplog)
        (build_rig.build_dir / "roms").write_text("edited after the build")

        fresh.build()

        assert len(build_rig.make_commands) == 2
        assert "changed after it was built" in caplog.text

    def test_rebuild_compiles_despite_a_matching_record(
        self, build_rig: _BuildRig, caplog: pytest.LogCaptureFixture
    ):
        """`rebuild=True` compiles even when the record matches."""
        fresh = self._build_then_fresh(build_rig, caplog)

        fresh.build(rebuild=True)

        assert len(build_rig.make_commands) == 2

    def test_a_record_without_a_build_key_forces_a_rebuild(
        self, build_rig: _BuildRig, caplog: pytest.LogCaptureFixture
    ):
        """A record an earlier C-Star wrote (schema only) is not reused."""
        fresh = self._build_then_fresh(build_rig, caplog)
        build_rig.record_path.write_text(
            json.dumps({"namelist_schema": RomsNamelistV0_16_0.__name__})
        )

        fresh.build()

        assert len(build_rig.make_commands) == 2
        assert "holds no build key" in caplog.text

    def test_a_missing_record_forces_a_rebuild(
        self, build_rig: _BuildRig, caplog: pytest.LogCaptureFixture
    ):
        """An executable with no record is rebuilt."""
        fresh = self._build_then_fresh(build_rig, caplog)
        build_rig.record_path.unlink()

        fresh.build()

        assert len(build_rig.make_commands) == 2

    def test_a_linkage_failure_on_reuse_rebuilds(
        self, build_rig: _BuildRig, caplog: pytest.LogCaptureFixture
    ):
        """An executable that fails the linkage check is rebuilt, not raised about."""
        fresh = self._build_then_fresh(build_rig, caplog)
        build_rig.verify_linkage.side_effect = [RuntimeError("bad linkage"), None]

        fresh.build()

        assert len(build_rig.make_commands) == 2
        assert "Rebuilding ROMS" in caplog.text
        assert "bad linkage" in caplog.text
        assert fresh.exe_path == build_rig.build_dir / "roms"

    def test_an_unreadable_executable_on_reuse_rebuilds(
        self, build_rig: _BuildRig, caplog: pytest.LogCaptureFixture
    ):
        """An executable that cannot be read to hash it is rebuilt, not raised about."""
        fresh = self._build_then_fresh(build_rig, caplog)

        with mock.patch(
            "cstar.roms.build_key._get_sha256_hash",
            side_effect=PermissionError("permission denied"),
        ):
            fresh.build()

        assert len(build_rig.make_commands) == 2
        assert "Rebuilding ROMS" in caplog.text
        assert "permission denied" in caplog.text

    def test_the_build_record_holds_the_key_and_provenance(self, build_rig: _BuildRig):
        """A build records its key, the executable's hash, the host and the time."""
        sim = build_rig.sim

        sim.build()

        record = json.loads(build_rig.record_path.read_text())
        assert record[BUILD_KEY_ENTRY] == sim.build_key().record()
        assert record[EXE_SHA256_ENTRY] == _real_sha256(build_rig.build_dir / "roms")
        assert isinstance(record[BUILT_ON_ENTRY], str) and record[BUILT_ON_ENTRY]
        assert isinstance(record[BUILT_AT_ENTRY], str) and record[BUILT_AT_ENTRY]
        assert sim._namelist_schema is not None
        assert record["namelist_schema"] == sim._namelist_schema.__name__
        key = record[BUILD_KEY_ENTRY]
        assert key["ucla_roms_commit"] == "abc123"
        assert key["marbl_commit"] == "marbl1"
        assert key["make_variables"]["COMPILER"] == get_sysmgr().environment.compiler
        assert sim.compile_time_code is not None
        assert set(key["compile_time_files"]) == {
            f.basename for f in sim.compile_time_code.source
        }

    def test_a_key_that_cannot_be_composed_builds_without_a_record_key(
        self, build_rig: _BuildRig, caplog: pytest.LogCaptureFixture
    ):
        """An unstaged codebase warns, still compiles, and records no build key."""
        sim = build_rig.sim
        with mock.patch.object(
            MARBLExternalCodeBase,
            "working_copy",
            new_callable=mock.PropertyMock,
            return_value=None,
        ):
            sim.build()
            sim.build()

        assert len(build_rig.make_commands) == 2
        assert "Could not describe the ROMS build" in caplog.text
        assert BUILD_KEY_ENTRY not in json.loads(build_rig.record_path.read_text())

    def test_a_shell_make_variable_is_part_of_the_key(
        self, build_rig: _BuildRig, monkeypatch: pytest.MonkeyPatch
    ):
        """A Makedefs option in the environment changes the key; empty differs from unset."""
        sim = build_rig.sim
        unset = sim.build_key()
        monkeypatch.setenv("TARGET_FLAGS", "-march=native")
        flagged = sim.build_key()
        monkeypatch.setenv("TARGET_FLAGS", "")
        empty = sim.build_key()

        assert unset.shell_make_variables == {}
        assert flagged.shell_make_variables == {"TARGET_FLAGS": "-march=native"}
        assert empty.shell_make_variables == {"TARGET_FLAGS": ""}
        assert len({unset.digest(), flagged.digest(), empty.digest()}) == 3

    def test_a_shell_make_variable_forces_a_rebuild(
        self,
        build_rig: _BuildRig,
        monkeypatch: pytest.MonkeyPatch,
        caplog: pytest.LogCaptureFixture,
    ):
        """A build made with a Makedefs option set is not reused where it is unset."""
        monkeypatch.setenv("TARGET_FLAGS", "")
        fresh = self._build_then_fresh(build_rig, caplog)
        monkeypatch.delenv("TARGET_FLAGS")

        fresh.build()

        assert len(build_rig.make_commands) == 2
        assert "shell_make_variables.TARGET_FLAGS" in caplog.text

    def test_a_shell_make_variable_is_warned_about_once(
        self,
        build_rig: _BuildRig,
        monkeypatch: pytest.MonkeyPatch,
        caplog: pytest.LogCaptureFixture,
    ):
        """The environment's Makedefs option is warned about once, however often the key is composed."""
        caplog.set_level(logging.WARNING, logger="cstar.system.manager")
        monkeypatch.setenv("TARGET_FLAGS", "-O0")

        build_rig.sim.build_key()
        build_rig.sim.build_key()

        warnings_ = [
            r.message for r in caplog.records if "Your environment sets" in r.message
        ]
        assert len(warnings_) == 1
        assert "TARGET_FLAGS='-O0'" in warnings_[0]

    def test_a_shell_make_variable_the_toolchain_sets_is_not_warned_about(
        self,
        build_rig: _BuildRig,
        monkeypatch: pytest.MonkeyPatch,
        caplog: pytest.LogCaptureFixture,
    ):
        """No warning when the toolchain's own environment sets the option."""
        caplog.set_level(logging.WARNING, logger="cstar.system.manager")
        monkeypatch.setenv("TARGET_FLAGS", "-O0")
        environment = get_sysmgr().environment

        with mock.patch.object(
            type(environment),
            "environment_variables",
            new_callable=mock.PropertyMock,
            return_value={"TARGET_FLAGS": "-O0"},
        ):
            key = build_rig.sim.build_key()

        assert key.shell_make_variables == {"TARGET_FLAGS": "-O0"}
        assert "Your environment sets" not in caplog.text

    def test_the_build_key_holds_the_compiler_version(self, build_rig: _BuildRig):
        """The key records what `compiler_version` reports for the resolved wrapper."""
        with mock.patch(
            "cstar.roms.simulation.resolved_mpi_wrapper",
            return_value=Path("/w/mpifort"),
        ) as resolved:
            key = build_rig.sim.build_key()

        resolved.assert_called_once_with(None)
        assert key.compiler_version == "GNU Fortran test"

    def test_commits_come_from_the_checkouts(self, build_rig: _BuildRig):
        """With every codebase checked out, the commits are the checkouts' hashes."""
        assert build_rig.sim._commits() == {
            "ucla_roms_commit": "abc123",
            "marbl_commit": "marbl1",
            "pio_commit": None,
        }

    def test_commits_come_from_the_build_record_without_checkouts(
        self, build_rig: _BuildRig
    ):
        """A step with no checkout takes the commits from its build record's key."""
        sim = build_rig.sim
        sim.build()
        recorded = json.loads(build_rig.record_path.read_text())[BUILD_KEY_ENTRY]
        with mock.patch.object(
            ROMSExternalCodeBase,
            "working_copy",
            new_callable=mock.PropertyMock,
            return_value=None,
        ):
            assert sim._commits() == {
                "ucla_roms_commit": recorded["ucla_roms_commit"],
                "marbl_commit": recorded["marbl_commit"],
                "pio_commit": recorded["pio_commit"],
            }

    def test_commits_refuse_an_unstaged_codebase_without_a_record(
        self, build_rig: _BuildRig
    ):
        """No checkout and no recorded key is the error `build_key` always raised."""
        with (
            mock.patch.object(
                ROMSExternalCodeBase,
                "working_copy",
                new_callable=mock.PropertyMock,
                return_value=None,
            ),
            pytest.raises(ValueError, match="is not staged"),
        ):
            build_rig.sim._commits()

    def test_build_identity_needs_no_checkout(self, build_rig: _BuildRig):
        """The identity is composed from the declaration, with no codebase staged."""
        with (
            mock.patch.object(
                ROMSExternalCodeBase,
                "working_copy",
                new_callable=mock.PropertyMock,
                return_value=None,
            ),
            mock.patch.object(
                MARBLExternalCodeBase,
                "working_copy",
                new_callable=mock.PropertyMock,
                return_value=None,
            ),
        ):
            identity = build_rig.sim._build_identity()

        sim = build_rig.sim
        assert identity.codebases["roms"] == {
            "location": sim.codebase.source.location,
            "checkout_target": sim.codebase.source.checkout_target,
        }
        assert identity.marbl is True
        assert identity.pio == sim.use_pio
        assert set(identity.compile_time_files) == {
            f.basename
            for f in sim.compile_time_code.source  # type: ignore[union-attr]
        }

    def test_build_identity_follows_build_mode_and_flags_not_the_wrapper(
        self, build_rig: _BuildRig, monkeypatch: pytest.MonkeyPatch
    ):
        """BUILD_MODE and TARGET_FLAGS change the identity; MPI_WRAPPER does not."""
        sim = build_rig.sim
        plain = sim._build_identity().digest()

        monkeypatch.setenv("BUILD_MODE", "debug")
        assert sim._build_identity().build_variables == {"BUILD_MODE": "debug"}
        assert sim._build_identity().digest() != plain
        monkeypatch.delenv("BUILD_MODE")

        monkeypatch.setenv("TARGET_FLAGS", "")
        assert sim._build_identity().build_variables == {"TARGET_FLAGS": ""}
        assert sim._build_identity().digest() != plain
        monkeypatch.delenv("TARGET_FLAGS")

        monkeypatch.setenv("MPI_WRAPPER", "/opt/mpi/bin/mpifort")
        monkeypatch.setenv("MARBL", "no")
        assert sim._build_identity().digest() == plain

    def test_build_record_holds_the_origin_and_the_identity(self, build_rig: _BuildRig):
        """A compiled build records origin ``compiled``, the identity digest, no cache."""
        build_rig.sim.build()

        record = json.loads(build_rig.record_path.read_text())
        assert record[BUILD_ORIGIN_ENTRY] == "compiled"
        assert record[BUILD_IDENTITY_ENTRY] == build_rig.sim._build_identity().digest()
        assert record[CACHE_DIGEST_ENTRY] == ""

    def test_an_identity_that_cannot_be_composed_is_recorded_empty(
        self, build_rig: _BuildRig, caplog: pytest.LogCaptureFixture
    ):
        """A failure computing the identity warns and writes an empty digest."""
        sim = build_rig.sim
        caplog.set_level(logging.WARNING, logger=sim.log.name)

        with mock.patch.object(
            ROMSSimulation, "_build_identity", side_effect=ValueError("nope")
        ):
            sim.build()

        record = json.loads(build_rig.record_path.read_text())
        assert record[BUILD_IDENTITY_ENTRY] == ""
        assert "Could not describe the ROMS build identity" in caplog.text

    def test_a_pinned_build_is_kept_across_site_drift(
        self, build_rig: _BuildRig, caplog: pytest.LogCaptureFixture
    ):
        """A record marked pinned is adopted though its modules differ, not its commit."""
        sim = build_rig.sim
        sim.build()

        def _pin(record: dict[str, Any]) -> None:
            record[BUILD_ORIGIN_ENTRY] = "pinned"
            record[BUILD_KEY_ENTRY]["modules"] = ["other"]

        build_rig.edit_record(_pin)
        fresh = build_rig.fresh()
        build_rig.run.reset_mock()

        fresh.build()

        assert build_rig.make_commands == []
        build_rig.edit_record(lambda r: r[BUILD_KEY_ENTRY].update(ucla_roms_commit="x"))
        build_rig.fresh().build()
        assert len(build_rig.make_commands) == 1

    def test_a_record_that_cannot_be_composed_warns(
        self, build_rig: _BuildRig, caplog: pytest.LogCaptureFixture
    ):
        """A failure composing the record is logged, never raised."""
        sim = build_rig.sim
        sim._exe_hash = "hash"
        caplog.set_level(logging.WARNING, logger=sim.log.name)

        with mock.patch.object(
            ROMSSimulation, "_build_record", side_effect=RuntimeError("boom")
        ):
            sim._write_build_record(
                build_rig.build_dir, RomsNamelistV0_16_0, sim.build_key()
            )

        assert "Could not write the ROMS build record" in caplog.text
        assert "boom" in caplog.text
        assert not build_rig.record_path.exists()


class TestOutputCadenceChecks:
    """Output periods and the MARBL step against `dt`, and a run that writes
    nothing (Rules H, I and K of `cstar.roms.precheck`): refused in `setup()` once
    the runtime code is staged, before the inputs are staged and before `build()`,
    and before every launch by `_check_runtime_settings`.
    The stub runs 2025-01-01 to 2025-12-31; the 0.15.0 fixture has `dt` 2160 s
    and daily restarts.
    """

    @staticmethod
    def _namelist(**groups):
        nml = RomsNamelistV0_15_0.read(EXAMPLE_NAMELIST_V0_15_0)
        for group, values in groups.items():
            for key, value in values.items():
                setattr(getattr(nml, group), key, value)
        return nml

    @mock.patch.object(ROMSSimulation, "build")
    @mock.patch.object(ROMSInputDataset, "get")
    @mock.patch.object(AdditionalCode, "get")
    @mock.patch.object(ExternalCodeBase, "setup")
    @pytest.mark.parametrize(
        ("groups", "match"),
        [
            (
                {
                    "time_stepping": {"dt": 960.0},
                    "basic_output_settings": {
                        "wrt_file_his": True,
                        "output_period_his": 3600.0,
                    },
                },
                r"output_period_his \(3600\.0 s\)",
            ),
            (
                {"basic_output_settings": {"output_period_rst": 2160.0 * 16000}},
                "No output stream writes",
            ),
        ],
        ids=["his-off-dt", "writes-nothing"],
    )
    def test_setup_refuses_before_staging_inputs(
        self,
        mock_externalcodebase_setup,
        mock_additionalcode_get,
        mock_inputdataset_get,
        mock_build,
        groups,
        match,
        stub_romssimulation,
        stageddatacollection_remote_files,
    ):
        sim = stub_romssimulation
        sim.runtime_code._working_copy = stageddatacollection_remote_files()
        nml = self._namelist(**groups)
        with (
            mock.patch.object(
                ROMSSimulation,
                "_read_raw_namelist",
                return_value=(nml, RomsNamelistV0_15_0, "0.15.0"),
            ),
            pytest.raises(NamelistConsistencyError, match=match),
        ):
            sim.setup()
        mock_inputdataset_get.assert_not_called()
        mock_build.assert_not_called()

    @mock.patch.object(ROMSSimulation, "build")
    @mock.patch.object(ROMSInputDataset, "get")
    @mock.patch.object(AdditionalCode, "get")
    @mock.patch.object(ExternalCodeBase, "setup")
    def test_setup_passes_a_conforming_namelist_without_warnings(
        self,
        mock_externalcodebase_setup,
        mock_additionalcode_get,
        mock_inputdataset_get,
        mock_build,
        stub_romssimulation,
        stageddatacollection_remote_files,
        caplog,
    ):
        sim = stub_romssimulation
        sim.runtime_code._working_copy = stageddatacollection_remote_files()
        nml = self._namelist(cdr_lite_output_settings={"do_cdr_lite_output": True})
        with (
            mock.patch.object(
                ROMSSimulation,
                "_read_raw_namelist",
                return_value=(nml, RomsNamelistV0_15_0, "0.15.0"),
            ),
            caplog.at_level(logging.WARNING),
        ):
            sim.setup()
        # the stub has inputs to stage, which the refusals above never reach
        mock_inputdataset_get.assert_called()
        # the drift warning is left to the launch-time check
        assert not any("cdr_lite" in r.getMessage() for r in caplog.records)

    def test_dt_28800_with_marbl_is_refused(self, stub_romssimulation):
        sim = stub_romssimulation
        nml = self._namelist(
            time_stepping={"dt": 28800.0, "ntimes": 1000},
            basic_output_settings={"output_period_rst": 86400.0},
        )
        with (
            mock.patch.object(
                ROMSSimulation,
                "_active_cppdefs_for_precheck",
                return_value=_MARBL_CPPDEFS,
            ),
            pytest.raises(NamelistConsistencyError, match="MARBL step would be 28800"),
        ):
            sim._check_runtime_settings(nml)

    def test_hourly_cdr_lite_with_dt_2160_warns(self, stub_romssimulation, caplog):
        sim = stub_romssimulation
        nml = self._namelist(
            time_stepping={"ntimes": 1000},
            cdr_lite_output_settings={"do_cdr_lite_output": True},
        )
        with caplog.at_level(logging.WARNING):
            sim._check_runtime_settings(nml)
        assert any(
            "output_period_cdr_lite" in r.getMessage()
            and "every 4320 s" in r.getMessage()
            for r in caplog.records
        )

    def test_writing_nothing_is_refused(self, stub_romssimulation):
        sim = stub_romssimulation
        nml = self._namelist(time_stepping={"ntimes": 30})  # 30 steps < one day
        with pytest.raises(NamelistConsistencyError) as exc_info:
            sim._check_runtime_settings(nml)
        assert exc_info.value.rule == "output_written_in_window"

    def test_writing_nothing_with_ntimes_overridden_warns(
        self, stub_romssimulation, caplog
    ):
        """A run cut short on purpose (to see ROMS start and step) may want no
        output.
        """
        sim = stub_romssimulation
        sim.namelist_overrides = {"time_stepping": {"ntimes": 30}}
        nml = self._namelist(time_stepping={"ntimes": 30})
        with caplog.at_level(logging.WARNING):
            sim._check_runtime_settings(nml)
        assert any(
            r.getMessage().startswith("No output stream writes")
            and "ntimes is set by an override" in r.getMessage()
            for r in caplog.records
        )


class TestValidateReferenceDates:
    """Tests for `ROMSSimulation._validate_reference_dates`.

    `_read_raw_namelist` and `_layer_namelist_overrides` are patched directly
    (rather than the higher-level `roms_runtime_settings`): unlike that
    property, `_validate_reference_dates` must not require datasets to be
    partitioned, since it runs before `pre_run`'s partitioning step (and
    before the `use_pio` branch, which never partitions at all).
    """

    @staticmethod
    def _patch_namelist(reference_date: list[int]) -> tuple[Any, Any]:
        """Patch the raw-namelist helpers to expose only the
        `reference_date` accessor the check reads.
        """
        nml = mock.Mock()
        nml.reference_date = reference_date
        return (
            mock.patch.object(
                ROMSSimulation,
                "_read_raw_namelist",
                return_value=(nml, mock.Mock(), "x"),
            ),
            mock.patch.object(
                ROMSSimulation, "_layer_namelist_overrides", return_value=nml
            ),
        )

    @staticmethod
    def _recorded(date: datetime, cyclic: bool = False) -> RecordedReferenceDate:
        """Shorthand for a `read_model_reference_date`-style mock return value."""
        return RecordedReferenceDate(date=date, cyclic=cyclic)

    def test_matching_dates_pass(self, stub_romssimulation):
        """No error is raised when every staged dataset's model reference date
        matches the namelist reference date.
        """
        sim = stub_romssimulation

        dataset = mock.MagicMock(
            spec=ROMSInputDataset,
            exists_locally=True,
            read_model_reference_date=mock.Mock(
                return_value=self._recorded(datetime(1995, 1, 1))
            ),
        )
        patch_read, patch_layer = self._patch_namelist([1995, 1, 1])
        with (
            patch_read,
            patch_layer,
            mock.patch.object(
                ROMSSimulation, "input_datasets", new_callable=mock.PropertyMock
            ) as mock_input_datasets,
        ):
            mock_input_datasets.return_value = [dataset]
            sim._validate_reference_dates()

    def test_no_locally_staged_datasets_skips_namelist_access(
        self, stub_romssimulation
    ):
        """When no input dataset is staged locally, the namelist is never
        consulted (avoiding a spurious failure when it isn't staged either).
        """
        sim = stub_romssimulation
        dataset = mock.MagicMock(spec=ROMSInputDataset, exists_locally=False)
        with (
            mock.patch.object(ROMSSimulation, "_read_raw_namelist") as mock_read,
            mock.patch.object(
                ROMSSimulation, "input_datasets", new_callable=mock.PropertyMock
            ) as mock_input_datasets,
        ):
            mock_input_datasets.return_value = [dataset]
            sim._validate_reference_dates()

        mock_read.assert_not_called()

    def test_mismatches_across_datasets_reported_together(self, stub_romssimulation):
        """Every mismatching dataset is collected into a single `ValueError`,
        rather than raising on the first one found.
        """
        sim = stub_romssimulation

        matching = mock.MagicMock(
            spec=ROMSInputDataset,
            exists_locally=True,
            read_model_reference_date=mock.Mock(
                return_value=self._recorded(datetime(1995, 1, 1))
            ),
            source=mock.Mock(location="/data/matching.nc"),
        )
        bad_1 = mock.MagicMock(
            spec=ROMSInputDataset,
            exists_locally=True,
            read_model_reference_date=mock.Mock(
                return_value=self._recorded(datetime(1990, 3, 15))
            ),
            source=mock.Mock(location="/data/bad_1.nc"),
        )
        bad_2 = mock.MagicMock(
            spec=ROMSInputDataset,
            exists_locally=True,
            read_model_reference_date=mock.Mock(
                return_value=self._recorded(datetime(2000, 6, 1))
            ),
            source=mock.Mock(location="/data/bad_2.nc"),
        )
        no_metadata = mock.MagicMock(
            spec=ROMSInputDataset,
            exists_locally=True,
            read_model_reference_date=mock.Mock(return_value=None),
        )
        unstaged = mock.MagicMock(spec=ROMSInputDataset, exists_locally=False)

        patch_read, patch_layer = self._patch_namelist([1995, 1, 1])
        with (
            patch_read,
            patch_layer,
            mock.patch.object(
                ROMSSimulation, "input_datasets", new_callable=mock.PropertyMock
            ) as mock_input_datasets,
        ):
            mock_input_datasets.return_value = [
                matching,
                bad_1,
                bad_2,
                no_metadata,
                unstaged,
            ]
            with pytest.raises(
                ValueError, match="namelist reference_date must match"
            ) as exc_info:
                sim._validate_reference_dates()

        message = str(exc_info.value)
        assert "/data/bad_1.nc" in message
        assert "/data/bad_2.nc" in message
        assert "/data/matching.nc" not in message

    def test_use_pio_path_is_also_checked(self, stub_romssimulation):
        """`pre_run`'s early-return `use_pio` path still runs the reference-date
        check, since it's called before the `use_pio` branch.
        """
        sim = stub_romssimulation
        sim.use_pio = True

        bad = mock.MagicMock(
            spec=ROMSInputDataset,
            exists_locally=True,
            read_model_reference_date=mock.Mock(
                return_value=self._recorded(datetime(1990, 3, 15))
            ),
            source=mock.Mock(location="/data/bad.nc"),
        )
        patch_read, patch_layer = self._patch_namelist([1995, 1, 1])
        with (
            patch_read,
            patch_layer,
            mock.patch.object(
                ROMSSimulation, "input_datasets", new_callable=mock.PropertyMock
            ) as mock_input_datasets,
            mock.patch.object(ROMSSimulation, "_validate_pio_inputs"),
        ):
            mock_input_datasets.return_value = [bad]
            with pytest.raises(ValueError, match="namelist reference_date must match"):
                sim.pre_run()

    def test_cyclic_dataset_different_year_jan1_passes(self, stub_romssimulation):
        """A cyclic (climatological) dataset recorded against Jan 1 of a
        different year than the namelist reference date still passes: only
        the day-of-year offset has to match.
        """
        sim = stub_romssimulation

        dataset = mock.MagicMock(
            spec=ROMSInputDataset,
            exists_locally=True,
            read_model_reference_date=mock.Mock(
                return_value=self._recorded(datetime(2000, 1, 1), cyclic=True)
            ),
        )
        patch_read, patch_layer = self._patch_namelist([1995, 1, 1])
        with (
            patch_read,
            patch_layer,
            mock.patch.object(
                ROMSSimulation, "input_datasets", new_callable=mock.PropertyMock
            ) as mock_input_datasets,
        ):
            mock_input_datasets.return_value = [dataset]
            sim._validate_reference_dates()

    def test_cyclic_dataset_mismatched_day_of_year_reports_climatology_note(
        self, stub_romssimulation
    ):
        """A cyclic dataset whose day-of-year offset does not match the
        namelist reference date is still reported, with wording that calls
        out the climatological nature of the mismatch.
        """
        sim = stub_romssimulation

        dataset = mock.MagicMock(
            spec=ROMSInputDataset,
            exists_locally=True,
            read_model_reference_date=mock.Mock(
                return_value=self._recorded(datetime(2000, 7, 1), cyclic=True)
            ),
            source=mock.Mock(location="/data/climatology.nc"),
        )
        patch_read, patch_layer = self._patch_namelist([1995, 1, 1])
        with (
            patch_read,
            patch_layer,
            mock.patch.object(
                ROMSSimulation, "input_datasets", new_callable=mock.PropertyMock
            ) as mock_input_datasets,
        ):
            mock_input_datasets.return_value = [dataset]
            with pytest.raises(ValueError, match="climatological file") as exc_info:
                sim._validate_reference_dates()

        assert "/data/climatology.nc" in str(exc_info.value)

    @mock.patch("cstar.roms.simulation.namelist_schema_for_ref")
    def test_does_not_require_partitioned_dataset_paths(
        self,
        mock_schema_for_ref,
        stub_romssimulation,
        stageddatacollection_remote_files,
    ):
        """Regression test: unlike `roms_runtime_settings`, reading the
        namelist reference date must not touch `path_for_roms` (which raises
        `FileNotFoundError` until datasets are partitioned) -- this check has
        to run before partitioning. `model_grid`/`initial_conditions` are left
        genuinely unpartitioned here (no `path_for_roms` mock), so a
        regression that re-couples this to `roms_runtime_settings` would fail
        this test the same way it fails in production.
        """
        sim = stub_romssimulation
        sim.runtime_code._working_copy = stageddatacollection_remote_files()
        mock_schema_for_ref.return_value.read.side_effect = lambda _: (
            _REAL_NAMELIST_READ(EXAMPLE_NAMELIST)
        )

        dataset = mock.MagicMock(
            spec=ROMSInputDataset,
            exists_locally=True,
            read_model_reference_date=mock.Mock(
                return_value=self._recorded(datetime(2005, 6, 15))
            ),
        )
        with mock.patch.object(
            ROMSSimulation, "input_datasets", new_callable=mock.PropertyMock
        ) as mock_input_datasets:
            mock_input_datasets.return_value = [dataset]
            # The fixture namelist's reference_date is 2005, 6, 15 -- matches.
            sim._validate_reference_dates()


class TestValidateCarbonateSensitivityInputs:
    """Tests for `ROMSSimulation._validate_carbonate_sensitivity_inputs`.

    The cppdef scan and the raw namelist read are patched; the namelist is a
    real `RomsNamelistV0_9_0` so `namelist_overrides` layer on it for real.
    """

    @staticmethod
    def _patches(cdr_lite: bool, nml: Any) -> tuple[Any, Any]:
        """Patch the staged-cppdefs scan and the raw namelist read."""
        return (
            mock.patch.object(
                ROMSSimulation,
                "_active_cppdefs_for_precheck",
                return_value={"cdr_lite": cdr_lite},
            ),
            mock.patch.object(
                ROMSSimulation,
                "_read_raw_namelist",
                return_value=(nml, type(nml), "0.9.0"),
            ),
        )

    @staticmethod
    def _nml(online: bool = False) -> RomsNamelistV0_9_0:
        """A 0.9.0 namelist with the given online carbonate sensitivity setting."""
        nml = RomsNamelistV0_9_0.read(EXAMPLE_NAMELIST_V0_9_0)
        nml.cdr_lite_settings.cdr_online_carbonate_sensitivity = online
        return nml

    @staticmethod
    def _staged(
        dataset_cls: type[ROMSInputDataset],
        tmp_path: Path,
        name: str,
        variables: tuple[str, ...],
    ) -> ROMSInputDataset:
        """Stage a real tiny netCDF file holding `variables` as a `dataset_cls`."""
        source = tmp_path / "source" / name
        source.parent.mkdir(exist_ok=True)
        xr.Dataset({v: ("x", np.zeros(2)) for v in variables}).to_netcdf(source)
        dataset = dataset_cls(location=str(source))
        dataset.get(tmp_path / "staged")
        return dataset

    def _validate(self, sim: ROMSSimulation) -> None:
        """Run the check on `sim` with `CDR_LITE` defined and online mode off."""
        patch_cppdefs, patch_read = self._patches(True, self._nml())
        with patch_cppdefs, patch_read:
            sim._validate_carbonate_sensitivity_inputs()

    def test_cdr_lite_off_checks_nothing(self, stub_romssimulation):
        """Without `CDR_LITE` in the build, the namelist is not even read and
        no datasets are required.
        """
        sim = stub_romssimulation
        sim.carbonate_sensitivity = []
        patch_cppdefs, patch_read = self._patches(False, self._nml())
        with patch_cppdefs, patch_read as mock_read:
            sim._validate_carbonate_sensitivity_inputs()

        mock_read.assert_not_called()

    def test_unstaged_cppdefs_checks_nothing(self, stub_romssimulation):
        """An unstaged `cppdefs.opt` (empty scan) is treated as `CDR_LITE` off."""
        sim = stub_romssimulation
        sim.carbonate_sensitivity = []
        with (
            mock.patch.object(
                ROMSSimulation, "_active_cppdefs_for_precheck", return_value={}
            ),
            mock.patch.object(ROMSSimulation, "_read_raw_namelist") as mock_read,
        ):
            sim._validate_carbonate_sensitivity_inputs()

        mock_read.assert_not_called()

    def test_online_sensitivities_need_no_datasets(self, stub_romssimulation):
        """With `cdr_online_carbonate_sensitivity` on, ROMS computes the
        sensitivities itself, so nothing has to be supplied.
        """
        sim = stub_romssimulation
        sim.carbonate_sensitivity = []
        patch_cppdefs, patch_read = self._patches(True, self._nml(online=True))
        with patch_cppdefs, patch_read:
            sim._validate_carbonate_sensitivity_inputs()

    def test_override_enabling_online_mode_is_honored(self, stub_romssimulation):
        """An online setting made through `namelist_overrides` (not in the
        namelist file) counts: the check reads the effective value.
        """
        sim = stub_romssimulation
        sim.carbonate_sensitivity = []
        sim.namelist_overrides = {
            "cdr_lite_settings": {"cdr_online_carbonate_sensitivity": True}
        }
        patch_cppdefs, patch_read = self._patches(True, self._nml(online=False))
        with patch_cppdefs, patch_read:
            sim._validate_carbonate_sensitivity_inputs()

        sim.namelist_overrides = {}
        with (
            patch_cppdefs,
            patch_read,
            pytest.raises(ValueError, match="carbonate-sensitivity-from"),
        ):
            sim._validate_carbonate_sensitivity_inputs()

    def test_schema_without_cdr_lite_group_counts_as_online_off(
        self, stub_romssimulation
    ):
        """A namelist schema that predates `&CDR_LITE_SETTINGS` cannot compute
        the sensitivities online, so datasets are required.
        """
        sim = stub_romssimulation
        sim.carbonate_sensitivity = []
        nml = RomsNamelistV0_6_0.read(EXAMPLE_NAMELIST_V0_6_0)
        patch_cppdefs, patch_read = self._patches(True, nml)
        with (
            patch_cppdefs,
            patch_read,
            pytest.raises(ValueError, match="carbonate-sensitivity-from"),
        ):
            sim._validate_carbonate_sensitivity_inputs()

    def test_offline_without_any_files_names_both_ways_to_supply_them(
        self, stub_romssimulation
    ):
        """With no staged forcing files at all, every variable is missing and
        the error names the blueprint key and the workplan directive that can
        supply them, plus the remedy for old `_cdrgas` files.
        """
        sim = stub_romssimulation
        sim.carbonate_sensitivity = []
        patch_cppdefs, patch_read = self._patches(True, self._nml())
        with (
            patch_cppdefs,
            patch_read,
            pytest.raises(ValueError, match="no forcing file provides") as exc_info,
        ):
            sim._validate_carbonate_sensitivity_inputs()

        message = str(exc_info.value)
        for name in CARBONATE_SENSITIVITY_VARIABLES:
            assert name in message
        assert "no staged files" in message
        assert "forcing.carbonate_sensitivity" in message
        assert "carbonate-sensitivity-from" in message
        assert CARBONATE_SENSITIVITY_REMEDY in message

    def test_unstaged_datasets_are_not_read(self, stub_romssimulation):
        """Configured datasets that are not staged locally are skipped rather
        than read, and the error does not claim to have searched them.
        """
        sim = stub_romssimulation
        assert sim.carbonate_sensitivity
        patch_cppdefs, patch_read = self._patches(True, self._nml())
        with (
            patch_cppdefs,
            patch_read,
            mock.patch(
                "cstar.roms.simulation.missing_carbonate_sensitivity_variables"
            ) as mock_missing,
            pytest.raises(ValueError, match="no forcing file provides") as exc_info,
        ):
            sim._validate_carbonate_sensitivity_inputs()

        mock_missing.assert_not_called()
        message = str(exc_info.value)
        assert "no staged files" in message
        # the sensitivities are configured, so only the remedy is offered
        assert "carbonate-sensitivity-from" not in message
        assert CARBONATE_SENSITIVITY_REMEDY in message

    def test_carbonate_dataset_with_every_variable_passes(
        self, stub_romssimulation, tmp_path
    ):
        """A `carbonate_sensitivity` file carrying all four variables satisfies
        the check.
        """
        sim = stub_romssimulation
        sim.carbonate_sensitivity = [
            self._staged(
                ROMSCarbonateSensitivity,
                tmp_path,
                "output_cdrgas.nc",
                CARBONATE_SENSITIVITY_VARIABLES,
            )
        ]
        self._validate(sim)

    @pytest.mark.parametrize(
        "attr, dataset_cls",
        [
            pytest.param("surface_forcing", ROMSSurfaceForcing, id="surface"),
            pytest.param(
                "forcing_corrections", ROMSForcingCorrections, id="corrections"
            ),
            pytest.param("boundary_forcing", ROMSBoundaryForcing, id="boundary"),
        ],
    )
    def test_variables_may_come_from_any_forcing_file(
        self, attr, dataset_cls, stub_romssimulation, tmp_path
    ):
        """ROMS reads the variables by name from every file in `frcfiles`, so
        a schema-3.1.0-era blueprint supplying them only through another
        forcing dataset (no `carbonate_sensitivity`) must still pass.
        """
        sim = stub_romssimulation
        sim.carbonate_sensitivity = []
        setattr(
            sim,
            attr,
            [
                self._staged(
                    dataset_cls,
                    tmp_path,
                    "forcing.nc",
                    ("sustr", *CARBONATE_SENSITIVITY_VARIABLES),
                )
            ],
        )
        self._validate(sim)

    def test_variables_may_be_split_across_files(self, stub_romssimulation, tmp_path):
        """The check takes the union over files: some variables from a surface
        forcing file and the rest from a carbonate sensitivity file are enough.
        """
        sim = stub_romssimulation
        sim.surface_forcing = [
            self._staged(
                ROMSSurfaceForcing,
                tmp_path,
                "surface.nc",
                ("ddic_dco2", "ddic_dco2_time"),
            )
        ]
        sim.carbonate_sensitivity = [
            self._staged(
                ROMSCarbonateSensitivity,
                tmp_path,
                "output_cdrgas.nc",
                ("ddic_dalk", "ddic_dalk_time"),
            )
        ]
        self._validate(sim)

    def test_variables_in_no_file_are_all_reported(self, stub_romssimulation, tmp_path):
        """When no searched file carries them, the error names every missing
        variable and the files searched, and points at the directive since no
        `carbonate_sensitivity` is configured.
        """
        sim = stub_romssimulation
        sim.carbonate_sensitivity = []
        sim.surface_forcing = [
            self._staged(ROMSSurfaceForcing, tmp_path, "surface.nc", ("sustr",))
        ]
        patch_cppdefs, patch_read = self._patches(True, self._nml())
        with (
            patch_cppdefs,
            patch_read,
            pytest.raises(ValueError, match="no forcing file provides") as exc_info,
        ):
            sim._validate_carbonate_sensitivity_inputs()

        message = str(exc_info.value)
        assert (
            f"provides {', '.join(CARBONATE_SENSITIVITY_VARIABLES)} (searched: "
            "surface.nc)" in message
        )
        assert "forcing.carbonate_sensitivity" in message
        assert "carbonate-sensitivity-from" in message
        assert CARBONATE_SENSITIVITY_REMEDY in message

    def test_only_each_datasets_first_file_is_read(self, stub_romssimulation, tmp_path):
        """Only the first file of each dataset gets a header read, however many
        files back it.
        """
        sim = stub_romssimulation
        sim.carbonate_sensitivity = []
        surface = self._staged(ROMSSurfaceForcing, tmp_path, "first.nc", ("sustr",))
        complete = tmp_path / "second.nc"
        xr.Dataset(
            {v: ("x", np.zeros(2)) for v in CARBONATE_SENSITIVITY_VARIABLES}
        ).to_netcdf(complete)
        first = surface._working_copy_files()[0]
        sim.surface_forcing = [surface]

        patch_cppdefs, patch_read = self._patches(True, self._nml())
        with (
            patch_cppdefs,
            patch_read,
            mock.patch.object(
                ROMSSurfaceForcing,
                "_working_copy_files",
                return_value=[first, complete],
            ),
            mock.patch(
                "cstar.roms.simulation.missing_carbonate_sensitivity_variables",
                wraps=missing_carbonate_sensitivity_variables,
            ) as mock_missing,
            pytest.raises(ValueError, match="no forcing file provides"),
        ):
            sim._validate_carbonate_sensitivity_inputs()

        mock_missing.assert_called_once_with(first)

    def test_files_missing_only_the_time_variables(self, stub_romssimulation, tmp_path):
        """A staged `_cdrgas` file without the forcing time variables (ucla-roms
        0.9.1 and earlier) is rejected, listing exactly those variables and
        naming the file searched.
        """
        sim = stub_romssimulation
        sim.carbonate_sensitivity = [
            self._staged(
                ROMSCarbonateSensitivity,
                tmp_path,
                "output_cdrgas.nc",
                ("ddic_dco2", "ddic_dalk", "ocean_time"),
            )
        ]
        patch_cppdefs, patch_read = self._patches(True, self._nml())
        with (
            patch_cppdefs,
            patch_read,
            pytest.raises(ValueError, match="no forcing file provides") as exc_info,
        ):
            sim._validate_carbonate_sensitivity_inputs()

        message = str(exc_info.value)
        assert (
            "provides ddic_dco2_time, ddic_dalk_time (searched: output_cdrgas.nc)"
            in (message)
        )
        # the sensitivities are configured, so the directive is not suggested
        assert "carbonate-sensitivity-from" not in message
        assert "0.9.1" in message

    def test_forcing_datasets_match_the_frcfiles_datasets(self, stub_romssimulation):
        """`_forcing_datasets` lists exactly the datasets whose files make up
        `frcfiles`, skipping the unset optional ones.
        """
        sim = stub_romssimulation
        sim.tidal_forcing = None
        assert sim._forcing_datasets == [
            sim.river_forcing,
            *sim.surface_forcing,
            *sim.boundary_forcing,
            *sim.forcing_corrections,
            *sim.carbonate_sensitivity,
        ]

    @pytest.mark.parametrize("use_pio", [False, True])
    @mock.patch.object(ROMSInputDataset, "partition")
    @mock.patch.object(ROMSSimulation, "_validate_pio_inputs")
    @mock.patch.object(ROMSSimulation, "_validate_reference_dates")
    def test_pre_run_runs_the_check(
        self,
        mock_validate_reference_dates,
        mock_validate_pio,
        mock_partition,
        use_pio,
        stub_romssimulation,
    ):
        """`pre_run` runs the check with and without `use_pio`, before either
        the PIO input check or any partitioning.
        """
        sim = stub_romssimulation
        sim.use_pio = use_pio
        with (
            mock.patch.object(
                ROMSSimulation,
                "_validate_carbonate_sensitivity_inputs",
                side_effect=ValueError("no sensitivities"),
            ) as mock_validate,
            pytest.raises(ValueError, match="no sensitivities"),
        ):
            sim.pre_run()

        mock_validate.assert_called_once_with()
        mock_validate_pio.assert_not_called()
        mock_partition.assert_not_called()


class TestValidateRiverCount:
    """Tests for `ROMSSimulation._validate_river_count`.

    The raw namelist read is patched; the namelist is a real
    `RomsNamelistV0_9_0` so `namelist_overrides` layer on it for real, and the
    river file is a tiny real netCDF file.
    """

    @staticmethod
    def _nml(
        nriv: int, river_source: bool = True, river_analytical: bool = False
    ) -> RomsNamelistV0_9_0:
        nml = RomsNamelistV0_9_0.read(EXAMPLE_NAMELIST_V0_9_0)
        nml.river_frc_settings.nriv = nriv
        nml.river_frc_settings.river_source = river_source
        nml.river_frc_settings.river_analytical = river_analytical
        return nml

    @staticmethod
    def _staged_river(tmp_path: Path, dims: dict[str, int]) -> ROMSRiverForcing:
        """Stage a tiny netCDF file with dimensions `dims` as the river forcing."""
        source = tmp_path / "source" / "rivers.nc"
        source.parent.mkdir(exist_ok=True)
        xr.Dataset(
            {f"v_{name}": (name, np.zeros(size)) for name, size in dims.items()}
        ).to_netcdf(source)
        dataset = ROMSRiverForcing(location=str(source))
        dataset.get(tmp_path / "staged")
        return dataset

    def _validate(self, sim: ROMSSimulation, nml: Any) -> None:
        with mock.patch.object(
            ROMSSimulation,
            "_read_raw_namelist",
            return_value=(nml, type(nml), "0.9.0"),
        ):
            sim._validate_river_count()

    def test_matching_count_passes(self, stub_romssimulation, tmp_path):
        sim = stub_romssimulation
        sim.river_forcing = self._staged_river(tmp_path, {"nriver": 3})
        self._validate(sim, self._nml(3))

    @pytest.mark.parametrize(("nriv", "in_file"), [(5, 3), (2, 3)])
    def test_mismatch_names_both_counts(
        self, stub_romssimulation, tmp_path, nriv, in_file
    ):
        sim = stub_romssimulation
        sim.river_forcing = self._staged_river(tmp_path, {"nriver": in_file})
        with pytest.raises(ValueError, match="does not match") as exc_info:
            self._validate(sim, self._nml(nriv))

        message = str(exc_info.value)
        assert f"rivers.nc holds {in_file} rivers" in message
        assert f"river_frc_settings.nriv is {nriv}" in message
        assert "Start+count exceeds dimension bound" in message
        assert "silently leaves the rest out" in message
        assert "namelist_overrides" in message

    def test_override_of_nriv_is_honored(self, stub_romssimulation, tmp_path):
        sim = stub_romssimulation
        sim.river_forcing = self._staged_river(tmp_path, {"nriver": 3})
        sim.namelist_overrides = {"river_frc_settings": {"nriv": 3}}
        self._validate(sim, self._nml(5))

    def test_rivers_off_checks_nothing(self, stub_romssimulation, tmp_path):
        sim = stub_romssimulation
        sim.river_forcing = self._staged_river(tmp_path, {"nriver": 3})
        self._validate(sim, self._nml(7, river_source=False))

    def test_analytical_rivers_check_nothing(self, stub_romssimulation, tmp_path):
        sim = stub_romssimulation
        sim.river_forcing = self._staged_river(tmp_path, {"nriver": 3})
        self._validate(sim, self._nml(7, river_analytical=True))

    def test_no_river_forcing_checks_nothing(self, stub_romssimulation):
        sim = stub_romssimulation
        sim.river_forcing = None
        with mock.patch.object(ROMSSimulation, "_read_raw_namelist") as mock_read:
            sim._validate_river_count()

        mock_read.assert_not_called()

    def test_unstaged_river_forcing_checks_nothing(self, stub_romssimulation, tmp_path):
        sim = stub_romssimulation
        source = tmp_path / "r.nc"
        xr.Dataset({"v": ("nriver", np.zeros(2))}).to_netcdf(source)
        sim.river_forcing = ROMSRiverForcing(location=str(source))
        with mock.patch.object(ROMSSimulation, "_read_raw_namelist") as mock_read:
            sim._validate_river_count()

        mock_read.assert_not_called()

    def test_file_without_nriver_dimension_is_refused(
        self, stub_romssimulation, tmp_path
    ):
        sim = stub_romssimulation
        sim.river_forcing = self._staged_river(tmp_path, {"river": 3})
        with pytest.raises(ValueError, match="has no nriver dimension"):
            self._validate(sim, self._nml(3))

    def test_pre_run_runs_the_check(self, stub_romssimulation):
        """`pre_run` runs the check (the other pre-run checks are patched out)."""
        sim = stub_romssimulation
        with (
            mock.patch.object(ROMSSimulation, "_validate_reference_dates"),
            mock.patch.object(ROMSSimulation, "_validate_carbonate_sensitivity_inputs"),
            mock.patch.object(
                ROMSSimulation,
                "_validate_river_count",
                side_effect=ValueError("river count"),
            ) as mock_validate,
            pytest.raises(ValueError, match="river count"),
        ):
            sim.pre_run()

        mock_validate.assert_called_once_with()


class TestValidateNestingPrefixes:
    """Tests for `ROMSSimulation._validate_nesting_prefixes`, on tiny real
    nesting files.
    """

    @staticmethod
    def _staged_nesting(tmp_path: Path, prefix: str) -> ROMSNestingInfo:
        source = tmp_path / "source" / f"{prefix}.nc"
        source.parent.mkdir(exist_ok=True)
        xr.Dataset(
            {f"{prefix}_south_r": (("two", f"{prefix}_xi_rho"), np.zeros((2, 3)))}
        ).to_netcdf(source)
        dataset = ROMSNestingInfo(location=str(source))
        dataset.get(tmp_path / "staged")
        return dataset

    def test_prefix_matching_the_key_passes(self, stub_romssimulation, tmp_path):
        sim = stub_romssimulation
        sim.use_pio = False
        sim.nesting_info = {"north": self._staged_nesting(tmp_path, "north")}
        sim._validate_nesting_prefixes()

    def test_other_prefix_is_refused(self, stub_romssimulation, tmp_path):
        sim = stub_romssimulation
        sim.use_pio = False
        sim.nesting_info = {"north": self._staged_nesting(tmp_path, "child")}
        with pytest.raises(ValueError, match="keyed 'north'.*named child_"):
            sim._validate_nesting_prefixes()

    def test_parallel_io_checks_nothing(self, stub_romssimulation, tmp_path):
        sim = stub_romssimulation
        sim.use_pio = True
        sim.nesting_info = {"north": self._staged_nesting(tmp_path, "child")}
        sim._validate_nesting_prefixes()


class TestAttach:
    """Tests for `ROMSSimulation.attach()`.

    `attach()` resumes a simulation from a previously staged, built, and
    (for non-PIO simulations) partitioned working directory -- the
    counterpart of calling `setup()`, `build()`, and `pre_run()` in
    sequence -- without staging, cloning, compiling, or partitioning
    anything itself.
    """

    @staticmethod
    def _stage_additional_code(
        additional_code: AdditionalCode, target_dir: Path
    ) -> None:
        """Write a placeholder file for every source `additional_code` expects."""
        target_dir.mkdir(parents=True, exist_ok=True)
        for f in additional_code.source:
            (target_dir / f.basename).write_text("x")

    @staticmethod
    def _stage_input_dataset(
        input_datasets_dir: Path, inp: ROMSInputDataset, np_xi: int, np_eta: int
    ) -> Path:
        """Write a placeholder file (and, if partitionable, its partition
        pieces) for `inp` under `input_datasets_dir`.
        """
        input_datasets_dir.mkdir(parents=True, exist_ok=True)
        path = input_datasets_dir / inp.source.basename
        path.write_text("x")
        if inp.partitionable:
            n_partitions = np_xi * np_eta
            for i in range(n_partitions):
                piece = Path(
                    f"{path.with_suffix('')}{ROMSPartitioning.suffix(i, n_partitions)}"
                )
                piece.write_text("x")
        return path

    @mock.patch("cstar.roms.simulation.verify_roms_linkage")
    @mock.patch.object(ROMSExternalCodeBase, "attach")
    @mock.patch.object(MARBLExternalCodeBase, "attach")
    @mock.patch.object(
        ROMSExternalCodeBase,
        "is_configured",
        new_callable=mock.PropertyMock,
        return_value=True,
    )
    @mock.patch.object(
        MARBLExternalCodeBase,
        "is_configured",
        new_callable=mock.PropertyMock,
        return_value=True,
    )
    @mock.patch.object(
        AdditionalCode,
        "exists_locally",
        new_callable=mock.PropertyMock,
        return_value=True,
    )
    @mock.patch.object(
        InputDataset,
        "exists_locally",
        new_callable=mock.PropertyMock,
        return_value=True,
    )
    @mock.patch.object(ROMSInputDataset, "get")
    @mock.patch.object(ROMSInputDataset, "partition")
    def test_attach_happy_path(
        self,
        mock_partition,
        mock_get,
        mock_input_exists,
        mock_additionalcode_exists,
        mock_marbl_configured,
        mock_roms_configured,
        mock_marbl_attach,
        mock_roms_attach,
        mock_verify_linkage,
        stub_romssimulation: ROMSSimulation,
    ):
        """A fully staged, built, and partitioned working directory is
        adopted without staging, cloning, compiling, or partitioning
        anything, and leaves the simulation `is_setup`.
        """
        sim = stub_romssimulation
        assert sim.compile_time_code
        assert sim.marbl_codebase
        assert sim.discretization.n_procs_x is not None
        assert sim.discretization.n_procs_y is not None
        self._stage_additional_code(
            sim.compile_time_code, sim.fs_manager.compile_time_code_dir
        )
        self._stage_additional_code(sim.runtime_code, sim.fs_manager.runtime_code_dir)

        np_xi, np_eta = sim.discretization.n_procs_x, sim.discretization.n_procs_y
        for inp in sim.input_datasets:
            self._stage_input_dataset(
                sim.fs_manager.input_datasets_dir, inp, np_xi, np_eta
            )

        exe_path = sim.fs_manager.compile_time_code_dir / "roms"
        exe_path.write_text("a compiled binary")

        sim.attach()

        mock_roms_attach.assert_called_once_with(
            sim.fs_manager.codebase_subdir(sim.codebase.key)
        )
        mock_marbl_attach.assert_called_once_with(
            sim.fs_manager.codebase_subdir(sim.marbl_codebase.key)
        )
        mock_verify_linkage.assert_called_once_with(exe_path)
        mock_get.assert_not_called()
        mock_partition.assert_not_called()

        assert sim.exe_path == exe_path
        assert sim._exe_hash is not None
        assert sim.is_setup is True

    @pytest.fixture
    def adopted_step(
        self, stub_romssimulation: ROMSSimulation, monkeypatch: pytest.MonkeyPatch
    ) -> Iterator[ROMSSimulation]:
        """A staged step that adopted its build: no checkouts, an executable, a
        record naming the cache as its origin, and the runtime tools.
        """
        sim = stub_romssimulation
        assert sim.compile_time_code
        self._stage_additional_code(
            sim.compile_time_code, sim.fs_manager.compile_time_code_dir
        )
        self._stage_additional_code(sim.runtime_code, sim.fs_manager.runtime_code_dir)
        assert sim.discretization.n_procs_x is not None
        assert sim.discretization.n_procs_y is not None
        for inp in sim.input_datasets:
            self._stage_input_dataset(
                sim.fs_manager.input_datasets_dir,
                inp,
                sim.discretization.n_procs_x,
                sim.discretization.n_procs_y,
            )
        build_dir = sim.fs_manager.compile_time_code_dir
        (build_dir / "roms").write_text("a compiled binary")
        tools_dir = build_dir / ADOPTED_TOOLS_DIR_NAME
        tools_dir.mkdir()
        for tool in RUNTIME_TOOLS:
            (tools_dir / tool).write_text(tool)
        (build_dir / BUILD_RECORD_NAME).write_text(
            json.dumps(
                {
                    BUILD_ORIGIN_ENTRY: "cache",
                    BUILD_IDENTITY_ENTRY: "identity",
                }
            )
        )
        monkeypatch.setenv("PATH", "/usr/bin")
        with (
            mock.patch("cstar.roms.simulation.verify_roms_linkage"),
            mock.patch.object(ROMSExternalCodeBase, "attach") as roms_attach,
            mock.patch.object(MARBLExternalCodeBase, "attach") as marbl_attach,
            mock.patch.object(ROMSInputDataset, "get"),
            mock.patch.object(ROMSInputDataset, "partition"),
            mock.patch.object(
                AdditionalCode,
                "exists_locally",
                new_callable=mock.PropertyMock,
                return_value=True,
            ),
            mock.patch.object(
                InputDataset,
                "exists_locally",
                new_callable=mock.PropertyMock,
                return_value=True,
            ),
        ):
            sim.codebase_attach_mocks = (roms_attach, marbl_attach)  # type: ignore[attr-defined]
            yield sim

    def test_attach_of_an_adopted_step_needs_no_checkouts(
        self, adopted_step: ROMSSimulation
    ):
        """A step whose build came from the cache resumes without codebases and puts
        its own tools on the path.
        """
        sim = adopted_step
        build_dir = sim.fs_manager.compile_time_code_dir
        digest = mock.Mock(**{"digest.return_value": "identity"})

        with mock.patch.object(sim, "_build_identity", return_value=digest):
            sim.attach()

        for attach in sim.codebase_attach_mocks:  # type: ignore[attr-defined]
            attach.assert_not_called()
        assert sim.exe_path == build_dir / "roms"
        assert os.environ["PATH"].split(os.pathsep)[0] == str(
            build_dir / ADOPTED_TOOLS_DIR_NAME
        )

    def test_attach_of_an_adopted_step_refuses_another_identity(
        self, adopted_step: ROMSSimulation
    ):
        """A build made for other code or settings than the blueprint names is a problem."""
        digest = mock.Mock(**{"digest.return_value": "another"})

        with (
            mock.patch.object(adopted_step, "_build_identity", return_value=digest),
            pytest.raises(CstarExpectationFailed, match="other code or build settings"),
        ):
            adopted_step.attach()

    def test_attach_of_an_adopted_step_refuses_a_missing_tool(
        self, adopted_step: ROMSSimulation
    ):
        """A tool missing from the step's tools directory is a problem."""
        tool = adopted_step.fs_manager.compile_time_code_dir / "tools" / "ncjoin"
        tool.unlink()
        digest = mock.Mock(**{"digest.return_value": "identity"})

        with (
            mock.patch.object(adopted_step, "_build_identity", return_value=digest),
            pytest.raises(CstarExpectationFailed, match="ncjoin"),
        ):
            adopted_step.attach()

    def test_attach_of_a_compiled_step_attaches_its_codebases(
        self, adopted_step: ROMSSimulation
    ):
        """A record that says the step compiled its own build keeps the codebase checks."""
        record = adopted_step.fs_manager.compile_time_code_dir / BUILD_RECORD_NAME
        record.write_text(json.dumps({BUILD_ORIGIN_ENTRY: "compiled"}))

        adopted_step.attach()

        for attach in adopted_step.codebase_attach_mocks:  # type: ignore[attr-defined]
            attach.assert_called_once()

    @mock.patch.object(ROMSExternalCodeBase, "attach")
    @mock.patch.object(MARBLExternalCodeBase, "attach")
    @mock.patch.object(ROMSInputDataset, "get")
    @mock.patch.object(ROMSInputDataset, "partition")
    def test_attach_raises_once_naming_every_missing_component(
        self,
        mock_partition,
        mock_get,
        mock_marbl_attach,
        mock_roms_attach,
        stub_romssimulation: ROMSSimulation,
    ):
        """A missing executable and a missing, unstageable input dataset are
        both reported by a single `CstarExpectationFailed`, and nothing is
        partitioned.
        """
        sim = stub_romssimulation
        assert sim.compile_time_code
        assert sim.tidal_forcing
        assert sim.discretization.n_procs_x is not None
        assert sim.discretization.n_procs_y is not None
        self._stage_additional_code(
            sim.compile_time_code, sim.fs_manager.compile_time_code_dir
        )
        self._stage_additional_code(sim.runtime_code, sim.fs_manager.runtime_code_dir)

        np_xi, np_eta = sim.discretization.n_procs_x, sim.discretization.n_procs_y
        for inp in sim.input_datasets:
            if inp is sim.tidal_forcing:
                continue  # deliberately left un-staged
            self._stage_input_dataset(
                sim.fs_manager.input_datasets_dir, inp, np_xi, np_eta
            )

        # tidal_forcing has no local file and cannot be fetched either -- it
        # is genuinely missing, not merely unstaged
        mock_get.side_effect = FileNotFoundError(
            f"cannot stage {sim.tidal_forcing.source.location}"
        )

        # exe_path is never created -- compile_time_code.working_copy exists
        # but the compiled binary itself does not
        exe_path = sim.fs_manager.compile_time_code_dir / "roms"

        with pytest.raises(CstarExpectationFailed) as exc_info:
            sim.attach()

        msg = str(exc_info.value)
        assert str(exe_path) in msg
        assert sim.tidal_forcing.source.location in msg
        # the advice to clobber warns what it deletes for a non-ParallelIO step
        assert not sim.use_pio
        assert f"--clobber deletes {sim.fs_manager.output_dir}" in msg
        assert f"{sim.fs_manager.temp_output_dir}, which holds its unjoined" in msg
        assert "restart pieces; move them aside first" in msg
        mock_partition.assert_not_called()

    @mock.patch.object(ROMSExternalCodeBase, "attach")
    @mock.patch.object(MARBLExternalCodeBase, "attach")
    @mock.patch.object(ROMSInputDataset, "get")
    @mock.patch.object(ROMSInputDataset, "partition")
    @mock.patch("cstar.roms.simulation.verify_roms_linkage")
    def test_attach_stages_and_partitions_missing_initial_conditions(
        self,
        mock_verify_linkage,
        mock_partition,
        mock_get,
        mock_marbl_attach,
        mock_roms_attach,
        stub_romssimulation: ROMSSimulation,
        caplog: pytest.LogCaptureFixture,
    ):
        """A restart file that a resumed run's `initial_conditions` points at
        (never staged the way `setup()` would have) is fetched with `get()`
        and partitioned with `partition()`, exactly as `setup()` and
        `pre_run()` would have -- while every other dataset is merely
        adopted with `attach_partitions()`.
        """
        sim = stub_romssimulation
        assert sim.compile_time_code
        assert sim.initial_conditions
        assert sim.discretization.n_procs_x is not None
        assert sim.discretization.n_procs_y is not None
        self._stage_additional_code(
            sim.compile_time_code, sim.fs_manager.compile_time_code_dir
        )
        self._stage_additional_code(sim.runtime_code, sim.fs_manager.runtime_code_dir)

        np_xi, np_eta = sim.discretization.n_procs_x, sim.discretization.n_procs_y
        for inp in sim.input_datasets:
            if inp is sim.initial_conditions:
                continue  # left un-staged; adopted via get()+partition() instead
            self._stage_input_dataset(
                sim.fs_manager.input_datasets_dir, inp, np_xi, np_eta
            )

        (sim.fs_manager.compile_time_code_dir / "roms").write_text("binary")

        with caplog.at_level(logging.INFO, logger=sim.log.name):
            sim.attach()

        mock_get.assert_called_once_with(
            local_dir=sim.fs_manager.input_datasets_dir, name=""
        )
        mock_partition.assert_called_once_with(np_xi=np_xi, np_eta=np_eta)
        assert sim.initial_conditions.source.location in caplog.text

    @mock.patch.object(ROMSSimulation, "_validate_build_flags")
    @mock.patch.object(ROMSExternalCodeBase, "attach")
    @mock.patch.object(MARBLExternalCodeBase, "attach")
    @mock.patch.object(ROMSInputDataset, "get")
    @mock.patch.object(ROMSInputDataset, "partition")
    @mock.patch("cstar.roms.simulation.verify_roms_linkage")
    def test_attach_rejects_executable_built_with_mismatched_cppdefs(
        self,
        mock_verify_linkage,
        mock_partition,
        mock_get,
        mock_marbl_attach,
        mock_roms_attach,
        mock_validate_flags,
        stub_romssimulation: ROMSSimulation,
    ):
        """A previously compiled executable is adopted only if the staged
        `cppdefs.opt` still agrees with the blueprint, exactly as `build()`
        checks before compiling.
        """
        sim = stub_romssimulation
        assert sim.compile_time_code
        mock_validate_flags.side_effect = ValueError("PARALLEL_IO mismatch")

        with (
            mock.patch.object(AdditionalCode, "attach"),
            mock.patch.object(ROMSInputDataset, "attach"),
            mock.patch.object(ROMSInputDataset, "attach_partitions"),
            mock.patch.object(
                AdditionalCode,
                "working_copy",
                new_callable=mock.PropertyMock,
                return_value=mock.Mock(
                    common_parent=sim.fs_manager.compile_time_code_dir
                ),
            ),
        ):
            sim.fs_manager.compile_time_code_dir.mkdir(parents=True, exist_ok=True)
            exe_path = sim.fs_manager.compile_time_code_dir / "roms"
            exe_path.write_text("a compiled binary")

            with pytest.raises(CstarExpectationFailed, match="PARALLEL_IO mismatch"):
                sim.attach()

        assert sim.exe_path is None

    @mock.patch("cstar.roms.simulation.verify_roms_linkage")
    @mock.patch.object(ROMSExternalCodeBase, "attach")
    @mock.patch.object(MARBLExternalCodeBase, "attach")
    @mock.patch.object(PIOExternalCodeBase, "attach")
    @mock.patch.object(ROMSSimulation, "_validate_pio_inputs")
    @mock.patch.object(ROMSInputDataset, "attach_partitions")
    @mock.patch.object(ROMSInputDataset, "get")
    @mock.patch.object(ROMSInputDataset, "partition")
    def test_attach_pio_skips_partitioning(
        self,
        mock_partition,
        mock_get,
        mock_attach_partitions,
        mock_validate_pio,
        mock_pio_attach,
        mock_marbl_attach,
        mock_roms_attach,
        mock_verify_linkage,
        stub_romssimulation: ROMSSimulation,
        pioexternalcodebase,
    ):
        """With ParallelIO, input datasets are adopted whole -- neither
        partitioned nor checked for existing partitions -- and
        `_validate_pio_inputs` (what `pre_run` runs for a PIO simulation) is
        called instead.
        """
        sim = stub_romssimulation
        assert sim.compile_time_code
        sim.use_pio = True
        sim.pio_codebase = pioexternalcodebase

        self._stage_additional_code(
            sim.compile_time_code, sim.fs_manager.compile_time_code_dir
        )
        self._stage_additional_code(sim.runtime_code, sim.fs_manager.runtime_code_dir)

        input_datasets_dir = sim.fs_manager.input_datasets_dir
        input_datasets_dir.mkdir(parents=True, exist_ok=True)
        for inp in sim.input_datasets:
            (input_datasets_dir / inp.source.basename).write_text("x")

        (sim.fs_manager.compile_time_code_dir / "roms").write_text("binary")

        sim.attach()

        mock_attach_partitions.assert_not_called()
        mock_partition.assert_not_called()
        mock_get.assert_not_called()
        mock_validate_pio.assert_called_once()

    @mock.patch.object(ROMSSimulation, "_validate_carbonate_sensitivity_inputs")
    @mock.patch.object(ROMSExternalCodeBase, "attach")
    @mock.patch.object(MARBLExternalCodeBase, "attach")
    @mock.patch.object(ROMSInputDataset, "get")
    @mock.patch.object(ROMSInputDataset, "partition")
    @mock.patch("cstar.roms.simulation.verify_roms_linkage")
    def test_attach_rejects_missing_carbonate_sensitivities(
        self,
        mock_verify_linkage,
        mock_partition,
        mock_get,
        mock_marbl_attach,
        mock_roms_attach,
        mock_validate_carbonate_sensitivity,
        stub_romssimulation: ROMSSimulation,
    ):
        """A resumed run whose CDR-LiTE build lacks usable carbonate
        sensitivities fails as `setup`/`pre_run` would, without `use_pio`.
        """
        sim = stub_romssimulation
        assert sim.compile_time_code
        assert sim.discretization.n_procs_x is not None
        assert sim.discretization.n_procs_y is not None
        mock_validate_carbonate_sensitivity.side_effect = ValueError(
            "no carbonate sensitivities"
        )
        self._stage_additional_code(
            sim.compile_time_code, sim.fs_manager.compile_time_code_dir
        )
        self._stage_additional_code(sim.runtime_code, sim.fs_manager.runtime_code_dir)

        np_xi, np_eta = sim.discretization.n_procs_x, sim.discretization.n_procs_y
        for inp in sim.input_datasets:
            self._stage_input_dataset(
                sim.fs_manager.input_datasets_dir, inp, np_xi, np_eta
            )
        (sim.fs_manager.compile_time_code_dir / "roms").write_text("binary")

        with pytest.raises(CstarExpectationFailed, match="no carbonate sensitivities"):
            sim.attach()

    @mock.patch.object(ROMSSimulation, "_validate_offline_inputs")
    @mock.patch.object(ROMSSimulation, "_validate_carbonate_sensitivity_inputs")
    @mock.patch.object(ROMSExternalCodeBase, "attach")
    @mock.patch.object(MARBLExternalCodeBase, "attach")
    @mock.patch.object(ROMSInputDataset, "get")
    @mock.patch.object(ROMSInputDataset, "partition")
    @mock.patch("cstar.roms.simulation.verify_roms_linkage")
    def test_attach_runs_the_offline_physics_check(
        self,
        mock_verify_linkage,
        mock_partition,
        mock_get,
        mock_marbl_attach,
        mock_roms_attach,
        mock_validate_carbonate_sensitivity,
        mock_validate_offline,
        stub_romssimulation: ROMSSimulation,
    ):
        """A resumed run refuses offline physics that do not fit its namelist."""
        sim = stub_romssimulation
        assert sim.compile_time_code
        assert sim.discretization.n_procs_x is not None
        assert sim.discretization.n_procs_y is not None
        mock_validate_offline.side_effect = ValueError("offline physics mismatch")
        self._stage_additional_code(
            sim.compile_time_code, sim.fs_manager.compile_time_code_dir
        )
        self._stage_additional_code(sim.runtime_code, sim.fs_manager.runtime_code_dir)

        np_xi, np_eta = sim.discretization.n_procs_x, sim.discretization.n_procs_y
        for inp in sim.input_datasets:
            self._stage_input_dataset(
                sim.fs_manager.input_datasets_dir, inp, np_xi, np_eta
            )
        (sim.fs_manager.compile_time_code_dir / "roms").write_text("binary")

        with pytest.raises(CstarExpectationFailed, match="offline physics mismatch"):
            sim.attach()
        mock_validate_offline.assert_called_once_with()

    @mock.patch.object(ROMSExternalCodeBase, "attach")
    @mock.patch.object(MARBLExternalCodeBase, "attach")
    @mock.patch.object(ROMSInputDataset, "get")
    @mock.patch.object(ROMSInputDataset, "partition")
    @mock.patch("cstar.roms.simulation.verify_roms_linkage")
    def test_attach_skips_datasets_outside_simulation_dates(
        self,
        mock_verify_linkage,
        mock_partition,
        mock_get,
        mock_marbl_attach,
        mock_roms_attach,
        stub_romssimulation: ROMSSimulation,
    ):
        """A dataset whose date range falls entirely outside the
        simulation's is skipped entirely by `attach` -- neither adopted nor
        staged -- exactly as `setup` would never have fetched it.
        """
        sim = stub_romssimulation
        assert sim.start_date is not None
        assert sim.compile_time_code
        assert sim.tidal_forcing
        assert sim.discretization.n_procs_x is not None
        assert sim.discretization.n_procs_y is not None
        assert sim.end_date is not None
        # starts after the simulation ends: neither setup() nor attach() wants it
        sim.tidal_forcing.start_date = sim.end_date + timedelta(days=50)
        sim.tidal_forcing.end_date = sim.end_date + timedelta(days=100)

        self._stage_additional_code(
            sim.compile_time_code, sim.fs_manager.compile_time_code_dir
        )
        self._stage_additional_code(sim.runtime_code, sim.fs_manager.runtime_code_dir)

        np_xi, np_eta = sim.discretization.n_procs_x, sim.discretization.n_procs_y
        for inp in sim.input_datasets:
            if inp is sim.tidal_forcing:
                continue  # out of range -- deliberately left un-staged
            self._stage_input_dataset(
                sim.fs_manager.input_datasets_dir, inp, np_xi, np_eta
            )

        (sim.fs_manager.compile_time_code_dir / "roms").write_text("binary")

        sim.attach()  # does not raise, despite tidal_forcing never being staged

        mock_get.assert_not_called()
        mock_partition.assert_not_called()


class TestROMSSimulationUsePIO:
    """Tests for `ROMSSimulation` behaviour when `use_pio` is enabled.

    With ParallelIO, ROMS reads and writes joined files directly, so `pre_run`
    skips partitioning, `post_run` moves outputs without joining them, and the
    ParallelIO library is managed as an additional external codebase.
    """

    def test_init_raises_if_pio_codebase_without_use_pio(
        self, stub_romssimulation, pioexternalcodebase
    ):
        """Test that supplying a `pio_codebase` with `use_pio=False` raises a
        `ValueError`.
        """
        sim = stub_romssimulation
        with pytest.raises(
            ValueError, match="'pio_codebase' was provided but 'use_pio' is False"
        ):
            ROMSSimulation(
                name=sim.name,
                directory=sim.directory / "pio_sim",
                discretization=sim.discretization,
                codebase=sim.codebase,
                runtime_code=sim.runtime_code,
                compile_time_code=sim.compile_time_code,
                start_date=sim.start_date,
                end_date=sim.end_date,
                valid_start_date=sim.valid_start_date,
                valid_end_date=sim.valid_end_date,
                pio_codebase=pioexternalcodebase,
            )

    def test_init_raises_if_auto_tiling_without_use_pio(self, stub_romssimulation):
        """Test that `auto_tiling=True` with `use_pio=False` raises a
        `ValueError`.
        """
        sim = stub_romssimulation
        with pytest.raises(
            ValueError, match="'auto_tiling' is True but 'use_pio' is False"
        ):
            ROMSSimulation(
                name=sim.name,
                directory=sim.directory / "auto_tiling_sim",
                discretization=sim.discretization,
                codebase=sim.codebase,
                runtime_code=sim.runtime_code,
                compile_time_code=sim.compile_time_code,
                start_date=sim.start_date,
                end_date=sim.end_date,
                valid_start_date=sim.valid_start_date,
                valid_end_date=sim.valid_end_date,
                use_pio=False,
                auto_tiling=True,
            )

    def test_init_use_pio_creates_default_pio_codebase(
        self, stub_romssimulation, mocksourcedata_remote_repo
    ):
        """Test that `use_pio=True` without a `pio_codebase` creates a default
        `PIOExternalCodeBase`.
        """
        sim = stub_romssimulation
        source_data = mocksourcedata_remote_repo(
            location="https://github.com/NCAR/ParallelIO.git", identifier="pio2_7_0"
        )
        with mock.patch(
            "cstar.base.external_codebase.SourceData", return_value=source_data
        ):
            pio_sim = ROMSSimulation(
                name=sim.name,
                directory=sim.directory / "pio_sim",
                discretization=sim.discretization,
                codebase=sim.codebase,
                runtime_code=sim.runtime_code,
                compile_time_code=sim.compile_time_code,
                start_date=sim.start_date,
                end_date=sim.end_date,
                valid_start_date=sim.valid_start_date,
                valid_end_date=sim.valid_end_date,
                use_pio=True,
            )

        assert pio_sim.use_pio is True
        assert isinstance(pio_sim.pio_codebase, PIOExternalCodeBase)

    def test_codebases_includes_pio_codebase(
        self, stub_romssimulation, pioexternalcodebase
    ):
        """Test that the `codebases` property includes the PIO codebase when set."""
        sim = stub_romssimulation
        assert pioexternalcodebase not in sim.codebases

        sim.use_pio = True
        sim.pio_codebase = pioexternalcodebase
        assert sim.codebases[-1] is pioexternalcodebase

    @mock.patch("cstar.roms.simulation.ROMSSimulation._validate_pio_inputs")
    @mock.patch.object(ROMSInputDataset, "partition")
    def test_pre_run_skips_partitioning(
        self, mock_partition, mock_validate, stub_romssimulation
    ):
        """Test that `pre_run` validates inputs but skips partitioning when
        `use_pio` is True.
        """
        sim = stub_romssimulation
        sim.use_pio = True

        dataset = mock.MagicMock(
            spec=ROMSInputDataset,
            exists_locally=True,
            read_model_reference_date=mock.Mock(return_value=None),
        )
        with mock.patch.object(
            ROMSSimulation, "input_datasets", new_callable=mock.PropertyMock
        ) as mock_input_datasets:
            mock_input_datasets.return_value = [dataset]

            sim.pre_run()

        dataset.partition.assert_not_called()
        mock_validate.assert_called_once()

    @pytest.mark.parametrize(
        "file_format, dtype, expected_problem",
        [
            ("NETCDF3_64BIT_DATA", "f8", None),
            ("NETCDF3_CLASSIC", "f8", None),
            ("NETCDF4", "f8", "not a classic-format netCDF file"),
            ("NETCDF3_64BIT_DATA", "i8", "which ParallelIO cannot read"),
            ("NETCDF3_64BIT_DATA", "u2", "which ParallelIO cannot read"),
        ],
    )
    def test_pio_input_file_problems(
        self,
        tmp_path: Path,
        file_format: str,
        dtype: str,
        expected_problem: str | None,
    ):
        """Test that `check_nc_pio_compatible` flags non-classic formats and
        64-bit/unsigned variable types, and passes compatible files.
        """
        # netCDF4 is used directly as xarray coerces int64 when writing
        # classic formats, while tools like nccopy preserve it
        import netCDF4

        path = tmp_path / "input.nc"
        with netCDF4.Dataset(path, "w", format=file_format) as nc:
            nc.createDimension("x", 3)
            var = nc.createVariable("myvar", dtype, ("x",))
            var[:] = [0, 1, 2]

        dataset = mock.MagicMock(
            spec=ROMSInputDataset, path_for_roms_unpartitioned=[path]
        )
        problems = ROMSInputDataset.check_nc_pio_compatible(dataset)
        if expected_problem is None:
            assert problems == []
        else:
            assert len(problems) == 1
            assert expected_problem in problems[0]
            assert str(path) in problems[0]

    def test_validate_pio_inputs_raises_with_all_problems(
        self, stub_romssimulation, tmp_path: Path
    ):
        """Test that `_validate_pio_inputs` aggregates problems across datasets
        into a single error.
        """
        import numpy as np
        import xarray as xr

        good_path = tmp_path / "good.nc"
        bad_path = tmp_path / "bad.nc"
        xr.Dataset({"a": ("x", np.zeros(3))}).to_netcdf(
            good_path, format="NETCDF3_64BIT_DATA", engine="netcdf4"
        )
        xr.Dataset({"abs_time": ("x", np.arange(3, dtype="int64"))}).to_netcdf(
            bad_path, format="NETCDF4"
        )

        sim = stub_romssimulation
        sim.use_pio = True
        good = mock.MagicMock(
            spec=ROMSInputDataset,
            exists_locally=True,
            path_for_roms_unpartitioned=[good_path],
        )
        bad = mock.MagicMock(
            spec=ROMSInputDataset,
            exists_locally=True,
            path_for_roms_unpartitioned=[bad_path],
        )
        unstaged = mock.MagicMock(spec=ROMSInputDataset, exists_locally=False)

        # Run the real check against each mock's `path_for_roms_unpartitioned`
        good.check_nc_pio_compatible.side_effect = lambda: (
            ROMSInputDataset.check_nc_pio_compatible(good)
        )
        bad.check_nc_pio_compatible.side_effect = lambda: (
            ROMSInputDataset.check_nc_pio_compatible(bad)
        )

        with mock.patch.object(
            ROMSSimulation, "input_datasets", new_callable=mock.PropertyMock
        ) as mock_input_datasets:
            mock_input_datasets.return_value = [good, bad, unstaged]

            with pytest.raises(
                ValueError, match="cannot be\\s+read by ROMS with ParallelIO"
            ) as exc_info:
                sim._validate_pio_inputs()

        assert str(bad_path) in str(exc_info.value)
        assert str(good_path) not in str(exc_info.value)

    @mock.patch("subprocess.run")
    def test_post_run_moves_files_without_joining(
        self, mock_subprocess, stub_romssimulation: ROMSSimulation
    ) -> None:
        """Test that `post_run` with `use_pio` only checks the already-whole
        outputs in `output`, without calling any joining tools or moving
        anything.
        """
        sim = stub_romssimulation
        sim.use_pio = True
        sim.fs_manager.prepare()
        output_dir = sim.fs_manager.output_dir

        # PIO output files are already whole (no partition-index segment)
        (output_dir / "ocean_his.20240101000000.nc").touch()
        (output_dir / "ocean_rst.20240101000000.nc").touch()

        sim._execution_handler = mock.MagicMock()
        sim._execution_handler.status = ExecutionStatus.COMPLETED

        sim.post_run()

        mock_subprocess.assert_not_called()

        # nothing was moved; the files stay put in `output`
        assert (output_dir / "ocean_his.20240101000000.nc").exists()
        assert (output_dir / "ocean_rst.20240101000000.nc").exists()

    def test_post_run_prints_message_if_no_files(
        self,
        stub_romssimulation,
        caplog: pytest.LogCaptureFixture,
    ) -> None:
        """Test that `post_run` with `use_pio` warns and exits early if no output
        files are found.
        """
        sim = stub_romssimulation
        sim.use_pio = True
        sim.fs_manager.prepare()
        sim._execution_handler = mock.MagicMock()
        sim._execution_handler.status = ExecutionStatus.COMPLETED
        caplog.set_level(logging.WARNING)

        sim.post_run()

        assert "No suitable output found" in caplog.text

    def _assert_pio_cppdef_flag(
        self, sim: ROMSSimulation, build_dir: Path, *, should_raise: bool
    ) -> None:
        """Call `_validate_cppdef_flag` the same way `build` does for PARALLEL_IO."""
        cppdefs = build_dir / "cppdefs.opt"
        kwargs: dict[str, Any] = {
            "define": "PARALLEL_IO",
            "enabled": sim.use_pio,
            "error_if_missing": (
                f"use_pio is True but 'PARALLEL_IO' is not defined in {cppdefs}."
            ),
            "error_if_defined_but_disabled": (
                f"'PARALLEL_IO' is defined in {cppdefs} but use_pio is False."
            ),
        }
        if should_raise:
            with pytest.raises(ValueError, match="PARALLEL_IO"):
                sim._validate_cppdef_flag(build_dir, **kwargs)
        else:
            sim._validate_cppdef_flag(build_dir, **kwargs)

    @pytest.mark.parametrize(
        "use_pio, cppdefs_content, should_raise",
        [
            # Flag and cppdefs agree
            (True, "#define PARALLEL_IO\n#define MARBL\n", False),
            (False, "#define MARBL\n", False),
            # use_pio without the define
            (True, "#define MARBL\n", True),
            # define without use_pio
            (False, "#define PARALLEL_IO\n", True),
            # a commented-out define does not count (Fortran '!' comment)
            (True, "! #define PARALLEL_IO\n", True),
            (False, "! #define PARALLEL_IO\n", False),
            # whitespace variations are detected, as in the ROMS Makedefs.inc
            (True, "  #  define   PARALLEL_IO\n", False),
        ],
    )
    def test_validate_cppdef_flag_parallel_io(
        self,
        stub_romssimulation: ROMSSimulation,
        tmp_path: Path,
        use_pio: bool,
        cppdefs_content: str,
        should_raise: bool,
    ):
        """Test that `_validate_cppdef_flag` raises when `use_pio` and the presence
        of `#define PARALLEL_IO` in cppdefs.opt disagree, in either direction
        (both `error_if_missing` and `error_if_defined_but_disabled` are set for
        this flag).
        """
        sim = stub_romssimulation
        sim.use_pio = use_pio
        build_dir = tmp_path / "cppdefs_test"
        build_dir.mkdir()
        (build_dir / "cppdefs.opt").write_text(cppdefs_content)

        self._assert_pio_cppdef_flag(sim, build_dir, should_raise=should_raise)

    @pytest.mark.parametrize(
        "auto_tiling, cppdefs_content, should_raise",
        [
            # auto_tiling and the define agree
            (True, "#define MPI_MASKING\n#define MARBL\n", False),
            # auto_tiling without the define
            (True, "#define MARBL\n", True),
            # define present but auto_tiling False: one-directional, no error
            (False, "#define MPI_MASKING\n", False),
            (False, "#define MARBL\n", False),
        ],
    )
    def test_validate_cppdef_flag_mpi_masking(
        self,
        stub_romssimulation: ROMSSimulation,
        tmp_path: Path,
        auto_tiling: bool,
        cppdefs_content: str,
        should_raise: bool,
    ):
        """Test that `_validate_cppdef_flag` checks `MPI_MASKING` against
        `auto_tiling` in the forward direction only: no
        `error_if_defined_but_disabled` is passed, so a define present without
        `auto_tiling` is not an error.
        """
        sim = stub_romssimulation
        sim.use_pio = True  # auto_tiling requires use_pio
        sim.auto_tiling = auto_tiling
        build_dir = tmp_path / "cppdefs_test"
        build_dir.mkdir()
        (build_dir / "cppdefs.opt").write_text(cppdefs_content)

        cppdefs = build_dir / "cppdefs.opt"
        kwargs: dict[str, Any] = {
            "define": "MPI_MASKING",
            "enabled": sim.auto_tiling,
            "error_if_missing": (
                f"auto_tiling is True but 'MPI_MASKING' is not defined in {cppdefs}."
            ),
        }
        if should_raise:
            with pytest.raises(ValueError, match="MPI_MASKING"):
                sim._validate_cppdef_flag(build_dir, **kwargs)
        else:
            sim._validate_cppdef_flag(build_dir, **kwargs)

    @pytest.mark.parametrize(
        "has_cdr_forcing, cppdefs_content, should_raise",
        [
            # CDR forcing and the define agree
            (True, "#define CDR_FORCING\n#define MARBL\n", False),
            # CDR forcing without the define: ROMS would never read it
            (True, "#define MARBL\n", True),
            # a commented-out define does not count
            (True, "! #define CDR_FORCING\n", True),
            # define present without CDR forcing: one-directional, no error
            (False, "#define CDR_FORCING\n", False),
            (False, "#define MARBL\n", False),
        ],
    )
    def test_validate_build_flags_cdr_forcing(
        self,
        stub_romssimulation: ROMSSimulation,
        tmp_path: Path,
        has_cdr_forcing: bool,
        cppdefs_content: str,
        should_raise: bool,
    ):
        """Test that `_validate_build_flags` refuses CDR forcing when
        `CDR_FORCING` is not defined in cppdefs.opt, and checks nothing the
        other way round.
        """
        sim = stub_romssimulation
        if has_cdr_forcing:
            assert sim.cdr_forcing is not None
        else:
            sim.cdr_forcing = None
        # keep the other two checks satisfied so only CDR_FORCING can fail
        sim.use_pio = False
        sim.auto_tiling = False
        build_dir = tmp_path / "cppdefs_test"
        build_dir.mkdir()
        (build_dir / "cppdefs.opt").write_text(cppdefs_content)

        if should_raise:
            with pytest.raises(
                ValueError, match="CDR forcing is given but 'CDR_FORCING'"
            ) as exc:
                sim._validate_build_flags(build_dir)
            assert str(build_dir / "cppdefs.opt") in str(exc.value)
            assert "cdr.mode" in str(exc.value)
        else:
            sim._validate_build_flags(build_dir)

    def test_validate_cppdef_flag_skips_if_no_cppdefs(
        self, stub_romssimulation: ROMSSimulation, tmp_path: Path
    ):
        """Test that `_validate_cppdef_flag` is a no-op when cppdefs.opt is absent."""
        sim = stub_romssimulation
        sim.use_pio = True
        sim._validate_cppdef_flag(
            tmp_path,
            define="PARALLEL_IO",
            enabled=True,
            error_if_missing="should not be raised",
        )  # Should not raise

    def test_dict_roundtrip_with_pio(
        self,
        stub_romssimulation,
        pioexternalcodebase,
        patch_romssimulation_init_sourcedata,
    ):
        """Test that `use_pio` and `pio_codebase` survive a to_dict/from_dict round
        trip, and are only emitted by `to_dict` when active.
        """
        sim = stub_romssimulation

        # Inactive: keys are not emitted
        assert "use_pio" not in sim.to_dict()
        assert "pio_codebase" not in sim.to_dict()

        sim.use_pio = True
        sim.pio_codebase = pioexternalcodebase
        sim_dict = sim.to_dict()
        assert sim_dict["use_pio"] is True
        assert sim_dict["pio_codebase"] == {
            "source_repo": pioexternalcodebase.source.location,
            "checkout_target": pioexternalcodebase.source.checkout_target,
        }

        with patch_romssimulation_init_sourcedata():
            sim2 = ROMSSimulation.from_dict(
                sim_dict,
                directory=sim.directory,
                start_date=sim.start_date,
                end_date=sim.end_date,
            )

        assert sim2.use_pio is True
        assert isinstance(sim2.pio_codebase, PIOExternalCodeBase)
        assert sim2.to_dict() == sim_dict

    def test_dict_roundtrip_with_namelist_overrides_and_auto_tiling(
        self,
        stub_romssimulation,
        pioexternalcodebase,
        patch_romssimulation_init_sourcedata,
    ):
        """Test that `namelist_overrides` and `auto_tiling` survive a
        to_dict/from_dict round trip, and are only emitted by `to_dict` when
        non-default.
        """
        sim = stub_romssimulation

        # Inactive/default: keys are not emitted
        assert "namelist_overrides" not in sim.to_dict()
        assert "auto_tiling" not in sim.to_dict()

        # auto_tiling requires use_pio; supply an explicit pio_codebase
        # so `to_dict`/`from_dict` don't need to fabricate a default one.
        sim.use_pio = True
        sim.pio_codebase = pioexternalcodebase
        sim.auto_tiling = True
        sim.namelist_overrides = {"time_stepping": {"dt": 360}}
        sim_dict = sim.to_dict()
        assert sim_dict["auto_tiling"] is True
        assert sim_dict["namelist_overrides"] == {"time_stepping": {"dt": 360}}

        with patch_romssimulation_init_sourcedata():
            sim2 = ROMSSimulation.from_dict(
                sim_dict,
                directory=sim.directory,
                start_date=sim.start_date,
                end_date=sim.end_date,
            )

        assert sim2.auto_tiling is True
        assert sim2.namelist_overrides == {"time_stepping": {"dt": 360}}
        assert sim2.to_dict() == sim_dict

    @mock.patch.object(ROMSInputDataset, "path_for_roms_unpartitioned")
    def test_forcing_paths_use_unpartitioned(
        self, mock_path_for_roms_unpartitioned, stub_romssimulation
    ):
        """Test that `_forcing_paths` with `use_pio` returns the unpartitioned
        (joined) dataset paths without requiring partitioning.
        """
        sim = stub_romssimulation
        sim.use_pio = True
        fake_paths = [
            Path("tidal.nc"),
            [Path("surface.nc"), Path("surface2.nc")],
            Path("boundary.nc"),
            Path("sw_corr.nc"),
            Path("cdrgas.nc"),
        ]
        datasets = [
            sim.tidal_forcing,
            sim.surface_forcing,
            sim.boundary_forcing,
            sim.forcing_corrections,
            sim.carbonate_sensitivity,
        ]

        sim.river_forcing = None

        # `path_for_roms` is left untouched: were it consulted, it would raise
        # FileNotFoundError as these datasets are never partitioned
        for ds, fake_path in zip(datasets, fake_paths):
            for d in ds if isinstance(ds, list) else [ds]:
                d.path_for_roms_unpartitioned = fake_path

        flat_paths = [
            i
            for item in fake_paths
            for i in (item if isinstance(item, list) else [item])
        ]
        assert sim._forcing_paths == flat_paths


class TestIOLayout:
    """Tests for `ROMSSimulation.io_layout`, the one property that says whether
    C-Star partitions inputs and joins outputs, or the model reads and writes
    whole files.
    """

    @pytest.mark.parametrize(
        ("use_pio", "expected"),
        [
            pytest.param(False, IOLayout.PARTITIONED, id="no_pio"),
            pytest.param(True, IOLayout.JOINED, id="pio"),
        ],
    )
    def test_io_layout_follows_use_pio(
        self, use_pio: bool, expected: IOLayout, stub_romssimulation: ROMSSimulation
    ) -> None:
        """A simulation is joined exactly when ParallelIO is used."""
        stub_romssimulation.use_pio = use_pio

        assert stub_romssimulation.io_layout is expected

    def test_a_subclass_can_override_the_layout(
        self, joined_simulation: ROMSSimulation
    ) -> None:
        """A model that always reads and writes whole files is joined without
        `use_pio`.
        """
        assert joined_simulation.io_layout is IOLayout.JOINED
        assert not joined_simulation.use_pio
        assert not joined_simulation.pio_codebase

    @mock.patch.object(ROMSInputDataset, "path_for_roms_unpartitioned")
    def test_forcing_paths_are_unpartitioned_when_joined(
        self, mock_path_for_roms_unpartitioned, joined_simulation: ROMSSimulation
    ) -> None:
        """A joined layout without ParallelIO names the whole forcing files,
        without requiring partitioning.
        """
        sim = joined_simulation
        sim.river_forcing = None
        # (typed loosely: the class attribute is a read-only property, which the
        # patch above replaces)
        datasets: list[Any] = sim._forcing_datasets
        whole = {id(d): Path(f"whole_{i}.nc") for i, d in enumerate(datasets)}

        # `path_for_roms` is left untouched: were it consulted, it would raise
        # FileNotFoundError as these datasets are never partitioned
        for d in datasets:
            d.path_for_roms_unpartitioned = whole[id(d)]

        assert sim._forcing_paths == list(whole.values())

    @mock.patch.object(ROMSSimulation, "_validate_pio_inputs")
    @mock.patch.object(ROMSInputDataset, "partition")
    def test_pre_run_does_not_partition_when_joined(
        self,
        mock_partition,
        mock_validate_pio,
        joined_simulation: ROMSSimulation,
        caplog: pytest.LogCaptureFixture,
    ) -> None:
        """A joined layout without ParallelIO neither partitions its inputs nor
        checks them for ParallelIO.
        """
        sim = joined_simulation
        caplog.set_level(logging.INFO, logger=sim.log.name)
        dataset = mock.MagicMock(
            spec=ROMSInputDataset,
            exists_locally=True,
            read_model_reference_date=mock.Mock(return_value=None),
        )

        with mock.patch.object(
            ROMSSimulation, "input_datasets", new_callable=mock.PropertyMock
        ) as mock_input_datasets:
            mock_input_datasets.return_value = [dataset]

            sim.pre_run()

        dataset.partition.assert_not_called()
        mock_partition.assert_not_called()
        mock_validate_pio.assert_not_called()
        assert "Joined file layout: skipping input-dataset partitioning" in caplog.text

    @mock.patch.object(ROMSSimulation, "_validate_pio_inputs")
    def test_pre_run_with_pio_keeps_its_message(
        self,
        mock_validate_pio,
        stub_romssimulation: ROMSSimulation,
        caplog: pytest.LogCaptureFixture,
    ) -> None:
        """With ParallelIO, `pre_run` still validates the inputs and says why it
        does not partition them.
        """
        sim = stub_romssimulation
        sim.use_pio = True
        caplog.set_level(logging.INFO, logger=sim.log.name)

        with mock.patch.object(
            ROMSSimulation, "input_datasets", new_callable=mock.PropertyMock
        ) as mock_input_datasets:
            mock_input_datasets.return_value = []

            sim.pre_run()

        mock_validate_pio.assert_called_once()
        assert (
            "use_pio is True: skipping input-dataset partitioning "
            "(ParallelIO reads joined files directly)"
        ) in caplog.text

    @mock.patch.object(
        ROMSSimulation, "roms_runtime_settings", new_callable=mock.PropertyMock
    )
    def test_prepare_launch_creates_no_temp_output_when_joined(
        self,
        mock_runtime_settings,
        joined_simulation: ROMSSimulation,
        stageddatacollection_remote_files,
    ) -> None:
        """A joined layout writes straight into `output`, so `temp_output` is
        never created.
        """
        sim = joined_simulation
        sim.exe_path = sim.fs_manager.compile_time_code_dir / "roms"
        sim.exe_path.parent.mkdir(parents=True, exist_ok=True)
        sim.exe_path.write_text("binary")
        runtime_code_dir = sim.fs_manager.runtime_code_dir
        sim.runtime_code._working_copy = stageddatacollection_remote_files(
            paths=[runtime_code_dir / f.basename for f in sim.runtime_code.source],
            sources=sim.runtime_code.source,
        )

        sim.prepare_launch()

        assert sim.fs_manager.output_dir.is_dir()
        assert not sim.fs_manager.temp_output_dir.exists()

    @mock.patch("subprocess.run")
    def test_post_run_does_not_join_when_joined(
        self,
        mock_subprocess,
        joined_simulation: ROMSSimulation,
        caplog: pytest.LogCaptureFixture,
    ) -> None:
        """A joined layout without ParallelIO only counts the whole files in
        `output`: nothing is joined, and a piece in `temp_output` is left alone.
        """
        sim = joined_simulation
        sim.fs_manager.prepare()
        output_dir = sim.fs_manager.output_dir
        piece = sim.fs_manager.temp_output_dir / "ocean_his.20240101000000.001.nc"
        piece.touch()
        (output_dir / "ocean_his.20240101000000.nc").touch()
        (output_dir / "ocean_rst.20240101000000.nc").touch()
        sim._execution_handler = mock.MagicMock()
        sim._execution_handler.status = ExecutionStatus.COMPLETED
        caplog.set_level(logging.INFO, logger=sim.log.name)

        sim.post_run()

        mock_subprocess.assert_not_called()
        assert piece.exists()
        assert f"2 output files in `{output_dir}`" in caplog.text
        assert "use_pio" not in caplog.text

    def test_post_run_with_pio_keeps_its_message(
        self, stub_romssimulation: ROMSSimulation, caplog: pytest.LogCaptureFixture
    ) -> None:
        """With ParallelIO, `post_run` still says so when it counts the outputs."""
        sim = stub_romssimulation
        sim.use_pio = True
        sim.fs_manager.prepare()
        (sim.fs_manager.output_dir / "ocean_his.20240101000000.nc").touch()
        sim._execution_handler = mock.MagicMock()
        sim._execution_handler.status = ExecutionStatus.COMPLETED
        caplog.set_level(logging.INFO, logger=sim.log.name)

        sim.post_run()

        assert (
            f"use_pio is True: 1 output files in `{sim.fs_manager.output_dir}`"
            in caplog.text
        )

    def test_attach_of_a_joined_layout(
        self, stub_romssimulation: ROMSSimulation, tmp_path: Path
    ) -> None:
        """`attach` asks a joined layout for no processor grid. Its `--clobber`
        warning names `output` but not `temp_output`, which a partitioned one
        also names.
        """
        joined = _rebuilt_as(_JoinedLayoutSimulation, stub_romssimulation)
        messages: dict[IOLayout, str] = {}
        for sim in (stub_romssimulation, joined):
            sim.discretization = ROMSDiscretization()
            with (
                mock.patch.object(AdditionalCode, "attach"),
                mock.patch.object(
                    ROMSSimulation, "input_datasets", new_callable=mock.PropertyMock
                ) as mock_input_datasets,
                mock.patch.object(
                    ROMSSimulation, "codebases", new_callable=mock.PropertyMock
                ) as mock_codebases,
                mock.patch.object(
                    ROMSSimulation, "_build_dir", new_callable=mock.PropertyMock
                ) as mock_build_dir,
                pytest.raises(CstarExpectationFailed) as exc_info,
            ):
                mock_input_datasets.return_value = []
                mock_codebases.return_value = []
                # no executable: the one problem a joined layout can have here
                mock_build_dir.return_value = tmp_path
                sim.attach()
            messages[sim.io_layout] = str(exc_info.value)

        assert "Cannot partition input datasets" in messages[IOLayout.PARTITIONED]
        part_fs = stub_romssimulation.fs_manager
        assert (
            f"--clobber deletes {part_fs.output_dir}" in messages[IOLayout.PARTITIONED]
        )
        assert str(part_fs.temp_output_dir) in messages[IOLayout.PARTITIONED]
        assert "compiled ROMS executable" in messages[IOLayout.JOINED]
        assert "Cannot partition input datasets" not in messages[IOLayout.JOINED]
        assert (
            f"--clobber deletes {joined.fs_manager.output_dir}"
            in messages[IOLayout.JOINED]
        )
        assert str(joined.fs_manager.temp_output_dir) not in messages[IOLayout.JOINED]


class TestOverridePoints:
    """Tests for the narrow hooks a `ROMSSimulation` subclass overrides instead
    of copying a method: `_check_compile_time_code`, `_build_dir`,
    `_executable_name`, `_launch_command`, `_build_record`,
    `_cdr_lite_enabled` (and `_check_runtime_settings`, tested with
    `roms_runtime_settings`).
    """

    def test_check_compile_time_code_accepts_none(self) -> None:
        """The base class accepts no compile-time code: `build()` decides by release."""
        ROMSSimulation._check_compile_time_code(None)

    def test_check_compile_time_code_accepts_code(
        self, roms_compile_time_code: AdditionalCode
    ) -> None:
        """Compile-time code passes the check."""
        ROMSSimulation._check_compile_time_code(roms_compile_time_code)

    def test_a_subclass_without_compile_time_code(
        self, stub_romssimulation: ROMSSimulation
    ) -> None:
        """Without compile-time code, the build directory is the directory it
        would have been staged into.
        """
        sim = _rebuilt_as(ROMSSimulation, stub_romssimulation, compile_time_code=None)

        assert sim.compile_time_code is None
        assert sim._build_dir == sim.fs_manager.compile_time_code_dir

    def test_build_dir_and_executable_name(
        self, stub_romssimulation: ROMSSimulation, stageddatacollection_remote_files
    ) -> None:
        """The build directory is the staged compile-time code's directory, and
        there is none before it is staged.
        """
        sim = stub_romssimulation
        assert sim._build_dir is None
        assert sim._executable_name == "roms"

        build_dir = sim.fs_manager.compile_time_code_dir
        assert sim.compile_time_code
        sim.compile_time_code._working_copy = stageddatacollection_remote_files(
            paths=[build_dir / f.basename for f in sim.compile_time_code.source]
        )

        assert sim._build_dir == build_dir

    def test_attach_looks_for_the_overridden_executable(
        self, stub_romssimulation: ROMSSimulation, tmp_path: Path
    ) -> None:
        """`attach` looks for `_executable_name` in `_build_dir`."""
        build_dir = tmp_path / "gpu_build"
        build_dir.mkdir()

        class _OtherBuild(ROMSSimulation):
            @property
            def _build_dir(self) -> Path | None:
                return build_dir

            @property
            def _executable_name(self) -> str:
                return "roms_gpu"

        sim = _rebuilt_as(_OtherBuild, stub_romssimulation)
        with (
            mock.patch.object(AdditionalCode, "attach"),
            mock.patch.object(
                ROMSSimulation, "input_datasets", new_callable=mock.PropertyMock
            ) as mock_input_datasets,
            mock.patch.object(
                ROMSSimulation, "codebases", new_callable=mock.PropertyMock
            ) as mock_codebases,
            pytest.raises(CstarExpectationFailed) as exc_info,
        ):
            mock_input_datasets.return_value = []
            mock_codebases.return_value = []
            sim.attach()

        assert f"compiled ROMS executable {build_dir / 'roms_gpu'}" in str(
            exc_info.value
        )

    def test_launch_command(self, stub_romssimulation: ROMSSimulation) -> None:
        """The base class launches `./roms` under the system's MPI prefix."""
        sim = stub_romssimulation

        assert sim._launch_command("cstar_generated_roms.nml") == (
            f"{get_sysmgr().environment.mpi_exec_prefix} "
            f"-n {sim.discretization.n_procs_tot} ./roms cstar_generated_roms.nml"
        )

    def test_launch_command_uses_the_executable_name(
        self, stub_romssimulation: ROMSSimulation
    ) -> None:
        """The launch command runs the executable the subclass names."""

        class _OtherExecutable(ROMSSimulation):
            @property
            def _executable_name(self) -> str:
                return "roms_gpu"

        sim = _rebuilt_as(_OtherExecutable, stub_romssimulation)

        assert sim._launch_command("x.nml").endswith(" ./roms_gpu x.nml")

    @mock.patch.object(
        ROMSSimulation, "roms_runtime_settings", new_callable=mock.PropertyMock
    )
    def test_prepare_launch_uses_the_launch_command_hook(
        self,
        mock_runtime_settings,
        stub_romssimulation: ROMSSimulation,
        stageddatacollection_remote_files,
    ) -> None:
        """`prepare_launch` plans the command its subclass builds."""

        class _OtherLaunch(ROMSSimulation):
            def _launch_command(self, namelist_name: str) -> str:
                return f"launch-by-hand {namelist_name}"

        sim = _rebuilt_as(_OtherLaunch, stub_romssimulation)
        sim.exe_path = sim.fs_manager.compile_time_code_dir / "roms"
        sim.exe_path.parent.mkdir(parents=True, exist_ok=True)
        sim.exe_path.write_text("binary")
        runtime_code_dir = sim.fs_manager.runtime_code_dir
        sim.runtime_code._working_copy = stageddatacollection_remote_files(
            paths=[runtime_code_dir / f.basename for f in sim.runtime_code.source],
            sources=sim.runtime_code.source,
        )

        plan = sim.prepare_launch()

        assert plan.command == "launch-by-hand cstar_generated_roms.nml"

    def test_build_record(self, stub_romssimulation: ROMSSimulation) -> None:
        """The build record names the schema, the ucla-roms pin and its commit."""
        sim = stub_romssimulation
        sim.codebase = mock.MagicMock()
        sim.codebase.source.checkout_target = "v0.13.0"
        sim.codebase.working_copy.checkout_hash = "abc123"

        system_file = registered_context("linux_x86_64").system_file
        assert system_file is not None
        with mock.patch.object(
            ROMSSimulation, "_system_spec_record", return_value=system_file.record()
        ):
            assert sim._build_record(RomsNamelistV0_13_0) == {
                "namelist_schema": "RomsNamelistV0_13_0",
                "ucla_roms_ref": "v0.13.0",
                "ucla_roms_commit": "abc123",
                "system_spec": system_file.record(),
            }

        sim.codebase.working_copy = None

        assert sim._build_record(RomsNamelistV0_13_0)["ucla_roms_commit"] == ""

    def test_build_record_names_the_system_file(
        self, stub_romssimulation: ROMSSimulation
    ) -> None:
        """The build record names the system file of the selected system: its path,
        layer, digest and schema version; a system defined in code names none.
        """
        sim = stub_romssimulation
        sim.codebase = mock.MagicMock()
        system_file = registered_context("perlmutter").system_file
        assert system_file is not None
        selected = mock.Mock()
        selected.selection.context.system_file = system_file

        with mock.patch("cstar.roms.simulation.get_sysmgr", return_value=selected):
            record = sim._build_record(RomsNamelistV0_13_0)

        assert set(record["system_spec"]) == {
            "path",
            "layer",
            "sha256",
            "schema_version",
        }
        assert record["system_spec"] == system_file.record()
        assert record["system_spec"]["path"].endswith("systems/perlmutter.yaml")

        selected.selection.context.system_file = None
        with mock.patch("cstar.roms.simulation.get_sysmgr", return_value=selected):
            assert "system_spec" not in sim._build_record(RomsNamelistV0_13_0)

    def test_write_build_record_writes_what_the_hook_returns(
        self, stub_romssimulation: ROMSSimulation, tmp_path: Path
    ) -> None:
        """A subclass adds to the build record by overriding `_build_record`."""

        class _RecordsMore(ROMSSimulation):
            def _build_record(self, schema: Any) -> dict[str, Any]:
                return {"namelist_schema": schema.__name__, "architecture": "sm_90"}

        sim = _rebuilt_as(_RecordsMore, stub_romssimulation)

        sim._write_build_record(tmp_path, RomsNamelistV0_13_0)

        assert json.loads((tmp_path / BUILD_RECORD_NAME).read_text()) == {
            "namelist_schema": "RomsNamelistV0_13_0",
            "architecture": "sm_90",
        }

    @pytest.mark.parametrize("cppdefs", [{}, {"cdr_lite": False}, {"cdr_lite": True}])
    def test_cdr_lite_enabled_reads_the_cppdefs(
        self, cppdefs: dict[str, bool], stub_romssimulation: ROMSSimulation
    ) -> None:
        """The base class answers from the staged `cppdefs.opt`."""
        with mock.patch.object(
            ROMSSimulation, "_active_cppdefs_for_precheck", return_value=cppdefs
        ):
            assert stub_romssimulation._cdr_lite_enabled() is cppdefs.get(
                "cdr_lite", False
            )

    def test_cdr_lite_enabled_is_an_override_point(
        self, stub_romssimulation: ROMSSimulation
    ) -> None:
        """The carbonate sensitivity check asks `_cdr_lite_enabled`: a subclass
        that says no is not checked, where the base class goes on to read the
        (here unstaged) namelist.
        """

        class _NoCdrLite(ROMSSimulation):
            def _cdr_lite_enabled(self) -> bool:
                return False

        sim = _rebuilt_as(_NoCdrLite, stub_romssimulation)

        with mock.patch.object(
            ROMSSimulation,
            "_active_cppdefs_for_precheck",
            return_value={"cdr_lite": True},
        ):
            with pytest.raises(ValueError, match="without local namelist"):
                stub_romssimulation._validate_carbonate_sensitivity_inputs()

            sim._validate_carbonate_sensitivity_inputs()


class TestSameNamedInputs:
    """Tests for `ROMSSimulation._input_staging_names`, which lets same-named
    forcing files of chained runs be staged side by side and refuses any other
    shared name.
    """

    NAME = "output_cdrgas.20120219000000.nc"
    T = 100.0

    @staticmethod
    def _write(path: Path, **times: list[float]) -> str:
        """Write a tiny netCDF file with the given 1-D time variables and a 2-D
        data variable; return its location.
        """
        path.parent.mkdir(parents=True, exist_ok=True)
        xr.Dataset(
            {
                **{k: (k, np.asarray(v)) for k, v in times.items()},
                "data": (("a", "b"), np.zeros((2, 3))),
            }
        ).to_netcdf(path)
        return str(path)

    def _chain(self, tmp_path: Path) -> tuple[str, str]:
        """Locations of an earlier and a later averaged `_cdrgas` file following on
        at `T`, with the time variables ucla-roms writes (output period 1).

        The earlier step's last file holds its last average (stamped at the window
        midpoint) and its end bracket at `T`; the later step's first file holds its
        start bracket at `T`, then its averages. Brackets have zero-length windows.
        """
        T = self.T
        earlier = self._write(
            tmp_path / "a" / self.NAME,
            ocean_time=[T, T],
            ddic_dco2_time=[T - 0.5, T],
            avg_begin_time=[T - 1.0, T],
            avg_end_time=[T, T],
        )
        later = self._write(
            tmp_path / "b" / self.NAME,
            ocean_time=[T, T + 1.0, T + 2.0],
            ddic_dco2_time=[T, T + 0.5, T + 1.5],
            avg_begin_time=[T, T, T + 1.0],
            avg_end_time=[T, T + 1.0, T + 2.0],
        )
        return earlier, later

    @staticmethod
    def _sim(
        sim: ROMSSimulation, *datasets: ROMSCarbonateSensitivity
    ) -> ROMSSimulation:
        """Make `datasets` the simulation's only forcing, staged without partitioning."""
        sim.tidal_forcing = None
        sim.river_forcing = None
        sim.boundary_forcing = []
        sim.surface_forcing = []
        sim.forcing_corrections = []
        sim.carbonate_sensitivity = list(datasets)
        return sim

    @staticmethod
    def _names(sim: ROMSSimulation) -> list[str]:
        return [
            n for inp, n in sim._input_staging_names() if inp in sim._forcing_datasets
        ]

    def test_following_files_are_staged_side_by_side(
        self,
        stub_romssimulation: ROMSSimulation,
        tmp_path: Path,
        monkeypatch: pytest.MonkeyPatch,
        caplog: pytest.LogCaptureFixture,
    ):
        """The later file is staged as `<stem>_2.nc` and ROMS lists both in order."""
        monkeypatch.setenv(ENV_CSTAR_DATA_HOME, str(tmp_path))
        earlier, later = self._chain(tmp_path)
        sim = self._sim(
            stub_romssimulation,
            ROMSCarbonateSensitivity(location=earlier),
            ROMSCarbonateSensitivity(location=later),
        )
        sim.use_pio = True

        with caplog.at_level(logging.INFO, logger=sim.log.name):
            names = self._names(sim)
        assert names == ["", "output_cdrgas.20120219000000_2.nc"]
        assert f"{later} -> output_cdrgas.20120219000000_2.nc" in caplog.text

        staged_dir = tmp_path / "staged"
        for inp, name in sim._input_staging_names():
            if inp in sim._forcing_datasets:
                inp.get(staged_dir, name=name)

        assert sim._forcing_paths == [
            staged_dir / self.NAME,
            staged_dir / "output_cdrgas.20120219000000_2.nc",
        ]
        assert (staged_dir / "output_cdrgas.20120219000000_2.nc").resolve() == Path(
            later
        ).resolve()

    def test_partitioned_pieces_follow_the_staged_name(
        self,
        stub_romssimulation: ROMSSimulation,
        tmp_path: Path,
        monkeypatch: pytest.MonkeyPatch,
    ):
        """Without ParallelIO, the renamed file's partition pieces carry its staged
        name and ROMS is pointed at `<stem>_2.nc`.
        """
        monkeypatch.setenv(ENV_CSTAR_DATA_HOME, str(tmp_path))
        earlier, later = self._chain(tmp_path)
        sim = self._sim(
            stub_romssimulation,
            ROMSCarbonateSensitivity(location=earlier),
            ROMSCarbonateSensitivity(location=later),
        )
        sim.use_pio = False
        np_xi, np_eta = 2, 1

        staged_dir = tmp_path / "staged"
        for inp, name in sim._input_staging_names():
            if inp in sim._forcing_datasets:
                inp.get(staged_dir, name=name)
                (staged,) = inp._working_copy_files()
                for i in range(np_xi * np_eta):
                    suffix = ROMSPartitioning.suffix(i, np_xi * np_eta)
                    Path(f"{staged.with_suffix('')}{suffix}").write_text("x")
                inp.attach_partitions(np_xi, np_eta)

        assert sim._forcing_paths == [
            staged_dir / self.NAME,
            staged_dir / "output_cdrgas.20120219000000_2.nc",
        ]

    def test_overlapping_times_are_refused(
        self, stub_romssimulation: ROMSSimulation, tmp_path: Path
    ):
        """Files whose times overlap are refused, naming both locations."""
        T = self.T
        a = self._write(tmp_path / "a" / self.NAME, ddic_dco2_time=[T - 1, T + 1])
        b = self._write(tmp_path / "b" / self.NAME, ddic_dco2_time=[T, T + 2])
        sim = self._sim(
            stub_romssimulation,
            ROMSCarbonateSensitivity(location=a),
            ROMSCarbonateSensitivity(location=b),
        )

        with pytest.raises(ValueError, match="share a name") as exc_info:
            sim._input_staging_names()

        message = str(exc_info.value)
        assert self.NAME in message
        assert a in message
        assert b in message
        assert "point `path:` at it" in message

    def test_files_listed_in_reverse_order_are_refused(
        self, stub_romssimulation: ROMSSimulation, tmp_path: Path
    ):
        """The right times in the wrong order are not staged side by side."""
        earlier, later = self._chain(tmp_path)
        sim = self._sim(
            stub_romssimulation,
            ROMSCarbonateSensitivity(location=later),
            ROMSCarbonateSensitivity(location=earlier),
        )

        with pytest.raises(ValueError, match="share a name"):
            sim._input_staging_names()

    def test_the_same_file_twice_is_refused(
        self, stub_romssimulation: ROMSSimulation, tmp_path: Path
    ):
        """One file reached through two spellings is not a pair of chained files."""
        earlier, _ = self._chain(tmp_path)
        link = tmp_path / "link"
        link.symlink_to(Path(earlier).parent)
        sim = self._sim(
            stub_romssimulation,
            ROMSCarbonateSensitivity(location=earlier),
            ROMSCarbonateSensitivity(location=str(link / self.NAME)),
        )

        with pytest.raises(ValueError, match="share a name"):
            sim._input_staging_names()

    def test_different_dataset_classes_are_refused(
        self, stub_romssimulation: ROMSSimulation, tmp_path: Path
    ):
        """A name shared by datasets of two classes is refused."""
        earlier, later = self._chain(tmp_path)
        sim = self._sim(stub_romssimulation, ROMSCarbonateSensitivity(location=earlier))
        sim.forcing_corrections = [ROMSForcingCorrections(location=later)]

        with pytest.raises(ValueError, match="share a name"):
            sim._input_staging_names()

    def test_files_sharing_no_time_variable_are_refused(
        self, stub_romssimulation: ROMSSimulation, tmp_path: Path
    ):
        """Without a shared time variable there is nothing to order the files by."""
        a = self._write(tmp_path / "a" / self.NAME, ddic_dco2_time=[1.0, 2.0])
        b = self._write(tmp_path / "b" / self.NAME, bry_time=[3.0, 4.0])
        sim = self._sim(
            stub_romssimulation,
            ROMSCarbonateSensitivity(location=a),
            ROMSCarbonateSensitivity(location=b),
        )

        with pytest.raises(ValueError, match="share a name"):
            sim._input_staging_names()

    def test_new_name_skips_names_already_used(
        self, stub_romssimulation: ROMSSimulation, tmp_path: Path
    ):
        """A staged input already called `<stem>_2.nc` pushes the rename to `_3`."""
        earlier, later = self._chain(tmp_path)
        taken = self._write(
            tmp_path / "c" / "output_cdrgas.20120219000000_2.nc", ddic_dco2_time=[0.0]
        )
        sim = self._sim(
            stub_romssimulation,
            ROMSCarbonateSensitivity(location=earlier),
            ROMSCarbonateSensitivity(location=later),
        )
        sim.forcing_corrections = [ROMSForcingCorrections(location=taken)]

        assert self._names(sim) == ["", "", "output_cdrgas.20120219000000_3.nc"]

    def test_every_unresolvable_name_is_reported_at_once(
        self, stub_romssimulation: ROMSSimulation, tmp_path: Path
    ):
        """One error lists every shared name that cannot be resolved."""
        a1 = self._write(tmp_path / "a1" / "one.nc", ddic_dco2_time=[1.0])
        a2 = self._write(tmp_path / "a2" / "one.nc", ddic_dco2_time=[0.0])
        b1 = self._write(tmp_path / "b1" / "two.nc", ddic_dco2_time=[1.0])
        b2 = self._write(tmp_path / "b2" / "two.nc", ddic_dco2_time=[0.0])
        sim = self._sim(
            stub_romssimulation,
            *(ROMSCarbonateSensitivity(location=x) for x in (a1, a2, b1, b2)),
        )

        with pytest.raises(ValueError) as exc_info:
            sim._input_staging_names()

        message = str(exc_info.value)
        for item in ("one.nc", "two.nc", a1, a2, b1, b2):
            assert item in message

    @mock.patch.object(ROMSInputDataset, "get")
    @mock.patch.object(AdditionalCode, "get")
    @mock.patch.object(ExternalCodeBase, "setup")
    def test_setup_refuses_before_clobbering(
        self,
        mock_externalcodebase_setup: mock.Mock,
        mock_additionalcode_get: mock.Mock,
        mock_inputdataset_get: mock.Mock,
        stub_romssimulation: ROMSSimulation,
        tmp_path: Path,
    ):
        """An unresolvable name stops `setup(clobber=True)` before it deletes anything."""
        T = self.T
        a = self._write(tmp_path / "a" / self.NAME, ddic_dco2_time=[T - 1, T + 1])
        b = self._write(tmp_path / "b" / self.NAME, ddic_dco2_time=[T, T + 2])
        sim = self._sim(
            stub_romssimulation,
            ROMSCarbonateSensitivity(location=a),
            ROMSCarbonateSensitivity(location=b),
        )
        keep = sim.fs_manager.input_datasets_dir / "keep.txt"
        keep.parent.mkdir(parents=True)
        keep.write_text("x")
        old_output = sim.fs_manager.output_dir / "output_his.20120101000000.nc"
        old_output.parent.mkdir(parents=True, exist_ok=True)
        old_output.touch()

        with pytest.raises(ValueError, match="share a name"):
            sim.setup(clobber=True)

        assert keep.exists()
        assert old_output.exists()
        mock_inputdataset_get.assert_not_called()

    @mock.patch.object(ROMSSimulation, "_validate_build_flags")
    @mock.patch("cstar.roms.simulation.verify_roms_linkage")
    @mock.patch.object(ROMSExternalCodeBase, "attach")
    @mock.patch.object(MARBLExternalCodeBase, "attach")
    @mock.patch.object(ROMSInputDataset, "partition")
    def test_attach_finds_the_renamed_file(
        self,
        mock_partition: mock.Mock,
        mock_marbl_attach: mock.Mock,
        mock_roms_attach: mock.Mock,
        mock_verify_linkage: mock.Mock,
        mock_validate_flags: mock.Mock,
        stub_romssimulation: ROMSSimulation,
        tmp_path: Path,
    ):
        """Resuming adopts the later file under its `_2` name."""
        earlier, later = self._chain(tmp_path)
        sim = self._sim(
            stub_romssimulation,
            ROMSCarbonateSensitivity(location=earlier),
            ROMSCarbonateSensitivity(location=later),
        )
        assert sim.compile_time_code
        TestAttach._stage_additional_code(
            sim.compile_time_code, sim.fs_manager.compile_time_code_dir
        )
        TestAttach._stage_additional_code(
            sim.runtime_code, sim.fs_manager.runtime_code_dir
        )
        np_xi, np_eta = sim.discretization.n_procs_x, sim.discretization.n_procs_y
        assert np_xi is not None and np_eta is not None
        input_dir = sim.fs_manager.input_datasets_dir
        for inp, name in sim._input_staging_names():
            path = TestAttach._stage_input_dataset(input_dir, inp, np_xi, np_eta)
            if name:
                renamed = path.with_name(name)
                path.rename(renamed)
                for i in range(np_xi * np_eta):
                    suffix = ROMSPartitioning.suffix(i, np_xi * np_eta)
                    Path(f"{path.with_suffix('')}{suffix}").rename(
                        f"{renamed.with_suffix('')}{suffix}"
                    )
        (sim.fs_manager.compile_time_code_dir / "roms").write_text("binary")

        sim.attach()

        second = sim.carbonate_sensitivity[1]
        assert isinstance(second.working_copy, StagedFile)
        assert (
            second.working_copy.path == input_dir / "output_cdrgas.20120219000000_2.nc"
        )

    @mock.patch.object(ROMSSimulation, "_validate_build_flags")
    @mock.patch("cstar.roms.simulation.verify_roms_linkage")
    @mock.patch.object(ROMSExternalCodeBase, "attach")
    @mock.patch.object(MARBLExternalCodeBase, "attach")
    @mock.patch.object(ROMSInputDataset, "partition")
    def test_attach_reports_a_clash_and_still_checks_every_input(
        self,
        mock_partition: mock.Mock,
        mock_marbl_attach: mock.Mock,
        mock_roms_attach: mock.Mock,
        mock_verify_linkage: mock.Mock,
        mock_validate_flags: mock.Mock,
        stub_romssimulation: ROMSSimulation,
        tmp_path: Path,
    ):
        """On resume, a name clash is reported and every input is still checked."""
        a = self._write(tmp_path / "a" / self.NAME, ddic_dco2_time=[0.0, 2.0])
        b = self._write(tmp_path / "b" / self.NAME, ddic_dco2_time=[1.0, 3.0])
        sim = self._sim(
            stub_romssimulation,
            ROMSCarbonateSensitivity(location=a),
            ROMSCarbonateSensitivity(location=b),
        )
        expected = [
            inp for inp in sim.input_datasets if sim._overlaps_simulation_dates(inp)
        ]

        with (
            mock.patch.object(
                ROMSInputDataset,
                "attach",
                autospec=True,
                side_effect=FileNotFoundError("not staged"),
            ) as mock_attach,
            mock.patch.object(
                ROMSInputDataset,
                "get",
                autospec=True,
                side_effect=FileNotFoundError("not staged"),
            ),
            pytest.raises(CstarExpectationFailed) as exc_info,
        ):
            sim.attach()

        assert "share a name" in str(exc_info.value)
        assert [c.args[0] for c in mock_attach.call_args_list] == expected


class TestForcingWindow:
    """Tests for the forcing-window trim: forcing files holding no record ROMS
    reads in the run window are neither staged nor listed in `frcfiles`.
    """

    # day offsets from 2025-01-01 of four month-like files' first/last records
    SPANS: ClassVar[list[tuple[float, float]]] = [
        (0, 30),
        (31, 59),
        (60, 89),
        (90, 119),
    ]

    @staticmethod
    def _write(path: Path, first: float, last: float) -> str:
        """Write a tiny surface file with daily records from `first` to `last`."""
        path.parent.mkdir(parents=True, exist_ok=True)
        t = np.arange(first, last + 1.0)
        xr.Dataset(
            {
                "time": ("time", t),
                "data": (("time", "b"), np.zeros((t.size, 2))),
            },
            attrs={"model_reference_date": "2025-01-01 00:00:00"},
        ).to_netcdf(path)
        return str(path)

    def _files(self, tmp_path: Path) -> list[str]:
        return [
            self._write(tmp_path / "src" / f"f{i}.nc", a, b)
            for i, (a, b) in enumerate(self.SPANS)
        ]

    @staticmethod
    def _sim(
        sim: ROMSSimulation,
        locations: list[str],
        start_day: float,
        end_day: float,
    ) -> ROMSSimulation:
        """Make `locations` the simulation's only forcing, over the given days."""
        sim.tidal_forcing = None
        sim.river_forcing = None
        sim.boundary_forcing = []
        sim.forcing_corrections = []
        sim.carbonate_sensitivity = []
        sim.surface_forcing = [ROMSSurfaceForcing(location=loc) for loc in locations]
        sim.start_date = datetime(2025, 1, 1) + timedelta(days=start_day)
        sim.end_date = datetime(2025, 1, 1) + timedelta(days=end_day)
        return sim

    @staticmethod
    def _names(sim: ROMSSimulation) -> list[str]:
        forcing = sim._forcing_datasets
        return [
            inp.source.basename
            for inp, _ in sim._input_staging_names()
            if inp in forcing
        ]

    def test_outer_files_are_not_staged_or_listed(
        self,
        stub_romssimulation: ROMSSimulation,
        tmp_path: Path,
        monkeypatch: pytest.MonkeyPatch,
    ):
        """Only the file bracketing the window is staged, and `frcfiles` lists it."""
        monkeypatch.setenv(ENV_CSTAR_DATA_HOME, str(tmp_path))
        sim = self._sim(stub_romssimulation, self._files(tmp_path), 40, 50)
        assert self._names(sim) == ["f1.nc"]

    def test_forcing_paths_list_kept_files_in_order(
        self,
        stub_romssimulation: ROMSSimulation,
        tmp_path: Path,
        monkeypatch: pytest.MonkeyPatch,
    ):
        """Staged files appear in `frcfiles` in their original order."""
        monkeypatch.setenv(ENV_CSTAR_DATA_HOME, str(tmp_path))
        sim = self._sim(stub_romssimulation, self._files(tmp_path), 25, 50)
        sim.use_pio = True
        staged_dir = tmp_path / "staged"
        for inp, name in sim._input_staging_names():
            if inp in sim._forcing_datasets:
                inp.get(staged_dir, name=name)
        assert sim._forcing_paths == [staged_dir / "f0.nc", staged_dir / "f1.nc"]

    @mock.patch.object(
        AdditionalCode,
        "exists_locally",
        new_callable=mock.PropertyMock,
        return_value=True,
    )
    def test_is_setup_ignores_unstaged_file(
        self,
        mock_additionalcode_exists: mock.Mock,
        stub_romssimulation: ROMSSimulation,
        tmp_path: Path,
        monkeypatch: pytest.MonkeyPatch,
    ):
        """A trimmed file that was never staged does not make `is_setup` False."""
        monkeypatch.setenv(ENV_CSTAR_DATA_HOME, str(tmp_path))
        sim = self._sim(stub_romssimulation, self._files(tmp_path), 40, 50)
        with (
            mock.patch.object(
                ROMSExternalCodeBase, "is_configured", new_callable=mock.PropertyMock
            ),
            mock.patch.object(
                MARBLExternalCodeBase, "is_configured", new_callable=mock.PropertyMock
            ),
            mock.patch.object(
                ROMSSimulation,
                "input_datasets",
                new_callable=mock.PropertyMock,
                return_value=sim._forcing_datasets,
            ),
        ):
            assert not sim.is_setup
            kept = sim.surface_forcing[1]
            kept.get(tmp_path / "staged")
            assert sim.is_setup

    @mock.patch.object(ROMSSimulation, "_validate_build_flags")
    @mock.patch("cstar.roms.simulation.verify_roms_linkage")
    @mock.patch.object(ROMSExternalCodeBase, "attach")
    @mock.patch.object(MARBLExternalCodeBase, "attach")
    @mock.patch.object(ROMSInputDataset, "partition")
    def test_attach_fallback_uses_the_same_set(
        self,
        mock_partition: mock.Mock,
        mock_marbl_attach: mock.Mock,
        mock_roms_attach: mock.Mock,
        mock_verify_linkage: mock.Mock,
        mock_validate_flags: mock.Mock,
        stub_romssimulation: ROMSSimulation,
        tmp_path: Path,
    ):
        """When names clash, `attach` still checks only the datasets `setup` stages."""
        locations = self._files(tmp_path)
        # two same-named, overlapping files (a refused clash) plus one far outside
        clash_a = self._write(tmp_path / "a" / "x.nc", 0, 200)
        clash_b = self._write(tmp_path / "b" / "x.nc", 100, 300)
        far = self._write(tmp_path / "far" / "far.nc", 2000, 2100)
        sim = self._sim(
            stub_romssimulation, [clash_a, clash_b, locations[0], far], 40, 50
        )
        expected = sim._staged_inputs()
        assert sim.surface_forcing[3] not in expected

        with (
            mock.patch.object(
                ROMSInputDataset,
                "attach",
                autospec=True,
                side_effect=FileNotFoundError("not staged"),
            ) as mock_attach,
            mock.patch.object(
                ROMSInputDataset,
                "get",
                autospec=True,
                side_effect=FileNotFoundError("not staged"),
            ),
            pytest.raises(CstarExpectationFailed) as exc_info,
        ):
            sim.attach()

        assert "share a name" in str(exc_info.value)
        assert [c.args[0] for c in mock_attach.call_args_list] == expected

    def test_remote_source_is_kept_and_never_read(
        self,
        stub_romssimulation: ROMSSimulation,
        tmp_path: Path,
        monkeypatch: pytest.MonkeyPatch,
        mocksourcedata_remote_file: Callable[..., SourceData],
    ):
        """A remote forcing file is kept without being opened."""
        monkeypatch.setenv(ENV_CSTAR_DATA_HOME, str(tmp_path))
        locations = self._files(tmp_path)
        sim = self._sim(stub_romssimulation, locations, 40, 50)
        remote = ROMSSurfaceForcing(location=locations[0])
        remote.source = mocksourcedata_remote_file(
            location="https://example.com/remote.nc"
        )
        sim.surface_forcing = [remote, *sim.surface_forcing]

        with mock.patch(
            "cstar.roms.simulation.read_file_times", wraps=read_file_times
        ) as reader:
            assert self._names(sim) == ["remote.nc", "f1.nc"]
        assert sorted(c.args[0] for c in reader.call_args_list) == sorted(
            Path(p) for p in locations
        )

    def test_partitioned_source_reads_piece_zero(
        self,
        stub_romssimulation: ROMSSimulation,
        tmp_path: Path,
        monkeypatch: pytest.MonkeyPatch,
    ):
        """A partitioned source is read from its first piece only."""
        monkeypatch.setenv(ENV_CSTAR_DATA_HOME, str(tmp_path))
        sim = self._sim(stub_romssimulation, [], 40, 50)
        piece0 = self._write(tmp_path / "p" / "f.0.nc", 31, 59)
        shutil.copy(piece0, tmp_path / "p" / "f.1.nc")
        part = ROMSSurfaceForcing(location=piece0, source_np_xi=2, source_np_eta=1)
        with mock.patch(
            "cstar.roms.simulation.read_file_times", wraps=read_file_times
        ) as reader:
            times = sim._dataset_file_times(part)
        assert [c.args[0] for c in reader.call_args_list] == [Path(piece0)]
        assert times is not None
        assert times.first == datetime(2025, 2, 1)

    def _pieces(
        self, directory: Path, stem: str, with_records: tuple[bool, bool]
    ) -> ROMSSurfaceForcing:
        """A two-piece partitioned dataset; a piece without records is empty."""
        directory.mkdir(parents=True, exist_ok=True)
        locations = []
        for i, has in enumerate(with_records):
            path = directory / f"{stem}.{i}.nc"
            if has:
                self._write(path, 31, 59)
            else:
                xr.Dataset(
                    {
                        "time": ("time", np.array([], dtype=float)),
                        "data": (("time", "b"), np.zeros((0, 2))),
                    },
                    attrs={"model_reference_date": "2025-01-01 00:00:00"},
                ).to_netcdf(path)
            locations.append(str(path))
        return ROMSSurfaceForcing(
            location=locations[0], source_np_xi=2, source_np_eta=1
        )

    def test_partitioned_source_skips_a_piece_without_records(
        self,
        stub_romssimulation: ROMSSimulation,
        tmp_path: Path,
        monkeypatch: pytest.MonkeyPatch,
    ):
        """Piece 0 has no records (a rank without boundary points): piece 1 is
        read, the next dataset of the kind starts there, and the trim applies.
        """
        monkeypatch.setenv(ENV_CSTAR_DATA_HOME, str(tmp_path))
        locations = self._files(tmp_path)
        sim = self._sim(stub_romssimulation, [locations[0], locations[2]], 40, 50)
        first = self._pieces(tmp_path / "p", "f", (False, True))
        second = self._pieces(tmp_path / "q", "g", (False, True))
        sim.surface_forcing = [
            sim.surface_forcing[0],
            first,
            second,
            sim.surface_forcing[1],
        ]

        with mock.patch(
            "cstar.roms.simulation.read_file_times", wraps=read_file_times
        ) as reader:
            times = sim._dataset_file_times(first)
            assert times is not None
            assert times.first == datetime(2025, 2, 1)
            sim._dataset_file_times(second)
            names = self._names(sim)
        calls = [c.args[0].name for c in reader.call_args_list]
        assert calls[:3] == ["f.0.nc", "f.1.nc", "g.1.nc"]
        assert "g.0.nc" not in calls
        # first and second hold the same records, so the bracket keeps both
        assert "f0.nc" not in names and "f2.nc" not in names
        assert names == ["f.0.nc", "g.0.nc"]

    def test_partitioned_source_without_records_is_kept(
        self,
        stub_romssimulation: ROMSSimulation,
        tmp_path: Path,
        monkeypatch: pytest.MonkeyPatch,
    ):
        """When no piece has records the dataset is unknown and kept."""
        monkeypatch.setenv(ENV_CSTAR_DATA_HOME, str(tmp_path))
        locations = self._files(tmp_path)
        sim = self._sim(stub_romssimulation, locations, 40, 50)
        empty = self._pieces(tmp_path / "e", "e", (False, False))
        sim.surface_forcing = [*sim.surface_forcing, empty]
        assert sim._dataset_file_times(empty) is None
        assert self._names(sim) == ["f1.nc", "e.0.nc"]

    def test_each_file_is_read_once(
        self,
        stub_romssimulation: ROMSSimulation,
        tmp_path: Path,
        monkeypatch: pytest.MonkeyPatch,
    ):
        """Repeated queries read every source file a single time."""
        monkeypatch.setenv(ENV_CSTAR_DATA_HOME, str(tmp_path))
        sim = self._sim(stub_romssimulation, self._files(tmp_path), 40, 50)
        with mock.patch(
            "cstar.roms.simulation.read_file_times", wraps=read_file_times
        ) as reader:
            for _ in range(3):
                sim._input_staging_names()
                sim._forcing_outside_window()
                sim._staged_inputs()
        assert reader.call_count == 4

    def test_restart_start_keeps_earlier_file(
        self,
        stub_romssimulation: ROMSSimulation,
        tmp_path: Path,
        monkeypatch: pytest.MonkeyPatch,
    ):
        """Initial conditions earlier than `start_date` pull the bracket back."""
        monkeypatch.setenv(ENV_CSTAR_DATA_HOME, str(tmp_path))
        spans = [(0, 9), (10, 19), (20, 40)]
        locations = [
            self._write(tmp_path / "src" / f"g{i}.nc", a, b)
            for i, (a, b) in enumerate(spans)
        ]
        sim = self._sim(stub_romssimulation, locations, 40, 50)
        assert self._names(sim) == ["g2.nc"]

        # ROMS starts from the restart's time, day 12 (2025-01-13)
        ic = self._write(tmp_path / "ic" / "run_rst.20250113000000.nc", 0, 1)
        sim.initial_conditions = ROMSInitialConditions(location=ic)
        assert sim._roms_start() == datetime(2025, 1, 13)
        assert self._names(sim) == ["g1.nc", "g2.nc"]

    def test_ntimes_override_keeps_files_after_the_start(
        self,
        stub_romssimulation: ROMSSimulation,
        tmp_path: Path,
        monkeypatch: pytest.MonkeyPatch,
    ):
        """With `ntimes` set by hand the run length is unknown, so the end is open."""
        monkeypatch.setenv(ENV_CSTAR_DATA_HOME, str(tmp_path))
        sim = self._sim(stub_romssimulation, self._files(tmp_path), 25, 50)
        assert self._names(sim) == ["f0.nc", "f1.nc"]

        sim.namelist_overrides = {"time_stepping": {"ntimes": 5}}
        assert sim._ntimes_overridden()
        assert self._names(sim) == ["f0.nc", "f1.nc", "f2.nc", "f3.nc"]

    def test_replaced_datasets_do_not_hit_a_stale_memo(
        self,
        stub_romssimulation: ROMSSimulation,
        tmp_path: Path,
        monkeypatch: pytest.MonkeyPatch,
    ):
        """New dataset objects at the same paths are trimmed again."""
        monkeypatch.setenv(ENV_CSTAR_DATA_HOME, str(tmp_path))
        locations = self._files(tmp_path)
        sim = self._sim(stub_romssimulation, locations, 40, 50)
        assert self._names(sim) == ["f1.nc"]
        sim.surface_forcing = [ROMSSurfaceForcing(location=loc) for loc in locations]
        assert self._names(sim) == ["f1.nc"]

    def test_file_not_written_yet_is_not_memoized(
        self,
        stub_romssimulation: ROMSSimulation,
        tmp_path: Path,
        monkeypatch: pytest.MonkeyPatch,
    ):
        """A missing local file is kept and asked again once it exists."""
        monkeypatch.setenv(ENV_CSTAR_DATA_HOME, str(tmp_path))
        locations = self._files(tmp_path)
        sim = self._sim(stub_romssimulation, locations, 40, 50)
        late = ROMSSurfaceForcing(location=locations[3])
        Path(locations[3]).rename(tmp_path / "moved.nc")
        sim.surface_forcing = [*sim.surface_forcing[:3], late]

        with mock.patch(
            "cstar.roms.simulation.read_file_times", wraps=read_file_times
        ) as reader:
            assert sim._dataset_file_times(late) is None
            assert late.source.location not in sim._file_times_memo
            assert sim._window_memo is None or sim._window_memo[1] == frozenset()
            sim._forcing_outside_window()
            assert sim._window_memo is None
            (tmp_path / "moved.nc").rename(locations[3])
            assert self._names(sim) == ["f1.nc"]
        assert Path(locations[3]) in [c.args[0] for c in reader.call_args_list]

    def test_logs_once_per_window(
        self,
        stub_romssimulation: ROMSSimulation,
        tmp_path: Path,
        monkeypatch: pytest.MonkeyPatch,
        caplog: pytest.LogCaptureFixture,
    ):
        """The trim is announced at INFO once, not on every query."""
        monkeypatch.setenv(ENV_CSTAR_DATA_HOME, str(tmp_path))
        sim = self._sim(stub_romssimulation, self._files(tmp_path), 40, 50)
        with caplog.at_level(logging.INFO, logger=sim.log.name):
            for _ in range(3):
                sim._input_staging_names()
        assert caplog.text.count("Staging 1 of 4 surface forcing files") == 1
        assert (
            "for 2025-02-10 00:00 to 2025-02-20 00:00; the others hold no "
            "records ROMS reads in this window"
        ) in caplog.text


def _write_forcing(
    path: Path,
    first: float,
    last: float,
    variable: str = "data",
    time_variable: str = "time",
    cyclic: bool = False,
) -> str:
    """Write a tiny forcing file with daily records from day `first` to `last`
    (days since 2025-01-01) and return its location.
    """
    path.parent.mkdir(parents=True, exist_ok=True)
    t = np.arange(first, last + 1.0)
    xr.Dataset(
        {
            time_variable: (
                time_variable,
                t,
                {"cycle_length": 365.0} if cyclic else {},
            ),
            variable: ((time_variable, "b"), np.zeros((t.size, 2))),
        },
        attrs={"model_reference_date": "2025-01-01 00:00:00"},
    ).to_netcdf(path)
    return str(path)


class TestForcingCoverage:
    """Tests for `ROMSSimulation._validate_forcing_coverage`: a run whose staged
    forcing does not span `[R, R + ntimes * dt]` is refused before the build.
    """

    DAY = 86400.0

    @staticmethod
    def _nml(
        dt: float = 86400.0,
        ntimes: int | None = None,
        river: bool = True,
        online: bool = False,
    ) -> RomsNamelistV0_9_0:
        nml = RomsNamelistV0_9_0.read(EXAMPLE_NAMELIST_V0_9_0)
        nml.time_stepping.dt = dt
        if ntimes is not None:
            nml.time_stepping.ntimes = ntimes
        nml.river_frc_settings.river_source = river
        nml.river_frc_settings.river_analytical = False
        nml.cdr_lite_settings.cdr_online_carbonate_sensitivity = online
        return nml

    def _sim(
        self,
        sim: ROMSSimulation,
        tmp_path: Path,
        spans: list[tuple[float, float]],
        start_day: float = 40,
        end_day: float = 50,
        cls: type[ROMSInputDataset] = ROMSSurfaceForcing,
        variable: str = "data",
        time_variable: str = "time",
    ) -> ROMSSimulation:
        """Stage `spans` as the only forcing, as `cls` datasets, over the days given."""
        sim.tidal_forcing = None
        sim.river_forcing = None
        sim.boundary_forcing = []
        sim.surface_forcing = []
        sim.forcing_corrections = []
        sim.carbonate_sensitivity = []
        datasets = []
        for i, (a, b) in enumerate(spans):
            loc = _write_forcing(
                tmp_path / "src" / f"f{i}.nc", a, b, variable, time_variable
            )
            ds = cls(location=loc)
            ds.get(tmp_path / "staged")
            datasets.append(ds)
        if cls is ROMSSurfaceForcing:
            sim.surface_forcing = datasets  # type: ignore[assignment]
        elif cls is ROMSCarbonateSensitivity:
            sim.carbonate_sensitivity = datasets  # type: ignore[assignment]
        elif cls is ROMSRiverForcing:
            sim.river_forcing = datasets[0]  # type: ignore[assignment]
        sim.start_date = datetime(2025, 1, 1) + timedelta(days=start_day)
        sim.end_date = datetime(2025, 1, 1) + timedelta(days=end_day)
        return sim

    @staticmethod
    def _check(sim: ROMSSimulation, nml: Any, cdr_lite: bool = False) -> None:
        with (
            mock.patch.object(
                ROMSSimulation,
                "_read_raw_namelist",
                return_value=(nml, type(nml), "0.9.0"),
            ),
            mock.patch.object(
                ROMSSimulation,
                "_active_cppdefs_for_precheck",
                return_value={"cdr_lite": cdr_lite},
            ),
        ):
            sim._validate_forcing_coverage()

    def test_start_refused(self, stub_romssimulation, tmp_path):
        """Forcing that begins after the run starts is refused, naming everything."""
        sim = self._sim(stub_romssimulation, tmp_path, [(45, 60)])
        with pytest.raises(ValueError) as exc_info:
            self._check(sim, self._nml())
        msg = str(exc_info.value)
        assert "reads forcing from 2025-02-10 00:00 to 2025-02-20 00:00, but" in msg
        assert "surface forcing f0.nc" in msg
        assert "data" in msg
        assert "from 2025-02-15 00:00 to 2025-03-02 00:00" in msg
        assert "First available forcing record is past current time" in msg
        assert "Ran out of time records" not in msg
        assert "shorten the run" in msg

    def test_end_refused(self, stub_romssimulation, tmp_path):
        """Forcing that ends before the run ends is refused."""
        sim = self._sim(stub_romssimulation, tmp_path, [(30, 45)])
        with pytest.raises(ValueError) as exc_info:
            self._check(sim, self._nml())
        msg = str(exc_info.value)
        assert "Ran out of time records" in msg
        assert "First available forcing record" not in msg

    def test_exact_cover_passes(self, stub_romssimulation, tmp_path):
        """Records exactly at R and at R_end are enough."""
        sim = self._sim(stub_romssimulation, tmp_path, [(40, 50)])
        self._check(sim, self._nml())

    def test_end_uses_dt(self, stub_romssimulation, tmp_path):
        """A 10.5-day run at dt of one day takes 10 steps and needs 10 days."""
        sim = self._sim(stub_romssimulation, tmp_path, [(40, 50)], end_day=50.5)
        self._check(sim, self._nml())

    def test_ntimes_override_extends_the_end(self, stub_romssimulation, tmp_path):
        """A larger `ntimes` override needs forcing up to R + ntimes * dt."""
        sim = self._sim(stub_romssimulation, tmp_path, [(40, 50)])
        sim.namelist_overrides = {"time_stepping": {"ntimes": 15}}
        with pytest.raises(ValueError, match="to 2025-02-25 00:00, but"):
            self._check(sim, self._nml(ntimes=15))

    def test_restart_timestamp_shifts_r(self, stub_romssimulation, tmp_path):
        """ROMS starts from the restart's time, so forcing must reach back to it."""
        sim = self._sim(stub_romssimulation, tmp_path, [(35, 65)])
        self._check(sim, self._nml())
        ic = _write_forcing(tmp_path / "ic" / "run_rst.20250201000000.nc", 0, 1)
        sim.initial_conditions = ROMSInitialConditions(location=ic)
        with pytest.raises(ValueError, match="from 2025-02-01 00:00 to") as exc_info:
            self._check(sim, self._nml())
        assert "First available forcing record" in str(exc_info.value)

    def test_carbonate_variables_ignored_unless_read(
        self, stub_romssimulation, tmp_path
    ):
        """Sensitivity variables are checked only when ROMS reads them from files."""
        sim = self._sim(
            stub_romssimulation,
            tmp_path,
            [(45, 60)],
            cls=ROMSCarbonateSensitivity,
            variable="ddic_dco2",
            time_variable="ddic_dco2_time",
        )
        self._check(sim, self._nml(), cdr_lite=False)
        self._check(sim, self._nml(online=True), cdr_lite=True)
        with pytest.raises(ValueError, match="ddic_dco2"):
            self._check(sim, self._nml(online=False), cdr_lite=True)

    def test_river_ignored_when_rivers_off(self, stub_romssimulation, tmp_path):
        """River forcing is not checked when ROMS does not read rivers."""
        sim = self._sim(
            stub_romssimulation,
            tmp_path,
            [(45, 60)],
            cls=ROMSRiverForcing,
            variable="river_volume",
            time_variable="river_time",
        )
        self._check(sim, self._nml(river=False))
        with pytest.raises(ValueError, match="river forcing"):
            self._check(sim, self._nml(river=True))

    def test_remote_file_of_the_kind_suppresses_the_check(
        self, stub_romssimulation, tmp_path, mocksourcedata_remote_file
    ):
        """An unreadable file of the same kind might hold the variable."""
        sim = self._sim(stub_romssimulation, tmp_path, [(45, 60)])
        remote = ROMSSurfaceForcing(location=sim.surface_forcing[0].source.location)
        remote.source = mocksourcedata_remote_file(
            location="https://example.com/remote.nc"
        )
        sim.surface_forcing = [remote, *sim.surface_forcing]
        with mock.patch.object(
            InputDataset,
            "exists_locally",
            new_callable=mock.PropertyMock,
            return_value=True,
        ):
            self._check(sim, self._nml())

    def test_cyclic_files_are_not_checked(self, stub_romssimulation, tmp_path):
        """A climatology repeats, so its records need not span the run."""
        sim = self._sim(stub_romssimulation, tmp_path, [(45, 60)])
        loc = _write_forcing(tmp_path / "src" / "clim.nc", 45, 60, cyclic=True)
        clim = ROMSSurfaceForcing(location=loc)
        clim.get(tmp_path / "staged")
        sim.surface_forcing = [clim]
        self._check(sim, self._nml())

    def test_no_dates_or_nothing_staged_is_skipped(self, stub_romssimulation, tmp_path):
        """Without dates or staged forcing nothing is checked."""
        sim = self._sim(stub_romssimulation, tmp_path, [(45, 60)])
        sim.end_date = None
        self._check(sim, self._nml())

    @mock.patch.object(ROMSInputDataset, "partition")
    @mock.patch.object(ROMSSimulation, "_validate_pio_inputs")
    @mock.patch.object(ROMSSimulation, "_validate_reference_dates")
    def test_pre_run_runs_the_check(
        self, mock_ref, mock_pio, mock_partition, stub_romssimulation
    ):
        """`pre_run` runs the coverage check after the river check."""
        with (
            mock.patch.object(ROMSSimulation, "_validate_carbonate_sensitivity_inputs"),
            mock.patch.object(ROMSSimulation, "_validate_river_count"),
            mock.patch.object(
                ROMSSimulation,
                "_validate_forcing_coverage",
                side_effect=ValueError("coverage"),
            ),
            pytest.raises(ValueError, match="coverage"),
        ):
            stub_romssimulation.pre_run()

    @mock.patch.object(ROMSInputDataset, "partition")
    @mock.patch.object(ROMSSimulation, "_validate_pio_inputs")
    @mock.patch.object(ROMSSimulation, "_validate_reference_dates")
    def test_pre_run_runs_the_offline_physics_check(
        self, mock_ref, mock_pio, mock_partition, stub_romssimulation
    ):
        """`pre_run` refuses offline physics that do not fit the namelist."""
        with (
            mock.patch.object(ROMSSimulation, "_validate_carbonate_sensitivity_inputs"),
            mock.patch.object(
                ROMSSimulation,
                "_validate_offline_inputs",
                side_effect=ValueError("offline physics mismatch"),
            ) as mock_validate,
            pytest.raises(ValueError, match="offline physics mismatch"),
        ):
            stub_romssimulation.pre_run()
        mock_validate.assert_called_once_with()

    @mock.patch.object(ROMSSimulation, "build")
    @mock.patch.object(ROMSInputDataset, "get")
    @mock.patch.object(AdditionalCode, "get")
    @mock.patch.object(ExternalCodeBase, "setup")
    def test_setup_runs_the_offline_physics_check(
        self, mock_setup, mock_ac_get, mock_get, mock_build, stub_romssimulation
    ):
        """`setup` runs it once everything is staged, before the build."""
        with (
            mock.patch.object(ROMSSimulation, "_validate_carbonate_sensitivity_inputs"),
            mock.patch.object(
                ROMSSimulation,
                "_validate_offline_inputs",
                side_effect=ValueError("offline physics mismatch"),
            ),
            pytest.raises(ValueError, match="offline physics mismatch"),
        ):
            stub_romssimulation.setup()
        mock_build.assert_not_called()

    @mock.patch.object(ROMSSimulation, "build")
    @mock.patch.object(ROMSInputDataset, "get")
    @mock.patch.object(AdditionalCode, "get")
    @mock.patch.object(ExternalCodeBase, "setup")
    def test_setup_runs_the_check(
        self, mock_setup, mock_ac_get, mock_get, mock_build, stub_romssimulation
    ):
        """`setup` runs it once everything is staged, before the build."""
        with (
            mock.patch.object(ROMSSimulation, "_validate_carbonate_sensitivity_inputs"),
            mock.patch.object(ROMSSimulation, "_validate_river_count"),
            mock.patch.object(
                ROMSSimulation,
                "_validate_forcing_coverage",
                side_effect=ValueError("coverage"),
            ),
            pytest.raises(ValueError, match="coverage"),
        ):
            stub_romssimulation.setup()
        mock_build.assert_not_called()

    @mock.patch.object(ROMSExternalCodeBase, "attach")
    @mock.patch.object(MARBLExternalCodeBase, "attach")
    @mock.patch("cstar.roms.simulation.verify_roms_linkage")
    @mock.patch.object(ROMSSimulation, "_validate_build_flags")
    @mock.patch.object(ROMSInputDataset, "partition")
    @mock.patch.object(
        ROMSExternalCodeBase,
        "is_configured",
        new_callable=mock.PropertyMock,
        return_value=True,
    )
    @mock.patch.object(
        MARBLExternalCodeBase,
        "is_configured",
        new_callable=mock.PropertyMock,
        return_value=True,
    )
    @mock.patch.object(
        AdditionalCode,
        "exists_locally",
        new_callable=mock.PropertyMock,
        return_value=True,
    )
    @mock.patch.object(
        InputDataset,
        "exists_locally",
        new_callable=mock.PropertyMock,
        return_value=True,
    )
    @mock.patch.object(ROMSInputDataset, "get")
    def test_attach_raises_the_coverage_error_as_is(
        self,
        mock_get,
        mock_input_exists,
        mock_ac_exists,
        mock_marbl_configured,
        mock_roms_configured,
        mock_partition,
        mock_flags,
        mock_verify,
        mock_marbl_attach,
        mock_roms_attach,
        stub_romssimulation,
    ):
        """A resumed run is checked too, and the error is not the resume wrapper."""
        sim = stub_romssimulation
        assert sim.compile_time_code
        TestAttach._stage_additional_code(
            sim.compile_time_code, sim.fs_manager.compile_time_code_dir
        )
        TestAttach._stage_additional_code(
            sim.runtime_code, sim.fs_manager.runtime_code_dir
        )
        np_xi, np_eta = sim.discretization.n_procs_x, sim.discretization.n_procs_y
        assert np_xi is not None and np_eta is not None
        for inp in sim.input_datasets:
            TestAttach._stage_input_dataset(
                sim.fs_manager.input_datasets_dir, inp, np_xi, np_eta
            )
        (sim.fs_manager.compile_time_code_dir / "roms").write_text("binary")

        with (
            mock.patch.object(
                ROMSSimulation,
                "_validate_forcing_coverage",
                side_effect=ValueError("coverage"),
            ),
            pytest.raises(ValueError, match="^coverage$"),
        ):
            sim.attach()


_JOIN_STAMP = "20240101000000"


def _join_dirs(tmp_path: Path, joined: list[str]) -> tuple[Path, Path]:
    input_dir, output_dir = tmp_path / "in", tmp_path / "out"
    input_dir.mkdir()
    output_dir.mkdir()
    for name in [f"ocean_ext.{_JOIN_STAMP}.000.nc", f"ocean.{_JOIN_STAMP}.nc", *joined]:
        (input_dir / name).touch()
    return input_dir, output_dir


def test_extract_data_join_moves_each_childs_file(tmp_path: Path) -> None:
    names = [f"{c}_bry.{_JOIN_STAMP}.nc" for c in ("monterey", "salish-sea")]
    input_dir, output_dir = _join_dirs(tmp_path, names)

    with mock.patch("cstar.roms.simulation._run_cmd"):
        _extract_data_join_wildcard(
            f"ocean_ext.{_JOIN_STAMP}.*.nc",
            input_dir,
            output_dir,
            logging.getLogger("test"),
            ["monterey", "salish-sea"],
        )

    assert sorted(p.name for p in output_dir.iterdir()) == sorted(names)


def test_extract_data_join_names_the_missing_child(tmp_path: Path) -> None:
    input_dir, output_dir = _join_dirs(tmp_path, [f"monterey_bry.{_JOIN_STAMP}.nc"])

    with (
        mock.patch("cstar.roms.simulation._run_cmd"),
        pytest.raises(FileNotFoundError, match=r"'salish-sea'.*monterey_bry"),
    ):
        _extract_data_join_wildcard(
            f"ocean_ext.{_JOIN_STAMP}.*.nc",
            input_dir,
            output_dir,
            logging.getLogger("test"),
            ["monterey", "salish-sea"],
        )


class TestReleaseWithoutCppdefs:
    """A ucla-roms release without `cppdefs.opt` (0.17.0 on): MARBL and
    ParallelIO are `make` options, the feature switches are namelist settings,
    and the build needs no compile-time code. Each behaviour is checked beside
    the release that reads `cppdefs.opt`.
    """

    NEW_REF = "0.17.0"
    OLD_REF = "0.16.0"

    @staticmethod
    def _namelist_text(**settings: str | None) -> str:
        """The 0.17.0 template namelist with MARBL, CDR forcing and restarts on
        (what the stub's build flags agree with, and a run needs), and `settings` replaced; a setting given
        as None is left out.
        """
        values = {
            "use_marbl": ".true.",
            "cdr_source": ".true.",
            "cdr_forcing_type": "'parameterized'",
            "wrt_file_rst": ".true.",
            **settings,
        }
        text = EXAMPLE_NAMELIST_V0_17_0.read_text()
        for key, value in values.items():
            if value is None:
                text, n = re.subn(rf"^\s*{key}\s*=.*\n", "", text, flags=re.MULTILINE)
            else:
                text, n = re.subn(
                    rf"^(\s*{key}\s*=\s*)\S+",
                    rf"\g<1>{value}",
                    text,
                    flags=re.MULTILINE,
                )
            assert n == 1, key
        return text

    @pytest.fixture
    def new_sim(
        self, stub_romssimulation: ROMSSimulation, stageddatacollection_remote_files
    ) -> ROMSSimulation:
        """The stub pinned to 0.17.0, with no compile-time code, no ParallelIO
        and a staged namelist its build flags agree with.
        """
        sim = stub_romssimulation
        sim.codebase.source._identifier = self.NEW_REF
        sim.compile_time_code = None
        sim.use_pio = False
        sim.auto_tiling = False
        runtime_dir = sim.fs_manager.runtime_code_dir
        runtime_dir.mkdir(parents=True)
        sim.runtime_code._working_copy = stageddatacollection_remote_files(
            paths=[runtime_dir / f.basename for f in sim.runtime_code.source],
            sources=sim.runtime_code.source,
        )
        self._write_namelist(sim)
        return sim

    def _write_namelist(self, sim: ROMSSimulation, **settings: str | None) -> None:
        (sim.fs_manager.runtime_code_dir / sim._namelist_file).write_text(
            self._namelist_text(**settings)
        )

    @staticmethod
    def _run_build(sim: ROMSSimulation, *, makefile_text: str = "roms makefile") -> Any:
        """`build()` with the compiler and toolchain checks patched out and the
        ucla-roms clone a temporary directory; returns the `subprocess.run` mock.
        """
        with (
            mock.patch("cstar.roms.simulation.rpath_link_flags", return_value=None),
            mock.patch("cstar.roms.simulation.verify_roms_linkage"),
            mock.patch("cstar.roms.simulation.assert_single_toolchain_stack"),
            mock.patch("cstar.roms.simulation.explicit_mpi_wrapper", return_value=None),
            mock.patch("cstar.roms.simulation._get_sha256_hash", return_value="hash"),
            mock.patch("subprocess.run") as mock_run,
            tempfile.TemporaryDirectory() as tmpdir,
        ):
            mock_run.return_value = mock.MagicMock(returncode=0, stderr="")
            codebase = mock.MagicMock()
            codebase.working_copy.path = Path(tmpdir)
            codebase.working_copy.checkout_hash = "abc123"
            codebase.source.checkout_target = sim.codebase.source.checkout_target
            sim.codebase = codebase
            (Path(tmpdir) / "Work").mkdir()
            (Path(tmpdir) / "Work" / "Makefile").write_text(makefile_text)
            sim.build()
        return mock_run

    @staticmethod
    def _make_command(mock_run: Any) -> str:
        commands = [c.args[0] for c in mock_run.call_args_list]
        (command,) = [c for c in commands if c != "make compile_clean"]
        return command

    @pytest.mark.parametrize(
        ("ref", "marbl", "pio", "options"),
        [
            # releases that read cppdefs.opt take MARBL and PIO from it
            ("0.16.0", True, True, ""),
            ("0.16.0", False, False, ""),
            ("0.17.0", True, False, "MARBL=yes PIO=no "),
            ("0.17.0", False, True, "MARBL=no PIO=yes "),
        ],
    )
    def test_make_command(
        self,
        new_sim: ROMSSimulation,
        roms_compile_time_code: AdditionalCode,
        stageddatacollection_remote_files,
        ref: str,
        marbl: bool,
        pio: bool,
        options: str,
    ) -> None:
        """Only the release without `cppdefs.opt` passes `MARBL=` and `PIO=`."""
        sim = new_sim
        build_dir = sim.fs_manager.compile_time_code_dir
        if ref == self.OLD_REF:
            sim.codebase.source._identifier = ref
            sim.compile_time_code = roms_compile_time_code
            build_dir.mkdir(parents=True)
            sim.compile_time_code._working_copy = stageddatacollection_remote_files(
                paths=[build_dir / f.basename for f in sim.compile_time_code.source],
                sources=sim.compile_time_code.source,
            )
        if not marbl:
            sim.marbl_codebase = None
            self._write_namelist(sim, use_marbl=".false.")
        if pio:
            sim.use_pio = True

        mock_run = self._run_build(sim)

        compiler = get_sysmgr().environment.compiler
        assert self._make_command(mock_run) == f"make {options}COMPILER={compiler}"

    def test_build_without_compile_time_code(self, new_sim: ROMSSimulation) -> None:
        """The build directory is where compile-time code would have been staged,
        created if needed, and holds the pinned release's Makefile.
        """
        sim = new_sim
        build_dir = sim.fs_manager.compile_time_code_dir
        assert not build_dir.exists()

        self._run_build(sim)

        assert (build_dir / "Makefile").read_text() == "roms makefile"
        assert sim.exe_path == build_dir / "roms"
        assert sim._build_dir == build_dir

    def test_old_release_without_compile_time_code_is_refused(
        self, new_sim: ROMSSimulation
    ) -> None:
        """A release that reads `cppdefs.opt` is refused at the start of `build()`,
        naming the release and what the blueprint needs.
        """
        sim = new_sim
        sim.codebase.source._identifier = self.OLD_REF

        with (
            mock.patch("subprocess.run") as mock_run,
            pytest.raises(
                ValueError, match=r"'0\.16\.0' reads a compile-time cppdefs"
            ) as exc,
        ):
            sim.build()

        assert "code.compile_time" in str(exc.value)
        mock_run.assert_not_called()

    @mock.patch.object(ROMSInputDataset, "get")
    @mock.patch.object(AdditionalCode, "get")
    @mock.patch.object(ExternalCodeBase, "setup")
    def test_old_release_without_compile_time_code_is_refused_by_setup(
        self,
        mock_externalcodebase_setup,
        mock_additionalcode_get,
        mock_inputdataset_get,
        new_sim: ROMSSimulation,
    ) -> None:
        """A pin the blueprint cannot judge (a commit hash) is refused by `setup()`
        once the codebase names the release, before any input is staged.
        """
        sim = new_sim
        sim.codebase.source._identifier = self.OLD_REF

        # the fixture staged the runtime code into its own temporary directory
        with pytest.raises(ValueError, match=r"reads a compile-time cppdefs"):
            sim.setup(clobber=True)

        mock_externalcodebase_setup.assert_called()
        mock_inputdataset_get.assert_not_called()

    def test_the_recorded_schema_decides_the_release(
        self, new_sim: ROMSSimulation
    ) -> None:
        """The schema `build()` recorded wins over the one the pin selects."""
        sim = new_sim
        assert not sim._reads_cppdefs_opt()
        sim._namelist_schema = RomsNamelistV0_16_0
        assert sim._reads_cppdefs_opt()

    def test_ensure_makefile_replaces_an_earlier_copy(
        self, new_sim: ROMSSimulation
    ) -> None:
        """A Makefile left by an earlier build (of another release) is replaced by
        the pinned release's, including one that is a symlink.
        """
        sim = new_sim
        build_dir = sim.fs_manager.compile_time_code_dir
        build_dir.mkdir(parents=True)
        elsewhere = build_dir.parent / "elsewhere"
        elsewhere.write_text("0.16.0 makefile")
        (build_dir / "Makefile").symlink_to(elsewhere)

        self._run_build(sim, makefile_text="0.17.0 makefile")

        assert (build_dir / "Makefile").read_text() == "0.17.0 makefile"
        assert not (build_dir / "Makefile").is_symlink()
        assert elsewhere.read_text() == "0.16.0 makefile"

    def test_ensure_makefile_keeps_one_the_compile_time_code_supplies(
        self, new_sim: ROMSSimulation
    ) -> None:
        """A Makefile among the compile-time code's files is the user's: kept."""
        sim = new_sim
        build_dir = sim.fs_manager.compile_time_code_dir
        build_dir.mkdir(parents=True)
        (build_dir / "Makefile").write_text("the case's makefile")
        sim.compile_time_code = mock.MagicMock(
            source=[mock.MagicMock(basename="Makefile")]
        )
        sim.codebase = mock.MagicMock()

        sim._ensure_makefile(build_dir)

        assert (build_dir / "Makefile").read_text() == "the case's makefile"

    def test_cppdefs_opt_is_refused(self, new_sim: ROMSSimulation) -> None:
        """A staged `cppdefs.opt` stops the build; the message says how to convert it."""
        sim = new_sim
        build_dir = sim.fs_manager.compile_time_code_dir
        build_dir.mkdir(parents=True)
        (build_dir / CPPDEFS_FILE_NAME).write_text("#define MARBL\n")

        with pytest.raises(ValueError, match="reads no cppdefs.opt") as exc:
            sim._validate_build_flags(build_dir)

        assert "convert_cppdefs.py cppdefs.opt <namelist>" in str(exc.value)

    @pytest.mark.parametrize(
        ("changes", "settings", "message"),
        [
            # auto_tiling => mpi_masking, not the other way round
            (
                {"use_pio": True, "auto_tiling": True},
                {"mpi_masking": ".false."},
                "auto_tiling is True but param_settings.mpi_masking is .false.",
            ),
            # mpi_masking => a PIO build: ROMS stops on it without one
            (
                {"use_pio": False},
                {"mpi_masking": ".true."},
                "param_settings.mpi_masking needs a ParallelIO build: set "
                "partitioning.use_pio to true, or mpi_masking to .false.",
            ),
            # a CDR forcing dataset => cdr_source, not the other way round
            (
                {},
                {"cdr_source": ".false."},
                "CDR forcing is given but cdr_frc_settings.cdr_source is .false.",
            ),
            # use_marbl => a MARBL codebase, not the other way round
            (
                {"marbl_codebase": None},
                {},
                "use_marbl is .true. in the namelist but the simulation has no MARBL",
            ),
        ],
    )
    def test_namelist_flags_are_refused(
        self,
        new_sim: ROMSSimulation,
        changes: dict[str, Any],
        settings: dict[str, str],
        message: str,
    ) -> None:
        """Each build flag that disagrees with the namelist is refused."""
        sim = new_sim
        for name, value in changes.items():
            setattr(sim, name, value)
        self._write_namelist(sim, **settings)

        with pytest.raises(ValueError, match=re.escape(message)):
            sim._validate_build_flags(sim.fs_manager.compile_time_code_dir)

    @pytest.mark.parametrize(
        ("changes", "settings"),
        [
            ({}, {}),
            ({"use_pio": True}, {}),
            (
                {"use_pio": True, "auto_tiling": True},
                {"mpi_masking": ".true."},
            ),
            # mpi_masking without auto_tiling, no CDR forcing with cdr_source on
            (
                {"use_pio": True, "cdr_forcing": None},
                {"mpi_masking": ".true."},
            ),
            # a MARBL codebase with use_marbl off
            ({}, {"use_marbl": ".false."}),
        ],
    )
    def test_namelist_flags_that_agree_pass(
        self,
        new_sim: ROMSSimulation,
        changes: dict[str, Any],
        settings: dict[str, str | None],
    ) -> None:
        """Flags that agree with the namelist, and the one-directional rules'
        other direction, pass.
        """
        sim = new_sim
        for name, value in changes.items():
            setattr(sim, name, value)
        self._write_namelist(sim, **settings)

        sim._validate_build_flags(sim.fs_manager.compile_time_code_dir)

    @pytest.mark.parametrize("use_pio", [False, True])
    def test_runtime_settings_have_no_parallel_io(
        self, new_sim: ROMSSimulation, use_pio: bool, tmp_path: Path
    ) -> None:
        """The namelist C-Star writes for the run never sets `parallel_io`: the
        build decides, and ROMS stops on the key.
        """
        sim = new_sim
        sim.use_pio = use_pio

        with ExitStack() as stack:
            # the per-rank paths, and the joined ones a ParallelIO run reads
            for cls, name in (
                (ROMSModelGrid, "grid.nc"),
                (ROMSInitialConditions, "ini.nc"),
            ):
                for prop in ("path_for_roms", "path_for_roms_unpartitioned"):
                    stack.enter_context(
                        mock.patch.object(
                            cls,
                            prop,
                            new_callable=mock.PropertyMock,
                            return_value=[Path(name)],
                        )
                    )
            stack.enter_context(
                mock.patch.object(
                    ROMSSimulation,
                    "_forcing_paths",
                    new_callable=mock.PropertyMock,
                    return_value=[Path("forcing.nc")],
                )
            )
            nml = sim.roms_runtime_settings

        assert isinstance(nml, RomsNamelistV0_17_0)
        written = tmp_path / "namelist.nml"
        nml.write(written)
        assert "parallel_io" not in f90nml.read(str(written))["pio_settings"]

    def test_parallel_io_override_is_refused(self, new_sim: ROMSSimulation) -> None:
        """A 0.16 name on a 0.17 pin is refused, never translated."""
        sim = new_sim
        sim.namelist_overrides = {"pio_settings": {"parallel_io": True}}

        with pytest.raises(ValueError, match="namelist_overrides failed validation"):
            sim._validate_build_flags(sim.fs_manager.compile_time_code_dir)

    def test_namelist_flags_read_the_overrides(self, new_sim: ROMSSimulation) -> None:
        """The namelist is read as ROMS will: with `namelist_overrides` applied."""
        sim = new_sim
        sim.auto_tiling = True
        sim.use_pio = True
        sim.namelist_overrides = {"param_settings": {"mpi_masking": True}}

        sim._validate_build_flags(sim.fs_manager.compile_time_code_dir)

    @pytest.mark.parametrize(
        ("use_marbl", "overrides", "cdr_lite"),
        [
            (".true.", {}, False),
            (".false.", {}, False),
            (".true.", {"param_settings": {"nt_cdr_oae": 1}}, True),
            (".false.", {"param_settings": {"nt_cdr_dor": 2}}, True),
        ],
    )
    def test_build_switches_come_from_the_namelist(
        self,
        new_sim: ROMSSimulation,
        use_marbl: str,
        overrides: dict[str, dict[str, Any]],
        cdr_lite: bool,
    ) -> None:
        """Every stream is compiled in; the namelist's switches gate them, so
        the map is always concrete, and CDR-LiTE is its tracer counts.
        """
        sim = new_sim
        self._write_namelist(sim, use_marbl=use_marbl)
        sim.namelist_overrides = overrides
        marbl = use_marbl == ".true."
        expected = {
            "marbl": marbl,
            "marbl_diags": marbl,
            "biology_bec2": False,
            "cdr_forcing": True,
            "upscaling": True,
            "diagnostics": True,
            "cdr_lite": cdr_lite,
        }

        assert sim._build_switches() == expected
        assert sim._active_cppdefs_for_precheck() == expected
        assert sim._cdr_lite_enabled() is cdr_lite

    def test_build_switches_read_the_staged_cppdefs_for_an_old_release(
        self, new_sim: ROMSSimulation, tmp_path: Path
    ) -> None:
        """A release that reads `cppdefs.opt` answers from it, `None` if unstaged."""
        sim = new_sim
        sim.codebase.source._identifier = self.OLD_REF
        assert sim._build_switches() is None
        assert sim._active_cppdefs_for_precheck() == {}

        with mock.patch.object(
            ROMSSimulation, "_staged_cppdefs", return_value={"marbl": True}
        ):
            assert sim._build_switches() == {"marbl": True}

    def test_round_trip_without_compile_time_code(
        self,
        patch_romssimulation_init_sourcedata,
        stub_romssimulation: ROMSSimulation,
    ) -> None:
        """`to_dict`, `from_dict` and `tree` leave compile-time code out."""
        sim = stub_romssimulation
        sim.compile_time_code = None
        assert "compile_time_code" not in sim.tree()

        sim_dict = sim.to_dict()
        assert "compile_time_code" not in sim_dict
        with patch_romssimulation_init_sourcedata():
            sim2 = ROMSSimulation.from_dict(
                sim_dict,
                directory=sim.directory,
                start_date=sim.start_date,
                end_date=sim.end_date,
            )

        assert sim2.compile_time_code is None
        assert sim2.to_dict() == sim_dict


class TestStepWithoutCheckouts:
    """`build()` in a step that holds no codebase checkout (it adopted its build)."""

    @staticmethod
    def _adopted(build_rig: _BuildRig) -> tuple[ROMSSimulation, dict[str, bool]]:
        """Build once, mark the record as adopted, and return a fresh simulation whose
        codebases have no checkout until `staged["on"]` is set.
        """
        build_rig.sim.build()
        build_rig.edit_record(lambda r: r.update({BUILD_ORIGIN_ENTRY: "cache"}))
        build_rig.run.reset_mock()
        return build_rig.fresh(), {"on": False}

    def test_the_skip_path_needs_no_checkout(self, build_rig: _BuildRig):
        """The commits come from the record: `make` is not run and nothing is staged."""
        fresh, staged = self._adopted(build_rig)

        with (
            mock.patch.object(
                ROMSExternalCodeBase,
                "working_copy",
                new_callable=mock.PropertyMock,
                return_value=None,
            ),
            mock.patch.object(
                MARBLExternalCodeBase,
                "working_copy",
                new_callable=mock.PropertyMock,
                return_value=None,
            ),
            mock.patch.object(fresh, "_setup_codebases") as stage,
        ):
            fresh.build()

        assert build_rig.make_commands == []
        stage.assert_not_called()
        assert fresh.exe_path == build_rig.build_dir / "roms"

    def test_a_record_that_no_longer_matches_stages_and_compiles(
        self, build_rig: _BuildRig
    ):
        """A refused executable sends the job through `_prepare_to_compile`, which
        stages the codebases; the new record names the commits of the checkouts.
        """
        fresh, staged = self._adopted(build_rig)
        build_rig.edit_record(
            lambda r: r[BUILD_KEY_ENTRY]["make_variables"].update(BUILD_MODE="debug")
        )
        repo = build_rig.build_dir.parent / "ucla-roms-clone"
        repo.mkdir(exist_ok=True)
        (repo / "Work").mkdir(exist_ok=True)
        (repo / "Work" / "Makefile").touch()

        def roms_copy() -> Any:
            return (
                mock.MagicMock(path=repo, checkout_hash="new-commit")
                if staged["on"]
                else None
            )

        def marbl_copy() -> Any:
            return mock.MagicMock(checkout_hash="marbl1") if staged["on"] else None

        with (
            mock.patch.object(
                ROMSExternalCodeBase,
                "working_copy",
                new_callable=mock.PropertyMock,
                side_effect=roms_copy,
            ),
            mock.patch.object(
                MARBLExternalCodeBase,
                "working_copy",
                new_callable=mock.PropertyMock,
                side_effect=marbl_copy,
            ),
            mock.patch.object(
                fresh,
                "_setup_codebases",
                side_effect=lambda: staged.update(on=True),
            ) as stage,
            mock.patch.object(
                fresh, "_prepare_to_compile", wraps=fresh._prepare_to_compile
            ) as prepare,
        ):
            fresh.build()

        prepare.assert_called_once_with()
        stage.assert_called_once_with()
        assert len(build_rig.make_commands) == 1
        record = json.loads(build_rig.record_path.read_text())
        assert record[BUILD_KEY_ENTRY]["ucla_roms_commit"] == "new-commit"
        assert record[BUILD_ORIGIN_ENTRY] == "compiled"

    def test_a_step_with_checkouts_stages_nothing(self, build_rig: _BuildRig):
        """A step that holds its checkouts compiles as before."""
        with mock.patch.object(build_rig.sim, "_setup_codebases") as stage:
            build_rig.sim.build()

        stage.assert_not_called()
        assert len(build_rig.make_commands) == 1
