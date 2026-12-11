import logging
import tempfile
from collections.abc import Callable
from datetime import datetime
from pathlib import Path
from unittest import mock

import numpy as np
import pytest
import roms_tools  # noqa: F401, pre-load to avoid the lazy loader
import xarray as xr

from cstar.io.source_data import SourceDataCollection
from cstar.io.staged_data import StagedDataCollection, StagedFile
from cstar.roms.input_dataset import (
    CARBONATE_SENSITIVITY_VARIABLES,
    RecordedReferenceDate,
    ROMSBoundaryForcing,
    ROMSCarbonateSensitivity,
    ROMSForcingCorrections,
    ROMSInputDataset,
    ROMSPartitioning,
    ROMSRiverForcing,
    missing_carbonate_sensitivity_variables,
    read_model_reference_date,
)
from cstar.tests.unit_tests.fake_abc_subclasses import FakeROMSInputDataset


class TestROMSInputDatasetGet:
    """Test class for ROMSInputDataset.get() method.

    This class includes tests for the `get` method, ensuring correct handling
    of local and YAML-based ROMS input datasets. The tests cover cases for
    partitioned files, unpartitioned files, early exits, and error conditions.
    """

    def setup_method(self):
        """Set up common patches and mocks for each test in TestROMSInputDatasetGet."""
        # Mocking InputDataset.get()
        self.patch_get = mock.patch(
            "cstar.roms.input_dataset.InputDataset.get", autospec=True
        )
        self.mock_get = self.patch_get.start()

        # Mocking Path methods
        self.patch_mkdir = mock.patch("pathlib.Path.mkdir", autospec=True)
        self.mock_mkdir = self.patch_mkdir.start()

        # Mock open for reading YAML
        # When we call 'read' in the tested method, we split header and data,
        # so reflect this here:
        self.patch_open = mock.patch(
            "builtins.open", mock.mock_open(read_data="---\nheader---\ndata")
        )
        self.mock_open = self.patch_open.start()

        # Mock yaml.safe_load
        self.patch_yaml_load = mock.patch("yaml.safe_load", autospec=True)
        self.mock_yaml_load = self.patch_yaml_load.start()

        # Mock yaml.dump for writing modified YAML
        self.patch_yaml_dump = mock.patch("yaml.dump", autospec=True)
        self.mock_yaml_dump = self.patch_yaml_dump.start()

        # Mock roms_tools.Grid
        self.patch_rt_grid = mock.patch(
            "cstar.roms.input_dataset.roms_tools.Grid", autospec=True
        )
        self.mock_rt_grid = self.patch_rt_grid.start()

        # Explicitly create a mock for the Grid instance
        self.mock_rt_grid_instance = mock.Mock()

        # Configure from_yaml to return this explicit mock instance
        self.mock_rt_grid.from_yaml.return_value = self.mock_rt_grid_instance

        # Mock roms_tools.SurfaceForcing
        self.patch_rt_surface_forcing = mock.patch(
            "cstar.roms.input_dataset.roms_tools.SurfaceForcing", autospec=True
        )
        self.mock_rt_surface_forcing = self.patch_rt_surface_forcing.start()

        # Explicitly create a mock for the SurfaceForcing instance
        self.mock_rt_surface_forcing_instance = mock.Mock()

    def teardown_method(self):
        """Stop all patches."""
        mock.patch.stopall()

    @mock.patch(
        "cstar.base.input_dataset.InputDataset.exists_locally",
        new_callable=mock.PropertyMock,
    )
    def test_get_skips_if_files_exist_with_partitioned_source(
        self,
        mock_exists_locally,
        romsinputdataset_remote_partitioned_source,
        stageddatacollection_remote_files,
        caplog: pytest.LogCaptureFixture,
        mock_path_resolve,
    ):
        """Test that get() skips already staged files from a partitioned_source"""
        caplog.set_level(
            logging.INFO,
            logger=romsinputdataset_remote_partitioned_source.log.name,
        )

        # Mock the `exists_locally` property to return True
        mock_exists_locally.return_value = True

        # Mock `working_path` to be a list pointing to files in `some/local/dir`
        staged_path_parent = Path("/some/local/dir")
        staged_paths = [
            staged_path_parent / f.basename
            for f in romsinputdataset_remote_partitioned_source.partitioned_source.sources
        ]

        staged = stageddatacollection_remote_files(
            paths=staged_paths,
            sources=romsinputdataset_remote_partitioned_source.partitioned_source.sources,
        )

        with mock.patch.object(
            FakeROMSInputDataset,
            "working_copy",
            new_callable=mock.PropertyMock(return_value=staged),
        ):
            romsinputdataset_remote_partitioned_source.get(local_dir=staged_path_parent)

        # Assert the skip message was printed
        assert "already exists, skipping." in caplog.text

        # Ensure no further operations were performed
        self.mock_get.assert_not_called()
        self.mock_yaml_load.assert_not_called()

        mock_path_resolve.assert_called()

    def test_partitioned_source_refuses_a_name(
        self, romsinputdataset_remote_partitioned_source, tmp_path
    ):
        """A partitioned source's pieces are staged by their own names, so a name
        for `get` or `attach` is refused.
        """
        dataset = romsinputdataset_remote_partitioned_source
        with pytest.raises(ValueError, match="its pieces are staged"):
            dataset.get(local_dir=tmp_path, name="other.nc")
        with pytest.raises(ValueError, match="its pieces are staged"):
            dataset.attach(tmp_path, name="other.nc")

    @mock.patch(
        "cstar.roms.input_dataset.ROMSInputDataset._get_from_partitioned_source",
        autospec=True,
    )
    def test_get_with_partitioned_source(
        self,
        mock_get_from_partitioned_source,
        romsinputdataset_remote_partitioned_source,
        mock_path_resolve,
    ):
        """Tests the 'get' method calls _get_from_partitioned_source when the
        ROMSInputDataset has a partitioned source.
        """
        # Set source partitioning attributes

        romsinputdataset_remote_partitioned_source.get(local_dir=Path("some/local/dir"))
        mock_get_from_partitioned_source.assert_called_once_with(
            romsinputdataset_remote_partitioned_source,
            local_dir=Path("some/local/dir"),
        )

        mock_path_resolve.assert_called()

    def test_get_from_partitioned_source_calls_sourcedatacollection_stage(
        self,
        romsinputdataset_remote_partitioned_source,
    ):
        """Tests the _get_from_partitioned_source helper method.

        This test takes an example ROMSInputDataset whose source is partitioned into
        12 files and calls `_get_from_partitioned_source` on it, verifying that `stage`
        is called once on the corresponding SourceDataCollection
        """
        dataset = romsinputdataset_remote_partitioned_source
        with mock.patch.object(SourceDataCollection, "stage") as mock_stage:
            dataset._get_from_partitioned_source(local_dir=Path("some/local/dir"))
            mock_stage.assert_called_once()

    def test_get_from_partitioned_source_updates_working_copy(
        self, romsinputdataset_remote_partitioned_source, mock_path_resolve
    ):
        """Tests the `working_copy` attribute is updated by `get_from_partitioned_source`."""
        dataset = romsinputdataset_remote_partitioned_source  #
        dataset.get(local_dir=Path("some/local/dir"))
        assert isinstance(dataset.working_copy, StagedDataCollection)
        expected_paths = [
            Path("some/local/dir") / s.basename
            for s in dataset.partitioned_source.sources
        ]
        assert dataset.working_copy.paths == expected_paths


class TestROMSInputDatasetAttach:
    """Test class for the `ROMSInputDataset.attach` method."""

    def test_attach_unpartitioned_source(
        self,
        romsinputdataset_local_netcdf: ROMSInputDataset,
        tmp_path: Path,
        mock_path_resolve: mock.MagicMock,
    ) -> None:
        """attach() adopts a single staged file when the source is not partitioned."""
        dataset = romsinputdataset_local_netcdf
        target = tmp_path / dataset.source.basename
        target.write_text("data")

        dataset.attach(tmp_path)

        assert isinstance(dataset.working_copy, StagedFile)
        assert dataset.working_copy.path == target

    def test_attach_raises_when_unpartitioned_source_missing(
        self,
        romsinputdataset_local_netcdf: ROMSInputDataset,
        tmp_path: Path,
        mock_path_resolve: mock.MagicMock,
    ) -> None:
        """attach() raises FileNotFoundError when the expected file is absent."""
        with pytest.raises(FileNotFoundError):
            romsinputdataset_local_netcdf.attach(tmp_path)

    def test_attach_partitioned_source_happy_path(
        self,
        romsinputdataset_remote_partitioned_source: ROMSInputDataset,
        tmp_path: Path,
        mock_path_resolve: mock.MagicMock,
    ) -> None:
        """attach() adopts all pieces of a partitioned source when all are present."""
        dataset = romsinputdataset_remote_partitioned_source
        for s in dataset.partitioned_source.sources:
            (tmp_path / s.basename).write_text("data")

        dataset.attach(tmp_path)

        assert isinstance(dataset.working_copy, StagedDataCollection)
        expected_paths = [
            tmp_path / s.basename for s in dataset.partitioned_source.sources
        ]
        assert dataset.working_copy.paths == expected_paths

    def test_attach_partitioned_source_raises_and_lists_missing(
        self,
        romsinputdataset_remote_partitioned_source: ROMSInputDataset,
        tmp_path: Path,
        mock_path_resolve: mock.MagicMock,
    ) -> None:
        """attach() raises a single FileNotFoundError naming every missing piece."""
        dataset = romsinputdataset_remote_partitioned_source
        sources = dataset.partitioned_source.sources
        # Stage all but the last two pieces.
        for s in sources[:-2]:
            (tmp_path / s.basename).write_text("data")

        with pytest.raises(FileNotFoundError) as exc_info:
            dataset.attach(tmp_path)

        message = str(exc_info.value)
        assert str(tmp_path / sources[-1].basename) in message
        assert str(tmp_path / sources[-2].basename) in message


class TestROMSInputDatasetPartition:
    """Test class for the `ROMSInputDataset.partition` method."""

    def setup_method(self):
        self.patch_mkdir = mock.patch("pathlib.Path.mkdir", autospec=True)
        self.mock_mkdir = self.patch_mkdir.start()

    def teardown_method(self):
        """Stop all patches."""
        mock.patch.stopall()

    def test_source_partitioning(self, romsinputdataset_local_netcdf):
        """Test the ROMSInputDataset.source_partitioning property."""
        romsinputdataset_local_netcdf.source_np_xi = 4
        romsinputdataset_local_netcdf.source_np_eta = 3

        assert romsinputdataset_local_netcdf.source_partitioning == (
            4,
            3,
        )

    def test_to_dict_with_source_partitioning(self, romsinputdataset_local_netcdf):
        """Test the ROMSInputDataset.to_dict() method with a partitioned source file."""
        romsinputdataset_local_netcdf.source_np_xi = 4
        romsinputdataset_local_netcdf.source_np_eta = 3

        test_dict = romsinputdataset_local_netcdf.to_dict()
        assert test_dict["source_np_xi"] == 4
        assert test_dict["source_np_eta"] == 3

    @mock.patch("cstar.roms.input_dataset.roms_tools.partition_netcdf")
    @mock.patch(
        "cstar.base.input_dataset.InputDataset.exists_locally",
        new_callable=mock.PropertyMock,
    )
    def test_partition_single_file(
        self,
        mock_exists_locally,
        mock_partition_netcdf,
        romsinputdataset_remote_netcdf,
        stagedfile_remote_source,
    ):
        """Ensures that a single NetCDF file is partitioned and tracked correctly."""
        np_xi, np_eta = 2, 3
        num_partitions = np_xi * np_eta

        # Spoof existing local files:
        dataset = romsinputdataset_remote_netcdf
        dataset._working_copy = stagedfile_remote_source()
        # Mock the `exists_locally` property to return True
        mock_exists_locally.return_value = True

        # Mock the partitioning function to produce files
        mock_partition_netcdf.return_value = [
            Path(f"local_file.{i}.nc") for i in range(1, num_partitions + 1)
        ]

        # Test partitioned_files attribute is updated correctly
        expected_partitioned_files = [
            Path(f"some/local/source/path/local_file.{i}.nc")
            for i in range(1, num_partitions + 1)
        ]

        # # Mock the resolve method
        with mock.patch.object(
            Path,
            "resolve",
            autospec=True,
            side_effect=expected_partitioned_files * 2,
        ):
            # Call the method under test
            dataset.partition(np_xi=np_xi, np_eta=np_eta)

            # Assert partition_netcdf is called with the correct arguments
            mock_partition_netcdf.assert_called_once_with(
                dataset.working_copy.path,
                np_xi=np_xi,
                np_eta=np_eta,
                include_coarse_dims=True,
            )

            assert dataset.partitioning.files == expected_partitioned_files

    @mock.patch("cstar.roms.input_dataset.roms_tools.partition_netcdf")
    @mock.patch(
        "cstar.base.input_dataset.InputDataset.exists_locally",
        new_callable=mock.PropertyMock,
    )
    def test_partition_multiple_files(
        self,
        mock_exists_locally,
        mock_partition_netcdf,
        romsinputdataset_remote_netcdf,
        stageddatacollection_remote_files,
    ):
        """Tests partitioning behavior when multiple files are provided to partition_netcdf"""
        np_xi, np_eta = 2, 2
        num_partitions = np_xi * np_eta

        # Spoof existing local files:
        mock_exists_locally.return_value = True
        dataset = romsinputdataset_remote_netcdf
        dataset._working_copy = stageddatacollection_remote_files(
            paths=[
                Path("some/local/dir/file1.nc"),
                Path("some/local/dir/file2.nc"),
            ]
        )

        # Mock the partitioning function to produce files for each input
        mock_partition_netcdf.side_effect = [
            [Path(f"file1.{i}.nc") for i in range(1, num_partitions + 1)],
            [Path(f"file2.{i}.nc") for i in range(1, num_partitions + 1)],
        ]

        # Assert partitioned_files attribute is updated correctly
        expected_partitioned_files = [
            Path(f"some/local/source/path/file1.{i}.nc")
            for i in range(1, num_partitions + 1)
        ] + [
            Path(f"some/local/source/path/file2.{i}.nc")
            for i in range(1, num_partitions + 1)
        ]

        # Mock the resolve method
        with mock.patch.object(
            Path,
            "resolve",
            autospec=True,
            side_effect=expected_partitioned_files * 2,
        ):
            # Call the method under test
            romsinputdataset_remote_netcdf.partition(np_xi=np_xi, np_eta=np_eta)

            # Assert partition_netcdf is called for each file
            assert mock_partition_netcdf.call_count == len(
                romsinputdataset_remote_netcdf.working_copy.paths
            )
            assert (
                romsinputdataset_remote_netcdf.partitioning.files
                == expected_partitioned_files
            )

    @mock.patch("cstar.roms.input_dataset.roms_tools.partition_netcdf")
    def test_partition_skips_if_already_partitioned(
        self,
        mock_partition_netcdf,
        romsinputdataset_local_netcdf,
        caplog: pytest.LogCaptureFixture,
    ):
        """Tests that no action is taken if a ROMSInputDataset has already been
        partitioned.

        Mocks & Fixtures
        ----------------
        mock_partition_netcdf (MagicMock)
            Mocks the roms_tools.partition_netcdf method to check whether it is called
        romsinputdataset_local_netcdf (ROMSInputDataset)
            Provides a dataset for testing
        caplog
            Builtin fixture to capture logging messages

        Asserts
        -------
        - Confirms that an appropriate message is logged
        - Confirms that roms_tools.partition_netcdf is not called
        """
        caplog.set_level(logging.INFO, logger=romsinputdataset_local_netcdf.log.name)

        romsinputdataset_local_netcdf.partitioning = ROMSPartitioning(
            np_xi=1,
            np_eta=2,
            files=[
                Path("/some/dir/local_file.0.nc"),
                Path("/some/dir/local_file.1.nc"),
            ],
        )
        romsinputdataset_local_netcdf.partition(np_xi=1, np_eta=2)

        assert "FakeROMSInputDataset already partitioned, skipping" in caplog.text
        mock_partition_netcdf.assert_not_called

    @mock.patch("cstar.roms.input_dataset.roms_tools.partition_netcdf")
    def test_partition_raises_if_already_partitioned_differently(
        self, mock_partition_netcdf, romsinputdataset_local_netcdf
    ):
        """Test that a FileExistsError is raised if this ROMSInputDataset has been
        partitioned in a different arrangement to that requested.

        This test takes an example ROMSInputDataset with partitioning (1,2) and then
        calls `partition` requesting partitioning of (3,4)

        Mocks & Fixtures
        ----------------
        mock_partition_netcdf (MagicMock)
            Mocks the roms_tools.partition_netcdf method to confirm it was not called
        romsinputdataset_local_netcdf (ROMSInputDataset)
            Provides an example ROMSInputDataset on which to call `partition`.

        Asserts
        -------
        - A FileExistsError is raised with an appropriate message
        - roms_tools.partition_netcdf is not called
        """
        with pytest.raises(
            FileExistsError,
            match="The file has already been partitioned into a different arrangement",
        ):
            romsinputdataset_local_netcdf.partitioning = ROMSPartitioning(
                np_xi=1,
                np_eta=2,
                files=["/some/dir/local_file.0.nc", "/some/dir/local_file.1.nc"],
            )
            romsinputdataset_local_netcdf.partition(np_xi=3, np_eta=4)

        mock_partition_netcdf.assert_not_called

    @mock.patch(
        "cstar.base.input_dataset.InputDataset.exists_locally",
        new_callable=mock.PropertyMock,
    )
    def test_partition_raises_when_not_local(
        self,
        mock_exists_locally,
        romsinputdataset_local_netcdf,
    ):
        """Confirms an error is raised when `ROMSInputDataset.exists_locally` is False"""
        # Simulate a dataset that does not exist locally

        mock_exists_locally.return_value = False

        with pytest.raises(ValueError) as exception_info:
            romsinputdataset_local_netcdf.partition(np_xi=2, np_eta=3)

        expected_message = (
            f"local path(s) to InputDataset \n {romsinputdataset_local_netcdf._local}, "
            + "refers to a non-existent file(s)"
            + "\n call InputDataset.get() and try again."
        )
        assert str(exception_info.value) == expected_message

    @mock.patch(
        "cstar.base.input_dataset.InputDataset.exists_locally",
        new_callable=mock.PropertyMock,
    )
    def test_partition_raises_with_mismatched_directories(
        self,
        mock_exists_locally,
        romsinputdataset_remote_netcdf,
        stageddatacollection_remote_files,
    ):
        """Tests partition_netcdf raises if files provided span multiple directories."""
        # Set up the dataset with files in different directories
        dataset = romsinputdataset_remote_netcdf
        dataset._working_copy = stageddatacollection_remote_files(
            paths=[
                Path("some/local/source/path/file1.nc"),
                Path("some/other/source/path/file2.nc"),
            ]
        )
        mock_exists_locally.return_value = True

        # Expect a ValueError due to mismatched directories
        with pytest.raises(ValueError) as exception_info:
            romsinputdataset_remote_netcdf.partition(np_xi=2, np_eta=3)

        expected_message = (
            f"A single input dataset exists in multiple directories: "
            f"{romsinputdataset_remote_netcdf.working_copy.paths}."
        )
        assert str(exception_info.value) == expected_message

    def test_path_for_roms(self, romsinputdataset_local_netcdf):
        """Test the `path_for_roms` property."""
        existing_files = [
            Path("/some/dir/local_file.0.nc"),
            Path("/some/dir/local_file.1.nc"),
        ]
        romsinputdataset_local_netcdf.partitioning = ROMSPartitioning(
            np_xi=1, np_eta=2, files=existing_files
        )
        assert romsinputdataset_local_netcdf.path_for_roms == [
            Path("/some/dir/local_file.nc"),
        ]

    def test_path_for_roms_raises_if_no_partitioning(
        self, romsinputdataset_local_netcdf
    ):
        with pytest.raises(
            FileNotFoundError, match="ROMS requires files to be partitioned for use"
        ):
            romsinputdataset_local_netcdf.path_for_roms

    def test_path_for_roms_unpartitioned_single_file(
        self, romsinputdataset_local_netcdf
    ):
        """Test `path_for_roms_unpartitioned` with a single staged file."""
        dataset = romsinputdataset_local_netcdf
        dataset._working_copy = mock.MagicMock(
            spec=StagedFile, path=Path("/some/dir/local_file.nc")
        )
        assert dataset.path_for_roms_unpartitioned == [Path("/some/dir/local_file.nc")]

    def test_path_for_roms_unpartitioned_collection(
        self, romsinputdataset_local_netcdf, stageddatacollection_remote_files
    ):
        """Test `path_for_roms_unpartitioned` with a staged collection of files."""
        dataset = romsinputdataset_local_netcdf
        paths = [Path("/some/dir/file1.nc"), Path("/some/dir/file2.nc")]
        dataset._working_copy = stageddatacollection_remote_files(paths=paths)
        assert dataset.path_for_roms_unpartitioned == paths

    def test_path_for_roms_unpartitioned_empty_if_not_staged(
        self, romsinputdataset_local_netcdf
    ):
        """Test `path_for_roms_unpartitioned` returns an empty list when the dataset
        has not been staged.
        """
        assert romsinputdataset_local_netcdf.path_for_roms_unpartitioned == []

    def test_path_for_roms_unpartitioned_raises_for_partitioned_source(
        self, romsinputdataset_local_netcdf
    ):
        """Test `path_for_roms_unpartitioned` raises for a partitioned source, which
        has no local joined file for ROMS with PIO to read.
        """
        dataset = romsinputdataset_local_netcdf
        dataset.source_np_xi = 4
        dataset.source_np_eta = 3
        with pytest.raises(ValueError, match="staged from a partitioned source"):
            dataset.path_for_roms_unpartitioned

    @mock.patch("cstar.roms.input_dataset.roms_tools.partition_netcdf")
    def test_partition_skips_if_not_partitionable(
        self,
        mock_partition_netcdf: mock.MagicMock,
        romsinputdataset_local_netcdf: ROMSInputDataset,
    ) -> None:
        """partition() returns immediately without partitioning when partitionable=False."""
        romsinputdataset_local_netcdf.partitionable = False
        romsinputdataset_local_netcdf.partition(np_xi=2, np_eta=3)
        mock_partition_netcdf.assert_not_called()


class TestROMSInputDatasetAttachPartitions:
    """Test class for the `ROMSInputDataset.attach_partitions` method."""

    def _stage_local_file(self, dataset: ROMSInputDataset, tmp_path: Path) -> Path:
        """Stage a single local file as this dataset's working copy."""
        target = tmp_path / dataset.source.basename
        target.write_text("data")
        dataset._working_copy = StagedFile(dataset.source, target)
        return target

    def test_attach_partitions_happy_path(
        self,
        romsinputdataset_local_netcdf: ROMSInputDataset,
        tmp_path: Path,
        mock_path_resolve: mock.MagicMock,
    ) -> None:
        """attach_partitions() adopts an existing, complete set of partitioned
        pieces and sets `partitioning` so `path_for_roms` works as after
        `partition()`.
        """
        dataset = romsinputdataset_local_netcdf
        target = self._stage_local_file(dataset, tmp_path)

        np_xi, np_eta = 2, 3
        n = np_xi * np_eta
        for i in range(n):
            piece = Path(f"{target.with_suffix('')}{ROMSPartitioning.suffix(i, n)}")
            piece.write_text("piece")

        dataset.attach_partitions(np_xi=np_xi, np_eta=np_eta)

        assert dataset.partitioning is not None
        assert dataset.partitioning.np_xi == np_xi
        assert dataset.partitioning.np_eta == np_eta
        assert len(dataset.partitioning.files) == n
        assert dataset.path_for_roms == [target]

    def test_attach_partitions_raises_and_lists_missing(
        self,
        romsinputdataset_local_netcdf: ROMSInputDataset,
        tmp_path: Path,
        mock_path_resolve: mock.MagicMock,
    ) -> None:
        """attach_partitions() raises a single FileNotFoundError naming every
        missing piece, and does not set `partitioning`.
        """
        dataset = romsinputdataset_local_netcdf
        target = self._stage_local_file(dataset, tmp_path)

        np_xi, np_eta = 2, 3
        n = np_xi * np_eta
        # Only stage the first piece; the rest are left missing.
        piece0 = Path(f"{target.with_suffix('')}{ROMSPartitioning.suffix(0, n)}")
        piece0.write_text("piece")

        with pytest.raises(FileNotFoundError) as exc_info:
            dataset.attach_partitions(np_xi=np_xi, np_eta=np_eta)

        message = str(exc_info.value)
        missing_piece = Path(f"{target.with_suffix('')}{ROMSPartitioning.suffix(1, n)}")
        assert str(missing_piece) in message
        assert dataset.partitioning is None

    def test_attach_partitions_raises_without_working_copy(
        self, romsinputdataset_local_netcdf: ROMSInputDataset
    ) -> None:
        """attach_partitions() raises ValueError, like partition(), when there is no
        working copy to partition.
        """
        with pytest.raises(ValueError, match="non-existent file"):
            romsinputdataset_local_netcdf.attach_partitions(np_xi=2, np_eta=3)

    def test_attach_partitions_noop_when_not_partitionable(
        self, romsinputdataset_local_netcdf: ROMSInputDataset
    ) -> None:
        """attach_partitions() is a no-op when the dataset is not partitionable,
        even without a working copy.
        """
        dataset = romsinputdataset_local_netcdf
        dataset.partitionable = False

        dataset.attach_partitions(np_xi=2, np_eta=3)

        assert dataset.partitioning is None

    def test_attach_partitions_noop_for_partitioned_source(
        self, romsinputdataset_remote_partitioned_source: ROMSInputDataset
    ) -> None:
        """attach_partitions() is a no-op when the dataset's source is already
        partitioned; `partitioning` is left as set at construction.
        """
        dataset = romsinputdataset_remote_partitioned_source
        original_partitioning = dataset.partitioning

        dataset.attach_partitions(np_xi=2, np_eta=3)

        assert dataset.partitioning is original_partitioning


def test_validate_rejects_text_source(
    mocksourcedata_remote_text_file, roms_forcing_corrections
):
    """`ROMSInputDataset.validate()` raises a `TypeError` when the source is
    classified as text (e.g. a roms-tools YAML): C-Star no longer generates
    ROMS input datasets from roms-tools YAML files.
    """
    location = "https://www.totallylegityamlfiles.pk/downloadme.yaml"
    source_data = mocksourcedata_remote_text_file(location=location)

    with pytest.raises(TypeError) as exception_info:
        roms_forcing_corrections(location=location, sourcedata=source_data)

    message = str(exception_info.value)
    assert "ROMSForcingCorrections requires a netCDF source" in message
    assert location in message


def test_validate_rejects_text_source_on_other_dataset_types(
    mocksourcedata_remote_text_file, roms_river_forcing
):
    """The text-source rejection lives on the shared `ROMSInputDataset` base
    class, so it applies to every concrete dataset type, not just
    `ROMSForcingCorrections`.
    """
    location = "https://www.totallylegityamlfiles.pk/river.yaml"
    source_data = mocksourcedata_remote_text_file(location=location)

    with pytest.raises(TypeError, match="ROMSRiverForcing requires a netCDF source"):
        roms_river_forcing(location=location, sourcedata=source_data)


def test_validate_accepts_cdf5_netcdf_source(tmp_path: Path) -> None:
    """`ROMSInputDataset.validate()` accepts a real CDF-5 file, which is not
    mistaken for a text file (e.g. a roms-tools YAML).

    The classic-format header is ASCII names plus NUL-filled big-endian ints, so
    a text-encoding detector that only sees valid UTF-8 can misclassify it (e.g.
    forge `use_pio=True` output, written by `nccopy -k cdf5`). Unmocked: builds a
    boundary-forcing-like file on disk and constructs the dataset from its path.
    """
    # netCDF4 is used directly to write the CDF-5 format (`NETCDF3_64BIT_DATA`)
    import netCDF4

    path = tmp_path / "bry.nc"
    with netCDF4.Dataset(path, "w", format="NETCDF3_64BIT_DATA") as nc:
        nc.createDimension("time", None)
        nc.createDimension("bry_time", 12)
        bry_time = nc.createVariable("bry_time", "f8", ("bry_time",))
        bry_time.long_name = "days since 2000-01-01 00:00:00"
        bry_time.units = "days"
        bry_time.cycle_length = 365.25
        month = nc.createVariable("month", "i4", ("bry_time",))
        month.long_name = "Month of the year"
        abs_time = nc.createVariable("abs_time", "f8", ("bry_time",))
        abs_time.long_name = "Absolute time"
        abs_time.units = "days"
        abs_time.calendar = "proleptic_gregorian"
        nc.title = "ROMS boundary forcing file created by ROMS-Tools"
        nc.roms_tools_version = "5.1.1.dev11+gd7fd3fff1"
        nc.roms_tools_git_commit = "4530e171"
        nc.start_time = "2013-01-01 00:00:00"
        nc.end_time = "2018-01-01 00:00:00"
        nc.model_reference_date = "2000-01-01 00:00:00"
        nc.source = "WOA"
        nc.prefill = "None"
        nc.regrid_method = "xesmf"
        nc.extrap_method = "inverse_dist"
        nc.adjust_depth_for_sea_surface_height = "False"
        nc.climatology = "True"
        nc.coordinates = "abs_time month"
        nc.theta_s = np.float32(5.0)
        nc.theta_b = np.float32(2.0)
        nc.hc = np.float32(300.0)

    # Not raising is the assertion: construction calls `validate()`
    ROMSBoundaryForcing(location=str(path))


@pytest.mark.parametrize("dataset_type", [ROMSForcingCorrections, ROMSRiverForcing])
def test_validate_rejects_empty_source(
    tmp_path: Path, dataset_type: type[ROMSInputDataset]
) -> None:
    """`ROMSInputDataset.validate()` raises a `ValueError` for an empty (0 byte)
    local file, such as one left by an interrupted write, rather than the
    misleading "text file" `TypeError`: an empty file is classified as text.
    """
    path = tmp_path / "empty.nc"
    path.touch()

    with pytest.raises(ValueError, match="is empty") as exception_info:
        dataset_type(location=str(path))

    message = str(exception_info.value)
    assert f"{dataset_type.__name__} source {path} is empty (0 bytes)" in message


def test_validate_rejects_local_yaml_source(tmp_path: Path) -> None:
    """A real, non-empty local YAML file still gets the "text file" `TypeError`,
    not the empty-file `ValueError`. Unmocked, unlike the remote-source tests above.
    """
    path = tmp_path / "bry.yaml"
    path.write_text("boundary_forcing:\n  source: roms-tools\n")

    with pytest.raises(TypeError, match="is a text file"):
        ROMSBoundaryForcing(location=str(path))


@pytest.mark.parametrize(
    ("num_partitions", "exp_length", "exp_max_suffix"),
    [(2, 1, "1"), (10, 1, "9"), (100, 2, "99"), (101, 3, "100"), (1000, 3, "999")],
)
def test_suffix_generation(
    num_partitions: int,
    exp_length: int,
    exp_max_suffix: str,
) -> None:
    """Verify suffix creation adds the minimal amount of padding."""
    # suffix format: ".xxx.nc" - add 3 to exp_length for alpha chars.
    num_extra_chars = 4
    total_length = exp_length + num_extra_chars

    # verify correct padding on 0-th index
    suffix = ROMSPartitioning.suffix(0, num_partitions)
    assert suffix.startswith(".")
    assert suffix.endswith(".nc")
    assert len(suffix) == total_length

    # verify correct padding on last index
    suffix = ROMSPartitioning.suffix(num_partitions - 1, num_partitions)
    assert suffix.startswith(".")
    assert suffix.endswith(".nc")
    assert len(suffix) == total_length

    exp_suffix = f".{exp_max_suffix}.nc"
    assert exp_suffix == suffix


def test_suffix_collection_generation() -> None:
    """Verify suffix creation adds the minimal amount of padding."""
    # suffix format: ".xxx.nc" - add 3 to exp_length for alpha chars.
    suffixes = list(ROMSPartitioning.suffixes(100))

    for i in range(0, 100, 10):
        assert f".{i:02d}.nc" in suffixes

    # test edge case
    assert f".{9:02d}.nc" in suffixes

    suffixes = list(ROMSPartitioning.suffixes(1000))

    for i in range(0, 1000, 100):
        assert f".{i:03d}.nc" in suffixes

    # test edge case
    assert f".{999:02d}.nc" in suffixes


class TestReadModelReferenceDate:
    """Tests for the module-level `read_model_reference_date` parser."""

    def test_roms_tools_global_attr(self, tmp_path: Path) -> None:
        """A roms-tools-generated file records its reference date as the
        `model_reference_date` global attribute.
        """
        path = tmp_path / "roms_tools_file.nc"
        ds = xr.Dataset(
            {"temp": ("time", np.zeros(1))},
            attrs={"model_reference_date": "1995-01-01 00:00:00"},
        )
        ds.to_netcdf(path)

        assert read_model_reference_date(path) == RecordedReferenceDate(
            date=datetime(1995, 1, 1), cyclic=False
        )

    def test_roms_ocean_time_long_name(self, tmp_path: Path) -> None:
        """A ROMS restart file records its reference date in `ocean_time`'s
        `long_name`, formatted as 'Time since YYYY/MM/DD'.
        """
        path = tmp_path / "restart.nc"
        ds = xr.Dataset(
            {
                "ocean_time": (
                    "time",
                    np.zeros(1),
                    {"long_name": "Time since 1995/01/01"},
                )
            }
        )
        ds.to_netcdf(path)

        assert read_model_reference_date(path) == RecordedReferenceDate(
            date=datetime(1995, 1, 1), cyclic=False
        )

    def test_bry_time_long_name(self, tmp_path: Path) -> None:
        """A parent-extracted boundary file records its reference date in
        `bry_time`'s `long_name`.
        """
        path = tmp_path / "bry.nc"
        ds = xr.Dataset(
            {"bry_time": ("time", np.zeros(1), {"long_name": "Time since 1995/01/01"})}
        )
        ds.to_netcdf(path)

        assert read_model_reference_date(path) == RecordedReferenceDate(
            date=datetime(1995, 1, 1), cyclic=False
        )

    def test_roms_tools_time_long_name(self, tmp_path: Path) -> None:
        """roms-tools river forcing has no global `model_reference_date`; its
        reference date is only in the time variable's `long_name`, and its
        climatology flag still marks it cyclic.
        """
        path = tmp_path / "rivers.nc"
        ds = xr.Dataset(
            {
                "river_time": (
                    "river_time",
                    np.zeros(1),
                    {
                        "long_name": "relative time: days since 1995-01-01 00:00:00",
                        "cycle_length": 365.25,
                    },
                )
            },
            attrs={"climatology": "True"},
        )
        ds.to_netcdf(path)

        assert read_model_reference_date(path) == RecordedReferenceDate(
            date=datetime(1995, 1, 1), cyclic=True
        )

    def test_old_bare_year_label_ignored(self, tmp_path: Path) -> None:
        """Current ucla-roms extraction files mislabel the reference date as
        'Time since 2000' (no month/day); that label does not identify a
        specific date and must not be parsed.
        """
        path = tmp_path / "old_extraction.nc"
        ds = xr.Dataset(
            {"ocean_time": ("time", np.zeros(1), {"long_name": "Time since 2000"})}
        )
        ds.to_netcdf(path)

        assert read_model_reference_date(path) is None

    def test_no_metadata_returns_none(self, tmp_path: Path) -> None:
        """A file with neither the global attribute nor a recognized
        long_name yields None.
        """
        path = tmp_path / "no_metadata.nc"
        xr.Dataset({"temp": ("time", np.zeros(1))}).to_netcdf(path)

        assert read_model_reference_date(path) is None

    def test_impossible_date_returns_none(self, tmp_path: Path) -> None:
        """An impossible date (e.g. '0000/00/00') matches the pattern but
        cannot construct a `datetime`, so it is skipped rather than raising.
        """
        path = tmp_path / "impossible_date.nc"
        ds = xr.Dataset(
            {
                "ocean_time": (
                    "time",
                    np.zeros(1),
                    {"long_name": "Time since 0000/00/00"},
                )
            }
        )
        ds.to_netcdf(path)

        assert read_model_reference_date(path) is None

    def test_cyclic_detected_via_climatology_attr(self, tmp_path: Path) -> None:
        """A file is cyclic when its global `climatology` attribute is
        (case-insensitively, modulo whitespace) `"True"`.
        """
        path = tmp_path / "climatology.nc"
        ds = xr.Dataset(
            {"temp": ("time", np.zeros(1))},
            attrs={
                "model_reference_date": "1995-01-01 00:00:00",
                "climatology": " True ",
            },
        )
        ds.to_netcdf(path)

        recorded = read_model_reference_date(path)
        assert recorded == RecordedReferenceDate(date=datetime(1995, 1, 1), cyclic=True)

    def test_cyclic_detected_via_cycle_length(self, tmp_path: Path) -> None:
        """A file is also cyclic when any variable carries a `cycle_length`
        attribute, regardless of the `climatology` global attribute.
        """
        path = tmp_path / "cycle_length.nc"
        ds = xr.Dataset(
            {
                "ocean_time": (
                    "time",
                    np.zeros(1),
                    {"long_name": "Time since 1995/01/01", "cycle_length": 365.25},
                )
            }
        )
        ds.to_netcdf(path)

        recorded = read_model_reference_date(path)
        assert recorded == RecordedReferenceDate(date=datetime(1995, 1, 1), cyclic=True)

    def test_non_cyclic_by_default(self, tmp_path: Path) -> None:
        """A file with neither `climatology` nor `cycle_length` is not cyclic."""
        path = tmp_path / "non_cyclic.nc"
        ds = xr.Dataset(
            {"temp": ("time", np.zeros(1))},
            attrs={"model_reference_date": "1995-01-01 00:00:00"},
        )
        ds.to_netcdf(path)

        recorded = read_model_reference_date(path)
        assert recorded is not None
        assert recorded.cyclic is False


class TestRecordedReferenceDateAlignsWith:
    """Tests for `RecordedReferenceDate.aligns_with`."""

    def test_non_cyclic_exact_match(self) -> None:
        """A non-cyclic date aligns only with an identical date."""
        recorded = RecordedReferenceDate(date=datetime(1995, 1, 1), cyclic=False)
        assert recorded.aligns_with(datetime(1995, 1, 1)) is True

    def test_non_cyclic_mismatch(self) -> None:
        """A non-cyclic date does not align with a different date."""
        recorded = RecordedReferenceDate(date=datetime(1995, 1, 1), cyclic=False)
        assert recorded.aligns_with(datetime(1995, 1, 2)) is False

    def test_cyclic_different_year_same_day_of_year_aligns(self) -> None:
        """A cyclic date aligns with another date sharing the same offset
        from Jan 1 of its own year, even in a different calendar year.
        """
        recorded = RecordedReferenceDate(date=datetime(2000, 1, 1), cyclic=True)
        assert recorded.aligns_with(datetime(1995, 1, 1)) is True

    def test_cyclic_different_day_of_year_does_not_align(self) -> None:
        """A cyclic date does not align with a date at a different offset
        from Jan 1, even within the same year.
        """
        recorded = RecordedReferenceDate(date=datetime(2000, 7, 1), cyclic=True)
        assert recorded.aligns_with(datetime(2000, 1, 1)) is False

    def test_cyclic_leap_year_offset_mismatch_does_not_align(self) -> None:
        """A cyclic comparison is exact-offset, not month/day: 2000-03-01 and
        2001-03-01 differ by one day of year across the 2000 leap year, so
        they must not align.
        """
        recorded = RecordedReferenceDate(date=datetime(2000, 3, 1), cyclic=True)
        assert recorded.aligns_with(datetime(2001, 3, 1)) is False


class TestROMSInputDatasetReadModelReferenceDate:
    """Tests for `ROMSInputDataset.read_model_reference_date`."""

    def test_no_working_copy_returns_none(
        self, romsinputdataset_local_netcdf: ROMSInputDataset
    ) -> None:
        """Without a staged working copy, there is nothing to read."""
        assert romsinputdataset_local_netcdf.read_model_reference_date() is None

    def test_single_file_working_copy(
        self, romsinputdataset_local_netcdf: ROMSInputDataset, tmp_path: Path
    ) -> None:
        """Reads the reference date from a single-file working copy."""
        path = tmp_path / "single.nc"
        xr.Dataset(
            {
                "ocean_time": (
                    "time",
                    np.zeros(1),
                    {"long_name": "Time since 1995/01/01"},
                )
            }
        ).to_netcdf(path)

        dataset = romsinputdataset_local_netcdf
        dataset._working_copy = mock.MagicMock(spec=StagedFile, path=path)

        assert dataset.read_model_reference_date() == RecordedReferenceDate(
            date=datetime(1995, 1, 1), cyclic=False
        )

    def test_collection_working_copy_reads_first_file_only(
        self,
        romsinputdataset_local_netcdf: ROMSInputDataset,
        stageddatacollection_remote_files: Callable[..., StagedDataCollection],
        tmp_path: Path,
    ) -> None:
        """Only the first file of a multi-file working copy is read: all files
        of one dataset come from one generator and share a reference date.
        """
        first_path = tmp_path / "first.nc"
        second_path = tmp_path / "second.nc"
        xr.Dataset(
            {
                "ocean_time": (
                    "time",
                    np.zeros(1),
                    {"long_name": "Time since 1995/01/01"},
                )
            }
        ).to_netcdf(first_path)
        xr.Dataset(
            {
                "ocean_time": (
                    "time",
                    np.zeros(1),
                    {"long_name": "Time since 2010/06/15"},
                )
            }
        ).to_netcdf(second_path)

        dataset = romsinputdataset_local_netcdf
        dataset._working_copy = stageddatacollection_remote_files(
            paths=[first_path, second_path]
        )

        assert dataset.read_model_reference_date() == RecordedReferenceDate(
            date=datetime(1995, 1, 1), cyclic=False
        )


class TestROMSCarbonateSensitivity:
    """Tests for `ROMSCarbonateSensitivity` and the variable contract it rides on."""

    @staticmethod
    def _write(path: Path, variables: tuple[str, ...]) -> Path:
        """Write a tiny netCDF file holding only `variables`."""
        xr.Dataset({name: ("x", np.zeros(2)) for name in variables}).to_netcdf(path)
        return path

    def test_variable_contract(self) -> None:
        """The variables a CDR-LiTE build reads are the sensitivities and their times."""
        assert CARBONATE_SENSITIVITY_VARIABLES == (
            "ddic_dco2",
            "ddic_dalk",
            "ddic_dco2_time",
            "ddic_dalk_time",
        )

    def test_is_partitionable(self) -> None:
        """Like other surface forcing, the dataset is partitioned per rank."""
        assert ROMSCarbonateSensitivity.partitionable is True

    def test_complete_file_has_no_missing_variables(self, tmp_path: Path) -> None:
        """A file carrying every variable reports nothing missing."""
        path = self._write(tmp_path / "ok.nc", CARBONATE_SENSITIVITY_VARIABLES)
        assert missing_carbonate_sensitivity_variables(path) == []

    def test_missing_variables_are_listed_in_contract_order(
        self, tmp_path: Path
    ) -> None:
        """Absent names come back in `CARBONATE_SENSITIVITY_VARIABLES` order."""
        path = self._write(tmp_path / "partial.nc", ("ddic_dalk", "ddic_dco2"))
        assert missing_carbonate_sensitivity_variables(path) == [
            "ddic_dco2_time",
            "ddic_dalk_time",
        ]


def test_first_piece_with_records_tries_preferred_then_the_rest():
    """The preferred piece is read first, then the others in order, until one has records."""
    from cstar.roms.input_dataset import first_piece_with_records

    pieces = [Path(f"f.{i}.nc") for i in range(4)]
    records = {1: [1.0], 2: [], 3: [3.0]}
    seen: list[int] = []

    def read(path: Path) -> list[float] | None:
        i = int(path.name.split(".")[1])
        seen.append(i)
        return records.get(i)

    assert first_piece_with_records(pieces, read, bool, preferred=3) == ([3.0], 3, True)
    assert seen == [3]
    seen.clear()
    assert first_piece_with_records(pieces, read, bool) == ([1.0], 1, True)
    assert seen == [0, 1]
    seen.clear()
    assert first_piece_with_records(pieces[:1] + pieces[2:3], read, bool) == (
        None,
        None,
        True,
    )
    assert first_piece_with_records(pieces[:1], read, bool) == (None, None, False)


class TestPartitionOverwriteKeepsSourceFiles:
    """`partition(..., overwrite_existing_files=True)` must never move or delete
    files outside the dataset's working-copy directory, above all its source.
    """

    @staticmethod
    def _write_pieces(directory: Path, stem: str, n: int) -> list[Path]:
        directory.mkdir(parents=True, exist_ok=True)
        pieces = [directory / f"{stem}.{i}.nc" for i in range(n)]
        for p in pieces:
            xr.Dataset({"a": ("x", [1.0])}).to_netcdf(p)
        return pieces

    def _staged_partitioned_source(
        self, tmp_path: Path
    ) -> tuple[ROMSInputDataset, list[Path], Path]:
        sources = self._write_pieces(tmp_path / "src", "grid", 2)
        dataset = FakeROMSInputDataset(
            location=str(sources[0]), source_np_xi=1, source_np_eta=2
        )
        input_dir = tmp_path / "input"
        dataset.get(local_dir=input_dir)
        return dataset, sources, input_dir

    @mock.patch("cstar.roms.input_dataset.roms_tools.partition_netcdf")
    def test_overwrite_keeps_partitioned_source(
        self, mock_partition_netcdf: mock.MagicMock, tmp_path: Path
    ) -> None:
        """Re-partitioning a dataset staged from a partitioned source keeps the
        source pieces and the staged links to them, and never re-partitions.
        """
        dataset, sources, input_dir = self._staged_partitioned_source(tmp_path)
        mock_partition_netcdf.return_value = []

        dataset.partition(np_xi=1, np_eta=2, overwrite_existing_files=True)

        assert all(s.is_file() for s in sources)
        assert all((input_dir / s.name).is_file() for s in sources)
        mock_partition_netcdf.assert_not_called()

    @mock.patch("cstar.roms.input_dataset.roms_tools.partition_netcdf")
    def test_partitioned_source_refuses_another_arrangement(
        self, mock_partition_netcdf: mock.MagicMock, tmp_path: Path
    ) -> None:
        """A partitioned source cannot be re-partitioned; its pieces survive."""
        dataset, sources, _ = self._staged_partitioned_source(tmp_path)

        with pytest.raises(FileExistsError, match="partitioned at source"):
            dataset.partition(np_xi=2, np_eta=1, overwrite_existing_files=True)

        assert all(s.is_file() for s in sources)
        mock_partition_netcdf.assert_not_called()

    @mock.patch("cstar.roms.input_dataset.roms_tools.partition_netcdf")
    def test_overwrite_refuses_files_outside_working_dir(
        self, mock_partition_netcdf: mock.MagicMock, tmp_path: Path
    ) -> None:
        """Existing pieces outside the working-copy directory are never moved."""
        (source,) = self._write_pieces(tmp_path / "src", "grid", 1)
        dataset = FakeROMSInputDataset(location=str(source))
        dataset.get(local_dir=tmp_path / "input")
        elsewhere = self._write_pieces(tmp_path / "elsewhere", "grid", 2)
        dataset.partitioning = ROMSPartitioning(np_xi=1, np_eta=2, files=elsewhere)

        with pytest.raises(ValueError, match="outside"):
            dataset.partition(np_xi=2, np_eta=1, overwrite_existing_files=True)

        assert all(p.is_file() for p in elsewhere)
        mock_partition_netcdf.assert_not_called()

    def _dataset_with_pieces(
        self, tmp_path: Path, n: int = 2
    ) -> tuple[ROMSInputDataset, Path, list[Path]]:
        source = tmp_path / "src" / "grid.nc"
        source.parent.mkdir()
        xr.Dataset({"a": ("x", [1.0])}).to_netcdf(source)
        input_dir = tmp_path / "input"
        dataset = FakeROMSInputDataset(location=str(source))
        dataset.get(local_dir=input_dir)
        pieces = self._write_pieces(input_dir, "grid", n)
        dataset.partitioning = ROMSPartitioning(np_xi=1, np_eta=n, files=pieces)
        return dataset, input_dir, pieces

    @mock.patch("cstar.roms.input_dataset.roms_tools.partition_netcdf")
    def test_overwrite_restores_pieces_when_a_move_fails(
        self, mock_partition_netcdf: mock.MagicMock, tmp_path: Path
    ) -> None:
        """If backing up the old pieces fails partway, the pieces already moved
        are put back, the one that failed never moved, and nothing is left over.
        """
        dataset, input_dir, pieces = self._dataset_with_pieces(tmp_path)
        before = [p.read_bytes() for p in pieces]
        before_names = sorted(p.name for p in input_dir.iterdir())

        real_rename = Path.rename
        calls: list[Path] = []

        def flaky_rename(self: Path, target: Path) -> Path:
            calls.append(self)
            if len(calls) == 2:
                raise OSError("simulated move failure")
            return real_rename(self, target)

        with mock.patch.object(Path, "rename", flaky_rename):
            with pytest.raises(OSError, match="simulated move failure"):
                dataset.partition(np_xi=2, np_eta=1, overwrite_existing_files=True)

        assert calls[:2] == pieces
        assert [p.read_bytes() for p in pieces] == before
        assert sorted(p.name for p in input_dir.iterdir()) == before_names
        mock_partition_netcdf.assert_not_called()

    @mock.patch("cstar.roms.input_dataset.roms_tools.partition_netcdf")
    def test_overwrite_restores_a_piece_moved_just_before_an_interrupt(
        self, mock_partition_netcdf: mock.MagicMock, tmp_path: Path
    ) -> None:
        """An interrupt landing right after a rename still gets that piece back."""
        dataset, input_dir, pieces = self._dataset_with_pieces(tmp_path)
        before = [p.read_bytes() for p in pieces]
        real_rename = Path.rename
        calls: list[Path] = []

        def rename_then_interrupt(self: Path, target: Path) -> Path:
            calls.append(self)
            result = real_rename(self, target)
            if len(calls) == 2:
                raise KeyboardInterrupt
            return result

        with mock.patch.object(Path, "rename", rename_then_interrupt):
            with pytest.raises(KeyboardInterrupt):
                dataset.partition(np_xi=2, np_eta=1, overwrite_existing_files=True)

        assert [p.read_bytes() for p in pieces] == before
        assert not list(input_dir.glob(".cstar-partition-backup-*"))
        mock_partition_netcdf.assert_not_called()

    @mock.patch("cstar.roms.input_dataset.roms_tools.partition_netcdf")
    def test_overwrite_never_copies_a_piece(
        self, mock_partition_netcdf: mock.MagicMock, tmp_path: Path
    ) -> None:
        """A piece is renamed, never copied: a copy that died partway must not
        be able to overwrite an intact original on restore.
        """
        dataset, _, pieces = self._dataset_with_pieces(tmp_path)
        mock_partition_netcdf.side_effect = RuntimeError("simulated failure")

        with (
            mock.patch("shutil.move") as move,
            mock.patch("shutil.copy2") as copy2,
            pytest.raises(RuntimeError, match="simulated failure"),
        ):
            dataset.partition(np_xi=3, np_eta=3, overwrite_existing_files=True)

        move.assert_not_called()
        copy2.assert_not_called()
        assert all(p.is_file() for p in pieces)

    @mock.patch("cstar.roms.input_dataset.roms_tools.partition_netcdf")
    def test_overwrite_replaces_pieces_and_removes_backup(
        self, mock_partition_netcdf: mock.MagicMock, tmp_path: Path
    ) -> None:
        """A successful overwrite leaves only the new pieces, no backup, and
        `partitioning` describing them.
        """
        dataset, input_dir, pieces = self._dataset_with_pieces(tmp_path)
        new = [input_dir / f"grid.{i}.nc" for i in range(4)]

        def fake_partition(*_: object, **__: object) -> list[Path]:
            assert not any(p.exists() for p in pieces)
            for n in new:
                n.write_text("new")
            return new

        mock_partition_netcdf.side_effect = fake_partition

        dataset.partition(np_xi=2, np_eta=2, overwrite_existing_files=True)

        assert dataset.partitioning is not None
        assert (dataset.partitioning.np_xi, dataset.partitioning.np_eta) == (2, 2)
        assert dataset.partitioning.files == [n.resolve() for n in new]
        assert all(n.read_text() == "new" for n in new)
        assert not list(input_dir.glob(".cstar-partition-backup-*"))

    @mock.patch("cstar.roms.input_dataset.roms_tools.partition_netcdf")
    def test_overwrite_moves_a_symlinked_piece_as_a_link(
        self, mock_partition_netcdf: mock.MagicMock, tmp_path: Path
    ) -> None:
        """A symlinked piece is moved and restored as a link; its target is
        never touched.
        """
        dataset, _, pieces = self._dataset_with_pieces(tmp_path)
        target = tmp_path / "elsewhere.nc"
        xr.Dataset({"a": ("x", [2.0])}).to_netcdf(target)
        before = target.read_bytes()
        pieces[1].unlink()
        pieces[1].symlink_to(target)
        mock_partition_netcdf.side_effect = RuntimeError("simulated failure")

        seen: list[bool] = []
        real_rename = Path.rename

        def spy(self: Path, dst: Path) -> Path:
            seen.append(self.is_symlink())
            return real_rename(self, dst)

        with (
            mock.patch.object(Path, "rename", spy),
            pytest.raises(RuntimeError, match="simulated failure"),
        ):
            dataset.partition(np_xi=3, np_eta=3, overwrite_existing_files=True)

        assert seen == [False, True, False, True]
        assert pieces[1].is_symlink()
        assert pieces[1].readlink() == target
        assert target.read_bytes() == before

    @mock.patch("cstar.roms.input_dataset.roms_tools.partition_netcdf")
    def test_overwrite_backs_up_beside_the_pieces(
        self, mock_partition_netcdf: mock.MagicMock, tmp_path: Path
    ) -> None:
        """The backup is made in the pieces' own directory, not system temp, and
        is removed once the previous pieces are restored.
        """
        dataset, input_dir, pieces = self._dataset_with_pieces(tmp_path)
        system_tmp = tmp_path / "system_tmp"
        system_tmp.mkdir()
        backup_dirs: list[Path] = []

        def fail(*_: object, **__: object) -> None:
            backup_dirs[:] = input_dir.glob(".cstar-partition-backup-*")
            raise RuntimeError("simulated failure")

        mock_partition_netcdf.side_effect = fail

        with (
            mock.patch.object(tempfile, "tempdir", str(system_tmp)),
            pytest.raises(RuntimeError, match="simulated failure"),
        ):
            dataset.partition(np_xi=3, np_eta=3, overwrite_existing_files=True)

        assert len(backup_dirs) == 1
        assert list(system_tmp.iterdir()) == []
        assert not backup_dirs[0].exists()
        assert all(p.is_file() for p in pieces)
        assert dataset.partitioning is not None
        assert dataset.partitioning.files == pieces

    @mock.patch("cstar.roms.input_dataset.roms_tools.partition_netcdf")
    def test_overwrite_keeps_the_backup_when_a_restore_fails(
        self, mock_partition_netcdf: mock.MagicMock, tmp_path: Path
    ) -> None:
        """A piece that cannot be put back stays in the backup (named in the
        error), and every other piece is still restored.
        """
        dataset, input_dir, pieces = self._dataset_with_pieces(tmp_path)
        mock_partition_netcdf.side_effect = RuntimeError("simulated failure")
        real_rename = Path.rename

        def rename(self: Path, dst: Path) -> Path:
            if Path(dst) == pieces[0]:
                raise OSError("simulated restore failure")
            return real_rename(self, dst)

        with (
            mock.patch.object(Path, "rename", rename),
            pytest.raises(RuntimeError, match="simulated failure") as exc,
        ):
            dataset.partition(np_xi=3, np_eta=3, overwrite_existing_files=True)

        assert pieces[1].is_file()
        (backup_dir,) = input_dir.glob(".cstar-partition-backup-*")
        assert (backup_dir / pieces[0].name).is_file()
        assert any(str(backup_dir) in n for n in exc.value.__notes__)


class TestPartitionedSourceStagedPaths:
    """A dataset partitioned at source hands ROMS its staged pieces."""

    @staticmethod
    def _dataset(tmp_path: Path) -> tuple[ROMSInputDataset, list[Path]]:
        sources = [tmp_path / "src" / f"grid.{i}.nc" for i in range(2)]
        for p in sources:
            p.parent.mkdir(exist_ok=True)
            xr.Dataset({"a": ("x", [1.0])}).to_netcdf(p)
        dataset = FakeROMSInputDataset(
            location=str(sources[0]), source_np_xi=1, source_np_eta=2
        )
        return dataset, sources

    def test_get_points_partitioning_at_staged_copies(self, tmp_path: Path) -> None:
        dataset, sources = self._dataset(tmp_path)
        input_dir = (tmp_path / "input").resolve()

        dataset.get(local_dir=input_dir)

        assert dataset.partitioning is not None
        assert dataset.partitioning.files == [input_dir / p.name for p in sources]
        assert (dataset.partitioning.np_xi, dataset.partitioning.np_eta) == (1, 2)
        assert dataset.path_for_roms == [input_dir / "grid.nc"]
        assert dataset.partitioned_source.locations == [str(p) for p in sources]

    def test_attach_points_partitioning_at_staged_copies(self, tmp_path: Path) -> None:
        dataset, sources = self._dataset(tmp_path)
        input_dir = (tmp_path / "input").resolve()
        input_dir.mkdir()
        for p in sources:
            (input_dir / p.name).write_text("x")

        dataset.attach(input_dir)

        assert dataset.path_for_roms == [input_dir / "grid.nc"]

    def test_remote_source_has_no_collapsed_url_path(
        self, romsinputdataset_remote_partitioned_source, mock_path_resolve
    ) -> None:
        dataset = romsinputdataset_remote_partitioned_source
        local_dir = Path("some/local/dir")

        dataset.get(local_dir=local_dir)

        assert dataset.partitioning is not None
        assert dataset.partitioning.files == [
            local_dir / s.basename for s in dataset.partitioned_source.sources
        ]
        assert all(
            "http" not in str(p)
            for p in [*dataset.partitioning.files, *dataset.path_for_roms]
        )
        assert all(p.parent == local_dir for p in dataset.path_for_roms)
