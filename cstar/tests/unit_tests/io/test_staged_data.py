import os
import shutil
import time
from collections.abc import Generator
from pathlib import Path
from unittest import mock

import pytest

import cstar.io.staged_data as staged_data


class TestStagedFile:
    def test_unstage_removes_file_and_clears_cache(self, tmp_path):
        """Tests that StagedFile.unstage() deletes the locally staged file and empties its stat/hash cache."""
        testfile = tmp_path / "f.txt"
        testfile.write_text("hello")
        sf = staged_data.StagedFile(source=mock.Mock(), path=testfile)

        sf.unstage()
        assert not testfile.exists()
        # Private attrs cleared
        assert sf._stat is None
        assert sf._sha256 is None

    def test_reset_calls_stage_if_changed(self, tmp_path):
        """Tests that StagedFile.reset() unstages/re-stages if the file has changed"""
        testfile = tmp_path / "f.txt"
        testfile.write_text("hello")

        fake_source = mock.Mock()
        sf = staged_data.StagedFile(source=fake_source, path=testfile)
        # Force changed state
        with (
            mock.patch.object(
                staged_data.StagedFile,
                "changed_from_source",
                new_callable=mock.PropertyMock,
                return_value=True,
            ),
            mock.patch.object(staged_data.StagedFile, "unstage") as mock_unstage,
        ):
            sf.reset()
            mock_unstage.assert_called()
        fake_source.stage.assert_called_once_with(target_dir=testfile)


class TestStagedFileChangedFromSource:
    def setup_file(self, tmp_path):
        """Provides a real, staged, local file for testing"""
        testfile = tmp_path / "f.txt"
        testfile.write_text("hello")
        real_stat = os.stat(testfile)
        sf = staged_data.StagedFile(
            source=mock.Mock(),
            path=testfile,
            sha256=None,  # trigger real hash calc
            stat=real_stat,
        )
        return testfile, real_stat, sf

    def test_unchanged(self, tmp_path):
        """Tests that `changed_from_source` is False when unmodified"""
        testfile, _, sf = self.setup_file(tmp_path)
        assert sf.changed_from_source is False

    def test_detects_mtime_change(self, tmp_path):
        """Test that `changed_from_source` is True when modification time changes"""
        testfile, real_stat, sf = self.setup_file(tmp_path)

        fake_stat = mock.Mock()
        # Copy across fields that changed_from_source will check
        fake_stat.st_mtime = real_stat.st_mtime + 100
        fake_stat.st_size = real_stat.st_size
        # Make os.stat return this fake stat
        with mock.patch("os.stat", return_value=fake_stat):
            assert sf.changed_from_source is True

    def test_detects_size_change(self, tmp_path):
        """Test that `changed_from_source` is True when file size changes"""
        testfile, real_stat, sf = self.setup_file(tmp_path)

        fake_stat = mock.Mock()
        # Keep mtime the same so the mtime check doesn't trip
        fake_stat.st_mtime = real_stat.st_mtime
        # Change size so only size check fails
        fake_stat.st_size = real_stat.st_size + 10

        with mock.patch("os.stat", return_value=fake_stat):
            assert sf.changed_from_source is True

    def test_no_sha256_mismatch_if_none(self, tmp_path):
        """Test that `changed_from_source` is True when file checksum changes"""
        testfile, _, sf = self.setup_file(tmp_path)
        with mock.patch("cstar.io.staged_data._get_sha256_hash", return_value="wrong"):
            assert sf.changed_from_source is False

    def test_detects_sha256_mismatch(self, tmp_path):
        """Test that `changed_from_source` is True when file checksum changes"""
        testfile, _, sf = self.setup_file(tmp_path)
        sf._sha256 = "some_value"
        with mock.patch("cstar.io.staged_data._get_sha256_hash", return_value="wrong"):
            assert sf.changed_from_source is True

    def test_detects_deleted_file(self, tmp_path):
        """Test that `changed_from_source` is True when file deleted."""
        testfile, _, sf = self.setup_file(tmp_path)
        testfile.unlink()
        assert sf.changed_from_source is True


class TestStagedFileChecksumCache:
    """The checksum is read once and again only when the file may have changed."""

    @staticmethod
    def _hashed_file(tmp_path: Path) -> tuple[Path, staged_data.StagedFile]:
        """A hashed staged file whose last change is old enough to be remembered."""
        path = tmp_path / "input.nc"
        path.write_bytes(b"0123456789")
        sha = staged_data._get_sha256_hash(path)
        return path, staged_data.StagedFile(source=mock.Mock(), path=path, sha256=sha)

    @pytest.fixture(autouse=True)
    def _settled(self) -> Generator[None]:
        """Make every file count as changed long ago."""
        later = time.time_ns() + 10 * staged_data._SETTLE_NS
        with mock.patch.object(staged_data, "_now_ns", return_value=later):
            yield

    def test_repeated_exists_locally_hashes_once(self, tmp_path: Path) -> None:
        """Asking whether an unmodified hashed input exists reads it only once."""
        from cstar.tests.unit_tests.fake_abc_subclasses import FakeInputDataset

        path, staged = self._hashed_file(tmp_path)
        dataset = FakeInputDataset(location=str(path))
        dataset._working_copy = staged

        with mock.patch(
            "cstar.io.staged_data._get_sha256_hash",
            wraps=staged_data._get_sha256_hash,
        ) as hashed:
            assert all(dataset.exists_locally for _ in range(5))

        assert hashed.call_count == 1

    def test_detects_a_modification_that_keeps_size_and_mtime(
        self, tmp_path: Path
    ) -> None:
        """Content rewritten in place, at the same size and with the modification
        time put back, is still caught after a cached match.
        """
        path, staged = self._hashed_file(tmp_path)
        assert staged.changed_from_source is False
        before = os.stat(path)

        # rewrite until the change time moves: filesystems with coarse
        # timestamps give two quick writes the same ctime
        for _ in range(500):
            path.write_bytes(b"9876543210")
            if os.stat(path).st_ctime_ns != before.st_ctime_ns:
                break
            time.sleep(0.005)
        else:
            pytest.skip("change time did not advance")
        os.utime(path, ns=(before.st_atime_ns, before.st_mtime_ns))

        assert staged.changed_from_source is True

    def test_rehashes_after_a_change_is_undone(self, tmp_path: Path) -> None:
        """A mismatch is not cached: once the content matches again, so does the file."""
        path, staged = self._hashed_file(tmp_path)
        path.write_bytes(b"changed!!!")
        assert staged.changed_from_source is True

        path.write_bytes(b"0123456789")

        assert staged.changed_from_source is False

    def test_a_file_changed_just_now_is_hashed_again(self, tmp_path: Path) -> None:
        """A match on a file changed within the settle time is not remembered."""
        path, staged = self._hashed_file(tmp_path)

        with (
            mock.patch.object(staged_data, "_now_ns", return_value=0),
            mock.patch(
                "cstar.io.staged_data._get_sha256_hash",
                wraps=staged_data._get_sha256_hash,
            ) as hashed,
        ):
            assert not staged.changed_from_source
            assert not staged.changed_from_source

        assert hashed.call_count == 2

    def test_a_write_during_the_hash_is_not_remembered(self, tmp_path: Path) -> None:
        """A file rewritten while it is hashed is hashed again on the next check."""
        path, staged = self._hashed_file(tmp_path)
        real_hash = staged_data._get_sha256_hash

        def hash_then_get_rewritten(p: Path) -> str:
            digest = real_hash(p)
            path.write_bytes(b"9876543210")  # same size, new mtime and ctime
            os.utime(path, ns=(0, 1_000_000_000))
            return digest

        with mock.patch(
            "cstar.io.staged_data._get_sha256_hash",
            side_effect=hash_then_get_rewritten,
        ):
            staged.changed_from_source

        assert staged._verified_as is None
        with mock.patch(
            "cstar.io.staged_data._get_sha256_hash", wraps=real_hash
        ) as hashed:
            assert staged.changed_from_source is True
        assert hashed.call_count == 1

    def test_a_hash_outlasting_the_settle_time_is_not_remembered(
        self, tmp_path: Path
    ) -> None:
        """A file unsettled when the check began stays unsettled however long the hash."""
        path, staged = self._hashed_file(tmp_path)
        mtime = os.stat(path).st_mtime_ns
        real_hash = staged_data._get_sha256_hash
        hashes: list[Path] = []

        def slow_hash(p: Path) -> str:
            hashes.append(p)
            return real_hash(p)

        # the clock stands at the file's last change until a hash has run, then
        # reads well past the settle time, as after hashing hundreds of GB
        def clock() -> int:
            return mtime + (10 * staged_data._SETTLE_NS if hashes else 0)

        with (
            mock.patch.object(staged_data, "_now_ns", side_effect=clock),
            mock.patch("cstar.io.staged_data._get_sha256_hash", side_effect=slow_hash),
        ):
            assert not staged.changed_from_source
            assert staged._verified_as is None
            hashes.clear()
            assert not staged.changed_from_source

        assert len(hashes) == 1

    def test_clear_cache_forgets_the_match(self, tmp_path: Path) -> None:
        """`_clear_cache` drops the remembered match with the checksum."""
        _, staged = self._hashed_file(tmp_path)
        assert staged.changed_from_source is False

        staged._clear_cache()

        assert staged._verified_as is None


class TestStagedRepository:
    def test_init_runs_git_rev_parse(self, tmp_path):
        """Tests that StagedRepository.__init__ runs `git rev-parse` to set _checkout_hash attr."""
        repo_path = tmp_path / "repo"
        repo_path.mkdir()
        fake_source = mock.Mock(location="http://example.com/repo.git")

        with mock.patch(
            "cstar.io.staged_data._run_cmd", return_value="abc123"
        ) as mock_run:
            sr = staged_data.StagedRepository(source=fake_source, path=repo_path)

        mock_run.assert_called_once_with(
            cmd="git rev-parse HEAD", cwd=repo_path, raise_on_error=True
        )
        assert sr._checkout_hash == "abc123"

    def test_changed_from_source_delegates(self, tmp_path):
        """Tests that `changed_from_source` property uses gitutils function `_check_local_repo_changed_from_remote`."""
        repo_path = tmp_path / "repo"
        repo_path.mkdir()
        fake_source = mock.Mock(location="http://example.com/repo.git")

        with (
            mock.patch("cstar.io.staged_data._run_cmd", return_value="hash"),
            mock.patch(
                "cstar.io.staged_data._check_local_repo_changed_from_remote",
                return_value=True,
            ) as mock_check,
        ):
            sr = staged_data.StagedRepository(source=fake_source, path=repo_path)
            assert sr.changed_from_source is True
        mock_check.assert_called_once()

    def test_unstage_removes_directory(self, tmp_path):
        """Tests that `unstage` removes the directory in which the repo was staged."""
        repo_path = tmp_path / "repo"
        repo_path.mkdir()
        (repo_path / "file").write_text("data")
        fake_source = mock.Mock()

        with mock.patch("cstar.io.staged_data._run_cmd", return_value="hash"):
            sr = staged_data.StagedRepository(source=fake_source, path=repo_path)

        sr.unstage()
        assert not repo_path.exists()

    def test_reset_clones_if_missing_else_hard_reset(self, tmp_path):
        """Tests that `reset` either clones (if the repo is missing) or hard resets to checkout_target."""
        repo_path = tmp_path / "repo"
        repo_path.mkdir()
        fake_source = mock.Mock(
            location="http://example.com/repo.git", checkout_target="deadtofu"
        )

        with mock.patch(
            "cstar.io.staged_data._run_cmd", return_value="hash"
        ) as mock_run:
            sr = staged_data.StagedRepository(source=fake_source, path=repo_path)
            sr.reset()
        mock_run.assert_called_with(
            cmd="git reset --hard deadtofu", cwd=repo_path, raise_on_error=True
        )

        # Case: path missing -> source.stage called
        shutil.rmtree(repo_path)
        fake_source.stage.reset_mock()
        sr.reset()
        fake_source.stage.assert_called_once_with(target_dir=repo_path)


class TestStagedDataCollection:
    def test_len_getitem_iter_append_and_paths(self, tmp_path):
        """Tests the iterable methods on StagedDataCollection."""
        testfile = tmp_path / "f.txt"
        testfile.write_text("abc")
        s1 = staged_data.StagedFile(source=mock.Mock(), path=testfile)

        coll = staged_data.StagedDataCollection([s1])
        assert len(coll) == 1
        assert coll[0] is s1
        assert list(iter(coll)) == [s1]
        assert coll.paths == [testfile]

        # append valid
        s2 = staged_data.StagedFile(source=mock.Mock(), path=testfile)
        coll.append(s2)
        assert len(coll) == 2

        # append invalid type raises
        with pytest.raises(TypeError):
            coll.append("not staged data")

    def test_changed_from_source_and_reset_unstage(self, tmp_path):
        """Tests that shared methods with StagedData call the child items' methods."""
        testfile = tmp_path / "f.txt"
        testfile.write_text("abc")
        s1 = staged_data.StagedFile(source=mock.Mock(), path=testfile)
        coll = staged_data.StagedDataCollection([s1])

        with (
            mock.patch.object(
                staged_data.StagedFile,
                "changed_from_source",
                new_callable=mock.PropertyMock,
                return_value=True,
            ),
            mock.patch.object(s1, "reset") as mock_reset,
            mock.patch.object(s1, "unstage") as mock_unstage,
        ):
            assert coll.changed_from_source is True
            coll.reset()
            coll.unstage()
        mock_reset.assert_called_once()
        mock_unstage.assert_called_once()

    @pytest.mark.parametrize(
        "paths, expected_relative",
        [
            (
                ["dir1/file1.txt", "dir2/file2.txt"],
                Path("."),
            ),  # different subdirs -> tmp_path
            (["dir/a.txt", "dir/b.txt"], Path("dir")),  # same dir -> tmp_path/dir
            (["only.txt"], Path(".")),  # single path -> tmp_path
            (
                ["dir/sub1/file1.txt", "dir/sub2/file2.txt"],
                Path("dir"),
            ),  # nested -> tmp_path/dir
        ],
    )
    def test_common_parent_patched_paths_property(
        self, stageddatacollection_remote_files, tmp_path, paths, expected_relative
    ):
        # Arrange: get a real SourceDataCollection from your fixture
        collection = stageddatacollection_remote_files()

        # Build the Path objects rooted at tmp_path
        real_paths = [tmp_path / p for p in paths]

        # Patch the class property `paths` so all instances (including `collection`) see our test paths.
        with mock.patch.object(
            type(collection), "paths", new_callable=mock.PropertyMock
        ) as mock_paths:
            mock_paths.return_value = real_paths

            # Act / Assert
            assert collection.common_parent == tmp_path / expected_relative
