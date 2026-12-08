################################################################################
import logging
import os
import subprocess
from pathlib import Path
from unittest import mock

import pytest

import cstar.base.external_codebase as external_codebase
from cstar.base.exceptions import CstarExpectationFailed
from cstar.tests.unit_tests.fake_abc_subclasses import FakeExternalCodeBase


def _init_git_repo(path: Path) -> None:
    """Create a real, minimal git checkout at `path` with a single commit."""
    subprocess.run(["git", "init"], cwd=path, check=True, capture_output=True)
    subprocess.run(
        [
            "git",
            "-c",
            "user.email=test@example.com",
            "-c",
            "user.name=Test",
            "commit",
            "--allow-empty",
            "-m",
            "init",
        ],
        cwd=path,
        check=True,
        capture_output=True,
    )


def test_codebase_str(fakeexternalcodebase):
    """Test the string representation of the `ExternalCodeBase` class.

    Fixtures
    --------
    fakeexternalcodebase : FakeExternalCodeBase
        A mock instance of `ExternalCodeBase` with a predefined environment and repository configuration.

    Mocks
    -----
    local_config_status : PropertyMock
        Mocked to test different states of the local configuration, such as valid,
        wrong repo, right repo/wrong hash, and repo not found.

    Asserts
    -------
    str
        Verifies that the expected string output matches the actual string representation
        under various configurations of `local_config_status`.
    """
    # Define the expected output
    expected_str = (
        "FakeExternalCodeBase\n"
        "--------------------\n"
        "source_repo : https://github.com/test/repo.git (default)\n"
        "checkout_target : test_target (default)"
    )

    # Compare the actual result with the expected result
    assert expected_str in str(fakeexternalcodebase), (
        f"EXPECTED: \n{expected_str}, GOT: \n{fakeexternalcodebase!s}"
    )


def test_codebase_repr(fakeexternalcodebase):
    """Test the repr representation of the `ExternalCodeBase` class."""
    result_repr = repr(fakeexternalcodebase)
    expected_repr = (
        "FakeExternalCodeBase("
        + "\nsource_repo = 'https://github.com/test/repo.git',"
        + "\ncheckout_target = 'test_target'"
        + "\n)"
    )

    assert result_repr == expected_repr


class TestToDict:
    def test_to_dict(self, fakeexternalcodebase):
        """Confirms that the correct key/value pairs are assigned by ExternalCodeBase.to_dict"""
        result = fakeexternalcodebase.to_dict()
        assert result["source_repo"] == fakeexternalcodebase.source.location
        assert result["checkout_target"] == fakeexternalcodebase.source.checkout_target


class TestSetup:
    def test_init_assigns_preconfigured_codebase_to_working_copy(
        self, mocksourcedata_remote_repo, stagedrepository, tmp_path
    ):
        """Confirms that, if the codebase is already configured (e.g. in a different session), working_copy is set."""
        with (
            mock.patch(
                "cstar.system.environment.CStarEnvironment.environment_variables",
                new_callable=mock.PropertyMock,
                return_value={"TEST_ROOT": tmp_path},
            ),
            mock.patch(
                "cstar.base.external_codebase.StagedRepository",
                return_value=stagedrepository(path=tmp_path),
            ),
            mock.patch(
                "cstar.base.external_codebase.SourceData",
                return_value=mocksourcedata_remote_repo(),
            ),
        ):
            fecb = FakeExternalCodeBase(configured=True)
        assert fecb.working_copy.path == tmp_path

    def test_get_skips_if_already_staged(self, fakeexternalcodebase, caplog):
        """Confirms that `get()` skips its logic if the codebase is staged"""
        fakeexternalcodebase._working_copy = mock.Mock(
            spec=external_codebase.StagedRepository
        )
        caplog.set_level(logging.INFO, logger=fakeexternalcodebase.log.name)
        fakeexternalcodebase.get(target_dir=Path("/tmp/foo"))

        assert "already staged" in caplog.text
        assert fakeexternalcodebase.working_copy is not None

    def test_get_default_target_dir_and_stage_called(
        self, fakeexternalcodebase, tmp_path, caplog
    ):
        """Tests that `get()` invokes default staging location if no target provided.

        The default location is <C-star's root directory>/<codebase repository's basename>
        """
        staged_repo = mock.Mock(spec=external_codebase.StagedRepository)
        fakeexternalcodebase.source.stage = mock.Mock(return_value=staged_repo)

        mock_mgr = mock.Mock()
        mock_mgr.environment.package_root = tmp_path
        mock_getsysmgr = mock.Mock(return_value=mock_mgr)

        with mock.patch(
            "cstar.system.manager.get_sysmgr",
            mock_getsysmgr,
        ) as mock_env:
            mock_env.package_root = tmp_path
            fakeexternalcodebase._working_copy = None
            caplog.set_level(logging.INFO, logger=fakeexternalcodebase.log.name)
            fakeexternalcodebase.get()

        assert fakeexternalcodebase.working_copy == staged_repo
        fakeexternalcodebase.source.stage.assert_called_once()
        assert "defaulting to" in caplog.text


class TestConfigure:
    def test_configure_raises_without_working_copy(
        self, fakeexternalcodebase_with_mock_get
    ):
        """Confirms the `configure` method raises if `working_copy` is None."""
        fakeexternalcodebase_with_mock_get._working_copy = None
        with pytest.raises(FileNotFoundError):
            fakeexternalcodebase_with_mock_get.configure()

    def test_configure_logs_if_already_configured(
        self, fakeexternalcodebase_with_mock_get, caplog
    ):
        """Confirms that a message is logged if `configure()` is called unnecessarily"""
        fakeexternalcodebase_with_mock_get._working_copy = mock.Mock(
            spec=external_codebase.StagedRepository
        )
        with mock.patch.object(
            type(fakeexternalcodebase_with_mock_get),
            "is_configured",
            new_callable=mock.PropertyMock,
        ) as prop:
            prop.return_value = True
            caplog.set_level(
                logging.INFO,
                logger=fakeexternalcodebase_with_mock_get.log.name,
            )
            fakeexternalcodebase_with_mock_get.configure()

        assert "correctly configured" in caplog.text

    def test_configure_calls_subclass_configure_if_not_configured(
        self, fakeexternalcodebase_with_mock_get
    ):
        """Confirms that ExternalCodeBase defers to the abstractmethod `_configure` after validation."""
        fakeexternalcodebase_with_mock_get._working_copy = mock.Mock(
            spec=external_codebase.StagedRepository
        )
        with mock.patch.object(
            type(fakeexternalcodebase_with_mock_get),
            "is_configured",
            new_callable=mock.PropertyMock,
        ) as prop:
            prop.return_value = False
            with mock.patch.object(
                fakeexternalcodebase_with_mock_get, "_configure"
            ) as do_configure:
                fakeexternalcodebase_with_mock_get.configure()
        do_configure.assert_called_once()

    def test_setup_calls_get_and_configure(
        self, fakeexternalcodebase_with_mock_get, tmp_path
    ):
        """Confirms that `setup` calls both methods it wraps."""
        with (
            mock.patch.object(fakeexternalcodebase_with_mock_get, "get") as fake_get,
            mock.patch.object(
                fakeexternalcodebase_with_mock_get, "configure"
            ) as fake_conf,
        ):
            fakeexternalcodebase_with_mock_get.setup(tmp_path)
        fake_get.assert_called_once_with(tmp_path)
        fake_conf.assert_called_once()


class TestAttach:
    """Test class for `ExternalCodeBase.attach()`."""

    def test_attach_sets_working_copy_and_env_var_when_configured(
        self, fakeexternalcodebase, tmp_path, monkeypatch
    ):
        """Confirms `attach` sets `working_copy` and exports the env var when configured."""
        repo_dir = tmp_path / "repo"
        repo_dir.mkdir()
        _init_git_repo(repo_dir)
        monkeypatch.delenv(fakeexternalcodebase.root_env_var, raising=False)

        fakeexternalcodebase._configured = True
        with mock.patch(
            "cstar.base.external_codebase._local_repo_mismatch", return_value=""
        ):
            fakeexternalcodebase.attach(repo_dir)

        assert fakeexternalcodebase.working_copy.path == repo_dir
        assert os.environ[fakeexternalcodebase.root_env_var] == str(repo_dir)

    def test_attach_raises_filenotfounderror_without_git_checkout(
        self, fakeexternalcodebase, tmp_path
    ):
        """Confirms `attach` raises FileNotFoundError if `target_dir` has no `.git`."""
        non_repo_dir = tmp_path / "not_a_repo"
        non_repo_dir.mkdir()

        with pytest.raises(FileNotFoundError, match="no git checkout"):
            fakeexternalcodebase.attach(non_repo_dir)

    def test_attach_raises_and_never_configures_when_not_configured(
        self, fakeexternalcodebase, tmp_path, monkeypatch
    ):
        """Confirms `attach` raises CstarExpectationFailed and never calls `_configure`
        when the checkout's build artifacts are missing.
        """
        repo_dir = tmp_path / "repo"
        repo_dir.mkdir()
        _init_git_repo(repo_dir)
        monkeypatch.delenv(fakeexternalcodebase.root_env_var, raising=False)

        fakeexternalcodebase._configured = False
        with (
            mock.patch(
                "cstar.base.external_codebase._local_repo_mismatch", return_value=""
            ),
            mock.patch.object(fakeexternalcodebase, "_configure") as mock_configure,
        ):
            with pytest.raises(
                CstarExpectationFailed, match="build artifacts are missing"
            ):
                fakeexternalcodebase.attach(repo_dir)
        mock_configure.assert_not_called()
        # `working_copy` and the env var are still set: only configuration failed
        assert fakeexternalcodebase.working_copy.path == repo_dir
        assert os.environ[fakeexternalcodebase.root_env_var] == str(repo_dir)

    def test_detach_lets_get_stage_afresh_after_a_refused_attach(
        self, fakeexternalcodebase, tmp_path, monkeypatch
    ):
        """Confirms a refused `attach` still holds the checkout, which `get` would
        skip, and that `detach` forgets it so `get` stages again.
        """
        repo_dir = tmp_path / "repo"
        repo_dir.mkdir()
        _init_git_repo(repo_dir)
        monkeypatch.delenv(fakeexternalcodebase.root_env_var, raising=False)
        fakeexternalcodebase._configured = False
        with (
            mock.patch(
                "cstar.base.external_codebase._local_repo_mismatch", return_value=""
            ),
            pytest.raises(CstarExpectationFailed),
        ):
            fakeexternalcodebase.attach(repo_dir)

        fakeexternalcodebase.detach()

        assert fakeexternalcodebase.working_copy is None
        staged = tmp_path / "staged"
        with mock.patch.object(
            fakeexternalcodebase.source,
            "stage",
            return_value=mock.Mock(spec=external_codebase.StagedRepository),
        ) as stage:
            fakeexternalcodebase.get(staged)
        stage.assert_called_once_with(target_dir=staged)

    def test_attach_reports_checkout_mismatch_before_build_check(
        self, fakeexternalcodebase, tmp_path, monkeypatch
    ):
        """Confirms `attach` reports a checkout-target mismatch, and does not even
        check for build artifacts, when the clone does not match the source's
        checkout target.
        """
        repo_dir = tmp_path / "repo"
        repo_dir.mkdir()
        _init_git_repo(repo_dir)
        monkeypatch.delenv(fakeexternalcodebase.root_env_var, raising=False)

        mismatch = "HEAD is at abc but 'x' resolves to def"
        with (
            mock.patch(
                "cstar.base.external_codebase._local_repo_mismatch",
                return_value=mismatch,
            ),
            mock.patch.object(fakeexternalcodebase, "_is_built_at") as mock_is_built_at,
        ):
            with pytest.raises(
                CstarExpectationFailed,
                match=f"cannot be adopted: {mismatch}",
            ):
                fakeexternalcodebase.attach(repo_dir)
        mock_is_built_at.assert_not_called()

    def test_attach_is_offline_and_names_missing_target(
        self, fakeexternalcodebase, tmp_path, monkeypatch
    ):
        """Confirms `attach` resolves the checkout target in the local clone only,
        never contacting the remote, and names the missing target in the error.
        """
        repo_dir = tmp_path / "repo"
        repo_dir.mkdir()
        _init_git_repo(repo_dir)
        monkeypatch.delenv(fakeexternalcodebase.root_env_var, raising=False)

        fakeexternalcodebase._configured = True
        mock_get_hash = mock.Mock(
            side_effect=AssertionError("attach must not contact the remote")
        )
        with mock.patch(
            "cstar.base.gitutils._get_hash_from_checkout_target", mock_get_hash
        ):
            with pytest.raises(
                CstarExpectationFailed, match="not present in the clone"
            ):
                fakeexternalcodebase.attach(repo_dir)
        mock_get_hash.assert_not_called()
