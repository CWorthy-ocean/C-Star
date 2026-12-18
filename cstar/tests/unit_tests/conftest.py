import json
import logging
import os
import shutil
import signal
import socket
import subprocess
import sys
import tempfile
import threading
import uuid
from collections.abc import Awaitable, Callable, Generator, Iterable, Sequence
from contextlib import AbstractContextManager, contextmanager
from datetime import datetime
from pathlib import Path
from typing import Any, Protocol, cast
from unittest import mock

import pytest

from cstar.base.additional_code import AdditionalCode
from cstar.base.deprecation import _WARNED
from cstar.base.discretization import Discretization
from cstar.base.env import (
    ENV_CSTAR_ALLOW_LOGIN_NODE_RUN,
    ENV_CSTAR_CACHE_HOME,
    ENV_CSTAR_CATALOG,
    ENV_CSTAR_CONFIG_HOME,
    ENV_CSTAR_CONFIG_REPORTED,
    ENV_CSTAR_DATA_HOME,
    ENV_CSTAR_PROJECT_HOME,
    ENV_CSTAR_RUNID,
    ENV_CSTAR_STATE_HOME,
    ENV_CSTAR_SYSTEM,
    FLAG_ON,
    USER_CONFIG_FILENAME,
    CatalogRoots,
    catalog_roots,
    load_user_config,
)
from cstar.base.external_codebase import ExternalCodeBase
from cstar.base.gitutils import git_location_to_raw
from cstar.base.input_dataset import InputDataset
from cstar.base.log import _WARNED_LOG_LEVELS, get_logger
from cstar.base.utils import additional_files_dir
from cstar.catalog import domain_catalog
from cstar.execution.file_system import _THREAD_LOCKS, _UNLOCKED_DIRS
from cstar.io.constants import SourceClassification
from cstar.io.retriever import Retriever
from cstar.io.source_data import SourceData, SourceDataCollection, _SourceInspector
from cstar.io.staged_data import (
    StagedData,
    StagedDataCollection,
    StagedFile,
    StagedRepository,
)
from cstar.io.stager import Stager
from cstar.marbl.external_codebase import MARBLExternalCodeBase
from cstar.orchestration.index import default_index
from cstar.orchestration.models import Step, Workplan
from cstar.orchestration.orchestration import LiveStep, LiveWorkplan
from cstar.orchestration.serialization import deserialize, serialize
from cstar.orchestration.tracking import TrackingRepository, WorkplanRun
from cstar.pio.external_codebase import PIOExternalCodeBase
from cstar.roms.file_system import RomsFileSystemManager
from cstar.roms.namelist import _LOGGED_NEWER_THAN_KNOWN, release_ref_for_remote
from cstar.system.manager import _WARNED_SYSTEM, get_sysmgr
from cstar.system.scheduler import SCHEDULER_SLURM
from cstar.tests.unit_tests.fake_abc_subclasses import (
    FakeExternalCodeBase,
    FakeInputDataset,
    StubSimulation,
)
from cstar.tests.unit_tests.orchestration.manifest_runs import write_identity

################################################################################
# Network guard
################################################################################

_LOOPBACK_HOSTS = frozenset({"localhost", "127.0.0.1", "::1"})


class NetworkAccessInUnitTestError(RuntimeError):
    """A unit test tried to reach a remote host outside a pooch download."""


def _called_from_pooch() -> bool:
    """Whether the current call stack runs through pooch.

    Building a real roms-tools Grid downloads ETOPO5 (roms-tools) and the Natural
    Earth land mask (regionmask) through pooch, which caches them (and CI caches
    the pooch directories), so those are the one kind of download allowed.
    """
    frame = sys._getframe()
    while frame is not None:
        if frame.f_globals.get("__name__", "").split(".")[0] == "pooch":
            return True
        frame = frame.f_back  # type: ignore[assignment]
    return False


def _calling_modules(limit: int = 25) -> str:
    """Name the modules nearest the lookup on the call stack, outermost first,
    for the guard's error: a refused lookup is often caught and shown without a
    traceback (a wizard status line, for one).
    """
    names: list[str] = []
    frame = sys._getframe(1)
    while frame is not None:
        name = frame.f_globals.get("__name__", "?")
        if not names or names[-1] != name:
            names.append(name)
        frame = frame.f_back  # type: ignore[assignment]
    return " > ".join(reversed(names[:limit]))


def _refuse_remote_host(host: object) -> None:
    if isinstance(host, bytes):
        host = host.decode()
    if host is None or host in _LOOPBACK_HOSTS or _called_from_pooch():
        return
    msg = (
        f"Unit tests must not use the network (tried to reach {host!r}). "
        "Mock the fetch or use a local fixture; live fetches made CI flaky. "
        f"[thread {threading.current_thread().name}; via {_calling_modules()}]"
    )
    raise NetworkAccessInUnitTestError(msg)


@pytest.fixture(autouse=True)
def _block_network() -> Generator[None]:
    """Fail any unit test that resolves a remote host outside a pooch download.

    HTTP clients (requests/urllib3, asyncio) resolve every host, IP literals
    included, through `socket.getaddrinfo`. Git subprocesses are limited to local
    repositories. Function-scoped so the guard ends with each unit test and never
    reaches other test tiers run in the same session.
    """
    real_getaddrinfo = socket.getaddrinfo

    def guarded_getaddrinfo(host: object, *args: Any, **kwargs: Any) -> Any:
        _refuse_remote_host(host)
        return real_getaddrinfo(host, *args, **kwargs)  # type: ignore[arg-type]

    with (
        mock.patch("socket.getaddrinfo", guarded_getaddrinfo),
        mock.patch.dict(os.environ, {"GIT_ALLOW_PROTOCOL": "file"}),
    ):
        yield


@pytest.fixture(autouse=True)
def _no_compiler_calls() -> Generator[None]:
    """Keep a build key from running the machine's MPI wrapper.

    `ROMSSimulation` reads the compiler version for each build key by running
    ``<wrapper> --version``; a unit test gets a fixed one instead.
    """
    with mock.patch(
        "cstar.roms.simulation.compiler_version", return_value="GNU Fortran test"
    ):
        yield


@pytest.fixture(autouse=True)
def _no_squeue_calls() -> Generator[None]:
    """Keep a status query from running the machine's `squeue`.

    `get_squeue_states` and `SlurmJob.status` read the controller with `squeue`;
    a unit test gets an empty listing, as for a controller that holds no job.
    """
    with mock.patch("cstar.execution.scheduler_job._run_squeue", return_value=""):
        yield


@pytest.fixture(autouse=True)
def _clear_release_ref_cache() -> Generator[None]:
    """Forget cached ucla-roms commit-hash resolutions around each unit test.

    `release_ref_for_remote` caches per process, so a warning or a failed
    resolution from one test would otherwise decide what the next one sees.
    """
    release_ref_for_remote.cache_clear()
    yield
    release_ref_for_remote.cache_clear()


@pytest.fixture(autouse=True)
def _clear_newer_release_log() -> Generator[None]:
    """Forget which too-new ucla-roms refs were logged around each unit test.

    The newer-than-known release warning is logged once per ref per process,
    so one test's log line would otherwise hide the next one's.
    """
    _LOGGED_NEWER_THAN_KNOWN.clear()
    yield
    _LOGGED_NEWER_THAN_KNOWN.clear()


@pytest.fixture(autouse=True)
def _clear_system_warnings() -> Generator[None]:
    """Forget which system warnings were logged around each unit test.

    `warn_once` warns once per message per process (the generic-context fallback,
    a launch on an unrecognised cluster's login node), so one test's warning
    would otherwise hide the next one's.
    """
    _WARNED_SYSTEM.clear()
    yield
    _WARNED_SYSTEM.clear()


@pytest.fixture(autouse=True)
def _clear_deprecation_warnings() -> Generator[None]:
    """Forget which deprecations were announced around each unit test.

    `deprecated` warns once per message per process, so one test's warning
    would otherwise hide the next one's.
    """
    _WARNED.clear()
    yield
    _WARNED.clear()


@pytest.fixture(autouse=True)
def _clear_log_level_warnings() -> Generator[None]:
    """Forget which unrecognised log levels were reported around each unit test.

    `parse_log_level_name` reports a bad level once per process, so one test's
    report would otherwise hide the next one's.
    """
    _WARNED_LOG_LEVELS.clear()
    yield
    _WARNED_LOG_LEVELS.clear()


@pytest.fixture(autouse=True)
def _clear_lock_registries() -> Generator[None]:
    """Forget the per-path thread locks and the directories reported unlockable.

    `locked_if_supported` warns once per directory per process, so one test's
    warning would otherwise hide the next one's.
    """
    _THREAD_LOCKS.clear()
    _UNLOCKED_DIRS.clear()
    yield
    _THREAD_LOCKS.clear()
    _UNLOCKED_DIRS.clear()


@pytest.fixture(autouse=True)
def _restore_log_levels() -> Generator[None]:
    """Put the root logger and every existing logger back to the level each had
    before the unit test.

    The CLI root callback and the commands' ``--log-level`` option reset every
    logger to defer to the root logger and set the root's level, which would
    otherwise leak into the tests that follow. Handlers are left alone: a root
    logger without them makes `get_logger` reset its level. Only a level that
    changed is set back, because each `setLevel` clears every logger's cache.
    """
    root_level = logging.root.level
    levels = [
        (logger, logger.level)
        for logger in logging.root.manager.loggerDict.values()
        if isinstance(logger, logging.Logger)
    ]
    yield
    if logging.root.level != root_level:
        logging.root.setLevel(root_level)
    for logger, level in levels:
        if logger.level != level:
            logger.setLevel(level)


@pytest.fixture(autouse=True)
def _clear_default_run_index() -> Generator[None]:
    """Forget the process's shared run index around each unit test.

    `default_index` scans the run directories once per process, so what one test
    left in its data home would otherwise decide what the next one finds.
    """
    default_index.cache_clear()
    yield
    default_index.cache_clear()


@pytest.fixture(autouse=True)
def _isolate_system_manager() -> Generator[None]:
    """Forget the process's system manager and restore `os.environ` around each
    unit test.

    `get_sysmgr` builds its manager once per process, and building it loads the
    active toolchain's env into `os.environ`, so the system one test detected, and
    the env it loaded, would otherwise decide what the next one finds. Under
    pytest-xdist that next test depends on which files share a worker.
    """
    get_sysmgr.cache_clear()
    with mock.patch.dict(os.environ):
        yield
    get_sysmgr.cache_clear()


@pytest.fixture(autouse=True)
def _wide_cli_output(monkeypatch: pytest.MonkeyPatch) -> None:
    """Render rich output 1000 columns wide in each unit test.

    Without a width, rich uses the terminal's, or 80 columns, so a long tmp path
    in a table or error panel wraps, and whether it does depends on the machine
    and, under pytest-xdist, on the worker's tmp directory. A test that wants
    another width passes ``COLUMNS`` to `CliRunner.invoke`.
    """
    monkeypatch.setenv("COLUMNS", "1000")


@pytest.fixture(autouse=True)
def _close_figures() -> Generator[None]:
    """Close every pyplot figure a unit test left open.

    Code that saves ``plt.gcf()`` after a plotting call (the wizard's grid
    previews) would otherwise draw a figure from an earlier test, such as a
    cartopy map whose coastlines it then tries to download.
    """
    yield
    if "matplotlib.pyplot" in sys.modules:
        sys.modules["matplotlib.pyplot"].close("all")


@pytest.fixture(autouse=True)
def _no_project_home(monkeypatch: pytest.MonkeyPatch) -> None:
    """Remove the project home from the environment of each unit test.

    The run index reads the project's runs area, so a machine that sets
    `CSTAR_PROJECT_HOME` or `PROJECT` would otherwise show its real runs to the
    test. A test that wants a project area sets one itself.
    """
    monkeypatch.delenv(ENV_CSTAR_PROJECT_HOME, raising=False)
    # the variable that `CSTAR_PROJECT_HOME` defaults to
    monkeypatch.delenv("PROJECT", raising=False)


@pytest.fixture(autouse=True)
def _no_system_setting(monkeypatch: pytest.MonkeyPatch) -> None:
    """Remove `CSTAR_SYSTEM` from the environment of each unit test.

    The setting overrides system detection, so a developer's shell that sets it
    would otherwise change which context every test builds. A test that wants a
    chosen system sets one itself.
    """
    monkeypatch.delenv(ENV_CSTAR_SYSTEM, raising=False)


@pytest.fixture(autouse=True)
def _no_detection_paths(monkeypatch: pytest.MonkeyPatch) -> None:
    """Make every `detect` path rule miss, for each unit test.

    Oscar is recognised by its `/oscar/home` mount, not an environment variable, so
    clearing the environment cannot hide it: run on Oscar, every test that detects
    the system would find Oscar. A test of that detection replaces
    `cstar.system.spec.path_is_dir` itself.
    """
    monkeypatch.setattr("cstar.system.spec.path_is_dir", lambda _path: False)


@pytest.fixture(autouse=True)
def _no_user_system_files(monkeypatch: pytest.MonkeyPatch) -> None:
    """Hide every system file but the bundled ones, for each unit test.

    With `CSTAR_CATALOG` unset, C-Star reads ``~/cstar/catalog/systems/``: a
    developer's own system file there would change which context a test builds. A
    test of the layers uses `system_file_layers`, which reads `CSTAR_CATALOG` again.
    """
    monkeypatch.setattr(
        "cstar.system.manager.catalog_roots", lambda: CatalogRoots(None, ())
    )


@pytest.fixture
def system_file_layers(monkeypatch: pytest.MonkeyPatch) -> None:
    """Read system files from the `CSTAR_CATALOG` the test sets, as C-Star does."""
    monkeypatch.setattr("cstar.system.manager.catalog_roots", catalog_roots)


@pytest.fixture(autouse=True)
def _allow_login_node_run(monkeypatch: pytest.MonkeyPatch) -> None:
    """Let ROMS launch in each unit test, whatever the host.

    On a cluster's login node `ROMSSimulation.check_launch_location` would
    otherwise refuse every test that builds a UCLA-ROMS runner or calls `run`. A
    test of the refusal requests `login_node`, which clears the flag.
    """
    monkeypatch.setenv(ENV_CSTAR_ALLOW_LOGIN_NODE_RUN, FLAG_ON)


@pytest.fixture
def login_node(monkeypatch: pytest.MonkeyPatch) -> Generator[None]:
    """Put the process outside any scheduler job on a system with a SLURM scheduler."""
    for name in (
        "SLURM_JOB_ID",
        "SLURM_JOBID",
        "PBS_JOBID",
        ENV_CSTAR_ALLOW_LOGIN_NODE_RUN,
    ):
        monkeypatch.delenv(name, raising=False)

    with (
        mock.patch(
            "cstar.system.manager.CStarSystemManager.scheduler",
            new_callable=mock.PropertyMock,
            return_value=mock.MagicMock(family=SCHEDULER_SLURM),
        ),
        mock.patch(
            "cstar.system.manager.CStarSystemManager.name",
            new_callable=mock.PropertyMock,
            return_value="fake_hpc",
        ),
    ):
        yield


def _tagged_git_repo(repo: Path, tags: Sequence[str | None]) -> list[str]:
    """Create a local git repo with one commit per entry of `tags`, tagging each
    commit with its entry unless it is `None`, and return the commit hashes.
    """
    repo.mkdir()

    def _git(*args: str) -> str:
        result = subprocess.run(
            ["git", "-c", "user.email=t@t", "-c", "user.name=t", *args],
            cwd=repo,
            capture_output=True,
            text=True,
            check=True,
        )
        return result.stdout.strip()

    _git("init", "-q")
    hashes = []
    for n, tag in enumerate(tags):
        (repo / "f").write_text(str(n))
        _git("add", "f")
        _git("commit", "-q", "-m", f"commit {n}")
        hashes.append(_git("rev-parse", "HEAD"))
        if tag is not None:
            _git("tag", tag)
    return hashes


@pytest.fixture
def tagged_ucla_roms_clone(tmp_path: Path) -> dict[str, str | Path]:
    """A tiny local git repo mimicking ucla-roms release-tag history.

    History: commit tagged ``0.4.2`` -> commit tagged only ``exp-marker`` (a
    non-release tag, which release resolution must ignore) -> commit tagged
    ``0.5.0``. Returns the repo path and the three commit hashes.
    """
    repo = tmp_path / "ucla-roms"
    hash_0_4_2, hash_after_0_4_2, hash_0_5_0 = _tagged_git_repo(
        repo, ["0.4.2", "exp-marker", "0.5.0"]
    )
    return {
        "repo": repo,
        "hash_0_4_2": hash_0_4_2,
        "hash_after_0_4_2": hash_after_0_4_2,
        "hash_0_5_0": hash_0_5_0,
    }


@pytest.fixture
def tagged_ucla_roms_0_11_clone(tmp_path: Path) -> dict[str, str | Path]:
    """Like `tagged_ucla_roms_clone`, around the 0.11.0 boundary.

    History: commit tagged ``0.10.1`` -> an untagged commit -> commit tagged
    ``0.11.0``. Returns the repo path and the three commit hashes.
    """
    repo = tmp_path / "ucla-roms-0.11"
    hash_0_10_1, hash_after_0_10_1, hash_0_11_0 = _tagged_git_repo(
        repo, ["0.10.1", None, "0.11.0"]
    )
    return {
        "repo": repo,
        "hash_0_10_1": hash_0_10_1,
        "hash_after_0_10_1": hash_after_0_10_1,
        "hash_0_11_0": hash_0_11_0,
    }


@pytest.fixture
def https_url_for(monkeypatch: pytest.MonkeyPatch) -> Callable[[Path], str]:
    """Return a function that serves a local git repo under an HTTPS URL.

    A blueprint's codebase `location` must be a remote URL. Git rewrites the
    returned URL to the repo (``url.<repo>.insteadOf``, set through
    ``GIT_CONFIG_*`` for this test only), so code that clones it reads the local
    repo and no request leaves the machine.
    """

    def _url(repo: Path) -> str:
        url = f"https://example.invalid/{repo.parent.name}/{repo.name}.git"
        monkeypatch.setenv("GIT_CONFIG_COUNT", "1")
        monkeypatch.setenv("GIT_CONFIG_KEY_0", f"url.{repo}.insteadOf")
        monkeypatch.setenv("GIT_CONFIG_VALUE_0", url)
        return url

    return _url


@pytest.fixture(scope="module")
def complete_blueprint_path(tests_path: Path) -> Path:
    """Fixture that returns the path to a valid, fully-populated blueprint.

    Returns
    -------
    Path
    """
    filename = "blueprint_complete.yaml"
    relative_path = Path("integration_tests") / "blueprints" / filename
    return (tests_path / relative_path).expanduser().resolve()


@pytest.fixture
def no_pnetcdf() -> Generator[None]:
    """Fixture that looks up ParallelIO's dependencies as on a machine that sets
    NETCDFHOME but no PNETCDFHOME, in its system env or its shell.
    """
    with mock.patch.object(
        PIOExternalCodeBase,
        "_get_dependency_root",
        side_effect=lambda var: None if var == "PNETCDFHOME" else "/netcdf/home",
    ):
        yield


@pytest.fixture
def copies_dir(tmp_path: Path) -> Path:
    """Fixture to return a re-usable directory path for copying modified templates."""
    bp_copies_dir = (tmp_path / "input-copies").expanduser().resolve()
    bp_copies_dir.mkdir(parents=True, exist_ok=True)
    return bp_copies_dir


@pytest.fixture
def working_dir(tmp_path: Path) -> Path:
    """Fixture to return a re-usable directory path for copying modified templates."""
    bp_working_dir = (tmp_path / "bp-workdir").expanduser().resolve()
    bp_working_dir.mkdir(parents=True, exist_ok=True)
    return bp_working_dir


@pytest.fixture
def blueprint_path(
    complete_blueprint_path: Path, copies_dir: Path, working_dir: Path
) -> Path:
    """Fixture that returns the path to a valid, fully-populated blueprint.

    Returns
    -------
    Path
    """
    # replace workdir that can result in writing to the working directory
    bp_content = complete_blueprint_path.read_text()
    bp_content = bp_content.replace("temp_out_dir", str(working_dir))

    # write a copy of the modified template and return that path
    bp_copy_path = copies_dir / complete_blueprint_path.name
    bp_copy_path.write_text(bp_content)
    return bp_copy_path


@pytest.fixture
def offline_remote_files() -> Generator[None]:
    """Classify remote locations without the network: `.git` URLs as
    repositories, every other URL as a binary (netCDF) file.

    For tests that construct a simulation from a blueprint with remote URLs,
    e.g. `blueprint_path`.
    """
    with (
        mock.patch.object(
            _SourceInspector,
            "_is_repository",
            new_callable=mock.PropertyMock,
            return_value=False,
        ),
        mock.patch.object(
            _SourceInspector,
            "_http_is_html",
            new_callable=mock.PropertyMock,
            return_value=False,
        ),
        mock.patch(
            "cstar.io.source_data.get_remote_header",
            return_value=b"CDF\x02\x00\x00\x00\x00",
        ),
    ):
        yield


################################################################################
# Widget cleanup
################################################################################


def _open_widgets() -> dict[str, Any]:
    """Every open ipywidgets widget by model id, or nothing before ipywidgets loads.

    ipywidgets keeps each widget in this registry, and the comm manager keeps its
    comm, until the widget is closed, so without a close every wizard a test builds
    lives until the session ends. The registry is private: its public accessor,
    `Widget.widgets`, is deprecated, and `Widget.close_all` would also close the
    widgets of module-scoped fixtures.
    """
    module = sys.modules.get("ipywidgets.widgets.widget")
    return module._instances if module is not None else {}


def _close_widgets(model_ids: Iterable[str]) -> None:
    open_widgets = _open_widgets()
    for model_id in model_ids:
        if (widget := open_widgets.get(model_id)) is not None:
            widget.close()


@pytest.fixture(scope="module", autouse=True)
def _close_module_widgets() -> Generator[frozenset[str]]:
    """Close the widgets a test module's tests and fixtures left open, at its end.

    Yields the widgets open when the module started, which it leaves alone. A
    widget fixture broader than module scope would be closed at the end of the
    first module that uses it, so keep widget fixtures module-scoped or narrower.
    """
    before = frozenset(_open_widgets())
    yield before
    _close_widgets(set(_open_widgets()) - before)


@pytest.fixture(autouse=True)
def _close_test_widgets(_close_module_widgets: frozenset[str]) -> Generator[None]:
    """Close the widgets each unit test opened when the test ends.

    A test that starts with widgets its module opened earlier (a module-scoped
    wizard shared by its tests) may have attached new widgets to them. A closed
    widget has no model id, so an open container holding one raises
    AttributeError the next time it sends its children; such a test's widgets
    are left for `_close_module_widgets`. Module-scoped fixtures are set up
    before this one, so their widgets are never counted as the test's own.
    """
    before = set(_open_widgets())
    yield
    if before - _close_module_widgets:
        return
    _close_widgets(set(_open_widgets()) - before)


################################################################################
# SourceData
################################################################################


class MockStager(Stager):
    """Mock subclass of Stager to skip any staging and retrieval logic.

    `stage` returns a MockStagedData instance
    """

    @property
    def retriever(self):
        if not hasattr(self, "_retriever"):
            self._retriever = mock.Mock(spec=Retriever)
        return self._retriever

    def stage(self, target_dir: Path, name: str = ""):
        return MockStagedData(
            source=self.source, path=target_dir / (name or self.source.basename)
        )


class MockRetriever(Retriever):
    def read(self, bytes_to_have_read: bytes = b"fake_bytes") -> bytes:
        return bytes_to_have_read

    def _save(self, target_dir: Path) -> Path:
        return target_dir


class MockStagedData(StagedData):
    """Mock subclass of StagedData to skip any filesystem and network logic.

    Can be initialized with 'mock_changed_from_source' param to set the value of
    the 'changed_from_source' property
    """

    def __init__(
        self, source: "SourceData", path: "Path", mock_changed_from_source: bool = False
    ):
        super().__init__(source, path)
        self._mock_changed_from_source = mock_changed_from_source

    @property
    def changed_from_source(self) -> bool:
        return self._mock_changed_from_source

    def unstage(self):
        pass

    def reset(self):
        pass


class MockSourceInspector(_SourceInspector):
    """Mock subclass of _SourceInspector to skip any classification logic.

    Tests can initialize with 'classification' parameter to set the desired classification manually.
    """

    def __init__(
        self, location: str | Path, classification: SourceClassification | None = None
    ):
        self._location = str(location)
        # Specifically for this mock, user chooses classification
        self._source_type = classification.value.source_type if classification else None
        self._location_type = (
            classification.value.location_type if classification else None
        )
        self._file_encoding = (
            classification.value.file_encoding if classification else None
        )


class MockSourceData(SourceData):
    """Mock subclass of SourceData to skip any filesystem or network logic.

    Tests can provide 'classification' parameter to set desired classification manually.
    """

    def __init__(
        self,
        location: str | Path,
        identifier: str | None = None,
        # Specifically for this mock, user chooses classification
        classification: SourceClassification = SourceClassification.LOCAL_TEXT_FILE,
    ):
        self._location = str(location)
        self._identifier = identifier

        self._classification = classification

        self._stager = MockStager(source=self)
        self._retriever = MockRetriever(source=self)


@pytest.fixture
def mocksourcedata_factory() -> Callable[
    [SourceClassification, str | Path, str | None], MockSourceData
]:
    """
    Fixture that returns a MockSourceData instance with chosen attributes

    Parameters
    ----------
    classification (SourceClassification):
        The desired classification to be set manually, avoiding complex classification logic
    location (str or Path):
        The desired location attribute associated with the mock data source
    identifier (str, default None)
        The desired identifier attribute associated with the mock data source

    Returns
    -------
    MockSourceData
        A populated SourceData subclass with the specified characteristics
    """

    def factory(
        classification: SourceClassification,
        location: str | Path,
        identifier: str | None = None,
    ) -> MockSourceData:
        instance = MockSourceData(
            classification=classification,
            location=location,
            identifier=identifier,
        )
        return instance

    return factory


class AdditionalCodeFn(Protocol):
    def __call__(
        self,
        location: str,
        subdir: str = "",
        checkout_target: str = "",
        files: Iterable[str] = (),
    ) -> AdditionalCode: ...


class SourceDataFn(Protocol):
    def __call__(
        self,
        location: str | Path,
        identifier: str | None = None,
        classification: SourceClassification = SourceClassification.LOCAL_TEXT_FILE,
    ) -> SourceData: ...


class DefaultSourceDataFn(Protocol):
    def __call__(
        self,
    ) -> SourceData: ...


class SourceDataCollectionFn(Protocol):
    def __call__(
        self,
        locations: Sequence[str | Path] | None = None,
        identifiers: Sequence[str] | None = None,
        classification: SourceClassification = SourceClassification.REMOTE_BINARY_FILE,
    ) -> SourceDataCollection: ...


class StagedRepoFn(Protocol):
    def __call__(
        self,
        path: Path,
        source: SourceData,
        changed_from_source: bool,
    ) -> StagedRepository: ...


class StagedFileFn(Protocol):
    def __call__(
        self,
        path: Path,
        source: SourceData,
        changed_from_source: bool,
    ) -> StagedFile: ...


@pytest.fixture
def mocksourcedata_remote_repo() -> SourceDataFn:
    """Fixture to create a MockSourceData instance with remote repository-like characteristics

    Parameters
    ----------
    location, str, optional:
        The desired location associated with this MockSourceData
    identifier, optional:
        The desired identifier associated with this MockSourceData

    """

    def _create(
        location: str | Path = "https://github.com/test/repo.git",
        identifier: str | None = "test_target",
        classification: SourceClassification = SourceClassification.REMOTE_REPOSITORY,
    ) -> SourceData:
        return MockSourceData(
            location=location,
            identifier=identifier,
            classification=classification,
        )

    return _create


@pytest.fixture
def mocksourcedata_local_file() -> SourceDataFn:
    """Fixture to create a MockSourceData instance with local-path-like characteristics

    Parameters
    ----------
    location, str, optional:
        The desired location associated with this MockSourceData
    identifier, optional:
        The desired identifier associated with this MockSourceData
    """

    def _create(
        location: str | Path = "some/local/source/path/local_file.nc",
        identifier: str | None = "test_target",
        classification: SourceClassification = SourceClassification.LOCAL_BINARY_FILE,
    ) -> SourceData:
        return MockSourceData(
            classification=classification,
            location=location,
            identifier=identifier,
        )

    return _create


@pytest.fixture
def mocksourcedata_local_text_file() -> SourceDataFn:
    """Fixture to create a MockSourceData instance with local-textfile-like characteristics

    Parameters
    ----------
    location, str, optional:
        The desired location associated with this MockSourceData
    identifier, optional:
        The desired identifier associated with this MockSourceData
    """

    def _create(
        location: str | Path = "some/local/source/path/local_file.yaml",
        identifier: str | None = "test_target",
        classification: SourceClassification = SourceClassification.LOCAL_TEXT_FILE,
    ) -> SourceData:
        return MockSourceData(
            classification=classification,
            location=location,
            identifier=identifier,
        )

    return _create


@pytest.fixture
def mocksourcedata_remote_file() -> SourceDataFn:
    """Fixture to create a MockSourceData instance with remote-binary-file-like characteristics

    Parameters
    ----------
    location, str, optional:
        The desired location associated with this MockSourceData
    identifier, optional:
        The desired identifier associated with this MockSourceData
    """

    def _create(
        location: str | Path = "http://example.com/remote_file.nc",
        identifier: str | None = "abc123",
        classification: SourceClassification = SourceClassification.REMOTE_BINARY_FILE,
    ) -> SourceData:
        return MockSourceData(
            classification=classification,
            location=location,
            identifier=identifier,
        )

    return _create


@pytest.fixture
def mocksourcedata_remote_text_file() -> Callable[[str, str], SourceData]:
    """Fixture to create a MockSourceData instance with remote textfile-like characteristics

    Parameters
    ----------
    location, str, optional:
        The desired location associated with this MockSourceData
    identifier, optional:
        The desired identifier associated with this MockSourceData
    """

    def _create(
        location: str | Path = "http://example.com/remote_file.yaml",
        identifier: str = "abc123",
    ) -> SourceData:
        return MockSourceData(
            classification=SourceClassification.REMOTE_TEXT_FILE,
            location=location,
            identifier=identifier,
        )

    return _create


@pytest.fixture
def mock_sourcedatacollection() -> SourceDataCollectionFn:
    """Factory fixture to create a MockSourceDataCollection instance with user-supplied classification.

    Parameters
    ----------
    locations, list[str], optional:
        The desired locations associated with each SourceData in the collection
    identifiers, list[str], optional:
        The desired identifiers associated with each SourceData in the collection
    classification, SourceClassification, optional:
        The desired classification this SourceDataCollection should assume
    """
    default_location = "http://example.com/"
    default_locations = [
        default_location + "remote_file_0.nc",
        default_location + "remote_file_1.nc",
    ]
    default_identifiers = ["test_target0", "test_target1"]
    default_classification = SourceClassification.REMOTE_BINARY_FILE

    def _create(
        locations: Sequence[str | Path] | None = default_locations,
        identifiers: Sequence[str] | None = default_identifiers,
        classification: SourceClassification = default_classification,
    ) -> SourceDataCollection:
        source_data_instances: list[SourceData] = []
        locations = locations or []
        for i in range(len(locations)):
            identifier = identifiers[i] if identifiers else None
            source_data_instances.append(
                MockSourceData(
                    classification=classification,
                    location=locations[i],
                    identifier=identifier,
                )
            )

        return SourceDataCollection(sources=source_data_instances)

    return _create


################################################################################
# StagedData
################################################################################
@pytest.fixture
def stagedfile_remote_source(
    mocksourcedata_remote_file: Callable[[], SourceData],
) -> Generator[StagedFileFn]:
    """Factory fixture to produce a fake StagedFile from a remote source.

    Parameters
    ----------
    path: Path
        The path where this file is supposedly staged
    source: SourceData
        The SourceData from which this file was supposedly staged
    changed_from_source: bool, optional, default False
        User-specified override to the changed_from_source property
    """
    patchers: list[mock._patch[Any]] = []
    local_dir = Path("some/local/dir")
    default_source = mocksourcedata_remote_file()
    default_path = local_dir / default_source.basename

    def _create(
        path: Path = default_path,
        source: "SourceData" = default_source,
        changed_from_source: bool = False,
    ) -> "StagedFile":
        sf: StagedFile
        with mock.patch("cstar.io.staged_data.os.stat", return_value=None):
            sf = StagedFile(source=source, path=Path(path), sha256=source.identifier)

        patcher = mock.patch.object(
            type(sf), "changed_from_source", new_callable=mock.PropertyMock
        )
        prop: mock.PropertyMock = patcher.start()
        prop.return_value = changed_from_source
        patchers.append(patcher)

        return sf

    yield _create  # generator fixture: pytest handles teardown afterward

    for p in reversed(patchers):
        p.stop()


@pytest.fixture
def stagedrepository(
    mocksourcedata_remote_repo: Callable[[], SourceData],
) -> Generator[StagedRepoFn]:
    """Factory fixture to produce a fake StagedRepository from a remote source.

    Parameters
    ----------
    path: Path
        The path where this repository is supposedly staged
    source: SourceData
        The SourceData from which this repository was supposedly staged
    changed_from_source: bool, optional, default False
        User-specified override to the changed_from_source property
    """
    patchers: list[mock._patch[Any]] = []
    default_path_parent = Path("some/local/dir")
    default_source = mocksourcedata_remote_repo()
    default_path = default_path_parent / default_source.basename

    def _create(
        path: Path = default_path,
        source: "SourceData" = default_source,
        changed_from_source: bool = False,
    ) -> "StagedRepository":
        sr: StagedRepository
        with mock.patch(
            "cstar.io.staged_data._run_cmd", return_value=source.identifier
        ):
            sr = StagedRepository(source=source, path=path)

        patcher = mock.patch.object(
            type(sr), "changed_from_source", new_callable=mock.PropertyMock
        )
        prop: mock.PropertyMock = patcher.start()
        prop.return_value = changed_from_source
        patchers.append(patcher)

        return sr

    yield _create  # generator fixture: pytest handles teardown afterward

    for p in reversed(patchers):
        p.stop()


@pytest.fixture
def stageddatacollection_remote_files(
    mock_sourcedatacollection: Callable[..., SourceDataCollection],
    stagedfile_remote_source: StagedFileFn,
) -> Callable[..., StagedDataCollection]:
    """Fixture to create a MockStagedDataCollection instance with characteristics of remote binary files.

    Parameters
    ----------
    paths: list[Path]
        Paths of the locally staged data
    sources: list[SourceData]
        list of SourceData instances supposedly corresponding to `paths`
    """
    local_dir = Path("some/local/dir")
    default_sources = mock_sourcedatacollection()
    default_paths = [local_dir / f.basename for f in default_sources.sources]

    def _create(
        paths: list[Path] = default_paths,
        sources: SourceDataCollection = default_sources,
        changed_from_source: bool = False,
    ) -> "StagedDataCollection":
        staged_data_instances: list[StagedData] = []
        for i in range(len(paths)):
            source = sources[i] if sources else None
            staged_data_instances.append(
                stagedfile_remote_source(
                    path=paths[i],
                    source=source,  # type: ignore
                    changed_from_source=changed_from_source,
                )
            )
        return StagedDataCollection(items=staged_data_instances)

    return _create


################################################################################
# AdditionalCode
################################################################################


@pytest.fixture
def additionalcode_remote(
    mock_sourcedatacollection: SourceDataCollectionFn,
) -> AdditionalCodeFn:
    """Pytest fixture that provides an instance of the AdditionalCode class representing
    a remote repository.
    """
    default_location = "https://github.com/test/repo.git"
    default_checkout_target = "test123"
    default_subdir = "test/subdir"
    default_files = ["test_file_1.F", "test_file_2.py", "test_file_3.opt"]

    def _create(
        location: str = default_location,
        subdir: str = default_subdir,
        checkout_target: str = default_checkout_target,
        files: Iterable[str] = default_files,
    ) -> "AdditionalCode":
        sd = mock_sourcedatacollection(
            locations=[
                git_location_to_raw(str(location), checkout_target, f, subdir)
                for f in files
            ],
            identifiers=["fake_hash" for _ in range(len(list(files)))],
            classification=SourceClassification.REMOTE_TEXT_FILE,
        )
        mock_classify_side_effect = [
            SourceClassification.REMOTE_REPOSITORY,
        ]
        for _ in range(len(list(files))):
            mock_classify_side_effect.append(SourceClassification.REMOTE_TEXT_FILE)
        with mock.patch(
            "cstar.base.additional_code.SourceDataCollection.from_common_location",
            return_value=sd,
        ):
            ac = AdditionalCode(
                location=str(location),
                checkout_target=checkout_target,
                subdir=subdir,
                files=files,
            )

        return ac

    return _create


@pytest.fixture
def additionalcode_local(
    mock_sourcedatacollection: SourceDataCollectionFn,
) -> Callable[[str, str, list[str]], AdditionalCode]:
    """Pytest fixture that provides an instance of the AdditionalCode class representing
    code located on the local filesystem.
    """
    default_location = "/some/local/directory"
    default_subdir = "some/subdirectory"
    default_files = ["test_file_1.F", "test_file_2.py", "test_file_3.opt"]

    def _create(
        location: str | Path = default_location,
        subdir: str = default_subdir,
        files: list[str] = default_files,
    ):
        sd = mock_sourcedatacollection(
            locations=[f"{location}/{subdir}/{f}" for f in files],
            identifiers=["fake_hash" for _ in range(len(files))],
            classification=SourceClassification.LOCAL_TEXT_FILE,
        )
        mock_classify_side_effect = [
            SourceClassification.LOCAL_DIRECTORY,
        ]
        for _ in range(len(files)):
            mock_classify_side_effect.append(SourceClassification.LOCAL_TEXT_FILE)
        with mock.patch(
            "cstar.base.additional_code.SourceDataCollection.from_common_location",
            return_value=sd,
        ):
            ac = AdditionalCode(location=str(location), subdir=subdir, files=files)
            return ac

    return _create


################################################################################
# ExternalCodeBase
################################################################################


@pytest.fixture
def fakeexternalcodebase(
    mocksourcedata_remote_repo: DefaultSourceDataFn,
) -> Generator[ExternalCodeBase, None, None]:
    """Pytest fixture that provides an instance of the FakeExternalCodeBase class
    with a mocked SourceData instance.
    """
    source = mocksourcedata_remote_repo()
    patch_source_data = mock.patch(
        "cstar.base.external_codebase.SourceData", return_value=source
    )

    with patch_source_data:
        mecb = FakeExternalCodeBase()
        mecb._source = source
        yield mecb


@pytest.fixture
def fakeexternalcodebase_with_mock_get(
    mocksourcedata_remote_repo: DefaultSourceDataFn,
) -> Generator[ExternalCodeBase, None, None]:
    """Pytest fixutre that provides an instance of the MockExternalCodeBase class
    with a mocked SourceData instance.
    """
    source = mocksourcedata_remote_repo()
    patch_source_data = mock.patch(
        "cstar.base.external_codebase.SourceData", return_value=source
    )

    def mock_get(target_dir: Path | None = None) -> None:
        print(f"mock installing ExternalCodeBase at {target_dir}")

    patch_get = mock.patch(
        "cstar.base.external_codebase.ExternalCodeBase.get", mock_get
    )

    with patch_source_data, patch_get:
        mecb = FakeExternalCodeBase()
        mecb._source = source  # type: ignore
        yield mecb


@pytest.fixture
def marblexternalcodebase(
    mocksourcedata_remote_repo: SourceDataFn,
) -> Generator[MARBLExternalCodeBase, None, None]:
    """Fixture providing a `MARBLExternalCodeBase` instance for testing.

    Patches `SourceData` calls to avoid network and filesystem interaction.
    """
    source_data = mocksourcedata_remote_repo(
        location="https://marbl.com/repo.git", identifier="v1"
    )
    patch_source_data = mock.patch(
        "cstar.base.external_codebase.SourceData", return_value=source_data
    )

    with patch_source_data:
        yield MARBLExternalCodeBase()


@pytest.fixture
def marblexternalcodebase_staged(
    marblexternalcodebase: MARBLExternalCodeBase,
    stagedrepository: StagedRepoFn,
    marbl_path: Path,
) -> Generator[MARBLExternalCodeBase, None, None]:
    """Fixture providing a staged `MARBLExternalCodeBase` instance for testing.

    Sets `working_copy` to a mock StagedRepository instance.
    """
    mecb = marblexternalcodebase
    staged_data = stagedrepository(
        path=marbl_path, source=mecb.source, changed_from_source=False
    )
    mecb._working_copy = staged_data  # type: ignore
    yield mecb


@pytest.fixture
def pioexternalcodebase(
    mocksourcedata_remote_repo,
) -> Generator[PIOExternalCodeBase, None, None]:
    """Fixture providing a `PIOExternalCodeBase` instance for testing.

    Patches `SourceData` calls to avoid network and filesystem interaction.
    """
    source_data = mocksourcedata_remote_repo(
        location="https://parallelio.com/repo.git", identifier="v1"
    )
    patch_source_data = mock.patch(
        "cstar.base.external_codebase.SourceData", return_value=source_data
    )

    with patch_source_data:
        yield PIOExternalCodeBase()


@pytest.fixture
def pioexternalcodebase_staged(
    pioexternalcodebase, stagedrepository, pio_path
) -> Generator[PIOExternalCodeBase, None, None]:
    """Fixture providing a staged `PIOExternalCodeBase` instance for testing.

    Sets `working_copy` to a mock StagedRepository instance.
    """
    pecb = pioexternalcodebase
    staged_data = stagedrepository(
        path=pio_path, source=pecb.source, changed_from_source=False
    )
    pecb._working_copy = staged_data
    yield pecb


################################################################################
# InputDataset
################################################################################


@pytest.fixture
def fakeinputdataset_local(
    mocksourcedata_local_file: SourceDataFn,
) -> Generator[InputDataset, None, None]:
    """Fixture to provide a mock local InputDataset instance.

    This fixture patches properties of the SourceData class to simulate a local dataset,
    initializing it with relevant attributes like location, start date, and end date.
    """
    fake_location = "some/local/source/path/local_file.nc"
    source_data = mocksourcedata_local_file(location=fake_location)
    patch_source_data = mock.patch(
        "cstar.base.input_dataset.SourceData", return_value=source_data
    )
    with patch_source_data:
        dataset = FakeInputDataset(
            location=fake_location,
            start_date="2024-10-22 12:34:56",
            end_date="2024-12-31 23:59:59",
        )

        yield dataset


@pytest.fixture
def fakeinputdataset_remote(
    mocksourcedata_remote_file: SourceDataFn,
) -> Generator[InputDataset]:
    """Fixture to provide a mock remote InputDataset instance.

    This fixture patches properties of the SourceData class to simulate a remote dataset,
    initializing it with attributes such as URL location, file hash, and date range.

    Yields
    ------
    FakeInputDataset: Instance representing a remote input dataset for testing.
    """
    # Using context managers to patch properties on DataSource
    fake_location = "http://example.com/remote_file.nc"
    fake_hash = "abc123"
    source_data = mocksourcedata_remote_file(
        location=fake_location,
        identifier=fake_hash,
    )
    patch_source_data = mock.patch(
        "cstar.base.input_dataset.SourceData", return_value=source_data
    )
    with patch_source_data:
        # Create the InputDataset instance; it will use the mocked DataSource
        dataset = FakeInputDataset(
            location=fake_location,
            file_hash="abc123",
            start_date="2024-10-22 12:34:56",
            end_date="2024-12-31 23:59:59",
        )

        # Yield the dataset for use in the test
        yield dataset


################################################################################
# Simulation
################################################################################


@pytest.fixture
def stub_simulation(
    fakeexternalcodebase_with_mock_get: ExternalCodeBase,
    additionalcode_local: Callable[[], AdditionalCode],
    tmp_path: Path,
) -> StubSimulation:
    """Fixture providing a `StubSimulation` instance for testing.

    This fixture sets up a minimal `StubSimulation` instance with a mock external
    codebase, runtime and compile-time code, and basic discretization settings.
    The temporary directory (`tmp_path`) serves as the working directory for the
    simulation.

    Yields
    ------
    StubSimulation: instance configured for testing

    """
    sim = StubSimulation(
        name="TestSim",
        directory=tmp_path,
        codebase=fakeexternalcodebase_with_mock_get,
        runtime_code=additionalcode_local(),
        compile_time_code=additionalcode_local(),
        discretization=Discretization(),
        start_date="2025-01-01",
        end_date="2025-12-31",
        valid_start_date="2024-01-01",
        valid_end_date="2026-01-01",
    )
    return sim


@pytest.fixture
def log() -> logging.Logger:
    return get_logger("cstar.tests.unit_tests")


@pytest.fixture
def marbl_path(tmp_path: Path) -> Path:
    # A path to a temporary directory for writing the marbl code
    return tmp_path / "marbl"


@pytest.fixture
def pio_path(tmp_path: Path) -> Path:
    # A path to a temporary directory for writing the parallelio code
    return tmp_path / "pio"


@pytest.fixture
def roms_path(tmp_path: Path) -> Path:
    # A path to a temporary directory for writing the roms code
    return tmp_path / "roms"


@pytest.fixture(scope="session")
def mock_system_name() -> str:
    # A name for the mock system/platform executing the tests.
    return "mock_system"


@pytest.fixture
def mock_path_resolve():
    """Fixture to mock Path.resolve() so it returns the calling Path."""

    def fake_resolve(self: Path) -> Path:
        return self

    with mock.patch.object(
        Path, "resolve", side_effect=fake_resolve, autospec=True
    ) as mock_resolve:
        yield mock_resolve


################################################################################
## ROMS-related
## NOTE These should be moved to `roms/conftest.py` longer term. Higher level
## tests should remain general (e.g. using a generic 'Simulation' subclass) rather than
## using ROMS-specific fixtures (e.g. 'ROMSSimulation')
################################################################################
from cstar.roms.discretization import ROMSDiscretization  # noqa: E402
from cstar.roms.external_codebase import ROMSExternalCodeBase  # noqa: E402
from cstar.roms.input_dataset import (  # noqa: E402
    ROMSBoundaryForcing,
    ROMSCarbonateSensitivity,
    ROMSCdrForcing,
    ROMSForcingCorrections,
    ROMSInitialConditions,
    ROMSInputDataset,
    ROMSModelGrid,
    ROMSNestingInfo,
    ROMSRiverForcing,
    ROMSSurfaceForcing,
    ROMSTidalForcing,
)
from cstar.roms.simulation import ROMSSimulation  # noqa: E402
from cstar.tests.unit_tests.fake_abc_subclasses import (  # noqa: E402
    FakeROMSInputDataset,
)


@pytest.fixture
def romsexternalcodebase(
    mocksourcedata_remote_repo: type[SourceData],
) -> Generator[ROMSExternalCodeBase, None, None]:
    """Fixture providing a `ROMSExternalCodeBase` instance for testing.

    Patches `SourceData` calls to avoid network and filesystem interaction.
    """
    location = "https://github.com/roms/repo.git"
    identifier = "0.16.0"
    source_data = mocksourcedata_remote_repo(location=location, identifier=identifier)
    patch_source_data = mock.patch(
        "cstar.base.external_codebase.SourceData", return_value=source_data
    )
    with patch_source_data:
        yield ROMSExternalCodeBase(source_repo=location, checkout_target=identifier)


@pytest.fixture
def romsexternalcodebase_staged(
    romsexternalcodebase: ROMSExternalCodeBase,
    stagedrepository: StagedRepoFn,
    roms_path: Path,
) -> Generator[ROMSExternalCodeBase, None, None]:
    """Fixture providing a staged `ROMSExternalCodeBase` instance for testing.

    Sets `working_copy` to a mock StagedRepository instance.
    """
    recb = romsexternalcodebase
    staged_data = stagedrepository(
        path=roms_path, source=recb.source, changed_from_source=False
    )
    recb._working_copy = staged_data  # type: ignore
    yield recb


################################################################################
# Runtime and compile-time code
################################################################################
@pytest.fixture
def roms_runtime_code(additionalcode_local: type[AdditionalCode]) -> AdditionalCode:
    """Provides an example of ROMSSimulation.runtime_code with fake values for testing"""
    rc = additionalcode_local(
        location="/some/local/dir",
        subdir="subdir/",
        files=[
            "file1",
            "namelist.nml",
            "marbl_in",
            "marbl_tracer_output_list",
            "marbl_diagnostic_output_list",
        ],
    )
    return rc


@pytest.fixture
def roms_compile_time_code(
    additionalcode_local: type[AdditionalCode],
) -> AdditionalCode:
    """Provides an example of ROMSSimulation.compile_time_code with fake values for testing"""
    cc = additionalcode_local(
        location="/some/local/dir",
        subdir="subdir/",
        files=["file1.h", "file2.opt"],
    )
    return cc


################################################################################
# ROMSInputDataset
################################################################################
@pytest.fixture
def romsinputdataset_local_netcdf(
    mocksourcedata_local_file: type[SourceData],
) -> Generator[ROMSInputDataset]:
    """Fixture to provide a ROMSInputDataset with a local NetCDF source.

    Yields:
    -------
        FakeROMSInputDataset: A dataset instance pointing to a local NetCDF file.
    """
    fake_location = "some/local/source/path/local_file.nc"
    source_data = mocksourcedata_local_file(location=fake_location)
    patch_source_data = mock.patch(
        "cstar.roms.input_dataset.SourceData", return_value=source_data
    )
    with patch_source_data:
        dataset = FakeROMSInputDataset(
            location=fake_location,
            start_date="2024-10-22 12:34:56",
            end_date="2024-12-31 23:59:59",
        )

        yield dataset


@pytest.fixture
def romsinputdataset_remote_netcdf(
    mocksourcedata_remote_file: type[SourceData],
) -> Generator[ROMSInputDataset]:
    """Fixture to provide a ROMSInputDataset with a local NetCDF source.

    Yields:
    -------
        FakeROMSInputDataset: A dataset instance pointing to a local NetCDF file.
    """
    fake_location = "http://example.com/local_file.nc"
    source_data = mocksourcedata_remote_file(location=fake_location)
    patch_source_data = mock.patch(
        "cstar.roms.input_dataset.SourceData", return_value=source_data
    )
    with patch_source_data:
        dataset = FakeROMSInputDataset(
            location=fake_location,
            start_date="2024-10-22 12:34:56",
            end_date="2024-12-31 23:59:59",
        )

        yield dataset


@pytest.fixture
def romsinputdataset_remote_partitioned_source(
    mocksourcedata_remote_file: SourceDataFn,
    mock_sourcedatacollection: SourceDataCollectionFn,
) -> Generator[ROMSInputDataset]:
    """Fixture to provide a ROMSInputDataset with a remote, partitioned NetCDF source.

    Yields:
    -------
        FakeROMSInputDataset: A dataset instance pointing to remote, partitioned NetCDF data.
    """
    fake_location = "http://example.com//local_file_00.nc"
    fake_np_xi = 5
    fake_np_eta = 2

    nparts = fake_np_xi * fake_np_eta
    source_data = mocksourcedata_remote_file(
        location=fake_location, identifier="unusedhash"
    )
    patch_source_data = mock.patch(
        "cstar.roms.input_dataset.SourceData", return_value=source_data
    )
    parted_locations = [
        fake_location.replace("00", str(i).zfill(2)) for i in range(nparts)
    ]
    unused_identifiers = [f"unusedhash{i}" for i in range(nparts)]
    source_data_collection = mock_sourcedatacollection(
        locations=parted_locations,
        identifiers=unused_identifiers,
        classification=SourceClassification.REMOTE_BINARY_FILE,
    )
    patch_source_data_collection = mock.patch(
        "cstar.roms.input_dataset.SourceDataCollection.from_locations",
        return_value=source_data_collection,
    )

    with patch_source_data, patch_source_data_collection:
        dataset = FakeROMSInputDataset(
            location=fake_location,
            source_np_xi=5,
            source_np_eta=2,
            start_date="2024-10-22 12:34:56",
            end_date="2024-12-31 23:59:59",
        )

        yield dataset


@pytest.fixture
def romsinputdataset_local_yaml(
    mocksourcedata_local_text_file: type[SourceData],
) -> Generator[ROMSInputDataset]:
    """Fixture to provide a ROMSInputDataset with a local YAML source.

    Yields:
    -------
        FakeROMSInputDataset: A dataset instance pointing to a local YAML file.
    """
    fake_location = "some/local/source/path/local_file.yaml"
    source_data = mocksourcedata_local_text_file(location=fake_location)
    patch_source_data = mock.patch(
        "cstar.roms.input_dataset.SourceData", return_value=source_data
    )
    with patch_source_data:
        dataset = FakeROMSInputDataset(
            location=fake_location,
            start_date="2024-10-22 12:34:56",
            end_date="2024-12-31 23:59:59",
        )

        yield dataset


@pytest.fixture
def romsinputdataset_remote_yaml(
    mocksourcedata_remote_text_file: type[SourceData],
) -> Generator[ROMSInputDataset, None, None]:
    """Fixture to provide a ROMSInputDataset with a remote YAML source.

    Yields:
    -------
        FakeROMSInputDataset: A dataset instance pointing to a remote YAML file.
    """
    fake_location = "https://dodgyfakeyamlfiles.ru/all/remote_file.yaml"
    source_data = mocksourcedata_remote_text_file(
        location=fake_location,
    )
    patch_source_data = mock.patch(
        "cstar.roms.input_dataset.SourceData", return_value=source_data
    )
    with patch_source_data:
        dataset = FakeROMSInputDataset(
            location=fake_location,
            start_date="2024-10-22 12:34:56",
            end_date="2024-12-31 23:59:59",
        )

        yield dataset


@pytest.fixture
def roms_model_grid(
    mocksourcedata_remote_file: type[SourceData],
) -> Callable[[str, str, SourceData], ROMSModelGrid]:
    """Provides a ROMSModelGrid instance with fake attrs for testing."""
    default_location = "http://my.files/grid.nc"
    default_hash = "123"
    default_sourcedata = mocksourcedata_remote_file(
        location=default_location,
        identifier=default_hash,
    )

    def _create(
        location: str = default_location,
        file_hash: str = default_hash,
        sourcedata: SourceData = default_sourcedata,
    ):
        patch_source_data = mock.patch(
            "cstar.roms.input_dataset.SourceData", return_value=sourcedata
        )
        with patch_source_data:
            return ROMSModelGrid(
                location=location,
                file_hash=file_hash,
            )

    return _create


@pytest.fixture
def roms_initial_conditions(
    mocksourcedata_remote_file: type[SourceData],
) -> Callable[
    [str, str, SourceData, datetime | None, datetime | None], ROMSInitialConditions
]:
    """Provides a ROMSInitialConditions instance with fake attrs for testing."""
    default_location = "http://my.files/initial.nc"
    default_hash = "234"
    default_start_date = None
    default_end_date = None
    default_sourcedata = mocksourcedata_remote_file(
        location=default_location,
        identifier=default_hash,
    )

    def _create(
        location: str = default_location,
        file_hash: str | None = default_hash,
        sourcedata: SourceData = default_sourcedata,
        start_date: datetime | None = default_start_date,
        end_date: datetime | None = default_end_date,
    ):
        patch_source_data = mock.patch(
            "cstar.roms.input_dataset.SourceData", return_value=sourcedata
        )
        with patch_source_data:
            return ROMSInitialConditions(
                location=location,
                file_hash=file_hash,
                start_date=start_date,
            )

    return _create


@pytest.fixture
def roms_tidal_forcing(
    mocksourcedata_remote_file: type[SourceData],
) -> Callable[
    [str, str, SourceData, datetime | None, datetime | None], ROMSTidalForcing
]:
    """Provides a ROMSTidalForcing instance with fake attrs for testing."""
    default_location = "http://my.files/tidal.nc"
    default_hash = "345"
    default_start_date = None
    default_end_date = None
    default_sourcedata = mocksourcedata_remote_file(
        location=default_location,
        identifier=default_hash,
    )

    def _create(
        location: str = default_location,
        file_hash: str | None = default_hash,
        sourcedata: SourceData = default_sourcedata,
        start_date: datetime | None = default_start_date,
        end_date: datetime | None = default_end_date,
    ):
        patch_source_data = mock.patch(
            "cstar.roms.input_dataset.SourceData", return_value=sourcedata
        )
        with patch_source_data:
            return ROMSTidalForcing(
                location=location,
                file_hash=file_hash,
                start_date=start_date,
                end_date=end_date,
            )

    return _create


@pytest.fixture
def roms_cdr_forcing(
    mocksourcedata_remote_file: type[SourceData],
) -> Callable[[str, str, SourceData, datetime | None, datetime | None], ROMSCdrForcing]:
    """Provides a ROMSCdrForcing instance with fake attrs for testing"""
    default_location = "http://my.files/cdr.nc"
    default_hash = "542"
    default_start_date = None
    default_end_date = None
    default_sourcedata = mocksourcedata_remote_file(
        location=default_location,
        identifier=default_hash,
    )

    def _create(
        location: str = default_location,
        file_hash: str | None = default_hash,
        sourcedata: SourceData = default_sourcedata,
        start_date: datetime | None = default_start_date,
        end_date: datetime | None = default_end_date,
    ):
        patch_source_data = mock.patch(
            "cstar.roms.input_dataset.SourceData", return_value=sourcedata
        )
        with patch_source_data:
            return ROMSCdrForcing(
                location=location,
                file_hash=file_hash,
                start_date=start_date,
                end_date=end_date,
            )

    return _create


@pytest.fixture
def roms_nesting_info(
    mocksourcedata_remote_file: type[SourceData],
) -> Callable[
    [str, str, SourceData, datetime | None, datetime | None], ROMSNestingInfo
]:
    """Provides a ROMSNestingInfo instance with fake attrs for testing"""
    default_location = "http://my.files/nesting.nc"
    default_hash = "543"
    default_start_date = None
    default_end_date = None
    default_sourcedata = mocksourcedata_remote_file(
        location=default_location,
        identifier=default_hash,
    )

    def _create(
        location: str = default_location,
        file_hash: str | None = default_hash,
        sourcedata: SourceData = default_sourcedata,
        start_date: datetime | None = default_start_date,
        end_date: datetime | None = default_end_date,
    ):
        patch_source_data = mock.patch(
            "cstar.roms.input_dataset.SourceData", return_value=sourcedata
        )
        with patch_source_data:
            return ROMSNestingInfo(
                location=location,
                file_hash=file_hash,
                start_date=start_date,
                end_date=end_date,
            )

    return _create


@pytest.fixture
def roms_river_forcing(
    mocksourcedata_remote_file: type[SourceData],
) -> Callable[
    [str, str, SourceData, datetime | None, datetime | None], ROMSRiverForcing
]:
    """Provides a ROMSRiverForcing instance with fake attrs for testing"""
    default_location = "http://my.files/river.nc"
    default_hash = "543"
    default_start_date = None
    default_end_date = None
    default_sourcedata = mocksourcedata_remote_file(
        location=default_location,
        identifier=default_hash,
    )

    def _create(
        location: str = default_location,
        file_hash: str | None = default_hash,
        sourcedata: SourceData = default_sourcedata,
        start_date: datetime | None = default_start_date,
        end_date: datetime | None = default_end_date,
    ):
        patch_source_data = mock.patch(
            "cstar.roms.input_dataset.SourceData", return_value=sourcedata
        )
        with patch_source_data:
            return ROMSRiverForcing(
                location=location,
                file_hash=file_hash,
                start_date=start_date,
                end_date=end_date,
            )

    return _create


@pytest.fixture
def roms_boundary_forcing(
    mocksourcedata_remote_file: type[SourceData],
) -> Callable[
    [str, str, SourceData, datetime | None, datetime | None], ROMSBoundaryForcing
]:
    """Provides a ROMSBoundaryForcing instance with fake attrs for testing"""
    default_location = "http://my.files/boundary.nc"
    default_hash = "456"
    default_start_date = None
    default_end_date = None
    default_sourcedata = mocksourcedata_remote_file(
        location=default_location,
        identifier=default_hash,
    )

    def _create(
        location: str = default_location,
        file_hash: str | None = default_hash,
        sourcedata: SourceData = default_sourcedata,
        start_date: datetime | None = default_start_date,
        end_date: datetime | None = default_end_date,
    ):
        patch_source_data = mock.patch(
            "cstar.roms.input_dataset.SourceData", return_value=sourcedata
        )
        with patch_source_data:
            return ROMSBoundaryForcing(
                location=location,
                file_hash=file_hash,
                start_date=start_date,
                end_date=end_date,
            )

    return _create


@pytest.fixture
def roms_surface_forcing(
    mocksourcedata_remote_file: type[SourceData],
) -> Callable[
    [str, str, SourceData, datetime | None, datetime | None], ROMSSurfaceForcing
]:
    """Provides a ROMSSurfaceForcing instance with fake attrs for testing."""
    default_location = "http://my.files/surface.nc"
    default_hash = "567"
    default_start_date = None
    default_end_date = None
    default_sourcedata = mocksourcedata_remote_file(
        location=default_location,
        identifier=default_hash,
    )

    def _create(
        location: str = default_location,
        file_hash: str | None = default_hash,
        sourcedata: SourceData = default_sourcedata,
        start_date: datetime | None = default_start_date,
        end_date: datetime | None = default_end_date,
    ):
        patch_source_data = mock.patch(
            "cstar.roms.input_dataset.SourceData", return_value=sourcedata
        )
        with patch_source_data:
            return ROMSSurfaceForcing(
                location=location,
                file_hash=file_hash,
                start_date=start_date,
                end_date=end_date,
            )

    return _create


@pytest.fixture
def roms_forcing_corrections(
    mocksourcedata_remote_file: type[SourceData],
) -> Callable[
    [str, str, SourceData, datetime | None, datetime | None], ROMSForcingCorrections
]:
    """Provides a ROMSForcingCorrections instance with fake attrs for testing"""
    default_location = "http://my.files/sw_corr.nc"
    default_hash = "890"
    default_start_date = None
    default_end_date = None
    default_sourcedata = mocksourcedata_remote_file(
        location=default_location,
        identifier=default_hash,
    )

    def _create(
        location: str = default_location,
        file_hash: str | None = default_hash,
        sourcedata: SourceData = default_sourcedata,
        start_date: datetime | None = default_start_date,
        end_date: datetime | None = default_end_date,
    ):
        patch_source_data = mock.patch(
            "cstar.roms.input_dataset.SourceData", return_value=sourcedata
        )
        with patch_source_data:
            return ROMSForcingCorrections(
                location=location,
                file_hash=file_hash,
                start_date=start_date,
                end_date=end_date,
            )

    return _create


@pytest.fixture
def roms_carbonate_sensitivity(
    mocksourcedata_remote_file: type[SourceData],
) -> Callable[
    [str, str, SourceData, datetime | None, datetime | None], ROMSCarbonateSensitivity
]:
    """Provides a ROMSCarbonateSensitivity instance with fake attrs for testing"""
    default_location = "http://my.files/cdrgas.nc"
    default_hash = "321"
    default_start_date = None
    default_end_date = None
    default_sourcedata = mocksourcedata_remote_file(
        location=default_location,
        identifier=default_hash,
    )

    def _create(
        location: str = default_location,
        file_hash: str | None = default_hash,
        sourcedata: SourceData = default_sourcedata,
        start_date: datetime | None = default_start_date,
        end_date: datetime | None = default_end_date,
    ):
        patch_source_data = mock.patch(
            "cstar.roms.input_dataset.SourceData", return_value=sourcedata
        )
        with patch_source_data:
            return ROMSCarbonateSensitivity(
                location=location,
                file_hash=file_hash,
                start_date=start_date,
                end_date=end_date,
            )

    return _create


################################################################################
# ROMSSimulation
################################################################################


@pytest.fixture
def stub_romssimulation(
    marblexternalcodebase: MARBLExternalCodeBase,
    romsexternalcodebase: ROMSExternalCodeBase,
    roms_runtime_code: AdditionalCode,
    roms_compile_time_code: AdditionalCode,
    roms_model_grid: Callable[[], ROMSModelGrid],
    roms_initial_conditions: Callable[[], ROMSInitialConditions],
    roms_tidal_forcing: Callable[[], ROMSTidalForcing],
    roms_river_forcing: Callable[[], ROMSRiverForcing],
    roms_boundary_forcing: Callable[[], ROMSBoundaryForcing],
    roms_surface_forcing: Callable[[], ROMSSurfaceForcing],
    roms_cdr_forcing: Callable[[], ROMSCdrForcing],
    roms_nesting_info: Callable[[], ROMSNestingInfo],
    roms_forcing_corrections: Callable[[], ROMSForcingCorrections],
    roms_carbonate_sensitivity: Callable[[], ROMSCarbonateSensitivity],
    tmp_path: Path,
) -> ROMSSimulation:
    """Fixture providing a `ROMSSimulation` instance for testing.

    This fixture initializes a `ROMSSimulation` with a comprehensive configuration,
    including discretization settings, mock external ROMS and MARBL codebases.
    runtime and compile-time code, and multiple input datasets (grid, initial
    conditions, tidal forcing, boundary forcing, and surface forcing). The
    temporary directory (`tmp_path`) is used as the working directory.

    Yields
    ------
    tuple[ROMSSimulation, Path]
        A tuple containing:
        - `ROMSSimulation` instance with fully configured attributes.
        - The temporary directory where the simulation is stored.
    """
    directory = tmp_path
    sim = ROMSSimulation(
        name="ROMSTest",
        directory=directory,
        discretization=ROMSDiscretization(n_procs_x=2, n_procs_y=3),
        codebase=romsexternalcodebase,
        runtime_code=roms_runtime_code,
        compile_time_code=roms_compile_time_code,
        start_date="2025-01-01",
        end_date="2025-12-31",
        valid_start_date="2024-01-01",
        valid_end_date="2026-01-01",
        marbl_codebase=marblexternalcodebase,
        model_grid=roms_model_grid(),
        initial_conditions=roms_initial_conditions(),
        tidal_forcing=roms_tidal_forcing(),
        river_forcing=roms_river_forcing(),
        boundary_forcing=[
            roms_boundary_forcing(),
        ],
        surface_forcing=[
            roms_surface_forcing(),
        ],
        forcing_corrections=[
            roms_forcing_corrections(),
        ],
        carbonate_sensitivity=[
            roms_carbonate_sensitivity(),
        ],
        cdr_forcing=roms_cdr_forcing(),
        nesting_info={"child": roms_nesting_info()},
    )

    return sim


@pytest.fixture
def stub_romssimulation_dict(stub_romssimulation: ROMSSimulation) -> dict[str, Any]:
    """Fixture returning the dictionary associated with the `stub_romssimulation` fixture.

    Used for independently testing to/from_dict methods.
    """
    sim = stub_romssimulation
    assert sim.cdr_forcing
    assert sim.runtime_code
    assert sim.compile_time_code
    assert sim.initial_conditions
    assert sim.marbl_codebase
    assert sim.model_grid
    assert sim.tidal_forcing
    assert sim.river_forcing
    assert sim.nesting_info
    return_dict: dict[str, Any] = {
        "name": sim.name,
        "valid_start_date": sim.valid_start_date,
        "valid_end_date": sim.valid_end_date,
        "codebase": {
            "source_repo": sim.codebase.source.location,
            "checkout_target": sim.codebase.source.checkout_target,
        },
        "discretization": {
            "n_procs_x": sim.discretization.n_procs_x,
            "n_procs_y": sim.discretization.n_procs_y,
            "n_cores": sim.discretization.n_cores,
        },
        "runtime_code": sim.runtime_code._constructor_args,  # type: ignore
        "compile_time_code": sim.compile_time_code._constructor_args,  # type: ignore
        "marbl_codebase": {
            "source_repo": sim.marbl_codebase.source.location,
            "checkout_target": sim.marbl_codebase.source.checkout_target,
        },
        "model_grid": {
            "location": sim.model_grid.source.location,
            "file_hash": sim.model_grid.source.file_hash,
        },
        "initial_conditions": {
            "location": sim.initial_conditions.source.location,
            "file_hash": sim.initial_conditions.source.file_hash,
        },
        "tidal_forcing": {
            "location": sim.tidal_forcing.source.location,
            "file_hash": sim.tidal_forcing.source.file_hash,
        },
        "river_forcing": {
            "location": sim.river_forcing.source.location,
            "file_hash": sim.river_forcing.source.file_hash,
        },
        "boundary_forcing": [
            {
                "location": sim.boundary_forcing[0].source.location,
                "file_hash": sim.boundary_forcing[0].source.file_hash,
            },
        ],
        "surface_forcing": [
            {
                "location": sim.surface_forcing[0].source.location,
                "file_hash": sim.surface_forcing[0].source.file_hash,
            }
        ],
        "forcing_corrections": [
            {
                "location": sim.forcing_corrections[0].source.location,
                "file_hash": sim.forcing_corrections[0].source.file_hash,
            }
        ],
        "carbonate_sensitivity": [
            {
                "location": sim.carbonate_sensitivity[0].source.location,
                "file_hash": sim.carbonate_sensitivity[0].source.file_hash,
            }
        ],
        "cdr_forcing": {
            "location": sim.cdr_forcing.source.location,
            "file_hash": sim.cdr_forcing.source.file_hash,
        },
        "nesting_info": {
            "child": {
                "location": sim.nesting_info["child"].source.location,
                "file_hash": sim.nesting_info["child"].source.file_hash,
            },
        },
    }
    return return_dict


@pytest.fixture
def stub_romssimulation_dict_no_forcing_lists(
    stub_romssimulation_dict: dict[str, Any],
) -> dict[str, Any]:
    """As stub_romssimulation_dict, but without list values for certain forcing types."""
    sim_dict = stub_romssimulation_dict
    for k in [
        "surface_forcing",
        "boundary_forcing",
        "forcing_corrections",
        "carbonate_sensitivity",
    ]:
        sim_dict[k] = sim_dict[k][0]
    return sim_dict


@pytest.fixture
def patch_romssimulation_init_sourcedata(
    stub_romssimulation: ROMSSimulation,
    mocksourcedata_remote_repo: SourceDataFn,
    mocksourcedata_remote_file: SourceDataFn,
    mock_sourcedatacollection: SourceDataCollectionFn,
) -> Callable[[], AbstractContextManager[None]]:
    """Fixture returning a contextmanager patching all ROMSSimulation.__init__ SourceData calls.

    Used in tests that create a new ROMSSimulation instance.
    """
    sim = stub_romssimulation

    # External codebase SourceData mocks
    mock_externalcodebase_sourcedata = mocksourcedata_remote_repo(
        location=sim.codebase.source.location,
        identifier=sim.codebase.source.identifier,
    )
    assert sim.marbl_codebase
    mock_marbl_externalcodebase_sourcedata = mocksourcedata_remote_repo(
        location=sim.marbl_codebase.source.location,
        identifier=sim.marbl_codebase.source.identifier,
    )
    # Only consumed by simulations with a pio_codebase (matches the
    # `pioexternalcodebase` fixture); harmless surplus otherwise
    mock_pio_externalcodebase_sourcedata = mocksourcedata_remote_repo(
        location="https://parallelio.com/repo.git",
        identifier="v1",
    )

    # ROMS input dataset SourceData mocks
    assert sim.model_grid
    mock_model_grid_sourcedata = mocksourcedata_remote_file(
        location=sim.model_grid.source.location,
        identifier=sim.model_grid.source.identifier,
    )
    assert sim.initial_conditions
    mock_initial_conditions_sourcedata = mocksourcedata_remote_file(
        location=sim.initial_conditions.source.location,
        identifier=sim.initial_conditions.source.identifier,
    )
    assert sim.tidal_forcing
    mock_tidal_forcing_sourcedata = mocksourcedata_remote_file(
        location=sim.tidal_forcing.source.location,
        identifier=sim.tidal_forcing.source.identifier,
    )
    assert sim.river_forcing
    mock_river_forcing_sourcedata = mocksourcedata_remote_file(
        location=sim.river_forcing.source.location,
        identifier=sim.river_forcing.source.identifier,
    )
    mock_boundary_forcing_sourcedata = mocksourcedata_remote_file(
        location=sim.boundary_forcing[0].source.location,
        identifier=sim.boundary_forcing[0].source.identifier,
    )
    mock_surface_forcing_sourcedata = mocksourcedata_remote_file(
        location=sim.surface_forcing[0].source.location,
        identifier=sim.surface_forcing[0].source.identifier,
    )
    mock_forcing_corrections_sourcedata = mocksourcedata_remote_file(
        location=sim.forcing_corrections[0].source.location,
        identifier=sim.forcing_corrections[0].source.identifier,
    )
    mock_carbonate_sensitivity_sourcedata = mocksourcedata_remote_file(
        location=sim.carbonate_sensitivity[0].source.location,
        identifier=sim.carbonate_sensitivity[0].source.identifier,
    )

    assert sim.cdr_forcing
    mock_cdr_forcing_sourcedata = mocksourcedata_remote_file(
        location=sim.cdr_forcing.source.location,
        identifier=sim.cdr_forcing.source.identifier,
    )

    assert sim.nesting_info
    mock_nesting_info_sourcedata = mocksourcedata_remote_file(
        location=sim.nesting_info["child"].source.location,
        identifier=sim.nesting_info["child"].source.identifier,
    )

    # AdditionalCode SourceData mocks
    mock_runtime_code_sourcedata = mock_sourcedatacollection(
        locations=sim.runtime_code.source.locations,
        identifiers=["fake_hash" for _ in sim.runtime_code.source],
        classification=SourceClassification.LOCAL_TEXT_FILE,
    )
    mock_runtime_code_classify_side_effect = [
        SourceClassification.LOCAL_DIRECTORY,
    ]

    assert sim.compile_time_code
    mock_compile_time_code_sourcedata = mock_sourcedatacollection(
        locations=sim.compile_time_code.source.locations,
        identifiers=["fake_hash" for _ in sim.compile_time_code.source],
        classification=SourceClassification.LOCAL_TEXT_FILE,
    )
    mock_compile_time_code_classify_side_effect = [
        SourceClassification.LOCAL_DIRECTORY,
    ]

    @contextmanager
    def _context(from_worker: bool = False):
        """
        Context manager to mock out IO classification checks and reads when setting up a ROMSSimulation.

        Parameters
        ----------
        from_worker: kept for callers; a local blueprint file is read directly, so no
            extra classification is queued for it

        """
        # a local blueprint file is read directly (`load_blueprint`), not through a
        # SourceData retriever, so the worker needs no extra classification
        del from_worker
        inspector_classify_side_effect = [
            *mock_runtime_code_classify_side_effect,
            *mock_compile_time_code_classify_side_effect,
        ]
        with (
            mock.patch(
                "cstar.base.external_codebase.SourceData",
                side_effect=[
                    mock_externalcodebase_sourcedata,
                    mock_marbl_externalcodebase_sourcedata,
                    mock_pio_externalcodebase_sourcedata,
                ],
            ),
            mock.patch(
                "cstar.roms.simulation.ROMSExternalCodeBase.is_configured",
                new_callable=mock.PropertyMock,
                return_value=False,
            ),
            mock.patch(
                "cstar.roms.input_dataset.SourceData",
                side_effect=[
                    mock_model_grid_sourcedata,
                    mock_initial_conditions_sourcedata,
                    mock_tidal_forcing_sourcedata,
                    mock_river_forcing_sourcedata,
                    mock_cdr_forcing_sourcedata,
                    mock_nesting_info_sourcedata,
                    mock_boundary_forcing_sourcedata,
                    mock_surface_forcing_sourcedata,
                    mock_forcing_corrections_sourcedata,
                    mock_carbonate_sensitivity_sourcedata,
                ],
            ),
            mock.patch(
                "cstar.base.additional_code.SourceDataCollection.from_locations",
                side_effect=[
                    mock_runtime_code_sourcedata,
                    mock_compile_time_code_sourcedata,
                ],
            ),
            mock.patch(
                "cstar.io.source_data._SourceInspector.classify",
                side_effect=inspector_classify_side_effect,
            ),
        ):
            yield

    return _context


@pytest.fixture(scope="session", autouse=True)
def mock_placeholder_delay() -> Generator[None, None, None]:
    """Ensure delay for simulating processes during unit tests is tiny."""
    with mock.patch(
        "cstar.orchestration.adapter.random.random",
        return_value=0.01,
    ):
        yield


@pytest.fixture
def templates_dir() -> Path:
    """Return the path to the templates directory contained in the package
    "additional files."

    Returns
    -------
    Path
    """
    return additional_files_dir() / "templates"


TEMPLATE_BLUEPRINT_PLACEHOLDER: str = (
    "~/code/cstar/cstar/additional_files/templates/blueprint.yaml"
)
"""The blueprint path written into the template workplans."""
TEMPLATE_WORKING_DIR_DEFAULT: str = "working_dir: ."
"""The working directory line in the template blueprint."""


@pytest.fixture
def create_host_workplan(templates_dir: Path) -> Callable[[str, Path, Path, str], Path]:
    """Return a function that hosts a copy of the template blueprint in a template workplan.

    The function takes the template workplan name (`fanout`, `linear`, `parallel` or
    `single_step`), the path whose name the blueprint copy takes, a working directory
    and a run id. It writes the blueprint (with its `working_dir` set to the working
    directory) and a copy of the workplan (pointing at that blueprint) under
    `<working_dir>/<run_id>`, and returns the path of the workplan.
    """

    def _create(template: str, bp_path: Path, working_dir: Path, run_id: str) -> Path:
        run_dir = working_dir / run_id
        bp_target_path = run_dir / bp_path.name

        bp_content = (templates_dir / "bp" / "blueprint.yaml").read_text()
        bp_content = bp_content.replace(
            TEMPLATE_WORKING_DIR_DEFAULT, f"working_dir: {working_dir}"
        )
        bp_target_path.parent.mkdir(parents=True, exist_ok=True)
        bp_target_path.write_text(bp_content)

        wp_content = (templates_dir / "wp" / f"{template}.yaml").read_text()
        wp_content = wp_content.replace(
            TEMPLATE_BLUEPRINT_PLACEHOLDER, bp_target_path.as_posix()
        )
        wp_path = run_dir / f"{template}-host.yaml"
        wp_path.write_text(wp_content)

        return wp_path

    return _create


@pytest.fixture
def wp_templates_dir(templates_dir: Path) -> Path:
    """Return the path to the `Workplan` templates directory contained in the package
    "additional files."

    Parameters
    ----------
    templates_dir : Path
        Fixture returning the path to the templates root directory.

    Returns
    -------
    Path
    """
    return templates_dir / "wp"


@pytest.fixture
def bp_templates_dir(templates_dir: Path) -> Path:
    """Return the path to the `Blueprint` templates directory contained in the package
    "additional files."

    Parameters
    ----------
    templates_dir : Path
        Fixture returning the path to the templates root directory.

    Returns
    -------
    Path
    """
    return templates_dir / "bp"


@pytest.fixture
def mock_run_id() -> Generator[str]:
    """Configure the CSTAR_RUNID environment variable."""
    run_id = str(uuid.uuid4())
    with mock.patch.dict(os.environ, {ENV_CSTAR_RUNID: run_id}):
        yield run_id


@pytest.fixture
def flock_unsupported() -> Generator[mock.Mock]:
    """Make every `flock` refuse as the Perlmutter compute nodes' DVS mounts do.

    The kernel answers with errno 524 (ENOTSUPP), which Python's `errno` module
    does not name. The patch replaces `fcntl.flock` itself, so it reaches every
    caller, including a test's own probe of a lock: do not hold a real lock under
    it, and join any thread before the test ends.
    """
    with mock.patch(
        "cstar.execution.file_system.fcntl.flock",
        side_effect=OSError(524, "Unknown error 524"),
    ) as flock:
        yield flock


@pytest.fixture
def mocked_simulation_outputs(
    tmp_path: Path,
    mock_run_id: str,
    bp_templates_dir: Path,
) -> tuple[Path, Path, Path]:
    """This fixture creates a directory structure mocking a completed simulation.

    It includes directoriess matching the expected convention for:
    - work
    - logs
    - output
    - temp_output
    - etc.

    > See RomsFileSystemManager for the more information.

    It includes mocked files for:
    - a blueprint (yaml) file
    - reset files matching glob pattern `*_rst*.nc`

    Returns
    -------
    tuple[Path, Path, Path]
        The tuple contains:
        - mock user data directory (e.g. a fake "source" where user information can originate)
        - step working directory
        - blueprint path (path to a blueprint in user data directory)
    """
    info_msg = f"This file was created by the {__name__} fixture\n"

    container_dir = tmp_path / mock_run_id
    user_data_dir = container_dir / "userdata"
    user_data_dir.mkdir(parents=True, exist_ok=True)

    tpl_path = bp_templates_dir / "blueprint.yaml"
    tpl_content = tpl_path.read_text().replace(
        "working_dir: .", f"working_dir: {tmp_path}"
    )

    bp_path = user_data_dir / "blueprint.yaml"
    bp_path.write_text(tpl_content)

    step_dir = container_dir / "step"
    fsm = RomsFileSystemManager(step_dir)
    fsm.prepare()

    log_path = fsm.logs_dir / "cstar.out"
    log_path.write_text(info_msg)
    log_path.write_text("Simulation completed successfully\n")

    output_dir = fsm.output_dir

    # Restart timestamps must fall within the continue-from blueprint's
    # simulation window; `find` continues from the most recent one
    # (00:20:00 here).
    reset_files = [
        output_dir / "output_rst.20120101000000.000.nc",
        output_dir / "output_rst.20120101001000.001.nc",
        output_dir / "output_rst.20120101002000.002.nc",
    ]
    for file in reset_files:
        file.write_text(info_msg)

    return user_data_dir, step_dir, bp_path


@pytest.fixture
def create_mocked_simulation_outputs(
    tmp_path: Path,
    bp_templates_dir: Path,
    mock_run_id: str,
) -> Callable[[Path, Path, str], Awaitable[None]]:
    """This fixture creates a directory structure mocking a completed simulation.

    It includes directoriess matching the expected convention for:
    - work
    - logs
    - output
    - temp_output
    - etc.

    > See RomsFileSystemManager for the more information.

    It includes mocked files for:
    - a blueprint (yaml) file
    - reset files matching glob pattern `*_rst*.nc`

    Returns
    -------
    Callable[[Path, Path, str], Awaitable[None]]
        Function that takes [original wp path, transformed wp path, run_id] and
        creates the necessary on-disk side-effects for a mocked run.
    """

    async def _inner(wp_path: Path, trx_wp_path: Path, run_id: str) -> None:
        info_msg = f"This file was created by the {__name__} fixture\n"

        container_dir = tmp_path / run_id
        user_data_dir = container_dir / "userdata"
        user_data_dir.mkdir(parents=True, exist_ok=True)

        wp = deserialize(trx_wp_path, LiveWorkplan)

        # simulate a run occurring: the run directory holds the transformed workplan
        shutil.copy(trx_wp_path, container_dir / f"{wp_path.stem}_transformed.yaml")
        write_identity(container_dir, run_id, workplan=wp_path)
        repo = TrackingRepository()
        await repo.put_workplan_run(
            WorkplanRun(
                output_path=container_dir,
                run_id=run_id,
            )
        )

        for step in cast("list[LiveStep]", wp.steps):
            roms_fsm = RomsFileSystemManager(step.fsm.root_dir)
            roms_fsm.prepare()
            step.script_path.write_text("#!/bin/bash\necho 'fake script'")

            log_path = step.fsm.logs_dir / "cstar.out"
            log_path.write_text(info_msg)
            log_path.write_text("Simulation completed successfully\n")

            output_dir = step.fsm.output_dir

            # A non-PIO run leaves partitioned restart files for every restart
            # timestamp it wrote, each as a full set of partition files, in
            # `temp_output` prior to joining. Mock two timestamps so the
            # "continue from the latest restart" logic is actually exercised
            # (20120201... is the most recent).
            for timestamp in ("20120101000000", "20120201000000"):
                for segment in ("000", "001", "002"):
                    (
                        roms_fsm.temp_output_dir
                        / f"output_rst.{timestamp}.{segment}.nc"
                    ).write_text(info_msg)

            # The joined (or ParallelIO-written) restart files, with no
            # partition segment, live in `output`; mock the same two
            # timestamps.
            for timestamp in ("20120101000000", "20120201000000"):
                (output_dir / f"output_rst.{timestamp}.nc").write_text(info_msg)

    return _inner


@pytest.fixture
def preprocessable_roms_step(
    mocked_simulation_outputs: tuple[Path, Path, Path],
) -> Step:
    """Create a valid step with an underlying UclaRomsBlueprint.

    Parameters
    ----------
    mocked_simulation_outputs: tuple[Path, Path, Path]
        Paths to directories created to mock output of a ROMS simulation.
    """
    *_, step_dir, bp_path = mocked_simulation_outputs
    output_dir = step_dir / "output"

    return Step(
        name="test step",
        application="roms_marbl",
        blueprint=bp_path,
        directives={
            "continue-from": {
                "path": output_dir.as_posix(),
            },
        },
    )


@pytest.fixture
def preprocessable_roms_livestep(
    preprocessable_roms_step: Step,
    mocked_simulation_outputs: tuple[Path, Path, Path],
) -> LiveStep:
    """Create a valid step with an underlying UclaRomsBlueprint.

    Parameters
    ----------
    mocked_simulation_outputs: tuple[Path, Path, Path]
        Paths to directories created to mock output of a ROMS simulation.

    Returns
    -------
    LiveStep
    """
    *_, step_dir, _ = mocked_simulation_outputs
    return LiveStep.from_step(
        preprocessable_roms_step,
        update={"working_dir": step_dir},
    )


@pytest.fixture
def preprocessable_workplan_path(
    tmp_path: Path,
    mocked_simulation_outputs: tuple[Path, Path, Path],
    wp_templates_dir: Path,
) -> Path:
    """Modify a basic workplan template to include directives in the last step.

    Parameters
    ----------
    tmp_path : Path
        Used to write some temporary workplans to disk
    mocked_simulation_outputs : Path
        Used to identify a directory containing mocked restart files
    wp_templates_dir : Path
        Used to load a workplan template that can be modified to include directives
    """
    wp_template = wp_templates_dir / "workplan.yaml"
    _, continue_from_dir, _ = mocked_simulation_outputs

    wp = deserialize(wp_template, Workplan)
    wp.steps[-1].directives["continue-from"] = {"path": str(continue_from_dir)}

    write_to = tmp_path / "wp_with_directives.yaml"
    nbytes = serialize(write_to, wp)
    assert nbytes, "Serialization of test workplan with directives failed"

    return write_to


@pytest.fixture(autouse=True)
def mock_xdg_dirs(tmp_path: Path) -> Generator[dict[str, Path]]:
    """Configure the XDG_* environment variables to write to temporary files."""
    xdg_dir = "xdg"

    xdg_vars = {
        ENV_CSTAR_CACHE_HOME: tmp_path / xdg_dir / "cache",
        ENV_CSTAR_CONFIG_HOME: tmp_path / xdg_dir / "config",
        ENV_CSTAR_DATA_HOME: tmp_path / xdg_dir / "data",
        ENV_CSTAR_STATE_HOME: tmp_path / xdg_dir / "state",
    }

    for p in xdg_vars.values():
        p.mkdir(parents=True, exist_ok=True)

    variables = {k: p.expanduser().resolve().as_posix() for k, p in xdg_vars.items()}

    with mock.patch.dict(os.environ, variables):
        yield xdg_vars


@pytest.fixture(autouse=True)
def isolate_user_config(
    mock_xdg_dirs: dict[str, Path], monkeypatch: pytest.MonkeyPatch
) -> Generator[Path]:
    """Point the configuration-file loader at the temporary config home and forget
    what an earlier test loaded.

    The loader resolves the file from the environment, which a test that patches
    the environment with ``clear=True`` would turn back into the developer's real
    ``~/.config/cstar/config.env``; pinning the path keeps every test on its own
    file. Tests write the returned path to exercise the loader.
    """
    path = mock_xdg_dirs[ENV_CSTAR_CONFIG_HOME] / USER_CONFIG_FILENAME
    monkeypatch.setattr("cstar.base.env.user_config_path", lambda: path)
    # the loader exports it after reporting skipped lines; restore it afterwards
    monkeypatch.delenv(ENV_CSTAR_CONFIG_REPORTED, raising=False)
    load_user_config.cache_clear()
    yield path
    load_user_config.cache_clear()


@pytest.fixture(autouse=True)
def isolate_agent_home(
    tmp_path_factory: pytest.TempPathFactory, monkeypatch: pytest.MonkeyPatch
) -> Path:
    """Point the agent-skill code at an empty home directory of its own.

    `cstar init` installs skills when an agent's home folder exists, which on a
    developer's machine it does; without this, a test would link skills into the
    real ``~/.claude/skills``. Tests create ``.claude`` and the like under the
    returned path to stand for an agent.
    """
    home = tmp_path_factory.mktemp("agent-home")
    monkeypatch.setattr("cstar.base.skills.home_dir", lambda: home)
    return home


_SESSION_CATALOG = pytest.StashKey[tuple[str | None, str]]()
"""The `CSTAR_CATALOG` value the session started with, and the empty catalog
`pytest_configure` put in its place."""


def pytest_configure(config: pytest.Config) -> None:
    """Point `CSTAR_CATALOG` at an empty catalog before any unit test module loads.

    Test modules that import ``default_catalog`` at module level, and module-scoped
    fixtures that build a wizard, read the catalog before any function-scoped
    fixture runs. Without this they would read the developer's real
    ``~/cstar/catalog`` (or the catalog their shell names), which may hold a layout
    C-Star refuses. `isolate_catalog` then gives each test an empty catalog of its
    own.
    """
    root = tempfile.mkdtemp(prefix="cstar-unit-catalog-")
    config.stash[_SESSION_CATALOG] = (os.environ.get(ENV_CSTAR_CATALOG), root)
    os.environ[ENV_CSTAR_CATALOG] = root
    domain_catalog._default_catalog = None


def pytest_unconfigure(config: pytest.Config) -> None:
    """Restore the session's `CSTAR_CATALOG` and remove the empty catalog."""
    if _SESSION_CATALOG not in config.stash:
        return
    prior, root = config.stash[_SESSION_CATALOG]
    del config.stash[_SESSION_CATALOG]
    if prior is None:
        os.environ.pop(ENV_CSTAR_CATALOG, None)
    else:
        os.environ[ENV_CSTAR_CATALOG] = prior
    domain_catalog._default_catalog = None
    shutil.rmtree(root, ignore_errors=True)


@pytest.fixture(autouse=True)
def isolate_catalog(
    tmp_path_factory: pytest.TempPathFactory, monkeypatch: pytest.MonkeyPatch
) -> Generator[Path]:
    """Point `CSTAR_CATALOG` at an empty catalog of the unit test's own, and forget
    the default catalog before and after the test.

    The default catalog stack is a process-wide singleton built on first use, so
    one test's catalog would otherwise decide what the next one reads. A test that
    sets `CSTAR_CATALOG` itself overrides this one; a test that unsets it falls
    back to ``~/cstar/catalog`` and must set ``HOME`` too.
    """
    root = tmp_path_factory.mktemp("catalog")
    monkeypatch.setenv(ENV_CSTAR_CATALOG, str(root))
    domain_catalog._default_catalog = None
    yield root
    domain_catalog._default_catalog = None


@pytest.fixture(autouse=True)
def mock_local_delay(monkeypatch: pytest.MonkeyPatch) -> float:
    """Set a tiny delay between status queries made by the local launcher during unit tests.

    NOTE: Allowing a "normal" delay may result in unit tests taking an excessive amount of time.
    """
    delay = 0.1
    monkeypatch.setattr(
        "cstar.orchestration.launch.local.PROXY_POLL_DELAY", delay, raising=True
    )
    return delay


@pytest.fixture(autouse=True)
def restore_signal_handlers() -> Generator[None, None, None]:
    """Restore SIGINT/SIGTERM handlers replaced during a test.

    Constructing a `Service` installs `Service._handle_signal` — which swallows
    the signal without exiting — on the *current* process. A test that leaks
    that handler leaves the pytest process unkillable by SIGINT/SIGTERM (CI
    cancellation then needs SIGKILL and produces no traceback).
    """
    prior = {
        sig_num: signal.getsignal(sig_num)
        for sig_num in (signal.SIGINT, signal.SIGTERM)
    }

    yield

    for sig_num, prior_handler in prior.items():
        if signal.getsignal(sig_num) != prior_handler:
            signal.signal(sig_num, prior_handler)


@pytest.fixture
def pbs_fixtures_dir(tests_path: Path) -> Path:
    """Return the directory of PBS command output the PBS tests read.

    The files are output captured on NCAR's Derecho and anonymized; the README
    there says which are not verbatim.

    Parameters
    ----------
    tests_path : Path
        Fixture returning the path to the C-Star tests directory.

    Returns
    -------
    Path
    """
    return tests_path / "unit_tests" / "execution" / "fixtures" / "pbs"


@pytest.fixture
def pbs_jobs_index(pbs_fixtures_dir: Path) -> dict[str, Any]:
    """Return the index of the PBS fixtures: which file holds which job, by id.

    Parameters
    ----------
    pbs_fixtures_dir : Path
        Fixture returning the PBS fixture directory.

    Returns
    -------
    dict[str, Any]
    """
    return json.loads((pbs_fixtures_dir / "jobs.json").read_text())
