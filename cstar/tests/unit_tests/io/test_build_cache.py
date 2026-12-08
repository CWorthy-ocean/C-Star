import fcntl
import logging
import os
import time
from collections.abc import Callable, Generator, Iterator
from contextlib import contextmanager
from pathlib import Path
from unittest import mock

import pytest

from cstar.execution.file_system import LockTimeoutError, LockUnsupportedError
from cstar.io import build_cache
from cstar.io.build_cache import (
    BUILDS_DIR_NAME,
    STAGING_PREFIX,
    STALE_STAGING_AGE,
    UNSHARED_INFIX,
    builds_root,
    entry_lock_path,
    entry_locked,
    new_staging_dir,
    publish_build,
)

APP = "app"
DIGEST = "abc123"


@pytest.fixture
def cache_home(tmp_path: Path) -> Generator[Path, None, None]:
    """Point the cache home at an empty temporary directory."""
    cache_dir = tmp_path / "cache-home"
    with mock.patch(
        "cstar.execution.file_system.DirectoryManager.cache_home",
        return_value=cache_dir,
    ):
        yield cache_dir


class Builder:
    """A build callback that counts its calls and marks the directory it built."""

    def __init__(self, staging: Path, fail: bool = False) -> None:
        self.staging = staging
        self.fail = fail
        self.calls = 0

    def __call__(self) -> None:
        self.calls += 1
        if self.fail:
            raise RuntimeError("build failed")
        (self.staging / "marker").write_text(str(self.calls))


def _publish(
    refusal: Callable[[Path], str | None] = lambda _: None,
    *,
    rebuild: bool = False,
    fail: bool = False,
) -> tuple[Path, Path, Builder]:
    staging = new_staging_dir(APP)
    builder = Builder(staging, fail=fail)
    entry = publish_build(
        staging, DIGEST, build=builder, refusal=refusal, rebuild=rebuild
    )
    return entry, staging, builder


@contextmanager
def _lock_held(entry: Path) -> Iterator[None]:
    entry.parent.mkdir(parents=True, exist_ok=True)
    with (
        entry_lock_path(entry).open("a") as holder,
        mock.patch("cstar.execution.file_system.LOCK_POLL_INTERVAL", 0.05),
        mock.patch("cstar.execution.file_system.LOCK_LOG_DELAY", 0.0),
        mock.patch("cstar.io.build_cache.CACHE_LOCK_TIMEOUT", 0.2),
    ):
        fcntl.flock(holder, fcntl.LOCK_EX)
        yield


def test_layout(cache_home: Path) -> None:
    """Staging directories sit in the application's builds directory."""
    root = builds_root(APP)
    assert root == cache_home / BUILDS_DIR_NAME / APP
    first, second = new_staging_dir(APP), new_staging_dir(APP)
    assert first != second
    for staging in (first, second):
        assert staging.is_dir()
        assert staging.parent == root
        assert staging.name.startswith(STAGING_PREFIX)


def test_entry_lock_path(tmp_path: Path) -> None:
    """The lock file sits beside the entry."""
    assert entry_lock_path(tmp_path / "d") == tmp_path / "d.lock"


def test_publish_builds_once_then_reuses(cache_home: Path) -> None:
    """A second publish of the same digest reuses the entry without building."""
    entry, staging, builder = _publish()
    assert entry == builds_root(APP) / DIGEST
    assert (entry / "marker").read_text() == "1"
    assert builder.calls == 1
    assert not staging.exists()

    again, staging2, builder2 = _publish()
    assert again == entry
    assert builder2.calls == 0
    assert not staging2.exists()
    assert (entry / "marker").read_text() == "1"


def test_refusal_rebuilds(cache_home: Path) -> None:
    """A refused entry is replaced by a new build."""
    entry, _, _ = _publish()
    asked: list[Path] = []

    def refuse(path: Path) -> str:
        asked.append(path)
        return "it is stale"

    again, staging, builder = _publish(refuse)
    assert asked == [entry]
    assert again == entry
    assert builder.calls == 1
    assert not staging.exists()
    assert (entry / "marker").read_text() == "1"


def test_rebuild_skips_refusal(cache_home: Path) -> None:
    """With `rebuild`, an existing entry is replaced without asking `refusal`."""
    _publish()
    refusal = mock.Mock(return_value=None)
    _, _, builder = _publish(refusal, rebuild=True)
    assert builder.calls == 1
    refusal.assert_not_called()


def test_failed_build_leaves_no_entry(cache_home: Path) -> None:
    """A build error propagates and no entry appears."""
    staging = new_staging_dir(APP)
    with pytest.raises(RuntimeError, match="build failed"):
        publish_build(
            staging,
            DIGEST,
            build=Builder(staging, fail=True),
            refusal=lambda _: None,
            rebuild=False,
        )
    assert not (builds_root(APP) / DIGEST).exists()
    assert staging.exists()


def test_failed_rebuild_keeps_old_entry(cache_home: Path) -> None:
    """An existing entry survives a failed rebuild."""
    entry, _, _ = _publish()
    with pytest.raises(RuntimeError):
        _publish(rebuild=True, fail=True)
    assert (entry / "marker").read_text() == "1"


def test_stale_sweep(cache_home: Path) -> None:
    """Only old staging directories of other builds are swept."""
    root = builds_root(APP)
    old, young = root / f"{STAGING_PREFIX}old", root / f"{STAGING_PREFIX}young"
    other = root / "deadbeef"
    for path in (old, young, other):
        path.mkdir(parents=True)
    past = time.time() - STALE_STAGING_AGE - 60
    os.utime(old, (past, past))
    os.utime(other, (past, past))

    entry, staging, _ = _publish()
    assert entry.is_dir()
    assert not old.exists()
    assert young.is_dir()
    assert other.is_dir()


def test_sweep_keeps_current_staging(cache_home: Path) -> None:
    """The caller's own staging directory is never swept, however old."""
    staging = new_staging_dir(APP)
    past = time.time() - STALE_STAGING_AGE - 60
    os.utime(staging, (past, past))
    builder = Builder(staging)
    entry = publish_build(
        staging, DIGEST, build=builder, refusal=lambda _: None, rebuild=False
    )
    assert (entry / "marker").exists()


def test_sweep_failure_warns(
    cache_home: Path, caplog: pytest.LogCaptureFixture
) -> None:
    """A staging directory that cannot be removed is reported, not raised."""
    old = builds_root(APP) / f"{STAGING_PREFIX}old"
    old.mkdir(parents=True)
    past = time.time() - STALE_STAGING_AGE - 60
    os.utime(old, (past, past))
    real_rmtree = build_cache.shutil.rmtree

    def rmtree(path: Path, *args: object, **kwargs: object) -> None:
        if Path(path) == old:
            raise OSError("busy")
        real_rmtree(path)

    with (
        caplog.at_level(logging.WARNING),
        mock.patch("cstar.io.build_cache.shutil.rmtree", side_effect=rmtree),
    ):
        entry, _, _ = _publish()
    assert entry.is_dir()
    assert old.exists()
    assert str(old) in caplog.text


def test_lock_timeout_builds_unshared(
    cache_home: Path, caplog: pytest.LogCaptureFixture
) -> None:
    """A held lock sends the build outside the shared cache."""
    entry = builds_root(APP) / DIGEST
    with _lock_held(entry), caplog.at_level(logging.WARNING):
        result, staging, builder = _publish()
    assert builder.calls == 1
    assert result.name.startswith(f"{DIGEST}{UNSHARED_INFIX}")
    assert not result.name.startswith(STAGING_PREFIX)
    assert (result / "marker").exists()
    assert not staging.exists()
    assert not entry.exists()
    assert str(entry) in caplog.text
    assert str(result) in caplog.text


def test_unsupported_locking_publishes(
    cache_home: Path, caplog: pytest.LogCaptureFixture
) -> None:
    """Where locking is unsupported, the build is published with a warning."""

    @contextmanager
    def unsupported(*args: object, **kwargs: object) -> Iterator[None]:
        raise LockUnsupportedError(95, "not supported")
        yield

    with (
        mock.patch("cstar.io.build_cache.locked", unsupported),
        caplog.at_level(logging.WARNING),
    ):
        entry, staging, builder = _publish()
    assert entry == builds_root(APP) / DIGEST
    assert (entry / "marker").exists()
    assert builder.calls == 1
    assert not staging.exists()
    assert "File locking is not supported" in caplog.text
    assert str(entry_lock_path(entry)) in caplog.text


def test_rename_race_without_lock_reuses_winner(cache_home: Path) -> None:
    """If another builder published first, its usable entry is returned."""

    @contextmanager
    def unsupported(*args: object, **kwargs: object) -> Iterator[None]:
        raise LockUnsupportedError(95, "not supported")
        yield

    staging = new_staging_dir(APP)
    entry = staging.parent / DIGEST

    def build() -> None:
        (staging / "marker").write_text("mine")
        entry.mkdir()
        (entry / "marker").write_text("winner")
        # make the rename fail as it would against a non-empty published entry
        (entry / "keep").write_text("x")

    with (
        mock.patch("cstar.io.build_cache.locked", unsupported),
        mock.patch("cstar.io.build_cache.shutil.rmtree"),
    ):
        # rmtree is mocked so the entry survives step d and the rename fails
        result = publish_build(
            staging, DIGEST, build=build, refusal=lambda _: None, rebuild=False
        )
    assert result == entry
    assert (entry / "marker").read_text() == "winner"


def test_entry_locked_holds_lock(cache_home: Path) -> None:
    """Inside the block, the lock is held against other holders."""
    entry = builds_root(APP) / DIGEST
    with entry_locked(entry):
        with (
            mock.patch("cstar.execution.file_system.LOCK_POLL_INTERVAL", 0.05),
            mock.patch("cstar.io.build_cache.CACHE_LOCK_TIMEOUT", 0.2),
            pytest.raises(LockTimeoutError),
            entry_locked(entry),
        ):
            pass
    with entry_locked(entry):
        pass


def test_entry_locked_body_errors_propagate(cache_home: Path) -> None:
    """An error from the body is not mistaken for a lock failure."""
    entry = builds_root(APP) / DIGEST
    with pytest.raises(LockTimeoutError, match="from the body"):
        with entry_locked(entry):
            raise LockTimeoutError("from the body")
    with pytest.raises(ValueError, match="boom"):
        with entry_locked(entry):
            raise ValueError("boom")


def test_entry_locked_acquisition_timeout(cache_home: Path) -> None:
    """A lock held elsewhere raises `LockTimeoutError` at entry."""
    entry = builds_root(APP) / DIGEST
    with _lock_held(entry), pytest.raises(LockTimeoutError):
        with entry_locked(entry):
            pytest.fail("the lock should not have been acquired")


def test_entry_locked_unsupported_warns(
    cache_home: Path, caplog: pytest.LogCaptureFixture
) -> None:
    """Unsupported locking yields without the lock and warns."""

    @contextmanager
    def unsupported(*args: object, **kwargs: object) -> Iterator[None]:
        raise LockUnsupportedError(95, "not supported")
        yield

    entry = builds_root(APP) / DIGEST
    ran = False
    with (
        mock.patch("cstar.io.build_cache.locked", unsupported),
        caplog.at_level(logging.WARNING),
    ):
        with entry_locked(entry):
            ran = True
    assert ran
    assert "File locking is not supported" in caplog.text
