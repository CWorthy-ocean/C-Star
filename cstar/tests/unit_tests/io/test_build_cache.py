import fcntl
import logging
import os
import time
from collections.abc import Callable, Generator, Iterator
from contextlib import contextmanager
from pathlib import Path
from typing import IO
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
    published = publish_build(
        staging, DIGEST, build=builder, refusal=refusal, rebuild=rebuild
    )
    return published.entry, staging, builder


@contextmanager
def _lock_held(entry: Path) -> Iterator[IO[str]]:
    entry.parent.mkdir(parents=True, exist_ok=True)
    with (
        entry_lock_path(entry).open("a") as holder,
        mock.patch("cstar.execution.file_system.LOCK_POLL_INTERVAL", 0.05),
        mock.patch("cstar.execution.file_system.LOCK_LOG_DELAY", 0.0),
        mock.patch("cstar.io.build_cache.CACHE_LOCK_TIMEOUT", 0.2),
    ):
        fcntl.flock(holder, fcntl.LOCK_EX)
        yield holder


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


def test_published_says_whether_it_built(cache_home: Path) -> None:
    """`built` is `True` for a new entry and `False` for a reused one."""
    staging = new_staging_dir(APP)
    first = publish_build(
        staging,
        DIGEST,
        build=Builder(staging),
        refusal=lambda _: None,
        rebuild=False,
    )
    assert first.built
    assert first.entry == builds_root(APP) / DIGEST

    staging = new_staging_dir(APP)
    again = publish_build(
        staging,
        DIGEST,
        build=Builder(staging),
        refusal=lambda _: None,
        rebuild=False,
    )
    assert not again.built
    assert again.entry == first.entry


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
    ).entry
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
    with _lock_held(entry) as holder, caplog.at_level(logging.WARNING):
        holder.write(
            '{"host":"c-17","pid":41233,"since":"2026-12-08T19:02:13Z",'
            '"command":"cstar blueprint run","job":"98765"}\n'
        )
        holder.flush()
        result, staging, builder = _publish()
    assert "PID 41233 on c-17 (job 98765)" in caplog.text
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


def _failing_rename(
    source: Path, before: Callable[[], None] = lambda: None
) -> Callable[..., Path]:
    """Return a `Path.rename` that fails for `source` alone, after running `before`."""
    real_rename = Path.rename

    def rename(self: Path, target: Path) -> Path:
        if self == source:
            before()
            raise OSError(39, "Directory not empty")
        return real_rename(self, target)

    return rename


def test_rename_race_without_lock_reuses_winner(cache_home: Path) -> None:
    """If another builder published first, its usable entry is returned."""

    @contextmanager
    def unsupported(*args: object, **kwargs: object) -> Iterator[None]:
        raise LockUnsupportedError(95, "not supported")
        yield

    staging = new_staging_dir(APP)
    entry = staging.parent / DIGEST

    def publish_winner() -> None:
        entry.mkdir()
        (entry / "marker").write_text("winner")

    with (
        mock.patch("cstar.io.build_cache.locked", unsupported),
        mock.patch.object(Path, "rename", _failing_rename(staging, publish_winner)),
    ):
        result = publish_build(
            staging,
            DIGEST,
            build=Builder(staging),
            refusal=lambda _: None,
            rebuild=False,
        )
    assert result.entry == entry
    assert not result.built
    assert (entry / "marker").read_text() == "winner"
    assert not staging.exists()


def test_replacing_an_entry_leaves_no_staging_directory(cache_home: Path) -> None:
    """The entry a rebuild replaces is renamed aside and then removed."""
    entry, _, _ = _publish()
    _publish(rebuild=True)

    assert (entry / "marker").is_file()
    assert list(entry.parent.glob(f"{STAGING_PREFIX}*")) == []


def test_a_failed_rename_puts_the_old_entry_back(cache_home: Path) -> None:
    """A new build that cannot be moved into place leaves the old entry in place."""
    entry, _, _ = _publish()
    (entry / "marker").write_text("old")
    staging = new_staging_dir(APP)

    with (
        mock.patch.object(Path, "rename", _failing_rename(staging)),
        pytest.raises(OSError, match="not empty"),
    ):
        publish_build(
            staging,
            DIGEST,
            build=Builder(staging),
            refusal=lambda _: "stale",
            rebuild=False,
        )

    assert (entry / "marker").read_text() == "old"
    assert [p for p in entry.parent.glob(f"{STAGING_PREFIX}*") if p != staging] == []


def test_entry_locked_is_shared_by_readers(cache_home: Path) -> None:
    """Readers hold the lock together; a publisher waits for them."""
    entry = builds_root(APP) / DIGEST
    with entry_locked(entry), entry_locked(entry):
        assert entry_lock_path(entry).is_file()

    staging = new_staging_dir(APP)
    builder = Builder(staging)
    with (
        entry_locked(entry),
        mock.patch("cstar.execution.file_system.LOCK_POLL_INTERVAL", 0.05),
        mock.patch("cstar.io.build_cache.CACHE_LOCK_TIMEOUT", 0.2),
    ):
        result = publish_build(
            staging, DIGEST, build=builder, refusal=lambda _: None, rebuild=False
        )
    # kept out by the reader: built outside the shared cache
    assert UNSHARED_INFIX in result.entry.name
    assert result.built
    assert not entry.exists()


def test_entry_locked_body_errors_propagate(cache_home: Path) -> None:
    """An error from the body is not mistaken for a lock failure."""
    entry = builds_root(APP) / DIGEST
    with pytest.raises(LockTimeoutError, match="from the body"):
        with entry_locked(entry):
            raise LockTimeoutError("from the body")
    with pytest.raises(ValueError, match="boom"), entry_locked(entry):
        raise ValueError("boom")


def test_entry_locked_acquisition_timeout(cache_home: Path) -> None:
    """A lock held elsewhere raises `LockTimeoutError` at entry."""
    entry = builds_root(APP) / DIGEST
    with _lock_held(entry), pytest.raises(LockTimeoutError), entry_locked(entry):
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
        entry_locked(entry),
    ):
        ran = True
    assert ran
    assert "File locking is not supported" in caplog.text


class TestPins:
    """A run's pins: their path, lock, exclusive create and atomic replace."""

    def test_pin_path(self, tmp_path: Path) -> None:
        assert build_cache.pin_path(tmp_path, APP, DIGEST) == (
            tmp_path / APP / f"{DIGEST}.json"
        )
        assert build_cache.PINS_DIR_NAME == "build-pins"

    def test_create_is_exclusive(self, tmp_path: Path) -> None:
        pin = build_cache.pin_path(tmp_path, APP, DIGEST)

        assert build_cache.create_pin(pin, {"cache_digest": "a"}) is True
        assert build_cache.create_pin(pin, {"cache_digest": "b"}) is False

        assert build_cache.read_pin(pin) == {"cache_digest": "a"}

    def test_replace_keeps_the_history(self, tmp_path: Path) -> None:
        pin = build_cache.pin_path(tmp_path, APP, DIGEST)
        build_cache.create_pin(pin, {"cache_digest": "a"})

        build_cache.replace_pin(pin, {"cache_digest": "b"})
        build_cache.replace_pin(pin, {"cache_digest": "c"})

        content = build_cache.read_pin(pin)
        assert content is not None
        assert content["cache_digest"] == "c"
        assert content["history"] == [{"cache_digest": "a"}, {"cache_digest": "b"}]

    def test_replace_of_a_missing_pin_writes_it(self, tmp_path: Path) -> None:
        pin = build_cache.pin_path(tmp_path, APP, DIGEST)

        build_cache.replace_pin(pin, {"cache_digest": "a"})

        assert build_cache.read_pin(pin) == {"cache_digest": "a", "history": []}

    @pytest.mark.parametrize("text", [None, "", "{not json", "[1, 2]", '"text"'])
    def test_read_tolerates_junk(self, tmp_path: Path, text: str | None) -> None:
        pin = tmp_path / "pin.json"
        if text is not None:
            pin.write_text(text)

        assert build_cache.read_pin(pin) is None

    def test_the_lock_is_exclusive_and_times_out(self, tmp_path: Path) -> None:
        pin = tmp_path / "pin.json"

        with build_cache.pin_locked(pin):
            with (
                mock.patch.object(build_cache, "CACHE_LOCK_TIMEOUT", 0.1),
                pytest.raises(LockTimeoutError),
                build_cache.pin_locked(pin),
            ):
                pass
        with build_cache.pin_locked(pin):
            pass
        assert (tmp_path / "pin.json.lock").exists()

    def test_an_unsupported_lock_warns_and_carries_on(
        self, tmp_path: Path, caplog: pytest.LogCaptureFixture
    ) -> None:
        with (
            mock.patch.object(
                build_cache, "locked", side_effect=LockUnsupportedError("no flock")
            ),
            build_cache.pin_locked(tmp_path / "pin.json"),
        ):
            pass

        assert "not supported" in caplog.text

    def test_the_lock_order_is_documented(self) -> None:
        assert "pin lock" in str(build_cache.__doc__)
        assert "before any cache entry" in str(build_cache.__doc__)
