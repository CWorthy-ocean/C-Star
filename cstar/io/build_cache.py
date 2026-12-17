"""Helpers for the shared build cache.

The cache keeps builds that runs reuse, namespaced per application and keyed by
a digest the application computes. It lives in C-Star's cache home beside the
repository cache::

    <cache home>/builds/<application>/<digest>          a finished build
    <cache home>/builds/<application>/<digest>.lock     the entry's lock file
    <cache home>/builds/<application>/.staging-<hex>/   a build in progress

A build is made in a staging directory and renamed into place, so an entry is
never seen half built. `cstar admin clean`'s package-cache target empties the
cache with the rest of the cache home.

A workflow run also keeps its pins, one small record for each build its steps share,
in its own directory (see `pin_path`)::

    <run root>/build-pins/<application>/<identity digest>.json
    <run root>/build-pins/<application>/<identity digest>.json.lock

**Lock order: a pin lock (`pin_locked`) is always taken before any cache entry
lock, never after.** `publish_build` and `entry_locked` take entry locks, so a
caller holding a pin lock may call them, and nothing holding an entry lock may
take a pin lock.
"""

import json
import os
import shutil
import time
from collections.abc import Callable, Iterator, Mapping
from contextlib import ExitStack, contextmanager
from dataclasses import dataclass
from pathlib import Path
from typing import Any, Final, NamedTuple
from uuid import uuid4

from cstar.base.log import get_logger
from cstar.execution.file_system import (
    DirectoryManager,
    LockTimeoutError,
    LockUnsupportedError,
    locked,
    write_text_atomic,
)
from cstar.io.stager import CACHE_LOCK_TIMEOUT

log = get_logger(__name__)

BUILDS_DIR_NAME: Final[str] = "builds"
STAGING_PREFIX: Final[str] = ".staging-"
UNSHARED_INFIX: Final[str] = ".unshared-"
PINS_DIR_NAME: Final[str] = "build-pins"
"""The directory of a run root that holds the run's build pins."""
PIN_HISTORY_KEY: Final[str] = "history"
"""The entry of a pin that holds the pins it replaced, oldest first."""
STALE_STAGING_AGE: Final[float] = 24 * 3600.0
"""A staging directory untouched this long was left by a killed build.

It is far above `CACHE_LOCK_TIMEOUT` because a staging directory of one digest
can wait for a lock and build for a long time while another digest's lock holder
sweeps.
"""


@dataclass(frozen=True, kw_only=True)
class BuildReuse:
    """How a job uses the shared build cache.

    `ROMSSimulation.setup` receives one: the job looks for a cache entry with its
    build key, adopts it when there is one, and otherwise compiles and publishes
    what it compiled. `None` there means the cache is not used at all (the Python
    API default, the GPU model, and a run with `CSTAR_DISABLE_BUILD_CACHE` set).
    """

    pins_dir: Path | None = None
    """The run's pin directory (`PINS_DIR_NAME`), which holds the entries its steps
    share; `None` outside a workflow run, where nothing is pinned."""

    rebuild_request: str = ""
    """A submit's request for one fresh build, empty when there is none."""


def builds_root(application: str) -> Path:
    """Return the directory holding the cached builds of an application.

    Parameters
    ----------
    application : str
        The application the builds belong to.

    Returns
    -------
    Path
        The directory, which may not exist yet.
    """
    return DirectoryManager.cache_home() / BUILDS_DIR_NAME / application


def new_staging_dir(application: str) -> Path:
    """Create a fresh staging directory beside the cached builds of an application.

    Parameters
    ----------
    application : str
        The application the build belongs to.

    Returns
    -------
    Path
        The new, empty directory.
    """
    root = builds_root(application)
    root.mkdir(parents=True, exist_ok=True)
    staging = root / f"{STAGING_PREFIX}{uuid4().hex}"
    staging.mkdir()
    return staging


def entry_lock_path(entry: Path) -> Path:
    """Return the lock file of a cache entry, which sits beside the entry.

    Parameters
    ----------
    entry : Path
        The cache entry.

    Returns
    -------
    Path
    """
    return entry.parent / f"{entry.name}.lock"


def _acquire(entry: Path, *, shared: bool = False) -> ExitStack:
    """Take the lock of `entry`, or carry on without it where locking is unsupported.

    Only an error raised while acquiring is handled here, so the caller's own
    errors pass through unchanged.

    Parameters
    ----------
    entry : Path
        The cache entry.
    shared : bool
        Take the shared lock readers hold together, not the exclusive one a
        publisher holds.

    Returns
    -------
    ExitStack
        The stack that releases the lock; empty when none is held.

    Raises
    ------
    LockTimeoutError
        If another holder keeps the lock for `CACHE_LOCK_TIMEOUT` seconds.
    """
    lock_path = entry_lock_path(entry)
    stack = ExitStack()
    try:
        stack.enter_context(
            locked(lock_path, timeout=CACHE_LOCK_TIMEOUT, shared=shared)
        )
    except LockUnsupportedError:
        log.warning(
            "File locking is not supported at %s; using the build cache entry %s "
            "without a lock",
            lock_path,
            entry,
        )
    return stack


@contextmanager
def entry_locked(entry: Path) -> Iterator[None]:
    """Hold the shared lock of a cache entry while the caller reads it.

    Readers hold the lock together, so steps copying one entry at once do not
    wait on each other; a publisher replacing the entry (`publish_build`) waits
    for them, and they for it. Where the file system does not support locking, a
    warning is logged and the caller carries on without the lock.

    Parameters
    ----------
    entry : Path
        The cache entry.

    Yields
    ------
    None
        While the lock is held.

    Raises
    ------
    LockTimeoutError
        If another holder keeps the lock for `CACHE_LOCK_TIMEOUT` seconds.
    """
    with _acquire(entry, shared=True):
        yield


def _sweep_stale_staging(staging: Path) -> None:
    """Remove staging directories that a killed build left beside `staging`.

    Parameters
    ----------
    staging : Path
        The caller's own staging directory, which is never removed.
    """
    now = time.time()
    for other in staging.parent.glob(f"{STAGING_PREFIX}*"):
        try:
            if other == staging or not other.is_dir():
                continue
            if now - other.stat().st_mtime > STALE_STAGING_AGE:
                log.info("Removing the stale build staging directory %s", other)
                shutil.rmtree(other)
        except OSError as ex:
            log.warning(
                "Could not remove the stale build staging directory %s: %s", other, ex
            )


class Published(NamedTuple):
    """The outcome of `publish_build`."""

    entry: Path
    """The cache entry, or, after a lock timeout, the unshared build beside it."""

    built: bool
    """`True` when this call ran `build` and `entry` holds that build; `False`
    when an existing entry was reused."""


def publish_build(
    staging: Path,
    digest: str,
    *,
    build: Callable[[], None],
    refusal: Callable[[Path], str | None],
    rebuild: bool,
    keep_unshared: bool = True,
) -> Published:
    """Make a build in `staging` and publish it as the cache entry for `digest`.

    An existing entry is reused when `refusal` finds nothing wrong with it;
    otherwise (or when `rebuild` is set) it is replaced by a new build, and only
    after that build succeeded.

    Parameters
    ----------
    staging : Path
        A directory made by `new_staging_dir`, holding the staged code.
    digest : str
        The key of the build, computed by the application.
    build : Callable[[], None]
        Builds inside `staging`.
    refusal : Callable[[Path], str | None]
        Returns why an existing entry cannot be reused, or `None` if it can.
    rebuild : bool
        Replace an existing entry without asking `refusal`.
    keep_unshared : bool
        When the entry stays locked for `CACHE_LOCK_TIMEOUT` seconds, build an
        unshared copy beside it (the default); with `False`, remove `staging` and
        raise `LockTimeoutError` instead, for a caller that has a build of its own.

    Returns
    -------
    Published
        The cache entry, or, if the entry stayed locked for `CACHE_LOCK_TIMEOUT`
        seconds, an unshared build beside it that only this run uses; and whether
        this call ran `build` (`Published.built`).

    Raises
    ------
    LockTimeoutError
        If the entry stayed locked and `keep_unshared` is `False`.
    OSError
        If the build cannot be moved into place and no usable entry appeared.
    """
    entry = staging.parent / digest
    try:
        stack = _acquire(entry)
    except LockTimeoutError as ex:
        if not keep_unshared:
            shutil.rmtree(staging, ignore_errors=True)
            raise
        build()
        unshared = staging.parent / f"{digest}{UNSHARED_INFIX}{uuid4().hex}"
        staging.rename(unshared)
        log.warning(
            "The build cache entry %s stayed locked for %.0f s; built in %s "
            "outside the shared cache instead. It is kept until the cache home "
            "is emptied.%s",
            entry,
            CACHE_LOCK_TIMEOUT,
            unshared,
            f" {ex.holder}" if ex.holder else "",
        )
        return Published(unshared, True)

    with stack:
        _sweep_stale_staging(staging)

        if entry.is_dir():
            if rebuild:
                log.info("Rebuilding the build cache entry %s on request", entry)
            elif (reason := refusal(entry)) is None:
                log.info("Reusing the build cache entry %s", entry)
                shutil.rmtree(staging)
                return Published(entry, False)
            else:
                log.info("Rebuilding the build cache entry %s: %s", entry, reason)

        build()

        # The entry it replaces is renamed aside and removed only once the new one
        # is in place: the window without an entry is two renames, and a failed
        # rename puts the old entry back. A removal cut short leaves a staging
        # directory for the sweep.
        retired: Path | None = None
        if entry.exists():
            retired = staging.parent / f"{STAGING_PREFIX}{uuid4().hex}"
            entry.rename(retired)
        try:
            staging.rename(entry)
        except OSError:
            if retired is not None and not entry.exists():
                retired.rename(entry)
                retired = None
            # Without a lock, a concurrent builder may have published first.
            if entry.is_dir() and refusal(entry) is None:
                shutil.rmtree(staging)
                return Published(entry, False)
            raise
        finally:
            if retired is not None:
                shutil.rmtree(retired, ignore_errors=True)
        return Published(entry, True)


def pin_path(pins_dir: Path, application: str, identity_digest: str) -> Path:
    """Return the file that pins a run's build of one identity.

    Parameters
    ----------
    pins_dir : Path
        The run's pin directory (`PINS_DIR_NAME` in the run root).
    application : str
        The application the build belongs to.
    identity_digest : str
        The digest of the build identity the application computes.

    Returns
    -------
    Path
        ``<pins_dir>/<application>/<identity_digest>.json``, which may not exist.
    """
    return pins_dir / application / f"{identity_digest}.json"


@contextmanager
def pin_locked(pin: Path) -> Iterator[None]:
    """Hold the exclusive lock of a pin while the caller reads and writes it.

    The lock file is ``<pin>.lock``. Where the file system does not support
    locking, a warning is logged and the caller carries on without it;
    `create_pin`'s exclusive create is then the guard. Take it before any cache
    entry lock, never after (see the module docstring).

    Parameters
    ----------
    pin : Path
        The pin file (`pin_path`).

    Yields
    ------
    None
        While the lock is held.

    Raises
    ------
    LockTimeoutError
        If another holder keeps the lock for `CACHE_LOCK_TIMEOUT` seconds.
    """
    lock_path = pin.with_name(f"{pin.name}.lock")
    stack = ExitStack()
    try:
        stack.enter_context(locked(lock_path, timeout=CACHE_LOCK_TIMEOUT))
    except LockUnsupportedError:
        log.warning(
            "File locking is not supported at %s; using the build pin %s without "
            "a lock",
            lock_path,
            pin,
        )
    with stack:
        yield


def read_pin(pin: Path) -> dict[str, Any] | None:
    """Read a pin.

    Parameters
    ----------
    pin : Path
        The pin file.

    Returns
    -------
    dict[str, Any] or None
        The pin's record, or `None` when it is missing, cannot be read, or is not
        a JSON object.
    """
    try:
        content = json.loads(pin.read_text())
    except (OSError, ValueError):
        return None
    return content if isinstance(content, dict) else None


def create_pin(pin: Path, content: Mapping[str, Any]) -> bool:
    """Write a pin that does not exist yet.

    The file is created exclusively, so where `flock` is unsupported only one of
    several steps pins.

    Parameters
    ----------
    pin : Path
        The pin file; its parent directories are created.
    content : Mapping[str, Any]
        The pin's record, in JSON types.

    Returns
    -------
    bool
        `True` when the pin was written, `False` when it already exists.

    Raises
    ------
    OSError
        If the pin cannot be written.
    """
    pin.parent.mkdir(parents=True, exist_ok=True)
    try:
        fd = os.open(pin, os.O_WRONLY | os.O_CREAT | os.O_EXCL, 0o644)
    except FileExistsError:
        return False
    with os.fdopen(fd, "w") as file:
        file.write(json.dumps(content, indent=2) + "\n")
    return True


def replace_pin(pin: Path, content: Mapping[str, Any]) -> None:
    """Replace a pin, keeping the one it replaces in the new pin's history.

    The previous pin, without its own history, is appended to the `history`
    list of `content` (which holds the earlier history already, if it carries
    one). The write is atomic: a reader sees the old pin or the new one.

    Parameters
    ----------
    pin : Path
        The pin file.
    content : Mapping[str, Any]
        The new pin's record, in JSON types.

    Raises
    ------
    OSError
        If the pin cannot be written.
    """
    new = dict(content)
    history = list(new.get(PIN_HISTORY_KEY) or [])
    if (previous := read_pin(pin)) is not None:
        earlier = previous.pop(PIN_HISTORY_KEY, None)
        if not history and isinstance(earlier, list):
            history = list(earlier)
        history.append(previous)
    new[PIN_HISTORY_KEY] = history
    write_text_atomic(pin, json.dumps(new, indent=2) + "\n")
