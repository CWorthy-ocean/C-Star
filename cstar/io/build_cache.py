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
"""

import shutil
import time
from collections.abc import Callable, Iterator
from contextlib import ExitStack, contextmanager
from pathlib import Path
from typing import Final
from uuid import uuid4

from cstar.base.log import get_logger
from cstar.execution.file_system import (
    DirectoryManager,
    LockTimeoutError,
    LockUnsupportedError,
    locked,
)
from cstar.io.stager import CACHE_LOCK_TIMEOUT

log = get_logger(__name__)

BUILDS_DIR_NAME: Final[str] = "builds"
STAGING_PREFIX: Final[str] = ".staging-"
UNSHARED_INFIX: Final[str] = ".unshared-"
STALE_STAGING_AGE: Final[float] = 24 * 3600.0
"""A staging directory untouched this long was left by a killed build.

It is far above `CACHE_LOCK_TIMEOUT` because a staging directory of one digest
can wait for a lock and build for a long time while another digest's lock holder
sweeps.
"""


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


def _acquire(entry: Path) -> ExitStack:
    """Take the lock of `entry`, or carry on without it where locking is unsupported.

    Only an error raised while acquiring is handled here, so the caller's own
    errors pass through unchanged.

    Parameters
    ----------
    entry : Path
        The cache entry.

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
        stack.enter_context(locked(lock_path, timeout=CACHE_LOCK_TIMEOUT))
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
    """Hold the lock of a cache entry while the caller reads or replaces it.

    Where the file system does not support locking, a warning is logged and the
    caller carries on without the lock.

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
    with _acquire(entry):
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


def publish_build(
    staging: Path,
    digest: str,
    *,
    build: Callable[[], None],
    refusal: Callable[[Path], str | None],
    rebuild: bool,
) -> Path:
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

    Returns
    -------
    Path
        The cache entry, or, if the entry stayed locked for `CACHE_LOCK_TIMEOUT`
        seconds, an unshared build beside it that only this run uses.

    Raises
    ------
    OSError
        If the build cannot be moved into place and no usable entry appeared.
    """
    entry = staging.parent / digest
    try:
        stack = _acquire(entry)
    except LockTimeoutError:
        build()
        unshared = staging.parent / f"{digest}{UNSHARED_INFIX}{uuid4().hex}"
        staging.rename(unshared)
        log.warning(
            "The build cache entry %s stayed locked for %.0f s; built in %s "
            "outside the shared cache instead. It is kept until the cache home "
            "is emptied.",
            entry,
            CACHE_LOCK_TIMEOUT,
            unshared,
        )
        return unshared

    with stack:
        _sweep_stale_staging(staging)

        if entry.is_dir():
            if rebuild:
                log.info("Rebuilding the build cache entry %s on request", entry)
            elif (reason := refusal(entry)) is None:
                log.info("Reusing the build cache entry %s", entry)
                shutil.rmtree(staging)
                return entry
            else:
                log.info("Rebuilding the build cache entry %s: %s", entry, reason)

        build()

        # Only after the new build succeeded, to keep the window without an entry short.
        if entry.exists():
            shutil.rmtree(entry)
        try:
            staging.rename(entry)
        except OSError:
            # Without a lock, a concurrent builder may have published first.
            if entry.is_dir() and refusal(entry) is None:
                shutil.rmtree(staging)
                return entry
            raise
        return entry
