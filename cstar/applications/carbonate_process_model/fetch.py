"""Fetch carbonate-process-model at a pinned commit into C-Star's cache.

Each commit is fetched once, into ``<cache home>/carbonate_process_model/<commit>``,
and reused by every later check and run. Only the commit itself and its `src`
directory (and the files at the repository root) are fetched: the repository's
history and its movies are not needed to run the model.

A fetch goes into a temporary directory beside the cache entry and is renamed into
place once it has checked out the commit, so a concurrent fetch of the same commit
or an interrupted one never leaves a partial entry. Fetching needs git 2.25 or
later, for ``git sparse-checkout``.
"""

import os
import shutil
import subprocess
import tempfile
import typing as t
from pathlib import Path

from cstar.base.exceptions import CstarError
from cstar.base.gitutils import require_git
from cstar.base.log import get_logger
from cstar.execution.file_system import DirectoryManager

if t.TYPE_CHECKING:
    from cstar.orchestration.models import CodeRepository

CACHE_DIRNAME: t.Final[str] = "carbonate_process_model"
"""The directory under C-Star's cache home that holds one entry per commit."""

SOURCE_DIRNAME: t.Final[str] = "src"
"""The directory of the repository that holds the model's package."""

log = get_logger(__name__)


def cache_entry(commit: str) -> Path:
    """Return the cache entry of a commit, which may not exist yet.

    Parameters
    ----------
    commit : str
        A full commit hash.

    Returns
    -------
    Path
    """
    return DirectoryManager.cache_home() / CACHE_DIRNAME / commit


def _git(args: list[str], cwd: Path) -> str:
    """Run git and return its standard output.

    Git never prompts for credentials: a repository that needs them fails at once
    instead of waiting on a terminal that a job or a check does not have.

    Raises
    ------
    CstarError
        If git exits with an error, with its message.
    """
    env = {**os.environ, "GIT_TERMINAL_PROMPT": "0"}
    proc = subprocess.run(
        [require_git(), *args],
        cwd=cwd,
        env=env,
        capture_output=True,
        text=True,
        check=False,
    )
    if proc.returncode != 0:
        reason = proc.stderr.strip() or proc.stdout.strip() or "no message"
        msg = f"`git {' '.join(args)}` failed (exit code {proc.returncode}): {reason}"
        raise CstarError(msg)
    return proc.stdout.strip()


def _fetch(location: str, commit: str, entry: Path) -> None:
    """Fetch `commit` of `location` into a new cache entry.

    Raises
    ------
    CstarError
        If the commit cannot be fetched or has no `src` directory.
    """
    entry.parent.mkdir(parents=True, exist_ok=True)
    staging = Path(tempfile.mkdtemp(prefix=f".{commit}.", dir=entry.parent))
    try:
        log.info(f"Fetching carbonate-process-model {commit} from {location}")
        _git(["init", "--quiet"], staging)
        _git(["remote", "add", "origin", location], staging)
        _git(["sparse-checkout", "set", SOURCE_DIRNAME], staging)
        _git(
            [
                "fetch",
                "--quiet",
                "--depth",
                "1",
                "--filter=blob:none",
                "origin",
                commit,
            ],
            staging,
        )
        _git(
            ["-c", "advice.detachedHead=false", "checkout", "--quiet", "FETCH_HEAD"],
            staging,
        )
        if (head := _git(["rev-parse", "HEAD"], staging)) != commit:
            msg = f"the fetch checked out {head}, not {commit}"
            raise CstarError(msg)
        if not (staging / SOURCE_DIRNAME).is_dir():
            msg = f"commit {commit} has no `{SOURCE_DIRNAME}` directory"
            raise CstarError(msg)
        try:
            staging.rename(entry)
        except OSError as ex:
            if not entry.is_dir():
                msg = f"unable to move the fetched commit to {entry}: {ex}"
                raise CstarError(msg) from ex
            log.debug(f"{entry} was fetched by another process meanwhile")
    finally:
        shutil.rmtree(staging, ignore_errors=True)


def _verify(entry: Path, commit: str) -> None:
    """Check that a cache entry is the commit as it was fetched.

    Raises
    ------
    CstarError
        If the entry is at another commit, or its files were changed.
    """
    remedy = "Remove that directory to fetch the commit again."
    try:
        head = _git(["rev-parse", "HEAD"], entry)
        changed = _git(
            ["--no-optional-locks", "status", "--porcelain", "--untracked-files=no"],
            entry,
        )
    except CstarError as ex:
        msg = f"The cached carbonate-process-model at {entry} cannot be read: {ex}\n{remedy}"
        raise CstarError(msg) from ex
    if head != commit or changed:
        found = (
            f"it is at {head}" if head != commit else f"files were changed:\n{changed}"
        )
        msg = (
            f"The cached carbonate-process-model at {entry} is not commit {commit} as "
            f"it was fetched: {found}\n{remedy}"
        )
        raise CstarError(msg)


def model_source(code: "CodeRepository") -> Path:
    """Return the `src` directory of the model at the blueprint's commit.

    The commit is fetched into C-Star's cache the first time it is asked for, and
    the cached copy is checked against the commit every time.

    Parameters
    ----------
    code : CodeRepository
        The model repository and a full commit hash.

    Returns
    -------
    Path
        The directory to put first on the model's import path.

    Raises
    ------
    CstarError
        If the commit cannot be fetched, or its cached copy has changed.
    """
    entry = cache_entry(code.commit)
    if not entry.is_dir():
        try:
            _fetch(str(code.location), code.commit, entry)
        except (CstarError, OSError) as ex:
            msg = (
                f"Unable to fetch carbonate-process-model commit {code.commit} from "
                f"{code.location}: {ex}"
            )
            raise CstarError(msg) from ex
    _verify(entry, code.commit)
    return entry / SOURCE_DIRNAME
