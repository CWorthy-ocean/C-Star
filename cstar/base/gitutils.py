import os
import re
import shlex
import shutil
import tempfile
import warnings
from pathlib import Path
from typing import Final
from urllib.parse import urlsplit

from cstar.base.log import get_logger
from cstar.base.utils import _run_cmd

log = get_logger(__name__)

CODEBASE_URL_SCHEMES: Final[frozenset[str]] = frozenset({"http", "https", "ssh", "git"})
"""URL schemes a blueprint may give for a codebase C-Star clones and builds
(ROMS, MARBL, ParallelIO): the git transports that reach a remote server.
`cstar.execution.file_system.is_remote_resource` is a different list, of data
schemes such as ``s3`` that git cannot clone."""

GIT_INSTALL_COMMAND: Final[str] = "conda install -c conda-forge git"
"""The command that installs git into the active conda environment."""


def require_git() -> str:
    """Return the path of the ``git`` executable, or fail with how to install it.

    Returns
    -------
    str
        The path of ``git`` on ``PATH``.

    Raises
    ------
    RuntimeError
        If ``git`` is not on ``PATH``.
    """
    git = shutil.which("git")
    if git is None:
        raise RuntimeError(
            "git is not on PATH. C-Star uses git to fetch ROMS, MARBL and "
            "ParallelIO and to resolve their checkout targets. Install it into "
            f"the active conda environment with `{GIT_INSTALL_COMMAND}` (on a "
            "cluster, git must also be on PATH inside the job)."
        )
    return git


def require_codebase_url(location: str) -> str:
    """Return `location` if it is a remote URL a codebase can be cloned from.

    C-Star clones a codebase with git on the machine that runs the step, and
    `cstar.io.source_data.SourceData` stages only a remote repository there: a
    local checkout, a ``git@host:org/repo`` address (which has no scheme, so is
    read as a path) or a ``file://`` URL would fail only after any queue wait.
    The check is static and contacts no server.

    Parameters
    ----------
    location : str
        The repository location from a blueprint.

    Returns
    -------
    str
        `location`, unchanged.

    Raises
    ------
    ValueError
        If `location` is not a URL with a scheme in `CODEBASE_URL_SCHEMES` and a
        host.
    """
    parts = urlsplit(location.strip())
    if parts.scheme.casefold() in CODEBASE_URL_SCHEMES and parts.hostname:
        return location
    msg = (
        f"{location!r} is not a remote repository URL. C-Star clones this codebase "
        "with git where the step runs, so `location` must be an https://, ssh:// or "
        "git:// URL, such as https://github.com/CWorthy-ocean/ucla-roms.git (write a "
        "git@host:org/repo address as an ssh:// URL). To run local changes, push "
        "the branch to a fork and set `location` to the fork's URL."
    )
    raise ValueError(msg)


def _clone(source_repo: str, local_path: str | Path) -> None:
    """Clone `source_repo` to `local_path`.

    Parameters
    ----------
    source_repo : str
        The URI identifying the source git repository.
    local_path : str
        The path to a local directory where the remote repository should be cloned.
    """
    _run_cmd(
        f"git clone {shlex.quote(source_repo)} {shlex.quote(str(local_path))}",
        msg_pre=f"Cloning `{source_repo}`",
        msg_post=f"Cloned {source_repo} to {local_path}",
        msg_err=f"Error when cloning repository {source_repo} to {local_path}",
        raise_on_error=True,
    )


def _pull(local_path: str | Path) -> None:
    """Pull latest updates to a local copy of a repository found at `local_path`.

    Parameters
    ----------
    local_path : str
        The path to a local directory containing a cloned repository.

    Notes
    -----
    Automatic maintenance is switched off: `git pull` otherwise ends by starting
    `git maintenance run --auto` in the background, which goes on writing into the
    repository (e.g. a commit-graph) after `pull` returns. The repository cache is
    copied right after it is pulled, and a file renamed under the copy fails it.
    """
    _run_cmd(
        f"git -C {shlex.quote(str(local_path))} -c maintenance.auto=false -c gc.auto=0 pull",
        msg_pre=f"Pulling latest to `{local_path}`",
        msg_post=f"Pulled latest in {local_path}",
        msg_err=f"Error when pulling latest changes to {local_path}",
        raise_on_error=True,
    )


def _checkout(source_repo: str, local_path: str | Path, checkout_target: str) -> None:
    """Checkout the target `checkout_target` for `source_repo` found in `local_path`.

    Parameters
    ----------
    source_repo : str
        The URI identifying the source git repository.
    local_path : str
        The path to a local directory where a git repository is cloned.
    checkout_target : str
        A git tag, branch, or commit identifier.
    """
    _run_cmd(
        f"git -C {shlex.quote(str(local_path))} checkout {shlex.quote(checkout_target)}",
        msg_pre=f"Checking out `{source_repo}` @ `{checkout_target}`",
        msg_post=f"Checked out {checkout_target} in git repository {local_path}",
        msg_err=f"Error when checking out {checkout_target} in git repository {local_path}.",
        raise_on_error=True,
    )


def _clone_and_checkout(
    source_repo: str, local_path: str | Path, checkout_target: str
) -> None:
    """Clone `source_repo` to `local_path` and checkout `checkout_target`.

    Parameters
    ----------
    source_repo : str
        The URI identifying the source git repository.
    local_path : str
        The path to a local directory where a git repository is cloned.
    checkout_target : str
        A git tag, branch, or commit identifier.
    """
    _clone(source_repo, local_path)
    _checkout(source_repo, local_path, checkout_target)


def _check_local_repo_changed_from_remote(
    remote_repo: str, local_repo: str | Path, checkout_target: str
) -> bool:
    """Return `True` if a local repository HEAD does not match the checkout target.

    Parameters
    ----------
    source_repo : str
        The URI identifying the source git repository.
    local_path : str
        The path to a local directory where a git repository is cloned.
    checkout_target : str
        A git tag, branch, or commit identifier.
    """
    local_repo = Path(local_repo)

    if not local_repo.exists():
        log.debug("Directory for local repository was not found: %s", local_repo)
        return True

    if not (local_repo / ".git").exists():
        log.debug("Git repository not found in local path: %s", local_repo)
        return True

    try:
        expected_hash = _get_hash_from_checkout_target(
            repo_url=remote_repo, checkout_target=checkout_target
        )

        # 1. Check current HEAD commit hash
        head_hash = _run_cmd(
            cmd="git rev-parse HEAD", cwd=local_repo, raise_on_error=True
        )

        if head_hash != expected_hash:
            log.debug(
                "Hash mismatch for repo in %s. Actual: %s, Expected: %s",
                local_repo,
                head_hash,
                expected_hash,
            )
            return True  # HEAD is not at the expected hash

        return _has_local_modifications(local_repo)

    except RuntimeError:
        log.exception("An error occurred while verifying repository status")
        return True


def _has_local_modifications(local_repo: str | Path) -> bool:
    """Return `True` if any tracked file in `local_repo` differs from HEAD.

    Uses `git status`, which re-hashes files whose cached stat data is stale,
    rather than plumbing `git diff-index HEAD`, which trusts that cache and
    reports every file as modified when the checkout was copied or its ctimes
    changed. `--no-optional-locks` keeps the check read-only: the refreshed
    stat data is not written back to `.git/index`.

    Parameters
    ----------
    local_repo : str | Path
        The path to a local directory where a git repository is cloned.

    Raises
    ------
    RuntimeError
        If git cannot inspect the repository.
    """
    status_output = _run_cmd(
        cmd="git --no-optional-locks status --porcelain --untracked-files=no",
        cwd=Path(local_repo),
        raise_on_error=True,
    )
    return bool(status_output.strip())


def _resolve_local_target(local_repo: Path, checkout_target: str) -> str:
    """Resolve `checkout_target` to a commit hash inside the clone at `local_repo`.

    Candidates are tried in the order `git checkout` (and
    `_get_hash_from_checkout_target`) honour: a local branch, then a tag, then
    the bare name (a commit hash). Git's own `rev-parse` order would prefer a tag
    over a same-named branch. Annotated tags are peeled to their commit.

    Returns
    -------
    str
        The commit hash, or an empty string if no candidate resolves.
    """
    for ref in (
        f"refs/heads/{checkout_target}",
        f"refs/tags/{checkout_target}",
        checkout_target,
    ):
        try:
            return _run_cmd(
                cmd=f"git rev-parse --verify --quiet {shlex.quote(ref + '^{commit}')}",
                cwd=local_repo,
                raise_on_error=True,
            )
        except RuntimeError:
            continue
    return ""


def _local_repo_mismatch(local_repo: str | Path, checkout_target: str) -> str:
    """Explain why the clone in `local_repo` is not a clean checkout of `checkout_target`.

    Offline counterpart of `_check_local_repo_changed_from_remote` for adopting a
    clone a previous run already built: the target is resolved in the clone
    itself, so a branch that has since moved on the remote, or a node without
    network access, does not invalidate it.

    Parameters
    ----------
    local_repo : str | Path
        The path to a local directory where a git repository is cloned.
    checkout_target : str
        A git tag, branch, or commit identifier.

    Returns
    -------
    str
        A one-clause reason the clone does not match, or an empty string if it does.
    """
    local_repo = Path(local_repo)
    try:
        # read HEAD first: an unreadable repository (e.g. git's "dubious
        # ownership" refusal) must surface as such, not as a missing target
        head = _run_cmd(cmd="git rev-parse HEAD", cwd=local_repo, raise_on_error=True)
        expected = _resolve_local_target(local_repo, checkout_target)
        if not expected:
            reason = f"checkout target {checkout_target!r} is not present in the clone"
        else:
            if head != expected:
                reason = (
                    f"HEAD is at {head[:12]} but {checkout_target!r} resolves to "
                    f"{expected[:12]}"
                )
            elif _has_local_modifications(local_repo):
                reason = "tracked files have local modifications"
            else:
                return ""
    except RuntimeError as ex:
        reason = f"git inspection failed: {ex}"

    log.debug("Clone at %s does not match %r: %s", local_repo, checkout_target, reason)
    return reason


def _get_repo_remote(local_path: str | Path) -> str:
    """Take a local repository path string (local_path) and return as a string the
    remote URL.

    Parameters
    ----------
    local_path : str
        The path to a local directory where a git repository is cloned.
    """
    return _run_cmd(
        f"git -C {local_path} remote get-url origin",
        msg_pre=f"Retrieving URL for remote in repository `{local_path}`.",
        msg_post=f"Retrieved URL for remote in repository `{local_path}`.",
        msg_err=f"Error retrieving URL for remote in repository {local_path}.",
    )


def _get_repo_head_hash(local_path: str | Path) -> str:
    """Take a local repository path string (local_path) and return as a string the
    commit hash of HEAD.

    Parameters
    ----------
    local_path : str
        The path to a local directory where a git repository is cloned.
    """
    return _run_cmd(
        f"git -C {local_path} rev-parse HEAD",
        msg_pre=f"Retrieving commit hash for repository `{local_path}`.",
        msg_post=f"Retrieved commit hash for repository `{local_path}`.",
        msg_err=f"Error retrieving commit hash for repository {local_path}.",
    )


def _describe_nearest_tag(local_path: str | Path, ref: str) -> tuple[str, int] | None:
    """Resolve `ref` to its nearest ancestor release tag in a local repository.

    Runs ``git describe --tags <ref>`` and parses the output (``<tag>`` or
    ``<tag>-<N>-g<hash>``) into the tag and the number of commits `ref` is
    ahead of it. Only release-shaped tags (``[v]<digits>.<digits>.<digits>``,
    e.g. ``0.4.2`` or ``v1.10.0``) are considered, so stray non-release tags
    (e.g. an experiment marker) cannot shadow the nearest release.

    Parameters
    ----------
    local_path : str or Path
        The path to a local directory where a git repository is cloned.
    ref : str
        Any commit-ish accepted by ``git describe`` (typically a commit hash).

    Returns
    -------
    tuple[str, int] or None
        The ``(tag, commits_ahead)`` pair, or `None` if `ref` has no
        release-tagged ancestor or the command fails.
    """
    match_glob = "[0-9]*.[0-9]*.[0-9]*"
    described = _run_cmd(
        f"git -C {shlex.quote(str(local_path))} describe --tags "
        f"--match '{match_glob}' --match 'v{match_glob}' {ref}",
        msg_pre=f"Resolving `{ref}` to its nearest release tag in `{local_path}`.",
        msg_err=f"Could not resolve {ref} to a release tag in repository {local_path}.",
    ).strip()
    if not described:
        return None
    match = re.fullmatch(r"(?P<tag>.+?)(?:-(?P<ahead>\d+)-g[0-9a-f]+)?", described)
    if match is None:
        return None
    return match.group("tag"), int(match.group("ahead") or 0)


def _describe_remote_nearest_tag(location: str, ref: str) -> tuple[str, int] | None:
    """Resolve `ref` to its nearest ancestor release tag in a remote repository.

    Fetches only the commits and tags of `location` into a throwaway treeless
    bare clone (``git clone --bare --filter=tree:0``) and describes `ref`
    there with :func:`_describe_nearest_tag`, so callers without a local clone
    get the answer a full clone would give.

    Parameters
    ----------
    location : str
        The URI or path of the source git repository.
    ref : str
        Any commit-ish accepted by ``git describe`` (typically a commit hash)
        reachable from a branch or tag of `location`.

    Returns
    -------
    tuple[str, int] or None
        The ``(tag, commits_ahead)`` pair, or `None` if the clone fails (no
        network, unreachable or private remote) or `ref` has no release-tagged
        ancestor in it.
    """
    with tempfile.TemporaryDirectory() as tmp:
        clone = Path(tmp) / "repo"
        try:
            _run_cmd(
                f"git clone --bare --filter=tree:0 --quiet "
                f"{shlex.quote(location)} {shlex.quote(str(clone))}",
                env={**os.environ, "GIT_TERMINAL_PROMPT": "0"},
                msg_pre=f"Cloning the history of `{location}`.",
                msg_err=f"Could not clone {location} to resolve {ref}.",
                raise_on_error=True,
            )
        except RuntimeError as ex:
            log.debug("Could not resolve %r in %s: %s", ref, location, ex)
            return None
        return _describe_nearest_tag(clone, ref)


def _get_hash_from_checkout_target(repo_url: str, checkout_target: str) -> str:
    """Take a git checkout target (any `arg` accepted by `git checkout arg`) and return
    a commit hash.

    This method parses the output of `git ls-remote {repo_url}` to create a dictionary
    of refs and hashes, returning the hash corresponding to `checkout_target` or
    raising an error listing available branches and tags if the target is not found.

    Parameters:
    -----------
    repo_url: str
        URL pointing to a git-controlled repository
    checkout_target: str
        Any valid argument that can be supplied to `git checkout`

    Returns:
    --------
    git_hash: str
        A git commit hash associated with the checkout target

    Raises
    ------
    RuntimeError
        If git is missing, or `git ls-remote` fails and the target is not a
        commit hash.
    ValueError
        If the target is not a branch, tag or commit of the repository.
    """
    require_git()

    ls_remote_error: RuntimeError | None = None
    ls_remote = ""
    try:
        ls_remote = _run_cmd(
            f"git ls-remote {repo_url}",
            msg_pre=f"Retrieving remote refs for repository `{repo_url}`.",
            msg_post=f"Retrieved remote refs for repository `{repo_url}`.",
            msg_err=(
                f"`git ls-remote {repo_url}` failed; check the network "
                "connection and the repository URL."
            ),
            raise_on_error=True,
        )
    except RuntimeError as ex:
        ls_remote_error = ex

    # Process the output into a `reference: hash` dictionary
    ref_dict = {
        ref: has for has, ref in (line.split() for line in ls_remote.splitlines())
    }

    # If the checkout target is a valid hash, return it
    if checkout_target in ref_dict.values():
        return checkout_target

    # Otherwise, see if it is listed as a branch or tag. An annotated tag is
    # listed twice: prefer its peeled (`^{}`) commit over the tag object.
    for ref in (
        f"refs/heads/{checkout_target}",
        f"refs/tags/{checkout_target}^{{}}",
        f"refs/tags/{checkout_target}",
    ):
        if ref in ref_dict:
            return ref_dict[ref]

    # Lastly, if NOTA worked, see if the checkout target is a 7 or 40 digit hexadecimal string
    is_potential_hash = bool(re.fullmatch(r"^[0-9a-f]{7}$", checkout_target)) or bool(
        re.fullmatch(r"^[0-9a-f]{40}$", checkout_target)
    )
    if is_potential_hash:
        detail = f": {ls_remote_error}" if ls_remote_error is not None else ""
        warnings.warn(
            f"C-STAR: The checkout target {checkout_target} appears to be a commit hash, "
            f"but it is not possible to verify that this hash is a valid checkout target of {repo_url}"
            f"{detail}"
        )

        return checkout_target

    if ls_remote_error is not None:
        raise RuntimeError(
            f"Cannot resolve checkout_target {checkout_target!r} in {repo_url}: "
            f"{ls_remote_error}"
        ) from ls_remote_error

    # If the target is still not found, raise an error listing branches and tags
    branches = [
        ref.replace("refs/heads/", "")
        for ref in ref_dict
        if ref.startswith("refs/heads/")
    ]
    tags = [
        ref.replace("refs/tags/", "")
        for ref in ref_dict
        if ref.startswith("refs/tags/")
    ]

    error_message = (
        f"Supplied checkout_target ({checkout_target}) does not appear "
        f"to be a valid reference for this repository ({repo_url}).\n"
    )
    if branches:
        branch_names = "\n".join(f" - {branch}" for branch in sorted(branches))
        error_message += f"Available branches:\n{branch_names}\n"
    if tags:
        tag_names = "\n".join(f" - {tag}" for tag in sorted(tags))
        error_message += f"Available tags:\n{tag_names}\n"

    raise ValueError(error_message.strip())


def git_location_to_raw(
    repo_url: str, checkout_target: str, filename: str, subdir: str = ""
) -> str:
    """Returns a downloadable file address given information about that file in a remote repository.

    Parameters
    ----------
    repo_url: str
        The repository location
    checkout_target: str
        The tag, branch, or commit hash from which to get the file
    filename: str
        The name of the file (including extension)
    subdir: str, optional
        The subdirectory (from the repository top level) in which to find the file

    Returns
    -------
    str:
        A URL from which to retrieve the raw file directly
    """
    if "http" not in repo_url.lower():
        msg = f"Please provide a HTTP(S) address to the repository, not {repo_url}"
        raise ValueError(msg)

    repo_url = repo_url.removesuffix(".git")

    if "github.com" in repo_url:
        raw_url_base = repo_url.replace("github.com", "raw.githubusercontent.com")
        return f"{raw_url_base}/{checkout_target}/{subdir}/{filename}"
    elif "gitlab.com" in repo_url:
        return f"{repo_url}/-/raw/{checkout_target}/{subdir}/{filename}"
    elif "bitbucket.org" in repo_url:
        return f"{repo_url}/raw/{checkout_target}/{subdir}/{filename}"
    else:
        msg = f"Git service at {repo_url} unsupported. Please use Github, Gitlab, or Bitbucket addresses"
        raise ValueError(msg)
