"""Facts about the environment a run was produced in: package versions and host."""

import hashlib
import json
import logging
import typing as t
from importlib.metadata import PackageNotFoundError
from importlib.metadata import version as _pkg_version

if t.TYPE_CHECKING:
    from collections.abc import Sequence

ROMS_TOOLS: t.Final[str] = "roms-tools"
"""The distribution name of roms-tools, which a Forge blueprint may pin."""

DEFAULT_PACKAGES: t.Final[tuple[str, ...]] = ("cstar-ocean", ROMS_TOOLS)
"""The packages whose versions shape what C-Star produces."""


def package_version(name: str) -> str | None:
    """Best-effort installed version of a package, or `None` if it isn't installed.

    No git-describe step is needed: both ``cstar-ocean`` and ``roms-tools`` version
    themselves via ``setuptools_scm``, so an editable/dev checkout's installed
    version already embeds commit info (e.g. ``0.8.1.dev2+gcb931baef``). Never
    raises.

    Parameters
    ----------
    name : str
        The distribution name of the package.

    Returns
    -------
    str | None
        The installed version, or `None` when the package is not installed.
    """
    try:
        return _pkg_version(name)
    except PackageNotFoundError:
        return None


def package_versions(names: "Sequence[str]" = DEFAULT_PACKAGES) -> dict[str, str]:
    """The installed versions of a set of packages, keyed by package name.

    Parameters
    ----------
    names : Sequence[str]
        The distribution names of the packages.

    Returns
    -------
    dict[str, str]
        The version of each package that is installed
        (``{"cstar-ocean": "0.16.0", "roms-tools": "3.2.1"}``); a package that
        isn't installed is left out.
    """
    return {
        name: version
        for name in names
        if (version := package_version(name)) is not None
    }


def system_name() -> str:
    """The C-Star system this process runs on, or ``""`` when it can't be named.

    The system C-Star uses (see `cstar.system.manager.selected_system_name`), so
    `CSTAR_SYSTEM` and the generic fallback apply as they do everywhere else. Best
    effort: the name is informational metadata, never configuration, so a host
    C-Star cannot identify, or a setting that names no system, must not stop a
    record from being stamped.

    Returns
    -------
    str
        The system name, or an empty string when the host cannot be identified.
    """
    # Lazy: keeps importing this module light.
    from cstar.base.exceptions import CstarError
    from cstar.system.manager import selected_system_name

    try:
        return selected_system_name()
    except (CstarError, OSError):
        return ""


def system_spec_digest() -> str:
    """The digest of the system file this process uses, ``sha256:<hex>``, or ``""``.

    The file in effect for the system `system_name` names; its digest tells a
    user-edited or shared file apart from the bundled one of the same name. Best
    effort, like the name: empty for a context defined in code or a host C-Star
    cannot identify, and any other failure warns and is empty.

    Returns
    -------
    str
        The digest, or an empty string.
    """
    # Lazy: keeps importing this module light.
    from cstar.base.digest import SHA256_SCHEME
    from cstar.base.exceptions import CstarError
    from cstar.system.manager import selected_system_file

    try:
        system_file = selected_system_file()
    except (CstarError, OSError):
        return ""
    except Exception as ex:
        logging.getLogger(__name__).warning(
            f"Could not determine the system file in use; the record leaves its "
            f"digest empty: {ex}"
        )
        return ""
    return f"{SHA256_SCHEME}:{system_file.sha256}" if system_file else ""


HASH_RECIPE_VERSION: t.Final[int] = 2
"""The version of the recipes behind blueprint content hashes and step definition
hashes, tagged into each hash as ``bp-v<N>:`` and ``def-v<N>:``.

One version for both: a definition hash folds in a content hash, so a change to
either recipe changes definition hashes. Bump it whenever what either recipe
hashes changes, including a renamed application (`cstar.base.application_names`),
whose current name a definition hash folds in; a recorded hash whose tag differs
is then never compared with a current one (see
`cstar.base.digest.digest_scheme`). Version 1 is the untagged recipe of 0.17.0
and earlier."""


def canonical_hash(data: t.Any) -> str:
    """Fingerprint JSON-able data independent of key order.

    Parameters
    ----------
    data : Any
        The data to hash; values JSON cannot encode are hashed by their string form.

    Returns
    -------
    str
        The SHA-256 hex digest of the data's sorted-keys, compact JSON.
    """
    canonical = json.dumps(data, sort_keys=True, separators=(",", ":"), default=str)
    return hashlib.sha256(canonical.encode("utf-8")).hexdigest()
