"""DomainCatalog: manages the catalog directory structure for C-Star forge."""

from __future__ import annotations

import logging
import os
import re
import shutil
from pathlib import Path
from typing import TYPE_CHECKING, Any, ClassVar, Final
from urllib.parse import urlsplit

import fsspec
import yaml

from cstar.base.application_names import canonical_application
from cstar.base.deprecation import removal_message
from cstar.base.env import (
    BUNDLED_CATALOG_ROOT,
    ENV_CSTAR_CATALOG,
    catalog_entries,
    default_catalog_root,
    get_env_item,
    is_bundled_catalog_entry,
    is_remote_catalog_entry,
)
from cstar.base.env import is_github_catalog_url as _is_github_catalog_url
from cstar.base.exceptions import CatalogLocationError
from cstar.catalog.spec_schema import SPEC_SCHEMA_VERSIONS, read_spec
from cstar.system.migration import KEY_SV

if TYPE_CHECKING:
    from collections.abc import Iterable, Mapping

    import pandas as pd

    from cstar.applications.forge.namelist_model import BgcMode
    from cstar.catalog.outputs import BlueprintOutput
    from cstar.orchestration.models import CatalogSpecKind

logger = logging.getLogger(__name__)

_DEFAULT_CATALOG_ROOT = BUNDLED_CATALOG_ROOT

# Pre-move (cstar-forge repo) catalog location. Never written to or read from
# automatically -- only checked for a one-time hint, see ``user_catalog_root``.
_LEGACY_CATALOG_ROOT = Path.home() / "cstar-forge-data" / "catalog"

# Set once ``user_catalog_root`` has logged its legacy-location hint, so a process
# that calls it repeatedly (it has no other caching) logs the hint only once.
_legacy_catalog_hint_logged = False

# Registered application names the removed blueprint layouts implied (flat
# ``*.forge_blueprint.yaml`` = forge; flat ``B_*.yaml`` and
# ``<machine>/<name>/B_*.yaml`` = the application then called ``roms_marbl``,
# filed under its current name). The catalog stays import-light and does not
# import the applications, so these name the removed layouts only; the current
# layout takes its application from the directory name.
_FORGE = "forge"
_UCLA_ROMS = canonical_application("roms_marbl")

# The directory under the catalog root that holds one ``<Kind>/`` per spec kind.
_SPECS_SUBDIR = "specs"

# Each spec kind (its directory under ``specs/``) -> the file name, minus its
# extension, an entry has in the removed per-entry directory layout
# ``<Kind>/<name>/<File>.yaml`` at the catalog root, which the scan still
# detects. The current layout is ``specs/<Kind>/<name>.yaml``.
_SPEC_KINDS: dict[CatalogSpecKind, str] = {
    "ModelSpec": "model",
    "DomainSpec": "Domain",
    "ForcingSpec": "Forcing",
    "OutputSpec": "Output",
    "CdrSpec": "Cdr",
}

# Bundled specs that were removed, by spec kind then name. A not-found lookup
# of one appends its message, so a stale reference names the replacement
# instead of failing bare; a layer that defines the name still wins.
RETIRED_SPECS: Final[dict[str, dict[str, str]]] = {
    "OutputSpec": {
        "standard": (
            "The bundled 'standard' OutputSpec has been removed; use "
            "'daily-restarts' instead (daily ocean averages and surface fluxes, "
            "and output files that roll over at least daily)."
        ),
    },
}


def _retired_note(kind: str, name: str) -> str:
    """Return `` <message>`` when *name* is a retired *kind* spec, else ``""``."""
    message = RETIRED_SPECS.get(kind, {}).get(name)
    return f" {message}" if message else ""


def spec_entry_name(path: Path) -> str:
    """Return the catalog entry name a spec file stands for.

    That is the file's stem, except for a file in the removed
    ``<Kind>/<name>/<File>.yaml`` layout, which is named by its directory (the
    scan needs that name to detect and report the file).
    """
    if any(
        path.parent.parent.name == kind and path.stem == stem
        for kind, stem in _SPEC_KINDS.items()
    ):
        return path.parent.name
    return path.stem


def user_catalog_root() -> Path:
    """Return the root of the user-writable catalog layer.

    Deliberately home-anchored (``~/cstar/catalog`` by default -- see
    ``cstar.base.env.default_catalog_root``), NOT on the scratch file system
    ``CSTAR_DATA_HOME`` and the source-data cache may use: catalog entries are
    durable, user-registered content, not job-scoped working data, and must
    survive HPC scratch purges.

    If ``CSTAR_CATALOG`` (C-Star's registered env var, see ``cstar.base.env``)
    is set and non-empty, its first entry is used instead (expanded and
    resolved). Does not create the directory.

    Raises ``ValueError`` when that entry is the bundled catalog (``local``) or a
    URL: neither is a directory you can write to.
    """
    entries = catalog_entries()
    if entries:
        first = entries[0]
        if is_bundled_catalog_entry(first):
            raise CatalogLocationError(
                f"{ENV_CSTAR_CATALOG}: the bundled catalog ('local') is read-only "
                "and cannot be the writable top layer; list it after your own "
                "catalog root instead (e.g. '/path/to/mine:local')."
            )
        if is_remote_catalog_entry(first):
            raise CatalogLocationError(
                f"{ENV_CSTAR_CATALOG}: the first entry, {first.strip()}, is a URL; "
                "a remote catalog is read-only and cannot be the writable top "
                "layer. List it after your own catalog root instead (e.g. "
                f"'/path/to/mine{os.pathsep}{first.strip()}')."
            )
        return Path(first).expanduser().resolve()

    root = (
        Path(default_catalog_root(get_env_item(ENV_CSTAR_CATALOG)))
        .expanduser()
        .resolve()
    )
    global _legacy_catalog_hint_logged
    if (
        not _legacy_catalog_hint_logged
        and ENV_CSTAR_CATALOG not in os.environ
        and not root.exists()
        and _LEGACY_CATALOG_ROOT.exists()
    ):
        logger.info(
            "No catalog found at %s (the default location). A catalog from a "
            "previous cstar-forge install exists at %s -- it is not used "
            "automatically; move it to %s, or set %s to point at it.",
            root,
            _LEGACY_CATALOG_ROOT,
            root,
            ENV_CSTAR_CATALOG,
        )
        _legacy_catalog_hint_logged = True
    return root


def _extract_model_and_grid(
    ucla_roms_blueprint_name: str, model_names: list[str]
) -> tuple[str | None, str | None]:
    """Extract (model_name, grid_name) from a blueprint name.

    Strips a trailing _NNprocs suffix, then tries to match against *model_names*
    (longest first). Falls back to splitting on the last underscore. Shared by
    ``DomainCatalog`` (its own models) and ``LayeredCatalog`` (union of layers).
    """
    if not ucla_roms_blueprint_name:
        return None, None
    name = re.sub(r"_\d+procs$", "", ucla_roms_blueprint_name)
    for model_name in sorted(model_names, key=len, reverse=True):
        if name.startswith(model_name + "_"):
            return model_name, name[len(model_name) + 1 :]
    parts = name.rsplit("_", 1)
    if len(parts) == 2:
        return parts[0], parts[1]
    return None, None


def _parse_github_catalog_url(url: str) -> tuple[str, str, str, Path]:
    """Parse a GitHub URL into ``(org, repo, branch, path_within_repo)``."""
    raw = url.strip().rstrip("/")
    # the scheme and host in any case, as `is_github_catalog_url` accepts them
    lowered = raw.casefold()
    if lowered.startswith("git@github.com:"):
        path = raw[len("git@github.com:") :]
    elif (host := lowered.find("github.com/")) >= 0:
        path = raw[host + len("github.com/") :]
    else:
        raise CatalogLocationError(f"Not a GitHub catalog URL: {url!r}")

    path = path.removesuffix(".git")

    parts = [p for p in path.split("/") if p]
    if len(parts) < 2:
        raise CatalogLocationError(
            f"Could not parse GitHub org/repo from catalog_root {url!r}. "
            "Expected https://github.com/<org>/<repo>[/path/...]."
        )

    org_name, repo_name = parts[0], parts[1]
    rest = parts[2:]
    branch = "main"
    if rest and rest[0] in ("tree", "blob"):
        if len(rest) >= 2:
            branch = rest[1]
        rest = rest[2:]  # drop tree|blob and branch name

    repo_path = Path(*rest) if rest else Path(".")
    return org_name, repo_name, branch, repo_path


def _parse_http_catalog_url(url: str) -> tuple[str, Path]:
    """Parse an http(s) URL into ``(origin, path_on_server)``.

    The origin is ``scheme://host[:port]``, which the store's file system is rooted
    at, as a GitHub store's is rooted at the repository; the catalog root is the
    path below it. A whole URL cannot be a `Path`, which would collapse its ``//``.

    Raises ``ValueError`` for a URL with no host, or with a query or fragment,
    which the store could not send with each file it downloads.
    """
    parts = urlsplit(url.strip())
    if not parts.hostname:
        raise CatalogLocationError(f"The catalog URL {url.strip()!r} names no host.")
    if parts.query or parts.fragment:
        raise CatalogLocationError(
            f"The catalog URL {url.strip()!r} has a query or fragment; a catalog "
            "URL is the address of the catalog's directory, without '?' or '#'."
        )
    return f"{parts.scheme}://{parts.netloc}", Path(parts.path.strip("/"))


def _yaml_files(files: Iterable[Path]) -> list[Path]:
    """Return the ``.yaml``/``.yml`` *files*, ``.yaml`` winning when a stem has both
    (as ``DomainCatalog._fs_glob_dual`` does).
    """
    by_stem: dict[Path, Path] = {}
    for f in sorted(files, key=lambda f: f.suffix != ".yaml"):
        if f.suffix in (".yaml", ".yml"):
            by_stem.setdefault(f.parent / f.stem, f)
    return sorted(by_stem.values())


class DomainCatalog:
    """C-Star DomainCatalog manages the hierarchical system of validated/registered "domains."

    The DomainCatalog holds, inside a folder called 'catalog', models and model domains
    that together describe "validated" C-Star model solutions.

    The base of a given catalog (self.catalog_root) is the *inner* catalog directory that
    directly contains the subdirectories below. It can be a local path or a remote URL;
    file access is mediated by fsspec for portability.

    Catalog structure (one file per entry, named for the entry)::

        catalog/
        ├── specs/
        │   ├── ModelSpec/
        │   │   └── roms-marbl-0.18-default.yaml   (code + model_settings)
        │   ├── DomainSpec/
        │   │   ├── ccs-12km.yaml
        │   │   └── PAC_2fth_deg.yaml
        │   ├── ForcingSpec/<name>.yaml
        │   ├── OutputSpec/<name>.yaml
        │   └── CdrSpec/<name>.yaml
        ├── Blueprints/  (alias: blueprints/)
        │   └── <application>/<blueprint-name>.yaml
        └── Observations/

    Parameters
    ----------
    catalog_root : str or Path or None
        Root of the catalog (inner directory containing specs/, blueprints/, etc.).
        Defaults to the package-bundled catalog at ``cstar/catalog/bundled``.
        Pass a GitHub or http(s) URL string for a remote, read-only catalog.
    read_only : bool
        Mark this store non-writable. Non-local stores (remote/github/http)
        are always treated as read-only regardless of this flag.
    label : str or None
        Human-readable name for this store, used in error messages and by
        ``LayeredCatalog``. Defaults to ``"bundled"`` for the packaged catalog
        root, the URL for a remote store, else ``str(catalog_root)``.
    allow_legacy_layout : bool
        Record the files of a removed layout (for ``legacy_specs`` and
        ``legacy_blueprints``) instead of refusing the catalog. Such files are
        never served. For ``cstar admin migrate-catalog`` only, which has to
        load the catalog it is about to repair.

    Raises
    ------
    CatalogLocationError
        If the catalog holds a spec or blueprint in a layout removed in 0.20.0
        (specs outside ``specs/``; flat, per-machine or earlier-application-name
        blueprints) and ``allow_legacy_layout`` is false.
    """

    def __init__(
        self,
        catalog_root: str | Path | None = None,
        initialize_catalog_from: str | Path | None = None,
        initialize_catalog_clobber: bool = False,
        suppress_validation: bool = False,
        github_token: str | None = None,
        *,
        read_only: bool = False,
        label: str | None = None,
        allow_legacy_layout: bool = False,
    ) -> None:
        self._allow_legacy_layout = allow_legacy_layout
        _using_default = catalog_root is None
        # Where a remote store's files are downloaded from (`_remote_file_url`).
        self._url_base = ""

        if catalog_root is None:
            self.catalog_root: Path = _DEFAULT_CATALOG_ROOT
            self._fs = fsspec.filesystem("file")
        elif isinstance(catalog_root, Path):
            expanded = catalog_root.expanduser()
            self.catalog_root = (
                expanded.resolve() if not expanded.is_absolute() else expanded
            )
            self._fs = fsspec.filesystem("file")
        elif isinstance(catalog_root, str):
            if is_bundled_catalog_entry(catalog_root):
                self.catalog_root = _DEFAULT_CATALOG_ROOT
                self._fs = fsspec.filesystem("file")
            elif _is_github_catalog_url(catalog_root):
                import os

                org_name, repo_name, branch, repo_path = _parse_github_catalog_url(
                    catalog_root
                )
                token = github_token or os.environ.get("GITHUB_TOKEN")
                gh_kwargs: dict[str, Any] = dict(
                    org=org_name, repo=repo_name, sha=branch
                )
                if token:
                    gh_kwargs["username"] = "x-access-token"
                    gh_kwargs["token"] = token
                self._fs = fsspec.filesystem("github", **gh_kwargs)
                self._url_base = (
                    f"https://raw.githubusercontent.com/{org_name}/{repo_name}/{branch}"
                )
                self.catalog_root = repo_path
            elif is_remote_catalog_entry(catalog_root):
                origin, server_path = _parse_http_catalog_url(catalog_root)
                self._fs = fsspec.filesystem(
                    "dir", path=origin, fs=fsspec.filesystem("http")
                )
                self._url_base = origin
                self.catalog_root = server_path
            else:
                self.catalog_root = Path(catalog_root).expanduser().resolve()
                self._fs = fsspec.filesystem("file")
        else:
            raise ValueError(
                f"catalog_root must be a Path, str, or None; got {type(catalog_root)}"
            )

        # Non-local stores (remote/github/http) are never writable, no matter
        # what the caller asked for.
        _root_is_bundled = self._is_local and (
            self.catalog_root.resolve() == _DEFAULT_CATALOG_ROOT.resolve()
        )
        # The packaged catalog lives inside the installed package (site-packages
        # on a real install): never writable through the API, no matter what the
        # caller asked for -- user work must not land somewhere an upgrade wipes.
        self.read_only = bool(read_only) or not self._is_local or _root_is_bundled
        if label is not None:
            self.label = label
        elif _root_is_bundled:
            self.label = "bundled"
        elif self._is_local:
            self.label = str(self.catalog_root)
        else:  # a remote store is known by its URL, not by its path on the server
            self.label = str(catalog_root).strip()

        # Merge catalog skeleton from a source catalog before scanning.
        if initialize_catalog_from is not None:
            self._initialize_from(
                initialize_catalog_from, clobber=initialize_catalog_clobber
            )

        # Internal registries
        # kind -> entry name -> spec file
        self._specs: dict[CatalogSpecKind, dict[str, Path]] = {}
        # kind -> ((name, file) found in a removed layout, (name, file) found
        # there whose name an earlier form already has)
        self._legacy_specs: dict[
            CatalogSpecKind, tuple[list[tuple[str, Path]], list[tuple[str, Path]]]
        ] = {}
        self._archived_model_names: list[str] | None = None
        self._model_applications: dict[str, str] | None = None
        # application -> entry name -> blueprints/<application>/<name>.yaml file
        self._blueprints: dict[str, dict[str, Path]] = {}
        # (application, name, file) for entries found in a removed layout
        self._legacy_blueprints: list[tuple[str, str, Path]] = []

        for kind in _SPEC_KINDS:
            self._scan_specs(kind)
        self._scan_blueprints()
        self._refuse_legacy_layout()

        # Validate non-default catalogs that weren't just initialized.
        if (
            not _using_default
            and initialize_catalog_from is None
            and not suppress_validation
        ):
            self._validate_catalog()

    # ------------------------------------------------------------------
    # Filesystem helpers (local vs. remote)
    # ------------------------------------------------------------------

    @property
    def _is_local(self) -> bool:
        return getattr(self._fs, "protocol", "file") in (
            "file",
            "local",
            ("file", "local"),
        )

    def _fs_exists(self, path: Path) -> bool:
        return path.exists() if self._is_local else self._fs.exists(str(path))

    def _fs_isdir(self, path: Path) -> bool:
        return path.is_dir() if self._is_local else self._fs.isdir(str(path))

    def _fs_glob(self, directory: Path, pattern: str) -> list[Path]:
        if self._is_local:
            return list(directory.glob(pattern))
        return [Path(f) for f in self._fs.glob(str(directory / pattern))]

    def _fs_glob_dual(self, directory: Path, stem_pattern: str) -> list[Path]:
        """Glob *stem_pattern* (no extension, e.g. ``"*"`` or ``"*/model"``) matching
        both ``.yaml`` and ``.yml`` files. New catalog entries are always written as
        ``.yaml``; this keeps existing on-disk ``.yml`` catalogs/blueprints (outside
        the repo, e.g. a user's scratch catalog) discoverable without regeneration.
        ``.yaml`` wins if both exist for the same stem.
        """
        yml_matches = {
            p.parent / p.stem: p
            for p in self._fs_glob(directory, f"{stem_pattern}.yml")
        }
        yaml_matches = {
            p.parent / p.stem: p
            for p in self._fs_glob(directory, f"{stem_pattern}.yaml")
        }
        return sorted({**yml_matches, **yaml_matches}.values())

    def _fs_iterdir(self, path: Path) -> list[Path]:
        if self._is_local:
            return list(path.iterdir())
        return [Path(f) for f in self._fs.ls(str(path), detail=False)]

    def _fs_iterdir_dirs(self, path: Path) -> list[Path]:
        """Return only subdirectories. For remote fs, uses a single detail=True ls call."""
        if self._is_local:
            return [p for p in path.iterdir() if p.is_dir()]
        entries = self._fs.ls(str(path), detail=True)
        return [Path(e["name"]) for e in entries if e.get("type") == "directory"]

    def _fs_list(self, path: Path) -> tuple[list[Path], list[Path]]:
        """Return the (sorted) non-hidden ``(directories, files)`` of *path*.

        One ``iterdir`` locally, one ``ls(detail=True)`` remotely; names
        starting with ``.`` (``.ipynb_checkpoints``, dotfiles) are left out.
        """
        dirs: list[Path] = []
        files: list[Path] = []
        if self._is_local:
            for p in path.iterdir():
                if not p.name.startswith("."):
                    (dirs if p.is_dir() else files).append(p)
        else:
            for e in self._fs.ls(str(path), detail=True):
                p = Path(e["name"])
                if not p.name.startswith("."):
                    (dirs if e.get("type") == "directory" else files).append(p)
        return sorted(dirs), sorted(files)

    def _fs_open(self, path: Path):
        if self._is_local:
            return path.open("r")
        return self._fs.open(str(path), "r")

    def _resolve_stem_file(self, directory: Path, stem: str) -> Path:
        """Resolve ``directory/{stem}.yaml`` or ``directory/{stem}.yml``, preferring
        ``.yaml``. Falls back to the ``.yaml`` path (even if absent) so callers get a
        sensible path to report in a "not found" error or to write a fresh file to.
        """
        yaml_path = directory / f"{stem}.yaml"
        if self._fs_exists(yaml_path):
            return yaml_path
        yml_path = directory / f"{stem}.yml"
        if self._fs_exists(yml_path):
            return yml_path
        return yaml_path

    def _remote_file_url(self, path: Path) -> str:
        """Return the URL a file of a remote store is downloaded from.

        A GitHub file's is on raw.githubusercontent.com; an http store's is the
        server's own.
        """
        return f"{self._url_base}/{path.as_posix()}"

    # ------------------------------------------------------------------
    # Scanning
    # ------------------------------------------------------------------

    def _scan_specs(self, kind: CatalogSpecKind) -> None:
        """Scan ``specs/<kind>/`` for spec files.

        An entry is ``specs/<kind>/<name>.yaml`` (or ``.yml``; ``.yaml`` wins
        when a name has both). Two removed forms at the catalog root are
        detected, recorded in ``_legacy_specs`` and never served:
        ``<kind>/<name>.yaml`` and the per-entry directory
        ``<kind>/<name>/<File>.yaml`` (``File`` from ``_SPEC_KINDS``), in that
        order of precedence. A removed-form file whose name an earlier form
        already has is recorded apart, so the refusal and the migration report
        it. Hidden names (``.ipynb_checkpoints``, dotfiles) are skipped.
        """
        entries: dict[str, Path] = {}
        seen: set[str] = set()
        found: list[tuple[str, Path]] = []
        ignored: list[tuple[str, Path]] = []
        legacy_dir = self.catalog_root / kind
        forms = (
            (self.specs_dir / kind, "*", False),
            (legacy_dir, "*", True),
            (legacy_dir, f"*/{_SPEC_KINDS[kind]}", True),
        )
        # Each form is read on its own, so one that cannot be listed (a remote
        # catalog without the directory) does not hide the others.
        for directory, pattern, legacy in forms:
            try:
                files = self._fs_glob_dual(directory, pattern)
            except Exception as exc:
                logger.warning("Failed to scan %s: %s", directory, exc)
                continue
            for f in files:
                name = spec_entry_name(f)
                if name.startswith("."):
                    continue
                if name in seen:
                    if legacy:
                        ignored.append((name, f))
                    continue
                seen.add(name)
                if legacy:
                    found.append((name, f))
                else:
                    entries[name] = f
        self._specs[kind] = entries
        self._legacy_specs[kind] = (found, ignored)
        if kind == "ModelSpec":
            self._archived_model_names = None
            self._model_applications = None

    def _refuse_legacy_layout(self) -> None:
        """Raise ``CatalogLocationError`` if the scans found a file in a removed layout.

        Detection stays so that such a file is reported with the way out
        instead of vanishing from listings. ``allow_legacy_layout`` skips the
        refusal.
        """
        if self._allow_legacy_layout:
            return
        specs = self.legacy_specs
        blueprints = self.legacy_blueprints
        if not (specs or blueprints):
            return
        # A file whose name the current layout already has stays where it is
        # when migrating: the user moves or deletes it by hand.
        current_specs = {
            (kind, name) for kind, names in self._specs.items() for name in names
        }
        current_blueprints = {
            (app, name) for app, names in self._blueprints.items() for name in names
        }
        spec_note = " (same name as a spec in specs/: move or delete it by hand)"
        bp_note = (
            " (same name as a blueprint in blueprints/: move or delete it by hand)"
        )

        def relative(path: Path) -> str:
            try:
                return str(Path(path).relative_to(self.catalog_root))
            except ValueError:
                return str(path)

        listing = [
            relative(path) + (spec_note if (kind, name) in current_specs else "")
            for kind, name, path in specs
        ] + [
            relative(path) + (bp_note if (app, name) in current_blueprints else "")
            for app, name, path in blueprints
        ]
        layout = "specs/<Kind>/<name>.yaml and blueprints/<application>/<name>.yaml"
        # The way out comes first and the file list last: readers stop at the list.
        if self._is_local:
            # Not `removal_message`: its "use ... instead" reads oddly for a
            # command that updates the catalog in place.
            refusal = (
                "The old catalog file layout was removed in cstar-ocean 0.20.0; "
                f"use `cstar admin migrate-catalog {self.catalog_root}` to update "
                f"your catalog. It moves the files to {layout}."
            )
        else:
            refusal = removal_message(
                f"The old file layout of catalog {self.label}",
                f"{layout} (the owner of this catalog can move the files with "
                "`cstar admin migrate-catalog`)",
                removed_in="0.20.0",
            )
        raise CatalogLocationError(
            f"{refusal} Files in the old layout: {', '.join(listing)}."
        )

    def _scan_blueprints(self) -> None:
        """Scan blueprints/ (and Blueprints/) for blueprint files.

        The layout is ``blueprints/<application>/<name>.yaml``: the directory
        is the registered application name, the file (minus its final
        ``.yaml``/``.yml``) the entry name. Four removed forms are detected,
        recorded in ``legacy_blueprints`` and never served: flat
        ``<name>.forge_blueprint.yaml`` (forge), flat ``B_<name>.yaml`` and
        ``<machine>/<name>/B_*.yaml`` (ucla_roms), and
        ``roms_marbl/<name>.yaml`` (ucla_roms, under the application's earlier
        name).

        A subdirectory of ``blueprints/`` holding subdirectories is a removed
        machine directory; any other is an application directory. Hidden names
        are skipped. Among removed forms a flat file wins over one in a directory,
        and of two directories the first by name does. A removed-form file whose
        name the current layout or a winning removed-form file already has is
        recorded after the winners, so the refusal and the migration report it. Each directory is
        listed once and a failure in one directory is logged without abandoning
        its siblings.
        """
        current: dict[str, dict[str, Path]] = {}
        legacy: list[tuple[str, str, Path]] = []
        scanned: list[Path] = []
        for subdir_name in ("blueprints", "Blueprints"):
            bp_root = self.catalog_root / subdir_name
            if not self._fs_exists(bp_root):
                continue
            # `Blueprints/` aliases `blueprints/` on a case-insensitive file system
            if self._is_local and any(bp_root.samefile(r) for r in scanned):
                continue
            scanned.append(bp_root)
            try:
                dirs, files = self._fs_list(bp_root)
            except Exception as exc:
                logger.warning(
                    "Failed to scan blueprints under %s: %s", subdir_name, exc
                )
                continue
            for f in _yaml_files(files):
                if f.stem.endswith(".forge_blueprint"):
                    name = f.stem.removesuffix(".forge_blueprint")
                    application = _FORGE
                elif f.stem.startswith("B_"):
                    name = f.stem.removeprefix("B_")
                    application = _UCLA_ROMS
                else:
                    continue
                if name:
                    legacy.append((application, name, f))
            for app_dir in dirs:
                try:
                    self._scan_blueprint_dir(app_dir, current, legacy)
                except Exception as exc:
                    logger.warning(
                        "Failed to scan blueprints under %s: %s", app_dir, exc
                    )

        self._blueprints = {app: dict(entries) for app, entries in current.items()}
        claimed: set[tuple[str, str]] = set()
        winners: list[tuple[str, str, Path]] = []
        losers: list[tuple[str, str, Path]] = []
        for application, name, path in legacy:
            # A name the current layout (or an earlier removed-form file) has
            # already taken: recorded after the winners, so migrate-catalog
            # reports it as a collision and leaves it in place.
            if name in current.get(application, {}) or (application, name) in claimed:
                losers.append((application, name, path))
            else:
                claimed.add((application, name))
                winners.append((application, name, path))
        self._legacy_blueprints = [*winners, *losers]

    def _scan_blueprint_dir(
        self,
        directory: Path,
        current: dict[str, dict[str, Path]],
        legacy: list[tuple[str, str, Path]],
    ) -> None:
        """Classify one ``blueprints/<dir>/`` and record its entries.

        A directory with subdirectories is a removed ``<machine>/`` of
        ``<name>/B_*.yaml`` directories (files sitting directly in it are
        ignored); any other is an application directory. One named for an
        application's earlier name is removed too: its entries are recorded as
        the current application's.
        """
        subdirs, files = self._fs_list(directory)
        if not subdirs:
            application = canonical_application(directory.name)
            entries = [(f.name.removesuffix(f.suffix), f) for f in _yaml_files(files)]
            if application != directory.name:  # an earlier name: a removed form
                legacy.extend((application, name, f) for name, f in entries)
                return
            for name, f in entries:
                current.setdefault(application, {}).setdefault(name, f)
            return
        if files:
            logger.debug(
                "Ignoring files in legacy machine directory %s: %s",
                directory,
                ", ".join(f.name for f in files),
            )
        for bp_dir in subdirs:
            try:
                found = [
                    f
                    for f in _yaml_files(self._fs_list(bp_dir)[1])
                    if f.name.startswith("B_")
                ]
            except Exception as exc:
                logger.warning("Failed to scan blueprints under %s: %s", bp_dir, exc)
                continue
            if len(found) == 1:
                legacy.append((_UCLA_ROMS, bp_dir.name, found[0]))
            else:
                legacy.extend((_UCLA_ROMS, f.stem.removeprefix("B_"), f) for f in found)

    # ------------------------------------------------------------------
    # Initialization helpers
    # ------------------------------------------------------------------

    def _initialize_from(self, source: str | Path, clobber: bool = False) -> None:
        """Merge the ``specs/`` tree of a source catalog into self.catalog_root.

        Files that do not already exist at the destination are always copied.
        Files that exist at both source and destination are "conflicts":
        - ``clobber=True``: overwrite conflicts silently.
        - ``clobber=False``: raise ``ValueError`` listing all conflicts and
          suggest re-running with ``initialize_catalog_clobber=True``.

        Parameters
        ----------
        source : str or Path
            Inner catalog directory to merge from, or ``'local'`` to use the
            package-bundled catalog (``cstar/catalog/bundled``).
        clobber : bool
            Whether to overwrite conflicting destination files.
        """
        if isinstance(source, str) and source.strip().lower() == "local":
            src_root = _DEFAULT_CATALOG_ROOT
        else:
            src_root = Path(source).expanduser().resolve()

        self.catalog_root.mkdir(parents=True, exist_ok=True)

        # Collect all source files and map each to its destination path.
        src_specs = src_root / _SPECS_SUBDIR
        pairs: list[tuple[Path, Path]] = []
        for kind in _SPEC_KINDS:
            src_sub = src_specs / kind
            if not src_sub.exists():
                continue
            for src_file in sorted(src_sub.rglob("*")):
                if src_file.is_file():
                    rel = src_file.relative_to(src_specs)
                    pairs.append((src_file, self.specs_dir / rel))

        # Detect conflicts before writing anything.
        if not clobber:
            conflicts = [dst for _, dst in pairs if dst.exists()]
            if conflicts:
                conflict_list = "\n".join(f"  {c}" for c in conflicts)
                raise ValueError(
                    f"Catalog merge conflict: the following files already exist "
                    f"in '{self.catalog_root}' and would be overwritten:\n"
                    f"{conflict_list}\n\n"
                    f"To overwrite conflicting files, use "
                    f"initialize_catalog_clobber=True."
                )

        # Perform the merge.
        for src_file, dst_file in pairs:
            dst_file.parent.mkdir(parents=True, exist_ok=True)
            shutil.copy2(src_file, dst_file)

    def _validate_catalog(self) -> None:
        """Raise ValueError if the catalog has no ModelSpec entry.

        Only called for non-default catalog roots that were not just initialized.
        Uses the already-populated registry so remote filesystems work.
        """
        if not self._specs["ModelSpec"]:
            raise ValueError(
                f"No valid catalog found at '{self.catalog_root}'. "
                f"Missing: specs/ModelSpec/ (with at least one <name>.yaml).\n"
                f"To initialize from the built-in package catalog run:\n"
                f"    DomainCatalog(catalog_root=..., initialize_catalog_from='local')\n"
                f"Or pass initialize_catalog_from=<inner-catalog-path> to copy from "
                f"another existing catalog."
            )

    # ------------------------------------------------------------------
    # Properties
    # ------------------------------------------------------------------

    @property
    def model_names(self) -> list[str]:
        """Return a sorted list of available model names."""
        return sorted(self._specs["ModelSpec"])

    @property
    def archived_model_names(self) -> list[str]:
        """Return a sorted list of model names whose spec is marked archived.

        Read lazily on first access (a GitHub-backed catalog pays one fetch per
        spec) and cached until the next model scan. An unreadable spec counts
        as not archived, so it still fails loudly when selected.
        """
        if self._archived_model_names is None:
            archived = []
            for name in self.model_names:
                try:
                    if self.load_model_spec(name).archived:
                        archived.append(name)
                except Exception as exc:
                    logger.debug("Could not read model spec '%s': %s", name, exc)
            self._archived_model_names = archived
        return list(self._archived_model_names)

    @property
    def model_applications(self) -> dict[str, str]:
        """Return each model name's ``application`` (``ucla_roms`` or ``ucla_roms_gpu``).

        Read like :attr:`archived_model_names`: lazily, one spec read per model,
        cached until the next model scan. A spec that declares no application has
        ``ModelSpec``'s default; an unreadable spec is left out, so it still fails
        loudly when selected.
        """
        if self._model_applications is None:
            applications = {}
            for name in self.model_names:
                try:
                    applications[name] = self.load_model_spec(name).application
                except Exception as exc:
                    logger.debug("Could not read model spec '%s': %s", name, exc)
            self._model_applications = applications
        return dict(self._model_applications)

    @property
    def domain_names(self) -> list[str]:
        """Return a sorted list of available domain names."""
        return sorted(self._specs["DomainSpec"])

    @property
    def forcing_names(self) -> list[str]:
        """Return a sorted list of available forcing-spec names."""
        return sorted(self._specs["ForcingSpec"])

    @property
    def output_names(self) -> list[str]:
        """Return a sorted list of available output-spec names."""
        return sorted(self._specs["OutputSpec"])

    @property
    def cdr_names(self) -> list[str]:
        """Return a sorted list of available CDR-spec names."""
        return sorted(self._specs["CdrSpec"])

    @property
    def blueprint_applications(self) -> list[str]:
        """Return a sorted list of applications that have blueprint entries."""
        return sorted(self._blueprints)

    def blueprint_names(self, application: str) -> list[str]:
        """Return a sorted list of blueprint entry names for *application*.

        An earlier name of an application is read as its current name. Empty
        for an application with no entries.
        """
        return sorted(self._blueprints.get(canonical_application(application), {}))

    @property
    def legacy_blueprints(self) -> list[tuple[str, str, Path]]:
        """Return ``(application, name, path)`` for each blueprint found in a removed layout.

        These are detected and never served; ``cstar admin migrate-catalog``
        moves them.
        """
        return list(self._legacy_blueprints)

    @property
    def legacy_specs(self) -> list[tuple[CatalogSpecKind, str, Path]]:
        """Return ``(kind, name, path)`` for each spec found outside ``specs/``
        (``<Kind>/<name>.yaml`` or ``<Kind>/<name>/<File>.yaml`` at the catalog
        root), never served: first those whose name no earlier form has, then
        those whose name an earlier form already has.
        """
        found = [
            (kind, name, path)
            for kind, (entries, _) in self._legacy_specs.items()
            for name, path in entries
        ]
        ignored = [
            (kind, name, path)
            for kind, (_, entries) in self._legacy_specs.items()
            for name, path in entries
        ]
        return [*found, *ignored]

    @property
    def ucla_roms_blueprint_names(self) -> list[str]:
        """Return ``blueprint_names("ucla_roms")``."""
        return self.blueprint_names(_UCLA_ROMS)

    @property
    def forge_blueprint_names(self) -> list[str]:
        """Return ``blueprint_names("forge")``."""
        return self.blueprint_names(_FORGE)

    @property
    def specs_dir(self) -> Path:
        """Path to the specs directory (catalog_root/specs), one ``<Kind>/`` per kind."""
        return self.catalog_root / _SPECS_SUBDIR

    @property
    def blueprints_dir(self) -> Path:
        """Path to the blueprints directory (catalog_root/blueprints)."""
        return self.catalog_root / "blueprints"

    @property
    def workplans_dir(self) -> Path:
        """Path to the workplans directory (catalog_root/workplans)."""
        return self.catalog_root / "workplans"

    # ------------------------------------------------------------------
    # Path helpers (used by ForgeExecutor)
    # ------------------------------------------------------------------
    def tree(self) -> None:
        """Print the tree of the catalog."""
        try:
            print(self._fs.tree(str(self.catalog_root)))
        except (AttributeError, NotImplementedError):
            # fsspec GitHub FS has no tree(); fall back to find()
            entries = self._fs.find(str(self.catalog_root))
            print("\n".join(entries))

    # ------------------------------------------------------------------
    # Path accessors (raise KeyError if not found)
    # ------------------------------------------------------------------

    def spec_paths(self, kind: CatalogSpecKind) -> dict[str, Path]:
        """Return the spec file of every *kind* entry, by name."""
        return dict(self._specs[kind])

    def model_path(self, model_name: str) -> Path:
        """Return the spec file of a named model."""
        if model_name not in self._specs["ModelSpec"]:
            raise KeyError(
                f"Model '{model_name}' not found in catalog at {self.catalog_root}. "
                f"Available models: {self.model_names}"
            )
        return self._specs["ModelSpec"][model_name]

    def domain_path(self, domain_name: str) -> Path:
        """Return the spec file of a named domain."""
        if domain_name not in self._specs["DomainSpec"]:
            raise KeyError(
                f"Domain '{domain_name}' not found in catalog at {self.catalog_root}. "
                f"Available domains: {self.domain_names}"
            )
        return self._specs["DomainSpec"][domain_name]

    def blueprint_path(self, application: str, name: str) -> Path:
        """Return the blueprint file for *name* under *application*.

        An earlier name of an application is read as its current name.
        """
        application = canonical_application(application)
        entries = self._blueprints.get(application, {})
        if name not in entries:
            raise KeyError(
                f"Blueprint '{name}' for application '{application}' not found in "
                f"catalog at {self.catalog_root}. "
                f"Available: {', '.join(sorted(entries)) or '(none)'}"
            )
        return entries[name]

    def blueprint_dir(self, application: str) -> Path:
        """Return where *application*'s blueprint files live (not created).

        An earlier name of an application is read as its current name: new files
        belong in the current layout.
        """
        return self.blueprints_dir / canonical_application(application)

    def ucla_roms_blueprint_path(self, ucla_roms_blueprint_name: str) -> Path:
        """Return ``blueprint_path("ucla_roms", name)``."""
        return self.blueprint_path(_UCLA_ROMS, ucla_roms_blueprint_name)

    def forge_blueprint_path(self, forge_blueprint_name: str) -> Path:
        """Return ``blueprint_path("forge", name)``."""
        return self.blueprint_path(_FORGE, forge_blueprint_name)

    # ------------------------------------------------------------------
    # Data accessors (return dicts at the current schema)
    # ------------------------------------------------------------------

    def _spec_data(self, kind: CatalogSpecKind, name: str) -> dict:
        """Return a *kind* entry's content at the current schema (`read_spec`)."""
        if name not in self._specs[kind]:
            raise KeyError(
                f"{kind} '{name}' not found in catalog at {self.catalog_root}. "
                f"Available: {', '.join(sorted(self._specs[kind])) or '(none)'}"
                f"{_retired_note(kind, name)}"
            )
        path = self._specs[kind][name]
        with self._fs_open(path) as f:
            data = yaml.safe_load(f) or {}
        if kind == "ModelSpec":
            from cstar.applications.forge.models import read_model_spec

            return read_model_spec(data, name, path)
        return read_spec(kind, data, path)

    def model_data(self, model_name: str) -> dict:
        """Return the data dict of a named model, at the current ModelSpec schema."""
        return self._spec_data("ModelSpec", model_name)

    def domain_data(self, domain_name: str) -> dict:
        """Return the data dict of a named domain, at the current DomainSpec schema."""
        return self._spec_data("DomainSpec", domain_name)

    def forcing_data(self, forcing_name: str) -> dict:
        """Return the data dict of a named forcing spec, at the current schema."""
        return self._spec_data("ForcingSpec", forcing_name)

    def output_data(self, output_name: str) -> dict:
        """Return the data dict of a named output spec, at the current schema."""
        data = self._spec_data("OutputSpec", output_name)
        data.pop("description", None)
        return data

    def cdr_data(self, cdr_name: str) -> dict:
        """Return the data dict of a named CDR spec, at the current schema."""
        return self._spec_data("CdrSpec", cdr_name)

    # ------------------------------------------------------------------
    # Sketch-compatible accessor methods (name or index)
    # ------------------------------------------------------------------

    def domain(self, domain_id: str | int) -> dict:
        """Return a domain spec dict by name (str) or index (int).

        Parameters
        ----------
        domain_id : str or int
            Domain name or zero-based index into domain_names.

        Returns
        -------
        dict
            Parsed DomainSpec content.
        """
        if isinstance(domain_id, str):
            return self.domain_data(domain_id)
        elif isinstance(domain_id, int):
            return self.domain_data(self.domain_names[domain_id])
        else:
            raise ValueError(f"domain_id must be str or int, got {type(domain_id)}")

    def model(self, model_id: str | int) -> dict:
        """Return a model spec dict by name (str) or index (int).

        Parameters
        ----------
        model_id : str or int
            Model name or zero-based index into model_names.

        Returns
        -------
        dict
            Parsed model YAML content.
        """
        if isinstance(model_id, str):
            return self.model_data(model_id)
        elif isinstance(model_id, int):
            return self.model_data(self.model_names[model_id])
        else:
            raise ValueError(f"model_id must be str or int, got {type(model_id)}")

    def ucla_roms_blueprint(self, ucla_roms_blueprint_id: str | int) -> Path:
        """Return a ucla_roms blueprint file Path by name (str) or index (int).

        Parameters
        ----------
        ucla_roms_blueprint_id : str or int
            Blueprint name or zero-based index into ucla_roms_blueprint_names.
        """
        if isinstance(ucla_roms_blueprint_id, str):
            return self.ucla_roms_blueprint_path(ucla_roms_blueprint_id)
        elif isinstance(ucla_roms_blueprint_id, int):
            return self.ucla_roms_blueprint_path(
                self.ucla_roms_blueprint_names[ucla_roms_blueprint_id]
            )
        else:
            raise ValueError(
                f"ucla_roms_blueprint_id must be str or int, got {type(ucla_roms_blueprint_id)}"
            )

    # ------------------------------------------------------------------
    # Model/spec loading
    # ------------------------------------------------------------------

    def load_model_spec(self, model_name: str) -> Any:
        """Load and return a parsed ModelSpec for the named model.

        Parameters
        ----------
        model_name : str
            Name of the model (must exist in specs/ModelSpec/).

        Returns
        -------
        ModelSpec
            Parsed Pydantic ModelSpec instance.
        """
        from cstar.applications.forge.models import load_models_yaml

        path = self.model_path(model_name)
        return load_models_yaml(path, model_name)

    # ------------------------------------------------------------------
    # Registration / mutation methods
    # ------------------------------------------------------------------

    def _check_writable(self) -> None:
        """Guard called first by every mutator. Also closes a latent bug: a
        GitHub-backed (or other non-local) catalog used to fall through to a
        bare ``Path.mkdir``/``open`` and silently write under the CWD instead
        of failing.
        """
        if self.read_only:
            raise PermissionError(
                f"Catalog store '{self.label}' at {self.catalog_root} is read-only"
            )

    def _write_spec(
        self, kind: CatalogSpecKind, name: str, data: dict[str, Any]
    ) -> None:
        """Write a new *kind* entry *name* as ``specs/<kind>/<name>.yaml``; rescan *kind*.

        The file opens with the kind's current ``schema_version``. Refuses a name
        this catalog already has, in either layout.
        """
        path = self.specs_dir / kind / f"{name}.yaml"
        existing = self._specs[kind].get(name)
        if existing is not None or path.exists():
            raise FileExistsError(
                f"{kind} '{name}' already exists at {existing or path}"
            )
        path.parent.mkdir(parents=True, exist_ok=True)
        with path.open("w") as f:
            yaml.safe_dump(
                {KEY_SV: SPEC_SCHEMA_VERSIONS[kind], **data},
                f,
                default_flow_style=False,
                sort_keys=False,
                allow_unicode=True,
            )
        self._scan_specs(kind)

    def _put_spec_file(self, kind: CatalogSpecKind, name: str, src: Path) -> None:
        """Copy the spec file *src* in as ``specs/<kind>/<name>.yaml``, replacing
        the file of that name, and rescan *kind*.
        """
        self._check_writable()
        dest = self.specs_dir / kind / f"{name}.yaml"
        dest.parent.mkdir(parents=True, exist_ok=True)
        shutil.copy2(src, dest)
        self._scan_specs(kind)

    def register_model(self, model_path: Path | str) -> None:
        """Register a model by copying its spec file into specs/ModelSpec/ and rescanning.

        Parameters
        ----------
        model_path : str or Path
            The model's spec file (``.yaml`` or ``.yml``). The entry is named
            after the file (see ``spec_entry_name``) and written as
            ``specs/ModelSpec/<name>.yaml``, replacing a file of that name.
        """
        self._check_writable()
        src = Path(model_path).expanduser()
        if not (src.is_file() and src.suffix in (".yaml", ".yml")):
            raise ValueError(f"model_path must be a model spec .yaml file: {src}")
        self._put_spec_file("ModelSpec", spec_entry_name(src), src)

    def register_domain(self, builder: Any) -> None:
        """Create a new DomainSpec entry from a ForgeExecutor instance.

        Writes ``specs/DomainSpec/<grid_name>.yaml``, the domain name taken from
        builder.grid_name. Refuses to overwrite an existing entry.

        Parameters
        ----------
        builder : ForgeExecutor
            A configured builder whose grid_name, grid_kwargs, open_boundaries,
            and partitioning will be recorded. ``ForgeExecutor`` no longer tracks
            a bare ``model_name`` (post naming-refactor it only carries the
            combined blueprint ``name``), so the written spec omits it;
            ``register_domain_from_dict`` accepts an explicit ``model_name`` when
            the caller has one (e.g. the wizard's composition).
        """
        self._check_writable()

        # n_procs_x/y are None under auto_tiling (mutually exclusive with
        # n_cores) -- write whichever pair the builder actually carries rather
        # than a null placeholder, mirroring v_sponge/dt's omit-when-absent
        # convention below.
        partitioning: dict[str, Any] = {}
        if builder.partitioning.n_procs_x is not None:
            partitioning["n_procs_x"] = builder.partitioning.n_procs_x
        if builder.partitioning.n_procs_y is not None:
            partitioning["n_procs_y"] = builder.partitioning.n_procs_y
        if builder.partitioning.auto_tiling:
            partitioning["auto_tiling"] = True
            partitioning["n_cores"] = builder.partitioning.n_cores

        domain_data: dict[str, Any] = {
            "description": builder.description,
            "grid_name": builder.grid_name,
            "start_time": builder.start_date.isoformat(),
            "end_time": builder.end_date.isoformat(),
            "grid_kwargs": builder.grid_kwargs,
            "open_boundaries": builder.open_boundaries.model_dump(),
            "partitioning": partitioning,
        }
        if builder.grid_kwargs_parent:
            domain_data["grid_kwargs_parent"] = builder.grid_kwargs_parent
        if builder.children:
            domain_data["children"] = {
                name: child.model_dump() for name, child in builder.children.items()
            }
            domain_data["nest_period"] = builder.nest_period
        # v_sponge: best-effort -- this executor-driven path predates the
        # wizard's touched/derived distinction (see forge_blueprint_wizard's
        # _domain_spec_data, the authoritative save path), so it always
        # records whatever the resolver computed rather than tracking whether
        # it was a user override.
        _v_sponge = (
            (builder.resolved_settings or {}).get("v_sponge", {}).get("v_sponge")
        )
        if _v_sponge is not None:
            domain_data["v_sponge"] = _v_sponge
        # dt: same best-effort reasoning as v_sponge above.
        _dt = (builder.resolved_settings or {}).get("time_stepping", {}).get("dt")
        if _dt is not None:
            domain_data["dt"] = _dt

        self._write_spec("DomainSpec", builder.grid_name, domain_data)

    def register_domain_from_dict(self, name: str, domain_data: dict[str, Any]) -> None:
        """Create a new DomainSpec entry from a plain dict (the wizard's save path).

        Writes ``domain_data`` verbatim as ``specs/DomainSpec/<name>.yaml``, then
        rescans. Refuses to overwrite an existing entry -- catalog entries are
        named, shared resources; pick a different name or delete the old one
        first.
        """
        self._check_writable()
        self._write_spec("DomainSpec", name, domain_data)

    def register_output(
        self, name: str, output_settings: dict[str, Any], description: str = ""
    ) -> None:
        """Create a new OutputSpec entry (``specs/OutputSpec/<name>.yaml``).

        ``output_settings`` is the output-owned subset of ``model_settings`` (see
        ``forge_blueprint_resolve.extract_output_settings``). Refuses to overwrite
        an existing entry.
        """
        self._check_writable()
        self._write_spec(
            "OutputSpec", name, {"description": description, **output_settings}
        )

    def register_forcing(
        self,
        name: str,
        forcing_inputs: dict[str, Any],
        description: str = "",
    ) -> None:
        """Create a new ForcingSpec entry (``specs/ForcingSpec/<name>.yaml``).

        ``forcing_inputs`` is the ``{initial_conditions, forcing}`` shape returned
        by the wizard's forcing editor ``gather()``. Refuses to overwrite an
        existing entry.
        """
        self._check_writable()
        self._write_spec(
            "ForcingSpec", name, {"description": description, **forcing_inputs}
        )

    def register_cdr(
        self,
        name: str,
        *,
        description: str = "",
        mode: str,
        cdr_forcing: dict[str, Any] | None = None,
        cdr_forcing_file: dict[str, Any] | None = None,
    ) -> None:
        """Create a new CdrSpec entry (``specs/CdrSpec/<name>.yaml``).

        ``mode`` selects how CDR forcing is configured for a domain that picks
        this spec:

          - ``"none"`` / ``"upscaled"``: no CDR-forcing configuration is stored
            (``upscaled`` reads CDR forcing supplied at runtime from a parent
            domain); neither ``cdr_forcing`` nor ``cdr_forcing_file`` may be given.
          - ``"simple"`` / ``"yaml"``: a roms-tools ``CDRForcing`` built from
            ``cdr_forcing`` kwargs (wizard-entered, or imported from a
            roms-tools YAML); ``cdr_forcing`` is required and
            ``cdr_forcing_file`` must be omitted.
          - ``"netcdf"``: a user-provided CDR-forcing NetCDF file, recorded as
            ``cdr_forcing_file`` (``{location, content_hash}``);
            ``cdr_forcing_file`` is required and ``cdr_forcing`` must be omitted.

        Refuses to overwrite an existing entry.
        """
        self._check_writable()
        # Deferred import, mirroring load_models_yaml below -- keeps the catalog
        # module import-light for callers that never register.
        from cstar.applications.forge.models import CDR_MODES, CdrSpec

        if mode not in CDR_MODES:
            raise ValueError(f"mode must be one of {sorted(CDR_MODES)}, got {mode!r}")
        # Field/mode coherence is validated through CdrSpec itself (the single
        # source of those rules -- pydantic's ValidationError is a ValueError),
        # so a spec written here can never fail to load later via
        # cdr_data() -> CdrSpec.
        CdrSpec(mode=mode, cdr_forcing=cdr_forcing, cdr_forcing_file=cdr_forcing_file)

        self._write_spec(
            "CdrSpec",
            name,
            {
                "description": description,
                "mode": mode,
                "cdr_forcing": cdr_forcing,
                "cdr_forcing_file": cdr_forcing_file,
            },
        )

    def register_model_from_settings(
        self,
        name: str,
        model_settings: dict[str, Any],
        base_model_path: Path | str,
        description: str = "",
        *,
        bgc_mode: BgcMode | None = None,
        use_pio: bool | None = None,
        roms_ref: str | None = None,
        marbl_ref: str | None = None,
        roms_ref_is_branch: bool = False,
    ) -> None:
        """Create a new ModelSpec entry (``specs/ModelSpec/<name>.yaml``).

        Clones ``code``/``templates_commit`` verbatim from the spec file
        ``base_model_path`` and swaps in ``model_settings`` (the model-owned subset --
        see the wizard's ``_model_owned_settings``). ``bgc_mode``/``use_pio``/
        ``roms_ref``/``marbl_ref`` clone the base value when left ``None``, or
        take the given override when not -- these are the live per-run toggles
        the wizard's widgets carry (``use_pio`` and ``code.marbl``/``bgc_mode``
        don't survive in ``model_settings`` since they're resolver-derived
        leaves stripped by ``_model_owned_settings``, and ``code.roms.commit``/
        ``code.marbl.commit`` aren't part of ``model_settings`` at all).
        Refuses to overwrite an existing entry.
        """
        self._check_writable()
        from cstar.applications.forge.models import read_model_spec

        base_model_path = Path(base_model_path)
        base = read_model_spec(
            yaml.safe_load(base_model_path.read_text()) or {},
            spec_entry_name(base_model_path),
            base_model_path,
        )
        code = dict(base.get("code") or {})

        def _override_ref(
            repo_key: str, ref: str | None, is_branch: bool = False
        ) -> None:
            # Mirror forge_blueprint_resolve.py's roms_ref/marbl_ref handling:
            # commit/branch/tag are all valid checkout targets, so store the
            # override in `commit` and drop `branch` (C-Star requires exactly one
            # of the two). Keep every other repo verbatim -- even if currently
            # unused -- so the saved spec stays toggleable for use_pio/bgc_mode
            # later.
            if ref and code.get(repo_key):
                repo = dict(code[repo_key])
                # ``is_branch``: keep a branch pin as the branch (see
                # build_forge_blueprint's ``roms_ref_is_branch``).
                repo.pop("branch" if not is_branch else "commit", None)
                repo["branch" if is_branch else "commit"] = ref
                code[repo_key] = repo

        _override_ref("roms", roms_ref, roms_ref_is_branch)
        _override_ref("marbl", marbl_ref)
        data = {
            "description": description or base.get("description", ""),
            "bgc_mode": (
                bgc_mode if bgc_mode is not None else base.get("bgc_mode", "marbl")
            ),
            "use_pio": (
                bool(use_pio) if use_pio is not None else base.get("use_pio", False)
            ),
            "code": code,
            "model_settings": model_settings,
        }
        # Written only when not the default, so a saved CPU spec has no such line.
        if (application := base.get("application")) is not None:
            from cstar.applications.forge.blueprint import DEFAULT_EMITTED_APPLICATION

            if application != DEFAULT_EMITTED_APPLICATION:
                data["application"] = application
        self._write_spec("ModelSpec", name, data)

    def copy_domain(self, domain_name: str, catalog: DomainCatalog) -> None:
        """Copy a domain's spec file to another DomainCatalog, replacing the
        file of that name there.

        Parameters
        ----------
        domain_name : str
            Name of the domain to copy from this catalog.
        catalog : DomainCatalog
            Target catalog to copy the domain into.
        """
        catalog._put_spec_file("DomainSpec", domain_name, self.domain_path(domain_name))

    def copy_model(self, model_name: str, catalog: DomainCatalog) -> None:
        """Copy a model's spec file to another DomainCatalog, replacing the
        file of that name there.

        Parameters
        ----------
        model_name : str
            Name of the model to copy from this catalog.
        catalog : DomainCatalog
            Target catalog to copy the model into.
        """
        catalog._put_spec_file("ModelSpec", model_name, self.model_path(model_name))

    # ------------------------------------------------------------------
    # Blueprint DataFrame methods
    # ------------------------------------------------------------------

    def _find_ucla_roms_blueprint_files(self) -> list[Path]:
        """Return the ucla_roms blueprint files across all known entries."""
        return sorted(
            {
                f
                for f in self._blueprints.get(_UCLA_ROMS, {}).values()
                if ".ipynb_checkpoints" not in str(f)
            }
        )

    def _load_ucla_roms_blueprint_yaml(
        self, ucla_roms_blueprint_path: Path
    ) -> dict[str, Any]:
        """Load a single B_*.yaml (or legacy B_*.yml) file."""
        if not self._fs_exists(ucla_roms_blueprint_path):
            raise FileNotFoundError(
                f"Blueprint file not found: {ucla_roms_blueprint_path}"
            )
        with self._fs_open(ucla_roms_blueprint_path) as f:
            return yaml.safe_load(f) or {}

    def _load_grid_kwargs(self, grid_yaml_path: Path) -> dict[str, Any]:
        """Load Grid kwargs from a two-document _grid.yaml (or legacy _grid.yml) file."""
        if not self._fs_exists(grid_yaml_path):
            raise FileNotFoundError(f"Grid YAML file not found: {grid_yaml_path}")
        with self._fs_open(grid_yaml_path) as f:
            docs = list(yaml.safe_load_all(f))
        if len(docs) != 2:
            raise ValueError(
                f"Expected 2 documents in {grid_yaml_path}, found {len(docs)}"
            )
        grid_data = docs[1]
        if "Grid" not in grid_data:
            raise KeyError(f"Grid section not found in {grid_yaml_path}")
        return grid_data["Grid"]

    def _extract_model_and_grid_name(
        self, ucla_roms_blueprint_name: str
    ) -> tuple[str | None, str | None]:
        """Extract (model_name, grid_name) from a blueprint name.

        Strips a trailing _NNprocs suffix, then tries to match against known
        model names (longest first). Falls back to splitting on the last underscore.
        """
        return _extract_model_and_grid(ucla_roms_blueprint_name, self.model_names)

    def ucla_roms_blueprint_df(self) -> pd.DataFrame:
        """Load all blueprints and return a pandas DataFrame.

        Returns
        -------
        pd.DataFrame
            DataFrame with columns: model_name, grid_name, blueprint_name,
            description, start_time, end_time, blueprint_path, grid_yaml_path.
        """
        import pandas as pd

        records = []
        for bp_file in self._find_ucla_roms_blueprint_files():
            try:
                bp = self._load_ucla_roms_blueprint_yaml(bp_file)
                ucla_roms_blueprint_name = bp.get("name")
                if not ucla_roms_blueprint_name:
                    logger.warning("Skipping %s: missing 'name' field", bp_file)
                    continue
                model_name, grid_name = self._extract_model_and_grid_name(
                    ucla_roms_blueprint_name
                )
                if not model_name or not grid_name:
                    logger.warning(
                        "Skipping %s: could not parse model/grid from '%s'",
                        bp_file,
                        ucla_roms_blueprint_name,
                    )
                    continue
                remote = not self._is_local
                grid_yaml = self._resolve_stem_file(bp_file.parent, "_grid")
                grid_yaml_exists = self._fs_exists(grid_yaml)
                if grid_yaml_exists and remote:
                    grid_yaml_result: Path | str | None = self._remote_file_url(
                        grid_yaml
                    )
                else:
                    grid_yaml_result = grid_yaml if grid_yaml_exists else None
                ucla_roms_blueprint_path_result: Path | str = (
                    self._remote_file_url(bp_file) if remote else bp_file
                )
                records.append(
                    {
                        "model_name": model_name,
                        "grid_name": grid_name,
                        "blueprint_name": ucla_roms_blueprint_name,
                        "description": bp.get("description"),
                        "start_time": bp.get("valid_start_date"),
                        "end_time": bp.get("valid_end_date"),
                        "blueprint_path": ucla_roms_blueprint_path_result,
                        "grid_yaml_path": grid_yaml_result,
                    }
                )
            except Exception as e:
                logger.warning("Could not parse %s: %s", bp_file, e)
                continue

        if not records:
            return pd.DataFrame()
        return pd.DataFrame(records)

    def __repr__(self) -> str:
        return (
            f"DomainCatalog(catalog_root={self.catalog_root}, "
            f"models={self.model_names}, domains={self.domain_names})"
        )


class LayeredCatalog:
    """Facade over an ordered stack of :class:`DomainCatalog` stores.

    The stack is searched top-first: the first (index 0) store is the single
    writable layer new entries are registered into; every store beneath it
    is read-only and typically holds either the packaged catalog or a
    shared/site catalog. Duck-types ``DomainCatalog``'s public read surface
    plus its ``register_*`` mutators.

    Collision policy is deliberately hybrid: writers enforce stack-wide name
    uniqueness (a ``register_*`` call fails loudly if the name exists
    *anywhere* in the stack, not just the top), but collisions that arrive
    out-of-band -- a package upgrade or a shared-layer pull that happens to
    reuse a name -- are tolerated on read with deterministic top-first
    precedence, logged once at construction via ``logger.warning``.

    Parameters
    ----------
    stores : list of DomainCatalog
        Ordered top-to-bottom. ``stores[0]`` (``self.top``) must be a
        writable local store.
    """

    # Each spec kind's collision / ``entry_source`` key -> the catalog spec kind
    # (the store's registry key, and the name shown in messages).
    _SPEC_KIND: ClassVar[dict[str, CatalogSpecKind]] = {
        "model": "ModelSpec",
        "domain": "DomainSpec",
        "forcing": "ForcingSpec",
        "output": "OutputSpec",
        "cdr": "CdrSpec",
    }
    # Blueprint kinds are derived per application (see ``_blueprint_kind``), not
    # listed above, since the applications are open-ended.
    _BLUEPRINT_KIND_SUFFIX: ClassVar[str] = "_blueprint"

    def __init__(self, stores: list[DomainCatalog]) -> None:
        if not stores:
            raise ValueError("LayeredCatalog requires at least one store")
        top = stores[0]
        if not (top._is_local and not top.read_only):
            raise ValueError(
                "LayeredCatalog's top store must be a writable local catalog "
                f"(got catalog_root={top.catalog_root}, read_only={top.read_only})"
            )
        self.stores = stores
        self.top = top
        self._collisions = self._compute_collisions()
        for key, labels in self._collisions.items():
            logger.warning(
                "Catalog collision: %s present in multiple layers (%s); "
                "the topmost wins",
                key,
                ", ".join(labels),
            )

    # ------------------------------------------------------------------
    # Properties delegating to the top store
    # ------------------------------------------------------------------

    @property
    def catalog_root(self) -> Path:
        return self.top.catalog_root

    @property
    def _is_local(self) -> bool:
        return self.top._is_local

    @property
    def specs_dir(self) -> Path:
        return self.top.specs_dir

    @property
    def blueprints_dir(self) -> Path:
        return self.top.blueprints_dir

    def blueprint_dir(self, application: str) -> Path:
        return self.top.blueprint_dir(application)

    @property
    def workplans_dir(self) -> Path:
        return self.top.workplans_dir

    @property
    def read_only(self) -> bool:
        """Always False: a LayeredCatalog is only constructible with a writable top."""
        return False

    @property
    def label(self) -> str:
        return self.top.label

    # ------------------------------------------------------------------
    # Union name properties
    # ------------------------------------------------------------------

    @property
    def model_names(self) -> list[str]:
        return sorted({n for store in self.stores for n in store.model_names})

    @property
    def archived_model_names(self) -> list[str]:
        return sorted(
            n
            for n in self.model_names
            if n in self._store_for("model", n).archived_model_names
        )

    @property
    def model_applications(self) -> dict[str, str]:
        applications: dict[str, str] = {}
        for n in self.model_names:
            store_applications = self._store_for("model", n).model_applications
            if n in store_applications:
                applications[n] = store_applications[n]
        return applications

    @property
    def domain_names(self) -> list[str]:
        return sorted({n for store in self.stores for n in store.domain_names})

    @property
    def forcing_names(self) -> list[str]:
        return sorted({n for store in self.stores for n in store.forcing_names})

    @property
    def output_names(self) -> list[str]:
        return sorted({n for store in self.stores for n in store.output_names})

    @property
    def cdr_names(self) -> list[str]:
        return sorted({n for store in self.stores for n in store.cdr_names})

    @property
    def blueprint_applications(self) -> list[str]:
        return sorted(
            {a for store in self.stores for a in store.blueprint_applications}
        )

    def blueprint_names(self, application: str) -> list[str]:
        return sorted(
            {n for store in self.stores for n in store.blueprint_names(application)}
        )

    @property
    def legacy_blueprints(self) -> list[tuple[str, str, Path]]:
        return [entry for store in self.stores for entry in store.legacy_blueprints]

    @property
    def legacy_specs(self) -> list[tuple[CatalogSpecKind, str, Path]]:
        return [entry for store in self.stores for entry in store.legacy_specs]

    @property
    def ucla_roms_blueprint_names(self) -> list[str]:
        """Return ``blueprint_names("ucla_roms")``."""
        return self.blueprint_names(_UCLA_ROMS)

    @property
    def forge_blueprint_names(self) -> list[str]:
        """Return ``blueprint_names("forge")``."""
        return self.blueprint_names(_FORGE)

    # ------------------------------------------------------------------
    # Top-first resolution
    # ------------------------------------------------------------------

    @classmethod
    def _blueprint_kind(cls, application: str) -> str:
        """Return the kind (collision / ``entry_source`` key) of *application*'s blueprints.

        An earlier name of an application gives its current name's kind.
        """
        return f"{canonical_application(application)}{cls._BLUEPRINT_KIND_SUFFIX}"

    @classmethod
    def _blueprint_application(cls, kind: str) -> str | None:
        """Inverse of :meth:`_blueprint_kind`; ``None`` if *kind* is not a blueprint kind.

        A kind built from an earlier name of an application gives the current name.
        """
        return (
            canonical_application(kind.removesuffix(cls._BLUEPRINT_KIND_SUFFIX))
            if kind.endswith(cls._BLUEPRINT_KIND_SUFFIX)
            else None
        )

    def _registry(self, store: DomainCatalog, kind: str) -> Mapping[str, Path]:
        """Return *store*'s ``name -> path`` registry for *kind*."""
        application = self._blueprint_application(kind)
        if application is not None:
            return store._blueprints.get(application, {})
        return store._specs[self._SPEC_KIND[kind]]

    def _kind_display(self, kind: str) -> str:
        application = self._blueprint_application(kind)
        if application is not None:
            return f"Blueprint ({application})"
        return self._SPEC_KIND[kind]

    def _store_for(self, kind: str, name: str) -> DomainCatalog:
        """Return the topmost store whose *kind* registry contains *name*."""
        for store in self.stores:
            if name in self._registry(store, kind):
                return store
        available = sorted(
            {n for store in self.stores for n in self._registry(store, kind)}
        )
        raise KeyError(
            f"{self._kind_display(kind)} '{name}' not found in any catalog layer. "
            f"Available: {available}"
            f"{_retired_note(self._kind_display(kind), name)}"
        )

    def entry_source(self, kind: str, name: str) -> str:
        """Return the label of the winning (topmost) store containing *name*."""
        return self._store_for(kind, name).label

    def _compute_collisions(self) -> dict[str, list[str]]:
        kinds = [
            *self._SPEC_KIND,
            *(self._blueprint_kind(a) for a in self.blueprint_applications),
        ]
        collisions: dict[str, list[str]] = {}
        for kind in kinds:
            labels_by_name: dict[str, list[str]] = {}
            for store in self.stores:
                for name in self._registry(store, kind):
                    labels_by_name.setdefault(name, []).append(store.label)
            for name, labels in labels_by_name.items():
                if len(labels) > 1:
                    collisions[f"{kind}:{name}"] = labels
        return collisions

    def collisions(self) -> dict[str, list[str]]:
        """Return ``"kind:name"`` -> ordered (top-first) store labels for every
        name present in 2+ stores. For status display.
        """
        return dict(self._collisions)

    # ------------------------------------------------------------------
    # Keyed reads (top-first)
    # ------------------------------------------------------------------

    def model_path(self, model_name: str) -> Path:
        return self._store_for("model", model_name).model_path(model_name)

    def domain_path(self, domain_name: str) -> Path:
        return self._store_for("domain", domain_name).domain_path(domain_name)

    def blueprint_path(self, application: str, name: str) -> Path:
        return self._store_for(self._blueprint_kind(application), name).blueprint_path(
            application, name
        )

    def blueprint_source(self, application: str, name: str) -> str:
        """Return the label of the store whose blueprint *name* wins.

        Parameters
        ----------
        application : str
            The application the blueprint is for; an earlier name is read as its
            current name.
        name : str
            The blueprint's name in the catalog.

        Returns
        -------
        str
            The label of the topmost store that has the blueprint.
        """
        return self.entry_source(self._blueprint_kind(application), name)

    def ucla_roms_blueprint_path(self, ucla_roms_blueprint_name: str) -> Path:
        """Return ``blueprint_path("ucla_roms", name)``."""
        return self.blueprint_path(_UCLA_ROMS, ucla_roms_blueprint_name)

    def forge_blueprint_path(self, forge_blueprint_name: str) -> Path:
        """Return ``blueprint_path("forge", name)``."""
        return self.blueprint_path(_FORGE, forge_blueprint_name)

    def model_data(self, model_name: str) -> dict:
        return self._store_for("model", model_name).model_data(model_name)

    def domain_data(self, domain_name: str) -> dict:
        return self._store_for("domain", domain_name).domain_data(domain_name)

    def forcing_data(self, forcing_name: str) -> dict:
        return self._store_for("forcing", forcing_name).forcing_data(forcing_name)

    def output_data(self, output_name: str) -> dict:
        return self._store_for("output", output_name).output_data(output_name)

    def cdr_data(self, cdr_name: str) -> dict:
        return self._store_for("cdr", cdr_name).cdr_data(cdr_name)

    def load_model_spec(self, model_name: str) -> Any:
        return self._store_for("model", model_name).load_model_spec(model_name)

    def domain(self, domain_id: str | int) -> dict:
        name = self.domain_names[domain_id] if isinstance(domain_id, int) else domain_id
        return self._store_for("domain", name).domain(name)

    def model(self, model_id: str | int) -> dict:
        name = self.model_names[model_id] if isinstance(model_id, int) else model_id
        return self._store_for("model", name).model(name)

    def ucla_roms_blueprint(self, ucla_roms_blueprint_id: str | int) -> Path:
        name = (
            self.ucla_roms_blueprint_names[ucla_roms_blueprint_id]
            if isinstance(ucla_roms_blueprint_id, int)
            else ucla_roms_blueprint_id
        )
        return self.ucla_roms_blueprint_path(name)

    # ------------------------------------------------------------------
    # Writers: stack-wide uniqueness, then delegate to the top store
    # ------------------------------------------------------------------

    def _check_unique(self, kind: str, name: str) -> None:
        for store in self.stores:
            if name in self._registry(store, kind):
                raise FileExistsError(
                    f"{self._kind_display(kind)} '{name}' already exists in the "
                    f"'{store.label}' catalog layer — pick a new name"
                )

    def register_domain_from_dict(self, name: str, domain_data: dict[str, Any]) -> None:
        self._check_unique("domain", name)
        self.top.register_domain_from_dict(name, domain_data)

    def register_output(
        self, name: str, output_settings: dict[str, Any], description: str = ""
    ) -> None:
        self._check_unique("output", name)
        self.top.register_output(name, output_settings, description)

    def register_forcing(
        self,
        name: str,
        forcing_inputs: dict[str, Any],
        description: str = "",
    ) -> None:
        self._check_unique("forcing", name)
        self.top.register_forcing(name, forcing_inputs, description=description)

    def register_cdr(
        self,
        name: str,
        *,
        description: str = "",
        mode: str,
        cdr_forcing: dict[str, Any] | None = None,
        cdr_forcing_file: dict[str, Any] | None = None,
    ) -> None:
        self._check_unique("cdr", name)
        self.top.register_cdr(
            name,
            description=description,
            mode=mode,
            cdr_forcing=cdr_forcing,
            cdr_forcing_file=cdr_forcing_file,
        )

    def register_model_from_settings(
        self,
        name: str,
        model_settings: dict[str, Any],
        base_model_path: Path | str,
        description: str = "",
        *,
        bgc_mode: BgcMode | None = None,
        use_pio: bool | None = None,
        roms_ref: str | None = None,
        marbl_ref: str | None = None,
        roms_ref_is_branch: bool = False,
    ) -> None:
        self._check_unique("model", name)
        self.top.register_model_from_settings(
            name,
            model_settings,
            base_model_path,
            description,
            bgc_mode=bgc_mode,
            use_pio=use_pio,
            roms_ref=roms_ref,
            marbl_ref=marbl_ref,
            roms_ref_is_branch=roms_ref_is_branch,
        )

    def register_model(self, model_path: Path | str) -> None:
        """Register a model spec file into the top store.

        The model name (``spec_entry_name`` of ``model_path``, mirroring
        ``DomainCatalog.register_model``) is checked for stack-wide uniqueness
        before delegating.
        """
        self._check_unique("model", spec_entry_name(Path(model_path).expanduser()))
        self.top.register_model(model_path)

    def register_domain(self, builder: Any) -> None:
        """Register a domain built by a ``ForgeExecutor``-like builder into the top store.

        The domain name (``builder.grid_name``, mirroring
        ``DomainCatalog.register_domain``) is checked for stack-wide
        uniqueness before delegating.
        """
        self._check_unique("domain", builder.grid_name)
        self.top.register_domain(builder)

    def _check_writable(self) -> None:
        """Delegate the write guard to the top store (always writable by
        construction; present so a LayeredCatalog can be the *target* of
        ``DomainCatalog.copy_domain``/``copy_model``).
        """
        self.top._check_writable()

    # ------------------------------------------------------------------
    # Copy / path helpers (top store)
    # ------------------------------------------------------------------

    def copy_domain(
        self, domain_name: str, catalog: DomainCatalog | LayeredCatalog
    ) -> None:
        """Copy a domain from whichever layer owns it into *catalog*.

        A ``LayeredCatalog`` target receives the copy in its writable top
        store, subject to that stack's stack-wide name uniqueness (same-name
        copies would deliberately shadow a lower layer, which writers reject).
        """
        src = self._store_for("domain", domain_name)
        if isinstance(catalog, LayeredCatalog):
            catalog._check_unique("domain", domain_name)
            src.copy_domain(domain_name, catalog.top)
        else:
            src.copy_domain(domain_name, catalog)

    def copy_model(
        self, model_name: str, catalog: DomainCatalog | LayeredCatalog
    ) -> None:
        """Copy a model from whichever layer owns it into *catalog* (see
        ``copy_domain`` for LayeredCatalog-target semantics).
        """
        src = self._store_for("model", model_name)
        if isinstance(catalog, LayeredCatalog):
            catalog._check_unique("model", model_name)
            src.copy_model(model_name, catalog.top)
        else:
            src.copy_model(model_name, catalog)

    # ------------------------------------------------------------------
    # Blueprint DataFrame / misc
    # ------------------------------------------------------------------
    # Union-semantics counterparts of DomainCatalog's private _find/_load/_extract
    # helpers, so a LayeredCatalog duck-types the single-store surface.

    def _find_ucla_roms_blueprint_files(self) -> list[Path]:
        files: list[Path] = []
        for store in self.stores:
            files.extend(store._find_ucla_roms_blueprint_files())
        return sorted(set(files))

    def _load_ucla_roms_blueprint_yaml(
        self, ucla_roms_blueprint_path: Path
    ) -> dict[str, Any]:
        for store in self.stores:
            if store._fs_exists(ucla_roms_blueprint_path):
                return store._load_ucla_roms_blueprint_yaml(ucla_roms_blueprint_path)
        # Not in any store: the top store's loader raises the usual
        # FileNotFoundError with its message.
        return self.top._load_ucla_roms_blueprint_yaml(ucla_roms_blueprint_path)

    def _load_grid_kwargs(self, grid_yaml_path: Path) -> dict[str, Any]:
        for store in self.stores:
            if store._fs_exists(grid_yaml_path):
                return store._load_grid_kwargs(grid_yaml_path)
        return self.top._load_grid_kwargs(grid_yaml_path)

    def _extract_model_and_grid_name(
        self, ucla_roms_blueprint_name: str
    ) -> tuple[str | None, str | None]:
        return _extract_model_and_grid(ucla_roms_blueprint_name, self.model_names)

    def ucla_roms_blueprint_df(self) -> pd.DataFrame:
        import pandas as pd

        frames = [store.ucla_roms_blueprint_df() for store in self.stores]
        frames = [f for f in frames if not f.empty]
        if not frames:
            return pd.DataFrame()
        return pd.concat(frames, ignore_index=True)

    # ------------------------------------------------------------------
    # Emitted blueprints (read-only discovery)
    # ------------------------------------------------------------------

    async def blueprint_outputs(self, application: str) -> list[BlueprintOutput]:
        """Find the blueprints emitted by runs of this catalog's ``application`` entries.

        Read-only discovery: a standalone run is found through each entry's
        working directory, a workplan run through run tracking. Never writes to
        the catalog. See :func:`cstar.catalog.outputs.find_blueprint_outputs`.
        """
        # Deferred: ``import cstar.catalog`` must stay light and must not import
        # the applications, which ``cstar.catalog.outputs`` reaches.
        from cstar.catalog.outputs import find_blueprint_outputs

        return await find_blueprint_outputs(self, application)

    def tree(self) -> None:
        for store in self.stores:
            print(f"== {store.label} ({store.catalog_root}) ==")
            store.tree()

    def __repr__(self) -> str:
        stores_repr = ", ".join(f"{s.label}@{s.catalog_root}" for s in self.stores)
        return f"LayeredCatalog([{stores_repr}])"


def default_catalog_stack() -> LayeredCatalog:
    """Build the default layered catalog: the user layer over the packaged catalog.

    If ``CSTAR_CATALOG`` is set, it is split on ``os.pathsep`` into an
    ordered list of catalog roots; the first is the writable top (label
    ``"user"``), every subsequent entry is a read-only store (a literal
    ``"local"`` entry resolves to the packaged catalog via
    ``DomainCatalog``'s own constructor logic, and is only valid after the
    first position -- the bundled catalog is never writable). Otherwise the
    top store is
    ``user_catalog_root()`` (``~/cstar/catalog`` by default, may
    not exist yet -- constructing it here creates nothing).

    The packaged catalog is always appended at the bottom (label
    ``"bundled"``), unless a store with the same resolved root is already in
    the stack.
    """
    entries = catalog_entries() or [str(user_catalog_root())]
    return build_catalog_stack(entries)


def build_catalog_stack(entries: list[str]) -> LayeredCatalog:
    """Build a :class:`LayeredCatalog` from ordered catalog-root entries (top first).

    The first entry becomes the writable top store (label ``"user"``); every
    subsequent entry is read-only. The packaged catalog is appended at the
    bottom (label ``"bundled"``) unless a store with the same resolved root is
    already present. The single builder behind ``default_catalog_stack`` (env
    var) and the wizard's catalog bar, so the two cannot drift.

    Raises ``ValueError`` if the first entry resolves to the bundled catalog
    (which is never writable) or is otherwise not a writable local store.
    """
    if not entries:
        raise ValueError("build_catalog_stack requires at least one catalog root")
    bundled_root = _DEFAULT_CATALOG_ROOT.resolve()

    stores: list[DomainCatalog] = []
    for i, entry in enumerate(entries):
        is_top = i == 0
        kwargs: dict[str, Any] = dict(
            catalog_root=entry, suppress_validation=True, read_only=not is_top
        )
        if is_top:
            kwargs["label"] = "user"
        stores.append(DomainCatalog(**kwargs))

    top = stores[0]
    if top._is_local and top.catalog_root.resolve() == bundled_root:
        raise CatalogLocationError(
            "The bundled catalog ('local') is read-only and cannot be the writable "
            "top layer of a catalog stack; list it after your own catalog root "
            "instead (e.g. '/path/to/mine:local')."
        )

    already_bundled = any(
        store._is_local and store.catalog_root.resolve() == bundled_root
        for store in stores
    )
    if not already_bundled:
        stores.append(DomainCatalog(read_only=True))

    return LayeredCatalog(stores)


_default_catalog: LayeredCatalog | None = None


def __getattr__(name: str) -> Any:
    """Lazily construct the module-level ``default_catalog`` singleton (PEP 562).

    ``from cstar.catalog.domain_catalog import default_catalog`` still triggers
    construction at import of the *importing* module -- this only protects
    ``import cstar.catalog`` itself from an eager filesystem scan.
    """
    global _default_catalog
    if name == "default_catalog":
        if _default_catalog is None:
            _default_catalog = default_catalog_stack()
        return _default_catalog
    raise AttributeError(f"module {__name__!r} has no attribute {name!r}")
