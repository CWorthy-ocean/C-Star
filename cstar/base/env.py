import os
import re
import sys
import textwrap
import typing as t
from collections import defaultdict
from collections.abc import Callable, Iterable, Mapping, Sequence
from dataclasses import dataclass
from datetime import UTC, datetime
from functools import lru_cache
from importlib import import_module
from pathlib import Path

from dotenv import dotenv_values

from cstar.base.exceptions import CstarUserConfigError

if t.TYPE_CHECKING:
    from types import ModuleType

GROUP_FF: t.Final[str] = "Feature Flags"
"""Group name for feature flag environment variables in documentation."""
GROUP_FS: t.Final[str] = "File System Configuration"
"""Group name for file system related environment variables in documentation."""
GROUP_SIM: t.Final[str] = "Simulation Configuration"
"""Group name for simulation-specific environment variables in documentation."""
GROUP_UNK: t.Final[str] = "Uncategorized Configuration"
"""Group name for uncategorized environment variables in documentation."""
GROUP_INTERNAL: t.Final[str] = "Internal"
"""Group name for variables C-Star sets for its own processes; hidden from users."""

FLAG_ON: t.Final[str] = "1"
"""Value indicating a toggle is enabled."""
FLAG_OFF: t.Final[str] = "0"
"""Value indicating a toggle is disabled."""

ENVVAR_PREFIX: t.Final[str] = "CSTAR_"
"""The common env var prefix that identifies a C-Star configuration setting."""
CONSTANT_PREFIX: t.Final[str] = "ENV_"
"""The common prefix used to name an annotated environment variable constant."""
NOT_SET: t.Final[str] = "<not-set>"
"""Default description and default for variables missing annotations."""
USER_CONFIG_FILENAME: t.Final[str] = "config.env"
"""The name of the user's configuration file under the config home."""


@dataclass(slots=True)
class EnvVar:
    """Annotation for specifying metadata about an environment variable."""

    description: str
    """Plain-text description of the setting."""
    group: str
    """A group name used to identify the variable use."""
    default: str = ""
    """The default value for the setting."""
    default_factory: Callable[["EnvVar"], str | None] | None = None
    """A function used at run-time to generate the default value."""
    indirect_var: str = ""
    """An environment variable name to be used when the primary variable is not set."""
    persistable: bool = True
    """Whether the setting may be stored in the user's configuration file."""


@dataclass(slots=True)
class EnvItem(EnvVar):
    """Runtime wrapper for an `EnvVar` that determines the actual value."""

    name: str = ""
    """The standard environment variable name used for the setting."""

    @property
    def value(self) -> str:
        if (env_value := os.getenv(self.name)) is not None:
            return env_value

        if self.default_factory and (factory_default := self.default_factory(self)):
            return factory_default

        if self.indirect_var and (indirect_value := os.getenv(self.indirect_var, "")):
            return indirect_value

        return self.default

    @classmethod
    def from_env_var(cls, env_var: EnvVar, name: str) -> "EnvItem":
        return EnvItem(
            description=env_var.description,
            group=env_var.group,
            default=env_var.default,
            default_factory=env_var.default_factory,
            indirect_var=env_var.indirect_var,
            persistable=env_var.persistable,
            name=name,
        )


def capture_environment() -> dict[str, str]:
    """Capture the C-Star-owned environment variables at the current time.

    Returns
    -------
    dict[str, str]
    """
    return {k: v for k, v in os.environ.items() if k.startswith(ENVVAR_PREFIX)}


def indirect_default_factory(env_var: EnvVar) -> str:
    """Retrieve the current value of the indirect variable.

    Return empty-string when the indirect variable is not populated.
    Returns
    -------
    str
    """
    var_name = env_var.indirect_var
    return os.environ.get(var_name, "")


def get_env_item(var_name: str) -> EnvItem:
    """Retrieve the metadata for an environment variable constant.

    Parameters:
    -----------
    var_name : str
        The string value of the environment variable (e.g. "CSTAR_CACHE_HOME")

    Returns:
    --------
    env_item: EnvItem
        The metadata associated with the environment variable
    """
    env_vars = discover_env_vars()
    if variable := env_vars.get(var_name, None):
        return variable

    msg = f"No environment variable metadata found for: {var_name}"
    raise ValueError(msg)


def find_scratch_dir(env: Mapping[str, str]) -> str | None:
    """Search *env* for the first ``CSTAR_SCRATCH_DIRS``-listed variable that is set.

    The search-order logic behind :func:`hpc_data_directory`, separated so it can
    run against an explicit environment mapping (a test double) as well as the
    real process environment.

    Parameters
    ----------
    env : Mapping[str, str]
        The environment to search, e.g. ``os.environ`` or a test double.

    Returns
    -------
    str | None
        The first configured scratch path found (as a POSIX string), or
        ``None`` if none of the listed variables is set in *env*.
    """
    scratch_variables = get_env_item(ENV_CSTAR_SCRATCH_DIRS).value.split(",")

    for env_var in scratch_variables:
        if scratch_path := env.get(env_var, ""):
            return Path(scratch_path).as_posix()

    return None


def _system_scratch_root() -> str | None:
    """The current system's own scratch convention, from its ``SystemContext``.

    Imported lazily: ``cstar.system.manager`` imports this module (through
    ``cstar.base.log``), so a module-level import would be circular. A system
    that cannot be identified (``CstarError`` for an unknown ``CSTAR_SYSTEM`` or
    a platform with no generic context, ``OSError`` when no name can be
    determined at all) has no context and contributes nothing.
    """
    from cstar.base.exceptions import CstarError
    from cstar.system.manager import get_system_context

    try:
        context = get_system_context()
    except (CstarError, OSError):
        return None
    root = context.scratch_root()
    return root.as_posix() if root is not None else None


def hpc_data_directory() -> str | None:
    """Locate the scratch file system, the default ``CSTAR_DATA_HOME`` on HPC systems.

    Tries the ``CSTAR_SCRATCH_DIRS`` variables first (``SCRATCH``, ``SCRATCH_DIR``,
    ``LOCAL_SCRATCH`` by default), then the system's own convention through
    :meth:`cstar.system.manager.SystemContext.scratch_root` (Bouchet's
    ``scratch_pi_*`` directories, for example).

    Returns
    -------
    str | None
        The scratch path, or ``None`` when neither source names one.
    """
    return find_scratch_dir(os.environ) or _system_scratch_root()


def generate_run_id() -> str:
    """Generate a unique run identifier based on the current time."""
    return datetime.now(UTC).strftime("%Y%m%d_%H%M%S")


ENV_CSTAR_LOG_LEVEL: t.Annotated[
    t.Literal["CSTAR_LOG_LEVEL"],
    EnvVar(
        "Specify the logging level for terminal messages. Options: TRACE, DEBUG, "
        "INFO, WARNING, ERROR, CRITICAL; any case is accepted.",
        GROUP_SIM,
        default="INFO",
    ),
] = "CSTAR_LOG_LEVEL"
"""Specify the logging level for terminal messages. Options: TRACE, DEBUG, INFO, WARNING, ERROR, CRITICAL; any case is accepted."""

ENV_CSTAR_DISABLE_BUILD_VERIFICATION: t.Annotated[
    t.Literal["CSTAR_DISABLE_BUILD_VERIFICATION"],
    EnvVar(
        "Set to `1` to skip the pre- and post-build toolchain consistency checks "
        "performed when compiling ROMS. Use at your own risk: the resulting binary "
        "may be linked against a mixed set of libraries.",
        GROUP_SIM,
        default=FLAG_OFF,
    ),
] = "CSTAR_DISABLE_BUILD_VERIFICATION"
"""Set to `1` to skip the pre- and post-build toolchain consistency checks performed when compiling ROMS."""

ENV_CSTAR_DISABLE_BUILD_CACHE: t.Annotated[
    t.Literal["CSTAR_DISABLE_BUILD_CACHE"],
    EnvVar(
        "Set to `1` to compile ROMS in every step: jobs neither reuse nor share "
        "builds in the build cache, and a workflow run keeps no pinned build.",
        GROUP_SIM,
        default=FLAG_OFF,
    ),
] = "CSTAR_DISABLE_BUILD_CACHE"
"""Set to `1` to compile ROMS in every step: jobs neither reuse nor share builds in the build cache."""

ENV_CSTAR_ALLOW_LOGIN_NODE_RUN: t.Annotated[
    t.Literal["CSTAR_ALLOW_LOGIN_NODE_RUN"],
    EnvVar(
        "Set to `1` to let ROMS launch outside a scheduler job on a system that "
        "has a scheduler (for example on a login node), and to launch it there "
        "without a warning on a cluster C-Star does not recognise. Use it only "
        "for a run small enough for a login node, or when C-Star wrongly "
        "concludes it is not inside a job. It also silences the warning "
        "`cstar run compress` gives when it compresses on a login node.",
        GROUP_SIM,
        default=FLAG_OFF,
    ),
] = "CSTAR_ALLOW_LOGIN_NODE_RUN"
"""Set to `1` to let ROMS launch outside a scheduler job on a system that has a scheduler."""

ENV_CSTAR_SYSTEM: t.Annotated[
    t.Literal["CSTAR_SYSTEM"],
    EnvVar(
        "The name of the system C-Star should use on this machine (for example "
        "`perlmutter`, or `linux_x86_64` for a generic Linux machine) instead of "
        "the one it detects. Unset, C-Star detects the system, and uses the "
        "generic context for the platform when it does not recognise it.",
        GROUP_SIM,
    ),
] = "CSTAR_SYSTEM"
"""The name of the system C-Star should use on this machine instead of the one it detects."""

ENV_CSTAR_DEBUG_BUILD_MODE: t.Annotated[
    t.Literal["CSTAR_DEBUG_BUILD_MODE"],
    EnvVar(
        "Set to `1` to build ROMS and its dependencies in debug mode "
        "(`BUILD_MODE=debug`).",
        GROUP_SIM,
        default=FLAG_OFF,
    ),
] = "CSTAR_DEBUG_BUILD_MODE"
"""Set to `1` to build ROMS and its dependencies in debug mode."""

ENV_CSTAR_SLURM_DISABLE_MT: t.Annotated[
    t.Literal["CSTAR_SLURM_DISABLE_MT"],
    EnvVar(
        "Set to `1` to pass SLURM the hint `--hint=nomultithread`, which "
        "disables hardware multi-threading for submitted jobs.",
        GROUP_SIM,
        default=FLAG_OFF,
    ),
] = "CSTAR_SLURM_DISABLE_MT"
"""Set to `1` to pass SLURM a hint that disables multi-threading."""

ENV_CSTAR_DISABLE_MIGRATION: t.Annotated[
    t.Literal["CSTAR_DISABLE_MIGRATION"],
    EnvVar(
        "Set to `1` to disable automatic blueprint schema migration. Commands "
        "fail early instead of migrating when a blueprint is not at the current "
        "schema version, guaranteeing the blueprint is never modified.",
        GROUP_SIM,
        default=FLAG_OFF,
    ),
] = "CSTAR_DISABLE_MIGRATION"
"""Set to `1` to disable automatic blueprint schema migration; commands fail early on out-of-date blueprints."""

ENV_CSTAR_SCRATCH_DIRS: t.Annotated[
    t.Literal["CSTAR_SCRATCH_DIRS"],
    EnvVar(
        "A comma-separated list of environment variable names used to identify scratch paths on HPC systems, in search order.",
        GROUP_FS,
        "SCRATCH,SCRATCH_DIR,LOCAL_SCRATCH",
    ),
] = "CSTAR_SCRATCH_DIRS"
"""A comma-separated list of environment variable names used to identify scratch paths on HPC systems, in search order."""

ENV_CSTAR_CACHE_HOME: t.Annotated[
    t.Literal["CSTAR_CACHE_HOME"],
    EnvVar(
        "Environment variable used to override the home directory for C-Star file cache.",
        GROUP_FS,
        "~/.cache/cstar",
        indirect_var="XDG_CACHE_HOME",
        default_factory=indirect_default_factory,
    ),
] = "CSTAR_CACHE_HOME"
"""Environment variable used to override the home directory for C-Star file cache."""

ENV_CSTAR_CONFIG_HOME: t.Annotated[
    t.Literal["CSTAR_CONFIG_HOME"],
    EnvVar(
        "Environment variable used to override the home directory for C-Star config storage.",
        GROUP_FS,
        "~/.config/cstar",
        default_factory=indirect_default_factory,
        indirect_var="XDG_CONFIG_HOME",
        persistable=False,
    ),
] = "CSTAR_CONFIG_HOME"
"""Environment variable used to override the home directory for C-Star config storage."""

ENV_CSTAR_DATA_HOME: t.Annotated[
    t.Literal["CSTAR_DATA_HOME"],
    EnvVar(
        "Environment variable used to override the home directory for C-Star dataset storage "
        "(workplan runs and blueprint runs). On supported HPC systems it defaults to a "
        "``cstar`` directory on the scratch file system (the first CSTAR_SCRATCH_DIRS "
        "variable that is set, else the system's own convention).",
        GROUP_FS,
        "~/cstar",
        indirect_var="XDG_DATA_HOME",
        default_factory=lambda x: hpc_data_directory() or indirect_default_factory(x),
    ),
] = "CSTAR_DATA_HOME"
"""Environment variable used to override the home directory for C-Star dataset storage."""

ENV_CSTAR_PROJECT_HOME: t.Annotated[
    t.Literal["CSTAR_PROJECT_HOME"],
    EnvVar(
        "Durable, group-shareable project directory (the directory itself; C-Star "
        "writes under a ``cstar`` subdirectory). Holds the shared source-data cache "
        "of downloaded datasets. Defaults to ``$PROJECT``; when neither is set the "
        "cache falls back to the scratch file system, then to the home directory.",
        GROUP_FS,
        indirect_var="PROJECT",
        default_factory=indirect_default_factory,
    ),
] = "CSTAR_PROJECT_HOME"
"""Durable, group-shareable project directory; defaults to ``$PROJECT``."""


def default_catalog_root(env_var: EnvVar) -> str:
    """Default catalog location: ``~/cstar/catalog``.

    Deliberately home-anchored rather than derived from ``CSTAR_DATA_HOME``:
    catalog entries are durable, user-registered content that must survive HPC
    scratch purges, and ``CSTAR_DATA_HOME`` resolves onto scratch on HPC systems
    (see :func:`hpc_data_directory`).
    """
    return (Path.home() / "cstar" / "catalog").as_posix()


ENV_CSTAR_CATALOG: t.Annotated[
    t.Literal["CSTAR_CATALOG"],
    EnvVar(
        "Catalog locations for forge blueprint authoring, os.pathsep-separated "
        "(local paths, GitHub or http URLs), stacked over the bundled catalog; the "
        "first entry is the writable user layer.",
        GROUP_FS,
        default_factory=default_catalog_root,
    ),
] = "CSTAR_CATALOG"
"""Catalog locations for forge blueprint authoring (first entry = writable user layer)."""

BUNDLED_CATALOG_ROOT: t.Final = (
    Path(__file__).resolve().parents[1] / "catalog" / "bundled"
)
"""The catalog C-Star ships, inside the package; never writable."""

CATALOG_ENTRY_BUNDLED: t.Final = "local"
"""The `CSTAR_CATALOG` entry that names the catalog C-Star ships."""

_CATALOG_URL: t.Final = re.compile(
    r"\s*(?:https?://[^/:]*(?::\d+(?=[/:]|$))?(?:/[^:]*)?|git@github\.com:[^:]*)",
    re.IGNORECASE,
)
"""A remote catalog entry: ``http(s)://host[:port][/path]`` (GitHub's included) or
``git@github.com:<org>/<repo>``. A match ends where the next entry of a
``:``-separated value begins: a ``:`` after the host followed by digits is the
port, and any other ``:`` ends the entry."""


def split_catalog(value: str) -> list[str]:
    """Non-empty ``os.pathsep``-separated entries of a `CSTAR_CATALOG` value.

    Where the separator is ``:`` (Linux, macOS), a remote entry (see
    `is_remote_catalog_entry`) is read whole, so ``https://github.com/...`` and
    ``http://host:8080/...`` are one entry each.
    """
    if os.pathsep != ":":
        return [e for e in value.split(os.pathsep) if e]
    entries: list[str] = []
    start = 0
    while start < len(value):
        url = _CATALOG_URL.match(value, start)
        end = url.end() if url else value.find(":", start)
        if end < 0:
            end = len(value)
        if end > start:
            entries.append(value[start:end])
        start = end + 1
    return entries


def catalog_entries() -> list[str]:
    """Non-empty ``os.pathsep``-separated entries of ``CSTAR_CATALOG``, in order.

    The single parser for the variable: the catalog stack, its writable top layer,
    the wizard's catalog bar and the system file layers must all agree on which
    entry is which, including when the value carries leading or doubled
    separators (e.g. ``"$UNSET:/opt/shared"`` expanding to ``":/opt/shared"``).
    """
    return split_catalog(os.environ.get(ENV_CSTAR_CATALOG, ""))


def is_github_catalog_url(entry: str) -> bool:
    """Return True if a catalog entry looks like a GitHub repository URL."""
    return (
        entry.strip()
        .casefold()
        .startswith(("https://github.com/", "http://github.com/", "git@github.com:"))
    )


def is_remote_catalog_entry(entry: str) -> bool:
    """Return True if a catalog entry names a GitHub repository or an http(s) URL."""
    return _CATALOG_URL.match(entry) is not None


def is_bundled_catalog_entry(entry: str) -> bool:
    """Return True if a catalog entry is the literal that names the bundled catalog."""
    return entry.strip().casefold() == CATALOG_ENTRY_BUNDLED


@dataclass(frozen=True, slots=True)
class CatalogRoots:
    """The local directories of the catalog stack, top first, without the bundled one."""

    user: Path | None
    """Your own catalog: the first `CSTAR_CATALOG` entry (``~/cstar/catalog`` when
    unset), or `None` when that entry is remote or the bundled catalog."""
    shared: tuple[Path, ...]
    """The later local entries: catalogs a group shares."""

    @property
    def local(self) -> tuple[Path, ...]:
        """Every local root, top first."""
        return ((self.user,) if self.user else ()) + self.shared


def catalog_roots(entries: Sequence[str] | None = None) -> CatalogRoots:
    """Return the local directories `CSTAR_CATALOG` stacks, resolved, top first.

    Remote entries (GitHub, http), the bundled catalog, an entry that cannot be
    resolved (``~nosuchuser``) and a directory listed twice are left out; an unset
    or empty variable means the default user catalog. Never raises, since every
    system lookup asks it. Reads the process environment, so load the
    configuration file first.

    Parameters
    ----------
    entries : Sequence[str] | None
        The entries of a value `CSTAR_CATALOG` would hold (`cstar init` asks about
        the value it is about to write); by default those of the process
        environment.
    """
    if entries is None:
        entries = catalog_entries()
    entries = entries or [default_catalog_root(get_env_item(ENV_CSTAR_CATALOG))]
    bundled = BUNDLED_CATALOG_ROOT
    roots: list[Path | None] = []
    for entry in entries:
        if is_remote_catalog_entry(entry) or is_bundled_catalog_entry(entry):
            roots.append(None)
            continue
        try:
            root = Path(entry).expanduser().resolve()
        except (OSError, RuntimeError):
            roots.append(None)
            continue
        roots.append(None if root == bundled or root in roots else root)
    return CatalogRoots(
        user=roots[0], shared=tuple(r for r in roots[1:] if r is not None)
    )


ENV_CSTAR_STATE_HOME: t.Annotated[
    t.Literal["CSTAR_STATE_HOME"],
    EnvVar(
        "Environment variable used to override the home directory for C-Star state storage.",
        GROUP_FS,
        "~/.local/state/cstar",
        indirect_var="XDG_STATE_HOME",
        default_factory=indirect_default_factory,
    ),
] = "CSTAR_STATE_HOME"
"""Environment variable used to override the home directory for C-Star state storage."""

ENV_CSTAR_RUNID: t.Annotated[
    t.Literal["CSTAR_RUNID"],
    EnvVar(
        description="Unique run identifier used by the orchestrator.",
        group=GROUP_INTERNAL,
        default_factory=lambda _: generate_run_id(),
        persistable=False,
    ),
] = "CSTAR_RUNID"
"""Environment variable containing a unique run identifier used by the orchestrator."""

ENV_CSTAR_CONFIG_REPORTED: t.Annotated[
    t.Literal["CSTAR_CONFIG_REPORTED"],
    EnvVar(
        description="The configuration file whose ignored lines this process tree "
        "has already reported, so step subprocesses do not repeat the warning.",
        group=GROUP_INTERNAL,
        persistable=False,
    ),
] = "CSTAR_CONFIG_REPORTED"
"""The configuration file whose ignored lines have been reported to the user."""


@dataclass(frozen=True, slots=True)
class RemovedSetting:
    """What to tell someone who still exports a setting C-Star no longer reads."""

    guidance: str
    """What to do instead; read after "<NAME> has no effect; "."""
    refused: bool = False
    """Whether the commands it used to change refuse to run while it is exported
    (`cstar.cli.common.exit_on_refused_settings`), because ignoring it there would
    do more than was asked (a dry run becoming a real one)."""


_TIME_SPLIT_GUIDANCE: t.Final[str] = (
    "automatic time-splitting was removed; split the run into explicit workplan "
    'steps chained with `continue-from` (the wizard\'s "Chunk a run in time" '
    "recipe writes them)."
)
"""Guidance for the removed time-splitting settings."""


REMOVED_SETTINGS: t.Final[dict[str, RemovedSetting]] = {
    "CSTAR_CLI_DRY_RUN": RemovedSetting(
        "pass --dry-run to `cstar blueprint migrate` or `cstar admin clean`, or "
        "check a workplan without running it with `cstar workplan check`.",
        refused=True,
    ),
    "CSTAR_CLI_VERBOSE": RemovedSetting(
        "pass --verbose to `cstar blueprint run` or `cstar blueprint migrate` instead."
    ),
    "CSTAR_CLOBBER_WORKING_DIR": RemovedSetting(
        "pass --clobber to `cstar blueprint run` or `cstar blueprint migrate` "
        "instead (`--clobber <step|all>` for `cstar workplan submit`)."
    ),
    "CSTAR_FF_CLI_TEMPLATE_CREATE": RemovedSetting(
        "the `cstar template create` command was removed."
    ),
    "CSTAR_FF_CLI_WORKPLAN_COMPOSE": RemovedSetting(
        "the `cstar workplan compose` command was removed."
    ),
    "CSTAR_FF_CLI_WORKPLAN_GEN": RemovedSetting(
        "the `cstar workplan generate` command was removed."
    ),
    "CSTAR_FF_CLI_WORKPLAN_PLAN": RemovedSetting(
        "the `cstar workplan plan` command was removed."
    ),
    "CSTAR_FF_DEBUG_BUILD_MODE": RemovedSetting(
        "set CSTAR_DEBUG_BUILD_MODE=1 instead; developer mode no longer enables it."
    ),
    "CSTAR_FF_ORCH_TRX_TIMESPLIT": RemovedSetting(_TIME_SPLIT_GUIDANCE),
    "CSTAR_FF_ORCH_TRX_TIMESPLIT_FREQ": RemovedSetting(_TIME_SPLIT_GUIDANCE),
    "CSTAR_FF_ORCH_TRX_TIMESPLIT_LONGNAME": RemovedSetting(_TIME_SPLIT_GUIDANCE),
    "CSTAR_FF_SLURM_DISABLE_MT": RemovedSetting(
        "set CSTAR_SLURM_DISABLE_MT=1 instead; developer mode no longer enables it."
    ),
    "CSTAR_FRESH_CODEBASES": RemovedSetting(
        "pass --clobber to `cstar blueprint run` (`--clobber <step|all>` for "
        "`cstar workplan submit`) to start from an empty working directory instead."
    ),
    "CSTAR_IN_ACTIVE_ALLOCATION": RemovedSetting(
        "`cstar blueprint run` no longer submits a scheduler job; submit the "
        "blueprint with `cstar blueprint submit`, or run it inside an allocation."
    ),
    "CSTAR_NPROCS_POST": RemovedSetting(
        "output post-processing uses the cores available to the process, which "
        "runs on the same node as the model."
    ),
    "CSTAR_ORCH_DELAYS": RemovedSetting(
        "the orchestrator's polling intervals are fixed."
    ),
    "CSTAR_ORCH_LOCAL_DELAY": RemovedSetting(
        "the local launcher's polling interval is fixed."
    ),
    "CSTAR_ORCH_MAX_CONC": RemovedSetting(
        "the limit on concurrent disk operations is fixed."
    ),
    "CSTAR_ORCH_TRX_FREQ": RemovedSetting(_TIME_SPLIT_GUIDANCE),
    "CSTAR_SLURM_POST_SUBMIT_DELAY": RemovedSetting(
        "the delay after a SLURM submission is fixed."
    ),
}
"""Settings that were removed, mapped to guidance for anyone still exporting one.

An exported removed setting has no effect; the CLI warns about it, and the
commands a `refused` one used to change refuse to run while it is exported or
named in the configuration file (which skips it).
"""


RENAMED_SETTINGS: t.Final[dict[str, str]] = {
    "CSTAR_SLURM_ACCOUNT": "CSTAR_SCHEDULER_ACCOUNT",
    "CSTAR_SLURM_QUEUE": "CSTAR_SCHEDULER_QUEUE",
    "CSTAR_SLURM_MAX_WALLTIME": "CSTAR_SCHEDULER_MAX_WALLTIME",
    "CSTAR_SLURM_GPU_ACCOUNT": "CSTAR_SCHEDULER_GPU_ACCOUNT",
    "CSTAR_SLURM_GPU_QUEUE": "CSTAR_SCHEDULER_GPU_QUEUE",
}
"""Settings that were renamed, mapping each old name to its new one.

`load_user_config` reads an old name, exported or in the configuration file,
as the new name when the new name is not set, and warns. `--resume` translates
the old names a recorded run holds (`with_renamed_settings`), which stays after
the old names stop being read. The new names are literals here because
`cstar.orchestration.utils`, which defines them, imports this module.
"""

_V = t.TypeVar("_V")


def with_renamed_settings(environment: Mapping[str, _V]) -> dict[str, _V]:
    """Return a copy of `environment` with each old setting name renamed.

    An old name from `RENAMED_SETTINGS` becomes its new name; when both are
    present the new name's value is kept, unless it is `None` (a line written
    without ``=``). Other entries are copied unchanged.

    Parameters
    ----------
    environment : Mapping[str, _V]
        Settings by name, e.g. the environment a run recorded.

    Returns
    -------
    dict[str, _V]
        The renamed settings, with no old name left.
    """
    renamed = {
        RENAMED_SETTINGS[name]: value
        for name, value in environment.items()
        if name in RENAMED_SETTINGS
    }
    kept = {
        name: value
        for name, value in environment.items()
        if name not in RENAMED_SETTINGS and (value is not None or name not in renamed)
    }
    return {**renamed, **kept}


def _warn_renamed_setting(old: str) -> None:
    """Warn that the setting `old` was renamed and will stop being read."""
    # imported lazily: cstar.base.deprecation imports cstar.base.log, which
    # imports this module
    from cstar.base.deprecation import deprecated

    new = RENAMED_SETTINGS[old]
    # When the removal lands, move the old names to REMOVED_SETTINGS. Keep
    # with_renamed_settings: a run recorded before the rename still holds them,
    # and --resume must keep translating those.
    deprecated(
        what=f"The setting {old}",
        replacement=f"{new} (`cstar init` rewrites it in the configuration file)",
        removal="0.23.0",
    )


def _adopt_exported_old_names() -> None:
    """Export the new name of every old name the shell exports.

    The new name wins when both are exported with different values; the same
    value on both is a step subprocess inheriting this process's copy, and says
    nothing.
    """
    for old, new in RENAMED_SETTINGS.items():
        if (value := os.environ.get(old)) is None:
            continue
        if new not in os.environ:
            os.environ[new] = value
        elif os.environ[new] == value:
            continue
        _warn_renamed_setting(old)


@lru_cache
def discover_env_vars() -> dict[str, EnvItem]:
    """Return a mapping from env-var constant to the associated metadata."""
    container: dict[str, EnvItem] = {}
    modules: list[ModuleType] = [
        sys.modules[__name__],
        import_module("cstar.orchestration.utils"),
        import_module("cstar.base.feature"),
    ]

    for module in modules:
        hints = t.get_type_hints(module, include_extras=True)
        matches = {k: v for k, v in hints.items() if k.startswith(CONSTANT_PREFIX)}
        for var_name, hint in matches.items():
            actual = getattr(module, var_name)

            if not (meta := getattr(hint, "__metadata__", None)):
                continue

            if annotation := next((x for x in meta if isinstance(x, EnvVar)), None):
                container[actual] = EnvItem.from_env_var(annotation, actual)

    return container


def env_var_groups(include_internal: bool = False) -> dict[str, list[EnvItem]]:
    """Return a mapping from group-name to the associated list of env variables.

    Parameters
    ----------
    include_internal : bool
        Include the internal group, which C-Star sets for its own processes and
        which users never set.
    """
    groups: dict[str, list[EnvItem]] = defaultdict(list)

    for item in discover_env_vars().values():
        if include_internal or item.group != GROUP_INTERNAL:
            groups[item.group].append(item)

    return groups


def user_config_path() -> Path:
    """The user's configuration file, ``config.env`` under the config home.

    The config home is resolved from the process environment alone
    (``CSTAR_CONFIG_HOME``, then ``XDG_CONFIG_HOME``): the file cannot relocate
    itself. Imported lazily because ``cstar.execution.file_system`` imports this
    module.
    """
    from cstar.execution.file_system import DirectoryManager

    return DirectoryManager.config_home() / USER_CONFIG_FILENAME


def user_config_problems(names: Iterable[str]) -> list[str]:
    """Explain why each of `names` may not appear in the configuration file.

    A name passes when it is a registered, persistable setting that is not a
    feature flag; the list is empty when every name passes. An unregistered
    ``CSTAR_*`` name is reported with this build's version: it may be a typo, or
    a setting another version of C-Star reads.

    Parameters
    ----------
    names : Iterable[str]
        The keys to check, in the order to report them.

    Returns
    -------
    list[str]
        One message per offending name.
    """
    import cstar

    registry = discover_env_vars()
    problems: list[str] = []
    for name in names:
        if name in RENAMED_SETTINGS:
            problems.append(
                f"{name} was renamed {RENAMED_SETTINGS[name]}; use that name"
            )
        elif name in REMOVED_SETTINGS:
            problems.append(f"{name} has no effect; {REMOVED_SETTINGS[name].guidance}")
        elif (item := registry.get(name)) is None:
            if name.startswith(ENVVAR_PREFIX):
                version = cstar.__version__
                problems.append(f"{name} is not a setting C-Star {version} knows")
            else:
                problems.append(f"{name} is not a C-Star setting")
        elif item.group == GROUP_FF:
            problems.append(f"{name} is a feature flag; export it in the shell instead")
        elif not item.persistable:
            problems.append(f"{name} cannot be set from the configuration file")
    return problems


def missing_value_problem(name: str) -> str:
    """Explain a line that names a setting without ``=``."""
    return f"{name} has no value; write {name}=<value> or comment the line out"


def canonical_user_config_value(name: str, value: str) -> str:
    """Return `value` as the configuration file stores it for the setting `name`.

    A setting whose reader accepts several spellings of one value is stored in
    one: a log level in upper case. Every other setting's value is returned as
    it is.

    Parameters
    ----------
    name : str
        The setting's name.
    value : str
        The value as given.

    Returns
    -------
    str
        The value to store.

    Raises
    ------
    ValueError
        Naming the setting, the value and what the setting accepts, when `value`
        is not one the setting can take.
    """
    if name == ENV_CSTAR_LOG_LEVEL:
        # imported lazily: cstar.base.log imports this module
        from cstar.base.log import LogLevelChoices

        try:
            return LogLevelChoices(value).value
        except ValueError as ex:
            accepted = ", ".join(LogLevelChoices)
            msg = f"{name}={value!r} is not a log level; use one of {accepted}"
            raise ValueError(msg) from ex
    return value


def parse_user_config(path: Path) -> tuple[dict[str, str], dict[str, str]]:
    """Parse the configuration file at `path`, sorting its keys.

    A key that `user_config_problems` rejects is skipped rather than refused:
    the file may be shared with another version of C-Star, which may read a
    name this one removed or does not know yet. Values have ``~`` and ``$VAR``
    references expanded against the process environment, then go through
    `canonical_user_config_value`; a value it rejects is skipped like a bad
    name. A name in `RENAMED_SETTINGS` is read as its new name, unless the file
    also sets the new name, which then wins and the old line is skipped. A key
    written without a value (``CSTAR_X=``) yields an empty string, as an
    exported empty variable would; a name with no ``=`` is skipped too, rather
    than guessed at.

    Parameters
    ----------
    path : Path
        The file to read; a missing file reads as empty.

    Returns
    -------
    tuple[dict[str, str], dict[str, str]]
        The settings to apply, in file order, and the keys skipped, each mapped
        to why.

    Raises
    ------
    CstarUserConfigError
        Naming the file and why it cannot be read.
    """
    values, skipped, _ = _parse_user_config(path)
    return values, skipped


def _parse_user_config(
    path: Path,
) -> tuple[dict[str, str], dict[str, str], dict[str, str]]:
    """`parse_user_config`, and the old name each renamed setting was read from.

    Returns
    -------
    tuple[dict[str, str], dict[str, str], dict[str, str]]
        The settings to apply, the keys skipped with the reason, and the old
        name in `RENAMED_SETTINGS` that supplied each of the settings (by new
        name).
    """
    if not path.is_file():
        return {}, {}, {}

    try:
        entries = dotenv_values(path)
    except (OSError, UnicodeDecodeError) as ex:
        msg = f"The configuration file {path} cannot be read: {ex}"
        raise CstarUserConfigError(msg) from ex

    values: dict[str, str] = {}
    skipped: dict[str, str] = {}
    renamed_from: dict[str, str] = {}
    for file_name, value in entries.items():
        name = RENAMED_SETTINGS.get(file_name, file_name)
        if name != file_name:
            if entries.get(name) is not None:
                skipped[file_name] = (
                    f"{file_name} was renamed {name}, which this file also sets"
                )
                continue
            renamed_from[name] = file_name
        if problems := user_config_problems([name]):
            skipped[name] = problems[0]
        elif value is None:
            skipped[name] = missing_value_problem(name)
        else:
            expanded = os.path.expandvars(os.path.expanduser(value))
            try:
                values[name] = canonical_user_config_value(name, expanded)
            except ValueError as ex:
                skipped[name] = str(ex)
    return values, skipped, renamed_from


def read_user_config(path: Path) -> dict[str, str]:
    """The settings the configuration file at `path` supplies, in file order.

    The keys `parse_user_config` skips are left out.

    Raises
    ------
    CstarUserConfigError
        Naming the file and why it cannot be read.
    """
    return parse_user_config(path)[0]


@dataclass(frozen=True, slots=True)
class UserConfig:
    """What `load_user_config` found and exported."""

    path: Path
    """The configuration file that was looked for."""
    applied: Mapping[str, str]
    """The settings the file supplied to the environment, with the values it gave
    them; a setting the shell had already exported is not among them."""
    skipped: Mapping[str, str]
    """The keys the file names that were not applied, each mapped to why."""


@lru_cache
def load_user_config() -> UserConfig:
    """Export the user's configuration file into the environment, once per process.

    An old name in `RENAMED_SETTINGS` is first read as its new name, whether the
    shell exported it or the file holds it, with a deprecation warning. Each
    entry is applied with ``os.environ.setdefault``, so an exported variable
    always wins over the file, and the file over the defaults every reader of the
    environment falls back to (`EnvItem.value`, ``os.getenv``, pydantic settings,
    typer ``envvar`` bindings). Loading into the environment also means step
    subprocesses inherit the settings and a run record captures them.

    Each skipped key gets one line on stderr. The file's path is then exported as
    ``CSTAR_CONFIG_REPORTED``, so the step subprocesses that inherit it, which
    read the same file, do not repeat the lines.

    Called from the CLI root callback and from `CStarSystemManager` so library
    use loads it too; never at import time.

    Returns
    -------
    UserConfig
        The file's path, the settings it supplied and the keys it skipped.

    Raises
    ------
    CstarUserConfigError
        Naming the file and why it cannot be read.
    """
    _adopt_exported_old_names()
    path = user_config_path()
    values, skipped, renamed_from = _parse_user_config(path)
    if skipped and os.environ.get(ENV_CSTAR_CONFIG_REPORTED) != str(path):
        for problem in skipped.values():
            print(f"Ignoring a line in {path}: {problem}", file=sys.stderr)
        os.environ[ENV_CSTAR_CONFIG_REPORTED] = str(path)

    applied = {name: value for name, value in values.items() if name not in os.environ}
    for name, value in applied.items():
        os.environ.setdefault(name, value)
        if name in renamed_from:
            _warn_renamed_setting(renamed_from[name])
    return UserConfig(path=path, applied=applied, skipped=skipped)


def load_user_config_for_repair() -> UserConfig:
    """`load_user_config`, or an empty record of the same file when it refuses it.

    For the commands that repair the file (``cstar init``, ``cstar env``), which
    the CLI root callback lets run when the file is refused; the callback has
    already printed why.
    """
    try:
        return load_user_config()
    except CstarUserConfigError:
        return UserConfig(path=user_config_path(), applied={}, skipped={})


USER_CONFIG_HEADER: t.Final[str] = """\
# C-Star configuration. Settings here apply to every cstar command; an exported
# environment variable of the same name takes precedence. Lines starting with
# `#` are comments; uncomment a setting and give it a value to use it.
"""
"""The comment block that opens a rendered configuration file."""


def render_setting_block(item: EnvItem, value: str | None = None) -> str:
    """Render one setting as a commented description followed by its line.

    Parameters
    ----------
    item : EnvItem
        The setting to render.
    value : str | None
        The value to set; `None` renders the setting commented out (``# NAME=``).

    Returns
    -------
    str
        The block, ending in a newline.
    """
    description = textwrap.fill(
        item.description, width=78, initial_indent="# ", subsequent_indent="# "
    )
    default = f"# Default: {item.default or NOT_SET}"
    line = (
        f"{item.name}={format_user_config_value(value)}"
        if value is not None
        else f"# {item.name}="
    )
    return f"{description}\n{default}\n{line}\n"


def format_user_config_value(value: str) -> str:
    """Quote a value when the dotenv format would otherwise misread it.

    A bare value runs to the end of the line, except that `` #`` begins a
    comment and a leading quote starts a quoted value; quoting protects
    whitespace, ``#`` and a quote character. ``~`` and ``$VAR`` are still
    expanded when the file is read, quoted or not.
    """
    if (
        not value
        or any(c.isspace() for c in value)
        or "#" in value
        or value[0] in "\"'"
    ):
        escaped = value.replace("\\", "\\\\").replace('"', '\\"')
        return f'"{escaped}"'
    return value


def read_by_another_version(name: str) -> bool:
    """Whether another version of C-Star may read `name` from the file.

    True for a setting this version removed (an older one reads it) and for a
    ``CSTAR_*`` name this version does not know (a newer one may read it).
    """
    return name in REMOVED_SETTINGS or (
        name.startswith(ENVVAR_PREFIX) and name not in discover_env_vars()
    )


def render_unrecognised_block(name: str, value: str | None, problem: str) -> str:
    """Render a line this version will not apply, under `problem`, the reason
    `parse_user_config` skips it.

    The line stays active when another version of C-Star may read it (a name this
    version removed or does not know, or a value this version does not accept),
    so a file shared between versions keeps working for both; otherwise it is
    commented out.
    """
    reason = textwrap.fill(
        problem, width=78, initial_indent="# ", subsequent_indent="# "
    )
    if value is None:
        line = f"# {name}"
    # a name this version accepts was skipped for its value
    elif read_by_another_version(name) or not user_config_problems([name]):
        line = f"{name}={format_user_config_value(value)}"
    else:
        line = f"# {name}={format_user_config_value(value)}"
    return f"{reason}\n{line}\n"


UNRECOGNISED_SECTION_NOTE: t.Final[str] = """\
# C-Star skips these lines with a warning. A setting another version of C-Star
# may read is kept as it was; the others are commented out, and a later rewrite
# of this file drops them.
"""
"""The note that opens the section of lines a rendered file kept but will not apply."""


def render_user_config(
    values: Mapping[str, str],
    unrecognised: Mapping[str, tuple[str | None, str]] | None = None,
) -> str:
    """Render a whole configuration file from the registry.

    Every persistable, user-facing setting gets a block; those in `values` are
    set, the rest are commented out so the file documents what can be set. The
    lines in `unrecognised` follow in a section of their own, each under the
    reason this version will not apply it (`render_unrecognised_block`).

    Parameters
    ----------
    values : Mapping[str, str]
        The settings to set, by name; each must pass `user_config_problems`.
    unrecognised : Mapping[str, tuple[str | None, str]] | None
        Lines from an earlier file that this version will not apply, by name, with
        their values as written (`None` for a name written without ``=``) and the
        reason `parse_user_config` skips each.

    Returns
    -------
    str
        The file content.

    Raises
    ------
    CstarUserConfigError
        Naming every key that may not be set.
    """
    if problems := user_config_problems(values.keys()):
        listing = "\n".join(f"  - {problem}" for problem in problems)
        raise CstarUserConfigError(f"Settings that cannot be written:\n{listing}")

    sections = [USER_CONFIG_HEADER]
    for group, items in env_var_groups(include_internal=False).items():
        blocks = [
            render_setting_block(item, values.get(item.name))
            for item in sorted(items, key=lambda x: x.name)
            if item.persistable and item.group != GROUP_FF
        ]
        if blocks:
            sections.append(
                f"\n# {'-' * 76}\n# {group}\n# {'-' * 76}\n\n" + "\n".join(blocks)
            )
    if unrecognised:
        import cstar

        blocks = [
            render_unrecognised_block(name, value, problem)
            for name, (value, problem) in unrecognised.items()
        ]
        title = f"Not applied by C-Star {cstar.__version__}"
        sections.append(
            f"\n# {'-' * 76}\n# {title}\n# {'-' * 76}\n{UNRECOGNISED_SECTION_NOTE}\n"
            + "\n".join(blocks)
        )
    return "".join(sections)
