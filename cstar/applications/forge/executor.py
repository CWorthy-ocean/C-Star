"""
ForgeExecutor - Pydantic-based builder for C-Star blueprints.

This class provides a Pydantic-based interface for building UclaRomsBlueprint objects.
"""

from __future__ import annotations

import asyncio
import copy
import logging
import shutil
import warnings
from contextlib import contextmanager
from datetime import datetime
from pathlib import Path
from typing import Any, cast

import roms_tools as rt
import xarray as xr
import yaml
from pydantic import (
    BaseModel,
    ConfigDict,
    Field,
    PrivateAttr,
    ValidationError,
    model_validator,
)
from roms_tools.setup.utils import check_and_set_boundaries

import cstar.applications.ucla_roms.models as cstar_models
from cstar.applications.forge import input_generator, source_datasets
from cstar.applications.forge.blueprint import (
    CDR_MODES,
    CHILD_GRID_NETCDF_STEM_PREFIX,
    DEFAULT_EMITTED_APPLICATION,
    NESTING_NETCDF_STEM_PREFIX,
    NESTING_PERIOD_DEFAULT,
    RUNTIME_GRID_KWARGS,
    CarbonateSensitivitySpec,
    EmittedApplication,
    Forcing,
    NestedChild,
    OpenBoundaries,
    UserProvidedFile,
    emitted_blueprint_description,
    emitted_blueprint_filename,
    grid_build_kwargs,
    infer_cdr_mode,
    require_grid_file_vertical_coordinate,
    vert_kwargs_from_grid_kwargs,
)
from cstar.applications.forge.engine import builds_marbl, check_derived_overrides
from cstar.applications.forge.file_system import (
    BLUEPRINTS_DIR_NAME,
    BUILDS_DIR_NAME,
    COMPILE_TIME_DIR_NAME,
    INPUT_DATA_DIR_NAME,
    RUN_TIME_DIR_NAME,
    TEMPLATES_DIR_NAME,
)
from cstar.applications.forge.host import HostPaths
from cstar.applications.forge.namelist_model import (
    APPLICATION_CONTEXT,
    bgc_mode_from_cppdefs,
    build_namelist,
    cdr_nz_chd_from_file,
    check_bgc_tracer_count,
    check_cdr_forcing_mode,
    check_cdr_lite_mode_roms,
    check_cdr_lite_sections,
    check_cdr_output_sections,
    check_cdr_releases,
    check_diagnostics_pio,
    check_forcing_coverage,
    check_marbl_bgc_inputs,
    check_marbl_bgc_needs_marbl,
    check_marbl_only_outputs,
    check_marbl_step_averages,
    check_output_cadence,
    check_output_streams_divide_rst,
    check_parabolic_splines,
    check_restoring_flux_output,
    check_river_tracer_counts,
    check_rst_period_divisible,
    check_settings_supported,
    check_tracer_advection,
    check_upscaled_cdr_lite_tracer_counts,
    cppdefs_for_precheck,
    ensure_cdr_output_marbl_diagnostics,
    n_tracers_from_param,
    namelist_ref_for_application,
    namelist_schema_for,
    normalize_legacy_sections,
    output_precheck_applies_to,
    prune_version_gated_sections,
    run_time_settings_for_ref,
)
from cstar.applications.forge.settings import render_roms_settings, write_roms_namelist
from cstar.applications.forge.templates import (
    bundled_template_dir,
    copy_template_files,
    hash_template_files,
    template_cache_key,
)
from cstar.applications.forge.user_files import verify_user_file
from cstar.applications.forge.util import mem_log
from cstar.applications.ucla_roms_gpu.models import (
    APP_NAME as GPU_APP_NAME,
)
from cstar.applications.ucla_roms_gpu.models import (
    TilingParameterSet,
    UclaRomsGpuBlueprint,
)
from cstar.base.additional_code import AdditionalCode
from cstar.base.exceptions import CstarExpectationFailed
from cstar.base.utils import generate_schema_ref
from cstar.execution.file_system import DirectoryManager
from cstar.orchestration.models import Resource
from cstar.orchestration.serialization import (
    load_blueprint,
    read_blueprint_raw,
    relativize_locations,
)
from cstar.roms.namelist import (
    gpu_namelist_schema_for_ref,
    is_commit_hash,
    release_ref_for_remote,
)
from cstar.roms.precheck import check_gpu_array_sizes, check_gpu_features

log = logging.getLogger(__name__)


def _schedule_coroutine(coro):
    """
    Schedule a coroutine on the running loop, returns a Task.

    This is needed for seamless execution of async co-routines (like running a cstar worker) from Jupyter notebooks.
    """
    try:
        loop = asyncio.get_running_loop()
        return loop.create_task(coro)
    except RuntimeError:
        # No running loop, just run it directly
        return asyncio.run(coro)


class DatasetsDict(dict):
    """Dictionary-like class that supports method call with key parameter."""

    def __call__(self, key: str | None = None):
        """
        Return a specific dataset by key, or the whole dictionary if key is None.

        Parameters
        ----------
        key : str, optional
            Key to retrieve. If None, returns self.

        Returns
        -------
        Union[xr.Dataset, List[xr.Dataset], dict]
            The dataset(s) for the key, or the whole dictionary if key is None.
        """
        if key is None:
            return self
        return self.get(key)


def _deep_merge_settings_dict(target: dict[str, Any], update: dict[str, Any]) -> None:
    """
    Recursively merge ``update`` into ``target`` (mutates ``target`` in place).

    Nested dicts are merged key-by-key. Any key whose new value is not a dict,
    or whose existing value is not a dict, replaces the value at that key.
    """
    for k, v in update.items():
        if k in target and isinstance(target[k], dict) and isinstance(v, dict):
            _deep_merge_settings_dict(target[k], v)
        else:
            target[k] = copy.deepcopy(v)


def _merged_settings(*layers: dict[str, Any]) -> dict[str, Any]:
    """A deep merge of ``layers`` (later wins) into a new dict, none mutated."""
    merged: dict[str, Any] = {}
    for layer in layers:
        _deep_merge_settings_dict(merged, layer)
    return merged


@contextmanager
def _suppress_pydantic_warnings():
    """Suppress the Pydantic UserWarnings expected when reading/serializing a
    blueprint built with ``model_construct`` (placeholder/partial values don't
    match the declared field types).
    """
    with warnings.catch_warnings():
        warnings.filterwarnings("ignore", category=UserWarning, module="pydantic")
        warnings.filterwarnings("ignore", category=UserWarning, module="pydantic.main")
        warnings.filterwarnings("ignore", message=".*Pydantic.*", category=UserWarning)
        warnings.filterwarnings(
            "ignore", message=".*serializer.*", category=UserWarning
        )
        yield


# Parts of roms-tools' messages for a grid its topography data does not cover,
# or custom points that cannot be interpolated. Matched as substrings so a
# wording tweak upstream degrades to the plain error.
_TOPO_COVERAGE_MARKERS = (
    "NaN values found in regridded topography",
    "The custom topography ",
    "does not intersect with dataset",
    "do not span an area",
)
# The ones among them that already state what is wrong with custom scattered
# points (their coverage rule, or points on a line); the others get Forge's
# "lie fully inside the file's coverage" advice.
_TOPO_SELF_EXPLAINED_MARKERS = (
    "The custom topography data does not cover",
    "do not span an area",
)
_GRID_LABELS = {
    "parent": "parent grid (domain.grid_kwargs_parent)",
    "self": "grid (domain.grid_kwargs)",
}


def _describe_grid_kwargs(gk: dict[str, Any]) -> str:
    """One-line summary of a grid_kwargs dict for error messages: the defining
    kwargs plus an approximate geographic footprint (spherical arithmetic from
    center/size, ignoring ``rot`` -- indicative, not exact).
    """
    keys = ("nx", "ny", "size_x", "size_y", "center_lon", "center_lat", "rot")
    parts = [f"{k}={gk[k]}" for k in keys if k in gk]
    summary = ", ".join(parts)
    try:
        import math

        lat = float(gk["center_lat"])
        lon = float(gk["center_lon"])
        half_lat = float(gk["size_y"]) / 2.0 / 111.2
        half_lon = float(gk["size_x"]) / 2.0 / (111.32 * math.cos(math.radians(lat)))
        summary += (
            f"; approx. footprint lon [{lon - half_lon:.2f}, {lon + half_lon:.2f}], "
            f"lat [{lat - half_lat:.2f}, {lat + half_lat:.2f}] (rotation ignored)"
        )
    except (KeyError, TypeError, ValueError, ZeroDivisionError):
        pass
    return summary


def emitted_blueprint_data(
    data: dict[str, Any], *, application: str, tiling: TilingParameterSet | None
) -> dict[str, Any]:
    """The blueprint document of `application`, from the ``ucla_roms`` blueprint dump.

    Forge assembles the ``ucla_roms`` shape through every stage; this is the one
    place that turns it into the shape of the application it emits for.

    Parameters
    ----------
    data : dict
        The JSON dump of the ``ucla_roms``-shaped blueprint.
    application : str
        The application the emitted blueprint runs with.
    tiling : TilingParameterSet or None
        The GPU tiling (``ucla_roms_gpu`` only), which replaces ``partitioning``.

    Returns
    -------
    dict
        `data` unchanged for ``ucla_roms``. For ``ucla_roms_gpu``, a copy with
        ``code`` cut to the repositories the GPU build uses (``roms``, ``run_time``),
        ``tiling`` in place of ``partitioning``, and the application name, schema
        version and ``$schema`` reference of ``UclaRomsGpuBlueprint``.
    """
    if application != GPU_APP_NAME:
        return data
    if tiling is None:
        raise ValueError(f"{GPU_APP_NAME} needs a tiling")
    schema_version = UclaRomsGpuBlueprint.model_fields["schema_version"].default
    gpu = {k: v for k, v in data.items() if k not in ("partitioning", "code")}
    gpu["code"] = {k: data["code"][k] for k in ("roms", "run_time")}
    gpu["tiling"] = tiling.model_dump(mode="json", exclude_none=True)
    gpu["application"] = GPU_APP_NAME
    gpu["schema_version"] = schema_version
    if "$schema" in gpu:
        gpu["$schema"] = generate_schema_ref(GPU_APP_NAME, schema_version)
    return gpu


class ForgeExecutor(BaseModel):
    """
    Builder for C-Star UclaRomsBlueprint specifications.

    This class provides a Pydantic-based interface for constructing and
    managing a UCLA-ROMS blueprint. It builds up the blueprint in memory
    across three steps, and persists it to disk exactly once, at the end:

    1. **Initialization** (`model_post_init()` / `_initialize_ucla_roms_blueprint()`):
       - Blueprint structure initialized in memory with placeholder data
       - Settings dictionaries initialized from model defaults

    2. **Input generation** (`generate_inputs()`):
       - Source data prepared, input files generated (grid, initial conditions, forcing)
       - In-memory blueprint updated with actual data file locations
       - In-memory settings updated with input-specific values

    3. **Build configuration** (`configure_build()`):
       - Jinja2 templates rendered with current settings
       - Blueprint updated with rendered code locations
       - **Blueprint persisted to disk** -- the only time this happens

    `run()` then hands the persisted blueprint's path to C-Star for execution.

    **Settings:**

    The compile-time (``cppdefs``) and run-time (namelist) settings are seeded from the
    resolved ``resolved_settings`` (the ForgeBlueprint ``model_settings``); ``configure_build``
    can overlay further overrides on top.

    **Key Concepts:**

    - Settings are stored in a sidecar YAML file (not in blueprint itself)
    - The blueprint is persisted to disk exactly once, in `configure_build()`
    - Grid object is created during initialization and reused throughout
    - Source data can be prepared independently via `ensure_source_data()`
    - All produced artifacts (inputs, blueprint, build, run output) live under the
      injected ``host.working_dir``.

    """

    model_config = ConfigDict(extra="forbid", populate_by_name=True)

    # User inputs
    description: str = "Generated blueprint"
    name: str  # the blueprint's canonical name (ForgeBlueprint.name, stored)
    grid_name: str  # results-affecting: SourceDatasets keys its cache filenames off it
    grid_kwargs: dict[str, Any]
    grid_kwargs_parent: dict[str, Any] | None = Field(
        default=None, validate_default=False
    )
    children: dict[str, NestedChild] = Field(default_factory=dict)
    nest_period: float = Field(default=NESTING_PERIOD_DEFAULT, gt=0)
    grid_file: UserProvidedFile | None = Field(
        default=None,
        validate_default=False,
        description=(
            "A user-supplied pre-made grid netCDF (from ForgeBlueprint "
            "``domain.grid_file``), used in place of building the grid from "
            "``grid_kwargs``. When set, ``model_post_init`` verifies it "
            "(``cstar.applications.forge.user_files.verify_user_file``), skips "
            "topography resolution (already baked into the file), and loads the "
            "grid via ``rt.Grid(filename=...)``; nesting is unsupported alongside "
            "it (the ForgeBlueprint schema already forbids the combination)."
        ),
    )
    topography_source: str = Field(
        default="ETOPO5",
        description=(
            "Topography data-source name (from ForgeBlueprint ``domain.topography_source``). "
            "``ETOPO5`` uses roms-tools' built-in fetch at grid build; any other supported "
            "source (e.g. ``SRTM15``) is staged by Forge and injected into every "
            "``grid_kwargs`` as ``{'name', 'path'}`` before the grid is constructed."
        ),
    )
    topography_path: str | None = Field(
        default=None,
        description=(
            "Explicit path to a custom topography file (from ForgeBlueprint "
            "``domain.topography_path``). When set, it is used verbatim instead of "
            "staging/fetching, for any source name."
        ),
    )
    open_boundaries: OpenBoundaries
    partitioning: cstar_models.PartitioningParameterSet
    emitted_application: EmittedApplication = Field(
        default=DEFAULT_EMITTED_APPLICATION,
        description=(
            "The application the emitted blueprint runs with (from the ForgeBlueprint "
            "``emitted_application``). Every stage assembles the ``ucla_roms`` shape; "
            "``persist`` converts it once, through ``emitted_blueprint_data``."
        ),
    )
    tiling: TilingParameterSet | None = Field(
        default=None,
        description=(
            "How a ``ucla_roms_gpu`` blueprint is split over GPUs and nodes; set if "
            "and only if ``emitted_application`` is ``ucla_roms_gpu``."
        ),
    )
    start_date: datetime = Field(alias="start_time")
    end_date: datetime = Field(alias="end_time")
    cdr_mode: str = Field(
        default="none",
        description=(
            "Which of the five CDR modes drives CDR forcing/output for this run "
            "(from ForgeBlueprint ``cdr.mode`` -- see ``CdrSpec.mode``'s "
            "docstring): 'none' / 'simple' / 'yaml' / 'netcdf' / 'upscaled'. "
            "'upscaled' means CDR tracers are supplied by C-Star's runtime "
            "orchestrator, not generated here: no generation step runs (neither "
            "cdr_forcing nor cdr_forcing_file is populated for this mode), and "
            "RomsInputGenerator emits a placeholder Resource instead -- see "
            "input_generator.UPSCALED_CDR_PLACEHOLDER_LOCATION. Backward-compat: a "
            "caller constructing the executor directly with cdr_forcing/"
            "cdr_forcing_file set but cdr_mode left at its default 'none' gets "
            "the mode inferred ('yaml' for cdr_forcing, 'netcdf' for "
            "cdr_forcing_file -- see ``_resolve_cdr_mode``), so pre-CdrSpec "
            "callers keep working unchanged."
        ),
    )
    cdr_forcing: dict | None = Field(
        default=None,
        alias="CDR_forcing",
        validate_default=False,
    )
    cdr_forcing_file: UserProvidedFile | None = Field(
        default=None,
        validate_default=False,
        description=(
            "A user-supplied pre-made CDR-forcing netCDF (from ForgeBlueprint "
            "``cdr.cdr_forcing_file``), used in place of building one via "
            "``rt.CDRForcing`` from ``cdr_forcing``. Mutually exclusive with "
            "``cdr_forcing`` (the ForgeBlueprint schema already forbids the "
            "combination); verified and staged directly in "
            "``input_generator._generate_cdr_forcing``'s custom-file branch."
        ),
    )
    carbonate_sensitivity: CarbonateSensitivitySpec | None = Field(
        default=None,
        validate_default=False,
        description=(
            "User-supplied carbonate sensitivity files (from ForgeBlueprint "
            "``carbonate_sensitivity``) a ``bgc_mode: cdr_lite`` build reads as "
            "surface forcing; staged by ``input_generator``'s "
            "``forcing.carbonate_sensitivity`` step. ``None`` leaves them to the "
            "``carbonate-sensitivity-from`` workplan directive."
        ),
    )
    forcing_override: dict[str, Any] | None = Field(
        default=None,
        validate_default=False,
        description=(
            "When provided, overrides model_spec.inputs for initial_conditions and forcing "
            "categories. Set by process_forge_blueprint when cfg.sources contains an authored "
            "ForcingSpec selection; ignored when None (model defaults are used)."
        ),
    )
    forcing: Forcing | None = Field(
        default=None,
        validate_default=False,
        exclude=True,
        description=(
            "The ForgeBlueprint ``forcing`` section, kept whole for the build-time "
            "check that a MARBL run's boundary forcing and initial conditions carry "
            "BGC sources (``check_marbl_bgc_inputs``); ``forcing_override`` holds "
            "only the generator's dict form of it. ``None`` (a caller that builds "
            "the executor directly) skips that check."
        ),
    )
    model_reference_date: datetime | None = Field(
        default=None,
        validate_default=False,
        description=(
            "ROMS model reference date (t=0). Forwarded to every rt object that accepts it. "
            "None uses the roms-tools default (2000-01-01)."
        ),
    )
    host: HostPaths | None = Field(
        default=None,
        validate_default=False,
        exclude=True,
        description=(
            "Injected runtime location (working_dir + source_data_cache + machine "
            "identity). Required for all produced-artifact paths and source-data caching; "
            "the executor reads no host paths from cstar.applications.forge.config."
        ),
    )
    verbose: bool = Field(
        default=False,
        exclude=True,
        description=(
            "Runtime diagnostic flag (not results-affecting, never serialized): enables "
            "timestamped executor logging, verbose=True on the roms-tools calls that "
            "support it (Grid, align_grids, make_nesting_info), and timing/memory "
            "instrumentation around every roms-tools constructor and .save()."
        ),
    )
    source_dataset_keys: list[str] | None = Field(
        default=None,
        validate_default=False,
        description=(
            "Resolved source-dataset keys to prepare (from the ForgeBlueprint ``datasets``). "
            "Distinct from the ``datasets`` property, which returns the *loaded* datasets."
        ),
    )
    resolved_datasets: dict[str, dict] | None = Field(
        default=None,
        validate_default=False,
        description=(
            "Snapshot of ForgeBlueprint.forcing.resolved_datasets (logical name -> "
            "{dataset_key, dataset_id, url, streamable}). Authoritative for key/"
            "streamable resolution at processing time (fed into SourceDatasets); "
            "source_registry is the fallback for names not in the snapshot."
        ),
    )
    resolved_settings: dict[str, Any] | None = Field(
        default=None,
        validate_default=False,
        description=(
            "Fully-resolved, host-independent settings (the ForgeBlueprint ``model_settings``): "
            "a flat mapping with ``cppdefs`` (compile-time) alongside every namelist "
            "(run-time) section. When set, it is the authoritative base for the compile-time "
            "and run-time settings dictionaries (the executor no longer re-derives them from "
            "the catalog ModelSpec). None keeps the legacy ModelSpec-derived base "
            "(transitional; being phased out)."
        ),
    )
    code_spec: Any | None = Field(
        default=None,
        validate_default=False,
        description=(
            "The ForgeBlueprint ``code`` (roms + marbl repos and compile-/run-time template "
            "refs). The blueprint code repository and the template render directories are "
            "built from it. Required (fed by from_forge_blueprint)."
        ),
    )
    # Internal attributes (computed/loaded)
    ucla_roms_blueprint: cstar_models.UclaRomsBlueprint | None = Field(
        default=None, init=False, validate_default=False, validate_assignment=False
    )
    src_data: source_datasets.SourceDatasets | None = Field(
        default=None, init=False, validate_default=False
    )
    grid: rt.Grid | None = Field(
        default=None, init=False, validate_default=False, exclude=True
    )
    grid_parent: rt.Grid | None = Field(
        default=None, init=False, validate_default=False, exclude=True
    )
    grid_children: dict[str, rt.Grid] = Field(
        default_factory=dict, init=False, exclude=True
    )
    _datasets: dict[str, xr.Dataset | list[xr.Dataset]] | None = PrivateAttr(
        default=None
    )
    _inputs_generated: bool = PrivateAttr(default=False)
    # Topography dataset names used ONLY via explicit paths, recorded in
    # model_post_init from the blueprint's own (name, path) pairs -- BEFORE the
    # grid_kwargs dicts are rewritten with resolved {'name','path'} dicts (after
    # which every staged source looks like an explicit path). See
    # _explicit_path_topography_names / ensure_source_data.
    _explicit_topo_names: set[str] | None = PrivateAttr(default=None)
    _cstar_simulation: Any | None = PrivateAttr(default=None)
    _settings_compile_time: dict[str, Any] = PrivateAttr(default_factory=dict)
    _settings_run_time: dict[str, Any] = PrivateAttr(default_factory=dict)

    @model_validator(mode="after")
    def _validate_tiling(self) -> ForgeExecutor:
        """A ``ucla_roms_gpu`` executor carries a tiling that matches ``partitioning``."""
        gpu = self.emitted_application == GPU_APP_NAME
        if gpu != (self.tiling is not None):
            raise ValueError(
                f"tiling must be set if and only if emitted_application is "
                f"{GPU_APP_NAME!r}; got emitted_application="
                f"{self.emitted_application!r} and tiling={self.tiling!r}"
            )
        if self.tiling is not None and (
            (self.tiling.n_procs_x, self.tiling.n_procs_y)
            != (self.partitioning.n_procs_x, self.partitioning.n_procs_y)
        ):
            raise ValueError(
                f"tiling ({self.tiling.n_procs_x} x {self.tiling.n_procs_y}) must "
                f"match partitioning ({self.partitioning.n_procs_x} x "
                f"{self.partitioning.n_procs_y})"
            )
        return self

    @model_validator(mode="after")
    def _validate_dates(self) -> ForgeExecutor:
        """Validate that start_date precedes end_date."""
        if self.end_date <= self.start_date:
            raise ValueError("end_date must be after start_date")
        return self

    @model_validator(mode="after")
    def _resolve_cdr_mode(self) -> ForgeExecutor:
        """Validate ``cdr_mode`` and, for backward compat, infer it when a caller
        constructs the executor directly (bypassing ``from_forge_blueprint``/
        ``CdrSpec``) with ``cdr_forcing``/``cdr_forcing_file`` set but ``cdr_mode``
        left at its default ``"none"``. Never overrides an explicitly-set mode
        (including an explicit ``"none"`` alongside a set field, which the
        existing generated/custom-file branches would already accept).
        """
        if self.cdr_mode not in CDR_MODES:
            raise ValueError(
                f"cdr_mode must be one of {CDR_MODES}, got {self.cdr_mode!r}"
            )
        if self.cdr_mode == "none":
            # Shared with the v6->v7 migration and the resolver's convenience
            # kwargs -- the three entry points can't drift apart.
            self.cdr_mode = infer_cdr_mode(self.cdr_forcing, self.cdr_forcing_file)
        return self

    def _require_host(self) -> HostPaths:
        """Return the injected host, raising a clear error if it was not provided.

        Every produced-artifact path routes under ``host.working_dir``; the executor
        reads no host paths from ``cstar.applications.forge.config``, so a host is mandatory.
        """
        if self.host is None:
            raise ValueError(
                "ForgeExecutor requires an injected host (HostPaths). Construct it via "
                "ForgeExecutor.from_forge_blueprint(cfg, host=...) or pass host=... directly."
            )
        return self.host

    @property
    def input_data_dir(self) -> Path:
        """Directory for generated input NetCDF files (grid, forcing, etc.)."""
        return self._require_host().working_dir / INPUT_DATA_DIR_NAME

    def _build_grid(self, label: str, grid_kwargs: dict[str, Any]) -> Any:
        """``rt.Grid(**grid_kwargs)`` for one of the (up to three) grids the
        executor builds, with roms-tools' failures for a grid outside its
        topography data re-raised naming WHICH grid failed and its approximate
        footprint.

        roms-tools' message only says "the ROMS grid ... is not fully contained
        within the topography dataset" -- but a nested setup builds the parent,
        this grid and the child, each against its own resolved topography (see
        ``_nested_topography_pair``), and the parent is typically far larger
        than the grid the user previewed. Without the label the user is left
        checking the wrong grid against the wrong dataset's coverage.

        Forge's own grid_kwargs keys (a ``verbose`` copy, a nesting ``metadata``
        block) are left out: see :func:`grid_build_kwargs`.
        """
        ignored = sorted(RUNTIME_GRID_KWARGS & grid_kwargs.keys())
        if ignored:
            log.debug(
                "Grid(%s): ignoring %s in grid_kwargs; the executor's verbose=%s wins",
                label,
                ", ".join(ignored),
                self.verbose,
            )
        build_kwargs = grid_build_kwargs(grid_kwargs)
        with mem_log(f"Grid({label})", enabled=self.verbose):
            try:
                return rt.Grid(**build_kwargs, verbose=self.verbose)
            except ValueError as exc:
                if not any(marker in str(exc) for marker in _TOPO_COVERAGE_MARKERS):
                    raise
                grid_label = _GRID_LABELS.get(label, label)
                if label == "self" and (self.grid_kwargs_parent or self.children):
                    grid_label = f"main {grid_label}"
                # roms-tools explains custom scattered data itself; a gridded
                # custom file fails like a named dataset and gets the advice
                coverage = (
                    ""
                    if any(m in str(exc) for m in _TOPO_SELF_EXPLAINED_MARKERS)
                    else "This grid must lie fully inside its topography file's "
                    "longitude/latitude coverage (plus a few cells' margin) -- "
                    "check the footprint above against that file's lon/lat range. "
                )
                raise ValueError(
                    f"Building {grid_label} failed: {exc}\n"
                    f"  grid: {_describe_grid_kwargs(grid_kwargs)}\n"
                    f"  topography_source: {grid_kwargs.get('topography_source')}\n"
                    f"  {coverage}"
                    "A nested parent/child grid can name its own topography_source/"
                    "topography_path inside grid_kwargs_parent/children[<name>].grid_kwargs."
                ) from exc

    def _resolve_topography_source(
        self, name: str | None = None, path: str | None = None
    ) -> dict[str, str] | None:
        """Stage a non-ETOPO5 topography file and return the roms-tools
        ``topography_source`` dict (``{'name', 'path'}``), or ``None`` for ETOPO5
        (which roms-tools fetches itself at grid build). An explicit ``path``
        short-circuits this and is used verbatim for any source.

        ``name``/``path`` default to the domain-level ``topography_source`` /
        ``topography_path``; a nested grid (parent/child) passes its own pair --
        see :meth:`_nested_topography_pair`.

        The topo file is a plain download requiring no grid, so it can be staged
        here — before grid construction — which resolves the ordering constraint
        that topography is a prerequisite of the grid it is built into. ``name`` is
        emitted as a plain string (never the ``TopographySource`` enum) so it is
        safe to serialize when the grid is later written to YAML.
        """
        if name is None:
            name = getattr(self.topography_source, "value", self.topography_source)
            path = self.topography_path
        name = str(getattr(name, "value", name))
        # An explicit custom path overrides staging/fetch, regardless of source name.
        if path:
            return {"name": name, "path": str(path)}
        if name == "ETOPO5":
            return None
        sd = source_datasets.SourceDatasets(
            datasets=[name],
            source_data_dir=self._require_host().source_data_cache,
        )
        sd.prepare_all()
        return {"name": name, "path": str(sd.path_for_source(name))}

    def _nested_topography_pair(
        self, grid_kwargs: dict[str, Any]
    ) -> tuple[str, str | None]:
        """The ``(name, path)`` topography pair a nested grid's kwargs dict
        (``grid_kwargs_parent`` / a child's ``grid_kwargs``) resolves to.

        Both keys are optional in the dict and are *inputs to Forge*, not
        ``rt.Grid`` kwargs (they're popped before the build):

        * neither key: inherit the domain-level ``topography_source`` AND
          ``topography_path`` (the pre-existing behaviour -- every grid built
          against the same file);
        * ``topography_source`` only: that dataset at its default (staged/fetched)
          location -- the domain-level *path* is deliberately NOT inherited, since
          it points at a file of a different dataset;
        * ``topography_path`` only: the domain-level dataset name, read from this
          file instead;
        * both: used as given.

        A parent grid is only rebuilt here so roms-tools' ``align_grids`` can
        blend this grid's mask/topography toward the parent's along the nesting
        boundaries -- so it must reproduce the bathymetry the parent run was
        actually built with, which is frequently a different dataset (or a
        differently-tiled file) than the one that covers this smaller grid.
        """
        nested_name = grid_kwargs.get("topography_source")
        nested_path = grid_kwargs.get("topography_path")
        if isinstance(nested_name, dict):
            # Already a roms-tools {'name','path'} dict (hand-authored); honour it.
            nested_path = nested_path or nested_name.get("path")
            nested_name = nested_name.get("name")
        domain_name = str(
            getattr(self.topography_source, "value", self.topography_source)
        )
        if nested_name is None and nested_path is None:
            return domain_name, self.topography_path
        if nested_name is None:
            return domain_name, str(nested_path)
        return str(getattr(nested_name, "value", nested_name)), (
            str(nested_path) if nested_path else None
        )

    def _topography_pairs(self) -> dict[str, tuple[str, str | None]]:
        """``{grid label: (name, path)}`` for every grid this executor builds
        (``self`` plus ``parent``/``child`` when nested).
        """
        domain_name = str(
            getattr(self.topography_source, "value", self.topography_source)
        )
        pairs = {"self": (domain_name, self.topography_path)}
        if self.grid_kwargs_parent is not None:
            pairs["parent"] = self._nested_topography_pair(self.grid_kwargs_parent)
        for name, child in self.children.items():
            pairs[f"child {name}"] = self._nested_topography_pair(child.grid_kwargs)
        return pairs

    def _explicit_path_topography_names(self) -> set[str]:
        """Topography dataset names (upper-cased) whose EVERY use across the
        grids carries an explicit ``topography_path`` -- those were staged
        verbatim in ``model_post_init`` and must be dropped from the
        ``ensure_source_data`` pass (a verify-only handler such as EMOD would
        otherwise spuriously re-check the conventional cache location).
        """
        if self._explicit_topo_names is not None:
            return set(self._explicit_topo_names)
        with_path: set[str] = set()
        without_path: set[str] = set()
        for name, path in self._topography_pairs().values():
            (with_path if path else without_path).add(name.upper())
        return with_path - without_path

    @staticmethod
    def _with_topography(
        grid_kwargs: dict[str, Any], topo: dict[str, str] | None
    ) -> dict[str, Any]:
        """A copy of ``grid_kwargs`` ready for ``rt.Grid``: Forge's own
        ``topography_source``/``topography_path`` inputs removed and replaced by
        the resolved roms-tools ``topography_source`` dict (or nothing, for
        ETOPO5 -- roms-tools fetches that itself).
        """
        out = {
            k: v
            for k, v in grid_kwargs.items()
            if k not in ("topography_source", "topography_path")
        }
        if topo is not None:
            out["topography_source"] = topo
        return out

    def model_post_init(self, __context: Any) -> None:
        """
        Post-initialization hook called automatically after model validation.

        This method is called by Pydantic after the instance is validated and
        performs critical initialization:

        1. Creates the grid object from `grid_kwargs`
        2. Initializes the blueprint structure (calls `_initialize_ucla_roms_blueprint()`)

        After this method completes, `self.ucla_roms_blueprint` holds the initial
        in-memory structure (placeholder data, not yet persisted). Nothing is written
        to disk until `configure_build()` completes.
        """
        log.debug(
            "model_post_init: entering for %r (verbose=%s)", self.name, self.verbose
        )

        # Fail fast if no host was injected — every artifact path needs it.
        self._require_host()

        if self.grid_file is not None:
            if self.grid_kwargs_parent is not None or self.children:
                raise ValueError(
                    "grid_file is set (a user-supplied grid) but grid_kwargs_parent/"
                    "children is also set; a custom grid file plus nesting "
                    "is unsupported (the ForgeBlueprint schema already forbids this "
                    "combination for a resolver-built blueprint)."
                )
            resolved_grid_path = verify_user_file(self.grid_file, label="grid")
            vert = vert_kwargs_from_grid_kwargs(self.grid_kwargs)
            with mem_log("Grid(self, from grid_file)", enabled=self.verbose):
                self.grid = rt.Grid(
                    filename=str(resolved_grid_path), **vert, verbose=self.verbose
                )
            require_grid_file_vertical_coordinate(self.grid, resolved_grid_path)
        else:
            # Topography is a prerequisite of grid construction: roms-tools requires a
            # staged 'path' for any non-ETOPO5 source and silently falls back to ETOPO5
            # otherwise. Stage each topo file (a plain download, no grid needed) and
            # inject it into its grid_kwargs BEFORE the rt.Grid calls below. ETOPO5 is
            # left untouched — roms-tools fetches it itself at grid build.
            #
            # Each grid resolves its OWN (name, path): the parent/child dicts may carry
            # their own topography_source/topography_path (see _nested_topography_pair);
            # absent those they inherit the domain-level pair, as before.
            pairs = self._topography_pairs()
            self._explicit_topo_names = self._explicit_path_topography_names()
            resolved_topo: dict[tuple[str, str | None], dict[str, str] | None] = {}
            for label, (name, path) in pairs.items():
                if (name, path) not in resolved_topo:
                    resolved_topo[(name, path)] = self._resolve_topography_source(
                        name, path
                    )
                topo = resolved_topo[(name, path)]
                if label == "self":
                    self.grid_kwargs = self._with_topography(self.grid_kwargs, topo)
                elif label == "parent":
                    # "parent" only appears in `pairs` when grid_kwargs_parent is set
                    # (see _topography_pairs).
                    assert self.grid_kwargs_parent is not None
                    self.grid_kwargs_parent = self._with_topography(
                        self.grid_kwargs_parent, topo
                    )
                else:
                    # Likewise for "child <name>" and that child's grid_kwargs.
                    child_name = label.removeprefix("child ")
                    child = self.children[child_name]
                    self.children[child_name] = child.model_copy(
                        update={
                            "grid_kwargs": self._with_topography(
                                child.grid_kwargs, topo
                            )
                        }
                    )

            # A child's grid is built to make its nesting data; this grid is adapted
            # to its parent, then each child to this grid.
            if self.grid_kwargs_parent is not None:
                self.grid_parent = self._build_grid("parent", self.grid_kwargs_parent)
            for name, child in self.children.items():
                self.grid_children[name] = self._build_grid(
                    f"child {name}", child.grid_kwargs
                )
            self.grid = self._build_grid("self", self.grid_kwargs)

            if self.grid_parent is not None:
                with mem_log("align_grids(parent, self)", enabled=self.verbose):
                    self.grid = rt.align_grids(
                        self.grid_parent, self.grid, verbose=self.verbose
                    )
                # The sides the parent's make_nesting_info extracts for this grid.
                derived = check_and_set_boundaries(None, self.grid.ds["mask_rho"])
                stated = self.open_boundaries.model_dump()
                if derived != stated:
                    log.warning(
                        "open_boundaries of child domain %r set from its grid after "
                        "alignment to the parent, to match what the parent "
                        "extracts: %s (the blueprint had %s)",
                        self.name,
                        derived,
                        stated,
                    )
                self.open_boundaries = OpenBoundaries(**derived)
            for name, grid_child in self.grid_children.items():
                with mem_log(f"align_grids(self, child {name})", enabled=self.verbose):
                    self.grid_children[name] = rt.align_grids(
                        self.grid, grid_child, verbose=self.verbose
                    )

        # Initialize blueprint with basic structure
        log.debug("model_post_init: initializing blueprint structure for %r", self.name)
        self._initialize_ucla_roms_blueprint()

        self._print_planned_netcdf_outputs()
        self._print_output_paths()

    def _planned_netcdf_outputs(self) -> list[Path]:
        """Return the list of NetCDF files expected from input generation.

        Derived from the resolved ``forcing_override`` (the executor always generates
        the grid from the injected grid object) — never from the catalog ModelSpec.
        """
        input_data_dir = self.input_data_dir
        generator = input_generator.RomsInputGenerator
        planned_paths: list[Path] = []

        def _add_nc(stem: str) -> None:
            base = input_generator.netcdf_filename_component(self.name)
            part = input_generator.netcdf_filename_component(stem)
            path = (input_data_dir / f"{base}_{part}.nc").resolve()
            if path not in planned_paths:
                planned_paths.append(path)

        inputs_cfg: dict[str, Any] = dict(self.forcing_override or {})

        # The grid is always generated from the injected grid object.
        _add_nc("grid")
        for name in self.grid_children:
            _add_nc(f"{CHILD_GRID_NETCDF_STEM_PREFIX}{name}")
            _add_nc(f"{NESTING_NETCDF_STEM_PREFIX}{name}")

        if inputs_cfg.get("initial_conditions"):
            _add_nc("initial_conditions")

        forcing_cfg = inputs_cfg.get("forcing") or {}
        if isinstance(forcing_cfg, dict):
            for category, entries in forcing_cfg.items():
                if not entries:
                    continue

                if category == "boundary":
                    boundaries = self.open_boundaries.model_dump()
                    if not any(boundaries.values()):
                        continue
                    # `boundary` is a single BoundaryForcing-shaped dict (a
                    # required physics `source` + zero or more `bgc_sources`),
                    # not a list -- one physics file + one file per bgc source
                    # (never merged, unlike initial_conditions -- see
                    # RomsInputGenerator._generate_boundary_forcing).
                    _add_nc("boundary-physics")
                    for bs in entries.get("bgc_sources") or []:
                        detail = generator.forcing_detail_in_dir(
                            input_data_dir,
                            self.name,
                            "boundary",
                            "bgc",
                            generator.item_source_name(bs),
                            generator.item_use_vars(bs),
                        )
                        _add_nc(f"boundary-{detail}")
                    continue

                if category == "surface" and isinstance(entries, list):
                    for entry in entries:
                        forcing_type = None
                        if isinstance(entry, dict):
                            forcing_type = entry.get("type")
                        elif hasattr(entry, "model_dump"):
                            forcing_type = entry.model_dump().get("type")
                        elif hasattr(entry, "type"):
                            forcing_type = entry.type

                        detail = generator.forcing_detail_in_dir(
                            input_data_dir,
                            self.name,
                            category,
                            forcing_type,
                            generator.item_source_name(entry),
                            generator.item_use_vars(entry),
                            blend_fallback_name=generator.item_blend_fallback_name(
                                entry
                            ),
                        )
                        _add_nc(f"{category}-{detail}" if detail else category)
                    continue

                _add_nc(category)

        # "upscaled" mode plans no local CDR netCDF: CdrSpec's validator keeps
        # cdr_forcing/cdr_forcing_file unset for that mode (no generation step
        # runs -- see RomsInputGenerator's cdr_mode handling), so this condition
        # is already False for it without a separate cdr_mode check.
        if self.cdr_forcing or self.cdr_forcing_file:
            _add_nc(input_generator.CDR_FORCING_NETCDF_STEM)

        if self.carbonate_sensitivity is not None:
            for path in input_generator.carbonate_sensitivity_destinations(
                input_data_dir, self.carbonate_sensitivity.files
            ):
                if path.resolve() not in planned_paths:
                    planned_paths.append(path.resolve())

        return planned_paths

    def _print_planned_netcdf_outputs(self) -> None:
        """Print the list of expected NetCDF files to stdout."""
        planned_paths = self._planned_netcdf_outputs()
        print("ForgeExecutor: planned NetCDF outputs")
        if not planned_paths:
            print("  (none)")
        else:
            for path in planned_paths:
                print(f"  - {path}")
        print()

    def _print_output_paths(self) -> None:
        """Print absolute paths where generated NetCDF and YAML files are stored."""
        netcdf_dir = self.input_data_dir.resolve()
        yaml_dir = self.ucla_roms_blueprint_dir.resolve()
        lines = [
            "ForgeExecutor: output locations",
            f"  NetCDF files: {netcdf_dir}",
            f"  YAML files: {yaml_dir}",
        ]
        lines.extend(
            [
                f"  Compile-time code: {self.compile_time_code_dir.resolve()}",
                f"  Run-time code: {self.run_time_code_dir.resolve()}",
                f"  Simulation output: {self.run_output_dir.resolve()}",
            ]
        )
        print("\n".join(lines))
        print()

    @property
    def n_procs(self) -> int:
        """Return the number of processors.

        Mirrors ``UclaRomsBlueprint.cpus_needed``: ``n_cores`` (set under
        ``auto_tiling``) is authoritative when present, else the explicit
        ``n_procs_x * n_procs_y`` product.
        """
        if self.partitioning.n_cores is not None:
            return self.partitioning.n_cores
        if (
            self.partitioning.n_procs_x is not None
            and self.partitioning.n_procs_y is not None
        ):
            return self.partitioning.n_procs_x * self.partitioning.n_procs_y
        raise ValueError(
            "Cannot determine n_procs: partitioning has neither n_cores nor "
            "both n_procs_x/n_procs_y set."
        )

    @property
    def datestr(self) -> str:
        """Return the date string."""
        return (
            f"{self.start_date.strftime('%Y%m%d')}-{self.end_date.strftime('%Y%m%d')}"
        )

    @property
    def casename(self) -> str:
        """Return the case name."""
        return f"{self.name}_{self.datestr}"

    @property
    def run_output_dir(self) -> Path:
        """Per-run output root — the injected ``host.working_dir`` (all produced
        artifacts live under it).
        """
        return self._require_host().working_dir

    @property
    def default_runtime_params(self) -> cstar_models.RuntimeParameterSet:
        """
        Get default runtime parameters.

        Returns a RuntimeParameterSet with default values based on the builder's
        configuration (start_date, end_date). The run output location is NOT
        carried here: ``runtime_params.output_dir`` is a pre-2.0.0 blueprint
        field (C-Star migrates it to the blueprint ``working_dir``, which the
        emitted blueprint leaves unset; see ``configure_build``).
        """
        return cstar_models.RuntimeParameterSet(
            start_date=self.start_date,
            end_date=self.end_date,
        )

    @property
    def ucla_roms_blueprint_dir(self) -> Path:
        """Return the blueprint directory path (under host.working_dir)."""
        return self._require_host().working_dir / BLUEPRINTS_DIR_NAME

    @property
    def compile_time_code_dir(self) -> Path:
        """Compile-time rendered templates under host.working_dir/builds."""
        return (
            self._require_host().working_dir / BUILDS_DIR_NAME / COMPILE_TIME_DIR_NAME
        )

    @property
    def run_time_code_dir(self) -> Path:
        """Run-time rendered templates under host.working_dir/builds."""
        return self._require_host().working_dir / BUILDS_DIR_NAME / RUN_TIME_DIR_NAME

    @property
    def _use_pio(self) -> bool:
        """Whether ROMS is built against ParallelIO, read from compile-time cppdefs."""
        return bool(
            (self._settings_compile_time.get("cppdefs") or {}).get("use_pio", False)
        )

    @property
    def _has_bgc(self) -> bool:
        """Whether the model build includes MARBL BGC, read from compile-time cppdefs."""
        return bool(
            (self._settings_compile_time.get("cppdefs") or {}).get("marbl", False)
        )

    def _emitted_blueprint_dict(self) -> dict[str, Any]:
        """The JSON document of the blueprint this executor emits, with its
        ``$schema`` key (the application's blueprint shape, see
        ``emitted_blueprint_data``).
        """
        if self.ucla_roms_blueprint is None:
            raise ValueError("Cannot emit: blueprint is not initialized")
        # Use mode='json' to ensure all values are JSON/YAML-serializable (no Python
        # objects) and exclude_none=True to handle placeholder values gracefully.
        # Pydantic serialization warnings are expected for placeholder values
        # created with model_construct().
        with warnings.catch_warnings():
            warnings.filterwarnings(
                "ignore", message=".*Pydantic.*", category=UserWarning
            )
            warnings.filterwarnings(
                "ignore", message=".*serialization.*", category=UserWarning
            )
            data = self.ucla_roms_blueprint.model_dump(mode="json", exclude_none=True)
        return emitted_blueprint_data(
            data, application=self.emitted_application, tiling=self.tiling
        )

    def _validated_ucla_roms_blueprint(self) -> cstar_models.UclaRomsBlueprint:
        """Re-validate the assembled blueprint against the installed C-Star models.

        The blueprint is assembled with ``model_construct`` because the
        pre-generation stages are deliberately partial (placeholder resources;
        ``runtime_params`` lives in the sidecar until ``configure_build``), so
        nothing checks it against the cstar models --
        which are ``extra="forbid"`` -- until C-Star loads the persisted file.
        Round-tripping the exact document ``persist`` writes (minus the
        ``$schema`` key that ``deserialize`` strips) through ``model_validate``
        of the emitted application's blueprint (``UclaRomsBlueprint`` or
        ``UclaRomsGpuBlueprint``) fails at emit time instead, pointing at the
        offending field.

        Only meaningful once ``generate_inputs`` has filled in real data
        (``_inputs_generated``); the placeholder blueprint cannot validate.

        Returns
        -------
        UclaRomsBlueprint
            The ``ucla_roms``-shaped blueprint the executor keeps: the validated
            instance for ``ucla_roms``; for ``ucla_roms_gpu``, whose validated
            instance has another shape, the executor's own blueprint unchanged.

        Raises
        ------
        ValueError
            If blueprint is not initialized, or does not validate.
        """
        data = self._emitted_blueprint_dict()
        data.pop("$schema", None)
        model: type[cstar_models.UclaRomsBlueprint | UclaRomsGpuBlueprint] = (
            UclaRomsGpuBlueprint
            if self.emitted_application == GPU_APP_NAME
            else cstar_models.UclaRomsBlueprint
        )
        try:
            validated = model.model_validate(data)
        except ValidationError as exc:
            msg = (
                "The emitted UCLA-ROMS blueprint does not validate against the "
                f"installed C-Star models ({model.__module__}); C-Star would "
                "reject it at load time. Most likely Forge emits a field this "
                "C-Star version does not declare (its models are extra='forbid'), "
                f"or a value fails a cstar validator:\n{exc}"
            )
            raise ValueError(msg) from exc
        if isinstance(validated, cstar_models.UclaRomsBlueprint):
            return validated
        assert self.ucla_roms_blueprint is not None
        return self.ucla_roms_blueprint

    def persist(self) -> None:
        """
        Persist the current blueprint to a YAML file.

        Saves the blueprint to disk (overwriting any previous save for this
        executor). Also saves settings to a sidecar file.

        **File Structure:**

        - Blueprint: `B_{name}.yaml`
        - Settings: `settings_B_{name}.yaml` (sidecar file)

        The settings are stored separately from the blueprint to avoid
        cluttering the blueprint with configuration details.

        **Notes:**

        - The directory is created if it doesn't exist
        - Serialization warnings are suppressed (expected for placeholder values)
        - Path objects are converted to strings for YAML compatibility
        - A `provenance` block that records nothing is not written

        Raises
        ------
        ValueError
            If blueprint is not initialized.
        """
        if self.ucla_roms_blueprint is None:
            raise ValueError("Cannot persist: blueprint is not initialized")

        # Get the file path using path_ucla_roms_blueprint
        bp_path = self.path_ucla_roms_blueprint()

        # Ensure directory exists
        bp_path.parent.mkdir(parents=True, exist_ok=True)

        # Save the emitted blueprint (the application's shape) to YAML file
        ucla_roms_blueprint_dict = self._emitted_blueprint_dict()

        # The Blueprint serializer injects a "$schema" ref into every dump, but
        # the canonical C-Star file format carries it as a yaml-language-server
        # comment, not a document key (cstar's model_to_yaml pops it the same
        # way). A "$schema" key would also be rejected as an extra field by any
        # C-Star deserializer that doesn't strip it before validating.
        schema_url = str(ucla_roms_blueprint_dict.pop("$schema", "") or "")

        # A provenance that records nothing (a direct use of the executor, without
        # the engine that supplies one) is left out: it says nothing, and a C-Star
        # that predates the field rejects the key.
        provenance = ucla_roms_blueprint_dict.get("provenance") or {}
        if not any(provenance.values()):
            ucla_roms_blueprint_dict.pop("provenance", None)

        # Everything this run produced lives under host.working_dir, beside the
        # blueprints directory; the blueprint names it relative to itself so the
        # working directory can be moved or copied as a unit.
        ucla_roms_blueprint_dict = relativize_locations(
            ucla_roms_blueprint_dict,
            root=self._require_host().working_dir,
            base_dir=bp_path.parent,
        )

        with bp_path.open("w") as f:
            if schema_url:
                f.write(f"# yaml-language-server: $schema={schema_url}\n")
            yaml.safe_dump(
                ucla_roms_blueprint_dict, f, default_flow_style=False, sort_keys=False
            )

        # Write settings to sidecar file
        self._persist_settings()

    def _path_settings_file(self) -> Path:
        """
        Return the path to this executor's settings sidecar file.

        The settings file has the same name as the blueprint file, with "settings_"
        prepended. For example: "B_model.yaml" -> "settings_B_model.yaml"
        """
        bp_path = self.path_ucla_roms_blueprint()
        return bp_path.parent / f"settings_{bp_path.name}"

    def _convert_paths_to_strings(self, obj: Any) -> Any:
        """
        Recursively convert Path objects to strings and replace non-serializable
        objects (e.g. xarray.Dataset) with placeholders for YAML serialization.

        Parameters
        ----------
        obj : Any
            Object to process (can be dict, list, Path, or other types).

        Returns
        -------
        Any
            Object with Path converted to strings and non-serializable types replaced.
        """
        if isinstance(obj, Path):
            return str(obj)
        elif isinstance(obj, dict):
            return {k: self._convert_paths_to_strings(v) for k, v in obj.items()}
        elif isinstance(obj, (list, tuple)):
            return type(obj)(self._convert_paths_to_strings(item) for item in obj)
        elif isinstance(obj, xr.Dataset):
            return "<xarray.Dataset>"
        elif isinstance(obj, xr.DataArray):
            return "<xarray.DataArray>"
        else:
            return obj

    def _persist_settings(self) -> None:
        """
        Persist settings dictionaries to this executor's sidecar file.

        Writes compile_time and run_time settings to a YAML file with the same
        name as the blueprint file, prepended with "settings_".
        """
        settings_path = self._path_settings_file()

        # Prepare settings dictionary
        settings_dict = {
            "compile_time": self._settings_compile_time,
            "run_time": self._settings_run_time,
        }

        # Convert all Path objects to strings for YAML serialization
        settings_dict = self._convert_paths_to_strings(settings_dict)

        # Ensure directory exists
        settings_path.parent.mkdir(parents=True, exist_ok=True)

        # Write settings to YAML file
        with settings_path.open("w") as f:
            yaml.safe_dump(settings_dict, f, default_flow_style=False, sort_keys=False)

    def _load_settings_from_file(self) -> None:
        """
        Load settings dictionaries from this executor's sidecar file.

        Reads compile_time and run_time settings from a YAML file with the same
        name as the blueprint file, prepended with "settings_".

        If the settings file doesn't exist, leaves settings dictionaries unchanged.
        """
        settings_path = self._path_settings_file()

        if not settings_path.exists():
            # Settings file doesn't exist, leave settings unchanged
            return

        try:
            with settings_path.open("r") as f:
                settings_dict = yaml.safe_load(f)

            # Update settings dictionaries if they exist in the file
            if settings_dict:
                if "compile_time" in settings_dict:
                    self._settings_compile_time = settings_dict["compile_time"]
                if "run_time" in settings_dict:
                    self._settings_run_time = settings_dict["run_time"]
        except (OSError, yaml.YAMLError) as e:
            # If loading fails, issue a warning but don't fail
            log.warning(
                "Failed to load settings from %s: %s", settings_path, e, exc_info=True
            )
            warnings.warn(
                f"Failed to load settings from {settings_path}: {type(e).__name__}: {e}",
                UserWarning,
                stacklevel=2,
            )

    def path_ucla_roms_blueprint(self) -> Path:
        """
        Return the path to this executor's single blueprint file.

        Returns
        -------
        Path
            Path to the blueprint YAML file: `B_{name}.yaml`.
        """
        return self.ucla_roms_blueprint_dir / emitted_blueprint_filename(self.name)

    @property
    def datasets(self) -> DatasetsDict:
        """
        Return a dictionary of xarray Datasets loaded from blueprint data files.

        This property lazily loads xarray Datasets from the NetCDF files referenced
        in the blueprint. The datasets are cached in `_datasets` for efficiency.

        **Supported Fields:**

        The dictionary includes datasets for all data fields in the blueprint:
        - "grid": Grid dataset
        - "initial_conditions": Initial conditions dataset
        - "forcing.boundary": Boundary forcing datasets
        - "forcing.surface": Surface forcing datasets
        - "forcing.tidal": Tidal forcing datasets
        - "forcing.rivers": River forcing datasets
        - "cdr_forcing": CDR forcing dataset

        **Usage:**

        Supports both dictionary-style and method-style access:
        - `datasets["grid"]` - dictionary indexing
        - `datasets(key="grid")` - method call with key parameter
        - `datasets()` or `datasets` - returns all datasets

        **Data Loading:**

        Datasets are loaded lazily from the blueprint's data file locations.
        If a field doesn't exist in the blueprint, it is skipped. Datasets are
        opened in read-only mode (lazy loading).

        Returns
        -------
        DatasetsDict
            Dictionary-like object mapping field names to xarray Datasets.
            Returns empty DatasetsDict if blueprint is not initialized.

        Warns
        -----
        UserWarning
            If blueprint is not initialized. Returns empty DatasetsDict.
        """
        if self.ucla_roms_blueprint is None:
            warnings.warn(
                "Blueprint is not initialized. Cannot retrieve datasets.",
                UserWarning,
                stacklevel=2,
            )
            return DatasetsDict()

        # Populate all datasets from blueprint if not already done
        if self._datasets is None:
            self._datasets = {}

        # Dynamically generate list of fields that contain data entries
        # Start with grid and initial_conditions
        data_fields = ["grid", "initial_conditions"]

        # Add forcing categories present in the resolved forcing_override.
        forcing_cfg = (self.forcing_override or {}).get("forcing") or {}
        for field_name in forcing_cfg:
            data_fields.append(f"forcing.{field_name}")

        # Add cdr_forcing (not part of inputs, but a separate blueprint field)
        data_fields.append("cdr_forcing")

        # Loop over all data fields and call get_ds for each
        # Suppress Pydantic warnings when accessing datasets
        with warnings.catch_warnings():
            warnings.filterwarnings("ignore", category=UserWarning, module="pydantic")
            warnings.filterwarnings(
                "ignore", category=UserWarning, module="pydantic.main"
            )
            warnings.filterwarnings(
                "ignore", message=".*Pydantic.*", category=UserWarning
            )
            warnings.filterwarnings(
                "ignore", message=".*serializer.*", category=UserWarning
            )
            for field in data_fields:
                # Skip if already populated
                if field in self._datasets:
                    continue

                # Call get_ds to get the datasets (it will return None if field doesn't exist)
                ds_list = self.get_ds(field, from_file=False)
                if ds_list is not None and len(ds_list) > 0:
                    # Store single dataset or list
                    self._datasets[field] = ds_list[0] if len(ds_list) == 1 else ds_list

        # Return as DatasetsDict to support both dict access and method call
        return DatasetsDict(self._datasets)

    def _cstar_code_repository(self) -> cstar_models.ROMSCompositeCodeRepository:
        """Build the blueprint's cstar ``ROMSCompositeCodeRepository`` from the resolved
        ``code_spec`` (ForgeBlueprint ``code``): roms + optional marbl repos, with placeholder
        run_time/compile_time entries that ``configure_build`` overwrites with the rendered
        code directories.
        """
        if self.code_spec is None:
            raise ValueError(
                "ForgeExecutor requires code_spec (the ForgeBlueprint ``code``) to build the "
                "blueprint code repository; construct via ForgeExecutor.from_forge_blueprint."
            )

        def _repo(spec: Any) -> cstar_models.CodeRepository:
            kwargs: dict[str, Any] = {"location": spec.location}
            if spec.commit:
                kwargs["commit"] = spec.commit
            elif spec.branch:
                kwargs["branch"] = spec.branch
            else:
                kwargs["branch"] = "main"
            return cstar_models.CodeRepository(**kwargs)

        # The cstar models are extra="forbid": optional repos must be omitted
        # (not passed as None) so the blueprint validates against C-Star
        # versions that predate the optional field (e.g. ``pio``, cstar #594).
        repo_kwargs: dict[str, Any] = {}
        if self.code_spec.marbl:
            repo_kwargs["marbl"] = _repo(self.code_spec.marbl)
        if self.code_spec.pio:
            repo_kwargs["pio"] = _repo(self.code_spec.pio)
        return cstar_models.ROMSCompositeCodeRepository(
            roms=_repo(self.code_spec.roms),
            run_time=cstar_models.CodeRepository(
                location="placeholder://run_time", branch="main"
            ),
            compile_time=cstar_models.CodeRepository(
                location="placeholder://compile_time", branch="main"
            ),
            **repo_kwargs,
        )

    def _template_repo_args(self, stage: str) -> dict[str, Any]:
        """C-Star :class:`AdditionalCode` constructor args for the ``stage``
        (``compile_time`` / ``run_time``) templates, read purely from ``code_spec``.

        The ForgeBlueprint carries the template repo (git ``location`` + ``commit``/``branch``,
        an in-repo ``directory``, and the ``files`` filter). This is the single seam the
        offline test fixture overrides to point ``location`` at a local template directory
        (see ``tests/conftest.py``); production leaves the git ref intact.
        """
        repo = getattr(self.code_spec, f"templates_{stage}")
        return {
            "location": str(repo.location),
            "subdir": repo.directory or "",
            "checkout_target": repo.commit or repo.branch or "",
            "files": list(repo.files),
        }

    def _stage_templates(self, stage: str) -> Path:
        """Stage the ``stage`` template files locally and return their directory.

        Two paths:

        1. **Local fast path.** If ``code_spec.templates_{stage}.file_hashes`` is
           non-empty (a hand-authored pin of the ModelSpec's own
           ``templates_commit`` files -- see ``ModelTemplates.file_hashes``'s
           docstring in ``models.py``, copied verbatim by ``resolve.py``'s
           ``_build_code``) and the bundled copy
           (``cstar.applications.forge.templates.bundled_template_dir``) has
           every listed file with a matching sha256, copy those files flat into
           ``dest`` directly -- no git fetch. This only fires when the bundled
           templates genuinely are the pinned commit's files; a ModelSpec pinned
           at an older/different commit than what's bundled correctly falls
           through to fetching below instead of silently substituting newer
           bundled content.
        2. **Fetch via** :class:`AdditionalCode`, exactly as before this fast path
           existed: a remote repo (``https://…`` + commit/branch) fetches the
           filtered files; a local directory copies them. ``_verify_template_hashes``
           then checks the fetch against ``file_hashes`` (a no-op when empty --
           old blueprints, or a ModelSpec that hasn't authored hashes yet). A commit
           pin with authored hashes checks the staging cache first
           (``_template_cache_dir``) and, on a verified fetch, populates it for the
           next run -- see that method's docstring.

        **Cross-repo contract (unguarded in CI):** we rely on C-Star staging the filtered
        files *flat* into ``local_dir`` (``dest/cppdefs.opt.j2``, NOT ``dest/<subdir>/…``),
        because ``render_roms_settings`` reads ``template_dir/<file>`` directly. Verified
        against the real ``REMOTE_REPOSITORY`` path once; the offline test seam forces
        ``subdir=""`` so CI never exercises the subdir-preserving case. If C-Star changes
        its stager layout this breaks silently — see docs/dev-notes/executor-portability-plan.md.

        Reproducibility caveat (deferred follow-up): the resolver currently pins the
        template repo by ``branch`` (``main``), not a commit, and ``code.templates_*.location``
        participates in ``content_hash`` — so a template edit changes build output without a
        hash bump until a commit is pinned. Tracked in docs/dev-notes/executor-portability-plan.md.
        """
        repo = getattr(self.code_spec, f"templates_{stage}")
        dest = self._require_host().working_dir / TEMPLATES_DIR_NAME / stage
        if dest.exists():
            shutil.rmtree(dest)

        if repo.file_hashes:
            bundled_dir = bundled_template_dir(repo.directory)
            if bundled_dir is not None:
                try:
                    bundled_hashes = hash_template_files(bundled_dir, repo.files)
                except FileNotFoundError:
                    bundled_hashes = None
                if bundled_hashes == repo.file_hashes:
                    log.debug("templates staged from the bundled copy")
                    copy_template_files(bundled_dir, dest, repo.files)
                    return dest

        cache_dir = self._template_cache_dir(stage)
        if cache_dir is not None and self._stage_from_template_cache(
            cache_dir, dest, repo
        ):
            return dest

        AdditionalCode(**self._template_repo_args(stage)).get(local_dir=dest)
        self._verify_template_hashes(stage, dest)
        if cache_dir is not None:
            self._populate_template_cache(cache_dir, dest, repo.files)
        return dest

    def _template_cache_dir(self, stage: str) -> Path | None:
        """Where a fetched ``stage`` template pin is cached, or ``None`` if this
        pin isn't content-addressed enough to cache safely.

        Only a commit pin (``code_spec.templates_{stage}.commit``, not
        ``branch``) with authored ``file_hashes`` is cached: a branch pin's
        content can move without the blueprint changing, so a cache entry for it
        could go stale silently, and a hashless pin has nothing to verify a
        cache entry against before trusting it. Both cases keep today's
        fetch-every-time behaviour instead.

        The key (``templates.template_cache_key``) is a hash of the pin's
        ``location``, ``commit``, and ``directory``, so different stages/commits
        never collide and the cache is content-addressed the same way
        ``file_hashes`` already addresses individual files.
        """
        repo = getattr(self.code_spec, f"templates_{stage}")
        if not repo.commit or not repo.file_hashes:
            return None
        key = template_cache_key(repo.location, repo.commit, repo.directory)
        return DirectoryManager.cache_home() / "forge-templates" / key

    def _stage_from_template_cache(
        self, cache_dir: Path, dest: Path, repo: Any
    ) -> bool:
        """Copy a ``stage``'s templates from the staging cache at ``cache_dir``
        into ``dest``, if the cache entry's files still match ``repo.file_hashes``.

        Returns ``False`` on a cache miss, a hash mismatch, or an I/O error
        reading or copying the entry -- covering both a corrupted/partial entry
        (e.g. from a run interrupted mid-populate) and one this run happens to
        race with a concurrent populate of the same pin. Either way it's treated
        exactly like a miss: never trusted, always re-fetched (by the
        ``AdditionalCode`` call that follows in ``_stage_templates``). ``dest``
        is left clean on a ``False`` return -- any partial copy is removed --
        so the fetch that follows starts from an empty directory.
        """
        if not cache_dir.exists():
            return False
        try:
            cached_hashes = hash_template_files(cache_dir, repo.files)
            if cached_hashes != repo.file_hashes:
                return False
            log.debug("templates staged from the staging cache")
            copy_template_files(cache_dir, dest, repo.files)
        except OSError:
            log.debug(
                "Staging cache entry at %s unusable (miss, corrupt, or racing a "
                "concurrent populate); falling back to fetch",
                cache_dir,
                exc_info=True,
            )
            if dest.exists():
                shutil.rmtree(dest)
            return False
        return True

    def _populate_template_cache(
        self, cache_dir: Path, dest: Path, files: list[str]
    ) -> None:
        """Copy a freshly-fetched, hash-verified ``stage`` template directory from
        ``dest`` into the staging cache at ``cache_dir``, for a later run pinned
        at the same commit to reuse instead of re-fetching.

        Never removes an existing entry first: ``copy_template_files`` writes
        each file atomically, so a concurrent reader of ``cache_dir`` (another
        run pinned at the same commit, staging at the same time) never sees a
        missing or partial file, and stale extra files left by an older
        ``file_hashes`` set are harmless -- only ``repo.files`` is ever read
        back. Failure to write the cache (e.g. an unwritable or over-quota
        ``CSTAR_CACHE_HOME`` on a shared HPC filesystem) is logged and
        swallowed rather than raised: ``dest`` already holds the verified
        templates this run needs, and re-fetching next run is a fallback, not a
        build failure.
        """
        try:
            copy_template_files(dest, cache_dir, files)
        except OSError:
            log.warning(
                "Failed to populate the template staging cache at %s; templates "
                "will be re-fetched next run",
                cache_dir,
                exc_info=True,
            )

    def _verify_template_hashes(self, stage: str, dest: Path) -> None:
        """Verify a freshly-fetched ``stage`` template directory against
        ``code_spec.templates_{stage}.file_hashes`` (see ``_stage_templates``).

        A separate method (rather than inlined in ``_stage_templates``) so tests
        can patch it independently: the offline test fixture
        (``tests/conftest.py``'s ``_offline_template_staging``) redirects the
        *fetch* to the local working tree, whose files may legitimately differ
        from an older ``templates_commit`` pin's hashes, so it also no-ops this
        check -- see that fixture's docstring.

        Raises
        ------
        ValueError
            If a staged file's sha256 doesn't match its pinned hash: the
            blueprint pins template content that the fetched commit doesn't
            match.
        """
        repo = getattr(self.code_spec, f"templates_{stage}")
        if not repo.file_hashes:
            return
        staged_hashes = hash_template_files(dest, repo.files)
        for f in repo.files:
            expected = repo.file_hashes.get(f)
            actual = staged_hashes.get(f)
            if expected is not None and expected != actual:
                raise ValueError(
                    f"Fetched template file {f!r} does not match the blueprint's "
                    f"pinned content: the blueprint pins template content that "
                    f"the fetched commit does not match "
                    f"(commit={repo.commit!r}, location={repo.location!r}). "
                    f"expected sha256={expected}, actual sha256={actual}"
                )

    def _template_files(self, stage: str) -> list[str]:
        """File list for the ``stage`` templates (from ``code_spec``)."""
        return list(getattr(self.code_spec, f"templates_{stage}").files)

    def _initialize_ucla_roms_blueprint(self) -> None:
        """
        Initialize the in-memory blueprint with its basic structure.

        This method creates the initial blueprint structure with placeholder data.
        It is called automatically during initialization via `model_post_init()`.

        **Process:**

        1. Initializes compile-time and run-time settings from the resolved ForgeBlueprint
        2. Creates blueprint with:
           - Basic metadata (name, description (see `emitted_blueprint_description`),
             dates, partitioning)
           - Code repository specifications from code_spec
           - Placeholder Resource objects for grid, initial_conditions, forcing

        The blueprint at this point has the correct structure but contains
        placeholder data (None locations); nothing is persisted to disk yet.
        Actual data files are added by `generate_inputs()`, and the blueprint is
        only ever written to disk once, at the end of `configure_build()`.
        """
        # Initialize settings from the resolved ForgeBlueprint
        self._init_settings_compile_time()
        self._init_settings_run_time()

        # Create placeholder Resource objects to satisfy validation requirements
        placeholder_resource = Resource.model_construct(
            location=None, partitioned=False
        )
        forcing_config = cstar_models.ForcingConfiguration.model_construct(
            boundary=cstar_models.Dataset.model_construct(data=[placeholder_resource]),
            surface=cstar_models.Dataset.model_construct(data=[placeholder_resource]),
        )
        empty_dataset = cstar_models.Dataset.model_construct(
            data=[placeholder_resource]
        )

        # Use model_construct to bypass validation during initialization
        # The blueprint will be validated later when data is populated
        # Use placeholder datasets to satisfy structure requirements
        self.ucla_roms_blueprint = cstar_models.UclaRomsBlueprint.model_construct(
            name=self.name,
            description=emitted_blueprint_description(self.name, self.description),
            valid_start_date=self.start_date,
            valid_end_date=self.end_date,
            partitioning=self.partitioning,
            runtime_params=None,  # stored in sidecar files
            code=self._cstar_code_repository(),
            grid=empty_dataset,
            initial_conditions=empty_dataset,
            forcing=forcing_config,
            cdr_forcing=None,
        )

    @property
    def ucla_roms_blueprint_from_file(self) -> cstar_models.UclaRomsBlueprint | None:
        """
        Load and return the persisted blueprint from disk, refreshing the
        in-memory settings dicts from its sidecar file.

        Returns
        -------
        Optional[cstar_models.UclaRomsBlueprint]
            Loaded blueprint or None if the file doesn't exist or loading fails.
        """
        bp_path = self.path_ucla_roms_blueprint()

        if not bp_path.exists():
            return None

        try:
            # Try to deserialize with full validation first (Pydantic warns on
            # placeholder/partial values persisted via model_construct).
            with _suppress_pydantic_warnings():
                ucla_roms_blueprint = load_blueprint(
                    bp_path, cstar_models.UclaRomsBlueprint
                )
        except (
            OSError,
            yaml.YAMLError,
            ValidationError,
            CstarExpectationFailed,
        ) as e:
            # Strict validation routinely fails for blueprints persisted via
            # model_construct with placeholder resources (e.g. before
            # configure_build() runs); that's expected, so log at debug, not
            # warning, and fall back to lenient loading below. A location that
            # exists only relative to the working directory (the load's own
            # check) lands here too, as the placeholders it may stand beside are
            # still to be replaced.
            log.debug(
                "Strict load of blueprint from %s failed with %s, falling back to "
                "lenient loading: %s",
                bp_path,
                type(e).__name__,
                e,
                exc_info=True,
            )
            try:
                # Load YAML as dict (relative locations anchored, as in the strict
                # load, but without its working-directory check: this document is
                # knowingly partial) and use model_construct to bypass validation
                ucla_roms_blueprint_data = read_blueprint_raw(bp_path, strict=False)
                # Use model_construct to bypass validation (files may not exist)
                ucla_roms_blueprint = cstar_models.UclaRomsBlueprint.model_construct(
                    **ucla_roms_blueprint_data
                )
            except (OSError, yaml.YAMLError, TypeError) as e2:
                # If lenient loading also fails, issue a warning and return None
                log.warning(
                    "Lenient load of blueprint from %s also failed: %s",
                    bp_path,
                    e2,
                    exc_info=True,
                )
                warnings.warn(
                    f"Failed to load blueprint from {bp_path}: "
                    f"{type(e).__name__}: {e}. "
                    f"Lenient loading also failed: {type(e2).__name__}: {e2}",
                    UserWarning,
                    stacklevel=2,
                )
                return None

        if ucla_roms_blueprint is not None:
            self._load_settings_from_file()

        return ucla_roms_blueprint

    def get_ds(self, field: str, from_file: bool = True) -> list[xr.Dataset] | None:
        """
        Load xarray Datasets from NetCDF files referenced in a blueprint field.

        This method reads the file locations from a specific blueprint field and
        returns lazy-loaded xarray Datasets. Returns a list of datasets even for
        single files to maintain consistency and avoid alignment issues.

        **Field Paths:**

        Field paths can be simple (e.g., "grid") or nested (e.g., "forcing.surface").
        Nested paths are resolved by traversing the blueprint structure.

        **Data Source:**

        The `from_file` parameter determines which blueprint to use:
        - `True`: Uses blueprint loaded from disk (default, recommended)
        - `False`: Uses in-memory blueprint (may not reflect persisted state)

        Parameters
        ----------
        field : str
            Field path in blueprint. Examples:
            - "grid": Grid dataset
            - "initial_conditions": Initial conditions dataset
            - "forcing.surface": Surface forcing datasets
            - "forcing.tidal": Tidal forcing datasets
            - "cdr_forcing": CDR forcing dataset
        from_file : bool, optional
            If True, loads blueprint from disk first (recommended).
            If False, uses in-memory blueprint.
            Default is True.

        Returns
        -------
        Optional[List[xr.Dataset]]
            List of lazy-loaded xarray Datasets, one per file referenced in the field.
            Returns None if the field doesn't exist or has no file locations.
            Always returns a list, even for single files.
        """
        # Select which blueprint to use
        with _suppress_pydantic_warnings():
            if from_file:
                ucla_roms_blueprint = self.ucla_roms_blueprint_from_file
            else:
                ucla_roms_blueprint = self.ucla_roms_blueprint

        if ucla_roms_blueprint is None:
            return None

        # Navigate to the field (handle nested fields like "forcing.surface")
        # Handle both model instances and dicts at each level
        with _suppress_pydantic_warnings():
            field_parts = field.split(".")
            data = ucla_roms_blueprint
            for part in field_parts:
                # Convert model instances to dicts for easier navigation
                if hasattr(data, "model_dump"):
                    data = data.model_dump()

                if isinstance(data, dict):
                    if part not in data:
                        return None
                    data = data[part]
                elif hasattr(data, part):
                    data = getattr(data, part)
                else:
                    return None

        # Convert Dataset to dict if it's a model instance
        if isinstance(data, cstar_models.Dataset):
            data = data.model_dump()

        # Extract locations from dict structure
        if isinstance(data, dict) and "data" in data:
            location_list = [
                item.get("location")
                for item in data["data"]
                if isinstance(item, dict) and item.get("location")
            ]
        else:
            return None

        if not location_list:
            return None

        # Convert locations to strings (handles Path and HttpUrl objects; every
        # object has __str__ via the base class, so this always applies).
        location_strs: list[str] = [str(location) for location in location_list]

        # Return a list of datasets (one per file) instead of combining them
        # This avoids alignment errors when datasets have incompatible dimensions
        # Suppress xarray FutureWarning about timedelta decoding
        with warnings.catch_warnings():
            warnings.filterwarnings("ignore", category=FutureWarning, module="xarray")
            return [
                xr.open_dataset(location, decode_timedelta=False)
                for location in location_strs
            ]

    def ensure_source_data(self, include_streamable: bool = False):
        """
        Ensure source data is prepared and ready for input file generation.

        This method prepares all required source datasets (grid, initial conditions,
        forcing data, etc.) using the model specification's dataset requirements.
        The prepared data is stored in `self.src_data` and used by `generate_inputs()`
        to create input files.

        **When to Call:**

        This method is called automatically by `generate_inputs()` if source data
        hasn't been prepared. It can also be called explicitly to prepare data
        before generating inputs, or to re-prepare data with different options.

        Parameters
        ----------
        include_streamable : bool, optional
            If True, include streamable datasets in preparation (datasets that
            can be accessed on-demand rather than pre-downloaded).
            Default is False.

        Raises
        ------
        RuntimeError
            If grid is not initialized (should be created during initialization).
        """
        log.debug(
            "ensure_source_data: entering for %r (include_streamable=%s)",
            self.name,
            include_streamable,
        )

        if self.grid is None:
            raise RuntimeError(
                "Grid must be created before preparing source data. "
                "This should have been created during initialization."
            )

        if self.source_dataset_keys is None:
            raise ValueError(
                "source_dataset_keys is required (the resolved ForgeBlueprint ``datasets``); "
                "construct via ForgeExecutor.from_forge_blueprint."
            )

        # An explicit topography_path was already staged verbatim by
        # _resolve_topography_source (before grid construction, in model_post_init) and
        # used as-is regardless of source name. Drop such topography keys from this
        # main pass so a verify-only handler (e.g. EMOD/SRTM15) doesn't spuriously
        # re-check the conventional source_data_dir location when the user pointed
        # elsewhere. Considers every grid's pair (a nested parent/child may name its
        # own dataset/path) -- a name is only dropped if none of its uses relies on
        # the conventional location.
        dataset_keys = self.source_dataset_keys
        explicit = self._explicit_path_topography_names()
        if explicit:
            dataset_keys = [k for k in dataset_keys if k.upper() not in explicit]

        self.src_data = source_datasets.SourceDatasets(
            datasets=dataset_keys,
            clobber=False,
            grid=self.grid,
            grid_name=self.grid_name,
            start_time=self.start_date,
            end_time=self.end_date,
            source_data_dir=self._require_host().source_data_cache,
            resolved_datasets=self.resolved_datasets,
        ).prepare_all(include_streamable=include_streamable)

    def generate_inputs(
        self,
        clobber: bool = False,
        use_dask: bool = True,
        dask_num_workers: int = 8,
        serialize_dask_write: bool | None = None,
        subchunk: bool = True,
        test: bool = False,
        only: set[str] | None = None,
    ) -> cstar_models.UclaRomsBlueprint | None:
        """
        Generate ROMS input files and update the in-memory blueprint in place.

        Always regenerates the in-memory blueprint (and in-memory settings).
        Existing NetCDF files are preserved and reused per-step when
        ``clobber=False``; pass ``clobber=True`` to delete and re-create them.
        Nothing is persisted to disk here -- the blueprint is written once, at
        the end of `configure_build()`.

        Parameters
        ----------
        clobber : bool, optional
            If True, delete and regenerate existing NetCDF input files. Default False.
        use_dask : bool, optional
            Use dask for parallel computations. Default True.
        dask_num_workers : int, optional
            Cap on dask's default threaded-scheduler worker count while generating
            inputs, to avoid thread oversubscription (each worker's own BLAS/numba
            call is, in turn, capped to its own share of the remaining cores --
            see ``RomsInputGenerator.generate_all``). Only applied when
            ``use_dask`` is True. Default 8.
        serialize_dask_write : bool, optional
            Forwarded to every IC/boundary ``.save()`` call as ``serialize_dask=``
            (see :func:`roms_tools.utils.save_datasets`). Default ``None`` resolves
            to the ordinary concurrent write for every source (PyESPER protects
            itself). Pass ``True`` to force the serialized, one-task-at-a-time
            write everywhere -- a manual low-memory / troubleshooting tool. Only
            applied when ``use_dask`` is True.
        subchunk : bool, optional
            Just-in-time build a kerchunk-subchunked reference for multi-file
            GLORYS sources (see ``glorys_subchunk.py``) and read from it
            instead of the raw per-day files. Default True; pass False to
            read the raw files directly.
        test : bool, optional
            Truncate the generation loop after 2 iterations (for unit tests).
        only : set[str], optional
            Canonical input-category keys (see
            ``input_generator.resolve_input_selection``) to restrict generation to.
            The resulting in-memory blueprint/settings only reflect the generated
            subset (plus grid, which always runs) -- callers doing a subset run
            should not proceed to ``configure_build()``.

        Returns
        -------
        cstar_models.UclaRomsBlueprint or None
            The blueprint updated with all input file locations, or ``None``
            when ``test=True`` truncates the generation loop early -- callers
            passing ``test=True`` (unit tests only) must not use the return
            value.

        Raises
        ------
        RuntimeError
            If blueprint is not initialized, or if settings are not initialized.

        """
        log.debug(
            "generate_inputs: entering for %r (clobber=%s, use_dask=%s, subchunk=%s, "
            "start_date=%s, end_date=%s, only=%s)",
            self.name,
            clobber,
            use_dask,
            subchunk,
            self.start_date,
            self.end_date,
            only,
        )

        if self.ucla_roms_blueprint is None:
            raise RuntimeError("Blueprint must be initialized before generating inputs")

        # Ensure settings are initialized before generating inputs.
        if (
            not hasattr(self, "_settings_compile_time")
            or not self._settings_compile_time
        ):
            raise RuntimeError("_settings_compile_time is not initialized or is empty.")
        if not hasattr(self, "_settings_run_time") or not self._settings_run_time:
            raise RuntimeError("_settings_run_time is not initialized or is empty.")

        # Prepare source data if not already done.
        if self.src_data is None:
            self.ensure_source_data(include_streamable=False)

        ucla_roms_blueprint_elements = input_generator.RomsInputGenerator(
            domain_name=self.name,
            start_date=self.start_date,
            end_date=self.end_date,
            input_data_dir=self.input_data_dir,
            grid=self.grid,
            grid_parent=self.grid_parent,
            grid_children=self.grid_children,
            children=self.children,
            nest_period=self.nest_period,
            settings_compile_time=self._settings_compile_time,
            settings_run_time=self._settings_run_time,
            has_bgc=self._has_bgc,
            boundaries=self.open_boundaries,
            # ensure_source_data (just above) always sets src_data in production;
            # cast rather than raise here so a caller that stubs/mocks it out (as
            # several tests do, along with RomsInputGenerator itself) is unaffected.
            source_data=cast("source_datasets.SourceDatasets", self.src_data),
            forcing_override=self.forcing_override,
            model_reference_date=self.model_reference_date,
            ucla_roms_blueprint_dir=self.ucla_roms_blueprint_dir,
            partitioning=self.partitioning,
            cdr_mode=self.cdr_mode,
            cdr_forcing=self.cdr_forcing,
            cdr_forcing_file=self.cdr_forcing_file,
            carbonate_sensitivity=self.carbonate_sensitivity,
            use_dask=use_dask,
            dask_num_workers=dask_num_workers,
            serialize_dask_write=serialize_dask_write,
            subchunk=subchunk,
            use_pio=self._use_pio,
            verbose=self.verbose,
        ).generate_all(clobber=clobber, test=test, only=only)

        if ucla_roms_blueprint_elements is None:
            raise RuntimeError(
                "Blueprint mismatch detected, but input files exist. "
                "Set clobber=True to overwrite existing input files."
            )

        if test:
            return None

        # Update the blueprint with the generated input data.
        ucla_roms_blueprint_dict = self.ucla_roms_blueprint.model_dump()
        ucla_roms_blueprint_dict["grid"] = (
            ucla_roms_blueprint_elements.grid.model_dump()
            if ucla_roms_blueprint_elements.grid
            else None
        )
        ucla_roms_blueprint_dict["initial_conditions"] = (
            ucla_roms_blueprint_elements.initial_conditions.model_dump()
            if ucla_roms_blueprint_elements.initial_conditions
            else None
        )
        ucla_roms_blueprint_dict["forcing"] = (
            ucla_roms_blueprint_elements.forcing.model_dump()
            if ucla_roms_blueprint_elements.forcing
            else None
        )
        ucla_roms_blueprint_dict["cdr_forcing"] = (
            ucla_roms_blueprint_elements.cdr_forcing.model_dump()
            if ucla_roms_blueprint_elements.cdr_forcing
            else None
        )
        ucla_roms_blueprint_dict["nesting_info"] = {
            name: dataset.model_dump()
            for name, dataset in ucla_roms_blueprint_elements.nesting_info.items()
        }

        # Settings are stored in a sidecar YAML, not in the blueprint itself.
        ucla_roms_blueprint_dict["runtime_params"] = None

        self.ucla_roms_blueprint = cstar_models.UclaRomsBlueprint.model_construct(
            **ucla_roms_blueprint_dict
        )
        # The blueprint now carries real input locations (not placeholders), so
        # configure_build can re-validate it against the cstar models at emit time.
        self._inputs_generated = True
        return self.ucla_roms_blueprint

    def _init_settings_compile_time(self) -> None:
        """
        Initialize the compile-time settings dictionary from the resolved ForgeBlueprint.

        ``cppdefs`` is the only compile-time section. It is used as the basis for
        template rendering during `configure_build()`; user overrides can still be
        applied via `_update_settings_compile_time()` or `configure_build()`.

        **Called by:** `_initialize_ucla_roms_blueprint()` during initialization.
        """
        if self.resolved_settings is None:
            raise ValueError(
                "resolved_settings is required (the ForgeBlueprint ``model_settings``); "
                "construct via ForgeExecutor.from_forge_blueprint."
            )
        cppdefs = copy.deepcopy(self.resolved_settings.get("cppdefs", {}))
        for side, is_open in self.open_boundaries.model_dump().items():
            cppdefs[f"obc_{side}"] = is_open
        self._settings_compile_time = {"cppdefs": cppdefs}

    def _init_settings_run_time(self) -> None:
        """
        Initialize the run-time settings dictionary from the resolved ForgeBlueprint.

        The authoritative, host-independent base is ``resolved_settings`` (the ForgeBlueprint
        ``model_settings``): every non-``cppdefs`` section, deep-copied. The resolver
        already carries the genuinely-computed numerics (``time_stepping``, ``v_sponge``,
        ``extract_data``), so they are NOT re-derived here — that would clobber e.g. an
        explicitly-resolved ``dt``. Only the sections the config deliberately omits because
        they embed host/identity or a run-level value are ADDED: ``title``,
        ``output_root_name``, and ``reference_date_settings`` (from ``model_reference_date``).

        **Called by:** `_initialize_ucla_roms_blueprint()` during initialization.
        """
        if self.resolved_settings is None:
            raise ValueError(
                "resolved_settings is required (the ForgeBlueprint ``model_settings``); "
                "construct via ForgeExecutor.from_forge_blueprint."
            )
        self._settings_run_time = {
            k: copy.deepcopy(v)
            for k, v in self.resolved_settings.items()
            if k != "cppdefs"
        }
        self._settings_run_time["title"] = dict(
            casename=self.casename,
        )
        self._settings_run_time["output_root_name"] = dict(
            output_root_name=str(self.run_output_dir / "output" / self.casename),
        )
        # Emit the model reference date (t=0) into the namelist, derived from the
        # same blueprint value passed to the roms-tools input objects. The namelist
        # has no sub-day granularity, so only year/month/day are carried.
        mrd = self.model_reference_date or datetime(2000, 1, 1)
        self._settings_run_time["reference_date_settings"] = dict(
            reference_date=[mrd.year, mrd.month, mrd.day],
        )

    def _update_settings_compile_time(
        self, settings_compile_time: dict[str, Any]
    ) -> None:
        """
        Update compile-time settings by recursively merging nested dictionaries.

        Top-level keys must already exist on the builder. Nested dicts are merged
        recursively so partial overrides do not drop sibling keys.

        **Merging Behavior:**

        - If key exists in both: nested dicts are merged recursively
        - If key exists only in new settings: raises ValueError (unknown key)
        - Non-dict values, or dict replacing a non-dict: replaced directly

        Parameters
        ----------
        settings_compile_time : Dict[str, Any]
            Dictionary of compile-time settings to merge into `_settings_compile_time`.
            Top-level keys must match existing keys in `_settings_compile_time`.

        Raises
        ------
        ValueError
            If a top-level key in `settings_compile_time` is not present in
            `_settings_compile_time` (unknown setting key).
        """
        if not settings_compile_time:
            return

        for key, value in settings_compile_time.items():
            if key in self._settings_compile_time:
                if isinstance(self._settings_compile_time[key], dict) and isinstance(
                    value, dict
                ):
                    value_copy = copy.deepcopy(value)
                    _deep_merge_settings_dict(
                        self._settings_compile_time[key], value_copy
                    )
                else:
                    self._settings_compile_time[key] = (
                        copy.deepcopy(value)
                        if not isinstance(value, (str, int, float, bool, type(None)))
                        else value
                    )
            else:
                raise ValueError(
                    f"Unknown compile-time setting key: '{key}'. "
                    f"Valid keys are: {sorted(self._settings_compile_time.keys())}"
                )

    def _update_settings_run_time(self, settings_run_time: dict[str, Any]) -> None:
        """
        Update run-time settings by recursively merging nested dictionaries.

        Top-level keys must already exist on the builder. Nested dicts are merged
        recursively so partial overrides (e.g. only ``dt`` under ``time_stepping``)
        do not remove sibling keys populated from defaults.

        **Merging Behavior:**

        - If key exists in both: nested dicts are merged recursively
        - If key exists only in new settings: raises ValueError (unknown key)
        - Non-dict values, or dict replacing a non-dict: replaced directly

        Parameters
        ----------
        settings_run_time : Dict[str, Any]
            Dictionary of run-time settings to merge into `_settings_run_time`.
            Top-level keys must match existing keys in `_settings_run_time`.

        Raises
        ------
        ValueError
            If a top-level key in `settings_run_time` is not present in
            `_settings_run_time` (unknown setting key).
        """
        if not settings_run_time:
            return

        for key, value in settings_run_time.items():
            if key in self._settings_run_time:
                if isinstance(self._settings_run_time[key], dict) and isinstance(
                    value, dict
                ):
                    value_copy = copy.deepcopy(value)
                    # TODO: Evaluate whether corrective logic for passed-in values should live here
                    # Do we need to correct anything else?
                    if key == "time_stepping" and "ntimes" in value_copy:
                        value_copy["ntimes"] = round(value_copy["ntimes"])
                    _deep_merge_settings_dict(self._settings_run_time[key], value_copy)
                else:
                    self._settings_run_time[key] = (
                        copy.deepcopy(value)
                        if not isinstance(value, (str, int, float, bool, type(None)))
                        else value
                    )
            else:
                # Unknown key - raise error
                raise ValueError(
                    f"Unknown run-time setting key: '{key}'. "
                    f"Valid keys are: {sorted(self._settings_run_time.keys())}"
                )

    @classmethod
    def from_forge_blueprint(
        cls, cfg: Any, host: HostPaths | None = None, verbose: bool = False
    ) -> ForgeExecutor:
        """Canonical constructor: build the executor directly from a resolved
        ``ForgeBlueprint`` (the forge application's blueprint) + the injected ``host``.

        This is the single derivation path from a ForgeBlueprint to a runnable builder. The
        domain-catalog path routes through the resolver
        (``forge_blueprint_resolve.build_forge_blueprint``) to produce the ``ForgeBlueprint`` and then
        here — so there is one place that maps blueprint → builder inputs
        (``forge_blueprint_engine.forge_blueprint_to_builder_kwargs``).

        ``verbose`` must be supplied here (rather than only at ``generate_inputs``)
        because the Grid/``align_grids`` calls run during ``model_post_init``, i.e.
        before any post-construction method call could set it.
        """
        from cstar.applications.forge.engine import (
            forge_blueprint_to_builder_kwargs,
        )

        return cls(**forge_blueprint_to_builder_kwargs(cfg), host=host, verbose=verbose)

    def _river_tracer_lengths(self) -> dict[str, int]:
        """The ``ntracers`` length of each local river forcing file in the
        in-memory blueprint, keyed by location.

        A file that is not local or cannot be read (a remote location, a test
        placeholder) is skipped: there is nothing to compare, and the check
        must not turn an unreadable file into a different error.
        """

        def as_dict(obj: Any) -> dict[str, Any]:
            # The in-memory blueprint holds plain dicts after generate_inputs
            # rebuilds it, and models otherwise (see get_ds).
            if hasattr(obj, "model_dump"):
                obj = obj.model_dump()
            return obj if isinstance(obj, dict) else {}

        with _suppress_pydantic_warnings():
            river = as_dict(as_dict(self.ucla_roms_blueprint).get("forcing")).get(
                "river"
            )
            items = as_dict(river).get("data") or []
        lengths: dict[str, int] = {}
        for item in items:
            location = str(as_dict(item).get("location") or "")
            if not location or not Path(location).is_file():
                continue
            try:
                with warnings.catch_warnings():
                    warnings.filterwarnings(
                        "ignore", category=FutureWarning, module="xarray"
                    )
                    with xr.open_dataset(location, decode_timedelta=False) as ds:
                        sizes = dict(ds.sizes)
            except Exception as e:
                log.debug("river forcing %s: could not read ntracers (%s)", location, e)
                continue
            if "ntracers" in sizes:
                lengths[location] = int(sizes["ntracers"])
        return lengths

    def configure_build(
        self,
        compile_time_settings: dict[str, Any] | None = None,
        run_time_settings: dict[str, Any] | None = None,
        **kwargs,
    ):
        """
        Configure blueprint by rendering templates, then persist the final blueprint.

        This method renders Jinja2 templates with current settings to produce
        configuration files needed for model compilation and execution.

        **Process:**

        1. Validates blueprint is initialized and template configuration exists
        2. Drops version-gated run-time sections the pinned ucla-roms release's
           schema doesn't model, then merges user-provided settings overrides
           with existing settings
        3. Clears compile-time and run-time code output directories
        4. Produces configuration files:

           - Compile-time: renders cppdefs.opt from its Jinja2 template
           - Run-time: writes namelist.nml (write_roms_namelist) and copies
             static run-time files (e.g., marbl_in)
        5. Updates blueprint with rendered code locations and file lists
        6. Sets blueprint partitioning.use_pio and runtime_params, and its
           provenance when one is supplied
        7. Re-validates the final blueprint against the installed C-Star models
           (only when `generate_inputs()` has run -- the placeholder blueprint
           cannot validate), so an extra="forbid" mismatch fails at emit time
        8. Persists the blueprint to disk -- the only time it is written

        This is expected to run after `generate_inputs()` has populated the
        in-memory blueprint with real input data file locations.

        **Settings:**

        Settings are merged using deep merge, preserving existing values while
        allowing user overrides. Run-time timestep (`dt`) can be provided
        explicitly or will be computed from CFL criterion.

        **Template Rendering:**

        Templates are rendered from the model specification's template locations
        using the current settings dictionaries. The rendered files are written
        to the code output directories and the blueprint is updated with their
        locations.

        Parameters
        ----------
        compile_time_settings : Dict[str, Any], optional
            Compile-time settings to override defaults. Merged with existing
            settings using deep merge. Defaults to empty dict.
        run_time_settings : Dict[str, Any], optional
            Run-time settings to override defaults. If a "time_stepping" dict
            with a "dt" key is provided, it will be used for timestep calculation;
            otherwise, the timestep is computed from CFL criterion.
            A version-gated section the pinned ucla-roms release's schema
            doesn't model (e.g. ``cdr_lite_output`` under a 0.6.x pin) is
            dropped with an INFO log, not rejected as an unknown key, unless
            its enable switch is on (``ValueError``). A pre-0.9.0 section name
            (``cdr_tracer_output``) is renamed to its current one.
            Defaults to empty dict.
        **kwargs
            ``explicit_overrides`` (the blueprint's ``composition.overrides``) are the
            settings a user set by hand; one that contradicts a value generation
            derived (``GENERATION_DERIVED_LEAF_KEYS``) raises ``ValueError``.
            ``n_tracers`` (int) overrides the tracer count derived from the live
            run-time settings (which, after generation, carry the CDR tracer counts
            read off the generated CDR forcing). ``provenance`` (`Provenance`) is the provenance the emitted
            blueprint records, as built by ``emitted_provenance``; without it the
            blueprint is written with none.

        Returns
        -------
        ROMSSimulation
            The C-Star simulation instance created from the configured blueprint.

        Raises
        ------
        RuntimeError
            If blueprint is not initialized (must call `generate_inputs()` first).
        ValueError
            If the model spec does not have required template configuration or
            properties (e.g., n_tracers).
        """
        log.debug("configure_build: entering for %r", self.name)

        # Initialize to empty dict if None
        if compile_time_settings is None:
            compile_time_settings = {}
        if run_time_settings is None:
            run_time_settings = {}

        # Validate that blueprint is initialized
        if self.ucla_roms_blueprint is None:
            raise RuntimeError(
                "Blueprint must be initialized before configuration. Call generate_inputs() first."
            )

        # Initialize settings from defaults if not already initialized
        if (
            not hasattr(self, "_settings_compile_time")
            or self._settings_compile_time is None
        ):
            self._init_settings_compile_time()
        if not hasattr(self, "_settings_run_time") or self._settings_run_time is None:
            self._init_settings_run_time()

        # Select the run-time settings tier for the pinned ucla-roms ref once,
        # up front: it decides both the version-gated pruning just below and
        # whether the output-stream precheck further down applies.
        pinned_roms_ref = (
            self.code_spec.roms.commit or self.code_spec.roms.branch
            if self.code_spec is not None
            else None
        )
        # The ref ``code.roms`` pins, as a release where a commit hash resolves to one.
        code_roms_ref = (
            release_ref_for_remote(self.code_spec.roms.location, pinned_roms_ref)
            if self.code_spec is not None and pinned_roms_ref
            else pinned_roms_ref
        )
        effective_roms_ref = namelist_ref_for_application(
            self.emitted_application, code_roms_ref
        )
        with warnings.catch_warnings():
            # See the matching resolver guard: an internal version probe
            # shouldn't repeat the non-semver-pin warning surfaced elsewhere.
            warnings.simplefilter("ignore", UserWarning)
            settings_cls = run_time_settings_for_ref(
                str(effective_roms_ref) if effective_roms_ref is not None else None
            )

        # Legacy section names (pre-ucla-roms 0.9.0 forge vocabulary) in the
        # incoming overrides or in a settings snapshot that skipped blueprint
        # migration are renamed first: the merge below rejects an unknown
        # top-level key, and pruning/validation would otherwise never see them.
        # The overrides are copied so the caller's nested dicts stay untouched.
        run_time_settings = copy.deepcopy(run_time_settings)
        if renamed := {
            **normalize_legacy_sections(run_time_settings),
            **normalize_legacy_sections(self._settings_run_time),
        }:
            log.debug("configure_build: renamed legacy settings section(s) %s", renamed)

        # Version-gated section pruning, mirroring the resolver's: a stored
        # blueprint reaches configure_build without re-resolving, so it can
        # still carry a section (e.g. cdr_lite_output, ucla-roms >= 0.7.0)
        # this pin's schema doesn't model. Prune both the base settings and the
        # incoming overrides before merging (the merge rejects a top-level key
        # the base lacks), and before the CDR nets and output-stream precheck
        # below, which read the raw dict and would otherwise act on it.
        pruned = set(
            prune_version_gated_sections(
                self._settings_run_time,
                settings_cls,
                application=self.emitted_application,
            )
        ) | set(
            prune_version_gated_sections(
                run_time_settings, settings_cls, application=self.emitted_application
            )
        )
        if pruned:
            log.info(
                "configure_build: pruned run-time settings section(s) %s: the pinned "
                "ucla-roms ref %r selects %s, whose namelist schema does not model them.",
                sorted(pruned),
                effective_roms_ref,
                settings_cls.__name__,
            )

        # Unknown keys, pipe forcing and empty tiles, on the settings the merges
        # below produce: before them, as the run-time merge refuses an unknown
        # section without naming the nearest valid one.
        check_settings_supported(
            _merged_settings(
                self._settings_run_time,
                run_time_settings,
                self._settings_compile_time,
                compile_time_settings,
            ),
            settings_cls,
        )

        # Update settings with user-provided overrides (deep merge to preserve existing settings)
        self._update_settings_compile_time(compile_time_settings)
        self._update_settings_run_time(run_time_settings)
        # The overlay leaves out what generation derives (split_model_settings), so
        # the settings now hold the generated values; refuse an explicit override
        # that contradicts one, which the pre-generation check could not see.
        if explicit_overrides := kwargs.get("explicit_overrides"):
            check_derived_overrides(
                explicit_overrides,
                {
                    **self._settings_run_time,
                    "cppdefs": self._settings_compile_time.get("cppdefs", {}),
                },
            )

        # Ensure ntimes is an integer (don't recalculate, just ensure type is correct)
        if "time_stepping" in self._settings_run_time:
            if "ntimes" in self._settings_run_time["time_stepping"]:
                ntimes = self._settings_run_time["time_stepping"]["ntimes"]
                # Convert to integer if it's a float
                if isinstance(ntimes, float):
                    self._settings_run_time["time_stepping"]["ntimes"] = round(ntimes)

        # Restart-period consistency net, mirroring the resolver's guard: stored
        # blueprints (hand-edited or not) reach configure_build without
        # re-resolving, so this is the enforcement point of record for that path.
        check_rst_period_divisible(
            self._settings_run_time.get("time_stepping", {}).get("dt"),
            self._settings_run_time.get("ocean_vars", {}),
        )

        # CDR-output consistency net, mirroring the resolver's consistency block:
        # stored blueprints reach configure_build without re-resolving, and wizard
        # accordion overrides apply after the resolver, so this is the enforcement
        # point of record. A generated CDR forcing (or a user-supplied
        # cdr_forcing_file) is active regardless of the stored snapshot -- as is
        # "upscaled" mode, even though neither field is populated for it: real CDR
        # tracers exist at runtime under that mode too. An active mode needs the
        # CDR_FORCING cppdef (it compiles cdr_frc, with or without MARBL) and, with
        # MARBL, implies CDR output; without MARBL check_cdr_forcing_mode rejects
        # ucla-roms < 0.9.1, and "upscaled" outside bgc_mode "cdr_lite" or before
        # ucla-roms 0.11.0.
        cdr_active = bool(
            self.cdr_forcing or self.cdr_forcing_file or self.cdr_mode == "upscaled"
        )
        cppdefs = self._settings_compile_time.setdefault("cppdefs", {})
        bgc_mode = bgc_mode_from_cppdefs(cppdefs)
        # Before check_cdr_forcing_mode below, so a pin that is too old for the
        # mode is reported as such rather than as a generic CDR-without-MARBL error.
        if bgc_mode == "cdr_lite":
            check_cdr_lite_mode_roms(
                str(effective_roms_ref) if effective_roms_ref is not None else None
            )
        check_diagnostics_pio(
            cppdefs,
            str(effective_roms_ref) if effective_roms_ref is not None else None,
        )
        if cdr_active and not cppdefs.get("cdr_forcing"):
            cppdefs["cdr_forcing"] = True
            log.info(
                "configure_build: CDR forcing is active; forcing cppdefs.cdr_forcing=True "
                "(CDR_FORCING compiles ucla-roms' cdr_frc)."
            )
        if cdr_active and check_cdr_forcing_mode(
            self.cdr_mode,
            bgc_mode=bgc_mode,
            roms_ref=str(effective_roms_ref)
            if effective_roms_ref is not None
            else None,
        ):
            self._settings_run_time.setdefault("cdr_output", {})["do_cdr_output"] = True
        # The resolver's upscaled cdr_nz_chd rule, for the commit-hash pin it left
        # undecided: from the release the hash resolved to, 0 takes the level
        # count from the CDR file (see cdr_nz_chd_from_file).
        if (
            self.cdr_mode == "upscaled"
            and is_commit_hash(pinned_roms_ref)
            and cdr_nz_chd_from_file(effective_roms_ref)
        ):
            cdr_frc = self._settings_run_time.setdefault("cdr_frc", {})
            if cdr_frc.get("nz_chd") != 0:
                log.info(
                    "configure_build: ucla-roms commit %s (%s) reads the CDR level "
                    "count from the file; setting cdr_frc.nz_chd=0 (was %r).",
                    pinned_roms_ref,
                    effective_roms_ref,
                    cdr_frc.get("nz_chd"),
                )
            cdr_frc["nz_chd"] = 0
        # bgc_mode "cdr_lite" (CDR-lite tracers, no MARBL): the generation step
        # derived nt_cdr_oae/nt_cdr_dor from the CDR forcing's tracer axis (the
        # "upscaled" mode generates none, so the user states them), and the
        # _cdrtrc stream is the only output the CDR tracers appear in, so it is
        # forced on (ROMS aborts at init if it is on with zero CDR tracers, hence
        # the count check first, which also names the likely authoring mistake).
        if bgc_mode == "cdr_lite":
            param = self._settings_run_time.get("param") or {}
            if self.cdr_mode == "upscaled":
                check_upscaled_cdr_lite_tracer_counts(param)
            if not cdr_active or not (
                int(param.get("nt_cdr_oae") or 0) + int(param.get("nt_cdr_dor") or 0)
            ):
                raise ValueError(
                    "bgc_mode cdr_lite but the CDR forcing defines no CDR-LiTE "
                    "tracers (nt_cdr_oae + nt_cdr_dor == 0); use releases with "
                    "tracer_set=cdr_lite"
                    + ("" if cdr_active else " (no CDR forcing is configured)")
                    + "."
                )
            lite_output = self._settings_run_time.setdefault("cdr_lite_output", {})
            if not lite_output.get("do_cdr_lite_output"):
                lite_output["do_cdr_lite_output"] = True
                log.info(
                    "configure_build: bgc_mode is cdr_lite; forcing "
                    "cdr_lite_output.do_cdr_lite_output=True (the _cdrtrc stream is "
                    "the only output the CDR-LiTE tracers appear in)."
                )
        # do_cdr_output requires MARBL (rejected by the shared check, as is
        # do_upscale), plus the CDR_FORCING cppdef (both gate compiling ucla-roms'
        # cdr_output.F90), and the MARBL diagnostics ucla-roms looks up by name,
        # unchecked.
        check_marbl_only_outputs(
            self._settings_run_time,
            bgc_mode_is_marbl=bgc_mode == "marbl",
            cdr_lite_tracers=bgc_mode == "cdr_lite",
            roms_ref=str(effective_roms_ref)
            if effective_roms_ref is not None
            else None,
        )
        if self._settings_run_time.get("cdr_output", {}).get("do_cdr_output"):
            if not cppdefs.get("cdr_forcing"):
                cppdefs["cdr_forcing"] = True
                log.info(
                    "configure_build: do_cdr_output is True; forcing cppdefs.cdr_forcing=True "
                    "(CDR_FORCING gates ucla-roms' cdr_output.F90)."
                )
            marbl = self._settings_run_time.setdefault("marbl_bgc", {})
            before = list(marbl.get("marbl_diagnostics_to_write") or [])
            after = ensure_cdr_output_marbl_diagnostics(before)
            if after != before:
                marbl["marbl_diagnostics_to_write"] = after
                log.info(
                    "configure_build: do_cdr_output is True; added missing required MARBL "
                    "diagnostics to marbl_bgc.marbl_diagnostics_to_write (%s).",
                    sorted(set(after) - set(before)),
                )

        # CDR tracer / gas-exchange output consistency net, mirroring the
        # resolver's equivalent block: stored blueprints and wizard accordion
        # edits can set do_cdr_lite_output/do_cdr_gas_exch_output after
        # resolve time, so this is the enforcement point of record for that
        # path too. The per-stream MARBL requirement (gas exchange only) and its
        # message are shared with the resolver via check_cdr_output_sections.
        cppdefs = self._settings_compile_time.setdefault("cppdefs", {})
        if check_cdr_output_sections(
            self._settings_run_time,
            bgc_mode_is_marbl=cppdefs.get("marbl", False),
            settings_cls=settings_cls,
        ) and not cppdefs.get("cdr_forcing"):
            cppdefs["cdr_forcing"] = True
            log.info(
                "configure_build: CDR tracer/gas-exchange output is enabled; forcing "
                "cppdefs.cdr_forcing=True (CDR_FORCING gates ucla-roms' CDR tracer/"
                "gas-exchange output modules)."
            )

        # CDR_LITE net, mirroring the resolver's: cppdefs.cdr_lite is derived from
        # cdr_lite.cdr_online_carbonate_sensitivity, which run-time overrides can
        # turn on or off after resolve time. A stale True here is a value an earlier
        # resolve derived, so it is recomputed rather than rejected.
        cdr_lite_needed = check_cdr_lite_sections(
            self._settings_run_time, bgc_mode=bgc_mode, settings_cls=settings_cls
        )
        if cdr_lite_needed != bool(cppdefs.get("cdr_lite")):
            cppdefs["cdr_lite"] = cdr_lite_needed
            log.info(
                "configure_build: setting cppdefs.cdr_lite=%s (derived from "
                'bgc_mode "cdr_lite" or cdr_lite.cdr_online_carbonate_sensitivity).',
                cdr_lite_needed,
            )

        # BGC tracer count net, mirroring the resolver's: a stored or hand-edited
        # blueprint can carry ntrc_bio > 0 with MARBL off, which ROMS would run
        # with unnamed tracers. Shared via check_bgc_tracer_count.
        check_bgc_tracer_count(
            self._settings_run_time.get("param") or {},
            bgc_mode_is_marbl=cppdefs.get("marbl", False),
        )

        # Constant iron and tendency filter net, mirroring the resolver's: a stored
        # or hand-edited blueprint can request marbl_bgc.use_constant_fe or
        # marbl_tendency_limit with MARBL off, where ucla-roms never reads the
        # group. Shared via check_marbl_bgc_needs_marbl.
        check_marbl_bgc_needs_marbl(
            self._settings_run_time.get("marbl_bgc") or {},
            bgc_mode_is_marbl=cppdefs.get("marbl", False),
        )

        # Tracer advection net, mirroring the resolver's: a stored blueprint can
        # carry a scheme ROMS stops on with the other settings. Shared via
        # check_tracer_advection; from 0.18.0 the spline switch is refused.
        check_parabolic_splines(cppdefs, settings_cls=settings_cls)
        check_tracer_advection({**self._settings_run_time, "cppdefs": cppdefs})

        # MARBL code, boundary block and CHL/Fe providers, mirroring the resolver's
        # (first, as there). Shared via check_forcing_coverage.
        check_forcing_coverage(
            self.forcing,
            cppdefs=cppdefs,
            marbl_code=None
            if self.code_spec is None
            else builds_marbl(self.code_spec, self.emitted_application),
            open_boundaries=self.open_boundaries.model_dump(),
            is_child=self.grid_kwargs_parent is not None,
        )

        # MARBL BGC-inputs net, mirroring the resolver's: a stored or hand-edited
        # blueprint run with validate=False can pair a MARBL build with physics-only
        # boundary or initial conditions, which ucla-roms >= 0.14.0 stops on at
        # startup. Shared via check_marbl_bgc_inputs.
        if self.forcing is not None:
            check_marbl_bgc_inputs(
                self.forcing,
                open_boundaries=self.open_boundaries.model_dump(),
                is_child=self.grid_kwargs_parent is not None,
                marbl=cppdefs.get("marbl", False),
                roms_ref=str(effective_roms_ref)
                if effective_roms_ref is not None
                else None,
            )

        # CDR releases net, mirroring the resolver's: a stored or hand-edited
        # blueprint, or a wizard override applied after the resolver, can move the
        # run window off the CDR window or the releases, or set
        # cdr_frc.time_interpolation against the releases. Shared via
        # check_cdr_releases.
        check_cdr_releases(
            self.cdr_forcing,
            start_date=self.start_date,
            end_date=self.end_date,
            time_interpolation=(self._settings_run_time.get("cdr_frc") or {}).get(
                "time_interpolation"
            ),
        )

        # Restoring-flux output net, mirroring the resolver's, on the cppdefs
        # generation left (it sets sal_restore for an SSS restoring file).
        check_restoring_flux_output(
            self._settings_run_time.get("surf_flux") or {},
            sal_restore=cppdefs.get("sal_restore", False),
            settings_cls=settings_cls,
        )

        # Derive n_tracers up front: prefer the value passed by the caller;
        # otherwise derive it from the live run-time settings (T + S + BGC +
        # passive + CDR tracers), which carry the CDR tracer counts the generation
        # step read off the CDR forcing -- the stored blueprint snapshot predates
        # them. Needed below both to build the namelist for the output-stream
        # precheck and later to render cppdefs.opt/namelist.nml.
        if "n_tracers" in kwargs:
            n_tracers = int(kwargs["n_tracers"])
        else:
            n_tracers = n_tracers_from_param(self._settings_run_time.get("param") or {})

        # River tracer count net: ucla-roms >= 0.9.0 aborts at init unless every
        # river forcing file holds n_tracers or n_tracers minus the CDR block, and
        # the CDR counts are only final here (the river step runs before the CDR
        # forcing step derives them). Checked against the files ROMS will read.
        check_river_tracer_counts(
            self._river_tracer_lengths(),
            n_tracers=n_tracers,
            param=self._settings_run_time.get("param") or {},
            roms_ref=str(effective_roms_ref)
            if effective_roms_ref is not None
            else None,
        )

        # Output-stream / restart-rollover consistency net (ucla-roms >= 0.5.0's
        # check_output_divides_rst, precheck.F90), mirroring the resolver's guard
        # (build_forge_blueprint): stored blueprints reach configure_build without
        # re-resolving, and the CDR-output net above and wizard accordion overrides
        # can both still change do_cdr_output/cppdefs after the resolver ran, so
        # this is the enforcement point of record for that path. `extract` is
        # covered by this general check too, like every other stream (unlike the
        # resolver, there's no friendlier extract-specific message to append here).
        #
        # The checker is keyed on C-Star's canonical namelist vocabulary
        # (RomsNamelistBase group field names / real Fortran keys), not forge's
        # settings-dict vocabulary -- build the same RomsNamelistBase subclass
        # `write_roms_namelist` below builds and feed its `model_dump()`.
        # (`write_roms_namelist` re-validates/rebuilds this from
        # `_settings_run_time` again when it writes namelist.nml; that
        # duplication is intentional and cheap -- this check must run before
        # any build side effects (the mkdir/render calls just below), so it
        # can't reuse an object built later in this method.)
        gpu = self.emitted_application == GPU_APP_NAME
        if gpu or output_precheck_applies_to(settings_cls):
            rt = settings_cls.model_validate(
                self._settings_run_time,
                context={APPLICATION_CONTEXT: self.emitted_application},
            )
            nml = build_namelist(
                rt, n_tracers, self._settings_compile_time.get("cppdefs", {})
            )
        if gpu:
            # The GPU model's own limits (stored blueprints reach here without
            # re-resolving): features and values it stops on, array sizes.
            with warnings.catch_warnings():
                # The ref was probed once already (namelist_ref_for_application).
                warnings.simplefilter("ignore", UserWarning)
                gpu_schema = gpu_namelist_schema_for_ref(code_roms_ref)
            check_gpu_features(nml, gpu_schema)
            check_gpu_array_sizes(nml)
        if output_precheck_applies_to(settings_cls):
            check_output_streams_divide_rst(
                nml.model_dump(),
                cppdefs_for_precheck(
                    self._settings_compile_time.get("cppdefs", {}),
                    self._settings_run_time.get("upscale_output", {}),
                    settings_cls,
                ),
                settings_cls=settings_cls,
            )
        # Averaged MARBL streams vs the MARBL timestep net (ucla-roms >= 0.13.0's
        # check_avg_ends_on_marbl_step), mirroring the resolver's guard for stored
        # blueprints, on the release a commit-hash pin resolves to.
        check_marbl_step_averages(
            {
                **self._settings_run_time,
                "cppdefs": self._settings_compile_time.get("cppdefs", {}),
            },
            settings_cls=settings_cls,
            roms_ref=effective_roms_ref,
        )
        # Output periods vs dt, the MARBL step ceiling, and a run that writes nothing.
        for message in check_output_cadence(
            {
                **self._settings_run_time,
                "cppdefs": self._settings_compile_time.get("cppdefs", {}),
            },
            settings_cls=settings_cls,
            start_date=self.start_date,
            end_date=self.end_date,
        ):
            log.warning(message)

        # Ensure build output directories exist before writing files.
        self.run_time_code_dir.mkdir(parents=True, exist_ok=True)

        # ------------------------------------------------------------------
        # 1. Compile-time: render cppdefs.opt from its Jinja2 template, on a
        #    release that reads one. A release without it (ucla-roms >= 0.17.0)
        #    takes the cppdefs settings from the namelist (step 3) and needs no
        #    compile-time code at all. All other former *.opt outputs are
        #    already handled by the namelist.
        #    The template may reference run-time namelist sections (e.g.
        #    cdr_frc, upscale_output) to gate CPP flags, so we merge the
        #    run-time settings into the render context alongside the
        #    compile-time settings. Extra keys are ignored by the template.
        # ------------------------------------------------------------------
        compile_time_code: dict[str, Any] | None = None
        if namelist_schema_for(settings_cls).reads_cppdefs_opt:
            if (
                self.code_spec is not None
                and self.code_spec.templates_compile_time is None
            ):
                # Loading and blueprint_problems refuse this before any input is
                # generated; this is reached only with validation skipped.
                raise ValueError(
                    f"ucla-roms {effective_roms_ref} reads a compile-time "
                    "cppdefs.opt, so code.templates_compile_time is required"
                )
            self.compile_time_code_dir.mkdir(parents=True, exist_ok=True)
            compile_time_code = render_roms_settings(
                template_files=["cppdefs.opt.j2"],
                template_dir=self._stage_templates("compile_time"),
                settings_dict={
                    **self._settings_compile_time,
                    **self._settings_run_time,
                },
                code_output_dir=self.compile_time_code_dir,
                n_tracers=n_tracers,
            )

        # ------------------------------------------------------------------
        # 2. Run-time static files: copy any non-template files listed in the
        #    run_time filter (e.g. marbl_in).
        #    These are model-specific support files that aren't templated.
        # ------------------------------------------------------------------
        run_time_static_files = [
            f for f in self._template_files("run_time") if not f.endswith(".j2")
        ]
        copied_run_time_files: list[str] = []
        if run_time_static_files:
            _copied = render_roms_settings(
                template_files=run_time_static_files,
                template_dir=self._stage_templates("run_time"),
                settings_dict={},  # plain copy — no template variables needed
                code_output_dir=self.run_time_code_dir,
            )
            copied_run_time_files = _copied["filter"]["files"]

        # ------------------------------------------------------------------
        # 3. Run-time namelist: write namelist.nml from merged settings.
        #    This replaces the former roms.in template output and absorbs
        #    all former *.opt parameters, and on a release without cppdefs.opt
        #    the cppdefs settings too.
        # ------------------------------------------------------------------
        write_roms_namelist(
            settings_run_time=self._settings_run_time,
            output_dir=self.run_time_code_dir,
            n_tracers=n_tracers,
            # Selects the namelist schema variant; None (code_spec unset) keeps
            # the legacy (< 0.4.0) schema.
            roms_ref=effective_roms_ref,
            cppdefs=self._settings_compile_time.get("cppdefs", {}),
        )

        # Build the run-time code descriptor: namelist + any copied static files.
        run_time_code = {
            "location": str(self.run_time_code_dir.resolve()),
            "branch": "na",
            "filter": {"files": sorted(["namelist.nml", *copied_run_time_files])},
        }

        # Suppress Pydantic serialization warnings when using model_dump(mode='json') and model_construct
        with _suppress_pydantic_warnings():
            ucla_roms_blueprint_dict = self.ucla_roms_blueprint.model_dump(mode="json")
            code_dict = ucla_roms_blueprint_dict["code"]
            # Convert dicts from render_roms_settings / write_roms_namelist to CodeRepository objects
            code_dict["compile_time"] = (
                None
                if compile_time_code is None
                else cstar_models.CodeRepository.model_construct(**compile_time_code)
            )
            code_dict["run_time"] = cstar_models.CodeRepository.model_construct(
                **run_time_code
            )
            ucla_roms_blueprint_dict["code"] = (
                cstar_models.ROMSCompositeCodeRepository.model_construct(**code_dict)
            )

            # model_params (and its time_step/use_pio fields) is gone in schema
            # 3.0.0+: time_step now comes solely from the namelist's
            # time_stepping.dt (already written above), and use_pio moves onto
            # partitioning. model_dump() serialized partitioning as a plain
            # dict here (mode="json"), so stamp use_pio directly on it -- this
            # is the authoritative write for direct ForgeExecutor constructions
            # whose supplied partitioning didn't already carry use_pio.
            ucla_roms_blueprint_dict["partitioning"]["use_pio"] = self._use_pio
            # No output_dir here: it is a pre-2.0.0 field superseded by the
            # blueprint working_dir. That one is left unset too, so C-Star places
            # the run under its own default (blueprint_runs/ucla_roms/<name>) or
            # the workplan step directory.
            ucla_roms_blueprint_dict["runtime_params"] = {
                "start_date": self.start_date,
                "end_date": self.end_date,
            }
            # The engine mints the provenance of this emission (see
            # ``emitted_provenance``). Set as the model, not a dict, so the
            # blueprint built below holds a real ``Provenance``.
            if (provenance := kwargs.get("provenance")) is not None:
                ucla_roms_blueprint_dict["provenance"] = provenance

            self.ucla_roms_blueprint = cstar_models.UclaRomsBlueprint.model_construct(
                **ucla_roms_blueprint_dict
            )
            # With real (generated) inputs the blueprint is complete: re-validate
            # it against the installed C-Star models before it is persisted, so a
            # mismatch fails here instead of when C-Star loads the file.
            if self._inputs_generated:
                self.ucla_roms_blueprint = self._validated_ucla_roms_blueprint()
            self.persist()
