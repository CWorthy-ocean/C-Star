"""
Input generation classes for CSFORGE models.

This module provides classes for generating input data files for ocean models.
The base InputGenerator class defines the interface, and RomsInputGenerator
generates the ROMS input files.
"""

from __future__ import annotations

import contextlib
import dataclasses
import hashlib
import importlib.metadata
import json
import logging
import os
import re
import warnings
from dataclasses import dataclass, field
from datetime import date, datetime, timedelta
from pathlib import Path
from typing import TYPE_CHECKING, Any, Literal, TypeVar

import dask
import numba
import roms_tools as rt
import xarray as xr
import yaml
from pydantic import BaseModel, ConfigDict, Field
from roms_tools.setup.utils import pop_grid_data
from threadpoolctl import threadpool_limits

import cstar.applications.ucla_roms.models as cstar_models
from cstar.applications.forge import source_datasets
from cstar.applications.forge.blueprint import (
    BLEND_FALLBACK_INHERITED_FIELDS,
    CHILD_GRID_NETCDF_STEM_PREFIX,
    NESTING_NETCDF_STEM_PREFIX,
    NESTING_PERIOD_DEFAULT,
    CarbonateSensitivitySpec,
    NestedChild,
    OpenBoundaries,
    TopographySource,
    UserProvidedFile,
    children_include_pressure_fluxes,
)
from cstar.applications.forge.engine import CHILD_VERTICAL_KWARGS
from cstar.applications.forge.file_system import INPUT_RECORD_NAME
from cstar.applications.forge.input_record import InputRecord
from cstar.applications.forge.namelist_model import (
    bgc_mode_from_cppdefs,
    cdr_tracer_counts,
    n_tracers_from_param,
    river_tracer_floor,
)
from cstar.applications.forge.source_registry import ROMS_TOOLS_SOURCE_NAME
from cstar.applications.forge.time_coverage import (
    as_paths,
    check_forcing_covers_window,
    check_initial_time,
    restamp_initial_time,
)
from cstar.applications.forge.user_files import (
    stage_user_netcdf,
    user_file_paths,
    verify_user_file,
)
from cstar.applications.forge.util import check_cdr_release_positions, mem_log
from cstar.base.provenance import canonical_hash
from cstar.base.utils import convert_to_cdf5, cpus_available
from cstar.orchestration.models import Resource
from cstar.roms.input_dataset import (
    CARBONATE_SENSITIVITY_REMEDY,
    CARBONATE_SENSITIVITY_VARIABLES,
    missing_carbonate_sensitivity_variables,
)
from cstar.roms.namelist import per_child_value

if TYPE_CHECKING:
    from collections.abc import Callable, Iterable, Mapping

log = logging.getLogger(__name__)

# Basename stem for CDR NetCDF: ``{domain_name}_cdr.nc``. The full name contains the
# substring ``cdr.nc`` by convention (a former C-Star build check enforced this).
CDR_FORCING_NETCDF_STEM = "cdr"


@contextlib.contextmanager
def _numba_num_threads(n: int):
    """Pin numba's own internal (``prange``) thread pool to ``n`` threads.

    ``threadpool_limits`` (used alongside this, for BLAS/OpenMP) does NOT reach
    numba: ``threadpoolctl.threadpool_info()`` never lists numba's threading layer
    as a controllable pool. A numba ``@njit(parallel=True)`` kernel (e.g. PyESPER's
    ``_tansig_kernel``, used by the ESPER BGC source) otherwise claims
    ``numba.get_num_threads()`` threads -- all visible cores -- *per call*, which
    combined with `dask_num_workers` concurrent dask worker threads each
    independently triggering that is the same N-outer x N-inner oversubscription
    BLAS needs pinning for. Pinning to ``n`` (not 1, and not unconstrained) splits
    the machine's cores between dask's own worker count and each worker's internal
    BLAS/numba parallelism instead of forcing either extreme.
    """
    # numba.set_num_threads raises ValueError for n > numba.config.NUMBA_NUM_THREADS
    # (the launch-time ceiling -- the whole node's core count, or a smaller value
    # if the NUMBA_NUM_THREADS env var pinned it) -- clamp rather than let a
    # generous `inner_threads` computed from `cpus_available` crash generation.
    prev = numba.get_num_threads()
    numba.set_num_threads(min(n, numba.config.NUMBA_NUM_THREADS))
    try:
        yield
    finally:
        numba.set_num_threads(prev)


# Sentinel Resource.location for a child domain with no generated initial
# conditions -- see the ``initial_conditions`` placeholder in
# RomsInputGenerator.__init__ for why this exists. A plain string validates
# fine (Resource.location is ``FilePath | HttpUrl | str``); the "cstar-forge:"
# prefix and greppable name make it obvious this was never a real file path.
CHILD_IC_PLACEHOLDER_LOCATION = (
    "cstar-forge:child-domain-initial-conditions-placeholder"
)

# Sentinel Resource.location for "upscaled" CDR mode (ForgeExecutor.cdr_mode ==
# "upscaled" -- see forge_blueprint.CdrSpec.mode's docstring): no generation step
# runs (the real CDR-forcing data is supplied by C-Star's runtime orchestrator
# from an upscaled/multi-domain run, not by Forge), so there is no real Resource
# to emit here, just like a child domain with no generated initial conditions
# above. A greppable sentinel, same shape/rationale as
# CHILD_IC_PLACEHOLDER_LOCATION: C-Star's orchestrator is expected to later
# replace this Resource with the real runtime-supplied path, but that
# replacement directive does not exist yet -- this is forge-only for now.
UPSCALED_CDR_PLACEHOLDER_LOCATION = "cstar-forge:upscaled-cdr-forcing-placeholder"

# Matches the part of a candidate filename's stem that follows a planned output's
# stem, for the known roms-tools multi-file suffixes: grouped time chunks
# (``_YYYYMM``/``_YYYY``, e.g. ``_202001``), climatology (``_clim``), and
# ``partition_netcdf`` tiles (``.N``, e.g. ``.0``). Empty match = exact stem.
# Deliberately does NOT match arbitrary suffixes like ``_child`` -- see
# ``RomsInputGenerator._matches_planned_output``.
_PLANNED_OUTPUT_TAIL_RE = re.compile(r"^(_\d+|_clim|\.\d+)?$")

# Longest ``use_vars`` tag kept readable in a BGC output file name. A longer list
# (e.g. every MARBL tracer a unified source supplies) is replaced by a count plus a
# short digest, so the file name -- which ROMS reads into a fixed-size buffer via its
# namelist path -- stays short. See ``RomsInputGenerator._bgc_output_suffix``.
_MAX_BGC_VARS_TAG_LENGTH = 40


def _rename_for_roms_tools(out: dict[str, Any], name: str) -> dict[str, Any]:
    """Swap a Forge logical source name for the name roms-tools registers it under.

    The two agree for almost every source. They differ where Forge needs a finer
    distinction than roms-tools does -- ``WOA_BGC`` vs the SSS-restoring ``WOA``,
    which stage different file sets into the same directory but are one and the same
    ``"WOA"`` BGC source to roms-tools. See ``ROMS_TOOLS_SOURCE_NAME``.

    Returns ``out`` unchanged (not a copy) when no rename applies.
    """
    renamed = ROMS_TOOLS_SOURCE_NAME.get(name)
    if renamed is not None:
        out["name"] = renamed
    return out


def filter_paths_by_time_window(
    paths: list[Path],
    start: datetime,
    end: datetime,
) -> list[Path]:
    """
    Subset per-day source files to those whose filename date falls in [start, end].

    Daily-staged sources (e.g. GLORYS, see ``SourceDatasets._construct_glorys_path``)
    encode the date as a trailing ``YYYYMMDD`` in the stem. Dates are compared at
    day resolution, inclusive on both ends. If any filename has no parseable date,
    or the filter would leave nothing, the original list is returned unchanged —
    callers must never end up with fewer files than the consumer needs.
    """
    dated: list[tuple[Path, datetime]] = []
    for p in paths:
        m = re.search(r"(\d{8})(?!.*\d{8})", Path(p).stem)  # last YYYYMMDD in stem
        if m is None:
            return paths
        try:
            dated.append((p, datetime.strptime(m.group(1), "%Y%m%d")))
        except ValueError:
            return paths
    lo, hi = start.date(), end.date()
    kept = [p for p, d in dated if lo <= d.date() <= hi]
    if not kept:
        return paths
    return kept


def netcdf_filename_component(component: str) -> str:
    """
    Sanitize a domain or input-name segment for ``{a}_{b}.nc`` basenames.

    Generated NetCDF files must not contain ``.`` except the ``.nc`` suffix (e.g. version
    strings like ``v0.1`` become ``v0_1``).
    """
    return str(component).replace(".", "_")


def netcdf_basename(domain_name: str, input_name: str) -> str:
    """Return the ``{domain}_{input}.nc`` basename forge gives a generated input.

    Both segments pass through :func:`netcdf_filename_component`; this is the
    one place that spells the rule, shared by input generation and by the
    ``forge`` application's emitted-blueprint prediction.
    """
    return f"{netcdf_filename_component(domain_name)}_{netcdf_filename_component(input_name)}.nc"


def extract_data_settings(
    domain_name: str, children: Mapping[str, Mapping[str, Any]], nest_period: float
) -> dict[str, Any]:
    """The ``extract_data`` settings for a parent's ordered ``children`` (name ->
    ``N``/``theta_s``/``theta_b``/``hc``): one value per key for one child, else
    one list entry per child, in the order ROMS reads them.
    """
    return {
        "do_extract": True,
        "extract_file": per_child_value(
            [
                netcdf_basename(domain_name, f"{NESTING_NETCDF_STEM_PREFIX}{name}")
                for name in children
            ]
        ),
        **{
            leaf: per_child_value([child[kwarg] for child in children.values()])
            for kwarg, leaf in CHILD_VERTICAL_KWARGS.items()
        },
        "extract_period": nest_period,
        "extract_root_name": per_child_value(list(children)),
    }


def _has_planned_output_tail(planned: Path, candidate: Path) -> bool:
    """True if ``candidate`` is ``planned``'s stem plus an accepted multi-file tail.

    The tail is one of ``_PLANNED_OUTPUT_TAIL_RE`` (grouped ``_YYYYMM``, ``_clim``,
    or a partition ``.N``); an exact match has an empty tail.
    """
    if not candidate.stem.startswith(planned.stem):
        return False
    return bool(_PLANNED_OUTPUT_TAIL_RE.fullmatch(candidate.stem[len(planned.stem) :]))


def _output_on_disk(planned: Path) -> bool:
    """True if ``planned`` exists, exactly or with a grouped/climatology/partition tail.

    Standalone version of ``RomsInputGenerator._planned_netcdf_already_present``
    (without its other-planned-outputs exclusion), for naming decisions made before
    the generator's planned-output set exists. Leftover ``_nc4`` intermediates
    never count.
    """
    return planned.exists() or any(
        "_nc4" not in candidate.name and _has_planned_output_tail(planned, candidate)
        for candidate in planned.parent.glob(f"{planned.stem}*.nc")
    )


def carbonate_sensitivity_destinations(
    input_data_dir: Path, files: Iterable[UserProvidedFile]
) -> list[Path]:
    """Where the staged copies of user-supplied carbonate sensitivity ``files`` land:
    ``input_data_dir``, under each file's own basename (they are not generated, so
    carry no ``{domain}_{input}`` name).

    The one place that spells the rule, shared by the staging step, the planned
    outputs of ``RomsInputGenerator`` and the executor's.
    """
    return [Path(input_data_dir) / Path(f.location).name for f in files]


class UclaRomsBlueprintInputData(BaseModel):
    """
    Subset of UclaRomsBlueprint containing only input data fields.

    This includes only the fields related to input data generation:
    - grid
    - initial_conditions
    - forcing
    - cdr_forcing
    """

    model_config = ConfigDict(extra="forbid")

    grid: cstar_models.Dataset | None = Field(default=None, validate_default=False)
    """Grid dataset."""

    initial_conditions: cstar_models.Dataset | None = Field(
        default=None, validate_default=False
    )
    """Initial conditions dataset."""

    forcing: cstar_models.ForcingConfiguration | None = Field(
        default=None, validate_default=False
    )
    """Forcing configuration."""

    cdr_forcing: cstar_models.Dataset | None = Field(
        default=None, validate_default=False
    )
    """CDR forcing dataset."""

    nesting_info: dict[str, cstar_models.Dataset] = Field(default_factory=dict)
    """Nesting info dataset of each child grid, by child name."""


@dataclass
class InputGenerator:
    """
    Base class for generating input data files for ocean models.

    This class defines the interface for input data generation. Subclasses
    should implement the model-specific generation methods.
    """

    # Core configuration
    domain_name: str
    start_date: Any
    end_date: Any

    # Output directory for generated NetCDFs — injected by the caller (executor).
    # Required: input_generator no longer resolves paths from cstar.applications.forge.config (so C-Star can
    # supply its own when the forge application relocates). kw_only so subclasses can
    # declare required positional fields without dataclass default-ordering conflicts.
    input_data_dir: Path = field(kw_only=True)

    def __post_init__(self):
        """Create the injected output directory."""
        self.input_data_dir = Path(self.input_data_dir)
        self.input_data_dir.mkdir(parents=True, exist_ok=True)

    def generate_all(self):
        """
        Generate all input files for this model.

        Subclasses should implement this method to generate all required inputs.
        """
        raise NotImplementedError("Subclasses must implement generate_all()")

    def _forcing_filename(self, input_name: str) -> Path:
        """Construct the NetCDF filename for a given input name."""
        return self.input_data_dir / netcdf_basename(self.domain_name, input_name)

    def _ensure_empty_or_clobber(self, clobber: bool) -> bool:
        """Report the files already in the input directory.

        With ``clobber`` there is nothing to report or remove: ``--clobber`` has
        already emptied the step directory before generation starts.
        """
        existing = list(self.input_data_dir.glob("*.nc"))

        if existing and not clobber:
            # Count is all *.nc in the directory; reuse applies only to *planned* outputs
            # (see generate_all), which may be fewer — e.g. partitioned/suffixed names or
            # leftover files from other runs.
            print(
                f"ℹ️  Input directory contains {len(existing)} .nc file(s): {self.input_data_dir}\n"
                "   (Continuing without clobber; per-step reuse follows the planned output list.)"
            )

        return True


RunDate = Literal["start_date", "end_date"]
_BOTH_RUN_DATES: tuple[RunDate, ...] = ("start_date", "end_date")


# Input generation registry
class InputStep:
    """Metadata for a single ROMS input generation step."""

    def __init__(
        self,
        name: str,
        order: int,
        label: str,
        handler: Callable,
        run_dates: tuple[RunDate, ...] = _BOTH_RUN_DATES,
    ):
        self.name = name  # canonical key used for filenames & paths
        self.order = order  # execution order
        self.label = label  # human-readable label
        self.handler = (
            handler  # function expecting `self` (RomsInputGenerator instance)
        )
        self.run_dates = run_dates  # the run dates the handler reads


INPUT_REGISTRY: dict[str, InputStep] = {}

# User-facing aliases for `--only-inputs` / `only=` selection, mapped onto the
# canonical INPUT_REGISTRY keys. Category-level only (no per-item selection).
_INPUT_SELECTION_ALIASES: dict[str, str] = {
    "grid": "grid",
    "initial_conditions": "initial_conditions",
    "ic": "initial_conditions",
    "initial": "initial_conditions",
    "surface": "forcing.surface",
    "forcing.surface": "forcing.surface",
    "boundary": "forcing.boundary",
    "bry": "forcing.boundary",
    "forcing.boundary": "forcing.boundary",
    "tidal": "forcing.tidal",
    "tides": "forcing.tidal",
    "forcing.tidal": "forcing.tidal",
    "river": "forcing.river",
    "rivers": "forcing.river",
    "forcing.river": "forcing.river",
    "cdr": "cdr_forcing",
    "cdr_forcing": "cdr_forcing",
    "carbonate_sensitivity": "forcing.carbonate_sensitivity",
    "forcing.carbonate_sensitivity": "forcing.carbonate_sensitivity",
}


def resolve_input_selection(names: Iterable[str]) -> set[str]:
    """
    Normalize a user-supplied ``--only-inputs``/``only=`` selection to the
    canonical ``INPUT_REGISTRY`` key set.

    Lowercases each name and maps it through ``_INPUT_SELECTION_ALIASES``.
    Raises ``ValueError`` listing the valid names if any token is unrecognized.
    """
    resolved: set[str] = set()
    unknown: list[str] = []
    for raw in names:
        key = _INPUT_SELECTION_ALIASES.get(raw.strip().lower())
        if key is None:
            unknown.append(raw)
        else:
            resolved.add(key)
    if unknown:
        valid = sorted(set(_INPUT_SELECTION_ALIASES))
        raise ValueError(
            f"Unknown input selection {unknown!r}. Valid names: {', '.join(valid)}"
        )
    return resolved


def register_input(
    name: str,
    order: int,
    label: str | None = None,
    run_dates: tuple[RunDate, ...] = _BOTH_RUN_DATES,
):
    """
    Decorator to register an input-generation step.

    Parameters
    ----------
    name : str
        Key for this input (e.g., 'grid', 'initial_conditions', 'forcing.surface').
        This will be used in filenames, and to index the registry.
    order : int
        Execution order in `generate_all()`. Lower numbers run first.
    label : str, optional
        Human-readable label for progress messages. If omitted, `name` is used.
    run_dates : tuple of {"start_date", "end_date"}, optional
        The run dates the handler reads, both by default. Name fewer only when the
        handler never reads the others: the input's settings fingerprint leaves
        them out, so a file made under another value of them is reused. The grid
        step reads none whatever this says.
    """

    def decorator(func: Callable):
        step_label = label or name
        INPUT_REGISTRY[name] = InputStep(
            name=name,
            order=order,
            label=step_label,
            handler=func,
            run_dates=run_dates,
        )
        return func

    return decorator


_T = TypeVar("_T")


@dataclass(frozen=True)
class _CdrAxis:
    """What a CDR forcing dataset says about its tracer axis (:func:`_cdr_axis`)."""

    names: tuple[str, ...] | None
    """The ``tracer_name`` coordinate on ``ntracers``, or ``None`` when absent."""
    has_trcflx: bool
    """Whether the file carries ``cdr_trcflx`` (tracer-perturbation releases)."""


def _cdr_axis(ds: xr.Dataset) -> _CdrAxis:
    """Read the tracer axis off a CDR forcing dataset (an ``rt.CDRForcing.ds`` or an
    opened file). roms-tools writes ``tracer_name`` as a string coordinate on
    ``ntracers``; one without it (hand-made, or written by an older roms-tools)
    has ``names=None``.
    """
    if "tracer_name" not in ds.coords or "ntracers" not in ds.sizes:
        return _CdrAxis(names=None, has_trcflx=False)
    return _CdrAxis(
        names=tuple(str(name) for name in ds["tracer_name"].values),
        has_trcflx="cdr_trcflx" in ds.data_vars,
    )


def _require_element(value: _T | None, field_name: str) -> _T:
    """Narrow a ``ucla_roms_blueprint_elements`` field to non-``None``.

    ``RomsInputGenerator.__post_init__`` creates the placeholder for each field
    (``grid``/``initial_conditions``/``cdr_forcing``/``forcing``) exactly when a
    generator that fills it is scheduled in ``input_list``; the only callers are
    those generators, so the field is always set by the time they run.
    """
    if value is None:
        raise ValueError(
            f"ucla_roms_blueprint_elements.{field_name} was not initialized before "
            "generation; its input step must be scheduled in input_list."
        )
    return value


@dataclass
class RomsInputGenerator(InputGenerator):
    """
    ROMS input file generation.

    This class handles generation of all ROMS input files including:
    - Grid
    - Initial conditions
    - Surface forcing
    - Boundary forcing
    - Tidal forcing
    - River forcing
    - CDR forcing
    - Carbonate sensitivity forcing (user-supplied files only)
    - Corrections
    """

    grid: rt.Grid
    boundaries: OpenBoundaries
    source_data: source_datasets.SourceDatasets
    ucla_roms_blueprint_dir: Path
    partitioning: cstar_models.PartitioningParameterSet
    cdr_mode: str = "none"
    """Which of the five CDR modes drives this run (from ``ForgeExecutor.cdr_mode``
    -- see ``forge_blueprint.CdrSpec.mode``'s docstring). Only "upscaled" changes
    behavior here: no CDR generation step is scheduled (neither ``cdr_forcing``
    nor ``cdr_forcing_file`` is populated for that mode, so the ``if self.cdr_forcing
    or self.cdr_forcing_file`` check below is already False for it), and a
    placeholder ``Resource`` (``UPSCALED_CDR_PLACEHOLDER_LOCATION``) is emitted onto
    ``ucla_roms_blueprint_elements.cdr_forcing`` instead, mirroring the child-IC
    placeholder pattern below. The other four modes need no branch here: "none"
    already schedules nothing (both fields unset), and "simple"/"yaml"/"netcdf" are
    indistinguishable from each other at this layer (all just "cdr_forcing or
    cdr_forcing_file is set" -- the mode-specific handling lives upstream, in the
    resolver's CdrSpec and ForgeExecutor's field validation)."""
    cdr_forcing: dict | None = None
    cdr_forcing_file: UserProvidedFile | dict[str, Any] | None = None
    """A user-supplied pre-made CDR-forcing netCDF (from ``ForgeExecutor.cdr_forcing_file``),
    used in place of building one via ``rt.CDRForcing`` from ``cdr_forcing``. Mutually
    exclusive with ``cdr_forcing`` (enforced upstream by the ``ForgeBlueprint`` schema).
    """
    carbonate_sensitivity: CarbonateSensitivitySpec | None = None
    """User-supplied carbonate sensitivity files (from ``ForgeExecutor.carbonate_sensitivity``),
    staged by the ``forcing.carbonate_sensitivity`` step and listed in the emitted
    blueprint. Only a ``bgc_mode: cdr_lite`` build reads them; ``None`` leaves them to the
    ``carbonate-sensitivity-from`` workplan directive."""
    forcing_override: dict[str, Any] | None = None
    """The fully-resolved initial-conditions + forcing selection driving input generation.
    Keys mirror the inputs block structure: 'initial_conditions', 'forcing' (with sub-keys
    'surface', 'boundary', 'tidal', 'river'). Always supplied on the ForgeBlueprint path (the
    resolver fills it from the model default or an authored selection); the grid is generated
    from the injected ``grid`` object regardless."""
    model_reference_date: datetime | None = None
    """ROMS model reference date (t=0). Forwarded to every rt object that accepts it.
    If None, roms-tools defaults to 2000-01-01."""
    grid_parent: rt.Grid | None = None
    grid_children: dict[str, rt.Grid] = field(default_factory=dict)
    children: dict[str, NestedChild] = field(default_factory=dict)
    nest_period: float = NESTING_PERIOD_DEFAULT
    settings_compile_time: dict[str, Any] | None = None
    """Executor-owned live compile-time settings dict (``ForgeExecutor._settings_compile_time``),
    bound by reference -- not copied. Generation steps read and mutate it directly;
    the executor's dict IS this object's ``_settings_compile_time``, so there is no
    merge-back step. When None (standalone/test use), a fresh empty dict is created."""
    settings_run_time: dict[str, Any] | None = None
    """Executor-owned live run-time settings dict (``ForgeExecutor._settings_run_time``),
    bound by reference -- not copied. Generation steps read and mutate it directly;
    the executor's dict IS this object's ``_settings_run_time``, so there is no
    merge-back step. When None (standalone/test use), a fresh empty dict is created."""
    use_dask: bool = True
    dask_num_workers: int = 8
    """Cap on dask's default threaded-scheduler worker count during ``generate_all``'s
    per-step loop. Each worker's own BLAS/numba call is, in turn, capped to its own
    share of the remaining cores (see ``generate_all``'s ``inner_threads``
    computation) rather than pinned to 1 -- without any cap, on high-core HPC nodes
    each dask worker's own BLAS/numba call would spawn a core-sized thread pool,
    N-workers x N-threads oversubscription that can hang or badly thrash. Only
    applied when ``use_dask`` is True -- the eager (non-dask) path has no
    dask-driven parallelism to protect against. Default 8; configurable via
    ``--dask-num-workers``."""
    serialize_dask_write: bool | None = None
    """Passed through as ``serialize_dask=`` to every roms-tools ``.save()`` call
    (see :func:`roms_tools.utils.save_datasets`). Default ``None`` resolves to
    the ordinary concurrent write (dask's normal several-worker scheduler) for
    every source, ESPER included -- PyESPER serialises its own kernels and
    budgets its own chunk memory, so no source needs the serialized regime any
    more. Pass ``True`` to force every write onto dask's synchronous scheduler
    (one task at a time, BLAS/numba boosted to every visible core): a manual
    tool for low-memory machines -- it bounds peak memory to a single task's
    footprint, which the threaded scheduler cannot guarantee -- and for
    troubleshooting scheduler-dependent failures. Costs wall time (measured
    1.57x slower on a production IC save, and ~3x on a 12-month boundary physics
    write: ~4.2h serialized vs 70-77min concurrent). Only applied when
    ``use_dask`` is True.

    This is the blunt, global setting. Prefer the per-source blueprint field
    ``BgcSourceItem.serialize_dask``, which serializes one bgc source's own write
    and leaves everything else -- notably the physics boundary write, which has
    never been the memory problem -- on the concurrent path. This field is the
    fallback each source inherits when it does not set its own (see
    ``_bgc_serialize_flags``)."""
    use_pio: bool = False
    """Whether ROMS is built against ParallelIO. Every roms-tools save is left at
    its default format (NETCDF4/HDF5 -- fast); when ``use_pio`` is True, each
    output is additionally routed through :meth:`_pio_mangle`/:meth:`_pio_finalize`
    to produce a CDF-5 (``NETCDF3_64BIT_DATA``) file via an ``nccopy -k cdf5``
    subprocess instead of roms-tools' native (much slower at scale) CDF-5 writer.
    Off by default; mirrors ``ForgeExecutor._use_pio``."""
    subchunk: bool = True
    """When True (the default), just-in-time build a kerchunk-subchunked reference
    for multi-file GLORYS sources (see ``glorys_subchunk.py``) and hand its path
    through in place of the raw per-day files. No roms-tools patching involved
    -- kerchunk's own xarray backend auto-detects the reference, so roms-tools reads
    it via its normal loader. Files subchunking can't split (compressed, for one) are
    read directly instead, with a warning. Disable via ``--no-subchunk``."""
    verbose: bool = False
    """Runtime diagnostic flag (forwarded from ``ForgeExecutor.verbose``): forwarded
    as ``verbose=`` to the roms-tools calls that support it (make_nesting_info), and
    gates timing/memory instrumentation (``mem_log``) around every roms-tools
    constructor and ``.save()`` in this class. Off by default; enabled via
    ``--verbose``."""
    has_bgc: bool = False
    """Whether the model build includes MARBL BGC (from ``cppdefs.marbl``); gates
    ``include_bgc`` on ``make_nesting_info`` and the run-time ``bgc`` section writes.
    Mirrors ``ForgeExecutor._has_bgc``, and the ``use_pio`` field's pattern above."""

    # Memoized subchunk reference paths, keyed by dataset key (e.g. "GLORYS_REGIONAL"),
    # so IC + boundary + bgc-physics-boundary reuse one reference instead of rebuilding.
    _subchunk_refs: dict[str, Path] = field(default_factory=dict, init=False)
    # Dataset keys whose files subchunking can't split, read directly instead; kept so
    # later consumers neither re-translate the files nor repeat the warning.
    _subchunk_skipped: set[str] = field(default_factory=set, init=False)

    # Blueprint elements containing input data
    ucla_roms_blueprint_elements: UclaRomsBlueprintInputData = field(init=False)

    # Settings dictionaries
    _settings_compile_time: dict = field(init=False)
    _settings_run_time: dict = field(init=False)

    # Coarse grid dimension flag (set during surface forcing generation)
    include_coarse_dims: bool | None = field(default=None)
    _clobber: bool = field(default=False, init=False)
    # First interp_frc derived this run -- the coarse-grid consistency check must
    # compare only values from THIS run, not the resolver-seeded defaults in the
    # shared run-time dict.
    _interp_frc_this_run: int | None = field(default=None, init=False)
    _existing_planned_outputs: set[Path] = field(default_factory=set, init=False)
    _planned_output_paths: set[Path] = field(default_factory=set, init=False)
    """All planned NetCDF outputs for this run (resolved paths), computed once in
    ``generate_all``. Used to exclude a *different* planned output's file (e.g. a
    child grid) from counting as evidence that *this* planned output exists."""
    _input_fingerprints: dict[int, str] = field(default_factory=dict, init=False)
    """Fingerprint per scheduled step, keyed by its position in the sorted step list."""
    _input_record: InputRecord = field(default_factory=InputRecord, init=False)
    """The completion record of ``input_data/``, loaded and updated by ``generate_all``."""

    def __post_init__(self):
        """Initialize paths, storage, and input list."""
        super().__post_init__()

        input_list = []

        # Grid is always generated from the injected ``grid`` object (built by the
        # executor); its handler ignores the entry kwargs, so an empty payload suffices.
        input_list.append(("grid", {}))

        # Initial conditions and forcing come from the fully-resolved forcing_override
        # (filled by the resolver from the model default or an authored selection).
        if self.forcing_override is None:
            raise ValueError(
                "RomsInputGenerator requires a forcing_override (resolved initial "
                "conditions + forcing); none was provided."
            )
        fo = self.forcing_override
        if fo.get("initial_conditions"):
            input_list.append(("initial_conditions", dict(fo["initial_conditions"])))
        for category, items in (fo.get("forcing") or {}).items():
            if category == "boundary":
                # `boundary` is a single BoundaryForcing-shaped dict (physics
                # `source` + `bgc_sources` list), not a list of items -- one
                # `rt.BoundaryForcing` call handles the whole section internally
                # (physics + every bgc source), unlike surface/tidal/river.
                if items:
                    input_list.append(("forcing.boundary", dict(items)))
                continue
            for item in items or []:
                input_list.append((f"forcing.{category}", dict(item)))

        # Optional user-provided CDR forcing via builder kwarg (either a generated
        # config -- cdr_kwargs -- or a pre-made custom_file; mutually exclusive,
        # enforced upstream by the ForgeBlueprint schema).
        # Merge with model-specified cdr_list if that input already exists.
        if self.cdr_forcing or self.cdr_forcing_file:
            input_list.append(
                (
                    "cdr_forcing",
                    {
                        "cdr_kwargs": self.cdr_forcing,
                        "custom_file": self.cdr_forcing_file,
                    },
                )
            )

        # Optional user-supplied carbonate sensitivity files. Only a CDR-LiTE build
        # reads them (as surface forcing); the default is to leave them to the
        # ``carbonate-sensitivity-from`` workplan directive. Keyed on the live
        # compile-time settings, like the other build-time nets.
        bgc_mode = bgc_mode_from_cppdefs(
            (self.settings_compile_time or {}).get("cppdefs") or {}
        )
        if self.carbonate_sensitivity is not None:
            if bgc_mode != "cdr_lite":
                raise ValueError(
                    "carbonate_sensitivity files are set but the build is not "
                    f'bgc_mode "cdr_lite" (it is "{bgc_mode}"): only a CDR-LiTE '
                    "build reads them as surface forcing."
                )
            input_list.append(
                (
                    "forcing.carbonate_sensitivity",
                    {"files": list(self.carbonate_sensitivity.files)},
                )
            )
        elif bgc_mode == "cdr_lite":
            log.info(
                "No carbonate sensitivity files in the blueprint: the "
                "carbonate-sensitivity-from workplan directive must supply them."
            )

        self.input_list = input_list

        # Sanity check: verify all function keys are registered
        unique_keys = {fk for fk, _ in self.input_list}
        registry_keys = set(INPUT_REGISTRY.keys())
        missing = sorted(unique_keys - registry_keys)
        if missing:
            raise ValueError(
                "The following inputs are listed in `input_list` but "
                f"have no registered handlers: {', '.join(missing)}"
            )

        # Initialize ucla_roms_blueprint_elements with empty datasets
        forcing_keys = set(cstar_models.ForcingConfiguration.model_fields)
        forcing_dict = {}
        for key in unique_keys:
            # Extract subkey for forcing categories
            if key.startswith("forcing."):
                subkey = key.split(".", 1)[1]
                if subkey in forcing_keys:
                    forcing_dict[subkey] = cstar_models.Dataset(data=[])

        # Check that required forcing categories are present
        if forcing_dict:
            if "boundary" not in forcing_dict:
                if self.grid_parent is not None:
                    # A child/nested domain receives its boundary values from the
                    # parent's nesting.nc extraction, so the resolver deliberately
                    # emits no boundary items (see _build_forcing in
                    # forge_blueprint_resolve). C-Star's ForcingConfiguration still
                    # requires the boundary field, so satisfy it with an empty
                    # dataset — mirroring the all-open-boundaries-False case, where
                    # generation is skipped and the dataset stays empty.
                    forcing_dict["boundary"] = cstar_models.Dataset(data=[])
                else:
                    raise ValueError(
                        "Missing required 'boundary' forcing category. "
                        "Boundary forcing must be specified in forcing_override."
                    )
            if "surface" not in forcing_dict:
                raise ValueError(
                    "Missing required 'surface' forcing category. "
                    "Surface forcing must be specified in forcing_override."
                )

        # Create ForcingConfiguration if we have forcing categories
        forcing_config = None
        if forcing_dict:
            forcing_config = cstar_models.ForcingConfiguration(**forcing_dict)

        # Initial conditions: normally present in unique_keys (generation is
        # planned via input_list/_generate_initial_conditions) and left as an
        # empty placeholder Dataset here, like grid -- filled in once generated.
        # Absent means a child domain with no explicit IC (the resolver already
        # rejects a non-child domain with no IC upstream -- see
        # forge_blueprint_resolve._build_forcing -- this is defense in depth).
        # A child can't just get None/an empty Dataset the way boundary does:
        # C-Star's UclaRomsBlueprint requires initial_conditions non-empty
        # (min_length=1), and its orchestrator validates the emitted blueprint
        # eagerly at workplan-prep time -- BEFORE the runtime 'nest-from'
        # directive gets a chance to replace it with the parent-derived initial
        # state. So a child with no IC needs a schema-valid PLACEHOLDER resource
        # here instead, which 'nest-from' overrides at run time.
        _ic_settings_placeholder = False
        if "initial_conditions" in unique_keys:
            initial_conditions = cstar_models.Dataset(data=[])
        elif self.grid_parent is not None:
            initial_conditions = cstar_models.Dataset(
                data=[Resource(location=CHILD_IC_PLACEHOLDER_LOCATION)],
                documentation=(
                    "Placeholder for a child domain with no generated initial "
                    "conditions; C-Star's 'nest-from' directive replaces this "
                    "with the parent-derived initial state at run time."
                ),
            )
            _ic_settings_placeholder = True
        else:
            raise ValueError(
                "Missing required 'initial_conditions' forcing category. "
                "Initial conditions must be specified in forcing_override, "
                "required unless a parent grid is provided."
            )

        # CDR forcing: normally present in unique_keys (generation is planned via
        # input_list/_generate_cdr_forcing) and left as an empty placeholder
        # Dataset here, like grid/initial_conditions -- filled in once generated.
        # "upscaled" mode schedules no generation step at all (see cdr_mode's
        # docstring above), so "cdr_forcing" is never in unique_keys for it; it
        # instead needs its own real Resource here (C-Star's UclaRomsBlueprint
        # declares cdr_forcing Dataset | None -- nullable, unlike
        # initial_conditions -- so there is no schema-validity forcing function
        # requiring this like there is for the child-IC placeholder above, but
        # the placeholder still gives C-Star's orchestrator something concrete
        # to find-and-replace with the real runtime-supplied CDR path).
        if "cdr_forcing" in unique_keys:
            cdr_forcing_dataset = cstar_models.Dataset(data=[])
        elif self.cdr_mode == "upscaled":
            cdr_forcing_dataset = cstar_models.Dataset(
                data=[Resource(location=UPSCALED_CDR_PLACEHOLDER_LOCATION)],
                documentation=(
                    "Placeholder for 'upscaled' CDR mode: no CDR forcing is "
                    "generated by Forge for this run; C-Star's runtime "
                    "orchestrator is expected to replace this with the real, "
                    "run-specific CDR forcing path."
                ),
            )
        else:
            cdr_forcing_dataset = None

        # Initialize ucla_roms_blueprint_elements
        self.ucla_roms_blueprint_elements = UclaRomsBlueprintInputData(
            grid=cstar_models.Dataset(data=[]) if "grid" in unique_keys else None,
            initial_conditions=initial_conditions,
            forcing=forcing_config,
            cdr_forcing=cdr_forcing_dataset,
        )

        # Bind the executor-owned settings dicts directly -- no copy, no merge-back.
        # Generation steps mutate these in place, and the caller (ForgeExecutor)
        # observes the writes through its own reference to the same dict.
        self._settings_compile_time = (
            self.settings_compile_time if self.settings_compile_time is not None else {}
        )
        self._settings_run_time = (
            self.settings_run_time if self.settings_run_time is not None else {}
        )
        if _ic_settings_placeholder:
            # The namelist's "initial" section (inifile) is required non-None,
            # but _generate_initial_conditions never runs for this child (no
            # explicit IC) so it never populates this key. Seed the same
            # sentinel as the blueprint placeholder above; the run-time
            # namelist is regenerated downstream from the blueprint after the
            # 'nest-from' directive supplies the real parent-derived IC.
            self._settings_run_time["initial"] = {
                "initial_file": CHILD_IC_PLACEHOLDER_LOCATION
            }

    def _pio_mangle(self, path: Path) -> Path:
        """When ``use_pio``, insert an ``_nc4`` token before the final ``.nc`` suffix
        of ``path`` so roms-tools writes its (fast, NETCDF4-default) output under a
        distinct name -- leaving the real target name free for :meth:`_pio_finalize`
        to claim only once the CDF-5 conversion has actually succeeded. A no-op when
        PIO is off.
        """
        if not self.use_pio:
            return path
        return path.with_name(path.stem + "_nc4" + path.suffix)

    def _pio_finalize(self, result):
        """Convert roms-tools' ``_nc4``-mangled NETCDF4 output(s) to CDF-5 in place
        of roms-tools' own (much slower at scale) CDF-5 writer.

        For each path in ``result`` (a single path, or a list/tuple of them --
        the container shape is preserved), runs ``nccopy -k cdf5`` from the
        ``_nc4``-mangled file to the corresponding de-mangled final name, then
        deletes the ``_nc4`` source (``cstar.base.utils.convert_to_cdf5``).
        De-mangling only touches the basename, so an ``_nc4`` substring anywhere
        in the containing directory path is untouched. Raises on a non-zero
        ``nccopy`` exit; the ``_nc4`` file is left in place and any partial final
        file is removed, so a re-run regenerates cleanly. A no-op (returns
        ``result`` unchanged) when PIO is off.
        """
        if not self.use_pio:
            return result

        is_scalar = not isinstance(result, (list, tuple))
        entries = [result] if is_scalar else list(result)

        finalized: list[str] = []
        for entry in entries:
            nc4_path = Path(entry)
            if nc4_path.suffix != ".nc":
                nc4_path = nc4_path.with_suffix(".nc")
            final_path = nc4_path.with_name(nc4_path.name.replace("_nc4", "", 1))

            with mem_log(f"pio_nccopy[{nc4_path.name}]", enabled=self.verbose):
                convert_to_cdf5(nc4_path, final_path)

            finalized.append(str(final_path))

        return finalized[0] if is_scalar else finalized

    def generate_all(
        self,
        clobber: bool = False,
        partition_files: bool = False,
        test: bool = False,
        only: set[str] | None = None,
    ):
        """
        Generate all ROMS input files for this grid using the registered
        steps whose names appear in `input_list`.

        Parameters
        ----------
        clobber : bool, optional
            If True, overwrite existing input files.
        partition_files : bool, optional
            If True, partition input files across tiles.
        test : bool, optional
            If True, truncate the loop after 2 iterations for testing purposes.
        only : set[str], optional
            Canonical ``INPUT_REGISTRY`` keys (see ``resolve_input_selection``) to
            restrict generation to. The ``grid`` step always runs regardless (cheap,
            and reused if already on disk), since every other step depends on the
            in-memory grid object. When ``None`` (default), all registered steps in
            ``input_list`` run as before.

        Returns
        -------
        UclaRomsBlueprintInputData | None
            ``self.ucla_roms_blueprint_elements``, or ``None`` if the input
            directory is non-empty and ``clobber`` is False. Compile-time and
            run-time settings are not returned: they are the executor-owned dicts
            passed in via ``settings_compile_time``/``settings_run_time`` and
            mutated in place by the generation steps, so the caller already holds
            the up-to-date dicts through its own reference.
        """
        log.debug(
            "generate_all: entering for %r (clobber=%s, test=%s, only=%s)",
            self.domain_name,
            clobber,
            test,
            only,
        )
        self._clobber = clobber
        if not self._ensure_empty_or_clobber(clobber):
            return None

        # Build list of (step, kwargs) tuples, sorted by order
        step_kwargs_list = []
        for function_key, kwargs in self.input_list:
            if function_key in INPUT_REGISTRY:
                step = INPUT_REGISTRY[function_key]
                step_kwargs_list.append((step, kwargs))

        step_kwargs_list.sort(key=lambda x: x[0].order)
        total = len(step_kwargs_list) + (1 if partition_files else 0)

        # Fail fast on an ESPER bgc source without PyESPER -- before the grid or any
        # other input is generated (see _preflight_esper_sources).
        self._preflight_esper_sources(step_kwargs_list)
        # Likewise the CDR release positions, though the CDR step comes last.
        self._preflight_cdr_releases(step_kwargs_list, only)

        # Compute planned outputs once at the start of execution. Existing files are
        # vetted against the completion record first, so a file an earlier attempt
        # left truncated, or made with other settings, is deleted before any step
        # runs and counts as absent below.
        planned = self._planned_netcdf_outputs(step_kwargs_list)
        self._planned_output_paths = {path.resolve() for path in planned}
        shared = self._fingerprint_shared_parts()
        self._input_fingerprints = {
            pos: self._input_fingerprint(step, kwargs, shared)
            for pos, (step, kwargs) in enumerate(step_kwargs_list)
        }
        running = set(self._steps_to_run(step_kwargs_list, only, test))
        self._input_record = self._vet_existing_inputs(
            step_kwargs_list,
            self._input_fingerprints,
            running,
            user_file_paths(
                [
                    [kwargs for _, kwargs in step_kwargs_list],
                    self.cdr_forcing_file,
                    self.carbonate_sensitivity,
                ]
            ),
        )
        self._existing_planned_outputs = {
            path.resolve()
            for path in planned
            if self._planned_netcdf_already_present(path)
        }
        n_planned = len(planned)
        n_already = len(self._existing_planned_outputs)
        if n_already:
            print(
                f"ℹ️  Planned NetCDF outputs this run: {n_planned}; "
                f"{n_already} already on disk (exact match, or a grouped/climatology/"
                "partition suffix, e.g. _202001.nc, _clim.nc, .0.nc) — "
                "generation/save will be skipped for those."
            )

        # On high-core HPC nodes, dask's default threaded scheduler spawns ~one
        # worker per core, and each worker's own BLAS/OpenMP/numba call spawning its
        # own core-sized thread pool is N-workers x N-threads oversubscription that
        # can hang or, at minimum, badly thrash. Rather than pin BLAS/numba to 1
        # thread each (correct but forces every step fully single-core-per-worker,
        # even ones with real per-worker parallelism to gain), split the machine's
        # cores between the *outer* (dask worker count) and *inner* (BLAS/numba
        # per-worker) levels of parallelism. Below 16 cores, fall back to the
        # original conservative 1-thread pin -- the division below would give a
        # very small/degenerate share per worker anyway, and a modest workstation
        # is exactly the case that pin was first written for. Only meaningful when
        # dask is actually driving the computation; the eager (use_dask=False) path
        # has nothing to oversubscribe.
        # cpus_available respects cgroup/cpuset/taskset restrictions (Slurm
        # allocations, containers); os.cpu_count() reports the whole node and
        # would oversubscribe a restricted allocation.
        cpu_count = cpus_available()
        # Guard against a non-positive dask_num_workers (misconfiguration, or an
        # explicit 0/negative override) -- it would otherwise divide by zero (0)
        # or produce a negative inner_threads (negative), either of which crashes
        # generation before a single input file is written; treat it as 1 worker.
        dask_num_workers = self.dask_num_workers if self.dask_num_workers > 0 else 1
        inner_threads = max(1, cpu_count // dask_num_workers) if cpu_count >= 16 else 1
        dask_cm = (
            dask.config.set(num_workers=dask_num_workers)
            if self.use_dask
            else contextlib.nullcontext()
        )
        threadpool_cm = (
            threadpool_limits(limits=inner_threads)
            if self.use_dask
            else contextlib.nullcontext()
        )
        numba_cm = (
            _numba_num_threads(inner_threads)
            if self.use_dask
            else contextlib.nullcontext()
        )
        with dask_cm, threadpool_cm, numba_cm:
            # Execute
            for idx, (step, kwargs) in enumerate(step_kwargs_list, start=1):
                if idx - 1 not in running:
                    # The decision is ``_steps_to_run``'s; this only picks the message.
                    if step.name == "forcing.boundary" and not any(
                        self.boundaries.model_dump().values()
                    ):
                        print(
                            f"\n⏭️  [{idx}/{total}] Skipping boundary forcing (all open boundaries are False)."
                        )
                    elif not test:
                        print(
                            f"\n⏭️  [{idx}/{total}] Skipping {step.label} (not in --only-inputs)."
                        )
                    continue
                print(f"\n▶️  [{idx}/{total}] {step.label}...")
                log.debug("generate_all: step %d/%d %r starting", idx, total, step.name)
                # Coarse per-step timing/memory. On Linux this block's own peak reset can
                # mask an early inner sub-block's peak (e.g. a large constructor that frees
                # before a smaller .save() runs) -- the finer per-operation mem_log blocks
                # inside each step (constructor/save, above) remain the accurate signal.
                with mem_log(f"step:{step.name}", enabled=self.verbose):
                    step.handler(self, key=step.name, **kwargs)
                self._record_step_outputs(
                    step, kwargs, self._input_fingerprints[idx - 1]
                )
                # Truncate after 2 iterations if test mode is enabled
                if test and idx >= 2:
                    print(f"\n⚠️  Test mode: truncated after {idx} iterations\n")
                    break
            # Partition step (optional)
            if partition_files:
                print(
                    f"\n▶️  [{total}/{total}] Partitioning input files across tiles..."
                )
                self._partition_files()
                # The tiles are new files under their step's planned names, so they
                # need entries too or the next attempt would delete them as unrecorded.
                for pos in sorted(running):
                    step, kwargs = step_kwargs_list[pos]
                    self._record_step_outputs(
                        step, kwargs, self._input_fingerprints[pos]
                    )
                print("\n✅ All input files generated and partitioned.\n")
            else:
                print("\n✅ All input files generated.\n")

        return self.ucla_roms_blueprint_elements

    def _steps_to_run(
        self,
        step_kwargs_list: list[tuple[InputStep, dict[str, Any]]],
        only: set[str] | None,
        test: bool,
    ) -> list[int]:
        """Positions in ``step_kwargs_list`` the ``generate_all`` loop will run."""
        boundaries_open = any(self.boundaries.model_dump().values())
        return [
            pos
            for pos, (step, _) in enumerate(step_kwargs_list)
            if not (step.name == "forcing.boundary" and not boundaries_open)
            and not (test and step.name != "forcing.boundary")
            and not (only is not None and step.name != "grid" and step.name not in only)
        ]

    @staticmethod
    def _grid_parameters(grid: rt.Grid) -> dict[str, Any]:
        """Return a grid's parameters without touching ``grid.ds``.

        ``Grid.grid_to_dict`` runs ``dataclasses.asdict``, which deep-copies the
        whole grid Dataset (GBs on a large domain) before dropping it. This
        mirrors its result, dropping keys through roms-tools' own
        ``pop_grid_data`` as ``grid_to_dict`` does: a grid rebuilt from a file
        keeps only its file name.
        """
        data = pop_grid_data(
            {f.name: getattr(grid, f.name) for f in dataclasses.fields(grid) if f.init}
        )
        if any(
            data[k] is None for k in ("size_x", "size_y", "topography_source", "hmin")
        ):
            return {"filename": os.path.abspath(data["filename"])}
        del data["filename"]
        # a custom topography file can be edited in place under the same path
        if data["topography_source"].get("name") == TopographySource.CUSTOM:
            st = os.stat(data["topography_source"]["path"])
            data["topography_file"] = [st.st_size, st.st_mtime_ns]
        return data

    def _fingerprint_shared_parts(self) -> dict[str, Any]:
        """The fingerprint inputs common to every step, gathered once per run."""
        return {
            "roms_tools": importlib.metadata.version("roms-tools"),
            "grid": self._grid_parameters(self.grid),
            "grid_parent": (
                self._grid_parameters(self.grid_parent) if self.grid_parent else None
            ),
            "use_pio": self.use_pio,
        }

    def _nesting_fingerprint(self) -> dict[str, Any] | None:
        """The inputs of the child grids and their nesting files, which the grid step
        writes.

        ``None`` when this grid has no child. Every argument of
        ``rt.make_nesting_info`` but the parent grid, which is in every step's
        fingerprint, belongs here.
        """
        if not self.grid_children:
            return None
        return {
            "children": {
                name: {
                    "grid_child": self._grid_parameters(grid),
                    "include_pressure_fluxes": self.children[
                        name
                    ].include_pressure_fluxes,
                }
                for name, grid in self.grid_children.items()
            },
            "period": self.nest_period,
            "include_bgc": self.has_bgc,
        }

    def _input_fingerprint(
        self, step: InputStep, kwargs: dict[str, Any], shared: dict[str, Any]
    ) -> str:
        """Fingerprint the settings that decide what ``step`` writes.

        Computed once per step before any handler runs: handlers mutate the
        compile- and run-time settings in place, so those dicts are never hashed
        whole. Dask, chunking and partitioning settings are left out because they
        do not change the files, and so are the run dates the step does not read
        (``InputStep.run_dates``). No dataset or NetCDF content is read.
        """

        def convert(obj: Any) -> Any:
            if isinstance(obj, (datetime, date)):
                return obj.isoformat()
            if isinstance(obj, Path):
                return str(obj)
            if isinstance(obj, BaseModel):
                return obj.model_dump(mode="json")
            if isinstance(obj, (set, frozenset)):
                return sorted(obj, key=str)
            return str(obj)

        content: dict[str, Any] = {"step": step.name, **shared}
        if step.name == "grid":
            if (nesting := self._nesting_fingerprint()) is not None:
                content["nesting"] = nesting
        else:
            content.update(
                kwargs=kwargs,
                model_reference_date=self.model_reference_date,
                boundaries=self.boundaries.model_dump(),
                has_bgc=self.has_bgc,
                cdr_mode=self.cdr_mode,
                bgc_mode=bgc_mode_from_cppdefs(
                    (self.settings_compile_time or {}).get("cppdefs") or {}
                ),
                # As 0.20.0 recorded them, so its inputs are reused; only the grid
                # step reads the nesting settings.
                nesting_period=self.nest_period,
                nesting_include_pressure_fluxes=children_include_pressure_fluxes(
                    self.children
                ),
            )
            content.update({name: getattr(self, name) for name in step.run_dates})
        return canonical_hash(json.loads(json.dumps(content, default=convert)))

    def _inputs_on_disk(self, planned: Path) -> list[Path]:
        """List the files on disk that stand for ``planned``.

        The file itself and any grouped, climatology or partition-tile files
        sharing its stem.
        """
        found = {Path(p) for p in self._glob_matching_outputs(planned)}
        found.update(
            candidate
            for candidate in planned.parent.glob(f"{planned.stem}*.nc")
            if self._matches_planned_output(planned, candidate)
        )
        return sorted(found)

    @property
    def _input_record_path(self) -> Path:
        return self.input_data_dir / INPUT_RECORD_NAME

    def _vet_existing_inputs(
        self,
        step_kwargs_list: list[tuple[InputStep, dict[str, Any]]],
        fingerprints: dict[int, str],
        running: set[int],
        protected: set[Path],
    ) -> InputRecord:
        """Delete the planned files an earlier attempt cannot vouch for.

        Runs before any handler, so nothing is regenerated by surprise halfway
        through. With ``clobber`` nothing is pruned. A directory with files and no
        record predates the record: its files are adopted unverified, with one
        warning. A user-provided file (``protected``, resolved paths) is never
        deleted, even when it sits at its planned name in ``input_data/``: it may be
        the only copy. Returns the record, saved, for the loop to update.
        """
        record = InputRecord.load(self._input_record_path)
        legacy = record.legacy
        record.legacy = False
        if not self._clobber:
            adopted: list[Path] = []
            # A legacy directory is adopted for every scheduled step, not just those
            # running now: an `--only-inputs` run must not leave the other legacy
            # files unrecorded for the next full run to delete.
            for pos in range(len(step_kwargs_list)) if legacy else sorted(running):
                fingerprint = fingerprints[pos]
                step, kwargs = step_kwargs_list[pos]
                for planned in self._planned_netcdf_outputs([(step, kwargs)]):
                    for path in self._inputs_on_disk(planned):
                        if legacy or path.resolve() in protected:
                            record.record([path], step.name, fingerprint)
                            if legacy:
                                adopted.append(path)
                            continue
                        reason = record.untrusted_reason(path, fingerprint)
                        if reason is None:
                            continue
                        log.warning(
                            "Deleting %s and regenerating it: %s.", path.name, reason
                        )
                        try:
                            path.unlink()
                        except FileNotFoundError:
                            pass
                        record.forget(path)
            if adopted:
                log.warning(
                    "Reusing %d input file(s) that predate C-Star's record of "
                    "complete inputs, unverified: %s. Run with --clobber to "
                    "regenerate them if an earlier attempt may have stopped while "
                    "writing one, or the blueprint changed since.",
                    len(adopted),
                    ", ".join(p.name for p in adopted),
                )
        record.save(self._input_record_path)
        return record

    def _record_step_outputs(
        self, step: InputStep, kwargs: dict[str, Any], fingerprint: str
    ) -> None:
        """Record the files on disk for a finished step, reused or new, and save."""
        for planned in self._planned_netcdf_outputs([(step, kwargs)]):
            self._input_record.record(
                self._inputs_on_disk(planned), step.name, fingerprint
            )
        self._input_record.save(self._input_record_path)

    def _preflight_cdr_releases(
        self,
        step_kwargs_list: list[tuple[InputStep, dict[str, Any]]],
        only: set[str] | None,
    ) -> None:
        """Check the CDR releases against the grid before any input is generated
        (:func:`~cstar.applications.forge.util.check_cdr_release_positions`).

        The CDR step runs last, after what can be an hour of other inputs on a
        production domain. ``cdr_frc.relocate_to_wet_pts`` is read from the
        run-time settings, as ROMS reads it from the namelist.
        """
        if only is not None and "cdr_forcing" not in only:
            return
        relocate = bool(
            (self._settings_run_time.get("cdr_frc") or {}).get(
                "relocate_to_wet_pts", False
            )
        )
        for step, kwargs in step_kwargs_list:
            releases = (kwargs.get("cdr_kwargs") or {}).get("releases")
            if step.name == "cdr_forcing" and isinstance(releases, (list, tuple)):
                check_cdr_release_positions(
                    self.grid, releases, relocate_to_wet_pts=relocate
                )

    def _preflight_esper_sources(
        self,
        step_kwargs_list: list[tuple[InputStep, dict[str, Any]]],
    ) -> None:
        """Raise before any generation step if an ESPER bgc source is configured
        but PyESPER (CWorthy's fork) is not importable.

        roms-tools performs the same check when the ESPER companion is built, but
        by then the grid, surface forcing and the physics regrid may already have
        been generated -- on a production domain, an hour of work before a message
        that amounts to "install PyESPER". Nothing about PyESPER is imported by
        Forge itself: this only asks roms-tools' own validator (which also checks
        the ESPER ``method``/``equation`` keys), so environments without PyESPER
        keep every other BGC source available and this is a no-op for them.

        The block is validated in the form roms-tools will actually receive -- after
        ``_resolve_source_block`` -- not as it sits in ``input_list``: the blueprint's
        ``salinity_conditioning: True`` only becomes roms-tools' mapping with the
        staged WOA23 file's path there, and validating the raw switch would fail.
        """
        for step, kwargs in step_kwargs_list:
            for bs in kwargs.get("bgc_sources") or []:
                src = bs.get("source") if isinstance(bs, dict) else None
                if not (isinstance(src, dict) and src.get("name") == "ESPER"):
                    continue
                from roms_tools.setup.esper import validate_esper_source

                try:
                    validate_esper_source(self._resolve_source_block(src))
                except ImportError as exc:
                    raise RuntimeError(
                        f"{step.name}: could not set up the ESPER BGC source (PyESPER "
                        "missing, or too old for what the source asks). No inputs "
                        f"were generated.\n\n{exc}"
                    ) from exc

    @staticmethod
    def _bgc_output_suffix(
        source_name: str | None,
        use_vars: list[str] | None = None,
        shorten: bool = True,
    ) -> str:
        """Sanitize a BGC source name (+ optional ``use_vars``) into an output-
        filename suffix.

        Disambiguates multiple ``type='bgc'`` items sharing a forcing category
        (e.g. two boundary bgc items would otherwise collide on
        ``boundary-bgc.nc``) -- lowercased, with any run of non-``[a-z0-9]``
        characters collapsed to a single underscore (e.g. ``"MBL_co2"`` ->
        ``"mbl_co2"``). ``use_vars`` additionally disambiguates the documented
        pattern of splitting ONE source across multiple items (same
        ``source.name``, different ``use_vars``) -- without it, two such items
        would collide on this suffix alone; a short discriminator built from the
        (sorted, so order-independent) variable names is appended. When the
        joined names exceed ``_MAX_BGC_VARS_TAG_LENGTH`` characters the
        discriminator becomes ``"{n}vars_{first 8 hex of the sha256 of the
        sorted, deduplicated names}"`` (e.g. ``"unified-25vars_1a2b3c4d"``): a
        different variable list still gets a different name, and the same list
        always the same one. This still doesn't guarantee uniqueness for two
        items with identical name AND use_vars (a genuinely redundant config).
        ``shorten=False`` always joins the names, i.e. the name used before the
        digest existed (see ``forcing_detail_in_dir``).
        """
        sanitized = re.sub(r"[^a-z0-9]+", "_", str(source_name or "").lower()).strip(
            "_"
        )
        sanitized = sanitized or "bgc"
        if use_vars:
            # Sort the raw names, then normalize: the order domains already on disk
            # were named in ("DOC" sorts before "diatC", "doc" after "diatc").
            names = [re.sub(r"[^a-z0-9]+", "", v.lower()) for v in sorted(use_vars)]
            vars_tag = "_".join(names)
            if shorten and len(vars_tag) > _MAX_BGC_VARS_TAG_LENGTH:
                unique = sorted(set(names))
                digest = hashlib.sha256("_".join(unique).encode()).hexdigest()[:8]
                vars_tag = f"{len(unique)}vars_{digest}"
            sanitized = f"{sanitized}-{vars_tag}"
        return sanitized

    @staticmethod
    def _forcing_detail_suffix(
        forcing_type: str | None,
        source_name: str | None,
        use_vars: list[str] | None = None,
        shorten: bool = True,
        blend_fallback_name: str | None = None,
    ) -> str:
        """The part of a surface/boundary forcing item's output filename after
        ``"{category}-"``: the plain ``forcing_type`` for physics/restoring, or
        ``"bgc-{source suffix}"`` for bgc items and ``"restoring-glorys"`` for
        GLORYS restoring (WOA/UNIFIED restoring keep the plain type) -- the single
        mechanism used by both ``_generate_surface_forcing``/``_generate_boundary_forcing`` and
        ``_planned_netcdf_outputs`` so planned and actual output names always
        agree. Replaces the old ad hoc ``surface-bgc-co2`` special case (which
        left every other bgc source, and boundary bgc entirely, undisambiguated).
        A blended item (``blend_fallback_name`` set) is named
        ``"{type}-{primary}-{fallback}"``; unblended names are unchanged.
        """
        if forcing_type is None:
            return ""
        if blend_fallback_name:
            primary = RomsInputGenerator._bgc_output_suffix(source_name)
            fallback = RomsInputGenerator._bgc_output_suffix(blend_fallback_name)
            return f"{forcing_type}-{primary}-{fallback}"
        if forcing_type == "bgc":
            suffix = RomsInputGenerator._bgc_output_suffix(
                source_name, use_vars, shorten=shorten
            )
            return f"bgc-{suffix}"
        if forcing_type == "restoring" and (source_name or "").upper() == "GLORYS":
            return f"restoring-{RomsInputGenerator._bgc_output_suffix(source_name)}"
        return forcing_type

    @staticmethod
    def forcing_detail_in_dir(
        input_data_dir: Path,
        domain_name: str,
        category: str,
        forcing_type: str | None,
        source_name: str | None,
        use_vars: list[str] | None = None,
        blend_fallback_name: str | None = None,
    ) -> str:
        """``_forcing_detail_suffix``, but keeping a pre-existing legacy file name.

        The one place that decides between a bgc item's short name and its legacy
        (unshortened, fully joined ``use_vars``) name; every planner (this class's
        and ``ForgeExecutor._planned_netcdf_outputs``) and generation step goes
        through it so they cannot disagree. A domain generated before
        long ``use_vars`` tags were shortened holds its file under the legacy name;
        renaming it would make a re-run see neither the file nor, for boundaries, a
        complete set, so that name is honoured when it is on disk and the short one
        is not. New domains and clobber runs (an empty directory) get the short
        name.
        """
        detail = RomsInputGenerator._forcing_detail_suffix(
            forcing_type, source_name, use_vars, blend_fallback_name=blend_fallback_name
        )
        legacy = RomsInputGenerator._forcing_detail_suffix(
            forcing_type,
            source_name,
            use_vars,
            shorten=False,
            blend_fallback_name=blend_fallback_name,
        )
        if legacy == detail:
            return detail

        def on_disk(name: str) -> bool:
            basename = netcdf_basename(domain_name, f"{category}-{name}")
            return _output_on_disk(Path(input_data_dir) / basename)

        if on_disk(legacy) and not on_disk(detail):
            log.debug(
                "%s: keeping the existing %s-%s file name; a run with clobber "
                "regenerates it as %s-%s",
                domain_name,
                category,
                legacy,
                category,
                detail,
            )
            return legacy
        return detail

    @staticmethod
    def item_source_name(kwargs: Any) -> str | None:
        """Best-effort ``source.name`` lookup from a raw (unresolved) input_list
        item's kwargs dict (or model entry), for planning purposes -- ``source``
        may be a plain dict (the normal case) or, in some direct-call/test
        contexts, a ``SourceSpec``-like object exposing ``.name``.
        """
        if kwargs is None:
            return None
        src = (
            kwargs.get("source")
            if isinstance(kwargs, dict)
            else getattr(kwargs, "source", None)
        )
        if isinstance(src, dict):
            return src.get("name")
        return getattr(src, "name", None)

    @staticmethod
    def item_blend_fallback_name(kwargs: Any) -> str | None:
        """The blend fallback's ``source.name`` for a surface item, or None when it
        is unblended; accepts a raw kwargs dict or a ``SurfaceForcingItem``-like
        model, like ``item_source_name``.
        """
        blend: Any = (
            kwargs.get("blend")
            if isinstance(kwargs, dict)
            else getattr(kwargs, "blend", None)
        )
        if blend is None:
            return None
        fallback: Any = (
            blend.get("fallback") if isinstance(blend, dict) else blend.fallback
        )
        src = fallback.get("source") if isinstance(fallback, dict) else fallback.source
        return src.get("name") if isinstance(src, dict) else getattr(src, "name", None)

    @staticmethod
    def item_use_vars(kwargs: dict[str, Any] | None) -> list[str] | None:
        """Best-effort ``use_vars`` lookup from a raw (unresolved) input_list
        item's kwargs dict, mirroring ``item_source_name``.
        """
        if not isinstance(kwargs, dict):
            return None
        uv = kwargs.get("use_vars")
        return list(uv) if uv else None

    def _planned_netcdf_outputs(
        self, step_kwargs_list: list[tuple[InputStep, dict[str, Any]]]
    ) -> list[Path]:
        """Return the planned NetCDF outputs for this generation run."""
        planned: list[Path] = []
        for step, kwargs in step_kwargs_list:
            if step.name == "grid":
                planned.append(self._forcing_filename("grid"))
                for name in self.grid_children:
                    planned.append(
                        self._forcing_filename(f"{CHILD_GRID_NETCDF_STEM_PREFIX}{name}")
                    )
                    planned.append(
                        self._forcing_filename(f"{NESTING_NETCDF_STEM_PREFIX}{name}")
                    )
                continue

            if step.name == "initial_conditions":
                planned.append(self._forcing_filename("initial_conditions"))
                continue

            if step.name == "forcing.boundary" and (
                self.grid_parent is not None
                or not any(self.boundaries.model_dump().values())
            ):
                # Keep planned outputs consistent with generate_all(), which skips this step
                # for child/nested domains (boundaries come from the parent's extraction)
                # and when all open boundaries are disabled.
                continue

            if step.name == "forcing.surface":
                forcing_type = kwargs.get("type") if isinstance(kwargs, dict) else None
                detail = self.forcing_detail_in_dir(
                    self.input_data_dir,
                    self.domain_name,
                    "surface",
                    forcing_type,
                    self.item_source_name(kwargs),
                    self.item_use_vars(kwargs),
                    blend_fallback_name=self.item_blend_fallback_name(kwargs),
                )
                suffix = f"surface-{detail}" if detail else "surface"
                planned.append(self._forcing_filename(suffix))
                continue

            if step.name == "forcing.boundary":
                # One BoundaryForcing section -> physics file + one file per
                # bgc_sources entry (never merged, unlike IC -- see
                # _generate_boundary_forcing).
                planned.append(self._forcing_filename("boundary-physics"))
                bgc_sources = (
                    kwargs.get("bgc_sources") if isinstance(kwargs, dict) else None
                )
                for bs in bgc_sources or []:
                    detail = self.forcing_detail_in_dir(
                        self.input_data_dir,
                        self.domain_name,
                        "boundary",
                        "bgc",
                        self.item_source_name(bs),
                        self.item_use_vars(bs),
                    )
                    planned.append(self._forcing_filename(f"boundary-{detail}"))
                continue

            if step.name == "forcing.carbonate_sensitivity":
                # Staged under their own basenames, not a generated name.
                planned.extend(
                    carbonate_sensitivity_destinations(
                        self.input_data_dir, kwargs["files"]
                    )
                )
                continue

            if step.name.startswith("forcing."):
                planned.append(self._forcing_filename(step.name.split(".", 1)[1]))
                continue

            if step.name == "cdr_forcing":
                planned.append(self._forcing_filename(CDR_FORCING_NETCDF_STEM))

        # Preserve order while deduplicating
        deduped: list[Path] = []
        for p in planned:
            if p not in deduped:
                deduped.append(p)
        return deduped

    def _matches_planned_output(self, planned: Path, candidate: Path) -> bool:
        """
        True if ``candidate`` is valid disk evidence that ``planned`` exists.

        Accepts an exact match, or a roms_tools-style multi-file suffix sharing
        ``planned``'s stem: grouped time chunks (``_YYYYMM``/``_YYYY``), climatology
        (``_clim``), or ``partition_netcdf`` tiles (``.N``) -- see
        ``_PLANNED_OUTPUT_TAIL_RE``.

        Excludes two things that would otherwise cause a false "already present":
        - Leftover ``_nc4``-mangled files (see ``_pio_mangle``): the pre-nccopy
          intermediate from a prior run that didn't finish converting, not a valid
          finished output. This exclusion only applies when ``planned`` itself is
          *not* ``_nc4``-mangled -- ``_discover_saved_paths`` calls this with an
          already-mangled ``planned`` (it's hunting for the just-written ``_nc4``
          intermediate(s) to hand to ``_pio_finalize``), and every legitimate
          match necessarily shares that ``_nc4`` substring too (it's part of
          ``planned``'s own stem). Excluding it unconditionally meant
          ``_generate_boundary_forcing`` could never find PIO-mangled, roms-tools-
          grouped (e.g. monthly) boundary-bgc outputs -- glob always came back
          empty, silently falling back to the (never-written) unsuffixed mangled
          path, which then made ``_pio_finalize``'s ``nccopy`` fail with "No such
          file or directory".
        - Any *other* planned output's file (e.g. a child grid's NetCDF must not
          count as evidence the parent grid's NetCDF exists, even though both share
          the ``{domain}_grid`` prefix) -- checked via ``_planned_output_paths``.
        """
        if candidate.suffix != ".nc":
            return False
        if "_nc4" in candidate.name and "_nc4" not in planned.name:
            return False
        resolved = candidate.resolve()
        if resolved != planned.resolve() and resolved in self._planned_output_paths:
            return False
        return _has_planned_output_tail(planned, candidate)

    def _planned_netcdf_already_present(self, path: Path) -> bool:
        """
        True if this planned output is already on disk: exact path, or a
        roms_tools-style multi-file suffix sharing the same stem (see
        ``_matches_planned_output``).
        """
        if path.exists():
            return True
        return any(
            self._matches_planned_output(path, candidate)
            for candidate in path.parent.glob(f"{path.stem}*.nc")
        )

    def _should_reuse_existing_output(self, path: Path) -> bool:
        """Return True when this planned output already exists and clobber=False."""
        if self._clobber:
            return False
        return path.resolve() in self._existing_planned_outputs

    def _glob_matching_outputs(self, path: Path) -> list[str]:
        """
        Glob-discover NetCDF file(s) on disk matching ``path``: an exact match, or
        a roms_tools multi-file suffix sharing its stem (see
        ``_matches_planned_output``). No clobber guard -- callers decide when
        that applies (see ``_existing_output_paths`` vs ``_discover_saved_paths``).
        """
        matches: list[Path] = []
        if path.exists():
            matches.append(path)
        else:
            matches.extend(
                sorted(
                    candidate
                    for candidate in path.parent.glob(f"{path.stem}*.nc")
                    if self._matches_planned_output(path, candidate)
                )
            )

        # De-duplicate while preserving order.
        unique: list[str] = []
        for match in matches:
            match_str = str(match)
            if match_str not in unique:
                unique.append(match_str)
        return unique

    def _existing_output_paths(self, path: Path) -> list[str]:
        """
        Return existing NetCDF paths that correspond to a planned output path.

        Some roms_tools writers produce suffixed outputs that share the same stem.
        For example, planning may include ``foo_surface-physics.nc`` while existing
        files are ``foo_surface-physics_202001.nc`` etc. See
        ``_matches_planned_output`` for exactly which suffixes count and which are
        excluded.
        """
        if self._clobber:
            return []
        return self._glob_matching_outputs(path)

    def _discover_saved_paths(self, mangled_path: Path) -> list[str]:
        """
        Glob-discover what roms-tools actually wrote for ``mangled_path``'s stem,
        immediately after the per-bgc-source ``.save()`` calls in
        ``_generate_boundary_forcing``.

        ``BoundaryForcingSource.save()`` now returns the ``list[Path]`` it
        actually wrote, but ``_generate_boundary_forcing`` discovers it via this
        glob instead of trusting that return value directly -- unlike the
        physics write, a grouped/climatology bgc split's returned names are not
        assumed equivalent to what this glob finds, so this stays the single
        source of truth for bgc outputs (no clobber short-circuit; we just wrote
        these files ourselves this run). Covers the same grouped multi-file
        outputs (e.g. monthly chunks) that ``_existing_output_paths`` handles
        for reuse.
        """
        found = self._glob_matching_outputs(mangled_path)
        return found or [str(mangled_path)]

    def _interp_frc_surface_reuse(
        self, input_args: dict[str, Any], nc_path: Path
    ) -> int:
        """
        Infer blk/bgc ``interp_frc`` when reusing NetCDF without a ``SurfaceForcing`` instance.

        Uses ``coarse_grid_mode`` when unambiguous; for ``auto``, peeks at the existing file.
        """
        mode = input_args.get("coarse_grid_mode", "auto")
        if mode == "never":
            return 0
        if mode == "always":
            return 1
        try:
            with xr.open_dataset(nc_path, decode_times=False) as ds:
                sizes = getattr(ds, "sizes", ds.dims)
                for dim in ("xi_coarse", "eta_coarse"):
                    if dim in sizes:
                        return 1
        except Exception as e:
            log.debug(
                "_interp_frc_surface_reuse: could not peek dims of %s (%s); "
                "defaulting interp_frc to 0.",
                nc_path,
                e,
            )
        return 0

    def _yaml_filename(self, input_name: str) -> Path:
        """Construct the YAML filename for a given input key."""
        self.ucla_roms_blueprint_dir.mkdir(parents=True, exist_ok=True)
        return self.ucla_roms_blueprint_dir / f"_{input_name}.yaml"

    def _resolve_source_block(
        self,
        block: object,
        time_window: tuple[datetime, datetime] | None = None,
    ) -> dict[str, Any]:
        """
        Normalize a "source"/"bgc_source" block and inject a 'path'
        based on SourceDatasets.

        ``block`` is typed ``object``, not ``str | dict[str, Any]``, because a
        caller may hand this an unresolved ``dict.get(...)`` result (e.g. a
        missing/``None`` ``bgc_sources[i]["source"]``) -- anything else is a
        configuration error the ``isinstance`` checks below turn into a clear
        ``TypeError``/``ValueError`` rather than a silent pass-through.

        When ``time_window`` is given and the resolved path is a per-day file list,
        it is trimmed to the files covering that window (see
        ``filter_paths_by_time_window``) — e.g. initial conditions only need
        ``ini_time``'s day, not the whole run's daily files. A trimmed list skips
        the subchunk branch: the subchunk reference is memoized per dataset key
        and shared with full-window consumers (boundary forcing), so it must only
        ever be built from the full list.
        """
        name: str | None
        if isinstance(block, str):
            name = block
            out: dict[str, Any] = {"name": name}
        elif isinstance(block, dict):
            out = dict(block)
            name = out.get("name")
            if not name:
                raise ValueError(f"Source block {block!r} is missing a 'name' field.")
        else:
            raise TypeError(f"Unsupported source block type: {type(block)}")

        # A blank/None path means "derive it" — SourceSpec.model_dump() always emits
        # path=None, so drop the empty key here to let the streamable/setdefault logic
        # below either inject the derived path or omit it (streamable) correctly.
        if out.get("path") in (None, ""):
            out.pop("path", None)

        # ESPER's salinity conditioning: the blueprint carries only the switch
        # (SourceSpec.esper_salinity_conditioning -> engine `_src`'s
        # ``salinity_conditioning: True``); roms-tools/PyESPER want the staged WOA23
        # annual salinity file, which the resolver noted into ``datasets`` as
        # WOA_SALINITY for exactly this lookup. Done before the explicit-path return
        # below: an ESPER source's own ``path`` is its PyESPER checkout, unrelated.
        if name.upper() == "ESPER" and out.get("salinity_conditioning"):
            # A mapping here is already roms-tools' form. No ForgeBlueprint produces
            # one (the engine emits the bare switch); this only matters for a
            # hand-built forcing override.
            if not isinstance(out["salinity_conditioning"], dict):
                try:
                    woa_file = self.source_data.path_for_source("WOA_SALINITY")
                except KeyError as exc:
                    # ForgeBlueprint._sources_have_their_datasets catches
                    # this at load time; this is the last line for a bare override.
                    raise ValueError(
                        "The ESPER source asks for salinity conditioning, but the "
                        "WOA_SALINITY dataset was not staged. Add 'WOA_SALINITY' to "
                        "the blueprint's `datasets`."
                    ) from exc
                out["salinity_conditioning"] = {"woa_salinity_path": str(woa_file)}

        # An explicit path (SourceSpec.path, or a dict's own "path" key -- e.g. river
        # bgc_source) always wins verbatim over the registry-staged path, mirroring
        # topography_path semantics: bypass path_for_source entirely rather than
        # merely leaving it unable to override (setdefault below). The resolver
        # skips noting an explicit-path item into resolved_datasets/datasets (see
        # SourceSpec.dataset_names), so it was never staged and
        # path_for_source would raise "dataset was not prepared" for it.
        if "path" in out:
            return out

        glorys_layout = out.get("glorys_layout") if name.upper() == "GLORYS" else None

        # Streamable sources are not staged locally -- nothing to inject.
        # streamable_for_source prefers the pinned ForgeBlueprint resolved_datasets
        # snapshot over a live source_registry check (see SourceDatasets.streamable_for_source).
        if self.source_data.streamable_for_source(name, glorys_layout=glorys_layout):
            return _rename_for_roms_tools(out, name)

        # A derived/computed pseudo-source (ESPER/constants) is never staged by Forge
        # at all -- there is no self.paths entry for it, so path_for_source would raise
        # a KeyError. Its own explicit path (ESPER's optional PyESPER checkout; absent
        # for constants, and for ESPER when PyESPER is installed in the environment)
        # must be used as-is, same as a streamable source's path above.
        if self.source_data.derived_for_source(name):
            return _rename_for_roms_tools(out, name)

        path = self.source_data.path_for_source(name, glorys_layout=glorys_layout)
        # Hand roms-tools the name IT registers the source under, which for a few
        # sources differs from Forge's logical name (see ROMS_TOOLS_SOURCE_NAME).
        # Done after every path/streamable lookup above, all of which key off the
        # Forge name.
        out = _rename_for_roms_tools(out, name)
        if path is not None:
            if time_window is not None and isinstance(path, list) and len(path) >= 2:
                trimmed = filter_paths_by_time_window(path, *time_window)
                if len(trimmed) < len(path):
                    log.info(
                        "Trimmed %s source from %d to %d file(s) for time window "
                        "[%s, %s]",
                        name,
                        len(path),
                        len(trimmed),
                        time_window[0],
                        time_window[1],
                    )
                path = trimmed
            elif (
                self.subchunk
                and name.upper() == "GLORYS"
                and isinstance(path, list)
                and len(path) >= 2
            ):
                path = self._subchunked_glorys_path(name, glorys_layout, path)
            out.setdefault("path", path)
        return out

    def _subchunked_glorys_path(
        self,
        name: str,
        glorys_layout: str | None,
        path: list[Path],
    ) -> Path | list[Path]:
        """Build (or reuse) a subchunked kerchunk reference for a multi-file GLORYS
        path, in place of the raw per-day files. roms-tools reads the reference path
        via its normal loader (kerchunk's xarray backend auto-detects it); no
        patching involved -- see ``glorys_subchunk.py``.

        Files subchunking can't index (``SubchunkUnsupportedError``: compressed,
        chunked another way, not NetCDF4, or with mismatched time encodings) come
        back as ``path`` unchanged, with one warning: the same read as
        ``--no-subchunk``.

        Memoized per dataset key so initial_conditions + forcing.boundary (+ the BGC
        physics-boundary companion) share one reference instead of each rebuilding it.
        """
        from cstar.applications.forge.glorys_subchunk import (
            SubchunkUnsupportedError,
            build_ref_for_files,
        )

        key = self.source_data.dataset_key_for_source(name, glorys_layout=glorys_layout)
        if key in self._subchunk_skipped:
            return path
        ref = self._subchunk_refs.get(key)
        if ref is None:
            out_dir, start, end = self._require_glorys_subchunk_inputs()
            try:
                ref = build_ref_for_files(
                    path,
                    out_dir=out_dir,
                    key=key,
                    start=start,
                    end=end,
                )
            except SubchunkUnsupportedError as exc:
                log.warning(
                    "Not subchunking %s (%s); reading the files directly, as "
                    "--no-subchunk does.",
                    key,
                    exc,
                )
                self._subchunk_skipped.add(key)
                return path
            self._subchunk_refs[key] = ref
        return ref

    def _require_glorys_subchunk_inputs(self) -> tuple[Path, datetime, datetime]:
        """``self.source_data``'s cache dir and time window, narrowed to non-``None``.

        ``SourceDatasets.cache_root`` owns the cache-dir check; the time window is set
        alongside it before any GLORYS day is staged, so a subchunked reference --
        only ever built from already-staged per-day files -- can assume both here.
        """
        sd = self.source_data
        if sd.start_time is None or sd.end_time is None:
            raise ValueError(
                "SourceDatasets.start_time/end_time must be set before building a "
                "subchunked GLORYS reference."
            )
        return sd.cache_root, sd.start_time, sd.end_time

    def _build_input_args(
        self,
        key: str,
        extra: dict[str, Any] | None = None,
        base_kwargs: dict[str, Any] | None = None,
        time_window: tuple[datetime, datetime] | None = None,
    ) -> dict[str, Any]:
        """
        Merge per-input defaults with runtime arguments.

        Uses base_kwargs (always provided from input_list).
        Resolves "source", "bgc_source", and "surface_forcing_source" through
        SourceDatasets.
        Merges with extra, where extra overrides defaults.
        """
        # base_kwargs always comes from input_list entries.
        cfg = dict(base_kwargs) if base_kwargs is not None else {}

        # Resolve source blocks (convert SourceSpec Pydantic models to dicts with paths).
        # Skip None values — optional bgc_source etc. are absent when not configured.
        for field_name in ("source", "bgc_source", "surface_forcing_source"):
            if field_name in cfg and cfg[field_name] is not None:
                # If it's a Pydantic model (SourceSpec), convert to dict first
                if hasattr(cfg[field_name], "model_dump"):
                    cfg[field_name] = cfg[field_name].model_dump()
                cfg[field_name] = self._resolve_source_block(
                    cfg[field_name], time_window=time_window
                )

        # If subchunking swapped a source/bgc_source path for a kerchunk reference,
        # pass chunks={} so xarray/dask honors the reference's native (subchunked)
        # layout instead of whatever the roms-tools default would pick. An explicit
        # chunks= from options/extra wins (checked after merging below).
        subchunked = any(
            self._block_is_subchunked(cfg.get(field_name))
            for field_name in ("source", "bgc_source", "surface_forcing_source")
        )

        # Unpack any `options` passthrough dict from the item config before merging.
        # These are forwarded verbatim to the rt constructor and win over typed defaults
        # but lose to `extra` (which contains hardcoded run-time injections like dates).
        item_options = cfg.pop("options", None) or {}

        # extra overrides defaults; item_options sit between cfg and extra
        merged = {**cfg, **item_options}
        if extra:
            merged = {**merged, **extra}
        if subchunked and "chunks" not in merged:
            merged["chunks"] = {}
        return merged

    def _block_is_subchunked(self, block: Any) -> bool:
        """True if a resolved source/bgc_source block's path is a built subchunk
        reference (see ``_subchunked_glorys_path``).

        A subchunk reference is always a single ``Path``; a multi-file (list) path
        is definitionally not one. The isinstance guard is required -- this runs on
        every ``_build_input_args`` call, including ones with a list-valued path
        (multi-file sources with subchunking off, or the time_window-trimmed IC
        path), where ``Path(path)`` / set-membership on a list would raise
        ``TypeError``.
        """
        if not isinstance(block, dict):
            return False
        path = block.get("path")
        if not isinstance(path, (str, Path)):
            return False
        return Path(path) in {Path(p) for p in self._subchunk_refs.values()}

    def _resolve_bgc_sources_list(
        self,
        bgc_sources: list[dict[str, Any]] | None,
        time_window: tuple[datetime, datetime] | None = None,
    ) -> list[dict[str, Any]]:
        """Resolve each ``bgc_sources[i]["source"]`` block through ``SourceDatasets``
        (see ``_resolve_source_block``), passing ``use_vars``/
        ``bgc_interpolation_method`` through unchanged -- the per-item shape
        ``rt.InitialConditions``/``rt.BoundaryForcing``'s own ``bgc_sources=``
        kwarg expects (mirrors ``_build_input_args``'s single-``source``
        resolution, but for a list of items instead of one).

        Only the keys roms-tools understands are copied, so a Forge-only
        blueprint field is excluded from the returned items by construction --
        notably ``BgcSourceItem.serialize_dask``, which is a *write*-time
        concern, not a source parameter. Read those with
        ``_bgc_serialize_flags`` against the same ``bgc_sources`` list.
        """
        resolved = []
        for bs in bgc_sources or []:
            item: dict[str, Any] = {
                "source": self._resolve_source_block(
                    bs.get("source"), time_window=time_window
                )
            }
            if bs.get("use_vars"):
                item["use_vars"] = bs["use_vars"]
            if bs.get("bgc_interpolation_method"):
                item["bgc_interpolation_method"] = bs["bgc_interpolation_method"]
            resolved.append(item)
        return resolved

    def _bgc_serialize_flags(
        self, bgc_sources: list[dict[str, Any]] | None
    ) -> list[bool]:
        """Per-source ``serialize_dask`` for the bgc writes, positionally aligned
        with ``bgc_sources`` (and hence with ``_resolve_bgc_sources_list``'s
        items and each object in ``rt.BoundaryForcing.bgc``).

        Resolution per source: that source's own ``serialize_dask`` when set,
        otherwise ``self.serialize_dask_write`` (the ``--serialize-dask-write``
        CLI flag, which stays a global override for back-compatibility),
        otherwise ``False`` -- the ordinary concurrent write.
        """
        fallback = bool(self.serialize_dask_write)
        flags = []
        for bs in bgc_sources or []:
            per_source = bs.get("serialize_dask")
            flags.append(fallback if per_source is None else bool(per_source))
        return flags

    # These are registered with @register_input decorator
    def _mrd_extra(self) -> dict[str, Any]:
        """Extra kwargs containing model_reference_date when one is configured."""
        if self.model_reference_date is not None:
            return {"model_reference_date": self.model_reference_date}
        return {}

    def _time_reference(self) -> datetime:
        """The reference date the written input times count from.

        Forge passes ``model_reference_date`` to roms-tools whenever it is set (a forge
        blueprint always sets it); otherwise roms-tools uses 2000-01-01, the same
        fallback ``ForgeExecutor`` writes into the namelist.
        """
        if self.model_reference_date is not None:
            return self.model_reference_date
        return datetime(2000, 1, 1)

    @register_input(name="grid", order=10, label="Writing ROMS grid")
    def _generate_grid(self, key: str = "grid", **kwargs):
        """Generate grid input file."""
        out_path = self._forcing_filename(input_name="grid")
        yaml_path = self._yaml_filename(key)

        try:
            self.grid.to_yaml(yaml_path)
        except Exception as e:
            warnings.warn(
                f"Failed to save grid YAML to {yaml_path}: {e}",
                UserWarning,
                stacklevel=2,
            )

        if self._should_reuse_existing_output(out_path):
            print(f"   ↪ Reusing existing file: {out_path}")
        else:
            with mem_log("grid.save", enabled=self.verbose):
                grid_saved = self.grid.save(self._pio_mangle(out_path))
                self._pio_finalize(grid_saved)

        for name, grid_child in self.grid_children.items():
            out_path_child = self._forcing_filename(
                input_name=f"{CHILD_GRID_NETCDF_STEM_PREFIX}{name}"
            )
            yaml_path_child = self._yaml_filename(f"{key}_child-{name}")

            try:
                grid_child.to_yaml(yaml_path_child)
            except Exception as e:
                warnings.warn(
                    f"Failed to save child grid YAML to {yaml_path_child}: {e}",
                    UserWarning,
                    stacklevel=2,
                )

            if self._should_reuse_existing_output(out_path_child):
                print(f"   ↪ Reusing existing file: {out_path_child}")
            else:
                with mem_log(f"grid_child-{name}.save", enabled=self.verbose):
                    grid_child_saved = grid_child.save(self._pio_mangle(out_path_child))
                    self._pio_finalize(grid_child_saved)

            out_path_nesting = self._forcing_filename(
                input_name=f"{NESTING_NETCDF_STEM_PREFIX}{name}"
            )
            if self._should_reuse_existing_output(out_path_nesting):
                print(f"   ↪ Reusing existing file: {out_path_nesting}")
            else:
                out_path_nesting_mangled = self._pio_mangle(out_path_nesting)
                with mem_log(f"make_nesting_info-{name}", enabled=self.verbose):
                    rt.make_nesting_info(
                        self.grid,
                        grid_child,
                        str(out_path_nesting_mangled),
                        prefix=name,
                        period=self.nest_period,
                        # include_bgc follows the parent's BGC (roms-tools defaults it off)
                        include_bgc=self.has_bgc,
                        include_pressure_fluxes=self.children[
                            name
                        ].include_pressure_fluxes,
                        verbose=self.verbose,
                    )
                    self._pio_finalize(out_path_nesting_mangled)
            self.ucla_roms_blueprint_elements.nesting_info[name] = cstar_models.Dataset(
                data=[Resource(location=str(out_path_nesting), partitioned=False)]
            )

        # Append Resource directly to ucla_roms_blueprint_elements.grid
        resource = Resource(location=str(out_path), partitioned=False)
        _require_element(self.ucla_roms_blueprint_elements.grid, "grid").data.append(
            resource
        )

        self._settings_run_time.setdefault("grid", {})["grid_file"] = out_path

        if "cppdefs" not in self._settings_compile_time:
            self._settings_compile_time["cppdefs"] = {}
        self._settings_compile_time["cppdefs"]["obc_west"] = self.boundaries.west
        self._settings_compile_time["cppdefs"]["obc_east"] = self.boundaries.east
        self._settings_compile_time["cppdefs"]["obc_north"] = self.boundaries.north
        self._settings_compile_time["cppdefs"]["obc_south"] = self.boundaries.south

        if "param" not in self._settings_run_time:
            self._settings_run_time["param"] = {}
        self._settings_run_time["param"]["llm"] = self.grid.nx
        self._settings_run_time["param"]["mmm"] = self.grid.ny
        self._settings_run_time["param"]["n"] = self.grid.N
        # Under auto_tiling, ROMS computes the actual decomposition at runtime;
        # leave the resolver's placeholder np_xi/np_eta (1/1) rather than
        # overwriting with None (forge) or a stale explicit layout (C-Star's
        # PartitioningParameterSet allows auto_tiling alongside n_procs_x/y).
        if not self.partitioning.auto_tiling:
            if self.partitioning.n_procs_x is not None:
                self._settings_run_time["param"]["np_xi"] = self.partitioning.n_procs_x
            if self.partitioning.n_procs_y is not None:
                self._settings_run_time["param"]["np_eta"] = self.partitioning.n_procs_y

        if self.grid_children:
            self._settings_run_time.setdefault("extract_data", {}).update(
                extract_data_settings(
                    self.domain_name,
                    {
                        name: {
                            "N": grid.N,
                            "theta_s": grid.theta_s,
                            "theta_b": grid.theta_b,
                            "hc": grid.hc,
                        }
                        for name, grid in self.grid_children.items()
                    },
                    self.nest_period,
                )
            )

        self._settings_run_time.setdefault("s_coord", {}).update(
            tcline=self.grid.hc,
            theta_b=self.grid.theta_b,
            theta_s=self.grid.theta_s,
        )

    @register_input(
        name="initial_conditions",
        order=20,
        label="Generating initial conditions",
        # ini_time, and a source window of start_date to start_date + 1 day
        run_dates=("start_date",),
    )
    def _generate_initial_conditions(self, key: str = "initial_conditions", **kwargs):
        """Generate initial conditions input file.

        ``kwargs["bgc_sources"]`` (see ``forge_blueprint.BgcSourceItem``) is zero
        or more BGC sources. ``rt.InitialConditions`` (the roms-tools wrapper)
        builds the physics object plus one bgc companion per source internally
        (via ``physics_forcing=``, reusing the physics object's temp/salt instead
        of redundantly regridding the full physics variable set for each bgc
        source), completes them via ``BGCMarbl().process_bgc_fields()``, and
        merges everything into the single IC dataset its ``.save()`` writes:
        ROMS's ``inifile`` namelist key is a single scalar path (confirmed at the
        Fortran level in ucla-roms' ``get_init_mod.F90``), so multiple separate IC
        NetCDFs cannot be referenced directly.
        """
        yaml_path = self._yaml_filename(key)
        output_path = self._forcing_filename(input_name="initial_conditions")
        extra = dict(
            ini_time=self.start_date,
            use_dask=self.use_dask,
            **self._mrd_extra(),
        )
        # roms-tools selects the closest time in [ini_time, ini_time + 24h], so
        # per-day source lists only need the day-of and next-day files.
        time_window = (self.start_date, self.start_date + timedelta(days=1))

        if self._should_reuse_existing_output(output_path):
            print(f"   ↪ Reusing existing file: {output_path}")
            paths = [str(output_path)]
        else:
            bgc_sources_raw = kwargs.pop("bgc_sources", None)
            bgc_sources_resolved = self._resolve_bgc_sources_list(
                bgc_sources_raw, time_window=time_window
            )
            # Initial conditions merge every bgc source into ONE dataset (ROMS's
            # `inifile` key is a single scalar path), so there is no per-source
            # write to serialize independently the way boundary forcing has: any
            # source asking for it serializes the whole IC write.
            # `_bgc_serialize_flags` already folds each source's own
            # `serialize_dask` against the `--serialize-dask-write` fallback, so
            # `any(...)` alone would miss the case of zero bgc sources with the
            # CLI flag set; `or bool(self.serialize_dask_write)` covers that.
            ic_serialize_dask = any(self._bgc_serialize_flags(bgc_sources_raw)) or bool(
                self.serialize_dask_write
            )
            input_args = self._build_input_args(
                key, extra=extra, base_kwargs=kwargs, time_window=time_window
            )
            if "chunks" not in input_args and any(
                self._block_is_subchunked(bs.get("source"))
                for bs in bgc_sources_resolved
            ):
                input_args["chunks"] = {}
            input_args["bgc_sources"] = bgc_sources_resolved
            input_args["bgc_model"] = rt.BGCMarbl if bgc_sources_resolved else None

            log.info("InitialConditions kwargs: %r", input_args)
            with mem_log("InitialConditions()", enabled=self.verbose):
                ic = rt.InitialConditions(grid=self.grid, **input_args)

            # See here: https://github.com/CWorthy-ocean/roms-tools/issues/553
            try:
                ic.to_yaml(yaml_path)
            except Exception as e:
                warnings.warn(
                    f"Failed to save initial conditions YAML to {yaml_path}: {e}",
                    UserWarning,
                    stacklevel=2,
                )

            with mem_log("InitialConditions.save", enabled=self.verbose):
                saved = ic.save(
                    self._pio_mangle(output_path),
                    serialize_dask=ic_serialize_dask,
                )
                if input_args.get("allow_flex_time"):
                    self._stamp_flex_initial_time(saved)
                paths = self._pio_finalize(saved)

        # ROMS takes its start time from this file, so it must start at start_date.
        check_initial_time(
            paths, start=self.start_date, reference=self._time_reference()
        )

        # Append Resources directly to ucla_roms_blueprint_elements.initial_conditions
        ic_dataset = _require_element(
            self.ucla_roms_blueprint_elements.initial_conditions, "initial_conditions"
        )
        if isinstance(paths, (list, tuple)):
            for path in paths:
                resource = Resource(location=path, partitioned=False)
                ic_dataset.data.append(resource)
        else:
            resource = Resource(location=paths, partitioned=False)
            ic_dataset.data.append(resource)

        self._settings_run_time.setdefault("initial", {})["initial_file"] = paths[0]

    def _stamp_flex_initial_time(self, saved: Path | str | list[Path | str]) -> None:
        """Stamp a flexible-start initial-conditions file at ``start_date``.

        With ``allow_flex_time``, roms-tools takes the first source record in
        ``[start_date, start_date + 24 h)`` and stamps the file with that record's
        time, which ROMS would take as its start time. The record is used as the state
        at ``start_date`` instead, so the model clock, the blueprint and every forcing
        file share the requested window. Runs on roms-tools' netCDF-4 output, before
        ``_pio_finalize`` converts it.
        """
        for path in as_paths(saved):
            record = restamp_initial_time(
                path, start=self.start_date, reference=self._time_reference()
            )
            if record is not None:
                hours = (record - self.start_date).total_seconds() / 3600
                warnings.warn(
                    "Flexible start time: the source has no initial-conditions record "
                    f"at {self.start_date}, so the first record after it, at {record} "
                    f"({hours:g} h later), is used as the state at {self.start_date}.",
                    UserWarning,
                    stacklevel=2,
                )

    def _generate_blended_surface_forcing(
        self,
        key: str,
        extra: dict[str, Any],
        item_kwargs: dict[str, Any],
        input_args: dict[str, Any],
        blend: dict[str, Any],
        output_path: Path,
        yaml_path: Path,
    ) -> tuple[Any, Any]:
        """Build the primary and fallback products, blend them and write the
        monthly files and the blend's YAML recipe. Returns ``(primary, paths)``.
        """
        fallback = blend["fallback"]
        fallback_kwargs = {
            name: item_kwargs[name]
            for name in BLEND_FALLBACK_INHERITED_FIELDS
            if name in item_kwargs
        }
        fallback_kwargs["source"] = fallback["source"]
        fallback_kwargs["correct_radiation"] = fallback["correct_radiation"]
        fallback_kwargs["options"] = fallback["options"]
        fallback_args = self._build_input_args(
            key, extra=extra, base_kwargs=fallback_kwargs
        )
        with mem_log("SurfaceForcing() [blend primary]", enabled=self.verbose):
            primary = rt.SurfaceForcing(grid=self.grid, **input_args)
        with mem_log("SurfaceForcing() [blend fallback]", enabled=self.verbose):
            fallback_frc = rt.SurfaceForcing(grid=self.grid, **fallback_args)
        with mem_log("blend_surface_forcing", enabled=self.verbose):
            blended = rt.blend_surface_forcing(
                primary,
                fallback_frc,
                grid=self.grid,
                blend_width_km=blend["width_km"],
                blend_profile=blend["profile"],
            )
        try:
            rt.blend_to_yaml(blended, yaml_path)
        except Exception as e:
            warnings.warn(
                f"Failed to save surface forcing YAML to {yaml_path}: {e}",
                UserWarning,
                stacklevel=2,
            )
        with mem_log("save_blended_surface_forcing", enabled=self.verbose):
            paths = self._pio_finalize(
                rt.save_blended_surface_forcing(blended, self._pio_mangle(output_path))
            )
        return primary, paths

    @staticmethod
    def _write_blend_yaml_from_file(nc_path: Path, yaml_path: Path) -> None:
        """Write a reused blended file's YAML sidecar from the recipe attribute in
        its header, without rebuilding either product.
        """
        try:
            with xr.open_dataset(nc_path, decode_times=False) as ds:
                rt.blend_to_yaml(ds, yaml_path)
        except Exception as e:
            warnings.warn(
                f"Blended surface forcing exists but its YAML sidecar could not be "
                f"written to {yaml_path}: {e}",
                UserWarning,
                stacklevel=2,
            )

    @staticmethod
    def _check_no_nan_outside_footprint(frc: Any, source_name: str | None) -> None:
        """Refuse a regional product that is NaN at some grid points (roms-tools
        marks it ``nan_outside_source_footprint``): ROMS cannot run on NaN forcing.
        Reads only the first time record of each time-dependent variable.
        """
        ds = frc.ds
        if ds.attrs.get("nan_outside_source_footprint") != "True":
            return
        masks = xr.Dataset(
            {
                name: da.isel({dim: 0}).isnull().reset_coords(drop=True)
                for name, da in ds.data_vars.items()
                for dim in ("time", "rad_time")
                if dim in da.dims
            }
        ).compute()
        missing = None
        for name in masks.data_vars:
            missing = masks[name] if missing is None else missing | masks[name]
        if missing is None or not bool(missing.any()):
            return
        raise ValueError(
            f"The {source_name} surface forcing is NaN at {int(missing.sum())} of "
            f"{missing.size} grid points outside its footprint, and ROMS cannot "
            "run on NaN forcing. Add a `blend:` with a global fallback such as "
            "ERA5 to this surface item."
        )

    @register_input(
        name="forcing.surface", order=30, label="Generating surface forcing"
    )
    def _generate_surface_forcing(self, key: str = "forcing.surface", **kwargs):
        """Generate surface forcing input files."""
        # Extract subkey from "forcing.surface" -> "surface"
        subkey = key.split(".", 1)[1] if "." in key else key

        extra = dict(
            start_time=self.start_date,
            end_time=self.end_date,
            use_dask=self.use_dask,
            **self._mrd_extra(),
        )
        kwargs = dict(kwargs)
        blend = kwargs.pop("blend", None)
        input_args = self._build_input_args(key, extra=extra, base_kwargs=kwargs)
        type = input_args.get("type")
        if type is None:
            raise ValueError(
                f"Missing required 'type' key in input_args for '{key}'. "
                f"Expected 'type' to be 'physics' or 'bgc'."
            )
        if type not in {"physics", "bgc", "restoring"}:
            raise ValueError(
                f"Invalid 'type' value '{type}' in input_args for '{key}'. "
                f"Expected 'type' to be 'physics', 'bgc', or 'restoring'."
            )

        source = input_args.get("source")
        if source is None:
            raise ValueError(
                f"Missing required 'source' key in input_args for '{key}'."
            )
        source_name = source.get("name")
        # bgc items get a source-name(+use_vars) suffix (e.g. "bgc-unified",
        # "bgc-mbl_co2") disambiguating multiple type='bgc' surface items in the
        # same run, including the documented same-source/different-use_vars
        # split -- the same mechanism _generate_boundary_forcing uses; see
        # _forcing_detail_suffix.
        detail = self.forcing_detail_in_dir(
            self.input_data_dir,
            self.domain_name,
            "surface",
            type,
            source_name,
            input_args.get("use_vars"),
            blend_fallback_name=self.item_blend_fallback_name({"blend": blend}),
        )
        yaml_path = self._yaml_filename(f"{key}-{detail}")
        output_path = self._forcing_filename(input_name=f"surface-{detail}")

        existing_paths = self._existing_output_paths(output_path)
        frc = None
        if existing_paths:
            print(f"   ↪ Reusing existing file(s): {', '.join(existing_paths)}")
            paths = existing_paths
            if not yaml_path.exists() and blend is not None:
                self._write_blend_yaml_from_file(Path(existing_paths[0]), yaml_path)
            elif not yaml_path.exists():
                warnings.warn(
                    f"Surface forcing NetCDF exists but YAML sidecar is missing ({yaml_path}); "
                    "constructing SurfaceForcing once to write YAML (this may be slow).",
                    UserWarning,
                    stacklevel=2,
                )
                with mem_log(
                    "SurfaceForcing() [yaml-sidecar-only]", enabled=self.verbose
                ):
                    frc = rt.SurfaceForcing(grid=self.grid, **input_args)
                try:
                    frc.to_yaml(yaml_path)
                except Exception as e:
                    warnings.warn(
                        f"Failed to save surface forcing YAML to {yaml_path}: {e}",
                        UserWarning,
                        stacklevel=2,
                    )
        elif blend is not None:
            frc, paths = self._generate_blended_surface_forcing(
                key, extra, kwargs, input_args, blend, output_path, yaml_path
            )
        else:
            with mem_log("SurfaceForcing()", enabled=self.verbose):
                frc = rt.SurfaceForcing(grid=self.grid, **input_args)
            self._check_no_nan_outside_footprint(frc, source_name)
            try:
                frc.to_yaml(yaml_path)
            except Exception as e:
                warnings.warn(
                    f"Failed to save surface forcing YAML to {yaml_path}: {e}",
                    UserWarning,
                    stacklevel=2,
                )
            with mem_log("SurfaceForcing.save", enabled=self.verbose):
                paths = self._pio_finalize(frc.save(self._pio_mangle(output_path)))

        check_forcing_covers_window(
            paths,
            start=self.start_date,
            end=self.end_date,
            reference=self._time_reference(),
            label=f"{detail} surface forcing",
        )

        if input_args["type"] == "restoring":
            if "sss" in input_args["restoring_forces"]:
                self._settings_compile_time.setdefault("cppdefs", {})["sal_restore"] = (
                    True
                )
        elif input_args["type"] == "bgc" and input_args["source"]["name"] == "MBL_co2":
            self._settings_compile_time.setdefault("cppdefs", {})["co2_tvarying"] = True

        # Append Resources directly to ucla_roms_blueprint_elements.forcing[subkey]

        if isinstance(paths, (list, tuple)):
            for path in paths:
                resource = Resource(location=path, partitioned=False)
                getattr(self.ucla_roms_blueprint_elements.forcing, subkey).data.append(
                    resource
                )
        else:
            resource = Resource(location=paths, partitioned=False)
            getattr(self.ucla_roms_blueprint_elements.forcing, subkey).data.append(
                resource
            )

        if frc is not None and hasattr(frc, "use_coarse_grid"):  # blend: the primary
            interp_frc = 1 if frc.use_coarse_grid else 0
        else:
            interp_frc = self._interp_frc_surface_reuse(input_args, Path(paths[0]))

        # Set interp_frc in the appropriate section based on forcing type
        # blk_frc.interp_frc is for physics surface forcing
        # bgc.interp_frc is for bgc surface forcing (only if model has bgc)
        # Both should have the same value when present (enforced by check below).
        # Compared against ``_interp_frc_this_run`` rather than reading back from
        # ``_settings_run_time`` -- the executor pre-seeds blk_frc/bgc.interp_frc
        # before generation runs, so a shared-dict read would false-positive a
        # mismatch against that seed rather than against a value from this run.
        if (
            self._interp_frc_this_run is not None
            and interp_frc != self._interp_frc_this_run
        ):
            raise ValueError(
                "Mismatch in coarse grid settings between surface forcing types"
            )
        self._interp_frc_this_run = interp_frc

        if "bgc" in type and self.has_bgc:
            self._settings_run_time.setdefault("bgc", {})["interp_frc"] = interp_frc
        else:
            self._settings_run_time.setdefault("blk_frc", {})["interp_frc"] = interp_frc

        self.include_coarse_dims = interp_frc == 1

        if "forcing" not in self._settings_run_time:
            self._settings_run_time["forcing"] = {}

        if "bgc" in type:
            # Multiple surface bgc items (e.g. UNIFIED + MBL_co2) each contribute
            # their own path -- accumulate rather than last-write-wins (see
            # ForcingCfg.surface_forcing_bgc_path).
            self._settings_run_time["forcing"].setdefault(
                "surface_forcing_bgc_path", []
            )
            self._settings_run_time["forcing"]["surface_forcing_bgc_path"].append(
                paths[0] if isinstance(paths, (list, tuple)) else paths
            )
        else:
            self._settings_run_time["forcing"]["surface_forcing_path"] = (
                paths[0] if isinstance(paths, (list, tuple)) else paths
            )

    def _record_boundary_forcing_result(self, type_: str, paths) -> None:
        """Append Resource(s) to ``ucla_roms_blueprint_elements.forcing.boundary``
        and record the generated path(s) into ``_settings_run_time['forcing']``.

        For ``type_='bgc'``, paths accumulate across multiple bgc boundary items
        (a list, one entry per item -- see ``ForcingCfg.boundary_forcing_bgc_path``);
        for ``type_='physics'`` the single physics path is stored as before.

        Every boundary file, written or reused, passes through here, so this is
        also where its records are checked against the run window first.
        """
        path_list = list(paths) if isinstance(paths, (list, tuple)) else [paths]
        check_forcing_covers_window(
            path_list,
            start=self.start_date,
            end=self.end_date,
            reference=self._time_reference(),
            label=f"{type_} boundary forcing",
        )
        boundary = _require_element(
            self.ucla_roms_blueprint_elements.forcing, "forcing"
        ).boundary
        for path in path_list:
            resource = Resource(location=path, partitioned=False)
            boundary.data.append(resource)

        if "forcing" not in self._settings_run_time:
            self._settings_run_time["forcing"] = {}
        if type_ == "bgc":
            self._settings_run_time["forcing"].setdefault(
                "boundary_forcing_bgc_path", []
            )
            self._settings_run_time["forcing"]["boundary_forcing_bgc_path"].append(
                path_list[0]
            )
        else:
            self._settings_run_time["forcing"]["boundary_forcing_path"] = path_list[0]

    @register_input(
        name="forcing.boundary", order=40, label="Generating boundary forcing"
    )
    def _generate_boundary_forcing(self, key: str = "forcing.boundary", **kwargs):
        """Generate boundary forcing input files.

        ``kwargs["bgc_sources"]`` (see ``forge_blueprint.BgcSourceItem``) is zero
        or more BGC sources. ``rt.BoundaryForcing`` (the roms-tools wrapper)
        builds the physics object plus one bgc companion per source internally
        (via ``physics_forcing=``, reusing the physics object's temp/salt),
        completes them via ``BGCMarbl().process_bgc_fields()``, and writes each to
        its own file: unlike initial conditions, ROMS's ``frcfiles`` namelist key
        accepts a list, so boundary bgc sources are never merged into one file.
        """
        # Child/nested domains receive their boundaries from the parent's data
        # extraction (nesting.nc), so they must not generate boundary forcing
        # from reanalysis. A domain is "child" iff it has a parent grid.
        if self.grid_parent is not None:
            return

        extra = dict(
            start_time=self.start_date,
            end_time=self.end_date,
            boundaries=self.boundaries.model_dump()
            if hasattr(self.boundaries, "model_dump")
            else self.boundaries,
            use_dask=self.use_dask,
            **self._mrd_extra(),
        )
        bgc_sources_raw = kwargs.pop("bgc_sources", None)
        bgc_sources_resolved = self._resolve_bgc_sources_list(bgc_sources_raw)
        bgc_serialize_flags = self._bgc_serialize_flags(bgc_sources_raw)

        physics_yaml_path = self._yaml_filename(f"{key}-physics")
        physics_output_path = self._forcing_filename(input_name="boundary-physics")
        # Built from the RAW (unresolved) blueprint source names, not
        # `bgc_sources_resolved` -- `_resolve_bgc_sources_list` renames a source
        # to whatever roms-tools registers it under (`_rename_for_roms_tools`,
        # via `_resolve_source_block`), which for some sources differs from
        # Forge's logical name. `_planned_netcdf_outputs`/`executor.
        # _planned_netcdf_outputs` both plan off the raw name (via
        # `item_source_name`), so building the actual filename off the
        # resolved/renamed name here made the generated suffix disagree with
        # what was planned.
        bgc_details = [
            self.forcing_detail_in_dir(
                self.input_data_dir,
                self.domain_name,
                "boundary",
                "bgc",
                self.item_source_name(bs),
                self.item_use_vars(bs),
            )
            for bs in (bgc_sources_raw or [])
        ]
        bgc_yaml_paths = [self._yaml_filename(f"{key}-{d}") for d in bgc_details]
        bgc_output_paths = [
            self._forcing_filename(input_name=f"boundary-{d}") for d in bgc_details
        ]

        # All-or-nothing reuse: the wrapper builds physics + every bgc source as
        # one atomic unit (each bgc companion is completed against the SAME
        # physics object), so there is no way to reuse a subset without
        # re-deriving what the rest would have anchored to -- if anything is
        # missing, rebuild everything together.
        existing_physics = self._existing_output_paths(physics_output_path)
        existing_bgc = [self._existing_output_paths(p) for p in bgc_output_paths]
        all_existing = [existing_physics, *existing_bgc]
        if all(all_existing):
            print(
                "   ↪ Reusing existing file(s): "
                + ", ".join(p for group in all_existing for p in group)
            )
            missing_yaml = not physics_yaml_path.exists() or any(
                not yp.exists() for yp in bgc_yaml_paths
            )
            if missing_yaml:
                warnings.warn(
                    "Boundary forcing NetCDF(s) exist but a YAML sidecar is "
                    f"missing ({physics_yaml_path} and/or {bgc_yaml_paths}); "
                    "constructing BoundaryForcing once to write YAML (this may "
                    "be slow).",
                    UserWarning,
                    stacklevel=2,
                )
                input_args = self._build_input_args(
                    key, extra=extra, base_kwargs=dict(kwargs)
                )
                input_args["bgc_sources"] = bgc_sources_resolved
                input_args["bgc_model"] = rt.BGCMarbl if bgc_sources_resolved else None
                with mem_log(
                    "BoundaryForcing() [yaml-sidecar-only]", enabled=self.verbose
                ):
                    bry = rt.BoundaryForcing(grid=self.grid, **input_args)
                try:
                    bry.to_yaml(physics_yaml_path)
                except Exception as e:
                    warnings.warn(
                        f"Failed to save boundary forcing YAML to {physics_yaml_path}: {e}",
                        UserWarning,
                        stacklevel=2,
                    )
                for yp, obj in zip(bgc_yaml_paths, bry.bgc):
                    try:
                        obj.to_yaml(yp)
                    except Exception as e:
                        warnings.warn(
                            f"Failed to save boundary forcing YAML to {yp}: {e}",
                            UserWarning,
                            stacklevel=2,
                        )
            self._record_boundary_forcing_result("physics", existing_physics)
            for paths in existing_bgc:
                self._record_boundary_forcing_result("bgc", paths)
            return
        if any(all_existing):
            raise RuntimeError(
                "Some, but not all, of this domain's boundary forcing NetCDFs "
                "(physics + every bgc source) already exist on disk -- partial "
                "reuse risks silently duplicated/conflicting tracers, since each "
                "bgc source is completed and saved together with a specific "
                "physics companion. Delete the existing boundary-*.nc (and their "
                ".yaml sidecars) for this domain and rerun so everything is "
                "regenerated together."
            )

        input_args = self._build_input_args(key, extra=extra, base_kwargs=kwargs)
        if "chunks" not in input_args and any(
            self._block_is_subchunked(bs.get("source")) for bs in bgc_sources_resolved
        ):
            input_args["chunks"] = {}
        input_args["bgc_sources"] = bgc_sources_resolved
        input_args["bgc_model"] = rt.BGCMarbl if bgc_sources_resolved else None

        log.info("BoundaryForcing kwargs: %r", input_args)
        if bgc_sources_resolved:
            # roms-tools reads the physics T/S for the whole run up front when a
            # bgc source derives from them (ESPER, density/density_mld) and logs
            # its progress at INFO on the root logger, which C-Star's logging
            # keeps off the terminal -- so say here that the long silence that
            # follows is expected (hours for a multi-year run; nothing is written
            # until it finishes).
            print(
                "   ⏳ Reading the input physics for the boundary -- with ESPER or "
                "density-interpolated BGC sources the whole run's T/S are read "
                "first; this may take considerable time (hours for a multi-year "
                "run) and no boundary file is written until it finishes."
            )
        with mem_log("BoundaryForcing()", enabled=self.verbose):
            bry = rt.BoundaryForcing(grid=self.grid, **input_args)

        try:
            bry.to_yaml(physics_yaml_path)
        except Exception as e:
            warnings.warn(
                f"Failed to save boundary forcing YAML to {physics_yaml_path}: {e}",
                UserWarning,
                stacklevel=2,
            )
        for yp, obj in zip(bgc_yaml_paths, bry.bgc):
            try:
                obj.to_yaml(yp)
            except Exception as e:
                warnings.warn(
                    f"Failed to save boundary forcing YAML to {yp}: {e}",
                    UserWarning,
                    stacklevel=2,
                )

        bgc_mangled_paths = [self._pio_mangle(p) for p in bgc_output_paths]
        # Drive the physics and per-bgc-source writes separately instead of via
        # `rt.BoundaryForcing.save()`, which takes ONE `serialize_dask` and applies
        # it to every write it performs. Serialization is per source here (see
        # `BgcSourceItem.serialize_dask`): an ESPER boundary needs it, while the
        # physics write -- which has never been the memory problem -- runs ~3x
        # slower for nothing under it. roms-tools already writes each of these to
        # its own file via its own `.save()`, so this only moves *which* call
        # supplies the flag; `bry.physics`/`bry.bgc` are the same public
        # attributes the yaml sidecars above already iterate.
        if len(bgc_mangled_paths) != len(bry.bgc):
            raise ValueError(
                "bgc output paths must provide one path per bgc source "
                f"(got {len(bgc_mangled_paths)} path(s) for {len(bry.bgc)} source(s))."
            )
        with mem_log("BoundaryForcing.save", enabled=self.verbose):
            physics_paths = bry.physics.save(
                self._pio_mangle(physics_output_path),
                serialize_dask=self.serialize_dask_write,
            )
            # `rt.BoundaryForcing.__post_init__` already ran
            # `bgc_model().process_bgc_fields(self.bgc)` to derive/fill the
            # MARBL tracer set across every source (see its own __post_init__,
            # roms_tools/setup/boundary_forcing.py) -- calling it again here
            # would redo that work and, since the companion roms-tools change
            # dropped `process_bgc_fields`'s `filepath=` parameter, now raises
            # TypeError. Just save each already-completed source with its own
            # serialize_dask.
            for obj, path, serialize in zip(
                bry.bgc, bgc_mangled_paths, bgc_serialize_flags, strict=True
            ):
                obj.save(str(path), serialize_dask=serialize)
        # Finalize every file before recording (and so checking) any of them: a
        # refused window then leaves a complete set on disk, which a rerun reuses
        # and refuses with the regenerate hint, rather than a partial set.
        physics_finalized = self._pio_finalize(physics_paths)
        # `BoundaryForcingSource.save()` returns the `list[Path]` it actually
        # wrote, but a grouped/climatology split (e.g. monthly) may use
        # different filenames than the single mangled path we asked for --
        # discover what was really written the same way as the reuse path
        # above, rather than trusting the return value (which the physics
        # write above can, since it is never grouped this way).
        bgc_finalized = [
            self._pio_finalize(self._discover_saved_paths(mangled_path))
            for mangled_path in bgc_mangled_paths
        ]
        self._record_boundary_forcing_result("physics", physics_finalized)
        for finalized in bgc_finalized:
            self._record_boundary_forcing_result("bgc", finalized)

    @register_input(
        name="forcing.tidal",
        order=50,
        label="Generating tidal forcing",
        # tidal constituents have no time axis; only the reference date applies
        run_dates=(),
    )
    def _generate_tidal_forcing(self, key: str = "forcing.tidal", **kwargs):
        """Generate tidal forcing input files."""
        subkey = key.split(".", 1)[1] if "." in key else key
        yaml_path = self._yaml_filename(key)
        output_path = self._forcing_filename(subkey)
        extra = dict(
            use_dask=self.use_dask,
            **self._mrd_extra(),
        )
        input_args = self._build_input_args(key, extra=extra, base_kwargs=kwargs)
        existing_paths = self._existing_output_paths(output_path)
        tidal: rt.TidalForcing = None
        if existing_paths and yaml_path.exists():
            print(f"   ↪ Reusing existing file(s): {', '.join(existing_paths)}")
            paths = existing_paths
            with yaml_path.open() as f:
                # roms_tools may emit multi-document YAML (e.g. version header + Grid/TidalForcing).
                ntides = None
                for doc in yaml.safe_load_all(f):
                    if doc and isinstance(doc, dict) and "TidalForcing" in doc:
                        ntides = doc["TidalForcing"].get("ntides")
                        break
                if ntides is None:
                    raise ValueError(
                        f"No TidalForcing.ntides found in YAML (expected multi-document "
                        f"roms_tools output): {yaml_path}"
                    )
        elif existing_paths:
            print(f"   ↪ Reusing existing file(s): {', '.join(existing_paths)}")
            paths = existing_paths
            warnings.warn(
                f"Tidal forcing NetCDF exists but YAML sidecar is missing ({yaml_path}); "
                "constructing TidalForcing once to write YAML (this may be slow).",
                UserWarning,
                stacklevel=2,
            )
            with mem_log("TidalForcing() [yaml-sidecar-only]", enabled=self.verbose):
                tidal = rt.TidalForcing(grid=self.grid, **input_args)
            try:
                tidal.to_yaml(yaml_path)
            except Exception as e:
                warnings.warn(
                    f"Failed to save tidal forcing YAML to {yaml_path}: {e}",
                    UserWarning,
                    stacklevel=2,
                )
        else:
            with mem_log("TidalForcing()", enabled=self.verbose):
                tidal = rt.TidalForcing(grid=self.grid, **input_args)
            try:
                tidal.to_yaml(yaml_path)
            except Exception as e:
                warnings.warn(
                    f"Failed to save tidal forcing YAML to {yaml_path}: {e}",
                    UserWarning,
                    stacklevel=2,
                )
            with mem_log("TidalForcing.save", enabled=self.verbose):
                paths = self._pio_finalize(tidal.save(self._pio_mangle(output_path)))

        # Append Resources directly to ucla_roms_blueprint_elements.forcing[subkey]
        if isinstance(paths, (list, tuple)):
            for path in paths:
                resource = Resource(location=path, partitioned=False)
                getattr(self.ucla_roms_blueprint_elements.forcing, subkey).data.append(
                    resource
                )
        else:
            resource = Resource(location=paths, partitioned=False)
            getattr(self.ucla_roms_blueprint_elements.forcing, subkey).data.append(
                resource
            )

        # Update settings_dict with the actually-generated tidal-constituent count.
        # bry_tides/pot_tides/ana_tides are NOT set here -- they're static booleans
        # owned by the resolver/model_settings (GENERATION_DERIVED_LEAF_KEYS only
        # covers ntides), so a child grid's bry_tides=False override isn't clobbered.
        self._settings_run_time.setdefault("tides", {})["ntides"] = (
            ntides if tidal is None else tidal.ntides
        )

        if "forcing" not in self._settings_run_time:
            self._settings_run_time["forcing"] = {}
        self._settings_run_time["forcing"]["tidal_forcing_path"] = (
            paths[0] if isinstance(paths, (list, tuple)) else paths
        )

    def _check_river_tracer_floor(self, ntracers: int, path: Path | str) -> None:
        """Reject a river forcing file with fewer tracers than any ucla-roms
        release reads (see :func:`river_tracer_floor`).

        The full river tracer check (:func:`check_river_tracer_counts`, run by
        the executor's ``configure_build``) needs the CDR tracer counts, which
        the CDR forcing step derives after this one; this lower bound does not,
        so a short file fails before the remaining inputs are generated.
        """
        param = self._settings_run_time.get("param") or {}
        floor = river_tracer_floor(param)
        if ntracers < floor:
            raise ValueError(
                f"river forcing {path} has {ntracers} tracers, fewer than the "
                f"{floor} every ucla-roms release reads (T + S + ntrc_bio "
                f"{int(param.get('ntrc_bio') or 0)} + nt_passive "
                f"{int(param.get('nt_passive') or 0)}; from ucla-roms 0.9.0 the CDR "
                "tracers may be left out). A river file built without include_bgc "
                "holds only T and S."
            )

    def _reused_river_count(self, path: Path | str) -> int:
        """Return the river count of an existing river forcing file ROMS will read.

        Raises ``ValueError`` if ``river_volume`` or ``river_tracer`` is missing
        or the file holds fewer tracers than ucla-roms reads.
        """
        with warnings.catch_warnings():
            warnings.filterwarnings("ignore", category=FutureWarning, module="xarray")
            with xr.open_dataset(Path(path), decode_timedelta=False) as ds:
                if "river_volume" not in ds.variables:
                    raise ValueError("river_volume is not in the dataset")
                if "river_tracer" not in ds.variables:
                    raise ValueError("river_tracer is not in the dataset")
                if "ntracers" in ds.sizes:
                    self._check_river_tracer_floor(int(ds.sizes["ntracers"]), path)
                return int(ds.sizes["nriver"])

    def _generate_river_forcing_from_custom_file(
        self,
        subkey: str,
        output_path: Path,
        custom_file: UserProvidedFile | dict[str, Any],
    ) -> None:
        """Verify, sanity-check, and stage a user-supplied river-forcing netCDF in
        place of building one via ``rt.RiverForcing``.

        No roms-tools constructor is invoked and no YAML sidecar is written (there
        is no roms-tools object to dump). Sets the same run-time settings and
        ``Resource`` bookkeeping the generated path does (mirroring the
        existing-output reuse branch of :meth:`_generate_river_forcing`), except
        the source netCDF is verified/staged from ``custom_file.location`` instead
        of merely found already sitting at ``output_path``.
        """
        if not isinstance(custom_file, UserProvidedFile):
            custom_file = UserProvidedFile(**custom_file)
        resolved = verify_user_file(custom_file, label="river forcing")

        with warnings.catch_warnings():
            warnings.filterwarnings("ignore", category=FutureWarning, module="xarray")
            with xr.open_dataset(resolved, decode_timedelta=False) as ds:
                missing = [
                    v for v in ("river_volume", "river_tracer") if v not in ds.variables
                ]
                if missing or "nriver" not in ds.sizes:
                    problems = list(missing)
                    if "nriver" not in ds.sizes:
                        problems.append("'nriver' dimension")
                    raise ValueError(
                        f"river forcing custom_file {resolved} is missing required "
                        f"content: {', '.join(problems)}"
                    )
                nriv = int(ds.sizes["nriver"])

                # Grid sanity check (a warning, not an error) -- a best-effort peek
                # at the user's own file that must never turn into a crash or
                # spurious noise; mirrors _interp_frc_surface_reuse's defensive
                # try/except. The tracer count below is a hard check instead:
                # ucla-roms aborts on a file it cannot read.
                try:
                    grid_sizes = self.grid.ds.sizes
                    for dim in ("eta_rho", "xi_rho"):
                        if (
                            dim in ds.sizes
                            and dim in grid_sizes
                            and int(ds.sizes[dim]) != int(grid_sizes[dim])
                        ):
                            warnings.warn(
                                f"river forcing custom_file {resolved} has "
                                f"{dim}={ds.sizes[dim]}, but the domain grid has "
                                f"{dim}={grid_sizes[dim]} -- was this file built "
                                "for a different grid?",
                                UserWarning,
                                stacklevel=2,
                            )
                except Exception as e:
                    log.debug(
                        "river custom_file %s: could not compare grid dims (%s)",
                        resolved,
                        e,
                    )

                if "ntracers" in ds.sizes:
                    self._check_river_tracer_floor(int(ds.sizes["ntracers"]), resolved)

        if self._should_reuse_existing_output(output_path):
            # Reuse means ROMS reads what already sits at output_path, not the
            # custom file -- derive nriv from the reused file (mirroring the
            # generated path's reuse branch) so the namelist can't desync from
            # the data actually read (e.g. a swapped custom file without clobber).
            print(f"   ↪ Reusing existing file: {output_path}")
            nriv_reused = self._reused_river_count(output_path)
            if nriv_reused != nriv:
                warnings.warn(
                    f"reusing existing river forcing at {output_path} "
                    f"(nriver={nriv_reused}), which differs from custom_file "
                    f"{resolved} (nriver={nriv}); the namelist will describe the "
                    "reused file -- pass clobber to re-stage the custom file.",
                    UserWarning,
                    stacklevel=2,
                )
            nriv = nriv_reused
        else:
            stage_user_netcdf(
                resolved, output_path, use_pio=self.use_pio, label="river forcing"
            )

        if "river_frc" not in self._settings_run_time:
            self._settings_run_time["river_frc"] = {}
        self._settings_run_time["river_frc"]["river_source"] = True
        self._settings_run_time["river_frc"]["analytical"] = False
        self._settings_run_time["river_frc"]["nriv"] = nriv
        self._settings_run_time["river_frc"]["rvol_vname"] = "river_volume"
        self._settings_run_time["river_frc"]["rvol_tname"] = "river_time"
        self._settings_run_time["river_frc"]["rtrc_vname"] = "river_tracer"
        self._settings_run_time["river_frc"]["rtrc_tname"] = "river_time"

        if "forcing" not in self._settings_run_time:
            self._settings_run_time["forcing"] = {}
        self._settings_run_time["forcing"]["river_path"] = str(output_path)

        resource = Resource(location=str(output_path), partitioned=False)
        getattr(self.ucla_roms_blueprint_elements.forcing, subkey).data.append(resource)

    @register_input(name="forcing.river", order=60, label="Generating river forcing")
    def _generate_river_forcing(self, key: str = "forcing.river", **kwargs):
        """Generate river forcing input files."""
        # Extract subkey from "forcing.river" -> "river"
        subkey = key.split(".", 1)[1] if "." in key else key
        yaml_path = self._yaml_filename(key)
        output_path = self._forcing_filename(subkey)

        custom_file = kwargs.get("custom_file")
        if custom_file is not None:
            self._generate_river_forcing_from_custom_file(
                subkey,
                output_path,
                custom_file,
            )
            return

        extra = dict(
            start_time=self.start_date,
            end_time=self.end_date,
            **self._mrd_extra(),
        )
        input_args = self._build_input_args(key, extra=extra, base_kwargs=kwargs)
        existing_paths = self._existing_output_paths(output_path)

        if existing_paths and yaml_path.exists():
            print(f"   ↪ Reusing existing file(s): {', '.join(existing_paths)}")
            paths = list(existing_paths)
            nriv = self._reused_river_count(paths[0])
            if "river_frc" not in self._settings_run_time:
                self._settings_run_time["river_frc"] = {}
            self._settings_run_time["river_frc"]["river_source"] = True
            self._settings_run_time["river_frc"]["analytical"] = False
            self._settings_run_time["river_frc"]["nriv"] = nriv
            self._settings_run_time["river_frc"]["rvol_vname"] = "river_volume"
            self._settings_run_time["river_frc"]["rvol_tname"] = "river_time"
            self._settings_run_time["river_frc"]["rtrc_vname"] = "river_tracer"
            self._settings_run_time["river_frc"]["rtrc_tname"] = "river_time"
            if "forcing" not in self._settings_run_time:
                self._settings_run_time["forcing"] = {}
            self._settings_run_time["forcing"]["river_path"] = (
                paths[0] if isinstance(paths, (list, tuple)) else paths
            )
            for path in paths:
                resource = Resource(location=path, partitioned=False)
                getattr(self.ucla_roms_blueprint_elements.forcing, subkey).data.append(
                    resource
                )
            return

        try:
            with mem_log("RiverForcing()", enabled=self.verbose):
                river = rt.RiverForcing(grid=self.grid, **input_args)
        except ValueError as e:
            # roms-tools raises this specific ValueError (see
            # RiverDataset.extract_relevant_rivers in roms_tools.datasets.river_datasets)
            # when no river mouths survive the domain bounding-box/coastal filters --
            # an expected "no rivers here" outcome, not a configuration bug. Log and
            # skip, returning None rather than an uninitialized RiverForcing instance
            # (generate_all() discards step-handler return values, but a fabricated,
            # __init__-bypassed object could crash if anything ever inspected it).
            if "no relevant rivers found" in str(e).lower():
                log.info(
                    "No rivers found in domain for %s; skipping river forcing "
                    "generation (%s).",
                    key,
                    e,
                )
                if self.ucla_roms_blueprint_elements.forcing is not None:
                    self.ucla_roms_blueprint_elements.forcing.river = None
                return None
            raise

        # river.ds is built during construction, so this reflects the same
        # "no rivers in domain" condition save() used to report via an empty
        # paths list -- checking it here lets the YAML sidecar be written
        # before save() runs instead of depending on save()'s return value.
        if river.ds.sizes["nriver"] == 0:
            if self.ucla_roms_blueprint_elements.forcing is not None:
                self.ucla_roms_blueprint_elements.forcing.river = None
            return river
        if "ntracers" in river.ds.sizes:
            self._check_river_tracer_floor(
                int(river.ds.sizes["ntracers"]), "generated by roms-tools"
            )

        try:
            river.to_yaml(yaml_path)
        except Exception as e:
            warnings.warn(
                f"Failed to save river forcing YAML to {yaml_path}: {e}",
                UserWarning,
                stacklevel=2,
            )

        nriv = int(river.ds.sizes["nriver"])
        if existing_paths:
            print(f"   ↪ Reusing existing file(s): {', '.join(existing_paths)}")
            paths = list(existing_paths)
            warnings.warn(
                f"River forcing NetCDF exists but YAML sidecar is missing ({yaml_path}); "
                "constructing RiverForcing once to write YAML (this may be slow).",
                UserWarning,
                stacklevel=2,
            )
            nriv_reused = self._reused_river_count(paths[0])
            if nriv_reused != nriv:
                warnings.warn(
                    f"reusing existing river forcing at {paths[0]} "
                    f"(nriver={nriv_reused}), which differs from the river forcing "
                    f"these settings build now (nriver={nriv}); the namelist will "
                    "describe the reused file -- pass clobber to regenerate it.",
                    UserWarning,
                    stacklevel=2,
                )
            nriv = nriv_reused
        else:
            with mem_log("RiverForcing.save", enabled=self.verbose):
                paths = self._pio_finalize(river.save(self._pio_mangle(output_path)))
        # Append Resources directly to ucla_roms_blueprint_elements.forcing[subkey]
        if isinstance(paths, (list, tuple)):
            for path in paths:
                resource = Resource(location=path, partitioned=False)
                getattr(self.ucla_roms_blueprint_elements.forcing, subkey).data.append(
                    resource
                )
        else:
            resource = Resource(location=paths, partitioned=False)
            getattr(self.ucla_roms_blueprint_elements.forcing, subkey).data.append(
                resource
            )

        # updates settings_dict
        if "river_frc" not in self._settings_run_time:
            self._settings_run_time["river_frc"] = {}

        self._settings_run_time["river_frc"]["river_source"] = True
        self._settings_run_time["river_frc"]["analytical"] = False
        self._settings_run_time["river_frc"]["nriv"] = nriv

        # check to make sure river_volume and river_tracer are in the dataset
        if "river_volume" not in river.ds.variables:
            raise ValueError("river_volume is not in the dataset")
        if "river_tracer" not in river.ds.variables:
            raise ValueError("river_tracer is not in the dataset")

        self._settings_run_time["river_frc"]["rvol_vname"] = "river_volume"
        self._settings_run_time["river_frc"]["rvol_tname"] = "river_time"
        self._settings_run_time["river_frc"]["rtrc_vname"] = "river_tracer"
        self._settings_run_time["river_frc"]["rtrc_tname"] = "river_time"

        if "forcing" not in self._settings_run_time:
            self._settings_run_time["forcing"] = {}
        self._settings_run_time["forcing"]["river_path"] = (
            paths[0] if isinstance(paths, (list, tuple)) else paths
        )

    def _apply_cdr_tracer_axis(self, axis: _CdrAxis, *, label: str) -> None:
        """Size the build's CDR tracers from a CDR forcing's tracer axis.

        ROMS reads ``cdr_trcflx(time, ntracers, ncdr)`` positionally, so the
        namelist must describe the file: ``param.nt_cdr_oae``/``nt_cdr_dor`` are
        read off the axis here (the one place they become knowable) and written
        to the live settings; ``param.nt_passive`` is user-owned and only checked
        against the file. Under ``bgc_mode: cdr_lite`` (no MARBL) the axis must
        also hold nothing but physics, passive and CDR-lite tracers and come from
        tracer-perturbation releases. In the other modes a file without a
        ``tracer_name`` coordinate is left alone (counts stay as set).

        Raises ``ValueError`` listing every problem; nothing is written then.
        """
        bgc_mode = bgc_mode_from_cppdefs(
            self._settings_compile_time.get("cppdefs") or {}
        )
        if axis.names is None:
            if bgc_mode == "cdr_lite":
                raise ValueError(
                    f"{label} has no tracer_name coordinate on its ntracers axis, so "
                    "the CDR-LiTE tracer counts cannot be derived from it; "
                    "regenerate the CDR forcing with roms-tools >= 5.1."
                )
            log.debug(
                "%s has no tracer_name coordinate; param.nt_cdr_oae/nt_cdr_dor "
                "are left as set.",
                label,
            )
            return
        counts = cdr_tracer_counts(axis.names)
        param = self._settings_run_time.setdefault("param", {})
        derived = {"nt_cdr_oae": counts.n_oae_pairs, "nt_cdr_dor": counts.n_dor}
        problems: list[str] = []
        nt_passive = int(param.get("nt_passive") or 0)
        if counts.n_passive != nt_passive:
            problems.append(
                f"{label} has {counts.n_passive} passive tracer(s) but "
                f"param.nt_passive is {nt_passive}; set param.nt_passive to "
                f"{counts.n_passive}."
            )
        if bgc_mode == "cdr_lite":
            if counts.other:
                problems.append(
                    f"{label} carries MARBL tracers ({', '.join(counts.other)}) but "
                    'bgc_mode "cdr_lite" has no MARBL; build it from tracer_set='
                    "cdr_lite releases without include_marbl_bgc."
                )
            if not axis.has_trcflx:
                problems.append(
                    f"{label} has no cdr_trcflx variable: CDR-LiTE tracers are fed "
                    "by tracer-perturbation releases, not volume releases."
                )
        n_axis = len(axis.names)
        n_build = n_tracers_from_param({**param, **derived})
        if n_axis != n_build:
            problems.append(
                f"{label} tracer axis ({n_axis}) does not match the build's "
                f"tracer count ({n_build}: 2 + ntrc_bio {param.get('ntrc_bio', 0)} + "
                f"nt_passive {nt_passive} + 2*nt_cdr_oae {derived['nt_cdr_oae']} + "
                f"nt_cdr_dor {derived['nt_cdr_dor']})."
            )
        if problems:
            raise ValueError("\n".join(problems))
        param.update(derived)

    def _generate_cdr_forcing_from_custom_file(
        self,
        output_path: Path,
        custom_file: UserProvidedFile | dict[str, Any],
    ) -> None:
        """Verify, sanity-check, and stage a user-supplied CDR-forcing netCDF in
        place of building one via ``rt.CDRForcing``.

        No roms-tools constructor is invoked and no YAML sidecar is written (there
        is no roms-tools object to dump). Sets the same run-time settings and
        ``Resource`` bookkeeping the generated path does (mirroring the
        existing-output reuse branch of :meth:`_generate_cdr_forcing`), except the
        source netCDF is verified/staged from ``custom_file.location`` instead of
        merely found already sitting at ``output_path``.

        Validation distinguishes two variable groups by how the ROMS namelist
        (``_CDR_FRC_DEFAULT`` in ``forge_blueprint_resolve.py``) actually reads the
        file: ``cdr_lon``/``cdr_lat``/``cdr_dep``/``cdr_hsc``/``cdr_vsc``/``cdr_time``
        are read unconditionally regardless of release family, so a missing one is
        a hard error. The release-family variables are read *conditionally* on the
        ``cdr_volume`` namelist logical instead -- a volume-type file legitimately
        lacks ``cdr_trcflx`` and a tracer-perturbation file legitimately lacks
        ``cdr_volume``/``cdr_tracer`` -- so only the complete absence of *both*
        families (or a volume file missing its paired ``cdr_tracer``) is an error.

        The file cannot say whether its schedule is meant to be interpolated in
        time: roms-tools does not write the releases' ``time_interpolation`` into
        it, so ``cdr_frc.time_interpolation`` stays as the blueprint sets it (off,
        a step function, unless set). Its release positions and window are not
        checked against the grid or the run either; ``pre_run`` checks its
        ``cdr_time`` epoch against the reference date.
        """
        if not isinstance(custom_file, UserProvidedFile):
            custom_file = UserProvidedFile(**custom_file)
        resolved = verify_user_file(custom_file, label="CDR forcing")

        with warnings.catch_warnings():
            warnings.filterwarnings("ignore", category=FutureWarning, module="xarray")
            with xr.open_dataset(resolved, decode_timedelta=False) as ds:
                problems: list[str] = []
                if "ncdr" not in ds.sizes:
                    problems.append("'ncdr' dimension")
                required_common = (
                    "cdr_lon",
                    "cdr_lat",
                    "cdr_dep",
                    "cdr_hsc",
                    "cdr_vsc",
                    "cdr_time",
                )
                problems.extend(v for v in required_common if v not in ds.variables)
                has_volume = "cdr_volume" in ds.variables
                has_trcflx = "cdr_trcflx" in ds.variables
                if has_volume and "cdr_tracer" not in ds.variables:
                    problems.append(
                        "cdr_tracer (required alongside cdr_volume for a "
                        "volume-type release)"
                    )
                elif not has_volume and not has_trcflx:
                    problems.append(
                        "cdr_volume (+ cdr_tracer) or cdr_trcflx (neither the "
                        "volume nor the tracer-perturbation release family is "
                        "present)"
                    )
                if problems:
                    raise ValueError(
                        f"CDR forcing custom_file {resolved} is missing required "
                        f"content: {', '.join(problems)}"
                    )
                ncdr_parm = int(ds.sizes["ncdr"])
                cdr_volume = has_volume
                axis = _cdr_axis(ds)

        reuse = self._should_reuse_existing_output(output_path)
        if reuse:
            # Reuse means ROMS reads what already sits at output_path, not the
            # custom file -- derive ncdr_parm/cdr_volume (and the tracer axis) from
            # the reused file (mirroring the river branch's reuse semantics) so the
            # namelist can't desync from the data actually read (e.g. a swapped
            # custom file without clobber).
            print(f"   ↪ Reusing existing file: {output_path}")
            with warnings.catch_warnings():
                warnings.filterwarnings(
                    "ignore", category=FutureWarning, module="xarray"
                )
                with xr.open_dataset(output_path, decode_timedelta=False) as reused:
                    ncdr_reused = int(reused.sizes["ncdr"])
                    cdr_volume_reused = "cdr_volume" in reused.variables
                    axis = _cdr_axis(reused)
            if ncdr_reused != ncdr_parm or cdr_volume_reused != cdr_volume:
                warnings.warn(
                    f"reusing existing CDR forcing at {output_path} "
                    f"(ncdr={ncdr_reused}, cdr_volume={cdr_volume_reused}), which "
                    f"differs from custom_file {resolved} (ncdr={ncdr_parm}, "
                    f"cdr_volume={cdr_volume}); the namelist will describe the "
                    "reused file -- pass clobber to re-stage the custom file.",
                    UserWarning,
                    stacklevel=2,
                )
            ncdr_parm = ncdr_reused
            cdr_volume = cdr_volume_reused
        # Before staging, so a file the build cannot use fails without a copy.
        self._apply_cdr_tracer_axis(axis, label=f"CDR forcing {resolved}")
        if not reuse:
            stage_user_netcdf(
                resolved, output_path, use_pio=self.use_pio, label="CDR forcing"
            )

        if "cppdefs" not in self._settings_compile_time:
            self._settings_compile_time["cppdefs"] = {}
        self._settings_compile_time["cppdefs"]["cdr_forcing"] = True
        # always set this to cdr.nc per conventions; c-star will symlink to the
        # real path in the blueprint
        if "cdr_frc" not in self._settings_run_time:
            self._settings_run_time["cdr_frc"] = {}
        self._settings_run_time["cdr_frc"]["cdr_file"] = "cdr.nc"
        self._settings_run_time["cdr_frc"]["cdr_source"] = True
        self._settings_run_time["cdr_frc"]["ncdr_parm"] = ncdr_parm
        self._settings_run_time["cdr_frc"]["forcing_parameterized"] = True
        self._settings_run_time["cdr_frc"]["cdr_volume"] = cdr_volume

        # cdr_output.do_cdr_output is owned by configure_build's CDR net, which runs
        # after generation: it implies the output only with MARBL (check_cdr_forcing_mode).

        resource = Resource(location=str(output_path), partitioned=False)
        _require_element(
            self.ucla_roms_blueprint_elements.cdr_forcing, "cdr_forcing"
        ).data.append(resource)

    @register_input(name="cdr_forcing", order=80, label="Generating CDR forcing")
    def _generate_cdr_forcing(
        self, key: str = "cdr_forcing", cdr_kwargs=None, custom_file=None, **kwargs
    ):
        """Generate CDR forcing input files."""
        output_path = self._forcing_filename(CDR_FORCING_NETCDF_STEM)

        if custom_file is not None:
            self._generate_cdr_forcing_from_custom_file(output_path, custom_file)
            return

        cdr_kwargs = cdr_kwargs or {}
        if not cdr_kwargs:
            return

        yaml_path = self._yaml_filename(key)

        # The run's reference date is the epoch of cdr_time, as of every other
        # input; it wins over a roms-tools YAML dump's own. No grid: roms-tools
        # would then refuse releases ROMS moves (on land, on the edge, below the
        # seafloor); _preflight_cdr_releases checks the positions instead.
        # cdr_frc.time_interpolation is the resolver's (check_cdr_releases).
        input_args = self._build_input_args(
            key, base_kwargs=cdr_kwargs, extra=self._mrd_extra()
        )

        with mem_log("CDRForcing()", enabled=self.verbose):
            cdr = rt.CDRForcing(**input_args)

        axis = _cdr_axis(cdr.ds)
        label = "The generated CDR forcing"
        ncdr_parm = len(cdr.releases)
        cdr_volume = cdr.releases.release_type == "volume"
        reuse = self._should_reuse_existing_output(output_path)
        if reuse:
            # Reuse means ROMS reads what already sits at output_path, not the
            # forcing just built -- describe the reused file (its tracer axis,
            # release count and release family, mirroring the custom-file
            # branch) so the namelist can't desync from the data actually read
            # (e.g. changed releases without clobber).
            with warnings.catch_warnings():
                warnings.filterwarnings(
                    "ignore", category=FutureWarning, module="xarray"
                )
                with xr.open_dataset(output_path, decode_timedelta=False) as reused:
                    reused_axis = _cdr_axis(reused)
                    ncdr_parm = int(reused.sizes["ncdr"])
                    cdr_volume = "cdr_volume" in reused.variables
            if reused_axis != axis:
                warnings.warn(
                    f"reusing existing CDR forcing at {output_path} (tracers: "
                    f"{reused_axis.names}), which differs from the one built from "
                    f"the blueprint's releases (tracers: {axis.names}); the "
                    "namelist will describe the reused file -- pass clobber to "
                    "rebuild it.",
                    UserWarning,
                    stacklevel=2,
                )
            axis = reused_axis
            label = f"The reused CDR forcing {output_path}"
        # Before anything is written: a tracer axis the build cannot use fails fast.
        self._apply_cdr_tracer_axis(axis, label=label)
        cdr.to_yaml(yaml_path)

        if reuse:
            print(f"   ↪ Reusing existing file: {output_path}")
            paths = [str(output_path)]
        else:
            with mem_log("CDRForcing.save", enabled=self.verbose):
                paths = self._pio_finalize(cdr.save(self._pio_mangle(output_path)))

        # Normalize output paths to absolute strings so downstream template
        # settings can reliably embed full file locations.
        normalized_paths: list[str] = []
        if isinstance(paths, (list, tuple)):
            raw_paths = list(paths)
        else:
            raw_paths = [paths]
        for raw_path in raw_paths:
            path_obj = Path(str(raw_path))
            if not path_obj.is_absolute():
                path_obj = output_path.parent / path_obj
            normalized_paths.append(str(path_obj.resolve()))
        paths = normalized_paths

        # Append Resources directly to ucla_roms_blueprint_elements.cdr_forcing
        cdr_dataset = _require_element(
            self.ucla_roms_blueprint_elements.cdr_forcing, "cdr_forcing"
        )
        for path in paths:
            resource = Resource(location=path, partitioned=False)
            cdr_dataset.data.append(resource)

        if "cppdefs" not in self._settings_compile_time:
            self._settings_compile_time["cppdefs"] = {}
        self._settings_compile_time["cppdefs"]["cdr_forcing"] = True
        # always set this to cdr.nc per conventions; c-star will symlink to the real path in the blueprint
        if "cdr_frc" not in self._settings_run_time:
            self._settings_run_time["cdr_frc"] = {}
        self._settings_run_time["cdr_frc"]["cdr_file"] = "cdr.nc"
        self._settings_run_time["cdr_frc"]["cdr_source"] = True
        self._settings_run_time["cdr_frc"]["ncdr_parm"] = ncdr_parm
        self._settings_run_time["cdr_frc"]["forcing_parameterized"] = True
        self._settings_run_time["cdr_frc"]["cdr_volume"] = cdr_volume
        # cdr_output.do_cdr_output is owned by configure_build's CDR net (see above).

    @register_input(
        name="forcing.carbonate_sensitivity",
        order=85,
        label="Staging carbonate sensitivity forcing",
    )
    def _stage_carbonate_sensitivity(
        self,
        key: str = "forcing.carbonate_sensitivity",
        files: Iterable[UserProvidedFile] = (),
        **kwargs,
    ):
        """Verify, check and stage the user-supplied carbonate sensitivity files.

        Each file must carry every variable in ``CARBONATE_SENSITIVITY_VARIABLES``
        (all problems across all files are reported together, before anything is
        copied). A file that is already staged (and ``clobber`` is off) is reused:
        the copy ROMS will read is the one checked. Each is staged as a copy under
        its basename (converted to CDF-5 under ParallelIO) and listed, unpartitioned,
        in ``forcing.carbonate_sensitivity`` of the emitted blueprint.
        """
        files = list(files)
        sources = [verify_user_file(f, label="carbonate sensitivity") for f in files]
        destinations = carbonate_sensitivity_destinations(self.input_data_dir, files)
        reuse = [self._should_reuse_existing_output(dest) for dest in destinations]

        problems: list[str] = []
        for source, dest, reused in zip(sources, destinations, reuse, strict=True):
            path = dest if reused else source
            if missing := missing_carbonate_sensitivity_variables(path):
                problems.append(f"{path}: missing {', '.join(missing)}")
        if problems:
            raise ValueError(
                "carbonate sensitivity files lack variables a CDR-LiTE build reads "
                f"({', '.join(CARBONATE_SENSITIVITY_VARIABLES)}):\n- "
                + "\n- ".join(problems)
                + f"\n{CARBONATE_SENSITIVITY_REMEDY}"
            )

        dataset = _require_element(
            _require_element(
                self.ucla_roms_blueprint_elements.forcing, "forcing"
            ).carbonate_sensitivity,
            "forcing.carbonate_sensitivity",
        )
        for source, dest, reused in zip(sources, destinations, reuse, strict=True):
            if reused:
                print(f"   ↪ Reusing existing file: {dest}")
            else:
                stage_user_netcdf(
                    source, dest, use_pio=self.use_pio, label="carbonate sensitivity"
                )
            dataset.data.append(Resource(location=str(dest), partitioned=False))

    @register_input(
        name="forcing.corrections", order=90, label="Generating corrections forcing"
    )
    def _generate_corrections(self, key: str = "corrections", **kwargs):
        """Generate corrections forcing (not implemented)."""
        raise NotImplementedError(
            "Corrections forcing generation is not yet implemented."
        )

    def _partition_files(self, **kwargs):
        """
        Partition whole input files across tiles using roms_tools.partition_netcdf.

        Uses the paths stored in `ucla_roms_blueprint_elements` to build the list of whole-field files,
        and records the partitioned paths in the Resource objects.

        Always writes NETCDF4 (roms-tools' default) regardless of ``use_pio``: the
        executor never passes ``partition_files=True`` alongside PIO today, so the
        two don't co-occur. If that changes, tile outputs would need the same
        ``_pio_mangle``/``_pio_finalize`` nccopy treatment as the whole-field saves.
        """
        if (
            self.partitioning.auto_tiling
            or self.partitioning.n_procs_x is None
            or self.partitioning.n_procs_y is None
        ):
            # Unreachable in practice: auto_tiling requires use_pio, and PIO
            # skips file partitioning entirely (see the docstring above). Guard
            # on auto_tiling itself (not just None n_procs -- C-Star's
            # PartitioningParameterSet allows both set together) rather than
            # letting roms_tools.partition_netcdf split files into a fixed
            # layout ROMS would ignore, or raise a TypeError on None.
            raise ValueError(
                "Cannot partition input files: auto_tiling is on or "
                "partitioning.n_procs_x/n_procs_y are not set (the tiling is "
                "chosen at runtime, which is incompatible with file "
                "partitioning)."
            )
        input_args = dict(
            np_eta=self.partitioning.n_procs_y,
            np_xi=self.partitioning.n_procs_x,
            output_dir=self.input_data_dir,
            include_coarse_dims=self.include_coarse_dims,
        )

        for function_key, _ in self.input_list:
            name = function_key
            dataset = None

            # Get the appropriate dataset from ucla_roms_blueprint_elements
            if name == "grid":
                dataset = self.ucla_roms_blueprint_elements.grid
            elif name == "initial_conditions":
                dataset = self.ucla_roms_blueprint_elements.initial_conditions
            elif name.startswith("forcing."):
                # Extract subkey from "forcing.surface" -> "surface"
                subkey = name.split(".", 1)[1]
                if self.ucla_roms_blueprint_elements.forcing is not None:
                    dataset = getattr(
                        self.ucla_roms_blueprint_elements.forcing, subkey, None
                    )
            elif name == "cdr_forcing":
                dataset = self.ucla_roms_blueprint_elements.cdr_forcing

            if dataset is None or not dataset.data:
                print(f"⚠️  Skipping {name} because it is empty")
                continue

            # Partition each Resource in the dataset
            # We need to collect new resources because partitioning creates multiple files
            new_resources = []
            for resource in dataset.data:
                if resource.location is None:
                    new_resources.append(resource)
                    continue
                partitioned_paths = rt.partition_netcdf(resource.location, **input_args)
                # partition_netcdf returns a list of paths (one per partition)
                # Create a Resource for each partitioned file
                if isinstance(partitioned_paths, list):
                    for partitioned_path in partitioned_paths:
                        resource_dict = resource.model_dump()
                        resource_dict["location"] = partitioned_path
                        resource_dict["partitioned"] = True
                        new_resources.append(Resource(**resource_dict))
                else:
                    # If it returns a single path (shouldn't happen, but handle it)
                    resource_dict = resource.model_dump()
                    resource_dict["location"] = partitioned_paths
                    resource_dict["partitioned"] = True
                    new_resources.append(Resource(**resource_dict))
            # Replace all resources in the dataset with the new partitioned resources
            dataset.data = new_resources
