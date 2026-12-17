"""
Processing engine: ingest a :class:`ForgeBlueprint` and run the heavy work
(``generate_inputs`` + ``configure_build``) on *this* machine.

This is the counterpart to the resolver (``forge_blueprint_resolve``). It runs
on the user's machine of choice, where the **host** (machine config + data paths) is
resolved from :mod:`cstar.applications.forge.config` — nothing host-specific is read from the
config file. The reviewed, host-independent ``ForgeBlueprint`` provides everything else.

Strategy (see ``docs/dev-notes/forge-blueprint-inventory.md`` §3): the existing
``ForgeExecutor`` already performs host resolution, grid building, input
generation, and namelist/cppdefs writing. So processing:

1. reconstructs a ``ForgeExecutor`` from the config's atomic inputs (identity,
   run window, grid kwargs, boundaries, partitioning, CDR) — the builder resolves
   the host and the artifact-derived values (``s_coord``, file paths, ``run_output_dir``,
   ``output_root_name``) itself;
2. runs ``ensure_source_data`` → ``generate_inputs``;
3. **overlays the reviewed ``model_settings``** from the config onto the builder via
   ``configure_build(compile_time_settings=…, run_time_settings=…)`` — so any edits a
   user made to the config (physics/output/cppdefs/timestep) win over the builder's
   re-derived defaults, while the processing-filled sections (grid/initial/forcing/
   s_coord/title/output_root_name, which the config deliberately omits) come from the
   builder.

The result is the usual blueprint + NetCDF inputs + ``namelist.nml`` + ``cppdefs.opt``,
ready for ``cstar blueprint run``.
"""

from __future__ import annotations

import copy
import logging
import os
import warnings
from collections.abc import Callable, Iterable, Mapping
from typing import (
    TYPE_CHECKING,
    Any,
    Protocol,
    runtime_checkable,
)

from cstar.applications.forge.blueprint import (
    GPU_TILING_KEYS,
    CoarseGridMode,
    Code,
    ForgeBlueprint,
    NestedChild,
    SurfaceType,
    compile_time_templates_problem,
    emitted_provenance,
)
from cstar.applications.forge.file_system import ForgeFileSystemManager
from cstar.applications.forge.host import HostPaths
from cstar.applications.forge.namelist_model import (
    RunTimeSettingsV0_12_0,
    check_cdr_releases,
    check_forcing_coverage,
    check_gpu_settings,
    check_marbl_bgc_inputs,
    namelist_ref_for_application,
    run_time_settings_for_ref,
    validate_run_time_sections,
)
from cstar.applications.forge.stack import blueprint_pin_check
from cstar.applications.forge.user_files import user_file_paths
from cstar.applications.ucla_roms_gpu.models import APP_NAME as GPU_APP_NAME
from cstar.applications.ucla_roms_gpu.models import (
    GPU_EXTRACT_CHILDREN_MAX,
)
from cstar.base.env import ENV_CSTAR_RUNID
from cstar.base.exceptions import CstarExpectationFailed, InvalidForgeBlueprintError
from cstar.roms.namelist import (
    long_child_name_problems,
    per_child_value,
    release_ref_for_remote,
)
from cstar.roms.outputs import DEFAULT_CHILD_NAME

if TYPE_CHECKING:
    from pathlib import Path


@runtime_checkable
class ForgeBlueprintExecutor(Protocol):
    """The execution surface that :func:`process_forge_blueprint` drives.

    This is the seam between the host-independent ``ForgeBlueprint`` and whatever
    actually generates inputs / configures the build on the run machine. Today
    ``cstar.applications.forge.executor.ForgeExecutor`` satisfies it; when the engine moves into
    C-Star as an application, that app provides its own implementation and the only
    change here is the default factory.

    (``runtime_checkable`` so ``process_forge_blueprint`` can assert an executor exposes
    these methods — name presence only; signatures are duck-typed.)
    """

    def ensure_source_data(self, *args: Any, **kwargs: Any) -> Any: ...

    def generate_inputs(self, *args: Any, **kwargs: Any) -> Any: ...

    def configure_build(self, *args: Any, **kwargs: Any) -> Any: ...

    def path_ucla_roms_blueprint(self, *args: Any, **kwargs: Any) -> Any: ...


# A factory maps a host-independent ForgeBlueprint + the injected host + a verbose flag to
# a ready-to-run executor. The forge default builds a ForgeExecutor; a C-Star app would
# provide its own.
ExecutorFactory = Callable[
    [ForgeBlueprint, HostPaths | None, bool], ForgeBlueprintExecutor
]

logger = logging.getLogger(__name__)

# Sections the config omits because they are filled at processing time; listed here
# only for documentation/clarity (the overlay never touches them).
PROCESSING_FILLED_SECTIONS = (
    "grid",
    "initial",
    "forcing",
    "s_coord",
    "title",
    "output_root_name",
)

# Leaf keys that ``generate_inputs`` (in ``input_generator.py``) derives from the
# *actual* generated forcing/tidal objects — never from ``ForgeBlueprint.model_settings``.
# The resolver never computes real values for these: it leaves them at
# whatever the ModelSpec's disabled placeholder says (``river_frc``/``cdr_frc``/
# ``cdr_output``) or at a merely *declared*, not actually-generated, value (``tides``'
# ``ntides`` from a tidal item, if the item set one). Unlike ``PROCESSING_FILLED_SECTIONS``,
# these sections DO exist in ``model_settings`` (so ``configure_build``'s strict merge
# finds them and deep-merges into them) and carry some fields with real, reviewable
# ModelSpec defaults (e.g. ``cdr_frc.relocate_to_wet_pts``) — so only the specific
# generation-derived leaves are excluded from the overlay, not the whole section.
#
# Without this exclusion, ``configure_build``'s overlay (which applies the *entire*
# stored ``model_settings`` snapshot on top of whatever ``generate_inputs`` just derived)
# silently reverts a correctly-generated river/CDR configuration back to "disabled" and
# can restore a stale tidal constituent count — see docs/dev-notes/forge-blueprint-parameter-audit.md
# §3a for the full trace, and ``tests/test_forge_blueprint.py::TestForgeBlueprintEngine
# ::test_split_model_settings_excludes_generation_derived_leaves`` /
# ``test_configure_build_does_not_clobber_generated_river_and_tidal_settings`` for the
# regression coverage.
#
# ``param.nt_cdr_oae``/``param.nt_cdr_dor`` are read off the generated CDR
# forcing's tracer axis (``cdr_tracer_counts``), so under ``bgc_mode: cdr_lite``
# the resolver's stored zeros must not revert them. (``param.nt_passive`` is
# user-owned: generation checks it against the file instead of overwriting it.)
# The "upscaled" CDR mode generates no CDR forcing, so its counts are user-stated
# instead; they reach the build through ``resolved_settings`` (the base this
# overlay applies to), which the exclusion leaves alone.
#
# ``cdr_output.do_cdr_output`` is deliberately NOT listed: it is a user setting
# and must survive the overlay. ``ForgeExecutor.configure_build`` asserts it True
# for an active CDR mode under MARBL (``check_cdr_forcing_mode``); without MARBL
# the CDR release runs with it left off, since cdr_output needs MARBL. Likewise
# ``cdr_lite_output.do_cdr_lite_output``, which ``configure_build`` forces on under
# ``bgc_mode: cdr_lite``.
#
# The grid step also writes values read off the grids and the partitioning it built
# (``param`` sizes and tiles, the child's vertical coordinates and extraction period
# in ``extract_data``, the ``cppdefs.obc_*`` switches), and each surface step writes
# ``interp_frc`` from whether roms-tools put that file on the coarse grid. Those
# leaves carry, in place of ``None``, the blueprint field that controls them. Their stored values are
# replaced like the rest, and an explicit override (``build_forge_blueprint``'s
# ``run_time_overrides``/``compile_time_overrides``, recorded with the wizard's in
# ``composition.overrides``) that contradicts the value is refused by
# :func:`check_derived_overrides`: before generation when the blueprint alone fixes
# the value (:func:`known_derived_values`), else in ``configure_build``. A leaf
# mapped to ``None`` is replaced without that check: a CDR-lite ``"upscaled"`` run
# states ``param.nt_cdr_*`` through overrides on purpose.
#
# A leaf a run does not write (``np_xi``/``np_eta`` under ``auto_tiling``,
# ``bgc.interp_frc`` without a BGC surface item, ``extract_data`` without a child)
# keeps its stored value: the executor starts from the same snapshot
# (``resolved_settings``), so leaving the leaf out of the overlay changes nothing.
_COARSE_GRID_MODE = "forcing.surface[].coarse_grid_mode"
# A parent's child grid_kwargs key -> the extract_data leaf it fills. The resolver
# requires all four: roms-tools fills a missing one from defaults it keeps private.
CHILD_VERTICAL_KWARGS: dict[str, str] = {
    "N": "n_chd",
    "theta_s": "theta_s_chd",
    "theta_b": "theta_b_chd",
    "hc": "hc_chd",
}
# section -> {leaf: the blueprint field that controls it, or None}. ``cppdefs``
# is the compile-time section; every other one is a namelist section.
GENERATION_DERIVED_LEAF_KEYS: dict[str, dict[str, str | None]] = {
    "river_frc": dict.fromkeys(
        (
            "river_source",
            "analytical",
            "nriv",
            "rvol_vname",
            "rvol_tname",
            "rtrc_vname",
            "rtrc_tname",
        )
    ),
    "cdr_frc": dict.fromkeys(
        (
            "cdr_source",
            "cdr_file",
            "ncdr_parm",
            "forcing_parameterized",
            "cdr_volume",
        )
    ),
    "param": {
        "nt_cdr_oae": None,
        "nt_cdr_dor": None,
        "llm": "domain.grid_kwargs.nx (or the grid file)",
        "mmm": "domain.grid_kwargs.ny (or the grid file)",
        "n": "domain.grid_kwargs.N (or the grid file)",
        "np_xi": "domain.partitioning.n_procs_x",
        "np_eta": "domain.partitioning.n_procs_y",
    },
    # Only ntides is genuinely generation-derived (the real tidal-constituent count
    # is only known once TPXO data is actually extracted). bry_tides/pot_tides/
    # ana_tides are static booleans -- the resolver/model_settings is their single
    # official source (e.g. a child grid forces bry_tides=False there).
    "tides": {"ntides": None},
    "blk_frc": {"interp_frc": _COARSE_GRID_MODE},
    "bgc": {"interp_frc": _COARSE_GRID_MODE},
    "extract_data": {
        **{
            leaf: f"domain.children.<name>.grid_kwargs.{kwarg}"
            for kwarg, leaf in CHILD_VERTICAL_KWARGS.items()
        },
        "extract_file": "domain.children",
        "extract_root_name": "domain.children",
        "extract_period": "domain.nest_period",
    },
    "cppdefs": {
        f"obc_{side}": f"domain.open_boundaries.{side}"
        for side in ("west", "east", "north", "south")
    },
}


def known_derived_values(cfg: ForgeBlueprint) -> dict[str, dict[str, Any]]:
    """The checked ``GENERATION_DERIVED_LEAF_KEYS`` values generation will write
    that the blueprint alone already fixes, as ``{section: {leaf: value}}``.

    Left out: the grid sizes when a grid file supplies the grid, the tiles under
    ``auto_tiling`` (ROMS picks them; the namelist carries placeholders),
    ``interp_frc`` when every surface item says ``coarse_grid_mode: auto``
    (roms-tools decides from the source and grid resolution), and a child's
    ``obc_*`` (set from its grid after alignment to the parent).
    """
    domain = cfg.domain
    known: dict[str, dict[str, Any]] = {
        "cppdefs": {}
        if domain.is_child
        else {
            f"obc_{side}": bool(getattr(domain.open_boundaries, side))
            for side in ("west", "east", "north", "south")
        },
        "param": {},
        "extract_data": {},
    }
    for leaf, kwarg in (("llm", "nx"), ("mmm", "ny"), ("n", "N")):
        if kwarg in domain.grid_kwargs:
            known["param"][leaf] = domain.grid_kwargs[kwarg]
    part = domain.partitioning
    if not part.auto_tiling:
        for leaf, value in (("np_xi", part.n_procs_x), ("np_eta", part.n_procs_y)):
            if value is not None:
                known["param"][leaf] = value
    children = list(domain.children.values())
    if names := list(domain.children):
        known["extract_data"]["extract_root_name"] = per_child_value(names)
    for kwarg, leaf in CHILD_VERTICAL_KWARGS.items():
        if children and all(kwarg in child.grid_kwargs for child in children):
            values = [child.grid_kwargs[kwarg] for child in children]
            known["extract_data"][leaf] = per_child_value(values)
    if domain.is_parent:
        known["extract_data"]["extract_period"] = domain.nest_period
    # Every surface step must agree on interp_frc (the generator refuses a mix), so
    # one item with an explicit mode fixes the value for all of them: "always"
    # writes the file on the coarse grid, "never" on the model grid. A BGC item
    # writes bgc.interp_frc (the resolver refuses one without MARBL), any other
    # blk_frc.interp_frc.
    modes = {item.coarse_grid_mode for item in cfg.forcing.surface} - {
        CoarseGridMode.AUTO
    }
    if len(modes) == 1:
        coarse = modes.pop() == CoarseGridMode.ALWAYS
        for item in cfg.forcing.surface:
            section = "bgc" if item.type == SurfaceType.BGC else "blk_frc"
            known.setdefault(section, {})["interp_frc"] = coarse
    return known


def check_derived_overrides(overrides: dict[str, Any], derived: dict[str, Any]) -> None:
    """Refuse an explicit override of a checked ``GENERATION_DERIVED_LEAF_KEYS``
    leaf that contradicts the value generation writes.

    ``overrides`` and ``derived`` (the values generation writes) are nested
    ``{section: {leaf: value}}`` mappings with ``cppdefs`` as one of their
    sections; a leaf missing from ``derived`` is not checked. Raises
    ``ValueError`` listing each conflict with the blueprint field that controls
    it.
    """
    problems = []
    for section, leaves in GENERATION_DERIVED_LEAF_KEYS.items():
        stated, generated = overrides.get(section), derived.get(section)
        if not isinstance(stated, dict) or not isinstance(generated, dict):
            continue
        for leaf, controlled_by in leaves.items():
            if controlled_by is None or leaf not in stated or leaf not in generated:
                continue
            if stated[leaf] != generated[leaf]:
                problems.append(
                    f"{section}.{leaf} is overridden to {stated[leaf]!r}, but the "
                    f"generated inputs need {generated[leaf]!r}; it is set by "
                    f"{controlled_by}. Change that field instead and remove the "
                    "override."
                )
    if problems:
        raise ValueError(
            "Overrides contradict values Forge derives from the generated inputs:\n  "
            + "\n  ".join(problems)
        )


def sources_to_forcing_override(cfg: ForgeBlueprint) -> dict[str, Any]:
    """Convert cfg.forcing to the forcing_override dict for RomsInputGenerator.

    Always returns a dict with a ``forcing`` key, mirroring the ModelSpec inputs
    block. ``initial_conditions`` is included too unless ``cfg.forcing.initial_conditions``
    is ``None`` (a child domain with no explicit IC -- state comes from the parent's
    nesting extraction instead), in which case the key is omitted entirely.
    ``cfg.forcing`` is fully resolved by the resolver (from the model default or an
    authored/edited selection), so the executor always drives input generation from
    this dict and never reads ``model_spec.inputs``.
    """

    def _src(spec) -> dict[str, Any]:
        d: dict[str, Any] = {"name": spec.name, "climatology": spec.climatology}
        if spec.glorys_layout:
            d["glorys_layout"] = spec.glorys_layout
        if spec.time_resolution:
            d["time_resolution"] = spec.time_resolution
        if spec.path:
            d["path"] = spec.path
        if spec.constants:
            d["constants"] = spec.constants
        # roms-tools' own source-dict keys are "method"/"equation" (see
        # roms_tools.setup.esper.estimate_bgc_fields); esper_method/esper_equation
        # are namespaced on SourceSpec since it's shared by every source type.
        if spec.esper_method:
            d["method"] = spec.esper_method
        if spec.esper_equation:
            d["equation"] = spec.esper_equation
        # Only the switch travels here; input_generator._resolve_source_block turns it
        # into roms-tools' mapping with the staged WOA23 file's path.
        if spec.esper_salinity_conditioning:
            d["salinity_conditioning"] = True
        return d

    def _item(item) -> dict[str, Any]:
        # mode="json" coerces enum-typed fields (SurfaceType, CoarseGridMode, …) to their
        # string values. Plain model_dump() would leave them as enum *instances*, which
        # then leak into output filenames (f"{key}-{type}") and into roms-tools' SafeDumper
        # (which cannot represent a Forge enum) → the "cannot represent an object" warning.
        # Dates are NOT carried here (injected later via `extra`), so json-coercion is safe.
        d = item.model_dump(exclude={"source", "blend"}, mode="json")
        d["source"] = _src(item.source)
        # Only surface items carry a blend; the generator builds the fallback from it.
        if (blend := getattr(item, "blend", None)) is not None:
            fallback = blend.fallback.model_dump(exclude={"source"}, mode="json")
            fallback["source"] = _src(blend.fallback.source)
            d["blend"] = {
                **blend.model_dump(exclude={"fallback"}, mode="json"),
                "fallback": fallback,
            }
        return {k: v for k, v in d.items() if v is not None}

    def _bgc_section(spec) -> dict[str, Any]:
        # Mirror _item, but this section carries `bgc_sources` (a list of
        # source+use_vars+bgc_interpolation_method items, each needing its own
        # _src conversion) rather than a single nested SourceSpec. Shared by
        # InitialConditions and BoundaryForcing, which have this identical shape.
        # Forwarding the typed fields (bgc_interpolation_method, allow_flex_time,
        # groom/groom_settings -- the last two only off roms-tools' defaults: the
        # model excludes groom=True and an empty groom_settings from the dump) and
        # the options passthrough here is what lets authored/UI choices
        # actually reach input_generator — previously only source/bgc_source were
        # propagated, so any other field set in the wizard was silently dropped
        # on the ForgeBlueprint path.
        d = spec.model_dump(exclude={"source", "bgc_sources"}, mode="json")
        d["source"] = _src(spec.source)
        if spec.bgc_sources:
            # Introspect BgcSourceItem's own fields (via model_dump) rather than
            # hand-listing them: a hand-written dict silently DROPS any field
            # added to the model later -- that is how `serialize_dask` first
            # went missing here, so the per-source write-scheduler flag never
            # reached input_generator._bgc_serialize_flags in production even though
            # the resolver had already introspected+carried it faithfully.
            d["bgc_sources"] = [
                {
                    **bs.model_dump(mode="json", exclude={"source"}, exclude_none=True),
                    "source": _src(bs.source),
                }
                for bs in spec.bgc_sources
            ]
        return {k: v for k, v in d.items() if v is not None}

    f = cfg.forcing

    forc: dict[str, Any] = {}
    if f.boundary is not None:
        forc["boundary"] = _bgc_section(f.boundary)
    for cat, items in [
        ("surface", f.surface),
        ("tidal", f.tidal),
        ("river", f.river),
    ]:
        if items:
            forc[cat] = [_item(it) for it in items]

    out: dict[str, Any] = {"forcing": forc}
    # None only for a child domain with no explicit IC (state comes from the
    # parent's nesting extraction) -- omit the key entirely rather than
    # emitting a None/placeholder value.
    if f.initial_conditions is not None:
        out["initial_conditions"] = _bgc_section(f.initial_conditions)
    return out


def builds_marbl(code: Code, application: str) -> bool:
    """Whether a build from `code` for `application` includes the MARBL library.

    The ``ucla_roms`` build compiles the ``code.marbl`` repository; the
    ``ucla_roms_gpu`` build carries MARBL as a submodule of its own repository
    and lists none.
    """
    return code.marbl is not None or application == GPU_APP_NAME


def forge_blueprint_to_builder_kwargs(cfg: ForgeBlueprint) -> dict[str, Any]:
    """Map a ``ForgeBlueprint``'s atomic inputs to ``ForgeExecutor`` constructor kwargs.

    Host/machine/path values are intentionally NOT passed — the builder resolves
    those from :mod:`cstar.applications.forge.config` on the run host.
    """
    kwargs = dict(
        description=cfg.description,
        name=cfg.name,
        grid_name=cfg.domain.grid_name,
        grid_kwargs=dict(cfg.domain.grid_kwargs),
        topography_source=getattr(
            cfg.domain.topography_source, "value", cfg.domain.topography_source
        ),
        topography_path=cfg.domain.topography_path,
        open_boundaries=cfg.domain.open_boundaries.model_dump(),
        # PartitioningParameterSet.use_pio is validated against cppdefs at
        # ForgeExecutor construction time (auto_tiling requires use_pio) --
        # forge's own Partitioning model doesn't carry use_pio, so inject it
        # here from the reviewed model_settings' cppdefs section.
        # (The cstar PartitioningParameterSet forbids the GPU-only layout keys,
        # which travel on ``tiling``.)
        partitioning={
            **cfg.domain.partitioning.model_dump(exclude=set(GPU_TILING_KEYS)),
            "use_pio": cfg.use_pio,
        },
        emitted_application=cfg.emitted_application,
        tiling=cfg.tiling,
        start_time=cfg.run.start_date,
        end_time=cfg.run.end_date,
        # CDR now lives on the blueprint's own top-level `cdr` section (CdrSpec),
        # not under `forcing` -- see forge_blueprint.CdrSpec. cdr_mode drives the
        # executor's upscaled-vs-generated-vs-custom-file branching; cdr_forcing/
        # cdr_forcing_file are mirrors of cdr_forcing/grid_file: top-level builder
        # kwargs (not routed through sources_to_forcing_override, which only ever
        # carries initial_conditions/surface/boundary/tidal/river) -- the
        # UserProvidedFile object is passed straight through, same as
        # domain.grid_file below.
        cdr_mode=cfg.cdr.mode,
        cdr_forcing=cfg.cdr.cdr_forcing,
        cdr_forcing_file=cfg.cdr.cdr_forcing_file,
        carbonate_sensitivity=cfg.carbonate_sensitivity,
        forcing_override=sources_to_forcing_override(cfg),
        forcing=cfg.forcing,
        model_reference_date=cfg.run.model_reference_date,
        source_dataset_keys=list(cfg.datasets),
        resolved_datasets={
            name: rd.model_dump() for name, rd in cfg.forcing.resolved_datasets.items()
        },
        resolved_settings=copy.deepcopy(cfg.model_settings),
        code_spec=cfg.code,
        grid_file=cfg.domain.grid_file,
        children=dict(cfg.domain.children),
        nest_period=cfg.domain.nest_period,
    )
    if cfg.domain.grid_kwargs_parent is not None:
        kwargs["grid_kwargs_parent"] = dict(cfg.domain.grid_kwargs_parent)
    return kwargs


def split_model_settings(cfg: ForgeBlueprint) -> tuple[dict[str, Any], dict[str, Any]]:
    """Split the flat ``model_settings`` into (run_time_overrides, compile_time_overrides).

    ``cppdefs`` is the only compile-time section; everything else is a namelist
    (run-time) section. These are passed to ``configure_build`` as overrides so the
    reviewed config wins over the builder's re-derived defaults.

    Excludes the leaf keys in ``GENERATION_DERIVED_LEAF_KEYS`` from both overlays:
    those are only ever meaningfully known once ``generate_inputs`` has run
    against the real forcing data, so the stored (pre-generation) snapshot must not
    overwrite them. See ``GENERATION_DERIVED_LEAF_KEYS`` for why.
    """
    run_overrides = {k: copy.deepcopy(v) for k, v in cfg.model_settings.items()}
    cppdefs = run_overrides.pop("cppdefs", None)
    compile_overrides = (
        {"cppdefs": copy.deepcopy(cppdefs)} if cppdefs is not None else {}
    )
    for section, leaf_keys in GENERATION_DERIVED_LEAF_KEYS.items():
        sub = (compile_overrides if section == "cppdefs" else run_overrides).get(
            section
        )
        if isinstance(sub, dict):
            for key in leaf_keys:
                sub.pop(key, None)
    return run_overrides, compile_overrides


def verify_content_hash(cfg: ForgeBlueprint) -> str | None:
    """If the config carries a recorded integrity hash and it no longer matches the
    recomputed hash of the results-affecting data, return a warning message (the file
    appears hand-edited since write-out); otherwise None.

    A thin delegate to :meth:`ForgeBlueprint.integrity_problem`.
    """
    return cfg.integrity_problem()


def _roms_tools_pin_problems(cfg: ForgeBlueprint) -> list[str]:
    """Return the problem with ``cfg``'s roms-tools pin as a list: empty or one message."""
    problem = blueprint_pin_check(cfg).problem(cfg.name)
    return [problem] if problem else []


def nested_children_problems(
    children: Mapping[str, NestedChild],
    *,
    application: str,
    roms_ref: str | None,
    use_pio: bool,
) -> list[str]:
    """The problems with a parent's named child grids, before any input is built.

    The one owner of every child rule, called by the resolver and by
    :func:`blueprint_problems`. ucla-roms before 0.12.0 reads one child, named
    ``DEFAULT_CHILD_NAME``; without PIO every child shares ``N``; without PIO,
    ucla-roms before 0.17.1 cuts names over 12 characters short; and the
    experimental GPU model (roms-marbl-gpu) reads at most
    ``GPU_EXTRACT_CHILDREN_MAX`` child.

    Parameters
    ----------
    children : Mapping[str, NestedChild]
        The children by name.
    application : str
        The emitted application (``ucla_roms`` or ``ucla_roms_gpu``).
    roms_ref : str or None
        The ucla-roms ref whose namelist tier the build reads.
    use_pio : bool
        Whether the build uses ParallelIO.

    Returns
    -------
    list[str]
        One message per problem; empty when the children are acceptable.
    """
    with warnings.catch_warnings():
        # A non-semver pin warns on every schema selection; this probe is internal.
        warnings.simplefilter("ignore", UserWarning)
        settings_cls = run_time_settings_for_ref(roms_ref)
    problems: list[str] = []
    if not issubclass(settings_cls, RunTimeSettingsV0_12_0) and list(children) not in (
        [],
        [DEFAULT_CHILD_NAME],
    ):
        problems.append(
            f"children {', '.join(children)}: ucla-roms before 0.12.0 reads one "
            f"child, named {DEFAULT_CHILD_NAME!r}"
        )
    # A saved blueprint's child may leave N to roms-tools' default, which is not
    # known before the child grid is built; compare the ones the blueprint states.
    sizes = {
        name: child.grid_kwargs["N"]
        for name, child in children.items()
        if "N" in child.grid_kwargs
    }
    if not use_pio and len(set(sizes.values())) > 1:
        problems.append(
            f"children have different N ({sizes}): without PIO ucla-roms needs the "
            "same N for all of them"
        )
    is_gpu = application == GPU_APP_NAME
    if is_gpu and len(children) > GPU_EXTRACT_CHILDREN_MAX:
        problems.append(
            f"children {', '.join(children)}: the experimental GPU model "
            f"(roms-marbl-gpu) reads {GPU_EXTRACT_CHILDREN_MAX} child"
        )
    # roms-marbl-gpu writes fixed dimension names, so only ucla-roms cuts them.
    if not use_pio and not is_gpu:
        problems += long_child_name_problems(children, roms_ref)
    return problems


def blueprint_problems(cfg: ForgeBlueprint) -> list[str]:
    """The settings problems that refuse ``cfg`` before any source data is staged.

    The first problem is a ``code.roms_tools`` pin the installed roms-tools does not
    satisfy (:func:`~cstar.applications.forge.stack.blueprint_pin_check`); it is
    listed even when a later check cannot run. Then validates ``model_settings``
    against the run-time schema of the pinned ucla-roms release and requires
    ``code.templates_compile_time`` where that release reads
    ``cppdefs.opt`` (:func:`~cstar.applications.forge.blueprint.compile_time_templates_problem`),
    then runs :func:`check_forcing_coverage`, :func:`check_marbl_bgc_inputs`,
    :func:`check_cdr_releases` and :func:`check_derived_overrides`, and the child
    rules of :func:`nested_children_problems`. Each reads only
    the blueprint; the checks that need source data or the grid run later, during
    generation. A commit-hash ``code.roms`` pin is first resolved to its release tag
    (:func:`~cstar.roms.namelist.release_ref_for_remote`, a treeless clone of
    ``code.roms.location``), as the ucla_roms step resolves it.

    ``process_forge_blueprint`` raises :class:`InvalidForgeBlueprintError` on these,
    and ``cstar blueprint check`` reports them.

    Returns
    -------
    list[str]
        One message per problem; empty when the blueprint can be processed.
    """
    problems = _roms_tools_pin_problems(cfg)
    pin = cfg.code.roms.commit or cfg.code.roms.branch
    if pin:
        pin = release_ref_for_remote(cfg.code.roms.location, pin)
    try:
        roms_ref = namelist_ref_for_application(cfg.emitted_application, pin)
    except ValueError as exc:  # a roms-marbl-gpu release Forge does not emit for
        return [*problems, str(exc)]
    settings_problems = validate_run_time_sections(
        cfg.model_settings, roms_ref=roms_ref, application=cfg.emitted_application
    )
    problems += settings_problems
    if cfg.emitted_application == GPU_APP_NAME and not settings_problems:
        # What roms-marbl-gpu stops on, as the resolver refuses it.
        try:
            check_gpu_settings(
                {"cppdefs": {}, **cfg.model_settings},
                run_time_settings_for_ref(roms_ref),
                pin,
            )
        except ValueError as exc:
            problems.append(str(exc))
    # Loading already refused a release tag; a commit hash is decided here, once
    # it is resolved to its release.
    if templates_problem := compile_time_templates_problem(
        cfg.code.templates_compile_time, pin, cfg.emitted_application
    ):
        problems.append(templates_problem)
    try:
        check_forcing_coverage(
            cfg.forcing,
            cppdefs=cfg.model_settings.get("cppdefs") or {},
            marbl_code=builds_marbl(cfg.code, cfg.emitted_application),
            open_boundaries=cfg.domain.open_boundaries.model_dump(),
            is_child=cfg.domain.is_child,
        )
        check_marbl_bgc_inputs(
            cfg.forcing,
            open_boundaries=cfg.domain.open_boundaries.model_dump(),
            is_child=cfg.domain.is_child,
            marbl=(cfg.model_settings.get("cppdefs") or {}).get("marbl", False),
            roms_ref=roms_ref,
        )
    except ValueError as exc:
        problems.append(str(exc))
    try:
        check_cdr_releases(
            cfg.cdr.cdr_forcing,
            start_date=cfg.run.start_date,
            end_date=cfg.run.end_date,
            time_interpolation=(cfg.model_settings.get("cdr_frc") or {}).get(
                "time_interpolation"
            ),
        )
    except ValueError as exc:
        problems.append(str(exc))
    try:
        check_derived_overrides(cfg.composition.overrides, known_derived_values(cfg))
    except ValueError as exc:
        problems.append(str(exc))
    problems += nested_children_problems(
        cfg.domain.children,
        application=cfg.emitted_application,
        roms_ref=roms_ref,
        use_pio=cfg.use_pio,
    )
    return problems


def _default_executor_factory(
    cfg: ForgeBlueprint, host: HostPaths | None = None, verbose: bool = False
) -> ForgeBlueprintExecutor:
    """Forge's default executor: a ``ForgeExecutor`` built from the config's
    atomic inputs + the injected host. Imported lazily so the lightweight bits above
    (settings split) stay importable without the full forge stack.
    """
    from cstar.applications.forge.executor import ForgeExecutor

    return ForgeExecutor.from_forge_blueprint(cfg, host=host, verbose=verbose)


def process_forge_blueprint(
    spec: ForgeBlueprint | str | Path,
    *,
    host: HostPaths | None = None,
    ensure_data: bool = True,
    generate: bool = True,
    configure: bool = True,
    clobber: bool = False,
    use_dask: bool = True,
    dask_num_workers: int = 8,
    serialize_dask_write: bool | None = None,
    subchunk: bool = True,
    validate: bool = True,
    executor_factory: ExecutorFactory | None = None,
    only_inputs: Iterable[str] | None = None,
    verbose: bool = False,
) -> ForgeBlueprintExecutor:
    """Process a ``ForgeBlueprint`` (object or path to a YAML file).

    Drives a :class:`ForgeBlueprintExecutor` through ``ensure_source_data`` →
    ``generate_inputs`` → ``configure_build`` (the reviewed ``model_settings`` overlaid
    via the last, and the emitted blueprint's provenance handed to it: see
    :func:`~cstar.applications.forge.blueprint.emitted_provenance`).

    Returns the executor (``ForgeExecutor`` by default), so callers can reach
    ``.path_ucla_roms_blueprint()``.

    Parameters
    ----------
    host :
        The resolved ``HostPaths`` (data dirs + machine identity), *injected* by the
        caller — this module does not resolve the host itself, so it carries no
        ``cstar.applications.forge.config`` dependency and relocates cleanly into C-Star. Forge's
        entry points (``cstar.applications.forge.runtime``) supply it via ``config.resolve_host()``;
        C-Star will supply its own. Used here for logging and to record
        ``host.working_dir`` in the emitted blueprint's
        ``provenance.generated_by.working_dir``; the executor resolves its own
        paths. When ``None``, the host line is not logged and no working directory
        is recorded.
    validate :
        If True (default), fail fast: raise :class:`InvalidForgeBlueprintError`
        naming every :func:`blueprint_problems` problem *before* any
        downloads/generation. If False, only a ``code.roms_tools`` pin the installed
        roms-tools does not satisfy still refuses.
    executor_factory :
        Maps the ``ForgeBlueprint`` to an executor; defaults to the forge
        ``ForgeExecutor``. Injectable for tests and for the eventual C-Star app
        (which supplies its own executor for the same ``ForgeBlueprint`` blueprint).
    only_inputs :
        One-off subset mode: category names (see
        ``input_generator.resolve_input_selection`` for the accepted aliases —
        ``grid``, ``initial_conditions``/``ic``, ``surface``, ``boundary``/``bry``,
        ``tidal``/``tides``, ``river``, ``cdr``) to generate, skipping the rest.
        Validated up front (before ``ensure_source_data``) so a typo fails fast. The
        ``grid`` step always runs regardless of selection (every other input depends
        on the in-memory grid object). When set, ``configure`` is forced to ``False``
        — a partial input set would only produce an incomplete, misleading
        downstream blueprint; ``persist()`` (which writes ``B_{name}.yaml``) only
        runs inside ``configure_build``, so a subset run can never overwrite an
        existing complete blueprint. Re-run without ``only_inputs`` later to
        generate the remaining inputs (existing ones are reused, per the normal
        skip-existing logic) and emit the blueprint.
    dask_num_workers :
        Cap on dask's default threaded-scheduler worker count during input
        generation, to avoid thread oversubscription (each worker's own
        BLAS/numba call is, in turn, capped to its own share of the remaining
        cores) on high-core HPC nodes. Only applied when ``use_dask`` is True.
        Default 8.
    serialize_dask_write :
        Forwarded to every IC/boundary ``.save()`` call as ``serialize_dask=``
        (see :func:`roms_tools.utils.save_datasets`). Default ``None`` resolves
        to the ordinary concurrent write for every source (PyESPER protects
        itself). Pass ``True`` to force the serialized, one-task-at-a-time
        write everywhere -- a manual low-memory / troubleshooting tool. Only
        applied when ``use_dask`` is True.
    subchunk :
        Just-in-time build a kerchunk-subchunked reference for multi-file
        GLORYS sources (see ``glorys_subchunk.py``) and read from it instead
        of the raw per-day files. Default True; pass False (CLI:
        ``--no-subchunk``) to read the raw files directly.
    verbose :
        Enable verbose diagnostics: timestamped logging throughout the executor,
        ``verbose=True`` forwarded to the roms-tools calls that support it (Grid,
        align_grids, make_nesting_info), and timing/memory instrumentation around
        every roms-tools constructor and ``.save()``. Threaded into the executor
        at construction time (via ``executor_factory``), since Grid/align_grids
        run during executor init. Default False; has no effect on emitted
        blueprint/settings content.
    """
    cfg = spec if isinstance(spec, ForgeBlueprint) else ForgeBlueprint.from_yaml(spec)

    integrity = verify_content_hash(cfg)
    if integrity:
        logger.warning(integrity)

    for warning in blueprint_pin_check(cfg).warnings(cfg.name):
        logger.warning(warning)
    problems = blueprint_problems(cfg) if validate else _roms_tools_pin_problems(cfg)
    if problems:
        raise InvalidForgeBlueprintError(problems)

    if clobber and (only_inputs is not None or not generate or not configure):
        raise CstarExpectationFailed(
            "--clobber empties the whole Forge step directory and cannot be "
            "combined with --only-inputs, --no-generate or --no-configure, "
            "which would not recreate what it deletes."
        )
    # Without a host there is no step directory to empty; the executor's own
    # clobber still disables reuse. The clear is refused here, before any work,
    # but only done once the executor is built and the source data is staged, so
    # a failure in either leaves the step as it was.
    step_dir = None
    user_files: set[Path] = set()
    if clobber and host is not None:
        step_dir = ForgeFileSystemManager(host.working_dir)
        user_files = user_file_paths(cfg)
        step_dir.refuse_clear(user_files)

    resolved_only = None
    if only_inputs is not None:
        from cstar.applications.forge.input_generator import resolve_input_selection

        resolved_only = resolve_input_selection(only_inputs)
        if configure:
            logger.warning(
                "only_inputs=%s given: skipping configure_build (a subset of "
                "inputs cannot produce a complete blueprint). Re-run without "
                "only_inputs once the desired inputs exist to generate the rest "
                "and emit the blueprint.",
                sorted(resolved_only),
            )
        configure = False

    if host is not None:
        logger.info("Resolved host:\n%s", host.summary(casename=cfg.casename))

    factory = executor_factory or _default_executor_factory
    executor = factory(cfg, host, verbose)
    if not isinstance(executor, ForgeBlueprintExecutor):
        raise TypeError(
            f"executor_factory returned {type(executor).__name__}, which does not "
            "implement the ForgeBlueprintExecutor interface (ensure_source_data / "
            "generate_inputs / configure_build / path_ucla_roms_blueprint)."
        )

    if ensure_data:
        executor.ensure_source_data()
    if step_dir is not None:
        step_dir.clear(user_files)
    if generate:
        executor.generate_inputs(
            clobber=clobber,
            use_dask=use_dask,
            dask_num_workers=dask_num_workers,
            serialize_dask_write=serialize_dask_write,
            subchunk=subchunk,
            only=resolved_only,
        )
    if configure:
        run_overrides, compile_overrides = split_model_settings(cfg)
        # The run id reaches a workplan step's process only through the inherited
        # CSTAR_RUNID (as cstar/orchestration/transforms.py reads it); it is empty
        # for a standalone run.
        provenance = emitted_provenance(
            cfg,
            run_id=os.getenv(ENV_CSTAR_RUNID, ""),
            working_dir=str(host.working_dir) if host is not None else "",
        )
        executor.configure_build(
            compile_time_settings=compile_overrides,
            run_time_settings=run_overrides,
            provenance=provenance,
            explicit_overrides=cfg.composition.overrides,
        )
    return executor
