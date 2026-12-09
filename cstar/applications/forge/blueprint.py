"""
``ForgeBlueprint``: the single authoritative, fully-resolved input to processing — the
forge application's blueprint. It is fully wired into ``ForgeExecutor`` (see
``cstar.applications.forge.executor.ForgeExecutor.from_forge_blueprint`` and
``cstar.applications.forge.engine.process_forge_blueprint``), split into two phases
(see ``docs/developers/forge_internals.rst``):

1. **Collection / curation** — assemble every option from its source (constructor
   args, the ModelSpec, and the *pure* derived values), validate it, and write one
   reviewable ``forge_blueprint.yaml`` (``cstar.applications.forge.resolve.build_forge_blueprint``).
2. **Processing** — ingest that file on any machine and run the heavy work
   (``generate_inputs`` + ``configure_build``).

``ForgeBlueprint`` is the contract between the two phases: plain, validated data with
**no** ``rt.Grid`` objects, **no** source downloads, and **no** file I/O.

``ForgeBlueprint`` subclasses ``cstar.orchestration.models.Blueprint`` (see
``cstar/applications/hello_world.py`` for the minimal shape of this contract), which is
what makes forge a real C-Star application: ``cstar.applications.forge.app.ForgeRunner`` +
``ForgeApplication`` (a built-in application, registered when C-Star imports the
``cstar.applications.forge`` package) let C-Star's own entrypoint (``cstar blueprint run``) discover
and drive it directly.

Single governing principle
--------------------------
The config stores ONLY host-independent, single-source-of-truth inputs. Anything
mechanically derivable is computed at **processing** time, never stored:

* **Host/machine** — the machine tag, account, queues, ``pes_per_node``, the
  source-data cache and the catalog are resolved at processing time from
  ``cstar.applications.forge.config`` on the machine that runs the work. The per-run
  output root is the blueprint's ``effective_working_dir`` (or a ``--working-dir``
  override), so ``run_output_dir`` and the namelist ``output_root_name`` are derived
  at processing time too.
* **Naming** — the canonical ``name`` is a user-editable atomic input (required by the
  ``Blueprint`` base), defaulting to a derived value
  (``{model_name}_{grid_name}_{n_procs}procs``) computed once by the resolver.
  ``casename``, the namelist ``title``, ``output_root_name``, and ``run_output_dir`` are
  deterministic functions of ``name`` + the run dates and are exposed as computed
  properties / helpers — never stored as independent values.
* **Artifacts** — ``s_coord`` (theta_s/theta_b/tcline, read from the generated grid
  file) and all file paths (grid / initial / forcing) are processing outputs and
  belong in the resulting blueprint, not here.

What IS stored: curated inputs (grid kwargs, partitioning, sources, code/template
pins) and the model settings — including the *pure-derived* numerics (timestep,
ntimes, v_sponge, param dims, obc flags) which carry scientific review value and may
be hand-edited before processing. Fixed implementation details (e.g. the ``cdr.nc`` /
``nesting.nc`` filenames, ``nrrec``, the tide flags set during generation) are NOT
stored — they are deterministic and set by the processing step.

Forward-migration of on-disk ``forge_blueprint.yaml`` data across
``forge_blueprint_version`` bumps lives in ``cstar.applications.forge.migration``, not
here — kept separate so that importing this module (the schema itself) for
validation-only uses stays light; see ``ForgeBlueprint._migrate_and_clean``, which
imports it lazily.

"""

from __future__ import annotations

import logging
import math
import re
import warnings
from collections import Counter
from datetime import UTC, datetime, time
from enum import StrEnum
from pathlib import Path
from typing import TYPE_CHECKING, Any, Final, Literal, Self, get_args

import yaml
from packaging.version import InvalidVersion, Version
from pydantic import (
    BaseModel,
    ConfigDict,
    Field,
    NonNegativeInt,
    PositiveInt,
    SerializerFunctionWrapHandler,
    field_validator,
    model_serializer,
    model_validator,
)

from cstar.applications.forge.source_registry import (
    DERIVED_BGC_SOURCES,
    UNSTAGED_DATASETS,
    dataset_key_for_source,
    map_source_to_dataset_key,
    resolve_source,
)
from cstar.base.digest import digest_scheme, short_digest
from cstar.base.gitutils import require_codebase_url
from cstar.base.provenance import package_version, package_versions, system_name
from cstar.orchestration.models import (
    Blueprint,
    BlueprintIdentity,
    CatalogSpecRef,
    ComputeNeeds,
    GeneratedBy,
    Provenance,
    SpecSelection,
)
from cstar.orchestration.serialization import read_blueprint_raw
from cstar.system.migration import for_writing

logger = logging.getLogger(__name__)

if TYPE_CHECKING:
    from collections.abc import Iterator, Sequence

    from cstar.applications.ucla_roms_gpu.models import TilingParameterSet
    from cstar.orchestration.models import CatalogSpecKind


def _package_version(package_name: str) -> str | None:
    """Best-effort installed version of ``package_name``, or ``None`` if it isn't
    installed (see :func:`cstar.base.provenance.package_version`). Never raises.
    """
    return package_version(package_name)


def _installed_version(package_name: str) -> str | None:
    """``name==version`` for ``package_name``, or ``None`` if it isn't installed.
    Backs the run-log version banner (``cstar.applications.forge.runtime``); the
    versions a blueprint records come from :func:`generation_versions`.
    """
    version = _package_version(package_name)
    return None if version is None else f"{package_name}=={version}"


def generation_versions() -> dict[str, str]:
    """The installed versions of the packages that shape forge output, keyed by
    package name (``{"cstar-ocean": "0.16.0", "roms-tools": "3.2.1"}``) -- the value
    of ``GeneratedBy.versions``. A package that isn't installed is left out.
    """
    return package_versions()


def _system_name() -> str:
    """The C-Star system this process runs on, or ``""`` when it can't be named.

    Best effort: the name is informational metadata in ``generated_by``, never
    configuration, so a host C-Star cannot identify must not stop a blueprint from
    being stamped.
    """
    return system_name()


def new_generated_by(
    tool: str, *, run_id: str = "", working_dir: str = ""
) -> GeneratedBy:
    """A `GeneratedBy` for an event of ``tool`` happening now, on this system.

    Fills ``system`` and ``versions`` from the running environment (see
    :func:`generation_versions`); ``GeneratedBy`` mints the ``id`` itself. Pass
    ``run_id`` and ``working_dir`` when a workplan step is the producer. Call this
    wherever a forge-side producer (the wizard, the engine) records itself, so
    every record carries the same fields.
    """
    return GeneratedBy(
        tool=tool,
        system=_system_name(),
        versions=generation_versions(),
        run_id=run_id,
        working_dir=working_dir,
    )


# ===========================================================================
# Enums for roms-tools constrained string parameters.
# Values mirror the validation logic in the installed roms-tools constructors
# (SurfaceForcing._input_checks, BoundaryForcing._input_checks, etc.).
# These should eventually move into roms-tools itself.
# ===========================================================================


class SurfaceType(StrEnum):
    """Accepted values for ``SurfaceForcing.type``."""

    PHYSICS = "physics"  # wind, heat, freshwater fluxes (ERA5)
    BGC = "bgc"  # pCO₂ / iron deposition (UNIFIED, CESM_REGRIDDED, MBL_co2)
    RESTORING = "restoring"  # SSS restoring (WOA, UNIFIED, GLORYS)


class CoarseGridMode(StrEnum):
    """Accepted values for ``SurfaceForcing.coarse_grid_mode``."""

    AUTO = "auto"  # coarsen only when source is coarser than ROMS grid (default)
    ALWAYS = "always"  # always interpolate onto a factor-2 coarsened grid
    NEVER = "never"  # always use the full-resolution source


class BlendProfile(StrEnum):
    """Accepted values for roms-tools' ``blend_surface_forcing(blend_profile=...)``."""

    SMOOTHSTEP = "smoothstep"  # zero slope at both ends of the feathered band
    LINEAR = "linear"  # constant slope across the band


class RestoringForce(StrEnum):
    """Variables accepted in ``SurfaceForcing.restoring_forces``."""

    SSS = "sss"  # sea-surface salinity restoring (WOA, UNIFIED or GLORYS)


class ClimatologyMode(StrEnum):
    """Accepted values for ``RiverForcing.convert_to_climatology``."""

    NEVER = "never"
    IF_ANY_MISSING = "if_any_missing"  # default: compute if any months absent
    ALWAYS = "always"


class BgcInterpMethod(StrEnum):
    """Accepted values for ``bgc_interpolation_method`` on ``InitialConditions``
    and ``BoundaryForcing`` (roms-tools >=4). Selects the vertical interpolation
    used for BGC tracers.
    """

    DEPTH = "depth"  # default: linear interpolation in depth
    DENSITY = "density"  # linear interpolation in potential-density (isopycnal) space
    DENSITY_MLD = "density_mld"  # mixed-layer-depth-anchored density interpolation


class Prefill(StrEnum):
    """Accepted values for ``prefill`` on ``SurfaceForcing``, ``BoundaryForcing``,
    ``TidalForcing``, and ``InitialConditions`` (roms-tools >=4): how to fill NaN
    (land/void) cells in the *source* before regridding. ``None`` (the default,
    expressed as an absent field) applies no source prefill.
    """

    LATERAL_FILL_2D = "2d_lateral_fill"  # legacy AMG Poisson fill (smoothest, slow)
    INVERSE_DIST = "inverse_dist"  # xESMF inverse-distance source fill
    NEAREST_S2D = "nearest_s2d"  # xESMF nearest-source fill
    NEAREST_NEIGHBOR = (
        "nearest_neighbor"  # cheap scipy distance-transform fill (no xESMF)
    )


class RegridMethod(StrEnum):
    """Accepted values for ``regrid_method`` on ``SurfaceForcing``,
    ``BoundaryForcing``, ``TidalForcing``, and ``InitialConditions`` (roms-tools
    >=4): the horizontal regrid engine, chosen independently of ``prefill``.
    """

    AUTO = "auto"  # xESMF if installed, else scipy (default when unset)
    XESMF = "xesmf"  # force xESMF (raises if absent)
    SCIPY = "scipy"  # force scipy interp (byte-reproducible with prefill)


class ExtrapMethod(StrEnum):
    """Accepted values for ``extrap_method`` on ``SurfaceForcing``,
    ``BoundaryForcing``, ``TidalForcing``, and ``InitialConditions`` (roms-tools
    >=4): xESMF destination extrapolation on the default (prefill=None) path.
    Ignored when ``prefill`` is set.
    """

    INVERSE_DIST = "inverse_dist"  # inverse-distance-weighted (effective default)
    NEAREST_S2D = "nearest_s2d"  # single nearest source point


class FillValues(StrEnum):
    """Accepted values for ``VolumeRelease.fill_values``."""

    AUTO = "auto"  # fill missing tracer concentrations with dataset defaults
    ZERO = "zero"  # fill missing tracer concentrations with zero


# --- Valid source names per object + type -----------------------------------
# Mirrors the dataset-registry dicts / if-elif chains in the installed roms-tools.


class PhysicsSurfaceSource(StrEnum):
    """Source names accepted by SurfaceForcing when type='physics'."""

    ERA5 = "ERA5"
    CONUS404 = "CONUS404"  # regional (contiguous US), streamed; curvilinear grid


# These sources cover only part of the globe, so their product is NaN outside the
# source's footprint, and they can't be a blend fallback.
REGIONAL_PHYSICS_SURFACE_SOURCES: frozenset[str] = frozenset(
    {PhysicsSurfaceSource.CONUS404.value}
)


class BgcSurfaceSource(StrEnum):
    """Source names accepted by SurfaceForcing when type='bgc'."""

    UNIFIED = "UNIFIED"
    CESM_REGRIDDED = "CESM_REGRIDDED"
    MBL_CO2 = "MBL_co2"


class RestoringSurfaceSource(StrEnum):
    """Source names accepted by SurfaceForcing when type='restoring'."""

    WOA = "WOA"
    UNIFIED = "UNIFIED"
    GLORYS = "GLORYS"


class PhysicsBoundarySource(StrEnum):
    """Source names accepted by BoundaryForcing when type='physics'."""

    GLORYS = "GLORYS"


class BgcBoundarySource(StrEnum):
    """Source names accepted by BoundaryForcing when type='bgc'."""

    UNIFIED = "UNIFIED"
    CESM_REGRIDDED = "CESM_REGRIDDED"
    GLODAP = "GLODAP"
    # WOA23 1-deg gridded BGC: NO3/PO4/SiO3/O2 only, so pair it with a DIC/ALK/Fe
    # source. Named WOA_BGC rather than WOA because the restoring SSS source already
    # owns the bare "WOA" name and stages a different file set; ROMS_TOOLS_SOURCE_NAME
    # renames this back to "WOA" for roms-tools, which has only the one WOA BGC source.
    WOA_BGC = "WOA_BGC"
    CONSTANTS = (
        "constants"  # depth-invariant constant value(s); see SourceSpec.constants
    )
    ESPER = "ESPER"  # derived from physics T/S via PyESPER; see SourceSpec.esper_*


class InitialConditionsSource(StrEnum):
    """Source names accepted by InitialConditions (physics)."""

    GLORYS = "GLORYS"


class BgcInitialConditionsSource(StrEnum):
    """Source names accepted by InitialConditions (bgc_sources[].source)."""

    UNIFIED = "UNIFIED"
    CESM_REGRIDDED = "CESM_REGRIDDED"
    GLODAP = "GLODAP"
    # WOA23 1-deg gridded BGC: NO3/PO4/SiO3/O2 only, so pair it with a DIC/ALK/Fe
    # source. Named WOA_BGC rather than WOA because the restoring SSS source already
    # owns the bare "WOA" name and stages a different file set; ROMS_TOOLS_SOURCE_NAME
    # renames this back to "WOA" for roms-tools, which has only the one WOA BGC source.
    WOA_BGC = "WOA_BGC"
    CONSTANTS = (
        "constants"  # depth-invariant constant value(s); see SourceSpec.constants
    )
    ESPER = "ESPER"  # derived from physics T/S via PyESPER; see SourceSpec.esper_*


class TidalSource(StrEnum):
    """Source names accepted by TidalForcing."""

    TPXO = "TPXO"


class RiverSource(StrEnum):
    """Source names accepted by RiverForcing."""

    DAI = "DAI"
    GLOFAS = "GLOFAS"
    CUSTOM_FILE = "CUSTOM_FILE"  # user-supplied pre-made river forcing netCDF


class RiverBgcSource(StrEnum):
    """Source names accepted by RiverForcing's ``bgc_source`` (river biogeochemistry)."""

    CONSTANTS = "CONSTANTS"
    RIVR2O = "RIVR2O"


class RiverTemperatureSource(StrEnum):
    """Source names accepted by RiverForcing's ``surface_forcing_source`` (the
    air-temperature dataset river temperature is sampled from). roms-tools
    currently accepts only ERA5.
    """

    ERA5 = "ERA5"


class TopographySource(StrEnum):
    """Source names accepted by Grid (without a custom path)."""

    ETOPO5 = "ETOPO5"
    SRTM15 = "SRTM15"
    EMOD = "EMOD"


# Top-level sections EXCLUDED from the integrity hash on top of the Blueprint-base
# metadata (``BLUEPRINT_METADATA_FIELDS``, provenance -- where the hash lives --
# among them; see ``Blueprint._hashed_content``): the forge schema version and
# composition (labels/provenance, not results-affecting). Everything else (run,
# domain, sources, model_settings, code) is hashed.
_HASH_EXCLUDE = frozenset({"forge_blueprint_version", "composition"})
# Note: "properties" is no longer a top-level ForgeBlueprint field (removed); n_tracers
# and marbl are derived from model_settings at processing time.

# Bumped only on a BREAKING schema change. Additive fields (with defaults) are
# backward-compatible — old files still load — so they do NOT bump this. ``from_yaml``
# rejects files declaring a *newer* version than this build understands.
#
# v3 (2026-07): ``identity`` dropped ``model_name``/``grid_name``/``ensemble_id`` in
# favor of a single user-editable ``name``; ``grid_name`` moved onto ``domain`` (it is
# results-affecting -- SourceDatasets keys cache filenames off it -- so it belongs in the
# hashed section, not the excluded ``identity`` block). ``from_yaml`` migrates v2 files.
# v4 (2026-07): ``ForgeBlueprint`` became a ``cstar.orchestration.models.Blueprint``
# subclass, which requires top-level ``name``/``description`` fields; the ``identity``
# sub-model is gone, flattened onto the blueprint directly. Migration folded into a
# ``model_validator(mode="before")`` so it fires on every entry point (C-Star's own
# ``deserialize``/``model_validate`` included), not just ``from_yaml``.
# v5 (2026-08): ``model_settings.cdr_output.do_cdr`` renamed ``do_cdr_output`` to
# match the ROMS namelist key directly (CDR output became independently
# user-controllable, decoupled from CDR forcing -- see ``forge_blueprint_resolve``'s
# CDR-output consistency block).
# v6 (2026-08): user-provided input files. New optional ``UserProvidedFile``-typed
# fields -- ``domain.grid_file``, ``forcing.river[*].custom_file``,
# ``forcing.cdr_forcing_file`` -- let a user supply a pre-made netCDF instead of
# having Forge generate it. All additive (default ``None``); no migration beyond
# the version bump is needed for existing v5 files.
# v7 (2026-08): CDR overhaul. All CDR-forcing config moves out of ``forcing``
# into a new top-level ``cdr`` section (``CdrSpec``, with 5 modes -- see its
# docstring); ``forcing.cdr_forcing``/``forcing.cdr_forcing_file`` are gone.
# ``composition.cdr`` (a ``SpecRef``) records CDR's own catalog provenance,
# independent of ``composition.forcing``. Migration moves the two old
# ``forcing`` leaves onto ``cdr``, inferring ``mode`` from which one (if
# either) was populated.
# v8 (2026-09): ``forcing.initial_conditions.bgc_source`` (singular) replaced by
# ``bgc_sources`` (a list of ``BgcSourceItem``), mirroring how boundary/surface
# forcing already support multiple sources -- lets initial conditions combine
# multiple BGC datasets (e.g. UNIFIED + GLODAP + a constants source), each
# down-selected via ``use_vars`` and completed by ``BGCMarbl().process_bgc_fields()``.
# Also within v8 (never released, so no separate bump/migration needed):
# ``forcing.boundary`` changed from a flat, ``type``-discriminated
# ``list[BoundaryForcingItem]`` to a singular ``BoundaryForcing`` section (``source``
# + ``bgc_sources: list[BgcSourceItem]``), mirroring ``InitialConditions`` exactly --
# both sections now build on the same roms-tools wrapper API.
# NOTE: this change was numbered v6, then v7, on its branch; main released a
# different v6 (user-provided files) and v7 (CDR overhaul) first, so it is v8.
# v9 (2026-10): ``working_dir`` is optional and a saved blueprint omits it; the
# run then goes under C-Star's default for the application and name
# (``Blueprint.effective_working_dir``). Migration drops a ``working_dir`` that
# is one of Forge's old home-rooted defaults and keeps any other value as written.
# v10 (2026-10): ucla-roms 0.9.0 renamed CDR_TRACER to CDR_LITE; Forge's
# ``model_settings.cdr_tracer_output`` section is now ``cdr_lite_output`` (its
# ``do_cdr_tracer_output`` flag ``do_cdr_lite_output``) for every ucla-roms
# release, and ``cdr_lite`` (``cdr_online_carbonate_sensitivity``) is new.
# Migration renames the section and flag. The same bump: ``provenance`` builds on the ``Blueprint`` base's provenance block
# (``ForgeProvenance``): the producing event is recorded in ``generated_by`` (tool,
# id, system, package versions), re-stamped by ``ForgeBlueprint.stamp_provenance``
# whenever the content hash changes or none is recorded yet; ``cstar_version``/
# ``roms_tools_version`` are legacy and no longer stamped. This is an explicit
# exception to the "additive fields don't bump" rule above: newly saved files carry
# ``provenance.generated_by``, which v9 builds reject as an unknown key, so the bump
# makes an older install say "upgrade cstar-ocean" instead; and ``composition``
# spec names are plain strings (``name: null`` becomes ``""``, applied on every load).
# v11 (2026-11): ``model_settings.pio_settings.pio_stride`` may be null: one PIO I/O
# task per node, with C-Star setting the stride at launch. Nothing to migrate. This is
# an explicit exception to the "additive fields don't bump" rule above: a v10 build
# rejects null, so the bump makes it say "upgrade cstar-ocean" instead of failing
# validation.
# v12 (2026-12): ``code.templates_compile_time`` is optional: the resolver leaves it
# out of a blueprint whose ucla-roms pin reads no ``cppdefs.opt`` (0.17.0 and later,
# or a branch), and one pinned to a release that reads ``cppdefs.opt`` still needs
# it (:func:`roms_pin_reads_cppdefs_opt`). In the same version, ``emitted_application``
# and ``domain.partitioning.nodes``/``writers_per_node`` are new and optional (the
# experimental ``ucla_roms_gpu`` target); a file writes them only for a GPU
# blueprint. Nothing to migrate. The same exception as v11: a v11 build requires the
# template field and rejects the new keys, so the bump makes it say "upgrade
# cstar-ocean".
# v13 (2026-12): ``code.roms_tools`` (:class:`PackagePin`) is new and optional: the exact
# roms-tools version the blueprint's Forge inputs were checked with. A mismatch with the
# installed roms-tools stops the run (see ``cstar.applications.forge.stack``); a file
# writes the key only when it is pinned. Nothing to migrate: an unpinned file stays
# unpinned. The same exception as v11: a v12 build rejects the new key, so the bump
# makes it say "upgrade cstar-ocean".
FORGE_BLUEPRINT_VERSION = 13

EmittedApplication = Literal["ucla_roms", "ucla_roms_gpu"]
"""The C-Star application whose blueprint a Forge run emits. ``ucla_roms_gpu``
(roms-marbl-gpu) is experimental."""

DEFAULT_EMITTED_APPLICATION: Final[EmittedApplication] = "ucla_roms"
"""The application a ModelSpec or ForgeBlueprint that names none runs with; a saved
file leaves the key out while it has this value."""

GPU_TILING_KEYS: Final = ("nodes", "writers_per_node")
"""The ``Partitioning`` fields only a ``ucla_roms_gpu`` blueprint has: its emitted
``tiling``'s ``nodes`` and ``writers_per_node``. C-Star's CPU partitioning and a
DomainSpec have neither."""

# Identifies the C-Star application that CONSUMES this blueprint — i.e. the "forge"
# application (this processing engine), whose blueprint IS the ForgeBlueprint. Do not confuse
# with the downstream ucla_roms application (whose blueprint this run *emits*). Stable
# across schema/field iteration; used by C-Star to route the blueprint to its application.
DEFAULT_APPLICATION = "forge"


# The description a ForgeBlueprint file without one gets, and the one every
# wizard-authored blueprint carried before the resolver derived a description
# (``cstar.applications.forge.resolve.default_blueprint_description``). The wizard
# reads a loaded file that carries it as having no description of its own.
PLACEHOLDER_DESCRIPTION = "Generated blueprint"


def emitted_blueprint_filename(name: str) -> str:
    """Return the file name of the ``ucla_roms`` blueprint a forge run named
    ``name`` emits.
    """
    return f"B_{name}.yaml"


def emitted_blueprint_description(name: str, description: str) -> str:
    """Return the ``description`` of the ``ucla_roms`` blueprint a forge run emits
    from the forge blueprint ``name``, whose own description is ``description``.
    """
    return (
        "UCLA-ROMS blueprint generated by the forge application, based on the "
        f'Forge blueprint "{name}", with the following description: {description}'
    )


def producer_ref(blueprint: ForgeBlueprint) -> BlueprintIdentity:
    """Return the reference to ``blueprint`` that the ``ucla_roms`` blueprint
    emitted by a forge run of it records as its producer.

    Use this wherever a forge-emitted blueprint names its producer, so every
    record of the producer agrees.
    """
    return BlueprintIdentity.of(blueprint)


# The catalog spec kind each ``Composition`` entry records, in the order an
# emitted blueprint lists them.
_COMPOSITION_SPEC_KINDS: dict[str, CatalogSpecKind] = {
    "model": "ModelSpec",
    "domain": "DomainSpec",
    "forcing": "ForcingSpec",
    "cdr": "CdrSpec",
    "output": "OutputSpec",
}


def composition_refs(composition: Composition) -> list[CatalogSpecRef]:
    """Return a reference to each catalog spec ``composition`` records by name.

    A spec with no name was authored from scratch, so has nothing to reference.
    """
    return [
        CatalogSpecRef(kind=kind, **spec.model_dump())
        for field, kind in _COMPOSITION_SPEC_KINDS.items()
        if (spec := getattr(composition, field)).name
    ]


def emitted_provenance(
    blueprint: ForgeBlueprint, *, run_id: str = "", working_dir: str = ""
) -> Provenance:
    """Return the provenance of the ``ucla_roms`` blueprint a forge run of
    ``blueprint`` emits.

    The single place an emitted blueprint's provenance is assembled. It records a
    forge event happening now (:func:`new_generated_by`, which takes ``run_id``
    and ``working_dir``), derived from ``blueprint`` itself (:func:`producer_ref`)
    and the catalog specs it was composed from (:func:`composition_refs`). The
    base :class:`~cstar.orchestration.models.Provenance`, not
    :class:`ForgeProvenance`: the emitted blueprint is a ``ucla_roms`` one.
    """
    return Provenance(
        generated_at=datetime.now(UTC),
        generated_by=new_generated_by(
            DEFAULT_APPLICATION, run_id=run_id, working_dir=working_dir
        ),
        derived_from=[
            producer_ref(blueprint),
            *composition_refs(blueprint.composition),
        ],
    )


_NAME_UNSAFE_RE = re.compile(r"[^A-Za-z0-9._-]+")
_NAME_RUN_RE = re.compile(r"[_.-]{2,}")


def sanitize_name(raw: str) -> str:
    """Normalize a free-form blueprint ``name`` into a filesystem/URL-safe token.

    Used for both user-supplied names (the wizard's editable Export field, a
    hand-edited YAML) and the resolver's derived default, so the two are
    idempotent with each other. The result feeds the default working directory,
    ``casename``, ``B_{name}.yaml``, and netCDF filename stems -- keep the charset
    conservative ([A-Za-z0-9._-]); anything else collapses to a single ``_``.
    """
    s = _NAME_UNSAFE_RE.sub("_", raw.strip())
    s = _NAME_RUN_RE.sub(lambda m: m.group(0)[0], s).strip("_.-")
    if not s:
        raise ValueError(f"name {raw!r} is empty after sanitization")
    return s


class _Section(BaseModel):
    # Strict by default: an unknown key is a bug in the resolver or a stale file.
    model_config = ConfigDict(extra="forbid")


class UserProvidedFile(_Section):
    """A user-supplied, pre-made netCDF used in place of one Forge would
    otherwise generate (grid / river forcing / CDR forcing -- see
    ``Domain.grid_file``, ``RiverForcingItem.custom_file``,
    ``CdrSpec.cdr_forcing_file``).

    ``location`` is a path on the machine that will run the executor -- it must
    exist there at processing time (a hard error if not: see
    ``cstar.applications.forge.user_files.verify_user_file``). It is host/transport, not
    results-affecting content, so it is excluded from :meth:`ForgeBlueprint.content_hash`.

    ``content_hash`` pins a digest of the file's structure and a bounded sample of its
    data (via ``cstar.base.digest.hash_netcdf_contents``) as it was
    when the blueprint was authored. It IS results-affecting and stays in the content hash;
    a mismatch at processing time is a warning (the file may have been
    legitimately regenerated), not an error.
    """

    location: str
    content_hash: str


# The vertical-coordinate keys roms-tools accepts alongside ``filename=`` when
# loading a grid from an existing netCDF (``rt.Grid(filename=..., theta_s=...,
# theta_b=..., hc=..., N=...)``) -- must be passed all-or-none.
_GRID_FILE_VERT_KEYS = ("theta_s", "theta_b", "hc", "N")

# rt.Grid keywords the executor passes itself, so a copy in a grid_kwargs dict (a
# DomainSpec or blueprint saved with ``verbose: true``) is ignored rather than
# passed twice: roms-tools' verbosity is a runtime diagnostic, set for every
# roms-tools call by the executor's ``verbose`` flag (``cstar forge run
# --verbose``), not part of the grid.
RUNTIME_GRID_KWARGS: frozenset[str] = frozenset({"verbose"})

CHILD_METADATA_KEY = "metadata"
"""The grid_kwargs key of a DomainSpec's ``metadata`` block (``prefix``,
``period``, ``include_bgc``): the domain's settings as somebody's nesting child, not
an ``rt.Grid`` keyword. A blueprint folds a child's block into
``Domain.metadata_child`` (:func:`split_child_nesting_metadata`); on this grid or
its parent the block is inert."""

# grid_kwargs keys that are not rt.Grid keywords at all.
_NESTING_GRID_KWARGS: frozenset[str] = frozenset({CHILD_METADATA_KEY})


def grid_build_kwargs(grid_kwargs: dict[str, Any]) -> dict[str, Any]:
    """``grid_kwargs`` less the keys that are Forge's rather than ``rt.Grid``'s
    (:data:`RUNTIME_GRID_KWARGS` and a nesting ``metadata`` block): the keywords
    for ``rt.Grid(**...)``. Every other key is kept, so a misspelt one still fails
    in ``rt.Grid``.
    """
    dropped = RUNTIME_GRID_KWARGS | _NESTING_GRID_KWARGS
    return {k: v for k, v in grid_kwargs.items() if k not in dropped}


def vert_kwargs_from_grid_kwargs(grid_kwargs: dict[str, Any]) -> dict[str, Any]:
    """Extract the ``theta_s``/``theta_b``/``hc``/``N`` subset of ``grid_kwargs``
    for use alongside a user-supplied ``Domain.grid_file``
    (``rt.Grid(filename=..., **vert_kwargs_from_grid_kwargs(grid_kwargs))``).

    roms-tools requires these four passed all-or-none alongside ``filename`` --
    raises a clear ``ValueError`` here (before ever calling roms-tools) if 1-3 of
    them (not 0 or 4) are present. Returns ``{}`` when none are present, so
    roms-tools reads them from the file's own attrs. For a file without them,
    roms-tools 5.4 and earlier fill in default vertical parameters, with a
    warning; a roms-tools with CWorthy-ocean/roms-tools#753 loads it with no
    vertical coordinate, which :func:`require_grid_file_vertical_coordinate`
    refuses.
    """
    present = {k: grid_kwargs[k] for k in _GRID_FILE_VERT_KEYS if k in grid_kwargs}
    if present and len(present) != len(_GRID_FILE_VERT_KEYS):
        missing = sorted(set(_GRID_FILE_VERT_KEYS) - present.keys())
        raise ValueError(
            "grid_file requires theta_s/theta_b/hc/N to be supplied all-or-none in "
            f"grid_kwargs (roms-tools' rule); missing {missing}, present "
            f"{sorted(present)}."
        )
    return present


def require_grid_file_vertical_coordinate(grid: Any, location: str | Path) -> None:
    """Refuse a grid loaded from ``Domain.grid_file`` that has no vertical
    coordinate.

    A roms-tools with CWorthy-ocean/roms-tools#753 loads a grid file without
    ``theta_s``/``theta_b``/``hc`` attrs, and without those keys passed
    alongside ``filename``, with ``N`` unset. roms-tools 5.4 and earlier fill
    in default vertical parameters instead, so with them this never fires.
    Forge needs ``N`` for the namelist and the vertical coordinate for every
    3-D input.

    Raises
    ------
    ValueError
        If ``grid.N`` is ``None``.
    """
    if grid.N is None:
        *rest, last = _GRID_FILE_VERT_KEYS
        raise ValueError(
            f"The grid file {location} has no vertical coordinate. Add "
            f"{', '.join(rest)} and {last} (all four) to the domain's grid_kwargs."
        )


# ===========================================================================
# Run window
# ===========================================================================
class RunWindow(_Section):
    start_date: datetime
    end_date: datetime
    model_reference_date: datetime = datetime(2000, 1, 1)
    """The ROMS model reference date (t=0). Passed to every rt object that accepts it
    (InitialConditions, SurfaceForcing, BoundaryForcing, TidalForcing, CDRForcing).
    Defaults to 2000-01-01, which is the roms-tools default. Must be midnight: the
    namelist's reference date holds no time of day."""

    @field_validator("model_reference_date")
    @classmethod
    def _reference_date_at_midnight(cls, value: datetime) -> datetime:
        """Refuse a time of day: every input would be re-based to it, while the
        namelist keeps only the date, and the run would stop before starting.
        """
        if value.time() != time(0):
            raise ValueError(
                f"model_reference_date {value.isoformat()} has a time of day; the "
                "ROMS namelist records only the date. Use midnight "
                f"({value.date().isoformat()}T00:00:00)."
            )
        return value


# ===========================================================================
# A. Grid / domain geometry (incl. partitioning — a host-independent
#    decomposition choice that belongs to the domain)
# ===========================================================================
def estimate_forge_cpus(nx: int, ny: int, n_levels: int) -> int:
    """Ballpark CPU count for a forge run (input generation) on a grid this size.

    Deliberately imprecise -- roughly one CPU per 150k grid cells
    (``nx * ny * N``), with a floor of 16 and no upper cap here. The forge run is
    a single process (``ForgeBlueprint.single_node``), so the real ceiling is one
    node's worth of CPUs on the target partition -- which only the launcher
    knows (C-Star clamps the request to the queue's CPUs per node at submit
    time). Calibration anchors: a toy domain (20x20x10) gets the 16 floor;
    hvalfjordur-0 (512x384x100, ~2.0e7 cells) lands near a 128-core node; an
    exceptionally large domain (1856x960x100, ~1.8e8 cells) asks for far more
    than any node has and is clamped to a full node.
    """
    cells = nx * ny * n_levels
    return max(16, math.ceil(cells / 150_000))


class OpenBoundaries(_Section):
    north: bool = False
    south: bool = False
    east: bool = False
    west: bool = False


class Partitioning(_Section):
    n_procs_x: int | None = None
    n_procs_y: int | None = None
    auto_tiling: bool = False
    """Let ROMS pick NP_XI/NP_ETA at runtime from the land mask (ucla-roms 0.5.0's
    MPI_MASKING cppdef), instead of the fixed n_procs_x/n_procs_y decomposition.
    Requires PARALLEL_IO (use_pio)."""
    n_cores: int | None = None
    """Total number of cores to use when ``auto_tiling`` selects the tiling layout.
    Forge policy (stricter than C-Star's): always required alongside
    ``auto_tiling`` -- n_procs_x/n_procs_y are never combined with auto_tiling."""
    nodes: PositiveInt | None = Field(default=None)
    """GPU only (``ucla_roms_gpu``): the ``tiling.nodes`` of the emitted blueprint.
    ``None`` takes ``TilingParameterSet``'s own default."""
    writers_per_node: NonNegativeInt | None = Field(default=None)
    """GPU only (``ucla_roms_gpu``): the ``tiling.writers_per_node`` of the emitted
    blueprint. ``None`` takes ``TilingParameterSet``'s own default."""

    @model_serializer(mode="wrap")
    def _omit_unset_gpu_tiling(
        self, handler: SerializerFunctionWrapHandler
    ) -> dict[str, Any]:
        """Leave ``nodes``/``writers_per_node`` out of every dump while unset, so the
        files, hashes and CPU consumers of a run that does not use them are unchanged.
        """
        data: dict[str, Any] = handler(self)
        for name in GPU_TILING_KEYS:
            if data.get(name) is None:
                data.pop(name, None)
        return data

    @model_validator(mode="after")
    def _validate_partitioning(self) -> Partitioning:
        violations: list[str] = []

        if not self.auto_tiling and (self.n_procs_x is None or self.n_procs_y is None):
            violations.append(
                "n_procs_x and n_procs_y are required unless auto_tiling is enabled"
            )

        if self.n_cores is not None and not self.auto_tiling:
            violations.append("n_cores is only accepted with auto_tiling")

        if self.auto_tiling and self.n_cores is None:
            violations.append("auto_tiling requires n_cores")

        if self.auto_tiling and (
            self.n_procs_x is not None or self.n_procs_y is not None
        ):
            violations.append(
                "n_procs_x/n_procs_y must not be set when auto_tiling is enabled"
            )

        if violations:
            raise ValueError("; ".join(violations))

        return self


NESTING_PERIOD_DEFAULT: float = 3600.0
"""roms-tools' ``make_nesting_info`` default ``period`` (seconds): the extraction
period of a child whose ``Domain.metadata_child`` states none."""

# The keys a nesting child's settings may carry, as roms-tools' make_nesting_info
# names them. A DomainSpec states them in its CHILD_METADATA_KEY block; a blueprint
# keeps only the period, in Domain.metadata_child (see
# split_child_nesting_metadata).
_NESTING_METADATA_KEYS: frozenset[str] = frozenset(
    {"period", "prefix", "include_bgc", "include_pressure_fluxes"}
)
# ucla-roms reads the variable prefix from the nesting file and refuses one with an
# "_"; Forge writes one child, so roms-tools' default is the only prefix it needs.
_NESTING_PREFIX = "child"


def split_child_nesting_metadata(
    grid_kwargs_child: dict[str, Any] | None,
    metadata_child: dict[str, Any] | None,
    include_pressure_fluxes: bool,
) -> tuple[dict[str, Any] | None, dict[str, Any] | None, bool]:
    """Fold a child's nesting settings into the blueprint's one place for each.

    Returns ``(grid_kwargs_child, metadata_child, include_pressure_fluxes)`` for a
    :class:`Domain`: ``grid_kwargs_child`` without the ``metadata`` block a
    DomainSpec carries, ``metadata_child`` holding only the extraction ``period``
    (``None`` when neither source states one), and the pressure-flux switch. The
    block and ``metadata_child`` are merged key by key, ``metadata_child`` winning
    (the wizard's period widget over a child preset's block).

    A merged ``include_pressure_fluxes: true`` turns the switch on (it never turns
    it off); ``include_bgc`` is dropped, since the executor follows the parent's
    ``bgc_mode``; ``prefix`` is dropped when it is roms-tools' default
    ``"child"``. A different prefix, a period that is not a finite positive
    number, or any other key raises ``ValueError``. Idempotent.
    """
    child = grid_kwargs_child
    block: dict[str, Any] = {}
    if isinstance(child, dict) and CHILD_METADATA_KEY in child:
        block = dict(child[CHILD_METADATA_KEY] or {})
        child = {k: v for k, v in child.items() if k != CHILD_METADATA_KEY}
    stated = dict(metadata_child or {})
    if "period" in block and "period" in stated and block["period"] != stated["period"]:
        logger.debug(
            "Nesting period: metadata_child's %r wins over grid_kwargs_child's "
            "metadata %r.",
            stated["period"],
            block["period"],
        )
    merged = {**block, **stated}
    problems = []
    if unknown := sorted(set(merged) - _NESTING_METADATA_KEYS):
        problems.append(
            f"unknown key(s) {', '.join(unknown)}; a child's nesting settings take "
            f"{', '.join(sorted(_NESTING_METADATA_KEYS))}"
        )
    if merged.get("prefix", _NESTING_PREFIX) != _NESTING_PREFIX:
        problems.append(
            f"prefix {merged['prefix']!r} is not supported; Forge writes one child "
            f"with roms-tools' default prefix {_NESTING_PREFIX!r}"
        )
    period = merged.get("period")
    if period is not None and (
        isinstance(period, bool)
        or not isinstance(period, int | float)
        or not math.isfinite(period)
        or period <= 0
    ):
        problems.append(
            f"period {period!r} must be a finite positive number of seconds"
        )
    if problems:
        raise ValueError("Nesting child settings: " + "; ".join(problems))
    if merged.get("include_pressure_fluxes"):
        include_pressure_fluxes = True
    return (
        child,
        {"period": period} if period is not None else None,
        include_pressure_fluxes,
    )


class Domain(_Section):
    """Grid construction inputs (kwargs only — the ``rt.Grid`` is built at processing time).

    ``grid_kwargs`` is the single source for grid geometry, including ``theta_s`` /
    ``theta_b`` / ``hc`` when provided; the namelist ``s_coord`` section is filled at
    processing from the generated grid rather than duplicated here.
    """

    grid_name: (
        str  # e.g. "test-tiny" -- results-affecting (SourceDatasets cache keys off it)
    )
    grid_kwargs: dict[str, Any]
    topography_source: TopographySource | str = TopographySource.ETOPO5
    # str fallback allows a custom path dict to be passed through grid_kwargs
    topography_path: str | None = None
    """Explicit path to a custom topography file. ``None`` (the default) means the
    executor derives it: staged from :class:`SourceDatasets` for non-ETOPO5 sources, or
    fetched by roms-tools itself for ETOPO5. Set this to point at a non-default file."""
    open_boundaries: OpenBoundaries
    partitioning: Partitioning
    grid_kwargs_parent: dict[str, Any] | None = None
    """roms-tools ``Grid`` kwargs of the coarser parent this grid is nested in.
    Besides the geometry keys, the dict may carry two Forge-level inputs that are
    NOT ``rt.Grid`` kwargs: ``topography_source`` (a :class:`TopographySource`
    name) and/or ``topography_path``. They override the domain-level
    ``topography_source``/``topography_path`` for the parent grid only -- a
    parent is rebuilt here so ``align_grids`` can blend this grid toward the
    parent's mask/bathymetry, so it must reproduce what the parent run was
    actually built with. Omit both to inherit the domain-level pair; give only
    ``topography_source`` to use that dataset at its default location (the
    domain-level *path* is then deliberately not inherited); give only
    ``topography_path`` to read the domain-level dataset from another file.
    See ``ForgeExecutor._nested_topography_pair``."""
    grid_kwargs_child: dict[str, Any] | None = None
    """roms-tools ``Grid`` kwargs of the finer child grid this domain extracts
    nesting data for. Accepts the same optional ``topography_source`` /
    ``topography_path`` overrides as ``grid_kwargs_parent``. A child DomainSpec's
    ``metadata`` block is folded into ``metadata_child`` and
    ``nesting_include_pressure_fluxes`` on validation (see
    :func:`split_child_nesting_metadata`), so it never stays here."""
    metadata_child: dict[str, Any] | None = None
    """The child's nesting settings: only ``period``, the extraction period in
    seconds (:data:`NESTING_PERIOD_DEFAULT` when unset). The one source for both the
    namelist's ``extract_data.extract_period`` and the period written to
    ``nesting.nc``; see :attr:`child_extract_period`."""
    nesting_include_pressure_fluxes: bool = False
    """Whether to include baroclinic pressure fluxes in the nesting extraction file
    (passed to make_nesting_info / make_edata as include_pressure_fluxes)."""
    v_sponge: float | None = None
    """Sponge-layer viscosity. A first-class, domain-owned property (mirrors
    ``open_boundaries``): the resolver derives it from grid spacing
    (``cstar.applications.forge.util.compute_v_sponge_from_grid``) when not explicitly
    supplied, and is the sole writer of both this field and the identical
    ``model_settings["v_sponge"]["v_sponge"]`` leaf -- the two must never diverge."""
    dt: float | None = None
    """Baroclinic timestep (seconds). A first-class, domain-owned property (mirrors
    ``v_sponge``): the resolver derives it from the CFL criterion
    (``cstar.applications.forge.util``, via a grid build) when not explicitly supplied, and
    is the sole writer of both this field and the identical
    ``model_settings["time_stepping"]["dt"]`` leaf -- the two must never diverge."""
    grid_file: UserProvidedFile | None = None
    """A user-supplied pre-made grid netCDF, used in place of generating one from
    ``grid_kwargs``. When set, ``grid_kwargs`` must carry only the vertical-coord
    keys roms-tools still accepts alongside a ``filename`` (``theta_s``/
    ``theta_b``/``hc``/``N``) -- not the generation-geometry keys (see
    ``_grid_file_excludes_generation_geometry``) -- and nesting
    (``grid_kwargs_parent``/``grid_kwargs_child``) is unsupported (v1)."""

    @property
    def is_child(self) -> bool:
        """Whether this domain is nested inside a coarser parent grid."""
        return self.grid_kwargs_parent is not None

    @property
    def is_parent(self) -> bool:
        """Whether this domain is a parent that extracts nesting data for a child."""
        return self.grid_kwargs_child is not None

    @property
    def child_extract_period(self) -> float | None:
        """The child's extraction period in seconds (``metadata_child["period"]``,
        else :data:`NESTING_PERIOD_DEFAULT`); ``None`` when there is no child.
        """
        if not self.is_parent:
            return None
        return float((self.metadata_child or {}).get("period", NESTING_PERIOD_DEFAULT))

    @model_validator(mode="before")
    @classmethod
    def _fold_child_metadata(cls, data: Any) -> Any:
        """Fold a child DomainSpec's ``grid_kwargs_child["metadata"]`` into
        ``metadata_child``/``nesting_include_pressure_fluxes`` on every entry point
        (a file saved before this rule, a hand-written one, direct construction);
        see :func:`split_child_nesting_metadata`.
        """
        if not isinstance(data, dict):
            return data
        child, meta = data.get("grid_kwargs_child"), data.get("metadata_child")
        if not isinstance(child, dict | None) or not isinstance(meta, dict | None):
            return data  # field validation reports the wrong type
        child, meta, fluxes = split_child_nesting_metadata(
            child, meta, data.get("nesting_include_pressure_fluxes", False)
        )
        data = dict(data)
        for key, value, default in (
            ("grid_kwargs_child", child, None),
            ("metadata_child", meta, None),
            ("nesting_include_pressure_fluxes", fluxes, False),
        ):
            if key in data or value != default:
                data[key] = value
        return data

    @model_validator(mode="after")
    def _grid_file_excludes_generation_geometry(self) -> Domain:
        if self.grid_file is None:
            return self
        # Whitelist, not blacklist: everything except the vertical-coord keys is
        # silently dropped by the grid-file pathway (vert_kwargs_from_grid_kwargs
        # forwards only theta_s/theta_b/hc/N to rt.Grid(filename=...)), so a
        # generation-only key like mask_shapefile or hmin alongside grid_file is
        # a config that would never take effect -- reject it loudly instead.
        extras = set(self.grid_kwargs) - set(_GRID_FILE_VERT_KEYS) - RUNTIME_GRID_KWARGS
        if extras:
            raise ValueError(
                "domain.grid_file is set (a user-supplied grid) but grid_kwargs "
                f"still carries generation-only keys {sorted(extras)}; these "
                "describe a grid to *build* and would be silently ignored once a "
                "grid file is supplied directly. Only theta_s/theta_b/hc/N are "
                "allowed alongside grid_file."
            )
        if self.grid_kwargs_parent is not None or self.grid_kwargs_child is not None:
            raise ValueError(
                "domain.grid_file (a user-supplied grid) cannot be combined with "
                "nesting (grid_kwargs_parent/grid_kwargs_child); custom grid + "
                "nesting is unsupported."
            )
        return self


# ===========================================================================
# B. Forcing & source data
# ===========================================================================
# The values mirror roms-tools' ``GLORYS_RESTORING_TIME_RESOLUTIONS``
# (roms_tools.datasets.lat_lon_datasets); a test keeps the two equal.
GlorysRestoringTimeResolution = Literal["monthly", "daily"]


class SourceSpec(_Section):
    """A forcing source item as the user authors it.

    ``name`` is the logical/friendly name (e.g. ``"GLORYS"``, ``"ERA5"``,
    ``"UNIFIED"``). The resolved registry key (``"GLORYS_REGIONAL"``,
    ``"UNIFIED_BGC"``, …) is derivable at any time via
    :func:`cstar.applications.forge.source_registry.resolve_dataset_key(name, glorys_layout)`
    and is not stored here — the necessary disambiguation is already carried by
    ``glorys_layout``. The canonical registry snapshot lives in
    ``Forcing.resolved_datasets`` (keyed by logical name → ``ResolvedDataset``).
    """

    name: str
    climatology: bool = False
    glorys_layout: Literal["global", "regional"] | None = Field(
        default=None, exclude_if=lambda v: v is None
    )
    """Which GLORYS files Forge stages: ``"regional"`` (daily files cut to this grid)
    or ``"global"`` (whole-globe daily files); the data are the same CMEMS product.
    Only valid when ``name == "GLORYS"``. Unset takes the initial conditions' layout,
    or regional when that is unset too.

    Left out of saved blueprints while unset, like the other source-specific fields
    (``constants``, ``esper_method``, ``esper_equation``), so a source shows only
    what applies to it."""
    time_resolution: GlorysRestoringTimeResolution | None = Field(
        default=None, exclude_if=lambda v: v is None
    )
    """For a GLORYS surface-restoring source only: ``"monthly"`` means of the daily
    files (roms-tools' default when unset) or ``"daily"``, the daily records
    themselves. Monthly keeps incomplete months at the ends of the window as daily
    records.

    Left out of saved blueprints while unset, like ``glorys_layout``."""
    path: str | None = None
    """Explicit dataset path override. ``None`` (the default) means the path is
    derived from :class:`SourceDatasets` at processing time (the standard staged/streamed
    location). Set this only to point at a non-default local file. For an ``ESPER``
    source, this is the path to a PyESPER repository checkout (containing
    ``Mat_fullgrid/`` and ``NeuralNetworks/``), not a dataset file -- optional: when
    omitted, PyESPER must be installed in the Python environment (e.g.
    ``pip install -e <checkout>``), in which case it locates its own data
    directories automatically."""
    constants: dict[str, float] | None = Field(
        default=None, exclude_if=lambda v: v is None
    )
    """Depth-invariant constant value(s) (e.g. ``{"Fe": 3.0e-3}``), mmol/m^3. Required
    (and only valid) when ``name == "constants"``."""
    esper_method: Literal["lir", "nn", "mixed"] | None = Field(
        default=None, exclude_if=lambda v: v is None
    )
    """PyESPER estimation method. Only valid when ``name == "ESPER"``; roms-tools
    defaults to ``"nn"`` when unset."""
    esper_equation: Literal[8, 16] | None = Field(
        default=None, exclude_if=lambda v: v is None
    )
    """PyESPER predictor equation: 8 (salinity + temperature) or 16 (salinity only).
    Only valid when ``name == "ESPER"``; roms-tools defaults to 8 when unset."""
    esper_salinity_conditioning: bool = Field(default=False, exclude_if=lambda v: not v)
    """Blend the salinity PyESPER feeds its nets toward the WOA23 annual-mean
    climatology below 31-34 PSU (raised cosine; bit-identical above) and dilute the
    alkalinity and DIC estimates back to the model salinity. ESPER was fit to GLODAP
    data with almost none below ~31 PSU, so at river-plume salinities it extrapolates
    unphysically (silicate > 100 mmol/m^3, negative nutrients, DIC above ALK). ``True``
    is only valid when ``name == "ESPER"``; it needs the CWorthy PyESPER fork at tag
    ``v1.1.1+cworthy.1`` or later. Forge stages the one WOA23 file this needs
    (dataset ``WOA_SALINITY``) and hands roms-tools its path.

    ``False`` (the default, roms-tools' own) is **left out of saved blueprints and
    the content hash** (``exclude_if``), so blueprints written before the field
    existed keep their hash, and blueprints saved with it off still load on builds
    that do not know it -- the same arrangement as an unset ``carbonate_sensitivity``."""

    @property
    def dataset_names(self) -> tuple[str, ...]:
        """The logical names this source adds to ``Forcing.resolved_datasets`` and
        ``ForgeBlueprint.datasets``: its own name, or none for a source Forge never
        stages. That is a derived ``ESPER``/``constants`` source (computed at
        generation; ``SourceDatasets`` would reject it as an unknown dataset), a
        ``CUSTOM_FILE`` river source (verified from ``RiverForcingItem.custom_file``),
        or one with an explicit ``path`` (read verbatim, see
        ``input_generator._resolve_source_block``). An ``ESPER`` source with
        ``esper_salinity_conditioning`` adds the WOA23 salinity file it reads.
        """
        name = self.name.upper()
        if name in DERIVED_BGC_SOURCES:
            if name == "ESPER" and self.esper_salinity_conditioning:
                return ("WOA_SALINITY",)
            return ()
        if not self.name or name == "CUSTOM_FILE" or self.path:
            return ()
        return (self.name,)

    @model_validator(mode="after")
    def _glorys_layout_only_for_glorys(self) -> SourceSpec:
        if self.glorys_layout is not None and self.name.upper() != "GLORYS":
            raise ValueError("glorys_layout is only valid when name is GLORYS")
        return self

    @model_validator(mode="after")
    def _time_resolution_only_for_glorys(self) -> SourceSpec:
        if self.time_resolution is not None and self.name.upper() != "GLORYS":
            raise ValueError("time_resolution is only valid when name is GLORYS")
        return self

    @model_validator(mode="after")
    def _constants_only_for_constants_source(self) -> SourceSpec:
        is_constants = self.name.lower() == "constants"
        if self.constants is not None and not is_constants:
            raise ValueError("constants is only valid when name is 'constants'")
        if is_constants:
            if not self.constants:
                raise ValueError(
                    "a 'constants' source requires a non-empty 'constants' mapping"
                )
            if self.path is not None:
                raise ValueError("a 'constants' source does not take a 'path'")
        return self

    @model_validator(mode="after")
    def _esper_fields_only_for_esper_source(self) -> SourceSpec:
        is_esper = self.name.upper() == "ESPER"
        if (
            self.esper_method is not None
            or self.esper_equation is not None
            or self.esper_salinity_conditioning
        ) and not is_esper:
            raise ValueError(
                "esper_method/esper_equation/esper_salinity_conditioning are only "
                "valid when name is 'ESPER'"
            )
        # No path requirement for ESPER: without one, roms-tools imports PyESPER
        # from the environment and PyESPER resolves its own data directories
        # (PyESPER.paths.data_root). An explicit path remains an override for
        # running a specific checkout.
        return self


# The sanctioned escape hatch: raw roms-tools constructor kwargs that have NOT (yet)
# been promoted to typed fields on these item models. Merged in
# ``RomsInputGenerator._build_input_args`` AFTER the typed defaults and BEFORE the
# run-time injections (``extra``). Lets a new roms-tools parameter be operated
# end-to-end with no schema change; promote it to a typed field later for validation,
# UI, and discoverability. ``cstar.applications.forge.models`` re-exports these item models rather
# than redefining them; single-sourcing here is enforced by
# ``tests/test_roms_tools_coverage.py::test_forge_item_models_are_single_sourced``.
_OPTIONS_HELP = (
    "Raw roms-tools constructor kwargs not promoted to typed fields; merged after the "
    "typed defaults and before run-time injections. The sanctioned escape hatch for "
    "operating a new roms-tools parameter without a schema change."
)


class SurfaceBlendFallback(_Section):
    """The global product a blended surface item layers its regional primary over."""

    model_config = ConfigDict(
        extra="forbid", str_strip_whitespace=True, use_attribute_docstrings=True
    )

    source: SourceSpec
    """Fallback source (a global one such as ``ERA5``); a bare name string is accepted."""
    correct_radiation: bool = Field(default=False)
    """Apply the ERA5 radiation correction to the fallback product."""
    options: dict[str, Any] = Field(default_factory=dict, description=_OPTIONS_HELP)
    """Raw roms-tools kwargs for the fallback, merged like the item's ``options``."""

    @field_validator("source", mode="before")
    @classmethod
    def _bare_source_name(cls, v: Any) -> Any:
        return {"name": v} if isinstance(v, str) else v

    @model_validator(mode="after")
    def _source_is_global(self) -> SurfaceBlendFallback:
        if self.source.name.upper() in REGIONAL_PHYSICS_SURFACE_SOURCES:
            raise ValueError(
                f"blend fallback source {self.source.name!r} is regional; the "
                "fallback fills every point the primary misses, so it must be a "
                "global source such as ERA5"
            )
        if self.source.name.upper() == "GLORYS":
            raise ValueError(
                "blend fallback source 'GLORYS' is not a physics surface source; "
                "GLORYS serves only SSS restoring. Use a global source such as ERA5"
            )
        return self


# Item fields the blend fallback is built with; the rest (source,
# correct_radiation, the regrid knobs, options) belong to each product.
BLEND_FALLBACK_INHERITED_FIELDS: tuple[str, ...] = (
    "type",
    "coarse_grid_mode",
    "wind_dropoff",
)


class SurfaceBlend(_Section):
    """Layer a regional surface product over a global one (roms-tools'
    ``blend_surface_forcing``).

    The fallback is built with the item's ``BLEND_FALLBACK_INHERITED_FIELDS``,
    dates and grid; every other setting belongs to the product it is declared on.
    """

    model_config = ConfigDict(
        extra="forbid", str_strip_whitespace=True, use_attribute_docstrings=True
    )

    fallback: SurfaceBlendFallback
    """The global product that fills every point outside the primary's footprint."""
    width_km: float = Field(default=0.0, ge=0)
    """Width of the feathered band inside the primary's footprint; 0 is a hard edge."""
    profile: BlendProfile = Field(default=BlendProfile.SMOOTHSTEP)
    """Shape of the transition across the band."""


class SurfaceForcingItem(_Section):
    source: SourceSpec
    type: SurfaceType = SurfaceType.PHYSICS
    correct_radiation: bool = False
    coarse_grid_mode: CoarseGridMode = CoarseGridMode.AUTO
    restoring_forces: list[RestoringForce] | None = None
    wind_dropoff: bool = False  # coastal wind-speed reduction
    prefill: Prefill | None = None  # source NaN prefill before regridding
    prefill_kwargs: dict[str, Any] | None = None
    regrid_method: RegridMethod | None = None  # horizontal regrid engine (None -> auto)
    extrap_method: ExtrapMethod | None = (
        None  # destination extrapolation (default path)
    )
    extrap_kwargs: dict[str, Any] | None = None
    options: dict[str, Any] = Field(default_factory=dict, description=_OPTIONS_HELP)
    blend: SurfaceBlend | None = Field(default=None, exclude_if=lambda v: v is None)
    """Layer this item's product (the primary) over a fallback source; physics only.
    Left out of saved blueprints, the content hash and the roms-tools call while
    unset."""

    @model_validator(mode="after")
    def _blend_and_regional_source_rules(self) -> SurfaceForcingItem:
        if self.blend is not None and self.type != SurfaceType.PHYSICS:
            raise ValueError(
                f"blend is only valid for type physics (got type {self.type.value})"
            )
        if self.source.name.upper() == "GLORYS":
            problems = []
            if self.type != SurfaceType.RESTORING:
                problems.append(
                    "a GLORYS surface source is only supported for SSS restoring; "
                    "set type: restoring"
                )
            if self.restoring_forces != [RestoringForce.SSS]:
                problems.append(
                    "GLORYS restoring is salinity only; set restoring_forces: [sss]"
                )
            if self.source.climatology:
                problems.append(
                    "GLORYS has no climatology; set source.climatology: false"
                )
            if problems:
                raise ValueError("; ".join(problems))
        if self.source.name.upper() not in REGIONAL_PHYSICS_SURFACE_SOURCES:
            return self
        name = self.source.name
        problems = []
        if self.correct_radiation:
            problems.append(
                f"correct_radiation cannot be applied to {name} (the correction is "
                "ERA5-specific); set correct_radiation: false"
            )
        if self.source.climatology:
            problems.append(f"{name} has no climatology; set source.climatology: false")
        if self.regrid_method == RegridMethod.SCIPY:
            problems.append(
                f"{name} is on a curvilinear grid and needs xESMF; set regrid_method "
                "to xesmf or leave it unset"
            )
        if problems:
            raise ValueError("; ".join(problems))
        return self


class TidalForcingItem(_Section):
    source: SourceSpec
    ntides: int | None = None
    prefill: Prefill | None = None  # source NaN prefill before regridding
    prefill_kwargs: dict[str, Any] | None = None
    regrid_method: RegridMethod | None = None  # horizontal regrid engine (None -> auto)
    extrap_method: ExtrapMethod | None = (
        None  # destination extrapolation (default path)
    )
    extrap_kwargs: dict[str, Any] | None = None
    options: dict[str, Any] = Field(default_factory=dict, description=_OPTIONS_HELP)


class RiverForcingItem(_Section):
    source: SourceSpec
    include_bgc: bool = False
    convert_to_climatology: ClimatologyMode = ClimatologyMode.IF_ANY_MISSING
    bgc_source: dict[str, Any] | None = None  # separate river-BGC dataset config
    coast_snap_buffer_km: float | None = (
        None  # override coastal snap buffer (km); None -> dataset default
    )
    domain_edge_buffer: int = (
        20  # grid cells beyond domain edge kept in the bounding-box pre-filter
    )
    options: dict[str, Any] = Field(default_factory=dict, description=_OPTIONS_HELP)
    custom_file: UserProvidedFile | None = None
    """A user-supplied pre-made river-forcing netCDF, used in place of building
    river forcing from a ``DAI``/``GLOFAS`` source. Required iff
    ``source.name`` is ``RiverSource.CUSTOM_FILE`` (see
    ``_custom_file_matches_custom_source``); a custom file has no separate
    river-BGC dataset config, so ``bgc_source`` must be unset (see
    ``_custom_file_excludes_bgc_source``)."""
    surface_forcing_source: dict[str, Any] | None = None
    """Air-temperature dataset river temperature is sampled from (roms-tools
    ``RiverForcing(surface_forcing_source=...)``); same ``{"name": ..., "path":
    ...}`` shape as ``bgc_source``. ``None`` (the default) keeps roms-tools'
    flat constant river temperature. Only ``ERA5`` is accepted (see
    :class:`RiverTemperatureSource`); omit ``path`` to read the remote ARCO
    ERA5 archive roms-tools defaults to. Ignored for a ``custom_file`` river,
    so the two are mutually exclusive."""
    river_temp_smoothing_window_days: float = 30.0
    """Rolling-mean window (days) applied to the sampled air temperature as a
    simple stand-in for a river's thermal inertia (the result is floored at
    0 °C). Only used when ``surface_forcing_source`` is set."""

    @model_validator(mode="after")
    def _surface_forcing_source_is_supported(self) -> RiverForcingItem:
        if self.surface_forcing_source is not None:
            name = self.surface_forcing_source.get("name")
            valid = {m.value for m in RiverTemperatureSource}
            if name is None or str(name).upper() not in valid:
                raise ValueError(
                    f"river surface_forcing_source name {name!r} is not one of "
                    f"{sorted(valid)}"
                )
            # roms-tools compares the name against the literal "ERA5", so
            # normalize here rather than let a lowercase spelling fail at build.
            if name != str(name).upper():
                self.surface_forcing_source = {
                    **self.surface_forcing_source,
                    "name": str(name).upper(),
                }
        if self.river_temp_smoothing_window_days <= 0:
            raise ValueError(
                "river_temp_smoothing_window_days must be > 0 (got "
                f"{self.river_temp_smoothing_window_days!r})"
            )
        return self

    @model_validator(mode="after")
    def _custom_file_excludes_surface_forcing_source(self) -> RiverForcingItem:
        # A user-supplied river file is never rebuilt through roms-tools, so a
        # temperature source would be silently ignored -- same reasoning as
        # `_custom_file_excludes_bgc_source`.
        if self.custom_file is not None and self.surface_forcing_source is not None:
            raise ValueError(
                "river custom_file and surface_forcing_source are mutually exclusive; "
                "a user-supplied river file already carries its own temperature"
            )
        return self

    @model_validator(mode="after")
    def _bgc_source_requires_include_bgc(self) -> RiverForcingItem:
        # roms-tools silently ignores `bgc_source` unless `include_bgc=True` (and
        # river BGC tracers additionally require MARBL compiled in — see the
        # `bgc_signals` cppdef flip in forge_blueprint_resolve.py). Catch the silent
        # no-op here rather than let a configured RIVR2O/CONSTANTS source vanish.
        if self.bgc_source is not None:
            if not self.include_bgc:
                raise ValueError(
                    "river bgc_source is set but include_bgc is False; roms-tools "
                    "ignores bgc_source unless include_bgc=True"
                )
            name = self.bgc_source.get("name")
            valid = {m.value for m in RiverBgcSource}
            if name is not None and str(name).upper() not in valid:
                raise ValueError(
                    f"river bgc_source name {name!r} is not one of {sorted(valid)}"
                )
        return self

    @model_validator(mode="after")
    def _custom_file_matches_custom_source(self) -> RiverForcingItem:
        is_custom_source = self.source.name.upper() == RiverSource.CUSTOM_FILE.value
        if is_custom_source and self.custom_file is None:
            raise ValueError(
                f"river source is {RiverSource.CUSTOM_FILE.value!r} but custom_file "
                "is not set; a user-provided river source requires custom_file"
            )
        if not is_custom_source and self.custom_file is not None:
            raise ValueError(
                "river custom_file is set but source is "
                f"{self.source.name!r}, not {RiverSource.CUSTOM_FILE.value!r}; "
                "custom_file is only valid with a CUSTOM_FILE source"
            )
        return self

    @model_validator(mode="after")
    def _custom_file_excludes_bgc_source(self) -> RiverForcingItem:
        if self.custom_file is not None and self.bgc_source is not None:
            raise ValueError(
                "river custom_file and bgc_source are mutually exclusive; a "
                "user-supplied river file has no separate river-BGC dataset config"
            )
        return self


class BgcSourceItem(_Section):
    """One BGC source contributing (a subset of) BGC tracers to
    ``InitialConditions`` or ``BoundaryForcing``.

    Shared by both sections rather than folded onto them directly: each source
    becomes its own internal roms-tools object (built via
    ``physics_forcing=``-based T/S reuse against the section's physics object),
    completed together via ``BGCMarbl().process_bgc_fields()``. What differs
    between IC and boundary is only what happens to the *result* -- IC merges
    every bgc source into ONE dataset (ROMS's ``inifile`` namelist key is a
    single scalar path), while boundary writes each to its own file (ROMS's
    ``frcfiles`` namelist key accepts a list) -- not the per-source shape
    itself, which is why one model suffices for both.
    """

    source: SourceSpec
    use_vars: list[str] | None = None
    """Down-select which BGC variables this source contributes. Presence-only
    check in roms-tools -- raises if a requested variable isn't provided by the
    source. Required when multiple ``bgc_sources`` are present (enforced by
    ``InitialConditions``/``BoundaryForcing``'s ``_bgc_sources_use_vars_partitioned``
    validator), so their variable sets can be arranged not to overlap."""
    bgc_interpolation_method: BgcInterpMethod | None = None
    """Per-source override of the section's ``bgc_interpolation_method``
    default. ``None`` means "inherit the section default" -- roms-tools' own
    ``build_bgc_companions()`` only applies a per-source override when one is
    actually given, so ``None`` here correctly falls through to the section's
    own setting."""
    serialize_dask: bool | None = None
    """Force *this source's own* NetCDF write onto dask's synchronous scheduler
    (one task at a time, BLAS/numba boosted to every core), bounding that write's
    peak memory to a single task's footprint. Required for large domains: a
    12-month ESPER boundary on a 1858x962x100 grid exhausted swap and was killed
    by ``systemd-oomd`` under the ordinary concurrent write.

    Unlike the ``--serialize-dask-write`` CLI flag -- which serializes *every*
    IC/boundary write, including the physics boundary write that needs no such
    protection and runs ~3x slower for it -- this is per source. For boundary
    forcing each bgc source is written by its own ``.save()`` call, so setting it
    on the ESPER source leaves the physics write and any other bgc companion
    (e.g. a small UNIFIED climatology) on the ordinary concurrent path.

    ``None`` means "inherit": the CLI flag applies if given, else the ordinary
    concurrent write. Initial conditions merge every bgc source into ONE dataset
    and so cannot be split -- there, any source setting this serializes the whole
    initial-conditions write."""


def _check_groom_settings(settings: dict[str, Any]) -> dict[str, Any]:
    """Validate a section's ``groom_settings`` early with roms-tools' own checker.

    ``roms_tools.setup.bgc_groom.resolve_groom_settings`` raises ``ValueError`` on an
    unknown key, so a typo fails when the blueprint loads rather than at generation.
    Imported lazily, so importing this module stays light. Empty means roms-tools'
    defaults and is not checked.
    """
    if not settings:
        return settings
    from roms_tools.setup.bgc_groom import resolve_groom_settings

    resolve_groom_settings(settings)
    return settings


def _require_groom_for_groom_settings(
    groom: bool, groom_settings: dict[str, Any], section_label: str
) -> None:
    """Shared by ``InitialConditions``/``BoundaryForcing``: roms-tools refuses
    ``groom_settings`` with grooming off, but only when it builds the forcing --
    after the grid (and, for boundary, the initial conditions and surface forcing)
    is already written. Refuse the pair when the blueprint loads instead.
    """
    if groom_settings and not groom:
        raise ValueError(
            f"{section_label} sets groom_settings with groom: false -- roms-tools "
            "applies groom_settings only while grooming is on; remove "
            "groom_settings or groom: false"
        )


def _require_partitioned_bgc_use_vars(
    bgc_sources: list[BgcSourceItem], section_label: str
) -> None:
    """Shared by ``InitialConditions``/``BoundaryForcing``: when more than one
    bgc source is present there is no other signal for which tracers each
    source contributes, so every item MUST declare ``use_vars`` and the
    declared sets must be pairwise disjoint -- an overlapping tracer would
    leave it undefined which source's value actually lands in the merged/
    per-source output.
    """
    if len(bgc_sources) <= 1:
        return
    seen_by_var: dict[str, tuple[int, str]] = {}
    for idx, bs in enumerate(bgc_sources):
        name = bs.source.name
        if not bs.use_vars:
            raise ValueError(
                f"{section_label}.bgc_sources[{idx}] (source={name!r}) has no "
                "use_vars, but multiple bgc_sources are present -- partition "
                "with use_vars so each source's tracers are unambiguous"
            )
        for var in bs.use_vars:
            prior = seen_by_var.get(var)
            if prior is not None:
                other_idx, other_name = prior
                raise ValueError(
                    f"{section_label}.bgc_sources[{idx}] (source={name!r}) and "
                    f"bgc_sources[{other_idx}] (source={other_name!r}) both "
                    f"claim {var!r} via use_vars -- partition with use_vars so "
                    "the tracer sets don't overlap"
                )
            seen_by_var[var] = (idx, name)


class InitialConditions(_Section):
    source: SourceSpec
    bgc_sources: list[BgcSourceItem] = Field(default_factory=list)
    """BGC source(s) for initial conditions. Zero or more sources, each
    contributing (via ``use_vars``) part of the full MARBL tracer set;
    ``BGCMarbl().process_bgc_fields()`` derives/fills the rest before the
    per-source datasets are merged into the single initial-conditions file ROMS
    requires. Replaces the pre-v6 singular ``bgc_source`` field (migrated
    automatically: an old ``bgc_source`` becomes a one-item list)."""
    bgc_interpolation_method: BgcInterpMethod = (
        BgcInterpMethod.DEPTH
    )  # BGC vertical interp default; overridable per-source (see BgcSourceItem)
    allow_flex_time: bool = False
    """When the source has no record at ``run.start_date``, use its first record in the
    24 hours after it as the state at ``start_date``. Forge stamps the initial
    conditions at ``start_date``, so the model still starts there, and keeps the
    record's own time in the file's ``ini_time_source_record`` attribute. Off, the
    source needs a record at ``start_date`` exactly."""
    prefill: Prefill | None = None  # source NaN prefill before regridding
    prefill_kwargs: dict[str, Any] | None = None
    regrid_method: RegridMethod | None = None  # horizontal regrid engine (None -> auto)
    extrap_method: ExtrapMethod | None = (
        None  # destination extrapolation (default path)
    )
    extrap_kwargs: dict[str, Any] | None = None
    bottom_fill_blend_m: float | None = Field(default=None, ge=0, strict=True)
    """Depth (m) below a source column's bottom over which a tracer blends from that
    column's bottom value to the value of the nearest source column that has water
    at that depth. ``0`` takes the neighbour's value at once; ``.inf`` copies the
    bottom value down. Leave it unset to use roms-tools' default."""
    options: dict[str, Any] = Field(default_factory=dict, description=_OPTIONS_HELP)
    bypass_validation: bool = False
    """Skip roms-tools' post-construction validation (NaN-at-wet-point checks
    across physics + every bgc source). Off (validation runs) by default;
    the wizard exposes this as a checked "Validate" box, so checking it off
    corresponds to setting this True."""
    groom: bool = Field(default=True, exclude_if=lambda v: v)
    """Groom the ESPER-derived tracers: roms-tools detects implausible values and
    refills them from the surrounding water (see ``roms_tools.setup.bgc_groom``).
    ``True`` (the default, roms-tools' own) is **left out of saved blueprints, the
    content hash and the roms-tools call** (``exclude_if``), so existing blueprints
    keep their hash and only ``False`` ever reaches roms-tools. The wizard's "Groom
    ESPER tracers" checkbox writes ``False`` when unchecked."""
    groom_settings: dict[str, Any] = Field(
        default_factory=dict, exclude_if=lambda v: not v
    )
    """Overrides of roms-tools' grooming thresholds, passed to roms-tools'
    ``groom_settings`` when non-empty (empty = roms-tools' built-in defaults). Set only
    by hand-editing a forge blueprint YAML -- the wizard does not expose it, but keeps
    one it loads. See the ROMS-Tools docs for the keys. Empty is left out of saved
    blueprints and the content hash."""

    @field_validator("groom_settings")
    @classmethod
    def _groom_settings_known(cls, v: dict[str, Any]) -> dict[str, Any]:
        return _check_groom_settings(v)

    @model_validator(mode="after")
    def _bgc_sources_use_vars_partitioned(self) -> InitialConditions:
        _require_partitioned_bgc_use_vars(self.bgc_sources, "initial_conditions")
        return self

    @model_validator(mode="after")
    def _groom_settings_need_groom(self) -> InitialConditions:
        _require_groom_for_groom_settings(
            self.groom, self.groom_settings, "initial_conditions"
        )
        return self


class BoundaryForcing(_Section):
    """Structural mirror of ``InitialConditions`` -- see its docstring and
    ``BgcSourceItem`` for the shared design. Unlike IC, each bgc source here
    ends up in its own NetCDF file (ROMS's ``frcfiles`` accepts a list), not
    merged into one -- purely a consequence of how the files are written, not
    a difference in how sources are configured.
    """

    source: SourceSpec
    bgc_sources: list[BgcSourceItem] = Field(default_factory=list)
    """BGC source(s) for boundary forcing. Zero or more sources, each
    contributing (via ``use_vars``) part of the full MARBL tracer set;
    ``BGCMarbl().process_bgc_fields()`` derives/fills the rest before each
    source is written to its own boundary-bgc NetCDF file."""
    bgc_interpolation_method: BgcInterpMethod = (
        BgcInterpMethod.DEPTH
    )  # BGC vertical interp default; overridable per-source (see BgcSourceItem)
    prefill: Prefill | None = None  # source NaN prefill before regridding
    prefill_kwargs: dict[str, Any] | None = None
    regrid_method: RegridMethod | None = None  # horizontal regrid engine (None -> auto)
    extrap_method: ExtrapMethod | None = (
        None  # destination extrapolation (default path)
    )
    extrap_kwargs: dict[str, Any] | None = None
    bottom_fill_blend_m: float | None = Field(default=None, ge=0, strict=True)
    """Depth (m) below a source column's bottom over which a tracer blends from that
    column's bottom value to the value of the nearest source column that has water
    at that depth. ``0`` takes the neighbour's value at once; ``.inf`` copies the
    bottom value down. Leave it unset to use roms-tools' default."""
    options: dict[str, Any] = Field(default_factory=dict, description=_OPTIONS_HELP)
    bypass_validation: bool = False
    """Skip roms-tools' post-construction validation (NaN-at-wet-point checks
    across physics + every bgc source). Off (validation runs) by default;
    the wizard exposes this as a checked "Validate" box, so checking it off
    corresponds to setting this True."""
    groom: bool = Field(default=True, exclude_if=lambda v: v)
    """Groom the ESPER-derived tracers: roms-tools detects implausible values and
    refills them from the surrounding water (see ``roms_tools.setup.bgc_groom``).
    ``True`` (the default, roms-tools' own) is **left out of saved blueprints, the
    content hash and the roms-tools call** (``exclude_if``), so existing blueprints
    keep their hash and only ``False`` ever reaches roms-tools. The wizard's "Groom
    ESPER tracers" checkbox writes ``False`` when unchecked."""
    groom_settings: dict[str, Any] = Field(
        default_factory=dict, exclude_if=lambda v: not v
    )
    """Overrides of roms-tools' grooming thresholds, passed to roms-tools'
    ``groom_settings`` when non-empty (empty = roms-tools' built-in defaults). Set only
    by hand-editing a forge blueprint YAML -- the wizard does not expose it, but keeps
    one it loads. See the ROMS-Tools docs for the keys. Empty is left out of saved
    blueprints and the content hash."""

    @field_validator("groom_settings")
    @classmethod
    def _groom_settings_known(cls, v: dict[str, Any]) -> dict[str, Any]:
        return _check_groom_settings(v)

    @model_validator(mode="after")
    def _bgc_sources_use_vars_partitioned(self) -> BoundaryForcing:
        _require_partitioned_bgc_use_vars(self.bgc_sources, "forcing.boundary")
        return self

    @model_validator(mode="after")
    def _groom_settings_need_groom(self) -> BoundaryForcing:
        _require_groom_for_groom_settings(
            self.groom, self.groom_settings, "forcing.boundary"
        )
        return self


class ResolvedDataset(_Section):
    """A snapshot of how a logical source resolves — frozen from the hardcoded
    registry so the processing host uses exactly these IDs/URLs.
    """

    dataset_key: str
    dataset_id: str | None = None
    url: str | None = None
    streamable: bool = False


class Forcing(_Section):
    """All forcing inputs: initial conditions and surface / boundary / tidal /
    river forcing items, plus the resolved dataset registry snapshot.

    The former ``Sources`` / inner ``Forcing`` two-level nesting is gone — the
    items are flat here under a single ``forcing:`` key in the YAML. CDR forcing
    is NOT part of this section -- see the top-level ``cdr`` section
    (:class:`CdrSpec`) on ``ForgeBlueprint``, which carries CDR's own composable
    selection independently of the rest of forcing.
    """

    initial_conditions: InitialConditions | None = None
    """None only when the domain has a parent grid: child domains inherit state
    from the parent's nesting extraction, so IC is optional for them (a child
    may still provide one explicitly to override the inherited state)."""
    surface: list[SurfaceForcingItem] = Field(default_factory=list)
    boundary: BoundaryForcing | None = None
    """``None`` when this domain has no boundary forcing at all -- a child/nested
    grid (boundaries come from the parent's ``nesting.nc`` extraction instead) or
    a domain with every open boundary disabled."""
    tidal: list[TidalForcingItem] = Field(default_factory=list)
    river: list[RiverForcingItem] = Field(default_factory=list)
    # logical-name -> resolved registry entry (snapshot of source_datasets.py tables).
    # One entry per name, except that a second GLORYS layout (IC and boundary choose
    # theirs separately) is recorded under its dataset key, e.g. GLORYS_GLOBAL.
    resolved_datasets: dict[str, ResolvedDataset] = Field(default_factory=dict)

    @model_validator(mode="after")
    def _blend_needs_one_pinned_coarse_mode(self) -> Forcing:
        if all(item.blend is None for item in self.surface):
            return self
        modes = {item.coarse_grid_mode for item in self.surface}
        if len(modes) == 1 and CoarseGridMode.AUTO not in modes:
            return self
        listed = ", ".join(
            f"surface[{i}] ({item.type.value}) {item.coarse_grid_mode.value}"
            for i, item in enumerate(self.surface)
        )
        raise ValueError(
            "a surface blend needs both products on the same grid, and every "
            "surface file in a run shares one coarse/fine setting, while "
            "coarse_grid_mode auto picks per source (CONUS404 resolves fine, "
            "ERA5 and BGC climatologies coarse); give every surface item the same "
            f"coarse_grid_mode, never or always (now: {listed})"
        )

    @model_validator(mode="after")
    def _time_resolution_only_on_restoring_items(self) -> Forcing:
        restoring = {
            f"surface[{i}]"
            for i, item in enumerate(self.surface)
            if item.type == SurfaceType.RESTORING
        }
        for label, src in self.labelled_sources():
            if src.time_resolution is not None and label not in restoring:
                raise ValueError(
                    f"{label}.source.time_resolution applies only to a surface "
                    "restoring source; remove it"
                )
        return self

    def labelled_sources(self) -> Iterator[tuple[str, SourceSpec]]:
        """Every ``SourceSpec`` in the sections, with where it sits (e.g.
        ``"boundary.bgc_sources[1]"``), in the order the resolver notes them.
        A blended surface item's fallback source follows the item's own.
        A river item's ``bgc_source``/``surface_forcing_source`` are plain dicts,
        not ``SourceSpec``s, and are not included.
        """
        for label, section in (
            ("initial_conditions", self.initial_conditions),
            ("boundary", self.boundary),
        ):
            if section is None:
                continue
            yield label, section.source
            for i, item in enumerate(section.bgc_sources):
                yield f"{label}.bgc_sources[{i}]", item.source
        for i, surface in enumerate(self.surface):
            yield f"surface[{i}]", surface.source
            if surface.blend is not None:
                yield f"surface[{i}].blend.fallback", surface.blend.fallback.source
        for label, items in (("tidal", self.tidal), ("river", self.river)):
            for i, item in enumerate(items):
                yield f"{label}[{i}]", item.source


# Back-compat alias: code that imported Sources can import Forcing instead.
Sources = Forcing


# ===========================================================================
# B2. CDR (carbon dioxide removal) forcing -- a top-level, independently
#     composable section (its own catalog spec + Composition.cdr SpecRef),
#     NOT nested under Forcing. See CdrSpec.mode's docstring for the five modes.
# ===========================================================================
# The single source of truth for the CDR mode vocabulary: CdrSpec.mode's
# annotation below. CDR_MODES is derived from it for membership checks
# elsewhere (ForgeExecutor.cdr_mode validation, catalog register_cdr) so a
# future sixth mode is added in exactly one place.
CdrMode = Literal["none", "simple", "yaml", "netcdf", "upscaled"]
CDR_MODES: tuple[str, ...] = get_args(CdrMode)


def infer_cdr_mode(cdr_forcing: dict[str, Any] | None, cdr_forcing_file: Any) -> str:
    """Infer a CdrSpec mode from which (if either) CDR payload is populated.

    The shared pre-CdrSpec compatibility rule -- a bare ``cdr_forcing`` dict has
    "yaml" provenance (the only way one used to exist), a bare file is
    "netcdf", neither is "none". Used by the v6->v7 blueprint migration, the
    resolver's convenience-kwarg path, and ``ForgeExecutor``'s direct-construction
    backward compat, so the three entry points can never drift apart. "simple"
    is deliberately NOT inferable: a compiled dict's shape doesn't distinguish
    it from "yaml" (see ``CdrSpec.mode``'s docstring) -- it must be stated.
    """
    if cdr_forcing is not None:
        return "yaml"
    if cdr_forcing_file is not None:
        return "netcdf"
    return "none"


class CdrSpec(_Section):
    """The CDR-forcing selection: which of five mutually-exclusive modes drives
    ``model_settings["cdr_frc"]`` / the ``CDR_FORCING`` cppdef / the emitted
    ucla_roms blueprint's ``cdr_forcing`` dataset, and (for two of the modes)
    the CDR-forcing config itself.

    ``mode`` values:

    * ``"none"`` -- no CDR forcing at all. ``cdr_forcing``/``cdr_forcing_file``
      must both be unset.
    * ``"simple"`` -- a compiled roms-tools ``CDRForcing`` kwargs dict authored
      directly (e.g. hand-built or from a simpler UI form), carried in
      ``cdr_forcing``. ``cdr_forcing_file`` must be unset.
    * ``"yaml"`` -- the same compiled kwargs dict, but sourced from an uploaded
      roms-tools ``CDRForcing.to_yaml(...)`` dump (see
      ``forge_blueprint_resolve.read_cdr_forcing_yaml``). Carried in the same
      ``cdr_forcing`` field as ``"simple"`` -- the distinction is provenance
      (how the dict was authored), not shape; both are generated at processing
      time via ``rt.CDRForcing(**cdr_forcing)``. ``cdr_forcing_file`` must be
      unset.
    * ``"netcdf"`` -- a user-supplied, pre-made CDR-forcing netCDF used in place
      of generating one, carried in ``cdr_forcing_file``. ``cdr_forcing`` must
      be unset.
    * ``"upscaled"`` -- CDR tracers are supplied by C-Star's runtime orchestrator
      from an upscaled (e.g. multi-domain/ensemble) run, not generated by Forge
      at all. Both ``cdr_forcing``/``cdr_forcing_file`` must be unset; the
      resolver instead sets static ``model_settings["cdr_frc"]`` values (no
      generation step runs to derive them) and the engine emits a placeholder
      ``Resource`` into the ucla_roms blueprint's ``cdr_forcing`` dataset for
      C-Star's orchestrator to later replace with the real runtime path. Real
      CDR tracers exist at runtime under this mode, so it participates in the
      CDR-output consistency block (do_cdr_output/MARBL diagnostics/marbl
      requirement) exactly like ``"simple"``/``"yaml"``/``"netcdf"``. Without
      MARBL it needs ``bgc_mode: cdr_lite`` and ucla-roms >= 0.11.0, where the
      runtime file names its tracers (see ``check_cdr_forcing_mode``).
    """

    mode: CdrMode = "none"
    cdr_forcing: dict[str, Any] | None = None
    """Compiled roms-tools ``CDRForcing`` constructor kwargs -- required (and the
    only populated field) for ``mode in ("simple", "yaml")``."""
    cdr_forcing_file: UserProvidedFile | None = None
    """A user-supplied pre-made CDR-forcing netCDF -- required (and the only
    populated field) for ``mode == "netcdf"``."""

    @model_validator(mode="after")
    def _fields_match_mode(self) -> CdrSpec:
        if self.mode in ("none", "upscaled"):
            if self.cdr_forcing is not None or self.cdr_forcing_file is not None:
                raise ValueError(
                    f"cdr.mode={self.mode!r} requires both cdr_forcing and "
                    "cdr_forcing_file to be unset (this mode carries no CDR "
                    "config of its own)."
                )
        elif self.mode in ("simple", "yaml"):
            if self.cdr_forcing is None:
                raise ValueError(
                    f"cdr.mode={self.mode!r} requires cdr_forcing to be set."
                )
            if self.cdr_forcing_file is not None:
                raise ValueError(
                    f"cdr.mode={self.mode!r} requires cdr_forcing_file to be unset "
                    "(mutually exclusive with cdr_forcing)."
                )
        elif self.mode == "netcdf":
            if self.cdr_forcing_file is None:
                raise ValueError(
                    "cdr.mode='netcdf' requires cdr_forcing_file to be set."
                )
            if self.cdr_forcing is not None:
                raise ValueError(
                    "cdr.mode='netcdf' requires cdr_forcing to be unset "
                    "(mutually exclusive with cdr_forcing_file)."
                )
        return self


class CarbonateSensitivitySpec(_Section):
    """The carbonate sensitivity files a ``bgc_mode: cdr_lite`` build reads as
    surface forcing (``ddic_dco2``/``ddic_dalk`` and their time variables).

    They are the ``_cdrgas`` files a UCLA-ROMS run with MARBL writes, and are listed here
    only when supplied at authoring time. The default for a ``cdr_lite``
    blueprint is to leave them out: the ``carbonate-sensitivity-from`` workplan
    directive supplies them at run time from an earlier UCLA-ROMS step.

    Forge stages a copy of each file (as CDF-5 under ParallelIO) next to the
    other inputs, keeping its basename, and lists it in the emitted
    blueprint's ``forcing.carbonate_sensitivity``.
    """

    files: list[UserProvidedFile] = Field(min_length=1)
    """The files, in the order ROMS reads them. Their basenames must be distinct."""

    @field_validator("files")
    @classmethod
    def _distinct_basenames(
        cls, files: Sequence[UserProvidedFile]
    ) -> Sequence[UserProvidedFile]:
        counts = Counter(Path(f.location).name for f in files)
        duplicated = sorted(name for name, n in counts.items() if n > 1)
        if duplicated:
            raise ValueError(
                "carbonate sensitivity files are staged under their basename, so "
                f"each must be distinct; repeated: {', '.join(duplicated)}"
            )
        return files


# ===========================================================================
# C. Code, templates
# ===========================================================================
class PackagePin(_Section):
    """The exact version of an installed package a blueprint was checked with.

    ``version`` is a PEP 440 public version (no ``+local`` label), normalized on load:
    a development build pins as its public part, such as ``5.5.1.dev3``. An object
    rather than a bare string, so a later per-product record has somewhere to go.
    """

    version: str

    @field_validator("version")
    @classmethod
    def _public_version(cls, version: str) -> str:
        """Accept a PEP 440 public version and return it normalized."""
        try:
            parsed = Version(version.strip())
        except InvalidVersion:
            raise ValueError(
                f"{version!r} is not a PEP 440 version, such as 5.5.0"
            ) from None
        if parsed.local is not None:
            raise ValueError(
                f"pin the public version {parsed.public!r}, without the local "
                f"label '+{parsed.local}'"
            )
        return str(parsed)


class CodeRepo(_Section):
    location: str
    commit: str | None = None
    branch: str | None = None


class TemplateRepo(CodeRepo):
    """A template source pulled from a repo — like ``code.roms`` / ``code.marbl``
    (``location`` + one of ``commit`` / ``branch``) but with a file filter: the
    ``files`` to pull, optionally under an in-repo ``directory``.
    """

    directory: str | None = None
    files: list[str] = Field(default_factory=list)
    # sha256 (per filename, keyed on ``files``) of the pinned commit's files *as
    # shipped with this C-Star build* -- i.e. of the bundled copy at
    # ``cstar/additional_files/templates/forge/<stage>``
    # (``cstar.applications.forge.templates.bundled_template_dir``), recorded by
    # ``resolve.py`` when that bundled copy has every listed file. Lets
    # ``ForgeExecutor._stage_templates`` stage directly from the bundled copy
    # instead of git-fetching ``location``@``commit``, and verify a fetched copy
    # against it when it does fetch. Empty (the default) for blueprints resolved
    # before this field existed, or when no matching bundled copy exists --
    # either way ``_stage_templates`` falls back to today's fetch-only behaviour.
    file_hashes: dict[str, str] = Field(default_factory=dict)


def roms_pin_reads_cppdefs_opt(roms_ref: str | None, application: str) -> bool | None:
    """Whether the model code pinned at ``roms_ref`` reads ``cppdefs.opt``.

    ``roms_ref`` is a ref of the codebase ``application`` builds: ucla-roms for
    ``ucla_roms``, roms-marbl-gpu for ``ucla_roms_gpu``. ucla-roms before 0.17.0
    and roms-marbl-gpu before 0.2.0 read it, and Forge renders it from
    ``code.templates_compile_time``; later releases take Forge's ``cppdefs``
    settings as namelist keys instead. A release tag selects its own namelist
    tier and a branch the newest, as in ``ForgeExecutor.configure_build``.

    Parameters
    ----------
    roms_ref : str or None
        The ref ``code.roms`` is pinned to (``commit or branch``).
    application : str
        The application the blueprint runs with (``ucla_roms`` or
        ``ucla_roms_gpu``), which says whose releases ``roms_ref`` names.

    Returns
    -------
    bool or None
        ``None`` when the ref alone cannot tell: no ref, or a commit hash, whose
        release is known once it is resolved
        (:func:`~cstar.applications.forge.engine.blueprint_problems`).
    """
    # Deferred: the namelist schemas are not needed to define these models.
    from cstar.roms.namelist import (
        gpu_namelist_schema_for_ref,
        is_commit_hash,
        namelist_schema_for_ref,
    )

    if not roms_ref or is_commit_hash(roms_ref):
        return None
    schema_for_ref = (
        gpu_namelist_schema_for_ref
        if application == "ucla_roms_gpu"
        else namelist_schema_for_ref
    )
    with warnings.catch_warnings():
        # A branch, or a release newer than C-Star knows, warns here; the step
        # that uses the pin reports it.
        warnings.simplefilter("ignore", UserWarning)
        return schema_for_ref(roms_ref).reads_cppdefs_opt


def compile_time_templates_problem(
    templates: object | None, roms_ref: str | None, application: str
) -> str | None:
    """The refusal for leaving out the compile-time templates under ``roms_ref``.

    Parameters
    ----------
    templates : object or None
        The ``templates_compile_time`` entry of a ForgeBlueprint or ModelSpec.
    roms_ref : str or None
        The ref ``code.roms`` is pinned to (``commit or branch``).
    application : str
        The application the blueprint runs with, as in
        :func:`roms_pin_reads_cppdefs_opt`.

    Returns
    -------
    str or None
        The message when the templates are missing and the pinned code reads
        ``cppdefs.opt`` (:func:`roms_pin_reads_cppdefs_opt`), else ``None``.
    """
    if templates is not None or not roms_pin_reads_cppdefs_opt(roms_ref, application):
        return None
    return (
        f"code.roms pins {roms_ref}, which reads a compile-time cppdefs.opt, so "
        "code.templates_compile_time is required"
    )


class Code(_Section):
    roms: CodeRepo
    marbl: CodeRepo | None = None
    pio: CodeRepo | None = None
    templates_compile_time: TemplateRepo | None = None
    """Left out when the pinned code reads no ``cppdefs.opt`` (ucla-roms 0.17.0 and
    later, roms-marbl-gpu 0.2.0 and later); the blueprint checks it against the
    pin (:func:`roms_pin_reads_cppdefs_opt`)."""
    templates_run_time: TemplateRepo
    roms_tools: PackagePin | None = Field(default=None)
    """The roms-tools release the Forge inputs were checked with. roms-tools is
    installed in the environment, not built per run, so a different installed
    version stops the run (a different patch release only warns: see
    ``cstar.applications.forge.stack``). Left out when unpinned; written by
    ``cstar blueprint pin`` and the wizard."""

    @field_validator("roms", "marbl", "pio")
    @classmethod
    def _cloneable(cls, repo: CodeRepo | None) -> CodeRepo | None:
        """C-Star clones and builds these codebases, so each ``location`` must be a
        remote repository URL (:func:`cstar.base.gitutils.require_codebase_url`), as
        in the ``ucla_roms`` blueprint Forge emits. Templates may be a local
        directory.
        """
        if repo is not None:
            require_codebase_url(repo.location)
        return repo


# ===========================================================================
# Composition (which catalog specs produced this config) & provenance
# ===========================================================================
class SpecRef(SpecSelection):
    """Records where one composable spec (model / domain / forcing) came from.

    Supports the "pick from a catalog or build your own" workflow: a UI can show,
    for each spec, whether it was a catalog selection (and which one), whether the
    user edited it, or whether it was authored from scratch. The fields are the
    shared :class:`~cstar.orchestration.models.SpecSelection`; only the default
    origin differs, since an unrecorded spec was authored by hand.
    """

    origin: str = Field(default="custom")  # "catalog" | "custom" | "model_default"


class Composition(_Section):
    """The composable specs selected to build this config. The resolved data lives
    in the sections above; this records provenance for review/UI.

    ``forcing`` corresponds to the ``sources`` section (initial conditions +
    surface/boundary/tidal/river). ``cdr`` corresponds to the top-level ``cdr``
    section (:class:`CdrSpec`) -- CDR is its own independently composable spec,
    not part of ``forcing``.

    The emitted ``ucla_roms`` blueprint records each named spec as a
    ``derived_from`` reference (:func:`composition_refs`); a new entry here needs
    its kind in ``_COMPOSITION_SPEC_KINDS``.
    """

    model: SpecRef = Field(default_factory=SpecRef)
    domain: SpecRef = Field(default_factory=SpecRef)
    forcing: SpecRef = Field(default_factory=SpecRef)
    cdr: SpecRef = Field(default_factory=SpecRef)  # CDR spec (CdrSpec)
    output: SpecRef = Field(
        default_factory=SpecRef
    )  # output-settings spec (OutputSpec)
    # Manual edits applied on top of the composed specs: a sparse
    # {section: {field: value}} (or {section: scalar}) layer. ``model_settings`` already
    # reflects these; this records *which* values were overridden vs. composed/derived.
    overrides: dict[str, Any] = Field(default_factory=dict)


class ForgeProvenance(Provenance):
    """Audit trail: the ``Blueprint`` base's provenance block (``generated_at``,
    ``generated_by``, ``derived_from``) plus a content hash and notes.

    Who produced the file, where and when lives in ``generated_by``, whose
    ``versions`` hold the package versions involved. It is never filled inside the
    resolver (to keep resolution deterministic/reproducible, and because
    ``roms_tools`` isn't guaranteed installed there): ``stamp_provenance`` (on
    ``ForgeBlueprint``) records it when the content changes or has never been
    stamped, and a caller carrying a loaded value through a re-resolve passes it
    back in unchanged. ``derived_from`` stays empty -- a forge blueprint's inputs
    are recorded in ``composition``.

    ``forge_version``, ``cstar_version`` and ``roms_tools_version`` are legacy
    fields, no longer stamped (``generated_by.versions`` replaces them). Files
    written before v10 carry them, and they still load and round-trip; stamping
    clears them. ``forge_version`` predates v10: blueprints written by the former
    standalone cstar-forge package recorded a ``git describe`` of its checkout,
    and Forge now ships in ``cstar-ocean`` as ``cstar.applications.forge``.
    """

    forge_version: str | None = None
    cstar_version: str | None = None
    roms_tools_version: str | None = None
    override_files_applied: list[str] = Field(default_factory=list)
    # The scheme-tagged sha256 of the results-affecting data (set on save by
    # any write: ``stamped_for_write``, via ``to_yaml`` or C-Star's generic
    # ``serialize``/``model_to_yaml``). Processing recomputes and compares it to detect
    # hand-edits since write-out.
    content_hash: str | None = None
    notes: str | None = None


# ===========================================================================
# Top-level authoritative config
# ===========================================================================
class ForgeBlueprint(Blueprint):
    """The complete, sufficient, reviewable input to processing -- and the forge
    C-Star application's own blueprint (see ``cstar.orchestration.models.Blueprint``,
    ``cstar.applications.forge.app.ForgeApplication``).

    Round-trips to a single ``forge_blueprint.yaml`` via :meth:`to_yaml` / :meth:`from_yaml`.

    ``model_settings`` is a FLAT mapping of settings sections: ``cppdefs`` (compile
    time) sits at the same level as every namelist section (``lateral_visc``,
    ``bottom_drag``, ``param``, ``ocean_vars``, ``time_stepping``, ``v_sponge``, …).
    It deliberately OMITS the sections that are filled at processing time:
    ``title`` and ``output_root_name`` (derived from name + host scratch path),
    ``s_coord`` (read from the generated grid), and ``grid`` / ``initial`` /
    ``forcing`` (artifact file paths). Validate ``model_settings`` through
    ``cstar.applications.forge.namelist_model.RunTimeSettings`` (after the processing step fills
    the omitted sections) before writing the namelist.
    """

    # Strict by default (overriding the ``Blueprint``/``ConfiguredBaseModel`` base's
    # extra="allow"): an unknown key is a bug in the resolver or a stale file. The
    # ``$schema`` key the base's serializer injects is stripped in
    # ``_migrate_and_clean`` below, before validation ever sees "forbid".
    model_config = ConfigDict(extra="forbid")

    forge_blueprint_version: int = FORGE_BLUEPRINT_VERSION
    application: str = (
        DEFAULT_APPLICATION  # which C-Star application consumes this blueprint
    )
    emitted_application: EmittedApplication = Field(default=DEFAULT_EMITTED_APPLICATION)
    """The C-Star application whose blueprint the run emits. ``ucla_roms_gpu`` is
    experimental and takes its tiling from ``domain.partitioning``. Absent from a
    saved file and from the content hash while it is the default."""
    # The blueprint's canonical name + human description (``Blueprint`` base fields).
    # ``name`` is the single source of truth for every derived name (``casename``,
    # namelist ``title``, ``output_root_name``, ``run_output_dir``, the default
    # working directory, ``B_{name}.yaml``) -- see the properties below. The resolver
    # computes a sensible default (``{model_name}_{grid_name}_{n_procs}procs``) but a
    # user may override it; ``model_name``/``grid_name`` themselves live in
    # ``composition.model.name``/``domain.grid_name`` (they are provenance/functional
    # inputs, not naming inputs, once ``name`` is stored directly).
    name: str
    description: str = PLACEHOLDER_DESCRIPTION
    run: RunWindow
    domain: Domain
    forcing: Forcing
    cdr: CdrSpec = Field(default_factory=CdrSpec)
    carbonate_sensitivity: CarbonateSensitivitySpec | None = Field(default=None)
    """Carbonate sensitivity files for a ``bgc_mode: cdr_lite`` build, when supplied
    at authoring time; ``None`` leaves them to the ``carbonate-sensitivity-from``
    workplan directive. Absent from a saved file and from the content hash while
    unset, so adding the field changed neither."""
    # Resolved list of host-independent source-dataset keys the executor must prepare
    # (forcing/IC sources + topography), e.g. ["GLORYS_REGIONAL", "UNIFIED_BGC", "ETOPO5"].
    # Cache paths resolve at processing from the injected source_data_cache. Results-affecting
    # -> stays IN the hash.
    datasets: list[str] = Field(default_factory=list)
    model_settings: dict[str, Any] = Field(default_factory=dict)  # flat sections
    # n_tracers is NOT stored. ForgeBlueprint.n_tracers derives it from the stored
    # model_settings["param"] (T + S + ntrc_bio + nt_passive + 2*nt_cdr_oae +
    # nt_cdr_dor), a pre-generation count: the CDR-lite counts (nt_cdr_*) are read
    # off the generated CDR forcing, so configure_build derives its own from the
    # live run-time settings and never reads that property. marbl is read from
    # model_settings["cppdefs"]["marbl"].
    code: Code
    composition: Composition = Field(default_factory=Composition)
    # Narrows the ``Blueprint`` base field to forge's block. Pydantic keeps a
    # redeclared field at its base position, so ``to_yaml_str`` moves it to the end.
    provenance: ForgeProvenance = Field(default_factory=ForgeProvenance)

    @model_validator(mode="before")
    @classmethod
    def _migrate_and_clean(cls, data: Any) -> Any:
        """Forward-migrate + strip the injected ``$schema`` key before validation.

        Runs on *every* entry point -- direct construction, ``from_yaml``,
        ``from_yaml_data``, and (critically) C-Star's own
        ``deserialize()``/``model_validate()`` path, which does not go through
        ``ForgeBlueprint.from_yaml`` at all. See
        ``cstar.applications.forge.migration.migrate_forge_blueprint_data``.

        Imported here (inside the method, not at module level) so that a plain
        ``import cstar.applications.forge.blueprint`` never pulls in
        ``migration.py`` -- keeps this module's own import graph light for
        validation-only callers (see
        ``test_forge_blueprint_import_stays_light``).
        """
        if not isinstance(data, dict):
            return data
        data = dict(data)
        data.pop("$schema", None)
        from cstar.applications.forge.migration import migrate_forge_blueprint_data

        return migrate_forge_blueprint_data(data)

    @model_validator(mode="after")
    def _sources_have_their_datasets(self) -> ForgeBlueprint:
        """Every dataset a source needs staged is in ``datasets``.

        Staging prepares exactly ``datasets``, while input generation looks each
        source's dataset key up again (``source_registry.dataset_key_for_source``,
        the rule used here too). The resolver keeps the two in step. A hand edit to a
        source alone (a GLORYS layout, a swapped BGC source, ESPER's salinity
        conditioning switched on) would otherwise fail during input generation,
        after every other dataset was staged. Streamed sources are never staged and
        need no entry.
        """
        snapshot = {
            name.upper(): entry.dataset_key
            for name, entry in self.forcing.resolved_datasets.items()
        }
        staged = {map_source_to_dataset_key(d) for d in self.datasets}
        missing = []
        for where, src in self.forcing.labelled_sources():
            for name in src.dataset_names:
                if resolve_source(name, src.glorys_layout)["streamable"]:
                    continue
                key = dataset_key_for_source(name, src.glorys_layout, snapshot)
                if key in staged or key in UNSTAGED_DATASETS:
                    continue
                shown = src.model_dump(
                    include={"name", "glorys_layout", "esper_salinity_conditioning"}
                )
                desc = ", ".join(f"{k}: {v}" for k, v in shown.items())
                missing.append(f"  {where} ({desc}) needs {key}")
        if missing:
            raise ValueError(
                "these sources need datasets that are not in `datasets`, so input "
                "generation would fail after staging:\n"
                + "\n".join(missing)
                + f"\n`datasets` has: {', '.join(sorted(self.datasets))}. Add the "
                "missing keys to `datasets` (building the blueprint from specs, e.g. "
                "in the wizard, fills it in)."
            )
        return self

    @model_validator(mode="after")
    def _application_fits_partitioning(self) -> ForgeBlueprint:
        """The emitted application and the partitioning agree.

        ``ucla_roms_gpu`` needs a fixed tile layout the GPU model accepts and
        does not use ParallelIO; the CPU application has no
        ``nodes``/``writers_per_node``. One check here, so no later stage
        re-derives it.
        """
        part = self.domain.partitioning
        violations: list[str] = []
        if self.emitted_application != "ucla_roms_gpu":
            for name in GPU_TILING_KEYS:
                if getattr(part, name) is not None:
                    violations.append(
                        f"domain.partitioning.{name} is only for ucla_roms_gpu "
                        f"(emitted_application is {self.emitted_application!r})"
                    )
        else:
            gpu = "the experimental ucla_roms_gpu target"
            if part.n_procs_x is None or part.n_procs_y is None:
                violations.append(
                    f"{gpu} needs n_procs_x and n_procs_y; auto_tiling and "
                    "n_cores are not supported"
                )
            if self.use_pio:
                violations.append(f"{gpu} does not use ParallelIO (use_pio)")
            if part.n_procs_x is not None and part.n_procs_y is not None:
                try:
                    _ = self.tiling
                except ValueError as err:
                    violations.append(f"{gpu} refuses this tiling: {err}")
        if violations:
            raise ValueError("; ".join(violations))
        return self

    @model_validator(mode="after")
    def _require_compile_time_templates(self) -> ForgeBlueprint:
        """``code.templates_compile_time`` is present where the pinned code reads
        ``cppdefs.opt``. Checked here, not on ``Code``, because the pin names a
        release of the codebase ``emitted_application`` builds; a commit hash is
        decided once resolved (:func:`~cstar.applications.forge.engine.blueprint_problems`).
        """
        roms = self.code.roms
        if problem := compile_time_templates_problem(
            self.code.templates_compile_time,
            roms.commit or roms.branch,
            self.emitted_application,
        ):
            raise ValueError(problem)
        return self

    @property
    def tiling(self) -> TilingParameterSet | None:
        """The ``ucla_roms_gpu`` tiling this blueprint emits, or ``None`` for any other
        application. Built from ``domain.partitioning``; ``nodes`` and
        ``writers_per_node`` take ``TilingParameterSet``'s defaults while unset.
        """
        part = self.domain.partitioning
        if (
            self.emitted_application != "ucla_roms_gpu"
            or part.n_procs_x is None
            or part.n_procs_y is None
        ):
            return None
        # Deferred: ``cstar.applications.ucla_roms_gpu`` must stay out of this
        # module's import (see ``test_forge_blueprint_import_stays_light``).
        from cstar.applications.ucla_roms_gpu.models import TilingParameterSet

        extras = {
            name: value
            for name in GPU_TILING_KEYS
            if (value := getattr(part, name)) is not None
        }
        return TilingParameterSet(
            n_procs_x=part.n_procs_x, n_procs_y=part.n_procs_y, **extras
        )

    @field_validator("name")
    @classmethod
    def _sanitize_name(cls, v: str) -> str:
        return sanitize_name(v)

    # ---- derived naming (single source of truth: name + dates) ----
    @property
    def use_pio(self) -> bool:
        """Whether the emitted ROMS build uses ParallelIO, read from the
        ``cppdefs`` section of ``model_settings``.
        """
        return bool((self.model_settings.get("cppdefs") or {}).get("use_pio", False))

    @property
    def n_procs(self) -> int:
        partitioning = self.domain.partitioning
        if partitioning.n_cores is not None:
            return partitioning.n_cores
        if partitioning.n_procs_x is not None and partitioning.n_procs_y is not None:
            return partitioning.n_procs_x * partitioning.n_procs_y
        raise ValueError(
            "cannot determine n_procs: partitioning has neither n_cores nor both "
            "n_procs_x/n_procs_y set"
        )

    @property
    def compute_needs(self) -> ComputeNeeds:
        """What *processing* this blueprint needs (the forge run itself:
        roms-tools input generation), overriding the ``Blueprint`` base default
        of one task.

        The task count is a ballpark, deliberately NOT ``n_procs`` -- that is
        the ROMS partitioning the downstream simulation uses, not what generating
        the inputs needs. See :func:`estimate_forge_cpus`. It is uncapped above
        its floor: because the run is ``single_node``, the launcher clamps it to
        the target partition's CPUs per node.

        The forge run is one Python process (roms-tools on dask's threaded
        scheduler), not an MPI job: it can never use more than one node. Marking
        it ``single_node`` lets C-Star's launcher pin the forge step to
        ``--nodes=1`` instead of requesting extra nodes the run would leave idle.

        When ``domain.grid_file`` is set, ``grid_kwargs`` carries no ``nx``/``ny``/
        ``N`` (a user-supplied grid has no generation-geometry keys -- see
        ``Domain._grid_file_excludes_generation_geometry``); the resolver stamps
        the loaded grid's dims onto ``model_settings["param"]["llm"/"mmm"/"n"]``
        instead, so fall back to those when ``grid_kwargs`` lacks them.
        """
        gk = self.domain.grid_kwargs
        param = self.model_settings.get("param", {}) or {}
        nx = gk.get("nx", param.get("llm", 0))
        ny = gk.get("ny", param.get("mmm", 0))
        nvert = gk.get("N", param.get("n", 0))
        return ComputeNeeds(
            tasks=estimate_forge_cpus(int(nx or 0), int(ny or 0), int(nvert or 0)),
            single_node=True,
        )

    @property
    def n_tracers(self) -> int:
        """Total ROMS tracer count derived from the stored ``model_settings['param']``
        (see :func:`~cstar.applications.forge.namelist_model.n_tracers_from_param`).

        A pre-generation count: the CDR-lite tracer counts (``nt_cdr_oae``/
        ``nt_cdr_dor``) are read off the CDR forcing at generation, so this can
        undercount what the built run has. ``ForgeExecutor.configure_build`` does
        not read it; it derives the count from the live run-time settings.
        """
        # Lazy: keeps importing the schema module light (see the module docstring).
        from cstar.applications.forge.namelist_model import n_tracers_from_param

        return n_tracers_from_param(self.model_settings.get("param", {}) or {})

    @property
    def datestr(self) -> str:
        return f"{self.run.start_date:%Y%m%d}-{self.run.end_date:%Y%m%d}"

    @property
    def casename(self) -> str:
        return f"{self.name}_{self.datestr}"

    def run_output_dir(self, scratch: str | Path) -> Path:
        """Derived at processing time from the host scratch path: ``scratch/casename``."""
        return Path(scratch) / self.casename

    def output_root_name(self, scratch: str | Path) -> str:
        """Namelist ``output_root_name``, derived at processing time:
        ``<run_output_dir>/output/<casename>``.
        """
        return str(self.run_output_dir(scratch) / "output" / self.casename)

    # ---- integrity hash ----
    def _hashed_content(self) -> dict[str, Any]:
        """The *results-affecting* data ``content_hash`` covers: the base blueprint's
        (fields away from their defaults, metadata excluded) without the sections in
        ``_HASH_EXCLUDE`` and the host/transport leaves scrubbed below. Deterministic
        across a YAML round-trip -- used to detect hand-edits between write-out and
        processing.
        """
        data = super()._hashed_content()
        for key in _HASH_EXCLUDE:
            data.pop(key, None)
        # ``location`` (the fetch address — a git URL or, in tests, a local path) is
        # host/transport, not content: the same commit checked out from a different
        # remote (or a local mirror) must hash identically. Only commit/branch/
        # directory/files are results-affecting, so scrub `location` from each code
        # repo before hashing. `file_hashes` (templates_* repos only) is likewise
        # scrubbed: it's a locally-computed cache of the pinned commit/directory/
        # files' own hashes (derived, not independent content) -- adding or dropping
        # it must not perturb `content_hash`. An absent `templates_compile_time`
        # (ucla-roms >= 0.17.0) is at its default, so the dump already leaves it out.
        code = data.get("code")
        if code:
            for repo_key in (
                "roms",
                "marbl",
                "pio",
                "templates_compile_time",
                "templates_run_time",
            ):
                repo = code.get(repo_key)
                if repo:
                    repo.pop("location", None)
                    repo.pop("file_hashes", None)
        # Same rationale as `code.<repo>.location` above: a user-provided file's
        # `location` is host/transport (where the executor finds it on *this*
        # machine), not results-affecting content -- the same file staged at a
        # different path must hash identically. Its `content_hash` leaf (the pin on
        # the file's actual data) stays in and IS what's results-affecting.
        domain = data.get("domain")
        if domain:
            grid_file = domain.get("grid_file")
            if grid_file:
                grid_file.pop("location", None)
        cdr = data.get("cdr")
        if cdr:
            cdr_forcing_file = cdr.get("cdr_forcing_file")
            if cdr_forcing_file:
                cdr_forcing_file.pop("location", None)
        carbonate = data.get("carbonate_sensitivity")
        if carbonate:
            for f in carbonate["files"]:
                f.pop("location", None)
        forcing = data.get("forcing")
        if forcing:
            for river in forcing.get("river") or []:
                custom_file = river.get("custom_file")
                if custom_file:
                    custom_file.pop("location", None)
            # `bypass_validation` (skip roms-tools' post-construction NaN checks)
            # and each bgc source's `serialize_dask` (force that write onto the
            # synchronous dask scheduler) are execution-environment knobs -- they
            # change how the run is performed, not what it produces -- so identical
            # inputs run with different validation/write-scheduler choices must
            # still hash identically. Scrub both from initial_conditions and
            # boundary, same rationale as the `location` scrubs above.
            for section_key in ("initial_conditions", "boundary"):
                section = forcing.get(section_key)
                if section:
                    section.pop("bypass_validation", None)
                    for bs in section.get("bgc_sources") or []:
                        bs.pop("serialize_dask", None)
        return data

    # ---- provenance ----
    def stamp_provenance(self, tool: str) -> ForgeBlueprint:
        """Return this blueprint with its provenance stamped as written by ``tool``.

        Provenance records the event that produced the *content*, so it is
        stamped when the content changed, or when it has never been stamped. While
        the recorded ``content_hash`` still matches and a ``generated_by`` is
        recorded (a resave, an unchanged round trip), ``self`` comes back as is and
        keeps its ``generated_by.id`` and ``generated_at``; a matching hash alone is
        not enough, as any write records it (see :meth:`stamped_for_write`), stamped or
        not. A hash recorded under another scheme (another release's recipe) never
        matches: it cannot tell whether the content changed, and the wizard carries
        a loaded file's provenance onto every edit, so the first save after an
        upgrade stamps the file anew. Otherwise the copy takes the new hash, ``generated_at`` now (UTC) and a
        fresh ``generated_by`` (see :func:`new_generated_by`), and the legacy
        version fields are cleared (``generated_by.versions`` replaces them).
        ``notes`` and ``override_files_applied`` are kept; ``self`` is never
        mutated.
        """
        content_hash = self.content_hash()
        if (
            content_hash == self.provenance.content_hash
            and self.provenance.generated_by is not None
        ):
            return self
        stamped = self.provenance.model_copy(
            update={
                "content_hash": content_hash,
                "generated_at": datetime.now(UTC),
                "generated_by": new_generated_by(tool),
                "forge_version": None,
                "cstar_version": None,
                "roms_tools_version": None,
            }
        )
        return self.model_copy(update={"provenance": stamped})

    def integrity_problem(self) -> str | None:
        """If the recorded integrity hash no longer matches, return a warning message
        (the file appears hand-edited since write-out); otherwise None.

        A hash recorded under another scheme (another release's recipe) cannot be
        compared, so it is not checked; the next save records the current one.
        """
        recorded = self.provenance.content_hash
        if recorded:
            actual = self.content_hash()
            if digest_scheme(recorded) != digest_scheme(actual):
                logger.debug(
                    "forge_blueprint %r records its content hash under another "
                    "scheme (%r); not checked",
                    self.name,
                    digest_scheme(recorded) or "untagged",
                )
            elif recorded != actual:
                return (
                    "forge_blueprint integrity check FAILED: the results-affecting "
                    "data does not match the recorded hash — the file appears to have "
                    f"been hand-edited since it was written (recorded "
                    f"{short_digest(recorded)}…, computed {short_digest(actual)}…). "
                    "Processing will continue with the data as read."
                )
        return None

    def stamped_for_write(self) -> Self:
        """Return this blueprint with ``provenance.content_hash`` recomputed.

        The one place the hash is recorded: it always reflects the content the copy
        holds (the hash itself excludes provenance, so this doesn't perturb it), for
        hand-edit detection. Who wrote the file and when is :meth:`stamp_provenance`'s
        job -- a caller that is producing the file stamps first -- so writing never
        mints a new identity. ``self`` is never mutated.
        """
        provenance = self.provenance.model_copy(
            update={"content_hash": self.content_hash()}
        )
        return self.model_copy(update={"provenance": provenance})

    # ---- serialization ----
    def to_yaml(self, path: str | Path) -> Path:
        """Write the authoritative config to ``path`` and return it."""
        path = Path(path)
        path.write_text(self.to_yaml_str())
        return path

    def to_yaml_str(self) -> str:
        # Serializing records only the fingerprint (see ``stamped_for_write``); who
        # wrote the file and when is ``stamp_provenance``'s job, so writing never
        # mints a new identity.
        stamped = for_writing(self.stamped_for_write())
        # ``exclude_none=False`` keeps explicit nulls, so a field that is unset by
        # default is dropped by name: a saved file simply has no such line (and an
        # earlier build, which forbids unknown keys, still reads a file that does
        # not use the field). The same goes for ``bottom_fill_blend_m`` inside the
        # initial-conditions and boundary sections and for
        # ``code.templates_compile_time`` and ``code.roms_tools``.
        exclude: dict[str, Any] = {
            name: True
            for name in ("working_dir", "carbonate_sensitivity")
            if getattr(stamped, name) is None
        }
        unset_code = {
            name
            for name in ("templates_compile_time", "roms_tools")
            if getattr(stamped.code, name) is None
        }
        if unset_code:
            exclude["code"] = unset_code
        unset_blend = {
            section: {"bottom_fill_blend_m"}
            for section in ("initial_conditions", "boundary")
            if (block := getattr(stamped.forcing, section)) is not None
            and block.bottom_fill_blend_m is None
        }
        if unset_blend:
            exclude["forcing"] = unset_blend
        # ``emitted_application`` likewise (``Partitioning`` drops its own unset GPU
        # fields when dumped).
        if stamped.emitted_application == DEFAULT_EMITTED_APPLICATION:
            exclude["emitted_application"] = True
        data = stamped.model_dump(mode="json", exclude_none=False, exclude=exclude)
        # Pydantic keeps the narrowed ``provenance`` field at its ``Blueprint``
        # base position; saved files have it last. Forge files never populate
        # ``derived_from`` (``composition`` is their record): drop an empty one.
        provenance = data.pop("provenance")
        if not provenance["derived_from"]:
            del provenance["derived_from"]
        data["provenance"] = provenance
        return yaml.safe_dump(data, sort_keys=False, default_flow_style=False)

    @classmethod
    def from_yaml(cls, path: str | Path) -> ForgeBlueprint:
        """Load and validate a ``forge_blueprint.yaml`` (processing entry point).

        Version-check + migration happen automatically via the
        ``_migrate_and_clean`` before-validator -- no need to call
        ``cstar.applications.forge.migration.migrate_forge_blueprint_data`` here.

        A relative ``location`` (a user-supplied file, a code repository on disk)
        resolves against the directory of the file, as it does for every other
        blueprint C-Star loads.
        """
        return cls.model_validate(read_blueprint_raw(path))

    @classmethod
    def from_yaml_data(cls, data: dict[str, Any]) -> ForgeBlueprint:
        """Validate an already-parsed dict (e.g. a browser upload). Same automatic
        migration as :meth:`from_yaml`.
        """
        return cls.model_validate(data)
