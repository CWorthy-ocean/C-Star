"""``ForgeBlueprint`` on-disk-data migrations, split out of ``blueprint.py`` so that
importing the blueprint schema (a light, frequently-hit path -- the wizard's
load-back of a saved ``forge_blueprint.yaml``, ``cstar blueprint schemas``, workplan
deserialization) doesn't need to import this module too, and vice versa: nothing here
is needed to define the schema itself.

``migrate_forge_blueprint_data`` is called lazily (imported inside the method body,
not at module level) from ``ForgeBlueprint._migrate_and_clean`` in ``blueprint.py``,
so a plain ``import cstar.applications.forge.blueprint`` never pulls this module in.
This module, in turn, imports ``blueprint.py`` at module level -- ``FORGE_BLUEPRINT_VERSION``,
``sanitize_name``, ``infer_cdr_mode``, and the ``BgcSourceItem``/``BoundaryForcing``
models (for their ``model_fields``) -- which is safe in that direction since
``blueprint.py`` is fully defined before anything imports this module.
"""

from __future__ import annotations

import warnings
from typing import Any, Final

from cstar.applications.forge.blueprint import (
    _COMPOSITION_SPEC_KINDS,
    FORGE_BLUEPRINT_VERSION,
    BgcSourceItem,
    BoundaryForcing,
    infer_cdr_mode,
    sanitize_name,
)
from cstar.applications.forge.namelist_model import normalize_legacy_sections
from cstar.base.adapter import SchemaAdapter
from cstar.roms.outputs import DEFAULT_CHILD_NAME, child_name_problems

LEGACY_DEFAULT_WORKING_ROOTS: tuple[str, ...] = (
    "~/cstar/_forge_bp_runs",
    "~/cstar-forge-run",
    "~/cstar-forge-data/cstar-forge-run",
)
"""Home-rooted ``working_dir`` defaults that ``ForgeBlueprint`` stored before v9.

The current one (``~/cstar/_forge_bp_runs``) plus the two from earlier renames. A file
carries a root either bare or followed by ``/<name>``; the v8 -> v9 step drops a
``working_dir`` equal to either form (compared as written, ``~`` unexpanded) and keeps
every other value.
"""


def migrate_forge_blueprint_data(data: dict[str, Any] | None) -> dict[str, Any]:
    """Version-check + forward-migrate a parsed ``forge_blueprint.yaml`` dict.

    Rejects a file declaring a *newer* version than this build understands.

    **v2 -> v3**: pre-v3 ``identity`` shape (``model_name``/``grid_name``/
    ``ensemble_id`` instead of a single ``name``) is rewritten to a single derived
    name and ``grid_name`` is moved onto ``domain``, reproducing the exact old
    derived name (including the ``_{ensemble_id:03d}`` suffix) so ``name``/
    ``casename``/``working_dir`` are preserved bit-for-bit for existing files.

    **v3 -> v4**: the ``identity`` sub-model (``name``/``description``) is flattened
    onto the blueprint's own top-level ``name``/``description`` fields -- required by
    ``ForgeBlueprint``'s ``cstar.orchestration.models.Blueprint`` base, which declares
    ``name``/``description`` as its own top-level fields.

    **v4 -> v5**: ``model_settings.cdr_output.do_cdr`` is renamed ``do_cdr_output``
    (matches the ROMS namelist key; ``CdrOutputCfg`` also carries a
    ``validation_alias`` for this spelling, but the migration keeps the on-disk
    dict itself current).

    **v5 -> v6**: no-op beyond the version bump -- the new user-provided-file
    fields (``domain.grid_file``, ``forcing.river[*].custom_file``,
    ``forcing.cdr_forcing_file``) are purely additive and default to ``None``, so
    a v5 file already validates against the v6 schema unchanged.

    **v6 -> v7**: ``forcing.cdr_forcing``/``forcing.cdr_forcing_file`` (if
    present) are popped and moved onto a new top-level ``cdr`` dict, with
    ``mode`` inferred from which one (if either) was populated: a non-null
    ``cdr_forcing`` dict -> ``"yaml"``; else a non-null ``cdr_forcing_file`` ->
    ``"netcdf"``; else -> ``"none"``. A no-op when ``cdr`` is already present
    (e.g. direct keyword construction passing ``cdr=`` explicitly -- never
    overwrite an explicit value with an inferred one).
    **v7 -> v8**: ``forcing.initial_conditions.bgc_source`` (a single ``SourceSpec``
    dict) is rewrapped as ``forcing.initial_conditions.bgc_sources`` (a one-item
    list of ``{"source": <old dict>}``); absent/``None`` becomes an empty list. If
    both keys are present in the same dict (an inconsistent, likely hand-edited
    file -- genuinely already-migrated data would only ever have ``bgc_sources``),
    raises rather than silently discarding ``bgc_source``.
    Also v7 -> v8: ``forcing.boundary`` collapses from a flat, ``type``-
    discriminated list into a single ``BoundaryForcing`` section -- the
    ``type: physics`` entry supplies ``source`` plus the section's plain fields,
    and every ``type: bgc`` entry becomes a ``bgc_sources`` item. An empty list
    becomes ``None`` (a child domain with no boundary forcing).
    **v8 -> v9**: ``working_dir`` is popped when it is one of Forge's old stored
    defaults (:data:`LEGACY_DEFAULT_WORKING_ROOTS`, bare or followed by the
    sanitized run name), so the blueprint runs under C-Star's default working
    directory; any other value is left untouched.
    **v9 -> v10**: ``model_settings.cdr_tracer_output`` is renamed
    ``cdr_lite_output`` and its ``do_cdr_tracer_output`` flag
    ``do_cdr_lite_output`` (ucla-roms 0.9.0 renamed CDR_TRACER to CDR_LITE; Forge's
    vocabulary follows for every release, see
    :func:`~cstar.applications.forge.namelist_model.normalize_legacy_sections`).
    A file carrying both section names, or a legacy flag next to its new name,
    raises. Unlike the earlier steps this one is not version-gated: it runs on every
    load because legacy names can re-enter current-version data through workplan
    blueprint overrides, which merge onto an already-v10 dump and re-validate.
    Also in v10: a composition spec authored by hand was recorded as
    ``name: null``; it becomes ``""`` (``SpecRef.name`` is now a plain string).
    Like the rename, this runs on every load, so a file stamped v10 by a build
    that predates it is still read.
    ``provenance`` gains ``generated_by`` and ``derived_from`` (both optional,
    defaulting to unset/empty) and keeps the legacy
    ``forge_version``/``cstar_version``/``roms_tools_version``. The bump is also
    what makes an older install reject a newer file with the "upgrade" message
    rather than an unknown-key error.
    v11 needs no step: ``pio_settings.pio_stride`` may now be null, which every
    v10 file already satisfies.
    v12 needs no step: ``code.templates_compile_time`` may now be left out, and
    every v11 file carries it; ``emitted_application`` and ``partitioning.nodes``/
    ``writers_per_node`` are optional and absent from every earlier file.
    v13 needs no step: the ``code.roms_tools`` pin is optional and absent from
    every earlier file.
    **v13 -> v14**: ``domain.grid_kwargs_child``, ``metadata_child`` and
    ``nesting_include_pressure_fluxes`` become ``domain.children`` (the one child,
    named by its metadata ``prefix`` when that is a valid child name, else
    ``child``) and ``domain.nest_period`` (see :func:`nest_children_from_legacy`).
    ``extract_file`` and ``extract_root_name`` overrides under
    ``composition.overrides.extract_data`` are dropped: Forge now derives both.

    Idempotent and a no-op on already-current data (e.g. direct keyword
    construction, ``ForgeBlueprint(name=..., ...)``) -- called automatically from a
    ``model_validator(mode="before")`` so it fires on every entry point
    (``from_yaml``, ``from_yaml_data``, and C-Star's own ``deserialize``/
    ``model_validate``), not just ``from_yaml``.

    Note: a migrated file's *recorded* ``provenance.content_hash`` was computed
    without ``domain.grid_name`` in the hashed data, so it no longer matches the
    recomputed hash post-migration -- ``verify_content_hash`` only warns on a
    mismatch, and any write (``to_yaml``, or C-Star's generic ``serialize``)
    recomputes the hash.
    """
    data = dict(data or {})
    version = data.get("forge_blueprint_version")
    if version is not None and version > FORGE_BLUEPRINT_VERSION:
        raise ValueError(
            f"forge_blueprint_version {version} is newer than this build supports "
            f"({FORGE_BLUEPRINT_VERSION}); upgrade cstar-ocean to read this file."
        )

    if version is None or version < 3:
        identity = dict(data.get("identity") or {})
        model_name = identity.get("model_name")
        grid_name = identity.get("grid_name")
        if model_name is not None and grid_name is not None:
            ensemble_id = identity.get("ensemble_id")
            domain = dict(data.get("domain") or {})
            partitioning = domain.get("partitioning") or {}
            n_procs = int(partitioning.get("n_procs_x", 1)) * int(
                partitioning.get("n_procs_y", 1)
            )
            name = f"{model_name}_{grid_name}_{n_procs}procs"
            if ensemble_id is not None:
                name += f"_{int(ensemble_id):03d}"
            domain["grid_name"] = grid_name
            data["domain"] = domain
            data["identity"] = {
                "name": sanitize_name(name),
                "description": identity.get("description", "Generated blueprint"),
            }
        # else: already v3-shaped identity (or no identity at all) -- nothing to do.

    if version is None or version < 4:
        identity = data.pop("identity", None)
        if identity is not None:
            data.setdefault("name", identity.get("name"))
            data.setdefault(
                "description", identity.get("description", "Generated blueprint")
            )

    if version is None or version < 5:
        model_settings = data.get("model_settings")
        if isinstance(model_settings, dict):
            cdr_output = model_settings.get("cdr_output")
            if isinstance(cdr_output, dict) and (
                "do_cdr" in cdr_output and "do_cdr_output" not in cdr_output
            ):
                cdr_output["do_cdr_output"] = cdr_output.pop("do_cdr")

    if (version is None or version < 7) and "cdr" not in data:
        forcing = data.get("forcing")
        if isinstance(forcing, dict):
            old_cdr_forcing = forcing.pop("cdr_forcing", None)
            old_cdr_forcing_file = forcing.pop("cdr_forcing_file", None)
            # Mode inference shared with the resolver's convenience kwargs and
            # ForgeExecutor's direct-construction back-compat (defined below,
            # next to CdrSpec) -- the three entry points can't drift apart.
            data["cdr"] = {
                "mode": infer_cdr_mode(old_cdr_forcing, old_cdr_forcing_file)
            }
            if old_cdr_forcing is not None:
                data["cdr"]["cdr_forcing"] = old_cdr_forcing
            elif old_cdr_forcing_file is not None:
                data["cdr"]["cdr_forcing_file"] = old_cdr_forcing_file
        # else: ``forcing`` isn't a plain dict (e.g. an already-built ``Forcing``
        # instance passed via direct keyword construction) -- nothing to migrate
        # off of it; ``cdr`` stays absent so the field default (mode="none")
        # applies.

    if version is None or version < 8:
        forcing = data.get("forcing")
        if isinstance(forcing, dict):
            migrate_forcing_inputs(forcing.get("initial_conditions"), forcing)

    if version is None or version < 9:
        working_dir = data.get("working_dir")
        if isinstance(working_dir, str):
            legacy_defaults = set(LEGACY_DEFAULT_WORKING_ROOTS)
            if isinstance(run_name := data.get("name"), str):
                legacy_defaults |= {
                    f"{root}/{sanitize_name(run_name)}"
                    for root in LEGACY_DEFAULT_WORKING_ROOTS
                }
            if working_dir.rstrip("/") in legacy_defaults:
                del data["working_dir"]

    if version is None or version < 14:
        if isinstance(legacy_domain := data.get("domain"), dict):
            nest_children_from_legacy(legacy_domain)
        # Older wizards saved these; C-Star always replaced them at run time.
        composition = data.get("composition")
        overrides = (
            composition.get("overrides") if isinstance(composition, dict) else None
        )
        if isinstance(overrides, dict) and isinstance(
            extract := overrides.get("extract_data"), dict
        ):
            for leaf in ("extract_file", "extract_root_name"):
                extract.pop(leaf, None)

    # v9 -> v10, run on every load: ``SpecRef.name`` is a plain string, and a v10
    # build that predates this change still wrote ``name: null``. Raw data only:
    # direct construction passes an already-built Composition.
    composition = data.get("composition")
    if isinstance(composition, dict):
        for field in _COMPOSITION_SPEC_KINDS:
            spec = composition.get(field)
            if isinstance(spec, dict) and spec.get("name") is None:
                spec["name"] = ""

    # v9 -> v10, run on every load rather than gated on ``version < 10``: legacy
    # section names also re-enter at-version data through workplan blueprint
    # overrides (``OverrideTransform`` merges them onto the already-v10 dump).
    model_settings = data.get("model_settings")
    if isinstance(model_settings, dict):
        data["model_settings"] = model_settings = dict(model_settings)
        normalize_legacy_sections(model_settings)

    data["forge_blueprint_version"] = FORGE_BLUEPRINT_VERSION
    return data


def nest_children_from_legacy(domain: dict[str, Any]) -> None:
    """Rewrite the pre-v14 single-child keys IN PLACE as ``children`` / ``nest_period``.

    Shared by :func:`migrate_forge_blueprint_data` (``domain``) and
    :class:`DomainSpecAdapterV1V2` (the spec's top level). The three old keys
    are always dropped. The one child's ``metadata`` (``metadata_child`` laid
    over a ``metadata`` key inside ``grid_kwargs_child``) supplies its name
    (``prefix``) and ``nest_period`` (``period``); ``include_bgc`` follows the
    BGC mode, and any other metadata key is refused, since it can no longer be
    passed to roms-tools.
    """
    child = domain.pop("grid_kwargs_child", None)
    metadata = domain.pop("metadata_child", None)
    pressure_fluxes = domain.pop("nesting_include_pressure_fluxes", False)
    if child is None:
        return
    grid_kwargs = dict(child)
    in_grid_metadata = grid_kwargs.pop("metadata", None)
    meta = {**(in_grid_metadata or {}), **(metadata or {})}
    if unknown := sorted(set(meta) - _LEGACY_NESTING_METADATA):
        raise ValueError(
            f"the child grid's nesting metadata sets {', '.join(unknown)}, which "
            "Forge no longer passes to roms-tools; remove it from the blueprint"
        )
    prefix = meta.get("prefix")
    name = (
        prefix
        if isinstance(prefix, str) and not child_name_problems(prefix)
        else DEFAULT_CHILD_NAME
    )
    domain["children"] = {
        name: {
            "grid_kwargs": grid_kwargs,
            "include_pressure_fluxes": bool(
                pressure_fluxes or meta.get("include_pressure_fluxes")
            ),
        }
    }
    if meta.get("period") is not None:
        domain["nest_period"] = meta["period"]


_LEGACY_NESTING_METADATA = frozenset(
    {"prefix", "period", "include_bgc", "include_pressure_fluxes"}
)


def migrate_forcing_inputs(
    initial_conditions: dict[str, Any] | None, forcing: dict[str, Any] | None
) -> None:
    """Migrate the pre-v8 forcing-input shapes IN PLACE (idempotent).

    Shared by :func:`migrate_forge_blueprint_data` (where ``initial_conditions``
    lives inside ``forcing``) and :class:`ForcingSpecAdapterV1V2` (where a
    ForcingSpec keeps ``initial_conditions`` and ``forcing`` as top-level
    siblings) -- one function, so the two entry points cannot drift.

    * ``initial_conditions.bgc_source`` (a single source dict) is rewrapped as a
      one-item ``bgc_sources`` list; absent/``None`` becomes ``[]``. Both keys
      present at once is an inconsistent, hand-edited file and raises.
    * ``forcing.boundary`` as a flat, ``type``-discriminated list collapses into
      the single ``BoundaryForcing`` section: the ``type: physics`` item supplies
      ``source`` plus the section's plain fields, every ``type: bgc`` item becomes
      a ``bgc_sources`` entry, and an empty list becomes ``None``.

    Already-current data (a ``bgc_sources`` list, a dict-shaped ``boundary``) is
    left untouched, so calling this on migrated input is a no-op.
    """
    ic = initial_conditions
    if isinstance(ic, dict) and "bgc_source" in ic:
        old_bgc_source = ic.pop("bgc_source")
        if "bgc_sources" in ic:
            # Both the pre-v6 singular key and the v6+ list key are present in
            # the same dict -- an inconsistent/hand-edited file, not "already
            # migrated" data (which would only ever have `bgc_sources`).
            # Silently discarding `old_bgc_source` here would lose a real
            # source with no trace; fail loudly instead.
            raise ValueError(
                "initial_conditions has both the pre-v6 'bgc_source' and the "
                "v6+ 'bgc_sources' -- remove whichever is stale before loading "
                "(this file was likely hand-edited)."
            )
        ic["bgc_sources"] = [{"source": old_bgc_source}] if old_bgc_source else []

    # `forcing.boundary` collapsed from a flat, `type`-discriminated list into a
    # single BoundaryForcing section. Main released v6/v7 with the list shape, so
    # real files carry it and DO need converting: the `type: physics` item
    # becomes the section's own source + plain fields, each `type: bgc` item
    # becomes a `bgc_sources` entry.
    if isinstance(forcing, dict) and isinstance(forcing.get("boundary"), list):
        boundary_list = forcing["boundary"]
        non_dict = [b for b in boundary_list if not isinstance(b, dict)]
        if non_dict:
            # The old code silently filtered these out -- an all-non-dict list
            # became `None` (boundary forcing silently vanishing) and a mixed
            # list silently lost whichever entries weren't dicts. Both are data
            # loss with no trace; a malformed file should fail loudly instead.
            raise ValueError(
                f"forcing.boundary has {len(non_dict)} non-dict entr"
                f"{'y' if len(non_dict) == 1 else 'ies'} -- each pre-v8 "
                "boundary item must be a mapping with a 'type' key; fix the "
                "file (this is not a migratable shape)."
            )
        items = boundary_list
        if not items:
            forcing["boundary"] = None
        else:
            phys = next((b for b in items if b.get("type") in (None, "physics")), None)
            if phys is None:
                raise ValueError(
                    "forcing.boundary has no type='physics' entry to convert "
                    "into the v8 BoundaryForcing section source."
                )
            bgc_keys = set(BgcSourceItem.model_fields)
            sect_keys = set(BoundaryForcing.model_fields) - {
                "source",
                "bgc_sources",
            }
            section: dict[str, Any] = {"source": phys.get("source")}
            for k, v in phys.items():
                if k in sect_keys:
                    section[k] = v
            bgc_sources = []
            for idx, b in enumerate(items):
                if b.get("type") != "bgc":
                    continue
                # Per-item keys that a pre-v8 flat boundary item could carry
                # (e.g. per-item regrid overrides) but `BgcSourceItem` has no
                # slot for -- BgcSourceItem only has source/use_vars/
                # bgc_interpolation_method/serialize_dask, the rest of the old
                # per-item shape lived on the section itself. Warn rather than
                # silently drop so a hand-authored override doesn't vanish
                # without a trace.
                dropped = {
                    k: v
                    for k, v in b.items()
                    if k not in bgc_keys
                    and k != "type"
                    and not (v is None or v is False or v == {} or v == [])
                }
                if dropped:
                    src = b.get("source")
                    src_name = src.get("name") if isinstance(src, dict) else src
                    warnings.warn(
                        f"forcing.boundary[{idx}] (source={src_name!r}) sets "
                        f"{sorted(dropped)}, which are being dropped: per-item "
                        "regrid options are not representable on BgcSourceItem; "
                        "set them on the boundary section instead.",
                        stacklevel=2,
                    )
                bgc_sources.append({k: v for k, v in b.items() if k in bgc_keys})
            section["bgc_sources"] = bgc_sources
            forcing["boundary"] = section


SPEC_SCHEMA_1_0_0: Final[str] = "1.0.0"
SPEC_SCHEMA_2_0_0: Final[str] = "2.0.0"


class DomainSpecAdapterV1V2(SchemaAdapter):
    """DomainSpec ``1.0.0`` -> ``2.0.0``: ``grid_kwargs_child``/``metadata_child``/
    ``nesting_include_pressure_fluxes`` become ``children``/``nest_period``
    (:func:`nest_children_from_legacy`).
    """

    @classmethod
    def application(cls) -> str:
        return "DomainSpec"

    @classmethod
    def source(cls) -> str:
        return SPEC_SCHEMA_1_0_0

    @classmethod
    def target(cls) -> str:
        return SPEC_SCHEMA_2_0_0

    @classmethod
    def _migrate_schema(cls, model: dict[str, Any]) -> dict[str, Any]:
        nest_children_from_legacy(model)
        return model


class ForcingSpecAdapterV1V2(SchemaAdapter):
    """ForcingSpec ``1.0.0`` -> ``2.0.0``: the pre-v8 forcing-input shapes
    (``initial_conditions.bgc_source``, a list-shaped ``forcing.boundary``) are
    rewritten by :func:`migrate_forcing_inputs`.
    """

    @classmethod
    def application(cls) -> str:
        return "ForcingSpec"

    @classmethod
    def source(cls) -> str:
        return SPEC_SCHEMA_1_0_0

    @classmethod
    def target(cls) -> str:
        return SPEC_SCHEMA_2_0_0

    @classmethod
    def _migrate_schema(cls, model: dict[str, Any]) -> dict[str, Any]:
        migrate_forcing_inputs(model.get("initial_conditions"), model.get("forcing"))
        return model


class OutputSpecAdapterV1V2(SchemaAdapter):
    """OutputSpec ``1.0.0`` -> ``2.0.0``: the pre-ucla-roms-0.9.0 section
    ``cdr_tracer_output`` is renamed ``cdr_lite_output``
    (:func:`~cstar.applications.forge.namelist_model.normalize_legacy_sections`).
    """

    @classmethod
    def application(cls) -> str:
        return "OutputSpec"

    @classmethod
    def source(cls) -> str:
        return SPEC_SCHEMA_1_0_0

    @classmethod
    def target(cls) -> str:
        return SPEC_SCHEMA_2_0_0

    @classmethod
    def _migrate_schema(cls, model: dict[str, Any]) -> dict[str, Any]:
        normalize_legacy_sections(model)
        return model


class ModelSpecAdapterV1V2(SchemaAdapter):
    """ModelSpec ``1.0.0`` -> ``2.0.0``: the same rename as
    :class:`OutputSpecAdapterV1V2`, inside ``model_settings``.
    """

    @classmethod
    def application(cls) -> str:
        return "ModelSpec"

    @classmethod
    def source(cls) -> str:
        return SPEC_SCHEMA_1_0_0

    @classmethod
    def target(cls) -> str:
        return SPEC_SCHEMA_2_0_0

    @classmethod
    def _migrate_schema(cls, model: dict[str, Any]) -> dict[str, Any]:
        if isinstance(settings := model.get("model_settings"), dict):
            normalize_legacy_sections(settings)
        return model


SPEC_MIGRATIONS: Final[tuple[type[SchemaAdapter], ...]] = (
    DomainSpecAdapterV1V2,
    ForcingSpecAdapterV1V2,
    OutputSpecAdapterV1V2,
    ModelSpecAdapterV1V2,
)
"""The catalog spec migrations, read by ``cstar.catalog.spec_schema``. A spec
field rename adds an adapter here and bumps its kind's major in
``SPEC_SCHEMA_VERSIONS``. Each adapter must leave content already at its target
unchanged: catalog readers return content without ``schema_version``, and
``build_forge_blueprint`` reads what it is given as unversioned."""
