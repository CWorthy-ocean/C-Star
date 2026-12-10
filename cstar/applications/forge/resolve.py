"""
Resolver: ``build_forge_blueprint`` — assemble a validated :class:`ForgeBlueprint`
from the composable specs (a ModelSpec + a domain selection + a run window).

This is the *collection / curation* half of the planned split (see
``docs/dev-notes/forge-blueprint-inventory.md``). It is intentionally **dependency-light**: it
reads the ModelSpec YAML directly and computes everything it can from plain inputs,
so a UI backend or a user's laptop can assemble and review a config without ROMS /
roms_tools installed or built (``ForgeBlueprint`` itself now imports
``cstar.orchestration.models.Blueprint`` -- ``cstar-ocean`` is a required pip
dependency of this package regardless, see ``pyproject.toml``, so this doesn't add a
new heavy install; it's the ROMS/MARBL build + roms_tools stack this stays free of).
The only value that needs a grid (``dt`` via the CFL criterion, which needs the grid
spacing ``ds``) is optional: pass ``dt=`` to stay fully lightweight, or leave it
``None`` to have it computed (lazily importing ``roms_tools`` + ``cstar.applications.forge.util``).

What this does NOT do (by design — it is host- and artifact-independent):
* no machine / path resolution (done at processing time, on the run host),
* no source downloads or grid/forcing file generation (processing),
* no ``s_coord`` / file paths / ``title`` / ``output_root_name`` (filled at
  processing or derived from the blueprint's own ``name``).

NOTE: the dataset registry below is a *snapshot* of ``cstar.applications.forge.source_datasets``
mappings, duplicated here to keep this module importable without the heavy stack.
It should be unified with ``source_datasets.py`` once the two-phase refactor lands.
"""

from __future__ import annotations

import copy
import logging
import math
import warnings
from collections.abc import Mapping
from pathlib import Path
from typing import TYPE_CHECKING, Any, get_args

import yaml
from pydantic import TypeAdapter

from cstar.applications.forge.blueprint import (
    DEFAULT_EMITTED_APPLICATION,
    NESTING_PERIOD_DEFAULT,
    PLACEHOLDER_DESCRIPTION,
    BgcSourceItem,
    BoundaryForcing,
    CarbonateSensitivitySpec,
    CdrSpec,
    Code,
    CodeRepo,
    Composition,
    Domain,
    Forcing,
    ForgeBlueprint,
    ForgeProvenance,
    InitialConditions,
    NestedChild,
    NestedChildren,
    OpenBoundaries,
    PackagePin,
    Partitioning,
    ResolvedDataset,
    RiverForcingItem,
    RunWindow,
    SourceSpec,
    SpecRef,
    SurfaceForcingItem,
    TemplateRepo,
    TidalForcingItem,
    TopographySource,
    UserProvidedFile,
    children_include_pressure_fluxes,
    infer_cdr_mode,
    require_grid_file_vertical_coordinate,
    roms_pin_reads_cppdefs_opt,
    sanitize_name,
    vert_kwargs_from_grid_kwargs,
)
from cstar.applications.forge.engine import (
    CHILD_VERTICAL_KWARGS,
    check_derived_overrides,
    known_derived_values,
)

# Canonical CDR-output diagnostics helper lives in namelist_model (forge side) so
# the executor can share it.
from cstar.applications.forge.namelist_model import (
    GPU_PRECHECK_SECTIONS,
    BgcMode,
    NamelistConsistencyError,
    RunTimeSettingsV0_12_0,
    bgc_mode_from_cppdefs,
    canonical_output_sections_for_precheck,
    cdr_nz_chd_from_file,
    cdr_releases_time_interpolation,
    check_bgc_tracer_count,
    check_cdr_forcing_mode,
    check_cdr_lite_mode_roms,
    check_cdr_lite_sections,
    check_cdr_output_sections,
    check_cdr_releases,
    check_constant_fe,
    check_diagnostics_pio,
    check_forcing_coverage,
    check_marbl_bgc_inputs,
    check_marbl_only_outputs,
    check_marbl_step_averages,
    check_output_cadence,
    check_output_streams_divide_rst,
    check_restoring_flux_output,
    check_rst_period_divisible,
    check_settings_supported,
    check_upscaled_cdr_lite_tracer_counts,
    cppdefs_for_precheck,
    drop_shared_ts_output_keys,
    ensure_cdr_output_marbl_diagnostics,
    namelist_ref_for_application,
    normalize_legacy_sections,
    online_carbonate_sensitivity_requested,
    output_precheck_applies_to,
    prune_version_gated_sections,
    river_tracer_floor,
    run_time_settings_for_ref,
    zero_bgc_inputs_warning,
)

# Source-name resolution (alias map, metadata, streamable) — single source of truth,
# dependency-free.
from cstar.applications.forge.source_registry import (
    DERIVED_BGC_SOURCES,
    resolve_dataset_key,
    resolve_source,
    snapshot_applies,
)
from cstar.applications.ucla_roms_gpu.models import APP_NAME as GPU_APP_NAME
from cstar.base.utils import netcdf_format
from cstar.roms.namelist import (
    gpu_namelist_schema_for_ref,
    is_commit_hash,
    long_child_name_problems,
    roms_version_from_ref,
)
from cstar.roms.outputs import DEFAULT_CHILD_NAME
from cstar.roms.precheck import (
    AVERAGES_END_ON_MARBL_STEP_MIN_ROMS,
    check_gpu_features,
    is_whole_multiple,
    marbl_step,
)

if TYPE_CHECKING:
    from collections.abc import Sequence
    from datetime import datetime

    from cstar.roms.outputs import CarbonateSensitivityFile

log = logging.getLogger(__name__)

# Default repo serving the render templates: this repository, whose bundled copy
# lives at `cstar/additional_files/templates/forge/`. Every bundled ModelSpec pins
# `templates_commit:` to a C-Star commit whose templates are the bundled copy
# (normally a release commit) and authors `file_hashes` of the
# files at that commit (see `ModelTemplates.file_hashes`); ``_build_code`` copies
# those hashes into `TemplateRepo.file_hashes`, and the executor stages from the
# bundled copy when it matches them, fetching `location`@`templates_commit` only
# when it does not (an older or newer C-Star build than the pin). Until a
# ModelSpec pins a commit, we track branch `main`.
DEFAULT_TEMPLATE_REPO = CodeRepo(
    location="https://github.com/CWorthy-ocean/C-Star.git", branch="main"
)


# Source-name resolution is single-sourced in ``source_registry`` (a lightweight,
# dependency-free module also used by ``source_data``) — no duplicate table here.
def _resolve_dataset_key(name: str, glorys_layout: str | None = None) -> str:
    return resolve_dataset_key(name, glorys_layout)


def _resolved_dataset(name: str, glorys_layout: str | None = None) -> ResolvedDataset:
    return ResolvedDataset(**resolve_source(name, glorys_layout))


def _parse_source(block: Any) -> SourceSpec:
    """A ModelSpec ``source`` block: a bare name string or a dict.

    Forwards every ``SourceSpec`` field a source dict may carry -- ``path`` (a
    custom dataset path, or the required PyESPER package directory for an
    ``ESPER`` source), ``constants`` (a ``name="constants"`` source's value
    mapping), ``time_resolution`` (a GLORYS restoring source's monthly/daily choice),
    and ``esper_method``/``esper_equation``/``esper_salinity_conditioning``
    (an ``ESPER`` source's PyESPER knobs) -- not just ``name``/``climatology``/
    ``glorys_layout``, so a
    constants/ESPER/custom-path source authored via the wizard (or any
    ``forcing_inputs`` caller) actually reaches ``SourceSpec`` instead of being
    silently dropped.
    """
    name: str | None
    if isinstance(block, str):
        name = block
        d: dict[str, Any] = {}
    else:
        d = dict(block or {})
        name = d.get("name")
    kw: dict[str, Any] = {
        "name": name,
        "climatology": bool(d.get("climatology", False)),
        "glorys_layout": d.get("glorys_layout"),
    }
    if d.get("path"):
        kw["path"] = d["path"]
    if d.get("constants"):
        kw["constants"] = d["constants"]
    if d.get("time_resolution"):
        kw["time_resolution"] = d["time_resolution"]
    if d.get("esper_method"):
        kw["esper_method"] = d["esper_method"]
    if d.get("esper_equation"):
        kw["esper_equation"] = d["esper_equation"]
    kw["esper_salinity_conditioning"] = bool(d.get("esper_salinity_conditioning"))
    return SourceSpec(**kw)


def _normalize_user_file(
    value: str | Path | dict[str, Any] | UserProvidedFile, label: str
) -> UserProvidedFile:
    """Normalize a user-supplied netCDF reference into a :class:`UserProvidedFile`.

    Accepts the same three forms every user-provided-file field takes: a bare
    ``str``/``Path`` (hashed here via ``hash_netcdf_contents`` -- the file must
    exist at authoring time, else a clear ``FileNotFoundError``); a plain dict
    already carrying ``location``/``content_hash`` (trusted as-is, e.g. the
    wizard's rebuild path -- no rehashing); or an existing ``UserProvidedFile``
    instance (passed through unchanged). ``label`` names the field in the raised
    error message.
    """
    if isinstance(value, UserProvidedFile):
        return value
    if isinstance(value, dict):
        return UserProvidedFile(**value)

    from cstar.base.digest import hash_netcdf_contents

    path = Path(value)
    if not path.exists():
        raise FileNotFoundError(
            f"{label} {path} does not exist; a user-provided file must be "
            "readable at authoring time so its contents can be hashed into "
            "the blueprint."
        )
    return UserProvidedFile(location=str(path), content_hash=hash_netcdf_contents(path))


def find_carbonate_sensitivity_files(
    directory: Path,
) -> list[CarbonateSensitivityFile]:
    """The joined carbonate sensitivity files under ``directory``, in file-name
    order (the time order of their timestamps).

    Per-rank tiles of a partitioned file are skipped: Forge stages whole files
    (ROMS under ParallelIO reads one joined CDF-5 file per dataset). Shared by
    the resolver and the wizard's path box.

    Raises ``NotADirectoryError`` if ``directory`` is not a directory and
    ``FileNotFoundError`` if it holds no joined file.
    """
    # Lazy: the file-name convention lives with the transforms, which pull in
    # the orchestration layer.
    from cstar.roms.outputs import CarbonateSensitivityFile

    if not directory.is_dir():
        raise NotADirectoryError(f"not a directory: {directory}")
    found = CarbonateSensitivityFile.find(directory) or ()
    joined = [f for f in found if not f.is_partitioned]
    if not joined:
        raise FileNotFoundError(
            f"carbonate_sensitivity: no joined {CarbonateSensitivityFile.LABEL} "
            f"files in {directory} ({len(found)} per-rank tile file(s) skipped). "
            "Expected the output of a UCLA-ROMS run with MARBL and cdr_gas_exch_output "
            f"enabled, named <root>{CarbonateSensitivityFile.SUFFIX}."
            "<14-digit timestamp>.nc."
        )
    return joined


def _normalize_carbonate_sensitivity(
    value: str
    | Path
    | Sequence[str | Path]
    | CarbonateSensitivitySpec
    | dict[str, Any],
) -> CarbonateSensitivitySpec:
    """Normalize a user-supplied carbonate sensitivity selection into a
    :class:`CarbonateSensitivitySpec`.

    Accepts a directory (scanned for ``_cdrgas`` files, see
    :func:`find_carbonate_sensitivity_files`), a single file path, a sequence of
    file paths (kept in the given order), a ``{"files": [...]}`` dict, or a spec.
    Paths are hashed here and must exist; a dict's entries and a spec are
    otherwise trusted as-is, like every other user-provided file (see
    :func:`_normalize_user_file`).
    """
    if isinstance(value, CarbonateSensitivitySpec):
        return value
    label = "carbonate_sensitivity file"
    if isinstance(value, dict):
        files = value.get("files")
        if isinstance(files, (list, tuple)):
            value = {
                **value,
                "files": [_normalize_user_file(f, label=label) for f in files],
            }
        return CarbonateSensitivitySpec(**value)

    if isinstance(value, (str, Path)):
        path = Path(value).expanduser()
        if path.is_dir():
            paths = [f.path for f in find_carbonate_sensitivity_files(path)]
        else:
            paths = [path]
    else:
        paths = [Path(p).expanduser() for p in value]
    missing = [str(p) for p in paths if not p.is_file()]
    if missing:
        raise FileNotFoundError(
            "carbonate_sensitivity must be a directory or existing netCDF files; "
            f"not found: {', '.join(missing)}"
        )
    return CarbonateSensitivitySpec(
        files=[_normalize_user_file(p, label=label) for p in paths]
    )


def _check_carbonate_sensitivity_applies(
    bgc_mode: BgcMode, settings: dict[str, Any]
) -> None:
    """Reject carbonate sensitivity files for a build that does not read them.

    Only ``bgc_mode: cdr_lite`` reads them (as surface forcing); a MARBL build
    that sets ``cdr_lite.cdr_online_carbonate_sensitivity`` computes them
    online instead. Raises ``ValueError`` listing every problem.
    """
    problems: list[str] = []
    if bgc_mode != "cdr_lite":
        problems.append(
            f'bgc_mode is "{bgc_mode}": only bgc_mode "cdr_lite" reads carbonate '
            "sensitivities from files"
        )
    if online_carbonate_sensitivity_requested(settings):
        problems.append(
            "cdr_lite.cdr_online_carbonate_sensitivity is on: ROMS computes the "
            "sensitivities online from MARBL, so there are no files to read"
        )
    if problems:
        raise ValueError(
            "carbonate_sensitivity was supplied, but:\n- " + "\n- ".join(problems)
        )


def _nested_children_problems(
    nested: dict[str, NestedChild], settings_cls: type[Any], use_pio: bool
) -> list[str]:
    problems = []
    if not issubclass(settings_cls, RunTimeSettingsV0_12_0) and list(nested) not in (
        [],
        [DEFAULT_CHILD_NAME],
    ):
        problems.append(
            f"children {', '.join(nested)}: ucla-roms before 0.12.0 reads one child, "
            f"named {DEFAULT_CHILD_NAME!r}"
        )
    sizes = {name: child.grid_kwargs["N"] for name, child in nested.items()}
    if not use_pio and len(set(sizes.values())) > 1:
        problems.append(
            f"children have different N ({sizes}): without PIO ucla-roms needs the "
            "same N for all of them"
        )
    return problems


def _warn_user_files_need_pio_conversion(bp: ForgeBlueprint, use_pio: bool) -> None:
    """Warn once if a byte-copied user file is not classic-format netCDF under PIO.

    ``use_pio=True`` ROMS reads inputs through PnetCDF, which only reads classic
    (CDF-1/2/5) files; Forge converts a copy of any other format to CDF-5 when
    staging. Only files readable here are checked -- a dict/instance-form
    ``UserProvidedFile`` is trusted as-is and may exist only on the executor host.
    """
    if not use_pio:
        return
    # grid_file is excluded: the executor re-serializes grids through roms-tools'
    # PIO-aware save, so its on-disk format never reaches ROMS.
    files: list[tuple[str, UserProvidedFile]] = []
    if bp.cdr.cdr_forcing_file is not None:
        files.append(("cdr_forcing_file", bp.cdr.cdr_forcing_file))
    if bp.carbonate_sensitivity is not None:
        files.extend(
            (f"carbonate_sensitivity[{i}]", f)
            for i, f in enumerate(bp.carbonate_sensitivity.files)
        )
    files.extend(
        (f"river[{i}] custom_file", river.custom_file)
        for i, river in enumerate(bp.forcing.river)
        if river.custom_file is not None
    )
    problems: list[str] = []
    for label, f in files:
        path = Path(f.location).expanduser()
        try:
            fmt = netcdf_format(path)
        except OSError:
            continue  # absent/unreadable here: advisory only, the executor verifies
        if not fmt.is_classic:
            problems.append(f"{label}: {path} is {fmt}")
    if problems:
        warnings.warn(
            "use_pio=True requires classic-format (CDF-5) netCDF input files, but "
            + "; ".join(problems)
            + ". Forge will convert a copy of each to CDF-5 with `nccopy -k cdf5` "
            "when staging (the original is left untouched) and will abort the run "
            "if that conversion fails. To avoid the automatic conversion, rewrite "
            "the file as CDF-5 yourself: `nccopy -k cdf5 in.nc out.nc`.",
            UserWarning,
            stacklevel=2,
        )


def _deep_merge(base: dict[str, Any], override: dict[str, Any]) -> dict[str, Any]:
    """Recursively merge ``override`` into ``base`` (override wins). Returns base.

    Values taken from ``override`` are deep-copied (mirroring the executor's
    ``_deep_merge_settings_dict``): assigning by reference would alias e.g. a
    whole OutputSpec section dict into every blueprint resolved from it, so a
    later in-place edit of one resolved ``model_settings`` could silently
    mutate the shared spec dict and cross-contaminate other resolves.
    """
    for k, v in (override or {}).items():
        if isinstance(v, dict) and isinstance(base.get(k), dict):
            _deep_merge(base[k], v)
        else:
            base[k] = copy.deepcopy(v)
    return base


def _with_current_section_names(
    settings: dict[str, Any] | None, source: str
) -> dict[str, Any]:
    """A deep copy of a settings dict entering the resolver (the run-time
    overrides, which are not a spec file) with legacy section names renamed
    (:func:`normalize_legacy_sections`); warns once per ``source`` when it
    renamed anything, since settings still using them predate ucla-roms 0.9.0.
    """
    settings = copy.deepcopy(settings or {})
    if renamed := normalize_legacy_sections(settings):
        log.warning(
            "%s uses legacy settings section(s) %s; ucla-roms 0.9.0 renamed "
            "CDR_TRACER to CDR_LITE, so they were renamed on load. Update the "
            "OutputSpec/ModelSpec to the new names.",
            source,
            ", ".join(f"{old!r} -> {new!r}" for old, new in renamed.items()),
        )
    return settings


def load_model_spec_data(model_path: str | Path) -> dict[str, Any]:
    """Read a ModelSpec file into a plain dict (no heavy deps).

    A ModelSpec is a single YAML file with two top-level sections: ``code``
    (roms/marbl/pio + template refs) and ``model_settings`` (flat, mirrors
    ``ForgeBlueprint.model_settings`` 1:1 -- no separate compile/run-time defaults
    files to resolve). Returns ``{"model_name": <entry name>, "model": <file dict>}``,
    the entry name being the catalog's (``spec_entry_name``): the file's stem; the
    model is at the current ModelSpec schema (``read_model_spec``).
    """
    # Deferred, as cstar.catalog is not otherwise needed to resolve a blueprint.
    from cstar.applications.forge.models import read_model_spec
    from cstar.catalog.domain_catalog import spec_entry_name

    model_path = Path(model_path)
    model_name = spec_entry_name(model_path)
    data = yaml.safe_load(model_path.read_text()) or {}
    return {
        "model_name": model_name,
        "model": read_model_spec(data, model_name, model_path),
    }


# Sections that are filled at processing time (host/artifact/identity-derived) and
# therefore omitted from the stored, flat model_settings.
_PROCESSING_FILLED_SECTIONS = (
    "grid",
    "initial",
    "forcing",
    "s_coord",
    "title",
    "output_root_name",
)

# The "output settings" spec (OutputSpec): whole model_settings sections that are
# output controls, plus the MARBL output write-lists (a partial of marbl_bgc).
OUTPUT_SECTIONS = (
    "ocean_vars",
    "surf_flux",
    "diagnostics",
    "stdout_diag",
    "ts_output",
    "frc_output",
    "cdr_output",
    "cdr_lite_output",
    "cdr_gas_exch_output",
    "upscale_output",
    "zslice",
    "random_output",
)
OUTPUT_MARBL_FIELDS = ("marbl_tracers_to_write", "marbl_diagnostics_to_write")
# BGC output-write-control fields: OutputSpec's partial of the `bgc` section (the
# rest -- nbgc_flx/interp_frc/xco2air_default -- are ModelSpec physics defaults).
OUTPUT_BGC_FIELDS = (
    "wrt_his",
    "output_period_his",
    "nrpf_his",
    "wrt_avg",
    "output_period_avg",
    "nrpf_avg",
    "wrt_his_dia",
    "output_period_his_dia",
    "nrpf_his_dia",
    "wrt_avg_dia",
    "output_period_avg_dia",
    "nrpf_avg_dia",
)
# Sections OutputSpec owns only *partially* (the rest of the section stays a
# ModelSpec default): section name -> the fields OutputSpec supplies.
PARTIAL_OUTPUT_SECTIONS: dict[str, tuple[str, ...]] = {
    "marbl_bgc": OUTPUT_MARBL_FIELDS,
    "bgc": OUTPUT_BGC_FIELDS,
}


def extract_output_settings(model_settings: dict[str, Any]) -> dict[str, Any]:
    """Pull the output-settings subset out of a full model_settings dict (used to
    seed an OutputSpec catalog entry and to gather the spec for save).
    """
    out: dict[str, Any] = {}
    for sec in OUTPUT_SECTIONS:
        if sec in model_settings:
            out[sec] = copy.deepcopy(model_settings[sec])
    for sec, fields in PARTIAL_OUTPUT_SECTIONS.items():
        src = model_settings.get(sec, {}) or {}
        partial = {f: src[f] for f in fields if f in src}
        if partial:
            out[sec] = copy.deepcopy(partial)
    return out


# ``river_frc``/``cdr_frc`` namelist run-time defaults: these are Forcing-owned (not
# a model-level physics default), but the fields are required by
# ``namelist_model.RunTimeSettings`` and their presence/counts (river_source/nriv,
# cdr_source/ncdr_parm) are only knowable at *generation* time from the actual
# roms-tools output -- so the resolver seeds this disabled baseline (matching a
# forcing with no rivers/CDR), which a ForcingSpec may override with its own
# top-level ``river_frc``/``cdr_frc`` block, and which generation then overwrites
# in turn (see ``GENERATION_DERIVED_LEAF_KEYS`` in ``forge_blueprint_engine.py``).
_RIVER_FRC_DEFAULT: dict[str, Any] = {
    "river_source": False,
    "analytical": False,
    "nriv": 0,
    "rvol_vname": "river_volume",
    "rvol_tname": "river_time",
    "rtrc_vname": "river_tracer",
    "rtrc_tname": "river_time",
}
_CDR_FRC_DEFAULT: dict[str, Any] = {
    "cdr_source": False,
    "cdr_file": "cdr.nc",
    "ncdr_parm": 1,
    "forcing_depth_profiles": False,
    "forcing_3d": False,
    "forcing_parameterized": True,
    "time_interpolation": False,
    "relocate_to_wet_pts": True,
    "cdr_volume": False,
    "cdrvol_vname": "cdr_volume",
    "cdrvol_tname": "cdr_time",
    "cdrtrc_vname": "cdr_tracer",
    "cdrtrc_tname": "cdr_time",
    "cdrflx_vname": "cdr_trcflx",
    "cdrflx_tname": "cdr_time",
    "cdr_loc_lon": "cdr_lon",
    "cdr_loc_lat": "cdr_lat",
    "cdr_loc_dep": "cdr_dep",
    "cdr_scl_hor": "cdr_hsc",
    "cdr_scl_vrt": "cdr_vsc",
    "nz_chd": 50,
}

# ``extract_data`` (child-grid nesting extraction) is likewise a required namelist
# section whose active values come from a *second, separately-selected* DomainSpec
# (the nesting children's grid_kwargs, passed as children) rather than the
# domain/forcing being resolved -- so, like river_frc/cdr_frc, the resolver seeds
# this disabled baseline and the nesting block below overwrites it when child grids
# are actually provided. Its *_chd values are
# placeholders ROMS never reads while do_extract is off.
_EXTRACT_DATA_DEFAULT: dict[str, Any] = {
    "do_extract": False,
    "extract_file": "sample_edata.nc",
    "nrpf": 24,
    "n_chd": 90,
    "theta_s_chd": 5.0,
    "theta_b_chd": 2.0,
    "hc_chd": 250.0,
    "extract_period": NESTING_PERIOD_DEFAULT,
    "extract_root_name": "child",
}


def read_cdr_forcing_yaml(source: str | Path) -> dict[str, Any]:
    """Read a roms-tools ``CDRForcing.to_yaml(...)`` dump into a plain kwargs dict.

    ``source`` may be a filesystem path to the YAML file, or the raw YAML text itself
    (e.g. content read from an uploaded file). The roms-tools dump is multi-document
    (a version-header doc, then a ``CDRForcing:`` doc); this pulls out the inner
    mapping and strips ``_tracer_metadata`` (written by ``to_yaml`` for human
    readability, not a ``CDRForcing`` constructor field). Dates are left as-is (ISO
    strings or YAML-native datetimes) — roms-tools coerces either.

    Deliberately pure-``yaml`` (no ``roms_tools`` import) to keep this module's
    dependency-light guarantee; validating the result as an actual ``CDRForcing``
    is the caller's job (the wizard does this eagerly on upload).
    """
    path = Path(source)
    try:
        is_path = path.exists()
    except OSError:  # pragma: no cover - defensive (e.g. NUL bytes in "path")
        is_path = False
    text = path.read_text() if is_path else str(source)

    docs = [d for d in yaml.safe_load_all(text) if d]
    block = next(
        (d["CDRForcing"] for d in docs if isinstance(d, dict) and "CDRForcing" in d),
        None,
    )
    if block is None:
        raise ValueError(
            "Uploaded file is not a roms-tools CDRForcing YAML dump (no top-level "
            "'CDRForcing:' document found)."
        )
    block = dict(block)
    block.pop("_tracer_metadata", None)
    return block


def with_cdr_lite_tracer_set(cdr_spec: CdrSpec) -> CdrSpec:
    """``cdr_spec`` with ``tracer_set="cdr_lite"`` defaulted onto every
    tracer-perturbation release of a ``"simple"`` CDR forcing that doesn't name
    its own tracer set.

    A release without ``tracer_set`` is a MARBL release (roms-tools' default),
    which a ``bgc_mode: cdr_lite`` build has no tracers for. The other modes
    carry their own tracer sets (a roms-tools YAML dump, a pre-made file), so
    they are left as authored and the generation step rejects a MARBL axis. The
    caller's dict is not mutated.

    Raises ``ValueError`` naming every ``"volume"`` release: CDR-lite tracers are
    fed by tracer-perturbation releases only, and roms-tools would reject the
    tag on a volume release with a less direct message.
    """
    forcing = copy.deepcopy(cdr_spec.cdr_forcing or {})
    releases = forcing.get("releases")
    if cdr_spec.mode != "simple" or not isinstance(releases, list):
        return cdr_spec
    volume = [
        repr(r.get("name", "<unnamed>"))
        for r in releases
        if isinstance(r, dict) and r.get("release_type") == "volume"
    ]
    if volume:
        raise ValueError(
            "CDR-lite tracers are fed by tracer-perturbation releases; volume "
            "releases are not supported in bgc_mode cdr_lite "
            f"(volume releases: {', '.join(volume)})."
        )
    forcing["releases"] = [
        {**release, "tracer_set": "cdr_lite"}
        if isinstance(release, dict)
        and "tracer_set" not in release
        and release.get("release_type", "tracer_perturbation") == "tracer_perturbation"
        else release
        for release in releases
    ]
    return cdr_spec.model_copy(update={"cdr_forcing": forcing})


# A blueprint's description is read in a list of blueprints: one line, and past
# about this many characters ``default_blueprint_description`` leaves parts out.
_DESCRIPTION_LENGTH = 120
_BGC_MODE_PHRASES: dict[BgcMode, str] = {
    "marbl": "MARBL",
    "none": "no BGC",
    "cdr_lite": "CDR-lite",
}
_COUNT_WORDS = ("one", "two", "three", "four", "five", "six", "seven", "eight", "nine")


def default_blueprint_description(bp: ForgeBlueprint) -> str:
    """One line describing ``bp`` for an ocean modeler skimming a list of blueprints.

    ``build_forge_blueprint`` gives a blueprint this description when its caller
    passes none, and the wizard shows it until its user types their own. It names
    the grid, the grid size with its approximate spacing, the run window, the model
    preset, the BGC mode, the forcing preset and any CDR release, for example
    ``wio-toy, 20x20x10 grid at ~400 km, 2012-01-02 to 2012-01-06, roms-marbl-0.13,
    MARBL, simple-bgc-demo, one alkalinity release``. Past about 120 characters it
    leaves out the forcing preset, then the model preset.

    It reads only the blueprint's own fields, never a grid or a file, so it is cheap
    enough for every resolve, and it leaves out a part it cannot describe (a grid
    file's size, a spec authored from scratch) rather than fail.
    """
    cppdefs = bp.model_settings.get("cppdefs") or {}
    # (text, drop rank): rank 0 always stays; higher ranks go first, rank 1 last.
    parts: list[tuple[str | None, int]] = [
        (bp.domain.grid_name, 0),
        (_grid_phrase(bp.domain.grid_kwargs), 0),
        (f"{bp.run.start_date:%Y-%m-%d} to {bp.run.end_date:%Y-%m-%d}", 0),
        (bp.composition.model.name.removesuffix("-default") or None, 1),
        (_BGC_MODE_PHRASES[bgc_mode_from_cppdefs(cppdefs)], 0),
        (bp.composition.forcing.name or None, 2),
        (_cdr_phrase(bp.cdr), 0),
    ]
    kept = [(text, rank) for text, rank in parts if text]
    for rank in (2, 1):
        if len(", ".join(text for text, _ in kept)) <= _DESCRIPTION_LENGTH:
            break
        kept = [(text, r) for text, r in kept if r != rank]
    return ", ".join(text for text, _ in kept)


def _positive(value: Any) -> float | None:
    """``value`` as a positive finite number, or ``None`` if it is not one."""
    try:
        number = float(value)
    except (TypeError, ValueError):
        return None
    return number if number > 0 and math.isfinite(number) else None


def _grid_phrase(grid_kwargs: Mapping[str, Any]) -> str | None:
    """``"20x20x10 grid at ~400 km"`` from roms-tools grid kwargs (sizes in km), or
    ``None`` without ``nx``/``ny`` (a user-provided grid file).
    """
    nx, ny, n = (_positive(grid_kwargs.get(k)) for k in ("nx", "ny", "N"))
    if nx is None or ny is None:
        return None
    phrase = "x".join(f"{d:.0f}" for d in (nx, ny, n) if d is not None) + " grid"
    size_x, size_y = (_positive(grid_kwargs.get(k)) for k in ("size_x", "size_y"))
    if size_x is None or size_y is None:
        return phrase
    return f"{phrase} at ~{_spacing_phrase(size_x / nx, size_y / ny)}"


def _spacing_phrase(dx_km: float, dy_km: float) -> str:
    """``"400 km"`` for near-square cells, ``"83x500 km"`` (x by y) otherwise; in
    metres when the cells are under a kilometre.
    """
    lo, hi = sorted((dx_km, dy_km))
    scale, unit = (1, "km") if hi >= 1 else (1000, "m")

    def number(km: float) -> str:
        value = km * scale
        return f"{value:.0f}" if value >= 10 else f"{value:.2g}"

    if hi <= 1.1 * lo:
        return f"{number((dx_km + dy_km) / 2)} {unit}"
    return f"{number(dx_km)}x{number(dy_km)} {unit}"


def _cdr_phrase(cdr: CdrSpec) -> str | None:
    """``"one alkalinity release"`` and the like, or ``None`` without CDR forcing."""
    if cdr.mode == "none":
        return None
    if cdr.mode == "netcdf":
        return "CDR forcing from a file"
    if cdr.mode == "upscaled":
        return "upscaled CDR"
    releases = (cdr.cdr_forcing or {}).get("releases")
    if not isinstance(releases, list | tuple) or not releases:
        return "CDR forcing"
    kinds = {_release_kind(release) for release in releases}
    noun = f"{kinds.pop()} release" if len(kinds) == 1 else "CDR release"
    n = len(releases)
    count = _COUNT_WORDS[n - 1] if n <= len(_COUNT_WORDS) else str(n)
    return f"{count} {noun}" + ("" if n == 1 else "s")


def _release_kind(release: Any) -> str:
    """What a roms-tools CDR release adds, by the tracers it names: ``alkalinity``
    (any ``ALK``), ``DIC`` (``DIC`` without ``ALK``), ``dye`` (a passive release),
    else ``CDR``.
    """
    if not isinstance(release, Mapping):
        return "CDR"
    if release.get("tracer_set") == "passive":
        return "dye"
    tracers = {
        tracer
        for field in ("tracer_fluxes", "tracer_concentrations")
        if isinstance(values := release.get(field), Mapping)
        for tracer in values
    }
    if "ALK" in tracers:
        return "alkalinity"
    return "DIC" if "DIC" in tracers else "CDR"


def _align_cdr_output_to_marbl_step(
    settings: dict[str, Any], *, roms_ref: str | None
) -> None:
    """Move the averaged ``_cdr`` stream of ``settings`` onto MARBL steps.

    For a stream Forge turns on itself: ucla-roms >= 0.13.0 stops at startup
    unless ``cdr_output.output_period`` is a whole multiple of the MARBL timestep
    it uses (see
    :func:`~cstar.applications.forge.namelist_model.check_marbl_step_averages`). The period becomes the
    shortest such multiple, not shorter than the period, that divides the stream's
    file length (``nrpf * output_period``), and ``nrpf`` shrinks so each file
    still covers that length, which keeps the restart-rollover precheck satisfied.
    When no multiple fits, ``settings`` is left for the precheck to report.
    Releases before 0.13.0 are left alone; aligning refuses nothing, so an
    unresolved commit hash counts as the latest release.
    """
    version = roms_version_from_ref(roms_ref)
    if version is not None and version < AVERAGES_END_ON_MARBL_STEP_MIN_ROMS:
        return
    cdr_out = settings.get("cdr_output") or {}
    if not cdr_out.get("do_avg") or cdr_out.get("monthly_averages"):
        return
    dt = (settings.get("time_stepping") or {}).get("dt")
    marbl_timestep = (settings.get("marbl_bgc") or {}).get("marbl_timestep")
    period = cdr_out.get("output_period")
    nrpf = cdr_out.get("nrpf")
    if dt is None or marbl_timestep is None or period is None or nrpf is None:
        return
    if dt <= 0 or period <= 0:
        return
    step = marbl_step(dt, marbl_timestep)
    if is_whole_multiple(period, step):
        return
    file_length = nrpf * period
    multiple = math.ceil(period / step)
    while multiple * step <= file_length:
        if is_whole_multiple(file_length, multiple * step):
            cdr_out["output_period"] = multiple * step
            cdr_out["nrpf"] = round(file_length / (multiple * step))
            log.info(
                "Writing the _cdr averages every %g s (%d per file) instead of every "
                "%g s (%d per file): ucla-roms >= 0.13.0 averages only over whole "
                "MARBL steps, here %g s (marbl_timestep %g s rounded down to a "
                "multiple of dt %g s).",
                cdr_out["output_period"],
                cdr_out["nrpf"],
                period,
                nrpf,
                step,
                marbl_timestep,
                dt,
            )
            return
        multiple += 1


def build_forge_blueprint(
    *,
    model_path: str | Path,
    grid_name: str,
    grid_kwargs: dict[str, Any],
    open_boundaries: dict[str, bool],
    partitioning: dict[str, Any],
    start_date: datetime,
    end_date: datetime,
    model_reference_date: datetime | None = None,
    name: str | None = None,
    description: str | None = None,
    cdr: dict[str, Any] | CdrSpec | None = None,
    cdr_forcing: dict[str, Any] | None = None,
    cdr_forcing_yaml: str | Path | None = None,
    forcing_inputs: dict[str, Any] | None = None,
    output_settings: dict[str, Any] | None = None,
    children: dict[str, Any] | None = None,
    nest_period: float = Domain.model_fields["nest_period"].default,
    grid_kwargs_parent: dict[str, Any] | None = None,
    grid_file: str | Path | dict[str, Any] | UserProvidedFile | None = None,
    cdr_forcing_file: str | Path | dict[str, Any] | UserProvidedFile | None = None,
    carbonate_sensitivity: str
    | Path
    | Sequence[str | Path]
    | CarbonateSensitivitySpec
    | dict[str, Any]
    | None = None,
    topography_path: str | None = None,
    topography_source: str | TopographySource = TopographySource.ETOPO5,
    use_pio: bool | None = None,
    bgc_mode: BgcMode | None = None,
    roms_ref: str | None = None,
    marbl_ref: str | None = None,
    run_time_overrides: dict[str, Any] | None = None,
    compile_time_overrides: dict[str, Any] | None = None,
    dt: float | None = None,
    v_sponge: float | None = None,
    grid: Any = None,
    templates_repo: CodeRepo | None = None,
    composition: Composition | None = None,
    provenance: ForgeProvenance | None = None,
    roms_tools: PackagePin | None = None,
) -> ForgeBlueprint:
    """Resolve the composable specs into a validated, host-independent ``ForgeBlueprint``.

    Parameters mirror the logical inputs a UI would collect. ``dt`` may be supplied
    directly (fully lightweight); if ``None`` it is computed from the CFL criterion,
    which lazily imports ``roms_tools`` (to build the grid for ``ds``) and
    ``cstar.applications.forge.util``.

    ``bgc_mode`` is a per-run toggle mirroring ``use_pio``: it overwrites
    ``cppdefs.marbl`` and gates whether ``code.marbl`` is populated (raising if
    ``"marbl"`` is requested but the ModelSpec has no ``code.marbl`` repository).
    ``"none"`` and ``"cdr_lite"`` raise if the resolved forcing selection still
    requests BGC forcing (a bgc-type surface/boundary item, an IC bgc_source, or a
    river with ``include_bgc=True``); both also force ``cppdefs.nhy_forcing``/
    ``nox_forcing`` off regardless of the ModelSpec/advanced-settings default.
    ``"cdr_lite"`` is a build without MARBL whose only extra tracers are
    ucla-roms' dedicated CDR-lite tracers: it compiles ``CDR_LITE``
    (``cppdefs.cdr_lite``), needs a CDR forcing (``cdr``) with ``cdr_lite``
    releases (or, on ucla-roms >= ``UPSCALED_CDR_WITHOUT_MARBL_MIN_ROMS``, the
    ``"upscaled"`` mode) and ucla-roms >= ``CDR_LITE_MODE_MIN_ROMS``, and, in the
    ``"simple"`` CDR mode, defaults every release's ``tracer_set`` to
    ``"cdr_lite"``. The tracer counts and the CDR-lite output stream are derived
    later, from the generated CDR forcing (``ForgeExecutor.configure_build``); in
    the ``"upscaled"`` mode nothing is generated, so the counts must be passed
    (``run_time_overrides={"param": {"nt_cdr_oae": ..., "nt_cdr_dor": ...}}``,
    matching the child's CDR-lite tracers) and a build without them is rejected
    here. If ``None`` (the default), it falls back to the ModelSpec's own
    ``bgc_mode`` (itself defaulting to ``"marbl"``) -- the ModelSpec is the single
    source of the default; pass an explicit value to override it for one run.

    ``roms_ref``/``marbl_ref`` are per-run checkout-target overrides (commit hash,
    tag, or branch) for ``code.roms``/``code.marbl``. If ``None`` (the default),
    the ModelSpec's own pin is snapshotted verbatim; when set, the override is
    stored in ``commit`` with ``branch`` cleared (C-Star's CodeRepository treats
    all three as the same checkout target). ``marbl_ref`` only takes effect when
    ``bgc_mode == "marbl"`` (otherwise ``code.marbl`` is not populated at all).

    ``use_pio`` is a per-run toggle mirroring ``bgc_mode``: it overwrites
    ``cppdefs.use_pio`` and gates whether ``code.pio`` is populated (raising if PIO
    is requested but the ModelSpec has no ``code.pio`` repository). If ``None`` (the
    default), it falls back to the ModelSpec's own ``use_pio`` (itself defaulting to
    ``False``) -- the ModelSpec is the single source of the default; pass an
    explicit value to override it for one run.

    ``partitioning["auto_tiling"]`` (default ``False``) overwrites ``cppdefs.auto_tiling``,
    ucla-roms 0.5.0's MPI_MASKING cppdef: ROMS picks NP_XI/NP_ETA at runtime from the
    land mask instead of the fixed decomposition, so ``np_xi``/``np_eta`` are written
    as placeholder ``1``s. Requires ``use_pio=True`` and ``partitioning["n_cores"]``,
    which is derived as ``n_procs_x * n_procs_y`` when an explicit grid is supplied
    instead (both may be given only when consistent). The emitted blueprint always
    carries ``n_cores`` alone (the resolved ``Partitioning`` is stricter than
    C-Star's: ``n_procs_x``/``n_procs_y`` are nulled under ``auto_tiling``).
    ``n_procs_x``/``n_procs_y`` are required only when ``auto_tiling`` is off, and
    ``n_cores`` is rejected when it is off.
    ``partitioning["nodes"]``/``["writers_per_node"]`` are for a ``ucla_roms_gpu``
    ModelSpec only: the emitted blueprint's ``tiling.nodes``/``writers_per_node``.

    ``cdr`` is the full CDR-forcing selection (a :class:`CdrSpec` or an
    equivalent dict, e.g. a catalog CDR-spec entry's data), covering all five
    modes ("none"/"simple"/"yaml"/"netcdf"/"upscaled" -- see ``CdrSpec.mode``'s
    docstring). ``cdr_forcing``/``cdr_forcing_yaml``/``cdr_forcing_file`` remain
    as documented conveniences for the two-mode subset they've always covered
    (generated-from-dict/yaml -> "yaml", or a pre-made file -> "netcdf"); passing
    ``cdr`` together with any of the three raises ``ValueError`` (supply one or
    the other, not both). A ``cdr`` dict's own ``cdr_forcing``/``cdr_forcing_file``
    sub-values get the same treatment the convenience kwargs get below (
    ``_tracer_metadata`` stripped from ``cdr_forcing``; ``cdr_forcing_file``
    normalized via :func:`_normalize_user_file`) before validating as a
    :class:`CdrSpec`; a ``CdrSpec`` instance is used as-is.

    ``cdr_forcing_yaml``, if given, takes precedence over ``cdr_forcing``: it is a
    path to (or the raw text of) a roms-tools ``CDRForcing.to_yaml(...)`` dump, read
    via :func:`read_cdr_forcing_yaml`. This is the wizard's upload path made
    resolver-native; a caller may pass either kwarg, not both meaningfully at once.
    Both funnel into ``CdrSpec(mode="yaml", ...)`` -- "simple" mode (an authored,
    not-uploaded, kwargs dict) is reachable only via ``cdr=``.

    ``name`` is the blueprint's canonical name (``ForgeBlueprint.name``, a top-level
    field); if omitted, this computes and sanitizes the default
    (``{model_name}_{grid_name}_{n_procs}procs``). ``description`` works the same
    way: if omitted or empty, the blueprint gets
    :func:`default_blueprint_description`, a one-line summary of what it resolved to.

    ``model_reference_date`` is the ROMS model reference date (t=0), passed to every
    rt object that accepts it. If ``None`` (the default), ``RunWindow`` falls back to
    its own default (2000-01-01, the roms-tools default).

    ``v_sponge`` and ``dt`` are both domain-owned numerics with the same pattern:
    if ``None`` (the default), each is derived from the grid -- ``v_sponge`` from
    grid spacing via ``cstar.applications.forge.util.compute_v_sponge_from_grid``, ``dt``
    from the CFL criterion via :func:`cfl_dt`; pass an explicit value (e.g. one
    restored from a saved DomainSpec) to use it verbatim instead. The resolver is
    the sole writer of both ``domain.v_sponge`` / ``domain.dt`` and the identical
    ``model_settings["v_sponge"]["v_sponge"]`` /
    ``model_settings["time_stepping"]["dt"]`` leaves -- each pair is always
    written together and must never diverge.

    ``provenance`` is carried into the blueprint unchanged; ``None`` (the
    default) yields a fresh, unstamped :class:`ForgeProvenance`. The resolver
    never stamps it, to stay deterministic and independent of what is installed --
    ``ForgeBlueprint.stamp_provenance`` does, when the blueprint is written. A
    caller re-resolving a loaded or previously saved blueprint passes its
    provenance back in, so the original stamp survives until the content changes.

    ``roms_tools`` is carried into ``code.roms_tools`` unchanged; ``None`` (the
    default) leaves the blueprint unpinned. The resolver never reads the installed
    roms-tools version, to stay deterministic: a caller that composes a new
    blueprint passes the installed version, and one re-resolving a loaded blueprint
    passes that blueprint's own pin (or ``None``) back in.

    ``grid_file``, if given, is a user-supplied pre-made grid netCDF used in place
    of one Forge would otherwise generate from ``grid_kwargs``. A ``str``/``Path``
    is normalized into a :class:`UserProvidedFile` by hashing the file's contents
    (``cstar.base.digest.hash_netcdf_contents``) -- the file must exist
    at authoring time. A dict or ``UserProvidedFile`` carrying both ``location``
    and ``content_hash`` is trusted as-is (the wizard passes this to avoid
    rehashing on every rebuild). Either way, the grid is loaded once here
    (``rt.Grid(filename=..., **vert)``, where ``vert`` is the theta_s/theta_b/
    hc/N subset of ``grid_kwargs`` -- see :func:`vert_kwargs_from_grid_kwargs`)
    to read back ``nx``/``ny``/``N`` for ``model_settings["param"]`` and, when
    ``dt``/``v_sponge`` are not supplied explicitly, ``size_x``/``size_y`` for
    their derivation -- which raises a clear ``ValueError`` if the file lacks
    those attrs (a hand-made file roms-tools never wrote), since there is then
    no way to derive them and an explicit value must be passed instead. A grid
    that loads with no vertical coordinate (a file without the vertical attrs,
    under a roms-tools that no longer fills in defaults) raises a
    ``ValueError`` unless ``grid_kwargs`` supplies all four vertical-coord keys
    (:func:`require_grid_file_vertical_coordinate`).
    ``grid_kwargs`` itself must then carry only the vertical-coord keys (the
    schema validator rejects generation-geometry keys and nesting alongside
    ``grid_file`` -- see ``Domain._grid_file_excludes_generation_geometry``).

    ``cdr_forcing_file``, if given, is a user-supplied pre-made CDR-forcing netCDF
    used in place of building one via ``rt.CDRForcing`` from ``cdr_forcing``/
    ``cdr_forcing_yaml``. Normalized into a :class:`UserProvidedFile` the same way
    as ``grid_file`` (see :func:`_normalize_user_file`) -- a ``str``/``Path`` is
    hashed here (must exist at authoring time), a dict/``UserProvidedFile`` is
    trusted as-is. Mutually exclusive with ``cdr_forcing``/``cdr_forcing_yaml``
    (raised here, before ``CdrSpec``'s own validator would, so the caller gets
    a resolver-level message); like a set ``cdr_forcing``, it sets
    ``cppdefs.cdr_forcing = True``, and with MARBL it also implies
    ``do_cdr_output=True`` and ensures the CDR-output MARBL diagnostics (without
    MARBL the mode is rejected or accepted by ``check_cdr_forcing_mode``).

    ``carbonate_sensitivity``, if given, lists the carbonate sensitivity files a
    ``bgc_mode == "cdr_lite"`` build reads as surface forcing (the ``_cdrgas``
    files of a UCLA-ROMS run with MARBL). Normally it is left out: the
    ``carbonate-sensitivity-from`` workplan directive supplies them at run time.
    Accepts a directory (scanned for joined ``_cdrgas`` files; an error if it has
    none), a single file path, a sequence of file paths (kept in order), a
    ``{"files": [...]}`` dict or a :class:`CarbonateSensitivitySpec`. Paths are
    hashed here and must exist; a dict's entries and a spec are trusted as-is, like
    ``cdr_forcing_file``. Raises ``ValueError`` when the build is not
    ``bgc_mode == "cdr_lite"`` or sets ``cdr_lite.cdr_online_carbonate_sensitivity``.
    """
    if children and not (math.isfinite(nest_period) and nest_period > 0):
        raise ValueError(
            f"nest_period {nest_period!r} must be a finite positive number of seconds"
        )
    if cdr is not None and (
        cdr_forcing is not None
        or cdr_forcing_yaml is not None
        or cdr_forcing_file is not None
    ):
        raise ValueError(
            "cdr and cdr_forcing/cdr_forcing_yaml/cdr_forcing_file are mutually "
            "exclusive; supply either a full cdr= selection or the individual "
            "convenience kwargs, not both."
        )

    def _strip_tracer_metadata(d: dict[str, Any]) -> dict[str, Any]:
        # defensive strip -- a caller may hand us a dict copied straight from a
        # to_yaml() dump (which still carries the human-readable metadata block).
        return {k: v for k, v in d.items() if k != "_tracer_metadata"}

    if cdr is not None:
        if isinstance(cdr, CdrSpec):
            cdr_spec = cdr
        else:
            cdr_kwargs = dict(cdr)
            # A catalog CDR-spec entry (catalog.cdr_data(name)) carries a
            # `description` provenance key that isn't part of CdrSpec (which is
            # extra="forbid") -- drop it so cdr= accepts the dict verbatim.
            cdr_kwargs.pop("description", None)
            raw_cdr_forcing = cdr_kwargs.get("cdr_forcing")
            if raw_cdr_forcing is not None:
                cdr_kwargs["cdr_forcing"] = _strip_tracer_metadata(raw_cdr_forcing)
            raw_cdr_forcing_file = cdr_kwargs.get("cdr_forcing_file")
            if raw_cdr_forcing_file is not None:
                cdr_kwargs["cdr_forcing_file"] = _normalize_user_file(
                    raw_cdr_forcing_file, label="cdr.cdr_forcing_file"
                )
            cdr_spec = CdrSpec(**cdr_kwargs)
    else:
        if cdr_forcing_file is not None and (
            cdr_forcing is not None or cdr_forcing_yaml is not None
        ):
            raise ValueError(
                "cdr_forcing_file and cdr_forcing/cdr_forcing_yaml are mutually "
                "exclusive; supply either a generated-CDR config or a pre-made "
                "CDR-forcing file, not both."
            )

        if cdr_forcing_yaml is not None:
            cdr_forcing = read_cdr_forcing_yaml(cdr_forcing_yaml)
        elif cdr_forcing is not None:
            cdr_forcing = _strip_tracer_metadata(cdr_forcing)

        cdr_forcing_file_obj = (
            _normalize_user_file(cdr_forcing_file, label="cdr_forcing_file")
            if cdr_forcing_file is not None
            else None
        )
        # Mode inference shared with the v6->v7 migration and ForgeExecutor's
        # direct-construction back-compat (infer_cdr_mode lives next to CdrSpec).
        cdr_spec = CdrSpec(
            mode=infer_cdr_mode(cdr_forcing, cdr_forcing_file_obj),
            cdr_forcing=cdr_forcing,
            cdr_forcing_file=cdr_forcing_file_obj,
        )

    spec = load_model_spec_data(model_path)
    model = spec["model"]
    model_name = spec["model_name"]
    if bgc_mode is None:
        bgc_mode = model.get("bgc_mode", "marbl")
    # Three modes now: an unknown value would otherwise fall through every
    # ``== "marbl"`` test and silently build a physics-only run.
    if bgc_mode not in get_args(BgcMode):
        raise ValueError(
            f"bgc_mode must be one of {list(get_args(BgcMode))}, got {bgc_mode!r}."
        )
    if bgc_mode == "cdr_lite":
        cdr_spec = with_cdr_lite_tracer_set(cdr_spec)
    if use_pio is None:
        use_pio = bool(model.get("use_pio", False))
    # ModelSpec no longer embeds a default forcing/output selection -- a ForcingSpec and
    # an OutputSpec must always be supplied explicitly (from the catalog or hand-authored).
    if forcing_inputs is None:
        raise ValueError(
            "forcing_inputs is required: ModelSpec no longer provides a default "
            "forcing -- select or supply a ForcingSpec (e.g. catalog.forcing_data(name))."
        )
    if not output_settings:
        raise ValueError(
            "output_settings is required: ModelSpec no longer provides default output "
            "settings -- select or supply an OutputSpec (e.g. catalog.output_data(name))."
        )
    # Specs read from the catalog arrive migrated; a caller that parsed its own
    # spec file may not have, so the resolver guarantees the schema itself.
    from cstar.catalog.spec_schema import read_spec

    inputs = read_spec("ForcingSpec", forcing_inputs, "forcing_inputs")
    output_settings = read_spec("OutputSpec", output_settings, "output_settings")

    # The child's vertical coordinates build the child grid and fill this parent's
    # extract_data.*_chd. roms-tools fills a missing one from defaults it keeps
    # private, which a copy here would drift from, so the parent must state them.
    nested = TypeAdapter(NestedChildren).validate_python(children or {})
    for child_name, child in nested.items():
        if missing := [k for k in CHILD_VERTICAL_KWARGS if k not in child.grid_kwargs]:
            raise ValueError(
                f"child {child_name!r} grid_kwargs is missing {', '.join(missing)}: "
                f"give the child grid's {', '.join(CHILD_VERTICAL_KWARGS)}, which "
                "this parent writes into its namelist (extract_data) for the child "
                "it feeds."
            )

    # ----- optional user-provided grid file ----------------------------------
    # Normalize `grid_file` into a UserProvidedFile, then load the grid ONCE
    # (nx/ny/N/dt/v_sponge derivation below all read from this single object
    # rather than re-opening the file or re-hashing it).
    grid_file_obj: UserProvidedFile | None = None
    loaded_grid: Any = None
    if grid_file is not None:
        grid_file_obj = _normalize_user_file(grid_file, label="grid_file")

        vert = vert_kwargs_from_grid_kwargs(grid_kwargs)
        if grid is not None and not vert:
            # A caller (the wizard, rebuilding on every widget edit) may pass the
            # already-loaded grid to avoid re-reading the netCDF each rebuild.
            # Vertical keys in grid_kwargs win over however that grid was loaded:
            # the executor loads the file with them, so the namelist's N must too.
            loaded_grid = grid
        else:
            import roms_tools as rt

            loaded_grid = rt.Grid(filename=grid_file_obj.location, **vert)
        require_grid_file_vertical_coordinate(loaded_grid, grid_file_obj.location)

    if loaded_grid is not None:
        nx = loaded_grid.nx
        ny = loaded_grid.ny
        nvert = loaded_grid.N
    else:
        nx = grid_kwargs["nx"]
        ny = grid_kwargs["ny"]
        nvert = grid_kwargs["N"]
    npx = partitioning.get("n_procs_x")
    npy = partitioning.get("n_procs_y")
    auto_tiling = bool(partitioning.get("auto_tiling", False))
    n_cores = partitioning.get("n_cores")
    if auto_tiling and not use_pio:
        raise ValueError("partitioning.auto_tiling requires use_pio=True")
    if not auto_tiling and n_cores is not None:
        raise ValueError("partitioning.n_cores is only accepted with auto_tiling")
    if not auto_tiling and (npx is None or npy is None):
        raise ValueError(
            "partitioning.n_procs_x and partitioning.n_procs_y are required "
            "unless partitioning.auto_tiling is enabled"
        )
    if auto_tiling:
        # Graceful path for callers that switch auto_tiling on while still
        # carrying an explicit n_procs_x/n_procs_y grid (e.g. a saved
        # DomainSpec/blueprint): derive n_cores from the product rather than
        # making the user multiply by hand. When both are given they must
        # agree; the emitted Partitioning always carries only n_cores
        # (n_procs_x/n_procs_y are nulled below).
        if n_cores is None:
            if npx is None or npy is None:
                raise ValueError(
                    "partitioning.auto_tiling requires partitioning.n_cores "
                    "(or both n_procs_x/n_procs_y to derive it from)"
                )
            n_cores = npx * npy
        elif npx is not None and npy is not None and npx * npy != n_cores:
            raise ValueError(
                f"partitioning.n_cores={n_cores} is inconsistent with "
                f"n_procs_x*n_procs_y={npx * npy}; with auto_tiling, set "
                "n_cores alone (or a matching n_procs_x/n_procs_y pair)"
            )

    # ----- derived numerics --------------------------------------------------
    if dt is None:
        dt = cfl_dt(grid_kwargs, loaded_grid if loaded_grid is not None else grid)
    # total_seconds, not .days: a sub-day run window must not round to ntimes == 0.
    ntimes = round((end_date - start_date).total_seconds() / dt)
    # v_sponge default = grid spacing (m) / 10 -- a caller (e.g. the wizard, restoring
    # a user override saved into a DomainSpec) may pass an explicit value instead.
    if v_sponge is None:
        if loaded_grid is not None and loaded_grid.size_x is None:
            raise ValueError(
                "v_sponge was not provided and the grid_file grid has no size_x "
                "(a hand-made file roms-tools never wrote that attr to) -- "
                "derivation from grid spacing is impossible; pass v_sponge= "
                "explicitly."
            )
        v_sponge = _compute_v_sponge_default(grid_kwargs, loaded_grid)

    # ----- flat model_settings ----------------------------------------------
    settings: dict[str, Any] = copy.deepcopy(model.get("model_settings") or {})
    for sec in _PROCESSING_FILLED_SECTIONS:
        settings.pop(sec, None)
    settings["time_stepping"] = {"ntimes": ntimes, "dt": dt, "ndtfast": 60, "ninfo": 1}
    # v_sponge is domain-owned (grid-derived or the caller's explicit value), so it
    # replaces whatever the ModelSpec carries; the section's other keys
    # (v_sponge_trc) are the ModelSpec's, kept for the overrides below.
    settings["v_sponge"] = {**(settings.get("v_sponge") or {}), "v_sponge": v_sponge}

    # ----- schema selection inputs -------------------------------------------
    # The pinned ucla-roms ref decides which run-time settings tier applies (it
    # selects what gets pruned below), whether CDR forcing is allowed without
    # MARBL and what the upscaled mode writes for cdr_nz_chd, so derive it before
    # the CDR settings.
    roms_block = (model.get("code") or {}).get("roms") or {}
    pinned_roms_ref = roms_ref or roms_block.get("commit") or roms_block.get("branch")
    # str(): YAML can load a numeric-looking pin (e.g. 1.0) as a number. A
    # commit-hash pin keeps the newest tier here (the wizard rebuilds on every
    # keystroke, so no clone): process_forge_blueprint and configure_build
    # resolve it to its release (release_ref_for_remote), re-prune, and set the
    # upscaled cdr_nz_chd below.
    code_roms_ref = str(pinned_roms_ref) if pinned_roms_ref is not None else None
    effective_roms_ref = code_roms_ref
    # The application the blueprint runs with (the ModelSpec's own default when the
    # spec does not say). A GPU spec keys the tier and every version gate below on
    # the ucla-roms release whose namelist its roms-marbl-gpu pin reads; code.roms
    # keeps the roms-marbl-gpu pin itself.
    application = model.get("application", DEFAULT_EMITTED_APPLICATION)
    if effective_roms_ref is not None:
        effective_roms_ref = namelist_ref_for_application(
            application, effective_roms_ref
        )
    # river_frc/cdr_frc are Forcing-owned, not a ModelSpec default: seed the disabled
    # baseline, then let the ForcingSpec's own top-level river_frc/cdr_frc (if any)
    # override it. Generation later overwrites the presence/count leaves for real
    # (see _RIVER_FRC_DEFAULT/_CDR_FRC_DEFAULT docstring above).
    settings["river_frc"] = _deep_merge(
        copy.deepcopy(_RIVER_FRC_DEFAULT), inputs.get("river_frc") or {}
    )
    settings["cdr_frc"] = _deep_merge(
        copy.deepcopy(_CDR_FRC_DEFAULT), inputs.get("cdr_frc") or {}
    )
    if cdr_spec.mode == "upscaled":
        # Upscaled CDR tracers come from C-Star's runtime orchestrator, not from
        # anything Forge generates -- no generation step runs to derive these
        # values (unlike "simple"/"yaml"/"netcdf", where _generate_cdr_forcing/
        # _generate_cdr_forcing_from_custom_file overwrite the presence/count
        # leaves for real -- see GENERATION_DERIVED_LEAF_KEYS in
        # forge_blueprint_engine.py). This resolver call is therefore the SINGLE
        # source of these statics. C-Star's orchestrator symlinks the real,
        # run-specific CDR forcing file to the fixed "cdr.nc" name at run time
        # (the same filename a generated/custom-file CDR run also opens -- see
        # CDR_FORCING_NETCDF_STEM in input_generator.py), so ROMS always opens "cdr.nc"
        # regardless of which CDR mode produced it.
        settings["cdr_frc"].update(
            {
                "cdr_source": True,
                "cdr_file": "cdr.nc",
                "forcing_depth_profiles": True,
                "forcing_parameterized": False,
                "cdr_volume": False,
                # Each profile is a single-point release at the nearest parent
                # point, and a child-boundary column can sit over parent land:
                # relocation moves such a release to the nearest wet point
                # instead of aborting ("CDR release on land"), as ucla-roms #390
                # recommends. A release whose nearest point is wet stays where
                # it is (ucla-roms 0.2.0 onwards).
                "relocate_to_wet_pts": True,
            }
        )
        # The level count is the child grid's, which Forge cannot see. From
        # ucla-roms 0.11.0 cdr_nz_chd = 0 reads it from the file's s_rho, and any
        # other value that disagrees with the file aborts at init; earlier
        # releases keep the seeded value and need it to match the child. A
        # commit hash's release is unknown here, so configure_build decides.
        if not is_commit_hash(effective_roms_ref) and cdr_nz_chd_from_file(
            effective_roms_ref
        ):
            settings["cdr_frc"]["nz_chd"] = 0
    # extract_data (child-grid nesting) is Domain-owned when active (the nesting
    # block below overwrites it from the children); seed the
    # disabled baseline here so it's always present when not nesting.
    settings["extract_data"] = copy.deepcopy(_EXTRACT_DATA_DEFAULT)
    param = dict(settings.get("param", {}))
    param.update(
        {
            "llm": nx,
            "mmm": ny,
            "n": nvert,
            # Placeholder namelist values under MPI_MASKING: np_xi/np_eta are
            # required namelist fields (see ParamCfg), but ROMS overwrites them
            # at runtime from the land mask when auto_tiling is on.
            "np_xi": npx if not auto_tiling else 1,
            "np_eta": npy if not auto_tiling else 1,
            "nsub_x": 1,
            "nsub_e": 1,
        }
    )
    # Only MARBL names the BGC tracer slots, so a run without it carries none.
    if bgc_mode != "marbl":
        param["ntrc_bio"] = 0
    settings["param"] = param

    # cppdefs (compile-time) sits at the same flat level as the namelist sections
    cppdefs = dict(settings.get("cppdefs", {}))
    cppdefs["obc_west"] = bool(open_boundaries.get("west", False))
    cppdefs["obc_east"] = bool(open_boundaries.get("east", False))
    cppdefs["obc_north"] = bool(open_boundaries.get("north", False))
    cppdefs["obc_south"] = bool(open_boundaries.get("south", False))
    cppdefs["cdr_forcing"] = cdr_spec.mode != "none"
    cppdefs["use_pio"] = bool(use_pio)
    cppdefs["auto_tiling"] = bool(auto_tiling)
    cppdefs["marbl"] = bgc_mode == "marbl"
    # nhy_forcing/nox_forcing default from the ModelSpec (advanced-settings editable)
    # but are always forced off without MARBL.
    cppdefs["nhy_forcing"] = (
        bool(cppdefs.get("nhy_forcing", True)) and bgc_mode == "marbl"
    )
    cppdefs["nox_forcing"] = (
        bool(cppdefs.get("nox_forcing", True)) and bgc_mode == "marbl"
    )
    surface_items = (inputs.get("forcing", {}) or {}).get("surface", []) or []
    cppdefs["co2_tvarying"] = any(
        (it.get("type") == "bgc")
        and str((it.get("source") or {}).get("name", "")).upper() == "MBL_CO2"
        for it in surface_items
        if isinstance(it, dict)
    )
    # restoring surface forcing with an SSS component -> sal_restore
    cppdefs["sal_restore"] = any(
        it.get("type") == "restoring" and "sss" in (it.get("restoring_forces") or [])
        for it in surface_items
        if isinstance(it, dict)
    )
    # TIDES tracks whether any tidal forcing item is actually being generated.
    tidal_items = (inputs.get("forcing", {}) or {}).get("tidal", []) or []
    cppdefs["tides"] = bool(tidal_items)
    settings["cppdefs"] = cppdefs

    # ntides is Forcing-owned (no ModelSpec default): drive it from the tidal
    # forcing item's ntides, or 0 when there is no tidal forcing -- see
    # input_generator._generate_tidal_forcing, which re-derives the same value at
    # generation time.
    _ntides = next(
        (
            it.get("ntides")
            for it in tidal_items
            if isinstance(it, dict) and it.get("ntides")
        ),
        None,
    )
    settings.setdefault("tides", {})["ntides"] = (
        int(_ntides) if _ntides is not None else 0
    )

    if auto_tiling:
        default_n_procs = n_cores
    else:
        # Guaranteed by the "n_procs_x/n_procs_y required unless auto_tiling"
        # check above; restated so this multiplication narrows cleanly.
        assert npx is not None and npy is not None
        default_n_procs = npx * npy
    default_name = sanitize_name(f"{model_name}_{grid_name}_{default_n_procs}procs")

    # ----- nesting (child domain) -------------------------------------------
    # Child grids mean this domain extracts data for them: enable the extract_data
    # block. Each child's s-coord/levels come from its grid_kwargs, the extract
    # period from nest_period.
    if nested:
        from cstar.applications.forge.input_generator import extract_data_settings

        settings["extract_data"] = {
            **settings.get("extract_data", {}),
            **extract_data_settings(
                name or default_name,
                {child_name: c.grid_kwargs for child_name, c in nested.items()},
                nest_period,
            ),
        }

    # Which run-time settings tier the pinned ucla-roms ref selects decides
    # which OutputSpec keys apply, what gets pruned below and which prechecks
    # apply.
    with warnings.catch_warnings():
        # A non-semver pin (e.g. a branch such as 'main') warns on every schema
        # selection; this internal version probe shouldn't repeat it -- the
        # engine/executor selection paths already surface it once per run.
        warnings.simplefilter("ignore", UserWarning)
        settings_cls = run_time_settings_for_ref(effective_roms_ref)
    # OutputSpec spec: deep-merge the output-settings selection over the model
    # defaults (before manual overrides, so a hand override still wins).
    _deep_merge(settings, drop_shared_ts_output_keys(output_settings, settings_cls))

    # overrides win (mirror ForgeExecutor.configure_build precedence)
    if compile_time_overrides:
        _deep_merge(
            settings["cppdefs"],
            compile_time_overrides.get("cppdefs", compile_time_overrides),
        )
    current_run_time_overrides = (
        _with_current_section_names(run_time_overrides, "run_time_overrides")
        if run_time_overrides
        else {}
    )
    if current_run_time_overrides:
        _deep_merge(settings, current_run_time_overrides)
    # Recorded in the default composition, and checked against what generation
    # will write once the blueprint is built.
    explicit_overrides = copy.deepcopy(current_run_time_overrides)
    if compile_time_overrides:
        explicit_overrides.setdefault("cppdefs", {}).update(
            copy.deepcopy(compile_time_overrides.get("cppdefs", compile_time_overrides))
        )

    # After the override merge, so an explicit override can't win.
    force_run_time_switches(
        settings,
        is_child=grid_kwargs_parent is not None,
        has_tidal_forcing=bool(tidal_items),
        extracts_pressure_fluxes=children_include_pressure_fluxes(nested),
    )

    # ----- CDR releases against the run --------------------------------------
    # ucla-roms reads only cdr_frc.time_interpolation, never the releases' own
    # flag, so it follows the releases unless the ForcingSpec's cdr_frc block or
    # run_time_overrides set it; check_cdr_releases refuses a set value that
    # contradicts them. Decided here, where a set value is still visible:
    # configure_build overlays the stored settings onto whatever generation sets.
    if not any(
        "time_interpolation" in (layer.get("cdr_frc") or {})
        for layer in (inputs, current_run_time_overrides)
    ):
        releases_interp = cdr_releases_time_interpolation(cdr_spec.cdr_forcing)
        if releases_interp is not None:
            settings["cdr_frc"]["time_interpolation"] = releases_interp
    check_cdr_releases(
        cdr_spec.cdr_forcing,
        start_date=start_date,
        end_date=end_date,
        time_interpolation=settings["cdr_frc"].get("time_interpolation"),
    )

    # ----- CDR output consistency --------------------------------------------
    # CDR output is valid without CDR forcing (cdr_frc.cdr_source stays false;
    # ROMS opens no CDR file). Any active CDR mode (generated -- "simple"/"yaml",
    # a user-supplied file -- "netcdf", or runtime-supplied -- "upscaled") needs
    # the CDR_FORCING cppdef, which compiles cdr_frc with or without MARBL. With
    # MARBL it also implies CDR output (real CDR tracers exist at runtime under
    # "upscaled" too, so the same diagnostics requirements apply); without MARBL
    # check_cdr_forcing_mode allows the parameterized modes on ucla-roms >= 0.9.1
    # and, under bgc_mode "cdr_lite", "upscaled" on ucla-roms >= 0.11.0, and leaves
    # CDR output off, since cdr_output.F90 needs MARBL. When CDR output is on, the
    # MARBL diagnostics ucla-roms looks up by name, unchecked, must be in the
    # write list.
    cdr_out = settings.setdefault("cdr_output", {})
    if bgc_mode == "cdr_lite":
        if cdr_spec.mode == "none":
            raise ValueError(
                'bgc_mode "cdr_lite" needs a CDR forcing with cdr_lite releases; '
                "cdr.mode is 'none', so nothing would be simulated."
            )
        check_cdr_lite_mode_roms(effective_roms_ref)
    if cdr_spec.mode != "none":
        settings["cppdefs"]["cdr_forcing"] = True
    # Called first so an unsupported mode is rejected even if do_cdr_output is set.
    implied_cdr_output = check_cdr_forcing_mode(
        cdr_spec.mode,
        bgc_mode=bgc_mode,
        roms_ref=effective_roms_ref,
    )
    # After the version gate, so a pin too old for the mode is reported as such.
    if bgc_mode == "cdr_lite" and cdr_spec.mode == "upscaled":
        check_upscaled_cdr_lite_tracer_counts(settings.get("param") or {})
    requested_cdr_output = bool(cdr_out.get("do_cdr_output"))
    do_cdr_output = requested_cdr_output or implied_cdr_output
    cdr_out["do_cdr_output"] = do_cdr_output
    # A _cdr stream Forge turns on itself averages over the OutputSpec's period,
    # which nobody chose for this dt: move it onto MARBL steps rather than refuse
    # it below. A stream or period the caller set is checked as given.
    if (
        implied_cdr_output
        and not requested_cdr_output
        and not {"output_period", "nrpf"}
        & set(current_run_time_overrides.get("cdr_output") or {})
    ):
        _align_cdr_output_to_marbl_step(settings, roms_ref=effective_roms_ref)
    check_marbl_only_outputs(settings, bgc_mode_is_marbl=bgc_mode == "marbl")
    if do_cdr_output:
        settings["cppdefs"]["cdr_forcing"] = True
        marbl = settings.setdefault("marbl_bgc", {})
        marbl["marbl_diagnostics_to_write"] = ensure_cdr_output_marbl_diagnostics(
            marbl.get("marbl_diagnostics_to_write")
        )

    problems = _nested_children_problems(nested, settings_cls, use_pio)
    # roms-marbl-gpu writes fixed dimension names, so only ucla-roms cuts them.
    if not use_pio and application != GPU_APP_NAME:
        problems += long_child_name_problems(nested, effective_roms_ref)
    if problems:
        raise ValueError("; ".join(problems))
    # ----- version-gated section pruning ------------------------------------
    # Drop any version-gated section (e.g. cdr_lite_output, ucla-roms >= 0.7.0)
    # this pin's schema doesn't model. OutputSpecs are shared across ModelSpecs
    # pinned to different ucla-roms releases (the same "daily-restarts"
    # OutputSpec is selected against both 0.6- and 0.7-pinned ModelSpecs), so
    # the _deep_merge(settings, output_settings) above can introduce a section
    # only a newer tier models. Must run before the consistency checks below
    # (so a section this pin can't emit never flips cppdefs), before the
    # precheck (which reads `settings` directly, not a validated model), and
    # before `settings` is frozen into the blueprint's `model_settings`, so a
    # blueprint never stores a section its release's namelist schema doesn't
    # understand. Silent here for a switched-off section: this is the expected
    # shared-OutputSpec case. A section whose enable switch is on raises
    # instead -- the pinned release cannot honor it.
    prune_version_gated_sections(settings, settings_cls)
    check_settings_supported(settings, settings_cls)

    # ----- CDR tracer / gas-exchange output consistency (ucla-roms >= 0.7.0) --
    # Unlike do_cdr_output above, these two dedicated output streams (PR #351)
    # are NEVER forced on by an active CDR forcing mode -- they're opt-in
    # extras a user enables explicitly (see CdrLiteOutputCfg/
    # CdrGasExchOutputCfg), so read only the flag actually present in
    # `settings`, never `cdr_spec.mode`. Both sections are version-gated
    # (added by RunTimeSettingsV0_7_0 -- older ModelSpec/OutputSpec pairings
    # simply don't carry them), so `settings.get(...)` rather than
    # `settings.setdefault(...)` -- a section absent here has nothing to
    # enable and is left absent. The per-stream MARBL requirement (gas exchange
    # only) and its message are shared with the executor's build-time net
    # (configure_build) via check_cdr_output_sections -- see its docstring.
    # From ucla-roms 0.9.0 the CDR-lite tracer stream compiles unconditionally,
    # so on that tier it forces nothing (settings_cls decides which rows apply).
    if check_cdr_output_sections(
        settings, bgc_mode_is_marbl=bgc_mode == "marbl", settings_cls=settings_cls
    ):
        settings["cppdefs"]["cdr_forcing"] = True

    # ----- carbonate sensitivity files ---------------------------------------
    # Only a bgc_mode "cdr_lite" build reads them; checked before the CDR_LITE
    # block below, whose "needs MARBL" message would otherwise be the only one a
    # MARBL build with the online knob sees.
    carbonate_sensitivity_spec: CarbonateSensitivitySpec | None = None
    if carbonate_sensitivity is not None:
        _check_carbonate_sensitivity_applies(bgc_mode, settings)
        carbonate_sensitivity_spec = _normalize_carbonate_sensitivity(
            carbonate_sensitivity
        )

    # ----- CDR_LITE (ucla-roms >= 0.9.0) -------------------------------------
    # cppdefs.cdr_lite is resolver-owned: derived from bgc_mode "cdr_lite"
    # (CDR-lite tracers without MARBL, carbonate sensitivities read from forcing
    # files) or from the user knob cdr_lite.cdr_online_carbonate_sensitivity
    # (MARBL computes them online). Nothing has derived it yet, so a value here
    # came from a ModelSpec/override: honoring it when neither applies is the
    # unsupported combination. The key stays absent when not needed (the template
    # reads an absent key as off).
    requested = settings["cppdefs"].get("cdr_lite", False)
    needed = check_cdr_lite_sections(
        settings, bgc_mode=bgc_mode, settings_cls=settings_cls
    )
    if requested and not needed:
        raise ValueError(
            "cppdefs.cdr_lite is set but nothing needs CDR_LITE (bgc_mode is not "
            "cdr_lite and the online carbonate sensitivity is off). Set "
            'bgc_mode "cdr_lite", or cdr_lite.cdr_online_carbonate_sensitivity '
            "(needs MARBL), which enable CDR_LITE."
        )
    if needed:
        settings["cppdefs"]["cdr_lite"] = True

    # ----- BGC tracer count consistency --------------------------------------
    # ntrc_bio was zeroed above for a non-MARBL run; this catches an override
    # that reintroduces BGC tracers or turns cppdefs.marbl off. Keyed on the
    # merged cppdefs (what will compile), like configure_build.
    check_bgc_tracer_count(
        settings.get("param") or {},
        bgc_mode_is_marbl=settings["cppdefs"].get("marbl", False),
    )

    # ----- constant iron needs MARBL -----------------------------------------
    # marbl_bgc stays in a non-MARBL build's settings (the ModelSpec default), so
    # an override can request marbl_bgc.use_constant_fe there. Keyed on the merged
    # cppdefs, like the tracer count above, so it agrees with configure_build.
    check_constant_fe(
        settings.get("marbl_bgc") or {},
        bgc_mode_is_marbl=settings["cppdefs"].get("marbl", False),
    )

    # ----- DIAGNOSTICS with ParallelIO needs ucla-roms >= 0.13.1 -------------
    # Keyed on the merged cppdefs (use_pio set above, diagnostics from the ModelSpec
    # or an override), like configure_build.
    check_diagnostics_pio(settings["cppdefs"], effective_roms_ref)

    # ----- restoring-flux output needs a restoring term ----------------------
    # ucla-roms >= 0.13.0 stops at startup on wrt_rstflx without one; in a Forge
    # build that is SSS restoring (cppdefs.sal_restore, derived above).
    check_restoring_flux_output(
        settings.get("surf_flux") or {},
        sal_restore=settings["cppdefs"].get("sal_restore", False),
        settings_cls=settings_cls,
    )

    # ----- restart period consistency ----------------------------------------
    # Fail fast at authoring time (mirrors the executor's net for hand-edited
    # blueprints): restart writes must land on a timestep.
    check_rst_period_divisible(
        settings.get("time_stepping", {}).get("dt"), settings.get("ocean_vars", {})
    )
    # Output-stream / restart-rollover consistency (ucla-roms >= 0.5.0's
    # check_output_divides_rst, precheck.F90): every enabled output stream's
    # nrpf * output_period must evenly divide the restart period, including
    # the nesting `extract` stream -- older releases don't enforce it, so gate
    # on the schema the pinned ref selects, deriving it from settings_cls
    # itself (see output_precheck_applies_to) rather than re-deriving via a
    # second, differently-defaulting lookup.
    precheck_settings = settings
    if bgc_mode == "cdr_lite":
        # The CDR-lite tracer stream is the only output the CDR tracers
        # appear in, and configure_build forces it on once generation has
        # derived the tracer counts (they are unknown here, so the resolver
        # leaves the switch as authored). Check the stream it will write now,
        # not after the expensive generation; configure_build's forcing
        # remains the net for stored blueprints. A copy, so the stored
        # settings stay as authored.
        precheck_settings = {
            **settings,
            "cdr_lite_output": {
                **(settings.get("cdr_lite_output") or {}),
                "do_cdr_lite_output": True,
            },
        }
    if output_precheck_applies_to(settings_cls):
        # The checker is keyed on C-Star's canonical namelist vocabulary
        # (RomsNamelistBase group field names / real Fortran keys), not
        # forge's settings-dict vocabulary -- canonical_output_sections_for_
        # precheck() translates just the output-relevant sections via each
        # forge Cfg class's own serialization_alias (the single source of
        # truth for that renaming). A full build_namelist()/RunTimeSettings.
        # model_validate() round-trip isn't possible here: `settings` is still
        # missing the processing-filled sections (title/grid/initial/forcing/
        # s_coord/reference_date_settings, populated later at generate_inputs()/
        # executor time) -- none of which affect any output-stream field.
        try:
            check_output_streams_divide_rst(
                canonical_output_sections_for_precheck(precheck_settings, settings_cls),
                cppdefs_for_precheck(
                    settings.get("cppdefs", {}),
                    settings.get("upscale_output", {}),
                    settings_cls,
                ),
                settings_cls=settings_cls,
            )
        except NamelistConsistencyError as exc:
            if exc.section == "extract_data_settings":
                # The extract values are resolver-derived (child DomainSpec
                # metadata 'period' x a seeded nrpf) -- name that knob
                # explicitly, since it's what the author actually edits, and
                # the general message above doesn't know it exists.
                raise NamelistConsistencyError(
                    f"{exc} Adjust the child DomainSpec metadata 'period' or "
                    "the extract_data overrides.",
                    rule=exc.rule,
                    section=exc.section,
                    keys=exc.keys,
                ) from exc
            raise
    if application == GPU_APP_NAME:
        _check_gpu_target(
            settings,
            settings_cls,
            roms_ref=code_roms_ref,
            marbl_ref=marbl_ref,
        )
    # Averaged MARBL streams vs the MARBL timestep (ucla-roms >= 0.13.0's
    # check_avg_ends_on_marbl_step, precheck.F90): checked after do_cdr_output
    # and dt are final, before any generation.
    check_marbl_step_averages(
        settings, settings_cls=settings_cls, roms_ref=effective_roms_ref
    )
    # Output periods vs dt, the MARBL step ceiling, and a run that writes nothing.
    for message in check_output_cadence(
        precheck_settings,
        settings_cls=settings_cls,
        start_date=start_date,
        end_date=end_date,
    ):
        log.warning(message)

    # ----- forcing (initial conditions + surface/boundary/tidal/river) --------
    # A child grid (has a parent) receives its boundary values from the parent's
    # nesting.nc extraction, not from reanalysis boundary forcing -- the executor
    # already skips boundary-forcing generation for a child (grid_parent is not
    # None, see ForgeExecutor/RomsInputGenerator). Skip building boundary items
    # here too (defense-in-depth, the wizard also clears this at the UI layer) --
    # done inside _build_forcing (not by zeroing sources.boundary afterward) so a
    # boundary-only source is never noted into resolved_datasets/datasets either.
    # CDR is no longer part of Forcing -- it lives on the blueprint's own top-level
    # `cdr` field (cdr_spec, built above), so _build_forcing takes no CDR params.
    sources = _build_forcing(
        inputs,
        # A user-provided grid file has its topography baked in -- the executor
        # skips topography staging entirely, so don't note the configured source
        # into resolved_datasets/datasets (a user-staged source like EMOD would
        # otherwise hard-fail ensure_source_data over a file that is never used).
        None if grid_file_obj is not None else topography_source,
        is_child=grid_kwargs_parent is not None,
        # A nested parent/child grid may name its own topography dataset (see
        # ForgeExecutor._nested_topography_pair); note those too so the executor
        # stages them. A nested dict that only overrides the *path* inherits the
        # domain-level name, which is already noted above.
        nested_topography_sources=[
            gk["topography_source"]
            for gk in (
                grid_kwargs_parent,
                *(child.grid_kwargs for child in nested.values()),
            )
            if gk is not None and gk.get("topography_source") is not None
        ],
    )  # kept as `sources` locally for brevity

    # ----- bgc_mode consistency check ----------------------------------------
    # A build without MARBL ("none"/"cdr_lite") can't carry BGC-type forcing --
    # catch it here, before code/settings resolution, with a message naming every
    # offending item.
    if bgc_mode != "marbl":
        bgc_signals: list[str] = []
        for i, it in enumerate(sources.surface):
            if it.type == "bgc":
                src_name = it.source.name if it.source else "?"
                bgc_signals.append(f"surface[{i}] (source={src_name}, type=bgc)")
        if sources.boundary is not None:
            for i, bs in enumerate(sources.boundary.bgc_sources):
                bgc_signals.append(
                    f"boundary.bgc_sources[{i}] (source={bs.source.name})"
                )
        # initial_conditions is None only for a child domain with no explicit IC.
        for i, bs in enumerate(
            sources.initial_conditions.bgc_sources
            if sources.initial_conditions is not None
            else []
        ):
            bgc_signals.append(
                f"initial_conditions.bgc_sources[{i}] (source={bs.source.name})"
            )
        for i, it in enumerate(sources.river):
            if it.include_bgc:
                bgc_signals.append(f"river[{i}] (include_bgc=True)")
        if bgc_signals:
            raise ValueError(
                f'bgc_mode="{bgc_mode}" but the ForcingSpec requests BGC forcing:\n  - '
                + "\n  - ".join(bgc_signals)
                + '\nSet bgc_mode="marbl" or remove these BGC forcing items from '
                "the ForcingSpec."
            )

    # ----- MARBL code, boundary block, CHL/Fe providers ----------------------
    # First, so a MARBL override under bgc_mode "none" is named as such rather
    # than as missing BGC sources.
    check_forcing_coverage(
        sources,
        cppdefs=settings["cppdefs"],
        marbl_code=bgc_mode == "marbl",
        open_boundaries=open_boundaries,
        is_child=grid_kwargs_parent is not None,
    )

    # ----- MARBL needs BGC sources on the boundary and initial conditions -----
    # The mirror of the check above: ucla-roms >= 0.14.0 stops a MARBL run at
    # startup when a BGC tracer is missing from them. Keyed on the merged cppdefs
    # (an override can turn MARBL off after bgc_mode set it), like the checks above;
    # needs the built forcing, so it sits here rather than with them.
    check_marbl_bgc_inputs(
        sources,
        open_boundaries=open_boundaries,
        is_child=grid_kwargs_parent is not None,
        marbl=settings["cppdefs"].get("marbl", False),
        roms_ref=effective_roms_ref,
    )

    # ----- generated river tracer count --------------------------------------
    # roms-tools' RiverForcing writes T and S, plus the MARBL tracers with
    # include_bgc, and never passive or CDR tracers. No ucla-roms release reads
    # fewer than T + S + BGC + passive from a river file (river_tracer_floor),
    # so a generated river cannot run with passive tracers, or under MARBL
    # without include_bgc. Leaving the CDR tracers out is fine from ucla-roms
    # 0.9.0 (configure_build checks the full count once the CDR counts are known).
    # A custom_file river is checked against its own file at generation.
    river_param = settings.get("param") or {}
    floor = river_tracer_floor(river_param)
    ntrc_bio = int(river_param.get("ntrc_bio") or 0)
    river_problems = [
        f"river[{i}] (include_bgc={it.include_bgc}) is generated with "
        f"{2 + (ntrc_bio if it.include_bgc else 0)} tracers"
        for i, it in enumerate(sources.river)
        if it.custom_file is None and 2 + (ntrc_bio if it.include_bgc else 0) < floor
    ]
    if river_problems:
        raise ValueError(
            "roms-tools river forcing holds T and S (plus the MARBL tracers with "
            f"include_bgc), but ucla-roms reads {floor} river tracers (T + S + "
            f"ntrc_bio {ntrc_bio} + nt_passive {int(river_param.get('nt_passive') or 0)}):"
            "\n  - "
            + "\n  - ".join(river_problems)
            + "\nSet include_bgc on a MARBL run, supply a custom_file river with "
            "the passive tracers, or set param.nt_passive to 0."
        )

    # ----- code + templates --------------------------------------------------
    code = _build_code(
        model,
        templates_repo or DEFAULT_TEMPLATE_REPO,
        use_pio=use_pio,
        bgc_mode=bgc_mode,
        roms_ref=roms_ref,
        marbl_ref=marbl_ref,
        application=application,
        roms_tools=roms_tools,
    )

    bp = ForgeBlueprint(
        emitted_application=application,
        name=name or default_name,
        # Replaced below when omitted: the default describes the resolved blueprint.
        description=description or PLACEHOLDER_DESCRIPTION,
        run=RunWindow(
            start_date=start_date,
            end_date=end_date,
            **(
                {"model_reference_date": model_reference_date}
                if model_reference_date is not None
                else {}
            ),
        ),
        domain=Domain(
            grid_name=grid_name,
            grid_kwargs=grid_kwargs,
            topography_source=topography_source,
            topography_path=topography_path,
            open_boundaries=OpenBoundaries(
                **{
                    k: bool(open_boundaries.get(k, False))
                    for k in ("north", "south", "east", "west")
                }
            ),
            partitioning=Partitioning(
                n_procs_x=npx if not auto_tiling else None,
                n_procs_y=npy if not auto_tiling else None,
                auto_tiling=auto_tiling,
                n_cores=n_cores,
                # GPU only; the ForgeBlueprint validator refuses them for the CPU
                # application.
                nodes=partitioning.get("nodes"),
                writers_per_node=partitioning.get("writers_per_node"),
            ),
            children=nested,
            nest_period=nest_period,
            grid_kwargs_parent=grid_kwargs_parent,
            # Read back from ``settings`` (not the local ``v_sponge``) so a
            # ``run_time_overrides={"v_sponge": ...}`` caller (the generic override
            # mechanism, orthogonal to the ``v_sponge=`` param) can't desync this
            # field from ``model_settings["v_sponge"]["v_sponge"]`` -- both must
            # always agree.
            v_sponge=settings["v_sponge"]["v_sponge"],
            # Same reasoning as v_sponge above: read back from ``settings`` so a
            # ``run_time_overrides={"time_stepping": {"dt": ...}}`` caller can't
            # desync this field from ``model_settings["time_stepping"]["dt"]``.
            dt=settings["time_stepping"]["dt"],
            grid_file=grid_file_obj,
        ),
        forcing=sources,
        cdr=cdr_spec,
        carbonate_sensitivity=carbonate_sensitivity_spec,
        # Host-independent source-dataset keys to prepare (forcing/IC sources + topography),
        # derived from the resolved sources so the executor never reads model_spec.datasets.
        datasets=sorted(
            {
                rd.dataset_key
                for rd in sources.resolved_datasets.values()
                if rd.dataset_key
            }
        ),
        model_settings=settings,
        code=code,
        composition=composition
        or Composition(
            model=SpecRef(name=model_name, origin="catalog"),
            domain=SpecRef(name=grid_name, origin="custom"),
            # forcing_inputs/output_settings are always supplied now (no more
            # "model_default" fallback); a caller not tracking finer-grained
            # catalog/custom provenance (e.g. direct/test callers -- the wizard
            # builds its own Composition via _composition()) gets "custom".
            forcing=SpecRef(),
            cdr=SpecRef(),
            output=SpecRef(),
            overrides=explicit_overrides,
        ),
        provenance=provenance if provenance is not None else ForgeProvenance(),
    )
    if not description:
        bp.description = default_blueprint_description(bp)
    check_derived_overrides(explicit_overrides, known_derived_values(bp))
    _warn_user_files_need_pio_conversion(bp, use_pio)
    for message in resolver_warnings(bp, roms_ref=effective_roms_ref):
        log.warning(message)
    return bp


def resolver_warnings(cfg: ForgeBlueprint, *, roms_ref: str | None) -> list[str]:
    """What a resolved blueprint will run with that its author likely did not mean and
    nothing refuses, one message for each: today a MARBL run without BGC sources on a
    ucla-roms release that runs it anyway
    (:func:`~cstar.applications.forge.namelist_model.zero_bgc_inputs_warning`).

    ``build_forge_blueprint`` logs each message. The wizard calls this on the config
    it shows and puts the messages in its validation banner, where a log line from a
    widget callback would not be seen.
    """
    cppdefs = cfg.model_settings.get("cppdefs") or {}
    message = zero_bgc_inputs_warning(
        cfg.forcing,
        open_boundaries=cfg.domain.open_boundaries.model_dump(),
        is_child=cfg.domain.is_child,
        marbl=bool(cppdefs.get("marbl")),
        roms_ref=roms_ref,
    )
    return [message] if message else []


def _check_gpu_target(
    settings: dict[str, Any],
    settings_cls: type[Any],
    *,
    roms_ref: str | None,
    marbl_ref: str | None,
) -> None:
    """Refuse, before any input is generated, what a ``ucla_roms_gpu`` build cannot
    take from Forge (the GPU target is experimental).

    One ``ValueError`` lists the problems found in the run's own arguments
    (``marbl_ref``); then the namelist switches and values roms-marbl-gpu stops on
    (Rule F, :func:`cstar.roms.precheck.check_gpu_features`) raise
    ``NamelistConsistencyError``, on the canonical groups of the sections that
    :data:`GPU_PRECHECK_SECTIONS` lists and of the ``cppdefs`` section, which the
    ucla-roms 0.17 namelist takes as its own keys. The ForgeBlueprint validator
    refuses PIO and auto tiling for GPU, and ``namelist_ref_for_application`` (the
    effective ref) a roms-marbl-gpu release that reads ``cppdefs.opt``, so none of
    that is checked here. Rule G (array sizes) needs ``frcfiles``, which exist only
    after the inputs are generated, so ``ForgeExecutor.configure_build`` makes it.

    Parameters
    ----------
    settings : dict
        The resolved run-time settings.
    settings_cls : type
        The run-time settings tier of the effective ref.
    roms_ref : str or None
        The roms-marbl-gpu ref ``code.roms`` pins, which selects the guard.
    marbl_ref : str or None
        The per-run MARBL checkout override, refused for GPU.
    """
    problems: list[str] = []
    if marbl_ref:
        problems.append(
            "marbl_ref is set, and MARBL is the roms-marbl-gpu submodule, not a "
            "separate checkout"
        )
    if problems:
        raise ValueError(
            "This run cannot use the experimental roms-marbl-gpu target:\n  - "
            + "\n  - ".join(problems)
        )
    canonical = canonical_output_sections_for_precheck(
        settings,
        settings_cls,
        sections=GPU_PRECHECK_SECTIONS,
        cppdefs=settings["cppdefs"],
    )
    with warnings.catch_warnings():
        # The ref was probed once already (namelist_ref_for_application).
        warnings.simplefilter("ignore", UserWarning)
        schema = gpu_namelist_schema_for_ref(roms_ref)
    check_gpu_features(canonical, schema)


def _build_forcing(
    inputs: dict[str, Any],
    topography_source: str | TopographySource | None = None,
    is_child: bool = False,
    nested_topography_sources: list[Any] | None = None,
) -> Forcing:
    """Build the flat ``Forcing`` object from model inputs.

    The former ``Sources / inner Forcing`` two-level nesting is flattened here:
    initial_conditions and surface/boundary/tidal/river items all live directly on
    ``Forcing``. CDR is NOT part of this -- it lives on the blueprint's own
    top-level ``cdr`` section (:class:`CdrSpec`), built independently in
    :func:`build_forge_blueprint`.

    ``is_child`` (this domain has a parent grid) skips boundary items entirely --
    not just clears them afterward -- so a boundary-only source is never noted
    into ``resolved_datasets``/``datasets`` either. The same applies to
    initial_conditions when no source is given: it resolves to ``None`` for a
    child domain (state comes from the parent's nesting extraction) instead of
    the hard error a non-child domain gets.
    """
    ic_block = inputs.get("initial_conditions", {}) or {}
    forcing_block = inputs.get("forcing", {}) or {}

    def _items(key, cls, source_fields=("source",)):
        """Build a list of `cls` instances from forcing_block[key].

        Copies every field the model itself declares (introspected from
        `cls.model_fields`), except `source_fields` -- which need special parsing
        (`_parse_source`) rather than a plain copy. This used to be a manually-
        maintained per-category whitelist tuple (`extra`); that pattern silently
        dropped any field added to the schema but forgotten here (confirmed for
        `wind_dropoff`/`options` on every category) -- deriving the field set from
        the model itself means a new field is picked up with no edit needed here.
        """
        plain_fields = set(cls.model_fields) - set(source_fields)
        out = []
        for it in forcing_block.get(key, []) or []:
            it = it or {}
            kw = {f: _parse_source(it.get(f)) for f in source_fields}
            for f in plain_fields:
                if f in it:
                    if f == "custom_file":
                        # Accept the same three forms as grid_file (str/Path/dict/
                        # instance) -- see _normalize_user_file. Only river carries
                        # this today; the label generalizes to any future item.
                        kw[f] = _normalize_user_file(it[f], label=f"{key} custom_file")
                    else:
                        kw[f] = it[f]
            out.append(cls(**kw))
        return out

    def _build_bgc_section(cls, block):
        """Build an `InitialConditions`/`BoundaryForcing`-shaped section: a
        required physics `source` plus zero or more `BgcSourceItem` `bgc_sources`.

        Both sections share this exact shape (see `BgcSourceItem`'s docstring),
        so one builder serves both instead of two hand-written, driftable copies
        -- mirrors `_items`'s model-introspection approach for the plain fields,
        but `bgc_sources` needs its own nested construction the generic loop
        can't do.
        """
        # Introspect BgcSourceItem's own fields rather than hand-listing them:
        # a hand-written list silently DROPS any field added to the model later
        # (that is how `serialize_dask` first went missing here), which for a
        # write-behaviour flag means the blueprint quietly loses the setting that
        # makes a large domain generate at all.
        bgc_item_fields = set(BgcSourceItem.model_fields) - {"source"}
        bgc_sources = [
            BgcSourceItem(
                source=_parse_source(bs.get("source")),
                **{f: bs[f] for f in bgc_item_fields if f in bs},
            )
            for bs in (block.get("bgc_sources") or [])
        ]
        plain_fields = set(cls.model_fields) - {"source", "bgc_sources"}
        kw = {"source": _parse_source(block.get("source")), "bgc_sources": bgc_sources}
        for f in plain_fields:
            if f in block:
                kw[f] = block[f]
        return cls(**kw)

    if not ic_block.get("source"):
        # No IC source given. A child domain gets its state from the parent's
        # nesting extraction, so IC is optional -- skip building it entirely,
        # the same way boundary is skipped below, so nothing leaks into
        # resolved_datasets/datasets. A non-child domain has no other source of
        # state, so this is a hard error.
        if not is_child:
            raise ValueError(
                "initial_conditions is required unless the domain has a parent "
                "grid (child domains inherit state from the parent's nesting "
                "extraction)"
            )
        ic = None
    else:
        ic = _build_bgc_section(InitialConditions, ic_block)

    surface = _items("surface", SurfaceForcingItem)
    boundary_block = forcing_block.get("boundary")
    boundary = (
        None
        if is_child or not boundary_block
        else _build_bgc_section(BoundaryForcing, boundary_block)
    )
    tidal = _items("tidal", TidalForcingItem)
    # `bgc_source` is a plain dict (not a SourceSpec) on RiverForcingItem -- exclude
    # it from the generic source-parsing path so it copies through as-is via the
    # plain-fields loop, same as always.
    river = _items("river", RiverForcingItem, source_fields=("source",))

    forcing = Forcing(
        initial_conditions=ic,
        surface=surface,
        boundary=boundary,
        tidal=tidal,
        river=river,
    )

    # Snapshot every distinct logical source touched; `datasets` (what the executor
    # stages) is built from this. Which names a source contributes is
    # SourceSpec.dataset_names, the same rule ForgeBlueprint checks a loaded
    # blueprint's `datasets` against.
    resolved: dict[str, ResolvedDataset] = {}
    for _, src in forcing.labelled_sources():
        for name in src.dataset_names:
            entry = _resolved_dataset(name, src.glorys_layout)
            noted = resolved.setdefault(name, entry)
            # The snapshot keeps one entry per logical name, but IC and boundary
            # choose their GLORYS layouts separately, and an explicit layout is
            # resolved live at generation (snapshot_applies). Record a second layout
            # under its dataset key so that dataset is staged too.
            if noted.dataset_key != entry.dataset_key and not snapshot_applies(
                name, src.glorys_layout
            ):
                resolved.setdefault(entry.dataset_key, entry)
    # River BGC source (a plain dict, not a SourceSpec — separate from it.source, the
    # river discharge source). DERIVED_BGC_SOURCES (CONSTANTS) is not noted: it is
    # roms-tools' own auto-downloaded default and has no Forge SourceDatasets handler/registry
    # entry, so staging it here would raise "Unknown dataset" downstream. Only a genuinely
    # Forge-staged BGC source (e.g. RIVR2O) needs to land in resolved_datasets/datasets
    # so the executor verifies it -- and, as for a SourceSpec, not when an explicit path is
    # given: the executor reads that path verbatim, so noting it would make
    # _prepare_rivr2o demand files at the canonical staged location that are never used.
    for it in river:
        bgc_src = it.bgc_source or {}
        bgc_name = bgc_src.get("name")
        if (
            bgc_name
            and not bgc_src.get("path")
            and str(bgc_name).upper() not in DERIVED_BGC_SOURCES
        ):
            resolved.setdefault(str(bgc_name).upper(), _resolved_dataset(bgc_name))
    # River temperature source (surface_forcing_source, also a plain dict). An
    # explicit path bypasses staging entirely -- as for a SourceSpec -- but ERA5 is
    # streamable with a no-op SourceDatasets handler (_prepare_era5), so noting it
    # here keeps resolved_datasets/datasets honest without triggering staging.
    for it in river:
        temp_src = it.surface_forcing_source or {}
        temp_name = temp_src.get("name")
        if temp_name and not temp_src.get("path"):
            resolved.setdefault(str(temp_name).upper(), _resolved_dataset(temp_name))
    # topography source (now a Domain-level input, not read from ForcingSpec)
    topo = getattr(topography_source, "value", topography_source)
    if topo:
        resolved.setdefault(topo, _resolved_dataset(topo))
    # ...plus any dataset a nested parent/child grid names for itself
    # (grid_kwargs_parent/child["topography_source"]; a {'name','path'} dict is
    # accepted for a hand-authored blueprint).
    for nested in nested_topography_sources or []:
        if isinstance(nested, dict):
            nested = nested.get("name")
        nested = getattr(nested, "value", nested)
        if nested:
            resolved.setdefault(str(nested), _resolved_dataset(str(nested)))

    return forcing.model_copy(update={"resolved_datasets": resolved})


# Back-compat alias used by some internal call sites
_build_sources = _build_forcing


def _build_code(
    model: dict[str, Any],
    templates_repo: CodeRepo,
    use_pio: bool = False,
    bgc_mode: str = "marbl",
    roms_ref: str | None = None,
    marbl_ref: str | None = None,
    application: str = DEFAULT_EMITTED_APPLICATION,
    roms_tools: PackagePin | None = None,
) -> Code:
    code_block = model.get("code", {}) or {}

    def _repo(name) -> CodeRepo | None:
        b = code_block.get(name)
        if not b:
            return None
        commit = b.get("commit")
        return CodeRepo(
            location=b.get("location"),
            commit=str(commit) if commit is not None else None,
            branch=b.get("branch"),
        )

    # Optional per-ModelSpec pin of the forge commit serving the templates. When set it
    # overrides the default branch (main); until pinned, template edits change build
    # output without a content_hash bump (see docs/dev-notes/executor-portability-plan.md).
    pinned_commit = code_block.get("templates_commit")

    def _template(stage) -> TemplateRepo:
        t = code_block.get(f"templates_{stage}", {}) or {}
        files = list(t.get("files", []) or [])
        directory = t.get("directory", t.get("location"))
        # Authored hashes (of the files as they exist AT `templates_commit`, hand-
        # computed -- see ModelTemplates.file_hashes' docstring), copied verbatim.
        # No filesystem access, no hashing here: hashing the *bundled* copy instead
        # would silently trust it as if it were the pinned commit's content, which
        # isn't always true (a ModelSpec's pin may predate the bundled templates).
        file_hashes = dict(t.get("file_hashes", {}) or {})
        return TemplateRepo(
            location=templates_repo.location,
            commit=pinned_commit or templates_repo.commit,
            branch=None if pinned_commit else templates_repo.branch,
            # repo-root-relative dir (legacy key: `location`)
            directory=directory,
            files=files,
            file_hashes=file_hashes,
        )

    roms = _repo("roms")
    if roms is None:
        raise ValueError("The ModelSpec is missing a code.roms repository")
    if roms_ref:
        # User override: commit/branch/tag are all valid `git checkout` targets and
        # collapse to the same checkout_target downstream (C-Star CodeRepository), so
        # store the override in `commit` and clear `branch` to satisfy C-Star's
        # "exactly one of commit/branch" validator.
        roms = CodeRepo(location=roms.location, commit=roms_ref, branch=None)
    # MARBL is a submodule of roms-marbl-gpu, and the GPU build uses no ParallelIO.
    separate_checkouts = application != GPU_APP_NAME
    pio = None
    if use_pio and separate_checkouts:
        pio = _repo("pio")
        if pio is None:
            raise ValueError(
                "use_pio=True but the ModelSpec has no code.pio repository "
                "(Forge pins codebases for reproducibility)"
            )
    marbl = None
    if bgc_mode == "marbl" and separate_checkouts:
        marbl = _repo("marbl")
        if marbl is None:
            raise ValueError(
                'bgc_mode="marbl" but the ModelSpec has no code.marbl '
                "repository (Forge pins codebases for reproducibility)"
            )
        if marbl_ref:
            # Same convention as roms_ref above: any git checkout target lands in
            # `commit`, `branch` is cleared for C-Star's exactly-one validator.
            marbl = CodeRepo(location=marbl.location, commit=marbl_ref, branch=None)
    return Code(
        roms=roms,
        marbl=marbl,
        pio=pio,
        # The blueprint carries the compile-time templates only where the pinned
        # code may read cppdefs.opt: a ModelSpec keeps them for a roms_ref override
        # onto an older release, and ForgeBlueprint refuses a pin that reads
        # cppdefs.opt without them (a ModelSpec that has none).
        templates_compile_time=(
            None
            if code_block.get("templates_compile_time") is None
            or roms_pin_reads_cppdefs_opt(roms.commit or roms.branch, application)
            is False
            else _template("compile_time")
        ),
        templates_run_time=_template("run_time"),
        roms_tools=roms_tools,
    )


def _compute_v_sponge_default(grid_kwargs: dict[str, Any], grid: Any = None) -> float:
    """Lazily compute the default sponge viscosity from grid spacing (no grid build
    needed -- pure arithmetic on ``nx``/``size_x``). Mirrors :func:`cfl_dt`'s
    lazy-import pattern to keep this module dependency-light when unused.

    ``grid``, if given (a user-supplied ``grid_file``'s loaded grid, whose
    ``grid_kwargs`` carries no ``nx``/``size_x`` -- see
    ``Domain._grid_file_excludes_generation_geometry``), reads ``size_x``/``nx``
    from the grid object instead of ``grid_kwargs``.
    """
    try:
        from cstar.applications.forge.util import compute_v_sponge_from_grid
    except Exception as exc:  # pragma: no cover
        raise RuntimeError(
            "v_sponge was not provided and could not be computed: importing "
            "cstar.applications.forge.util failed. Pass v_sponge= explicitly to keep "
            f"resolution dependency-light. ({exc})"
        ) from exc
    if grid is not None:
        return compute_v_sponge_from_grid(grid.size_x, grid.nx)
    return compute_v_sponge_from_grid(grid_kwargs["size_x"], grid_kwargs["nx"])


def force_run_time_switches(
    settings: dict[str, Any],
    *,
    is_child: bool,
    has_tidal_forcing: bool,
    extracts_pressure_fluxes: bool,
) -> None:
    """Set, in place, the run-time switches the blueprint's inputs decide: off where
    ROMS would read input this blueprint never generates, on where ROMS needs them.

    Applied last, over every override, by the resolver and by the wizard's
    override layer, so no explicit value can switch one back.

    - A child grid (one with a parent) gets its boundaries from the parent's
      ``nesting.nc`` extraction: no boundary tides and no sponge ``ub_tune``.
    - With no tidal forcing item, ``bry_tides``/``pot_tides`` go off too. ROMS
      enables tides through them (the ``TIDES`` cppdef only stamps a netCDF
      attribute), so the ModelSpec's defaults would send ROMS looking for tidal
      input that was never generated -- except with ``ana_tides``, which
      computes tides analytically and needs no input file.
    - ``calc_pflx`` goes on where ROMS reads the pressure fluxes: for a parent
      whose extraction (``extract_data.do_extract``) writes them for a child
      (`extracts_pressure_fluxes`: a child with ``include_pressure_fluxes``, whose
      nesting file then lists ``up``/``vp``), and for sponge tuning
      (``sponge_tune.ub_tune`` with ``cppdefs.sponge_tune``). ucla-roms >= 0.17.0
      stops without them there and computes them every step when on, so a
      ModelSpec may leave it off. It is never turned off here: a parent whose
      children ask for no fluxes keeps the ModelSpec's, or an override's, value.
    """
    if is_child:
        settings.setdefault("tides", {})["bry_tides"] = False
        settings.setdefault("sponge_tune", {})["ub_tune"] = False
    if not has_tidal_forcing and not settings.get("tides", {}).get("ana_tides", False):
        tides_settings = settings.setdefault("tides", {})
        tides_settings["bry_tides"] = False
        tides_settings["pot_tides"] = False
    extracts = bool((settings.get("extract_data") or {}).get("do_extract"))
    tunes_sponge = bool((settings.get("sponge_tune") or {}).get("ub_tune")) and bool(
        (settings.get("cppdefs") or {}).get("sponge_tune")
    )
    if (extracts and extracts_pressure_fluxes) or tunes_sponge:
        settings.setdefault("calc_pflx", {})["calc_pflx"] = True


def cfl_dt(grid_kwargs: dict[str, Any], loaded_grid: Any = None) -> float:
    """Compute dt from the CFL criterion (pure arithmetic, no grid build).

    Uses the baroclinic phase speed, which needs only the grid's size and shape:
    ``loaded_grid``, if given (a ``roms_tools.Grid``, e.g. a user-supplied
    ``grid_file``'s), supplies ``size_x``/``size_y``/``nx``/``ny``; otherwise
    they come from ``grid_kwargs`` directly. Raises ``ValueError`` for a loaded
    grid with no ``size_x``/``size_y`` (a hand-made file roms-tools never wrote
    those attrs to).
    """
    try:
        from cstar.applications.forge.util import compute_timestep_from_cfl
    except Exception as exc:  # pragma: no cover
        raise RuntimeError(
            "dt was not provided and could not be computed: importing "
            "cstar.applications.forge.util failed. Pass dt= explicitly to keep resolution "
            f"dependency-light. ({exc})"
        ) from exc
    if loaded_grid is None:
        size_x, size_y, nx, ny = (
            grid_kwargs[k] for k in ("size_x", "size_y", "nx", "ny")
        )
    else:
        if loaded_grid.size_x is None:
            raise ValueError(
                "dt was not provided and the grid_file grid has no size_x/size_y "
                "(a hand-made file roms-tools never wrote those attrs to) -- CFL "
                "derivation is impossible; pass dt= explicitly."
            )
        size_x, size_y = loaded_grid.size_x, loaded_grid.size_y
        nx, ny = loaded_grid.nx, loaded_grid.ny
    return compute_timestep_from_cfl(
        grid_size_x=size_x,
        grid_size_y=size_y,
        grid_nx=nx,
        grid_ny=ny,
        grid_ds=None,
    )
