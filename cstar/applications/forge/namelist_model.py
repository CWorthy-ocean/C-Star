"""
Forge's run-time settings schema (``RunTimeSettings`` and its
``RunTimeSettingsV0_5_0`` counterpart) and the settings → namelist transform
(``build_namelist``).

* :class:`RunTimeSettings` / :class:`RunTimeSettingsV0_5_0` validate and type
  forge's run-time settings dict — the YAML vocabulary (``tcline``, ``np_xi``,
  ``analytical`` …). Defaults live in each ModelSpec file
  (``model_settings``), merged with the catalog's Domain/Forcing/Output specs —
  not here: fields are required so an incomplete settings dict fails loudly;
  only the runtime-filled fields (grid file, IC file, s-coord, forcing paths,
  casename, output root) are ``Optional``. :func:`run_time_settings_for_ref`
  picks the variant matching a pinned ucla-roms ref.
* :func:`build_namelist` transforms a validated run-time settings model into
  the matching :class:`cstar.roms.namelist.RomsNamelistBase` subclass (renames
  via ``serialization_alias``, cross-section regrouping, scalar →
  per-tracer-array expansion, ``frcfiles`` assembly), reading typed fields —
  no ``bool()/int()/float()/str()`` coercion.

The namelist schema itself — ``RomsNamelistBase`` and its versioned
subclasses/``&group`` models — lives in C-Star (:mod:`cstar.roms.namelist`) and
is imported here; that is the reusable read/edit/write schema.
``settings.write_roms_namelist`` is a thin wrapper over ``build_namelist``.
"""

from __future__ import annotations

import difflib
import os
import re
import warnings
from dataclasses import dataclass, fields
from datetime import UTC, datetime
from typing import TYPE_CHECKING, Annotated, Any, Final, Literal, NamedTuple, cast

from pydantic import (
    AliasChoices,
    BaseModel,
    BeforeValidator,
    ConfigDict,
    Field,
    TypeAdapter,
    ValidationError,
    ValidationInfo,
    model_validator,
)

from cstar.roms.namelist import (
    FS_MODE_SPLIT,
    GPU_NAMELIST_SCHEMA_REGISTRY,
    NAMELIST_SCHEMA_REGISTRY,
    PIO_DIRECT_READ_OFF,
    PIO_DIRECT_READ_ON,
    UCLA_ROMS_0_11_0,
    UCLA_ROMS_0_12_0,
    UCLA_ROMS_0_13_0,
    UCLA_ROMS_0_14_0,
    UCLA_ROMS_0_16_0,
    UCLA_ROMS_0_17_0,
    UCLA_ROMS_0_18_0,
    ActiveHorizontal,
    FsMode,
    PioDirectRead,
    RomsNamelist,
    RomsNamelistBase,
    RomsNamelistV0_4_0,
    RomsNamelistV0_5_0,
    RomsNamelistV0_6_0,
    RomsNamelistV0_7_0,
    RomsNamelistV0_9_0,
    RomsNamelistV0_11_0,
    RomsNamelistV0_12_0,
    RomsNamelistV0_13_0,
    RomsNamelistV0_14_0,
    RomsNamelistV0_15_0,
    RomsNamelistV0_16_0,
    RomsNamelistV0_17_0,
    RomsNamelistV0_18_0,
    TracerAdvectionHorizontal,
    TracerAdvectionSettings,
    TracerAdvectionVertical,
    extract_children_problems,
    format_roms_version,
    gpu_namelist_schema_for_ref,
    is_commit_hash,
    namelist_schema_for_ref,
    namelist_schema_release,
    roms_version_from_ref,
    tracer_advection_problems,
)
from cstar.roms.precheck import ALWAYS_BUILT_CPPDEFS, check_gpu_features
from cstar.roms.precheck import NamelistConsistencyError as NamelistConsistencyError
from cstar.roms.precheck import applies_to as _output_precheck_applies_to
from cstar.roms.precheck import (
    averages_end_on_marbl_step_applies_to as _averages_end_on_marbl_step_applies_to,
)
from cstar.roms.precheck import (
    check_averages_end_on_marbl_step as _check_averages_end_on_marbl_step,
)
from cstar.roms.precheck import (
    check_marbl_step_ceiling as _check_marbl_step_ceiling,
)
from cstar.roms.precheck import (
    check_output_periods_divisible_by_dt as _check_output_periods_divisible_by_dt,
)
from cstar.roms.precheck import (
    check_output_streams_divide_rst as _check_output_streams_divide_rst,
)
from cstar.roms.precheck import (
    check_output_written_in_window as _check_output_written_in_window,
)
from cstar.roms.precheck import (
    check_restart_period_divisible_by_dt as _check_restart_period_divisible_by_dt,
)
from cstar.roms.precheck import (
    output_period_drift_warnings as _output_period_drift_warnings,
)

if TYPE_CHECKING:
    from collections.abc import (
        Callable,
        Collection,
        Container,
        Iterable,
        Mapping,
        Sequence,
    )

    from cstar.applications.forge.blueprint import BgcSourceItem, Forcing


def _coerce_pathlike(v):
    """Accept ``pathlib.Path``/``os.PathLike`` for path-valued settings fields —
    input generation fills them with ``Path`` objects — coercing to ``str``.
    ``None`` and ``str`` pass through unchanged.
    """
    return os.fspath(v) if isinstance(v, os.PathLike) else v


# An optional path string that also accepts a Path (coerced to str). Used for
# the settings fields that input generation populates with Path objects.
PathStr = Annotated[str | None, BeforeValidator(_coerce_pathlike)]


def _coerce_pathlist(v):
    """Accept ``None`` (-> ``[]``), a single path-like, or a list of them for
    settings fields that now hold *multiple* generated paths (one per bgc source
    -- see ``ForcingCfg.surface_forcing_bgc_path``/``boundary_forcing_bgc_path``).
    Each entry is coerced like ``_coerce_pathlike``.
    """
    if v is None:
        return []
    items = v if isinstance(v, (list, tuple)) else [v]
    return [
        os.fspath(item) if isinstance(item, os.PathLike) else item for item in items
    ]


# A list of path strings that also accepts None/a single path-like/Path objects
# (coerced to str each). Used for the bgc forcing-path settings fields, which may
# now hold one entry per bgc source in a category.
PathListStr = Annotated[list[str], BeforeValidator(_coerce_pathlist)]


def _misspelled_keys(
    keys: Iterable[Any], spellings: Mapping[str, str], accepted: Container[str]
) -> list[str]:
    """``<key> (did you mean <name>?)`` for each of ``keys``, in order, that is not
    in ``accepted`` but whose ``casefold()`` is a key of ``spellings`` (casefolded
    spelling -> the name to suggest). Non-string keys are skipped.
    """
    return [
        f"{key} (did you mean {spellings[key.casefold()]}?)"
        for key in keys
        if isinstance(key, str) and key not in accepted and key.casefold() in spellings
    ]


def _misspelled_keys_message(offenders: Sequence[str]) -> str:
    """The one wording for keys :func:`_misspelled_keys` found."""
    return (
        f"Forge would ignore these settings keys: {', '.join(offenders)}. Settings "
        "keys are Forge's lowercase field names, not ROMS namelist spellings."
    )


# ===========================================================================
# Settings-vocabulary models (forge's run-time dict, validated)
#
# DEFAULTS LIVE IN THE YAML, NOT HERE. Each ModelSpec ships its own
# run-time-defaults.yaml with its own values; these models only *validate and
# type* whatever that YAML (plus overrides + dynamically-set values) provides.
# So fields carry NO value defaults — they are required, and an incomplete
# ModelSpec YAML fails validation loudly (naming the missing field). The only
# exceptions are fields that are intentionally ``null`` in the YAML and filled
# at run time (grid file, initial conditions file, s-coord, forcing paths,
# casename, output root); those are ``Optional[...] = None`` — None means
# "pending", not a configured default.
# ===========================================================================
class _SettingsSection(BaseModel):
    # extra="ignore": settings sections carry keys the namelist drops (each
    # section's _carried_keys) and keys of other tiers (_other_tier_keys);
    # check_settings_keys reports any other key before generation.
    model_config = ConfigDict(extra="ignore")

    @classmethod
    def _carried_keys(cls) -> Iterable[str]:
        """Keys Forge's settings carry in this section that no namelist key reads.

        ModelSpecs, the resolver's baselines and stored blueprints hold them
        (``nbgc_flx``, the ``*_vname``/``*_tname`` file-variable names, ...);
        ``extra="ignore"`` drops them, and :func:`check_settings_keys` accepts
        them, so a blueprint written by any C-Star release still processes.
        """
        return ()

    @classmethod
    def _other_tier_keys(cls) -> Iterable[str]:
        """Keys another ucla-roms tier models here but this class does not.

        An exact one is the class's business (a version gate rejects it when set;
        otherwise ``extra="ignore"`` drops it); :meth:`_reject_misspelled_keys`
        rejects their case variants like a field's, so a misspelling fails on
        every tier.
        """
        return ()

    @model_validator(mode="before")
    @classmethod
    def _reject_misspelled_keys(cls, data: Any) -> Any:
        """Fail loudly on a key ``extra="ignore"`` would drop although it names a
        field: one matching a field (or :meth:`_other_tier_keys`) only up to case,
        as ROMS spells many namelist keys (``LLm``, ``NP_XI``, ``wrt_Z``), or the
        field's namelist key (its ``serialization_alias``). Lists every offender.
        """
        if isinstance(data, dict) and (
            offenders := _misspelled_keys(data, *_settings_spellings(cls))
        ):
            raise ValueError(_misspelled_keys_message(offenders))
        return data


def _settings_spellings(
    cls: type[_SettingsSection],
) -> tuple[dict[str, str], frozenset[str]]:
    """``(spellings, accepted)`` for :func:`_misspelled_keys` on ``cls``.

    ``accepted`` holds the keys ``cls`` reads as written -- field names,
    validation-alias choices -- plus :meth:`~_SettingsSection._other_tier_keys`
    and :meth:`~_SettingsSection._carried_keys`;
    ``spellings`` maps each of those, and each field's ``serialization_alias``,
    casefolded, to the name to suggest.
    """
    accepted = {*cls._other_tier_keys(), *cls._carried_keys()}
    spellings = {key.casefold(): key for key in accepted}
    for name, info in cls.model_fields.items():
        aliases = getattr(info.validation_alias, "choices", [info.validation_alias])
        inputs = {name, *(alias for alias in aliases if isinstance(alias, str))}
        accepted |= inputs
        for spelling in (*inputs, info.serialization_alias):
            if spelling:
                spellings[spelling.casefold()] = name
    return spellings, frozenset(accepted)


# Every key a Forge cppdefs.opt.j2 template has read: the vocabulary of the
# ``cppdefs`` section, which has no settings model. A ModelSpec may pin an older
# template commit, so a key leaves this set only when no release can read it.
CPPDEFS_KEYS: frozenset[str] = frozenset(
    {
        "auto_tiling",
        "cdr_forcing",
        "cdr_lite",
        "co2_tvarying",
        "diagnostics",
        "do_upscale",
        "marbl",
        "nhy_forcing",
        "nox_forcing",
        "obc_east",
        "obc_north",
        "obc_south",
        "obc_west",
        "parabolic_splines",
        "sal_restore",
        "sponge_tune",
        "tides",
        "upstream_ts_land_curv",
        "use_pio",
    }
)


def _unknown_keys(
    section: str | None,
    keys: Iterable[Any],
    accepted: Collection[str],
    spellings: Mapping[str, str],
) -> list[str]:
    """``<section>.<key>``, with the nearest accepted name when one is close, for
    each of ``keys`` that is neither in ``accepted`` nor a case variant of a name
    in ``spellings`` (casefolded spelling -> name), which
    :func:`_misspelled_keys` reports instead.
    """
    prefix = f"{section}." if section else ""
    offenders = []
    for key in keys:
        if not isinstance(key, str) or key in accepted or key.casefold() in spellings:
            continue
        folded = {name.casefold(): name for name in sorted(accepted)}
        near = [
            folded[match]
            for match in difflib.get_close_matches(key.casefold(), folded, n=1)
        ]
        offenders.append(
            f"{prefix}{key}" + (f" (did you mean {prefix}{near[0]}?)" if near else "")
        )
    return offenders


def unknown_settings_keys(
    settings: Mapping[str, Any], settings_cls: type[_RunTimeSettingsCommon]
) -> list[str]:
    """Every key of a (possibly partial) settings dict that ``settings_cls``, the
    tier of the pinned ucla-roms release, does not know, each with the nearest
    known name when one is close.

    A section or key another tier models is known here (its version gate reports a
    request the pinned release cannot honor), as are the keys Forge writes but no
    namelist key reads (:meth:`_SettingsSection._carried_keys`), the legacy section
    names :func:`normalize_legacy_sections` renames, and :data:`CPPDEFS_KEYS`.
    Keys inside a section the tier does not model are not checked: pruning drops
    the section. Case variants are left to :func:`_misspelled_keys`.
    """
    spellings, accepted = _settings_spellings(settings_cls)
    top = {*accepted, "cppdefs", *_LEGACY_SECTION_RENAMES}
    offenders = _unknown_keys(None, settings, top, spellings)
    for name, section in settings.items():
        if not isinstance(section, dict):
            continue
        if name == "cppdefs":
            offenders += _unknown_keys(name, section, CPPDEFS_KEYS, {})
            continue
        info = settings_cls.model_fields.get(name)
        cfg = info.annotation if info is not None else None
        if isinstance(cfg, type) and issubclass(cfg, _SettingsSection):
            section_spellings, section_accepted = _settings_spellings(cfg)
            offenders += _unknown_keys(
                name, section, section_accepted, section_spellings
            )
    return offenders


def check_settings_keys(
    settings: Mapping[str, Any], settings_cls: type[_RunTimeSettingsCommon]
) -> None:
    """Raise ``ValueError`` naming every :func:`unknown_settings_keys` offender."""
    if offenders := unknown_settings_keys(settings, settings_cls):
        raise ValueError(
            f"Forge would ignore these unknown settings keys: {', '.join(offenders)}."
        )


class TitleCfg(_SettingsSection):
    casename: str | None = Field(
        default=None, serialization_alias="title"
    )  # set dynamically


class OutputRootNameCfg(_SettingsSection):
    output_root_name: str | None = None  # set dynamically


class TimeSteppingCfg(_SettingsSection):
    ntimes: int
    dt: float
    ndtfast: int
    ninfo: int


class ReferenceDateCfg(_SettingsSection):
    reference_date: list[int] = Field(
        default_factory=lambda: [2000, 1, 1]
    )  # set dynamically from the blueprint's model_reference_date


class GridCfg(_SettingsSection):
    grid_file: PathStr = Field(
        default=None, serialization_alias="grdname"
    )  # set from generated grid


class SCoordCfg(_SettingsSection):
    theta_s: float | None = None  # set from grid
    theta_b: float | None = None
    tcline: float | None = Field(default=None, serialization_alias="hc")


# ``param`` keys counting ucla-roms' passive CDR tracers (>= 0.4.0 only), each
# mapped to the tracers one unit adds (an OAE tracer is an ALK/DIC pair).
_CDR_TRACER_WEIGHTS = {"nt_cdr_oae": 2, "nt_cdr_dor": 1}


class _ParamCfgCommon(_SettingsSection):
    llm: int
    mmm: int
    n: int = Field(serialization_alias="nz")
    np_xi: int
    np_eta: int
    nt_passive: int
    ntrc_bio: int = Field(serialization_alias="nt_bgc")

    @classmethod
    def _carried_keys(cls) -> Iterable[str]:
        # The resolver writes the shared-memory tiling; ucla-roms hardcodes it.
        return ("nsub_x", "nsub_e")


class ParamCfg(_ParamCfgCommon):
    """``param`` settings for ucla-roms < 0.4.0, which has no CDR tracer counts."""

    @classmethod
    def _other_tier_keys(cls) -> Iterable[str]:
        # ParamCfgV0_4_0's CDR tracer counts: _reject_cdr_tracer_counts is their gate.
        return _CDR_TRACER_WEIGHTS

    @model_validator(mode="before")
    @classmethod
    def _reject_cdr_tracer_counts(cls, data: Any) -> Any:
        """Fail loudly on a non-zero CDR tracer count rather than letting
        ``extra="ignore"`` drop it: the tracers would be counted into the
        per-tracer arrays (:func:`n_tracers_from_param`) but never created.
        """

        def _is_set(value: Any) -> bool:
            try:
                return int(value) != 0
            except (TypeError, ValueError):
                return value is not None  # unparseable: not a "no tracers" value

        if isinstance(data, dict):
            if set_keys := [k for k in _CDR_TRACER_WEIGHTS if _is_set(data.get(k))]:
                raise ValueError(
                    f"param.{'/'.join(set_keys)} requires ucla-roms >= 0.4.0; the "
                    f"pinned ucla-roms release has no passive CDR tracers."
                )
        return data


class ParamCfgV0_4_0(_ParamCfgCommon):
    """``param`` settings for ucla-roms >= 0.4.0.

    Deliberate defaults (like :class:`PioSettingsCfg`): blueprints saved before
    these keys existed bypass the resolver and hit ``model_validate`` directly,
    and 0 is the Fortran initializer (no CDR tracers).
    """

    nt_cdr_oae: int = Field(default=0, ge=0)
    nt_cdr_dor: int = Field(default=0, ge=0)


def _edge_tile_width(points: int, tiles: int) -> int:
    """Width of the narrower edge tile when ucla-roms splits ``points`` grid points
    into ``tiles`` MPI tiles (``mpi_setup`` in ``roms_mpi.F90``, unchanged from
    0.3.0 to 0.15.0): every tile gets ``ceil(points / tiles)`` points, and the
    surplus is taken from the first tile (half, rounded down) and the last (the
    rest).
    """
    width = -(-points // tiles)
    surplus = tiles * width - points
    return points if tiles == 1 else width - (surplus + 1) // 2


def check_tile_sizes(param: Mapping[str, Any], *, auto_tiling: bool) -> None:
    """Raise ``ValueError`` if ``param.np_xi``/``np_eta`` split ``llm``/``mmm``
    into an edge tile with no grid points (:func:`_edge_tile_width`), naming the
    most tiles that work. Under ``auto_tiling`` ROMS chooses the tiles from the
    land mask, and the namelist values are placeholders, so nothing is checked.

    Only a tile with no points is refused: that is the case the ucla-roms source
    shows cannot run. A tile narrower than the two-point halo is not.
    """
    if auto_tiling:
        return
    problems = []
    for axis, points_key, tiles_key, field in (
        ("xi", "llm", "np_xi", "n_procs_x"),
        ("eta", "mmm", "np_eta", "n_procs_y"),
    ):
        try:
            points, tiles = int(param[points_key]), int(param[tiles_key])
        except (KeyError, TypeError, ValueError):
            continue  # absent or malformed: nothing to check, or reported elsewhere
        if points < 1 or tiles < 1 or _edge_tile_width(points, tiles) >= 1:
            continue
        best = max(
            n
            for n in range(1, min(tiles, points) + 1)
            if _edge_tile_width(points, n) >= 1
        )
        problems.append(
            f"param.{tiles_key}={tiles} (partitioning.{field}) cannot split the "
            f"{points} {axis} points (param.{points_key}): ucla-roms gives every "
            f"tile {-(-points // tiles)} "
            "and takes the surplus from the first and last tile, which leaves an "
            f"edge tile with {_edge_tile_width(points, tiles)}. The largest "
            f"{tiles_key} up to {tiles} that works is {best}."
        )
    if problems:
        raise ValueError(" ".join(problems))


def n_tracers_from_param(param: dict[str, Any]) -> int:
    """Total ROMS tracer count from a ``param`` settings dict, mirroring
    ucla-roms ``param.F90``: T + S + BGC (``ntrc_bio``) + passive
    (``nt_passive``) + ``2*nt_cdr_oae + nt_cdr_dor`` (each OAE tracer is an
    ALK/DIC pair). Missing keys count as 0.
    """
    return (
        2
        + int(param.get("ntrc_bio", 0))
        + int(param.get("nt_passive", 0))
        + sum(w * int(param.get(k, 0)) for k, w in _CDR_TRACER_WEIGHTS.items())
    )


BgcMode = Literal["marbl", "none", "cdr_lite"]
"""The build mode a ModelSpec/blueprint selects for ocean biogeochemistry.

``"marbl"`` compiles MARBL (BGC tracers named by MARBL); ``"none"`` is a
physics-only build; ``"cdr_lite"`` is a build without MARBL whose only extra
tracers are ucla-roms' dedicated CDR-lite tracers (``CDR_LITE`` cppkey). Lives
here, with the rules keyed on it, so the guarded execution modules and
``models``/``resolve``/the catalog share one definition.
"""


def bgc_mode_from_cppdefs(cppdefs: Mapping[str, Any]) -> BgcMode:
    """The :data:`BgcMode` a stored blueprint's ``cppdefs`` encode.

    The one derivation of the three-valued mode from compile-time settings:
    ``marbl`` wins (MARBL with the online CDR-lite sensitivities also sets
    ``cdr_lite``, and is still a MARBL build); ``cdr_lite`` without MARBL is
    the CDR-lite mode; anything else is physics-only. Rules that only ask
    whether MARBL is present keep reading ``cppdefs.marbl`` directly.
    """
    if cppdefs.get("marbl"):
        return "marbl"
    return "cdr_lite" if cppdefs.get("cdr_lite") else "none"


# Names ucla-roms (and roms-tools' CDR forcing tracer axis) gives the generated
# tracers: ``passive_tracer<i>``, ``CDR_OAE_ALK<k>``/``CDR_OAE_DIC<k>`` (one pair
# per OAE release) and ``CDR_DOR_DIC<j>``. ``temp``/``salt`` lead every axis.
_PASSIVE_TRACER_RE = re.compile(r"passive_tracer(\d+)")
_OAE_TRACER_RE = re.compile(r"CDR_OAE_(ALK|DIC)(\d+)")
_DOR_TRACER_RE = re.compile(r"CDR_DOR_DIC(\d+)")
_PHYSICS_TRACER_NAMES = ("temp", "salt")


def cdr_tracer_role(name: str) -> tuple[str, str] | None:
    """The ``(tracer_set, role_key)`` a generated CDR tracer is fed through.

    ``role_key`` is the key a roms-tools ``TracerPerturbation`` of that
    ``tracer_set`` uses for the flux: ``ALK``/``DIC`` for ``cdr_lite`` (a DOR
    tracer is fed by a DIC-only release) and ``passive_tracer`` for ``passive``.
    ``None`` for any other name (``temp``/``salt``, MARBL's).
    """
    if _PASSIVE_TRACER_RE.fullmatch(name):
        return "passive", "passive_tracer"
    if match := _OAE_TRACER_RE.fullmatch(name):
        return "cdr_lite", match[1]
    if _DOR_TRACER_RE.fullmatch(name):
        return "cdr_lite", "DIC"
    return None


@dataclass(frozen=True)
class CdrTracerCounts:
    """Tracer counts read off a CDR forcing's tracer axis by :func:`cdr_tracer_counts`."""

    n_passive: int
    """Passive (dye) tracers, ``param.nt_passive``."""
    n_oae_pairs: int
    """OAE ALK/DIC pairs, ``param.nt_cdr_oae``."""
    n_dor: int
    """DOR tracers, ``param.nt_cdr_dor``."""
    other: tuple[str, ...]
    """Axis names that are none of the above (MARBL tracers), in axis order."""


def cdr_tracer_counts(tracer_names: Sequence[str]) -> CdrTracerCounts:
    """Count the generated tracers on a CDR forcing's ``tracer_name`` axis.

    ``temp``/``salt`` are skipped and unrecognized names (MARBL's) are returned
    in ``other``. Each family must be numbered ``1..n`` without gaps or repeats,
    and ``CDR_OAE_ALK<k>``/``CDR_OAE_DIC<k>`` must come as pairs: ROMS names its
    tracers from the counts alone, so any other axis cannot be described by
    ``nt_passive``/``nt_cdr_oae``/``nt_cdr_dor``.

    Raises ``ValueError`` listing every malformed family.
    """
    passive: list[int] = []
    oae: dict[str, list[int]] = {"ALK": [], "DIC": []}
    dor: list[int] = []
    other: list[str] = []
    for name in map(str, tracer_names):
        if name in _PHYSICS_TRACER_NAMES:
            continue
        if match := _PASSIVE_TRACER_RE.fullmatch(name):
            passive.append(int(match[1]))
        elif match := _OAE_TRACER_RE.fullmatch(name):
            oae[match[1]].append(int(match[2]))
        elif match := _DOR_TRACER_RE.fullmatch(name):
            dor.append(int(match[1]))
        else:
            other.append(name)
    problems = [
        f"{label}<k> is numbered {sorted(indices)}, not 1..{len(indices)}"
        for label, indices in (
            ("passive_tracer", passive),
            ("CDR_OAE_ALK", oae["ALK"]),
            ("CDR_OAE_DIC", oae["DIC"]),
            ("CDR_DOR_DIC", dor),
        )
        if sorted(indices) != list(range(1, len(indices) + 1))
    ]
    if len(oae["ALK"]) != len(oae["DIC"]):
        problems.append(
            f"CDR_OAE_ALK<k>/CDR_OAE_DIC<k> do not pair up ({len(oae['ALK'])} ALK, "
            f"{len(oae['DIC'])} DIC)"
        )
    if problems:
        raise ValueError(
            "CDR forcing tracer axis is not a valid ROMS tracer layout: "
            + "; ".join(problems)
            + "."
        )
    return CdrTracerCounts(
        n_passive=len(passive),
        n_oae_pairs=len(oae["ALK"]),
        n_dor=len(dor),
        other=tuple(other),
    )


def check_bgc_tracer_count(param: dict[str, Any], *, bgc_mode_is_marbl: bool) -> None:
    """Reject BGC tracers (``param.ntrc_bio``, the namelist's ``nt_bgc``) in a
    build without MARBL.

    ucla-roms sizes its tracer arrays from ``nt_bgc`` at runtime, but only MARBL
    names the BGC tracer slots: without it they stay uninitialized and ROMS later
    aborts looking up forcing variables under garbage names. Shared by the
    resolver (authoring time), :func:`validate_run_time_sections` (stored
    blueprints, before data staging), and the executor's ``configure_build``
    (the build-time net), like :func:`check_cdr_output_sections`.

    Raises ``ValueError`` if ``ntrc_bio > 0`` while ``bgc_mode_is_marbl`` is False.
    """
    ntrc_bio = int(param.get("ntrc_bio", 0))
    if ntrc_bio > 0 and not bgc_mode_is_marbl:
        raise ValueError(
            f"param.ntrc_bio={ntrc_bio} but MARBL is off (cppdefs.marbl=False): "
            "only MARBL names the BGC tracer slots, so ucla-roms would allocate "
            f"{ntrc_bio} unnamed tracers. Set param.ntrc_bio to 0."
        )


class _PioSettingsCfgCommon(_SettingsSection):
    # Deliberate default (like ExtractDataCfg.extract_root_name above): blueprints
    # saved before &PIO_SETTINGS existed bypass the resolver and hit
    # model_validate directly, so the Pydantic default is what keeps them valid.
    # None renders as an empty namelist value (``pio_stride = ,``); C-Star sets it
    # at launch to the ranks on one node (``ROMSSimulation._fill_pio_stride``).
    pio_stride: int | None = Field(default=1, ge=1)


def _pio_direct_read_requested(value: Any) -> bool:
    """Whether a ``pio_settings.pio_direct_read`` value asks for more than an older
    release can do.

    An older release reads the grid and initial files through PIO. That is what
    ``'off'`` asks for, and what ``'on'`` ends in wherever a direct read is not
    possible (0.16 itself falls back to PIO for files it cannot read directly,
    with the same results bit for bit), so ``None``, ``'on'`` and ``'off'`` are
    not requested. ``'verify'`` (a comparison of the two reads, which an older
    release cannot make) and any value that is not a read mode are requested.
    """
    return value not in (None, PIO_DIRECT_READ_ON, PIO_DIRECT_READ_OFF)


class PioSettingsCfg(_PioSettingsCfgCommon):
    """``pio_settings`` for ucla-roms < 0.16.0, which reads the grid and initial
    files through PIO.
    """

    @classmethod
    def _other_tier_keys(cls) -> Iterable[str]:
        # PioSettingsCfgV0_16_0's read mode: _reject_pio_direct_read is its gate.
        return ("pio_direct_read",)

    @model_validator(mode="before")
    @classmethod
    def _reject_pio_direct_read(cls, data: Any) -> Any:
        """Fail loudly on a ``pio_direct_read`` this release cannot honor rather
        than letting ``extra="ignore"`` drop it. An unset, ``'on'`` or ``'off'``
        value ends in a read through PIO here, so it passes (a shared spec may
        carry it) and is dropped; ``'verify'`` and a non-mode value are refused.
        """
        if isinstance(data, dict) and _pio_direct_read_requested(
            data.get("pio_direct_read")
        ):
            version = ".".join(str(part) for part in UCLA_ROMS_0_16_0)
            raise ValueError(
                f"pio_settings.pio_direct_read={data['pio_direct_read']!r} requires "
                f"ucla-roms >= {version}; the pinned ucla-roms release reads the "
                "grid and initial files through PIO only. Use "
                f"{PIO_DIRECT_READ_ON!r} or {PIO_DIRECT_READ_OFF!r} (both read "
                "through PIO there), or pin a newer release."
            )
        return data


class PioSettingsCfgV0_16_0(_PioSettingsCfgCommon):
    """``pio_settings`` for ucla-roms >= 0.16.0: adds ``pio_direct_read``, how the
    grid and initial/restart files are read: ``'on'`` directly with O_DIRECT when
    they are classic netCDF, ``'off'`` through PIO, ``'verify'`` both ways with
    a report of differing values. It is read only in PARALLEL_IO builds.

    Deliberate default (like :class:`VSpongeCfgV0_13_0`): blueprints and
    ModelSpecs written before the key existed bypass the resolver and hit
    ``model_validate`` directly; the value is the ucla-roms one.
    """

    pio_direct_read: PioDirectRead = Field(default=PIO_DIRECT_READ_ON)


class ImplicitFsCfg(_SettingsSection):
    # Deliberate defaults, equal to the &IMPLICIT_FS ones (ImplicitFsSettings): a
    # blueprint saved before the group existed bypasses the resolver and hits
    # model_validate directly, and an absent group means ``split`` in ucla-roms.
    fs_mode: FsMode = Field(default=FS_MODE_SPLIT)
    fs_nsub: int = Field(default=2, ge=1, le=4)
    fs_rho_inf: float = Field(default=0.5, ge=0.0, lt=1.0)
    fs_tol: float = Field(default=1.0e-8, gt=0.0)
    fs_verbose: int = Field(default=0, ge=0)


class TracerAdvectionCfg(_SettingsSection):
    """``tracer_advection`` settings for ucla-roms >= 0.18.0
    (``&TRACER_ADVECTION_SETTINGS``, PR #568): the horizontal and vertical scheme
    of the active tracers (temperature, salinity) and of the passive ones (every
    other tracer), and the positivity limiter on the passive tracers. The MPDATA
    and limiter-report keys stay at the namelist's defaults.

    Deliberate defaults, equal to the namelist's: blueprints and ModelSpecs
    written before the section existed bypass the resolver and hit
    ``model_validate`` directly, and the defaults advect as the older releases do.
    The rules between these keys and other settings are
    :func:`check_tracer_advection`'s.
    """

    active_horizontal: ActiveHorizontal = Field(default="u3")
    active_vertical: TracerAdvectionVertical = Field(default="default")
    passive_horizontal: TracerAdvectionHorizontal = Field(default="u3")
    passive_vertical: TracerAdvectionVertical = Field(default="default")
    passive_posdef_limit: bool = Field(default=False)


class InitialCfg(_SettingsSection):
    initial_file: PathStr = Field(
        default=None, serialization_alias="inifile"
    )  # set from generated IC


class ForcingCfg(_SettingsSection):
    surface_forcing_path: PathStr = None
    surface_forcing_bgc_path: PathListStr = Field(default_factory=list)
    """One path per surface bgc source (e.g. UNIFIED + MBL_co2 both contribute) --
    was a last-write-wins scalar; ROMS's ``frcfiles`` array scans all listed files
    for whichever variables it needs, so all of them must survive into the
    namelist (see ``_FORCING_ORDER`` in ``build_namelist``)."""
    boundary_forcing_path: PathStr = None
    boundary_forcing_bgc_path: PathListStr = Field(default_factory=list)
    """One path per boundary bgc source. See ``surface_forcing_bgc_path``."""
    tidal_forcing_path: PathStr = None
    river_path: PathStr = None


class BlkFrcCfg(_SettingsSection):
    interp_frc: bool = Field(serialization_alias="interp_bulk_frc")
    check_bulk_frc_units: bool


class FluxFrcCfg(_SettingsSection):
    interp_flux_frc: bool


class RiverFrcCfg(_SettingsSection):
    river_source: bool
    analytical: bool = Field(serialization_alias="river_analytical")
    nriv: int

    @classmethod
    def _carried_keys(cls) -> Iterable[str]:
        return ("rvol_vname", "rvol_tname", "rtrc_vname", "rtrc_tname")


class TidesCfg(_SettingsSection):
    bry_tides: bool
    pot_tides: bool
    ana_tides: bool
    ntides: int


class _OceanVarsCfgCommon(_SettingsSection):
    wrt_file_his: bool
    output_period_his: float
    nrpf_his: int
    wrt_z: bool
    wrt_ub: bool
    wrt_vb: bool
    wrt_u: bool
    wrt_v: bool
    wrt_r: bool
    wrt_o: bool
    wrt_w: bool
    wrt_akv: bool
    wrt_akt: bool
    wrt_aks: bool
    wrt_hbls: bool
    wrt_hbbl: bool
    wrt_file_avg: bool
    output_period_avg: float
    nrpf_avg: int
    wrt_avg_z: bool
    wrt_avg_ub: bool
    wrt_avg_vb: bool
    wrt_avg_u: bool
    wrt_avg_v: bool
    wrt_avg_r: bool
    wrt_avg_o: bool
    wrt_avg_w: bool
    wrt_avg_akv: bool
    wrt_avg_akt: bool
    wrt_avg_aks: bool
    wrt_avg_hbls: bool
    wrt_avg_hbbl: bool
    wrt_file_rst: bool
    monthly_restarts: bool
    output_period_rst: float


class OceanVarsCfg(_OceanVarsCfgCommon):
    """``ocean_vars`` settings for ucla-roms < 0.5.0."""

    nrpf_rst: int


class OceanVarsCfgV0_5_0(_OceanVarsCfgCommon):
    """``ocean_vars`` settings for ucla-roms >= 0.5.0.

    ``nrpf_rst`` was removed in ucla-roms 0.5.0: the restart record count is
    now hardcoded in Fortran rather than namelist-configurable.
    """

    @classmethod
    def _other_tier_keys(cls) -> Iterable[str]:
        # OceanVarsCfg's nrpf_rst: dropped here, as shared OutputSpecs carry it.
        return ("nrpf_rst",)


def check_rst_period_divisible(
    dt: float | None, ocean_vars: _OceanVarsCfgCommon | dict[str, Any]
) -> None:
    """Raise ``ValueError`` if ``ocean_vars.output_period_rst`` isn't an integer
    multiple of ``dt`` -- restart writes must land on a timestep.

    Forge-vocabulary shim over
    :func:`cstar.roms.precheck.check_restart_period_divisible_by_dt` (the
    single home for this rule): ``ocean_vars``' fields already ARE the real
    Fortran namelist keys (``wrt_file_rst``/``monthly_restarts``/
    ``output_period_rst``, no aliasing -- see :data:`_PRECHECK_SECTIONS`),
    so it's passed straight through as the canonical ``basic_output_settings``
    group, whether it's a plain dict (the resolver's world) or an
    ``OceanVarsCfg`` (the pydantic validator's world) -- both forms are
    accepted transparently by the canonical function's own container reader.
    """
    _check_restart_period_divisible_by_dt(
        {"time_stepping": {"dt": dt}, "basic_output_settings": ocean_vars}
    )


def cppdefs_for_precheck(
    cppdefs: dict[str, Any] | None,
    upscale_output: Any,
    settings_cls: type[_RunTimeSettingsCommon],
) -> dict[str, Any]:
    """Build the cppdef-activity mapping :func:`cstar.roms.precheck.check_output_streams_divide_rst`
    expects, from forge's resolved ``cppdefs`` section plus ``upscale_output``.

    Two of that function's guard names aren't literal ``cppdefs.*`` keys in
    forge's settings, but are still real, derivable, compile-time-active flags
    (see ``templates/compile-time/cppdefs.opt.j2``):

    * ``marbl_diags`` -- the template ``#define``s ``MARBL_DIAGS`` exactly
      when it ``#define``s ``MARBL`` (forge has no separate MARBL_DIAGS
      toggle), so this mirrors ``cppdefs["marbl"]``.
    * ``upscaling`` -- the template ``#define``s ``UPSCALING`` exactly when
      ``upscale_output.do_upscale`` is true; there is no ``cppdefs.upscaling``
      key at all, so it's read off the run-time section instead.

    ``diagnostics`` and ``biology_bec2`` need no such derivation:
    ``cppdefs.diagnostics`` is the literal key the template ``#define``s
    ``DIAGNOSTICS`` from (absent reads as off, as in the template), and the
    template hardcodes ``#undef BIOLOGY_BEC2`` (no BEC2 support yet), so its
    absence already correctly reads as "inactive" to the checker.

    Both derived keys are always OVERWRITTEN (not just filled in when absent):
    ``cppdefs`` is an unvalidated dict, so a hand-edited/legacy blueprint could
    carry a stale ``"upscaling"``/``"marbl_diags"`` key that must never mask
    the real, template-derived value.

    On a tier whose release reads no ``cppdefs.opt`` (``settings_cls``) the build
    compiles in every stream that the namelist gates, so the keys of
    :data:`~cstar.roms.precheck.ALWAYS_BUILT_CPPDEFS` are on whatever ``cppdefs``
    says.
    """

    def _get(section: Any, key: str) -> Any:
        if section is None:
            return None
        return (
            section.get(key)
            if isinstance(section, dict)
            else getattr(section, key, None)
        )

    result = dict(cppdefs or {})
    result["marbl_diags"] = bool(result.get("marbl", False))
    result["upscaling"] = bool(_get(upscale_output, "do_upscale"))
    if not _NAMELIST_SCHEMA_BY_RUN_TIME_SETTINGS[settings_cls].reads_cppdefs_opt:
        result.update(dict.fromkeys(ALWAYS_BUILT_CPPDEFS, True))
    return result


def check_output_streams_divide_rst(
    settings: Any,
    cppdefs: Any = None,
    *,
    settings_cls: type[_RunTimeSettingsCommon] | None = None,
) -> None:
    """Forge-side entry to ``cstar.roms.precheck.check_output_streams_divide_rst``.

    The general ucla-roms output-stream / restart-rollover precheck lives in
    C-Star; this keeps the resolver and executor on one forge-side import path
    alongside the forge-shaped helpers above. ``settings_cls`` (the pinned
    tier) selects the namelist schema whose rows apply (the ``sflx`` gate grew
    in ucla-roms 0.13.0); ``None`` checks against the newest one.
    """
    _check_output_streams_divide_rst(
        settings,
        cppdefs,
        schema=(
            None
            if settings_cls is None
            else _NAMELIST_SCHEMA_BY_RUN_TIME_SETTINGS[settings_cls]
        ),
    )


def check_marbl_step_averages(
    settings: Mapping[str, Any],
    *,
    settings_cls: type[_RunTimeSettingsCommon],
    roms_ref: str | None,
) -> None:
    """Raise ``NamelistConsistencyError`` if an averaged MARBL output stream of
    forge's ``settings`` would not end on a MARBL step, which ucla-roms >= 0.13.0
    refuses at startup.

    Forge-vocabulary shim over
    :func:`cstar.roms.precheck.check_averages_end_on_marbl_step` (the single
    home for this rule), gated on ``roms_ref`` by
    :func:`cstar.roms.precheck.averages_end_on_marbl_step_applies_to`: a branch
    counts as the latest release, and an unresolved commit hash is not checked
    (``configure_build`` checks the release it resolves to). The ``cdr_output``
    and ``bgc`` streams are translated through ``settings_cls``'s Cfg classes
    (:func:`canonical_output_sections_for_precheck`); ``dt`` and
    ``marbl_timestep`` already are the real Fortran keys. Raises pydantic's
    ``ValidationError`` for a malformed output section.
    """
    if not _averages_end_on_marbl_step_applies_to(roms_ref):
        return
    canonical = canonical_output_sections_for_precheck(dict(settings), settings_cls)
    canonical["time_stepping"] = {"dt": (settings.get("time_stepping") or {}).get("dt")}
    canonical["marbl_biogeochemistry_settings"] = {
        "marbl_timestep": (settings.get("marbl_bgc") or {}).get("marbl_timestep")
    }
    _check_averages_end_on_marbl_step(
        canonical,
        cppdefs_for_precheck(
            settings.get("cppdefs"), settings.get("upscale_output"), settings_cls
        ),
    )


def check_output_cadence(
    settings: Mapping[str, Any],
    *,
    settings_cls: type[_RunTimeSettingsCommon],
    start_date: datetime | None = None,
    end_date: datetime | None = None,
) -> list[str]:
    """Check forge's ``settings`` against the output-period and MARBL-step rules of
    :mod:`cstar.roms.precheck`, returning the warnings for the caller to log.

    Raises ``NamelistConsistencyError`` when an enabled history, average or BGC
    period is not a whole multiple of ``dt`` (Rule H) or the MARBL step would
    exceed 10,800 s (Rule I); ucla-roms stops at start-up on both. Warns for every
    other stream whose period is not a multiple of ``dt``, naming the period ROMS
    will use. Given the window, also warns when no stream writes in it (Rule K):
    a warning, not an error, because the window is Forge's input window and a
    ``ucla_roms`` step may run part of it, as the ``ucla_roms`` pre-run check,
    which refuses, knows. Forge-vocabulary shim over those functions: the output
    sections are translated through ``settings_cls``'s Cfg classes
    (:func:`canonical_output_sections_for_precheck`, which raises pydantic's
    ``ValidationError`` for a malformed section); ``dt`` and ``marbl_timestep``
    already are the real Fortran keys.
    """
    dt = (settings.get("time_stepping") or {}).get("dt")
    canonical = canonical_output_sections_for_precheck(dict(settings), settings_cls)
    canonical["marbl_biogeochemistry_settings"] = {
        "marbl_timestep": (settings.get("marbl_bgc") or {}).get("marbl_timestep")
    }
    canonical["time_stepping"] = {"dt": dt}
    cppdefs = cppdefs_for_precheck(
        settings.get("cppdefs"), settings.get("upscale_output"), settings_cls
    )
    schema = _NAMELIST_SCHEMA_BY_RUN_TIME_SETTINGS[settings_cls]
    _check_output_periods_divisible_by_dt(canonical, cppdefs, schema=schema)
    _check_marbl_step_ceiling(canonical, cppdefs)
    messages = _output_period_drift_warnings(canonical, cppdefs, schema=schema)
    if start_date is not None and end_date is not None and dt:
        seconds = (end_date - start_date).total_seconds()
        canonical["time_stepping"]["ntimes"] = int(seconds // dt)
        try:
            _check_output_written_in_window(
                canonical, cppdefs, start_date=start_date, schema=schema
            )
        except NamelistConsistencyError as exc:
            messages.append(str(exc))
    return messages


class _TsOutputCfgCommon(_SettingsSection):
    wrt_temp: bool
    wrt_salt: bool
    wrt_temp_dia: bool
    wrt_salt_dia: bool


# ``ts_output`` keys writing temperature and salinity to the averages file
# (ucla-roms >= 0.14.0 only).
_AVG_TS_KEYS = ("wrt_avg_temp", "wrt_avg_salt")


class TsOutputCfg(_TsOutputCfgCommon):
    """``ts_output`` settings for ucla-roms < 0.14.0, which cannot write
    temperature or salinity to the averages file.
    """

    @classmethod
    def _other_tier_keys(cls) -> Iterable[str]:
        # TsOutputCfgV0_14_0's averages switches: _reject_avg_ts is their gate.
        return _AVG_TS_KEYS

    @model_validator(mode="before")
    @classmethod
    def _reject_avg_ts(cls, data: Any) -> Any:
        """Fail loudly on a requested ``wrt_avg_temp``/``wrt_avg_salt`` rather
        than letting ``extra="ignore"`` drop it: the averages file would lack the
        field. A switched-off value passes (a shared spec may carry it) and is
        dropped. Lists every requested key.
        """
        if isinstance(data, dict) and (
            requested := [key for key in _AVG_TS_KEYS if _flag_requested(data.get(key))]
        ):
            version = ".".join(str(part) for part in UCLA_ROMS_0_14_0)
            raise ValueError(
                f"ts_output.{'/'.join(requested)} requires ucla-roms >= {version}; "
                "the pinned ucla-roms release cannot write temperature or salinity "
                "to the averages file. Turn it off, or pin a newer release."
            )
        return data


class TsOutputCfgV0_14_0(_TsOutputCfgCommon):
    """``ts_output`` settings for ucla-roms >= 0.14.0: adds ``wrt_avg_temp`` and
    ``wrt_avg_salt``, which write temperature and salinity to the averages file
    (PR #413). Like every ``wrt_avg_*`` key they take effect only with
    ``ocean_vars.wrt_file_avg``.

    Deliberate defaults (like :class:`VSpongeCfgV0_13_0`): blueprints and
    ModelSpecs written before the keys existed bypass the resolver and hit
    ``model_validate`` directly; the values are the ucla-roms initializers.
    """

    wrt_avg_temp: bool = Field(default=False)
    wrt_avg_salt: bool = Field(default=False)


class FrcOutputCfg(_SettingsSection):
    wrt_frc: bool
    wrt_frc_avg: bool
    output_period: float = Field(serialization_alias="output_period_frc")
    nrpf: int = Field(serialization_alias="nrpf_frc")


class ExtractDataCfg(_SettingsSection):
    do_extract: bool
    extract_file: str
    nrpf: int = Field(serialization_alias="nrpf_extract")
    n_chd: int
    theta_s_chd: float
    theta_b_chd: float
    hc_chd: float
    extract_period: float = Field(serialization_alias="output_period_extract")
    extract_root_name: str = "child"


class ExtractDataCfgV0_12_0(_SettingsSection):
    """``extract_data`` settings for ucla-roms >= 0.12.0: one entry per child in
    each per-child key (``extract_file``, ``n_chd``, ``theta_s_chd``,
    ``theta_b_chd``, ``hc_chd``, ``extract_root_name``), a bare value for one child.
    """

    do_extract: bool
    extract_file: str | list[str]
    nrpf: int = Field(serialization_alias="nrpf_extract")
    n_chd: int | list[int]
    theta_s_chd: float | list[float]
    theta_b_chd: float | list[float]
    hc_chd: float | list[float]
    extract_period: float = Field(serialization_alias="output_period_extract")
    extract_root_name: str | list[str] = "child"

    @model_validator(mode="after")
    def _check_children(self) -> ExtractDataCfgV0_12_0:
        if problems := extract_children_problems(self.model_dump(), self.do_extract):
            raise ValueError("; ".join(problems))
        return self


class SpongeTuneCfg(_SettingsSection):
    ub_tune: bool
    spn_avg: bool = Field(serialization_alias="sponge_avg")
    sp_timscale: float = Field(serialization_alias="sponge_timescale")
    wrt_sponge: bool
    nrpf: int = Field(serialization_alias="nrpf_sponge")
    output_period: float = Field(serialization_alias="output_period_sponge")

    @classmethod
    def _carried_keys(cls) -> Iterable[str]:
        return tuple(
            f"pflx_{edge}_{kind}name" for edge in "wesn" for kind in ("v", "t")
        )


class CalcPflxCfg(_SettingsSection):
    calc_pflx: bool
    timescale: float = Field(serialization_alias="pflx_timescale")


class ZsliceCfg(_SettingsSection):
    do_zslice: bool
    zslice_avg: bool
    wrt_t_zsl: bool = Field(serialization_alias="wrt_t_zslice")
    wrt_u_zsl: bool = Field(serialization_alias="wrt_u_zslice")
    wrt_v_zsl: bool = Field(serialization_alias="wrt_v_zslice")
    output_period: float = Field(serialization_alias="output_period_zslice")
    nrpf: int = Field(serialization_alias="nrpf_zslice")
    ndep: int
    vecdep: list[float]
    nt_z: int = Field(serialization_alias="nt_zslice")
    trc2zsc: list[int]


class BgcCfg(_SettingsSection):
    interp_frc: bool = Field(serialization_alias="interp_bgc_frc")
    wrt_his: bool = Field(serialization_alias="wrt_bgc_his")
    output_period_his: float = Field(serialization_alias="output_period_bgc_his")
    nrpf_his: int = Field(serialization_alias="nrpf_bgc_his")
    wrt_avg: bool = Field(serialization_alias="wrt_bgc_avg")
    output_period_avg: float = Field(serialization_alias="output_period_bgc_avg")
    nrpf_avg: int = Field(serialization_alias="nrpf_bgc_avg")
    wrt_his_dia: bool = Field(serialization_alias="wrt_bgc_dia_his")
    output_period_his_dia: float = Field(
        serialization_alias="output_period_bgc_his_dia"
    )
    nrpf_his_dia: int = Field(serialization_alias="nrpf_bgc_his_dia")
    wrt_avg_dia: bool = Field(serialization_alias="wrt_bgc_dia_avg")
    output_period_avg_dia: float = Field(
        serialization_alias="output_period_bgc_avg_dia"
    )
    nrpf_avg_dia: int = Field(serialization_alias="nrpf_bgc_avg_dia")
    xco2air_default: float

    @classmethod
    def _carried_keys(cls) -> Iterable[str]:
        return ("nbgc_flx",)


class CdrFrcCfg(_SettingsSection):
    cdr_source: bool
    cdr_file: str
    ncdr_parm: int = Field(serialization_alias="cdr_ncdr_parm")
    nz_chd: int = Field(serialization_alias="cdr_nz_chd")
    forcing_depth_profiles: bool = Field(
        serialization_alias="cdr_forcing_depth_profiles"
    )
    forcing_3d: bool = Field(serialization_alias="cdr_forcing_3d")
    forcing_parameterized: bool = Field(serialization_alias="cdr_forcing_parameterized")
    time_interpolation: bool = Field(serialization_alias="cdr_time_interpolation")
    relocate_to_wet_pts: bool = Field(serialization_alias="cdr_relocate_to_wet_pts")
    cdr_volume: bool

    @classmethod
    def _carried_keys(cls) -> Iterable[str]:
        return (
            *(
                f"cdr{kind}_{part}name"
                for kind in ("vol", "trc", "flx")
                for part in "vt"
            ),
            "cdr_loc_lon",
            "cdr_loc_lat",
            "cdr_loc_dep",
            "cdr_scl_hor",
            "cdr_scl_vrt",
        )


# MARBL diagnostics ucla-roms' cdr_output module looks up by name with no
# missing-name guard (absence segfaults) — must be in
# marbl_bgc.marbl_diagnostics_to_write whenever do_cdr_output is enabled.
# Defined here so both the resolver and the executor can import them.
CDR_OUTPUT_REQUIRED_MARBL_DIAGNOSTICS = (
    "zsatarag",
    "zsatcalc",
    "CO3",
    "CO3_ALT_CO2",
    "co3_sat_arag",
    "co3_sat_calc",
)


# ucla-roms release from which cdr_frc parameterized releases run without MARBL (PR #379).
CDR_FORCING_WITHOUT_MARBL_MIN_ROMS: tuple[int, int, int] = (0, 9, 1)

# ucla-roms release from which depth-profile CDR forcing (the "upscaled" mode) runs
# without MARBL (PR #390): each column of ``cdr_trcflx_profile`` goes to the tracer
# named in the file's ``cdr_trc_name``, so a CDR-lite parent receives a child's
# upscaled CDR-lite fluxes. A file without ``cdr_trc_name`` still holds MARBL's ALK
# and DIC and still needs MARBL.
UPSCALED_CDR_WITHOUT_MARBL_MIN_ROMS: tuple[int, int, int] = (0, 11, 0)

# ucla-roms release from which ``cdr_nz_chd = 0`` makes depth-profile CDR forcing
# take its level count from the file's ``s_rho`` (PR #390). A nonzero value that
# disagrees with the file aborts at init there; earlier releases remap with the
# value as given (a mismatch silently corrupts the remap).
CDR_NZ_CHD_FROM_FILE_MIN_ROMS: tuple[int, int, int] = (0, 11, 0)


def cdr_nz_chd_from_file(roms_ref: str | None) -> bool:
    """Whether the pinned ucla-roms reads the depth-profile level count from the
    CDR forcing file when ``cdr_nz_chd`` is 0
    (:data:`CDR_NZ_CHD_FROM_FILE_MIN_ROMS`). A ``roms_ref`` that is not a
    release tag counts as the latest release, like :func:`check_cdr_forcing_mode`.
    The resolver leaves a commit-hash pin to ``configure_build``, which asks with
    the release the hash resolves to.
    """
    version = roms_version_from_ref(roms_ref)
    return version is None or version >= CDR_NZ_CHD_FROM_FILE_MIN_ROMS


def check_cdr_forcing_mode(
    cdr_mode: str, *, bgc_mode: BgcMode, roms_ref: str | None
) -> bool:
    """Validate an active CDR forcing mode against the BGC mode and the pinned
    ucla-roms release, and report whether it implies ``cdr_output.do_cdr_output``.

    ``cdr_output`` (the CDR diagnostics stream) needs MARBL, so an active mode
    implies it only with MARBL. Without MARBL, ucla-roms >= 0.9.1
    (:data:`CDR_FORCING_WITHOUT_MARBL_MIN_ROMS`) still runs the parameterized
    releases of ``cdr_frc`` ("simple"/"yaml"/"netcdf") under ``CDR_FORCING``,
    with ``cdr_output`` left off; earlier releases either don't compile
    ``cdr_frc`` without MARBL or silently ignore the release. ``"upscaled"``
    sets ``cdr_frc.forcing_depth_profiles``, which needs MARBL before ucla-roms
    0.11.0 (:data:`UPSCALED_CDR_WITHOUT_MARBL_MIN_ROMS`). From that release a
    ``bgc_mode: cdr_lite`` build runs it too, provided the runtime file names
    its tracers in ``cdr_trc_name`` (C-Star's upscaler writes the names when the
    child's output holds CDR-lite tracers). The file only arrives at run time,
    so that part cannot be checked here. A physics-only build (``"none"``) has
    no tracer to receive the fluxes, so ucla-roms would abort. A ``roms_ref``
    that is not a release tag (branch, ``None``, an unresolved commit hash)
    counts as the latest release, matching :func:`run_time_settings_for_ref`.
    Forge's run path resolves a commit hash to its release tag first
    (:func:`cstar.roms.namelist.release_ref_for_remote`).

    Both the resolver (authoring time) and the executor's ``configure_build``
    (the build-time net) call this so the rule and its messages stay in one
    place; each caller sets ``cppdefs["cdr_forcing"]`` itself.

    Raises ``ValueError`` for an unsupported combination without MARBL.
    """
    if cdr_mode == "none":
        return False
    if bgc_mode == "marbl":
        return True
    version = roms_version_from_ref(roms_ref)
    if cdr_mode == "upscaled":
        minimum = ".".join(str(part) for part in UPSCALED_CDR_WITHOUT_MARBL_MIN_ROMS)
        if bgc_mode != "cdr_lite":
            raise ValueError(
                f'CDR mode "{cdr_mode}" with bgc_mode "{bgc_mode}": upscaled CDR '
                "applies its depth profiles to MARBL's ALK/DIC or to CDR-LiTE "
                'tracers, and this build has neither; use bgc_mode "marbl", or '
                f'"cdr_lite" on ucla-roms >= {minimum}.'
            )
        if version is not None and version < UPSCALED_CDR_WITHOUT_MARBL_MIN_ROMS:
            raise ValueError(
                f'CDR mode "{cdr_mode}" with bgc_mode "cdr_lite" on ucla-roms '
                f"{roms_ref}: upscaled CDR without MARBL needs ucla-roms >= "
                f"{minimum}; earlier releases reject cdr_forcing_depth_profiles "
                'at init without MARBL. Use bgc_mode "marbl" or a newer release.'
            )
        return False

    if version is not None and version < CDR_FORCING_WITHOUT_MARBL_MIN_ROMS:
        minimum = ".".join(str(part) for part in CDR_FORCING_WITHOUT_MARBL_MIN_ROMS)
        raise ValueError(
            f'CDR mode "{cdr_mode}" but bgc_mode != "marbl" on ucla-roms '
            f"{roms_ref}: CDR forcing without MARBL needs ucla-roms >= {minimum}; "
            "earlier releases ignore the release or don't compile cdr_frc without MARBL."
        )
    return False


# ucla-roms release from which ``bgc_mode: cdr_lite`` runs: the ``CDR_LITE`` key
# exists from 0.9.0, and CDR forcing without MARBL (which the mode relies on) from
# 0.9.1. 0.10.0 writes forcing-ready ``_cdrgas`` files (start/end bracket records,
# time variables in days) and zero-fills a missing ``<CDR tracer>_flx`` surface
# flux, which the mode relies on: Forge's CDR-lite mode generates neither.
CDR_LITE_MODE_MIN_ROMS: tuple[int, int, int] = (0, 10, 0)


def check_cdr_lite_mode_roms(roms_ref: str | None) -> None:
    """Reject a ucla-roms pin older than :data:`CDR_LITE_MODE_MIN_ROMS` for
    ``bgc_mode: cdr_lite``. A ``roms_ref`` that is not a release tag (branch,
    commit hash, ``None``) counts as the latest release, like
    :func:`check_cdr_forcing_mode`.

    Both the resolver and the executor's ``configure_build`` (the net for
    stored blueprints) call this so the rule and its message stay in one place.

    Raises ``ValueError`` for a release tag below the minimum.
    """
    version = roms_version_from_ref(roms_ref)
    if version is not None and version < CDR_LITE_MODE_MIN_ROMS:
        minimum = ".".join(str(part) for part in CDR_LITE_MODE_MIN_ROMS)
        raise ValueError(
            f'bgc_mode "cdr_lite" on ucla-roms {roms_ref}: CDR-LiTE without MARBL '
            f"needs ucla-roms >= {minimum}."
        )


# ucla-roms release from which a PARALLEL_IO build writes its DIAGNOSTICS ``_dia``
# file (#411): earlier releases define its variables outside netCDF define mode,
# which CDF-5 refuses, and write the u/v terms in the wrong array shape. A non-PIO
# build writes netCDF-4, where every release works.
DIAGNOSTICS_PIO_MIN_ROMS: tuple[int, int, int] = (0, 13, 1)


def check_diagnostics_pio(cppdefs: Mapping[str, Any], roms_ref: str | None) -> None:
    """Reject ``cppdefs.diagnostics`` together with ``cppdefs.use_pio`` on a
    ucla-roms pin older than :data:`DIAGNOSTICS_PIO_MIN_ROMS`, which aborts at the
    first diagnostics output. A ``roms_ref`` that is not a release tag (branch,
    commit hash, ``None``) counts as the latest release, like
    :func:`check_cdr_lite_mode_roms`.

    The resolver, ``validate_run_time_sections`` and ``configure_build`` call this.

    Raises ``ValueError`` when both are on below the minimum.
    """
    if not (cppdefs.get("diagnostics") and cppdefs.get("use_pio")):
        return
    version = roms_version_from_ref(roms_ref)
    if version is not None and version < DIAGNOSTICS_PIO_MIN_ROMS:
        minimum = ".".join(str(part) for part in DIAGNOSTICS_PIO_MIN_ROMS)
        raise ValueError(
            f"cppdefs.diagnostics (DIAGNOSTICS) with use_pio on ucla-roms {roms_ref}: "
            "ucla-roms aborts at the first diagnostics output under ParallelIO "
            f"before {minimum}. Pin ucla-roms >= {minimum}, or turn off use_pio or "
            "cppdefs.diagnostics."
        )


# The source fields roms-tools derives MARBL tracers from that no other field can
# replace: ``Fe`` gives ``Lig``, and ``CHL`` gives every phytoplankton and
# zooplankton tracer (``BGCMarbl.derivation_rules``). Without them, and without the
# tracers themselves, roms-tools sets those tracers to zero.
_MARBL_SEED_FIELDS: tuple[str, ...] = ("CHL", "Fe")


def _bgc_source_vars(item: BgcSourceItem) -> frozenset[str] | None:
    """The BGC variables one ``bgc_sources`` item hands roms-tools: its
    ``use_vars``, else a ``constants`` source's names, else everything the
    roms-tools dataset reads (its ``var_names`` and ``opt_var_names``, so an
    optional variable a file lacks counts as supplied: the check can only pass
    more, never refuse a complete set). ``None`` for a source name Forge does not
    know, or a dataset whose variables cannot be read off its class (a roms-tools
    release that declares them differently), which is not checked.
    """
    if item.use_vars is not None:
        return frozenset(item.use_vars)
    name = item.source.name.upper()
    if name == "CONSTANTS":
        return frozenset(item.source.constants or {})
    if name == "ESPER":
        from roms_tools.setup.esper import ESPER_SUPPORTED_VARS

        return frozenset(ESPER_SUPPORTED_VARS)
    from roms_tools.datasets import lat_lon_datasets as rt_datasets

    class_name = {
        "UNIFIED": "UnifiedBGCDataset",
        "CESM_REGRIDDED": "CESMBGCDataset",
        "GLODAP": "GLODAPv2BGCDataset",
        "WOA_BGC": "WOABGCDataset",
    }.get(name)
    dataset = getattr(rt_datasets, class_name, None) if class_name else None
    if dataset is None:
        return None
    supplied: set[str] = set()
    for field in fields(dataset):
        if field.name in ("var_names", "opt_var_names") and callable(
            field.default_factory
        ):
            supplied |= set(field.default_factory())
    return frozenset(supplied) or None


def _marbl_seed_problem(label: str, bgc_sources: Sequence[BgcSourceItem]) -> str | None:
    """Why roms-tools would zero MARBL tracers for one IC or boundary source set:
    the ``Fe``- and ``CHL``-derived tracers (and ``Fe``) that no source supplies,
    directly or through the field they derive from. ``None`` when the set is
    complete, empty (:func:`check_marbl_bgc_inputs` owns that) or holds a source
    Forge does not know.
    """
    if not bgc_sources:
        return None
    supplied: set[str] = set()
    for item in bgc_sources:
        variables = _bgc_source_vars(item)
        if variables is None:
            return None
        supplied |= variables

    from roms_tools.setup.bgc_model import BGCMarbl

    rules = BGCMarbl.derivation_rules()
    tracers = BGCMarbl().tracer_vars()
    seeded = {t for t, source, _ in rules if source in _MARBL_SEED_FIELDS}
    seeded |= tracers.intersection(_MARBL_SEED_FIELDS)
    present = supplied | {t for t, source, _ in rules if source in supplied}
    zero = [t for t in BGCMarbl.TRACER_NAMES if t in seeded - present]
    if not zero:
        return None
    absent = [f for f in _MARBL_SEED_FIELDS if f not in supplied]
    names = ", ".join(item.source.name for item in bgc_sources)
    return (
        f"{label}.bgc_sources ({names}): no source provides {' or '.join(absent)}, "
        f"so roms-tools sets {', '.join(zero)} to zero"
    )


def _check_marbl_code(
    cppdefs: Mapping[str, Any], marbl_code: bool | None
) -> str | None:
    """``cppdefs.marbl`` on while the blueprint builds no MARBL library: ucla-roms
    then fails to compile. ``marbl_code`` is whether ``code.marbl`` is (or, in the
    resolver, will be) set; ``None`` when unknown, which is not checked.
    """
    if not cppdefs.get("marbl") or marbl_code is None or marbl_code:
        return None
    return (
        'cppdefs.marbl is on but bgc_mode is not "marbl", so code.marbl is not set '
        "and the MARBL library is not built (ucla-roms would fail to compile). Set "
        'bgc_mode "marbl" instead of overriding cppdefs.marbl, or drop the override'
    )


def _check_boundary_block(
    forcing: Forcing, open_sides: Sequence[str], is_child: bool
) -> str | None:
    """Open sides with no ``forcing.boundary`` on a domain that is not a child:
    ROMS stops at start-up without boundary files. A child takes its boundary
    from its parent's nesting file and needs none.
    """
    if is_child or not open_sides or forcing.boundary is not None:
        return None
    return (
        f"open_boundaries has open sides ({', '.join(open_sides)}) but the forcing has no "
        "boundary block, and ROMS stops at start-up without boundary files. Add "
        "forcing.boundary (e.g. from a ForcingSpec such as glorys-era5-physics), or "
        "close those sides in the domain's open_boundaries"
    )


def check_forcing_coverage(
    forcing: Forcing | None,
    *,
    cppdefs: Mapping[str, Any],
    marbl_code: bool | None,
    open_boundaries: Mapping[str, bool],
    is_child: bool,
) -> None:
    """Reject a build whose forcing or MARBL switch would fail late or start wrong.

    - ``cppdefs.marbl`` on without ``code.marbl`` (an override under a
      ``bgc_mode`` other than ``"marbl"``): ucla-roms fails to compile.
    - Open sides with no boundary block on a domain that is not a child: ROMS
      stops at start-up.
    - Under MARBL, an initial-conditions or (open, non-child) boundary source set
      in which no source provides ``CHL`` (or the phytoplankton and zooplankton
      tracers themselves) or none provides ``Fe``: roms-tools sets those tracers,
      and ``Lig``, to zero with one warning, and the run starts with no biomass.
      This is roms-tools' behaviour, so unlike :func:`check_marbl_bgc_inputs` it
      is not gated on the ucla-roms release. An empty source list is left to that
      check. Other zero-fills (``DIC``/``ALK`` from a WOA-only set) stay a
      roms-tools warning.

    ``forcing`` is ``None`` where the caller has none, which skips the forcing
    rules. The resolver, ``process_forge_blueprint`` and ``configure_build`` call
    this before :func:`check_marbl_bgc_inputs`.

    Raises ``ValueError`` listing every problem.
    """
    open_sides = [side for side, is_open in open_boundaries.items() if is_open]
    problems = [_check_marbl_code(cppdefs, marbl_code)]
    seed_problems: list[str | None] = []
    if forcing is not None:
        problems.append(_check_boundary_block(forcing, open_sides, is_child))
        if cppdefs.get("marbl"):
            if forcing.initial_conditions is not None:
                seed_problems.append(
                    _marbl_seed_problem(
                        "initial_conditions", forcing.initial_conditions.bgc_sources
                    )
                )
            if forcing.boundary is not None and not is_child and open_sides:
                seed_problems.append(
                    _marbl_seed_problem(
                        "forcing.boundary", forcing.boundary.bgc_sources
                    )
                )
    found = [p for p in problems if p]
    seeds = [p for p in seed_problems if p]
    if not found and not seeds:
        return
    found += seeds
    if seeds:
        found.append(
            "A BGC source set needs a source of CHL and Fe: keep a UNIFIED item "
            "(use_vars CHL, Fe, ...) beside ESPER/GLODAP/WOA_BGC as the bundled "
            "glorys-era5-esper and glorys-era5-glodap-woa ForcingSpecs do, or give "
            "a constants source CHL and Fe values"
        )
    raise ValueError("\n  - ".join(["The blueprint cannot run as configured:", *found]))


# ucla-roms release from which a MARBL (or BEC2) run stops at startup when a BGC
# tracer is missing from the open-boundary files or the initial file (#421); earlier
# releases zero-filled it with a warning. Temperature and salinity were always
# required, and passive and CDR tracers stay optional.
BGC_INPUTS_REQUIRED_MIN_ROMS: tuple[int, int, int] = UCLA_ROMS_0_14_0
_ADD_BGC_SOURCES = (
    "Add BGC sources (forcing.boundary.bgc_sources / "
    "initial_conditions.bgc_sources), e.g. a ForcingSpec with BGC such as "
    'glorys-era5-unified, or turn MARBL off (bgc_mode "none").'
)
"""The fix that :func:`check_marbl_bgc_inputs` and :func:`zero_bgc_inputs_warning` name."""


def check_marbl_bgc_inputs(
    forcing: Forcing,
    *,
    open_boundaries: Mapping[str, bool],
    is_child: bool,
    marbl: bool,
    roms_ref: str | None,
) -> None:
    """Reject a MARBL run whose boundary forcing or initial conditions carry no BGC
    sources, on ucla-roms >= :data:`BGC_INPUTS_REQUIRED_MIN_ROMS`, which stops at
    startup when a BGC tracer is missing from them.

    Gated like Rule C (``averages_end_on_marbl_step_applies_to``): a release tag at or
    above the minimum, or a branch or ``None`` (the latest release), is checked; a
    commit hash is not, as this rule refuses runs and a hash from before the minimum
    must not be refused for a rule its release does not have. A caller that can
    resolve the hash passes the release tag it resolves to. Nothing is checked
    without MARBL. The boundary is required only for a domain that is not a child
    (a child's boundary comes from its parent's nesting file), with an open side
    and boundary forcing at all; the initial conditions whenever the blueprint
    carries them (a child without its own takes its state from the parent).

    The resolver, ``process_forge_blueprint`` and ``configure_build`` call this.

    Raises ``ValueError`` naming every input missing BGC sources.
    """
    if not marbl or is_commit_hash(roms_ref):
        return
    version = roms_version_from_ref(roms_ref)
    if version is not None and version < BGC_INPUTS_REQUIRED_MIN_ROMS:
        return
    missing = _inputs_without_bgc(
        forcing, open_boundaries=open_boundaries, is_child=is_child
    )
    if missing:
        minimum = ".".join(str(part) for part in BGC_INPUTS_REQUIRED_MIN_ROMS)
        raise ValueError(
            f"{' and '.join(missing)} {'has' if len(missing) == 1 else 'have'} no BGC "
            f"sources, and ucla-roms >= {minimum} stops a MARBL run when a BGC "
            "tracer is missing from the boundary or initial files. " + _ADD_BGC_SOURCES
        )


def _inputs_without_bgc(
    forcing: Forcing, *, open_boundaries: Mapping[str, bool], is_child: bool
) -> list[str]:
    """The inputs a MARBL run reads BGC tracers from that carry no BGC sources.

    The boundary counts only for a domain that is not a child, with an open side and
    boundary forcing at all; the initial conditions whenever the blueprint carries
    them (see :func:`check_marbl_bgc_inputs`).
    """
    missing = []
    if (
        not is_child
        and any(open_boundaries.values())
        and forcing.boundary is not None
        and not forcing.boundary.bgc_sources
    ):
        missing.append("forcing.boundary")
    if (
        forcing.initial_conditions is not None
        and not forcing.initial_conditions.bgc_sources
    ):
        missing.append("initial_conditions")
    return missing


def zero_bgc_inputs_warning(
    forcing: Forcing,
    *,
    open_boundaries: Mapping[str, bool],
    is_child: bool,
    marbl: bool,
    roms_ref: str | None,
) -> str | None:
    """The warning for a MARBL run without BGC sources on a ucla-roms release below
    :data:`BGC_INPUTS_REQUIRED_MIN_ROMS`, or ``None``.

    The other half of :func:`check_marbl_bgc_inputs`: those releases start the run
    anyway, with the missing BGC tracers at zero in the initial state and zero at the
    open boundaries, and say so only in a line per tracer of the ROMS log. Only a
    release tag below the minimum is warned about; a branch or ``None`` is refused by
    the check instead, and a commit hash, whose release is unknown here, is left alone.
    """
    if not marbl or is_commit_hash(roms_ref):
        return None
    version = roms_version_from_ref(roms_ref)
    if version is None or version >= BGC_INPUTS_REQUIRED_MIN_ROMS:
        return None
    missing = _inputs_without_bgc(
        forcing, open_boundaries=open_boundaries, is_child=is_child
    )
    if not missing:
        return None
    effects = {
        "forcing.boundary": "the open boundaries feed them zero",
        "initial_conditions": "they start from zero",
    }
    minimum = ".".join(str(part) for part in BGC_INPUTS_REQUIRED_MIN_ROMS)
    return (
        f"{' and '.join(missing)} {'has' if len(missing) == 1 else 'have'} no BGC "
        f"sources, so this MARBL run has no data for its BGC tracers: on ucla-roms "
        f"{roms_ref} (before {minimum}) "
        + " and ".join(effects[item] for item in missing)
        + ", and ROMS reports it only in its log. "
        + _ADD_BGC_SOURCES
    )


def check_upscaled_cdr_lite_tracer_counts(param: Mapping[str, Any]) -> None:
    """Reject an upscaled ``bgc_mode: cdr_lite`` build that declares no CDR-lite
    tracers.

    The other CDR modes read ``param.nt_cdr_oae``/``nt_cdr_dor`` off the
    generated CDR forcing; the "upscaled" mode generates none, so the user states
    them to match the child whose upscaled output feeds the run (ucla-roms
    applies each column to the tracer its ``cdr_trc_name`` names, skips names
    the run lacks and aborts when none exist). Stated counts reach the build
    through the stored settings, which ``configure_build``'s overlay leaves alone.

    Both the resolver and the executor's ``configure_build`` (the net for stored
    blueprints) call this so the rule and its message stay in one place.

    Raises ``ValueError`` when both counts are 0 or unset.
    """
    if any(int(param.get(key) or 0) for key in _CDR_TRACER_WEIGHTS):
        return
    raise ValueError(
        'bgc_mode "cdr_lite" with cdr.mode "upscaled" needs the CDR-LiTE tracer '
        "counts, which no generated CDR forcing supplies in this mode: pass "
        'run_time_overrides={"param": {"nt_cdr_oae": ..., "nt_cdr_dor": ...}} '
        "matching the child's CDR-LiTE tracers (one nt_cdr_oae per "
        "CDR_OAE_ALK<n>/CDR_OAE_DIC<n> pair, one nt_cdr_dor per CDR_DOR_DIC<n>)."
    )


_DATETIME_ADAPTER: TypeAdapter[datetime] = TypeAdapter(datetime)


def _cdr_time(value: Any, label: str, problems: list[str]) -> datetime | None:
    """``value`` parsed as roms-tools parses a CDR time (pydantic), as a naive UTC
    datetime so it compares with the run window's naive dates.

    ``None`` for an unset value; an unparseable one is added to ``problems``.
    """
    if value is None:
        return None
    try:
        parsed = _DATETIME_ADAPTER.validate_python(value)
    except ValidationError:
        problems.append(f"{label} {value!r} is not a date and time")
        return None
    if parsed.tzinfo is not None:
        parsed = parsed.astimezone(UTC).replace(tzinfo=None)
    return parsed


def _cdr_releases(cdr_forcing: Mapping[str, Any] | None) -> list[Mapping[str, Any]]:
    """The release dicts of a roms-tools ``CDRForcing`` kwargs dict."""
    releases = (cdr_forcing or {}).get("releases")
    return list(releases) if isinstance(releases, (list, tuple)) else []


def _release_time_interpolation(release: Mapping[str, Any]) -> bool | None:
    """A release's ``time_interpolation`` as roms-tools reads it (absent is its
    default ``False``); ``None`` for a value that is not a boolean.
    """
    try:
        return _BOOL_ADAPTER.validate_python(release.get("time_interpolation", False))
    except ValidationError:
        return None


def cdr_releases_time_interpolation(
    cdr_forcing: Mapping[str, Any] | None,
) -> bool | None:
    """The ``time_interpolation`` every release of a roms-tools ``CDRForcing``
    kwargs dict shares, a release without the key counting as roms-tools'
    default ``False``.

    ``None`` when there are no releases, they disagree, or one is not a boolean,
    all of which :func:`check_cdr_releases` refuses.
    """
    values = {_release_time_interpolation(r) for r in _cdr_releases(cdr_forcing)}
    return values.pop() if len(values) == 1 else None


def check_cdr_releases(
    cdr_forcing: Mapping[str, Any] | None,
    *,
    start_date: datetime,
    end_date: datetime,
    time_interpolation: bool | None = None,
) -> None:
    """Reject a CDR forcing whose window, release times or interpolation do not fit
    the run.

    ``cdr_forcing`` is the roms-tools ``CDRForcing`` kwargs dict of the "simple" and
    "yaml" CDR modes (``CdrSpec.cdr_forcing``); ``None``, as in the other modes,
    checks nothing. Refused:

    * a CDR window (``start_time``/``end_time``) that starts after the run starts
      or ends before it ends: ucla-roms stops at start-up, or mid-run, when the CDR
      file has no record at or past the model time. An unset bound is not checked:
      nothing fills one in, and roms-tools refuses a forcing without it.
    * a release whose ``times`` all fall outside the run: the first at or after the
      run end, or the last before the run start (a window that moved after the
      release was written, or a mistyped date). A release without times spans the
      whole CDR window.
    * releases that disagree on ``time_interpolation``, which roms-tools refuses.
    * when ``time_interpolation`` (the namelist's ``cdr_frc.time_interpolation``)
      is given, releases whose common value differs from it. ucla-roms reads only
      the namelist flag, so ROMS would run interpolated releases as a step
      function held one record late, or step releases as ramps, unlike the file
      roms-tools wrote and accounted.

    The resolver, ``process_forge_blueprint`` and ``configure_build`` call this.

    Raises ``ValueError`` naming every problem and every offending release.
    """
    if cdr_forcing is None:
        return
    problems: list[str] = []
    run_start = _cdr_time(start_date, "the run start", problems)
    run_end = _cdr_time(end_date, "the run end", problems)
    cdr_start = _cdr_time(
        cdr_forcing.get("start_time"), "cdr_forcing.start_time", problems
    )
    cdr_end = _cdr_time(cdr_forcing.get("end_time"), "cdr_forcing.end_time", problems)
    if cdr_start is not None and run_start is not None and cdr_start > run_start:
        problems.append(
            f"the CDR window starts at {cdr_start} (cdr_forcing.start_time), after "
            f"the run starts at {run_start}; ROMS stops at start-up"
        )
    if cdr_end is not None and run_end is not None and cdr_end < run_end:
        problems.append(
            f"the CDR window ends at {cdr_end} (cdr_forcing.end_time), before the "
            f"run ends at {run_end}; ROMS stops when the run passes it"
        )

    releases = _cdr_releases(cdr_forcing)
    interpolated: list[tuple[str, bool]] = []
    for index, release in enumerate(releases):
        name = str(release.get("name", f"#{index}"))
        interp = _release_time_interpolation(release)
        if interp is None:
            problems.append(
                f"release {name!r}: time_interpolation "
                f"{release.get('time_interpolation')!r} is not true or false"
            )
        else:
            interpolated.append((name, interp))
        raw_times = release.get("times") or []
        if not isinstance(raw_times, (list, tuple)):
            problems.append(f"release {name!r}: times {raw_times!r} is not a list")
            continue
        times = [
            t
            for value in raw_times
            if (t := _cdr_time(value, f"release {name!r}: time", problems)) is not None
        ]
        if not times or run_start is None or run_end is None:
            continue
        first, last = min(times), max(times)
        if first >= run_end:
            problems.append(
                f"release {name!r}: its times ({first} to {last}) start at or after "
                f"the run ends at {run_end}"
            )
        elif last < run_start:
            problems.append(
                f"release {name!r}: its times ({first} to {last}) end before the "
                f"run starts at {run_start}"
            )

    values = {interp for _, interp in interpolated}
    if len(values) > 1:
        on = sorted(name for name, interp in interpolated if interp)
        problems.append(
            "the releases disagree on time_interpolation (true for "
            f"{', '.join(on)}, false for the rest); roms-tools needs one value for "
            "all of them"
        )
    elif (
        len(values) == 1
        and time_interpolation is not None
        and (common := values.pop())
        != _BOOL_ADAPTER.validate_python(time_interpolation)
    ):
        problems.append(
            f"cdr_frc.time_interpolation is {str(time_interpolation).lower()} but "
            f"the releases set time_interpolation: {str(common).lower()}; ROMS reads "
            f"only cdr_frc.time_interpolation, so it would run the releases "
            f"{'as steps' if common else 'interpolated'}, unlike the CDR file "
            f"roms-tools wrote. Set cdr_frc.time_interpolation to "
            f"{str(common).lower()}, or change the releases"
        )

    if problems:
        raise ValueError(
            f"The CDR forcing does not fit the run ({start_date} to {end_date}):\n  - "
            + "\n  - ".join(problems)
        )


# ucla-roms release from which a river forcing file may leave out the CDR tracer
# block (ucla-roms PR #369): river_frc reads the file's ``ntracers`` length at
# init and accepts every model tracer (``nt``) or every tracer but the CDR block
# (whose river concentration is then 0), aborting on any other length. Earlier
# releases read the first ``nt`` slots: a longer file runs with its extra
# tracers ignored and a shorter one fails in the netCDF read.
RIVER_TRACERS_WITHOUT_CDR_MIN_ROMS: tuple[int, int, int] = (0, 9, 0)


def river_tracer_floor(param: Mapping[str, Any]) -> int:
    """Fewest tracers a river forcing file can carry on any ucla-roms release:
    every model tracer but the CDR block (T + S + ``ntrc_bio`` + ``nt_passive``).

    Unlike the full count it does not depend on ``nt_cdr_oae``/``nt_cdr_dor``,
    which only become known when the CDR forcing is generated, so it can be
    checked before then.
    """
    return n_tracers_from_param(
        {k: v for k, v in param.items() if k not in _CDR_TRACER_WEIGHTS}
    )


def check_river_tracer_counts(
    river_ntracers: Mapping[str, int],
    *,
    n_tracers: int,
    param: Mapping[str, Any],
    roms_ref: str | None,
) -> None:
    """Check the ``ntracers`` length of each river forcing file against what
    the pinned ucla-roms reads.

    From :data:`RIVER_TRACERS_WITHOUT_CDR_MIN_ROMS` every file must have the
    same length, either ``n_tracers`` or ``n_tracers`` minus the CDR block
    (``2*nt_cdr_oae + nt_cdr_dor``). Older releases read the first
    ``n_tracers`` slots, so a shorter file is rejected and a longer one only
    warns. A ``roms_ref`` that is not a release tag counts as the latest
    release, like :func:`check_cdr_lite_mode_roms`.

    ``river_ntracers`` maps each file to its length; ``param`` supplies the CDR
    counts, read after the CDR forcing is generated. The executor's
    ``configure_build`` calls this once the final tracer count is known.

    Raises ``ValueError`` naming the file and the accepted lengths.
    """
    if not river_ntracers:
        return
    n_cdr = sum(w * int(param.get(k) or 0) for k, w in _CDR_TRACER_WEIGHTS.items())
    n_without_cdr = n_tracers - n_cdr
    breakdown = (
        f"T + S + ntrc_bio {int(param.get('ntrc_bio') or 0)} + nt_passive "
        f"{int(param.get('nt_passive') or 0)} + 2*nt_cdr_oae "
        f"{int(param.get('nt_cdr_oae') or 0)} + nt_cdr_dor "
        f"{int(param.get('nt_cdr_dor') or 0)}"
    )
    version = roms_version_from_ref(roms_ref)
    release = roms_ref if roms_ref else "(latest)"
    if version is not None and version < RIVER_TRACERS_WITHOUT_CDR_MIN_ROMS:
        for path, n in river_ntracers.items():
            if n < n_tracers:
                raise ValueError(
                    f"river forcing {path} has {n} tracers, but ucla-roms "
                    f"{release} reads {n_tracers} from it (every model tracer: "
                    f"{breakdown})."
                )
            if n > n_tracers:
                warnings.warn(
                    f"river forcing {path} has {n} tracers, more than the build's "
                    f"{n_tracers} ({breakdown}); ucla-roms {release} reads the first "
                    f"{n_tracers} and ignores the rest.",
                    UserWarning,
                    stacklevel=2,
                )
        return

    allowed = (
        f"{n_tracers} (every model tracer: {breakdown})"
        if n_cdr == 0
        else f"{n_tracers} (every model tracer: {breakdown}) or {n_without_cdr} "
        "(every tracer but the CDR block, whose river concentration is then 0)"
    )
    problems = [
        f"river forcing {path} has {n} tracers, but ucla-roms {release} accepts "
        f"only {allowed}."
        for path, n in river_ntracers.items()
        if n not in (n_tracers, n_without_cdr)
    ]
    if not problems and len(set(river_ntracers.values())) > 1:
        lengths = ", ".join(f"{path}: {n}" for path, n in river_ntracers.items())
        problems.append(
            f"ucla-roms {release} needs the same tracer count in every river "
            f"forcing file; got {lengths}."
        )
    if problems:
        raise ValueError("\n".join(problems))


def ensure_cdr_output_marbl_diagnostics(diags: list[str] | None) -> list[str]:
    """Return ``diags`` with every ``CDR_OUTPUT_REQUIRED_MARBL_DIAGNOSTICS`` name
    appended (order-preserving, no duplicates). ``None`` is treated as empty.
    """
    result = list(diags or [])
    existing = set(result)
    for name in CDR_OUTPUT_REQUIRED_MARBL_DIAGNOSTICS:
        if name not in existing:
            result.append(name)
            existing.add(name)
    return result


class CdrOutputCfg(_SettingsSection):
    # ``do_cdr`` is the pre-v5 spelling, accepted so unmigrated dicts validate.
    do_cdr_output: bool = Field(
        validation_alias=AliasChoices("do_cdr_output", "do_cdr")
    )
    do_avg: bool = Field(serialization_alias="wrt_cdr_avg")
    monthly_averages: bool = Field(serialization_alias="cdr_monthly_averages")
    output_period: float = Field(serialization_alias="output_period_cdr")
    nrpf: int = Field(serialization_alias="nrpf_cdr")


class _CdrLiteOutputCfgCommon(_SettingsSection):
    wrt_tracers: bool = True
    wrt_vertical_integrals: bool = True
    wrt_thickness_weighted: bool = True
    wrt_sources: bool = True
    wrt_alk: bool = True
    wrt_dic: bool = True


class CdrLiteOutputCfg(_CdrLiteOutputCfgCommon):
    """``cdr_lite_output`` settings for ucla-roms 0.7.0-0.8.x -- the dedicated
    ``&CDR_TRACER_OUTPUT_SETTINGS`` group (PR #351), a separate output stream
    for the CDR-lite tracers (``CDR_OAE_ALK``/``CDR_OAE_DIC``/``CDR_DOR_DIC``).
    Forge's vocabulary uses the ucla-roms 0.9.0 names (CDR_TRACER was renamed
    CDR_LITE there); the ``serialization_alias`` on each renamed field supplies
    the 0.7/0.8 namelist key, as :class:`ParticlesCfgV0_5_0` does for 0.5.0.
    The tracers themselves exist whenever ``nt_cdr_oae``/``nt_cdr_dor`` are
    non-zero, with or without MARBL, so this stream needs ``CDR_FORCING`` but
    not MARBL. ucla-roms 0.7.0 and 0.8.0 nevertheless compile the module only
    under ``MARBL && CDR_FORCING`` (a guard bug reported upstream); C-Star
    encodes the intended rule, so on those releases a no-MARBL run that enables
    this stream aborts at ROMS init instead of at authoring time.

    Every field carries a Pydantic default (the ucla-roms reference default):
    unlike :class:`CdrOutputCfg`, this section is not forced on by an active
    CDR forcing mode (see the resolver's CDR tracer/gas-exchange output
    consistency check) -- a settings dict predating this section, or one that
    simply never enables it, must still validate.
    """

    do_cdr_lite_output: bool = Field(
        default=False, serialization_alias="do_cdr_tracer_output"
    )
    do_avg: bool = Field(default=True, serialization_alias="wrt_cdr_trc_avg")
    monthly_averages: bool = Field(
        default=False, serialization_alias="cdr_trc_monthly_averages"
    )
    output_period: float = Field(
        default=3600.0, serialization_alias="output_period_cdr_trc"
    )
    nrpf: int = Field(default=4, serialization_alias="nrpf_cdr_trc")

    @classmethod
    def _other_tier_keys(cls) -> Iterable[str]:
        # CdrLiteOutputCfgV0_9_0's wrt_gas_exchange: dropped on 0.7/0.8.
        return ("wrt_gas_exchange",)


class CdrLiteOutputCfgV0_9_0(_CdrLiteOutputCfgCommon):
    """``cdr_lite_output`` settings for ucla-roms >= 0.9.0 -- the
    ``&CDR_LITE_OUTPUT_SETTINGS`` group (PR #372), the renamed CDR output
    stream. Compiled and read unconditionally (no ``MARBL``/``CDR_FORCING``
    guard), so enabling it forces no cppdef; ucla-roms aborts at init if it is
    enabled with ``nt_cdr_oae + nt_cdr_dor == 0``. ``wrt_gas_exchange`` (the
    air-sea CO2 flux into each CDR-lite DIC tracer) needs the ``CDR_LITE``
    cppdef (see :class:`CdrLiteCfg`). Defaults as in
    :class:`CdrLiteOutputCfg`.
    """

    do_cdr_lite_output: bool = False
    do_avg: bool = Field(default=True, serialization_alias="wrt_cdr_lite_avg")
    monthly_averages: bool = Field(
        default=False, serialization_alias="cdr_lite_monthly_averages"
    )
    output_period: float = Field(
        default=3600.0, serialization_alias="output_period_cdr_lite"
    )
    nrpf: int = Field(default=4, serialization_alias="nrpf_cdr_lite")
    wrt_gas_exchange: bool = False


_BOOL_ADAPTER: TypeAdapter[bool] = TypeAdapter(bool)


def _flag_differs(value: Any, *, default: bool) -> bool:
    """Whether a boolean switch's value asks for something other than ``default``.

    The one parse rule for Forge's boolean version gates and guards: ``None``
    means unset, a value pydantic reads as a bool is that bool, and anything else
    unparseable is not ``default``, so it counts as a request.
    """
    if value is None:
        return False
    try:
        return _BOOL_ADAPTER.validate_python(value) != default
    except ValidationError:
        return True


def _carbonate_sensitivity_hold_requested(value: Any) -> bool:
    """Whether a ``cdr_lite.cdr_carbonate_sensitivity_time_interpolation`` value
    asks to hold each ddic_dco2/ddic_dalk record instead of interpolating
    (interpolation, the default, is what earlier releases always do).

    Read by the version gate (:class:`CdrLiteCfg`) and the CDR-lite consistency
    check (:func:`check_cdr_lite_sections`), with :func:`_flag_differs`' rule.
    """
    return _flag_differs(value, default=True)


class _CdrLiteCfgCommon(_SettingsSection):
    """``cdr_lite`` settings -- ucla-roms >= 0.9.0's optional
    ``&CDR_LITE_SETTINGS`` group, read only under the ``CDR_LITE`` cppkey.
    Turning ``cdr_online_carbonate_sensitivity`` on makes the resolver compile
    ``CDR_LITE`` (``cppdefs.cdr_lite``, resolver-owned) and ROMS compute the
    carbonate sensitivities of the CDR-lite air-sea CO2 flux online from
    MARBL's ALT_CO2 state, so it needs MARBL. Off, ROMS reads
    ``ddic_dco2``/``ddic_dalk`` from forcing files; Forge compiles ``CDR_LITE``
    that way only for ``bgc_mode: cdr_lite`` (no MARBL), and not at all
    otherwise.

    The bundled ModelSpecs before 0.12 do not declare this section, so
    ``&CDR_LITE_SETTINGS`` is written at the defaults -- what
    ``bgc_mode: cdr_lite`` runs with.
    """

    cdr_online_carbonate_sensitivity: bool = Field(default=False)


class CdrLiteCfg(_CdrLiteCfgCommon):
    """``cdr_lite`` settings for 0.9.0 <= ucla-roms < 0.12.0, which always
    interpolates the carbonate sensitivities in time.
    """

    @classmethod
    def _other_tier_keys(cls) -> Iterable[str]:
        # CdrLiteCfgV0_12_0's switch: _reject_carbonate_sensitivity_hold is its gate.
        return ("cdr_carbonate_sensitivity_time_interpolation",)

    @model_validator(mode="before")
    @classmethod
    def _reject_carbonate_sensitivity_hold(cls, data: Any) -> Any:
        """Fail loudly on a requested hold rather than letting ``extra="ignore"``
        drop it: the run would interpolate the sensitivities anyway. A value
        asking for interpolation passes (a shared spec may carry it) and is
        dropped.
        """
        if isinstance(data, dict) and _carbonate_sensitivity_hold_requested(
            data.get("cdr_carbonate_sensitivity_time_interpolation")
        ):
            version = ".".join(str(part) for part in UCLA_ROMS_0_12_0)
            raise ValueError(
                "cdr_lite.cdr_carbonate_sensitivity_time_interpolation=False "
                f"requires ucla-roms >= {version}; the pinned ucla-roms release "
                "always interpolates ddic_dco2/ddic_dalk in time."
            )
        return data


class CdrLiteCfgV0_12_0(_CdrLiteCfgCommon):
    """``cdr_lite`` settings for ucla-roms >= 0.12.0: adds
    ``cdr_carbonate_sensitivity_time_interpolation`` (PR #396). Off, ROMS holds
    each ddic_dco2/ddic_dalk record read from the forcing files until the next
    one starts; it has no effect with the online sensitivities, and the group is
    read only under ``CDR_LITE``, so :func:`check_cdr_lite_sections` rejects a
    hold outside ``bgc_mode: cdr_lite`` with file-based sensitivities.

    Deliberate default (like :class:`MarblBgcCfgV0_11_0`): blueprints and
    ModelSpecs written before the key existed bypass the resolver and hit
    ``model_validate`` directly; the value is the ucla-roms reference one.
    """

    cdr_carbonate_sensitivity_time_interpolation: bool = Field(default=True)


class CdrGasExchOutputCfg(_SettingsSection):
    """``cdr_gas_exch_output`` settings -- ucla-roms >= 0.7.0's dedicated
    ``&CDR_GAS_EXCH_OUTPUT_SETTINGS`` group (PR #351), a separate output
    stream for the gas-exchange sensitivities (``ddic_dco2``/``ddic_dalk``),
    active only under MARBL && CDR_FORCING: it reads MARBL's alternative-CO2
    tracers and carbonate-sensitivity code, so MARBL is a genuine requirement
    here. Defaults mirror :class:`CdrLiteOutputCfg`.
    """

    do_cdr_gas_exch_output: bool = False
    do_avg: bool = Field(default=True, serialization_alias="wrt_cdr_gas_avg")
    monthly_averages: bool = Field(
        default=False, serialization_alias="cdr_gas_monthly_averages"
    )
    output_period: float = Field(
        default=3600.0, serialization_alias="output_period_cdr_gas"
    )
    nrpf: int = Field(default=4, serialization_alias="nrpf_cdr_gas")


# The switch of each version-gated section: the key whose value says whether the
# user asks for the section's feature (forge vocabulary:
# ``cdr_lite_output.do_cdr_lite_output`` serializes to ``do_cdr_tracer_output`` on
# ucla-roms 0.7/0.8, see :class:`CdrLiteOutputCfg`). Whether a value counts as a
# request is :data:`_SWITCH_REQUESTED`'s call. Read by :data:`CDR_OUTPUT_SECTIONS`
# and :func:`check_cdr_lite_sections` (what the switch requires) and
# :func:`prune_version_gated_sections` (a section whose switch asks for the
# feature cannot be silently dropped).
_GATED_SECTION_SWITCHES: dict[str, str] = {
    "cdr_lite_output": "do_cdr_lite_output",
    "cdr_gas_exch_output": "do_cdr_gas_exch_output",
    "cdr_lite": "cdr_online_carbonate_sensitivity",
    "implicit_fs": "fs_mode",
}


def _fs_mode_requested(value: Any) -> bool:
    """``implicit_fs.fs_mode`` asks for a feature unless unset or ``split`` (the
    scheme every release has): any other value, a mis-cased ``Split`` or a
    non-string included, counts as requested, like an unparseable flag.
    """
    return value is not None and value != FS_MODE_SPLIT


# Whether a gated section's switch value is a request, for the sections whose
# switch is not a plain flag; every other section's is its truthiness (``bool``).
# Read only by :func:`prune_version_gated_sections`.
_SWITCH_REQUESTED: dict[str, Callable[[Any], bool]] = {
    "implicit_fs": _fs_mode_requested,
}


def _keys_off_default(
    cfg_cls: type[_SettingsSection], section: Mapping[str, Any]
) -> list[str]:
    """The keys of ``section`` whose value is not the default of ``cfg_cls``'s
    field, in field order: a value an older release cannot honor. ``None`` is
    unset, and an unparseable flag is not the default. A key that is no field of
    ``cfg_cls`` is no request: :func:`prune_version_gated_sections` reports it as
    unknown.
    """
    off_default = []
    for key, info in cfg_cls.model_fields.items():
        value = section.get(key)
        if value is None:
            continue
        if info.annotation is bool:
            if _flag_differs(value, default=info.default):
                off_default.append(key)
        elif value != info.default:
            off_default.append(key)
    return off_default


# The version-gated sections with no single switch: a key off its default is a
# request, and the section's every key is a switch. The Cfg class of the first
# tier that models it. Read only by :func:`prune_version_gated_sections`.
_WHOLE_GATED_SECTIONS: dict[str, type[_SettingsSection]] = {
    "tracer_advection": TracerAdvectionCfg,
}


def _tier_types_section(
    settings_cls: type[_RunTimeSettingsCommon],
    section: str,
    cfg_cls: type[_SettingsSection],
) -> bool:
    """True if the run-time settings tier ``settings_cls`` types ``section`` as
    exactly ``cfg_cls`` -- the one rule deciding which row of a per-tier section
    table (:data:`CDR_OUTPUT_SECTIONS`) applies to the pinned ucla-roms release.
    """
    info = settings_cls.model_fields.get(section)
    return info is not None and info.annotation is cfg_cls


# (section key, the Cfg class the section must have, its do-flag, whether the
# stream needs MARBL) for the ucla-roms >= 0.7.0 CDR output streams that
# :func:`check_cdr_output_sections` enforces. The CDR-lite tracer stream's Cfg
# class is the 0.7/0.8 one: from 0.9.0 it compiles unconditionally, so it needs
# no cppdef (:class:`CdrLiteOutputCfgV0_9_0`). Both streams compile under
# CDR_FORCING on the tiers listed; only the gas-exchange stream reads MARBL state
# (see the Cfg docstrings above).
CDR_OUTPUT_SECTIONS: tuple[tuple[str, type[_SettingsSection], str, bool], ...] = (
    (
        "cdr_lite_output",
        CdrLiteOutputCfg,
        _GATED_SECTION_SWITCHES["cdr_lite_output"],
        False,
    ),
    (
        "cdr_gas_exch_output",
        CdrGasExchOutputCfg,
        _GATED_SECTION_SWITCHES["cdr_gas_exch_output"],
        True,
    ),
)


def check_cdr_output_sections(
    run_time_settings: dict[str, Any],
    *,
    bgc_mode_is_marbl: bool,
    settings_cls: type[_RunTimeSettingsCommon],
) -> bool:
    """Validate ``cdr_lite_output``/``cdr_gas_exch_output`` (ucla-roms >= 0.7.0's
    dedicated CDR output streams, PR #351) and report whether
    ``cppdefs.cdr_forcing`` must be forced on.

    Unlike ``cdr_output`` (see ``CdrOutputCfg``), these two sections are never
    forced on by an active CDR forcing mode -- they're opt-in extras a user
    enables explicitly, so only the flag actually present in
    ``run_time_settings`` is read here. On the tiers where a stream is compiled
    under ``CDR_FORCING``, its flag being True needs that cppdef; the
    gas-exchange stream additionally needs MARBL, the tracer stream does not
    (``CDR_OUTPUT_SECTIONS`` records which). Only the rows whose Cfg class is the
    one ``settings_cls`` types the section as apply, so the CDR-lite tracer stream
    forces nothing on ucla-roms >= 0.9.0.

    Both the resolver (authoring time) and the executor's ``configure_build``
    (the build-time net for stored blueprints and wizard accordion edits that
    reach the build without re-resolving) call this so the rule and its
    message stay in one place; each caller is responsible for actually
    setting ``cppdefs["cdr_forcing"] = True`` when this returns ``True``, since
    ``cppdefs`` lives in a different dict in each caller.

    Raises ``ValueError`` if a MARBL-requiring flag is set while
    ``bgc_mode_is_marbl`` is False.
    """
    force_cdr_forcing = False
    for section_name, cfg_cls, do_flag, requires_marbl in CDR_OUTPUT_SECTIONS:
        if not _tier_types_section(settings_cls, section_name, cfg_cls):
            continue
        section = run_time_settings.get(section_name)
        if not section or not section.get(do_flag):
            continue
        if requires_marbl and not bgc_mode_is_marbl:
            raise ValueError(
                f'{do_flag}=True but bgc_mode != "marbl": ucla-roms compiles the '
                "CDR gas-exchange output module only under MARBL && CDR_FORCING "
                "(it reads MARBL's alternative-CO2 tracers)."
            )
        force_cdr_forcing = True
    return force_cdr_forcing


# The output switches whose ucla-roms module is compiled only under MARBL, as
# ``(section, flag, reason)``. Public so the wizard derives which sections it
# hides without MARBL from the same table; the gas-exchange stream's own MARBL
# rule is :data:`CDR_OUTPUT_SECTIONS`'s.
MARBL_ONLY_OUTPUT_FLAGS: tuple[tuple[str, str, str], ...] = (
    ("cdr_output", "do_cdr_output", "cdr_output.F90 only under MARBL && CDR_FORCING"),
    (
        "upscale_output",
        "do_upscale",
        "upscale_output.F90 only under MARBL && MARBL_DIAGS",
    ),
)


def check_marbl_only_outputs(
    run_time_settings: Mapping[str, Any],
    *,
    bgc_mode_is_marbl: bool,
    cdr_lite_tracers: bool = False,
    roms_ref: str | None = None,
) -> None:
    """Reject the output streams ucla-roms compiles only under MARBL
    (:data:`MARBL_ONLY_OUTPUT_FLAGS`) when MARBL is off, naming every one that
    is set. ROMS would otherwise ignore them silently or abort at startup.

    From ucla-roms 0.17.0 the upscaling output needs MARBL *or* CDR_LITE tracers
    (``read_nml_upscale``) and no longer depends on MARBL_DIAGS, so
    ``upscale_output.do_upscale`` passes there with ``cdr_lite_tracers`` (the build
    has CDR_LITE tracers, which ``read_nml_upscale`` checks alongside MARBL) and is
    refused, with that tier's reason, otherwise. A ``roms_ref`` that is not a
    release tag (branch, commit hash, ``None``) counts as the latest release,
    like :func:`check_cdr_lite_mode_roms`.

    Called by the resolver (authoring time), :func:`validate_run_time_sections`
    (stored and loaded blueprints) and the executor's ``configure_build`` (the
    build-time net for wizard accordion edits that bypass the resolver), so the
    rule and its message stay in one place.

    Raises ``ValueError`` if a flag is set while ``bgc_mode_is_marbl`` is False.
    """
    if bgc_mode_is_marbl:
        return
    version = roms_version_from_ref(roms_ref)
    cdr_lite_tier = version is None or version >= UCLA_ROMS_0_17_0
    on = []
    for section, flag, reason in MARBL_ONLY_OUTPUT_FLAGS:
        if not (run_time_settings.get(section) or {}).get(flag):
            continue
        if section == "upscale_output" and cdr_lite_tier:
            if cdr_lite_tracers:
                continue
            reason = (
                "upscale_output.F90 in every build, but read_nml_upscale stops "
                "without MARBL or CDR_LITE tracers, and bgc_mode none has neither "
                "(ucla-roms >= 0.17.0)"
            )
        elif section == "upscale_output" and cdr_lite_tracers:
            reason = f"{reason} (ucla-roms >= 0.17.0 also writes it with CDR_LITE)"
        on.append((f"{section}.{flag}=True", reason))
    if on:
        flags = ", ".join(flag for flag, _ in on)
        reasons = " and ".join(reason for _, reason in on)
        raise ValueError(
            f'{flags} but bgc_mode != "marbl": ucla-roms compiles {reasons}.'
        )


def online_carbonate_sensitivity_requested(
    run_time_settings: Mapping[str, Any],
) -> bool:
    """Whether ``cdr_lite.cdr_online_carbonate_sensitivity`` is set in
    ``run_time_settings``: ROMS then computes the carbonate sensitivities online
    from MARBL's ALT_CO2 state instead of reading them from forcing files.
    """
    section = run_time_settings.get("cdr_lite") or {}
    return bool(section.get(_GATED_SECTION_SWITCHES["cdr_lite"]))


def check_cdr_lite_sections(
    run_time_settings: dict[str, Any],
    *,
    bgc_mode: BgcMode,
    settings_cls: type[_RunTimeSettingsCommon],
) -> bool:
    """Validate the ucla-roms >= 0.9.0 CDR-lite sections (``cdr_lite``,
    ``cdr_lite_output``) and report whether ``cppdefs.cdr_lite`` (the
    ``CDR_LITE`` cppkey) must be on: ``bgc_mode == "cdr_lite"`` (CDR-lite
    tracers without MARBL, carbonate sensitivities read from forcing files) or
    ``cdr_lite.cdr_online_carbonate_sensitivity`` set (MARBL computes them from
    its ALT_CO2 state). Only the sections present in ``run_time_settings`` are
    read, like :func:`check_cdr_output_sections`. Shared the same way: by the
    resolver (authoring time), :func:`validate_run_time_sections` (stored
    blueprints) and the executor's ``configure_build`` (the build-time net),
    each of which sets ``cppdefs["cdr_lite"]`` from the result.

    Raises ``ValueError`` for each combination ucla-roms 0.9.0 aborts on at
    init, or that would silently not take effect, all reported together: the
    online sensitivity without MARBL;
    ``cdr_lite_output.wrt_gas_exchange`` without ``CDR_LITE``; the CDR-lite
    output stream or the online sensitivity with no CDR tracers
    (``param.nt_cdr_oae + param.nt_cdr_dor == 0``); and, on a tier that models
    ``cdr_lite`` (``settings_cls``), CDR tracers in a build without ``CDR_LITE``
    ("Forcing type not supported"); and ``cdr_carbonate_sensitivity_time_interpolation``
    switched off (ucla-roms >= 0.12.0) where ROMS never reads it, i.e. outside
    ``bgc_mode == "cdr_lite"`` or with the online sensitivity.

    Under ``bgc_mode == "cdr_lite"`` the tracer counts are derived from the CDR
    forcing during generation, so this pre-generation check cannot require them:
    the zero-count rule is skipped there and ``configure_build`` enforces it once
    the counts exist.
    """
    switches = _GATED_SECTION_SWITCHES
    online_flag = f"cdr_lite.{switches['cdr_lite']}"
    stream_flag = f"cdr_lite_output.{switches['cdr_lite_output']}"
    online = online_carbonate_sensitivity_requested(run_time_settings)
    lite_output = run_time_settings.get("cdr_lite_output") or {}
    stream_on = bool(lite_output.get(switches["cdr_lite_output"]))
    needed = online or bgc_mode == "cdr_lite"
    problems: list[str] = []
    if online and bgc_mode != "marbl":
        problems.append(
            f'{online_flag}=True but bgc_mode != "marbl": ucla-roms computes the '
            "CDR-LiTE carbonate sensitivities from MARBL's ALT_CO2 state."
        )
    if stream_on and lite_output.get("wrt_gas_exchange") and not needed:
        problems.append(
            "cdr_lite_output.wrt_gas_exchange=True needs CDR_LITE, which Forge "
            f'enables via bgc_mode "cdr_lite" or {online_flag} (ucla-roms >= 0.9.0, '
            "MARBL)."
        )
    param = run_time_settings.get("param") or {}
    # ``or 0``: a null count (YAML ``nt_cdr_oae:``) means no tracers.
    n_cdr_tracers = sum(int(param.get(key) or 0) for key in _CDR_TRACER_WEIGHTS)
    if bgc_mode != "cdr_lite" and (
        enabled := [
            flag for flag, on in ((stream_flag, stream_on), (online_flag, online)) if on
        ]
    ):
        if not n_cdr_tracers:
            counts = " + ".join(f"param.{key}" for key in _CDR_TRACER_WEIGHTS)
            problems.append(
                f"{' and '.join(enabled)} set but {counts} == 0: ucla-roms aborts "
                "at init without CDR-LiTE tracers."
            )
    if n_cdr_tracers and not needed and "cdr_lite" in settings_cls.model_fields:
        counts = " + ".join(f"param.{key}" for key in _CDR_TRACER_WEIGHTS)
        problems.append(
            f"{counts} > 0 but the build has no CDR_LITE: ucla-roms aborts with "
            '"Forcing type not supported" for CDR tracers without it. Use '
            f'bgc_mode "cdr_lite" or enable {online_flag} (MARBL).'
        )
    interp_flag = "cdr_lite.cdr_carbonate_sensitivity_time_interpolation"
    if _carbonate_sensitivity_hold_requested(
        (run_time_settings.get("cdr_lite") or {}).get(
            "cdr_carbonate_sensitivity_time_interpolation"
        )
    ):
        if online:
            problems.append(
                f"{interp_flag}=False has no effect with {online_flag}=True: "
                "ucla-roms computes the sensitivities each step instead of "
                "reading them from forcing files."
            )
        elif bgc_mode != "cdr_lite":
            problems.append(
                f"{interp_flag}=False has no effect without CDR_LITE reading "
                "the sensitivities from forcing files, which Forge builds for "
                'bgc_mode "cdr_lite" only.'
            )
    if problems:
        raise ValueError(" ".join(problems))
    return needed


class UpscaleOutputCfg(_SettingsSection):
    do_upscale: bool
    nrpf_uscl: int
    output_period_uscl: float


class LinRhoEosCfg(_SettingsSection):
    tcoef: float
    t0: float
    scoef: float
    s0: float


class SssCorrectionCfg(_SettingsSection):
    dsssdt: float


class SstCorrectionCfg(_SettingsSection):
    dsstdt: float


class DicAlkCorrectionCfg(_SettingsSection):
    dcdt: float


class DiagnosticsCfg(_SettingsSection):
    diag_avg: bool
    output_period: int = Field(serialization_alias="output_period_diag")
    nrpf: int = Field(serialization_alias="nrpf_diag")
    diag_uv: bool
    diag_trc: bool


class StdoutDiagCfg(_SettingsSection):
    code_check_mode: bool


class RandomOutputCfg(_SettingsSection):
    do_random: bool
    output_period: float = Field(serialization_alias="output_period_random")
    nrpf: int = Field(serialization_alias="nrpf_random")


class _SurfFluxCfgCommon(_SettingsSection):
    wrt_smflx: bool
    wrt_stflx: bool
    wrt_rstflx: bool
    wrt_swflx: bool
    sflx_avg: bool
    output_period: float = Field(serialization_alias="output_period_sflx")
    nrpf: int = Field(serialization_alias="nrpf_sflx")

    @classmethod
    def _carried_keys(cls) -> Iterable[str]:
        return ("sss_vname", "sss_tname", "sst_vname", "sst_tname")


class SurfFluxCfg(_SurfFluxCfgCommon):
    """``surf_flux`` settings for ucla-roms < 0.13.0, which reads ``wrt_rstflx``
    but writes no restoring flux (its output code was commented out until PR
    #407).
    """

    @model_validator(mode="after")
    def _reject_restoring_flux(self) -> SurfFluxCfg:
        """Fail loudly on ``wrt_rstflx: true``, which this release ignores."""
        if self.wrt_rstflx:
            version = ".".join(str(part) for part in UCLA_ROMS_0_13_0)
            raise ValueError(
                f"surf_flux.wrt_rstflx requires ucla-roms >= {version}; the pinned "
                "ucla-roms release writes no restoring flux. Turn it off, or pin a "
                "newer release."
            )
        return self


class SurfFluxCfgV0_13_0(_SurfFluxCfgCommon):
    """``surf_flux`` settings for ucla-roms >= 0.13.0, which writes the surface
    restoring fluxes with ``wrt_rstflx`` (PR #407); :func:`check_restoring_flux_output`
    keeps it to builds that restore something.
    """


def check_restoring_flux_output(
    surf_flux: Mapping[str, Any],
    *,
    sal_restore: bool,
    settings_cls: type[_RunTimeSettingsCommon],
) -> None:
    """Reject ``surf_flux.wrt_rstflx`` in a build with no restoring term, which
    ucla-roms >= 0.13.0 stops on at startup.

    ucla-roms writes one field per compiled-in restoring term: heat
    (QCORRECTION), salt (SFLX_CORR) and DIC/ALK (CFLX_CORR with MARBL), each only
    with BULK_FRC. Forge's cppdefs template always defines BULK_FRC and never
    QCORRECTION or CFLX_CORR, so its one restoring term is the salt one, which
    ``cppdefs.sal_restore`` switches on. Releases before 0.13.0 refuse the
    switch in their own :class:`SurfFluxCfg`, so they are not checked here.
    Shared by the resolver, :func:`validate_run_time_sections` and the
    executor's ``configure_build``, like :func:`check_marbl_bgc_needs_marbl`.
    """
    if not issubclass(settings_cls, RunTimeSettingsV0_13_0):
        return
    if surf_flux.get("wrt_rstflx") and not sal_restore:
        raise ValueError(
            "surf_flux.wrt_rstflx is set but the build restores nothing "
            "(cppdefs.sal_restore=False): ucla-roms writes the surface restoring "
            "fluxes of the restoring terms it compiles in, and stops at startup "
            "without one. Add a surface forcing of type 'restoring' with 'sss' in "
            "restoring_forces, or turn wrt_rstflx off."
        )


class PipeFrcCfg(_SettingsSection):
    pipe_source: bool
    p_analytical: bool
    npip: int


def check_pipe_forcing(pipe_frc: Mapping[str, Any]) -> None:
    """Raise ``ValueError`` if ``pipe_frc.pipe_source`` is on.

    Forge generates no pipe forcing file, so ucla-roms stops at initialisation
    looking for the pipe variables. ``p_analytical`` is no way out: it runs the
    example pipe in ucla-roms' ``ana_pipe_frc.h``, which a Forge build cannot edit.
    """
    if _flag_requested(pipe_frc.get("pipe_source")):
        raise ValueError(
            "pipe_frc.pipe_source is on, but Forge generates no pipe forcing, so "
            "ROMS would stop at initialisation. Turn pipe_frc.pipe_source off."
        )


class _ParticlesCfgCommon(_SettingsSection):
    floats: bool
    np: int
    extra_space_fac: float
    exchange_facx: float
    exchange_facy: float
    exchange_facc: float
    ppm3: float
    pmin: int


class ParticlesCfg(_ParticlesCfgCommon):
    """``particles`` settings for ucla-roms < 0.5.0."""

    output_period: float
    nrpf: int


class ParticlesCfgV0_5_0(_ParticlesCfgCommon):
    """``particles`` settings for ucla-roms >= 0.5.0.

    ucla-roms 0.5.0 renamed the namelist keys ``output_period``/``nrpf`` to
    ``output_period_particles``/``nrpf_particles``; forge's settings
    vocabulary keeps the original names (``output_period``/``nrpf``) and only
    the ``serialization_alias`` changes.
    """

    output_period: float = Field(serialization_alias="output_period_particles")
    nrpf: int = Field(serialization_alias="nrpf_particles")


class LateralViscCfg(_SettingsSection):
    visc2: float
    rho0: float


class _VerticalMixingCfgCommon(_SettingsSection):
    akv: float = Field(serialization_alias="akv_bak")
    akt_default: float


APPLICATION_CONTEXT: Final[str] = "cstar_forge_application"
"""Validation-context key: the application a Forge blueprint runs with
(``ucla_roms`` or ``ucla_roms_gpu``). A gate on the ucla-roms 0.18.0 namelist names
the release of that application's model in its refusal (:func:`required_release`);
without the key, the refusal names ucla-roms. Gates on earlier namelists do not read
it: Forge emits ``ucla_roms_gpu`` blueprints only for roms-marbl-gpu releases that
read 0.17.0 or later (:func:`namelist_ref_for_application`)."""


def required_release(
    namelist_release: tuple[int, int, int], application: str | None = None
) -> str:
    """The release a refused setting needs, as its refusal names it: the first
    release of `application`'s model that reads the ucla-roms `namelist_release`
    namelist, the inverse of :func:`namelist_ref_for_application`.

    Returns
    -------
    str
        ``"ucla-roms >= 0.18.0"``; for ``ucla_roms_gpu``, the first roms-marbl-gpu
        release of :data:`cstar.roms.namelist.GPU_NAMELIST_SCHEMA_REGISTRY` that
        reads that namelist (``"roms-marbl-gpu >= 0.3.1"``).
    """
    # Deferred, as in namelist_ref_for_application.
    from cstar.applications.ucla_roms_gpu.models import APP_NAME as GPU_APP_NAME

    release = format_roms_version(namelist_release)
    if application != GPU_APP_NAME:
        return f"ucla-roms >= {release}"
    for lower, _upper, schema in GPU_NAMELIST_SCHEMA_REGISTRY:
        if lower is not None and namelist_schema_release(schema) >= namelist_release:
            return f"roms-marbl-gpu >= {format_roms_version(lower)}"
    return f"a roms-marbl-gpu release that reads the ucla-roms {release} namelist"


def _gated_release(info: ValidationInfo, namelist_release: tuple[int, int, int]) -> str:
    """:func:`required_release` for the application in the validation's context
    (:data:`APPLICATION_CONTEXT`).
    """
    return required_release(
        namelist_release, (info.context or {}).get(APPLICATION_CONTEXT)
    )


def _flag_cleared(value: Any) -> bool:
    """Whether a boolean switch that defaults to on is asked to be off, with
    :func:`_flag_differs`' rule.
    """
    return _flag_differs(value, default=True)


class VerticalMixingCfg(_VerticalMixingCfgCommon):
    """``vertical_mixing`` settings for ucla-roms < 0.18.0, which always smooths
    the interior mixing coefficients.
    """

    @classmethod
    def _other_tier_keys(cls) -> Iterable[str]:
        # VerticalMixingCfgV0_18_0's smoother switch: _reject_lmd_vsmooth_off is
        # its gate.
        return ("lmd_vsmooth",)

    @model_validator(mode="before")
    @classmethod
    def _reject_lmd_vsmooth_off(cls, data: Any, info: ValidationInfo) -> Any:
        """Fail loudly on ``lmd_vsmooth`` switched off rather than letting
        ``extra="ignore"`` drop it: the run would smooth anyway. An on value
        passes (a shared spec may carry it) and is dropped.
        """
        if isinstance(data, dict) and _flag_cleared(data.get("lmd_vsmooth")):
            needs = _gated_release(info, UCLA_ROMS_0_18_0)
            raise ValueError(
                f"vertical_mixing.lmd_vsmooth={data['lmd_vsmooth']!r} requires "
                f"{needs}; the pinned release always smooths the interior mixing "
                f"coefficients. Set it to true (the bundled ModelSpecs for {needs} "
                "turn it off), start from a ModelSpec for an earlier release, or "
                "pin a newer release."
            )
        return data


class VerticalMixingCfgV0_18_0(_VerticalMixingCfgCommon):
    """``vertical_mixing`` settings for ucla-roms >= 0.18.0: adds ``lmd_vsmooth``,
    the vertical 1-2-1 smoothing of the interior viscosity and diffusivities
    (PR #571).

    Deliberate default (like :class:`VSpongeCfgV0_13_0`): blueprints and
    ModelSpecs written before the key existed bypass the resolver and hit
    ``model_validate`` directly; the value is the ucla-roms one.
    """

    lmd_vsmooth: bool = Field(default=True)


class TracerDiff2Cfg(_SettingsSection):
    tnu2_default: float


class BottomDragCfg(_SettingsSection):
    rdrg: float
    rdrg2: float
    zob: float


class _VSpongeCfgCommon(_SettingsSection):
    v_sponge: float


def _v_sponge_trc_requested(value: Any) -> bool:
    """Whether a ``v_sponge.v_sponge_trc`` value asks for a tracer sponge of its
    own, which only ucla-roms >= 0.13.0 reads.

    ``None`` (unset) and any negative value mean "the same as ``v_sponge``",
    what every earlier release does. A value >= 0 is requested, and so is one
    that does not parse as a number (including NaN): it is not a "same as
    ``v_sponge``" value.
    """
    if value is None:
        return False
    try:
        return not float(value) < 0
    except (TypeError, ValueError):
        return True


class VSpongeCfg(_VSpongeCfgCommon):
    """``v_sponge`` settings for ucla-roms < 0.13.0, whose sponge gives tracers
    the same diffusivity as momentum (``v_sponge``).
    """

    @classmethod
    def _other_tier_keys(cls) -> Iterable[str]:
        # VSpongeCfgV0_13_0's tracer diffusivity: _reject_v_sponge_trc is its gate.
        return ("v_sponge_trc",)

    @model_validator(mode="before")
    @classmethod
    def _reject_v_sponge_trc(cls, data: Any) -> Any:
        """Fail loudly on a requested ``v_sponge_trc`` rather than letting
        ``extra="ignore"`` drop it: the tracers would get ``v_sponge`` anyway. An
        unset or negative value means "same as ``v_sponge``", which is what this
        release does, so it passes (a shared spec may carry it) and is dropped.
        """
        if isinstance(data, dict) and _v_sponge_trc_requested(data.get("v_sponge_trc")):
            version = ".".join(str(part) for part in UCLA_ROMS_0_13_0)
            raise ValueError(
                f"v_sponge.v_sponge_trc={data['v_sponge_trc']!r} requires "
                f"ucla-roms >= {version}; the pinned ucla-roms release gives "
                "tracers the same sponge diffusivity as momentum (v_sponge). "
                "Use a negative value for that, or pin a newer release."
            )
        return data


class VSpongeCfgV0_13_0(_VSpongeCfgCommon):
    """``v_sponge`` settings for ucla-roms >= 0.13.0: adds ``v_sponge_trc``, the
    sponge's maximum tracer diffusivity (m2/s). 0 gives a sponge on currents
    only, a negative value the same as ``v_sponge``, a positive one its own
    strength. Momentum always uses ``v_sponge``; ``v_sponge_trc`` is inert
    exactly when ``v_sponge`` is (both are read only with the SPONGE cppkey).

    Deliberate default (like :class:`MarblBgcCfgV0_11_0`): blueprints and
    ModelSpecs written before the key existed bypass the resolver and hit
    ``model_validate`` directly; the value is the ucla-roms reference one. No
    bound: ROMS reads any value.
    """

    v_sponge_trc: float = Field(default=-1.0)


def _flag_requested(value: Any) -> bool:
    """Whether a boolean switch that defaults to off asks for the feature on, with
    :func:`_flag_differs`' rule: for the constant-iron gate (:class:`MarblBgcCfg`)
    and guard (:func:`check_marbl_bgc_needs_marbl`), the temperature/salinity
    averages gate (:class:`TsOutputCfg`) and the cppdefs flags the guards read.
    """
    return _flag_differs(value, default=False)


class _MarblBgcCfgCommon(_SettingsSection):
    marbl_config_file: str
    marbl_tracers_to_write: list[str] | str
    marbl_diagnostics_to_write: list[str] | str
    marbl_timestep: float

    @classmethod
    def _carried_keys(cls) -> Iterable[str]:
        # Written by cstar-forge blueprints (forge_blueprint_version 3).
        return ("marbl_timestep_ratio",)


ForgeMarblTendencyLimit = Literal["none", "cell"]
"""The ``marbl_bgc.marbl_tendency_limit`` choices Forge offers: ``'none'`` (off) and
``'cell'`` (the positivity scaling of each cell's tendencies). The namelist also
knows ``'count'``, a log-only diagnostic, which is left to the ucla_roms
blueprint's ``namelist_overrides``."""


def _tendency_limit_requested(value: Any) -> bool:
    """Whether a ``marbl_bgc.marbl_tendency_limit`` value asks for the filter:
    anything but ``None`` (unset) and ``'none'``, an unknown value included.
    """
    return value not in (None, "none")


def _reject_tendency_limit(data: Any, info: ValidationInfo) -> Any:
    """The gate of a tier before 0.18.0 on ``marbl_bgc.marbl_tendency_limit``:
    fail loudly on a requested value rather than letting ``extra="ignore"`` drop
    it, as the run would not filter the tendencies. ``'none'`` passes (a shared
    spec may carry it) and is dropped.
    """
    if isinstance(data, dict) and _tendency_limit_requested(
        data.get("marbl_tendency_limit")
    ):
        raise ValueError(
            f"marbl_bgc.marbl_tendency_limit={data['marbl_tendency_limit']!r} "
            f"requires {_gated_release(info, UCLA_ROMS_0_18_0)}; the pinned release "
            "does not filter MARBL's tendencies. Use 'none', or pin a newer "
            "release."
        )
    return data


class MarblBgcCfg(_MarblBgcCfgCommon):
    """``marbl_bgc`` settings for ucla-roms < 0.11.0, which has no constant-iron
    option.
    """

    @classmethod
    def _other_tier_keys(cls) -> Iterable[str]:
        # The constant-iron keys of MarblBgcCfgV0_11_0 (_reject_constant_fe is their
        # gate) and the tendency limit of MarblBgcCfgV0_18_0 (_reject_tendency_limit).
        return ("use_constant_fe", "constant_fe_value", "marbl_tendency_limit")

    @model_validator(mode="before")
    @classmethod
    def _reject_constant_fe(cls, data: Any) -> Any:
        """Fail loudly on a requested ``use_constant_fe`` rather than letting
        ``extra="ignore"`` drop it: the run would compute iron prognostically. A
        switched-off value passes (a shared spec may carry it) and is dropped.
        """
        if isinstance(data, dict) and _flag_requested(data.get("use_constant_fe")):
            version = ".".join(str(part) for part in UCLA_ROMS_0_11_0)
            raise ValueError(
                f"marbl_bgc.use_constant_fe requires ucla-roms >= {version}; the "
                "pinned ucla-roms release does not read it, so iron would be "
                "computed prognostically."
            )
        return data

    @model_validator(mode="before")
    @classmethod
    def _reject_marbl_tendency_limit(cls, data: Any, info: ValidationInfo) -> Any:
        """See :func:`_reject_tendency_limit`."""
        return _reject_tendency_limit(data, info)


class _MarblBgcCfgConstantFe(_MarblBgcCfgCommon):
    """The ``marbl_bgc`` keys of ucla-roms >= 0.11.0: the constant-iron option
    (PR #391).

    Deliberate defaults (like :class:`PioSettingsCfg`): blueprints and ModelSpecs
    written before these keys existed bypass the resolver and hit
    ``model_validate`` directly; the values are the ucla-roms reference ones.
    """

    use_constant_fe: bool = Field(default=False)
    constant_fe_value: float = Field(default=3.0e-3, ge=0.0)


class MarblBgcCfgV0_11_0(_MarblBgcCfgConstantFe):
    """``marbl_bgc`` settings for 0.11.0 <= ucla-roms < 0.18.0: the constant-iron
    option, without the tendency filter.
    """

    @classmethod
    def _other_tier_keys(cls) -> Iterable[str]:
        # MarblBgcCfgV0_18_0's tendency limit: _reject_marbl_tendency_limit is its
        # gate.
        return ("marbl_tendency_limit",)

    @model_validator(mode="before")
    @classmethod
    def _reject_marbl_tendency_limit(cls, data: Any, info: ValidationInfo) -> Any:
        """See :func:`_reject_tendency_limit`."""
        return _reject_tendency_limit(data, info)


class MarblBgcCfgV0_18_0(_MarblBgcCfgConstantFe):
    """``marbl_bgc`` settings for ucla-roms >= 0.18.0: adds
    ``marbl_tendency_limit``, which scales MARBL's interior tendencies so that no
    tracer goes negative (PR #569; :data:`ForgeMarblTendencyLimit` names the
    choices Forge offers).

    Deliberate default (like :class:`VSpongeCfgV0_13_0`): blueprints and
    ModelSpecs written before the key existed bypass the resolver and hit
    ``model_validate`` directly; the value is the ucla-roms one.
    """

    marbl_tendency_limit: ForgeMarblTendencyLimit = Field(default="none")

    @model_validator(mode="before")
    @classmethod
    def _refer_count_to_namelist_overrides(cls, data: Any) -> Any:
        """Refuse ``'count'`` saying where it lives: ROMS reads it, so the bare
        "Input should be 'none' or 'cell'" would read as if it did not exist.
        """
        if isinstance(data, dict) and data.get("marbl_tendency_limit") == "count":
            raise ValueError(
                "marbl_bgc.marbl_tendency_limit='count' is a log-only diagnostic "
                "that Forge does not offer (use 'none' or 'cell'). To log, set "
                "marbl_biogeochemistry_settings.marbl_tendency_limit in the "
                "ucla_roms blueprint's namelist_overrides."
            )
        return data


def check_marbl_bgc_needs_marbl(
    marbl_bgc: Mapping[str, Any], *, bgc_mode_is_marbl: bool
) -> None:
    """Reject ``marbl_bgc`` switches that need MARBL in a build without it:
    ``use_constant_fe`` and ``marbl_tendency_limit``.

    ucla-roms compiles the whole MARBL driver, the only reader of
    ``&MARBL_BIOGEOCHEMISTRY_SETTINGS``, under the MARBL cppkey, and without it
    there is no MARBL Fe tracer to hold constant and no MARBL tendency to filter.
    Shared by the resolver (authoring time), :func:`validate_run_time_sections`
    (stored blueprints, before data staging), and the executor's
    ``configure_build`` (the build-time net), like :func:`check_bgc_tracer_count`.

    Raises ``ValueError``, naming every such key that is requested, while
    ``bgc_mode_is_marbl`` is False.
    """
    if bgc_mode_is_marbl:
        return
    requested = [
        key
        for key, is_requested in (
            ("use_constant_fe", _flag_requested(marbl_bgc.get("use_constant_fe"))),
            (
                "marbl_tendency_limit",
                _tendency_limit_requested(marbl_bgc.get("marbl_tendency_limit")),
            ),
        )
        if is_requested
    ]
    if requested:
        keys = ", ".join(f"marbl_bgc.{key}" for key in requested)
        raise ValueError(
            f"{keys} set but MARBL is off (cppdefs.marbl=False): ucla-roms never "
            "reads &MARBL_BIOGEOCHEMISTRY_SETTINGS without MARBL, so the setting "
            'would do nothing. Turn it off, or use bgc_mode "marbl".'
        )


def check_tracer_advection(settings: Mapping[str, Any]) -> None:
    """Reject a ``tracer_advection`` section that ucla-roms 0.18.0 stops on, given
    the settings of the sections it conflicts with.

    The rules are :func:`~cstar.roms.namelist.tracer_advection_problems`'s; this
    adapts Forge's settings into its call. Shared by the resolver (authoring
    time), :func:`validate_run_time_sections` (stored blueprints, before data
    staging), and the executor's ``configure_build`` (the build-time net).
    Returns at once for settings without the section (a tier before 0.18.0, whose
    default-valued section is pruned). ``cppdefs.parabolic_splines`` is not read:
    on these tiers Forge refuses it (:func:`check_parabolic_splines`) and writes
    it off.

    Raises ``ValueError``, listing every problem.
    """
    section = settings.get("tracer_advection")
    if section is None:
        return
    cppdefs = settings.get("cppdefs") or {}
    param = settings.get("param") or {}
    diagnostics = settings.get("diagnostics") or {}
    # ``param``'s counts are stored as zero before generation derives them from
    # the CDR forcing, so a build with CDR_LITE (cppdefs.cdr_lite, set for
    # bgc_mode "cdr_lite" and for the online sensitivities) counts as having
    # CDR-LiTE tracers.
    n_cdr_lite_tracers = sum(int(param.get(key) or 0) for key in _CDR_TRACER_WEIGHTS)
    if _flag_requested(cppdefs.get("cdr_lite")):
        n_cdr_lite_tracers = max(n_cdr_lite_tracers, 1)
    problems = tracer_advection_problems(
        TracerAdvectionSettings(
            **TracerAdvectionCfg.model_validate(section).model_dump()
        ),
        parabolic_splines=False,  # refused by check_parabolic_splines
        adv_isoneutral=False,  # Forge has no such setting; the namelist default
        # diag_trc is read only with the DIAGNOSTICS partner key on, which is what
        # _cppdefs_namelist_values writes.
        diag_trc=_flag_requested(cppdefs.get("diagnostics"))
        and _flag_requested(diagnostics.get("diag_trc")),
        do_upscale=_flag_requested(
            (settings.get("upscale_output") or {}).get("do_upscale")
        ),
        n_cdr_lite_tracers=n_cdr_lite_tracers,
    )
    if problems:
        raise ValueError(
            "tracer_advection: " + "; ".join(problems) + ". In Forge's settings "
            "these are tracer_advection, diagnostics.diag_trc, "
            "upscale_output.do_upscale and param's nt_cdr_* keys."
        )


def check_parabolic_splines(
    cppdefs: Mapping[str, Any], *, settings_cls: type[_SettingsSection]
) -> None:
    """Refuse ``cppdefs.parabolic_splines`` on from ucla-roms 0.18.0 (the tiers
    with ``tracer_advection``), where splines are a vertical scheme.

    ucla-roms 0.18.0 reads the switch only to make every block's ``'default'``
    vertical scheme ``'spline'``, and it also gives an hsimt or mpdata block a
    spline predictor, which no Forge setting chooses. Forge offers splines as
    ``tracer_advection``'s ``'spline'`` and refuses the switch rather than
    translating it; a ucla_roms blueprint can still set
    ``numerics_settings.parabolic_splines`` through ``namelist_overrides``.
    Shared by the resolver, :func:`validate_run_time_sections` and the executor's
    ``configure_build``, like :func:`check_tracer_advection`.

    Raises ``ValueError`` when the switch is on and the tier has the section.
    """
    if "tracer_advection" not in settings_cls.model_fields:
        return
    if _flag_requested(cppdefs.get("parabolic_splines")):
        raise ValueError(
            f"cppdefs.parabolic_splines={cppdefs['parabolic_splines']!r} is refused "
            f"from ucla-roms {format_roms_version(UCLA_ROMS_0_18_0)}, where splines "
            "are a vertical tracer-advection scheme: turn it off, and to advect "
            "with splines choose 'spline' as a block's vertical scheme "
            "(tracer_advection.active_vertical, tracer_advection.passive_vertical)."
        )


class _RunTimeSettingsCommon(_SettingsSection):
    """Forge's run-time settings dict, typed + validated.

    Sections are required: the (per-ModelSpec) YAML must define them all. There
    are no value defaults here — the YAML is the single source of defaults.

    Not meant to be used directly: the version-varying sections (``param``,
    ``ocean_vars``, ``particles``) are typed as the loose common models here,
    ``marbl_bgc`` as the pre-0.11.0 :class:`MarblBgcCfg` (retyped by
    :class:`RunTimeSettingsV0_11_0` and :class:`RunTimeSettingsV0_18_0`),
    ``vertical_mixing`` as the pre-0.18.0 :class:`VerticalMixingCfg` (retyped by
    :class:`RunTimeSettingsV0_18_0`), ``v_sponge`` and ``surf_flux`` as the
    pre-0.13.0 :class:`VSpongeCfg` and :class:`SurfFluxCfg` (retyped by
    :class:`RunTimeSettingsV0_13_0`), ``ts_output`` as the pre-0.14.0
    :class:`TsOutputCfg` (retyped by :class:`RunTimeSettingsV0_14_0`), and
    version-varying sections that some schemas lack entirely (``pio_settings``, added by
    :class:`RunTimeSettingsV0_6_0` and retyped by :class:`RunTimeSettingsV0_16_0`;
    ``cdr_lite_output``/``cdr_gas_exch_output``, added by
    :class:`RunTimeSettingsV0_7_0`; ``cdr_lite``, added by
    :class:`RunTimeSettingsV0_9_0` and retyped by :class:`RunTimeSettingsV0_12_0`;
    ``implicit_fs``, added by :class:`RunTimeSettingsV0_15_0`;
    ``tracer_advection``, added by :class:`RunTimeSettingsV0_18_0`)
    are simply absent here; use
    :class:`RunTimeSettings` (ucla-roms < 0.4.0), :class:`RunTimeSettingsV0_4_0`
    (0.4.0 <= ucla-roms < 0.5.0), :class:`RunTimeSettingsV0_5_0`
    (0.5.0 <= ucla-roms < 0.6.0), :class:`RunTimeSettingsV0_6_0`
    (0.6.0 <= ucla-roms < 0.7.0), :class:`RunTimeSettingsV0_7_0`
    (0.7.0 <= ucla-roms < 0.9.0), :class:`RunTimeSettingsV0_9_0`
    (0.9.0 <= ucla-roms < 0.11.0), :class:`RunTimeSettingsV0_11_0`
    (0.11.0 <= ucla-roms < 0.12.0), :class:`RunTimeSettingsV0_12_0`
    (0.12.0 <= ucla-roms < 0.13.0), :class:`RunTimeSettingsV0_13_0`
    (0.13.0 <= ucla-roms < 0.14.0), :class:`RunTimeSettingsV0_14_0`
    (0.14.0 <= ucla-roms < 0.15.0), :class:`RunTimeSettingsV0_15_0`
    (0.15.0 <= ucla-roms < 0.16.0), :class:`RunTimeSettingsV0_16_0`
    (0.16.0 <= ucla-roms < 0.17.0), :class:`RunTimeSettingsV0_17_0`
    (0.17.0 <= ucla-roms < 0.18.0), or :class:`RunTimeSettingsV0_18_0`
    (>= 0.18.0), or select one with :func:`run_time_settings_for_ref`.
    """

    title: TitleCfg
    output_root_name: OutputRootNameCfg
    time_stepping: TimeSteppingCfg
    reference_date_settings: ReferenceDateCfg
    grid: GridCfg
    s_coord: SCoordCfg
    initial: InitialCfg
    forcing: ForcingCfg
    lateral_visc: LateralViscCfg
    vertical_mixing: VerticalMixingCfg
    tracer_diff2: TracerDiff2Cfg
    bottom_drag: BottomDragCfg
    v_sponge: VSpongeCfg
    gamma2: float
    ubind: float
    param: _ParamCfgCommon
    bgc: BgcCfg
    blk_frc: BlkFrcCfg
    cdr_output: CdrOutputCfg
    ocean_vars: _OceanVarsCfgCommon
    surf_flux: SurfFluxCfg
    tides: TidesCfg
    river_frc: RiverFrcCfg
    diagnostics: DiagnosticsCfg
    cdr_frc: CdrFrcCfg
    extract_data: ExtractDataCfg
    sponge_tune: SpongeTuneCfg
    upscale_output: UpscaleOutputCfg
    flux_frc: FluxFrcCfg
    ts_output: TsOutputCfg
    frc_output: FrcOutputCfg
    calc_pflx: CalcPflxCfg
    zslice: ZsliceCfg
    stdout_diag: StdoutDiagCfg
    random_output: RandomOutputCfg
    pipe_frc: PipeFrcCfg
    particles: _ParticlesCfgCommon
    lin_rho_eos: LinRhoEosCfg
    sss_correction: SssCorrectionCfg
    sst_correction: SstCorrectionCfg
    dic_alk_correction: DicAlkCorrectionCfg
    marbl_bgc: MarblBgcCfg

    @classmethod
    def _other_tier_keys(cls) -> Iterable[str]:
        # Sections other tiers model: prune_version_gated_sections is their gate
        # (at resolve, in validate_run_time_sections and at configure_build).
        return version_gated_section_names()

    @model_validator(mode="after")
    def _rst_period_divisible_by_dt(self) -> _RunTimeSettingsCommon:
        check_rst_period_divisible(self.time_stepping.dt, self.ocean_vars)
        return self


class RunTimeSettings(_RunTimeSettingsCommon):
    """Forge's run-time settings dict for ucla-roms < 0.4.0, typed + validated.

    Kept unversioned (no suffix) for backward compatibility: this is the name
    historically used by forge.
    """

    param: ParamCfg
    ocean_vars: OceanVarsCfg
    particles: ParticlesCfg


class RunTimeSettingsV0_4_0(RunTimeSettings):
    """Forge's run-time settings dict for ucla-roms >= 0.4.0, < 0.5.0.

    Adds the passive CDR tracer counts to ``param`` (see :class:`ParamCfgV0_4_0`);
    mirrors C-Star's ``RomsNamelistV0_4_0(RomsNamelist)``.
    """

    param: ParamCfgV0_4_0


class RunTimeSettingsV0_5_0(_RunTimeSettingsCommon):
    """Forge's run-time settings dict for ucla-roms >= 0.5.0, typed + validated."""

    param: ParamCfgV0_4_0
    ocean_vars: OceanVarsCfgV0_5_0
    particles: ParticlesCfgV0_5_0


class RunTimeSettingsV0_6_0(RunTimeSettingsV0_5_0):
    """Forge's run-time settings dict for ucla-roms >= 0.6.0, typed + validated.

    Subclasses :class:`RunTimeSettingsV0_5_0` directly (rather than
    ``_RunTimeSettingsCommon``) to inherit its ``ocean_vars``/``particles``
    variants unchanged -- mirrors C-Star's ``RomsNamelistV0_6_0(RomsNamelistV0_5_0)``.
    Adds ``pio_settings`` (ucla-roms PR #346, ``&PIO_SETTINGS``); the field
    carries a default (see :class:`PioSettingsCfg`) so a 0.6.0-pinned blueprint
    saved before this section existed still validates.
    """

    pio_settings: PioSettingsCfg = Field(default_factory=PioSettingsCfg)


class RunTimeSettingsV0_7_0(RunTimeSettingsV0_6_0):
    """Forge's run-time settings dict for ucla-roms >= 0.7.0, < 0.9.0, typed +
    validated.

    Subclasses :class:`RunTimeSettingsV0_6_0` directly (rather than
    ``_RunTimeSettingsCommon``) to inherit its ``ocean_vars``/``particles``/
    ``pio_settings`` unchanged -- mirrors C-Star's
    ``RomsNamelistV0_7_0(RomsNamelistV0_6_0)``. Adds ``cdr_lite_output`` and
    ``cdr_gas_exch_output`` (ucla-roms PR #351, ``&CDR_TRACER_OUTPUT_SETTINGS``/
    ``&CDR_GAS_EXCH_OUTPUT_SETTINGS``); both fields carry defaults (see
    :class:`CdrLiteOutputCfg`/:class:`CdrGasExchOutputCfg`) so a 0.7.0-pinned
    blueprint saved before these sections existed still validates. Unlike
    ``cdr_output``, neither is forced on by an active CDR forcing mode -- see
    the resolver's CDR tracer/gas-exchange output consistency check.
    """

    cdr_lite_output: CdrLiteOutputCfg = Field(default_factory=CdrLiteOutputCfg)
    cdr_gas_exch_output: CdrGasExchOutputCfg = Field(
        default_factory=CdrGasExchOutputCfg
    )


class RunTimeSettingsV0_9_0(RunTimeSettingsV0_6_0):
    """Forge's run-time settings dict for ucla-roms >= 0.9.0, < 0.11.0, typed +
    validated.

    Subclasses :class:`RunTimeSettingsV0_6_0`, not :class:`RunTimeSettingsV0_7_0`
    -- mirrors C-Star's ``RomsNamelistV0_9_0(RomsNamelistV0_6_0)``, and a
    subclass cannot retype V0_7_0's ``cdr_lite_output`` field. Adds ``cdr_lite``
    (``&CDR_LITE_SETTINGS``), the renamed ``cdr_lite_output``
    (``&CDR_LITE_OUTPUT_SETTINGS``, see :class:`CdrLiteOutputCfgV0_9_0`) and the
    unchanged ``cdr_gas_exch_output``; all carry defaults, so a blueprint
    saved before they existed still validates.
    """

    cdr_lite: CdrLiteCfg = Field(default_factory=CdrLiteCfg)
    cdr_lite_output: CdrLiteOutputCfgV0_9_0 = Field(
        default_factory=CdrLiteOutputCfgV0_9_0
    )
    cdr_gas_exch_output: CdrGasExchOutputCfg = Field(
        default_factory=CdrGasExchOutputCfg
    )


class RunTimeSettingsV0_11_0(RunTimeSettingsV0_9_0):
    """Forge's run-time settings dict for 0.11.0 <= ucla-roms < 0.12.0, typed +
    validated.

    Mirrors C-Star's ``RomsNamelistV0_11_0(RomsNamelistV0_9_0)``. Types
    ``marbl_bgc`` as :class:`MarblBgcCfgV0_11_0`, which adds the constant-iron
    option (``&MARBL_BIOGEOCHEMISTRY_SETTINGS``, ucla-roms PR #391); both keys
    carry defaults, so a blueprint saved before they existed still validates.
    """

    marbl_bgc: MarblBgcCfgV0_11_0


class RunTimeSettingsV0_12_0(RunTimeSettingsV0_11_0):
    """Forge's run-time settings dict for 0.12.0 <= ucla-roms < 0.13.0, typed +
    validated.

    Mirrors C-Star's ``RomsNamelistV0_12_0(RomsNamelistV0_11_0)``. Types
    ``cdr_lite`` as :class:`CdrLiteCfgV0_12_0`, which adds
    ``cdr_carbonate_sensitivity_time_interpolation`` (``&CDR_LITE_SETTINGS``,
    ucla-roms PR #396) with its default, so a blueprint saved before it existed
    still validates. Types ``extract_data`` as :class:`ExtractDataCfgV0_12_0`,
    which takes up to 8 children (PR #395).
    """

    cdr_lite: CdrLiteCfgV0_12_0 = Field(default_factory=CdrLiteCfgV0_12_0)
    extract_data: ExtractDataCfgV0_12_0


class RunTimeSettingsV0_13_0(RunTimeSettingsV0_12_0):
    """Forge's run-time settings dict for 0.13.0 <= ucla-roms < 0.14.0, typed +
    validated.

    Mirrors C-Star's ``RomsNamelistV0_13_0(RomsNamelistV0_12_0)``. Types
    ``v_sponge`` as :class:`VSpongeCfgV0_13_0`, which adds ``v_sponge_trc``
    (``&V_SPONGE_SETTINGS``) with its default, so a blueprint saved before it
    existed still validates, and ``surf_flux`` as :class:`SurfFluxCfgV0_13_0`,
    which accepts ``wrt_rstflx``.
    """

    v_sponge: VSpongeCfgV0_13_0
    surf_flux: SurfFluxCfgV0_13_0


class RunTimeSettingsV0_14_0(RunTimeSettingsV0_13_0):
    """Forge's run-time settings dict for 0.14.0 <= ucla-roms < 0.15.0, typed +
    validated.

    Mirrors C-Star's ``RomsNamelistV0_14_0(RomsNamelistV0_13_0)``. Types
    ``ts_output`` as :class:`TsOutputCfgV0_14_0`, which adds ``wrt_avg_temp`` and
    ``wrt_avg_salt`` (``&TS_OUTPUT_SETTINGS``) with their defaults, so a blueprint
    saved before they existed still validates.
    """

    ts_output: TsOutputCfgV0_14_0


class RunTimeSettingsV0_15_0(RunTimeSettingsV0_14_0):
    """Forge's run-time settings dict for 0.15.0 <= ucla-roms < 0.16.0, typed +
    validated.

    Mirrors C-Star's ``RomsNamelistV0_15_0(RomsNamelistV0_14_0)``. Adds
    ``implicit_fs`` (:class:`ImplicitFsCfg`, ``&IMPLICIT_FS``) with its defaults
    (``fs_mode='split'``), so a blueprint saved before it existed still validates.
    """

    implicit_fs: ImplicitFsCfg = Field(default_factory=ImplicitFsCfg)


class RunTimeSettingsV0_16_0(RunTimeSettingsV0_15_0):
    """Forge's run-time settings dict for ucla-roms >= 0.16.0, typed + validated.

    Mirrors C-Star's ``RomsNamelistV0_16_0(RomsNamelistV0_15_0)``. Retypes
    ``pio_settings`` as :class:`PioSettingsCfgV0_16_0`, which adds
    ``pio_direct_read`` with its default (``'on'``), so a blueprint saved before
    the key existed still validates.
    """

    pio_settings: PioSettingsCfgV0_16_0 = Field(default_factory=PioSettingsCfgV0_16_0)


class RunTimeSettingsV0_17_0(RunTimeSettingsV0_16_0):
    """Forge's run-time settings dict for 0.17.0 <= ucla-roms < 0.18.0, typed + validated.

    Mirrors C-Star's ``RomsNamelistV0_17_0``, the first release without
    ``cppdefs.opt``. It adds no settings section: Forge keeps its own names, and
    :func:`build_namelist` writes them where the 0.17 schema keeps them, by the
    schema's ``retired_names`` (:data:`~cstar.roms.namelist.RETIRED_IN_0_17_0`),
    with the ``cppdefs`` section (:data:`_CPPDEFS_TO_NAMELIST`) as namelist keys
    and the three ``cdr_frc`` flags as ``cdr_forcing_type``. The keys the schema
    gains are written at their defaults.
    """


class RunTimeSettingsV0_18_0(RunTimeSettingsV0_17_0):
    """Forge's run-time settings dict for ucla-roms >= 0.18.0, typed + validated.

    Mirrors C-Star's ``RomsNamelistV0_18_0``. Adds ``tracer_advection``
    (:class:`TracerAdvectionCfg`, ``&TRACER_ADVECTION_SETTINGS``) with its
    defaults, and retypes ``vertical_mixing`` as :class:`VerticalMixingCfgV0_18_0`
    (``lmd_vsmooth``) and ``marbl_bgc`` as :class:`MarblBgcCfgV0_18_0`
    (``marbl_tendency_limit``); every new key carries a default, so a blueprint
    saved before they existed still validates. The other keys the schema gains
    (``mpdata_iters``, ``mpdata_plain``, ``posdef_report`` and the bulk heights)
    are not Forge settings and are written at their defaults.
    """

    tracer_advection: TracerAdvectionCfg = Field(default_factory=TracerAdvectionCfg)
    vertical_mixing: VerticalMixingCfgV0_18_0
    marbl_bgc: MarblBgcCfgV0_18_0


# Maps each namelist schema class (C-Star, keyed by ucla-roms version range) to
# the matching run-time settings class (forge's settings vocabulary).
_RUN_TIME_SETTINGS_BY_NAMELIST_SCHEMA: dict[
    type[RomsNamelistBase], type[_RunTimeSettingsCommon]
] = {
    RomsNamelist: RunTimeSettings,
    RomsNamelistV0_4_0: RunTimeSettingsV0_4_0,
    RomsNamelistV0_5_0: RunTimeSettingsV0_5_0,
    RomsNamelistV0_6_0: RunTimeSettingsV0_6_0,
    RomsNamelistV0_7_0: RunTimeSettingsV0_7_0,
    RomsNamelistV0_9_0: RunTimeSettingsV0_9_0,
    RomsNamelistV0_11_0: RunTimeSettingsV0_11_0,
    RomsNamelistV0_12_0: RunTimeSettingsV0_12_0,
    RomsNamelistV0_13_0: RunTimeSettingsV0_13_0,
    RomsNamelistV0_14_0: RunTimeSettingsV0_14_0,
    RomsNamelistV0_15_0: RunTimeSettingsV0_15_0,
    RomsNamelistV0_16_0: RunTimeSettingsV0_16_0,
    RomsNamelistV0_17_0: RunTimeSettingsV0_17_0,
    RomsNamelistV0_18_0: RunTimeSettingsV0_18_0,
}

# The inverse of _RUN_TIME_SETTINGS_BY_NAMELIST_SCHEMA: the namelist schema a
# given run-time settings class corresponds to. Used by
# output_precheck_applies_to to derive the schema class from a settings_cls
# the caller already holds (e.g. from run_time_settings_for_ref), rather than
# re-deriving it via a second, differently-defaulting lookup -- see that
# function's docstring.
_NAMELIST_SCHEMA_BY_RUN_TIME_SETTINGS: dict[
    type[_RunTimeSettingsCommon], type[RomsNamelistBase]
] = {v: k for k, v in _RUN_TIME_SETTINGS_BY_NAMELIST_SCHEMA.items()}


def output_precheck_applies_to(settings_cls: type[_RunTimeSettingsCommon]) -> bool:
    """True if C-Star's >= 0.5.0 output-stream/restart-rollover precheck
    (:func:`cstar.roms.precheck.check_output_streams_divide_rst`) applies to
    the ucla-roms release ``settings_cls`` (a
    :func:`run_time_settings_for_ref` result) was selected for.

    Derives the namelist schema from ``settings_cls`` itself (inverting
    :data:`_RUN_TIME_SETTINGS_BY_NAMELIST_SCHEMA`) rather than re-deriving it
    by calling :func:`cstar.roms.namelist.namelist_schema_for_ref` a second
    time at the call site: ``run_time_settings_for_ref(None | "")`` returns
    the legacy :class:`RunTimeSettings`, but ``namelist_schema_for_ref(None)``
    warns and returns the *latest* schema -- calling the latter fresh here
    would flip the precheck on for a no-ref blueprint that ``settings_cls``
    says is legacy.
    """
    return _output_precheck_applies_to(
        _NAMELIST_SCHEMA_BY_RUN_TIME_SETTINGS[settings_cls]
    )


def version_gated_section_names() -> frozenset[str]:
    """Section names modeled by at least one registered run-time settings tier
    (:data:`_RUN_TIME_SETTINGS_BY_NAMELIST_SCHEMA`).

    Distinguishes a section that's *version-gated* -- schema-modeled by some
    tier but not necessarily the active one, e.g. ``pio_settings`` (only on
    :class:`RunTimeSettingsV0_6_0`) -- from a section that's *never*
    schema-modeled by any run-time settings class at all, e.g. ``cppdefs`` (a
    compile-time settings dict with no run-time settings model counterpart).
    The wizard's accordion editor (``_SettingsEditor``, ``cstar/wizard/settings_editor.py``)
    uses this to decide whether a section absent from the *active* schema
    should still render via type-inference (cppdefs: yes, always) or be
    skipped (a version-gated section under an older ref: yes, skip -- the
    active schema is ``extra="ignore"`` at the top level, so an inferred
    widget's edits would be silently discarded downstream rather than raising).
    """
    return frozenset(
        name
        for cls in _RUN_TIME_SETTINGS_BY_NAMELIST_SCHEMA.values()
        for name in cls.model_fields
    )


def _first_release_modeling(section: str) -> tuple[int, int, int]:
    """The ucla-roms release (``(0, 15, 0)``) whose tier first models ``section``,
    walking :data:`NAMELIST_SCHEMA_REGISTRY` oldest-first.
    """
    for lower, _upper, schema in NAMELIST_SCHEMA_REGISTRY:
        tier = _RUN_TIME_SETTINGS_BY_NAMELIST_SCHEMA[schema]
        if section in tier.model_fields and lower is not None:
            return lower
    raise KeyError(f"no registered tier models section {section!r}")


def drop_shared_ts_output_keys(
    output_settings: dict[str, Any], settings_cls: type[_RunTimeSettingsCommon]
) -> dict[str, Any]:
    """Return ``output_settings`` (an OutputSpec) without the ``ts_output`` keys
    that only another tier than ``settings_cls`` models.

    OutputSpecs are shared across ModelSpecs pinned to different ucla-roms
    releases, and the bundled ones ask for temperature and salinity in the
    averages file (``wrt_avg_temp``/``wrt_avg_salt``), which a release before
    0.14.0 cannot write. For an OutputSpec that request means "where the
    release can", so it is dropped for such a pin instead of being refused. A
    ``run_time_overrides`` request does not pass through here and is still
    refused by :class:`TsOutputCfg`.
    """
    section = output_settings.get("ts_output")
    if not isinstance(section, dict):
        return output_settings
    section_cls = settings_cls.model_fields["ts_output"].annotation
    assert isinstance(section_cls, type) and issubclass(section_cls, _SettingsSection)
    other = set(section_cls._other_tier_keys())
    if not other & set(section):
        return output_settings
    return {
        **output_settings,
        "ts_output": {k: v for k, v in section.items() if k not in other},
    }


def prune_version_gated_sections(
    run_time_settings: dict[str, Any],
    settings_cls: type[_RunTimeSettingsCommon],
    *,
    application: str | None = None,
) -> list[str]:
    """Drop, in place, every ``run_time_settings`` section that is version-gated
    (:func:`version_gated_section_names`) but not modeled by ``settings_cls``,
    the tier selected for the pinned ucla-roms ref; return the dropped names,
    sorted.

    A section the pinned release's namelist schema doesn't model would be
    silently discarded by the top-level ``extra="ignore"`` when the settings
    are validated for ``build_namelist``, yet still steer everything that
    reads the raw settings dict first: the CDR output nets (forcing
    ``cppdefs.cdr_forcing`` on, or rejecting a non-MARBL build, for a stream
    that release can't write) and the resolver's output-stream precheck.
    Both the resolver (authoring time,
    before settings are frozen into the blueprint) and the executor's
    ``configure_build`` (the build-time net for stored blueprints that reach
    the build without re-resolving) call this before those checks, so the
    rule stays in one place; each caller decides whether to report what was
    dropped. :func:`validate_run_time_sections` calls it on a copy, so a stored
    blueprint's request is refused before any data is staged.

    A section whose switch (:data:`_GATED_SECTION_SWITCHES`) asks for its feature
    (:data:`_SWITCH_REQUESTED`), or any key of a section with no single switch
    (:data:`_WHOLE_GATED_SECTIONS`) off its default, is not dropped but rejected, naming the release
    that first models the section -- the pinned release cannot honor the request.
    So is a section spelling its switch in another case: no tier reads that key
    (see :meth:`_SettingsSection._reject_misspelled_keys`), and pruning would
    drop the request unseen. Switched-off sections (the normal shared-OutputSpec
    case) are pruned silently. Raises ``ValueError``, reporting every such
    section, before mutating anything; the release it names is that of
    `application`'s model (:func:`required_release`).
    """
    pruned = sorted(
        (version_gated_section_names() - set(settings_cls.model_fields))
        & set(run_time_settings)
    )
    requested: list[str] = []
    first_release: dict[str, tuple[int, int, int]] = {}
    misspelled: list[str] = []
    unknown: list[str] = []
    for name in pruned:
        section = run_time_settings[name]
        if not isinstance(section, dict):
            continue
        if name in _WHOLE_GATED_SECTIONS:
            cfg_cls = _WHOLE_GATED_SECTIONS[name]
            switches = set(cfg_cls.model_fields)
            asked = _keys_off_default(cfg_cls, section)
            # A key no tier models (a namelist-only key, a typo) is no request for
            # the section: the newest tier refuses it too.
            unknown += _unknown_keys(
                name,
                section,
                cfg_cls.model_fields,
                {key.casefold(): key for key in cfg_cls.model_fields},
            )
        elif name in _GATED_SECTION_SWITCHES:
            switch = _GATED_SECTION_SWITCHES[name]
            switches = {switch}
            asked = (
                [switch]
                if _SWITCH_REQUESTED.get(name, bool)(section.get(switch))
                else []
            )
        else:
            continue
        if asked:
            requested += [f"{name}.{key}" for key in asked]
            first_release[name] = _first_release_modeling(name)
        misspelled += [
            f"{name}.{key}"
            for key in _misspelled_keys(
                section, {key.casefold(): key for key in switches}, switches
            )
        ]
    problems = [_misspelled_keys_message(misspelled)] if misspelled else []
    if unknown:
        problems.append(
            f"These are not Forge settings (unknown settings keys): "
            f"{', '.join(unknown)}."
        )
    if requested:
        problems.append(
            f"{', '.join(requested)} enabled, but the pinned release "
            f"(run-time settings {settings_cls.__name__}) has no such section; "
            + ", ".join(
                f"{n} needs {required_release(v, application)}"
                for n, v in first_release.items()
            )
            + "."
        )
    if problems:
        raise ValueError(" ".join(problems))
    for name in pruned:
        del run_time_settings[name]
    return pruned


# Section names forge's settings vocabulary used before ucla-roms 0.9.0 renamed
# CDR_TRACER to CDR_LITE: old section -> (new section, {old inner key: new inner
# key}). The only home of the old literals; :func:`normalize_legacy_sections`
# applies it to every settings dict that can predate the rename (stored
# blueprints, catalog specs, overrides).
_LEGACY_SECTION_RENAMES: dict[str, tuple[str, dict[str, str]]] = {
    "cdr_tracer_output": (
        "cdr_lite_output",
        {"do_cdr_tracer_output": "do_cdr_lite_output"},
    ),
}


def normalize_legacy_sections(settings: dict[str, Any]) -> dict[str, str]:
    """Rename, in place and keeping key order, every legacy-named section of a
    (possibly partial) run-time settings dict (:data:`_LEGACY_SECTION_RENAMES`),
    including its renamed inner keys; return the renames applied (legacy section
    name -> current name). Idempotent on current names.

    Raises ``ValueError`` if a dict carries both a legacy section and its
    replacement, or a legacy section carries both an inner key and its new name
    (ambiguous: neither can be dropped silently).
    """
    renamed: dict[str, str] = {}
    for old, (new, inner_keys) in _LEGACY_SECTION_RENAMES.items():
        if old not in settings:
            continue
        if new in settings:
            raise ValueError(
                f"settings carry both the legacy section {old!r} and its "
                f"replacement {new!r}; remove the stale {old!r}."
            )
        section = settings[old]
        if isinstance(section, dict):
            if both := [
                f"{old_k!r} and {new_k!r}"
                for old_k, new_k in inner_keys.items()
                if old_k in section and new_k in section
            ]:
                raise ValueError(
                    f"section {old!r} carries both {', '.join(both)}; remove the "
                    "stale legacy key."
                )
            section = {inner_keys.get(k, k): v for k, v in section.items()}
        items = [
            (new, section) if key == old else (key, value)
            for key, value in settings.items()
        ]
        settings.clear()
        settings.update(items)
        renamed[old] = new
    return renamed


def run_time_settings_for_ref(roms_ref: str | None) -> type[_RunTimeSettingsCommon]:
    """Select the run-time settings class matching a ucla-roms ref.

    Parameters
    ----------
    roms_ref : str or None
        The ucla-roms git ref (tag, branch, or commit hash) the blueprint's
        code is pinned to, e.g. ``code.roms.commit or code.roms.branch``.
        A commit hash is not resolved here (there is no local clone): it
        selects the latest schema, so callers that can reach the repository
        resolve it to its release tag first with
        :func:`cstar.roms.namelist.release_ref_for_remote`. ``None`` preserves
        forge's historical behavior (the legacy schema), so existing callers
        that don't yet thread a ref through keep working unchanged.

    Returns
    -------
    type[_RunTimeSettingsCommon]
        :class:`RunTimeSettings` for ucla-roms < 0.4.0 or when `roms_ref` is
        `None`; :class:`RunTimeSettingsV0_4_0` for 0.4.0 <= ucla-roms < 0.5.0;
        :class:`RunTimeSettingsV0_5_0` for 0.5.0 <= ucla-roms < 0.6.0;
        :class:`RunTimeSettingsV0_6_0` for 0.6.0 <= ucla-roms < 0.7.0;
        :class:`RunTimeSettingsV0_7_0` for 0.7.0 <= ucla-roms < 0.9.0;
        :class:`RunTimeSettingsV0_9_0` for 0.9.0 <= ucla-roms < 0.11.0;
        :class:`RunTimeSettingsV0_11_0` for 0.11.0 <= ucla-roms < 0.12.0;
        :class:`RunTimeSettingsV0_12_0` for 0.12.0 <= ucla-roms < 0.13.0;
        :class:`RunTimeSettingsV0_13_0` for 0.13.0 <= ucla-roms < 0.14.0;
        :class:`RunTimeSettingsV0_14_0` for 0.14.0 <= ucla-roms < 0.15.0;
        :class:`RunTimeSettingsV0_15_0` for 0.15.0 <= ucla-roms < 0.16.0;
        :class:`RunTimeSettingsV0_16_0` for 0.16.0 <= ucla-roms < 0.17.0;
        :class:`RunTimeSettingsV0_17_0` for 0.17.0 <= ucla-roms < 0.18.0;
        :class:`RunTimeSettingsV0_18_0` for ucla-roms >= 0.18.0.

    Warns
    -----
    UserWarning
        Propagated unchanged from :func:`cstar.roms.namelist.namelist_schema_for_ref`
        when `roms_ref` isn't a release tag (branch name, commit hash, or
        unparseable), or is a release newer than
        :data:`cstar.roms.namelist.NEWEST_KNOWN_UCLA_ROMS` — the latest known
        schema is used in both cases (for a branch name or other non-release
        tag, :data:`cstar.roms.namelist.UNRELEASED_NAMELIST_SCHEMA`, which takes
        the settings of the 0.18.0 tier).
    """
    # Falsy covers "" as well as None: a hand-edited blueprint can carry
    # commit=null + branch="", and callers pass `commit or branch` — an empty
    # string must mean "no ref" (legacy), not "unparseable ref" (latest).
    if not roms_ref:
        return RunTimeSettings
    schema = namelist_schema_for_ref(roms_ref)
    # A schema that extends a registered one (the unreleased-ref schema) takes
    # that one's settings: it adds no Forge setting.
    for klass in schema.__mro__:
        if klass in _RUN_TIME_SETTINGS_BY_NAMELIST_SCHEMA:
            return _RUN_TIME_SETTINGS_BY_NAMELIST_SCHEMA[klass]
    # C-Star is installed from its main branch, so its schema registry can
    # grow a new version before forge maps it — fail with the fix, not a
    # bare KeyError.
    raise ValueError(
        f"C-Star selected namelist schema {schema.__name__} for ucla-roms "
        f"ref {roms_ref!r}, but this cstar-forge version has no matching "
        f"run-time settings model. Update cstar-forge (add the new variant "
        f"to _RUN_TIME_SETTINGS_BY_NAMELIST_SCHEMA) or pin an older "
        f"ucla-roms release."
    )


def namelist_ref_for_application(application: str, roms_ref: str | None) -> str | None:
    """The ucla-roms ref that keys Forge's namelist tier and version gates for a run
    of `application` pinned to `roms_ref`.

    Every place Forge picks a run-time settings tier, prunes version-gated
    sections or gates a check on a ucla-roms release goes through this, so a GPU
    run is checked and written in the vocabulary its model reads.

    Parameters
    ----------
    application : str
        The application the emitted blueprint runs with (``ucla_roms`` or
        ``ucla_roms_gpu``).
    roms_ref : str or None
        The ref ``code.roms`` pins. Resolve a commit hash to its release tag
        first (:func:`cstar.roms.namelist.release_ref_for_remote`) where the
        repository can be reached.

    Returns
    -------
    str or None
        For ``ucla_roms``, `roms_ref` unchanged. For ``ucla_roms_gpu``, the
        ucla-roms release whose namelist the roms-marbl-gpu ref reads, as a tag
        that keys the ucla-roms selectors (``"0.17.0"`` for roms-marbl-gpu 0.2.0).

    Warns
    -----
    UserWarning
        For ``ucla_roms_gpu``, as :func:`cstar.roms.namelist.gpu_namelist_schema_for_ref`
        (a ref that is not a release tag, or one newer than C-Star knows).

    Raises
    ------
    ValueError
        For ``ucla_roms_gpu``, a roms-marbl-gpu release that reads ``cppdefs.opt``
        (v0.1.3-beta): Forge emits ``ucla_roms_gpu`` blueprints for roms-marbl-gpu
        0.2.0 and later only. Also as :func:`cstar.roms.namelist.gpu_namelist_schema_for_ref`,
        for a release older than C-Star supports.
    """
    # Deferred: the GPU application package imports the ucla_roms models, which
    # this module's light importers do not need.
    from cstar.applications.ucla_roms_gpu.models import APP_NAME as GPU_APP_NAME

    if application != GPU_APP_NAME:
        return roms_ref
    schema = gpu_namelist_schema_for_ref(roms_ref)
    if schema.reads_cppdefs_opt:
        raise ValueError(
            f"Forge emits {GPU_APP_NAME} blueprints for roms-marbl-gpu 0.2.0 and "
            f"later, which read the ucla-roms 0.17.0 namelist; code.roms pins "
            f"{roms_ref!r}, which reads cppdefs.opt. Pin roms-marbl-gpu 0.2.0 or "
            f"later."
        )
    return format_roms_version(namelist_schema_release(schema))


# Canonical forcing order -> frcfiles (matches write_roms_namelist).
_FORCING_ORDER = (
    "surface_forcing_path",
    "surface_forcing_bgc_path",
    "boundary_forcing_path",
    "boundary_forcing_bgc_path",
    "tidal_forcing_path",
    "river_path",
)

# The two *_bgc_path fields hold a list (one path per bgc source in that
# category) rather than a single scalar path -- see ForcingCfg.
_FORCING_LIST_KEYS = frozenset(
    {"surface_forcing_bgc_path", "boundary_forcing_bgc_path"}
)

# Forge settings section -> the RomsNamelistBase group its section dump becomes,
# field for field (the ``serialization_alias`` on each renamed field supplies the
# namelist key). build_namelist builds every one of these groups from this
# table. A section whose group was renamed between ucla-roms releases lists each
# name; the namelist schema of the tier carries at most one of them. A section
# whose group the tier retired (lin_rho_eos, sss_correction, ...) names the old
# group, and :func:`_namelist_name` moves each key.
_ONE_TO_ONE_GROUPS: dict[str, tuple[str, ...]] = {
    "time_stepping": ("time_stepping",),
    "reference_date_settings": ("reference_date_settings",),
    "grid": ("grid_settings",),
    "s_coord": ("s_coord",),
    "param": ("param_settings",),
    "initial": ("initial_conditions",),
    "river_frc": ("river_frc_settings",),
    "tides": ("tidal_frc_settings",),
    "ocean_vars": ("basic_output_settings",),
    "ts_output": ("ts_output_settings",),
    "frc_output": ("frc_output_settings",),
    "extract_data": ("extract_data_settings",),
    "sponge_tune": ("sponge_tune_settings",),
    "calc_pflx": ("calc_pflx_settings",),
    "zslice": ("zslice_settings",),
    "bgc": ("bgc_settings",),
    "marbl_bgc": ("marbl_biogeochemistry_settings",),
    "cdr_frc": ("cdr_frc_settings",),
    "cdr_output": ("cdr_output_settings",),
    "upscale_output": ("upscale_settings",),
    "lin_rho_eos": ("lin_rho_eos_settings",),
    "bottom_drag": ("bottom_drag_settings",),
    "sss_correction": ("sss_correction",),
    "sst_correction": ("sst_correction",),
    "dic_alk_correction": ("dic_alk_correction",),
    "implicit_fs": ("implicit_fs",),
    "tracer_advection": ("tracer_advection_settings",),
    "diagnostics": ("diagnostics_settings",),
    "stdout_diag": ("stdout_diag_settings",),
    "random_output": ("random_output_settings",),
    "surf_flux": ("surf_flx_output_settings",),
    "pipe_frc": ("pipe_frc_settings",),
    "particles": ("particles_settings",),
    "v_sponge": ("v_sponge_settings",),
    "pio_settings": ("pio_settings",),
    "cdr_lite": ("cdr_lite_settings",),
    # &CDR_TRACER_OUTPUT_SETTINGS on 0.7/0.8, &CDR_LITE_OUTPUT_SETTINGS on 0.9+.
    "cdr_lite_output": ("cdr_lite_output_settings", "cdr_tracer_output_settings"),
    "cdr_gas_exch_output": ("cdr_gas_exch_output_settings",),
}

# The sections build_namelist transforms structurally (regroup, cross-section
# read, scalar wrap) rather than dumping 1:1, and the group each one's fields
# land in. _STRUCTURAL_FIELDS overrides the few fields that land elsewhere or
# under a computed key; the rest keep their aliased name.
_STRUCTURAL_GROUPS: dict[str, str] = {
    "title": "simulation_name_settings",
    "output_root_name": "simulation_name_settings",
    "forcing": "forcing_files",
    "tracer_diff2": "tracer_diff2",
    "vertical_mixing": "vertical_mixing_settings",
    "lateral_visc": "lateral_visc_settings",
    "blk_frc": "surf_frc_settings",
    "flux_frc": "surf_frc_settings",
    "gamma2": "gamma2_settings",
    "ubind": "ubind_settings",
}
_STRUCTURAL_FIELDS: dict[tuple[str, str], tuple[str, str]] = {
    ("lateral_visc", "rho0"): ("rho0_settings", "rho0"),
    ("vertical_mixing", "akt_default"): ("vertical_mixing_settings", "akt_bak"),
    ("tracer_diff2", "tnu2_default"): ("tracer_diff2", "tnu2"),
    **{("forcing", k): ("forcing_files", "frcfiles") for k in _FORCING_ORDER},
}


# Forge writes the namelist names of the oldest tier that has a setting (its
# vocabulary stays the same on every tier). A tier that moved or renamed one
# says so in its schema's ``retired_names``, which :func:`_namelist_name` reads;
# this module keeps no second list of the moves. A switch that became a value of
# another key (``RetiredName.new_value``) is a flag: see :func:`_mode_flags`.

# The ucla-roms >= 0.17.0 namelist replaces cppdefs.opt, so Forge's ``cppdefs``
# section (its compile-time-feature vocabulary, unchanged on every tier) is
# translated into namelist keys: cppdefs key -> (namelist group, key). After
# ``Tools-Roms/convert_cppdefs.py`` in ucla-roms, whose SWITCHES/MARBL_SWITCHES
# tables name each pair: a key defined in cppdefs.opt writes ``.true.`` and an
# absent one ``.false.``, which is how the template read ``cppdefs`` too. The
# obc_* sides are always written: the Fortran default is open, so an omitted
# side would run open. MARBL and ParallelIO are also ``make`` options, which
# C-Star's build passes from the same blueprint fields. The targets are the
# names of the older tiers; :func:`_namelist_name` moves them to where the tier
# keeps them (``sal_restore`` to ``surface_restoring_settings.restore_sss``).
_CPPDEFS_TO_NAMELIST: dict[str, tuple[str, str]] = {
    "obc_east": ("open_boundary_settings", "obc_east"),
    "obc_west": ("open_boundary_settings", "obc_west"),
    "obc_north": ("open_boundary_settings", "obc_north"),
    "obc_south": ("open_boundary_settings", "obc_south"),
    "auto_tiling": ("param_settings", "mpi_masking"),
    "marbl": ("marbl_biogeochemistry_settings", "use_marbl"),
    "nhy_forcing": ("bgc_settings", "use_nhy_forcing"),
    "nox_forcing": ("bgc_settings", "use_nox_forcing"),
    "co2_tvarying": ("bgc_settings", "use_xco2air_forcing"),
    "sal_restore": ("surf_frc_settings", "sflx_corr"),
    "upstream_ts_land_curv": ("numerics_settings", "upstream_ts_land_curv"),
    "parabolic_splines": ("numerics_settings", "parabolic_splines"),
}

# cppdefs keys that gated a namelist switch Forge writes from its own section
# (convert_cppdefs.py "Partner" keys): off forces the switch(es) off, on keeps
# the section's own value. See :func:`_cppdefs_namelist_values`.
_CPPDEFS_PARTNERS: frozenset[str] = frozenset({"diagnostics", "sponge_tune"})

# cppdefs keys with no namelist effect: another setting already switches the
# feature, which is what the namelist reads.
#   tides:       TIDAL_FRC_SETTINGS' bry_tides/pot_tides switch tides on.
#   cdr_forcing: cdr_frc.cdr_source is the switch. The template defined
#                CDR_FORCING when cdr_forcing or cdr_frc.cdr_source, so
#                cdr_source stands.
#   cdr_lite:    the CDR-lite tracer counts (nt_cdr_oae/nt_cdr_dor) switch it;
#                Forge already refuses counts without cdr_lite from 0.9.0.
#   do_upscale:  upscale_output.do_upscale is the switch (not a real cpp key).
#   use_pio:     the build decides (``make PIO=yes``, from partitioning.use_pio);
#                the namelist has no parallel_io.
_CPPDEFS_NO_NAMELIST_EFFECT: frozenset[str] = frozenset(
    {"tides", "cdr_forcing", "cdr_lite", "do_upscale", "use_pio"}
)


def _namelist_name(
    namelist_cls: type[RomsNamelistBase], group: str, key: str
) -> tuple[str, str] | None:
    """``(group, key)`` as ``namelist_cls`` names it, or ``None`` when it no
    longer exists.

    ``(group, key)`` itself when the schema has that group and key. Otherwise the
    move its ``retired_names`` records for the key, or for the whole group (whose
    keys keep their names unless the entry gives one); ``None`` when the entry
    has no replacement. A name the schema does not know and does not list
    is returned as given, for the group's constructor to refuse.
    """
    info = namelist_cls.model_fields.get(group)
    if info is not None and key in info.annotation.model_fields:  # type: ignore[union-attr]
        return group, key
    moved = namelist_cls.retired_names.get(
        (group, key)
    ) or namelist_cls.retired_names.get((group, None))
    if moved is None:
        return group, key
    if moved.new_group is None:
        return None
    return moved.new_group, moved.new_key or key


class _ModeFlag(NamedTuple):
    """A Forge switch that a tier took into a value of one namelist key."""

    field: str
    """The Forge settings field."""
    target: tuple[str, str]
    """The ``(group, key)`` that takes the value."""
    value: str
    """What the key is set to when the switch is on."""


def _mode_flags(
    namelist_cls: type[RomsNamelistBase], section: str, cfg_cls: type[BaseModel]
) -> dict[str, _ModeFlag]:
    """The switches of ``section`` that ``namelist_cls`` folded into one key, by the
    namelist name each has on an older tier (empty when the tier keeps them).
    """
    group = _one_to_one_group(namelist_cls, section)
    flags = {}
    for field, info in cfg_cls.model_fields.items():
        key = info.serialization_alias or field
        target = _namelist_name(namelist_cls, group, key)
        entry = namelist_cls.retired_entry(group, key)
        if (
            target is not None
            and target != (group, key)
            and entry is not None
            and entry.new_value is not None
        ):
            flags[key] = _ModeFlag(field, target, entry.new_value)
    return flags


def _several_flags_problem(
    section: str,
    namelist_cls: type[RomsNamelistBase],
    target: tuple[str, str],
    on: Sequence[str],
) -> str:
    """The refusal for more than one switch of ``section`` being on, where
    ``namelist_cls`` takes one key (``target``) for them.
    """
    return (
        f"{section}: more than one of {', '.join(on)} is on, but "
        f"{namelist_cls.__name__} takes one ({target[1]}): turn off the others "
        f"(e.g. {on[-1]}: false)"
    )


def _cppdefs_namelist_values(
    cppdefs: Mapping[str, Any],
    namelist_cls: type[RomsNamelistBase],
    *,
    ub_tune: bool,
) -> dict[str, dict[str, bool]]:
    """The namelist values a ``cppdefs`` section sets on a tier without
    ``cppdefs.opt``: ``{group: {key: value}}`` from :data:`_CPPDEFS_TO_NAMELIST`
    (an absent key is off, each at the name ``namelist_cls`` gives it) and
    :data:`_CPPDEFS_PARTNERS`; `ub_tune` is the ``sponge_tune`` section's own
    ``ub_tune``.
    """
    values: dict[str, dict[str, bool]] = {}
    for cpp_key, (group, key) in _CPPDEFS_TO_NAMELIST.items():
        if (target := _namelist_name(namelist_cls, group, key)) is not None:
            values.setdefault(target[0], {})[target[1]] = _flag_requested(
                cppdefs.get(cpp_key)
            )
    if not _flag_requested(cppdefs.get("diagnostics")):
        values["diagnostics_settings"] = {"diag_uv": False, "diag_trc": False}
    if (
        target := _namelist_name(namelist_cls, "sponge_tune_settings", "ub_tune")
    ) is not None:
        values[target[0]] = {
            target[1]: ub_tune and _flag_requested(cppdefs.get("sponge_tune"))
        }
    return values


def namelist_schema_for(
    settings_cls: type[_RunTimeSettingsCommon],
) -> type[RomsNamelistBase]:
    """The namelist schema :func:`build_namelist` writes for ``settings_cls``."""
    return _NAMELIST_SCHEMA_BY_RUN_TIME_SETTINGS[settings_cls]


def _one_to_one_group(namelist_cls: type[RomsNamelistBase], section: str) -> str:
    """The name ``namelist_cls`` gives the 1:1 group for ``section``: the listed
    one it has, else the first (a group the tier retired, whose keys
    :func:`_namelist_name` moves one by one).
    """
    groups = _ONE_TO_ONE_GROUPS[section]
    return next((g for g in groups if g in namelist_cls.model_fields), groups[0])


def namelist_field_for(
    settings_cls: type[_RunTimeSettingsCommon], section: str, field: str
) -> tuple[str, str] | None:
    """Forge settings ``section``/``field`` -> the ``(group, key)`` it is
    written to in ``settings_cls``'s namelist schema: the ``RomsNamelistBase``
    group field name and the real Fortran namelist key. A scalar section
    (``gamma2``) passes its own name as ``field``.

    Returns ``None`` for anything that is not a namelist field of this tier:
    sections ``settings_cls`` lacks (``cppdefs`` and the other non-namelist
    sections of the settings dict, version-gated sections of other tiers) and
    keys its Cfg class does not type, and for a key the tier retired with no
    replacement.
    """
    section_info = settings_cls.model_fields.get(section)
    if section_info is None:
        return None
    namelist_cls = namelist_schema_for(settings_cls)
    if (section, field) in _STRUCTURAL_FIELDS:
        return _namelist_name(namelist_cls, *_STRUCTURAL_FIELDS[(section, field)])
    if section in _STRUCTURAL_GROUPS:
        group = _STRUCTURAL_GROUPS[section]
    else:
        group = _one_to_one_group(namelist_cls, section)
    cfg_fields = getattr(section_info.annotation, "model_fields", None)
    if cfg_fields is None:  # a scalar section (gamma2, ubind)
        return _namelist_name(namelist_cls, group, field)
    info = cfg_fields.get(field)
    if info is None:
        return None
    return _namelist_name(namelist_cls, group, info.serialization_alias or field)


def build_namelist(
    rt: _RunTimeSettingsCommon,
    n_tracers: int,
    cppdefs: Mapping[str, Any] | None = None,
) -> RomsNamelistBase:
    """The settings -> namelist transform.

    Most groups map 1:1 from a settings section via ``model_dump(by_alias=True)``
    — the ``serialization_alias`` on each renamed settings field supplies the
    namelist name (every rename, ``casename`` -> ``title`` and ``akv`` ->
    ``akv_bak`` included), and case-only keys were lowercased in both
    vocabularies. The only explicit logic left is genuinely structural: the
    title/output-root regroup (two sections merged into one group), the frcfiles
    assembly, the scalar -> per-tracer-array expansion (``tnu2_default``,
    ``akt_default``), and the cross-section read of ``rho0`` from
    ``lateral_visc``. ``exclude=`` drops the fields those transforms handle
    instead of the section's own dump.

    ``rt``'s concrete type (:class:`RunTimeSettings` or one of its versioned
    variants) selects the namelist schema (:func:`namelist_schema_for`), and
    each 1:1 group is built as the class that schema types it with -- so the
    tier's ``param_settings``/``basic_output_settings``/``particles_settings``
    variant is picked up without a branch. A section is dumped 1:1 per
    :data:`_ONE_TO_ONE_GROUPS` when ``rt`` carries it, so the sections a tier
    adds (``pio_settings``, ``cdr_lite``, ``cdr_lite_output``, ``implicit_fs``,
    ``cdr_gas_exch_output``) only reach the namelist schemas that accept them;
    ``cdr_lite_output`` is written as ``&CDR_TRACER_OUTPUT_SETTINGS`` on the
    0.7/0.8 schema and ``&CDR_LITE_OUTPUT_SETTINGS`` on 0.9+.

    ``cppdefs`` is Forge's ``cppdefs`` section. A schema that reads
    ``cppdefs.opt`` (:attr:`RomsNamelistBase.reads_cppdefs_opt`) ignores it; one
    that does not takes every former CPP key from the namelist, so
    :func:`_cppdefs_namelist_values` translates the section into the keys it
    names and ``None`` is refused there (it would silently close every open
    boundary). Every group and key is written at the name the schema gives it
    (:func:`_namelist_name`, from its ``retired_names``), so settings that land in
    one group are merged; Forge's three ``cdr_frc`` flags become the one
    ``cdr_forcing_type`` (a ``ValueError`` when more than one is on).
    """
    namelist_cls = namelist_schema_for(type(rt))
    if namelist_cls.reads_cppdefs_opt:
        overrides: dict[str, dict[str, bool]] = {}
    elif cppdefs is None:
        raise ValueError(
            f"{namelist_cls.__name__} takes the cppdefs settings in the namelist: "
            f"pass the cppdefs section to build_namelist."
        )
    else:
        overrides = _cppdefs_namelist_values(
            cppdefs, namelist_cls, ub_tune=rt.sponge_tune.ub_tune
        )

    # Every value, by the group and key the tier names it; two settings that
    # land in one group (rho0 and the linear-EOS coefficients) are built together.
    fields: dict[str, dict[str, Any]] = {}

    def put(group: str, key: str, value: Any) -> None:
        if (target := _namelist_name(namelist_cls, group, key)) is not None:
            fields.setdefault(target[0], {})[target[1]] = value

    def grp(section) -> dict:
        return section.model_dump(by_alias=True)

    # A *_bgc_path field is a list (one path per bgc source); every other
    # forcing field is a single optional scalar path. ROMS scans all listed
    # frcfiles for whichever variables it needs, so order doesn't matter to it --
    # sorting each bgc list keeps this deterministic regardless of the order bgc
    # sources happened to be generated in.
    frc: list[str] = []
    for k in _FORCING_ORDER:
        v = getattr(rt.forcing, k)
        if k in _FORCING_LIST_KEYS:
            frc.extend(sorted(v))
        elif v is not None:
            frc.append(v)

    # ---- structural transforms (regroup / computed / cross-section) ----
    for key, value in {**grp(rt.output_root_name), **grp(rt.title)}.items():  # regroup
        put("simulation_name_settings", key, value)
    put("forcing_files", "frcfiles", frc)  # 6 *_path -> frcfiles list
    put("tracer_diff2", "tnu2", [rt.tracer_diff2.tnu2_default] * n_tracers)
    for key, value in rt.vertical_mixing.model_dump(
        by_alias=True, exclude={"akt_default"}
    ).items():
        put("vertical_mixing_settings", key, value)
    put(
        "vertical_mixing_settings",
        "akt_bak",
        [rt.vertical_mixing.akt_default] * n_tracers,
    )
    put("rho0_settings", "rho0", rt.lateral_visc.rho0)  # cross-section
    put("gamma2_settings", "gamma2", rt.gamma2)
    put("ubind_settings", "ubind", rt.ubind)
    for key, value in rt.lateral_visc.model_dump(
        by_alias=True, exclude={"rho0"}
    ).items():
        put("lateral_visc_settings", key, value)
    for key, value in {**grp(rt.blk_frc), **grp(rt.flux_frc)}.items():
        put("surf_frc_settings", key, value)
    # ---- 1:1 groups (aliases handle the renames) ----
    for section in _ONE_TO_ONE_GROUPS:
        if section not in type(rt).model_fields:
            continue
        group = _one_to_one_group(namelist_cls, section)
        section_obj = getattr(rt, section)
        flags = _mode_flags(namelist_cls, section, type(section_obj))
        on: dict[tuple[str, str], list[str]] = {}
        for key, value in grp(section_obj).items():
            if (flag := flags.get(key)) is None:
                put(group, key, value)
                continue
            on.setdefault(flag.target, [])
            if value:
                on[flag.target].append(flag.field)
        for target, fields_on in on.items():
            if len(fields_on) > 1:
                raise ValueError(
                    _several_flags_problem(section, namelist_cls, target, fields_on)
                )
            value = next((f.value for f in flags.values() if f.field in fields_on), "")
            put(*target, value)
    # The cppdefs values are already at the tier's names and win over the sections.
    for group, values in overrides.items():
        fields.setdefault(group, {}).update(values)
    return namelist_cls(
        **{
            group: namelist_cls.model_fields[group].annotation(**values)  # type: ignore[misc,operator]
            for group, values in fields.items()
        }
    )


def _several_flags_problems(
    settings: Mapping[str, Any], settings_cls: type[_RunTimeSettingsCommon]
) -> list[str]:
    """One :func:`_several_flags_problem` for each group of switches that the tier
    takes as one key and ``settings`` turns more than one of on.
    """
    namelist_cls = namelist_schema_for(settings_cls)
    problems: list[str] = []
    for section in _ONE_TO_ONE_GROUPS:
        info = settings_cls.model_fields.get(section)
        values = settings.get(section)
        if info is None or not isinstance(values, dict):
            continue
        on: dict[tuple[str, str], list[str]] = {}
        for flag in _mode_flags(namelist_cls, section, info.annotation).values():  # type: ignore[arg-type]
            if values.get(flag.field):
                on.setdefault(flag.target, []).append(flag.field)
        problems.extend(
            _several_flags_problem(section, namelist_cls, target, fields_on)
            for target, fields_on in on.items()
            if len(fields_on) > 1
        )
    return problems


def settings_support_problems(
    settings: Mapping[str, Any], settings_cls: type[_RunTimeSettingsCommon]
) -> list[str]:
    """Settings a Forge build cannot honor, found before any input is generated:
    unknown keys (:func:`check_settings_keys`), pipe forcing
    (:func:`check_pipe_forcing`) and tiles with no grid points
    (:func:`check_tile_sizes`), and, on a tier that takes several switches as one
    key, more than one of them on (:func:`_several_flags_problem`). Each message
    is one list entry.
    """
    problems = []
    try:
        check_settings_keys(settings, settings_cls)
    except ValueError as exc:
        problems.append(str(exc))
    try:
        check_pipe_forcing(settings.get("pipe_frc") or {})
    except ValueError as exc:
        problems.append(str(exc))
    try:
        auto_tiling = (settings.get("cppdefs") or {}).get("auto_tiling")
        check_tile_sizes(
            settings.get("param") or {}, auto_tiling=_flag_requested(auto_tiling)
        )
    except ValueError as exc:
        problems.append(str(exc))
    problems += _several_flags_problems(settings, settings_cls)
    return problems


def check_settings_supported(
    settings: Mapping[str, Any], settings_cls: type[_RunTimeSettingsCommon]
) -> None:
    """Raise ``ValueError`` listing every :func:`settings_support_problems` entry."""
    if problems := settings_support_problems(settings, settings_cls):
        raise ValueError("\n".join(problems))


def validate_run_time_sections(
    settings: dict, roms_ref: str | None = None, *, application: str | None = None
) -> list[str]:
    """Validate the *present* run-time sections of a (possibly partial) settings dict
    against the run-time settings schema, returning a list of human-readable errors
    (empty if all good).

    Unlike ``RunTimeSettings.model_validate``, this does NOT require every section —
    it checks only the sections that are present, so it works on a ``ForgeBlueprint``'s
    flat ``model_settings`` (which omits the processing-filled sections). An unknown
    section or key, ``cppdefs`` included, is reported with the nearest valid name
    (:func:`unknown_settings_keys`), and one naming a section or key only up to case
    (``Marbl_bgc``) as a misspelling; so are a section switched on that the pinned
    release does not model (:func:`prune_version_gated_sections`) and the other
    settings a Forge build cannot honor (:func:`settings_support_problems`). Use
    it for fail-fast feedback on hand-edited / loaded configs, where the inner
    values are otherwise opaque (``model_settings`` is ``Dict[str, Any]``).

    Parameters
    ----------
    settings : dict
        The (possibly partial) run-time settings dict to validate.
    roms_ref : str or None
        The ucla-roms ref the blueprint's code is pinned to, forwarded to
        :func:`run_time_settings_for_ref` to select the schema variant.
        ``None`` (default) preserves the legacy schema.
    application : str or None
        The application the blueprint runs with (``ucla_roms_gpu``: `roms_ref` is
        the ucla-roms release its roms-marbl-gpu pin reads), whose model and
        release a refused setting is told it needs (:func:`required_release`).
        ``None``: ucla-roms.
    """
    errors: list[str] = []
    settings_cls = run_time_settings_for_ref(roms_ref)
    context = {APPLICATION_CONTEXT: application}
    fields = settings_cls.model_fields
    # A misspelled section name would be skipped below, then dropped by the
    # top-level extra="ignore" -- the same rule as within each section.
    if misspelled := _misspelled_keys(
        settings or {}, *_settings_spellings(settings_cls)
    ):
        errors.append(_misspelled_keys_message(misspelled))
    # A section only a newer tier models (implicit_fs before 0.15.0) is skipped
    # by the loop below; one whose switch asks for its feature is refused by the
    # same rule configure_build applies. A copy: pruning deletes switched-off ones.
    try:
        prune_version_gated_sections(
            dict(settings or {}), settings_cls, application=application
        )
    except ValueError as exc:
        errors.append(str(exc))
    invalid: set[str] = set()  # sections reported below; cross-checks skip them
    for key, value in (settings or {}).items():
        if key not in fields:
            continue  # not a run-time section (e.g. cppdefs) — nothing to check here
        try:
            TypeAdapter(fields[key].annotation).validate_python(value, context=context)
        except ValidationError as exc:
            invalid.add(key)
            for err in exc.errors():
                loc = ".".join(str(p) for p in (key, *err["loc"]))
                errors.append(f"{loc}: {err['msg']}")

    # Cross-section invariant: the per-section loop above validates each section
    # independently (TypeAdapter can't see across keys), so it never catches
    # output_period_rst/dt divisibility -- only checkable when both sections are
    # present (both are user-authored, not in _PROCESSING_FILLED_SECTIONS, so a
    # full blueprint's model_settings always carries them). Delegates entirely to
    # check_rst_period_divisible -- no gating logic duplicated here.
    settings = settings or {}
    if "time_stepping" in settings and "ocean_vars" in settings:
        try:
            check_rst_period_divisible(
                (settings["time_stepping"] or {}).get("dt"), settings["ocean_vars"]
            )
        except ValueError as exc:
            errors.append(str(exc))
    # The CDR-lite mode needs a new enough ucla-roms: surfaced here so a stored
    # blueprint pinned below the minimum fails before data staging/generation
    # (configure_build keeps the same check as the net).
    if bgc_mode_from_cppdefs(settings.get("cppdefs") or {}) == "cdr_lite":
        try:
            check_cdr_lite_mode_roms(roms_ref)
        except ValueError as exc:
            errors.append(str(exc))
    try:
        check_diagnostics_pio(settings.get("cppdefs") or {}, roms_ref)
    except ValueError as exc:
        errors.append(str(exc))
    # Same for BGC tracers vs MARBL (param vs cppdefs): surfaced here so a stored
    # blueprint fails before data staging/generation, not at configure_build.
    if "param" in settings and "cppdefs" in settings:
        cppdefs = settings["cppdefs"] or {}
        marbl = bool(cppdefs.get("marbl", False))
        try:
            check_bgc_tracer_count(settings["param"] or {}, bgc_mode_is_marbl=marbl)
        except ValueError as exc:
            errors.append(str(exc))
        try:
            check_marbl_only_outputs(
                settings,
                bgc_mode_is_marbl=marbl,
                cdr_lite_tracers=bgc_mode_from_cppdefs(cppdefs) == "cdr_lite",
                roms_ref=roms_ref,
            )
        except ValueError as exc:
            errors.append(str(exc))
        # And the CDR-lite sections vs MARBL/CDR tracer counts (param vs cppdefs),
        # on the sections the selected tier models only: one it lacks is reported
        # by prune_version_gated_sections (above), not advised on here with
        # 0.9-specific wording.
        keep = (*fields, "param", "cppdefs")
        modeled = {k: v for k, v in settings.items() if k in keep}
        try:
            check_cdr_output_sections(
                modeled, bgc_mode_is_marbl=marbl, settings_cls=settings_cls
            )
        except ValueError as exc:
            errors.append(str(exc))
        try:
            check_cdr_lite_sections(
                modeled,
                bgc_mode=bgc_mode_from_cppdefs(cppdefs),
                settings_cls=settings_cls,
            )
        except ValueError as exc:
            errors.append(str(exc))
    # Same for constant iron and the tendency filter vs MARBL (marbl_bgc vs cppdefs).
    if "marbl_bgc" in settings and "cppdefs" in settings:
        try:
            check_marbl_bgc_needs_marbl(
                settings["marbl_bgc"] or {},
                bgc_mode_is_marbl=bool((settings["cppdefs"] or {}).get("marbl", False)),
            )
        except ValueError as exc:
            errors.append(str(exc))
    # And the spline switch, which a tier with tracer_advection refuses: keyed on
    # the tier, so a blueprint carried over without the section is caught too.
    try:
        check_parabolic_splines(
            settings.get("cppdefs") or {}, settings_cls=settings_cls
        )
    except ValueError as exc:
        errors.append(str(exc))
    # And tracer advection vs the settings ROMS stops on it with (cppdefs, param,
    # diagnostics, upscale_output): each is read when present, so a partial dict
    # checks what it carries. A tier without the section skips it, and so does an
    # invalid section, which the loop above has reported.
    if (
        "tracer_advection" in settings
        and "tracer_advection" in fields
        and "tracer_advection" not in invalid
    ):
        try:
            check_tracer_advection(settings)
        except ValueError as exc:
            errors.append(str(exc))
    # And the restoring-flux output vs the restoring terms (surf_flux vs cppdefs).
    if "surf_flux" in settings and "cppdefs" in settings:
        try:
            check_restoring_flux_output(
                settings["surf_flux"] or {},
                sal_restore=bool((settings["cppdefs"] or {}).get("sal_restore", False)),
                settings_cls=settings_cls,
            )
        except ValueError as exc:
            errors.append(str(exc))
    # And the averaged MARBL streams vs the MARBL timestep (output sections vs
    # marbl_bgc, time_stepping and cppdefs), which ucla-roms >= 0.13.0 checks at
    # startup: surfaced here so a stored blueprint fails before generation.
    if "cppdefs" in settings:
        try:
            check_marbl_step_averages(
                settings, settings_cls=settings_cls, roms_ref=roms_ref
            )
        except NamelistConsistencyError as exc:
            errors.append(str(exc))
        except ValidationError:
            pass  # a malformed section is already reported by the loop above
    # And the output periods and MARBL step vs dt; its warnings are the resolver's.
    try:
        check_output_cadence(settings, settings_cls=settings_cls)
    except NamelistConsistencyError as exc:
        errors.append(str(exc))
    except ValidationError:
        pass  # a malformed section is already reported by the loop above
    errors += settings_support_problems(settings, settings_cls)
    return errors


# The forge settings sections check_output_streams_divide_rst reads (the output
# streams). Each is translated through the pinned tier's own Cfg class (its
# ``serialization_alias`` renames) into the group build_namelist writes it to
# (:data:`_ONE_TO_ONE_GROUPS`), so a section whose Cfg or group varies by
# ucla-roms release needs nothing here. ``ocean_vars``/``upscale_output`` need no
# aliasing at all -- their forge field names already ARE the real Fortran
# namelist keys -- but are still routed through their Cfg class so a malformed
# section raises loudly rather than silently mismatching field names.
_PRECHECK_SECTIONS: tuple[str, ...] = (
    "ocean_vars",
    "frc_output",
    "random_output",
    "zslice",
    "surf_flux",
    "particles",
    "sponge_tune",
    "diagnostics",
    "cdr_output",
    "cdr_lite_output",
    "cdr_gas_exch_output",
    "upscale_output",
    "bgc",
    "extract_data",
)


GPU_PRECHECK_SECTIONS: tuple[str, ...] = (
    "param",
    "diagnostics",
    "particles",
    "zslice",
    "pipe_frc",
    "frc_output",
    "surf_flux",
    "river_frc",
    "tides",
    "ocean_vars",
    "cdr_output",
    "cdr_gas_exch_output",
    "cdr_lite_output",
    "bgc",
    "marbl_bgc",
    "tracer_advection",
)
"""The Forge sections whose canonical groups the roms-marbl-gpu guard reads
(:func:`cstar.roms.precheck.check_gpu_features`) and that Forge can fill before any
input is generated. Each is the 1:1 section of a group the guard's switches and
value stops name: ``param`` (``&param_settings``), ``diagnostics``, ``particles``,
``zslice``, ``pipe_frc``, ``frc_output``, ``surf_flux`` (``&surf_flx_output_settings``),
``river_frc``, ``tides`` (``&tidal_frc_settings``), ``ocean_vars``
(``&basic_output_settings``), the three CDR output streams, and ``bgc`` and
``marbl_bgc`` (``&bgc_settings``, ``&marbl_biogeochemistry_settings``), and, for
the 0.3.1 guard, ``tracer_advection``; a tier before 0.18.0 has no such stops. The ``cppdefs`` section supplies the rest through ``canonical_output_sections_for_precheck(cppdefs=)``:
``use_marbl``, the ``numerics_settings`` ``parabolic_splines`` and the
``diagnostics_settings`` partner rule. Groups the guard reads that Forge
completes only later (``grid_settings``, ``initial_conditions``), or builds from
no settings section (``numerics_settings`` otherwise, ``vertical_mixing_settings``'
scheme keys, ``eos_settings``, ``boundary_settings`` beyond the open sides,
``surface_restoring_settings``, ``extract_data_settings``), are left to the check
:meth:`ForgeExecutor.configure_build` makes on the whole namelist."""


def check_gpu_settings(
    settings: dict[str, Any],
    settings_cls: type[_RunTimeSettingsCommon],
    roms_ref: str | None,
) -> None:
    """Raise ``NamelistConsistencyError`` for a switch or value roms-marbl-gpu stops
    on (Rule F, :func:`cstar.roms.precheck.check_gpu_features`) in the Forge
    ``settings``: the canonical groups of :data:`GPU_PRECHECK_SECTIONS` and of the
    ``cppdefs`` section. The resolver and the stored-blueprint check
    (``blueprint_problems``) both call this, before any input is generated.

    Parameters
    ----------
    settings : dict
        Run-time settings with a ``cppdefs`` section.
    settings_cls : type
        The run-time settings tier of the effective ref.
    roms_ref : str or None
        The roms-marbl-gpu ref ``code.roms`` pins, which selects the guard.
    """
    # Deferred, as in namelist_ref_for_application.
    from cstar.applications.ucla_roms_gpu.models import APP_NAME as GPU_APP_NAME

    canonical = canonical_output_sections_for_precheck(
        settings,
        settings_cls,
        sections=GPU_PRECHECK_SECTIONS,
        cppdefs=settings["cppdefs"],
        application=GPU_APP_NAME,
    )
    with warnings.catch_warnings():
        # The ref was probed once already (namelist_ref_for_application).
        warnings.simplefilter("ignore", UserWarning)
        schema = gpu_namelist_schema_for_ref(roms_ref)
    check_gpu_features(canonical, schema)


def canonical_output_sections_for_precheck(
    settings: dict[str, Any],
    settings_cls: type[_RunTimeSettingsCommon],
    *,
    sections: Sequence[str] = _PRECHECK_SECTIONS,
    cppdefs: Mapping[str, Any] | None = None,
    application: str | None = None,
) -> dict[str, Any]:
    """Translate the output-stream-relevant sections of a forge run-time
    settings dict into C-Star's canonical namelist vocabulary (RomsNamelistBase
    group field name -> its aliased field dict), for
    :func:`cstar.roms.precheck.check_output_streams_divide_rst` (or this
    module's guarded shim of the same name).

    Deliberately narrower than a full ``RunTimeSettings.model_validate`` +
    :func:`build_namelist`: at resolve time (``build_forge_blueprint``), the
    settings dict is missing the processing-filled sections (``title``/
    ``grid``/``initial``/``forcing``/``s_coord``/``output_root_name``, plus
    ``reference_date_settings`` -- all populated later, at
    ``generate_inputs()``/executor time), so a full run-time-settings
    validation can't succeed yet. None of those sections affect any
    output-stream field, so this only validates+aliases the sections the
    checker actually reads (`sections`, :data:`_PRECHECK_SECTIONS` by default), each through the Cfg
    class and into the group of ``settings_cls``, the tier of the pinned
    ucla-roms release. A section absent from ``settings`` or from that tier is
    simply omitted from the result -- the checker already treats an absent
    section as "skip that stream".

    Always includes ``extract_data`` (the nesting `extract` stream) when
    present in ``settings`` -- it's unconditionally fully populated by
    ``_EXTRACT_DATA_DEFAULT`` before the resolver reaches this call, so
    including it here never trips ``ExtractDataCfg.model_validate`` on a
    missing-required-field it wouldn't otherwise hit. A caller that wants a
    more actionable message for that stream specifically (naming the
    authoring-time knob that produced it) can catch
    ``NamelistConsistencyError`` and check ``exc.section ==
    "extract_data_settings"``.

    `cppdefs`, when given, is Forge's ``cppdefs`` section: on a tier that takes
    the former CPP keys from the namelist, its translation
    (:func:`_cppdefs_namelist_values`) is laid over the result, as
    :func:`build_namelist` lays it over the whole namelist. A tier that reads
    ``cppdefs.opt`` ignores it.

    `application` words a section's release-gate refusal
    (:data:`APPLICATION_CONTEXT`).
    """
    namelist_cls = namelist_schema_for(settings_cls)
    out: dict[str, Any] = {}
    for section_name in sections:
        info = settings_cls.model_fields.get(section_name)
        section = settings.get(section_name)
        if info is None or section is None:
            continue
        cfg_cls = cast("type[_SettingsSection]", info.annotation)
        group = _one_to_one_group(namelist_cls, section_name)
        dumped = cfg_cls.model_validate(
            section, context={APPLICATION_CONTEXT: application}
        ).model_dump(by_alias=True)
        for key, value in dumped.items():
            if (target := _namelist_name(namelist_cls, group, key)) is not None:
                out.setdefault(target[0], {})[target[1]] = value
    if cppdefs is not None and not namelist_cls.reads_cppdefs_opt:
        ub_tune = bool((settings.get("sponge_tune") or {}).get("ub_tune"))
        for group, values in _cppdefs_namelist_values(
            cppdefs, namelist_cls, ub_tune=ub_tune
        ).items():
            out.setdefault(group, {}).update(values)
    return out
