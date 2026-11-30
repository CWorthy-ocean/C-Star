"""The single home for C-Star's ROMS namelist-consistency rules -- Python
mirrors of checks ucla-roms itself enforces (or, for
:func:`check_restart_period_divisible_by_dt`, a stricter convention C-Star
layers on top), reproduced here so callers can fail fast at blueprint-
authoring time or when a user overrides run-time settings directly, instead
of waiting for the run to abort.

Rule A -- :func:`check_output_streams_divide_rst` mirrors ucla-roms'
``src/precheck.F90::do_precheck``/``check_output_divides_rst``: ucla-roms >=
0.5.0 aborts at startup if any *enabled* output stream's file-rollover
frequency (``nrpf * output_period``) is not positive, or does not evenly
divide ``output_period_rst`` -- writing a restart mid-file would otherwise
leave a partial output file. The whole check is gated on
``basic_output_settings.wrt_file_rst``; six of the per-stream groups are
further gated on a ucla-roms compile-time cppdef (``DIAGNOSTICS``, and the
five MARBL/BGC-diagnostics groups: ``cdr``, the 0.7/0.8-only ``cdrtrc``,
``cdrgas``, ``upscale``, and ``bgc``). ucla-roms >= 0.9.0 compiles its
replacement for ``cdrtrc`` (``&CDR_LITE_OUTPUT_SETTINGS``) unconditionally, so
it has a second, unguarded ``cdrtrc`` row. ucla-roms >= 0.13.0 writes, and so
checks, the surface-flux file for any of its four switches, not only
``wrt_smflx``/``wrt_stflx``, so ``sflx`` has one row per schema range.
:func:`applies_to` owns the ">= 0.5.0" schema gate.

Rule B -- :func:`check_restart_period_divisible_by_dt` is not a ucla-roms
abort (ucla-roms' restart trigger is a running-clock threshold, not a
step-count division -- a non-multiple period just drifts the actual restart
time by up to one ``dt``); it is a reproducibility convention, ungated by
schema version.

Rule C -- :func:`check_averages_end_on_marbl_step` mirrors ucla-roms >= 0.13.0's
``check_avg_ends_on_marbl_step`` (``src/precheck.F90``, PR #400): the averaged
``_cdr`` and ``_bgc_dia_avg`` streams must average over whole MARBL timesteps.
Forge gates it on the pinned release with
:func:`averages_end_on_marbl_step_applies_to`, so that an unresolved commit hash,
which selects the newest schema, is not checked; the ``ucla_roms`` path, which has
resolved the schema, gates on it with
:func:`averages_end_on_marbl_step_applies_to_schema`.

Rule D -- :func:`check_file_name_lengths` mirrors ucla-roms' fixed-size file-name
buffers (``max_name_size = 256`` in ``src/param.F90``): ucla-roms >= 0.13.0 aborts at
startup if ``grdname``, ``inifile``, a ``frcfiles`` entry, ``cdr_file``,
``extract_file`` or ``marbl_config_file`` fills its buffer (256 characters or more,
which it takes to be cut off), or if ``output_root_name`` or ``extract_root_name``
is longer than 220 characters (the longest output-file tail ROMS appends is 36);
earlier releases cut a longer name off silently. C-Star applies the same limits to
every release, with headroom for the rank suffix a non-PIO run appends, which
ROMS's own check does not allow for. Ungated by schema version.

Rule E -- :func:`check_forcing_file_count` mirrors ucla-roms' ``max_frc_files``
(``src/roms_read_write.F90``), the size of its ``frcfiles`` array: releases before
0.13.0 read at most 360 forcing files and stop at startup with "Cannot match
namelist object name" if the namelist lists more; 0.13.0 (PR #402) raised the
limit to 10000. :func:`max_forcing_files` picks the limit from the namelist
schema; a commit-hash pin that cannot be resolved falls back to the newest
schema, so gets the larger limit, as for Rules A and C.

Rule F -- :func:`check_gpu_features` mirrors the GPU model's start-up checks
(roms-marbl-gpu ``src/host/feature_guard.F90`` and its namelist readers): the GPU
model reads only the namelist groups it knows, so a CPU namelist that switches on a
UCLA ROMS feature it does not have (``river_analytical``, ``pipe_source``,
``do_zslice``, monthly restarts, ...) would otherwise run without that feature and
without a word, which is why the model stops instead. There are two guards, chosen
by the namelist schema's era (``schema.reads_cppdefs_opt``). Releases up to
v0.1.3-beta (the 0.11.0 vocabulary) stop on sixteen switches and only warn about
five more, which act on the CPU only with a cpp key the GPU cannot see (or only add
nesting fields to the restart); the rule warns for them too. From v0.2.0 (the
ucla-roms 0.17.0 namelist; roms-marbl-gpu ``main``, commit 19e6557) the guard has
no warnings: ``diag_uv``, ``diag_trc``, ``wrt_swflx``, ``wrt_temp_dia``,
``wrt_salt_dia`` and ``nhmg`` stop it, ``calc_pflx``, the sponge tuning and
``wrt_bgc_dia_avg`` are supported. The model's namelist readers also stop on values
the CPU model accepts (``salinity``, ``parallel_io``, ``eos``, the LMD switches, the
open-boundary schemes with an open side, ...); on ``main`` the rule mirrors those
the namelist alone decides. It applies to the ``ucla_roms_gpu`` application only,
and runs on the blueprint's namelist overrides at validation and on the composed
namelist before launch, so the run fails at the desk rather than at start-up on the
machine. A group C-Star's schema does not have (``tides_settings``) just never
matches. On a blueprint's overrides a value stop needs every value it reads, since a
missing one comes from the namelist file, which is checked again before launch.

Rule G -- :func:`check_gpu_array_sizes`: roms-marbl-gpu declares some namelist
arrays smaller than UCLA ROMS does (``frcfiles(max_frc)`` with ``max_frc = 64`` in
``src/host/frc_io.F90``, the same at v0.1.3-beta and on ``main``, where ucla-roms
0.11.0 reads 360, see Rule E). A namelist that gives more values stops the GPU
model while it reads the group. Same scope and call points as Rule F; for a GPU run it is the tighter of
the two forcing-file limits.

Rule H -- :func:`check_output_periods_divisible_by_dt` mirrors ucla-roms' start-up
checks that the history and average periods (``init_avg_arrays`` in
``src/basic_output.F90``) and the four BGC periods (``wrt_bgc_tracers`` and
``wrt_bgc_diags`` in ``src/bgc_io.F90``) are whole multiples of ``dt``; ROMS
stops otherwise. Every other periodic stream accepts any period and writes every
``ceil(period / dt)`` steps instead: :func:`output_period_drift_warnings` names
the period each of those streams really uses. Ungated by schema version (the
checks are in every release C-Star supports).

Rule I -- :func:`check_marbl_step_ceiling` mirrors
``marbldrv_configure_tracers`` (``src/marbl_driver.F90``): ROMS stops when the
MARBL step it uses (``marbl_timestep`` rounded down to a multiple of ``dt``, at
least one ``dt``) exceeds :data:`MAX_MARBL_TIMESTEP`. Ungated by schema version.

Rule K -- :func:`check_output_written_in_window`: ucla-roms writes a stream only
when its period counter elapses, at a month change (monthly restarts and monthly
averages), at start-up (history, floats, the BGC history streams and the CDR
gas-exchange bracket record) or, for the CDR gas-exchange and upscaling streams,
at the end of the run. A run in which none of these happens writes nothing, and
its compute is lost. Ungated by schema version.

All are plain functions, not Pydantic ``model_validator``s -- they must not
run on every model construction (old blueprints/tests would break), and Rules
A and C need an explicit, caller-supplied set of active cppdefs to know which
cppdef-gated groups actually apply.

All operate on C-Star's CANONICAL namelist vocabulary: a mapping (or a live
``RomsNamelistBase``) of group field name (the ``&<group>`` header in
``namelist.nml``, e.g. ``"frc_output_settings"``) to that group's real Fortran
namelist keys (e.g. ``"output_period_frc"``, ``"nrpf_frc"``) -- exactly the
shape of ``RomsNamelistBase.model_dump()`` (or an individual group's
``model_dump(by_alias=True)``, dict-assembled), or the live group instance
itself. This is deliberately NOT forge's settings-dict vocabulary (which
renames several of these via ``serialization_alias``, e.g. forge's
``frc_output.output_period`` -> ``output_period_frc``) -- a consumer with a
forge-shaped dict must first convert it (see
``cstar.applications.forge.namelist_model.build_namelist`` /
``canonical_output_sections_for_precheck``).
"""

from __future__ import annotations

import math
import warnings
from collections.abc import Callable, Iterator, Mapping
from dataclasses import dataclass
from datetime import datetime, timedelta
from typing import Any

from cstar.roms.namelist import (
    UCLA_ROMS_0_13_0,
    RomsNamelist,
    RomsNamelistBase,
    RomsNamelistV0_13_0,
    is_commit_hash,
    roms_version_from_ref,
)

AVERAGES_END_ON_MARBL_STEP_MIN_ROMS: tuple[int, int, int] = UCLA_ROMS_0_13_0
"""ucla-roms release from which ROMS checks Rule C at startup (PR #400)."""

MAX_MARBL_TIMESTEP: float = 10800.0
"""Longest MARBL step ucla-roms accepts, in seconds (Rule I). Mirrors the limit in
``marbldrv_configure_tracers`` (``src/marbl_driver.F90``)."""

MAX_NAMELIST_FILE_NAME_LENGTH: int = 250
"""Longest file name C-Star writes into a namelist key ROMS reads into a
``character(len=max_name_size)`` buffer. Mirrors ``max_name_size = 256`` in ucla-roms
``src/param.F90``, less headroom for the rank suffix a non-PIO ``PARALLEL_FILES`` run
appends, which ROMS's own check (names of 256 or more characters) misses."""

MAX_OUTPUT_ROOT_NAME_LENGTH: int = 220
"""Longest ``output_root_name`` / ``extract_root_name``. Mirrors the limit ucla-roms
>= 0.13.0 checks: ``max_name_size`` less 36, the longest tail ROMS appends."""

MAX_FORCING_FILES: int = 10000
"""Most ``frcfiles`` entries ucla-roms >= 0.13.0 reads. Mirrors
``max_frc_files = 10000`` in ucla-roms ``src/roms_read_write.F90`` (PR #402)."""

MAX_FORCING_FILES_BEFORE_0_13_0: int = 360
"""Most ``frcfiles`` entries ucla-roms before 0.13.0 reads. Mirrors
``max_frc_files = 360`` in ucla-roms ``src/roms_read_write.F90``."""

_FILE_NAME_KEYS: tuple[tuple[str, str, int], ...] = (
    ("grid_settings", "grdname", MAX_NAMELIST_FILE_NAME_LENGTH),
    ("initial_conditions", "inifile", MAX_NAMELIST_FILE_NAME_LENGTH),
    ("forcing_files", "frcfiles", MAX_NAMELIST_FILE_NAME_LENGTH),
    ("cdr_frc_settings", "cdr_file", MAX_NAMELIST_FILE_NAME_LENGTH),
    ("extract_data_settings", "extract_file", MAX_NAMELIST_FILE_NAME_LENGTH),
    (
        "marbl_biogeochemistry_settings",
        "marbl_config_file",
        MAX_NAMELIST_FILE_NAME_LENGTH,
    ),
    ("simulation_name_settings", "output_root_name", MAX_OUTPUT_ROOT_NAME_LENGTH),
    ("extract_data_settings", "extract_root_name", MAX_OUTPUT_ROOT_NAME_LENGTH),
)
"""``(group, key, longest allowed)`` for every namelist value ROMS reads into a
``max_name_size`` buffer. A key that holds several values (``frcfiles``, and the
per-child ``extract_*`` keys of ucla-roms >= 0.12.0) is checked entry by entry."""


class NamelistConsistencyError(ValueError):
    """A namelist-consistency rule in this module was violated.

    Subclasses ``ValueError`` so existing ``pytest.raises(ValueError, ...)``
    call sites (and any ``except ValueError`` caller) keep working unchanged.
    Carries the canonical location of the violation -- ``section`` (a
    ``RomsNamelistBase`` group field name) and ``keys`` (the real Fortran
    namelist key(s) within that group) -- so a consumer that edits a
    different vocabulary (e.g. Forge's settings dict) can point a user at the
    field it actually exposes, without this module knowing that vocabulary
    exists. ``rule`` names which check raised (``"output_streams_divide_rst"``,
    ``"restart_period_divisible_by_dt"``, ``"averages_end_on_marbl_step"``,
    ``"file_name_lengths"``, ``"forcing_file_count"``, ``"gpu_features"``,
    ``"gpu_array_sizes"``, ``"output_periods_divisible_by_dt"``,
    ``"marbl_step_ceiling"`` or ``"output_written_in_window"``).
    ``"file_name_lengths"`` reports every offending key in one error, so its
    ``section`` may join several group names with ``", "`` and its ``keys`` may
    span those groups; ``"gpu_features"`` and ``"gpu_array_sizes"`` also report
    every offender in one error, but their ``section`` and ``keys`` name the
    first of them only.
    """

    def __init__(
        self, message: str, *, rule: str, section: str, keys: tuple[str, ...]
    ) -> None:
        super().__init__(message)
        self.rule = rule
        self.section = section
        self.keys = keys


def applies_to(schema: type[RomsNamelistBase]) -> bool:
    """True if Rule A (:func:`check_output_streams_divide_rst`) applies to
    namelist schema ``schema``.

    ucla-roms' ``check_output_divides_rst`` (``src/precheck.F90``) was added
    in 0.5.0: ``schema`` is checked against the legacy, unversioned
    ``RomsNamelist`` (< 0.4.0), which ``RomsNamelistV0_4_0`` (< 0.5.0)
    subclasses -- every >= 0.5.0 schema (``RomsNamelistV0_5_0``,
    ``RomsNamelistV0_6_0``, ``RomsNamelistV0_7_0``, ``RomsNamelistV0_9_0``,
    ``RomsNamelistV0_11_0``, ``RomsNamelistV0_12_0``, ``RomsNamelistV0_13_0``,
    ``RomsNamelistV0_14_0``, ``RomsNamelistV0_15_0``, ``RomsNamelistV0_16_0``,
    ``RomsNamelistV0_17_0``)
    subclasses ``RomsNamelistBase`` directly (or a later version), never
    ``RomsNamelist``, so ``issubclass`` here is exactly the >= 0.5.0 gate.
    Rule B is ungated -- it is not version-specific (see the module
    docstring) -- so it has no ``applies_to`` counterpart.
    """
    return not issubclass(schema, RomsNamelist)


def averages_end_on_marbl_step_applies_to(roms_ref: str | None) -> bool:
    """True if Rule C (:func:`check_averages_end_on_marbl_step`) applies to the
    ucla-roms pin ``roms_ref``.

    That is a release tag at or above :data:`AVERAGES_END_ON_MARBL_STEP_MIN_ROMS`,
    or a branch or ``None``, which counts as the latest release, as in Forge's
    other release-gated checks. A commit hash is not checked: the rule refuses
    runs, and a hash from before 0.13.0 must not be refused for one its release
    accepts. A caller that can resolve the hash (``process_forge_blueprint``,
    ``configure_build``) passes the release tag it resolves to, as the resolver
    leaves the hash-dependent ``cdr_nz_chd`` default to them.
    """
    if is_commit_hash(roms_ref):
        return False
    version = roms_version_from_ref(roms_ref)
    return version is None or version >= AVERAGES_END_ON_MARBL_STEP_MIN_ROMS


def averages_end_on_marbl_step_applies_to_schema(
    schema: type[RomsNamelistBase],
) -> bool:
    """True if Rule C (:func:`check_averages_end_on_marbl_step`) applies to
    namelist schema ``schema``.

    The ``ucla_roms`` path gates on the schema where Forge gates on the ref
    (:func:`averages_end_on_marbl_step_applies_to`): by the time it reads the
    namelist it has resolved a commit-hash pin to a schema through the clone or
    the build record, so a hash from before 0.13.0 is not refused for a rule its
    release does not have. (Without either, a hash falls back to the newest schema
    with a warning, as it does for Rule A.) Every schema from
    ``RomsNamelistV0_13_0`` on subclasses it.
    """
    return issubclass(schema, RomsNamelistV0_13_0)


def max_forcing_files(schema: type[RomsNamelistBase]) -> int:
    """The most ``frcfiles`` entries the ucla-roms release that reads namelist
    schema ``schema`` accepts (Rule E).
    """
    if issubclass(schema, RomsNamelistV0_13_0):
        return MAX_FORCING_FILES
    return MAX_FORCING_FILES_BEFORE_0_13_0


def _section(container: Any, name: str) -> Any:
    """Read group/field ``name`` off ``container``, which is either a plain
    mapping (e.g. a ``RomsNamelistBase.model_dump()`` value, or the whole
    settings mapping itself) or a live pydantic model (a ``RomsNamelistBase``
    instance, or one of its group instances). One helper for both the
    top-level group lookup and the per-group field lookup, since both are the
    same operation: read an attribute off a dict-or-object.
    """
    if container is None:
        return None
    return (
        container.get(name)
        if isinstance(container, Mapping)
        else getattr(container, name, None)
    )


@dataclass(frozen=True)
class _StreamCheck:
    """One row of the ``do_precheck`` call list -- kept 1:1 with a line in
    ucla-roms' ``precheck.F90`` so this table stays diffable against the
    Fortran source.

    Parameters
    ----------
    label
        Stream name, matches the Fortran ``label`` argument.
    section
        ``RomsNamelistBase`` group field name (the ``&<group>`` header in
        ``namelist.nml``) the stream's fields live in.
    gate_fields
        Real Fortran namelist key(s), read off ``section``, that gate whether
        ucla-roms writes this stream at all. Combined with ``.or.`` when
        there is more than one (``sflx``: ``wrt_smflx .or. wrt_stflx`` before
        ucla-roms 0.13.0, ``do_sflx``'s four switches since;
        ``diagnostics``: ``diag_uv .or. diag_trc``).
    period_field
        Real Fortran namelist key (on ``section``) holding the stream's
        output period.
    nrpf_field
        Real Fortran namelist key (on ``section``) holding the stream's
        records-per-file.
    cppdef_guard
        Cppdef name(s) that must all be active (looked up in the ``cppdefs``
        mapping) for ucla-roms to even compile this stream's write calls.
        ``()`` for the groups with no cppdef guard.
    since, before
        For a row whose gate changed between releases: the namelist schema
        must subclass ``since`` and must not subclass ``before``. ``None``
        leaves that side open.
    monthly_field
        Real Fortran namelist key (on ``section``) that switches the stream to
        calendar-month averages, which ignore ``period_field`` (Rules H and K).
    writes_outside_period
        True if ROMS also writes the stream at start-up or at the end of the run,
        whatever its period (Rule K): history, floats and the BGC history streams
        write the initial state; the CDR gas-exchange stream writes a bracket
        record at both ends; upscaling writes its last, partial window.
    period_divides_dt
        True if ROMS stops at start-up when the enabled stream's period is not a
        whole multiple of ``dt`` (Rule H): history and averages
        (``init_avg_arrays``) and the four BGC streams (``wrt_bgc_tracers``,
        ``wrt_bgc_diags``). Every other stream writes every ``ceil(period / dt)``
        steps instead (:func:`output_period_drift_warnings`).
    divides_dt_cppdefs
        Cppdef name(s) the Rule H check needs on top of ``cppdef_guard`` to be
        compiled: ``wrt_bgc_diags`` checks the two BGC diagnostic periods only in
        a ``MARBL_DIAGS`` (or ``BEC2_DIAG``, not mirrored) build.
    """

    label: str
    section: str
    gate_fields: tuple[str, ...]
    period_field: str
    nrpf_field: str
    cppdef_guard: tuple[str, ...] = ()
    since: type[RomsNamelistBase] | None = None
    before: type[RomsNamelistBase] | None = None
    monthly_field: str | None = None
    writes_outside_period: bool = False
    period_divides_dt: bool = False
    divides_dt_cppdefs: tuple[str, ...] = ()

    def refuses_period_off_dt(self, cppdefs: Mapping[str, Any]) -> bool:
        """True if ROMS, built with ``cppdefs``, stops at start-up when this
        enabled stream's period is not a whole multiple of ``dt`` (Rule H).
        """
        return self.period_divides_dt and _cppdef_guard_satisfied(
            self.divides_dt_cppdefs, cppdefs
        )

    def applies_to(self, schema: type[RomsNamelistBase] | None) -> bool:
        """True if this row is in ``schema``'s call list; ``None`` is the newest."""
        if schema is None:
            return self.before is None
        if self.since is not None and not issubclass(schema, self.since):
            return False
        return self.before is None or not issubclass(schema, self.before)


# The `do_precheck` call list (ucla-roms `src/precheck.F90`), keyed on C-Star's
# canonical namelist vocabulary: `section` is the RomsNamelistBase group field
# name (the `&<group>` header in namelist.nml), and
# `gate_fields`/`period_field`/`nrpf_field` are the real Fortran namelist keys
# within that group. Verified against `cstar/roms/namelist.py` (the group
# classes) and `cstar/tests/unit_tests/roms/fixtures/example_namelist_v0_6_0.nml`
# / `example_namelist_v0_7_0.nml` / `example_namelist_v0_9_0.nml` (the
# `&<group>` headers). The `cdrtrc` label appears twice, once per namelist
# generation (see the two rows below); `check_output_streams_divide_rst` skips
# a section absent from the settings, so only the row matching the schema in
# use ever fires.
_STREAM_CHECKS: tuple[_StreamCheck, ...] = (
    _StreamCheck(
        "extract",
        "extract_data_settings",
        ("do_extract",),
        "output_period_extract",
        "nrpf_extract",
    ),
    _StreamCheck(
        "his",
        "basic_output_settings",
        ("wrt_file_his",),
        "output_period_his",
        "nrpf_his",
        writes_outside_period=True,
        period_divides_dt=True,
    ),
    _StreamCheck(
        "avg",
        "basic_output_settings",
        ("wrt_file_avg",),
        "output_period_avg",
        "nrpf_avg",
        period_divides_dt=True,
    ),
    _StreamCheck(
        "frc", "frc_output_settings", ("wrt_frc",), "output_period_frc", "nrpf_frc"
    ),
    _StreamCheck(
        "random",
        "random_output_settings",
        ("do_random",),
        "output_period_random",
        "nrpf_random",
    ),
    _StreamCheck(
        "zslice",
        "zslice_settings",
        ("do_zslice",),
        "output_period_zslice",
        "nrpf_zslice",
    ),
    _StreamCheck(
        "sflx",
        "surf_flx_output_settings",
        ("wrt_smflx", "wrt_stflx"),
        "output_period_sflx",
        "nrpf_sflx",
        before=RomsNamelistV0_13_0,
    ),
    # ucla-roms >= 0.13.0 (PR #407): `do_sflx`, set by any of the four switches
    _StreamCheck(
        "sflx",
        "surf_flx_output_settings",
        ("wrt_smflx", "wrt_stflx", "wrt_swflx", "wrt_rstflx"),
        "output_period_sflx",
        "nrpf_sflx",
        since=RomsNamelistV0_13_0,
    ),
    _StreamCheck(
        "particles",
        "particles_settings",
        ("floats",),
        "output_period_particles",
        "nrpf_particles",
        writes_outside_period=True,
    ),
    _StreamCheck(
        "sponge",
        "sponge_tune_settings",
        ("wrt_sponge",),
        "output_period_sponge",
        "nrpf_sponge",
    ),
    _StreamCheck(
        "diagnostics",
        "diagnostics_settings",
        ("diag_uv", "diag_trc"),
        "output_period_diag",
        "nrpf_diag",
        cppdef_guard=("diagnostics",),
    ),
    _StreamCheck(
        "cdr",
        "cdr_output_settings",
        ("do_cdr_output",),
        "output_period_cdr",
        "nrpf_cdr",
        cppdef_guard=("marbl", "marbl_diags", "cdr_forcing"),
        monthly_field="cdr_monthly_averages",
    ),
    # ucla-roms 0.7.0 - 0.8.x (`&CDR_TRACER_OUTPUT_SETTINGS`)
    _StreamCheck(
        "cdrtrc",
        "cdr_tracer_output_settings",
        ("do_cdr_tracer_output",),
        "output_period_cdr_trc",
        "nrpf_cdr_trc",
        cppdef_guard=("marbl", "cdr_forcing"),
        monthly_field="cdr_trc_monthly_averages",
    ),
    # ucla-roms >= 0.9.0 (`&CDR_LITE_OUTPUT_SETTINGS`, compiled unconditionally)
    _StreamCheck(
        "cdrtrc",
        "cdr_lite_output_settings",
        ("do_cdr_lite_output",),
        "output_period_cdr_lite",
        "nrpf_cdr_lite",
        monthly_field="cdr_lite_monthly_averages",
    ),
    _StreamCheck(
        "cdrgas",
        "cdr_gas_exch_output_settings",
        ("do_cdr_gas_exch_output",),
        "output_period_cdr_gas",
        "nrpf_cdr_gas",
        cppdef_guard=("marbl", "cdr_forcing"),
        monthly_field="cdr_gas_monthly_averages",
        writes_outside_period=True,
    ),
    _StreamCheck(
        "upscale",
        "upscale_settings",
        ("do_upscale",),
        "output_period_uscl",
        "nrpf_uscl",
        cppdef_guard=("marbl", "marbl_diags", "upscaling"),
        writes_outside_period=True,
    ),
    _StreamCheck(
        "bgc_his",
        "bgc_settings",
        ("wrt_bgc_his",),
        "output_period_bgc_his",
        "nrpf_bgc_his",
        cppdef_guard=("marbl_or_bec2",),
        writes_outside_period=True,
        period_divides_dt=True,
    ),
    _StreamCheck(
        "bgc_avg",
        "bgc_settings",
        ("wrt_bgc_avg",),
        "output_period_bgc_avg",
        "nrpf_bgc_avg",
        cppdef_guard=("marbl_or_bec2",),
        period_divides_dt=True,
    ),
    _StreamCheck(
        "bgc_his_dia",
        "bgc_settings",
        ("wrt_bgc_dia_his",),
        "output_period_bgc_his_dia",
        "nrpf_bgc_his_dia",
        cppdef_guard=("marbl_or_bec2",),
        writes_outside_period=True,
        period_divides_dt=True,
        divides_dt_cppdefs=("marbl_diags",),
    ),
    _StreamCheck(
        "bgc_avg_dia",
        "bgc_settings",
        ("wrt_bgc_dia_avg",),
        "output_period_bgc_avg_dia",
        "nrpf_bgc_avg_dia",
        cppdef_guard=("marbl_or_bec2",),
        period_divides_dt=True,
        divides_dt_cppdefs=("marbl_diags",),
    ),
)


def _cppdef_guard_satisfied(guard: tuple[str, ...], cppdefs: Mapping[str, Any]) -> bool:
    """True if every name in ``guard`` is active in ``cppdefs``.

    The synthetic name ``"marbl_or_bec2"`` stands in for the Fortran
    ``defined(MARBL) || defined(BIOLOGY_BEC2)`` guard (the four bgc_* groups);
    every other name is looked up directly (``AND``-ed together), matching the
    Fortran `#if defined X && defined Y && defined Z` guards for `cdr` and
    `upscale`. A guard name absent from ``cppdefs`` is treated as inactive.
    """
    for name in guard:
        if name == "marbl_or_bec2":
            if not (cppdefs.get("marbl", False) or cppdefs.get("biology_bec2", False)):
                return False
        elif not cppdefs.get(name, False):
            return False
    return True


def _enabled_streams(
    settings: RomsNamelistBase | Mapping[str, Any],
    cppdefs: Mapping[str, Any] | None,
    schema: type[RomsNamelistBase] | None,
) -> Iterator[tuple[_StreamCheck, Any]]:
    """Yield ``(row, group)`` for every row of :data:`_STREAM_CHECKS` that ROMS
    writes with these settings: in ``schema``'s call list (``None`` is the newest,
    or ``type(settings)`` for a live namelist), compiled in, its group present and
    its enable switch on.

    ``cppdefs`` maps cppdef name -> active; an absent name is inactive. ``None``
    means the build is not known yet, and every cppdef-gated row then counts as
    compiled in: right for a rule that must not miss a write (Rule K), wrong for
    one that refuses (pass ``{}`` there).
    """
    if schema is None and isinstance(settings, RomsNamelistBase):
        schema = type(settings)
    for check in _STREAM_CHECKS:
        if not check.applies_to(schema):
            continue
        if (
            cppdefs is not None
            and check.cppdef_guard
            and not _cppdef_guard_satisfied(check.cppdef_guard, cppdefs)
        ):
            continue
        section = _section(settings, check.section)
        if section is None:
            continue
        # A missing gate field reads as False (disabled), not "skip this
        # stream": for an .or. gate (sflx, diagnostics) one field present-and-
        # True with the other absent must still enable the stream -- `None`
        # is falsy in `any(...)`, so this gives correct OR semantics for both
        # the single-gate and two-gate rows.
        if any(_section(section, f) for f in check.gate_fields):
            yield check, section


def check_output_streams_divide_rst(
    settings: RomsNamelistBase | Mapping[str, Any],
    cppdefs: Mapping[str, Any] | None = None,
    *,
    schema: type[RomsNamelistBase] | None = None,
) -> None:
    """Raise ``NamelistConsistencyError`` if any enabled ucla-roms output
    stream's file rollover frequency (``nrpf * output_period``) would not
    evenly divide the restart period -- mirrors ucla-roms >= 0.5.0's
    ``check_output_divides_rst`` (``src/precheck.F90``), which aborts the run
    at startup otherwise.

    Parameters
    ----------
    settings
        A canonical namelist dump: either a live ``RomsNamelistBase``
        instance, or a mapping of ``RomsNamelistBase`` group field name (e.g.
        ``"basic_output_settings"``, ``"frc_output_settings"``) to that
        group, itself either a plain dict of its real Fortran namelist keys
        (e.g. ``RomsNamelistBase.model_dump()``, or a partial dict assembled
        the same way) or a live typed group instance (all forms support the
        same field lookups via :func:`_section`). Must include
        ``basic_output_settings``; every other group is read only if that
        stream applies.
    cppdefs
        Mapping of cppdef name -> whether it is active in this build (e.g.
        ``{"marbl": True, "cdr_forcing": True}``). Governs the six
        cppdef-gated groups (``diagnostics``; the five MARBL/BGC-diagnostics
        groups: ``cdr``, the 0.7/0.8 ``cdrtrc``, ``cdrgas``, ``upscale``, and
        the four ``bgc_*`` streams, gated on ``MARBL || BIOLOGY_BEC2``).
        ucla-roms >= 0.9.0's ``cdrtrc`` (``cdr_lite_output_settings``) is
        unguarded. ``None``/absent names are treated as
        inactive, so a caller that doesn't build MARBL/BIOLOGY_BEC2 at all can
        just omit them -- the cppdef-gated groups are then always skipped,
        exactly as ucla-roms itself would (it never compiles their write
        calls).
    schema
        The namelist schema of the pinned release, which selects the rows whose
        gate changed between releases (``sflx``). Defaults to
        ``type(settings)`` for a live ``RomsNamelistBase``; ``None`` otherwise
        counts as the newest schema, as a branch pin does.

    Notes
    -----
    - Global gate: if ``basic_output_settings.wrt_file_rst`` is false/missing,
      this function returns immediately without checking anything (mirrors
      ``if (.not. wrt_file_rst) return`` in the Fortran).
    - Each stream is additionally skipped if: its row is not in ``schema``'s
      call list; its cppdef guard (if any) is
      not fully satisfied; its section is absent from ``settings`` (a
      namelist carries only one of the two ``cdrtrc`` groups, which is what
      lets both rows coexist); its own enable gate reads as false (a missing gate
      field counts as false -- for a two-field ``.or.`` gate like ``sflx`` or
      ``diagnostics``, one field present-and-true still enables the stream
      even if the other is absent); or its ``nrpf``/period field is missing
      (partial settings dicts -- field *presence* is owned by schema
      validation upstream, not this check).
    - ``output_period_rst == 0`` (the monthly-restart convention) passes
      trivially for every stream, since ``mod(0, x) == 0``.
    - Raises on the *first* violating stream found (in ``do_precheck``'s call
      order) -- it does not aggregate every violation.
    - This includes the ``extract`` stream (nesting extraction) like every
      other row in ``_STREAM_CHECKS``; a caller that wants a more actionable
      message for that stream specifically (e.g. naming the authoring-time
      knob that produced it) can catch ``NamelistConsistencyError`` and check
      ``exc.section == "extract_data_settings"``.
    """
    basic_output = _section(settings, "basic_output_settings")
    if not _section(basic_output, "wrt_file_rst"):
        return
    output_period_rst = _section(basic_output, "output_period_rst")
    if output_period_rst is None:
        return

    for check, section in _enabled_streams(settings, cppdefs or {}, schema):
        nrpf = _section(section, check.nrpf_field)
        period = _section(section, check.period_field)
        if nrpf is None or period is None:
            continue

        newfile_freq = nrpf * period
        ratio = output_period_rst / newfile_freq if newfile_freq > 0 else None
        if ratio is None or abs(ratio - round(ratio)) > 1e-9:
            raise NamelistConsistencyError(
                f"{check.section}.{check.nrpf_field} ({nrpf}) * "
                f"{check.section}.{check.period_field} ({period} s) = "
                f"{newfile_freq} s must be positive and evenly divide "
                f"basic_output_settings.output_period_rst ({output_period_rst} s): "
                f"ucla-roms >= 0.5.0 aborts at startup otherwise "
                f"(check_output_divides_rst, stream '{check.label}', "
                f"partial-file prevention). Adjust {check.section}."
                f"{check.nrpf_field} or {check.section}.{check.period_field}.",
                rule="output_streams_divide_rst",
                section=check.section,
                keys=(check.nrpf_field, check.period_field),
            )


def check_restart_period_divisible_by_dt(
    settings: RomsNamelistBase | Mapping[str, Any],
) -> None:
    """Raise ``NamelistConsistencyError`` if
    ``basic_output_settings.output_period_rst`` isn't an integer multiple of
    ``time_stepping.dt`` -- restart writes must land on a timestep (see the
    module docstring: this is a C-Star reproducibility convention, not a
    ucla-roms abort).

    Enforced only when restarts are written on a fixed period
    (``basic_output_settings.wrt_file_rst`` True and
    ``basic_output_settings.monthly_restarts`` False); otherwise
    ``output_period_rst`` is unused and any value is accepted. ``dt``
    missing/non-positive skips the check (other validation owns ``dt``
    sanity).

    Parameters
    ----------
    settings
        A canonical namelist dump: either a live ``RomsNamelistBase``
        instance, or a mapping of ``"time_stepping"``/``"basic_output_settings"``
        to that group (a plain dict of its real Fortran namelist keys, or a
        live typed group instance -- see :func:`check_output_streams_divide_rst`
        for the full shape). Missing sections/fields skip the check.
    """
    time_stepping = _section(settings, "time_stepping")
    basic_output = _section(settings, "basic_output_settings")
    dt = _section(time_stepping, "dt")
    wrt_file_rst = _section(basic_output, "wrt_file_rst")
    monthly_restarts = _section(basic_output, "monthly_restarts")
    output_period_rst = _section(basic_output, "output_period_rst")

    if not wrt_file_rst or monthly_restarts:
        return
    if dt is None or output_period_rst is None or dt <= 0:
        return
    ratio = output_period_rst / dt
    if abs(ratio - round(ratio)) > 1e-9:
        raise NamelistConsistencyError(
            f"basic_output_settings.output_period_rst ({output_period_rst} s) is "
            f"not an integer multiple of time_stepping.dt ({dt} s): restart "
            "writes must land on a timestep",
            rule="restart_period_divisible_by_dt",
            section="basic_output_settings",
            keys=("output_period_rst",),
        )


def _time_stepping(
    settings: RomsNamelistBase | Mapping[str, Any],
) -> tuple[float | None, int | None]:
    """``time_stepping.dt`` (``None`` unless positive) and ``time_stepping.ntimes``."""
    time_stepping = _section(settings, "time_stepping")
    dt = _section(time_stepping, "dt")
    return (dt if dt is not None and dt > 0 else None), _section(
        time_stepping, "ntimes"
    )


def _effective_period(period: float, dt: float) -> float:
    """The spacing ROMS writes a periodic stream at: ``period`` rounded up to a
    whole number of steps (the stream's counter adds ``dt`` each step and fires at
    ``counter >= period``).
    """
    return dt * _steps_to_first_write(period, dt)


def _steps_to_first_write(period: float, dt: float) -> int:
    """The step on which a periodic stream first writes, ``ceil(period / dt)``
    (0 for a period of 0, which writes every step), to round-off.
    """
    return max(0, math.ceil(period / dt - 1e-9))


def _monthly(check: _StreamCheck, section: Any) -> bool:
    """Whether ``check``'s stream averages over calendar months, ignoring its period."""
    return check.monthly_field is not None and bool(
        _section(section, check.monthly_field)
    )


def check_output_periods_divisible_by_dt(
    settings: RomsNamelistBase | Mapping[str, Any],
    cppdefs: Mapping[str, Any] | None = None,
    *,
    schema: type[RomsNamelistBase] | None = None,
) -> None:
    """Raise ``NamelistConsistencyError`` if an enabled history, average or BGC
    output period is not a whole multiple of ``time_stepping.dt`` (Rule H): ROMS
    stops at start-up otherwise (``init_avg_arrays`` in ``src/basic_output.F90``,
    ``wrt_bgc_tracers`` and ``wrt_bgc_diags`` in ``src/bgc_io.F90``).

    Parameters
    ----------
    settings
        A canonical namelist dump, as for :func:`check_output_streams_divide_rst`.
        A missing ``dt`` or period skips what needs it.
    cppdefs
        Mapping of cppdef name -> whether it is active in this build, as for
        :func:`check_output_streams_divide_rst`: the BGC streams are checked only
        in a ``MARBL`` (or ``BIOLOGY_BEC2``) build, their diagnostics only with
        ``MARBL_DIAGS`` as well.
    schema
        The namelist schema of the pinned release, as for
        :func:`check_output_streams_divide_rst`.

    Notes
    -----
    Raises on the first violating stream. Other streams accept any period; see
    :func:`output_period_drift_warnings`.
    """
    dt, _ = _time_stepping(settings)
    if dt is None:
        return
    cppdefs = cppdefs or {}
    for check, section in _enabled_streams(settings, cppdefs, schema):
        if not check.refuses_period_off_dt(cppdefs):
            continue
        period = _section(section, check.period_field)
        if period is None or is_whole_multiple(period, dt):
            continue
        raise NamelistConsistencyError(
            f"{check.section}.{check.period_field} ({period} s) is not a whole "
            f"multiple of time_stepping.dt ({dt} s), so ucla-roms would stop at "
            f"start-up ('dt is not a factor of {check.period_field}'). Use a "
            "period that is a multiple of dt, or a dt that divides the period.",
            rule="output_periods_divisible_by_dt",
            section=check.section,
            keys=(check.period_field,),
        )


def output_period_drift_warnings(
    settings: RomsNamelistBase | Mapping[str, Any],
    cppdefs: Mapping[str, Any] | None = None,
    *,
    schema: type[RomsNamelistBase] | None = None,
) -> list[str]:
    """One message per enabled output stream whose period is not a whole multiple
    of ``time_stepping.dt`` and that ROMS accepts anyway, writing it every
    ``ceil(period / dt)`` steps instead (the streams Rule H does not refuse).

    A stream averaged over calendar months ignores its period and is skipped, as
    is every stream when ``dt`` is missing. ``settings``, ``cppdefs`` and
    ``schema`` are as for :func:`check_output_periods_divisible_by_dt`. Returns
    the messages for the caller to log, so a caller that runs the rules again
    (``setup`` before ``build``) can drop them.
    """
    dt, _ = _time_stepping(settings)
    if dt is None:
        return []
    cppdefs = cppdefs or {}
    messages = []
    for check, section in _enabled_streams(settings, cppdefs, schema):
        if check.refuses_period_off_dt(cppdefs):
            continue  # Rule H refuses it
        period = _section(section, check.period_field)
        if period is None or _monthly(check, section) or is_whole_multiple(period, dt):
            continue
        messages.append(
            f"{check.section}.{check.period_field} ({period} s) is not a whole "
            f"multiple of time_stepping.dt ({dt} s): ROMS writes the "
            f"'{check.label}' output every {_effective_period(period, dt):g} s "
            "instead."
        )
    return messages


def check_marbl_step_ceiling(
    settings: RomsNamelistBase | Mapping[str, Any],
    cppdefs: Mapping[str, Any] | None = None,
) -> None:
    """Raise ``NamelistConsistencyError`` if the MARBL step ROMS would use exceeds
    :data:`MAX_MARBL_TIMESTEP` (Rule I): ``marbldrv_configure_tracers``
    (``src/marbl_driver.F90``) stops at start-up otherwise.

    The MARBL step is ``marbl_biogeochemistry_settings.marbl_timestep`` rounded
    down to a whole multiple of ``time_stepping.dt``, at least one ``dt``
    (:func:`marbl_step`); with no ``marbl_timestep`` it is at least ``dt``, so
    only a ``dt`` above the limit is refused. Checked only when ``cppdefs`` has
    ``marbl`` active.
    """
    if not (cppdefs or {}).get("marbl", False):
        return
    dt, _ = _time_stepping(settings)
    if dt is None:
        return
    marbl_timestep = _section(
        _section(settings, "marbl_biogeochemistry_settings"), "marbl_timestep"
    )
    step = dt if marbl_timestep is None else marbl_step(dt, marbl_timestep)
    if step <= MAX_MARBL_TIMESTEP + 1e-9:
        return
    if dt > MAX_MARBL_TIMESTEP:
        section, key = "time_stepping", "dt"
        cause = f"time_stepping.dt ({dt} s) is longer than that"
    else:
        section, key = "marbl_biogeochemistry_settings", "marbl_timestep"
        cause = (
            f"{section}.{key} ({marbl_timestep} s, rounded down to a multiple of "
            f"dt {dt} s) is longer than that"
        )
    raise NamelistConsistencyError(
        f"The MARBL step would be {step:g} s, but ucla-roms stops at start-up when "
        f"it exceeds {MAX_MARBL_TIMESTEP:g} s, and {cause}. Set {section}.{key} "
        f"to at most {MAX_MARBL_TIMESTEP:g} s.",
        rule="marbl_step_ceiling",
        section=section,
        keys=(key,),
    )


def _month_changes(start_date: datetime, first: timedelta, last: timedelta) -> bool:
    """Whether the calendar month at ``start_date + first`` differs from the one at
    ``start_date + last``.
    """
    a, b = start_date + first, start_date + last
    return (a.year, a.month) != (b.year, b.month)


def check_output_written_in_window(
    settings: RomsNamelistBase | Mapping[str, Any],
    cppdefs: Mapping[str, Any] | None,
    *,
    start_date: datetime,
    schema: type[RomsNamelistBase] | None = None,
) -> None:
    """Raise ``NamelistConsistencyError`` if no enabled output stream writes during
    a run of ``time_stepping.ntimes`` steps of ``time_stepping.dt`` from
    ``start_date`` (Rule K). ucla-roms has no end-of-run write for most streams,
    so such a run's compute is lost.

    A stream counts as writing when:

    - it writes at start-up or at the end of the run (history, floats, BGC
      history and diagnostic history, CDR gas exchange, upscaling);
    - it averages over calendar months and a month changes during the run, as
      for monthly restarts;
    - otherwise, its period elapses within the run, ``ceil(period / dt) <=
      ntimes``. A periodic restart also counts one step early, as an
      ``EXACT_RESTART`` build writes a record the step before the period ends.

    Each rule errs towards "writes": the month test looks two steps past the end
    (ROMS looks ahead by up to two steps), and with ``cppdefs`` ``None`` (the
    build is not known yet) every cppdef-gated stream counts as compiled in.

    Parameters
    ----------
    settings
        A canonical namelist dump, as for :func:`check_output_streams_divide_rst`,
        with ``time_stepping.dt`` and ``ntimes``. Without a positive ``dt`` and
        ``ntimes`` the check is skipped.
    cppdefs
        Mapping of cppdef name -> whether it is active in this build, or ``None``
        when unknown.
    start_date
        The model time of the run's first step.
    schema
        The namelist schema of the pinned release, as for
        :func:`check_output_streams_divide_rst`.
    """
    dt, ntimes = _time_stepping(settings)
    if dt is None or ntimes is None or ntimes <= 0:
        return
    month_changes = _month_changes(
        start_date, timedelta(seconds=dt), timedelta(seconds=dt * (ntimes + 2))
    )
    enabled: list[str] = []

    basic_output = _section(settings, "basic_output_settings")
    restarts_on = bool(_section(basic_output, "wrt_file_rst"))
    monthly_restarts = restarts_on and bool(_section(basic_output, "monthly_restarts"))
    if monthly_restarts:
        if month_changes:
            return
        enabled.append("restarts (monthly)")
    elif restarts_on:
        period = _section(basic_output, "output_period_rst")
        if period is None or _steps_to_first_write(period, dt) <= ntimes + 1:
            return
        enabled.append(f"restarts (every {period:g} s)")

    for check, section in _enabled_streams(settings, cppdefs, schema):
        if check.writes_outside_period:
            return
        if _monthly(check, section):
            if month_changes:
                return
            enabled.append(f"'{check.label}' (monthly)")
            continue
        period = _section(section, check.period_field)
        if period is None or _steps_to_first_write(period, dt) <= ntimes:
            return
        enabled.append(f"'{check.label}' (every {_effective_period(period, dt):g} s)")

    run_seconds = dt * ntimes
    if enabled:
        why = (
            f"enabled streams: {', '.join(enabled)}, which write only when their "
            "period elapses or, for monthly output, when the month changes, so the "
            "run's results would be lost"
        )
    else:
        why = "no output stream is enabled"
    restart_period = (
        "basic_output_settings.output_period_rst to at most the run length "
        f"({run_seconds:g} s)"
    )
    # Advice and keys name the restart setting the user would change.
    if monthly_restarts:
        fix = (
            "Monthly restarts write only when the month changes, and this run stays "
            "in one month: turn off basic_output_settings.monthly_restarts and set "
            f"{restart_period}"
        )
        keys: tuple[str, ...] = ("monthly_restarts", "output_period_rst")
    elif restarts_on:
        fix = f"Set {restart_period}"
        keys = ("output_period_rst",)
    else:
        fix = (
            "Turn on restarts (basic_output_settings.wrt_file_rst) and set "
            f"{restart_period}"
        )
        keys = ("wrt_file_rst", "output_period_rst")
    raise NamelistConsistencyError(
        f"No output stream writes during this run of {ntimes} steps of {dt:g} s "
        f"({timedelta(seconds=run_seconds)} from {start_date}): {why}. {fix}, or "
        "turn on an output stream that writes within the run.",
        rule="output_written_in_window",
        section="basic_output_settings",
        keys=keys,
    )


def marbl_step(dt: float, marbl_timestep: float) -> float:
    """The MARBL timestep ucla-roms uses: ``marbl_timestep`` rounded down to a whole
    multiple of ``dt``, at least one ``dt`` (``marbldrv_configure_tracers``).
    """
    return dt * max(1, int(marbl_timestep / dt))


def is_whole_multiple(value: float, step: float) -> bool:
    """Whether ``value`` is a whole multiple of ``step`` (0 included), to round-off."""
    ratio = value / step
    return abs(ratio - round(ratio)) <= 1e-9


@dataclass(frozen=True)
class _AverageCheck:
    """One ``check_avg_ends_on_marbl_step`` call in ucla-roms' ``do_precheck``.

    Parameters
    ----------
    section
        ``RomsNamelistBase`` group field name the stream's fields live in.
    gate_fields
        Real Fortran namelist keys that must all be true for ROMS to check the
        stream (``.and.``-ed, as in the Fortran call).
    off_fields
        Real Fortran namelist keys that must all be false for ROMS to check it.
    period_field
        Real Fortran namelist key holding the averaging period.
    cppdef_guard
        Cppdef names that must all be active for ROMS to compile the call.
    """

    section: str
    gate_fields: tuple[str, ...]
    off_fields: tuple[str, ...]
    period_field: str
    cppdef_guard: tuple[str, ...]


_AVERAGE_CHECKS: tuple[_AverageCheck, ...] = (
    _AverageCheck(
        "cdr_output_settings",
        ("do_cdr_output", "wrt_cdr_avg"),
        ("cdr_monthly_averages",),
        "output_period_cdr",
        ("marbl", "marbl_diags", "cdr_forcing"),
    ),
    _AverageCheck(
        "bgc_settings",
        ("wrt_bgc_dia_avg",),
        (),
        "output_period_bgc_avg_dia",
        ("marbl", "marbl_diags"),
    ),
)


def check_averages_end_on_marbl_step(
    settings: RomsNamelistBase | Mapping[str, Any],
    cppdefs: Mapping[str, Any] | None = None,
) -> None:
    """Raise ``NamelistConsistencyError`` if an averaged MARBL stream's period is
    not a whole multiple of the MARBL timestep ROMS uses -- mirrors ucla-roms >=
    0.13.0's ``check_avg_ends_on_marbl_step`` (``src/precheck.F90``), which
    aborts the run at startup otherwise.

    ROMS rounds ``marbl_timestep`` down to a whole multiple of ``dt`` (at least
    one ``dt``) and checks the ``_cdr`` average (``do_cdr_output`` and
    ``wrt_cdr_avg`` on, ``cdr_monthly_averages`` off; built with MARBL,
    MARBL_DIAGS and CDR_FORCING) and the ``_bgc_dia_avg`` average
    (``wrt_bgc_dia_avg`` on; built with MARBL and MARBL_DIAGS) against it.
    Unlike Rule A, it does not depend on ``wrt_file_rst``. Gate the call on the
    pinned release with :func:`averages_end_on_marbl_step_applies_to`, or on the
    namelist schema with :func:`averages_end_on_marbl_step_applies_to_schema`.

    Parameters
    ----------
    settings
        A canonical namelist dump, as for :func:`check_output_streams_divide_rst`.
        Reads ``time_stepping.dt``, ``marbl_biogeochemistry_settings.marbl_timestep``
        and the two streams' groups; a missing group or field skips what needs it.
    cppdefs
        Mapping of cppdef name -> whether it is active in this build, as for
        :func:`check_output_streams_divide_rst`.

    Notes
    -----
    Raises on the first violating stream, in ``do_precheck``'s call order.
    """
    dt = _section(_section(settings, "time_stepping"), "dt")
    marbl_timestep = _section(
        _section(settings, "marbl_biogeochemistry_settings"), "marbl_timestep"
    )
    if dt is None or marbl_timestep is None or dt <= 0:
        return
    marbl_dt = marbl_step(dt, marbl_timestep)

    cppdefs = cppdefs or {}
    for check in _AVERAGE_CHECKS:
        if not _cppdef_guard_satisfied(check.cppdef_guard, cppdefs):
            continue
        section = _section(settings, check.section)
        if section is None:
            continue
        if not all(_section(section, f) for f in check.gate_fields) or any(
            _section(section, f) for f in check.off_fields
        ):
            continue
        period = _section(section, check.period_field)
        if period is None:
            continue
        if not is_whole_multiple(period, marbl_dt):
            minimum = ".".join(
                str(part) for part in AVERAGES_END_ON_MARBL_STEP_MIN_ROMS
            )
            raise NamelistConsistencyError(
                f"{check.section}.{check.period_field} ({period} s) is not a whole "
                f"multiple of the MARBL timestep ROMS uses, {marbl_dt} s "
                "(marbl_biogeochemistry_settings.marbl_timestep "
                f"{marbl_timestep} s rounded down to a multiple of "
                f"time_stepping.dt {dt} s): ucla-roms >= {minimum} aborts at startup "
                "otherwise (check_avg_ends_on_marbl_step). Adjust "
                f"{check.section}.{check.period_field} or "
                "marbl_biogeochemistry_settings.marbl_timestep.",
                rule="averages_end_on_marbl_step",
                section=check.section,
                keys=(check.period_field,),
            )


def check_file_name_lengths(settings: RomsNamelistBase | Mapping[str, Any]) -> None:
    """Raise ``NamelistConsistencyError`` if a file name in the namelist is too long
    for ROMS to read -- mirrors ucla-roms' ``max_name_size`` buffers (see Rule D in
    the module docstring).

    Parameters
    ----------
    settings
        A canonical namelist dump, as for :func:`check_output_streams_divide_rst`.
        Reads the keys in ``_FILE_NAME_KEYS``; a missing group or key is skipped.

    Notes
    -----
    Reports every offending key, with its value and length, in one error.
    """
    too_long: list[tuple[str, str, str]] = []
    for group, key, limit in _FILE_NAME_KEYS:
        value = _section(_section(settings, group), key)
        names = [value] if isinstance(value, str) else value or []
        for i, name in enumerate(names):
            if len(name) > limit:
                label = f"{group}.{key}" + (f"[{i}]" if len(names) > 1 else "")
                too_long.append(
                    (group, key, f"{label} ({len(name)} > {limit}): {name}")
                )
    if too_long:
        raise NamelistConsistencyError(
            "ROMS reads these namelist file names into fixed-size buffers and "
            "the names below are too long for them (ucla-roms >= 0.13.0 stops at "
            "startup; earlier releases cut the name off silently):\n  "
            + "\n  ".join(detail for _, _, detail in too_long)
            + "\nShorten these file names. A file inside the run's root directory is "
            "named relative to the run directory, and one outside it by its full "
            "path, so moving an input inside the root also shortens its name.",
            rule="file_name_lengths",
            section=", ".join(dict.fromkeys(group for group, _, _ in too_long)),
            keys=tuple(dict.fromkeys(key for _, key, _ in too_long)),
        )


def check_forcing_file_count(
    settings: RomsNamelistBase | Mapping[str, Any],
    schema: type[RomsNamelistBase],
) -> None:
    """Raise ``NamelistConsistencyError`` if the namelist lists more forcing files
    than the ucla-roms release that reads ``schema`` accepts (see Rule E in the
    module docstring and :func:`max_forcing_files`).

    Parameters
    ----------
    settings
        A canonical namelist dump, as for :func:`check_output_streams_divide_rst`.
        Reads ``forcing_files.frcfiles``; a missing group or key is skipped.
    schema
        The namelist schema of the pinned ucla-roms release.
    """
    max_files = max_forcing_files(schema)
    files = _section(_section(settings, "forcing_files"), "frcfiles") or []
    if len(files) <= max_files:
        return
    message = (
        f"The namelist lists {len(files)} forcing files, but this ucla-roms release "
        f"reads at most {max_files}; ROMS stops at startup with "
        '"Cannot match namelist object name". Use fewer, larger forcing files '
        "(for nest-from boundary files, a larger nrpf_extract in the parent run)"
    )
    if max_files < MAX_FORCING_FILES:
        message += ", or pin ucla-roms 0.13.0 or later"
    raise NamelistConsistencyError(
        message + ".",
        rule="forcing_file_count",
        section="forcing_files",
        keys=("frcfiles",),
    )


@dataclass(frozen=True)
class _GpuSwitch:
    """One ``need_off`` or ``warn_on`` call in the GPU model's ``feature_guard.F90``.

    Parameters
    ----------
    group
        ``RomsNamelistBase`` group field name (the ``&<group>`` header in
        ``namelist.nml``) the switch lives in.
    key
        Real Fortran namelist key of the switch.
    what
        The feature the switch turns on, in the GPU model's own wording.
    when
        ``(group, key)`` of a gate switch that must itself be true for the GPU
        model to look at this one (the ``if (is_true(...))`` around the call),
        or ``None`` for an unconditional check.
    """

    group: str
    key: str
    what: str
    when: tuple[str, str] | None = None

    def is_on(self, settings: RomsNamelistBase | Mapping[str, Any]) -> bool:
        """Whether the GPU model sees this switch on in ``settings``.

        A switch is on only when its value is ``True``; a missing group or key
        is off, as it is for the model, which scans the namelist text.
        """
        if self.when is not None and not _is_true(settings, *self.when):
            return False
        return _is_true(settings, self.group, self.key)


def _is_true(
    settings: RomsNamelistBase | Mapping[str, Any], group: str, key: str
) -> bool:
    """Whether ``group``.``key`` is set to ``True`` in ``settings``."""
    return _section(_section(settings, group), key) is True


_GPU_STOP_SWITCHES_V0_1_3: tuple[_GpuSwitch, ...] = (
    _GpuSwitch(
        "river_frc_settings",
        "river_analytical",
        "analytical river forcing",
        when=("river_frc_settings", "river_source"),
    ),
    _GpuSwitch("pipe_frc_settings", "pipe_source", "pipe (point source) forcing"),
    _GpuSwitch(
        "cdr_output_settings",
        "cdr_monthly_averages",
        "monthly CDR averages",
        when=("cdr_output_settings", "do_cdr_output"),
    ),
    _GpuSwitch(
        "cdr_tracer_output_settings", "do_cdr_tracer_output", "CDR tracer output"
    ),
    _GpuSwitch(
        "cdr_gas_exch_output_settings",
        "cdr_gas_monthly_averages",
        "monthly CDR gas-exchange averages",
        when=("cdr_gas_exch_output_settings", "do_cdr_gas_exch_output"),
    ),
    _GpuSwitch(
        "cdr_lite_output_settings",
        "cdr_lite_monthly_averages",
        "monthly CDR_LITE averages",
        when=("cdr_lite_output_settings", "do_cdr_lite_output"),
    ),
    _GpuSwitch("zslice_settings", "do_zslice", "z-slice output"),
    _GpuSwitch("particles_settings", "floats", "particles (floats)"),
    _GpuSwitch("frc_output_settings", "wrt_frc", "forcing output"),
    _GpuSwitch("surf_flx_output_settings", "wrt_smflx", "surface momentum flux output"),
    _GpuSwitch("surf_flx_output_settings", "wrt_stflx", "surface tracer flux output"),
    _GpuSwitch(
        "surf_flx_output_settings", "wrt_rstflx", "surface restoring flux output"
    ),
    _GpuSwitch("basic_output_settings", "monthly_restarts", "monthly restarts"),
    _GpuSwitch("bgc_settings", "wrt_bgc_dia_avg", "BGC diagnostic averages output"),
    _GpuSwitch("tidal_frc_settings", "ana_tides", "analytical tides"),
    _GpuSwitch("tides_settings", "ana_tides", "analytical tides"),
)
"""The ``need_off`` calls of roms-marbl-gpu ``src/host/feature_guard.F90`` at
v0.1.3-beta, in its order: switches that stop the GPU run when true. Every call
is listed, including those on groups C-Star's namelist schemas do not have
(``cdr_tracer_output_settings`` after ucla-roms 0.9.0, ``tides_settings``), which
never match."""

_GPU_WARN_SWITCHES_V0_1_3: tuple[_GpuSwitch, ...] = (
    _GpuSwitch(
        "diagnostics_settings",
        "diag_uv",
        "momentum budget diagnostics (DIAGNOSTICS cpp key on the CPU) "
        "are not on the GPU",
    ),
    _GpuSwitch(
        "diagnostics_settings",
        "diag_trc",
        "tracer budget diagnostics (DIAGNOSTICS cpp key on the CPU) are not on the GPU",
    ),
    _GpuSwitch(
        "sponge_tune_settings",
        "ub_tune",
        "sponge tuning (SPONGE_TUNE cpp key on the CPU) is not on the GPU",
    ),
    _GpuSwitch(
        "sponge_tune_settings",
        "wrt_sponge",
        "sponge tuning output (SPONGE_TUNE cpp key on the CPU) is not on the GPU",
    ),
    _GpuSwitch(
        "calc_pflx_settings",
        "calc_pflx",
        "pressure-flux fields for nesting are not computed; "
        "restarts will not hold them",
    ),
)
"""The ``warn_on`` calls of roms-marbl-gpu ``src/host/feature_guard.F90`` at
v0.1.3-beta, in its order: switches the GPU model only warns about. ``what`` is
the model's full warning sentence."""

_GPU_STOP_SWITCHES_V0_2_0: tuple[_GpuSwitch, ...] = (
    _GpuSwitch(
        "river_frc_settings",
        "river_analytical",
        "analytical river forcing",
        when=("river_frc_settings", "river_source"),
    ),
    _GpuSwitch("pipe_frc_settings", "pipe_source", "pipe (point source) forcing"),
    _GpuSwitch(
        "cdr_output_settings",
        "cdr_monthly_averages",
        "monthly CDR averages",
        when=("cdr_output_settings", "do_cdr_output"),
    ),
    _GpuSwitch(
        "cdr_gas_exch_output_settings",
        "cdr_gas_monthly_averages",
        "monthly CDR gas-exchange averages",
        when=("cdr_gas_exch_output_settings", "do_cdr_gas_exch_output"),
    ),
    _GpuSwitch(
        "cdr_lite_output_settings",
        "cdr_lite_monthly_averages",
        "monthly CDR_LITE averages",
        when=("cdr_lite_output_settings", "do_cdr_lite_output"),
    ),
    _GpuSwitch("zslice_settings", "do_zslice", "z-slice output"),
    _GpuSwitch("particles_settings", "floats", "particles (floats)"),
    _GpuSwitch("frc_output_settings", "wrt_frc", "forcing output"),
    _GpuSwitch("surf_flx_output_settings", "wrt_smflx", "surface momentum flux output"),
    _GpuSwitch("surf_flx_output_settings", "wrt_stflx", "surface tracer flux output"),
    _GpuSwitch(
        "surf_flx_output_settings", "wrt_rstflx", "surface restoring flux output"
    ),
    _GpuSwitch(
        "surf_flx_output_settings", "wrt_swflx", "surface water flux (P-E) output"
    ),
    _GpuSwitch("basic_output_settings", "monthly_restarts", "monthly restarts"),
    _GpuSwitch(
        "ts_output_settings", "wrt_temp_dia", "temperature budget diagnostics output"
    ),
    _GpuSwitch(
        "ts_output_settings", "wrt_salt_dia", "salinity budget diagnostics output"
    ),
    _GpuSwitch("tidal_frc_settings", "ana_tides", "analytical tides"),
    _GpuSwitch("tides_settings", "ana_tides", "analytical tides"),
    _GpuSwitch("diagnostics_settings", "diag_uv", "momentum budget diagnostics"),
    _GpuSwitch("diagnostics_settings", "diag_trc", "tracer budget diagnostics"),
    _GpuSwitch("nhmg_settings", "nhmg", "the non-hydrostatic solver (NHMG)"),
)
"""The ``need_off`` calls of roms-marbl-gpu ``src/host/feature_guard.F90`` at
commit 19e6557 (``main``, v0.2.0), in its order (lines 39-64): switches that stop
the GPU run when true. The guard has no ``warn_on`` calls. Not stops any more:
``wrt_bgc_dia_avg`` and ``cdr_tracer_output_settings`` (the GPU writes them;
``cdr_frc_settings`` modes are all on the GPU), ``calc_pflx`` (``pflx_mod``) and
the sponge tuning (``sponge_io``), which the CPU namelist may switch on freely.
Calls on groups C-Star's schemas do not have (``tides_settings``) never match."""


@dataclass(frozen=True)
class _GpuValueStop:
    """A stop in a roms-marbl-gpu namelist reader that the namelist alone decides.

    A row fires only when every value it reads is present in ``settings``. A live
    ``RomsNamelistBase`` has them all; a blueprint's partial ``namelist_overrides``
    may lack some, and a missing value comes from the namelist file, which is
    checked again, whole, before launch (``ROMSSimulation._check_runtime_settings``).

    Parameters
    ----------
    group
        ``RomsNamelistBase`` group field name the error names.
    keys
        Keys of ``group`` the row reads and the error names, in the order
        ``stops`` takes their values.
    message
        The GPU model's wording, starting with the settings it names.
    stops
        Called with the values of ``keys``, then of ``also_reads``; true when the
        GPU model stops on them.
    also_reads
        ``(group, key)`` pairs of further values ``stops`` needs.
    """

    group: str
    keys: tuple[str, ...]
    message: str
    stops: Callable[..., bool]
    also_reads: tuple[tuple[str, str], ...] = ()

    def is_hit(self, settings: RomsNamelistBase | Mapping[str, Any]) -> bool:
        """Whether the GPU model stops on ``settings``; false if a value is missing."""
        values = [
            _section(_section(settings, group), key)
            for group, key in (
                *((self.group, key) for key in self.keys),
                *self.also_reads,
            )
        ]
        return all(v is not None for v in values) and bool(self.stops(*values))


_GPU_MARBL_DIAGNOSTICS: tuple[str, ...] = (
    "PH",
    "pCO2SURF",
    "DpCO2",
    "FG_CO2",
    "FG_ALT_CO2",
    "PH_ALT_CO2",
    "pCO2SURF_ALT_CO2",
    "zsatcalc",
    "zsatarag",
    "CO3",
    "CO3_ALT_CO2",
    "co3_sat_calc",
    "co3_sat_arag",
)
"""The MARBL diagnostics roms-marbl-gpu computes (``dia2_name`` then ``dia3_name``,
``src/host/marbl_step.F90:64-68`` at commit 19e6557). Names are matched exactly,
case included (``src/host/bgc_out.F90:222``)."""


def _names_uncomputed_diagnostic(
    diagnostics: str | list[str] | tuple[str, ...],
    use_marbl: bool,
    wrt_his: bool,
    wrt_avg: bool,
) -> bool:
    """Whether a BGC diagnostics stream is on and the list names a name outside
    :data:`_GPU_MARBL_DIAGNOSTICS`. An empty list writes the whole set.
    """
    if not (use_marbl and (wrt_his or wrt_avg)):
        return False
    names = [diagnostics] if isinstance(diagnostics, str) else diagnostics
    return any(n.strip() not in _GPU_MARBL_DIAGNOSTICS for n in names if n.strip())


def _any_side_open(
    west: bool,
    east: bool,
    south: bool,
    north: bool,
    ew_periodic: bool,
    ns_periodic: bool,
) -> bool:
    """Whether a side stays open: asked for, and not in a periodic direction."""
    return (not ew_periodic and (west or east)) or (
        not ns_periodic and (south or north)
    )


_OBC_SIDE_READS: tuple[tuple[str, str], ...] = (
    ("open_boundary_settings", "obc_west"),
    ("open_boundary_settings", "obc_east"),
    ("open_boundary_settings", "obc_south"),
    ("open_boundary_settings", "obc_north"),
    ("periodic_settings", "ew_periodic"),
    ("periodic_settings", "ns_periodic"),
)
"""What :func:`_any_side_open` reads besides a scheme key."""


def _obc_scheme_stop(key: str, stops: Callable[[Any], bool]) -> _GpuValueStop:
    """The row for an ``&open_boundary_settings`` scheme key: it stops only with an
    open side (``check_schemes``, ``src/host/bry_io.F90:119-140``, called at 155).
    """
    return _GpuValueStop(
        "open_boundary_settings",
        (key,),
        f"{key} is not at its default: with an open side the GPU model has only "
        "obc_m2 = 'flather', obc_m3 = 'orlanski', obc_t = 'orlanski', "
        "obc_rad = 'oblique' and boundary data for all",
        lambda value, *sides: stops(value) and _any_side_open(*sides),
        also_reads=_OBC_SIDE_READS,
    )


_GPU_VALUE_STOPS_V0_2_0: tuple[_GpuValueStop, ...] = (
    # src/host/case_io.F90 (read_namelist), at commit 19e6557
    _GpuValueStop(
        "param_settings",
        ("salinity",),
        "salinity = .false.: temperature-only runs are UCLA ROMS only; the GPU "
        "always carries salinity",
        lambda salinity: not salinity,
    ),  # :179
    _GpuValueStop(
        "pio_settings",
        ("parallel_io",),
        "parallel_io = .false.: per-rank (partitioned) files are UCLA ROMS only; "
        "the GPU reads and writes joined files (parallel_io = .true., the default)",
        lambda parallel_io: not parallel_io,
    ),  # :189
    _GpuValueStop(
        "grid_settings",
        ("ana_grid",),
        "ana_grid = .true.: analytical grids (ana_grid.h) are UCLA ROMS only; "
        "the GPU reads the grid from grdname",
        bool,
    ),  # :204
    _GpuValueStop(
        "grid_settings",
        ("spherical", "curvgrid"),
        "spherical, curvgrid: the GPU has spherical, curvilinear grids (both "
        ".true., the default); .false. is UCLA ROMS only",
        lambda spherical, curvgrid: not (spherical and curvgrid),
    ),  # :209
    _GpuValueStop(
        "initial_conditions",
        ("ana_initial",),
        "ana_initial = .true.: analytical initial states (ana_init.h) are UCLA "
        "ROMS only; the GPU reads the initial state from inifile",
        bool,
    ),  # :220
    _GpuValueStop(
        "v_sponge_settings",
        ("v_sponge",),
        "v_sponge must not be negative",
        lambda v_sponge: v_sponge < 0,
    ),  # :242
    _GpuValueStop(
        "v_sponge_settings",
        ("sponge_profile",),
        "sponge_profile is not a choice: use 'linear' or 'cosine'",
        lambda profile: str(profile).strip() not in ("linear", "cosine"),
    ),  # :243
    _GpuValueStop(
        "numerics_settings",
        ("adv_isoneutral",),
        "adv_isoneutral = .true.: isoneutral advection and diffusion are UCLA "
        "ROMS only",
        bool,
    ),  # :366
    _GpuValueStop(
        "numerics_settings",
        ("parabolic_splines",),
        "parabolic_splines = .true.: spline vertical tracer advection is UCLA "
        "ROMS only; the GPU has thickness-aware C4 / U3",
        bool,
    ),  # :371
    _GpuValueStop(
        "numerics_settings",
        ("eos",),
        "eos is not 'nonlinear': the GPU has only the nonlinear equation of state "
        "(eos = 'nonlinear', the default)",
        lambda eos: str(eos).strip() != "nonlinear",
    ),  # :376-385
    _GpuValueStop(
        "numerics_settings",
        ("uv_adv", "uv_cor"),
        "uv_adv, uv_cor: the GPU always has momentum advection and Coriolis (both "
        ".true., the default); .false. is UCLA ROMS only",
        lambda uv_adv, uv_cor: not (uv_adv and uv_cor),
    ),  # :387
    _GpuValueStop(
        "vertical_mixing_settings",
        ("ana_vmix",),
        "ana_vmix = .true.: analytical vertical mixing (ana_vmix.h) is UCLA ROMS only",
        bool,
    ),  # :770
    _GpuValueStop(
        "vertical_mixing_settings",
        ("lmd_mixing", "lmd_kpp", "lmd_bkpp", "lmd_nonlocal", "lmd_rimix"),
        "lmd_mixing, lmd_kpp, lmd_bkpp, lmd_nonlocal, lmd_rimix: the GPU has LMD "
        "mixing with all five (the default); turning one off is UCLA ROMS only",
        lambda *flags: not all(flags),
    ),  # :775
    _GpuValueStop(
        "vertical_mixing_settings",
        ("lmd_convec",),
        "lmd_convec = .true.: convective mixing is UCLA ROMS only",
        bool,
    ),  # :781
    # src/host/frc_io.F90 (read_forcing_namelist)
    _GpuValueStop(
        "surf_frc_settings",
        ("sflx_corr", "qcorrection", "cflx_corr", "surf_frc_type"),
        "sflx_corr, qcorrection and cflx_corr need surf_frc_type = 'bulk'",
        lambda sflx, qcorr, cflx, frc_type: (
            (sflx or qcorr or cflx) and str(frc_type).strip() != "bulk"
        ),
    ),  # :213
    _GpuValueStop(
        "gamma2_settings",
        ("gamma2",),
        "only gamma2 = 1 (free slip) is supported",
        lambda gamma2: gamma2 != 1,
    ),  # :250
    # src/host/bry_io.F90 (check_schemes, with an open side)
    _obc_scheme_stop("obc_m2", lambda v: str(v).strip() != "flather"),
    _obc_scheme_stop("obc_m3", lambda v: str(v).strip() != "orlanski"),
    _obc_scheme_stop("obc_t", lambda v: str(v).strip() != "orlanski"),
    _obc_scheme_stop("obc_rad", lambda v: str(v).strip() != "oblique"),
    _obc_scheme_stop("use_m3_boundary_data", lambda v: not v),
    _obc_scheme_stop("use_t_boundary_data", lambda v: not v),
    # src/host/marbl_step.F90
    _GpuValueStop(
        "param_settings",
        ("nt_bgc",),
        "nt_bgc > 0 but marbl_biogeochemistry_settings use_marbl = .false.: set "
        "use_marbl = .true. to run MARBL, or nt_bgc = 0",
        lambda nt_bgc, use_marbl: nt_bgc > 0 and not use_marbl,
        also_reads=(("marbl_biogeochemistry_settings", "use_marbl"),),
    ),  # :112
    _GpuValueStop(
        "param_settings",
        ("nt_bgc",),
        "nt_bgc does not match the number of MARBL tracers (32 with MARBL's "
        "default settings): with use_marbl = .true. set nt_bgc to that number",
        lambda nt_bgc, use_marbl: nt_bgc == 0 and use_marbl,
        also_reads=(("marbl_biogeochemistry_settings", "use_marbl"),),
    ),  # :149
    # src/host/bgc_out.F90 (select_diagnostics)
    _GpuValueStop(
        "marbl_biogeochemistry_settings",
        ("marbl_diagnostics_to_write",),
        "marbl_diagnostics_to_write names a diagnostic the GPU model does not "
        "compute; with use_marbl and wrt_bgc_dia_his or wrt_bgc_dia_avg on it "
        "writes only " + ", ".join(_GPU_MARBL_DIAGNOSTICS),
        _names_uncomputed_diagnostic,
        also_reads=(
            ("marbl_biogeochemistry_settings", "use_marbl"),
            ("bgc_settings", "wrt_bgc_dia_his"),
            ("bgc_settings", "wrt_bgc_dia_avg"),
        ),
    ),  # :233-237
)
"""Stops in the namelist readers of roms-marbl-gpu at commit 19e6557 (``main``,
v0.2.0) that the namelist alone decides, with the model's wording; the line cites
are in ``src/host/`` of that commit. Not mirrored: ``fs_selftest`` (C-Star does not
model it) and the checks that depend on input files. The ``nt_bgc`` stop at
``marbl_step.F90:149`` compares with MARBL's own tracer count, which C-Star cannot
see: it catches only ``nt_bgc = 0``."""


@dataclass(frozen=True)
class _GpuGuard:
    """The start-up checks of one era of roms-marbl-gpu (see :func:`_gpu_guard`)."""

    stop_switches: tuple[_GpuSwitch, ...]
    warn_switches: tuple[_GpuSwitch, ...]
    value_stops: tuple[_GpuValueStop, ...]
    remedy: str
    """The last line of the error."""


_GPU_GUARD_V0_1_3 = _GpuGuard(
    _GPU_STOP_SWITCHES_V0_1_3,
    _GPU_WARN_SWITCHES_V0_1_3,
    (),
    "Set them to .false. to run on the GPU.",
)
_GPU_GUARD_V0_2_0 = _GpuGuard(
    _GPU_STOP_SWITCHES_V0_2_0,
    (),
    _GPU_VALUE_STOPS_V0_2_0,
    "Set the switches to .false., and the other settings to values the GPU model "
    "supports, to run on the GPU.",
)


def _gpu_guard(schema: type[RomsNamelistBase]) -> _GpuGuard:
    """The GPU model's guard for the era of its namelist ``schema``: a schema of
    the ``cppdefs.opt`` era (``reads_cppdefs_opt``, the 0.11.0 vocabulary that
    roms-marbl-gpu reads up to v0.1.3-beta) gets v0.1.3-beta's guard; the 0.17.0
    namelist (from v0.2.0) gets ``main``'s.
    """
    return _GPU_GUARD_V0_1_3 if schema.reads_cppdefs_opt else _GPU_GUARD_V0_2_0


def check_gpu_features(
    settings: RomsNamelistBase | Mapping[str, Any], schema: type[RomsNamelistBase]
) -> None:
    """Raise ``NamelistConsistencyError`` if the namelist switches on a feature the
    GPU model does not have, or sets a value it stops on -- mirrors
    roms-marbl-gpu's start-up checks (``src/host/feature_guard.F90`` and the
    namelist readers; see Rule F in the module docstring), which stop the run
    otherwise.

    Parameters
    ----------
    settings
        A canonical namelist dump, as for :func:`check_output_streams_divide_rst`
        (a live ``RomsNamelistBase``, or a mapping of group name to group
        mapping, such as a blueprint's namelist overrides). A missing group or key
        counts as off for a switch, and a switch is on only when its value is
        ``True``. A value stop needs every value it reads: with one missing, it
        does not fire.
    schema
        The namelist schema the GPU release reads, which selects the guard
        (``schema.reads_cppdefs_opt``: v0.1.3-beta's, or ``main``'s).

    Raises
    ------
    NamelistConsistencyError
        If any stop switch is on or any value stop is hit. One error lists them
        all, in the model's wording; its ``section`` and ``keys`` name the first.

    Warns
    -----
    UserWarning
        If any warn switch (v0.1.3-beta's guard only) is on: one warning lists
        them all. Emitted before the error, when both apply, as the model prints
        its warnings and errors together.
    """
    guard = _gpu_guard(schema)
    warned = [s for s in guard.warn_switches if s.is_on(settings)]
    if warned:
        warnings.warn(
            "The GPU model does not honour these namelist settings (it warns about them "
            "at start-up):\n  "
            + "\n  ".join(f"&{s.group} {s.key} = .true.: {s.what}" for s in warned),
            UserWarning,
            stacklevel=2,
        )

    unsupported = [s for s in guard.stop_switches if s.is_on(settings)]
    hit = [s for s in guard.value_stops if s.is_hit(settings)]
    if unsupported or hit:
        first_group, first_keys = (
            (unsupported[0].group, (unsupported[0].key,))
            if unsupported
            else (hit[0].group, hit[0].keys)
        )
        raise NamelistConsistencyError(
            "The GPU model stops at start-up on these namelist settings "
            "(feature_guard):\n  "
            + "\n  ".join(
                [
                    f"&{s.group} {s.key} = .true.: {s.what} is not available on the "
                    "GPU model."
                    for s in unsupported
                ]
                + [f"&{s.group} {s.message}" for s in hit]
            )
            + "\n"
            + guard.remedy,
            rule="gpu_features",
            section=first_group,
            keys=first_keys,
        )


_GPU_ARRAY_SIZES: tuple[tuple[str, str, int, str], ...] = (
    (
        "forcing_files",
        "frcfiles",
        64,
        "Use fewer, larger forcing files (for nest-from boundary files, a larger "
        "nrpf_extract in the parent run).",
    ),
)
"""``(group, key, size, remedy)`` of the namelist arrays roms-marbl-gpu (v0.1.3-beta
and ``main``) declares smaller than UCLA ROMS does: ``frcfiles(max_frc)``,
``max_frc = 64``, in ``src/host/frc_io.F90``, against ucla-roms 0.11.0's 360 (Rule E). ``remedy`` ends
the error. (v0.1.3-beta reads ``akt_bak`` and ``tnu2`` with up to 512 values, one
per tracer as ucla-roms writes them, so they are not listed.)"""


def check_gpu_array_sizes(settings: RomsNamelistBase | Mapping[str, Any]) -> None:
    """Raise ``NamelistConsistencyError`` if the namelist gives a GPU-model array
    more values than the model declares (Rule G in the module docstring), which
    stops the model while it reads the group.

    Parameters
    ----------
    settings
        A canonical namelist dump, as for :func:`check_gpu_features`. A missing
        group or key, or a scalar value, passes.

    Raises
    ------
    NamelistConsistencyError
        If any array in ``_GPU_ARRAY_SIZES`` has more values than its size. One
        error lists them all; its ``section`` and ``keys`` name the first.
    """
    oversized = [
        (group, key, size, len(value), remedy)
        for group, key, size, remedy in _GPU_ARRAY_SIZES
        if isinstance(value := _section(_section(settings, group), key), list | tuple)
        and len(value) > size
    ]
    if oversized:
        raise NamelistConsistencyError(
            "The GPU model reads fewer values than this namelist gives, and stops "
            "at start-up on the rest:\n  "
            + "\n  ".join(
                f"&{group} {key}: {given} values; the GPU model reads at most {size}"
                for group, key, size, given, _ in oversized
            )
            + "\n"
            + " ".join(dict.fromkeys(remedy for *_, remedy in oversized)),
            rule="gpu_array_sizes",
            section=oversized[0][0],
            keys=(oversized[0][1],),
        )
