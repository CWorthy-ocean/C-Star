"""
Pydantic model of the ROMS Fortran ``namelist.nml``.

The namelist schema is **versioned**: ucla-roms occasionally makes breaking
namelist changes, and C-Star must validate against the schema matching the
pinned ucla-roms ref rather than a single fixed model.

``RomsNamelistBase`` mirrors the namelist's ``&group`` structure (one nested
model per group, exact ROMS key names) and holds the shared f90nml round-trip
machinery (:meth:`RomsNamelistBase.read` / :meth:`RomsNamelistBase.write`
etc.). It is not meant to be instantiated directly — use one of its versioned
subclasses:

- :class:`RomsNamelist` — the schema for ucla-roms **< 0.4.0**. Kept
  unversioned (no suffix) for backward compatibility: this is the name
  historically imported by C-Star Forge and other consumers.
- :class:`RomsNamelistV0_4_0` — the schema for ucla-roms **>= 0.4.0, < 0.5.0**.
  Adds ``nt_cdr_oae``/``nt_cdr_dor`` to ``&PARAM_SETTINGS`` on top of
  :class:`RomsNamelist`.
- :class:`RomsNamelistV0_5_0` — the schema for ucla-roms **>= 0.5.0, < 0.6.0**.
- :class:`RomsNamelistV0_6_0` — the schema for ucla-roms **>= 0.6.0, < 0.7.0**.
  Adds the ``&PIO_SETTINGS`` group (ucla-roms PR #346) on top of 0.5.0.
- :class:`RomsNamelistV0_7_0` — the schema for ucla-roms **>= 0.7.0, < 0.9.0**.
  Adds the ``&CDR_TRACER_OUTPUT_SETTINGS`` and ``&CDR_GAS_EXCH_OUTPUT_SETTINGS``
  groups (ucla-roms PR #351) on top of 0.6.0.
- :class:`RomsNamelistV0_9_0` — the schema for ucla-roms **>= 0.9.0, < 0.11.0**.
  Replaces ``&CDR_TRACER_OUTPUT_SETTINGS`` with ``&CDR_LITE_OUTPUT_SETTINGS``
  (ucla-roms PR #372) and adds ``&CDR_LITE_SETTINGS``.
- :class:`RomsNamelistV0_11_0` — the schema for ucla-roms **>= 0.11.0, < 0.12.0**.
  Adds ``use_constant_Fe``/``constant_Fe_value`` to
  ``&MARBL_BIOGEOCHEMISTRY_SETTINGS`` (ucla-roms PR #391) on top of 0.9.0.
- :class:`RomsNamelistV0_12_0` — the schema for ucla-roms **>= 0.12.0, < 0.13.0**.
  Adds ``cdr_carbonate_sensitivity_time_interpolation`` to ``&CDR_LITE_SETTINGS``
  (ucla-roms PR #396) and lets the ``&EXTRACT_DATA_SETTINGS`` per-child keys
  take one entry per child, up to 8 (PR #395), on top of 0.11.0.
- :class:`RomsNamelistV0_13_0` — the schema for ucla-roms **>= 0.13.0, < 0.14.0**.
  Adds ``v_sponge_trc`` to ``&V_SPONGE_SETTINGS`` (the sponge's tracer diffusivity),
  on top of 0.12.0.
- :class:`RomsNamelistV0_14_0` — the schema for ucla-roms **>= 0.14.0, < 0.15.0**.
  Adds ``wrt_avg_temp``/``wrt_avg_salt`` to ``&TS_OUTPUT_SETTINGS`` (write ``temp`` and
  ``salt`` to the averages file; ucla-roms PR #413), on top of 0.13.0.
- :class:`RomsNamelistV0_15_0` — the schema for ucla-roms **>= 0.15.0, < 0.16.0**.
  Adds the optional ``&IMPLICIT_FS`` group (the barotropic scheme: split-explicit
  or implicit free surface), on top of 0.14.0.
- :class:`RomsNamelistV0_16_0` — the schema for ucla-roms **>= 0.16.0, < 0.17.0**.
  Adds ``pio_direct_read`` to ``&PIO_SETTINGS`` (how the grid and initial/restart
  files are read; ucla-roms PR #462), on top of 0.15.0.
- :class:`RomsNamelistV0_17_0` — the schema for ucla-roms **>= 0.17.0, < 0.18.0**, the first
  release without ``cppdefs.opt`` (ucla-roms PRs #503-#521). Every former CPP key is
  a namelist setting, and the groups follow the release's template ``namelist.nml``:
  only eight groups and the keys marked "(required ...)" must be given. It merges
  ``&PERIODIC_SETTINGS``, ``&OPEN_BOUNDARY_SETTINGS`` and ``&UBIND_SETTINGS`` into
  ``&BOUNDARY_SETTINGS``, the three ``&..._CORRECTION`` groups into
  ``&SURFACE_RESTORING_SETTINGS``, and ``&RHO0_SETTINGS``, ``&LIN_RHO_EOS_SETTINGS``
  and ``eos`` into ``&EOS_SETTINGS``, ``&LATERAL_VISC_SETTINGS``, ``&TRACER_DIFF2``
  and ``&GAMMA2_SETTINGS`` into ``&HORIZONTAL_MIXING_SETTINGS``, and
  ``&REFERENCE_DATE_SETTINGS`` and ``&STDOUT_DIAG_SETTINGS`` into
  ``&TIME_STEPPING``, and adds ``&NUMERICS_SETTINGS`` and ``&NHMG_SETTINGS``.
  It subclasses :class:`RomsNamelistBase` and not the 0.16.0
  schema (:func:`namelist_schema_release` orders schemas), and refuses the names of
  :data:`RETIRED_IN_0_17_0`. Its :attr:`~RomsNamelistBase.reads_cppdefs_opt` is
  ``False``.
- :class:`RomsNamelistV0_18_0` — the schema for ucla-roms **>= 0.18.0**. Adds the
  optional ``&TRACER_ADVECTION_SETTINGS`` group (the horizontal and vertical
  advection schemes of the active and the passive tracers),
  ``marbl_tendency_limit`` to ``&MARBL_BIOGEOCHEMISTRY_SETTINGS``,
  ``bulk_tair_height`` and ``bulk_qair_height`` to ``&SURF_FRC_SETTINGS`` and
  ``lmd_vsmooth`` to ``&VERTICAL_MIXING_SETTINGS`` (ucla-roms PRs #568-#571), on
  top of 0.17.0.
- :class:`RomsNamelistOfflineV0_18_0` — the 0.18.0 schema plus the optional
  ``&OFFLINE_SETTINGS`` group of the ucla-roms offline branch, with the settings ROMS
  stops on with ``offline = .true.`` checked. It is not in the registry:
  :func:`namelist_schema_for_ref` returns it (:data:`UNRELEASED_NAMELIST_SCHEMA`) for
  every ref that is not a release tag or a commit hash, and a release tag or commit
  hash keeps its release's schema, which refuses the group.

Later breaking releases add a further ``RomsNamelistV<major>_<minor>_<patch>``
subclass following the same ``V<major>_<minor>_<patch>`` suffix convention.
:data:`NAMELIST_SCHEMA_REGISTRY` maps ``[lower, upper)`` ucla-roms version
ranges to the schema class that applies, and
:func:`namelist_schema_for_ref` selects the right class given a
``checkout_target`` (e.g. from :class:`~cstar.io.source_data.SourceData`).
``ROMSSimulation.roms_runtime_settings`` uses this selection to read the
runtime namelist, apply simulation overrides, and write the run-time copy.

The GPU application's namelist follows a separate, much shorter registry,
:data:`GPU_NAMELIST_SCHEMA_REGISTRY`, keyed on roms-marbl-gpu versions rather than
ucla-roms ones: a roms-marbl-gpu release reads the namelist vocabulary of one
ucla-roms release (:class:`RomsNamelistV0_11_0` up to v0.1.3-beta,
:class:`RomsGpuNamelistV0_2_0`, the CPU's 0.17.0 namelist with the GPU-only
groups, for 0.2.0 and 0.3.0, and from 0.3.1 :class:`RomsGpuNamelistV0_3_1`, the
0.18.0 one), and :func:`gpu_namelist_schema_for_ref` selects it from the pinned
roms-marbl-gpu ref.

Every group of a forge-produced namelist (which mirrors the pinned ucla-roms
namelist) is modeled. The models are strict (``extra="forbid"``): an unknown
group/key is rejected, catching drift/typos. A namelist that legitimately
carries other groups needs them added here; relax a model to ``extra="allow"``
for pass-through if strict validation is not wanted.

Per-field docstrings are transcribed from the ucla-roms reference
``src/namelist.nml`` (``! ...`` comments).

(C-Star Forge builds these from its settings dict — see
``cstar.applications.forge.namelist_model.build_namelist`` — and writes a ``namelist.nml``
that this model reads back.)
"""

from __future__ import annotations

import functools
import math
import re
import warnings
from collections.abc import Mapping
from typing import TYPE_CHECKING, Any, ClassVar, Final, Literal, NamedTuple, Self, cast

import f90nml
from pydantic import BaseModel, ConfigDict, Field, field_validator, model_validator

from cstar.base.gitutils import _describe_nearest_tag, _describe_remote_nearest_tag
from cstar.base.log import get_logger
from cstar.roms.outputs import (
    EXTRACT_CHILDREN_MAX,
    OCEAN_TIME_VARIABLE,
    child_name_problems,
)

if TYPE_CHECKING:
    from collections.abc import Iterable
    from pathlib import Path

log = get_logger(__name__)

# Fortran array bounds declared in ROMS src/marbl_driver.F90 for the namelist
# string lists (pinned ucla-roms commit). A list longer than these would
# overflow the declared array at run time.
MARBL_TRACERS_TO_WRITE_MAX = 40
MARBL_DIAGNOSTICS_TO_WRITE_MAX = 64

# ucla-roms releases with breaking namelist changes, as comparable version
# tuples (named so registry entries read as versions, not bare tuples).
UCLA_ROMS_0_4_0: Final[tuple[int, int, int]] = (0, 4, 0)
UCLA_ROMS_0_5_0: Final[tuple[int, int, int]] = (0, 5, 0)
UCLA_ROMS_0_6_0: Final[tuple[int, int, int]] = (0, 6, 0)
UCLA_ROMS_0_7_0: Final[tuple[int, int, int]] = (0, 7, 0)
UCLA_ROMS_0_9_0: Final[tuple[int, int, int]] = (0, 9, 0)
UCLA_ROMS_0_11_0: Final[tuple[int, int, int]] = (0, 11, 0)
UCLA_ROMS_0_12_0: Final[tuple[int, int, int]] = (0, 12, 0)
UCLA_ROMS_0_13_0: Final[tuple[int, int, int]] = (0, 13, 0)
UCLA_ROMS_0_14_0: Final[tuple[int, int, int]] = (0, 14, 0)
UCLA_ROMS_0_15_0: Final[tuple[int, int, int]] = (0, 15, 0)
UCLA_ROMS_0_16_0: Final[tuple[int, int, int]] = (0, 16, 0)
UCLA_ROMS_0_17_0: Final[tuple[int, int, int]] = (0, 17, 0)
UCLA_ROMS_0_18_0: Final[tuple[int, int, int]] = (0, 18, 0)


def _namelist_str_list(
    value: Any, *, max_len: int | None = None, name: str | None = None
) -> str | list[str]:
    """
    Normalize a namelist string-list field (e.g. ``marbl_tracers_to_write``).

    ROMS declares these as Fortran string arrays. A YAML sequence becomes a
    list of strings (``f90nml`` emits a multi-element array, ``= 'a', 'b'``); a
    scalar string or ``None`` becomes the string itself, with an empty/absent
    value rendered as ``''`` (ROMS reads an empty first entry as "none").

    If ``max_len`` is given and a list exceeds it, a warning is emitted (the
    list is still written as-is; ROMS would overflow its fixed-size array).
    """
    if isinstance(value, (list, tuple)):
        items = [str(x) for x in value]
        if max_len is not None and len(items) > max_len:
            warnings.warn(
                f"{name or 'namelist list'} has {len(items)} entries but ROMS "
                f"declares it with {max_len}; the model will overflow this array. "
                f"Trim the list in run-time-defaults.yml.",
                UserWarning,
                stacklevel=2,
            )
        return items if items else ""
    if value is None:
        return ""
    return str(value)


def _as_list(v: Any) -> list:
    """f90nml collapses single-element arrays to scalars on read; re-wrap."""
    if v is None:
        return []
    if isinstance(v, (list, tuple)):
        return list(v)
    return [v]


class _NmlGroup(BaseModel):
    # validate_assignment => edits in the read->edit->write flow are re-checked.
    # use_attribute_docstrings => the per-field docstrings below become the field
    # descriptions in the generated JSON schema.
    model_config: ClassVar[ConfigDict] = ConfigDict(
        extra="forbid", validate_assignment=True, use_attribute_docstrings=True
    )

    empty_value_keys: ClassVar[frozenset[str]] = frozenset()
    """The keys whose ``None`` is written as an empty value (``key = ,``). Anywhere
    else ``None`` means the key is not set, and :meth:`RomsNamelistBase.to_f90nml_dict`
    leaves it out."""

    omitted_at_defaults: ClassVar[bool] = False
    """Whether :meth:`RomsNamelistBase.to_f90nml_dict` leaves the group out while it
    equals its defaults: for a group one ROMS model reads and the other accepts
    and ignores, so a namelist that does not set it is written as the template."""


class SimulationNameSettings(_NmlGroup):
    output_root_name: str
    """Output file prefix (e.g. `roms_bgc.20120101120000.nc`)"""
    title: str
    """Title used in output metadata"""


class TimeStepping(_NmlGroup):
    ntimes: int
    """Number of time steps in this run"""
    dt: float
    """Time step (seconds)"""
    ndtfast: int
    """Number of fast time-steps per slow timestep"""
    ninfo: int
    """Number of steps between runtime diagnostics (STDOUT)"""


class ReferenceDateSettings(_NmlGroup):
    reference_date: list[int] = Field(default_factory=lambda: [2000, 1, 1])
    """Model reference date (t=0): year, month, day"""

    @field_validator("reference_date", mode="before")
    @classmethod
    def _wrap(cls, v: Any) -> list:
        """Re-wrap a scalar `reference_date` value into a list (f90nml read collapse)."""
        return _as_list(v)


class GridSettings(_NmlGroup):
    grdname: str
    """Grid file path"""


class SCoord(_NmlGroup):
    theta_s: float
    """S-coordinate surface stretching parameter"""
    theta_b: float
    """S-coordinate bottom stretching parameter"""
    hc: float
    """Critical depth (m)"""


class ParamSettings(_NmlGroup):
    np_xi: int
    """Number of processors following X"""
    np_eta: int
    """Number of processors following Y"""
    llm: int
    """Number of grid points in X"""
    mmm: int
    """Number of grid points in Y"""
    nz: int
    """Number of vertical levels"""
    nt_passive: int
    """Number of passive tracers"""
    nt_bgc: int
    """Number of BGC tracers"""


class ParamSettingsV0_4_0(ParamSettings):
    """``&PARAM_SETTINGS`` for ucla-roms >= 0.4.0: adds the passive CDR tracer counts.

    Both default to the Fortran initializer (0), so a namelist without them
    still validates. ROMS adds ``2*nt_cdr_oae + nt_cdr_dor`` tracers
    (``CDR_OAE_ALK<i>``/``CDR_OAE_DIC<i>`` pairs, ``CDR_DOR_DIC<i>``) to the total.
    """

    nt_cdr_oae: int = Field(default=0, ge=0)
    """Number of OAE (ALK-mimicking) passive CDR tracers"""
    nt_cdr_dor: int = Field(default=0, ge=0)
    """Number of DOR (DIC-mimicking) passive CDR tracers"""


class PioSettings(_NmlGroup):
    """Parallel-IO (PIO) library run-time settings (ucla-roms `&PIO_SETTINGS`)."""

    # Written empty when None: a namelist written outside a scheduler job keeps the
    # stride unset, for the launching job to fill (ROMSSimulation._fill_pio_stride).
    empty_value_keys: ClassVar[frozenset[str]] = frozenset({"pio_stride"})

    pio_stride: int | None = Field(default=1, ge=1)
    """Stride between MPI ranks assigned as PIO I/O tasks (requires PARALLEL_IO).

    ``None`` is an empty value in the file (``pio_stride = ,``), which ucla-roms
    reads as its own default of 1. For a PIO build, C-Star replaces it at launch
    with the ranks on one node, so that each node has one I/O task. A key absent
    from the file keeps the default of 1.
    """


PioDirectRead = Literal["on", "off", "verify"]
"""The read modes `pio_direct_read` offers (ucla-roms `&PIO_SETTINGS`), named once."""

PIO_DIRECT_READ_ON: Final[PioDirectRead] = "on"
"""The ucla-roms default: read directly where the file allows, else through PIO."""

PIO_DIRECT_READ_OFF: Final[PioDirectRead] = "off"
"""Read through PIO."""


class PioSettingsV0_16_0(PioSettings):
    """``&PIO_SETTINGS`` for ucla-roms >= 0.16.0: adds ``pio_direct_read``
    (ucla-roms PR #462). Its default is the Fortran initializer (``'on'``), so a
    namelist without the key reads the files directly, where releases before
    0.16.0 read them through PIO (``'off'``). It is read only in PARALLEL_IO
    builds.
    """

    pio_direct_read: PioDirectRead = Field(default=PIO_DIRECT_READ_ON)
    """Read the grid and initial/restart files directly with O_DIRECT when they are
    classic netCDF (CDF-1, CDF-2, CDF-5): 'on', 'off' (read through PIO), or
    'verify' (read both ways, report values that differ, run on PIO's values)"""


FsMode = Literal["split", "implicit"]
"""The barotropic schemes `&IMPLICIT_FS` offers (ucla-roms `fs_mode`), named once."""

FS_MODE_SPLIT: Final[FsMode] = "split"
"""The split-explicit fast loop: the scheme in use when `&IMPLICIT_FS` is absent."""


class ImplicitFsSettings(_NmlGroup):
    """Barotropic-mode scheme (ucla-roms `&IMPLICIT_FS`, ucla-roms >= 0.15.0).

    Optional in ucla-roms: an absent group means ``fs_mode = 'split'``. Only the
    five keys of the namelist template are modeled; the solver and development
    keys (``fs_maxit``, ``fs_precond``, ``fs_mg_*``, ...) keep their Fortran
    defaults and are deliberately not exposed.
    """

    fs_mode: FsMode = Field(default=FS_MODE_SPLIT)
    """'split' (step2d fast loop) | 'implicit'"""
    fs_nsub: int = Field(default=2, ge=1, le=4)
    """Implicit sub-steps of dt/fs_nsub per baroclinic step (1..4): more accurate tides (phase error / ~4 with 2), one solve per sub-step"""
    fs_rho_inf: float = Field(default=0.5, ge=0.0, lt=1.0)
    """Spectral radius at infinite omega dt, 0 <= fs_rho_inf < 1: 0 damps the fastest modes most (L-stable); 1 (Crank-Nicolson) is rejected"""
    fs_tol: float = Field(default=1.0e-8, gt=0.0)
    """Relative residual of the elliptic solve (volume is exact regardless)"""
    fs_verbose: int = Field(default=0, ge=0)
    """1 FS_SOLVE line per step, FS_COST cost table at the end; 2 + FS_VOL volume budget, FS_SRC source volumes (FS_SRC also with fs_mode = 'split') and FS_WALL closed-face velocities"""


class InitialConditions(_NmlGroup):
    inifile: str
    """Initial conditions (IC) file path"""


class ForcingFiles(_NmlGroup):
    frcfiles: list[str] = Field(default_factory=list)
    """Forcing file paths (e.g. boundary, surface flux, and river forcing)"""

    @field_validator("frcfiles", mode="before")
    @classmethod
    def _wrap(cls, v: Any) -> list:
        """Re-wrap a scalar `frcfiles` value into a list (f90nml read collapse)."""
        return _as_list(v)


class SurfFrcSettings(_NmlGroup):
    interp_bulk_frc: bool
    """Interpolate forcing from coarser input grid if T"""
    check_bulk_frc_units: bool
    """Check units of input vars if T"""
    interp_flux_frc: bool
    """Interpolate forcing from coarser input grid if T"""


SurfFrcType = Literal["bulk", "flux", "none"]
"""The surface-flux choices `surf_frc_type` offers (ucla-roms `&SURF_FRC_SETTINGS`)."""


class RiverFrcSettings(_NmlGroup):
    river_source: bool
    """T if river inputs used, else F"""
    river_analytical: bool
    """T if river inputs specified analytically"""
    nriv: int
    """Number of rivers"""


class TidalFrcSettings(_NmlGroup):
    bry_tides: bool
    """Barotropic tides at domain boundaries"""
    pot_tides: bool
    """Surface potential tides"""
    ana_tides: bool
    """Tidal forcing specified analytically"""
    ntides: int
    """Number of tidal constituents"""


class _BasicOutputSettingsCommon(_NmlGroup):
    wrt_file_his: bool
    """Write instantaneous ocean physical state to output"""
    output_period_his: float
    """Frequency of instantaneous output (s)"""
    nrpf_his: int
    """Number of time records in instantaneous output file"""
    wrt_z: bool
    """Include `zeta`"""
    wrt_ub: bool
    """Include `ubar`"""
    wrt_vb: bool
    """Include `vbar`"""
    wrt_u: bool
    """Include `u`"""
    wrt_v: bool
    """Include `v`"""
    wrt_r: bool
    """Include `rho`"""
    wrt_o: bool
    """Include `omega`"""
    wrt_w: bool
    """Include `w`"""
    wrt_akv: bool
    """Include `Akv`"""
    wrt_akt: bool
    """Include `Akt`"""
    wrt_aks: bool
    """Include `Aks`"""
    wrt_hbls: bool
    """Include `hbls`"""
    wrt_hbbl: bool
    """Include `hbbl`"""
    wrt_file_avg: bool
    """Write averages of ocean physical state to output"""
    output_period_avg: float
    """Frequency of averaged output/averaging period (s)"""
    nrpf_avg: int
    """Number of time records in averaged output file"""
    wrt_avg_z: bool
    """Include `zeta`"""
    wrt_avg_ub: bool
    """Include `ubar`"""
    wrt_avg_vb: bool
    """Include `vbar`"""
    wrt_avg_u: bool
    """Include `u`"""
    wrt_avg_v: bool
    """Include `v`"""
    wrt_avg_r: bool
    """Include `rho`"""
    wrt_avg_o: bool
    """Include `omega`"""
    wrt_avg_w: bool
    """Include `w`"""
    wrt_avg_akv: bool
    """Include `Akv`"""
    wrt_avg_akt: bool
    """Include `Akt`"""
    wrt_avg_aks: bool
    """Include `Aks`"""
    wrt_avg_hbls: bool
    """Include `hbls`"""
    wrt_avg_hbbl: bool
    """Include `hbbl`"""
    wrt_file_rst: bool
    """Write restart files (containing full model state)"""
    monthly_restarts: bool
    """Write restart files at start of calendar month"""
    output_period_rst: float
    """Write restart files at regular frequency (s)"""


class BasicOutputSettings(_BasicOutputSettingsCommon):
    """``&BASIC_OUTPUT_SETTINGS`` for ucla-roms < 0.5.0."""

    nrpf_rst: int
    """Number of time records in restart files"""


class BasicOutputSettingsV0_5_0(_BasicOutputSettingsCommon):
    """``&BASIC_OUTPUT_SETTINGS`` for ucla-roms >= 0.5.0.

    ``nrpf_rst`` was removed in ucla-roms 0.5.0 (PR #336): the restart
    record count is now hardcoded in Fortran rather than namelist-configurable.
    """


class TsOutputSettings(_NmlGroup):
    wrt_temp: bool
    """Include `temp` in history files"""
    wrt_salt: bool
    """Include `salt` in history files"""
    wrt_temp_dia: bool
    """Include temperature terms in the diagnostics file (needs diag_trc)"""
    wrt_salt_dia: bool
    """Include salinity terms in the diagnostics file (needs diag_trc)"""


class TsOutputSettingsV0_14_0(TsOutputSettings):
    """``&TS_OUTPUT_SETTINGS`` for ucla-roms >= 0.14.0: adds the averages-file
    switches for ``temp`` and ``salt`` (ucla-roms PR #413). Their defaults equal
    the Fortran initializers (``.false.``), so a namelist without the keys runs
    as before. They take effect only with ``wrt_file_avg``. With MARBL, tracers
    named in ``marbl_tracers_to_write`` (every tracer when it is empty) are
    still added to history and averages files on top of these settings.
    """

    wrt_avg_temp: bool = Field(default=False)
    """Include `temp` in averages files"""
    wrt_avg_salt: bool = Field(default=False)
    """Include `salt` in averages files"""


class FrcOutputSettings(_NmlGroup):
    wrt_frc: bool
    """Write model forcing to its own output file"""
    wrt_frc_avg: bool
    """Forcing output averaged (T) or instantaneous (F)"""
    output_period_frc: float
    """Frequency/averaging period of forcing output"""
    nrpf_frc: int
    """Number of time records in forcing files"""


def per_child_value(values: list[Any]) -> Any:
    return values[0] if len(values) == 1 else values


def extract_root_name_problems(roots: Any) -> list[str]:
    return [
        f"extract_root_name entry {i} ({root!r}): {problem}"
        for i, root in enumerate(_as_list(roots))
        for problem in child_name_problems(str(root).rsplit("/", 1)[-1])
    ]


class _ExtractDataSettingsCommon(_NmlGroup):
    """The ``&EXTRACT_DATA_SETTINGS`` keys every release reads as one value;
    the per-child keys are on :class:`ExtractDataSettings` (one child) and
    :class:`ExtractDataSettingsV0_12_0` (up to 8).
    """

    do_extract: bool
    """Generate boundary files for a nested domain"""
    output_period_extract: float
    """How often to output these files"""
    nrpf_extract: int
    """Number of time records per file"""


class ExtractDataSettings(_ExtractDataSettingsCommon):
    """``&EXTRACT_DATA_SETTINGS`` for ucla-roms < 0.12.0: one child domain."""

    extract_file: str
    """File path containing nesting info"""
    n_chd: int
    """Number of vertical levels in nested domain"""
    theta_s_chd: float
    """`theta_s` of nested domain"""
    theta_b_chd: float
    """`theta_b` of nested domain"""
    hc_chd: float
    """`hc` of nested domain"""
    extract_root_name: str = "child"
    """Root name (filename prefix) for extracted child boundary files"""


_EXTRACT_PER_CHILD_KEYS: Final = (
    "extract_file",
    "n_chd",
    "theta_s_chd",
    "theta_b_chd",
    "hc_chd",
    "extract_root_name",
)


class ExtractDataSettingsV0_12_0(_ExtractDataSettingsCommon):
    """``&EXTRACT_DATA_SETTINGS`` for ucla-roms >= 0.12.0: boundary data for up to
    :data:`EXTRACT_CHILDREN_MAX` child domains (ucla-roms PR #395).

    The per-child keys take one entry per child, in the same order; the children
    are the ``extract_file`` entries. A single value sets child 1 only, as before,
    and is written back as a single value, so a one-child namelist is unchanged.
    Checked here, when ``do_extract`` is on, are the rules ROMS stops on in every
    build: each child after the first has its own ``N_chd``, ``theta_s_chd``,
    ``theta_b_chd`` and ``hc_chd`` (only child 1 has defaults), and no array is
    longer than ``max_extract_chd``. The rules that depend on ``PARALLEL_IO``
    (a distinct ``extract_root_name`` per child with it, one ``N_chd`` for all
    children without it) are left to ROMS.
    """

    do_extract: bool
    """Generate boundary files for nested domains"""
    extract_file: str | list[str]
    """File path(s) containing nesting info"""
    n_chd: int | list[int]
    """Number of vertical levels in nested domain(s)"""
    theta_s_chd: float | list[float]
    """`theta_s` of nested domain(s)"""
    theta_b_chd: float | list[float]
    """`theta_b` of nested domain(s)"""
    hc_chd: float | list[float]
    """`hc` of nested domain(s)"""
    extract_root_name: str | list[str] = Field(default="child")
    """Output file root(s) (PARALLEL_IO)"""

    @model_validator(mode="after")
    def _check_children(self) -> Self:
        """Reject a per-child layout ROMS stops on at startup (see the class
        docstring), reporting every problem at once.
        """
        values = {key: getattr(self, key) for key in _EXTRACT_PER_CHILD_KEYS}
        if problems := extract_children_problems(values, self.do_extract):
            raise ValueError("; ".join(problems))
        return self


def extract_children_problems(values: Mapping[str, Any], do_extract: bool) -> list[str]:
    entries = {key: _as_list(values[key]) for key in _EXTRACT_PER_CHILD_KEYS}
    problems = [
        f"{key} has {len(entry)} entries; ucla-roms reads at most "
        f"{EXTRACT_CHILDREN_MAX} (max_extract_chd)"
        for key, entry in entries.items()
        if len(entry) > EXTRACT_CHILDREN_MAX
    ]
    n_children = len(entries["extract_file"])
    if do_extract and n_children > 1:
        if any(not str(f).strip() for f in entries["extract_file"]):
            problems.append(
                "extract_file has a blank entry; each child domain needs its "
                "nesting file"
            )
        problems.extend(
            f"{key} has {len(entries[key])} entries for {n_children} child "
            "domains (extract_file); give one per child"
            for key in ("n_chd", "theta_s_chd", "theta_b_chd", "hc_chd")
            if len(entries[key]) != n_children
        )
        roots = entries["extract_root_name"]
        if isinstance(values["extract_root_name"], list) and len(roots) != n_children:
            problems.append(
                f"extract_root_name has {len(roots)} entries for {n_children} "
                "child domains (extract_file); give one per child"
            )
    return problems


class _SpongeTuneSettingsCommon(_NmlGroup):
    """The ``&SPONGE_TUNE_SETTINGS`` keys every release shares.

    The switch is the one key that differs (``ub_tune`` before ucla-roms 0.17.0,
    ``apply_sponge_tune`` from it on), and a subclass cannot drop a field, so each
    release's group is this class plus its own switch.
    """

    sponge_timescale: float
    """Filtering time scale (s)"""
    wrt_sponge: bool
    """Write out sponge tuning values"""
    sponge_avg: bool
    """Sponge tuning output averaged (T) or instantaneous (F)"""
    nrpf_sponge: int
    """Number of records per sponge file"""
    output_period_sponge: float
    """Output frequency of sponge tuning file"""


class _UbTuneSwitch(_NmlGroup):
    ub_tune: bool
    """Tune boundary "sponge" to match parent bry conditions"""


# The switch is a separate base, listed last, so that `ub_tune` stays the first key
# written (pydantic orders fields from the last base to the first).
class SpongeTuneSettings(_SpongeTuneSettingsCommon, _UbTuneSwitch):
    """``&SPONGE_TUNE_SETTINGS`` before ucla-roms 0.17.0, where the switch is ``ub_tune``."""


class CalcPflxSettings(_NmlGroup):
    calc_pflx: bool
    """Enable baroclinic pressure flux calculation"""
    pflx_timescale: float
    """Timescale for filtering pressure fluxes (s)"""


class ZsliceSettings(_NmlGroup):
    do_zslice: bool
    """Output certain variables on regular z-levels"""
    zslice_avg: bool
    """Averaged output (T) or instantaneous (F)"""
    wrt_t_zslice: bool
    """Write tracers to z-level output"""
    wrt_u_zslice: bool
    """Write zonal velocity to z-level output"""
    wrt_v_zslice: bool
    """Write meridional velocity to z-level output"""
    output_period_zslice: float
    """Frequency of z-level output"""
    nrpf_zslice: int
    """Number of records per file"""
    ndep: int
    """Number of depth levels on which to write"""
    vecdep: list[float]
    """Depths of levels on which to write"""
    nt_zslice: int
    """Number of tracers to include"""
    trc2zsc: list[int]
    """Indices of tracers to include"""

    @field_validator("vecdep", "trc2zsc", mode="before")
    @classmethod
    def _wrap(cls, v: Any) -> list:
        """Re-wrap scalar `vecdep`/`trc2zsc` values into lists (f90nml read collapse)."""
        return _as_list(v)


class BgcSettings(_NmlGroup):
    interp_bgc_frc: bool
    """Interpolate forcing from coarser input grid if T"""
    wrt_bgc_his: bool
    """Write instantaneous BGC tracers to output"""
    output_period_bgc_his: float
    """Frequency of instantaneous BGC output (s)"""
    nrpf_bgc_his: int
    """Number of time records per BGC output file"""
    wrt_bgc_avg: bool
    """Write averaged BGC tracers to output"""
    output_period_bgc_avg: float
    """Output frequency/averaging period (s)"""
    nrpf_bgc_avg: int
    """Number of time records per BGC average file"""
    wrt_bgc_dia_his: bool
    """Write instantaneous BGC diagnostics to output"""
    output_period_bgc_his_dia: float
    """Frequency of diagnostics output (s)"""
    nrpf_bgc_his_dia: int
    """Number of time records per BGC diagnostics file"""
    wrt_bgc_dia_avg: bool
    """Write averaged BGC diagnostics to output"""
    output_period_bgc_avg_dia: float
    """Frequency/period of averaged diagnostic output"""
    nrpf_bgc_avg_dia: int
    """Number of time records per BGC diagnostics file"""
    xco2air_default: float
    """Atmospheric xCO2 (ppm) when PCO2AIR_FORCING is off"""


class MarblBiogeochemistrySettings(_NmlGroup):
    marbl_config_file: str = "marbl_in"
    """MARBL configuration file"""
    marbl_tracers_to_write: list[str] | str = ""
    """MARBL tracers to include in BGC output"""
    marbl_diagnostics_to_write: list[str] | str = ""
    """MARBL diagnostics to include in BGC output"""
    marbl_timestep: float = 3600.0
    """Desired MARBL timestep (s); ROMS derives the step ratio from `dt`"""

    @field_validator("marbl_tracers_to_write", mode="before")
    @classmethod
    def _tracers(cls, v: Any) -> str | list[str]:
        """Normalize `marbl_tracers_to_write` into a namelist string list."""
        return _namelist_str_list(
            v, max_len=MARBL_TRACERS_TO_WRITE_MAX, name="marbl_tracers_to_write"
        )

    @field_validator("marbl_diagnostics_to_write", mode="before")
    @classmethod
    def _diags(cls, v: Any) -> str | list[str]:
        """Normalize `marbl_diagnostics_to_write` into a namelist string list."""
        return _namelist_str_list(
            v, max_len=MARBL_DIAGNOSTICS_TO_WRITE_MAX, name="marbl_diagnostics_to_write"
        )


class MarblBiogeochemistrySettingsV0_11_0(MarblBiogeochemistrySettings):
    """``&MARBL_BIOGEOCHEMISTRY_SETTINGS`` for ucla-roms >= 0.11.0: adds the
    constant-iron option (ucla-roms PR #391).

    ROMS spells the keys ``use_constant_Fe``/``constant_Fe_value``; the fields
    are lowercase because f90nml lowercases namelist keys on read and write
    (Fortran is case-insensitive). Both default to the ucla-roms reference
    values, so a namelist without them still validates. ROMS stops on a negative
    ``constant_Fe_value`` when the option is on.
    """

    use_constant_fe: bool = Field(default=False)
    """Hold MARBL's dissolved iron (Fe) at constant_Fe_value everywhere, overriding MARBL, transport and inputs"""
    constant_fe_value: float = Field(default=3.0e-3, ge=0.0)
    """Fe imposed when use_constant_Fe (mmol/m^3, Fe's units; 1 nM = 1e-3)"""


class MarblBiogeochemistrySettingsV0_17_0(MarblBiogeochemistrySettingsV0_11_0):
    """``&MARBL_BIOGEOCHEMISTRY_SETTINGS`` for ucla-roms >= 0.17.0: adds
    ``use_marbl``, the former cpp key MARBL (now also the build option
    ``make MARBL=yes``), and takes the forcing keys of ``&BGC_SETTINGS``
    (``interp_bgc_frc``, ``use_xco2air_forcing``, ``xco2air_default``,
    ``use_nox_forcing``, ``use_nhy_forcing``; the three ``use_*`` are the former
    cpp keys PCO2AIR_FORCING, NOX_FORCING and NHY_FORCING).
    """

    use_marbl: bool = Field(default=False)
    """Run MARBL (needs a build made with make MARBL=yes); nt_bgc must be its tracer count"""
    interp_bgc_frc: bool = Field(default=False)
    """Interpolate forcing from coarser input grid if T"""
    use_xco2air_forcing: bool = Field(default=True)
    """Read xco2_air and xco2_air_alt from the forcing files; if F, use xco2air_default"""
    xco2air_default: float = Field(default=284.7)
    """Atmospheric xCO2 (ppm) when use_xco2air_forcing = F"""
    use_nox_forcing: bool = Field(default=True)
    """Read nox (NOx deposition) from the forcing files; if F, none"""
    use_nhy_forcing: bool = Field(default=True)
    """Read nhy (NHy deposition) from the forcing files; if F, none"""


class CdrFrcSettings(_NmlGroup):
    cdr_source: bool
    """Apply CDR perturbation (T) or not (F)"""
    cdr_file: str
    """File path to CDR perturbation"""
    cdr_ncdr_parm: int
    """Number of CDR releases if `3D`/`parameterized`"""
    cdr_nz_chd: int
    """Number of vertical levels in CDR forcing"""
    cdr_forcing_depth_profiles: bool
    """Apply CDR forcing from a depth profile"""
    cdr_forcing_3d: bool
    """Apply CDR forcing from a fully 3D distribution"""
    cdr_forcing_parameterized: bool
    """Apply CDR forcing from Gaussian parameters"""
    cdr_time_interpolation: bool
    """Interpolate linearly between forcing records"""
    cdr_relocate_to_wet_pts: bool
    """Relocate CDR perturbation to sea if on land"""
    cdr_volume: bool
    """Read in volume flux/tracer concentration"""


class CdrOutputSettings(_NmlGroup):
    do_cdr_output: bool
    """Output CDR-relevant fields"""
    wrt_cdr_avg: bool
    """Write averaged (T) or instantaneous (F) output"""
    cdr_monthly_averages: bool
    """Write averaged outputs per calendar month"""
    output_period_cdr: float
    """Frequency of CDR-relevant output"""
    nrpf_cdr: int
    """Time records per output file"""


class CdrTracerOutputSettings(_NmlGroup):
    """``&CDR_TRACER_OUTPUT_SETTINGS`` for ucla-roms >= 0.7.0 (PR #351).

    Dedicated output stream for the CDR tracers (``CDR_OAE_ALK``/``CDR_OAE_DIC``
    and ``CDR_DOR_DIC``). Requires the ``CDR_FORCING`` cppkey; ucla-roms 0.7.0
    and 0.8.0 also compile it only with ``MARBL``, although the tracers do not
    depend on MARBL (guard bug reported upstream).
    Every field carries the ucla-roms reference default so the group can be
    omitted from an older namelist and still validate. Superseded in ucla-roms
    0.9.0 by :class:`CdrLiteOutputSettings`.
    """

    do_cdr_tracer_output: bool = False
    """Output dedicated CDR tracers"""
    wrt_cdr_trc_avg: bool = True
    """Write averaged (T) or instantaneous (F)"""
    cdr_trc_monthly_averages: bool = False
    """Write averaged outputs per calendar month"""
    output_period_cdr_trc: float = 3600.0
    """Frequency of CDR tracer output (s)"""
    nrpf_cdr_trc: int = 4
    """Time records per output file"""
    wrt_tracers: bool = True
    """Write CDR tracer concentrations"""
    wrt_vertical_integrals: bool = True
    """Write int_z_* fields"""
    wrt_thickness_weighted: bool = True
    """Write h* and h*_avg fields"""
    wrt_sources: bool = True
    """Write *_source fields (if cdr_source)"""
    wrt_alk: bool = True
    """Write CDR_OAE_ALK and its variants"""
    wrt_dic: bool = True
    """Write CDR_OAE_DIC, CDR_DOR_DIC and variants"""


class CdrLiteSettings(_NmlGroup):
    """``&CDR_LITE_SETTINGS`` for ucla-roms >= 0.9.0.

    Optional group, read only under the ``CDR_LITE`` cppkey (``surf_flux.F90``);
    it is ignored in a build without it. Every field carries the ucla-roms
    reference default so the group can be omitted and still validate.
    """

    cdr_online_carbonate_sensitivity: bool = False
    """Compute the carbonate sensitivities (beta = dDIC/dCO2, eta = dDIC/dALK)
    of the linearized air-sea CO2 flux of the CDR_LITE DIC tracers online each
    step from the model's ALT_CO2 (no-CDR) surface state (needs MARBL), instead
    of reading ddic_dco2/ddic_dalk from the forcing files. Assumes ALT_CO2 sees
    the same atmosphere as DIC/ALK: with PCO2AIR_FORCING, xco2_air_alt must
    equal xco2_air in the forcing files."""


class CdrLiteSettingsV0_12_0(CdrLiteSettings):
    """``&CDR_LITE_SETTINGS`` for ucla-roms >= 0.12.0: adds the time-interpolation
    switch for the carbonate sensitivities read from forcing files (ucla-roms
    PR #396). Its default, on, is what earlier releases always did.
    """

    cdr_carbonate_sensitivity_time_interpolation: bool = Field(default=True)
    """Applies to ddic_dco2/ddic_dalk read from frcfiles: if .true. (default),
    they are interpolated linearly in time between the two bracketing records;
    if .false., each record is held until the next one starts. It has no effect
    with the online option."""


class CdrLiteOutputSettings(_NmlGroup):
    """``&CDR_LITE_OUTPUT_SETTINGS`` for ucla-roms >= 0.9.0 (PR #372).

    Dedicated output stream for the CDR_LITE tracers (``CDR_OAE_ALK``/
    ``CDR_OAE_DIC`` and ``CDR_DOR_DIC``); the 0.9.0 rename of
    ``&CDR_TRACER_OUTPUT_SETTINGS`` (:class:`CdrTracerOutputSettings`), kept as
    a separate class because that one is frozen for ucla-roms 0.7/0.8. Compiled
    and read unconditionally (with or without MARBL), but ucla-roms aborts at
    init if ``do_cdr_lite_output`` is set with ``nt_cdr_oae + nt_cdr_dor == 0``
    in ``&PARAM_SETTINGS``; the ``*_source`` fields need CDR_FORCING (and MARBL
    only before ucla-roms 0.9.1).
    Every field carries the ucla-roms reference default so the group can be
    omitted and still validate.
    """

    do_cdr_lite_output: bool = False
    """Output CDR_LITE tracers"""
    wrt_cdr_lite_avg: bool = True
    """Write averaged (T) or instantaneous (F)"""
    cdr_lite_monthly_averages: bool = False
    """Write averaged outputs per calendar month"""
    output_period_cdr_lite: float = 3600.0
    """Frequency of CDR_LITE tracer output (s)"""
    nrpf_cdr_lite: int = 4
    """Time records per output file"""
    wrt_tracers: bool = True
    """Write CDR_LITE tracer concentrations"""
    wrt_vertical_integrals: bool = True
    """Write int_z_* fields"""
    wrt_thickness_weighted: bool = True
    """Write h* and h*_avg fields"""
    wrt_sources: bool = True
    """Write *_source fields (if cdr_source)"""
    wrt_alk: bool = True
    """Write CDR_OAE_ALK and its variants"""
    wrt_dic: bool = True
    """Write CDR_OAE_DIC, CDR_DOR_DIC and variants"""
    wrt_gas_exchange: bool = False
    """Write FG_CDR_*_DIC: air-sea CO2 flux into each CDR_LITE DIC tracer
    (mmol/m^2/s, + into ocean)"""


class CdrGasExchOutputSettings(_NmlGroup):
    """``&CDR_GAS_EXCH_OUTPUT_SETTINGS`` for ucla-roms >= 0.7.0 (PR #351).

    Dedicated output stream for the gas-exchange sensitivities ``ddic_dco2``
    (beta) and ``ddic_dalk`` (eta), which PR #351 moved out of the
    ``&CDR_OUTPUT_SETTINGS`` stream. Requires the ``MARBL`` and
    ``CDR_FORCING`` cppkeys. Every field carries the ucla-roms reference
    default so the group can be omitted from an older namelist and still
    validate.
    """

    do_cdr_gas_exch_output: bool = False
    """Output CDR gas-exchange sensitivities"""
    wrt_cdr_gas_avg: bool = True
    """Write averaged (T) or instantaneous (F)"""
    cdr_gas_monthly_averages: bool = False
    """Write averaged outputs per calendar month"""
    output_period_cdr_gas: float = 3600.0
    """Frequency of CDR gas-exch output (s)"""
    nrpf_cdr_gas: int = 4
    """Time records per output file"""


class UpscaleSettings(_NmlGroup):
    do_upscale: bool
    """Record CDR tracer fluxes thru domain boundaries"""
    nrpf_uscl: int
    """Number of records per file"""
    output_period_uscl: float
    """Output frequency"""


class LinRhoEosSettings(_NmlGroup):
    tcoef: float
    """Thermal expansion coefficient (kg/m2/K)"""
    t0: float
    """Reference temperature (*C)"""
    scoef: float
    """Saline contraction coefficient (kg/m3/psu)"""
    s0: float
    """Reference salinity (psu)"""


class Rho0Settings(_NmlGroup):
    rho0: float
    """Boussinesq reference density (kg/m3)"""


class Gamma2Settings(_NmlGroup):
    gamma2: float
    """Slipperiness parameter (free-slip = +1, no-slip = -1)"""


class TracerDiff2(_NmlGroup):
    """``&TRACER_DIFF2``: read only under ``SOLVE3D`` and ``TS_DIF2``.

    ucla-roms < 0.9.0 never read this group (an ``#if define`` typo in
    ``scalars.F90``), so a nonzero ``tnu2`` only takes effect from 0.9.0, where
    it is required in ``TS_DIF2`` builds. At most one value per tracer.
    """

    tnu2: list[float]
    """Horizontal Laplacian diffusion (m2/s) for each tracer"""

    @field_validator("tnu2", mode="before")
    @classmethod
    def _wrap(cls, v: Any) -> list:
        """Re-wrap a scalar `tnu2` value into a list (f90nml read collapse)."""
        return _as_list(v)


class BottomDragSettings(_NmlGroup):
    rdrg: float
    """Linear bottom drag co-efficient (m/s)"""
    rdrg2: float
    """Quadratic bottom drag co-efficient (dimensionless)"""
    zob: float
    """Bottom roughness height (m)"""


class BottomDragSettingsV0_17_0(BottomDragSettings):
    """``&BOTTOM_DRAG_SETTINGS`` for ucla-roms >= 0.17.0: adds ``linear_drag``, the
    former cpp key LINEAR_DRAG_ONLY (Fortran initializer ``.false.``,
    ``src/scalars.F90``).
    """

    linear_drag: bool = Field(default=False)
    """T: linear drag rdrg only (no quadratic or log-layer drag)"""


class VerticalMixingSettings(_NmlGroup):
    akv_bak: float
    """Vertical viscosity (m2/s)"""
    akt_bak: list[float]
    """Vertical mixing (m2/s) for each tracer"""

    @field_validator("akt_bak", mode="before")
    @classmethod
    def _wrap(cls, v: Any) -> list:
        """Re-wrap a scalar `akt_bak` value into a list (f90nml read collapse)."""
        return _as_list(v)


class LateralViscSettings(_NmlGroup):
    visc2: float
    """Horizontal Laplacian kinematic viscosity (m2/s)"""


class UbindSettings(_NmlGroup):
    ubind: float
    """Open boundary binding velocity (m/s)"""


class VSpongeSettings(_NmlGroup):
    v_sponge: float
    """Maximum viscosity in sponge layer (m2/s)"""


class VSpongeSettingsV0_13_0(VSpongeSettings):
    """``&V_SPONGE_SETTINGS`` for ucla-roms >= 0.13.0: adds the sponge's tracer
    diffusivity. A negative value, its default, gives tracers ``v_sponge`` (what
    earlier releases always did). Read only with the SPONGE cppkey, like
    ``v_sponge``. Negative values are valid, so there is no bound.
    """

    v_sponge_trc: float = Field(default=-1.0)
    """Maximum tracer diffusivity in sponge layer (m2/s); 0 for a sponge on currents only, negative for the same as v_sponge"""


SpongeProfile = Literal["linear", "cosine"]
"""The sponge profiles `sponge_profile` offers (ucla-roms `&V_SPONGE_SETTINGS`)."""


class SssCorrection(_NmlGroup):
    dsssdt: float
    """SSS correction co-efficient as piston velocity (cm/day)"""


class SstCorrection(_NmlGroup):
    dsstdt: float
    """SST correction co-efficient as piston velocity (cm/day)"""


class DicAlkCorrection(_NmlGroup):
    dcdt: float
    """DIC/ALK correction co-efficient as piston velocity (cm/day)"""


class DiagnosticsSettings(_NmlGroup):
    diag_avg: bool
    """Output physics diags as avgs (T) or snapshots (F)"""
    diag_uv: bool
    """Output momentum diagnostics"""
    diag_trc: bool
    """Output tracer diagnostics"""
    output_period_diag: int
    """Output frequency (s); an integer in ucla-roms (``integer(kind=4)``)"""
    nrpf_diag: int
    """Number of records per output file"""


class StdoutDiagSettings(_NmlGroup):
    # code_check_mode lives only here (ROMS &STDOUT_DIAG_SETTINGS), not in
    # &DIAGNOSTICS_SETTINGS.
    code_check_mode: bool
    """Diagnostics in stdout formatted for code testing"""


class RandomOutputSettings(_NmlGroup):
    do_random: bool
    """Output user-customized output fields"""
    output_period_random: float
    """Frequency of custom output (s)"""
    nrpf_random: int
    """Number of records per output file"""


class SurfFlxOutputSettings(_NmlGroup):
    wrt_smflx: bool
    """Output surface momentum flux"""
    wrt_stflx: bool
    """Output surface tracer flux"""
    wrt_rstflx: bool
    """Output surface restoring flux (already accounted in stflx)"""
    wrt_swflx: bool
    """Output surface water flux (P-E)"""
    sflx_avg: bool
    """Output average (T) or instantaneous (F) fields"""
    output_period_sflx: float
    """Frequency of surface flux output (s)"""
    nrpf_sflx: int
    """Number of records per surface flux file"""


class PipeFrcSettings(_NmlGroup):
    pipe_source: bool
    """T if pipe inputs used, else F"""
    p_analytical: bool
    """T if pipe inputs specified analytically"""
    npip: int
    """Number of pipe inputs"""


class _ParticlesSettingsCommon(_NmlGroup):
    floats: bool
    """Release Lagrangian particles (T) or not (F)"""
    np: int
    """Local number of particles"""
    extra_space_fac: float
    """Buffer space to receive extra exchanged particles"""
    exchange_facx: float
    """Maximum number of particles for transfer in N-S"""
    exchange_facy: float
    """Maximum number of particles for transfer in E-W"""
    exchange_facc: float
    """Maximum number of particles for transfer in corners"""
    ppm3: float
    """Target particles per cubic meter"""
    pmin: int
    """Minimum of allocated space for particle array"""


class ParticlesSettings(_ParticlesSettingsCommon):
    """``&PARTICLES_SETTINGS`` for ucla-roms < 0.5.0.

    ``output_period``/``nrpf`` are appended after the common fields, which
    moves them to the end of the written ``&PARTICLES_SETTINGS`` group
    relative to the original field order. This is a cosmetic-only change:
    Fortran namelist reads are key-order-independent.
    """

    output_period: float
    """Frequency of outputs"""
    nrpf: int
    """Number of records per file"""


class ParticlesSettingsV0_5_0(_ParticlesSettingsCommon):
    """``&PARTICLES_SETTINGS`` for ucla-roms >= 0.5.0.

    ucla-roms 0.5.0 (PR #336) renamed ``output_period`` to
    ``output_period_particles`` and ``nrpf`` to ``nrpf_particles``.
    """

    output_period_particles: float
    """Frequency of outputs"""
    nrpf_particles: int
    """Number of records per file"""


ObcM2 = Literal["flather", "specified", "gradient"]
"""The `obc_m2` schemes for zeta, ubar and vbar (ucla-roms `&BOUNDARY_SETTINGS`)."""
ObcM3 = Literal["orlanski", "gradient"]
"""The `obc_m3` schemes for u and v (ucla-roms `&BOUNDARY_SETTINGS`)."""
ObcT = Literal["orlanski", "gradient"]
"""The `obc_t` schemes for the tracers (ucla-roms `&BOUNDARY_SETTINGS`)."""
ObcRad = Literal["oblique", "normal", "npo"]
"""The `obc_rad` phase-speed choices of the orlanski scheme (ucla-roms `&BOUNDARY_SETTINGS`)."""


EosType = Literal["nonlinear", "linear"]
"""The equations of state `eos` offers (ucla-roms `&EOS_SETTINGS`)."""


class NhmgSettings(_NmlGroup):
    """Non-hydrostatic solver (ucla-roms `&NHMG_SETTINGS`, ucla-roms >= 0.17.0).

    Optional in ucla-roms: without the group ``nhmg`` is off. The library is
    always built; ``nhmg = .true.`` switches it on (the former cpp key NHMG).
    Untested and unmaintained upstream; ROMS stops with ``fs_mode = 'implicit'``
    or ``mpi_masking``. The default is the Fortran initializer
    (``src/nhmg_settings_mod.F90``).
    """

    nhmg: bool = Field(default=False)
    """Non-hydrostatic solver on (T) or off (F)"""


VmixScheme = Literal["lmd", "background", "analytical"]
"""The vertical-mixing schemes `vmix_scheme` offers (ucla-roms `&VERTICAL_MIXING_SETTINGS`)."""

CdrForcingType = Literal["parameterized", "depth_profiles", "3d"]
"""The release forms `cdr_forcing_type` offers (ucla-roms `&CDR_FRC_SETTINGS`); the
empty string it has by default is not one, and ROMS stops on it with `cdr_source`."""


# ---- Groups of ucla-roms >= 0.17.0 (RomsNamelistV0_17_0). The template namelist
# (`src/namelist.nml`) lists every group; all but eight may be left out, and every
# key not marked "(required ...)" may be too, so each default below is the template's
# value, which is the code default.


class SimulationNameSettingsV0_17_0(SimulationNameSettings):
    """``&SIMULATION_NAME_SETTINGS`` for ucla-roms >= 0.17.0: every key has a default."""

    output_root_name: str = Field(default="roms")
    """output file prefix (e.g. `roms_bgc.20120101120000.nc`)"""
    title: str = Field(default="my roms run")
    """title used in output metadata"""


class ParamSettingsV0_17_0(ParamSettingsV0_4_0):
    """``&PARAM_SETTINGS`` for ucla-roms >= 0.17.0: adds ``salinity`` and ``mpi_masking`` (former cpp keys SALINITY and MPI_MASKING), and gives every key but ``llm``, ``mmm`` and ``nz`` a default."""

    np_xi: int = Field(default=1)
    """Number of processors following X"""
    np_eta: int = Field(default=1)
    """Number of processors following Y"""
    nt_passive: int = Field(default=0)
    """Number of passive tracers; must be named passive_tracer1, etc."""
    nt_cdr_oae: int = Field(default=0, ge=0)
    """Number of OAE (ALK-mimicking) passive CDR_LITE tracers"""
    nt_cdr_dor: int = Field(default=0, ge=0)
    """Number of DOR (DIC-mimicking) passive CDR_LITE tracers"""
    nt_bgc: int = Field(default=0)
    """Number of BGC tracers (32 with MARBL)"""
    salinity: bool = Field(default=True)
    """Carry salinity; .false. for temperature-only cases"""
    mpi_masking: bool = Field(default=False)
    """Choose NP_XI x NP_ETA at start-up from the land mask, without all-land tiles; needs a build with PIO (make PIO=yes) and a joined grid file"""


class SurfFrcSettingsV0_17_0(SurfFrcSettings):
    """``&SURF_FRC_SETTINGS`` for ucla-roms >= 0.17.0: adds ``surf_frc_type`` (former cpp keys BULK_FRC/ANA_*FLUX); the restoring switches moved to ``&SURFACE_RESTORING_SETTINGS``. ROMS stops on any other ``surf_frc_type``."""

    surf_frc_type: SurfFrcType = Field(default="bulk")
    """Surface fluxes: 'bulk' (bulk formulae), 'flux' (read from the forcing files) or 'none' (all zero)"""
    interp_bulk_frc: bool = Field(default=False)
    """Interpolate bulk forcing from coarser input grid if T"""
    check_bulk_frc_units: bool = Field(default=False)
    """Check units of input vars if T (bulk forcing)"""
    interp_flux_frc: bool = Field(default=False)
    """Interpolate flux forcing from coarser input grid if T"""


class RiverFrcSettingsV0_17_0(RiverFrcSettings):
    river_source: bool = Field(default=False)
    """T if river inputs used, else F"""
    river_analytical: bool = Field(default=False)
    """T if river inputs specified analytically"""
    nriv: int = Field(default=0)
    """Number of rivers (needed with river_source)"""


class TidalFrcSettingsV0_17_0(TidalFrcSettings):
    bry_tides: bool = Field(default=False)
    """Barotropic tides at domain boundaries"""
    pot_tides: bool = Field(default=False)
    """Surface potential tides"""
    ana_tides: bool = Field(default=False)
    """Tidal forcing specified analytically"""
    ntides: int = Field(default=0)
    """Number of tidal constituents (needed with tidal forcing)"""


class PipeFrcSettingsV0_17_0(PipeFrcSettings):
    pipe_source: bool = Field(default=False)
    """T if pipe inputs used, else F"""
    p_analytical: bool = Field(default=False)
    """T if pipe inputs specified analytically"""
    npip: int = Field(default=0)
    """Number of pipe inputs (needed with pipe_source)"""


MAX_NML_TRACERS: Final[int] = 512
"""Most tracers a ``tnu2`` or ``akt_bak`` list may hold (``max_nml_tracers`` in
ucla-roms ``src/scalars.F90``)."""

MAX_ZSLICE_DEPTHS: Final[int] = 20
"""Most depths ``&ZSLICE_SETTINGS`` may list (``max_ndep`` in ``zslice_output.F90``)."""

MAX_ZSLICE_TRACERS: Final[int] = 10
"""Most tracers ``&ZSLICE_SETTINGS`` may list (``max_nt_z`` in ``zslice_output.F90``)."""


class VerticalMixingSettingsV0_17_0(VerticalMixingSettings):
    """``&VERTICAL_MIXING_SETTINGS`` for ucla-roms >= 0.17.0: ``vmix_scheme`` replaces the cpp keys LMD_MIXING and ANA_VMIX, and the ``lmd_*`` switches are the former cpp keys LMD_KPP, LMD_BKPP, LMD_NONLOCAL, LMD_RIMIX and LMD_CONVEC."""

    akv_bak: float = Field(default=0.0)
    """Background vertical viscosity (m2/s)"""
    akt_bak: list[float] = Field(
        default_factory=lambda: [0.0, 0.0], max_length=MAX_NML_TRACERS
    )
    """Background vertical diffusivity (m2/s) for each tracer; values beyond the number of tracers are ignored"""
    vmix_scheme: VmixScheme = Field(default="lmd")
    """'lmd': Large et al. (1994); 'background': Akv, Akt = akv_bak, akt_bak; 'analytical': Akv, Akt from the case's ana_vmix.h"""
    lmd_kpp: bool = Field(default=True)
    """T: with vmix_scheme = 'lmd', the KPP surface boundary layer"""
    lmd_bkpp: bool = Field(default=True)
    """T: with vmix_scheme = 'lmd', the KPP bottom boundary layer"""
    lmd_nonlocal: bool = Field(default=True)
    """T: with lmd_kpp, the nonlocal flux of the surface boundary layer"""
    lmd_rimix: bool = Field(default=True)
    """T: with vmix_scheme = 'lmd', interior mixing by shear instability (gradient Richardson number)"""
    lmd_convec: bool = Field(default=False)
    """T: with lmd_rimix, convective adjustment where the Richardson number is negative"""

    @model_validator(mode="after")
    def _check_convec(self) -> Self:
        """Refuse ``lmd_convec`` without ``vmix_scheme = 'lmd'`` and ``lmd_rimix``,
        as ucla-roms stops on it.
        """
        if self.lmd_convec and not (self.vmix_scheme == "lmd" and self.lmd_rimix):
            raise ValueError(
                "lmd_convec = .true. needs vmix_scheme = 'lmd' and lmd_rimix = .true.: "
                "the convective adjustment acts where the gradient Richardson number "
                "of lmd_rimix is negative"
            )
        return self


class HorizontalMixingSettings(_NmlGroup):
    """``&HORIZONTAL_MIXING_SETTINGS`` for ucla-roms >= 0.17.0, which holds the keys of
    the retired ``&LATERAL_VISC_SETTINGS``, ``&TRACER_DIFF2`` and ``&GAMMA2_SETTINGS``.

    ``tnu2`` takes at most one value per tracer, and more than the model has are
    ignored.
    """

    visc2: float = Field(default=0.0)
    """Horizontal Laplacian kinematic viscosity (m2/s); 0 for none"""
    tnu2: list[float] = Field(
        default_factory=lambda: [0.0, 0.0], max_length=MAX_NML_TRACERS
    )
    """Horizontal Laplacian diffusion (m2/s) for each tracer; 0 for none"""
    gamma2: float = Field(default=1.0)
    """Wall slipperiness: free slip = +1, no slip = -1 (not used on a doubly periodic grid)"""

    @field_validator("tnu2", mode="before")
    @classmethod
    def _wrap(cls, v: Any) -> list:
        """Re-wrap a scalar `tnu2` value into a list (f90nml read collapse)."""
        return _as_list(v)


class VSpongeSettingsV0_17_0(VSpongeSettingsV0_13_0):
    """``&V_SPONGE_SETTINGS`` for ucla-roms >= 0.17.0: adds ``sponge_profile`` (former cpp key PACIFIC); ``use_boundary_sponge`` is gone, a sponge of ``v_sponge = 0`` (and ``v_sponge_trc = 0``) being none."""

    v_sponge: float = Field(default=0.0, ge=0.0)
    """Maximum viscosity in sponge layer (m2/s)"""
    v_sponge_trc: float = Field(default=-1.0)
    """Maximum tracer diffusivity in sponge layer (m2/s); 0 for a sponge on currents only, negative for the same as v_sponge"""
    sponge_profile: SpongeProfile = Field(default="linear")
    """Profile of the sponge across its width: 'linear' or 'cosine'"""


class ExtractDataSettingsV0_17_0(ExtractDataSettingsV0_12_0):
    """``&EXTRACT_DATA_SETTINGS`` for ucla-roms >= 0.17.0: every key has a default, and ``n_chd`` must be set when ``do_extract`` is on."""

    do_extract: bool = Field(default=False)
    """Generate boundary files for nested domains"""
    output_period_extract: float = Field(default=0.0)
    """(needed with do_extract) Output period of these files (s)"""
    nrpf_extract: int = Field(default=0)
    """(needed with do_extract) Number of time records per file"""
    n_chd: int | list[int] = Field(default=0)
    """(required with do_extract) Number of vertical levels in nested domain(s)"""
    extract_file: str | list[str] = Field(default="sample_edata.nc")
    """File path(s) containing nesting info (set it with do_extract)"""
    theta_s_chd: float | list[float] = Field(default=5.0)
    """`theta_s` of nested domain(s)"""
    theta_b_chd: float | list[float] = Field(default=2.0)
    """`theta_b` of nested domain(s)"""
    hc_chd: float | list[float] = Field(default=250.0)
    """`hc` of nested domain(s)"""
    extract_root_name: str | list[str] = Field(default="")
    """Output file root(s) (PIO build; needed with several children)"""

    @model_validator(mode="after")
    def _check_n_chd_set(self) -> Self:
        """Require a positive `n_chd` for every child when `do_extract` is on.

        ROMS stops on ``N_chd <= 0`` there (``extract_data.F90``); 0 is its default.
        """
        levels = self.n_chd if isinstance(self.n_chd, list) else [self.n_chd]
        if self.do_extract and any(n <= 0 for n in levels):
            raise ValueError(
                "n_chd must be set (> 0) for each child when do_extract is true"
            )
        return self


class BasicOutputSettingsV0_17_0(BasicOutputSettingsV0_5_0):
    wrt_file_his: bool = Field(default=False)
    """Write instantaneous ocean physical state to output"""
    output_period_his: float = Field(default=100.0)
    """Period of instantaneous output (s)"""
    nrpf_his: int = Field(default=20)
    """Number of time records in instantaneous output file"""
    wrt_z: bool = Field(default=True)
    """Include `zeta`"""
    wrt_ub: bool = Field(default=True)
    """Include `ubar`"""
    wrt_vb: bool = Field(default=True)
    """Include `vbar`"""
    wrt_u: bool = Field(default=True)
    """Include `u`"""
    wrt_v: bool = Field(default=True)
    """Include `v`"""
    wrt_r: bool = Field(default=True)
    """Include `rho`"""
    wrt_o: bool = Field(default=True)
    """Include `omega`"""
    wrt_w: bool = Field(default=True)
    """Include `w`"""
    wrt_akv: bool = Field(default=True)
    """Include `Akv`"""
    wrt_akt: bool = Field(default=True)
    """Include `Akt`"""
    wrt_aks: bool = Field(default=True)
    """Include `Aks`"""
    wrt_hbls: bool = Field(default=True)
    """Include `hbls`"""
    wrt_hbbl: bool = Field(default=True)
    """Include `hbbl`"""
    wrt_file_avg: bool = Field(default=False)
    """Write averages of ocean physical state to output"""
    output_period_avg: float = Field(default=100.0)
    """Averaging and output period (s)"""
    nrpf_avg: int = Field(default=20)
    """Number of time records in averaged output file"""
    wrt_avg_z: bool = Field(default=True)
    """Include `zeta`"""
    wrt_avg_ub: bool = Field(default=True)
    """Include `ubar`"""
    wrt_avg_vb: bool = Field(default=True)
    """Include `vbar`"""
    wrt_avg_u: bool = Field(default=True)
    """Include `u`"""
    wrt_avg_v: bool = Field(default=True)
    """Include `v`"""
    wrt_avg_r: bool = Field(default=True)
    """Include `rho`"""
    wrt_avg_o: bool = Field(default=True)
    """Include `omega`"""
    wrt_avg_w: bool = Field(default=True)
    """Include `w`"""
    wrt_avg_akv: bool = Field(default=True)
    """Include `Akv`"""
    wrt_avg_akt: bool = Field(default=True)
    """Include `Akt`"""
    wrt_avg_aks: bool = Field(default=True)
    """Include `Aks`"""
    wrt_avg_hbls: bool = Field(default=True)
    """Include `hbls`"""
    wrt_avg_hbbl: bool = Field(default=True)
    """Include `hbbl`"""
    wrt_file_rst: bool = Field(default=False)
    """Write restart files (containing full model state)"""
    monthly_restarts: bool = Field(default=False)
    """Write restart files at start of calendar month"""
    output_period_rst: float = Field(default=100.0)
    """Period of restart output (s)"""


class TsOutputSettingsV0_17_0(TsOutputSettingsV0_14_0):
    """``&TS_OUTPUT_SETTINGS`` for ucla-roms >= 0.17.0: adds ``wrt_passive`` (ucla-roms PR #488) and writes ``temp`` and ``salt`` by default."""

    wrt_temp: bool = Field(default=True)
    """Include `temp` in history files"""
    wrt_salt: bool = Field(default=True)
    """Include `salt` in history files"""
    wrt_avg_temp: bool = Field(default=True)
    """Include `temp` in averages files"""
    wrt_avg_salt: bool = Field(default=True)
    """Include `salt` in averages files"""
    wrt_temp_dia: bool = Field(default=False)
    """Include temperature terms in the diagnostics file (needs diag_trc)"""
    wrt_salt_dia: bool = Field(default=False)
    """Include salinity terms in the diagnostics file (needs diag_trc)"""
    wrt_passive: bool = Field(default=True)
    """Include the passive and CDR_LITE tracers in history files"""


class FrcOutputSettingsV0_17_0(FrcOutputSettings):
    wrt_frc: bool = Field(default=False)
    """Write model forcing to its own output file"""
    wrt_frc_avg: bool = Field(default=False)
    """Forcing output averaged (T) or instantaneous (F)"""
    output_period_frc: float = Field(default=0.0)
    """Averaging and output period of forcing output (s) (needed with wrt_frc)"""
    nrpf_frc: int = Field(default=0)
    """Number of time records in forcing files (needed with wrt_frc)"""


class SurfFlxOutputSettingsV0_17_0(SurfFlxOutputSettings):
    wrt_smflx: bool = Field(default=False)
    """Output surface momentum flux"""
    wrt_stflx: bool = Field(default=False)
    """Output surface tracer flux"""
    wrt_rstflx: bool = Field(default=False)
    """Output surface restoring fluxes (shflx_rst, ssflx_rst, dicflx_rst, alkflx_rst; heat adds to shflx, the others are their tracer's whole flux)"""
    wrt_swflx: bool = Field(default=False)
    """Output surface water flux (P-E)"""
    sflx_avg: bool = Field(default=False)
    """Output average (T) or instantaneous (F) fields"""
    output_period_sflx: float = Field(default=120.0)
    """Period of surface flux output (s)"""
    nrpf_sflx: int = Field(default=10)
    """Number of records per surface flux file"""


class CalcPflxSettingsV0_17_0(CalcPflxSettings):
    calc_pflx: bool = Field(default=False)
    """Enable baroclinic pressure flux calculation"""
    pflx_timescale: float = Field(default=0.0)
    """(needed with calc_pflx) timescale for filtering pressure fluxes (s), e.g. 86400"""

    @model_validator(mode="after")
    def _check_timescale(self) -> Self:
        """Require ``pflx_timescale > 0`` with ``calc_pflx``, as ucla-roms stops."""
        if self.calc_pflx and self.pflx_timescale <= 0:
            raise ValueError("pflx_timescale must be > 0 (s) when calc_pflx is true")
        return self


class ZsliceSettingsV0_17_0(ZsliceSettings):
    do_zslice: bool = Field(default=False)
    """Output certain variables on regular z-levels"""
    zslice_avg: bool = Field(default=False)
    """Averaged output (T) or instantaneous (F)"""
    wrt_t_zslice: bool = Field(default=False)
    """Write tracers to z-level output"""
    wrt_u_zslice: bool = Field(default=False)
    """Write zonal velocity to z-level output"""
    wrt_v_zslice: bool = Field(default=False)
    """Write meridional velocity to z-level output"""
    output_period_zslice: float = Field(default=1200.0)
    """Period of z-level output (s)"""
    nrpf_zslice: int = Field(default=72)
    """Number of records per file"""
    ndep: int = Field(default=0)
    """Number of depth levels on which to write"""
    vecdep: list[float] | None = Field(  # type: ignore[assignment]
        default=None, max_length=MAX_ZSLICE_DEPTHS
    )
    """Depths of levels on which to write; not set unless ``do_zslice`` (the template's
    ``0.0`` is an example)"""
    nt_zslice: int = Field(default=0)
    """Number of tracers to include"""
    trc2zsc: list[int] | None = Field(  # type: ignore[assignment]
        default=None, max_length=MAX_ZSLICE_TRACERS
    )
    """Indices of tracers to include; not set unless ``wrt_t_zslice`` (the template's
    ``0`` is an example)"""

    @model_validator(mode="after")
    def _check_levels(self) -> Self:
        """With ``do_zslice``, require exactly ``ndep`` depths (1 to 20) and, with
        ``wrt_t_zslice``, exactly ``nt_zslice`` tracer indices (1 to 10), as
        ucla-roms stops.
        """
        problems = []
        if self.do_zslice:
            problems += self._count_problems(
                "ndep", self.ndep, "vecdep", self.vecdep, MAX_ZSLICE_DEPTHS, "depths"
            )
            if self.wrt_t_zslice:
                problems += self._count_problems(
                    "nt_zslice",
                    self.nt_zslice,
                    "trc2zsc",
                    self.trc2zsc,
                    MAX_ZSLICE_TRACERS,
                    "tracer indices",
                )
        if problems:
            raise ValueError("; ".join(problems))
        return self

    @staticmethod
    def _count_problems(
        count_key: str,
        count: int,
        list_key: str,
        values: list[Any] | None,
        most: int,
        what: str,
    ) -> list[str]:
        if not 1 <= count <= most:
            return [f"{count_key} must be between 1 and {most}; it is {count}"]
        listed = len(values or [])
        if listed != count:
            return [
                f"{count_key} = {count} but {list_key} lists {listed} {what}: "
                f"give exactly {count_key} {what}"
            ]
        return []


class DiagnosticsSettingsV0_17_0(DiagnosticsSettings):
    diag_avg: bool = Field(default=False)
    """Output physics diags as avgs (T) or snapshots (F)"""
    diag_uv: bool = Field(default=False)
    """Output momentum diagnostics"""
    diag_trc: bool = Field(default=False)
    """Output tracer diagnostics"""
    output_period_diag: int = Field(default=0)
    """Output period (s) (needed with diag_uv or diag_trc)"""
    nrpf_diag: int = Field(default=0)
    """Number of records per output file (needed with diag_uv or diag_trc)"""


class RandomOutputSettingsV0_17_0(RandomOutputSettings):
    do_random: bool = Field(default=False)
    """Output user-customized output fields"""
    output_period_random: float = Field(default=3600.0)
    """Period of custom output (s)"""
    nrpf_random: int = Field(default=10)
    """Number of records per output file"""


class ParticlesSettingsV0_17_0(ParticlesSettingsV0_5_0):
    """``&PARTICLES_SETTINGS`` for ucla-roms >= 0.17.0: adds ``full_seed``."""

    floats: bool = Field(default=False)
    """Release Lagrangian particles (T) or not (F)"""
    np: int = Field(default=50)
    """Local number of particles"""
    extra_space_fac: float = Field(default=1.5)
    """Buffer space to receive extra exchanged particles"""
    exchange_facx: float = Field(default=0.1)
    """Maximum number of particles for transfer in N-S"""
    exchange_facy: float = Field(default=0.1)
    """Maximum number of particles for transfer in E-W"""
    exchange_facc: float = Field(default=0.01)
    """Maximum number of particles for transfer in corners"""
    output_period_particles: float = Field(default=400.0)
    """Output period (s)"""
    nrpf_particles: int = Field(default=100)
    """Number of records per file"""
    ppm3: float = Field(default=1e-6)
    """Target particles per cubic meter"""
    full_seed: bool = Field(default=False)
    """T: seed at the constant density ppm3; F: np particles at random"""
    pmin: int = Field(default=200)
    """Minimum of allocated space for particle array"""


class CdrOutputSettingsV0_17_0(CdrOutputSettings):
    """``&CDR_OUTPUT_SETTINGS`` for ucla-roms >= 0.17.0, with the template's defaults."""

    do_cdr_output: bool = Field(default=False)
    """Output CDR-relevant fields"""
    wrt_cdr_avg: bool = Field(default=False)
    """Write averaged (T) or instantaneous (F) output"""
    cdr_monthly_averages: bool = Field(default=False)
    """Write averaged outputs per calendar month"""
    output_period_cdr: float = Field(default=3600.0)
    """Period of CDR-relevant output (s)"""
    nrpf_cdr: int = Field(default=4)
    """Time records per output file"""


class CdrLiteOutputSettingsV0_17_0(CdrLiteOutputSettings):
    """``&CDR_LITE_OUTPUT_SETTINGS`` for ucla-roms >= 0.17.0: the defaults of the template (several switches default off where earlier releases' C-Star defaults were on)."""

    do_cdr_lite_output: bool = Field(default=False)
    """Output CDR_LITE tracers"""
    wrt_cdr_lite_avg: bool = Field(default=False)
    """Write averaged (T) or instantaneous (F)"""
    cdr_lite_monthly_averages: bool = Field(default=False)
    """Write averaged outputs per calendar month"""
    output_period_cdr_lite: float = Field(default=3600.0)
    """Period of CDR_LITE tracer output (s)"""
    nrpf_cdr_lite: int = Field(default=4)
    """Time records per output file"""
    wrt_tracers: bool = Field(default=False)
    """Write CDR_LITE tracer concentrations"""
    wrt_vertical_integrals: bool = Field(default=False)
    """Write int_z_* fields"""
    wrt_thickness_weighted: bool = Field(default=False)
    """Write h* and h*_avg fields"""
    wrt_sources: bool = Field(default=False)
    """Write *_source fields (if cdr_source)"""
    wrt_alk: bool = Field(default=True)
    """Write CDR_OAE_ALK and its variants"""
    wrt_dic: bool = Field(default=True)
    """Write CDR_OAE_DIC, CDR_DOR_DIC and variants"""
    wrt_gas_exchange: bool = Field(default=False)
    """Write FG_CDR_*_DIC: air-sea CO2 flux into each CDR_LITE DIC tracer (mmol/m^2/s, + into ocean)"""


class CdrGasExchOutputSettingsV0_17_0(CdrGasExchOutputSettings):
    """``&CDR_GAS_EXCH_OUTPUT_SETTINGS`` for ucla-roms >= 0.17.0, with the template's defaults."""

    do_cdr_gas_exch_output: bool = Field(default=False)
    """Output CDR gas-exchange sensitivities"""
    wrt_cdr_gas_avg: bool = Field(default=False)
    """Write averaged (T) or instantaneous (F)"""
    cdr_gas_monthly_averages: bool = Field(default=False)
    """Write averaged outputs per calendar month"""
    output_period_cdr_gas: float = Field(default=3600.0)
    """Period of CDR gas-exchange output (s)"""
    nrpf_cdr_gas: int = Field(default=4)
    """Time records per output file"""


class SpongeTuneSettingsV0_17_0(_SpongeTuneSettingsCommon):
    """``&SPONGE_TUNE_SETTINGS`` for ucla-roms >= 0.17.0: ``ub_tune`` is renamed ``apply_sponge_tune`` (ucla-roms PR #486), and ROMS stops with a read error on ``ub_tune``. ROMS also stops on ``apply_sponge_tune = .true.`` without ``calc_pflx`` in ``&CALC_PFLX_SETTINGS``."""

    apply_sponge_tune: bool = Field(default=False)
    """Tune boundary "sponge" to match parent bry conditions (needs calc_pflx)"""
    sponge_timescale: float = Field(default=86400.0)
    """Filtering time scale (s)"""
    wrt_sponge: bool = Field(default=False)
    """Write out sponge tuning values"""
    sponge_avg: bool = Field(default=True)
    """Sponge tuning output averaged (T) or instantaneous (F)"""
    nrpf_sponge: int = Field(default=7)
    """Number of records per sponge file"""
    output_period_sponge: float = Field(default=86400.0)
    """Output period of the sponge tuning file (s)"""

    @model_validator(mode="after")
    def _check_timescale(self) -> Self:
        """Require ``sponge_timescale > 0`` with ``apply_sponge_tune``, as ucla-roms
        stops.
        """
        if self.apply_sponge_tune and self.sponge_timescale <= 0:
            raise ValueError(
                "sponge_timescale must be > 0 when apply_sponge_tune is true"
            )
        return self


class TimeSteppingV0_17_0(_NmlGroup):
    """``&TIME_STEPPING`` for ucla-roms >= 0.17.0: adds ``reference_date`` and ``code_check_mode``; ``ndtfast`` is optional here, and required by :class:`RomsNamelistV0_17_0` unless ``&IMPLICIT_FS`` sets ``fs_mode = 'implicit'`` (it needs the group above it)."""

    ntimes: int
    """(required) Number of time steps in this run"""
    dt: float
    """(required) Time step (seconds)"""
    ndtfast: int | None = Field(default=None)
    """(required with the split free surface) Number of fast time-steps per slow timestep; not used with fs_mode = 'implicit'"""
    ninfo: int = Field(default=1)
    """Number of steps between runtime diagnostics (STDOUT)"""
    reference_date: list[int] = Field(
        default_factory=lambda: [2000, 1, 1], min_length=3, max_length=3
    )
    """Model reference date (t=0): year, month, day"""
    code_check_mode: bool = Field(default=False)
    """Runtime diagnostics (STDOUT) formatted for code testing"""

    @field_validator("reference_date", mode="before")
    @classmethod
    def _wrap(cls, v: Any) -> list:
        """Re-wrap a scalar `reference_date` value into a list (f90nml read collapse)."""
        return _as_list(v)


class GridSettingsV0_17_0(GridSettings):
    """``&GRID_SETTINGS`` for ucla-roms >= 0.17.0: adds the former cpp keys ANA_GRID,
    SPHERICAL and CURVGRID. ``grdname`` stays required, although ROMS reads no file
    with ``ana_grid``: C-Star always names the grid file.
    """

    ana_grid: bool = Field(default=False)
    """T: the grid from the case's ana_grid.h (grdname not used)"""
    spherical: bool = Field(default=True)
    """T: longitudes and latitudes (lon_rho, lat_rho; f from the latitude); F: Cartesian x_rho, y_rho, f"""
    curvgrid: bool = Field(default=True)
    """T: orthogonal curvilinear grid (grid angle; with uv_adv the curvilinear metric terms)"""


class InitialConditionsV0_17_0(InitialConditions):
    """``&INITIAL_CONDITIONS`` for ucla-roms >= 0.17.0: adds ``ana_initial`` (former
    cpp key ANA_INITIAL). ``inifile`` stays required, although ROMS reads no file
    with ``ana_initial``: C-Star always names the initial conditions file.
    """

    ana_initial: bool = Field(default=False)
    """T: start from the case's ana_init.h; a file named by inifile is read over it"""


class BoundarySettings(_NmlGroup):
    """``&BOUNDARY_SETTINGS`` for ucla-roms >= 0.17.0: the former cpp keys EW_PERIODIC, NS_PERIODIC, OBC_*, M3_FRC_BRY, T_FRC_BRY and the ``OBC_*ORLANSKI``/``OBC_M2*``/``OBC_RAD_*`` choices, with ``ubind``. It replaces ``&PERIODIC_SETTINGS``, ``&OPEN_BOUNDARY_SETTINGS`` and ``&UBIND_SETTINGS``. A side that is not open is closed (a wall), and sides in a periodic direction are never open."""

    ew_periodic: bool = Field(default=False)
    """The domain is periodic in the west-east direction"""
    ns_periodic: bool = Field(default=False)
    """The domain is periodic in the south-north direction"""
    obc_west: bool = Field(default=True)
    """The sides that are open"""
    obc_east: bool = Field(default=True)
    """The sides that are open"""
    obc_south: bool = Field(default=True)
    """The sides that are open"""
    obc_north: bool = Field(default=True)
    """The sides that are open"""
    obc_m2: ObcM2 = Field(default="flather")
    """Scheme of zeta, ubar and vbar: 'flather', 'specified' or 'gradient'"""
    obc_m3: ObcM3 = Field(default="orlanski")
    """Scheme of u and v (and w): 'orlanski' or 'gradient'"""
    obc_t: ObcT = Field(default="orlanski")
    """Scheme of the tracers: 'orlanski' or 'gradient'"""
    obc_rad: ObcRad = Field(default="oblique")
    """Phase speed of the orlanski scheme of u and v: 'oblique', 'normal' or 'npo'"""
    use_m3_boundary_data: bool = Field(default=True)
    """Relax u and v toward boundary data (with obc_m3 = 'orlanski')"""
    use_t_boundary_data: bool = Field(default=True)
    """Relax the tracers toward boundary data (with obc_t = 'orlanski')"""
    ubind: float = Field(default=0.0)
    """Open boundary binding velocity (m/s); used only with an open side, obc_m3 = 'orlanski' and use_m3_boundary_data = T"""


class SurfaceRestoringSettings(_NmlGroup):
    """``&SURFACE_RESTORING_SETTINGS`` for ucla-roms >= 0.17.0: the surface restoring terms (former cpp keys SFLX_CORR, QCORRECTION and CFLX_CORR) with their piston velocities, which replace ``&SSS_CORRECTION``, ``&SST_CORRECTION`` and ``&DIC_ALK_CORRECTION``. A rate left as ``None`` is not written (ROMS reads -9.99e30 as unset) and is required once its switch is on."""

    restore_sss: bool = Field(default=False)
    """Restore salinity toward sss if T (needs salinity = .true.)"""
    dsssdt: float | None = Field(default=None)
    """(required with restore_sss) SSS restoring coefficient as piston velocity (cm/day)"""
    restore_sst: bool = Field(default=False)
    """Restore temperature toward sst if T"""
    dsstdt: float | None = Field(default=None)
    """(required with restore_sst) SST restoring coefficient as piston velocity (cm/day)"""
    restore_dic_alk: bool = Field(default=False)
    """Restore DIC and ALK toward sDIC and sALK if T (needs MARBL)"""
    dcdt: float | None = Field(default=None)
    """(required with restore_dic_alk) DIC/ALK restoring coefficient as piston velocity (cm/day)"""

    @model_validator(mode="after")
    def _check_rates(self) -> Self:
        """Require each restoring rate once its switch is on."""
        missing = [
            f"{rate} (with {switch})"
            for switch, rate in (
                ("restore_sss", "dsssdt"),
                ("restore_sst", "dsstdt"),
                ("restore_dic_alk", "dcdt"),
            )
            if getattr(self, switch) and getattr(self, rate) is None
        ]
        if missing:
            raise ValueError(f"a restoring rate is required: {', '.join(missing)}")
        return self


class EosSettings(_NmlGroup):
    """``&EOS_SETTINGS`` for ucla-roms >= 0.17.0: ``eos`` (from ``&NUMERICS_SETTINGS``), ``rho0`` (from ``&RHO0_SETTINGS``) and the linear-EOS coefficients (from ``&LIN_RHO_EOS_SETTINGS``). A coefficient left as ``None`` is not written (ROMS reads -9.99e33 as unset); :class:`RomsNamelistV0_17_0` requires ``tcoef`` and ``t0`` with ``eos = 'linear'``, and ``scoef`` and ``s0`` with ``salinity``."""

    eos: EosType = Field(default="nonlinear")
    """equation of state: 'nonlinear' (Jackett and McDougall 1995, split form) or 'linear'"""
    rho0: float
    """(required) Boussinesq reference density (kg/m3)"""
    tcoef: float | None = Field(default=None)
    """(required with eos = 'linear') Thermal expansion coefficient    (kg/m3/K)"""
    t0: float | None = Field(default=None)
    """(required with eos = 'linear') Reference temperature            (*C)"""
    scoef: float | None = Field(default=None)
    """(required with eos = 'linear' and salinity) Saline contraction coefficient   (kg/m3/psu)"""
    s0: float | None = Field(default=None)
    """(required with eos = 'linear' and salinity) Reference salinity               (psu)"""


class NumericsSettings(_NmlGroup):
    """``&NUMERICS_SETTINGS`` for ucla-roms >= 0.17.0: the former cpp keys ADV_ISONEUTRAL, UPSTREAM_TS_LAND_CURV, PARABOLIC_SPLINES, UV_ADV and UV_COR (``eos`` moved to ``&EOS_SETTINGS``)."""

    adv_isoneutral: bool = Field(default=False)
    """T: isoneutral biharmonic tracer hyperdiffusion, with 4th-order centred (not upstream) horizontal tracer advection in the corrector step"""
    upstream_ts_land_curv: bool = Field(default=False)
    """T: drop the curvature term of upstream tracer advection at faces whose stencil touches land (2nd-order centred there; ignored with adv_isoneutral)"""
    parabolic_splines: bool = Field(default=False)
    """T: vertical tracer advection with parabolic splines instead of thickness-aware C4 (predictor) and U3 (corrector)"""
    uv_adv: bool = Field(default=True)
    """T: advection of momentum (with curvgrid in GRID_SETTINGS, also the curvilinear metric terms)"""
    uv_cor: bool = Field(default=True)
    """T: Coriolis force in the momentum equations"""


class BgcSettingsV0_17_0(_NmlGroup):
    """``&BGC_SETTINGS`` for ucla-roms >= 0.17.0: the BGC output streams only. The forcing keys moved to ``&MARBL_BIOGEOCHEMISTRY_SETTINGS``, and the diagnostics streams are named ``*_bgc_dia_his`` and ``*_bgc_dia_avg``."""

    wrt_bgc_his: bool = Field(default=False)
    """Write instantaneous BGC tracers to output"""
    output_period_bgc_his: float = Field(default=0.0)
    """Period of instantaneous BGC output (s)"""
    nrpf_bgc_his: int = Field(default=0)
    """Number of time records per BGC output file"""
    wrt_bgc_avg: bool = Field(default=False)
    """Write averaged BGC tracers to output"""
    output_period_bgc_avg: float = Field(default=0.0)
    """Averaging and output period (s)"""
    nrpf_bgc_avg: int = Field(default=0)
    """Number of time records per BGC average file"""
    wrt_bgc_dia_his: bool = Field(default=False)
    """Write instantaneous BGC diagnostics to output"""
    output_period_bgc_dia_his: float = Field(default=0.0)
    """Period of diagnostics output (s)"""
    nrpf_bgc_dia_his: int = Field(default=0)
    """Number of time records per BGC diagnostics file"""
    wrt_bgc_dia_avg: bool = Field(default=False)
    """Write averaged BGC diagnostics to output"""
    output_period_bgc_dia_avg: float = Field(default=0.0)
    """Averaging and output period of diagnostics (s)"""
    nrpf_bgc_dia_avg: int = Field(default=0)
    """Number of time records per BGC diagnostics file"""


class UpscaleSettingsV0_17_0(_NmlGroup):
    """``&UPSCALE_SETTINGS`` for ucla-roms >= 0.17.0: ``output_period_uscl`` and ``nrpf_uscl`` are named ``output_period_upscale`` and ``nrpf_upscale``."""

    do_upscale: bool = Field(default=False)
    """Record CDR tracer fluxes through domain boundaries"""
    nrpf_upscale: int = Field(default=48)
    """Number of records per file"""
    output_period_upscale: float = Field(default=100.0)
    """Output period (s)"""


class CdrFrcSettingsV0_17_0(_NmlGroup):
    """``&CDR_FRC_SETTINGS`` for ucla-roms >= 0.17.0: ``cdr_forcing_type`` replaces the three ``cdr_forcing_*`` switches, and is required with ``cdr_source``."""

    cdr_source: bool = Field(default=False)
    """Apply CDR perturbation (T) or not (F)"""
    cdr_file: str = Field(default="cdr_release.nc")
    """File path to CDR perturbation"""
    cdr_ncdr_parm: int = Field(default=0)
    """Parameterized releases: number of releases"""
    cdr_nz_chd: int = Field(default=0)
    """Depth profiles: levels in the forcing file (0: take from its s_rho)"""
    cdr_forcing_type: CdrForcingType | Literal[""] = Field(default="")
    """(required with cdr_source) 'parameterized' (Gaussian parameters), 'depth_profiles' or '3d' (fully 3D distribution)"""
    cdr_time_interpolation: bool = Field(default=False)
    """Interpolate linearly between forcing records"""
    cdr_relocate_to_wet_pts: bool = Field(default=False)
    """Relocate CDR perturbation to sea if on land"""
    cdr_volume: bool = Field(default=False)
    """Read in volume flux/tracer concentration"""

    @model_validator(mode="after")
    def _check_forcing_type(self) -> Self:
        """Require `cdr_forcing_type` with `cdr_source`."""
        if self.cdr_source and not self.cdr_forcing_type:
            raise ValueError("cdr_forcing_type is required when cdr_source is true")
        return self


GPU_MAX_TILE_CUTS: Final = 64
"""The size of roms-marbl-gpu's ``tile_xcut`` and ``tile_ycut`` arrays
(``src/host/case_io.F90``, 0.2.0): a longer list stops the model at the read."""

TileBalance = Literal["wet", "uniform", "explicit"]
"""How roms-marbl-gpu cuts the grid into tiles (``&TILE_SETTINGS tile_balance``)."""

PassiveInitMode = Literal["zero", "blob", "mirror_salt"]
"""The initial generic passive tracers of roms-marbl-gpu (``&PASSIVE_TRACERS
init_mode``)."""


class GpuTileSettings(_NmlGroup):
    """``&TILE_SETTINGS``, read by roms-marbl-gpu only (the GPU-only section of its
    ``src/namelist.nml``, 0.2.0): how the grid is cut into ``np_xi`` x ``np_eta``
    tiles, one per GPU. ucla-roms 0.17.0 accepts the group and ignores it
    (``src/namelist_scan_mod.F90``), so :class:`RomsNamelistV0_17_0` has it too and
    one namelist serves both models. Written only when it differs from the
    defaults. A cut list left as ``None`` is not written (no cuts given).
    """

    omitted_at_defaults: ClassVar[bool] = True

    tile_balance: TileBalance = Field(default="wet")
    """'wet': cuts from the land mask, equal cost per tile | 'uniform': equal widths | 'explicit': tile_xcut, tile_ycut"""
    tile_land_weight: float = Field(default=0.10)
    """Cost of a land cell relative to a wet cell, for 'wet'"""
    tile_max_cells_ratio: float = Field(default=0.0)
    """Largest tile area allowed, as a multiple of the mean; the land weight is raised to comply. 0: off"""
    tile_max_mem_gb: float = Field(default=0.0)
    """Largest estimated tile memory (GB) for 'wet'. 0: 92% of the smallest device memory"""
    tile_mem_cell_kb: float = Field(default=0.0)
    """Memory model: kB per tile cell. 0: 0.532 * nz"""
    tile_mem_wet_kb: float = Field(default=0.0)
    """Memory model: kB per wet cell (passive tracers). 0: from the passive tracer count and storage"""
    tile_xcut: list[int] | None = Field(default=None, max_length=GPU_MAX_TILE_CUTS)
    """'explicit': the np_xi - 1 interior cut positions in X (cells from the west edge)"""
    tile_ycut: list[int] | None = Field(default=None, max_length=GPU_MAX_TILE_CUTS)
    """'explicit': the np_eta - 1 interior cut positions in Y"""

    @field_validator("tile_xcut", "tile_ycut", mode="before")
    @classmethod
    def _wrap_scalar(cls, v: Any) -> Any:
        """Re-wrap a single cut into a list (f90nml read collapse)."""
        return None if v is None else _as_list(v)


class GpuPassiveTracersSettings(_NmlGroup):
    """``&PASSIVE_TRACERS``, read by roms-marbl-gpu only (the GPU-only section of its
    ``src/namelist.nml``, 0.2.0). ucla-roms 0.17.0 accepts the group and ignores it,
    as for :class:`GpuTileSettings`; written only when it differs from the
    defaults. The number of generic passive tracers is ``nt_passive`` in
    ``&PARAM_SETTINGS``.
    """

    omitted_at_defaults: ClassVar[bool] = True

    init_mode: PassiveInitMode = Field(default="zero")
    """Initial passive tracers: 'zero' | 'blob' (Gaussian blob, decaying with depth) | 'mirror_salt' (tracer 1 = salinity; not with MARBL or CDR_LITE)"""


class GroupsRetiredIn0_17_0(BaseModel):
    """The groups ucla-roms 0.17.0 retired, which every older schema still has.

    A separate base of the two roots of the older schemas (:class:`RomsNamelist` and
    :class:`RomsNamelistV0_5_0`), so that :class:`RomsNamelistV0_17_0`, which
    subclasses :class:`RomsNamelistBase` alone, does not inherit them. It also holds
    the older schemas' :attr:`reference_date` and :attr:`rho0`, so list it before the
    base in the bases of a root.
    """

    model_config: ClassVar[ConfigDict] = ConfigDict(
        extra="forbid", validate_assignment=True, use_attribute_docstrings=True
    )

    lin_rho_eos_settings: LinRhoEosSettings
    rho0_settings: Rho0Settings
    ubind_settings: UbindSettings
    sss_correction: SssCorrection
    sst_correction: SstCorrection
    dic_alk_correction: DicAlkCorrection
    reference_date_settings: ReferenceDateSettings = Field(
        default_factory=ReferenceDateSettings
    )
    stdout_diag_settings: StdoutDiagSettings
    lateral_visc_settings: LateralViscSettings
    tracer_diff2: TracerDiff2
    gamma2_settings: Gamma2Settings

    @property
    def reference_date(self) -> list[int]:
        """The model reference date (t=0): year, month, day."""
        return self.reference_date_settings.reference_date

    @property
    def rho0(self) -> float:
        """The Boussinesq reference density (kg/m3)."""
        return self.rho0_settings.rho0


class RetiredName(NamedTuple):
    """Where a namelist group or key that a release retired went (see
    :data:`RETIRED_IN_0_17_0`).
    """

    new_group: str | None
    """The group that holds it now; ``None`` when it is gone with no replacement."""
    new_key: str | None
    """The key there; ``None`` when the keys keep their names (a whole group moved), or
    when it is gone."""
    note: str = ""
    """Why it is gone, when there is no ``new_group``; otherwise what to add to
    the hint (e.g. the switch a rate needs)."""
    new_value: str | None = None
    """For a switch that became a value of ``new_key``: the value that stands for the
    old switch being true."""
    release: tuple[int, int, int] = UCLA_ROMS_0_17_0
    """The ucla-roms release that retired it."""

    def describe(self) -> str:
        """What to do instead, as the hint of an error message."""
        if self.new_group is None:
            return self.note
        where = (
            f"{self.new_key} in {self.new_group}"
            if self.new_key
            else f"its keys in {self.new_group}"
        )
        to = f" to '{self.new_value}'" if self.new_value is not None else ""
        return f"set {where}{to}" + (f" {self.note}" if self.note else "")


RETIRED_IN_0_17_0: Final[Mapping[tuple[str, str | None], RetiredName]] = {
    ("sponge_tune_settings", "ub_tune"): RetiredName(
        "sponge_tune_settings", "apply_sponge_tune"
    ),
    ("tides_settings", None): RetiredName("tidal_frc_settings", None),
    ("periodic_settings", None): RetiredName("boundary_settings", None),
    ("open_boundary_settings", None): RetiredName("boundary_settings", None),
    ("ubind_settings", None): RetiredName("boundary_settings", "ubind"),
    ("sss_correction", None): RetiredName(
        "surface_restoring_settings", "dsssdt", "(with restore_sss)"
    ),
    ("sst_correction", None): RetiredName(
        "surface_restoring_settings", "dsstdt", "(with restore_sst)"
    ),
    ("dic_alk_correction", None): RetiredName(
        "surface_restoring_settings", "dcdt", "(with restore_dic_alk)"
    ),
    ("rho0_settings", None): RetiredName("eos_settings", "rho0"),
    ("reference_date_settings", None): RetiredName("time_stepping", "reference_date"),
    ("stdout_diag_settings", None): RetiredName("time_stepping", "code_check_mode"),
    ("lateral_visc_settings", None): RetiredName("horizontal_mixing_settings", "visc2"),
    ("tracer_diff2", None): RetiredName("horizontal_mixing_settings", "tnu2"),
    ("gamma2_settings", None): RetiredName("horizontal_mixing_settings", "gamma2"),
    ("lin_rho_eos_settings", None): RetiredName("eos_settings", None),
    ("surf_frc_settings", "sflx_corr"): RetiredName(
        "surface_restoring_settings", "restore_sss"
    ),
    ("surf_frc_settings", "qcorrection"): RetiredName(
        "surface_restoring_settings", "restore_sst"
    ),
    ("surf_frc_settings", "cflx_corr"): RetiredName(
        "surface_restoring_settings", "restore_dic_alk"
    ),
    ("numerics_settings", "eos"): RetiredName("eos_settings", "eos"),
    **{
        ("bgc_settings", key): RetiredName("marbl_biogeochemistry_settings", key)
        for key in (
            "use_xco2air_forcing",
            "use_nox_forcing",
            "use_nhy_forcing",
            "xco2air_default",
            "interp_bgc_frc",
        )
    },
    ("cdr_frc_settings", "cdr_forcing_parameterized"): RetiredName(
        "cdr_frc_settings", "cdr_forcing_type", new_value="parameterized"
    ),
    ("cdr_frc_settings", "cdr_forcing_depth_profiles"): RetiredName(
        "cdr_frc_settings", "cdr_forcing_type", new_value="depth_profiles"
    ),
    ("cdr_frc_settings", "cdr_forcing_3d"): RetiredName(
        "cdr_frc_settings", "cdr_forcing_type", new_value="3d"
    ),
    ("vertical_mixing_settings", "lmd_mixing"): RetiredName(
        "vertical_mixing_settings",
        "vmix_scheme",
        "('lmd', or 'background' where lmd_mixing was false)",
    ),
    ("vertical_mixing_settings", "ana_vmix"): RetiredName(
        "vertical_mixing_settings", "vmix_scheme", new_value="analytical"
    ),
    ("v_sponge_settings", "use_boundary_sponge"): RetiredName(
        None, None, "v_sponge = 0 (and v_sponge_trc = 0) means no sponge"
    ),
    ("pio_settings", "parallel_io"): RetiredName(
        None,
        None,
        "parallel I/O is decided by the build (make PIO=yes), not the namelist",
    ),
    ("bgc_settings", "output_period_bgc_his_dia"): RetiredName(
        "bgc_settings", "output_period_bgc_dia_his"
    ),
    ("bgc_settings", "nrpf_bgc_his_dia"): RetiredName(
        "bgc_settings", "nrpf_bgc_dia_his"
    ),
    ("bgc_settings", "output_period_bgc_avg_dia"): RetiredName(
        "bgc_settings", "output_period_bgc_dia_avg"
    ),
    ("bgc_settings", "nrpf_bgc_avg_dia"): RetiredName(
        "bgc_settings", "nrpf_bgc_dia_avg"
    ),
    ("upscale_settings", "output_period_uscl"): RetiredName(
        "upscale_settings", "output_period_upscale"
    ),
    ("upscale_settings", "nrpf_uscl"): RetiredName("upscale_settings", "nrpf_upscale"),
}
"""The groups and keys ucla-roms 0.17.0 retired, mirroring ``retired`` in its
``src/namelist_scan_mod.F90``: ``(old group, old key or None for the whole group)``
to where it went. Names are the lowercase ones of the models here. The older
schemas accept the old names; :class:`RomsNamelistV0_17_0` refuses them with the
replacement named, and never translates them (Forge does, from this table)."""


class RomsNamelistBase(BaseModel):
    """Base model for a complete ROMS ``namelist.nml``, round-trippable via ``f90nml``.

    Not meant to be instantiated directly: use a versioned subclass
    (:class:`RomsNamelist` for ucla-roms < 0.4.0, :class:`RomsNamelistV0_4_0`
    for ucla-roms >= 0.4.0, < 0.5.0, which adds the CDR tracer counts to
    ``&PARAM_SETTINGS``, :class:`RomsNamelistV0_5_0`
    for ucla-roms >= 0.5.0, < 0.6.0, :class:`RomsNamelistV0_6_0` for
    ucla-roms >= 0.6.0, < 0.7.0, which adds ``&PIO_SETTINGS``,
    :class:`RomsNamelistV0_7_0` for ucla-roms >= 0.7.0, < 0.9.0, which adds the
    two CDR tracer / gas-exchange output groups, :class:`RomsNamelistV0_9_0`
    for ucla-roms >= 0.9.0, < 0.11.0, which renames the CDR tracer output group
    to ``&CDR_LITE_OUTPUT_SETTINGS``, :class:`RomsNamelistV0_11_0` for
    ucla-roms >= 0.11.0, < 0.12.0, which adds the constant-iron keys to
    ``&MARBL_BIOGEOCHEMISTRY_SETTINGS``, :class:`RomsNamelistV0_12_0` for
    ucla-roms >= 0.12.0, < 0.13.0, which adds the carbonate-sensitivity
    time-interpolation key and per-child extraction keys, or
    :class:`RomsNamelistV0_13_0` for ucla-roms >= 0.13.0, < 0.14.0, which adds
    the sponge tracer diffusivity ``v_sponge_trc``, or
    :class:`RomsNamelistV0_14_0` for ucla-roms >= 0.14.0, < 0.15.0, which adds
    the averages-file switches ``wrt_avg_temp`` and ``wrt_avg_salt``, or
    :class:`RomsNamelistV0_15_0` for ucla-roms >= 0.15.0, < 0.16.0, which adds
    ``&IMPLICIT_FS``, or :class:`RomsNamelistV0_16_0` for ucla-roms >= 0.16.0,
    < 0.17.0, which adds ``pio_direct_read`` to ``&PIO_SETTINGS``, or
    :class:`RomsNamelistV0_17_0` for ucla-roms >= 0.17.0, < 0.18.0, which takes
    every former cpp key from the namelist and reorganizes the groups, or
    :class:`RomsNamelistV0_18_0` for ucla-roms >= 0.18.0, which adds
    ``&TRACER_ADVECTION_SETTINGS`` and four keys to existing groups) or select one
    automatically with :func:`namelist_schema_for_ref`.
    """

    reads_cppdefs_opt: ClassVar[bool] = True
    """Whether the release reads a compile-time ``cppdefs.opt`` and takes MARBL and
    ParallelIO from it, rather than from the namelist and ``make MARBL=... PIO=...``.

    A plain class attribute (not a field): never validated or written to a namelist.
    """

    retired_names: ClassVar[Mapping[tuple[str, str | None], RetiredName]] = {}
    """The groups and keys the release retired, empty for a release before 0.17.0:
    :data:`RETIRED_IN_0_17_0`."""

    model_config: ClassVar[ConfigDict] = ConfigDict(
        extra="forbid", validate_assignment=True, use_attribute_docstrings=True
    )

    _NOT_A_USABLE_SCHEMA_MSG: ClassVar[str] = (
        "RomsNamelistBase is not a usable schema; use a versioned "
        "subclass (e.g. RomsNamelist, RomsNamelistV0_5_0) or select "
        "one with namelist_schema_for_ref()."
    )

    @model_validator(mode="before")
    @classmethod
    def _reject_direct_use(cls, data: Any) -> Any:
        """Reject validation against the base class itself.

        The base's version-varying groups are typed as the loose ``_*Common``
        models, so validating against it directly would silently accept a
        namelist that no actual ucla-roms version reads.
        """
        if cls is RomsNamelistBase:
            raise TypeError(cls._NOT_A_USABLE_SCHEMA_MSG)
        return data

    @model_validator(mode="before")
    @classmethod
    def _reject_retired_names(cls, data: Any) -> Any:
        """Refuse a group or key the release retired, naming what replaces it.

        Reports every one at once. Without this, ``extra="forbid"`` would refuse
        each as an unknown name, with no word of where it went.
        """
        if not cls.retired_names or not isinstance(data, Mapping):
            return data
        hints = []
        for group, entries in data.items():
            if hint := cls.retired_hint(str(group).lower()):
                hints.append(hint)
            elif isinstance(entries, Mapping):
                hints.extend(
                    hint
                    for key in entries
                    if (hint := cls.retired_hint(str(group).lower(), str(key).lower()))
                )
        if hints:
            raise ValueError("\n".join(hints))
        return data

    simulation_name_settings: SimulationNameSettings
    time_stepping: TimeStepping
    grid_settings: GridSettings
    s_coord: SCoord
    param_settings: ParamSettings
    initial_conditions: InitialConditions
    forcing_files: ForcingFiles = Field(default_factory=ForcingFiles)
    surf_frc_settings: SurfFrcSettings
    river_frc_settings: RiverFrcSettings
    tidal_frc_settings: TidalFrcSettings
    basic_output_settings: _BasicOutputSettingsCommon
    ts_output_settings: TsOutputSettings
    frc_output_settings: FrcOutputSettings
    extract_data_settings: ExtractDataSettings
    sponge_tune_settings: _SpongeTuneSettingsCommon
    calc_pflx_settings: CalcPflxSettings
    zslice_settings: ZsliceSettings
    bgc_settings: BgcSettings
    marbl_biogeochemistry_settings: MarblBiogeochemistrySettings
    cdr_frc_settings: CdrFrcSettings
    cdr_output_settings: CdrOutputSettings
    upscale_settings: UpscaleSettings
    bottom_drag_settings: BottomDragSettings
    vertical_mixing_settings: VerticalMixingSettings
    v_sponge_settings: VSpongeSettings
    diagnostics_settings: DiagnosticsSettings
    random_output_settings: RandomOutputSettings
    surf_flx_output_settings: SurfFlxOutputSettings
    pipe_frc_settings: PipeFrcSettings
    particles_settings: _ParticlesSettingsCommon

    @property
    def reference_date(self) -> list[int]:
        """The model reference date (t=0): year, month, day; each schema says where
        its release keeps it.
        """
        raise NotImplementedError(f"{type(self).__name__} does not give reference_date")

    @property
    def rho0(self) -> float:
        """The Boussinesq reference density (kg/m3); each schema says where its
        release keeps it.
        """
        raise NotImplementedError(f"{type(self).__name__} does not give rho0")

    @classmethod
    def unknown_override_keys(cls, overrides: dict[str, dict[str, Any]]) -> list[str]:
        """List override entries whose names do not exist in this schema.

        Checks group and key *names* only — values are not validated here; the
        authoritative validation happens when overrides are merged onto a real
        namelist and re-validated against the full schema.

        Parameters
        ----------
        overrides : dict[str, dict[str, Any]]
            Mapping of namelist group name to key/value overrides.

        Returns
        -------
        list[str]
            One human-readable violation per unknown group or key; empty when
            every name exists in the schema.
        """
        if cls is RomsNamelistBase:
            raise TypeError(cls._NOT_A_USABLE_SCHEMA_MSG)

        violations: list[str] = []
        for group, entries in overrides.items():
            field = cls.model_fields.get(group)
            annotation = field.annotation if field is not None else None
            if not (isinstance(annotation, type) and issubclass(annotation, BaseModel)):
                violations.append(
                    cls._with_retired_hint(f"unknown namelist group {group!r}", group)
                )
                continue
            group_model = cast("type[BaseModel]", annotation)
            violations.extend(
                cls._with_retired_hint(
                    f"unknown key {key!r} in namelist group {group!r}", group, key
                )
                for key in entries
                if key not in group_model.model_fields
            )
        return violations

    @classmethod
    def retired_entry(cls, group: str, key: str | None = None) -> RetiredName | None:
        """The record of ``(group, key)`` in :attr:`retired_names`, else of the whole
        group, else ``None``. Names are lowercase.
        """
        return cls.retired_names.get((group, key)) or cls.retired_names.get(
            (group, None)
        )

    @classmethod
    def retired_hint(cls, group: str, key: str | None = None) -> str | None:
        """Say where a group or key the release retired went.

        Parameters
        ----------
        group : str
            The namelist group.
        key : str, optional
            The key in it; leave it out to ask about the whole group.

        Returns
        -------
        str or None
            ``"<old> is gone in ucla-roms <release>: set <new>"``, or the reason
            it is gone; ``None`` when the release did not retire the name.
        """
        entry = cls.retired_entry(group, key)
        if entry is None:
            return None
        whole = key is None or (group, key) not in cls.retired_names
        old = f"group {group!r}" if whole else f"key {key!r} of group {group!r}"
        release = format_roms_version(entry.release)
        return f"{old} is gone in ucla-roms {release}: {entry.describe()}"

    @classmethod
    def _with_retired_hint(
        cls, violation: str, group: str, key: str | None = None
    ) -> str:
        """`violation`, with the hint for a retired name appended."""
        hint = cls.retired_hint(group, key)
        return f"{violation}; {hint}" if hint else violation

    # ---- f90nml round-trip ----
    @classmethod
    def from_f90nml(cls, nml: f90nml.Namelist) -> Self:
        """Build a validated model from a parsed ``f90nml.Namelist``.

        Each ``&group`` in the namelist becomes a nested model; group and key
        names must match the model exactly, as the schema is strict
        (``extra="forbid"``).

        Parameters
        ----------
        nml : f90nml.Namelist
            A namelist parsed by ``f90nml`` (e.g. via :func:`f90nml.read`).

        Returns
        -------
        Self
            The validated model.
        """
        return cls.model_validate({k: dict(v) for k, v in nml.items()})

    @classmethod
    def read(cls, path: str | Path) -> Self:
        """Read and validate a ``namelist.nml`` file from disk.

        Parameters
        ----------
        path : str or Path
            Path to the ROMS ``namelist.nml`` file.

        Returns
        -------
        Self
            The validated model parsed from the file.
        """
        return cls.from_f90nml(f90nml.read(str(path)))

    def to_f90nml_dict(self) -> dict:
        """Serialize the model to a plain dict suitable for ``f90nml``.

        Mirrors ``write_roms_namelist`` by omitting the ``forcing_files`` group
        entirely when ``frcfiles`` is empty, so no empty ``&forcing_files`` group
        is written. A key whose value is ``None`` is left out (it is not set), except
        where the group names it in ``empty_value_keys``, and so is a group marked
        ``omitted_at_defaults`` that equals its defaults.

        Returns
        -------
        dict
            A nested dict suitable for constructing an ``f90nml.Namelist``.
        """
        d = self.model_dump()
        for name in list(d):
            model = getattr(self, name)
            if type(model).omitted_at_defaults and model == type(model)():
                del d[name]
                continue
            empty_ok = type(model).empty_value_keys
            d[name] = {
                k: v for k, v in d[name].items() if v is not None or k in empty_ok
            }
        # match write_roms_namelist: omit frcfiles entirely when empty
        if not d["forcing_files"].get("frcfiles"):
            d["forcing_files"] = {}
        return d

    def write(self, path: str | Path) -> None:
        """Write the model to a ``namelist.nml`` file, overwriting if present.

        Parameters
        ----------
        path : str or Path
            Destination path for the written namelist.
        """
        f90nml.Namelist(self.to_f90nml_dict()).write(str(path), force=True)


class RomsNamelist(GroupsRetiredIn0_17_0, RomsNamelistBase):
    """The ROMS namelist schema for ucla-roms < 0.4.0.

    Kept unversioned (no suffix) for backward compatibility: this is the name
    historically imported by C-Star Forge and other consumers.
    """

    basic_output_settings: BasicOutputSettings
    particles_settings: ParticlesSettings
    sponge_tune_settings: SpongeTuneSettings


class RomsNamelistV0_4_0(RomsNamelist):
    """The ROMS namelist schema for ucla-roms >= 0.4.0, < 0.5.0.

    Adds `nt_cdr_oae`/`nt_cdr_dor` to `&PARAM_SETTINGS` (ucla-roms 839f21e8) on
    top of the < 0.4.0 schema; otherwise unchanged. Subclasses
    :class:`RomsNamelist` because the output groups are still the pre-0.5.0 ones.
    """

    param_settings: ParamSettingsV0_4_0


class RomsNamelistV0_5_0(GroupsRetiredIn0_17_0, RomsNamelistBase):
    """The ROMS namelist schema for ucla-roms >= 0.5.0, < 0.6.0 (PR #336).

    Carries the >= 0.4.0 `&PARAM_SETTINGS` (CDR tracer counts).
    """

    param_settings: ParamSettingsV0_4_0
    basic_output_settings: BasicOutputSettingsV0_5_0
    particles_settings: ParticlesSettingsV0_5_0
    sponge_tune_settings: SpongeTuneSettings


class RomsNamelistV0_6_0(RomsNamelistV0_5_0):
    """The ROMS namelist schema for ucla-roms >= 0.6.0, < 0.7.0.

    Adds `&PIO_SETTINGS` (ucla-roms PR #346) on top of the 0.5.0 schema;
    otherwise unchanged.
    """

    pio_settings: PioSettings = Field(default_factory=PioSettings)


class RomsNamelistV0_7_0(RomsNamelistV0_6_0):
    """The ROMS namelist schema for ucla-roms >= 0.7.0, < 0.9.0.

    Adds `&CDR_TRACER_OUTPUT_SETTINGS` and `&CDR_GAS_EXCH_OUTPUT_SETTINGS`
    (ucla-roms PR #351) on top of the 0.6.0 schema; otherwise unchanged. Both
    groups default to their ucla-roms reference values (output off), so an
    older namelist without them still validates; both are always written.
    """

    cdr_tracer_output_settings: CdrTracerOutputSettings = Field(
        default_factory=CdrTracerOutputSettings
    )
    cdr_gas_exch_output_settings: CdrGasExchOutputSettings = Field(
        default_factory=CdrGasExchOutputSettings
    )


class RomsNamelistV0_9_0(RomsNamelistV0_6_0):
    """The ROMS namelist schema for ucla-roms >= 0.9.0, < 0.11.0.

    Replaces `&CDR_TRACER_OUTPUT_SETTINGS` with `&CDR_LITE_OUTPUT_SETTINGS`
    (ucla-roms PR #372) and adds the optional `&CDR_LITE_SETTINGS` on top of the
    0.6.0 schema; `&CDR_GAS_EXCH_OUTPUT_SETTINGS` is unchanged. Subclasses
    :class:`RomsNamelistV0_6_0` rather than :class:`RomsNamelistV0_7_0` because
    pydantic cannot drop the inherited ``cdr_tracer_output_settings`` field,
    which 0.9.0 does not read. All three groups default to their ucla-roms
    reference values, so a namelist without them still validates; all are
    always written.
    """

    cdr_lite_settings: CdrLiteSettings = Field(default_factory=CdrLiteSettings)
    cdr_lite_output_settings: CdrLiteOutputSettings = Field(
        default_factory=CdrLiteOutputSettings
    )
    cdr_gas_exch_output_settings: CdrGasExchOutputSettings = Field(
        default_factory=CdrGasExchOutputSettings
    )


class RomsNamelistV0_11_0(RomsNamelistV0_9_0):
    """The ROMS namelist schema for ucla-roms >= 0.11.0, < 0.12.0.

    Adds `use_constant_Fe`/`constant_Fe_value` to `&MARBL_BIOGEOCHEMISTRY_SETTINGS`
    (ucla-roms PR #391) on top of the 0.9.0 schema; otherwise unchanged. Both
    keys are always written, which is why earlier releases (which stop on
    unknown namelist keys) keep the 0.9.0 schema.
    """

    marbl_biogeochemistry_settings: MarblBiogeochemistrySettingsV0_11_0


class RomsNamelistV0_12_0(RomsNamelistV0_11_0):
    """The ROMS namelist schema for ucla-roms >= 0.12.0, < 0.13.0.

    On top of the 0.11.0 schema: `&CDR_LITE_SETTINGS` gains
    `cdr_carbonate_sensitivity_time_interpolation` (ucla-roms PR #396, see
    :class:`CdrLiteSettingsV0_12_0`), always written, which is why earlier
    releases (which stop on unknown namelist keys) keep the 0.11.0 schema; and
    the `&EXTRACT_DATA_SETTINGS` per-child keys take one entry per child (PR
    #395, see :class:`ExtractDataSettingsV0_12_0`), which earlier releases reject
    as too many values.
    """

    extract_data_settings: ExtractDataSettingsV0_12_0
    cdr_lite_settings: CdrLiteSettingsV0_12_0 = Field(
        default_factory=CdrLiteSettingsV0_12_0
    )


class RomsNamelistV0_13_0(RomsNamelistV0_12_0):
    """The ROMS namelist schema for ucla-roms >= 0.13.0, < 0.14.0.

    Adds `v_sponge_trc` to `&V_SPONGE_SETTINGS` (see
    :class:`VSpongeSettingsV0_13_0`) on top of the 0.12.0 schema. It is always
    written, which is why earlier releases (which stop on unknown namelist keys)
    keep the 0.12.0 schema.
    """

    v_sponge_settings: VSpongeSettingsV0_13_0


class RomsNamelistV0_14_0(RomsNamelistV0_13_0):
    """The ROMS namelist schema for ucla-roms >= 0.14.0, < 0.15.0.

    Adds `wrt_avg_temp` and `wrt_avg_salt` to `&TS_OUTPUT_SETTINGS` (see
    :class:`TsOutputSettingsV0_14_0`) on top of the 0.13.0 schema. They are
    always written, which is why earlier releases (which stop on unknown namelist
    keys) keep the 0.13.0 schema.
    """

    ts_output_settings: TsOutputSettingsV0_14_0


class RomsNamelistV0_15_0(RomsNamelistV0_14_0):
    """The ROMS namelist schema for ucla-roms >= 0.15.0, < 0.16.0.

    Adds `&IMPLICIT_FS` (see :class:`ImplicitFsSettings`) on top of the 0.14.0
    schema. It is always written. Earlier releases never read the group (ROMS
    reads each group by name and skips the others), so a request for the
    implicit scheme would be silently ignored there: they keep the 0.14.0
    schema, which rejects the group.
    """

    implicit_fs: ImplicitFsSettings = Field(default_factory=ImplicitFsSettings)


class RomsNamelistV0_16_0(RomsNamelistV0_15_0):
    """The ROMS namelist schema for ucla-roms >= 0.16.0, < 0.17.0.

    Adds `pio_direct_read` to `&PIO_SETTINGS` (see :class:`PioSettingsV0_16_0`) on
    top of the 0.15.0 schema. It is always written, which is why earlier releases
    (which stop on unknown keys in that group) keep the 0.15.0 schema.
    """

    pio_settings: PioSettingsV0_16_0 = Field(default_factory=PioSettingsV0_16_0)


class RomsNamelistV0_17_0(RomsNamelistBase):
    """The ROMS namelist schema for ucla-roms >= 0.17.0, < 0.18.0.

    The first release without ``cppdefs.opt`` (ucla-roms PRs #503-#521): every
    former CPP key is a namelist setting, and MARBL and ParallelIO are build
    options (``make MARBL=yes PIO=yes``), so :attr:`reads_cppdefs_opt` is
    ``False``. The namelist is reorganized to the template ``src/namelist.nml``
    of ucla-roms: eight groups are required (``&SIMULATION_NAME_SETTINGS``,
    ``&TIME_STEPPING``, ``&PARAM_SETTINGS``, ``&GRID_SETTINGS``, ``&S_COORD``,
    ``&INITIAL_CONDITIONS``, ``&EOS_SETTINGS`` and ``&BOTTOM_DRAG_SETTINGS``), the
    others may be left out, and so may every key without a "(required ...)" note,
    each of which then has the template's value. A key a setting needs
    (``ndtfast`` unless the free surface is implicit, the linear-EOS coefficients,
    a restoring rate, ``cdr_forcing_type``) is checked here, with the other
    conditions ROMS stops on (``apply_sponge_tune`` without ``calc_pflx``,
    ``use_marbl`` without ``salinity``, ...). The groups and keys
    of :data:`RETIRED_IN_0_17_0` are refused with their replacement named.

    It subclasses :class:`RomsNamelistBase` and not :class:`RomsNamelistV0_16_0`,
    which has the groups this release retired, so order releases with
    :func:`namelist_schema_release`, not ``issubclass``. All new keys are always
    written, which is why earlier releases (which stop on unknown keys) keep the
    0.16.0 schema.
    """

    reads_cppdefs_opt: ClassVar[bool] = False
    retired_names: ClassVar[Mapping[tuple[str, str | None], RetiredName]] = (
        RETIRED_IN_0_17_0
    )

    # The four overrides below that carry `type: ignore[assignment]` give a group a
    # class that is not a subclass of the one `RomsNamelistBase` annotates, since a
    # subclass cannot drop a key or make a required one optional; pydantic accepts
    # it, and `sponge_tune_settings` of earlier schemas did the same.
    simulation_name_settings: SimulationNameSettingsV0_17_0
    time_stepping: TimeSteppingV0_17_0  # type: ignore[assignment]
    param_settings: ParamSettingsV0_17_0
    grid_settings: GridSettingsV0_17_0
    initial_conditions: InitialConditionsV0_17_0
    eos_settings: EosSettings
    bottom_drag_settings: BottomDragSettingsV0_17_0
    boundary_settings: BoundarySettings = Field(default_factory=BoundarySettings)
    pio_settings: PioSettingsV0_16_0 = Field(default_factory=PioSettingsV0_16_0)
    surf_frc_settings: SurfFrcSettingsV0_17_0 = Field(
        default_factory=lambda: SurfFrcSettingsV0_17_0(surf_frc_type="none")
    )
    surface_restoring_settings: SurfaceRestoringSettings = Field(
        default_factory=SurfaceRestoringSettings
    )
    river_frc_settings: RiverFrcSettingsV0_17_0 = Field(
        default_factory=RiverFrcSettingsV0_17_0
    )
    tidal_frc_settings: TidalFrcSettingsV0_17_0 = Field(
        default_factory=TidalFrcSettingsV0_17_0
    )
    pipe_frc_settings: PipeFrcSettingsV0_17_0 = Field(
        default_factory=PipeFrcSettingsV0_17_0
    )
    numerics_settings: NumericsSettings = Field(default_factory=NumericsSettings)
    vertical_mixing_settings: VerticalMixingSettingsV0_17_0 = Field(
        default_factory=VerticalMixingSettingsV0_17_0
    )
    horizontal_mixing_settings: HorizontalMixingSettings = Field(
        default_factory=HorizontalMixingSettings
    )
    v_sponge_settings: VSpongeSettingsV0_17_0 = Field(
        default_factory=VSpongeSettingsV0_17_0
    )
    sponge_tune_settings: SpongeTuneSettingsV0_17_0 = Field(
        default_factory=SpongeTuneSettingsV0_17_0
    )
    implicit_fs: ImplicitFsSettings = Field(default_factory=ImplicitFsSettings)
    nhmg_settings: NhmgSettings = Field(default_factory=NhmgSettings)
    marbl_biogeochemistry_settings: MarblBiogeochemistrySettingsV0_17_0 = Field(
        default_factory=MarblBiogeochemistrySettingsV0_17_0
    )
    cdr_frc_settings: CdrFrcSettingsV0_17_0 = Field(  # type: ignore[assignment]
        default_factory=CdrFrcSettingsV0_17_0
    )
    cdr_lite_settings: CdrLiteSettingsV0_12_0 = Field(
        default_factory=CdrLiteSettingsV0_12_0
    )
    extract_data_settings: ExtractDataSettingsV0_17_0 = Field(
        default_factory=ExtractDataSettingsV0_17_0
    )
    upscale_settings: UpscaleSettingsV0_17_0 = Field(  # type: ignore[assignment]
        default_factory=UpscaleSettingsV0_17_0
    )
    basic_output_settings: BasicOutputSettingsV0_17_0 = Field(
        default_factory=BasicOutputSettingsV0_17_0
    )
    ts_output_settings: TsOutputSettingsV0_17_0 = Field(
        default_factory=TsOutputSettingsV0_17_0
    )
    frc_output_settings: FrcOutputSettingsV0_17_0 = Field(
        default_factory=FrcOutputSettingsV0_17_0
    )
    surf_flx_output_settings: SurfFlxOutputSettingsV0_17_0 = Field(
        default_factory=SurfFlxOutputSettingsV0_17_0
    )
    calc_pflx_settings: CalcPflxSettingsV0_17_0 = Field(
        default_factory=CalcPflxSettingsV0_17_0
    )
    zslice_settings: ZsliceSettingsV0_17_0 = Field(
        default_factory=ZsliceSettingsV0_17_0
    )
    diagnostics_settings: DiagnosticsSettingsV0_17_0 = Field(
        default_factory=DiagnosticsSettingsV0_17_0
    )
    random_output_settings: RandomOutputSettingsV0_17_0 = Field(
        default_factory=RandomOutputSettingsV0_17_0
    )
    particles_settings: ParticlesSettingsV0_17_0 = Field(
        default_factory=ParticlesSettingsV0_17_0
    )
    bgc_settings: BgcSettingsV0_17_0 = Field(  # type: ignore[assignment]
        default_factory=BgcSettingsV0_17_0
    )
    cdr_output_settings: CdrOutputSettingsV0_17_0 = Field(
        default_factory=CdrOutputSettingsV0_17_0
    )
    cdr_lite_output_settings: CdrLiteOutputSettingsV0_17_0 = Field(
        default_factory=CdrLiteOutputSettingsV0_17_0
    )
    cdr_gas_exch_output_settings: CdrGasExchOutputSettingsV0_17_0 = Field(
        default_factory=CdrGasExchOutputSettingsV0_17_0
    )
    # roms-marbl-gpu's groups, which ucla-roms accepts and ignores: one namelist
    # serves both models. Written only when set (`omitted_at_defaults`).
    tile_settings: GpuTileSettings = Field(default_factory=GpuTileSettings)
    passive_tracers: GpuPassiveTracersSettings = Field(
        default_factory=GpuPassiveTracersSettings
    )

    @property
    def reference_date(self) -> list[int]:
        """The model reference date (t=0): year, month, day."""
        return self.time_stepping.reference_date

    @property
    def rho0(self) -> float:
        """The Boussinesq reference density (kg/m3)."""
        return self.eos_settings.rho0

    def _steps_split_free_surface(self) -> bool:
        """Whether the run takes ``ndtfast`` fast time-steps: not with the implicit
        free surface (a schema whose run steps no free surface says so here).
        """
        return self.implicit_fs.fs_mode != "implicit"

    @model_validator(mode="after")
    def _check_conditional_keys(self) -> Self:
        """Require the keys a setting of another group needs: ``ndtfast`` when the
        run steps the split free surface (:meth:`_steps_split_free_surface`), and with ``eos = 'linear'``
        the coefficients ``tcoef`` and ``t0`` (``scoef`` and ``s0`` as well with
        ``salinity``). Also the other settings ROMS stops on across groups:
        ``apply_sponge_tune`` needs ``calc_pflx``, and ``use_marbl`` needs
        ``salinity``.
        """
        problems = []
        if self.time_stepping.ndtfast is None and self._steps_split_free_surface():
            problems.append(
                "time_stepping.ndtfast is required when the run steps the split free "
                "surface (implicit_fs.fs_mode = 'split'), which takes its fast "
                "time-steps from it"
            )
        if (
            self.sponge_tune_settings.apply_sponge_tune
            and not self.calc_pflx_settings.calc_pflx
        ):
            problems.append(
                "sponge_tune_settings.apply_sponge_tune needs "
                "calc_pflx_settings.calc_pflx to be true"
            )
        if (
            self.marbl_biogeochemistry_settings.use_marbl
            and not self.param_settings.salinity
        ):
            problems.append(
                "marbl_biogeochemistry_settings.use_marbl needs "
                "param_settings.salinity to be true: MARBL and its CDR outputs read "
                "salinity"
            )
        eos = self.eos_settings
        if eos.eos == "linear":
            needed = ["tcoef", "t0"]
            if self.param_settings.salinity:
                needed += ["scoef", "s0"]
            problems.extend(
                f"eos_settings.{key} is required with eos = 'linear'"
                + (" and salinity" if key in ("scoef", "s0") else "")
                for key in needed
                if getattr(eos, key) is None
            )
        if problems:
            raise ValueError("; ".join(problems))
        return self


# ---- Groups of ucla-roms >= 0.18.0 (RomsNamelistV0_18_0) ----

TracerAdvectionHorizontal = Literal["u3", "hsimt", "mpdata"]
"""The horizontal tracer-advection schemes `&TRACER_ADVECTION_SETTINGS` offers; the
active tracers take only 'u3' and 'hsimt' (:data:`ActiveHorizontal`)."""

ActiveHorizontal = Literal["u3", "hsimt"]
"""The horizontal schemes for temperature and salinity (`active_horizontal`): ROMS
stops on 'mpdata', which needs non-negative fields."""

TracerAdvectionVertical = Literal["default", "u3", "c4", "spline"]
"""The vertical tracer-advection schemes `&TRACER_ADVECTION_SETTINGS` offers
(`active_vertical`, `passive_vertical`)."""

MarblTendencyLimit = Literal["none", "count", "cell"]
"""The positivity scalings of MARBL's interior tendencies `marbl_tendency_limit`
offers (ucla-roms `&MARBL_BIOGEOCHEMISTRY_SETTINGS`)."""

BULK_AIR_HEIGHT_MIN: Final[float] = 0.5
"""The lowest `bulk_tair_height` and `bulk_qair_height` (m) ROMS accepts
(``src/bulk_frc.F90``)."""

BULK_AIR_HEIGHT_MAX: Final[float] = 100.0
"""The highest `bulk_tair_height` and `bulk_qair_height` (m) ROMS accepts
(``src/bulk_frc.F90``)."""


class TracerAdvectionSettings(_NmlGroup):
    """Tracer advection for two blocks (``&TRACER_ADVECTION_SETTINGS``, ucla-roms
    >= 0.18.0): the active tracers (temperature and salinity, ``active_*``) and the
    passive tracers (every other tracer, ``passive_*``: the ``passive_tracer<n>``
    dye tracers, the CDR_LITE tracers and the MARBL tracers). Optional in ucla-roms:
    an absent group, or these defaults, advect as before the group existed.

    ``'hsimt'`` and ``'mpdata'`` advect vertically as well, so they need
    ``*_vertical = 'default'``; ``'u3'`` or ``'c4'`` vertical schemes conflict with
    ``parabolic_splines`` (``&NUMERICS_SETTINGS``); the limiter and MPDATA stop the
    run with CDR_LITE tracers; and ``hsimt``, ``mpdata`` and ``passive_posdef_limit``
    stop it with ``adv_isoneutral``, ``diag_trc`` or ``do_upscale``.
    :func:`tracer_advection_problems` checks these, and :class:`RomsNamelistV0_18_0`
    applies it.
    """

    active_horizontal: ActiveHorizontal = Field(default="u3")
    """Temperature and salinity: 'u3' or 'hsimt'"""
    active_vertical: TracerAdvectionVertical = Field(default="default")
    """'default', 'u3', 'c4' or 'spline'"""
    passive_horizontal: TracerAdvectionHorizontal = Field(default="u3")
    """Passive tracers (dye, CDR_LITE, MARBL): 'u3', 'hsimt' or 'mpdata'"""
    passive_vertical: TracerAdvectionVertical = Field(default="default")
    """'default', 'u3', 'c4' or 'spline'"""
    passive_posdef_limit: bool = Field(default=False)
    """T: positivity-only flux limiter on the passive tracers"""
    mpdata_iters: int = Field(default=1, ge=1)
    """Antidiffusive passes of MPDATA (>= 1)"""
    mpdata_plain: bool = Field(default=False)
    """T: MPDATA without third-order terms and beta-ratio limiter (cheaper)"""
    posdef_report: bool = Field(default=False)
    """T: daily log of the limiter's activity per tracer (needs passive_posdef_limit)"""


class SurfFrcSettingsV0_18_0(SurfFrcSettingsV0_17_0):
    """``&SURF_FRC_SETTINGS`` for ucla-roms >= 0.18.0: adds the heights of the bulk
    formulae's air temperature and humidity. ROMS stops on a height outside
    0.5-100 m.
    """

    bulk_tair_height: float = Field(
        default=2.0, ge=BULK_AIR_HEIGHT_MIN, le=BULK_AIR_HEIGHT_MAX
    )
    """Height (m) of the input air temperature Tair (2 m in roms-tools forcing)"""
    bulk_qair_height: float = Field(
        default=2.0, ge=BULK_AIR_HEIGHT_MIN, le=BULK_AIR_HEIGHT_MAX
    )
    """Height (m) of the input humidity qair (2 m in roms-tools forcing)"""


class VerticalMixingSettingsV0_18_0(VerticalMixingSettingsV0_17_0):
    """``&VERTICAL_MIXING_SETTINGS`` for ucla-roms >= 0.18.0: adds ``lmd_vsmooth``."""

    lmd_vsmooth: bool = Field(default=True)
    """T: with vmix_scheme = 'lmd', vertical 1-2-1 smoothing of the interior viscosity and diffusivities"""


class MarblBiogeochemistrySettingsV0_18_0(MarblBiogeochemistrySettingsV0_17_0):
    """``&MARBL_BIOGEOCHEMISTRY_SETTINGS`` for ucla-roms >= 0.18.0: adds ``marbl_tendency_limit``."""

    marbl_tendency_limit: MarblTendencyLimit = Field(default="none")
    """Positivity scaling of MARBL's interior tendencies: 'none', 'count' or 'cell'"""


def default_vertical_scheme(horizontal: str, *, parabolic_splines: bool) -> str:
    """The vertical scheme a ``*_vertical = 'default'`` stands for, as ucla-roms
    0.18.0's ``namelist.nml`` gives it: with a ``'u3'`` horizontal scheme, ``'u3'``
    (C4 predictor, U3 corrector), or ``'spline'`` with ``parabolic_splines``;
    ``'hsimt'`` and ``'mpdata'`` advect vertically themselves.
    """
    if horizontal != "u3":
        return horizontal
    return "spline" if parabolic_splines else "u3"


def tracer_advection_problems(
    tracer_adv: TracerAdvectionSettings,
    *,
    parabolic_splines: bool,
    adv_isoneutral: bool,
    diag_trc: bool,
    do_upscale: bool,
    n_cdr_lite_tracers: int,
) -> list[str]:
    """The settings of ``&TRACER_ADVECTION_SETTINGS`` that stop ucla-roms 0.18.0 at
    start-up (``init_tracer_adv`` in ``src/tracer_adv_mod.F90``), given the settings
    of the other groups they conflict with.

    ROMS applies the passive settings only in a run with passive tracers. This
    function does not count the passive tracers, so a non-default passive setting
    counts as in effect here: it can refuse a setting ROMS would ignore in a run
    without passive tracers.

    Parameters
    ----------
    tracer_adv : TracerAdvectionSettings
        The group to check.
    parabolic_splines : bool
        ``&NUMERICS_SETTINGS`` ``parabolic_splines``.
    adv_isoneutral : bool
        ``&NUMERICS_SETTINGS`` ``adv_isoneutral``.
    diag_trc : bool
        ``&DIAGNOSTICS_SETTINGS`` ``diag_trc``.
    do_upscale : bool
        ``&UPSCALE_SETTINGS`` ``do_upscale``.
    n_cdr_lite_tracers : int
        The number of CDR_LITE tracers: ``nt_cdr_oae`` plus ``nt_cdr_dor`` of
        ``&PARAM_SETTINGS``.

    Returns
    -------
    list[str]
        One message per problem; empty when ROMS accepts the settings.
    """
    problems: list[str] = []
    if tracer_adv.posdef_report and not tracer_adv.passive_posdef_limit:
        problems.append(
            "tracer_advection_settings.posdef_report needs passive_posdef_limit "
            "to be true"
        )
    blocks = (
        ("active", tracer_adv.active_horizontal, tracer_adv.active_vertical),
        ("passive", tracer_adv.passive_horizontal, tracer_adv.passive_vertical),
    )
    for block, horizontal, vertical in blocks:
        if horizontal != "u3" and vertical != "default":
            problems.append(
                f"tracer_advection_settings.{block}_horizontal = '{horizontal}' "
                f"advects vertically as well; leave {block}_vertical = 'default'"
            )
        if vertical in ("u3", "c4") and parabolic_splines:
            problems.append(
                f"tracer_advection_settings.{block}_vertical = '{vertical}' "
                "conflicts with numerics_settings.parabolic_splines; set it to "
                "false and choose each block's vertical scheme here ('spline' for "
                "splines)"
            )
    if n_cdr_lite_tracers > 0 and (
        tracer_adv.passive_posdef_limit or tracer_adv.passive_horizontal == "mpdata"
    ):
        problems.append(
            "tracer_advection_settings.passive_posdef_limit and passive_horizontal "
            "= 'mpdata' need non-negative tracers, and the CDR_LITE tracers "
            "(param_settings.nt_cdr_oae, nt_cdr_dor) are signed anomalies; use "
            "'u3' or 'hsimt' without the limiter, or run without CDR_LITE tracers"
        )
    split = (
        tracer_adv.active_horizontal != "u3"
        or tracer_adv.passive_horizontal != "u3"
        or tracer_adv.passive_posdef_limit
    )
    if split:
        conflicts = [
            name
            for name, on in (
                ("numerics_settings.adv_isoneutral", adv_isoneutral),
                ("diagnostics_settings.diag_trc", diag_trc),
                ("upscale_settings.do_upscale", do_upscale),
            )
            if on
        ]
        if conflicts:
            problems.append(
                "tracer_advection_settings: 'hsimt', 'mpdata' and "
                f"passive_posdef_limit do not work with {', '.join(conflicts)}; "
                "use 'u3' and passive_posdef_limit = false, or switch those off"
            )
    return problems


class RomsNamelistV0_18_0(RomsNamelistV0_17_0):
    """The ROMS namelist schema for ucla-roms >= 0.18.0.

    Adds the optional ``&TRACER_ADVECTION_SETTINGS`` group,
    ``marbl_tendency_limit`` to ``&MARBL_BIOGEOCHEMISTRY_SETTINGS``,
    ``bulk_tair_height`` and ``bulk_qair_height`` to ``&SURF_FRC_SETTINGS`` and
    ``lmd_vsmooth`` to ``&VERTICAL_MIXING_SETTINGS`` (ucla-roms PRs #568-#571), on
    top of 0.17.0. The tracer-advection settings ROMS stops on across groups are checked
    by :func:`tracer_advection_problems`. All new keys are always written, which is
    why earlier releases (which stop on unknown keys) keep the 0.17.0 schema.
    """

    surf_frc_settings: SurfFrcSettingsV0_18_0 = Field(
        default_factory=lambda: SurfFrcSettingsV0_18_0(surf_frc_type="none")
    )
    vertical_mixing_settings: VerticalMixingSettingsV0_18_0 = Field(
        default_factory=VerticalMixingSettingsV0_18_0
    )
    marbl_biogeochemistry_settings: MarblBiogeochemistrySettingsV0_18_0 = Field(
        default_factory=MarblBiogeochemistrySettingsV0_18_0
    )
    tracer_advection_settings: TracerAdvectionSettings = Field(
        default_factory=TracerAdvectionSettings
    )

    @model_validator(mode="after")
    def _check_tracer_advection(self) -> Self:
        """Refuse the tracer-advection settings ROMS stops on."""
        problems = tracer_advection_problems(
            self.tracer_advection_settings,
            parabolic_splines=self.numerics_settings.parabolic_splines,
            adv_isoneutral=self.numerics_settings.adv_isoneutral,
            diag_trc=self.diagnostics_settings.diag_trc,
            do_upscale=self.upscale_settings.do_upscale,
            n_cdr_lite_tracers=(
                self.param_settings.nt_cdr_oae + self.param_settings.nt_cdr_dor
            ),
        )
        if problems:
            raise ValueError("; ".join(problems))
        return self


# ---- Group of the ucla-roms offline branch (RomsNamelistOfflineV0_18_0) ----

OfflineZetaMode = Literal["diagnose", "carry", "read"]
"""The free surfaces the offline tracers can be carried on (`offline_zeta_mode`)."""

OFFLINE_TIME_NAME_DEFAULT: Final = OCEAN_TIME_VARIABLE
"""The time variable of the saved physics when ``offline_time_name`` is not set."""

OFFLINE_STOP_PREFIX: Final = "OFFLINE_SETTINGS: offline = .true. "
"""Starts every message of :func:`offline_settings_problems`, as it starts ROMS's own."""


class OfflineSettings(_NmlGroup):
    """Offline tracer mode (``&OFFLINE_SETTINGS``, the ucla-roms offline branch): advance
    only the passive and CDR_LITE tracers on the saved physics (zeta, ubar, vbar, u, v,
    AKs, temp) of a completed run, read from ``frcfiles``. Optional in ucla-roms: an
    absent group means ``offline = .false.``.

    ROMS stops on the settings of other groups that offline mode cannot serve;
    :func:`offline_settings_problems` checks them and
    :class:`RomsNamelistOfflineV0_18_0` applies it.

    ROMS checks ``offline_zeta_mode`` and ``offline_relax_zeta`` only with
    ``offline = .true.``; here a value outside the Literal or a negative relaxation
    is refused even with offline off.
    An absent group holds the defaults and is not written.
    """

    omitted_at_defaults: ClassVar[bool] = True

    offline: bool = Field(default=False)
    """T: offline tracer run on saved physics"""
    offline_zeta_mode: OfflineZetaMode = Field(default="diagnose")
    """'diagnose' (saved zeta), 'carry' (zeta of the previous step) or 'read' (no budget)"""
    offline_relax_zeta: float = Field(default=0.0, ge=0.0)
    """Relaxation of the diagnosed zeta toward the saved one (1/s, >= 0)"""
    offline_bulk_frc: bool = Field(default=True)
    """Recompute rain and evaporation with the bulk formulas (needs surf_frc_type = 'bulk')"""
    offline_read_swflx: bool = Field(default=False)
    """T: read the saved rain minus evaporation (swflx, m/s) from frcfiles (not with offline_bulk_frc)"""
    offline_diagnostics: bool = Field(default=True)
    """Print the OFF-VOL and OFF-INV budgets every ninfo steps"""
    offline_flux_cor: bool = Field(default=False)
    """Add the barotropic flux correction du_cor0 from frcfiles (needs 'carry')"""
    offline_reuse_physics: bool = Field(default=True)
    """Take the physics at n from the previous step's n+1, not read again (same result)"""
    offline_read_ts: bool = Field(default=False)
    """Also read the saved salt each step"""
    offline_time_name: str = Field(default=OFFLINE_TIME_NAME_DEFAULT)
    """Time variable of the saved physics"""
    offline_ubar_from_u: bool = Field(default=False)
    """The physics files hold no ubar, vbar: integrate u, v instead"""


def offline_time_name(namelist_overrides: Mapping[str, Mapping[str, Any]]) -> str:
    """The time variable of the saved physics a run's `namelist_overrides` name,
    else the default.

    The one rule for the name when only the overrides are known (the namelist
    file is not read yet, or the step is not set up); a name set only in the
    namelist file is not seen here.

    Parameters
    ----------
    namelist_overrides : Mapping[str, Mapping[str, Any]]
        The blueprint's `namelist_overrides`.
    """
    return str(
        namelist_overrides.get("offline_settings", {}).get(
            "offline_time_name", OFFLINE_TIME_NAME_DEFAULT
        )
    )


def offline_read_swflx_of(
    namelist_overrides: Mapping[str, Mapping[str, Any]],
) -> bool | None:
    """Whether a run's `namelist_overrides` set ``offline_read_swflx``, as the
    namelist model reads the value (``"true"`` and ``1`` count as true).

    Parameters
    ----------
    namelist_overrides : Mapping[str, Mapping[str, Any]]
        The blueprint's `namelist_overrides`.

    Returns
    -------
    bool | None
        The value (false when the overrides do not set it), or None when the
        ``offline_settings`` overrides are not valid, which the run's prechecks
        report.
    """
    try:
        group = OfflineSettings.model_validate(
            namelist_overrides.get("offline_settings", {})
        )
    except ValueError:  # pydantic's ValidationError is one
        return None
    return group.offline_read_swflx


def offline_settings_of(nml: RomsNamelistBase) -> OfflineSettings | None:
    """The `OfflineSettings` of `nml`; None for a namelist tier that has no such group."""
    return getattr(nml, "offline_settings", None)


def is_offline(nml: RomsNamelistBase) -> bool:
    """Whether `nml` sets ``offline_settings.offline = .true.``.

    The one predicate for whether a run is offline: a tier without the group is
    not.
    """
    group = offline_settings_of(nml)
    return group is not None and group.offline


OFFLINE_PHYSICS_ALWAYS: Final = ("zeta", "u", "v", "AKs")
"""The saved variables an offline run always reads."""

OFFLINE_SWFLX_VARIABLE: Final = "swflx"
"""The saved rain minus evaporation an offline run reads with ``offline_read_swflx``."""

OFFLINE_SWFLX_UNITS: Final = ("m/s", "m s-1")
"""The ``units`` of `OFFLINE_SWFLX_VARIABLE` ROMS accepts, after trimming blanks
on both sides (``check_swflx_units``)."""


def offline_physics_variables(
    offline: OfflineSettings, *, cdr_lite_tracers: bool
) -> list[str]:
    """The variables ROMS reads from the saved physics of an offline run.

    Parameters
    ----------
    offline : OfflineSettings
        The run's offline settings.
    cdr_lite_tracers : bool
        Whether the run has CDR-LiTE tracers, which are advected with the
        saved temperature.
    """
    names = list(OFFLINE_PHYSICS_ALWAYS)
    if not offline.offline_ubar_from_u:
        names += ["ubar", "vbar"]
    if cdr_lite_tracers or offline.offline_bulk_frc:
        names.append("temp")
    if offline.offline_read_ts:
        names.append("salt")
    if offline.offline_read_swflx:
        names.append(OFFLINE_SWFLX_VARIABLE)
    return names


ONLINE_SETTINGS_ATTRIBUTE: Final = "settings"
"""The global attribute of ucla-roms output that records the run's namelist settings,
one line of blank-separated ``key=value`` pairs written as the namelist writes values."""

OFFLINE_ADVECTION_KEYS: Final = (
    ("numerics_settings", "parabolic_splines"),
    ("tracer_advection_settings", "passive_horizontal"),
    ("tracer_advection_settings", "passive_vertical"),
)
"""The (group, key) settings by which the online run advected its tracers: an offline
run must advect its tracers the same way."""


OFFLINE_BULK_HEIGHT_KEYS: Final = ("bulk_tair_height", "bulk_qair_height")
"""The ``&SURF_FRC_SETTINGS`` keys (heights, m) of the bulk formulas that an offline
run with ``offline_bulk_frc`` recomputes rain and evaporation with: they must match
the online run's, whose namelist is the only record of them."""


def _namelist_text(value: object) -> str:
    """Write a value as the namelist does: ``.true.``, ``'u3'``, ``0``."""
    if isinstance(value, bool):
        return ".true." if value else ".false."
    if isinstance(value, str):
        return f"'{value}'"
    return str(value)


def _canonical_setting(text: str) -> str:
    """A setting's text without quotes, case or the dots of a logical."""
    return text.strip().strip("'\"").strip(".").casefold()


def online_advection_differences(
    settings: str, nml: RomsNamelistBase
) -> tuple[list[str], list[str]]:
    """Compare the advection settings of the online run that wrote saved physics with
    those of the offline namelist.

    Parameters
    ----------
    settings : str
        The ``settings`` global attribute of the physics files.
    nml : RomsNamelistBase
        The offline run's namelist, with its overrides applied.

    Returns
    -------
    tuple[list[str], list[str]]
        One message per key whose values differ, naming the namelist key and both
        values, and the keys that could not be compared (absent from the attribute
        or from this namelist's tier).
    """
    online = dict(pair.partition("=")[::2] for pair in settings.split() if "=" in pair)
    differing: list[str] = []
    unknown: list[str] = []

    def compare(
        key: str, group: str, mine: str, theirs: str | None, shown: str
    ) -> None:
        if theirs is None:
            unknown.append(f"{group}.{key}")
        elif _canonical_setting(theirs) != _canonical_setting(mine):
            differing.append(
                f"{group}.{key} is {shown} here but {theirs} in the online run"
            )

    numerics = nml.numerics_settings
    advection = getattr(nml, "tracer_advection_settings", None)
    if advection is None:
        return [], [f"{g}.{k}" for g, k in OFFLINE_ADVECTION_KEYS]
    splines = numerics.parabolic_splines
    horizontal = advection.passive_horizontal
    compare(
        "parabolic_splines",
        "numerics_settings",
        _namelist_text(splines),
        online.get("parabolic_splines"),
        _namelist_text(splines),
    )
    compare(
        "passive_horizontal",
        "tracer_advection_settings",
        _namelist_text(horizontal),
        online.get("passive_horizontal"),
        _namelist_text(horizontal),
    )
    # 'default' stands for the scheme the horizontal one and parabolic_splines
    # imply, so it equals that scheme written out
    mine = default_vertical_scheme(horizontal, parabolic_splines=splines)
    if advection.passive_vertical != "default":
        mine = advection.passive_vertical
    theirs = _resolved_online_vertical(online)
    shown = _namelist_text(advection.passive_vertical)
    if advection.passive_vertical == "default":
        shown += f" ({mine})"
    if theirs is None:
        unknown.append("tracer_advection_settings.passive_vertical")
    elif theirs != mine:
        differing.append(
            f"tracer_advection_settings.passive_vertical is {shown} here but "
            f"{online['passive_vertical']} in the online run"
            + (
                ""
                if _canonical_setting(online["passive_vertical"]) != "default"
                else f" ({theirs})"
            )
        )
    return differing, unknown


def online_bulk_height_differences(
    online_namelist: str, nml: RomsNamelistBase
) -> tuple[list[str], list[str], bool]:
    """Compare the bulk-formula heights of the online run's namelist with those of
    the offline namelist (`OFFLINE_BULK_HEIGHT_KEYS`).

    Parameters
    ----------
    online_namelist : str
        The path of the namelist file the online run was made with.
    nml : RomsNamelistBase
        The offline run's namelist, with its overrides applied.

    Returns
    -------
    tuple[list[str], list[str], bool]
        One message per key whose values differ, naming the key and both values;
        the keys that could not be compared (absent or not a number in the online
        file, as in a release before 0.18.0, or absent from this namelist's tier;
        all of them if the file is unreadable); and whether the file is unreadable:
        it does not parse, or holds ``&surf_frc_settings`` more than once.
    """
    group = "surf_frc_settings"
    all_keys = [f"{group}.{key}" for key in OFFLINE_BULK_HEIGHT_KEYS]
    mine = getattr(nml, group, None)
    try:
        online = f90nml.read(str(online_namelist)).get(group, {})
    # f90nml's parser asserts (AssertionError, TypeError) on malformed input
    # instead of raising its own error, so any failure means an unreadable file
    except Exception:
        return [], all_keys, True
    if not isinstance(online, Mapping):  # the group is repeated: a list of groups
        return [], all_keys, True
    if mine is None:
        return [], all_keys, False
    differing: list[str] = []
    unknown: list[str] = []
    for key in OFFLINE_BULK_HEIGHT_KEYS:
        theirs = online.get(key)
        here = getattr(mine, key, None)
        if (
            isinstance(theirs, bool)
            or not isinstance(theirs, int | float)
            or isinstance(here, bool)
            or not isinstance(here, int | float)
        ):
            unknown.append(f"{group}.{key}")
        elif not math.isclose(here, theirs):
            differing.append(
                f"{group}.{key} is {here} here but {theirs} in the online run"
            )
    return differing, unknown, False


def _resolved_online_vertical(online: Mapping[str, str]) -> str | None:
    """The passive vertical scheme an online run's settings record names, with
    ``'default'`` resolved; None if the record does not say.
    """
    vertical = online.get("passive_vertical")
    if vertical is None:
        return None
    scheme = _canonical_setting(vertical)
    if scheme != "default":
        return scheme
    horizontal = online.get("passive_horizontal")
    splines = online.get("parabolic_splines")
    if horizontal is None or splines is None:
        return None
    return default_vertical_scheme(
        _canonical_setting(horizontal),
        parabolic_splines=_canonical_setting(splines) == "true",
    )


def offline_settings_problems(
    offline: OfflineSettings, nml: RomsNamelistV0_18_0
) -> list[str]:
    """The settings that stop ucla-roms' offline branch when ``offline = .true.``
    (``check_offline_settings`` in ``src/namelist_read_mod.F90`` and
    ``init_tracer_adv`` in ``src/tracer_adv_mod.F90``), given the other groups of `nml`.

    A group that `nml` leaves out holds ROMS's defaults, so it is checked as such.
    The values of ``offline_zeta_mode`` and ``offline_relax_zeta`` ROMS refuses are
    refused by their field types.

    Parameters
    ----------
    offline : OfflineSettings
        The group to check; ``offline = False`` (the default of an absent group)
        stops nothing.
    nml : RomsNamelistV0_18_0
        The namelist whose other groups the offline settings conflict with.

    Returns
    -------
    list[str]
        One message per problem, each starting :data:`OFFLINE_STOP_PREFIX`; empty
        when ROMS accepts the settings.
    """
    if not offline.offline:
        return []
    tracer_adv = nml.tracer_advection_settings
    param = nml.param_settings
    stops = (
        (
            nml.marbl_biogeochemistry_settings.use_marbl,
            "advances only passive and CDR_LITE tracers: set "
            "marbl_biogeochemistry_settings.use_marbl = false, or offline = false",
        ),
        (
            nml.implicit_fs.fs_mode == "implicit",
            "does not work with implicit_fs.fs_mode = 'implicit': offline runs do "
            "not step the free surface; set fs_mode = 'split' or offline = false",
        ),
        (
            nml.nhmg_settings.nhmg,
            "does not work with nhmg_settings.nhmg = true: the saved physics is "
            "not solved again; set nhmg = false or offline = false",
        ),
        (
            nml.extract_data_settings.do_extract,
            "does not write nesting data: set extract_data_settings.do_extract = "
            "false or offline = false",
        ),
        (
            nml.pipe_frc_settings.pipe_source,
            "does not work with pipe_frc_settings.pipe_source = true: set it to "
            "false or offline = false",
        ),
        (
            nml.cdr_frc_settings.cdr_volume,
            "does not work with cdr_frc_settings.cdr_volume = true: offline zeta is "
            "diagnosed from the saved barotropic flux, which has no source volume; "
            "set cdr_volume = false or offline = false",
        ),
        (
            nml.basic_output_settings.wrt_akt or nml.basic_output_settings.wrt_avg_akt,
            "keeps one Akt slot, so Akt is not written: set "
            "basic_output_settings.wrt_akt and wrt_avg_akt to false (both default "
            "to true)",
        ),
        (
            nml.vertical_mixing_settings.vmix_scheme == "analytical",
            "does not work with vertical_mixing_settings.vmix_scheme = 'analytical': "
            "it would overwrite the saved Akt; use 'lmd' or 'background'",
        ),
        (
            offline.offline_bulk_frc and nml.surf_frc_settings.surf_frc_type != "bulk",
            "with offline_bulk_frc = true needs surf_frc_settings.surf_frc_type = "
            "'bulk': set offline_bulk_frc = false or surf_frc_type = 'bulk'",
        ),
        (
            nml.sponge_tune_settings.apply_sponge_tune,
            "does not work with sponge_tune_settings.apply_sponge_tune = true: set "
            "it to false or offline = false",
        ),
        (
            nml.diagnostics_settings.diag_uv,
            "does not work with diagnostics_settings.diag_uv = true: set it to "
            "false or offline = false",
        ),
        (
            nml.diagnostics_settings.diag_trc,
            "does not work with diagnostics_settings.diag_trc = true: set it to "
            "false or offline = false",
        ),
        (
            offline.offline_read_ts and not param.salinity,
            "with offline_read_ts = true reads salt, which needs "
            "param_settings.salinity = true: set offline_read_ts = false or "
            "salinity = true",
        ),
        (
            offline.offline_flux_cor and offline.offline_zeta_mode != "carry",
            "with offline_flux_cor = true needs offline_zeta_mode = 'carry'",
        ),
        (
            offline.offline_read_swflx and offline.offline_bulk_frc,
            "with offline_read_swflx = true needs offline_bulk_frc = false: both "
            "would set rain and evaporation (P - E); set offline_bulk_frc = false "
            "or offline_read_swflx = false",
        ),
        (
            offline.offline_flux_cor and offline.offline_bulk_frc,
            "with offline_flux_cor = true needs offline_bulk_frc = false: the "
            "correction is made for the P - E the driver uses, the saved one "
            "(offline_read_swflx = true) or none, never the bulk recomputation",
        ),
        (
            nml.numerics_settings.adv_isoneutral,
            "does not work with numerics_settings.adv_isoneutral = true: the density "
            "gradients it needs are not computed offline; set it to false",
        ),
        (
            param.nt_passive + 2 * param.nt_cdr_oae + param.nt_cdr_dor <= 0,
            "has no tracer to step: set param_settings.nt_passive, nt_cdr_oae or "
            "nt_cdr_dor",
        ),
        (
            tracer_adv.passive_posdef_limit
            or tracer_adv.passive_horizontal == "mpdata",
            "does not work with tracer_advection_settings.passive_posdef_limit = "
            "true or passive_horizontal = 'mpdata': their fluxes bypass the budget "
            "the offline run reads; use 'u3' or 'hsimt' without the limiter",
        ),
    )
    return [OFFLINE_STOP_PREFIX + message for stopped, message in stops if stopped]


class RomsNamelistOfflineV0_18_0(RomsNamelistV0_18_0):
    """The ROMS namelist schema of the ucla-roms offline branch, based on 0.18.0.

    Adds the optional ``&OFFLINE_SETTINGS`` group (:class:`OfflineSettings`) to the
    0.18.0 schema. An absent group holds the defaults (offline off, as ROMS reads
    it) and is not written. The settings ROMS stops on with ``offline = .true.`` are
    checked by :func:`offline_settings_problems`. See :data:`UNRELEASED_NAMELIST_SCHEMA`
    for when it is selected.
    """

    offline_settings: OfflineSettings = Field(default_factory=OfflineSettings)

    def _steps_split_free_surface(self) -> bool:
        """An offline run steps no free surface, so ``ndtfast`` may be left out."""
        return super()._steps_split_free_surface() and not self.offline_settings.offline

    @model_validator(mode="after")
    def _check_offline(self) -> Self:
        """Refuse the settings ROMS stops on when offline mode is on."""
        problems = offline_settings_problems(self.offline_settings, self)
        if problems:
            raise ValueError("; ".join(problems))
        return self


# ---- Schema version selection ----


# Half-open ucla-roms version ranges ``[lower, upper)`` mapped to the schema
# class that applies; `None` bounds are unbounded. Ranges must be contiguous
# and non-overlapping, ordered oldest-first; the last entry's upper bound
# must be `None` (it covers "latest known release and beyond").
#
# Recipe for the next breaking namelist release (e.g. 0.19.0):
#   1. Add the release constant:
#        UCLA_ROMS_0_19_0: Final[tuple[int, int, int]] = (0, 19, 0)
#   2. Cap the current last entry's upper bound at the new version:
#        (UCLA_ROMS_0_18_0, UCLA_ROMS_0_19_0, RomsNamelistV0_18_0),
#   3. Append a new open-ended entry for the new schema:
#        (UCLA_ROMS_0_19_0, None, RomsNamelistV0_19_0),
#   4. Bump NEWEST_KNOWN_UCLA_ROMS (below) to the new release.
NAMELIST_SCHEMA_REGISTRY: tuple[
    tuple[
        tuple[int, int, int] | None, tuple[int, int, int] | None, type[RomsNamelistBase]
    ],
    ...,
] = (
    (None, UCLA_ROMS_0_4_0, RomsNamelist),
    (UCLA_ROMS_0_4_0, UCLA_ROMS_0_5_0, RomsNamelistV0_4_0),
    (UCLA_ROMS_0_5_0, UCLA_ROMS_0_6_0, RomsNamelistV0_5_0),
    (UCLA_ROMS_0_6_0, UCLA_ROMS_0_7_0, RomsNamelistV0_6_0),
    (UCLA_ROMS_0_7_0, UCLA_ROMS_0_9_0, RomsNamelistV0_7_0),
    (UCLA_ROMS_0_9_0, UCLA_ROMS_0_11_0, RomsNamelistV0_9_0),
    (UCLA_ROMS_0_11_0, UCLA_ROMS_0_12_0, RomsNamelistV0_11_0),
    (UCLA_ROMS_0_12_0, UCLA_ROMS_0_13_0, RomsNamelistV0_12_0),
    (UCLA_ROMS_0_13_0, UCLA_ROMS_0_14_0, RomsNamelistV0_13_0),
    (UCLA_ROMS_0_14_0, UCLA_ROMS_0_15_0, RomsNamelistV0_14_0),
    (UCLA_ROMS_0_15_0, UCLA_ROMS_0_16_0, RomsNamelistV0_15_0),
    (UCLA_ROMS_0_16_0, UCLA_ROMS_0_17_0, RomsNamelistV0_16_0),
    (UCLA_ROMS_0_17_0, UCLA_ROMS_0_18_0, RomsNamelistV0_17_0),
    (UCLA_ROMS_0_18_0, None, RomsNamelistV0_18_0),
)

# The newest ucla-roms release whose namelist C-Star has been checked against.
# A release tag above it still selects the last registry entry, but warns: that
# release may write or expect a namelist key C-Star does not model. Bump it
# with every new tier (recipe step 4 above) and also for a release that changes
# no namelist key (a patch release such as 0.12.1), once checked. Never below the last entry's
# lower bound.
NEWEST_KNOWN_UCLA_ROMS: Final[tuple[int, int, int]] = UCLA_ROMS_0_18_0

UNRELEASED_NAMELIST_SCHEMA: Final[type[RomsNamelistBase]] = RomsNamelistOfflineV0_18_0
"""The schema :func:`namelist_schema_for_ref` selects, in place of the last registry
entry, for a ref that is not a release tag or a commit hash: the 0.18.0 schema plus
the ``&OFFLINE_SETTINGS`` group of the ucla-roms offline branch
(``claude/offline-0.18``). Pin that branch by its name or a tag that is not
``X.Y.Z``, never by commit hash: a hash resolves to its release tag and takes that
release's schema, which refuses the group.

- Every such ref selects it: a branch name such as ``main``, a tag that is not
  ``X.Y.Z``, ``None`` and ``""``.
- Such a pin accepts an ``offline_settings`` override.
- A build records the schema's class name, so a branch build made before this schema
  existed (recorded as ``RomsNamelistV0_18_0``) refuses the group until it is rebuilt.

It must subclass the last registry entry (:func:`registered_namelist_schema` relies
on it). It is not in :data:`NAMELIST_SCHEMA_REGISTRY`, which orders releases:
:func:`namelist_schema_release` gives it the release of its registered base class.
"""


def namelist_schema_release(schema: type[RomsNamelistBase]) -> tuple[int, int, int]:
    """The oldest ucla-roms release that reads namelist schema ``schema``.

    Schemas are ordered by this, not by ``issubclass``: a schema need not subclass
    the one before it (:class:`RomsNamelistV0_17_0` does not subclass
    :class:`RomsNamelistV0_16_0`). A subclass of a registered schema takes its
    release.

    Parameters
    ----------
    schema : type[RomsNamelistBase]
        A schema of :data:`NAMELIST_SCHEMA_REGISTRY`, or a subclass of one.

    Returns
    -------
    tuple[int, int, int]
        The lower bound of the schema's range in :data:`NAMELIST_SCHEMA_REGISTRY`;
        ``(0, 0, 0)`` for the schema of every release before 0.4.0.

    Raises
    ------
    ValueError
        If neither ``schema`` nor a class it inherits from is registered.
    """
    for klass in schema.__mro__:
        for lower, _, registered in NAMELIST_SCHEMA_REGISTRY:
            if registered is klass:
                return lower or (0, 0, 0)
    raise ValueError(f"{schema.__name__} is not a schema of NAMELIST_SCHEMA_REGISTRY")


def _parse_semver(ref: str) -> tuple[int, int, int] | None:
    r"""Parse a strict ``major.minor.patch`` version out of a git ref.

    Parameters
    ----------
    ref : str
        A git ref/tag string, e.g. ``"v0.5.0"`` or ``"0.5.0"``.

    Returns
    -------
    tuple[int, int, int] or None
        The parsed ``(major, minor, patch)`` tuple, or `None` if `ref` is not
        strictly of the form ``\d+\.\d+\.\d+`` (with at most one leading
        ``v`` stripped).
    """
    stripped = ref.removeprefix("v")
    match = re.fullmatch(r"(\d+)\.(\d+)\.(\d+)", stripped)
    if match is None:
        return None
    return (int(match.group(1)), int(match.group(2)), int(match.group(3)))


def roms_version_from_ref(ref: str | None) -> tuple[int, int, int] | None:
    """The ``(major, minor, patch)`` a ucla-roms git ref pins, or ``None`` when it is not a release tag (branch name, commit hash, empty)."""
    return _parse_semver(ref) if ref else None


SHORT_CHILD_NAME_MAX: Final = 12
"""The longest child name ucla-roms before 0.17.1 keeps whole without ParallelIO:
`extract_data.F90` reads ``<name>_eta_rho`` into a 20-character buffer."""

LONG_CHILD_NAMES_MIN_ROMS: Final = (0, 17, 1)
"""The first ucla-roms release that keeps longer names whole (ucla-roms #562)."""


def long_child_name_problems(names: Iterable[str], roms_ref: str | None) -> list[str]:
    """Child names that ucla-roms `roms_ref`, built without ParallelIO, would cut
    short. A pin that is not a release tag only warns.
    """
    long_names = [name for name in names if len(name) > SHORT_CHILD_NAME_MAX]
    if not long_names:
        return []
    message = (
        f"child names {', '.join(long_names)} are longer than "
        f"{SHORT_CHILD_NAME_MAX} characters, which ucla-roms before 0.17.1 cuts "
        "short without ParallelIO"
    )
    version = roms_version_from_ref(roms_ref)
    if version is None:
        warnings.warn(
            f"{message}; check that ucla-roms {roms_ref!r} is 0.17.1 or later",
            UserWarning,
            stacklevel=2,
        )
        return []
    if version < LONG_CHILD_NAMES_MIN_ROMS:
        return [
            f"{message} (pinned: {roms_ref}); shorten them, build with "
            "ParallelIO, or use ucla-roms 0.17.1 or later"
        ]
    return []


_COMMIT_HASH_RE = re.compile(r"[0-9a-fA-F]{7,40}")
"""A plausible (possibly abbreviated) git commit hash — used to decide whether
an unparseable ref is worth resolving to a release tag via the local clone."""


def is_commit_hash(ref: str | None) -> bool:
    """Whether a ucla-roms git ref is a commit hash, the kind of ref that is resolved to its nearest release tag (:func:`release_ref_for_remote`)."""
    return ref is not None and _COMMIT_HASH_RE.fullmatch(ref) is not None


def _warn_commit_ahead_of_release(
    checkout_target: str,
    tag: str,
    commits_ahead: int,
    codebase: str = "ucla-roms",
) -> None:
    """Warn that a commit pin may hold namelist changes its release's schema lacks.

    `codebase` names the repository the pin refers to (``"ucla-roms"``, or
    ``"roms-marbl-gpu"`` for :func:`gpu_namelist_schema_for_ref`). Reported at
    the caller of the public function that calls this helper.
    """
    warnings.warn(
        f"{codebase} commit {checkout_target!r} is {commits_ahead} "
        f"commit(s) after release {tag}; using that release's "
        f"namelist schema. If the commit contains unreleased "
        f"breaking namelist changes, C-Star may not match them.",
        UserWarning,
        stacklevel=3,
    )


def format_roms_version(version: tuple[int, int, int]) -> str:
    """A ucla-roms version tuple as its release tag, e.g. ``(0, 12, 0)`` -> ``"0.12.0"``."""
    return ".".join(str(part) for part in version)


_LOGGED_NEWER_THAN_KNOWN: set[tuple[int, int, int]] = set()
"""Releases already logged by :func:`_warn_newer_than_known`: logging is not
silenced by warning filters, and the wizard reselects the schema on every
rebuild, so each release is logged once per process."""


def _warn_newer_than_known(
    checkout_target: str,
    release_tag: str | None,
    version: tuple[int, int, int],
    cls: type[RomsNamelistBase],
) -> None:
    """Warn that a ucla-roms release is newer than the newest one C-Star knows.

    Emitted as a `UserWarning` on every call (reported at the caller of
    :func:`namelist_schema_for_ref`) and logged once per release `version`
    (``0.15.0``, ``v0.15.0`` and a hash on that tag log once between them).
    `release_tag` is the tag a commit-hash `checkout_target` resolved to, or
    `None` when `checkout_target` is itself the tag.
    """
    tag = release_tag or checkout_target
    pinned = (
        f"ucla-roms commit {checkout_target!r} (release {release_tag})"
        if release_tag
        else f"ucla-roms release {checkout_target}"
    )
    message = (
        f"{pinned} is newer than the newest release this C-Star knows "
        f"({format_roms_version(NEWEST_KNOWN_UCLA_ROMS)}); using the latest "
        f"namelist schema C-Star has ({cls.__name__}). If {tag} changed the "
        f"namelist, ROMS may stop on the generated namelist or run on the "
        f"default of a key it lacks. Upgrade C-Star, or pin a ucla-roms release "
        f"at or below {format_roms_version(NEWEST_KNOWN_UCLA_ROMS)}."
    )
    warnings.warn(message, UserWarning, stacklevel=3)
    if version not in _LOGGED_NEWER_THAN_KNOWN:
        _LOGGED_NEWER_THAN_KNOWN.add(version)
        log.warning(message)


def namelist_schema_for_ref(
    checkout_target: str | None, repo_path: str | Path | None = None
) -> type[RomsNamelistBase]:
    """Select the ``RomsNamelistBase`` subclass matching a ucla-roms ref.

    Parameters
    ----------
    checkout_target : str or None
        The ucla-roms git ref (tag, branch, or commit hash) C-Star is pinned
        to, e.g. from ``ExternalCodeBase.source.checkout_target``.
    repo_path : str or Path, optional
        Path to a local clone of ucla-roms. When given and `checkout_target`
        looks like a commit hash, the hash is resolved to its nearest
        ancestor release tag (``git describe --tags``) and that release's
        schema is selected — a commit hash pins the ucla-roms source exactly,
        so its namelist layout is the one of the release it descends from. A
        `UserWarning` is emitted if the commit is ahead of the tag (it could
        contain unreleased namelist changes).

    Returns
    -------
    type[RomsNamelistBase]
        The namelist schema class whose ucla-roms version range contains
        `checkout_target`, if it parses as a strict ``major.minor.patch``
        semantic version (an optional leading ``v`` is stripped first) or is
        a commit hash resolvable to a release tag via `repo_path`. Otherwise
        (`None`, a branch name, an unresolvable hash, or an unparsable
        string), a `UserWarning` is emitted and
        :data:`UNRELEASED_NAMELIST_SCHEMA` is returned, except for a commit hash,
        which gets the last (most recent) registry entry's class.

    Warns
    -----
    UserWarning
        If `checkout_target` is not a release tag (see above), if a commit
        hash is ahead of its release tag, or if the release `checkout_target`
        names or resolves to is newer than :data:`NEWEST_KNOWN_UCLA_ROMS`: the
        last registry entry's class is used for it, but that release may have
        namelist changes C-Star does not model. The newer-release warning is
        also logged, once per release per process.
    """
    version = _parse_semver(checkout_target) if checkout_target is not None else None
    release_tag: str | None = None

    if (
        version is None
        and checkout_target is not None
        and repo_path is not None
        and is_commit_hash(checkout_target)
    ):
        described = _describe_nearest_tag(repo_path, checkout_target)
        if described is not None:
            release_tag, commits_ahead = described
            version = _parse_semver(release_tag)
            if version is not None and commits_ahead:
                _warn_commit_ahead_of_release(
                    checkout_target, release_tag, commits_ahead
                )

    last_cls = NAMELIST_SCHEMA_REGISTRY[-1][2]
    if version is None:
        # A hash that did not resolve to a release is no branch: it stays on the
        # release schema, as a hash that did.
        if is_commit_hash(checkout_target):
            unreleased, role = last_cls, "the latest known namelist schema"
        else:
            unreleased = UNRELEASED_NAMELIST_SCHEMA
            role = "the namelist schema for unreleased ucla-roms"
        warnings.warn(
            f"ucla-roms ref {checkout_target!r} is not a release tag; using "
            f"{role} ({unreleased.__name__}). If this ref contains unreleased "
            f"breaking namelist changes, C-Star may not match them — use at your "
            f"own risk. Pin a ucla-roms release tag (e.g. 'v0.5.0') to get "
            f"version-matched validation.",
            UserWarning,
            stacklevel=2,
        )
        return unreleased
    # A parsed version implies a `checkout_target`; the second test narrows its
    # type. NEWEST_KNOWN_UCLA_ROMS is never below the last entry's lower bound,
    # so a newer release always selects the last entry.
    if version > NEWEST_KNOWN_UCLA_ROMS and checkout_target is not None:
        _warn_newer_than_known(checkout_target, release_tag, version, last_cls)
        return last_cls
    for lower, upper, cls in NAMELIST_SCHEMA_REGISTRY:
        if (lower is None or version >= lower) and (upper is None or version < upper):
            return cls
    # Unreachable given a well-formed, contiguous registry with an
    # open-ended last entry, but keeps mypy happy about the return type.
    return last_cls


def namelist_schema_named(name: str) -> type[RomsNamelistBase] | None:
    """The registered namelist schema class called `name`, or `None` when this C-Star has none by that name.

    Reads back a schema recorded by its class name (e.g. ``"RomsNamelistV0_12_0"``),
    such as the one a compiled ROMS executable was built for.
    """
    registered = (*NAMELIST_SCHEMA_REGISTRY, *GPU_NAMELIST_SCHEMA_REGISTRY)
    classes = [cls for _, _, cls in registered] + [UNRELEASED_NAMELIST_SCHEMA]
    return next((cls for cls in classes if cls.__name__ == name), None)


def registered_namelist_schema(
    schema: type[RomsNamelistBase],
) -> type[RomsNamelistBase]:
    """The schema of :data:`NAMELIST_SCHEMA_REGISTRY` that `schema`, as
    :func:`namelist_schema_for_ref` returns it, stands for: the last entry for
    :data:`UNRELEASED_NAMELIST_SCHEMA`, `schema` itself otherwise.

    For a consumer keyed by registered schemas, which has nothing of its own for the
    unreleased-ref schema.
    """
    if schema is UNRELEASED_NAMELIST_SCHEMA:
        return NAMELIST_SCHEMA_REGISTRY[-1][2]
    return schema


@functools.cache
def release_ref_for_remote(location: str, checkout_target: str) -> str:
    """Resolve a ucla-roms commit hash to its release tag without a local clone.

    Gives callers that have no clone of ucla-roms (Forge) the answer
    :func:`namelist_schema_for_ref` gives callers that do (``repo_path=``):
    the nearest ancestor release tag of a commit hash, found in a throwaway
    treeless clone of `location`. Passing the result to
    :func:`namelist_schema_for_ref` then selects the same schema as passing the
    hash with a local clone.

    The result is cached per ``(location, checkout_target)`` for the lifetime of
    the process: at most one clone and one warning per pair, and a failed
    resolution stays cached until the process exits.

    Parameters
    ----------
    location : str
        The URI or path of the ucla-roms repository the pin refers to.
    checkout_target : str
        The ucla-roms git ref (tag, branch, or commit hash) C-Star is pinned to.

    Returns
    -------
    str
        The release tag `checkout_target` resolves to if it is a commit hash
        with a release-tagged ancestor in `location`. Any other `checkout_target`
        (a release tag, a branch name, ``""``) is returned unchanged without
        touching `location`, and so is a commit hash that cannot be resolved.

    Warns
    -----
    UserWarning
        If the commit is ahead of the release tag (it could contain unreleased
        namelist changes), or if a commit hash cannot be resolved (no network,
        unreachable or private `location`, or a commit on no branch or tag of
        it) and the latest known namelist schema is used for it.
    """
    if not is_commit_hash(checkout_target):
        return checkout_target

    described = _describe_remote_nearest_tag(location, checkout_target)
    if described is not None and _parse_semver(described[0]) is not None:
        tag, commits_ahead = described
        if commits_ahead:
            _warn_commit_ahead_of_release(checkout_target, tag, commits_ahead)
        return tag

    warnings.warn(
        f"Could not resolve ucla-roms commit {checkout_target!r} in {location} to "
        f"a release tag; using the latest known namelist schema "
        f"({NAMELIST_SCHEMA_REGISTRY[-1][2].__name__}). If the ucla_roms step "
        f"refuses the namelist, pin a release tag (or use a branch pin).",
        UserWarning,
        stacklevel=2,
    )
    return checkout_target


# ---- roms-marbl-gpu schema selection ----

# roms-marbl-gpu releases, as comparable version tuples (named so registry entries
# read as versions). The repository tags them with a pre-release suffix
# (``v0.1.3-beta``), which `_parse_gpu_release` drops, or plainly (``0.2.0``).
UCLA_ROMS_GPU_0_1_3: Final[tuple[int, int, int]] = (0, 1, 3)
UCLA_ROMS_GPU_0_2_0: Final[tuple[int, int, int]] = (0, 2, 0)
UCLA_ROMS_GPU_0_3_1: Final[tuple[int, int, int]] = (0, 3, 1)

FsGpuCoarse = Literal["device", "host"]
"""Where roms-marbl-gpu solves the global multigrid levels (``fs_gpu_coarse``)."""


class GpuImplicitFsSettings(ImplicitFsSettings):
    """``&IMPLICIT_FS`` for roms-marbl-gpu 0.2.0: the five keys of the ucla-roms
    template and the GPU tuning keys, which ucla-roms stops on (so its template, and
    :class:`ImplicitFsSettings`, leave them out; ``NAMELIST_COMPAT`` and
    ``src/device/implicit_fs_data.F90`` describe them). A tuning key left as ``None``
    is not written: the model's default applies.
    """

    fs_gpu_gather: int | None = Field(default=None, ge=0)
    """> 0: gather the multigrid hierarchy into one global grid at the first coarse level with at most this many global cells; 0: the CPU's rule alone (default 40000)"""
    fs_gpu_coarse: FsGpuCoarse | None = Field(default=None)
    """'device': the global levels on every GPU, the coarsest Cholesky solve on the host; 'host': all global levels on the host, as the CPU (default 'device')"""
    fs_gpu_graph: int | None = Field(default=None)
    """1: the device global levels' down and up legs as CUDA graphs (default 0)"""
    fs_gpu_opt: int | None = Field(default=None, ge=0, le=65535)
    """Bit mask of the latency levers of the solve; bit 512 changes the rounding of the PCG sums, every other bit is bit-identical to 0 (default 65495)"""
    fs_gpu_timers: int | None = Field(default=None, ge=0, le=2)
    """1: FS_COST pieces with a device synchronisation at each piece boundary; 2: the FS window only (timing runs; default 0)"""


class RomsGpuNamelistV0_2_0(RomsNamelistV0_17_0):
    """The namelist schema of roms-marbl-gpu 0.2.0 and 0.3.0: the ucla-roms 0.17.0 namelist
    (:class:`RomsNamelistV0_17_0`, the template of both models, which also has the
    GPU-only groups ``&TILE_SETTINGS`` and ``&PASSIVE_TRACERS`` that ucla-roms
    ignores) and the GPU tuning keys of ``&IMPLICIT_FS``, the one part of the GPU's
    ``src/namelist.nml`` ucla-roms stops on. It is no schema of ucla-roms, so it is
    not in :data:`NAMELIST_SCHEMA_REGISTRY`; :func:`namelist_schema_release` gives
    it 0.17.0's release.
    """

    implicit_fs: GpuImplicitFsSettings = Field(default_factory=GpuImplicitFsSettings)


class RomsGpuNamelistV0_3_1(RomsNamelistV0_18_0):
    """The namelist schema of roms-marbl-gpu >= 0.3.1: the ucla-roms 0.18.0 namelist
    (:class:`RomsNamelistV0_18_0`, with the GPU-only groups of the 0.17.0 one) and
    the GPU tuning keys of ``&IMPLICIT_FS``. It is no schema of ucla-roms, so it is
    not in :data:`NAMELIST_SCHEMA_REGISTRY`; :func:`namelist_schema_release` gives
    it 0.18.0's release.
    """

    implicit_fs: GpuImplicitFsSettings = Field(default_factory=GpuImplicitFsSettings)


# Half-open roms-marbl-gpu version ranges ``[lower, upper)`` mapped to the schema
# class C-Star writes for them, in the shape of `NAMELIST_SCHEMA_REGISTRY`.
#
# roms-marbl-gpu is a CUDA-Fortran port of ucla-roms. Each release reads the
# namelist vocabulary of one ucla-roms release, recorded in the repository's
# ``NAMELIST_COMPAT`` file and README. From v0.1.2-beta a key the GPU does not
# know, in a group it reads, stops the run, so C-Star writes exactly that
# vocabulary:
#
# - up to v0.1.3-beta, the ucla-roms 0.11.0 vocabulary (`RomsNamelistV0_11_0`;
#   the file's table has no v0.1.3-beta row, the README names 0.11.0), with
#   ``akt_bak`` and ``tnu2`` taking one value per tracer from v0.1.3-beta.
#   ucla-roms 0.12.0 adds ``cdr_carbonate_sensitivity_time_interpolation`` and
#   0.13.0 adds ``v_sponge_trc``, which these releases reject.
# - from 0.2.0 (tagged ``0.2.0``), the ucla-roms 0.17.0 namelist
#   (`RomsGpuNamelistV0_2_0`): the GPU's ``src/namelist.nml`` is ucla-roms'
#   template unchanged plus a GPU-only section, so one namelist runs on both
#   models. It stops on the retired 0.16 names, as ucla-roms does. 0.3.0 reads
#   the 0.18.0 keys it knows, but not ``lmd_vsmooth``, so it keeps this entry
#   (every 0.18.0 key is optional with its default).
# - from 0.3.1, the ucla-roms 0.18.0 namelist (`RomsGpuNamelistV0_3_1`), which
#   0.3.1 reads whole (``lmd_vsmooth`` included).
#
# Recipe for a roms-marbl-gpu release that moves to a newer vocabulary (e.g. a
# 0.4.0 reading the ucla-roms 0.19.0 namelist):
#   1. Add the release constant:
#        UCLA_ROMS_GPU_0_4_0: Final[tuple[int, int, int]] = (0, 4, 0)
#   2. Cap the current last entry's upper bound at the new version:
#        (UCLA_ROMS_GPU_0_3_1, UCLA_ROMS_GPU_0_4_0, RomsGpuNamelistV0_3_1),
#   3. Append a new open-ended entry for the new schema (a subclass of the
#      ucla-roms tier with the GPU-only section):
#        (UCLA_ROMS_GPU_0_4_0, None, RomsGpuNamelistV0_4_0),
#   4. Bump NEWEST_KNOWN_UCLA_ROMS_GPU (below) to the new release.
# A release that only adds keys to the vocabulary it already reads needs no new
# entry, only the bump in step 4 once checked.
GPU_NAMELIST_SCHEMA_REGISTRY: tuple[
    tuple[
        tuple[int, int, int] | None, tuple[int, int, int] | None, type[RomsNamelistBase]
    ],
    ...,
] = (
    (None, UCLA_ROMS_GPU_0_2_0, RomsNamelistV0_11_0),
    (UCLA_ROMS_GPU_0_2_0, UCLA_ROMS_GPU_0_3_1, RomsGpuNamelistV0_2_0),
    (UCLA_ROMS_GPU_0_3_1, None, RomsGpuNamelistV0_3_1),
)

# The newest roms-marbl-gpu release whose namelist vocabulary C-Star has checked
# (``NAMELIST_COMPAT`` at that release). A release above it still selects the
# last registry entry, but warns: it may read a vocabulary C-Star does not write.
NEWEST_KNOWN_UCLA_ROMS_GPU: Final[tuple[int, int, int]] = UCLA_ROMS_GPU_0_3_1

# The oldest roms-marbl-gpu release C-Star drives. Earlier releases read two
# ``akt_bak`` values where C-Star writes one per tracer, so they stop at start-up;
# the application had no users on them.
OLDEST_SUPPORTED_UCLA_ROMS_GPU: Final[tuple[int, int, int]] = UCLA_ROMS_GPU_0_1_3


def check_supported_gpu_release(version: tuple[int, int, int], ref: str) -> None:
    """Refuse a roms-marbl-gpu release older than C-Star supports.

    Parameters
    ----------
    version : tuple[int, int, int]
        The release, as parsed from a tag or resolved from a commit.
    ref : str
        The tag or ref the user pinned, for the message.

    Raises
    ------
    ValueError
        If `version` is older than :data:`OLDEST_SUPPORTED_UCLA_ROMS_GPU`.
    """
    if version < OLDEST_SUPPORTED_UCLA_ROMS_GPU:
        oldest = format_roms_version(OLDEST_SUPPORTED_UCLA_ROMS_GPU)
        msg = (
            f"roms-marbl-gpu {ref} is older than the oldest release C-Star supports "
            f"({oldest}); pin v{oldest}-beta or later"
        )
        raise ValueError(msg)


_GPU_RELEASE_RE = re.compile(
    r"(\d+)\.(\d+)\.(\d+)(?:-[0-9A-Za-z-]+(?:\.[0-9A-Za-z-]+)*)?"
)
"""``major.minor.patch`` with an optional semver pre-release suffix
(``-beta``, ``-rc.1``), the shape of a roms-marbl-gpu release tag."""


def _parse_gpu_release(ref: str) -> tuple[int, int, int] | None:
    r"""Parse the ``(major, minor, patch)`` out of a roms-marbl-gpu release tag.

    Unlike :func:`_parse_semver`, accepts a pre-release suffix: roms-marbl-gpu
    tagged its releases ``v0.1.3-beta`` up to that one (and ``0.2.0`` since).

    Parameters
    ----------
    ref : str
        A git ref/tag string, e.g. ``"v0.1.3-beta"`` or ``"0.1.3"``.

    Returns
    -------
    tuple[int, int, int] or None
        The version, or `None` if `ref` is not ``\d+\.\d+\.\d+`` with an
        optional ``-<pre-release>`` suffix (after at most one leading ``v``),
        as a branch name or a commit hash is not.
    """
    match = _GPU_RELEASE_RE.fullmatch(ref.removeprefix("v"))
    if match is None:
        return None
    return (int(match.group(1)), int(match.group(2)), int(match.group(3)))


def gpu_namelist_schema_for_ref(
    checkout_target: str | None, repo_path: str | Path | None = None
) -> type[RomsNamelistBase]:
    """Select the namelist schema C-Star writes for a roms-marbl-gpu ref.

    The GPU counterpart of :func:`namelist_schema_for_ref`: the same selection,
    over :data:`GPU_NAMELIST_SCHEMA_REGISTRY` and roms-marbl-gpu release tags
    (an optional leading ``v`` and an optional pre-release suffix are accepted:
    ``v0.1.3-beta``, ``0.1.3``).

    Parameters
    ----------
    checkout_target : str or None
        The roms-marbl-gpu git ref (tag, branch, or commit hash) C-Star is
        pinned to.
    repo_path : str or Path, optional
        Path to a local clone of roms-marbl-gpu. When given and
        `checkout_target` looks like a commit hash, the hash is resolved to its
        nearest ancestor release tag (``git describe --tags``) and that
        release's schema is selected.

    Returns
    -------
    type[RomsNamelistBase]
        The schema class whose version range contains the release
        `checkout_target` names or resolves to. For anything else (`None`, a
        branch name, an unresolvable hash) or a release newer than
        :data:`NEWEST_KNOWN_UCLA_ROMS_GPU`, the last registry entry's class,
        with a warning.

    Warns
    -----
    UserWarning
        If `checkout_target` is not a release tag, if a commit hash is ahead of
        its release tag, or if the release is newer than
        :data:`NEWEST_KNOWN_UCLA_ROMS_GPU`: the GPU rejects a namelist key it
        does not know, so a release that moved to another vocabulary would stop
        on the generated namelist.

    Raises
    ------
    ValueError
        If the release (named, or resolved from a commit hash) is older than
        :data:`OLDEST_SUPPORTED_UCLA_ROMS_GPU`.
    """
    version = (
        _parse_gpu_release(checkout_target) if checkout_target is not None else None
    )
    release_tag: str | None = None
    commits_ahead = 0

    if (
        version is None
        and checkout_target is not None
        and repo_path is not None
        and is_commit_hash(checkout_target)
    ):
        described = _describe_nearest_tag(repo_path, checkout_target)
        if described is not None:
            release_tag, commits_ahead = described
            version = _parse_gpu_release(release_tag)
            if version is not None and commits_ahead:
                _warn_commit_ahead_of_release(
                    checkout_target, release_tag, commits_ahead, "roms-marbl-gpu"
                )

    if version is not None:
        pinned = (
            f"commit {checkout_target} ({commits_ahead} after {release_tag})"
            if release_tag and commits_ahead
            else release_tag or str(checkout_target)
        )
        check_supported_gpu_release(version, pinned)

    last_cls = GPU_NAMELIST_SCHEMA_REGISTRY[-1][2]
    if version is None:
        warnings.warn(
            f"roms-marbl-gpu ref {checkout_target!r} is not a release tag; using "
            f"the namelist schema of the latest known release ({last_cls.__name__}). "
            f"If this ref changed the namelist vocabulary it reads, the GPU model "
            f"may stop on the generated namelist. Pin a roms-marbl-gpu release tag "
            f"(e.g. '0.2.0') to get version-matched validation.",
            UserWarning,
            stacklevel=2,
        )
        return last_cls
    if version > NEWEST_KNOWN_UCLA_ROMS_GPU:
        pinned = (
            f"roms-marbl-gpu commit {checkout_target!r} (release {release_tag})"
            if release_tag
            else f"roms-marbl-gpu release {checkout_target}"
        )
        newest = format_roms_version(NEWEST_KNOWN_UCLA_ROMS_GPU)
        warnings.warn(
            f"{pinned} is newer than the newest roms-marbl-gpu release this "
            f"C-Star knows ({newest}); using its namelist schema "
            f"({last_cls.__name__}). If the release moved to a newer namelist "
            f"vocabulary, the GPU model may stop on the generated namelist. "
            f"Upgrade C-Star, or pin a roms-marbl-gpu release at or below {newest}.",
            UserWarning,
            stacklevel=2,
        )
        return last_cls
    for lower, upper, cls in GPU_NAMELIST_SCHEMA_REGISTRY:
        if (lower is None or version >= lower) and (upper is None or version < upper):
            return cls
    # Unreachable given a well-formed, contiguous registry with an open-ended
    # last entry, but keeps mypy happy about the return type.
    return last_cls
