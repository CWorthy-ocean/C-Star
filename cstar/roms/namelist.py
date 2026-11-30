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
- :class:`RomsNamelistV0_17_0` — the schema for ucla-roms **>= 0.17.0**, the first
  release without ``cppdefs.opt`` (ucla-roms PRs #503-#521). Every former CPP key
  is a namelist setting: adds ``&NUMERICS_SETTINGS``, ``&OPEN_BOUNDARY_SETTINGS``,
  ``&PERIODIC_SETTINGS`` and ``&NHMG_SETTINGS``, and keys in ``&GRID_SETTINGS``,
  ``&PARAM_SETTINGS``, ``&PIO_SETTINGS``, ``&INITIAL_CONDITIONS``,
  ``&SURF_FRC_SETTINGS``, ``&TS_OUTPUT_SETTINGS``, ``&BGC_SETTINGS``,
  ``&MARBL_BIOGEOCHEMISTRY_SETTINGS``, ``&BOTTOM_DRAG_SETTINGS``,
  ``&VERTICAL_MIXING_SETTINGS`` and ``&V_SPONGE_SETTINGS``, and renames ``ub_tune``
  in ``&SPONGE_TUNE_SETTINGS`` to ``apply_sponge_tune``, on top of 0.16.0. Its
  :attr:`~RomsNamelistBase.reads_cppdefs_opt` is ``False``.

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
:class:`RomsNamelistV0_17_0` from v0.2.0, the CPU's own namelist), and
:func:`gpu_namelist_schema_for_ref` selects it from the pinned roms-marbl-gpu ref.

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
import re
import warnings
from typing import TYPE_CHECKING, Any, ClassVar, Final, Literal, Self, cast

import f90nml
from pydantic import BaseModel, ConfigDict, Field, field_validator, model_validator

from cstar.base.gitutils import _describe_nearest_tag, _describe_remote_nearest_tag
from cstar.base.log import get_logger

if TYPE_CHECKING:
    from pathlib import Path

log = get_logger(__name__)

# Fortran array bounds declared in ROMS src/marbl_driver.F90 for the namelist
# string lists (pinned ucla-roms commit). A list longer than these would
# overflow the declared array at run time.
MARBL_TRACERS_TO_WRITE_MAX = 40
MARBL_DIAGNOSTICS_TO_WRITE_MAX = 64
# ucla-roms >= 0.12.0: `max_extract_chd` in src/param.F90, the length of the
# &EXTRACT_DATA_SETTINGS per-child arrays.
EXTRACT_CHILDREN_MAX = 8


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


class GridSettingsV0_17_0(GridSettings):
    """``&GRID_SETTINGS`` for ucla-roms >= 0.17.0: adds the former cpp keys
    ANA_GRID, SPHERICAL and CURVGRID. Each default is the Fortran initializer
    (``src/dimensions.F90``), so a namelist without the keys still validates.
    """

    ana_grid: bool = Field(default=False)
    """T: the grid from the case's ana_grid.h (grdname not used)"""
    spherical: bool = Field(default=True)
    """T: longitudes and latitudes (lon_rho, lat_rho; f from the latitude); F: Cartesian x_rho, y_rho, f"""
    curvgrid: bool = Field(default=True)
    """T: orthogonal curvilinear grid (grid angle; with uv_adv the curvilinear metric terms)"""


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


class ParamSettingsV0_17_0(ParamSettingsV0_4_0):
    """``&PARAM_SETTINGS`` for ucla-roms >= 0.17.0: adds the former cpp keys
    SALINITY and MPI_MASKING, with the Fortran initializers as defaults
    (``src/param.F90``).
    """

    salinity: bool = Field(default=True)
    """Carry salinity; .false. for temperature-only cases (was the cpp key SALINITY)"""
    mpi_masking: bool = Field(default=False)
    """Choose NP_XI x NP_ETA at start-up from the land mask, without all-land tiles (was the cpp key MPI_MASKING); needs parallel_io = .true. and a joined grid file"""


class PioSettings(_NmlGroup):
    """Parallel-IO (PIO) library run-time settings (ucla-roms `&PIO_SETTINGS`)."""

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


class PioSettingsV0_17_0(PioSettingsV0_16_0):
    """``&PIO_SETTINGS`` for ucla-roms >= 0.17.0: adds ``parallel_io``, the former
    cpp key PARALLEL_IO. Its default is the Fortran initializer (``.true.``,
    ``src/pio_roms.F90``), which differs from the template namelist (``.false.``):
    a build made without ``make PIO=yes`` stops on ``.true.``.
    """

    parallel_io: bool = Field(default=True)
    """Files: .true. (the default) reads and writes joined files with the ParallelIO library and needs a build made with make PIO=yes (was the cpp key PARALLEL_IO); .false. uses files with one piece per rank, in a build without PIO. ROMS stops when it does not match the build."""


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
    """1 FS_SOLVE line per step, FS_COST cost table at the end; 2 + FS_VOL volume budget and FS_SRC source volumes (FS_SRC also with fs_mode = 'split')"""


class InitialConditions(_NmlGroup):
    inifile: str
    """Initial conditions (IC) file path"""


class InitialConditionsV0_17_0(InitialConditions):
    """``&INITIAL_CONDITIONS`` for ucla-roms >= 0.17.0: adds ``ana_initial``, the
    former cpp key ANA_INITIAL (Fortran initializer ``.false.``,
    ``src/roms_read_write.F90``).
    """

    ana_initial: bool = Field(default=False)
    """T: start from the case's ana_init.h; a file named by inifile is read over it"""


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


class SurfFrcSettingsV0_17_0(SurfFrcSettings):
    """``&SURF_FRC_SETTINGS`` for ucla-roms >= 0.17.0: adds ``surf_frc_type`` and
    the surface-restoring switches (former cpp keys BULK_FRC/ANA_*FLUX,
    SFLX_CORR, QCORRECTION, CFLX_CORR). Defaults are the Fortran initializers
    (``src/surf_flux.F90``). ROMS stops on any other ``surf_frc_type``.
    """

    surf_frc_type: SurfFrcType = Field(default="bulk")
    """Surface fluxes: 'bulk' (bulk formulae, the default), 'flux' (read from the forcing files) or 'none' (all zero)"""
    sflx_corr: bool = Field(default=False)
    """Restore salinity toward sss if T (needs salinity = .true.)"""
    qcorrection: bool = Field(default=False)
    """Restore temperature toward sst if T"""
    cflx_corr: bool = Field(default=False)
    """Restore DIC and ALK toward sDIC and sALK if T (needs MARBL)"""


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


class TsOutputSettingsV0_17_0(TsOutputSettingsV0_14_0):
    """``&TS_OUTPUT_SETTINGS`` for ucla-roms >= 0.17.0: adds ``wrt_passive``
    (ucla-roms PR #488). Its default is the Fortran initializer (``.true.``,
    ``src/tracers.F90``), what earlier releases always did.
    """

    wrt_passive: bool = Field(default=True)
    """Include the passive and CDR_LITE tracers in history files"""


class FrcOutputSettings(_NmlGroup):
    wrt_frc: bool
    """Write model forcing to its own output file"""
    wrt_frc_avg: bool
    """Forcing output averaged (T) or instantaneous (F)"""
    output_period_frc: float
    """Frequency/averaging period of forcing output"""
    nrpf_frc: int
    """Number of time records in forcing files"""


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
        entries = {key: _as_list(getattr(self, key)) for key in _EXTRACT_PER_CHILD_KEYS}
        problems = [
            f"{key} has {len(values)} entries; ucla-roms reads at most "
            f"{EXTRACT_CHILDREN_MAX} (max_extract_chd)"
            for key, values in entries.items()
            if len(values) > EXTRACT_CHILDREN_MAX
        ]
        n_children = len(entries["extract_file"])
        if self.do_extract and n_children > 1:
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
            if isinstance(self.extract_root_name, list) and len(roots) != n_children:
                problems.append(
                    f"extract_root_name has {len(roots)} entries for {n_children} "
                    "child domains (extract_file); give one per child"
                )
        if problems:
            raise ValueError("; ".join(problems))
        return self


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


class SpongeTuneSettingsV0_17_0(_SpongeTuneSettingsCommon):
    """``&SPONGE_TUNE_SETTINGS`` for ucla-roms >= 0.17.0: ``ub_tune`` is renamed
    ``apply_sponge_tune`` (ucla-roms PR #486), and ROMS stops with a read error on
    ``ub_tune``. The default is the Fortran initializer (``.false.``,
    ``src/sponge_tune.F90``). ROMS also stops on ``apply_sponge_tune = .true.``
    without ``calc_pflx`` in ``&CALC_PFLX_SETTINGS``.
    """

    apply_sponge_tune: bool = Field(default=False)
    """Tune boundary "sponge" to match parent bry conditions (needs calc_pflx)"""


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


class BgcSettingsV0_17_0(BgcSettings):
    """``&BGC_SETTINGS`` for ucla-roms >= 0.17.0: adds the forcing switches
    (former cpp keys PCO2AIR_FORCING, NOX_FORCING, NHY_FORCING). The defaults are
    the Fortran initializers (``.true.``, ``src/bgc_forces.F90``), where the
    template namelist also has ``.true.``. ROMS reads the group only with
    ``use_marbl``.
    """

    use_xco2air_forcing: bool = Field(default=True)
    """Read xco2_air and xco2_air_alt from the forcing files; if F, use xco2air_default"""
    use_nox_forcing: bool = Field(default=True)
    """Read nox (NOx deposition) from the forcing files; if F, none"""
    use_nhy_forcing: bool = Field(default=True)
    """Read nhy (NHy deposition) from the forcing files; if F, none"""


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
    ``make MARBL=yes``). Its default is the Fortran initializer (``.false.``,
    ``src/param.F90``), which differs from the template namelist (``.true.``):
    a namelist without the key runs without MARBL.
    """

    use_marbl: bool = Field(default=False)
    """Run MARBL (needs a build made with make MARBL=yes); nt_bgc must be its tracer count"""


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


class VerticalMixingSettingsV0_17_0(VerticalMixingSettings):
    """``&VERTICAL_MIXING_SETTINGS`` for ucla-roms >= 0.17.0: adds ``ana_vmix`` and
    the ``lmd_*`` switches (former cpp keys ANA_VMIX, LMD_MIXING, LMD_KPP,
    LMD_BKPP, LMD_NONLOCAL, LMD_RIMIX, LMD_CONVEC). Defaults are the Fortran
    initializers (``src/scalars.F90``); ROMS resolves their interdependencies at
    start-up (``ana_vmix`` needs ``lmd_mixing`` off, ``lmd_convec`` needs
    ``lmd_mixing`` and ``lmd_rimix``).
    """

    ana_vmix: bool = Field(default=False)
    """T: Akv and Akt from the case's ana_vmix.h (needs lmd_mixing = .false.)"""
    lmd_mixing: bool = Field(default=True)
    """T: vertical mixing of Large et al. (1994); F: Akv, Akt = akv_bak, akt_bak (or ana_vmix)"""
    lmd_kpp: bool = Field(default=True)
    """T: with lmd_mixing, the KPP surface boundary layer"""
    lmd_bkpp: bool = Field(default=True)
    """T: with lmd_mixing, the KPP bottom boundary layer"""
    lmd_nonlocal: bool = Field(default=True)
    """T: with lmd_kpp, the nonlocal flux of the surface boundary layer"""
    lmd_rimix: bool = Field(default=True)
    """T: with lmd_mixing, interior mixing by shear instability (gradient Richardson number)"""
    lmd_convec: bool = Field(default=False)
    """T: with lmd_rimix, convective adjustment where the Richardson number is negative"""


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


class VSpongeSettingsV0_17_0(VSpongeSettingsV0_13_0):
    """``&V_SPONGE_SETTINGS`` for ucla-roms >= 0.17.0: adds ``use_boundary_sponge``
    and ``sponge_profile`` (former cpp keys SPONGE and PACIFIC). Defaults are the
    Fortran initializers (``src/scalars.F90``).
    """

    use_boundary_sponge: bool = Field(default=True)
    """Extra viscosity and diffusivity along the open boundaries if T (the default)"""
    sponge_profile: SpongeProfile = Field(default="linear")
    """Profile of the sponge across its width: 'linear' or 'cosine'"""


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


class PeriodicSettings(_NmlGroup):
    """Periodic directions (ucla-roms `&PERIODIC_SETTINGS`, ucla-roms >= 0.17.0).

    Optional in ucla-roms: without the group no direction is periodic. The former
    cpp keys EW_PERIODIC and NS_PERIODIC; defaults are the Fortran initializers
    (``src/open_boundary_mod.F90``).
    """

    ew_periodic: bool = Field(default=False)
    """The domain is periodic in the west-east direction"""
    ns_periodic: bool = Field(default=False)
    """The domain is periodic in the south-north direction"""


ObcM2 = Literal["flather", "specified", "gradient"]
"""The `obc_m2` schemes for zeta, ubar and vbar (ucla-roms `&OPEN_BOUNDARY_SETTINGS`)."""
ObcM3 = Literal["orlanski", "gradient"]
"""The `obc_m3` schemes for u and v (ucla-roms `&OPEN_BOUNDARY_SETTINGS`)."""
ObcT = Literal["orlanski", "gradient"]
"""The `obc_t` schemes for the tracers (ucla-roms `&OPEN_BOUNDARY_SETTINGS`)."""
ObcRad = Literal["oblique", "normal", "npo"]
"""The `obc_rad` phase-speed choices of the orlanski scheme (ucla-roms `&OPEN_BOUNDARY_SETTINGS`)."""


class OpenBoundarySettings(_NmlGroup):
    """Open boundaries (ucla-roms `&OPEN_BOUNDARY_SETTINGS`, ucla-roms >= 0.17.0).

    Optional in ucla-roms: the former cpp keys OBC_*, M3_FRC_BRY, T_FRC_BRY and
    the ``OBC_*ORLANSKI``/``OBC_M2*``/``OBC_RAD_*`` choices. A side that is not
    open is closed (a wall), and sides in a periodic direction
    (:class:`PeriodicSettings`) are never open. Defaults are the Fortran
    initializers (``src/open_boundary_mod.F90``).
    """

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


EosType = Literal["nonlinear", "linear"]
"""The equations of state `eos` offers (ucla-roms `&NUMERICS_SETTINGS`)."""


class NumericsSettings(_NmlGroup):
    """Numerical schemes (ucla-roms `&NUMERICS_SETTINGS`, ucla-roms >= 0.17.0).

    Optional in ucla-roms: without the group every key keeps its default. The
    former cpp keys ADV_ISONEUTRAL, UPSTREAM_TS_LAND_CURV, PARABOLIC_SPLINES,
    NONLIN_EOS (with SPLIT_EOS), UV_ADV and UV_COR; defaults are the Fortran
    initializers (``src/numerics_settings_mod.F90``). With ``eos = 'linear'`` ROMS
    reads ``&LIN_RHO_EOS_SETTINGS``.
    """

    adv_isoneutral: bool = Field(default=False)
    """T: isoneutral biharmonic tracer hyperdiffusion, with 4th-order centred (not upstream) horizontal tracer advection in the corrector step"""
    upstream_ts_land_curv: bool = Field(default=False)
    """T: drop the curvature term of upstream tracer advection at faces whose stencil touches land (2nd-order centred there; ignored with adv_isoneutral)"""
    parabolic_splines: bool = Field(default=False)
    """T: vertical tracer advection with parabolic splines instead of thickness-aware C4 (predictor) and U3 (corrector)"""
    eos: EosType = Field(default="nonlinear")
    """equation of state: 'nonlinear' (Jackett and McDougall 1995, split form) or 'linear' (coefficients in LIN_RHO_EOS_SETTINGS)"""
    uv_adv: bool = Field(default=True)
    """T: advection of momentum (with curvgrid in GRID_SETTINGS, also the curvilinear metric terms)"""
    uv_cor: bool = Field(default=True)
    """T: Coriolis force in the momentum equations"""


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


class RomsNamelistBase(BaseModel):
    """Base model for a complete ROMS ``namelist.nml``, round-trippable via ``f90nml``.

    Group order matches ``write_roms_namelist`` / the reference namelist.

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
    :class:`RomsNamelistV0_17_0` for ucla-roms >= 0.17.0, which takes every former
    cpp key from the namelist) or select one automatically with
    :func:`namelist_schema_for_ref`.
    """

    reads_cppdefs_opt: ClassVar[bool] = True
    """Whether the release reads a compile-time ``cppdefs.opt`` and takes MARBL and
    ParallelIO from it, rather than from the namelist and ``make MARBL=... PIO=...``.

    A plain class attribute (not a field): never validated or written to a namelist.
    """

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

    simulation_name_settings: SimulationNameSettings
    time_stepping: TimeStepping
    reference_date_settings: ReferenceDateSettings = Field(
        default_factory=ReferenceDateSettings
    )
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
    lin_rho_eos_settings: LinRhoEosSettings
    rho0_settings: Rho0Settings
    gamma2_settings: Gamma2Settings
    tracer_diff2: TracerDiff2
    bottom_drag_settings: BottomDragSettings
    vertical_mixing_settings: VerticalMixingSettings
    lateral_visc_settings: LateralViscSettings
    ubind_settings: UbindSettings
    v_sponge_settings: VSpongeSettings
    sss_correction: SssCorrection
    sst_correction: SstCorrection
    dic_alk_correction: DicAlkCorrection
    diagnostics_settings: DiagnosticsSettings
    stdout_diag_settings: StdoutDiagSettings
    random_output_settings: RandomOutputSettings
    surf_flx_output_settings: SurfFlxOutputSettings
    pipe_frc_settings: PipeFrcSettings
    particles_settings: _ParticlesSettingsCommon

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
                violations.append(f"unknown namelist group {group!r}")
                continue
            group_model = cast("type[BaseModel]", annotation)
            violations.extend(
                f"unknown key {key!r} in namelist group {group!r}"
                for key in entries
                if key not in group_model.model_fields
            )
        return violations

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
        is written.

        Returns
        -------
        dict
            A nested dict suitable for constructing an ``f90nml.Namelist``.
        """
        d = self.model_dump()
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


class RomsNamelist(RomsNamelistBase):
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


class RomsNamelistV0_5_0(RomsNamelistBase):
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


class RomsNamelistV0_17_0(RomsNamelistV0_16_0):
    """The ROMS namelist schema for ucla-roms >= 0.17.0.

    The first release without ``cppdefs.opt`` (ucla-roms PRs #503-#521): every
    former CPP key is a namelist setting, and MARBL and ParallelIO are build
    options (``make MARBL=yes PIO=yes``), so :attr:`reads_cppdefs_opt` is
    ``False``. On top of the 0.16.0 schema this adds ``&NUMERICS_SETTINGS``,
    ``&OPEN_BOUNDARY_SETTINGS``, ``&PERIODIC_SETTINGS`` and ``&NHMG_SETTINGS``;
    retypes ``&GRID_SETTINGS``, ``&PARAM_SETTINGS``, ``&PIO_SETTINGS``,
    ``&INITIAL_CONDITIONS``, ``&SURF_FRC_SETTINGS``, ``&TS_OUTPUT_SETTINGS``,
    ``&BGC_SETTINGS``, ``&MARBL_BIOGEOCHEMISTRY_SETTINGS``,
    ``&BOTTOM_DRAG_SETTINGS``, ``&VERTICAL_MIXING_SETTINGS`` and
    ``&V_SPONGE_SETTINGS``; and writes ``apply_sponge_tune`` for ``ub_tune`` in
    ``&SPONGE_TUNE_SETTINGS`` (ROMS stops on ``ub_tune``). All new keys are always
    written, which is why earlier releases (which stop on unknown keys) keep the
    0.16.0 schema.
    """

    reads_cppdefs_opt: ClassVar[bool] = False

    grid_settings: GridSettingsV0_17_0
    param_settings: ParamSettingsV0_17_0
    pio_settings: PioSettingsV0_17_0 = Field(default_factory=PioSettingsV0_17_0)
    initial_conditions: InitialConditionsV0_17_0
    surf_frc_settings: SurfFrcSettingsV0_17_0
    ts_output_settings: TsOutputSettingsV0_17_0
    # Not a subclass of the inherited `SpongeTuneSettings` (a subclass cannot drop
    # `ub_tune`), so mypy sees an incompatible override; pydantic accepts it.
    sponge_tune_settings: SpongeTuneSettingsV0_17_0  # type: ignore[assignment]
    bgc_settings: BgcSettingsV0_17_0
    marbl_biogeochemistry_settings: MarblBiogeochemistrySettingsV0_17_0
    bottom_drag_settings: BottomDragSettingsV0_17_0
    vertical_mixing_settings: VerticalMixingSettingsV0_17_0
    v_sponge_settings: VSpongeSettingsV0_17_0
    periodic_settings: PeriodicSettings = Field(default_factory=PeriodicSettings)
    open_boundary_settings: OpenBoundarySettings = Field(
        default_factory=OpenBoundarySettings
    )
    numerics_settings: NumericsSettings = Field(default_factory=NumericsSettings)
    nhmg_settings: NhmgSettings = Field(default_factory=NhmgSettings)


# ---- Schema version selection ----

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
# Provisional: upstream has not tagged the release that removes cppdefs.opt.
# Rename here (and only here) if it ships under another version.
UCLA_ROMS_0_17_0: Final[tuple[int, int, int]] = (0, 17, 0)

# Half-open ucla-roms version ranges ``[lower, upper)`` mapped to the schema
# class that applies; `None` bounds are unbounded. Ranges must be contiguous
# and non-overlapping, ordered oldest-first; the last entry's upper bound
# must be `None` (it covers "latest known release and beyond").
#
# Recipe for the next breaking namelist release (e.g. 0.18.0):
#   1. Add the release constant:
#        UCLA_ROMS_0_18_0: Final[tuple[int, int, int]] = (0, 18, 0)
#   2. Cap the current last entry's upper bound at the new version:
#        (UCLA_ROMS_0_17_0, UCLA_ROMS_0_18_0, RomsNamelistV0_17_0),
#   3. Append a new open-ended entry for the new schema:
#        (UCLA_ROMS_0_18_0, None, RomsNamelistV0_18_0),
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
    (UCLA_ROMS_0_17_0, None, RomsNamelistV0_17_0),
)

# The newest ucla-roms release whose namelist C-Star has been checked against.
# A release tag above it still selects the last registry entry, but warns: that
# release may write or expect a namelist key C-Star does not model. Bump it
# with every new tier (recipe step 4 above) and also for a release that changes
# no namelist key (a patch release such as 0.12.1), once checked. Never below the last entry's
# lower bound.
NEWEST_KNOWN_UCLA_ROMS: Final[tuple[int, int, int]] = UCLA_ROMS_0_17_0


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
        string), a `UserWarning` is emitted and the last (most recent)
        registry entry's class is returned.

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
        warnings.warn(
            f"ucla-roms ref {checkout_target!r} is not a release tag; using the "
            f"latest known namelist schema ({last_cls.__name__}). If this ref "
            f"contains unreleased breaking namelist changes, C-Star may not "
            f"match them — use at your own risk. Pin a ucla-roms release tag "
            f"(e.g. 'v0.5.0') to get version-matched validation.",
            UserWarning,
            stacklevel=2,
        )
        return last_cls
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
    return next(
        (cls for _, _, cls in NAMELIST_SCHEMA_REGISTRY if cls.__name__ == name), None
    )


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
# (``v0.1.3-beta``), which `_parse_gpu_release` drops.
UCLA_ROMS_GPU_0_1_3: Final[tuple[int, int, int]] = (0, 1, 3)
# Provisional: upstream has not tagged the release that reads the ucla-roms 0.17.0
# namelist (roms-marbl-gpu main after v0.1.3-beta). Rename here (and only here) if
# it ships under another version.
UCLA_ROMS_GPU_0_2_0: Final[tuple[int, int, int]] = (0, 2, 0)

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
# - from v0.2.0 (main after v0.1.3-beta), the ucla-roms 0.17.0 vocabulary
#   (`RomsNamelistV0_17_0`), the namelist the CPU model reads: every former cpp
#   key, the restoring switches, ``use_marbl`` and ``parallel_io``. The GPU-only
#   groups ``&tile_settings`` and ``&passive_tracers`` and ``&param_settings n``
#   are optional and not modelled. It stops on ``ub_tune`` (now
#   ``apply_sponge_tune``), so it cannot read the 0.11.0 tier.
#
# Recipe for a roms-marbl-gpu release that moves to a newer vocabulary (e.g. a
# v0.3.0 reading the ucla-roms 0.18.0 namelist, `RomsNamelistV0_18_0`):
#   1. Add the release constant:
#        UCLA_ROMS_GPU_0_3_0: Final[tuple[int, int, int]] = (0, 3, 0)
#   2. Cap the current last entry's upper bound at the new version:
#        (UCLA_ROMS_GPU_0_2_0, UCLA_ROMS_GPU_0_3_0, RomsNamelistV0_17_0),
#   3. Append a new open-ended entry for the new schema:
#        (UCLA_ROMS_GPU_0_3_0, None, RomsNamelistV0_18_0),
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
    (UCLA_ROMS_GPU_0_2_0, None, RomsNamelistV0_17_0),
)

# The newest roms-marbl-gpu release whose namelist vocabulary C-Star has checked
# (``NAMELIST_COMPAT`` at that release). A release above it still selects the
# last registry entry, but warns: it may read a vocabulary C-Star does not write.
NEWEST_KNOWN_UCLA_ROMS_GPU: Final[tuple[int, int, int]] = UCLA_ROMS_GPU_0_2_0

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
    tags its releases ``v0.1.3-beta``.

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
            f"(e.g. 'v0.1.3-beta') to get version-matched validation.",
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
