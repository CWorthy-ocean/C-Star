"""A small synthetic ROMS-like data set and the helpers the flux correction tests share.

The data is generated here, with a fixed seed, into a temporary directory that is removed when the test process exits:
a grid file, a 3-D physics file of 73 hourly records, three physics files at 0, 6 and 12 h, and a river file.  The grid
has land along its west side, so that the saved flow crosses the east, south and north edges only, and four rivers.
Nothing needs the network or a ROMS run, and nothing is skipped when it is missing.
"""

from __future__ import annotations

import atexit
import shutil
import tempfile
from pathlib import Path
from typing import Any

import netCDF4 as nc
import numpy as np

DAY = 86400.0
START = 4383.0 * DAY  # first record of the physics (s)
NY, NX, NZ = 24, 30, 5  # rho points in eta and xi, and vertical levels
NRIVER = 4
NREC = 73  # hourly records of the 3-D physics file
LAND_COLUMNS = 4  # the west side: xi 0..3 are land
N_RIVER_U_FACES, N_RIVER_V_FACES = 7, 2  # faces the four rivers use (see _river_cells)
HC, THETA_S, THETA_B = 250.0, 5.0, 2.0
DIMS = {
    "zeta": ("t", "eta_rho", "xi_rho"),
    "ubar": ("t", "eta_rho", "xi_u"),
    "vbar": ("t", "eta_v", "xi_rho"),
    "u": ("t", "s_rho", "eta_rho", "xi_u"),
    "v": ("t", "s_rho", "eta_v", "xi_rho"),
}

_DIR = Path(tempfile.mkdtemp(prefix="flux_correction_synthetic_"))
atexit.register(shutil.rmtree, _DIR, ignore_errors=True)
GRID = _DIR / "grid.nc"
PHYS = _DIR / "phys_3d.nc"
RIVER = _DIR / "river.nc"
# three files that hold the records at 0, 6 and 12 h; the first two also hold records every 90 s around the 6 h mark
THREE_FILES = [_DIR / f"phys.{h:02d}h.nc" for h in (0, 6, 12)]
FILE_TIMES_S = [
    [0.0, 21240.0, 21330.0, 21420.0, 21510.0],
    [21600.0, 21690.0, 21780.0, 21870.0, 21960.0],
    [43200.0],
]


def grid_arrays() -> dict[str, np.ndarray]:
    """h, pm, pn and mask_rho of the synthetic grid: land on the west side and a two-cell island."""
    jj, ii = np.mgrid[0:NY, 0:NX].astype(float)
    h = 15.0 + 35.0 * ii / (NX - 1) + 3.0 * np.sin(jj / 3.0)
    pm = 1.0 / (1000.0 * (1.0 + 0.1 * np.cos(ii / 4.0)))
    pn = 1.0 / (1200.0 * (1.0 + 0.1 * np.sin(jj / 5.0)))
    mask = np.ones((NY, NX))
    mask[:, :LAND_COLUMNS] = 0.0
    mask[10:12, 15] = 0.0
    return {"h": h, "pm": pm, "pn": pn, "mask_rho": mask}


def csf(sc: float, ts: float, tb: float) -> float:
    """The ROMS stretching function, written out again here so the replay shares no code with the tool."""
    csrf = (1.0 - np.cosh(ts * sc)) / (np.cosh(ts) - 1.0)
    return float((np.exp(tb * csrf) - 1.0) / (1.0 - np.exp(-tb)))


def cs_w() -> np.ndarray:
    """Cs_w of the synthetic vertical coordinate (NZ + 1 values)."""
    return np.array(
        [-1.0] + [csf((k - NZ) / NZ, THETA_S, THETA_B) for k in range(1, NZ)] + [0.0]
    )


def physics_arrays(nrec: int = NREC) -> dict[str, np.ndarray]:
    """Hourly records of zeta, ubar, vbar, u and v, and their times in days.

    The flow is smooth and has a divergence that the surface height does not follow, so the correction has work to do.
    Land holds NaN, as the model's fill values do.
    """
    g = grid_arrays()
    m = g["mask_rho"] > 0
    wet_u, wet_v = m[:, 1:] & m[:, :-1], m[1:, :] & m[:-1, :]
    t = np.arange(nrec, dtype=float)
    jj, ii = np.mgrid[0:NY, 0:NX].astype(float)
    ju, iu = np.mgrid[0:NY, 0 : NX - 1].astype(float)
    jv, iv = np.mgrid[0 : NY - 1, 0:NX].astype(float)
    profile = 1.3 - 0.6 * np.arange(NZ) / (NZ - 1)
    out: dict[str, list[np.ndarray]] = {n: [] for n in DIMS}
    for h in t:
        ph = 2.0 * np.pi * h / 12.4
        zeta = 0.05 * np.sin(ph + 0.21 * ii + 0.17 * jj) + 0.02 * np.cos(
            0.05 * h + 0.3 * ii
        )
        ubar = 0.02 * np.cos(ph + 0.25 * iu - 0.11 * ju) + 0.01 * np.sin(
            0.3 * ju + 0.1 * h
        )
        vbar = 0.02 * np.sin(ph + 0.19 * jv + 0.23 * iv) - 0.01 * np.cos(
            0.2 * iv + 0.05 * h
        )
        u = (
            profile[:, None, None]
            * ubar[None]
            * (1.0 + 0.05 * np.sin(h + 0.1 * ju))[None]
        )
        v = (
            profile[:, None, None]
            * vbar[None]
            * (1.0 + 0.05 * np.cos(h + 0.1 * iv))[None]
        )
        out["zeta"].append(np.where(m, zeta, np.nan))
        out["ubar"].append(np.where(wet_u, ubar, np.nan))
        out["vbar"].append(np.where(wet_v, vbar, np.nan))
        out["u"].append(np.where(wet_u[None], u, np.nan))
        out["v"].append(np.where(wet_v[None], v, np.nan))
    arrays = {n: np.array(a) for n, a in out.items()}
    arrays["t_days"] = 4383.0 + t / 24.0
    return arrays


def _river_cells() -> tuple[np.ndarray, np.ndarray]:
    """river_index and river_fraction on the rho grid.

    River 1 is two cells on the west coast (one east face each), river 2 one cell there, rivers 3 and 4 the two cells of
    the island, each with an east face, a west face and a south or north face: 7 u faces and 2 v faces in all.
    """
    index = np.zeros((NY, NX), np.float32)
    frac = np.zeros((NY, NX), np.float32)
    for (j, i), r, f in (
        ((6, 3), 1, 0.5),
        ((7, 3), 1, 0.5),
        ((14, 3), 2, 1.0),
        ((10, 15), 3, 1.0),
        ((11, 15), 4, 1.0),
    ):
        index[j, i], frac[j, i] = r, f
    return index, frac


def write_grid(path: Path) -> None:
    """The grid file, with hc, theta_s and theta_b as global attributes."""
    g = grid_arrays()
    with nc.Dataset(path, "w") as o:
        o.createDimension("eta_rho", NY)
        o.createDimension("xi_rho", NX)
        for n, a in g.items():
            o.createVariable(n, "f8", ("eta_rho", "xi_rho"))[:] = a
        o.hc, o.theta_s, o.theta_b = HC, THETA_S, THETA_B


def write_river(
    path: Path,
    times_days: Any,
    volumes: np.ndarray,
    cycle_days: float | None = None,
    units: str | None = "days",
) -> Path:
    """A river file with the synthetic river_index and river_fraction and the given river_time and river_volume."""
    idx, frac = _river_cells()
    with nc.Dataset(path, "w") as o:
        o.createDimension("river_time", len(times_days))
        o.createDimension("nriver", volumes.shape[1])
        o.createDimension("eta_rho", NY)
        o.createDimension("xi_rho", NX)
        t = o.createVariable("river_time", "f8", ("river_time",))
        if units is not None:
            t.units = units
        if cycle_days is not None:
            t.cycle_length = cycle_days
        t[:] = times_days
        o.createVariable("river_volume", "f8", ("river_time", "nriver"))[:] = volumes
        o.createVariable("river_index", "f4", ("eta_rho", "xi_rho"))[:] = idx
        o.createVariable("river_fraction", "f4", ("eta_rho", "xi_rho"))[:] = frac
    return Path(path)


def write_phys(
    path: Path,
    a: dict[str, np.ndarray],
    recs: Any,
    tdim: str = "time",
    units: str = "days",
    shift_days: float = 0.0,
    drop: tuple[str, ...] = (),
    swflx: np.ndarray | None = None,
    swunits: str = "meter second-1",
    swname: str = "swflx",
    time_attr: bool = True,
    units_text: str | None = None,
    seconds_round: bool = False,
    t_offset_s: Any = None,
) -> Path:
    """A physics file of records `recs` of the arrays a.

    The time dimension is named tdim and the time is in `units`, shifted by shift_days.  Variables in `drop` are left out
    and swflx (an array over the records) is added when given.
    """
    recs = list(recs)
    scale = {"days": 1.0, "hours": 24.0, "seconds": DAY}[units]
    t = (a["t_days"][recs] + shift_days) * scale
    if seconds_round:
        t = np.round(t)
    if t_offset_s is not None:
        t = t + np.asarray(t_offset_s) / DAY * scale
    with nc.Dataset(path, "w") as o:
        o.createDimension(tdim, None)
        sizes = {
            "eta_rho": NY,
            "xi_rho": NX,
            "xi_u": NX - 1,
            "eta_v": NY - 1,
            "s_rho": a["u"].shape[1],
        }
        for n, s in sizes.items():
            o.createDimension(n, s)
        tv = o.createVariable("ocean_time", "f8", (tdim,))
        if time_attr:
            tv.units = units_text or units
        tv[:] = t
        for n, dims in DIMS.items():
            if n not in drop:
                o.createVariable(n, "f8", (tdim, *dims[1:]))[:] = a[n][recs]
        if swflx is not None:
            v = o.createVariable(swname, "f8", (tdim, "eta_rho", "xi_rho"))
            v.units = swunits
            v[:] = swflx
    return Path(path)


def _write_three_files(a: dict[str, np.ndarray]) -> None:
    """The three files: records at the times of FILE_TIMES_S, with the vertical coordinate as global attributes."""
    rng = np.random.default_rng(7)
    for path, times in zip(THREE_FILES, FILE_TIMES_S, strict=True):
        base = physics_arrays(NREC)
        # each record is the hourly field of the nearest hour plus a small change, so records 90 s apart differ
        recs = [round(t / 3600.0) for t in times]
        sub = {n: base[n][recs] * (1.0 + 0.01 * rng.standard_normal()) for n in DIMS}
        sub["t_days"] = 4383.0 + np.asarray(times) / DAY
        write_phys(path, sub, range(len(times)))
        with nc.Dataset(path, "a") as o:
            o.hc, o.theta_s, o.theta_b = HC, THETA_S, THETA_B
            o.Cs_w = cs_w()


def make_files() -> None:
    """Write the grid, 3-D physics, three-file physics and river files into the temporary directory."""
    write_grid(GRID)
    a = physics_arrays(NREC)
    write_phys(PHYS, a, range(NREC))
    write_river(
        RIVER,
        15.0 + 30.0 * np.arange(12),
        np.random.default_rng(5).uniform(50.0, 500.0, (12, NRIVER)),
        cycle_days=365.25,
    )
    _write_three_files(a)


make_files()


def load_fields(nrec: int) -> dict[str, np.ndarray]:
    """The first nrec records of the 3-D physics as arrays, plus their times in days."""
    return physics_arrays(nrec)


def copy_without(src: Path, dst: Path, drop: set[str]) -> Path:
    """A copy of the netCDF file src without the variables in `drop`."""
    with nc.Dataset(src) as a, nc.Dataset(dst, "w") as b:
        b.setncatts({n: a.getncattr(n) for n in a.ncattrs()})
        for n, d in a.dimensions.items():
            b.createDimension(n, None if d.isunlimited() else len(d))
        for n, v in a.variables.items():
            if n in drop:
                continue
            o = b.createVariable(n, v.dtype, v.dimensions)
            o.setncatts({k: v.getncattr(k) for k in v.ncattrs() if k != "_FillValue"})
            o[:] = v[:]
    return Path(dst)


def synth_sw(t_s: float, scale: float = 1e-7) -> np.ndarray:
    """A smooth P - E field (m/s) of the grid at time t_s seconds; a different field at every time."""
    yy, xx = np.mgrid[0:NY, 0:NX]
    return (
        scale
        * np.cos(2 * np.pi * t_s / 25000.0 + 2 * np.pi * xx / 12.0)
        * np.cos(2 * np.pi * yy / 17.0 + 0.3 + t_s / 90000.0)
    )


def write_swflx(
    path: Path,
    times_s: Any,
    scale: float = 1e-7,
    name: str = "swflx",
    tvar: str = "ocean_time",
    tdim: str = "time",
    tunits: str | None = "seconds",
    units: str | None = "meter second-1",
    factor: float = 1.0,
) -> Path:
    """A file holding only the swflx variable, on its own time axis.

    The records are at times_s (seconds) in the time variable tvar (units tunits, or none), and swflx is
    factor * synth_sw(t) with the units attribute `units` (or none).
    """
    scale_t = {"seconds": 1.0, "hours": 3600.0, "days": DAY}.get(tunits or "", 1.0)
    with nc.Dataset(path, "w") as o:
        o.createDimension(tdim, None)
        o.createDimension("eta_rho", NY)
        o.createDimension("xi_rho", NX)
        tv = o.createVariable(tvar, "f8", (tdim,))
        if tunits is not None:
            tv.units = tunits
        tv[:] = np.asarray(times_s) / scale_t
        v = o.createVariable(name, "f8", (tdim, "eta_rho", "xi_rho"))
        if units is not None:
            v.units = units
        for k, t in enumerate(times_s):
            v[k] = factor * synth_sw(t, scale)
    return Path(path)


def validate_cor_file(
    path: Path,
    dt: float,
    nsteps: int,
    start: float,
    extra_attrs: tuple[str, ...] = (),
) -> int:
    """Check what offline_frc.F90 needs of a correction file; raise AssertionError if it is not met.

    That is the names, dimensions, units and dt, whole-step intervals on the step grid and a zero closing record.
    Returns the record count.
    """
    with nc.Dataset(path) as o:
        assert o.data_model == "NETCDF3_64BIT_DATA", o.data_model
        assert o.dimensions["cor_time"].isunlimited()
        t = o["cor_time"]
        assert (
            t.dtype == np.float64
            and t.dimensions == ("cor_time",)
            and t.units == "second"
        )
        for k in range(3):
            for name, dims in (
                (f"du_cor{k}", ("cor_time", "eta_rho", "xi_u")),
                (f"dv_cor{k}", ("cor_time", "eta_v", "xi_rho")),
            ):
                v = o[name]
                assert (
                    v.dimensions == dims
                    and v.dtype == np.float64
                    and v.units == "meter3 second-1"
                ), name
        assert abs(float(o.dt) - dt) <= 1e-6
        for a in extra_attrs:
            assert a in o.ncattrs(), a
        ct = np.asarray(t[:])
        steps = (ct - start) / dt
        assert np.abs(steps - np.round(steps)).max() <= 1e-9, (
            "cor_time not on the step grid"
        )
        assert np.all(ct == start + np.round(steps) * dt), (
            "cor_time not exact multiples of dt"
        )
        assert np.all(np.diff(np.round(steps)) >= 1), (
            "an interval is not a whole number of steps"
        )
        assert np.round(steps[0]) == 0 and np.round(steps[-1]) == nsteps
        for k in range(3):
            for n in (f"du_cor{k}", f"dv_cor{k}"):
                assert np.all(np.asarray(o[n][-1]) == 0.0), (
                    f"{n} closing record is not zero"
                )
        return len(ct)


def read_cor(path: Path) -> dict[str, np.ndarray]:
    """Every array of a correction file."""
    with nc.Dataset(path) as o:
        return {
            n: np.array(o[n][:])
            for n in ["cor_time"]
            + [f"{p}_cor{k}" for p in ("du", "dv") for k in range(3)]
        }


def same_arrays(
    a: dict[str, np.ndarray], b: dict[str, np.ndarray], rel: float = 1e-12
) -> None:
    """Assert the correction files agree to rel times the scale of their coefficients."""
    for n in a:
        if n == "cor_time":
            assert np.array_equal(a[n], b[n]), "cor_time differs"
            continue
        scale = max(np.abs(a[n]).max(), np.abs(b[n]).max(), 1e-300)
        assert a[n].shape == b[n].shape, n
        assert np.abs(a[n] - b[n]).max() <= rel * scale, (
            n,
            np.abs(a[n] - b[n]).max(),
            scale,
        )


def cli(
    out: Path,
    phys: Any,
    *extra: Any,
    dt: float | None = 900,
    river: Path | None = RIVER,
    grid: Path = GRID,
    flux_from: str | None = "u",
) -> list[str]:
    """The argv of the tool (default: the synthetic grid and river, flux from u); phys is one path or a list."""
    a = ["--grid", str(grid), "--out", str(out)]
    if dt is not None:
        a += ["--dt", str(dt)]
    if flux_from is not None:
        a += ["--flux-from", flux_from]
    for p in phys if isinstance(phys, (list, tuple)) else [phys]:
        a += ["--phys", str(p)]
    if river is not None:
        a += ["--river", str(river)]
    return a + [str(x) for x in extra]
