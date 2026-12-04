"""Tests for the wizard map's grid geometry (cstar/wizard/ui/static/domain_map.js).

The JavaScript is run under Node and compared against roms-tools' own coordinate
functions, so the outline drawn on the map is the footprint roms-tools builds.
"""

import json
import shutil
import subprocess
from collections.abc import Callable
from pathlib import Path
from types import SimpleNamespace
from typing import Any

import numpy as np
import pytest
from roms_tools.constants import R_EARTH
from roms_tools.setup.grid import Grid, _rotate, _translate

import cstar.wizard.ui as wizard_ui

pytestmark = pytest.mark.skipif(
    shutil.which("node") is None,
    reason="node is required to test the wizard map's JavaScript geometry",
)

_SOURCE = Path(wizard_ui.__file__).parent / "static" / "domain_map.js"

# Reads {"calls": [[name, args], ...]} on stdin and prints one result per call.
_HARNESS = """
import { readFileSync } from "node:fs";
const mod = await import(process.argv[2]);
const { calls } = JSON.parse(readFileSync(0, "utf8"));
console.log(JSON.stringify(calls.map(([name, args]) => mod[name](...args))));
"""

Geometry = dict[str, float]
JsRunner = Callable[[list[tuple[str, list[Any]]]], list[Any]]

_DEFAULT = {
    "nx": 6,
    "ny": 2,
    "size_x": 500.0,
    "size_y": 1000.0,
    "center_lon": 0.0,
    "center_lat": 55.0,
    "rot": 10.0,
}


def _case(**overrides: float) -> Geometry:
    return {**_DEFAULT, **overrides}


CASES: dict[str, Geometry] = {
    "wizard-default": _case(),
    "wide": _case(size_x=900.0, size_y=300.0, nx=18, ny=6),
    "tall": _case(size_x=300.0, size_y=900.0, nx=6, ny=18),
    "square": _case(size_x=600.0, size_y=600.0, nx=12, ny=12),
    "odd-cell-counts": _case(size_x=700.0, size_y=500.0, nx=7, ny=5),
    "single-row": _case(size_x=800.0, size_y=100.0, nx=4, ny=1, rot=0.0),
    "single-column": _case(size_x=100.0, size_y=800.0, nx=1, ny=4, rot=0.0),
    "rot-0": _case(rot=0.0),
    "rot-37": _case(rot=37.0),
    "rot-neg-60": _case(rot=-60.0),
    "equator": _case(center_lat=0.0),
    "south": _case(center_lat=-72.0),
    "dateline-east": _case(center_lon=179.5, size_x=1000.0, size_y=600.0, nx=20, ny=12),
    "dateline-west": _case(
        center_lon=-179.5, size_x=600.0, size_y=1000.0, nx=12, ny=20
    ),
    "small": _case(size_x=50.0, size_y=50.0, nx=25, ny=25),
    "large": _case(size_x=5000.0, size_y=5000.0, nx=200, ny=150),
    "large-tall": _case(size_x=3000.0, size_y=5000.0, nx=60, ny=100, rot=-20.0),
}


@pytest.fixture(scope="module")
def run_js(tmp_path_factory: pytest.TempPathFactory) -> JsRunner:
    """Run a batch of calls into domain_map.js with a single Node process."""
    node = shutil.which("node")
    assert node is not None
    workdir = tmp_path_factory.mktemp("domain_map_js")
    # Node reads ``.js`` as CommonJS without a package.json saying otherwise, so
    # import a ``.mjs`` copy instead of adding a package.json to the repo.
    module = workdir / "domain_map.mjs"
    module.write_bytes(_SOURCE.read_bytes())
    harness = workdir / "harness.mjs"
    harness.write_text(_HARNESS)

    def run(calls: list[tuple[str, list[Any]]]) -> list[Any]:
        proc = subprocess.run(
            [node, str(harness), module.as_uri()],
            input=json.dumps({"calls": calls}),
            capture_output=True,
            text=True,
            check=False,
        )
        assert proc.returncode == 0, proc.stderr
        return json.loads(proc.stdout)

    return run


def _roms_corners(g: Geometry) -> tuple[np.ndarray, np.ndarray]:
    """Latitude and longitude (degrees, lon mod 360) of roms-tools' psi points.

    Uses roms-tools' own construction up to, but not including, topography. The
    arrays are indexed ``[eta, xi]``; the domain edge is ``1..ny+1`` by ``1..nx+1``.
    """
    stand_in = SimpleNamespace(
        size_x=g["size_x"], size_y=g["size_y"], nx=int(g["nx"]), ny=int(g["ny"])
    )
    coords = Grid._make_initial_lon_lat_ds(stand_in)
    coords = _rotate(coords, g["rot"])
    coords = _translate(coords, g["center_lat"], g["center_lon"])
    lat = np.degrees(coords["latq"])
    lon = np.degrees(coords["lonq"]) % 360
    nx, ny = int(g["nx"]), int(g["ny"])
    return lat[1 : ny + 2, 1 : nx + 2], lon[1 : ny + 2, 1 : nx + 2]


def _roms_ring(g: Geometry) -> np.ndarray:
    """The edge of the psi array in the order ``footprint`` returns it."""
    lat, lon = _roms_corners(g)
    pts = np.stack([lat, lon], axis=-1)
    ring = np.concatenate(
        [pts[0, :], pts[1:, -1], pts[-1, -2::-1], pts[-2:0:-1, 0], pts[:1, 0]]
    )
    return ring


def _angle_diff(a: np.ndarray, b: np.ndarray) -> np.ndarray:
    """Absolute difference of angles in degrees, modulo 360."""
    return np.abs((a - b + 180) % 360 - 180)


@pytest.fixture(scope="module")
def footprints(run_js: JsRunner) -> dict[str, np.ndarray]:
    """Every case's footprint, computed in one Node call."""
    names = list(CASES)
    out = run_js([("footprint", [CASES[n]]) for n in names])
    return {n: np.array(r) for n, r in zip(names, out, strict=True)}


def test_earth_radius_matches_roms_tools() -> None:
    """The one constant JS must hard-code is the radius roms-tools uses."""
    text = _SOURCE.read_text()
    assert f"export const R_EARTH = {R_EARTH!r};" in text


@pytest.mark.parametrize("name", list(CASES))
def test_footprint_matches_roms_tools(
    name: str, footprints: dict[str, np.ndarray]
) -> None:
    """Every point of the outline agrees with roms-tools to 1e-6 degrees."""
    js, ref = footprints[name], _roms_ring(CASES[name])
    assert js.shape == ref.shape
    assert js.shape[0] == 2 * (CASES[name]["nx"] + CASES[name]["ny"]) + 1
    assert np.max(np.abs(js[:, 0] - ref[:, 0])) < 1e-6
    assert np.max(_angle_diff(js[:, 1], ref[:, 1])) < 1e-6


@pytest.mark.parametrize("name", list(CASES))
def test_footprint_is_one_closed_continuous_ring(
    name: str, footprints: dict[str, np.ndarray]
) -> None:
    """A dateline-crossing outline must not jump by 360 degrees."""
    ring = footprints[name]
    assert np.array_equal(ring[0], ring[-1])
    assert np.max(np.abs(np.diff(ring[:, 1]))) < 180
    assert np.max(np.abs(ring[:, 1] - CASES[name]["center_lon"])) < 180


def test_dateline_case_really_crosses_the_dateline(
    footprints: dict[str, np.ndarray],
) -> None:
    """Guard the dateline cases: the unwrapped longitudes go past +-180."""
    assert footprints["dateline-east"][:, 1].max() > 180
    assert footprints["dateline-west"][:, 1].min() < -180


def test_to_local_inverts_roms_tools_grid_indices(run_js: JsRunner) -> None:
    """Each psi point maps to its index position in km; xi is x and eta is y.

    This pins the axis orientation (including the size_y > size_x swap) to the
    arrays roms-tools builds, not to our own footprint.
    """
    names = list(CASES)
    calls: list[tuple[str, list[Any]]] = []
    expected = []
    for n in names:
        g = CASES[n]
        lat, lon = _roms_corners(g)
        ny1, nx1 = lat.shape
        calls.extend(
            ("toLocal", [float(la), float(lo), g])
            for la, lo in zip(lat.ravel(), lon.ravel(), strict=True)
        )
        xi, eta = np.meshgrid(np.arange(nx1), np.arange(ny1))
        x = -g["size_x"] / 2 + xi * g["size_x"] / g["nx"]
        y = -g["size_y"] / 2 + eta * g["size_y"] / g["ny"]
        expected.append(np.stack([x.ravel(), y.ravel()], axis=-1))
    got = np.array(run_js(calls))
    want = np.concatenate(expected)
    assert np.max(np.abs(got - want)) < 1e-6


def test_footprint_corners_map_to_half_sizes(
    run_js: JsRunner, footprints: dict[str, np.ndarray]
) -> None:
    """The four corners of the outline sit at (+-size_x/2, +-size_y/2)."""
    for n, g in CASES.items():
        ring = footprints[n]
        nx, ny = int(g["nx"]), int(g["ny"])
        corners = [ring[0], ring[nx], ring[nx + ny], ring[2 * nx + ny]]
        got = np.array(run_js([("toLocal", [*c.tolist(), g]) for c in corners]))
        hx, hy = g["size_x"] / 2, g["size_y"] / 2
        want = np.array([[-hx, -hy], [hx, -hy], [hx, hy], [-hx, hy]])
        assert np.max(np.abs(got - want)) < 1e-6 * g["size_x"], n


def test_from_local_round_trips(run_js: JsRunner) -> None:
    """toLocal(fromLocal(p)) == p, including outside the domain."""
    points = [(0.0, 0.0), (120.0, -80.0), (-250.0, 500.0), (300.0, 300.0)]
    for n in ("wizard-default", "tall", "dateline-east", "south", "large"):
        g = CASES[n]
        scale = g["size_x"] / 500
        geo = run_js([("fromLocal", [x * scale, y * scale, g]) for x, y in points])
        back = run_js([("toLocal", [*p, g]) for p in geo])
        want = [(x * scale, y * scale) for x, y in points]
        assert np.max(np.abs(np.array(back) - np.array(want))) < 1e-6, n
    # The origin is the grid centre.
    (centre,) = run_js([("fromLocal", [0, 0, CASES["wizard-default"]])])
    assert centre == pytest.approx([55.0, 0.0], abs=1e-9)


_START = CASES["wizard-default"]
_MAX_KM = 25000.0


def _resize(
    run_js: JsRunner, handle: str, x: float, y: float, start: Geometry = _START
) -> dict[str, Any]:
    (result,) = run_js([("resize", [start, handle, x, y, start, _MAX_KM])])
    return result


@pytest.mark.parametrize(
    "start",
    [
        _case(center_lat=lat, rot=rot)
        for lat in (0.0, 55.0, -72.0)
        for rot in (0.0, 37.0)
    ],
    ids=lambda g: f"lat{g['center_lat']:g}-rot{g['rot']:g}",
)
@pytest.mark.parametrize(
    ("handle", "x", "y"),
    [
        ("e", 400.0, 0.0),
        ("w", -90.0, 0.0),
        ("n", 0.0, 300.0),
        ("s", 0.0, -700.0),
        ("ne", 380.0, 640.0),
        ("sw", -10.0, -300.0),
        ("nw", -420.0, 300.0),
        ("se", 40.0, -910.0),
    ],
)
def test_resize_keeps_resolution_and_opposite_edge(
    run_js: JsRunner, handle: str, x: float, y: float, start: Geometry
) -> None:
    """Whole cells at the original spacing; the far edge does not move."""
    new = _resize(run_js, handle, x, y, start)
    dx, dy = start["size_x"] / start["nx"], start["size_y"] / start["ny"]
    assert isinstance(new["nx"], int) and isinstance(new["ny"], int)
    assert new["nx"] >= 2 and new["ny"] >= 2
    assert new["size_x"] / new["nx"] == pytest.approx(dx, rel=1e-12)
    assert new["size_y"] / new["ny"] == pytest.approx(dy, rel=1e-12)
    assert new["clamped"] is False

    # Only the dimensions of the handle change.
    if "e" not in handle and "w" not in handle:
        assert (new["nx"], new["size_x"]) == (start["nx"], start["size_x"])
    if "n" not in handle and "s" not in handle:
        assert (new["ny"], new["size_y"]) == (start["ny"], start["size_y"])

    # The fixed edge(s), found in the old frame, must sit at the opposite side of
    # the new grid. `rot` is re-solved at the new centre, so what remains is the
    # small differences between the Mercator frames of the old and new sizes
    # (roms-tools squares cells only to ~0.02%), under 0.06% of the size.
    sx, sy = start["size_x"] / 2, start["size_y"] / 2
    fixed_x = -sx if "e" in handle else sx if "w" in handle else 0.0
    fixed_y = -sy if "n" in handle else sy if "s" in handle else 0.0
    (anchor,) = run_js([("fromLocal", [fixed_x, fixed_y, start])])
    (after,) = run_js([("toLocal", [*anchor, new])])
    expect_x = -new["size_x"] / 2 if "e" in handle else new["size_x"] / 2
    expect_y = -new["size_y"] / 2 if "n" in handle else new["size_y"] / 2
    if "e" not in handle and "w" not in handle:
        expect_x = 0.0
    if "n" not in handle and "s" not in handle:
        expect_y = 0.0
    tol = 0.001 * max(new["size_x"], new["size_y"])
    assert after == pytest.approx([expect_x, expect_y], abs=tol)


def test_resize_to_the_unchanged_edge_is_the_identity(run_js: JsRunner) -> None:
    """Dragging a handle to where it already is reproduces the grid."""
    new = _resize(run_js, "ne", 250.0, 500.0)
    for key in ("nx", "ny", "size_x", "size_y"):
        assert new[key] == pytest.approx(_START[key], rel=1e-12)
    assert new["rot"] == pytest.approx(_START["rot"], abs=0.006)
    assert new["center_lat"] == pytest.approx(_START["center_lat"], abs=1e-9)
    assert new["center_lon"] == pytest.approx(_START["center_lon"], abs=1e-9)


def test_resize_never_collapses_below_two_cells(run_js: JsRunner) -> None:
    """Dragging past the fixed edge leaves 2 cells (roms-tools mis-sizes 1)."""
    new = _resize(run_js, "e", -900.0, 0.0)
    assert new["nx"] == 2
    assert new["size_x"] == pytest.approx(2 * _START["size_x"] / _START["nx"])
    assert _resize(run_js, "n", 0.0, -9e3)["ny"] == 2


def test_resize_clamps_to_the_maximum_size(run_js: JsRunner) -> None:
    """Sizes stop at maxSizeKm in whole cells and report that they were clamped."""
    new = _resize(run_js, "se", 1e6, -1e6)
    dx, dy = _START["size_x"] / _START["nx"], _START["size_y"] / _START["ny"]
    assert new["clamped"] is True
    assert new["nx"] == int(_MAX_KM // dx)
    assert new["ny"] == int(_MAX_KM // dy)
    assert new["size_x"] <= _MAX_KM and new["size_y"] <= _MAX_KM
    assert new["size_x"] > _MAX_KM - dx and new["size_y"] > _MAX_KM - dy


@pytest.mark.parametrize("name", ["wizard-default", "tall", "rot-neg-60", "south"])
@pytest.mark.parametrize("rot", [0.0, 10.0, 37.0, -60.0, 90.0, 175.0, -175.0])
def test_rotate_returns_the_rotation_of_the_knob(
    run_js: JsRunner, name: str, rot: float
) -> None:
    """A knob placed on the +y axis gives back that grid's ``rot``."""
    g = {**CASES[name], "rot": rot}
    for dist in (200.0, 2000.0):
        (knob,) = run_js([("fromLocal", [0.0, dist, g])])
        (got,) = run_js([("rotate", [g, *knob])])
        assert _angle_diff(np.array(got), np.array(rot)) <= 0.05 + 1e-9
        assert round(got, 1) == got


def test_rotate_points_y_towards_the_target(run_js: JsRunner) -> None:
    """Due east of the centre (a short step) needs rot = -90; due north needs rot = 0."""
    g = CASES["wizard-default"]
    east, north = run_js([("rotate", [g, 55.0, 0.01]), ("rotate", [g, 60.0, 0.0])])
    assert east == pytest.approx(-90.0, abs=0.1)
    assert north == pytest.approx(0.0, abs=0.1)


def test_capped_footprint_is_exact_subset_with_corners(run_js: JsRunner) -> None:
    """The map draws a thinned outline on large grids: each side keeps at most
    ``maxPerSide`` intervals, every point is still a roms-tools corner point, and
    the four grid corners are always among them.
    """
    g = _case(size_x=4000.0, size_y=3000.0, nx=4000, ny=3000, rot=25.0)
    full, capped = run_js([("footprint", [g]), ("footprint", [g, 200])])
    full_pts = {tuple(np.round(p, 9)) for p in full}
    capped_arr = np.asarray(capped)
    assert len(capped) <= 4 * 200 + 1
    assert all(tuple(np.round(p, 9)) in full_pts for p in capped_arr)
    corners = [
        full[0],
        full[g["nx"]],
        full[g["nx"] + g["ny"]],
        full[2 * g["nx"] + g["ny"]],
    ]
    for c in corners:
        assert np.min(np.abs(capped_arr - np.asarray(c)).sum(axis=1)) < 1e-12
    np.testing.assert_allclose(capped[0], capped[-1])


def test_js_geometry_keys_match_the_card() -> None:
    """The map's JS validates the same geometry keys the Grid card syncs."""
    from cstar.wizard.domain_card import _MAP_KEYS

    src = _SOURCE.read_text()
    js_keys = json.loads(src.split("export const KEYS = ", 1)[1].split(";", 1)[0])
    assert sorted(js_keys) == sorted(_MAP_KEYS)
