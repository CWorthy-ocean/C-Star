// Geometry of the ROMS grid domain, for the wizard's interactive map.
//
// Everything here is pure math (no imports, no DOM) and reproduces how
// roms-tools (Grid._create_horizontal_grid) places a grid from
// {center_lon, center_lat, size_x, size_y, rot, nx, ny}, so that the outline
// drawn on the map is exactly the footprint roms-tools will build. The Python
// test cstar/tests/unit_tests/wizard/test_domain_map_geometry.py compares
// this file against roms-tools itself.
//
// Construction in roms-tools, and the inverse used here:
//   1. a Mercator grid centred on (lon, lat) = (0, 0), with the longer side
//      along longitude (rotated by 90 degrees afterwards when size_y > size_x);
//   2. a sphere rotation by `rot` degrees (counterclockwise) about the centre;
//   3. a sphere translation of the centre to center_lat, then a shift by
//      center_lon.
// Steps 2 and 3 are rotations of the unit sphere, so they are inverted exactly.

// Must equal roms_tools.constants.R_EARTH (checked by the Python test).
export const R_EARTH = 6371315.0; // metres

const DEG = Math.PI / 180;

// Python's round() sends halves to the nearest even integer; Math.round does not.
function pyRound(v) {
  const r = Math.round(v);
  return Math.abs(v % 1) === 0.5 && r % 2 !== 0 ? r - 1 : r;
}

// Python-style index: negative values count from the end.
const at = (arr, i) => arr[i < 0 ? arr.length + i : i];

// ---- sphere helpers --------------------------------------------------------
// Same Cartesian convention as roms-tools: x = sin(lon)cos(lat),
// y = cos(lon)cos(lat), z = sin(lat); angles in radians.

const toXYZ = (lon, lat) => [
  Math.sin(lon) * Math.cos(lat),
  Math.cos(lon) * Math.cos(lat),
  Math.sin(lat),
];

const fromXYZ = ([x, y, z]) => [Math.atan2(x, y), Math.atan2(z, Math.hypot(x, y))];

// roms-tools' _rot_sphere: turn in the x-z plane (about the y axis, which
// points through the grid centre before translation), i.e. a rotation about
// the centre by `a`, counterclockwise as seen from above.
const rotXZ = ([x, y, z], a) => [
  x * Math.cos(a) - z * Math.sin(a),
  y,
  x * Math.sin(a) + z * Math.cos(a),
];

// roms-tools' _tra_sphere: turn in the y-z plane, moving the centre in latitude.
const rotYZ = ([x, y, z], a) => [
  x,
  y * Math.cos(a) - z * Math.sin(a),
  y * Math.sin(a) + z * Math.cos(a),
];

// ---- the initial Mercator grid ---------------------------------------------

// Port of Grid._make_initial_lon_lat_ds, keeping its arithmetic order. The
// 100-pass loop adjusts dlat until cells are square at the equator; only the
// final y1/y2 (Mercator ordinates of the two latitude edges) are needed.
function initialGrid(g) {
  const swap = g.size_y > g.size_x;
  const length = (swap ? g.size_y : g.size_x) * 1e3; // metres
  const width = (swap ? g.size_x : g.size_y) * 1e3;
  const nl = swap ? g.ny : g.nx;
  const nw = swap ? g.nx : g.ny;

  const dlon = length / R_EARTH;
  let dlat = width / R_EARTH;
  const dlonCen = dlon / nl;

  let y1 = 0;
  let y2 = 0;
  for (let it = 0; it < 100; it++) {
    y1 = Math.log(Math.tan(Math.PI / 4 - dlat / 4));
    y2 = Math.log(Math.tan(Math.PI / 4 + dlat / 4));

    // Latitudes of the rho points, index k <-> arange(-0.5, nw + 1.5)[k].
    const lat = [];
    for (let k = 0; k < nw + 2; k++) {
      lat.push(Math.atan(Math.sinh(((y2 - y1) * (k - 0.5)) / nw + y1)));
    }
    const iMid = pyRound(nw / 2);
    const dlatCen = 0.5 * (at(lat, iMid + 1) - at(lat, iMid - 1));
    const mul = (((dlatCen / dlonCen) * length) / width) * nw / nl;
    dlat /= mul;
  }
  return { swap, length, width, nl, nw, dlon, y1, y2 };
}

// ---- local <-> geographic ---------------------------------------------------

// Local coordinates are (x, y) in km: x along xi (size_x), y along eta
// (size_y), origin at the centre, and they are linear in the quantities the
// grid is uniform in: longitude (times R) and the Mercator ordinate. Hence the
// domain edge is exactly at +-size/2, including after the iteration above.

// (lon, lat) of the initial frame, radians -> [x_km, y_km].
function initialToLocal(lon, lat, h) {
  const along = (lon * R_EARTH) / 1e3; // uniform in longitude
  const across =
    ((Math.atanh(Math.sin(lat)) - h.y1) / (h.y2 - h.y1) - 0.5) * (h.width / 1e3);
  // After the 90 degree turn used when size_y > size_x, eta runs along
  // longitude and xi runs against latitude (np.flip + transpose in roms-tools).
  return h.swap ? [-across, along] : [along, across];
}

function localToInitial(x, y, h) {
  const [along, across] = h.swap ? [y, -x] : [x, y];
  const lon = (along * 1e3) / R_EARTH;
  const Y = (across / (h.width / 1e3) + 0.5) * (h.y2 - h.y1) + h.y1;
  return [lon, Math.atan(Math.sinh(Y))];
}

// Initial frame <-> geographic frame (radians in, radians out; lon relative to
// center_lon, in (-pi, pi]).
function initialToSphere(lon, lat, g, swap) {
  let v = toXYZ(lon, lat);
  if (swap) v = rotXZ(v, 90 * DEG);
  return fromXYZ(rotYZ(rotXZ(v, g.rot * DEG), g.center_lat * DEG));
}

function sphereToInitial(lon, lat, g, swap) {
  let v = rotXZ(rotYZ(toXYZ(lon, lat), -g.center_lat * DEG), -g.rot * DEG);
  if (swap) v = rotXZ(v, -90 * DEG);
  return fromXYZ(v);
}

// Longitude offset from center_lon in degrees, in (-180, 180].
function wrap180(d) {
  const r = ((((d + 180) % 360) + 360) % 360) - 180;
  return r === -180 ? 180 : r;
}

/** Geographic [lat, lon] (degrees) -> grid-local [x_km, y_km]. */
export function toLocal(lat, lon, g) {
  const h = initialGrid(g);
  const [la, fi] = sphereToInitial(wrap180(lon - g.center_lon) * DEG, lat * DEG, g, h.swap);
  return initialToLocal(la, fi, h);
}

/** Grid-local [x_km, y_km] -> geographic [lat, lon] (degrees), lon within
 * 180 degrees of center_lon so a dateline-crossing domain stays continuous. */
export function fromLocal(x_km, y_km, g) {
  const h = initialGrid(g);
  const [la, fi] = localToInitial(x_km, y_km, h);
  const [lon, lat] = initialToSphere(la, fi, g, h.swap);
  return [lat / DEG, g.center_lon + lon / DEG];
}

// ---- footprint ---------------------------------------------------------------

/**
 * Closed ring [[lat, lon], ...] (first point repeated) around the grid's outer
 * edge, counterclockwise in the local frame, starting at the (-x, -y) corner.
 *
 * Edge choice: the psi ("q") points with 1 <= eta <= ny+1 and 1 <= xi <= nx+1.
 * These are the cell corners of the nx-by-ny cells that make up the requested
 * size, so the ring spans exactly size_x by size_y. Grid.plot() in roms-tools
 * outlines the outermost rho points instead (index 0 and -1 of lon_rho/lat_rho),
 * which are ghost-cell centres half a cell outside this ring; we draw the
 * physical domain rather than the ghost cells.
 *
 * Only boundary points are evaluated: 2*(nx+ny)+1 of them, or, with maxPerSide,
 * at most that many intervals per side. The edges are smooth, so the map passes a
 * cap to keep large grids (thousands of cells a side) cheap to redraw during a
 * drag; every point returned is still an exact corner point of the grid.
 */
export function footprint(g, maxPerSide = Infinity) {
  const h = initialGrid(g);
  const { nl, nw, dlon, y1, y2 } = h;

  // Corner coordinates in the initial frame; index j <-> arange(-1, n + 2)[j].
  const lonQ = (j) => ((dlon * (j - 1)) / nl - dlon / 2);
  const latQ = (i) => Math.atan(Math.sinh(((y2 - y1) * (i - 1)) / nw + y1));
  // (eta, xi) -> initial-frame point. With the 90 degree turn, eta runs along
  // longitude and xi against latitude, which has nw + 3 corner rows.
  const point = (eta, xi) =>
    h.swap ? [lonQ(eta), latQ(nw + 2 - xi)] : [lonQ(xi), latQ(eta)];

  // Corner indices 1..n+1 along one side, thinned to at most maxPerSide
  // intervals; both ends are always kept so the corners are exact.
  const side = (n) => {
    const step = Math.max(1, Math.ceil(n / maxPerSide));
    const out = [];
    for (let i = 1; i < n + 1; i += step) out.push(i);
    out.push(n + 1);
    return out;
  };
  const xs = side(g.nx);
  const ys = side(g.ny);
  const idx = [];
  for (const xi of xs) idx.push([1, xi]); // south
  for (const eta of ys.slice(1)) idx.push([eta, g.nx + 1]); // east
  for (const xi of xs.slice(0, -1).reverse()) idx.push([g.ny + 1, xi]); // north
  for (const eta of ys.slice(0, -1).reverse()) idx.push([eta, 1]); // west, back to start

  return idx.map(([eta, xi]) => {
    const [la, fi] = point(eta, xi);
    const [lon, lat] = initialToSphere(la, fi, g, h.swap);
    return [lat / DEG, g.center_lon + lon / DEG];
  });
}

// ---- interaction ---------------------------------------------------------------

// One axis of a handle drag. `fixed` is the stationary edge (local km), `sign`
// the direction the dragged edge moves away from it. Whole cells only, so the
// resolution d is preserved. At least 2 cells: roms-tools' squaring iteration
// reads lat[i_mid - 1] with i_mid = 0 for a single cell and wraps around in
// numpy, which makes a 1-cell short side about twice its requested size.
function dragAxis(fixed, sign, pointer, d, maxSizeKm) {
  const maxN = Math.max(2, Math.floor(maxSizeKm / d));
  const wanted = Math.max(2, Math.round((sign * (pointer - fixed)) / d));
  const n = Math.min(wanted, maxN);
  const size = n * d;
  return { n, size, center: fixed + (sign * size) / 2, clamped: wanted > maxN };
}

/**
 * New geometry after dragging `handle` ("n","s","e","w","ne","nw","se","sw";
 * e/w are the +-x edges and n/s the +-y edges of the local frame) to the local
 * point (x_km, y_km), expressed in startG's local frame. The opposite edge stays
 * put, so the centre moves (computed in startG's frame); cell size is kept.
 * Returns {...g, center_lon, center_lat, rot, size_x, size_y, nx, ny, clamped}; sizes
 * are limited to maxSizeKm and `clamped` says whether that limit applied.
 * Moving the centre changes the bearing of the grid's own +y great circle
 * relative to north (meridian convergence), so `rot` is re-solved at the new
 * centre (rounded to 0.01 degree, under 0.01% of the size) to keep the fixed
 * edge in place. The residual, from the differing Mercator frames of the old
 * and new sizes, is at most 0.06% of the size (1 km on a 1500 km grid).
 */
export function resize(g, handle, x_km, y_km, startG, maxSizeKm) {
  const dx = startG.size_x / startG.nx;
  const dy = startG.size_y / startG.ny;
  const ax = { n: startG.nx, size: startG.size_x, center: 0, clamped: false };
  const ay = { n: startG.ny, size: startG.size_y, center: 0, clamped: false };
  let rx = ax;
  let ry = ay;
  if (handle.includes("e")) rx = dragAxis(-startG.size_x / 2, 1, x_km, dx, maxSizeKm);
  if (handle.includes("w")) rx = dragAxis(startG.size_x / 2, -1, x_km, dx, maxSizeKm);
  if (handle.includes("n")) ry = dragAxis(-startG.size_y / 2, 1, y_km, dy, maxSizeKm);
  if (handle.includes("s")) ry = dragAxis(startG.size_y / 2, -1, y_km, dy, maxSizeKm);

  const [center_lat, center_lon] = fromLocal(rx.center, ry.center, startG);
  // Bearing at the new centre of startG's +y direction (a point 1 km along it).
  const [tlat, tlon] = fromLocal(rx.center, ry.center + 1, startG);
  const rot = Math.round(bearingRot({ center_lat, center_lon }, tlat, tlon) * 100) / 100;
  return {
    ...g,
    center_lon,
    center_lat,
    rot,
    size_x: rx.size,
    size_y: ry.size,
    nx: rx.n,
    ny: ry.n,
    clamped: rx.clamped || ry.clamped,
  };
}

/**
 * The `rot` (degrees, rounded to 0.1, in (-180, 180]) that makes the grid's +y
 * axis point from the centre towards (lat, lon).
 *
 * roms-tools rotates the grid counterclockwise by rot about its centre, i.e. it
 * adds rot to the bearing angle atan2(north, east) of every direction at the
 * centre. At rot = 0 +y points north (angle 90 degrees), so +y points at the
 * target when 90 + rot equals the target's angle in the unrotated frame. Only
 * the centre of g matters, and this uses the true sphere direction rather than
 * the distorted local km coordinates.
 */
export function rotate(g, lat, lon) {
  return Math.round(bearingRot(g, lat, lon) * 10) / 10 + 0;
}

// Unrounded rot for rotate(), in (-180, 180].
function bearingRot(g, lat, lon) {
  const v = rotYZ(
    toXYZ(wrap180(lon - g.center_lon) * DEG, lat * DEG),
    -g.center_lat * DEG,
  );
  return wrap180(Math.atan2(v[2], v[0]) / DEG - 90);
}

// ---- the widget --------------------------------------------------------------
//
// anywidget front end: a Leaflet map with the footprint outline and drag handles.
// Drags are computed locally with the functions above and only the final
// geometry is written to the model (one round trip per drag, not per mousemove).

const LEAFLET_JS = "https://esm.sh/leaflet@1.9.4";
const LEAFLET_CSS = "https://unpkg.com/leaflet@1.9.4/dist/leaflet.css";
// Esri's Light Gray Canvas: a plain land/sea basemap that needs no API key
// (CARTO's basemaps started requiring one). Native tiles stop at zoom 16.
const TILES =
  "https://server.arcgisonline.com/ArcGIS/rest/services/Canvas/World_Light_Gray_Base/MapServer/tile/{z}/{y}/{x}";
const TILES_MAX_NATIVE_ZOOM = 16;
const ATTRIBUTION = "Tiles &copy; Esri &mdash; Esri, DeLorme, NAVTEQ";

const COLOR_OK = "#1f6fb2";
const COLOR_CLAMPED = "#c0392b";
// Outline points per side drawn during drags; see footprint().
const OUTLINE_MAX_PER_SIDE = 200;
export const KEYS = ["center_lon", "center_lat", "size_x", "size_y", "rot", "nx", "ny"];

// [handle name, local x sign, local y sign]; the names are resize()'s.
const HANDLES = [
  ["ne", 1, 1], ["nw", -1, 1], ["se", 1, -1], ["sw", -1, -1],
  ["e", 1, 0], ["w", -1, 0], ["n", 0, 1], ["s", 0, -1],
];

function validGeometry(g) {
  return (
    !!g &&
    KEYS.every((k) => Number.isFinite(g[k])) &&
    g.size_x > 0 && g.size_y > 0 && g.nx >= 1 && g.ny >= 1
  );
}

const fmt = (v) => (v >= 100 ? v.toFixed(0) : v >= 10 ? v.toFixed(1) : v.toFixed(2));

function readoutText(g, maxSizeKm) {
  const text =
    `${fmt(g.size_x)} × ${fmt(g.size_y)} km · ${g.nx} × ${g.ny} cells · ` +
    `${fmt(g.size_x / g.nx)} × ${fmt(g.size_y / g.ny)} km · ${g.rot}°`;
  return g.clamped ? `${text} · largest allowed side: ${Math.round(maxSizeKm)} km` : text;
}

function wrapLon(lon, conv360) {
  const w = ((lon % 360) + 360) % 360;
  return conv360 ? w : w > 180 ? w - 360 : w;
}

function ensureLeafletCss() {
  // Renders can repeat on a page; one stylesheet is enough.
  let link = document.head.querySelector("link[data-cstar-leaflet-css]");
  if (!link) {
    link = document.createElement("link");
    link.rel = "stylesheet";
    link.href = LEAFLET_CSS;
    link.dataset.cstarLeafletCss = "";
    document.head.appendChild(link);
  }
  return link;
}

async function render({ model, el }) {
  el.replaceChildren();
  const root = document.createElement("div");
  root.className = "cstar-domain-map";
  el.appendChild(root);

  let L;
  try {
    const cssLink = ensureLeafletCss();
    const mod = await import(LEAFLET_JS);
    L = mod.default ?? mod;
    if (!L || typeof L.map !== "function") throw new Error("unexpected Leaflet export");
    root._cssLink = cssLink;
  } catch (err) {
    root.className = "cstar-domain-map cstar-domain-map--failed";
    root.textContent =
      "The map needs internet access in your browser to load. The fields to the left still work.";
    return;
  }

  const canvas = document.createElement("div");
  canvas.className = "cstar-domain-map__canvas";
  const readout = document.createElement("div");
  readout.className = "cstar-domain-map__readout";
  const note = document.createElement("div");
  note.className = "cstar-domain-map__note";
  note.hidden = true;
  root.append(canvas, readout, note);

  const map = L.map(canvas, {
    worldCopyJump: true,
    minZoom: 1,
    maxZoom: 12,
    zoomSnap: 0.25,
    center: [0, 0],
    zoom: 1,
  });
  L.tileLayer(TILES, {
    maxNativeZoom: TILES_MAX_NATIVE_ZOOM,
    attribution: ATTRIBUTION,
  }).addTo(map);

  const outline = L.polygon([], {
    color: COLOR_OK, weight: 2, fillOpacity: 0.08, interactive: false,
  });
  const stem = L.polyline([], { color: COLOR_OK, weight: 1.5, interactive: false });
  const handleLayer = L.layerGroup();
  const markers = {};
  let g = null; // what is drawn (during a drag: the live, unrounded geometry)
  let drag = null; // {name, startG} while a handle is being dragged
  let conv360 = false; // longitude convention of the incoming center_lon
  let lastCommit = null; // JSON of our last write, to recognise its echo
  let fitPending = true;
  let raf = 0;

  const makeMarker = (name, kind) => {
    const marker = L.marker([0, 0], {
      draggable: true,
      keyboard: false,
      icon: L.divIcon({
        className: `cstar-dm-handle cstar-dm-handle--${kind} cstar-dm-handle--${name}`,
        iconSize: [14, 14],
      }),
    });
    marker.on("dragstart", () => {
      drag = { name, startG: { ...g } };
    });
    marker.on("drag", () => {
      const { lat, lng } = marker.getLatLng();
      g = update(name, drag.startG, lat, lng);
      schedule();
    });
    marker.on("dragend", () => {
      if (!drag) return;
      cancelAnimationFrame(raf);
      raf = 0;
      commit(g);
      drag = null;
      draw();
    });
    markers[name] = marker;
    handleLayer.addLayer(marker);
  };
  makeMarker("move", "move");
  for (const [name] of HANDLES) makeMarker(name, name.length === 2 ? "corner" : "edge");
  makeMarker("rot", "rotate");

  // New geometry for a handle dragged to (lat, lon).
  function update(name, startG, lat, lon) {
    if (name === "move") {
      return {
        ...startG,
        center_lat: Math.max(-89, Math.min(89, lat)),
        center_lon: lon,
      };
    }
    if (name === "rot") return { ...startG, rot: rotate(startG, lat, lon) };
    const [x, y] = toLocal(lat, lon, startG);
    return resize(startG, name, x, y, startG, model.get("max_size_km"));
  }

  const knobPoint = (h) =>
    fromLocal(0, h.size_y / 2 + Math.max(0.12 * Math.max(h.size_x, h.size_y), 20), h);

  function draw() {
    if (!g) return;
    const color = g.clamped ? COLOR_CLAMPED : COLOR_OK;
    outline.setLatLngs(footprint(g, OUTLINE_MAX_PER_SIDE));
    outline.setStyle({ color });
    const pos = { move: [g.center_lat, g.center_lon], rot: knobPoint(g) };
    for (const [name, sx, sy] of HANDLES) {
      pos[name] = fromLocal((sx * g.size_x) / 2, (sy * g.size_y) / 2, g);
    }
    for (const [name, ll] of Object.entries(pos)) {
      // The dragged handle stays under the pointer; the others follow the outline.
      if (!drag || drag.name !== name) markers[name].setLatLng(ll);
    }
    const knob = markers.rot.getLatLng();
    stem.setLatLngs([fromLocal(0, g.size_y / 2, g), [knob.lat, knob.lng]]);
    stem.setStyle({ color });
    readout.textContent = readoutText(g, model.get("max_size_km"));
    readout.classList.toggle("cstar-domain-map__readout--clamped", !!g.clamped);
  }

  function schedule() {
    if (raf) return;
    raf = requestAnimationFrame(() => {
      raf = 0;
      draw();
    });
  }

  function commit(h) {
    const out = {
      center_lon: Math.round(wrapLon(h.center_lon, conv360) * 1e4) / 1e4,
      center_lat: Math.round(h.center_lat * 1e4) / 1e4,
      size_x: Math.round(h.size_x * 1e3) / 1e3,
      size_y: Math.round(h.size_y * 1e3) / 1e3,
      rot: h.rot,
      nx: Math.round(h.nx),
      ny: Math.round(h.ny),
    };
    lastCommit = JSON.stringify(out);
    g = { ...out };
    model.set("geometry", out);
    model.save_changes();
  }

  function fit() {
    if (!outline.getLatLngs().length) return;
    const { clientWidth, clientHeight } = canvas;
    if (!clientWidth || !clientHeight) return; // hidden; the observer retries
    map.fitBounds(outline.getBounds(), { padding: [30, 30], maxZoom: 12 });
    fitPending = false;
  }

  function sync() {
    const incoming = model.get("geometry");
    if (!validGeometry(incoming)) {
      g = null;
      outline.remove();
      stem.remove();
      handleLayer.remove();
      readout.textContent = "";
      note.textContent = "Set the grid's centre and size to see it on the map.";
      note.hidden = false;
      return;
    }
    if (incoming.center_lon > 180) conv360 = true;
    else if (incoming.center_lon < 0) conv360 = false;
    g = { ...incoming };
    outline.addTo(map);
    stem.addTo(map);
    applyLocked();
    draw();
    const own = JSON.stringify(Object.fromEntries(KEYS.map((k) => [k, incoming[k]]))) === lastCommit;
    if (fitPending || (!own && !map.getBounds().contains(outline.getBounds()))) {
      fitPending = true;
      fit();
    }
  }

  function applyLocked() {
    const locked = model.get("locked");
    root.classList.toggle("cstar-domain-map--locked", locked);
    if (locked) {
      handleLayer.remove();
      stem.remove();
    } else if (g) {
      handleLayer.addTo(map);
      stem.addTo(map);
    }
    note.textContent =
      model.get("lock_note") || "Grid file attached: the domain can't be edited.";
    note.hidden = !locked;
  }

  const onGeometry = () => {
    if (!drag) sync();
  };
  const onLocked = () => {
    applyLocked();
    if (!model.get("locked") && g) draw();
  };
  model.on("change:geometry", onGeometry);
  model.on("change:locked", onLocked);
  model.on("change:lock_note", applyLocked);

  // Cards can start collapsed, leaving Leaflet a 0x0 container.
  const observer = new ResizeObserver(() => {
    map.invalidateSize();
    if (fitPending) fit();
  });
  observer.observe(canvas);
  root._cssLink?.addEventListener("load", () => map.invalidateSize());

  sync();

  return () => {
    cancelAnimationFrame(raf);
    model.off("change:geometry", onGeometry);
    model.off("change:locked", onLocked);
    model.off("change:lock_note", applyLocked);
    observer.disconnect();
    map.remove();
  };
}

export default { render };
