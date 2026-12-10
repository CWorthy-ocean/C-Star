"""The wizard's domain map: the grid's footprint on a pannable coastline map.

`DomainMap` is a second view of the Grid card's geometry fields. The browser
side (``static/domain_map.js``) draws the exact footprint roms-tools builds for
the current geometry and lets the user move, resize and rotate it; at the end
of each drag it writes the new geometry back to `geometry`. The widget knows
nothing about the card: `DomainCard` keeps it and the fields in step.
"""

from __future__ import annotations

from pathlib import Path

import anywidget
import traitlets
from roms_tools.constants import MAXIMUM_GRID_SIZE

_STATIC = Path(__file__).parent / "static"


class DomainMap(anywidget.AnyWidget):
    """The grid's footprint on a map, editable by dragging.

    ``geometry`` holds the roms-tools grid kwargs the footprint depends on:
    ``center_lon``, ``center_lat``, ``size_x``, ``size_y`` (km), ``rot``
    (degrees), ``nx`` and ``ny``. Python sets it to redraw the map; the browser
    sets it once per finished drag. ``locked`` shows the footprint without its
    handles (a grid file is attached, or exact values are being typed); the map
    shows ``lock_note`` then, or a grid-file note if it is empty. ``max_size_km``
    is the largest side roms-tools accepts; a drag stops there.
    """

    _esm = _STATIC / "domain_map.js"
    _css = _STATIC / "domain_map.css"

    geometry = traitlets.Dict().tag(sync=True)
    locked = traitlets.Bool(False).tag(sync=True)
    lock_note = traitlets.Unicode("").tag(sync=True)
    max_size_km = traitlets.Float(float(MAXIMUM_GRID_SIZE)).tag(sync=True)
