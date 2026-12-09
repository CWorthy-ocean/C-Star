"""The resolver carries a roms-tools pin into ``code.roms_tools`` and never reads
the installed version itself.
"""

from datetime import datetime
from pathlib import Path

import cstar.catalog
from cstar.applications.forge.blueprint import PackagePin
from cstar.applications.forge.resolve import build_forge_blueprint
from cstar.catalog.domain_catalog import DomainCatalog

_CATALOG = DomainCatalog(catalog_root=Path(cstar.catalog.__file__).parent / "bundled")


def _resolve(**kw):
    return build_forge_blueprint(
        model_path=_CATALOG.model_path("roms-marbl-0.15-default"),
        grid_name="tiny",
        grid_kwargs={
            "nx": 6,
            "ny": 2,
            "size_x": 500,
            "size_y": 1000,
            "center_lon": 0,
            "center_lat": 55,
            "rot": 10,
            "N": 3,
            "theta_s": 5.0,
            "theta_b": 2.0,
            "hc": 250.0,
        },
        open_boundaries={"south": False, "east": True, "north": True, "west": False},
        partitioning={"n_procs_x": 1, "n_procs_y": 1},
        start_date=datetime(2012, 1, 1),
        end_date=datetime(2012, 1, 2),
        dt=7200,
        forcing_inputs=_CATALOG.forcing_data("simple-bgc-demo"),
        output_settings=_CATALOG.output_data("daily-restarts"),
        **kw,
    )


def test_the_pin_lands_in_code_roms_tools(monkeypatch):
    monkeypatch.setattr(
        "cstar.applications.forge.stack.installed_roms_tools", lambda: "9.9.9"
    )
    cfg = _resolve(roms_tools=PackagePin(version="5.5.0"))
    assert cfg.code.roms_tools == PackagePin(version="5.5.0")


def test_no_pin_leaves_the_blueprint_unpinned(monkeypatch):
    monkeypatch.setattr(
        "cstar.applications.forge.stack.installed_roms_tools", lambda: "5.5.0"
    )
    assert _resolve().code.roms_tools is None


def test_the_pin_is_hashed_content():
    pinned = _resolve(roms_tools=PackagePin(version="5.5.0"))
    assert pinned.content_hash() != _resolve().content_hash()
