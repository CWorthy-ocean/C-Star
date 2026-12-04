"""Forge test cases shared by the integration-suite tiers.

All cases run the same one-hour window of the 2012-01-01 forcing files. ``DT`` is the
value the committed ``cstar_blueprint_test_case`` ran with: one hour at 60 s is 60
steps and two 1800 s restart records.

There is no tides case yet: the TPXO source needs a ``{grid, h, u}`` path mapping but
``SourceSpec.path`` is typed ``str | None`` (see ``catalog/README.md``).
"""

import functools
import os
from dataclasses import dataclass
from datetime import datetime
from typing import Any

from cstar.applications.forge.namelist_model import BgcMode
from cstar.roms.namelist import namelist_schema_for_ref, release_ref_for_remote

RUN_START = datetime(2012, 1, 1, 12)
RUN_END = datetime(2012, 1, 1, 13)
MODEL_REFERENCE_DATE = datetime(2000, 1, 1)
DT = 60.0
MODEL_SPEC = "roms-marbl-0.17-default"
PINNED_ROMS_REF = "0.17.0"
# the ucla-roms ref the bundled ``roms-marbl-0.17-default`` ModelSpec pins
ROMS_REF = os.environ.get("CSTAR_IT_ROMS_REF") or PINNED_ROMS_REF
"""The ucla-roms ref under test; ``CSTAR_IT_ROMS_REF`` is the weekly extended workflow's override."""
UCLA_ROMS_URL = "https://github.com/CWorthy-ocean/ucla-roms.git"
"""The ucla-roms repository the test ModelSpec pins."""


@functools.cache
def roms_ref_reads_cppdefs() -> bool:
    """Whether the ucla-roms ref under test reads ``cppdefs.opt`` (releases before
    0.17.0). Later releases take every build switch from the namelist and
    ``make``, and Forge writes no ``cppdefs.opt`` for them. Resolved as Forge
    resolves it: a commit hash to its nearest release tag.
    """
    release = release_ref_for_remote(UCLA_ROMS_URL, ROMS_REF)
    return namelist_schema_for_ref(release).reads_cppdefs_opt


@dataclass(frozen=True)
class ForgeCase:
    """A domain + forcing pairing from the test catalog, with optional cppdefs overrides.

    ``run_time_overrides``, ``bgc_mode`` and ``cdr`` are forwarded to
    ``build_forge_blueprint``; ``cdr`` is the ``CdrSpec`` dict a ``cdr_lite`` build
    requires.
    """

    domain: str
    forcing: str
    compile_time_overrides: dict[str, Any] | None = None
    run_time_overrides: dict[str, Any] | None = None
    bgc_mode: BgcMode = "marbl"
    cdr: dict[str, Any] | None = None
    model_spec: str = MODEL_SPEC
    """The bundled ModelSpec to resolve with; a GPU spec targets ``ucla_roms_gpu``."""


CDR_LITE_FORCING: dict[str, Any] = {
    "start_time": RUN_START.isoformat(),
    "end_time": RUN_END.isoformat(),
    "releases": [
        {
            "name": name,
            "lat": 60.0,
            "lon": -5.0,
            "depth": 10.0,
            "hsc": 10.0,
            "vsc": 10.0,
            "times": [RUN_START.isoformat(), RUN_END.isoformat()],
            "release_type": "tracer_perturbation",
            "tracer_fluxes": {role: [2.0e6, 2.0e6]},
        }
        for name, role in (("oae", "ALK"), ("dor", "DIC"))
    ],
}
"""A ``simple``-mode CDR forcing over the run window, at the ``na-test-8x8`` grid centre:
one OAE release (an ALK/DIC tracer pair) and one DOR release (one DIC tracer), so a
``cdr_lite`` build has ``nt_cdr_oae == nt_cdr_dor == 1`` and five tracers. The resolver
defaults each release's ``tracer_set`` to ``cdr_lite``."""

MARBL_CDR_FORCING: dict[str, Any] = {
    "start_time": RUN_START.isoformat(),
    "end_time": RUN_END.isoformat(),
    "releases": [
        {
            "name": "oae",
            "lat": 60.0,
            "lon": -5.0,
            "depth": 10.0,
            "hsc": 10.0,
            "vsc": 10.0,
            "times": [RUN_START.isoformat(), RUN_END.isoformat()],
            "release_type": "tracer_perturbation",
            "tracer_fluxes": {"ALK": [2.0e6, 2.0e6]},
        }
    ],
}
"""A ``simple``-mode CDR forcing over the run window, at the ``na-test-8x8`` grid centre,
for a MARBL build: one OAE release that adds alkalinity only, so ``ALK_source >= 0`` and
``DIC_source == 0``, which the CDR metrics' release sign check requires. The release has
no ``tracer_set``, so it is a MARBL release (roms-tools' default) and every tracer flux
left out is zero. With the forcing active, ucla-roms writes the ``_cdr`` output stream."""


FORGE_CASES = {
    "unified": ForgeCase("na-test-8x8", "test-glorys-era5-unified"),
    "constants": ForgeCase(
        "na-test-8x8",
        "test-glorys-era5-constants",
        compile_time_overrides={
            "cppdefs": {"nhy_forcing": False, "nox_forcing": False}
        },
    ),
    "cdr_lite": ForgeCase(
        "na-test-8x8",
        "test-glorys-era5-physics",
        # a cdr_lite build forces the _cdrtrc stream on, and its rollover must divide
        # the 1800 s restart period: the OutputSpec's 24 x 3600 s would abort configure_build
        run_time_overrides={"cdr_lite_output": {"output_period": 1800, "nrpf": 1}},
        bgc_mode="cdr_lite",
        cdr={"mode": "simple", "cdr_forcing": CDR_LITE_FORCING},
    ),
    "blend": ForgeCase("na-test-8x8", "test-glorys-era5-blend"),
    # experimental: roms-marbl-gpu 0.2.0
    "gpu": ForgeCase(
        "na-test-8x8",
        "test-glorys-era5-unified",
        model_spec="roms-marbl-gpu-0.2.0-default",
    ),
}
