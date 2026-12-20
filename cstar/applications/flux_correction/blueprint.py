"""The ``flux_correction`` blueprint: which offline run to build the correction for."""

import typing as t

from pydantic import Field

from cstar.orchestration.models import Blueprint
from cstar.roms.input_dataset import FLUX_CORRECTION_APPLICATION

APP_NAME: t.Final[str] = FLUX_CORRECTION_APPLICATION
"""The unique identifier for the flux_correction application type."""

CHECK_TOLERANCE_M: t.Final[float] = 1e-10
"""The largest deviation (m) between the zeta the offline driver carries with the
correction file and the saved zeta that the step accepts; the tool's own gate."""

OFFLINE_BLUEPRINT_FIELD: t.Final[str] = "offline_blueprint"
"""The `FluxCorrectionBlueprint` field the `offline-settings-from` directive sets."""


class FluxCorrectionBlueprint(Blueprint):
    """The barotropic flux correction of an offline run.

    Everything the correction depends on (the time step, the flux the run reads,
    the open sides, the surface flux, the river file, the grid, the saved physics
    and the run window) is read from the offline run's own blueprint and namelist,
    so it is written once, there.
    """

    application: str = APP_NAME
    """The application identifier."""
    schema_version: str = "1.0.0"
    """The current schema version for this blueprint."""
    offline_blueprint: str = Field(default="")
    """Path of the offline run's final ``ucla_roms`` blueprint, without the
    correction. In a workplan the ``offline-settings-from`` directive sets it;
    outside one, name the blueprint here. Empty means it is not set, and the step
    refuses to run."""
    check: bool = Field(default=True)
    """Replay the offline driver's carry steps with the written file and fail the
    step if the carried free surface differs from the saved one by more than
    1e-10 m."""
