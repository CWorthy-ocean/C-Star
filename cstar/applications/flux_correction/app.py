"""Register the ``flux_correction`` application.

A ``flux_correction`` step of a workplan makes the correction file the offline
steps that depend on it read with ``flux-correction-from``. Its blueprint
names the offline run (`offline-settings-from`), and its work is
`cstar.applications.flux_correction.run`.
"""

import typing as t
from collections.abc import Sequence
from pathlib import Path

from cstar.applications.core import (
    ApplicationDefinition,
    ArtifactKind,
    ArtifactSpec,
    register_application,
)
from cstar.applications.flux_correction.blueprint import (
    APP_NAME,
    FluxCorrectionBlueprint,
)
from cstar.applications.flux_correction.directives import OfflineSettingsDirective
from cstar.applications.flux_correction.run import FluxCorrectionRunner
from cstar.execution.file_system import JobFileSystemManager
from cstar.roms.input_dataset import FLUX_CORRECTION_FILENAME, FLUX_CORRECTION_ROLE

__all__ = [
    "APP_NAME",
    "FluxCorrectionApplication",
    "FluxCorrectionBlueprint",
    "FluxCorrectionRunner",
]

_APP_NAME_LONG: t.Final[str] = "Offline flux correction"
"""The long-form application name."""


@register_application
class FluxCorrectionApplication(
    ApplicationDefinition[FluxCorrectionBlueprint, FluxCorrectionRunner],
):
    name = APP_NAME
    long_name = _APP_NAME_LONG
    runner = FluxCorrectionRunner
    blueprint = FluxCorrectionBlueprint
    directives = (OfflineSettingsDirective,)

    @t.override
    def artifacts(self, blueprint: FluxCorrectionBlueprint) -> Sequence[ArtifactSpec]:
        """Declare the correction file a flux_correction run leaves.

        Parameters
        ----------
        blueprint : FluxCorrectionBlueprint
            The blueprint of the flux_correction step.

        Returns
        -------
        Sequence[ArtifactSpec]
            The correction file, an ``analysis`` product with the role the
            ``flux-correction-from`` directive reads.
        """
        # a manager on a placeholder root only spells the layout; it touches no disk
        fs = JobFileSystemManager(Path("/"))
        output = fs.output_dir.relative_to(fs.root_dir)
        return [
            ArtifactSpec(
                kind=ArtifactKind.analysis,
                pattern=(output / FLUX_CORRECTION_FILENAME).as_posix(),
                metadata={"role": FLUX_CORRECTION_ROLE},
            )
        ]
