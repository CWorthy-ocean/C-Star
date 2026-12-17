"""Register the ``carbonate_process_model`` application and run its blueprints."""

import logging
import typing as t
from collections.abc import Mapping, Sequence
from pathlib import Path

import yaml

from cstar.applications.carbonate_process_model.blueprint import (
    APP_NAME,
    CarbonateProcessModelBlueprint,
)
from cstar.applications.carbonate_process_model.fetch import model_source
from cstar.applications.carbonate_process_model.file_system import (
    CarbonateFileSystemManager,
)
from cstar.applications.carbonate_process_model.model import (
    driver_request,
    model_folder,
    model_problems,
    result_problems,
    run_driver,
)
from cstar.applications.core import (
    ApplicationDefinition,
    ArtifactKind,
    ArtifactSpec,
    RunnerResult,
    register_application,
)
from cstar.base.log import get_logger
from cstar.entrypoint.runner import BlueprintRunner
from cstar.execution.handler import ExecutionStatus
from cstar.orchestration.manifest import Product, product_digest
from cstar.orchestration.serialization import anchor_locations, collect_locations

_APP_NAME_LONG: t.Final[str] = "carbonate-process-model (experimental)"
"""The long-form application name."""

EXPERIMENTAL_MESSAGE: t.Final[str] = (
    "The carbonate_process_model application is experimental and may change or be "
    "removed without notice."
)
"""What every check, submit and run of the application warns."""

OUTPUT_IGNORED_MESSAGE: t.Final[str] = (
    "The blueprint's `output` section is ignored: C-Star writes the results to the "
    "step's output directory."
)
"""What a check says of a blueprint that keeps the model's `output` section."""

RESULTS_ROLE: t.Final[str] = "results"
"""The step record's role for the results of the blueprint as written."""
BASELINE_ROLE: t.Final[str] = "baseline"
"""The step record's role for the results with the doses removed."""

log = get_logger(__name__)


def warnings_for(blueprint: CarbonateProcessModelBlueprint) -> list[str]:
    """Name what a check, a submit and a run of `blueprint` warn of.

    Parameters
    ----------
    blueprint : CarbonateProcessModelBlueprint

    Returns
    -------
    list[str]
        The experimental warning, and that `output` is ignored when it is set.
    """
    warnings = [EXPERIMENTAL_MESSAGE]
    if blueprint.output is not None:
        warnings.append(OUTPUT_IGNORED_MESSAGE)
    return warnings


def input_digests(mapping: Mapping[str, t.Any], folder: Path) -> list[str]:
    """Digest the input files a blueprint names under a `location` key.

    A NetCDF file takes the bounded `nc-sample-v2` digest, so a large ROMS file is
    not read whole; any other file its sha256. A file that is missing or cannot be
    read is left out with a warning: the record never stops a run.

    Parameters
    ----------
    mapping : Mapping[str, Any]
        The blueprint as the model reads it.
    folder : Path
        The directory the model resolves a relative location from
        (`model_folder`), so the digest is of the file the model reads.

    Returns
    -------
    list[str]
        ``<digest>  <location>`` for each file, in the order the blueprint names
        them, with a relative location made absolute.
    """
    anchored = anchor_locations(dict(mapping), folder, strict=False)
    digests: list[str] = []
    for location in dict.fromkeys(collect_locations(anchored)):
        try:
            digests.append(f"{product_digest(Path(location))}  {location}")
        except Exception as ex:
            log.warning(f"Not recording the digest of {location}: {ex}")
    return digests


class CarbonateProcessModelRunner(BlueprintRunner[CarbonateProcessModelBlueprint]):
    """Worker class that runs carbonate-process-model's box or water column."""

    @t.override
    async def run(self) -> RunnerResult[CarbonateProcessModelBlueprint]:
        """Check the blueprint with the model, run it, and write its results.

        Returns
        -------
        RunnerResult
            The result of the blueprint processing.
        """
        bp = self.blueprint
        for warning in warnings_for(bp):
            log.warning(warning)
        fs = CarbonateFileSystemManager(bp.effective_working_dir)
        mapping = bp.model_mapping()
        text = yaml.safe_dump(mapping, sort_keys=False)
        fs.run_dir.mkdir(parents=True, exist_ok=True)
        fs.model_blueprint.write_text(text)

        src = model_source(bp.code)
        if self.request.clobber:
            # checked before the clobber, so a run the model refuses deletes nothing;
            # without one the run's own check comes before anything is written
            check = run_driver(driver_request(src, bp))
            if problems := result_problems(check, bp.code):
                self.add_state(ExecutionStatus.FAILED, problems)
                return self.result
            fs.clear()
        else:
            fs.output_dir.mkdir(parents=True, exist_ok=True)

        provenance = {
            "model_repository": str(bp.code.location),
            "model_commit": bp.code.commit,
        }
        results = fs.results_file(bp.name)
        runs = [
            {
                "blueprint": mapping,
                "path": str(results),
                "attrs": {"name": bp.name, **provenance, "blueprint": text},
            }
        ]
        baseline = fs.results_file(bp.name, baseline=True)
        if bp.baseline:
            twin = bp.model_mapping(doses=False)
            runs.append(
                {
                    "blueprint": twin,
                    "path": str(baseline),
                    "attrs": {
                        "name": bp.name,
                        **provenance,
                        "blueprint": yaml.safe_dump(twin, sort_keys=False),
                        "baseline": "the blueprint run with its doses removed",
                    },
                }
            )

        inputs = input_digests(mapping, model_folder(bp))
        log.info(f"Running carbonate-process-model {bp.code.commit}")
        result = run_driver(driver_request(src, bp, runs), level=logging.INFO)
        if problems := result_problems(result, bp.code):
            self.add_state(ExecutionStatus.FAILED, problems)
            return self.result

        roles = {str(results): RESULTS_ROLE, str(baseline): BASELINE_ROLE}
        for written in result.get("written", []):
            path = Path(written)
            metadata: dict[str, str | int | float | list[str]] = {
                "role": roles[written],
                **provenance,
            }
            if inputs:
                metadata["inputs"] = inputs
            self.products.append(
                Product(
                    kind=ArtifactKind.output.value,
                    path=path.relative_to(fs.root_dir).as_posix(),
                    size_bytes=path.stat().st_size,
                    metadata=metadata,
                )
            )
        self.add_state(ExecutionStatus.COMPLETED)
        return self.result


@register_application
class CarbonateProcessModelApplication(
    ApplicationDefinition[CarbonateProcessModelBlueprint, CarbonateProcessModelRunner],
):
    name = APP_NAME
    long_name = _APP_NAME_LONG
    runner = CarbonateProcessModelRunner
    blueprint = CarbonateProcessModelBlueprint

    @t.override
    def clobbered_dirs(self, root: Path) -> Sequence[Path]:
        """Name the directory a clobbered step empties.

        Parameters
        ----------
        root : Path
            The step's working directory.

        Returns
        -------
        Sequence[Path]
            The step's `output/` directory.
        """
        return (CarbonateFileSystemManager(root).output_dir,)

    @t.override
    def blueprint_problems(
        self, blueprint: CarbonateProcessModelBlueprint
    ) -> Sequence[str]:
        """Check the blueprint with the model at its pinned commit.

        The commit is fetched into C-Star's cache if it is not there yet.

        Parameters
        ----------
        blueprint : CarbonateProcessModelBlueprint
            The blueprint of the run.

        Returns
        -------
        Sequence[str]
            Why the model cannot run it: the commit cannot be fetched, does not
            import, predates the functions C-Star calls, or refuses the blueprint.
        """
        return model_problems(blueprint)

    @t.override
    def blueprint_warnings(
        self, blueprint: CarbonateProcessModelBlueprint
    ) -> Sequence[str]:
        """Warn that the application is experimental, and that `output` is ignored.

        Parameters
        ----------
        blueprint : CarbonateProcessModelBlueprint
            The blueprint of the run.

        Returns
        -------
        Sequence[str]
        """
        return warnings_for(blueprint)

    @t.override
    def artifacts(
        self, blueprint: CarbonateProcessModelBlueprint
    ) -> Sequence[ArtifactSpec]:
        """Declare the model blueprint a run leaves.

        The results files are recorded by the runner as it writes them, with their
        role, the model commit and the digests of the input files, so a file an
        earlier run left in `output` is not listed as this run's.

        Parameters
        ----------
        blueprint : CarbonateProcessModelBlueprint
            The blueprint of the run.

        Returns
        -------
        Sequence[ArtifactSpec]
        """
        # a manager on a placeholder root only spells the layout; it touches no disk
        fs = CarbonateFileSystemManager(Path("/"))
        return [
            ArtifactSpec(
                kind=ArtifactKind.config,
                pattern=fs.model_blueprint.relative_to(fs.root_dir).as_posix(),
                metadata={"role": "model_blueprint"},
            ),
        ]
