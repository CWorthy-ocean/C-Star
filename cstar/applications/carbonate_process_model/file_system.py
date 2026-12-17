"""The files of a carbonate-process-model step."""

import shutil
import typing as t
from pathlib import Path

from cstar.base.log import get_logger
from cstar.base.utils import slugify
from cstar.execution.file_system import JobFileSystemManager

MODEL_BLUEPRINT_FILENAME: t.Final[str] = "model_blueprint.yaml"
"""The blueprint as the model reads it, written to the step's `work` directory."""
RESULTS_SUFFIX: t.Final[str] = ".nc"
"""The suffix of the results file, after the blueprint's name."""
BASELINE_SUFFIX: t.Final[str] = ".baseline.nc"
"""The suffix of the no-dose baseline's file, after the blueprint's name."""

log = get_logger(__name__)


class CarbonateFileSystemManager(JobFileSystemManager):
    """The files of a carbonate-process-model step."""

    @property
    def model_blueprint(self) -> Path:
        """The blueprint as the model reads it, rewritten by every run."""
        return self.run_dir / MODEL_BLUEPRINT_FILENAME

    def results_file(self, name: str, *, baseline: bool = False) -> Path:
        """The NetCDF file of a run of the blueprint named `name`.

        Parameters
        ----------
        name : str
            The blueprint's name.
        baseline : bool
            Whether the file holds the no-dose baseline.

        Returns
        -------
        Path
        """
        suffix = BASELINE_SUFFIX if baseline else RESULTS_SUFFIX
        return self.output_dir / f"{slugify(name)}{suffix}"

    def clear(self) -> None:
        """Empty the step's `output` directory for a clobbered run.

        `work` holds the step's own blueprints and directives, which are kept, and
        the model blueprint, which every run rewrites. `logs/` and the step record
        are kept too.

        Raises
        ------
        CstarExpectationFailed
            If `output` is a symbolic link or not a directory. Nothing is deleted in
            that case.
        """
        self._refuse_unclearable([self.output_dir])
        if self.output_dir.is_dir():
            if count := sum(1 for _ in self.output_dir.iterdir()):
                log.info(
                    f"Deleting {count} files left in {self.output_dir} by an "
                    "earlier attempt"
                )
            shutil.rmtree(self.output_dir)
        self.output_dir.mkdir(parents=True)
