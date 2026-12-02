import shutil
import typing as t
from pathlib import Path

from cstar.base.exceptions import CstarExpectationFailed
from cstar.execution.file_system import DirectoryManager, JobFileSystemManager

INPUT_DATA_DIR_NAME: t.Final[str] = "input_data"
"""The directory under the working directory that holds the generated input NetCDF files."""

BLUEPRINTS_DIR_NAME: t.Final[str] = "blueprints"
"""The directory under the working directory that holds the emitted blueprint and its sidecars."""

BUILDS_DIR_NAME: t.Final[str] = "builds"
"""The directory under the working directory that holds the rendered build templates."""

COMPILE_TIME_DIR_NAME: t.Final[str] = "compile-time"
"""The directory under the builds directory that holds the rendered compile-time templates."""

RUN_TIME_DIR_NAME: t.Final[str] = "run-time"
"""The directory under the builds directory that holds the rendered run-time templates."""

TEMPLATES_DIR_NAME: t.Final[str] = "templates"
"""The directory under the working directory that holds the fetched build templates."""

INPUT_RECORD_NAME: t.Final[str] = ".forge-inputs.json"
"""The record in `input_data/` of the inputs a Forge run completed: per file, its
size and the fingerprint of the settings that made it."""


class ForgeFileSystemManager(JobFileSystemManager):
    """The directory layout of a Forge step."""

    @property
    def input_data_dir(self) -> Path:
        """The directory for the generated input NetCDF files."""
        return self.root_dir / INPUT_DATA_DIR_NAME

    @property
    def blueprints_dir(self) -> Path:
        """The directory for the emitted blueprint and its sidecars."""
        return self.root_dir / BLUEPRINTS_DIR_NAME

    @property
    def builds_dir(self) -> Path:
        """The directory for the rendered build templates."""
        return self.root_dir / BUILDS_DIR_NAME

    @property
    def compile_time_dir(self) -> Path:
        """The directory for the rendered compile-time templates."""
        return self.builds_dir / COMPILE_TIME_DIR_NAME

    @property
    def run_time_dir(self) -> Path:
        """The directory for the rendered run-time templates."""
        return self.builds_dir / RUN_TIME_DIR_NAME

    @property
    def templates_dir(self) -> Path:
        """The directory for the fetched build templates."""
        return self.root_dir / TEMPLATES_DIR_NAME

    @property
    def input_record_path(self) -> Path:
        """The record of the inputs a Forge run completed."""
        return self.input_data_dir / INPUT_RECORD_NAME

    def clear(self) -> None:
        """Empty the Forge step, including `output`.

        Removes the `input_data`, `blueprints`, `builds` and `templates`
        directories and everything in `output`, which is left in place and
        empty. `logs/`, `tasks/` and the files at the step root, such as
        `cstar-step.yaml`, are kept.

        Raises
        ------
        CstarExpectationFailed
            If a directory to be removed is a symbolic link or not a directory,
            or the shared source-data cache lies inside one. Nothing is deleted
            in that case.
        """
        self.log.debug("Emptying Forge directories for step `%s`", self.root_dir.name)

        removed = [
            self.input_data_dir,
            self.blueprints_dir,
            self.builds_dir,
            self.templates_dir,
        ]
        targets = [*removed, self.output_dir]
        self._refuse_unclearable(targets)

        # the cache is shared by every domain, so a step must never contain it
        cache = DirectoryManager.source_data_home().resolve()
        for directory in targets:
            if cache.is_relative_to(directory.resolve()):
                msg = (
                    f"The shared source-data cache {cache} is inside {directory}, "
                    "which would delete it. Move the cache or the step and run again."
                )
                raise CstarExpectationFailed(msg)

        for directory in (self.input_data_dir, self.output_dir):
            if directory.is_dir():
                n_entries = sum(1 for _ in directory.iterdir())
                if n_entries:
                    self.log.info(
                        f"Deleting {n_entries} entries in {directory} left by an "
                        "earlier attempt"
                    )

        for directory in removed:
            if directory.exists():
                shutil.rmtree(directory)
        if self.output_dir.exists():
            shutil.rmtree(self.output_dir)
        self.output_dir.mkdir(parents=True, exist_ok=True)
