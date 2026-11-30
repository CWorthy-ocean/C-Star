import os
import shutil
import typing as t
from pathlib import Path

from cstar.base.exceptions import CstarExpectationFailed
from cstar.execution.file_system import JobFileSystemManager

ROMS_EXECUTABLE_NAME: t.Final[str] = "roms"
"""The name of the compiled ROMS executable in the compile-time code directory."""

BUILD_RECORD_NAME: t.Final[str] = "cstar_build.json"
"""The name of the record C-Star writes beside the compiled ROMS executable: the
namelist schema it was built for, which a resumed run writes its namelist with."""

CPPDEFS_FILE_NAME: t.Final[str] = "cppdefs.opt"
"""The name of the compile-time file of CPP keys that ucla-roms releases before
0.17.0 read from the compile-time code directory."""

GENERATED_NAMELIST_NAME: t.Final[str] = "cstar_generated_roms.nml"
"""The name of the namelist C-Star generates for a run, in the run directory."""


class RomsFileSystemManager(JobFileSystemManager):
    _COMPILE_TIME_NAME: t.ClassVar[t.Literal["compile_time_code"]] = "compile_time_code"
    _RUNTIME_NAME: t.ClassVar[t.Literal["runtime_code"]] = "runtime_code"
    _INPUT_DATASETS_NAME: t.ClassVar[t.Literal["input_datasets"]] = "input_datasets"
    _CODEBASES_NAME: t.ClassVar[t.Literal["codebases"]] = "codebases"
    _TEMP_OUTPUT_NAME: t.ClassVar[t.Literal["temp_output"]] = "temp_output"
    PARTITIONED_OUTPUT_GLOB: t.ClassVar[str] = "*.??????????????.*.nc"
    """Glob matching one partition piece of a ROMS output: a 14-digit timestamp
    followed by a partition index, e.g. `output_rst.20120201000000.000.nc`.
    """

    def __init__(self, root_directory: Path) -> None:
        super().__init__(root_directory)

    @t.override
    def _dir_set(self) -> set[Path]:
        return (
            super()
            ._dir_set()
            .union(
                {
                    self.compile_time_code_dir,
                    self.runtime_code_dir,
                    self.input_datasets_dir,
                    self.codebases_dir,
                    self.temp_output_dir,
                }
            )
        )

    @property
    def compile_time_code_dir(self) -> Path:
        """The directory for compile-time code."""
        return self.input_dir / self._COMPILE_TIME_NAME

    @property
    def runtime_code_dir(self) -> Path:
        """The directory for runtime code."""
        return self.input_dir / self._RUNTIME_NAME

    @property
    def input_datasets_dir(self) -> Path:
        """The directory for input datasets."""
        return self.input_dir / self._INPUT_DATASETS_NAME

    @property
    def codebases_dir(self) -> Path:
        """The directory for codebases."""
        return self.input_dir / self._CODEBASES_NAME

    @property
    def temp_output_dir(self) -> Path:
        """The directory for partitioned outputs written by a non-ParallelIO
        run before they are joined into `output`.
        """
        return self.root_dir / self._TEMP_OUTPUT_NAME

    def codebase_subdir(self, key: str) -> Path:
        """Return a codebase subdirectory path.

        Returns
        -------
        str
        """
        return self.codebases_dir / key

    def clear(self) -> None:
        """Empty the job's working directories, including `output`.

        Removes the compile-time code, runtime code, input datasets, codebases
        and `temp_output` directories, the files in `work/` other than the
        `.yml` and `.yaml` blueprints, and everything in `output`, which is
        left in place and empty. `logs/`, `tasks/` and the files at the step
        root, such as `cstar-step.yaml`, are kept.

        Raises
        ------
        CstarExpectationFailed
            If a directory to be removed, or the `input` directory holding most
            of them, is a symbolic link or not a directory. Nothing is deleted
            in that case.
        """
        msg = f"Emptying ROMS working directories for job `{self.root_dir.name}`"
        self.log.debug(msg)

        directories = [
            self.compile_time_code_dir,
            self.runtime_code_dir,
            self.input_datasets_dir,
            self.codebases_dir,
            self.temp_output_dir,
            self.output_dir,
        ]
        # the root is resolved, so only these can lead the removal elsewhere
        for directory in [self.input_dir, *directories]:
            if directory.is_symlink():
                msg = (
                    f"{directory} is a link to {os.readlink(directory)}, and "
                    "C-Star does not clear a linked directory. Remove the link "
                    "(or empty its target yourself) and run again."
                )
                raise CstarExpectationFailed(msg)
            if directory.exists() and not directory.is_dir():
                msg = (
                    f"{directory} is not a directory, so C-Star cannot clear it. "
                    "Move it aside and run again."
                )
                raise CstarExpectationFailed(msg)

        if self.output_dir.is_dir():
            n_entries = sum(1 for _ in self.output_dir.iterdir())
            if n_entries:
                self.log.info(
                    f"Deleting {n_entries} files left in {self.output_dir} "
                    "by an earlier attempt"
                )

        for directory in directories:
            if directory.exists():
                shutil.rmtree(directory)
        self.output_dir.mkdir(parents=True, exist_ok=True)

        # clear everything from workdir except blueprints
        if self.run_dir.exists():
            for f in self.run_dir.iterdir():
                if not f.name.endswith(".yml") and not f.name.endswith(".yaml"):
                    f.unlink()
