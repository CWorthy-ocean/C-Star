"""Run the ``flux_correction`` step: build the correction file of an offline run.

The step reads everything the correction depends on from the offline run's own
final blueprint (`FluxCorrectionBlueprint.offline_blueprint`) and from the
namelist that run reads, so the time step, the flux the run reads, the open
sides, the surface flux and the river file are written once, on the offline
step. The correction itself is made by `cstar.applications.flux_correction.tool`,
called as its command line is, with arguments built here.
"""

import logging
import re
import typing as t
from datetime import datetime, timedelta
from pathlib import Path

from cstar.applications.core import RunnerResult
from cstar.applications.flux_correction.blueprint import (
    APP_NAME,
    FluxCorrectionBlueprint,
)
from cstar.applications.flux_correction.tool import logger as tool_logger
from cstar.applications.flux_correction.tool.cli import build_parser
from cstar.applications.flux_correction.tool.cli import run as run_tool
from cstar.applications.ucla_roms.models import UclaRomsBlueprint
from cstar.applications.ucla_roms.transforms import OFFLINE_SWFLX_STREAMS
from cstar.base.exceptions import CstarError
from cstar.entrypoint.runner import BlueprintRunner
from cstar.execution.file_system import JobFileSystemManager, is_remote_resource
from cstar.execution.handler import ExecutionStatus
from cstar.orchestration.serialization import load_blueprint
from cstar.roms.input_dataset import FLUX_CORRECTION_FILENAME
from cstar.roms.namelist import (
    OFFLINE_SWFLX_VARIABLE,
    is_offline,
    offline_settings_of,
    offline_settings_problems,
)
from cstar.roms.simulation import ROMSSimulation

if t.TYPE_CHECKING:
    from collections.abc import Callable

    from cstar.orchestration.models import Dataset
    from cstar.roms.namelist import RomsNamelistBase, RomsNamelistV0_18_0

CHECK_TOLERANCE_M: t.Final[float] = 1e-10
"""The largest deviation (m) between the free surface the offline driver carries with
the file and the saved one that the step accepts when `FluxCorrectionBlueprint.check`
is set. The step's own gate: the tool only reports the deviation."""

NAMELIST_NAME: t.Final[str] = "flux_correction.nml"
"""The namelist the correction was made for, written to the step's ``work`` directory."""


def _local_files(dataset: "Dataset | None", what: str) -> list[Path]:
    """List the files of a blueprint dataset, which the tool reads from disk.

    Parameters
    ----------
    dataset : Dataset | None
        The dataset; none lists no file.
    what : str
        What the dataset holds, for messages.

    Returns
    -------
    list[Path]

    Raises
    ------
    CstarError
        If a file is remote, partitioned or missing.
    """
    files: list[Path] = []
    for resource in dataset.data if dataset is not None else ():
        location = str(resource.location)
        if is_remote_resource(location) or resource.partitioned:
            raise CstarError(
                f"The flux correction reads the {what} from local, whole files, but "
                f"{location} is {'partitioned' if resource.partitioned else 'remote'}: "
                "download or join it and name the local file in the offline blueprint."
            )
        if not (path := Path(location)).is_file():
            raise CstarError(f"The {what} file {path} does not exist.")
        files.append(path)
    return files


def _is_swflx_file(path: Path) -> bool:
    """Whether `path` is named like a surface-flux stream, which holds the saved swflx."""
    return any(
        re.match(file_class.PATTERN, path.name)
        for file_class, _ in OFFLINE_SWFLX_STREAMS.values()
    )


def _namelist_problems(nml: "RomsNamelistBase") -> list[str]:
    """Name what in the offline namelist the correction cannot be made for.

    The driver stops on these once the correction is on, so they are refused here,
    before the time is spent making a file the offline step would refuse.

    Parameters
    ----------
    nml : RomsNamelistBase
        The offline step's composed namelist.

    Returns
    -------
    list[str]
        One message per problem, each saying what to change; empty when none.
    """
    group = offline_settings_of(nml)
    if group is None or not is_offline(nml):
        return [
            "the namelist is not an offline run: set offline_settings.offline = true "
            "in the offline step's namelist_overrides"
        ]
    # the offline blueprint has no correction yet: ask as if it were on
    with_correction = group.model_copy(update={"offline_flux_cor": True})
    return offline_settings_problems(
        with_correction, t.cast("RomsNamelistV0_18_0", nml)
    )


class _Forward(logging.Handler):
    """Hand each line the tool logs to a function, as the step's log takes it."""

    def __init__(self, sink: "Callable[[str], None]") -> None:
        super().__init__()
        self._sink = sink

    @t.override
    def emit(self, record: logging.LogRecord) -> None:
        self._sink(record.getMessage())


def correction_arguments(
    offline: UclaRomsBlueprint,
    start: datetime | None,
    nml: "RomsNamelistBase",
    namelist_file: Path,
    out: Path,
    *,
    check: bool,
) -> list[str]:
    """Build the command-line arguments of the tool for an offline run.

    Only what the namelist file does not say is given as an argument; the time
    step, the flux source and the open sides come from the file, and the tool
    stops if they disagree with each other.

    Parameters
    ----------
    offline : UclaRomsBlueprint
        The offline run's final blueprint, without the correction.
    start : datetime | None
        The model time ROMS starts from; none if the blueprint sets no start.
    nml : RomsNamelistBase
        The composed namelist, with the run length (`ntimes`) set.
    namelist_file : Path
        The file `nml` was written to.
    out : Path
        The correction file to write.
    check : bool
        Whether to replay the driver with the written file.

    Returns
    -------
    list[str]

    Raises
    ------
    CstarError
        If the offline run is not one a correction can be made for, or a file
        it names cannot be read by the tool.
    """
    if problems := _namelist_problems(nml):
        raise CstarError(
            "The offline run cannot read a flux correction: "
            + "; ".join(problems)
            + ". Set these in the offline step's blueprint_overrides."
        )
    group = offline_settings_of(nml)
    assert group is not None  # `_namelist_problems` refused otherwise

    grid = _local_files(offline.grid, "grid")
    physics = _local_files(offline.forcing.offline_physics, "saved physics")
    swflx = [path for path in physics if _is_swflx_file(path)]
    physics = [path for path in physics if path not in swflx]
    if not physics:
        raise CstarError(
            "The offline blueprint lists no saved physics files (the history or "
            "average output of the online run) in forcing.offline_physics."
        )
    if group.offline_read_swflx and not swflx:
        raise CstarError(
            f"The offline run reads the saved {OFFLINE_SWFLX_VARIABLE} "
            "(offline_read_swflx = true), but its offline-physics-from directive "
            "lists no surface-flux files: add `swflx: history` or `swflx: average`."
        )
    # a river file the run does not read is not subtracted: the tool is told none
    reads_river = nml.river_frc_settings.river_source
    rivers = _local_files(offline.forcing.river, "river") if reads_river else []
    if len(rivers) > 1:
        raise CstarError(
            f"The offline blueprint lists {len(rivers)} river files; the correction "
            "reads one. List the one the run reads in forcing.river."
        )
    if reads_river and not rivers:
        raise CstarError(
            "The namelist sets river_frc_settings.river_source = true but the "
            "offline blueprint lists no forcing.river file, so the correction "
            "would leave the river volume in the mismatch it removes. List the "
            "river file, or set river_source = false."
        )

    if start is None:
        raise CstarError("The offline blueprint sets no runtime_params.start_date.")
    end = start + timedelta(seconds=nml.time_stepping.ntimes * nml.time_stepping.dt)
    year, month, day = nml.reference_date
    epoch = datetime(year, month, day)

    argv = ["--grid", str(grid[0])]
    for path in physics:
        argv += ["--phys", str(path)]
    if group.offline_read_swflx:
        argv += ["--swflx", OFFLINE_SWFLX_VARIABLE]
        for path in swflx:
            argv += ["--swflx-from", str(path)]
    else:
        argv += ["--swflx", "none"]
    argv += [
        "--time-name",
        group.offline_time_name,
        "--river",
        str(rivers[0]) if rivers else "none",
        "--start",
        repr((start - epoch).total_seconds()),
        "--end",
        repr((end - epoch).total_seconds()),
        "--namelist",
        str(namelist_file),
        "--out",
        str(out),
    ]
    if check:
        argv.append("--check")
    return argv


def make_correction(
    blueprint: FluxCorrectionBlueprint, log: "Callable[[str], None]"
) -> dict[str, t.Any]:
    """Write the correction file of the offline run `blueprint` names.

    Parameters
    ----------
    blueprint : FluxCorrectionBlueprint
        The step's blueprint.
    log : Callable[[str], None]
        Where the tool's log lines go.

    Returns
    -------
    dict[str, t.Any]
        The statistics the tool writes to ``flux_correction.json``.

    Raises
    ------
    CstarError
        If the offline blueprint is not set, is not an offline run, or the
        written file fails the check.
    """
    if not blueprint.offline_blueprint:
        raise CstarError(
            "The flux_correction blueprint has no offline_blueprint. In a workplan, "
            "give the step `directives: {offline-settings-from: {step: <offline "
            "step>}}`; otherwise set offline_blueprint to the offline run's blueprint."
        )
    offline_path = Path(blueprint.offline_blueprint)
    if not offline_path.is_file():
        raise CstarError(f"offline_blueprint {offline_path} does not exist.")
    offline = load_blueprint(offline_path, UclaRomsBlueprint)
    if offline.forcing.offline_physics is None:
        raise CstarError(
            f"The offline blueprint {offline_path} has no forcing.offline_physics: "
            "it is not an offline run. Add the offline-physics-from directive to "
            "the offline step."
        )

    fs = JobFileSystemManager(blueprint.effective_working_dir)
    fs.run_dir.mkdir(parents=True, exist_ok=True)
    fs.output_dir.mkdir(parents=True, exist_ok=True)

    # staged under this step, not the offline step's directory
    staged = ROMSSimulation.stage_namelist(offline, fs.root_dir)
    nml = staged.namelist
    namelist_file = fs.run_dir / NAMELIST_NAME
    out = fs.output_dir / FLUX_CORRECTION_FILENAME

    argv = correction_arguments(
        offline, staged.roms_start, nml, namelist_file, out, check=blueprint.check
    )
    nml.write(namelist_file)
    forward = _Forward(log)
    tool_logger.addHandler(forward)
    try:
        stats = run_tool(build_parser().parse_args(argv))
    finally:
        tool_logger.removeHandler(forward)

    if blueprint.check and (deviation := stats["check"]["dz_all"]) > CHECK_TOLERANCE_M:
        raise CstarError(
            f"The offline driver, replayed with {out}, carries a free surface that "
            f"differs from the saved one by {deviation:.3e} m, more than "
            f"{CHECK_TOLERANCE_M:g} m. The file is kept for inspection; its "
            "per-interval statistics are in flux_correction.json."
        )
    return stats


class FluxCorrectionRunner(BlueprintRunner[FluxCorrectionBlueprint]):
    """Worker class that builds the flux correction of an offline run."""

    application: str = APP_NAME
    """The application identifier."""

    @t.override
    async def run(self) -> RunnerResult[FluxCorrectionBlueprint]:
        """Write ``output/flux_correction.nc`` for the offline run.

        Returns
        -------
        RunnerResult
            The result of the blueprint processing.
        """
        self.log.info(f"Running the flux correction for {self.blueprint.name}")
        make_correction(self.blueprint, self.log.info)
        self.add_state(ExecutionStatus.COMPLETED)
        return self.result
