"""Call carbonate-process-model through its C-Star interface, in a child process.

The model's `carbonate_process_model.blueprint` module offers C-Star, from
`API_VERSION` 1:

- ``check_blueprint(blueprint, folder) -> list[str]``: every problem that would
  stop a run of the blueprint, without stepping the model or writing a file;
- ``simulate(blueprint, folder) -> xarray.Dataset``: the run's results, with units.

`run_driver` starts the child process (`driver.py`) that calls them; it is the one
place this application crosses into the model.
"""

import json
import logging
import subprocess
import sys
import tempfile
import typing as t
from collections import deque
from collections.abc import Mapping, Sequence
from pathlib import Path

from cstar.applications.carbonate_process_model.blueprint import (
    CarbonateProcessModelBlueprint,
)
from cstar.applications.carbonate_process_model.fetch import model_source
from cstar.applications.carbonate_process_model.file_system import (
    CarbonateFileSystemManager,
)
from cstar.base.exceptions import CstarError
from cstar.base.log import get_logger

if t.TYPE_CHECKING:
    from cstar.orchestration.models import CodeRepository

MODEL_API_VERSION: t.Final[int] = 1
"""The version of the model's C-Star interface this application calls."""

DRIVER: t.Final[Path] = Path(__file__).with_name("driver.py")
"""The script the child process runs."""

OUTPUT_TAIL_LINES: t.Final[int] = 20
"""How many of a failed child's last lines of output its error carries."""

BASELINE_CHECK_LABEL: t.Final[str] = (
    "the baseline (the blueprint with its doses removed)"
)
"""What prefixes the model's problems with the no-dose baseline of a blueprint."""

log = get_logger(__name__)


def model_folder(blueprint: CarbonateProcessModelBlueprint) -> Path:
    """Return the directory the model resolves the blueprint's relative paths from.

    The step's `work` directory, where the run writes the blueprint as the model
    reads it (`model_blueprint.yaml`). A `location` in a blueprint file is made
    absolute when C-Star loads the file, so this matters only for a relative path
    that reaches the model otherwise, such as one in an inline workplan step. Such
    a path can resolve differently at check and at run: a workplan check sees the
    blueprint before the step's `working_dir` is set, so it passes C-Star's
    default run directory, and the run passes the step's own.

    Parameters
    ----------
    blueprint : CarbonateProcessModelBlueprint

    Returns
    -------
    Path
    """
    return CarbonateFileSystemManager(blueprint.effective_working_dir).run_dir


def driver_request(
    src: Path,
    blueprint: CarbonateProcessModelBlueprint,
    runs: Sequence[Mapping[str, t.Any]] = (),
) -> dict[str, t.Any]:
    """Build the request the driver answers (see `driver.py`).

    The request checks the blueprint and, when `baseline` is set, its no-dose
    baseline too, so a baseline the model refuses stops a check and a run before
    anything is simulated.

    Parameters
    ----------
    src : Path
        The model's `src` directory.
    blueprint : CarbonateProcessModelBlueprint
        The blueprint to check.
    runs : Sequence[Mapping[str, Any]]
        What to run once the check passes; none for a check alone.

    Returns
    -------
    dict[str, Any]
        A JSON-able request.
    """
    return {
        "src": str(src),
        "api_version": MODEL_API_VERSION,
        "folder": str(model_folder(blueprint)),
        "blueprint": blueprint.model_mapping(),
        "checks": baseline_checks(blueprint),
        "runs": [dict(run) for run in runs],
    }


def baseline_checks(
    blueprint: CarbonateProcessModelBlueprint,
) -> list[dict[str, t.Any]]:
    """Name the blueprints a check covers besides the blueprint itself.

    Parameters
    ----------
    blueprint : CarbonateProcessModelBlueprint

    Returns
    -------
    list[dict[str, Any]]
        The no-dose baseline, labeled, when `baseline` is set; otherwise none.
    """
    if not blueprint.baseline:
        return []
    return [
        {
            "label": BASELINE_CHECK_LABEL,
            "blueprint": blueprint.model_mapping(doses=False),
        }
    ]


def run_driver(
    request: Mapping[str, t.Any], *, level: int = logging.DEBUG
) -> dict[str, t.Any]:
    """Answer a request in a child process of this interpreter.

    The child's output (the model's prints and warnings) is logged line by line as
    it comes, so a long run shows its progress.

    Parameters
    ----------
    request : Mapping[str, Any]
        See `driver_request`.
    level : int
        The level the child's output is logged at.

    Returns
    -------
    dict[str, Any]
        The driver's result.

    Raises
    ------
    CstarError
        If the child fails, with the end of its output.
    """
    with tempfile.TemporaryDirectory(prefix="cstar-carbonate-") as tmp:
        request_path = Path(tmp) / "request.json"
        result_path = Path(tmp) / "result.json"
        request_path.write_text(json.dumps(request))
        tail: deque[str] = deque(maxlen=OUTPUT_TAIL_LINES)
        # unbuffered, so what the model prints reaches the log as it prints it
        proc = subprocess.Popen(
            [
                sys.executable,
                "-P",
                "-u",
                str(DRIVER),
                str(request_path),
                str(result_path),
            ],
            stdout=subprocess.PIPE,
            stderr=subprocess.STDOUT,
            text=True,
        )
        try:
            for line in proc.stdout or ():
                tail.append(line.rstrip())
                log.log(level, f"carbonate-process-model: {tail[-1]}")
            proc.wait()
        except BaseException:
            # an interrupted step must not leave the model writing into its output
            proc.kill()
            proc.wait()
            raise
        finally:
            if proc.stdout is not None:
                proc.stdout.close()
        if proc.returncode != 0 or not result_path.is_file():
            output = "\n".join(tail) or "no output"
            msg = (
                f"carbonate-process-model failed (exit code {proc.returncode}):\n"
                f"{output}"
            )
            raise CstarError(msg)
        return t.cast("dict[str, t.Any]", json.loads(result_path.read_text()))


def result_problems(result: Mapping[str, t.Any], code: "CodeRepository") -> list[str]:
    """Read the problems in a driver's result.

    Parameters
    ----------
    result : Mapping[str, Any]
        What `run_driver` returned.
    code : CodeRepository
        The model commit, for the messages.

    Returns
    -------
    list[str]
        A model that does not import, an interface version this application does
        not call, or the model's own problems with the blueprint; empty when none.
    """
    if error := result.get("import_error"):
        return [
            f"carbonate-process-model commit {code.commit} does not import in this "
            f"environment: {error}"
        ]
    version = result.get("api_version")
    if version is None:
        return [
            f"carbonate-process-model commit {code.commit} has no API_VERSION, so it "
            "predates the check and run functions C-Star calls. Pin a commit whose "
            f"carbonate_process_model.blueprint has API_VERSION = {MODEL_API_VERSION}."
        ]
    if version != MODEL_API_VERSION:
        return [
            f"carbonate-process-model commit {code.commit} has API_VERSION {version}, "
            f"and this cstar-ocean calls API_VERSION {MODEL_API_VERSION}. Pin a commit "
            f"with API_VERSION = {MODEL_API_VERSION}, or use a cstar-ocean release "
            f"that calls {version}."
        ]
    return [str(problem) for problem in result.get("problems", [])]


def model_problems(blueprint: CarbonateProcessModelBlueprint) -> list[str]:
    """Check a blueprint with the model at its pinned commit, without running it.

    The commit is fetched into C-Star's cache if it is not there yet.

    Parameters
    ----------
    blueprint : CarbonateProcessModelBlueprint

    Returns
    -------
    list[str]
        Why the blueprint cannot run; empty when it can.
    """
    try:
        src = model_source(blueprint.code)
        result = run_driver(driver_request(src, blueprint))
    except CstarError as ex:
        return [str(ex)]
    return result_problems(result, blueprint.code)
