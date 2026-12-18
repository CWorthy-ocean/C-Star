"""Check a run with an ocean-metrics suite, as a workplan step (experimental).

The application runs an `ocean-metrics <https://github.com/CWorthy-ocean/ocean-metrics>`_
check suite on a run's output or inputs, writes its report to ``<working_dir>/output``,
and reports what the suite found. ocean-metrics is an optional dependency: install it
into the environment the step runs in (``pip install ocean-metrics``, or C-Star's
``ocean-metrics`` extra).

The application is experimental: its blueprint fields and behavior may change in any
release without a deprecation period, and every check, submit and run warns so. A
breaking change bumps the schema's major version with no ``SchemaAdapter``, so a
blueprint of the older major is refused with the steps to update it by hand rather than
migrated.

A blueprint names a shipped suite template and the files it reads, or a suite file of
its own::

    application: ocean_metrics
    name: check-03
    description: Mid-run check of segment 3.
    suite: mid-run-check
    outputs:
      segment-03:
        location: "{{output_dir: segment-03}}"
    grid:
      location: input/domain_grid.nc
    gate: true

- ``suite: mid-run-check`` reads the restarts of each ``outputs`` source, in mapping
  order. A step's ``output`` directory reads the restart files the step's record lists
  in it; a directory without such a record is searched recursively, and a file is taken
  as it is. ``outputs`` and ``grid`` come together; a workplan step may leave both to
  an ``outputs-from`` directive (below). ``cstar blueprint check``, ``cstar workplan
  check`` and ``submit`` refuse a step with neither and no directive, and so does the
  step when it starts.
- ``suite: input-check`` reads the input files in the ``inputs`` directory. ``grid`` is
  required.
- ``suite_file`` is a suite of the user's own (``final-report``, ``model-comparison``,
  or one with the project's own ``check:`` pages). It is copied to ``work/suite.yaml``
  (without its comments), and the copy gets the step's keys; the file itself is not
  changed. Its relative ``catalog_search_paths`` stay relative to the file, but
  ocean-metrics reads other relative paths from the step's working directory, so give
  those absolute. Its ``refresh:`` block names the files it reads, unless the
  blueprint gives ``outputs`` and ``grid``: then the suite must have one ``refresh:``
  source, which reads the restarts of every ``outputs`` source, as ``mid-run-check``
  does, on that grid. The source's reference and the catalog the refresh writes go
  under ``output/``, so the suite need not name the run's paths. Its other settings,
  such as the source's ``subchunk`` and the dates under ``defaults:``, stay as the file
  has them. ``inputs`` is not given with a suite file.
- ``streams`` lets a suite file read other output than restarts, such as the daily
  means of ``output_avg.*.nc``. It maps each ``refresh:`` source of the suite to the
  ROMS output stream (``avg``, ``bgc_avg``, ``cdr``, ``rst``, ...) that source reads
  from every ``outputs`` source, so the suite's sources must be named exactly as
  ``streams`` names them. A step's ``output`` directory reads the files of that
  stream the step's record lists in it, and a directory without such a record is
  searched (not recursively) for them. ``streams`` needs ``outputs`` and ``grid``,
  written out or filled by an ``outputs-from`` directive::

      suite_file: {location: /path/to/averages-check.yaml}
      streams: {physics_avg: avg, bgc_avg: bgc_avg, cdr_avg: cdr}

Every form also takes ``limits`` (a limits file, read by ocean-metrics releases that
judge findings against limits), ``catalogs`` (observation catalog directories),
``check_paths`` (directories of project check modules, put on ``sys.path`` while the
suite runs and listed in the step record) and ``context`` (named paths written into the
suite's ``defaults:``, so its pages can refer to them as ``{name}``).

``outputs``, ``catalogs``, ``check_paths`` and ``context`` are mappings keyed by a
label of one's choosing (for ``outputs``, the segment's step name reads best), not
lists, so that an inline workplan step can set them through its
``blueprint_overrides``, which do not accept a top-level list of mappings.

In a workplan, a check step can name the segments it reads instead of spelling paths:
the ``outputs-from`` directive, ``steps: [segment-02]``, fills ``outputs`` with each
named step's ``output`` directory, in the order given, and ``grid`` with the grid the
first named step ran on, read from that step's record. The step's blueprint then sets
neither (a step with neither, and no directive, is refused when the workplan is
checked); this suits segments whose blueprints a Forge step writes, so that the grid is
not known when the workplan is submitted.

The suite is written to ``work/suite.yaml``: a template by ocean-metrics' own
``ocean-metrics-suite new``, then the step's cache, catalogs, context and limits are set
in it. The report, its figures, metrics, manifest and log land in
``output/<suite name>/``.

How the step ends:

- A suite that cannot be written, or a run that raises, fails the step.
- Pages that do not draw complete the step with a warning naming them.
- With ``gate: true``, a ``stop`` verdict fails the step, so the steps that depend on
  it are cancelled. To go on, change the limits file or set ``gate: false``, and
  resubmit the run. Other findings are logged and complete the step; a check that
  could not be evaluated is never a pass. ``cstar workplan check`` refuses
  ``gate: true`` while the installed ocean-metrics reports no verdict.
"""

import contextlib
import dataclasses
import glob
import importlib
import importlib.util
import io
import sys
import typing as t
from collections.abc import Callable, Iterator, Mapping, Sequence
from pathlib import Path

import yaml
from pydantic import Field, StringConstraints, ValidationError, model_validator

from cstar.applications.core import (
    ApplicationDefinition,
    ArtifactKind,
    ArtifactSpec,
    RunnerResult,
    get_application,
    register_application,
)
from cstar.base.application_names import canonical_application
from cstar.base.exceptions import CstarError, CstarExpectationFailed
from cstar.base.log import get_logger
from cstar.base.utils import cpus_available
from cstar.entrypoint.runner import BlueprintRunner
from cstar.execution.file_system import JobFileSystemManager, is_remote_resource
from cstar.execution.handler import ExecutionStatus
from cstar.orchestration.manifest import (
    Product,
    read_step_record,
    recorded_files_in,
    require_recorded_files,
)
from cstar.orchestration.models import (
    Blueprint,
    ComputeNeeds,
    PathLocation,
    RequiredString,
    StepRef,
)
from cstar.orchestration.orchestration import LiveStep
from cstar.orchestration.serialization import load_blueprint
from cstar.orchestration.transforms import (
    DirectiveConfig,
    OverrideDirective,
    OverrideTransform,
    lookup_step,
)
from cstar.roms.outputs import OUTPUT_FILE_PATTERN, RestartFile

if t.TYPE_CHECKING:
    from types import ModuleType

APP_NAME: t.Final[str] = "ocean_metrics"
"""The unique identifier for the ocean-metrics application type."""
_APP_NAME_LONG: t.Final[str] = "ocean-metrics checks (experimental)"
"""The long-form application name."""

PACKAGE: t.Final[str] = "ocean_metrics"
"""The import name of the ocean-metrics package."""

MISSING_PACKAGE_MESSAGE: t.Final[str] = (
    "The ocean_metrics application needs the ocean-metrics package, which is not "
    "installed in this environment. Install it with `pip install ocean-metrics`, "
    "or install C-Star with its extra, `pip install 'cstar-ocean[ocean-metrics]'`."
)
"""How a run or a check that cannot import ocean-metrics says what to do."""

EXPERIMENTAL_MESSAGE: t.Final[str] = (
    "The ocean_metrics application is experimental and may change or be removed "
    "without notice."
)
"""What every check, submit and run of the application warns."""

NO_RESTARTS_MESSAGE: t.Final[str] = (
    "suite 'mid-run-check' has no restarts to check: set `outputs` and `grid`, or "
    "add an `outputs-from` directive"
)
"""What a `mid-run-check` that starts with no `outputs` says."""

NO_OUTPUTS_FOR_STREAMS_MESSAGE: t.Final[str] = (
    "streams fills the suite's refresh: sources from outputs: set `outputs` and "
    "`grid`, or add an `outputs-from` directive"
)
"""What a suite file with `streams` that starts with no `outputs` says."""

ROMS_APPLICATIONS: t.Final[frozenset[str]] = frozenset({"ucla_roms", "ucla_roms_gpu"})
"""The applications whose steps write ROMS restarts on a `grid` dataset, which the
`outputs-from` directive reads."""

MID_RUN_CHECK: t.Final = "mid-run-check"
"""The template that checks a run's restarts."""
INPUT_CHECK: t.Final = "input-check"
"""The template that checks a run's input files."""
SuiteTemplate: t.TypeAlias = t.Literal["mid-run-check", "input-check"]
"""The templates C-Star writes a suite from with ``ocean-metrics-suite new``."""

DEFAULT_CPUS: t.Final[int] = 16
"""The CPUs a check asks for; a workplan step's ``compute_overrides`` change it."""

SUITE_FILENAME: t.Final[str] = "suite.yaml"
"""The suite the step runs, written to its `work` directory."""
CACHE_DIRNAME: t.Final[str] = "cache"
"""The directory under the step's `work` directory that holds ocean-metrics' cache."""
CATALOG_DIRNAME: t.Final[str] = "catalogs"
"""The directory under the step's `output` directory that holds the suite's own catalog."""
REFS_DIRNAME: t.Final[str] = "refs"
"""The directory under the step's `output` directory that holds a source's reference,
where ``ocean-metrics-suite new`` puts a template's."""
CHECKS_FILENAME: t.Final[str] = "checks.json"
"""The file of check records ocean-metrics writes beside its report."""

# What C-Star reads of ocean-metrics' verdict: a `checks` list on `SuiteResult`, each
# record with a `level`, which ocean-metrics 0.1.1 does not have yet. The names are
# provisional until a release has them; `judge` is the one place that reads them.
CHECKS_FIELD: t.Final[str] = "checks"
"""The `SuiteResult` field holding the check records."""
PASSING_LEVELS: t.Final[frozenset[str]] = frozenset({"pass", "info"})
"""The levels of a check record that need no attention."""
REPORT_LEVEL: t.Final[str] = "report"
"""The level of a finding a person should look at."""
STOP_LEVEL: t.Final[str] = "stop"
"""The level of a finding that stops the chain when the step gates."""
UNEVALUATED: t.Final[str] = "could not evaluate"
"""How a record whose level is none of the above is reported: never a pass."""
LIMITS_KEY: t.Final[str] = "limits"
"""The suite key naming a limits file."""

_DRAWING_CODES: t.Final[Mapping[int, str]] = {
    1: "no page drew",
    3: "some pages were skipped or flagged",
    4: "a page failed to draw",
}
"""What `SuiteResult.exit_code` says about drawing, for the codes that are not clean."""

_SUITE_INPUTS: t.Final[Mapping[str, frozenset[str]]] = {
    MID_RUN_CHECK: frozenset({"outputs", "grid"}),
    INPUT_CHECK: frozenset({"inputs", "grid"}),
}
"""The blueprint fields naming files that each template reads."""
_SUITE_FILE_INPUTS: t.Final[frozenset[str]] = frozenset({"outputs", "grid"})
"""The blueprint fields naming files that a suite file takes together, or not at all,
to fill its one `refresh:` source. A template that reads these fields takes them the
same way, so that an `outputs-from` directive can fill them."""
_INPUT_FIELDS: t.Final[tuple[str, ...]] = ("outputs", "inputs", "grid")
"""The blueprint fields naming the files a template reads."""

ContextName: t.TypeAlias = t.Annotated[
    str, StringConstraints(pattern=r"^[A-Za-z_][A-Za-z0-9_]*$")
]
"""A name a suite's pages can refer to as ``{name}``."""
StreamName: t.TypeAlias = t.Annotated[
    str, StringConstraints(pattern=r"^[A-Za-z0-9_]+$")
]
"""A ROMS output stream: the ``avg`` of ``output_avg.<timestamp>.nc``."""

log = get_logger(__name__)


class OceanMetricsBlueprint(Blueprint):
    """An experimental blueprint for checking a run with an ocean-metrics suite."""

    application: str = APP_NAME
    """The application identifier."""
    schema_version: str = "1.0.0"
    """The current schema version for this blueprint."""
    suite: SuiteTemplate | None = Field(default=None)
    """The shipped template to write the suite from; give this or `suite_file`."""
    suite_file: PathLocation | None = Field(default=None)
    """A suite of one's own; give this or `suite`. Its `refresh:` block names the
    files it reads, unless `outputs` and `grid` fill its one source, or its sources
    named in `streams`."""
    streams: dict[RequiredString, StreamName] = Field(default_factory=dict)
    """For a `suite_file` read from `outputs`: the ROMS output stream each of its
    `refresh:` sources reads from every `outputs` source, by source name: ``avg``,
    ``bgc_avg``, ``cdr``, ``rst``, ``his`` and so on. The suite's sources must be
    named exactly as the keys are. Without `streams`, the suite's one source reads
    the restarts."""
    outputs: dict[RequiredString, PathLocation] = Field(default_factory=dict)
    """For `mid-run-check`, or a `suite_file` whose `refresh:` sources are filled from
    them (one source, or the sources named in `streams`): the sources of the output
    to check, by label (the segment's step name reads best), in mapping order,
    typically one ``{{output_dir: <segment>}}`` per segment. Without `streams` the
    files are the restarts. A step's `output` directory reads the files the step
    recorded; for restarts, any other directory is searched recursively, and a file is
    taken as it is."""
    inputs: PathLocation | None = Field(default=None)
    """For `input-check`: the directory holding the run's input files."""
    grid: PathLocation | None = Field(default=None)
    """The domain's ROMS grid file: for a template, and for a `suite_file` together
    with `outputs`, on which every `refresh:` source it fills reads."""
    limits: PathLocation | None = Field(default=None)
    """A limits file the suite judges its findings against; needs an ocean-metrics
    release that reads one."""
    catalogs: dict[RequiredString, PathLocation] = Field(default_factory=dict)
    """Directories of observation catalogs the suite's pages read, by label, searched
    in mapping order."""
    check_paths: dict[RequiredString, PathLocation] = Field(default_factory=dict)
    """Directories of project check modules, by label, put first on `sys.path` in
    mapping order while the suite runs."""
    context: dict[ContextName, PathLocation] = Field(default_factory=dict)
    """Named paths written into the suite's `defaults:`, so its pages and checks can
    refer to them as ``{name}``."""
    gate: bool = Field(default=False)
    """Whether a `stop` verdict fails the step, cancelling the steps that depend on it."""

    @model_validator(mode="after")
    def _one_suite_and_its_inputs(self) -> "OceanMetricsBlueprint":
        """Require one suite, given with the files it reads and no others."""
        if self.suite is not None and self.suite_file is not None:
            msg = "give `suite` or `suite_file`, not both"
            raise ValueError(msg)
        if self.suite is None and self.suite_file is None:
            names = ", ".join(repr(name) for name in _SUITE_INPUTS)
            msg = f"give `suite` (one of {names}) or `suite_file`"
            raise ValueError(msg)

        reads = _SUITE_INPUTS[self.suite] if self.suite else _SUITE_FILE_INPUTS
        together = reads == _SUITE_FILE_INPUTS
        needed = frozenset() if together else reads
        given = {name for name in _INPUT_FIELDS if getattr(self, name)}
        form = f"suite {self.suite!r}" if self.suite else "a suite_file"
        problems: list[str] = []
        if missing := sorted(needed - given):
            problems.append(f"{form} needs {' and '.join(missing)}")
        if extra := sorted(given - reads):
            what = (
                "takes only outputs and grid, which fill its one refresh: source"
                if self.suite_file
                else "does not read them"
            )
            problems.append(f"{form} {what}; remove {' and '.join(extra)}")
        pair = given & _SUITE_FILE_INPUTS
        if together and pair and pair != _SUITE_FILE_INPUTS:
            (absent,) = _SUITE_FILE_INPUTS - pair
            fills = ", to fill its one refresh: source" if self.suite_file else ""
            problems.append(
                f"{form} takes outputs and grid together{fills}; add {absent}"
            )
        if self.streams and self.suite_file is None:
            problems.append(
                "streams names the refresh: sources of a suite_file; remove streams"
            )
        if problems:
            raise ValueError("; ".join(problems))
        return self

    @property
    def compute_needs(self) -> ComputeNeeds:
        """One process on one node, given `DEFAULT_CPUS` CPUs for dask's threads."""
        return ComputeNeeds(tasks=DEFAULT_CPUS, single_node=True)


@dataclasses.dataclass(frozen=True)
class SuiteOutcome:
    """How a suite's result ends the step."""

    failed: bool = False
    """Whether the step fails."""
    errors: tuple[str, ...] = ()
    """Why it fails; empty when it completes."""
    warnings: tuple[str, ...] = ()
    """What the step logs without failing."""


def _record_field(record: t.Any, name: str) -> t.Any:
    """Read a field of a check record, held as a mapping or as attributes."""
    if isinstance(record, Mapping):
        return record.get(name)
    return getattr(record, name, None)


def _describe(record: t.Any, label: str) -> str:
    """Describe one finding of a check record for a message."""
    ident = _record_field(record, "id")
    message = _record_field(record, "message")
    if ident is None and message is None:
        return f"{label}: {record}"
    return f"{label}: {ident or '?'}: {message or ''}".rstrip(": ")


def _drawing_warnings(result: t.Any) -> list[str]:
    """Describe what went wrong with drawing the suite's pages, if anything."""
    code = int(result.exit_code)
    if code == 0:
        return []
    meaning = _DRAWING_CODES.get(code, "drawing problems")
    lines = [f"ocean-metrics exit code {code}: {meaning}"]
    lines.extend(
        f"page {getattr(problem, 'title', '?')!r} {getattr(problem, 'kind', '?')}: "
        f"{getattr(problem, 'reason', '')}"
        for problem in result.problems
    )
    return lines


def judge(result: t.Any, *, gate: bool) -> SuiteOutcome:
    """Decide how a suite's result ends the step.

    Drawing problems (pages skipped or failed, nothing drawn) complete the step with
    warnings. When the result carries check records, a `stop` finding fails the step
    if it gates and is logged otherwise; `report` findings and records that could
    not be evaluated are logged. A result without check records (an ocean-metrics
    release without a verdict) cannot stop a gating step, which is logged.

    Parameters
    ----------
    result : ocean_metrics.suites.run.SuiteResult
        What `run_suite` returned.
    gate : bool
        Whether a `stop` verdict fails the step.

    Returns
    -------
    SuiteOutcome
    """
    warnings = _drawing_warnings(result)
    checks = getattr(result, CHECKS_FIELD, None)
    if checks is None:
        if gate:
            warnings.append(
                "gate: true has no effect: the installed ocean-metrics reports no "
                "verdict, so this check cannot stop the run"
            )
        return SuiteOutcome(warnings=tuple(warnings))

    stops: list[str] = []
    findings: list[str] = []
    for record in checks:
        level = _record_field(record, "level")
        level = getattr(level, "value", level)  # an enum member reads as its value
        if level in PASSING_LEVELS:
            continue
        if level == STOP_LEVEL:
            stops.append(_describe(record, STOP_LEVEL))
        elif level == REPORT_LEVEL:
            findings.append(_describe(record, REPORT_LEVEL))
        else:
            findings.append(_describe(record, UNEVALUATED))

    if gate and stops:
        errors = (
            f"The check found {len(stops)} stop-level problem(s), and the step gates "
            "the run, so the steps that depend on it are cancelled. To go on, change "
            "the limits file or set `gate: false`, and resubmit the run.",
            *stops,
        )
        return SuiteOutcome(failed=True, errors=errors, warnings=(*warnings, *findings))
    return SuiteOutcome(warnings=(*warnings, *stops, *findings))


def ocean_metrics_installed() -> bool:
    """Whether ocean-metrics can be found, without importing it.

    Returns
    -------
    bool
    """
    try:
        return importlib.util.find_spec(PACKAGE) is not None
    except (ImportError, ValueError):
        return False


def _has_field(cls: type, name: str) -> bool:
    """Whether a class of ocean-metrics declares a field: a dataclass or pydantic
    field, or a property. Never raises, whatever the class's kind.
    """
    return (
        name in getattr(cls, "__dataclass_fields__", {})
        or name in getattr(cls, "model_fields", {})
        or isinstance(getattr(cls, name, None), property)
    )


@dataclasses.dataclass(frozen=True)
class _OceanMetrics:
    """The modules of ocean-metrics the application calls."""

    new: "ModuleType"
    """`ocean_metrics.suites.new`, which writes a suite from a template."""
    run: "ModuleType"
    """`ocean_metrics.suites.run`, which runs a suite."""
    config: "ModuleType"
    """`ocean_metrics.config`, which holds `SuiteConfig`."""

    @property
    def reads_limits(self) -> bool:
        """Whether a suite can name a limits file."""
        return _has_field(self.config.SuiteConfig, LIMITS_KEY)

    @property
    def gives_verdict(self) -> bool:
        """Whether `run_suite` returns check records."""
        return _has_field(self.run.SuiteResult, CHECKS_FIELD)


def _import_ocean_metrics() -> _OceanMetrics:
    """Import the parts of ocean-metrics the application calls.

    Returns
    -------
    _OceanMetrics

    Raises
    ------
    CstarError
        If ocean-metrics is not installed or does not import.
    """
    if not ocean_metrics_installed():
        raise CstarError(MISSING_PACKAGE_MESSAGE)
    try:
        return _OceanMetrics(
            new=importlib.import_module(f"{PACKAGE}.suites.new"),
            run=importlib.import_module(f"{PACKAGE}.suites.run"),
            config=importlib.import_module(f"{PACKAGE}.config"),
        )
    except Exception as ex:
        msg = f"ocean-metrics is installed but does not import: {ex}"
        raise CstarError(msg) from ex


def segment_restarts(source: Path) -> list[RestartFile]:
    """Locate the restart files of one source.

    The files the record beside a directory lists as `restart` products in it are
    used when there are any; a directory without such a record is searched
    recursively, and a file is taken as it is.

    Parameters
    ----------
    source : Path
        A directory, such as a step's `output` directory, or a restart file.

    Returns
    -------
    list[RestartFile]
        The source's whole restart files, ordered by path.

    Raises
    ------
    CstarError
        If the record cannot be read, or a restart file it lists is missing.
    FileNotFoundError
        If the source does not exist, or a searched directory holds no restarts.
    ValueError
        If the source names a file that is not a restart, or a partitioned piece.
    """
    source = source.expanduser().resolve()
    if source.is_dir():
        # listed under the resolved step root, as the search names its files
        files = recorded_files_in(
            source, ArtifactKind.restart, lambda path: RestartFile(path=path)
        )
        if files:
            require_recorded_files(source.parent, [file.path for file in files])
        else:
            log.debug(f"No recorded restarts in {source}; searching the directory")
            files = RestartFile.candidates(source, partitioned=False)
            if not files:
                msg = f"No restart files in {source}"
                raise FileNotFoundError(msg)
    elif source.is_file():
        files = [RestartFile(path=source)]
    else:
        msg = f"No directory or file at {source}"
        raise FileNotFoundError(msg)

    if pieces := [file.path for file in files if file.is_partitioned]:
        msg = (
            f"{pieces[0]} is a partitioned piece of a restart, not a whole file. Point "
            "the source at the step's `output/`, which holds whole files."
        )
        raise ValueError(msg)
    return sorted(files, key=lambda file: file.path)


def find_restarts(sources: Mapping[str, PathLocation]) -> list[Path]:
    """Locate the restart files of every source, in order, without duplicates.

    Parameters
    ----------
    sources : Mapping[str, PathLocation]
        The directories or files to read (see `segment_restarts`), by label.

    Returns
    -------
    list[Path]
        The files of each source in mapping order.

    Raises
    ------
    CstarError, FileNotFoundError, ValueError
        As `segment_restarts` does, with the source's label prefixed.
    """
    found: dict[Path, None] = {}
    for label, source in sources.items():
        prefix = f"outputs {label!r}: "
        try:
            files = segment_restarts(source.location)
        except FileNotFoundError as err:
            raise FileNotFoundError(f"{prefix}{err}") from err
        except ValueError as err:
            raise ValueError(f"{prefix}{err}") from err
        except CstarError as err:
            raise CstarError(f"{prefix}{err}") from err
        for file in files:
            found.setdefault(file.path)
    log.debug(f"Found {len(found)} restart files in {len(sources)} sources")
    return list(found)


def _stream_of(name: str) -> str | None:
    """Return the ROMS output stream a file name is of, or `None` for any other name."""
    match = OUTPUT_FILE_PATTERN.match(name)
    return match["stream"] if match else None


def segment_stream_files(source: Path, stream: str) -> list[Path]:
    """Locate the files of one ROMS output stream in one source.

    Files are told apart by the stream in their name (``output_avg.<timestamp>.nc``
    is of ``avg``), not by the kind the record gives them. When the record beside a
    directory lists any product in it, the record decides: the files of the stream it
    lists are used, so that a stray file beside them is not. A directory without such a
    record (none, or one a C-Star 0.17.0 step wrote) is searched, not recursively. A
    file is taken if it is of the stream. A partitioned piece is never of a stream.

    Parameters
    ----------
    source : Path
        A directory, such as a step's `output` directory, or an output file.
    stream : str
        The stream, such as ``avg`` or ``bgc_avg``.

    Returns
    -------
    list[Path]
        The source's files of the stream, ordered by path; empty for a file that is
        of another stream.

    Raises
    ------
    CstarError
        If the record cannot be read, or a file it lists is missing.
    FileNotFoundError
        If the source does not exist, or a directory holds no files of the stream.
    """
    source = source.expanduser().resolve()
    if source.is_file():
        return [source] if _stream_of(source.name) == stream else []
    if not source.is_dir():
        msg = f"No directory or file at {source}"
        raise FileNotFoundError(msg)

    step_root = source.parent
    record = read_step_record(step_root)
    listed = (
        [
            path
            for path in (step_root / product.path for product in record.products)
            if path.parent == source
        ]
        if record
        else []
    )
    if listed:
        files = sorted(path for path in listed if _stream_of(path.name) == stream)
        if not files:
            streams = sorted(
                {s for s in map(_stream_of, (p.name for p in listed)) if s}
            )
            msg = (
                f"the record lists no `{stream}` files in {source}; it lists: "
                f"{', '.join(streams) or 'no output files'}"
            )
            raise FileNotFoundError(msg)
        require_recorded_files(step_root, files)
        return files

    log.debug(f"No recorded files in {source}; searching it for `{stream}` files")
    files = sorted(
        path
        for path in source.iterdir()
        if path.is_file() and _stream_of(path.name) == stream
    )
    if not files:
        msg = f"No `{stream}` files in {source}"
        raise FileNotFoundError(msg)
    return files


def find_stream_files(sources: Mapping[str, PathLocation], stream: str) -> list[Path]:
    """Locate the files of one output stream in every source, in order, without
    duplicates.

    Parameters
    ----------
    sources : Mapping[str, PathLocation]
        The directories or files to read (see `segment_stream_files`), by label.
    stream : str
        The stream, such as ``avg`` or ``bgc_avg``.

    Returns
    -------
    list[Path]
        The files of each source in mapping order.

    Raises
    ------
    CstarError, FileNotFoundError
        As `segment_stream_files` does, with the source's label prefixed; also if a
        source has no file of the stream.
    """
    found: dict[Path, None] = {}
    for label, source in sources.items():
        prefix = f"outputs {label!r}: "
        try:
            files = segment_stream_files(source.location, stream)
            if not files:
                msg = f"{source.location} is not a `{stream}` output file"
                raise FileNotFoundError(msg)
        except FileNotFoundError as err:
            raise FileNotFoundError(f"{prefix}{err}") from err
        except CstarError as err:
            raise CstarError(f"{prefix}{err}") from err
        for file in files:
            found.setdefault(file)
    log.debug(f"Found {len(found)} `{stream}` files in {len(sources)} sources")
    return list(found)


def _run_root(step_root: Path) -> Path:
    """Return the run folder a workplan step's root lies in, else the step root.

    A workplan step runs in ``<run>/tasks/<step>``; ocean-metrics reads the run's
    workplan and blueprints from it for the report's cover page.
    """
    parent = step_root.parent
    if parent == JobFileSystemManager(parent.parent).tasks_dir:
        return parent.parent
    return step_root


def suite_new_argv(
    blueprint: OceanMetricsBlueprint,
    *,
    name: str,
    step_root: Path,
    suite_path: Path,
    restarts: Sequence[Path],
) -> list[str]:
    """Build the ``ocean-metrics-suite new`` arguments that write a template's suite.

    Every path is named, so ocean-metrics discovers nothing in the run. The restarts
    are passed as globs escaped to match only themselves.

    Parameters
    ----------
    blueprint : OceanMetricsBlueprint
        A blueprint naming a template.
    name : str
        The name of the model source in the suite.
    step_root : Path
        The step's working directory.
    suite_path : Path
        The suite file to write.
    restarts : Sequence[Path]
        The restart files to check (`mid-run-check`).

    Returns
    -------
    list[str]
    """
    if blueprint.suite is None or blueprint.grid is None:
        msg = "a suite is written only from a template, with its grid"
        raise ValueError(msg)
    fs = JobFileSystemManager(step_root)
    catalog_dir = fs.output_dir / CATALOG_DIRNAME
    argv = [
        "new",
        blueprint.suite,
        "--run",
        str(_run_root(fs.root_dir)),
        "--name",
        name,
        "--output-dir",
        str(fs.output_dir),
        "--catalog-dir",
        str(catalog_dir),
        # given so that ocean-metrics' own default never lands; the blueprint's
        # catalogs are put before it afterwards (`_set_step_keys`)
        "--shared-catalogs",
        str(catalog_dir),
        "--grid",
        str(blueprint.grid.location),
        "-o",
        str(suite_path),
        "--force",
    ]
    if blueprint.suite == INPUT_CHECK:
        if blueprint.inputs is None:
            msg = f"{INPUT_CHECK} needs inputs"
            raise ValueError(msg)
        return [*argv, "--inputs", str(blueprint.inputs.location)]
    return [*argv, "--files", *(glob.escape(str(path)) for path in restarts)]


def _write_template_suite(
    om: _OceanMetrics, argv: Sequence[str], suite_path: Path
) -> dict[str, t.Any]:
    """Write a suite with ``ocean-metrics-suite new`` and load it.

    Raises
    ------
    CstarError
        If the suite was not written, or was written with paths that do not exist.
    """
    out, err = io.StringIO(), io.StringIO()
    with contextlib.redirect_stdout(out), contextlib.redirect_stderr(err):
        code = om.new.main(list(argv))
    if text := out.getvalue().strip():
        log.debug(f"ocean-metrics-suite new:\n{text}")
    if code != 0:
        msg = (
            f"ocean-metrics-suite new {argv[1]} could not write the suite "
            f"(exit code {code}): {err.getvalue().strip() or 'no message'}"
        )
        raise CstarError(msg)
    if text := err.getvalue().strip():
        log.warning(f"ocean-metrics-suite new:\n{text}")
    return t.cast("dict[str, t.Any]", yaml.safe_load(suite_path.read_text()))


def _load_suite_file(path: Path) -> dict[str, t.Any]:
    """Load a suite file to copy, with its relative catalog paths made absolute.

    A suite resolves a relative ``catalog_search_paths`` entry against its own
    directory, which the copy does not share.
    """
    raw = yaml.safe_load(path.read_text())
    if not isinstance(raw, dict):
        msg = f"The suite file {path} does not hold a mapping"
        raise CstarError(msg)
    raw["catalog_search_paths"] = [
        str(path.parent / Path(entry).expanduser())
        for entry in raw.get("catalog_search_paths") or []
    ]
    return raw


def _source_problem(
    raw: Mapping[str, t.Any], path: Path, streams: Mapping[str, str]
) -> str | None:
    """Say why a suite's `refresh:` block cannot be filled from `outputs`, if it cannot.

    Parameters
    ----------
    raw : Mapping[str, Any]
        The suite, as loaded.
    path : Path
        The suite file, for the message.
    streams : Mapping[str, str]
        The blueprint's `streams`; empty when the suite's one source reads restarts.

    Returns
    -------
    str | None
        The problem, or `None` when the suite has one named `refresh:` source (no
        `streams`), or named sources exactly those `streams` names.
    """
    refresh = raw.get("refresh")
    sources = refresh.get("sources") if isinstance(refresh, Mapping) else None
    if not streams:
        if not isinstance(sources, list) or len(sources) != 1:
            count = len(sources) if isinstance(sources, list) else 0
            return (
                f"outputs fill one refresh: source, and the suite file {path} has "
                f"{count}; give a suite with one source, or remove outputs and name "
                "the files in the suite"
            )
        (source,) = sources
        if not isinstance(source, Mapping) or not source.get("name"):
            return f"the refresh: source of the suite file {path} has no name"
        return None

    if not isinstance(sources, list) or not all(
        isinstance(source, Mapping) and source.get("name") for source in sources
    ):
        return (
            f"streams names the refresh: sources of the suite file {path}, and every "
            "source there needs a name"
        )
    names = [str(source["name"]) for source in sources]
    if repeated := sorted({name for name in names if names.count(name) > 1}):
        return (
            f"the refresh: sources of the suite file {path} repeat the names "
            f"{', '.join(repeated)}; name each source once"
        )
    missing = sorted(set(streams) - set(names))
    extra = sorted(set(names) - set(streams))
    if not missing and not extra:
        return None
    found = []
    if missing:
        found.append(f"has no source named {', '.join(missing)}")
    if extra:
        found.append(f"has the source {', '.join(extra)}, which streams does not name")
    return (
        f"the suite file {path} {' and '.join(found)}; name every source in streams "
        "or remove it from the suite"
    )


def _suite_file_problem(path: Path, streams: Mapping[str, str]) -> str | None:
    """Say why a suite file that exists cannot have its `refresh:` sources filled.

    Parameters
    ----------
    path : Path
        The suite file.
    streams : Mapping[str, str]
        The blueprint's `streams`.

    Returns
    -------
    str | None
        The problem, or `None` when the file is missing (found at run time, as every
        other path is) or its `refresh:` sources are as `_source_problem` needs.
    """
    if not path.is_file():
        return None
    try:
        return _source_problem(_load_suite_file(path), path, streams)
    except (CstarError, OSError, yaml.YAMLError) as ex:
        return f"the suite file {path} cannot be read: {ex}"


def _files_for(blueprint: OceanMetricsBlueprint) -> Callable[[str], Sequence[Path]]:
    """Say how a suite file's `refresh:` source, by name, finds the files it reads.

    Parameters
    ----------
    blueprint : OceanMetricsBlueprint
        A blueprint naming a suite file, with its `outputs`.

    Returns
    -------
    Callable[[str], Sequence[Path]]
        With `streams`, the files of the stream the named source reads, from every
        `outputs` source; without, the restarts of every `outputs` source.

    Raises
    ------
    CstarError, FileNotFoundError, ValueError
        Without `streams`, as `find_restarts` does; with them, the returned function
        raises as `find_stream_files` does.
    """
    if blueprint.streams:
        streams, outputs = blueprint.streams, blueprint.outputs
        return lambda name: find_stream_files(outputs, streams[name])
    restarts = find_restarts(blueprint.outputs)
    return lambda _name: restarts


def _fill_source(
    raw: dict[str, t.Any],
    blueprint: OceanMetricsBlueprint,
    *,
    files_for: Callable[[str], Sequence[Path]],
    step_root: Path,
) -> dict[str, t.Any]:
    """Point a suite file's `refresh:` sources at the files to check.

    Each source reads its files, passed as globs escaped to match only themselves,
    on the blueprint's grid. Its reference and the catalog the refresh writes go
    under the step's `output` directory, where ``ocean-metrics-suite new`` puts a
    template's; the catalog is named after the first source. That catalog directory
    is the last of the suite's `catalog_search_paths`, so this run's entry shadows one
    of the same name in the others (though not one in the user's or the project's own
    ocean-metrics catalogs, which ocean-metrics searches after them). The sources'
    other keys, such as `subchunk`, are kept, in the suite's order.

    Parameters
    ----------
    raw : dict[str, Any]
        The suite, as loaded.
    blueprint : OceanMetricsBlueprint
        A blueprint naming a suite file, with its grid.
    files_for : Callable[[str], Sequence[Path]]
        The files a source reads, given its name (see `_files_for`); called only
        once the suite's sources are known to be the ones the blueprint fills.
    step_root : Path
        The step's working directory.

    Raises
    ------
    CstarError
        If the suite's sources are not what the blueprint fills, or as `files_for`
        raises.
    FileNotFoundError, ValueError
        As `files_for` raises, for a source whose files cannot be found.
    """
    if blueprint.suite_file is None or blueprint.grid is None:
        msg = "a suite file's source is filled only for a suite file, with its grid"
        raise ValueError(msg)
    path = blueprint.suite_file.location
    if problem := _source_problem(raw, path, blueprint.streams):
        raise CstarError(problem)
    fs = JobFileSystemManager(step_root)
    catalog_dir = fs.output_dir / CATALOG_DIRNAME
    refresh = dict(raw["refresh"])
    sources = [dict(source) for source in refresh["sources"]]
    for source in sources:
        name = str(source["name"])
        source["files"] = [glob.escape(str(file)) for file in files_for(name)]
        source["ref"] = str(fs.output_dir / REFS_DIRNAME / f"{name}.parquet")
        source["grid"] = str(blueprint.grid.location)
    refresh["sources"] = sources
    refresh["catalog"] = str(catalog_dir / f"{sources[0]['name']}.yaml")
    return {
        **raw,
        "refresh": refresh,
        "catalog_search_paths": [
            *(raw.get("catalog_search_paths") or []),
            str(catalog_dir),
        ],
    }


def _set_step_keys(
    raw: dict[str, t.Any], blueprint: OceanMetricsBlueprint, step_root: Path
) -> dict[str, t.Any]:
    """Point a suite's output, cache and catalogs at the step, and add its context.

    Raises
    ------
    CstarError
        If a context name is already one of the suite's defaults.
    """
    fs = JobFileSystemManager(step_root)
    defaults = dict(raw.get("defaults") or {})
    if clash := sorted(set(blueprint.context) & set(defaults)):
        msg = (
            f"context {', '.join(clash)} would replace the suite's own defaults of "
            "the same name; rename them in the blueprint's context"
        )
        raise CstarError(msg)
    defaults.update(
        {name: str(path.location) for name, path in blueprint.context.items()}
    )

    searched = [str(path.location) for path in blueprint.catalogs.values()]
    searched += raw.get("catalog_search_paths") or []
    updated = {
        **raw,
        "output_dir": str(fs.output_dir),
        "cache_dir": str(fs.run_dir / CACHE_DIRNAME),
        "catalog_search_paths": list(dict.fromkeys(searched)),
        "defaults": defaults,
    }
    if blueprint.limits is not None:
        updated[LIMITS_KEY] = str(blueprint.limits.location)
    return updated


@contextlib.contextmanager
def _on_sys_path(paths: Mapping[str, PathLocation]) -> Iterator[None]:
    """Put directories first on `sys.path`, restoring it after.

    Raises
    ------
    CstarError
        If a directory does not exist.
    """
    folders = {
        label: path.location.expanduser().resolve() for label, path in paths.items()
    }
    if missing := [
        f"{label!r} ({folder})"
        for label, folder in folders.items()
        if not folder.is_dir()
    ]:
        msg = f"check_paths names directories that do not exist: {', '.join(missing)}"
        raise CstarError(msg)
    saved = list(sys.path)
    sys.path[:0] = [str(folder) for folder in folders.values()]
    try:
        yield
    finally:
        sys.path[:] = saved


def suite_products(result: t.Any, step_root: Path) -> list[Product]:
    """List the report files a suite run wrote under the step, by kind.

    They are taken from the result rather than matched by patterns: ocean-metrics
    links ``output/latest`` to the report directory, which a pattern would match
    twice.

    Parameters
    ----------
    result : ocean_metrics.suites.run.SuiteResult
        What `run_suite` returned.
    step_root : Path
        The step's working directory.

    Returns
    -------
    list[Product]
    """
    report_dir: Path | None = result.report_dir
    entries: list[tuple[Path | None, ArtifactKind, str]] = [
        (result.pdf, ArtifactKind.figure, "report"),
        *((path, ArtifactKind.figure, "page") for path in result.figures),
        (result.metrics, ArtifactKind.analysis, "metrics"),
        (
            report_dir / CHECKS_FILENAME if report_dir else None,
            ArtifactKind.analysis,
            "checks",
        ),
        (result.manifest, ArtifactKind.analysis, "manifest"),
        (result.log, ArtifactKind.log, "suite"),
    ]
    root = step_root.resolve()
    products: list[Product] = []
    for path, kind, role in entries:
        if path is None:
            continue
        path = Path(path).resolve()
        if not path.is_file() or not path.is_relative_to(root):
            log.debug(f"Not recording {path}: not a file under {root}")
            continue
        products.append(
            Product(
                kind=kind.value,
                path=path.relative_to(root).as_posix(),
                size_bytes=path.stat().st_size,
                metadata={"role": role},
            )
        )
    return products


def unfilled_outputs(
    blueprint: OceanMetricsBlueprint, filled: frozenset[str]
) -> list[str]:
    """Say why a check that needs `outputs` cannot run without them, if it cannot.

    A `mid-run-check`, and a suite file with `streams`, read `outputs`, which the
    blueprint may leave to an `outputs-from` directive. Scheduling asks with the
    fields the step's directives fill; the runner asks once they have run.

    Parameters
    ----------
    blueprint : OceanMetricsBlueprint
        The blueprint of the check.
    filled : frozenset[str]
        The top-level fields a directive of the step still sets.

    Returns
    -------
    list[str]
        `NO_RESTARTS_MESSAGE` for a `mid-run-check` and `NO_OUTPUTS_FOR_STREAMS_MESSAGE`
        for `streams`, when the blueprint has no `outputs` and `filled` does not name
        them; empty otherwise.
    """
    if blueprint.outputs or "outputs" in filled:
        return []
    problems: list[str] = []
    if blueprint.suite == MID_RUN_CHECK:
        problems.append(NO_RESTARTS_MESSAGE)
    if blueprint.streams:
        problems.append(NO_OUTPUTS_FOR_STREAMS_MESSAGE)
    return problems


class OceanMetricsRunner(BlueprintRunner[OceanMetricsBlueprint]):
    """Worker class that runs an ocean-metrics check suite."""

    @t.override
    async def run(self) -> RunnerResult[OceanMetricsBlueprint]:
        """Write the suite, run it, and end the step as its result says.

        Returns
        -------
        RunnerResult
            The result of the blueprint processing.
        """
        import dask
        import matplotlib

        log.warning(EXPERIMENTAL_MESSAGE)
        bp = self.blueprint
        # a directive that fills `outputs` has run by now, so nothing else will
        if problems := unfilled_outputs(bp, frozenset()):
            raise CstarError("; ".join(problems))
        om = _import_ocean_metrics()
        if bp.limits is not None and not om.reads_limits:
            msg = "the installed ocean-metrics does not read a limits file"
            raise CstarError(msg)

        # before `new`, which imports the whole package
        matplotlib.use("Agg")

        fs = JobFileSystemManager(bp.effective_working_dir)
        fs.run_dir.mkdir(parents=True, exist_ok=True)
        fs.output_dir.mkdir(parents=True, exist_ok=True)
        suite_path = fs.run_dir / SUITE_FILENAME

        if bp.suite_file is not None:
            raw = _load_suite_file(bp.suite_file.location)
            if bp.outputs:
                raw = _fill_source(
                    raw, bp, files_for=_files_for(bp), step_root=fs.root_dir
                )
        else:
            restarts = find_restarts(bp.outputs) if bp.suite == MID_RUN_CHECK else []
            argv = suite_new_argv(
                bp,
                name=self.request.step or bp.name,
                step_root=fs.root_dir,
                suite_path=suite_path,
                restarts=restarts,
            )
            raw = _write_template_suite(om, argv, suite_path)

        raw = _set_step_keys(raw, bp, fs.root_dir)
        om.config.SuiteConfig.model_validate(raw)
        suite_path.write_text(yaml.safe_dump(raw, sort_keys=False))
        log.info(f"Wrote the suite to {suite_path}")

        workers = cpus_available()
        with _on_sys_path(bp.check_paths), dask.config.set(num_workers=workers):
            log.info(f"Running {suite_path} on {workers} threads")
            result = om.run.run_suite(suite_path)

        self.products.extend(suite_products(result, fs.root_dir))
        outcome = judge(result, gate=bp.gate)
        for line in outcome.warnings:
            log.warning(line)
        if outcome.failed:
            self.add_state(ExecutionStatus.FAILED, list(outcome.errors))
        else:
            self.add_state(ExecutionStatus.COMPLETED)
        return self.result


class OutputsFromDirective(OverrideDirective):
    """A directive that fills a check step's `outputs` and `grid` from the steps it
    reads, when the step starts.

    ``outputs-from: {steps: [segment-02]}`` sets `outputs` to the `output` directory
    of each named step, keyed by the step's name, in the order given, and `grid` to
    the grid the first named step ran on. The grid is read from that step's record,
    which names the blueprint the step ran, so it is known even when the step's
    blueprint came from a Forge step and did not exist at submit time.

    The steps must be steps of this workplan that the check step depends on and that
    run a ROMS application. The step's own blueprint sets neither `outputs` nor
    `grid`. Before the run starts, `verify` refuses steps that ran on different
    grids, since one suite reads one grid.
    """

    FILLS = _SUITE_FILE_INPUTS

    KEY_STEPS: t.Final[str] = "steps"
    """Key listing the names of the steps whose restarts the check reads."""

    _grids: dict[str, Path]
    """The grid each named step ran on, for `verify`."""

    @classmethod
    def key(cls) -> str:
        return "outputs-from"

    @classmethod
    def _config_problems(cls, config: Mapping[str, t.Any]) -> list[str]:
        """Return the problems in an `outputs-from` directive config.

        Parameters
        ----------
        config : Mapping[str, t.Any]
            This directive's own configuration mapping.

        Returns
        -------
        list[str]
        """
        found = set(config)
        if found != {cls.KEY_STEPS}:
            return [
                "Invalid outputs-from configuration; supported configuration: "
                f"{cls.KEY_STEPS}, provided configuration: "
                f"{', '.join(sorted(map(str, found))) or 'none'}"
            ]
        value = config[cls.KEY_STEPS]
        if isinstance(value, str):
            return [
                f"{cls.KEY_STEPS!r} must be a list of step names, not the string "
                f"{value!r}; write `{cls.KEY_STEPS}: [{value}]`"
            ]
        if not isinstance(value, list):
            return [
                f"{cls.KEY_STEPS!r} must be a list of step names, got "
                f"{type(value).__name__}"
            ]
        if not value:
            return [f"{cls.KEY_STEPS!r} must name at least one step, got an empty list"]

        problems: list[str] = []
        names: list[str] = []
        for item in value:
            if not isinstance(item, str) or not item.strip():
                problems.append(
                    f"{cls.KEY_STEPS!r} must hold non-empty step names, got {item!r}"
                )
                continue
            name = item.strip()
            try:
                ref = StepRef.parse(name)
            except ValueError as err:
                problems.append(str(err))
                continue
            if ref.is_external:
                problems.append(
                    f"outputs-from reads steps of this workplan; {name!r} is a step "
                    "of another run"
                )
            elif name in names:
                problems.append(f"step {name!r} is listed twice")
            names.append(name)
        return problems

    @classmethod
    def validate_directives(
        cls, config: Mapping[str, t.Any], step: LiveStep
    ) -> Sequence[str]:
        """Validate an `outputs-from` directive's config and the step's blueprint.

        Parameters
        ----------
        config : Mapping[str, t.Any]
            This directive's own configuration mapping.
        step : LiveStep
            The step the directive is configured on. When its blueprint is known at
            schedule time, it must not set what the directive fills, and must read
            restarts.

        Returns
        -------
        Sequence[str]
            The config's problems; when there are none, what is wrong with the
            step's blueprint for this directive. A blueprint that cannot be built
            is left for `preflight_overrides` to report.
        """
        if problems := cls._config_problems(config):
            return problems
        if step.is_deferred:
            return []
        try:
            blueprint = t.cast(
                "OceanMetricsBlueprint",
                OverrideTransform().apply(
                    step.blueprint, dict(step.blueprint_overrides)
                ),
            )
        except (
            ValidationError,
            ValueError,
            CstarError,
            CstarExpectationFailed,
            OSError,
        ):
            return []

        if problem := cls._hand_set_problem(blueprint):
            problems.append(problem)
        if blueprint.suite == INPUT_CHECK:
            problems.append(
                f"suite {INPUT_CHECK!r} reads inputs, not restarts; outputs-from is "
                f"for suite {MID_RUN_CHECK!r} or a suite_file"
            )
        if blueprint.suite_file is not None and (
            problem := _suite_file_problem(
                blueprint.suite_file.location, blueprint.streams
            )
        ):
            problems.append(problem)
        return problems

    @staticmethod
    def _hand_set_problem(blueprint: "OceanMetricsBlueprint") -> str | None:
        """Say which of the fields the directive fills a blueprint already sets.

        Parameters
        ----------
        blueprint : OceanMetricsBlueprint
            The check step's blueprint, before the directive fills it.

        Returns
        -------
        str | None
            The problem, or `None` when the blueprint sets neither `outputs` nor
            `grid`.
        """
        found = [
            name
            for name, value in (
                ("outputs", blueprint.outputs),
                ("grid", blueprint.grid),
            )
            if value
        ]
        if not found:
            return None
        return (
            f"the blueprint sets {' and '.join(found)} by hand, which outputs-from "
            "fills; remove them, or remove the directive"
        )

    @classmethod
    def referenced_steps(cls, config: Mapping[str, t.Any]) -> Sequence[str]:
        """Return the names of the steps whose restarts the check reads.

        Parameters
        ----------
        config : Mapping[str, t.Any]
            This directive's own configuration mapping.

        Returns
        -------
        Sequence[str]
            The names, stripped, in the order given; empty when the config is
            malformed, which `validate_directives` reports.
        """
        if cls._config_problems(config):
            return ()
        return tuple(str(name).strip() for name in config[cls.KEY_STEPS])

    @classmethod
    def referenced_step_problems(
        cls,
        config: Mapping[str, t.Any],
        referenced: Mapping[str, LiveStep],
    ) -> Sequence[str]:
        """Refuse a named step that does not run a ROMS application.

        Parameters
        ----------
        config : Mapping[str, t.Any]
            This directive's own configuration mapping.
        referenced : Mapping[str, LiveStep]
            The steps of this workplan that the directive names, by name.

        Returns
        -------
        Sequence[str]
        """
        roms = ", ".join(sorted(ROMS_APPLICATIONS))
        return [
            f"step {name!r} runs application {named.application!r}; outputs-from "
            f"reads the restarts and grid of a ROMS step ({roms})"
            for name, named in referenced.items()
            if canonical_application(named.application) not in ROMS_APPLICATIONS
        ]

    @staticmethod
    def _grid_of(producer: LiveStep) -> Path:
        """Read the grid a step ran on from its record.

        Parameters
        ----------
        producer : LiveStep
            The step that ran.

        Returns
        -------
        Path
            The location of the first resource of the `grid` dataset of the
            blueprint the step ran, which its record names.

        Raises
        ------
        CstarError
            If the step has no record or its record names no blueprint file, or the
            blueprint has no local, whole grid file.
        """
        name = producer.name
        remedy = (
            "; set `outputs` and `grid` on the check step instead of using outputs-from"
        )
        root = producer.fsm.root_dir
        record = read_step_record(root)
        if record is None:
            msg = (
                f"outputs-from cannot read the grid of step {name!r}: it has no "
                f"record in {root}{remedy}"
            )
            raise CstarError(msg)
        if not record.blueprint_file:
            msg = (
                f"outputs-from cannot read the grid of step {name!r}: its record "
                f"does not name the blueprint it ran{remedy}"
            )
            raise CstarError(msg)

        path = root / record.blueprint_file
        try:
            ran = load_blueprint(path, get_application(producer.application).blueprint)
        except (OSError, ValueError) as ex:
            msg = (
                f"outputs-from cannot read the grid of step {name!r}: the blueprint "
                f"its record names, {path}, cannot be loaded: {ex}{remedy}"
            )
            raise CstarError(msg) from ex
        grid = getattr(ran, "grid", None)
        if grid is None or not grid.data:
            msg = (
                f"outputs-from cannot read the grid of step {name!r}: the blueprint "
                f"it ran, {path}, has no grid{remedy}"
            )
            raise CstarError(msg)
        resource = grid.data[0]
        location = str(resource.location)
        if is_remote_resource(location) or resource.partitioned:
            msg = (
                f"step {name!r} ran on the grid {location}, which is remote or "
                "partitioned; ocean-metrics reads one local grid file"
                f"{remedy}"
            )
            raise CstarError(msg)
        return Path(location)

    @t.override
    def __call__(self, step: LiveStep) -> Sequence[LiveStep]:
        """Refuse a blueprint that sets what the directive fills, then fill it.

        Schedule-time validation cannot see a blueprint that exists only once the
        step starts, so the check is repeated here.

        Parameters
        ----------
        step : LiveStep
            The check step, with its blueprint as it stands before the directive.

        Returns
        -------
        Sequence[LiveStep]
            The step with its blueprint filled.

        Raises
        ------
        CstarError
            If the blueprint already sets `outputs` or `grid`.
        """
        blueprint = t.cast("OceanMetricsBlueprint", step.blueprint)
        if problem := self._hand_set_problem(blueprint):
            raise CstarError(problem)
        return super().__call__(step)

    def _generate_overrides(self) -> dict[str, t.Any]:
        """Create the overrides that fill `outputs` and `grid`.

        Returns
        -------
        dict[str, t.Any]

        Raises
        ------
        NotImplementedError
            If the supplied configuration is not supported.
        CstarError
            If a named step's grid cannot be read from its record.
        """
        if problems := self._config_problems(self._config):
            raise NotImplementedError("; ".join(problems))

        outputs: dict[str, t.Any] = {}
        self._grids = {}
        for name in self.referenced_steps(self._config):
            producer = lookup_step(self.workplan, name)
            outputs[name] = {"location": str(producer.fsm.output_dir)}
            self._grids[name] = self._grid_of(producer)

        first = next(iter(self._grids.values()))
        return {"outputs": outputs, "grid": {"location": str(first)}}

    @t.override
    def verify(self, step: LiveStep) -> None:
        """Refuse named steps that ran on different grids.

        Parameters
        ----------
        step : LiveStep
            The step with every directive applied.

        Raises
        ------
        CstarError
            If the named steps do not share one grid.
        """
        if len({grid.resolve() for grid in self._grids.values()}) > 1:
            listed = "; ".join(f"{name}: {grid}" for name, grid in self._grids.items())
            msg = (
                f"outputs-from names steps that ran on different grids ({listed}). "
                "One suite reads one grid: give each grid its own check step."
            )
            raise CstarError(msg)

    @t.override
    @staticmethod
    def suffix() -> str:
        """Return a suffix used when persisting a resource modified by this transform.

        Returns
        -------
        str
        """
        return "ofrom"


@register_application
class OceanMetricsApplication(
    ApplicationDefinition[OceanMetricsBlueprint, OceanMetricsRunner],
):
    name = APP_NAME
    long_name = _APP_NAME_LONG
    runner = OceanMetricsRunner
    blueprint = OceanMetricsBlueprint
    directives = (OutputsFromDirective,)

    @t.override
    def unfilled_problems(
        self, blueprint: OceanMetricsBlueprint, filled: frozenset[str]
    ) -> Sequence[str]:
        """Refuse a check with no `outputs` that no directive fills.

        The blueprint model accepts a step without `outputs` and `grid`, since an
        `outputs-from` directive fills them when the step starts.

        Parameters
        ----------
        blueprint : OceanMetricsBlueprint
            The blueprint of the check.
        filled : frozenset[str]
            The top-level fields the step's directives set when it starts.

        Returns
        -------
        Sequence[str]
            `NO_RESTARTS_MESSAGE` for a `mid-run-check` with no `outputs`, and
            `NO_OUTPUTS_FOR_STREAMS_MESSAGE` for `streams` with no `outputs`.
        """
        return unfilled_outputs(blueprint, filled)

    @t.override
    def blueprint_problems(self, blueprint: OceanMetricsBlueprint) -> Sequence[str]:
        """Refuse a check this environment cannot run.

        Parameters
        ----------
        blueprint : OceanMetricsBlueprint
            The blueprint of the check.

        Returns
        -------
        Sequence[str]
            Why ocean-metrics cannot run it: not installed, not importable, unable
            to read the blueprint's limits file, or giving no verdict for `gate`
            to act on; or a suite file that exists, given `outputs`, without one
            `refresh:` source to fill.
        """
        try:
            om = _import_ocean_metrics()
        except CstarError as ex:
            return [str(ex)]
        problems: list[str] = []
        if (
            blueprint.suite_file is not None
            and blueprint.outputs
            and (
                problem := _suite_file_problem(
                    blueprint.suite_file.location, blueprint.streams
                )
            )
        ):
            problems.append(problem)
        if blueprint.limits is not None and not om.reads_limits:
            problems.append(
                "limits names a limits file, which the installed ocean-metrics "
                "does not read; remove limits or install a release that reads them"
            )
        if blueprint.gate and not om.gives_verdict:
            problems.append(
                "gate: true needs a verdict, which the installed ocean-metrics does "
                "not report, so the check could never stop the run; set gate: false "
                "or install a release that reports verdicts"
            )
        return problems

    @t.override
    def blueprint_warnings(self, blueprint: OceanMetricsBlueprint) -> Sequence[str]:
        """Warn that the application is experimental.

        Parameters
        ----------
        blueprint : OceanMetricsBlueprint
            The blueprint of the check.

        Returns
        -------
        Sequence[str]
            The experimental warning, for every blueprint.
        """
        return [EXPERIMENTAL_MESSAGE]

    @t.override
    def artifacts(self, blueprint: OceanMetricsBlueprint) -> Sequence[ArtifactSpec]:
        """Declare the suite the step ran.

        The report's files are recorded from the suite's result while the step runs
        (`suite_products`). The suite records the directories put on `sys.path`.

        Parameters
        ----------
        blueprint : OceanMetricsBlueprint
            The blueprint of the check.

        Returns
        -------
        Sequence[ArtifactSpec]
        """
        # a manager on a placeholder root only spells the layout; it touches no disk
        fs = JobFileSystemManager(Path("/"))
        work = fs.run_dir.relative_to(fs.root_dir)
        metadata: dict[str, str | int | float | list[str]] = {"role": "suite"}
        if blueprint.check_paths:
            metadata["check_paths"] = [
                str(path.location) for path in blueprint.check_paths.values()
            ]
        return [
            ArtifactSpec(
                kind=ArtifactKind.config,
                pattern=(work / SUITE_FILENAME).as_posix(),
                metadata=metadata,
            )
        ]


DirectiveConfig.register(OutputsFromDirective.key(), OutputsFromDirective)
