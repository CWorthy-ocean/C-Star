import typing as t
from collections.abc import Mapping, Sequence
from datetime import datetime
from pathlib import Path

from cstar.applications.core import ArtifactKind
from cstar.base.deprecation import removal_message
from cstar.base.exceptions import CstarError
from cstar.base.log import get_logger
from cstar.base.utils import (
    coerce_datetime,
)
from cstar.orchestration.manifest import (
    STEP_RECORD_NAME,
    recorded_files_in,
    require_recorded_files,
)
from cstar.orchestration.models import Application
from cstar.orchestration.orchestration import LiveStep
from cstar.orchestration.transforms import (
    ApplyOverridesDirective,
    DirectiveConfig,
    OverrideDirective,
    lookup_step,
)
from cstar.roms.file_system import RomsFileSystemManager
from cstar.roms.input_dataset import (
    CARBONATE_SENSITIVITY_REMEDY,
    FLUX_CORRECTION_FILENAME,
    FLUX_CORRECTION_ROLE,
)
from cstar.roms.namelist import (
    OFFLINE_SWFLX_VARIABLE,
    offline_read_swflx_of,
    offline_time_name,
)
from cstar.roms.outputs import (
    EXTRACT_ROLE,
    AverageFile,
    BoundaryFile,
    CarbonateSensitivityFile,
    HistoryFile,
    RestartFile,
    SurfaceFluxAverageFile,
    SurfaceFluxHistoryFile,
    TimestampedOutputFile,
    child_name_problems,
    warn_on_restart_start_date_mismatch,
)
from cstar.roms.source_coverage import check_source_coverage

if t.TYPE_CHECKING:
    from cstar.applications.ucla_roms.models import UclaRomsBlueprint
    from cstar.orchestration.orchestration import LiveWorkplan

log = get_logger(__name__)


class RestartFileTrxAdapter:
    """Convert a restart file into a dictionary useful for use in an OverrideTransform."""

    @classmethod
    def adapt(cls, rst_file: RestartFile | None) -> dict[str, t.Any]:
        """Given a restart file, create a dictionary containing the overrides necessary to
        execute a simulation with the restart file specified in the initial conditions.

        Parameters
        ----------
        restart_file : ResetFile
            The restart file metadata used to convert into an override mapping.

        Returns
        -------
        Mapping[str, t.Any]
        """
        if rst_file is None:
            return {}

        return {
            "runtime_params": {
                "start_date": rst_file.timestamp,
            },
            "initial_conditions": {
                "data": [
                    {
                        "location": rst_file.path.as_posix(),
                        "partitioned": rst_file.is_partitioned,
                    },
                ],
            },
        }


def _forcing_data_overrides(
    key: str, files: Sequence[tuple[Path, bool]]
) -> dict[str, t.Any]:
    """Create the override that lists `files` as the blueprint's `forcing.<key>` dataset.

    Parameters
    ----------
    key : str
        The name of the forcing dataset to set.
    files : Sequence[tuple[Path, bool]]
        The files making up the dataset, in order, each with whether it is
        partitioned.

    Returns
    -------
    dict[str, t.Any]
    """
    return {
        "forcing": {
            key: {
                "data": [
                    {"location": path.as_posix(), "partitioned": partitioned}
                    for path, partitioned in files
                ],
            },
        },
    }


def _data_files(files: Sequence[TimestampedOutputFile]) -> list[tuple[Path, bool]]:
    """Name the path and partitioning of each of `files`, for `_forcing_data_overrides`."""
    return [(file.path, file.is_partitioned) for file in files]


class BoundaryFileTrxAdapter:
    """Convert boundary files into a dictionary useful for use in an OverrideTransform."""

    @classmethod
    def adapt(cls, bry_files: Sequence[BoundaryFile]) -> dict[str, t.Any]:
        """Given boundary files, create a dictionary containing the overrides necessary to
        execute a simulation with those files as its boundary forcing.

        Parameters
        ----------
        bry_files : Sequence[BoundaryFile]
            The boundary files used to convert into an override mapping.

        Returns
        -------
        dict[str, t.Any]
        """
        return _forcing_data_overrides("boundary", _data_files(bry_files))


class CarbonateSensitivityTrxAdapter:
    """Convert carbonate sensitivity files into a dictionary useful for use in an OverrideTransform."""

    @classmethod
    def adapt(cls, files: Sequence[CarbonateSensitivityFile]) -> dict[str, t.Any]:
        """Given carbonate sensitivity files, create a dictionary containing the
        overrides necessary to execute a simulation with those files as its
        carbonate sensitivity forcing.

        Parameters
        ----------
        files : Sequence[CarbonateSensitivityFile]
            The carbonate sensitivity files used to convert into an override mapping.

        Returns
        -------
        dict[str, t.Any]
        """
        return _forcing_data_overrides("carbonate_sensitivity", _data_files(files))


_LEGACY_LAYOUT_HINT: t.Final[str] = (
    "Runs completed before this version kept joined files in a `joined_output` "
    "directory; run `cstar admin migrate-outputs <run dir>` to move them, or "
    "point `path:` at that directory."
)
"""Appended to not-found errors so users of old run directories know what to do."""


def _require_step_output_dir(root: Path, name: str) -> Path:
    """Locate a step's `output` directory and require it to exist.

    Every step type writes its final, whole files to `output` (UCLA-ROMS
    steps write partitioned pieces to `temp_output` first and join them
    into `output`; other apps, e.g. nest_ic, write straight to `output`), so a
    step's outputs are always found there regardless of how the step ran.

    Parameters
    ----------
    root : Path
        The working directory of the step.
    name : str
        The name of the step, for the error message.

    Returns
    -------
    Path

    Raises
    ------
    FileNotFoundError
        If the step has no `output` directory yet (it has not run, or failed
        before producing output).
    """
    search_path = RomsFileSystemManager(root).output_dir
    if not search_path.is_dir():
        msg = (
            f"Step {name!r} has no output directory at {search_path}; "
            "it may not have run yet."
        )
        raise FileNotFoundError(msg)
    return search_path


def _reject_partitioned_step_output(name: str, partitioned: bool, found: Path) -> None:
    """Refuse partition pieces found in a step's `output` directory.

    Under the current layout `output` only ever holds whole files, so a
    partition piece there means the step ran under the old layout (which left
    partitioned restarts in `output`) and must be migrated first.

    Parameters
    ----------
    name : str
        The referenced step's name.
    partitioned : bool
        Whether the located file is a partition piece.
    found : Path
        The located file, for the error message.

    Raises
    ------
    FileNotFoundError
        If `partitioned` is true.
    """
    if partitioned:
        msg = (
            f"Step {name!r} output holds only partitioned files ({found.name}), "
            f"not a whole file. {_LEGACY_LAYOUT_HINT}"
        )
        raise FileNotFoundError(msg)


def resolve_step_root(workplan: "LiveWorkplan", name: str) -> Path:
    """Resolve the working directory of a named workplan step.

    Parameters
    ----------
    workplan : LiveWorkplan
        The workplan containing the named step.
    name : str
        The name of the step whose working directory is requested; a step of
        an external run is named `<step>@<alias>`.

    Returns
    -------
    Path
        The step's working directory, where its step record is written.

    Raises
    ------
    KeyError
        If `workplan` does not contain a step named `name`.
    CstarError
        If `name` is malformed or names a step of an external run that
        cannot be resolved.
    """
    return lookup_step(workplan, name).fsm.root_dir


def _split_sources(value: t.Any, delimiter: str) -> list[str]:
    """Split a delimited scalar into an ordered list of trimmed, non-empty tokens.

    Parameters
    ----------
    value : t.Any
        The scalar value to split; coerced to `str` before splitting.
    delimiter : str
        The delimiter separating tokens.

    Returns
    -------
    list[str]
    """
    return [token for raw in str(value).split(delimiter) if (token := raw.strip())]


SOURCE_KEY_PATH: t.Final[str] = "path"
"""Directive config key naming a filesystem path as the content source."""
SOURCE_KEY_STEP: t.Final[str] = "step"
"""Directive config key naming another workplan step as the content source."""
SOURCE_DELIMITER: t.Final[str] = ";"
"""Delimiter separating multiple sources in a directive's `path`/`step` value."""
_SOURCE_COVERAGE_REMEDY: t.Final[str] = (
    f"List every segment of the source, separated by `{SOURCE_DELIMITER}` (e.g. "
    f"`{SOURCE_KEY_STEP}: parent_1{SOURCE_DELIMITER}parent_2{SOURCE_DELIMITER}"
    f"parent_3`, or `{SOURCE_KEY_PATH}:` with one output directory per segment), "
    "and make sure the source runs cover the step's start_date to end_date."
)
"""How to fix directive sources that do not cover the step, appended to the refusal."""


def source_config_problems(
    config: Mapping[str, t.Any], what: str, optional_keys: Sequence[str] = ()
) -> list[str]:
    """Return the shape problems of a directive config that names its files by
    `path` or `step`.

    Parameters
    ----------
    config : Mapping[str, t.Any]
        The directive's own configuration mapping.
    what : str
        What the directive supplies, for messages, e.g. "carbonate sensitivity".
    optional_keys : Sequence[str]
        The keys the directive accepts besides one source.

    Returns
    -------
    list[str]
    """
    found_keys = set(config.keys())
    source_keys = {SOURCE_KEY_PATH, SOURCE_KEY_STEP}
    supported = source_keys | set(optional_keys)
    problems: list[str] = []

    if (found_keys - supported) or not found_keys.intersection(source_keys):
        problems.append(
            f"Invalid {what} transform configuration; supported "
            f"configuration: {', '.join(sorted(supported))}, provided "
            f"configuration: {', '.join(sorted(found_keys))}"
        )
        return problems

    if source_keys.issubset(found_keys):
        problems.append(
            f"Invalid {what} transform configuration: {SOURCE_KEY_PATH!r} "
            f"and {SOURCE_KEY_STEP!r} are mutually exclusive; supply only one "
            f"{what} source."
        )

    path_value = config.get(SOURCE_KEY_PATH)
    sources = _split_sources(path_value, SOURCE_DELIMITER) if path_value else []
    sources.extend(referenced_step_names(config))

    if not sources:
        key = next(k for k in (SOURCE_KEY_PATH, SOURCE_KEY_STEP) if k in found_keys)
        problems.append(
            f"Invalid {what} transform configuration: no {what} source given in {key!r}"
        )

    return problems


def referenced_step_names(config: Mapping[str, t.Any]) -> Sequence[str]:
    """Return the steps a directive config names in its `step` value, if any."""
    if not (value := config.get(SOURCE_KEY_STEP)):
        return ()
    return _split_sources(value, SOURCE_DELIMITER)


_OutputFileT = t.TypeVar("_OutputFileT", bound=TimestampedOutputFile)

_StepFileT = t.TypeVar("_StepFileT", bound=RestartFile | TimestampedOutputFile)


def step_output_files(
    file_cls: type[_StepFileT],
    root: Path,
    name: str,
    kinds: Sequence[ArtifactKind],
    *,
    role: str = "",
) -> tuple[list[_StepFileT], Path]:
    """Locate the files of one type that a workplan step produced.

    The step's record is read first: the products of the first of `kinds` that
    lists any file `file_cls` can name in the step's `output` directory are
    returned. Without such a product (the step wrote no record, a 0.17.0
    record lists no products, or its application records the file under
    another kind) that directory is searched instead. Neither route selects
    among the files, rejects partition pieces or confirms recorded files exist;
    the caller does, for the files it reads (`require_recorded_files`).

    Parameters
    ----------
    file_cls : type[RestartFile | TimestampedOutputFile]
        The type of file to locate.
    root : Path
        The working directory of the step (`resolve_step_root`).
    name : str
        The name of the step, for messages.
    kinds : Sequence[ArtifactKind]
        The kinds of product the record may list the files under, in order of
        preference.
    role : str
        The role the products are recorded under.

    Returns
    -------
    tuple[list[RestartFile | TimestampedOutputFile], Path]
        The files of the first route that finds any, and where they were
        found (the step record or the `output` directory), for messages.

    Raises
    ------
    CstarError
        If the step's record cannot be read.
    FileNotFoundError
        If the record lists no such files and the step has no `output`
        directory or no files of the type there.
    """
    output_dir = RomsFileSystemManager(root).output_dir
    for kind in kinds:
        if files := recorded_files_in(
            output_dir, kind, lambda path: file_cls(path=path), role=role
        ):
            return files, root / STEP_RECORD_NAME

    log.debug(
        "The record of step %r lists no %s files in its output directory; "
        "searching the directory",
        name,
        file_cls.LABEL,
    )
    output_dir = _require_step_output_dir(root, name)
    if not (found := file_cls.in_directory(output_dir)):
        msg = (
            f"No {file_cls.LABEL} files located. Unable to continue from "
            f"{output_dir!r} {_LEGACY_LAYOUT_HINT}"
        )
        raise FileNotFoundError(msg)
    return found, output_dir


def collect_output_files(
    file_cls: type[_OutputFileT],
    kind: ArtifactKind,
    path_value: t.Any,
    step_names: Sequence[str],
    workplan: "LiveWorkplan | None",
    *,
    role: str = "",
) -> list[_OutputFileT]:
    """Gather the output files of one kind from a directive's sources.

    Every `SOURCE_DELIMITER`-separated token of `path_value` is searched as a
    path, and every step in `step_names` is read as a step source (see
    `step_output_files`: the files its record lists as `kind` in its `output`
    directory, else those found there); every source must contain files of the
    kind.
    Step outputs only ever hold whole files, so a step source holding a
    partition piece is rejected.

    Parameters
    ----------
    file_cls : type[TimestampedOutputFile]
        The type of file to collect.
    kind : ArtifactKind
        The kind a step's record lists the files under.
    path_value : t.Any
        The directive's `path` value (several sources joined by
        `SOURCE_DELIMITER`), or a falsy value if it has none.
    step_names : Sequence[str]
        The names of the steps to collect the files of.
    workplan : LiveWorkplan | None
        The workplan the steps belong to; only required when `step_names` is
        not empty.
    role : str
        The role a step's record lists the files under.

    Returns
    -------
    list[TimestampedOutputFile]
        The files of every source in the order given; the same file reached twice
        counts once.

    Raises
    ------
    CstarError
        If `step_names` is not empty and no workplan was supplied, or a file
        a step's record lists is missing.
    FileNotFoundError
        If a source contains no files of the kind, or a step has no `output`
        directory or holds only partitioned files.
    """
    found_files: list[_OutputFileT] = []

    for token in _split_sources(path_value, SOURCE_DELIMITER) if path_value else ():
        try:
            found = file_cls.find(Path(token), notfound_ok=False) or ()
        except FileNotFoundError as err:
            raise FileNotFoundError(f"{err} {_LEGACY_LAYOUT_HINT}") from err
        found_files.extend(found)

    if step_names:
        if workplan is None:
            raise CstarError("Directive did not receive workplan")

        for step_name in step_names:
            root = resolve_step_root(workplan, step_name)
            files, _ = step_output_files(file_cls, root, step_name, (kind,), role=role)
            partitioned = next((f for f in files if f.is_partitioned), None)
            if partitioned is not None:
                _reject_partitioned_step_output(step_name, True, partitioned.path)
            require_recorded_files(root, [file.path for file in files])
            found_files.extend(files)

    deduped: dict[Path, _OutputFileT] = {}
    for file in found_files:
        deduped.setdefault(file.path.resolve(), file)

    return list(deduped.values())


def verify_source_coverage(
    directive: str,
    files: Sequence[TimestampedOutputFile],
    time_variable: str,
    label: str,
    step: LiveStep,
    *,
    missing_hint: str = "",
    by_units: bool = False,
    record_after_end: bool = False,
    late_start_hint: str = "",
) -> None:
    """Refuse the files a directive supplies when they do not cover the step's run.

    For a directive's `verify`: it runs once every directive has been applied,
    so the run window is the one ROMS will use (a `continue-from` listed after
    the directive sets `start_date`), and the files of the upstream steps the
    directive names exist. See `check_source_coverage` for the rules.

    Parameters
    ----------
    directive : str
        The directive's key, for messages.
    files : Sequence[TimestampedOutputFile]
        The files the directive supplied.
    time_variable : str
        The time variable ROMS reads the files' records by.
    label : str
        What the files hold, for messages, e.g. "boundary".
    step : LiveStep
        The step with every directive applied.
    missing_hint : str
        Advice appended when a file lacks `time_variable`.
    by_units : bool
        Read `time_variable` in seconds, hours or days by its ``units``, as for the
        saved physics of an offline run (see `check_source_coverage`).
    record_after_end : bool
        Require a record strictly after the step's `end_date`.
    late_start_hint : str
        Advice appended only when the first record is after the step's `start_date`.

    Raises
    ------
    CstarError
        If the files leave a gap, do not span the step's `start_date` to
        `end_date`, or cannot be read.
    """
    runtime = t.cast("UclaRomsBlueprint", step.blueprint).runtime_params
    check_source_coverage(
        files,
        time_variable,
        runtime.start_date,
        runtime.end_date,
        source=f"the `{directive}` {label} files",
        remedy=_SOURCE_COVERAGE_REMEDY,
        missing_hint=missing_hint,
        by_units=by_units,
        record_after_end=record_after_end,
        late_start_hint=late_start_hint,
    )


class ContinuanceDirective(OverrideDirective):
    """A transform that locates a restart file with an unknown path at the
    time the task was scheduled, and applies it as the step's initial
    conditions.

    By default the latest restart file in the source is used; the optional
    `timestamp` key selects the restart whose file name carries exactly that
    timestamp instead. A step source is read from the producer's record (its
    `restart` products, else those `initial_conditions` that are named like
    restarts) before its `output` directory is searched.

    Warns only when the step explicitly overrode `start_date` (via the
    workplan's `blueprint_overrides.runtime_params.start_date`, packaged by
    `package_runtime_overrides` into the runtime `apply-overrides` directive)
    and that explicit value disagrees with the restart this directive
    located. Chained steps that leave `start_date` to the directive (e.g.
    `continue-from: step: <prev>` with no explicit `start_date` override)
    stay quiet -- the base blueprint's `start_date` is unrelated to whatever
    restart gets discovered in that case.
    """

    REPLACE_LISTS = True

    KEY_PATH: t.Final[str] = SOURCE_KEY_PATH
    """Key used to specify a path as the source for continuance."""
    KEY_STEP: t.Final[str] = SOURCE_KEY_STEP
    """Key used to specify a step name as the source for continuance."""
    KEY_TIMESTAMP: t.Final[str] = "timestamp"
    """Optional key selecting the restart dated exactly this timestamp instead of the latest."""

    @classmethod
    def key(cls) -> str:
        return "continue-from"

    @classmethod
    def _parse_timestamp(cls, value: t.Any) -> datetime:
        """Parse a `timestamp` config value into the restart time it selects.

        YAML delivers the value as a `datetime`, `date`, `int` or `str`
        depending on how it was written; all are parsed from their string form.
        A date alone means midnight. Nothing else is completed or guessed.

        Parameters
        ----------
        value : t.Any
            The configured value: an ISO 8601 date or date-time, or the
            14-digit timestamp found in restart file names.

        Returns
        -------
        datetime
            The naive, whole-second time the value denotes.

        Raises
        ------
        ValueError
            If the value is not such a date or time, or carries a timezone or
            fractional seconds (restart file names have neither).
        """
        text = str(value).strip()
        bare_digits = text.isascii() and text.isdigit()
        msg = (
            f"{cls.KEY_TIMESTAMP!r} must be an ISO 8601 date or date-time (e.g. "
            "2012-02-01 00:00:00) or a 14-digit restart file timestamp (e.g. "
            f"20120201000000), got {text!r}"
        )

        # `fromisoformat` takes any one character as the date/time separator, so
        # it would read 13 digits as YYYYMMDD0HHMM; bare digits must be a date
        # (8) or a restart file timestamp (14).
        if bare_digits and len(text) not in (8, 14):
            raise ValueError(msg)

        try:
            if bare_digits and len(text) == 14:
                parsed = datetime.strptime(text, RestartFile.FMT_TS)
            else:
                parsed = datetime.fromisoformat(text)
        except ValueError:
            raise ValueError(msg) from None

        if parsed.tzinfo is not None:
            msg = (
                f"{cls.KEY_TIMESTAMP!r} must not carry a timezone (restart file "
                f"names do not), got {text!r}"
            )
            raise ValueError(msg)

        if parsed.microsecond:
            msg = (
                f"{cls.KEY_TIMESTAMP!r} must be a whole number of seconds (restart "
                f"file names have no fractions), got {text!r}"
            )
            raise ValueError(msg)

        return parsed

    @classmethod
    def _config_problems(cls, config: Mapping[str, t.Any]) -> list[str]:
        """Return config-shape problems in a `continue-from` directive config.

        Parameters
        ----------
        config : Mapping[str, t.Any]
            This directive's own configuration mapping.

        Returns
        -------
        list[str]
        """
        found_keys = set(config.keys())
        source_keys = {cls.KEY_PATH, cls.KEY_STEP}
        supported_keys = source_keys | {cls.KEY_TIMESTAMP}
        problems: list[str] = []

        if (found_keys - supported_keys) or not found_keys.intersection(source_keys):
            if found_keys == {cls.KEY_TIMESTAMP}:
                problems.append(
                    "Invalid continuance transform configuration: "
                    f"{cls.KEY_TIMESTAMP!r} selects a restart from a source; also "
                    f"supply {cls.KEY_STEP!r} or {cls.KEY_PATH!r}."
                )
            else:
                problems.append(
                    "Invalid continuance transform configuration; supported "
                    f"configuration: {', '.join(sorted(supported_keys))}, provided "
                    f"configuration: {', '.join(sorted(found_keys))}"
                )
            return problems

        if source_keys.issubset(found_keys):
            problems.append(
                f"Invalid continuance transform configuration: {cls.KEY_PATH!r} and "
                f"{cls.KEY_STEP!r} are mutually exclusive; supply only one restart source."
            )

        if cls.KEY_TIMESTAMP in config:
            try:
                cls._parse_timestamp(config[cls.KEY_TIMESTAMP])
            except ValueError as err:
                problems.append(f"Invalid continuance transform configuration: {err}")

        return problems

    @classmethod
    def validate_directives(
        cls, config: Mapping[str, t.Any], step: LiveStep
    ) -> Sequence[str]:
        """Validate a `continue-from` directive's config at schedule time.

        Parameters
        ----------
        config : Mapping[str, t.Any]
            This directive's own configuration mapping.
        step : LiveStep
            The step the directive is configured on.

        Returns
        -------
        Sequence[str]
        """
        return cls._config_problems(config)

    @classmethod
    def referenced_steps(cls, config: Mapping[str, t.Any]) -> Sequence[str]:
        """Return the step named by this directive's `step` config, if any.

        Parameters
        ----------
        config : Mapping[str, t.Any]
            This directive's own configuration mapping.

        Returns
        -------
        Sequence[str]
        """
        if not (value := config.get(cls.KEY_STEP)):
            return ()
        return (str(value).strip(),)

    @t.override
    def __call__(self, step: LiveStep) -> Sequence[LiveStep]:
        """Warn on an explicit start_date/restart mismatch, then transform.

        Parameters
        ----------
        step : LiveStep
            The step to be transformed.

        Returns
        -------
        Sequence[LiveStep]
            Zero-to-many steps resulting from applying the transform.
        """
        data = self._system_overrides.get("initial_conditions", {}).get("data", [])
        location = data[0].get("location") if data else None

        explicit_start: t.Any = None
        config = step.directives.get(ApplyOverridesDirective.key(), {})
        if isinstance(config, Mapping):
            overrides = config.get(ApplyOverridesDirective.KEY_OVERRIDES)
            if isinstance(overrides, Mapping):
                runtime_params = overrides.get("runtime_params")
                if isinstance(runtime_params, Mapping):
                    explicit_start = runtime_params.get("start_date")

        if location and explicit_start is not None:
            warn_on_restart_start_date_mismatch(
                location, coerce_datetime(explicit_start), log=log
            )

        return super().__call__(step)

    def _generate_overrides(self) -> dict[str, t.Any]:
        """Create an overrides dictionary that will result in the modified blueprint.

        ContinuanceDirective creates overrides to modify the initial conditions
        using the output from another step or a fixed directory path.

        Returns
        -------
        dict[str, t.Any]

        Raises
        ------
        NotImplementedError
            If the supplied configuration is not supported.
        ValueError
            If a restart file cannot be located with the supplied configuration.
        FileNotFoundError
            If the source holds no restart files, or none is dated the
            requested `timestamp`.
        CstarError
            If the restart a step's record lists and the directive selects is
            missing.
        """
        if problems := self._config_problems(self._config):
            raise NotImplementedError("; ".join(problems))

        timestamp = (
            self._parse_timestamp(self._config[self.KEY_TIMESTAMP])
            if self.KEY_TIMESTAMP in self._config
            else None
        )

        step_refs = self.referenced_steps(self._config)
        name = step_refs[0] if step_refs else None
        if name:
            root = resolve_step_root(self.workplan, name)
            # a nested run's `nest_ic` writes the restart-named file it records
            # as its initial conditions; a forge `<domain>_initial_conditions.nc`
            # is recorded outside `output` and is left out
            candidates, source = step_output_files(
                RestartFile,
                root,
                name,
                (ArtifactKind.restart, ArtifactKind.initial_conditions),
            )
            selected = RestartFile.select(candidates, timestamp, source=source)
            _reject_partitioned_step_output(
                name, selected.is_partitioned, selected.path
            )
            require_recorded_files(root, [selected.path])
            return RestartFileTrxAdapter.adapt(selected)

        search_path: Path | None = None

        if target_path := self._config.get(self.KEY_PATH, None):
            search_path = Path(target_path)
            try:
                restart_file = RestartFile.find(search_path, notfound_ok=False)
            except FileNotFoundError as err:
                raise FileNotFoundError(f"{err} {_LEGACY_LAYOUT_HINT}") from err
            if timestamp is not None:
                # `find` above raised with the legacy-layout hint if the source
                # holds no restarts; a timestamp miss instead lists what exists.
                restart_file = RestartFile.find_at(search_path, timestamp)
            if restart_file:
                return RestartFileTrxAdapter.adapt(restart_file)

        msg = f"No restart file located in search path: {search_path!r}"
        raise ValueError(msg)

    @t.override
    @staticmethod
    def suffix() -> str:
        """Return a suffix used when persisting a resource modified by this transform.

        Returns
        -------
        str
        """
        return "cfrom"


class NestingDirective(OverrideDirective):
    """A transform that supplies boundary forcing from a parent (or sibling)
    simulation for a nested child run.

    The boundary source is exactly one of `path` (a directory or file) or
    `step` (a step name resolved via the workplan), the same shape used by
    `ContinuanceDirective` for initial conditions -- the two directives now
    touch disjoint blueprint keys (`forcing.boundary` here vs.
    `initial_conditions` there) and compose in any order. `path` and `step`
    each accept several sources in one string, separated by `;` (surrounding
    whitespace ignored); boundary files from every listed source are combined,
    in the order given, and every listed source must contain boundary files.

    The keys `bry_path` and `rst_path` were removed in 0.20.0; a config that
    still uses one is refused with the edit that replaces it.

    A parent that wrote boundary files for several children needs `child_name`
    to pick the child this run is nested in; it may be left out when the
    sources hold one child's files.

    Before the run starts, `verify` refuses boundary files whose records leave
    a gap or do not span the step's `start_date` to `end_date`.
    """

    REPLACE_LISTS = True

    _boundary_files: list[BoundaryFile]
    """The boundary files `_generate_overrides` collected, for `verify`."""

    KEY_PATH: t.Final[str] = SOURCE_KEY_PATH
    """Key used to specify a path as the source for the boundary forcing."""
    KEY_STEP: t.Final[str] = SOURCE_KEY_STEP
    """Key used to specify a step name as the source for the boundary forcing."""
    KEY_BRY_PATH: t.Final[str] = "bry_path"
    """Removed in 0.20.0; kept to refuse a config that still uses it and for the wizard's rewrite."""
    KEY_RST_PATH: t.Final[str] = "rst_path"
    """Removed in 0.20.0; kept to refuse a config that still uses it and for the wizard's rewrite."""
    KEY_CHILD_NAME: t.Final[str] = "child_name"
    """Key naming the child grid whose boundary files to use."""
    SOURCE_DELIMITER: t.Final[str] = SOURCE_DELIMITER
    """Delimiter separating multiple sources in a `path`/`step` value."""

    @classmethod
    def key(cls) -> str:
        return "nest-from"

    @classmethod
    def _config_problems(cls, config: Mapping[str, t.Any]) -> list[str]:
        """Return config-shape problems in a `nest-from` directive config.

        Parameters
        ----------
        config : Mapping[str, t.Any]
            This directive's own configuration mapping.

        Returns
        -------
        list[str]
        """
        found_keys = set(config.keys())
        boundary_keys = {cls.KEY_PATH, cls.KEY_STEP}
        supported_keys = boundary_keys | {cls.KEY_CHILD_NAME}
        removed = {
            cls.KEY_BRY_PATH: repr(cls.KEY_PATH),
            cls.KEY_RST_PATH: (
                f"a {ContinuanceDirective.key()!r} directive with the same "
                f"{ContinuanceDirective.KEY_PATH!r}"
            ),
        }
        problems: list[str] = [
            removal_message(
                f"The {cls.key()!r} key {key!r}", replacement, removed_in="0.20.0"
            )
            for key, replacement in removed.items()
            if key in found_keys
        ]
        if cls.KEY_CHILD_NAME in config:
            problems.extend(child_name_problems(str(config[cls.KEY_CHILD_NAME])))

        unsupported = (
            "Invalid nesting transform configuration; supported configuration: "
            f"{', '.join(sorted(supported_keys))}, provided configuration: "
            f"{', '.join(found_keys)}"
        )
        if found_keys - supported_keys - removed.keys():
            return [*problems, unsupported]
        if not found_keys & boundary_keys:
            # a removed key alone is answered by its removal message
            return problems or [unsupported]

        if {cls.KEY_PATH, cls.KEY_STEP}.issubset(found_keys):
            problems.append(
                f"Invalid nesting transform configuration: {cls.KEY_PATH!r} and "
                f"{cls.KEY_STEP!r} are mutually exclusive; supply only one boundary source."
            )

        target_value = config.get(cls.KEY_PATH)
        sources = (
            list(_split_sources(target_value, cls.SOURCE_DELIMITER))
            if target_value
            else []
        )
        sources.extend(cls.referenced_steps(config))

        if not sources:
            key = next(k for k in (cls.KEY_PATH, cls.KEY_STEP) if k in found_keys)
            problems.append(
                f"Invalid nesting transform configuration: no boundary source "
                f"given in {key!r}"
            )

        return problems

    @classmethod
    def validate_directives(
        cls, config: Mapping[str, t.Any], step: LiveStep
    ) -> Sequence[str]:
        """Validate a `nest-from` directive's config at schedule time.

        Parameters
        ----------
        config : Mapping[str, t.Any]
            This directive's own configuration mapping.
        step : LiveStep
            The step the directive is configured on.

        Returns
        -------
        Sequence[str]
        """
        return cls._config_problems(config)

    @classmethod
    def referenced_steps(cls, config: Mapping[str, t.Any]) -> Sequence[str]:
        """Return the steps named by this directive's `step` config, if any.

        Parameters
        ----------
        config : Mapping[str, t.Any]
            This directive's own configuration mapping.

        Returns
        -------
        Sequence[str]
        """
        if not (value := config.get(cls.KEY_STEP)):
            return ()
        return _split_sources(value, cls.SOURCE_DELIMITER)

    def _generate_overrides(self) -> dict[str, t.Any]:
        """Create an overrides dictionary that will result in the modified blueprint.

        NestingDirective creates overrides that set the step's boundary
        forcing.

        Returns
        -------
        dict[str, t.Any]

        Raises
        ------
        NotImplementedError
            If the supplied configuration is not supported, uses a removed
            key, or its value is empty after splitting.
        ValueError
            If the sources hold several children's files and `child_name` is
            not given.
        FileNotFoundError
            If a listed source contains no boundary files (or none for
            `child_name`), or a listed step has no `output` directory.
        CstarError
            If a file a listed step's record lists is missing.
        """
        if problems := self._config_problems(self._config):
            raise NotImplementedError("; ".join(problems))

        files = collect_output_files(
            BoundaryFile,
            ArtifactKind.boundary_forcing,
            self._config.get(self.KEY_PATH),
            self.referenced_steps(self._config),
            self._workplan,
            role=EXTRACT_ROLE,
        )
        children = sorted({f.path.name.partition("_")[0] for f in files})
        if child_name := self._config.get(self.KEY_CHILD_NAME):
            files = [
                f
                for f in files
                if f.path.name.startswith(f"{child_name}{BoundaryFile.SUFFIX}.")
            ]
            if not files:
                raise FileNotFoundError(
                    f"No boundary files for child {child_name!r}; the sources hold "
                    f"boundary files for: {', '.join(children)}"
                )
        elif len(children) > 1:
            raise ValueError(
                f"The boundary sources hold files for several children "
                f"({', '.join(children)}); add `{self.KEY_CHILD_NAME}: <one of them>`"
            )
        self._boundary_files = files

        overrides = BoundaryFileTrxAdapter.adapt(self._boundary_files)

        return overrides

    @t.override
    def verify(self, step: LiveStep) -> None:
        """Refuse boundary files that leave a gap or do not span the step's run.

        Parameters
        ----------
        step : LiveStep
            The step with every directive applied.

        Raises
        ------
        CstarError
            If the boundary files leave a gap, do not span the step's
            `start_date` to `end_date`, or cannot be read.
        """
        verify_source_coverage(
            self.key(),
            self._boundary_files,
            BoundaryFile.TIME_VARIABLE,
            BoundaryFile.LABEL,
            step,
        )

    @t.override
    @staticmethod
    def suffix() -> str:
        """Return a suffix used when persisting a resource modified by this transform.

        Returns
        -------
        str
        """
        return "nfrom"


_CDR_GAS_OUTPUT_HINT: t.Final[str] = (
    "Carbonate sensitivities come from the `_cdrgas` files a UCLA-ROMS run "
    "writes only when MARBL is enabled and its namelist sets "
    "`do_cdr_gas_exch_output` to true (`cdr_gas_exch_output_settings` in a "
    "blueprint's `namelist_overrides`, `cdr_gas_exch_output` in a forge output spec)."
)
"""Appended to not-found errors so users know what the producing step must enable."""


class CarbonateSensitivityDirective(OverrideDirective):
    """A transform that supplies the carbonate sensitivities (`ddic_dco2`,
    `ddic_dalk`) a CDR-lite run reads as surface forcing, from the output of an
    earlier UCLA-ROMS run with MARBL.

    The source is exactly one of `path` (a directory or file) or `step` (a step
    name resolved via the workplan), the same shape used by `NestingDirective`
    for boundary forcing; the directive sets `forcing.carbonate_sensitivity`
    and nothing else, so it composes with the other directives in any order.
    `path` and `step` each accept several sources in one string, separated by
    `;` (surrounding whitespace ignored); the `_cdrgas` files from every listed
    source are combined, in the order given, and every listed source must
    contain such files. The producing step must be a MARBL run whose namelist
    sets `do_cdr_gas_exch_output` for ROMS to write them. Before the run starts,
    `verify` refuses files whose records leave a gap or do not span the step's
    `start_date` to `end_date`.
    """

    REPLACE_LISTS = True

    _files: list[CarbonateSensitivityFile]
    """The `_cdrgas` files `_generate_overrides` collected, for `verify`."""

    KEY_PATH: t.Final[str] = SOURCE_KEY_PATH
    """Key used to specify a path as the source for the carbonate sensitivities."""
    KEY_STEP: t.Final[str] = SOURCE_KEY_STEP
    """Key used to specify a step name as the source for the carbonate sensitivities."""
    SOURCE_DELIMITER: t.Final[str] = SOURCE_DELIMITER
    """Delimiter separating multiple sources in a `path`/`step` value."""

    @classmethod
    def key(cls) -> str:
        return "carbonate-sensitivity-from"

    @classmethod
    def _config_problems(cls, config: Mapping[str, t.Any]) -> list[str]:
        """Return config-shape problems in a `carbonate-sensitivity-from` directive config.

        Parameters
        ----------
        config : Mapping[str, t.Any]
            This directive's own configuration mapping.

        Returns
        -------
        list[str]
        """
        return source_config_problems(config, "carbonate sensitivity")

    @classmethod
    def validate_directives(
        cls, config: Mapping[str, t.Any], step: LiveStep
    ) -> Sequence[str]:
        """Validate a `carbonate-sensitivity-from` directive's config at schedule time.

        Parameters
        ----------
        config : Mapping[str, t.Any]
            This directive's own configuration mapping.
        step : LiveStep
            The step the directive is configured on.

        Returns
        -------
        Sequence[str]
        """
        return cls._config_problems(config)

    @classmethod
    def referenced_steps(cls, config: Mapping[str, t.Any]) -> Sequence[str]:
        """Return the steps named by this directive's `step` config, if any.

        Parameters
        ----------
        config : Mapping[str, t.Any]
            This directive's own configuration mapping.

        Returns
        -------
        Sequence[str]
        """
        return referenced_step_names(config)

    def _generate_overrides(self) -> dict[str, t.Any]:
        """Create an overrides dictionary that will result in the modified blueprint.

        CarbonateSensitivityDirective creates overrides that set the step's
        carbonate sensitivity forcing from the `_cdrgas` files of the
        configured sources.

        Returns
        -------
        dict[str, t.Any]

        Raises
        ------
        NotImplementedError
            If the supplied configuration is not supported, or the value is
            empty after splitting.
        FileNotFoundError
            If a listed source contains no carbonate sensitivity files, or a
            listed step has no `output` directory.
        CstarError
            If a file a listed step's record lists is missing.
        """
        if problems := self._config_problems(self._config):
            raise NotImplementedError("; ".join(problems))

        try:
            self._files = collect_output_files(
                CarbonateSensitivityFile,
                ArtifactKind.gas_exchange,
                self._config.get(self.KEY_PATH),
                self.referenced_steps(self._config),
                self._workplan,
            )
        except FileNotFoundError as err:
            raise FileNotFoundError(f"{err} {_CDR_GAS_OUTPUT_HINT}") from err

        return CarbonateSensitivityTrxAdapter.adapt(self._files)

    @t.override
    def verify(self, step: LiveStep) -> None:
        """Refuse `_cdrgas` files that leave a gap or do not span the step's run.

        Parameters
        ----------
        step : LiveStep
            The step with every directive applied.

        Raises
        ------
        CstarError
            If the files leave a gap, do not span the step's `start_date` to
            `end_date`, lack the forcing time variable, or cannot be read.
        """
        verify_source_coverage(
            self.key(),
            self._files,
            CarbonateSensitivityFile.TIME_VARIABLE,
            CarbonateSensitivityFile.LABEL,
            step,
            missing_hint=CARBONATE_SENSITIVITY_REMEDY,
        )

    @t.override
    @staticmethod
    def suffix() -> str:
        """Return a suffix used when persisting a resource modified by this transform.

        Returns
        -------
        str
        """
        return "csfrom"


_OFFLINE_OUTPUT_HINT: t.Final[str] = (
    "The saved physics comes from the `output_his` (kind `history`) or "
    "`output_avg` (kind `average`) files of an earlier UCLA-ROMS run on the same "
    "grid, which ROMS writes only if the run's namelist enables that stream."
)
"""Appended to not-found errors so users know what the producing step must write."""

OFFLINE_PHYSICS_KINDS: t.Final[
    Mapping[str, tuple[type[TimestampedOutputFile], ArtifactKind]]
] = {
    "history": (HistoryFile, ArtifactKind.history),
    "average": (AverageFile, ArtifactKind.average),
}
"""The streams of an earlier run an offline run can read as its physics, by the
`kind` a directive names: the file type and the kind a step records it under."""

OFFLINE_PHYSICS_DEFAULT_KIND: t.Final[str] = "history"
"""The `kind` an `offline-physics-from` directive takes when it names none."""

OFFLINE_SWFLX_STREAMS: t.Final[
    Mapping[str, tuple[type[TimestampedOutputFile], ArtifactKind]]
] = {
    "history": (SurfaceFluxHistoryFile, ArtifactKind.output),
    "average": (SurfaceFluxAverageFile, ArtifactKind.output),
}
"""The surface-flux streams of an earlier run that hold the saved rain minus
evaporation (`swflx`), by the `swflx` value a directive names: the file type and
the kind a step records it under (these streams have no kind of their own)."""

_OFFLINE_SWFLX_HINT: t.Final[str] = (
    "The saved swflx comes from the `output_flx_his` (`swflx: history`) or "
    "`output_flx_avg` (`swflx: average`) files of the earlier UCLA-ROMS run, "
    "which ROMS writes only if the run's namelist sets "
    "`surf_flx_output_settings.wrt_swflx` (and `sflx_avg = .true.` for the average)."
)
"""Appended to not-found errors so users know what the producing step must write."""

_OFFLINE_SWFLX_START_HINT: t.Final[str] = (
    "the online run writes its first swflx record one output period after its "
    "start, and ROMS needs one at or before the offline run's start: start the "
    "offline run at or after that record"
)
"""Added to the coverage error of the saved swflx files that start after the run."""


class OfflinePhysicsDirective(OverrideDirective):
    """A transform that supplies the saved physics an offline run reads (ucla-roms
    offline branch), from the history or average output of an earlier UCLA-ROMS run
    on the same grid.

    The source is exactly one of `path` (a directory or file) or `step` (a step
    name resolved via the workplan), each accepting several sources separated by
    `;`, as for `carbonate-sensitivity-from`. The optional `kind` is `history`
    (the default, `output_his` files) or `average` (`output_avg` files). The
    optional `swflx` (`history` or `average`) names the surface-flux stream
    (`output_flx_his` or `output_flx_avg` files, from the same sources) that
    holds the saved rain minus evaporation an offline run reads with
    `offline_settings.offline_read_swflx`; it is required exactly when the
    blueprint's `namelist_overrides` set that to true. The directive sets
    `forcing.offline_physics` (the physics files, then the swflx files) and
    nothing else, so it composes with the other directives in any order. Before
    the run starts, `verify` refuses files without a record at or before the
    step's `start_date` and one strictly after its `end_date`, on the time
    variable `offline_settings.offline_time_name` (`ocean_time`, in seconds, hours
    or days by its units), or whose records leave a gap; the swflx files are
    checked the same way on their own. `verify` and the per-run choice of files
    read `offline_time_name` from the blueprint's `namelist_overrides` only: set
    only in the namelist file, physics without `ocean_time` are staged whole and
    `verify` refuses them.
    """

    REPLACE_LISTS = True

    _files: Sequence[TimestampedOutputFile]
    """The physics files `_generate_overrides` collected, for `verify`."""
    _swflx_files: Sequence[TimestampedOutputFile] = ()
    """The swflx files `_generate_overrides` collected, for `verify`."""

    KEY_PATH: t.Final[str] = SOURCE_KEY_PATH
    """Key used to specify a path as the source of the saved physics."""
    KEY_STEP: t.Final[str] = SOURCE_KEY_STEP
    """Key used to specify a step name as the source of the saved physics."""
    KEY_KIND: t.Final[str] = "kind"
    """Key used to choose the stream of the source (`OFFLINE_PHYSICS_KINDS`)."""
    KEY_SWFLX: t.Final[str] = "swflx"
    """Key used to name the surface-flux stream that holds the saved swflx
    (`OFFLINE_SWFLX_STREAMS`)."""

    @classmethod
    def key(cls) -> str:
        return "offline-physics-from"

    @staticmethod
    def _choice_problems(
        key: str, value: t.Any, allowed: Mapping[str, t.Any]
    ) -> list[str]:
        """Return the problem, if any, with `value` of `key` not naming one of `allowed`."""
        if isinstance(value, str) and value in allowed:
            return []
        return [
            f"Invalid offline physics transform configuration: {key!r} is "
            f"{value!r}; use one of {', '.join(allowed)}"
        ]

    @classmethod
    def _config_problems(cls, config: Mapping[str, t.Any]) -> list[str]:
        """Return config-shape problems in an `offline-physics-from` directive config.

        Parameters
        ----------
        config : Mapping[str, t.Any]
            This directive's own configuration mapping.

        Returns
        -------
        list[str]
        """
        problems = source_config_problems(
            config, "offline physics", (cls.KEY_KIND, cls.KEY_SWFLX)
        )
        problems += cls._choice_problems(
            cls.KEY_KIND,
            config.get(cls.KEY_KIND, OFFLINE_PHYSICS_DEFAULT_KIND),
            OFFLINE_PHYSICS_KINDS,
        )
        if cls.KEY_SWFLX in config:
            problems += cls._choice_problems(
                cls.KEY_SWFLX, config[cls.KEY_SWFLX], OFFLINE_SWFLX_STREAMS
            )
        return problems

    @classmethod
    def validate_directives(
        cls, config: Mapping[str, t.Any], step: LiveStep
    ) -> Sequence[str]:
        """Validate an `offline-physics-from` directive's config at schedule time.

        Parameters
        ----------
        config : Mapping[str, t.Any]
            This directive's own configuration mapping.
        step : LiveStep
            The step the directive is configured on.

        Returns
        -------
        Sequence[str]
        """
        return cls._config_problems(config)

    @classmethod
    def referenced_steps(cls, config: Mapping[str, t.Any]) -> Sequence[str]:
        """Return the steps named by this directive's `step` config, if any.

        Parameters
        ----------
        config : Mapping[str, t.Any]
            This directive's own configuration mapping.

        Returns
        -------
        Sequence[str]
        """
        return referenced_step_names(config)

    def _generate_overrides(self) -> dict[str, t.Any]:
        """Create the overrides that set the step's `forcing.offline_physics` from
        the files of the configured kind of the configured sources.

        Returns
        -------
        dict[str, t.Any]

        Raises
        ------
        NotImplementedError
            If the supplied configuration is not supported.
        FileNotFoundError
            If a listed source contains no such files, or a listed step has no
            `output` directory.
        CstarError
            If a file a listed step's record lists is missing.
        """
        if problems := self._config_problems(self._config):
            raise NotImplementedError("; ".join(problems))

        file_cls, kind = OFFLINE_PHYSICS_KINDS[
            self._config.get(self.KEY_KIND, OFFLINE_PHYSICS_DEFAULT_KIND)
        ]
        try:
            self._files = collect_output_files(
                file_cls,
                kind,
                self._config.get(self.KEY_PATH),
                self.referenced_steps(self._config),
                self._workplan,
            )
        except FileNotFoundError as err:
            raise FileNotFoundError(f"{err} {_OFFLINE_OUTPUT_HINT}") from err

        self._swflx_files = ()
        if (stream := self._config.get(self.KEY_SWFLX)) is not None:
            swflx_cls, swflx_kind = OFFLINE_SWFLX_STREAMS[stream]
            try:
                self._swflx_files = collect_output_files(
                    swflx_cls,
                    swflx_kind,
                    self._config.get(self.KEY_PATH),
                    self.referenced_steps(self._config),
                    self._workplan,
                )
            except FileNotFoundError as err:
                raise FileNotFoundError(f"{err} {_OFFLINE_SWFLX_HINT}") from err

        return _forcing_data_overrides(
            "offline_physics", _data_files([*self._files, *self._swflx_files])
        )

    @t.override
    def verify(self, step: LiveStep) -> None:
        """Refuse files that leave a gap or have no record at or before the step's
        `start_date` and one strictly after its `end_date`.

        Parameters
        ----------
        step : LiveStep
            The step with every directive applied.

        Raises
        ------
        CstarError
            If the files do not cover the run that way, lack the time variable,
            have units ROMS does not read, or cannot be read; or if the directive's
            `swflx` and the blueprint's ``offline_settings.offline_read_swflx``
            disagree.
        """
        overrides = t.cast("UclaRomsBlueprint", step.blueprint).namelist_overrides
        time_name = offline_time_name(overrides)
        read_swflx = offline_read_swflx_of(overrides)
        if read_swflx is None:
            pass  # the run's prechecks report the invalid settings
        elif self._swflx_files and not read_swflx:
            raise CstarError(
                f"The `{self.key()}` directive names {self.KEY_SWFLX}: "
                f"{self._config[self.KEY_SWFLX]}, but the blueprint does not set "
                "offline_settings.offline_read_swflx = true in namelist_overrides, "
                f"so ROMS would not read the {OFFLINE_SWFLX_VARIABLE}. Set it, or "
                f"remove {self.KEY_SWFLX} from the directive."
            )
        elif read_swflx and not self._swflx_files:
            raise CstarError(
                "The blueprint sets offline_settings.offline_read_swflx = true, but "
                f"the `{self.key()}` directive names no {self.KEY_SWFLX} (it "
                "replaces forcing.offline_physics, so the run would have no "
                f"{OFFLINE_SWFLX_VARIABLE}). Add `{self.KEY_SWFLX}: history` or "
                f"`{self.KEY_SWFLX}: average` to the directive, or set "
                "offline_read_swflx = false."
            )
        if self._swflx_files:
            verify_source_coverage(
                self.key(),
                self._swflx_files,
                time_name,
                f"offline {OFFLINE_SWFLX_VARIABLE}",
                step,
                missing_hint=(
                    f"ROMS reads the saved {OFFLINE_SWFLX_VARIABLE} on "
                    f"{time_name!r}: set offline_settings.offline_time_name (in "
                    "namelist_overrides) to the time variable of the files."
                ),
                by_units=True,
                record_after_end=True,
                late_start_hint=_OFFLINE_SWFLX_START_HINT,
            )
        verify_source_coverage(
            self.key(),
            self._files,
            time_name,
            "offline physics",
            step,
            missing_hint=(
                f"ROMS reads the saved physics on {time_name!r}: set "
                "offline_settings.offline_time_name (in namelist_overrides) to the "
                "time variable of the files."
            ),
            by_units=True,
            record_after_end=True,
        )

    @t.override
    @staticmethod
    def suffix() -> str:
        """Return a suffix used when persisting a resource modified by this transform.

        Returns
        -------
        str
        """
        return "opfrom"


_FLUX_CORRECTION_HINT: t.Final[str] = (
    f"The correction file comes from a `{Application.FLUX_CORRECTION}` step, which "
    f"writes `{FLUX_CORRECTION_FILENAME}` into its `output` directory."
)
"""Appended to not-found errors so users know what the producing step must write."""


class FluxCorrectionDirective(OverrideDirective):
    """A transform that supplies the barotropic flux correction an offline run
    reads with ``offline_settings.offline_flux_cor`` (ucla-roms offline branch),
    from the correction file a `flux_correction` step wrote.

    The source is exactly one of `path` (the file, or the directory holding
    `flux_correction.nc`) or `step` (a `flux_correction` step resolved via the
    workplan); unlike the other sources, only one is read, because ROMS reads
    exactly one correction file. The directive sets
    `forcing.offline_flux_correction` and
    ``offline_settings.offline_flux_cor = .true.`` and nothing else, so it
    composes with the other directives in any order. The file's time step, surface
    flux, variables and ``cor_time`` records are checked against the run by the
    offline step's own setup, before ROMS is built or run.
    """

    REPLACE_LISTS = True

    KEY_PATH: t.Final[str] = SOURCE_KEY_PATH
    """Key used to specify a path as the source of the correction file."""
    KEY_STEP: t.Final[str] = SOURCE_KEY_STEP
    """Key used to specify a `flux_correction` step as the source of the correction file."""

    @classmethod
    def key(cls) -> str:
        return "flux-correction-from"

    @classmethod
    def _config_problems(cls, config: Mapping[str, t.Any]) -> list[str]:
        """Return config-shape problems in a `flux-correction-from` directive config.

        Parameters
        ----------
        config : Mapping[str, t.Any]
            This directive's own configuration mapping.

        Returns
        -------
        list[str]
        """
        problems = source_config_problems(config, "flux correction")
        for key in (cls.KEY_PATH, cls.KEY_STEP):
            if len(_split_sources(config.get(key) or "", SOURCE_DELIMITER)) > 1:
                problems.append(
                    f"Invalid flux correction transform configuration: {key!r} "
                    f"lists several sources, but ROMS reads exactly one correction "
                    f"file; name one."
                )
        return problems

    @classmethod
    def validate_directives(
        cls, config: Mapping[str, t.Any], step: LiveStep
    ) -> Sequence[str]:
        """Validate a `flux-correction-from` directive's config at schedule time.

        Parameters
        ----------
        config : Mapping[str, t.Any]
            This directive's own configuration mapping.
        step : LiveStep
            The step the directive is configured on.

        Returns
        -------
        Sequence[str]
        """
        return cls._config_problems(config)

    @classmethod
    def referenced_steps(cls, config: Mapping[str, t.Any]) -> Sequence[str]:
        """Return the step named by this directive's `step` config, if any.

        Parameters
        ----------
        config : Mapping[str, t.Any]
            This directive's own configuration mapping.

        Returns
        -------
        Sequence[str]
        """
        return referenced_step_names(config)

    def _file_of_step(self, name: str) -> Path:
        """Locate the correction file a `flux_correction` step wrote.

        Parameters
        ----------
        name : str
            The name of the step.

        Returns
        -------
        Path

        Raises
        ------
        CstarError
            If the step is not a `flux_correction` step, its record lists more
            than one correction file, or a file it lists is missing.
        FileNotFoundError
            If the step has no `output` directory or no correction file in it.
        """
        workplan = self.workplan
        producer = lookup_step(workplan, name)
        if producer.application != Application.FLUX_CORRECTION:
            raise CstarError(
                f"The `{self.key()}` directive names step {name!r}, which runs "
                f"{producer.application!r}. {_FLUX_CORRECTION_HINT}"
            )
        root = resolve_step_root(workplan, name)
        output_dir = _require_step_output_dir(root, name)
        # resolved, so a linked directory reads the record of the step it links to
        recorded = recorded_files_in(
            output_dir.resolve(),
            ArtifactKind.analysis,
            lambda path: path,
            role=FLUX_CORRECTION_ROLE,
        )
        if len(recorded) > 1:
            names = ", ".join(path.name for path in recorded)
            raise CstarError(
                f"The record of step {name!r} lists {len(recorded)} flux correction "
                f"files ({names}), but ROMS reads exactly one."
            )
        if recorded:
            require_recorded_files(root, recorded)
            return recorded[0]
        if not (found := output_dir / FLUX_CORRECTION_FILENAME).is_file():
            raise FileNotFoundError(
                f"Step {name!r} has no {FLUX_CORRECTION_FILENAME} in {output_dir}; it "
                f"may not have run yet. {_FLUX_CORRECTION_HINT}"
            )
        return found

    def _file_of_path(self, value: str) -> Path:
        """Locate the correction file `path` names, directly or in its directory.

        Parameters
        ----------
        value : str
            The directive's `path` value.

        Returns
        -------
        Path

        Raises
        ------
        FileNotFoundError
            If there is no such file.
        """
        path = Path(value.strip()).expanduser()
        found = path / FLUX_CORRECTION_FILENAME if path.is_dir() else path
        if not found.is_file():
            raise FileNotFoundError(
                f"No flux correction file at {found}. {_FLUX_CORRECTION_HINT}"
            )
        return found

    def _generate_overrides(self) -> dict[str, t.Any]:
        """Create the overrides that list the correction file and turn the correction on.

        Returns
        -------
        dict[str, t.Any]

        Raises
        ------
        NotImplementedError
            If the supplied configuration is not supported.
        FileNotFoundError
            If the source holds no correction file, or the step has no `output`
            directory.
        CstarError
            If the step is not a `flux_correction` step, or a file its record
            lists is missing.
        """
        if problems := self._config_problems(self._config):
            raise NotImplementedError("; ".join(problems))

        if path_value := self._config.get(self.KEY_PATH):
            file = self._file_of_path(str(path_value))
        else:
            (name,) = self.referenced_steps(self._config)
            file = self._file_of_step(name)

        return {
            **_forcing_data_overrides("offline_flux_correction", [(file, False)]),
            "namelist_overrides": {"offline_settings": {"offline_flux_cor": True}},
        }

    @t.override
    @staticmethod
    def suffix() -> str:
        """Return a suffix used when persisting a resource modified by this transform.

        Returns
        -------
        str
        """
        return "fcfrom"


DirectiveConfig.register(ContinuanceDirective.key(), ContinuanceDirective)
DirectiveConfig.register(NestingDirective.key(), NestingDirective)
DirectiveConfig.register(
    CarbonateSensitivityDirective.key(), CarbonateSensitivityDirective
)
DirectiveConfig.register(OfflinePhysicsDirective.key(), OfflinePhysicsDirective)
DirectiveConfig.register(FluxCorrectionDirective.key(), FluxCorrectionDirective)
