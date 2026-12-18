import asyncio
import os
import typing as t
from importlib.metadata import PackageNotFoundError
from importlib.metadata import version as _pkg_version
from pathlib import Path

import typer
from pydantic import ValidationError

import cstar
from cstar.applications.core import (
    BuildSupport,
    RunnerRequest,
    get_app_for_blueprint,
)
from cstar.base.env import ENV_CSTAR_LOG_LEVEL, get_env_item
from cstar.base.exceptions import CstarError
from cstar.base.log import get_logger
from cstar.base.provenance import ROMS_TOOLS
from cstar.base.utils import utc_now
from cstar.cli.common import (
    DEFAULT_LOG_LEVEL_CHOICE,
    SCHEMA_ERRORS,
    LogLevelOption,
    format_validation_errors,
    localize_and_migrate,
    report_schema_error,
)
from cstar.entrypoint.config import get_service_config
from cstar.entrypoint.requeue import (
    RequeueAction,
    requeue_action,
    restart_count,
)
from cstar.entrypoint.segment_guard import (
    SegmentGuardError,
    SegmentGuardStop,
    check_predecessor,
)
from cstar.entrypoint.utils import (
    ARG_AFTER_JOB,
    ARG_AFTER_JOB_HELP,
    ARG_AFTER_STEP_DIR,
    ARG_AFTER_STEP_DIR_HELP,
    ARG_BUILD_PINS,
    ARG_BUILD_PINS_HELP,
    ARG_CLOBBER,
    ARG_CLOBBER_HELP,
    ARG_DIRECTIVES_URI_LONG,
    ARG_DIRECTIVES_URI_SHORT,
    ARG_PRE_RUN,
    ARG_PRE_RUN_HELP,
    ARG_REBUILD_REQUEST,
    ARG_REBUILD_REQUEST_HELP,
    ARG_RESUME,
    ARG_RESUME_HELP,
    ARG_STEP,
    ARG_STEP_HELP,
    ARG_VERBOSE,
    ARG_VERBOSE_HELP,
)
from cstar.execution.file_system import is_remote_resource, local_copy
from cstar.execution.handler import ExecutionStatus
from cstar.orchestration.manifest import (
    DOCUMENT_READ_ERRORS,
    finalize_standalone_run,
    read_step_progress,
)
from cstar.orchestration.models import DeferredBlueprintRef
from cstar.orchestration.serialization import (
    deserialize,
    load_blueprint,
    validate_serialized_entity,
)
from cstar.orchestration.transforms import DirectiveConfig, resolve_deferred_blueprint

if t.TYPE_CHECKING:
    from cstar.applications.core import ApplicationDefinition


CMD_NAME: t.Final[str] = "run"
CMD_HELP: t.Final[str] = (
    "Execute a blueprint here, in the foreground, and wait for it. Use `cstar "
    "blueprint submit` to run it as a scheduler job. Pass --resume to continue "
    "a prior attempt lost or interrupted mid-run, in place, without needing a "
    "workplan or run-id."
)

app = typer.Typer()
log = get_logger(__name__)


def _log_startup_versions() -> None:
    """Best-effort startup log line recording installed CWorthy library versions,
    so a run's own log records what generated it.
    """
    versions = [f"cstar-ocean=={cstar.__version__}"]
    # roms-tools is optional in a given environment -- log it only if
    # installed. Forge is in-tree now, so its version is cstar-ocean's.
    try:
        versions.append(f"{ROMS_TOOLS}=={_pkg_version(ROMS_TOOLS)}")
    except PackageNotFoundError:
        pass
    log.info("Versions: %s", ", ".join(versions))


def path_callback(
    ctx: typer.Context,
    path: str,
) -> str:
    """Validate the blueprint content after typer has parsed the path.

    Additionally, loads the blueprint, performs automatic schema migration
    if necessary, and stores the updated blueprint in the context for later
    use. An up-to-date blueprint is used as-is; set `CSTAR_DISABLE_MIGRATION`
    to fail instead of migrating when the blueprint is not current.
    `--verbose` (an option, so already in `ctx.params`) selects the detailed
    display of a planned migration.

    Parameters
    ----------
    ctx : typer.Context
        The context of the command.
    path : str
        The path to the blueprint.

    Returns
    -------
    str
        The path to the blueprint (or the newly migrated blueprint file).
    """
    if DeferredBlueprintRef.matches(path):
        ref = DeferredBlueprintRef.from_uri(path)
        try:
            path = str(resolve_deferred_blueprint(ref))
        except (CstarError, RuntimeError) as ex:
            print(f"Unable to resolve deferred blueprint: {ex}")
            raise typer.Exit(code=1) from ex

        msg = f"Resolved deferred blueprint from step {ref.from_step!r} to {path!r}"
        log.info(msg)

    try:
        localized_path, _ = localize_and_migrate(
            path, verbose=ctx.params.get("verbose", False)
        )
        return str(localized_path)
    except SCHEMA_ERRORS as ex:
        report_schema_error(path, ex)
    except FileNotFoundError as ex:
        msg = f"Blueprint file not found: {ex.filename}"
        raise typer.BadParameter(msg) from ex
    except ValidationError as ex:
        errors = format_validation_errors(ex)
        msg = f"Blueprint {path!r} is invalid. Details: {errors}"
        raise typer.BadParameter(msg) from ex


def _validate_directive_file(path: str) -> None:
    """Confirm the directive file exists and contains valid directive content.

    Parameters
    ----------
    path : str
        The path to the directive file to validate.

    Raises
    ------
    FileNotFoundError
        If no file exists at the supplied path.
    ValueError | ValidationError
        If the file does not contain valid directive content.
    """
    with local_copy(path) as local_path:
        # deserialize content to validate
        _ = deserialize(local_path, DirectiveConfig)


def directives_callback(path: str | None) -> str | None:
    """Validate the directive content after typer has parsed the path.

    A step's directive file is written when the step is submitted, so it can
    be lost while the step waits in a scheduler queue. A missing file is
    restored from the workplan recorded for the run before the content is
    validated.

    Parameters
    ----------
    path : str
        The path to the directive file to validate.

    Returns
    -------
    str.
    """
    if path is None:
        return path

    try:
        try:
            _validate_directive_file(path)
        except FileNotFoundError:
            try:
                DirectiveConfig.restore_directive_file(path)
            except CstarError as ex:
                msg = (
                    f"Directive file not found: {path}. It could not be restored: {ex}"
                )
                raise typer.BadParameter(msg) from ex

            _validate_directive_file(path)
    except FileNotFoundError as ex:
        msg = f"Directive file not found: {path}"
        raise typer.BadParameter(msg) from ex
    except (ValueError, ValidationError) as ex:
        msg = f"Directive file {path!r} is malformed: {ex}"
        raise typer.BadParameter(msg) from ex

    return path


def _requeue_flags(
    uri: str,
    app_config: "ApplicationDefinition[t.Any, t.Any]",
    *,
    step: str,
    resume: bool,
    clobber: bool,
    pre_run: bool,
) -> tuple[bool, bool]:
    """Turn a SLURM requeue of a staged step into a resume.

    SLURM reruns the job script as written, so a requeued step arrives with the
    flags of its first run, and its own staged directory would stop it or, with
    `--clobber`, be deleted. See `cstar.entrypoint.requeue`.

    Returns
    -------
    tuple[bool, bool]
        The `resume` and `clobber` flags to run with.
    """
    # a `--pre-run` stages and stops, so its rerun has no run to resume
    if pre_run or restart_count(os.environ) <= 0:
        return resume, clobber
    try:
        with local_copy(uri) as local_path:
            bp = load_blueprint(
                local_path, app_config.blueprint, anchor=not is_remote_resource(uri)
            )
        progress = read_step_progress(bp.effective_working_dir, tolerant=True)
    except (*DOCUMENT_READ_ERRORS, ValidationError) as ex:
        # the run itself reports an unreadable blueprint; no marker means no override
        log.debug("No requeue decision: cannot read the step's progress marker: %s", ex)
        return resume, clobber

    action = requeue_action(os.environ, progress, resumable=app_config.resumable)
    if action is RequeueAction.REFUSE:
        print(
            f"Step {step or bp.name!r} was staged by this job "
            f"({progress.execution.job_id if progress else ''}) before SLURM "
            f"requeued it, and application {app_config.name!r} cannot resume. "
            "Not restarting over its output: rerun it with `--clobber` "
            "(`cstar workplan submit ... --clobber`)."
        )
        raise typer.Exit(code=1)
    if action is RequeueAction.RESUME:
        log.info(
            "SLURM requeued this job after it staged step %r: resuming from the "
            "staged working directory%s.",
            step or bp.name,
            " and ignoring --clobber" if clobber else "",
        )
        return True, False
    return resume, clobber


@app.command(name=CMD_NAME, help=CMD_HELP)
def run(
    ctx: typer.Context,
    uri: t.Annotated[
        str,
        typer.Argument(
            help="The URI (or path) to the blueprint to execute",
            callback=path_callback,
        ),
    ],
    log_level: LogLevelOption = DEFAULT_LOG_LEVEL_CHOICE,
    clobber: t.Annotated[
        bool,
        typer.Option(ARG_CLOBBER, help=ARG_CLOBBER_HELP),
    ] = False,
    directive_uri: t.Annotated[
        str | None,
        typer.Option(
            ARG_DIRECTIVES_URI_LONG,
            ARG_DIRECTIVES_URI_SHORT,
            help="The URI (or path) to a file containing directive configuration to be applied.",
            callback=directives_callback,
        ),
    ] = None,
    verbose: t.Annotated[
        bool,
        typer.Option(
            ARG_VERBOSE,
            help=ARG_VERBOSE_HELP,
        ),
    ] = False,
    resume: t.Annotated[
        bool,
        typer.Option(ARG_RESUME, help=ARG_RESUME_HELP),
    ] = False,
    pre_run: t.Annotated[
        bool,
        typer.Option(ARG_PRE_RUN, help=ARG_PRE_RUN_HELP),
    ] = False,
    step: t.Annotated[
        str,
        typer.Option(ARG_STEP, help=ARG_STEP_HELP),
    ] = "",
    build_pins: t.Annotated[
        Path | None,
        typer.Option(ARG_BUILD_PINS, help=ARG_BUILD_PINS_HELP, hidden=True),
    ] = None,
    rebuild_request: t.Annotated[
        str,
        typer.Option(ARG_REBUILD_REQUEST, help=ARG_REBUILD_REQUEST_HELP, hidden=True),
    ] = "",
    after_job: t.Annotated[
        str,
        typer.Option(ARG_AFTER_JOB, help=ARG_AFTER_JOB_HELP, hidden=True),
    ] = "",
    after_step_dir: t.Annotated[
        Path | None,
        typer.Option(ARG_AFTER_STEP_DIR, help=ARG_AFTER_STEP_DIR_HELP, hidden=True),
    ] = None,
) -> None:
    """Execute a blueprint here, in the foreground, and wait for it.

    Use `cstar blueprint submit` to run it as a scheduler job.

    Pass `--resume` to continue a prior attempt lost or interrupted mid-run:
    the run continues in place, from the blueprint's working directory,
    without needing a workplan or run-id. Only applications that declare
    themselves resumable accept the flag.

    Pass `--pre-run` to stage, build and prepare the run without launching the
    model; a later `--resume` launches it from the prepared working directory.
    Only applications that declare themselves pre-runnable accept the flag.
    """
    _log_startup_versions()

    bp_path = Path(uri)
    app_config = get_app_for_blueprint(bp_path)

    after_half_given = bool(after_job) != (after_step_dir is not None)
    problems = [
        msg
        for condition, msg in (
            (resume and clobber, f"{ARG_RESUME} cannot be combined with {ARG_CLOBBER}"),
            (
                resume and not app_config.resumable,
                f"application {app_config.name!r} does not support {ARG_RESUME}",
            ),
            (pre_run and resume, f"{ARG_PRE_RUN} cannot be combined with {ARG_RESUME}"),
            (
                pre_run and not app_config.pre_runnable,
                f"application {app_config.name!r} does not support {ARG_PRE_RUN}",
            ),
            (
                build_pins is not None
                and app_config.build_support is not BuildSupport.AHEAD,
                f"application {app_config.name!r} does not support {ARG_BUILD_PINS}",
            ),
            (
                bool(rebuild_request)
                and app_config.build_support is not BuildSupport.AHEAD,
                f"application {app_config.name!r} does not support "
                f"{ARG_REBUILD_REQUEST}",
            ),
            (
                after_half_given,
                f"{ARG_AFTER_JOB} and {ARG_AFTER_STEP_DIR} must be given together",
            ),
        )
        if condition
    ]
    if problems:
        raise typer.BadParameter(
            "; ".join(problems),
            param_hint=(
                ARG_AFTER_JOB
                if after_half_given
                else ARG_BUILD_PINS
                if build_pins is not None
                else ARG_REBUILD_REQUEST
                if rebuild_request
                else ARG_PRE_RUN
                if pre_run
                else ARG_RESUME
            ),
        )

    name = f"{app_config.name}_runner"
    service_cfg = get_service_config(get_env_item(ENV_CSTAR_LOG_LEVEL).value, name=name)

    msg = f"Executing {app_config.name!r} blueprint in a {type(app_config.runner).__name__} service"
    log.debug(msg)

    result = validate_serialized_entity(bp_path, app_config.blueprint)
    if not result.is_valid:
        print(result.error_msg)
        raise typer.Exit(code=1)

    if after_step_dir is not None:
        try:
            check_predecessor(after_job, after_step_dir, os.environ)
        except SegmentGuardStop as ex:
            raise typer.Exit(code=1) from ex
        except SegmentGuardError as ex:
            raise typer.BadParameter(str(ex), param_hint=ARG_AFTER_JOB) from ex

    if directive_uri:
        try:
            uri = DirectiveConfig.apply_directives(directive_uri, uri)
        except CstarError as ex:
            print(f"Unable to apply directives: {ex}")
            raise typer.Exit(code=1) from ex

    # after the directives, which can move the working directory the marker is in
    resume, clobber = _requeue_flags(
        uri, app_config, step=step, resume=resume, clobber=clobber, pre_run=pre_run
    )

    request = RunnerRequest(
        uri,
        app_config.blueprint,
        resume=resume,
        pre_run=pre_run,
        clobber=clobber,
        step=step,
        build_pins=build_pins,
        rebuild_request=rebuild_request,
    )

    try:
        runner = app_config.runner(request, service_cfg)
        started_at = utc_now()
        asyncio.run(runner.execute())
    except CstarError as ex:
        print(f"Unable to run the blueprint: {ex}")
        raise typer.Exit(code=1) from ex

    # a workplan step (always passed `--step`) is recorded by the orchestrator's
    # manifest instead
    if not step:
        try:
            finalize_standalone_run(runner.blueprint, started_at=started_at)
        except Exception as ex:
            log.warning(f"Unable to write the run manifest: {ex}")

    if runner.result and runner.result.errors:
        print(f"Errors occurred: {', '.join(runner.result.errors)}")

    if runner.outcome != ExecutionStatus.COMPLETED:
        print("Blueprint execution failed")
        raise typer.Exit(code=1)

    print("Blueprint execution completed")


if __name__ == "__main__":
    typer.run(run)
