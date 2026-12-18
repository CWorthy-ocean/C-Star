import typing as t

from cstar.base.env import ENV_CSTAR_PROJECT_HOME

ARG_CLOBBER: t.Final[str] = "--clobber"
ARG_CLOBBER_HELP: t.Final[str] = (
    "Set this flag to remove any pre-existing files in the working directory."
)
ARG_CLOBBER_WORKPLAN_HELP: t.Final[str] = (
    "Name of a step whose prior state should be cleared and re-executed on "
    "rerun, or 'all' to clobber every step. A step still queued or running is "
    "cancelled first. Repeatable. Accepts the step name or its slugified form."
)
ARG_RUN_ID: t.Final[str] = "--run-id"
"""Option naming an execution of a workplan."""
ARG_RESUME: t.Final[str] = "--resume"
ARG_RESUME_HELP: t.Final[str] = (
    "Resume the prior attempt found in the blueprint's working directory instead "
    "of starting fresh: previously staged inputs, cloned codebases and the compiled "
    "executable are reused and the run continues from the last usable restart. "
    "Only applications that declare themselves resumable accept this flag; it "
    "cannot be combined with --clobber."
)
ARG_RESUME_WORKPLAN_HELP: t.Final[str] = (
    "Re-enter a prior run and resume its failed steps in place. Identify the run "
    "with --run-id, or with the workplan path it was started from (the run-id is "
    "derived from the workplan name as on the first run; the file must be "
    "unchanged since). Failed steps whose application supports resume continue "
    "from their last usable restart; failed steps of other applications are re-run "
    "from scratch with a warning; completed steps are reused. Cannot be combined "
    "with --clobber, --var or --varfile."
)
OPT_CLOBBER_ALL: t.Final[str] = "all"
"""Reserved `--clobber` value that selects every step in the workplan. It
shadows any step literally named `all`, which can therefore never be targeted
individually by name."""

ARG_PRE_RUN: t.Final[str] = "--pre-run"
ARG_PRE_RUN_HELP: t.Final[str] = (
    "Perform every stage before the model launch -- stage inputs, clone and "
    "compile the codebases, generate and validate the namelist -- then exit "
    "without launching the model. The working directory is left in place so a "
    "later --resume run attaches to it instead of redoing the work."
)
ARG_BUILD_FIRST: t.Final[str] = "--build-first"
ARG_BUILD_FIRST_HELP: t.Final[str] = (
    "Experimental. Build each step's model on this host before any job is "
    "queued, once per distinct build, into C-Star's shared build cache; each job "
    "copies its build from there instead of compiling. Steps whose application "
    "has nothing to compile are left alone. Cannot be combined with --pre-run."
)
ARG_BUILD_PINS: t.Final[str] = "--build-pins"
ARG_BUILD_PINS_HELP: t.Final[str] = (
    "Experimental. The run's build pin directory, given by the workflow; a step "
    "that adopts the run's pinned build copies it from C-Star's shared build "
    "cache instead of compiling, and pins the build it adopts or makes when the "
    "run has none yet. Ignored with --resume."
)
ARG_AFTER_JOB: t.Final[str] = "--after-job"
ARG_AFTER_JOB_HELP: t.Final[str] = (
    "Experimental. The SLURM job id of the segment this task of a job array "
    "follows, as <array>_<k> for an array task (never its raw id). Unless "
    "that job completed, the run stops before it starts and cancels this "
    "task and the later ones. Needs --after-step-dir."
)
ARG_AFTER_STEP_DIR: t.Final[str] = "--after-step-dir"
ARG_AFTER_STEP_DIR_HELP: t.Final[str] = (
    "Experimental. The working directory of the segment named by --after-job; "
    "its step record there, along with what squeue and sacct report, tells "
    "how that job ended. Needs --after-job."
)
ARG_REBUILD: t.Final[str] = "--rebuild"
ARG_REBUILD_HELP: t.Final[str] = (
    "Compile ROMS afresh for this submission instead of reusing a matching build "
    "from the build cache: the first step that builds replaces the cached build, "
    "and the run's later steps use the new one."
)
ARG_REBUILD_REQUEST: t.Final[str] = "--rebuild-request"
ARG_REBUILD_REQUEST_HELP: t.Final[str] = (
    "Experimental. The submit's request for a fresh build (from --rebuild on submit)."
)
ARG_STEP: t.Final[str] = "--step"
ARG_STEP_HELP: t.Final[str] = (
    "The name of the workplan step this run executes; recorded in the step record."
)
ARG_PRE_RUN_WORKPLAN_HELP: t.Final[str] = (
    "Perform every stage before the model launch for each step -- stage inputs, "
    "clone and compile, generate and validate the namelist -- without launching "
    "any model. Steps run locally even on scheduler systems, so this is suitable "
    "for a login node. Steps whose application does not support it, or whose "
    "inputs are produced by another step, are skipped and reported. Re-run the "
    "workplan without this flag (same run-id) to attach to the prepared "
    "directories and launch. The command waits for the preparation to finish "
    "and exits non-zero if a step fails."
)
ARG_RESUME_BLUEPRINT_SUBMIT_HELP: t.Final[str] = (
    "Re-enter the prior run of this blueprint (see --run-id) and resume its failed "
    "step in place. An application that supports resume continues from its last "
    "usable restart; any other is re-run from scratch with a warning. Cannot be "
    "combined with --clobber or --pre-run."
)
ARG_PRE_RUN_BLUEPRINT_SUBMIT_HELP: t.Final[str] = (
    "Perform every stage before the model launch -- stage inputs, clone and "
    "compile, generate and validate the namelist -- without launching the model. "
    "The step runs locally even on scheduler systems, so this is suitable for a "
    "login node. Submit the blueprint again without this flag (same run-id) to "
    "attach to the prepared directory and launch. The command waits for the "
    "preparation to finish and exits non-zero if it fails."
)

ARG_DRY_RUN: t.Final[str] = "--dry-run"
ARG_DRY_RUN_HELP: t.Final[str] = "Show what would be done without doing it."

ARG_YES: t.Final[str] = "--yes"
"""Option that accepts every prompt without user interaction."""

ARG_SYSTEM_FILE: t.Final[str] = "--system-file"
ARG_SYSTEM_FILE_HELP: t.Final[str] = (
    "A system file (YAML) that describes this machine. The setup uses it, and "
    "places it in a catalog C-Star reads unless it is in one already."
)
"""Option that names a system file for the setup to use."""

ARG_CATALOG: t.Final[str] = "--catalog"
ARG_CATALOG_HELP: t.Final[str] = (
    "The catalog root whose systems/ directory receives the file. Defaults to "
    "your own catalog, the first CSTAR_CATALOG entry."
)
"""Option that names the catalog root a system file is added to."""

ARG_REPLACE: t.Final[str] = "--replace"
ARG_REPLACE_HELP: t.Final[str] = (
    "Replace a different system file of the same name that is already there."
)
"""Option that allows an added system file to replace a different one."""

ARG_FORCE: t.Final[str] = "--force"
"""Option that lets an install replace a link that points somewhere else."""
ARG_COPY: t.Final[str] = "--copy"
"""Option that installs a copy of the files instead of a link to them."""
ARG_DIR: t.Final[str] = "--dir"
"""Option that names the one folder an install writes to."""

ARG_BLUEPRINT: t.Final[str] = "--blueprint"
ARG_BLUEPRINT_HELP: t.Final[str] = (
    "Reuse the file-type settings of this compress blueprint; only file types "
    "it does not match are asked about."
)
ARG_SUBMIT: t.Final[str] = "--submit"
ARG_SUBMIT_HELP: t.Final[str] = (
    "Submit the compression as a SLURM job (a one-step workplan with the job's resources)."
)
ARG_NOW: t.Final[str] = "--now"
ARG_NOW_HELP: t.Final[str] = (
    "Compress here, in this process, instead of submitting a job."
)
ARG_WORKERS: t.Final[str] = "--workers"
ARG_WORKERS_HELP: t.Final[str] = (
    "Files compressed at once, one worker process each; with --submit, the job's "
    "cores. Overrides the question, --yes's default of 1, and a reused "
    "blueprint's saved value."
)

ARG_OWN: t.Final[str] = "--own"
ARG_OWN_HELP: t.Final[str] = (
    "Record the attached run as owned: verbs that write into its directory may."
)
ARG_READ_ONLY: t.Final[str] = "--read-only"
ARG_READ_ONLY_HELP: t.Final[str] = (
    "Record the attached run as read-only: nothing writes into its directory."
)
ARG_TO: t.Final[str] = "--to"
ARG_TO_HELP: t.Final[str] = (
    "Put the run at <DIR>/<run-id> instead of the project's runs area."
)
ARG_ROMS_TOOLS: t.Final[str] = "--roms-tools"
ARG_ROMS_TOOLS_HELP: t.Final[str] = (
    "The roms-tools version to record as the blueprint's pin (default: the "
    "installed version). Forge refuses to run a pinned blueprint under a different "
    "roms-tools, and only warns for a different patch release."
)
ARG_MODE: t.Final[str] = "--mode"
ARG_MODE_HELP: t.Final[str] = (
    "copy the run (default), link it, move it (copy, check, remove the source), "
    "or materialize a linked run as a copy."
)
ARG_INCLUDE: t.Final[str] = "--include"
ARG_INCLUDE_HELP: t.Final[str] = (
    "Also take what is not taken by default: builds (compile-time code, runtime "
    "code and cloned codebases), temp-output (per-rank output pieces), or all "
    "(the whole directory). Repeatable."
)

ARG_AS: t.Final[str] = "--as"
ARG_AS_HELP: t.Final[str] = (
    "Attach the run under this run-id instead of the one its manifest names."
)

ARG_DIRECTIVES_URI_LONG: t.Final[str] = "--directives"
ARG_DIRECTIVES_URI_SHORT: t.Final[str] = "-d"

ARG_LOGLEVEL_LONG: t.Final[str] = "--log-level"
ARG_LOGLEVEL_SHORT: t.Final[str] = "-l"
ARG_LOGLEVEL_HELP: t.Final[str] = "Set the logging level for C-Star."

ARG_OUTPUT_LONG: t.Final[str] = "--output"
ARG_OUTPUT_SHORT: t.Final[str] = "-o"

ARG_URI_LONG: t.Final[str] = "--blueprint-uri"
ARG_URI_SHORT: t.Final[str] = "-b"

ARG_VAR_LONG: t.Final[str] = "--var"
ARG_VAR_SHORT: t.Final[str] = "-v"
ARG_VAR_HELP: t.Final[str] = (
    "Specify 0-to-many replacements as key-value pairs in the form `key=value`."
)
ARG_VARFILE_LONG: t.Final[str] = "--varfile"
ARG_VARFILE_SHORT: t.Final[str] = "-f"
ARG_VARFILE_HELP: t.Final[str] = (
    "Specify the path to a file containing one replacement per line as key-value "
    "pairs in the form `key=value`."
)

ARG_VERBOSE: t.Final[str] = "--verbose"
ARG_VERBOSE_HELP: t.Final[str] = "Set this flag to print verbose CLI outputs."

ARG_SIZE: t.Final[str] = "--size"
ARG_SIZE_HELP: t.Final[str] = "Set this flag to refresh disk-usage statistics."

ARG_APPLICATION_LONG: t.Final[str] = "--application"
ARG_APPLICATION_SHORT: t.Final[str] = "-a"
ARG_APPLICATION_HELP: t.Final[str] = (
    "List only the blueprints of this application, e.g. ucla_roms."
)

ARG_FORMAT: t.Final[str] = "--format"
ARG_FORMAT_HELP: t.Final[str] = "Pass the desired output format."

ARG_NO_REFRESH: t.Final[str] = "--no-refresh"
ARG_NO_REFRESH_HELP: t.Final[str] = (
    "Show the run's status without updating any of its records."
)

ARG_REPAIR: t.Final[str] = "--repair"
ARG_REPAIR_HELP: t.Final[str] = (
    "Rewrite each absolute symlink that points inside the run as a relative "
    "link, then rebuild gathered_output if the run has one. Nothing else is "
    "changed; the remaining findings are still reported."
)

ARG_ALL: t.Final[str] = "--all"
ARG_ALL_HELP: t.Final[str] = (
    "Also scan the launch artifacts (override and directive files, job scripts "
    "and namelists). Launchers regenerate them, so they are skipped by default."
)

ARG_SHARED: t.Final[str] = "--shared"
ARG_SHARED_HELP: t.Final[str] = (
    "List the runs in the project's runs area (`<project>/cstar/runs`, under "
    f"`{ENV_CSTAR_PROJECT_HOME}`, which defaults to `$PROJECT`) instead of the "
    "runs started on this machine."
)

ARG_ALL_CLEAN_HELP: t.Final[str] = (
    "Remove everything: the data, state, cache and config directories. The data "
    "directory holds run output. The shared source-data cache and the user "
    "catalog are kept."
)
ARG_ALL_RUNS_HELP: t.Final[str] = (
    "List the runs started on this machine and every other run whose manifest is "
    "in the data home or the project's runs area. Scans those directories."
)

ARG_VERIFY: t.Final[str] = "--verify"
ARG_VERIFY_HELP: t.Final[str] = (
    "Also compare each product's recorded digest with the file (a bounded read "
    "for netCDF files, the whole file otherwise); products recorded without one "
    "are skipped."
)

ARG_RECORD_DIGESTS: t.Final[str] = "--record-digests"
ARG_RECORD_DIGESTS_HELP: t.Final[str] = (
    "Compute and record a digest for every product that has none (nc-sample-v2 "
    "for netCDF files, sha256 otherwise), writing the step records and the "
    "manifest; a run tracked here must be owned."
)

ARG_SCHEMA_ONLY: t.Final[str] = "--schema-only"
ARG_SCHEMA_ONLY_HELP: t.Final[str] = (
    "Only validate the workplan file's structure; skip resolving applications, "
    "blueprints, overrides and directives."
)

ARG_INSTALL: t.Final[str] = "--install"
ARG_INSTALL_HELP: t.Final[str] = (
    "Write the shell function to the C-Star config directory and source it from "
    "the shell's rc file, then report what changed. Safe to re-run: it refreshes "
    "the function after an upgrade."
)
ARG_UNINSTALL: t.Final[str] = "--uninstall"
ARG_UNINSTALL_HELP: t.Final[str] = (
    "Remove the rc file block and the function file written by "
    f"{ARG_INSTALL}. Cannot be combined with {ARG_INSTALL}."
)
