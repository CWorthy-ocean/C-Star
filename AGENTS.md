# AGENTS.md

Instructions for AI coding agents working in this repository. The developer
guide is `docs/contributing.rst`.

## Project

C-Star (`cstar-ocean`) runs reproducible regional ocean simulations, driven
by the `cstar` Typer CLI. A **blueprint** (YAML loaded into a Pydantic model)
declares a run; a **workplan** composes blueprints into a DAG that C-Star
schedules. C-Star stages inputs, compiles ucla-roms, MARBL, and ParallelIO,
writes the namelist, and runs locally or through SLURM. The `forge`
application builds a new domain's inputs with roms-tools.

## Setup

```bash
conda env create -f environment-laptop.yml  # environment-hpc.yml on HPC
conda activate cstar-env
pip install -e ".[dev]"                     # ".[dev,docs]" for the docs
```

- Install anything else with `mamba install -c conda-forge <pkg>`. Use pip
  only for the editable install or a package not on conda-forge, after
  `pip install --dry-run`: pip can replace conda's numpy, netCDF4, or mpi4py
  with wheels that break compiled packages. Never install into `base` or a
  shared HPC environment, and ask before changing one you did not create.
- On macOS the conda `rsync` is required; the system one is too old for the
  ucla-roms Makefiles.
- Run `python -m cstar.cli.cli` and pytest from this checkout's root: the
  current directory comes first on `sys.path`, so an editable install of
  another checkout does not shadow this one.

## Tests: never run bare `pytest`

Bare `pytest` at the repository root collects the integration suite, which
clones and compiles ucla-roms and downloads data. Select tests by path:

```bash
# default for every change, offline; about 4 min (16 serially)
python -m pytest cstar/tests/unit_tests -n 4 --dist loadfile
# Tier 1: forge with real roms-tools and carbonate-process-model, no ROMS
# build, needs the network, about 1 minute
python -m pytest cstar/tests/integration_tests/test_fixtures.py \
    cstar/tests/integration_tests/forge \
    cstar/tests/integration_tests/carbonate_process_model
# Tier 2: compiles ROMS, MARBL, and ParallelIO and runs mpirun, about 10 min
python -m pytest cstar/tests/integration_tests/e2e \
    cstar/tests/integration_tests/ucla_roms
```

- Never run `cstar/tests/integration_tests` as a whole: its `extended/`
  directory is a heavier suite that only CI runs. Tell the user before
  starting Tier 2. Select tests by path, not by marker (the registered
  markers, `network` and `slow`, are unused).
- Unit tests run under pytest-xdist with a fixed `-n 4`, never `-n auto`:
  other sessions may be testing on the same machine. Drop `-n` for a single
  file or `--pdb`. Integration tiers run serially (no `-n`). A unit test must
  not depend on another's leftovers, since which files share a worker varies
  between runs; reset process-wide caches in the unit conftest, as it does for
  `get_sysmgr`.
- Integration tiers need `nccopy`, `mpirun`, and the compilers on `PATH`.
  Without the environment's `bin/` on `PATH`, the Forge tests in Tier 1 skip
  ("nccopy is required") and pytest still exits 0. Read the skip count.
- Golden fixtures encode what the model is given. Regenerate one only for an
  intended change (`UPDATE_GOLDEN=1`, `-k <test>`) and review the diff.

## Lint and types

Run `pre-commit run --all-files` from `cstar-env` before committing. The file
hooks check only `cstar/`: whitespace fixers, `check-yaml`, a 200 kB file
limit, `ruff-check --fix`, `ruff-format`, mypy, and `absolufy-imports`.
`check-manifest` compares every tracked file with the sdist; add a dev-only
top-level file to `[tool.check-manifest] ignore` in `pyproject.toml`.

- Absolute imports only (`from cstar.x import y`). Keep new code fully
  annotated; mypy gates commits.
- Ruff selects `I`, `F`, `E`, `W`, `D`, `UP`, `TCH`, and `RUF`. Type-only
  imports go under `if TYPE_CHECKING:`; Pydantic models are exempt through
  `runtime-evaluated-base-classes`. Keep `target-version = "py311"`.

## Layout

Under `cstar/`: `base/` (shared primitives), `roms/` (`ROMSSimulation`,
`namelist.py`), `marbl/`, `pio/`, `orchestration/` (blueprint and workplan
models, DAG runner, launchers, tracking), `applications/` (registry,
`ucla_roms/`, `forge/`, and others), `catalog/`, `wizard/`, `system/`
(per-machine contexts), and `cli/`. `cstar/externals/` is filled at run time.
The agent skills C-Star ships to users live in `cstar/additional_files/skills/`
and are installed with `cstar skill install`; `cstar-system` writes and tests a
system file for a cluster C-Star does not know. `.agents/skills/` holds a
relative link to each shipped skill plus any contributor-only skills, and
`.claude/skills/` links to the shipped folders too.

## Conventions

Read `docs/developers/conventions.rst` before adding a class, model field,
flag, constant, CLI option, or mechanism. In short: reuse the existing
extension points and constant families, keep one source for each default, fail
before compute is spent, and never carry run-scoped state in an environment
variable. Deprecations: "Deprecations and compatibility" in
`docs/contributing.rst`.

## Gotchas

- **Blueprint `schema_version` is semver.** A major bump needs a
  `SchemaAdapter` or `SchemaBreak` and a new
  `docs/schemas/bp/<app>/<app>_schema.<ver>.json`; never regenerate a
  published one. See "Versioning the Blueprint Schema" in
  `docs/developers/custom_applications.rst`.
- **A namelist key from a new ucla-roms release needs a new namelist tier**,
  in `cstar/roms/namelist.py` and Forge's `namelist_model.py`, with per-tier
  goldens; older releases stop on unknown keys. See "Versioned namelist
  schemas" in `docs/developers/forge_internals.rst`.
- **Editing the ucla-roms 0.17.0 tier also changes the GPU namelist.**
  `RomsGpuNamelistV0_2_0` subclasses `RomsNamelistV0_17_0`, Forge writes the
  0.17.0 vocabulary for roms-marbl-gpu 0.2.0, and the GPU model stops on keys
  it does not know. See "The GPU target (experimental)" in
  `docs/developers/forge_internals.rst`.
- Build verification fails on mixed conda and module toolchains;
  `CSTAR_DISABLE_BUILD_VERIFICATION=1` skips it. roms-tools YAML is
  multi-document; read it with `yaml.safe_load_all`.

## Related repositories

- [ucla-roms](https://github.com/CWorthy-ocean/ucla-roms): `src/namelist.nml`
  is the template C-Star's namelist models follow. From 0.17.0 there is no
  `cppdefs.opt`: the namelist selects model features, C-Star builds with
  `make MARBL=yes|no PIO=yes|no`, and Forge writes its `cppdefs` settings into
  the namelist. Releases before 0.17.0 read `cppdefs.opt`, which Forge renders
  from `cppdefs.opt.j2`, for features and the libraries the build links.
- [roms-tools](https://github.com/CWorthy-ocean/roms-tools) writes the input
  NetCDF files and YAML; C-Star pins `roms_tools>=5.6.0,<6`. With an editable
  sibling install, check what is installed (`pip show`) before trusting it.
- Forge emits `ucla_roms` blueprints (and experimental `ucla_roms_gpu` ones for
  roms-marbl-gpu), so a schema change to either updates Forge in the same pull
  request.

## Data safety

Never delete, move, or overwrite model output, source data, scratch space,
anything under `CSTAR_DATA_HOME` or `CSTAR_PROJECT_HOME`, or another user's
files, even to start fresh. Do not run `--clobber`, `cstar run compress`,
`cstar admin clean`, `cstar admin migrate-catalog`,
`cstar admin migrate-outputs`, or `cstar blueprint migrate --inplace` without
the user's explicit OK; give them the exact command instead.

`cstar run show`, `check`, `path`, `gather`, `promote` and `compress` refuse a
run whose recorded directory is not the run's own (`not_own_reason` in
`cstar/orchestration/tracking.py`), such as one an older release recorded as
the data home; in that case `cstar admin clean --run-id` removes only the
record. The refusal protects data: never edit the record or move files to get
past it; tell the user what it said.

## Pull requests

- A pull request with a user-visible change adds its release note as a file,
  `docs/changes/+<name>.<type>.rst`, committed with the code (`<name>` is any
  short label). The types are the `[[tool.towncrier.type]]` entries in
  `pyproject.toml`. `breaking` (a setup that worked now fails or needs an
  edit), `breaking-python` (the same for Python code that imports `cstar`) and
  `output` (the same setup still runs but C-Star writes different files) are
  separate types. Write each note for users in reStructuredText, in
  one line, optionally followed by `- ` sub-bullets, one file per note. At
  release time the pull request number is filled in and towncrier builds
  `docs/releases/<version>.rst` from the files, so never edit release notes on
  a branch. The pull request description is for the reviewer. See "Writing a
  release note" in `docs/contributing.rst`.
- The repository squash-merges, so a pull request stacked on another carries
  the base's commits after it merges. Stack only when needed, say so in the
  description, and rebase onto `origin/main` once the base merges.

## Writing docs

Write user pages for an ocean modeler who wants a scientific result. Lead
with what the reader does, and show a command or real output rather than
describing it; run every example first. Document what exists today and leave
history to the release notes. Put the happy path first and leave internal
mechanics and every error case to developer pages and `--help`. Say each thing
once and link to it; Python snippets go in `docs/reference/python.rst`, each
paired with its CLI command. Plain sentences, no marketing tone.

## Posting on GitHub

This project follows the [C]Worthy AI policy:
https://github.com/CWorthy-ocean/.github/blob/main/AI_POLICY.md

- You may draft pull request descriptions, bug reports, and summaries of test
  results for the user.
- Do not post replies, review comments, answers, or discussion comments on the
  user's behalf, and do not join a discussion on your own. If asked to, tell
  the user that the project asks for replies in their own words, and give them
  notes to write from. If they share your output, they quote it and say where
  it came from.
- Fill in `.github/PULL_REQUEST_TEMPLATE.md`, including the `AI disclosure:`
  line: `none`, or `<tool>; <what it did>`.
- Do not add `Co-authored-by`, `Assisted-by`, `Generated-by`, or similar AI
  trailers to commits.
- The user answers for what you open under their account. Tell them plainly
  what you did not run or could not verify.
