"""Test the ocean_metrics application against a fake ``ocean_metrics`` package.

ocean-metrics is an optional dependency that neither the test environment nor CI
installs, so every test that reaches it installs a fake of the modules the
application calls into `sys.modules` (see `FakeOceanMetrics`).
"""

import dataclasses
import enum
import glob
import importlib.machinery
import logging
import re
import shutil
import subprocess
import sys
import types
import typing as t
from collections.abc import Callable, Sequence
from datetime import UTC, datetime
from pathlib import Path
from typing import Any

import dask
import matplotlib
import pytest
import yaml
from pydantic import BaseModel, ConfigDict, ValidationError
from typer.testing import CliRunner

import cstar
from cstar.applications import ocean_metrics as app
from cstar.applications.core import ArtifactKind, RunnerRequest, get_application
from cstar.applications.ocean_metrics import (
    APP_NAME,
    DEFAULT_CPUS,
    EXPERIMENTAL_MESSAGE,
    MISSING_PACKAGE_MESSAGE,
    NO_OUTPUTS_FOR_STREAMS_MESSAGE,
    NO_RESTARTS_MESSAGE,
    OceanMetricsApplication,
    OceanMetricsBlueprint,
    OceanMetricsRunner,
    OutputsFromDirective,
    find_restarts,
    find_stream_files,
    judge,
    segment_restarts,
    segment_stream_files,
)
from cstar.base.env import ENV_CSTAR_DATA_HOME, ENV_CSTAR_RUNID
from cstar.base.exceptions import CstarError
from cstar.cli.blueprint.check import app as blueprint_check
from cstar.cli.workplan.check import app as check_app
from cstar.entrypoint.config import ServiceConfiguration
from cstar.execution.handler import ExecutionStatus
from cstar.orchestration import transforms
from cstar.orchestration.adapter import prepare_directive_file
from cstar.orchestration.manifest import (
    Product,
    StepRecord,
    expand_artifacts,
    write_step_record,
)
from cstar.orchestration.models import BlueprintIdentity, PathLocation, Step, Workplan
from cstar.orchestration.orchestration import (
    LiveStep,
    LiveWorkplan,
    synthesize_blueprint,
)
from cstar.orchestration.serialization import deserialize, serialize
from cstar.orchestration.transforms import (
    DirectiveConfig,
    WorkplanTransformer,
    collect_directive_problems,
    fsm_resolver,
    materialize_inline_blueprints,
)

SUITE_KEYS = {
    "name",
    "output_dir",
    "timestamped_dir",
    "pdf",
    "cover",
    "run_info",
    "pdf_images",
    "cache",
    "cache_dir",
    "refresh",
    "catalog_search_paths",
    "defaults",
    "pages",
}
"""The suite keys the fake `SuiteConfig` of today's release knows."""


# ----------------------------------------------------------------------------
# The fake ocean-metrics package
# ----------------------------------------------------------------------------


@dataclasses.dataclass
class _Problem:
    """A page that did not draw, as `SuiteResult.problems` lists it."""

    title: str
    kind: str
    reason: str


@dataclasses.dataclass
class _ResultToday:
    """A `SuiteResult` of today's release: no check records."""

    pages: int = 1
    report_dir: Path | None = None
    pdf: Path | None = None
    figures: list[Path] = dataclasses.field(default_factory=list)
    metrics: Path | None = None
    manifest: Path | None = None
    log: Path | None = None
    refs: Any = None
    problems: list[_Problem] = dataclasses.field(default_factory=list)
    exit_code: int = 0


@dataclasses.dataclass
class _ResultWithChecks(_ResultToday):
    """A `SuiteResult` of a release that returns check records."""

    checks: list[Any] = dataclasses.field(default_factory=list)


class _ConfigToday(BaseModel):
    """A `SuiteConfig` of today's release: no `limits` key."""

    model_config = ConfigDict(extra="forbid")

    name: str | None = None
    output_dir: str | None = None
    timestamped_dir: bool = False
    pdf: bool = True
    cover: bool = True
    run_info: dict[str, Any] | None = None
    pdf_images: bool = True
    cache: bool = True
    cache_dir: str | None = None
    refresh: dict[str, Any] | None = None
    catalog_search_paths: list[str] = []
    defaults: dict[str, Any] | None = None
    pages: list[dict[str, Any]] = []


class _ConfigWithLimits(_ConfigToday):
    """A `SuiteConfig` of a release that reads a limits file."""

    limits: str | None = None


def _flag(argv: Sequence[str], name: str) -> str:
    """Return the value following a flag in an argv."""
    return argv[argv.index(name) + 1]


class FakeOceanMetrics:
    """Stands in for the modules of ocean-metrics the application calls.

    Records what it is called with, and what was in force while `run_suite` ran.
    """

    def __init__(self, *, limits: bool, checks: bool) -> None:
        self.argvs: list[list[str]] = []
        """The argv of each `new.main` call."""
        self.new_code = 0
        """What `new.main` returns; a suite is written only for 0."""
        self.new_stderr = ""
        """What `new.main` prints to stderr."""
        self.run_paths: list[Path] = []
        """The suite path of each `run_suite` call."""
        self.run_error: Exception | None = None
        """Raised by `run_suite` when set."""
        self.seen: list[dict[str, Any]] = []
        """What was in force during each `run_suite` call."""
        self.checks = checks
        self.limits = limits
        self.result: _ResultToday = self.make_result()
        """What `run_suite` returns."""

    def make_result(self, **fields: Any) -> _ResultToday:
        """Build a `SuiteResult` of the installed release."""
        cls = _ResultWithChecks if self.checks else _ResultToday
        return cls(**fields)

    def new_main(self, argv: list[str]) -> int:
        """Write a suite shaped like the real one at the `-o` path."""
        self.argvs.append(list(argv))
        print(f"new {argv[1]}")
        if self.new_stderr:
            print(self.new_stderr, file=sys.stderr)
        if self.new_code != 0:
            return self.new_code
        output_dir = _flag(argv, "--output-dir")
        suite = {
            "name": argv[1],
            "output_dir": output_dir,
            "cache_dir": output_dir,
            "catalog_search_paths": [
                _flag(argv, "--shared-catalogs"),
                _flag(argv, "--catalog-dir"),
            ],
            "refresh": {"sources": [{"name": "model", "kind": "restarts"}]},
            "defaults": {
                "test": _flag(argv, "--name"),
                "period": {"min": "2012-01-01"},
            },
            "pages": [{"title": "Map"}],
        }
        Path(_flag(argv, "-o")).write_text(yaml.safe_dump(suite, sort_keys=False))
        return 0

    def run_suite(self, path: Path) -> _ResultToday:
        """Record the environment, then raise or return the canned result."""
        self.run_paths.append(Path(path))
        self.seen.append(
            {
                "workers": dask.config.get("num_workers"),
                "backend": matplotlib.get_backend(),
                "sys_path": list(sys.path),
            }
        )
        if self.run_error is not None:
            raise self.run_error
        return self.result


def _module(name: str, *, package: bool = False) -> types.ModuleType:
    """Build a module that `importlib.util.find_spec` accepts."""
    module = types.ModuleType(name)
    module.__spec__ = importlib.machinery.ModuleSpec(name, None)
    if package:
        module.__path__ = []
    return module


def _install(
    monkeypatch: pytest.MonkeyPatch, *, limits: bool = False, checks: bool = False
) -> FakeOceanMetrics:
    """Put a fake `ocean_metrics` package in `sys.modules`."""
    fake = FakeOceanMetrics(limits=limits, checks=checks)
    package = _module("ocean_metrics", package=True)
    suites = _module("ocean_metrics.suites", package=True)
    new = _module("ocean_metrics.suites.new")
    run = _module("ocean_metrics.suites.run")
    config = _module("ocean_metrics.config")
    new.main = fake.new_main  # type: ignore[attr-defined]
    run.run_suite = fake.run_suite  # type: ignore[attr-defined]
    run.SuiteResult = _ResultWithChecks if checks else _ResultToday  # type: ignore[attr-defined]
    config.SuiteConfig = _ConfigWithLimits if limits else _ConfigToday  # type: ignore[attr-defined]
    for module in (package, suites, new, run, config):
        monkeypatch.setitem(sys.modules, module.__name__, module)
    return fake


@pytest.fixture
def install_om(monkeypatch: pytest.MonkeyPatch) -> Callable[..., FakeOceanMetrics]:
    """Return a function that installs the fake package, with the API it is given."""

    def install(*, limits: bool = False, checks: bool = False) -> FakeOceanMetrics:
        return _install(monkeypatch, limits=limits, checks=checks)

    return install


@pytest.fixture
def om(install_om: Callable[..., FakeOceanMetrics]) -> FakeOceanMetrics:
    """Install the fake package of today's release: no limits, no check records."""
    return install_om()


@pytest.fixture(autouse=True)
def _backend(monkeypatch: pytest.MonkeyPatch) -> None:
    """Start every test on a backend that is not Agg, and restore it after."""
    monkeypatch.setitem(matplotlib.rcParams, "backend", "pdf")


@pytest.fixture
def warnings_logged(monkeypatch: pytest.MonkeyPatch) -> list[str]:
    """Collect what the application logs at warning level."""
    lines: list[str] = []
    monkeypatch.setattr(app.log, "warning", lambda msg, *a, **k: lines.append(msg))
    return lines


# ----------------------------------------------------------------------------
# Helpers
# ----------------------------------------------------------------------------


def _touch(path: Path, text: str = "") -> Path:
    """Create a file, and its parent directories."""
    path.parent.mkdir(parents=True, exist_ok=True)
    path.write_text(text)
    return path


def _make_segments(
    run: Path, names: Sequence[str] = ("seg-01", "seg-02", "seg-0[3]")
) -> list[Path]:
    """Create segment directories, each holding two whole restarts in `output`."""
    outputs = []
    for i, name in enumerate(names):
        output = run / "tasks" / name / "output"
        for day in (2 * i + 1, 2 * i + 2):
            _touch(output / f"output_rst.201201{day:02d}000000.nc")
        outputs.append(output)
    return outputs


def _loc(path: Path) -> dict[str, str]:
    return {"location": str(path)}


def _make_bp(tmp_path: Path, **changes: Any) -> OceanMetricsBlueprint:
    """Build a valid `mid-run-check` blueprint that runs in `<run>/tasks/check-01`.

    Segment directories are created; `changes` replace or (set to None or an
    empty list) drop fields.
    """
    run = tmp_path / "run"
    outputs = _make_segments(run)
    data: dict[str, Any] = {
        "name": "check-bp",
        "description": "A test check.",
        "working_dir": str(run / "tasks" / "check-01"),
        "suite": "mid-run-check",
        "outputs": {out.parent.name: _loc(out) for out in outputs},
        "grid": _loc(tmp_path / "grid.nc"),
    }
    data.update(changes)
    return OceanMetricsBlueprint.model_validate(data)


def _make_runner(bp: OceanMetricsBlueprint, step: str = "") -> OceanMetricsRunner:
    """Construct an `OceanMetricsRunner` around an in-memory blueprint."""
    request: RunnerRequest[OceanMetricsBlueprint] = RunnerRequest(
        "unused://blueprint", OceanMetricsBlueprint, step=step
    )
    request._bp = bp
    service_config = ServiceConfiguration(
        as_service=False,
        loop_delay=0,
        health_check_frequency=None,
        log_level=logging.DEBUG,
        health_check_log_threshold=10,
        name="test_ocean_metrics_runner",
    )
    return OceanMetricsRunner(request, service_config)


def _step(bp: OceanMetricsBlueprint) -> Path:
    return bp.effective_working_dir


def _suite(bp: OceanMetricsBlueprint) -> dict[str, Any]:
    """Load the suite the step wrote."""
    return yaml.safe_load((_step(bp) / "work" / "suite.yaml").read_text())  # type: ignore[no-any-return]


def _errors(runner: OceanMetricsRunner) -> str:
    return "\n".join(runner.result.errors)


def _write_record(step_root: Path, *paths: Path) -> None:
    """Write the record of a step that listed `paths` as `restart` products."""
    record = StepRecord(
        step="producer",
        application="ucla_roms",
        blueprint=BlueprintIdentity(
            kind="Blueprint", application="ucla_roms", name="bp"
        ),
        outcome="completed",
        finished_at=datetime(2026, 10, 15, 12, tzinfo=UTC),
        products=[
            Product(
                kind=ArtifactKind.restart,
                path=path.relative_to(step_root).as_posix(),
            )
            for path in paths
        ],
    )
    write_step_record(step_root, record)


def _check(level: Any, ident: str = "c1", message: str = "boom") -> dict[str, Any]:
    """Build a check record held as a mapping."""
    return {"id": ident, "level": level, "message": message}


# ----------------------------------------------------------------------------
# 1. Registration
# ----------------------------------------------------------------------------


class TestRegistration:
    """The application is registered and costs nothing to import."""

    def test_the_application_is_registered(self) -> None:
        """Verify the registry resolves the application name to its definition."""
        definition = get_application("ocean_metrics")

        assert isinstance(definition, OceanMetricsApplication)
        assert definition.blueprint is OceanMetricsBlueprint
        assert definition.runner is OceanMetricsRunner

    def test_one_process_on_one_node_with_the_default_cpus(
        self, tmp_path: Path
    ) -> None:
        """Verify the blueprint asks for `DEFAULT_CPUS` tasks confined to one node."""
        needs = _make_bp(tmp_path).compute_needs

        assert DEFAULT_CPUS == 16
        assert needs.tasks == DEFAULT_CPUS
        assert needs.single_node is True

    def test_importing_the_module_imports_no_heavy_package(self) -> None:
        """Verify importing the module pulls in neither ocean-metrics nor the
        plotting stack, which are only imported by a run.
        """
        code = (
            "import sys\n"
            "import cstar.applications.ocean_metrics\n"
            "heavy = ('ocean_metrics', 'pint', 'cf_xarray', 'matplotlib')\n"
            "print([name for name in heavy if name in sys.modules])\n"
        )
        root = Path(cstar.__file__).resolve().parents[1]

        done = subprocess.run(
            [sys.executable, "-c", code],
            capture_output=True,
            text=True,
            cwd=root,
            check=True,
        )

        assert done.stdout.strip() == "[]"


class TestExperimental:
    """The application says it is experimental wherever it is checked or run."""

    def test_the_labels_say_experimental(self) -> None:
        """Verify the display name, the module's summary and the schema's
        description call the application experimental.
        """
        description = OceanMetricsBlueprint.model_json_schema()["description"]

        assert "experimental" in get_application(APP_NAME).long_name
        assert "experimental" in (app.__doc__ or "").splitlines()[0]
        assert "experimental" in description

    def test_blueprint_check_prints_the_warning(
        self, tmp_path: Path, om: FakeOceanMetrics
    ) -> None:
        """Verify `cstar blueprint check` passes the blueprint and warns on stderr."""
        path = tmp_path / "check.yaml"
        path.write_text(
            yaml.safe_dump(
                {
                    "application": APP_NAME,
                    "name": "check-bp",
                    "description": "A test check.",
                    "suite": "input-check",
                    "inputs": {"location": str(tmp_path / "input")},
                    "grid": {"location": str(tmp_path / "grid.nc")},
                }
            )
        )

        result = CliRunner().invoke(blueprint_check, [str(path)], color=False)

        assert result.exit_code == 0, result.output
        assert f"Warning: {EXPERIMENTAL_MESSAGE}" in result.stderr

    def test_scheduling_warns_for_each_step(
        self, om: FakeOceanMetrics, monkeypatch: pytest.MonkeyPatch
    ) -> None:
        """Verify scheduling a workplan (`cstar workplan check` and `submit`) logs
        the warning once for each step that uses the application, by name.
        """
        lines: list[str] = []
        monkeypatch.setattr(
            transforms.log, "warning", lambda msg, *a, **k: lines.append(msg % a)
        )
        overrides = {
            "suite": "input-check",
            "inputs": {"location": "/data/run/input"},
            "grid": {"location": "/data/grid.nc"},
        }
        steps = [
            Step.model_validate(
                {
                    "name": name,
                    "application": APP_NAME,
                    "blueprint": "inline",
                    "blueprint_overrides": overrides,
                }
            )
            for name in ("check-01", "check-02")
        ]

        WorkplanTransformer(
            Workplan(name="wp", description="Two checks.", steps=steps)
        ).apply()

        assert lines == [
            f"Step 'check-01': {EXPERIMENTAL_MESSAGE}",
            f"Step 'check-02': {EXPERIMENTAL_MESSAGE}",
        ]


# ----------------------------------------------------------------------------
# 2. Blueprint validation
# ----------------------------------------------------------------------------


class TestBlueprintValidation:
    """A blueprint names one suite and exactly the files that suite reads."""

    @staticmethod
    def _data(tmp_path: Path, **changes: Any) -> dict[str, Any]:
        data: dict[str, Any] = {
            "name": "bp",
            "description": "d",
            "working_dir": str(tmp_path / "w"),
        }
        data.update(changes)
        return data

    def _refused(self, tmp_path: Path, match: str, **changes: Any) -> None:
        with pytest.raises(ValidationError, match=match):
            OceanMetricsBlueprint.model_validate(self._data(tmp_path, **changes))

    def test_suite_and_suite_file_together_are_refused(self, tmp_path: Path) -> None:
        """Verify naming both a template and a suite file is refused."""
        self._refused(
            tmp_path,
            "give `suite` or `suite_file`, not both",
            suite="input-check",
            suite_file=_loc(tmp_path / "s.yaml"),
            inputs=_loc(tmp_path),
            grid=_loc(tmp_path / "g.nc"),
        )

    def test_neither_suite_nor_suite_file_is_refused(self, tmp_path: Path) -> None:
        """Verify naming no suite at all is refused."""
        self._refused(tmp_path, "give `suite` .* or `suite_file`")

    @pytest.mark.parametrize(
        ("changes", "match"),
        [
            (
                {"grid": "g"},
                "mid-run-check' takes outputs and grid together; add outputs",
            ),
            (
                {"outputs": "o"},
                "mid-run-check' takes outputs and grid together; add grid",
            ),
            ({"outputs": "o", "grid": "g", "inputs": "i"}, "remove inputs"),
        ],
    )
    def test_mid_run_check_takes_outputs_and_grid_together_only(
        self, tmp_path: Path, changes: dict[str, str], match: str
    ) -> None:
        """Verify `mid-run-check` is refused with outputs or grid alone, and with
        inputs.
        """
        values: dict[str, Any] = {"suite": "mid-run-check"}
        if "outputs" in changes:
            values["outputs"] = {"o": _loc(tmp_path / "o")}
        if "grid" in changes:
            values["grid"] = _loc(tmp_path / "g.nc")
        if "inputs" in changes:
            values["inputs"] = _loc(tmp_path / "i")

        self._refused(tmp_path, match, **values)

    def test_mid_run_check_accepts_neither_outputs_nor_grid(
        self, tmp_path: Path
    ) -> None:
        """Verify `mid-run-check` with neither is a valid blueprint, for an
        `outputs-from` directive to fill.
        """
        bp = OceanMetricsBlueprint.model_validate(
            self._data(tmp_path, suite="mid-run-check")
        )

        assert not bp.outputs
        assert bp.grid is None

    @pytest.mark.parametrize(
        ("changes", "match"),
        [
            ({"grid": "g"}, "suite 'input-check' needs inputs"),
            ({"inputs": "i"}, "suite 'input-check' needs grid"),
            ({"inputs": "i", "grid": "g", "outputs": "o"}, "remove outputs"),
        ],
    )
    def test_input_check_needs_inputs_and_grid_only(
        self, tmp_path: Path, changes: dict[str, str], match: str
    ) -> None:
        """Verify `input-check` is refused without inputs or grid, and with outputs."""
        values: dict[str, Any] = {"suite": "input-check"}
        if "outputs" in changes:
            values["outputs"] = {"o": _loc(tmp_path / "o")}
        if "grid" in changes:
            values["grid"] = _loc(tmp_path / "g.nc")
        if "inputs" in changes:
            values["inputs"] = _loc(tmp_path / "i")

        self._refused(tmp_path, match, **values)

    def test_a_suite_file_takes_no_inputs(self, tmp_path: Path) -> None:
        """Verify a suite file is refused with `inputs`, which only `input-check`
        reads.
        """
        self._refused(
            tmp_path,
            "a suite_file takes only outputs and grid, which fill its one refresh: "
            "source; remove inputs",
            suite_file=_loc(tmp_path / "s.yaml"),
            outputs={"x": _loc(tmp_path / "x")},
            inputs=_loc(tmp_path),
        )

    @pytest.mark.parametrize(
        ("given", "absent"), [("grid", "outputs"), ("outputs", "grid")]
    )
    def test_a_suite_file_takes_outputs_and_grid_together(
        self, tmp_path: Path, given: str, absent: str
    ) -> None:
        """Verify a suite file is refused with outputs but no grid, or a grid but no
        outputs, so that a filled source never keeps another run's grid.
        """
        value: Any = (
            {"o": _loc(tmp_path / "o")} if given == "outputs" else _loc(tmp_path / "g")
        )

        self._refused(
            tmp_path,
            "a suite_file takes outputs and grid together, to fill its one refresh: "
            f"source; add {absent}",
            suite_file=_loc(tmp_path / "s.yaml"),
            **{given: value},
        )

    def test_an_unknown_template_is_refused(self, tmp_path: Path) -> None:
        """Verify a template name ocean-metrics does not ship is refused."""
        self._refused(tmp_path, "mid-run-check", suite="final-report")

    @pytest.mark.parametrize("name", ["my logs", "1x", "a-b", ""])
    def test_a_context_name_that_is_not_an_identifier_is_refused(
        self, tmp_path: Path, name: str
    ) -> None:
        """Verify a context key must be an identifier, to be usable as ``{name}``."""
        self._refused(
            tmp_path,
            "String should match pattern",
            suite_file=_loc(tmp_path / "s.yaml"),
            context={name: _loc(tmp_path)},
        )

    def test_valid_forms_pass(self, tmp_path: Path) -> None:
        """Verify each valid form of the blueprint is accepted."""
        forms: list[dict[str, Any]] = [
            {
                "suite": "mid-run-check",
                "outputs": {"o": _loc(tmp_path / "o")},
                "grid": _loc(tmp_path / "g.nc"),
            },
            {
                "suite": "input-check",
                "inputs": _loc(tmp_path / "i"),
                "grid": _loc(tmp_path / "g.nc"),
            },
            {
                "suite_file": _loc(tmp_path / "s.yaml"),
                "limits": _loc(tmp_path / "l.yaml"),
                "catalogs": {"c": _loc(tmp_path / "c")},
                "check_paths": {"p": _loc(tmp_path / "p")},
                "context": {"logs": _loc(tmp_path), "_x1": _loc(tmp_path)},
                "gate": True,
            },
            {
                "suite_file": _loc(tmp_path / "s.yaml"),
                "outputs": {"o": _loc(tmp_path / "o")},
                "grid": _loc(tmp_path / "g.nc"),
            },
        ]

        built = [
            OceanMetricsBlueprint.model_validate(self._data(tmp_path, **form))
            for form in forms
        ]

        assert [bp.suite for bp in built] == [
            "mid-run-check",
            "input-check",
            None,
            None,
        ]
        assert built[2].gate is True
        assert set(built[2].context) == {"logs", "_x1"}
        assert list(built[3].outputs) == ["o"]
        assert built[3].grid == PathLocation(location=tmp_path / "g.nc")

    def test_an_inline_step_can_set_every_path_field(
        self, om: FakeOceanMetrics
    ) -> None:
        """Verify an inline workplan step sets the mapping fields through its
        `blueprint_overrides`, which refuse a top-level list of mappings, and is
        scheduled on one node with the default CPUs.
        """
        overrides: dict[str, Any] = {
            "suite": "mid-run-check",
            "outputs": {
                "seg-02": {"location": "/data/run/tasks/seg-02/output"},
                "seg-01": {"location": "/data/run/tasks/seg-01/output"},
            },
            "grid": {"location": "/data/grid.nc"},
            "catalogs": {"obs": {"location": "/data/catalogs"}},
            "check_paths": {"project": {"location": "/data/checks"}},
            "context": {"logs": {"location": "/data/run/tasks/seg-02/logs"}},
        }
        step = Step.model_validate(
            {
                "name": "check-02",
                "application": APP_NAME,
                "blueprint": "inline",
                "blueprint_overrides": overrides,
            }
        )
        wp = Workplan(name="wp", description="A check.", steps=[step])

        (scheduled,) = WorkplanTransformer(wp).apply().steps
        bp = synthesize_blueprint(scheduled, overrides)

        assert scheduled.compute_overrides == {
            "scheduler": {"num_cpus": DEFAULT_CPUS, "single_node": True}
        }
        assert isinstance(bp, OceanMetricsBlueprint)
        assert list(bp.outputs) == ["seg-02", "seg-01"]
        with pytest.raises(ValidationError):
            Step.model_validate(
                {
                    "name": "check-02",
                    "application": APP_NAME,
                    "blueprint": "inline",
                    "blueprint_overrides": {
                        **overrides,
                        "outputs": list(overrides["outputs"].values()),
                    },
                }
            )


# ----------------------------------------------------------------------------
# 3. The suite written for each template
# ----------------------------------------------------------------------------


class TestTemplateSetup:
    """The step writes a suite from a template and points it at the step."""

    @pytest.mark.parametrize(
        ("step", "name"), [("check-01", "check-01"), ("", "check-bp")]
    )
    async def test_mid_run_check_argv(
        self, tmp_path: Path, om: FakeOceanMetrics, step: str, name: str
    ) -> None:
        """Verify `new` gets every path named, the step's name (else the
        blueprint's), and the escaped restarts of each segment in segment order.
        """
        tmp_path = tmp_path.resolve()
        bp = _make_bp(tmp_path)
        runner = _make_runner(bp, step=step)
        root = tmp_path / "run" / "tasks" / "check-01"
        catalogs = str(root / "output" / "catalogs")
        restarts = [
            glob.escape(str(rst))
            for seg in ("seg-01", "seg-02", "seg-0[3]")
            for rst in sorted((tmp_path / "run" / "tasks" / seg / "output").iterdir())
        ]

        await runner.run()

        assert om.argvs == [
            [
                "new",
                "mid-run-check",
                "--run",
                str(tmp_path / "run"),
                "--name",
                name,
                "--output-dir",
                str(root / "output"),
                "--catalog-dir",
                catalogs,
                "--shared-catalogs",
                catalogs,
                "--grid",
                str(tmp_path / "grid.nc"),
                "-o",
                str(root / "work" / "suite.yaml"),
                "--force",
                "--files",
                *restarts,
            ]
        ]
        assert "[3]" not in "".join(restarts).replace("[[]3]", "")
        assert any("seg-0[[]3]" in rst for rst in restarts)

    async def test_outputs_are_read_in_mapping_order(
        self, tmp_path: Path, om: FakeOceanMetrics
    ) -> None:
        """Verify restarts follow the order of the `outputs` mapping, not the
        order of its labels or paths.
        """
        tmp_path = tmp_path.resolve()
        out1, out2, _ = _make_segments(tmp_path / "run")
        bp = _make_bp(tmp_path, outputs={"b-seg": _loc(out2), "a-seg": _loc(out1)})

        await _make_runner(bp).run()

        files = om.argvs[0][om.argvs[0].index("--files") + 1 :]
        assert files == [
            glob.escape(str(p)) for out in (out2, out1) for p in sorted(out.iterdir())
        ]

    async def test_input_check_argv(self, tmp_path: Path, om: FakeOceanMetrics) -> None:
        """Verify `input-check` passes its inputs directory and no restart files."""
        tmp_path = tmp_path.resolve()
        bp = _make_bp(
            tmp_path,
            suite="input-check",
            outputs={},
            inputs=_loc(tmp_path / "inputs"),
        )

        await _make_runner(bp).run()

        (argv,) = om.argvs
        assert argv[:2] == ["new", "input-check"]
        assert argv[-2:] == ["--inputs", str(tmp_path / "inputs")]
        assert "--files" not in argv

    async def test_the_suite_is_pointed_at_the_step(
        self, tmp_path: Path, om: FakeOceanMetrics
    ) -> None:
        """Verify the written suite takes the step's output and cache directories,
        the blueprint's catalogs before the suite's own (without a repeat), the
        context as defaults beside the template's, and keeps the template's keys.
        """
        tmp_path = tmp_path.resolve()
        bp = _make_bp(
            tmp_path,
            catalogs={"one": _loc(tmp_path / "cat1"), "two": _loc(tmp_path / "cat2")},
            context={"logs": _loc(tmp_path / "logs"), "obs": _loc(tmp_path / "obs")},
        )

        await _make_runner(bp, step="check-01").run()

        root = _step(bp)
        suite = _suite(bp)
        assert suite["cache_dir"] == str(root / "work" / "cache")
        assert suite["output_dir"] == str(root / "output")
        assert suite["catalog_search_paths"] == [
            str(tmp_path / "cat1"),
            str(tmp_path / "cat2"),
            str(root / "output" / "catalogs"),
        ]
        assert suite["defaults"] == {
            "test": "check-01",
            "period": {"min": "2012-01-01"},
            "logs": str(tmp_path / "logs"),
            "obs": str(tmp_path / "obs"),
        }
        assert suite["name"] == "mid-run-check"
        assert suite["refresh"] == {"sources": [{"name": "model", "kind": "restarts"}]}
        assert suite["pages"] == [{"title": "Map"}]
        assert "limits" not in suite
        assert om.run_paths == [root / "work" / "suite.yaml"]

    async def test_limits_are_written_when_the_suite_reads_them(
        self, tmp_path: Path, install_om: Callable[..., FakeOceanMetrics]
    ) -> None:
        """Verify a limits file is written to the suite as `limits: <path>`."""
        install_om(limits=True)
        bp = _make_bp(tmp_path, limits=_loc(tmp_path / "limits.yaml"))

        await _make_runner(bp).run()

        assert _suite(bp)["limits"] == str(tmp_path / "limits.yaml")

    async def test_limits_fail_the_step_before_new_when_not_read(
        self, tmp_path: Path, om: FakeOceanMetrics
    ) -> None:
        """Verify a limits file fails the step, with no suite written, under an
        ocean-metrics that does not read one.
        """
        bp = _make_bp(tmp_path, limits=_loc(tmp_path / "limits.yaml"))

        with pytest.raises(CstarError, match="does not read a limits file"):
            await _make_runner(bp).run()

        assert om.argvs == []
        assert om.run_paths == []

    async def test_a_context_name_equal_to_a_default_fails_the_step(
        self, tmp_path: Path, om: FakeOceanMetrics
    ) -> None:
        """Verify a context name that the suite already has as a default fails the
        step and names it, rather than replacing the suite's value.
        """
        bp = _make_bp(tmp_path, context={"test": _loc(tmp_path)})

        with pytest.raises(CstarError, match="context test would replace"):
            await _make_runner(bp).run()

        assert om.run_paths == []

    async def test_the_suite_is_checked_against_the_suite_config(
        self, tmp_path: Path, om: FakeOceanMetrics
    ) -> None:
        """Verify the suite is validated by ocean-metrics' `SuiteConfig`, which
        forbids keys it does not know, before it runs.
        """
        suite_file = _touch(tmp_path / "mine.yaml", "name: mine\nbogus: 1\n")
        bp = _make_bp(
            tmp_path,
            suite=None,
            outputs={},
            grid=None,
            suite_file=_loc(suite_file),
        )

        with pytest.raises(ValidationError, match="bogus"):
            await _make_runner(bp).run()

        assert om.run_paths == []


# ----------------------------------------------------------------------------
# 4. A suite file of the user's own
# ----------------------------------------------------------------------------

USER_SUITE = """\
name: final-report
output_dir: /somewhere/else
cache_dir: /elsewhere
catalog_search_paths:
  - ../catalogs
  - rel_cat
refresh:
  sources:
    - name: model
run_info:
  note: hi
defaults:
  test: x
pages:
  - title: P
"""


class TestSuiteFile:
    """A suite file is copied with the step's keys set, never edited."""

    async def test_the_file_is_copied_with_the_step_keys(
        self, tmp_path: Path, om: FakeOceanMetrics
    ) -> None:
        """Verify the user's file is left as it was and the step's suite takes the
        step's directories, the blueprint's catalogs first, and the file's
        relative catalog paths made absolute against the file's own directory.
        """
        tmp_path = tmp_path.resolve()
        suite_file = _touch(tmp_path / "suites" / "mine.yaml", USER_SUITE)
        before = suite_file.read_bytes()
        bp = _make_bp(
            tmp_path,
            suite=None,
            outputs={},
            grid=None,
            suite_file=_loc(suite_file),
            catalogs={"one": _loc(tmp_path / "cat1")},
        )

        await _make_runner(bp).run()

        root = _step(bp)
        suite = _suite(bp)
        assert suite_file.read_bytes() == before
        assert om.argvs == []
        assert om.run_paths == [root / "work" / "suite.yaml"]
        assert suite["output_dir"] == str(root / "output")
        assert suite["cache_dir"] == str(root / "work" / "cache")
        assert suite["catalog_search_paths"] == [
            str(tmp_path / "cat1"),
            str(suite_file.parent / "../catalogs"),
            str(suite_file.parent / "rel_cat"),
        ]
        assert suite["name"] == "final-report"
        assert suite["pages"] == [{"title": "P"}]
        assert suite["refresh"] == {"sources": [{"name": "model"}]}
        assert suite["run_info"] == {"note": "hi"}
        assert suite["defaults"] == {"test": "x"}

    async def test_a_file_that_is_not_a_mapping_fails_the_step(
        self, tmp_path: Path, om: FakeOceanMetrics
    ) -> None:
        """Verify a suite file holding a list fails the step and names the file."""
        suite_file = _touch(tmp_path / "list.yaml", "- a\n- b\n")
        bp = _make_bp(
            tmp_path, suite=None, outputs={}, grid=None, suite_file=_loc(suite_file)
        )

        with pytest.raises(CstarError, match="does not hold a mapping"):
            await _make_runner(bp).run()


SOURCE_SUITE = """\
name: final-report
catalog_search_paths:
  - rel_cat
refresh:
  catalog: /their/run/catalogs/model.yaml
  sources:
    - name: model
      files: /their/run/output_rst.*.nc
      grid: /their/run/grid.nc
      ref: /their/run/refs/model.parquet
      keep: latest-per-file
  forcing:
    - name: bry
defaults:
  test: model
pages:
  - title: P
"""
"""A suite file with one `refresh:` source, written for another run's paths."""


class TestSuiteFileFromOutputs:
    """A suite file given `outputs` reads them through its one `refresh:` source."""

    @staticmethod
    def _bp(
        tmp_path: Path, text: str = SOURCE_SUITE, **changes: Any
    ) -> tuple[OceanMetricsBlueprint, Path]:
        suite_file = _touch(tmp_path / "suites" / "mine.yaml", text)
        bp = _make_bp(tmp_path, suite=None, suite_file=_loc(suite_file), **changes)
        return bp, suite_file

    async def test_outputs_fill_the_source_and_its_paths_go_in_the_step(
        self, tmp_path: Path, om: FakeOceanMetrics
    ) -> None:
        """Verify the source reads each segment's escaped restarts in segment order
        and the blueprint's grid, its reference and the refresh's catalog go
        under the step, that catalog is searched last, and the rest of the suite
        and the user's file are left as they were.
        """
        tmp_path = tmp_path.resolve()
        bp, suite_file = self._bp(tmp_path, catalogs={"obs": _loc(tmp_path / "obs")})
        before = suite_file.read_bytes()
        restarts = [
            glob.escape(str(rst))
            for seg in ("seg-01", "seg-02", "seg-0[3]")
            for rst in sorted((tmp_path / "run" / "tasks" / seg / "output").iterdir())
        ]

        await _make_runner(bp).run()

        output = _step(bp) / "output"
        suite = _suite(bp)
        assert suite["refresh"] == {
            "catalog": str(output / "catalogs" / "model.yaml"),
            "sources": [
                {
                    "name": "model",
                    "files": restarts,
                    "grid": str(tmp_path / "grid.nc"),
                    "ref": str(output / "refs" / "model.parquet"),
                    "keep": "latest-per-file",
                }
            ],
            "forcing": [{"name": "bry"}],
        }
        assert suite["catalog_search_paths"] == [
            str(tmp_path / "obs"),
            str(suite_file.parent / "rel_cat"),
            str(output / "catalogs"),
        ]
        assert suite["defaults"] == {"test": "model"}
        assert suite["pages"] == [{"title": "P"}]
        assert suite_file.read_bytes() == before
        assert om.argvs == []
        assert om.run_paths == [_step(bp) / "work" / "suite.yaml"]

    async def test_without_outputs_the_source_is_left_alone(
        self, tmp_path: Path, om: FakeOceanMetrics
    ) -> None:
        """Verify a suite file without `outputs` keeps the files, reference and
        catalog its own refresh: block names.
        """
        bp, _ = self._bp(tmp_path, outputs={}, grid=None)

        await _make_runner(bp).run()

        suite = _suite(bp)
        assert suite["refresh"] == yaml.safe_load(SOURCE_SUITE)["refresh"]
        assert suite["catalog_search_paths"] == [str(tmp_path / "suites" / "rel_cat")]

    @pytest.mark.parametrize(
        ("refresh", "match"),
        [
            ("", "has 0"),
            ("refresh:\n  catalog: c.yaml\n", "has 0"),
            (
                "refresh:\n  catalog: c.yaml\n  sources:\n    - name: a\n    - name: b\n",
                "has 2",
            ),
            ("refresh:\n  catalog: c.yaml\n  sources:\n    - files: x\n", "no name"),
        ],
    )
    async def test_a_suite_without_one_named_source_fails_the_step(
        self, tmp_path: Path, om: FakeOceanMetrics, refresh: str, match: str
    ) -> None:
        """Verify `outputs` with a suite file that has no source, several, or one
        without a name fails the step, naming the file, before the suite runs.
        """
        bp, suite_file = self._bp(tmp_path, text=f"name: mine\n{refresh}")

        with pytest.raises(CstarError, match=match) as excinfo:
            await _make_runner(bp).run()

        assert str(suite_file) in str(excinfo.value)
        assert om.run_paths == []

    def test_check_refuses_a_suite_file_without_one_source(
        self, tmp_path: Path, om: FakeOceanMetrics
    ) -> None:
        """Verify `workplan check` refuses a suite file that exists and has two
        sources, before any step runs.
        """
        two = "refresh:\n  catalog: c.yaml\n  sources:\n    - name: a\n    - name: b\n"
        bp, suite_file = self._bp(tmp_path, text=two)

        problems = OceanMetricsApplication().blueprint_problems(bp)

        assert len(problems) == 1
        assert "has 2" in problems[0]
        assert str(suite_file) in problems[0]

    def test_check_reports_a_suite_file_it_cannot_read(
        self, tmp_path: Path, om: FakeOceanMetrics
    ) -> None:
        """Verify `workplan check` reports a suite file that is not YAML, rather
        than raising.
        """
        bp, suite_file = self._bp(tmp_path, text="name: [unclosed\n")

        problems = OceanMetricsApplication().blueprint_problems(bp)

        assert len(problems) == 1
        assert problems[0].startswith(f"the suite file {suite_file} cannot be read")

    @pytest.mark.parametrize("form", ["missing", "no outputs", "one source"])
    def test_check_passes_what_it_cannot_or_need_not_judge(
        self, tmp_path: Path, om: FakeOceanMetrics, form: str
    ) -> None:
        """Verify `workplan check` passes a suite file that is not there yet, a
        two-source suite read without `outputs`, and a one-source suite.
        """
        two = "refresh:\n  catalog: c.yaml\n  sources:\n    - name: a\n    - name: b\n"
        if form == "missing":
            bp = _make_bp(
                tmp_path, suite=None, suite_file=_loc(tmp_path / "later.yaml")
            )
        elif form == "no outputs":
            bp, _ = self._bp(tmp_path, text=two, outputs={}, grid=None)
        else:
            bp, _ = self._bp(tmp_path)

        assert list(OceanMetricsApplication().blueprint_problems(bp)) == []


# ----------------------------------------------------------------------------
# 5. How the step ends
# ----------------------------------------------------------------------------


class TestJudge:
    """`judge` decides the step's outcome from a suite's result."""

    def test_a_clean_run_has_no_warnings(self, om: FakeOceanMetrics) -> None:
        """Verify exit code 0 without check records neither fails nor warns."""
        outcome = judge(om.make_result(), gate=False)

        assert outcome == app.SuiteOutcome()

    @pytest.mark.parametrize(
        ("code", "meaning"),
        [
            (1, "no page drew"),
            (3, "some pages were skipped or flagged"),
            (4, "a page failed to draw"),
        ],
    )
    def test_drawing_problems_warn_naming_the_pages(
        self, om: FakeOceanMetrics, code: int, meaning: str
    ) -> None:
        """Verify exit codes 1, 3 and 4 complete with warnings naming the code,
        its meaning and each problem page's title.
        """
        result = om.make_result(
            exit_code=code,
            problems=[
                _Problem("Map", "failed", "no data"),
                _Problem("Section", "skipped", "no file"),
            ],
        )

        outcome = judge(result, gate=False)

        assert not outcome.failed
        assert outcome.errors == ()
        assert outcome.warnings[0] == f"ocean-metrics exit code {code}: {meaning}"
        assert "page 'Map' failed: no data" in outcome.warnings
        assert "page 'Section' skipped: no file" in outcome.warnings

    def test_an_unknown_exit_code_is_a_drawing_problem(
        self, om: FakeOceanMetrics
    ) -> None:
        """Verify an exit code the application does not know is still reported."""
        outcome = judge(om.make_result(exit_code=7), gate=False)

        assert outcome.warnings == ("ocean-metrics exit code 7: drawing problems",)

    def test_a_stop_with_the_gate_fails_the_step(self) -> None:
        """Verify a stop record fails a gating step, naming the record and the way
        to go on.
        """
        result = _ResultWithChecks(checks=[_check("stop")])

        outcome = judge(result, gate=True)

        assert outcome.failed
        assert "gate: false" in outcome.errors[0]
        assert "1 stop-level problem(s)" in outcome.errors[0]
        assert outcome.errors[1:] == ("stop: c1: boom",)

    def test_a_stop_without_the_gate_warns(self) -> None:
        """Verify a stop record only warns when the step does not gate."""
        outcome = judge(_ResultWithChecks(checks=[_check("stop")]), gate=False)

        assert not outcome.failed
        assert outcome.errors == ()
        assert outcome.warnings == ("stop: c1: boom",)

    def test_a_report_finding_warns_and_never_fails(self) -> None:
        """Verify a report record warns even when the step gates."""
        outcome = judge(
            _ResultWithChecks(checks=[_check("report", "r1", "look")]), gate=True
        )

        assert not outcome.failed
        assert outcome.warnings == ("report: r1: look",)

    def test_pass_and_info_records_are_silent(self) -> None:
        """Verify pass and info records produce nothing."""
        result = _ResultWithChecks(checks=[_check("pass"), _check("info")])

        assert judge(result, gate=True) == app.SuiteOutcome()

    @pytest.mark.parametrize("level", [None, "unknown", "warn"])
    def test_an_unknown_level_is_never_a_pass(self, level: Any) -> None:
        """Verify a record with a level the application does not know is reported
        as one that could not be evaluated, and does not fail a gating step.
        """
        outcome = judge(_ResultWithChecks(checks=[_check(level)]), gate=True)

        assert not outcome.failed
        assert outcome.warnings == ("could not evaluate: c1: boom",)

    def test_records_may_be_mappings_or_objects(self) -> None:
        """Verify records held as attributes are read like those held as mappings."""
        as_object = types.SimpleNamespace(id="o1", level="stop", message="obj")
        result = _ResultWithChecks(checks=[_check("stop", "m1", "map"), as_object])

        outcome = judge(result, gate=True)

        assert outcome.failed
        assert outcome.errors[1:] == ("stop: m1: map", "stop: o1: obj")
        assert "2 stop-level problem(s)" in outcome.errors[0]

    def test_an_enum_level_reads_as_its_value(self) -> None:
        """Verify a level held as an enum member is judged by its value, so a
        `stop` member still gates.
        """
        Level = enum.Enum("Level", {"STOP": "stop", "REPORT": "report"})
        result = _ResultWithChecks(
            checks=[
                {"id": "c1", "level": Level.STOP, "message": "drift"},
                {"id": "c2", "level": Level.REPORT, "message": "warm"},
            ]
        )

        outcome = judge(result, gate=True)

        assert outcome.failed
        assert outcome.errors[1:] == ("stop: c1: drift",)
        assert outcome.warnings == ("report: c2: warm",)

    def test_a_record_without_an_id_or_message_is_still_described(self) -> None:
        """Verify a record that has neither id nor message is shown whole."""
        outcome = judge(
            _ResultWithChecks(checks=[{"level": "report", "extra": 1}]), gate=False
        )

        assert outcome.warnings == ("report: {'level': 'report', 'extra': 1}",)

    def test_a_gate_without_a_verdict_warns_that_it_has_no_effect(
        self, om: FakeOceanMetrics
    ) -> None:
        """Verify a gating step under a release without check records says so."""
        outcome = judge(om.make_result(), gate=True)

        assert not outcome.failed
        assert len(outcome.warnings) == 1
        assert outcome.warnings[0].startswith("gate: true has no effect")

    def test_no_gate_without_a_verdict_says_nothing(self, om: FakeOceanMetrics) -> None:
        """Verify a step that does not gate gets no `no effect` warning."""
        assert judge(om.make_result(), gate=False).warnings == ()

    def test_drawing_warnings_come_before_findings(self) -> None:
        """Verify drawing warnings and findings are both kept, drawing first."""
        result = _ResultWithChecks(exit_code=3, checks=[_check("report", "r", "m")])

        outcome = judge(result, gate=True)

        assert outcome.warnings[0].startswith("ocean-metrics exit code 3")
        assert outcome.warnings[-1] == "report: r: m"


class TestRunnerOutcome:
    """The runner ends the step as `judge` and the suite's writing say."""

    async def _run(self, runner: OceanMetricsRunner) -> None:
        await runner.run()
        # what the base runner decides at shutdown
        assert runner._decide_outcome() == runner.result.state.status

    async def test_a_clean_run_completes_with_only_the_experimental_warning(
        self, tmp_path: Path, om: FakeOceanMetrics, warnings_logged: list[str]
    ) -> None:
        """Verify exit code 0 completes the step with no errors, and the step's log
        warns once that the application is experimental and nothing else.
        """
        runner = _make_runner(_make_bp(tmp_path))

        await self._run(runner)

        assert runner.result.state.status == ExecutionStatus.COMPLETED
        assert list(runner.result.errors) == []
        assert warnings_logged == [EXPERIMENTAL_MESSAGE]

    @pytest.mark.parametrize("code", [1, 3, 4])
    async def test_drawing_problems_complete_with_warnings(
        self,
        tmp_path: Path,
        om: FakeOceanMetrics,
        warnings_logged: list[str],
        code: int,
    ) -> None:
        """Verify a drawing problem completes the step, warns with the code and
        the page titles, and leaves no error (which the base runner would turn
        into a failure).
        """
        om.result = om.make_result(
            exit_code=code, problems=[_Problem("Hovmoller", "failed", "boom")]
        )
        runner = _make_runner(_make_bp(tmp_path))

        await self._run(runner)

        assert runner.result.state.status == ExecutionStatus.COMPLETED
        assert list(runner.result.errors) == []
        assert any(f"exit code {code}" in line for line in warnings_logged)
        assert any("Hovmoller" in line for line in warnings_logged)

    @pytest.mark.parametrize("code", [1, 2])
    async def test_a_suite_that_is_not_written_fails_the_step(
        self, tmp_path: Path, om: FakeOceanMetrics, code: int
    ) -> None:
        """Verify `new` returning 1 or 2 fails the step with its message and never
        runs the suite.
        """
        om.new_code = code
        om.new_stderr = "error: the grid has no points"
        runner = _make_runner(_make_bp(tmp_path))

        await runner._on_iteration()

        assert runner.result.state.status == ExecutionStatus.FAILED
        assert "error: the grid has no points" in _errors(runner)
        assert f"exit code {code}" in _errors(runner)
        assert om.run_paths == []

    async def test_a_run_that_raises_fails_the_step(
        self, tmp_path: Path, om: FakeOceanMetrics
    ) -> None:
        """Verify an exception from `run_suite` fails the step, with its message,
        through the base runner's iteration.
        """
        om.run_error = RuntimeError("dask worker died")
        runner = _make_runner(_make_bp(tmp_path))

        await runner._on_iteration()

        assert runner.result.state.status == ExecutionStatus.FAILED
        assert "dask worker died" in _errors(runner)

    async def test_a_stop_with_the_gate_fails_the_step(
        self, tmp_path: Path, install_om: Callable[..., FakeOceanMetrics]
    ) -> None:
        """Verify a stop record fails a gating step, and the errors give the
        record and how to go on.
        """
        om = install_om(checks=True)
        om.result = om.make_result(
            checks=[_check("stop", "ohc-drift", "drift too big")]
        )
        runner = _make_runner(_make_bp(tmp_path, gate=True))

        await runner.run()

        assert runner.result.state.status == ExecutionStatus.FAILED
        assert "stop: ohc-drift: drift too big" in _errors(runner)
        assert "gate: false" in _errors(runner)
        assert runner._decide_outcome() == ExecutionStatus.FAILED

    async def test_a_stop_without_the_gate_completes_with_a_warning(
        self,
        tmp_path: Path,
        install_om: Callable[..., FakeOceanMetrics],
        warnings_logged: list[str],
    ) -> None:
        """Verify a stop record completes a step that does not gate, with a warning
        naming it.
        """
        om = install_om(checks=True)
        om.result = om.make_result(checks=[_check("stop", "ohc-drift", "drift")])
        runner = _make_runner(_make_bp(tmp_path, gate=False))

        await self._run(runner)

        assert runner.result.state.status == ExecutionStatus.COMPLETED
        assert list(runner.result.errors) == []
        assert warnings_logged == [EXPERIMENTAL_MESSAGE, "stop: ohc-drift: drift"]

    async def test_report_pass_info_and_unknown_records(
        self,
        tmp_path: Path,
        install_om: Callable[..., FakeOceanMetrics],
        warnings_logged: list[str],
    ) -> None:
        """Verify report and unevaluated records warn, pass and info are silent,
        and a gating step still completes without a stop.
        """
        om = install_om(checks=True)
        om.result = om.make_result(
            checks=[
                _check("pass", "p"),
                _check("info", "i"),
                types.SimpleNamespace(id="r", level="report", message="look"),
                _check("unknown", "u", "odd"),
            ]
        )
        runner = _make_runner(_make_bp(tmp_path, gate=True))

        await self._run(runner)

        assert runner.result.state.status == ExecutionStatus.COMPLETED
        assert warnings_logged == [
            EXPERIMENTAL_MESSAGE,
            "report: r: look",
            "could not evaluate: u: odd",
        ]

    @pytest.mark.parametrize("gate", [True, False])
    async def test_a_gate_without_a_verdict_has_no_effect(
        self,
        tmp_path: Path,
        om: FakeOceanMetrics,
        warnings_logged: list[str],
        gate: bool,
    ) -> None:
        """Verify a gating step under a release without check records completes and
        says the gate has no effect, and a step that does not gate says nothing.
        """
        runner = _make_runner(_make_bp(tmp_path, gate=gate))

        await self._run(runner)

        assert runner.result.state.status == ExecutionStatus.COMPLETED
        said = [line for line in warnings_logged if "gate: true has no effect" in line]
        assert len(said) == (1 if gate else 0)


# ----------------------------------------------------------------------------
# 6. Locating restart files
# ----------------------------------------------------------------------------


class TestRestarts:
    """`segment_restarts` and `find_restarts` locate whole restart files."""

    @staticmethod
    def _step_output(tmp_path: Path, name: str = "seg-01") -> Path:
        output = tmp_path / name / "output"
        output.mkdir(parents=True)
        return output

    def test_recorded_files_are_used_and_unrecorded_ones_are_not(
        self, tmp_path: Path
    ) -> None:
        """Verify the restarts the step record lists are used, not every restart
        beside them.
        """
        output = self._step_output(tmp_path)
        recorded = _touch(output / "output_rst.20120101000000.nc")
        _touch(output / "output_rst.20120102000000.nc")
        _write_record(output.parent, recorded)

        found = segment_restarts(output)

        assert [f.path for f in found] == [recorded.resolve()]

    def test_a_recorded_file_missing_on_disk_is_refused(self, tmp_path: Path) -> None:
        """Verify a restart the record lists but that is gone is refused, naming it."""
        output = self._step_output(tmp_path)
        _write_record(output.parent, output / "output_rst.20120101000000.nc")

        with pytest.raises(CstarError, match=r"output_rst\.20120101000000\.nc"):
            segment_restarts(output)

    def test_a_directory_without_a_record_is_searched_recursively(
        self, tmp_path: Path
    ) -> None:
        """Verify a directory with no record is searched below, ordered by path,
        skipping what is not a whole restart.
        """
        output = self._step_output(tmp_path)
        late = _touch(output / "sub" / "output_rst.20120102000000.nc")
        early = _touch(output / "output_rst.20120101000000.nc")
        _touch(output / "output_his.20120101000000.nc")
        _touch(output / "output_rst.20120101000000.000.nc")

        found = segment_restarts(output)

        assert [f.path for f in found] == sorted([late.resolve(), early.resolve()])

    def test_a_directory_without_restarts_is_refused(self, tmp_path: Path) -> None:
        """Verify a searched directory holding no whole restarts is refused."""
        output = self._step_output(tmp_path)
        _touch(output / "output_rst.20120101000000.000.nc")

        with pytest.raises(FileNotFoundError, match="No restart files"):
            segment_restarts(output)

    def test_a_single_file_is_taken_as_it_is(self, tmp_path: Path) -> None:
        """Verify a restart file given as the source is its own result."""
        rst = _touch(tmp_path / "output_rst.20120101000000.nc")

        assert [f.path for f in segment_restarts(rst)] == [rst.resolve()]

    def test_a_partitioned_piece_is_refused(self, tmp_path: Path) -> None:
        """Verify a piece of a partitioned restart is refused, not read as a whole."""
        piece = _touch(tmp_path / "output_rst.20120101000000.000.nc")

        with pytest.raises(ValueError, match="partitioned piece"):
            segment_restarts(piece)

    def test_a_recorded_partitioned_piece_is_refused(self, tmp_path: Path) -> None:
        """Verify a piece the record lists is refused as well."""
        output = self._step_output(tmp_path)
        piece = _touch(output / "output_rst.20120101000000.000.nc")
        _write_record(output.parent, piece)

        with pytest.raises(ValueError, match="partitioned piece"):
            segment_restarts(output)

    def test_a_file_that_is_not_a_restart_is_refused(self, tmp_path: Path) -> None:
        """Verify a file that is not a restart is refused."""
        other = _touch(tmp_path / "output_his.20120101000000.nc")

        with pytest.raises(ValueError, match="naming convention"):
            segment_restarts(other)

    def test_the_label_appears_in_find_restarts_errors(self, tmp_path: Path) -> None:
        """Verify a refused source is named by its `outputs` label, keeping the
        error type.
        """
        piece = _touch(tmp_path / "output_rst.20120101000000.000.nc")

        with pytest.raises(FileNotFoundError, match="outputs 'gone': "):
            find_restarts({"gone": PathLocation(location=tmp_path / "nope")})
        with pytest.raises(ValueError, match="outputs 'piece': "):
            find_restarts({"piece": PathLocation(location=piece)})

    def test_a_missing_source_is_refused(self, tmp_path: Path) -> None:
        """Verify a source that does not exist is refused."""
        with pytest.raises(FileNotFoundError, match="No directory or file"):
            segment_restarts(tmp_path / "nope")

    def test_duplicates_are_removed_and_order_is_kept(self, tmp_path: Path) -> None:
        """Verify `find_restarts` gives each file once, in the order of the sources."""
        out1 = self._step_output(tmp_path, "seg-01")
        out2 = self._step_output(tmp_path, "seg-02")
        a = _touch(out1 / "output_rst.20120101000000.nc")
        b = _touch(out1 / "output_rst.20120102000000.nc")
        c = _touch(out2 / "output_rst.20120103000000.nc")
        sources = {
            str(i): PathLocation(location=p)
            for i, p in enumerate((out2, out1, b, out2))
        }

        found = find_restarts(sources)

        assert found == [c.resolve(), a.resolve(), b.resolve()]


# ----------------------------------------------------------------------------
# 7. ocean-metrics is not installed, or not usable
# ----------------------------------------------------------------------------


class TestPackageMissing:
    """A missing or unusable ocean-metrics is refused with what to do."""

    def test_blueprint_problems_gives_the_install_hint(
        self, tmp_path: Path, monkeypatch: pytest.MonkeyPatch
    ) -> None:
        """Verify a missing package is reported as the install hint."""
        monkeypatch.setitem(sys.modules, "ocean_metrics", None)

        problems = OceanMetricsApplication().blueprint_problems(_make_bp(tmp_path))

        assert problems == [MISSING_PACKAGE_MESSAGE]
        assert "pip install ocean-metrics" in MISSING_PACKAGE_MESSAGE

    async def test_the_runner_fails_with_the_install_hint(
        self, tmp_path: Path, monkeypatch: pytest.MonkeyPatch
    ) -> None:
        """Verify the step fails with the install hint, before writing anything."""
        monkeypatch.setitem(sys.modules, "ocean_metrics", None)
        bp = _make_bp(tmp_path)
        runner = _make_runner(bp)

        with pytest.raises(CstarError, match="pip install ocean-metrics"):
            await runner.run()
        await runner._on_iteration()

        assert runner.result.state.status == ExecutionStatus.FAILED
        assert MISSING_PACKAGE_MESSAGE in _errors(runner)
        assert not (_step(bp) / "work").exists()

    def test_scheduling_refuses_the_step_before_any_compute(
        self, tmp_path: Path, monkeypatch: pytest.MonkeyPatch
    ) -> None:
        """Verify a workplan step is refused at schedule time, naming the step."""
        monkeypatch.setitem(sys.modules, "ocean_metrics", None)
        bp_path = tmp_path / "check.yaml"
        serialize(bp_path, _make_bp(tmp_path))
        wp = Workplan(
            name="wp",
            description="A one-step workplan.",
            steps=[
                Step(
                    name="check",
                    application="ocean_metrics",
                    blueprint=bp_path.as_posix(),
                )
            ],
        )

        with pytest.raises(ValueError, match="Step 'check' cannot run") as excinfo:
            WorkplanTransformer(wp).apply()

        assert "pip install ocean-metrics" in str(excinfo.value)

    def test_nothing_is_wrong_with_the_fake_package_present(
        self, tmp_path: Path, om: FakeOceanMetrics
    ) -> None:
        """Verify an installed package that reads what the blueprint asks has no
        problems.
        """
        assert (
            list(OceanMetricsApplication().blueprint_problems(_make_bp(tmp_path))) == []
        )

    def test_limits_the_package_does_not_read_are_a_problem(
        self, tmp_path: Path, om: FakeOceanMetrics
    ) -> None:
        """Verify a limits file is refused under a release that does not read one."""
        bp = _make_bp(tmp_path, limits=_loc(tmp_path / "limits.yaml"))

        problems = OceanMetricsApplication().blueprint_problems(bp)

        assert len(problems) == 1
        assert "limits" in problems[0]
        assert "does not read" in problems[0]

    def test_limits_the_package_reads_are_no_problem(
        self, tmp_path: Path, install_om: Callable[..., FakeOceanMetrics]
    ) -> None:
        """Verify a limits file is accepted under a release that reads one."""
        install_om(limits=True)
        bp = _make_bp(tmp_path, limits=_loc(tmp_path / "limits.yaml"))

        assert list(OceanMetricsApplication().blueprint_problems(bp)) == []

    def test_a_gate_without_a_verdict_is_a_problem(
        self, tmp_path: Path, om: FakeOceanMetrics
    ) -> None:
        """Verify `gate: true` is refused under a release without check records,
        since the check could never stop the run.
        """
        problems = OceanMetricsApplication().blueprint_problems(
            _make_bp(tmp_path, gate=True)
        )

        assert len(problems) == 1
        assert problems[0].startswith("gate: true needs a verdict")

    @pytest.mark.parametrize("kind", ["dataclass", "pydantic", "property"])
    def test_a_gate_with_a_verdict_is_no_problem(
        self,
        tmp_path: Path,
        install_om: Callable[..., FakeOceanMetrics],
        monkeypatch: pytest.MonkeyPatch,
        kind: str,
    ) -> None:
        """Verify `gate: true` is accepted under a release whose result carries
        check records, whatever kind of class the result is.
        """
        install_om(checks=True)
        if kind == "pydantic":
            result: type = type(
                "SuiteResult", (BaseModel,), {"__annotations__": {"checks": list}}
            )
        elif kind == "property":
            result = type("SuiteResult", (), {"checks": property(lambda self: [])})
        else:
            result = _ResultWithChecks
        monkeypatch.setattr(
            sys.modules["ocean_metrics.suites.run"], "SuiteResult", result
        )

        problems = OceanMetricsApplication().blueprint_problems(
            _make_bp(tmp_path, gate=True)
        )

        assert list(problems) == []

    def test_a_method_of_the_same_name_is_not_a_verdict(
        self, tmp_path: Path, om: FakeOceanMetrics, monkeypatch: pytest.MonkeyPatch
    ) -> None:
        """Verify a result class with a `checks` method, not a field, is read as
        one without check records.
        """
        monkeypatch.setattr(
            sys.modules["ocean_metrics.suites.run"],
            "SuiteResult",
            type("R", (), {"checks": lambda self: []}),
        )

        problems = OceanMetricsApplication().blueprint_problems(
            _make_bp(tmp_path, gate=True)
        )

        assert len(problems) == 1
        assert problems[0].startswith("gate: true needs a verdict")

    def test_a_result_of_another_kind_is_no_traceback(
        self, tmp_path: Path, om: FakeOceanMetrics, monkeypatch: pytest.MonkeyPatch
    ) -> None:
        """Verify a result class that is neither a dataclass nor a pydantic model
        is read as one without check records, not a crash.
        """
        monkeypatch.setattr(
            sys.modules["ocean_metrics.suites.run"], "SuiteResult", type("R", (), {})
        )

        problems = OceanMetricsApplication().blueprint_problems(
            _make_bp(tmp_path, gate=True)
        )

        assert len(problems) == 1
        assert problems[0].startswith("gate: true needs a verdict")

    def test_a_package_that_does_not_import_is_a_problem_not_a_traceback(
        self, tmp_path: Path, om: FakeOceanMetrics, monkeypatch: pytest.MonkeyPatch
    ) -> None:
        """Verify an installed package whose `suites.run` fails to import is
        reported as one that does not import.
        """
        monkeypatch.setitem(sys.modules, "ocean_metrics.suites.run", None)

        problems = OceanMetricsApplication().blueprint_problems(_make_bp(tmp_path))

        assert len(problems) == 1
        assert "does not import" in problems[0]


# ----------------------------------------------------------------------------
# 9. The environment the suite runs in
# ----------------------------------------------------------------------------


class TestRuntimeEnvironment:
    """The suite runs on the step's CPUs, headless, with the check paths importable."""

    async def test_workers_backend_and_sys_path_during_the_run(
        self, tmp_path: Path, om: FakeOceanMetrics, monkeypatch: pytest.MonkeyPatch
    ) -> None:
        """Verify during `run_suite` dask has the available CPUs as workers, the
        backend is Agg, and each check path is first on `sys.path`, in order;
        afterwards `sys.path` and dask's setting are as they were.
        """
        monkeypatch.setattr(app, "cpus_available", lambda: 3)
        first, second = tmp_path / "checks-a", tmp_path / "checks-b"
        first.mkdir()
        second.mkdir()
        bp = _make_bp(tmp_path, check_paths={"a": _loc(first), "b": _loc(second)})
        before = list(sys.path)
        workers_before = dask.config.get("num_workers", None)

        await _make_runner(bp).run()

        (seen,) = om.seen
        assert seen["workers"] == 3
        assert seen["backend"].lower() == "agg"
        assert seen["sys_path"][:2] == [str(first.resolve()), str(second.resolve())]
        assert seen["sys_path"][2:] == before
        assert sys.path == before
        assert dask.config.get("num_workers", None) == workers_before

    async def test_sys_path_is_restored_when_the_run_raises(
        self, tmp_path: Path, om: FakeOceanMetrics
    ) -> None:
        """Verify `sys.path` is restored when `run_suite` raises."""
        folder = tmp_path / "checks"
        folder.mkdir()
        om.run_error = RuntimeError("boom")
        bp = _make_bp(tmp_path, check_paths={"proj": _loc(folder)})
        before = list(sys.path)

        with pytest.raises(RuntimeError, match="boom"):
            await _make_runner(bp).run()

        assert om.seen[0]["sys_path"][0] == str(folder.resolve())
        assert sys.path == before

    async def test_a_missing_check_path_fails_the_step(
        self, tmp_path: Path, om: FakeOceanMetrics
    ) -> None:
        """Verify a check path that is not a directory fails the step, naming it,
        before the suite runs.
        """
        missing = tmp_path / "no-such-checks"
        bp = _make_bp(tmp_path, check_paths={"proj": _loc(missing)})
        runner = _make_runner(bp)

        await runner._on_iteration()

        assert runner.result.state.status == ExecutionStatus.FAILED
        assert str(missing) in _errors(runner)
        assert "proj" in _errors(runner)
        assert om.run_paths == []


# ----------------------------------------------------------------------------
# 10. Products
# ----------------------------------------------------------------------------


class TestProducts:
    """The report's files are recorded from the suite's result."""

    async def test_the_reports_files_are_recorded_by_kind_and_role(
        self, tmp_path: Path, om: FakeOceanMetrics
    ) -> None:
        """Verify the files the result names under the step are recorded with
        their kind, role, relative path and size; a file outside the step or
        absent from disk is not.
        """
        tmp_path = tmp_path.resolve()
        bp = _make_bp(tmp_path)
        report = _step(bp) / "output" / "mid-run-check"
        files = {
            "report.pdf": "pdf-bytes",
            "figures/p1.png": "p1",
            "figures/p2.png": "p2-longer",
            "metrics.csv": "a,b\n",
            "checks.json": "[]",
            "manifest.json": "{}",
            "run.log": "log line\n",
        }
        for name, text in files.items():
            _touch(report / name, text)
        outside = _touch(tmp_path / "outside.png", "x")
        om.result = om.make_result(
            report_dir=report,
            pdf=report / "report.pdf",
            figures=[
                report / "figures" / "p1.png",
                outside,
                report / "figures" / "gone.png",
                report / "figures" / "p2.png",
            ],
            metrics=report / "metrics.csv",
            manifest=report / "manifest.json",
            log=report / "run.log",
        )
        runner = _make_runner(bp)

        await runner.run()

        base = "output/mid-run-check/"
        expected = [
            ("figure", "report.pdf", "report"),
            ("figure", "figures/p1.png", "page"),
            ("figure", "figures/p2.png", "page"),
            ("analysis", "metrics.csv", "metrics"),
            ("analysis", "checks.json", "checks"),
            ("analysis", "manifest.json", "manifest"),
            ("log", "run.log", "suite"),
        ]
        assert [
            (p.kind, p.path, p.metadata["role"], p.size_bytes) for p in runner.products
        ] == [
            (kind, base + name, role, len(files[name])) for kind, name, role in expected
        ]

    def test_no_report_dir_means_no_checks_product(self, tmp_path: Path) -> None:
        """Verify a result without a report directory records no checks file."""
        step = tmp_path / "step"
        pdf = _touch(step / "output" / "r.pdf", "x")

        products = app.suite_products(_ResultToday(report_dir=None, pdf=pdf), step)

        assert [(p.kind, p.path) for p in products] == [("figure", "output/r.pdf")]

    def test_the_suite_is_declared_as_a_config_artifact(self, tmp_path: Path) -> None:
        """Verify the application declares `work/suite.yaml` as the suite, listing
        the blueprint's check paths.
        """
        bp = _make_bp(
            tmp_path,
            check_paths={"a": _loc(tmp_path / "pa"), "b": _loc(tmp_path / "pb")},
        )

        (spec,) = OceanMetricsApplication().artifacts(bp)

        assert spec.kind == ArtifactKind.config
        assert spec.pattern == "work/suite.yaml"
        assert spec.metadata == {
            "role": "suite",
            "check_paths": [str(tmp_path / "pa"), str(tmp_path / "pb")],
        }

    def test_the_suite_declares_no_check_paths_when_there_are_none(
        self, tmp_path: Path
    ) -> None:
        """Verify the declared suite has no `check_paths` key without check paths."""
        (spec,) = OceanMetricsApplication().artifacts(_make_bp(tmp_path))

        assert spec.metadata == {"role": "suite"}

    def test_the_declared_suite_is_found_in_a_step_root(self, tmp_path: Path) -> None:
        """Verify expanding the declaration on a step root finds the suite."""
        suite = _touch(tmp_path / "step" / "work" / "suite.yaml", "name: x\n")
        specs = OceanMetricsApplication().artifacts(_make_bp(tmp_path))

        products = expand_artifacts(tmp_path / "step", specs)

        assert [(p.kind, p.path, p.metadata["role"]) for p in products] == [
            ("config", "work/suite.yaml", "suite")
        ]
        assert products[0].size_bytes == suite.stat().st_size


# ----------------------------------------------------------------------------
# 11. The contract with the real ocean-metrics, where it is installed
# ----------------------------------------------------------------------------


@pytest.mark.parametrize("template", ["mid-run-check", "input-check"])
def test_the_real_new_writes_a_suite_the_step_can_finish(
    tmp_path: Path, template: str
) -> None:
    """Verify the argv C-Star builds is one the installed `ocean-metrics-suite new`
    accepts, and that its suite, with the step's keys set, is a valid `SuiteConfig`.

    Skipped where ocean-metrics is not installed, as in CI.
    """
    pytest.importorskip("ocean_metrics")
    import numpy as np
    import xarray as xr

    om_api = app._import_ocean_metrics()
    tmp_path = tmp_path.resolve()
    run = tmp_path / "run"
    inputs = run / "tasks" / "forge" / "output"
    inputs.mkdir(parents=True)
    lat, lon = np.meshgrid(
        np.linspace(-5, 5, 64), np.linspace(140, 150, 40), indexing="ij"
    )
    dims = ("eta_rho", "xi_rho")
    grid = inputs / "dom_grid.nc"
    xr.Dataset(
        {
            "lon_rho": (dims, lon),
            "lat_rho": (dims, lat),
            "mask_rho": (dims, lat * 0 + 1),
        }
    ).to_netcdf(grid)
    xr.Dataset(attrs={"ini_time": "2012-01-01T00:00:00"}).to_netcdf(
        inputs / "dom_initial_conditions.nc"
    )
    xr.Dataset({"temp_south": (("bry_time", "xi_rho"), np.zeros((1, 40)))}).to_netcdf(
        inputs / "dom_boundary-physics_201201.nc"
    )
    (segment,) = _make_segments(run, ("seg [1]",))
    fields: dict[str, Any] = (
        {"outputs": {"seg": _loc(segment)}}
        if template == "mid-run-check"
        else {"inputs": _loc(inputs)}
    )
    bp = OceanMetricsBlueprint.model_validate(
        {
            "name": "check-bp",
            "description": "A test check.",
            "working_dir": str(run / "tasks" / "check-01"),
            "suite": template,
            "grid": _loc(grid),
            "context": {"logs": _loc(tmp_path)},
            **fields,
        }
    )
    step_root = bp.effective_working_dir
    (step_root / "work").mkdir(parents=True)
    suite_path = step_root / "work" / "suite.yaml"
    restarts = app.find_restarts(bp.outputs) if bp.outputs else []

    argv = app.suite_new_argv(
        bp,
        name="check-01",
        step_root=step_root,
        suite_path=suite_path,
        restarts=restarts,
    )
    raw = app._write_template_suite(om_api, argv, suite_path)
    raw = app._set_step_keys(raw, bp, step_root)

    om_api.config.SuiteConfig.model_validate(raw)
    assert raw["defaults"]["logs"] == str(tmp_path)


def test_the_real_final_report_takes_its_source_from_outputs(tmp_path: Path) -> None:
    """Verify ocean-metrics' shipped final-report suite, filled from `outputs` with
    the step's keys set, is a valid `SuiteConfig` that reads the segments' restarts.

    Skipped where ocean-metrics is not installed, as in CI.
    """
    pytest.importorskip("ocean_metrics")
    om_api = app._import_ocean_metrics()
    tmp_path = tmp_path.resolve()
    suite_file = tmp_path / "final-report.yaml"
    shutil.copy(Path(om_api.new.TEMPLATE).with_name("final-report.yaml"), suite_file)
    bp = _make_bp(tmp_path, suite=None, suite_file=_loc(suite_file))
    step_root = bp.effective_working_dir

    raw = app._fill_source(
        app._load_suite_file(suite_file),
        bp,
        files_for=app._files_for(bp),
        step_root=step_root,
    )
    config = om_api.config.SuiteConfig.model_validate(
        app._set_step_keys(raw, bp, step_root)
    )

    assert config.refresh is not None
    (source,) = config.refresh.sources
    assert source.files == [
        glob.escape(str(rst))
        for seg in ("seg-01", "seg-02", "seg-0[3]")
        for rst in sorted((tmp_path / "run" / "tasks" / seg / "output").iterdir())
    ]
    assert source.grid == str(tmp_path / "grid.nc")
    assert Path(source.ref).is_relative_to(step_root / "output")
    assert Path(config.refresh.catalog).is_relative_to(step_root / "output")


# ----------------------------------------------------------------------------
# 11b. Suite sources filled from output streams
# ----------------------------------------------------------------------------

STREAM_KINDS = {
    "rst": ArtifactKind.restart,
    "avg": ArtifactKind.average,
    "bgc_avg": ArtifactKind.output,
    "cdr": ArtifactKind.cdr_output,
}
"""The kind a ucla_roms step's record gives each stream's files."""

STREAMS_SUITE = """\
name: averages
catalog_search_paths:
  - rel_cat
refresh:
  catalog: /their/run/catalogs/model.yaml
  sources:
    - name: bgc_avg
      files: /their/bgc.nc
      subchunk: {ocean_time: 4}
    - name: model
      keep: latest-per-file
    - name: physics_avg
      files: /their/phys.nc
pages:
  - title: P
    section: A section.
"""
"""A suite file with three sources, in an order that is not `STREAMS` order."""
STREAMS = {"model": "rst", "physics_avg": "avg", "bgc_avg": "bgc_avg"}
"""A mixed suite: restarts beside two averaged streams."""


def _stream_segment(
    run: Path, name: str, days: Sequence[int], *, record: bool = True
) -> Path:
    """Create a step's `output` with each stream's files, and a record listing them.

    Beside them lie an unrecorded `avg` file and a partitioned piece of one.
    """
    root = run / "tasks" / name
    output = root / "output"
    listed: list[Product] = []
    for stream, kind in STREAM_KINDS.items():
        for day in days:
            file = _touch(output / f"output_{stream}.201201{day:02d}000000.nc")
            listed.append(Product(kind=kind, path=file.relative_to(root).as_posix()))
    _touch(output / "output_avg.20991231000000.nc")
    _touch(output / "output_avg.20120101000000.0.nc")
    if record:
        write_step_record(
            root,
            StepRecord(
                step=name,
                application="ucla_roms",
                blueprint=BlueprintIdentity(
                    kind="Blueprint", application="ucla_roms", name="bp"
                ),
                outcome="completed",
                finished_at=datetime(2026, 10, 15, 12, tzinfo=UTC),
                products=listed,
            ),
        )
    return output


def _outputs(*dirs: Path) -> dict[str, PathLocation]:
    return {d.parent.name: PathLocation(location=d) for d in dirs}


def _names(files: Sequence[Path]) -> list[str]:
    return [f"{f.parent.parent.name}/{f.name}" for f in files]


class TestStreamFiles:
    """`segment_stream_files` and `find_stream_files` locate one stream's files."""

    @pytest.mark.parametrize("stream", list(STREAM_KINDS))
    def test_the_record_gives_each_stream_its_own_files(
        self, tmp_path: Path, stream: str
    ) -> None:
        """Verify a stream, whatever kind the record gives it, gets exactly its
        recorded files: not another stream's, an unrecorded file, or a piece.
        """
        output = _stream_segment(tmp_path, "seg-01", (1, 2))

        found = segment_stream_files(output, stream)

        assert [f.name for f in found] == [
            f"output_{stream}.20120101000000.nc",
            f"output_{stream}.20120102000000.nc",
        ]

    def test_files_come_in_outputs_order(self, tmp_path: Path) -> None:
        """Verify each stream's files follow `outputs`, not the sorted order."""
        seg_b = _stream_segment(tmp_path, "seg-b", (3, 4))
        seg_a = _stream_segment(tmp_path, "seg-a", (1, 2))

        for stream in STREAM_KINDS:
            found = find_stream_files(_outputs(seg_b, seg_a), stream)
            assert _names(found) == [
                f"{seg}/output_{stream}.201201{day:02d}000000.nc"
                for seg, days in (("seg-b", (3, 4)), ("seg-a", (1, 2)))
                for day in days
            ]

    def test_a_stream_the_record_does_not_list_is_refused(self, tmp_path: Path) -> None:
        """Verify the message names the source, the stream and what is listed."""
        output = _stream_segment(tmp_path, "seg-01", (1,))
        record = tmp_path / "tasks" / "seg-01"
        write_step_record(
            record,
            StepRecord(
                step="seg-01",
                application="ucla_roms",
                blueprint=BlueprintIdentity(
                    kind="Blueprint", application="ucla_roms", name="bp"
                ),
                outcome="completed",
                finished_at=datetime(2026, 10, 15, 12, tzinfo=UTC),
                products=[
                    Product(kind=kind, path=f"output/output_{stream}.20120101000000.nc")
                    for stream, kind in STREAM_KINDS.items()
                    if stream != "cdr"
                ],
            ),
        )
        _touch(output / "output_cdr.20120101000000.nc")

        with pytest.raises(FileNotFoundError) as raised:
            find_stream_files(_outputs(output), "cdr")

        message = str(raised.value)
        assert message.startswith("outputs 'seg-01': ")
        assert f"no `cdr` files in {output.resolve()}" in message
        assert "it lists: avg, bgc_avg, rst" in message

    def test_a_recorded_file_missing_on_disk_is_refused(self, tmp_path: Path) -> None:
        """Verify a recorded file that is gone is refused, naming it."""
        output = _stream_segment(tmp_path, "seg-01", (1,))
        (output / "output_avg.20120101000000.nc").unlink()

        with pytest.raises(CstarError, match=r"output_avg\.20120101000000\.nc"):
            segment_stream_files(output, "avg")

    def test_a_directory_without_a_record_is_searched_by_name(
        self, tmp_path: Path
    ) -> None:
        """Verify with no record the directory itself is searched, not below it, and
        only whole files of the stream are taken.
        """
        output = _stream_segment(tmp_path, "seg-01", (1, 2), record=False)
        _touch(output / "sub" / "output_avg.20130101000000.nc")

        found = segment_stream_files(output, "avg")

        assert [f.name for f in found] == [
            "output_avg.20120101000000.nc",
            "output_avg.20120102000000.nc",
            "output_avg.20991231000000.nc",
        ]

    def test_a_directory_without_the_stream_or_a_record_is_refused(
        self, tmp_path: Path
    ) -> None:
        """Verify a searched directory with no file of the stream says so."""
        output = _stream_segment(tmp_path, "seg-01", (1,), record=False)

        with pytest.raises(FileNotFoundError, match="outputs 'seg-01': No `his` files"):
            find_stream_files(_outputs(output), "his")

    def test_a_file_is_taken_only_for_its_own_stream(self, tmp_path: Path) -> None:
        """Verify a file source gives its file for its stream, and is refused for
        another stream.
        """
        avg = _touch(tmp_path / "output_avg.20120101000000.nc")
        sources = {"one": PathLocation(location=avg)}

        assert segment_stream_files(avg, "bgc_avg") == []
        assert find_stream_files(sources, "avg") == [avg.resolve()]
        with pytest.raises(FileNotFoundError, match="not a `bgc_avg` output file"):
            find_stream_files(sources, "bgc_avg")


class TestStreamsBlueprint:
    """`streams` is a suite file's, and names are refused before the run."""

    @staticmethod
    def _bp(tmp_path: Path, text: str = STREAMS_SUITE, **changes: Any) -> Any:
        suite_file = _touch(tmp_path / "suites" / "mine.yaml", text)
        data = {"suite": None, "suite_file": _loc(suite_file), "streams": STREAMS}
        return _make_bp(tmp_path, **{**data, **changes})

    def test_streams_without_a_suite_file_are_refused(self, tmp_path: Path) -> None:
        """Verify a template with `streams` is refused."""
        with pytest.raises(ValidationError, match="remove streams"):
            _make_bp(tmp_path, streams=STREAMS)

    @pytest.mark.parametrize("name", ["", "a b", "bgc-avg", "avg.nc"])
    def test_a_stream_that_is_not_a_roms_stream_is_refused(
        self, tmp_path: Path, name: str
    ) -> None:
        """Verify a stream name must be letters, digits and underscores."""
        with pytest.raises(ValidationError, match="streams"):
            self._bp(tmp_path, streams={"model": name})

    def test_matching_sources_are_no_problem(
        self, tmp_path: Path, om: FakeOceanMetrics
    ) -> None:
        """Verify the suite's sources named as `streams` names them pass."""
        bp = self._bp(tmp_path)

        assert list(OceanMetricsApplication().blueprint_problems(bp)) == []

    @pytest.mark.parametrize(
        ("streams", "match"),
        [
            ({"model": "rst", "bgc_avg": "bgc_avg"}, "has the source physics_avg"),
            (
                {**STREAMS, "cdr_avg": "cdr", "his": "his"},
                "has no source named cdr_avg, his",
            ),
        ],
    )
    def test_check_refuses_sources_that_do_not_match(
        self, tmp_path: Path, om: FakeOceanMetrics, streams: dict[str, str], match: str
    ) -> None:
        """Verify `workplan check` lists the missing and the extra source names."""
        bp = self._bp(tmp_path, streams=streams)

        (problem,) = OceanMetricsApplication().blueprint_problems(bp)

        assert match in problem
        assert "name every source in streams or remove it from the suite" in problem

    @pytest.mark.parametrize(
        ("text", "match"),
        [
            ("refresh:\n  sources:\n    - files: x\n", "needs a name"),
            ("name: x\n", "needs a name"),
            (
                "refresh:\n  sources:\n    - name: a\n    - name: a\n",
                "repeat the names a",
            ),
        ],
    )
    def test_check_refuses_unnamed_or_repeated_sources(
        self, tmp_path: Path, om: FakeOceanMetrics, text: str, match: str
    ) -> None:
        """Verify a source without a name, or a name twice, is refused."""
        bp = self._bp(tmp_path, text=text)

        (problem,) = OceanMetricsApplication().blueprint_problems(bp)

        assert match in problem

    def test_the_directive_refuses_sources_that_do_not_match(
        self, tmp_path: Path
    ) -> None:
        """Verify `outputs-from` checks the suite's sources against `streams`."""
        suite_file = _touch(tmp_path / "two.yaml", STREAMS_SUITE)
        check = _check_step(
            tmp_path,
            ["segment-01"],
            suite=None,
            suite_file=_loc(suite_file),
            streams={"model": "rst"},
        )

        problems = OutputsFromDirective.validate_directives(
            {"steps": ["segment-01"]}, check
        )

        assert any("has the source bgc_avg, physics_avg" in p for p in problems)

    async def test_streams_without_outputs_are_refused_when_the_step_starts(
        self, tmp_path: Path, monkeypatch: pytest.MonkeyPatch
    ) -> None:
        """Verify the step fails with the message, before ocean-metrics is imported."""
        monkeypatch.setitem(sys.modules, "ocean_metrics", None)
        bp = self._bp(tmp_path, outputs={}, grid=None)
        runner = _make_runner(bp)

        with pytest.raises(CstarError) as raised:
            await runner.run()

        assert str(raised.value) == app.NO_OUTPUTS_FOR_STREAMS_MESSAGE
        assert not (_step(bp) / "work").exists()

    async def test_the_runner_fills_each_source_from_its_stream(
        self, tmp_path: Path, om: FakeOceanMetrics
    ) -> None:
        """Verify each source reads its stream's recorded files, escaped, in
        `outputs` order, whatever order the suite lists its sources in; the sources
        keep their other keys and get their own reference; the `rst` source reads
        exactly the restarts beside averaged streams; one catalog is named after
        the first source.
        """
        tmp_path = tmp_path.resolve()
        seg_b = _stream_segment(tmp_path, "seg-b", (3, 4))
        seg_a = _stream_segment(tmp_path, "seg-a", (1, 2))
        bp = self._bp(
            tmp_path,
            outputs={d.parent.name: _loc(d) for d in (seg_b, seg_a)},
        )

        await _make_runner(bp).run()

        output = _step(bp) / "output"
        suite = _suite(bp)

        def files(stream: str) -> list[str]:
            return [
                glob.escape(str(d / f"output_{stream}.201201{day:02d}000000.nc"))
                for d, days in ((seg_b, (3, 4)), (seg_a, (1, 2)))
                for day in days
            ]

        def source(name: str, stream: str, **other: Any) -> dict[str, Any]:
            return {
                "name": name,
                **other,
                "files": files(stream),
                "ref": str(output / "refs" / f"{name}.parquet"),
                "grid": str(tmp_path / "grid.nc"),
            }

        assert suite["refresh"] == {
            "catalog": str(output / "catalogs" / "bgc_avg.yaml"),
            "sources": [
                source("bgc_avg", "bgc_avg", subchunk={"ocean_time": 4}),
                source("model", "rst", keep="latest-per-file"),
                source("physics_avg", "avg"),
            ],
        }
        assert suite["catalog_search_paths"][-1] == str(output / "catalogs")
        assert om.run_paths == [_step(bp) / "work" / "suite.yaml"]


def test_the_real_suite_config_takes_three_filled_sources(tmp_path: Path) -> None:
    """Verify a suite whose three sources are filled from streams is a valid
    `SuiteConfig` with each source reading its stream's files.

    Skipped where ocean-metrics is not installed, as in CI.
    """
    pytest.importorskip("ocean_metrics")
    om_api = app._import_ocean_metrics()
    tmp_path = tmp_path.resolve()
    seg = _stream_segment(tmp_path, "seg-01", (1, 2))
    suite_file = _touch(tmp_path / "mine.yaml", STREAMS_SUITE)
    bp = _make_bp(
        tmp_path,
        suite=None,
        suite_file=_loc(suite_file),
        streams=STREAMS,
        outputs={"seg-01": _loc(seg)},
    )
    step_root = bp.effective_working_dir

    raw = app._fill_source(
        app._load_suite_file(suite_file),
        bp,
        files_for=app._files_for(bp),
        step_root=step_root,
    )
    config = om_api.config.SuiteConfig.model_validate(
        app._set_step_keys(raw, bp, step_root)
    )

    assert config.refresh is not None
    by_name = {source.name: source for source in config.refresh.sources}
    for name, stream in STREAMS.items():
        assert by_name[name].files == [
            glob.escape(str(seg / f"output_{stream}.201201{day:02d}000000.nc"))
            for day in (1, 2)
        ]
        assert by_name[name].grid == str(tmp_path / "grid.nc")


# ----------------------------------------------------------------------------
# 12. The bundled workplan template
# ----------------------------------------------------------------------------

TEMPLATE_NAME = "ocean_metrics_checks.yaml"
"""The bundled workplan template that checks a run between its segments."""
FORGE_BLUEPRINT = (
    Path(cstar.__file__).resolve().parents[1]
    / "docs"
    / "tutorials"
    / "forge_blueprint_wio_spinup.yaml"
)
"""A Forge blueprint to stand in for the user's in the template."""
HEALTH_SUITE = (
    Path(cstar.__file__).resolve().parents[1]
    / "docs"
    / "applications"
    / "analytics"
    / "ocean_metrics"
    / "health_check.yaml"
)
"""The docs' suite file for a check in series, which the template shows too."""
GATED_CHECK = HEALTH_SUITE.with_name("gated_check.yaml")
"""The docs' workplan with a gated check in series, which reads `HEALTH_SUITE`."""


class TestWorkplanTemplate:
    """The template runs a check after each segment, advisory or in series."""

    @staticmethod
    def _host(tmp_path: Path, wp_templates_dir: Path) -> Path:
        """Copy the template beside a Forge blueprint, as a user would fill it."""
        wp_path = tmp_path / TEMPLATE_NAME
        shutil.copy(wp_templates_dir / TEMPLATE_NAME, wp_path)
        shutil.copy(FORGE_BLUEPRINT, tmp_path / "forge_blueprint.yaml")
        return wp_path

    @staticmethod
    def _steps(wp_templates_dir: Path) -> dict[str, Step]:
        wp = deserialize(wp_templates_dir / TEMPLATE_NAME, Workplan)
        return {step.name: step for step in wp.steps}

    def test_workplan_check_accepts_it(
        self, tmp_path: Path, wp_templates_dir: Path, om: FakeOceanMetrics
    ) -> None:
        """Verify `cstar workplan check` resolves every step of the template, its
        check steps included, with ocean-metrics installed.
        """
        wp_path = self._host(tmp_path, wp_templates_dir)

        result = CliRunner().invoke(check_app, [wp_path.as_posix()], color=False)

        assert result.exit_code == 0, result.output
        assert "resolved for 8 step(s)" in result.stdout

    def test_workplan_check_refuses_it_without_ocean_metrics(
        self, tmp_path: Path, wp_templates_dir: Path, monkeypatch: pytest.MonkeyPatch
    ) -> None:
        """Verify the check steps are refused, with the install hint, where
        ocean-metrics is not installed.
        """
        monkeypatch.setitem(sys.modules, "ocean_metrics", None)
        wp_path = self._host(tmp_path, wp_templates_dir)

        result = CliRunner().invoke(check_app, [wp_path.as_posix()], color=False)

        assert result.exit_code == 1
        assert "cannot run" in result.output
        assert "pip install ocean-metrics" in result.output

    def test_each_check_reads_its_own_segment(self, wp_templates_dir: Path) -> None:
        """Verify each check waits for its segment only and reads only that
        segment's output, with `gate` off: check-01 written out, on the Forge
        step's grid, and the others through `outputs-from`.
        """
        steps = self._steps(wp_templates_dir)
        checks = {f"check-0{i}": f"segment-0{i}" for i in (1, 2, 3)}

        for check, segment in checks.items():
            overrides = steps[check].blueprint_overrides
            assert steps[check].application == APP_NAME
            assert steps[check].is_inline
            assert steps[check].depends_on == [segment]
            assert overrides.get("gate", False) is False

        written_out = steps["check-01"].blueprint_overrides
        assert written_out["outputs"] == {
            "segment-01": {"location": "{{output_dir: segment-01}}"}
        }
        grid = t.cast("dict[str, str]", written_out["grid"])
        assert grid["location"].startswith("{{root_dir: forge}}/input_data/")
        assert not steps["check-01"].directives

        for check in ("check-02", "check-03"):
            segment = checks[check]
            assert steps[check].directives == {"outputs-from": {"steps": [segment]}}
            assert not {"outputs", "grid"} & set(steps[check].blueprint_overrides)

    def test_advisory_checks_hold_nothing_back(self, wp_templates_dir: Path) -> None:
        """Verify no step waits for an advisory check, so the run goes on while it
        checks.
        """
        steps = self._steps(wp_templates_dir)

        waited_for = {dep for step in steps.values() for dep in step.depends_on}

        assert {"check-01", "check-03"}.isdisjoint(waited_for)
        assert steps["segment-02"].depends_on == ["forge", "segment-01"]

    def test_a_check_in_series_holds_back_the_next_segment(
        self, wp_templates_dir: Path
    ) -> None:
        """Verify the next segment waits for the check in series, and still
        continues from the segment before it.
        """
        steps = self._steps(wp_templates_dir)

        waiting = [
            name for name, step in steps.items() if "check-02" in step.depends_on
        ]

        assert waiting == ["segment-03"]
        assert steps["segment-03"].depends_on == ["forge", "segment-02", "check-02"]
        assert steps["segment-03"].directives == {
            "continue-from": {"step": "segment-02"}
        }
        assert steps["check-02"].blueprint_overrides["gate"] is False

    def test_the_check_in_series_runs_run_health_only(
        self, wp_templates_dir: Path
    ) -> None:
        """Verify the check in series, in the template and in the docs' gated
        example, reads a suite file of the user's own, not the shipped
        mid-run-check with its observation pages, and that the suite the template
        shows for it is the docs' run-health suite, whose pages are all run
        health and whose one named refresh: source outputs-from fills.
        """
        gated = {step.name: step for step in deserialize(GATED_CHECK, Workplan).steps}
        lines = (wp_templates_dir / TEMPLATE_NAME).read_text().splitlines()
        start = lines.index("  #   name: health-check")
        end = lines.index("  - name: check-02")
        shown = "\n".join(line.removeprefix("  #   ") for line in lines[start:end])
        suite = yaml.safe_load(HEALTH_SUITE.read_text())

        for steps in (self._steps(wp_templates_dir), gated):
            assert "check-02" in steps["segment-03"].depends_on
            overrides = steps["check-02"].blueprint_overrides
            assert "suite" not in overrides
            assert "suite_file" in overrides
        assert yaml.safe_load(shown) == suite
        assert all(set(page) == {"title", "health"} for page in suite["pages"])
        assert app._suite_file_problem(HEALTH_SUITE, {}) is None

    def test_the_final_report_reads_every_segment(self, wp_templates_dir: Path) -> None:
        """Verify the final report waits for every segment, not for the checks,
        and reads their outputs in order through a suite file.
        """
        segments = ["segment-01", "segment-02", "segment-03"]
        final = self._steps(wp_templates_dir)["final-report"]

        assert final.depends_on == segments
        assert "suite_file" in final.blueprint_overrides
        assert final.directives == {"outputs-from": {"steps": segments}}
        assert not {"outputs", "grid"} & set(final.blueprint_overrides)


# ----------------------------------------------------------------------------
# 13. The outputs-from directive
# ----------------------------------------------------------------------------

_ROMS_TEMPLATE = "ucla_roms/blueprint.4.0.0.yaml"
"""The ucla_roms blueprint the segments' records name, in the templates directory."""


def _roms_blueprint(bp_templates_dir: Path, path: Path, grid: str) -> Path:
    """Write a ucla_roms blueprint, as a segment ran it, with its grid at `grid`."""
    data = yaml.safe_load((bp_templates_dir / _ROMS_TEMPLATE).read_text())
    data["grid"]["data"][0]["location"] = grid
    _touch(path, yaml.safe_dump(data, sort_keys=False))
    return path


def _record_for(
    step: LiveStep, blueprint_file: str, application: str = "ucla_roms"
) -> None:
    """Write the record of a completed step that ran `blueprint_file`."""
    write_step_record(
        step.fsm.root_dir,
        StepRecord(
            step=step.name,
            application=application,
            blueprint=BlueprintIdentity(
                kind="Blueprint", application=application, name="bp"
            ),
            blueprint_file=blueprint_file,
            outcome="completed",
            finished_at=datetime(2026, 10, 15, 12, tzinfo=UTC),
        ),
    )


def _segment(
    root: Path,
    bp_templates_dir: Path,
    name: str,
    grid: str,
    *,
    record: str | None = "work/blueprint.yaml",
    deferred: bool = False,
    depends_on: Sequence[str] = (),
) -> LiveStep:
    """Build a ROMS step that ran, with a record naming a blueprint on `grid`.

    A `record` of `None` writes no record, and `""` a record with no blueprint file.
    """
    step = LiveStep(
        name=name,
        application="ucla_roms",
        blueprint=({"from_step": "forge"} if deferred else "unused.yaml"),  # type: ignore[arg-type]
        working_dir=root / name,
        depends_on=list(depends_on),
    )
    _roms_blueprint(bp_templates_dir, step.fsm.root_dir / "work/blueprint.yaml", grid)
    if record is not None:
        _record_for(step, record)
    return step


def _check_step(tmp_path: Path, steps: Sequence[str], **blueprint: Any) -> LiveStep:
    """Build a `mid-run-check` step that reads `steps` through `outputs-from`."""
    root = tmp_path / "check"
    path = tmp_path / "check_bp.yaml"
    data = {
        "name": "check",
        "description": "A check.",
        "working_dir": str(root),
        "suite": "mid-run-check",
        **blueprint,
    }
    serialize(path, OceanMetricsBlueprint.model_validate(data))
    return LiveStep(
        name="check",
        application="ocean_metrics",
        blueprint=path.as_posix(),
        working_dir=root,
        depends_on=list(steps),
        directives={"outputs-from": {"steps": list(steps)}},
    )


def _plan(*steps: LiveStep) -> LiveWorkplan:
    return LiveWorkplan(name="wp", description="A workplan.", steps=list(steps))


def _filled(check: LiveStep, plan: LiveWorkplan) -> OceanMetricsBlueprint:
    """Apply the check's directive and read the blueprint it wrote."""
    config = t.cast("dict[str, Any]", check.directives["outputs-from"])
    (filled,) = OutputsFromDirective(config, workplan=plan)(check)
    return deserialize(filled.blueprint_path, OceanMetricsBlueprint)


class TestOutputsFromDirective:
    """The directive fills `outputs` and `grid` from the steps it names."""

    def test_the_application_lists_and_registers_it(self) -> None:
        """Verify the application may declare the directive, and the run finds it."""
        assert OceanMetricsApplication.directives == (OutputsFromDirective,)
        assert DirectiveConfig.directive_map["outputs-from"] is OutputsFromDirective
        assert OutputsFromDirective.suffix() == "ofrom"

    def test_it_fills_outputs_by_step_name_and_the_first_steps_grid(
        self, tmp_path: Path, bp_templates_dir: Path
    ) -> None:
        """Verify `outputs` holds each step's `output` directory under its name, in
        the order given, not sorted, and `grid` is the first named step's.
        """
        early = _segment(tmp_path, bp_templates_dir, "seg-b", "/grids/b.nc")
        late = _segment(tmp_path, bp_templates_dir, "seg-a", "/grids/a.nc")
        check = _check_step(tmp_path, ["seg-b", "seg-a"])

        bp = _filled(check, _plan(late, early, check))

        assert list(bp.outputs) == ["seg-b", "seg-a"]
        assert bp.outputs["seg-b"].location == early.fsm.output_dir
        assert bp.outputs["seg-a"].location == late.fsm.output_dir
        assert bp.grid is not None
        assert bp.grid.location == Path("/grids/b.nc")

    def test_a_deferred_segment_gives_its_grid_from_its_record(
        self, tmp_path: Path, bp_templates_dir: Path
    ) -> None:
        """Verify a segment whose blueprint came from a Forge step gives the grid
        from its record, with no output of the Forge step in sight.
        """
        segment = _segment(
            tmp_path,
            bp_templates_dir,
            "segment-01",
            "/grids/g.nc",
            deferred=True,
            depends_on=["forge"],
        )
        check = _check_step(tmp_path, ["segment-01"])
        forge = LiveStep(
            name="forge",
            application="forge",
            blueprint="unused.yaml",
            working_dir=tmp_path / "forge",
        )

        bp = _filled(check, _plan(forge, segment, check))

        assert segment.is_deferred
        assert bp.grid is not None
        assert bp.grid.location == Path("/grids/g.nc")
        assert not (tmp_path / "forge").exists()

    def test_the_output_dir_is_what_the_placeholder_resolves_to(
        self, tmp_path: Path, bp_templates_dir: Path
    ) -> None:
        """Verify the directory is the one `{{output_dir: <step>}}` fills in."""
        segment = _segment(tmp_path, bp_templates_dir, "segment-01", "/grids/g.nc")
        check = _check_step(tmp_path, ["segment-01"])
        fsms = {step.name: step.fsm for step in (segment, check)}

        bp = _filled(check, _plan(segment, check))

        assert str(bp.outputs["segment-01"].location) == fsm_resolver(
            fsms.__getitem__, "segment-01", "output_dir"
        )

    @pytest.mark.parametrize(
        ("config", "match"),
        [
            ({}, "supported configuration: steps"),
            ({"steps": ["a"], "path": "x"}, "supported configuration: steps"),
            ({"steps": "a"}, "must be a list of step names, not the string 'a'"),
            ({"steps": {"a": 1}}, "must be a list of step names, got dict"),
            ({"steps": []}, "at least one step"),
            ({"steps": [""]}, "non-empty step names"),
            ({"steps": ["  "]}, "non-empty step names"),
            ({"steps": [3]}, "non-empty step names"),
            ({"steps": ["a", "a"]}, "step 'a' is listed twice"),
            ({"steps": ["a@b@c"]}, "Invalid step reference"),
            ({"steps": ["a@spinup"]}, "reads steps of this workplan"),
        ],
    )
    def test_a_bad_config_is_refused(
        self, tmp_path: Path, config: dict[str, Any], match: str
    ) -> None:
        """Verify each config problem is reported at schedule time with its own
        message, by `validate_directives`, and at run time as `NotImplementedError`.
        """
        check = _check_step(tmp_path, [])

        problems = OutputsFromDirective.validate_directives(config, check)

        assert any(re.search(match, problem) for problem in problems), problems
        assert OutputsFromDirective.referenced_steps(config) == ()
        if config:
            with pytest.raises(NotImplementedError, match=match):
                OutputsFromDirective(config, workplan=_plan(check))

    def test_referenced_steps_are_stripped_and_ordered(self) -> None:
        """Verify the names come back as written, stripped, in order."""
        config = {"steps": [" segment-10 ", "segment-9"]}

        assert OutputsFromDirective.referenced_steps(config) == (
            "segment-10",
            "segment-9",
        )

    def test_a_step_that_is_not_a_roms_step_is_refused(self, tmp_path: Path) -> None:
        """Verify a named step that runs another application is reported, and a
        ROMS step beside it is not.
        """
        other = LiveStep(
            name="other",
            application="hello_world",
            blueprint="unused.yaml",
            working_dir=tmp_path / "other",
        )
        roms = LiveStep(
            name="roms",
            application="ucla_roms",
            blueprint="unused.yaml",
            working_dir=tmp_path / "roms",
        )
        check = _check_step(tmp_path, ["other", "roms"])

        problems = collect_directive_problems([other, roms, check])

        assert len(problems) == 1
        assert "step 'check' directive 'outputs-from'" in problems[0]
        assert "step 'other' runs application 'hello_world'" in problems[0]
        assert "ucla_roms, ucla_roms_gpu" in problems[0]

    def test_a_step_that_is_not_upstream_is_refused(
        self, tmp_path: Path, bp_templates_dir: Path
    ) -> None:
        """Verify a named step the check does not depend on is reported."""
        segment = _segment(tmp_path, bp_templates_dir, "segment-01", "/g.nc")
        check = _check_step(tmp_path, ["segment-01"])
        check = LiveStep.from_step(check, update={"depends_on": []})

        problems = collect_directive_problems([segment, check])

        assert any("not an upstream dependency" in problem for problem in problems)

    def test_a_clean_step_has_no_problem(self, tmp_path: Path) -> None:
        """Verify a check with neither `outputs` nor `grid` passes."""
        check = _check_step(tmp_path, ["segment-01"])

        assert (
            OutputsFromDirective.validate_directives({"steps": ["segment-01"]}, check)
            == []
        )

    @pytest.mark.parametrize(
        ("blueprint", "match"),
        [
            pytest.param(
                lambda tmp: {
                    "outputs": {"s": _loc(tmp / "o")},
                    "grid": _loc(tmp / "g.nc"),
                },
                "sets outputs and grid by hand, which outputs-from fills",
                id="hand-set outputs and grid",
            ),
            pytest.param(
                lambda tmp: {
                    "suite": "input-check",
                    "inputs": _loc(tmp / "i"),
                    "grid": _loc(tmp / "g.nc"),
                },
                "reads inputs, not restarts",
                id="input-check",
            ),
            pytest.param(
                lambda tmp: {
                    "suite": None,
                    "suite_file": _loc(
                        _touch(
                            tmp / "two.yaml",
                            yaml.safe_dump(
                                {"refresh": {"sources": [{"name": "a"}, {"name": "b"}]}}
                            ),
                        )
                    ),
                },
                "outputs fill one refresh: source, and the suite file",
                id="two-source suite file",
            ),
            pytest.param(
                lambda tmp: {
                    "suite": None,
                    "suite_file": _loc(_touch(tmp / "bad.yaml", "- a\n- b\n")),
                },
                "cannot be read",
                id="unreadable suite file",
            ),
        ],
    )
    def test_a_blueprint_the_directive_cannot_fill_is_refused(
        self, tmp_path: Path, blueprint: Callable[[Path], dict[str, Any]], match: str
    ) -> None:
        """Verify the step's blueprint is checked at schedule time."""
        check = _check_step(tmp_path, ["segment-01"], **blueprint(tmp_path))

        problems = OutputsFromDirective.validate_directives(
            {"steps": ["segment-01"]}, check
        )

        assert any(match in problem for problem in problems), problems

    def test_a_blueprint_that_does_not_build_is_left_to_preflight(
        self, tmp_path: Path
    ) -> None:
        """Verify a blueprint that cannot be built adds no problem of its own."""
        check = _check_step(tmp_path, ["segment-01"])
        check = LiveStep.from_step(
            check, update={"blueprint_overrides": {"outputs": {"s": _loc(tmp_path)}}}
        )

        assert (
            OutputsFromDirective.validate_directives({"steps": ["segment-01"]}, check)
            == []
        )

    def test_a_deferred_check_blueprint_is_not_inspected(self, tmp_path: Path) -> None:
        """Verify a check whose own blueprint is deferred is not read at schedule time."""
        check = LiveStep(
            name="check",
            application="ocean_metrics",
            blueprint={"from_step": "forge"},  # type: ignore[arg-type]
            working_dir=tmp_path / "check",
        )

        assert (
            OutputsFromDirective.validate_directives({"steps": ["segment-01"]}, check)
            == []
        )

    @pytest.mark.parametrize(
        ("record", "match"),
        [
            pytest.param(None, "has no record", id="no record"),
            pytest.param("", "does not name the blueprint it ran", id="no file named"),
            pytest.param("work/gone.yaml", "cannot be loaded", id="file gone"),
        ],
    )
    def test_a_step_without_a_usable_record_is_refused(
        self,
        tmp_path: Path,
        bp_templates_dir: Path,
        record: str | None,
        match: str,
    ) -> None:
        """Verify a missing record, or one naming no blueprint, says what to do."""
        segment = _segment(
            tmp_path, bp_templates_dir, "segment-01", "/g.nc", record=record
        )
        check = _check_step(tmp_path, ["segment-01"])

        with pytest.raises(CstarError, match=match) as raised:
            _filled(check, _plan(segment, check))

        assert "segment-01" in str(raised.value)
        assert "set `outputs` and `grid` on the check step" in str(raised.value)

    def test_a_blueprint_that_sets_what_it_fills_is_refused_when_it_starts(
        self, tmp_path: Path, bp_templates_dir: Path
    ) -> None:
        """Verify a blueprint seen only when the step starts, which sets `outputs`
        and `grid`, is refused rather than merged with what the directive fills.
        """
        segment = _segment(tmp_path, bp_templates_dir, "segment-01", "/g.nc")
        check = _check_step(
            tmp_path,
            ["segment-01"],
            outputs={"mine": _loc(tmp_path / "mine")},
            grid=_loc(tmp_path / "mine.nc"),
        )

        with pytest.raises(CstarError, match="sets outputs and grid by hand"):
            _filled(check, _plan(segment, check))

    def test_a_remote_grid_is_refused(
        self, tmp_path: Path, bp_templates_dir: Path
    ) -> None:
        """Verify a grid that is not a local file is refused."""
        segment = _segment(
            tmp_path, bp_templates_dir, "segment-01", "https://example.org/g.nc"
        )
        check = _check_step(tmp_path, ["segment-01"])

        with pytest.raises(CstarError, match="reads one local grid file"):
            _filled(check, _plan(segment, check))

    def test_steps_on_different_grids_are_refused_before_the_run(
        self, tmp_path: Path, bp_templates_dir: Path
    ) -> None:
        """Verify `verify` lists each step with its grid, and says what to do."""
        parent = _segment(tmp_path, bp_templates_dir, "parent", "/grids/parent.nc")
        child = _segment(tmp_path, bp_templates_dir, "child", "/grids/child.nc")
        check = _check_step(tmp_path, ["parent", "child"])
        directive = OutputsFromDirective(
            {"steps": ["parent", "child"]}, workplan=_plan(parent, child, check)
        )

        with pytest.raises(CstarError, match="different grids") as raised:
            directive.verify(check)

        message = str(raised.value)
        assert "parent: /grids/parent.nc" in message
        assert "child: /grids/child.nc" in message
        assert "give each grid its own check step" in message

    def test_steps_on_one_grid_pass_verification(
        self, tmp_path: Path, bp_templates_dir: Path
    ) -> None:
        """Verify one grid, spelled two ways, is one grid."""
        (tmp_path / "grids").mkdir()
        a = _segment(tmp_path, bp_templates_dir, "a", str(tmp_path / "grids/g.nc"))
        b = _segment(
            tmp_path, bp_templates_dir, "b", str(tmp_path / "grids/../grids/g.nc")
        )
        check = _check_step(tmp_path, ["a", "b"])

        OutputsFromDirective({"steps": ["a", "b"]}, workplan=_plan(a, b, check)).verify(
            check
        )


class TestNoRestartsToCheck:
    """A `mid-run-check` that starts without `outputs` is refused."""

    async def test_it_is_refused_before_ocean_metrics_is_imported(
        self, tmp_path: Path, monkeypatch: pytest.MonkeyPatch
    ) -> None:
        """Verify the step fails naming both fixes, even where ocean-metrics is
        not installed, and writes nothing.
        """
        monkeypatch.setitem(sys.modules, "ocean_metrics", None)
        bp = OceanMetricsBlueprint.model_validate(
            {
                "name": "bp",
                "description": "d",
                "working_dir": str(tmp_path / "check"),
                "suite": "mid-run-check",
            }
        )
        runner = _make_runner(bp)

        with pytest.raises(CstarError, match="no restarts to check") as raised:
            await runner.run()
        await runner._on_iteration()

        assert str(raised.value) == app.NO_RESTARTS_MESSAGE
        assert "`outputs` and `grid`" in app.NO_RESTARTS_MESSAGE
        assert "`outputs-from` directive" in app.NO_RESTARTS_MESSAGE
        assert runner.result.state.status == ExecutionStatus.FAILED
        assert app.NO_RESTARTS_MESSAGE in _errors(runner)
        assert not (_step(bp) / "work").exists()


class TestOutputsFromThroughScheduling:
    """A workplan check step goes from the workplan file to the suite's argv."""

    WORKPLAN = """\
schema_version: '1.3.0'
name: checks
description: One segment, checked.
state: draft
steps:
  - name: forge
    application: forge
    blueprint: FORGE_BLUEPRINT
  - name: segment-01
    application: ucla_roms
    blueprint:
      from_step: forge
    depends_on: [forge]
    compute_overrides:
      scheduler:
        num_cpus: 16
  - name: check-01
    application: ocean_metrics
    blueprint: inline
    depends_on: [segment-01]
    directives:
      outputs-from:
        steps: [segment-01]
    blueprint_overrides:
      suite: mid-run-check
"""

    def _host(self, tmp_path: Path) -> Path:
        wp_path = tmp_path / "checks.yaml"
        forge = shutil.copy(FORGE_BLUEPRINT, tmp_path / "forge_blueprint.yaml")
        wp_path.write_text(self.WORKPLAN.replace("FORGE_BLUEPRINT", str(forge)))
        return wp_path

    def test_workplan_check_accepts_a_step_with_neither_outputs_nor_grid(
        self, tmp_path: Path, om: FakeOceanMetrics
    ) -> None:
        """Verify `cstar workplan check` accepts the step."""
        wp_path = self._host(tmp_path)

        result = CliRunner().invoke(check_app, [wp_path.as_posix()], color=False)

        assert result.exit_code == 0, result.output
        assert "resolved for 3 step(s)" in result.stdout

    async def test_the_directive_fills_the_suite_the_step_runs(
        self,
        tmp_path: Path,
        bp_templates_dir: Path,
        om: FakeOceanMetrics,
        monkeypatch: pytest.MonkeyPatch,
    ) -> None:
        """Verify the transformed, materialized step has no `outputs` or `grid`;
        applying its directives on the compute node fills them from the segment's
        record; and the suite is written for that segment's restarts on its grid.
        """
        monkeypatch.setenv(ENV_CSTAR_DATA_HOME, str(tmp_path / "home"))
        wp_path = self._host(tmp_path)
        transformed = WorkplanTransformer(deserialize(wp_path, Workplan)).apply()
        steps = materialize_inline_blueprints(
            [t.cast("LiveStep", step) for step in transformed.steps]
        )
        plan = LiveWorkplan.model_validate({**transformed.model_dump(), "steps": steps})
        segment, check = plan["segment-01"], plan["check-01"]

        scheduled = deserialize(check.blueprint_path, OceanMetricsBlueprint)
        assert not scheduled.outputs
        assert scheduled.grid is None

        grid = tmp_path / "forge_input" / "grid.nc"
        _roms_blueprint(
            bp_templates_dir, segment.fsm.root_dir / "work/blueprint.yaml", str(grid)
        )
        _record_for(segment, "work/blueprint.yaml")
        restart = _touch(segment.fsm.output_dir / "output_rst.20120101000000.nc")
        directive_file = prepare_directive_file(check)
        monkeypatch.setenv(ENV_CSTAR_RUNID, "run")
        monkeypatch.setattr(
            DirectiveConfig, "load_workplan", classmethod(lambda cls: plan)
        )

        filled = DirectiveConfig.apply_directives(
            str(directive_file), str(check.blueprint_path)
        )

        bp = deserialize(Path(filled), OceanMetricsBlueprint)
        assert list(bp.outputs) == ["segment-01"]
        runner = _make_runner(bp, step="check-01")
        await runner.run()
        argv = om.argvs[0]
        assert _flag(argv, "--grid") == str(grid)
        assert argv[argv.index("--files") + 1 :] == [glob.escape(str(restart))]


class TestUnfilledFields:
    """A step that leaves `outputs` to nothing is refused before any segment runs."""

    SEGMENT = """\
schema_version: '1.3.0'
name: checks
description: One segment, checked.
state: draft
steps:
  - name: forge
    application: forge
    blueprint: FORGE_BLUEPRINT
  - name: segment-01
    application: ucla_roms
    blueprint:
      from_step: forge
    depends_on: [forge]
    compute_overrides:
      scheduler:
        num_cpus: 16
  - name: check-01
    application: ocean_metrics
    blueprint: inline
    depends_on: [segment-01]
"""
    CHECKS: t.ClassVar[dict[str, tuple[dict[str, Any], str]]] = {
        "mid-run-check": ({"suite": "mid-run-check"}, NO_RESTARTS_MESSAGE),
        "suite-file-streams": (
            {"suite_file": {"location": "SUITE"}, "streams": {"model": "avg"}},
            NO_OUTPUTS_FOR_STREAMS_MESSAGE,
        ),
    }

    def _workplan(
        self,
        tmp_path: Path,
        case: str,
        *,
        directive: bool = False,
        written_out: bool = False,
    ) -> Path:
        overrides, _ = self.CHECKS[case]
        suite = _touch(tmp_path / "suite.yaml", SOURCE_SUITE)
        overrides = yaml.safe_load(
            yaml.safe_dump(overrides).replace("SUITE", str(suite))
        )
        if written_out:
            overrides |= {
                "outputs": {"segment-01": {"location": "{{output_dir: segment-01}}"}},
                "grid": _loc(tmp_path / "grid.nc"),
            }
        forge = shutil.copy(FORGE_BLUEPRINT, tmp_path / "forge_blueprint.yaml")
        text = self.SEGMENT.replace("FORGE_BLUEPRINT", str(forge))
        if directive:
            text += (
                "    directives:\n      outputs-from:\n        steps: [segment-01]\n"
            )
        text += "    blueprint_overrides:\n" + "".join(
            f"      {line}\n" for line in yaml.safe_dump(overrides).splitlines()
        )
        path = tmp_path / "checks.yaml"
        path.write_text(text)
        return path

    @pytest.mark.parametrize("case", list(CHECKS))
    def test_workplan_check_refuses_a_step_nothing_fills(
        self, tmp_path: Path, om: FakeOceanMetrics, case: str
    ) -> None:
        """Verify `cstar workplan check` refuses the step, naming why."""
        wp_path = self._workplan(tmp_path, case)

        result = CliRunner().invoke(check_app, [wp_path.as_posix()], color=False)

        assert result.exit_code == 1
        assert self.CHECKS[case][1] in result.output

    @pytest.mark.parametrize("case", list(CHECKS))
    @pytest.mark.parametrize("how", ["directive", "written_out"])
    def test_workplan_check_accepts_a_step_something_fills(
        self, tmp_path: Path, om: FakeOceanMetrics, case: str, how: str
    ) -> None:
        """Verify `cstar workplan check` accepts the step with an `outputs-from`
        directive, or with `outputs` and `grid` written out.
        """
        wp_path = self._workplan(
            tmp_path,
            case,
            directive=how == "directive",
            written_out=how == "written_out",
        )

        result = CliRunner().invoke(check_app, [wp_path.as_posix()], color=False)

        assert result.exit_code == 0, result.output

    @pytest.mark.parametrize("given", [False, True])
    def test_blueprint_check_refuses_a_file_without_outputs(
        self, tmp_path: Path, om: FakeOceanMetrics, given: bool
    ) -> None:
        """Verify `cstar blueprint check` refuses a `mid-run-check` blueprint file
        with neither `outputs` nor `grid`, and passes one with both.
        """
        data: dict[str, Any] = {
            "application": APP_NAME,
            "name": "check-bp",
            "description": "A test check.",
            "suite": "mid-run-check",
        }
        if given:
            outputs = _make_segments(tmp_path / "run")
            data["outputs"] = {out.parent.name: _loc(out) for out in outputs}
            data["grid"] = _loc(tmp_path / "grid.nc")
        path = tmp_path / "check.yaml"
        path.write_text(yaml.safe_dump(data))

        result = CliRunner().invoke(blueprint_check, [str(path)], color=False)

        assert (result.exit_code == 0) is given, result.output
        assert (NO_RESTARTS_MESSAGE in result.stderr) is not given

    def test_the_hook_asks_for_outputs_only_when_nothing_fills_them(
        self, tmp_path: Path
    ) -> None:
        """Verify `unfilled_problems` is empty once the directive's fields are
        filled, and holds the message when none are.
        """
        bp = _make_bp(tmp_path, outputs={}, grid=None)
        hook = OceanMetricsApplication().unfilled_problems

        assert hook(bp, OutputsFromDirective.FILLS) == []
        assert hook(bp, frozenset()) == [NO_RESTARTS_MESSAGE]
