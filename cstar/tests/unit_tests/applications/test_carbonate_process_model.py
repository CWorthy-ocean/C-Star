import logging
import subprocess
import textwrap
import time
import typing as t
from collections.abc import Callable, Mapping
from pathlib import Path
from typing import Any
from unittest import mock

import pytest
import xarray as xr
import yaml
from pydantic import ValidationError

from cstar.applications.carbonate_process_model import fetch
from cstar.applications.carbonate_process_model import model as model_module
from cstar.applications.carbonate_process_model.app import (
    EXPERIMENTAL_MESSAGE,
    OUTPUT_IGNORED_MESSAGE,
    CarbonateProcessModelApplication,
    CarbonateProcessModelRunner,
    input_digests,
)
from cstar.applications.carbonate_process_model.blueprint import (
    APP_NAME,
    CarbonateProcessModelBlueprint,
)
from cstar.applications.carbonate_process_model.fetch import (
    CACHE_DIRNAME,
    cache_entry,
    model_source,
)
from cstar.applications.carbonate_process_model.file_system import (
    CarbonateFileSystemManager,
)
from cstar.applications.carbonate_process_model.model import (
    BASELINE_CHECK_LABEL,
    model_folder,
    result_problems,
    run_driver,
)
from cstar.applications.core import ArtifactKind, RunnerRequest, get_application
from cstar.base.exceptions import CstarError, CstarExpectationFailed
from cstar.entrypoint.config import ServiceConfiguration
from cstar.execution.handler import ExecutionStatus
from cstar.orchestration.manifest import expand_artifacts, product_digest
from cstar.orchestration.models import CodeRepository
from cstar.orchestration.serialization import load_blueprint

COMMIT = "0123456789abcdef0123456789abcdef01234567"
"""A well-formed commit hash that no repository has."""

APP_MODULE = "cstar.applications.carbonate_process_model.app"
MODEL_MODULE = "cstar.applications.carbonate_process_model.model"

CODE = {
    "location": "https://github.com/example/carbonate-process-model",
    "commit": COMMIT,
}


def _blueprint(tmp_path: Path, **overrides: t.Any) -> CarbonateProcessModelBlueprint:
    """Build a blueprint that runs in a directory of its own under *tmp_path*."""
    working_dir = tmp_path / "run"
    working_dir.mkdir(exist_ok=True)
    kwargs: dict[str, t.Any] = {
        "name": "Carb Run",
        "description": "a test run",
        "code": CODE,
        "working_dir": working_dir,
        "box": {"volume": 1.0},
        "forcing": {"location": str(tmp_path / "forcing.nc")},
        "doses": {"a": {"amount": 2.0}},
        **overrides,
    }
    return CarbonateProcessModelBlueprint(**kwargs)


def _make_runner(
    blueprint: CarbonateProcessModelBlueprint, *, clobber: bool = False
) -> CarbonateProcessModelRunner:
    """Construct a runner wired to *blueprint* without touching disk."""
    request: RunnerRequest[CarbonateProcessModelBlueprint] = RunnerRequest(
        "unused://blueprint", CarbonateProcessModelBlueprint, clobber=clobber
    )
    request._bp = blueprint
    service_config = ServiceConfiguration(
        as_service=False,
        loop_delay=0,
        health_check_frequency=None,
        log_level=logging.DEBUG,
        health_check_log_threshold=10,
        name="test_carbonate_runner",
    )
    return CarbonateProcessModelRunner(request, service_config)


class TestBlueprint:
    """The blueprint model."""

    def test_the_application_is_registered(self, tmp_path: Path) -> None:
        """Verify the application registers with its schema version and one-node needs."""
        assert isinstance(get_application(APP_NAME), CarbonateProcessModelApplication)
        bp = _blueprint(tmp_path)
        assert bp.schema_version == "1.0.0"
        needs = bp.compute_needs
        assert (needs.tasks, needs.single_node) == (1, True)

    def test_code_accepts_a_full_hash_and_an_https_url(self, tmp_path: Path) -> None:
        """Verify a 40-character lowercase hash of a remote repository is accepted."""
        bp = _blueprint(tmp_path)
        assert bp.code.commit == COMMIT
        assert str(bp.code.location) == CODE["location"]

    @pytest.mark.parametrize(
        "code",
        [
            pytest.param({**CODE, "commit": COMMIT[:7]}, id="short-hash"),
            pytest.param({**CODE, "commit": COMMIT.upper()}, id="uppercase-hash"),
            pytest.param({"location": CODE["location"], "branch": "main"}, id="branch"),
            pytest.param({**CODE, "filter": {"directory": "src"}}, id="filter"),
            pytest.param(
                {**CODE, "location": "/local/model/checkout"}, id="local-path"
            ),
        ],
    )
    def test_code_refuses(self, tmp_path: Path, code: dict[str, t.Any]) -> None:
        """Verify `code` must be a full lowercase hash of a remote repository, unfiltered."""
        with pytest.raises(ValidationError):
            _blueprint(tmp_path, code=code)

    def test_an_unknown_key_is_refused(self, tmp_path: Path) -> None:
        """Verify a misspelled top-level key is an error, not silently ignored."""
        with pytest.raises(ValidationError, match="enginee"):
            _blueprint(tmp_path, enginee={"name": "x"})

    def test_model_mapping_keeps_only_what_the_model_reads(
        self, tmp_path: Path
    ) -> None:
        """Verify the mapping is the identity keys and the sections that are set."""
        bp = _blueprint(
            tmp_path,
            engine={"name": "solver"},
            run={"days": 3},
            baseline=True,
            output={"path": "elsewhere"},
        )
        assert bp.model_mapping() == {
            "application": APP_NAME,
            "name": "Carb Run",
            "description": "a test run",
            "engine": {"name": "solver"},
            "box": {"volume": 1.0},
            "forcing": {"location": str(tmp_path / "forcing.nc")},
            "doses": {"a": {"amount": 2.0}},
            "run": {"days": 3},
        }

    def test_model_mapping_without_doses_drops_only_doses(self, tmp_path: Path) -> None:
        """Verify `doses=False` removes the `doses` section and nothing else."""
        bp = _blueprint(tmp_path, run={"days": 3})
        full = bp.model_mapping()
        twin = bp.model_mapping(doses=False)
        assert "doses" in full
        assert twin == {k: v for k, v in full.items() if k != "doses"}

    def test_relative_locations_anchor_to_the_blueprint_file(
        self, tmp_path: Path
    ) -> None:
        """Verify a blueprint file's relative `location` values become absolute."""
        bp_dir = tmp_path / "blueprints"
        bp_dir.mkdir()
        blueprint_file = bp_dir / "carbonate.yaml"
        blueprint_file.write_text(
            textwrap.dedent(
                f"""\
                name: carb
                description: test
                application: {APP_NAME}
                code:
                  location: {CODE["location"]}
                  commit: {COMMIT}
                box:
                  volume: 1.0
                forcing:
                  location: data/forcing.nc
                water_column:
                  location: ../roms/column.nc
                """
            )
        )

        bp = load_blueprint(blueprint_file, CarbonateProcessModelBlueprint)

        root = bp_dir.resolve()
        assert bp.forcing == {"location": str(root / "data" / "forcing.nc")}
        assert bp.water_column == {"location": str(root.parent / "roms" / "column.nc")}


def _git(repo: Path, *args: str) -> str:
    """Run git in *repo* and return its output."""
    proc = subprocess.run(
        ["git", "-c", "user.name=t", "-c", "user.email=t@example.com", *args],
        cwd=repo,
        capture_output=True,
        text=True,
        check=True,
    )
    return proc.stdout.strip()


@pytest.fixture
def model_repo(tmp_path: Path) -> tuple[Path, str, str]:
    """A local git repository with `src/` and a root file; returns (path, first, tip)."""
    repo = tmp_path / "model-repo"
    (repo / "src").mkdir(parents=True)
    _git(repo, "init", "--quiet")
    (repo / "src" / "model.py").write_text("VALUE = 1\n")
    (repo / "README.txt").write_text("root file\n")
    _git(repo, "add", ".")
    _git(repo, "commit", "--quiet", "-m", "first")
    first = _git(repo, "rev-parse", "HEAD")
    (repo / "src" / "model.py").write_text("VALUE = 2\n")
    _git(repo, "commit", "--quiet", "-am", "second")
    return repo, first, _git(repo, "rev-parse", "HEAD")


def _code(repo: Path, commit: str) -> CodeRepository:
    """A repository reference that skips the remote-URL validator."""
    return CodeRepository.model_construct(location=str(repo), commit=commit)


class TestFetch:
    """Fetching a pinned commit into C-Star's cache."""

    def test_a_commit_is_fetched_once_into_the_cache(
        self, model_repo: tuple[Path, str, str]
    ) -> None:
        """Verify a non-tip commit lands in its cache entry and is not fetched again."""
        repo, first, _tip = model_repo
        calls: list[Path] = []
        real_fetch = fetch._fetch

        def counting(location: str, commit: str, entry: Path) -> None:
            calls.append(entry)
            real_fetch(location, commit, entry)

        with mock.patch.object(fetch, "_fetch", counting):
            src = model_source(_code(repo, first))
            again = model_source(_code(repo, first))

        entry = cache_entry(first)
        assert entry.parent.name == CACHE_DIRNAME
        assert entry.parent.parent == fetch.DirectoryManager.cache_home()
        assert src == again == entry / "src"
        assert (src / "model.py").read_text() == "VALUE = 1\n"
        assert (entry / "README.txt").read_text() == "root file\n"
        assert calls == [entry]

    def test_a_changed_tracked_file_is_refused(
        self, model_repo: tuple[Path, str, str]
    ) -> None:
        """Verify an edited file in the cache entry raises an error naming the entry."""
        repo, _first, tip = model_repo
        src = model_source(_code(repo, tip))
        (src / "model.py").write_text("VALUE = 99\n")

        with pytest.raises(CstarError, match="files were changed") as info:
            model_source(_code(repo, tip))
        assert str(cache_entry(tip)) in str(info.value)

    def test_a_missing_commit_leaves_nothing_in_the_cache(
        self, model_repo: tuple[Path, str, str]
    ) -> None:
        """Verify a commit the repository lacks fails and leaves no entry or staging directory."""
        repo, _first, _tip = model_repo
        missing = "f" * 40

        with pytest.raises(CstarError) as info:
            model_source(_code(repo, missing))

        assert str(info.value).startswith("Unable to fetch")
        assert list(cache_entry(missing).parent.iterdir()) == []

    def test_a_commit_without_src_leaves_no_entry(self, tmp_path: Path) -> None:
        """Verify a commit with no `src` directory fails and leaves no entry."""
        repo = tmp_path / "no-src"
        repo.mkdir()
        _git(repo, "init", "--quiet")
        (repo / "README.txt").write_text("nothing here\n")
        _git(repo, "add", ".")
        _git(repo, "commit", "--quiet", "-m", "only")
        commit = _git(repo, "rev-parse", "HEAD")

        with pytest.raises(CstarError, match="has no `src` directory"):
            model_source(_code(repo, commit))

        assert list(cache_entry(commit).parent.iterdir()) == []

    def test_a_concurrent_fetch_of_the_same_commit_is_not_an_error(
        self, model_repo: tuple[Path, str, str]
    ) -> None:
        """Verify a fetch that loses the race to the rename succeeds and cleans up."""
        repo, first, _tip = model_repo
        entry = cache_entry(first)
        real_git = fetch._git

        def racing(args: list[str], cwd: Path) -> str:
            out = real_git(args, cwd)
            if args == ["rev-parse", "HEAD"]:
                # another process finishes the same fetch first
                (entry / "src").mkdir(parents=True)
                (entry / "src" / "other.py").write_text("")
            return out

        with mock.patch.object(fetch, "_git", racing):
            fetch._fetch(str(repo), first, entry)

        assert sorted(p.name for p in entry.parent.iterdir()) == [first]
        assert (entry / "src" / "other.py").exists()


FAKE_API = "API_VERSION = 1\n"


def _fake_model(tmp_path: Path, blueprint_py: str) -> Path:
    """Write a tiny stand-in `carbonate_process_model` package; return its `src`."""
    src = tmp_path / "fake-src"
    package = src / "carbonate_process_model"
    package.mkdir(parents=True)
    (package / "__init__.py").write_text("")
    (package / "blueprint.py").write_text(textwrap.dedent(blueprint_py))
    return src


def _request(src: Path, runs: list[dict[str, t.Any]] | None = None) -> dict[str, t.Any]:
    """A driver request for the fake model."""
    return {
        "src": str(src),
        "api_version": 1,
        "folder": str(src.parent),
        "blueprint": {"fail": False},
        "runs": runs or [],
    }


class TestDriverProtocol:
    """The child-process protocol, run for real against a fake model."""

    def test_a_model_without_api_version_is_reported(self, tmp_path: Path) -> None:
        """Verify a model with no `API_VERSION` gives `api_version` None and a pin message."""
        src = _fake_model(tmp_path, "X = 1\n")

        result = run_driver(_request(src))

        assert result == {"api_version": None}
        problems = result_problems(result, _code(tmp_path, COMMIT))
        assert len(problems) == 1
        assert "has no API_VERSION" in problems[0]
        assert "API_VERSION = 1" in problems[0]

    def test_a_model_that_fails_to_import_is_reported(self, tmp_path: Path) -> None:
        """Verify an import error comes back in the result and as a "does not import" problem."""
        src = _fake_model(tmp_path, "raise ImportError('no xyz')\n")

        result = run_driver(_request(src))

        assert result == {
            "api_version": None,
            "import_error": "ImportError: no xyz",
        }
        problems = result_problems(result, _code(tmp_path, COMMIT))
        assert len(problems) == 1
        assert "does not import" in problems[0]
        assert "ImportError: no xyz" in problems[0]

    def test_problems_stop_the_runs_and_a_clean_check_writes_them(
        self, tmp_path: Path
    ) -> None:
        """Verify problems write no file, and a clean check writes each run with its attrs."""
        src = _fake_model(
            tmp_path,
            FAKE_API
            + """
import xarray as xr

def check_blueprint(blueprint, folder):
    return ["bad box"] if blueprint["fail"] else []

def simulate(blueprint, folder):
    return xr.Dataset({"v": ("t", [1.0, 2.0])})
""",
        )
        out = tmp_path / "out"
        out.mkdir()
        runs = [
            {
                "blueprint": {},
                "path": str(out / f"{name}.nc"),
                "attrs": {"label": name},
            }
            for name in ("one", "two")
        ]

        failing = {**_request(src, runs), "blueprint": {"fail": True}}
        assert run_driver(failing) == {
            "api_version": 1,
            "problems": ["bad box"],
            "written": [],
        }
        assert list(out.iterdir()) == []

        result = run_driver(_request(src, runs))

        assert result == {
            "api_version": 1,
            "problems": [],
            "written": [str(out / "one.nc"), str(out / "two.nc")],
        }
        assert sorted(p.name for p in out.iterdir()) == ["one.nc", "two.nc"]
        for name in ("one", "two"):
            with xr.open_dataset(out / f"{name}.nc") as ds:
                assert ds.attrs["label"] == name
                assert ds["v"].values.tolist() == [1.0, 2.0]

    def test_a_failing_simulate_raises_with_the_end_of_stderr(
        self, tmp_path: Path
    ) -> None:
        """Verify a model that raises while running fails the call and writes no file,
        not even the results of a run simulated before the one that failed.
        """
        src = _fake_model(
            tmp_path,
            FAKE_API
            + """
import xarray as xr

def check_blueprint(blueprint, folder):
    return []

def simulate(blueprint, folder):
    if blueprint.get("boom"):
        raise RuntimeError("the solver diverged")
    return xr.Dataset({"v": ("t", [1.0])})
""",
        )
        out = tmp_path / "out"
        out.mkdir()
        runs = [
            {"blueprint": {}, "path": str(out / "ok.nc"), "attrs": {}},
            {"blueprint": {"boom": True}, "path": str(out / "bad.nc"), "attrs": {}},
        ]

        with pytest.raises(CstarError, match="the solver diverged") as info:
            run_driver(_request(src, runs))

        assert "exit code 1" in str(info.value)
        assert "RuntimeError" in str(info.value)
        assert list(out.iterdir()) == []

    def test_a_check_covers_its_labeled_checks_before_any_run(
        self, tmp_path: Path
    ) -> None:
        """Verify `checks` are checked once the blueprint passes, their problems carry
        their label, and a refused one stops every run.
        """
        src = _fake_model(
            tmp_path,
            FAKE_API
            + """
import xarray as xr

def check_blueprint(blueprint, folder):
    return [] if blueprint.get("ok", True) else ["refused"]

def simulate(blueprint, folder):
    return xr.Dataset({"v": ("t", [1.0])})
""",
        )
        out = tmp_path / "out"
        out.mkdir()
        runs = [{"blueprint": {}, "path": str(out / "one.nc"), "attrs": {}}]
        refused = {"label": "the twin", "blueprint": {"ok": False}}

        result = run_driver({**_request(src, runs), "checks": [refused]})

        assert result["problems"] == ["the twin: refused"]
        assert result["written"] == []
        assert list(out.iterdir()) == []

        # a refused blueprint is reported once, without its checks' problems
        both = {**_request(src, runs), "blueprint": {"ok": False}, "checks": [refused]}
        assert run_driver(both)["problems"] == ["refused"]

        passing = {"label": "the twin", "blueprint": {"ok": True}}
        new_dir = tmp_path / "new" / "output"
        runs = [{"blueprint": {}, "path": str(new_dir / "one.nc"), "attrs": {}}]
        result = run_driver({**_request(src, runs), "checks": [passing]})
        assert result["written"] == [str(new_dir / "one.nc")]


def _write_nc(path: Path, **attrs: str) -> None:
    """Write a one-variable NetCDF file with *attrs*."""
    xr.Dataset({"v": ("t", [1.0, 2.0])}, attrs=attrs).to_netcdf(path)


class TestApplication:
    """The application's check, with the model's child process mocked."""

    def test_a_fetch_failure_is_one_problem(self, tmp_path: Path) -> None:
        """Verify a fetch error comes back as a single problem and the model is not called."""
        bp = _blueprint(tmp_path)
        with (
            mock.patch(
                f"{MODEL_MODULE}.model_source", side_effect=CstarError("no network")
            ),
            mock.patch(f"{MODEL_MODULE}.run_driver") as run,
        ):
            problems = CarbonateProcessModelApplication().blueprint_problems(bp)

        assert problems == ["no network"]
        run.assert_not_called()

    def test_the_models_problems_come_back_and_the_request_is_a_check(
        self, tmp_path: Path
    ) -> None:
        """Verify the model's problems are returned and the check sends no runs."""
        bp = _blueprint(tmp_path)
        src = tmp_path / "model-src"
        with (
            mock.patch(f"{MODEL_MODULE}.model_source", return_value=src),
            mock.patch(
                f"{MODEL_MODULE}.run_driver",
                return_value={
                    "api_version": 1,
                    "problems": ["box.volume must be positive", "no doses"],
                },
            ) as run,
        ):
            problems = CarbonateProcessModelApplication().blueprint_problems(bp)

        assert problems == ["box.volume must be positive", "no doses"]
        (request,) = run.call_args.args
        assert request["blueprint"] == bp.model_mapping()
        assert request["checks"] == []
        assert request["runs"] == []
        assert request["folder"] == str(model_folder(bp))
        assert request["src"] == str(src)
        assert request["api_version"] == 1

    def test_a_blueprint_with_a_baseline_checks_the_baseline_too(
        self, tmp_path: Path
    ) -> None:
        """Verify `baseline: true` asks the model to check the no-dose blueprint too."""
        bp = _blueprint(tmp_path, baseline=True)
        with (
            mock.patch(f"{MODEL_MODULE}.model_source", return_value=tmp_path),
            mock.patch(
                f"{MODEL_MODULE}.run_driver",
                return_value={"api_version": 1, "problems": []},
            ) as run,
        ):
            CarbonateProcessModelApplication().blueprint_problems(bp)

        (request,) = run.call_args.args
        assert request["checks"] == [
            {
                "label": BASELINE_CHECK_LABEL,
                "blueprint": bp.model_mapping(doses=False),
            }
        ]
        assert "doses" not in request["checks"][0]["blueprint"]

    @pytest.mark.parametrize(
        ("result", "expected"),
        [
            pytest.param({"api_version": None}, "has no API_VERSION", id="none"),
            pytest.param({"api_version": 2}, "has API_VERSION 2", id="two"),
            pytest.param(
                {"api_version": None, "import_error": "ImportError: no xyz"},
                "does not import in this environment: ImportError: no xyz",
                id="import-error",
            ),
        ],
    )
    def test_an_unusable_model_is_one_problem(
        self, tmp_path: Path, result: Mapping[str, t.Any], expected: str
    ) -> None:
        """Verify a model with no, another, or an unimportable interface is one problem."""
        bp = _blueprint(tmp_path)
        with (
            mock.patch(f"{MODEL_MODULE}.model_source", return_value=tmp_path),
            mock.patch(f"{MODEL_MODULE}.run_driver", return_value=result),
        ):
            problems = CarbonateProcessModelApplication().blueprint_problems(bp)

        assert len(problems) == 1
        assert expected in problems[0]
        assert COMMIT in problems[0]


@pytest.fixture
def forcing(tmp_path: Path) -> Path:
    """The forcing file the test blueprint names."""
    path = tmp_path / "forcing.nc"
    _write_nc(path)
    return path


def _fake_driver(
    calls: list[Mapping[str, t.Any]],
) -> Callable[[Mapping[str, t.Any]], dict[str, t.Any]]:
    """A `run_driver` that records its request and writes each run's file."""

    def fake(request: Mapping[str, t.Any], *, level: int = 0) -> dict[str, t.Any]:
        calls.append(request)
        if not request["runs"]:
            return {"api_version": 1, "problems": []}
        written = []
        for run in request["runs"]:
            # the real driver creates the results file's directory
            Path(run["path"]).parent.mkdir(parents=True, exist_ok=True)
            _write_nc(Path(run["path"]), **run["attrs"])
            written.append(run["path"])
        return {"api_version": 1, "problems": [], "written": written}

    return fake


class TestRunner:
    """The runner, with the model's child process and fetch mocked."""

    async def test_a_run_with_a_baseline_writes_both_results(
        self, tmp_path: Path, forcing: Path
    ) -> None:
        """Verify the full run and its no-dose twin are sent, written and recorded."""
        bp = _blueprint(tmp_path, baseline=True)
        runner = _make_runner(bp)
        calls: list[Mapping[str, t.Any]] = []
        src = tmp_path / "model-src"
        root = bp.effective_working_dir.resolve()

        with (
            mock.patch(f"{APP_MODULE}.model_source", return_value=src),
            mock.patch(f"{APP_MODULE}.run_driver", _fake_driver(calls)),
        ):
            await runner.run()

        assert runner.state.status == ExecutionStatus.COMPLETED
        # not clobbering, so the run's own check is the only one
        (request,) = calls
        assert request["src"] == str(src)
        assert request["checks"] == [
            {"label": BASELINE_CHECK_LABEL, "blueprint": bp.model_mapping(doses=False)}
        ]
        assert request["folder"] == str(model_folder(bp))
        full, twin = request["runs"]
        mapping = bp.model_mapping()
        assert full["blueprint"] == mapping
        assert full["path"] == str(root / "output" / "carb-run.nc")
        assert twin["blueprint"] == bp.model_mapping(doses=False)
        assert "doses" not in twin["blueprint"]
        assert twin["path"] == str(root / "output" / "carb-run.baseline.nc")
        assert "baseline" not in full["attrs"]
        assert twin["attrs"]["baseline"]
        for run in (full, twin):
            assert run["attrs"]["model_commit"] == COMMIT
            assert run["attrs"]["model_repository"] == CODE["location"]
            assert yaml.safe_load(run["attrs"]["blueprint"]) == run["blueprint"]

        written = root / "work" / "model_blueprint.yaml"
        assert yaml.safe_load(written.read_text()) == mapping

        digest = f"{product_digest(forcing)}  {forcing}"
        assert digest.startswith("nc-sample-v2:")
        by_path = {p.path: p for p in runner.products}
        assert set(by_path) == {"output/carb-run.nc", "output/carb-run.baseline.nc"}
        for path, role in (
            ("output/carb-run.nc", "results"),
            ("output/carb-run.baseline.nc", "baseline"),
        ):
            product = by_path[path]
            assert product.kind == ArtifactKind.output.value
            assert product.metadata == {
                "role": role,
                "model_repository": CODE["location"],
                "model_commit": COMMIT,
                "inputs": [digest],
            }
            assert product.size_bytes == (root / path).stat().st_size

    async def test_without_baseline_one_run_is_sent(
        self, tmp_path: Path, forcing: Path
    ) -> None:
        """Verify `baseline: false` sends the one run, with its doses."""
        bp = _blueprint(tmp_path, baseline=False)
        runner = _make_runner(bp)
        calls: list[Mapping[str, t.Any]] = []

        with (
            mock.patch(f"{APP_MODULE}.model_source", return_value=tmp_path),
            mock.patch(f"{APP_MODULE}.run_driver", _fake_driver(calls)),
        ):
            await runner.run()

        (call,) = calls
        assert call["checks"] == []
        request = call["runs"]
        assert [r["path"] for r in request] == [
            str(bp.effective_working_dir.resolve() / "output" / "carb-run.nc")
        ]
        assert request[0]["blueprint"] == bp.model_mapping()
        assert [p.metadata["role"] for p in runner.products] == ["results"]

    async def test_model_problems_fail_the_run_with_no_products(
        self, tmp_path: Path, forcing: Path
    ) -> None:
        """Verify a result with problems ends FAILED, carries them, and records no products."""
        bp = _blueprint(tmp_path)
        runner = _make_runner(bp)
        result = {"api_version": 1, "problems": ["bad box", "bad dose"], "written": []}

        with (
            mock.patch(f"{APP_MODULE}.model_source", return_value=tmp_path),
            mock.patch(f"{APP_MODULE}.run_driver", return_value=result),
        ):
            await runner.run()

        assert runner.state.status == ExecutionStatus.FAILED
        assert runner.state.errors == ["bad box", "bad dose"]
        assert runner.products == []

    async def test_clobber_empties_output_and_the_model_blueprint_only(
        self, tmp_path: Path, forcing: Path
    ) -> None:
        """Verify a clobbered run removes old results but keeps the step's own work files."""
        bp = _blueprint(tmp_path)
        root = bp.effective_working_dir.resolve()
        (root / "output").mkdir()
        (root / "work").mkdir()
        (root / "output" / "old.nc").write_text("old")
        (root / "work" / "model_blueprint.yaml").write_text("stale: true\n")
        for kept in ("blueprint.yaml", "x.ovrd.yaml", "directives.yaml"):
            (root / "work" / kept).write_text("keep\n")
        seen: list[tuple[int, list[str], Any]] = []

        def fake(request: Mapping[str, t.Any], *, level: int = 0) -> dict[str, t.Any]:
            seen.append(
                (
                    len(request["runs"]),
                    sorted(p.name for p in (root / "output").iterdir()),
                    yaml.safe_load(
                        (root / "work" / "model_blueprint.yaml").read_text()
                    ),
                )
            )
            return {"api_version": 1, "problems": [], "written": []}

        with (
            mock.patch(f"{APP_MODULE}.model_source", return_value=tmp_path),
            mock.patch(f"{APP_MODULE}.run_driver", fake),
        ):
            await _make_runner(bp, clobber=True).run()

        # the check sees the old results; the clobber comes before the run
        assert seen == [
            (0, ["old.nc"], bp.model_mapping()),
            (1, [], bp.model_mapping()),
        ]
        assert sorted(p.name for p in (root / "work").iterdir()) == [
            "blueprint.yaml",
            "directives.yaml",
            "model_blueprint.yaml",
            "x.ovrd.yaml",
        ]
        assert (root / "work" / "x.ovrd.yaml").read_text() == "keep\n"

    async def test_a_refused_check_deletes_nothing_and_sends_no_run(
        self, tmp_path: Path, forcing: Path
    ) -> None:
        """Verify problems in the check end the step FAILED before a clobber or a run."""
        bp = _blueprint(tmp_path)
        root = bp.effective_working_dir.resolve()
        (root / "output").mkdir()
        (root / "output" / "old.nc").write_text("old")
        runner = _make_runner(bp, clobber=True)
        result = {"api_version": 1, "problems": ["bad box"]}

        with (
            mock.patch(f"{APP_MODULE}.model_source", return_value=tmp_path),
            mock.patch(f"{APP_MODULE}.run_driver", return_value=result) as run,
        ):
            await runner.run()

        run.assert_called_once()
        assert run.call_args.args[0]["runs"] == []
        assert (root / "output" / "old.nc").read_text() == "old"
        assert runner.state.status == ExecutionStatus.FAILED
        assert runner.state.errors == ["bad box"]

    async def test_without_clobber_old_results_stay(
        self, tmp_path: Path, forcing: Path
    ) -> None:
        """Verify a run that is not clobbered leaves existing output files alone."""
        bp = _blueprint(tmp_path)
        root = bp.effective_working_dir.resolve()
        (root / "output").mkdir()
        (root / "output" / "old.nc").write_text("old")
        result = {"api_version": 1, "problems": ["stop here"], "written": []}

        with (
            mock.patch(f"{APP_MODULE}.model_source", return_value=tmp_path),
            mock.patch(f"{APP_MODULE}.run_driver", return_value=result),
        ):
            await _make_runner(bp).run()

        assert (root / "output" / "old.nc").read_text() == "old"

    async def test_a_clobbered_run_with_a_baseline_checks_it_before_clearing(
        self, tmp_path: Path, forcing: Path
    ) -> None:
        """Verify the check before a clobber covers the baseline and names the same
        folder as the run.
        """
        bp = _blueprint(tmp_path, baseline=True)
        calls: list[Mapping[str, t.Any]] = []

        with (
            mock.patch(f"{APP_MODULE}.model_source", return_value=tmp_path),
            mock.patch(f"{APP_MODULE}.run_driver", _fake_driver(calls)),
        ):
            await _make_runner(bp, clobber=True).run()

        check, run = calls
        assert check["runs"] == []
        baseline = [
            {"label": BASELINE_CHECK_LABEL, "blueprint": bp.model_mapping(doses=False)}
        ]
        assert check["checks"] == run["checks"] == baseline
        assert check["folder"] == run["folder"] == str(model_folder(bp))

    async def test_a_refused_run_without_clobber_creates_no_output_dir(
        self, tmp_path: Path, forcing: Path
    ) -> None:
        """Verify a run the model refuses leaves the step without an `output` directory."""
        bp = _blueprint(tmp_path)
        result = {"api_version": 1, "problems": ["bad box"], "written": []}

        with (
            mock.patch(f"{APP_MODULE}.model_source", return_value=tmp_path),
            mock.patch(f"{APP_MODULE}.run_driver", return_value=result),
        ):
            await _make_runner(bp).run()

        assert not (bp.effective_working_dir / "output").exists()

    async def test_without_clobber_the_model_is_called_once(
        self, tmp_path: Path, forcing: Path
    ) -> None:
        """Verify a run that is not clobbered skips the separate check: the run's own
        check comes before anything is written, so the inputs are checked once.
        """
        bp = _blueprint(tmp_path)
        calls: list[Mapping[str, t.Any]] = []
        runner = _make_runner(bp)

        with (
            mock.patch(f"{APP_MODULE}.model_source", return_value=tmp_path),
            mock.patch(f"{APP_MODULE}.run_driver", _fake_driver(calls)),
        ):
            await runner.run()

        assert runner.state.status == ExecutionStatus.COMPLETED
        assert [len(c["runs"]) for c in calls] == [1]


class TestFileSystem:
    """The step's files and what the application declares of them."""

    def test_clobbered_dirs_is_the_output_dir(self, tmp_path: Path) -> None:
        """Verify a clobbered step empties `output` and nothing else."""
        dirs = CarbonateProcessModelApplication().clobbered_dirs(tmp_path)
        assert list(dirs) == [tmp_path.resolve() / "output"]

    def test_clear_refuses_a_linked_output_dir(self, tmp_path: Path) -> None:
        """Verify `clear` raises and deletes nothing when `output` is a symlink."""
        target = tmp_path / "elsewhere"
        target.mkdir()
        (target / "precious.nc").write_text("data")
        root = tmp_path / "step"
        (root / "work").mkdir(parents=True)
        (root / "work" / "model_blueprint.yaml").write_text("x: 1\n")
        (root / "output").symlink_to(target)

        with pytest.raises(CstarExpectationFailed, match="link"):
            CarbonateFileSystemManager(root).clear()

        assert (target / "precious.nc").read_text() == "data"
        assert (root / "output").is_symlink()
        assert (root / "work" / "model_blueprint.yaml").exists()

    def test_input_digests(self, tmp_path: Path) -> None:
        """Verify digests are per file type, skip missing files and list a file once."""
        nc = tmp_path / "forcing.nc"
        _write_nc(nc)
        csv = tmp_path / "doses.csv"
        csv.write_text("a,b\n1,2\n")
        missing = tmp_path / "missing.nc"
        mapping = {
            "forcing": {"location": str(nc)},
            "doses": {"a": {"location": str(csv)}, "b": [{"location": str(nc)}]},
            "water_column": {"location": str(missing)},
        }

        digests = input_digests(mapping, tmp_path / "elsewhere")

        assert digests == [
            f"{product_digest(nc)}  {nc}",
            f"{product_digest(csv)}  {csv}",
        ]
        assert digests[0].startswith("nc-sample-v2:")
        assert digests[1].startswith("sha256:")

    def test_input_digests_resolve_relative_locations_from_the_model_folder(
        self, tmp_path: Path, monkeypatch: pytest.MonkeyPatch
    ) -> None:
        """Verify a relative location is digested where the model reads it, the
        folder, not the working directory, and is recorded as an absolute path.
        """
        folder = tmp_path / "work"
        folder.mkdir()
        _write_nc(folder / "forcing.nc")
        elsewhere = tmp_path / "elsewhere"
        elsewhere.mkdir()
        (elsewhere / "forcing.nc").write_text("not the model's file")
        monkeypatch.chdir(elsewhere)

        digests = input_digests({"forcing": {"location": "forcing.nc"}}, folder)

        nc = folder.resolve() / "forcing.nc"
        assert digests == [f"{product_digest(nc)}  {nc.as_posix()}"]

    def test_artifacts_declare_results_and_the_model_blueprint(
        self, tmp_path: Path
    ) -> None:
        """Verify only the model blueprint is declared; the runner records the results."""
        specs = CarbonateProcessModelApplication().artifacts(_blueprint(tmp_path))

        assert [(s.kind, s.pattern, s.metadata) for s in specs] == [
            (
                ArtifactKind.config,
                "work/model_blueprint.yaml",
                {"role": "model_blueprint"},
            ),
        ]

    def test_warnings_say_experimental_and_that_output_is_ignored(
        self, tmp_path: Path
    ) -> None:
        """Verify the experimental warning always shows, and the `output` one only with `output`."""
        app = CarbonateProcessModelApplication()
        assert app.blueprint_warnings(_blueprint(tmp_path)) == [EXPERIMENTAL_MESSAGE]
        with_output = _blueprint(tmp_path, output={"path": "x"})
        assert app.blueprint_warnings(with_output) == [
            EXPERIMENTAL_MESSAGE,
            OUTPUT_IGNORED_MESSAGE,
        ]


def _stale_step(bp: CarbonateProcessModelBlueprint) -> Path:
    """Leave an earlier attempt's baseline in the step's `output`; return the step root."""
    root = bp.effective_working_dir.resolve()
    (root / "output").mkdir()
    _write_nc(root / "output" / "carb-run.baseline.nc")
    return root


class TestFollowUps:
    """Behavior added after review."""

    def test_the_model_folder_is_the_steps_work_directory(self, tmp_path: Path) -> None:
        """Verify the folder the model resolves paths from is `<step>/work`."""
        bp = _blueprint(tmp_path)
        expected = bp.effective_working_dir.resolve() / "work"
        assert model_folder(bp) == expected
        with (
            mock.patch(f"{MODEL_MODULE}.model_source", return_value=tmp_path),
            mock.patch(
                f"{MODEL_MODULE}.run_driver", return_value={"api_version": 1}
            ) as run,
        ):
            CarbonateProcessModelApplication().blueprint_problems(bp)
        assert run.call_args.args[0]["folder"] == str(expected)

    async def test_the_run_sends_the_work_directory_as_folder(
        self, tmp_path: Path, forcing: Path
    ) -> None:
        """Verify the run's request names the step's literal `work` folder, as the
        check does.
        """
        bp = _blueprint(tmp_path)
        calls: list[Mapping[str, t.Any]] = []
        with (
            mock.patch(f"{APP_MODULE}.model_source", return_value=tmp_path),
            mock.patch(f"{APP_MODULE}.run_driver", _fake_driver(calls)),
        ):
            await _make_runner(bp).run()
        assert [c["folder"] for c in calls] == [
            str(bp.effective_working_dir.resolve() / "work")
        ]

    async def test_a_stale_baseline_is_not_recorded(
        self, tmp_path: Path, forcing: Path
    ) -> None:
        """Verify a baseline file from an earlier attempt is not a product of a run without one."""
        bp = _blueprint(tmp_path, baseline=False)
        _stale_step(bp)
        calls: list[Mapping[str, t.Any]] = []
        runner = _make_runner(bp)
        with (
            mock.patch(f"{APP_MODULE}.model_source", return_value=tmp_path),
            mock.patch(f"{APP_MODULE}.run_driver", _fake_driver(calls)),
        ):
            await runner.run()
        assert [p.path for p in runner.products] == ["output/carb-run.nc"]

    def test_declared_artifacts_ignore_stale_output(self, tmp_path: Path) -> None:
        """Verify expanding the declared artifacts lists no `output/*.nc` file."""
        bp = _blueprint(tmp_path)
        root = _stale_step(bp)
        _write_nc(root / "output" / "other.nc")
        assert (
            expand_artifacts(root, CarbonateProcessModelApplication().artifacts(bp))
            == []
        )
        (root / "work").mkdir()
        (root / "work" / "model_blueprint.yaml").write_text("x: 1\n")
        found = expand_artifacts(root, CarbonateProcessModelApplication().artifacts(bp))
        assert [p.path for p in found] == ["work/model_blueprint.yaml"]

    async def test_a_run_logs_the_output_ignored_warning(
        self, tmp_path: Path, forcing: Path, caplog: pytest.LogCaptureFixture
    ) -> None:
        """Verify a blueprint with `output` makes the run log both warnings."""
        bp = _blueprint(tmp_path, output={"path": "x"})
        result = {"api_version": 1, "problems": ["stop"], "written": []}
        with (
            mock.patch(f"{APP_MODULE}.model_source", return_value=tmp_path),
            mock.patch(f"{APP_MODULE}.run_driver", return_value=result),
            caplog.at_level(logging.WARNING),
        ):
            await _make_runner(bp).run()
        assert OUTPUT_IGNORED_MESSAGE in caplog.text
        assert EXPERIMENTAL_MESSAGE in caplog.text

    async def test_a_fetch_failure_deletes_nothing_on_clobber(
        self, tmp_path: Path, forcing: Path
    ) -> None:
        """Verify a failed fetch keeps `output` and leaves this run's model blueprint."""
        bp = _blueprint(tmp_path)
        root = bp.effective_working_dir.resolve()
        (root / "output").mkdir()
        (root / "output" / "old.nc").write_text("old")
        with (
            mock.patch(f"{APP_MODULE}.model_source", side_effect=CstarError("offline")),
            mock.patch(f"{APP_MODULE}.run_driver") as run,
            pytest.raises(CstarError, match="offline"),
        ):
            await _make_runner(bp, clobber=True).run()
        run.assert_not_called()
        assert (root / "output" / "old.nc").read_text() == "old"
        written = yaml.safe_load((root / "work" / "model_blueprint.yaml").read_text())
        assert written == bp.model_mapping()

    def test_clear_empties_output_and_keeps_the_rest(
        self, tmp_path: Path, caplog: pytest.LogCaptureFixture
    ) -> None:
        """Verify `clear` empties `output`, keeps it and the model blueprint, and logs the count."""
        root = tmp_path / "step"
        (root / "output").mkdir(parents=True)
        (root / "work").mkdir()
        (root / "output" / "a.nc").write_text("a")
        (root / "output" / "b.nc").write_text("b")
        (root / "work" / "model_blueprint.yaml").write_text("x: 1\n")
        with caplog.at_level(logging.INFO):
            CarbonateFileSystemManager(root).clear()
        assert (root / "output").is_dir()
        assert list((root / "output").iterdir()) == []
        assert (root / "work" / "model_blueprint.yaml").read_text() == "x: 1\n"
        assert "Deleting 2 files" in caplog.text

    def test_an_entry_without_git_cannot_be_read(
        self, model_repo: tuple[Path, str, str]
    ) -> None:
        """Verify a cache entry that is not a git checkout is refused with the remedy."""
        repo, first, _tip = model_repo
        cache_entry(first).mkdir(parents=True)
        with pytest.raises(CstarError) as info:
            model_source(_code(repo, first))
        assert "cannot be read" in str(info.value)
        assert "Remove that directory" in str(info.value)


class TestDriverFollowUps:
    """More of the child-process protocol, run for real."""

    def test_a_failed_write_leaves_no_file(self, tmp_path: Path) -> None:
        """Verify a write that fails part way fails the call and leaves no file,
        neither the results file nor its partial copy.
        """
        src = _fake_model(
            tmp_path,
            FAKE_API
            + """
from pathlib import Path

class HalfWritten:
    attrs = {}

    def to_netcdf(self, path):
        Path(path).write_text("half")
        raise OSError("disk full")

def check_blueprint(blueprint, folder):
    return []

def simulate(blueprint, folder):
    return HalfWritten()
""",
        )
        out = tmp_path / "out"
        out.mkdir()
        runs = [{"blueprint": {}, "path": str(out / "r.nc"), "attrs": {}}]
        with pytest.raises(CstarError, match="exit code 1"):
            run_driver(_request(src, runs))
        assert list(out.iterdir()) == []

    def test_a_model_from_another_directory_is_refused(
        self, tmp_path: Path, monkeypatch: pytest.MonkeyPatch
    ) -> None:
        """Verify a model imported from outside `src` is reported as an import error."""
        other = _fake_model(tmp_path, FAKE_API)
        empty = tmp_path / "empty-src"
        empty.mkdir()
        monkeypatch.setenv("PYTHONPATH", str(other))

        result = run_driver(_request(empty))

        assert result["api_version"] is None
        assert "was imported from" in result["import_error"]
        assert str(other) in result["import_error"]
        assert str(empty) in result["import_error"]

    def test_child_output_reaches_the_log_at_the_given_level(
        self, tmp_path: Path, caplog: pytest.LogCaptureFixture
    ) -> None:
        """Verify what the model prints is logged at `level`, and a failure carries it."""
        src = _fake_model(
            tmp_path,
            FAKE_API
            + """
print("printed at import")

def check_blueprint(blueprint, folder):
    return []

def simulate(blueprint, folder):
    print("printed in simulate")
    raise RuntimeError("stop")
""",
        )
        runs = [{"blueprint": {}, "path": str(tmp_path / "r.nc"), "attrs": {}}]
        with (
            caplog.at_level(logging.INFO),
            pytest.raises(CstarError) as info,
        ):
            run_driver(_request(src, runs), level=logging.INFO)

        records = [r for r in caplog.records if "printed" in r.getMessage()]
        assert [r.getMessage() for r in records] == [
            "carbonate-process-model: printed at import",
            "carbonate-process-model: printed in simulate",
        ]
        assert {r.levelno for r in records} == {logging.INFO}
        assert "printed in simulate" in str(info.value)
        assert "RuntimeError: stop" in str(info.value)


SLOW_MODEL = (
    FAKE_API
    + """
import time
from pathlib import Path

import xarray as xr

def check_blueprint(blueprint, folder):
    return []

def simulate(blueprint, folder):
    print("first line", flush=False)
    time.sleep(SLEEP)
    Path(MARKER).write_text("done")
    return xr.Dataset({"v": ("t", [1.0])})
"""
)
"""A fake model that prints, sleeps, then writes a marker file."""


class TestDriverStreaming:
    """The child's output is live, and an interrupt stops the child."""

    def test_output_is_logged_while_the_model_runs(self, tmp_path: Path) -> None:
        """Verify a printed line is logged well before the run returns (unbuffered child)."""
        marker = tmp_path / "marker"
        src = _fake_model(
            tmp_path,
            f"SLEEP = 2\nMARKER = {str(marker)!r}\n" + SLOW_MODEL,
        )
        runs = [{"blueprint": {}, "path": str(tmp_path / "r.nc"), "attrs": {}}]
        stamps: list[tuple[float, str]] = []

        def record(level: int, msg: str, *args: t.Any, **kwargs: t.Any) -> None:
            stamps.append((time.monotonic(), msg))

        with mock.patch.object(model_module.log, "log", record):
            run_driver(_request(src, runs), level=logging.INFO)
        returned = time.monotonic()

        (logged,) = [at for at, msg in stamps if "first line" in msg]
        assert returned - logged >= 1.5

    def test_an_interrupt_kills_the_child(self, tmp_path: Path) -> None:
        """Verify a KeyboardInterrupt while reading output stops the model mid-run."""
        marker = tmp_path / "marker"
        src = _fake_model(
            tmp_path,
            f"SLEEP = 30\nMARKER = {str(marker)!r}\n"
            + SLOW_MODEL.replace("flush=False", "flush=True"),
        )
        runs = [{"blueprint": {}, "path": str(tmp_path / "r.nc"), "attrs": {}}]

        def interrupt(level: int, msg: str, *args: t.Any, **kwargs: t.Any) -> None:
            raise KeyboardInterrupt

        started: list[subprocess.Popen[str]] = []
        real_popen = subprocess.Popen

        def recording_popen(*args: t.Any, **kwargs: t.Any) -> subprocess.Popen[str]:
            proc = real_popen(*args, **kwargs)
            started.append(proc)
            return proc

        start = time.monotonic()
        with (
            mock.patch.object(model_module.log, "log", interrupt),
            mock.patch.object(model_module.subprocess, "Popen", recording_popen),
            pytest.raises(KeyboardInterrupt),
        ):
            run_driver(_request(src, runs), level=logging.INFO)
        assert time.monotonic() - start < 10
        (proc,) = started
        try:
            # the child has already exited: it was killed, not left sleeping
            assert proc.poll() is not None
        finally:
            proc.kill()
            proc.wait()
        assert not marker.exists()
