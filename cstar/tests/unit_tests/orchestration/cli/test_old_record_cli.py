"""Tests of the per-run commands on a record written by an older release.

Such a record names the output root its runs shared as the run's directory. No
command may read, copy, move or write the root as if it were the run's own.
"""

import os
import typing as t
from pathlib import Path

import pytest
from click.testing import Result
from typer.testing import CliRunner

from cstar.cli.cli import app
from cstar.orchestration.tracking import TrackingRepository, WorkplanRun
from cstar.tests.unit_tests.orchestration.cli.conftest import OldRun
from cstar.tests.unit_tests.orchestration.manifest_runs import BuiltRun

Snapshot = list[tuple[str, str | None, bytes | None]]


def invoke(*args: str) -> Result:
    """Run a `cstar` command against the tracking of the test's data home."""
    return CliRunner().invoke(app, list(args), color=False)


def snapshot(root: Path) -> Snapshot:
    """List everything under `root`: path, link target, and the bytes of a file."""
    entries: Snapshot = []
    for here, dirs, files in os.walk(root, followlinks=False):
        for name in sorted(dirs + files):
            path = Path(here) / name
            relative = path.relative_to(root).as_posix()
            if path.is_symlink():
                entries.append((relative, os.readlink(path), None))
            elif path.is_dir():
                entries.append((relative, "dir", None))
            else:
                entries.append((relative, None, path.read_bytes()))
    return sorted(entries)


def assert_refused(
    result: Result,
    old: OldRun,
    squash_cli_output: t.Callable[[str], str],
    flatten_cli_output: t.Callable[[str], str],
    *,
    exit_code: int = 2,
) -> None:
    """Assert the guard's own refusal, which names the run's folder in the root."""
    assert result.exit_code == exit_code
    output = result.output
    assert squash_cli_output(
        f"Run 'old' records {old.root} as its directory, which "
    ) in squash_cli_output(output)
    assert "so C-Star does not take it as the run's" in flatten_cli_output(output)
    assert squash_cli_output(str(old.root / "old")) in squash_cli_output(output)


@pytest.mark.parametrize(
    "args",
    [
        ["show", "old"],
        ["check", "old"],
        ["check", "old", "--repair"],
        ["promote", "old"],
        ["promote", "old", "--mode", "copy"],
        ["promote", "old", "--mode", "link"],
        ["promote", "old", "--mode", "move"],
        ["compress", "old"],
        ["compress", "old", "--dry-run"],
        ["gather", "old"],
    ],
    ids=lambda args: " ".join(args),
)
def test_old_record_is_refused_and_nothing_changes(
    old_run: OldRun,
    project_runs: Path,
    args: list[str],
    squash_cli_output: t.Callable[[str], str],
    flatten_cli_output: t.Callable[[str], str],
) -> None:
    """Verify each per-run command refuses an output root and leaves it as it was."""
    before = snapshot(old_run.root)

    result = invoke("run", *args)

    assert_refused(result, old_run, squash_cli_output, flatten_cli_output)
    assert snapshot(old_run.root) == before
    assert not project_runs.exists() or not any(project_runs.iterdir())
    earlier = old_run.root / "gathered_output" / "earlier.nc"
    assert Path(os.readlink(earlier)).is_absolute()


def test_run_path_refuses_an_output_root(
    old_run: OldRun,
    squash_cli_output: t.Callable[[str], str],
    flatten_cli_output: t.Callable[[str], str],
) -> None:
    """Verify `run path` prints nothing to stdout and the refusal to stderr."""
    result = CliRunner().invoke(app, ["run", "path", "old"], color=False)

    assert_refused(result, old_run, squash_cli_output, flatten_cli_output, exit_code=1)
    assert result.stdout == ""
    assert "so C-Star does not take it as the run's" in flatten_cli_output(
        result.stderr
    )


def test_run_path_of_a_step_still_works(old_run: OldRun) -> None:
    """Verify the step-level `run path` still prints the step's directory."""
    result = invoke("run", "path", "old", "s-00")

    assert result.exit_code == 0, result.output
    assert result.stdout == f"{old_run.root / 'tasks' / 's-00'}\n"


@pytest.fixture
def shared_directory(
    local_run: t.Callable[..., BuiltRun],
) -> BuiltRun:
    """A tracked run `a`, and a record `b` that names a's directory as its own."""
    built = local_run("a")
    repo = TrackingRepository()
    repo.put_workplan_run_sync(WorkplanRun(output_path=built.root, run_id="a"))
    repo.put_workplan_run_sync(WorkplanRun(output_path=built.root, run_id="b"))
    return built


@pytest.mark.parametrize(
    "args",
    [
        ["promote", "b"],
        ["promote", "b", "--mode", "move"],
        ["compress", "b", "--dry-run"],
    ],
    ids=lambda args: " ".join(args),
)
def test_a_directory_recorded_for_another_run_is_refused(
    shared_directory: BuiltRun,
    project_runs: Path,
    args: list[str],
    flatten_cli_output: t.Callable[[str], str],
) -> None:
    """Verify only the guard stops a run whose directory is another run's."""
    before = snapshot(shared_directory.root)

    result = invoke("run", *args)

    assert result.exit_code == 2
    assert "is also recorded for run 'a'" in flatten_cli_output(result.output)
    assert snapshot(shared_directory.root) == before
    assert not project_runs.exists() or not any(project_runs.iterdir())
