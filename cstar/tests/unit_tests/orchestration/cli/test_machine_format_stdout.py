import json
import os
import subprocess
import sys
from pathlib import Path

import pytest

import cstar
from cstar.base.env import ENV_CSTAR_LOG_LEVEL, ENV_CSTAR_STATE_HOME
from cstar.cli.cli import asks_for_machine_format


@pytest.mark.parametrize(
    ("argv", "expected"),
    [
        (["run", "ls", "--format", "json"], True),
        (["run", "ls", "--format=json"], True),
        (["run", "show", "r1", "--format", "YAML"], True),
        (["run", "ls", "--format", "csv"], True),
        (["run", "ls", "--format", "table"], False),
        (["run", "ls"], False),
        (["run", "ls", "--format"], False),
        (["blueprint", "run", "--", "--format", "json"], False),
    ],
)
def test_asks_for_machine_format(argv: list[str], expected: bool) -> None:
    """Verify which command lines ask for output a program reads.

    Parameters
    ----------
    argv : list[str]
        The arguments after the program name.
    expected : bool
        Whether they ask for a machine-readable format.
    """
    assert asks_for_machine_format(argv) is expected


def test_json_format_stdout_is_only_json_at_debug(tmp_path: Path) -> None:
    """Verify `cstar run ls --format json` writes nothing but JSON to stdout with
    logging at DEBUG, even when listing logs a debug traceback.

    Parameters
    ----------
    tmp_path : Path
        Temporary directory for test outputs.
    """
    latest = Path(os.environ[ENV_CSTAR_STATE_HOME]) / "run_tracking" / "latest"
    latest.mkdir(parents=True, exist_ok=True)
    (latest / "unreadable.yaml").write_text("not: [a, record\n")
    (latest / "r1.yaml").write_text(
        f"output_path: {tmp_path / 'r1'}\nrun_id: r1\n", encoding="utf-8"
    )
    env = {**os.environ, ENV_CSTAR_LOG_LEVEL: "DEBUG"}

    result = subprocess.run(
        [sys.executable, "-m", "cstar.cli.cli", "run", "ls", "--format", "json"],
        capture_output=True,
        text=True,
        env=env,
        # import the cstar under test, not another install
        cwd=Path(cstar.__file__).parent.parent,
        check=True,
        timeout=120,
    )

    assert "[DEBUG]" in result.stderr
    listed = json.loads(result.stdout)
    assert [row["run_id"] for row in listed["data"]] == ["r1"]
