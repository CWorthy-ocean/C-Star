"""Run carbonate-process-model's box through the C-Star CLI against the real model.

The model is fetched from GitHub at `MODEL_COMMIT`, so these tests need the network,
and they skip while the repository cannot be reached (it is private until it is
made public). They run in about half a minute.
"""

import os
import subprocess
from pathlib import Path

import pytest
import xarray as xr
import yaml

from cstar.tests.integration_tests.cli_harness import make_cli_env, run_cstar

MODEL_REPOSITORY = "https://github.com/CWorthy-ocean/carbonate-process-model.git"
"""Where the model is fetched from."""
PLACEHOLDER_COMMIT = "0" * 40
"""Stands in for `MODEL_COMMIT` until the model's C-Star interface is on GitHub."""
MODEL_COMMIT = PLACEHOLDER_COMMIT
"""The model commit the box blueprint pins: the first with the C-Star interface."""
COMMIT_BEFORE_INTERFACE = "e1472138b35b49d640b7a3773560037ca8506dfa"
"""A model commit from before `API_VERSION`, which C-Star refuses."""

BOX_BLUEPRINT = {
    "application": "carbonate_process_model",
    "name": "brucite-slurry-box",
    "description": "One brucite slurry dose in a 10 m well-mixed box.",
    "code": {"location": MODEL_REPOSITORY, "commit": MODEL_COMMIT},
    "engine": {"name": "kei_co2_python"},
    "box": {"cell_depth": 10.0, "dt": 900.0, "dilution": 0.0},
    "run": {
        "days": 5,
        "dic0": 2100.0,
        "alk": 2400.0,
        "temp": 15.0,
        "sal": 35.0,
        "wind": 7.0,
        "atm_co2": 420.0,
        "piston_model": "wanninkhof2014",
    },
    "doses": {
        "slurry": {
            "start_hour": 0,
            "reagent": "Mg(OH)2",
            "moles_per_kg": 0.0002,
            "particles": {"median_radius": 3.0, "gsd": 1.6},
        }
    },
    "particles": {
        "r_min": 0.5,
        "r_max": 100.0,
        "n_bins": 12,
        "populations": {
            "brucite": {
                "mineral": "Brucite",
                "allow_growth": False,
                "overrides": {"roughness": 1000.0},
            }
        },
    },
    "baseline": True,
}
"""The model's examples/blueprint/brucite_slurry_box.yaml, pinned to `MODEL_COMMIT`."""


def _reachable() -> bool:
    """Whether git can reach the model repository without credentials."""
    try:
        proc = subprocess.run(
            ["git", "ls-remote", "--heads", MODEL_REPOSITORY],
            env={**os.environ, "GIT_TERMINAL_PROMPT": "0"},
            capture_output=True,
            timeout=30,
            check=False,
        )
    except (OSError, subprocess.TimeoutExpired):
        return False
    return proc.returncode == 0


pytestmark = pytest.mark.skipif(
    not _reachable(),
    reason=f"{MODEL_REPOSITORY} cannot be reached (it is private until made public)",
)

needs_interface = pytest.mark.skipif(
    MODEL_COMMIT == PLACEHOLDER_COMMIT,
    reason="no pushed model commit has the C-Star interface yet",
)


@pytest.fixture
def cli_env(tmp_path: Path, cstar_shim: Path) -> dict[str, str]:
    """An environment for `cstar` with C-Star's homes under `tmp_path`."""
    return make_cli_env(tmp_path, cstar_shim)


def _write(path: Path, blueprint: dict[str, object]) -> Path:
    path.write_text(yaml.safe_dump(blueprint, sort_keys=False))
    return path


@needs_interface
def test_box_checks_and_runs_with_its_baseline(
    tmp_path: Path, cli_env: dict[str, str]
) -> None:
    """Verify that the box blueprint passes the model's check, runs, and writes its
    results and its no-dose baseline, recorded with the model commit.
    """
    step = tmp_path / "step"
    path = _write(tmp_path / "box.yaml", {**BOX_BLUEPRINT, "working_dir": str(step)})

    checked = run_cstar(cli_env, "blueprint", "check", str(path))
    assert checked.returncode == 0, checked.stderr
    assert "is valid" in checked.stdout
    assert "experimental" in checked.stderr

    ran = run_cstar(cli_env, "blueprint", "run", str(path))
    assert ran.returncode == 0, ran.stdout + ran.stderr

    results = step / "output" / "brucite-slurry-box.nc"
    baseline = step / "output" / "brucite-slurry-box.baseline.nc"
    with xr.open_dataset(results) as dosed, xr.open_dataset(baseline) as twin:
        assert dosed.attrs["model_commit"] == MODEL_COMMIT
        assert "baseline" not in dosed.attrs
        assert "baseline" in twin.attrs
        assert dosed["time"].size == twin["time"].size > 1
        assert dosed["alk"].attrs["units"]
        # the dose raises alkalinity above the run without it
        assert float(dosed["alk"][-1]) > float(twin["alk"][-1])

    record = yaml.safe_load((step / "cstar-step.yaml").read_text())
    by_path = {product["path"]: product for product in record["products"]}
    assert by_path["output/brucite-slurry-box.nc"]["metadata"]["role"] == "results"
    assert by_path["output/brucite-slurry-box.baseline.nc"]["metadata"]["role"] == (
        "baseline"
    )
    assert (
        by_path["output/brucite-slurry-box.nc"]["metadata"]["model_commit"]
        == MODEL_COMMIT
    )
    assert "work/model_blueprint.yaml" in by_path


def test_a_commit_before_the_interface_is_refused(
    tmp_path: Path, cli_env: dict[str, str]
) -> None:
    """Verify that a model commit without `API_VERSION` is refused at check, naming
    the version C-Star calls.
    """
    code = {"location": MODEL_REPOSITORY, "commit": COMMIT_BEFORE_INTERFACE}
    path = _write(tmp_path / "old.yaml", {**BOX_BLUEPRINT, "code": code})

    checked = run_cstar(cli_env, "blueprint", "check", str(path))
    assert checked.returncode == 1
    assert "has no API_VERSION" in checked.stderr
    assert "API_VERSION = 1" in checked.stderr
