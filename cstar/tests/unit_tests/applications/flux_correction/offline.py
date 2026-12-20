"""A small offline run, for the tests of the flux_correction step.

The saved physics, the grid and the river file are the tool tests' synthetic data
(`synthetic`); the namelist comes from a local git repository, so the step stages
it as it stages the namelist of a real run, without the network.
"""

import typing as t
from datetime import datetime
from pathlib import Path

import pytest
import yaml

from cstar.base.additional_code import AdditionalCode
from cstar.tests.unit_tests.applications.flux_correction.tool import synthetic

NAMELIST_TEMPLATE = (
    Path(__file__).parents[2]
    / "roms"
    / "fixtures"
    / "example_namelist_offline_0_18.nml"
)
"""The offline namelist the run reads, before the blueprint's overrides."""

DT = 900
START = datetime(2012, 1, 1)
END = datetime(2012, 1, 1, 3)
"""The run: 12 steps of `DT` from `START`, inside the synthetic physics (3 days from 2012-01-01)."""

OFFLINE_SETTINGS: t.Final[dict[str, t.Any]] = {
    "offline": True,
    "offline_zeta_mode": "carry",
    "offline_bulk_frc": False,
    "offline_ubar_from_u": True,
}
"""The settings of an offline run the correction can be made for."""

DATASET: t.Final[str] = "https://example.com/{name}.nc"


def stage_namelist(monkeypatch: pytest.MonkeyPatch) -> None:
    """Stage the offline namelist from the test fixtures instead of from GitHub.

    The file types of the remote locations the blueprint lists are answered
    from their names, so nothing reaches the network.
    """

    def header(location: str, n_bytes: int) -> bytes:
        return b"&TIME_STEPPING\n" if location.endswith(".nml") else b"CDF\x05\x00\x00"

    monkeypatch.setattr("cstar.io.source_data.get_remote_header", header)

    def get(self: AdditionalCode, local_dir: str | Path) -> None:
        Path(local_dir).mkdir(parents=True, exist_ok=True)
        (Path(local_dir) / "roms.nml").write_text(NAMELIST_TEMPLATE.read_text())
        self.attach(local_dir)

    monkeypatch.setattr(AdditionalCode, "get", get)


def offline_blueprint(
    name: str,
    working_dir: Path,
    *,
    overrides: dict[str, t.Any] | None = None,
    physics: t.Sequence[Path] = (synthetic.PHYS,),
) -> dict[str, t.Any]:
    """The final blueprint of an offline run on the synthetic grid, as a mapping.

    Parameters
    ----------
    name : str
        The blueprint's name.
    working_dir : Path
        An existing directory, the blueprint's ``working_dir``.
    overrides : dict[str, t.Any], optional
        Further ``namelist_overrides``, merged over the offline run's.
    physics : Sequence[Path]
        The saved physics files.
    """
    namelist: dict[str, t.Any] = {
        "time_stepping": {"dt": DT},
        "boundary_settings": {"obc_west": False},
        "offline_settings": dict(OFFLINE_SETTINGS),
        "param_settings": {"nt_passive": 1},
        "basic_output_settings": {"wrt_akt": False, "wrt_avg_akt": False},
    }
    for group, values in (overrides or {}).items():
        namelist.setdefault(group, {}).update(values)
    return {
        "name": name,
        "description": "an offline run on the synthetic grid",
        "application": "ucla_roms",
        "working_dir": str(working_dir),
        "valid_start_date": datetime(2011, 12, 1),
        "valid_end_date": datetime(2012, 2, 1),
        "code": {
            "roms": {
                "location": "https://github.com/CWorthy-ocean/ucla-roms.git",
                "branch": "claude/offline-0.18",
            },
            "run_time": {
                "location": "https://github.com/CWorthy-ocean/ucla-roms.git",
                "branch": "main",
                "filter": {"files": ["roms.nml"]},
            },
        },
        "grid": {"data": [{"location": str(synthetic.GRID)}]},
        "initial_conditions": {"data": [{"location": DATASET.format(name="ini")}]},
        "forcing": {
            "boundary": {"data": [{"location": DATASET.format(name="bry")}]},
            "surface": {"data": [{"location": DATASET.format(name="frc")}]},
            "river": {"data": [{"location": str(synthetic.RIVER)}]},
            "offline_physics": {"data": [{"location": str(p)} for p in physics]},
        },
        "partitioning": {"n_procs_x": 1, "n_procs_y": 1},
        "runtime_params": {"start_date": START, "end_date": END},
        "namelist_overrides": namelist,
    }


def write_blueprint(path: Path, blueprint: dict[str, t.Any]) -> Path:
    """Write `blueprint` as YAML at `path`; return `path`."""
    path.write_text(yaml.safe_dump(blueprint, sort_keys=False))
    return path
