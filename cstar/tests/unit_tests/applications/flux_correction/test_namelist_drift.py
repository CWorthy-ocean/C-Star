"""The tool reads the namelist C-Star writes.

The correction is made by a tool with its own small namelist reader
(`tool/namelist.py`), while the offline step reads the same settings through
C-Star's namelist model. These tests keep the two readers agreeing: they write a
namelist with the model and read it back with the tool's reader.
"""

import typing as t
from pathlib import Path

import pytest

from cstar.applications.flux_correction.tool import namelist as tool_namelist
from cstar.applications.flux_correction.tool import sides
from cstar.roms.namelist import RomsNamelistOfflineV0_18_0
from cstar.tests.unit_tests.applications.flux_correction import offline


def written_and_read(
    tmp_path: Path, **updates: dict[str, t.Any]
) -> tuple[RomsNamelistOfflineV0_18_0, tool_namelist.Namelist]:
    """The offline template with `updates` per group, written by C-Star and read by the tool."""
    nml = RomsNamelistOfflineV0_18_0.read(offline.NAMELIST_TEMPLATE)
    for group, values in updates.items():
        setattr(
            nml,
            group,
            getattr(nml, group).model_copy(update=values),
        )
    path = tmp_path / "roms.nml"
    nml.write(path)
    return nml, tool_namelist.read_namelist(path)


def test_the_tool_reads_what_the_model_writes(tmp_path: Path) -> None:
    nml, read = written_and_read(
        tmp_path,
        time_stepping={"dt": 450},
        offline_settings={
            "offline_ubar_from_u": True,
            "offline_bulk_frc": False,
            "offline_read_swflx": True,
            "offline_zeta_mode": "carry",
        },
        boundary_settings={"obc_west": False, "obc_south": False},
        river_frc_settings={"river_source": True},
    )
    get = tool_namelist.get
    assert get(read, "time_stepping", "dt") == nml.time_stepping.dt == 450
    for key in ("offline_ubar_from_u", "offline_bulk_frc", "offline_read_swflx"):
        assert get(read, "offline_settings", key) is getattr(nml.offline_settings, key)
    assert get(read, "river_frc_settings", "river_source") is True
    assert sides.from_namelist(read) == {"E", "N"}
    for key in ("obc_west", "obc_east", "obc_south", "obc_north"):
        assert get(read, "boundary_settings", key) is getattr(
            nml.boundary_settings, key
        )


@pytest.mark.parametrize("key", ["ew_periodic", "ns_periodic"])
def test_the_periodic_flags_the_tool_refuses_are_the_models(
    tmp_path: Path, key: str
) -> None:
    """The tool finds the periodic flags wherever the model puts them."""
    nml, read = written_and_read(tmp_path)
    homes = [g for g, keys in read.items() if key in keys]
    assert len(homes) == 1
    assert read[homes[0]][key] is False
    assert getattr(getattr(nml, homes[0]), key) is False
