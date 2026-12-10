"""Documents shaped like those C-Star 0.19.2 and 0.20.1 shipped load through today's migrations.

Each fixture in ``fixtures/released-0.19.2`` and ``fixtures/released-0.20.x`` is read the way a user's file is:
a Forge blueprint through ``ForgeBlueprint.from_yaml``, a ``ucla_roms`` or GPU
blueprint through ``localize_and_migrate`` and then ``load_blueprint``, and a
catalog spec through ``migrate_spec``. Their sources:

- ``forge_parent.yaml``: ``docs/tutorials/nesting_upscaling_tiny/forge_parent.yaml``
  at tag 0.19.2 (Forge blueprint version 11), byte for byte.
- ``wales-toy-gpu.yaml``:
  ``cstar/catalog/bundled/blueprints/ucla_roms_gpu/wales-toy-gpu.yaml`` at 0.19.2
  (``ucla_roms_gpu`` schema 1.0.1), byte for byte.
- ``roms-marbl-0.16-default.yaml``:
  ``cstar/catalog/bundled/specs/ModelSpec/roms-marbl-0.16-default.yaml`` at 0.19.2
  (ModelSpec 2.0.0), byte for byte.
- ``ucla_roms_3.3.1_nesting_parent.yaml``: no released file has ``nesting_info``,
  so this is the blueprint 0.19.2's Forge emits for the parent above (schema
  3.3.1, locations relative to its blueprints directory). It validates against
  ``docs/schemas/bp/ucla_roms/ucla_roms_schema.3.3.1.json``.
- ``tiny-parent.yaml``: the DomainSpec 1.0.0 that 0.19.2's
  ``DomainCatalog.register_domain`` writes for that parent, child keys included.
"""

from pathlib import Path

import pytest
import yaml

from cstar.applications.forge.blueprint import FORGE_BLUEPRINT_VERSION, ForgeBlueprint
from cstar.applications.forge.models import load_models_yaml
from cstar.applications.ucla_roms.models import UclaRomsBlueprint
from cstar.applications.ucla_roms_gpu.models import UclaRomsGpuBlueprint
from cstar.catalog.spec_schema import SPEC_SCHEMA_VERSIONS, migrate_spec
from cstar.cli.common import localize_and_migrate
from cstar.orchestration.serialization import load_blueprint
from cstar.system.migration import version_key

FIXTURES = Path(__file__).parent / "fixtures" / "released-0.19.2"
FIXTURES_0_20 = Path(__file__).parent / "fixtures" / "released-0.20.x"

CHILD_GRID_KWARGS = {
    "nx": 24,
    "ny": 24,
    "size_x": 100.0,
    "size_y": 100.0,
    "center_lon": -6.5,
    "center_lat": 60.4,
    "N": 10,
    "rot": 0.0,
    "theta_s": 5.0,
    "theta_b": 2.0,
    "hc": 300.0,
    "hmin": 5.0,
}
"""The child grid of the 0.19.2 tiny nesting example."""


def same_major(found: str, current: str) -> bool:
    """Whether a loaded blueprint is at this build's major: an older minor is read
    as it is, an older major only after its migration.
    """
    return version_key(found)[0] == version_key(current)[0]


@pytest.mark.parametrize(
    "fixtures", [FIXTURES, FIXTURES_0_20], ids=["0.19.2", "0.20.x"]
)
def test_forge_nesting_parent(fixtures: Path) -> None:
    bp = ForgeBlueprint.from_yaml(fixtures / "forge_parent.yaml")

    assert bp.forge_blueprint_version == FORGE_BLUEPRINT_VERSION
    assert list(bp.domain.children) == ["child"]
    assert bp.domain.children["child"].grid_kwargs == CHILD_GRID_KWARGS
    assert bp.domain.children["child"].include_pressure_fluxes is False
    assert bp.domain.nest_period == 3600.0


@pytest.mark.parametrize(
    ("fixtures", "name"),
    [
        (FIXTURES, "ucla_roms_3.3.1_nesting_parent.yaml"),
        (FIXTURES_0_20, "ucla_roms_3.4.0_nesting_parent.yaml"),
    ],
    ids=["3.3.1", "3.4.0"],
)
def test_ucla_roms_nesting_parent(fixtures: Path, name: str) -> None:
    path, _ = localize_and_migrate(str(fixtures / name))
    bp = load_blueprint(path, UclaRomsBlueprint)

    current = UclaRomsBlueprint.model_fields["schema_version"].default
    assert same_major(bp.schema_version, current)
    assert list(bp.nesting_info) == ["child"]
    (nesting,) = bp.nesting_info["child"].data
    # Relative to the blueprint the user wrote, wherever a migrated copy went.
    expected = fixtures.parent / "input_data" / "nest-tiny-parent_nesting.nc"
    assert Path(nesting.location).resolve() == expected.resolve()
    assert bp.partitioning.use_pio is True


def test_ucla_roms_gpu() -> None:
    source = FIXTURES / "wales-toy-gpu.yaml"

    path, _ = localize_and_migrate(str(source))
    bp = load_blueprint(path, UclaRomsGpuBlueprint)

    current = UclaRomsGpuBlueprint.model_fields["schema_version"].default
    assert same_major(bp.schema_version, current)
    assert version_key(bp.schema_version)[0] == 2
    assert bp.nesting_info == {}
    assert bp.code.roms.commit == "v0.1.3-beta"
    (grid,) = bp.grid.data
    assert grid.location.endswith("/wales-toy-domain/input_datasets_netcdf/roms_grd.nc")
    assert bp.namelist_overrides == {"time_stepping": {"dt": 360}}


def test_ucla_roms_gpu_nesting_parent() -> None:
    source = FIXTURES_0_20 / "ucla_roms_gpu_1.0.2_nesting_parent.yaml"

    path, _ = localize_and_migrate(str(source))
    bp = load_blueprint(path, UclaRomsGpuBlueprint)

    assert version_key(bp.schema_version)[0] == 2
    assert list(bp.nesting_info) == ["child"]
    (nesting,) = bp.nesting_info["child"].data
    expected = FIXTURES_0_20.parent / "input_data" / "nest-tiny-parent_nesting.nc"
    assert Path(nesting.location).resolve() == expected.resolve()
    assert bp.code.roms.location.endswith("/roms-marbl-gpu.git")
    assert (bp.tiling.n_procs_x, bp.tiling.n_procs_y) == (2, 2)


def test_domain_spec_nesting_parent() -> None:
    path = FIXTURES / "tiny-parent.yaml"

    spec = migrate_spec("DomainSpec", yaml.safe_load(path.read_text()), path)

    assert spec.found == "1.0.0"
    assert spec.target == SPEC_SCHEMA_VERSIONS["DomainSpec"]
    assert spec.content["children"] == {
        "child": {"grid_kwargs": CHILD_GRID_KWARGS, "include_pressure_fluxes": True}
    }
    assert spec.content["nest_period"] == 3600.0


def test_model_spec() -> None:
    path = FIXTURES / "roms-marbl-0.16-default.yaml"

    spec = migrate_spec("ModelSpec", yaml.safe_load(path.read_text()), path)

    assert spec.found == "2.0.0"
    assert spec.target == SPEC_SCHEMA_VERSIONS["ModelSpec"]
    model = load_models_yaml(path, path.stem)
    assert model.code.roms.commit == "0.16.0"
    assert model.bgc_mode == "marbl"
    assert model.code.templates_compile_time is not None
