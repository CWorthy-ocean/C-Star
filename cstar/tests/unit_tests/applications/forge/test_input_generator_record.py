"""Tests for how ``RomsInputGenerator.generate_all`` uses the input record.

Handlers are fakes that write small byte files: nothing here opens a NetCDF.
"""

import logging
from collections.abc import Callable
from datetime import datetime
from pathlib import Path
from typing import Any
from unittest.mock import MagicMock

import pytest
import roms_tools as rt

import cstar.applications.ucla_roms.models as cstar_models
from cstar.applications.forge import models as forge_models
from cstar.applications.forge import source_datasets
from cstar.applications.forge.blueprint import NestedChild
from cstar.applications.forge.file_system import INPUT_RECORD_NAME
from cstar.applications.forge.input_generator import (
    INPUT_REGISTRY,
    InputStep,
    RomsInputGenerator,
)

GRID_KWARGS: dict[str, Any] = {
    "nx": 20,
    "ny": 20,
    "size_x": 500,
    "size_y": 1000,
    "center_lon": 0,
    "center_lat": 55,
    "rot": 10,
    "N": 3,
    "theta_s": 5.0,
    "theta_b": 2.0,
    "hc": 250.0,
}
CHILD_GRID_KWARGS: dict[str, Any] = GRID_KWARGS | {
    "size_x": 100,
    "size_y": 200,
    "rot": 0,
}


class Writer:
    """Fake step handlers: write one file per step unless it is reused."""

    def __init__(self) -> None:
        self.written: list[str] = []
        self.size = 10
        self.fail_on: str | None = None

    def handler(self, key: str) -> Callable[..., None]:
        def run(gen: RomsInputGenerator, key: str, **kwargs: Any) -> None:
            (path,) = gen._planned_netcdf_outputs([(INPUT_REGISTRY[key], kwargs)])
            if gen._should_reuse_existing_output(path):
                return
            path.write_bytes(b"x" * self.size)
            self.written.append(key)
            if key == self.fail_on:
                raise RuntimeError("killed")

        return run


@pytest.fixture
def writer(monkeypatch: pytest.MonkeyPatch) -> Writer:
    w = Writer()
    for order, name in enumerate(["grid", "initial_conditions", "forcing.tidal"]):
        real = INPUT_REGISTRY[name]
        monkeypatch.setitem(
            INPUT_REGISTRY,
            name,
            InputStep(name, order, name, w.handler(name), run_dates=real.run_dates),
        )
    return w


def with_child(
    grid_kwargs: dict[str, Any] = CHILD_GRID_KWARGS, **child: Any
) -> dict[str, Any]:
    """The `make_generator` fields of one child grid, named ``child``."""
    return {
        "grid_children": {"child": rt.Grid(**grid_kwargs)},
        "children": {"child": NestedChild(grid_kwargs=grid_kwargs, **child)},
    }


def make_generator(
    tmp_path: Path, grid_kwargs: dict[str, Any] | None = None, **fields: Any
) -> RomsInputGenerator:
    gen = RomsInputGenerator(
        domain_name="dom",
        start_date=fields.pop("start_date", datetime(2012, 1, 1)),
        end_date=fields.pop("end_date", datetime(2012, 1, 2)),
        forcing_override={
            "initial_conditions": forge_models.InitialConditionsInput(
                source=forge_models.SourceSpec(name="GLORYS")
            ).model_dump(),
            "forcing": {},
        },
        grid=rt.Grid(**(grid_kwargs or GRID_KWARGS)),
        boundaries=forge_models.OpenBoundaries(
            north=True, south=True, east=True, west=False
        ),
        source_data=MagicMock(spec=source_datasets.SourceDatasets),
        ucla_roms_blueprint_dir=tmp_path / "blueprints",
        partitioning=cstar_models.PartitioningParameterSet(n_procs_x=2, n_procs_y=2),
        use_dask=False,
        input_data_dir=tmp_path / "input_data",
        **fields,
    )
    gen.input_list = [
        ("grid", {}),
        ("initial_conditions", {"v": 1}),
        ("forcing.tidal", {"v": 1}),
    ]
    return gen


def record_files(tmp_path: Path) -> dict[str, Any]:
    import json

    data = json.loads((tmp_path / "input_data" / INPUT_RECORD_NAME).read_text())
    return data["files"]


def nc(tmp_path: Path, name: str) -> Path:
    return tmp_path / "input_data" / f"dom_{name}.nc"


def test_fresh_run_records_each_file(tmp_path: Path, writer: Writer) -> None:
    make_generator(tmp_path).generate_all()

    files = record_files(tmp_path)
    assert set(files) == {"dom_grid.nc", "dom_initial_conditions.nc", "dom_tidal.nc"}
    assert files["dom_grid.nc"]["input"] == "grid"
    assert files["dom_grid.nc"]["size"] == 10


def test_rerun_reuses_recorded_files(tmp_path: Path, writer: Writer) -> None:
    make_generator(tmp_path).generate_all()
    writer.written.clear()

    make_generator(tmp_path).generate_all()

    assert writer.written == []


def test_unrecorded_file_is_deleted_and_regenerated(
    tmp_path: Path, writer: Writer, caplog: pytest.LogCaptureFixture
) -> None:
    make_generator(tmp_path).generate_all()
    writer.written.clear()
    # An earlier attempt died while writing this one, before it was recorded.
    nc(tmp_path, "tidal").write_bytes(b"trunc")
    import json

    rec = tmp_path / "input_data" / INPUT_RECORD_NAME
    data = json.loads(rec.read_text())
    del data["files"]["dom_tidal.nc"]
    rec.write_text(json.dumps(data))

    with caplog.at_level(logging.WARNING):
        make_generator(tmp_path).generate_all()

    assert writer.written == ["forcing.tidal"]
    assert "dom_tidal.nc" in caplog.text
    assert "not recorded" in caplog.text


def test_size_mismatch_is_regenerated(tmp_path: Path, writer: Writer) -> None:
    make_generator(tmp_path).generate_all()
    writer.written.clear()
    nc(tmp_path, "initial_conditions").write_bytes(b"short")

    make_generator(tmp_path).generate_all()

    assert writer.written == ["initial_conditions"]


def test_changed_kwargs_regenerate_only_that_input(
    tmp_path: Path, writer: Writer
) -> None:
    make_generator(tmp_path).generate_all()
    writer.written.clear()
    gen = make_generator(tmp_path)
    gen.input_list[2] = ("forcing.tidal", {"v": 2})

    gen.generate_all()

    assert writer.written == ["forcing.tidal"]


def test_changed_start_regenerates_only_the_inputs_that_read_it(
    tmp_path: Path, writer: Writer
) -> None:
    make_generator(tmp_path).generate_all()
    writer.written.clear()

    make_generator(tmp_path, start_date=datetime(2012, 1, 1, 6)).generate_all()

    assert writer.written == ["initial_conditions"]


def test_extended_end_reuses_grid_initial_conditions_and_tides(
    tmp_path: Path, writer: Writer
) -> None:
    make_generator(tmp_path).generate_all()
    writer.written.clear()

    make_generator(tmp_path, end_date=datetime(2012, 3, 1)).generate_all()

    assert writer.written == []


def test_changed_grid_regenerates_everything(tmp_path: Path, writer: Writer) -> None:
    make_generator(tmp_path).generate_all()
    writer.written.clear()

    make_generator(tmp_path, GRID_KWARGS | {"theta_s": 6.0}).generate_all()

    assert writer.written == ["grid", "initial_conditions", "forcing.tidal"]


def test_legacy_directory_is_adopted_with_one_warning(
    tmp_path: Path, writer: Writer, caplog: pytest.LogCaptureFixture
) -> None:
    (tmp_path / "input_data").mkdir()
    for name in ("grid", "initial_conditions", "tidal"):
        nc(tmp_path, name).write_bytes(b"old")

    with caplog.at_level(logging.WARNING):
        make_generator(tmp_path).generate_all()

    assert writer.written == []
    assert all(nc(tmp_path, n).read_bytes() == b"old" for n in ("grid", "tidal"))
    assert len([r for r in caplog.records if "predate" in r.message]) == 1
    assert set(record_files(tmp_path)) == {
        "dom_grid.nc",
        "dom_initial_conditions.nc",
        "dom_tidal.nc",
    }


def test_failed_handler_leaves_its_file_unrecorded(
    tmp_path: Path, writer: Writer
) -> None:
    writer.fail_on = "forcing.tidal"
    with pytest.raises(RuntimeError):
        make_generator(tmp_path).generate_all()
    assert "dom_tidal.nc" not in record_files(tmp_path)
    assert nc(tmp_path, "tidal").exists()
    writer.fail_on = None
    writer.written.clear()

    make_generator(tmp_path).generate_all()

    assert writer.written == ["forcing.tidal"]


def test_clobber_does_not_prune(tmp_path: Path, writer: Writer) -> None:
    (tmp_path / "input_data").mkdir()
    nc(tmp_path, "tidal").write_bytes(b"stray")

    make_generator(tmp_path).generate_all(clobber=True)

    # Not deleted by a pruning pass; the (fake) handler regenerated it.
    assert writer.written == ["grid", "initial_conditions", "forcing.tidal"]
    assert "dom_tidal.nc" in record_files(tmp_path)


def test_empty_record_is_saved_before_any_step_runs(
    tmp_path: Path, writer: Writer
) -> None:
    gen = make_generator(tmp_path)
    gen._clobber = False
    steps = [(INPUT_REGISTRY[k], kw) for k, kw in gen.input_list]
    gen._planned_output_paths = {
        p.resolve() for p in gen._planned_netcdf_outputs(steps)
    }

    gen._vet_existing_inputs(
        steps, dict.fromkeys(range(len(steps)), "fp"), set(), set()
    )

    assert record_files(tmp_path) == {}


class TestFingerprint:
    def _fp(
        self, gen: RomsInputGenerator, key: str = "forcing.tidal", **kw: Any
    ) -> str:
        return gen._input_fingerprint(
            INPUT_REGISTRY[key], kw or {"v": 1}, gen._fingerprint_shared_parts()
        )

    def test_deterministic(self, tmp_path: Path, writer: Writer) -> None:
        a = make_generator(tmp_path)
        b = make_generator(tmp_path)
        assert self._fp(a) == self._fp(b)

    def test_differs_for_kwarg_date_and_grid(
        self, tmp_path: Path, writer: Writer
    ) -> None:
        base = self._fp(make_generator(tmp_path))
        assert base != self._fp(make_generator(tmp_path), v=2)
        assert base != self._fp(make_generator(tmp_path, GRID_KWARGS | {"hc": 200.0}))

    @pytest.mark.parametrize(
        ("key", "reads"),
        [
            ("forcing.surface", {"start_date", "end_date"}),
            ("initial_conditions", {"start_date"}),
            ("forcing.tidal", set()),
        ],
    )
    def test_covers_only_the_run_dates_a_step_reads(
        self, key: str, reads: set[str], tmp_path: Path, writer: Writer
    ) -> None:
        base = self._fp(make_generator(tmp_path), key)
        for name, later in [
            ("start_date", datetime(2012, 1, 1, 6)),
            ("end_date", datetime(2012, 3, 1)),
        ]:
            change: dict[str, Any] = {name: later}
            changed = self._fp(make_generator(tmp_path, **change), key)
            assert (changed != base) == (name in reads), name
        # the reference date stays in every step's fingerprint but the grid's
        assert base != self._fp(
            make_generator(tmp_path, model_reference_date=datetime(2000, 1, 1)), key
        )

    def test_grid_step_ignores_dates(self, tmp_path: Path, writer: Writer) -> None:
        a = make_generator(tmp_path)
        b = make_generator(tmp_path, start_date=datetime(2013, 1, 1))
        assert self._fp(a, "grid") == self._fp(b, "grid")

    @pytest.mark.parametrize(
        "change",
        [
            {"has_bgc": True},
            {"nest_period": 7200.0},
            {"include_pressure_fluxes": True},
            {"grid_child": CHILD_GRID_KWARGS | {"N": 4}},
        ],
        ids=lambda change: next(iter(change)),
    )
    def test_grid_step_covers_every_nesting_input(
        self, change: dict[str, Any], tmp_path: Path, writer: Writer
    ) -> None:
        """nesting.nc is written by the grid step: any input of it must change
        the grid step's fingerprint, or the record vouches for a stale file.
        """

        def parent(**fields: Any) -> RomsInputGenerator:
            child = with_child(
                fields.pop("grid_child", CHILD_GRID_KWARGS),
                include_pressure_fluxes=fields.pop("include_pressure_fluxes", False),
            )
            return make_generator(tmp_path, **child, **fields)

        assert self._fp(parent(), "grid") != self._fp(parent(**change), "grid")

    def test_grid_step_without_child_ignores_bgc(
        self, tmp_path: Path, writer: Writer
    ) -> None:
        a = make_generator(tmp_path)
        b = make_generator(tmp_path, has_bgc=True)
        assert self._fp(a, "grid") == self._fp(b, "grid")

    def test_child_grid_stays_out_of_other_steps(
        self, tmp_path: Path, writer: Writer
    ) -> None:
        a = make_generator(tmp_path, **with_child())
        b = make_generator(tmp_path, **with_child(CHILD_GRID_KWARGS | {"N": 4}))
        assert self._fp(a) == self._fp(b)

    def test_ignores_dask_settings(self, tmp_path: Path, writer: Writer) -> None:
        a = make_generator(tmp_path, dask_num_workers=2)
        b = make_generator(tmp_path, dask_num_workers=16)
        assert self._fp(a) == self._fp(b)

    @pytest.mark.parametrize("key", ["forcing.tidal", "grid"])
    def test_never_touches_grid_dataset(
        self,
        key: str,
        tmp_path: Path,
        writer: Writer,
        monkeypatch: pytest.MonkeyPatch,
    ) -> None:
        gen = make_generator(tmp_path, **with_child())
        expected = self._fp(gen, key)

        def boom(*args: Any, **kwargs: Any) -> None:
            raise AssertionError("grid.ds was copied")

        monkeypatch.setattr("dataclasses.asdict", boom)
        monkeypatch.setattr(type(gen.grid), "ds", property(boom), raising=False)

        assert self._fp(gen, key) == expected

    def test_grid_parameters_match_grid_to_dict(
        self, tmp_path: Path, writer: Writer
    ) -> None:
        grid = rt.Grid(**GRID_KWARGS)
        assert RomsInputGenerator._grid_parameters(grid) == grid.grid_to_dict()

    def test_differs_when_a_custom_topography_file_is_edited(
        self, tmp_path: Path, writer: Writer
    ) -> None:
        topo = tmp_path / "topo.csv"
        topo.write_text("lon,lat,z\n")
        gen = make_generator(tmp_path)
        gen.grid.topography_source = {"name": "custom", "path": str(topo)}
        base = self._fp(gen, "grid")
        topo.write_text("lon,lat,z\n-20,45,100\n")
        assert self._fp(gen, "grid") != base


def test_only_run_on_legacy_dir_does_not_orphan_other_files(
    tmp_path: Path, writer: Writer
) -> None:
    (tmp_path / "input_data").mkdir()
    for name in ("grid", "initial_conditions", "tidal"):
        nc(tmp_path, name).write_bytes(b"old")

    make_generator(tmp_path).generate_all(only={"forcing.tidal"})
    make_generator(tmp_path).generate_all()

    assert writer.written == []
    assert all(
        nc(tmp_path, n).read_bytes() == b"old"
        for n in ("grid", "initial_conditions", "tidal")
    )


def test_user_provided_file_at_its_planned_name_is_never_deleted(
    tmp_path: Path, writer: Writer, monkeypatch: pytest.MonkeyPatch
) -> None:
    monkeypatch.setitem(
        INPUT_REGISTRY,
        "cdr_forcing",
        InputStep("cdr_forcing", 9, "cdr", writer.handler("cdr_forcing")),
    )
    user_file = nc(tmp_path, "cdr")
    (tmp_path / "input_data").mkdir()
    user_file.write_bytes(b"mine")
    custom = {"location": str(user_file), "content_hash": "h"}

    def gen(**fields: Any) -> RomsInputGenerator:
        g = make_generator(tmp_path, **fields)
        g.input_list.append(("cdr_forcing", {"custom_file": custom}))
        return g

    gen().generate_all()
    # Settings changed: the fingerprint no longer matches.
    gen(start_date=datetime(2012, 1, 1, 6)).generate_all()
    assert user_file.read_bytes() == b"mine"
    # Unrecorded: the record is lost.
    (tmp_path / "input_data" / INPUT_RECORD_NAME).write_text(
        '{"version": 1, "files": {}}'
    )
    gen().generate_all()

    assert user_file.read_bytes() == b"mine"
    assert "cdr_forcing" not in writer.written
