"""
Tests for ``cstar.applications.forge.engine`` -- primarily
``sources_to_forcing_override``, the ForgeBlueprint -> executor forcing-override
conversion, and its interaction with ``ForgeBlueprint.content_hash()``.

Reuses ``test_forge_blueprint``'s ``_build`` fixture helper (a full,
resolver-built ``ForgeBlueprint`` off the bundled ``glorys-era5-unified``
ForcingSpec, which has exactly one bgc source on both initial_conditions and
forcing.boundary) rather than duplicating it here.
"""

import asyncio
from pathlib import Path

import pytest
from test_forge_blueprint import _build, _gpu_data

from cstar.applications.core import RunnerRequest
from cstar.applications.forge.app import ForgeApplication, ForgeRunner
from cstar.applications.forge.blueprint import (
    BgcInterpMethod,
    BgcSourceItem,
    ForgeBlueprint,
    SourceSpec,
)
from cstar.applications.forge.engine import (
    forge_blueprint_to_builder_kwargs,
    process_forge_blueprint,
    sources_to_forcing_override,
)
from cstar.applications.forge.host import HostPaths
from cstar.base.exceptions import CstarExpectationFailed
from cstar.entrypoint.config import get_service_config
from cstar.execution.file_system import DirectoryManager


def test_bgc_source_item_fields_reach_forcing_override():
    """Regression for the dropped ``serialize_dask``: ``_bgc_section`` (inside
    ``sources_to_forcing_override``) used to hand-list which ``BgcSourceItem``
    fields it forwarded, so a field added to the model later (serialize_dask)
    was silently dropped. Introspect ``BgcSourceItem.model_fields`` here too, so
    this test itself can't silently go stale the same way.
    """
    cfg = _build()
    non_source_fields = set(BgcSourceItem.model_fields) - {"source"}
    overrides = {
        "use_vars": ["ALK", "DIC"],
        "bgc_interpolation_method": BgcInterpMethod.DENSITY,
        "serialize_dask": True,
    }
    # Guard: if BgcSourceItem gains/loses a field, this test must be updated too
    # rather than silently checking a stale subset.
    assert non_source_fields == set(overrides), (
        "BgcSourceItem's non-source fields changed -- update `overrides` above "
        "to cover every field."
    )

    ic = cfg.forcing.initial_conditions
    boundary = cfg.forcing.boundary
    cfg = cfg.model_copy(
        update={
            "forcing": cfg.forcing.model_copy(
                update={
                    "initial_conditions": ic.model_copy(
                        update={
                            "bgc_sources": [
                                ic.bgc_sources[0].model_copy(update=overrides)
                            ]
                        }
                    ),
                    "boundary": boundary.model_copy(
                        update={
                            "bgc_sources": [
                                boundary.bgc_sources[0].model_copy(update=overrides)
                            ]
                        }
                    ),
                }
            )
        }
    )

    ov = sources_to_forcing_override(cfg)
    for label, item in [
        ("initial_conditions", ov["initial_conditions"]["bgc_sources"][0]),
        ("forcing.boundary", ov["forcing"]["boundary"]["bgc_sources"][0]),
    ]:
        for field, value in overrides.items():
            expected = value.value if hasattr(value, "value") else value
            assert item.get(field) == expected, (
                f"{label}.bgc_sources[0] is missing/wrong for {field!r}: "
                f"got {item.get(field)!r}, expected {expected!r} (full item: {item!r})"
            )


def test_content_hash_ignores_bgc_serialize_dask_and_section_bypass_validation():
    """``serialize_dask`` (per bgc source) and ``bypass_validation`` (per
    section) are execution-environment knobs -- they must not perturb
    ``content_hash()``. Changing ``use_vars`` (a results-affecting choice of
    which tracers a source contributes) must.
    """
    cfg = _build()
    base_hash = cfg.content_hash()

    ic = cfg.forcing.initial_conditions
    boundary = cfg.forcing.boundary
    toggled = cfg.model_copy(
        update={
            "forcing": cfg.forcing.model_copy(
                update={
                    "initial_conditions": ic.model_copy(
                        update={
                            "bypass_validation": True,
                            "bgc_sources": [
                                ic.bgc_sources[0].model_copy(
                                    update={"serialize_dask": True}
                                )
                            ],
                        }
                    ),
                    "boundary": boundary.model_copy(
                        update={
                            "bypass_validation": True,
                            "bgc_sources": [
                                boundary.bgc_sources[0].model_copy(
                                    update={"serialize_dask": True}
                                )
                            ],
                        }
                    ),
                }
            )
        }
    )
    assert toggled.content_hash() == base_hash

    changed_use_vars = cfg.model_copy(
        update={
            "forcing": cfg.forcing.model_copy(
                update={
                    "initial_conditions": ic.model_copy(
                        update={
                            "bgc_sources": [
                                ic.bgc_sources[0].model_copy(
                                    update={"use_vars": ["ALK"]}
                                )
                            ]
                        }
                    ),
                }
            )
        }
    )
    assert changed_use_vars.content_hash() != base_hash


def test_esper_salinity_conditioning_reaches_forcing_override_as_a_switch():
    """``SourceSpec.esper_salinity_conditioning`` travels to roms-tools' source dict
    as ``salinity_conditioning: True`` (input_generator later swaps in the staged WOA23
    file's path); off/unset emits nothing, matching esper_method/esper_equation.
    """
    cfg = _build()
    boundary = cfg.forcing.boundary

    def _with(source):
        return cfg.model_copy(
            update={
                "forcing": cfg.forcing.model_copy(
                    update={
                        "boundary": boundary.model_copy(
                            update={
                                "bgc_sources": [
                                    boundary.bgc_sources[0].model_copy(
                                        update={"source": source}
                                    )
                                ]
                            }
                        )
                    }
                )
            }
        )

    on = sources_to_forcing_override(
        _with(SourceSpec(name="ESPER", esper_salinity_conditioning=True))
    )
    src = on["forcing"]["boundary"]["bgc_sources"][0]["source"]
    assert src["name"] == "ESPER"
    assert src["salinity_conditioning"] is True
    assert "esper_salinity_conditioning" not in src

    off = sources_to_forcing_override(_with(SourceSpec(name="ESPER")))
    assert (
        "salinity_conditioning"
        not in off["forcing"]["boundary"]["bgc_sources"][0]["source"]
    )


def test_section_groom_reaches_roms_tools_kwargs_only_when_set():
    """``groom``/``groom_settings`` on the IC/boundary sections become the
    roms-tools ``InitialConditions``/``BoundaryForcing`` kwargs of the same name
    (``RomsInputGenerator`` passes each section dict through as constructor kwargs);
    the defaults (``groom=True``, no settings) emit nothing, so roms-tools' own
    defaults apply. No source dict, ESPER or otherwise, ever carries a ``groom`` key.
    """
    cfg = _build()
    f = cfg.forcing
    esper = SourceSpec(name="ESPER")

    def _sec(sec, **update):
        bgc = [sec.bgc_sources[0].model_copy(update={"source": esper})]
        return sec.model_copy(update={"bgc_sources": bgc, **update})

    unset = sources_to_forcing_override(
        cfg.model_copy(
            update={
                "forcing": f.model_copy(
                    update={
                        "initial_conditions": _sec(f.initial_conditions),
                        "boundary": _sec(f.boundary),
                    }
                )
            }
        )
    )
    settings = {"passes": 2}
    set_ = sources_to_forcing_override(
        cfg.model_copy(
            update={
                "forcing": f.model_copy(
                    update={
                        "initial_conditions": _sec(f.initial_conditions, groom=False),
                        "boundary": _sec(f.boundary, groom_settings=settings),
                    }
                )
            }
        )
    )
    for ov in (unset, set_):
        for sec in (ov["initial_conditions"], ov["forcing"]["boundary"]):
            assert sec["bgc_sources"][0]["source"]["name"] == "ESPER"
            assert "groom" not in sec["source"]
            assert all("groom" not in bs["source"] for bs in sec["bgc_sources"])
    for sec in (unset["initial_conditions"], unset["forcing"]["boundary"]):
        assert "groom" not in sec and "groom_settings" not in sec
    assert set_["initial_conditions"]["groom"] is False
    assert "groom_settings" not in set_["initial_conditions"]
    assert "groom" not in set_["forcing"]["boundary"]
    assert set_["forcing"]["boundary"]["groom_settings"] == settings


def test_surface_blend_reaches_forcing_override_as_plain_data():
    from test_forge_blueprint import _blend_inputs

    ov = sources_to_forcing_override(_build(forcing_inputs=_blend_inputs()))
    surface = ov["forcing"]["surface"]
    assert surface[0]["source"] == {"name": "CONUS404", "climatology": False}
    assert surface[0]["blend"] == {
        "width_km": 150.0,
        "profile": "smoothstep",
        "fallback": {
            "correct_radiation": True,
            "options": {},
            "source": {"name": "ERA5", "climatology": False},
        },
    }
    assert all("blend" not in item for item in surface[1:])


def test_plain_items_have_no_blend_key_in_the_override():
    ov = sources_to_forcing_override(_build())
    items = [
        *ov["forcing"]["surface"],
        *ov["forcing"]["tidal"],
        *ov["forcing"]["river"],
    ]
    assert all("blend" not in item for item in items)


def test_time_resolution_reaches_the_forcing_override_only_when_set():
    from test_forge_blueprint import _glorys_restoring_inputs

    from cstar.applications.forge.resolve import _parse_source

    surface = sources_to_forcing_override(
        _build(bgc_mode="none", forcing_inputs=_glorys_restoring_inputs())
    )["forcing"]["surface"]
    assert surface[-1]["source"] == {
        "name": "GLORYS",
        "climatology": False,
        "time_resolution": "monthly",
    }
    assert "time_resolution" not in surface[0]["source"]

    woa = sources_to_forcing_override(
        _build(
            bgc_mode="none",
            forcing_inputs=_glorys_restoring_inputs(source={"name": "WOA"}),
        )
    )["forcing"]["surface"][-1]["source"]
    assert "time_resolution" not in woa

    assert _parse_source({"name": "GLORYS", "time_resolution": "daily"}) == SourceSpec(
        name="GLORYS", time_resolution="daily"
    )


class _Recorder:
    """An executor stand-in that records what the step held at each stage."""

    def __init__(self, working_dir: Path, fail_at: str = "") -> None:
        self.working_dir = working_dir
        self.fail_at = fail_at
        self.held: dict[str, list[str]] = {}

    def _note(self, stage: str) -> None:
        self.held[stage] = sorted(p.name for p in self.working_dir.iterdir())
        if stage == self.fail_at:
            raise RuntimeError(f"{stage} failed")

    def factory(self, cfg, host, verbose):
        self._note("build")
        return _NoopExecutor(self)


class _NoopExecutor:
    def __init__(self, recorder: _Recorder | None = None) -> None:
        self.recorder = recorder

    def _note(self, stage: str) -> None:
        if self.recorder is not None:
            self.recorder._note(stage)

    def ensure_source_data(self, **_k):
        self._note("data")

    def generate_inputs(self, **_k):
        self._note("generate")

    def configure_build(self, **_k):
        pass

    def path_ucla_roms_blueprint(self):
        return "/bp.yaml"


@pytest.fixture
def clobber_step(tmp_path, monkeypatch):
    """A populated Forge step with a host, and a source-data cache outside it."""
    monkeypatch.setattr(DirectoryManager, "source_data_home", lambda: tmp_path / "c")
    root = tmp_path / "step"
    for name in ("input_data", "blueprints", "builds", "templates", "output", "logs"):
        (root / name).mkdir(parents=True)
        (root / name / "f.txt").write_text("x")
    host = HostPaths(working_dir=root, source_data_cache=tmp_path / "c", system="t")
    return root, host


class TestClobber:
    def test_clears_after_staging_and_before_generating(self, clobber_step):
        root, host = clobber_step
        recorder = _Recorder(root.resolve())

        process_forge_blueprint(
            _build(),
            host=host,
            clobber=True,
            use_dask=False,
            executor_factory=recorder.factory,
        )

        assert "input_data" in recorder.held["build"]
        assert "input_data" in recorder.held["data"]
        assert recorder.held["generate"] == ["logs", "output"]
        assert list((root / "output").iterdir()) == []
        assert (root / "logs" / "f.txt").exists()

    @pytest.mark.parametrize("stage", ["build", "data"])
    def test_a_failure_before_generating_deletes_nothing(self, clobber_step, stage):
        root, host = clobber_step
        recorder = _Recorder(root.resolve(), fail_at=stage)

        with pytest.raises(RuntimeError, match=f"{stage} failed"):
            process_forge_blueprint(
                _build(),
                host=host,
                clobber=True,
                use_dask=False,
                executor_factory=recorder.factory,
            )

        assert (root / "input_data" / "f.txt").exists()
        assert (root / "output" / "f.txt").exists()

    def test_refuses_a_user_file_inside_the_step(self, clobber_step, monkeypatch):
        root, host = clobber_step
        own = root / "input_data" / "rivers.nc"
        monkeypatch.setattr(
            "cstar.applications.forge.engine.user_file_paths", lambda cfg: {own}
        )
        recorder = _Recorder(root.resolve())

        with pytest.raises(CstarExpectationFailed, match="rivers.nc"):
            process_forge_blueprint(
                _build(),
                host=host,
                clobber=True,
                use_dask=False,
                executor_factory=recorder.factory,
            )

        assert recorder.held == {}
        assert (root / "input_data" / "f.txt").exists()

    @pytest.mark.parametrize(
        "flags",
        [{"only_inputs": ["grid"]}, {"generate": False}, {"configure": False}],
    )
    def test_refuses_a_subset_run_before_deleting(self, clobber_step, flags):
        root, host = clobber_step

        with pytest.raises(CstarExpectationFailed, match="--clobber"):
            process_forge_blueprint(
                _build(),
                host=host,
                clobber=True,
                executor_factory=_NoopExecutor,
                **flags,
            )

        assert (root / "input_data" / "f.txt").exists()
        assert (root / "output" / "f.txt").exists()

    def test_a_refused_blueprint_deletes_nothing(self, clobber_step, monkeypatch):
        root, host = clobber_step
        monkeypatch.setattr(
            "cstar.applications.forge.engine.blueprint_problems", lambda cfg: ["bad"]
        )

        with pytest.raises(Exception, match="bad"):
            process_forge_blueprint(
                _build(),
                host=host,
                clobber=True,
                executor_factory=_NoopExecutor,
            )

        assert (root / "input_data" / "f.txt").exists()

    def test_without_clobber_nothing_is_deleted(self, clobber_step):
        root, host = clobber_step
        recorder = _Recorder(root.resolve())

        process_forge_blueprint(
            _build(), host=host, use_dask=False, executor_factory=recorder.factory
        )

        assert "input_data" in recorder.held["generate"]


@pytest.mark.parametrize("clobber", [True, False])
def test_runner_passes_the_request_clobber_to_process(tmp_path, monkeypatch, clobber):
    seen: dict = {}

    def fake_process(spec, **kwargs):
        seen.update(kwargs)
        raise RuntimeError("stop here")

    monkeypatch.setattr("cstar.applications.forge.runtime.process", fake_process)
    bp_path = tmp_path / "forge_blueprint.yaml"
    _build().to_yaml(bp_path)
    request = RunnerRequest(str(bp_path), ForgeBlueprint, clobber=clobber)
    runner = ForgeRunner(request, get_service_config("INFO", name="ForgeRunnerTest"))

    asyncio.run(runner.execute())

    assert seen == {"clobber": clobber}


def test_cpu_builder_kwargs_have_no_gpu_keys():
    kwargs = forge_blueprint_to_builder_kwargs(_build())

    assert kwargs["emitted_application"] == "ucla_roms"
    assert kwargs["tiling"] is None
    assert "nodes" not in kwargs["partitioning"]


def test_gpu_builder_kwargs_carry_the_tiling_not_the_gpu_partitioning_keys():
    cfg = ForgeBlueprint.model_validate(_gpu_data(nodes=1, writers_per_node=2))
    kwargs = forge_blueprint_to_builder_kwargs(cfg)

    assert kwargs["emitted_application"] == "ucla_roms_gpu"
    assert kwargs["tiling"] == cfg.tiling
    assert (kwargs["tiling"].nodes, kwargs["tiling"].writers_per_node) == (1, 2)
    assert "nodes" not in kwargs["partitioning"]
    assert "writers_per_node" not in kwargs["partitioning"]


def test_gpu_emitted_blueprint_is_described_by_the_tiling():
    cfg = ForgeBlueprint.model_validate(_gpu_data(nodes=1, writers_per_node=1))
    emitted = ForgeApplication().emitted_blueprint(cfg)

    assert emitted.application == "ucla_roms_gpu"
    assert emitted.compute_needs == cfg.tiling.compute_needs
    assert emitted.compute_needs.gpu_tasks == (
        cfg.domain.partitioning.n_procs_x * cfg.domain.partitioning.n_procs_y
    )
    assert emitted.compute_needs.nodes == 1
    assert emitted.use_pio is False
