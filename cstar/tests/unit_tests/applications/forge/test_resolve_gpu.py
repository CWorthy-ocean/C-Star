"""The Forge resolver on a ``ucla_roms_gpu`` ModelSpec (experimental).

The bundled GPU spec (roms-marbl-gpu 0.2.0) resolves, records the application, and
keys its tier on the ucla-roms release roms-marbl-gpu reads (0.17.0; 0.18.0 for a
0.3.1 pin, which has no parabolic splines; a 0.3.0 pin reads the 0.17.0 one). What the GPU
model stops on at start-up, including the former CPP keys that the 0.17 namelist
takes as its own keys, is refused at resolve time, before any input is generated.
"""

from __future__ import annotations

import copy
import typing as t
from datetime import datetime
from pathlib import Path

import pytest
import yaml

import cstar.catalog
from cstar.applications.forge.engine import blueprint_problems, process_forge_blueprint
from cstar.applications.forge.namelist_model import (
    GPU_PRECHECK_SECTIONS,
    namelist_ref_for_application,
    validate_run_time_sections,
)
from cstar.applications.forge.resolve import build_forge_blueprint
from cstar.base.exceptions import InvalidForgeBlueprintError
from cstar.catalog.domain_catalog import default_catalog
from cstar.roms.precheck import NamelistConsistencyError

if t.TYPE_CHECKING:
    from cstar.applications.forge.blueprint import ForgeBlueprint

_SPECS = Path(cstar.catalog.__file__).parent / "bundled" / "specs" / "ModelSpec"
_GPU_MODEL = "roms-marbl-gpu-0.2.0-default"
_GPU_MODEL_0_3_1 = "roms-marbl-gpu-0.3.1-default"
_CPU_MODEL = "roms-marbl-0.17-default"
_GRID_KWARGS = {
    "nx": 8,
    "ny": 8,
    "size_x": 500,
    "size_y": 500,
    "center_lon": 0,
    "center_lat": 55,
    "rot": 10,
    "N": 3,
    "theta_s": 5.0,
    "theta_b": 2.0,
    "hc": 250.0,
}
_CHILD_KWARGS = {**_GRID_KWARGS, "nx": 30, "ny": 30, "size_x": 300, "size_y": 300}


def _resolve(
    model: str | Path = _GPU_MODEL,
    forcing: str = "glorys-era5-unified",
    **over: t.Any,
) -> ForgeBlueprint:
    path = model if isinstance(model, Path) else _SPECS / f"{model}.yaml"
    kw: dict[str, t.Any] = {
        "model_path": path,
        "grid_name": "test-tiny",
        "grid_kwargs": _GRID_KWARGS,
        "open_boundaries": {"south": False, "east": True, "north": True, "west": False},
        "partitioning": {"n_procs_x": 2, "n_procs_y": 2},
        "start_date": datetime(2012, 1, 1),
        "end_date": datetime(2012, 1, 2),
        "description": "gpu resolver",
        "dt": 7200,
        "v_sponge": 100.0,
        "forcing_inputs": default_catalog.forcing_data(forcing),
        "output_settings": default_catalog.output_data("daily-restarts"),
    }
    kw.update(over)
    return build_forge_blueprint(**kw)


def _spec_with(tmp_path: Path, **cppdefs: t.Any) -> Path:
    """A copy of the bundled GPU ModelSpec with `cppdefs` edited."""
    data = yaml.safe_load((_SPECS / f"{_GPU_MODEL}.yaml").read_text())
    data["model_settings"]["cppdefs"].update(cppdefs)
    path = tmp_path / "gpu-spec.yaml"
    path.write_text(yaml.safe_dump(data))
    return path


def _spec_0_3_0(tmp_path: Path, model: str = _GPU_MODEL) -> Path:
    """A GPU ModelSpec (by default the 0.2.0 one) pinned to roms-marbl-gpu 0.3.0,
    which reads the 0.17.0 namelist.
    """
    data = yaml.safe_load((_SPECS / f"{model}.yaml").read_text())
    data["code"]["roms"]["commit"] = "0.3.0"
    path = tmp_path / f"{model}-at-0.3.0.yaml"
    path.write_text(yaml.safe_dump(data))
    return path


@pytest.fixture(scope="module")
def gpu_bp() -> ForgeBlueprint:
    return _resolve()


def test_nodes_and_writers_reach_the_tiling() -> None:
    partitioning = {"n_procs_x": 2, "n_procs_y": 2, "nodes": 2, "writers_per_node": 3}
    bp = _resolve(partitioning=partitioning)
    assert bp.domain.partitioning.nodes == 2
    assert bp.domain.partitioning.writers_per_node == 3
    assert bp.tiling is not None
    assert (bp.tiling.nodes, bp.tiling.writers_per_node) == (2, 3)


def test_nodes_are_refused_for_a_cpu_spec() -> None:
    with pytest.raises(ValueError, match="only for ucla_roms_gpu"):
        _resolve(
            model=_CPU_MODEL,
            partitioning={"n_procs_x": 2, "n_procs_y": 2, "nodes": 2},
        )


class TestResolves:
    def test_blueprint_carries_the_application(self, gpu_bp: ForgeBlueprint) -> None:
        assert gpu_bp.emitted_application == "ucla_roms_gpu"
        assert gpu_bp.code.roms.commit == "0.2.0"
        assert gpu_bp.code.marbl is None
        assert gpu_bp.code.pio is None
        assert gpu_bp.model_settings["cppdefs"]["marbl"] is True
        assert gpu_bp.model_settings["cppdefs"]["use_pio"] is False

    def test_settings_validate_on_the_0_17_tier(self, gpu_bp: ForgeBlueprint) -> None:
        assert (
            validate_run_time_sections(gpu_bp.model_settings, roms_ref="0.17.0") == []
        )

    def test_cpu_spec_keeps_the_default_application(self) -> None:
        bp = _resolve(_CPU_MODEL)
        assert bp.emitted_application == "ucla_roms"
        assert bp.code.marbl is not None

    def test_surface_restoring_forcing_resolves(self, gpu_bp: ForgeBlueprint) -> None:
        # roms-marbl-gpu 0.2.0 reads the &surface_restoring_settings switches
        assert gpu_bp.model_settings["cppdefs"]["sal_restore"] is True

    def test_nesting_child_resolves(self) -> None:
        bp = _resolve(grid_kwargs_parent=dict(_GRID_KWARGS, size_x=1000))
        assert bp.domain.is_child

    def test_nesting_parent_resolves(self) -> None:
        bp = _resolve(
            children={"monterey": {"grid_kwargs": _CHILD_KWARGS}}, nest_period=1800.0
        )
        assert bp.model_settings["extract_data"]["do_extract"] is True

    def test_a_child_name_other_than_the_default_resolves(self) -> None:
        bp = _resolve(children={"salish": {"grid_kwargs": _CHILD_KWARGS}})
        assert list(bp.domain.children) == ["salish"]

    def test_compile_time_overrides_resolve(self) -> None:
        bp = _resolve(
            compile_time_overrides={"cppdefs": {"upstream_ts_land_curv": True}}
        )
        assert bp.model_settings["cppdefs"]["upstream_ts_land_curv"] is True


class TestRefusals:
    def test_two_children_are_refused(self) -> None:
        children = {
            "monterey": {"grid_kwargs": _CHILD_KWARGS},
            "salish": {"grid_kwargs": _CHILD_KWARGS},
        }
        with pytest.raises(ValueError, match=r"monterey, salish.*roms-marbl-gpu"):
            _resolve(children=children, nest_period=1800.0)

    def test_marbl_ref(self) -> None:
        with pytest.raises(ValueError, match="marbl_ref"):
            _resolve(marbl_ref="abc1234")

    def test_pre_0_2_0_pin_is_refused_naming_the_pin(self) -> None:
        with pytest.raises(ValueError, match="0.2.0 and later") as exc:
            _resolve(roms_ref="v0.1.3-beta")
        assert "v0.1.3-beta" in str(exc.value)

    def test_stop_switch(self) -> None:
        with pytest.raises(NamelistConsistencyError, match="z-slice output"):
            _resolve(run_time_overrides={"zslice": {"do_zslice": True}})

    def test_diagnostics_are_refused_before_any_input(self, tmp_path: Path) -> None:
        # The resolver derives cppdefs.diagnostics from the switch; on the 0.17
        # namelist both are &diagnostics_settings keys the GPU model stops on.
        with pytest.raises(NamelistConsistencyError, match="diag_uv"):
            _resolve(
                _spec_with(tmp_path, diagnostics=True),
                run_time_overrides={"diagnostics": {"diag_uv": True, "nrpf": 1}},
            )

    def test_cppdefs_diagnostics_alone_switches_nothing_on(
        self, tmp_path: Path
    ) -> None:
        # The section's own diag_uv/diag_trc stay off, so there is nothing to refuse.
        bp = _resolve(_spec_with(tmp_path, diagnostics=True))
        assert bp.model_settings["diagnostics"]["diag_uv"] is False

    def test_cppdefs_parabolic_splines_is_refused_before_any_input(
        self, tmp_path: Path
    ) -> None:
        # cppdefs.parabolic_splines is &numerics_settings parabolic_splines
        with pytest.raises(NamelistConsistencyError, match="parabolic_splines"):
            _resolve(_spec_with(tmp_path, parabolic_splines=True))


def test_gpu_precheck_sections_are_sections_of_the_tier(gpu_bp: ForgeBlueprint) -> None:
    from cstar.applications.forge.namelist_model import run_time_settings_for_ref

    assert set(GPU_PRECHECK_SECTIONS) <= set(
        run_time_settings_for_ref("0.18.0").model_fields
    )
    # A section a tier lacks is skipped; 0.17.0 has all but the 0.18.0 one.
    assert set(GPU_PRECHECK_SECTIONS) - set(
        run_time_settings_for_ref("0.17.0").model_fields
    ) == {"tracer_advection"}


@pytest.mark.parametrize(
    ("pin", "ref"), [("0.2.0", "0.17.0"), ("0.3.0", "0.17.0"), ("0.3.1", "0.18.0")]
)
def test_the_gpu_pin_selects_the_ucla_roms_tier_it_reads(pin: str, ref: str) -> None:
    assert namelist_ref_for_application("ucla_roms_gpu", pin) == ref


class TestGpu0_3_0:
    """roms-marbl-gpu 0.3.0 has no ``lmd_vsmooth``, so it reads the 0.17.0 namelist:
    Forge's 0.18 settings are refused by the old-tier gates.
    """

    def test_resolves_on_the_0_17_tier(self, tmp_path: Path) -> None:
        bp = _resolve(_spec_0_3_0(tmp_path))
        assert bp.emitted_application == "ucla_roms_gpu"
        assert bp.code.roms.commit == "0.3.0"
        assert validate_run_time_sections(bp.model_settings, roms_ref="0.17.0") == []

    @pytest.mark.parametrize(
        ("overrides", "text"),
        [
            (
                {"tracer_advection": {"passive_horizontal": "hsimt"}},
                "tracer_advection needs",
            ),
            (
                {"marbl_bgc": {"marbl_tendency_limit": "cell"}},
                "marbl_tendency_limit='cell' requires",
            ),
        ],
    )
    def test_the_0_18_settings_are_refused(
        self, tmp_path: Path, overrides: dict[str, t.Any], text: str
    ) -> None:
        """Each refusal names the roms-marbl-gpu release that reads them."""
        with pytest.raises(ValueError, match=rf"{text} roms-marbl-gpu >= 0\.3\.1"):
            _resolve(_spec_0_3_0(tmp_path), run_time_overrides=overrides)

    def test_a_stored_lmd_vsmooth_off_is_refused_before_any_input(
        self, tmp_path: Path
    ) -> None:
        bp = _resolve(_spec_0_3_0(tmp_path))
        settings = copy.deepcopy(bp.model_settings)
        settings["vertical_mixing"]["lmd_vsmooth"] = False
        stored = bp.model_copy(update={"model_settings": settings})
        problems = blueprint_problems(stored)
        assert any("lmd_vsmooth" in p and "always smooths" in p for p in problems)

    def test_the_default_spec_is_refused_naming_roms_marbl_gpu_0_3_1(
        self, tmp_path: Path
    ) -> None:
        """The 0.3.1 default spec turns ``lmd_vsmooth`` off, which 0.3.0 cannot:
        ``cstar blueprint check`` names the roms-marbl-gpu release that can, not the
        ucla-roms one whose namelist that release reads.
        """
        bp = _resolve(_spec_0_3_0(tmp_path, _GPU_MODEL_0_3_1))
        problems = blueprint_problems(bp)
        assert len(problems) == 1, problems
        assert (
            "vertical_mixing.lmd_vsmooth=False requires roms-marbl-gpu >= 0.3.1; "
            "the pinned release always smooths" in problems[0]
        )
        assert "ModelSpecs for roms-marbl-gpu >= 0.3.1 turn it off" in problems[0]
        assert "ucla-roms" not in problems[0]

    def test_stored_0_18_settings_name_roms_marbl_gpu_0_3_1(
        self, tmp_path: Path
    ) -> None:
        """A stored blueprint carrying every 0.18 setting gets one refusal for each,
        each naming roms-marbl-gpu 0.3.1.
        """
        bp = _resolve(_spec_0_3_0(tmp_path))
        settings = copy.deepcopy(bp.model_settings)
        settings["vertical_mixing"]["lmd_vsmooth"] = False
        settings["marbl_bgc"]["marbl_tendency_limit"] = "cell"
        settings["tracer_advection"] = {"passive_horizontal": "hsimt"}
        stored = bp.model_copy(update={"model_settings": settings})
        problems = blueprint_problems(stored)
        for key in ("lmd_vsmooth", "marbl_tendency_limit", "tracer_advection"):
            (refusal,) = [p for p in problems if key in p]
            assert "roms-marbl-gpu >= 0.3.1" in refusal
            assert "ucla-roms >=" not in refusal


class TestGpu0_3_1:
    """roms-marbl-gpu 0.3.1 reads the 0.18.0 namelist, ``lmd_vsmooth`` included, but
    has no parabolic splines.
    """

    def test_the_bundled_spec_resolves_on_the_0_18_tier(self) -> None:
        bp = _resolve(_GPU_MODEL_0_3_1)
        assert bp.emitted_application == "ucla_roms_gpu"
        assert bp.code.roms.commit == "0.3.1"
        assert validate_run_time_sections(bp.model_settings, roms_ref="0.18.0") == []

    @pytest.mark.parametrize("scheme", ["default", "u3", "c4"])
    def test_a_vertical_scheme_the_gpu_has_resolves(self, scheme: str) -> None:
        _resolve(
            _GPU_MODEL_0_3_1,
            run_time_overrides={"tracer_advection": {"active_vertical": scheme}},
        )

    @pytest.mark.parametrize("value", [True, False])
    def test_lmd_vsmooth_either_way_resolves(self, value: bool) -> None:
        bp = _resolve(
            _GPU_MODEL_0_3_1,
            run_time_overrides={"vertical_mixing": {"lmd_vsmooth": value}},
        )
        assert bp.model_settings["vertical_mixing"]["lmd_vsmooth"] is value

    @pytest.mark.parametrize("block", ["active_vertical", "passive_vertical"])
    def test_a_spline_scheme_is_refused_before_any_input(self, block: str) -> None:
        with pytest.raises(NamelistConsistencyError, match=f"{block} = 'spline'"):
            _resolve(
                _GPU_MODEL_0_3_1,
                run_time_overrides={"tracer_advection": {block: "spline"}},
            )

    @pytest.mark.parametrize(
        ("nt_passive", "scheme", "refused"),
        [(97, "mpdata", True), (97, "u3", False), (96, "mpdata", False)],
    )
    def test_mpdata_over_128_passive_tracers_is_refused_before_any_input(
        self, nt_passive: int, scheme: str, refused: bool
    ) -> None:
        """MARBL's 32 tracers and ``nt_passive`` count; the CDR_LiTE counts are
        filled at generation, and ``configure_build`` checks them again.
        """
        overrides = {
            "param": {"nt_passive": nt_passive},
            "tracer_advection": {"passive_horizontal": scheme},
        }
        if refused:
            with pytest.raises(NamelistConsistencyError, match="at most 128 passive"):
                _resolve(_GPU_MODEL_0_3_1, run_time_overrides=overrides)
            return
        # 96 + 32 is at the limit: nothing here refuses it (the river check for
        # the extra passive tracers is another rule).
        try:
            _resolve(_GPU_MODEL_0_3_1, run_time_overrides=overrides)
        except ValueError as exc:
            assert "at most 128 passive" not in str(exc)


def test_gpu_spec_resolves_without_compile_time_templates() -> None:
    """The bundled GPU spec has no compile-time templates and resolves to none."""
    spec = yaml.safe_load((_SPECS / f"{_GPU_MODEL}.yaml").read_text())
    assert "templates_compile_time" not in spec["code"]

    assert _resolve().code.templates_compile_time is None


def test_resolver_drops_templates_for_a_gpu_pin_that_reads_no_cppdefs_opt(
    tmp_path: Path,
) -> None:
    """A GPU spec that still carries the templates resolves without them: its pin,
    roms-marbl-gpu 0.2.0, is judged by roms-marbl-gpu's releases, not ucla-roms'.
    """
    data = yaml.safe_load((_SPECS / f"{_GPU_MODEL}.yaml").read_text())
    cpu = yaml.safe_load((_SPECS / f"{_CPU_MODEL}.yaml").read_text())
    data["code"]["templates_compile_time"] = cpu["code"]["templates_compile_time"]
    path = tmp_path / "gpu-with-templates.yaml"
    path.write_text(yaml.safe_dump(data))

    assert _resolve(path).code.templates_compile_time is None


class TestStoredBlueprints:
    """A stored ``ucla_roms_gpu`` blueprint is refused for every stop of its guard
    before any data is staged, by the check the resolver makes.
    """

    @staticmethod
    def _stored(pin: str, edit: dict[str, t.Any]) -> ForgeBlueprint:
        bp = _resolve(_GPU_MODEL_0_3_1 if pin == "0.3.1" else _GPU_MODEL)
        settings = copy.deepcopy(bp.model_settings)
        for section, values in edit.items():
            settings.setdefault(section, {}).update(values)
        return bp.model_copy(update={"model_settings": settings})

    _CASES: t.ClassVar[list[tuple[str, dict[str, t.Any], str]]] = [
        (
            "0.3.1",
            {"tracer_advection": {"active_vertical": "spline"}},
            "active_vertical = 'spline'",
        ),
        (
            "0.3.1",
            {"tracer_advection": {"passive_vertical": "spline"}},
            "passive_vertical = 'spline'",
        ),
        (
            "0.3.1",
            {
                "param": {"nt_passive": 97},
                "tracer_advection": {"passive_horizontal": "mpdata"},
            },
            "at most 128 passive",
        ),
        ("0.2.0", {"cppdefs": {"parabolic_splines": True}}, "parabolic_splines"),
    ]

    @pytest.mark.parametrize(("pin", "edit", "text"), _CASES)
    def test_blueprint_problems_names_the_stop(
        self, pin: str, edit: dict[str, t.Any], text: str
    ) -> None:
        problems = blueprint_problems(self._stored(pin, edit))
        assert any(text in p and "GPU model stops" in p for p in problems), problems

    @pytest.mark.parametrize(("pin", "edit", "text"), _CASES)
    def test_process_refuses_before_the_executor(
        self, pin: str, edit: dict[str, t.Any], text: str
    ) -> None:
        calls: list[t.Any] = []

        def factory(*args: t.Any, **kwargs: t.Any) -> t.NoReturn:
            calls.append(args)
            raise AssertionError("the executor was built")

        with pytest.raises(InvalidForgeBlueprintError, match=text):
            process_forge_blueprint(self._stored(pin, edit), executor_factory=factory)
        assert calls == []

    def test_parabolic_splines_on_0_3_1_is_refused_as_on_the_cpu(self) -> None:
        """0.3.1 reads the 0.18 namelist, where Forge refuses the spline switch
        for every model (check_parabolic_splines), before the GPU guard runs.
        """
        stored = self._stored("0.3.1", {"cppdefs": {"parabolic_splines": True}})
        problems = blueprint_problems(stored)
        assert any("cppdefs.parabolic_splines" in p for p in problems), problems

    @pytest.mark.parametrize("value", [False, "false"])
    def test_lmd_vsmooth_off_is_accepted_on_0_3_1(self, value: object) -> None:
        stored = self._stored("0.3.1", {"vertical_mixing": {"lmd_vsmooth": value}})
        assert blueprint_problems(stored) == []

    def test_the_defaults_are_accepted(self) -> None:
        assert blueprint_problems(self._stored("0.3.1", {})) == []
        assert blueprint_problems(self._stored("0.2.0", {})) == []
