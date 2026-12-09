"""``code.templates_compile_time`` is optional from ucla-roms 0.17.0 on.

ucla-roms before 0.17.0 reads a compile-time ``cppdefs.opt``, so a Forge blueprint
or ModelSpec pinned to one of those releases must carry the templates; 0.17.0 and
later do not read it, nor does roms-marbl-gpu 0.2.0 and later (the
``ucla_roms_gpu`` application), whose pin is judged by its own releases. The
resolver leaves the field out of a blueprint whose pin reads no ``cppdefs.opt`` and
keeps the ModelSpec's otherwise, so a bundled spec still serves an override onto an
older release. Covers ``roms_pin_reads_cppdefs_opt``,
``compile_time_templates_problem``, ``ForgeBlueprint`` and ``ModelSpec``
validation, the blueprint round trip and hash, a v11 file that still carries the
field, ``blueprint_problems`` for a commit-hash pin, the resolver, and the
ModelSpec rules.
"""

from __future__ import annotations

import copy
import warnings
from datetime import datetime
from pathlib import Path
from typing import Any

import pytest
import yaml
from pydantic import ValidationError
from test_forge_blueprint import _gpu_data

import cstar
import cstar.catalog
from cstar.applications.forge.blueprint import (
    FORGE_BLUEPRINT_VERSION,
    Code,
    CodeRepo,
    ForgeBlueprint,
    TemplateRepo,
    compile_time_templates_problem,
    roms_pin_reads_cppdefs_opt,
)
from cstar.applications.forge.engine import blueprint_problems
from cstar.applications.forge.models import (
    ModelCode,
    ModelSpec,
    ModelTemplates,
    load_models_yaml,
)
from cstar.applications.forge.resolve import build_forge_blueprint
from cstar.catalog.domain_catalog import default_catalog

_BUNDLED = Path(cstar.catalog.__file__).parent / "bundled"
_MODEL_SPECS = _BUNDLED / "specs" / "ModelSpec"
_WIO_TOY_SIMPLE = _BUNDLED / "blueprints" / "forge" / "wio-toy-simple.yaml"
_TEMPLATES_DIR = (
    Path(cstar.__file__).parent / "additional_files" / "templates" / "forge"
)

_ROMS_URL = "https://github.com/CWorthy-ocean/ucla-roms.git"
_GPU_URL = "https://github.com/CWorthy-ocean/roms-marbl-gpu.git"
_CPU = "ucla_roms"
_GPU = "ucla_roms_gpu"
_CSTAR_URL = "https://github.com/CWorthy-ocean/C-Star.git"
_HASH = "0123456789abcdef0123456789abcdef01234567"
_MESSAGE = (
    "reads a compile-time cppdefs.opt, so code.templates_compile_time is required"
)

_V11_COMPILE_TIME: dict[str, Any] = {
    "location": _CSTAR_URL,
    "commit": "1d3f643e03651e493369a68871012e5b980d66ee",
    "directory": "cstar/additional_files/templates/forge/compile-time",
    "files": ["cppdefs.opt.j2"],
    "file_hashes": {
        "cppdefs.opt.j2": "883be2e2a9d87837300e0b7c995e639d8edd90af1b3bd1fd03dede5c514bd004"
    },
}


def _wio_data() -> dict[str, Any]:
    """Return the raw data of the bundled wio-toy-simple blueprint."""
    return yaml.safe_load(_WIO_TOY_SIMPLE.read_text())


def _run_time_repo() -> TemplateRepo:
    return TemplateRepo(
        location=_CSTAR_URL, directory="run-time", files=["marbl_in"], commit=_HASH
    )


def _compile_time_repo() -> TemplateRepo:
    return TemplateRepo(
        location=_CSTAR_URL,
        directory="compile-time",
        files=["cppdefs.opt.j2"],
        commit=_HASH,
    )


def _code(
    roms_pin: dict[str, str], *, compile_time: TemplateRepo | None = None
) -> Code:
    return Code(
        roms=CodeRepo(location=_ROMS_URL, **roms_pin),
        templates_compile_time=compile_time,
        templates_run_time=_run_time_repo(),
    )


# ---------------------------------------------------------------------------
# compile_time_templates_problem
# ---------------------------------------------------------------------------


def test_problem_none_when_templates_present() -> None:
    """Present templates are never a problem, whatever the release."""
    assert compile_time_templates_problem(object(), "0.16.0", _CPU) is None


@pytest.mark.parametrize("ref", [None, ""])
def test_problem_none_without_a_roms_ref(ref: str | None) -> None:
    """With no pin there is nothing to decide."""
    assert compile_time_templates_problem(None, ref, _CPU) is None


@pytest.mark.parametrize("ref", ["0.17.0", "0.18.0", "v0.17.0", "main", _HASH])
def test_problem_none_for_release_without_cppdefs_opt_or_unknown_ref(ref: str) -> None:
    """0.17.0 and later, branches and commit hashes pass without a warning."""
    with warnings.catch_warnings(record=True) as caught:
        warnings.simplefilter("always")
        assert compile_time_templates_problem(None, ref, _CPU) is None
    assert not [w for w in caught if issubclass(w.category, UserWarning)]


@pytest.mark.parametrize("ref", ["0.16.0", "v0.13.0"])
def test_problem_message_for_release_reading_cppdefs_opt(ref: str) -> None:
    """A release that reads ``cppdefs.opt`` gets the refusal naming the ref."""
    problem = compile_time_templates_problem(None, ref, _CPU)
    assert problem == (
        f"code.roms pins {ref}, which reads a compile-time cppdefs.opt, "
        "so code.templates_compile_time is required"
    )


@pytest.mark.parametrize(("ref", "refused"), [("0.2.0", False), ("v0.1.3-beta", True)])
def test_problem_judges_a_gpu_pin_by_roms_marbl_gpu_releases(
    ref: str, refused: bool
) -> None:
    """roms-marbl-gpu 0.2.0 reads no ``cppdefs.opt``; v0.1.3-beta does."""
    assert bool(compile_time_templates_problem(None, ref, _GPU)) is refused


# ---------------------------------------------------------------------------
# Forge Code
# ---------------------------------------------------------------------------


@pytest.mark.parametrize(
    "pin",
    [{"commit": "0.17.0"}, {"branch": "main"}, {"commit": _HASH}, {"commit": "0.16.0"}],
)
def test_code_loads_without_compile_time_templates(pin: dict[str, str]) -> None:
    """``Code`` loads with no compile-time templates under any pin: the blueprint
    checks the pin, since only it knows whose releases the pin names.
    """
    assert _code(pin).templates_compile_time is None


@pytest.mark.parametrize(
    "pin", [{"commit": "0.16.0"}, {"commit": "0.17.0"}, {"branch": "main"}]
)
def test_code_loads_with_templates_for_any_pin(pin: dict[str, str]) -> None:
    """Present compile-time templates load under any pin."""
    code = _code(pin, compile_time=_compile_time_repo())
    assert code.templates_compile_time is not None


# ---------------------------------------------------------------------------
# ForgeBlueprint round trip
# ---------------------------------------------------------------------------


def test_blueprint_round_trip_omits_absent_templates() -> None:
    """The bundled 0.17 blueprint writes no ``templates_compile_time`` key, not even null."""
    bp = ForgeBlueprint.from_yaml(_WIO_TOY_SIMPLE)
    assert bp.code.templates_compile_time is None

    text = bp.to_yaml_str()
    assert "templates_compile_time" not in text
    assert bp.code.model_dump().get("templates_compile_time") is None

    reloaded = ForgeBlueprint.from_yaml_data(yaml.safe_load(text))
    assert reloaded.content_hash() == bp.content_hash()
    assert bp.provenance.content_hash == bp.content_hash()


def test_v11_blueprint_with_templates_loads_and_keeps_field() -> None:
    """A v11 file that still carries the field loads at v12 and keeps it."""
    without = ForgeBlueprint.from_yaml_data(_wio_data())

    data = _wio_data()
    data["forge_blueprint_version"] = 11
    data["code"]["templates_compile_time"] = copy.deepcopy(_V11_COMPILE_TIME)
    bp = ForgeBlueprint.from_yaml_data(data)

    assert FORGE_BLUEPRINT_VERSION == 12
    assert bp.forge_blueprint_version == FORGE_BLUEPRINT_VERSION
    assert bp.code.templates_compile_time is not None
    assert bp.code.templates_compile_time.files == ["cppdefs.opt.j2"]
    assert bp.content_hash() != without.content_hash()


def test_blueprint_pinned_to_older_release_needs_templates() -> None:
    """The same blueprint on ucla-roms 0.16.0 without templates is refused."""
    data = _wio_data()
    data["code"]["roms"]["commit"] = "0.16.0"
    with pytest.raises(ValidationError, match=_MESSAGE):
        ForgeBlueprint.from_yaml_data(data)


def _gpu_blueprint_data(commit: str) -> dict[str, Any]:
    """A ``ucla_roms_gpu`` blueprint pinned to roms-marbl-gpu ``commit``, no templates."""
    data = _gpu_data(n_procs_x=2, n_procs_y=2)
    data["code"]["roms"] = {"location": _GPU_URL, "commit": commit}
    data["code"].pop("templates_compile_time", None)
    return data


def test_gpu_blueprint_on_0_2_0_loads_without_templates() -> None:
    """roms-marbl-gpu 0.2.0 is not read as ucla-roms 0.2.0, which reads ``cppdefs.opt``."""
    bp = ForgeBlueprint.from_yaml_data(_gpu_blueprint_data("0.2.0"))
    assert bp.code.templates_compile_time is None


def test_gpu_blueprint_on_v0_1_3_beta_needs_templates() -> None:
    """roms-marbl-gpu v0.1.3-beta reads ``cppdefs.opt``."""
    with pytest.raises(ValidationError, match=_MESSAGE):
        ForgeBlueprint.from_yaml_data(_gpu_blueprint_data("v0.1.3-beta"))


# ---------------------------------------------------------------------------
# blueprint_problems for a commit-hash pin
# ---------------------------------------------------------------------------


def _hash_pinned_blueprint() -> ForgeBlueprint:
    data = _wio_data()
    data["code"]["roms"]["commit"] = _HASH
    return ForgeBlueprint.from_yaml_data(data)


def test_blueprint_problems_flags_hash_resolving_to_older_release(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """A commit hash that resolves to 0.16.0 without templates is reported."""
    bp = _hash_pinned_blueprint()
    monkeypatch.setattr(
        "cstar.applications.forge.engine.release_ref_for_remote",
        lambda location, ref: "0.16.0",
    )
    assert [p for p in blueprint_problems(bp) if _MESSAGE in p]


def test_blueprint_problems_accepts_hash_resolving_to_0_17(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """A commit hash that resolves to 0.17.0 without templates is not reported."""
    bp = _hash_pinned_blueprint()
    monkeypatch.setattr(
        "cstar.applications.forge.engine.release_ref_for_remote",
        lambda location, ref: "0.17.0",
    )
    assert not [p for p in blueprint_problems(bp) if _MESSAGE in p]


def test_blueprint_problems_accepts_gpu_hash_resolving_to_0_2_0(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """A GPU commit hash that resolves to roms-marbl-gpu 0.2.0 is not reported."""
    bp = ForgeBlueprint.from_yaml_data(_gpu_blueprint_data(_HASH))
    monkeypatch.setattr(
        "cstar.applications.forge.engine.release_ref_for_remote",
        lambda location, ref: "0.2.0",
    )
    assert not [p for p in blueprint_problems(bp) if _MESSAGE in p]


# ---------------------------------------------------------------------------
# ModelSpec
# ---------------------------------------------------------------------------


def _model_code(commit: str, *, compile_time: bool = False) -> ModelCode:
    return ModelCode(
        roms=CodeRepo(location=_ROMS_URL, commit=commit),
        templates_compile_time=(
            ModelTemplates(
                directory="cstar/additional_files/templates/forge/compile-time",
                files=["cppdefs.opt.j2"],
            )
            if compile_time
            else None
        ),
        templates_run_time=ModelTemplates(
            directory="cstar/additional_files/templates/forge/run-time",
            files=["marbl_in"],
        ),
    )


def test_model_spec_refuses_missing_templates_on_older_release() -> None:
    """A ModelSpec on 0.16.0 without compile-time templates is refused."""
    with pytest.raises(ValidationError, match=_MESSAGE):
        ModelSpec(
            name="old", code=_model_code("0.16.0"), model_settings={"cppdefs": {}}
        )


@pytest.mark.parametrize(
    ("commit", "refused"), [("0.2.0", False), ("v0.1.3-beta", True)]
)
def test_gpu_model_spec_judges_its_pin_by_roms_marbl_gpu_releases(
    commit: str, refused: bool
) -> None:
    """A ``ucla_roms_gpu`` ModelSpec on roms-marbl-gpu 0.2.0 needs no templates."""
    code = _model_code(commit).model_copy(
        update={"roms": CodeRepo(location=_GPU_URL, commit=commit)}
    )

    def build() -> ModelSpec:
        return ModelSpec(
            name="gpu",
            application=_GPU,
            code=code,
            model_settings={"cppdefs": {}},
        )

    if refused:
        with pytest.raises(ValidationError, match=_MESSAGE):
            build()
    else:
        assert build().code.templates_compile_time is None


def test_model_spec_without_templates_needs_cppdefs_settings() -> None:
    """Without compile-time templates, ``model_settings`` must hold ``cppdefs``."""
    with pytest.raises(ValidationError, match="cppdefs"):
        ModelSpec(name="new", code=_model_code("0.17.0"), model_settings={})


def test_model_spec_without_templates_loads_with_cppdefs_settings() -> None:
    """A 0.17.0 ModelSpec with a ``cppdefs`` section and no templates loads."""
    spec = ModelSpec(
        name="new", code=_model_code("0.17.0"), model_settings={"cppdefs": {}}
    )
    assert spec.code.templates_compile_time is None


def test_model_spec_file_check_skips_absent_stage() -> None:
    """Only run-time templates, pointing at the real bundled files, load."""
    assert (_TEMPLATES_DIR / "run-time" / "marbl_in").exists()
    spec = ModelSpec(
        name="new", code=_model_code("0.17.0"), model_settings={"cppdefs": {}}
    )
    assert spec.code.templates_run_time.files == ["marbl_in"]


# ---------------------------------------------------------------------------
# roms_pin_reads_cppdefs_opt and the resolver
# ---------------------------------------------------------------------------


@pytest.mark.parametrize(
    ("ref", "application", "expected"),
    [
        (None, _CPU, None),
        ("", _CPU, None),
        (_HASH, _CPU, None),
        ("0.16.0", _CPU, True),
        ("v0.2.0", _CPU, True),
        ("0.17.0", _CPU, False),
        ("0.18.0", _CPU, False),
        ("main", _CPU, False),
        (_HASH, _GPU, None),
        ("v0.1.3-beta", _GPU, True),
        ("0.2.0", _GPU, False),
        ("main", _GPU, False),
    ],
)
def test_roms_pin_reads_cppdefs_opt(
    ref: str | None, application: str, expected: bool | None
) -> None:
    """A tag answers for its release of the application's codebase and a branch for
    the newest; a hash cannot tell.
    """
    assert roms_pin_reads_cppdefs_opt(ref, application) is expected


def _resolve(
    model: str | Path = "roms-marbl-0.17-default", **over: Any
) -> ForgeBlueprint:
    """Resolve ``model`` (a bundled spec name or a spec file) on a tiny grid."""
    model_path = model if isinstance(model, Path) else _MODEL_SPECS / f"{model}.yaml"
    kw: dict[str, Any] = dict(
        model_path=model_path,
        grid_name="test-tiny",
        grid_kwargs=dict(
            nx=8,
            ny=8,
            size_x=500,
            size_y=500,
            center_lon=0,
            center_lat=55,
            rot=10,
            N=3,
            theta_s=5.0,
            theta_b=2.0,
            hc=250.0,
        ),
        open_boundaries={"south": False, "east": True, "north": True, "west": False},
        partitioning={"n_procs_x": 2, "n_procs_y": 2},
        start_date=datetime(2012, 1, 1),
        end_date=datetime(2012, 1, 2),
        description="optional compile-time templates",
        dt=7200,
        forcing_inputs=default_catalog.forcing_data("glorys-era5-unified"),
        output_settings=default_catalog.output_data("standard"),
    )
    kw.update(over)
    return build_forge_blueprint(**kw)


def test_bundled_spec_keeps_templates_for_older_overrides() -> None:
    """The bundled 0.17 spec keeps its compile-time templates."""
    model = "roms-marbl-0.17-default"
    spec = load_models_yaml(_MODEL_SPECS / f"{model}.yaml", model)
    assert spec.code.templates_compile_time is not None


@pytest.mark.parametrize(
    ("model", "roms_ref"),
    [
        ("roms-marbl-0.17-default", None),
        ("roms-marbl-0.17-default", "main"),
        ("roms-marbl-0.16-default", "0.17.0"),
    ],
)
def test_resolver_leaves_templates_out_where_no_cppdefs_opt_is_read(
    model: str, roms_ref: str | None
) -> None:
    """A pin that reads no ``cppdefs.opt`` (0.17.0, or a branch such as ``main``)
    gets none.
    """
    assert _resolve(model, roms_ref=roms_ref).code.templates_compile_time is None


@pytest.mark.parametrize(
    ("model", "roms_ref"),
    [
        ("roms-marbl-0.17-default", "0.16.0"),
        ("roms-marbl-0.16-default", None),
        ("roms-marbl-0.17-default", _HASH),
    ],
)
def test_resolver_keeps_templates_where_cppdefs_opt_may_be_read(
    model: str, roms_ref: str | None
) -> None:
    """An older release, or a hash not yet resolved, keeps the spec's templates."""
    code = _resolve(model, roms_ref=roms_ref).code
    assert code.templates_compile_time is not None
    assert code.templates_compile_time.files == ["cppdefs.opt.j2"]


def _spec_without_templates(tmp_path: Path) -> Path:
    """A copy of the bundled 0.17 spec without compile-time templates."""
    data = yaml.safe_load((_MODEL_SPECS / "roms-marbl-0.17-default.yaml").read_text())
    del data["code"]["templates_compile_time"]
    path = tmp_path / "no-compile-time.yaml"
    path.write_text(yaml.safe_dump(data, sort_keys=False))
    return path


def test_resolver_refuses_an_older_override_on_a_spec_without_templates(
    tmp_path: Path,
) -> None:
    """A spec without templates resolves on 0.17.0 and is refused on 0.16.0."""
    path = _spec_without_templates(tmp_path)
    assert _resolve(path).code.templates_compile_time is None
    with pytest.raises(ValidationError, match=_MESSAGE):
        _resolve(path, roms_ref="0.16.0")
