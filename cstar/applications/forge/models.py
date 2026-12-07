"""
Pydantic models for the ModelSpec catalog format.

A ModelSpec is a single YAML file (``specs/ModelSpec/<name>.yaml`` in a catalog) with
two top-level sections:
``code`` (roms/marbl/pio source pins + template refs) and ``model_settings``
(flat, mirrors ``ForgeBlueprint.model_settings`` 1:1). It intentionally holds
nothing a Domain/Forcing/Output spec already provides -- no grid/initial-
conditions/forcing source selection (a ForcingSpec's job) and no output-control
sections (an OutputSpec's job). Both must always be explicitly selected; there
is no more "model default" fallback embedded here.

The forcing/IC item models (``SurfaceForcingItem``, ``BoundaryForcing``, etc.)
are defined once in ``cstar.applications.forge.blueprint`` and re-exported here
(single source of truth -- see ``docs/roms-tools-contributor-guide.md`` and
``test_roms_tools_coverage.py::test_forge_item_models_are_single_sourced``) for
callers that import them from ``cstar.applications.forge.models``.
"""

from __future__ import annotations

from typing import TYPE_CHECKING, Any

import yaml
from pydantic import BaseModel, ConfigDict, Field, model_validator

from cstar.applications.forge.blueprint import (
    CDR_MODES,
    DEFAULT_EMITTED_APPLICATION,
    BgcSourceItem,
    BoundaryForcing,
    CdrSpec,
    CodeRepo,
    EmittedApplication,
    RiverForcingItem,
    SourceSpec,
    SurfaceBlend,
    SurfaceBlendFallback,
    SurfaceForcingItem,
    TidalForcingItem,
    TopographySource,
    UserProvidedFile,
    compile_time_templates_problem,
)
from cstar.applications.forge.blueprint import (
    InitialConditions as InitialConditionsInput,
)
from cstar.applications.forge.blueprint import (
    OpenBoundaries as OpenBoundaries,
)
from cstar.applications.forge.namelist_model import BgcMode
from cstar.applications.forge.templates import bundled_template_dir

if TYPE_CHECKING:
    from pathlib import Path

__all__ = [
    "CDR_MODES",
    "BgcMode",
    "BgcSourceItem",
    "BoundaryForcing",
    "CdrSpec",
    "InitialConditionsInput",
    "ModelCode",
    "ModelSpec",
    "ModelTemplates",
    "OpenBoundaries",
    "RiverForcingItem",
    "SourceSpec",
    "SurfaceBlend",
    "SurfaceBlendFallback",
    "SurfaceForcingItem",
    "TidalForcingItem",
    "TopographySource",
    "UserProvidedFile",
    "load_models_yaml",
]


class ModelTemplates(BaseModel):
    """A ModelSpec's compile/run-time template file references.

    Deliberately has no ``location``: that's filled in later from the resolver's
    ``templates_repo`` default (or a CLI override), since a ModelSpec doesn't pin
    which fork/mirror of the forge repo serves its templates.
    """

    model_config = ConfigDict(extra="forbid")

    directory: str
    files: list[str] = Field(default_factory=list)
    # sha256 hex digest of each of ``files``, *as they exist at the ModelSpec's own
    # ``templates_commit`` pin* -- authored by hand (not computed from the bundled
    # copy, which may be a newer commit -- see ModelSpec/roms-marbl-0.8-default.yaml for
    # the regeneration recipe), keyed by filename. ``resolve.py``'s ``_build_code``
    # copies this straight into ``TemplateRepo.file_hashes``: the executor's local
    # fast path only fires when the bundled copy matches these hashes exactly, so a
    # ModelSpec pinned at an older commit than the bundled templates correctly
    # falls back to fetching (and verifying against) the real pinned commit instead
    # of silently substituting newer bundled content. Empty (the default) for a
    # ModelSpec that hasn't authored hashes yet -- the executor then skips
    # verification entirely, today's (pre-hash) behaviour.
    file_hashes: dict[str, str] = Field(default_factory=dict)


class ModelCode(BaseModel):
    """Code repositories for a ModelSpec: source pins + template refs.

    Mirrors ``forge.forge_blueprint.Code`` (roms/marbl/pio/templates_compile_time/
    templates_run_time), but with the lighter ``ModelTemplates`` shape for the
    template refs, since a ModelSpec only ever authors directory+files, never a
    resolved ``location`` (that comes from the resolver's ``templates_repo``).
    """

    model_config = ConfigDict(extra="forbid")

    roms: CodeRepo
    marbl: CodeRepo | None = None
    pio: CodeRepo | None = None
    templates_commit: str | None = None
    templates_compile_time: ModelTemplates | None = None
    """May be left out when the pinned code reads no ``cppdefs.opt`` (ucla-roms
    0.17.0 and later, roms-marbl-gpu 0.2.0 and later); kept, it serves a
    ``roms_ref`` override onto an older release. ``ModelSpec`` checks it against
    the pin (see
    :func:`~cstar.applications.forge.blueprint.roms_pin_reads_cppdefs_opt`)."""
    templates_run_time: ModelTemplates


class ModelSpec(BaseModel):
    """Description of an ocean model configuration (e.g., ROMS/MARBL).

    Parameters
    ----------
    name : str
        Logical name of the model (e.g., "roms-marbl-0.17-default").
    description : str, optional
        Human-readable one-liner for catalogs/wizard display.
    application : EmittedApplication
        The C-Star application a run of this model uses: ``"ucla_roms"``, or
        ``"ucla_roms_gpu"`` (roms-marbl-gpu; experimental).
    code : ModelCode
        Code repository refs (roms/marbl/pio) + template refs.
    bgc_mode : BgcMode
        Per-run BGC build mode: ``"marbl"``, ``"none"`` (physics only) or
        ``"cdr_lite"`` (ucla-roms' dedicated CDR-lite tracers, no MARBL).
        Prepopulates the wizard's BGC dropdown; the resolver uses it to derive
        ``model_settings.cppdefs.marbl``/``cdr_lite`` (and gate
        ``nhy_forcing``/``nox_forcing``) and to decide whether ``code.marbl`` is
        populated. Not part of ``model_settings`` -- it's a build mode, not a
        namelist section.
    use_pio : bool
        Per-run ParallelIO (PIO) build toggle. Prepopulates the wizard's PIO
        checkbox; the resolver uses it to derive ``model_settings.cppdefs.use_pio``
        and to decide whether ``code.pio`` is populated (raising if PIO is
        requested but the model has no ``code.pio`` pin). Not part of
        ``model_settings`` -- it's a build mode, not a namelist section.
    archived : bool
        Hide this spec from the wizard's model dropdown (it stays loadable, and
        blueprints that compose it by name keep working). For specs pinned to
        superseded ucla-roms releases.
    model_settings : dict[str, Any]
        Flat model-specific physics/numerics defaults, mirroring
        ``ForgeBlueprint.model_settings`` 1:1. Contains nothing a Domain/Forcing/
        Output spec already provides.
    """

    model_config = ConfigDict(extra="forbid")

    name: str
    description: str | None = None
    application: EmittedApplication = Field(default=DEFAULT_EMITTED_APPLICATION)
    code: ModelCode
    bgc_mode: BgcMode = "marbl"
    use_pio: bool = False
    archived: bool = Field(default=False)
    model_settings: dict[str, Any] = Field(default_factory=dict)

    @model_validator(mode="after")
    def _require_compile_time_templates(self) -> ModelSpec:
        """``code.templates_compile_time`` is present where the pinned code reads
        ``cppdefs.opt``; the pin names a release of the codebase ``application``
        builds.
        """
        roms = self.code.roms
        if problem := compile_time_templates_problem(
            self.code.templates_compile_time,
            roms.commit or roms.branch,
            self.application,
        ):
            raise ValueError(problem)
        return self

    @model_validator(mode="after")
    def _validate_settings_templates_cross_ref(self) -> ModelSpec:
        """Cross-validate that compile-time template files have corresponding
        model_settings keys.

        Only files ending with ``.j2`` in ``code.templates_compile_time.files``
        are validated. Each ``.j2`` template file should have a corresponding
        top-level key in ``model_settings`` (e.g. ``cppdefs.opt.j2`` -> ``"cppdefs"``).

        Without compile-time templates (a ucla-roms release without
        ``cppdefs.opt``), ``model_settings`` still needs ``cppdefs``: Forge writes
        those settings into the namelist there, where a key left out is off.
        """
        if self.code.templates_compile_time is None:
            if "cppdefs" not in self.model_settings:
                raise ValueError(
                    "model_settings has no cppdefs section: without "
                    "code.templates_compile_time, Forge writes its cppdefs "
                    "settings into the namelist, where a key left out is off. "
                    f"Available keys: {sorted(self.model_settings.keys())}"
                )
            return self
        template_files = self.code.templates_compile_time.files or []
        template_base_names: set[str] = set()
        for f in template_files:
            if not f.endswith(".j2"):
                continue
            base_name = f[: -len(".j2")]
            section_name = base_name.split(".")[0] if "." in base_name else base_name
            template_base_names.add(section_name)

        missing_keys = template_base_names - set(self.model_settings.keys())
        if missing_keys:
            raise ValueError(
                f"Template files with sections {sorted(missing_keys)} do not have "
                f"corresponding keys in model_settings. Available keys: "
                f"{sorted(self.model_settings.keys())}"
            )
        return self

    @model_validator(mode="after")
    def _validate_template_files_exist(self) -> ModelSpec:
        """Best-effort: check that template files exist in C-Star's own bundled
        forge templates (``cstar/additional_files/templates/forge``), via the
        single ``directory`` mapping in ``cstar.applications.forge.templates.
        bundled_template_dir`` (also used by ``resolve.py`` and ``executor.py``).
        Silently skipped if the bundled directory doesn't exist for this stage
        (e.g. an installed-package-only environment) -- this is a
        development-time nicety, not a runtime requirement.
        """
        for stage_name, stage in (
            ("compile_time", self.code.templates_compile_time),
            ("run_time", self.code.templates_run_time),
        ):
            if stage is None:
                continue
            template_dir = bundled_template_dir(stage.directory)
            if template_dir is None:
                continue
            missing = [f for f in stage.files if not (template_dir / f).exists()]
            if missing:
                raise FileNotFoundError(
                    f"{stage_name} template files listed in model spec do not "
                    f"exist in {template_dir}:\n"
                    f"  Missing files: {sorted(missing)}\n"
                    f"  Available files: "
                    f"{sorted(p.name for p in template_dir.iterdir() if p.is_file())}"
                )
        return self


def read_model_spec(
    data: dict[str, Any], model_name: str, where: Path | str
) -> dict[str, Any]:
    """Return a ModelSpec file's block at the current schema, without ``schema_version``.

    A file with top-level ``code``/``model_settings`` is the block itself. Any
    other file is a multi-model file: the block is ``data[model_name]``, or the
    only value of a one-key file.

    Parameters
    ----------
    data : dict[str, Any]
        The parsed ModelSpec file.
    model_name : str
        The model's name: the multi-model block key, or the catalog entry name.
    where : Path | str
        The file the content came from, for messages.

    Returns
    -------
    dict[str, Any]

    Raises
    ------
    KeyError
        If the file is a multi-model file without a `model_name` block.
    """
    # Deferred, as cstar.catalog is not otherwise needed to read a ModelSpec.
    from cstar.catalog.spec_schema import read_spec

    block = data
    if not {"code", "model_settings"}.intersection(data):
        if model_name in data:
            block = data[model_name]
        elif len(data) == 1:
            block = next(iter(data.values()))
        else:
            raise KeyError(
                f"Model '{model_name}' not found in models YAML file: {where}"
            )
    return read_spec("ModelSpec", block, where)


def load_models_yaml(path: Path, model_name: str) -> ModelSpec:
    """Load a ModelSpec from its YAML file.

    Parameters
    ----------
    path : Path
        Path to the ModelSpec file.
    model_name : str
        Name of the model (used as ``ModelSpec.name``; either the multi-model
        block key, or -- for a single-model file -- the catalog entry name,
        the file's stem).

    Returns
    -------
    ModelSpec

    Raises
    ------
    KeyError
        If the requested model is not present in a multi-model YAML file.
    ValueError
        If a key is not a ModelSpec key, or a required field is missing.
    """
    with path.open() as f:
        data = yaml.safe_load(f) or {}

    content = read_model_spec(data, model_name, path)
    # YAML parses a commit hash of digits as an int.
    for repo in (content.get("code") or {}).values():
        if isinstance(repo, dict) and repo.get("commit") is not None:
            repo["commit"] = str(repo["commit"])
    if content.get("model_settings") is None:
        content.pop("model_settings", None)
    return ModelSpec.model_validate({**content, "name": model_name})
