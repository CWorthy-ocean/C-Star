"""Tests for the wizard's Workplan page (cstar.wizard.workplan_builder)."""

from __future__ import annotations

import pytest

pytest.importorskip("ipywidgets")

import re
import shutil
from datetime import UTC, datetime, timedelta
from pathlib import Path
from typing import Any, Literal
from uuid import uuid4

import yaml

from cstar.applications.forge.blueprint import ForgeBlueprint
from cstar.applications.ucla_roms.transforms import (
    CarbonateSensitivityDirective,
    ContinuanceDirective,
    NestingDirective,
)
from cstar.execution.file_system import StateDirectoryManager
from cstar.orchestration.index import RunIndex, run_uri
from cstar.orchestration.manifest import (
    Attempt,
    RunManifest,
    StepEntry,
    StepRecord,
    write_run_manifest,
    write_step_record,
)
from cstar.orchestration.models import (
    BLUEPRINT_METADATA_FIELDS,
    BlueprintIdentity,
    Step,
    Workplan,
)
from cstar.orchestration.serialization import deserialize, serialize
from cstar.orchestration.tracking import KEY_RUN_UUID, TrackingRepository, WorkplanRun
from cstar.wizard import workplan_builder as wb
from cstar.wizard.app import ForgeBlueprintWizardApp
from cstar.wizard.review_card import WIZARD_TOOL
from cstar.wizard.ui import components, labels
from cstar.wizard.workplan_builder import WorkplanBuilderPage, _StepPane

_BP_TEMPLATE = (
    Path(wb.__file__).parents[1]
    / "additional_files"
    / "templates"
    / "bp"
    / "ucla_roms"
    / "blueprint.3.3.0.yaml"
)
_FORGE_BP = "wio-toy-simple"


@pytest.fixture(scope="module")
def bp_app(tmp_path_factory: pytest.TempPathFactory) -> ForgeBlueprintWizardApp:
    """A Blueprint page over a throwaway writable catalog (construction takes seconds)."""
    return ForgeBlueprintWizardApp(str(tmp_path_factory.mktemp("catalog")))


@pytest.fixture(autouse=True)
def _no_live_system(monkeypatch: pytest.MonkeyPatch) -> None:
    """Make the page independent of the machine the tests run on."""
    monkeypatch.setattr(wb, "live_system_name", lambda: "")


@pytest.fixture
def page(
    bp_app: ForgeBlueprintWizardApp,
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
) -> WorkplanBuilderPage:
    """A fresh Workplan page per test, so no state leaks between tests.

    Without a writable catalog the page saves to the current directory, so
    each test runs from its ``tmp_path``: such a save lands there, not in the
    checkout.
    """
    monkeypatch.chdir(tmp_path)
    return WorkplanBuilderPage(bp_app)


@pytest.fixture
def roms_bp(tmp_path: Path) -> Path:
    """A readable ucla_roms blueprint (128 CPUs, 2020-01-01 start, ucla-roms ``main``)."""
    path = tmp_path / "roms.yaml"
    shutil.copy(_BP_TEMPLATE, path)
    return path


def _find_card(root, key):
    if getattr(root, "forge_key", None) == key:
        return root
    for c in getattr(root, "children", []):
        found = _find_card(c, key)
        if found is not None:
            return found
    return None


def _forge_keys(root) -> set[str]:
    keys: set[str] = set()
    if (key := getattr(root, "forge_key", None)) is not None:
        keys.add(key)
    for c in getattr(root, "children", []):
        keys |= _forge_keys(c)
    return keys


def _values(widget) -> list:
    """The option values of a selection widget."""
    return [o[1] if isinstance(o, tuple) else o for o in widget.options]


def _texts(widget) -> str:
    """The HTML values of ``widget`` and everything under it, joined."""
    parts = [widget.value] if isinstance(getattr(widget, "value", None), str) else []
    parts += [_texts(c) for c in getattr(widget, "children", ())]
    return " ".join(parts)


def _name_page(page: WorkplanBuilderPage, name: str = "demo") -> None:
    page.name.value = name
    page.description.value = f"{name} description"


def _path_step(pane: _StepPane, name: str, path: Path) -> None:
    pane.name.value = name
    pane.source.value = wb.SOURCE_PATH
    pane.path.value = str(path)


# ---------------------------------------------------------------------------
# structure and labels
# ---------------------------------------------------------------------------
def test_page_builds_with_every_card(page):
    root = page.widget
    assert {"forge-app", "forge-workplan"} <= set(root._dom_classes)
    for key in ("start", "workplan", "compute", "steps", "recipes", "review"):
        assert _find_card(root, key) is not None, key
    assert page.blueprint_app is not None


def test_glossary_loads_and_covers_the_tree(page):
    glossary = labels.glossary(wb.PAGE)
    assert glossary["sections"] and glossary["fields"]
    keys = _forge_keys(page.widget)
    cards = {k for k in keys if k in labels.known_sections(wb.PAGE)}
    assert {"start", "workplan", "compute", "steps", "recipes", "review"} <= cards
    unknown = keys - labels.known_keys(wb.PAGE) - labels.known_sections(wb.PAGE)
    assert not unknown, f"field rows without a glossary entry: {sorted(unknown)}"


def test_every_bare_field_key_is_a_page_attribute(page):
    bare = [k for k in labels.known_keys(wb.PAGE) if "." not in k]
    assert bare
    for key in bare:
        assert hasattr(page, key), f"WorkplanBuilderPage has no attribute {key!r}"


def test_every_step_field_key_is_a_pane_attribute(page):
    keys = [
        k.split(".", 1)[1] for k in labels.known_keys(wb.PAGE) if k.startswith("step.")
    ]
    assert keys
    pane = page.panes[0]
    for key in keys:
        assert hasattr(pane, key), f"_StepPane has no attribute {key!r}"


def test_button_captions_come_from_the_glossary(page):
    assert page.add_step_btn.description == "Add step"
    assert "buttons.add_step" in labels.known_keys(wb.PAGE)


# ---------------------------------------------------------------------------
# gathering
# ---------------------------------------------------------------------------
def test_two_steps_gather_and_round_trip(page, roms_bp, tmp_path):
    _name_page(page)
    _path_step(page.panes[0], "first", roms_bp)
    second = page.add_step("second")
    _path_step(second, "second", roms_bp)
    second.depends_on.value = ("first",)
    second.end_date.value = "2020-02-01"

    assert page.problems == []
    draft = page.draft
    assert draft is not None
    assert [s.name for s in draft.steps] == ["first", "second"]
    assert draft.steps[1].depends_on == ["first"]
    assert draft.steps[1].blueprint_overrides["runtime_params"]["end_date"].month == 2

    out = tmp_path / "out.yaml"
    serialize(out, draft)
    assert deserialize(out, Workplan).model_dump() == draft.model_dump()
    assert wb.yaml_text(draft).startswith(
        f"# yaml-language-server: $schema={wb.WORKPLAN_SCHEMA_REF}\n"
    )


def test_pane_prefills_cpus_and_shows_the_blueprint_window(page, roms_bp):
    pane = page.panes[0]
    _path_step(pane, "run", roms_bp)
    assert pane.num_cpus.value == 128
    assert pane.application.value == "ucla_roms"
    assert pane.application.disabled  # derived from the file
    assert "2020-01-01" in pane.start_note.value
    assert "start_date" not in str(pane.gather().blueprint_overrides)


def test_invalid_draft_lists_problems(page):
    assert page.draft is None
    assert any("description" in p for p in page.problems)
    pane = page.panes[0]
    pane.name.value = "a"
    pane.source.value = wb.SOURCE_PATH
    pane.path.value = ""
    assert any("choose a blueprint" in p for p in page.problems)
    assert "problem" in pane.status.value


def test_namelist_override_row_is_typed_and_lossless(page, roms_bp):
    _name_page(page)
    pane = page.panes[0]
    _path_step(pane, "run", roms_bp)
    row = pane._add_row()
    row.section.value = "time_stepping"
    row.field.value = "dt"
    row.holder.children[0].value = 90.0
    assert page.draft is not None
    assert page.draft.steps[0].blueprint_overrides["namelist_overrides"] == {
        "time_stepping": {"dt": 90.0}
    }
    # required namelist fields (no default) build widgets without error
    row.field.value = "ntimes"
    assert row.value() == ("time_stepping", "ntimes", 0)


def test_raw_overrides_merge_last_and_must_be_a_mapping(page, roms_bp):
    _name_page(page)
    pane = page.panes[0]
    _path_step(pane, "run", roms_bp)
    pane.raw_overrides.value = "partitioning:\n  n_cores: 4\n"
    assert page.draft.steps[0].blueprint_overrides == {"partitioning": {"n_cores": 4}}
    pane.raw_overrides.value = "- not a mapping"
    assert page.draft is None
    assert any("YAML mapping" in p for p in page.problems)


def test_directives_continue_from_step_path_and_nest_from(page, roms_bp, tmp_path):
    _name_page(page)
    _path_step(page.panes[0], "a", roms_bp)
    b = page.add_step("b")
    _path_step(b, "b", roms_bp)
    b.cont_kind.value = "step"
    b.cont_step.value = "a"
    b.cont_timestamp.value = "2020-01-15"
    b.nest_kind.value = "path"
    b._add_nest_row("path", "/data/one")
    b._add_nest_row("path", "/data/two")
    step = page.draft.steps[1]
    assert step.directives["continue-from"] == {
        "step": "a",
        "timestamp": "2020-01-15 00:00:00",
    }
    assert step.directives["nest-from"] == {"path": "/data/one;/data/two"}
    assert step.depends_on == ["a"]  # implied by the directive, added for you
    assert "a" in b.locked_deps.value


@pytest.mark.parametrize("kind", ["step", "path"])
def test_add_source_buttons_add_a_row_of_the_chosen_kind(page, roms_bp, kind):
    _name_page(page)
    pane = page.panes[0]
    _path_step(pane, "a", roms_bp)
    pane.nest_kind.value = pane.cs_kind.value = kind
    pane.add_nest_btn.click()
    pane.add_cs_btn.click()
    assert [r.kind for r in pane.nest_rows] == [kind]
    assert [r.kind for r in pane.cs_rows] == [kind]


def test_carbonate_sensitivity_from_gathers_steps_joined_with_semicolons(page, roms_bp):
    _name_page(page)
    _path_step(page.panes[0], "a", roms_bp)
    _path_step(page.add_step("b"), "b", roms_bp)
    c = page.add_step("c")
    _path_step(c, "c", roms_bp)
    c.cs_kind.value = "step"
    c._add_cs_row("step", "a")
    c._add_cs_row("step", "b")
    step = page.draft.steps[2]
    assert step.directives == {"carbonate-sensitivity-from": {"step": "a;b"}}
    assert step.depends_on == ["a", "b"]  # implied by the directive, added for you


def test_carbonate_sensitivity_from_gathers_paths_and_skips_blank_rows(page, roms_bp):
    _name_page(page)
    pane = page.panes[0]
    _path_step(pane, "run", roms_bp)
    pane.cs_kind.value = "path"
    pane._add_cs_row("path", " /data/one ")
    pane._add_cs_row("path", "")
    pane._add_cs_row("path", "/data/two")
    step = page.draft.steps[0]
    assert step.directives == {
        "carbonate-sensitivity-from": {"path": "/data/one;/data/two"}
    }
    assert step.depends_on == []


def test_carbonate_sensitivity_from_needs_a_source_once_a_kind_is_chosen(page, roms_bp):
    _name_page(page)
    pane = page.panes[0]
    _path_step(pane, "run", roms_bp)
    pane.cs_kind.value = "path"
    pane._add_cs_row("path", "   ")
    assert page.draft is None
    assert any(
        "add at least one carbonate sensitivity source" in p for p in page.problems
    )
    pane.cs_kind.value = "none"  # clearing the kind drops the directive
    assert page.draft.steps[0].directives == {}


def test_carbonate_sensitivity_from_round_trips_through_a_saved_file(
    page, roms_bp, tmp_path
):
    _name_page(page)
    _path_step(page.panes[0], "a", roms_bp)
    _path_step(page.add_step("b"), "b", roms_bp)
    by_step = page.add_step("by-step")
    _path_step(by_step, "by-step", roms_bp)
    by_step.cs_kind.value = "step"
    by_step._add_cs_row("step", "a")
    by_step._add_cs_row("step", "b")
    by_path = page.add_step("by-path")
    _path_step(by_path, "by-path", roms_bp)
    by_path.nest_kind.value = by_path.cs_kind.value = "path"
    by_path._add_nest_row("path", "/data/bry")
    by_path._add_cs_row("path", "/data/one")
    by_path._add_cs_row("path", "/data/two")
    drafted = page.draft
    assert drafted is not None
    out = tmp_path / "wp.yaml"
    serialize(out, drafted)

    page._load_from_path(str(out))

    panes = {p.name.value: p for p in page.panes}
    assert panes["by-step"].cs_kind.value == "step"
    assert [r.widget.value for r in panes["by-step"].cs_rows] == ["a", "b"]
    assert panes["by-path"].cs_kind.value == "path"
    assert [r.widget.value for r in panes["by-path"].cs_rows] == [
        "/data/one",
        "/data/two",
    ]
    assert [r.widget.value for r in panes["by-path"].nest_rows] == ["/data/bry"]
    assert panes["a"].cs_kind.value == "none" and panes["a"].cs_rows == []
    assert page.problems == []
    assert page.draft.model_dump() == drafted.model_dump()


def test_nest_from_child_name_round_trips(page, roms_bp, tmp_path):
    _name_page(page)
    pane = page.panes[0]
    _path_step(pane, "a", roms_bp)
    pane.nest_kind.value = "path"
    pane._add_nest_row("path", "/data/bry")
    assert page.draft.steps[0].directives["nest-from"] == {"path": "/data/bry"}

    pane.nest_child_name.value = "monterey"
    drafted = page.draft
    assert drafted.steps[0].directives["nest-from"] == {
        "path": "/data/bry",
        "child_name": "monterey",
    }
    out = tmp_path / "wp.yaml"
    serialize(out, drafted)

    page._load_from_path(str(out))

    (loaded,) = page.panes
    assert loaded.nest_child_name.value == "monterey"
    assert [r.widget.value for r in loaded.nest_rows] == ["/data/bry"]
    assert page.draft.model_dump() == drafted.model_dump()


def test_nest_from_child_name_problem_shows_as_you_type(page, roms_bp):
    _name_page(page)
    pane = page.panes[0]
    _path_step(pane, "a", roms_bp)
    pane.nest_kind.value = "path"
    pane._add_nest_row("path", "/data/bry")

    pane.nest_child_name.value = "salish_sea"

    assert "salish_sea" in pane.nest_child_status.value
    assert page.draft is None

    pane.nest_child_name.value = "salish-sea"

    assert pane.nest_child_status.value == ""
    assert page.draft is not None


@pytest.mark.parametrize(
    "config",
    [
        {"step": "a", "path": "/data/one"},  # the two sources are exclusive
        {"step": "a", "extra": 1},  # a key the directive does not take
        {},
        "a",
    ],
)
def test_malformed_carbonate_sensitivity_from_is_kept_as_written(page, roms_bp, config):
    pane = page.panes[0]
    step = Step(
        name="run",
        application="roms_marbl",
        blueprint=str(roms_bp),
        directives={"carbonate-sensitivity-from": config},
    )
    pane._populate_directives(step)
    assert pane.cs_kind.value == "none" and pane.cs_rows == []
    assert pane._passthrough_directives == {"carbonate-sensitivity-from": config}
    assert "Kept as written" in pane.directive_note.value
    assert "carbonate-sensitivity-from" in pane.directive_note.value
    assert pane._gather_directives() == {"carbonate-sensitivity-from": config}


def test_carbonate_sensitivity_from_follows_step_renames(page, roms_bp):
    _name_page(page)
    a = page.panes[0]
    _path_step(a, "a", roms_bp)
    b = page.add_step("b")
    _path_step(b, "b", roms_bp)
    b.cs_kind.value = "step"
    b._add_cs_row("step", "a")
    c = page.add_step("c")
    _path_step(c, "c", roms_bp)
    c.cs_kind.value = "path"
    c._add_cs_row("path", "{{output_dir: a}}")

    a.name.value = "z"

    steps = {s.name: s for s in page.draft.steps}
    assert b.cs_rows[0].widget.value == "z"
    assert steps["b"].directives == {"carbonate-sensitivity-from": {"step": "z"}}
    assert steps["b"].depends_on == ["z"]
    assert steps["c"].directives == {
        "carbonate-sensitivity-from": {"path": "{{output_dir: z}}"}
    }
    assert steps["c"].depends_on == ["z"]


def test_carbonate_sensitivity_from_follows_run_alias_renames(page, roms_bp):
    _name_page(page)
    pane = page.panes[0]
    _path_step(pane, "run", roms_bp)
    page._add_run()
    row = page.run_rows[0]
    row.alias.value = "ini"
    row.run_id.value = "{{ini_run}}"
    row.steps.value = "create-ic"
    pane.cs_kind.value = "step"
    pane._add_cs_row("step", "create-ic@ini")
    assert page.draft.steps[0].directives == {
        "carbonate-sensitivity-from": {"step": "create-ic@ini"}
    }

    row.alias.value = "spin"

    assert page.draft.steps[0].directives == {
        "carbonate-sensitivity-from": {"step": "create-ic@spin"}
    }
    assert page.draft.steps[0].depends_on == ["create-ic@spin"]


def test_directive_blocks_show_only_for_the_directives_an_application_declares(
    page, roms_bp, monkeypatch
):
    pane = page.panes[0]
    _path_step(pane, "run", roms_bp)
    pane.nest_kind.value = pane.cs_kind.value = "step"
    assert pane._directives_section.layout.display != "none"
    for widget in (
        pane.cont_kind,
        pane.nest_kind,
        pane.nest_box,
        pane.add_nest_btn,
        pane.cs_kind,
        pane.cs_box,
        pane.add_cs_btn,
    ):
        assert widget.layout.display != "none"

    # an application declaring only the older directives never offers the new one
    monkeypatch.setattr(
        _StepPane,
        "_app_directives",
        staticmethod(lambda app: (ContinuanceDirective, NestingDirective)),
    )
    pane._changed()
    assert pane._directives_section.layout.display != "none"
    assert pane.nest_kind.layout.display != "none"
    for widget in (pane.cs_kind, pane.cs_box, pane.add_cs_btn):
        assert widget.layout.display == "none"

    monkeypatch.setattr(
        _StepPane,
        "_app_directives",
        staticmethod(lambda app: (CarbonateSensitivityDirective,)),
    )
    pane._changed()
    assert pane._directives_section.layout.display != "none"
    assert pane.cs_kind.layout.display != "none"
    for widget in (pane.cont_kind, pane.nest_kind, pane.nest_box, pane.add_nest_btn):
        assert widget.layout.display == "none"


def test_restart_picker_lists_the_restarts_at_a_path(page, roms_bp, tmp_path):
    out = tmp_path / "out"
    out.mkdir()
    (out / "ocean_rst.20200115000000.nc").write_bytes(b"")
    (out / "ocean_rst.20200201000000.nc").write_bytes(b"")
    _name_page(page)
    pane = page.panes[0]
    _path_step(pane, "run", roms_bp)
    pane.cont_kind.value = "path"
    pane.cont_path.value = str(out)
    assert _values(pane.cont_pick) == [
        "",
        "2020-01-15 00:00:00",
        "2020-02-01 00:00:00",
    ]
    assert pane.cont_pick.layout.display != "none"
    pane.cont_pick.value = "2020-02-01 00:00:00"
    cont = page.draft.steps[0].directives["continue-from"]
    assert cont == {"path": str(out), "timestamp": "2020-02-01 00:00:00"}


def test_renaming_a_step_follows_references(page, roms_bp):
    _name_page(page)
    _path_step(page.panes[0], "a", roms_bp)
    b = page.add_step("b")
    _path_step(b, "b", roms_bp)
    b.depends_on.value = ("a",)
    page.panes[0].name.value = "alpha"
    assert page.draft.steps[1].depends_on == ["alpha"]


def test_step_buttons_reorder_duplicate_and_delete(page, roms_bp):
    _name_page(page)
    _path_step(page.panes[0], "a", roms_bp)
    b = page.add_step("b")
    _path_step(b, "b", roms_bp)
    page._move(b, -1)
    assert [s.name for s in page.draft.steps] == ["b", "a"]
    page._duplicate(b)
    assert [p.name.value for p in page.panes] == ["b", "b-copy", "a"]
    page._delete(page.panes[1])
    assert [p.name.value for p in page.panes] == ["b", "a"]


# ---------------------------------------------------------------------------
# blueprint sources
# ---------------------------------------------------------------------------
def test_deferred_step_is_prefilled_from_the_forge_hook(page):
    _name_page(page)
    producer = page.panes[0]
    producer.name.value = "forge"
    producer.source.value = wb.SOURCE_CATALOG_FORGE
    producer.catalog_forge.value = _FORGE_BP
    assert producer.application.value == "forge"

    run = page.add_step("run")
    run.source.value = wb.SOURCE_DEFERRED
    run.producer.value = "forge"
    assert run.filename.value == f"B_{_FORGE_BP}.yaml"
    assert run.num_cpus.value == 10
    assert run.application.value == "ucla_roms"
    step = page.draft.steps[1]
    assert step.is_deferred
    assert step.blueprint_path.filename == f"B_{_FORGE_BP}.yaml"
    assert step.depends_on == ["forge"]
    assert step.compute_overrides == {"scheduler": {"num_cpus": 10}}


def test_deferred_step_without_cpus_is_flagged(page):
    _name_page(page)
    run = page.panes[0]
    run.name.value = "run"
    run.source.value = wb.SOURCE_DEFERRED
    other = page.add_step("other")
    other.name.value = "other"
    run.producer.value = "other"
    assert any("num_cpus" in p for p in page.problems)


def test_inline_nest_ic_form_marks_required_fields(page):
    pane = page.panes[0]
    pane.source.value = wb.SOURCE_INLINE
    assert _values(pane.application) == ["nest_ic", "upscaler", "hello_world"]
    pane.application.value = "nest_ic"
    names = {w.description for w, _b, _p in pane._form.values()}
    assert {"parent_rst *", "parent_grid *", "child_grid *"} <= names
    assert "pio" in names  # optional, no star
    assert sorted(pane.required_form_fields) == [
        "child_grid",
        "parent_grid",
        "parent_rst",
    ]
    assert any("parent_rst" in p for p in pane.problems())


def test_inline_form_leaves_out_blueprint_metadata(page):
    pane = page.panes[0]
    pane.source.value = wb.SOURCE_INLINE
    pane.application.value = "nest_ic"
    assert pane._form
    assert not set(pane._form) & BLUEPRINT_METADATA_FIELDS


def test_inline_form_writes_touched_and_required_fields_with_step_placeholders(page):
    _name_page(page)
    producer = page.panes[0]
    producer.name.value = "outer"
    producer.source.value = wb.SOURCE_INLINE
    producer.application.value = "hello_world"
    producer._form["target"][0].value = "world"
    nest = page.add_step("nest")
    nest.source.value = wb.SOURCE_INLINE
    nest.application.value = "nest_ic"
    widget, _base, picker = nest._form["parent_grid"]
    assert "output_dir: outer" in [label for label, _v in picker.options[1:]]
    picker.value = "{{output_dir: outer}}"
    assert widget.value == "{{output_dir: outer}}"
    nest._form["parent_rst"][0].value = "/data/rst.nc"
    nest._form["child_grid"][0].value = "/data/child.nc"
    steps = {s.name: s for s in page.draft.steps}
    overrides = steps["nest"].blueprint_overrides
    assert overrides["parent_grid"] == "{{output_dir: outer}}"
    assert "pio" not in overrides  # untouched optional field keeps its default
    assert steps["nest"].depends_on == ["outer"]  # implied by the placeholder
    assert steps["outer"].blueprint_overrides == {"target": "world"}
    assert steps["nest"].is_inline


def test_forge_step_offers_no_override_form(page):
    pane = page.panes[0]
    pane.source.value = wb.SOURCE_CATALOG_FORGE
    pane.catalog_forge.value = _FORGE_BP
    assert pane.form_box.layout.display == "none"
    assert pane.directive_note.value == ""
    assert pane._directives_section.layout.display == "none"


def test_current_blueprint_page_config_saves_and_uses_that_file(
    page, bp_app, monkeypatch
):
    monkeypatch.setattr(
        bp_app.inner.domain_card, "ensure_boundaries_derived", lambda: True
    )
    pane = page.panes[0]
    assert bp_app.inner.config is not None  # the default blueprint is valid
    pane.source.value = wb.SOURCE_CURRENT
    path = Path(pane._current_path)
    assert path == Path(bp_app.inner.review_card.save_path.value)
    assert path.exists()
    assert pane.application.value == "forge"


def test_current_blueprint_page_config_is_stamped_by_the_wizard(
    page, bp_app, monkeypatch
):
    """The page writes the Blueprint page's config through the wizard's own save,
    so the file carries its provenance stamp and the wizard carries it on.
    """
    monkeypatch.setattr(
        bp_app.inner.domain_card, "ensure_boundaries_derived", lambda: True
    )
    pane = page.panes[0]
    pane.source.value = wb.SOURCE_CURRENT

    saved = ForgeBlueprint.from_yaml(pane._current_path).provenance

    assert saved.generated_by.tool == WIZARD_TOOL
    assert bp_app.inner._carried_provenance == saved


def test_upload_source_stages_the_file(page, roms_bp):
    pane = page.panes[0]
    pane.source.value = wb.SOURCE_UPLOAD
    pane.upload.value = (
        {
            "name": "up.yaml",
            "type": "",
            "size": 1,
            "content": roms_bp.read_bytes(),
            "last_modified": datetime(2026, 1, 1),
        },
    )
    assert Path(pane._uploaded_path).name == "up.yaml"
    assert Path(pane._uploaded_path).read_bytes() == roms_bp.read_bytes()
    assert pane.application.value == "ucla_roms"


# ---------------------------------------------------------------------------
# compute target
# ---------------------------------------------------------------------------
def test_compute_target_writes_the_block_and_omits_it_when_unspecified(page, roms_bp):
    _name_page(page)
    _path_step(page.panes[0], "run", roms_bp)
    assert page.compute_target.value == wb.TARGET_NONE
    assert page.draft.compute_environment == {}

    page.compute_target.value = wb.TARGET_SLURM
    page.machine.value = "anvil"
    assert _values(page.queue)[1:] == [
        "wholenode",
        "shared",
        "debug",
        "gpu",
        "gpu-debug",
    ]
    page.queue.value = "wholenode"
    page.account.value = "x-abc"
    page.walltime.value = "04:00:00"
    assert page.draft.compute_environment == {
        "launcher": "slurm",
        "system": "anvil",
        "scheduler": {
            "max_walltime": "04:00:00",
            "queue_name": "wholenode",
            "account_name": "x-abc",
        },
    }

    page.compute_target.value = wb.TARGET_LOCAL
    assert page.draft.compute_environment == {"launcher": "local"}
    page.compute_target.value = wb.TARGET_NONE
    assert page.draft.compute_environment == {}


def test_bad_walltime_is_a_problem(page, roms_bp):
    _name_page(page)
    _path_step(page.panes[0], "run", roms_bp)
    page.compute_target.value = wb.TARGET_SLURM
    page.machine.value = "anvil"
    page.walltime.value = "soon"
    assert any(p.startswith("compute:") for p in page.problems)


def test_custom_machine_takes_free_text_and_cpus_per_node(page, roms_bp):
    _name_page(page)
    _path_step(page.panes[0], "run", roms_bp)
    page.compute_target.value = wb.TARGET_SLURM
    page.machine.value = wb.MACHINE_CUSTOM
    assert page.queue_text.layout.display != "none"
    assert page.queue.layout.display == "none"
    page.queue_text.value = "batch"
    page.cpus_per_node.value = 64
    assert page.draft.compute_environment == {
        "launcher": "slurm",
        "scheduler": {"queue_name": "batch", "cpus_per_node": 64},
    }


def test_pbs_machines_are_not_offered(page):
    assert "derecho" not in _values(page.machine)
    assert "derecho" in page.machine_note.value


def test_live_system_is_preselected(bp_app, monkeypatch):
    monkeypatch.setattr(wb, "live_system_name", lambda: "anvil")
    page = WorkplanBuilderPage(bp_app)
    assert page.compute_target.value == wb.TARGET_SLURM
    assert page.machine.value == "anvil"


# ---------------------------------------------------------------------------
# runs table
# ---------------------------------------------------------------------------
def test_runs_table_declares_aliases_and_offers_their_steps(page, roms_bp):
    _name_page(page)
    _path_step(page.panes[0], "run", roms_bp)
    page._add_run()
    row = page.run_rows[0]
    row.alias.value = "ini"
    row.run_id.value = "{{ini_run}}"
    row.steps.value = "create-ic"
    assert page.draft.runs["ini"].run_id == "{{ini_run}}"
    assert _values(page.panes[0].depends_on)[-1] == "create-ic@ini"
    page.panes[0].depends_on.value = ("create-ic@ini",)
    assert page.draft.steps[0].depends_on == ["create-ic@ini"]
    row.alias.value = "spin"  # renaming follows the references
    assert page.draft.steps[0].depends_on == ["create-ic@spin"]
    page._remove_run(row)
    assert page.draft is None  # the dependency now names an undeclared alias


_STAMP = datetime(2026, 3, 1, 12, tzinfo=UTC)
_STEP = "create-ic"


@pytest.fixture
def run_homes(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> Path:
    """Point the data and project homes at temporary directories.

    Returns the project's runs area (not created). `PROJECT` is cleared so no
    refresh can scan a real one.
    """
    monkeypatch.delenv("PROJECT", raising=False)
    monkeypatch.setenv("CSTAR_DATA_HOME", str(tmp_path / "data"))
    project = (tmp_path / "project").resolve()
    monkeypatch.setenv("CSTAR_PROJECT_HOME", str(project))
    return project / "cstar" / "runs"


@pytest.fixture
def tracked(monkeypatch: pytest.MonkeyPatch) -> list[WorkplanRun]:
    """The runs tracking lists; a test appends to it."""
    runs: list[WorkplanRun] = []

    async def _list(self, run_id_filter: str = ""):
        return runs

    monkeypatch.setattr(TrackingRepository, "list_latest_runs", _list)
    return runs


@pytest.fixture
def scans(monkeypatch: pytest.MonkeyPatch) -> list[RunIndex]:
    """The indexes that scanned: one entry per scan, whichever index did it."""
    scanned: list[RunIndex] = []
    scan = RunIndex.locations

    def _locations(self: RunIndex):
        scanned.append(self)
        return scan(self)

    monkeypatch.setattr(RunIndex, "locations", _locations)
    return scanned


def _workplan_text(roms_bp: Path, name: str = "earlier") -> str:
    return yaml.safe_dump(
        {
            "name": name,
            "description": "an earlier run",
            "steps": [
                {
                    "name": _STEP,
                    "application": "roms_marbl",
                    "blueprint": str(roms_bp),
                }
            ],
        }
    )


def _make_run(
    root: Path,
    run_id: str,
    roms_bp: Path,
    *,
    uuid: str | None = None,
    kind: Literal["workplan", "blueprint"] = "workplan",
    start: datetime = _STAMP,
    done: bool = True,
    status: str = "",
    transformed: bool = True,
) -> str:
    """Write a run directory (manifest, transformed workplan, step record); return its uuid."""
    uuid = uuid or str(uuid4())
    manifest = RunManifest(
        id=uuid,
        run_id=run_id,
        name=run_id,
        kind=kind,
        created_at=start,
        attempts=[Attempt(start_at=start)],
        steps=[
            StepEntry(
                name=_STEP,
                application="roms_marbl",
                working_dir=f"tasks/{_STEP}",
                status=status,
            )
        ],
    )
    root.mkdir(parents=True, exist_ok=True)
    write_run_manifest(root, manifest)
    if transformed:
        (root / f"{run_id}_transformed.yaml").write_text(_workplan_text(roms_bp))
    if done:
        write_step_record(
            root / "tasks" / _STEP,
            StepRecord(
                step=_STEP,
                application="roms_marbl",
                blueprint=BlueprintIdentity(
                    kind="Blueprint",
                    application="roms_marbl",
                    name="bp",
                    content_hash="abc",
                ),
                outcome="completed",
                finished_at=start,
            ),
        )
    return uuid


def _local_run(run_id: str, roms_bp: Path, **kwargs: Any) -> tuple[Path, str]:
    """A workplan run in the data home; return its directory and uuid."""
    root = StateDirectoryManager.workplan_runs_dir() / run_id
    return root, _make_run(root, run_id, roms_bp, **kwargs)


def _tracked(
    root: Path, run_id: str, *, uuid: str = "", start: datetime = _STAMP
) -> WorkplanRun:
    """A tracking record of the run in ``root``, stamped with ``uuid`` when given.

    ``start`` is when the record was written: the run's start unless its
    directory holds a manifest that says otherwise.
    """
    return WorkplanRun(
        output_path=root,
        run_id=run_id,
        recorded_at=start,
        metadata={KEY_RUN_UUID: uuid} if uuid else {},
    )


def _labels(widget) -> list[str]:
    """The option labels of a selection widget."""
    return [o[0] if isinstance(o, tuple) else o for o in widget.options]


def _run_row(page: WorkplanBuilderPage, roms_bp: Path, alias: str = "ini"):
    """A page with one step and one run row aliased ``alias``."""
    _name_page(page)
    _path_step(page.panes[0], "run", roms_bp)
    page._add_run()
    row = page.run_rows[0]
    row.alias.value = alias
    return row


def test_refresh_runs_lists_records_newest_first_and_loads_steps(
    page, roms_bp, tmp_path, run_homes, tracked
):
    for run_id, start in (
        ("old", datetime(2026, 1, 1, tzinfo=UTC)),
        ("new", datetime(2026, 6, 1, tzinfo=UTC)),
    ):
        _make_run(tmp_path / run_id, run_id, roms_bp, start=start)
        tracked.append(_tracked(tmp_path / run_id, run_id))

    row = _run_row(page, roms_bp)
    page.refresh_runs()
    assert _values(row.pick) == ["", "new", "old"]
    assert (
        page.runs_status.value == "2 recorded run(s), 0 more found in run directories"
    )

    row.pick.value = "old"
    assert row.run_id.value == "old"
    assert page.run_steps["ini"] == [_STEP]
    assert "not finished" in row.status.value  # no sentinel: not known to be Done
    assert page.draft.runs["ini"].run_id == "old"


def test_refresh_runs_lists_runs_found_in_run_directories(
    page, roms_bp, run_homes, tracked
):
    _, local_uuid = _local_run("scratch-run", roms_bp, start=_STAMP)
    copy_uuid = _make_run(
        run_homes / "kept-run", "kept-run", roms_bp, start=_STAMP + timedelta(days=1)
    )
    target, linked_uuid = _local_run(
        "linked-source", roms_bp, start=_STAMP + timedelta(days=2)
    )
    (run_homes / "linked-run").symlink_to(target)  # the run, kept in the project
    tracked.append(
        _tracked(
            StateDirectoryManager.workplan_runs_dir() / "tracked",
            "tracked",
            start=_STAMP + timedelta(days=3),
        )
    )

    row = _run_row(page, roms_bp)
    page.refresh_runs()

    assert _values(row.pick) == [
        "",
        "tracked",
        run_uri(linked_uuid),
        run_uri(copy_uuid),
        run_uri(local_uuid),
    ]
    assert _labels(row.pick)[2:] == [
        "linked-source  (2026-03-03 12:00, project, linked)",
        "kept-run  (2026-03-02 12:00, project)",
        "scratch-run  (2026-03-01 12:00, local, untracked)",
    ]
    assert (
        page.runs_status.value == "1 recorded run(s), 3 more found in run directories"
    )


def test_a_tracked_run_found_again_is_listed_once(page, roms_bp, run_homes, tracked):
    by_root, _ = _local_run("by-root", roms_bp)
    tracked.append(_tracked(by_root, "by-root"))  # an unstamped record: no uuid cached

    # the run dir was purged from the data home; the project keeps a copy, the only
    # readable one, so the copy is listed beside the tracked entry
    gone = StateDirectoryManager.workplan_runs_dir() / "by-uuid"
    uuid = _make_run(run_homes / "by-uuid", "by-uuid", roms_bp)
    tracked.append(_tracked(gone, "by-uuid", uuid=uuid))

    # a copy of a tracked run whose directory exists is that run
    kept = _make_run(
        StateDirectoryManager.workplan_runs_dir() / "kept", "kept", roms_bp
    )
    tracked.append(_tracked(StateDirectoryManager.workplan_runs_dir() / "kept", "kept"))
    _make_run(run_homes / "kept", "kept", roms_bp, uuid=kept)

    # a run of the same name that is another run is kept
    other = _make_run(run_homes / "by-root-2", "by-root", roms_bp)

    row = _run_row(page, roms_bp)
    page.refresh_runs()

    assert _values(row.pick) == [
        "",
        "by-root",
        "by-uuid",
        "kept",
        run_uri(other),
        run_uri(uuid),
    ]
    assert [r.uuid for r in page.indexed_runs] == [other, uuid]

    row.pick.value = "by-uuid"  # the tracked entry: its directory is gone
    assert "could not be read" in row.status.value
    row.pick.value = run_uri(uuid)  # the copy
    assert page.run_steps["ini"] == [_STEP]
    assert "Done" in row.status.value


def test_a_tracked_run_is_matched_by_directory_without_reading_uuids(
    page, roms_bp, run_homes, tracked, monkeypatch
):
    root, _ = _local_run("mine", roms_bp)
    tracked.append(_tracked(root, "mine", uuid="not-the-manifests"))
    reads: list[str] = []

    def _uuid(self: WorkplanRun) -> str:
        reads.append(self.run_id)
        return ""

    monkeypatch.setattr(WorkplanRun, "uuid", property(_uuid))
    _run_row(page, roms_bp)
    page.refresh_runs()

    assert page.indexed_runs == []
    assert reads == []


def test_a_run_kept_in_two_places_is_listed_once(page, roms_bp, run_homes, tracked):
    _, uuid = _local_run("moved", roms_bp)
    _make_run(run_homes / "moved", "moved", roms_bp, uuid=uuid)

    row = _run_row(page, roms_bp)
    page.refresh_runs()

    assert _values(row.pick) == ["", run_uri(uuid)]
    assert "(2026-03-01 12:00, project)" in _labels(row.pick)[1]


def test_blueprint_runs_are_not_listed(page, roms_bp, run_homes, tracked):
    _make_run(
        StateDirectoryManager.blueprint_runs_dir() / "ucla_roms" / "solo",
        "solo",
        roms_bp,
        kind="blueprint",
    )
    _, uuid = _local_run("plan", roms_bp)

    row = _run_row(page, roms_bp)
    page.refresh_runs()

    assert _values(row.pick) == ["", run_uri(uuid)]


def test_picking_an_indexed_run_loads_its_steps_and_statuses(
    page, roms_bp, run_homes, tracked
):
    _, done = _local_run("done-run", roms_bp)
    _, running = _local_run(
        "running-run",
        roms_bp,
        done=False,
        status="Running",
        start=_STAMP + timedelta(days=1),
    )
    row = _run_row(page, roms_bp)
    page.refresh_runs()

    row.pick.value = run_uri(done)
    assert row.run_id.value == run_uri(done)
    assert page.run_steps["ini"] == [_STEP]
    assert "Done" in row.status.value
    assert "not finished" not in row.status.value
    assert page.draft.runs["ini"].run_id == run_uri(done)

    row.run_id.value = f"RUN://{running.upper()}"  # the handle is read in any case
    assert "Running" in row.status.value
    assert "not finished" in row.status.value

    row.run_id.value = "run://not-a-uuid"
    assert row.status.value == ""
    row.run_id.value = ""
    assert row.status.value == ""


def test_an_indexed_run_without_a_workplan_says_so(page, roms_bp, run_homes, tracked):
    _, uuid = _local_run("bare", roms_bp, transformed=False)
    row = _run_row(page, roms_bp)
    page.refresh_runs()

    row.pick.value = run_uri(uuid)
    assert "could not be read" in row.status.value
    assert "holds no transformed workplan" in row.status.value


def test_every_refresh_rescans_the_run_directories(
    page, roms_bp, run_homes, tracked, scans
):
    _, first = _local_run("first", roms_bp)
    row = _run_row(page, roms_bp)
    page.refresh_runs()
    assert _values(row.pick) == ["", run_uri(first)]

    _, second = _local_run("second", roms_bp, start=_STAMP + timedelta(days=1))
    assert _values(row.pick) == ["", run_uri(first)]  # nothing scans by itself
    page.refresh_runs()
    assert _values(row.pick) == ["", run_uri(second), run_uri(first)]
    assert len(scans) == 2
    assert scans[0] is not scans[1]


def test_editing_a_row_does_not_scan(page, roms_bp, run_homes, tracked, scans):
    _, uuid = _local_run("plan", roms_bp)
    row = _run_row(page, roms_bp)
    page.refresh_runs()
    assert len(scans) == 1

    row.pick.value = run_uri(uuid)
    row.run_id.value = "something-else"
    row.steps.value = "a, b"
    row.alias.value = "spin"
    page._add_run()
    page.run_rows[1].run_id.value = run_uri(uuid)
    assert len(scans) == 1


def test_a_failed_scan_keeps_the_tracked_runs(
    page, roms_bp, tmp_path, run_homes, tracked, monkeypatch
):
    tracked.append(_tracked(tmp_path / "mine", "mine"))

    def _boom(self):
        raise OSError("stale file handle")

    monkeypatch.setattr(RunIndex, "locations", _boom)
    row = _run_row(page, roms_bp)
    page.refresh_runs()

    assert _values(row.pick) == ["", "mine"]
    assert "1 recorded run(s)" in page.runs_status.value
    assert "Could not scan the run directories: stale file handle" in (
        page.runs_status.value
    )


def test_run_start_times_sort_together_with_or_without_a_time_zone():
    naive = datetime(2026, 1, 1)
    assert wb._aware(naive) == naive.replace(tzinfo=UTC)
    assert wb._aware(_STAMP) is _STAMP
    assert sorted([_STAMP, naive], key=wb._aware) == [naive, _STAMP]


# ---------------------------------------------------------------------------
# loading and saving
# ---------------------------------------------------------------------------
@pytest.fixture
def legacy_file(roms_bp, tmp_path) -> Path:
    """A workplan written with the deprecated spellings the normalizer rewrites."""
    path = tmp_path / "legacy.yaml"
    path.write_text(
        yaml.safe_dump(
            {
                "name": "legacy",
                "description": "legacy plan",
                "steps": [
                    {
                        "name": "parent",
                        "application": "roms_marbl",
                        "blueprint": str(roms_bp),
                        "blueprint_overrides": {
                            "runtime_params": {"end_date": datetime(2020, 2, 1)},
                            "namelist_overrides": {"time_stepping": {"dt": 100.0}},
                            "partitioning": {"n_cores": 4},
                        },
                    },
                    {
                        "name": "child",
                        "application": "roms_marbl",
                        "blueprint": str(roms_bp),
                        "depends_on": ["parent"],
                        "directives": {
                            "nest-from": {
                                "rst_path": "/data/run/output_rst.20200101000000.nc",
                                "bry_path": "/data/run/joined_output",
                            }
                        },
                        "compute_overrides": {
                            "scheduler": {"num_cpus": 8, "num_nodes": 1}
                        },
                        "workflow_overrides": {"clobber": True},
                    },
                ],
            }
        )
    )
    return path


def test_loading_a_legacy_file_populates_panes_and_reports_changes(page, legacy_file):
    before = legacy_file.read_bytes()
    page._load_from_path(str(legacy_file))

    assert [p.name.value for p in page.panes] == ["parent", "child"]
    assert page.name.value == "legacy"
    fields = {c.field for c in page.changes}
    assert any("rst_path" in f for f in fields)
    assert any("bry_path" in f for f in fields)
    rows = _texts(page.changes_box)
    assert "rst_path" in rows and "dropped" in rows  # the clobber key is reported

    child = page.panes[1]
    assert child.cont_kind.value == "path"
    assert child.cont_path.value == "/data/run/output_rst.20200101000000.nc"
    assert child.nest_kind.value == "path"
    assert (
        child.nest_rows[0].widget.value == "/data/run/output"
    )  # joined_output -> output
    assert child.num_cpus.value == 8
    assert page.panes[0].end_date.value == "2020-02-01 00:00:00"
    assert page.panes[0]._rows[0].value() == ("time_stepping", "dt", 100.0)

    # populate -> gather is lossless (modulo the run-entry keys the page never exposes)
    from cstar.orchestration.patterns import normalize_legacy

    normalized, _ = normalize_legacy(deserialize(legacy_file, Workplan), run_root=None)
    expected = normalized.model_dump()
    for step in expected["steps"]:
        step["workflow_overrides"] = {}
    assert page.problems == []
    assert page.draft.model_dump() == expected

    assert legacy_file.read_bytes() == before  # loading never writes the source


def test_save_writes_a_new_file_and_leaves_the_source_alone(
    page, legacy_file, tmp_path
):
    page._load_from_path(str(legacy_file))
    before = legacy_file.read_bytes()
    default = Path(page.save_path.value)
    assert default != legacy_file
    assert default.parent == Path(page.catalog.workplans_dir)

    page.save_path.value = str(tmp_path / "copy.yaml")
    page._on_save()
    assert (tmp_path / "copy.yaml").exists()
    assert deserialize(tmp_path / "copy.yaml", Workplan).name == "legacy"
    assert (tmp_path / "copy.yaml").read_text() == wb.yaml_text(page.draft)
    assert legacy_file.read_bytes() == before
    assert page.save_btn.description == "Save"


def test_saving_onto_the_loaded_file_needs_a_confirm_click(page, legacy_file):
    page._load_from_path(str(legacy_file))
    before = legacy_file.read_bytes()
    page.save_path.value = str(legacy_file)

    page._on_save()  # first click arms
    assert page.save_btn.description == "Confirm overwrite"
    assert page.save_btn.button_style == "danger"
    assert legacy_file.read_bytes() == before

    page._on_save()  # second click writes
    assert legacy_file.read_bytes() != before
    assert page.save_btn.description == "Save"
    assert legacy_file.read_text().startswith("# yaml-language-server")


def test_editing_the_save_path_disarms_the_confirm(page, legacy_file, tmp_path):
    page._load_from_path(str(legacy_file))
    page.save_path.value = str(legacy_file)
    page._on_save()
    page.save_path.value = str(tmp_path / "other.yaml")
    assert page.save_btn.description == "Save"


def test_saved_workplans_are_listed_and_loadable(page, roms_bp):
    _name_page(page, "listed")
    _path_step(page.panes[0], "run", roms_bp)
    target = Path(page.save_path.value)
    assert target.name == "listed.yaml"
    # the default lands in the test catalog, never the current directory
    assert target.parent == Path(page.catalog.workplans_dir)
    page._on_save()
    assert str(target) in _values(page.load_dd)
    page._new()
    assert page.name.value == ""
    page.load_dd.value = str(target)
    page._load_saved()
    assert page.name.value == "listed"
    assert page.panes[0].name.value == "run"


def test_load_errors_go_to_the_status_line(page, tmp_path):
    page._load_from_path(str(tmp_path / "missing.yaml"))
    assert "forge-msg-err" in page.load_status.value
    bad = tmp_path / "bad.yaml"
    bad.write_text("name: x\n")
    page._load_from_path(str(bad))
    assert "forge-msg-err" in page.load_status.value


def test_upload_loads_a_workplan(page, legacy_file):
    page.upload.value = (
        {
            "name": "legacy.yaml",
            "type": "",
            "size": 1,
            "content": legacy_file.read_bytes(),
            "last_modified": datetime(2026, 1, 1),
        },
    )
    page.upload_btn.click()
    assert page.name.value == "legacy"
    assert page.loaded_from is None
    # an upload has no source path, so any save path is a new file
    page.save_path.value = str(legacy_file)
    page._on_save()
    assert page.save_btn.description == "Save"


def test_unmodelled_keys_survive_populate_and_gather(page, roms_bp, tmp_path):
    path = tmp_path / "plan.yaml"
    path.write_text(
        yaml.safe_dump(
            {
                "name": "keep",
                "description": "keeps what it cannot show",
                "compute_environment": {
                    "launcher": "slurm",
                    "system": "anvil",
                    "scheduler": {"account_name": "x", "num_nodes": 2},
                },
                "runs": {"r": {"run_id": "run-a"}},
                "steps": [
                    {
                        "name": "s",
                        "application": "roms_marbl",
                        "blueprint": str(roms_bp),
                        "blueprint_overrides": {
                            "runtime_params": {"start_date": "2020-01-02 00:00:00"},
                            "namelist_overrides": {"nonsense": {"x": 1}},
                        },
                        "compute_overrides": {
                            "scheduler": {"single_node": True},
                            "local": {"force_kill_timeout": 5},
                        },
                        "directives": {"continue-from": {"step": "x@r", "extra": 1}},
                        "depends_on": ["x@r"],
                    }
                ],
            }
        )
    )
    original = deserialize(path, Workplan)
    page.load_workplan(original, path)
    assert page.problems == []
    assert page.draft.model_dump() == original.model_dump()


# ---------------------------------------------------------------------------
# catalog edge cases (stub catalogs; the page reads the catalog on demand)
# ---------------------------------------------------------------------------
class _StubCatalog:
    def __init__(self, root: Path, *, read_only: bool = False) -> None:
        self.root = root
        self.read_only = read_only
        self.workplans_dir = root / "workplans"
        self.blueprint_applications = ["ucla_roms"]

    def blueprint_names(self, application: str) -> list[str]:
        return sorted(p.stem for p in (self.root / application).glob("*.yaml"))

    def blueprint_path(self, application: str, name: str) -> Path:
        return self.root / application / f"{name}.yaml"


def _stub_page(catalog: _StubCatalog) -> WorkplanBuilderPage:
    from types import SimpleNamespace

    app = SimpleNamespace(inner=SimpleNamespace(catalog=catalog, config=None))
    return WorkplanBuilderPage(app)


def test_catalog_blueprint_entry_resolves_to_its_file(tmp_path, roms_bp):
    """A ``blueprints/ucla_roms/<name>.yaml`` entry maps to that file."""
    (tmp_path / "ucla_roms").mkdir()
    entry = tmp_path / "ucla_roms" / "flat.yaml"
    shutil.copy(roms_bp, entry)

    page = _stub_page(_StubCatalog(tmp_path))
    pane = page.panes[0]
    assert pane.source.value == wb.SOURCE_CATALOG_ROMS  # the catalog has some
    pane.catalog_roms.value = "flat"
    assert pane.resolve() == (str(entry), [])
    assert page.roms_blueprint_file("flat") == (str(entry), [])
    assert pane.num_cpus.value == 128


def test_read_only_catalog_saves_next_to_the_loaded_file(tmp_path, legacy_file):
    page = _stub_page(_StubCatalog(tmp_path, read_only=True))
    page._load_from_path(str(legacy_file))
    assert Path(page.save_path.value).parent == legacy_file.parent
    assert Path(page.save_path.value).name == "legacy.yaml"
    assert page.saved_workplans() == {}


def test_page_survives_a_blueprint_page_without_a_catalog():
    from types import SimpleNamespace

    page = WorkplanBuilderPage(SimpleNamespace(inner=None))
    assert page.catalog is None
    assert page.panes[0].source.value == wb.SOURCE_PATH
    assert page.saved_workplans() == {}


# ---------------------------------------------------------------------------
# recipes
# ---------------------------------------------------------------------------
def _roms_page(page: WorkplanBuilderPage, roms_bp: Path, name: str = "base") -> None:
    _name_page(page)
    _path_step(page.panes[0], name, roms_bp)


def _round_trips(page: WorkplanBuilderPage, tmp_path: Path) -> Workplan:
    """The draft as the YAML text Save writes, read back."""
    assert page.problems == [], page.problems
    draft = page.draft
    assert draft is not None
    out = tmp_path / "preview.yaml"
    out.write_text(wb.yaml_text(draft))
    assert deserialize(out, Workplan).model_dump() == draft.model_dump()
    return draft


def test_chunk_recipe_adds_chained_panes(page, roms_bp, tmp_path):
    _roms_page(page, roms_bp)
    page.chunk_base.step.value = "base"
    assert page.chunk_start.value == "2020-01-01 00:00:00"  # from the blueprint
    assert page.chunk_prefix.value == "base"
    page.chunk_prefix.value = "run"
    page.chunk_end.value = "2020-04-01"
    page.chunk_walltime.value = "06:00:00"
    page.chunk_cadence.value = True
    page.chunk_btn.click()

    assert "Added 3 step(s)" in page.chunk_status.value
    assert [p.name.value for p in page.panes] == ["base", "run-01", "run-02", "run-03"]
    draft = _round_trips(page, tmp_path)
    chunks = {s.name: s for s in draft.steps}
    assert chunks["run-02"].directives["continue-from"] == {"step": "run-01"}
    assert chunks["run-02"].depends_on == ["run-01"]
    overrides = chunks["run-02"].blueprint_overrides
    assert overrides["runtime_params"]["end_date"].month == 3
    assert "start_date" not in overrides["runtime_params"]
    assert overrides["namelist_overrides"]["basic_output_settings"] == (
        wb.FREQUENT_RESTARTS
    )
    assert chunks["run-02"].compute_overrides["scheduler"]["max_walltime"] == "06:00:00"
    # the generated panes are ordinary, editable panes
    assert page.panes[2].end_date.value == "2020-03-01 00:00:00"
    assert page.panes[2].cont_kind.value == "step"


def test_chunk_recipe_walltime_scales_with_the_window(page, roms_bp):
    _roms_page(page, roms_bp)
    page.chunk_base.step.value = "base"
    page.chunk_end.value = "2020-03-01"
    page.chunk_hours_per_day.value = 0.5
    page.chunk_btn.click()
    walltimes = [
        s.compute_overrides["scheduler"]["max_walltime"] for s in page.draft.steps[1:]
    ]
    assert walltimes == ["15:30:00", "14:30:00"]  # 31 and 29 days at 30 min/day
    page.chunk_walltime.value = "01:00:00"
    page.chunk_prefix.value = "other"
    page.chunk_btn.click()
    assert "not both" in page.chunk_status.value


def test_chunk_recipe_first_source_declares_the_external_run(page, roms_bp, tmp_path):
    _roms_page(page, roms_bp)
    page._add_run()
    row = page.run_rows[0]
    row.alias.value, row.run_id.value, row.steps.value = "ini", "ini-run", "create-ic"
    page.chunk_base.step.value = "base"
    page.chunk_end.value = "2020-02-01"
    page.chunk_first.kind.value = "step"
    page.chunk_first.step.value = "create-ic@ini"
    page.chunk_first.timestamp.value = "2019-12-31"
    page.chunk_prefix.value = "go"
    page.chunk_btn.click()
    first = {s.name: s for s in page.draft.steps}["go-01"]
    assert first.directives["continue-from"] == {
        "step": "create-ic@ini",
        "timestamp": "2019-12-31 00:00:00",
    }
    assert "create-ic@ini" in first.depends_on
    assert list(page.draft.runs) == ["ini"]
    _round_trips(page, tmp_path)


def test_time_recipes_offer_only_ucla_roms_steps_as_bases(page):
    pane = page.panes[0]
    pane.name.value = "hello"
    pane.source.value = wb.SOURCE_INLINE
    pane.application.value = "hello_world"
    assert page.roms_step_names() == []
    assert _values(page.chunk_base.step) == [""]
    assert _values(page.ramp_base.step) == [""]
    assert "Chunk and ramp can start from a blueprint" in page.recipe_hint.value
    assert page.upscale_btn.disabled
    # chunk and ramp can still start from a blueprint, so they stay enabled
    assert not page.chunk_btn.disabled and not page.ramp_btn.disabled
    page.chunk_btn.click()
    assert "choose the base step" in page.chunk_status.value
    assert [p.name.value for p in page.panes] == ["hello"]


def test_chunk_recipe_refuses_a_name_clash(page, roms_bp):
    _roms_page(page, roms_bp)
    page.chunk_base.step.value = "base"
    page.chunk_end.value = "2020-02-01"
    page.chunk_prefix.value = "x"
    page.chunk_btn.click()
    page.chunk_btn.click()
    assert "already in use" in page.chunk_status.value
    assert len(page.panes) == 2


def test_ramp_recipe_adds_steps_with_each_dt(page, roms_bp, tmp_path):
    _roms_page(page, roms_bp)
    page.ramp_base.step.value = "base"
    page._add_ramp_row(14.0, 200.0)
    page.ramp_rows[0][0].value, page.ramp_rows[0][1].value = 7.0, 100.0
    page.ramp_btn.click()
    assert [p.name.value for p in page.panes] == ["base", "spinup-01", "spinup-02"]
    draft = _round_trips(page, tmp_path)
    dts = [
        s.blueprint_overrides["namelist_overrides"]["time_stepping"]["dt"]
        for s in draft.steps[1:]
    ]
    assert dts == [100.0, 200.0]
    ends = [
        s.blueprint_overrides["runtime_params"]["end_date"] for s in draft.steps[1:]
    ]
    assert (ends[0].day, ends[1].day) == (8, 22)  # 7 then 14 days from 2020-01-01
    assert draft.steps[2].directives["continue-from"] == {"step": "spinup-01"}


def test_forge_then_run_recipe_adds_forge_and_deferred_steps(page, tmp_path):
    page._delete(page.panes[0])  # start from an empty plan
    _name_page(page)
    page.forge_source.value = _FORGE_BP
    page.forge_btn.click()
    assert [p.name.value for p in page.panes] == ["forge", "ucla_roms"]
    draft = _round_trips(page, tmp_path)
    forge, run = draft.steps
    assert forge.application == "forge"
    assert run.is_deferred and run.blueprint_path.filename == f"B_{_FORGE_BP}.yaml"
    assert run.depends_on == ["forge"]
    assert run.compute_overrides == {"scheduler": {"num_cpus": 10}}
    # a second addition picks fresh names
    page.forge_btn.click()
    assert [p.name.value for p in page.panes][2:] == ["forge-2", "ucla_roms-2"]
    page.forge_source.value = ""
    page.forge_path.value = str(tmp_path / "missing.yaml")
    page.forge_btn.click()
    assert "cannot read a forge blueprint" in page.forge_status.value


def _forge_bp_path(page: WorkplanBuilderPage) -> Path:
    return Path(page.catalog.blueprint_path(wb.FORGE, _FORGE_BP))


def test_forge_then_run_workplan_is_named_after_the_blueprint(page, tmp_path):
    """The Blueprint page's Save workplan: the recipe's two steps, as a workplan
    whose name (its run-id) is the blueprint name as a slug.
    """
    path = _forge_bp_path(page)
    workplan = wb.forge_then_run_workplan(path, "WIO toy.v2")
    assert workplan.name == "wio-toy-v2"
    assert workplan.description
    forge, run = workplan.steps
    assert (forge.name, run.name) == ("forge", "ucla_roms")
    assert forge.application == "forge"
    assert forge.blueprint_path == str(path.resolve())
    # the forge step is sized from the forge blueprint at submit time
    assert forge.compute_overrides == {}
    assert run.is_deferred and run.blueprint_path.from_step == "forge"
    assert run.blueprint_path.filename == f"B_{_FORGE_BP}.yaml"
    assert run.depends_on == ["forge"]
    assert run.compute_overrides == {"scheduler": {"num_cpus": 10}}
    target = tmp_path / "wp.yaml"
    target.write_text(wb.yaml_text(workplan))
    assert deserialize(target, Workplan) == workplan


def test_forge_then_run_workplan_refuses_what_it_cannot_build(page, tmp_path):
    with pytest.raises(ValueError, match="cannot read a forge blueprint"):
        wb.forge_then_run_workplan(tmp_path / "missing.yaml", "demo")
    with pytest.raises(ValueError):
        wb.forge_then_run_workplan(_forge_bp_path(page), "!!!")


def test_default_workplan_path_prefers_a_writable_catalog(tmp_path):
    fallback = tmp_path / "beside"
    writable = _StubCatalog(tmp_path)
    assert wb.default_workplan_path(writable, "My Run", fallback) == (
        tmp_path / "workplans" / "my-run.yaml"
    )
    read_only = _StubCatalog(tmp_path, read_only=True)
    assert wb.default_workplan_path(read_only, "My Run", fallback) == (
        fallback / "my-run.yaml"
    )
    assert wb.default_workplan_path(None, "!!!", fallback) == fallback / "workplan.yaml"


def test_add_forge_then_run_fills_an_untouched_page(page):
    path = _forge_bp_path(page)
    page.add_forge_then_run(path, "WIO toy")
    assert [p.name.value for p in page.panes] == ["forge", "ucla_roms"]
    assert page.name.value == "wio-toy"
    assert page.draft is not None
    assert [s.name for s in page.draft.steps] == ["forge", "ucla_roms"]
    assert "forge, ucla_roms" in page.load_status.value
    # New returns the page to its starting state, which is replaced again
    page._new()
    page.add_forge_then_run(path, "other")
    assert [p.name.value for p in page.panes] == ["forge", "ucla_roms"]
    assert page.name.value == "other"


def test_add_forge_then_run_appends_to_an_edited_page(page):
    path = _forge_bp_path(page)
    _name_page(page, "mine")
    first = page.panes[0].name.value
    page.add_forge_then_run(path, "WIO toy")
    assert [p.name.value for p in page.panes] == [first, "forge", "ucla_roms"]
    assert page.name.value == "mine"


def test_add_forge_then_run_adds_a_blueprint_once(page):
    """A second hand-over of the same blueprint adds nothing, on a page it filled
    or one it appended to.
    """
    path = _forge_bp_path(page)
    page.add_forge_then_run(path, "WIO toy")
    page.add_forge_then_run(path, "WIO toy")
    assert [p.name.value for p in page.panes] == ["forge", "ucla_roms"]
    assert "already forges" in page.load_status.value
    page.panes[0].name.value = "make-inputs"
    page.add_forge_then_run(path, "WIO toy")
    assert len(page.panes) == 2


def test_add_forge_then_run_refuses_an_unreadable_blueprint(page, tmp_path):
    before = [p.name.value for p in page.panes]
    with pytest.raises(ValueError, match="cannot read a forge blueprint"):
        page.add_forge_then_run(tmp_path / "missing.yaml", "demo")
    assert [p.name.value for p in page.panes] == before
    assert page.name.value == ""


def test_upscale_recipe_refuses_as_not_yet_supported(page, roms_bp):
    _roms_page(page, roms_bp, "inner")
    outer = page.add_step("outer")
    _path_step(outer, "outer", roms_bp)
    page.upscale_levels.value = ("inner", "outer")
    page.upscale_btn.click()
    assert "forge-msg-err" in page.upscale_status.value
    assert "not yet supported" in page.upscale_status.value
    assert "cdr.mode: upscaled" in page.upscale_status.value
    assert "continue-from" in page.upscale_status.value
    assert [p.name.value for p in page.panes] == ["inner", "outer"]


def test_upscale_controls_stay_disabled_with_levels_present(page, roms_bp):
    assert page.upscale_levels.disabled and page.upscale_btn.disabled
    _roms_page(page, roms_bp, "inner")
    outer = page.add_step("outer")
    _path_step(outer, "outer", roms_bp)
    assert list(page.upscale_levels.options) == ["inner", "outer"]
    assert page.upscale_levels.disabled
    assert page.upscale_btn.disabled


# ---------------------------------------------------------------------------
# diagnostics
# ---------------------------------------------------------------------------
@pytest.fixture
def hello_bp(tmp_path: Path) -> Path:
    path = tmp_path / "hello.yaml"
    shutil.copy(_BP_TEMPLATE.parents[1] / "hello_world" / "blueprint.1.0.0.yaml", path)
    return path


def test_readiness_lists_what_a_pre_run_prepares_and_skips(page, roms_bp):
    page._delete(page.panes[0])
    _name_page(page)
    page.forge_source.value = _FORGE_BP
    page.forge_btn.click()
    assert "<code>forge</code>" in page.readiness.value
    assert "skipped" in page.readiness.value
    assert page.readiness_kept == 0
    extra = page.add_step("solo")
    _path_step(extra, "solo", roms_bp)
    assert page.readiness_kept == 1
    assert "will be prepared:</b> <code>solo</code>" in page.readiness.value


def test_deep_check_passes_a_hello_world_draft(page, hello_bp, tmp_path, monkeypatch):
    monkeypatch.setenv("CSTAR_DATA_HOME", str(tmp_path / "data"))
    _name_page(page)
    pane = page.panes[0]
    _path_step(pane, "hello", hello_bp)
    assert pane.application.value == "hello_world"
    assert page.problems == []
    page.deep_btn.click()
    assert "Deep check passed" in page.diagnostics.value
    assert page.deep_btn.disabled is False


def test_deep_check_reports_unreadable_blueprints_as_not_verifiable(
    page, tmp_path, monkeypatch
):
    monkeypatch.setenv("CSTAR_DATA_HOME", str(tmp_path / "data"))
    _name_page(page)
    _path_step(page.panes[0], "far", tmp_path / "elsewhere" / "bp.yaml")
    assert page.draft is not None
    page.deep_check()
    assert "Not verifiable here" in page.diagnostics.value
    assert "forge-banner err" not in page.diagnostics.value


def test_deep_check_needs_a_valid_draft(page):
    page.deep_check()
    assert "Fix the problems" in page.diagnostics.value


def test_deep_check_flags_a_stale_deferred_cpu_count(page):
    page._delete(page.panes[0])
    _name_page(page)
    page.forge_source.value = _FORGE_BP
    page.forge_btn.click()
    page.panes[1].num_cpus.value = 4  # the forge blueprint predicts 10
    page.deep_check()
    assert "predicted to emit a blueprint needing 10" in page.diagnostics.value


def test_format_walltime():
    assert wb.format_walltime(0.5) == "00:30:00"
    assert wb.format_walltime(15.5) == "15:30:00"
    assert wb.format_walltime(30) == "30:00:00"
    assert wb.format_walltime(100) == "100:00:00"
    assert wb.format_walltime(1000) == "41-16:00:00"
    assert wb.format_walltime(0.0001) == "00:01:00"


# ---------------------------------------------------------------------------
# run
# ---------------------------------------------------------------------------
class _FakeStdout:
    def __init__(self, data: bytes) -> None:
        self._data, self._pos = data, 0

    async def read(self, n: int = -1) -> bytes:
        chunk = self._data[self._pos : self._pos + 7]  # line-unaligned reads
        self._pos += len(chunk)
        return chunk


class _FakeProcess:
    def __init__(self, data: bytes, returncode: int = 0) -> None:
        self.stdout = _FakeStdout(data)
        self._returncode = returncode

    async def wait(self) -> int:
        return self._returncode


@pytest.fixture
def commands(monkeypatch: pytest.MonkeyPatch) -> list[tuple[str, ...]]:
    """Capture the commands the page launches, answering with canned output."""
    import asyncio

    seen: list[tuple[str, ...]] = []

    async def _fake(*args, **kwargs):
        seen.append(args)
        assert kwargs["stderr"] == asyncio.subprocess.STDOUT
        return _FakeProcess(b"scheduled step one\nstep two\n")

    monkeypatch.setattr(asyncio, "create_subprocess_exec", _fake)
    return seen


def _slurm_run_page(page, roms_bp, tmp_path):
    _roms_page(page, roms_bp, "base")
    page.compute_target.value = wb.TARGET_SLURM
    page.machine.value = "anvil"
    page.save_path.value = str(tmp_path / "plans" / "demo.yaml")


def test_run_saves_streams_and_runs_pre_run_first_on_slurm(
    page, roms_bp, tmp_path, commands
):
    _slurm_run_page(page, roms_bp, tmp_path)
    assert page.run_id.value == "demo"  # slug of the workplan name
    assert page.pre_run_first.layout.display != "none"
    assert page.pre_run_first.value is True  # on by default for SLURM with a kept step

    page.run_btn.click()

    assert (tmp_path / "plans" / "demo.yaml").exists()  # saved first
    cmd = commands[0]
    assert cmd[-6:] == (
        "workplan",
        "submit",
        str(tmp_path / "plans" / "demo.yaml"),
        "--run-id",
        "demo",
        "--pre-run",
    )
    text = "".join(o["text"] for o in page.run_output.outputs)
    assert "scheduled step one" in text and "step two" in text
    assert "prepared (pre-run)" in page.run_status.value
    # the follow-up is the same command without the flag, and status is named
    assert "demo.yaml --run-id demo</code>" in page.run_status.value
    assert "cstar run status demo" in page.run_status.value
    assert page.run_btn.disabled is False


def test_run_without_pre_run_points_at_status(page, roms_bp, tmp_path, commands):
    _slurm_run_page(page, roms_bp, tmp_path)
    page.pre_run_first.value = False
    page.run_vars.value = "a=1, b=two"
    page.run_btn.click()
    assert "--pre-run" not in commands[0]
    assert commands[0].count("--var") == 2 and "a=1" in commands[0]
    assert "scheduled" in page.run_status.value
    assert "cstar run status demo" in page.run_status.value


def test_pre_run_first_is_hidden_unless_slurm_has_a_preparable_step(
    page, roms_bp, tmp_path
):
    _roms_page(page, roms_bp)
    assert page.compute_target.value == wb.TARGET_NONE
    assert page.pre_run_first.layout.display == "none"
    page.compute_target.value = wb.TARGET_SLURM
    assert page.pre_run_first.layout.display != "none"
    page.compute_target.value = wb.TARGET_LOCAL
    assert page.pre_run_first.layout.display == "none"
    assert page.pre_run_first.value is False


def test_check_streams_the_check_command(page, roms_bp, tmp_path, commands):
    _slurm_run_page(page, roms_bp, tmp_path)
    page.check_btn.click()
    assert commands[0][-3:] == (
        "workplan",
        "check",
        str(tmp_path / "plans" / "demo.yaml"),
    )
    assert "--run-id" not in commands[0] and "--pre-run" not in commands[0]
    assert "check finished" in page.run_status.value


def test_failed_run_reports_the_exit_code(page, roms_bp, tmp_path, monkeypatch):
    import asyncio

    async def _fake(*args, **kwargs):
        return _FakeProcess(b"boom\n", returncode=2)

    monkeypatch.setattr(asyncio, "create_subprocess_exec", _fake)
    _slurm_run_page(page, roms_bp, tmp_path)
    page.run_btn.click()
    assert "exited with code 2" in page.run_status.value
    assert page.run_btn.disabled is False


def test_run_refuses_an_invalid_draft_and_the_loaded_file(page, legacy_file, commands):
    page.run_btn.click()
    assert "invalid" in page.run_status.value and commands == []

    page._load_from_path(str(legacy_file))
    page.save_path.value = str(legacy_file)  # differs from the draft: needs a confirm
    before = legacy_file.read_bytes()
    page.run_btn.click()
    assert "loaded file" in page.run_status.value
    assert commands == [] and legacy_file.read_bytes() == before


def test_run_command_uses_the_cstar_script_beside_python(page, tmp_path, monkeypatch):
    bindir = tmp_path / "bin"
    bindir.mkdir()
    (bindir / "cstar").write_text("")
    monkeypatch.setattr("sys.executable", str(bindir / "python"))
    assert page.run_command(wb.CHECK, tmp_path / "x.yaml")[:3] == [
        str(bindir / "cstar"),
        "workplan",
        "check",
    ]
    monkeypatch.setattr("sys.executable", str(tmp_path / "python"))
    assert page.run_command(wb.CHECK, tmp_path / "x.yaml")[1:4] == [
        "-m",
        "cstar.cli.cli",
        "workplan",
    ]


# ---------------------------------------------------------------------------
# normalizer report
# ---------------------------------------------------------------------------
def test_revert_restores_a_step_as_loaded(page, legacy_file):
    page._load_from_path(str(legacy_file))
    child = page.panes[1]
    assert child.cont_kind.value == "path"  # rst_path moved to continue-from
    before = legacy_file.read_bytes()

    page._revert("child")

    original = deserialize(legacy_file, Workplan).steps[1]
    assert page.panes[1] is child
    assert child.cont_kind.value == "none"  # back to the deprecated spelling
    assert page.draft.steps[1].directives == original.directives
    assert page.draft.steps[1].blueprint_overrides == original.blueprint_overrides
    assert "child" in page._reverted
    buttons = [
        c
        for row in page.changes_box.children
        if hasattr(row, "children")
        for c in row.children
        if hasattr(c, "click")
    ]
    assert buttons and all(b.disabled for b in buttons)
    assert legacy_file.read_bytes() == before


def test_revert_button_is_wired_to_the_step(page, legacy_file):
    page._load_from_path(str(legacy_file))
    buttons = [
        c
        for row in page.changes_box.children
        if hasattr(row, "children")
        for c in row.children
        if hasattr(c, "click")
    ]
    assert buttons
    buttons[0].click()
    assert page.panes[1].cont_kind.value == "none"


def test_pinned_start_at_is_never_authored(page, roms_bp, tmp_path):
    path = tmp_path / "pinned.yaml"
    path.write_text(
        yaml.safe_dump(
            {
                "name": "pinned",
                "description": "a transformed plan",
                "runs": {"r": {"run_id": "old", "start_at": datetime(2026, 1, 1)}},
                "steps": [
                    {
                        "name": "s",
                        "application": "roms_marbl",
                        "blueprint": str(roms_bp),
                        "depends_on": ["x@r"],
                    }
                ],
            }
        )
    )
    page._load_from_path(str(path))
    assert page.draft.runs["r"].start_at is None
    assert "start_at" in _texts(page.changes_box)
    assert "start_at:" not in wb.yaml_text(page.draft)


def test_sticky_bar_links_every_card(page):
    anchors = re.findall(r"#forge-sec-(\w+)'", page.sticky_bar.value)
    assert anchors == ["start", "workplan", "compute", "recipes", "steps", "review"]
    nums = {
        c.forge_key: c.forge_header.value
        for c in page.left.children
        if hasattr(c, "forge_key")
    }
    assert ">4</span>" in nums["recipes"] and ">5</span>" in nums["steps"]


# ---------------------------------------------------------------------------
# review follow-ups
# ---------------------------------------------------------------------------
def test_current_config_is_not_saved_when_boundaries_cannot_be_derived(
    page, bp_app, monkeypatch
):
    saved = Path(bp_app.inner.review_card.save_path.value)
    saved.unlink(missing_ok=True)
    monkeypatch.setattr(
        bp_app.inner.domain_card, "ensure_boundaries_derived", lambda: False
    )
    pane = page.panes[0]
    pane.source.value = wb.SOURCE_CURRENT
    assert pane._current_path == ""
    assert pane.current_note.value == components.banner(
        "err",
        "Open boundaries could not be derived from the Blueprint page's grid (see "
        "its Domain-derived properties status). Derive or set them manually "
        "there, then choose this source again.",
    )
    assert not saved.exists()
    assert any("choose a blueprint" in p for p in page.problems)


def test_current_config_is_not_saved_when_the_derivation_leaves_it_invalid(
    page, bp_app, monkeypatch
):
    """Deriving the boundaries rebuilds the Blueprint page's config; when that
    leaves it invalid, nothing is saved.
    """
    wiz = bp_app.inner
    saved = Path(wiz.review_card.save_path.value)
    saved.unlink(missing_ok=True)

    def _derive_into_an_invalid_config():
        wiz.config = None
        return True

    monkeypatch.setattr(
        wiz.domain_card, "ensure_boundaries_derived", _derive_into_an_invalid_config
    )
    pane = page.panes[0]
    pane.source.value = wb.SOURCE_CURRENT
    assert pane._current_path == ""
    assert pane.current_note.value == components.banner(
        "warn", "The Blueprint page has no valid configuration to use."
    )
    assert not saved.exists()


@pytest.mark.parametrize(
    "block",
    [
        {"launcher": "slurm", "system": "derecho", "scheduler": {"cpus_per_node": 128}},
        {"launcher": "local", "scheduler": {"max_walltime": "01:00:00"}},
        {
            "launcher": "slurm",
            "system": "anvil",
            "scheduler": {"cpus_per_node": 64, "queue_name": "shared", "num_nodes": 2},
        },
        {"launcher": "slurm", "scheduler": {"account_name": "x"}},
    ],
)
def test_compute_environment_round_trips(page, roms_bp, tmp_path, block):
    path = tmp_path / "plan.yaml"
    path.write_text(
        yaml.safe_dump(
            {
                "name": "rt",
                "description": "round trip",
                "compute_environment": block,
                "steps": [
                    {
                        "name": "s",
                        "application": "roms_marbl",
                        "blueprint": str(roms_bp),
                    }
                ],
            }
        )
    )
    original = deserialize(path, Workplan)
    page.load_workplan(original, path)
    assert page.problems == []
    assert page.draft.compute_environment == original.compute_environment == block


def test_loaded_unknown_system_is_kept_and_shown(page, roms_bp, tmp_path):
    path = tmp_path / "plan.yaml"
    path.write_text(
        yaml.safe_dump(
            {
                "name": "rt",
                "description": "d",
                "compute_environment": {"launcher": "slurm", "system": "derecho"},
                "steps": [
                    {
                        "name": "s",
                        "application": "roms_marbl",
                        "blueprint": str(roms_bp),
                    }
                ],
            }
        )
    )
    page._load_from_path(str(path))
    assert page.machine.value == wb.MACHINE_CUSTOM
    assert "derecho" in page.compute_note.value
    page.machine.value = "anvil"  # choosing a real machine replaces it
    assert page.draft.compute_environment["system"] == "anvil"


def test_renaming_a_step_remaps_placeholders_everywhere(page):
    _name_page(page)
    a = page.panes[0]
    a.name.value = "a"
    a.source.value = wb.SOURCE_INLINE
    a.application.value = "hello_world"
    a._form["target"][0].value = "world"
    b = page.add_step("user")
    b.source.value = wb.SOURCE_INLINE
    b.application.value = "nest_ic"
    b._form["parent_grid"][0].value = "{{output_dir: a}}/grid.nc"
    b._form["parent_rst"][0].value = "/x/rst.nc"
    b._form["child_grid"][0].value = "{{ input_dir : a }}/child.nc"
    b._passthrough_directives = {"other": {"path": "{{output_dir: a}}"}}
    b._passthrough_compute = {"scheduler": {"queue_name": "{{output_dir: a}}"}}
    b.raw_overrides.value = "extra: '{{output_dir: a}}'"
    assert {s.name: s for s in page.draft.steps}["user"].depends_on == ["a"]

    a.name.value = "b2"

    step = {s.name: s for s in page.draft.steps}["user"]
    overrides = step.blueprint_overrides
    assert overrides["parent_grid"] == "{{output_dir: b2}}/grid.nc"
    assert overrides["child_grid"] == "{{input_dir: b2}}/child.nc"
    assert overrides["extra"] == "{{output_dir: b2}}"
    assert step.directives == {"other": {"path": "{{output_dir: b2}}"}}
    assert step.compute_overrides == {"scheduler": {"queue_name": "{{output_dir: b2}}"}}
    assert step.depends_on == ["b2"]


def test_renaming_a_step_remaps_cdr_and_path_references(page, roms_bp):
    _name_page(page)
    a = page.panes[0]
    _path_step(a, "a", roms_bp)
    b = page.add_step("b")
    _path_step(b, "b", roms_bp)
    b.cdr_location.value = "{{output_dir: a}}/cdr.nc"
    b.cont_kind.value = "path"
    b.cont_path.value = "{{output_dir: a}}"
    a.name.value = "z"
    step = {s.name: s for s in page.draft.steps}["b"]
    assert step.blueprint_overrides["cdr_forcing"] == {
        "data": [{"location": "{{output_dir: z}}/cdr.nc"}]
    }
    assert step.directives["continue-from"] == {"path": "{{output_dir: z}}"}
    assert step.depends_on == ["z"]


def test_chunk_window_is_prefilled_from_a_deferred_producer(page):
    page._delete(page.panes[0])
    _name_page(page)
    page.forge_source.value = _FORGE_BP
    page.forge_btn.click()
    assert page.roms_step_names() == ["ucla_roms"]
    page.chunk_base.step.value = "ucla_roms"
    assert page.chunk_start.value == "2012-01-01 00:00:00"
    assert page.chunk_end.value == "2012-01-02 00:00:00"
    assert page.chunk_prefix.value == "ucla_roms"


# ---------------------------------------------------------------------------
# user-testing follow-ups
# ---------------------------------------------------------------------------
def test_download_links_get_their_gap_from_css():
    from cstar.wizard.ui import components

    assert ".forge-dl-btn code {" in components.WIZARD_CSS
    assert "margin-left: 0.5em" in components.WIZARD_CSS
    assert ".forge-code" in components.WIZARD_CSS


def test_recipe_card_precedes_steps_and_is_an_accordion(page):
    kids = [getattr(c, "forge_key", None) for c in page.left.children]
    assert kids.index("recipes") < kids.index("steps")
    acc = page.recipes_accordion
    assert "forge-open-acc" in acc._dom_classes
    assert [acc.get_title(i) for i in range(4)] == [
        labels.section_for(f"recipes.{k}", page=wb.PAGE).title
        for k in ("chunk", "ramp", "forge", "upscale")
    ]
    assert all(inner.selected_index is None for inner in acc.panes)  # collapsed


def test_runs_section_title():
    assert (
        labels.section_for("workplan.runs", page=wb.PAGE).title
        == "Add aliases to previous run-ids"
    )


def test_chunk_recipe_from_a_catalog_roms_blueprint(tmp_path, roms_bp):
    (tmp_path / "ucla_roms").mkdir()
    shutil.copy(roms_bp, tmp_path / "ucla_roms" / "my.bp.yaml")
    page = _stub_page(_StubCatalog(tmp_path))
    page._delete(page.panes[0])
    _name_page(page)
    chooser = page.chunk_base
    chooser.kind.value = wb.SOURCE_CATALOG_ROMS
    chooser.catalog_roms.value = "my.bp"
    assert page.chunk_start.value == "2020-01-01 00:00:00"  # from the blueprint
    assert page.chunk_prefix.value == "my.bp"
    page.chunk_end.value = "2020-03-01"
    page.chunk_btn.click()
    names = [p.name.value for p in page.panes]
    assert names == ["my.bp-01", "my.bp-02"]  # the base is synthesized, not added
    first, second = page.draft.steps
    assert first.blueprint_path == str(tmp_path / "ucla_roms" / "my.bp.yaml")
    assert first.compute_overrides == {"scheduler": {"num_cpus": 128}}
    assert second.directives["continue-from"] == {"step": "my.bp-01"}


def test_chunk_recipe_from_a_blueprint_path_and_ramp_from_a_blueprint(
    page, roms_bp, tmp_path
):
    page._delete(page.panes[0])
    _name_page(page)
    page.chunk_base.kind.value = wb.SOURCE_PATH
    page.chunk_base.path.value = str(roms_bp)
    assert page.chunk_start.value == "2020-01-01 00:00:00"
    page.chunk_end.value = "2020-02-15"
    page.chunk_btn.click()
    assert [p.name.value for p in page.panes] == ["roms-01", "roms-02"]
    page.ramp_base.kind.value = wb.SOURCE_PATH
    page.ramp_base.path.value = str(roms_bp)
    page.ramp_btn.click()
    assert [p.name.value for p in page.panes][2:] == ["spinup-01"]
    assert page.problems == []
    _round_trips(page, tmp_path)


def test_chunk_recipe_from_a_forge_blueprint_adds_forge_then_deferred_chunks(
    page, tmp_path
):
    page._delete(page.panes[0])
    _name_page(page)
    chooser = page.chunk_base
    chooser.kind.value = wb.SOURCE_CATALOG_FORGE
    chooser.catalog_forge.value = _FORGE_BP
    assert page.chunk_start.value == "2012-01-01 00:00:00"
    assert page.chunk_end.value == "2012-01-02 00:00:00"
    assert page.chunk_prefix.value == _FORGE_BP
    page.chunk_end.value = "2012-01-04"
    page.chunk_mode.value = "days"
    page.chunk_btn.click()
    assert [p.name.value for p in page.panes] == [
        "forge",
        f"{_FORGE_BP}-01",
        f"{_FORGE_BP}-02",
        f"{_FORGE_BP}-03",
    ]
    draft = _round_trips(page, tmp_path)
    steps = {s.name: s for s in draft.steps}
    for name in (f"{_FORGE_BP}-01", f"{_FORGE_BP}-02", f"{_FORGE_BP}-03"):
        assert steps[name].is_deferred
        assert "forge" in steps[name].depends_on  # every chunk waits for the producer
        assert steps[name].compute_overrides == {"scheduler": {"num_cpus": 10}}


def test_chunk_recipe_rejects_a_non_roms_blueprint(page, hello_bp):
    page.chunk_base.kind.value = wb.SOURCE_PATH
    page.chunk_base.path.value = str(hello_bp)
    page.chunk_btn.click()
    assert "hello_world" in page.chunk_status.value


def test_preview_is_an_editable_code_box(page, roms_bp):
    _roms_page(page, roms_bp)
    assert "forge-code" in page.preview._dom_classes
    assert page.preview.value.startswith("# yaml-language-server")
    assert not page._preview_dirty and page.preview_chip.value == ""


def test_apply_edits_repopulates_the_page_and_keeps_the_save_path(
    page, roms_bp, tmp_path
):
    _roms_page(page, roms_bp)
    page.save_path.value = str(tmp_path / "chosen.yaml")
    loaded = tmp_path / "loaded.yaml"
    loaded.write_text("untouched")
    page.loaded_from = loaded.resolve()
    edited = yaml.safe_load(page.preview.value)
    edited["name"] = "edited-name"
    edited["steps"][0]["name"] = "renamed"
    edited["steps"].append({**edited["steps"][0], "name": "second"})
    page.preview.value = yaml.safe_dump(edited, sort_keys=False)
    assert page._preview_dirty and "unapplied edits" in page.preview_chip.value
    assert page.draft.name == "demo"  # not applied yet

    page.apply_btn.click()

    assert page.draft.name == "edited-name"
    assert [s.name for s in page.draft.steps] == ["renamed", "second"]
    assert [p.name.value for p in page.panes] == ["renamed", "second"]
    assert page.name.value == "edited-name"
    assert not page._preview_dirty and page.preview_chip.value == ""
    assert "edited-name" in page.preview.value
    assert page.save_path.value == str(tmp_path / "chosen.yaml")
    assert page.loaded_from == loaded.resolve()
    assert loaded.read_text() == "untouched"


def test_invalid_edits_show_a_banner_and_leave_the_draft(page, roms_bp):
    _roms_page(page, roms_bp)
    before = page.draft.model_dump()
    text = page.preview.value
    for bad in (
        "name: [unclosed",
        "- just\n- a list\n",
        "name: x\ndescription: y\nsteps: []\n",
    ):
        page.preview.value = bad
        page.apply_edits()
        assert "was not applied" in page.validation.value
        assert page.draft.model_dump() == before
        assert page._preview_dirty and page.preview.value == bad  # the edit is kept
    # a rebuild does not overwrite unapplied edits...
    page.runtime_vars.value = ""
    page._rebuild()
    assert page.preview.value == bad
    # ...until they are discarded
    page.discard_btn.click()
    assert page.preview.value == text
    assert not page._preview_dirty


def test_save_and_download_use_the_applied_draft_not_the_textarea(
    page, roms_bp, tmp_path
):
    _roms_page(page, roms_bp)
    page.preview.value = "name: not applied\n"
    page.save_path.value = str(tmp_path / "out.yaml")
    page._on_save()
    assert deserialize(tmp_path / "out.yaml", Workplan).name == "demo"
    assert "not applied" not in page.download_link.value


def test_blank_description_defaults_to_the_workplan_name(page, roms_bp):
    pane = page.panes[0]
    _path_step(pane, "run", roms_bp)
    page.name.value = "my-plan"
    assert page.description.value == ""
    assert page.problems == []
    assert page.draft.description == "my-plan"
    assert page.description.placeholder == "my-plan"
    page.description.value = "explicit"
    assert page.draft.description == "explicit"


def test_non_slug_name_is_a_problem_that_suggests_the_slug(page, roms_bp):
    _path_step(page.panes[0], "run", roms_bp)
    page.name.value = "My plan"
    assert page.draft is None
    assert any("'my-plan'" in p for p in page.problems)
    assert page.run_id.value == "my-plan"  # the run id offered is the slug


# ---------------------------------------------------------------------------
# two-column layout and the dependency graph
# ---------------------------------------------------------------------------
def _nodes(svg: str) -> dict[str, dict[str, str]]:
    """``{name: {layer, kind, x, y}}`` of every node in a ``dag_svg``."""
    import html as htmllib

    found = {}
    for match in re.finditer(
        r"<g class='node' data-node='([^']*)' data-layer='(\d+)' data-kind='([^']*)'>"
        r".*?<rect(?: class='[^']*')? x='([\d.]+)' y='([\d.]+)'",
        svg,
    ):
        name, layer, kind, x, y = match.groups()
        found[htmllib.unescape(name)] = {"layer": layer, "kind": kind, "x": x, "y": y}
    return found


def _edges(svg: str) -> set[tuple[str, str]]:
    import html as htmllib

    return {
        (htmllib.unescape(a), htmllib.unescape(b))
        for a, b in re.findall(
            r"class='edge' data-from='([^']*)' data-to='([^']*)'", svg
        )
    }


def test_dag_svg_layers_labels_and_escaping(roms_bp):
    from cstar.orchestration.models import DeferredBlueprintRef, RunRef, Step

    steps = [
        Step(
            name="make<ic>",
            application="nest_ic",
            blueprint="inline",
            depends_on=["spin@old"],
        ),
        Step(name="forge", application="forge", blueprint=str(roms_bp)),
        Step(
            name="run",
            application="roms_marbl",
            blueprint=DeferredBlueprintRef(from_step="forge", filename="B.yaml"),
            depends_on=["forge", "make<ic>"],
            directives={
                "continue-from": {"step": "make<ic>"},
                "nest-from": {"step": "forge"},
            },
        ),
    ]
    svg = wb.dag_svg(steps, {"old": RunRef(run_id="the-old-run")})

    nodes = _nodes(svg)
    assert set(nodes) == {"spin@old", "make<ic>", "forge", "run"}
    assert svg.count("class='node'") == 4
    assert {k: v["layer"] for k, v in nodes.items()} == {
        "spin@old": "0",
        "forge": "0",
        "make<ic>": "1",  # one right of its external source
        "run": "2",  # one right of its deepest dependency
    }
    xs = {k: float(v["x"]) for k, v in nodes.items()}
    assert xs["spin@old"] == xs["forge"] < xs["make<ic>"] < xs["run"]
    assert nodes["spin@old"]["kind"] == "external"
    assert "stroke-dasharray" in svg and "run the-old-run" in svg
    assert _edges(svg) == {
        ("spin@old", "make<ic>"),
        ("forge", "run"),
        ("make<ic>", "run"),
    }
    labels = sorted(re.findall(r"class='edge-label'[^>]*>([^<]*)<", svg))
    assert labels == ["blueprint, boundary", "restart"]
    # every name is escaped, so no markup of ours can be injected
    assert "make<ic>" not in svg and "make&lt;ic&gt;" in svg


def test_dag_svg_names_classes_and_writes_no_colour(roms_bp):
    from cstar.orchestration.models import RunRef, Step

    steps = [
        Step(
            name="make",
            application="nest_ic",
            blueprint="inline",
            depends_on=["spin@old"],
        ),
        Step(name="forge", application="forge", blueprint=str(roms_bp)),
        Step(
            name="run",
            application="ucla_roms",
            blueprint=str(roms_bp),
            depends_on=["forge", "make"],
            directives={"continue-from": {"step": "make"}},
        ),
        Step(name="odd", application="something_else", blueprint=str(roms_bp)),
    ]
    svg = wb.dag_svg(steps, {"old": RunRef(run_id="the-old-run")})

    assert not re.search(r"#[0-9a-fA-F]{3,6}\b|fill='#|stroke='#|stroke:#", svg)
    rects = {
        name: re.search(
            rf"data-node='{name}'[^>]*>.*?<rect( class='[^']*')?", svg
        ).group(1)
        for name in ("spin@old", "make", "forge", "run", "odd")
    }
    assert rects == {
        "spin@old": " class='dag-external'",
        "make": " class='dag-nest-ic'",
        "forge": " class='dag-forge'",
        "run": " class='dag-ucla-roms'",
        "odd": None,
    }
    assert "class='dag-title'" in svg and "class='dag-subtitle'" in svg
    assert "class='dag-arrow'" in svg


def test_dag_svg_labels_carbonate_sensitivity_edges(roms_bp):
    from cstar.orchestration.models import Step

    steps = [
        Step(name="a", application="roms_marbl", blueprint=str(roms_bp)),
        Step(name="b", application="roms_marbl", blueprint=str(roms_bp)),
        Step(
            name="c",
            application="roms_marbl",
            blueprint=str(roms_bp),
            directives={
                "nest-from": {"step": "a"},
                "carbonate-sensitivity-from": {"step": "a; b"},
            },
        ),
    ]
    assert wb._dag_edges(steps[2]) == {
        "a": ["boundary", "sensitivities"],
        "b": ["sensitivities"],
    }
    svg = wb.dag_svg(steps, {})
    assert _edges(svg) == {("a", "c"), ("b", "c")}
    labels = sorted(re.findall(r"class='edge-label'[^>]*>([^<]*)<", svg))
    assert labels == ["boundary, sensitivities", "sensitivities"]


def test_dag_svg_survives_odd_input():
    from cstar.orchestration.models import Step

    assert "No steps yet" in wb.dag_svg([], {})
    cyc = [
        Step(name="a", application="hello_world", blueprint="inline", depends_on=["b"]),
        Step(name="b", application="hello_world", blueprint="inline", depends_on=["a"]),
        Step(
            name="c",
            application="hello_world",
            blueprint="inline",
            depends_on=["missing"],
        ),
    ]
    svg = wb.dag_svg(cyc, {})
    assert set(_nodes(svg)) == {"a", "b", "c"}
    assert _edges(svg) == {("b", "a"), ("a", "b")}  # the unknown dependency is skipped
    assert svg.startswith("<svg") and svg.endswith("</svg>")


def test_page_root_has_both_columns(page):
    root = page.widget
    assert "forge-two-col" in page.columns._dom_classes
    sticky = next(c for c in root.children if "forge-sticky" in c._dom_classes)
    assert page.columns in root.children  # under the sticky bar
    assert root.children.index(sticky) < root.children.index(page.columns)
    assert list(page.columns.children) == [page.left, page.side]
    assert "forge-left" in page.left._dom_classes
    assert "forge-side" in page.side._dom_classes
    for key in ("start", "workplan", "compute", "recipes", "steps", "review"):
        assert _find_card(page.left, key) is not None
        assert _find_card(page.side, key) is None
    from cstar.wizard.ui import components

    assert ".forge-two-col" in components.WIZARD_CSS
    assert "@media (max-width: 1100px)" in components.WIZARD_CSS


def _contains(root, target) -> bool:
    return root is target or any(
        _contains(c, target) for c in getattr(root, "children", ())
    )


def test_review_card_no_longer_holds_the_yaml_box(page):
    review = _find_card(page.widget, "review")
    for widget in (page.preview, page.apply_btn, page.discard_btn, page.preview_chip):
        assert not _contains(review, widget)
        assert _contains(page.side, widget)
    assert _contains(review, page.validation) and _contains(review, page.save_btn)


def test_view_toggle_shows_and_hides_each_view(page):
    assert list(page.view.options) == ["YAML", "DAG", "Both"]
    assert page.view.value == "Both"
    assert page.yaml_box.layout.display != "none"
    assert page.dag_box.layout.display != "none"
    page.view.value = "YAML"
    assert page.yaml_box.layout.display != "none"
    assert page.dag_box.layout.display == "none"
    page.view.value = "DAG"
    assert page.yaml_box.layout.display == "none"
    assert page.dag_box.layout.display != "none"
    page.view.value = "Both"
    assert page.yaml_box.layout.display != "none"
    assert page.dag_box.layout.display != "none"


def test_graph_follows_the_draft_and_the_panes_when_it_is_invalid(page, roms_bp):
    _roms_page(page, roms_bp, "a")
    b = page.add_step("b")
    _path_step(b, "b", roms_bp)
    b.depends_on.value = ("a",)
    assert page.draft is not None
    assert _edges(page.dag_view.value) == {("a", "b")}
    assert set(_nodes(page.dag_view.value)) == {"a", "b"}

    page.name.value = ""  # invalid draft: the graph still shows the panes
    assert page.draft is None
    assert _edges(page.dag_view.value) == {("a", "b")}
    c = page.add_step("c")  # no blueprint chosen: the pane cannot form a step
    c.depends_on.value = ("b",)
    assert page.draft is None
    assert set(_nodes(page.dag_view.value)) == {"a", "b", "c"}
    assert _edges(page.dag_view.value) == {("a", "b"), ("b", "c")}


def test_graph_shows_an_external_source_and_a_chunk_chain(page, roms_bp):
    _roms_page(page, roms_bp, "base")
    page._add_run()
    row = page.run_rows[0]
    row.alias.value, row.run_id.value, row.steps.value = "ini", "ini-run", "ic"
    page.chunk_base.step.value = "base"
    page.chunk_end.value = "2020-03-01"
    page.chunk_first.kind.value = "step"
    page.chunk_first.step.value = "ic@ini"
    page.chunk_btn.click()
    svg = page.dag_view.value
    nodes = _nodes(svg)
    assert nodes["ic@ini"]["layer"] == "0"
    assert nodes["base-01"]["layer"] == "1" and nodes["base-02"]["layer"] == "2"
    assert "restart" in svg


def test_base_chooser_shows_only_the_chosen_source_row(page):
    """Each chooser widget owns its Layout, so hiding one does not hide the rest."""
    chooser = page.chunk_base
    widgets = (chooser.step, chooser.catalog_roms, chooser.catalog_forge, chooser.path)
    assert len({id(w.layout) for w in widgets}) == len(widgets)
    chooser.kind.value = "catalog_roms"
    shown = [w for w in widgets if w.layout.display != "none"]
    assert shown == [chooser.catalog_roms]
    chooser.kind.value = "path"
    shown = [w for w in widgets if w.layout.display != "none"]
    assert shown == [chooser.path]


def test_sticky_bar_is_the_styled_box_with_a_download_link(page):
    """The status bar sits in a `forge-sticky` box like the blueprint page's."""
    sticky = next(
        child for child in page.widget.children if "forge-sticky" in child._dom_classes
    )
    assert list(sticky.children) == [page.sticky_bar, page.sticky_download]
    page.name.value = "bar-test"
    page.add_step().populate(
        Step(name="s", application="hello_world", blueprint="/b.yaml")
    )
    page._rebuild()
    assert 'class="forge-dl-btn"' in page.sticky_download.value
    assert "<code>" not in page.sticky_download.value


# ---------------------------------------------------------------------------
# preview placement
# ---------------------------------------------------------------------------
def _root_order(page) -> list:
    """The page root's children, as short labels."""
    labels = []
    for child in page.widget.children:
        if child is page.columns:
            labels.append("columns")
        elif child is page.side:
            labels.append("side")
        elif child is page.left:
            labels.append("left")
        elif child is page._intro:
            labels.append("intro")
        elif "forge-sticky" in child._dom_classes:
            labels.append("bar")
        elif "forge-style" in child._dom_classes:
            labels.append("style")
        elif "forge-banner-w" in child._dom_classes:
            labels.append("notice")
        else:
            labels.append("other")
    return labels


def test_under_development_notice_sits_under_the_bar(page):
    (notice,) = (c for c in page.widget.children if "forge-banner-w" in c._dom_classes)
    assert "forge-banner warn" in notice.value
    assert "Under development" in notice.value


def test_placement_defaults_to_a_pinned_right_column(page):
    assert list(page.placement.options) == ["Right", "Bottom", "Top", "Hidden"]
    assert page.placement.value == "Right" and page.pinned.value is True
    assert page.pinned.description == "Keep preview visible"
    assert _root_order(page) == ["style", "bar", "notice", "intro", "columns"]
    assert list(page.columns.children) == [page.left, page.side]
    assert {"forge-side", "forge-side-right", "forge-pinned"} <= set(
        page.side._dom_classes
    )


def test_placement_reparents_the_pane_for_each_value(page):
    page.placement.value = "Bottom"
    assert _root_order(page) == [
        "style",
        "bar",
        "notice",
        "intro",
        "left",
        "side",
    ]  # last child
    assert list(page.columns.children) == []
    assert "forge-side-bottom" in page.side._dom_classes
    assert "forge-side-right" not in page.side._dom_classes

    page.placement.value = "Top"
    assert _root_order(page) == [
        "style",
        "bar",
        "notice",
        "side",
        "intro",
        "left",
    ]  # under the bar
    assert "forge-side-top" in page.side._dom_classes
    assert "forge-side-bottom" not in page.side._dom_classes

    page.placement.value = "Hidden"
    assert _root_order(page)[:3] == ["style", "bar", "notice"]
    assert _root_order(page)[-1] == "side"  # only the controls strip remains
    assert page.pane_body.layout.display == "none"
    assert page.view.layout.display == "none"
    assert page.pane_controls.layout.display != "none"  # so it can be changed back
    assert "forge-side-hidden" in page.side._dom_classes

    page.placement.value = "Right"
    assert _root_order(page) == ["style", "bar", "notice", "intro", "columns"]
    assert list(page.columns.children) == [page.left, page.side]
    assert page.pane_body.layout.display != "none"
    assert "forge-side-hidden" not in page.side._dom_classes
    assert "forge-side-top" not in page.side._dom_classes


def test_pinned_checkbox_toggles_the_pinned_class_in_every_placement(page):
    for place in ("Right", "Bottom", "Top", "Hidden"):
        page.placement.value = place
        page.pinned.value = True
        assert "forge-pinned" in page.side._dom_classes, place
        page.pinned.value = False
        assert "forge-pinned" not in page.side._dom_classes, place
    page.placement.value = "Bottom"
    assert "forge-pinned" not in page.side._dom_classes  # the choice persists


def test_view_toggle_keeps_working_when_the_pane_moves(page):
    page.placement.value = "Bottom"
    page.view.value = "DAG"
    assert page.yaml_box.layout.display == "none"
    assert page.dag_box.layout.display != "none"
    page.placement.value = "Top"
    assert page.yaml_box.layout.display == "none"
    page.view.value = "Both"
    assert page.yaml_box.layout.display != "none"


def test_pane_widgets_do_not_share_layouts(page):
    layouts = [
        w.layout
        for w in (
            page.view,
            page.placement,
            page.pinned,
            page.yaml_box,
            page.dag_box,
            page.pane_body,
            page.pane_controls,
        )
    ]
    assert len({id(layout) for layout in layouts}) == len(layouts)


def test_css_pins_the_pane_and_frees_voilas_overflow():
    from cstar.wizard.ui import components

    css = components.WIZARD_CSS
    for cls in (
        ".forge-side-right",
        ".forge-side-bottom",
        ".forge-side-top",
        ".forge-pinned",
        ".forge-pane-body",
    ):
        assert cls in css, cls
    assert "bottom: 0" in css and f"top: {components.STICKY_BAR_HEIGHT}" in css
    # sticky works only if no ancestor up to Voila's scroller clips
    overflow_rule = css[css.index("body[data-voila] .forge-shell,") :]
    overflow_rule = overflow_rule[: overflow_rule.index("}")]
    for selector in (
        ".forge-shell .widget-box",
        ".forge-shell .forge-stack",
        ".forge-two-col",
        ".forge-left",
        ".forge-side",
        ".jp-OutputArea-child",
        ".jp-OutputArea-output",
    ):
        assert selector in overflow_rule, selector
    assert "overflow: visible" in overflow_rule
    assert f"max-width: {components.SHELL_MAX_WIDTH}" in css
    assert components.SHELL_MAX_WIDTH == "1600px"


def test_shell_stack_carries_the_class_the_css_targets():
    import ipywidgets as W

    from cstar.wizard.ui.shell import AppShell

    shell = AppShell([("A", W.HTML("a")), ("B", W.HTML("b"))])
    assert "forge-stack" in shell.stack._dom_classes


# ---------------------------------------------------------------------------
# GPU sizing
# ---------------------------------------------------------------------------
_GPU_BP = (
    Path(wb.__file__).parents[1]
    / "catalog"
    / "bundled"
    / "blueprints"
    / "ucla_roms_gpu"
    / "wales-toy-gpu.yaml"
)
_GPU_SLURM = {"num_cpus": 5, "num_gpus": 4, "num_nodes": 1}


@pytest.fixture
def gpu_bp(tmp_path: Path) -> Path:
    """A readable ucla_roms_gpu blueprint (tiling 2x2, one node, one writer)."""
    path = tmp_path / "gpu.yaml"
    shutil.copy(_GPU_BP, path)
    return path


def test_gpu_blueprint_facts_carry_compute_needs(gpu_bp, roms_bp, tmp_path):
    facts = wb.blueprint_facts(gpu_bp)
    assert facts is not None
    assert facts.application == "ucla_roms_gpu"
    assert facts.compute_needs is not None
    assert facts.compute_needs.tasks == 5
    assert facts.compute_needs.gpu_tasks == 4
    assert facts.compute_needs.nodes == 1
    assert facts.cpus_needed == 5
    assert facts.use_pio is None
    # its namelist fields are the ucla-roms release roms-marbl-gpu reads
    assert facts.namelist_ref == "0.11.0"
    cpu = wb.blueprint_facts(roms_bp)
    assert cpu is not None and cpu.cpus_needed == 128
    assert cpu.compute_needs is not None and cpu.compute_needs.gpu_tasks == 0

    raw = yaml.safe_load(gpu_bp.read_text())
    raw["tiling"]["n_procs_x"] = 0
    bad = tmp_path / "bad.yaml"
    bad.write_text(yaml.safe_dump(raw))
    broken = wb.blueprint_facts(bad)
    assert broken is not None and broken.compute_needs is None


def test_gpu_path_step_prefills_and_gathers_gpu_sizing(page, gpu_bp):
    _name_page(page)
    pane = page.panes[0]
    _path_step(pane, "run", gpu_bp)
    assert pane.application.value == "ucla_roms_gpu"
    assert (pane.num_cpus.value, pane.num_gpus.value, pane.num_nodes.value) == (5, 4, 1)
    assert page.draft.steps[0].compute_overrides == {"scheduler": _GPU_SLURM}


def test_a_typed_gpu_count_survives_a_source_change(page, gpu_bp, roms_bp):
    pane = page.panes[0]
    _path_step(pane, "run", gpu_bp)
    pane.num_gpus.value = 2  # the user's value
    pane.path.value = str(roms_bp)
    assert pane.num_gpus.value == 2
    assert pane.num_cpus.value == 5  # untouched by the source change as well


def test_a_prefilled_gpu_count_is_replaced_by_a_cpu_source(page, gpu_bp, roms_bp):
    pane = page.panes[0]
    _path_step(pane, "run", gpu_bp)
    pane.path.value = str(roms_bp)
    assert (pane.num_cpus.value, pane.num_gpus.value, pane.num_nodes.value) == (
        128,
        0,
        0,
    )


def test_gpu_sizing_round_trips_through_load_and_gather(page, gpu_bp, tmp_path):
    path = tmp_path / "gpu-wp.yaml"
    path.write_text(
        yaml.safe_dump(
            {
                "name": "gpu",
                "description": "d",
                "state": "draft",
                "steps": [
                    {
                        "name": "run",
                        "application": "ucla_roms_gpu",
                        "blueprint": str(gpu_bp),
                        "compute_overrides": {
                            "scheduler": {"num_cpus": 6, "num_gpus": 4, "num_nodes": 2}
                        },
                    }
                ],
            }
        )
    )
    page._load_from_path(str(path))
    pane = page.panes[0]
    assert (pane.num_cpus.value, pane.num_gpus.value, pane.num_nodes.value) == (6, 4, 2)
    assert pane.gather().compute_overrides == {
        "scheduler": {"num_cpus": 6, "num_gpus": 4, "num_nodes": 2}
    }


def test_deferred_step_predicting_gpus_is_prefilled_and_checked(page, monkeypatch):
    real = wb.emitted_for

    def gpu_emitted(path, application):
        emitted = real(path, application)
        if emitted is None:
            return None
        return emitted.model_copy(
            update={
                "application": "ucla_roms_gpu",
                "compute_needs": wb.ComputeNeeds(tasks=5, gpu_tasks=4, nodes=1),
            }
        )

    monkeypatch.setattr(wb, "emitted_for", gpu_emitted)
    _name_page(page)
    producer = page.panes[0]
    producer.name.value = "forge"
    producer.source.value = wb.SOURCE_CATALOG_FORGE
    producer.catalog_forge.value = _FORGE_BP
    run = page.add_step("run")
    run.source.value = wb.SOURCE_DEFERRED
    run.producer.value = "forge"
    assert run.application.value == "ucla_roms_gpu"
    assert (run.num_cpus.value, run.num_gpus.value, run.num_nodes.value) == (5, 4, 1)
    assert page.draft.steps[1].compute_overrides == {"scheduler": _GPU_SLURM}
    assert page._drift_problems() == []

    run.num_gpus.value = 0
    lines = page._drift_problems()
    assert len(lines) == 1
    assert "num_gpus is 0" in lines[0] and "the step would get no GPUs" in lines[0]


def test_chunk_recipe_from_a_gpu_blueprint_carries_gpu_overrides(
    page, gpu_bp, tmp_path
):
    page._delete(page.panes[0])
    _name_page(page)
    page.chunk_base.kind.value = wb.SOURCE_PATH
    page.chunk_base.path.value = str(gpu_bp)
    start = page.chunk_start.value
    assert start
    page.chunk_end.value = str(datetime.fromisoformat(start) + timedelta(days=2)).split(
        " "
    )[0]
    page.chunk_btn.click()
    steps = page.draft.steps
    assert steps
    assert all(s.application == "ucla_roms_gpu" for s in steps)
    assert steps[0].compute_overrides == {"scheduler": _GPU_SLURM}
