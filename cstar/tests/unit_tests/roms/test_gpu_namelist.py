"""Tests for the roms-marbl-gpu namelist tier selection in `cstar.roms.namelist`.

Every roms-marbl-gpu release up to v0.1.3-beta reads the ucla-roms 0.11.0 namelist
vocabulary (``NAMELIST_COMPAT``), so C-Star writes `RomsNamelistV0_11_0` for it
and never the 0.12/0.13 tiers, whose extra keys the GPU model rejects. From 0.2.0
it reads the ucla-roms 0.17.0 namelist, the CPU model's own, plus a GPU-only
section, so C-Star writes `RomsGpuNamelistV0_2_0`; from 0.3.0 the 0.18.0 one
without ``lmd_vsmooth`` (`RomsGpuNamelistV0_3_0`).
"""

import json
import warnings
from pathlib import Path
from unittest import mock

import f90nml
import pytest
from pydantic import ValidationError

from cstar.roms.namelist import (
    GPU_NAMELIST_SCHEMA_REGISTRY,
    NEWEST_KNOWN_UCLA_ROMS_GPU,
    UCLA_ROMS_GPU_0_2_0,
    UCLA_ROMS_GPU_0_3_0,
    RomsGpuNamelistV0_2_0,
    RomsGpuNamelistV0_3_0,
    RomsNamelistBase,
    RomsNamelistV0_11_0,
    RomsNamelistV0_12_0,
    RomsNamelistV0_17_0,
    RomsNamelistV0_18_0,
    _parse_gpu_release,
    gpu_namelist_schema_for_ref,
    namelist_schema_named,
    namelist_schema_release,
)

NOT_A_RELEASE = "is not a release tag"
NEWER_THAN_KNOWN = "newer than the newest roms-marbl-gpu release this C-Star knows"
HASH = "a" * 40


@pytest.mark.parametrize(
    ("ref", "expected"),
    [
        ("v0.1.2-beta", (0, 1, 2)),
        ("v0.1.0-beta", (0, 1, 0)),
        ("0.1.1-beta", (0, 1, 1)),
        ("0.1.2", (0, 1, 2)),
        ("v0.1.2", (0, 1, 2)),
        ("v0.2.0-rc.1", (0, 2, 0)),
        ("v1.10.3-alpha", (1, 10, 3)),
    ],
)
def test_parse_gpu_release_accepts_v_prefix_and_pre_release_suffix(ref, expected):
    assert _parse_gpu_release(ref) == expected


@pytest.mark.parametrize(
    "ref",
    [
        "main",
        HASH,
        "abc123def456",
        "1.2",
        "0.1.2.3",
        "v0.1.2-",
        "vv0.1.2",
        "0.1.2_beta",
        "",
    ],
)
def test_parse_gpu_release_rejects_non_release_refs(ref):
    assert _parse_gpu_release(ref) is None


def test_registry_maps_each_gpu_release_range_to_the_namelist_it_reads():
    assert UCLA_ROMS_GPU_0_2_0 == (0, 2, 0)
    assert UCLA_ROMS_GPU_0_3_0 == (0, 3, 0)
    assert GPU_NAMELIST_SCHEMA_REGISTRY == (
        (None, UCLA_ROMS_GPU_0_2_0, RomsNamelistV0_11_0),
        (UCLA_ROMS_GPU_0_2_0, UCLA_ROMS_GPU_0_3_0, RomsGpuNamelistV0_2_0),
        (UCLA_ROMS_GPU_0_3_0, None, RomsGpuNamelistV0_3_0),
    )
    assert NEWEST_KNOWN_UCLA_ROMS_GPU == UCLA_ROMS_GPU_0_3_0


@pytest.mark.parametrize(
    "schema", [RomsNamelistV0_11_0, RomsGpuNamelistV0_2_0, RomsGpuNamelistV0_3_0]
)
def test_the_gpu_tiers_are_findable_by_name_for_a_build_record(schema):
    assert namelist_schema_named(schema.__name__) is schema


@pytest.mark.parametrize(
    "ref", ["v0.1.3-beta", "0.1.3-beta", "0.1.3", "v0.1.3", "v0.1.4-beta"]
)
def test_release_tags_before_0_2_0_select_the_0_11_0_tier_without_warning(ref, recwarn):
    assert gpu_namelist_schema_for_ref(ref) is RomsNamelistV0_11_0
    assert len(recwarn) == 0


@pytest.mark.parametrize("ref", ["0.2.0", "v0.2.0", "v0.2.0-beta", "0.2.1"])
def test_release_tags_from_0_2_0_select_the_gpu_0_2_0_tier_without_warning(
    ref, recwarn
):
    assert gpu_namelist_schema_for_ref(ref) is RomsGpuNamelistV0_2_0
    assert len(recwarn) == 0


@pytest.mark.parametrize("ref", ["0.3.0", "v0.3.0", "v0.3.0-beta"])
def test_release_tags_from_0_3_0_select_the_gpu_0_3_0_tier_without_warning(
    ref, recwarn
):
    assert gpu_namelist_schema_for_ref(ref) is RomsGpuNamelistV0_3_0
    assert len(recwarn) == 0


@pytest.mark.parametrize("ref", ["v0.1.0-beta", "v0.1.1-beta", "v0.1.2-beta", "0.1.2"])
def test_releases_older_than_supported_are_refused(ref):
    """Releases before v0.1.3-beta read two `akt_bak` values and stop on C-Star's."""
    with pytest.raises(
        ValueError, match=rf"roms-marbl-gpu {ref} is older .* \(0\.1\.3\)"
    ):
        gpu_namelist_schema_for_ref(ref)


def test_a_commit_resolving_to_an_older_release_is_refused():
    with (
        mock.patch(
            "cstar.roms.namelist._describe_nearest_tag",
            return_value=("v0.1.2-beta", 0),
        ),
        pytest.raises(ValueError, match="roms-marbl-gpu v0.1.2-beta is older"),
    ):
        gpu_namelist_schema_for_ref(HASH, repo_path="/some/repo")


def test_a_commit_after_an_older_release_is_refused_naming_the_commit():
    with (
        mock.patch(
            "cstar.roms.namelist._describe_nearest_tag",
            return_value=("v0.1.2-beta", 4),
        ),
        warnings.catch_warnings(),
        pytest.raises(
            ValueError, match=rf"commit {HASH} \(4 after v0.1.2-beta\) is older"
        ),
    ):
        warnings.simplefilter("ignore")
        gpu_namelist_schema_for_ref(HASH, repo_path="/some/repo")


@pytest.mark.parametrize("ref", [None, "main", "gpu-branch", "abc123def456", HASH])
def test_a_ref_that_is_not_a_release_warns_and_uses_the_last_entry(ref):
    with pytest.warns(UserWarning, match=NOT_A_RELEASE) as record:
        schema = gpu_namelist_schema_for_ref(ref)
    assert schema is RomsGpuNamelistV0_3_0
    message = str(record[0].message)
    assert "roms-marbl-gpu" in message
    assert "RomsGpuNamelistV0_3_0" in message
    assert "0.2.0" in message  # what to pin instead
    assert record[0].filename == __file__


def test_a_hash_without_a_clone_warns_and_never_asks_git():
    with (
        mock.patch("cstar.roms.namelist._describe_nearest_tag") as describe,
        pytest.warns(UserWarning, match=NOT_A_RELEASE),
    ):
        assert gpu_namelist_schema_for_ref(HASH) is RomsGpuNamelistV0_3_0
    describe.assert_not_called()


@pytest.mark.parametrize("ref", ["0.4.0", "v1.0.0", "v0.13.0", "0.12.0"])
def test_a_release_newer_than_known_warns_and_uses_the_last_entry(ref):
    """A ucla-roms-looking tag (``v0.13.0``) is just a newer roms-marbl-gpu one."""
    with pytest.warns(UserWarning, match=NEWER_THAN_KNOWN) as record:
        schema = gpu_namelist_schema_for_ref(ref)
    assert schema is RomsGpuNamelistV0_3_0
    message = str(record[0].message)
    assert "RomsGpuNamelistV0_3_0" in message
    assert "0.3.0" in message  # what to pin at or below
    assert record[0].filename == __file__


def test_a_commit_hash_is_resolved_to_its_nearest_release_tag(recwarn):
    with mock.patch(
        "cstar.roms.namelist._describe_nearest_tag", return_value=("v0.1.3-beta", 0)
    ) as describe:
        schema = gpu_namelist_schema_for_ref(HASH, repo_path="/some/repo")
    assert schema is RomsNamelistV0_11_0
    describe.assert_called_once_with("/some/repo", HASH)
    assert len(recwarn) == 0


def test_a_commit_ahead_of_its_release_warns():
    """A commit after v0.1.3-beta (and before 0.2.0) resolves to v0.1.3-beta and
    gets the 0.11.0 tier, with a warning.
    """
    with (
        mock.patch(
            "cstar.roms.namelist._describe_nearest_tag",
            return_value=("v0.1.3-beta", 3),
        ),
        pytest.warns(
            UserWarning,
            match=r"roms-marbl-gpu commit .* is 3 commit\(s\) after release v0.1.3-beta",
        ) as record,
    ):
        schema = gpu_namelist_schema_for_ref(HASH, repo_path="/some/repo")
    assert schema is RomsNamelistV0_11_0
    assert record[0].filename == __file__


def test_a_commit_on_the_0_2_0_release_selects_the_gpu_0_2_0_tier(recwarn):
    with mock.patch(
        "cstar.roms.namelist._describe_nearest_tag", return_value=("0.2.0", 0)
    ):
        schema = gpu_namelist_schema_for_ref(HASH, repo_path="/some/repo")
    assert schema is RomsGpuNamelistV0_2_0
    assert len(recwarn) == 0


def test_a_commit_on_the_0_3_0_release_selects_the_gpu_0_3_0_tier(recwarn):
    with mock.patch(
        "cstar.roms.namelist._describe_nearest_tag", return_value=("0.3.0", 0)
    ):
        schema = gpu_namelist_schema_for_ref(HASH, repo_path="/some/repo")
    assert schema is RomsGpuNamelistV0_3_0
    assert len(recwarn) == 0


def test_a_commit_on_a_newer_release_warns_about_it():
    with (
        mock.patch(
            "cstar.roms.namelist._describe_nearest_tag", return_value=("v0.4.0-beta", 0)
        ),
        pytest.warns(UserWarning, match=NEWER_THAN_KNOWN) as record,
    ):
        schema = gpu_namelist_schema_for_ref(HASH, repo_path="/some/repo")
    assert schema is RomsGpuNamelistV0_3_0
    assert "release v0.4.0-beta" in str(record[0].message)


@pytest.mark.parametrize("described", [None, ("not-semver", 0)])
def test_an_unresolvable_hash_warns_and_uses_the_last_entry(described):
    with (
        mock.patch("cstar.roms.namelist._describe_nearest_tag", return_value=described),
        pytest.warns(UserWarning, match=NOT_A_RELEASE),
    ):
        schema = gpu_namelist_schema_for_ref(HASH, repo_path="/some/repo")
    assert schema is RomsGpuNamelistV0_3_0


def test_a_branch_is_never_resolved_through_the_clone():
    with (
        mock.patch("cstar.roms.namelist._describe_nearest_tag") as describe,
        pytest.warns(UserWarning, match=NOT_A_RELEASE),
    ):
        schema = gpu_namelist_schema_for_ref("main", repo_path="/some/repo")
    assert schema is RomsGpuNamelistV0_3_0
    describe.assert_not_called()


@pytest.mark.parametrize(
    ("ref", "expected"),
    [
        ("v0.1.3-beta", RomsNamelistV0_11_0),
        ("v0.1.4-beta", RomsNamelistV0_11_0),
        ("0.2.0", RomsGpuNamelistV0_2_0),
        ("0.3.0", RomsGpuNamelistV0_3_0),
        (None, RomsGpuNamelistV0_3_0),
        ("main", RomsGpuNamelistV0_3_0),
        (HASH, RomsGpuNamelistV0_3_0),
        ("0.12.0", RomsGpuNamelistV0_3_0),
        ("v0.13.0", RomsGpuNamelistV0_3_0),
        ("v9.9.9", RomsGpuNamelistV0_3_0),
    ],
)
def test_the_gpu_gets_only_the_tiers_it_reads(ref, expected):
    """Up to v0.1.3-beta the 0.11.0 tier (0.12.0 and 0.13.0 add keys it stops on);
    0.2.0 the 0.17.0 namelist and from 0.3.0 the 0.18.0 one, each with the GPU-only
    section, never a tier in between (``NAMELIST_COMPAT``).
    """
    with warnings.catch_warnings():
        warnings.simplefilter("ignore")
        schema = gpu_namelist_schema_for_ref(ref)
    assert schema is expected
    if expected is RomsNamelistV0_11_0:
        assert not issubclass(schema, RomsNamelistV0_12_0)


FIXTURES = Path(__file__).parent / "fixtures"
GPU_KEYS_0_2_0: dict[str, list[str]] = json.loads(
    (FIXTURES / "gpu_0_2_0_namelist_keys.json").read_text()
)["groups"]
"""The namelist groups roms-marbl-gpu 0.2.0 (af284cd) reads, and the keys it
declares in each: a key outside them in a group it reads stops the model at the
read, and so does a group no reader knows."""
GPU_KEYS_0_3_0: dict[str, list[str]] = json.loads(
    (FIXTURES / "gpu_0_3_0_namelist_keys.json").read_text()
)["groups"]
"""The same for roms-marbl-gpu 0.3.0 (7db559c)."""
GPU_TEMPLATE = FIXTURES / "gpu_namelist_template_0_2_0.nml"
"""roms-marbl-gpu 0.2.0's ``src/namelist.nml``: ucla-roms' template unchanged and the
GPU-only section."""
GPU_TEMPLATE_0_3_0 = FIXTURES / "gpu_namelist_template_0_3_0.nml"
"""roms-marbl-gpu 0.3.0's ``src/namelist.nml``: ucla-roms 0.18.0's template without
``lmd_vsmooth`` and the GPU-only section."""


def _written_groups(nml: RomsNamelistBase, path: Path) -> dict[str, set[str]]:
    """The groups and keys of `nml` as C-Star writes it to `path`."""
    nml.write(path)
    return {
        group.lower(): {key.lower() for key in keys}
        for group, keys in f90nml.read(str(path)).items()
    }


def test_the_gpu_tier_is_the_0_17_0_namelist_with_the_gpu_tuning_keys():
    """The GPU tier adds no group: the GPU-only groups are on the ucla-roms tier,
    which ignores them; only `&IMPLICIT_FS` gains the tuning keys ucla-roms stops on.
    """
    assert issubclass(RomsGpuNamelistV0_2_0, RomsNamelistV0_17_0)
    assert namelist_schema_release(RomsGpuNamelistV0_2_0) == (0, 17, 0)
    assert not RomsGpuNamelistV0_2_0.reads_cppdefs_opt
    assert set(RomsGpuNamelistV0_2_0.model_fields) == set(
        RomsNamelistV0_17_0.model_fields
    )
    assert {"tile_settings", "passive_tracers"} <= set(RomsNamelistV0_17_0.model_fields)
    gpu_fs = RomsGpuNamelistV0_2_0.model_fields["implicit_fs"].annotation
    cpu_fs = RomsNamelistV0_17_0.model_fields["implicit_fs"].annotation
    added = set(gpu_fs.model_fields) - set(cpu_fs.model_fields)  # type: ignore[union-attr]
    assert added == {
        f"fs_gpu_{k}" for k in ("gather", "coarse", "graph", "opt", "timers")
    }


def test_the_gpu_template_reads_with_its_gpu_only_section():
    """The GPU's own template, every group and key of it, validates."""
    nml = RomsGpuNamelistV0_2_0.read(GPU_TEMPLATE)
    template = f90nml.read(str(GPU_TEMPLATE))
    assert {g.lower() for g in template} <= set(RomsGpuNamelistV0_2_0.model_fields)
    assert nml.tile_settings.tile_balance == "wet"
    assert nml.tile_settings.tile_xcut == [0] * 64
    assert nml.passive_tracers.init_mode == "zero"
    assert nml.rho0 == nml.eos_settings.rho0


@pytest.mark.parametrize("schema", [RomsNamelistV0_17_0, RomsGpuNamelistV0_2_0])
def test_both_tiers_read_the_gpu_template(schema):
    """ucla-roms 0.17.0 accepts `&TILE_SETTINGS` and `&PASSIVE_TRACERS` and ignores
    them (`src/namelist_scan_mod.F90`), so a namelist with them runs on both models.
    """
    nml = schema.read(GPU_TEMPLATE)
    assert nml.tile_settings.tile_xcut == [0] * 64


def test_only_the_gpu_tier_takes_the_gpu_tuning_keys(tmp_path):
    """ucla-roms stops on an `&IMPLICIT_FS` key it does not declare, so the CPU tier
    refuses the GPU tuning keys before the run.
    """
    text = GPU_TEMPLATE.read_text().replace(
        "&IMPLICIT_FS", "&IMPLICIT_FS\nfs_gpu_opt = 471", 1
    )
    (tmp_path / "namelist.nml").write_text(text)
    gpu = RomsGpuNamelistV0_2_0.read(tmp_path / "namelist.nml")
    assert gpu.implicit_fs.fs_gpu_opt == 471
    with pytest.raises(ValidationError, match="fs_gpu_opt"):
        RomsNamelistV0_17_0.read(tmp_path / "namelist.nml")


@pytest.mark.parametrize("schema", [RomsNamelistV0_17_0, RomsGpuNamelistV0_2_0])
def test_the_gpu_only_groups_are_written_only_when_set(schema, tmp_path):
    """A namelist that does not set them is written as the ucla-roms template."""
    nml = schema.read(FIXTURES / "example_namelist_v0_17_0.nml")
    gpu_groups = {"tile_settings", "passive_tracers"}
    assert not gpu_groups & set(_written_groups(nml, tmp_path / "a.nml"))
    nml.passive_tracers.init_mode = "blob"
    nml.tile_settings.tile_balance = "uniform"
    assert gpu_groups <= set(_written_groups(nml, tmp_path / "b.nml"))


def test_a_single_tile_cut_reads_as_a_list(tmp_path):
    text = GPU_TEMPLATE.read_text().replace("tile_xcut = 64*0", "tile_xcut = 12")
    (tmp_path / "namelist.nml").write_text(text)
    assert RomsGpuNamelistV0_2_0.read(
        tmp_path / "namelist.nml"
    ).tile_settings.tile_xcut == [12]


def test_the_gpu_tuning_keys_are_written_only_when_set(tmp_path):
    nml = RomsGpuNamelistV0_2_0.read(GPU_TEMPLATE)
    assert not {
        k
        for k in _written_groups(nml, tmp_path / "a.nml")["implicit_fs"]
        if k.startswith("fs_gpu_")
    }
    nml.implicit_fs.fs_gpu_opt = 471
    assert "fs_gpu_opt" in _written_groups(nml, tmp_path / "b.nml")["implicit_fs"]


@pytest.mark.parametrize(
    ("schema", "gpu_keys"),
    [
        (RomsGpuNamelistV0_2_0, GPU_KEYS_0_2_0),
        (RomsGpuNamelistV0_3_0, GPU_KEYS_0_3_0),
    ],
)
def test_the_gpu_tier_models_only_keys_its_release_reads(schema, gpu_keys):
    """Every key the tier can write is one the release declares, in a group it reads."""
    unknown = {
        group: sorted(set(field.annotation.model_fields) - set(gpu_keys[group]))  # type: ignore[union-attr]
        for group, field in schema.model_fields.items()
    }
    assert {group: keys for group, keys in unknown.items() if keys} == {}


@pytest.mark.parametrize(
    ("schema", "gpu_keys", "sources"),
    [
        (
            RomsGpuNamelistV0_2_0,
            GPU_KEYS_0_2_0,
            ["example_namelist_v0_17_0.nml", GPU_TEMPLATE.name],
        ),
        (
            RomsGpuNamelistV0_3_0,
            GPU_KEYS_0_3_0,
            [GPU_TEMPLATE_0_3_0.name],
        ),
    ],
)
def test_the_namelist_written_for_a_gpu_release_has_no_name_it_stops_on(
    schema, gpu_keys, sources, tmp_path
):
    for source in sources:
        nml = schema.read(FIXTURES / source)
        written = _written_groups(nml, tmp_path / "namelist.nml")

        assert set(written) <= set(gpu_keys)
        unknown = {
            group: sorted(keys - set(gpu_keys[group]))
            for group, keys in written.items()
        }
        assert {group: keys for group, keys in unknown.items() if keys} == {}


def test_the_gpu_0_3_0_tier_is_the_0_18_0_namelist_without_lmd_vsmooth():
    """The GPU has no port of ucla-roms PR 571: it always smooths and stops on the key."""
    assert issubclass(RomsGpuNamelistV0_3_0, RomsNamelistV0_18_0)
    assert namelist_schema_release(RomsGpuNamelistV0_3_0) == (0, 18, 0)
    assert set(RomsGpuNamelistV0_3_0.model_fields) == set(
        RomsNamelistV0_18_0.model_fields
    )
    assert {"tile_settings", "passive_tracers", "tracer_advection_settings"} <= set(
        RomsGpuNamelistV0_3_0.model_fields
    )
    gpu_fs = RomsGpuNamelistV0_3_0.model_fields["implicit_fs"].annotation
    assert "fs_gpu_opt" in gpu_fs.model_fields  # type: ignore[union-attr]
    mixing = RomsGpuNamelistV0_3_0.model_fields["vertical_mixing_settings"].annotation
    cpu_mixing = RomsNamelistV0_18_0.model_fields["vertical_mixing_settings"].annotation
    assert set(cpu_mixing.model_fields) - set(mixing.model_fields) == {"lmd_vsmooth"}  # type: ignore[union-attr]


def test_the_gpu_0_3_0_template_reads_with_the_0_18_0_keys():
    nml = RomsGpuNamelistV0_3_0.read(GPU_TEMPLATE_0_3_0)
    assert nml.tile_settings.tile_xcut == [0] * 64
    assert nml.tracer_advection_settings.passive_horizontal == "u3"
    assert nml.marbl_biogeochemistry_settings.marbl_tendency_limit == "none"
    assert nml.surf_frc_settings.bulk_tair_height == 2.0


def test_the_gpu_0_3_0_tier_refuses_lmd_vsmooth_in_the_file_and_in_overrides():
    """The key stops the GPU at the read, so a namelist or a blueprint's
    ``namelist_overrides`` that has it is refused before the run.
    """
    (violation,) = RomsGpuNamelistV0_3_0.unknown_override_keys(
        {"vertical_mixing_settings": {"lmd_vsmooth": False}}
    )
    assert "vertical_mixing_settings" in violation
    assert (
        RomsNamelistV0_18_0.unknown_override_keys(
            {"vertical_mixing_settings": {"lmd_vsmooth": False}}
        )
        == []
    )
    with pytest.raises(ValidationError, match="lmd_vsmooth"):
        RomsGpuNamelistV0_3_0.read(FIXTURES / "example_namelist_v0_18_0.nml")


def test_a_namelist_written_for_another_reader_leaves_out_the_keys_it_lacks(tmp_path):
    """`write` with a ``reader`` drops a key of the reader's groups it does not model."""
    nml = RomsNamelistV0_18_0.read(FIXTURES / "example_namelist_v0_18_0.nml")
    assert (
        "lmd_vsmooth"
        in _written_groups(nml, tmp_path / "cpu.nml")["vertical_mixing_settings"]
    )
    nml.write(tmp_path / "gpu.nml", reader=RomsGpuNamelistV0_3_0)
    written = f90nml.read(str(tmp_path / "gpu.nml"))
    assert "lmd_vsmooth" not in written["vertical_mixing_settings"]
    assert "lmd_vsmooth" not in (tmp_path / "gpu.nml").read_text()
    assert RomsGpuNamelistV0_3_0.read(tmp_path / "gpu.nml").tile_settings


@pytest.mark.parametrize(
    ("group", "key"),
    [
        ("tracer_advection_settings", "passive_horizontal"),
        ("surf_frc_settings", "bulk_tair_height"),
        ("surf_frc_settings", "bulk_qair_height"),
        ("vertical_mixing_settings", "lmd_vsmooth"),
        ("marbl_biogeochemistry_settings", "marbl_tendency_limit"),
    ],
)
def test_the_gpu_tier_refuses_the_ucla_roms_0_18_0_keys(group, key):
    """roms-marbl-gpu 0.2.0 reads the 0.17.0 vocabulary and stops on a key it does
    not know, so the GPU tier has none of the keys ucla-roms 0.18.0 adds.
    """
    assert RomsNamelistV0_18_0.unknown_override_keys({group: {key: 1}}) == []
    (violation,) = RomsGpuNamelistV0_2_0.unknown_override_keys({group: {key: 1}})
    assert group in violation
    with pytest.raises(ValidationError, match=group):
        RomsGpuNamelistV0_2_0.read(FIXTURES / "example_namelist_v0_18_0.nml")
