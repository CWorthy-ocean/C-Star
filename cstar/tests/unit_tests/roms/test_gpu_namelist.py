"""Tests for the roms-marbl-gpu namelist tier selection in `cstar.roms.namelist`.

Every roms-marbl-gpu release up to v0.1.3-beta reads the ucla-roms 0.11.0 namelist
vocabulary (``NAMELIST_COMPAT``), so C-Star writes `RomsNamelistV0_11_0` for it
and never the 0.12/0.13 tiers, whose extra keys the GPU model rejects. From v0.2.0
(provisional: roms-marbl-gpu main is untagged) it reads the ucla-roms 0.17.0
namelist, the CPU model's own, so C-Star writes `RomsNamelistV0_17_0`.
"""

import json
import warnings
from pathlib import Path
from unittest import mock

import f90nml
import pytest

from cstar.roms.namelist import (
    GPU_NAMELIST_SCHEMA_REGISTRY,
    NEWEST_KNOWN_UCLA_ROMS_GPU,
    UCLA_ROMS_GPU_0_2_0,
    RomsNamelistV0_11_0,
    RomsNamelistV0_12_0,
    RomsNamelistV0_17_0,
    _parse_gpu_release,
    gpu_namelist_schema_for_ref,
    namelist_schema_named,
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


def test_registry_maps_releases_before_0_2_0_to_0_11_0_and_later_to_0_17_0():
    assert UCLA_ROMS_GPU_0_2_0 == (0, 2, 0)
    assert GPU_NAMELIST_SCHEMA_REGISTRY == (
        (None, UCLA_ROMS_GPU_0_2_0, RomsNamelistV0_11_0),
        (UCLA_ROMS_GPU_0_2_0, None, RomsNamelistV0_17_0),
    )
    assert NEWEST_KNOWN_UCLA_ROMS_GPU == UCLA_ROMS_GPU_0_2_0


@pytest.mark.parametrize("schema", [RomsNamelistV0_11_0, RomsNamelistV0_17_0])
def test_the_gpu_tiers_are_findable_by_name_for_a_build_record(schema):
    assert namelist_schema_named(schema.__name__) is schema


@pytest.mark.parametrize(
    "ref", ["v0.1.3-beta", "0.1.3-beta", "0.1.3", "v0.1.3", "v0.1.4-beta"]
)
def test_release_tags_before_0_2_0_select_the_0_11_0_tier_without_warning(ref, recwarn):
    assert gpu_namelist_schema_for_ref(ref) is RomsNamelistV0_11_0
    assert len(recwarn) == 0


@pytest.mark.parametrize("ref", ["v0.2.0-beta", "0.2.0", "v0.2.0", "v0.2.0-rc.1"])
def test_release_tags_from_0_2_0_select_the_0_17_0_tier_without_warning(ref, recwarn):
    assert gpu_namelist_schema_for_ref(ref) is RomsNamelistV0_17_0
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
    assert schema is RomsNamelistV0_17_0
    message = str(record[0].message)
    assert "roms-marbl-gpu" in message
    assert "RomsNamelistV0_17_0" in message
    assert "v0.1.3-beta" in message  # what to pin instead
    assert record[0].filename == __file__


def test_a_hash_without_a_clone_warns_and_never_asks_git():
    with (
        mock.patch("cstar.roms.namelist._describe_nearest_tag") as describe,
        pytest.warns(UserWarning, match=NOT_A_RELEASE),
    ):
        assert gpu_namelist_schema_for_ref(HASH) is RomsNamelistV0_17_0
    describe.assert_not_called()


@pytest.mark.parametrize("ref", ["v0.2.1-beta", "0.3.0", "v1.0.0", "v0.13.0", "0.12.0"])
def test_a_release_newer_than_known_warns_and_uses_the_last_entry(ref):
    """A ucla-roms-looking tag (``v0.13.0``) is just a newer roms-marbl-gpu one."""
    with pytest.warns(UserWarning, match=NEWER_THAN_KNOWN) as record:
        schema = gpu_namelist_schema_for_ref(ref)
    assert schema is RomsNamelistV0_17_0
    message = str(record[0].message)
    assert "RomsNamelistV0_17_0" in message
    assert "0.2.0" in message  # what to pin at or below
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
    """A commit on roms-marbl-gpu main resolves to v0.1.3-beta until main is tagged,
    so it gets the 0.11.0 tier, which main stops on: the warning says so, and a run
    of main pins the branch, which selects the newest tier.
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


def test_a_commit_on_the_0_2_0_release_selects_the_0_17_0_tier(recwarn):
    with mock.patch(
        "cstar.roms.namelist._describe_nearest_tag", return_value=("v0.2.0-beta", 0)
    ):
        schema = gpu_namelist_schema_for_ref(HASH, repo_path="/some/repo")
    assert schema is RomsNamelistV0_17_0
    assert len(recwarn) == 0


def test_a_commit_on_a_newer_release_warns_about_it():
    with (
        mock.patch(
            "cstar.roms.namelist._describe_nearest_tag", return_value=("v0.3.0-beta", 0)
        ),
        pytest.warns(UserWarning, match=NEWER_THAN_KNOWN) as record,
    ):
        schema = gpu_namelist_schema_for_ref(HASH, repo_path="/some/repo")
    assert schema is RomsNamelistV0_17_0
    assert "release v0.3.0-beta" in str(record[0].message)


@pytest.mark.parametrize("described", [None, ("not-semver", 0)])
def test_an_unresolvable_hash_warns_and_uses_the_last_entry(described):
    with (
        mock.patch("cstar.roms.namelist._describe_nearest_tag", return_value=described),
        pytest.warns(UserWarning, match=NOT_A_RELEASE),
    ):
        schema = gpu_namelist_schema_for_ref(HASH, repo_path="/some/repo")
    assert schema is RomsNamelistV0_17_0


def test_a_branch_is_never_resolved_through_the_clone():
    with (
        mock.patch("cstar.roms.namelist._describe_nearest_tag") as describe,
        pytest.warns(UserWarning, match=NOT_A_RELEASE),
    ):
        schema = gpu_namelist_schema_for_ref("main", repo_path="/some/repo")
    assert schema is RomsNamelistV0_17_0
    describe.assert_not_called()


@pytest.mark.parametrize(
    ("ref", "expected"),
    [
        ("v0.1.3-beta", RomsNamelistV0_11_0),
        ("v0.1.4-beta", RomsNamelistV0_11_0),
        ("v0.2.0-beta", RomsNamelistV0_17_0),
        (None, RomsNamelistV0_17_0),
        ("main", RomsNamelistV0_17_0),
        (HASH, RomsNamelistV0_17_0),
        ("0.12.0", RomsNamelistV0_17_0),
        ("v0.13.0", RomsNamelistV0_17_0),
        ("v9.9.9", RomsNamelistV0_17_0),
    ],
)
def test_the_gpu_gets_only_the_tiers_it_reads(ref, expected):
    """Up to v0.1.3-beta the 0.11.0 tier (0.12.0 and 0.13.0 add keys it stops on);
    from v0.2.0 the 0.17.0 tier, never one in between (``NAMELIST_COMPAT``).
    """
    with warnings.catch_warnings():
        warnings.simplefilter("ignore")
        schema = gpu_namelist_schema_for_ref(ref)
    assert schema is expected
    if expected is RomsNamelistV0_11_0:
        assert not issubclass(schema, RomsNamelistV0_12_0)


FIXTURES = Path(__file__).parent / "fixtures"
GPU_MAIN_KEYS: dict[str, list[str]] = json.loads(
    (FIXTURES / "gpu_main_namelist_keys.json").read_text()
)["groups"]
"""The namelist groups roms-marbl-gpu main (19e6557, C-Star's v0.2.0) reads, and
the keys it declares in each: a key outside them in a group it reads stops the
model at the read."""


def _written_groups(nml: RomsNamelistV0_17_0, path: Path) -> dict[str, set[str]]:
    """The groups and keys of `nml` as C-Star writes it to `path`."""
    nml.write(path)
    return {
        group.lower(): {key.lower() for key in keys}
        for group, keys in f90nml.read(str(path)).items()
    }


def test_the_0_17_0_tier_models_only_keys_gpu_main_reads():
    """Every key the 0.17.0 tier can write, in a group GPU main reads, is one it
    declares; the groups it does not read are skipped by the model.
    """
    unknown = {
        group: sorted(set(field.annotation.model_fields) - set(GPU_MAIN_KEYS[group]))  # type: ignore[union-attr]
        for group, field in RomsNamelistV0_17_0.model_fields.items()
        if group in GPU_MAIN_KEYS
    }
    assert {group: keys for group, keys in unknown.items() if keys} == {}


def test_the_namelist_written_for_gpu_main_has_no_key_it_stops_on(tmp_path):
    nml = RomsNamelistV0_17_0.read(FIXTURES / "example_namelist_v0_17_0.nml")
    written = _written_groups(nml, tmp_path / "namelist.nml")

    unknown = {
        group: sorted(keys - set(GPU_MAIN_KEYS[group]))
        for group, keys in written.items()
        if group in GPU_MAIN_KEYS
    }
    assert {group: keys for group, keys in unknown.items() if keys} == {}
    # main stops on the 0.11.0 name and needs the 0.17.0 switches
    assert "ub_tune" not in written["sponge_tune_settings"]
    assert "apply_sponge_tune" in written["sponge_tune_settings"]
    assert "use_marbl" in written["marbl_biogeochemistry_settings"]
    assert "parallel_io" in written["pio_settings"]
    assert {"sflx_corr", "qcorrection", "cflx_corr"} <= written["surf_frc_settings"]
