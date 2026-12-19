"""Tests for the versioned ROMS namelist schemas in `cstar.roms.namelist`."""

import logging
import re
from pathlib import Path
from unittest import mock

import f90nml
import pytest
import yaml
from pydantic import ValidationError

from cstar.base.utils import deep_merge
from cstar.roms.namelist import (
    FS_MODE_SPLIT,
    MAX_NML_TRACERS,
    NAMELIST_SCHEMA_REGISTRY,
    NEWEST_KNOWN_UCLA_ROMS,
    OFFLINE_STOP_PREFIX,
    RETIRED_IN_0_17_0,
    UNRELEASED_NAMELIST_SCHEMA,
    CdrLiteOutputSettings,
    CdrLiteSettings,
    CdrLiteSettingsV0_12_0,
    ExtractDataSettings,
    ExtractDataSettingsV0_12_0,
    ImplicitFsSettings,
    MarblBiogeochemistrySettingsV0_11_0,
    OfflineSettings,
    ParamSettings,
    ParamSettingsV0_4_0,
    PioSettings,
    PioSettingsV0_16_0,
    RetiredName,
    RomsNamelist,
    RomsNamelistBase,
    RomsNamelistOfflineV0_18_0,
    RomsNamelistV0_4_0,
    RomsNamelistV0_5_0,
    RomsNamelistV0_6_0,
    RomsNamelistV0_7_0,
    RomsNamelistV0_9_0,
    RomsNamelistV0_11_0,
    RomsNamelistV0_12_0,
    RomsNamelistV0_13_0,
    RomsNamelistV0_14_0,
    RomsNamelistV0_15_0,
    RomsNamelistV0_16_0,
    RomsNamelistV0_17_0,
    RomsNamelistV0_18_0,
    TracerAdvectionSettings,
    TsOutputSettingsV0_14_0,
    VSpongeSettingsV0_13_0,
    _parse_gpu_release,
    _parse_semver,
    check_supported_gpu_release,
    default_vertical_scheme,
    format_roms_version,
    is_commit_hash,
    namelist_schema_for_ref,
    namelist_schema_named,
    namelist_schema_release,
    offline_settings_problems,
    registered_namelist_schema,
    release_ref_for_remote,
    tracer_advection_problems,
)

OLD_NAMELIST = Path(__file__).parent / "fixtures" / "example_namelist.nml"
NEW_NAMELIST = Path(__file__).parent / "fixtures" / "example_namelist_v0_5_0.nml"
V0_6_0_NAMELIST = Path(__file__).parent / "fixtures" / "example_namelist_v0_6_0.nml"
V0_7_0_NAMELIST = Path(__file__).parent / "fixtures" / "example_namelist_v0_7_0.nml"
V0_9_0_NAMELIST = Path(__file__).parent / "fixtures" / "example_namelist_v0_9_0.nml"
V0_11_0_NAMELIST = Path(__file__).parent / "fixtures" / "example_namelist_v0_11_0.nml"
V0_12_0_NAMELIST = Path(__file__).parent / "fixtures" / "example_namelist_v0_12_0.nml"
V0_13_0_NAMELIST = Path(__file__).parent / "fixtures" / "example_namelist_v0_13_0.nml"
V0_14_0_NAMELIST = Path(__file__).parent / "fixtures" / "example_namelist_v0_14_0.nml"
V0_15_0_NAMELIST = Path(__file__).parent / "fixtures" / "example_namelist_v0_15_0.nml"
V0_16_0_NAMELIST = Path(__file__).parent / "fixtures" / "example_namelist_v0_16_0.nml"
V0_17_0_NAMELIST = Path(__file__).parent / "fixtures" / "example_namelist_v0_17_0.nml"
V0_18_0_NAMELIST = Path(__file__).parent / "fixtures" / "example_namelist_v0_18_0.nml"
OFFLINE_0_18_NAMELIST = (
    Path(__file__).parent / "fixtures" / "example_namelist_offline_0_18.nml"
)

PIO_SETTINGS_BLOCK = "&pio_settings\n    pio_stride = 1\n/\n\n"


@pytest.mark.parametrize(
    "checkout_target",
    ["0.0.1", "0.3.0", "v0.3.9"],
)
def test_namelist_schema_for_ref_pre_0_4_0(checkout_target):
    """Refs below the 0.4.0 breaking release select the unversioned `RomsNamelist`."""
    assert namelist_schema_for_ref(checkout_target) is RomsNamelist


@pytest.mark.parametrize(
    "checkout_target",
    ["0.4.0", "v0.4.0", "0.4.9", "v0.4.9"],
)
def test_namelist_schema_for_ref_0_4_0_range(checkout_target):
    """Refs in `[0.4.0, 0.5.0)` select `RomsNamelistV0_4_0`."""
    assert namelist_schema_for_ref(checkout_target) is RomsNamelistV0_4_0


@pytest.mark.parametrize(
    "checkout_target",
    ["0.5.0", "v0.5.0", "0.5.9"],
)
def test_namelist_schema_for_ref_0_5_0_range(checkout_target):
    """Refs in `[0.5.0, 0.6.0)` select `RomsNamelistV0_5_0`."""
    assert namelist_schema_for_ref(checkout_target) is RomsNamelistV0_5_0


@pytest.mark.parametrize(
    "checkout_target",
    ["0.6.0", "v0.6.0", "0.6.1", "0.6.9"],
)
def test_namelist_schema_for_ref_post_0_6_0(checkout_target):
    """Refs in `[0.6.0, 0.7.0)` select `RomsNamelistV0_6_0`."""
    assert namelist_schema_for_ref(checkout_target) is RomsNamelistV0_6_0


@pytest.mark.parametrize(
    "checkout_target",
    ["0.7.0", "v0.7.0", "0.7.3", "0.8.0", "0.8.5"],
)
def test_namelist_schema_for_ref_post_0_7_0(checkout_target):
    """Refs in `[0.7.0, 0.9.0)` select `RomsNamelistV0_7_0`."""
    assert namelist_schema_for_ref(checkout_target) is RomsNamelistV0_7_0


@pytest.mark.parametrize(
    "checkout_target",
    ["0.9.0", "v0.9.0", "0.9.3", "0.10.0", "0.10.1"],
)
def test_namelist_schema_for_ref_post_0_9_0(checkout_target):
    """Refs in `[0.9.0, 0.11.0)` select `RomsNamelistV0_9_0`."""
    assert namelist_schema_for_ref(checkout_target) is RomsNamelistV0_9_0


@pytest.mark.parametrize(
    "checkout_target",
    ["0.11.0", "v0.11.0", "0.11.4"],
)
def test_namelist_schema_for_ref_post_0_11_0(checkout_target):
    """Refs in `[0.11.0, 0.12.0)` select `RomsNamelistV0_11_0`."""
    assert namelist_schema_for_ref(checkout_target) is RomsNamelistV0_11_0


@pytest.mark.parametrize(
    "checkout_target",
    ["0.12.0", "v0.12.0", "0.12.4"],
)
def test_namelist_schema_for_ref_post_0_12_0(checkout_target):
    """Refs in `[0.12.0, 0.13.0)` select `RomsNamelistV0_12_0`."""
    assert namelist_schema_for_ref(checkout_target) is RomsNamelistV0_12_0


@pytest.mark.parametrize(
    "checkout_target",
    ["0.13.0", "v0.13.0", "0.13.1", "v0.13.5"],
)
def test_namelist_schema_for_ref_post_0_13_0(checkout_target):
    """Refs in `[0.13.0, 0.14.0)` select `RomsNamelistV0_13_0`."""
    assert namelist_schema_for_ref(checkout_target) is RomsNamelistV0_13_0


@pytest.mark.parametrize(
    "checkout_target",
    ["0.14.0", "v0.14.0", "0.14.3", "v0.14.9"],
)
def test_namelist_schema_for_ref_post_0_14_0(checkout_target):
    """Refs in `[0.14.0, 0.15.0)` select `RomsNamelistV0_14_0`."""
    assert namelist_schema_for_ref(checkout_target) is RomsNamelistV0_14_0


@pytest.mark.parametrize(
    "checkout_target",
    ["0.15.0", "v0.15.0", "0.15.2", "v0.15.9"],
)
def test_namelist_schema_for_ref_post_0_15_0(checkout_target):
    """Refs in `[0.15.0, 0.16.0)` select `RomsNamelistV0_15_0`."""
    assert namelist_schema_for_ref(checkout_target) is RomsNamelistV0_15_0


@pytest.mark.parametrize(
    "checkout_target",
    ["0.16.0", "v0.16.0", "0.16.2", "v0.16.9"],
)
def test_namelist_schema_for_ref_post_0_16_0(checkout_target):
    """Refs in `[0.16.0, 0.17.0)` select `RomsNamelistV0_16_0`."""
    assert namelist_schema_for_ref(checkout_target) is RomsNamelistV0_16_0


@pytest.mark.parametrize(
    "checkout_target",
    ["0.17.0", "v0.17.0", "0.17.2", "v0.17.9"],
)
def test_namelist_schema_for_ref_post_0_17_0(checkout_target):
    """Refs in `[0.17.0, 0.18.0)` select `RomsNamelistV0_17_0`."""
    assert namelist_schema_for_ref(checkout_target) is RomsNamelistV0_17_0


@pytest.mark.filterwarnings("ignore:ucla-roms release")
@pytest.mark.parametrize(
    "checkout_target",
    ["0.18.0", "v0.18.0", "0.18.2", "v0.19.0"],
)
def test_namelist_schema_for_ref_post_0_18_0(checkout_target):
    """Refs at or above 0.18.0 select `RomsNamelistV0_18_0` (newer releases
    too, with a warning: see the newer-than-known tests below).
    """
    assert namelist_schema_for_ref(checkout_target) is RomsNamelistV0_18_0


@pytest.mark.parametrize(
    "checkout_target",
    ["main", "roms_branch", "1.2", "v1.2.3.4", "0.18.0-offline", None],
)
def test_namelist_schema_for_ref_fallback_warns(checkout_target):
    """Refs that are neither a release tag nor a commit hash (a branch, a tag that
    is not X.Y.Z, nothing) select the unreleased-ref schema and warn about it.
    """
    with pytest.warns(
        UserWarning,
        match=rf"{RomsNamelistOfflineV0_18_0.__name__}.*use at your own risk",
    ):
        schema = namelist_schema_for_ref(checkout_target)
    assert schema is UNRELEASED_NAMELIST_SCHEMA is RomsNamelistOfflineV0_18_0


@pytest.mark.parametrize("checkout_target", ["abc123def456", "a" * 40])
def test_namelist_schema_for_ref_unresolved_hash_keeps_the_release_schema(
    checkout_target,
):
    """A commit hash is never the unreleased-ref schema: one that cannot be
    resolved to a release falls back to the last registry entry, with the warning.
    """
    with pytest.warns(UserWarning, match="use at your own risk"):
        schema = namelist_schema_for_ref(checkout_target)
    assert schema is RomsNamelistV0_18_0


def test_namelist_schema_for_ref_resolves_hash_at_release_tag(
    tagged_ucla_roms_clone,
    recwarn,
):
    """A commit hash sitting exactly on a release tag selects that release's
    schema, without any warning.
    """
    info = tagged_ucla_roms_clone
    assert (
        namelist_schema_for_ref(info["hash_0_4_2"], repo_path=info["repo"])
        is RomsNamelistV0_4_0
    )
    assert (
        namelist_schema_for_ref(info["hash_0_5_0"], repo_path=info["repo"])
        is RomsNamelistV0_5_0
    )
    assert len(recwarn) == 0


def test_namelist_schema_for_ref_resolves_hash_ahead_of_release_tag(
    tagged_ucla_roms_clone,
):
    """A commit hash between releases selects the nearest ancestor release's
    schema and warns that the commit may contain unreleased changes.

    The commit carries a non-release tag (``exp-marker``) that resolution
    must skip over in favor of the release tag ``0.4.2``.
    """
    info = tagged_ucla_roms_clone
    with pytest.warns(UserWarning, match="commit\\(s\\) after release 0.4.2"):
        schema = namelist_schema_for_ref(
            info["hash_after_0_4_2"], repo_path=info["repo"]
        )
    assert schema is RomsNamelistV0_4_0


def test_namelist_schema_for_ref_branch_ignores_repo_path(tagged_ucla_roms_clone):
    """A branch name is never resolved via the local clone: it falls back to
    the unreleased-ref schema with the use-at-your-own-risk warning even when a
    repo path is available.
    """
    info = tagged_ucla_roms_clone
    with pytest.warns(UserWarning, match="use at your own risk"):
        schema = namelist_schema_for_ref("main", repo_path=info["repo"])
    assert schema is RomsNamelistOfflineV0_18_0


def test_namelist_schema_for_ref_unresolvable_hash_falls_back():
    """A hash that resolves to a non-release tag (or fails to resolve) falls
    back to the latest schema with the use-at-your-own-risk warning.
    """
    with (
        mock.patch(
            "cstar.roms.namelist._describe_nearest_tag", return_value=("not-semver", 0)
        ),
        pytest.warns(UserWarning, match="use at your own risk"),
    ):
        schema = namelist_schema_for_ref("a" * 40, repo_path="/some/repo")
    assert schema is RomsNamelistV0_18_0

    with mock.patch("cstar.roms.namelist._describe_nearest_tag", return_value=None):
        with pytest.warns(UserWarning, match="use at your own risk"):
            schema = namelist_schema_for_ref("a" * 40, repo_path="/some/repo")
    assert schema is RomsNamelistV0_18_0


NEWER_THAN_KNOWN = "newer than the newest release this C-Star knows"
BUNDLED_MODEL_SPECS = sorted(
    (Path(__file__).parents[3] / "catalog" / "bundled" / "specs" / "ModelSpec").glob(
        "*.yaml"
    )
)


def _newer_than_known_records(caplog: pytest.LogCaptureFixture) -> list[str]:
    return [
        r.getMessage()
        for r in caplog.records
        if r.name == "cstar.roms.namelist" and NEWER_THAN_KNOWN in r.getMessage()
    ]


def test_newest_known_ucla_roms_not_behind_registry():
    """Adding a namelist tier bumps `NEWEST_KNOWN_UCLA_ROMS`: a release the
    registry has a tier for must never warn that C-Star does not know it.
    """
    last_lower = NAMELIST_SCHEMA_REGISTRY[-1][0]
    assert last_lower is not None
    assert last_lower <= NEWEST_KNOWN_UCLA_ROMS


def test_bundled_model_specs_are_found():
    """The parametrization below is not silently empty."""
    assert BUNDLED_MODEL_SPECS


@pytest.mark.parametrize("spec", BUNDLED_MODEL_SPECS, ids=lambda p: p.stem)
def test_bundled_model_specs_pin_known_releases(spec: Path):
    """Adopting a ucla-roms release as a bundled ModelSpec bumps
    `NEWEST_KNOWN_UCLA_ROMS`, so the shipped models never warn.
    """
    data = yaml.safe_load(spec.read_text())
    roms = data["code"]["roms"]
    ref = str(roms.get("commit") or roms.get("branch"))
    if data.get("application") == "ucla_roms_gpu":
        version = _parse_gpu_release(ref)
        assert version is not None, f"{spec.stem} pins no roms-marbl-gpu release: {ref}"
        check_supported_gpu_release(version, ref)
        return
    version = _parse_semver(ref)
    if version is not None:
        assert version <= NEWEST_KNOWN_UCLA_ROMS


def test_format_roms_version():
    assert format_roms_version((0, 12, 0)) == "0.12.0"


@pytest.mark.parametrize(
    "version",
    [
        (*NEWEST_KNOWN_UCLA_ROMS[:2], NEWEST_KNOWN_UCLA_ROMS[2] + 1),
        (NEWEST_KNOWN_UCLA_ROMS[0], NEWEST_KNOWN_UCLA_ROMS[1] + 1, 0),
        (NEWEST_KNOWN_UCLA_ROMS[0] + 1, 0, 0),
    ],
    ids=["patch", "minor", "major"],
)
def test_namelist_schema_for_ref_newer_than_known_release_warns(
    version: tuple[int, int, int], caplog: pytest.LogCaptureFixture
):
    """A release tag above `NEWEST_KNOWN_UCLA_ROMS` selects the latest schema
    with one warning and one log line naming the tag, the schema and the newest
    known release.
    """
    tag = format_roms_version(version)
    newest = format_roms_version(NEWEST_KNOWN_UCLA_ROMS)
    last_cls = NAMELIST_SCHEMA_REGISTRY[-1][2]
    with (
        caplog.at_level(logging.WARNING, logger="cstar.roms.namelist"),
        pytest.warns(UserWarning) as record,
    ):
        schema = namelist_schema_for_ref(f"v{tag}")

    assert schema is last_cls
    assert len(record) == 1
    message = str(record[0].message)
    assert f"ucla-roms release v{tag} is {NEWER_THAN_KNOWN} ({newest})" in message
    assert last_cls.__name__ in message
    assert record[0].filename == __file__
    assert _newer_than_known_records(caplog) == [message]


def test_namelist_schema_for_ref_newer_than_known_logs_once_per_release(
    caplog: pytest.LogCaptureFixture,
):
    """Logging ignores warning filters and the wizard reselects the schema on
    every rebuild, so each too-new release is logged once, however it is
    spelled; the warning repeats.
    """
    major = NEWEST_KNOWN_UCLA_ROMS[0] + 1
    with (
        caplog.at_level(logging.WARNING, logger="cstar.roms.namelist"),
        pytest.warns(UserWarning, match=NEWER_THAN_KNOWN) as record,
    ):
        namelist_schema_for_ref(f"{major}.0.0")
        namelist_schema_for_ref(f"v{major}.0.0")
        namelist_schema_for_ref(f"{major}.0.1")
    assert len(record) == 3
    assert len(_newer_than_known_records(caplog)) == 2


@pytest.mark.parametrize(
    "checkout_target",
    [
        format_roms_version(NEWEST_KNOWN_UCLA_ROMS),
        f"v{format_roms_version(NEWEST_KNOWN_UCLA_ROMS)}",
        format_roms_version(NAMELIST_SCHEMA_REGISTRY[-1][0]),  # type: ignore[arg-type]
    ],
)
def test_namelist_schema_for_ref_known_release_in_last_range_is_silent(
    checkout_target: str, recwarn: pytest.WarningsRecorder, caplog
):
    """A release inside the last range, up to the newest known one, selects
    the latest schema without any warning or log line.
    """
    with caplog.at_level(logging.WARNING, logger="cstar.roms.namelist"):
        schema = namelist_schema_for_ref(checkout_target)
    assert schema is NAMELIST_SCHEMA_REGISTRY[-1][2]
    assert len(recwarn) == 0
    assert not _newer_than_known_records(caplog)


def test_namelist_schema_for_ref_hash_at_newer_than_known_release_warns(
    caplog: pytest.LogCaptureFixture,
):
    """A commit hash whose nearest release tag is newer than the newest known
    release gets the same warning, naming both the hash and the tag.
    """
    tag = format_roms_version((NEWEST_KNOWN_UCLA_ROMS[0] + 1, 0, 0))
    with (
        mock.patch("cstar.roms.namelist._describe_nearest_tag", return_value=(tag, 0)),
        caplog.at_level(logging.WARNING, logger="cstar.roms.namelist"),
        pytest.warns(UserWarning) as record,
    ):
        schema = namelist_schema_for_ref("a" * 40, repo_path="/some/repo")

    assert schema is NAMELIST_SCHEMA_REGISTRY[-1][2]
    assert len(record) == 1
    message = str(record[0].message)
    assert f"commit {'a' * 40!r} (release {tag}) is {NEWER_THAN_KNOWN}" in message
    assert _newer_than_known_records(caplog) == [message]


def test_namelist_schema_for_ref_hash_ahead_of_newer_than_known_release_warns_twice():
    """A commit after a too-new release warns about both: the commits since
    the tag, and the tag being newer than C-Star knows.
    """
    tag = format_roms_version((NEWEST_KNOWN_UCLA_ROMS[0] + 1, 0, 0))
    with (
        mock.patch("cstar.roms.namelist._describe_nearest_tag", return_value=(tag, 3)),
        pytest.warns(UserWarning) as record,
    ):
        namelist_schema_for_ref("a" * 40, repo_path="/some/repo")

    messages = [str(w.message) for w in record]
    assert len(messages) == 2
    assert f"3 commit(s) after release {tag}" in messages[0]
    assert NEWER_THAN_KNOWN in messages[1]


def test_namelist_schema_for_ref_hash_at_known_release_is_silent(recwarn):
    """A commit hash on the newest known release does not warn."""
    with mock.patch(
        "cstar.roms.namelist._describe_nearest_tag",
        return_value=(format_roms_version(NEWEST_KNOWN_UCLA_ROMS), 0),
    ):
        namelist_schema_for_ref("a" * 40, repo_path="/some/repo")
    assert len(recwarn) == 0


def test_release_ref_for_remote_newer_than_known_tag_warns_on_selection():
    """Without a clone, the hash resolves to its tag silently; selecting the
    schema for that tag then warns that the release is newer than known.
    """
    tag = format_roms_version((NEWEST_KNOWN_UCLA_ROMS[0] + 1, 0, 0))
    with mock.patch(
        "cstar.roms.namelist._describe_remote_nearest_tag", return_value=(tag, 0)
    ):
        ref = release_ref_for_remote("/some/repo", "a" * 40)
    assert ref == tag
    with pytest.warns(UserWarning, match=f"release {tag} is {NEWER_THAN_KNOWN}"):
        namelist_schema_for_ref(ref)


@pytest.mark.parametrize(
    ("ref", "expected"),
    [
        ("65fdf96f", True),
        ("7b5a046c81b783979c6d9963c3800476b00f3a6f", True),
        ("0.10.1", False),
        ("v0.10.1", False),
        ("main", False),
        ("abc123", False),  # shorter than an abbreviated hash
        ("", False),
        (None, False),
    ],
)
def test_is_commit_hash(ref, expected):
    assert is_commit_hash(ref) is expected


def test_release_ref_for_remote_resolves_hash_at_release_tag(
    tagged_ucla_roms_clone, recwarn
):
    """A commit hash sitting exactly on a release tag resolves to that tag
    without a warning.
    """
    info = tagged_ucla_roms_clone
    assert release_ref_for_remote(str(info["repo"]), info["hash_0_4_2"]) == "0.4.2"
    assert release_ref_for_remote(str(info["repo"]), info["hash_0_5_0"]) == "0.5.0"
    assert len(recwarn) == 0


def test_release_ref_for_remote_warns_when_hash_is_ahead_of_release(
    tagged_ucla_roms_clone,
):
    """A commit hash between releases resolves to the nearest ancestor release
    tag, skipping the non-release ``exp-marker`` tag it carries, and warns.
    """
    info = tagged_ucla_roms_clone
    with pytest.warns(UserWarning, match="commit\\(s\\) after release 0.4.2"):
        ref = release_ref_for_remote(str(info["repo"]), info["hash_after_0_4_2"])
    assert ref == "0.4.2"


@pytest.mark.parametrize("checkout_target", ["main", "0.5.0", "v0.5.0", ""])
def test_release_ref_for_remote_leaves_non_hash_refs_alone(checkout_target, recwarn):
    """A tag, a branch or an empty ref comes back unchanged with no clone."""
    with mock.patch("cstar.roms.namelist._describe_remote_nearest_tag") as describe:
        assert (
            release_ref_for_remote("https://example.com/ucla-roms", checkout_target)
            == checkout_target
        )
    describe.assert_not_called()
    assert len(recwarn) == 0


def test_release_ref_for_remote_unreachable_location_warns_and_keeps_hash():
    """A hash that cannot be resolved (the unit-test network guard refuses an
    https remote) is returned as given, with the latest-schema fallback warning.
    """
    with pytest.warns(
        UserWarning,
        match=rf"Could not resolve .*{'a' * 40}.* latest known namelist schema "
        rf"\({RomsNamelistV0_18_0.__name__}\)",
    ):
        ref = release_ref_for_remote(
            "https://github.com/CWorthy-ocean/ucla-roms", "a" * 40
        )
    assert ref == "a" * 40


def test_release_ref_for_remote_unparseable_tag_warns_and_keeps_hash():
    """A resolution that yields a tag C-Star cannot parse falls back too."""
    with (
        mock.patch(
            "cstar.roms.namelist._describe_remote_nearest_tag",
            return_value=("1.2.3-rc1", 0),
        ),
        pytest.warns(UserWarning, match="Could not resolve"),
    ):
        ref = release_ref_for_remote("/some/repo", "a" * 40)
    assert ref == "a" * 40


def test_release_ref_for_remote_clones_once_per_location_and_ref():
    """Repeat calls for one ``(location, ref)`` reuse the first answer, a failed
    resolution included, and warn once; another location is resolved afresh.
    """
    with mock.patch(
        "cstar.roms.namelist._describe_remote_nearest_tag", return_value=None
    ) as describe:
        with pytest.warns(UserWarning, match="Could not resolve") as record:
            release_ref_for_remote("/some/repo", "a" * 40)
            release_ref_for_remote("/some/repo", "a" * 40)
        assert len(record) == 1
        assert describe.call_count == 1

        with pytest.warns(UserWarning, match="Could not resolve"):
            release_ref_for_remote("/other/repo", "a" * 40)
        assert describe.call_count == 2


def test_roms_namelist_round_trip():
    """`RomsNamelist.read` parses the pre-0.5.0 fixture and keeps `nrpf_rst`."""
    nml = RomsNamelist.read(OLD_NAMELIST)
    d = nml.to_f90nml_dict()
    assert "nrpf_rst" in d["basic_output_settings"]


def test_roms_namelist_v0_5_0_round_trip():
    """`RomsNamelistV0_5_0.read` parses the 0.5.0 fixture with the renamed keys."""
    nml = RomsNamelistV0_5_0.read(NEW_NAMELIST)
    d = nml.to_f90nml_dict()
    assert "output_period_particles" in d["particles_settings"]
    assert "nrpf_particles" in d["particles_settings"]
    assert "nrpf_rst" not in d["basic_output_settings"]


def test_roms_namelist_v0_6_0_round_trip():
    """`RomsNamelistV0_6_0.read` parses the 0.6.0 fixture, keeping the 0.5.0
    renamed keys and adding `pio_settings`.
    """
    nml = RomsNamelistV0_6_0.read(V0_6_0_NAMELIST)
    d = nml.to_f90nml_dict()
    assert "output_period_particles" in d["particles_settings"]
    assert "nrpf_particles" in d["particles_settings"]
    assert "nrpf_rst" not in d["basic_output_settings"]
    assert d["pio_settings"] == {"pio_stride": 1}


def test_roms_namelist_v0_5_0_rejects_old_fixture():
    """`RomsNamelistV0_5_0` is strict: the pre-0.5.0 fixture has now-extra/missing keys."""
    with pytest.raises(ValidationError):
        RomsNamelistV0_5_0.read(OLD_NAMELIST)


def test_roms_namelist_rejects_new_fixture():
    """`RomsNamelist` is strict: the 0.5.0 fixture has now-extra/missing keys."""
    with pytest.raises(ValidationError):
        RomsNamelist.read(NEW_NAMELIST)


def test_roms_namelist_v0_5_0_rejects_pio_settings_fixture():
    """`RomsNamelistV0_5_0` is strict: `&pio_settings` was added in 0.6.0, so a
    file carrying it (otherwise identical to the 0.5.0 fixture) is rejected as
    an unknown group.
    """
    with pytest.raises(ValidationError):
        RomsNamelistV0_5_0.read(V0_6_0_NAMELIST)


def test_roms_namelist_base_rejects_direct_use():
    """`RomsNamelistBase` refuses validation against itself.

    Its version-varying groups are typed as the loose common models, so using
    it directly would silently accept a namelist no ucla-roms version reads.
    """
    with pytest.raises(TypeError, match="not a usable schema"):
        RomsNamelistBase.read(OLD_NAMELIST)


def test_pio_settings_defaults_when_group_missing(tmp_path):
    """A 0.6.0-schema namelist without `&pio_settings` still validates,
    defaulting `pio_stride` to 1.
    """
    text = V0_6_0_NAMELIST.read_text()
    assert PIO_SETTINGS_BLOCK in text
    trimmed = tmp_path / "no_pio_settings.nml"
    trimmed.write_text(text.replace(PIO_SETTINGS_BLOCK, ""))

    nml = RomsNamelistV0_6_0.read(trimmed)
    assert nml.pio_settings.pio_stride == 1


def test_pio_settings_reads_and_round_trips_through_write(tmp_path):
    """`pio_settings.pio_stride` reads from the 0.6.0 fixture and a modified
    value round-trips through `write`.
    """
    nml = RomsNamelistV0_6_0.read(V0_6_0_NAMELIST)
    assert nml.pio_settings.pio_stride == 1

    nml.pio_settings.pio_stride = 4
    out = tmp_path / "namelist.nml"
    nml.write(out)

    reread = RomsNamelistV0_6_0.read(out)
    assert reread.pio_settings.pio_stride == 4


def test_pio_settings_always_written_even_when_constructed_without_it(tmp_path):
    """`pio_settings` is present in written output even when the model was
    constructed without an explicit `&pio_settings` group (using the default).
    """
    text = V0_6_0_NAMELIST.read_text().replace(PIO_SETTINGS_BLOCK, "")
    trimmed = tmp_path / "no_pio_settings.nml"
    trimmed.write_text(text)

    nml = RomsNamelistV0_6_0.read(trimmed)
    d = nml.to_f90nml_dict()
    assert d["pio_settings"] == {"pio_stride": 1}


def test_pio_settings_rejects_non_positive_stride():
    """`pio_stride` must be >= 1."""
    with pytest.raises(ValidationError):
        PioSettings(pio_stride=0)


def test_pio_settings_stride_defaults_to_one_and_accepts_none():
    """An unset stride is allowed; an absent key keeps the default of 1."""
    assert PioSettings().pio_stride == 1
    assert PioSettings(pio_stride=None).pio_stride is None


def test_pio_settings_empty_stride_round_trips_as_none(tmp_path):
    """`pio_stride = ,` (Fortran's empty value) reads as None and writes back."""
    text = V0_15_0_NAMELIST.read_text()
    assert "pio_stride" in text
    src = tmp_path / "empty_stride.nml"
    src.write_text(re.sub(r"pio_stride\s*=\s*\d+", "pio_stride = ,", text))

    nml = RomsNamelistV0_15_0.read(src)
    assert nml.pio_settings.pio_stride is None

    out = tmp_path / "namelist.nml"
    nml.write(out)
    assert re.search(r"pio_stride\s*=\s*,", out.read_text())
    assert RomsNamelistV0_15_0.read(out).pio_settings.pio_stride is None


def test_roms_namelist_v0_7_0_round_trip(tmp_path):
    """`RomsNamelistV0_7_0.read` parses the 0.7.0 fixture, and a read -> write
    -> read round trip reproduces the same model.
    """
    nml = RomsNamelistV0_7_0.read(V0_7_0_NAMELIST)

    out = tmp_path / "namelist.nml"
    nml.write(out)
    reread = RomsNamelistV0_7_0.read(out)

    assert reread == nml


def test_roms_namelist_v0_6_0_rejects_v0_7_0_fixture():
    """`RomsNamelistV0_6_0` is strict: the 0.7.0 fixture carries the two new
    CDR output groups, so it is rejected as unknown extra groups.
    """
    with pytest.raises(ValidationError):
        RomsNamelistV0_6_0.read(V0_7_0_NAMELIST)


def test_cdr_output_settings_default_when_groups_missing():
    """A 0.6.0-schema namelist without `&cdr_tracer_output_settings` or
    `&cdr_gas_exch_output_settings` still validates under `RomsNamelistV0_7_0`,
    defaulting both groups to their ucla-roms reference values.
    """
    nml = RomsNamelistV0_7_0.read(V0_6_0_NAMELIST)

    assert nml.cdr_tracer_output_settings.do_cdr_tracer_output is False
    assert nml.cdr_tracer_output_settings.wrt_cdr_trc_avg is True
    assert nml.cdr_tracer_output_settings.nrpf_cdr_trc == 4
    assert nml.cdr_gas_exch_output_settings.do_cdr_gas_exch_output is False
    assert nml.cdr_gas_exch_output_settings.wrt_cdr_gas_avg is True
    assert nml.cdr_gas_exch_output_settings.nrpf_cdr_gas == 4


def test_cdr_output_settings_always_written_even_when_constructed_without_them():
    """Both new CDR output groups are present in written output even when the
    model was constructed without explicit groups (using the defaults).
    """
    nml = RomsNamelistV0_7_0.read(V0_6_0_NAMELIST)
    d = nml.to_f90nml_dict()

    assert d["cdr_tracer_output_settings"]["do_cdr_tracer_output"] is False
    assert d["cdr_tracer_output_settings"]["nrpf_cdr_trc"] == 4
    assert d["cdr_gas_exch_output_settings"]["do_cdr_gas_exch_output"] is False
    assert d["cdr_gas_exch_output_settings"]["nrpf_cdr_gas"] == 4


def test_roms_namelist_v0_9_0_round_trip(tmp_path):
    """`RomsNamelistV0_9_0.read` parses the 0.9.0 fixture, and a read -> write
    -> read round trip reproduces the same model.
    """
    nml = RomsNamelistV0_9_0.read(V0_9_0_NAMELIST)
    assert nml.cdr_lite_output_settings.do_cdr_lite_output is False
    assert nml.cdr_lite_output_settings.wrt_gas_exchange is False
    assert nml.cdr_lite_settings.cdr_online_carbonate_sensitivity is False

    out = tmp_path / "namelist.nml"
    nml.write(out)
    reread = RomsNamelistV0_9_0.read(out)

    assert reread == nml


def test_roms_namelist_v0_9_0_rejects_v0_7_0_fixture():
    """`RomsNamelistV0_9_0` is strict: ucla-roms 0.9.0 renamed
    `&cdr_tracer_output_settings` to `&cdr_lite_output_settings`, so the 0.7.0
    fixture is rejected for the old group.
    """
    with pytest.raises(ValidationError, match="cdr_tracer_output_settings"):
        RomsNamelistV0_9_0.read(V0_7_0_NAMELIST)


def test_roms_namelist_v0_7_0_rejects_v0_9_0_fixture():
    """`RomsNamelistV0_7_0` is strict: the 0.9.0 fixture carries the renamed and
    new CDR_LITE groups, which it rejects as unknown.
    """
    with pytest.raises(ValidationError, match="cdr_lite_output_settings"):
        RomsNamelistV0_7_0.read(V0_9_0_NAMELIST)


def test_roms_namelist_v0_9_0_does_not_write_cdr_tracer_group():
    """`RomsNamelistV0_9_0` never carries the pre-0.9.0 tracer output group, so
    it cannot be written into a 0.9.0 namelist.
    """
    assert "cdr_tracer_output_settings" not in RomsNamelistV0_9_0.model_fields
    nml = RomsNamelistV0_9_0.read(V0_9_0_NAMELIST)
    assert "cdr_tracer_output_settings" not in nml.to_f90nml_dict()


def test_roms_namelist_v0_11_0_round_trip(tmp_path):
    """`RomsNamelistV0_11_0.read` parses the 0.11.0 fixture (keys spelled
    `use_constant_Fe`/`constant_Fe_value`, as ROMS does), and a read -> write ->
    read round trip reproduces the same model with the keys lowercased.
    """
    nml = RomsNamelistV0_11_0.read(V0_11_0_NAMELIST)
    assert nml.marbl_biogeochemistry_settings.use_constant_fe is True
    assert nml.marbl_biogeochemistry_settings.constant_fe_value == 5e-4

    out = tmp_path / "namelist.nml"
    nml.write(out)
    written = out.read_text()
    assert "use_constant_fe = .true." in written
    assert "constant_fe_value" in written
    reread = RomsNamelistV0_11_0.read(out)

    assert reread == nml


def test_roms_namelist_v0_9_0_rejects_v0_11_0_fixture():
    """`RomsNamelistV0_9_0` is strict: ucla-roms releases before 0.11.0 stop on
    the constant-iron keys, so the schema for them rejects the 0.11.0 fixture.
    """
    with pytest.raises(ValidationError, match="use_constant_fe"):
        RomsNamelistV0_9_0.read(V0_11_0_NAMELIST)


def test_roms_namelist_v0_11_0_constant_fe_defaults_and_always_written():
    """A 0.9.0 namelist without the keys still validates under
    `RomsNamelistV0_11_0`, defaulting to the ucla-roms reference values, and
    both keys are written regardless.
    """
    nml = RomsNamelistV0_11_0.read(V0_9_0_NAMELIST)
    marbl = nml.marbl_biogeochemistry_settings
    assert marbl.use_constant_fe is False
    assert marbl.constant_fe_value == 3.0e-3

    written = nml.to_f90nml_dict()["marbl_biogeochemistry_settings"]
    assert written["use_constant_fe"] is False
    assert written["constant_fe_value"] == 3.0e-3


def test_roms_namelist_v0_9_0_does_not_write_constant_fe():
    """`RomsNamelistV0_9_0` carries no constant-iron keys, so it cannot write them."""
    nml = RomsNamelistV0_9_0.read(V0_9_0_NAMELIST)
    written = nml.to_f90nml_dict()["marbl_biogeochemistry_settings"]
    assert "use_constant_fe" not in written
    assert "constant_fe_value" not in written


def test_roms_namelist_v0_12_0_round_trip(tmp_path):
    """`RomsNamelistV0_12_0.read` parses the 0.12.0 fixture, whose time
    interpolation is switched off, and a read -> write -> read round trip
    reproduces the same model.
    """
    nml = RomsNamelistV0_12_0.read(V0_12_0_NAMELIST)
    assert isinstance(nml.cdr_lite_settings, CdrLiteSettingsV0_12_0)
    assert nml.cdr_lite_settings.cdr_carbonate_sensitivity_time_interpolation is False
    assert isinstance(nml.extract_data_settings, ExtractDataSettingsV0_12_0)

    out = tmp_path / "namelist.nml"
    nml.write(out)
    assert "cdr_carbonate_sensitivity_time_interpolation = .false." in out.read_text()
    assert RomsNamelistV0_12_0.read(out) == nml


def test_roms_namelist_v0_11_0_rejects_v0_12_0_fixture():
    """`RomsNamelistV0_11_0` is strict: ucla-roms before 0.12.0 stops on the
    time-interpolation key, so the 0.11.0 schema rejects it and never writes it.
    """
    with pytest.raises(
        ValidationError, match="cdr_carbonate_sensitivity_time_interpolation"
    ):
        RomsNamelistV0_11_0.read(V0_12_0_NAMELIST)
    written = RomsNamelistV0_11_0.read(V0_11_0_NAMELIST).to_f90nml_dict()
    assert (
        "cdr_carbonate_sensitivity_time_interpolation"
        not in written["cdr_lite_settings"]
    )


def test_roms_namelist_v0_12_0_time_interpolation_defaults_and_always_written():
    """A 0.11.0 namelist without the key still validates under
    `RomsNamelistV0_12_0`, defaulting to interpolation on (what earlier
    releases always did), and the written namelist carries it.
    """
    nml = RomsNamelistV0_12_0.read(V0_11_0_NAMELIST)
    assert nml.cdr_lite_settings.cdr_carbonate_sensitivity_time_interpolation is True
    written = nml.to_f90nml_dict()["cdr_lite_settings"]
    assert written["cdr_carbonate_sensitivity_time_interpolation"] is True


def test_roms_namelist_v0_13_0_round_trip(tmp_path):
    """`RomsNamelistV0_13_0.read` parses the 0.13.0 fixture, whose sponge is on
    currents only, and a read -> write -> read round trip reproduces the same
    model.
    """
    nml = RomsNamelistV0_13_0.read(V0_13_0_NAMELIST)
    assert isinstance(nml.v_sponge_settings, VSpongeSettingsV0_13_0)
    assert nml.v_sponge_settings.v_sponge_trc == 0.0

    out = tmp_path / "namelist.nml"
    nml.write(out)
    assert "v_sponge_trc = 0.0" in out.read_text()
    assert RomsNamelistV0_13_0.read(out) == nml


def test_roms_namelist_v0_12_0_rejects_v0_13_0_fixture():
    """`RomsNamelistV0_12_0` is strict: ucla-roms before 0.13.0 stops on
    `v_sponge_trc`, so the 0.12.0 schema rejects it and never writes it.
    """
    with pytest.raises(ValidationError, match="v_sponge_trc"):
        RomsNamelistV0_12_0.read(V0_13_0_NAMELIST)
    written = RomsNamelistV0_12_0.read(V0_12_0_NAMELIST).to_f90nml_dict()
    assert "v_sponge_trc" not in written["v_sponge_settings"]


def test_roms_namelist_v0_13_0_v_sponge_trc_defaults_and_always_written():
    """A 0.12.0 namelist without the key still validates under
    `RomsNamelistV0_13_0`, defaulting to -1 (tracers get `v_sponge`, what earlier
    releases always did), and the written namelist carries it.
    """
    nml = RomsNamelistV0_13_0.read(V0_12_0_NAMELIST)
    assert nml.v_sponge_settings.v_sponge_trc == -1.0
    assert nml.to_f90nml_dict()["v_sponge_settings"]["v_sponge_trc"] == -1.0


@pytest.mark.parametrize("value", [-1.0, -5.0, 0.0, 400.0])
def test_roms_namelist_v0_13_0_v_sponge_trc_has_no_bounds(value):
    """ROMS reads any value (negative means "same as `v_sponge`"), so the schema
    bounds none.
    """
    assert (
        VSpongeSettingsV0_13_0(v_sponge=1.0, v_sponge_trc=value).v_sponge_trc == value
    )


def test_roms_namelist_v0_14_0_round_trip(tmp_path):
    """`RomsNamelistV0_14_0.read` parses the 0.14.0 fixture, which writes `temp`
    (but not `salt`) to the averages file, and a read -> write -> read round trip
    reproduces the same model.
    """
    nml = RomsNamelistV0_14_0.read(V0_14_0_NAMELIST)
    assert isinstance(nml.ts_output_settings, TsOutputSettingsV0_14_0)
    assert nml.ts_output_settings.wrt_avg_temp is True
    assert nml.ts_output_settings.wrt_avg_salt is False

    out = tmp_path / "namelist.nml"
    nml.write(out)
    assert "wrt_avg_temp = .true." in out.read_text()
    assert "wrt_avg_salt = .false." in out.read_text()
    assert RomsNamelistV0_14_0.read(out) == nml


def test_roms_namelist_v0_13_0_rejects_v0_14_0_fixture():
    """`RomsNamelistV0_13_0` is strict: ucla-roms before 0.14.0 stops on
    `wrt_avg_temp` and `wrt_avg_salt`, so the 0.13.0 schema rejects them and never
    writes them.
    """
    with pytest.raises(ValidationError, match="wrt_avg_temp"):
        RomsNamelistV0_13_0.read(V0_14_0_NAMELIST)
    written = RomsNamelistV0_13_0.read(V0_13_0_NAMELIST).to_f90nml_dict()
    assert "wrt_avg_temp" not in written["ts_output_settings"]
    assert "wrt_avg_salt" not in written["ts_output_settings"]


def test_roms_namelist_v0_14_0_wrt_avg_defaults_and_always_written():
    """A 0.13.0 namelist without the keys still validates under
    `RomsNamelistV0_14_0`, both defaulting to false (the Fortran initializers, so
    it runs as before), and the written namelist carries them.
    """
    nml = RomsNamelistV0_14_0.read(V0_13_0_NAMELIST)
    assert nml.ts_output_settings.wrt_avg_temp is False
    assert nml.ts_output_settings.wrt_avg_salt is False
    written = nml.to_f90nml_dict()["ts_output_settings"]
    assert written["wrt_avg_temp"] is False
    assert written["wrt_avg_salt"] is False


def test_roms_namelist_v0_15_0_round_trip(tmp_path):
    """`RomsNamelistV0_15_0.read` parses the 0.15.0 fixture, and a read -> write ->
    read round trip reproduces the same model.
    """
    nml = RomsNamelistV0_15_0.read(V0_15_0_NAMELIST)
    assert isinstance(nml.implicit_fs, ImplicitFsSettings)
    assert nml.implicit_fs.fs_mode == "split"

    out = tmp_path / "namelist.nml"
    nml.write(out)
    assert "&implicit_fs" in out.read_text()
    assert RomsNamelistV0_15_0.read(out) == nml


def test_roms_namelist_v0_14_0_rejects_v0_15_0_fixture():
    """`RomsNamelistV0_14_0` is strict: ucla-roms before 0.15.0 stops on the
    `&IMPLICIT_FS` group, so the 0.14.0 schema rejects it and never writes it.
    """
    with pytest.raises(ValidationError, match="implicit_fs"):
        RomsNamelistV0_14_0.read(V0_15_0_NAMELIST)
    written = RomsNamelistV0_14_0.read(V0_14_0_NAMELIST).to_f90nml_dict()
    assert "implicit_fs" not in written


def test_roms_namelist_v0_15_0_implicit_fs_defaults_and_always_written():
    """A 0.14.0 namelist without the group still validates under
    `RomsNamelistV0_15_0`, with the Fortran initializers (`split` mode, so it runs
    as before), and the written namelist carries the group.
    """
    nml = RomsNamelistV0_15_0.read(V0_14_0_NAMELIST)
    assert nml.implicit_fs == ImplicitFsSettings(
        fs_mode="split", fs_nsub=2, fs_rho_inf=0.5, fs_tol=1.0e-8, fs_verbose=0
    )
    assert nml.implicit_fs.fs_mode == FS_MODE_SPLIT
    written = nml.to_f90nml_dict()["implicit_fs"]
    assert written == {
        "fs_mode": "split",
        "fs_nsub": 2,
        "fs_rho_inf": 0.5,
        "fs_tol": 1.0e-8,
        "fs_verbose": 0,
    }


def test_roms_namelist_v0_16_0_round_trip(tmp_path):
    """`RomsNamelistV0_16_0.read` parses the 0.16.0 fixture, and a read -> write ->
    read round trip reproduces the same model.
    """
    nml = RomsNamelistV0_16_0.read(V0_16_0_NAMELIST)
    assert isinstance(nml.pio_settings, PioSettingsV0_16_0)
    assert nml.pio_settings.pio_direct_read == "on"

    out = tmp_path / "namelist.nml"
    nml.write(out)
    assert re.search(r"pio_direct_read\s*=\s*'on'", out.read_text())
    assert RomsNamelistV0_16_0.read(out) == nml


def test_roms_namelist_v0_15_0_rejects_v0_16_0_fixture():
    """`RomsNamelistV0_15_0` is strict: ucla-roms before 0.16.0 stops on an unknown
    key in `&PIO_SETTINGS`, so the 0.15.0 schema rejects it and never writes it.
    """
    with pytest.raises(ValidationError, match="pio_direct_read"):
        RomsNamelistV0_15_0.read(V0_16_0_NAMELIST)
    written = RomsNamelistV0_15_0.read(V0_15_0_NAMELIST).to_f90nml_dict()
    assert "pio_direct_read" not in written["pio_settings"]


def test_roms_namelist_v0_16_0_pio_direct_read_defaults_and_always_written():
    """A 0.15.0 namelist without the key still validates under
    `RomsNamelistV0_16_0`, with the Fortran initializer (`on`), and the written
    namelist carries the key.
    """
    nml = RomsNamelistV0_16_0.read(V0_15_0_NAMELIST)
    assert nml.pio_settings.pio_direct_read == "on"
    assert nml.to_f90nml_dict()["pio_settings"]["pio_direct_read"] == "on"


@pytest.mark.parametrize("value", ["off", "verify"])
def test_pio_settings_v0_16_0_accepts_the_other_read_modes(value):
    """`off` and `verify` load and are written as given."""
    settings = PioSettingsV0_16_0(pio_direct_read=value)
    assert settings.pio_direct_read == value


@pytest.mark.parametrize("value", ["On", "true", "", "direct"])
def test_pio_settings_v0_16_0_rejects_values_ucla_roms_stops_on(value):
    """ROMS stops on any value but exactly `on`, `off` or `verify`."""
    with pytest.raises(ValidationError):
        PioSettingsV0_16_0(pio_direct_read=value)


# ---------------------------------------------------------------------------
# ucla-roms 0.17.0: the reorganized namelist (template `src/namelist.nml`)
# ---------------------------------------------------------------------------
#: The groups ROMS requires, and the keys it requires in them, with values.
V0_17_0_REQUIRED: dict[str, dict[str, object]] = {
    "simulation_name_settings": {},
    "time_stepping": {"ntimes": 20, "dt": 40, "ndtfast": 30},
    "param_settings": {"llm": 199, "mmm": 99, "nz": 50},
    "grid_settings": {"grdname": "grid.nc"},
    "s_coord": {"theta_s": 6.0, "theta_b": 6.0, "hc": 25.0},
    "initial_conditions": {"inifile": "ini.nc"},
    "eos_settings": {"rho0": 1027.5},
    "bottom_drag_settings": {"rdrg": 0.0, "rdrg2": 1.0e-3, "zob": 1.0e-2},
}
UNSET_RATE = -9.99e30
UNSET_EOS_COEFFICIENT = -9.99e33


def _minimal_v0_17_0() -> dict:
    """A namelist of the eight required groups and the keys ROMS requires."""
    return {group: dict(keys) for group, keys in V0_17_0_REQUIRED.items()}


def _template_notes(
    path: Path = V0_17_0_NAMELIST,
) -> tuple[list[str], dict[str, dict[str, str]]]:
    """The groups of the template namelist in order, and per group each key's
    comment (lowercase keys), which says "(required ...)" for a key without default.
    """
    order: list[str] = []
    notes: dict[str, dict[str, str]] = {}
    group = None
    for line in path.read_text().splitlines():
        if match := re.match(r"&(\w+)", line):
            group = match.group(1).lower()
            order.append(group)
            notes[group] = {}
        elif line.strip() == "/":
            group = None
        elif group and (match := re.match(r"\s*(\w+)\s*=[^!]*(!(.*))?$", line)):
            notes[group][match.group(1).lower()] = (match.group(3) or "").strip()
    return order, notes


TEMPLATE_ORDER, TEMPLATE_NOTES = _template_notes()
TEMPLATE_ORDER_V0_18_0, TEMPLATE_NOTES_V0_18_0 = _template_notes(V0_18_0_NAMELIST)


def _template_values() -> dict[str, dict]:
    """The template namelist as plain dicts."""
    return _fixture_dict(V0_17_0_NAMELIST)


def _fixture_dict(path: Path) -> dict:
    """A namelist fixture as a plain dict (what a blueprint's namelist holds)."""
    return {k: dict(v) for k, v in f90nml.read(str(path)).items()}


#: roms-marbl-gpu's groups, which ucla-roms 0.17.0 accepts and ignores (its
#: ``src/namelist_scan_mod.F90`` lists them): the tier has them so that one namelist
#: serves both models; they are written only when set.
GPU_ONLY_GROUPS = {"tile_settings", "passive_tracers"}


def test_v0_17_0_names_equal_the_template():
    """The tier has exactly the template's groups and keys, and roms-marbl-gpu's
    groups that ucla-roms ignores.
    """
    assert (
        set(RomsNamelistV0_17_0.model_fields) == set(TEMPLATE_ORDER) | GPU_ONLY_GROUPS
    )
    for group, notes in TEMPLATE_NOTES.items():
        annotation = RomsNamelistV0_17_0.model_fields[group].annotation
        assert annotation is not None
        assert set(annotation.model_fields) == set(notes), group


def test_v0_17_0_template_validates_and_round_trips(tmp_path):
    """The template validates as it is, and a write -> read round trip is lossless."""
    nml = RomsNamelistV0_17_0.read(V0_17_0_NAMELIST)
    out = tmp_path / "namelist.nml"
    nml.write(out)
    assert RomsNamelistV0_17_0.read(out) == nml
    assert RomsNamelistV0_17_0.reads_cppdefs_opt is False
    assert "reads_cppdefs_opt" not in nml.model_dump()


def _as_list(value):
    return value if isinstance(value, list) else [value]


#: The template shows an example for these; the Fortran has no default (they start
#: unset), so the model's default is "not set", not the template's value.
NO_DEFAULT_IN_ROMS = {("zslice_settings", "vecdep"), ("zslice_settings", "trc2zsc")}


def test_v0_17_0_defaults_equal_the_template():
    """A key the template does not mark "(required ...)" has the template's value
    as its default; a key whose value is the unset sentinel has None.
    """
    # A group left out means no surface forcing; present, its key defaults to 'bulk'.
    nml = RomsNamelistV0_17_0.model_validate(
        {**_minimal_v0_17_0(), "surf_frc_settings": {}}
    )
    template = _template_values()
    checked = 0
    for group, notes in TEMPLATE_NOTES.items():
        for key, note in notes.items():
            if note.startswith("(required"):
                continue
            if (group, key) in NO_DEFAULT_IN_ROMS:
                continue
            value = getattr(getattr(nml, group), key)
            expected = template[group][key]
            if expected in (UNSET_RATE, UNSET_EOS_COEFFICIENT):
                assert value is None, (group, key)
            elif isinstance(value, list):
                assert value == [e for e in _as_list(expected) if e != ""], (group, key)
            else:
                assert value == expected, (group, key)
            checked += 1
    assert checked > 200


def test_v0_17_0_minimal_namelist_validates_and_omits_unset_keys():
    """The eight required groups with their required keys are a namelist; the
    keys that are not set are not written, and the written one reads back.
    """
    nml = RomsNamelistV0_17_0.model_validate(_minimal_v0_17_0())
    written = nml.to_f90nml_dict()
    assert "tcoef" not in written["eos_settings"]
    assert "dsssdt" not in written["surface_restoring_settings"]
    assert written["cdr_frc_settings"]["cdr_forcing_type"] == ""
    assert written["pio_settings"]["pio_stride"] == 1
    assert RomsNamelistV0_17_0.from_f90nml(f90nml.Namelist(written)) == nml


def test_v0_17_0_unset_pio_stride_is_still_written_empty():
    """`pio_stride = ,` is a value the model writes (C-Star fills it at launch); it
    is the one key whose `None` is written.
    """
    data = _minimal_v0_17_0()
    data["pio_settings"] = {"pio_stride": None}
    written = RomsNamelistV0_17_0.model_validate(data).to_f90nml_dict()
    assert written["pio_settings"] == {"pio_stride": None, "pio_direct_read": "on"}


@pytest.mark.parametrize("group", list(V0_17_0_REQUIRED))
def test_v0_17_0_refuses_a_missing_required_group(group):
    data = _minimal_v0_17_0()
    del data[group]
    with pytest.raises(ValidationError, match=rf"{group}\s+Field required"):
        RomsNamelistV0_17_0.model_validate(data)


@pytest.mark.parametrize(
    ("group", "key"),
    [
        (group, key)
        for group, keys in V0_17_0_REQUIRED.items()
        for key in keys
        if key != "ndtfast"
    ],
)
def test_v0_17_0_refuses_a_missing_required_key(group, key):
    data = _minimal_v0_17_0()
    del data[group][key]
    with pytest.raises(ValidationError, match=key):
        RomsNamelistV0_17_0.model_validate(data)


def test_v0_17_0_optional_groups_may_be_left_out():
    """Every group but the eight is optional, and so is every key without a note."""
    data = _minimal_v0_17_0()
    assert set(TEMPLATE_ORDER) - set(data) > set()
    nml = RomsNamelistV0_17_0.model_validate(data)
    for group in set(TEMPLATE_ORDER) - set(data):
        assert getattr(nml, group) is not None


def test_v0_17_0_ndtfast_is_required_unless_the_free_surface_is_implicit():
    data = _minimal_v0_17_0()
    del data["time_stepping"]["ndtfast"]
    with pytest.raises(ValidationError, match="time_stepping.ndtfast is required"):
        RomsNamelistV0_17_0.model_validate(data)
    data["implicit_fs"] = {"fs_mode": "implicit"}
    assert RomsNamelistV0_17_0.model_validate(data).time_stepping.ndtfast is None
    data["implicit_fs"] = {"fs_mode": "split"}
    with pytest.raises(ValidationError, match="time_stepping.ndtfast is required"):
        RomsNamelistV0_17_0.model_validate(data)


@pytest.mark.parametrize(
    ("salinity", "needed"),
    [(True, ["tcoef", "t0", "scoef", "s0"]), (False, ["tcoef", "t0"])],
)
def test_v0_17_0_linear_eos_needs_its_coefficients(salinity, needed):
    """`tcoef` and `t0` with `eos = 'linear'`, and `scoef` and `s0` with salinity."""
    values = {"tcoef": 0.2, "t0": 1.0, "scoef": 0.822, "s0": 1.0}
    data = _minimal_v0_17_0()
    data["param_settings"]["salinity"] = salinity
    data["eos_settings"]["eos"] = "linear"
    with pytest.raises(ValidationError) as info:
        RomsNamelistV0_17_0.model_validate(data)
    for key in needed:
        assert f"eos_settings.{key} is required with eos = 'linear'" in str(info.value)
    data["eos_settings"].update({key: values[key] for key in needed})
    nml = RomsNamelistV0_17_0.model_validate(data)
    written = nml.to_f90nml_dict()["eos_settings"]
    assert set(written) == {"eos", "rho0", *needed}


def test_v0_17_0_nonlinear_eos_needs_no_coefficients():
    data = _minimal_v0_17_0()
    data["param_settings"]["salinity"] = True
    assert RomsNamelistV0_17_0.model_validate(data).eos_settings.tcoef is None


@pytest.mark.parametrize(
    ("switch", "rate"),
    [
        ("restore_sss", "dsssdt"),
        ("restore_sst", "dsstdt"),
        ("restore_dic_alk", "dcdt"),
    ],
)
def test_v0_17_0_a_restoring_switch_needs_its_rate(switch, rate):
    data = _minimal_v0_17_0()
    data["surface_restoring_settings"] = {switch: True}
    with pytest.raises(ValidationError, match=rf"{rate} \(with {switch}\)"):
        RomsNamelistV0_17_0.model_validate(data)
    data["surface_restoring_settings"][rate] = 5.0
    nml = RomsNamelistV0_17_0.model_validate(data)
    assert nml.to_f90nml_dict()["surface_restoring_settings"][rate] == 5.0


def test_v0_17_0_other_conditional_keys():
    """`cdr_forcing_type` with `cdr_source`, `n_chd` with `do_extract`, and the
    grid and initial-conditions files stay required.
    """
    data = _minimal_v0_17_0()
    data["cdr_frc_settings"] = {"cdr_source": True}
    with pytest.raises(ValidationError, match="cdr_forcing_type is required"):
        RomsNamelistV0_17_0.model_validate(data)
    data["cdr_frc_settings"]["cdr_forcing_type"] = "3d"
    RomsNamelistV0_17_0.model_validate(data)
    data["cdr_frc_settings"]["cdr_forcing_type"] = "parameterised"
    with pytest.raises(ValidationError, match="cdr_forcing_type"):
        RomsNamelistV0_17_0.model_validate(data)

    data = _minimal_v0_17_0()
    data["extract_data_settings"] = {"do_extract": True}
    with pytest.raises(ValidationError, match=r"n_chd must be set \(> 0\)"):
        RomsNamelistV0_17_0.model_validate(data)
    data["extract_data_settings"]["n_chd"] = [50, 0]
    with pytest.raises(ValidationError, match=r"n_chd must be set \(> 0\)"):
        RomsNamelistV0_17_0.model_validate(data)
    data["extract_data_settings"]["n_chd"] = 50
    RomsNamelistV0_17_0.model_validate(data)

    data = _minimal_v0_17_0()
    del data["grid_settings"]["grdname"]
    with pytest.raises(ValidationError, match="grdname"):
        RomsNamelistV0_17_0.model_validate(data)
    data = _minimal_v0_17_0()
    del data["initial_conditions"]["inifile"]
    with pytest.raises(ValidationError, match="inifile"):
        RomsNamelistV0_17_0.model_validate(data)


# One entry of the table per test case: the data that holds the retired name.
_RETIRED_CASES = [
    pytest.param(group, key, id=f"{group}.{key or '*'}")
    for (group, key) in RETIRED_IN_0_17_0
]


def _data_with_retired(group: str, key: str | None) -> dict:
    data = _minimal_v0_17_0()
    if key is None:
        data[group] = {"x": 1}
    else:
        data.setdefault(group, {})[key] = 1
    return data


def _replacement(group: str, key: str | None) -> str:
    entry = RETIRED_IN_0_17_0[(group, key)]
    return entry.new_key or entry.new_group or entry.note


@pytest.mark.parametrize(("group", "key"), _RETIRED_CASES)
def test_v0_17_0_refuses_a_retired_name_naming_its_replacement(group, key):
    with pytest.raises(ValidationError) as info:
        RomsNamelistV0_17_0.model_validate(_data_with_retired(group, key))
    message = str(info.value)
    assert "is gone in ucla-roms 0.17.0" in message
    assert group in message
    assert _replacement(group, key) in message
    new_value = RETIRED_IN_0_17_0[(group, key)].new_value
    if new_value is not None:
        assert f"to '{new_value}'" in message


@pytest.mark.parametrize(("group", "key"), _RETIRED_CASES)
def test_v0_17_0_override_of_a_retired_name_carries_the_hint(group, key):
    overrides = {group: {key or "x": 1}}
    (violation,) = RomsNamelistV0_17_0.unknown_override_keys(overrides)
    assert violation.startswith("unknown ")
    assert "is gone in ucla-roms 0.17.0" in violation
    assert _replacement(group, key) in violation
    # An older release did not retire it: no hint there.
    for old in (RomsNamelistV0_16_0, RomsNamelist):
        assert all("is gone" not in v for v in old.unknown_override_keys(overrides))


def test_v0_17_0_reports_every_retired_name_at_once():
    data = _minimal_v0_17_0()
    data["periodic_settings"] = {"ew_periodic": True}
    data["pio_settings"] = {"parallel_io": True}
    data["bgc_settings"] = {"nrpf_bgc_his_dia": 4}
    with pytest.raises(ValidationError) as info:
        RomsNamelistV0_17_0.model_validate(data)
    message = str(info.value)
    assert "periodic_settings" in message
    assert "parallel_io" in message
    assert "nrpf_bgc_dia_his" in message


def test_retired_table_points_at_the_new_schema():
    """Each entry names a group and key the 0.17.0 tier has, and no entry is a
    name the tier still has.
    """
    fields = RomsNamelistV0_17_0.model_fields
    for (group, key), entry in RETIRED_IN_0_17_0.items():
        assert isinstance(entry, RetiredName)
        gone_group = key is None and group not in fields
        gone_key = key is not None and (
            group not in fields or key not in fields[group].annotation.model_fields  # type: ignore[union-attr]
        )
        assert gone_group or gone_key, (group, key)
        if entry.new_group is None:
            assert entry.note
            continue
        assert entry.new_group in fields, (group, key)
        if entry.new_key is not None:
            assert entry.new_key in fields[entry.new_group].annotation.model_fields  # type: ignore[union-attr]


def test_retired_names_are_a_tier_attribute():
    """The 0.17.0 tier and the tiers built on it retire names; the older tiers keep them all."""
    for _, _, schema in NAMELIST_SCHEMA_REGISTRY:
        assert bool(schema.retired_names) is issubclass(schema, RomsNamelistV0_17_0)
    assert RomsNamelistV0_17_0.retired_names is RETIRED_IN_0_17_0
    assert RomsNamelistV0_18_0.retired_names is RETIRED_IN_0_17_0


RETIRED_GROUPS = [
    "lin_rho_eos_settings",
    "rho0_settings",
    "ubind_settings",
    "sss_correction",
    "sst_correction",
    "dic_alk_correction",
    "reference_date_settings",
    "stdout_diag_settings",
    "lateral_visc_settings",
    "tracer_diff2",
    "gamma2_settings",
]


def test_the_groups_0_17_0_retired_stay_in_every_older_tier():
    """The eleven groups sit on a separate base of the two older roots, so every older
    tier has them and 0.17.0 and later have none.
    """
    for _, _, schema in NAMELIST_SCHEMA_REGISTRY:
        for group in RETIRED_GROUPS:
            assert (group in schema.model_fields) is (
                not issubclass(schema, RomsNamelistV0_17_0)
            )
        if not issubclass(schema, RomsNamelistV0_17_0):
            assert not any(
                group in schema.model_fields
                for group in ("boundary_settings", "eos_settings")
            )


def test_0_17_0_holds_the_folded_keys_in_their_new_groups():
    """The five groups' keys moved into `&TIME_STEPPING` and the new
    `&HORIZONTAL_MIXING_SETTINGS`, with the template's defaults.
    """
    nml = RomsNamelistV0_17_0.model_validate(_minimal_v0_17_0())
    assert nml.time_stepping.reference_date == [2000, 1, 1]
    assert nml.time_stepping.code_check_mode is False
    mixing = nml.horizontal_mixing_settings
    assert (mixing.visc2, mixing.tnu2, mixing.gamma2) == (0.0, [0.0, 0.0], 1.0)
    data = _minimal_v0_17_0()
    data["time_stepping"]["reference_date"] = 2010
    with pytest.raises(ValidationError, match="reference_date"):
        RomsNamelistV0_17_0.model_validate(data)
    data["time_stepping"]["reference_date"] = [2010, 6, 15]
    assert RomsNamelistV0_17_0.model_validate(data).reference_date == [2010, 6, 15]
    data["horizontal_mixing_settings"] = {"tnu2": 5.0}
    parsed = RomsNamelistV0_17_0.model_validate(data)
    assert parsed.horizontal_mixing_settings.tnu2 == [5.0]
    data["horizontal_mixing_settings"] = {"tnu2": [0.0] * (MAX_NML_TRACERS + 1)}
    with pytest.raises(ValidationError, match="tnu2"):
        RomsNamelistV0_17_0.model_validate(data)


@pytest.mark.parametrize(
    "key", ["wrt_temp", "wrt_salt", "wrt_avg_temp", "wrt_avg_salt"]
)
def test_0_17_0_ts_output_writes_temp_and_salt_by_default(key):
    """0.17.0 defaults the four `temp`/`salt` switches to true."""
    ts = RomsNamelistV0_17_0.model_fields["ts_output_settings"].annotation
    assert ts.model_fields[key].default is True  # type: ignore[union-attr]


def test_reference_date_is_read_through_the_schema():
    """`reference_date` is one accessor on every tier: the old tiers keep it in
    `&REFERENCE_DATE_SETTINGS`, 0.17.0 in `&TIME_STEPPING`, and the base has none.
    """
    # Every registered schema, the two old roots included, implements the
    # accessor (a root that lists RomsNamelistBase before GroupsRetiredIn0_17_0
    # would inherit the base's raising one).
    for _, _, schema in NAMELIST_SCHEMA_REGISTRY:
        assert schema.reference_date is not RomsNamelistBase.reference_date
    old = RomsNamelistV0_16_0.read(V0_16_0_NAMELIST)
    assert old.reference_date_settings.reference_date != [2000, 1, 1]
    assert old.reference_date == old.reference_date_settings.reference_date
    new = RomsNamelistV0_17_0.read(V0_17_0_NAMELIST)
    assert new.reference_date == new.time_stepping.reference_date == [2000, 1, 1]
    with pytest.raises(NotImplementedError):
        RomsNamelistBase.reference_date.fget(old)  # type: ignore[attr-defined,misc]


def test_rho0_is_read_through_the_schema():
    """`rho0` is one accessor on every tier: the old tiers keep it in
    `&RHO0_SETTINGS`, 0.17.0 in `&EOS_SETTINGS`, and the base has none.
    """
    for _, _, schema in NAMELIST_SCHEMA_REGISTRY:
        assert schema.rho0 is not RomsNamelistBase.rho0
    old = RomsNamelistV0_16_0.read(V0_16_0_NAMELIST)
    assert old.rho0 == old.rho0_settings.rho0
    new = RomsNamelistV0_17_0.read(V0_17_0_NAMELIST)
    assert new.rho0 == new.eos_settings.rho0
    with pytest.raises(NotImplementedError):
        RomsNamelistBase.rho0.fget(old)  # type: ignore[attr-defined,misc]


def test_namelist_schema_release_orders_schemas_by_registry():
    """The release comes from the registry, not from inheritance: the 0.17.0
    schema does not subclass the 0.16.0 one.
    """
    assert not issubclass(RomsNamelistV0_17_0, RomsNamelistV0_16_0)
    assert namelist_schema_release(RomsNamelistV0_17_0) == (0, 17, 0)
    assert namelist_schema_release(RomsNamelistV0_16_0) == (0, 16, 0)
    assert namelist_schema_release(RomsNamelist) == (0, 0, 0)
    releases = [
        namelist_schema_release(schema) for _, _, schema in NAMELIST_SCHEMA_REGISTRY
    ]
    assert releases == sorted(releases)

    class Local(RomsNamelistV0_13_0):
        pass

    assert namelist_schema_release(Local) == (0, 13, 0)
    with pytest.raises(ValueError, match="not a schema"):
        namelist_schema_release(RomsNamelistBase)


def test_v0_17_0_pio_settings_have_no_parallel_io():
    """The build decides whether ROMS uses PIO: ROMS stops on the key, so does the
    schema; the group is the 0.16.0 one.
    """
    nml = RomsNamelistV0_17_0.model_validate(_minimal_v0_17_0())
    assert isinstance(nml.pio_settings, PioSettingsV0_16_0)
    assert "parallel_io" not in nml.to_f90nml_dict()["pio_settings"]


def test_roms_namelist_v0_16_0_rejects_v0_17_0_fixture():
    """`RomsNamelistV0_16_0` is strict: ucla-roms before 0.17.0 stops on the new
    keys and groups, so the 0.16.0 schema rejects them.
    """
    with pytest.raises(ValidationError, match="boundary_settings"):
        RomsNamelistV0_16_0.read(V0_17_0_NAMELIST)


def test_sponge_tune_switch_is_renamed_at_0_17_0():
    """Every earlier tier writes `ub_tune` (first, as before) and never
    `apply_sponge_tune`; the 0.17.0 tier and later ones write the reverse.
    """
    old = RomsNamelistV0_16_0.read(V0_16_0_NAMELIST).to_f90nml_dict()
    assert next(iter(old["sponge_tune_settings"])) == "ub_tune"
    assert "apply_sponge_tune" not in old["sponge_tune_settings"]
    new = RomsNamelistV0_17_0.read(V0_17_0_NAMELIST).to_f90nml_dict()
    assert "apply_sponge_tune" in new["sponge_tune_settings"]
    assert "ub_tune" not in new["sponge_tune_settings"]
    for _, _, schema in NAMELIST_SCHEMA_REGISTRY:
        annotation = schema.model_fields["sponge_tune_settings"].annotation
        assert annotation is not None
        fields = annotation.model_fields
        from_0_17_0 = issubclass(schema, RomsNamelistV0_17_0)
        assert ("ub_tune" in fields) is not from_0_17_0
        assert ("apply_sponge_tune" in fields) is from_0_17_0


def test_reads_cppdefs_opt_only_before_0_17_0():
    """Every registered tier but the 0.17.0 and later ones reads `cppdefs.opt`; the
    flag is a plain class attribute, never a field and never written to a namelist.
    """
    for _, _, schema in NAMELIST_SCHEMA_REGISTRY:
        assert schema.reads_cppdefs_opt is not issubclass(schema, RomsNamelistV0_17_0)
        assert "reads_cppdefs_opt" not in schema.model_fields
    properties = RomsNamelistV0_17_0.model_json_schema()["properties"]
    assert "reads_cppdefs_opt" not in properties


@pytest.mark.parametrize(
    ("group", "key", "value"),
    [
        ("surf_frc_settings", "surf_frc_type", "Bulk"),
        ("eos_settings", "eos", "seawater"),
        ("boundary_settings", "obc_m2", "orlanski"),
        ("boundary_settings", "obc_m3", "flather"),
        ("boundary_settings", "obc_t", "specified"),
        ("boundary_settings", "obc_rad", "orlanski"),
        ("v_sponge_settings", "sponge_profile", "pacific"),
        ("vertical_mixing_settings", "vmix_scheme", "kpp"),
    ],
)
def test_v0_17_0_choice_keys_reject_values_ucla_roms_stops_on(group, key, value):
    """ROMS stops on a choice it does not offer; the schema rejects it first."""
    data = _minimal_v0_17_0()
    data[group] = {key: value}
    with pytest.raises(ValidationError, match=key):
        RomsNamelistV0_17_0.model_validate(data)


@pytest.mark.parametrize(
    "overrides",
    [
        {"fs_nsub": 0},
        {"fs_nsub": 5},
        {"fs_rho_inf": 1.0},
        {"fs_rho_inf": -0.1},
        {"fs_tol": 0.0},
        {"fs_verbose": -1},
        {"fs_mode": "Implicit"},
        {"fs_mode": "foo"},
    ],
)
def test_implicit_fs_settings_reject_values_ucla_roms_stops_on(overrides):
    """The Fortran limits are field bounds, so an out-of-range value never loads."""
    with pytest.raises(ValidationError):
        ImplicitFsSettings(**overrides)


def test_implicit_fs_settings_accept_the_bounds_and_implicit_mode():
    """The inclusive ends (`fs_nsub` 1 and 4, `fs_rho_inf` 0) and `implicit` load."""
    for nsub in (1, 4):
        assert ImplicitFsSettings(fs_nsub=nsub).fs_nsub == nsub
    assert ImplicitFsSettings(fs_rho_inf=0.0).fs_rho_inf == 0.0
    assert ImplicitFsSettings(fs_mode="implicit").fs_mode == "implicit"


_TWO_CHILDREN = {
    "do_extract": True,
    "output_period_extract": 3600.0,
    "nrpf_extract": 24,
    "extract_file": ["a.nc", "b.nc"],
    "n_chd": [90, 50],
    "theta_s_chd": [5.0, 6.0],
    "theta_b_chd": [2.0, 3.0],
    "hc_chd": [250.0, 300.0],
    "extract_root_name": ["child-a", "child-b"],
}


def test_extract_v0_12_0_accepts_one_entry_per_child(tmp_path):
    """From 0.12.0 the per-child extraction keys take one entry per child (PR
    #395); the arrays survive a write -> read round trip, and a single value
    stays a single value.
    """
    nml = RomsNamelistV0_12_0.read(V0_12_0_NAMELIST)
    assert nml.extract_data_settings.extract_file == "sample_edata.nc"
    nml.extract_data_settings = ExtractDataSettingsV0_12_0(**_TWO_CHILDREN)

    out = tmp_path / "namelist.nml"
    nml.write(out)
    reread = RomsNamelistV0_12_0.read(out)
    assert reread.extract_data_settings.n_chd == [90, 50]
    assert reread.extract_data_settings.extract_root_name == ["child-a", "child-b"]
    assert reread == nml


@pytest.mark.parametrize(
    "key", ["n_chd", "theta_s_chd", "theta_b_chd", "hc_chd", "extract_root_name"]
)
def test_extract_v0_12_0_needs_every_child_entry(key):
    """ROMS stops when a child after the first lacks its own vertical-grid
    entry (only child 1 has defaults); a list `extract_root_name` must also
    cover every child.
    """
    with pytest.raises(ValidationError, match=f"{key} has 1 entries for 2 child"):
        ExtractDataSettingsV0_12_0(**{**_TWO_CHILDREN, key: _TWO_CHILDREN[key][:1]})


def test_extract_v0_12_0_rules_apply_only_when_extracting():
    """ROMS checks the per-child layout only with `do_extract` on; a single
    `extract_root_name` is fine for several children (only PARALLEL_IO builds
    need one per child, which the schema cannot see).
    """
    off = {**_TWO_CHILDREN, "do_extract": False, "n_chd": 90}
    assert ExtractDataSettingsV0_12_0(**off).n_chd == 90
    shared_root = {**_TWO_CHILDREN, "extract_root_name": "child"}
    assert ExtractDataSettingsV0_12_0(**shared_root).extract_root_name == "child"


def test_extract_v0_12_0_rejects_more_than_max_children_and_blank_files():
    many = [f"c{i}.nc" for i in range(9)]
    with pytest.raises(ValidationError, match="extract_file has 9 entries"):
        ExtractDataSettingsV0_12_0(
            **{**_TWO_CHILDREN, "do_extract": False, "extract_file": many}
        )
    with pytest.raises(ValidationError, match="blank entry"):
        ExtractDataSettingsV0_12_0(**{**_TWO_CHILDREN, "extract_file": ["a.nc", " "]})


def test_extract_before_0_12_0_rejects_several_children():
    """Earlier releases read one child; the 0.11.0 schema rejects arrays."""
    data = RomsNamelistV0_11_0.read(V0_11_0_NAMELIST).model_dump()
    data["extract_data_settings"] = _TWO_CHILDREN
    with pytest.raises(ValidationError, match="extract_file"):
        RomsNamelistV0_11_0.model_validate(data)


def test_constant_fe_value_must_not_be_negative():
    """ROMS stops on a negative `constant_Fe_value`: the schema rejects it on
    construction and on assignment, and accepts zero.
    """
    nml = RomsNamelistV0_11_0.read(V0_11_0_NAMELIST)
    marbl = nml.marbl_biogeochemistry_settings

    with pytest.raises(ValidationError, match="constant_fe_value"):
        MarblBiogeochemistrySettingsV0_11_0(
            **{**marbl.model_dump(), "constant_fe_value": -1.0}
        )
    with pytest.raises(ValidationError, match="constant_fe_value"):
        marbl.constant_fe_value = -1.0
    assert marbl.constant_fe_value == 5e-4

    marbl.constant_fe_value = 0.0
    assert marbl.constant_fe_value == 0.0


def test_cdr_lite_groups_default_when_missing():
    """A 0.6.0-schema namelist without any CDR output group still validates
    under `RomsNamelistV0_9_0`, defaulting the three CDR groups to their
    ucla-roms reference values.
    """
    nml = RomsNamelistV0_9_0.read(V0_6_0_NAMELIST)

    assert nml.cdr_lite_settings == CdrLiteSettings()
    assert nml.cdr_lite_settings.cdr_online_carbonate_sensitivity is False
    assert nml.cdr_lite_output_settings == CdrLiteOutputSettings()
    assert nml.cdr_lite_output_settings.do_cdr_lite_output is False
    assert nml.cdr_lite_output_settings.wrt_cdr_lite_avg is True
    assert nml.cdr_lite_output_settings.nrpf_cdr_lite == 4
    assert nml.cdr_lite_output_settings.output_period_cdr_lite == 3600.0
    assert nml.cdr_lite_output_settings.wrt_gas_exchange is False
    assert nml.cdr_gas_exch_output_settings.do_cdr_gas_exch_output is False
    assert nml.cdr_gas_exch_output_settings.nrpf_cdr_gas == 4


def test_cdr_lite_groups_always_written_even_when_constructed_without_them():
    """The CDR_LITE groups are present in written output even when the model was
    constructed without explicit groups (using the defaults), in the field
    order ucla-roms documents.
    """
    nml = RomsNamelistV0_9_0.read(V0_6_0_NAMELIST)
    d = nml.to_f90nml_dict()

    assert d["cdr_lite_settings"] == {"cdr_online_carbonate_sensitivity": False}
    assert d["cdr_lite_output_settings"]["do_cdr_lite_output"] is False
    assert d["cdr_lite_output_settings"]["wrt_gas_exchange"] is False
    assert d["cdr_gas_exch_output_settings"]["nrpf_cdr_gas"] == 4
    assert list(d["cdr_lite_output_settings"]) == [
        "do_cdr_lite_output",
        "wrt_cdr_lite_avg",
        "cdr_lite_monthly_averages",
        "output_period_cdr_lite",
        "nrpf_cdr_lite",
        "wrt_tracers",
        "wrt_vertical_integrals",
        "wrt_thickness_weighted",
        "wrt_sources",
        "wrt_alk",
        "wrt_dic",
        "wrt_gas_exchange",
    ]


class TestUnknownOverrideKeys:
    """Tests for `RomsNamelistBase.unknown_override_keys`."""

    def test_valid_names_return_no_violations(self):
        """Known group and key names produce no violations."""
        overrides = {
            "time_stepping": {"dt": 60.0, "ntimes": 10},
            "param_settings": {"np_xi": 2},
        }
        assert RomsNamelistV0_5_0.unknown_override_keys(overrides) == []

    def test_unknown_group_and_key_all_reported(self):
        """Unknown groups and unknown keys are each reported, in one pass."""
        overrides = {
            "not_a_group": {"dt": 1},
            "time_stepping": {"not_a_key": 1, "dt": 60.0},
        }
        violations = RomsNamelistV0_5_0.unknown_override_keys(overrides)
        assert len(violations) == 2
        assert any("not_a_group" in v for v in violations)
        assert any("not_a_key" in v for v in violations)

    def test_version_specific_key(self):
        """`nrpf_rst` exists pre-0.5.0 and was removed in 0.5.0."""
        overrides = {"basic_output_settings": {"nrpf_rst": 1}}
        assert RomsNamelist.unknown_override_keys(overrides) == []
        violations = RomsNamelistV0_5_0.unknown_override_keys(overrides)
        assert len(violations) == 1
        assert "nrpf_rst" in violations[0]

    def test_base_class_rejected(self):
        """The base class is not a usable schema for key checks."""
        with pytest.raises(TypeError, match="not a usable schema"):
            RomsNamelistBase.unknown_override_keys({"time_stepping": {"dt": 1}})

    def test_pio_settings_key(self):
        """`pio_settings.pio_stride` is only a known group/key from 0.6.0 on:
        `RomsNamelistV0_6_0` accepts it, but `RomsNamelist` and
        `RomsNamelistV0_5_0` (which lack the group) report it as unknown.
        """
        overrides = {"pio_settings": {"pio_stride": 4}}
        assert RomsNamelistV0_6_0.unknown_override_keys(overrides) == []

        violations = RomsNamelist.unknown_override_keys(overrides)
        assert len(violations) == 1
        assert "pio_settings" in violations[0]

        violations = RomsNamelistV0_5_0.unknown_override_keys(overrides)
        assert len(violations) == 1
        assert "pio_settings" in violations[0]

    def test_cdr_output_settings_keys(self):
        """`cdr_tracer_output_settings`/`cdr_gas_exch_output_settings` keys are
        only known from 0.7.0 on: `RomsNamelistV0_7_0` accepts them, but
        `RomsNamelistV0_6_0` (which lacks the groups) reports them as unknown.
        (`cdr_tracer_output_settings` is renamed away again in 0.9.0.)
        """
        overrides = {
            "cdr_tracer_output_settings": {"wrt_alk": False},
            "cdr_gas_exch_output_settings": {"wrt_cdr_gas_avg": False},
        }
        assert RomsNamelistV0_7_0.unknown_override_keys(overrides) == []

        violations = RomsNamelistV0_6_0.unknown_override_keys(overrides)
        assert len(violations) == 2
        assert any("cdr_tracer_output_settings" in v for v in violations)
        assert any("cdr_gas_exch_output_settings" in v for v in violations)

    def test_cdr_lite_output_settings_keys(self):
        """`cdr_lite_output_settings`/`cdr_lite_settings` keys are known from
        0.9.0 on, where `cdr_tracer_output_settings` was renamed away:
        `RomsNamelistV0_9_0` accepts the new groups and rejects the old one,
        and `RomsNamelistV0_7_0` does the reverse.
        """
        new = {
            "cdr_lite_output_settings": {"do_cdr_lite_output": True},
            "cdr_lite_settings": {"cdr_online_carbonate_sensitivity": True},
        }
        old = {"cdr_tracer_output_settings": {"do_cdr_tracer_output": True}}
        assert RomsNamelistV0_9_0.unknown_override_keys(new) == []

        violations = RomsNamelistV0_9_0.unknown_override_keys(old)
        assert len(violations) == 1
        assert "cdr_tracer_output_settings" in violations[0]

        assert RomsNamelistV0_7_0.unknown_override_keys(old) == []
        violations = RomsNamelistV0_7_0.unknown_override_keys(new)
        assert len(violations) == 2
        assert any("cdr_lite_output_settings" in v for v in violations)
        assert any("cdr_lite_settings" in v for v in violations)

    def test_cdr_lite_output_settings_rejects_pre_rename_key(self):
        """A pre-0.9.0 key name inside the renamed group is reported as unknown."""
        overrides = {"cdr_lite_output_settings": {"do_cdr_tracer_output": True}}
        violations = RomsNamelistV0_9_0.unknown_override_keys(overrides)
        assert len(violations) == 1
        assert "do_cdr_tracer_output" in violations[0]

    def test_constant_fe_keys(self):
        """The constant-iron keys are known from 0.11.0 on: `RomsNamelistV0_11_0`
        accepts them (lowercase, as f90nml spells them) and `RomsNamelistV0_9_0`
        reports both as unknown.
        """
        overrides = {
            "marbl_biogeochemistry_settings": {
                "use_constant_fe": True,
                "constant_fe_value": 1.0e-3,
            }
        }
        assert RomsNamelistV0_11_0.unknown_override_keys(overrides) == []

        violations = RomsNamelistV0_9_0.unknown_override_keys(overrides)
        assert len(violations) == 2
        assert any("use_constant_fe" in v for v in violations)
        assert any("constant_fe_value" in v for v in violations)

    def test_carbonate_sensitivity_time_interpolation_key(self):
        """Known from 0.12.0 on; unknown to `RomsNamelistV0_11_0`."""
        key = "cdr_carbonate_sensitivity_time_interpolation"
        overrides = {"cdr_lite_settings": {key: False}}
        assert RomsNamelistV0_12_0.unknown_override_keys(overrides) == []
        violations = RomsNamelistV0_11_0.unknown_override_keys(overrides)
        assert len(violations) == 1
        assert key in violations[0]

    def test_v_sponge_trc_key(self):
        """Known from 0.13.0 on; unknown to `RomsNamelistV0_12_0`."""
        overrides = {"v_sponge_settings": {"v_sponge_trc": 0.0}}
        assert RomsNamelistV0_13_0.unknown_override_keys(overrides) == []
        violations = RomsNamelistV0_12_0.unknown_override_keys(overrides)
        assert len(violations) == 1
        assert "v_sponge_trc" in violations[0]

    @pytest.mark.parametrize("key", ["wrt_avg_temp", "wrt_avg_salt"])
    def test_wrt_avg_keys(self, key):
        """Known from 0.14.0 on; unknown to `RomsNamelistV0_13_0`."""
        overrides = {"ts_output_settings": {key: True}}
        assert RomsNamelistV0_14_0.unknown_override_keys(overrides) == []
        violations = RomsNamelistV0_13_0.unknown_override_keys(overrides)
        assert len(violations) == 1
        assert key in violations[0]

    def test_pio_direct_read_key(self):
        """Known from 0.16.0 on; unknown to `RomsNamelistV0_15_0`."""
        overrides = {"pio_settings": {"pio_direct_read": "off"}}
        assert RomsNamelistV0_16_0.unknown_override_keys(overrides) == []
        violations = RomsNamelistV0_15_0.unknown_override_keys(overrides)
        assert len(violations) == 1
        assert "pio_direct_read" in violations[0]

    @pytest.mark.parametrize(
        "overrides",
        [
            {"eos_settings": {"eos": "linear"}},
            {"boundary_settings": {"obc_north": False}},
            {"surface_restoring_settings": {"restore_sss": True}},
            {"numerics_settings": {"uv_adv": False}},
            {"nhmg_settings": {"nhmg": True}},
            {"grid_settings": {"curvgrid": False}},
            {"param_settings": {"mpi_masking": True}},
            {"surf_frc_settings": {"surf_frc_type": "flux"}},
            {"marbl_biogeochemistry_settings": {"use_marbl": True}},
            {"marbl_biogeochemistry_settings": {"use_nox_forcing": False}},
            {"vertical_mixing_settings": {"vmix_scheme": "background"}},
            {"v_sponge_settings": {"sponge_profile": "cosine"}},
            {"sponge_tune_settings": {"apply_sponge_tune": True}},
            {"cdr_frc_settings": {"cdr_forcing_type": "3d"}},
            {"upscale_settings": {"nrpf_upscale": 4}},
            {"bgc_settings": {"output_period_bgc_dia_his": 4}},
        ],
        ids=lambda o: next(iter(o)) + "." + next(iter(next(iter(o.values())))),
    )
    def test_v0_17_0_keys_and_groups(self, overrides):
        """Known from 0.17.0 on; unknown to `RomsNamelistV0_16_0`."""
        assert RomsNamelistV0_17_0.unknown_override_keys(overrides) == []
        assert len(RomsNamelistV0_16_0.unknown_override_keys(overrides)) == 1

    @pytest.mark.parametrize(
        "overrides",
        [
            {"tracer_advection_settings": {"passive_horizontal": "mpdata"}},
            {"vertical_mixing_settings": {"lmd_vsmooth": False}},
            {"surf_frc_settings": {"bulk_tair_height": 10.0}},
            {"surf_frc_settings": {"bulk_qair_height": 10.0}},
            {"marbl_biogeochemistry_settings": {"marbl_tendency_limit": "cell"}},
        ],
        ids=lambda o: next(iter(o)) + "." + next(iter(next(iter(o.values())))),
    )
    def test_v0_18_0_keys_and_groups(self, overrides):
        """Known from 0.18.0 on; unknown to `RomsNamelistV0_17_0`."""
        assert RomsNamelistV0_18_0.unknown_override_keys(overrides) == []
        assert len(RomsNamelistV0_17_0.unknown_override_keys(overrides)) == 1

    def test_ub_tune_is_known_before_0_17_0_only(self):
        """`ub_tune` was renamed `apply_sponge_tune`: ROMS 0.17.0 stops on it, and
        the violation names the new key.
        """
        overrides = {"sponge_tune_settings": {"ub_tune": True}}
        assert RomsNamelistV0_16_0.unknown_override_keys(overrides) == []
        violations = RomsNamelistV0_17_0.unknown_override_keys(overrides)
        assert len(violations) == 1
        assert "ub_tune" in violations[0]
        assert "set apply_sponge_tune in sponge_tune_settings" in violations[0]

    def test_a_0_16_name_is_refused_on_a_0_17_pin_with_the_replacement(self):
        """Overrides with 0.16.0 names are never translated."""
        overrides = {
            "numerics_settings": {"eos": "linear"},
            "rho0_settings": {"rho0": 1025.0},
        }
        violations = RomsNamelistV0_17_0.unknown_override_keys(overrides)
        assert len(violations) == 2
        assert "set eos in eos_settings" in violations[0]
        assert "set rho0 in eos_settings" in violations[1]

    def test_implicit_fs_group(self):
        """Known from 0.15.0 on; an unknown group to `RomsNamelistV0_14_0`."""
        overrides = {"implicit_fs": {"fs_mode": "implicit"}}
        assert RomsNamelistV0_15_0.unknown_override_keys(overrides) == []
        violations = RomsNamelistV0_14_0.unknown_override_keys(overrides)
        assert len(violations) == 1
        assert "implicit_fs" in violations[0]


# ---------------------------------------------------------------------------
# ParamSettings / ParamSettingsV0_4_0 -- passive CDR tracer counts
# ---------------------------------------------------------------------------
_PARAM_SETTINGS_KWARGS = {
    "np_xi": 1,
    "np_eta": 1,
    "llm": 10,
    "mmm": 10,
    "nz": 3,
    "nt_passive": 0,
    "nt_bgc": 0,
}


def test_param_settings_rejects_cdr_tracer_counts():
    """`ParamSettings` (< 0.4.0) is strict: `nt_cdr_oae`/`nt_cdr_dor` are unknown
    (`extra="forbid"`), since ucla-roms < 0.4.0 has no passive CDR tracers.
    """
    with pytest.raises(ValidationError, match="nt_cdr_oae"):
        ParamSettings(**_PARAM_SETTINGS_KWARGS, nt_cdr_oae=1)


@pytest.mark.parametrize(
    "cls",
    [
        ParamSettingsV0_4_0,
        RomsNamelistV0_5_0,
        RomsNamelistV0_7_0,
        RomsNamelistV0_9_0,
        RomsNamelistV0_11_0,
        RomsNamelistV0_12_0,
        RomsNamelistV0_13_0,
        RomsNamelistV0_14_0,
        RomsNamelistV0_15_0,
        RomsNamelistV0_16_0,
        RomsNamelistV0_17_0,
    ],
)
def test_param_settings_v0_4_0_defaults_cdr_tracer_counts_to_zero(cls):
    """`nt_cdr_oae`/`nt_cdr_dor` default to 0 (the Fortran initializer) when
    omitted, on `ParamSettingsV0_4_0` directly and on every namelist schema
    whose `param_settings` group is (or subclasses) it.
    """
    param_settings_cls = (
        cls
        if cls is ParamSettingsV0_4_0
        else cls.model_fields["param_settings"].annotation
    )
    settings = param_settings_cls(**_PARAM_SETTINGS_KWARGS)
    assert settings.nt_cdr_oae == 0
    assert settings.nt_cdr_dor == 0


def test_param_settings_v0_4_0_accepts_non_zero_cdr_tracer_counts():
    """Non-zero `nt_cdr_oae`/`nt_cdr_dor` are accepted."""
    settings = ParamSettingsV0_4_0(**_PARAM_SETTINGS_KWARGS, nt_cdr_oae=2, nt_cdr_dor=1)
    assert settings.nt_cdr_oae == 2
    assert settings.nt_cdr_dor == 1


@pytest.mark.parametrize("field", ["nt_cdr_oae", "nt_cdr_dor"])
def test_param_settings_v0_4_0_rejects_negative_cdr_tracer_counts(field):
    """`nt_cdr_oae`/`nt_cdr_dor` must be `>= 0`."""
    with pytest.raises(ValidationError):
        ParamSettingsV0_4_0(**_PARAM_SETTINGS_KWARGS, **{field: -1})


@pytest.mark.parametrize("root", ["", "out/salish_sea"])
def test_extract_root_name_is_not_checked_in_the_template(root):
    """C-Star replaces the template's root name, so the model takes any, the
    ucla-roms 0.17.1 template's blank one included; the composed namelist is
    checked in `ROMSSimulation.roms_runtime_settings`.
    """
    settings = ExtractDataSettingsV0_12_0(
        **{**_TWO_CHILDREN, "extract_root_name": root}
    )
    assert settings.extract_root_name == root
    ExtractDataSettings(
        do_extract=True,
        output_period_extract=3600.0,
        nrpf_extract=24,
        extract_file="a.nc",
        n_chd=90,
        theta_s_chd=5.0,
        theta_b_chd=2.0,
        hc_chd=250.0,
        extract_root_name=root,
    )


def test_extract_root_name_accepts_valid_children():
    roots = ["out/monterey", "out/salish-sea"]
    settings = ExtractDataSettingsV0_12_0(
        **{**_TWO_CHILDREN, "extract_root_name": roots}
    )
    assert settings.extract_root_name == roots


def test_retired_entry_prefers_the_key_then_the_whole_group():
    """One lookup: the key's own record, else its group's, else None."""
    cls = RomsNamelistV0_17_0
    assert (
        cls.retired_entry("rho0_settings", "rho0")
        is RETIRED_IN_0_17_0[("rho0_settings", None)]
    )
    assert (
        cls.retired_entry("surf_frc_settings", "sflx_corr")
        is RETIRED_IN_0_17_0[("surf_frc_settings", "sflx_corr")]
    )
    assert cls.retired_entry("surf_frc_settings", "surf_frc_type") is None
    assert cls.retired_entry("surf_frc_settings") is None
    assert RomsNamelistV0_16_0.retired_entry("rho0_settings") is None
    hint = cls.retired_hint("rho0_settings", "rho0")
    assert hint is not None
    assert hint.startswith("group 'rho0_settings' is gone")


def test_a_moved_switch_names_its_new_value_as_data():
    """The CDR flags and `ana_vmix` carry the value they became, which the hint
    renders; `lmd_mixing`, whose value depends on the old one, keeps prose.
    """
    for (group, key), value in {
        ("cdr_frc_settings", "cdr_forcing_parameterized"): "parameterized",
        ("cdr_frc_settings", "cdr_forcing_depth_profiles"): "depth_profiles",
        ("cdr_frc_settings", "cdr_forcing_3d"): "3d",
        ("vertical_mixing_settings", "ana_vmix"): "analytical",
    }.items():
        entry = RETIRED_IN_0_17_0[(group, key)]
        assert entry.new_value == value
        assert entry.note == ""
        assert f"to '{value}'" in entry.describe()
    assert (
        RETIRED_IN_0_17_0[("vertical_mixing_settings", "lmd_mixing")].new_value is None
    )


def test_v0_17_0_refuses_retired_names_in_uppercase_read_from_a_file(tmp_path):
    """Fortran reads names in any case, and so does f90nml; a retired name in a
    file is refused with its replacement named.
    """
    path = tmp_path / "namelist.nml"
    nml = f90nml.Namelist(_minimal_v0_17_0())
    nml.write(str(path))
    path.write_text(
        path.read_text()
        + "&RHO0_SETTINGS\n RHO0 = 1025.0\n/\n&SURF_FRC_SETTINGS\n SFLX_CORR = .true.\n/\n"
    )
    with pytest.raises(ValidationError) as info:
        RomsNamelistV0_17_0.read(path)
    message = str(info.value)
    assert "group 'rho0_settings' is gone" in message
    assert "set rho0 in eos_settings" in message
    assert "key 'sflx_corr' of group 'surf_frc_settings' is gone" in message
    assert "restore_sss" in message


def test_v0_17_0_absent_surface_forcing_group_means_none():
    """ROMS runs without surface forcing when `&SURF_FRC_SETTINGS` is absent and with
    bulk formulae when the group is present without `surf_frc_type`.
    """
    absent = RomsNamelistV0_17_0.model_validate(_minimal_v0_17_0())
    assert absent.surf_frc_settings.surf_frc_type == "none"
    assert absent.to_f90nml_dict()["surf_frc_settings"]["surf_frc_type"] == "none"

    data = _minimal_v0_17_0()
    data["surf_frc_settings"] = {"interp_bulk_frc": True}
    present = RomsNamelistV0_17_0.model_validate(data)
    assert present.surf_frc_settings.surf_frc_type == "bulk"
    assert present.to_f90nml_dict()["surf_frc_settings"]["surf_frc_type"] == "bulk"


@pytest.mark.parametrize(
    ("group", "values", "message"),
    [
        (
            "calc_pflx_settings",
            {"calc_pflx": True, "pflx_timescale": 0.0},
            "pflx_timescale must be > 0",
        ),
        (
            "sponge_tune_settings",
            {"apply_sponge_tune": True},
            "apply_sponge_tune needs calc_pflx_settings.calc_pflx",
        ),
        (
            "sponge_tune_settings",
            {"apply_sponge_tune": True, "sponge_timescale": 0.0},
            "sponge_timescale must be > 0",
        ),
        ("v_sponge_settings", {"v_sponge": -1.0}, "v_sponge"),
        (
            "vertical_mixing_settings",
            {"lmd_convec": True, "lmd_rimix": False},
            "lmd_convec = .true. needs vmix_scheme = 'lmd' and lmd_rimix",
        ),
        (
            "vertical_mixing_settings",
            {"lmd_convec": True, "vmix_scheme": "background"},
            "lmd_convec = .true. needs vmix_scheme = 'lmd'",
        ),
        (
            "marbl_biogeochemistry_settings",
            {"use_marbl": True},
            "use_marbl needs param_settings.salinity",
        ),
    ],
)
def test_v0_17_0_refuses_settings_ucla_roms_stops_on(group, values, message):
    data = _minimal_v0_17_0()
    if group == "marbl_biogeochemistry_settings":
        data["param_settings"]["salinity"] = False
    data[group] = values
    with pytest.raises(ValidationError, match=re.escape(message)):
        RomsNamelistV0_17_0.model_validate(data)


def test_v0_17_0_accepts_what_ucla_roms_accepts_near_those_stops():
    """A negative `v_sponge_trc` (same as `v_sponge`), `lmd_convec` with `lmd`, a tune
    with `calc_pflx`, and MARBL with salinity are all fine.
    """
    data = _minimal_v0_17_0()
    data["v_sponge_settings"] = {"v_sponge": 0.0, "v_sponge_trc": -5.0}
    data["vertical_mixing_settings"] = {"lmd_convec": True}
    data["calc_pflx_settings"] = {"calc_pflx": True, "pflx_timescale": 86400.0}
    data["sponge_tune_settings"] = {"apply_sponge_tune": True}
    data["marbl_biogeochemistry_settings"] = {"use_marbl": True}
    RomsNamelistV0_17_0.model_validate(data)


def test_v0_17_0_zslice_lists_are_not_set_by_default_and_not_written():
    nml = RomsNamelistV0_17_0.model_validate(_minimal_v0_17_0())
    assert nml.zslice_settings.vecdep is None
    assert nml.zslice_settings.trc2zsc is None
    written = nml.to_f90nml_dict()["zslice_settings"]
    assert "vecdep" not in written
    assert "trc2zsc" not in written


@pytest.mark.parametrize(
    ("values", "message"),
    [
        ({"do_zslice": True}, "ndep must be between 1 and 20; it is 0"),
        ({"do_zslice": True, "ndep": 21}, "ndep must be between 1 and 20"),
        (
            {"do_zslice": True, "ndep": 2, "vecdep": [-2.0]},
            "ndep = 2 but vecdep lists 1 depths: give exactly ndep depths",
        ),
        (
            {"do_zslice": True, "ndep": 1},
            "ndep = 1 but vecdep lists 0 depths",
        ),
        (
            {"do_zslice": True, "ndep": 1, "vecdep": [-2.0], "wrt_t_zslice": True},
            "nt_zslice must be between 1 and 10; it is 0",
        ),
        (
            {
                "do_zslice": True,
                "ndep": 1,
                "vecdep": [-2.0],
                "wrt_t_zslice": True,
                "nt_zslice": 2,
                "trc2zsc": [1],
            },
            "nt_zslice = 2 but trc2zsc lists 1 tracer indices",
        ),
        ({"vecdep": [float(-i) for i in range(21)]}, "at most 20"),
        ({"trc2zsc": list(range(11))}, "at most 10"),
    ],
)
def test_v0_17_0_zslice_lists_have_the_counts_ucla_roms_requires(values, message):
    data = _minimal_v0_17_0()
    data["zslice_settings"] = values
    with pytest.raises(ValidationError, match=re.escape(message)):
        RomsNamelistV0_17_0.model_validate(data)


def test_v0_17_0_zslice_accepts_matching_counts_and_ignores_them_when_off():
    data = _minimal_v0_17_0()
    data["zslice_settings"] = {
        "do_zslice": True,
        "ndep": 2,
        "vecdep": [-2.0, -15.0],
        "wrt_t_zslice": True,
        "nt_zslice": 2,
        "trc2zsc": [1, 2],
    }
    nml = RomsNamelistV0_17_0.model_validate(data)
    assert nml.to_f90nml_dict()["zslice_settings"]["vecdep"] == [-2.0, -15.0]
    data["zslice_settings"] = {"ndep": 3}  # off: ROMS reads no list
    RomsNamelistV0_17_0.model_validate(data)


@pytest.mark.parametrize(
    ("group", "key"),
    [
        ("vertical_mixing_settings", "akt_bak"),
        ("horizontal_mixing_settings", "tnu2"),
    ],
)
def test_v0_17_0_tracer_lists_hold_at_most_512_values(group, key):
    data = _minimal_v0_17_0()
    data[group] = {key: [0.0] * 512}
    RomsNamelistV0_17_0.model_validate(data)
    data[group] = {key: [0.0] * 513}
    with pytest.raises(ValidationError, match="at most 512"):
        RomsNamelistV0_17_0.model_validate(data)


# ---------------------------------------------------------------------------
# ucla-roms 0.18.0: tracer advection, tendency limit, air heights, lmd_vsmooth
# ---------------------------------------------------------------------------
V0_18_0_NEW_KEYS: dict[str, set[str]] = {
    "tracer_advection_settings": {
        "active_horizontal",
        "active_vertical",
        "passive_horizontal",
        "passive_vertical",
        "passive_posdef_limit",
        "mpdata_iters",
        "mpdata_plain",
        "posdef_report",
    },
    "surf_frc_settings": {"bulk_tair_height", "bulk_qair_height"},
    "vertical_mixing_settings": {"lmd_vsmooth"},
    "marbl_biogeochemistry_settings": {"marbl_tendency_limit"},
}


def _minimal_v0_18_0(**groups: dict) -> dict:
    """The required groups of the 0.17.0 tier, with ``groups`` set or replaced."""
    return {**_minimal_v0_17_0(), **groups}


def test_v0_18_0_names_equal_the_template():
    """The tier has exactly the template's groups and keys, and roms-marbl-gpu's
    groups that ucla-roms ignores.
    """
    assert (
        set(RomsNamelistV0_18_0.model_fields)
        == set(TEMPLATE_ORDER_V0_18_0) | GPU_ONLY_GROUPS
    )
    for group, notes in TEMPLATE_NOTES_V0_18_0.items():
        annotation = RomsNamelistV0_18_0.model_fields[group].annotation
        assert annotation is not None
        assert set(annotation.model_fields) == set(notes), group


def test_v0_18_0_adds_exactly_the_new_keys_to_0_17_0():
    """The template differs from 0.17.0's by the new group and four keys."""
    assert set(TEMPLATE_ORDER_V0_18_0) - set(TEMPLATE_ORDER) == {
        "tracer_advection_settings"
    }
    for group, notes in TEMPLATE_NOTES_V0_18_0.items():
        added = set(notes) - set(TEMPLATE_NOTES.get(group, {}))
        assert added == V0_18_0_NEW_KEYS.get(group, set()), group


def test_v0_18_0_defaults_equal_the_template():
    """A key the template does not mark "(required ...)" has the template's value
    as its default; a key whose value is the unset sentinel has None.
    """
    nml = RomsNamelistV0_18_0.model_validate(
        {**_minimal_v0_18_0(), "surf_frc_settings": {}}
    )
    template = _fixture_dict(V0_18_0_NAMELIST)
    checked = 0
    for group, notes in TEMPLATE_NOTES_V0_18_0.items():
        for key, note in notes.items():
            if note.startswith("(required"):
                continue
            if (group, key) in NO_DEFAULT_IN_ROMS:
                continue
            value = getattr(getattr(nml, group), key)
            expected = template[group][key]
            if expected in (UNSET_RATE, UNSET_EOS_COEFFICIENT):
                assert value is None, (group, key)
            elif isinstance(value, list):
                assert value == [e for e in _as_list(expected) if e != ""], (group, key)
            else:
                assert value == expected, (group, key)
            checked += 1
    assert checked > 200


def test_v0_18_0_template_validates_and_round_trips(tmp_path):
    """The template validates as it is, and a write -> read round trip is lossless."""
    nml = RomsNamelistV0_18_0.read(V0_18_0_NAMELIST)
    out = tmp_path / "namelist.nml"
    nml.write(out)
    assert RomsNamelistV0_18_0.read(out) == nml
    assert nml.tracer_advection_settings == TracerAdvectionSettings()
    assert RomsNamelistV0_18_0.reads_cppdefs_opt is False
    assert RomsNamelistV0_18_0.retired_names is RETIRED_IN_0_17_0


def test_v0_18_0_reads_roms_spelling_and_writes_lowercase(tmp_path):
    """ROMS reads keys in any case and Fortran logicals as `.T.`/`.true.`; the model
    keeps the value spelling it was given and writes lowercase keys.
    """
    path = tmp_path / "namelist.nml"
    text = V0_18_0_NAMELIST.read_text().replace(
        "active_horizontal = 'u3'", "ACTIVE_HORIZONTAL = 'hsimt'"
    )
    text = text.replace("passive_posdef_limit = .false.", "Passive_Posdef_Limit = .T.")
    text = text.replace(
        "marbl_tendency_limit = 'none'", "MARBL_TENDENCY_LIMIT = 'cell'"
    )
    text = text.replace("lmd_vsmooth = .true.", "LMD_VSMOOTH = .F.")
    path.write_text(text)
    nml = RomsNamelistV0_18_0.read(path)
    assert nml.tracer_advection_settings.active_horizontal == "hsimt"
    assert nml.tracer_advection_settings.passive_posdef_limit is True
    assert nml.marbl_biogeochemistry_settings.marbl_tendency_limit == "cell"
    assert nml.vertical_mixing_settings.lmd_vsmooth is False
    out = tmp_path / "out.nml"
    nml.write(out)
    written = f90nml.read(str(out))
    assert written["tracer_advection_settings"]["active_horizontal"] == "hsimt"
    assert written["tracer_advection_settings"]["passive_posdef_limit"] is True
    assert "ACTIVE_HORIZONTAL" not in out.read_text()
    assert RomsNamelistV0_18_0.read(out) == nml


def test_v0_17_0_refuses_the_0_18_0_template_and_cannot_write_its_keys():
    """ucla-roms before 0.18.0 stops on the new keys, so the 0.17.0 tier has none
    of them: it refuses a namelist that sets them and never writes them.
    """
    with pytest.raises(ValidationError, match="tracer_advection_settings"):
        RomsNamelistV0_17_0.read(V0_18_0_NAMELIST)
    written = RomsNamelistV0_17_0.read(V0_17_0_NAMELIST).to_f90nml_dict()
    assert "tracer_advection_settings" not in written
    for group, keys in V0_18_0_NEW_KEYS.items():
        if group in written:
            assert not keys & set(written[group])


def test_v0_18_0_new_keys_default_when_omitted_and_are_always_written():
    """A 0.17.0 namelist validates under the 0.18.0 tier with the template's values,
    and the written namelist carries every new key.
    """
    nml = RomsNamelistV0_18_0.read(V0_17_0_NAMELIST)
    assert nml.tracer_advection_settings == TracerAdvectionSettings()
    assert nml.surf_frc_settings.bulk_tair_height == 2.0
    assert nml.surf_frc_settings.bulk_qair_height == 2.0
    assert nml.vertical_mixing_settings.lmd_vsmooth is True
    assert nml.marbl_biogeochemistry_settings.marbl_tendency_limit == "none"
    written = nml.to_f90nml_dict()
    for group, keys in V0_18_0_NEW_KEYS.items():
        assert keys <= set(written[group]), group


@pytest.mark.parametrize(
    ("height", "ok"), [(0.4, False), (0.5, True), (100.0, True), (100.1, False)]
)
@pytest.mark.parametrize("key", ["bulk_tair_height", "bulk_qair_height"])
def test_v0_18_0_air_heights_are_bounded_as_ucla_roms_checks(key, height, ok):
    """ROMS stops unless 0.5 <= height <= 100 m (`src/bulk_frc.F90`)."""
    data = _minimal_v0_18_0(surf_frc_settings={key: height})
    if ok:
        nml = RomsNamelistV0_18_0.model_validate(data)
        assert getattr(nml.surf_frc_settings, key) == height
    else:
        with pytest.raises(ValidationError, match=key):
            RomsNamelistV0_18_0.model_validate(data)


@pytest.mark.parametrize(
    "values",
    [
        {"mpdata_iters": 0},
        {"active_horizontal": "mpdata"},
        {"active_horizontal": "c4"},
        {"passive_horizontal": "spline"},
        {"active_vertical": "hsimt"},
        {"passive_vertical": "mpdata"},
        {"active_horizontal": "U3"},
    ],
)
def test_v0_18_0_tracer_advection_refuses_what_ucla_roms_stops_on(values):
    """A scheme outside the key's list, `mpdata` for the active tracers and fewer
    than one MPDATA pass are refused where the key is set.
    """
    with pytest.raises(ValidationError):
        TracerAdvectionSettings(**values)


@pytest.mark.parametrize(
    ("values", "expected"),
    [
        ({"active_horizontal": "hsimt"}, "hsimt"),
        ({"passive_horizontal": "mpdata", "mpdata_iters": 3}, "mpdata"),
        ({"active_vertical": "spline", "passive_vertical": "c4"}, "spline"),
    ],
)
def test_v0_18_0_tracer_advection_accepts_what_ucla_roms_accepts(values, expected):
    """The offered schemes load."""
    settings = TracerAdvectionSettings(**values)
    assert expected in settings.model_dump().values()


@pytest.mark.parametrize(
    ("group", "key", "value"),
    [
        ("marbl_biogeochemistry_settings", "marbl_tendency_limit", "all"),
        ("marbl_biogeochemistry_settings", "marbl_tendency_limit", ""),
    ],
)
def test_v0_18_0_choice_keys_reject_values_ucla_roms_stops_on(group, key, value):
    """A value outside the key's list is refused."""
    with pytest.raises(ValidationError, match=key):
        RomsNamelistV0_18_0.model_validate(_minimal_v0_18_0(**{group: {key: value}}))


@pytest.mark.parametrize(
    ("horizontal", "parabolic_splines", "scheme"),
    [
        ("u3", False, "u3"),
        ("u3", True, "spline"),
        ("hsimt", False, "hsimt"),
        ("hsimt", True, "hsimt"),
        ("mpdata", True, "mpdata"),
    ],
)
def test_default_vertical_scheme(horizontal, parabolic_splines, scheme):
    """What ``'default'`` stands for, as the 0.18.0 template's comment says."""
    assert (
        default_vertical_scheme(horizontal, parabolic_splines=parabolic_splines)
        == scheme
    )


def _adv_problems(**tracer_adv_keys: object) -> list[str]:
    """`tracer_advection_problems` with the other groups off, unless overridden."""
    context = {
        "parabolic_splines": False,
        "adv_isoneutral": False,
        "diag_trc": False,
        "do_upscale": False,
        "n_cdr_lite_tracers": 0,
    }
    for key in context:
        if key in tracer_adv_keys:
            context[key] = tracer_adv_keys.pop(key)  # type: ignore[assignment]
    return tracer_advection_problems(
        TracerAdvectionSettings(**tracer_adv_keys),  # type: ignore[arg-type]
        **context,  # type: ignore[arg-type]
    )


def test_tracer_advection_problems_none_at_defaults():
    """The defaults, and the other groups on, stop nothing."""
    assert _adv_problems() == []
    assert (
        _adv_problems(
            parabolic_splines=True,
            adv_isoneutral=True,
            diag_trc=True,
            do_upscale=True,
            n_cdr_lite_tracers=2,
        )
        == []
    )


def test_v0_18_0_namelist_overrides_may_set_parabolic_splines():
    """Forge refuses ``cppdefs.parabolic_splines`` from 0.18.0, but a ucla_roms
    blueprint can still set it through ``namelist_overrides``; the schema refuses
    it only with a ``'u3'`` or ``'c4'`` vertical scheme, as ROMS does.
    """
    splines = {"numerics_settings": {"parabolic_splines": True}}
    assert RomsNamelistV0_18_0.unknown_override_keys(splines) == []
    nml = RomsNamelistV0_18_0.model_validate(
        _minimal_v0_18_0(
            **splines,
            tracer_advection_settings={"passive_horizontal": "hsimt"},
        )
    )
    assert nml.numerics_settings.parabolic_splines is True
    with pytest.raises(ValidationError, match="parabolic_splines"):
        RomsNamelistV0_18_0.model_validate(
            _minimal_v0_18_0(
                **splines, tracer_advection_settings={"active_vertical": "c4"}
            )
        )


def test_tracer_advection_problems_spline_goes_with_parabolic_splines():
    """`'spline'` and `'default'` are fine with `parabolic_splines`."""
    assert (
        _adv_problems(
            parabolic_splines=True, active_vertical="spline", passive_vertical="spline"
        )
        == []
    )


def test_tracer_advection_problems_r1_report_needs_the_limiter():
    """R1: `posdef_report` without `passive_posdef_limit`."""
    (problem,) = _adv_problems(posdef_report=True)
    assert "posdef_report" in problem
    assert "passive_posdef_limit" in problem
    assert _adv_problems(posdef_report=True, passive_posdef_limit=True) == []


@pytest.mark.parametrize(
    ("block", "values"),
    [
        ("active", {"active_horizontal": "hsimt", "active_vertical": "c4"}),
        ("passive", {"passive_horizontal": "mpdata", "passive_vertical": "spline"}),
    ],
)
def test_tracer_advection_problems_r2_a_vertical_scheme_with_hsimt_or_mpdata(
    block, values
):
    """R2: `hsimt` and `mpdata` advect vertically as well, per block."""
    (problem,) = _adv_problems(**values)
    assert f"{block}_horizontal" in problem
    assert f"leave {block}_vertical = 'default'" in problem
    assert _adv_problems(**{f"{block}_horizontal": values[f"{block}_horizontal"]}) == []


@pytest.mark.parametrize("block", ["active", "passive"])
@pytest.mark.parametrize("vertical", ["u3", "c4"])
def test_tracer_advection_problems_r3_u3_and_c4_conflict_with_parabolic_splines(
    block, vertical
):
    """R3: `'u3'` or `'c4'` vertical with `parabolic_splines`, per block."""
    (problem,) = _adv_problems(
        parabolic_splines=True, **{f"{block}_vertical": vertical}
    )
    assert f"{block}_vertical = '{vertical}'" in problem
    assert "parabolic_splines" in problem


@pytest.mark.parametrize(
    "values",
    [{"passive_posdef_limit": True}, {"passive_horizontal": "mpdata"}],
)
def test_tracer_advection_problems_r4_cdr_lite_tracers_are_signed(values):
    """R4: the limiter and MPDATA stop the run with CDR_LITE tracers."""
    (problem,) = _adv_problems(n_cdr_lite_tracers=1, **values)
    assert "CDR_LITE" in problem
    assert _adv_problems(n_cdr_lite_tracers=0, **values) == []
    assert _adv_problems(n_cdr_lite_tracers=1, passive_horizontal="hsimt") == []


@pytest.mark.parametrize(
    "values",
    [
        {"active_horizontal": "hsimt"},
        {"passive_horizontal": "hsimt"},
        {"passive_horizontal": "mpdata"},
        {"passive_posdef_limit": True},
    ],
)
@pytest.mark.parametrize("other", ["adv_isoneutral", "diag_trc", "do_upscale"])
def test_tracer_advection_problems_r5_split_schemes_exclude_some_switches(
    values, other
):
    """R5: a split scheme stops the run with `adv_isoneutral`, `diag_trc` or
    `do_upscale`, and names the one that is on.
    """
    (problem,) = _adv_problems(**values, **{other: True})
    assert other in problem
    assert _adv_problems(**values) == []
    assert _adv_problems(**{other: True}) == []


def test_tracer_advection_problems_report_every_problem():
    """One message per problem, in one pass."""
    problems = _adv_problems(
        posdef_report=True,
        active_horizontal="hsimt",
        active_vertical="u3",
        diag_trc=True,
    )
    assert len(problems) == 3


def test_v0_18_0_namelist_refuses_a_tracer_advection_conflict_across_groups():
    """The tier applies `tracer_advection_problems` to the settings of its other
    groups: a C4 vertical scheme with `parabolic_splines` stops ROMS.
    """
    conflicting = _minimal_v0_18_0(
        numerics_settings={"parabolic_splines": True},
        tracer_advection_settings={"active_vertical": "c4"},
    )
    with pytest.raises(ValidationError, match="active_vertical = 'c4'"):
        RomsNamelistV0_18_0.model_validate(conflicting)
    fixed = _minimal_v0_18_0(
        numerics_settings={"parabolic_splines": True},
        tracer_advection_settings={"active_vertical": "spline"},
    )
    RomsNamelistV0_18_0.model_validate(fixed)


def test_v0_18_0_namelist_reads_its_context_from_the_other_groups():
    """CDR_LITE tracer counts, `diag_trc` and `do_upscale` reach the check."""
    with pytest.raises(ValidationError, match="CDR_LITE"):
        RomsNamelistV0_18_0.model_validate(
            _minimal_v0_18_0(
                param_settings={**V0_17_0_REQUIRED["param_settings"], "nt_cdr_dor": 1},
                tracer_advection_settings={"passive_posdef_limit": True},
            )
        )
    for group, key in (
        ("diagnostics_settings", "diag_trc"),
        ("upscale_settings", "do_upscale"),
    ):
        with pytest.raises(ValidationError, match=key):
            RomsNamelistV0_18_0.model_validate(
                _minimal_v0_18_0(
                    **{group: {key: True}},
                    tracer_advection_settings={"active_horizontal": "hsimt"},
                )
            )


# ---------------------------------------------------------------------------
# The ucla-roms offline branch: &OFFLINE_SETTINGS
# ---------------------------------------------------------------------------
def _offline_namelist(**groups: dict) -> dict:
    """A namelist of the required groups with offline mode on and the settings it
    needs: no Akt output, no bulk forcing, and one passive tracer.
    """
    required = {
        **_minimal_v0_18_0(),
        "param_settings": {**V0_17_0_REQUIRED["param_settings"], "nt_passive": 1},
        "basic_output_settings": {"wrt_akt": False, "wrt_avg_akt": False},
    }
    return {
        **required,
        "offline_settings": {"offline": True, "offline_bulk_frc": False},
        **groups,
    }


def test_offline_template_validates_and_its_defaults_equal_the_group():
    """The offline branch's template namelist reads, with its `&OFFLINE_SETTINGS`
    at the group's defaults, and a write -> read round trip is lossless.
    """
    nml = RomsNamelistOfflineV0_18_0.read(OFFLINE_0_18_NAMELIST)
    template = _fixture_dict(OFFLINE_0_18_NAMELIST)["offline_settings"]
    assert nml.offline_settings == OfflineSettings()
    assert nml.offline_settings.model_dump() == template
    assert set(OfflineSettings.model_fields) == set(
        _template_notes(OFFLINE_0_18_NAMELIST)[1]["offline_settings"]
    )


def test_offline_template_round_trips(tmp_path):
    """The template round trips; the group, written once it differs from its
    defaults, is lowercase and reads back equal.
    """
    nml = RomsNamelistOfflineV0_18_0.read(OFFLINE_0_18_NAMELIST)
    out = tmp_path / "namelist.nml"
    nml.write(out)
    assert RomsNamelistOfflineV0_18_0.read(out) == nml
    nml.offline_settings.offline_time_name = "time"
    nml.write(out)
    assert f90nml.read(str(out))["offline_settings"]["offline_time_name"] == "time"
    assert RomsNamelistOfflineV0_18_0.read(out) == nml


def test_offline_group_absent_holds_the_defaults_and_is_not_written(tmp_path):
    """An absent group means offline off: it holds the defaults and, equal to them,
    is not written.
    """
    nml = RomsNamelistOfflineV0_18_0.model_validate(_minimal_v0_18_0())
    assert nml.offline_settings == OfflineSettings()
    assert "offline_settings" not in nml.to_f90nml_dict()
    out = tmp_path / "namelist.nml"
    nml.write(out)
    assert "offline_settings" not in out.read_text().lower()
    assert RomsNamelistOfflineV0_18_0.read(out) == nml


def test_offline_names_are_the_0_18_0_template_plus_the_group():
    """The schema has the 0.18.0 groups and the offline one, and no other."""
    assert set(RomsNamelistOfflineV0_18_0.model_fields) == set(
        RomsNamelistV0_18_0.model_fields
    ) | {"offline_settings"}
    assert set(_template_notes(OFFLINE_0_18_NAMELIST)[0]) == set(
        TEMPLATE_ORDER_V0_18_0
    ) | {"offline_settings"}


@pytest.mark.filterwarnings("ignore:ucla-roms release")
@pytest.mark.parametrize("checkout_target", ["0.18.0", "v0.18.0", "0.18.2"])
def test_a_release_pin_keeps_the_release_schema_which_refuses_the_group(
    checkout_target,
):
    """A release tag keeps its release's schema, which stops on the group as
    ucla-roms of that release does, in a namelist and as an override.
    """
    schema = namelist_schema_for_ref(checkout_target)
    assert schema is RomsNamelistV0_18_0
    with pytest.raises(ValidationError, match="offline_settings"):
        schema.read(OFFLINE_0_18_NAMELIST)
    assert schema.unknown_override_keys({"offline_settings": {"offline": True}})


def test_offline_group_is_a_known_override_on_the_offline_schema():
    """`namelist_overrides` may name the optional group and its keys."""
    known = RomsNamelistOfflineV0_18_0.unknown_override_keys(
        {"offline_settings": {"offline": True, "offline_time_name": "t"}}
    )
    assert known == []
    unknown = RomsNamelistOfflineV0_18_0.unknown_override_keys(
        {"offline_settings": {"offline_box_file": "x"}}
    )
    assert len(unknown) == 1
    assert "offline_box_file" in unknown[0]


def test_offline_override_merges_into_an_absent_group():
    """An override of `offline_settings` merges onto the defaults of an absent
    group, as a simulation layers `namelist_overrides`.
    """
    base = RomsNamelistOfflineV0_18_0.model_validate(_minimal_v0_18_0())
    merged = RomsNamelistOfflineV0_18_0.model_validate(
        deep_merge(
            base.model_dump(),
            {"offline_settings": {"offline_zeta_mode": "carry"}},
            replace_lists=True,
        )
    )
    assert merged.offline_settings.offline_zeta_mode == "carry"
    assert merged.offline_settings.offline is False


def test_offline_ndtfast_may_be_left_out_only_with_offline_on():
    """ROMS does not use `ndtfast` offline, so it is not required there; online it
    still is.
    """
    data = _offline_namelist()
    data["time_stepping"] = {"ntimes": 20, "dt": 40}
    nml = RomsNamelistOfflineV0_18_0.model_validate(data)
    assert nml.time_stepping.ndtfast is None
    data["offline_settings"] = {"offline": False}
    with pytest.raises(ValidationError, match="time_stepping.ndtfast is required"):
        RomsNamelistOfflineV0_18_0.model_validate(data)


def test_offline_zeta_mode_and_relaxation_are_checked_where_set():
    """ROMS stops on another zeta mode and a negative relaxation."""
    with pytest.raises(ValidationError, match="offline_zeta_mode"):
        OfflineSettings(offline_zeta_mode="other")  # type: ignore[arg-type]
    with pytest.raises(ValidationError, match="offline_relax_zeta"):
        OfflineSettings(offline_relax_zeta=-1.0)
    assert OfflineSettings(offline_relax_zeta=0.0).offline_relax_zeta == 0.0


OFFLINE_STOPS = [
    pytest.param(
        {"marbl_biogeochemistry_settings": {"use_marbl": True}},
        "use_marbl",
        id="use_marbl",
    ),
    pytest.param(
        {"implicit_fs": {"fs_mode": "implicit"}},
        "fs_mode = 'implicit'",
        id="implicit_fs",
    ),
    pytest.param({"nhmg_settings": {"nhmg": True}}, "nhmg", id="nhmg"),
    pytest.param(
        {"extract_data_settings": {"do_extract": True, "n_chd": 50}},
        "do_extract",
        id="do_extract",
    ),
    pytest.param(
        {"pipe_frc_settings": {"pipe_source": True}}, "pipe_source", id="pipe_source"
    ),
    pytest.param(
        {"cdr_frc_settings": {"cdr_volume": True}}, "cdr_volume", id="cdr_volume"
    ),
    pytest.param(
        {"basic_output_settings": {"wrt_akt": True, "wrt_avg_akt": False}},
        "wrt_akt",
        id="wrt_akt",
    ),
    pytest.param(
        {"basic_output_settings": {"wrt_akt": False, "wrt_avg_akt": True}},
        "wrt_akt",
        id="wrt_avg_akt",
    ),
    pytest.param(
        {"vertical_mixing_settings": {"vmix_scheme": "analytical"}},
        "analytical",
        id="vmix_analytical",
    ),
    pytest.param(
        {
            "offline_settings": {"offline": True, "offline_bulk_frc": True},
            "surf_frc_settings": {"surf_frc_type": "none"},
        },
        "offline_bulk_frc = true needs",
        id="bulk_frc_without_bulk",
    ),
    pytest.param(
        {
            "sponge_tune_settings": {"apply_sponge_tune": True},
            "calc_pflx_settings": {"calc_pflx": True, "pflx_timescale": 3600.0},
        },
        "apply_sponge_tune",
        id="apply_sponge_tune",
    ),
    pytest.param({"diagnostics_settings": {"diag_uv": True}}, "diag_uv", id="diag_uv"),
    pytest.param(
        {"diagnostics_settings": {"diag_trc": True}}, "diag_trc", id="diag_trc"
    ),
    pytest.param(
        {
            "offline_settings": {
                "offline": True,
                "offline_bulk_frc": False,
                "offline_read_ts": True,
            },
            "param_settings": {
                **V0_17_0_REQUIRED["param_settings"],
                "nt_passive": 1,
                "salinity": False,
            },
        },
        "offline_read_ts",
        id="read_ts_without_salinity",
    ),
    pytest.param(
        {
            "offline_settings": {
                "offline": True,
                "offline_bulk_frc": False,
                "offline_flux_cor": True,
            }
        },
        "offline_zeta_mode = 'carry'",
        id="flux_cor_without_carry",
    ),
    pytest.param(
        {
            "offline_settings": {
                "offline": True,
                "offline_zeta_mode": "carry",
                "offline_flux_cor": True,
            }
        },
        "offline_flux_cor = true needs offline_bulk_frc = false",
        id="flux_cor_with_bulk_frc",
    ),
    pytest.param(
        {"offline_settings": {"offline": True, "offline_read_swflx": True}},
        "offline_read_swflx = true needs offline_bulk_frc = false",
        id="read_swflx_with_bulk_frc",
    ),
    pytest.param(
        {"numerics_settings": {"adv_isoneutral": True}},
        "adv_isoneutral",
        id="adv_isoneutral",
    ),
    pytest.param(
        {"param_settings": V0_17_0_REQUIRED["param_settings"]},
        "no tracer to step",
        id="no_tracer",
    ),
    pytest.param(
        {"tracer_advection_settings": {"passive_posdef_limit": True}},
        "passive_posdef_limit",
        id="passive_posdef_limit",
    ),
    pytest.param(
        {"tracer_advection_settings": {"passive_horizontal": "mpdata"}},
        "passive_horizontal",
        id="passive_mpdata",
    ),
]


def test_offline_read_swflx_is_a_key_that_round_trips_and_stops_only_with_bulk(
    tmp_path,
):
    """`offline_read_swflx` defaults off, is written and read back, and is refused only
    together with `offline_bulk_frc`.
    """
    assert OfflineSettings().offline_read_swflx is False
    data = _offline_namelist(
        offline_settings={
            "offline": True,
            "offline_bulk_frc": False,
            "offline_read_swflx": True,
        }
    )
    nml = RomsNamelistOfflineV0_18_0.model_validate(data)
    out = tmp_path / "roms.in"
    nml.write(out)
    assert f90nml.read(str(out))["offline_settings"]["offline_read_swflx"] is True
    assert offline_settings_problems(nml.offline_settings, nml) == []


def _offline_case(changes: dict, *, offline: bool) -> dict:
    """The offline namelist with `changes` applied; with `offline` false the group
    is left at its defaults, so none of the stops applies.
    """
    data = _offline_namelist(**changes)
    if not offline:
        data["offline_settings"] = {
            **data["offline_settings"],
            "offline": False,
        }
    return data


@pytest.mark.parametrize(("changes", "message"), OFFLINE_STOPS)
def test_offline_refuses_what_ucla_roms_stops_on(changes, message):
    """With `offline = .true.` each setting offline mode cannot serve is refused
    with ROMS's own opening and what to change.
    """
    with pytest.raises(ValidationError) as err:
        RomsNamelistOfflineV0_18_0.model_validate(_offline_case(changes, offline=True))
    assert OFFLINE_STOP_PREFIX in str(err.value)
    assert message in str(err.value)


@pytest.mark.parametrize(("changes", "message"), OFFLINE_STOPS)
def test_offline_stops_are_silent_with_offline_off(changes, message):
    """With `offline = .false.`, or with no group, ROMS checks none of them."""
    off = RomsNamelistOfflineV0_18_0.model_validate(
        _offline_case(changes, offline=False)
    )
    assert offline_settings_problems(off.offline_settings, off) == []
    absent = _offline_case(changes, offline=True)
    del absent["offline_settings"]
    nml = RomsNamelistOfflineV0_18_0.model_validate(absent)
    assert offline_settings_problems(nml.offline_settings, nml) == []


def test_offline_reports_every_stop_at_once():
    """Like ROMS, which raises one message per cause, every problem is listed."""
    data = _offline_namelist(
        nhmg_settings={"nhmg": True},
        diagnostics_settings={"diag_uv": True, "diag_trc": True},
    )
    with pytest.raises(ValidationError) as err:
        RomsNamelistOfflineV0_18_0.model_validate(data)
    assert str(err.value).count(OFFLINE_STOP_PREFIX) == 3


def test_offline_flux_cor_with_carry_and_no_bulk_forcing_is_accepted():
    """`offline_flux_cor` needs 'carry' and `offline_bulk_frc = .false.`."""
    nml = RomsNamelistOfflineV0_18_0.model_validate(
        _offline_namelist(
            offline_settings={
                "offline": True,
                "offline_bulk_frc": False,
                "offline_zeta_mode": "carry",
                "offline_flux_cor": True,
            }
        )
    )
    assert nml.offline_settings.offline_flux_cor is True


def test_offline_cdr_lite_tracers_count_as_tracers_to_step():
    """`nt_cdr_oae` counts twice and `nt_cdr_dor` once, with no passive tracer."""
    for key in ("nt_cdr_oae", "nt_cdr_dor"):
        RomsNamelistOfflineV0_18_0.model_validate(
            _offline_namelist(
                param_settings={**V0_17_0_REQUIRED["param_settings"], key: 1}
            )
        )


def test_a_commit_hash_resolved_to_0_18_0_keeps_the_release_schema():
    """A hash on 0.18.0, or after it, selects 0.18.0's schema and not the offline one."""
    with (
        mock.patch(
            "cstar.roms.namelist._describe_nearest_tag", return_value=("0.18.0", 3)
        ),
        pytest.warns(UserWarning, match="commit\\(s\\) after release 0.18.0"),
    ):
        schema = namelist_schema_for_ref("a" * 40, repo_path="/some/repo")
    assert schema is RomsNamelistV0_18_0


def test_unreleased_schema_is_found_by_name():
    """A build records the schema's class name and reads it back."""
    assert namelist_schema_named("RomsNamelistOfflineV0_18_0") is (
        RomsNamelistOfflineV0_18_0
    )
    assert namelist_schema_named("RomsNamelistV0_18_0") is RomsNamelistV0_18_0


def test_unreleased_schema_orders_as_its_registered_base():
    """It is not in the registry; it takes the release of its base, 0.18.0."""
    assert namelist_schema_release(RomsNamelistOfflineV0_18_0) == (0, 18, 0)
    assert all(
        cls is not RomsNamelistOfflineV0_18_0 for _, _, cls in NAMELIST_SCHEMA_REGISTRY
    )


def test_unreleased_schema_subclasses_the_last_registry_entry():
    """`registered_namelist_schema` maps the unreleased schema to the last entry."""
    last = NAMELIST_SCHEMA_REGISTRY[-1][2]
    assert issubclass(UNRELEASED_NAMELIST_SCHEMA, last), (
        f"the registry's last entry is now {last.__name__}: rebase the offline "
        "schema (RomsNamelistOfflineV0_18_0) on the new tier"
    )
    assert registered_namelist_schema(UNRELEASED_NAMELIST_SCHEMA) is last
    assert registered_namelist_schema(last) is last
