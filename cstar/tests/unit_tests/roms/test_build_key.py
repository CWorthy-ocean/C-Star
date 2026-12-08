"""Tests for `RomsBuildKey` and the reuse rule built on it."""

import dataclasses
import hashlib
import json
from pathlib import Path
from typing import Any

import pytest

from cstar.roms.build_key import (
    BUILD_KEY_ENTRY,
    BUILT_AT_ENTRY,
    BUILT_ON_ENTRY,
    EXE_SHA256_ENTRY,
    ROMS_BUILD_KEY_VERSION,
    RomsBuildKey,
    build_provenance,
    read_build_record,
    reuse_refusal,
    shell_make_variables,
)


def _key(**overrides: Any) -> RomsBuildKey:
    """Return a build key, with any fields in `overrides` replacing the defaults."""
    fields: dict[str, Any] = {
        "ucla_roms_commit": "abc123",
        "marbl_commit": "def456",
        "pio_commit": None,
        "make_variables": {"MARBL": "yes", "COMPILER": "gnu"},
        "shell_make_variables": {},
        "system": "linux_x86_64",
        "toolchain_profile": "",
        "modules": ("gcc", "openmpi"),
        "prefixes": {"NETCDFHOME": "/opt/netcdf", "PNETCDFHOME": None},
        "compile_time_files": {"cppdefs.opt": "f" * 64},
    }
    return RomsBuildKey(**{**fields, **overrides})


def _sha256(path: Path) -> str:
    return hashlib.sha256(path.read_bytes()).hexdigest()


def test_record_is_json_types_and_round_trips():
    """The record holds lists for tuples and equals itself after a JSON round trip."""
    record = _key().record()

    assert record["modules"] == ["gcc", "openmpi"]
    assert record == json.loads(json.dumps(record))
    assert record["key_version"] == ROMS_BUILD_KEY_VERSION


def test_digest_is_stable_for_equal_keys():
    """Equal keys have the same digest, however their mappings were ordered."""
    a = _key(make_variables={"MARBL": "yes", "COMPILER": "gnu"})
    b = _key(make_variables={"COMPILER": "gnu", "MARBL": "yes"})

    assert a.digest() == _key().digest() == b.digest()
    assert len(a.digest()) == 64


@pytest.mark.parametrize(
    "overrides",
    [
        {"key_version": 99},
        {"ucla_roms_commit": "other"},
        {"marbl_commit": None},
        {"pio_commit": "pio1"},
        {"make_variables": {"COMPILER": "gnu"}},
        {"shell_make_variables": {"TARGET_FLAGS": ""}},
        {"system": "other"},
        {"toolchain_profile": "gpu"},
        {"modules": ("gcc",)},
        {"prefixes": {"NETCDFHOME": "/opt/netcdf"}},
        {"compile_time_files": {}},
    ],
    ids=lambda o: next(iter(o)),
)
def test_digest_differs_for_any_field_change(overrides: dict[str, Any]):
    """Changing any field of the key changes its digest."""
    assert _key(**overrides).digest() != _key().digest()


def test_differences_empty_for_equal_keys():
    """A recorded key equal to the current one has no differences."""
    assert _key().differences(_key().record()) == []


def test_every_field_is_checked():
    """Each field of the dataclass is compared, so a new field cannot be missed."""
    for field in dataclasses.fields(RomsBuildKey):
        assert field.name in _key().record()


def test_differences_names_a_scalar_field():
    """A differing scalar field is reported with its recorded and current values."""
    recorded = _key(ucla_roms_commit="old").record()

    assert _key().differences(recorded) == [
        "ucla_roms_commit: 'old' then, 'abc123' now"
    ]


def test_differences_reports_a_changed_list_field():
    """A differing list field (modules) is reported as a whole."""
    recorded = _key(modules=("gcc",)).record()

    (found,) = _key().differences(recorded)

    assert found.startswith("modules: ")


def test_differences_descends_into_mapping_fields():
    """A changed, added or removed mapping entry is reported by `field.entry`."""
    recorded = _key(
        make_variables={"MARBL": "no", "BUILD_MODE": "debug", "COMPILER": "gnu"}
    ).record()

    found = _key().differences(recorded)

    assert found == [
        "make_variables.MARBL: 'no' then, 'yes' now",
        "make_variables.BUILD_MODE: 'debug' then, unset now",
    ]


def test_differences_reports_an_entry_the_record_lacks():
    """An entry the current key holds and the record does not is reported as unset then."""
    recorded = _key(compile_time_files={}).record()

    assert _key().differences(recorded) == [
        f"compile_time_files.cppdefs.opt: unset then, {'f' * 64!r} now"
    ]


def test_differences_tells_a_none_value_from_an_absent_entry():
    """A prefix recorded as None differs from one the key does not hold, both ways."""
    with_none = _key(prefixes={"PNETCDFHOME": None})
    without = _key(prefixes={})

    assert with_none.differences(without.record()) == [
        "prefixes.PNETCDFHOME: unset then, None now"
    ]
    assert without.differences(with_none.record()) == [
        "prefixes.PNETCDFHOME: None then, unset now"
    ]


def test_differences_reports_only_the_version_when_versions_differ():
    """A key of another version is reported by its version alone."""
    recorded = _key(ucla_roms_commit="old", key_version=ROMS_BUILD_KEY_VERSION + 1)

    found = _key().differences(recorded.record())

    assert len(found) == 1
    assert found[0].startswith(f"key_version: {ROMS_BUILD_KEY_VERSION + 1} then")


def test_differences_reports_a_recorded_version_that_is_missing():
    """A recorded key without a version differs by its version."""
    recorded = _key().record()
    del recorded["key_version"]

    (found,) = _key().differences(recorded)

    assert found.startswith("key_version: unset then")


def test_differences_reports_a_recorded_field_the_key_lacks():
    """A field only the record holds (from a newer C-Star) is reported."""
    recorded = {**_key().record(), "gpu_arch": "sm_90"}

    assert _key().differences(recorded) == ["gpu_arch: 'sm_90' then, unset now"]


def test_reuse_refusal_without_an_executable(tmp_path: Path):
    """A missing executable cannot be reused."""
    key = _key()
    record = {BUILD_KEY_ENTRY: key.record(), EXE_SHA256_ENTRY: "x"}

    reason = reuse_refusal(tmp_path / "roms", record, key)

    assert reason is not None
    assert "no executable" in reason


def test_reuse_refusal_for_a_directory_in_place_of_the_executable(tmp_path: Path):
    """A directory named like the executable is not an executable file."""
    (tmp_path / "roms").mkdir()

    reason = reuse_refusal(tmp_path / "roms", {}, _key())

    assert reason is not None
    assert "no executable" in reason


def test_reuse_refusal_without_a_record(tmp_path: Path):
    """An executable with no readable record cannot be reused."""
    exe = tmp_path / "roms"
    exe.write_text("binary")

    reason = reuse_refusal(exe, None, _key())

    assert reason is not None
    assert "no readable build record" in reason


@pytest.mark.parametrize("record", [{}, {"namelist_schema": "x"}, {"build_key": "k"}])
def test_reuse_refusal_without_a_build_key(tmp_path: Path, record: dict[str, Any]):
    """A record with no build key, or one that is not a mapping, cannot be reused."""
    exe = tmp_path / "roms"
    exe.write_text("binary")

    reason = reuse_refusal(exe, record, _key())

    assert reason is not None
    assert "holds no build key" in reason


def test_reuse_refusal_names_the_differing_field(tmp_path: Path):
    """A key that differs is refused with the field named."""
    exe = tmp_path / "roms"
    exe.write_text("binary")
    record = {BUILD_KEY_ENTRY: _key(system="other").record(), EXE_SHA256_ENTRY: "x"}

    reason = reuse_refusal(exe, record, _key())

    assert reason is not None
    assert "different settings" in reason
    assert "system: 'other' then, 'linux_x86_64' now" in reason


def test_reuse_refusal_when_the_executable_changed(tmp_path: Path):
    """An executable whose SHA-256 is not the recorded one cannot be reused."""
    exe = tmp_path / "roms"
    exe.write_text("binary")
    record = {BUILD_KEY_ENTRY: _key().record(), EXE_SHA256_ENTRY: _sha256(exe)}
    exe.write_text("tampered")

    reason = reuse_refusal(exe, record, _key())

    assert reason is not None
    assert "changed after it was built" in reason


def test_reuse_refusal_none_when_everything_matches(tmp_path: Path):
    """An executable whose record has the same key and hash can be reused."""
    exe = tmp_path / "roms"
    exe.write_text("binary")
    record = {BUILD_KEY_ENTRY: _key().record(), EXE_SHA256_ENTRY: _sha256(exe)}

    assert reuse_refusal(exe, record, _key()) is None


def test_shell_make_variables_includes_what_the_environment_sets(
    monkeypatch: pytest.MonkeyPatch,
):
    """A Makedefs option set in the environment is part of the shell variables."""
    monkeypatch.setenv("TARGET_FLAGS", "-march=native")

    assert shell_make_variables({})["TARGET_FLAGS"] == "-march=native"


def test_shell_make_variables_counts_an_empty_value(monkeypatch: pytest.MonkeyPatch):
    """An empty option is included, so it differs from one that is unset."""
    monkeypatch.delenv("TARGET_FLAGS", raising=False)
    unset = shell_make_variables({})
    monkeypatch.setenv("TARGET_FLAGS", "")
    empty = shell_make_variables({})

    assert "TARGET_FLAGS" not in unset
    assert empty["TARGET_FLAGS"] == ""


def test_shell_make_variables_excludes_what_cstar_passes(
    monkeypatch: pytest.MonkeyPatch,
):
    """An option C-Star passes on the command line is not read from the environment."""
    monkeypatch.setenv("COMPILER", "intel")
    monkeypatch.setenv("TARGET_FLAGS", "x")

    found = shell_make_variables({"COMPILER": "gnu"})

    assert "COMPILER" not in found
    assert found["TARGET_FLAGS"] == "x"


def test_shell_make_variables_ignores_other_variables(monkeypatch: pytest.MonkeyPatch):
    """Only the Makedefs options count; other variables in the environment do not."""
    monkeypatch.setenv("SOME_OTHER_VARIABLE", "1")

    assert "SOME_OTHER_VARIABLE" not in shell_make_variables({})


def test_build_provenance_holds_the_four_entries():
    """The provenance holds the key, the hash, the host and the build time."""
    key = _key()

    provenance = build_provenance(key, "a" * 64)

    assert set(provenance) == {
        BUILD_KEY_ENTRY,
        EXE_SHA256_ENTRY,
        BUILT_ON_ENTRY,
        BUILT_AT_ENTRY,
    }
    assert provenance[BUILD_KEY_ENTRY] == key.record()
    assert provenance[EXE_SHA256_ENTRY] == "a" * 64
    assert isinstance(provenance[BUILT_ON_ENTRY], str)
    assert provenance[BUILT_AT_ENTRY].endswith("+00:00")


def test_read_build_record_reads_a_json_object(tmp_path: Path):
    """A record that is a JSON object is returned."""
    path = tmp_path / "record.json"
    path.write_text('{"a": 1}')

    assert read_build_record(path) == {"a": 1}


@pytest.mark.parametrize("content", [None, "{not json", "[1, 2]", '"text"'])
def test_read_build_record_returns_none_when_unusable(
    tmp_path: Path, content: str | None
):
    """A missing file, invalid JSON, or JSON that is not an object reads as no record."""
    path = tmp_path / "record.json"
    if content is not None:
        path.write_text(content)

    assert read_build_record(path) is None
