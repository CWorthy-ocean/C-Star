"""Tests for `RomsBuildKey` and the reuse rule built on it."""

import dataclasses
import hashlib
import json
from pathlib import Path
from typing import Any

import pytest

from cstar.roms.build_key import (
    BUILD_IDENTITY_ENTRY,
    BUILD_KEY_ENTRY,
    BUILD_ORIGIN_ENTRY,
    BUILT_AT_ENTRY,
    BUILT_ON_ENTRY,
    CACHE_DIGEST_ENTRY,
    ENVIRONMENT_FIELDS,
    ENVIRONMENT_MAKE_VARIABLES,
    EXE_SHA256_ENTRY,
    MAKE_VARIABLE_MARBL,
    MAKE_VARIABLE_PIO,
    MAKEDEFS_USER_OPTIONS,
    PIN_DRIFT_FIELDS,
    PIN_DRIFT_MAKE_VARIABLES,
    ROMS_BUILD_KEY_VERSION,
    BuildOrigin,
    RomsBuildIdentity,
    RomsBuildKey,
    RomsBuildPin,
    build_provenance,
    kept_build_refusal,
    read_build_record,
    recorded_key_digest,
    resume_refusal,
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
        "compiler_version": "GNU Fortran 13.2",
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


def test_recorded_key_digest_agrees_with_the_key_digest():
    """The digest of a key as a record holds it is the key's own digest, also after
    the record went through JSON.
    """
    key = _key(make_variables={"MARBL": "yes", "COMPILER": "gnu"})

    assert recorded_key_digest(key.record()) == key.digest()
    assert recorded_key_digest(json.loads(json.dumps(key.record()))) == key.digest()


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
        {"compiler_version": "other"},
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


def test_build_provenance_holds_the_entries():
    """The provenance holds the key, the hash, the host, the time and the origin."""
    key = _key()

    provenance = build_provenance(key, "a" * 64)

    assert set(provenance) == {
        BUILD_KEY_ENTRY,
        EXE_SHA256_ENTRY,
        BUILT_ON_ENTRY,
        BUILT_AT_ENTRY,
        BUILD_ORIGIN_ENTRY,
        BUILD_IDENTITY_ENTRY,
        CACHE_DIGEST_ENTRY,
    }
    assert provenance[BUILD_ORIGIN_ENTRY] == "compiled"
    assert provenance[BUILD_IDENTITY_ENTRY] == ""
    assert provenance[CACHE_DIGEST_ENTRY] == ""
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


def test_environment_sets_name_real_key_fields_and_make_variables():
    """The environment sets name fields the key has and Makedefs options C-Star knows,
    and leave the blueprint's MARBL and PIO switches to the build.
    """
    fields = {field.name for field in dataclasses.fields(RomsBuildKey)}

    assert fields >= ENVIRONMENT_FIELDS
    assert "make_variables" in fields
    assert set(MAKEDEFS_USER_OPTIONS) >= ENVIRONMENT_MAKE_VARIABLES
    assert not {MAKE_VARIABLE_MARBL, MAKE_VARIABLE_PIO} & ENVIRONMENT_MAKE_VARIABLES


@pytest.mark.parametrize(
    "overrides",
    [
        {"system": "other"},
        {"toolchain_profile": "gpu"},
        {"modules": ("gcc", "openmpi/5")},
        {"prefixes": {"NETCDFHOME": "/opt/netcdf-2", "PNETCDFHOME": None}},
        {"shell_make_variables": {"TARGET_FLAGS": ""}},
        {"make_variables": {"MARBL": "yes", "COMPILER": "intel"}},
        {
            "make_variables": {
                "MARBL": "yes",
                "COMPILER": "gnu",
                "MPI_WRAPPER": "/opt/mpi/bin/mpifort",
                "USER_LDFLAGS": "-Wl,-rpath,/opt/netcdf/lib",
                "BUILD_MODE": "debug",
            }
        },
        {"key_version": ROMS_BUILD_KEY_VERSION + 1},
    ],
    ids=[
        "system",
        "toolchain_profile",
        "modules",
        "prefix",
        "shell_variable",
        "compiler",
        "machine_make_variables",
        "key_version",
    ],
)
def test_split_differences_sorts_the_machine_into_environment(
    overrides: dict[str, Any],
):
    """A difference in where the build ran is environment, not build."""
    recorded = _key(**overrides).record()

    build, environment = _key().split_differences(recorded)

    assert build == []
    assert environment
    assert environment == _key().differences(recorded)


@pytest.mark.parametrize(
    ("overrides", "field"),
    [
        ({"ucla_roms_commit": "old"}, "ucla_roms_commit"),
        ({"marbl_commit": None}, "marbl_commit"),
        ({"pio_commit": "pio1"}, "pio_commit"),
        (
            {"make_variables": {"MARBL": "no", "COMPILER": "gnu"}},
            "make_variables.MARBL",
        ),
        (
            {"make_variables": {"MARBL": "yes", "PIO": "yes", "COMPILER": "gnu"}},
            "make_variables.PIO",
        ),
        ({"compile_time_files": {"cppdefs.opt": "0" * 64}}, "compile_time_files"),
    ],
    ids=[
        "ucla_roms_commit",
        "marbl_commit",
        "pio_commit",
        "MARBL",
        "PIO",
        "compile_time_files",
    ],
)
def test_split_differences_keeps_what_was_built_in_build(
    overrides: dict[str, Any], field: str
):
    """A difference in code, compile-time files or the blueprint's make switches is build."""
    build, environment = _key().split_differences(_key(**overrides).record())

    assert environment == []
    (found,) = build
    assert found.startswith(field)


def test_split_differences_sorts_each_difference():
    """Differences in both kinds are each sorted into their own list."""
    recorded = _key(ucla_roms_commit="old", modules=("gcc",)).record()

    build, environment = _key().split_differences(recorded)

    assert [entry.split(":")[0] for entry in build] == ["ucla_roms_commit"]
    assert [entry.split(":")[0] for entry in environment] == ["modules"]


def test_split_differences_counts_an_unknown_recorded_field_as_build():
    """A field the key does not know is build, so a field added later refuses."""
    recorded = {**_key().record(), "gpu_arch": "sm_90"}

    build, environment = _key().split_differences(recorded)

    assert build == ["gpu_arch: 'sm_90' then, unset now"]
    assert environment == []


def _keyed_exe(tmp_path: Path, key: RomsBuildKey) -> tuple[Path, dict[str, Any]]:
    """Write an executable and the record a build of it for `key` would hold."""
    exe = tmp_path / "roms"
    exe.write_text("binary")
    return exe, build_provenance(key, _sha256(exe))


def test_resume_refusal_accepts_an_equal_key(tmp_path: Path):
    """The same key and an unchanged executable are kept, with nothing to report."""
    exe, record = _keyed_exe(tmp_path, _key())

    assert resume_refusal(exe, record, _key()) == (None, [])


def test_resume_refusal_keeps_the_executable_after_an_environment_change(
    tmp_path: Path,
):
    """A key that differs only in the machine is kept, and the differences returned."""
    exe, record = _keyed_exe(tmp_path, _key(modules=("gcc",)))

    refusal, environment = resume_refusal(exe, record, _key())

    assert refusal is None
    assert environment == ["modules: ['gcc'] then, ['gcc', 'openmpi'] now"]


def test_resume_refusal_refuses_a_build_change_naming_only_it(tmp_path: Path):
    """A build difference refuses, naming the build field and not the machine's."""
    exe, record = _keyed_exe(tmp_path, _key(ucla_roms_commit="old", modules=("gcc",)))

    refusal, environment = resume_refusal(exe, record, _key())

    assert refusal is not None
    assert refusal.startswith("it was built with different settings")
    assert "ucla_roms_commit: 'old' then, 'abc123' now" in refusal
    assert "modules" not in refusal
    assert environment == []


def test_resume_refusal_refuses_an_executable_changed_after_the_build(
    tmp_path: Path,
):
    """An executable whose SHA-256 is not the recorded one is refused."""
    exe, record = _keyed_exe(tmp_path, _key(modules=("gcc",)))
    exe.write_text("rebuilt by hand")

    refusal, environment = resume_refusal(exe, record, _key())

    assert refusal is not None
    assert "changed after it was built" in refusal
    assert environment == []


@pytest.mark.parametrize("entry", ["not a key", None, ["a", "list"]])
def test_resume_refusal_refuses_an_unreadable_build_key(tmp_path: Path, entry: Any):
    """A build key entry that is not a mapping cannot be compared, so it is refused."""
    exe, record = _keyed_exe(tmp_path, _key())
    record[BUILD_KEY_ENTRY] = entry

    refusal, environment = resume_refusal(exe, record, _key())

    assert refusal == "its build record holds no readable build key"
    assert environment == []


def test_resume_refusal_without_an_executable(tmp_path: Path):
    """No executable is refused, naming its path."""
    _, record = _keyed_exe(tmp_path, _key())

    refusal, _ = resume_refusal(tmp_path / "missing", record, _key())

    assert refusal == f"there is no executable at {tmp_path / 'missing'}"


def test_key_version_is_two_and_compiler_version_is_environment():
    """The key is version 2 and holds the compiler version, an environment field."""
    assert ROMS_BUILD_KEY_VERSION == 2
    assert "compiler_version" in _key().record()
    assert "compiler_version" in ENVIRONMENT_FIELDS


def test_pin_drift_sets_name_real_fields_and_make_variables():
    """The pin's drift sets are narrower than the resume rule's and name real things."""
    fields = {field.name for field in dataclasses.fields(RomsBuildKey)}

    assert fields >= PIN_DRIFT_FIELDS
    assert PIN_DRIFT_FIELDS < ENVIRONMENT_FIELDS
    assert PIN_DRIFT_MAKE_VARIABLES < ENVIRONMENT_MAKE_VARIABLES
    assert set(MAKEDEFS_USER_OPTIONS) >= PIN_DRIFT_MAKE_VARIABLES


def _pin_split(**overrides: Any) -> tuple[list[str], list[str]]:
    return _key().split_differences(
        _key(**overrides).record(),
        environment_fields=PIN_DRIFT_FIELDS,
        environment_make_variables=PIN_DRIFT_MAKE_VARIABLES,
    )


@pytest.mark.parametrize(
    "overrides",
    [
        {"system": "other"},
        {"modules": ("gcc", "openmpi/5")},
        {"compiler_version": "GNU Fortran 14"},
        {"prefixes": {"NETCDFHOME": "/opt/netcdf-2", "PNETCDFHOME": None}},
        {"make_variables": {"MARBL": "yes", "COMPILER": "gnu", "MPI_WRAPPER": "/w"}},
        {"shell_make_variables": {"MPI_WRAPPER": "/w"}},
        {"key_version": ROMS_BUILD_KEY_VERSION + 1},
    ],
    ids=[
        "system",
        "modules",
        "compiler_version",
        "prefix",
        "mpi_wrapper",
        "shell_mpi_wrapper",
        "key_version",
    ],
)
def test_pin_split_treats_site_drift_as_environment(overrides: dict[str, Any]):
    """A module, compiler or wrapper change does not make a pinned build different."""
    build, environment = _pin_split(**overrides)

    assert build == []
    assert environment


@pytest.mark.parametrize(
    "overrides",
    [
        {"ucla_roms_commit": "other"},
        {"make_variables": {"MARBL": "yes", "COMPILER": "gnu", "BUILD_MODE": "debug"}},
        {"shell_make_variables": {"TARGET_FLAGS": ""}},
        {"compile_time_files": {}},
    ],
    ids=["commit", "build_mode", "shell_target_flags", "compile_time_files"],
)
def test_pin_split_treats_what_was_built_as_build(overrides: dict[str, Any]):
    """BUILD_MODE and a shell-set make variable are a different build for the pin."""
    build, environment = _pin_split(**overrides)

    assert build
    assert environment == []


def test_split_differences_defaults_are_the_resume_rule():
    """Without the keywords, BUILD_MODE is environment and the whole shell mapping is."""
    recorded = _key(
        make_variables={"MARBL": "yes", "COMPILER": "gnu", "BUILD_MODE": "debug"},
        shell_make_variables={"TARGET_FLAGS": ""},
    ).record()

    assert _key().split_differences(recorded) == _key().split_differences(
        recorded,
        environment_fields=ENVIRONMENT_FIELDS,
        environment_make_variables=ENVIRONMENT_MAKE_VARIABLES,
    )
    build, environment = _key().split_differences(recorded)
    assert build == []
    assert len(environment) == 2


def _identity(**overrides: Any) -> RomsBuildIdentity:
    fields: dict[str, Any] = {
        "codebases": {"roms": {"location": "https://r.git", "checkout_target": "v1"}},
        "compile_time_files": {"cppdefs.opt": "f" * 64},
        "marbl": True,
        "pio": False,
        "build_variables": {"BUILD_MODE": "debug"},
    }
    return RomsBuildIdentity(**{**fields, **overrides})


def test_identity_digest_is_stable_and_record_is_json():
    """Equal identities have equal digests however mappings were ordered."""
    a = _identity(build_variables={"A": "1", "B": "2"})
    b = _identity(build_variables={"B": "2", "A": "1"})

    assert a.digest() == b.digest()
    assert len(a.digest()) == 64
    assert a.record() == json.loads(json.dumps(a.record()))


@pytest.mark.parametrize(
    "overrides",
    [
        {"codebases": {"roms": {"location": "https://r.git", "checkout_target": "v2"}}},
        {"compile_time_files": {}},
        {"marbl": False},
        {"pio": True},
        {"build_variables": {}},
    ],
    ids=lambda o: next(iter(o)),
)
def test_identity_digest_differs_for_any_field_change(overrides: dict[str, Any]):
    """Changing any field of the identity changes its digest."""
    assert _identity(**overrides).digest() != _identity().digest()


def _write_exe(tmp_path: Path) -> Path:
    exe = tmp_path / "roms"
    exe.write_text("binary")
    return exe


def _record(exe: Path, key: RomsBuildKey, origin: BuildOrigin) -> dict[str, Any]:
    return build_provenance(key, _sha256(exe), origin=origin)


def test_kept_build_refusal_is_strict_for_a_compiled_build(tmp_path: Path):
    """A build that was not pinned follows the reuse rule: any difference refuses."""
    exe = _write_exe(tmp_path)
    record = _record(exe, _key(modules=("gcc",)), BuildOrigin.COMPILED)

    refusal = kept_build_refusal(exe, record, _key())

    assert refusal == reuse_refusal(exe, record, _key())
    assert refusal is not None
    assert "modules" in refusal


def test_kept_build_refusal_is_strict_for_a_cache_build(tmp_path: Path):
    """A build copied from the cache by key is not pinned."""
    exe = _write_exe(tmp_path)
    record = _record(exe, _key(compiler_version="old"), BuildOrigin.CACHE)

    assert kept_build_refusal(exe, record, _key()) is not None


def test_kept_build_refusal_without_a_record_follows_the_reuse_rule(tmp_path: Path):
    """No record at all is refused as `reuse_refusal` refuses it."""
    exe = _write_exe(tmp_path)

    assert kept_build_refusal(exe, None, _key()) == reuse_refusal(exe, None, _key())


def test_kept_build_refusal_tolerates_site_drift_for_a_pinned_build(tmp_path: Path):
    """A pinned build is kept across a module and compiler change."""
    exe = _write_exe(tmp_path)
    record = _record(
        exe, _key(modules=("gcc",), compiler_version="old"), BuildOrigin.PINNED
    )

    assert kept_build_refusal(exe, record, _key()) is None


def test_kept_build_refusal_refuses_a_different_pinned_build(tmp_path: Path):
    """A pinned build that differs in what was built is refused."""
    exe = _write_exe(tmp_path)
    record = _record(exe, _key(ucla_roms_commit="old"), BuildOrigin.PINNED)

    refusal = kept_build_refusal(exe, record, _key())

    assert refusal is not None
    assert "ucla_roms_commit" in refusal


def test_kept_build_refusal_refuses_a_changed_pinned_executable(tmp_path: Path):
    """The SHA-256 check applies to a pinned build too."""
    exe = _write_exe(tmp_path)
    record = _record(exe, _key(), BuildOrigin.PINNED)
    exe.write_text("edited")

    refusal = kept_build_refusal(exe, record, _key())

    assert refusal is not None
    assert "changed after it was built" in refusal


def test_kept_build_refusal_refuses_a_missing_executable_or_key(tmp_path: Path):
    """A pinned record without an executable or a readable key is refused."""
    exe = tmp_path / "roms"
    pinned = {BUILD_ORIGIN_ENTRY: "pinned", BUILD_KEY_ENTRY: _key().record()}

    assert "no executable" in str(kept_build_refusal(exe, pinned, _key()))
    exe.write_text("binary")
    assert "no build key" in str(
        kept_build_refusal(exe, {BUILD_ORIGIN_ENTRY: "pinned"}, _key())
    )


def test_build_provenance_writes_the_given_origin_and_digests():
    """The origin, identity digest and cache digest go into the record."""
    provenance = build_provenance(
        _key(),
        "a" * 64,
        origin=BuildOrigin.CACHE,
        identity_digest="i" * 64,
        cache_digest="c" * 64,
    )

    assert provenance[BUILD_ORIGIN_ENTRY] == "cache"
    assert provenance[BUILD_IDENTITY_ENTRY] == "i" * 64
    assert provenance[CACHE_DIGEST_ENTRY] == "c" * 64


def _pin_record(**changes):
    record = {
        "identity_digest": "i" * 8,
        "cache_digest": "c" * 8,
        "exe_sha256": "e" * 64,
        "build_key": {"ucla_roms_commit": "abc"},
        "namelist_schema": "RomsNamelistV0_17_0",
        "step": "s1",
        "pinned_at": "2026-12-10T00:00:00+00:00",
        "rebuild_request": "",
        "history": [{"cache_digest": "old"}],
    }
    record.update(changes)
    return record


def test_roms_build_pin_round_trips_through_its_record():
    pin = RomsBuildPin.from_record(_pin_record())

    assert pin is not None
    assert pin.cache_digest == "c" * 8
    assert pin.history == ({"cache_digest": "old"},)
    assert pin.record() == _pin_record()
    assert RomsBuildPin.from_record(pin.record()) == pin


def test_roms_build_pin_new_stamps_the_time():
    pin = RomsBuildPin.new(
        identity_digest="i",
        cache_digest="c",
        exe_sha256="e",
        build_key={},
        namelist_schema="S",
    )

    assert pin.step == "" and pin.rebuild_request == "" and pin.history == ()
    assert pin.pinned_at.endswith("+00:00")


@pytest.mark.parametrize(
    "changes",
    [
        {"identity_digest": ""},
        {"cache_digest": 3},
        {"exe_sha256": None},
        {"build_key": "text"},
        {"history": "text"},
        {"history": ["text"]},
        {"step": 5},
    ],
)
def test_roms_build_pin_from_record_is_none_when_malformed(changes):
    assert RomsBuildPin.from_record(_pin_record(**changes)) is None


def test_roms_build_pin_from_record_is_none_without_a_build_key():
    record = _pin_record()
    del record["build_key"]

    assert RomsBuildPin.from_record(record) is None


def test_roms_build_pin_from_record_defaults_optional_fields():
    record = _pin_record()
    for name in ("step", "pinned_at", "rebuild_request", "history"):
        del record[name]

    pin = RomsBuildPin.from_record(record)

    assert pin is not None and pin.step == "" and pin.history == ()
