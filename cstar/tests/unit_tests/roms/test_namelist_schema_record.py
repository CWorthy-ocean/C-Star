"""Tests for the namelist schema `ROMSSimulation.build()` records beside the
executable and `attach()` reads back, so a resumed run writes the namelist its
executable was built for even after C-Star gains a newer schema.
"""

import hashlib
import json
import logging
import tempfile
from collections.abc import Callable, Iterator
from pathlib import Path
from typing import Any
from unittest import mock

import pytest
from pydantic import Field

from cstar.base.exceptions import CstarExpectationFailed
from cstar.io.source_data import SourceData
from cstar.marbl.external_codebase import MARBLExternalCodeBase
from cstar.roms.build_key import (
    BUILD_IDENTITY_ENTRY,
    BUILD_KEY_ENTRY,
    BUILD_ORIGIN_ENTRY,
    BUILT_AT_ENTRY,
    BUILT_ON_ENTRY,
    CACHE_DIGEST_ENTRY,
    EXE_SHA256_ENTRY,
    MAKEDEFS_USER_OPTIONS,
    build_provenance,
)
from cstar.roms.external_codebase import ROMSExternalCodeBase
from cstar.roms.file_system import BUILD_RECORD_NAME, ROMS_EXECUTABLE_NAME
from cstar.roms.input_dataset import ROMSInputDataset, ROMSPartitioning
from cstar.roms.namelist import (
    NAMELIST_SCHEMA_REGISTRY,
    UCLA_ROMS_0_17_0,
    UNRELEASED_NAMELIST_SCHEMA,
    CdrLiteSettingsV0_12_0,
    RomsNamelistV0_11_0,
    RomsNamelistV0_17_0,
    namelist_schema_for_ref,
)
from cstar.roms.simulation import ROMSSimulation
from cstar.system.manager import registered_context

FIXTURES = Path(__file__).parent / "fixtures"

UCLA_ROMS_NEXT = (0, 18, 0)


class _CdrLiteSettingsNext(CdrLiteSettingsV0_12_0):
    cdr_next_release_switch: bool = Field(default=True)


class _RomsNamelistNext(RomsNamelistV0_17_0):
    """A schema for a ucla-roms release after the newest one C-Star has, adding
    one always-written key, as a C-Star upgrade would.
    """

    cdr_lite_settings: _CdrLiteSettingsNext = Field(
        default_factory=_CdrLiteSettingsNext
    )


REGISTRY_WITH_NEXT_TIER = (
    *NAMELIST_SCHEMA_REGISTRY[:-1],
    (UCLA_ROMS_0_17_0, UCLA_ROMS_NEXT, RomsNamelistV0_17_0),
    (UCLA_ROMS_NEXT, None, _RomsNamelistNext),
)


@pytest.fixture
def registry_with_next_tier() -> Iterator[None]:
    """This C-Star after an upgrade that added a namelist schema, which a branch
    pin (the unreleased-ref schema) takes too.
    """
    with (
        mock.patch(
            "cstar.roms.namelist.NAMELIST_SCHEMA_REGISTRY", REGISTRY_WITH_NEXT_TIER
        ),
        mock.patch("cstar.roms.namelist.UNRELEASED_NAMELIST_SCHEMA", _RomsNamelistNext),
    ):
        yield


def _pin(checkout_target: str) -> mock._patch:
    """Pin every repository source (ucla-roms included) to `checkout_target`."""
    return mock.patch.object(
        SourceData,
        "checkout_target",
        new_callable=mock.PropertyMock,
        return_value=checkout_target,
    )


def _write_record(sim: ROMSSimulation, content: str) -> None:
    (sim.fs_manager.compile_time_code_dir / BUILD_RECORD_NAME).write_text(content)


@pytest.fixture
def staged_sim(stub_romssimulation: ROMSSimulation) -> Iterator[ROMSSimulation]:
    """`stub_romssimulation` pinned to a ucla-roms branch (so the newest release,
    which has no `cppdefs.opt` and needs no compile-time code), with a working
    directory a previous attempt staged, built and partitioned, its runtime
    namelist a real 0.17.0 one that agrees with the stub's build flags, and the
    codebase and linkage checks of `attach()` patched out.
    """
    sim = stub_romssimulation
    sim.codebase.source._identifier = "roms_branch"
    sim.compile_time_code = None
    np_xi, np_eta = sim.discretization.n_procs_x, sim.discretization.n_procs_y
    assert np_xi is not None and np_eta is not None

    sim.fs_manager.compile_time_code_dir.mkdir(parents=True, exist_ok=True)
    sim.fs_manager.runtime_code_dir.mkdir(parents=True, exist_ok=True)
    for f in sim.runtime_code.source:
        (sim.fs_manager.runtime_code_dir / f.basename).write_text("x")
    (sim.fs_manager.runtime_code_dir / sim._namelist_file).write_text(
        (FIXTURES / "example_namelist_v0_17_0.nml")
        .read_text()
        .replace("cdr_source = .false.", "cdr_source = .true.")
        .replace("cdr_forcing_type = ''", "cdr_forcing_type = 'parameterized'")
        .replace("use_marbl = .false.", "use_marbl = .true.")
        .replace("wrt_file_rst = .false.", "wrt_file_rst = .true.")
    )
    (sim.fs_manager.compile_time_code_dir / ROMS_EXECUTABLE_NAME).write_text("binary")

    inputs_dir = sim.fs_manager.input_datasets_dir
    inputs_dir.mkdir(parents=True, exist_ok=True)
    for inp in sim.input_datasets:
        path = inputs_dir / inp.source.basename
        path.write_text("x")
        if inp.partitionable:
            n = np_xi * np_eta
            for i in range(n):
                stem = path.with_suffix("")
                Path(f"{stem}{ROMSPartitioning.suffix(i, n)}").write_text("x")

    with (
        mock.patch("cstar.roms.simulation.verify_roms_linkage"),
        mock.patch.object(ROMSExternalCodeBase, "attach"),
        mock.patch.object(MARBLExternalCodeBase, "attach"),
        mock.patch.object(ROMSInputDataset, "get"),
        mock.patch.object(ROMSInputDataset, "partition"),
    ):
        yield sim


@pytest.fixture
def build(
    staged_sim: ROMSSimulation, stageddatacollection_remote_files
) -> Iterator[Callable[[], None]]:
    """Call `staged_sim.build()` with compilation and linkage checks patched out,
    the ucla-roms clone at commit ``abc123`` and MARBL at ``marbl1``.
    """
    sim = staged_sim
    sim.runtime_code._working_copy = stageddatacollection_remote_files(
        paths=[
            sim.fs_manager.runtime_code_dir / f.basename
            for f in sim.runtime_code.source
        ],
        sources=sim.runtime_code.source,
    )
    with tempfile.TemporaryDirectory() as tmpdir:
        (Path(tmpdir) / "Work").mkdir()
        (Path(tmpdir) / "Work" / "Makefile").touch()
        working_copy = mock.MagicMock(path=Path(tmpdir), checkout_hash="abc123")
        with (
            mock.patch("cstar.roms.simulation.rpath_link_flags", return_value=None),
            mock.patch("cstar.roms.simulation.assert_single_toolchain_stack"),
            mock.patch("cstar.roms.simulation.explicit_mpi_wrapper", return_value=None),
            mock.patch(
                "cstar.roms.simulation._get_sha256_hash", return_value="dummy_hash"
            ),
            mock.patch(
                "subprocess.run",
                return_value=mock.MagicMock(returncode=0, stderr=""),
            ),
            mock.patch.object(
                ROMSExternalCodeBase,
                "working_copy",
                new_callable=mock.PropertyMock,
                return_value=working_copy,
            ),
            mock.patch.object(
                MARBLExternalCodeBase,
                "working_copy",
                new_callable=mock.PropertyMock,
                return_value=mock.MagicMock(checkout_hash="marbl1"),
            ),
        ):

            def _build() -> None:
                with pytest.warns(UserWarning, match="not a release tag"):
                    sim.build(rebuild=True)

            yield _build


def test_branch_pinned_build_records_newest_schema(
    staged_sim: ROMSSimulation, build: Callable[[], None]
):
    """A build records the schema it selected, with the pin and the commit it built."""
    sim = staged_sim
    checkout_target = sim.codebase.source.checkout_target
    assert checkout_target == "roms_branch"

    # the system file the build records is that of the selected system, so pin it
    system_file = registered_context("linux_x86_64").system_file
    assert system_file is not None
    with mock.patch.object(
        ROMSSimulation, "_system_spec_record", return_value=system_file.record()
    ):
        build()

    record_path = sim.fs_manager.compile_time_code_dir / BUILD_RECORD_NAME
    record = json.loads(record_path.read_text())
    assert record == {
        "namelist_schema": UNRELEASED_NAMELIST_SCHEMA.__name__,
        "ucla_roms_ref": checkout_target,
        "ucla_roms_commit": "abc123",
        "system_spec": system_file.record(),
        BUILD_KEY_ENTRY: sim.build_key().record(),
        EXE_SHA256_ENTRY: "dummy_hash",
        BUILT_ON_ENTRY: record[BUILT_ON_ENTRY],
        BUILT_AT_ENTRY: record[BUILT_AT_ENTRY],
        BUILD_ORIGIN_ENTRY: "compiled",
        BUILD_IDENTITY_ENTRY: sim._build_identity().digest(),
        CACHE_DIGEST_ENTRY: "",
    }
    assert record[BUILD_KEY_ENTRY]["marbl_commit"] == "marbl1"
    assert isinstance(record[BUILT_ON_ENTRY], str)
    assert isinstance(record[BUILT_AT_ENTRY], str)
    assert sim._namelist_schema is UNRELEASED_NAMELIST_SCHEMA


def test_a_failed_record_write_warns_and_leaves_no_stale_record(
    staged_sim: ROMSSimulation,
    build: Callable[[], None],
    caplog: pytest.LogCaptureFixture,
):
    """A rebuild removes the previous build's record before compiling; a write
    that then fails is warned about, never a reason to stop the run.
    """
    sim = staged_sim
    _write_record(sim, json.dumps({"namelist_schema": "RomsNamelistV0_11_0"}))
    caplog.set_level(logging.WARNING, logger=sim.log.name)
    real_write_text = Path.write_text

    def _write_text(path: Path, *args, **kwargs):
        if path.name == BUILD_RECORD_NAME:
            raise OSError("disk full")
        return real_write_text(path, *args, **kwargs)

    with mock.patch.object(Path, "write_text", _write_text):
        build()

    assert not (sim.fs_manager.compile_time_code_dir / BUILD_RECORD_NAME).exists()
    assert sim._namelist_schema is UNRELEASED_NAMELIST_SCHEMA
    assert any("disk full" in r.message for r in caplog.records)


def test_resume_writes_the_recorded_schema_after_a_newer_one_is_added(
    staged_sim: ROMSSimulation, registry_with_next_tier, tmp_path: Path
):
    """A branch pin built under 0.17.0's schema resumes with it, though this
    C-Star would now select a newer one, and the written namelist lacks the
    newer schema's key.
    """
    sim = staged_sim
    _write_record(sim, json.dumps({"namelist_schema": "RomsNamelistV0_17_0"}))
    with pytest.warns(UserWarning, match="not a release tag"):
        assert namelist_schema_for_ref(sim.codebase.source.checkout_target) is (
            _RomsNamelistNext
        )

    sim.attach()
    nml = sim.roms_runtime_settings

    assert type(nml) is RomsNamelistV0_17_0
    written = tmp_path / "roms.nml"
    nml.write(written)
    assert "implicit_fs" in written.read_text()
    assert "cdr_next_release_switch" not in written.read_text()


def test_tag_pinned_resume_is_unchanged(
    staged_sim: ROMSSimulation, registry_with_next_tier
):
    """A release tag selects the schema it was built with, before and after an upgrade."""
    sim = staged_sim
    (sim.fs_manager.runtime_code_dir / sim._namelist_file).write_text(
        (FIXTURES / "example_namelist_v0_11_0.nml").read_text()
    )
    _write_record(sim, json.dumps({"namelist_schema": "RomsNamelistV0_11_0"}))

    with _pin("v0.11.0"):
        sim.attach()
        _, schema, _ = sim._read_raw_namelist()
        assert schema is namelist_schema_for_ref("v0.11.0") is RomsNamelistV0_11_0
    assert sim._namelist_schema is RomsNamelistV0_11_0


def test_resume_without_a_record_selects_from_the_ref(
    staged_sim: ROMSSimulation,
    registry_with_next_tier,
    caplog: pytest.LogCaptureFixture,
):
    """A build by an earlier C-Star has no record: the schema is selected from the pin, as before."""
    sim = staged_sim
    caplog.set_level(logging.DEBUG, logger=sim.log.name)

    # `attach` selects the schema itself, so the warning may come from either call
    with pytest.warns(UserWarning, match="not a release tag"):
        sim.attach()
        _, schema, chosen_by = sim._read_raw_namelist()

    assert schema is _RomsNamelistNext
    assert "roms_branch" in chosen_by
    assert sum("No build record" in r.message for r in caplog.records) == 1


@pytest.mark.parametrize("content", ["{not json", "[]", '{"other": 1}'])
def test_resume_with_an_unreadable_record_warns_and_selects_from_the_ref(
    staged_sim: ROMSSimulation, caplog: pytest.LogCaptureFixture, content: str
):
    """A record that cannot be read is warned about, never a reason to stop the run."""
    sim = staged_sim
    _write_record(sim, content)
    caplog.set_level(logging.WARNING, logger=sim.log.name)

    sim.attach()

    assert sim._namelist_schema is None
    assert any(
        "Could not read the namelist schema" in r.message for r in caplog.records
    )


def test_resume_refuses_a_schema_this_cstar_does_not_have(
    staged_sim: ROMSSimulation,
):
    """A recorded schema this C-Star lacks is refused, naming it and the way to
    rebuild, and drops the schema an earlier attach adopted.
    """
    sim = staged_sim
    _write_record(sim, json.dumps({"namelist_schema": "RomsNamelistV0_17_0"}))
    sim.attach()
    assert sim._namelist_schema is RomsNamelistV0_17_0
    _write_record(sim, json.dumps({"namelist_schema": "RomsNamelistV0_99_0"}))

    with pytest.raises(CstarExpectationFailed) as exc_info:
        sim.attach()

    message = str(exc_info.value)
    assert "'RomsNamelistV0_99_0'" in message
    assert "upgrade cstar-ocean" in message
    assert "--clobber" in message
    assert sim._namelist_schema is None


@pytest.fixture
def keyed_sim(
    staged_sim: ROMSSimulation, monkeypatch: pytest.MonkeyPatch
) -> Iterator[ROMSSimulation]:
    """`staged_sim` with its codebases staged (ucla-roms at ``abc123``, MARBL at
    ``marbl1``) so that it can compose its build key, and no Makedefs option in
    the environment.
    """
    for name in MAKEDEFS_USER_OPTIONS:
        monkeypatch.delenv(name, raising=False)
    working_copy = mock.MagicMock(checkout_hash="abc123")
    with (
        mock.patch("cstar.roms.simulation.rpath_link_flags", return_value=None),
        mock.patch("cstar.roms.simulation.explicit_mpi_wrapper", return_value=None),
        mock.patch.object(
            ROMSExternalCodeBase,
            "working_copy",
            new_callable=mock.PropertyMock,
            return_value=working_copy,
        ),
        mock.patch.object(
            MARBLExternalCodeBase,
            "working_copy",
            new_callable=mock.PropertyMock,
            return_value=mock.MagicMock(checkout_hash="marbl1"),
        ),
    ):
        yield staged_sim


def _write_keyed_record(sim: ROMSSimulation, **overrides: object) -> None:
    """Write the record a build of `sim` would, for the executable now on disk,
    with any entries in `overrides` replacing the real ones.
    """
    exe = sim.fs_manager.compile_time_code_dir / ROMS_EXECUTABLE_NAME
    provenance = build_provenance(
        sim.build_key(), hashlib.sha256(exe.read_bytes()).hexdigest()
    )
    record = {"namelist_schema": "RomsNamelistV0_17_0", **provenance, **overrides}
    _write_record(sim, json.dumps(record))


def test_resume_accepts_a_record_with_the_same_build_key(
    keyed_sim: ROMSSimulation, caplog: pytest.LogCaptureFixture
):
    """A record whose key and executable hash match is accepted, with no warning."""
    sim = keyed_sim
    _write_keyed_record(sim)

    sim.attach()

    assert sim.exe_path == sim.fs_manager.compile_time_code_dir / ROMS_EXECUTABLE_NAME
    assert sim._namelist_schema is RomsNamelistV0_17_0
    assert "built in another environment" not in caplog.text


def test_resume_refuses_a_record_with_another_build_key(keyed_sim: ROMSSimulation):
    """A record built for another commit is refused, naming the field and `--clobber`."""
    sim = keyed_sim
    _write_keyed_record(sim)
    path = sim.fs_manager.compile_time_code_dir / BUILD_RECORD_NAME
    record = json.loads(path.read_text())
    record[BUILD_KEY_ENTRY]["ucla_roms_commit"] = "other"
    path.write_text(json.dumps(record))

    with pytest.raises(CstarExpectationFailed) as exc_info:
        sim.attach()

    message = str(exc_info.value)
    assert "Cannot resume simulation" in message
    assert "ucla_roms_commit: 'other' then, 'abc123' now" in message
    assert "--clobber" in message
    assert sim.exe_path is None


def _edit_recorded_key(
    sim: ROMSSimulation, edit: Callable[[dict[str, Any]], None]
) -> None:
    """Apply `edit` to the build key in `sim`'s build record."""
    path = sim.fs_manager.compile_time_code_dir / BUILD_RECORD_NAME
    record = json.loads(path.read_text())
    edit(record[BUILD_KEY_ENTRY])
    path.write_text(json.dumps(record))


@pytest.mark.parametrize(
    ("field", "edit"),
    [
        ("modules", lambda k: k.update(modules=["old-module"])),
        ("prefixes.NETCDFHOME", lambda k: k["prefixes"].update(NETCDFHOME="/old")),
        ("system", lambda k: k.update(system="old-system")),
        (
            "make_variables.MPI_WRAPPER",
            lambda k: k["make_variables"].update(MPI_WRAPPER="/old/bin/mpifort"),
        ),
        ("make_variables.COMPILER", lambda k: k["make_variables"].update(COMPILER="x")),
        (
            "shell_make_variables.TARGET_FLAGS",
            lambda k: k["shell_make_variables"].update(TARGET_FLAGS=""),
        ),
        ("key_version", lambda k: k.update(key_version=0)),
    ],
    ids=lambda v: v if isinstance(v, str) else "",
)
def test_resume_keeps_the_executable_when_only_the_environment_changed(
    keyed_sim: ROMSSimulation,
    caplog: pytest.LogCaptureFixture,
    field: str,
    edit: Callable[[dict[str, Any]], None],
):
    """A key that differs only in the machine resumes with the executable and warns,
    naming the field.
    """
    sim = keyed_sim
    _write_keyed_record(sim)
    _edit_recorded_key(sim, edit)
    caplog.set_level(logging.WARNING, logger=sim.log.name)

    sim.attach()

    assert sim.exe_path == sim.fs_manager.compile_time_code_dir / ROMS_EXECUTABLE_NAME
    (warning,) = [
        r.message for r in caplog.records if "built in another environment" in r.message
    ]
    assert f"{field}: " in warning
    assert "keeps it rather than rebuilding" in warning


def test_resume_refuses_a_changed_build_switch_naming_only_it(
    keyed_sim: ROMSSimulation, caplog: pytest.LogCaptureFixture
):
    """A blueprint-set make switch that differs refuses, even with a machine change
    beside it, and the refusal names only the switch.
    """
    sim = keyed_sim
    _write_keyed_record(sim)

    def edit(key: dict[str, Any]) -> None:
        key["modules"] = ["old-module"]
        key["make_variables"]["MARBL"] = "no"

    _edit_recorded_key(sim, edit)

    with pytest.raises(CstarExpectationFailed) as exc_info:
        sim.attach()

    message = str(exc_info.value)
    assert "make_variables.MARBL: 'no' then, 'yes' now" in message
    assert "modules" not in message
    assert "--clobber" in message
    assert sim.exe_path is None
    assert "built in another environment" not in caplog.text


def test_resume_refuses_an_executable_changed_after_the_build(
    keyed_sim: ROMSSimulation,
):
    """An executable whose SHA-256 is not the recorded one is refused."""
    sim = keyed_sim
    _write_keyed_record(sim)
    (sim.fs_manager.compile_time_code_dir / ROMS_EXECUTABLE_NAME).write_text("edited")

    with pytest.raises(CstarExpectationFailed) as exc_info:
        sim.attach()

    message = str(exc_info.value)
    assert "changed after it was built" in message
    assert "--clobber" in message


def test_resume_reports_a_build_key_that_cannot_be_checked(keyed_sim: ROMSSimulation):
    """A file the key check cannot read is one of the listed problems, not a traceback."""
    sim = keyed_sim
    _write_keyed_record(sim)

    with (
        mock.patch.object(
            ROMSSimulation,
            "build_key",
            side_effect=PermissionError("compile-time file unreadable"),
        ),
        pytest.raises(CstarExpectationFailed) as exc_info,
    ):
        sim.attach()

    message = str(exc_info.value)
    assert "Cannot resume simulation" in message
    assert "its build key cannot be checked" in message
    assert "compile-time file unreadable" in message


def test_resume_accepts_a_record_without_a_build_key(
    keyed_sim: ROMSSimulation, caplog: pytest.LogCaptureFixture
):
    """A record an earlier C-Star wrote (schema only) is accepted, with a debug note."""
    sim = keyed_sim
    _write_record(sim, json.dumps({"namelist_schema": "RomsNamelistV0_17_0"}))
    caplog.set_level(logging.DEBUG, logger=sim.log.name)

    sim.attach()

    assert sim.exe_path == sim.fs_manager.compile_time_code_dir / ROMS_EXECUTABLE_NAME
    assert sum("holds no build key" in r.message for r in caplog.records) == 1
