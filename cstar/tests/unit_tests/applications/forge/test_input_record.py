"""Tests for the pure input-record module."""

import json
import logging
import os
from pathlib import Path

import pytest

from cstar.applications.forge.input_record import InputRecord


def _file(tmp_path: Path, name: str = "a.nc", size: int = 10) -> Path:
    path = tmp_path / name
    path.write_bytes(b"x" * size)
    return path


def test_round_trip(tmp_path: Path) -> None:
    path = tmp_path / "rec.json"
    record = InputRecord()
    record.record([_file(tmp_path)], "grid", "abc")
    record.save(path)

    loaded = InputRecord.load(path)

    assert not loaded.legacy
    assert loaded.files == {"a.nc": {"input": "grid", "size": 10, "fingerprint": "abc"}}


def test_save_is_atomic_and_leaves_no_temp_file(tmp_path: Path) -> None:
    directory = tmp_path / "d"
    directory.mkdir()
    path = directory / "rec.json"
    InputRecord().save(path)
    InputRecord().save(path)

    assert [p.name for p in directory.iterdir()] == ["rec.json"]


def test_missing_record_is_legacy(tmp_path: Path) -> None:
    loaded = InputRecord.load(tmp_path / "rec.json")

    assert loaded.legacy
    assert loaded.files == {}


@pytest.mark.parametrize(
    "text",
    [
        "{not json",
        "[]",
        '{"version": 2, "files": {}}',
        '{"version": 1, "files": []}',
        '{"version": 1, "files": {"a.nc": {"size": "big"}}}',
    ],
)
def test_malformed_record_is_empty_with_warning(
    tmp_path: Path, caplog: pytest.LogCaptureFixture, text: str
) -> None:
    path = tmp_path / "rec.json"
    path.write_text(text)

    with caplog.at_level(logging.WARNING):
        loaded = InputRecord.load(path)

    assert not loaded.legacy
    assert loaded.files == {}
    assert "malformed" in caplog.text


def test_unreadable_record_is_empty_with_warning(
    tmp_path: Path, caplog: pytest.LogCaptureFixture
) -> None:
    # A directory where the file should be cannot be read as text.
    path = tmp_path / "rec.json"
    path.mkdir()

    with caplog.at_level(logging.WARNING):
        loaded = InputRecord.load(path)

    assert not loaded.legacy
    assert "Cannot read" in caplog.text


def test_trusted_when_name_size_and_fingerprint_match(tmp_path: Path) -> None:
    path = _file(tmp_path)
    record = InputRecord()
    record.record([path], "grid", "abc")

    assert record.untrusted_reason(path, "abc") is None


def test_untrusted_reasons(tmp_path: Path) -> None:
    path = _file(tmp_path)
    record = InputRecord()

    assert "not recorded" in str(record.untrusted_reason(path, "abc"))

    record.record([path], "grid", "abc")
    assert "different settings" in str(record.untrusted_reason(path, "other"))

    path.write_bytes(b"x")
    assert "size changed" in str(record.untrusted_reason(path, "abc"))


def test_forget_drops_the_entry(tmp_path: Path) -> None:
    path = _file(tmp_path)
    record = InputRecord()
    record.record([path], "grid", "abc")
    record.forget(path)
    record.forget(path)

    assert record.files == {}


def test_save_failure_warns_and_does_not_raise(
    tmp_path: Path,
    caplog: pytest.LogCaptureFixture,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    directory = tmp_path / "d"
    directory.mkdir()
    path = directory / "rec.json"

    def boom(*args: object) -> None:
        raise OSError("disk full")

    monkeypatch.setattr(os, "replace", boom)
    with caplog.at_level(logging.WARNING):
        InputRecord().save(path)

    assert "Cannot write" in caplog.text
    assert list(directory.iterdir()) == []


def test_save_into_missing_directory_warns(
    tmp_path: Path, caplog: pytest.LogCaptureFixture
) -> None:
    with caplog.at_level(logging.WARNING):
        InputRecord().save(tmp_path / "nope" / "rec.json")

    assert "Cannot write" in caplog.text


def test_saved_file_is_plain_json(tmp_path: Path) -> None:
    path = tmp_path / "rec.json"
    InputRecord().save(path)

    assert json.loads(path.read_text()) == {"version": 1, "files": {}}
