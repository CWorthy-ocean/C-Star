"""The record of the input files a Forge step completed.

roms-tools chooses the final names of the files it saves, so a file cannot be
written under a temporary name and renamed once complete. A job killed while
writing (out of memory, walltime) therefore leaves a truncated file under its
real name. The record, kept in ``input_data/``, lists each file a step finished,
with its size and a fingerprint of the settings that made it, so a later attempt
reuses only files it can vouch for. This module only persists and checks the
record; the generator decides what to fingerprint and when to delete.

Files are only ``stat``-ed: their bytes are never read.
"""

from __future__ import annotations

import json
import logging
import os
import tempfile
from dataclasses import dataclass, field
from typing import TYPE_CHECKING, Any, Final

if TYPE_CHECKING:
    from pathlib import Path

log = logging.getLogger(__name__)

RECORD_VERSION: Final[int] = 1


@dataclass
class InputRecord:
    """The files a Forge step completed.

    Attributes
    ----------
    files : dict[str, dict[str, Any]]
        Per file name: ``{"input": step name, "size": bytes, "fingerprint": hex}``.
    legacy : bool
        True when no record existed at all: the directory predates the record.
    """

    files: dict[str, dict[str, Any]] = field(default_factory=dict)
    legacy: bool = False

    @classmethod
    def load(cls, path: Path) -> InputRecord:
        """Read the record at ``path``.

        A missing file gives a ``legacy`` record. An unreadable or malformed one
        gives an empty record and a warning: nothing can be vouched for, so the
        files it should have listed are regenerated.
        """
        try:
            text = path.read_text()
        except FileNotFoundError:
            return cls(legacy=True)
        except OSError as exc:
            log.warning("Cannot read the input record %s (%s)", path, exc)
            return cls()
        try:
            data = json.loads(text)
            files = data["files"]
            if data["version"] != RECORD_VERSION or not isinstance(files, dict):
                raise ValueError(f"unsupported record version {data['version']!r}")
            for entry in files.values():
                int(entry["size"])
                str(entry["fingerprint"])
                str(entry["input"])
        except (ValueError, KeyError, TypeError, AttributeError) as exc:
            log.warning("The input record %s is malformed (%s)", path, exc)
            return cls()
        return cls(files=files)

    def save(self, path: Path) -> None:
        """Write the record atomically. A failure warns; it never raises."""
        tmp_name: str | None = None
        try:
            payload = json.dumps(
                {"version": RECORD_VERSION, "files": self.files}, indent=1
            )
            fd, tmp_name = tempfile.mkstemp(
                dir=path.parent, prefix=path.name + ".", suffix=".tmp"
            )
            with os.fdopen(fd, "w") as handle:
                handle.write(payload)
            os.replace(tmp_name, path)
            tmp_name = None
        except OSError as exc:
            log.warning("Cannot write the input record %s (%s)", path, exc)
        finally:
            if tmp_name is not None:
                try:
                    os.unlink(tmp_name)
                except OSError:
                    pass

    def untrusted_reason(self, path: Path, fingerprint: str) -> str | None:
        """Why ``path`` cannot be trusted, or ``None`` when it can.

        Trusted means: its name is recorded, the recorded size is its size on
        disk, and the recorded fingerprint is ``fingerprint``.
        """
        entry = self.files.get(path.name)
        if entry is None:
            return "not recorded: an earlier attempt stopped while writing it"
        if int(entry["size"]) != path.stat().st_size:
            return "size changed since it was recorded"
        if entry["fingerprint"] != fingerprint:
            return "made with different settings"
        return None

    def record(self, paths: list[Path], input_name: str, fingerprint: str) -> None:
        """Record ``paths`` as complete files of ``input_name``."""
        for path in paths:
            try:
                size = path.stat().st_size
            except OSError:
                continue
            self.files[path.name] = {
                "input": input_name,
                "size": size,
                "fingerprint": fingerprint,
            }

    def forget(self, path: Path) -> None:
        """Drop the entry for ``path``, if any."""
        self.files.pop(path.name, None)
