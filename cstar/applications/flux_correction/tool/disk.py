"""Free-disk check before a large file is written (--no-disk-check skips it)."""

from __future__ import annotations

import os
import shutil
from typing import TYPE_CHECKING

if TYPE_CHECKING:
    import argparse

MARGIN = 0.10  # a file may use at most 1 - MARGIN of the free space of its directory


def add_argument(parser: argparse.ArgumentParser) -> None:
    parser.add_argument(
        "--no-disk-check",
        action="store_true",
        help="do not compare the estimated output size with the free disk of the output directory "
        "(that figure ignores quotas and macOS purgeable space, and counts a stale OUT.partial as used)",
    )


def check_free_disk(
    out: str, nbytes: float, what: str, enabled: bool = True
) -> int | None:
    """Raise unless `nbytes` (the estimated size of the file `out` about to be written) fits in the free space of its
    directory with a 10 % margin; returns the free bytes, or None when `enabled` is False (the directory is still
    required).  Nothing is written here.
    """
    folder = os.path.dirname(os.path.abspath(out))
    if not os.path.isdir(folder):
        raise FileNotFoundError(
            f"the output directory {folder} does not exist ({what} {out})"
        )
    if not enabled:
        return None
    free = shutil.disk_usage(folder).free
    if nbytes > (1.0 - MARGIN) * free:
        old = (
            f"; the old {out} is replaced only after the new file is complete, so old and new must fit together"
            if os.path.exists(out)
            else ""
        )
        raise ValueError(
            f"{what} {out} needs about {nbytes / 1e9:.2f} GB but only {free / 1e9:.2f} GB are free in {folder} "
            f"(a {MARGIN:.0%} margin is kept: at most {(1.0 - MARGIN) * free / 1e9:.2f} GB may be used){old}; "
            f"write elsewhere or make it smaller, or pass --no-disk-check if this figure is wrong (it ignores "
            f"quotas and macOS purgeable space, and counts a stale {out}.partial as used)"
        )
    return free
