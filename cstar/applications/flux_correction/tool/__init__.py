"""Barotropic flux correction for the offline driver.

Ported from offline-ccs-cdr ``scripts/flux_cor/`` at commit 95bbab3 (tool
version 1.0) and maintained here from that commit.  A docstring or comment that
cites "the README" means ``scripts/flux_cor/README.md`` in that repository at
that commit.
"""

import time
from collections.abc import Callable, Iterator
from contextlib import contextmanager
from typing import Any

__version__ = "1.0"
SOURCE_COMMIT = "95bbab3"

_sink: Callable[[str], None] | None = None
"""Where `log` sends a line instead of printing it; None on the command line."""


@contextmanager
def log_to(sink: Callable[[str], None]) -> Iterator[None]:
    """Send the lines `log` writes to `sink` (one string per call) inside the block, then restore printing."""
    global _sink
    previous, _sink = _sink, sink
    try:
        yield
    finally:
        _sink = previous


def log(*a: Any) -> None:
    """Print the arguments after a time stamp; these lines are the provenance log.

    Inside `log_to` the line goes to its sink, without the time stamp (the sink's own log adds one).
    """
    if _sink is not None:
        _sink(" ".join(str(x) for x in a))
        return
    print(time.strftime("%H:%M:%S"), *a, flush=True)
