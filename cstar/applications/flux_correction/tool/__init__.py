"""Barotropic flux correction for the offline driver.

Ported from offline-ccs-cdr ``scripts/flux_cor/`` at commit 95bbab3 (tool
version 1.0) and maintained here from that commit.  A docstring or comment that
cites "the README" means ``scripts/flux_cor/README.md`` in that repository at
that commit.
"""

import logging
import sys
import time
from typing import Any

__version__ = "1.0"
SOURCE_COMMIT = "95bbab3"

logger = logging.getLogger(__name__)
"""The tool's log, the provenance log of a correction; `log` writes to it."""
logger.setLevel(logging.INFO)


def log(*a: Any) -> None:
    """Write the arguments, joined by spaces, as one line of the tool's log."""
    logger.info(" ".join(str(x) for x in a))


class StdoutHandler(logging.Handler):
    """Print each line to the current ``sys.stdout`` after a time stamp, as the command line does."""

    def emit(self, record: logging.LogRecord) -> None:
        """Print `record` as ``HH:MM:SS message``."""
        stamp = time.strftime("%H:%M:%S", time.localtime(record.created))
        print(stamp, record.getMessage(), file=sys.stdout, flush=True)


def print_log() -> None:
    """Print the tool's log lines on stdout, for the command line; once, however often it is called."""
    if not any(isinstance(h, StdoutHandler) for h in logger.handlers):
        logger.addHandler(StdoutHandler())
