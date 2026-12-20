"""Barotropic flux correction for the offline driver.

Ported from offline-ccs-cdr ``scripts/flux_cor/`` at commit 95bbab3 (tool
version 1.0) and maintained here from that commit.  A docstring or comment that
cites "the README" means ``scripts/flux_cor/README.md`` in that repository at
that commit.
"""

import time
from typing import Any

__version__ = "1.0"
SOURCE_COMMIT = "95bbab3"


def log(*a: Any) -> None:
    """Print the arguments after a time stamp; these lines are the provenance log."""
    print(time.strftime("%H:%M:%S"), *a, flush=True)
