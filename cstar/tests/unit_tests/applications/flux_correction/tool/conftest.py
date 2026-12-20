"""Fixtures of the flux correction tool tests."""

from __future__ import annotations

from typing import Any

import numpy as np
import pytest

from cstar.tests.unit_tests.applications.flux_correction.tool.synthetic import (
    load_fields,
)


@pytest.fixture(scope="session")
def fields13() -> dict[str, np.ndarray]:
    """The first 13 records (12 h) of the synthetic 3-D physics."""
    return load_fields(13)


@pytest.fixture(autouse=True)
def _quiet_numpy(request: Any) -> Any:
    """Land holds NaN in the synthetic fields; comparisons with it are meant, so numpy warnings stay off."""
    with np.errstate(invalid="ignore"):
        yield
