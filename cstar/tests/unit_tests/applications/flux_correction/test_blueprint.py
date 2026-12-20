"""The ``flux_correction`` blueprint."""

from pathlib import Path

import pytest
from pydantic import ValidationError

from cstar.applications.flux_correction.blueprint import FluxCorrectionBlueprint


def blueprint(tmp_path: Path, **fields: object) -> FluxCorrectionBlueprint:
    return FluxCorrectionBlueprint.model_validate(
        {
            "name": "flux",
            "description": "d",
            "working_dir": str(tmp_path),
            **fields,
        }
    )


def test_the_defaults(tmp_path: Path) -> None:
    bp = blueprint(tmp_path)
    assert bp.application == "flux_correction"
    assert bp.schema_version == "1.0.0"
    assert bp.offline_blueprint == ""  # the directive sets it
    assert bp.check is True


def test_an_unknown_field_is_refused(tmp_path: Path) -> None:
    with pytest.raises(ValidationError, match="dt"):
        blueprint(tmp_path, dt=900)
