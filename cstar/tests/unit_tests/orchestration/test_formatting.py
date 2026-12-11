import typing as t

import pytest
from pydantic import (
    BaseModel,
    ConfigDict,
    ValidationError,
    field_validator,
    model_validator,
)

from cstar.orchestration.formatting import format_validation_errors


class _Doc(BaseModel):
    model_config = ConfigDict(extra="forbid")

    name: str
    size: int = 0


class _Item(BaseModel):
    name: str
    size: int = 0

    @field_validator("size")
    @classmethod
    def _small(cls, value: int) -> int:
        if value < 0:
            raise ValueError
        if value > 10:
            raise ValueError("size must be at most 10")
        return value

    @model_validator(mode="after")
    def _not_reserved(self) -> "_Item":
        if self.name == "reserved":
            raise ValueError("an item may not be called 'reserved'")
        return self


class _Plan(BaseModel):
    items: list[_Item]

    @model_validator(mode="before")
    @classmethod
    def _refuse_legacy(cls, data: t.Any) -> t.Any:
        if isinstance(data, dict) and "legacy" in data:
            raise ValueError("rename 'legacy' to 'items'")
        return data


def _error(data: dict[str, object], model: type[BaseModel] = _Doc) -> ValidationError:
    with pytest.raises(ValidationError) as caught:
        model.model_validate(data)
    return caught.value


def test_format_validation_errors_names_the_input() -> None:
    """Verify an invalid value is reported with the value supplied."""
    ex = _error({"name": "a", "size": "big"})

    assert format_validation_errors(ex).startswith("`Invalid size value (big): ")


def test_format_validation_errors_omits_the_document_of_a_missing_field() -> None:
    """Verify a missing field is reported without echoing the whole document,
    which is the input pydantic records for it.
    """
    ex = _error({"size": 12345})

    assert format_validation_errors(ex) == "`Invalid name value: Field required`"


def test_format_validation_errors_shows_a_model_validator_message_alone() -> None:
    """Verify a model validator's refusal reads as its own sentence: no
    pydantic "Value error, " prefix, no repr quoting, no input dump or link.
    """
    ex = _error({"legacy": [], "items": []}, _Plan)

    assert format_validation_errors(ex) == "`rename 'legacy' to 'items'`"


def test_format_validation_errors_names_the_full_place() -> None:
    """Verify a problem inside a list is named by its full dotted place, not
    just the top-level field holding it.
    """
    ex = _error({"items": [{"name": "a"}, {"size": 1}]}, _Plan)

    assert (
        format_validation_errors(ex) == "`Invalid items.1.name value: Field required`"
    )


def test_format_validation_errors_strips_the_value_error_prefix() -> None:
    """Verify a field validator's message keeps the value supplied and drops
    pydantic's "Value error, " prefix.
    """
    ex = _error({"items": [{"name": "a", "size": 99}]}, _Plan)

    assert format_validation_errors(ex) == (
        "`Invalid items.0.size value (99): size must be at most 10`"
    )


def test_format_validation_errors_omits_a_mapping_input() -> None:
    """Verify a nested model validator's refusal does not echo the mapping it
    was given, which pydantic records as the input.
    """
    ex = _error({"items": [{"name": "reserved", "size": 1}]}, _Plan)

    assert format_validation_errors(ex) == (
        "`Invalid items.0 value: an item may not be called 'reserved'`"
    )


def test_format_validation_errors_keeps_pydantic_message_for_a_bare_error() -> None:
    """Verify a validator that raises without a message still reports a reason."""
    ex = _error({"items": [{"name": "a", "size": -1}]}, _Plan)

    message = format_validation_errors(ex)
    assert message.startswith("`Invalid items.0.size value (-1): ")
    assert not message.endswith(": `")
