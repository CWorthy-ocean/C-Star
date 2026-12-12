import typing as t
from collections.abc import Mapping

if t.TYPE_CHECKING:
    from pydantic import ValidationError

TFormattable = t.TypeVar("TFormattable", contravariant=True)


class ModelFormatter(t.Protocol, t.Generic[TFormattable]):
    """Formats a `RunRequest` as a string."""

    def _apply_replacements(
        self,
        value: str,
        replacements: dict[str, str] | None = None,
    ) -> str:
        if not replacements:
            return value

        for k, v in replacements.items():
            value = value.replace(k, v)
        return value

    def _to_string(self, value: TFormattable) -> str: ...

    def format(
        self,
        value: TFormattable,
        updates: dict[str, str] | None = None,
    ) -> str:
        """Format the value.

        Parameters
        ----------
        value : TFormattable
            The value to be formatted.
        updates : dict[str, str]
            A mapping of string replacements to perform prior to final formatting.

        Returns
        -------
        str
        """
        s = self._to_string(value)

        if updates:
            s = self._apply_replacements(s, updates)
        return s


def format_validation_errors(ex: "ValidationError") -> str:
    """Display the contents of a validation error in a user-friendly format.

    Each problem is named by its dotted place in the document
    (`steps.0.blueprint`) and carries the validator's own message. The value
    supplied is shown only when it is a scalar: for a missing field or a failed
    model validator pydantic records the enclosing mapping (or list) as the
    input, and echoing it buries the message. Pydantic's error type and
    documentation link are left out.
    """
    messages: list[str] = []

    for error in ex.errors(include_url=False):
        # a validator's own exception, without pydantic's "Value error, " prefix;
        # pydantic's message stands in for an exception raised without one
        cause = (error.get("ctx") or {}).get("error")
        reason = (str(cause) if cause is not None else "") or error["msg"]
        where = ".".join(str(part) for part in error["loc"])
        value = error.get("input")

        if not where:
            msg = f"`{reason}`"
        elif error["type"] == "missing" or isinstance(value, Mapping | list | tuple):
            msg = f"`Invalid {where} value: {reason}`"
        else:
            msg = f"`Invalid {where} value ({value}): {reason}`"
        messages.append(msg)

    return ", ".join(messages)
