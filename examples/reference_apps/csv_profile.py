r"""Profile one bounded synthetic CSV for the ``profile.csv`` version 1 reference capability.

This is application code, deliberately outside the framework core. It follows the
Q7 rules in ``.scratch/framework/workload-and-release.md`` exactly:

* strict UTF-8 with an optional leading BOM; LF or CRLF record terminators;
* RFC 4180 quoting only: a quote may open a field and ``""`` escapes a quote
  inside it; any other quote, or a bare CR outside quotes, is malformed;
* a unique, nonempty header of 1-32 columns (names trimmed of ASCII
  spaces/tabs), at most 10,000 data rows and 1 MiB of input;
* no empty physical records and no rows wider or narrower than the header;
* numeric cells match ``-?(0|[1-9][0-9]*)(\.[0-9]{1,6})?`` with at most 18
  digits; min/max/mean use exact 40-digit decimal arithmetic, round-half-even
  to six places, and normalise negative zero.

The input is untrusted. Nothing is evaluated (formula-like text is just text),
and rejection reasons are fixed codes that never echo input values. The output
never contains sampled cell values.

The module imports only the standard library, so it has no dependency on
framework internals and can be vendored into an installed handler unchanged.
"""

from __future__ import annotations

import re
from collections.abc import Iterator
from dataclasses import dataclass, field
from decimal import ROUND_HALF_EVEN, Context, Decimal
from typing import Any

MAX_INPUT_BYTES = 1048576
MAX_ROWS = 10000
MAX_COLUMNS = 32
MAX_HEADER_CHARACTERS = 128
MAX_NUMERIC_DIGITS = 18

_BOM = b"\xef\xbb\xbf"
_TRIM = " \t"
_NUMERIC = re.compile(r"-?(?:0|[1-9][0-9]*)(?:\.[0-9]{1,6})?")
# Ten thousand 18-digit values sum to at most 23 significant digits; 40 digits
# keeps every sum exact and the single division well beyond six places.
_EXACT = Context(prec=40, rounding=ROUND_HALF_EVEN, traps=[])
_SIX_PLACES = Decimal("0.000001")


class ProfileRejected(ValueError):
    """Report why input is outside the contract using a fixed, value-free reason code."""

    def __init__(self, code: str) -> None:
        """Keep only the safe reason code; no input bytes enter the message."""
        super().__init__(code)
        self.code = code


@dataclass
class _Column:
    """Accumulate one column's statistics without retaining any cell values."""

    name: str
    missing: int = 0
    is_text: bool = False
    count: int = 0
    total: Decimal = field(default_factory=lambda: Decimal(0))
    minimum: Decimal | None = None
    maximum: Decimal | None = None

    def add(self, raw: str) -> None:
        """Classify one trimmed cell as missing, numeric or text."""
        value = raw.strip(_TRIM)
        if not value:
            self.missing += 1
            return
        if self.is_text:
            return
        number = _parse_numeric(value)
        if number is None:
            self.is_text = True
            return
        self.count += 1
        self.total = _EXACT.add(self.total, number)
        self.minimum = number if self.minimum is None else min(self.minimum, number)
        self.maximum = number if self.maximum is None else max(self.maximum, number)

    def summary(self) -> dict[str, Any]:
        """Return the contract's column object; only numeric columns carry statistics."""
        result: dict[str, Any] = {"name": self.name, "missingCount": self.missing}
        if self.is_text:
            result["kind"] = "text"
        elif self.count == 0 or self.minimum is None or self.maximum is None:
            result["kind"] = "empty"
        else:
            mean = _EXACT.divide(self.total, Decimal(self.count))
            result["kind"] = "numeric"
            result["numeric"] = {
                "count": self.count,
                "min": _six_places(self.minimum),
                "max": _six_places(self.maximum),
                "mean": _six_places(mean),
            }
        return result


def _parse_numeric(value: str) -> Decimal | None:
    """Accept only the bounded decimal syntax; exponents, NaN and Infinity are text."""
    if _NUMERIC.fullmatch(value) is None:
        return None
    if sum(character.isdigit() for character in value) > MAX_NUMERIC_DIGITS:
        return None
    # Construct from the exact source string, never through a binary float.
    return Decimal(value)


def _six_places(value: Decimal) -> str:
    """Format with six places, rounding half-even and normalising negative zero."""
    rounded = value.quantize(_SIX_PLACES, rounding=ROUND_HALF_EVEN, context=_EXACT)
    if rounded.is_zero():
        rounded = abs(rounded)
    return f"{rounded:f}"


def _quoted_field(text: str, position: int) -> tuple[str, int]:
    """Read a quoted field starting at its opening quote; return value and next index."""
    parts: list[str] = []
    position += 1
    while True:
        closing = text.find('"', position)
        if closing < 0:
            raise ProfileRejected("malformed_quoting")
        parts.append(text[position:closing])
        position = closing + 1
        if not text.startswith('"', position):
            return "".join(parts), position
        parts.append('"')  # "" escapes one quote
        position += 1


def _unquoted_field(text: str, position: int) -> tuple[str, int]:
    """Read an unquoted field; a quote anywhere inside it is malformed."""
    end = position
    while end < len(text) and text[end] not in ',\r\n"':
        end += 1
    if text.startswith('"', end):
        raise ProfileRejected("malformed_quoting")
    return text[position:end], end


def _records(text: str) -> Iterator[list[str]]:
    """Split strict RFC 4180 records; quoted fields may contain commas and newlines.

    A physical record with no characters before its terminator is rejected. A
    record holding only ``""`` is not physically empty: it is one missing cell.
    """
    position, length = 0, len(text)
    while position < length:
        if text[position] in "\r\n":
            raise ProfileRejected("empty_record")
        fields: list[str] = []
        while True:
            reader = _quoted_field if text.startswith('"', position) else _unquoted_field
            value, position = reader(text, position)
            fields.append(value)
            if position >= length:
                break
            separator = text[position]
            if separator == ",":
                position += 1
                continue
            if separator == "\n":
                position += 1
                break
            if text.startswith("\r\n", position):
                position += 2
                break
            if separator == "\r":
                raise ProfileRejected("malformed_line_ending")
            # A closing quote followed by anything else, e.g. "a"b.
            raise ProfileRejected("malformed_quoting")
        yield fields


def profile_csv(
    data: bytes,
    *,
    max_rows: int = MAX_ROWS,
    max_columns: int = MAX_COLUMNS,
    max_input_bytes: int = MAX_INPUT_BYTES,
) -> dict[str, Any]:
    """Profile ``data`` or raise ``ProfileRejected``; constraints may only tighten bounds.

    Requester ``supportedConstraints`` map to the keyword limits. Values above
    the contract maxima are rejected rather than silently widening a bound.
    """
    if not (
        0 <= max_rows <= MAX_ROWS
        and 1 <= max_columns <= MAX_COLUMNS
        and 0 <= max_input_bytes <= MAX_INPUT_BYTES
    ):
        raise ProfileRejected("invalid_constraints")
    if len(data) > max_input_bytes:
        raise ProfileRejected("input_too_large")
    if data.startswith(_BOM):
        data = data[len(_BOM) :]
    try:
        text = data.decode("utf-8", errors="strict")
    except UnicodeDecodeError:
        raise ProfileRejected("invalid_utf8") from None

    records = _records(text)
    header = next(records, None)
    if header is None:
        raise ProfileRejected("missing_header")
    names = [name.strip(_TRIM) for name in header]
    if len(names) > max_columns:
        raise ProfileRejected("too_many_columns")
    if any(not name for name in names):
        raise ProfileRejected("empty_header")
    if any(len(name) > MAX_HEADER_CHARACTERS for name in names):
        raise ProfileRejected("header_too_long")
    if len(set(names)) != len(names):
        raise ProfileRejected("duplicate_header")

    columns = [_Column(name) for name in names]
    rows = 0
    for record in records:
        rows += 1
        if rows > max_rows:
            raise ProfileRejected("too_many_rows")
        if len(record) != len(columns):
            raise ProfileRejected("row_width_mismatch")
        for column, cell in zip(columns, record, strict=True):
            column.add(cell)
    return {
        "rowCount": rows,
        "columnCount": len(columns),
        "columns": [column.summary() for column in columns],
    }


def main() -> None:
    """Run as an installed ``profile.csv`` handler over the bound job channel.

    Requester ``maxRows``, ``maxColumns`` and ``maxInputBytes`` constraints may only
    tighten the contract maxima; a larger value is ``invalid_constraints``. At most
    the byte bound plus one byte is read. On rejection the handler exits non-zero
    without printing input data, so the runtime reports a fixed failure.
    """
    import sys

    from mycelial.worker_channel import JobChannel

    channel = JobChannel.connect()
    limits = channel.constraints
    try:
        max_bytes = limits.get("maxInputBytes", MAX_INPUT_BYTES)
        if type(max_bytes) is not int or not 0 <= max_bytes <= MAX_INPUT_BYTES:
            raise ProfileRejected("invalid_constraints")
        with channel.artifact(channel.input["artifactRef"]) as stream:
            data = stream.read(max_bytes + 1)
        result = profile_csv(
            data,
            max_rows=limits.get("maxRows", MAX_ROWS),
            max_columns=limits.get("maxColumns", MAX_COLUMNS),
            max_input_bytes=max_bytes,
        )
    except ProfileRejected, TypeError:
        sys.exit(1)
    channel.result(result)


if __name__ == "__main__":
    main()
