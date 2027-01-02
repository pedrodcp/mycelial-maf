"""Validate implemented wire records against the packaged authoritative contract bundle."""

from __future__ import annotations

import json
import re
from collections.abc import Iterator, Mapping
from functools import lru_cache
from importlib.resources import files
from typing import Any, cast

from jsonschema import Draft202012Validator, FormatChecker, ValidationError
from jsonschema.validators import extend
from referencing import Registry

from mycelial.services.settings import ServiceFault


@lru_cache(maxsize=1)
def _bundle() -> dict[str, Any]:
    return cast(
        dict[str, Any], json.loads(files("mycelial").joinpath("protocol.schema.json").read_text())
    )


def _pattern(
    validator: Any, pattern: str, instance: Any, schema: Mapping[str, Any]
) -> Iterator[ValidationError]:
    """Apply a contract pattern with the JSON Schema meaning of a final ``$``.

    Python lets ``$`` match before a last newline. JSON Schema does not, and the
    date and UUID parsers refuse such a value after validation.
    """
    if validator.is_type(instance, "string"):
        exact = pattern[:-1] + r"\Z" if pattern.endswith("$") else pattern
        if re.search(exact, instance) is None:
            yield ValidationError("pattern mismatch")


_Validator = extend(Draft202012Validator, {"pattern": _pattern})  # type: ignore[no-untyped-call]


@lru_cache(maxsize=256)
def _validator(name: str) -> Any:
    """Keep one validator for each record type. It has no state of a checked value."""
    bundle = _bundle()
    schema = {"$schema": bundle["$schema"], "$defs": bundle["$defs"], "$ref": f"#/$defs/{name}"}
    return _Validator(schema, format_checker=FormatChecker(), registry=Registry())


def validate_record(name: str, value: Mapping[str, Any]) -> None:
    """Validate a server-selected record type; received content never selects a schema."""
    if next(_validator(name).iter_errors(value), None) is not None:
        raise ServiceFault("invalid_request", 400)
