"""Validate implemented wire records against the packaged authoritative contract bundle."""

from __future__ import annotations

import json
from collections.abc import Mapping
from functools import lru_cache
from importlib.resources import files
from typing import Any, cast

from jsonschema import Draft202012Validator, FormatChecker
from referencing import Registry

from mycelial.services.settings import ServiceFault


@lru_cache(maxsize=1)
def _bundle() -> dict[str, Any]:
    return cast(
        dict[str, Any], json.loads(files("mycelial").joinpath("protocol.schema.json").read_text())
    )


def validate_record(name: str, value: Mapping[str, Any]) -> None:
    """Validate a server-selected record type; received content never selects a schema."""
    bundle = _bundle()
    schema = {"$schema": bundle["$schema"], "$defs": bundle["$defs"], "$ref": f"#/$defs/{name}"}
    validator = Draft202012Validator(schema, format_checker=FormatChecker(), registry=Registry())
    if next(validator.iter_errors(value), None) is not None:
        raise ServiceFault("invalid_request", 400)
