"""Validate and select the frozen, named control values shared by custody and restore."""

from __future__ import annotations

import copy
import math
import re
from datetime import datetime, timedelta
from typing import Any
from uuid import UUID

MAX_DEPTH = 64
MAX_ARRAY = 128


def _invalid() -> ValueError:
    return ValueError("invalid_control_value")


def _date(value: Any) -> None:
    if not isinstance(value, str) or len(value) > 40:
        raise _invalid()
    try:
        parsed = datetime.fromisoformat(value)
    except ValueError:
        raise _invalid() from None
    if parsed.utcoffset() != timedelta(0):
        raise _invalid()


def validate_control_value(value: Any, profile: Any, depth: int = 0) -> None:
    """Reapply the frozen projection's named fields and nullable typed values."""
    if depth > MAX_DEPTH:
        raise _invalid()
    if value is None:
        return
    if isinstance(profile, dict):
        if not isinstance(value, dict) or set(value) - set(profile):
            raise _invalid()
        for key, child in value.items():
            validate_control_value(child, profile[key], depth + 1)
    elif isinstance(profile, list):
        if not isinstance(value, list) or len(value) > MAX_ARRAY:
            raise _invalid()
        for child in value:
            validate_control_value(child, profile[0], depth + 1)
    elif isinstance(profile, tuple):
        if not isinstance(value, str) or value not in profile:
            raise _invalid()
    elif profile == "uuid":
        try:
            if not isinstance(value, str) or str(UUID(value)) != value:
                raise ValueError
        except ValueError:
            raise _invalid() from None
    elif profile == "digest":
        if not isinstance(value, str) or not re.fullmatch(r"[0-9a-f]{64}", value):
            raise _invalid()
    elif profile == "identity":
        if not isinstance(value, str) or not 1 <= len(value.encode()) <= 2048 or "\x00" in value:
            raise _invalid()
    elif profile == "cursor":
        if not isinstance(value, str) or len(value.encode()) > 2048 or "\x00" in value:
            raise _invalid()
    elif profile == "time":
        _date(value)
    elif profile == "bool":
        if type(value) is not bool:
            raise _invalid()
    elif profile == "int":
        if type(value) is not int or not -(2**63) <= value < 2**63:
            raise _invalid()
    elif profile == "number":
        if type(value) not in {int, float} or not math.isfinite(value):
            raise _invalid()
    elif profile == "digest_map":
        if not isinstance(value, dict) or len(value) > MAX_ARRAY:
            raise _invalid()
        for key, child in value.items():
            validate_control_value(key, "digest", depth + 1)
            validate_control_value(child, "digest", depth + 1)
    else:
        raise _invalid()


def project_control_value(value: Any, profile: Any, depth: int = 0) -> Any:
    """Copy only named control fields; never retain private siblings or mutable aliases.

    Profiles are trusted frozen catalogue constants, never external selectors.
    Known values must validate; omission is permitted only for absent/null fields,
    matching the catalogue's jsonb_strip_nulls object projection.
    """
    if depth > MAX_DEPTH:
        raise _invalid()
    if value is None:
        return None
    if isinstance(profile, dict):
        if not isinstance(value, dict):
            raise _invalid()
        result = {}
        for key, child in profile.items():
            if key in value:
                projected = project_control_value(value[key], child, depth + 1)
                if projected is not None:
                    result[key] = projected
        return result
    if isinstance(profile, list):
        if not isinstance(value, list) or len(value) > MAX_ARRAY:
            raise _invalid()
        return [project_control_value(child, profile[0], depth + 1) for child in value]
    validate_control_value(value, profile, depth)
    return copy.deepcopy(value)
