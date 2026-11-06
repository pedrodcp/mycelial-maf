"""Bound API JSON, pagination and safe error responses before application processing."""

from __future__ import annotations

import json
import re
from dataclasses import dataclass
from typing import Any
from uuid import uuid4

import rfc8785

from mycelial.services.settings import ServiceFault


def _pairs(pairs: list[tuple[str, Any]]) -> dict[str, Any]:
    result: dict[str, Any] = {}
    for key, value in pairs:
        if key in result:
            raise ValueError
        result[key] = value
    return result


def _constant(value: str) -> None:
    raise ValueError


def decode_body(value: bytes) -> dict[str, Any]:
    """Reject oversized, duplicate, nonfinite, non-object and overly nested JSON."""
    if len(value) > 1048576:
        raise ServiceFault("payload_too_large", 413)
    try:
        result = json.loads(value, object_pairs_hook=_pairs, parse_constant=_constant)
        if not isinstance(result, dict):
            raise ValueError
        pending = [(result, 0)]
        while pending:
            item, depth = pending.pop()
            if depth > 32:
                raise ValueError
            if isinstance(item, dict):
                pending.extend((child, depth + 1) for child in item.values())
            elif isinstance(item, list):
                pending.extend((child, depth + 1) for child in item)
        # Match the canonical command representation's supported number/string domain.
        rfc8785.dumps(result)
        return result
    except ValueError, TypeError, UnicodeError, RecursionError:
        raise ServiceFault("invalid_request", 400) from None


@dataclass(frozen=True)
class PageRequest:
    """Bound future record-list adapters without exposing an unbounded export surface."""

    limit: int = 25
    cursor: str | None = None

    def __post_init__(self) -> None:
        """Reject coercion, unlimited pages and malformed opaque cursors."""
        if type(self.limit) is not int or not 1 <= self.limit <= 100:
            raise ServiceFault("invalid_request", 400)
        if self.cursor is not None and not re.fullmatch(r"[A-Za-z0-9_-]{1,512}", self.cursor):
            raise ServiceFault("invalid_request", 400)


def error_body(code: str) -> dict[str, str]:
    """Return only an allowlisted API category, generic message and fresh request ID."""
    safe = (
        code
        if code
        in {
            "invalid_request",
            "unauthenticated",
            "forbidden",
            "not_found",
            "conflict",
            "content_expired",
            "payload_too_large",
            "rate_limited",
            "temporarily_unavailable",
            "deadline_reached",
            "unsupported_version",
            "internal_error",
        }
        else "temporarily_unavailable"
    )
    return {
        "requestId": str(uuid4()),
        "code": safe,
        "message": safe.replace("_", " ").capitalize() + ".",
    }
