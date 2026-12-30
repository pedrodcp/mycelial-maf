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


def _require_canonical(value: Any) -> None:
    """Require bounded depth, no NUL, and the canonical number and string domain."""
    pending = [(value, 0)]
    while pending:
        item, depth = pending.pop()
        if depth > 32:
            raise ValueError
        if isinstance(item, dict):
            if any("\x00" in key for key in item):
                raise ValueError
            pending.extend((child, depth + 1) for child in item.values())
        elif isinstance(item, list):
            pending.extend((child, depth + 1) for child in item)
        elif isinstance(item, str) and "\x00" in item:
            raise ValueError
    # Match the canonical command representation's supported number/string domain.
    rfc8785.dumps(value)


def require_response(value: Any) -> None:
    """Refuse a parsed service answer that the canonical wire format cannot represent.

    The contract schemas do not bound integers or reject lone surrogates, but
    answers are hashed and stored in canonical form.
    """
    try:
        _require_canonical(value)
    except ValueError, TypeError, UnicodeError, RecursionError:
        raise ServiceFault("invalid_service_response") from None


def decode_value(value: bytes, *, max_bytes: int = 1048576) -> Any:
    """Parse one standalone bounded JSON value without coercion or wrapper concatenation."""
    if not 1 <= max_bytes <= 16777216 or len(value) > max_bytes:
        raise ServiceFault("payload_too_large", 413)
    try:
        # ``json.loads`` on bytes also accepts UTF-16 and UTF-32; the wire is UTF-8 only.
        result = json.loads(
            value.decode("utf-8"), object_pairs_hook=_pairs, parse_constant=_constant
        )
        _require_canonical(result)
        return result
    except ValueError, TypeError, UnicodeError, RecursionError:
        raise ServiceFault("invalid_request", 400) from None


def decode_body(value: bytes) -> dict[str, Any]:
    """Retain the control API's strict object-root requirement."""
    result = decode_value(value)
    if not isinstance(result, dict):
        raise ServiceFault("invalid_request", 400)
    return result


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
    if code == "local_limit_reconfiguration_unavailable":
        return {
            "requestId": str(uuid4()),
            "code": "unsupported_version",
            "message": "This profile requires unavailable operator boundary reconfiguration.",
        }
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


def encode_component(value: str) -> str:
    """Encode one exact contract selector, including URL dot-segment edge cases."""
    from urllib.parse import quote

    if value in {".", ".."}:
        return "%2E" * len(value)
    return quote(value, safe="")


def capability_path_parts(raw_path: bytes) -> tuple[str, str, str, str]:
    """Decode selectors once while retaining a canonical raw path for DPoP binding."""
    from urllib.parse import unquote_to_bytes

    try:
        if len(raw_path) > 2048:
            raise ValueError
        parts = raw_path.decode("ascii").split("/")
        if len(parts) != 9 or parts[:3] != ["", "v1", "networks"] or parts[4] != "capabilities":
            raise ValueError
        decoded = [unquote_to_bytes(part).decode("utf-8") for part in parts]
        if any(
            encode_component(value) != encoded
            for value, encoded in zip(decoded, parts, strict=True)
        ):
            raise ValueError
        return decoded[5], decoded[6], decoded[7], decoded[8]
    except ValueError, UnicodeError:
        raise ServiceFault("invalid_request", 400) from None


def definition_path_parts(raw_path: bytes) -> tuple[str, str, str]:
    """Decode exact owner definition selectors once, retaining raw DPoP URI bytes."""
    from urllib.parse import unquote_to_bytes

    try:
        parts = raw_path.decode("ascii").split("/")
        if (
            len(raw_path) > 2048
            or len(parts) != 9
            or parts[:4] != ["", "v1", "owner", "agents"]
            or parts[5] != "definitions"
        ):
            raise ValueError
        decoded = [unquote_to_bytes(part).decode("utf-8") for part in parts]
        if any(
            encode_component(value) != encoded
            for value, encoded in zip(decoded, parts, strict=True)
        ):
            raise ValueError
        return decoded[6], decoded[7], decoded[8]
    except ValueError, UnicodeError:
        raise ServiceFault("invalid_request", 400) from None
