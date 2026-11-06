"""Bound untrusted identity encodings before signature and claim validation."""

from __future__ import annotations

import base64
import hashlib
import json
import re
from typing import Any
from urllib.parse import urlsplit, urlunsplit


def canonical_uri(uri: str) -> str:
    """Bind an HTTPS target without query/fragment, normalising host/default port."""
    if not uri or len(uri) > 2048 or any(ord(character) <= 32 for character in uri):
        raise ValueError("invalid_https_target")
    try:
        parsed = urlsplit(uri)
        if (
            parsed.scheme != "https"
            or not parsed.hostname
            or parsed.username is not None
            or parsed.password is not None
            or not parsed.hostname.isascii()
            or re.search(r"%(?![0-9A-Fa-f]{2})", parsed.path)
        ):
            raise ValueError("invalid_https_target")
        hostname = parsed.hostname.lower()
        host = f"[{hostname}]" if ":" in hostname else hostname
        authority = host if parsed.port in (None, 443) else f"{host}:{parsed.port}"
        return urlunsplit(("https", authority, parsed.path or "/", "", ""))
    except ValueError:
        raise ValueError("invalid_https_target") from None


def token_hash(token: str) -> str:
    """Return RFC 9449's SHA-256 access-token binding using standard primitives."""
    if not token or len(token) > 8192 or not token.isascii() or any(c.isspace() for c in token):
        raise ValueError("invalid_access_token_encoding")
    digest = hashlib.sha256(token.encode("ascii")).digest()
    return base64.urlsafe_b64encode(digest).rstrip(b"=").decode("ascii")


def _unique_pairs(pairs: list[tuple[str, Any]]) -> dict[str, Any]:
    result: dict[str, Any] = {}
    for key, value in pairs:
        if key in result:
            raise ValueError("duplicate_json_member")
        result[key] = value
    return result


def _reject_constant(value: str) -> None:
    raise ValueError("nonfinite_json_number")


def load_object(value: bytes, *, max_bytes: int = 65536) -> dict[str, Any]:
    """Reject duplicate/nonfinite/deep JSON and non-object roots before using data."""
    if type(max_bytes) is not int or not 1 <= max_bytes <= 1048576:
        raise ValueError("invalid_json_byte_limit")
    if len(value) > max_bytes:
        raise ValueError("identity_json_too_large")
    data = json.loads(value, object_pairs_hook=_unique_pairs, parse_constant=_reject_constant)
    if not isinstance(data, dict):
        raise ValueError("identity_json_requires_object")
    pending = [(data, 0)]
    while pending:
        item, depth = pending.pop()
        if depth > 32:
            raise ValueError("identity_json_too_deep")
        if isinstance(item, dict):
            pending.extend((child, depth + 1) for child in item.values())
        elif isinstance(item, list):
            pending.extend((child, depth + 1) for child in item)
    return data


def inspect_compact(value: str, *, max_bytes: int = 8192) -> dict[str, Any]:
    """Parse bounded JWS header/JSON only; this never establishes signature trust."""
    if not value or len(value) > max_bytes or not value.isascii():
        raise ValueError("invalid_jws_encoding")
    parts = value.split(".")
    if len(parts) != 3 or any(not re.fullmatch(r"[A-Za-z0-9_-]+", part) for part in parts):
        raise ValueError("invalid_jws_encoding")
    objects = []
    for part in parts[:2]:
        decoded = base64.b64decode(part + "=" * (-len(part) % 4), altchars=b"-_", validate=True)
        objects.append(load_object(decoded))
    if len(parts[0]) > 2048:
        raise ValueError("identity_header_too_large")
    return objects[0]
