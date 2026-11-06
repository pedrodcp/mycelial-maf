"""Read a bounded, explicit operator profile without discovery or credential fields."""

from __future__ import annotations

import os
import stat
from pathlib import Path
from typing import Any, Literal, cast
from uuid import UUID

from mycelial.identity._wire import load_object
from mycelial.identity.human import ManagementProfile
from mycelial.identity.models import IdentityDenied, IssuerProfile, PrincipalIdentity


def load_management_profile(path: Path) -> ManagementProfile:
    """Reject ambiguous, oversized or unknown configuration with a content-free error."""
    try:
        descriptor = os.open(path, os.O_RDONLY | os.O_NOFOLLOW | os.O_NONBLOCK)
        with os.fdopen(descriptor, "rb") as stream:
            info = os.fstat(stream.fileno())
            if not stat.S_ISREG(info.st_mode) or info.st_size > 16384:
                raise ValueError
            content = stream.read(16385)
            if len(content) > 16384:
                raise ValueError
            data = load_object(content)
        if set(data) != {
            "issuer",
            "jwks_uri",
            "audiences",
            "principal_id",
            "subject",
            "client_id",
            "kind",
            "scopes",
            "authorization_endpoint",
            "token_endpoint",
            "revocation_endpoint",
        }:
            raise ValueError
        kind = _text(data, "kind")
        if kind not in {"owner_human", "network_admin"}:
            raise ValueError
        issuer = IssuerProfile(
            _text(data, "issuer"), _text(data, "jwks_uri"), _strings(data, "audiences")
        )
        scopes = _strings(data, "scopes")
        principal = PrincipalIdentity(
            UUID(_text(data, "principal_id")),
            issuer.issuer,
            _text(data, "subject"),
            _text(data, "client_id"),
            cast(Literal["owner_human", "network_admin"], kind),
            scopes,
        )
        return ManagementProfile(
            issuer,
            principal,
            _text(data, "authorization_endpoint"),
            _text(data, "token_endpoint"),
            _text(data, "revocation_endpoint"),
            scopes,
        )
    except OSError, ValueError, TypeError, UnicodeError, RecursionError:
        raise IdentityDenied("invalid_management_configuration") from None


def _text(data: dict[str, Any], name: str) -> str:
    value = data[name]
    if not isinstance(value, str) or not value or len(value) > 2048:
        raise ValueError
    return value


def _strings(data: dict[str, Any], name: str) -> frozenset[str]:
    value = data[name]
    if (
        not isinstance(value, list)
        or not 1 <= len(value) <= 32
        or any(not isinstance(item, str) or not item or len(item) > 256 for item in value)
    ):
        raise ValueError
    if len(set(value)) != len(value):
        raise ValueError
    return frozenset(value)
