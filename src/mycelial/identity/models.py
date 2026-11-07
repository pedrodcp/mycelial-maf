"""Trusted identity projections and proof-consumption boundary, without credentials."""

from __future__ import annotations

from dataclasses import dataclass
from typing import Literal, Protocol
from uuid import UUID

from mycelial.identity._wire import canonical_uri

PrincipalKind = Literal["agent", "network_service", "network_admin", "owner_human", "owner_service"]


class IdentityDenied(Exception):
    """Expose a safe fault code; never include token, key, HTTP body or DSN values."""


class IdentityUnavailable(IdentityDenied):
    """Distinguish unavailable trusted dependencies from rejected caller credentials."""


@dataclass(frozen=True)
class IssuerProfile:
    """Select trusted issuer/keys and registered audiences from operator configuration."""

    issuer: str
    jwks_uri: str
    audiences: frozenset[str]

    def __post_init__(self) -> None:
        """Reject ambiguous endpoint and audience configuration before using it."""
        if (
            canonical_uri(self.issuer) != self.issuer
            or canonical_uri(self.jwks_uri) != self.jwks_uri
        ):
            raise ValueError("identity_endpoints_must_be_canonical_https")
        if not self.audiences or any(not item or len(item) > 256 for item in self.audiences):
            raise ValueError("invalid_registered_audiences")


@dataclass(frozen=True)
class PrincipalIdentity:
    """Project an already registered principal; caller claims cannot provision one."""

    principal_id: UUID
    issuer: str
    subject: str
    client_id: str
    kind: PrincipalKind
    allowed_scopes: frozenset[str]
    enabled: bool = True

    def __post_init__(self) -> None:
        """Require bounded exact subject/client values and an explicit active flag."""
        if (
            not self.subject
            or len(self.subject) > 256
            or not self.client_id
            or len(self.client_id) > 256
        ):
            raise ValueError("invalid_registered_principal")
        if type(self.enabled) is not bool:
            raise ValueError("invalid_principal_status")


@dataclass(frozen=True)
class ResourceIdentity:
    """Bind a server-configured receiver/URI/audience/role/scope, never a body assertion."""

    receiver_id: UUID
    uri: str
    audience: str
    required_scope: str
    allowed_kinds: frozenset[PrincipalKind]

    def __post_init__(self) -> None:
        """Require an exact resource URI and an explicit permission family."""
        if canonical_uri(self.uri) != self.uri or not self.allowed_kinds or not self.required_scope:
            raise ValueError("invalid_registered_resource")


@dataclass(frozen=True)
class ProofUse:
    """Record one validated receiver/key/proof binding before allowing an operation."""

    receiver_id: UUID
    thumbprint: str
    proof_id: str
    seen_at: int
    valid_until: int
    retain_until: int


class ReplayConsumer(Protocol):
    """Require durable atomic consumption; failure must deny the protected call."""

    def consume(self, use: ProofUse) -> None:
        """Commit a unique proof use or raise IdentityDenied without authorising work."""
        ...


@dataclass(frozen=True)
class VerifiedTrust:
    """Retain only verified public identity bindings for a later local mutation check."""

    issuer: str
    issuer_kid: str
    client_id: str
    proof_thumbprint: str


@dataclass(frozen=True)
class AuthenticatedIdentity:
    """Return stable authenticated IDs only; policy and membership still apply."""

    principal_id: UUID
    receiver_id: UUID
    token_id: str
    proof_id: str
    trust: VerifiedTrust | None = None
    scopes: frozenset[str] = frozenset()
