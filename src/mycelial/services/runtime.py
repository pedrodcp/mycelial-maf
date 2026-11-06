"""Authenticate protected service reads against stored principals and exact resources."""

from __future__ import annotations

import base64
import ssl
from datetime import UTC, datetime
from importlib.metadata import version
from typing import Protocol
from uuid import UUID

import httpx2

from mycelial.identity import (
    IdentityDenied,
    PrincipalIdentity,
    ProofUse,
    ResourceIdentity,
    ServiceVerifier,
    TrustedIssuerKeys,
)
from mycelial.identity._wire import inspect_compact, load_object
from mycelial.identity.models import AuthenticatedIdentity
from mycelial.services.database import SCHEMA_REVISION
from mycelial.services.records import PrincipalRegistration
from mycelial.services.settings import ServiceFault, ServiceSettings


class ServiceState(Protocol):
    """Select the PostgreSQL boundary independently of HTTP, TLS and rendering."""

    def check_ready(self) -> None:
        """Require compatible private state or raise a safe fault."""
        ...

    def lookup(self, issuer: str, subject: str, client_id: str) -> PrincipalRegistration:
        """Return a registered identity selected by exact hints."""
        ...

    def authorize_read(self, principal_id: UUID, scope: str, target_id: UUID) -> None:
        """Require a current stored relationship for the selected resource."""
        ...

    def consume(self, use: ProofUse) -> None:
        """Durably consume a unique proof within its storage budget."""
        ...


class ServiceRuntime:
    """Own one service's trusted issuer caches, receiver identity and safe diagnostics."""

    def __init__(
        self,
        settings: ServiceSettings,
        state: ServiceState,
        *,
        transport: httpx2.AsyncBaseTransport | None = None,
    ) -> None:
        """Create bounded identity transports from fixed operator trust configuration."""
        self.settings = settings
        self.state = state
        self.keys: dict[str, TrustedIssuerKeys] = {}
        self.verifiers: dict[str, ServiceVerifier] = {}
        try:
            for trust in settings.trusts:
                profile = trust.profile()
                tls = ssl.create_default_context(cafile=trust.ca_file)
                keys = TrustedIssuerKeys(profile, tls=tls, transport=transport)
                self.keys[profile.issuer] = keys
                self.verifiers[profile.issuer] = ServiceVerifier(profile, keys, state)
        except OSError, ValueError, ssl.SSLError:
            self.close()
            raise ServiceFault("identity_configuration_invalid") from None

    def check_ready(self) -> None:
        """Deny readiness for unsafe schemas, untrusted keys and unavailable confinement."""
        self.state.check_ready()
        # Job confinement is deliberately unavailable until its owning worker ticket.
        if self.settings.profile == "restricted_linux":
            raise ServiceFault("restricted_profile_unavailable")
        try:
            for keys in self.keys.values():
                keys.warm()
        except IdentityDenied:
            raise ServiceFault("identity_unavailable") from None

    def startup(self) -> None:
        """Check secrets/TLS and required authority before opening the service listener."""
        self.settings.tls_context()
        self.check_ready()

    def authenticate(
        self, authorization: str, proof: str, method: str, path: str, scope: str
    ) -> AuthenticatedIdentity:
        """Use token hints only to select trusted records, then verify every binding."""
        try:
            scheme, _, token = authorization.partition(" ")
            if scheme.lower() != "dpop":
                raise ServiceFault("unauthenticated", 401)
            inspect_compact(token)
            payload = token.split(".")[1]
            hints = load_object(
                base64.b64decode(payload + "=" * (-len(payload) % 4), altchars=b"-_", validate=True)
            )
            issuer, subject, client = hints.get("iss"), hints.get("sub"), hints.get("azp")
            if (
                not isinstance(issuer, str)
                or issuer not in self.verifiers
                or not isinstance(subject, str)
                or not 1 <= len(subject) <= 256
                or not isinstance(client, str)
                or not 1 <= len(client) <= 256
            ):
                raise ServiceFault("unauthenticated", 401)
            registration = self.state.lookup(issuer, subject, client)
            principal: PrincipalIdentity = registration.identity
            audiences = self.verifiers[issuer].profile.audiences
            if len(audiences) != 1:
                raise ServiceFault("identity_configuration_invalid")
            resource = ResourceIdentity(
                UUID(self.settings.instance_id),
                self.settings.control_origin.rstrip("/") + path,
                next(iter(audiences)),
                scope,
                frozenset({"owner_human", "owner_service"}),
            )
            identity = self.verifiers[issuer].verify(
                authorization, proof, method, resource, principal, nonce=None
            )
            self.state.authorize_read(identity.principal_id, scope, UUID(self.settings.instance_id))
            return identity
        except IdentityDenied as error:
            if str(error) in {"replay_store_unavailable", "issuer_key_unavailable"}:
                raise ServiceFault("temporarily_unavailable") from None
            raise ServiceFault("unauthenticated", 401) from None
        except ValueError, TypeError, UnicodeError, RecursionError:
            raise ServiceFault("unauthenticated", 401) from None

    def diagnostics(self) -> dict[str, object]:
        """Return only schema-approved safe state after the caller is authorised."""
        faults: list[str] = []
        try:
            self.check_ready()
        except ServiceFault as error:
            faults = [error.code]
        return {
            "agentId": self.settings.instance_id,
            "buildVersion": version("mycelial-maf"),
            "schemaRevision": SCHEMA_REVISION,
            "profile": self.settings.profile,
            "state": "degraded" if faults else "ready",
            "faultCodes": faults,
            "observedAt": datetime.now(UTC).isoformat().replace("+00:00", "Z"),
        }

    def close(self) -> None:
        """Close issuer connections; the caller separately owns its database pools."""
        for keys in self.keys.values():
            keys.close()
