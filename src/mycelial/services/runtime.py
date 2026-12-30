"""Authenticate protected service reads against stored principals and exact resources."""

from __future__ import annotations

import base64
import ssl
from collections.abc import Callable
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
from mycelial.identity.models import AuthenticatedIdentity, IdentityUnavailable, PrincipalKind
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

    def require_entry(self, method: str, path: str) -> None:
        """Refuse an operation that a restored agent cannot do yet."""
        ...

    def check_identity_trust(self, issuer: str, kid: str, client: str, proof: str) -> None:
        """Recheck trusted clock and durable operator denials before each protected call."""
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
        ordinary_state: ServiceState | None = None,
        admission_check: Callable[[], None] | None = None,
        confinement_check: Callable[[], None] | None = None,
    ) -> None:
        """Create bounded identity transports from fixed operator trust configuration."""
        self.settings = settings
        self.state = state
        self.ordinary_state = ordinary_state or state
        self._admission_check = admission_check
        self._confinement_check = confinement_check
        self.keys: dict[str, TrustedIssuerKeys] = {}
        self.verifiers: dict[str, ServiceVerifier] = {}
        self.ordinary_verifiers: dict[str, ServiceVerifier] = {}
        try:
            for trust in settings.trusts:
                profile = trust.profile()
                tls = ssl.create_default_context(cafile=trust.ca_file)
                keys = TrustedIssuerKeys(profile, tls=tls, transport=transport)
                self.keys[profile.issuer] = keys
                self.verifiers[profile.issuer] = ServiceVerifier(
                    profile, keys, state, trust_check=state.check_identity_trust
                )
                self.ordinary_verifiers[profile.issuer] = ServiceVerifier(
                    profile,
                    keys,
                    self.ordinary_state,
                    trust_check=self.ordinary_state.check_identity_trust,
                )
        except OSError, ValueError, ssl.SSLError:
            self.close()
            raise ServiceFault("identity_configuration_invalid") from None

    def check_ready(self, *, admission: bool = True) -> None:
        """Deny work readiness while preserving degraded control startup under disk pressure."""
        self.state.check_ready()
        if admission and self._admission_check is not None:
            self._admission_check()
        if self.settings.profile == "restricted_linux":
            if self._confinement_check is None:
                raise ServiceFault("restricted_profile_unavailable")
            self._confinement_check()
        try:
            for keys in self.keys.values():
                keys.warm()
        except IdentityDenied:
            raise ServiceFault("identity_unavailable") from None

    def startup(self) -> None:
        """Check secrets/TLS and required authority before opening the service listener."""
        self.settings.tls_context()
        self.check_ready(admission=False)

    def authenticate(
        self, authorization: str, proof: str, method: str, path: str, scope: str
    ) -> AuthenticatedIdentity:
        """Use token hints only to select trusted records, then verify every binding."""
        identity = self._authenticate(
            authorization,
            proof,
            method,
            path,
            scope,
            self.settings.control_origin,
            frozenset({"owner_human", "owner_service"}),
        )
        self.state.authorize_read(identity.principal_id, scope, UUID(self.settings.instance_id))
        return identity

    def authenticate_event(
        self, authorization: str, proof: str, path: str
    ) -> AuthenticatedIdentity:
        """Verify separately scoped owner publishers using the ordinary identity pool."""
        if self.settings.kind != "agent":
            raise ServiceFault("not_found", 404)
        return self._authenticate(
            authorization,
            proof,
            "POST",
            path,
            "owner:event:publish",
            self.settings.public_origin,
            frozenset({"owner_human", "owner_service"}),
            ordinary=True,
        )

    def authenticate_membership_event(
        self, authorization: str, proof: str, path: str
    ) -> AuthenticatedIdentity:
        """Authenticate only the network-service role on the reserved event ingress."""
        if self.settings.kind != "agent":
            raise ServiceFault("not_found", 404)
        return self._authenticate(
            authorization,
            proof,
            "POST",
            path,
            "network:membership:publish",
            self.settings.control_origin,
            frozenset({"network_service"}),
            ordinary=False,
        )

    def authenticate_peer(
        self, authorization: str, proof: str, method: str, path: str, scope: str
    ) -> AuthenticatedIdentity:
        """Verify only registered agents against the configured peer audience."""
        if self.settings.kind != "agent" or scope not in {
            "peer:event:publish",
            "peer:budget:allocate",
            "peer:budget:claim",
            "peer:disclosure:request",
            "peer:disclosure:claim",
            "peer:artifact:transfer",
            "peer:disclosure:read",
            "peer:message:deliver",
            "peer:work:request",
            "peer:task:input",
            "peer:task:read",
            "peer:task:report",
            "peer:task:cancel",
        }:
            raise ServiceFault("forbidden", 403)
        return self._authenticate(
            authorization,
            proof,
            method,
            path,
            scope,
            self.settings.public_origin,
            frozenset({"agent"}),
            ordinary=True,
        )

    def authenticate_configuration_claim(
        self, authorization: str, proof: str, path: str
    ) -> AuthenticatedIdentity:
        """Keep the network recipient distinct and charge ordinary authentication capacity."""
        if self.settings.kind != "agent":
            raise ServiceFault("not_found", 404)
        return self._authenticate(
            authorization,
            proof,
            "POST",
            path,
            "network:configuration:claim",
            self.settings.control_origin,
            frozenset({"network_service"}),
            ordinary=True,
        )

    def authenticate_network(
        self, authorization: str, proof: str, method: str, path: str, scope: str
    ) -> AuthenticatedIdentity:
        """Verify network credentials; operation transactions recheck stored relationships."""
        if self.settings.kind != "network":
            raise ServiceFault("not_found", 404)
        scopes: dict[str, frozenset[PrincipalKind]] = {
            "network:membership:enroll": frozenset({"agent"}),
            "network:membership:verify": frozenset({"agent", "network_admin"}),
            "network:membership:admin": frozenset({"network_admin"}),
            "network:directory:read": frozenset({"agent"}),
            "network:directory:publish": frozenset({"agent"}),
        }
        kinds = scopes.get(scope)
        if kinds is None:
            raise ServiceFault("forbidden", 403)
        origin = (
            self.settings.control_origin
            if scope == "network:membership:admin"
            else self.settings.public_origin
        )
        return self._authenticate(
            authorization,
            proof,
            method,
            path,
            scope,
            origin,
            kinds,
            ordinary=scope != "network:membership:admin",
        )

    def _authenticate(
        self,
        authorization: str,
        proof: str,
        method: str,
        path: str,
        scope: str,
        origin: str,
        kinds: frozenset[PrincipalKind],
        *,
        ordinary: bool = False,
    ) -> AuthenticatedIdentity:
        state = self.ordinary_state if ordinary else self.state
        verifiers = self.ordinary_verifiers if ordinary else self.verifiers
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
            registration = state.lookup(issuer, subject, client)
            principal: PrincipalIdentity = registration.identity
            trust = next(trust for trust in self.settings.trusts if trust.issuer == issuer)
            if scope in {
                "network:membership:publish",
                "network:configuration:claim",
            } or scope.startswith("peer:"):
                if trust.peer_audience is None:
                    raise ServiceFault("unauthenticated", 401)
                audience = trust.peer_audience
            else:
                audiences = verifiers[issuer].profile.audiences - {trust.peer_audience}
                if len(audiences) != 1:
                    # This issuer signs peer tokens only, so it can't open this operation.
                    raise ServiceFault("unauthenticated", 401)
                audience = next(iter(audiences))
            resource = ResourceIdentity(
                UUID(self.settings.instance_id),
                origin.rstrip("/") + path,
                audience,
                scope,
                kinds,
            )
            identity = verifiers[issuer].verify(
                authorization, proof, method, resource, principal, nonce=None
            )
            # A revoked membership must reach a restored agent in every state.
            if scope != "network:membership:publish":
                state.require_entry(method, path)
            return identity
        except IdentityUnavailable:
            raise ServiceFault("temporarily_unavailable") from None
        except IdentityDenied:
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
        # Owner-only diagnostics are the visible notification surface in this slice.
        if self.settings.kind == "agent":
            from mycelial.services.authority import AuthorityStore
            from mycelial.services.goals import GoalStore
            from mycelial.services.store import ControlStore

            if isinstance(self.state, ControlStore):
                try:
                    faults.extend(
                        code
                        for code in (
                            AuthorityStore(self.state).faults() + GoalStore(self.state).faults()
                        )
                        if code not in faults
                    )
                except ServiceFault as error:
                    if error.code not in faults:
                        faults.append(error.code)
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
