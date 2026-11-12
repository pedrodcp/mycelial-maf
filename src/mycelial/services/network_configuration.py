"""Consult pinned owner authorities as the separately registered network service."""

from __future__ import annotations

import ssl
import time
from dataclasses import dataclass
from typing import Any
from uuid import UUID

from sqlalchemy import Connection, text

from mycelial.identity.models import VerifiedTrust
from mycelial.services.agent_configuration import load_token_client
from mycelial.services.configuration_claim_client import ConfigurationClaimClient
from mycelial.services.database import require_schema
from mycelial.services.membership_publisher import PublisherProfile
from mycelial.services.settings import ServiceFault
from mycelial.services.store import ControlStore
from mycelial.services.transport import issued_token_trust


@dataclass(frozen=True)
class SourceConfigurationProof:
    """Bind one short online exchange to its operator-selected source and identity."""

    provider: UUID
    origin: str
    record: dict[str, Any]
    trust: VerifiedTrust
    deadline: float


class NetworkConfigurationSourceFactory:
    """Reuse explicit network service credentials, never a publishing agent's keys."""

    def __init__(self, store: ControlStore, profile: PublisherProfile) -> None:
        """Require the installed network binding and a separately configured issuer."""
        if (
            store.settings.kind != "network"
            or str(profile.network_id) != store.settings.network_id
            or profile.issuer not in {trust.issuer for trust in store.settings.trusts}
        ):
            raise ServiceFault("publisher_binding_mismatch")
        self.store, self.profile = store, profile
        self.tls = ssl.create_default_context(cafile=profile.ca_file)
        self.session = load_token_client(
            profile.client_id,
            profile.token_endpoint,
            profile.assertion_key_file,
            profile.proof_key_file,
            self.tls,
        )

    def _origin(self, connection: Connection, provider: UUID) -> str:
        row = connection.execute(
            text(
                "SELECT r.control_origin FROM control.membership_receivers r "
                "CROSS JOIN control.network_authority a JOIN control.principals p "
                "ON p.principal_id=a.service_id WHERE r.agent_id=:provider "
                "AND p.principal_id=:principal AND p.enabled AND p.kind='network_service' "
                "AND p.issuer=:issuer AND p.client_id=:client AND p.network_id=:network "
                "AND 'network:configuration:claim'=ANY(p.scopes)"
            ),
            {
                "provider": provider,
                "principal": self.profile.principal_id,
                "issuer": self.profile.issuer,
                "client": self.profile.client_id,
                "network": self.profile.network_id,
            },
        ).scalar_one_or_none()
        if row is None:
            raise ServiceFault("configuration_authority_unavailable")
        return str(row)

    def assert_current(self, connection: Connection, proof: SourceConfigurationProof) -> None:
        """Recheck origin, identity revocation and finite freshness under the commit lock."""
        if (
            time.monotonic() >= proof.deadline
            or self._origin(connection, proof.provider) != proof.origin
        ):
            raise ServiceFault("configuration_authority_unavailable")
        self.store.assert_trust(
            connection,
            proof.trust.issuer,
            proof.trust.issuer_kid,
            proof.trust.client_id,
            proof.trust.proof_thumbprint,
            assertion=self.session.assertion_key.thumbprint(),
        )

    def _request(
        self,
        provider: UUID,
        reference: dict[str, Any],
        action_id: UUID | None,
        deadline: float,
    ) -> SourceConfigurationProof:
        if time.monotonic() >= deadline:
            raise ServiceFault("configuration_authority_unavailable")
        with self.store.pools.control.begin() as connection:
            require_schema(connection, runtime=True)
            origin = self._origin(connection, provider)
        issued: list[VerifiedTrust] = []

        def before_send(token: str) -> None:
            trust = issued_token_trust(
                token,
                self.profile.issuer,
                self.profile.client_id,
                self.session.proof_key.thumbprint(),
            )
            proof = SourceConfigurationProof(provider, origin, {}, trust, deadline)
            with self.store.pools.control.begin() as connection:
                require_schema(connection, runtime=True)
                self.assert_current(connection, proof)
            issued.append(trust)

        client = ConfigurationClaimClient(
            origin, provider, self.session, tls=self.tls, on_token=before_send
        )
        request: dict[str, Any] = {
            "networkId": str(self.profile.network_id),
            "configurationRef": {key: reference[key] for key in ("name", "version", "sha256")},
        }
        try:
            if action_id is None:
                result = client.retention(request, deadline=deadline)
            else:
                request.update(actionId=str(action_id), operation="configuration.publish")
                result = client.claim(request, deadline=deadline)
        finally:
            client.close()
        if not issued or result["recipientPrincipalId"] != str(self.profile.principal_id):
            raise ServiceFault("invalid_service_response")
        return SourceConfigurationProof(provider, origin, result, issued[-1], deadline)

    def claim(
        self, provider: UUID, reference: dict[str, Any], action_id: UUID, *, deadline: float
    ) -> SourceConfigurationProof:
        """Obtain a current owner-policy decision for one stable publication action."""
        return self._request(provider, reference, action_id, deadline)

    def retention(
        self, provider: UUID, reference: dict[str, Any], *, deadline: float
    ) -> SourceConfigurationProof:
        """Learn known expired clocks without treating a denial as copy permission."""
        return self._request(provider, reference, None, deadline)

    def close(self) -> None:
        """Release credentials and transports without logging configuration content."""
        self.session.close()
