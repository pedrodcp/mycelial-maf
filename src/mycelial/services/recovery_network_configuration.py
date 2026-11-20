"""Capture network-owned configuration copies after actual original-owner authority.

Independent custody never substitutes for source claims, membership, identity,
or current retention. Known restrictive bounds commit before custody work, so
publication failure cannot roll back an already authenticated local decrease.
"""

from __future__ import annotations

from dataclasses import dataclass
from datetime import UTC, datetime
from typing import TYPE_CHECKING, Any
from uuid import UUID, uuid4

from sqlalchemy import Connection, text
from sqlalchemy.exc import SQLAlchemyError

from mycelial.identity.models import AuthenticatedIdentity
from mycelial.services.database import require_schema
from mycelial.services.goals import timestamp
from mycelial.services.network_configuration import SourceConfigurationProof
from mycelial.services.recovery_first_bound import (
    BoundRecord,
    FirstBoundCapture,
    digest,
    record_id,
    require_first_bound,
)
from mycelial.services.settings import ServiceFault
from mycelial.services.store import charge_publisher

if TYPE_CHECKING:
    from mycelial.services.network import NetworkStore


@dataclass(frozen=True)
class NetworkFirstBound:
    """Keep the actual copy identity and any newly reserved first-bound proposal."""

    body_id: UUID
    record: BoundRecord | None


class NetworkConfigurationCapture:
    """Own the network copy's first clocks without granting source copy permission."""

    def __init__(self, network: NetworkStore) -> None:
        """Reuse the network's real authorization and source-proof boundaries."""
        self.network, self.store = network, network.store
        self.capture = FirstBoundCapture(self.store)

    def _guard(
        self,
        connection: Connection,
        identity: AuthenticatedIdentity,
        parameters: dict[str, Any],
        proof: SourceConfigurationProof,
    ) -> tuple[dict[str, Any], datetime, datetime, datetime, Any]:
        registration = self.network._authorize(connection, identity, "network:directory:publish")
        member = self.network._configuration_member(connection, parameters["agent"])
        if (
            registration.agent_id != parameters["agent"]
            or registration.owner_id != member["owner_id"]
        ):
            raise ServiceFault("forbidden", 403)
        self.network.configuration_retention.seconds(connection)
        collected, original, until = self.network._configuration_proof(
            connection, proof, member["owner_id"]
        )
        prior = self.network._configuration_row(connection, parameters)
        known = connection.execute(
            text(
                "SELECT 1 FROM control.capabilities WHERE agent_id=:agent "
                "AND name=:name AND version=:version"
            ),
            parameters,
        ).scalar_one_or_none()
        if known is not None and prior is None:
            raise ServiceFault("configuration_quarantined", 409)
        if prior is None:
            if proof.record["state"] != "claimed":
                raise ServiceFault("configuration_claim_unavailable", 403)
            if until <= datetime.now(UTC):
                raise ServiceFault("configuration_expired", 410)
        return member, collected, original, until, prior

    def prepare(
        self,
        identity: AuthenticatedIdentity,
        parameters: dict[str, Any],
        proof: SourceConfigurationProof,
        size: int,
    ) -> NetworkFirstBound:
        """Commit known decreases, then reserve new copy evidence without source SQL locks."""
        try:
            return self._prepare(identity, parameters, proof, size)
        except SQLAlchemyError:
            raise ServiceFault("storage_unavailable") from None

    def _prepare(
        self,
        identity: AuthenticatedIdentity,
        parameters: dict[str, Any],
        proof: SourceConfigurationProof,
        size: int,
    ) -> NetworkFirstBound:
        with self.store.pools.ordinary.begin() as connection:
            require_schema(connection, runtime=True)
            member, source_collected, source_original, source_until, prior = self._guard(
                connection,
                identity,
                parameters,
                proof,
            )
            if prior is not None:
                # This metadata-only restriction must survive an omitted profile
                # or unavailable custody. Existing bodies acquire no new clock.
                self.network._configuration_bound(connection, prior, proof)
                return NetworkFirstBound(prior["body_id"], None)
        key = [str(parameters["agent"]), parameters["name"], parameters["version"]]
        identifier = record_id("network_configuration", str(self.network.network), key)
        binding = {
            "reference": {**parameters, "agent": str(parameters["agent"])},
            "sourceOwnerId": str(member["owner_id"]),
            "recipientPrincipalId": proof.record["recipientPrincipalId"],
            "publisherPrincipalId": str(identity.principal_id),
            "sourceCollectedAt": timestamp(source_collected),
            "sourceOriginalDeleteBy": timestamp(source_original),
        }
        source = {
            **binding,
            "sourceDeleteBy": timestamp(source_until),
        }

        def guard(connection: Connection) -> bool:
            _member, _collected, _original, _until, row = self._guard(
                connection,
                identity,
                parameters,
                proof,
            )
            return row is not None

        record = self.capture.prepare(
            "network_configuration",
            identifier,
            key,
            digest(binding),
            size,
            guard=guard,
            source_bindings=source,
            source_bounds=[source_original, source_until],
            publish_existing=False,
            on_reserve=lambda connection, count: charge_publisher(
                connection,
                identity.principal_id,
                count,
                0,
            ),
        )
        return NetworkFirstBound(identifier if record is not None else uuid4(), record)

    def complete(
        self,
        connection: Connection,
        prepared: NetworkFirstBound,
        body: bytes,
        retained: Any,
    ) -> None:
        """Bind actual immutable copy metadata and bytes in their owning SQL transaction."""
        if prepared.record is None:
            return
        metadata = {
            "bodyId": str(retained["body_id"]),
            "agentId": str(retained["agent_id"]),
            "name": retained["name"],
            "version": retained["version"],
            "sha256": retained["sha256"],
            "sourceOwnerId": str(retained["source_owner_id"]),
            "recipientPrincipalId": str(retained["recipient_principal_id"]),
            "publisherPrincipalId": str(retained["publisher_principal_id"]),
            "sourceCollectedAt": timestamp(retained["source_collected_at"]),
            "sourceOriginalDeleteBy": timestamp(retained["source_original_delete_by"]),
            "collectedAt": timestamp(retained["collected_at"]),
            "originalDeleteBy": timestamp(retained["original_delete_by"]),
        }
        self.capture.complete(
            connection, prepared.record, body, metadata, until=retained["effective_delete_by"]
        )

    def publish_and_require(
        self,
        identity: AuthenticatedIdentity,
        parameters: dict[str, Any],
        proof: SourceConfigurationProof,
        body_id: UUID,
    ) -> None:
        """Publish actual progress, then recheck current authority before acknowledgement."""
        self.capture.publish("network_configuration", body_id)
        failure: ServiceFault | None = None
        try:
            with self.store.pools.ordinary.begin() as connection:
                require_schema(connection, runtime=True)
                _member, _collected, _original, _until, row = self._guard(
                    connection,
                    identity,
                    parameters,
                    proof,
                )
                if row is None:
                    raise ServiceFault("configuration_quarantined", 409)
                until = self.network._configuration_bound(connection, row, proof)
                if until <= datetime.now(UTC):
                    failure = ServiceFault("configuration_expired", 410)
                elif proof.record["state"] != "claimed":
                    failure = ServiceFault("configuration_claim_unavailable", 403)
                else:
                    try:
                        require_first_bound(
                            self.store, connection, "network_configuration", row["body_id"]
                        )
                    except ServiceFault as error:
                        failure = error
            if failure is not None:
                raise failure
        except SQLAlchemyError:
            raise ServiceFault("storage_unavailable") from None
