"""Deliver durable membership-change intents only to the affected agent's pinned control origin."""

from __future__ import annotations

import hashlib
import ssl
from datetime import UTC, datetime
from pathlib import Path
from typing import Any, Literal
from uuid import UUID, uuid4

import rfc8785
from pydantic import BaseModel, ConfigDict, Field, ValidationError, field_validator, model_validator
from sqlalchemy import Connection, text
from sqlalchemy.exc import SQLAlchemyError

from mycelial.identity._wire import canonical_uri
from mycelial.services.agent_configuration import load_token_client
from mycelial.services.database import require_schema
from mycelial.services.delivery_client import DeliveryClient
from mycelial.services.history_retention import pin_history
from mycelial.services.recovery_first_bound import publish_first_bounds, record_id
from mycelial.services.recovery_records import complete_record, require_record
from mycelial.services.settings import ServiceFault, _read_file
from mycelial.services.store import ControlStore, charge
from mycelial.services.transport import issued_token_trust
from mycelial.services.wire import decode_body


class PublisherProfile(BaseModel):
    """Require separately scoped network-service credentials and an exact trusted issuer."""

    model_config = ConfigDict(extra="forbid", strict=True, frozen=True)
    version: Literal[1]
    network_id: UUID = Field(alias="networkId")
    principal_id: UUID = Field(alias="principalId")
    issuer: str = Field(min_length=1, max_length=2048)
    client_id: str = Field(alias="clientId", min_length=1, max_length=256)
    token_endpoint: str = Field(alias="tokenEndpoint", min_length=1, max_length=2048)
    assertion_key_file: str = Field(alias="assertionKeyFile", min_length=1, max_length=4096)
    proof_key_file: str = Field(alias="proofKeyFile", min_length=1, max_length=4096)
    ca_file: str | None = Field(default=None, alias="caFile", max_length=4096)

    @field_validator("version", mode="before")
    @classmethod
    def version_integer(cls, value: Any) -> Any:
        """Reject bool and coerced version values."""
        if type(value) is not int:
            raise ValueError("invalid_profile_version")
        return value

    @model_validator(mode="after")
    def bindings(self) -> PublisherProfile:
        """Keep issuer selection explicit and identities UUIDv4-bound."""
        if self.network_id.version != 4 or self.principal_id.version != 4:
            raise ValueError("invalid_publisher_identity")
        if canonical_uri(self.token_endpoint) != self.token_endpoint:
            raise ValueError("canonical_token_endpoint_required")
        if canonical_uri(self.issuer) != self.issuer:
            raise ValueError("canonical_issuer_required")
        return self


def load_publisher_profile(path: Path) -> PublisherProfile:
    """Load only an operator-owned bounded JSON file; never executable configuration."""
    try:
        content = _read_file(path, 16384, private=False, integrity=True)
        return PublisherProfile.model_validate_json(rfc8785.dumps(decode_body(content)))
    except ValueError, ValidationError:
        raise ServiceFault("invalid_publisher_configuration") from None


def record_membership_change(
    connection: Connection,
    record: dict[str, Any],
    *,
    safety: bool,
    history_seconds: int,
    store: ControlStore,
) -> None:
    """Commit the immutable event with the administrator's exact membership revision.

    Missing publisher credentials or receiver configuration never loses the event
    or prevents this state change; delivery waits for explicit operator provisioning.
    """
    event_id = record_id(
        "membership_event", store.settings.instance_id, [record["agentId"], record["revision"]]
    )
    recorded_at = datetime.now(UTC)
    body = {
        "sourceId": record["networkId"],
        "eventId": str(event_id),
        "typeRef": {"name": "membership.changed", "version": "1"},
        "occurredAt": record["changedAt"],
        "payload": record,
    }
    encoded = rfc8785.dumps(body)
    history_until = pin_history(connection, recorded_at, history_seconds)
    first_until = complete_record(
        store,
        connection,
        "membership_event",
        str(event_id),
        encoded,
        {"agentId": record["agentId"], "revision": record["revision"]},
        until=history_until,
    )
    if first_until is not None:
        history_until = min(history_until, first_until)
    charge(connection, 2048, len(encoded), safety=safety)
    connection.execute(
        text("INSERT INTO payload.membership_change_events VALUES (:id,CAST(:body AS jsonb))"),
        {"id": event_id, "body": encoded.decode()},
    )
    connection.execute(
        text(
            "INSERT INTO control.membership_change_events(event_id,agent_id,revision,body_sha256,"
            "recorded_at,history_delete_by) VALUES "
            "(:id,:agent,:revision,:digest,:recorded,:deadline)"
        ),
        {
            "id": event_id,
            "agent": UUID(record["agentId"]),
            "revision": record["revision"],
            "digest": hashlib.sha256(encoded).hexdigest(),
            "recorded": recorded_at,
            "deadline": history_until,
        },
    )


class MembershipPublisher:
    """Claim one event with a finite lease and fence stale completion after replacement."""

    def __init__(self, store: ControlStore, profile: PublisherProfile) -> None:
        """Use only explicit service identity and operator-provisioned receiver origins."""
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

    def close(self) -> None:
        """Close transport credentials without logging or persisting token material."""
        self.session.close()

    def poll(self) -> bool:
        """Publish at most one due event; unknown sends retain the same identity for retry."""
        from mycelial.services.recovery_membership import (
            MembershipCapture,
            require_membership_event_publication,
        )

        claim = uuid4()
        try:
            MembershipCapture(self.store).publish_one_pending()
            publish_first_bounds(self.store)
            with self.store.pools.control.begin() as connection:
                require_schema(connection, runtime=True)
                row = (
                    connection.execute(
                        text(
                            "SELECT e.event_id,e.agent_id,e.revision,p.body,e.body_sha256,"
                            "r.control_origin FROM "
                            "control.membership_change_events e JOIN "
                            "control.membership_receivers r "
                            "USING(agent_id) JOIN payload.membership_change_events p "
                            "ON p.event_id=e.event_id WHERE e.state<>'recorded' AND "
                            "e.history_delete_by IS NOT NULL AND "
                            "e.recorded_at IS NOT NULL AND "
                            "least(e.history_delete_by,control.retention_history_bound(e.recorded_at),"
                            "e.recorded_at+:history*interval '1 second')>clock_timestamp() AND "
                            "e.due_at<=clock_timestamp() "
                            "AND e.claim_until<=clock_timestamp() ORDER BY "
                            "e.due_at,e.event_id LIMIT 1"
                        ),
                        {"history": self.store.settings.history_retention_seconds},
                    )
                    .mappings()
                    .one_or_none()
                )
            if row is None:
                return False
            if hashlib.sha256(rfc8785.dumps(row["body"])).hexdigest() != row["body_sha256"]:
                raise ServiceFault("stored_membership_event_invalid")

            def before_send(token: str) -> None:
                trust = issued_token_trust(
                    token,
                    self.profile.issuer,
                    self.profile.client_id,
                    self.session.proof_key.thumbprint(),
                )
                with self.store.pools.control.begin() as connection:
                    require_schema(connection, runtime=True)
                    connection.execute(
                        text("SELECT singleton FROM control.storage_usage FOR UPDATE")
                    )
                    valid = connection.execute(
                        text(
                            "SELECT p.principal_id FROM control.network_authority a JOIN "
                            "control.principals p ON p.principal_id=a.service_id "
                            "WHERE p.principal_id=:id "
                            "AND p.enabled AND p.kind='network_service' AND p.issuer=:issuer "
                            "AND p.client_id=:client AND p.network_id=:network "
                            "AND 'network:membership:publish'=ANY(p.scopes)"
                        ),
                        {
                            "id": self.profile.principal_id,
                            "issuer": self.profile.issuer,
                            "client": self.profile.client_id,
                            "network": self.profile.network_id,
                        },
                    ).scalar_one_or_none()
                    if valid is None:
                        raise ServiceFault("publisher_binding_mismatch")
                    self.store.assert_trust(
                        connection,
                        trust.issuer,
                        trust.issuer_kid,
                        trust.client_id,
                        trust.proof_thumbprint,
                        assertion=self.session.assertion_key.thumbprint(),
                    )
                    require_record(self.store, connection, "membership_event", str(row["event_id"]))
                    require_membership_event_publication(
                        self.store,
                        connection,
                        row["event_id"],
                        row["agent_id"],
                        row["revision"],
                        row["body_sha256"],
                    )
                    accepted = connection.execute(
                        text(
                            "UPDATE control.membership_change_events SET "
                            "state='uncertain',claim=:claim,"
                            "claim_until=clock_timestamp()+interval '10 seconds',attempt=attempt+1,"
                            "due_at=clock_timestamp()+interval '1 second' WHERE event_id=:id "
                            "AND state<>'recorded' AND "
                            "history_delete_by IS NOT NULL AND "
                            "recorded_at IS NOT NULL AND "
                            "least(history_delete_by,control.retention_history_bound(recorded_at),"
                            "recorded_at+:history*interval '1 second')>clock_timestamp() AND "
                            "claim_until<=clock_timestamp() RETURNING event_id"
                        ),
                        {
                            "id": row["event_id"],
                            "claim": claim,
                            "history": self.store.settings.history_retention_seconds,
                        },
                    ).scalar_one_or_none()
                    if accepted is None:
                        raise ServiceFault("publisher_fenced")

            client = DeliveryClient(
                row["control_origin"], row["agent_id"], self.session, tls=self.tls
            )
            try:
                receipt = client.publish_membership_event(
                    rfc8785.dumps(row["body"]), on_token=before_send
                )
            finally:
                client.close()
            with self.store.pools.control.begin() as connection:
                updated = connection.execute(
                    text(
                        "UPDATE control.membership_change_events SET "
                        "state='recorded',receipt=CAST(:receipt "
                        "AS jsonb) WHERE event_id=:id AND claim=:claim AND state='uncertain' "
                        "AND claim_until>clock_timestamp() "
                        "RETURNING event_id"
                    ),
                    {
                        "id": row["event_id"],
                        "claim": claim,
                        "receipt": rfc8785.dumps(dict[str, Any](receipt)).decode(),
                    },
                ).scalar_one_or_none()
                if updated is None:
                    raise ServiceFault("publisher_fenced")
            return True
        except SQLAlchemyError:
            raise ServiceFault("storage_unavailable") from None
