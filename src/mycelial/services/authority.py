"""Keep live network decisions separate from durable denial hints.

Only fresh online status can grant a membership permit. Authenticated events can
withdraw it, including while the network is unavailable. A permit is an internal
single-exchange guard, never a peer credential or a task/owner authorization.
"""

from __future__ import annotations

import time
from dataclasses import dataclass
from datetime import UTC, datetime
from typing import Any
from uuid import UUID, uuid4

import rfc8785
from sqlalchemy import Connection, text
from sqlalchemy.exc import SQLAlchemyError

from mycelial.identity import ServiceTokenClient
from mycelial.identity.models import AuthenticatedIdentity, VerifiedTrust
from mycelial.services.contracts import validate_record
from mycelial.services.database import require_schema
from mycelial.services.delivery import event_submission
from mycelial.services.network_client import NetworkClient
from mycelial.services.settings import ServiceFault
from mycelial.services.store import ControlStore, charge
from mycelial.services.transport import issued_token_trust


@dataclass(frozen=True)
class MembershipPermit:
    """Bind exactly one online check to a pair and a short monotonic validity window."""

    members: tuple[tuple[UUID, int], ...]
    started: float
    trust: VerifiedTrust
    principal: UUID
    assertion_thumbprint: str


class AuthorityStore:
    """Persist revision high-water marks and owner-visible security reasons."""

    def __init__(self, store: ControlStore) -> None:
        """Use the provisioned local network binding, never an event-selected authority."""
        self.store = store

    def observe(
        self, connection: Connection, agent: UUID, revision: int, state: str, *, live: bool
    ) -> None:
        """Apply under the storage lock; stale/reordered events cannot restore permission."""
        row = (
            connection.execute(
                text(
                    "SELECT revision,state,conflict_revision FROM control.membership_observations "
                    "WHERE agent_id=:id"
                ),
                {"id": agent},
            )
            .mappings()
            .one_or_none()
        )
        if row is not None:
            if revision < row["revision"]:
                if live:
                    raise ServiceFault("stale_membership_authority")
                return
            if revision == row["revision"] and state != row["state"]:
                raise ServiceFault("membership_revision_conflict", 409)
            if row["state"] == "removed" and state != "removed":
                raise ServiceFault("membership_removed", 403)
        else:
            charge(connection, 512, 0, safety=state != "approved", admission=False)
        conflict = row is not None and revision <= row["conflict_revision"]
        blocked = not live or state != "approved" or conflict
        reason = (
            "membership_conflict"
            if conflict
            else "membership_current"
            if not blocked
            else f"membership_{state}"
        )
        connection.execute(
            text(
                "INSERT INTO control.membership_observations "
                "(agent_id,revision,state,blocked,checked_at,reason_code,logical_bytes) "
                "VALUES (:id,:revision,:state,:blocked,CASE WHEN :live THEN clock_timestamp() "
                "ELSE NULL END,:reason,512) ON CONFLICT(agent_id) DO UPDATE SET "
                "revision=EXCLUDED.revision,state=EXCLUDED.state,blocked=EXCLUDED.blocked,"
                "checked_at=EXCLUDED.checked_at,reason_code=EXCLUDED.reason_code"
            ),
            {
                "id": agent,
                "revision": revision,
                "state": state,
                "blocked": blocked,
                "live": live,
                "reason": reason,
            },
        )

    @staticmethod
    def record_conflict(connection: Connection, agent: UUID) -> None:
        """Withdraw all equal-revision permits on any authenticated contradiction."""
        connection.execute(
            text(
                "UPDATE control.membership_observations SET blocked=true,"
                "reason_code='membership_conflict',conflict_revision=revision WHERE agent_id=:id"
            ),
            {"id": agent},
        )

    def receive_event(self, identity: AuthenticatedIdentity, content: bytes) -> dict[str, Any]:
        """Atomically record an exact network-service event and its denial hint.

        This safety path stores no event payload and consumes no ordinary inbox
        slot. Durable receipts remain bounded by the control storage ceiling.
        """
        event = event_submission(content)
        if event.source_id != self.store.settings.network_id or event.body["typeRef"] != {
            "name": "membership.changed",
            "version": "1",
        }:
            raise ServiceFault("forbidden", 403)
        payload = event.body["payload"]
        if not isinstance(payload, dict):
            raise ServiceFault("invalid_request", 400)
        validate_record("MembershipRecord", payload)
        if (
            payload["networkId"] != self.store.settings.network_id
            or payload["agentId"] != self.store.settings.instance_id
            or payload["ownerId"] != self.store.settings.owner_id
        ):
            raise ServiceFault("forbidden", 403)
        try:
            with self.store.pools.control.begin() as connection:
                require_schema(connection, runtime=True)
                self.store.check_clock(connection)
                registered = connection.execute(
                    text(
                        "SELECT m.agent_principal_id FROM control.membership_publishers m JOIN "
                        "control.principals p USING(principal_id) WHERE m.network_id=:network "
                        "AND p.principal_id=:principal AND p.enabled AND p.kind='network_service' "
                        "AND p.network_id=:network AND 'network:membership:publish'=ANY(p.scopes)"
                    ),
                    {
                        "network": UUID(self.store.settings.network_id),
                        "principal": identity.principal_id,
                    },
                ).scalar_one_or_none()
                if (
                    registered is None
                    or payload["principalId"] != str(registered)
                    or str(identity.receiver_id) != self.store.settings.instance_id
                ):
                    raise ServiceFault("forbidden", 403)
                connection.execute(text("SELECT singleton FROM control.storage_usage FOR UPDATE"))
                self.store.assert_identity_current(connection, identity)
                existing = (
                    connection.execute(
                        text(
                            "SELECT body_sha256,receipt FROM control.membership_events "
                            "WHERE principal_id=:principal AND event_id=:event"
                        ),
                        {"principal": identity.principal_id, "event": event.event_id},
                    )
                    .mappings()
                    .one_or_none()
                )
                if existing is not None:
                    if existing["body_sha256"] != event.sha256:
                        raise ServiceFault("conflict", 409)
                    return dict(existing["receipt"])
                try:
                    self.observe(
                        connection,
                        UUID(payload["agentId"]),
                        payload["revision"],
                        payload["state"],
                        live=False,
                    )
                except ServiceFault as error:
                    if error.code != "membership_revision_conflict":
                        raise
                    # A trusted contradiction withdraws existing permission even
                    # though the conflicting event itself receives no receipt.
                    self.record_conflict(connection, UUID(payload["agentId"]))
                    connection.commit()
                    raise
                sequence = connection.execute(
                    text(
                        "UPDATE control.delivery_usage SET receipt_sequence=receipt_sequence+1 "
                        "WHERE singleton RETURNING receipt_sequence"
                    )
                ).scalar_one()
                receipt = {
                    "receiptId": str(uuid4()),
                    "eventRef": {"sourceId": event.source_id, "eventId": event.event_id},
                    "typeRef": event.body["typeRef"],
                    "bodySha256": event.sha256,
                    "receivedAt": datetime.now(UTC).isoformat().replace("+00:00", "Z"),
                    "receiptSequence": sequence,
                    "processingState": "processed",
                }
                encoded = rfc8785.dumps(receipt)
                charge(connection, len(encoded) + 512, 0, safety=True)
                connection.execute(
                    text(
                        "INSERT INTO control.membership_events VALUES "
                        "(:principal,:event,:digest,CAST(:receipt AS jsonb))"
                    ),
                    {
                        "principal": identity.principal_id,
                        "event": event.event_id,
                        "digest": event.sha256,
                        "receipt": encoded.decode(),
                    },
                )
                return receipt
        except SQLAlchemyError:
            raise ServiceFault("storage_unavailable") from None

    def faults(self) -> list[str]:
        """Return finite owner-visible categories without dropping denials behind history."""
        try:
            with self.store.pools.control.begin() as connection:
                require_schema(connection, runtime=True)
                return list(
                    connection.execute(
                        text(
                            "SELECT DISTINCT reason_code FROM control.membership_observations "
                            "WHERE blocked UNION SELECT 'identity_revoked' FROM "
                            "control.identity_revocations LIMIT 16"
                        )
                    ).scalars()
                )
        except SQLAlchemyError:
            raise ServiceFault("storage_unavailable") from None

    def facts(self) -> list[dict[str, Any]]:
        """Read bounded compatibility facts; callers expose these only to the local owner."""
        try:
            with self.store.pools.control.begin() as connection:
                require_schema(connection, runtime=True)
                return [
                    dict(row)
                    for row in connection.execute(
                        text(
                            "SELECT agent_id,revision,state,blocked,reason_code FROM "
                            "control.membership_observations ORDER BY agent_id LIMIT 100"
                        )
                    ).mappings()
                ]
        except SQLAlchemyError:
            raise ServiceFault("storage_unavailable") from None


class LiveAuthority:
    """Require online status for each exchange and reconcile every five seconds."""

    def __init__(
        self, state: AuthorityStore, network: NetworkClient, *, issuer: str, principal: UUID
    ) -> None:
        """Bind an operator-configured SDK; directory endpoints never select trust."""
        if str(network.network_id) != state.store.settings.network_id:
            raise ValueError("network_binding_mismatch")
        if not isinstance(network.session, ServiceTokenClient):
            raise ValueError("service_network_identity_required")
        if issuer not in {trust.issuer for trust in state.store.settings.trusts}:
            raise ValueError("configured_network_issuer_required")
        self.state, self.network = state, network
        self.session = network.session
        self.issuer, self.principal = issuer, principal
        self._after = UUID(int=0)

    def verify(self, sender: UUID, recipient: UUID) -> MembershipPermit:
        """Query both memberships afresh, persist high-water revisions, then deny nonapproval."""
        started = time.monotonic()
        agents = list(dict.fromkeys((sender, recipient)))
        checked: list[VerifiedTrust] = []

        def inspect_token(token: str) -> None:
            checked.append(self._checked_trust(token))

        try:
            result = self.network.status(agents, on_token=inspect_token)
        except ServiceFault:
            self.unavailable(agents)
            raise
        permit = MembershipPermit(
            tuple((UUID(row["agentId"]), row["revision"]) for row in result["members"]),
            started,
            checked[0],
            self.principal,
            self.session.assertion_key.thumbprint(),
        )
        try:
            error = self._observe_live(result["members"], active=True)
            if error is not None:
                raise error
            with self.state.store.pools.ordinary.begin() as connection:
                self.assert_current(connection, permit)
            return permit
        except SQLAlchemyError:
            raise ServiceFault("storage_unavailable") from None

    def _checked_trust(self, token: str) -> VerifiedTrust:
        trust = issued_token_trust(
            token, self.issuer, self.session.client_id, self.session.proof_key.thumbprint()
        )
        with self.state.store.pools.control.begin() as connection:
            connection.execute(text("SELECT singleton FROM control.storage_usage FOR UPDATE"))
            self.state.store.assert_trust(
                connection,
                trust.issuer,
                trust.issuer_kid,
                trust.client_id,
                trust.proof_thumbprint,
                assertion=self.session.assertion_key.thumbprint(),
            )
        return trust

    def _check_token(self, token: str) -> None:
        self._checked_trust(token)

    def _observe_live(self, members: list[Any], *, active: bool) -> ServiceFault | None:
        # One malformed/stale peer must not roll back a learned valid suspension
        # of another. Each independently authenticated fact commits separately.
        first_error = None
        for row in members:
            try:
                with self.state.store.pools.control.begin() as connection:
                    require_schema(connection, runtime=True)
                    self.state.store.check_clock(connection)
                    connection.execute(
                        text("SELECT singleton FROM control.storage_usage FOR UPDATE")
                    )
                    try:
                        self.state.observe(
                            connection,
                            UUID(row["agentId"]),
                            row["revision"],
                            row["state"],
                            live=True,
                        )
                    except ServiceFault as error:
                        if error.code == "membership_revision_conflict":
                            self.state.record_conflict(connection, UUID(row["agentId"]))
                            connection.commit()
                        raise
                    if active:
                        connection.execute(
                            text(
                                "UPDATE control.membership_observations SET active=true "
                                "WHERE agent_id=:id"
                            ),
                            {"id": UUID(row["agentId"])},
                        )
            except ServiceFault as error:
                first_error = first_error or error
        return first_error

    def deactivate(self, agent: UUID) -> None:
        """Stop polling a peer after its last owning collaboration closes; retain history."""
        try:
            with self.state.store.pools.control.begin() as connection:
                connection.execute(
                    text(
                        "UPDATE control.membership_observations SET active=false WHERE agent_id=:id"
                    ),
                    {"id": agent},
                )
        except SQLAlchemyError:
            raise ServiceFault("storage_unavailable") from None

    def assert_current(self, connection: Connection, permit: MembershipPermit) -> None:
        """Recheck under the storage lock immediately before a local dispatch claim.

        A remote suspension after its response can still race the send. This
        check serializes known local events only; it never claims cross-host atomicity.
        """
        if time.monotonic() - permit.started >= 5:
            raise ServiceFault("stale_membership_authority")
        connection.execute(text("SELECT singleton FROM control.storage_usage FOR UPDATE"))
        if (
            permit.principal != self.principal
            or permit.trust.issuer != self.issuer
            or permit.trust.client_id != self.session.client_id
            or permit.trust.proof_thumbprint != self.session.proof_key.thumbprint()
            or permit.assertion_thumbprint != self.session.assertion_key.thumbprint()
        ):
            raise ServiceFault("network_identity_binding_mismatch")
        self.state.store.assert_trust(
            connection,
            permit.trust.issuer,
            permit.trust.issuer_kid,
            permit.trust.client_id,
            permit.trust.proof_thumbprint,
            assertion=permit.assertion_thumbprint,
        )
        for agent, revision in permit.members:
            approved = connection.execute(
                text(
                    "SELECT agent_id FROM control.membership_observations WHERE agent_id=:id "
                    "AND revision=:revision AND state='approved' AND NOT blocked "
                    "AND checked_at>clock_timestamp()-interval '5 seconds'"
                ),
                {"id": agent, "revision": revision},
            ).scalar_one_or_none()
            if approved is None:
                raise ServiceFault("membership_not_approved", 403)

    def unavailable(self, agents: list[UUID]) -> None:
        """Retain owner-visible uncertainty without changing authority revision or work state."""
        try:
            with self.state.store.pools.control.begin() as connection:
                require_schema(connection, runtime=True)
                connection.execute(text("SELECT singleton FROM control.storage_usage FOR UPDATE"))
                connection.execute(
                    text(
                        "UPDATE control.membership_observations SET blocked=true,"
                        "reason_code=CASE WHEN state='approved' THEN 'authority_unavailable' "
                        "ELSE reason_code END WHERE agent_id=ANY(:ids)"
                    ),
                    {"ids": agents},
                )
        except SQLAlchemyError:
            raise ServiceFault("storage_unavailable") from None

    def reconcile(self) -> None:
        """Poll one bounded active batch; historical event subjects never consume the poll.

        The durable active compatibility set survives restart. Task ownership will
        maintain activation/deactivation and integrated load qualification in its
        owning tickets. Polling grants no reusable exchange permit.
        """
        try:
            with self.state.store.pools.control.begin() as connection:
                require_schema(connection, runtime=True)
                rows = list(
                    connection.execute(
                        text(
                            "SELECT agent_id FROM control.membership_observations WHERE active "
                            "AND agent_id>:after ORDER BY agent_id LIMIT 50"
                        ),
                        {"after": self._after},
                    ).scalars()
                )
            if not rows:
                self._after = UUID(int=0)
                return
            # Advance before own-status/own-only early returns. Otherwise a local
            # UUID in the final page can pin the cursor and starve all peers.
            self._after = rows[-1] if len(rows) == 50 else UUID(int=0)
            try:
                own = UUID(self.state.store.settings.instance_id)
                own_status = self.network.status([own], on_token=self._check_token)
                error = self._observe_live(own_status["members"], active=False)
                if error is not None:
                    raise error
                if own_status["members"][0]["state"] != "approved":
                    return
                others = [agent for agent in rows if agent != own]
                if not others:
                    return
                result = self.network.status(others, on_token=self._check_token)
            except ServiceFault:
                self.unavailable(rows)
                raise
            error = self._observe_live(result["members"], active=False)
            if error is not None:
                raise error
        except SQLAlchemyError:
            raise ServiceFault("storage_unavailable") from None
