"""Own durable enrollment and discovery without granting caller-supplied authority."""

from __future__ import annotations

import hashlib
import re
import time
from datetime import UTC, datetime, timedelta
from typing import Any, cast
from uuid import UUID, uuid5

import rfc8785
from sqlalchemy import Connection, text
from sqlalchemy.exc import SQLAlchemyError

from mycelial.capabilities import CapabilityDefinition, CapabilityPublication
from mycelial.identity._wire import canonical_uri
from mycelial.identity.models import AuthenticatedIdentity
from mycelial.services.commands import CommandLedger, CommandTarget
from mycelial.services.configuration_retention import ConfigurationRetention
from mycelial.services.contracts import validate_record
from mycelial.services.database import require_schema
from mycelial.services.history_retention import pin_history
from mycelial.services.locked_reads import lock_storage
from mycelial.services.membership_publisher import record_membership_change
from mycelial.services.network_configuration import (
    NetworkConfigurationSourceFactory,
    SourceConfigurationProof,
)
from mycelial.services.pagination import PageQuery
from mycelial.services.records import PrincipalRegistration
from mycelial.services.recovery_first_bound import digest as retention_digest
from mycelial.services.recovery_first_bound import record_id
from mycelial.services.recovery_quota_accounting import bind_quota_owner
from mycelial.services.recovery_records import (
    RecordAdmission,
    capture_unavailable,
    complete_record,
    mark_record_gap,
    require_record,
    verify_record_transaction,
)
from mycelial.services.settings import ServiceFault
from mycelial.services.store import ControlStore, charge, charge_publisher
from mycelial.services.wire import decode_body, encode_component


def _now() -> str:
    return datetime.now(UTC).isoformat().replace("+00:00", "Z")


def _body(content: bytes, schema: str) -> dict[str, Any]:
    # Only complete capability bodies use the existing one-MiB ingress budget.
    # Other network control records retain their separate 64-KiB ceiling. The
    # schema name is selected by installed handlers, never by received content.
    limit = 1048576 if schema == "CapabilityPublicationRequest" else 65536
    if len(content) > limit:
        raise ServiceFault("payload_too_large", 413)
    value = decode_body(content)
    validate_record(schema, value)
    if len(rfc8785.dumps(value)) > limit:
        raise ServiceFault("payload_too_large", 413)
    return value


def _endpoint(value: str) -> str:
    try:
        if canonical_uri(value) != value:
            raise ValueError
        return value
    except ValueError:
        raise ServiceFault("invalid_request", 400) from None


class NetworkStore:
    """Keep network-owned records behind exact registered identities and bounded pools."""

    def __init__(
        self,
        store: ControlStore,
        *,
        source_factory: NetworkConfigurationSourceFactory | None = None,
    ) -> None:
        """Require the network instance's private database and immutable registration map."""
        if store.settings.kind != "network":
            raise ValueError("network_store_requires_network_instance")
        self.store = store
        self.source_factory = source_factory
        self.configuration_retention = ConfigurationRetention(store)
        self.network = UUID(store.settings.network_id)
        self.ledger = CommandLedger(store)
        self.safety_ledger = CommandLedger(store, safety=True)
        self.ordinary_ledger = CommandLedger(store, control=False)

    def _authorize(
        self, connection: Connection, identity: AuthenticatedIdentity, scope: str
    ) -> PrincipalRegistration:
        if identity.receiver_id != self.network:
            raise ServiceFault("not_found", 404)
        lock_storage(connection)
        self.store.assert_identity_current(connection, identity)
        return self.store.authorize(connection, identity.principal_id, scope, self.network)

    def enroll(self, identity: AuthenticatedIdentity, content: bytes) -> dict[str, Any]:
        """Create requested membership only; owner/identity bindings come from the registry."""
        body = _body(content, "EnrollmentRequest")
        if body["principalId"] != str(identity.principal_id):
            raise ServiceFault("invalid_request", 400)
        endpoint = _endpoint(body["apiBaseUri"])
        agent = UUID(body["agentId"])
        target = CommandTarget(
            "POST",
            f"/v1/networks/{self.network}/enrollment",
            "network:membership:enroll",
            self.network,
            {"agentId": agent},
        )

        def registration(connection: Connection) -> PrincipalRegistration:
            row = self._authorize(connection, identity, target.scope)
            if row.agent_id != agent or row.owner_id is None:
                raise ServiceFault("invalid_request", 400)
            return row

        def revision(connection: Connection) -> int:
            registration(connection)
            return int(
                connection.execute(
                    text(
                        "SELECT revision FROM control.memberships WHERE agent_id=:agent FOR UPDATE"
                    ),
                    {"agent": agent},
                ).scalar_one_or_none()
                or 0
            )

        def mutate(connection: Connection) -> dict[str, Any]:
            registered = registration(connection)
            observed = _now()
            record: dict[str, Any] = {
                "networkId": str(self.network),
                "agentId": str(agent),
                "ownerId": str(registered.owner_id),
                "principalId": str(identity.principal_id),
                "state": "requested",
                "revision": 1,
                "changedAt": observed,
                "changedByPrincipalId": str(identity.principal_id),
                "reasonCode": "enrollment_requested",
            }
            # Enrollment creates an unpublished revision-zero entry. Publication is
            # then a normal CAS update, without conflating absence and revision zero.
            entry: dict[str, Any] = {
                "networkId": str(self.network),
                "agentId": str(agent),
                "ownerId": str(registered.owner_id),
                "apiBaseUri": endpoint,
                "capabilityRefs": [],
                "availability": "unavailable",
                "reportedAt": observed,
                "receivedAt": observed,
                "revision": 0,
            }
            safe_record = {key: value for key, value in record.items() if key != "reasonCode"}
            record_bytes, entry_bytes = rfc8785.dumps(safe_record), rfc8785.dumps(entry)
            reason_bytes = rfc8785.dumps({"reasonCode": record["reasonCode"]})
            charge_publisher(
                connection,
                identity.principal_id,
                len(record_bytes) + len(entry_bytes),
                len(reason_bytes),
            )
            charge(connection, len(record_bytes) + len(entry_bytes), len(reason_bytes))
            first_until = complete_record(
                self.store,
                connection,
                "membership_reason",
                f"{agent}/1",
                reason_bytes,
                {"agentId": str(agent), "revision": 1},
            )
            connection.execute(
                text(
                    "INSERT INTO payload.membership_reasons(agent_id,revision,reason,"
                    "logical_bytes,recorded_at,history_delete_by) VALUES "
                    "(:agent,1,CAST(:reason AS jsonb),:size,:recorded,:deadline)"
                ),
                {
                    "agent": agent,
                    "reason": reason_bytes.decode(),
                    "size": len(reason_bytes),
                    "recorded": datetime.fromisoformat(observed),
                    "deadline": min(
                        first_until or datetime.max.replace(tzinfo=UTC),
                        pin_history(
                            connection,
                            datetime.fromisoformat(observed),
                            self.store.settings.history_retention_seconds,
                        ),
                    ),
                },
            )
            connection.execute(
                text(
                    "INSERT INTO control.memberships VALUES "
                    "(:agent,:principal,:owner,:network,'requested',1,CAST(:record AS jsonb),:size)"
                ),
                {
                    "agent": agent,
                    "principal": identity.principal_id,
                    "owner": registered.owner_id,
                    "network": self.network,
                    "record": record_bytes.decode(),
                    "size": len(record_bytes),
                },
            )
            connection.execute(
                text(
                    "INSERT INTO control.directory_entries VALUES "
                    "(:agent,0,CAST(:record AS jsonb),:size)"
                ),
                {"agent": agent, "record": entry_bytes.decode(), "size": len(entry_bytes)},
            )
            return record

        return self.ordinary_ledger.execute(
            identity,
            target,
            content,
            lock_revision=revision,
            mutate=mutate,
            creation=True,
            retention_records=(
                RecordAdmission(
                    "membership_reason",
                    f"{agent}/1",
                    retention_digest(["enroll", str(agent), body["commandId"]]),
                    65536,
                ),
            ),
        )

    def manage(self, identity: AuthenticatedIdentity, content: bytes) -> dict[str, Any]:
        """Apply revision-checked lifecycle changes without claiming remote stopping."""
        try:
            return self._manage(identity, content)
        except SQLAlchemyError:
            raise ServiceFault("storage_unavailable") from None

    def _membership_denial_gap(
        self,
        connection: Connection,
        identity: AuthenticatedIdentity,
        body: dict[str, Any],
    ) -> dict[str, Any]:
        """Commit an authenticated restrictive CAS without private history or acknowledgement."""
        self._authorize(connection, identity, "network:membership:admin")
        agent = UUID(body["agentId"])
        row = (
            connection.execute(
                text(
                    "SELECT state,revision,record FROM control.memberships "
                    "WHERE agent_id=:agent FOR UPDATE"
                ),
                {"agent": agent},
            )
            .mappings()
            .one_or_none()
        )
        if row is None:
            raise ServiceFault("not_found", 404)
        if row["revision"] != body["expectedRevision"]:
            raise ServiceFault("conflict", 409)
        allowed = {
            "requested": {"removed"},
            "approved": {"suspended", "removed"},
            "suspended": {"removed"},
            "removed": set(),
        }
        if body["state"] not in allowed[row["state"]]:
            raise ServiceFault("conflict", 409)
        record = dict(row["record"])
        record.update(
            state=body["state"],
            revision=row["revision"] + 1,
            changedAt=_now(),
            changedByPrincipalId=str(identity.principal_id),
        )
        # Only bounded existing control fields change. No new row or private reason is admitted.
        connection.execute(
            text(
                "UPDATE control.memberships SET state=:state,revision=:revision,"
                "record=CAST(:record "
                "AS jsonb) WHERE agent_id=:agent"
            ),
            {
                "agent": agent,
                "state": body["state"],
                "revision": record["revision"],
                "record": rfc8785.dumps(record).decode(),
            },
        )
        mark_record_gap(connection)
        return record

    def _manage(self, identity: AuthenticatedIdentity, content: bytes) -> dict[str, Any]:
        """Coordinate source command capture while preserving the existing public result."""
        body = _body(content, "MembershipCommand")
        agent = UUID(body["agentId"])
        target = CommandTarget(
            "POST",
            f"/v1/networks/{self.network}/membership/commands",
            "network:membership:admin",
            self.network,
            {"agentId": agent},
        )

        from mycelial.services.recovery_membership import MembershipCapture

        capture = MembershipCapture(self.store)
        try:
            prepared = capture.prepare(identity, body)
        except ServiceFault as error:
            if body["state"] not in {"suspended", "removed"} or not capture_unavailable(error):
                raise
            with self.store.pools.control.begin() as connection:
                self._membership_denial_gap(connection, identity, body)
            raise ServiceFault("journal_capture_pending") from None

        def current(connection: Connection) -> Any:
            row = (
                connection.execute(
                    text(
                        "SELECT revision,state,record,logical_bytes FROM control.memberships "
                        "WHERE agent_id=:agent FOR UPDATE"
                    ),
                    {"agent": agent},
                )
                .mappings()
                .one_or_none()
            )
            if row is None:
                raise ServiceFault("not_found", 404)
            return row

        def revision(connection: Connection) -> int:
            return int(current(connection)["revision"])

        def captured_mutation(connection: Connection) -> dict[str, Any]:
            row = current(connection)
            capture.validate(connection, prepared, identity, body)
            transitions = {
                "requested": {"approved", "removed"},
                "approved": {"suspended", "removed"},
                "suspended": {"approved", "removed"},
                "removed": set(),
            }
            if body["state"] not in transitions[row["state"]]:
                raise ServiceFault("conflict", 409)
            record = dict(row["record"])
            record.update(
                state=body["state"],
                revision=row["revision"] + 1,
                changedAt=_now(),
                changedByPrincipalId=str(identity.principal_id),
                reasonCode=body["reasonCode"],
            )
            safe_record = {key: value for key, value in record.items() if key != "reasonCode"}
            encoded = rfc8785.dumps(safe_record)
            reason_bytes = rfc8785.dumps({"reasonCode": body["reasonCode"]})
            charge(
                connection,
                len(encoded) - row["logical_bytes"],
                len(reason_bytes),
                safety=body["state"] in {"suspended", "removed"},
            )
            first_until = complete_record(
                self.store,
                connection,
                "membership_reason",
                f"{agent}/{record['revision']}",
                reason_bytes,
                {"agentId": str(agent), "revision": record["revision"]},
            )
            connection.execute(
                text(
                    "INSERT INTO payload.membership_reasons(agent_id,revision,reason,"
                    "logical_bytes,recorded_at,history_delete_by) VALUES "
                    "(:agent,:revision,CAST(:reason AS jsonb),:size,:recorded,:deadline)"
                ),
                {
                    "agent": agent,
                    "revision": record["revision"],
                    "reason": reason_bytes.decode(),
                    "size": len(reason_bytes),
                    "recorded": datetime.fromisoformat(record["changedAt"]),
                    "deadline": min(
                        first_until or datetime.max.replace(tzinfo=UTC),
                        pin_history(
                            connection,
                            datetime.fromisoformat(record["changedAt"]),
                            self.store.settings.history_retention_seconds,
                        ),
                    ),
                },
            )
            connection.execute(
                text(
                    "UPDATE control.memberships SET state=:state,revision=:revision,"
                    "record=CAST(:record AS jsonb),logical_bytes=:size WHERE agent_id=:agent"
                ),
                {
                    "state": body["state"],
                    "revision": record["revision"],
                    "record": encoded.decode(),
                    "size": len(encoded),
                    "agent": agent,
                },
            )
            record_membership_change(
                connection,
                record,
                safety=body["state"] in {"suspended", "removed"},
                history_seconds=self.store.settings.history_retention_seconds,
                store=self.store,
            )
            if prepared is not None:
                capture.record(connection, prepared)
            return record

        def mutate(connection: Connection) -> dict[str, Any]:
            if connection.info.get("retention_safety_gap"):
                return self._membership_denial_gap(connection, identity, body)
            if body["state"] not in {"suspended", "removed"}:
                return captured_mutation(connection)
            try:
                with connection.begin_nested():
                    result = captured_mutation(connection)
                    verify_record_transaction(connection)
                    return result
            except (ServiceFault, SQLAlchemyError) as error:
                if isinstance(error, ServiceFault) and not capture_unavailable(error):
                    raise
                connection.info["retention_safety_gap"] = True
                return self._membership_denial_gap(connection, identity, body)

        # Existing suspension/removal must retain access to the safety reserve.
        ledger = self.safety_ledger if body["state"] in {"suspended", "removed"} else self.ledger
        next_revision = body["expectedRevision"] + 1
        event_id = record_id(
            "membership_event", self.store.settings.instance_id, [str(agent), next_revision]
        )
        result = ledger.execute(
            identity,
            target,
            content,
            lock_revision=revision,
            mutate=mutate,
            retention_records=(
                RecordAdmission(
                    "membership_reason", f"{agent}/{next_revision}", retention_digest(body), 65536
                ),
                RecordAdmission("membership_event", str(event_id), retention_digest(body), 65536),
            ),
        )
        if prepared is None:
            return result
        capture.publish_existing(identity, body)
        # Reauthenticate and recheck private result retention after external I/O.
        # The durable command row is retained; this only reads its exact replay.
        return ledger.execute(identity, target, content, lock_revision=revision, mutate=mutate)

    def members(self, identity: AuthenticatedIdentity, query: PageQuery) -> dict[str, Any]:
        """Restrict the admission queue and owner bindings to the current administrator."""
        try:
            with self.store.pools.control.begin() as connection:
                require_schema(connection, runtime=True)
                self._authorize(connection, identity, "network:membership:admin")
                rows = (
                    connection.execute(
                        text(
                            "SELECT m.agent_id,CASE WHEN r.reason IS NULL OR "
                            "r.history_delete_by IS NULL OR r.recorded_at IS NULL OR "
                            "least(r.history_delete_by,control.retention_history_bound(r.recorded_at),"
                            "r.recorded_at+:history*interval '1 second')<=clock_timestamp() "
                            "THEN m.record || jsonb_build_object('reasonCode','reason_unavailable',"
                            "'reasonAvailable',false) "
                            "ELSE m.record || r.reason END AS record FROM control.memberships m "
                            "LEFT JOIN payload.membership_reasons r ON r.agent_id=m.agent_id "
                            "AND r.revision=m.revision WHERE m.agent_id>:after "
                            "ORDER BY m.agent_id LIMIT :limit"
                        ),
                        {
                            "after": query.after(identity.principal_id, self.network, "membership"),
                            "limit": query.page.limit + 1,
                            "history": self.store.settings.history_retention_seconds,
                        },
                    )
                    .mappings()
                    .all()
                )
                safe_rows = []
                for row in rows:
                    record = dict(row["record"])
                    try:
                        require_record(
                            self.store,
                            connection,
                            "membership_reason",
                            f"{row['agent_id']}/{record['revision']}",
                        )
                    except ServiceFault:
                        record.update(reasonCode="reason_unavailable", reasonAvailable=False)
                    safe_rows.append({"agent_id": row["agent_id"], "record": record})
                return self._page(safe_rows, query, identity, "membership", "items")
        except SQLAlchemyError:
            raise ServiceFault("storage_unavailable") from None

    def status(self, identity: AuthenticatedIdentity, content: bytes) -> dict[str, Any]:
        """Bind a fresh, bounded status response to the exact query and permitted IDs."""
        body = _body(content, "MembershipQuery")
        from mycelial.services.recovery_membership import require_membership_publication

        agents = [UUID(value) for value in body["agentIds"]]
        try:
            with self.store.pools.ordinary.begin() as connection:
                require_schema(connection, runtime=True)
                registered = self._authorize(connection, identity, "network:membership:verify")
                proven: UUID | None = None
                if registered.identity.kind == "agent":
                    if registered.agent_id is None:
                        raise ServiceFault("forbidden", 403)
                    state = connection.execute(
                        text("SELECT state FROM control.memberships WHERE agent_id=:agent"),
                        {"agent": registered.agent_id},
                    ).scalar_one_or_none()
                    if state != "approved" and agents != [registered.agent_id]:
                        raise ServiceFault("forbidden", 403)
                    if state == "approved":
                        require_membership_publication(self.store, connection, registered.agent_id)
                        proven = registered.agent_id
                rows = (
                    connection.execute(
                        text(
                            "SELECT agent_id,state,revision FROM control.memberships "
                            "WHERE agent_id=ANY(:ids)"
                        ),
                        {"ids": agents},
                    )
                    .mappings()
                    .all()
                )
                for row in rows:
                    # The caller's own publication is already proven under this lock.
                    if row["state"] == "approved" and row["agent_id"] != proven:
                        require_membership_publication(self.store, connection, row["agent_id"])
                observed = {row["agent_id"]: row for row in rows}
                members = [
                    {
                        "agentId": str(agent),
                        "state": observed[agent]["state"] if agent in observed else "unknown",
                        "revision": observed[agent]["revision"] if agent in observed else 0,
                    }
                    for agent in agents
                ]
                return {
                    "queryId": body["queryId"],
                    "networkId": str(self.network),
                    "checkedAt": _now(),
                    "members": members,
                }
        except SQLAlchemyError:
            raise ServiceFault("storage_unavailable") from None

    def directory(self, identity: AuthenticatedIdentity, query: PageQuery) -> dict[str, Any]:
        """Expose approved participants only; bounded filtering is added in its slice."""
        try:
            with self.store.pools.ordinary.begin() as connection:
                require_schema(connection, runtime=True)
                self._authorize(connection, identity, "network:directory:read")
                rows = (
                    connection.execute(
                        text(
                            "SELECT d.agent_id,d.record FROM control.directory_entries d "
                            "JOIN control.memberships m USING(agent_id) WHERE m.state='approved' "
                            "AND d.agent_id>:after AND (CAST(:agent AS uuid) IS NULL "
                            "OR d.agent_id=CAST(:agent AS uuid)) "
                            "AND d.record @>CAST(:filters AS jsonb) "
                            "ORDER BY d.agent_id LIMIT :limit"
                        ),
                        {
                            "after": query.after(identity.principal_id, self.network, "directory"),
                            "agent": str(query.filters.agent_id)
                            if query.filters.agent_id
                            else None,
                            "filters": rfc8785.dumps(query.filters.record_filter()).decode(),
                            "limit": query.page.limit + 1,
                        },
                    )
                    .mappings()
                    .all()
                )
                from mycelial.services.recovery_membership import require_membership_publication

                for row in rows:
                    require_membership_publication(self.store, connection, row["agent_id"])
                return self._page(rows, query, identity, "directory", "entries")
        except SQLAlchemyError:
            raise ServiceFault("storage_unavailable") from None

    def _page(
        self, rows: Any, query: PageQuery, identity: AuthenticatedIdentity, kind: str, field: str
    ) -> dict[str, Any]:
        entries: list[dict[str, Any]] = []
        size = 1024  # Retain space for envelope and a bounded continuation token.
        for row in rows[: query.page.limit]:
            if row["record"] is None:
                if kind == "membership":
                    raise ServiceFault("content_expired", 410)
                raise ServiceFault("stored_payload_unavailable")
            record = dict(row["record"])
            record_bytes = len(rfc8785.dumps(record))
            if record_bytes > 65536:
                raise ServiceFault("stored_record_invalid")
            if size + record_bytes + 1 > 1048576:
                break
            entries.append(record)
            size += record_bytes + 1
        result: dict[str, Any] = {field: entries}
        if len(rows) > len(entries) and entries:
            result["nextCursor"] = query.cursor(
                rows[len(entries) - 1]["agent_id"], identity.principal_id, self.network, kind
            )
        return result

    def publish_endpoint(
        self, identity: AuthenticatedIdentity, agent: UUID, content: bytes
    ) -> dict[str, Any]:
        """Update contact/availability only, preserving stable registered agent identity."""
        body = _body(content, "DirectoryPublication")
        endpoint = _endpoint(body["apiBaseUri"])
        target = CommandTarget(
            "PUT",
            f"/v1/networks/{self.network}/directory/{agent}",
            "network:directory:publish",
            self.network,
            {"agentId": agent},
        )

        def registered(connection: Connection) -> PrincipalRegistration:
            registration = self._authorize(connection, identity, target.scope)
            if registration.agent_id != agent:
                raise ServiceFault("not_found", 404)
            return registration

        def current(connection: Connection) -> Any:
            registered(connection)
            row = (
                connection.execute(
                    text(
                        "SELECT revision,logical_bytes FROM control.directory_entries "
                        "WHERE agent_id=:agent FOR UPDATE"
                    ),
                    {"agent": agent},
                )
                .mappings()
                .one_or_none()
            )
            if row is None:
                raise ServiceFault("not_found", 404)
            return row

        def revision(connection: Connection) -> int:
            return int(current(connection)["revision"])

        def mutate(connection: Connection) -> dict[str, Any]:
            registration = registered(connection)
            if any(
                reference["providerAgentId"] != str(agent) for reference in body["capabilityRefs"]
            ):
                raise ServiceFault("invalid_request", 400)
            known = connection.execute(
                text(
                    "SELECT count(*) FROM jsonb_to_recordset(CAST(:refs AS jsonb)) "
                    'AS r("providerAgentId" uuid,name text,version text,sha256 text) '
                    'JOIN control.capabilities c ON c.agent_id=r."providerAgentId" '
                    "AND c.name=r.name AND c.version=r.version AND c.sha256=r.sha256"
                ),
                {"refs": rfc8785.dumps(body["capabilityRefs"]).decode()},
            ).scalar_one()
            if known != len(body["capabilityRefs"]):
                raise ServiceFault("not_found", 404)
            old = current(connection)
            record: dict[str, Any] = {
                "networkId": str(self.network),
                "agentId": str(agent),
                "ownerId": str(registration.owner_id),
                "apiBaseUri": endpoint,
                "capabilityRefs": body["capabilityRefs"],
                "availability": body["availability"],
                "reportedAt": body["reportedAt"],
                "receivedAt": _now(),
                "revision": old["revision"] + 1,
            }
            encoded = rfc8785.dumps(record)
            if len(encoded) > 65536:
                raise ServiceFault("payload_too_large", 413)
            charge_publisher(
                connection, identity.principal_id, len(encoded) - old["logical_bytes"], 0
            )
            charge(connection, len(encoded) - old["logical_bytes"], 0)
            connection.execute(
                text(
                    "UPDATE control.directory_entries SET revision=:revision,"
                    "record=CAST(:record AS jsonb),logical_bytes=:size WHERE agent_id=:agent"
                ),
                {
                    "agent": agent,
                    "revision": record["revision"],
                    "record": encoded.decode(),
                    "size": len(encoded),
                },
            )
            return record

        return self.ordinary_ledger.execute(
            identity, target, content, lock_revision=revision, mutate=mutate
        )

    def _configuration_member(self, connection: Connection, agent: UUID) -> dict[str, Any]:
        row = (
            connection.execute(
                text(
                    "SELECT principal_id,owner_id FROM control.memberships "
                    "WHERE agent_id=:agent AND network_id=:network AND state='approved' FOR UPDATE"
                ),
                {"agent": agent, "network": self.network},
            )
            .mappings()
            .one_or_none()
        )
        if row is None:
            raise ServiceFault("forbidden", 403)
        from mycelial.services.recovery_membership import require_membership_publication

        require_membership_publication(self.store, connection, agent)
        return dict(row)

    @staticmethod
    def _configuration_row(connection: Connection, parameters: dict[str, Any]) -> Any:
        row = (
            connection.execute(
                text(
                    "SELECT r.*,EXISTS(SELECT 1 FROM control.retention_quarantine q WHERE "
                    "q.kind='network_configuration' AND q.record_key=r.body_id::text) "
                    "AS quarantined "
                    "FROM control.network_configuration_retention r WHERE r.agent_id=:agent "
                    "AND r.name=:name AND r.version=:version AND r.sha256=:sha FOR UPDATE"
                ),
                parameters,
            )
            .mappings()
            .one_or_none()
        )
        return row

    def _configuration_proof(
        self, connection: Connection, proof: SourceConfigurationProof, owner: UUID
    ) -> tuple[datetime, datetime, datetime]:
        if self.source_factory is None:
            raise ServiceFault("configuration_authority_unavailable")
        self.source_factory.assert_current(connection, proof)
        record = proof.record
        if record["originalOwnerId"] != str(owner) or record["originalCollectedAt"] is None:
            raise ServiceFault("configuration_quarantined", 409)
        collected, original, until = (
            datetime.fromisoformat(record[key])
            for key in ("originalCollectedAt", "originalDeleteBy", "deleteBy")
        )
        if collected > datetime.now(UTC) or not collected < until <= original:
            raise ServiceFault("invalid_service_response")
        return collected, original, until

    def _configuration_bound(
        self, connection: Connection, row: Any, proof: SourceConfigurationProof
    ) -> datetime:
        if row is None or row["quarantined"] or row["collected_at"] is None:
            raise ServiceFault("configuration_quarantined", 409)
        source_collected, source_original, source_until = self._configuration_proof(
            connection, proof, row["source_owner_id"]
        )
        if (
            source_collected != row["source_collected_at"]
            or source_original != row["source_original_delete_by"]
            or proof.record["recipientPrincipalId"] != str(row["recipient_principal_id"])
        ):
            raise ServiceFault("configuration_provenance_mismatch", 409)
        seconds = self.configuration_retention.seconds(connection)
        until = min(
            row["original_delete_by"],
            row["effective_delete_by"],
            source_until,
            row["collected_at"] + timedelta(seconds=seconds),
        )
        connection.execute(
            text(
                "UPDATE control.network_configuration_retention SET effective_delete_by=:until "
                "WHERE body_id=:body"
            ),
            {"body": row["body_id"], "until": until},
        )
        return cast(datetime, until)

    def publish_capability(
        self, identity: AuthenticatedIdentity, content: bytes
    ) -> CapabilityPublication:
        """Retain an immutable exact contract; publication never installs its code."""
        # Neither admission nor a caller-supplied canonical digest establishes
        # original-owner permission or a permissible retention clock.
        if self.source_factory is None:
            raise ServiceFault("configuration_authority_unavailable")
        value = _body(content, "CapabilityPublicationRequest")
        action = UUID(value["commandId"])
        request_digest = hashlib.sha256(rfc8785.dumps(value)).hexdigest()
        publication_bytes = rfc8785.dumps(value["publication"])
        provider = UUID(value["publication"]["contractRef"]["providerAgentId"])
        deadline = time.monotonic() + 8
        try:
            # Close the preliminary authorization transaction before isolated validation.
            with self.store.pools.ordinary.begin() as connection:
                require_schema(connection, runtime=True)
                registered = self._authorize(connection, identity, "network:directory:publish")
                member = self._configuration_member(connection, provider)
                if registered.agent_id != provider or registered.owner_id != member["owner_id"]:
                    raise ServiceFault("invalid_request", 400)
                self.configuration_retention.seconds(connection)
                # An authenticated provider cannot replace a retained immutable
                # name/version. Reject that conflict before contacting its source;
                # a missing source definition must not hide the local conflict.
                # Matching metadata grants no copy permission: canonical body,
                # source authority and retention checks still run below.
                reference = value["publication"]["contractRef"]
                retained = connection.execute(
                    text(
                        "SELECT sha256 FROM control.capabilities WHERE agent_id=:agent "
                        "AND name=:name AND version=:version"
                    ),
                    {"agent": provider, "name": reference["name"], "version": reference["version"]},
                ).scalar_one_or_none()
                if retained is not None and retained != reference["sha256"]:
                    raise ServiceFault("conflict", 409)
                previous = (
                    connection.execute(
                        text(
                            "SELECT principal_id,request_sha256 FROM "
                            "control.network_configuration_commands WHERE command_id=:id"
                        ),
                        {"id": action},
                    )
                    .mappings()
                    .one_or_none()
                )
                if previous is not None and (
                    previous["principal_id"] != identity.principal_id
                    or previous["request_sha256"] != request_digest
                ):
                    raise ServiceFault("conflict", 409)
                if previous is None:
                    bind_quota_owner(
                        connection,
                        uuid5(action, f"network-configuration-command:{identity.principal_id}"),
                        request_digest,
                    )
                    charge_publisher(connection, identity.principal_id, 512, 0)
                    charge(connection, 512, 0)
                    connection.execute(
                        text(
                            "INSERT INTO control.network_configuration_commands VALUES "
                            "(:id,:principal,:sha)"
                        ),
                        {"id": action, "principal": identity.principal_id, "sha": request_digest},
                    )
            definition = CapabilityDefinition.from_publication(publication_bytes)
            publication = definition.publication()
            reference = publication["contractRef"]
            selectors = (
                reference[field] for field in ("providerAgentId", "name", "version", "sha256")
            )
            fetch_uri = (
                self.store.settings.public_origin
                + f"v1/networks/{self.network}/capabilities/"
                + "/".join(encode_component(value) for value in selectors)
            )
            _endpoint(fetch_uri)
            body = rfc8785.dumps(dict[str, Any](publication["body"]))
            metadata = rfc8785.dumps(dict[str, Any](reference))
            if len(metadata) > 65536:
                raise ServiceFault("payload_too_large", 413)
            parameters = {
                "agent": registered.agent_id,
                "name": reference["name"],
                "version": reference["version"],
                "sha": definition.sha256,
            }
            # The source exchange never holds a receiver transaction open. It
            # uses the stable command identity for pending approval and retries.
            try:
                proof = self.source_factory.claim(
                    provider, dict(reference), action, deadline=deadline
                )
            except ServiceFault as error:
                if error.status != 410:
                    raise
                # Only authenticated source metadata can tighten a known copy;
                # an HTTP expiry status alone carries no trustworthy clock.
                proof = self.source_factory.retention(provider, dict(reference), deadline=deadline)
            from mycelial.services.recovery_network_configuration import NetworkConfigurationCapture

            capture = NetworkConfigurationCapture(self)
            prepared = capture.prepare(identity, parameters, proof, len(body))
            body_id = prepared.body_id
            failure: ServiceFault | None = None
            with self.store.pools.ordinary.begin() as connection:
                require_schema(connection, runtime=True)
                connection.execute(text("SELECT singleton FROM control.storage_usage FOR UPDATE"))
                registered = self._authorize(connection, identity, "network:directory:publish")
                member = self._configuration_member(connection, provider)
                if registered.agent_id != provider or registered.owner_id != member["owner_id"]:
                    raise ServiceFault("forbidden", 403)
                source_collected, source_original, source_until = self._configuration_proof(
                    connection, proof, member["owner_id"]
                )
                existing = connection.execute(
                    text(
                        "SELECT sha256 FROM control.capabilities WHERE agent_id=:agent "
                        "AND name=:name AND version=:version"
                    ),
                    parameters,
                ).scalar_one_or_none()
                if existing is not None:
                    if existing != definition.sha256:
                        raise ServiceFault("conflict", 409)
                    retained = self._configuration_row(connection, parameters)
                    if retained is not None:
                        body_id = retained["body_id"]
                    until = self._configuration_bound(connection, retained, proof)
                    available = connection.execute(
                        text(
                            "SELECT 1 FROM payload.capability_bodies WHERE agent_id=:agent "
                            "AND name=:name AND version=:version AND sha256=:sha"
                        ),
                        parameters,
                    ).scalar_one_or_none()
                    if until <= datetime.now(UTC) or available is None:
                        failure = ServiceFault("configuration_expired", 410)
                else:
                    self.configuration_retention.seconds(connection)
                    if proof.record["state"] != "claimed":
                        raise ServiceFault("configuration_claim_unavailable", 403)
                    if source_until <= datetime.now(UTC):
                        raise ServiceFault("configuration_expired", 410)
                    bind_quota_owner(
                        connection,
                        uuid5(action, f"network-configuration-body:{identity.principal_id}"),
                        request_digest,
                    )
                    charge_publisher(
                        connection, identity.principal_id, len(metadata) + 1024, len(body)
                    )
                    charge(connection, len(metadata) + 1024, len(body))
                    connection.execute(
                        text(
                            "INSERT INTO control.capabilities VALUES "
                            "(:agent,:name,:version,:sha,:size)"
                        ),
                        {**parameters, "size": len(metadata)},
                    )
                    connection.execute(
                        text(
                            "INSERT INTO control.network_configuration_retention "
                            "(body_id,agent_id,name,version,sha256,source_owner_id,"
                            "recipient_principal_id,publisher_principal_id,source_collected_at,"
                            "source_original_delete_by,"
                            "collected_at,original_delete_by,effective_delete_by) VALUES "
                            "(:id,:agent,:name,:version,:sha,:owner,:principal,:publisher,"
                            ":source_collected,"
                            ":source_original,:collected,:original,:until)"
                        ),
                        {
                            **parameters,
                            "id": body_id,
                            "collected": (
                                datetime.fromisoformat(prepared.record.plan.collectedAt)
                                if prepared.record is not None
                                else datetime.now(UTC)
                            ),
                            "original": (
                                datetime.fromisoformat(prepared.record.plan.originalDeleteBy)
                                if prepared.record is not None
                                else source_until
                            ),
                            "owner": member["owner_id"],
                            "principal": UUID(proof.record["recipientPrincipalId"]),
                            "publisher": identity.principal_id,
                            "source_collected": source_collected,
                            "source_original": source_original,
                            "until": source_until,
                        },
                    )
                    connection.execute(
                        text(
                            "INSERT INTO payload.capability_bodies VALUES "
                            "(:agent,:name,:version,:sha,CAST(:body AS jsonb),:size)"
                        ),
                        {**parameters, "body": body.decode(), "size": len(body)},
                    )
                    retained = self._configuration_row(connection, parameters)
                    if retained is None:
                        raise ServiceFault("configuration_quarantined", 409)
                    capture.complete(connection, prepared, body, retained)
                if proof.record["state"] != "claimed" and failure is None:
                    failure = ServiceFault("configuration_claim_unavailable", 403)
            if failure is not None:
                raise failure
            capture.publish_and_require(identity, parameters, proof, body_id)
            return publication
        except SQLAlchemyError:
            raise ServiceFault("storage_unavailable") from None

    def capability(
        self, identity: AuthenticatedIdentity, agent: UUID, name: str, version: str, sha256: str
    ) -> dict[str, Any]:
        """Fetch one exact approved provider contract; never choose another version/digest."""
        if not re.fullmatch(r"[0-9a-f]{64}", sha256):
            raise ServiceFault("not_found", 404)
        parameters = {"agent": agent, "name": name, "version": version, "sha": sha256}
        reference = {
            "providerAgentId": str(agent),
            "name": name,
            "version": version,
            "sha256": sha256,
        }
        deadline = time.monotonic() + 8
        try:
            with self.store.pools.ordinary.begin() as connection:
                require_schema(connection, runtime=True)
                self._authorize(connection, identity, "network:directory:read")
                known = connection.execute(
                    text(
                        "SELECT 1 FROM control.capabilities WHERE agent_id=:agent "
                        "AND name=:name AND version=:version AND sha256=:sha"
                    ),
                    parameters,
                ).scalar_one_or_none()
                if known is None:
                    raise ServiceFault("not_found", 404)
                retained = self._configuration_row(connection, parameters)
                if retained is None or retained["quarantined"] or retained["collected_at"] is None:
                    raise ServiceFault("configuration_quarantined", 409)
                self._configuration_member(connection, agent)
            if self.source_factory is None:
                raise ServiceFault("configuration_authority_unavailable")
            proof = self.source_factory.retention(agent, reference, deadline=deadline)
            failure: ServiceFault | None = None
            with self.store.pools.ordinary.begin() as connection:
                require_schema(connection, runtime=True)
                self._authorize(connection, identity, "network:directory:read")
                member = self._configuration_member(connection, agent)
                retained = self._configuration_row(connection, parameters)
                if retained is None or retained["source_owner_id"] != member["owner_id"]:
                    raise ServiceFault("configuration_provenance_mismatch", 409)
                until = self._configuration_bound(connection, retained, proof)
                if until <= datetime.now(UTC):
                    failure = ServiceFault("configuration_expired", 410)
                elif proof.record["state"] != "active":
                    failure = ServiceFault("configuration_authority_unavailable")
                if failure is None:
                    from mycelial.services.recovery_first_bound import require_first_bound

                    try:
                        captured = require_first_bound(
                            self.store,
                            connection,
                            "network_configuration",
                            retained["body_id"],
                        )
                        if captured is not None and (
                            captured.completion is None
                            or captured.completion.contentSha256 != sha256
                        ):
                            raise ServiceFault("journal_capture_pending")
                    except ServiceFault as error:
                        failure = error
                body = None
                if failure is None:
                    body = connection.execute(
                        text(
                            "SELECT c.body FROM payload.capability_bodies c "
                            "JOIN control.memberships m "
                            "USING(agent_id) WHERE m.state='approved' AND c.agent_id=:agent "
                            "AND c.name=:name AND c.version=:version AND c.sha256=:sha"
                        ),
                        parameters,
                    ).scalar_one_or_none()
                if body is None and failure is None:
                    failure = ServiceFault("configuration_expired", 410)
                if body is not None and (
                    hashlib.sha256(rfc8785.dumps(body)).hexdigest() != sha256
                    or any(
                        body[field] != reference[field]
                        for field in ("providerAgentId", "name", "version")
                    )
                ):
                    failure = ServiceFault("stored_contract_invalid")
            # Commit authenticated decreases even when this access is denied.
            if failure is not None:
                raise failure
            return {"contractRef": reference, "body": body}
        except SQLAlchemyError:
            raise ServiceFault("storage_unavailable") from None
