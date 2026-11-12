"""Own durable enrollment and discovery without granting caller-supplied authority."""

from __future__ import annotations

import hashlib
import re
from datetime import UTC, datetime
from typing import Any
from uuid import UUID

import rfc8785
from sqlalchemy import Connection, text
from sqlalchemy.exc import SQLAlchemyError

from mycelial.capabilities import CapabilityDefinition, CapabilityPublication
from mycelial.identity._wire import canonical_uri
from mycelial.identity.models import AuthenticatedIdentity
from mycelial.services.commands import CommandLedger, CommandTarget
from mycelial.services.contracts import validate_record
from mycelial.services.database import require_schema
from mycelial.services.history_retention import pin_history
from mycelial.services.membership_publisher import record_membership_change
from mycelial.services.pagination import PageQuery
from mycelial.services.records import PrincipalRegistration
from mycelial.services.settings import ServiceFault
from mycelial.services.store import ControlStore, charge, charge_publisher
from mycelial.services.wire import decode_body, encode_component


def _now() -> str:
    return datetime.now(UTC).isoformat().replace("+00:00", "Z")


def _body(content: bytes, schema: str) -> dict[str, Any]:
    if len(content) > 65536:
        raise ServiceFault("payload_too_large", 413)
    value = decode_body(content)
    validate_record(schema, value)
    if len(rfc8785.dumps(value)) > 65536:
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

    def __init__(self, store: ControlStore) -> None:
        """Require the network instance's private database and immutable registration map."""
        if store.settings.kind != "network":
            raise ValueError("network_store_requires_network_instance")
        self.store = store
        self.network = UUID(store.settings.network_id)
        self.ledger = CommandLedger(store)
        self.safety_ledger = CommandLedger(store, safety=True)
        self.ordinary_ledger = CommandLedger(store, control=False)

    def _authorize(
        self, connection: Connection, identity: AuthenticatedIdentity, scope: str
    ) -> PrincipalRegistration:
        if identity.receiver_id != self.network:
            raise ServiceFault("not_found", 404)
        connection.execute(text("SELECT singleton FROM control.storage_usage FOR UPDATE"))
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
                    "deadline": pin_history(
                        connection,
                        datetime.fromisoformat(observed),
                        self.store.settings.history_retention_seconds,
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
            identity, target, content, lock_revision=revision, mutate=mutate, creation=True
        )

    def manage(self, identity: AuthenticatedIdentity, content: bytes) -> dict[str, Any]:
        """Apply revision-checked lifecycle changes without claiming remote stopping."""
        body = _body(content, "MembershipCommand")
        agent = UUID(body["agentId"])
        target = CommandTarget(
            "POST",
            f"/v1/networks/{self.network}/membership/commands",
            "network:membership:admin",
            self.network,
            {"agentId": agent},
        )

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

        def mutate(connection: Connection) -> dict[str, Any]:
            row = current(connection)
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
                    "deadline": pin_history(
                        connection,
                        datetime.fromisoformat(record["changedAt"]),
                        self.store.settings.history_retention_seconds,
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
            )
            return record

        # Existing suspension/removal must retain access to the safety reserve.
        ledger = self.safety_ledger if body["state"] in {"suspended", "removed"} else self.ledger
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
                return self._page(rows, query, identity, "membership", "items")
        except SQLAlchemyError:
            raise ServiceFault("storage_unavailable") from None

    def status(self, identity: AuthenticatedIdentity, content: bytes) -> dict[str, Any]:
        """Bind a fresh, bounded status response to the exact query and permitted IDs."""
        body = _body(content, "MembershipQuery")
        agents = [UUID(value) for value in body["agentIds"]]
        try:
            with self.store.pools.ordinary.begin() as connection:
                require_schema(connection, runtime=True)
                registered = self._authorize(connection, identity, "network:membership:verify")
                if registered.identity.kind == "agent":
                    state = connection.execute(
                        text("SELECT state FROM control.memberships WHERE agent_id=:agent"),
                        {"agent": registered.agent_id},
                    ).scalar_one_or_none()
                    if state != "approved" and agents != [registered.agent_id]:
                        raise ServiceFault("forbidden", 403)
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

    def publish_capability(
        self, identity: AuthenticatedIdentity, content: bytes
    ) -> CapabilityPublication:
        """Retain an immutable exact contract; publication never installs its code."""
        value = decode_body(content)
        validate_record("CapabilityPublication", value)
        try:
            # Close the preliminary authorization transaction before isolated validation.
            with self.store.pools.ordinary.begin() as connection:
                require_schema(connection, runtime=True)
                registered = self._authorize(connection, identity, "network:directory:publish")
                if value["contractRef"]["providerAgentId"] != str(registered.agent_id):
                    raise ServiceFault("invalid_request", 400)
            definition = CapabilityDefinition.from_publication(content)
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
            with self.store.pools.ordinary.begin() as connection:
                require_schema(connection, runtime=True)
                connection.execute(text("SELECT singleton FROM control.storage_usage FOR UPDATE"))
                self._authorize(connection, identity, "network:directory:publish")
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
                    return publication
                charge_publisher(connection, identity.principal_id, len(metadata), len(body))
                charge(connection, len(metadata), len(body))
                connection.execute(
                    text(
                        "INSERT INTO control.capabilities VALUES (:agent,:name,:version,:sha,:size)"
                    ),
                    {**parameters, "size": len(metadata)},
                )
                connection.execute(
                    text(
                        "INSERT INTO payload.capability_bodies VALUES "
                        "(:agent,:name,:version,:sha,CAST(:body AS jsonb),:size)"
                    ),
                    {**parameters, "body": body.decode(), "size": len(body)},
                )
            return publication
        except SQLAlchemyError:
            raise ServiceFault("storage_unavailable") from None

    def capability(
        self, identity: AuthenticatedIdentity, agent: UUID, name: str, version: str, sha256: str
    ) -> dict[str, Any]:
        """Fetch one exact approved provider contract; never choose another version/digest."""
        if not re.fullmatch(r"[0-9a-f]{64}", sha256):
            raise ServiceFault("not_found", 404)
        try:
            with self.store.pools.ordinary.begin() as connection:
                require_schema(connection, runtime=True)
                self._authorize(connection, identity, "network:directory:read")
                body = connection.execute(
                    text(
                        "SELECT c.body FROM payload.capability_bodies c JOIN control.memberships m "
                        "USING(agent_id) WHERE m.state='approved' AND c.agent_id=:agent "
                        "AND c.name=:name AND c.version=:version AND c.sha256=:sha"
                    ),
                    {"agent": agent, "name": name, "version": version, "sha": sha256},
                ).scalar_one_or_none()
                if body is None:
                    raise ServiceFault("not_found", 404)
                reference = {
                    "providerAgentId": str(agent),
                    "name": name,
                    "version": version,
                    "sha256": sha256,
                }
                if hashlib.sha256(rfc8785.dumps(body)).hexdigest() != sha256 or any(
                    body[field] != reference[field]
                    for field in ("providerAgentId", "name", "version")
                ):
                    raise ServiceFault("stored_contract_invalid")
                return {"contractRef": reference, "body": body}
        except SQLAlchemyError:
            raise ServiceFault("storage_unavailable") from None
