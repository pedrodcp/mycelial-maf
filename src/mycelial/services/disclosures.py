"""Authorise exact disclosures at each original authority and claim them online.

No peer-supplied origin, record or retained hash grants permission. Safe binding
metadata stays in control; purpose/context/request bodies remain in payload.
Claims serialize with owner consent, current policy and approval consumption.
"""

from __future__ import annotations

from datetime import UTC, datetime, timedelta
from typing import Any
from uuid import UUID, uuid4, uuid5

import rfc8785
from sqlalchemy import Connection, text
from sqlalchemy.exc import SQLAlchemyError

from mycelial.disclosure import disclosure_digest, validate_disclosure
from mycelial.identity.models import AuthenticatedIdentity
from mycelial.services.approvals import ApprovalStore
from mycelial.services.authority import LiveAuthority, MembershipPermit
from mycelial.services.contracts import validate_record
from mycelial.services.history_retention import pin_history, require_history
from mycelial.services.origins import OriginStore
from mycelial.services.peer_access import require_peer
from mycelial.services.policy import PolicyStore
from mycelial.services.recovery_first_bound import record_id
from mycelial.services.recovery_quota_accounting import bind_quota_owner
from mycelial.services.recovery_records import (
    RecordAdmission,
    complete_record,
    prepare_records,
    publish_records,
    require_record,
)
from mycelial.services.settings import ServiceFault
from mycelial.services.store import ControlStore, charge
from mycelial.services.wire import decode_body

DISCLOSURE_CONTROL_BYTES = 4096
DISCLOSURE_REQUEST_BYTES = 8192


def _timestamp(value: datetime) -> str:
    return value.astimezone(UTC).isoformat().replace("+00:00", "Z")


class DisclosureStore:
    """Own one original authority's exact decisions; records are not reusable permits."""

    def __init__(self, store: ControlStore, authority: LiveAuthority | None) -> None:
        """Use only installed network trust and the owner's durable origin registry."""
        self.store, self.authority = store, authority
        self.origins = OriginStore(store)
        self.policy = PolicyStore(store)
        self.approvals = ApprovalStore(store)

    def _members(self, sender: str, recipient: str) -> tuple[MembershipPermit, MembershipPermit]:
        if self.authority is None:
            raise ServiceFault("disclosure_authority_unavailable")
        local = UUID(self.store.settings.instance_id)
        return self.authority.verify(UUID(sender), local), self.authority.verify(
            UUID(recipient), local
        )

    def _current(
        self, connection: Connection, permits: tuple[MembershipPermit, MembershipPermit]
    ) -> None:
        if self.authority is None:
            raise ServiceFault("disclosure_authority_unavailable")
        for permit in permits:
            self.authority.assert_current(connection, permit)

    def _load(self, connection: Connection, identifier: UUID) -> dict[str, Any]:
        row = (
            connection.execute(
                text(
                    "SELECT d.*,p.request FROM control.disclosure_decisions d LEFT JOIN "
                    "payload.disclosure_decisions p USING(disclosure_id) WHERE d.disclosure_id=:id"
                ),
                {"id": identifier},
            )
            .mappings()
            .one_or_none()
        )
        if row is None:
            raise ServiceFault("not_found", 404)
        require_record(self.store, connection, "disclosure_decision", str(identifier))
        require_history(
            connection,
            row["created_at"],
            pinned=row["history_delete_by"],
            local_seconds=self.store.settings.history_retention_seconds,
            until=row["expires_at"],
            origin=row["origin_artifact_id"],
        )
        if row["request"] is None:
            raise ServiceFault("content_expired", 410)
        result = dict(row)
        request = dict(result["request"])
        validate_record("DisclosureRequest", request)
        if (
            disclosure_digest(request) != row["request_sha256"]
            or request["senderAgentId"] != str(row["sender_id"])
            or request["recipientAgentId"] != str(row["recipient_id"])
            or request["actionId"] != str(row["action_id"])
            or request["transferId"] != str(row["transfer_id"])
            or request["originRef"]["authorityAgentId"] != self.store.settings.instance_id
            or request["originRef"]["originalOwnerId"] != self.store.settings.owner_id
            or request["originRef"]["artifactId"] != str(row["origin_artifact_id"])
        ):
            raise ServiceFault("disclosure_unavailable")
        result["request"] = request
        return result

    @staticmethod
    def _record(row: dict[str, Any]) -> dict[str, Any]:
        record: dict[str, Any] = {
            "disclosureId": str(row["disclosure_id"]),
            "request": row["request"],
            "requestSha256": row["request_sha256"],
            "state": row["state"],
            "revision": row["revision"],
            "createdAt": _timestamp(row["created_at"]),
            "expiresAt": _timestamp(row["expires_at"]),
            "policyRef": row["policy_ref"],
            "claimState": "unclaimed" if row["claim_id"] is None else "claimed",
        }
        if row["claim_id"] is not None:
            record.update(
                claimedByAgentId=str(row["recipient_id"]), claimedAt=_timestamp(row["claimed_at"])
            )
        return validate_disclosure(record)

    def _save(self, connection: Connection, row: dict[str, Any]) -> None:
        self._record(row)
        connection.execute(
            text(
                "UPDATE control.disclosure_decisions SET state=:state,revision=:revision,"
                "expires_at=:expires_at,claim_id=:claim_id,claimed_at=:claimed_at WHERE "
                "disclosure_id=:disclosure_id"
            ),
            {
                key: row[key]
                for key in (
                    "state",
                    "revision",
                    "expires_at",
                    "claim_id",
                    "claimed_at",
                    "disclosure_id",
                )
            },
        )

    def _approval_binding(self, row: dict[str, Any]) -> dict[str, Any]:
        request = row["request"]
        return {
            "ownerId": self.store.settings.owner_id,
            "agentId": self.store.settings.instance_id,
            "actionId": str(row["action_id"]),
            "context": request["context"],
            "recipientRef": f"disclosure:{row['disclosure_id']}:{row['recipient_id']}",
            "operationKind": "share.input",
            "parametersSha256": row["request_sha256"],
            "dataSha256": request["dataSha256"],
            "policyRef": row["policy_ref"],
            "authorityEndsAt": _timestamp(row["authority_ends_at"]),
        }

    def _approval_state(
        self, connection: Connection, row: dict[str, Any], limits: dict[str, Any]
    ) -> None:
        approval = self.approvals.inspect(connection, row["approval_id"])
        if approval["binding"] != self._approval_binding(row):
            raise ServiceFault("approval_unavailable", 403)
        state = approval["state"]
        if row["claim_id"] is not None and state != "consumed":
            # Restored/missing consumption evidence cannot make an old claimed
            # disclosure usable again, even if an owner grants the stale row.
            row["state"] = "revoked"
            return
        if state in {"revoked", "expired"}:
            row["state"] = state
        elif state == "pending":
            row["state"] = "pending"
        else:
            ends = min(
                datetime.fromisoformat(approval["expiresAt"]),
                datetime.fromisoformat(approval["grantedAt"])
                + timedelta(seconds=limits["approvalSeconds"]),
            )
            if datetime.now(UTC) >= ends:
                # Preserve historically valid claim timestamps. Current terminal
                # state withdraws authority even if a tightened limit ends sooner.
                row["state"] = "expired"
            elif state == "consumed" and row["claim_id"] is None:
                row["state"] = "revoked"
            else:
                row["state"] = "approved"
                row["expires_at"] = min(row["expires_at"], ends)
                if state == "consumed":
                    self.approvals.assert_consumed(
                        connection,
                        row["approval_id"],
                        self._approval_binding(row),
                        row["claim_id"],
                        approval_seconds=limits["approvalSeconds"],
                    )

    def _advance(self, connection: Connection, row: dict[str, Any]) -> None:
        if row["state"] not in {"pending", "approved"}:
            return
        before = row["state"], row["expires_at"]
        now = datetime.now(UTC)
        if now >= row["expires_at"]:
            row["state"] = "expired"
        else:
            source = self.origins.describe(connection, row["origin_artifact_id"])
            if (
                not source.control_retention_allowed
                or source.revision != row["origin_revision"]
                or source.origin_ref != row["request"]["originRef"]
            ):
                row["state"] = "revoked"
            else:
                try:
                    current, _ = self.policy.current(connection, "policy")
                except ServiceFault as error:
                    if error.code != "policy_unavailable":
                        raise
                    row["state"] = "revoked"
                else:
                    if (
                        current["activationId"] != str(row["policy_activation_id"])
                        or current["revision"] != row["policy_revision"]
                        or current["definitionRef"] != row["policy_ref"]
                    ):
                        row["state"] = "revoked"
                    else:
                        limits = self.policy.limits(connection)
                        ends = row["created_at"] + timedelta(seconds=limits["completionSeconds"])
                        if now >= ends:
                            row["state"] = "expired"
                        else:
                            row["expires_at"] = min(row["expires_at"], ends)
                            if row["approval_id"] is not None:
                                self._approval_state(connection, row, limits)
        if before != (row["state"], row["expires_at"]):
            row["revision"] += 1
            self._save(connection, row)

    def request(self, identity: AuthenticatedIdentity, content: bytes) -> dict[str, Any]:
        """Reserve the original authority's decision history before its owning SQL."""
        request = decode_body(content)
        validate_record("DisclosureRequest", request)
        if len(rfc8785.dumps(request)) > DISCLOSURE_REQUEST_BYTES:
            raise ServiceFault("payload_too_large", 413)
        origin = request["originRef"]
        if (
            origin["authorityAgentId"] != self.store.settings.instance_id
            or origin["originalOwnerId"] != self.store.settings.owner_id
        ):
            raise ServiceFault("forbidden", 403)
        permits = self._members(request["senderAgentId"], request["recipientAgentId"])
        identifier = record_id(
            "disclosure_decision",
            self.store.settings.instance_id,
            [request["senderAgentId"], request["actionId"], origin["artifactId"]],
        )

        def authorize(connection: Connection) -> None:
            require_peer(
                self.store,
                connection,
                identity,
                "peer:disclosure:request",
                agent=request["senderAgentId"],
            )
            self._current(connection, permits)
            self.policy.require_inline_input(connection, request["purpose"])
            source = self.origins.describe(connection, UUID(origin["artifactId"]))
            if source.origin_ref != origin or not source.control_retention_allowed:
                raise ServiceFault("retention_not_authorised", 403)

        with self.store.pools.ordinary.begin() as connection:
            authorize(connection)
            prior = connection.execute(
                text(
                    "SELECT disclosure_id FROM control.disclosure_decisions "
                    "WHERE sender_id=:sender "
                    "AND action_id=:action AND origin_artifact_id=:origin"
                ),
                {
                    "sender": UUID(request["senderAgentId"]),
                    "action": UUID(request["actionId"]),
                    "origin": UUID(origin["artifactId"]),
                },
            ).scalar_one_or_none()
            if prior is not None:
                identifier = prior
        records = (
            RecordAdmission(
                "disclosure_decision",
                str(identifier),
                disclosure_digest(request),
                DISCLOSURE_REQUEST_BYTES,
                tuple(
                    datetime.fromisoformat(request[field]) for field in ("deleteBy", "completeBy")
                ),
            ),
        )
        prepare_records(self.store, records, authorize)
        result = self._request(identity, content, identifier)
        actual = UUID(result["disclosureId"])
        publish_records(
            self.store,
            (RecordAdmission("disclosure_decision", str(actual), disclosure_digest(request)),),
        )
        with self.store.pools.ordinary.begin() as connection:
            authorize(connection)
            return self._record(self._load(connection, actual))

    def _request(
        self, identity: AuthenticatedIdentity, content: bytes, identifier: UUID
    ) -> dict[str, Any]:
        """Bind the authenticated sender, exact original identity and one broker action."""
        request = decode_body(content)
        validate_record("DisclosureRequest", request)
        if len(rfc8785.dumps(request)) > DISCLOSURE_REQUEST_BYTES:
            raise ServiceFault("payload_too_large", 413)
        origin = request["originRef"]
        if (
            origin["authorityAgentId"] != self.store.settings.instance_id
            or origin["originalOwnerId"] != self.store.settings.owner_id
        ):
            raise ServiceFault("forbidden", 403)
        permits = self._members(request["senderAgentId"], request["recipientAgentId"])
        try:
            with self.store.pools.ordinary.begin() as connection:
                require_peer(
                    self.store,
                    connection,
                    identity,
                    "peer:disclosure:request",
                    agent=request["senderAgentId"],
                )
                self._current(connection, permits)
                self.policy.require_inline_input(connection, request["purpose"])
                digest = disclosure_digest(request)
                existing = (
                    connection.execute(
                        text(
                            "SELECT disclosure_id,request_sha256 FROM control.disclosure_decisions "
                            "WHERE sender_id=:sender AND action_id=:action AND "
                            "origin_artifact_id=:origin"
                        ),
                        {
                            "sender": UUID(request["senderAgentId"]),
                            "action": UUID(request["actionId"]),
                            "origin": UUID(origin["artifactId"]),
                        },
                    )
                    .mappings()
                    .one_or_none()
                )
                if existing is not None:
                    if existing["request_sha256"] != digest:
                        raise ServiceFault("conflict", 409)
                    retained = self._load(connection, existing["disclosure_id"])
                    self._advance(connection, retained)
                    return self._record(retained)
                source = self.origins.describe(connection, UUID(origin["artifactId"]))
                if source.origin_ref != origin or not source.control_retention_allowed:
                    raise ServiceFault("retention_not_authorised", 403)
                now = datetime.now(UTC)
                ends = min(
                    datetime.fromisoformat(request[field]) for field in ("deleteBy", "completeBy")
                )
                if datetime.fromisoformat(request["deleteBy"]) > datetime.fromisoformat(
                    source.retention["deleteBy"]
                ):
                    raise ServiceFault("retention_not_authorised", 403)
                if request["context"]["kind"] == "task":
                    ends = min(ends, datetime.fromisoformat(request["context"]["completeBy"]))
                ends = min(
                    ends,
                    now + timedelta(seconds=self.policy.limits(connection)["completionSeconds"]),
                )
                if now >= ends:
                    raise ServiceFault("content_expired", 410)
                facts = {
                    "/data/classification": source.retention["classification"],
                    "/identity/ownerId": self.store.settings.owner_id,
                    "/identity/agentId": self.store.settings.instance_id,
                    "/recipient/agentId": request["recipientAgentId"],
                    "/context/completeBy": _timestamp(ends),
                }
                snapshot = self.policy.decide(connection, "share.input", facts)
                current, _ = self.policy.current(connection, "policy")
                row: dict[str, Any] = {
                    "disclosure_id": identifier,
                    "sender_id": UUID(request["senderAgentId"]),
                    "recipient_id": UUID(request["recipientAgentId"]),
                    "action_id": UUID(request["actionId"]),
                    "transfer_id": UUID(request["transferId"]),
                    "origin_artifact_id": UUID(origin["artifactId"]),
                    "request_sha256": digest,
                    "origin_revision": source.revision,
                    "policy_activation_id": snapshot.activation_id,
                    "policy_revision": snapshot.revision,
                    "policy_ref": current["definitionRef"],
                    "approval_id": uuid4()
                    if snapshot.decision.effect == "require_approval"
                    else None,
                    "claim_id": None,
                    "state": {"allow": "approved", "require_approval": "pending", "deny": "denied"}[
                        snapshot.decision.effect
                    ],
                    "revision": 1,
                    "created_at": now,
                    "expires_at": ends,
                    "authority_ends_at": ends,
                    "claimed_at": None,
                    "request": request,
                    "history_delete_by": pin_history(
                        connection, now, self.store.settings.history_retention_seconds
                    ),
                }
                first_until = complete_record(
                    self.store,
                    connection,
                    "disclosure_decision",
                    str(identifier),
                    rfc8785.dumps(request),
                    {"originRevision": source.revision, "policyRevision": snapshot.revision},
                    until=min(ends, row["history_delete_by"]),
                )
                if first_until is not None:
                    row["history_delete_by"] = min(row["history_delete_by"], first_until)
                self._record(row)
                bind_quota_owner(
                    connection, uuid5(identifier, "disclosure-decision"), disclosure_digest(request)
                )
                if row["approval_id"] is not None:
                    self.approvals.propose(
                        connection, row["approval_id"], self._approval_binding(row), snapshot
                    )
                charge(connection, DISCLOSURE_CONTROL_BYTES, len(rfc8785.dumps(request)))
                connection.execute(
                    text(
                        "INSERT INTO control.disclosure_decisions(disclosure_id,sender_id,"
                        "recipient_id,action_id,transfer_id,origin_artifact_id,request_sha256,"
                        "origin_revision,policy_activation_id,policy_revision,policy_ref,"
                        "approval_id,claim_id,state,revision,created_at,expires_at,"
                        "authority_ends_at,claimed_at,history_delete_by) VALUES "
                        "(:disclosure_id,:sender_id,:recipient_id,:action_id,:transfer_id,"
                        ":origin_artifact_id,"
                        ":request_sha256,:origin_revision,:policy_activation_id,:policy_revision,"
                        "CAST(:policy_ref AS jsonb),"
                        ":approval_id,:claim_id,:state,:revision,:created_at,:expires_at,"
                        ":authority_ends_at,:claimed_at,:history_delete_by)"
                    ),
                    {**row, "policy_ref": rfc8785.dumps(row["policy_ref"]).decode()},
                )
                connection.execute(
                    text(
                        "INSERT INTO payload.disclosure_decisions VALUES (:id,CAST(:request AS "
                        "jsonb))"
                    ),
                    {"id": row["disclosure_id"], "request": rfc8785.dumps(request).decode()},
                )
                return self._record(row)
        except SQLAlchemyError:
            raise ServiceFault("storage_unavailable") from None

    def _participants(
        self, identity: AuthenticatedIdentity, identifier: UUID, scope: str, *, claim: bool = False
    ) -> tuple[str, str]:
        with self.store.pools.ordinary.begin() as connection:
            agent = require_peer(self.store, connection, identity, scope)
            row = (
                connection.execute(
                    text(
                        "SELECT sender_id,recipient_id FROM control.disclosure_decisions WHERE "
                        "disclosure_id=:id"
                    ),
                    {"id": identifier},
                )
                .mappings()
                .one_or_none()
            )
            if row is None or agent not in {row["sender_id"], row["recipient_id"]}:
                raise ServiceFault("not_found", 404)
            if claim and agent != row["recipient_id"]:
                raise ServiceFault("forbidden", 403)
            return str(row["sender_id"]), str(row["recipient_id"])

    def read(self, identity: AuthenticatedIdentity, identifier: UUID) -> dict[str, Any]:
        """Return current retained state to a bound participant; no lifetime is refreshed."""
        try:
            sender, recipient = self._participants(identity, identifier, "peer:disclosure:read")
            permits = self._members(sender, recipient)
            with self.store.pools.ordinary.begin() as connection:
                agent = require_peer(self.store, connection, identity, "peer:disclosure:read")
                if str(agent) not in {sender, recipient}:
                    raise ServiceFault("not_found", 404)
                self._current(connection, permits)
                row = self._load(connection, identifier)
                self._advance(connection, row)
                return self._record(row)
        except SQLAlchemyError:
            raise ServiceFault("storage_unavailable") from None

    def claim(self, identity: AuthenticatedIdentity, content: bytes) -> dict[str, Any]:
        """Persist the addressed recipient's exact single claim before acknowledging it."""
        body = decode_body(content)
        validate_record("DisclosureClaim", body)
        identifier = UUID(body["disclosureId"])
        try:
            sender, recipient = self._participants(
                identity, identifier, "peer:disclosure:claim", claim=True
            )
            permits = self._members(sender, recipient)
            with self.store.pools.ordinary.begin() as connection:
                require_peer(
                    self.store, connection, identity, "peer:disclosure:claim", agent=recipient
                )
                self._current(connection, permits)
                row = self._load(connection, identifier)
                if (
                    row["request_sha256"] != body["requestSha256"]
                    or str(row["transfer_id"]) != body["transferId"]
                ):
                    raise ServiceFault("conflict", 409)
                self._advance(connection, row)
                if row["state"] != "approved":
                    raise ServiceFault("disclosure_unavailable", 403)
                if row["claim_id"] is None:
                    claim = uuid4()
                    if row["approval_id"] is not None:
                        expiry = self.approvals.consume(
                            connection,
                            row["approval_id"],
                            self._approval_binding(row),
                            claim,
                            approval_seconds=self.policy.limits(connection)["approvalSeconds"],
                        )
                        row["expires_at"] = min(row["expires_at"], expiry)
                    row.update(
                        claim_id=claim, claimed_at=datetime.now(UTC), revision=row["revision"] + 1
                    )
                    self._save(connection, row)
                return self._record(row)
        except SQLAlchemyError:
            raise ServiceFault("storage_unavailable") from None
