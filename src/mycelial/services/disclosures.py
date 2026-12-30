"""Authorise exact disclosures at each original authority and claim them online.

No peer-supplied origin, record or retained hash grants permission. Safe binding
metadata stays in control; purpose/context/request bodies remain in payload.
Claims serialize with owner consent, current policy and approval consumption.
"""

from __future__ import annotations

from collections.abc import Callable
from datetime import UTC, datetime, timedelta
from typing import Any, Final, cast
from uuid import UUID, uuid5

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
from mycelial.services.recovery_action_change_base import action_clock
from mycelial.services.recovery_disclosure_change_types import DisclosureActionChangePlan
from mycelial.services.recovery_disclosure_changes import (
    DisclosureActionCapture,
    disclosure_plan_clock,
)
from mycelial.services.recovery_first_bound import record_id
from mycelial.services.recovery_policy import activation_slot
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
_ACTION_FAMILY: Final = "disclosure_decisions"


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
        self.actions = DisclosureActionCapture(store, _ACTION_FAMILY)

    def _members(self, sender: str, recipient: str) -> tuple[MembershipPermit, ...]:
        if self.authority is None:
            raise ServiceFault("disclosure_authority_unavailable")
        local = UUID(self.store.settings.instance_id)
        # One fresh query for all participants. The permit holds only if each is approved.
        return (self.authority.verify(UUID(sender), UUID(recipient), local),)

    def _current(self, connection: Connection, permits: tuple[MembershipPermit, ...]) -> None:
        if self.authority is None:
            raise ServiceFault("disclosure_authority_unavailable")
        for permit in permits:
            self.authority.assert_current(connection, permit)

    @staticmethod
    def _control(connection: Connection, identifier: UUID) -> dict[str, Any]:
        row = (
            connection.execute(
                text(
                    "SELECT *,expires_at<=clock_timestamp() AS elapsed "
                    "FROM control.disclosure_decisions WHERE disclosure_id=:id"
                ),
                {"id": identifier},
            )
            .mappings()
            .one_or_none()
        )
        if row is None:
            raise ServiceFault("not_found", 404)
        return dict(row)

    def _load_request(self, connection: Connection, row: dict[str, Any]) -> dict[str, Any]:
        identifier = row["disclosure_id"]
        require_record(self.store, connection, "disclosure_decision", str(identifier))
        require_history(
            connection,
            row["created_at"],
            pinned=row["history_delete_by"],
            local_seconds=self.store.settings.history_retention_seconds,
            until=row["expires_at"],
            origin=row["origin_artifact_id"],
        )
        stored = connection.execute(
            text("SELECT request FROM payload.disclosure_decisions WHERE disclosure_id=:id"),
            {"id": identifier},
        ).scalar_one_or_none()
        if stored is None:
            raise ServiceFault("content_expired", 410)
        request = dict(stored)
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
        return {**row, "request": request}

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
        if "request" in row:
            self._record(row)
        connection.execute(
            text(
                "UPDATE control.disclosure_decisions SET state=:state,revision=:revision,"
                "expires_at=:expires_at,claim_id=:claim_id,claimed_at=:claimed_at,"
                "recovery_action_change_id=:recovery_action_change_id WHERE "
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
                    "recovery_action_change_id",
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

    @staticmethod
    def _local_policy_matches(connection: Connection, row: dict[str, Any]) -> bool:
        """Use local activation state only to detect mandatory revocation."""
        slot = activation_slot(connection, "policy")
        if slot is None or slot["revision"] != row["policy_revision"]:
            return False
        current = slot["record"]
        return bool(
            current["state"] == "active"
            and current["activationId"] == str(row["policy_activation_id"])
            and current["revision"] == row["policy_revision"]
            and current["definitionRef"] == row["policy_ref"]
        )

    @staticmethod
    def _local_origin_matches(connection: Connection, row: dict[str, Any]) -> bool:
        """Use origin control metadata only to detect mandatory revocation."""
        origin = connection.execute(
            text(
                "SELECT revision,control_retention_allowed FROM control.origin_contents "
                "WHERE artifact_id=:id"
            ),
            {"id": row["origin_artifact_id"]},
        ).one_or_none()
        return bool(
            origin is not None
            and origin.control_retention_allowed is True
            and origin.revision == row["origin_revision"]
        )

    def _advance(self, connection: Connection, row: dict[str, Any]) -> None:
        if row["state"] not in {"pending", "approved"}:
            return
        before = row.copy()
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
                # Matching local state alone cannot establish current authority.
                self.policy.current(connection, "policy")
                limits = self.policy.limits(connection)
                ends = row["created_at"] + timedelta(seconds=limits["completionSeconds"])
                if now >= ends:
                    row["state"] = "expired"
                else:
                    row["expires_at"] = min(row["expires_at"], ends)
                    if row["approval_id"] is not None:
                        self._approval_state(connection, row, limits)
        if (before["state"], before["expires_at"]) != (row["state"], row["expires_at"]):
            self._commit_advance(connection, before, row, now)

    def _commit_advance(
        self,
        connection: Connection,
        before: dict[str, Any],
        row: dict[str, Any],
        now: datetime,
    ) -> None:
        mandatory = row["state"] in {"revoked", "expired"}
        if not mandatory:
            self.actions.require(connection, before)
        row["revision"] += 1
        prepared = self.actions.prepare(
            connection,
            row,
            "disclosure_decision_closed" if mandatory else "disclosure_decision_advanced",
            now,
            before=before,
            mandatory=mandatory,
        )
        self._save(connection, row)
        self.actions.record(connection, prepared, row)

    def _restrict_local(self, connection: Connection, row: dict[str, Any]) -> bool:
        """Close a known local denial without loading or proving private history."""
        if row["state"] not in {"pending", "approved"}:
            return False
        before = row.copy()
        if row["elapsed"]:
            row["state"] = "expired"
        elif not (
            self._local_policy_matches(connection, row)
            and self._local_origin_matches(connection, row)
        ):
            row["state"] = "revoked"
        else:
            return False
        self._commit_advance(connection, before, row, datetime.now(UTC))
        return True

    def _refresh(
        self,
        identifier: UUID,
        authorize: Callable[[Connection], None],
        *,
        verify: Callable[[dict[str, Any]], None] | None = None,
    ) -> dict[str, Any]:
        """Retry only committed publication and recheck live authority before a response."""
        for _ in range(3):
            with self.store.pools.ordinary.begin() as connection:
                authorize(connection)
                row = self._control(connection, identifier)
                if verify is not None:
                    verify(row)
                if self._restrict_local(connection, row):
                    # Commit the restrictive write before private proof can fail.
                    continue
                expired = row["elapsed"]
                if not expired:
                    row = self._load_request(connection, row)
                try:
                    if not expired:
                        self._advance(connection, row)
                    self.actions.require(connection, row)
                except ServiceFault as error:
                    marker = row["recovery_action_change_id"]
                    if error.code != "journal_capture_pending" or marker is None:
                        raise
                else:
                    if not expired:
                        return row
                    marker = None
            if marker is None:
                raise ServiceFault("content_expired", 410)
            self.actions.publish(marker)
        raise ServiceFault("journal_capture_pending")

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
        actual = self._request(identity, content, identifier)
        publish_records(
            self.store,
            (RecordAdmission("disclosure_decision", str(actual), disclosure_digest(request)),),
        )
        with self.store.pools.ordinary.begin() as connection:
            authorize(connection)
            approval_id = connection.execute(
                text(
                    "SELECT approval_id FROM control.disclosure_decisions WHERE disclosure_id=:id"
                ),
                {"id": actual},
            ).scalar_one()
        if approval_id is not None:
            self.approvals.publish(approval_id)
        return self._record(self._refresh(actual, authorize))

    def _request(self, identity: AuthenticatedIdentity, content: bytes, identifier: UUID) -> UUID:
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
                    return UUID(str(existing["disclosure_id"]))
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
                    "approval_id": UUID(
                        bytes=uuid5(identifier, "disclosure-approval").bytes, version=4
                    )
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
                    "recovery_action_change_id": None,
                }
                bind_quota_owner(
                    connection, uuid5(identifier, "disclosure-decision"), disclosure_digest(request)
                )
                prepared = self.actions.prepare(
                    connection, row, "disclosure_decision_proposed", now
                )
                if prepared is not None:
                    plan = cast(DisclosureActionChangePlan, prepared.plan)
                    created = disclosure_plan_clock(prepared)
                    expires = action_clock(plan.expiresAt)
                    current_limit = created + timedelta(
                        seconds=self.policy.limits(connection)["completionSeconds"]
                    )
                    if (
                        created > now
                        or expires > min(ends, current_limit)
                        or datetime.now(UTC) >= expires
                    ):
                        raise ServiceFault("disclosure_unavailable", 403)
                    row.update(created_at=created, expires_at=expires, authority_ends_at=expires)
                row["history_delete_by"] = pin_history(
                    connection, row["created_at"], self.store.settings.history_retention_seconds
                )
                first_until = complete_record(
                    self.store,
                    connection,
                    "disclosure_decision",
                    str(identifier),
                    rfc8785.dumps(request),
                    {"originRevision": source.revision, "policyRevision": snapshot.revision},
                    until=min(row["expires_at"], row["history_delete_by"]),
                )
                if first_until is not None:
                    row["history_delete_by"] = min(row["history_delete_by"], first_until)
                self._record(row)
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
                        "authority_ends_at,claimed_at,history_delete_by,recovery_action_change_id) "
                        "VALUES "
                        "(:disclosure_id,:sender_id,:recipient_id,:action_id,:transfer_id,"
                        ":origin_artifact_id,"
                        ":request_sha256,:origin_revision,:policy_activation_id,:policy_revision,"
                        "CAST(:policy_ref AS jsonb),"
                        ":approval_id,:claim_id,:state,:revision,:created_at,:expires_at,"
                        ":authority_ends_at,:claimed_at,:history_delete_by,:recovery_action_change_id)"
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
                self.actions.record(connection, prepared, row)
                return identifier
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

            def authorize(connection: Connection) -> None:
                agent = require_peer(self.store, connection, identity, "peer:disclosure:read")
                if str(agent) not in {sender, recipient}:
                    raise ServiceFault("not_found", 404)
                self._current(connection, permits)

            return self._record(self._refresh(identifier, authorize))
        except SQLAlchemyError:
            raise ServiceFault("storage_unavailable") from None

    def claim(self, identity: AuthenticatedIdentity, content: bytes) -> dict[str, Any]:
        """Publish the addressed recipient's single claim with its exact spent approval."""
        body = decode_body(content)
        validate_record("DisclosureClaim", body)
        identifier = UUID(body["disclosureId"])
        try:
            sender, recipient = self._participants(
                identity, identifier, "peer:disclosure:claim", claim=True
            )
            permits = self._members(sender, recipient)

            def authorize(connection: Connection) -> None:
                require_peer(
                    self.store, connection, identity, "peer:disclosure:claim", agent=recipient
                )
                self._current(connection, permits)

            def verify(row: dict[str, Any]) -> None:
                if (
                    row["request_sha256"] != body["requestSha256"]
                    or str(row["transfer_id"]) != body["transferId"]
                ):
                    raise ServiceFault("conflict", 409)

            prior = self._refresh(identifier, authorize, verify=verify)
            if prior["state"] != "approved":
                raise ServiceFault("disclosure_unavailable", 403)
            if prior["claim_id"] is not None:
                return self._record(prior)

            with self.store.pools.ordinary.begin() as connection:
                authorize(connection)
                row = self._control(connection, identifier)
                verify(row)
                if not self._restrict_local(connection, row) and (
                    row["revision"] == prior["revision"] and row["claim_id"] is None
                ):
                    self._claim_current(connection, self._load_request(connection, row))
            current = self._refresh(identifier, authorize, verify=verify)
            if current["state"] != "approved" or current["claim_id"] is None:
                raise ServiceFault("disclosure_unavailable", 403)
            return self._record(current)
        except SQLAlchemyError:
            raise ServiceFault("storage_unavailable") from None

    def _claim_current(self, connection: Connection, row: dict[str, Any]) -> None:
        """Recheck original authority under lock and commit consumption and claim together."""
        before = row.copy()
        self._advance(connection, row)
        if row["state"] != "approved" or row["revision"] != before["revision"]:
            return
        self.actions.require(connection, row)
        now = datetime.now(UTC)
        if now >= row["expires_at"]:
            return
        claim = UUID(bytes=uuid5(row["disclosure_id"], "disclosure-claim").bytes, version=4)
        approval = row["approval_id"]
        consumption = None
        approval_seconds = self.policy.limits(connection)["approvalSeconds"]
        if approval is not None and self.actions.active(connection):
            consumption = self.approvals.consumption_plan(
                connection,
                approval,
                self._approval_binding(row),
                approval_seconds=approval_seconds,
            )
            row["expires_at"] = min(row["expires_at"], action_clock(consumption.expiresAt))
        row.update(claim_id=claim, claimed_at=now, revision=row["revision"] + 1)
        prepared = self.actions.prepare(
            connection,
            row,
            "disclosure_decision_claimed",
            now,
            before=before,
            approval=consumption,
        )
        if prepared is not None:
            row["claimed_at"] = disclosure_plan_clock(prepared)
        if datetime.now(UTC) >= row["expires_at"]:
            raise ServiceFault("disclosure_unavailable", 403)
        observed = None
        if approval is not None:
            expiry = self.approvals.consume(
                connection,
                approval,
                self._approval_binding(row),
                claim,
                approval_seconds=approval_seconds,
            )
            row["expires_at"] = min(row["expires_at"], expiry)
            if consumption is not None:
                observed = self.approvals.observe_consumption(connection, consumption, claim)
        self._save(connection, row)
        self.actions.record(connection, prepared, row, observed)
