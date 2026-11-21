"""Authorise each network configuration copy at its original owner authority.

Network services remain distinct recipients. Registration, a retained response and
an advertised contract digest grant no permission to publish or create a backup.
Every invocation checks live source membership, current principal registration,
the immutable source clock and the owner's current policy under the authority lock.
Only safe references and exact decision metadata are retained here.
"""

from __future__ import annotations

import hashlib
from datetime import UTC, datetime, timedelta
from typing import Any
from uuid import UUID, uuid5

import rfc8785
from sqlalchemy import Connection, text
from sqlalchemy.exc import SQLAlchemyError

from mycelial.identity.models import AuthenticatedIdentity
from mycelial.policy import verify_definition
from mycelial.services.approvals import ApprovalStore
from mycelial.services.authority import LiveAuthority
from mycelial.services.configuration_retention import ConfigurationRetention
from mycelial.services.contracts import validate_record
from mycelial.services.database import require_schema
from mycelial.services.history_retention import pin_history, require_history
from mycelial.services.policy import PolicySnapshot, PolicyStore
from mycelial.services.recovery_action_change_base import action_change_id
from mycelial.services.recovery_action_changes import ActionChanges, PreparedActionChange
from mycelial.services.recovery_approval_change_types import ConfigurationApprovalClaimPlan
from mycelial.services.recovery_first_bound import record_id
from mycelial.services.recovery_quota_accounting import bind_quota_owner
from mycelial.services.settings import ServiceFault
from mycelial.services.store import ControlStore, charge
from mycelial.services.wire import decode_body

CLAIM_CONTROL_BYTES = 8192


def _timestamp(value: datetime) -> str:
    return value.astimezone(UTC).isoformat().replace("+00:00", "Z")


class ConfigurationClaimStore:
    """Own online, exact copy decisions without releasing source configuration bodies."""

    def __init__(self, store: ControlStore, authority: LiveAuthority | None) -> None:
        """Use only installed live network authority and existing owner policy mechanisms."""
        self.store, self.authority = store, authority
        self.policy, self.approvals = PolicyStore(store), ApprovalStore(store)
        self._retention = ConfigurationRetention(store)
        self.actions = ActionChanges(store)

    def _recipient(
        self,
        connection: Connection,
        identity: AuthenticatedIdentity,
        network: str,
        *,
        operation: str | None = None,
    ) -> None:
        """Bind the registered network recipient independently of request assertions."""
        if (
            network != self.store.settings.network_id
            or str(identity.receiver_id) != self.store.settings.instance_id
            or self.store.settings.kind != "agent"
        ):
            raise ServiceFault("forbidden", 403)
        registered = (
            connection.execute(
                text(
                    "SELECT EXISTS(SELECT 1 FROM control.membership_publishers m "
                    "WHERE m.network_id=:network AND m.principal_id=p.principal_id) "
                    "AS publisher,EXISTS(SELECT 1 FROM control.configuration_recipients r "
                    "WHERE r.network_id=:network AND r.principal_id=p.principal_id "
                    "AND r.issuer=p.issuer AND r.subject=p.subject AND r.client_id=p.client_id "
                    "AND r.purpose='backup' AND p.owner_id IS NULL AND p.agent_id IS NULL "
                    "AND p.scopes=ARRAY['network:configuration:claim']::text[]) AS backup "
                    "FROM control.principals p WHERE p.principal_id=:principal "
                    "AND p.enabled AND p.kind='network_service' AND p.network_id=:network "
                    "AND 'network:configuration:claim'=ANY(p.scopes)"
                ),
                {"network": UUID(network), "principal": identity.principal_id},
            )
            .mappings()
            .one_or_none()
        )
        if registered is None or not (registered["publisher"] or registered["backup"]):
            raise ServiceFault("forbidden", 403)
        # Purpose comes only from protected owner registration. A policy allow
        # cannot turn the directory publisher into an independently keyed backup
        # recipient, or give that narrow backup identity publication authority.
        if operation == "configuration.publish" and not registered["publisher"]:
            raise ServiceFault("forbidden", 403)
        if operation == "configuration.backup" and (
            not registered["backup"] or registered["publisher"]
        ):
            raise ServiceFault("forbidden", 403)
        self.store.assert_identity_current(connection, identity)

    def _source(self, connection: Connection, reference: dict[str, str]) -> dict[str, Any]:
        """Check canonical identity and original clocks before deriving any copy permission."""
        row = (
            connection.execute(
                text(
                    "SELECT d.body_id,d.kind,r.collected_at,r.original_delete_by,b.registration "
                    "FROM control.definitions d LEFT JOIN control.configuration_retention r "
                    "USING(body_id) LEFT JOIN payload.definition_bodies b USING(body_id) "
                    "WHERE d.name=:name AND d.version=:version AND d.sha256=:sha256"
                ),
                reference,
            )
            .mappings()
            .one_or_none()
        )
        if row is None:
            raise ServiceFault("definition_unavailable", 404)
        until = self._retention.require(connection, row["body_id"])
        if row["kind"] != "capability" or row["registration"] is None:
            raise ServiceFault("configuration_unavailable", 403)
        registration = verify_definition(dict(row["registration"]), reference)
        if (
            registration["kind"] != "capability"
            or registration["body"]["providerAgentId"] != self.store.settings.instance_id
        ):
            raise ServiceFault("configuration_unavailable", 403)
        return {**dict(row), "delete_by": until}

    def retention(self, identity: AuthenticatedIdentity, content: bytes) -> dict[str, Any]:
        """Read authenticated deletion metadata without granting or refreshing copy authority.

        This cleanup path remains available after payload removal, policy expiry or
        loss of online membership. It still requires the exact currently registered
        network-service recipient and fresh authenticated identity. Unknown legacy
        clocks remain explicitly unknown; no receiver-local time replaces them.
        """
        request = decode_body(content)
        validate_record("ConfigurationRetentionRequest", request)
        if len(rfc8785.dumps(request)) > 4096:
            raise ServiceFault("payload_too_large", 413)
        try:
            with self.store.pools.control.begin() as connection:
                require_schema(connection, runtime=True)
                self.store.check_clock(connection)
                connection.execute(text("SELECT singleton FROM control.storage_usage FOR UPDATE"))
                self._recipient(connection, identity, request["networkId"])
                row = (
                    connection.execute(
                        text(
                            "SELECT d.kind,r.collected_at,r.original_delete_by,"
                            "r.effective_delete_by,p.configuration_seconds,"
                            "EXISTS(SELECT 1 FROM control.retention_quarantine q WHERE "
                            "q.kind='configuration_body' AND q.record_key=d.body_id::text) "
                            "AS quarantined FROM control.definitions d "
                            "LEFT JOIN control.configuration_retention r USING(body_id) "
                            "CROSS JOIN control.retention_policy p WHERE p.singleton "
                            "AND d.name=:name AND d.version=:version AND d.sha256=:sha256"
                        ),
                        request["configurationRef"],
                    )
                    .mappings()
                    .one_or_none()
                )
                if row is None:
                    raise ServiceFault("definition_unavailable", 404)
                if row["kind"] != "capability":
                    raise ServiceFault("configuration_unavailable", 403)
                record: dict[str, Any] = {
                    **request,
                    "authorityAgentId": self.store.settings.instance_id,
                    "originalOwnerId": self.store.settings.owner_id,
                    "recipientPrincipalId": str(identity.principal_id),
                    "originalCollectedAt": None,
                    "originalDeleteBy": None,
                    "deleteBy": None,
                    "state": "quarantined",
                }
                if all(
                    row[key] is not None
                    for key in ("collected_at", "original_delete_by", "effective_delete_by")
                ):
                    until = min(row["original_delete_by"], row["effective_delete_by"])
                    operator = row["configuration_seconds"]
                    if operator is not None:
                        until = min(until, row["collected_at"] + timedelta(seconds=operator))
                    local = self.store.settings.configuration_retention_seconds
                    if row["quarantined"]:
                        state = "quarantined"
                    elif operator is None or local is None:
                        state = "unconfigured"
                    elif local < operator:
                        state = "policy_sync_required"
                    elif datetime.now(UTC) >= until:
                        state = "expired"
                    else:
                        state = "active"
                    record.update(
                        originalCollectedAt=_timestamp(row["collected_at"]),
                        originalDeleteBy=_timestamp(row["original_delete_by"]),
                        deleteBy=_timestamp(until),
                        state=state,
                    )
                validate_record("ConfigurationRetentionRecord", record)
                self.store.assert_identity_current(connection, identity)
                return record
        except SQLAlchemyError:
            raise ServiceFault("storage_unavailable") from None

    def _binding(self, row: dict[str, Any]) -> dict[str, Any]:
        record: dict[str, Any] = row["record"]
        return {
            "ownerId": self.store.settings.owner_id,
            "agentId": self.store.settings.instance_id,
            "actionId": record["actionId"],
            "context": {
                "kind": "configuration",
                "authorityAgentId": self.store.settings.instance_id,
                "networkId": record["networkId"],
                "configurationRef": record["configurationRef"],
                **({"backupId": record["backupId"]} if "backupId" in record else {}),
            },
            "recipientRef": "network:" + record["networkId"],
            "operationKind": record["operation"],
            "parametersSha256": row["request_sha256"],
            "dataSha256": record["configurationRef"]["sha256"],
            "policyRef": row["policy_ref"],
            "authorityEndsAt": _timestamp(row["authority_ends_at"]),
        }

    def _save(self, connection: Connection, row: dict[str, Any]) -> dict[str, Any]:
        record: dict[str, Any] = row["record"]
        validate_record("ConfigurationClaimRecord", record)
        encoded = rfc8785.dumps(record)
        if len(encoded) > 4096:
            raise ServiceFault("payload_too_large", 413)
        connection.execute(
            text(
                "UPDATE control.configuration_claims SET record=CAST(:record AS jsonb),"
                "recovery_action_change_id=:change WHERE claim_id=:claim"
            ),
            {
                "claim": row["claim_id"],
                "record": encoded.decode(),
                "change": row["recovery_action_change_id"],
            },
        )
        return record

    @staticmethod
    def _claim_digest(row: dict[str, Any]) -> str:
        """Bind the spent decision while current retention can still shorten its view."""
        record = row["record"]
        return hashlib.sha256(
            rfc8785.dumps(
                [
                    record["state"],
                    record["claimId"],
                    record["actionId"],
                    record.get("approvalId"),
                    record["recipientPrincipalId"],
                    row["request_sha256"],
                    str(row["policy_activation_id"]),
                    row["policy_revision"],
                    _timestamp(row["authority_ends_at"]),
                ]
            )
        ).hexdigest()

    def _claim_approval(
        self, connection: Connection, row: dict[str, Any], snapshot: PolicySnapshot
    ) -> PreparedActionChange | None:
        if snapshot.decision.effect == "deny":
            row["record"]["state"] = "denied"
            return None
        if snapshot.decision.effect == "allow":
            row["record"]["state"] = "claimed"
            return None
        approval = row["approval_id"]
        if approval is None:
            raise ServiceFault("configuration_claim_unavailable", 403)
        binding = self._binding(row)
        seconds = self.policy.limits(connection)["approvalSeconds"]
        claim = row["claim_id"]
        if row["record"]["state"] == "claimed":
            self.approvals.assert_consumed(
                connection, approval, binding, claim, approval_seconds=seconds
            )
            return None
        if not self.approvals.ready(connection, approval, binding):
            return None

        prepared = None
        if self.actions.active(connection):
            grant = self.approvals.consumption_plan(
                connection, approval, binding, approval_seconds=seconds
            )
            delete_by = datetime.fromisoformat(row["record"]["deleteBy"])
            now = datetime.now(UTC)
            if now >= min(delete_by, datetime.fromisoformat(grant.expiresAt)):
                raise ServiceFault("configuration_claim_unavailable", 403)
            plan = ConfigurationApprovalClaimPlan(
                changeId=str(action_change_id(claim, "configuration_approval_claimed")),
                subjectId=str(claim),
                requestSha256=row["request_sha256"],
                beforeSha256=self._claim_digest(row),
                occurredAt=_timestamp(now),
                claimId=str(claim),
                actionId=str(row["action_id"]),
                recipientPrincipalId=str(row["recipient_principal_id"]),
                policyActivationId=str(row["policy_activation_id"]),
                policyRevision=row["policy_revision"],
                authorityEndsAt=_timestamp(row["authority_ends_at"]),
                deleteBy=_timestamp(delete_by),
                approval=grant,
            )
            prepared = self.actions.prepare(connection, plan)
            if prepared is not None:
                row["recovery_action_change_id"] = UUID(plan.changeId)
        self.approvals.consume(connection, approval, binding, claim, approval_seconds=seconds)
        row["record"]["state"] = "claimed"
        return prepared

    def _publish_claim(
        self, identity: AuthenticatedIdentity, request: dict[str, Any], digest: str
    ) -> None:
        """Resume only the authenticated prior claim, with no new copy authority."""
        with self.store.pools.control.begin() as connection:
            require_schema(connection, runtime=True)
            self._recipient(
                connection, identity, request["networkId"], operation=request["operation"]
            )
            if not self.actions.active(connection):
                return
            existing = connection.execute(
                text("""
                    SELECT approval_id,recovery_action_change_id,request_sha256
                    FROM control.configuration_claims
                    WHERE recipient_principal_id=:recipient AND action_id=:action
                """),
                {"recipient": identity.principal_id, "action": UUID(request["actionId"])},
            ).one_or_none()
        if existing is None:
            return
        if existing.request_sha256 != digest:
            raise ServiceFault("conflict", 409)
        if existing.approval_id is not None:
            self.approvals.publish(existing.approval_id)
        if existing.recovery_action_change_id is not None:
            self.actions.publish(existing.recovery_action_change_id)

    def claim(self, identity: AuthenticatedIdentity, content: bytes) -> dict[str, Any]:
        """Check current owner permission for this exact publication or backup action."""
        request = decode_body(content)
        validate_record("ConfigurationClaimRequest", request)
        if len(rfc8785.dumps(request)) > 4096:
            raise ServiceFault("payload_too_large", 413)
        if self.authority is None:
            raise ServiceFault("configuration_authority_unavailable")
        # Bind the registered principal independently of caller fields.
        digest = hashlib.sha256(
            rfc8785.dumps({"request": request, "recipientPrincipalId": str(identity.principal_id)})
        ).hexdigest()
        try:
            self._publish_claim(identity, request, digest)
            local = UUID(self.store.settings.instance_id)
            permit = self.authority.verify(local, local)
            with self.store.pools.ordinary.begin() as connection:
                require_schema(connection, runtime=True)
                self.store.check_clock(connection)
                connection.execute(text("SELECT singleton FROM control.storage_usage FOR UPDATE"))
                self._recipient(
                    connection, identity, request["networkId"], operation=request["operation"]
                )
                self.authority.assert_current(connection, permit)
                source = self._source(connection, request["configurationRef"])
                facts = {
                    "/identity/ownerId": self.store.settings.owner_id,
                    "/identity/agentId": self.store.settings.instance_id,
                    "/recipient/networkId": request["networkId"],
                    "/recipient/principalId": str(identity.principal_id),
                    "/recipient/kind": "network_service",
                    "/configuration/kind": source["kind"],
                    "/configuration/sha256": request["configurationRef"]["sha256"],
                    "/context/completeBy": _timestamp(source["delete_by"]),
                }
                snapshot = self.policy.decide(connection, request["operation"], facts)
                existing = (
                    connection.execute(
                        text(
                            "SELECT * FROM control.configuration_claims "
                            "WHERE recipient_principal_id=:recipient AND action_id=:action"
                        ),
                        {"recipient": identity.principal_id, "action": UUID(request["actionId"])},
                    )
                    .mappings()
                    .one_or_none()
                )
                if existing is not None:
                    row = dict(existing)
                    if row["request_sha256"] != digest:
                        raise ServiceFault("conflict", 409)
                    require_history(
                        connection,
                        row["created_at"],
                        pinned=row["history_delete_by"],
                        local_seconds=self.store.settings.history_retention_seconds,
                    )
                    if (
                        row["policy_activation_id"] != snapshot.activation_id
                        or row["policy_revision"] != snapshot.revision
                    ):
                        raise ServiceFault("configuration_claim_stale", 403)
                    row["record"] = dict(row["record"])
                    if row["recovery_action_change_id"] is not None:
                        self.actions.require(
                            connection,
                            "configuration_claims",
                            row["claim_id"],
                            change_id=row["recovery_action_change_id"],
                            after_sha256=self._claim_digest(row),
                        )
                    row["record"]["deleteBy"] = _timestamp(
                        min(
                            datetime.fromisoformat(row["record"]["deleteBy"]),
                            source["delete_by"],
                        )
                    )
                else:
                    now = datetime.now(UTC)
                    activation, _ = self.policy.current(connection, "policy")
                    owner = self.store.settings.instance_id
                    key = [str(identity.principal_id), request["actionId"]]
                    approval = (
                        record_id("configuration_body", owner, ["copy_approval", *key])
                        if snapshot.decision.effect == "require_approval"
                        else None
                    )
                    identifier = record_id("configuration_body", owner, ["copy_claim", *key])
                    record = {
                        **request,
                        "claimId": str(identifier),
                        "recipientPrincipalId": str(identity.principal_id),
                        "authorityAgentId": self.store.settings.instance_id,
                        "originalOwnerId": self.store.settings.owner_id,
                        "originalCollectedAt": _timestamp(source["collected_at"]),
                        "originalDeleteBy": _timestamp(source["original_delete_by"]),
                        "deleteBy": _timestamp(source["delete_by"]),
                        "state": "pending" if approval is not None else "denied",
                    }
                    if approval is not None:
                        record["approvalId"] = str(approval)
                    row = {
                        "claim_id": identifier,
                        "recipient_principal_id": identity.principal_id,
                        "action_id": UUID(request["actionId"]),
                        "body_id": source["body_id"],
                        "request_sha256": digest,
                        "policy_activation_id": snapshot.activation_id,
                        "policy_revision": snapshot.revision,
                        "policy_ref": activation["definitionRef"],
                        "approval_id": approval,
                        "authority_ends_at": source["delete_by"],
                        "created_at": now,
                        "recovery_action_change_id": None,
                        "history_delete_by": pin_history(
                            connection, now, self.store.settings.history_retention_seconds
                        ),
                        "record": record,
                    }
                    validate_record("ConfigurationClaimRecord", record)
                    operation = uuid5(
                        identity.principal_id, f"configuration-claim:{request['actionId']}"
                    )
                    bind_quota_owner(connection, operation, digest)
                    if approval is not None:
                        self.approvals.propose(connection, approval, self._binding(row), snapshot)
                    charge(connection, CLAIM_CONTROL_BYTES, 0)
                    connection.execute(
                        text(
                            "INSERT INTO control.configuration_claims VALUES "
                            "(:claim_id,:recipient_principal_id,:action_id,:body_id,"
                            ":request_sha256,:policy_activation_id,:policy_revision,"
                            "CAST(:policy_ref AS jsonb),:approval_id,:authority_ends_at,"
                            ":created_at,:history_delete_by,CAST(:record AS jsonb))"
                        ),
                        {
                            **row,
                            "policy_ref": rfc8785.dumps(row["policy_ref"]).decode(),
                            "record": rfc8785.dumps(record).decode(),
                        },
                    )
                prepared = None
                if existing is not None or row["approval_id"] is None:
                    prepared = self._claim_approval(connection, row, snapshot)
                self.authority.assert_current(connection, permit)
                self.store.assert_identity_current(connection, identity)
                if datetime.now(UTC) >= source["delete_by"]:
                    raise ServiceFault("configuration_expired", 410)
                result = self._save(connection, row)
                if prepared is not None:
                    grant_plan = prepared.plan.approval
                    if grant_plan is None:
                        raise ServiceFault("journal_capture_pending")
                    grant = self.approvals.observe_consumption(
                        connection, grant_plan, row["claim_id"]
                    )
                    self.actions.record(
                        connection, prepared, self._claim_digest(row), approval=grant
                    )
                return result
        except SQLAlchemyError:
            raise ServiceFault("storage_unavailable") from None
