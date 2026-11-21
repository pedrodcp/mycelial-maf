"""Serialize owner grants, revocation and exact single-use dispatch consumption.

Only installed runtime code can propose an approval from a fresh require-approval
policy path. The HTTP API exposes review and owner commands, not proposal creation
or consumption. Bindings contain safe references/digests; raw action data remains
in the owning action's payload storage. Captured lifecycle changes reserve
independent evidence under a bounded deadline. The owning transaction commits
its immutable relay before it can acknowledge the result.
"""

from __future__ import annotations

import hashlib
import time
from dataclasses import dataclass
from datetime import UTC, datetime, timedelta
from typing import Any
from uuid import UUID

import rfc8785
from pydantic import ValidationError
from sqlalchemy import Connection, text
from sqlalchemy.exc import SQLAlchemyError

from mycelial.approvals import validate_approval, validate_binding
from mycelial.identity.models import AuthenticatedIdentity
from mycelial.services.commands import CommandLedger, CommandTarget, command_digest
from mycelial.services.contracts import validate_record
from mycelial.services.database import RuntimePool, require_schema
from mycelial.services.pagination import PageQuery
from mycelial.services.policy import PolicySnapshot, PolicyStore
from mycelial.services.recovery_action_change_base import action_change_id
from mycelial.services.recovery_action_changes import PreparedActionChange
from mycelial.services.recovery_approval_change_types import ApprovalChangePlan, ApprovalOperation
from mycelial.services.recovery_approval_consumption_types import (
    ApprovalConsumption,
    ApprovalConsumptionPlan,
)
from mycelial.services.recovery_quota_accounting import bind_quota_owner
from mycelial.services.settings import ServiceFault
from mycelial.services.store import ControlStore, charge
from mycelial.services.wire import decode_body

APPROVAL_CONTROL_BYTES = 8192
APPROVAL_RECORD_BYTES = 7168
_ReviewRetry = tuple[UUID, UUID, str]


def _timestamp(value: datetime) -> str:
    return value.astimezone(UTC).isoformat().replace("+00:00", "Z")


def _digest(value: Any) -> str:
    return hashlib.sha256(rfc8785.dumps(value)).hexdigest()


@dataclass(frozen=True)
class _OwnerCommand:
    digest: str
    identifier: str
    principal: UUID
    approval_seconds: int | None = None
    requested_expiry: datetime | None = None


class ApprovalStore:
    """Bind exact intent to one owner grant; a retained record is never a credential."""

    def __init__(self, store: ControlStore) -> None:
        """Use only this instance's stored owner relationships and current policy."""
        self.store = store
        self.policy = PolicyStore(store)
        self.capture = store.actions
        self.agent = UUID(store.settings.instance_id)
        self.base = f"/v1/owner/agents/{self.agent}/approvals"

    def _lock(self, connection: Connection) -> None:
        require_schema(connection, runtime=True)
        self.store.check_clock(connection)
        connection.execute(text("SELECT singleton FROM control.storage_usage FOR UPDATE"))

    def _load(self, connection: Connection, identifier: UUID) -> dict[str, Any]:
        row = (
            connection.execute(
                text("SELECT * FROM control.approvals WHERE approval_id=:id"), {"id": identifier}
            )
            .mappings()
            .one_or_none()
        )
        if row is None:
            raise ServiceFault("not_found", 404)
        record = validate_approval(dict(row["record"]))
        if (
            record["binding"]["agentId"] != str(self.agent)
            or record["binding"]["ownerId"] != self.store.settings.owner_id
            or _digest(record["binding"]) != row["binding_sha256"]
        ):
            raise ServiceFault("approval_unavailable")
        return {**dict(row), "record": record}

    def _save(self, connection: Connection, row: dict[str, Any]) -> None:
        record = validate_approval(row["record"])
        encoded = rfc8785.dumps(record)
        if len(encoded) > APPROVAL_RECORD_BYTES:
            raise ServiceFault("payload_too_large", 413)
        # Lifecycle growth uses the record's original fixed reservation, including
        # expiry/revocation/consumption while ordinary admission is unavailable.
        connection.execute(
            text(
                "UPDATE control.approvals SET record=CAST(:record AS jsonb),"
                "consumed_claim_id=:claim,recovery_change_id=:change WHERE approval_id=:id"
            ),
            {
                "record": encoded.decode(),
                "claim": row["consumed_claim_id"],
                "change": row["recovery_change_id"],
                "id": row["approval_id"],
            },
        )

    def _current_epoch(self, connection: Connection, row: dict[str, Any]) -> bool:
        current = connection.execute(
            text(
                "SELECT a.record FROM control.activation_slots s JOIN "
                "control.definition_activations a USING(activation_id) WHERE s.slot='policy'"
            )
        ).scalar_one_or_none()
        return bool(
            current is not None
            and current["state"] == "active"
            and current["activationId"] == str(row["policy_activation_id"])
            and current["revision"] == row["policy_revision"]
            and current["definitionRef"] == row["record"]["binding"]["policyRef"]
        )

    def _prepare(
        self,
        connection: Connection,
        row: dict[str, Any],
        operation: ApprovalOperation,
        now: datetime,
        command: _OwnerCommand | None = None,
    ) -> PreparedActionChange | None:
        if not self.capture.active(connection):
            return None
        record = row["record"]
        binding = record["binding"]
        proposal = operation == "approval_proposed"
        revision = 0 if proposal else record["revision"]
        before = None if proposal else _digest(record)
        mandatory = operation not in {"approval_proposed", "approval_granted"}
        if not proposal and not mandatory:
            self._require_capture(connection, row)
        try:
            plan = ApprovalChangePlan(
                changeId=str(action_change_id(row["approval_id"], operation, revision)),
                subjectId=record["approvalId"],
                operation=operation,
                revision=revision,
                actionId=binding["actionId"],
                bindingSha256=row["binding_sha256"],
                policyActivationId=str(row["policy_activation_id"]),
                policyRevision=row["policy_revision"],
                policySha256=binding["policyRef"]["sha256"],
                requestSha256=(
                    command.digest
                    if command is not None
                    else _digest([operation, record["approvalId"], row["binding_sha256"], before])
                ),
                beforeSha256=before,
                beforeState=None if proposal else record["state"],
                occurredAt=_timestamp(now),
                authorityEndsAt=_timestamp(datetime.fromisoformat(binding["authorityEndsAt"])),
                priorExpiresAt=(
                    _timestamp(datetime.fromisoformat(record["expiresAt"]))
                    if record["state"] == "granted"
                    else None
                ),
                commandId=command.identifier if command is not None else None,
                principalId=str(command.principal) if command is not None else None,
                approvalSeconds=command.approval_seconds if command is not None else None,
                requestedExpiresAt=(
                    _timestamp(command.requested_expiry)
                    if command is not None and command.requested_expiry is not None
                    else None
                ),
            )
        except ValidationError:
            raise ServiceFault("journal_invalid_request", 400) from None
        return self.capture.prepare(connection, plan, mandatory=mandatory)

    @staticmethod
    def _retained_plan(prepared: PreparedActionChange) -> ApprovalChangePlan:
        if not isinstance(prepared.plan, ApprovalChangePlan):
            raise ServiceFault("journal_capture_pending")
        return prepared.plan

    def _save_transition(
        self,
        connection: Connection,
        row: dict[str, Any],
        prepared: PreparedActionChange | None,
    ) -> None:
        if prepared is not None:
            row["recovery_change_id"] = UUID(self._retained_plan(prepared).changeId)
        self._save(connection, row)
        if prepared is not None:
            self.capture.record(connection, prepared, _digest(row["record"]))

    def _advance(self, connection: Connection, row: dict[str, Any]) -> bool:
        """Expire or revoke live authority even when the independent journal is unavailable."""
        before = row["record"]
        if before["state"] not in {"pending", "granted"}:
            return False
        now = datetime.now(UTC)
        expires = datetime.fromisoformat(
            before.get("expiresAt", before["binding"]["authorityEndsAt"])
        )
        operation: ApprovalOperation
        if now >= expires:
            operation = "approval_expired"
        elif not self._current_epoch(connection, row):
            operation = "approval_policy_revoked"
        else:
            return False
        prepared = self._prepare(connection, row, operation, now)
        observed = _timestamp(now) if prepared is None else self._retained_plan(prepared).occurredAt
        after = dict(before, revision=before["revision"] + 1, updatedAt=observed)
        if operation == "approval_expired":
            after.update(
                state="expired", expiresAt=_timestamp(expires), reasonCode="authority_expired"
            )
        else:
            after.update(state="revoked", revokedAt=observed, reasonCode="policy_changed")
        row["record"] = after
        self._save_transition(connection, row, prepared)
        return True

    def _advance_for_use(self, connection: Connection, row: dict[str, Any]) -> None:
        if self._advance(connection, row):
            RuntimePool.retain_approval_denial(connection, row["approval_id"])

    def persist_denials(self, identifiers: set[UUID]) -> None:
        """Recheck only the denied approvals after an outer claim rolls back."""
        with self.store.pools.control.begin() as connection:
            self._lock(connection)
            for identifier in sorted(identifiers):
                self._advance(connection, self._load(connection, identifier))

    def _require_policy_publication(self, connection: Connection) -> None:
        """Fence both the grant's policy revision and its current limits."""
        self.policy.require_publication(connection, "policy")
        self.policy.require_publication(connection, "limits")

    def _require_capture(self, connection: Connection, row: dict[str, Any]) -> None:
        marker = row["recovery_change_id"]
        if marker is None:
            return
        record = row["record"]
        before_claim = self._consumed_grant(record) if record["state"] == "consumed" else record
        self.capture.require(
            connection,
            "approvals",
            row["approval_id"],
            change_id=marker,
            after_sha256=_digest(before_claim),
        )

    def require_publication(self, connection: Connection, identifier: UUID) -> None:
        """Require the retained approval proof at an already authorized owning boundary."""
        self._require_capture(connection, self._load(connection, identifier))

    def publish(self, identifier: UUID) -> None:
        """Advance local denials and complete an authorized exact relay."""
        with self.store.pools.control.begin() as connection:
            self._lock(connection)
            row = self._load(connection, identifier)
            if self._advance(connection, row):
                # The new safety transaction publishes after its local commit.
                return
            key = row["recovery_change_id"]
        if key is not None:
            self.capture.publish(key)

    def propose(
        self,
        connection: Connection,
        identifier: UUID,
        binding: dict[str, Any],
        snapshot: PolicySnapshot,
    ) -> None:
        """Record an installed runtime proposal, never infer a grant from policy or a model."""
        self._lock(connection)
        binding = validate_binding(binding)
        current, _ = self.policy.current(connection, "policy")
        if (
            snapshot.decision.effect != "require_approval"
            or binding["operationKind"] not in self.policy.registry.operations
            or snapshot.sha256 != binding["policyRef"]["sha256"]
            or current["activationId"] != str(snapshot.activation_id)
            or current["revision"] != snapshot.revision
            or current["definitionRef"] != binding["policyRef"]
            or binding["agentId"] != str(self.agent)
            or binding["ownerId"] != self.store.settings.owner_id
            or datetime.now(UTC) >= datetime.fromisoformat(binding["authorityEndsAt"])
        ):
            raise ServiceFault("approval_path_unavailable", 403)
        now = datetime.now(UTC)
        observed = _timestamp(now)
        record: dict[str, Any] = {
            "approvalId": str(identifier),
            "binding": binding,
            "state": "pending",
            "revision": 1,
            "createdAt": observed,
            "updatedAt": observed,
        }
        validate_approval(record)
        if len(rfc8785.dumps(record)) > APPROVAL_RECORD_BYTES:
            raise ServiceFault("payload_too_large", 413)
        binding_digest = _digest(binding)
        prepared = self._prepare(
            connection,
            {
                "record": record,
                "approval_id": identifier,
                "binding_sha256": binding_digest,
                "policy_activation_id": snapshot.activation_id,
                "policy_revision": snapshot.revision,
            },
            "approval_proposed",
            now,
        )
        change = None
        if prepared is not None:
            plan = self._retained_plan(prepared)
            if datetime.now(UTC) >= datetime.fromisoformat(plan.authorityEndsAt):
                raise ServiceFault("approval_path_unavailable", 403)
            record.update(createdAt=plan.occurredAt, updatedAt=plan.occurredAt)
            change = UUID(plan.changeId)
        bind_quota_owner(connection, identifier, binding_digest)
        charge(connection, APPROVAL_CONTROL_BYTES, 0)
        connection.execute(
            text(
                "INSERT INTO control.approvals(approval_id,action_id,binding_sha256,"
                "policy_activation_id,policy_revision,record,recovery_change_id) VALUES "
                "(:id,:action,:sha,:activation,:revision,CAST(:record AS jsonb),:change)"
            ),
            {
                "id": identifier,
                "action": UUID(binding["actionId"]),
                "sha": binding_digest,
                "activation": snapshot.activation_id,
                "revision": snapshot.revision,
                "record": rfc8785.dumps(record).decode(),
                "change": change,
            },
        )
        if prepared is not None:
            self.capture.record(connection, prepared, _digest(record))

    def inspect(self, connection: Connection, identifier: UUID) -> dict[str, Any]:
        """Review an exact approval after the installed caller establishes current authority."""
        self._lock(connection)
        row = self._load(connection, identifier)
        self._advance_for_use(connection, row)
        if row["record"]["state"] in {"pending", "granted", "consumed"}:
            self._require_capture(connection, row)
        return dict(row["record"])

    def _authorize_review(self, connection: Connection, identity: AuthenticatedIdentity) -> None:
        self._lock(connection)
        self.store.authorize(
            connection, identity.principal_id, "owner:records:read", identity.receiver_id
        )
        self.store.assert_identity_current(connection, identity)

    def _review(
        self, connection: Connection, identifier: UUID, retries: list[_ReviewRetry]
    ) -> dict[str, Any]:
        row = self._load(connection, identifier)
        if not self._advance(connection, row):
            try:
                self._require_capture(connection, row)
            except ServiceFault as error:
                key = row["recovery_change_id"]
                if error.code != "journal_capture_pending" or key is None:
                    raise
                retries.append((identifier, key, _digest(row["record"])))
        return dict(row["record"])

    def _publish_review(self, identity: AuthenticatedIdentity, retries: list[_ReviewRetry]) -> None:
        if not retries:
            return
        # A page retries only its authorized rows and shares one custody budget.
        deadline = time.monotonic() + 3
        for _, key, _ in retries:
            self.capture.publish(key, deadline=deadline)
        with self.store.pools.control.begin() as connection:
            self._authorize_review(connection, identity)
            for identifier, key, before in retries:
                current = self._load(connection, identifier)
                if current["recovery_change_id"] != key or _digest(current["record"]) != before:
                    raise ServiceFault("journal_capture_pending")
                self._require_capture(connection, current)

    def read(self, identity: AuthenticatedIdentity, identifier: UUID) -> dict[str, Any]:
        """Review only this owner's exact immutable binding and current lifecycle."""
        retries: list[_ReviewRetry] = []
        try:
            with self.store.pools.control.begin() as connection:
                self._authorize_review(connection, identity)
                result = self._review(connection, identifier, retries)
            self._publish_review(identity, retries)
            return result
        except SQLAlchemyError:
            raise ServiceFault("storage_unavailable") from None

    def approvals(self, identity: AuthenticatedIdentity, query: PageQuery) -> dict[str, Any]:
        """List bounded owner-private records; cursors convey no approval authority."""
        retries: list[_ReviewRetry] = []
        proof_fault: ServiceFault | None = None
        try:
            with self.store.pools.control.begin() as connection:
                self._authorize_review(connection, identity)
                after = query.after(
                    identity.principal_id,
                    UUID(self.store.settings.network_id),
                    f"approvals:{self.agent}",
                )
                ids = list(
                    connection.execute(
                        text(
                            "SELECT approval_id FROM control.approvals WHERE approval_id>:after "
                            "ORDER BY approval_id LIMIT :limit"
                        ),
                        {"after": after, "limit": query.page.limit + 1},
                    ).scalars()
                )
                items = []
                for identifier in ids[: query.page.limit]:
                    try:
                        items.append(self._review(connection, identifier, retries))
                    except ServiceFault as fault:
                        # An unavailable row cannot roll back a separate local denial.
                        proof_fault = fault
                result: dict[str, Any] = {"items": items}
                if len(ids) > query.page.limit:
                    result["nextCursor"] = query.cursor(
                        ids[query.page.limit - 1],
                        identity.principal_id,
                        UUID(self.store.settings.network_id),
                        f"approvals:{self.agent}",
                    )
            if proof_fault is not None:
                raise proof_fault
            self._publish_review(identity, retries)
            return result
        except SQLAlchemyError:
            raise ServiceFault("storage_unavailable") from None

    def change(
        self, identity: AuthenticatedIdentity, identifier: UUID, content: bytes
    ) -> dict[str, Any]:
        """Record explicit owner grant/revocation without launching or resuming an action."""
        command = decode_body(content)
        validate_record("ApprovalCommand", command)
        if type(command["expectedRevision"]) is not int or (
            command["command"] != "grant" and "expiresAt" in command
        ):
            raise ServiceFault("invalid_request", 400)
        retained: dict[str, Any] = {}
        revoking = command["command"] == "revoke"
        operation: ApprovalOperation = "approval_owner_revoked" if revoking else "approval_granted"
        target = CommandTarget(
            "POST",
            f"{self.base}/{identifier}/commands",
            "owner:approval:manage",
            self.agent,
            {"approvalId": identifier},
        )
        digest = command_digest(target, command)
        change = action_change_id(identifier, operation, command["expectedRevision"])

        def revision(connection: Connection) -> int:
            retained.update(self._load(connection, identifier))
            if retained["recovery_change_id"] == change:
                # A safety mutation may have committed without acknowledging its
                # command. Keep its explicit gap visible to an exact retry.
                self._require_capture(connection, retained)
            return int(retained["record"]["revision"])

        def mutate(connection: Connection) -> dict[str, Any]:
            before = retained["record"]
            now = datetime.now(UTC)
            until = datetime.fromisoformat(
                before.get("expiresAt", before["binding"]["authorityEndsAt"])
            )
            if before["state"] not in {"pending", "granted"} or now >= until:
                raise ServiceFault("conflict", 409)
            approval_seconds: int | None = None
            requested_expiry: datetime | None = None
            expiry = until
            if not revoking:
                if before["state"] != "pending" or not self._current_epoch(connection, retained):
                    raise ServiceFault("conflict", 409)
                self.policy.current(connection, "policy")
                approval_seconds = self.policy.limits(connection)["approvalSeconds"]
                expiry = min(until, now + timedelta(seconds=approval_seconds))
                if "expiresAt" in command:
                    requested_expiry = datetime.fromisoformat(command["expiresAt"])
                    expiry = min(expiry, requested_expiry)
                if now >= expiry:
                    raise ServiceFault("invalid_request", 400)
            prepared = self._prepare(
                connection,
                retained,
                operation,
                now,
                _OwnerCommand(
                    digest,
                    command["commandId"],
                    identity.principal_id,
                    approval_seconds,
                    requested_expiry,
                ),
            )
            observed = _timestamp(now)
            if prepared is not None:
                plan = self._retained_plan(prepared)
                observed = plan.occurredAt
                if not revoking:
                    expiry = plan.grant_expiry()
                    if datetime.now(UTC) >= expiry:
                        raise ServiceFault("approval_unavailable", 403)
            record = dict(before, revision=before["revision"] + 1, updatedAt=observed)
            if revoking:
                record.update(state="revoked", revokedAt=observed, reasonCode="owner_revoked")
            else:
                record.update(
                    state="granted",
                    grantedAt=observed,
                    expiresAt=_timestamp(expiry),
                    grantedByPrincipalId=str(identity.principal_id),
                )
            retained["record"] = record
            self._save_transition(connection, retained, prepared)
            return record

        result = CommandLedger(self.store, safety=revoking).execute(
            identity,
            target,
            content,
            lock_revision=revision,
            mutate=mutate,
            after_commit=lambda: self.capture.publish(change),
        )
        try:
            with self.store.pools.control.begin() as connection:
                current = self._load(connection, identifier)
                self.capture.require_result(
                    connection,
                    change,
                    _digest(result),
                    expected=current["recovery_change_id"] == change,
                )
        except SQLAlchemyError:
            raise ServiceFault("storage_unavailable") from None
        return result

    def ready(self, connection: Connection, identifier: UUID, binding: dict[str, Any]) -> bool:
        """Keep pending proposals pending; terminal or mismatched authority cannot dispatch."""
        self._lock(connection)
        row = self._load(connection, identifier)
        if row["record"]["binding"] != binding:
            raise ServiceFault("approval_unavailable", 403)
        self._advance_for_use(connection, row)
        if row["record"]["state"] == "pending":
            self._require_capture(connection, row)
            return False
        if row["record"]["state"] != "granted":
            raise ServiceFault("approval_unavailable", 403)
        self._require_capture(connection, row)
        self._require_policy_publication(connection)
        return True

    def consumption_plan(
        self,
        connection: Connection,
        identifier: UUID,
        binding: dict[str, Any],
        *,
        approval_seconds: int,
    ) -> ApprovalConsumptionPlan:
        """Bind the exact current grant before the owning action reserves its claim."""
        if not self.ready(connection, identifier, binding):
            raise ServiceFault("approval_unavailable", 403)
        grant = self._load(connection, identifier)
        record = grant["record"]
        expiry = self._effective_expiry(record, approval_seconds)
        if datetime.now(UTC) >= expiry:
            raise ServiceFault("approval_unavailable", 403)
        return ApprovalConsumptionPlan(
            approvalId=str(identifier),
            bindingSha256=grant["binding_sha256"],
            beforeRevision=record["revision"],
            afterRevision=record["revision"] + 1,
            beforeRecordSha256=_digest(record),
            grantedAt=record["grantedAt"],
            expiresAt=_timestamp(expiry),
        )

    def observe_consumption(
        self, connection: Connection, plan: ApprovalConsumptionPlan, claim: UUID
    ) -> ApprovalConsumption:
        """Read the actual consumption after the owning claim's SQL changes it."""
        grant = self._load(connection, UUID(plan.approvalId))
        record = grant["record"]
        if (
            grant["consumed_claim_id"] != claim
            or record["state"] != "consumed"
            or record["revision"] != plan.afterRevision
            or grant["binding_sha256"] != plan.bindingSha256
            or record["grantedAt"] != plan.grantedAt
            or _digest(self._consumed_grant(record)) != plan.beforeRecordSha256
        ):
            raise ServiceFault("action_capture_stale", 409)
        return ApprovalConsumption(
            **plan.model_dump(),
            consumedAt=record["consumedAt"],
            afterRecordSha256=_digest(record),
        )

    @staticmethod
    def _consumed_grant(record: dict[str, Any]) -> dict[str, Any]:
        """Reconstruct the exact unspent grant from its terminal consumed row."""
        grant = dict(record)
        grant.pop("consumedAt")
        grant.pop("actionIntentId")
        grant.update(
            state="granted", revision=record["revision"] - 1, updatedAt=record["grantedAt"]
        )
        return grant

    def consume(
        self,
        connection: Connection,
        identifier: UUID,
        binding: dict[str, Any],
        claim: UUID,
        *,
        approval_seconds: int,
    ) -> datetime:
        """Consume exactly once in the same transaction as the durable action/dispatch claim."""
        self._lock(connection)
        row = self._load(connection, identifier)
        if row["record"]["binding"] != binding:
            raise ServiceFault("approval_unavailable", 403)
        self._advance_for_use(connection, row)
        record = row["record"]
        if record["state"] != "granted":
            raise ServiceFault("approval_unavailable", 403)
        expiry = self._effective_expiry(record, approval_seconds)
        if datetime.now(UTC) >= expiry:
            self._advance_for_use(connection, row)
            raise ServiceFault("approval_unavailable", 403)
        self._require_capture(connection, row)
        self._require_policy_publication(connection)
        checked_at = datetime.now(UTC)
        if checked_at >= expiry:
            self._advance_for_use(connection, row)
            raise ServiceFault("approval_unavailable", 403)
        now = _timestamp(checked_at)
        record.update(
            state="consumed",
            consumedAt=now,
            actionIntentId=binding["actionId"],
            revision=record["revision"] + 1,
            updatedAt=now,
        )
        row["consumed_claim_id"] = claim
        self._save(connection, row)
        return expiry

    def assert_consumed(
        self,
        connection: Connection,
        identifier: UUID,
        binding: dict[str, Any],
        claim: UUID,
        *,
        approval_seconds: int,
    ) -> datetime:
        """Recheck spent exact authority before I/O without making it available again."""
        self._lock(connection)
        row = self._load(connection, identifier)
        record = row["record"]
        if (
            record["state"] != "consumed"
            or row["consumed_claim_id"] != claim
            or record["binding"] != binding
            or not self._current_epoch(connection, row)
        ):
            raise ServiceFault("approval_unavailable", 403)
        expiry = self._effective_expiry(record, approval_seconds)
        if datetime.now(UTC) >= expiry:
            raise ServiceFault("approval_unavailable", 403)
        self._require_capture(connection, row)
        self._require_policy_publication(connection)
        if datetime.now(UTC) >= expiry:
            raise ServiceFault("approval_unavailable", 403)
        return expiry

    @staticmethod
    def _effective_expiry(record: dict[str, Any], approval_seconds: int) -> datetime:
        """Tighten from the original grant instant; changed limits never refresh age."""
        return min(
            datetime.fromisoformat(record["expiresAt"]),
            datetime.fromisoformat(record["grantedAt"]) + timedelta(seconds=approval_seconds),
        )
