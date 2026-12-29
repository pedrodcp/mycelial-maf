"""Replay the action lifecycle: approvals, broker proposals and disclosures.

A consumed approval stays consumed, a spent claim stays spent, and a closed grant
stays closed. A transport result never becomes proof of an external effect. The
first-claim replay in ``restore_action_projection`` owns the claims that it knows.
"""

from __future__ import annotations

import hashlib
import time
from collections.abc import Callable, Iterator
from functools import partial
from typing import Any

import rfc8785

from mycelial.services.recovery_action_change_base import (
    RequesterActionChangePlan,
    action_clock,
)
from mycelial.services.recovery_approval_change_types import ApprovalChangePlan
from mycelial.services.recovery_approval_consumption_types import ApprovalConsumption
from mycelial.services.recovery_broker_change_types import BrokerActionChangePlan
from mycelial.services.recovery_disclosure_change_types import DisclosureActionChangePlan
from mycelial.services.recovery_journal import ActionChangeCapsule, ApprovedTaskAcceptedCapsule
from mycelial.services.restore_action_projection import ActionReplay
from mycelial.services.restore_replay import RecoverySnapshot
from mycelial.services.settings import ServiceFault

_KEYS = {
    "approvals": "approval_id",
    "broker_actions": "action_id",
    "disclosure_decisions": "disclosure_id",
    "disclosure_sends": "action_id",
}
_APPROVAL_STATES = {
    "approval_proposed": "pending",
    "approval_granted": "granted",
    "approval_owner_revoked": "revoked",
    "approval_policy_revoked": "revoked",
    "approval_expired": "expired",
}


def _conflict() -> ServiceFault:
    return ServiceFault("restore_projection_conflict", 409)


def _hash(value: dict[str, Any]) -> str:
    return hashlib.sha256(rfc8785.dumps(value)).hexdigest()


def _require_same(row: dict[str, Any], identity: dict[str, Any]) -> None:
    if any(row[field] != value for field, value in identity.items()):
        raise _conflict()


def _approval_change(row: dict[str, Any] | None, plan: ApprovalChangePlan) -> dict[str, Any] | None:
    """Apply one owner, policy or clock decision at its exact revision."""
    identity = {
        "approval_id": plan.subjectId,
        "action_id": plan.actionId,
        "binding_sha256": plan.bindingSha256,
        "policy_activation_id": plan.policyActivationId,
        "policy_revision": plan.policyRevision,
    }
    state = _APPROVAL_STATES[plan.operation]
    if row is None:
        if plan.operation != "approval_proposed":
            return None
        # The private binding is not captured, so its field stays absent.
        return {
            **identity,
            "consumed_claim_id": None,
            "record": {
                "approvalId": plan.subjectId,
                "state": state,
                "revision": 1,
                "createdAt": plan.occurredAt,
                "updatedAt": plan.occurredAt,
            },
        }
    _require_same(row, identity)
    record = row["record"]
    if record["revision"] > plan.revision:
        if record["revision"] == plan.revision + 1 and record["state"] != state:
            raise _conflict()
        return row
    if record["revision"] != plan.revision or record["state"] != plan.beforeState:
        raise _conflict()
    record.update(state=state, revision=plan.revision + 1, updatedAt=plan.occurredAt)
    if state == "granted":
        record.update(
            grantedAt=plan.occurredAt,
            expiresAt=plan.grant_expiry().isoformat().replace("+00:00", "Z"),
            grantedByPrincipalId=plan.principalId,
        )
    elif state == "revoked":
        record["revokedAt"] = plan.occurredAt
    else:
        record["expiresAt"] = plan.priorExpiresAt or plan.authorityEndsAt
    return row


def _approval_use(
    row: dict[str, Any] | None, grant: ApprovalConsumption, claim: str | None
) -> dict[str, Any] | None:
    """Spend one exact grant; the approval can never permit another action."""
    if row is None:
        return None
    record = row["record"]
    if row["binding_sha256"] != grant.bindingSha256:
        raise _conflict()
    if record["revision"] >= grant.afterRevision:
        if (
            record["revision"] != grant.afterRevision
            or record["state"] != "consumed"
            or (claim is not None and row["consumed_claim_id"] != claim)
        ):
            raise _conflict()
        return row
    if (
        record["revision"] != grant.beforeRevision
        or record["state"] != "granted"
        # A row that started after the baseline has no private binding to hash.
        or ("binding" in record and _hash(record) != grant.beforeRecordSha256)
    ):
        raise _conflict()
    record.update(
        state="consumed",
        revision=grant.afterRevision,
        consumedAt=grant.consumedAt,
        updatedAt=grant.consumedAt,
        actionIntentId=row["action_id"],
    )
    row["consumed_claim_id"] = claim
    return row


def _broker(
    row: dict[str, Any] | None, plan: BrokerActionChangePlan, agent: str
) -> dict[str, Any] | None:
    """Keep the proposal and a transport receipt, and never confirm an effect."""
    identity = {
        "action_id": plan.subjectId,
        "job_id": plan.jobId,
        "task_id": plan.taskId,
        "operation_id": plan.operationId,
        "generation": plan.generation,
        "action_key_sha256": plan.actionKeySha256,
        "request_sha256": plan.requestSha256,
        "body_sha256": plan.bodySha256,
    }
    if plan.operation == "broker_proposed":
        if row is not None:
            _require_same(row, identity)
            return row
        return {
            **identity,
            "claim_id": None,
            "claimed_at": None,
            "state": "recorded",
            "result_sha256": None,
            "response_status": None,
            "receipt": None,
        }
    seen = plan.observation
    if row is None or seen is None:
        return None
    _require_same(row, identity)
    if row["claim_id"] != seen.claimId:
        raise _conflict()
    if row["receipt"] is not None:
        if row["receipt"]["receiptId"] != seen.receiptId:
            raise _conflict()
        return row
    row.update(
        receipt={
            "receiptId": seen.receiptId,
            "agentId": agent,
            "actionId": plan.subjectId,
            "observedAt": plan.occurredAt,
            "outcome": seen.outcome,
            "effectState": seen.effectState,
            "evidenceRefs": [],
        },
        response_status=seen.responseStatus,
        state="uncertain" if seen.effectState == "unknown" else "settled",
    )
    return row


def _disclosure(
    row: dict[str, Any] | None, plan: DisclosureActionChangePlan
) -> dict[str, Any] | None:
    """Apply one decision or send revision and keep the first claim."""
    decision = plan.family == "disclosure_decisions"
    identity: dict[str, Any] = {
        "action_id": plan.actionId,
        "transfer_id": plan.transferId,
        "recipient_id": plan.recipientId,
        "policy_activation_id": plan.policyActivationId,
        "policy_revision": plan.policyRevision,
    }
    if decision:
        identity |= {
            "disclosure_id": plan.subjectId,
            "sender_id": plan.senderId,
            "origin_artifact_id": plan.artifactId,
            "origin_revision": plan.originRevision,
            "request_sha256": plan.requestSha256,
        }
    else:
        identity |= {"artifact_id": plan.artifactId, "body_sha256": plan.requestSha256}
    if row is None:
        if plan.revision != 0:
            return None
        row = {
            **identity,
            "policy_ref": {"sha256": plan.policySha256},
            "claim_id": None,
            "revision": 0,
            "created_at": plan.occurredAt,
            "history_delete_by": None,
        }
        # Facts that the capture leaves out stay unknown.
        row |= (
            {"expires_at": plan.expiresAt, "authority_ends_at": None, "claimed_at": None}
            if decision
            else {"scope_id": None, "principal_id": None}
        )
    _require_same(row, identity)
    if row["revision"] > plan.revision:
        if row["revision"] == plan.revision + 1 and row["state"] != plan.state:
            raise _conflict()
        return row
    if row["revision"] != plan.revision or row["claim_id"] not in (None, plan.claimId):
        raise _conflict()
    if decision and plan.operation == "disclosure_decision_claimed":
        row["claimed_at"] = plan.occurredAt
    if decision:
        ends = row["expires_at"]
        if ends is None or action_clock(plan.expiresAt) < action_clock(ends):
            row["expires_at"] = plan.expiresAt
    else:
        row["outcome"] = plan.outcome
    row.update(
        state=plan.state,
        revision=plan.revision + 1,
        claim_id=plan.claimId,
        approval_id=plan.approvalId,
    )
    return row


class ActionChangeReplay:
    """Prepare the action lifecycle before acquiring target SQL locks."""

    def __init__(self, snapshot: RecoverySnapshot) -> None:
        """Join committed suffix changes to the exact rows of the fenced baseline."""
        self.deferred_count = 0
        self._rows: dict[tuple[str, str], dict[str, Any]] = {}
        self._new: set[tuple[str, str]] = set()
        deadline = time.monotonic() + 300

        def guard() -> None:
            if time.monotonic() >= deadline:
                raise ServiceFault("restore_projection_limit")

        authority = snapshot.journal.checkpoint.authorityRef
        steps: dict[
            tuple[str, str], list[tuple[int, int, Callable[[Any], dict[str, Any] | None]]]
        ] = {}

        def add(
            family: str, subject: str, order: int, step: Callable[[Any], dict[str, Any] | None]
        ) -> None:
            history = steps.setdefault((family, subject), [])
            history.append((order, len(history), step))

        for signed in snapshot.suffix:
            guard()
            capsule = signed.record.data
            if signed.record.phase != "commit" or not isinstance(
                capsule, (ActionChangeCapsule, ApprovedTaskAcceptedCapsule)
            ):
                continue
            if authority.kind != "agent":
                raise _conflict()
            claim: str | None
            if isinstance(capsule, ApprovedTaskAcceptedCapsule):
                # An accepted task spends its approval with the task ID as the claim.
                plan, claim = None, capsule.taskRef.taskId
            else:
                plan, claim = capsule.plan, getattr(capsule.plan, "claimId", None)
            if capsule.approval is not None:
                grant = capsule.approval
                add(
                    "approvals",
                    grant.approvalId,
                    grant.beforeRevision,
                    partial(_approval_use, grant=grant, claim=claim),
                )
            if isinstance(plan, ApprovalChangePlan):
                add(
                    "approvals",
                    plan.subjectId,
                    plan.revision,
                    partial(_approval_change, plan=plan),
                )
            elif isinstance(plan, DisclosureActionChangePlan):
                add(
                    plan.family,
                    plan.subjectId,
                    plan.revision,
                    partial(_disclosure, plan=plan),
                )
            elif isinstance(plan, BrokerActionChangePlan) and plan.operation != "effect_reconciled":
                add(
                    plan.family,
                    plan.subjectId,
                    int(plan.operation != "broker_proposed"),
                    partial(_broker, plan=plan, agent=authority.id),
                )
            elif plan is not None and not isinstance(plan, RequesterActionChangePlan):
                # A reconciled effect needs the private evidence of its adapter, and a
                # copied configuration has its own claim row. The child replay owns
                # requester attempts.
                self.deferred_count += 1
        if not steps:
            return
        baseline: dict[tuple[str, str], dict[str, Any]] = {}
        for family, row in snapshot.baseline.baseline.iter_records():
            guard()
            if family in _KEYS and (family, row[_KEYS[family]]) in steps:
                baseline[family, row[_KEYS[family]]] = row
        for key in sorted(steps):
            retained = baseline.get(key)
            for _, _, step in sorted(steps[key], key=lambda value: value[:2]):
                guard()
                after = step(retained)
                if after is None:
                    # The first fact of this subject is missing. Do not invent it.
                    self.deferred_count += 1
                else:
                    retained = after
            if retained is not None:
                self._rows[key] = retained
                if key not in baseline:
                    self._new.add(key)

    def project(self, family: str, row: dict[str, Any]) -> dict[str, Any]:
        """Return the replayed bookkeeping row; it permits no action."""
        return self._rows.get((family, row[_KEYS[family]]), row) if family in _KEYS else row

    def additions(self, claims: ActionReplay) -> Iterator[tuple[str, dict[str, Any]]]:
        """Yield subjects that started after the baseline, unless their claim adds them."""
        claimed = {(family, row[_KEYS[family]]) for family, row in claims.additions()}
        for family, subject in sorted(self._new - claimed):
            yield family, self._rows[family, subject]
