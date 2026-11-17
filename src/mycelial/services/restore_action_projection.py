"""Replay spent actions and approvals without repeating or confirming external effects.

Signed claims attest irreversible source bookkeeping. HTTP receipts retain the
source's effect classification; success never becomes authoritative effect proof.
Missing source-local clocks or grant metadata stay explicitly unknown. Preparation
finishes before target SQL so a conflict cannot replace earlier known accounting.
"""

from __future__ import annotations

import copy
import hashlib
import time
from collections.abc import Iterator
from typing import Any

import rfc8785

from mycelial.services.recovery_journal import (
    ActionClaimCapsule,
    ActionClaimedCapsule,
    ActionObservedCapsule,
    ApprovedActionClaimedCapsule,
    SignedRecord,
)
from mycelial.services.restore_replay import RecoverySnapshot
from mycelial.services.settings import ServiceFault

ACTION_CLAIM_TYPES = (ActionClaimedCapsule, ApprovedActionClaimedCapsule)
ACTION_CAPSULE_TYPES = (*ACTION_CLAIM_TYPES, ActionObservedCapsule)
_IDENTITY_FIELDS = {
    "action_id": "actionId",
    "job_id": "jobId",
    "task_id": "taskId",
    "operation_id": "operationId",
    "generation": "generation",
    "action_key_sha256": "actionKeySha256",
    "request_sha256": "requestSha256",
    "body_sha256": "bodySha256",
}


def _hash(value: dict[str, Any]) -> str:
    return hashlib.sha256(rfc8785.dumps(value)).hexdigest()


def _conflict() -> ServiceFault:
    return ServiceFault("restore_projection_conflict", 409)


def _incomplete() -> ServiceFault:
    return ServiceFault("restore_action_replay_incomplete", 409)


def _claimed(capsule: ActionClaimCapsule, baseline: dict[str, Any] | None) -> dict[str, Any]:
    """Join immutable control facts and preserve any already observed SQL after-state."""
    identity = {field: getattr(capsule, attr) for field, attr in _IDENTITY_FIELDS.items()}
    if baseline is None:
        return {
            **identity,
            "claim_id": capsule.claimId,
            "claimed_at": None,
            "state": "uncertain",
            "result_sha256": None,
            "response_status": None,
            "receipt": None,
        }
    row = copy.deepcopy(baseline)
    if any(row[field] is not None and row[field] != value for field, value in identity.items()):
        raise _conflict()
    row.update(identity)
    if row["claim_id"] is None:
        if row["state"] != "recorded" or any(
            row[field] is not None
            for field in ("claimed_at", "receipt", "result_sha256", "response_status")
        ):
            raise _conflict()
        row.update(claim_id=capsule.claimId, state="uncertain")
    elif row["claim_id"] != capsule.claimId or row["state"] not in {"uncertain", "settled"}:
        raise _conflict()
    return row


def _consumed(
    capsule: ApprovedActionClaimedCapsule,
    baseline: dict[str, Any] | None,
    authority: str,
    owner: str,
) -> dict[str, Any]:
    """Retain exact joined grants or minimal consumed controls when earlier metadata is absent."""
    grant = capsule.approval
    identity = {
        "approval_id": grant.approvalId,
        "action_id": capsule.actionId,
        "binding_sha256": grant.bindingSha256,
        "policy_activation_id": capsule.policyActivationId,
        "policy_revision": capsule.policyRevision,
    }
    if baseline is not None and any(baseline[field] != value for field, value in identity.items()):
        raise _conflict()
    row = copy.deepcopy(baseline) if baseline is not None else dict(identity)
    record = row.get("record")
    if record is not None:
        if not isinstance(record, dict) or record.get("approvalId") != grant.approvalId:
            raise _conflict()
        binding = record.get("binding")
        if binding is not None and (
            not isinstance(binding, dict)
            or _hash(binding) != grant.bindingSha256
            or binding.get("agentId") != authority
            or binding.get("ownerId") != owner
            or binding.get("actionId") != capsule.actionId
            or binding.get("parametersSha256") != capsule.parametersSha256
            or binding.get("policyRef", {}).get("sha256") != capsule.policySha256
        ):
            raise _conflict()
        if record.get("state") == "consumed":
            if (
                row.get("consumed_claim_id") != capsule.claimId
                or record.get("revision") != grant.afterRevision
                or _hash(record) != grant.afterRecordSha256
            ):
                raise _conflict()
            return row
        if row.get("consumed_claim_id") is not None or record.get("state") not in {
            "pending",
            "granted",
        }:
            raise _conflict()
        revision = record.get("revision")
        if type(revision) is not int or revision > grant.beforeRevision:
            raise _conflict()
        if revision == grant.beforeRevision:
            if record.get("state") != "granted" or _hash(record) != grant.beforeRecordSha256:
                raise _conflict()
            record.update(
                state="consumed",
                revision=grant.afterRevision,
                consumedAt=grant.consumedAt,
                updatedAt=grant.consumedAt,
                actionIntentId=capsule.actionId,
            )
            if _hash(record) != grant.afterRecordSha256:
                raise _conflict()
            row["consumed_claim_id"] = capsule.claimId
            return row
        if record.get("state") != "pending":
            raise _incomplete()
    # A committed consumption is spent even when proposal/grant metadata was
    # not captured. Its effective expiry is not the original stored grant expiry;
    # neither a grantor nor a new creation/expiry clock may be manufactured.
    row.update(
        consumed_claim_id=capsule.claimId,
        record={
            "approvalId": grant.approvalId,
            "binding": record.get("binding") if record else None,
            "state": "consumed",
            "revision": grant.afterRevision,
            "createdAt": record.get("createdAt") if record else None,
            "updatedAt": grant.consumedAt,
            "grantedAt": grant.grantedAt,
            "grantedByPrincipalId": None,
            "expiresAt": None,
            "consumedAt": grant.consumedAt,
            "actionIntentId": capsule.actionId,
        },
    )
    return row


def _observed(row: dict[str, Any], capsule: ActionObservedCapsule, authority: str) -> None:
    """Reconstruct the exact safe source receipt, never upgrade its effect classification."""
    receipt = {
        "receiptId": capsule.receiptId,
        "agentId": authority,
        "actionId": capsule.actionId,
        "observedAt": capsule.observedAt,
        "outcome": capsule.outcome,
        "effectState": capsule.effectState,
        "evidenceRefs": [],
    }
    if row["claim_id"] != capsule.claimId or _hash(receipt) != capsule.receiptSha256:
        raise _conflict()
    state = "uncertain" if capsule.effectState == "unknown" else "settled"
    after = {
        "receipt": receipt,
        "response_status": capsule.responseStatus,
        "result_sha256": capsule.resultSha256,
        "state": state,
    }
    if row["receipt"] is not None and any(row[field] != value for field, value in after.items()):
        raise _conflict()
    row.update(after)


class ActionReplay:
    """Prepare bounded claim/consumption/observation joins before publishing any replacement."""

    def __init__(self, snapshot: RecoverySnapshot) -> None:
        """Join full-prefix committed facts to the independently observed baseline cut."""
        self._actions: dict[str, dict[str, Any]] = {}
        self._approvals: dict[str, dict[str, Any]] = {}
        self._new_actions: set[str] = set()
        self._new_approvals: set[str] = set()
        deadline = time.monotonic() + 300

        def guard() -> None:
            if time.monotonic() >= deadline:
                raise ServiceFault("restore_projection_limit")

        affected = {
            signed.record.data.actionId
            for signed in snapshot.suffix
            if signed.record.phase == "commit"
            and isinstance(signed.record.data, ACTION_CAPSULE_TYPES)
        }
        if not affected:
            return
        authority = snapshot.journal.checkpoint.authorityRef
        if authority.kind != "agent":
            raise _conflict()
        claims: dict[str, SignedRecord] = {}
        observations: dict[str, ActionObservedCapsule] = {}
        intents: dict[str, int] = {}
        approvals_used: set[str] = set()
        for signed in snapshot.journal.records:
            guard()
            record, data = signed.record, signed.record.data
            if record.phase == "intent":
                intents[str(record.transactionId)] = record.sequence
            elif record.phase == "commit" and isinstance(data, ACTION_CLAIM_TYPES):
                if data.actionId in claims:
                    raise _conflict()
                if isinstance(data, ApprovedActionClaimedCapsule):
                    if data.approval.approvalId in approvals_used:
                        raise _conflict()
                    approvals_used.add(data.approval.approvalId)
                claims[data.actionId] = signed
            elif record.phase == "commit" and isinstance(data, ActionObservedCapsule):
                parent = claims.get(data.actionId)
                if (
                    parent is None
                    or data.actionId in observations
                    or parent.recordHash != data.claimRecordHash
                    or parent.record.producerServiceId != record.producerServiceId
                    or parent.record.producerKeyId != record.producerKeyId
                    or parent.record.sequence >= intents.get(str(record.transactionId), 0)
                ):
                    raise _conflict()
                observations[data.actionId] = data
        baseline = snapshot.baseline.baseline
        actions: dict[str, dict[str, Any]] = {}
        approvals: dict[str, dict[str, Any]] = {}
        owner = None
        for family, row in baseline.iter_records():
            guard()
            if family == "broker_actions":
                actions[row["action_id"]] = row
            elif family == "approvals":
                approvals[row["approval_id"]] = row
            elif family == "instance":
                if row["instance_id"] != authority.id:
                    raise _conflict()
                owner = row["owner_id"]
        if not isinstance(owner, str):
            raise _conflict()
        for identifier in sorted(affected):
            guard()
            signed_claim = claims.get(identifier)
            if signed_claim is None or not isinstance(signed_claim.record.data, ACTION_CLAIM_TYPES):
                raise _incomplete()
            claim = signed_claim.record.data
            after_cut = (
                intents[str(signed_claim.record.transactionId)] > baseline.manifest.headSequence
            )
            if identifier not in actions and not after_cut:
                raise _incomplete()
            self._actions[identifier] = _claimed(claim, actions.get(identifier))
            if identifier not in actions:
                self._new_actions.add(identifier)
            if isinstance(claim, ApprovedActionClaimedCapsule):
                approval_id = claim.approval.approvalId
                if approval_id not in approvals and not after_cut:
                    raise _incomplete()
                self._approvals[approval_id] = _consumed(
                    claim, approvals.get(approval_id), authority.id, owner
                )
                if approval_id not in approvals:
                    self._new_approvals.add(approval_id)
            if identifier in observations:
                _observed(self._actions[identifier], observations[identifier], authority.id)

    def project(self, family: str, row: dict[str, Any]) -> dict[str, Any]:
        """Replace only joined bookkeeping; original executable bodies remain absent."""
        if family == "broker_actions":
            return self._actions.get(row["action_id"], row)
        if family == "approvals":
            return self._approvals.get(row["approval_id"], row)
        return row

    def additions(self) -> Iterator[tuple[str, dict[str, Any]]]:
        """Yield confirmed post-baseline controls in deterministic order, never private bodies."""
        for identifier in sorted(self._new_actions):
            yield "broker_actions", self._actions[identifier]
        for identifier in sorted(self._new_approvals):
            yield "approvals", self._approvals[identifier]
