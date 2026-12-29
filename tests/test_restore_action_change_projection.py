"""Replayed action changes keep grants spent or closed and never confirm an effect."""

from __future__ import annotations

import copy
import hashlib
from types import SimpleNamespace
from typing import Any, cast
from uuid import UUID, uuid4

import pytest
import rfc8785

from mycelial.services.recovery_action_change_base import (
    RequesterActionChangePlan,
    action_change_id,
)
from mycelial.services.recovery_approval_change_types import ApprovalChangePlan
from mycelial.services.recovery_approval_consumption_types import (
    ApprovalConsumption,
    ApprovalConsumptionPlan,
)
from mycelial.services.recovery_broker_change_types import BrokerActionChangePlan
from mycelial.services.recovery_disclosure_change_types import DisclosureActionChangePlan
from mycelial.services.recovery_journal import ActionChangeCapsule
from mycelial.services.restore_action_change_projection import ActionChangeReplay
from mycelial.services.restore_action_projection import ActionReplay
from mycelial.services.restore_records import validate_control_record
from mycelial.services.restore_replay import RecoverySnapshot
from mycelial.services.settings import ServiceFault

AGENT, OWNER, APPROVAL, ACTION, POLICY, CLAIM, OTHER = (str(uuid4()) for _ in range(7))
SENDER, RECIPIENT, ARTIFACT, TRANSFER, DECISION = (str(uuid4()) for _ in range(5))
AT = [f"2026-12-29T0{hour}:00:00Z" for hour in range(10)]
SHA = "a" * 64
Rows = list[tuple[str, dict[str, Any]]]


def _hash(value: dict[str, Any]) -> str:
    return hashlib.sha256(rfc8785.dumps(value)).hexdigest()


def _identity(subject: str, operation: str, revision: int) -> dict[str, Any]:
    return {
        "changeId": str(action_change_id(UUID(subject), operation, revision)),
        "subjectId": subject,
        "operation": operation,
        "revision": revision,
        "requestSha256": SHA,
    }


def _capsule(plan: Any, used: ApprovalConsumption | None = None) -> ActionChangeCapsule:
    return ActionChangeCapsule(intentHash=SHA, plan=plan, afterSha256=SHA, approval=used)


def _approval(operation: str, revision: int, before: str | None, **changes: Any) -> Any:
    grant = operation == "approval_granted"
    owner = grant or operation == "approval_owner_revoked"
    return _capsule(
        ApprovalChangePlan.model_validate(
            _identity(APPROVAL, operation, revision)
            | {
                "actionId": ACTION,
                "bindingSha256": SHA,
                "policyActivationId": POLICY,
                "policyRevision": 1,
                "policySha256": SHA,
                "authorityEndsAt": AT[9],
                "occurredAt": AT[revision + 1],
                "beforeSha256": None if before is None else SHA,
                "beforeState": before,
                "priorExpiresAt": AT[8] if before == "granted" else None,
                "commandId": str(uuid4()) if owner else None,
                "principalId": OWNER if owner else None,
                "approvalSeconds": 3600 if grant else None,
                "requestedExpiresAt": None,
            }
            | changes
        )
    )


def _pending() -> dict[str, Any]:
    return {
        "approval_id": APPROVAL,
        "action_id": ACTION,
        "binding_sha256": SHA,
        "policy_activation_id": POLICY,
        "policy_revision": 1,
        "consumed_claim_id": None,
        "record": {
            "approvalId": APPROVAL,
            "binding": {"agentId": AGENT},
            "state": "pending",
            "revision": 1,
            "createdAt": AT[1],
            "updatedAt": AT[1],
        },
    }


def _granted() -> dict[str, Any]:
    row = _pending()
    row["record"].update(
        state="granted",
        revision=2,
        updatedAt=AT[2],
        grantedAt=AT[2],
        expiresAt=AT[3],
        grantedByPrincipalId=OWNER,
    )
    return row


def _use(before: str) -> ActionChangeCapsule:
    """Spend the approval in a requester claim, whose own row belongs to the child replay."""
    plan = ApprovalConsumptionPlan(
        approvalId=APPROVAL,
        bindingSha256=SHA,
        beforeRevision=2,
        afterRevision=3,
        beforeRecordSha256=before,
        grantedAt=AT[2],
        expiresAt=AT[3],
    )
    used = ApprovalConsumption(
        **plan.model_dump(), consumedAt="2026-12-29T02:30:00Z", afterRecordSha256=SHA
    )
    attempt = str(uuid4())
    return _capsule(
        RequesterActionChangePlan.model_validate(
            _identity(attempt, "requester_claim", 0)
            | {
                "beforeSha256": SHA,
                "occurredAt": "2026-12-29T02:30:00Z",
                "goalId": OTHER,
                "requestId": OTHER,
                "operationId": OTHER,
                "recipientId": RECIPIENT,
                "claimId": CLAIM,
                "acceptBy": AT[3],
                "attemptsBefore": 0,
                "approval": plan,
            }
        ),
        used,
    )


def _broker(operation: str, observation: dict[str, Any] | None = None) -> ActionChangeCapsule:
    proposal = {
        "parametersSha256": SHA,
        "adapterSha256": SHA,
        "policyActivationId": POLICY,
        "policyRevision": 1,
        "policySha256": SHA,
        "approvalId": None,
        "completeBy": AT[9],
    }
    return _capsule(
        BrokerActionChangePlan.model_validate(
            _identity(ACTION, operation, 0)
            | {
                "beforeSha256": None if observation is None else SHA,
                "occurredAt": AT[2],
                "jobId": OTHER,
                "taskId": OTHER,
                "operationId": OTHER,
                "generation": 1,
                "actionKeySha256": SHA,
                "bodySha256": SHA,
                "proposal": proposal if observation is None else None,
                "observation": observation,
            }
        )
    )


def _disclosure(operation: str, revision: int, state: str, **changes: Any) -> ActionChangeCapsule:
    decision = operation.startswith("disclosure_decision_")
    subject = DECISION if decision else ACTION
    return _capsule(
        DisclosureActionChangePlan.model_validate(
            _identity(subject, operation, revision)
            | {
                "family": "disclosure_decisions" if decision else "disclosure_sends",
                "beforeSha256": SHA if revision else None,
                "occurredAt": AT[revision + 1],
                "actionId": ACTION,
                "transferId": TRANSFER,
                "senderId": SENDER,
                "recipientId": RECIPIENT,
                "artifactId": ARTIFACT,
                "policyActivationId": POLICY,
                "policyRevision": 1,
                "policySha256": SHA,
                "expiresAt": AT[9],
                "originRevision": 1 if decision else None,
                "decisionsSha256": None if decision else SHA,
                "state": state,
            }
            | changes
        )
    )


def _replay(capsules: list[ActionChangeCapsule], rows: Rows) -> tuple[ActionChangeReplay, Rows]:
    records = [
        SimpleNamespace(record=SimpleNamespace(phase="commit", data=value)) for value in capsules
    ]
    snapshot = cast(
        RecoverySnapshot,
        SimpleNamespace(
            suffix=records,
            journal=SimpleNamespace(
                records=records,
                checkpoint=SimpleNamespace(authorityRef=SimpleNamespace(kind="agent", id=AGENT)),
            ),
            baseline=SimpleNamespace(
                baseline=SimpleNamespace(iter_records=lambda: iter(copy.deepcopy(rows)))
            ),
        ),
    )
    replay = ActionChangeReplay(snapshot)
    result = [(family, replay.project(family, copy.deepcopy(row))) for family, row in rows]
    result.extend(replay.additions(ActionReplay(snapshot)))
    return replay, result


def test_a_grant_and_its_revocation_follow_the_baseline_revision() -> None:
    grant = _approval("approval_granted", 1, "pending")
    _, [(_, row)] = _replay([grant], [("approvals", _pending())])
    assert row == _granted()
    revoke = _approval("approval_policy_revoked", 2, "granted")
    for baseline in (_pending(), _granted()):
        _, [(_, row)] = _replay([revoke, grant], [("approvals", baseline)])
        assert (row["record"]["state"], row["record"]["revision"]) == ("revoked", 3)


def test_an_approval_is_spent_once_also_when_another_replay_owns_the_action() -> None:
    use = _use(_hash(_granted()["record"]))
    grant = _approval("approval_granted", 1, "pending")
    replay, [(_, row)] = _replay([grant, use], [("approvals", _pending())])
    assert row["record"]["state"] == "consumed" and row["consumed_claim_id"] == CLAIM
    assert replay.deferred_count == 0  # The child replay owns the attempt.
    _, again = _replay([grant, use], [("approvals", row)])
    assert again == [("approvals", row)]
    for wrong in (row | {"consumed_claim_id": OTHER}, _pending()):
        with pytest.raises(ServiceFault, match="restore_projection_conflict"):
            _replay([use], [("approvals", wrong)])
    with pytest.raises(ServiceFault, match="restore_projection_conflict"):
        _replay([_use("b" * 64)], [("approvals", _granted())])


def test_a_new_approval_has_signed_facts_only_and_a_missing_start_is_deferred() -> None:
    proposal = _approval("approval_proposed", 0, None)
    grant = _approval("approval_granted", 1, "pending")
    _, [(family, row)] = _replay([proposal, grant, _use("b" * 64)], [])
    validate_control_record(family, row)
    assert row["record"]["state"] == "consumed" and "binding" not in row["record"]
    replay, rows = _replay([grant], [])
    assert rows == [] and replay.deferred_count == 1


def test_a_refused_action_keeps_its_receipt_and_an_effect_stays_unknown() -> None:
    refused = {
        "receiptId": str(uuid4()),
        "outcome": "failed",
        "effectState": "confirmed_not_applied",
    }
    _, [(family, row)] = _replay(
        [_broker("outcome_unclaimed", refused), _broker("broker_proposed")], []
    )
    validate_control_record(family, row)
    assert (row["state"], row["claim_id"]) == ("settled", None)
    legacy = {
        "receiptId": str(uuid4()),
        "outcome": "succeeded",
        "effectState": "unknown",
        "responseStatus": 200,
        "claimId": CLAIM,
        "claimedAt": AT[1],
    }
    _, [(_, proposed)] = _replay([_broker("broker_proposed")], [])
    claimed = proposed | {"claim_id": CLAIM, "claimed_at": AT[1], "state": "uncertain"}
    _, [(_, row)] = _replay([_broker("outcome_legacy", legacy)], [("broker_actions", claimed)])
    assert row["state"] == "uncertain" and row["receipt"]["effectState"] == "unknown"
    with pytest.raises(ServiceFault, match="restore_projection_conflict"):
        _replay([_broker("outcome_legacy", legacy)], [("broker_actions", proposed)])


def test_disclosures_keep_their_claim_and_their_first_deadline() -> None:
    decision = [
        _disclosure("disclosure_decision_proposed", 0, "approved"),
        _disclosure("disclosure_decision_claimed", 1, "approved", claimId=CLAIM),
        _disclosure("disclosure_decision_closed", 2, "expired", claimId=CLAIM, expiresAt=AT[2]),
    ]
    send = [
        _disclosure("disclosure_send_prepared", 0, "prepared"),
        _disclosure(
            "disclosure_send_claimed",
            1,
            "uncertain",
            claimId=CLAIM,
            outcome="unknown",
            claimEndsAt=AT[8],
        ),
    ]
    _, rows = _replay([*reversed(decision), *send], [])
    for family, row in rows:
        validate_control_record(family, row)
        assert row["claim_id"] == CLAIM
    states = {family: (row["state"], row["revision"]) for family, row in rows}
    assert states == {"disclosure_decisions": ("expired", 3), "disclosure_sends": ("uncertain", 2)}
    assert dict(rows)["disclosure_decisions"]["expires_at"] == AT[2]
    _, again = _replay([*decision, *send], rows)
    assert again == rows
    spent = dict(rows)["disclosure_sends"] | {"claim_id": OTHER, "revision": 1}
    with pytest.raises(ServiceFault, match="restore_projection_conflict"):
        _replay([send[1]], [("disclosure_sends", spent)])
