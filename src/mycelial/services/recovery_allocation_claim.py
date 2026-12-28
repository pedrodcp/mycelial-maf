"""Publish a first provider claim without inventing acceptance or resetting its clock.

The first independently committed issuance remains spent and held. Claim plans
are pinned before SQL, and the source claim plus immutable relay commit together.
Historical publication can finish after expiry; fresh admission still checks its
current deadline, provider authority, membership and policy separately.
"""

from __future__ import annotations

import hashlib
from dataclasses import dataclass
from datetime import UTC, datetime
from typing import TYPE_CHECKING, Any
from uuid import UUID

import rfc8785
from pydantic import TypeAdapter, ValidationError
from sqlalchemy import Connection, text
from sqlalchemy.exc import SQLAlchemyError

from mycelial.identity.models import AuthenticatedIdentity
from mycelial.services.contracts import validate_record
from mycelial.services.control_backup_v29 import LIMITS
from mycelial.services.goals import timestamp
from mycelial.services.recovery_accounting import (
    _profile,
    _revisions,
    allocation_ended,
    require_issued_allocation_publication,
)
from mycelial.services.recovery_accounting import _relay as issue_relay
from mycelial.services.recovery_allocation_limits import limits_snapshot, tighten_allocation_limits
from mycelial.services.recovery_journal import (
    AllocationClaimedCapsule,
    AllocationClaimIntentRequest,
    AllocationClaimPlan,
    AllocationClaimTransactionState,
    AppendReceipt,
    JournalClient,
    RecoverableAllocationClaimedCapsule,
    allocation_claim_transaction_id,
    verify_append_receipt,
)
from mycelial.services.recovery_quota_accounting import bind_quota_owner, publish_storage_quota
from mycelial.services.settings import ServiceFault
from mycelial.services.store import ControlStore, charge

if TYPE_CHECKING:
    from mycelial.services.allocations import AllocationStore, ParentAuthority

CLAIM_RELAY_BYTES = 16384
MAX_CLAIMS = 4096


@dataclass(frozen=True)
class _Claim:
    capsule: AllocationClaimedCapsule
    intent: AppendReceipt
    terminal: AppendReceipt | None


def require_allocation_claim_publication(
    store: ControlStore, connection: Connection, allocation: UUID
) -> None:
    """Do not expose a locally claimed unit as usable before its independent terminal."""
    captured = _claim(connection, allocation)
    if captured is not None:
        profile = _profile(store, connection).value
        verify_append_receipt(profile, captured.intent)
        if captured.terminal is None:
            raise ServiceFault("journal_capture_pending")
        verify_append_receipt(profile, captured.terminal)


def _hash(record: dict[str, Any]) -> str:
    return hashlib.sha256(rfc8785.dumps(record)).hexdigest()


def _claim(connection: Connection, allocation: UUID) -> _Claim | None:
    row = (
        connection.execute(
            text(
                "SELECT claim,intent_receipt,terminal_receipt "
                "FROM control.recovery_allocation_claims WHERE allocation_id=:id"
            ),
            {"id": allocation},
        )
        .mappings()
        .one_or_none()
    )
    if row is None:
        return None
    try:
        capsule = TypeAdapter(AllocationClaimPlan).validate_python(row["claim"])
        state = AllocationClaimTransactionState(
            state="pending" if row["terminal_receipt"] is None else "committed",
            claim=capsule,
            requestBindingSha256=capsule.stable_binding(),
            intentReceipt=row["intent_receipt"],
            terminalReceipt=row["terminal_receipt"],
        )
        if state.claim.allocationId != str(allocation):
            raise ValueError
        return _Claim(state.claim, state.intentReceipt, state.terminalReceipt)
    except ValueError, TypeError, ValidationError:
        raise ServiceFault("journal_invalid_request", 400) from None


def _record(
    record: dict[str, Any], capsule: AllocationClaimedCapsule, limits: dict[str, Any]
) -> dict[str, Any]:
    updated = {
        **record,
        "state": "claimed",
        "claimedByAgentId": capsule.claimedByAgentId,
        "claimedAt": capsule.claimedAt,
        "revision": capsule.afterAllocationRevision,
        "inheritedLimits": limits,
    }
    validate_record("AllocationRecord", updated)
    return updated


class AllocationClaimCapture:
    """Capture provider claims behind the existing public allocation SDK."""

    def __init__(self, allocations: AllocationStore) -> None:
        """Reuse actual provider, source profile and membership adapters."""
        self.allocations, self.store, self.goals = allocations, allocations.store, allocations.goals

    def _peer(
        self, connection: Connection, identity: AuthenticatedIdentity, binding: dict[str, Any]
    ) -> None:
        self.allocations._peer(
            connection, identity, "peer:budget:claim", binding["recipientAgentId"]
        )
        _profile(self.store, connection)

    def _spent(self, connection: Connection, capsule: AllocationClaimedCapsule) -> None:
        used = self.goals.load(connection, UUID(capsule.goalId))["record"]["workBudget"][
            "requestsUsed"
        ]
        if used < capsule.minimumRequestsUsed:
            raise ServiceFault("accounting_plan_stale", 409)

    def _limits(
        self,
        connection: Connection,
        binding: dict[str, Any],
        row: dict[str, Any],
        parent: ParentAuthority | None,
    ) -> dict[str, Any]:
        goal = self.goals.load(connection, row["goal_id"])
        limits, depth = self.allocations._scope(
            connection, goal, binding, new=False, parent_state=parent
        )
        record = row["record"]
        if record.get("depth", depth) != depth:
            raise ServiceFault("allocation_unavailable")
        if "claimClosedAt" in record or record["acceptanceObservation"]["state"] in {
            "declined",
            "withdrawn",
            "expired",
        }:
            raise ServiceFault("conflict", 409)
        inherited = [
            {key: value for key, value in profile.items() if type(value) is int}
            for profile in (limits, record.get("inheritedLimits", {}))
        ]
        limits = self.goals.policy.limits(connection, inherited)
        if record["state"] == "issued" and binding["scope"] == "goal_plan":
            self.goals.require_standing_work(connection, goal)
        return limits

    def _publish(
        self,
        identity: AuthenticatedIdentity,
        binding: dict[str, Any],
        client: JournalClient,
        captured: _Claim,
    ) -> None:
        capsule = captured.capsule
        publish_storage_quota(self.store, UUID(captured.intent.transactionId))
        terminal = client.commit_intent(
            captured.intent, capsule.model_copy(update={"intentHash": captured.intent.recordHash})
        )
        with self.store.pools.ordinary.begin() as connection:
            self._peer(connection, identity, binding)
            self._spent(connection, capsule)
            row = self.allocations._load(connection, UUID(capsule.allocationId))
            record = row["record"]
            # Later mandatory stopping may change revision/held state. The exact
            # committed claim fact survives in its immutable relay; publishing it
            # is separate from permitting any fresh use of the current record.
            if (
                row["binding_sha256"] != capsule.bindingSha256
                or record["state"] != "claimed"
                or record.get("claimedAt") != capsule.claimedAt
                or record.get("claimedByAgentId") != capsule.claimedByAgentId
                or record["revision"] < capsule.afterAllocationRevision
            ):
                raise ServiceFault("journal_capture_pending")
            connection.execute(
                text(
                    "UPDATE control.recovery_allocation_claims "
                    "SET terminal_receipt=CAST(:receipt AS jsonb) "
                    "WHERE allocation_id=:id AND terminal_receipt IS NULL"
                ),
                {"id": UUID(capsule.allocationId), "receipt": terminal.model_dump_json()},
            )
            persisted = _claim(connection, UUID(capsule.allocationId))
            if persisted is None and allocation_ended(
                self.store, connection, UUID(capsule.allocationId)
            ):
                return  # Another publisher finished it, and then a reclaim deleted it.
            if persisted is None or persisted.terminal != terminal:
                raise ServiceFault("journal_capture_pending")

    def claim(
        self, identity: AuthenticatedIdentity, allocation: UUID, binding: dict[str, Any]
    ) -> dict[str, Any]:
        """Publish one first claim before returning any usable provider authority."""
        try:
            with self.store.pools.ordinary.begin() as connection:
                self._peer(connection, identity, binding)
                require_issued_allocation_publication(self.store, connection, allocation)
                row = self.allocations._load(connection, allocation)
                if row["record"]["binding"] != binding:
                    raise ServiceFault("conflict", 409)
                existing = _claim(connection, allocation)
                issue = issue_relay(connection, allocation)
                ended = issue is None and allocation_ended(self.store, connection, allocation)
                if not ended and (issue is None or issue.terminal is None):
                    raise ServiceFault("accounting_claim_unavailable", 409)
                profile = _profile(self.store, connection)
            permits = self.allocations._members(binding)
            if self.store.settings.recovery_accounting_journal_profile is not None:
                self.store.accounting.publish_scope("request_allocations", allocation)
            if issue is None:
                # The allocation ended, so an exact retry only reads its record.
                return self._current_claim(identity, allocation, binding)
            with JournalClient(profile.path) as client:
                if existing is None:
                    parent = self.allocations._parent(binding)
                    with self.store.pools.ordinary.begin() as connection:
                        self._peer(connection, identity, binding)
                        self.allocations._current(connection, permits)
                        require_issued_allocation_publication(self.store, connection, allocation)
                        row = self.allocations._load(connection, allocation)
                        record = row["record"]
                        if record["binding"] != binding:
                            raise ServiceFault("conflict", 409)
                        existing = _claim(connection, allocation)
                        if existing is None:
                            limits = self._limits(connection, binding, row, parent)
                            if (
                                record["state"] != "issued"
                                or record["revision"] != 1
                                or not row["reservation_held"]
                                or record["acceptanceObservation"] != {"state": "unknown"}
                                or _hash(record) != issue.plan.allocationRecordSha256
                            ):
                                raise ServiceFault("accounting_claim_unavailable", 409)
                            policy_revision, limits_revision = _revisions(connection)
                            proposal = RecoverableAllocationClaimedCapsule.model_validate(
                                {
                                    "kind": "allocation_claimed",
                                    "intentHash": "0" * 64,
                                    "goalId": str(row["goal_id"]),
                                    "allocationId": str(allocation),
                                    "requesterAgentId": binding["requesterAgentId"],
                                    "requestId": binding["requestId"],
                                    "bindingSha256": row["binding_sha256"],
                                    "claimedByAgentId": binding["recipientAgentId"],
                                    "beforeAllocationRevision": record["revision"],
                                    "afterAllocationRevision": record["revision"] + 1,
                                    "beforeRecordSha256": _hash(record),
                                    "afterRecordSha256": "0" * 64,
                                    "expiresAt": record["expiresAt"],
                                    "claimedAt": timestamp(datetime.now(UTC)),
                                    "minimumRequestsUsed": issue.plan.afterRequestsUsed,
                                    "reservationHeld": True,
                                    "unitsCharged": 1,
                                    "inheritedLimitsSha256": hashlib.sha256(
                                        rfc8785.dumps(limits)
                                    ).hexdigest(),
                                    "numericLimits": {field: limits[field] for field in LIMITS},
                                    "policyRevision": policy_revision,
                                    "limitsRevision": limits_revision,
                                }
                            )
                            proposed = _record(record, proposal, limits)
                            proposal = proposal.model_copy(
                                update={"afterRecordSha256": _hash(proposed)}
                            )
                            self._spent(connection, proposal)
                    if existing is None:
                        reserved = client.reserve_allocation_claim(
                            AllocationClaimIntentRequest(
                                transactionId=allocation_claim_transaction_id(
                                    profile.value.authorityRef, str(allocation)
                                ),
                                claim=proposal,
                            )
                        )
                        capsule, intent = reserved.claim, reserved.intentReceipt
                        if capsule.stable_binding() != proposal.stable_binding():
                            raise ServiceFault("journal_identity_mismatch", 403)
                        if parent is not None:
                            permits = self.allocations._members(binding)
                            parent = self.allocations._parent(binding)
                        with self.store.pools.ordinary.begin() as connection:
                            self._peer(connection, identity, binding)
                            self.allocations._current(connection, permits)
                            require_issued_allocation_publication(
                                self.store, connection, allocation
                            )
                            existing = _claim(connection, allocation)
                            if existing is None:
                                row = self.allocations._load(connection, allocation)
                                record = row["record"]
                                if (
                                    not row["reservation_held"]
                                    or record["state"] != "issued"
                                    or record["revision"] != capsule.beforeAllocationRevision
                                    or _hash(record) != capsule.beforeRecordSha256
                                ):
                                    raise ServiceFault("accounting_plan_stale", 409)
                                limits = self._limits(connection, binding, row, parent)
                                if (
                                    _revisions(connection)
                                    != (capsule.policyRevision, capsule.limitsRevision)
                                    or hashlib.sha256(rfc8785.dumps(limits)).hexdigest()
                                    != capsule.inheritedLimitsSha256
                                    or (
                                        isinstance(capsule, RecoverableAllocationClaimedCapsule)
                                        and capsule.numericLimits
                                        != {field: limits[field] for field in LIMITS}
                                    )
                                ):
                                    raise ServiceFault("accounting_plan_stale", 409)
                                self._spent(connection, capsule)
                                updated = _record(record, capsule, limits)
                                if _hash(updated) != capsule.afterRecordSha256:
                                    raise ServiceFault("journal_identity_mismatch", 403)
                                if (
                                    connection.execute(
                                        text(
                                            "SELECT count(*) "
                                            "FROM control.recovery_allocation_claims"
                                        )
                                    ).scalar_one()
                                    >= MAX_CLAIMS
                                ):
                                    raise ServiceFault("journal_capacity_exceeded", 429)
                                bind_quota_owner(
                                    connection, UUID(intent.transactionId), capsule.stable_binding()
                                )
                                charge(connection, CLAIM_RELAY_BYTES, 0)
                                row["record"] = updated
                                self.allocations._save(connection, row)
                                connection.execute(
                                    text(
                                        "INSERT INTO control.recovery_allocation_claims "
                                        "VALUES(:allocation,:goal,:transaction,"
                                        "CAST(:claim AS jsonb),CAST(:intent AS jsonb),NULL)"
                                    ),
                                    {
                                        "allocation": allocation,
                                        "goal": row["goal_id"],
                                        "transaction": UUID(intent.transactionId),
                                        "claim": capsule.model_dump_json(),
                                        "intent": intent.model_dump_json(),
                                    },
                                )
                                existing = _Claim(capsule, intent, None)
                self._publish(identity, binding, client, existing)
            return self._current_claim(identity, allocation, binding)
        except SQLAlchemyError:
            raise ServiceFault("storage_unavailable") from None
        except ValidationError, ValueError, TypeError:
            raise ServiceFault("invalid_request", 400) from None

    def _current_claim(
        self, identity: AuthenticatedIdentity, allocation: UUID, binding: dict[str, Any]
    ) -> dict[str, Any]:
        """Require current authority and publish at most one narrower revision per call."""
        for attempt in range(2):
            permits = self.allocations._members(binding)
            parent = self.allocations._parent(binding)
            with self.store.pools.ordinary.begin() as connection:
                self._peer(connection, identity, binding)
                self.allocations._current(connection, permits)
                require_issued_allocation_publication(self.store, connection, allocation)
                require_allocation_claim_publication(self.store, connection, allocation)
                self.store.accounting.require(connection, "request_allocations", allocation)
                row = self.allocations._load(connection, allocation)
                limits = self._limits(connection, binding, row, parent)
                if limits_snapshot(row["record"]["inheritedLimits"]) == limits_snapshot(limits):
                    return dict(row["record"])
                if attempt:
                    break  # A second concurrent policy change needs a fresh authorized call.
                first = _claim(connection, allocation)
                if first is None and allocation_ended(self.store, connection, allocation):
                    raise ServiceFault("accounting_claim_reconciliation_required", 409)
                if first is None or first.terminal is None:
                    raise ServiceFault("journal_capture_pending")
                self._spent(connection, first.capsule)
                key = tighten_allocation_limits(
                    self.allocations, connection, row, limits, first.capsule, first.terminal
                )
            self.store.accounting.publish(key)
        raise ServiceFault("accounting_plan_stale", 409)
