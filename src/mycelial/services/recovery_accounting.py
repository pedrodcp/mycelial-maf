"""Pin request-unit issuance before SQL and publish its cumulative charge before ACK.

An independently retained plan survives source rollback; it is no execution grant.
Issuance covers goal plans and authenticated accepted-task descendants. Claims,
stopping and external acceptance retain their owning checks.
"""

from __future__ import annotations

import hashlib
from dataclasses import dataclass
from datetime import UTC, datetime
from pathlib import Path
from typing import TYPE_CHECKING, Any
from uuid import UUID, uuid4, uuid5

import rfc8785
from pydantic import TypeAdapter, ValidationError
from sqlalchemy import Connection, RowMapping, text
from sqlalchemy.exc import SQLAlchemyError

from mycelial.identity.models import AuthenticatedIdentity
from mycelial.services.authority import MembershipPermit
from mycelial.services.contracts import validate_record
from mycelial.services.control_backup_v29 import LIMITS
from mycelial.services.goals import timestamp
from mycelial.services.recovery_journal import (
    AllocationIssueInputs,
    AllocationIssuePlan,
    AllocationParentReplay,
    AllocationPlan,
    AllocationPlanRequest,
    AllocationReplayFacts,
    AllocationTransactionState,
    AppendReceipt,
    ClientProfile,
    JournalClient,
    RecoverableAllocationIssuePlan,
    allocation_capsule,
    allocation_transaction_id,
    protected_json,
    verify_append_receipt,
)
from mycelial.services.recovery_quota_accounting import bind_quota_owner, publish_storage_quota
from mycelial.services.recovery_relay_reclaim import retained_head
from mycelial.services.settings import ServiceFault
from mycelial.services.store import ControlStore, charge

if TYPE_CHECKING:
    from mycelial.services.allocations import AllocationStore, ParentAuthority

RELAY_BYTES = 16384
MAX_RELAYS = 4096


@dataclass(frozen=True)
class _Profile:
    path: Path
    value: ClientProfile
    sha256: str


@dataclass(frozen=True)
class _Relay:
    inputs: AllocationIssueInputs
    plan: AllocationPlan
    intent: AppendReceipt
    terminal: AppendReceipt | None


def _profile(store: ControlStore, connection: Connection) -> _Profile:
    path = store.settings.recovery_journal_profile
    if path is None:
        raise ServiceFault("journal_profile_required")
    try:
        file = Path(path)
        value = ClientProfile.model_validate(protected_json(file, 65536))
        digest = hashlib.sha256(rfc8785.dumps(value.model_dump())).hexdigest()
    except OSError, ValueError, ValidationError:
        raise ServiceFault("journal_invalid_request", 400) from None
    actual = connection.execute(
        text("SELECT kind,instance_id::text,owner_id::text FROM control.instance WHERE singleton")
    ).one()
    recorded = connection.execute(
        text("SELECT profile_sha256 FROM control.recovery_accounting_enrollment WHERE singleton")
    ).scalar_one_or_none()
    if (
        actual[0] != "agent"
        or tuple(actual)
        != (store.settings.kind, store.settings.instance_id, store.settings.owner_id)
        or (value.authorityRef.kind, value.authorityRef.id) != (actual[0], actual[1])
        or (recorded is not None and recorded != digest)
    ):
        raise ServiceFault("journal_identity_mismatch", 403)
    return _Profile(file, value, digest)


def require_accounting_profile(store: ControlStore, connection: Connection) -> None:
    """Do not let a removed configuration bypass durable source capture enrollment."""
    if (
        connection.execute(
            text("SELECT 1 FROM control.recovery_accounting_enrollment WHERE singleton")
        ).scalar_one_or_none()
        is not None
    ):
        _profile(store, connection)


def require_issued_allocation_publication(
    store: ControlStore, connection: Connection, allocation: UUID
) -> None:
    """Require issued-unit custody and closed-slot evidence, including for claim recovery."""
    relay = _relay(connection, allocation)
    from mycelial.services.recovery_allocation_closure import require_goal_closure_publication

    goal = connection.execute(
        text("SELECT goal_id FROM control.request_allocations WHERE allocation_id=:id"),
        {"id": allocation},
    ).scalar_one_or_none()
    if goal is not None:
        require_goal_closure_publication(store, connection, goal)
    if relay is None:
        return  # No retrospective proof is invented for legacy allocations.
    _verify_issuance(_profile(store, connection).value, relay)


def require_goal_issuance_publication(
    store: ControlStore, connection: Connection, goal: UUID
) -> None:
    """Protect shared grant and reservation use until charged issuances have terminal proof."""
    rows = list(
        connection.execute(
            text("""
            SELECT r.allocation_id, r.inputs, r.issuance_plan, r.intent_receipt, r.terminal_receipt
            FROM control.request_allocations a JOIN control.recovery_accounting_outbox r
                USING (allocation_id)
            WHERE a.goal_id=:goal ORDER BY r.allocation_id LIMIT :limit
        """),
            {"goal": goal, "limit": MAX_RELAYS + 1},
        ).mappings()
    )
    if len(rows) > MAX_RELAYS:
        raise ServiceFault("journal_capture_pending")
    if rows:
        profile = _profile(store, connection).value
        for row in rows:
            _verify_issuance(profile, _parse_relay(row, row["allocation_id"]))


def require_allocation_publication(
    store: ControlStore, connection: Connection, allocation: UUID
) -> None:
    """Gate general returned authority while allowing the claim publisher to resume itself."""
    from mycelial.services.recovery_allocation_claim import require_allocation_claim_publication
    from mycelial.services.recovery_allocation_observation import require_observation_publication

    require_issued_allocation_publication(store, connection, allocation)
    require_allocation_claim_publication(store, connection, allocation)
    store.accounting.require(connection, "request_allocations", allocation)
    require_observation_publication(store, connection, allocation)


def _relay(connection: Connection, allocation: UUID) -> _Relay | None:
    row = (
        connection.execute(
            text(
                "SELECT inputs,issuance_plan,intent_receipt,terminal_receipt FROM "
                "control.recovery_accounting_outbox WHERE allocation_id=:id"
            ),
            {"id": allocation},
        )
        .mappings()
        .one_or_none()
    )
    if row is None:
        return None
    return _parse_relay(row, allocation)


def allocation_ended(store: ControlStore, connection: Connection, allocation: UUID) -> bool:
    """Report whether a signed marker replaced the relays of an ended allocation.

    A guard must ask this before it reads "no relay" as "never captured".
    """
    row = connection.execute(
        text(
            "SELECT goal_id,requester_id,request_id FROM control.request_allocations "
            "WHERE allocation_id=:id"
        ),
        {"id": allocation},
    ).one_or_none()
    if row is None:
        return False
    if (
        connection.execute(
            text("SELECT 1 FROM control.recovery_accounting_enrollment WHERE singleton")
        ).scalar_one_or_none()
        is None
    ):
        return False
    profile = _profile(store, connection).value
    marker = retained_head(
        connection,
        "allocation",
        allocation,
        profile,
        lambda _: allocation_transaction_id(
            profile.authorityRef, str(row.goal_id), str(row.requester_id), str(row.request_id)
        ),
    )
    return marker is not None


def _parse_relay(row: RowMapping, allocation: UUID) -> _Relay:
    """Require an exact intent, plan and terminal pair for source loads."""
    try:
        inputs = AllocationIssueInputs.model_validate(row["inputs"])
        plan = TypeAdapter(AllocationPlan).validate_python(row["issuance_plan"])
        state = AllocationTransactionState(
            state="pending" if row["terminal_receipt"] is None else "committed",
            inputs=inputs,
            allocationPlan=plan,
            requestBindingSha256=inputs.stable_binding(),
            intentReceipt=row["intent_receipt"],
            terminalReceipt=row["terminal_receipt"],
        )
        if plan.allocationId != str(allocation):
            raise ValueError
        return _Relay(inputs, plan, state.intentReceipt, state.terminalReceipt)
    except ValueError, TypeError, ValidationError:
        raise ServiceFault("journal_invalid_request", 400) from None


def _verify_issuance(profile: ClientProfile, relay: _Relay) -> None:
    verify_append_receipt(profile, relay.intent)
    if relay.terminal is None:
        raise ServiceFault("journal_capture_pending")
    verify_append_receipt(profile, relay.terminal)


def _revisions(connection: Connection) -> tuple[int, int]:
    rows: dict[str, int] = dict(
        connection.execute(
            text(
                "SELECT slot,revision FROM control.activation_slots "
                "WHERE slot IN ('policy','limits')"
            )
        ).all()
    )
    return int(rows.get("policy", 0)), int(rows.get("limits", 0))


def _record(
    binding: dict[str, Any], plan: AllocationIssuePlan, limits: dict[str, Any]
) -> dict[str, Any]:
    record = {
        "allocationId": plan.allocationId,
        "authorityAgentId": binding["rootGoalRef"]["agentId"],
        "binding": binding,
        "revision": 1,
        "unitsCharged": 1,
        "state": "issued",
        "issuedAt": plan.issuedAt,
        "expiresAt": plan.expiresAt,
        "acceptanceObservation": {"state": "unknown"},
        "inheritedLimits": limits,
        "depth": plan.depth,
    }
    validate_record("AllocationRecord", record)
    return record


class AllocationCapture:
    """Keep source authority, cumulative counters and custody behind the owning SDK."""

    def __init__(self, allocations: AllocationStore) -> None:
        """Use the same installed peer, membership and goal-policy checks as allocation."""
        self.allocations, self.store = allocations, allocations.store
        self.goals = allocations.goals

    def _enroll(self, connection: Connection, profile: _Profile) -> None:
        exists = connection.execute(
            text("SELECT 1 FROM control.recovery_accounting_enrollment WHERE singleton")
        ).scalar_one_or_none()
        if exists is None:
            bind_quota_owner(
                connection,
                uuid5(UUID(self.store.settings.instance_id), "allocation-capture-enrollment"),
                profile.sha256,
            )
            charge(connection, 4096, 0)
            connection.execute(
                text(
                    "INSERT INTO control.recovery_accounting_enrollment "
                    "VALUES(true,:digest,'agent',:agent,:owner,:stream,:epoch,:service)"
                ),
                {
                    "digest": profile.sha256,
                    "agent": UUID(self.store.settings.instance_id),
                    "owner": UUID(str(self.store.settings.owner_id)),
                    "stream": UUID(profile.value.streamId),
                    "epoch": profile.value.epoch,
                    "service": UUID(profile.value.serviceId),
                },
            )

    def _existing(
        self, connection: Connection, binding: dict[str, Any], digest: str
    ) -> UUID | None:
        row = (
            connection.execute(
                text(
                    "SELECT allocation_id,binding_sha256 FROM control.request_allocations "
                    "WHERE goal_id=:goal AND requester_id=:requester AND request_id=:request"
                ),
                {
                    "goal": UUID(binding["rootGoalRef"]["goalId"]),
                    "requester": UUID(binding["requesterAgentId"]),
                    "request": UUID(binding["requestId"]),
                },
            )
            .mappings()
            .one_or_none()
        )
        if row is not None and row["binding_sha256"] != digest:
            raise ServiceFault("conflict", 409)
        return row["allocation_id"] if row is not None else None

    def _admission(
        self,
        connection: Connection,
        binding: dict[str, Any],
        row: dict[str, Any],
        parent: ParentAuthority | None,
    ) -> tuple[dict[str, Any], int, ServiceFault | None]:
        from mycelial.services.recovery_allocation_closure import require_goal_closure_publication
        from mycelial.services.recovery_allocation_observation import (
            require_goal_observation_publication,
        )

        require_goal_closure_publication(self.store, connection, row["goal_id"])
        require_goal_observation_publication(self.store, connection, row["goal_id"])
        require_goal_issuance_publication(self.store, connection, row["goal_id"])
        limits, depth = self.allocations._scope(
            connection, row, binding, new=True, parent_state=parent
        )
        budget = row["record"]["workBudget"]
        ceiling = budget["requestLimit"]
        if row["record"]["kind"] != "standing" or binding["scope"] != "goal_plan":
            ceiling = min(ceiling, limits["goalRequestUnits"])
        if budget["requestsUsed"] >= ceiling:
            return limits, depth, ServiceFault("request_allowance_exhausted", 409)
        outstanding = connection.execute(
            text(
                "SELECT count(*) FROM control.request_allocations "
                "WHERE goal_id=:goal AND reservation_held"
            ),
            {"goal": row["goal_id"]},
        ).scalar_one()
        if outstanding >= limits["rootOutstandingLimit"]:
            raise ServiceFault("rate_limited", 429)
        return limits, depth, None

    def _observe_parent(
        self,
        identity: AuthenticatedIdentity,
        binding: dict[str, Any],
        goal: UUID,
        permits: tuple[MembershipPermit, MembershipPermit],
        parent_state: ParentAuthority | None,
    ) -> None:
        """Publish the exact provider decision that allows the child to use the parent."""
        if parent_state is None:
            return
        from mycelial.services.recovery_allocation_observation import (
            AllocationObservationCapture,
            _observation,
        )

        with self.store.pools.ordinary.begin() as connection:
            self.allocations._peer(
                connection, identity, "peer:budget:allocate", binding["requesterAgentId"]
            )
            self.allocations._current(connection, permits)
            parent, state = self.allocations._bound_parent(
                connection,
                self.goals.load(connection, goal),
                binding,
                parent_state,
                publish_observation=True,
            )
            allocation = parent["allocation_id"]
            observation = {
                "state": "accepted",
                "reportedByAgentId": binding["requesterAgentId"],
                "observedAt": state["acceptedAt"],
                "taskRef": state["task"]["taskRef"],
            }
            captured = _observation(connection, allocation)
            if captured is not None and captured.terminal is not None:
                require_allocation_publication(self.store, connection, allocation)
                if parent["record"]["acceptanceObservation"] != observation:
                    raise ServiceFault("parent_task_authority_unavailable", 403)
                return
        AllocationObservationCapture(self.allocations, reconciliation=permits).observe(
            identity, allocation, observation
        )

    @staticmethod
    def _parent_replay(
        connection: Connection, parent: ParentAuthority | None
    ) -> AllocationParentReplay | None:
        """Retain the immutable parent proof already verified by source admission."""
        if parent is None:
            return None
        from mycelial.services.recovery_allocation_observation import _observation

        reference = parent[0]["task"]["acceptedTerms"]["requestUnitRef"]
        observed = _observation(connection, UUID(reference["allocationId"]))
        if observed is None or observed.terminal is None:
            raise ServiceFault("journal_capture_pending")
        return AllocationParentReplay(
            allocationId=reference["allocationId"],
            observationRecordHash=observed.terminal.recordHash,
        )

    def _publish(
        self,
        identity: AuthenticatedIdentity,
        binding: dict[str, Any],
        profile: _Profile,
        client: JournalClient,
        relay: _Relay,
    ) -> None:
        publish_storage_quota(self.store, UUID(relay.intent.transactionId))
        terminal = client.commit_intent(
            relay.intent, allocation_capsule(relay.inputs, relay.plan, relay.intent.recordHash)
        )
        with self.store.pools.ordinary.begin() as connection:
            self.allocations._peer(
                connection, identity, "peer:budget:allocate", binding["requesterAgentId"]
            )
            if _profile(self.store, connection).sha256 != profile.sha256:
                raise ServiceFault("journal_identity_mismatch", 403)
            connection.execute(
                text(
                    "UPDATE control.recovery_accounting_outbox "
                    "SET terminal_receipt=CAST(:receipt AS jsonb) "
                    "WHERE allocation_id=:id AND terminal_receipt IS NULL"
                ),
                {"receipt": terminal.model_dump_json(), "id": UUID(relay.plan.allocationId)},
            )
            persisted = _relay(connection, UUID(relay.plan.allocationId))
            if persisted is None and allocation_ended(
                self.store, connection, UUID(relay.plan.allocationId)
            ):
                return  # Another publisher finished it, and then a reclaim deleted it.
            if persisted is None or persisted.terminal != terminal:
                raise ServiceFault("journal_capture_pending")

    def allocate(self, identity: AuthenticatedIdentity, binding: dict[str, Any]) -> dict[str, Any]:
        """Issue one pinned unit only after its source charge and independent commit."""
        from mycelial.services.allocations import ALLOCATION_BYTES

        goal = UUID(binding["rootGoalRef"]["goalId"])
        digest = hashlib.sha256(rfc8785.dumps(binding)).hexdigest()
        inputs = AllocationIssueInputs.model_validate(
            {
                "goalId": str(goal),
                "requestId": binding["requestId"],
                "operationId": binding["operationId"],
                "requesterAgentId": binding["requesterAgentId"],
                "recipientAgentId": binding["recipientAgentId"],
                "bindingSha256": digest,
                "acceptBy": binding["acceptBy"],
            }
        )
        try:
            with self.store.pools.ordinary.begin() as connection:
                self.allocations._peer(
                    connection, identity, "peer:budget:allocate", binding["requesterAgentId"]
                )
                profile = _profile(self.store, connection)
                self._enroll(connection, profile)
                existing_id = self._existing(connection, binding, digest)
                if existing_id is None:
                    require_goal_issuance_publication(self.store, connection, goal)
                else:
                    self.store.accounting.require(connection, "request_allocations", existing_id)
            # Membership queries and custody calls never retain a SQL transaction.
            permits = self.allocations._members(binding)
            from mycelial.services.recovery_allocation_closure import AllocationClosure

            parent = None
            if existing_id is None:
                parent = self.allocations._parent(binding)
                self._observe_parent(identity, binding, goal, permits, parent)
                if parent is not None:
                    permits = self.allocations._members(binding)
                    parent = self.allocations._parent(binding)
                AllocationClosure(self).close_elapsed(identity, binding, permits, parent)
                # A bounded closure batch may outlive the original permits.
                permits = self.allocations._members(binding)
                parent = self.allocations._parent(binding)
            error = None
            exhaustion = None
            proposal = None
            with self.store.pools.ordinary.begin() as connection:
                self.allocations._peer(
                    connection, identity, "peer:budget:allocate", binding["requesterAgentId"]
                )
                self.allocations._current(connection, permits)
                if _profile(self.store, connection).sha256 != profile.sha256:
                    raise ServiceFault("journal_identity_mismatch", 403)
                row = self.goals.load(connection, goal)
                existing_id = self._existing(connection, binding, digest)
                existing = _relay(connection, existing_id) if existing_id is not None else None
                if existing_id is None:
                    limits, depth, error = self._admission(connection, binding, row, parent)
                    if error is not None:
                        exhaustion = self.goals.block_exhausted_request_allowance(connection, row)
                    else:
                        policy_revision, limits_revision = _revisions(connection)
                        # The incomplete proposal hash is replaced with the exact
                        # reconstructed initial AllocationRecord before custody.
                        proposal = RecoverableAllocationIssuePlan.model_validate(
                            {
                                "allocationId": str(uuid4()),
                                "issuedAt": timestamp(datetime.now(UTC)),
                                "expiresAt": binding["acceptBy"],
                                "beforeGoalRevision": row["record"]["revision"],
                                "afterGoalRevision": row["record"]["revision"] + 1,
                                "beforeRequestsUsed": row["record"]["workBudget"]["requestsUsed"],
                                "afterRequestsUsed": row["record"]["workBudget"]["requestsUsed"]
                                + 1,
                                "unitsCharged": 1,
                                "reservationHeld": True,
                                "inheritedLimitsSha256": hashlib.sha256(
                                    rfc8785.dumps(limits)
                                ).hexdigest(),
                                "depth": depth,
                                "allocationRecordSha256": "0" * 64,
                                "policyRevision": policy_revision,
                                "limitsRevision": limits_revision,
                                "replayFacts": AllocationReplayFacts(
                                    binding=binding,
                                    numericLimits={field: limits[field] for field in LIMITS},
                                    parent=self._parent_replay(connection, parent),
                                ).model_dump(),
                            }
                        )
                        initial = _record(binding, proposal, limits)
                        proposal = proposal.model_copy(
                            update={
                                "allocationRecordSha256": hashlib.sha256(
                                    rfc8785.dumps(initial)
                                ).hexdigest()
                            }
                        )
            if error is not None:
                if exhaustion is not None:
                    self.goals.accounting.publish(exhaustion)
                raise error
            if existing_id is not None and existing is None:
                # Legacy bookkeeping may be inspected/retried, but never gains a
                # fictional pre-issuance journal or refreshed counter/clock.
                with self.store.pools.ordinary.begin() as connection:
                    self.allocations._peer(
                        connection, identity, "peer:budget:allocate", binding["requesterAgentId"]
                    )
                    return dict(self.allocations._load(connection, existing_id)["record"])
            with JournalClient(profile.path) as client:
                if existing is None:
                    if proposal is None:
                        raise ServiceFault("journal_capture_pending")
                    reserved = client.reserve_allocation_plan(
                        AllocationPlanRequest(
                            transactionId=allocation_transaction_id(
                                profile.value.authorityRef,
                                str(goal),
                                binding["requesterAgentId"],
                                binding["requestId"],
                            ),
                            inputs=inputs,
                            proposal=proposal,
                        )
                    )
                    if reserved.inputs != inputs or (
                        reserved.requestBindingSha256 != inputs.stable_binding()
                    ):
                        raise ServiceFault("journal_identity_mismatch", 403)
                    plan, intent = reserved.allocationPlan, reserved.intentReceipt
                    if parent is not None:
                        permits = self.allocations._members(binding)
                        parent = self.allocations._parent(binding)
                    with self.store.pools.ordinary.begin() as connection:
                        self.allocations._peer(
                            connection,
                            identity,
                            "peer:budget:allocate",
                            binding["requesterAgentId"],
                        )
                        self.allocations._current(connection, permits)
                        if _profile(self.store, connection).sha256 != profile.sha256:
                            raise ServiceFault("journal_identity_mismatch", 403)
                        winner_id = self._existing(connection, binding, digest)
                        if winner_id is not None:
                            existing = _relay(connection, winner_id)
                            if existing is None:
                                if not allocation_ended(self.store, connection, winner_id):
                                    raise ServiceFault("journal_capture_pending")
                                return dict(self.allocations._load(connection, winner_id)["record"])
                        else:
                            row = self.goals.load(connection, goal)
                            if (
                                row["record"]["revision"] != plan.beforeGoalRevision
                                or row["record"]["workBudget"]["requestsUsed"]
                                != plan.beforeRequestsUsed
                                or _revisions(connection)
                                != (plan.policyRevision, plan.limitsRevision)
                            ):
                                raise ServiceFault("accounting_plan_stale", 409)
                            limits, depth, denied = self._admission(
                                connection, binding, row, parent
                            )
                            if denied is not None:
                                raise denied
                            if (
                                hashlib.sha256(rfc8785.dumps(limits)).hexdigest()
                                != plan.inheritedLimitsSha256
                                or depth != plan.depth
                                or (
                                    isinstance(plan, RecoverableAllocationIssuePlan)
                                    and (
                                        plan.replayFacts.binding != binding
                                        or plan.replayFacts.numericLimits
                                        != {field: limits[field] for field in LIMITS}
                                        or plan.replayFacts.parent
                                        != self._parent_replay(connection, parent)
                                    )
                                )
                            ):
                                raise ServiceFault("accounting_plan_stale", 409)
                            result = _record(binding, plan, limits)
                            if (
                                hashlib.sha256(rfc8785.dumps(result)).hexdigest()
                                != plan.allocationRecordSha256
                            ):
                                raise ServiceFault("journal_identity_mismatch", 403)
                            if (
                                connection.execute(
                                    text("SELECT count(*) FROM control.recovery_accounting_outbox")
                                ).scalar_one()
                                >= MAX_RELAYS
                            ):
                                raise ServiceFault("journal_capacity_exceeded", 429)
                            bind_quota_owner(connection, UUID(intent.transactionId), digest)
                            charge(connection, ALLOCATION_BYTES + RELAY_BYTES, 0)
                            connection.execute(
                                text(
                                    "INSERT INTO control.request_allocations(allocation_id,goal_id,"
                                    "requester_id,request_id,binding_sha256,record) "
                                    "VALUES(:id,:goal,:requester,:request,:digest,"
                                    "CAST(:record AS jsonb))"
                                ),
                                {
                                    "id": UUID(plan.allocationId),
                                    "goal": goal,
                                    "requester": UUID(binding["requesterAgentId"]),
                                    "request": UUID(binding["requestId"]),
                                    "digest": digest,
                                    "record": rfc8785.dumps(result).decode(),
                                },
                            )
                            row["record"]["workBudget"]["requestsUsed"] = plan.afterRequestsUsed
                            row["record"].update(
                                revision=plan.afterGoalRevision,
                                # This is the first logical transition clock,
                                # not a claim about PostgreSQL's commit time.
                                updatedAt=plan.issuedAt
                                if isinstance(plan, RecoverableAllocationIssuePlan)
                                else timestamp(datetime.now(UTC)),
                            )
                            self.goals.save(connection, row)
                            connection.execute(
                                text(
                                    "INSERT INTO control.recovery_accounting_outbox "
                                    "VALUES(:id,:transaction,CAST(:inputs AS jsonb),"
                                    "CAST(:plan AS jsonb),CAST(:intent AS jsonb),NULL)"
                                ),
                                {
                                    "id": UUID(plan.allocationId),
                                    "transaction": UUID(intent.transactionId),
                                    "inputs": inputs.model_dump_json(),
                                    "plan": plan.model_dump_json(),
                                    "intent": intent.model_dump_json(),
                                },
                            )
                            existing = _Relay(inputs, plan, intent, None)
                if existing.inputs != inputs:
                    raise ServiceFault("conflict", 409)
                self._publish(identity, binding, profile, client, existing)
            fresh = self.allocations._members(binding)
            with self.store.pools.ordinary.begin() as connection:
                self.allocations._peer(
                    connection, identity, "peer:budget:allocate", binding["requesterAgentId"]
                )
                self.allocations._current(connection, fresh)
                identifier = UUID(existing.plan.allocationId)
                require_allocation_publication(self.store, connection, identifier)
                return dict(self.allocations._load(connection, identifier)["record"])
        except SQLAlchemyError:
            raise ServiceFault("storage_unavailable") from None
        except ValidationError, ValueError, TypeError:
            raise ServiceFault("invalid_request", 400) from None
