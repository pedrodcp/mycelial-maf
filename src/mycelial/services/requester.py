"""Search exact providers under durable goal authority without replaying uncertain work.

This protected compatibility interface has no HTTP/worker constructor. An installed
adapter authenticates an opaque session and binds the actual stable operation.
Bounded repeated requests use the explicit installed retry seam; production
worker/planner adapters retain their owning tickets.
"""

from __future__ import annotations

import hashlib
from collections.abc import Callable, Mapping
from dataclasses import dataclass
from datetime import UTC, datetime, timedelta
from types import MappingProxyType
from typing import Any
from uuid import UUID, uuid4, uuid5

import rfc8785
from pydantic import ValidationError
from sqlalchemy import Connection, text
from sqlalchemy.exc import SQLAlchemyError

from mycelial.identity.models import AuthenticatedIdentity
from mycelial.schema_validation import validate_instance
from mycelial.services.allocation_client import AllocationClient
from mycelial.services.approvals import ApprovalStore
from mycelial.services.authority import LiveAuthority
from mycelial.services.contracts import validate_record
from mycelial.services.disclosure_broker import (
    DisclosureBroker,
    DisclosureOffer,
    DisclosureScope,
    DisclosureStream,
    DisclosureTarget,
)
from mycelial.services.disclosure_client import DisclosureClient
from mycelial.services.goal_work import require_goal_work_publication
from mycelial.services.goals import GoalStore
from mycelial.services.history_retention import pin_history, require_history
from mycelial.services.network_client import NetworkClient
from mycelial.services.origins import OriginStore, RegisteredContent
from mycelial.services.pagination import DirectoryFilters
from mycelial.services.peer_access import require_peer
from mycelial.services.performance import PerformanceStore
from mycelial.services.policy import PolicySnapshot, PolicyStore
from mycelial.services.recovery_action_change_base import (
    RequesterActionChangePlan,
    action_change_id,
)
from mycelial.services.recovery_action_changes import PreparedActionChange
from mycelial.services.recovery_approval_consumption_types import ApprovalConsumptionPlan
from mycelial.services.recovery_child_change_types import (
    AttemptState,
    ChildOperation,
    ChildState,
    ParentBindingState,
)
from mycelial.services.recovery_child_changes import MAX_HISTORY_SUBJECTS, PreparedChild
from mycelial.services.recovery_first_bound import publish_first_bounds, record_id
from mycelial.services.recovery_quota_accounting import bind_quota_owner
from mycelial.services.recovery_records import (
    RecordAdmission,
    capture_unavailable,
    complete_record,
    mark_record_gap,
    optional_capture_gap,
    prepare_records,
    publish_records,
    require_record,
    verify_record_transaction,
)
from mycelial.services.recovery_work import acceptance_transaction
from mycelial.services.restore_gate import require_restored_class
from mycelial.services.settings import ServiceFault
from mycelial.services.store import ControlStore, charge, check_disk
from mycelial.services.wire import decode_body
from mycelial.services.work import WorkStore, digest, timestamp
from mycelial.services.work_client import WorkClient
from mycelial.work import allocation_binding, disclosure_content, request_context, work_terms

# R2 fields that an interrupted, re-issued retry may present with new values.
# The stable change key excludes them, so the retry reuses the first intent and
# keeps its original retry clock (and the first check expiry) instead of
# minting a fresh ``retryStartedAt``.
RETRY_FRESH_FIELDS: dict[str, Any] = {"search": {"retryStartedAt", "retryCheckExpiresAt"}}


@dataclass(frozen=True)
class WorkPeer:
    """Pin both work and disclosure transports to one configured recipient."""

    work: WorkClient
    disclosures: DisclosureClient


@dataclass(frozen=True)
class WorkSearchScope:
    """Bind an authenticated installed session to actual operation lineage and fixed bounds."""

    scope_id: UUID
    identity: AuthenticatedIdentity
    goal_id: UUID
    operation_id: UUID
    artifact_ids: frozenset[UUID]
    started_at: datetime
    accept_by: datetime
    input_due_by: datetime
    complete_by: datetime
    parent_task_id: UUID | None = None
    expected_contract: dict[str, Any] | None = None
    dispatch_guard: Callable[[Connection], None] | None = None


@dataclass(frozen=True)
class RetryCheck:
    """An installed safety adapter's exact request/contract-bound observation.

    This object is accepted only at the trusted compatibility seam. It is never
    decoded from worker/peer JSON. Conditional checks must evaluate the declared
    contract conditions; unknown evidence is not safe-to-repeat evidence.
    """

    request_id: UUID
    contract_sha256: str
    check_ref: dict[str, str]
    safe: bool
    expires_at: datetime


@dataclass(frozen=True)
class RetrySelection:
    """Bind one selected provider to its exact immutable contract and retry semantics."""

    provider: UUID
    reference: dict[str, Any]
    definition: dict[str, Any]

    def validate_replacement(self, replacement: RetrySelection) -> None:
        """Keep conditional safety local; another provider needs two safe declarations."""
        for selected in (self, replacement):
            validate_record("ContractRef", selected.reference)
            validate_record("CapabilityBody", selected.definition)
            if selected.reference["providerAgentId"] != str(selected.provider):
                raise ServiceFault("retry_provider_mismatch", 403)
            if digest(selected.definition) != selected.reference["sha256"]:
                raise ServiceFault("contract_unavailable", 403)
        if replacement.provider == self.provider and replacement.reference == self.reference:
            return
        if (
            self.definition["retrySafety"]["mode"] != "repeat_safe"
            or replacement.definition["retrySafety"]["mode"] != "repeat_safe"
            or any(
                self.definition[key] != replacement.definition[key]
                for key in (
                    "name",
                    "version",
                    "inputSchema",
                    "outputSchema",
                    "decisionMetadataSchema",
                    "supportedConstraints",
                )
            )
        ):
            raise ServiceFault("retry_contract_changed", 409)


# Bounded resumes of concurrently committed relays before a claimed send (N1).
DISPATCH_RESUMES = 2


class WorkRequester:
    """Keep a receipt, independent acceptance and possible execution distinct across restart."""

    def __init__(
        self,
        store: ControlStore,
        *,
        network: NetworkClient,
        peers: Mapping[UUID, WorkPeer],
        units: Mapping[UUID, AllocationClient],
        originals: Mapping[UUID, DisclosureClient],
        authority: LiveAuthority,
        context_authority: Callable[[Connection, object], WorkSearchScope] | None = None,
        compatibility_only: bool = False,
        parent_work: WorkStore | None = None,
    ) -> None:
        """Borrow finite operator-selected clients; received records never choose URLs or code."""
        if len(peers) > 64 or len(units) > 64 or len(originals) > 64:
            raise ValueError("too_many_work_authorities")
        if any(
            peer.work.provider != key
            or peer.disclosures.agent != key
            or str(peer.work.requester) != store.settings.instance_id
            for key, peer in peers.items()
        ) or any(client.agent != key for key, client in units.items()):
            raise ValueError("work_authority_binding_mismatch")
        self.store, self.network, self.authority = store, network, authority
        self.peers, self.units, self.originals = (
            MappingProxyType(dict(peers)),
            MappingProxyType(dict(units)),
            MappingProxyType(dict(originals)),
        )
        self.context_authority, self.compatibility_only = context_authority, compatibility_only
        if parent_work is not None and parent_work.store is not store:
            raise ValueError("parent_store_binding_mismatch")
        self.parent_work = parent_work
        self.goals, self.origins, self.policy = (
            GoalStore(store),
            OriginStore(store),
            PolicyStore(store),
        )
        self.approvals = ApprovalStore(store)
        self.performance = PerformanceStore(store)

    def _scope(
        self,
        connection: Connection,
        session: object,
        *,
        dispatch: bool = False,
        retry_authorization: bool = False,
    ) -> WorkSearchScope:
        if not self.compatibility_only or self.context_authority is None:
            raise ServiceFault("execution_boundary_unavailable", 403)
        self.goals.lock(connection)
        scope = self.context_authority(connection, session)
        require_peer(
            self.store,
            connection,
            scope.identity,
            "peer:work:request" if dispatch else "peer:task:read",
            agent=self.store.settings.instance_id,
        )
        if (
            len(scope.artifact_ids) > 64
            or any(
                value.tzinfo is None
                for value in (
                    scope.started_at,
                    scope.accept_by,
                    scope.input_due_by,
                    scope.complete_by,
                )
            )
            or not scope.started_at <= datetime.now(UTC)
            or not scope.accept_by <= scope.input_due_by <= scope.complete_by
        ):
            raise ServiceFault("context_unavailable", 403)
        if dispatch and scope.dispatch_guard is not None:
            scope.dispatch_guard(connection)
        if dispatch:
            self.store.require_quota_publication(connection)
            # S5: dispatch inherits only published attempt, decision and parent facts.
            self._child_history(connection, scope)
        if scope.parent_task_id is not None:
            parent = self._parent(connection, scope)
            if dispatch:
                view = parent["record"]
                if self.parent_work is None:
                    raise ServiceFault("parent_task_authority_unavailable", 403)
                self.parent_work.continuation(connection, parent)
                limits = self._limits(connection, scope)
                retry_record = self._load(connection, scope)
                retrying = retry_authorization or (
                    retry_record is not None and "retryOf" in retry_record["record"]
                )
                if (
                    view["lifecycle"] != "open"
                    or view["cancellation"]["state"] != "none"
                    or scope.complete_by
                    > datetime.fromisoformat(view["acceptedTerms"]["completeBy"])
                    or datetime.now(UTC) >= (scope.complete_by if retrying else scope.accept_by)
                    or any(
                        bound > scope.started_at + timedelta(seconds=limits[key])
                        for bound, key in (
                            (scope.accept_by, "acceptanceSeconds"),
                            (scope.input_due_by, "inputDeliverySeconds"),
                            (scope.complete_by, "completionSeconds"),
                        )
                    )
                ):
                    raise ServiceFault("parent_task_authority_unavailable", 403)
            return scope
        goal = self.goals.load(connection, scope.goal_id)
        self.goals.advance(connection, goal)
        if dispatch:
            record = goal["record"]
            if record["lifecycle"] not in {"active", "blocked"}:
                raise ServiceFault("goal_stopped", 403)
            self.goals.require_accounting(connection, scope.goal_id)
            self.policy.require_definition(
                connection, "goal_type", record["goalTypeRef"], pinned=True
            )
            limits = self.policy.limits(connection, [goal["inherited_limits"]])
            retry_record = self._load(connection, scope)
            retrying = retry_authorization or (
                retry_record is not None and "retryOf" in retry_record["record"]
            )
            if (
                datetime.now(UTC) >= (scope.complete_by if retrying else scope.accept_by)
                or any(
                    bound > scope.started_at + timedelta(seconds=limits[key])
                    for bound, key in (
                        (scope.accept_by, "acceptanceSeconds"),
                        (scope.input_due_by, "inputDeliverySeconds"),
                        (scope.complete_by, "completionSeconds"),
                    )
                )
                or (
                    "deadline" in record
                    and scope.complete_by > datetime.fromisoformat(record["deadline"])
                )
            ):
                raise ServiceFault("authority_expired", 403)
        return scope

    def _parent(self, connection: Connection, scope: WorkSearchScope) -> dict[str, Any]:
        if self.parent_work is None or scope.parent_task_id is None:
            raise ServiceFault("parent_task_authority_unavailable", 403)
        parent = self.parent_work.cancellation.load(connection, scope.parent_task_id)
        self.parent_work._advance_task(connection, parent)
        # R4/S5: an unpublished binding, cancellation or settlement of the parent
        # leaves its inherited deadline and limits unproven.
        self.store.child.require(connection, "work_tasks", scope.parent_task_id)
        if parent["record"]["acceptedTerms"]["rootGoalRef"]["goalId"] != str(scope.goal_id):
            raise ServiceFault("parent_task_authority_unavailable", 403)
        return parent

    def _root(self, connection: Connection, scope: WorkSearchScope) -> dict[str, str]:
        if scope.parent_task_id is not None:
            return dict(self._parent(connection, scope)["record"]["acceptedTerms"]["rootGoalRef"])
        return {"agentId": self.store.settings.instance_id, "goalId": str(scope.goal_id)}

    @staticmethod
    def _key(scope: WorkSearchScope) -> dict[str, UUID]:
        return {"goal": scope.goal_id, "operation": scope.operation_id}

    def _load(self, connection: Connection, scope: WorkSearchScope) -> dict[str, Any] | None:
        row = (
            connection.execute(
                text(
                    "SELECT * FROM control.work_searches WHERE goal_id=:goal "
                    "AND operation_id=:operation"
                ),
                self._key(scope),
            )
            .mappings()
            .one_or_none()
        )
        if row is None:
            return None
        record = dict(row["record"])
        if (
            row["scope_id"] != scope.scope_id
            or record.get("parentTaskRef")
            != (
                {"agentId": self.store.settings.instance_id, "taskId": str(scope.parent_task_id)}
                if scope.parent_task_id is not None
                else None
            )
            or row["artifact_id"] not in scope.artifact_ids
            or record["principalId"] != str(scope.identity.principal_id)
            or any(
                record[key] != timestamp(value)
                for key, value in (
                    ("startedAt", scope.started_at),
                    ("acceptBy", scope.accept_by),
                    ("inputDueBy", scope.input_due_by),
                    ("completeBy", scope.complete_by),
                )
            )
        ):
            raise ServiceFault("context_unavailable", 403)
        return {**dict(row), "record": record}

    def _attempt(self, connection: Connection, action: UUID) -> dict[str, Any]:
        row = (
            connection.execute(
                text(
                    "SELECT a.*,p.message,p.contract,s.artifact_id AS source_id "
                    "FROM control.work_attempts a LEFT JOIN "
                    "payload.work_attempts p USING(action_id) "
                    "JOIN control.work_searches s USING(goal_id,operation_id) "
                    "WHERE action_id=:action"
                ),
                {"action": action},
            )
            .mappings()
            .one_or_none()
        )
        if row is None:
            raise ServiceFault("context_unavailable", 403)
        require_record(self.store, connection, "work_attempt", str(action))
        require_history(
            connection,
            row["created_at"],
            pinned=row["history_delete_by"],
            local_seconds=self.store.settings.history_retention_seconds,
            origin=row["source_id"],
        )
        if row["message"] is None or row["contract"] is None:
            raise ServiceFault("content_expired", 410)
        return {**dict(row), "record": dict(row["record"])}

    @staticmethod
    def _save(connection: Connection, row: dict[str, Any], *, attempt: bool = False) -> None:
        encoded = rfc8785.dumps(row["record"])
        if len(encoded) > 12288:
            raise ServiceFault("payload_too_large", 413)
        statement = (
            "UPDATE control.work_attempts SET record=CAST(:record AS jsonb),"
            "recovery_action_change_id=coalesce(:change,recovery_action_change_id) "
            "WHERE action_id=:action"
            if attempt
            else "UPDATE control.work_searches SET record=CAST(:record AS jsonb) WHERE "
            "goal_id=:goal AND operation_id=:operation"
        )
        connection.execute(
            text(statement),
            {
                "record": encoded.decode(),
                "action": row.get("action_id"),
                "change": row.get("recovery_action_change_id"),
                "goal": row["goal_id"],
                "operation": row["operation_id"],
            },
        )

    @staticmethod
    def _view(row: dict[str, Any]) -> dict[str, Any]:
        return {
            key: value
            for key, value in row["record"].items()
            if key
            not in {"principalId", "actionId", "startedAt", "triedProviders", "retryStartedAt"}
        }

    # -- Ticket 46 child capture (R1-R4, N1, N2, S5) -------------------------------
    #
    # Each owning transition below prepares an independently durable intent under
    # the goal lock before its SQL runs, saves the immutable relay in the same
    # transaction and publishes the signed terminal after commit, before any
    # acknowledgement or dependent fresh use. With capture inactive none of these
    # helpers changes a row, so legacy behaviour is unchanged.

    @staticmethod
    def _attempt_state(search: dict[str, Any], attempt: dict[str, Any]) -> AttemptState:
        """Project the closed, typed facts of one outgoing attempt.

        Only identities, digests, counters, closed states and original clocks are
        copied. The message body, decision metadata, contract and any provider
        explanation stay in their protected rows.
        """
        found, record = search["record"], attempt["record"]
        payload = attempt["message"]["payload"]
        retry_contract = found.get("retryContract")
        retry_check = found.get("retryCheck")
        unit = payload.get("requestUnitRef")
        parent = found.get("parentTaskRef")
        task = record.get("decisionTaskId")
        if task is None and record["state"] == "accepted" and "taskRef" in found:
            task = found["taskRef"]["taskId"]
        try:
            return AttemptState.model_validate(
                {
                    "actionId": str(attempt["action_id"]),
                    "requestId": str(attempt["request_id"]),
                    "providerId": str(attempt["provider_id"]),
                    "goalId": str(attempt["goal_id"]),
                    "operationId": str(attempt["operation_id"]),
                    "scopeId": str(search["scope_id"]),
                    "rootGoalAgentId": payload["rootGoalRef"]["agentId"],
                    "rootGoalId": payload["rootGoalRef"]["goalId"],
                    "parentTaskId": None if parent is None else parent["taskId"],
                    "state": record["state"],
                    "messageSha256": record["messageSha256"],
                    "policyActivationId": record["policyActivationId"],
                    "policyRevision": record["policyRevision"],
                    "search": {
                        "state": found["state"],
                        "candidateCount": found["candidateCount"],
                        "requestCount": found["requestCount"],
                        "attemptsUsed": found["attemptsUsed"],
                        "startedAt": found["startedAt"],
                        "acceptBy": found["acceptBy"],
                        "inputDueBy": found["inputDueBy"],
                        "completeBy": found["completeBy"],
                        "retryOf": found.get("retryOf"),
                        "retryStartedAt": found.get("retryStartedAt"),
                        "retryContractSha256": (
                            None if retry_contract is None else digest(retry_contract)
                        ),
                        "retryCheckExpiresAt": (
                            None if retry_check is None else retry_check["expiresAt"]
                        ),
                        "retryProviderId": found.get("retryProvider"),
                    },
                    "allocationId": None if unit is None else unit["allocationId"],
                    "termsSha256": digest(record["terms"]) if "terms" in record else None,
                    "approvalId": record.get("approvalId"),
                    "claimId": record.get("claimId"),
                    "dispatchedAt": record.get("dispatchedAt"),
                    # A spent claim stays charged in the evidence. A refund is
                    # visible only as the authenticated decrement of attemptsUsed.
                    "attemptCharged": "claimId" in record,
                    "taskId": task,
                    "decision": record.get("decision"),
                    "decisionRevision": record.get("decisionRevision"),
                    "decisionAuthenticated": record.get("decisionAuthenticated", False),
                }
            )
        except KeyError, TypeError, ValidationError:
            # Rows that cannot be described by closed facts never gain fresh use.
            raise ServiceFault("journal_capture_pending") from None

    def _binding_state(
        self,
        connection: Connection,
        parent: dict[str, Any],
        child: tuple[UUID, UUID, datetime] | None = None,
    ) -> ParentBindingState:
        """Pin the parent acceptance, inherited limits and deadline a child inherits."""
        acceptance = acceptance_transaction(connection, parent["task_id"])
        if acceptance is None:
            # Without the retained parent acceptance there is nothing to inherit from.
            raise ServiceFault("journal_capture_pending")
        inherited = connection.execute(
            text("SELECT inherited FROM control.task_limits WHERE task_id=:task"),
            {"task": parent["task_id"]},
        ).scalar_one_or_none()
        view = parent["record"]
        try:
            return ParentBindingState.model_validate(
                {
                    "parentTaskId": str(parent["task_id"]),
                    "parentRevision": view["revision"],
                    "parentAcceptanceTransactionId": str(acceptance),
                    "inheritedLimitsSha256": digest(inherited),
                    "parentCompleteBy": view["acceptedTerms"]["completeBy"],
                    "childrenStopState": view["cancellation"].get("childrenStopState", "none"),
                    "childActionId": None if child is None else str(child[0]),
                    "childRequestId": None if child is None else str(child[1]),
                    "childCompleteBy": None if child is None else timestamp(child[2]),
                }
            )
        except KeyError, TypeError, ValidationError:
            # Includes a child deadline later than the parent's: never extended.
            raise ServiceFault("journal_capture_pending") from None

    def _child_change(
        self,
        connection: Connection,
        operation: ChildOperation,
        subject: UUID,
        before: ChildState | None,
        after: ChildState,
        *,
        fresh: set[str] | dict[str, Any] | None = None,
    ) -> tuple[PreparedChild | None, ChildState]:
        """Reserve one stable child intent and return the result to commit.

        The key is derived from the operation, the prior state and the result
        without its ``fresh`` fields (claim IDs, dispatch and retry clocks or a
        new approval ID). An exact retry after an interruption before the owning
        SQL therefore reuses the same intent and gets back the original
        identities and clocks instead of minting new ones.
        """
        stable = after.model_dump(mode="json", exclude=fresh)
        key = uuid5(
            subject,
            "mycelial-child-v1:"
            + digest(
                [
                    operation,
                    None if before is None else before.model_dump(mode="json"),
                    stable,
                ]
            ),
        )
        prepared = self.store.child.prepare(
            connection, operation, subject, key, before, proposal=after
        )
        if prepared is None:
            return None, after
        original = prepared.plan.proposal
        if original is None or original.model_dump(mode="json", exclude=fresh) != stable:
            raise ServiceFault("conflict", 409)
        return prepared, original

    def _child_history(self, connection: Connection, scope: WorkSearchScope) -> None:
        """S5: deny while any retained change of this operation or its parent is unproven.

        The scan names every attempt of the operation plus the parent task. Both
        the subject query and the relay scan are bounded; exceeding the bound
        denies instead of checking a prefix.
        """
        if not self.store.child.active(connection):
            return
        actions = (
            connection.execute(
                text(
                    "SELECT action_id FROM control.work_attempts WHERE goal_id=:goal "
                    "AND operation_id=:operation ORDER BY created_at,action_id LIMIT :limit"
                ),
                {**self._key(scope), "limit": MAX_HISTORY_SUBJECTS + 1},
            )
            .scalars()
            .all()
        )
        subjects: list[tuple[Any, UUID]] = [("work_attempts", action) for action in actions]
        if scope.parent_task_id is not None:
            subjects.append(("work_tasks", scope.parent_task_id))
        self.store.child.require_child_history(connection, subjects)

    def _resume_child(self, session: object) -> None:
        """Publish committed but unacknowledged relays of this operation and its parent.

        Besides the attempts' own (R) and the parent's (S) relays, this covers the
        root ``goal_work`` relays of the same attempts: the root tracker commits
        them independently, and ``_guard`` denies while one is unpublished.
        This only completes custody of changes whose owning SQL already committed;
        it never repeats a mutation and grants no authority by itself. It runs
        before the authenticated scope checks because those checks deny while the
        same proof is pending.
        """
        if not self.compatibility_only or self.context_authority is None:
            raise ServiceFault("execution_boundary_unavailable", 403)
        with self.store.pools.ordinary.begin() as connection:
            if not self.store.child.active(connection):
                return
            scope = self.context_authority(connection, session)
            pending = connection.execute(
                text(
                    "SELECT DISTINCT family,subject FROM control.recovery_child_changes "
                    "WHERE terminal_receipt IS NULL AND ((family IN ('work_attempts','goal_work') "
                    "AND subject IN "
                    "(SELECT action_id FROM control.work_attempts WHERE goal_id=:goal "
                    "AND operation_id=:operation)) OR (family='work_tasks' "
                    "AND subject=CAST(:parent AS uuid))) LIMIT :limit"
                ),
                {
                    **self._key(scope),
                    "parent": scope.parent_task_id,
                    "limit": MAX_HISTORY_SUBJECTS,
                },
            ).all()
        for family, subject in pending:
            self.store.child.publish_scope(family, subject)

    def _guard(
        self,
        connection: Connection,
        scope: WorkSearchScope,
        search: dict[str, Any],
        attempt: dict[str, Any],
        *,
        repeating: bool = False,
    ) -> PolicySnapshot:
        # S5: every guarded use of an attempt needs its and its parent's history proven.
        self._child_history(connection, scope)
        # N4: root goal-work controls (close, withdraw, cancel) must be published
        # before the closed check below may be trusted.
        require_goal_work_publication(self.store, connection, attempt["action_id"])
        closed = connection.execute(
            text(
                "SELECT 1 FROM control.goal_work WHERE action_id=:id AND "
                "(record->>'withdrawalState'<>'none' OR record->>'cancelRequested'='true')"
            ),
            {"id": attempt["action_id"]},
        ).scalar_one_or_none()
        if closed is not None and not repeating:
            raise ServiceFault("goal_request_closed", 403)
        # Retry authorisation inspects the old attempt but creates a distinct
        # request/unit. Its current goal, safety, policy and budget checks still
        # apply; it must not revive the original closed request.
        source = self.origins.load(connection, search["artifact_id"])
        if scope.parent_task_id is not None:
            provenance = self._parent(connection, scope)["provenance"]
            bindings = (
                (provenance["request"], provenance["input"])
                if "request" in provenance
                else (provenance,)
            )
            retained = {rfc8785.dumps(origin) for origin in source.retention["originRefs"]}
            if any(
                rfc8785.dumps(origin) not in retained
                for binding in bindings
                for origin in binding["originRefs"]
            ):
                raise ServiceFault("delegation_origins_missing", 403)
        message, record = attempt["message"], attempt["record"]
        self._require_claim(connection, attempt)
        if message is None or attempt["contract"] is None:
            raise ServiceFault("context_unavailable", 403)
        if not repeating and datetime.now(UTC) >= datetime.fromisoformat(
            message["payload"]["acceptBy"]
        ):
            raise ServiceFault("authority_expired", 403)
        retry_check = search["record"].get("retryCheck")
        if (
            not repeating
            and retry_check is not None
            and datetime.now(UTC) >= datetime.fromisoformat(retry_check["expiresAt"])
        ):
            raise ServiceFault("retry_safety_expired", 403)
        if (
            message is None
            or digest(message) != record["messageSha256"]
            or attempt["contract"] is None
            or digest(attempt["contract"]) != message["payload"]["capabilityRef"]["sha256"]
            or not source.control_retention_allowed
            or digest(disclosure_content(message)) != hashlib.sha256(source.data).hexdigest()
        ):
            raise ServiceFault("context_unavailable", 403)
        ref = message["payload"]["capabilityRef"]
        if scope.expected_contract is not None and ref != scope.expected_contract:
            raise ServiceFault("contract_unavailable", 403)
        if (
            len(rfc8785.dumps(message["payload"]["decisionMetadata"]))
            > self._limits(connection, scope)["metadataBytes"]
        ):
            raise ServiceFault("payload_too_large", 413)
        self.policy.require_inline_input(connection, self._purpose(message))
        snapshot = self.policy.decide(
            connection,
            "work.request",
            {
                "/data/classification": source.retention["classification"],
                "/identity/ownerId": self.store.settings.owner_id,
                "/identity/agentId": self.store.settings.instance_id,
                "/recipient/agentId": str(attempt["provider_id"]),
                "/context/completeBy": timestamp(scope.complete_by),
                **{f"/contract/{key}": ref[key] for key in ("name", "version", "sha256")},
            },
        )
        if (
            str(snapshot.activation_id) != record["policyActivationId"]
            or snapshot.revision != record["policyRevision"]
        ):
            raise ServiceFault("policy_changed", 403)
        if snapshot.decision.effect == "require_approval":
            identifier = record.get("approvalId")
            if identifier is not None:
                if "claimId" in record:
                    self.approvals.assert_consumed(
                        connection,
                        UUID(identifier),
                        self._binding(attempt),
                        UUID(record["claimId"]),
                        approval_seconds=self._limits(connection, scope)["approvalSeconds"],
                    )
                elif self.approvals.inspect(connection, UUID(identifier))["state"] not in {
                    "pending",
                    "granted",
                }:
                    raise ServiceFault("approval_unavailable", 403)
        else:
            self.policy.assert_current(connection, snapshot)
        return snapshot

    def _limits(self, connection: Connection, scope: WorkSearchScope) -> dict[str, Any]:
        if scope.parent_task_id is not None and self.parent_work is not None:
            return self.parent_work.inherited_limits(connection, scope.parent_task_id)
        goal = self.goals.load(connection, scope.goal_id)
        return self.policy.limits(connection, [goal["inherited_limits"]])

    @staticmethod
    def _claim_digest(record: dict[str, Any]) -> str:
        """Hash the spent request facts that remain after a peer settles it."""
        return digest([record["claimId"], record["dispatchedAt"], record["messageSha256"]])

    def _require_claim(self, connection: Connection, attempt: dict[str, Any]) -> None:
        marker = attempt.get("recovery_action_change_id")
        if marker is not None:
            self.store.actions.require(
                connection,
                "work_attempts",
                attempt["action_id"],
                change_id=marker,
                after_sha256=self._claim_digest(attempt["record"]),
            )

    def _prepare_claim(
        self,
        connection: Connection,
        attempt: dict[str, Any],
        claim: UUID,
        attempts: int,
        dispatched_at: str,
        approval: ApprovalConsumptionPlan | None,
    ) -> PreparedActionChange:
        action = attempt["action_id"]
        plan = RequesterActionChangePlan(
            changeId=str(action_change_id(action, "requester_claim")),
            subjectId=str(action),
            requestSha256=attempt["record"]["messageSha256"],
            beforeSha256=digest(attempt["record"]),
            occurredAt=dispatched_at,
            goalId=str(attempt["goal_id"]),
            requestId=str(attempt["request_id"]),
            operationId=str(attempt["operation_id"]),
            recipientId=str(attempt["provider_id"]),
            claimId=str(claim),
            acceptBy=attempt["message"]["payload"]["acceptBy"],
            attemptsBefore=attempts,
            approval=approval,
        )
        prepared = self.store.actions.prepare(connection, plan)
        if prepared is None:
            raise ServiceFault("journal_capture_pending")
        return prepared

    def _binding(self, attempt: dict[str, Any]) -> dict[str, Any]:
        message = attempt["message"]
        request = message["payload"]
        ref = request["capabilityRef"]
        return {
            "ownerId": self.store.settings.owner_id,
            "agentId": self.store.settings.instance_id,
            "actionId": str(attempt["action_id"]),
            "context": request_context(request),
            "recipientRef": (
                f"work:{attempt['provider_id']}:{ref['name']}:{ref['version']}:{ref['sha256']}"
            ),
            "operationKind": "work.request",
            "parametersSha256": digest(request),
            "dataSha256": digest(disclosure_content(message)),
            "policyRef": attempt["record"]["policyRef"],
            "authorityEndsAt": request["acceptBy"],
        }

    @staticmethod
    def _purpose(message: dict[str, Any]) -> str:
        return (
            "work.request.inline"
            if message["payload"]["inputDelivery"]["mode"] == "inline"
            else "work.request.metadata"
        )

    def _original_control(
        self, scope: WorkSearchScope, message: dict[str, Any], source: RegisteredContent
    ) -> None:
        """Resolve every owner's minimal-retention consent before local intent or accounting.

        Requests carry only bounded control bindings to their configured original
        authorities. A source creates a decision only after its owner's separate
        consent. Pending sharing approval permits retaining bookkeeping, never
        protected delivery. The inner disclosure broker later obtains these same
        idempotent decisions and rechecks all live claims before releasing bytes.
        """
        binding = {
            "actionId": message["messageId"],
            "transferId": message["messageId"],
            "senderAgentId": message["senderAgentId"],
            "recipientAgentId": message["recipientAgentId"],
            "context": request_context(message["payload"]),
            "dataSha256": hashlib.sha256(source.data).hexdigest(),
            "purpose": self._purpose(message),
            "deleteBy": source.retention["deleteBy"],
            "completeBy": timestamp(
                min(
                    datetime.fromisoformat(message["payload"]["acceptBy"]),
                    datetime.fromisoformat(source.retention["deleteBy"]),
                )
            ),
        }
        for origin in source.retention["originRefs"]:
            client = self.originals.get(UUID(origin["authorityAgentId"]))
            if client is None:
                raise ServiceFault("disclosure_authority_unavailable")
            decision = client.request({**binding, "originRef": origin})
            if decision["state"] not in {"approved", "pending"}:
                raise ServiceFault("disclosure_unavailable", 403)

    def start(self, session: object, artifact: UUID, name: str) -> dict[str, Any]:
        """Discover an exact contract before spending; a fresh request ID cannot reset lineage."""
        try:
            self._resume_child(session)
            with self.store.pools.ordinary.begin() as connection:
                scope = self._scope(connection, session, dispatch=True)
                prior = self._load(connection, scope)
                if prior is not None:
                    if prior["artifact_id"] != artifact or prior["name"] != name:
                        raise ServiceFault("conflict", 409)
                elif artifact not in scope.artifact_ids:
                    raise ServiceFault("context_unavailable", 403)
            if prior is not None and prior["record"]["state"] != "seeking":
                return self.advance(session)
            tried = set(prior["record"].get("triedProviders", [])) if prior is not None else set()
            retry_provider = prior["record"].get("retryProvider") if prior is not None else None
            with self.store.pools.ordinary.begin() as connection:
                scope = self._scope(connection, session, dispatch=True)
                limits = self._limits(connection, scope)
                exhausted = (
                    prior is not None
                    and prior["record"]["candidateCount"] >= limits["candidateProviderLimit"]
                )
                if prior is not None and exhausted and retry_provider not in tried:
                    current = self._load(connection, scope)
                    if (
                        current is None
                        or current["record"]["actionId"] != prior["record"]["actionId"]
                    ):
                        raise ServiceFault("conflict", 409)
                    current["record"].update(state="unfulfilled", reason="candidate_limit")
                    self._save(connection, current)
                    return self._view(current)
            with self.store.pools.ordinary.begin() as connection:
                self._scope(connection, session, dispatch=True)
                selection_cursor, candidate_order = self.performance.rotation(
                    connection, name, tuple(self.peers)
                )
            selected = None
            # Exact per-agent queries avoid silently ignoring configured providers
            # beyond a directory page. Configuration bounds this search to 64 peers.
            for candidate in candidate_order:
                if (retry_provider is not None and str(candidate) != retry_provider) or (
                    retry_provider is None and str(candidate) in tried
                ):
                    continue
                candidates = self.network.directory(
                    filters=DirectoryFilters(
                        agent_id=candidate, name=name, availability="available"
                    )
                )
                selected = next(
                    (
                        (entry, ref)
                        for entry in candidates["entries"]
                        if entry["apiBaseUri"] == self.peers[candidate].work.origin
                        for ref in entry["capabilityRefs"]
                        if ref["name"] == name
                        and (scope.expected_contract is None or ref == scope.expected_contract)
                    ),
                    None,
                )
                if selected is not None:
                    break
            if selected is None:
                if prior is None:
                    raise ServiceFault("no_eligible_provider", 409)
                with self.store.pools.ordinary.begin() as connection:
                    scope = self._scope(connection, session)
                    current = self._load(connection, scope)
                    if (
                        current is None
                        or current["record"]["actionId"] != prior["record"]["actionId"]
                    ):
                        raise ServiceFault("conflict", 409)
                    current["record"].update(state="unfulfilled", reason="no_eligible_provider")
                    self._save(connection, current)
                    return self._view(current)
            entry, ref = selected
            definition: dict[str, Any] = dict(self.network.capability(ref).publication()["body"])
            provider = UUID(entry["agentId"])
            action = record_id(
                "work_attempt",
                self.store.settings.instance_id,
                [
                    str(scope.goal_id),
                    str(scope.operation_id),
                    str(provider),
                    prior["record"]["actionId"] if prior else None,
                ],
            )
            request = record_id("work_request", self.store.settings.instance_id, str(action))
            if ref["providerAgentId"] != str(provider):
                raise ServiceFault("invalid_service_response")
            with self.store.pools.ordinary.begin() as connection:
                scope = self._scope(connection, session, dispatch=True)
                current = self._load(connection, scope)
                if (prior is None and current is not None) or (
                    prior is not None
                    and (
                        current is None
                        or current["record"]["state"] != "seeking"
                        or current["record"]["actionId"] != prior["record"]["actionId"]
                    )
                ):
                    raise ServiceFault("conflict", 409)
                if prior is not None and "retryContract" in prior["record"]:
                    previous_attempt = self._attempt(connection, UUID(prior["record"]["actionId"]))
                    previous_definition = previous_attempt["contract"]
                    previous_ref = previous_attempt["message"]["payload"]["capabilityRef"]
                    if previous_definition is None:
                        raise ServiceFault("contract_unavailable", 403)
                    RetrySelection(
                        previous_attempt["provider_id"], previous_ref, previous_definition
                    ).validate_replacement(RetrySelection(provider, dict(ref), definition))
                source = self.origins.load(connection, artifact)
                content = decode_body(source.data)
                if set(content) != {"decisionMetadata", "inputDelivery", "constraints"}:
                    raise ServiceFault("invalid_request", 400)
                validate_record("InputDelivery", content["inputDelivery"])
                validate_instance(definition["decisionMetadataSchema"], content["decisionMetadata"])
                validate_instance(definition["supportedConstraints"], content["constraints"])
                payload = {
                    **content,
                    "requestId": str(request),
                    "operationId": str(scope.operation_id),
                    "rootGoalRef": self._root(connection, scope),
                    "capabilityRef": ref,
                    "acceptBy": timestamp(scope.accept_by),
                    "completeBy": timestamp(scope.complete_by),
                }
                if scope.parent_task_id is not None:
                    payload["parentTaskRef"] = {
                        "agentId": self.store.settings.instance_id,
                        "taskId": str(scope.parent_task_id),
                    }
                if prior is not None and "retryOf" in prior["record"]:
                    limits = self._limits(connection, scope)
                    retry_started = prior["record"].get("retryStartedAt")
                    if retry_started is None and self.store.settings.recovery_journal_profile:
                        raise ServiceFault("retry_capture_unavailable", 409)
                    created = (
                        datetime.fromisoformat(retry_started)
                        if retry_started is not None
                        else datetime.now(UTC)
                    )
                    payload["acceptBy"] = timestamp(
                        min(
                            created + timedelta(seconds=limits["acceptanceSeconds"]),
                            scope.complete_by,
                        )
                    )
                if (
                    content["inputDelivery"]["mode"] == "deferred"
                    and content["inputDelivery"]["inputRequired"]
                ):
                    payload["inputDueBy"] = timestamp(scope.input_due_by)
                    if prior is not None and "retryOf" in prior["record"]:
                        payload["inputDueBy"] = timestamp(
                            min(
                                created + timedelta(seconds=limits["inputDeliverySeconds"]),
                                scope.complete_by,
                            )
                        )
                else:
                    validate_instance(
                        definition["inputSchema"], content["inputDelivery"].get("input")
                    )
                message: dict[str, Any] = {
                    "protocolVersion": "1",
                    "kind": "work.request",
                    "messageId": str(action),
                    "sentAt": timestamp(
                        created
                        if prior is not None and "retryOf" in prior["record"]
                        else scope.started_at
                    ),
                    "networkId": self.store.settings.network_id,
                    "senderAgentId": self.store.settings.instance_id,
                    "recipientAgentId": str(provider),
                    "payload": payload,
                }
                # Validate the complete shape and body/depth bounds before any
                # authority I/O or accounting. This temporary UUID-width placeholder
                # is never persisted, sent or treated as an issued request unit.
                validation_only = {
                    **message,
                    "payload": {
                        **payload,
                        "requestUnitRef": {
                            "authorityAgentId": payload["rootGoalRef"]["agentId"],
                            "goalId": str(scope.goal_id),
                            "allocationId": str(request),
                        },
                    },
                }
                validate_record("ProtocolMessage", decode_body(rfc8785.dumps(validation_only)))
                active, _ = self.policy.current(connection, "policy")
                record: dict[str, Any] = {
                    "state": "preparing",
                    "messageSha256": digest(message),
                    "policyActivationId": active["activationId"],
                    "policyRevision": active["revision"],
                    "policyRef": active["definitionRef"],
                }
                attempt: dict[str, Any] = {
                    "action_id": action,
                    "provider_id": provider,
                    "request_id": request,
                    "goal_id": scope.goal_id,
                    "operation_id": scope.operation_id,
                    "record": record,
                    "message": message,
                    "contract": definition,
                }
                search: dict[str, Any] = {
                    "goal_id": scope.goal_id,
                    "operation_id": scope.operation_id,
                    "scope_id": scope.scope_id,
                    "artifact_id": artifact,
                    "name": name,
                    "record": {
                        "state": "pending",
                        "principalId": str(scope.identity.principal_id),
                        "actionId": str(action),
                        "candidateCount": (prior["record"]["candidateCount"] if prior else 0)
                        + int(str(provider) not in tried),
                        "requestCount": (prior["record"]["requestCount"] if prior else 0) + 1,
                        "triedProviders": sorted(tried | {str(provider)}),
                        "attemptsUsed": prior["record"]["attemptsUsed"] if prior else 0,
                        "startedAt": timestamp(scope.started_at),
                        "acceptBy": timestamp(scope.accept_by),
                        "inputDueBy": timestamp(scope.input_due_by),
                        "completeBy": timestamp(scope.complete_by),
                    },
                }
                if prior is not None:
                    for key in ("retryContract", "retryCheck", "retryOf", "retryStartedAt"):
                        if key in prior["record"]:
                            search["record"][key] = prior["record"][key]
                if scope.parent_task_id is not None:
                    search["record"]["parentTaskRef"] = payload["parentTaskRef"]
                self._guard(connection, scope, search, attempt)
            # Do not hold a local mutation lock across original-authority I/O.
            # No local intent/proposal/unit may precede ALL original consents.
            self._original_control(scope, message, source)
            records = (
                RecordAdmission(
                    "work_attempt",
                    str(action),
                    digest(
                        {"scopeId": str(scope.scope_id), "message": message, "contract": definition}
                    ),
                    2097152,
                    (scope.complete_by, datetime.fromisoformat(source.retention["deleteBy"])),
                    source.retention,
                ),
            )

            def authorize(connection: Connection) -> None:
                fresh_scope = self._scope(connection, session, dispatch=True)
                self._guard(connection, fresh_scope, search, attempt)

            prepare_records(self.store, records, authorize)
            with self.store.pools.ordinary.begin() as connection:
                scope = self._scope(connection, session, dispatch=True)
                current = self._load(connection, scope)
                if (prior is None and current is not None) or (
                    prior is not None
                    and (
                        current is None
                        or current["record"]["state"] != "seeking"
                        or current["record"]["actionId"] != prior["record"]["actionId"]
                    )
                ):
                    raise ServiceFault("conflict", 409)
                if (
                    search["record"]["candidateCount"]
                    > self._limits(connection, scope)["candidateProviderLimit"]
                ):
                    raise ServiceFault("candidate_limit", 409)
                self._guard(connection, scope, search, attempt)
                # R1: the first outgoing attempt binds its deterministic action and
                # request IDs, original clocks and counters before any row exists.
                started: PreparedChild | None = None
                started_state: ChildState | None = None
                if self.store.child.active(connection):
                    started_state = self._attempt_state(search, attempt)
                    started, started_state = self._child_change(
                        connection, "attempt_started", action, None, started_state
                    )
                bind_quota_owner(
                    connection, uuid5(action, "work-request-attempt"), records[0].binding
                )
                self.performance.used(connection, name, provider, expected=selection_cursor)
                charge(
                    connection,
                    32768,
                    len(rfc8785.dumps(message)) + len(rfc8785.dumps(definition)) + 65536,
                )
                if prior is None:
                    connection.execute(
                        text(
                            "INSERT INTO control.work_searches VALUES "
                            "(:goal,:operation,:scope,:artifact,:name,CAST(:record AS jsonb))"
                        ),
                        {
                            **self._key(scope),
                            "scope": scope.scope_id,
                            "artifact": artifact,
                            "name": name,
                            "record": rfc8785.dumps(search["record"]).decode(),
                        },
                    )
                else:
                    self._save(connection, search)
                created_at = datetime.now(UTC)
                history_delete_by = pin_history(
                    connection, created_at, self.store.settings.history_retention_seconds
                )
                first_until = complete_record(
                    self.store,
                    connection,
                    "work_attempt",
                    str(action),
                    rfc8785.dumps({"message": message, "contract": definition}),
                    {"scopeId": str(scope.scope_id), "sourceId": str(artifact)},
                    until=history_delete_by,
                )
                if first_until is not None:
                    history_delete_by = min(history_delete_by, first_until)
                connection.execute(
                    text(
                        "INSERT INTO control.work_attempts(action_id,goal_id,operation_id,"
                        "provider_id,request_id,record,created_at,history_delete_by) VALUES "
                        "(:action,:goal,:operation,:provider,:request,CAST(:record AS jsonb),"
                        ":created,:deadline)"
                    ),
                    {
                        **self._key(scope),
                        "action": action,
                        "provider": provider,
                        "request": request,
                        "record": rfc8785.dumps(record).decode(),
                        "created": created_at,
                        "deadline": history_delete_by,
                    },
                )
                connection.execute(
                    text(
                        "INSERT INTO payload.work_attempts VALUES "
                        "(:action,CAST(:message AS jsonb),CAST(:contract AS jsonb))"
                    ),
                    {
                        "action": action,
                        "message": rfc8785.dumps(message).decode(),
                        "contract": rfc8785.dumps(definition).decode(),
                    },
                )
                if started_state is not None:
                    self.store.child.save(connection, started, started_state)
                bound: PreparedChild | None = None
                if scope.parent_task_id is not None and self.parent_work is not None:
                    parent = self._parent(connection, scope)
                    # R4: bind the child to the parent's accepted transaction,
                    # inherited limits and deadline before the parent revision moves.
                    capture = self.store.child.active(connection)
                    binding_before = self._binding_state(connection, parent) if capture else None
                    self.parent_work.cancellation.children_state(connection, parent)
                    parent["record"]["revision"] += 1
                    binding_after: ChildState | None = None
                    if binding_before is not None:
                        binding_after = self._binding_state(
                            connection, parent, (action, request, scope.complete_by)
                        )
                        bound, binding_after = self._child_change(
                            connection,
                            "child_bound",
                            scope.parent_task_id,
                            binding_before,
                            binding_after,
                        )
                    self.parent_work._save_task(connection, parent)
                    if binding_after is not None:
                        self.store.child.save(connection, bound, binding_after)
            publish_records(self.store, records)
            # Publish before advance allocates or otherwise uses the new attempt.
            for prepared in (started, bound):
                if prepared is not None:
                    self.store.child.publish(prepared.key)
            return self.advance(session)
        except SQLAlchemyError:
            raise ServiceFault("storage_unavailable") from None

    def retry(
        self,
        session: object,
        expected_request: UUID,
        *,
        provider: UUID | None = None,
        check: RetryCheck | None = None,
    ) -> dict[str, Any]:
        """Authorise a distinct request/unit without resetting operation counters or time.

        A repeat-safe declaration supplies safety only. Current policy, approval,
        capacity and allocation checks still run on the fresh request. Conditional
        safety requires an installed, exact-bound check; no-automatic-repeat stays
        blocked. Unknown old execution and its root reservation remain untouched.
        """
        self._resume_child(session)
        authorized: PreparedChild | None = None
        with self.store.pools.ordinary.begin() as connection:
            scope = self._scope(connection, session, dispatch=True, retry_authorization=True)
            search = self._load(connection, scope)
            if search is None:
                raise ServiceFault("not_found", 404)
            attempt = self._attempt(connection, UUID(search["record"]["actionId"]))
            if attempt["request_id"] != expected_request:
                raise ServiceFault("conflict", 409)
            if search["record"]["state"] != "seeking":
                if search["record"]["state"] not in {"accepted", "uncertain", "unfulfilled"}:
                    raise ServiceFault("retry_unavailable", 409)
                self._guard(connection, scope, search, attempt, repeating=True)
                definition = attempt["contract"]
                if definition is None:
                    raise ServiceFault("contract_unavailable", 403)
                safety = definition["retrySafety"]["mode"]
                evidence = None
                if safety == "conditional":
                    if (
                        check is None
                        or not check.safe
                        or check.request_id != expected_request
                        or check.contract_sha256
                        != attempt["message"]["payload"]["capabilityRef"]["sha256"]
                        or check.expires_at.tzinfo is None
                        or datetime.now(UTC) >= check.expires_at
                    ):
                        raise ServiceFault("retry_safety_unavailable", 403)
                    validate_record("DefinitionRef", check.check_ref)
                    evidence = {
                        "checkRef": check.check_ref,
                        "expiresAt": timestamp(check.expires_at),
                    }
                elif safety != "repeat_safe":
                    raise ServiceFault("retry_unsafe", 403)
                limits = self._limits(connection, scope)
                if search["record"]["attemptsUsed"] >= 1 + limits["additionalExecutionAttempts"]:
                    raise ServiceFault("attempt_limit", 409)
                dispatched = attempt["record"].get("dispatchedAt")
                delay = min(
                    limits["retryCapSeconds"],
                    limits["retryBaseSeconds"] * 2 ** min(search["record"]["attemptsUsed"], 30),
                )
                if dispatched is not None and datetime.now(UTC) < datetime.fromisoformat(
                    dispatched
                ) + timedelta(seconds=delay):
                    raise ServiceFault("retry_wait", 409)
                if provider is not None and provider not in self.peers:
                    raise ServiceFault("no_eligible_provider", 409)
                capture = self.store.child.active(connection)
                retry_before = self._attempt_state(search, attempt) if capture else None
                search["record"].update(
                    state="seeking",
                    retryOf=str(expected_request),
                    retryStartedAt=timestamp(datetime.now(UTC)),
                    retryContract=attempt["message"]["payload"]["capabilityRef"],
                )
                search["record"].pop("taskRef", None)
                search["record"].pop("reason", None)
                search["record"].pop("retryCheck", None)
                if evidence is not None:
                    search["record"]["retryCheck"] = evidence
                if provider is not None:
                    search["record"]["retryProvider"] = str(provider)
                retry_after: ChildState | None = None
                if retry_before is not None:
                    # R2: an exact retry after an interruption keeps the original
                    # retry clock; the attempt count is never reset.
                    retry_after = self._attempt_state(search, attempt)
                    authorized, retry_after = self._child_change(
                        connection,
                        "attempt_retry_authorized",
                        attempt["action_id"],
                        retry_before,
                        retry_after,
                        fresh=RETRY_FRESH_FIELDS,
                    )
                    if not isinstance(retry_after, AttemptState):
                        raise ServiceFault("conflict", 409)
                    if (evidence is None) != (retry_after.search.retryCheckExpiresAt is None):
                        raise ServiceFault("conflict", 409)
                    search["record"]["retryStartedAt"] = retry_after.search.retryStartedAt
                    if evidence is not None and retry_after.search.retryCheckExpiresAt:
                        # The retained proposal keeps the first check expiry; the
                        # row must match the relay, and the earlier bound is the
                        # conservative one for later dispatch gating.
                        search["record"]["retryCheck"]["expiresAt"] = (
                            retry_after.search.retryCheckExpiresAt
                        )
                self._save(connection, search)
                if retry_after is not None:
                    self.store.child.save(connection, authorized, retry_after)
        if authorized is not None:
            self.store.child.publish(authorized.key)
        return self.start(session, search["artifact_id"], search["name"])

    def advance(self, session: object) -> dict[str, Any]:
        """Reconcile the same durable request; an uncertain send never creates a fresh unit."""
        publish_first_bounds(self.store)
        try:
            self._resume_child(session)
            with self.store.pools.ordinary.begin() as connection:
                scope = self._scope(connection, session)
                search = self._load(connection, scope)
                if search is None:
                    raise ServiceFault("not_found", 404)
                # S5/N2: neither a returned view nor allocation (R1's dependent use)
                # proceeds while an attempt or parent change is unpublished.
                self._child_history(connection, scope)
                if search["record"]["state"] in {"accepted", "unfulfilled"}:
                    return self._view(search)
                action = UUID(search["record"]["actionId"])
                attempt = self._attempt(connection, action)
            if search["record"]["state"] == "seeking":
                return self.start(session, search["artifact_id"], search["name"])
            if attempt["record"]["state"] == "preparing":
                root_agent = attempt["message"]["payload"]["rootGoalRef"]["agentId"]
                root = self.units.get(UUID(root_agent))
                if root is None:
                    raise ServiceFault("allocation_authority_unavailable")
                unit = root.allocate(allocation_binding(attempt["message"]))
                prepared_change: PreparedChild | None = None
                with self.store.pools.ordinary.begin() as connection:
                    scope = self._scope(connection, session, dispatch=True)
                    self._guard(connection, scope, search, attempt)
                    current = self._attempt(connection, action)
                    if current["record"]["state"] == "preparing":
                        prepare_before: AttemptState | None = None
                        fresh_search: dict[str, Any] | None = None
                        if self.store.child.active(connection):
                            fresh_search = self._load(connection, scope)
                            if fresh_search is None or fresh_search["record"]["actionId"] != str(
                                action
                            ):
                                raise ServiceFault("conflict", 409)
                            prepare_before = self._attempt_state(fresh_search, current)
                        message = current["message"]
                        message["payload"]["requestUnitRef"] = {
                            "authorityAgentId": root_agent,
                            "goalId": str(scope.goal_id),
                            "allocationId": unit["allocationId"],
                        }
                        validate_record("ProtocolMessage", message)
                        current["record"].update(
                            state="prepared",
                            messageSha256=digest(message),
                            terms=work_terms(message["payload"]),
                        )
                        # The guard reads the in-memory message, so it may decide
                        # approval before the payload row changes.
                        snapshot = self._guard(connection, scope, search, current)
                        approval_id: UUID | None = None
                        if snapshot.decision.effect == "require_approval":
                            # Ticket 45's deterministic approval identity, so an exact
                            # retry proposes the same approval and R3 binds it.
                            approval_id = record_id(
                                "work_attempt",
                                self.store.settings.instance_id,
                                [str(action), "requester-approval"],
                            )
                            current["record"]["approvalId"] = str(approval_id)
                        prepare_after: ChildState | None = None
                        if prepare_before is not None and fresh_search is not None:
                            # R3: bind the allocation, terms digest and approval link.
                            # The approval ID is ticket 45's deterministic identity, so an
                            # exact retry must recover the same one.
                            prepared_change, prepare_after = self._child_change(
                                connection,
                                "attempt_prepared",
                                action,
                                prepare_before,
                                self._attempt_state(fresh_search, current),
                                fresh={"approvalId"},
                            )
                            if not isinstance(prepare_after, AttemptState) or (
                                prepare_after.approvalId
                                != (None if approval_id is None else str(approval_id))
                            ):
                                raise ServiceFault("conflict", 409)
                        connection.execute(
                            text(
                                "UPDATE payload.work_attempts SET message=CAST(:message AS jsonb) "
                                "WHERE action_id=:action"
                            ),
                            {"action": action, "message": rfc8785.dumps(message).decode()},
                        )
                        if approval_id is not None:
                            binding = self._binding(current)
                            bind_quota_owner(
                                connection, uuid5(action, "work-request-approval"), digest(binding)
                            )
                            self.approvals.propose(connection, approval_id, binding, snapshot)
                        self._save(connection, current, attempt=True)
                        if prepare_after is not None:
                            self.store.child.save(connection, prepared_change, prepare_after)
                    attempt = current
                # _send and the terms comparisons need R3's terminal.
                if prepared_change is not None:
                    self.store.child.publish(prepared_change.key)
            marker = attempt.get("recovery_action_change_id")
            proposed_approval = attempt["record"].get("approvalId")
            if proposed_approval is not None:
                self.approvals.publish(UUID(proposed_approval))
            if marker is not None:
                self.store.actions.publish(marker)
                with self.store.pools.ordinary.begin() as connection:
                    attempt = self._attempt(connection, action)
                    self._require_claim(connection, attempt)
            peer = self.peers[attempt["provider_id"]]
            if attempt["record"]["state"] == "prepared":
                with self.store.pools.ordinary.begin() as connection:
                    scope = self._scope(connection, session, dispatch=True)
                    attempt = self._attempt(connection, action)
                    self._guard(connection, scope, search, attempt)
                    identifier = attempt["record"].get("approvalId")
                    if "claimId" not in attempt["record"] and identifier is not None:
                        if not self.approvals.ready(
                            connection, UUID(identifier), self._binding(attempt)
                        ):
                            search["record"]["state"] = "approval_required"
                            self._save(connection, search)
                            return self._view(search)
                if "claimId" not in attempt["record"]:
                    self._send(session, search, attempt, peer)
            try:
                decision = peer.work.request(attempt["request_id"])
            except ServiceFault:
                decision = None
            performance_args: dict[str, Any] | None = None
            performance_gap = False
            if decision is not None and decision["decision"] == "declined":
                requested = datetime.fromisoformat(attempt["message"]["sentAt"])
                if datetime.now(UTC) < requested + timedelta(days=30):
                    performance_args = dict(
                        contract=attempt["message"]["payload"]["capabilityRef"],
                        request=attempt["request_id"],
                        provider_state="declined",
                        attribution="unknown",
                        reason_code=decision["decline"]["code"],
                        requested_at=requested,
                        delete_by=requested + timedelta(days=30),
                    )

                    def authorize_sample(connection: Connection) -> None:
                        scope = self._scope(connection, session)
                        current = self._attempt(connection, action)
                        self._guard(connection, scope, search, current)

                    try:
                        self.performance.prepare(guard=authorize_sample, **performance_args)
                    except ServiceFault as error:
                        if not capture_unavailable(error):
                            raise
                        performance_gap = optional_capture_gap(error)
                        performance_args = None
            with self.store.pools.ordinary.begin() as connection:
                scope = self._scope(connection, session)
                current_search = self._load(connection, scope)
                if current_search is None:
                    raise ServiceFault("context_unavailable", 403)
                if current_search["record"]["state"] in {
                    "accepted",
                    "unfulfilled",
                } or current_search["record"]["actionId"] != str(action):
                    # A slow status reply for a previous, explicitly declined
                    # candidate cannot reset the current attempt or its uncertainty.
                    return self._view(current_search)
                current = self._attempt(connection, action)
                capture = self.store.child.active(connection)
                decision_before = self._attempt_state(current_search, current) if capture else None
                if decision_before is not None and decision is not None:
                    recorded = current["record"].get("decisionRevision")
                    if recorded is not None and decision["revision"] < recorded:
                        # N2: an older reply never overwrites a newer recorded decision.
                        return self._view(current_search)
                    # Only the closed decision, its provider revision and whether
                    # it came from the pinned, authenticated provider are kept;
                    # decline messages and other free text stay out of the record.
                    current["record"].update(
                        decision=(
                            "uncertain"
                            if decision["decision"] == "pending"
                            else decision["decision"]
                        ),
                        decisionRevision=decision["revision"],
                        decisionAuthenticated=decision["decision"] != "pending",
                    )
                negative = False
                if decision is not None and decision["decision"] == "accepted":
                    if decision["acceptedTerms"] != current["record"]["terms"] or decision[
                        "taskRef"
                    ]["agentId"] != str(attempt["provider_id"]):
                        raise ServiceFault("invalid_service_response")
                    current_search["record"].update(state="accepted", taskRef=decision["taskRef"])
                    current["record"]["state"] = "accepted"
                    if decision_before is not None:
                        current["record"]["decisionTaskId"] = decision["taskRef"]["taskId"]
                elif decision is not None and decision["decision"] in {
                    "declined",
                    "expired",
                    "withdrawn",
                }:
                    current_search["record"].update(
                        state=(
                            "seeking"
                            if decision["decision"] == "declined"
                            and datetime.now(UTC)
                            < datetime.fromisoformat(current["message"]["payload"]["acceptBy"])
                            else "unfulfilled"
                        ),
                        reason=decision.get("decline", {}).get("code", decision["decision"]),
                    )
                    # The refund follows only this authenticated provider decision;
                    # a timeout or missing reply takes the uncertain branch below.
                    if current["record"].pop("attemptCharged", False):
                        current_search["record"]["attemptsUsed"] -= 1
                    current["record"]["state"] = "declined"
                    negative = True
                else:
                    current_search["record"].update(state="uncertain")
                observed: PreparedChild | None = None
                decision_after: ChildState | None = None
                if decision_before is not None:
                    changed = self._attempt_state(current_search, current)
                    if changed != decision_before:
                        # N2: record the decision before any owning SQL or acknowledgement.
                        observed, decision_after = self._child_change(
                            connection, "decision_observed", action, decision_before, changed
                        )
                if negative:
                    if performance_gap:
                        mark_record_gap(connection)
                    elif performance_args is not None:
                        try:
                            with connection.begin_nested():
                                self.performance.observe(connection, **performance_args)
                                verify_record_transaction(connection)
                        except (ServiceFault, SQLAlchemyError) as error:
                            performance_args = None
                            if optional_capture_gap(error):
                                mark_record_gap(connection)
                self._save(connection, current, attempt=True)
                self._save(connection, current_search)
                if decision_after is not None:
                    self.store.child.save(connection, observed, decision_after)
                response = self._view(current_search)
            # start, retry and the returned view need N2's terminal.
            if observed is not None:
                self.store.child.publish(observed.key)
            if performance_args is not None and not performance_gap:
                publish_first_bounds(self.store)
            return response
        except SQLAlchemyError:
            raise ServiceFault("storage_unavailable") from None

    def _send(
        self, session: object, search: dict[str, Any], attempt: dict[str, Any], peer: WorkPeer
    ) -> None:
        action, message = attempt["action_id"], attempt["message"]

        def context(connection: Connection, opaque: object) -> DisclosureScope:
            scope = self._scope(connection, opaque, dispatch=True)
            require_restored_class(connection, "delegate")
            current_search = self._load(connection, scope)
            if current_search is None:
                raise ServiceFault("context_unavailable", 403)
            current = self._attempt(connection, action)
            # S5: _scope(dispatch) and _guard both require the attempt's and the
            # parent's child history, so neither prepare nor dispatch sees unproven
            # R1-R4/N1/N2 facts.
            self._guard(connection, scope, current_search, current)
            inherited = {
                key: value
                for key, value in self._limits(connection, scope).items()
                if type(value) is int
            }
            return DisclosureScope(
                scope.scope_id,
                scope.identity,
                request_context(message["payload"]),
                attempt["provider_id"],
                datetime.fromisoformat(message["sentAt"]),
                datetime.fromisoformat(message["payload"]["acceptBy"]),
                frozenset({search["artifact_id"]}),
                frozenset({self._purpose(message)}),
                (inherited,),
                dispatch_allowed="claimId" in current["record"],
            )

        receipt: UUID | None = None

        def deliver(offer: DisclosureOffer, stream: DisclosureStream) -> None:
            data = bytearray()
            while not stream.complete:
                data.extend(stream.read())
            if (
                digest(decode_body(bytes(data))) != digest(disclosure_content(message))
                or receipt is None
            ):
                raise ServiceFault("disclosure_binding_changed", 403)
            peer.work.deliver(message, disclosure_receipt=receipt)

        broker = DisclosureBroker(
            self.store,
            self.originals,
            target=DisclosureTarget(attempt["provider_id"], deliver),
            authority=self.authority,
            context_authority=context,
            compatibility_only=True,
        )
        offer = broker.prepare(
            session, action, action, search["artifact_id"], purpose=self._purpose(message)
        )
        accepted = peer.disclosures.offer({"binding": offer.binding, "decisions": offer.decisions})
        receipt = UUID(accepted["receiptId"])
        with self.store.pools.ordinary.begin() as connection:
            scope = self._scope(connection, session, dispatch=True)
            current = self._attempt(connection, action)
            current_search = self._load(connection, scope)
            if current_search is None or current_search["record"]["actionId"] != str(action):
                raise ServiceFault("conflict", 409)
            self._guard(connection, scope, current_search, current)
            if "claimId" in current["record"]:
                return
            if (
                current_search["record"]["attemptsUsed"]
                >= 1 + self._limits(connection, scope)["additionalExecutionAttempts"]
            ):
                raise ServiceFault("attempt_limit", 409)
            check_disk(connection, dispatch=True)
            approval_seconds = self._limits(connection, scope)["approvalSeconds"]
            approval_id = current["record"].get("approvalId")
            binding = self._binding(current) if approval_id is not None else None
            claim = uuid4()
            dispatched_at = timestamp(datetime.now(UTC))
            prepared = None
            plan = None
            if self.store.actions.active(connection):
                claim = record_id(
                    "work_attempt",
                    self.store.settings.instance_id,
                    [str(action), "requester-claim"],
                )
                approval = (
                    self.approvals.consumption_plan(
                        connection,
                        UUID(approval_id),
                        binding,
                        approval_seconds=approval_seconds,
                    )
                    if approval_id is not None and binding is not None
                    else None
                )
                prepared = self._prepare_claim(
                    connection,
                    current,
                    claim,
                    current_search["record"]["attemptsUsed"],
                    dispatched_at,
                    approval,
                )
                if not isinstance(prepared.plan, RequesterActionChangePlan):
                    raise ServiceFault("journal_capture_pending")
                plan = prepared.plan
                if datetime.now(UTC) >= datetime.fromisoformat(plan.acceptBy):
                    raise ServiceFault("authority_expired", 403)
                dispatched_at = plan.occurredAt
            claim_before = (
                self._attempt_state(current_search, current)
                if self.store.child.active(connection)
                else None
            )
            current["record"].update(
                state="uncertain",
                claimId=str(claim),
                dispatchedAt=dispatched_at,
                attemptCharged=True,
            )
            current_search["record"]["attemptsUsed"] += 1
            claimed: PreparedChild | None = None
            claim_after: ChildState | None = None
            if claim_before is not None:
                # N1: the spent, possibly ambiguous send, in the child scope only.
                # Ticket 45's action capsule alone records the claim's approval
                # consumption, so the child capsule never repeats it. An exact retry
                # recovers the original claim ID and dispatch clock.
                claimed, claim_after = self._child_change(
                    connection,
                    "dispatch_claimed",
                    action,
                    claim_before,
                    self._attempt_state(current_search, current),
                    fresh={"claimId", "dispatchedAt"},
                )
                if not isinstance(claim_after, AttemptState) or claim_after.claimId is None:
                    raise ServiceFault("conflict", 409)
                if plan is not None and (
                    claim_after.claimId != str(claim) or claim_after.dispatchedAt != dispatched_at
                ):
                    # Both capsules must describe the same spent claim; otherwise fail closed.
                    raise ServiceFault("conflict", 409)
                claim = UUID(claim_after.claimId)
                current["record"].update(
                    claimId=claim_after.claimId, dispatchedAt=claim_after.dispatchedAt
                )
            if approval_id is not None and binding is not None:
                self.approvals.consume(
                    connection,
                    UUID(approval_id),
                    binding,
                    claim,
                    approval_seconds=approval_seconds,
                )
            if plan is not None:
                current["recovery_action_change_id"] = UUID(plan.changeId)
            self._save(connection, current_search)
            self._save(connection, current, attempt=True)
            if plan is not None:
                observed = (
                    self.approvals.observe_consumption(connection, plan.approval, claim)
                    if plan.approval is not None
                    else None
                )
                self.store.actions.record(
                    connection, prepared, self._claim_digest(current["record"]), approval=observed
                )
            if claim_after is not None:
                self.store.child.save(connection, claimed, claim_after)
        # The HTTPS send runs only after N1's signed terminal exists.
        if claimed is not None:
            self.store.child.publish(claimed.key)
        self._dispatch_claimed(session, broker, action)

    def _dispatch_claimed(self, session: object, broker: DisclosureBroker, action: UUID) -> None:
        """Send an already claimed attempt, completing custody of relays committed meanwhile.

        The root goal-work tracker commits ``goal_work`` relays for this attempt
        on its own schedule, so one can commit between N1's publication and the
        dispatch scope check. ``_guard`` then denies with
        ``journal_capture_pending``. The claim is already spent, and a later
        advance never sends a claimed attempt again (ticket 48 owns that), so a
        transient denial here would strand the request unsent.

        ``DisclosureBroker.dispatch`` commits nothing before its own claim, and
        returns the recorded outcome without sending once that claim exists. A
        bounded resume and retry therefore never sends twice. It only completes
        publication of changes whose owning SQL already committed: a durable gap
        or a custody outage still denies after the last retry.
        """
        for remaining in range(DISPATCH_RESUMES, -1, -1):
            try:
                broker.dispatch(session, action)
                return
            except ServiceFault as error:
                if error.code != "journal_capture_pending" or remaining == 0:
                    raise
            self._resume_child(session)
