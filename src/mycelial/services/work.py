"""Persist bounded work admission separately from receipt, input and worker execution."""

from __future__ import annotations

import hashlib
import ssl
from collections.abc import Callable
from datetime import UTC, datetime, timedelta
from typing import Any
from uuid import UUID, uuid4, uuid5

import rfc8785
from sqlalchemy import Connection, RowMapping, text
from sqlalchemy.exc import SQLAlchemyError

from mycelial.identity.models import AuthenticatedIdentity, VerifiedTrust
from mycelial.schema_validation import validate_instance, validate_instances
from mycelial.services.allocation_client import AllocationClient
from mycelial.services.approvals import ApprovalStore
from mycelial.services.authority import LiveAuthority, MembershipPermit
from mycelial.services.cancellation import (
    TASK_FAMILY,
    ChildStep,
    TaskCancellation,
    begin_child_change,
    child_attempts,
    complete_child_change,
    step_needs_gap,
)
from mycelial.services.contracts import validate_record
from mycelial.services.delegation import require_delegation_depth
from mycelial.services.delegation_tracker import DelegationTracker
from mycelial.services.delivery import DeliveryStore, ReceiptOperation
from mycelial.services.disclosure_offers import DisclosureAdmission, DisclosureInbox
from mycelial.services.peer_access import require_peer
from mycelial.services.peer_configuration import PeerAuthorityClients
from mycelial.services.policy import PolicyStore
from mycelial.services.recovery_accounting_changes import PreparedAccounting
from mycelial.services.recovery_capacity_accounting import (
    CAPACITY_FAMILY,
    capacity_key,
    capacity_release_due,
    capacity_row,
    capacity_state,
)
from mycelial.services.recovery_capacity_accounting_types import CapacityAccountingState
from mycelial.services.recovery_child_change_types import (
    ChildOperation,
    ProviderDecisionState,
    provider_decision_subject,
)
from mycelial.services.recovery_child_changes import MAX_HISTORY_SUBJECTS
from mycelial.services.recovery_delivery_change_types import STOP_KINDS, delivery_change_key
from mycelial.services.recovery_delivery_changes import PreparedDelivery
from mycelial.services.recovery_first_bound import record_id, require_first_bound
from mycelial.services.recovery_quota_accounting import bind_quota_owner
from mycelial.services.recovery_records import (
    RecordAdmission,
    capture_unavailable,
    complete_record,
    local_record_deadline,
    mark_record_gap,
    prepare_records,
    publish_records,
    record_clock,
    require_record,
)
from mycelial.services.recovery_work import (
    AcceptanceProposal,
    PreparedAcceptance,
    propose_acceptance,
    publish_acceptance,
    publish_pending_acceptance,
    require_acceptance_publication,
    require_work_profile,
    reserve_acceptance,
    retain_acceptance,
)
from mycelial.services.recovery_worker_launch import require_launch_publication
from mycelial.services.recovery_worker_stop import require_capacity_publication
from mycelial.services.retention_policy import content_expiry
from mycelial.services.settings import ServiceFault
from mycelial.services.store import ControlStore, charge, charge_publisher
from mycelial.services.wire import decode_body
from mycelial.services.work_client import WorkClient
from mycelial.services.work_contracts import WorkContract, WorkContracts
from mycelial.work import (
    MESSAGE_SCOPES,
    allocation_binding,
    disclosure_content,
    request_context,
    work_terms,
)

REQUEST_CONTROL_BYTES = 16384
TASK_CONTROL_BYTES = 16384


def timestamp(value: datetime) -> str:
    """Serialize trusted UTC instants without business-deadline leeway."""
    return value.isoformat().replace("+00:00", "Z")


def digest(value: Any) -> str:
    """Hash the exact canonical contract representation, excluding no semantic fields."""
    return hashlib.sha256(rfc8785.dumps(value)).hexdigest()


def provider_decision_state(
    row: dict[str, Any],
    decision: dict[str, Any],
    *,
    message_sha256: str | None = None,
    withdrawal_recorded: bool = False,
) -> ProviderDecisionState:
    """Project a RequestDecision onto closed N3 facts; never its free text or metadata.

    ``message_sha256`` overrides the request message digest only for a withdrawal
    tombstone that precedes the original request; it then binds the withdrawal.
    """
    state = decision["decision"]
    return ProviderDecisionState(
        requesterId=str(row["requester_id"]),
        requestId=str(row["request_id"]),
        messageSha256=message_sha256 or row["message_sha256"],
        decision=state,
        declineCode=decision["decline"]["code"] if state == "declined" else None,
        revision=decision["revision"],
        decidedAt=None if state == "pending" else decision["decidedAt"],
        taskId=decision["taskRef"]["taskId"] if state == "accepted" else None,
        withdrawalRecorded=withdrawal_recorded and state == "withdrawn",
    )


def decision_operation(state: str) -> ChildOperation:
    """Select the N3 operation recorded for one negative provider decision."""
    return "request_withdrawn" if state == "withdrawn" else "provider_decision_closed"


class _AcceptancePublicationPending(Exception):
    """An accepted decision committed, but its acceptance relay awaits custody.

    Carries only the authenticated requester ID so the read can resume that one
    publication outside any SQL transaction.
    """

    def __init__(self, sender: UUID) -> None:
        """Retain the requester that owns the committed acceptance."""
        super().__init__("journal_capture_pending")
        self.sender = sender


def refused_approval(accept_ends_at: datetime) -> tuple[str, str]:
    """Name the outcome of a request whose approval is no longer usable.

    The approval ends together with the request. When that moment passes between the
    two checks, the request expired; nobody declined it.
    """
    if datetime.now(UTC) >= accept_ends_at:
        return "expired", "deadline_elapsed"
    return "declined", "policy_denied"


class WorkStore:
    """Own durable admission and pending reservations; this module launches no worker."""

    def __init__(
        self,
        store: ControlStore,
        contracts: WorkContracts,
        disclosures: DisclosureInbox,
        peers: PeerAuthorityClients,
        authority: LiveAuthority | None,
        *,
        fence: Callable[[Connection, int | None], int],
        fence_under_storage: Callable[[Connection, int | None], int] | None = None,
    ) -> None:
        """Bind installed authority checks.

        Supply a storage-safe guard when the main fence takes the coordinator lock.
        """
        self.store, self.contracts, self.disclosures, self.peers = (
            store,
            contracts,
            disclosures,
            peers,
        )
        self.policy, self.delivery = PolicyStore(store), DeliveryStore(store)
        self.authority = authority
        self.fence = fence
        self.fence_under_storage = fence_under_storage or fence
        self._pending_after: tuple[datetime, UUID, UUID] | None = None
        # Rotating cursor of the due expiry/settlement batch. A task whose
        # settlement stays deferred (for example behind a sticky custody gap)
        # must not keep the lowest task IDs and starve every other due task.
        self._due_after: UUID | None = None
        # The service sets this. It only starts the next poll early, and grants nothing.
        self.on_request: Callable[[], None] = lambda: None
        # Called when a task can perhaps start: it is accepted, its input arrived, or a
        # job ended. It is only a hint. Each start still reads and checks the database.
        self.on_ready: Callable[[], None] = lambda: None
        self.accounting = store.accounting
        self._capacity_subject = UUID(store.settings.instance_id)
        self.approvals = ApprovalStore(store)
        self.cancellation = TaskCancellation(self)
        self.delegation = DelegationTracker(self)
        tls = ssl.create_default_context(cafile=store.settings.peer_ca_file)
        self.roots = {
            UUID(agent): AllocationClient(
                origin, UUID(agent), peers.session, tls=tls, on_token=peers.check_token
            )
            for agent, origin in store.settings.peer_authorities.items()
        }

        self.remote = {
            UUID(agent): WorkClient(
                origin,
                UUID(agent),
                UUID(store.settings.instance_id),
                peers.session,
                tls=tls,
                on_token=peers.check_token,
            )
            for agent, origin in store.settings.peer_authorities.items()
        }

    def inherited_limits(self, connection: Connection, task: UUID) -> dict[str, Any]:
        """Tighten the fixed accepted limits with current receiving-owner restrictions."""
        inherited = connection.execute(
            text("SELECT inherited FROM control.task_limits WHERE task_id=:task"),
            {"task": task},
        ).scalar_one_or_none()
        return self.policy.limits(connection, [inherited] if inherited is not None else [])

    def continuation(self, connection: Connection, task: dict[str, Any]) -> dict[str, Any]:
        """Recheck accepted authority without requiring a locally executable handler."""
        require_acceptance_publication(
            self.store, connection, task["requester_id"], task["request_id"]
        )
        require_launch_publication(self.store, connection, task["task_id"])
        # S2/S5: cancellation intent, settlement and every delegated child record
        # of this parent must be published and authenticated before fresh use.
        self.require_child_history(connection, task)
        require_record(self.store, connection, "task_input", str(task["task_id"]))
        if task["input_received"]:
            require_record(self.store, connection, "task_input", f"{task['task_id']}/input")
        view = task["record"]
        if view["lifecycle"] != "open" or view["cancellation"]["state"] != "none":
            raise ServiceFault("parent_task_authority_unavailable", 403)
        request = self._load(connection, task["requester_id"], task["request_id"])
        require_peer(
            self.store,
            connection,
            self._identity(request),
            "peer:work:request",
            agent=str(task["requester_id"]),
        )
        terms = view["acceptedTerms"]
        self.contracts.select(terms["capabilityRef"], new=False)
        snapshot = self.policy.decide(
            connection,
            "work.accept",
            {
                "/identity/ownerId": self.store.settings.owner_id,
                "/identity/agentId": self.store.settings.instance_id,
                "/recipient/agentId": str(task["requester_id"]),
                "/context/completeBy": terms["completeBy"],
                **{
                    f"/contract/{key}": terms["capabilityRef"][key]
                    for key in ("name", "version", "sha256")
                },
            },
        )
        if snapshot.decision.effect == "deny":
            raise ServiceFault("policy_denied", 403)
        if snapshot.decision.effect == "require_approval":
            approval = (
                connection.execute(
                    text(
                        "SELECT record,policy_activation_id,policy_revision,consumed_claim_id "
                        "FROM control.approvals WHERE approval_id=:id"
                    ),
                    {"id": request["approval_id"]},
                )
                .mappings()
                .one_or_none()
            )
            if (
                approval is None
                or approval["record"]["state"] != "consumed"
                or approval["consumed_claim_id"] != task["task_id"]
                or approval["policy_activation_id"] != snapshot.activation_id
                or approval["policy_revision"] != snapshot.revision
            ):
                raise ServiceFault("approval_unavailable", 403)
        limits = self.inherited_limits(connection, task["task_id"])
        if datetime.now(UTC) >= min(
            datetime.fromisoformat(terms["completeBy"]),
            request["received_at"] + timedelta(seconds=limits["completionSeconds"]),
        ):
            raise ServiceFault("authority_expired", 403)
        return limits

    @staticmethod
    def _identity_data(identity: AuthenticatedIdentity) -> dict[str, Any]:
        if identity.trust is None:
            raise ServiceFault("unauthenticated", 401)
        trust = identity.trust
        return {
            "issuer": trust.issuer,
            "kid": trust.issuer_kid,
            "clientId": trust.client_id,
            "proofThumbprint": trust.proof_thumbprint,
            "scopes": sorted(identity.scopes),
        }

    def _identity(self, row: dict[str, Any]) -> AuthenticatedIdentity:
        # This is a retained authenticated intent, never a transport credential.
        value = row["sender_trust"]
        return AuthenticatedIdentity(
            row["principal_id"],
            UUID(self.store.settings.instance_id),
            "retained-intent",
            "retained-intent",
            VerifiedTrust(
                value["issuer"], value["kid"], value["clientId"], value["proofThumbprint"]
            ),
            frozenset(value["scopes"]),
        )

    def _load(self, connection: Connection, sender: UUID, request: UUID) -> dict[str, Any]:
        row = (
            connection.execute(
                text(
                    "SELECT r.*,p.message FROM control.work_requests r LEFT JOIN "
                    "payload.work_requests p "
                    "USING(requester_id,request_id) WHERE requester_id=:sender AND "
                    "request_id=:request"
                ),
                {"sender": sender, "request": request},
            )
            .mappings()
            .one_or_none()
        )
        if row is None:
            raise ServiceFault("not_found", 404)
        result = dict(row)
        result["delete_by"] = self._content_expiry(
            connection, "input", result["received_at"], result["delete_by"]
        )
        first_until = local_record_deadline(
            self.store, connection, "work_request", f"{sender}/{request}"
        )
        if first_until is not None:
            result["delete_by"] = min(result["delete_by"], first_until)
        if datetime.now(UTC) >= result["delete_by"]:
            # Retain the accepted/non-accepted decision independently; expired
            # private metadata cannot be reused by a fresh admission path.
            result["message"] = None
        return result

    def _save(self, connection: Connection, row: dict[str, Any]) -> None:
        validate_record("RequestDecision", row["decision"])
        if len(rfc8785.dumps(row["decision"])) > 12288:
            raise ServiceFault("payload_too_large", 413)
        connection.execute(
            text(
                "UPDATE control.work_requests SET decision=CAST(:decision AS "
                "jsonb),reserved=:reserved,"
                "task_id=:task,approval_id=:approval,delete_by=:delete_by "
                "WHERE requester_id=:sender "
                "AND request_id=:request"
            ),
            {
                "decision": rfc8785.dumps(row["decision"]).decode(),
                "reserved": row["reserved"],
                "task": row["task_id"],
                "approval": row["approval_id"],
                "delete_by": row["delete_by"],
                "sender": row["requester_id"],
                "request": row["request_id"],
            },
        )

    def _withdrawal_recorded(self, connection: Connection, row: dict[str, Any]) -> bool:
        return bool(
            connection.execute(
                text(
                    "SELECT EXISTS(SELECT FROM control.work_withdrawals "
                    "WHERE requester_id=:sender AND request_id=:request)"
                ),
                {"sender": row["requester_id"], "request": row["request_id"]},
            ).scalar_one()
        )

    @staticmethod
    def _lock_decision(connection: Connection, row: dict[str, Any]) -> None:
        """Pin the request row; a decision another owner already changed is a conflict."""
        stored = connection.execute(
            text(
                "SELECT CAST(decision->>'revision' AS bigint) FROM control.work_requests "
                "WHERE requester_id=:sender AND request_id=:request FOR UPDATE"
            ),
            {"sender": row["requester_id"], "request": row["request_id"]},
        ).scalar_one_or_none()
        if stored != row["decision"]["revision"]:
            raise ServiceFault("conflict", 409)

    def _begin_decision(
        self, connection: Connection, row: dict[str, Any], operation: ChildOperation
    ) -> ChildStep | None:
        """Reserve N3 custody for a pending request before its decision closes."""
        before = dict(row["decision"])
        return begin_child_change(
            self.store,
            connection,
            operation,
            provider_decision_subject(row["requester_id"], row["request_id"]),
            lambda: provider_decision_state(row, before),
            fallback=f"{row['requester_id']}:{before['revision']}",
            lock=lambda: self._lock_decision(connection, row),
        )

    def _complete_decision(
        self, connection: Connection, row: dict[str, Any], step: ChildStep | None
    ) -> None:
        complete_child_change(
            self.store,
            connection,
            step,
            lambda: provider_decision_state(
                row,
                row["decision"],
                withdrawal_recorded=self._withdrawal_recorded(connection, row),
            ),
        )

    def _require_child_published(self, subject: UUID) -> None:
        """Publish committed task-family relays, then require their terminal proof.

        Mandatory restrictions commit before this check. A custody outage or a
        durable gap therefore leaves the restriction in force and the dependent
        read or acknowledgement denied with explicit pending proof.
        """
        self.store.child.publish_scope(TASK_FAMILY, subject)
        with self.store.pools.control.begin() as connection:
            self.store.child.require(connection, TASK_FAMILY, subject)

    def require_child_history(self, connection: Connection, task: dict[str, Any]) -> None:
        """S5: deny parent authority while any task or child-attempt record is unproven."""
        if not self.store.child.active(connection):
            return
        subjects: list[tuple[Any, UUID]] = [(TASK_FAMILY, task["task_id"])]
        subjects.extend(
            ("work_attempts", attempt["action_id"])
            for attempt in child_attempts(connection, task["task_id"], MAX_HISTORY_SUBJECTS)
        )
        self.store.child.require_child_history(connection, subjects)

    def require_capacity_accounting(self, connection: Connection) -> None:
        """Require published provider occupancy before a dependent fresh operation."""
        if not self.accounting.active(connection):
            return
        self.store.require_quota_publication(connection)
        self.accounting.require(connection, CAPACITY_FAMILY, self._capacity_subject)
        if capacity_release_due(connection) is not None:
            raise ServiceFault("journal_capture_pending")

    def _reserve_pending_admission(
        self,
        connection: Connection,
        capacity: RowMapping,
        row: dict[str, Any],
        limits: dict[str, Any],
        source_until: datetime,
    ) -> PreparedAccounting:
        """Pin the first request clocks and counter change before the provider holds a slot."""
        first_until = local_record_deadline(
            self.store, connection, "work_request", f"{row['requester_id']}/{row['request_id']}"
        )
        if first_until is not None:
            row["delete_by"] = min(row["delete_by"], first_until)
        if row["received_at"] >= row["delete_by"]:
            raise ServiceFault("content_expired", 410)
        before = capacity_state(capacity, row, limits=limits, absent=True)
        after_capacity = {
            "pending": before.pending + 1,
            "running": before.running,
            "return_reserved": before.returnReserved,
            "revision": before.revision + 1,
        }
        row["reserved"] = True
        proposed = capacity_state(after_capacity, row, limits=limits)
        prepared = self.accounting.prepare(
            connection,
            "work_reservation_admitted",
            self._capacity_subject,
            capacity_key(row["requester_id"], row["request_id"]),
            before,
            request_sha256=digest([row["message_sha256"], str(row["disclosure_receipt_id"])]),
            proposal=proposed,
        )
        if prepared is None:
            raise ServiceFault("journal_capture_pending")
        retained = prepared.plan.proposal
        clocks = {"receivedAt", "acceptEndsAt", "deleteBy"}
        if (
            prepared.plan.before != before
            or not isinstance(retained, CapacityAccountingState)
            or retained.receivedAt is None
            or retained.acceptEndsAt is None
            or retained.deleteBy is None
            or retained.model_dump(exclude=clocks) != proposed.model_dump(exclude=clocks)
        ):
            raise ServiceFault("journal_capacity_plan_stale", 409)
        received = datetime.fromisoformat(retained.receivedAt)
        accept_ends = datetime.fromisoformat(retained.acceptEndsAt)
        delete_by = datetime.fromisoformat(retained.deleteBy)
        if received > datetime.now(UTC):
            raise ServiceFault("untrustworthy_clock")
        current_until = self._content_expiry(connection, "input", received, source_until)
        if first_until is not None:
            current_until = min(current_until, first_until)
        if delete_by > current_until:
            raise ServiceFault("journal_capacity_plan_stale", 409)
        row.update(received_at=received, accept_ends_at=accept_ends, delete_by=delete_by)
        row["decision"]["updatedAt"] = timestamp(received)
        return prepared

    def _release(self, connection: Connection, row: dict[str, Any]) -> None:
        # Restrictive owner state must commit when custody is unavailable. A
        # closed decision with a retained hold lets the coordinator retry only
        # that known release. It cannot reuse the slot from the denial alone.
        if row["reserved"] and not self.accounting.active(connection):
            self._release_pending(connection, row)

    @staticmethod
    def _release_pending(connection: Connection, row: dict[str, Any]) -> None:
        if row["reserved"]:
            connection.execute(
                text("UPDATE control.work_capacity SET pending=pending-1 WHERE singleton")
            )
            row["reserved"] = False

    def _publish_capacity(self) -> None:
        """Retry one eligible release of a held slot without inferring a worker stop."""
        self.accounting.publish_scope(CAPACITY_FAMILY, self._capacity_subject)
        with self.store.pools.ordinary.begin() as connection:
            generation = self.fence(connection, None)
            connection.execute(text("SELECT singleton FROM control.storage_usage FOR UPDATE"))
            if not self.accounting.active(connection):
                return
            self.accounting.require(connection, CAPACITY_FAMILY, self._capacity_subject)
            require_capacity_publication(self.store, connection)
            due = capacity_release_due(connection)
            if due is None:
                return
            row = dict(due)
            stopped = row.pop("stopped_task")
            if stopped is not None:
                require_acceptance_publication(
                    self.store, connection, row["requester_id"], row["request_id"]
                )
                # S3: capacity is reused only after the confirmed stop is published.
                self.store.child.require(
                    connection, TASK_FAMILY, UUID(stopped["taskRef"]["taskId"])
                )
            key = capacity_key(row["requester_id"], row["request_id"], release=True)
            prepared = self.accounting.prepare(
                connection,
                "work_reservation_released",
                self._capacity_subject,
                key,
                capacity_state(capacity_row(connection), row, stopped_task=stopped),
            )
            if prepared is None:
                raise ServiceFault("journal_capture_pending")
            self.fence(connection, generation)
            self._release_pending(connection, row)
            self._save(connection, row)
            self.accounting.save(
                connection,
                prepared,
                capacity_state(capacity_row(connection), row, stopped_task=stopped),
            )
        self.accounting.publish(key)

    def _close(self, connection: Connection, row: dict[str, Any], state: str, code: str) -> None:
        decision = row["decision"]
        # N3: a negative decision is a mandatory restriction; it still commits
        # during custody outage and then leaves a durable gap.
        step = (
            self._begin_decision(connection, row, decision_operation(state))
            if decision["decision"] == "pending"
            else None
        )
        now = timestamp(datetime.now(UTC))
        decision.update(
            decision=state, decidedAt=now, updatedAt=now, revision=decision["revision"] + 1
        )
        if state == "declined":
            decision["decline"] = {"code": code}
        self._release(connection, row)
        self._save(connection, row)
        self._complete_decision(connection, row, step)

    def _advance(self, connection: Connection, row: dict[str, Any]) -> None:
        if row["decision"]["decision"] == "pending" and datetime.now(UTC) >= min(
            row["accept_ends_at"], row["delete_by"]
        ):
            self._close(connection, row, "expired", "deadline_elapsed")

    def _receipt(
        self,
        connection: Connection,
        identity: AuthenticatedIdentity,
        content: bytes,
        *,
        safety: bool = False,
        delivery: PreparedDelivery | None = None,
    ) -> dict[str, Any]:
        """Record and process one work message receipt in the owning transaction.

        V2 (``work.request``, ``task.input``): the receipt is recorded, set to
        ``processed`` and its inbox slot released in this transaction, then
        its ``message_received`` relay is saved with a net queue delta of 0.
        V3 (``safety``, a requester stop): the processed safety receipt and its
        mandatory ``stop_received`` relay are saved in a savepoint. If the
        receipt cannot be captured the stop still commits: the savepoint rolls
        back, and both the record gap and a delivery gap keyed by the
        deterministic receipt ID are kept (decision 6), so ``{}`` is returned
        and the missing receipt is never read as "not delivered".
        ``delivery`` is the intent reserved by ``_prepare_inbox``.
        """
        if safety:
            if connection.info.get("retention_safety_gap"):
                mark_record_gap(connection)
                self._retain_stop_gap(connection, identity, content)
                return {}
            try:
                with connection.begin_nested():
                    receipt = self.delivery._receive_work_message(
                        connection, identity, content, safety=True, delivery=delivery
                    )
                    self.delivery.save_receipt(
                        connection, delivery, UUID(receipt["receiptId"]), safety=True
                    )
            except (ServiceFault, SQLAlchemyError) as error:
                if isinstance(error, ServiceFault) and not capture_unavailable(error):
                    raise
                mark_record_gap(connection)
                self._retain_stop_gap(connection, identity, content)
                return {}
        else:
            receipt = self.delivery._receive_work_message(
                connection, identity, content, delivery=delivery
            )
        processed = connection.execute(
            text(
                "UPDATE control.inbox SET state='processed' WHERE receipt_id=:id AND "
                "state='pending' RETURNING principal_id"
            ),
            {"id": UUID(receipt["receiptId"])},
        ).scalar_one_or_none()
        if processed is not None:
            connection.execute(
                text("UPDATE control.delivery_usage SET inbox=inbox-1 WHERE singleton")
            )
            connection.execute(
                text("UPDATE control.delivery_publishers SET inbox=inbox-1 WHERE principal_id=:id"),
                {"id": processed},
            )
        if not safety:
            self.delivery.save_receipt(
                connection, delivery, UUID(receipt["receiptId"]), safety=False
            )
        return receipt

    def _retain_stop_gap(
        self, connection: Connection, identity: AuthenticatedIdentity, content: bytes
    ) -> None:
        """Keep a V3 delivery gap for a stop that committed without an inbox row.

        The gap is keyed by the deterministic receipt ID and the frozen
        ``stop_received`` change key (decision 6), so a later redelivery of the
        same stop records the ordinary after-gap receipt (decision 20). A stop
        for an unknown subject (no request or task row) is peer-originated: its
        gap counts against ``MAX_PRINCIPAL_GAPS`` and ``MAX_GAPS`` and over
        either bound raises the retryable ``journal_capacity_exceeded`` (429),
        rolling the whole stop back (decision 5). A stop on existing work is
        never refused. The principal's publisher row is locked first so
        concurrent stops of one principal serialize before the count.
        """
        capture = self.store.delivery_changes
        if not capture.active(connection):
            return
        message = decode_body(content)
        receipt_id = UUID(
            self.delivery.admission(
                connection,
                identity,
                "message",
                message["senderAgentId"],
                message["messageId"],
                digest(message),
            ).key
        )
        if self.delivery.receipt_evidence(connection, receipt_id):
            return  # Already a receipt, a relay or the same sticky gap.
        principal: UUID | None = None
        if self._unknown_stop_subject(connection, message):
            principal = identity.principal_id
            connection.execute(
                text(
                    "INSERT INTO control.delivery_publishers(principal_id) VALUES (:id) "
                    "ON CONFLICT DO NOTHING"
                ),
                {"id": principal},
            )
            connection.execute(
                text("SELECT 1 FROM control.delivery_publishers WHERE principal_id=:id FOR UPDATE"),
                {"id": principal},
            )
        capture.retain_gap(
            connection,
            "inbox",
            receipt_id,
            delivery_change_key(receipt_id, "stop_received"),
            principal=principal,
        )

    @staticmethod
    def _unknown_stop_subject(connection: Connection, message: dict[str, Any]) -> bool:
        """Report whether a stop names no existing request or task of its sender."""
        if message["kind"] == "task.cancel":
            found = connection.execute(
                text(
                    "SELECT 1 FROM control.work_tasks WHERE task_id=:task AND requester_id=:sender"
                ),
                {
                    "task": UUID(message["payload"]["taskRef"]["taskId"]),
                    "sender": UUID(message["senderAgentId"]),
                },
            ).scalar_one_or_none()
        else:
            found = connection.execute(
                text(
                    "SELECT 1 FROM control.work_requests "
                    "WHERE requester_id=:sender AND request_id=:request"
                ),
                {
                    "sender": UUID(message["senderAgentId"]),
                    "request": UUID(message["payload"]["requestId"]),
                },
            ).scalar_one_or_none()
        return found is None

    def _permission(
        self, identity: AuthenticatedIdentity, message: dict[str, Any], receipt: UUID
    ) -> DisclosureAdmission:
        permission = self.disclosures.authorize(
            identity, receipt, digest(disclosure_content(message))
        )
        binding, request = permission.offer.binding, message["payload"]
        purpose = (
            "work.request.inline"
            if request["inputDelivery"]["mode"] == "inline"
            else "work.request.metadata"
        )
        if (
            binding["transferId"] != message["messageId"]
            or binding["context"] != request_context(request)
            or binding["purpose"] != purpose
            or datetime.fromisoformat(binding["completeBy"])
            > datetime.fromisoformat(request["acceptBy"])
        ):
            raise ServiceFault("disclosure_binding_changed", 403)
        return permission

    @staticmethod
    def _task_row(connection: Connection, sender: UUID, task: UUID) -> dict[str, Any]:
        row = (
            connection.execute(
                text(
                    "SELECT t.*,p.contract,p.input,p.provenance FROM control.work_tasks t "
                    "LEFT JOIN payload.work_tasks p USING(task_id) WHERE task_id=:task AND "
                    "requester_id=:sender"
                ),
                {"task": task, "sender": sender},
            )
            .mappings()
            .one_or_none()
        )
        if row is None:
            raise ServiceFault("not_found", 404)
        return dict(row)

    @staticmethod
    def _save_task(connection: Connection, row: dict[str, Any]) -> None:
        validate_record("TaskView", row["record"])
        if len(rfc8785.dumps(row["record"])) > 12288:
            raise ServiceFault("payload_too_large", 413)
        connection.execute(
            text(
                "UPDATE control.work_tasks SET input_received=:received,input_sha256=:sha,"
                "input_delete_by=:delete_by,input_collected_at=:collected,"
                "record=CAST(:record AS jsonb) WHERE task_id=:task"
            ),
            {
                "task": row["task_id"],
                "received": row["input_received"],
                "sha": row["input_sha256"],
                "delete_by": row["input_delete_by"],
                "collected": row["input_collected_at"],
                "record": rfc8785.dumps(row["record"]).decode(),
            },
        )

    def _content_expiry(
        self, connection: Connection, content_class: str, collected: datetime, until: datetime
    ) -> datetime:
        """Clamp runtime policy to the current trusted operator profile and original clock."""
        profile = (
            connection.execute(
                text(
                    "SELECT input_seconds,result_seconds,knowledge_seconds "
                    "FROM control.retention_policy"
                )
            )
            .mappings()
            .one_or_none()
        )
        if profile is None or content_class not in {"input", "result", "knowledge"}:
            raise ServiceFault("retention_unavailable")
        seconds = profile[content_class + "_seconds"]
        if type(seconds) is not int or seconds <= 0:
            raise ServiceFault("retention_unavailable")
        return min(
            content_expiry(self.store.settings, content_class, collected, until),
            collected + timedelta(seconds=seconds),
        )

    def input_expiry(self, connection: Connection, row: dict[str, Any]) -> datetime | None:
        """Recheck first-receipt local retention without resetting inherited source bounds."""
        until, collected = row["input_delete_by"], row["input_collected_at"]
        metadata_until = local_record_deadline(
            self.store, connection, "task_input", str(row["task_id"])
        )
        if until is None or collected is None:
            return metadata_until
        until = self._content_expiry(connection, "input", collected, until)
        return min(until, metadata_until) if metadata_until is not None else until

    def _advance_task(self, connection: Connection, row: dict[str, Any]) -> None:
        view, now = row["record"], datetime.now(UTC)
        until = self.input_expiry(connection, row)
        if until is not None:
            row["input_delete_by"] = until
        if view["lifecycle"] != "open":
            return
        terms = view["acceptedTerms"]
        reason = None
        if (
            not row["input_received"]
            and "inputDueBy" in terms
            and now >= datetime.fromisoformat(terms["inputDueBy"])
        ):
            reason = "input_missing"
        elif now >= datetime.fromisoformat(terms["completeBy"]):
            reason = "deadline_elapsed"
        elif row["input_delete_by"] is not None and now >= row["input_delete_by"]:
            reason = "content_expired"
        if reason is None:
            return
        # S2: expiry sets mandatory cancellation intent before the task changes.
        step = self.cancellation.begin_change(connection, row, "task_cancel_requested")
        # With capture active an existing intent keeps its original closed
        # reason and first clock; expiry only re-arms the stop request.
        preserve = step is not None and view["cancellation"]["state"] != "none"
        view.update(
            lifecycle="expired",
            outcomeReason=reason,
            updatedAt=timestamp(now),
            revision=view["revision"] + 1,
        )
        for key in ("progress", "waitReasons", "readyAt"):
            view.pop(key, None)
        if preserve:
            view["cancellation"]["state"] = "requested"
        else:
            view["cancellation"].update(state="requested", reason=reason, updatedAt=timestamp(now))
        if view["executionObservation"]["state"] in {
            "not_started",
            "stopped",
            "completed",
            "failed",
        }:
            request = self._load(connection, row["requester_id"], row["request_id"])
            self._release(connection, request)
            self._save(connection, request)
        else:
            # Expiry cannot fabricate supervisor stopping or reclaim uncertain
            # physical capacity. Worker tickets supply the actual stop evidence.
            view["cancellation"]["state"] = "requested"
            if not preserve:
                view["cancellation"]["updatedAt"] = timestamp(now)
        self._save_task(connection, row)
        self.cancellation.complete_change(connection, row, step)

    def _known_receipt(
        self, identity: AuthenticatedIdentity, message: dict[str, Any]
    ) -> dict[str, Any] | None:
        with self.store.pools.ordinary.begin() as connection:
            sender = require_peer(
                self.store,
                connection,
                identity,
                MESSAGE_SCOPES[message["kind"]],
                agent=message["senderAgentId"],
            )
            row = (
                connection.execute(
                    text(
                        "SELECT body_sha256,receipt FROM control.inbox WHERE "
                        "principal_id=:principal "
                        "AND channel='message' AND source_id=:sender AND external_id=:message"
                    ),
                    {
                        "principal": identity.principal_id,
                        "sender": str(sender),
                        "message": message["messageId"],
                    },
                )
                .mappings()
                .one_or_none()
            )
            if row is None:
                return None
            if row["body_sha256"] != digest(message):
                raise ServiceFault("conflict", 409)
            receipt = dict(row["receipt"])
        receipt_id = UUID(receipt["receiptId"])
        # V4: publish a pending relay first, then require the published
        # terminal; a gapped or unadopted receipt is never returned.
        self.delivery.publish_receipt(receipt_id)
        membership = self._membership(sender)
        with self.store.pools.ordinary.begin() as connection:
            require_peer(
                self.store, connection, identity, MESSAGE_SCOPES[message["kind"]], agent=str(sender)
            )
            self._current(connection, membership)
            self.store.delivery_changes.require_published(connection, "inbox", receipt_id)
        # Historical receipt only: no new body, task, input or dispatch permit.
        return receipt

    def _stop_receipt(
        self,
        connection: Connection,
        identity: AuthenticatedIdentity,
        content: bytes,
        *,
        capture_gap: bool,
        delivery: PreparedDelivery | None = None,
    ) -> dict[str, Any]:
        """Retain only denial control when independent history capture cannot complete.

        V3 is mandatory: the stop it accompanies always commits. With
        ``capture_gap`` (the first-bound reservation failed) no inbox row is
        written and a delivery gap is kept instead (``_retain_stop_gap``).
        """
        if capture_gap:
            connection.info.pop("retention_safety_gap", None)
            mark_record_gap(connection)
            self._retain_stop_gap(connection, identity, content)
            return {}
        return self._receipt(connection, identity, content, safety=True, delivery=delivery)

    def _receive_cancel(
        self,
        identity: AuthenticatedIdentity,
        message: dict[str, Any],
        content: bytes,
        *,
        capture_gap: bool = False,
        delivery: PreparedDelivery | None = None,
    ) -> dict[str, Any]:
        """Accept requester stop intent without disclosure or new work authority."""
        payload = message["payload"]
        if payload["taskRef"]["agentId"] != self.store.settings.instance_id:
            raise ServiceFault("not_found", 404)
        with self.store.pools.control.begin() as connection:
            sender = require_peer(
                self.store, connection, identity, "peer:task:cancel", agent=message["senderAgentId"]
            )
            row = self._task_row(connection, sender, UUID(payload["taskRef"]["taskId"]))
            # Wire labels cannot establish provider expiry or retain private explanations.
            self.cancellation.request(connection, row, "requester_cancelled")
            return self._stop_receipt(
                connection, identity, content, capture_gap=capture_gap, delivery=delivery
            )

    def _receive_withdrawal(
        self,
        identity: AuthenticatedIdentity,
        message: dict[str, Any],
        content: bytes,
        *,
        capture_gap: bool = False,
        delivery: PreparedDelivery | None = None,
    ) -> dict[str, Any]:
        """Close unanswered or delayed requests; accepted tasks retain their separate stop state."""
        request = UUID(message["payload"]["requestId"])
        with self.store.pools.control.begin() as connection:
            sender = require_peer(
                self.store,
                connection,
                identity,
                "peer:work:request",
                agent=message["senderAgentId"],
            )
            if capture_gap:
                existing_request = connection.execute(
                    text(
                        "SELECT request_id FROM control.work_requests "
                        "WHERE requester_id=:sender AND request_id=:request"
                    ),
                    {"sender": sender, "request": request},
                ).scalar_one_or_none()
                if existing_request is not None:
                    current_request = self._load(connection, sender, request)
                    if current_request["decision"]["decision"] == "pending":
                        self._close(connection, current_request, "withdrawn", "requester_withdrawn")
                # An unknown request cannot consume unbounded new tombstones at full quota.
                # Existing request control already fences every later admission retry.
                return self._stop_receipt(connection, identity, content, capture_gap=True)
            recorded = connection.execute(
                text(
                    "SELECT 1 FROM control.inbox WHERE principal_id=:principal "
                    "AND channel='message' "
                    "AND source_id=:sender AND external_id=:message"
                ),
                {
                    "principal": identity.principal_id,
                    "sender": str(sender),
                    "message": message["messageId"],
                },
            ).scalar_one_or_none()
            if recorded is not None:
                # V4: a concurrent redelivery already recorded this stop. Return
                # its historical receipt only if a relay records it (an unadopted
                # legacy row or a gap-only row is denied); ``receive`` publishes a
                # pending relay and requires its terminal before acknowledging.
                # No new intent is used: the identity is spent.
                receipt_id = UUID(
                    self.delivery.admission(
                        connection,
                        identity,
                        "message",
                        str(sender),
                        message["messageId"],
                        digest(message),
                    ).key
                )
                self.delivery.require_receipt_evidence(connection, receipt_id)
                return self._stop_receipt(connection, identity, content, capture_gap=capture_gap)
            key = {"sender": sender, "request": request}
            prior = connection.execute(
                text(
                    "SELECT 1 FROM control.work_withdrawals WHERE requester_id=:sender "
                    "AND request_id=:request"
                ),
                key,
            ).scalar_one_or_none()
            request_digest = digest(message)
            admission = self.delivery.admission(
                connection, identity, "message", str(sender), message["messageId"], request_digest
            )
            bind_quota_owner(connection, UUID(admission.key), request_digest)
            charge_publisher(
                connection,
                identity.principal_id,
                2048 + (1024 if prior is None else 0),
                len(content),
                safety=True,
            )
            existing = connection.execute(
                text(
                    "SELECT 1 FROM control.work_requests WHERE requester_id=:sender "
                    "AND request_id=:request"
                ),
                key,
            ).scalar_one_or_none()
            if prior is None:
                # N3: a tombstone that precedes the original request is itself the
                # withdrawn decision a later read returns. It binds the withdrawal
                # message digest because the request message is not yet known.
                tombstone = {
                    "requester_id": sender,
                    "request_id": request,
                    "message_sha256": request_digest,
                }
                step = (
                    begin_child_change(
                        self.store,
                        connection,
                        "request_withdrawn",
                        provider_decision_subject(sender, request),
                        lambda: provider_decision_state(
                            tombstone, {"decision": "pending", "revision": 0}
                        ),
                        fallback=f"{sender}:tombstone",
                    )
                    if existing is None
                    else None
                )
                if step_needs_gap(step):
                    # S-1: this subject has no request row, so its gap would be
                    # peer-originated. Refuse over the requester or global gap
                    # bound before the tombstone write; raising rolls back the
                    # admission and charges above, so nothing commits and no gap
                    # is recorded. The requester retries once custody returns.
                    self.store.child.admit_requester_gap(connection, sender)
                # A peer cannot create unbounded delayed-message tombstones.
                # The shared publisher cap and global control cap remain independent.
                charge(connection, 1024, 0, safety=True)
                withdrawn_at = connection.execute(
                    text(
                        "INSERT INTO control.work_withdrawals "
                        "VALUES (:sender,:request,clock_timestamp()) RETURNING withdrawn_at"
                    ),
                    key,
                ).scalar_one()
                complete_child_change(
                    self.store,
                    connection,
                    step,
                    lambda: provider_decision_state(
                        tombstone,
                        {
                            "decision": "withdrawn",
                            "revision": 1,
                            "decidedAt": timestamp(withdrawn_at),
                        },
                        withdrawal_recorded=True,
                    ),
                    gap_requester=sender,
                )
            if existing is not None:
                row = self._load(connection, sender, request)
                if row["decision"]["decision"] == "pending":
                    self._close(connection, row, "withdrawn", "requester_withdrawn")
                # An accepted decision stays accepted. The requester must use
                # task.cancel separately; suspension/achievement withdrawal alone
                # cannot stop valid accepted work.
            return self._stop_receipt(
                connection, identity, content, capture_gap=capture_gap, delivery=delivery
            )

    def _receive_input(
        self,
        identity: AuthenticatedIdentity,
        message: dict[str, Any],
        content: bytes,
        receipt: UUID | None,
    ) -> dict[str, Any]:
        if receipt is None:
            raise ServiceFault("forbidden", 403)
        payload = message["payload"]
        if payload["taskRef"]["agentId"] != self.store.settings.instance_id:
            raise ServiceFault("not_found", 404)
        task = UUID(payload["taskRef"]["taskId"])
        expired = False
        with self.store.pools.ordinary.begin() as connection:
            sender = require_peer(
                self.store, connection, identity, "peer:task:input", agent=message["senderAgentId"]
            )
            row = self._task_row(connection, sender, task)
            self._advance_task(connection, row)
            require_acceptance_publication(self.store, connection, sender, row["request_id"])
            expired = (
                row["record"]["lifecycle"] != "open"
                or row["record"]["cancellation"]["state"] != "none"
            )
        if expired:
            raise ServiceFault("deadline_reached", 410)
        if payload["delivery"]["kind"] != "inline":
            raise ServiceFault("unsupported_version", 400)
        terms = row["record"]["acceptedTerms"]
        if terms["inputMode"] != "deferred" or not terms["inputRequired"]:
            raise ServiceFault("conflict", 409)
        if row["input_received"]:
            raise ServiceFault("conflict", 409)
        self.contracts.select(terms["capabilityRef"], new=False)
        if row["contract"] is None:
            raise ServiceFault("content_expired", 410)
        validate_instance(row["contract"]["inputSchema"], payload["delivery"]["input"])
        permission = self.disclosures.authorize(
            identity, receipt, digest(disclosure_content(message))
        )
        binding = permission.offer.binding
        context = {
            "kind": "task",
            "taskRef": row["record"]["taskRef"],
            **{
                key: terms[key] for key in ("rootGoalRef", "requestId", "operationId", "completeBy")
            },
        }
        if (
            binding["transferId"] != message["messageId"]
            or binding["purpose"] != "task.input"
            or binding["context"] != context
            or datetime.fromisoformat(binding["completeBy"])
            > datetime.fromisoformat(terms["inputDueBy"])
        ):
            raise ServiceFault("disclosure_binding_changed", 403)
        delivery = self._prepare_inbox(identity, message, permission)
        with self.store.pools.ordinary.begin() as connection:
            ceiling = local_record_deadline(self.store, connection, "task_input", str(task))
        provenance = {"request": row["provenance"], "input": binding}
        bounds = [
            datetime.fromisoformat(binding["deleteBy"]),
            datetime.fromisoformat(row["provenance"]["deleteBy"]),
        ]
        if ceiling is not None:
            bounds.append(ceiling)

        def authorize_input(connection: Connection) -> None:
            require_peer(self.store, connection, identity, "peer:task:input", agent=str(sender))
            self.disclosures.assert_current(connection, identity, permission)
            require_acceptance_publication(self.store, connection, sender, row["request_id"])
            current = self._task_row(connection, sender, task)
            if current["input_received"] or current["record"]["lifecycle"] != "open":
                raise ServiceFault("conflict", 409)

        prepare_records(
            self.store,
            (
                RecordAdmission(
                    "task_input",
                    f"{task}/input",
                    digest(message),
                    maximum_bytes=2097152,
                    source_bounds=tuple(bounds),
                    source_bindings=provenance,
                ),
            ),
            authorize_input,
        )
        permission = self.disclosures.authorize(
            identity, receipt, digest(disclosure_content(message))
        )
        with self.store.pools.ordinary.begin() as connection:
            require_peer(self.store, connection, identity, "peer:task:input", agent=str(sender))
            self.disclosures.assert_current(connection, identity, permission)
            row = self._task_row(connection, sender, task)
            self._advance_task(connection, row)
            require_acceptance_publication(self.store, connection, sender, row["request_id"])
            if (
                row["record"]["lifecycle"] != "open"
                or row["record"]["cancellation"]["state"] != "none"
            ):
                connection.commit()
                raise ServiceFault("deadline_reached", 410)
            if row["input_received"]:
                raise ServiceFault("conflict", 409)
            self.contracts.select(terms["capabilityRef"], new=False)
            encoded = rfc8785.dumps(payload["delivery"]["input"])
            # Receipt expiry limits transfer, not already-retained input use.
            # Preserve the earliest actual content-retention bound instead.
            collected = record_clock(
                self.store, connection, "task_input", f"{task}/input", datetime.now(UTC)
            )
            deletion = self._content_expiry(
                connection,
                "input",
                collected,
                min(
                    datetime.fromisoformat(binding["deleteBy"]),
                    datetime.fromisoformat(row["provenance"]["deleteBy"]),
                ),
            )
            provenance = {"request": row["provenance"], "input": binding}
            if len(rfc8785.dumps(provenance)) > 65536:
                raise ServiceFault("payload_too_large", 413)
            deletion = (
                complete_record(
                    self.store,
                    connection,
                    "task_input",
                    f"{task}/input",
                    encoded,
                    provenance,
                    until=deletion,
                    binding=digest(message),
                )
                or deletion
            )
            bind_quota_owner(connection, uuid5(task, "deferred-task-input"), digest(message))
            charge(connection, 0, len(encoded))
            connection.execute(
                text(
                    "UPDATE payload.work_tasks SET input=CAST(:input AS "
                    "jsonb),provenance=CAST(:provenance AS jsonb) WHERE task_id=:id"
                ),
                {
                    "id": task,
                    "input": encoded.decode(),
                    "provenance": rfc8785.dumps(provenance).decode(),
                },
            )
            row.update(
                input_received=True,
                input_sha256=digest(payload["delivery"]),
                input_delete_by=deletion,
                input_collected_at=collected,
            )
            row["record"].update(
                waitReasons=["capacity"],
                updatedAt=timestamp(datetime.now(UTC)),
                revision=row["record"]["revision"] + 1,
            )
            self._save_task(connection, row)
            return self._receipt(connection, identity, content, delivery=delivery)

    def _prepare_inbox(
        self,
        identity: AuthenticatedIdentity,
        message: dict[str, Any],
        permission: DisclosureAdmission | None = None,
    ) -> PreparedDelivery | None:
        """Reserve exact message history after actual authority and original-owner consent.

        After the ticket 41 first-bound record, the V2 (``message_received``)
        or V3 (``stop_received``) delivery intent is reserved under the same
        guard (decision 7) and returned for the owning transaction to save.
        An ordinary reservation raises while custody is unavailable, so the
        request or input is refused before any SQL; a stop's mandatory
        reservation returns an unresolved intent instead.
        """

        def authorize(connection: Connection) -> None:
            sender = require_peer(
                self.store,
                connection,
                identity,
                MESSAGE_SCOPES[message["kind"]],
                agent=message["senderAgentId"],
            )
            if "peer:message:deliver" not in identity.scopes:
                raise ServiceFault("forbidden", 403)
            if permission is not None:
                self.disclosures.assert_current(connection, identity, permission)
            elif message["kind"] == "task.cancel":
                if message["payload"]["taskRef"]["agentId"] != self.store.settings.instance_id:
                    raise ServiceFault("not_found", 404)
                self._task_row(connection, sender, UUID(message["payload"]["taskRef"]["taskId"]))
            elif message["kind"] != "work.withdraw":
                raise ServiceFault("forbidden", 403)

        with self.store.pools.ordinary.begin() as connection:
            authorize(connection)
            admission = self.delivery.admission(
                connection,
                identity,
                "message",
                message["senderAgentId"],
                message["messageId"],
                digest(message),
            )
        prepare_records(self.store, (admission,), authorize)
        operation: ReceiptOperation = (
            "stop_received" if message["kind"] in STOP_KINDS else "message_received"
        )
        return self.delivery.prepare_receipt(UUID(admission.key), operation, authorize)

    def receive(
        self,
        identity: AuthenticatedIdentity,
        content: bytes,
        receipt: UUID | None,
    ) -> dict[str, Any]:
        """Publish actual message retention before returning a durable receipt."""
        result = self._receive(identity, content, receipt)
        if not result:
            raise ServiceFault("journal_capture_pending")
        identifier = UUID(result["receiptId"])
        self.accounting.publish_scope("storage_usage", self._capacity_subject)
        self.accounting.publish_scope("publication_usage", identity.principal_id)
        publish_records(self.store, (RecordAdmission("inbox", str(identifier), "0" * 64),))
        message = decode_body(content)
        if message["kind"] == "work.request":
            publish_records(
                self.store,
                (
                    RecordAdmission(
                        "work_request",
                        f"{message['senderAgentId']}/{message['payload']['requestId']}",
                        "0" * 64,
                    ),
                ),
            )
            self.accounting.publish(
                capacity_key(UUID(message["senderAgentId"]), UUID(message["payload"]["requestId"]))
            )
            self.on_request()
        elif message["kind"] == "task.input":
            publish_records(
                self.store,
                (
                    RecordAdmission(
                        "task_input", f"{message['payload']['taskRef']['taskId']}/input", "0" * 64
                    ),
                ),
            )
        # N3/S2: initial decisions, withdrawals and cancellation intent are
        # published before the receipt acknowledges them.
        child_subject = (
            UUID(message["payload"]["taskRef"]["taskId"])
            if message["kind"] == "task.cancel"
            # N3 subjects carry the requester so one peer cannot block another's.
            else provider_decision_subject(
                message["senderAgentId"], message["payload"]["requestId"]
            )
            if message["kind"] in {"work.request", "work.withdraw"}
            else None
        )
        if child_subject is not None:
            self.store.child.publish_scope(TASK_FAMILY, child_subject)
        # V2/V3/V4: the receipt's delivery terminal is published before the 202.
        self.delivery.publish_receipt(identifier)
        with self.store.pools.control.begin() as connection:
            require_peer(
                self.store,
                connection,
                identity,
                MESSAGE_SCOPES[message["kind"]],
                agent=message["senderAgentId"],
            )
            self.store.require_quota_publication(connection, identity.principal_id)
            require_first_bound(self.store, connection, "inbox", identifier)
            self.store.delivery_changes.require_published(connection, "inbox", identifier)
            if child_subject is not None:
                self.store.child.require(connection, TASK_FAMILY, child_subject)
        if message["kind"] == "task.input":
            self.on_ready()
        return result

    def _receive(
        self, identity: AuthenticatedIdentity, content: bytes, receipt: UUID | None
    ) -> dict[str, Any]:
        """Record a bounded request durably; only a later guarded commit can expose TaskRef."""
        message = decode_body(content)
        validate_record("ProtocolMessage", message)
        if not {"peer:message:deliver", MESSAGE_SCOPES[message["kind"]]} <= identity.scopes:
            raise ServiceFault("forbidden", 403)
        if (
            message["networkId"] != self.store.settings.network_id
            or message["recipientAgentId"] != self.store.settings.instance_id
        ):
            raise ServiceFault("forbidden", 403)
        try:
            known = self._known_receipt(identity, message)
            if known is not None:
                return known
            if message["kind"] in {"task.cancel", "work.withdraw"}:
                capture_gap = False
                delivery: PreparedDelivery | None = None
                try:
                    delivery = self._prepare_inbox(identity, message)
                except ServiceFault as error:
                    if not capture_unavailable(error):
                        raise
                    capture_gap = True
                if message["kind"] == "task.cancel":
                    return self._receive_cancel(
                        identity, message, content, capture_gap=capture_gap, delivery=delivery
                    )
                return self._receive_withdrawal(
                    identity, message, content, capture_gap=capture_gap, delivery=delivery
                )
            if message["kind"] == "task.input":
                return self._receive_input(identity, message, content, receipt)
        except SQLAlchemyError:
            raise ServiceFault("storage_unavailable") from None
        if message["kind"] != "work.request":
            raise ServiceFault("unsupported_version", 400)
        if receipt is None:
            raise ServiceFault("forbidden", 403)
        request = message["payload"]
        unit, goal = request["requestUnitRef"], request["rootGoalRef"]
        if (
            message["networkId"] != self.store.settings.network_id
            or message["recipientAgentId"] != self.store.settings.instance_id
            or request["capabilityRef"]["providerAgentId"] != self.store.settings.instance_id
            or unit["authorityAgentId"] != goal["agentId"]
            or unit["goalId"] != goal["goalId"]
        ):
            raise ServiceFault("forbidden", 403)
        try:
            with self.store.pools.ordinary.begin() as connection:
                sender = require_peer(
                    self.store,
                    connection,
                    identity,
                    "peer:work:request",
                    agent=message["senderAgentId"],
                )
                existing = connection.execute(
                    text(
                        "SELECT request_sha256 FROM control.work_requests WHERE "
                        "requester_id=:sender AND request_id=:request"
                    ),
                    {"sender": sender, "request": UUID(request["requestId"])},
                ).scalar_one_or_none()
                if existing is not None and existing != digest(request):
                    raise ServiceFault("conflict", 409)
                self.require_capacity_accounting(connection)
            permission = self._permission(identity, message, receipt)
            decline = None
            try:
                entry = self.contracts.select(request["capabilityRef"], new=True)
                body = entry.definition.publication()["body"]
                checks = [
                    (body["decisionMetadataSchema"], request["decisionMetadata"]),
                    (body["supportedConstraints"], request.get("constraints", {})),
                ]
                if request["inputDelivery"]["mode"] == "inline":
                    checks.append((body["inputSchema"], request["inputDelivery"]["input"]))
                elif not request["inputDelivery"]["inputRequired"]:
                    checks.append((body["inputSchema"], None))
                validate_instances(checks)
            except ServiceFault as error:
                if error.code in {"contract_unavailable", "security_suspension"}:
                    decline = "contract_unavailable"
                elif error.code == "invalid_request":
                    decline = "invalid_request"
                else:
                    raise
            # Approved application-schema checks run in bounded helper processes.
            # They must not age the earlier original-authority observation past
            # its five-second fence. Recheck the same exact permissions, without
            # extending their deadlines, immediately before durable admission.
            request_delivery = self._prepare_inbox(identity, message, permission)

            def authorize_request(connection: Connection) -> None:
                require_peer(
                    self.store, connection, identity, "peer:work:request", agent=str(sender)
                )
                self.disclosures.assert_current(connection, identity, permission)

            prepare_records(
                self.store,
                (
                    RecordAdmission(
                        "work_request",
                        f"{sender}/{request['requestId']}",
                        digest(message),
                        source_bounds=(
                            datetime.fromisoformat(permission.offer.binding["deleteBy"]),
                        ),
                        source_bindings=permission.offer.binding,
                    ),
                ),
                authorize_request,
            )
            permission = self._permission(identity, message, receipt)
            with self.store.pools.ordinary.begin() as connection:
                require_peer(
                    self.store, connection, identity, "peer:work:request", agent=str(sender)
                )
                self.disclosures.assert_current(connection, identity, permission)
                self.require_capacity_accounting(connection)
                existing = connection.execute(
                    text(
                        "SELECT request_id FROM control.work_requests WHERE "
                        "requester_id=:sender AND request_id=:request"
                    ),
                    {"sender": sender, "request": UUID(request["requestId"])},
                ).scalar_one_or_none()
                prepared: PreparedAccounting | None = None
                if existing is None:
                    limits = self.policy.limits(connection)
                    if len(rfc8785.dumps(request["decisionMetadata"])) > limits["metadataBytes"]:
                        decline = "invalid_request"
                    now = datetime.now(UTC)
                    ends = min(
                        datetime.fromisoformat(request["acceptBy"]),
                        now + timedelta(seconds=limits["acceptanceSeconds"]),
                    )
                    decision = {
                        "requestId": request["requestId"],
                        "requesterAgentId": str(sender),
                        "providerAgentId": self.store.settings.instance_id,
                        "revision": 1,
                        "updatedAt": timestamp(now),
                        "decision": "pending",
                    }
                    source_until = datetime.fromisoformat(permission.offer.binding["deleteBy"])
                    row: dict[str, Any] = {
                        "requester_id": sender,
                        "request_id": UUID(request["requestId"]),
                        "principal_id": identity.principal_id,
                        "sender_trust": self._identity_data(identity),
                        "request_sha256": digest(request),
                        "message_sha256": digest(message),
                        "disclosure_receipt_id": receipt,
                        "received_at": now,
                        "accept_ends_at": ends,
                        "delete_by": self._content_expiry(connection, "input", now, source_until),
                        "terms": work_terms(request),
                        "decision": decision,
                        "reserved": False,
                        "approval_id": None,
                        "task_id": None,
                    }
                    bind_quota_owner(
                        connection,
                        capacity_key(sender, row["request_id"]),
                        digest([row["message_sha256"], str(receipt)]),
                    )
                    withdrawn = connection.execute(
                        text(
                            "SELECT withdrawn_at FROM control.work_withdrawals "
                            "WHERE requester_id=:sender AND request_id=:request"
                        ),
                        {"sender": sender, "request": UUID(request["requestId"])},
                    ).scalar_one_or_none()
                    if withdrawn is not None:
                        decision.update(decision="withdrawn", decidedAt=timestamp(withdrawn))
                    elif now >= ends:
                        decision.update(decision="expired", decidedAt=timestamp(now))
                    elif decline is not None:
                        decision.update(
                            decision="declined", decidedAt=timestamp(now), decline={"code": decline}
                        )
                    else:
                        require_capacity_publication(self.store, connection)
                        capacity = capacity_row(connection)
                        if (
                            capacity["pending"] + capacity["return_reserved"]
                            >= limits["pendingTaskLimit"]
                        ):
                            decision.update(
                                decision="declined",
                                decidedAt=timestamp(now),
                                decline={"code": "busy"},
                            )
                        else:
                            if self.accounting.active(connection):
                                prepared = self._reserve_pending_admission(
                                    connection, capacity, row, limits, source_until
                                )
                                require_peer(
                                    self.store,
                                    connection,
                                    identity,
                                    "peer:work:request",
                                    agent=str(sender),
                                )
                                self.disclosures.assert_current(connection, identity, permission)
                                if datetime.now(UTC) >= min(
                                    row["accept_ends_at"], row["delete_by"]
                                ):
                                    raise ServiceFault("content_expired", 410)
                            connection.execute(
                                text(
                                    "UPDATE control.work_capacity SET pending=pending+1 WHERE "
                                    "singleton"
                                )
                            )
                            row["reserved"] = True
                    validate_record("RequestDecision", decision)
                    # N3: an initial negative decision is recorded as the closure
                    # of the implicit pending revision 0 before the row exists.
                    initial = (
                        begin_child_change(
                            self.store,
                            connection,
                            decision_operation(decision["decision"]),
                            provider_decision_subject(row["requester_id"], row["request_id"]),
                            lambda: provider_decision_state(
                                row, {"decision": "pending", "revision": 0}
                            ),
                            fallback=f"{sender}:initial",
                        )
                        if decision["decision"] != "pending"
                        else None
                    )
                    row["delete_by"] = complete_record(
                        self.store,
                        connection,
                        "work_request",
                        f"{sender}/{request['requestId']}",
                        rfc8785.dumps(message),
                        permission.offer.binding,
                        until=row["delete_by"],
                        binding=digest(message),
                    )
                    charge(connection, REQUEST_CONTROL_BYTES, len(rfc8785.dumps(message)))
                    connection.execute(
                        text(
                            "INSERT INTO control.work_requests VALUES "
                            "(:requester_id,:request_id,:principal_id,"
                            "CAST(:sender_trust AS "
                            "jsonb),:request_sha256,:message_sha256,:disclosure_receipt_id,"
                            ":received_at,:accept_ends_at,:delete_by,CAST(:terms AS "
                            "jsonb),CAST(:decision AS jsonb),"
                            ":reserved,:approval_id,:task_id)"
                        ),
                        {
                            **row,
                            **{
                                key: rfc8785.dumps(row[key]).decode()
                                for key in ("sender_trust", "terms", "decision")
                            },
                        },
                    )
                    connection.execute(
                        text(
                            "INSERT INTO payload.work_requests VALUES "
                            "(:sender,:request,CAST(:message AS jsonb))"
                        ),
                        {
                            "sender": sender,
                            "request": row["request_id"],
                            "message": rfc8785.dumps(message).decode(),
                        },
                    )
                    complete_child_change(
                        self.store,
                        connection,
                        initial,
                        lambda: provider_decision_state(
                            row, decision, withdrawal_recorded=withdrawn is not None
                        ),
                    )
                else:
                    row = self._load(connection, sender, UUID(request["requestId"]))
                    if row["request_sha256"] != digest(request):
                        raise ServiceFault("conflict", 409)
                result = self._receipt(connection, identity, content, delivery=request_delivery)
                if prepared is not None:
                    after = capacity_state(capacity_row(connection), row, limits=limits)
                    if after != prepared.plan.proposal:
                        raise ServiceFault("journal_capacity_plan_stale", 409)
                    self.accounting.save(connection, prepared, after)
            # Admission runs through the bounded durable coordinator. Remote
            # root/approval availability must not delay a recorded delivery reply.
            return result
        except SQLAlchemyError:
            raise ServiceFault("storage_unavailable") from None

    def _admission_contract(
        self, connection: Connection, row: dict[str, Any]
    ) -> WorkContract | None:
        """Persist exact contract loss even when an independent approval is still pending."""
        if (
            len(rfc8785.dumps(row["message"]["payload"]["decisionMetadata"]))
            > self.policy.limits(connection)["metadataBytes"]
        ):
            self._close(connection, row, "declined", "invalid_request")
            return None
        try:
            return self.contracts.select(row["terms"]["capabilityRef"], new=True)
        except ServiceFault as error:
            if error.code not in {"contract_unavailable", "security_suspension"}:
                raise
            self._close(connection, row, "declined", "contract_unavailable")
            return None

    def process(self, sender: UUID, request: UUID) -> None:
        """Accept only after custody pins a task, then publish before dependent use."""
        if self.store.settings.recovery_action_journal_profile is not None:
            with self.store.pools.control.begin() as connection:
                approval = connection.execute(
                    text(
                        "SELECT approval_id FROM control.work_requests "
                        "WHERE requester_id=:sender AND request_id=:request"
                    ),
                    {"sender": sender, "request": request},
                ).scalar_one_or_none()
            if approval is not None:
                try:
                    self.approvals.publish(approval)
                except ServiceFault as error:
                    if not error.code.startswith("journal_"):
                        raise
                    # Read current denial and deadlines even when proof cannot publish.
        proposal = self._process_acceptance(sender, request, None)
        if proposal is not None:
            prepared = reserve_acceptance(proposal)
            self._prepare_task_payload(sender, request, prepared)
            # Requery claim/disclosure and repeat all final authorization checks;
            # no SQL lock is held during custody or external peer I/O.
            self._process_acceptance(sender, request, prepared)
        with self.store.pools.ordinary.begin() as connection:
            task = connection.execute(
                text(
                    "SELECT task_id FROM control.work_requests "
                    "WHERE requester_id=:sender AND request_id=:request"
                ),
                {"sender": sender, "request": request},
            ).scalar_one_or_none()
        if task is not None:
            publish_records(
                self.store,
                (
                    RecordAdmission("task_input", str(task), "0" * 64),
                    RecordAdmission("task_input", f"{task}/input", "0" * 64),
                ),
            )
        publish_acceptance(self.store, sender, request)
        if task is not None:
            self.on_ready()

    def _prepare_task_payload(
        self, sender: UUID, request: UUID, prepared: PreparedAcceptance
    ) -> None:
        """Plan private task parts after acceptance reserves the actual task ID."""
        with self.store.pools.ordinary.begin() as connection:
            row = self._load(connection, sender, request)
            identity = self._identity(row)
            require_record(self.store, connection, "work_request", f"{sender}/{request}")
            message = row["message"]
            if message is None:
                raise ServiceFault("content_expired", 410)
            entry = self.contracts.select(row["terms"]["capabilityRef"], new=True)
            first_collected = record_clock(
                self.store, connection, "work_request", f"{sender}/{request}", row["received_at"]
            )
        permission = self._permission(identity, message, row["disclosure_receipt_id"])

        def authorize(connection: Connection) -> None:
            require_peer(self.store, connection, identity, "peer:work:request", agent=str(sender))
            self.disclosures.assert_current(connection, identity, permission)
            current = self._load(connection, sender, request)
            if current["request_sha256"] != row["request_sha256"]:
                raise ServiceFault("conflict", 409)
            self.contracts.select(row["terms"]["capabilityRef"], new=True)

        task = prepared.proposal.plan.taskRef.taskId
        metadata = {
            "contract": entry.definition.publication()["body"],
            "provenance": permission.offer.binding,
        }
        bound = min(row["delete_by"], datetime.fromisoformat(permission.offer.binding["deleteBy"]))
        records = [
            RecordAdmission(
                "task_input",
                task,
                digest([row["request_sha256"], "metadata"]),
                maximum_bytes=2097152,
                source_bounds=(bound,),
                source_bindings=metadata,
                collected_at=first_collected,
            )
        ]
        if row["terms"]["inputMode"] == "inline" or not row["terms"]["inputRequired"]:
            records.append(
                RecordAdmission(
                    "task_input",
                    f"{task}/input",
                    digest([row["request_sha256"], "input"]),
                    maximum_bytes=2097152,
                    source_bounds=(bound,),
                    source_bindings=permission.offer.binding,
                    collected_at=first_collected,
                )
            )
        prepare_records(self.store, records, authorize)

    def _process_acceptance(
        self, sender: UUID, request: UUID, prepared: PreparedAcceptance | None
    ) -> AcceptanceProposal | None:
        """Claim the exact unit online and atomically commit checked provider acceptance."""
        try:
            with self.store.pools.ordinary.begin() as connection:
                generation = self.fence(connection, None)
                connection.execute(text("SELECT singleton FROM control.storage_usage FOR UPDATE"))
                require_work_profile(self.store, connection)
                row = self._load(connection, sender, request)
                self._advance(connection, row)
                if row["decision"]["decision"] != "pending":
                    return None
                self.require_capacity_accounting(connection)
                receipt_id = connection.execute(
                    text(
                        "SELECT receipt_id FROM control.inbox WHERE principal_id=:principal "
                        "AND channel='message' AND source_id=:sender AND body_sha256=:sha"
                    ),
                    {
                        "principal": row["principal_id"],
                        "sender": str(sender),
                        "sha": row["message_sha256"],
                    },
                ).scalar_one_or_none()
                if receipt_id is not None:
                    require_first_bound(self.store, connection, "inbox", receipt_id)
                    # V5: provider acceptance uses the receipt only after its
                    # delivery terminal is published (or an X1 adoption).
                    self.store.delivery_changes.require_published(connection, "inbox", receipt_id)
                elif self.store.settings.recovery_journal_profile is not None:
                    raise ServiceFault("journal_capture_pending")
                require_record(self.store, connection, "work_request", f"{sender}/{request}")
                message = row["message"]
                if message is None or digest(message["payload"]) != row["request_sha256"]:
                    self._close(connection, row, "declined", "invalid_request")
                    return None
                identity = self._identity(row)
                require_peer(
                    self.store, connection, identity, "peer:work:request", agent=str(sender)
                )
                if self._admission_contract(connection, row) is None:
                    return None
                if row["approval_id"] is not None:
                    approval = self.approvals.inspect(connection, row["approval_id"])
                    if approval["state"] == "pending":
                        return None
                    if approval["state"] != "granted":
                        self._close(connection, row, "declined", "policy_denied")
                        return None
            try:
                root = self.roots.get(UUID(message["payload"]["rootGoalRef"]["agentId"]))
                if root is None:
                    raise ServiceFault("temporarily_unavailable")
                self.peers.prepare_scope("peer:budget:claim")
                with self.store.pools.ordinary.begin() as connection:
                    self.fence(connection, generation)
                    connection.execute(
                        text("SELECT singleton FROM control.storage_usage FOR UPDATE")
                    )
                    self.peers.require_scope(connection, "peer:budget:claim")
                claimed = root.claim(
                    UUID(message["payload"]["requestUnitRef"]["allocationId"]),
                    allocation_binding(message),
                )
                if (
                    claimed["state"] != "claimed"
                    or claimed["claimedByAgentId"] != self.store.settings.instance_id
                ):
                    raise ServiceFault("forbidden", 403)
                # Claim accounting before the final online disclosure check.
                # A slow root lookup cannot age an earlier source permission
                # beyond its five-second fence before acceptance commits.
                permission = self._permission(identity, message, row["disclosure_receipt_id"])
            except ServiceFault as error:
                if error.status in {400, 403, 404, 409, 410}:
                    with self.store.pools.ordinary.begin() as connection:
                        self.fence(connection, generation)
                        connection.execute(
                            text("SELECT singleton FROM control.storage_usage FOR UPDATE")
                        )
                        current = self._load(connection, sender, request)
                        if current["decision"]["decision"] == "pending":
                            self._close(
                                connection,
                                current,
                                "declined",
                                "policy_denied" if error.status == 403 else "invalid_request",
                            )
                return None
            with self.store.pools.ordinary.begin() as connection:
                self.fence(connection, generation)
                connection.execute(text("SELECT singleton FROM control.storage_usage FOR UPDATE"))
                require_peer(
                    self.store, connection, identity, "peer:work:request", agent=str(sender)
                )
                self.disclosures.assert_current(connection, identity, permission)
                self.peers.require_scope(connection, "peer:budget:claim")
                row = self._load(connection, sender, request)
                self._advance(connection, row)
                if row["decision"]["decision"] != "pending":
                    return None
                self.require_capacity_accounting(connection)
                payload = message["payload"]
                entry = self._admission_contract(connection, row)
                if entry is None:
                    return None
                snapshot = self.policy.decide(
                    connection,
                    "work.accept",
                    {
                        "/identity/ownerId": self.store.settings.owner_id,
                        "/identity/agentId": self.store.settings.instance_id,
                        "/recipient/agentId": str(sender),
                        "/context/completeBy": payload["completeBy"],
                        **{
                            f"/contract/{key}": payload["capabilityRef"][key]
                            for key in ("name", "version", "sha256")
                        },
                    },
                )
                if snapshot.decision.effect == "deny":
                    self._close(connection, row, "declined", "policy_denied")
                    return None
                current_policy, _ = self.policy.current(connection, "policy")
                approval_binding = {
                    "ownerId": self.store.settings.owner_id,
                    "agentId": self.store.settings.instance_id,
                    "actionId": message["messageId"],
                    "context": request_context(payload),
                    "recipientRef": f"work-accept:{sender}:{request}",
                    "operationKind": "work.accept",
                    "parametersSha256": row["request_sha256"],
                    "dataSha256": digest(disclosure_content(message)),
                    "policyRef": current_policy["definitionRef"],
                    "authorityEndsAt": timestamp(row["accept_ends_at"]),
                }
                if snapshot.decision.effect == "require_approval":
                    if row["approval_id"] is None:
                        bind_quota_owner(
                            connection,
                            uuid5(request, f"work-approval:{sender}"),
                            digest(approval_binding),
                        )
                        proposed_id = record_id(
                            "work_request",
                            self.store.settings.instance_id,
                            [str(sender), str(request), "approval"],
                        )
                        row["approval_id"] = proposed_id
                        self.approvals.propose(connection, proposed_id, approval_binding, snapshot)
                        self._save(connection, row)
                        return None
                    try:
                        if not self.approvals.ready(
                            connection, row["approval_id"], approval_binding
                        ):
                            return None
                    except ServiceFault as error:
                        if error.code.startswith("journal_"):
                            raise
                        self._close(connection, row, *refused_approval(row["accept_ends_at"]))
                        return None
                else:
                    self.policy.assert_current(connection, snapshot)
                limits = self.policy.limits(
                    connection,
                    [
                        {
                            key: value
                            for key, value in claimed.get("inheritedLimits", {}).items()
                            if type(value) is int
                        }
                    ],
                )
                try:
                    require_delegation_depth(claimed.get("depth", 1), limits["delegationDepth"])
                    if "parentTaskRef" in payload and "depth" not in claimed:
                        raise ServiceFault("delegation_depth", 403)
                except ServiceFault:
                    self._close(connection, row, "declined", "policy_denied")
                    return None
                issued = datetime.fromisoformat(claimed["issuedAt"])
                if any(
                    datetime.fromisoformat(payload[key]) > issued + timedelta(seconds=limits[limit])
                    for key, limit in (
                        ("acceptBy", "acceptanceSeconds"),
                        ("completeBy", "completionSeconds"),
                        ("inputDueBy", "inputDeliverySeconds"),
                    )
                    if key in payload
                ):
                    self._close(connection, row, "declined", "policy_denied")
                    return None
                proposal = propose_acceptance(
                    self.store,
                    connection,
                    row,
                    claimed,
                    snapshot,
                    limits,
                    prepared,
                    approval_binding=approval_binding,
                )
                if proposal is not None and prepared is None:
                    return proposal
                if (
                    proposal is None
                    and snapshot.decision.effect == "require_approval"
                    and self.approvals.capture.active(connection)
                ):
                    # Keep the established atomic approval/task capsule for an
                    # enrolled approval source. It also requires child custody.
                    raise ServiceFault("journal_profile_required")
                bind_quota_owner(
                    connection, uuid5(request, f"work-acceptance:{sender}"), row["request_sha256"]
                )
                ref = payload["capabilityRef"]
                previous = connection.execute(
                    text(
                        "SELECT sha256 FROM control.work_contracts WHERE name=:name AND "
                        "version=:version"
                    ),
                    ref,
                ).scalar_one_or_none()
                if previous is not None and previous != ref["sha256"]:
                    self._close(connection, row, "declined", "contract_unavailable")
                    return None
                if previous is None:
                    charge(connection, 1024, 0)
                    connection.execute(
                        text("INSERT INTO control.work_contracts VALUES (:name,:version,:sha256)"),
                        ref,
                    )
                now = datetime.now(UTC)
                if now >= row["accept_ends_at"]:
                    self._close(connection, row, "expired", "deadline_elapsed")
                    return None
                task = UUID(prepared.proposal.plan.taskRef.taskId) if prepared else uuid4()
                terms = row["terms"]
                missing = terms["inputMode"] == "deferred" and terms["inputRequired"]
                view = {
                    "taskRef": {"agentId": self.store.settings.instance_id, "taskId": str(task)},
                    "requesterAgentId": str(sender),
                    "revision": 1,
                    "updatedAt": timestamp(now),
                    "acceptedTerms": terms,
                    "lifecycle": "open",
                    "progress": "waiting",
                    "waitReasons": ["input_missing"] if missing else ["capacity"],
                    "executionObservation": {
                        "state": "not_started",
                        "sourceAgentId": self.store.settings.instance_id,
                        "observedAt": timestamp(now),
                    },
                    "cancellation": {
                        "state": "none",
                        "updatedAt": timestamp(now),
                        "childrenStopState": "none",
                    },
                    "schemaValidation": {"state": "absent"},
                    "resultValidation": {"state": "unverified", "reason": "not_run"},
                }
                validate_record("TaskView", view)
                contract_body: dict[str, Any] = dict(entry.definition.publication()["body"])
                encoded_input = (
                    rfc8785.dumps(payload["inputDelivery"]["input"])
                    if terms["inputMode"] == "inline"
                    else None
                )
                metadata_until = complete_record(
                    self.store,
                    connection,
                    "task_input",
                    str(task),
                    rfc8785.dumps(
                        {"contract": contract_body, "provenance": permission.offer.binding}
                    ),
                    permission.offer.binding,
                    until=row["delete_by"],
                )
                input_until = row["delete_by"]
                if not missing:
                    input_until = complete_record(
                        self.store,
                        connection,
                        "task_input",
                        f"{task}/input",
                        encoded_input if encoded_input is not None else b"null",
                        permission.offer.binding,
                        until=metadata_until or row["delete_by"],
                    )
                encoded_provenance = rfc8785.dumps(permission.offer.binding)
                if len(encoded_provenance) > 65536:
                    raise ServiceFault("payload_too_large", 413)
                # The provenance reservation also covers later bounded input
                # provenance. Inline input is a distinct retained copy and must
                # be charged in full before consuming approval or exposing a task.
                charge(
                    connection,
                    TASK_CONTROL_BYTES,
                    len(rfc8785.dumps(contract_body)) + len(encoded_input or b"") + 65536,
                )
                if snapshot.decision.effect == "require_approval":
                    self.approvals.consume(
                        connection,
                        row["approval_id"],
                        approval_binding,
                        task,
                        approval_seconds=limits["approvalSeconds"],
                    )
                connection.execute(
                    text(
                        "INSERT INTO control.work_tasks(task_id,requester_id,request_id,"
                        "input_received,input_sha256,input_delete_by,record,input_collected_at) "
                        "VALUES "
                        "(:task,:sender,:request,:received,:input_sha,:delete_by,"
                        "CAST(:record AS jsonb),:collected)"
                    ),
                    {
                        "task": task,
                        "sender": sender,
                        "request": request,
                        "received": not missing,
                        "input_sha": digest(payload["inputDelivery"]["input"])
                        if terms["inputMode"] == "inline"
                        else None,
                        "delete_by": input_until if not missing else None,
                        "collected": record_clock(
                            self.store,
                            connection,
                            "task_input",
                            f"{task}/input",
                            row["received_at"],
                        )
                        if not missing
                        else None,
                        "record": rfc8785.dumps(view).decode(),
                    },
                )
                connection.execute(
                    text("INSERT INTO control.task_limits VALUES (:task,CAST(:limits AS jsonb))"),
                    {
                        "task": task,
                        "limits": rfc8785.dumps(
                            {key: value for key, value in limits.items() if type(value) is int}
                        ).decode(),
                    },
                )
                connection.execute(
                    text(
                        "INSERT INTO payload.work_tasks VALUES (:task,CAST(:contract AS "
                        "jsonb),CAST(:input AS jsonb),CAST(:provenance AS jsonb))"
                    ),
                    {
                        "task": task,
                        "contract": rfc8785.dumps(contract_body).decode(),
                        "input": encoded_input.decode() if encoded_input is not None else None,
                        "provenance": encoded_provenance.decode(),
                    },
                )
                connection.execute(
                    text(
                        "INSERT INTO control.task_scheduling(task_id,base_priority,"
                        "priority_ceiling,"
                        "priority_age_seconds) VALUES (:task,:priority,:ceiling,:age)"
                    ),
                    {
                        "task": task,
                        "priority": limits["priorityDefault"],
                        "ceiling": limits["priorityCeiling"],
                        "age": limits["priorityAgeSeconds"],
                    },
                )
                row["task_id"] = task
                row["decision"].update(
                    decision="accepted",
                    decidedAt=timestamp(now),
                    updatedAt=timestamp(now),
                    revision=row["decision"]["revision"] + 1,
                    taskRef=view["taskRef"],
                    acceptedTerms=terms,
                )
                self._save(connection, row)
                if prepared is not None:
                    retain_acceptance(self.store, connection, prepared, row, view, generation)
            return None
        except SQLAlchemyError:
            raise ServiceFault("storage_unavailable") from None

    def _membership(self, sender: UUID) -> MembershipPermit:
        if self.authority is None:
            raise ServiceFault("authority_unavailable")
        return self.authority.verify(sender, UUID(self.store.settings.instance_id))

    def _current(self, connection: Connection, permit: MembershipPermit) -> None:
        if self.authority is None:
            raise ServiceFault("authority_unavailable")
        self.authority.assert_current(connection, permit)

    def request(
        self, identity: AuthenticatedIdentity, request: UUID, requester: UUID | None = None
    ) -> dict[str, Any]:
        """Read only the requester's record; a request ID is not an access credential.

        A non-pending decision is returned only after its N3 terminal exists. An
        expiry closed by this read commits first, so custody loss cannot reopen it.
        """
        try:
            result = self._request_decision(identity, request, requester)
        except _AcceptancePublicationPending as pending:
            # The admission path commits the acceptance before it publishes the
            # relay, so a poll can land in between. Resume only that committed
            # publication (custody retry; no acceptance SQL or clock is repeated),
            # then re-read under fresh authorization. Unavailable custody still
            # denies with explicit pending proof.
            publish_acceptance(self.store, pending.sender, request)
            try:
                result = self._request_decision(identity, request, requester)
            except _AcceptancePublicationPending:
                raise ServiceFault("journal_capture_pending") from None
        if result["decision"] != "pending":
            try:
                self._require_child_published(
                    provider_decision_subject(result["requesterAgentId"], request)
                )
            except SQLAlchemyError:
                raise ServiceFault("storage_unavailable") from None
        return result

    def _request_decision(
        self, identity: AuthenticatedIdentity, request: UUID, requester: UUID | None
    ) -> dict[str, Any]:
        try:
            with self.store.pools.ordinary.begin() as connection:
                sender = require_peer(self.store, connection, identity, "peer:task:read")
            membership = self._membership(sender)
            with self.store.pools.ordinary.begin() as connection:
                require_peer(self.store, connection, identity, "peer:task:read", agent=str(sender))
                self._current(connection, membership)
                actual = connection.execute(
                    text(
                        "SELECT requester_id FROM control.work_requests WHERE request_id=:request "
                        "AND requester_id=:expected "
                        "AND (requester_id=:sender OR terms->'rootGoalRef'->>'agentId'=:root)"
                    ),
                    {
                        "request": request,
                        "sender": sender,
                        "root": str(sender),
                        "expected": requester or sender,
                    },
                ).scalar_one_or_none()
                if actual is None:
                    # A withdrawal can precede a delayed original message. Only
                    # its immediate requester has a relationship to this tombstone;
                    # other root relationships require the original bound terms.
                    withdrawn = connection.execute(
                        text(
                            "SELECT withdrawn_at FROM control.work_withdrawals "
                            "WHERE requester_id=:sender AND request_id=:request"
                        ),
                        {"sender": sender, "request": request},
                    ).scalar_one_or_none()
                    if withdrawn is not None and (requester is None or requester == sender):
                        result = {
                            "requestId": str(request),
                            "requesterAgentId": str(sender),
                            "providerAgentId": self.store.settings.instance_id,
                            "decision": "withdrawn",
                            "revision": 1,
                            "decidedAt": timestamp(withdrawn),
                            "updatedAt": timestamp(withdrawn),
                        }
                        validate_record("RequestDecision", result)
                        return result
                    raise ServiceFault("not_found", 404)
                row = self._load(connection, actual, request)
                self._advance(connection, row)
                if row["decision"]["decision"] == "pending":
                    self.require_capacity_accounting(connection)
                if row["decision"]["decision"] == "accepted":
                    try:
                        require_acceptance_publication(self.store, connection, actual, request)
                    except ServiceFault as error:
                        if error.code != "journal_capture_pending":
                            raise
                        raise _AcceptancePublicationPending(actual) from None
                return dict(row["decision"])
        except SQLAlchemyError:
            raise ServiceFault("storage_unavailable") from None

    def task(self, identity: AuthenticatedIdentity, task: UUID) -> dict[str, Any]:
        """Expose accepted waiting state without granting input, execution or another task."""
        try:
            with self.store.pools.ordinary.begin() as connection:
                sender = require_peer(self.store, connection, identity, "peer:task:read")
            membership = self._membership(sender)
            with self.store.pools.ordinary.begin() as connection:
                require_peer(self.store, connection, identity, "peer:task:read", agent=str(sender))
                self._current(connection, membership)
                actual = connection.execute(
                    text(
                        "SELECT requester_id FROM control.work_tasks WHERE task_id=:task AND "
                        "(requester_id=:sender OR "
                        "record->'acceptedTerms'->'rootGoalRef'->>'agentId'=:root)"
                    ),
                    {"task": task, "sender": sender, "root": str(sender)},
                ).scalar_one_or_none()
                if actual is None:
                    raise ServiceFault("not_found", 404)
                row = self._task_row(connection, actual, task)
                self._advance_task(connection, row)
                require_acceptance_publication(self.store, connection, actual, row["request_id"])
                require_launch_publication(self.store, connection, task)
                validate_record("TaskView", row["record"])
                view = self.cancellation.view(connection, row)
            # S2/S3: expiry committed by this read and any earlier cancellation or
            # settlement are published before the view is returned.
            self._require_child_published(task)
            return view
        except SQLAlchemyError:
            raise ServiceFault("storage_unavailable") from None

    @staticmethod
    def _require_root(row: dict[str, Any], sender: object) -> None:
        """Hide a task from every peer except its recorded root goal agent."""
        if row["record"]["acceptedTerms"]["rootGoalRef"]["agentId"] != str(sender):
            raise ServiceFault("not_found", 404)

    def delegation_authority(self, identity: AuthenticatedIdentity, task: UUID) -> dict[str, Any]:
        """Return parent authority only to its recorded root; no application content."""
        with self.store.pools.ordinary.begin() as connection:
            sender = require_peer(self.store, connection, identity, "peer:task:read")
            row = self.cancellation.load(connection, task)
            # S-2: authorize at the boundary first. Only the task's recorded
            # root may trigger custody publication or membership lookups, so a
            # non-root peer sees the same not_found and causes no side effects.
            self._require_root(row, sender)
            requester = row["requester_id"]
        membership = self._membership(requester)
        # Resume committed S2/S3 relays outside the SQL lock; continuation then
        # requires the whole bounded task and child history (S5).
        self.store.child.publish_scope(TASK_FAMILY, task)
        with self.store.pools.ordinary.begin() as connection:
            require_peer(self.store, connection, identity, "peer:task:read", agent=str(sender))
            self._current(connection, membership)
            row = self.cancellation.load(connection, task)
            self._require_root(row, sender)
            self._advance_task(connection, row)
            if (
                connection.execute(
                    text("SELECT 1 FROM control.task_limits WHERE task_id=:task"), {"task": task}
                ).scalar_one_or_none()
                is None
            ):
                raise ServiceFault("parent_task_authority_unavailable", 403)
            self.continuation(connection, row)
            request = self._load(connection, row["requester_id"], row["request_id"])
            result = {
                "task": self.cancellation.view(connection, row),
                "limits": self.inherited_limits(connection, task),
                "acceptedAt": request["decision"]["decidedAt"],
            }
            validate_record("DelegationAuthority", result)
            return result

    def poll(self) -> None:
        """Rotate bounded admission fairly; one unavailable request cannot block the batch."""
        try:
            try:
                self.store.child.publish_due()
            except ServiceFault:
                # Pending child proof keeps dependents denied; expiry still runs.
                pass
            with self.store.pools.ordinary.begin() as connection:
                self.fence(connection, None)
                connection.execute(text("SELECT singleton FROM control.storage_usage FOR UPDATE"))
                due = list(
                    connection.execute(
                        text(
                            "SELECT task_id,requester_id FROM control.work_tasks WHERE "
                            "((record->>'lifecycle'='open' AND ("
                            "CAST(record->'acceptedTerms'->>'completeBy' AS "
                            "timestamptz)<=clock_timestamp() OR "
                            "(NOT input_received AND CAST(record->'acceptedTerms'->>'inputDueBy' "
                            "AS timestamptz)<=clock_timestamp()) OR "
                            "EXISTS(SELECT 1 FROM control.recovery_retention_records first "
                            "CROSS JOIN control.retention_policy policy "
                            "WHERE first.record_kind='task_input' AND "
                            "first.record_key_sha256=encode(sha256(convert_to(to_jsonb("
                            "control.work_tasks.task_id::text)::text,'UTF8')),'hex') AND "
                            "least((first.bound_plan->>'effectiveDeleteBy')::timestamptz,"
                            "(first.bound_plan->>'originalDeleteBy')::timestamptz,"
                            "(first.completion->>'effectiveDeleteBy')::timestamptz,"
                            "(first.bound_plan->>'collectedAt')::timestamptz+make_interval("
                            "secs=>least(policy.input_seconds,:input_seconds)))"
                            "<=clock_timestamp()) OR "
                            "input_delete_by<=clock_timestamp() OR "
                            "(input_collected_at IS NOT NULL AND input_collected_at+"
                            "make_interval(secs=>:input_seconds)<=clock_timestamp()))) OR "
                            "record->'cancellation'->>'state'='requested') "
                            "AND (CAST(:after AS uuid) IS NULL OR task_id>CAST(:after AS uuid)) "
                            "ORDER BY task_id LIMIT 4"
                        ),
                        {
                            "input_seconds": self.store.settings.input_retention_seconds,
                            "after": self._due_after,
                        },
                    ).mappings()
                )
                # The cursor changes only scheduling. A short page wraps to the
                # start, and a restart begins at the oldest due task.
                self._due_after = due[-1]["task_id"] if len(due) == 4 else None
            for item in due:
                self._expire_due(item)
            try:
                publish_pending_acceptance(self.store)
            except ServiceFault:
                # Pending business proof cannot stop mandatory request expiry.
                pass
            try:
                self._publish_capacity()
            except ServiceFault:
                # Custody loss must not prevent the pending-request expiry loop.
                pass
            with self.store.pools.ordinary.begin() as connection:
                self.fence(connection, None)
                query = (
                    "SELECT requester_id,request_id,received_at FROM control.work_requests "
                    "WHERE decision->>'decision'='pending' "
                )
                parameters = {}
                if self._pending_after is not None:
                    parameters = {
                        "received": self._pending_after[0],
                        "sender": self._pending_after[1],
                        "request": self._pending_after[2],
                    }
                    query += (
                        "AND (received_at,requester_id,request_id)>(:received,:sender,:request) "
                    )
                rows = list(
                    connection.execute(
                        text(query + "ORDER BY received_at,requester_id,request_id LIMIT 4"),
                        parameters,
                    ).mappings()
                )
                if not rows and self._pending_after is not None:
                    self._pending_after = None
                    return
            for pending in rows:
                # The cursor changes only scheduling, never authority, received age,
                # deadlines or durable reservations. Restart safely begins at oldest.
                self._pending_after = (
                    pending["received_at"],
                    pending["requester_id"],
                    pending["request_id"],
                )
                try:
                    self.process(pending["requester_id"], pending["request_id"])
                except ServiceFault:
                    continue
        except SQLAlchemyError:
            raise ServiceFault("storage_unavailable") from None

    def _expire_due(self, item: RowMapping) -> None:
        """Expire or settle one due task in its own transaction, and retry it once.

        Each task owns its storage charge, so tasks never share a transaction. A
        rollback can leave that task's reservation pending in custody, which allows
        one pending quota owner. The same task must join it before the next task
        charges storage, or that mandatory charge leaves a permanent gap.

        A concurrent owner change is a 409 revision conflict from the child-capture
        lock. It only delays that task until a later poll. Any other repeated fault
        ends this poll.
        """
        for final in (False, True):
            try:
                with self.store.pools.ordinary.begin() as connection:
                    self.fence(connection, None)
                    connection.execute(
                        text("SELECT singleton FROM control.storage_usage FOR UPDATE")
                    )
                    row = self._task_row(connection, item["requester_id"], item["task_id"])
                    self._advance_task(connection, row)
                    self.cancellation.settle_pending(connection, row)
                return
            except ServiceFault as error:
                if final and error.status != 409:
                    raise

    def close(self) -> None:
        """Close only owned root transports; the server owns the shared peer identity."""
        for remote in self.remote.values():
            remote.close()
        for root in self.roots.values():
            root.close()
