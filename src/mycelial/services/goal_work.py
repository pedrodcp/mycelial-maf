"""Retain owner-visible root request controls independently of remote task outcomes.

Root closure is recorded in the same local transaction as the goal transition.
Installed reconciliation sends durable messages afterward; receipts never prove
withdrawal or cessation. No caller-selected address or peer-provided goal outcome
is accepted here. Remote results remain references subject to their own access
and retention boundaries, never an implicit artifact transfer.

Ticket 46 (N4, S4) captures every change of a ``control.goal_work`` row as one
closed ``GoalWorkState`` change in journal family ``goal_work`` with the root
attempt's ``action_id`` as subject. Each owning transaction stages its edits in
memory (:class:`_GoalWorkRow`) and writes them once through
:meth:`GoalWorkStore._commit`: custody intent first, then the owning SQL and its
immutable relay in the same transaction. A change whose result closes or stops
the request (goal close, withdrawal, cancellation, a negative decision) is a
mandatory restriction and still commits with a durable gap while custody is
down. Provider observations use operation ``root_child_observed``; ticket 31's
``allocation_task_reconciled`` capsule remains authoritative for capacity.
"""

from __future__ import annotations

import hashlib
from collections.abc import Callable, Iterable, Mapping
from dataclasses import dataclass, field
from datetime import UTC, datetime
from typing import TYPE_CHECKING, Any
from uuid import UUID, uuid4, uuid5

import rfc8785
from pydantic import ValidationError
from sqlalchemy import Connection, text
from sqlalchemy.exc import SQLAlchemyError

from mycelial.identity.models import AuthenticatedIdentity
from mycelial.services.allocation_client import AllocationClient
from mycelial.services.commands import CommandLedger, CommandTarget
from mycelial.services.contracts import validate_record
from mycelial.services.delegation import task_stopped
from mycelial.services.goals import GoalStore, timestamp
from mycelial.services.history_retention import history_available
from mycelial.services.pagination import PageQuery
from mycelial.services.recovery_child_change_types import (
    ChildFamily,
    ChildOperation,
    GoalWorkState,
)
from mycelial.services.recovery_records import record_available
from mycelial.services.settings import ServiceFault
from mycelial.services.wire import decode_body
from mycelial.services.work import digest
from mycelial.services.work_client import WorkClient

if TYPE_CHECKING:
    from mycelial.services.store import ControlStore

# Journal family and subject of every captured root goal_work change.
GOAL_WORK_FAMILY: ChildFamily = "goal_work"


def require_goal_work_publication(
    store: ControlStore, connection: Connection, action: UUID
) -> None:
    """Deny fresh use of a root attempt while its goal_work change lacks terminal proof.

    Dependents (the requester ``_guard`` closed check, ``GoalWorkStore.page`` and
    the command response) call this before trusting ``control.goal_work``. It is a
    no-op while child capture is inactive, and it denies with
    ``journal_capture_pending`` while any change of the row is unpublished or
    left a mandatory gap.
    """
    store.child.require(connection, GOAL_WORK_FAMILY, action)


def _publish_child(store: ControlStore, key: UUID) -> None:
    """Publish one committed relay and report custody I/O failure as a service fault."""
    try:
        store.child.publish(key)
    except OSError:
        raise ServiceFault("journal_unavailable") from None


class _PublicationPending(Exception):
    """Carry a publication denial past handlers that interpret provider failures."""

    def __init__(self, fault: ServiceFault) -> None:
        super().__init__(fault.code)
        self.fault = fault


@dataclass
class _GoalWorkRow:
    """Stage one root attempt's goal_work edits inside a single owning transaction.

    ``stored_*`` hold the row as read under the owner lock (the baseline insert of
    a missing row is a derived projection of the already captured attempt, not a
    separate change). ``saved`` is the record as the legacy per-call ``_save``
    would have persisted it; :meth:`GoalWorkStore._commit` writes it once.
    """

    action: UUID
    stored_record: dict[str, Any]
    stored_withdraw: dict[str, Any] | None
    stored_cancel: dict[str, Any] | None
    stored_revision: int | None
    stored_sha256: str | None
    record: dict[str, Any] = field(default_factory=dict)
    saved: dict[str, Any] = field(default_factory=dict)
    withdraw: dict[str, Any] | None = None
    cancel: dict[str, Any] | None = None
    provider_revision: int | None = None
    provider_sha256: str | None = None

    def changed(self) -> bool:
        """Report whether any staged column differs from the stored row."""
        return (
            self.saved != self.stored_record
            or self.withdraw != self.stored_withdraw
            or self.cancel != self.stored_cancel
            or self.provider_revision != self.stored_revision
            or self.provider_sha256 != self.stored_sha256
        )

    def observed(self) -> bool:
        """Report whether this change records a new provider observation (S4)."""
        return (self.provider_revision, self.provider_sha256) != (
            self.stored_revision,
            self.stored_sha256,
        )


def goal_work_state(
    action: UUID,
    record: Mapping[str, Any],
    *,
    withdraw: Mapping[str, Any] | None,
    cancel: Mapping[str, Any] | None,
    provider_revision: int | None,
    provider_sha256: str | None,
) -> GoalWorkState:
    """Project a goal_work row onto closed IDs, states and revisions only.

    Message bodies, result references, progress and clocks stay in the protected
    row. Only the persisted withdraw/cancel message IDs are retained.
    """
    task = record.get("taskRef")
    try:
        return GoalWorkState(
            actionId=str(action),
            goalId=record["goalRef"]["goalId"],
            requestId=record["requestId"],
            providerId=record["providerAgentId"],
            revision=record["revision"],
            requestState=record["requestState"],
            withdrawalState=record["withdrawalState"],
            cancellationState=record["cancellationState"],
            availability=record["availability"],
            withdrawMessageId=None if withdraw is None else withdraw["messageId"],
            cancelMessageId=None if cancel is None else cancel["messageId"],
            taskId=None if task is None else task["taskId"],
            taskLifecycle=record.get("taskLifecycle"),
            childrenStopState=record.get("childrenStopState"),
            externalEffectState=record.get("externalEffectState"),
            providerRevision=provider_revision,
            providerSha256=provider_sha256,
        )
    except KeyError, TypeError, ValidationError:
        raise ServiceFault("journal_invalid_request", 400) from None


def _change_key(action: UUID, operation: ChildOperation, before: GoalWorkState) -> UUID:
    """Derive one stable change identity so an exact retry reuses the same intent."""
    before_sha = hashlib.sha256(
        rfc8785.dumps(before.model_dump(mode="json", exclude_none=True))
    ).hexdigest()
    return uuid5(action, f"mycelial:goal_work:v1:{operation}:{before_sha}")


class GoalWorkStore:
    """Bind task controls to an owner's actual recorded root work, including late replies."""

    def __init__(self, goals: GoalStore) -> None:
        """Use the original root authority and stored requester/provider identities."""
        self.goals, self.store = goals, goals.store

    def _attempt(self, connection: Connection, goal: UUID, request: UUID) -> dict[str, Any]:
        row = (
            connection.execute(
                text(
                    "SELECT a.*,p.message,s.record AS search,s.artifact_id AS source_id "
                    "FROM control.work_attempts a "
                    "LEFT JOIN payload.work_attempts p USING(action_id) "
                    "JOIN control.work_searches s USING(goal_id,operation_id) "
                    "WHERE a.goal_id=:goal AND a.request_id=:request "
                    "AND NOT (s.record ? 'parentTaskRef')"
                ),
                {"goal": goal, "request": request},
            )
            .mappings()
            .one_or_none()
        )
        if row is None:
            raise ServiceFault("not_found", 404)
        result = dict(row)
        if not record_available(
            self.store, connection, "work_attempt", str(row["action_id"])
        ) or not history_available(
            connection,
            row["created_at"],
            pinned=row["history_delete_by"],
            local_seconds=self.store.settings.history_retention_seconds,
            origin=row["source_id"],
        ):
            result["message"] = None
        return result

    def _default(self, row: dict[str, Any]) -> dict[str, Any]:
        known = (
            row["search"].get("taskRef")
            if row["search"].get("actionId") == str(row["action_id"])
            else None
        )
        if known or row["record"]["state"] == "accepted":
            state = "accepted"
        elif row["record"]["state"] == "declined":
            reason = row["search"].get("reason")
            state = reason if reason in {"expired", "withdrawn"} else "declined"
        else:
            state = "uncertain" if "claimId" in row["record"] else "not_sent"
        record = dict(
            goalRef={"agentId": self.store.settings.instance_id, "goalId": str(row["goal_id"])},
            requestId=str(row["request_id"]),
            providerAgentId=str(row["provider_id"]),
            revision=0,
            updatedAt=timestamp(datetime.now(UTC)),
            requestState=state,
            withdrawalState="none",
            cancellationState="none",
            cancelRequested=False,
            availability="unknown",
        )
        if known:
            record["taskRef"] = known
        validate_record("GoalWorkRecord", record)
        return record

    def _ensure(self, connection: Connection, row: dict[str, Any]) -> _GoalWorkRow:
        """Load (or create the baseline of) one row and stage its sync with the attempt.

        Nothing but the baseline insert is written here. The caller stages its
        own edits and calls :meth:`_commit` once before its transaction ends.
        """
        stored: Any = (
            connection.execute(
                text(
                    "SELECT record,withdraw_message,cancel_message,provider_revision,"
                    "provider_sha256 FROM control.goal_work WHERE action_id=:id"
                ),
                {"id": row["action_id"]},
            )
            .mappings()
            .one_or_none()
        )
        if stored is None:
            record = self._default(row)
            # WorkRequester reserves 32 KiB per attempt: two 12 KiB records
            # plus 8 KiB for retained control growth. This record (4 KiB) and
            # two fixed, bounded stop envelopes (1 KiB each) use that reserve,
            # so stopping remains possible when ordinary admission is closed.
            connection.execute(
                text(
                    "INSERT INTO control.goal_work(action_id,record) "
                    "VALUES (:id,CAST(:record AS jsonb))"
                ),
                {"id": row["action_id"], "record": rfc8785.dumps(record).decode()},
            )
            stored = {
                "record": record,
                "withdraw_message": None,
                "cancel_message": None,
                "provider_revision": None,
                "provider_sha256": None,
            }
        staged = _GoalWorkRow(
            action=row["action_id"],
            stored_record=dict(stored["record"]),
            stored_withdraw=stored["withdraw_message"],
            stored_cancel=stored["cancel_message"],
            stored_revision=stored["provider_revision"],
            stored_sha256=stored["provider_sha256"],
        )
        staged.saved = dict(staged.stored_record)
        staged.withdraw, staged.cancel = staged.stored_withdraw, staged.stored_cancel
        staged.provider_revision = staged.stored_revision
        staged.provider_sha256 = staged.stored_sha256
        record = dict(staged.stored_record)
        current = self._default(row)
        if record["requestState"] == "not_sent" and current["requestState"] != "not_sent":
            # A background read can create this row before dispatch claims it.
            # The durable claim supersedes that earlier local absence of a send.
            record["requestState"] = current["requestState"]
        elif record["requestState"] == "uncertain" and current["requestState"] == "accepted":
            record["requestState"] = "accepted"
        if "taskRef" in current and "taskRef" not in record:
            record["taskRef"] = current["taskRef"]
        staged.record = record
        self._save(staged, record)
        return staged

    @staticmethod
    def _save(staged: _GoalWorkRow, record: dict[str, Any]) -> None:
        """Stage one record version exactly as the per-call legacy write would have."""
        if staged.saved == record:
            return
        record.update(revision=record["revision"] + 1, updatedAt=timestamp(datetime.now(UTC)))
        validate_record("GoalWorkRecord", record)
        if len(rfc8785.dumps(record)) > 4096:
            raise ServiceFault("payload_too_large", 413)
        staged.record = record
        staged.saved = dict(record)

    def _commit(self, connection: Connection, staged: _GoalWorkRow) -> UUID | None:
        """Write the staged row once, bound to custody intent and an immutable relay.

        Returns the change key to publish after the owning transaction commits,
        or ``None`` when nothing changed or capture is inactive (legacy writes).
        """
        if not staged.changed():
            return None
        capture = self.store.child
        prepared = None
        after: GoalWorkState | None = None
        if capture.active(connection):
            before = goal_work_state(
                staged.action,
                staged.stored_record,
                withdraw=staged.stored_withdraw,
                cancel=staged.stored_cancel,
                provider_revision=staged.stored_revision,
                provider_sha256=staged.stored_sha256,
            )
            after = goal_work_state(
                staged.action,
                staged.saved,
                withdraw=staged.withdraw,
                cancel=staged.cancel,
                provider_revision=staged.provider_revision,
                provider_sha256=staged.provider_sha256,
            )
            operation: ChildOperation = (
                "root_child_observed" if staged.observed() else "goal_work_changed"
            )
            # Closing, withdrawing, cancelling or a negative decision is a
            # mandatory restriction: it commits with a durable gap during outage.
            mandatory = operation == "goal_work_changed" and after.restricts()
            prepared = capture.prepare(
                connection,
                operation,
                staged.action,
                _change_key(staged.action, operation, before),
                before,
                mandatory=mandatory,
            )
        self._write(connection, staged)
        if prepared is None or after is None:
            return None
        capture.save(connection, prepared, after)
        return prepared.key

    @staticmethod
    def _write(connection: Connection, staged: _GoalWorkRow) -> None:
        """Update only the columns this transaction changed, as the legacy writes did."""
        if staged.saved != staged.stored_record:
            connection.execute(
                text(
                    "UPDATE control.goal_work SET record=CAST(:record AS jsonb) WHERE action_id=:id"
                ),
                {"id": staged.action, "record": rfc8785.dumps(staged.saved).decode()},
            )
        for column, value, stored in (
            ("withdraw_message", staged.withdraw, staged.stored_withdraw),
            ("cancel_message", staged.cancel, staged.stored_cancel),
        ):
            if value != stored and value is not None:
                connection.execute(
                    text(
                        f"UPDATE control.goal_work SET {column}=CAST(:message AS jsonb) "  # noqa: S608 -- fixed column names only.
                        "WHERE action_id=:id"
                    ),
                    {"id": staged.action, "message": rfc8785.dumps(value).decode()},
                )
        if staged.observed():
            connection.execute(
                text(
                    "UPDATE control.goal_work SET provider_revision=:revision,"
                    "provider_sha256=:sha WHERE action_id=:id"
                ),
                {
                    "id": staged.action,
                    "revision": staged.provider_revision,
                    "sha": staged.provider_sha256,
                },
            )

    def require_published(self, actions: Iterable[UUID], keys: Iterable[UUID] = ()) -> None:
        """Publish committed changes, then deny unless every named row has proof.

        Runs after the owning commit and before acknowledgement or dependent use.
        Committed but unacknowledged changes of the same rows are resumed first.
        """
        capture = self.store.child
        for key in keys:
            _publish_child(self.store, key)
        subjects = list(dict.fromkeys(actions))
        with self.store.pools.control.begin() as connection:
            if not capture.active(connection):
                return
            pending = [
                action
                for action in subjects
                if capture.pending(connection, GOAL_WORK_FAMILY, action)
            ]
        for action in pending:
            try:
                capture.publish_scope(GOAL_WORK_FAMILY, action)
            except OSError:
                raise ServiceFault("journal_unavailable") from None
        with self.store.pools.control.begin() as connection:
            for action in subjects:
                require_goal_work_publication(self.store, connection, action)

    def close(self, connection: Connection, goal: UUID, *, cancel: bool) -> None:
        """Fence every prepared root attempt, even if no request unit has yet been allocated.

        Goal close is a mandatory restriction: each row's change commits with the
        goal transition even while custody is unavailable, leaving a durable gap
        that keeps ``require_goal_work_publication`` denying. The caller owns the
        transaction, so publication resumes through ``publish_due`` or the next
        dependent read (``require_published``).
        """
        requests = list(
            connection.execute(
                text(
                    "SELECT a.request_id FROM control.work_attempts a JOIN control.work_searches s "
                    "USING(goal_id,operation_id) WHERE a.goal_id=:goal "
                    "AND NOT (s.record ? 'parentTaskRef')"
                ),
                {"goal": goal},
            ).scalars()
        )
        for request in requests:
            row = self._attempt(connection, goal, request)
            staged = self._ensure(connection, row)
            record = staged.record
            if record["requestState"] == "accepted":
                record["withdrawalState"] = "accepted"
            elif record["requestState"] in {"declined", "withdrawn", "expired"}:
                record["withdrawalState"] = "confirmed"
            elif "claimId" not in row["record"]:
                record.update(requestState="not_sent", withdrawalState="confirmed")
                if (
                    row["search"].get("actionId") == str(row["action_id"])
                    and row["search"]["state"] != "accepted"
                ):
                    search = dict(row["search"])
                    search.update(state="unfulfilled", reason="goal_stopped")
                    connection.execute(
                        text(
                            "UPDATE control.work_searches SET record=CAST(:record AS jsonb) "
                            "WHERE goal_id=:goal AND operation_id=:operation"
                        ),
                        {
                            "record": rfc8785.dumps(search).decode(),
                            "goal": goal,
                            "operation": row["operation_id"],
                        },
                    )
            elif record["withdrawalState"] == "none":
                record["withdrawalState"] = "requested"
            if cancel and record["requestState"] not in {
                "not_sent",
                "declined",
                "withdrawn",
                "expired",
            }:
                record["cancelRequested"] = True
                if record["cancellationState"] != "confirmed":
                    record["cancellationState"] = "requested"
            self._save(staged, record)
            self._commit(connection, staged)

    def page(self, identity: AuthenticatedIdentity, goal: UUID, query: PageQuery) -> dict[str, Any]:
        """Read retained observations without turning availability into authority."""
        try:
            result, actions, keys = self._page(identity, goal, query)
            # The page is a dependent use: return it only with terminal proof.
            self.require_published(actions, keys)
            return result
        except SQLAlchemyError:
            raise ServiceFault("storage_unavailable") from None

    def _page(
        self, identity: AuthenticatedIdentity, goal: UUID, query: PageQuery
    ) -> tuple[dict[str, Any], list[UUID], list[UUID]]:
        actions: list[UUID] = []
        keys: list[UUID] = []
        with self.store.pools.control.begin() as connection:
            self.goals._owner(connection, identity)
            root = self.goals.load(connection, goal)
            self.goals.advance(connection, root)
            kind = f"goal-work:{self.goals.agent}:{goal}"
            after = query.after(identity.principal_id, UUID(self.store.settings.network_id), kind)
            rows = list(
                connection.execute(
                    text(
                        "SELECT a.request_id,a.action_id FROM control.work_attempts a "
                        "JOIN control.work_searches s USING(goal_id,operation_id) "
                        "WHERE a.goal_id=:goal "
                        "AND NOT (s.record ? 'parentTaskRef') AND a.action_id>:after "
                        "ORDER BY a.action_id LIMIT :limit"
                    ),
                    {"goal": goal, "after": after, "limit": query.page.limit + 1},
                ).mappings()
            )
            records = []
            for row in rows[: query.page.limit]:
                staged = self._ensure(
                    connection, self._attempt(connection, goal, row["request_id"])
                )
                key = self._commit(connection, staged)
                if key is not None:
                    keys.append(key)
                actions.append(staged.action)
                records.append(staged.record)
            result = {"goalRef": root["record"]["goalRef"], "items": records}
            if len(rows) > query.page.limit:
                result["nextCursor"] = query.cursor(
                    rows[query.page.limit - 1]["action_id"],
                    identity.principal_id,
                    UUID(self.store.settings.network_id),
                    kind,
                )
            validate_record("GoalWorkPage", result)
            return result, actions, keys

    def command(
        self, identity: AuthenticatedIdentity, goal: UUID, request: UUID, content: bytes
    ) -> dict[str, Any]:
        """Request cancellation of one known remote task without altering its goal lifecycle.

        Cancellation intent is a mandatory restriction. The response is returned
        only after the change's terminal proof is published (or denied pending).
        """
        body = decode_body(content)
        validate_record("GoalWorkCommand", body)
        retained: dict[str, Any] = {"keys": []}

        def revision(connection: Connection) -> int:
            self.goals.load(connection, goal)
            row = self._attempt(connection, goal, request)
            retained["row"] = row
            retained["staged"] = self._ensure(connection, row)
            return int(retained["staged"].record["revision"])

        def mutate(connection: Connection) -> dict[str, Any]:
            staged: _GoalWorkRow = retained["staged"]
            record = staged.record
            if "taskRef" not in record:
                raise ServiceFault("task_acceptance_unknown", 409)
            record["cancelRequested"] = True
            if record["cancellationState"] != "confirmed":
                record["cancellationState"] = "requested"
            self._save(staged, record)
            key = self._commit(connection, staged)
            if key is not None:
                retained["keys"].append(key)
            return record

        def publish() -> None:
            for key in retained["keys"]:
                _publish_child(self.store, key)

        result = CommandLedger(self.store, safety=True).execute(
            identity,
            CommandTarget(
                "POST",
                f"{self.goals.base}/{goal}/work/{request}/commands",
                "owner:task:manage",
                self.goals.agent,
                {"goalId": goal, "requestId": request},
            ),
            content,
            lock_revision=revision,
            mutate=mutate,
            after_commit=publish,
        )
        with self.store.pools.control.begin() as connection:
            if not self.store.child.active(connection):
                return result
            action = self._attempt(connection, goal, request)["action_id"]
        # An exact retry returns the stored result; it still needs current proof.
        self.require_published([action])
        return result


class GoalWorkTracker:
    """Reconcile a bounded rotating batch using explicitly installed authenticated clients."""

    def __init__(
        self,
        work: GoalWorkStore,
        clients: Mapping[UUID, WorkClient],
        *,
        roots: Mapping[UUID, AllocationClient] | None = None,
        fence: Callable[[Connection], object] | None = None,
    ) -> None:
        """Use operator-installed peer endpoints and credential bindings."""
        self.work, self.goals, self.store = work, work.goals, work.store
        self.clients, self.roots = dict(clients), dict(roots or {})
        self.after: UUID | None = None
        self.fence = fence

    def _lock(self, connection: Connection) -> None:
        if self.fence is not None:
            self.fence(connection)
        self.goals.lock(connection)

    def poll(self) -> None:
        """Inspect at most four original attempts; restart starts another safe observation pass."""
        try:
            self._poll()
        except SQLAlchemyError:
            raise ServiceFault("storage_unavailable") from None

    def _poll(self) -> None:
        with self.store.pools.ordinary.begin() as connection:
            self._lock(connection)
            rows = list(
                connection.execute(
                    text(
                        "SELECT a.action_id,a.goal_id,a.request_id FROM control.work_attempts a "
                        "JOIN control.work_searches s USING(goal_id,operation_id) "
                        "WHERE NOT (s.record ? 'parentTaskRef') "
                        "AND (CAST(:after AS uuid) IS NULL OR a.action_id>:after) "
                        "ORDER BY a.action_id LIMIT 4"
                    ),
                    {"after": self.after},
                ).mappings()
            )
        if not rows:
            self.after = None
        for row in rows:
            self.after = row["action_id"]
            try:
                self.reconcile(row["goal_id"], row["request_id"])
            except ServiceFault:
                continue

    def _message(
        self, row: dict[str, Any], staged: _GoalWorkRow, *, cancel: bool
    ) -> dict[str, Any]:
        """Stage one fixed stop envelope; an existing persisted message is reused."""
        prior = staged.cancel if cancel else staged.withdraw
        if prior:
            return dict(prior)
        message = dict(
            protocolVersion="1",
            kind="task.cancel" if cancel else "work.withdraw",
            messageId=str(uuid4()),
            sentAt=timestamp(datetime.now(UTC)),
            networkId=self.store.settings.network_id,
            senderAgentId=self.store.settings.instance_id,
            recipientAgentId=str(row["provider_id"]),
            payload={"taskRef": staged.record["taskRef"]}
            if cancel
            else {"requestId": str(row["request_id"])},
        )
        validate_record("ProtocolMessage", message)
        if len(rfc8785.dumps(message)) > 1024:
            raise ServiceFault("payload_too_large", 413)
        if cancel:
            staged.cancel = message
        else:
            staged.withdraw = message
        return message

    def _deliver(self, client: WorkClient, action: UUID, keys: list[UUID], message: Any) -> None:
        """Send a stop message only after its persisted intent has terminal proof."""
        try:
            self.work.require_published([action], keys)
        except ServiceFault as error:
            raise _PublicationPending(error) from None
        client.deliver(message)

    def reconcile(self, goal: UUID, request: UUID) -> None:
        """Keep intent durable before I/O; only exact provider decisions settle uncertainty."""
        try:
            self._reconcile(goal, request)
        except _PublicationPending as pending:
            raise pending.fault from None

    def _reconcile(self, goal: UUID, request: UUID) -> None:
        keys: list[UUID] = []
        with self.store.pools.ordinary.begin() as connection:
            self._lock(connection)
            root = self.goals.load(connection, goal)
            self.goals.advance(connection, root)
            row = self.work._attempt(connection, goal, request)
            message = row["message"]
            if message is not None and (
                message["senderAgentId"] != self.store.settings.instance_id
                or message["payload"]["rootGoalRef"] != root["record"]["goalRef"]
            ):
                raise ServiceFault("forbidden", 403)
            staged = self.work._ensure(connection, row)
            claimed = "claimId" in row["record"]
            withdrawal = None
            client: WorkClient | None = None
            if claimed:
                client = self.clients.get(row["provider_id"])
                if (
                    client is None
                    or client.requester != self.goals.agent
                    or client.provider != row["provider_id"]
                ):
                    raise ServiceFault("peer_authority_unavailable")
                withdrawal = (
                    self._message(row, staged, cancel=False)
                    if staged.record["withdrawalState"] == "requested"
                    else None
                )
            self._remember(keys, self.work._commit(connection, staged))
        if not claimed or client is None:
            # A prepared request has no remote decision to query. Its absence
            # of a durable dispatch claim is authoritative local evidence;
            # it says nothing about earlier metadata disclosures or charges.
            self._publish_best_effort(keys)
            return
        if withdrawal:
            # The persisted withdraw message ID is the stop intent (N4); it must
            # be published before the message leaves this agent.
            self.work.require_published([row["action_id"]], keys)
        else:
            # Publish this commit before any remote I/O. Held across a provider
            # or allocation call, an unpublished relay would deny the requester's
            # own guard (``require_goal_work_publication``) for the whole call.
            self._publish_best_effort(keys)
        keys = []
        try:
            if withdrawal:
                client.deliver(withdrawal)
            decision = client.request(request)
            view = None
            if decision["decision"] == "accepted":
                if decision["acceptedTerms"] != row["record"].get("terms") or decision["taskRef"][
                    "agentId"
                ] != str(row["provider_id"]):
                    raise ServiceFault("invalid_service_response")
                with self.store.pools.control.begin() as connection:
                    self._lock(connection)
                    current = self.work._attempt(connection, goal, request)
                    staged = self.work._ensure(connection, current)
                    record = staged.record
                    if "taskRef" in record and record["taskRef"] != decision["taskRef"]:
                        raise ServiceFault("invalid_service_response")
                    record.update(taskRef=decision["taskRef"], requestState="accepted")
                    if record["withdrawalState"] != "none":
                        record["withdrawalState"] = "accepted"
                    cancellation = (
                        self._message(current, staged, cancel=True)
                        if record["cancelRequested"]
                        else None
                    )
                    self.work._save(staged, record)
                    self._remember(keys, self._commit_observed(connection, staged))
                if cancellation:
                    self._deliver(client, row["action_id"], keys, cancellation)
                else:
                    self._publish_best_effort(keys)
                keys = []
                view = client.task(UUID(decision["taskRef"]["taskId"]))
                if view["acceptedTerms"] != row["record"]["terms"]:
                    raise ServiceFault("invalid_service_response")
            with self.store.pools.control.begin() as connection:
                self._lock(connection)
                current = self.work._attempt(connection, goal, request)
                staged = self.work._ensure(connection, current)
                record = staged.record
                record["availability"] = "available"
                if view is not None:
                    self._observe(staged, view)
                elif decision["decision"] in {"declined", "withdrawn", "expired"}:
                    record["requestState"] = decision["decision"]
                    if record["withdrawalState"] != "none":
                        record["withdrawalState"] = "confirmed"
                    if record["cancelRequested"]:
                        record["cancellationState"] = "confirmed"
                else:
                    record["requestState"] = "uncertain"
                self.work._save(staged, record)
                self._remember(keys, self._commit_observed(connection, staged))
            # Publish the observation before the remote allocation reconcile.
            self._publish_best_effort(keys)
            keys = []
            unit = row["record"].get("terms", {}).get("requestUnitRef")
            if unit is None and message is not None:
                unit = message["payload"].get("requestUnitRef")
            if unit and UUID(unit["authorityAgentId"]) in self.roots:
                self.roots[UUID(unit["authorityAgentId"])].reconcile(UUID(unit["allocationId"]))
        except ServiceFault:
            with self.store.pools.control.begin() as connection:
                self._lock(connection)
                staged = self.work._ensure(connection, row)
                record = staged.record
                if (
                    record["requestState"] == "not_sent"
                    and record["withdrawalState"] == "confirmed"
                ):
                    self._remember(keys, self.work._commit(connection, staged))
                    return
                record["availability"] = "unavailable"
                if record["cancelRequested"] and record["cancellationState"] != "confirmed":
                    record["cancellationState"] = "unconfirmed"
                self.work._save(staged, record)
                self._remember(keys, self.work._commit(connection, staged))
            self._publish_best_effort(keys)
            raise
        # Resume publication of this pass's observation so page reads need no retry.
        self._publish_best_effort(keys)

    @staticmethod
    def _remember(keys: list[UUID], key: UUID | None) -> None:
        if key is not None:
            keys.append(key)

    def _commit_observed(self, connection: Connection, staged: _GoalWorkRow) -> UUID | None:
        """Commit a provider answer; a journal fault is not provider unavailability.

        The provider did answer. A custody outage, a pending earlier change or
        a full journal therefore leaves the pass uncommitted and is routed past
        the availability handler, exactly as ``_deliver`` does, instead of
        fabricating ``availability="unavailable"`` (and a sticky mandatory gap).
        """
        try:
            return self.work._commit(connection, staged)
        except ServiceFault as error:
            if error.code.startswith("journal_"):
                raise _PublicationPending(error) from None
            raise
        except OSError:
            raise _PublicationPending(ServiceFault("journal_unavailable")) from None

    def _publish_best_effort(self, keys: list[UUID]) -> None:
        """Publish after commit; failures stay pending for ``publish_due`` and dependents."""
        for key in keys:
            try:
                _publish_child(self.store, key)
            except ServiceFault:
                return

    def _observe(self, staged: _GoalWorkRow, view: dict[str, Any]) -> None:
        """Stage the root's observed child task (S4) without regressing newer proof.

        Mirrors ``AllocationTaskState.require_successor``: an older provider
        revision is ignored (out-of-order reads keep the newer proof), and an
        equal revision with a different core digest is a conflict. The dynamic
        child-stop and external-effect observations may change at one revision.
        """
        validate_record("TaskView", view)
        record = staged.record
        core = dict(view)
        core.pop("externalEffectState", None)
        core["cancellation"] = dict(view["cancellation"])
        core["cancellation"].pop("childrenStopState", None)
        fingerprint = digest(core)
        if staged.provider_revision is not None:
            if view["revision"] < staged.provider_revision:
                # Concurrent HTTP reads can finish out of order. Preserve the newer proof.
                return
            if (
                view["revision"] == staged.provider_revision
                and fingerprint != staged.provider_sha256
            ):
                raise ServiceFault("task_revision_conflict", 409)
        record.update(
            taskRef=view["taskRef"],
            taskLifecycle=view["lifecycle"],
            providerRevision=view["revision"],
            observedAt=(
                record["observedAt"]
                if "observedAt" in record
                and record.get("providerRevision") == view["revision"]
                and record.get("childrenStopState") == view["cancellation"]["childrenStopState"]
                and record.get("externalEffectState") == view.get("externalEffectState", "unknown")
                else timestamp(datetime.now(UTC))
            ),
            childrenStopState=view["cancellation"]["childrenStopState"],
            externalEffectState=view.get("externalEffectState", "unknown"),
        )
        if "progress" in view:
            record["taskProgress"] = view["progress"]
        else:
            record.pop("taskProgress", None)
        if "resultRef" in view:
            record["resultRef"] = view["resultRef"]
        if record["cancelRequested"]:
            record["cancellationState"] = "confirmed" if task_stopped(view) else "unconfirmed"
        staged.provider_revision = view["revision"]
        staged.provider_sha256 = fingerprint
