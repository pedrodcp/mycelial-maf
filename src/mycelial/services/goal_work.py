"""Retain owner-visible root request controls independently of remote task outcomes.

Root closure is recorded in the same local transaction as the goal transition.
Installed reconciliation sends durable messages afterward; receipts never prove
withdrawal or cessation. No caller-selected address or peer-provided goal outcome
is accepted here. Remote results remain references subject to their own access
and retention boundaries, never an implicit artifact transfer.
"""

from __future__ import annotations

from collections.abc import Callable, Mapping
from datetime import UTC, datetime
from typing import Any
from uuid import UUID, uuid4

import rfc8785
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
from mycelial.services.recovery_records import record_available
from mycelial.services.settings import ServiceFault
from mycelial.services.wire import decode_body
from mycelial.services.work import digest
from mycelial.services.work_client import WorkClient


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

    def _ensure(self, connection: Connection, row: dict[str, Any]) -> dict[str, Any]:
        record = connection.execute(
            text("SELECT record FROM control.goal_work WHERE action_id=:id"),
            {"id": row["action_id"]},
        ).scalar_one_or_none()
        if record is None:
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
        record = dict(record)
        current = self._default(row)
        if record["requestState"] == "not_sent" and current["requestState"] != "not_sent":
            # A background read can create this row before dispatch claims it.
            # The durable claim supersedes that earlier local absence of a send.
            record["requestState"] = current["requestState"]
        elif record["requestState"] == "uncertain" and current["requestState"] == "accepted":
            record["requestState"] = "accepted"
        if "taskRef" in current and "taskRef" not in record:
            record["taskRef"] = current["taskRef"]
        self._save(connection, row["action_id"], record)
        return record

    @staticmethod
    def _save(connection: Connection, action: UUID, record: dict[str, Any]) -> None:
        previous = connection.execute(
            text("SELECT record FROM control.goal_work WHERE action_id=:id"),
            {"id": action},
        ).scalar_one()
        if previous == record:
            return
        record.update(revision=record["revision"] + 1, updatedAt=timestamp(datetime.now(UTC)))
        validate_record("GoalWorkRecord", record)
        if len(rfc8785.dumps(record)) > 4096:
            raise ServiceFault("payload_too_large", 413)
        connection.execute(
            text("UPDATE control.goal_work SET record=CAST(:record AS jsonb) WHERE action_id=:id"),
            {"id": action, "record": rfc8785.dumps(record).decode()},
        )

    def close(self, connection: Connection, goal: UUID, *, cancel: bool) -> None:
        """Fence every prepared root attempt, even if no request unit has yet been allocated."""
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
            record = self._ensure(connection, row)
            before = rfc8785.dumps(record)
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
            if rfc8785.dumps(record) != before:
                self._save(connection, row["action_id"], record)

    def page(self, identity: AuthenticatedIdentity, goal: UUID, query: PageQuery) -> dict[str, Any]:
        """Read retained observations without turning availability into authority."""
        try:
            return self._page(identity, goal, query)
        except SQLAlchemyError:
            raise ServiceFault("storage_unavailable") from None

    def _page(
        self, identity: AuthenticatedIdentity, goal: UUID, query: PageQuery
    ) -> dict[str, Any]:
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
                record = self._ensure(
                    connection, self._attempt(connection, goal, row["request_id"])
                )
                records.append(record)
            result = {"goalRef": root["record"]["goalRef"], "items": records}
            if len(rows) > query.page.limit:
                result["nextCursor"] = query.cursor(
                    rows[query.page.limit - 1]["action_id"],
                    identity.principal_id,
                    UUID(self.store.settings.network_id),
                    kind,
                )
            validate_record("GoalWorkPage", result)
            return result

    def command(
        self, identity: AuthenticatedIdentity, goal: UUID, request: UUID, content: bytes
    ) -> dict[str, Any]:
        """Request cancellation of one known remote task without altering its goal lifecycle."""
        body = decode_body(content)
        validate_record("GoalWorkCommand", body)
        retained: dict[str, Any] = {}

        def revision(connection: Connection) -> int:
            self.goals.load(connection, goal)
            row = self._attempt(connection, goal, request)
            retained["row"] = row
            retained["record"] = self._ensure(connection, row)
            return int(retained["record"]["revision"])

        def mutate(connection: Connection) -> dict[str, Any]:
            record: dict[str, Any] = retained["record"]
            if "taskRef" not in record:
                raise ServiceFault("task_acceptance_unknown", 409)
            record["cancelRequested"] = True
            if record["cancellationState"] != "confirmed":
                record["cancellationState"] = "requested"
            self._save(connection, retained["row"]["action_id"], record)
            return record

        return CommandLedger(self.store, safety=True).execute(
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
        )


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
        self, connection: Connection, row: dict[str, Any], *, cancel: bool, record: dict[str, Any]
    ) -> dict[str, Any]:
        prior = connection.execute(
            text(
                "SELECT CASE WHEN :cancel THEN cancel_message ELSE withdraw_message END "
                "FROM control.goal_work WHERE action_id=:id"
            ),
            {"id": row["action_id"], "cancel": cancel},
        ).scalar_one_or_none()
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
            payload={"taskRef": record["taskRef"]}
            if cancel
            else {"requestId": str(row["request_id"])},
        )
        validate_record("ProtocolMessage", message)
        if len(rfc8785.dumps(message)) > 1024:
            raise ServiceFault("payload_too_large", 413)
        connection.execute(
            text(
                "UPDATE control.goal_work SET cancel_message=CASE WHEN :cancel THEN "
                "CAST(:message AS jsonb) ELSE cancel_message END, "
                "withdraw_message=CASE WHEN :cancel THEN withdraw_message ELSE "
                "CAST(:message AS jsonb) END WHERE action_id=:id"
            ),
            {"id": row["action_id"], "message": rfc8785.dumps(message).decode(), "cancel": cancel},
        )
        return message

    def reconcile(self, goal: UUID, request: UUID) -> None:
        """Keep intent durable before I/O; only exact provider decisions settle uncertainty."""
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
            record = self.work._ensure(connection, row)
            if "claimId" not in row["record"]:
                # A prepared request has no remote decision to query. Its absence
                # of a durable dispatch claim is authoritative local evidence;
                # it says nothing about earlier metadata disclosures or charges.
                return
            client = self.clients.get(row["provider_id"])
            if (
                client is None
                or client.requester != self.goals.agent
                or client.provider != row["provider_id"]
            ):
                raise ServiceFault("peer_authority_unavailable")
            withdrawal = (
                self._message(connection, row, cancel=False, record=record)
                if record["withdrawalState"] == "requested"
                else None
            )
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
                    record = self.work._ensure(connection, current)
                    if "taskRef" in record and record["taskRef"] != decision["taskRef"]:
                        raise ServiceFault("invalid_service_response")
                    record.update(taskRef=decision["taskRef"], requestState="accepted")
                    if record["withdrawalState"] != "none":
                        record["withdrawalState"] = "accepted"
                    cancellation = (
                        self._message(connection, current, cancel=True, record=record)
                        if record["cancelRequested"]
                        else None
                    )
                    self.work._save(connection, current["action_id"], record)
                if cancellation:
                    client.deliver(cancellation)
                view = client.task(UUID(decision["taskRef"]["taskId"]))
                if view["acceptedTerms"] != row["record"]["terms"]:
                    raise ServiceFault("invalid_service_response")
            with self.store.pools.control.begin() as connection:
                self._lock(connection)
                current = self.work._attempt(connection, goal, request)
                record = self.work._ensure(connection, current)
                record["availability"] = "available"
                if view is not None:
                    self._observe(connection, current, record, view)
                elif decision["decision"] in {"declined", "withdrawn", "expired"}:
                    record["requestState"] = decision["decision"]
                    if record["withdrawalState"] != "none":
                        record["withdrawalState"] = "confirmed"
                    if record["cancelRequested"]:
                        record["cancellationState"] = "confirmed"
                else:
                    record["requestState"] = "uncertain"
                self.work._save(connection, current["action_id"], record)
            unit = row["record"].get("terms", {}).get("requestUnitRef")
            if unit is None and message is not None:
                unit = message["payload"].get("requestUnitRef")
            if unit and UUID(unit["authorityAgentId"]) in self.roots:
                self.roots[UUID(unit["authorityAgentId"])].reconcile(UUID(unit["allocationId"]))
        except ServiceFault:
            with self.store.pools.control.begin() as connection:
                self._lock(connection)
                record = self.work._ensure(connection, row)
                if (
                    record["requestState"] == "not_sent"
                    and record["withdrawalState"] == "confirmed"
                ):
                    return
                record["availability"] = "unavailable"
                if record["cancelRequested"] and record["cancellationState"] != "confirmed":
                    record["cancellationState"] = "unconfirmed"
                self.work._save(connection, row["action_id"], record)
            raise

    def _observe(
        self,
        connection: Connection,
        row: dict[str, Any],
        record: dict[str, Any],
        view: dict[str, Any],
    ) -> None:
        validate_record("TaskView", view)
        prior = (
            connection.execute(
                text(
                    "SELECT provider_revision,provider_sha256 FROM control.goal_work "
                    "WHERE action_id=:id"
                ),
                {"id": row["action_id"]},
            )
            .mappings()
            .one()
        )
        core = dict(view)
        core.pop("externalEffectState", None)
        core["cancellation"] = dict(view["cancellation"])
        core["cancellation"].pop("childrenStopState", None)
        fingerprint = digest(core)
        if prior["provider_revision"] is not None:
            if view["revision"] < prior["provider_revision"]:
                # Concurrent HTTP reads can finish out of order. Preserve the newer proof.
                return
            if (
                view["revision"] == prior["provider_revision"]
                and fingerprint != prior["provider_sha256"]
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
        connection.execute(
            text(
                "UPDATE control.goal_work SET provider_revision=:revision,provider_sha256=:sha "
                "WHERE action_id=:id"
            ),
            {"id": row["action_id"], "revision": view["revision"], "sha": fingerprint},
        )
