"""Reconcile recorded children without treating delivery or local stopping as remote cessation."""

from __future__ import annotations

from datetime import UTC, datetime
from typing import TYPE_CHECKING, Any
from uuid import UUID, uuid4

import rfc8785
from sqlalchemy import Connection, text
from sqlalchemy.exc import SQLAlchemyError

from mycelial.identity.models import AuthenticatedIdentity
from mycelial.services.contracts import validate_record
from mycelial.services.delegation import task_settled, task_stopped
from mycelial.services.history_retention import history_available
from mycelial.services.pagination import PageQuery
from mycelial.services.recovery_records import record_available
from mycelial.services.settings import ServiceFault

if TYPE_CHECKING:
    from mycelial.services.work import WorkStore


class DelegationTracker:
    """Use installed finite transports and a rotating four-child reconciliation batch."""

    def __init__(self, work: WorkStore) -> None:
        """Borrow the owning work store; received records cannot install transports."""
        self.work, self.store = work, work.store
        self.after: UUID | None = None
        self.task_after: UUID | None = None

    @staticmethod
    def _attempts(connection: Connection, parent: UUID, after: UUID, limit: int) -> list[Any]:
        return list(
            connection.execute(
                text(
                    "SELECT a.action_id,a.request_id,a.provider_id,a.record "
                    "FROM control.work_attempts a "
                    "JOIN control.work_searches s USING(goal_id,operation_id) "
                    "WHERE s.record->'parentTaskRef'->>'taskId'=:parent "
                    "AND (CAST(:after AS uuid) IS NULL OR a.action_id>CAST(:after AS uuid)) "
                    "ORDER BY a.action_id LIMIT :limit"
                ),
                {"parent": str(parent), "after": after, "limit": limit},
            ).mappings()
        )

    def progress(
        self, identity: AuthenticatedIdentity, parent: UUID, query: PageQuery | None = None
    ) -> dict[str, Any]:
        """Expose child control progress only to the parent's authorised owner."""
        query = query or PageQuery()
        with self.store.pools.control.begin() as connection:
            self.work.policy._lock_authority(connection)
            self.store.authorize(
                connection, identity.principal_id, "owner:records:read", identity.receiver_id
            )
            self.store.assert_identity_current(connection, identity)
            task = self.work.cancellation.load(connection, parent)
            network = UUID(self.store.settings.network_id)
            kind = f"children:{self.store.settings.instance_id}:{parent}"
            after = query.after(identity.principal_id, network, kind)
            rows = self._attempts(connection, parent, after, query.page.limit + 1)
            children = []
            for row in rows[: query.page.limit]:
                record = row["record"]
                child = {
                    "requestId": str(row["request_id"]),
                    "providerAgentId": str(row["provider_id"]),
                    "state": record.get(
                        "childState", "uncertain" if "claimId" in record else "pending"
                    ),
                    "stopRequested": "stopMessage" in record,
                }
                if "childTaskRef" in record:
                    child["taskRef"] = record["childTaskRef"]
                if "childExternalEffectState" in record:
                    child["externalEffectState"] = record["childExternalEffectState"]
                children.append(child)
            result: dict[str, Any] = {
                "taskRef": task["record"]["taskRef"],
                "children": children,
            }
            if len(rows) > query.page.limit:
                result["nextCursor"] = query.cursor(
                    rows[query.page.limit - 1]["action_id"],
                    identity.principal_id,
                    network,
                    kind,
                )
            validate_record("DelegationProgress", result)
            return result

    def poll(self) -> None:
        """Retry storage outages without losing recorded descendants or stopping the driver."""
        try:
            self._poll()
        except SQLAlchemyError:
            raise ServiceFault("storage_unavailable") from None

    def _poll(self) -> None:
        self._security_poll()
        with self.store.pools.ordinary.begin() as connection:
            self.work.fence(connection, None)
            rows = list(
                connection.execute(
                    text(
                        "SELECT a.action_id,s.record->'parentTaskRef'->>'taskId' AS parent "
                        "FROM control.work_attempts a "
                        "JOIN control.work_searches s USING(goal_id,operation_id) "
                        "WHERE s.record ? 'parentTaskRef' AND "
                        "(COALESCE(a.record->>'childState','') "
                        "NOT IN ('finished','never_accepted') "
                        "OR a.record->>'rootReconciled'='false') "
                        "AND (CAST(:after AS uuid) IS NULL OR a.action_id>CAST(:after AS uuid)) "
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
                self.reconcile(UUID(row["parent"]), row["action_id"])
            except ServiceFault:
                # Nothing is settled merely because a provider/authority is offline.
                continue

    def _security_poll(self) -> None:
        """Observe restrictions independently when a suspended requester cannot send a stop."""
        with self.store.pools.ordinary.begin() as connection:
            self.work.fence(connection, None)
            tasks = list(
                connection.execute(
                    text(
                        "SELECT task_id,requester_id FROM control.work_tasks "
                        "WHERE record->>'lifecycle'='open' "
                        "AND record->'acceptedTerms' ? 'parentTaskRef' "
                        "AND (CAST(:after AS uuid) IS NULL OR task_id>CAST(:after AS uuid)) "
                        "ORDER BY task_id LIMIT 4"
                    ),
                    {"after": self.task_after},
                ).mappings()
            )
        if not tasks:
            self.task_after = None
        for item in tasks:
            self.task_after = item["task_id"]
            denied = False
            try:
                self.work._membership(item["requester_id"])
            except ServiceFault as error:
                denied = error.status == 403
                if not denied:
                    continue
            with self.store.pools.control.begin() as connection:
                self.work.fence(connection, None)
                self.work.policy._lock_authority(connection)
                task = self.work.cancellation.load(connection, item["task_id"])
                if not denied:
                    try:
                        self.work.continuation(connection, task)
                    except ServiceFault as error:
                        denied = error.status == 403
                if denied:
                    self.work.cancellation.request(connection, task, "security_restricted")
                    self.work.cancellation.settle_pending(connection, task)

    def reconcile(self, parent: UUID, action: UUID) -> None:
        """Persist stop intent before I/O and settle only authoritative provider evidence."""
        with self.store.pools.ordinary.begin() as connection:
            generation = self.work.fence(connection, None)
            self.work.policy._lock_authority(connection)
            task = self.work.cancellation.load(connection, parent)
            self.work._advance_task(connection, task)
            row = self._load(connection, parent, action)
            message, record = row["message"], dict(row["record"])
            stopping = task["record"]["cancellation"]["state"] != "none"
            if not stopping and task["record"]["lifecycle"] == "open":
                try:
                    self.work.continuation(connection, task)
                except ServiceFault as error:
                    if error.status == 403:
                        self.work.cancellation.request(connection, task, "security_restricted")
                        stopping = True
                    else:
                        raise
            requester = task["requester_id"]
        try:
            self.work._membership(requester)
        except ServiceFault as error:
            if error.status == 403:
                with self.store.pools.control.begin() as connection:
                    self.work.fence(connection, generation)
                    self.work.policy._lock_authority(connection)
                    task = self.work.cancellation.load(connection, parent)
                    self.work.cancellation.request(connection, task, "security_restricted")
                    stopping = True
            elif not stopping:
                raise
        client = self.work.remote.get(row["provider_id"])
        if client is None:
            raise ServiceFault("child_authority_unavailable")
        if stopping:
            with self.store.pools.control.begin() as connection:
                self.work.fence(connection, generation)
                self.work.policy._lock_authority(connection)
                current = self._load(connection, parent, action)
                record = dict(current["record"])
                if "claimId" not in record:
                    # The local non-reclaimable dispatch claim is absent under
                    # the same lock that now blocks every fresh parent action.
                    record["childState"] = "never_accepted"
                    self._save(connection, action, record)
                    task = self.work.cancellation.load(connection, parent)
                    self.work.cancellation.children_state(connection, task)
                    self.work._save_task(connection, task)
                    self.work.cancellation.settle_pending(connection, task)
                    return
                if "stopMessage" not in record:
                    # Withdraw first, even if acceptance is still unknown. A
                    # subsequent accepted decision is cancelled using its real task.
                    record["stopMessage"] = self._message(
                        row["provider_id"], "work.withdraw", {"requestId": str(row["request_id"])}
                    )
                    self._save(connection, action, record)
            client.deliver(record["stopMessage"])
        decision = client.request(row["request_id"])
        child_state, task_ref = "uncertain", None
        child_view = None
        if decision["decision"] in {"declined", "withdrawn", "expired"}:
            child_state = "never_accepted"
        elif decision["decision"] == "accepted":
            if decision["acceptedTerms"] != record.get("terms"):
                raise ServiceFault("invalid_service_response")
            task_ref = decision["taskRef"]
            if stopping:
                with self.store.pools.control.begin() as connection:
                    self.work.fence(connection, generation)
                    self.work.policy._lock_authority(connection)
                    current = self._load(connection, parent, action)
                    record = dict(current["record"])
                    if record.get("stopMessage", {}).get("kind") != "task.cancel":
                        record["stopMessage"] = self._message(
                            row["provider_id"], "task.cancel", {"taskRef": task_ref}
                        )
                        self._save(connection, action, record)
                client.deliver(record["stopMessage"])
            child_view = client.task(UUID(task_ref["taskId"]))
            child_state = "finished" if task_stopped(child_view) else "accepted"
        # The accepted bounded terms survive private request erasure. Missing
        # raw content alone cannot establish that no allocation ever existed.
        unit = record.get("terms", {}).get("requestUnitRef")
        if unit is None and message is not None:
            unit = message["payload"].get("requestUnitRef")
        root_reconciled = unit is None and message is not None
        if unit is not None:
            root = self.work.roots.get(UUID(unit["authorityAgentId"]))
            if root is not None:
                try:
                    root.reconcile(UUID(unit["allocationId"]))
                    root_reconciled = child_view is None or task_settled(child_view)
                except ServiceFault:
                    # Provider stopping and the root's capacity observation are
                    # independent. Keep retrying the latter without erasing the former.
                    pass
        with self.store.pools.control.begin() as connection:
            self.work.fence(connection, generation)
            self.work.policy._lock_authority(connection)
            current = self._load(connection, parent, action)
            record = dict(current["record"])
            record["childState"] = child_state
            record["rootReconciled"] = root_reconciled
            if task_ref is not None:
                record["childTaskRef"] = task_ref
            if child_view is not None:
                record["childExternalEffectState"] = child_view.get(
                    "externalEffectState", "unknown"
                )
            self._save(connection, action, record)
            task = self.work.cancellation.load(connection, parent)
            prior_children = task["record"]["cancellation"]["childrenStopState"]
            self.work.cancellation.children_state(connection, task)
            cancellation = task["record"]["cancellation"]
            if cancellation["childrenStopState"] != prior_children:
                task["record"].update(
                    revision=task["record"]["revision"] + 1,
                    updatedAt=datetime.now(UTC).isoformat().replace("+00:00", "Z"),
                )
                self.work._save_task(connection, task)
            if cancellation["state"] == "requested" or (
                cancellation["state"] == "unconfirmed"
                and cancellation["childrenStopState"] == "confirmed"
            ):
                self.work.cancellation.settle_pending(connection, task)

    def _message(self, recipient: UUID, kind: str, payload: dict[str, Any]) -> dict[str, Any]:
        result = {
            "protocolVersion": "1",
            "kind": kind,
            "messageId": str(uuid4()),
            "sentAt": datetime.now(UTC).isoformat().replace("+00:00", "Z"),
            "networkId": self.store.settings.network_id,
            "senderAgentId": self.store.settings.instance_id,
            "recipientAgentId": str(recipient),
            "payload": payload,
        }
        validate_record("ProtocolMessage", result)
        return result

    @staticmethod
    def _save(connection: Connection, action: UUID, record: dict[str, Any]) -> None:
        if len(rfc8785.dumps(record)) > 12000:
            raise ServiceFault("payload_too_large", 413)
        connection.execute(
            text(
                "UPDATE control.work_attempts SET record=CAST(:record AS jsonb) "
                "WHERE action_id=:action"
            ),
            {"action": action, "record": rfc8785.dumps(record).decode()},
        )

    def _load(self, connection: Connection, parent: UUID, action: UUID) -> dict[str, Any]:
        row = (
            connection.execute(
                text(
                    "SELECT a.*,p.message,s.artifact_id AS source_id FROM control.work_attempts a "
                    "LEFT JOIN payload.work_attempts p USING(action_id) "
                    "JOIN control.work_searches s USING(goal_id,operation_id) "
                    "WHERE a.action_id=:action "
                    "AND s.record->'parentTaskRef'->>'taskId'=:parent"
                ),
                {"action": action, "parent": str(parent)},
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
