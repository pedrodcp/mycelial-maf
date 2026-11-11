"""Observe expiry and quarantine without claiming unapproved physical cleanup.

Read guards enforce retention independently. This bounded maintenance slice is
intentionally non-destructive: deletion remains blocked pending explicit approval
of the expiry-only cleanup operations recorded in the ticket's follow-up.
"""

from __future__ import annotations

import base64
import hashlib
import re
from datetime import UTC, datetime, timedelta
from typing import Any
from uuid import UUID, uuid4

import rfc8785
from sqlalchemy import Connection, text
from sqlalchemy.exc import SQLAlchemyError

from mycelial.identity.models import AuthenticatedIdentity
from mycelial.services.contracts import validate_record
from mycelial.services.goals import GoalStore, timestamp
from mycelial.services.pagination import PageQuery
from mycelial.services.settings import ServiceFault
from mycelial.services.store import ControlStore, charge
from mycelial.services.wire import PageRequest, decode_value

# These fixed metadata queries never return payload values, criteria or errors.
# Expiry comes from the operator profile and authenticated first-collection clocks.
PREVIEW_SQL = """
WITH candidates AS (
 SELECT 'registered_content'::text AS kind,p.artifact_id::text AS record_key,
    control.retention_bound(p.artifact_id) AS delete_by,
    control.retention_bound(p.artifact_id) IS NOT NULL AS source_known
 FROM payload.origin_contents p
 UNION ALL
 SELECT 'partial_artifact',a.artifact_id::text,least(a.delete_by,a.due_by),true
 FROM control.artifacts a WHERE a.state IN ('receiving','failed') AND a.reserved_bytes>0
 UNION ALL
 SELECT b.kind,b.record_key,least(b.delete_by,
    (SELECT min(control.retention_bound(x)) FROM unnest(b.content_ids) x)),
    NOT EXISTS(SELECT 1 FROM unnest(b.content_ids) x WHERE control.retention_bound(x) IS NULL)
 FROM control.retention_bindings b
 UNION ALL
 SELECT 'work_request',r.requester_id::text||':'||r.request_id::text,
    least(r.delete_by,r.received_at+s.input_seconds*interval '1 second'),true
 FROM control.work_requests r JOIN payload.work_requests p USING(requester_id,request_id)
 CROSS JOIN control.retention_policy s
 UNION ALL
 SELECT 'task_input',t.task_id::text,
    least(t.input_delete_by,t.input_collected_at+s.input_seconds*interval '1 second'),
    t.input_collected_at IS NOT NULL
 FROM control.work_tasks t JOIN payload.work_tasks p USING(task_id)
 CROSS JOIN control.retention_policy s WHERE p.input IS NOT NULL
 UNION ALL
 SELECT 'worker_result',r.task_id::text,
    least(r.delete_by,r.created_at+s.result_seconds*interval '1 second',
        t.input_delete_by,t.input_collected_at+s.input_seconds*interval '1 second',
        (SELECT min(control.retention_bound(x)) FROM unnest(r.source_ids) x)),
    NOT EXISTS(SELECT 1 FROM unnest(r.source_ids) x WHERE control.retention_bound(x) IS NULL)
 FROM control.worker_result_retention r JOIN payload.worker_results p USING(task_id)
 JOIN control.work_tasks t USING(task_id) CROSS JOIN control.retention_policy s
 UNION ALL
 SELECT 'checkpoint',c.checkpoint_id::text,
    least(c.delete_by,(c.record->>'createdAt')::timestamptz
        +s.knowledge_seconds*interval '1 second',t.input_delete_by,
        t.input_collected_at+s.input_seconds*interval '1 second',
        (SELECT min(control.retention_bound(x)) FROM unnest(c.source_ids) x)),
    NOT EXISTS(SELECT 1 FROM unnest(c.source_ids) x WHERE control.retention_bound(x) IS NULL)
 FROM control.worker_checkpoints c JOIN payload.worker_checkpoints p USING(checkpoint_id)
 JOIN control.work_tasks t USING(task_id) CROSS JOIN control.retention_policy s
 UNION ALL
 SELECT 'validation',p.validation_id::text,
    least((p.record->'binding'->>'evidenceDeleteBy')::timestamptz,
        (SELECT min(control.retention_bound((r->>'artifactId')::uuid))
         FROM jsonb_array_elements(jsonb_build_array(p.record->'binding'->'result')||
            (p.record->'binding'->'evidence')) r)),
    NOT EXISTS(SELECT 1 FROM jsonb_array_elements(
        jsonb_build_array(p.record->'binding'->'result')||(p.record->'binding'->'evidence')) r
        WHERE control.retention_bound((r->>'artifactId')::uuid) IS NULL)
 FROM payload.result_validations p
 UNION ALL
 SELECT 'finite_event',i.receipt_id::text,
    least((i.receipt->>'receivedAt')::timestamptz+s.history_seconds*interval '1 second',
        (p.body->>'expiresAt')::timestamptz),true
 FROM control.inbox i JOIN payload.deliveries p ON p.id=i.receipt_id
 CROSS JOIN control.retention_policy s WHERE i.channel='event' AND p.body IS NOT NULL
    AND NOT EXISTS(SELECT 1 FROM control.retention_quarantine q
        WHERE q.kind='delivery' AND q.record_key=p.id::text)
 UNION ALL
 SELECT q.kind,q.record_key,NULL::timestamptz,false FROM control.retention_quarantine q
)
 , evaluated AS (
 SELECT c.kind,c.record_key,c.delete_by,
    c.source_known AND NOT EXISTS(SELECT 1 FROM control.retention_quarantine q
        WHERE q.record_key=c.record_key AND q.kind=CASE c.kind
        WHEN 'checkpoint' THEN 'worker_checkpoints'
        WHEN 'worker_result' THEN 'worker_results' ELSE c.kind END) AS source_known
 FROM candidates c
 WHERE NOT c.source_known OR c.delete_by<=clock_timestamp()
    OR EXISTS(SELECT 1 FROM control.retention_quarantine q
        WHERE q.record_key=c.record_key AND q.kind=CASE c.kind
        WHEN 'checkpoint' THEN 'worker_checkpoints'
        WHEN 'worker_result' THEN 'worker_results' ELSE c.kind END)
), grouped AS (
 SELECT kind,record_key,min(delete_by) AS delete_by,bool_and(source_known) AS source_known
 FROM evaluated GROUP BY kind,record_key
)
SELECT kind,record_key,delete_by,source_known FROM grouped
WHERE (kind,record_key)>(:after_kind,:after_key)
ORDER BY kind,record_key LIMIT :limit

"""


class RetentionStore:
    """Keep bounded owner-visible expiry observations separate from deletion claims."""

    def __init__(self, store: ControlStore) -> None:
        """Bind observations to one private agent and its operator-managed periods."""
        self.store, self.goals = store, GoalStore(store)

    def _preview(
        self,
        connection: Connection,
        after: tuple[str, str] = ("", ""),
        *,
        limit: int = 64,
    ) -> dict[str, Any]:
        rows = list(
            connection.execute(
                text(PREVIEW_SQL),
                {"after_kind": after[0], "after_key": after[1], "limit": limit + 1},
            ).mappings()
        )
        items = [
            dict(
                kind=row["kind"],
                recordKey=row["record_key"],
                deleteBy=timestamp(row["delete_by"]) if row["delete_by"] else None,
                sourceKnown=row["source_known"],
                removalBlocked=True,
            )
            for row in rows[:limit]
        ]
        result = dict(
            agentId=self.store.settings.instance_id,
            generatedAt=timestamp(datetime.now(UTC)),
            state="cleanup_approval_required",
            truncated=len(rows) > limit,
            items=items,
        )
        return result

    def _preview_context(self, identity: AuthenticatedIdentity) -> str:
        digest = hashlib.sha256(
            rfc8785.dumps(
                [
                    str(identity.principal_id),
                    self.store.settings.instance_id,
                    "retention-preview-v1",
                ]
            )
        ).digest()
        return base64.urlsafe_b64encode(digest).rstrip(b"=").decode("ascii")

    @staticmethod
    def _valid_preview_key(kind: str, key: str) -> bool:
        return bool(
            re.fullmatch(r"[a-z][a-z0-9_]{0,63}", kind)
            and re.fullmatch(r"[A-Za-z0-9_:.@/-]{1,256}", key)
        )

    def _preview_cursor(self, identity: AuthenticatedIdentity, kind: str, key: str) -> str:
        if not self._valid_preview_key(kind, key):
            raise ServiceFault("invalid_request", 400)
        token = (
            base64.urlsafe_b64encode(rfc8785.dumps([kind, key, self._preview_context(identity)]))
            .rstrip(b"=")
            .decode("ascii")
        )
        if len(token) > 512:
            raise ServiceFault("invalid_request", 400)
        return token

    def _preview_after(self, identity: AuthenticatedIdentity, query: PageQuery) -> tuple[str, str]:
        if query.page.limit > 64 or query.filters.parameters():
            raise ServiceFault("invalid_request", 400)
        token = query.page.cursor
        if token is None:
            return "", ""
        try:
            raw = base64.b64decode(token + "=" * (-len(token) % 4), altchars=b"-_", validate=True)
            value = decode_value(raw, max_bytes=512)
            if (
                not isinstance(value, list)
                or len(value) != 3
                or any(not isinstance(item, str) for item in value)
                or not self._valid_preview_key(value[0], value[1])
                or value[2] != self._preview_context(identity)
                or rfc8785.dumps(value) != raw
                or self._preview_cursor(identity, value[0], value[1]) != token
            ):
                raise ValueError
            return value[0], value[1]
        except ValueError, TypeError, UnicodeError, ServiceFault:
            raise ServiceFault("invalid_request", 400) from None

    def _observe(self, connection: Connection, artifact: UUID, until: datetime) -> None:
        row = (
            connection.execute(
                text(
                    "SELECT c.content_sha256,p.data IS NULL AS external "
                    "FROM control.origin_contents c "
                    "JOIN payload.origin_contents p USING(artifact_id) "
                    "WHERE c.artifact_id=:id"
                ),
                {"id": artifact},
            )
            .mappings()
            .one_or_none()
        )
        if row is None:
            return
        previous = connection.execute(
            text("SELECT report_id FROM control.deletion_reports WHERE artifact_id=:id"),
            {"id": artifact},
        ).scalar_one_or_none()
        identifier = previous or uuid4()
        now = datetime.now(UTC)
        shared = connection.execute(
            text(
                "SELECT EXISTS(SELECT 1 FROM control.disclosure_decisions "
                "WHERE origin_artifact_id=:id AND claim_id IS NOT NULL) OR "
                "EXISTS(SELECT 1 FROM control.disclosure_sends WHERE artifact_id=:id "
                "AND state IN ('uncertain','settled') AND outcome IS DISTINCT FROM 'not_sent')"
            ),
            {"id": artifact},
        ).scalar_one()
        record: dict[str, Any] = dict(
            reportId=str(identifier),
            artifactRef=dict(
                ownerAgentId=self.store.settings.instance_id,
                artifactId=str(artifact),
                sha256=row["content_sha256"],
            ),
            reportedByAgentId=self.store.settings.instance_id,
            reportedAt=timestamp(now),
            accessBlockedAt=timestamp(until),
            localContent="failed"
            if row["external"] or now >= until + timedelta(seconds=900)
            else "present",
            backups="unknown",
            remoteCopies="unconfirmed" if shared else "not_sent",
            reasonCode="cleanup_approval_required",
        )
        validate_record("DeletionReport", record)
        if previous is None:
            charge(connection, 4096, 0, safety=True, admission=False)
        connection.execute(
            text(
                "INSERT INTO control.deletion_reports VALUES "
                "(:report,:artifact,CAST(:record AS jsonb),1) "
                "ON CONFLICT(artifact_id) DO UPDATE SET record=excluded.record,"
                "attempts=control.deletion_reports.attempts+1"
            ),
            {"report": identifier, "artifact": artifact, "record": rfc8785.dumps(record).decode()},
        )

    def poll(self) -> dict[str, Any]:
        """Record only bounded dry-run observations; never unlink, erase or free capacity."""
        try:
            with self.store.pools.ordinary.begin() as connection:
                self.goals.lock(connection)
                health = (
                    connection.execute(
                        text(
                            "SELECT cursor_kind,cursor_key FROM control.retention_health "
                            "WHERE singleton FOR UPDATE"
                        )
                    )
                    .mappings()
                    .one()
                )
                after = (health["cursor_kind"], health["cursor_key"])
                preview = self._preview(connection, after)
                if not preview["items"] and after != ("", ""):
                    preview = self._preview(connection)
                last = (
                    (preview["items"][-1]["kind"], preview["items"][-1]["recordKey"])
                    if preview["items"]
                    else ("", "")
                )
                for item in preview["items"]:
                    if not item["sourceKnown"]:
                        quarantine_kind = {
                            "checkpoint": "worker_checkpoints",
                            "worker_result": "worker_results",
                        }.get(item["kind"], item["kind"])
                        exists = connection.execute(
                            text(
                                "SELECT 1 FROM control.retention_quarantine WHERE "
                                "kind=:kind AND record_key=:key"
                            ),
                            {"kind": quarantine_kind, "key": item["recordKey"]},
                        ).scalar_one_or_none()
                        if exists is None:
                            charge(connection, 1024, 0, safety=True, admission=False)
                            connection.execute(
                                text(
                                    "INSERT INTO control.retention_quarantine"
                                    "(kind,record_key,reason) "
                                    "VALUES (:kind,:key,'source_evidence_missing')"
                                ),
                                {"kind": quarantine_kind, "key": item["recordKey"]},
                            )
                    if item["kind"] == "registered_content" and item["sourceKnown"]:
                        self._observe(
                            connection,
                            UUID(item["recordKey"]),
                            datetime.fromisoformat(item["deleteBy"]),
                        )
                quarantined = connection.execute(
                    text("SELECT count(*) FROM control.retention_quarantine")
                ).scalar_one()
                policy = (
                    connection.execute(
                        text("SELECT * FROM control.retention_policy WHERE singleton")
                    )
                    .mappings()
                    .one()
                )
                settings = self.store.settings
                matches = (
                    policy["input_seconds"],
                    policy["result_seconds"],
                    policy["knowledge_seconds"],
                    policy["history_seconds"],
                ) == (
                    settings.input_retention_seconds,
                    settings.result_retention_seconds,
                    settings.knowledge_retention_seconds,
                    settings.history_retention_seconds,
                )
                overdue = sum(
                    1
                    for item in preview["items"]
                    if item["deleteBy"]
                    and datetime.fromisoformat(item["deleteBy"]) + timedelta(seconds=900)
                    <= datetime.now(UTC)
                )
                state = (
                    "policy_sync_required"
                    if not matches
                    else "provenance_quarantined"
                    if quarantined
                    else "cleanup_failed"
                    if overdue
                    else "cleanup_approval_required"
                )
                connection.execute(
                    text(
                        "UPDATE control.retention_health "
                        "SET checked_at=clock_timestamp(),state=:state,"
                        "cleaned=0,failures=:failures,quarantined=:quarantine,"
                        "pending=:pending,pending_truncated=:truncated,"
                        "cursor_kind=:cursor_kind,cursor_key=:cursor_key WHERE singleton"
                    ),
                    {
                        "state": state,
                        "failures": overdue,
                        "quarantine": quarantined,
                        "pending": len(preview["items"]),
                        "truncated": preview["truncated"],
                        "cursor_kind": last[0],
                        "cursor_key": last[1],
                    },
                )
                validate_record("RetentionPreview", preview)
                return preview
        except SQLAlchemyError:
            raise ServiceFault("retention_unavailable") from None

    def preview(
        self,
        identity: AuthenticatedIdentity,
        query: PageQuery | None = None,
    ) -> dict[str, Any]:
        """Read one bounded compound-key page after current owner authorisation."""
        query = query or PageQuery(PageRequest())
        with self.store.pools.ordinary.begin() as connection:
            self.goals._owner(connection, identity)
            after = self._preview_after(identity, query)
            result = self._preview(connection, after, limit=query.page.limit)
            if result["truncated"]:
                last = result["items"][-1]
                result["nextCursor"] = self._preview_cursor(
                    identity, last["kind"], last["recordKey"]
                )
            validate_record("RetentionPreview", result)
            return result

    def status(self, identity: AuthenticatedIdentity) -> dict[str, Any]:
        """Expose blocked/unknown maintenance without a fabricated successful cleanup gate."""
        with self.store.pools.control.begin() as connection:
            self.goals._owner(connection, identity)
            row = (
                connection.execute(text("SELECT * FROM control.retention_health WHERE singleton"))
                .mappings()
                .one()
            )
            state = row["state"]
            if row["checked_at"] is None and datetime.now(UTC) >= row[
                "observing_since"
            ] + timedelta(seconds=900):
                state = "cleanup_failed"
            if row["checked_at"] is not None and datetime.now(UTC) >= row["checked_at"] + timedelta(
                seconds=900
            ):
                state = "cleanup_failed"
            result = dict(
                agentId=self.store.settings.instance_id,
                state=state,
                checkedAt=timestamp(row["checked_at"]) if row["checked_at"] else None,
                cleaned=0,
                failures=row["failures"],
                pending=row["pending"],
                pendingTruncated=row["pending_truncated"],
                quarantined=row["quarantined"],
                requiresApproval=True,
            )
            validate_record("RetentionStatus", result)
            return result

    def read(self, identity: AuthenticatedIdentity, report: UUID) -> dict[str, Any]:
        """Read an owner-private logical deletion observation, never proof of erasure."""
        with self.store.pools.control.begin() as connection:
            self.goals._owner(connection, identity)
            record = connection.execute(
                text("SELECT record FROM control.deletion_reports WHERE report_id=:id"),
                {"id": report},
            ).scalar_one_or_none()
            if record is None:
                raise ServiceFault("not_found", 404)
            validate_record("DeletionReport", record)
            return dict(record)

    def page(self, identity: AuthenticatedIdentity, query: PageQuery) -> dict[str, Any]:
        """Page bounded report UUIDs with a principal/agent/query-bound cursor."""
        with self.store.pools.control.begin() as connection:
            self.goals._owner(connection, identity)
            network = UUID(self.store.settings.network_id)
            kind = "deletions:" + self.store.settings.instance_id
            after = query.after(identity.principal_id, network, kind)
            rows = list(
                connection.execute(
                    text(
                        "SELECT report_id,record FROM control.deletion_reports "
                        "WHERE report_id>:after ORDER BY report_id LIMIT :limit"
                    ),
                    {"after": after, "limit": query.page.limit + 1},
                ).mappings()
            )
            items = [dict(row["record"]) for row in rows[: query.page.limit]]
            for item in items:
                validate_record("DeletionReport", item)
            result: dict[str, Any] = {"items": items}
            if len(rows) > query.page.limit:
                result["nextCursor"] = query.cursor(
                    rows[query.page.limit - 1]["report_id"], identity.principal_id, network, kind
                )
            return result
