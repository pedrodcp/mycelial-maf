"""Remove proven-expired local payloads and report logical outcomes separately.

Fixed database functions verify source clocks and operator policy themselves.
File cleanup uses an operator-owned volume and durable unlink before releasing
quota. Neither SQL removal nor local unlink attests physical or remote erasure.
"""

from __future__ import annotations

import base64
import hashlib
import re
from datetime import UTC, datetime, timedelta
from pathlib import Path
from typing import Any
from uuid import UUID, uuid4

import rfc8785
from sqlalchemy import Connection, text
from sqlalchemy.exc import SQLAlchemyError

from mycelial.identity.models import AuthenticatedIdentity
from mycelial.services.contracts import validate_record
from mycelial.services.goals import GoalStore, timestamp
from mycelial.services.pagination import PageQuery
from mycelial.services.retention_files import ArtifactCleanup
from mycelial.services.settings import ServiceFault
from mycelial.services.store import ControlStore, charge
from mycelial.services.wire import PageRequest, decode_value

# These fixed metadata queries never return payload values, criteria or errors.
# Expiry comes from the operator profile and authenticated first-collection clocks.
PREVIEW_SQL = """
SELECT kind,record_key,delete_by,source_known,removal_blocked
FROM control.retention_candidates()
WHERE (NOT source_known OR delete_by<=clock_timestamp())
    AND (kind,record_key)>(:after_kind,:after_key)
ORDER BY kind,record_key LIMIT :limit
"""


class RetentionStore:
    """Run bounded cleanup while keeping evidence, authority and outcomes distinct."""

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
        matches = self._policy_matches(connection)
        items = [
            dict(
                kind=row["kind"],
                recordKey=row["record_key"],
                deleteBy=timestamp(row["delete_by"]) if row["delete_by"] else None,
                sourceKnown=row["source_known"],
                removalBlocked=row["removal_blocked"]
                or not row["source_known"]
                or not matches
                or (row["kind"] == "artifact" and self.store.settings.artifact_volume is None),
            )
            for row in rows[:limit]
        ]
        result = dict(
            agentId=self.store.settings.instance_id,
            generatedAt=timestamp(datetime.now(UTC)),
            state="ready" if matches else "policy_sync_required",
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

    def _policy_matches(self, connection: Connection) -> bool:
        """Never erase using a stale operator profile after local configuration changes."""
        row = (
            connection.execute(text("SELECT * FROM control.retention_policy WHERE singleton"))
            .mappings()
            .one()
        )
        settings = self.store.settings
        return (
            row["input_seconds"],
            row["result_seconds"],
            row["knowledge_seconds"],
            row["history_seconds"],
        ) == (
            settings.input_retention_seconds,
            settings.result_retention_seconds,
            settings.knowledge_retention_seconds,
            settings.history_retention_seconds,
        )

    def _observe(
        self,
        connection: Connection,
        artifact: UUID,
        until: datetime | None,
        failure: str | None = None,
    ) -> None:
        """Require durable removal evidence; absence alone never proves deletion."""
        digest = connection.execute(
            text(
                "SELECT content_sha256 FROM control.origin_contents WHERE artifact_id=:id "
                "UNION ALL SELECT content_sha256 FROM control.artifacts WHERE artifact_id=:id "
                "LIMIT 1"
            ),
            {"id": artifact},
        ).scalar_one_or_none()
        if digest is None:
            return
        proof = (
            connection.execute(
                text(
                    "SELECT delete_by,removed_at FROM control.retention_removals WHERE "
                    "kind IN ('registered_content','artifact') AND record_key=:key "
                    "ORDER BY removed_at DESC LIMIT 1"
                ),
                {"key": str(artifact)},
            )
            .mappings()
            .one_or_none()
        )
        present = connection.execute(
            text(
                "SELECT EXISTS(SELECT 1 FROM payload.origin_contents WHERE artifact_id=:id) OR "
                "EXISTS(SELECT 1 FROM payload.artifacts WHERE artifact_id=:id) OR "
                "EXISTS(SELECT 1 FROM control.artifacts WHERE artifact_id=:id AND reserved_bytes>0)"
            ),
            {"id": artifact},
        ).scalar_one()
        previous = connection.execute(
            text("SELECT report_id FROM control.deletion_reports WHERE artifact_id=:id"),
            {"id": artifact},
        ).scalar_one_or_none()
        identifier = previous or uuid4()
        shared = connection.execute(
            text(
                "SELECT EXISTS(SELECT 1 FROM control.disclosure_decisions WHERE "
                "origin_artifact_id=:id "
                "AND claim_id IS NOT NULL) OR EXISTS(SELECT 1 FROM control.disclosure_sends "
                "WHERE artifact_id=:id AND state IN ('uncertain','settled') "
                "AND outcome IS DISTINCT FROM 'not_sent')"
            ),
            {"id": artifact},
        ).scalar_one()
        now = datetime.now(UTC)
        deleted = proof is not None and not present
        bound = until if until is not None else proof["delete_by"] if proof is not None else None
        overdue = bound is not None and now >= bound + timedelta(seconds=900)
        record: dict[str, Any] = dict(
            reportId=str(identifier),
            artifactRef=dict(
                ownerAgentId=self.store.settings.instance_id,
                artifactId=str(artifact),
                sha256=digest,
            ),
            reportedByAgentId=self.store.settings.instance_id,
            reportedAt=timestamp(now),
            localContent="deleted"
            if deleted
            else "failed"
            if failure or overdue or bound is None
            else "present",
            backups="unknown",
            remoteCopies="unconfirmed" if shared else "not_sent",
            reasonCode="logical_local_removal"
            if deleted
            else failure
            or (
                "cleanup_deadline_exceeded"
                if overdue
                else "source_evidence_missing"
                if bound is None
                else "cleanup_pending"
            ),
        )
        if bound is not None:
            record["accessBlockedAt"] = timestamp(bound)
        validate_record("DeletionReport", record)
        if previous is None:
            charge(connection, 4096, 0, safety=True, admission=False)
        connection.execute(
            text(
                "INSERT INTO control.deletion_reports VALUES (:report,:artifact,CAST(:record AS "
                "jsonb),1) "
                "ON CONFLICT(artifact_id) DO UPDATE SET record=excluded.record,"
                "attempts=control.deletion_reports.attempts+1"
            ),
            {"report": identifier, "artifact": artifact, "record": rfc8785.dumps(record).decode()},
        )

    def _cleanup_files(
        self, connection: Connection, items: list[dict[str, Any]]
    ) -> tuple[int, int]:
        """Attempt at most one private-volume batch; failure cannot release reservations."""
        selected = [item for item in items if item["kind"] == "artifact" and item["sourceKnown"]]
        if not selected:
            return 0, 0
        cleaner = None
        if self.store.settings.artifact_volume is not None:
            try:
                cleaner = ArtifactCleanup(self.store, Path(self.store.settings.artifact_volume))
            except ServiceFault:
                pass
        cleaned, failures = 0, 0
        try:
            for item in selected:
                artifact = UUID(item["recordKey"])
                until = datetime.fromisoformat(item["deleteBy"]) if item["deleteBy"] else None
                if cleaner is None:
                    failures += 1
                    self._observe(connection, artifact, until, "artifact_volume_unavailable")
                    continue
                result = cleaner.clean(connection, artifact)
                cleaned += int(result.removed)
                failures += int(not result.removed)
                self._observe(
                    connection,
                    artifact,
                    result.delete_by,
                    None if result.removed else result.reason_code,
                )
        finally:
            if cleaner is not None:
                cleaner.close()
        return cleaned, failures

    def poll(self) -> dict[str, Any]:
        """Clean a fixed batch and retain independent no-replay and removal evidence."""
        try:
            with self.store.pools.ordinary.begin() as connection:
                self.goals.lock(connection)
                health = (
                    connection.execute(
                        text(
                            "SELECT cursor_kind,cursor_key FROM control.retention_health WHERE "
                            "singleton FOR UPDATE"
                        )
                    )
                    .mappings()
                    .one()
                )
                after = (health["cursor_kind"], health["cursor_key"])
                preview = self._preview(connection, after)
                if not preview["items"] and after != ("", ""):
                    preview = self._preview(connection)
                items = preview["items"]
                last = (items[-1]["kind"], items[-1]["recordKey"]) if items else ("", "")
                for item in items:
                    if not item["sourceKnown"]:
                        kind = {
                            "checkpoint": "worker_checkpoints",
                            "worker_result": "worker_results",
                        }.get(item["kind"], item["kind"])
                        known = connection.execute(
                            text(
                                "SELECT 1 FROM control.retention_quarantine WHERE kind=:kind AND "
                                "record_key=:key"
                            ),
                            {"kind": kind, "key": item["recordKey"]},
                        ).scalar_one_or_none()
                        if known is None:
                            charge(connection, 1024, 0, safety=True, admission=False)
                            connection.execute(
                                text(
                                    "INSERT INTO "
                                    "control.retention_quarantine(kind,record_key,reason) "
                                    "VALUES (:kind,:key,'source_evidence_missing')"
                                ),
                                {"kind": kind, "key": item["recordKey"]},
                            )
                cleaned, failures = 0, 0
                matches = self._policy_matches(connection)
                if matches:
                    file_attempts = sum(
                        item["kind"] == "artifact" and item["sourceKnown"] for item in items
                    )
                    cleaned, failures = self._cleanup_files(connection, items)
                    if file_attempts < 64:
                        removed = connection.execute(
                            text("SELECT * FROM control.cleanup_expired_payloads(:limit)"),
                            {"limit": 64 - file_attempts},
                        ).mappings()
                        cleaned += sum(int(row["removed"]) for row in removed)
                for item in items:
                    if item["kind"] == "registered_content":
                        self._observe(
                            connection,
                            UUID(item["recordKey"]),
                            datetime.fromisoformat(item["deleteBy"]) if item["deleteBy"] else None,
                            "source_evidence_missing" if not item["sourceKnown"] else None,
                        )
                # Reconcile a committed removal after a crash before report creation.
                proofs = connection.execute(
                    text(
                        "SELECT DISTINCT r.record_key,r.delete_by FROM "
                        "control.retention_removals r "
                        "LEFT JOIN control.deletion_reports d ON d.artifact_id::text=r.record_key "
                        "WHERE r.kind IN ('registered_content','artifact') "
                        "AND (d.report_id IS NULL OR "
                        "(d.record->>'reportedAt')::timestamptz<r.removed_at) "
                        "ORDER BY r.record_key,r.delete_by LIMIT 64"
                    )
                ).mappings()
                for proof in proofs:
                    self._observe(connection, UUID(proof["record_key"]), proof["delete_by"])
                quarantined = connection.execute(
                    text("SELECT count(*) FROM control.retention_quarantine")
                ).scalar_one()
                overdue = connection.execute(
                    text(
                        "SELECT EXISTS(SELECT 1 FROM control.retention_candidates() WHERE "
                        "source_known "
                        "AND delete_by<=clock_timestamp()-interval '15 minutes')"
                    )
                ).scalar_one()
                pending = connection.execute(
                    text(
                        "SELECT EXISTS(SELECT 1 FROM control.retention_candidates() WHERE "
                        "source_known "
                        "AND delete_by<=clock_timestamp())"
                    )
                ).scalar_one()
                failures = max(failures, int(overdue))
                state = (
                    "policy_sync_required"
                    if not matches
                    else "cleanup_failed"
                    if failures
                    else "provenance_quarantined"
                    if quarantined
                    else "cleanup_pending"
                    if pending
                    else "healthy"
                )
                connection.execute(
                    text(
                        "UPDATE control.retention_health SET "
                        "checked_at=clock_timestamp(),state=:state,"
                        "cleaned=cleaned+:cleaned,failures=:failures,quarantined=:quarantined,"
                        "pending=:pending,pending_truncated=:truncated,"
                        "cursor_kind=:kind,cursor_key=:key WHERE singleton"
                    ),
                    dict(
                        state=state,
                        cleaned=cleaned,
                        failures=failures,
                        quarantined=quarantined,
                        pending=len(items),
                        truncated=preview["truncated"],
                        kind=last[0],
                        key=last[1],
                    ),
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
        """Expose local maintenance health separately from physical or external erasure."""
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
                cleaned=row["cleaned"],
                failures=row["failures"],
                pending=row["pending"],
                pendingTruncated=row["pending_truncated"],
                quarantined=row["quarantined"],
                requiresApproval=False,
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
