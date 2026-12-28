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
from pydantic import ValidationError
from sqlalchemy import Connection, text
from sqlalchemy.exc import SQLAlchemyError

from mycelial.identity.models import AuthenticatedIdentity
from mycelial.services.contracts import validate_record
from mycelial.services.goals import GoalStore, timestamp
from mycelial.services.pagination import PageQuery
from mycelial.services.retention_files import ArtifactCleanup
from mycelial.services.settings import ServiceFault
from mycelial.services.store import ControlStore
from mycelial.services.wire import PageRequest, decode_value

# These fixed metadata queries never return payload values, criteria or errors.
# Expiry comes from the operator profile and authenticated first-collection clocks.
# SQL composition below uses this fixed module constant, never request/table selectors.
COMMON_CANDIDATE_ROWS_SQL = """
    SELECT p.kind,p.record_key,
        CASE WHEN a.state='failed' AND a.reserved_bytes=0 AND (
            (f.content_id IS NOT NULL AND f.completion IS NULL)
            OR (r.content_id IS NOT NULL AND r.completion IS NULL))
            THEN a.delete_by ELSE p.delete_by END AS delete_by,
        p.source_known,p.removal_blocked
    FROM control.retention_candidates() p
    LEFT JOIN control.artifacts a ON p.kind='artifact' AND a.artifact_id::text=p.record_key
    LEFT JOIN control.recovery_file_collection_outbox f ON f.content_id=a.artifact_id
    LEFT JOIN control.recovery_received_collections r ON r.content_id=a.artifact_id
    UNION ALL
    SELECT 'configuration_body'::text,d.body_id::text,
        CASE WHEN r.body_id IS NULL THEN NULL ELSE
            least(r.original_delete_by,r.effective_delete_by,
                r.collected_at+p.configuration_seconds*interval '1 second') END,
        r.body_id IS NOT NULL,
        r.body_id IS NULL
    FROM control.definitions d
    JOIN payload.definition_bodies b ON b.body_id=d.body_id
    LEFT JOIN control.configuration_retention r ON r.body_id=d.body_id
    CROSS JOIN control.retention_policy p WHERE p.singleton
    UNION ALL
    SELECT 'event_configuration'::text,coalesce(r.body_id::text,'unbound:'||encode(sha256(
            convert_to(jsonb_build_array(s.principal_id::text,s.source_id,s.type_name,
                s.type_version)::text,'UTF8')),'hex')),
        CASE WHEN r.collected_at IS NULL OR r.original_delete_by IS NULL
            OR r.effective_delete_by IS NULL THEN NULL ELSE
            least(r.original_delete_by,r.effective_delete_by,
                r.collected_at+p.configuration_seconds*interval '1 second') END,
        r.collected_at IS NOT NULL AND r.original_delete_by IS NOT NULL
            AND r.effective_delete_by IS NOT NULL AND r.sha256 IS NOT NULL,
        r.collected_at IS NULL OR r.original_delete_by IS NULL
            OR r.effective_delete_by IS NULL OR r.sha256 IS NULL
    FROM control.event_sources s LEFT JOIN control.event_source_retention r
        USING(principal_id,source_id,type_name,type_version)
    CROSS JOIN control.retention_policy p WHERE p.singleton AND s.payload_schema IS NOT NULL
"""
NETWORK_CANDIDATE_ROWS_SQL = """
    SELECT 'network_configuration'::text,coalesce(r.body_id::text,'unbound:'||encode(sha256(
            convert_to(jsonb_build_array(b.agent_id::text,b.name,b.version,b.sha256)::text,
                'UTF8')),'hex')),
        CASE WHEN r.source_collected_at IS NULL OR r.source_original_delete_by IS NULL
            OR r.collected_at IS NULL OR r.original_delete_by IS NULL
            OR r.effective_delete_by IS NULL THEN NULL ELSE
            least(r.source_original_delete_by,r.original_delete_by,r.effective_delete_by,
                r.collected_at+p.configuration_seconds*interval '1 second') END,
        r.source_owner_id IS NOT NULL AND r.recipient_principal_id IS NOT NULL
            AND r.publisher_principal_id IS NOT NULL AND r.source_collected_at IS NOT NULL
            AND r.source_original_delete_by IS NOT NULL AND r.collected_at IS NOT NULL
            AND r.original_delete_by IS NOT NULL AND r.effective_delete_by IS NOT NULL,
        r.source_owner_id IS NULL OR r.recipient_principal_id IS NULL
            OR r.publisher_principal_id IS NULL OR r.source_collected_at IS NULL
            OR r.source_original_delete_by IS NULL OR r.collected_at IS NULL
            OR r.original_delete_by IS NULL OR r.effective_delete_by IS NULL
    FROM payload.capability_bodies b LEFT JOIN control.network_configuration_retention r
        USING(agent_id,name,version,sha256)
    CROSS JOIN control.retention_policy p WHERE p.singleton
"""

# PostgreSQL checks every referenced table, even a branch with no matching rows.
# Compile separate fixed query sets so agent roles never reference network data.
CANDIDATES_SQL_BY_KIND = {
    "agent": f"""
        SELECT c.kind,c.record_key,min(c.delete_by) AS delete_by,
            bool_and(c.source_known) AS source_known,bool_or(c.removal_blocked) AS removal_blocked
        FROM ({COMMON_CANDIDATE_ROWS_SQL}) c GROUP BY c.kind,c.record_key
    """,  # noqa: S608 -- interpolates fixed module SQL only.
    "network": f"""
        SELECT c.kind,c.record_key,min(c.delete_by) AS delete_by,
            bool_and(c.source_known) AS source_known,bool_or(c.removal_blocked) AS removal_blocked
        FROM ({COMMON_CANDIDATE_ROWS_SQL} UNION ALL {NETWORK_CANDIDATE_ROWS_SQL}) c
        GROUP BY c.kind,c.record_key
    """,  # noqa: S608 -- interpolates fixed module SQL only.
}
PREVIEW_SQL_BY_KIND = {
    kind: f"""
        SELECT c.kind,c.record_key,c.delete_by,c.source_known,c.removal_blocked
        FROM ({candidates}) c
        WHERE (NOT c.source_known OR c.delete_by<=clock_timestamp())
            AND (c.kind,c.record_key)>(:after_kind,:after_key)
        ORDER BY c.kind,c.record_key LIMIT :limit
    """  # noqa: S608 -- fixed query sets; request values remain bound.
    for kind, candidates in CANDIDATES_SQL_BY_KIND.items()
}
OVERDUE_SQL_BY_KIND = {
    kind: (
        f"SELECT EXISTS(SELECT 1 FROM ({candidates}) c WHERE "  # noqa: S608
        "c.source_known AND c.delete_by<=clock_timestamp()-interval '15 minutes')"
    )
    for kind, candidates in CANDIDATES_SQL_BY_KIND.items()
}
PENDING_SQL_BY_KIND = {
    kind: (
        f"SELECT EXISTS(SELECT 1 FROM ({candidates}) c WHERE "  # noqa: S608
        "c.source_known AND c.delete_by<=clock_timestamp())"
    )
    for kind, candidates in CANDIDATES_SQL_BY_KIND.items()
}


class RetentionStore:
    """Run bounded cleanup while keeping evidence, authority and outcomes distinct."""

    def __init__(self, store: ControlStore) -> None:
        """Bind maintenance to one private instance and its operator-managed periods."""
        self.store, self.goals = store, GoalStore(store)
        self._preview_query = text(PREVIEW_SQL_BY_KIND[store.settings.kind])
        self._overdue_query = text(OVERDUE_SQL_BY_KIND[store.settings.kind])
        self._pending_query = text(PENDING_SQL_BY_KIND[store.settings.kind])
        self._deferred: set[str] = set()

    def _preview(
        self,
        connection: Connection,
        after: tuple[str, str] = ("", ""),
        *,
        limit: int = 64,
    ) -> dict[str, Any]:
        rows = list(
            connection.execute(
                self._preview_query,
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
            generatedAt=timestamp(datetime.now(UTC)),
            state="ready" if matches else "policy_sync_required",
            truncated=len(rows) > limit,
            items=items,
        )
        identity_field = "agentId" if self.store.settings.kind == "agent" else "networkId"
        result[identity_field] = self.store.settings.instance_id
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
        local_configuration = settings.configuration_retention_seconds
        operator_configuration = row["configuration_seconds"]
        # A stricter committed DB ceiling is authoritative. A shorter local file
        # remains unapplied until privileged synchronization persists its floor.
        configuration_matches = (
            local_configuration is None and operator_configuration is None
        ) or (
            local_configuration is not None
            and operator_configuration is not None
            and local_configuration >= operator_configuration
        )
        # A stricter committed DB ceiling already applies to retained content.
        # An older, longer runtime profile must not block its mandatory cleanup,
        # including when independent custody is unavailable. A shorter file still
        # needs privileged synchronization to persist its floor before removal.
        return configuration_matches and all(
            row[column] <= getattr(settings, setting)
            for column, setting in (
                ("input_seconds", "input_retention_seconds"),
                ("result_seconds", "result_retention_seconds"),
                ("knowledge_seconds", "knowledge_retention_seconds"),
                ("history_seconds", "history_retention_seconds"),
            )
        )

    def _observe(
        self,
        connection: Connection,
        artifact: UUID,
        until: datetime | None,
        failure: str | None = None,
    ) -> None:
        """Require durable removal evidence; absence alone never proves deletion."""
        if self.store.settings.kind != "agent":
            # ArtifactRef names an agent-owned artifact, never a network copy.
            # Network/configuration cleanup retains its distinct removal proof.
            return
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
        connection.execute(
            text(
                "INSERT INTO control.deletion_reports(report_id,artifact_id,record,attempts) "
                "VALUES (:report,:artifact,CAST(:record AS jsonb),1) "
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
        """Perform due cleanup without any custody RPC, then report local evidence gaps."""
        from mycelial.services.recovery_deletion import DeletionCapture

        # Neither transport nor a broken profile can delay already-required
        # deletion. Publication runs in a separate bounded maintenance task.
        result = self._poll_local()
        try:
            # An applied refund had its relays in the same transaction, and only a
            # published relay can be deleted (ticket 62). So absence is no gap.
            with self.store.pools.ordinary.connect() as connection:
                capture_pending = connection.execute(
                    text("""
                        SELECT quota_metadata_gap OR quota_open_bytes>0
                            OR quota_frozen_id IS NOT NULL
                            OR EXISTS(SELECT FROM control.retention_removals r
                                WHERE r.quota_refund_id IS NOT NULL AND (
                                    r.quota_applied_at IS NULL OR EXISTS(
                                        SELECT FROM control.recovery_accounting_changes c
                                        WHERE c.change_id IN
                                            (r.quota_refund_id,r.quota_publisher_change_id)
                                            AND c.terminal_receipt IS NULL)))
                        FROM control.retention_health WHERE singleton
                    """)
                ).scalar_one()
            if not capture_pending:
                capture_pending = DeletionCapture(self.store).pending()
            if self.store.settings.kind == "agent" and not capture_pending:
                from mycelial.services.recovery_worker_checkpoint import (
                    checkpoint_removals_pending,
                )

                capture_pending = checkpoint_removals_pending(self.store)
            if self.store.settings.kind == "agent" and not capture_pending:
                from mycelial.services.recovery_checkpoint_quarantine import (
                    checkpoint_limits_pending,
                )

                capture_pending = checkpoint_limits_pending(self.store)
            if self.store.settings.kind == "agent" and not capture_pending:
                from mycelial.services.origins import OriginStore
                from mycelial.services.recovery_consent import ConsentCapture

                capture_pending = ConsentCapture(OriginStore(self.store)).pending()
            if self.store.settings.kind == "agent" and not capture_pending:
                from mycelial.services.recovery_file_staging import staging_pending

                capture_pending = staging_pending(self.store)
            if self.store.settings.kind == "agent" and not capture_pending:
                from mycelial.services.recovery_retention_floor import floor_capture_pending

                capture_pending = floor_capture_pending(self.store)
            if self.store.settings.kind == "agent" and not capture_pending:
                from mycelial.services.recovery_received_collection import received_pending

                capture_pending = received_pending(self.store)
            if not capture_pending:
                from mycelial.services.recovery_first_bound import first_bounds_pending

                capture_pending = first_bounds_pending(self.store)
            if not capture_pending:
                from mycelial.services.recovery_first_bound import FirstBoundCapture
                from mycelial.services.recovery_record_removal import RecordRemovalCapture

                capture_pending = RecordRemovalCapture(FirstBoundCapture(self.store)).pending()
        except ServiceFault, SQLAlchemyError, ValidationError:
            capture_pending = True
        if capture_pending:
            self._capture_fault()
            raise ServiceFault("journal_capture_pending")
        return result

    def publish_recovery(self) -> dict[str, bool]:
        """Retry observed removal evidence separately, without blocking cleanup polls."""
        from mycelial.services.recovery_deletion import DeletionCapture
        from mycelial.services.recovery_worker_checkpoint import (
            checkpoint_removals_pending,
            publish_checkpoint_removals,
        )

        capture = DeletionCapture(self.store)
        failed = False
        pending = False
        try:
            from mycelial.services.recovery_first_bound import FirstBoundCapture
            from mycelial.services.recovery_record_removal import RecordRemovalCapture

            records = RecordRemovalCapture(FirstBoundCapture(self.store))
            records.prepare_pending()
            records.publish()
            pending = records.pending()
        except ServiceFault, SQLAlchemyError, ValidationError:
            failed = True
        try:
            from mycelial.services.recovery_first_bound import (
                first_bounds_pending,
                publish_first_bounds,
            )

            publish_first_bounds(self.store)
            pending = pending or first_bounds_pending(self.store)
        except ServiceFault, SQLAlchemyError, ValidationError:
            failed = True
        # Each evidence family is published independently: a content-removal
        # failure must not starve checkpoint removals, nor the reverse.
        try:
            capture.publish_removals()
            pending = pending or capture.pending()
        except ServiceFault, SQLAlchemyError, ValidationError:
            failed = True
        if self.store.settings.kind == "agent":
            try:
                from mycelial.services.recovery_checkpoint_quarantine import (
                    capture_checkpoint_quarantines,
                    checkpoint_limits_pending,
                )

                capture_checkpoint_quarantines(self.store)
                pending = pending or checkpoint_limits_pending(self.store)
            except ServiceFault, SQLAlchemyError, ValidationError:
                failed = True
            try:
                publish_checkpoint_removals(self.store)
                pending = pending or checkpoint_removals_pending(self.store)
            except ServiceFault, SQLAlchemyError, ValidationError:
                failed = True
            try:
                from mycelial.services.origins import OriginStore
                from mycelial.services.recovery_consent import ConsentCapture

                consent = ConsentCapture(OriginStore(self.store))
                consent.publish()
                pending = pending or consent.pending()
            except ServiceFault, SQLAlchemyError, ValidationError:
                failed = True
            try:
                from mycelial.services.recovery_file_staging import publish_staging, staging_pending

                publish_staging(self.store)
                pending = pending or staging_pending(self.store)
            except ServiceFault, SQLAlchemyError, ValidationError:
                failed = True
            try:
                from mycelial.services.recovery_retention_floor import floor_capture_pending

                pending = pending or floor_capture_pending(self.store)
            except ServiceFault, SQLAlchemyError, ValidationError:
                failed = True
            try:
                from mycelial.services.recovery_received_collection import (
                    publish_received,
                    received_pending,
                )

                publish_received(self.store)
                pending = pending or received_pending(self.store)
            except ServiceFault, SQLAlchemyError, ValidationError:
                failed = True
        if failed:
            self._capture_fault()
            raise ServiceFault("journal_capture_pending")
        if pending:
            self._capture_fault()
        # A later local poll recomputes overall health; publishing must not clear
        # an unrelated cleanup, provenance or policy failure.
        return {"pending": pending}

    def _defer_captured(self, connection: Connection, items: list[dict[str, Any]]) -> set[str]:
        """Leave a captured checkpoint to the publisher, which reserves its record first.

        The publisher runs every second. A checkpoint that this cleanup finds a
        second time has a blocked publisher, so cleanup then quarantines it at once
        and the missing record stays pending (ticket 61).
        """
        if self.store.settings.kind != "agent" or (
            self.store.settings.recovery_journal_profile is None
        ):
            return set()
        from mycelial.services.recovery_checkpoint_quarantine import captured_checkpoints

        unknown = [
            item["recordKey"]
            for item in items
            if item["kind"] == "checkpoint" and not item["sourceKnown"]
        ]
        captured = captured_checkpoints(connection, unknown)
        deferred = captured - self._deferred
        self._deferred = (self._deferred - captured) | deferred
        return deferred

    def _capture_fault(self) -> None:
        """Retain owner-visible pending evidence without changing deletion outcomes."""
        try:
            with self.store.pools.ordinary.begin() as connection:
                self.goals.lock(connection)
                connection.execute(
                    text(
                        "UPDATE control.retention_health SET state='cleanup_failed',"
                        "failures=greatest(failures,1) WHERE singleton"
                    )
                )
        except SQLAlchemyError:
            raise ServiceFault("storage_unavailable") from None

    def _poll_local(self) -> dict[str, Any]:
        """Clean a fixed batch and retain independent no-replay and removal evidence."""
        try:
            # Mandatory cleanup confirms removals locally. The refund publisher
            # handles custody separately so its availability cannot delay deletion.
            with self.store.pools.ordinary.connect() as connection, connection.begin():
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
                deferred = self._defer_captured(connection, items)
                for item in items:
                    if item["kind"] == "checkpoint" and item["recordKey"] in deferred:
                        continue
                    if not item["sourceKnown"]:
                        kind = {
                            "checkpoint": "worker_checkpoints",
                            "worker_result": "worker_results",
                        }.get(item["kind"], item["kind"])
                        connection.execute(
                            text(
                                "INSERT INTO control.retention_quarantine(kind,record_key,reason) "
                                "SELECT CAST(:kind AS text),CAST(:key AS text),"
                                "'source_evidence_missing' "
                                # A task that still waits for its input holds no input
                                # to restrict. Its clock starts when the input arrives.
                                "WHERE CAST(:kind AS text)<>'task_input' OR NOT EXISTS("
                                "SELECT 1 FROM control.work_tasks t "
                                "WHERE t.task_id::text=:key AND NOT t.input_received) "
                                "ON CONFLICT(kind,record_key) DO NOTHING"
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
                    remaining = 64 - file_attempts
                    cleanup_queries_by_kind = {
                        "configuration_body": text(
                            "SELECT * FROM control.cleanup_expired_configurations(:limit)"
                        ),
                        "event_configuration": text(
                            "SELECT * FROM control.cleanup_expired_event_configurations(:limit)"
                        ),
                    }
                    if self.store.settings.kind == "network":
                        cleanup_queries_by_kind["network_configuration"] = text(
                            "SELECT * FROM control.cleanup_expired_network_configurations(:limit)"
                        )
                    payload_cleanup = text("SELECT * FROM control.cleanup_expired_payloads(:limit)")
                    # The durable preview cursor gives each configuration scope
                    # its turn without assigning a separate cleanup allowance.
                    configuration_turn = next(
                        (
                            item["kind"]
                            for item in items
                            if item["kind"] in cleanup_queries_by_kind
                            and item["sourceKnown"]
                            and not item["removalBlocked"]
                        ),
                        None,
                    )
                    other_configurations = tuple(
                        query
                        for kind, query in cleanup_queries_by_kind.items()
                        if kind != configuration_turn
                    )
                    cleanup_queries = (
                        (
                            cleanup_queries_by_kind[configuration_turn],
                            payload_cleanup,
                            *other_configurations,
                        )
                        if configuration_turn is not None
                        else (payload_cleanup, *other_configurations)
                    )
                    for cleanup in cleanup_queries:
                        if remaining == 0:
                            break
                        removed = list(connection.execute(cleanup, {"limit": remaining}).mappings())
                        remaining -= len(removed)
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
                quarantined += len(deferred)
                overdue = connection.execute(self._overdue_query).scalar_one()
                pending = connection.execute(self._pending_query).scalar_one()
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
                validate_record(
                    "RetentionPreview"
                    if self.store.settings.kind == "agent"
                    else "NetworkRetentionPreview",
                    preview,
                )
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
