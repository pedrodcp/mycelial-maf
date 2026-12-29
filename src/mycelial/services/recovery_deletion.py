"""Retain minimal inline-expiry obligations and observed local removal in custody.

Custody I/O runs outside source transactions. A custody outage cannot extend
content use or delay mandatory expiry cleanup. SQL removal proofs remain the
source for bounded publication retry; missing independent evidence never proves
complete recovery coverage or remote/physical erasure.
"""

from __future__ import annotations

import hashlib
from datetime import datetime
from pathlib import Path
from typing import Any
from uuid import NAMESPACE_URL, UUID, uuid5

import rfc8785
from pydantic import ValidationError
from sqlalchemy import Connection, text

from mycelial.services.database import require_schema
from mycelial.services.goals import timestamp
from mycelial.services.recovery_journal import (
    AppendReceipt,
    ClientProfile,
    DeletionObligationCapsule,
    DeletionRemovalCapsule,
    EntityRef,
    IntentRequest,
    JournalClient,
    OriginalCollectionPlan,
    TaskDerivationPlan,
    TransitionCapsule,
    protected_json,
)
from mycelial.services.recovery_quota_accounting import bind_quota_owner
from mycelial.services.settings import ServiceFault
from mycelial.services.store import ControlStore, charge


class DeletionCapture:
    """Publish one bounded inline-content batch without reading payload values."""

    def __init__(self, store: ControlStore) -> None:
        """Use only this source's protected profile and private database pools."""
        self.store = store

    def _profile(self) -> tuple[Path, ClientProfile, str] | None:
        path = self.store.settings.recovery_journal_profile
        with self.store.pools.ordinary.begin() as connection:
            require_schema(connection, runtime=True)
            recorded = (
                connection.execute(
                    text(
                        "SELECT profile_sha256 FROM control.recovery_deletion_enrollment UNION ALL "
                        "SELECT profile_sha256 FROM control.recovery_collection_enrollment "
                        "UNION ALL "
                        "SELECT profile_sha256 FROM control.recovery_file_collection_enrollment"
                    )
                )
                .scalars()
                .all()
            )
            actual = connection.execute(
                text("SELECT kind,instance_id::text FROM control.instance WHERE singleton")
            ).one()
            if (actual[0], actual[1]) != (
                self.store.settings.kind,
                self.store.settings.instance_id,
            ):
                raise ServiceFault("journal_identity_mismatch", 403)
        if path is None:
            if recorded:
                raise ServiceFault("journal_profile_required")
            return None
        try:
            file = Path(path)
            profile = ClientProfile.model_validate(protected_json(file, 65536))
            digest = hashlib.sha256(rfc8785.dumps(profile.model_dump())).hexdigest()
        except OSError, ValueError, ValidationError:
            raise ServiceFault("journal_invalid_request", 400) from None
        if (profile.authorityRef.kind, profile.authorityRef.id) != (
            self.store.settings.kind,
            self.store.settings.instance_id,
        ) or any(value != digest for value in recorded):
            raise ServiceFault("journal_identity_mismatch", 403)
        return file, profile, digest

    @staticmethod
    def _obligation(
        row: dict[str, Any], first: OriginalCollectionPlan | None = None
    ) -> DeletionObligationCapsule:
        """Retain first collection facts while reporting the actual current expiry."""
        original = timestamp(row["delete_by"])
        if first is not None:
            sources = {str(value) for value in row["source_ids"]}
            first_sources = set(first.sourceIds)
            compatible_sources = (
                first_sources <= sources
                if isinstance(first, TaskDerivationPlan)
                else first_sources == sources
            )
            if (
                first.contentId != str(row["content_id"])
                or first.contentSha256 != row["content_sha256"]
                or first.metadataSha256 != row["metadata_sha256"]
                or first.contentClass != row["content_class"]
                or first.collectedAt != timestamp(row["collected_at"])
                or not compatible_sources
                or row["effective_delete_by"] > datetime.fromisoformat(first.effectiveDeleteBy)
            ):
                raise ServiceFault("journal_capture_pending")
            original = first.originalDeleteBy
        return DeletionObligationCapsule(
            kind="content_expiry_obligated",
            intentHash="0" * 64,
            contentId=str(row["content_id"]),
            contentSha256=row["content_sha256"],
            metadataSha256=row["metadata_sha256"],
            contentClass=row["content_class"],
            collectedAt=timestamp(row["collected_at"]),
            originalDeleteBy=original,
            effectiveDeleteBy=timestamp(row["effective_delete_by"]),
            sourceIds=sorted(str(value) for value in row["source_ids"]),
        )

    def _first_plan(
        self, connection: Connection, content: UUID
    ) -> tuple[OriginalCollectionPlan | None, bool]:
        """Read authenticated first facts without requiring expired payloads or owner authority."""
        from mycelial.services.recovery_collection import (
            _relay as original_relay,
        )
        from mycelial.services.recovery_collection import (
            require_collection_publication,
        )
        from mycelial.services.recovery_derived_collection import (
            _relay as derived_relay,
        )
        from mycelial.services.recovery_derived_collection import (
            require_derived_publication,
        )
        from mycelial.services.recovery_file_collection import (
            _relay as file_relay,
        )
        from mycelial.services.recovery_file_collection import (
            require_file_collection_publication,
        )
        from mycelial.services.recovery_received_collection import (
            _relay as received_relay,
        )
        from mycelial.services.recovery_received_collection import (
            require_received_publication,
        )
        from mycelial.services.recovery_task_derivation import (
            _relay as task_relay,
        )
        from mycelial.services.recovery_task_derivation import (
            require_task_derivation_publication,
        )

        file = file_relay(connection, content)
        if file is not None:
            require_file_collection_publication(self.store, connection, content)
            return file.plan, True
        received = received_relay(connection, content)
        if received is not None:
            require_received_publication(self.store, connection, content)
            if received.completion is None:
                raise ServiceFault("journal_capture_pending")
            return received.completion.available_plan(), True
        original = original_relay(connection, content)
        if original is not None:
            require_collection_publication(self.store, connection, content)
            return original.plan, False
        derived = derived_relay(connection, content)
        if derived is not None:
            require_derived_publication(self.store, connection, content)
            return derived.plan, False
        task = task_relay(connection, content)
        if task is not None:
            require_task_derivation_publication(self.store, connection, content)
            return task.plan, False
        return None, False

    @staticmethod
    def _publish(
        client: JournalClient, profile: ClientProfile, capsule: TransitionCapsule, content: UUID
    ) -> AppendReceipt:
        binding = capsule.transition_binding()
        transaction = uuid5(
            NAMESPACE_URL,
            rfc8785.dumps(
                [
                    "mycelial-recovery-deletion-v1",
                    profile.authorityRef.model_dump(),
                    profile.streamId,
                    profile.identity_epoch,
                    profile.serviceId,
                    profile.keyId,
                    binding,
                ]
            ).decode("utf-8"),
        )
        intent = client.reserve_intent(
            IntentRequest(
                transactionId=str(transaction),
                bindingSha256=binding,
                scopes=["deletion"],
                entities=[EntityRef(family="registered_content", id=str(content))],
            )
        )
        if (intent.authorityRef, intent.streamId) != (
            profile.authorityRef,
            profile.streamId,
        ) or not profile.identity_epoch <= intent.epoch <= profile.epoch:
            raise ServiceFault("journal_identity_mismatch", 403)
        terminal = client.commit_intent(
            capsule=capsule.model_copy(update={"intentHash": intent.recordHash}), receipt=intent
        )
        if (terminal.authorityRef, terminal.streamId) != (
            profile.authorityRef,
            profile.streamId,
        ) or not intent.epoch <= terminal.epoch <= profile.epoch:
            raise ServiceFault("journal_identity_mismatch", 403)
        return terminal

    def _enroll(self, digest: str, *, prepaid: bool = False) -> None:
        current_profile = self._profile()
        if current_profile is None or current_profile[2] != digest:
            raise ServiceFault("journal_identity_mismatch", 403)
        with self.store.pools.ordinary.begin() as connection:
            require_schema(connection, runtime=True)
            connection.execute(text("SELECT singleton FROM control.storage_usage FOR UPDATE"))
            current = connection.execute(
                text("SELECT profile_sha256 FROM control.recovery_deletion_enrollment")
            ).scalar_one_or_none()
            if current is None:
                if not prepaid:
                    bind_quota_owner(
                        connection,
                        uuid5(UUID(self.store.settings.instance_id), "deletion-capture-enrollment"),
                        digest,
                    )
                    charge(connection, 4096, 0, admission=False)
                connection.execute(
                    text("INSERT INTO control.recovery_deletion_enrollment VALUES(true,:digest)"),
                    {"digest": digest},
                )
            elif current != digest:
                raise ServiceFault("journal_identity_mismatch", 403)

    def pending(self) -> bool:
        """Check local progress only; cleanup must never wait for custody transport."""
        selected = self._profile()
        if selected is None or self.store.settings.kind != "agent":
            return False
        with self.store.pools.ordinary.begin() as connection:
            require_schema(connection, runtime=True)
            return bool(
                connection.execute(
                    text(
                        "SELECT EXISTS(SELECT 1 FROM control.retention_removals m "
                        "JOIN control.retained_contents r ON r.content_id::text=m.record_key "
                        "JOIN control.origin_contents o ON o.artifact_id=r.content_id "
                        "WHERE m.kind='registered_content' AND NOT EXISTS(SELECT 1 FROM "
                        "control.recovery_deletion_publications p WHERE p.content_id=r.content_id))"
                    )
                ).scalar_one()
            )

    def publish_removals(self) -> None:
        """Publish at most 64 observed removals, independently of mandatory cleanup.

        Reconstructed obligations come from retained authoritative SQL evidence.
        Publishing them after removal attests no independently pre-existing intent
        or complete source capture. Absence alone cannot attest deletion.
        """
        from mycelial.services.recovery_collection import completed_collection_obligation
        from mycelial.services.recovery_collection_history import publish_collection_history

        selected = self._profile()
        if selected is None or self.store.settings.kind != "agent":
            return
        path, profile, digest = selected
        with self.store.pools.ordinary.begin() as connection:
            require_schema(connection, runtime=True)
            rows = list(
                connection.execute(
                    text(
                        "SELECT r.*,o.content_sha256,m.delete_by AS effective_delete_by,"
                        "m.removed_at,m.payload_bytes_reclaimed FROM control.retention_removals m "
                        "JOIN control.retained_contents r ON r.content_id::text=m.record_key "
                        "JOIN control.origin_contents o ON o.artifact_id=r.content_id "
                        "WHERE m.kind='registered_content' AND NOT EXISTS(SELECT 1 FROM "
                        "control.recovery_deletion_publications p WHERE p.content_id=r.content_id) "
                        "ORDER BY r.content_id LIMIT 64"
                    )
                ).mappings()
            )
        with JournalClient(path) as client:
            for row in rows:
                publish_collection_history(self.store, client, row["content_id"])
                with self.store.pools.ordinary.begin() as connection:
                    first, prepaid = self._first_plan(connection, row["content_id"])
                    if prepaid:
                        namespace = connection.execute(
                            text(
                                "SELECT removed_at FROM control.retention_removals "
                                "WHERE kind='artifact' AND record_key=:id"
                            ),
                            {"id": str(row["content_id"])},
                        ).scalar_one_or_none()
                        if namespace is None or namespace < row["removed_at"]:
                            raise ServiceFault("journal_capture_pending")
                obligation = self._obligation(dict(row), first)
                # New originals already recorded this exact obligation before
                # collection. Reuse its verified terminal rather than appending
                # a second observation of the same unchanged bound.
                existing = completed_collection_obligation(self.store, client, obligation)
                if existing is None:
                    self._publish(client, profile, obligation, row["content_id"])
                removal = DeletionRemovalCapsule(
                    kind="content_local_removed",
                    intentHash="0" * 64,
                    contentId=str(row["content_id"]),
                    obligationBindingSha256=obligation.transition_binding(),
                    deleteBy=timestamp(row["effective_delete_by"]),
                    removedAt=timestamp(row["removed_at"]),
                    payloadBytesReclaimed=row["payload_bytes_reclaimed"],
                )
                terminal = self._publish(client, profile, removal, row["content_id"])
                self._enroll(digest, prepaid=prepaid)
                with self.store.pools.ordinary.begin() as connection:
                    require_schema(connection, runtime=True)
                    connection.execute(
                        text("SELECT singleton FROM control.storage_usage FOR UPDATE")
                    )
                    if (
                        connection.execute(
                            text(
                                "SELECT 1 FROM control.recovery_deletion_publications "
                                "WHERE content_id=:id"
                            ),
                            {"id": row["content_id"]},
                        ).scalar_one_or_none()
                        is None
                    ):
                        if not prepaid:
                            bind_quota_owner(
                                connection, UUID(terminal.transactionId), terminal.bindingSha256
                            )
                            # Local deletion has completed. Defer this optional
                            # publication charge if an older intent owns quota.
                            charge(connection, 4096, 0, admission=False)
                        connection.execute(
                            text(
                                "INSERT INTO control.recovery_deletion_publications "
                                "(content_id,terminal_receipt) VALUES(:id,CAST(:receipt AS jsonb))"
                            ),
                            {"id": row["content_id"], "receipt": terminal.model_dump_json()},
                        )
