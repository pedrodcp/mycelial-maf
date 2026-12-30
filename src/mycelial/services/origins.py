"""Register original content under its owner and retain exact, revocable provenance.

These are installed ingestion/compatibility interfaces, not peer registration
routes. Artifact streaming belongs to ticket 26. A peer-supplied origin reference
can select an existing record but cannot register ownership or grant consent.
"""

from __future__ import annotations

import hashlib
import json
from dataclasses import dataclass, field
from datetime import UTC, datetime
from typing import Any, cast
from uuid import UUID, uuid5

import rfc8785
from sqlalchemy import Connection, text
from sqlalchemy.exc import SQLAlchemyError

from mycelial.identity.models import AuthenticatedIdentity
from mycelial.services.contracts import validate_record
from mycelial.services.database import require_schema
from mycelial.services.policy import PolicyStore
from mycelial.services.recovery_quota_accounting import (
    bind_quota_owner,
    publish_storage_quota,
    require_storage_quota,
)
from mycelial.services.retention_ledger import RetentionLedger
from mycelial.services.retention_policy import ContentClass, content_expiry
from mycelial.services.settings import ServiceFault
from mycelial.services.store import ControlStore, charge

ORIGIN_BYTES = 2048
INLINE_CONTENT_BYTES = 1048576
ORIGIN_METADATA_BYTES = 16384

_CAPTURE_RECORDS = text(
    "SELECT EXISTS(SELECT FROM control.recovery_collection_outbox WHERE content_id=:id),"
    "EXISTS(SELECT FROM control.recovery_derived_collection_outbox WHERE content_id=:id),"
    "EXISTS(SELECT FROM control.recovery_file_collection_outbox WHERE content_id=:id) "
    "OR EXISTS(SELECT FROM control.artifacts WHERE artifact_id=:id),"
    "EXISTS(SELECT FROM control.recovery_task_derivation_outbox WHERE content_id=:id),"
    "EXISTS(SELECT FROM control.recovery_received_collections WHERE content_id=:id)"
)


@dataclass(frozen=True)
class RegisteredContent:
    """Expose immutable retained bytes and independent metadata copies, never a permission."""

    artifact_id: UUID
    _data: bytes | None = field(repr=False)
    _metadata: bytes = field(repr=False)
    revision: int
    control_retention_allowed: bool

    @property
    def data(self) -> bytes:
        """Never substitute empty bytes for a file-backed object at an inline consumer."""
        if self._data is None:
            raise ServiceFault("artifact_stream_required", 409)
        return self._data

    @property
    def external(self) -> bool:
        """Select only the installed file transport, never a peer-supplied path."""
        return self._data is None

    @property
    def origin_ref(self) -> dict[str, Any]:
        """Return the exact original identity without exposing mutable retained state."""
        return cast(dict[str, Any], json.loads(self._metadata)["originRef"])

    @property
    def retention(self) -> dict[str, Any]:
        """Return owner-private lineage/retention as a fresh copy."""
        return cast(dict[str, Any], json.loads(self._metadata)["retention"])


class OriginStore:
    """Keep owner-provisioned original identity separate from peer disclosure assertions."""

    def __init__(self, store: ControlStore) -> None:
        """Bind original ownership to one provisioned local agent/owner."""
        self.store = store
        self.policy = PolicyStore(store)

    def lock(self, connection: Connection) -> None:
        """Serialize registration/consent with policy changes and disclosure claims."""
        require_schema(connection, runtime=True)
        self.store.check_clock(connection)
        connection.execute(text("SELECT singleton FROM control.storage_usage FOR UPDATE"))

    def _owner(self, connection: Connection, identity: AuthenticatedIdentity) -> None:
        self.lock(connection)
        self.store.authorize(
            connection, identity.principal_id, "owner:artifact:manage", identity.receiver_id
        )
        self.store.assert_identity_current(connection, identity)

    def load(self, connection: Connection, artifact: UUID) -> RegisteredContent:
        """Load inline content; large objects cannot silently become empty input values."""
        content = self.describe(connection, artifact)
        if content.external:
            raise ServiceFault("artifact_stream_required", 409)
        return content

    def describe(self, connection: Connection, artifact: UUID) -> RegisteredContent:
        """Resolve private bytes; a surviving control reference cannot authorise missing content."""
        from mycelial.services.recovery_collection import require_collection_publication
        from mycelial.services.recovery_derived_collection import require_derived_publication
        from mycelial.services.recovery_file_collection import require_file_collection_publication
        from mycelial.services.recovery_received_collection import require_received_publication
        from mycelial.services.recovery_task_derivation import require_task_derivation_publication

        # Each barrier applies only to content with its own capture record. Find the
        # records with one statement, then let each barrier read and prove its record.
        captured = connection.execute(_CAPTURE_RECORDS, {"id": artifact}).one()
        for present, require in zip(
            captured,
            (
                require_collection_publication,
                require_derived_publication,
                require_file_collection_publication,
                require_task_derivation_publication,
                require_received_publication,
            ),
            strict=True,
        ):
            if present is not False:
                require(self.store, connection, artifact)
        row = (
            connection.execute(
                text(
                    "SELECT c.*,p.metadata,p.data FROM control.origin_contents c LEFT JOIN "
                    "payload.origin_contents p USING(artifact_id) WHERE c.artifact_id=:id"
                ),
                {"id": artifact},
            )
            .mappings()
            .one_or_none()
        )
        if row is None:
            raise ServiceFault("not_found", 404)
        from mycelial.services.recovery_consent import require_consent_publication

        require_consent_publication(
            self.store, connection, artifact, row["revision"], row["control_retention_allowed"]
        )
        if row["metadata"] is None:
            raise ServiceFault("content_expired", 410)
        metadata = rfc8785.dumps(row["metadata"])
        data = bytes(row["data"]) if row["data"] is not None else None
        if (
            len(metadata) > ORIGIN_METADATA_BYTES
            or (data is not None and len(data) > INLINE_CONTENT_BYTES)
            or hashlib.sha256(metadata).hexdigest() != row["metadata_sha256"]
            or (data is not None and hashlib.sha256(data).hexdigest() != row["content_sha256"])
        ):
            raise ServiceFault("origin_unavailable")
        body = row["metadata"]
        identifier = row["artifact_id"]
        if data is None:
            token = connection.execute(
                text(
                    "SELECT token FROM control.artifacts WHERE artifact_id=:id "
                    "AND state='available' AND delete_by>clock_timestamp() AND content_sha256=:sha"
                ),
                {"id": artifact, "sha": row["content_sha256"]},
            ).scalar_one_or_none()
            if token is None:
                raise ServiceFault("content_expired", 410)
            if "received" in body:
                require_storage_quota(
                    self.store, connection, uuid5(identifier, "received-artifact-reserve")
                )
                require_storage_quota(
                    self.store, connection, uuid5(token, "received-artifact-retry")
                )
                require_storage_quota(
                    self.store, connection, uuid5(identifier, "received-artifact-complete")
                )
            else:
                require_storage_quota(self.store, connection, uuid5(identifier, "artifact-reserve"))
                require_storage_quota(
                    self.store, connection, uuid5(identifier, "artifact-complete")
                )
        else:
            kind = "received-result" if "receivedResult" in body else "registered-content"
            require_storage_quota(self.store, connection, uuid5(identifier, kind))
        validate_record("DataOriginRef", body["originRef"])
        validate_record("RetentionBinding", body["retention"])
        reference = body["originRef"]
        if (
            reference["sha256"] != row["content_sha256"]
            or reference["authorityAgentId"] != self.store.settings.instance_id
            or reference["originalOwnerId"] != self.store.settings.owner_id
            or reference["artifactId"] != str(artifact)
            or reference not in body["retention"]["originRefs"]
        ):
            raise ServiceFault("origin_unavailable")
        until = content_expiry(
            self.store.settings,
            body.get("contentClass", "input"),
            datetime.fromisoformat(body["retention"]["collectedAt"]),
            datetime.fromisoformat(body["retention"]["deleteBy"]),
        )
        # Minimal immutable lineage survives raw source deletion. Neither missing
        # metadata nor a copied old deadline can renew a derived value's lifetime.
        until = min(until, RetentionLedger(self.store).bound(connection, artifact))
        if datetime.now(UTC) >= until:
            raise ServiceFault("content_expired", 410)
        if until < datetime.fromisoformat(body["retention"]["deleteBy"]):
            # This is a stricter receiver view, not an identity/retention rewrite.
            body = {
                **body,
                "retention": {
                    **body["retention"],
                    "deleteBy": until.isoformat().replace("+00:00", "Z"),
                },
            }
            metadata = rfc8785.dumps(body)
        return RegisteredContent(
            artifact, data, metadata, row["revision"], row["control_retention_allowed"]
        )

    def register_original(
        self,
        identity: AuthenticatedIdentity,
        artifact: UUID,
        data: bytes,
        *,
        classification: str,
        delete_by: datetime,
        allow_minimal_control: bool = False,
        content_class: ContentClass = "input",
    ) -> RegisteredContent:
        """Register owner-ingested original data, never a peer's portable origin assertion."""
        if self.store.settings.recovery_journal_profile is not None:
            from mycelial.services.recovery_collection import OriginalCollectionCapture

            return OriginalCollectionCapture(self).register(
                identity,
                artifact,
                data,
                classification=classification,
                delete_by=delete_by,
                allow_minimal_control=allow_minimal_control,
                content_class=content_class,
            )
        return self._register_content(
            identity,
            artifact,
            data,
            classification=classification,
            delete_by=delete_by,
            allow_minimal_control=allow_minimal_control,
            content_class=content_class,
        )

    def register_derived(
        self,
        identity: AuthenticatedIdentity,
        artifact: UUID,
        data: bytes,
        *,
        sources: tuple[UUID, ...],
        classification: str,
        delete_by: datetime,
        allow_minimal_control: bool = False,
        content_class: ContentClass = "input",
    ) -> RegisteredContent:
        """Preserve every registered source authority and its earlier deletion bound."""
        if not sources or len(sources) > 64 or len(set(sources)) != len(sources):
            raise ServiceFault("invalid_request", 400)
        if self.store.settings.recovery_journal_profile is not None:
            from mycelial.services.recovery_derived_collection import DerivedCollectionCapture

            return DerivedCollectionCapture(self).register(
                identity,
                artifact,
                data,
                sources=sources,
                classification=classification,
                delete_by=delete_by,
                allow_minimal_control=allow_minimal_control,
                content_class=content_class,
            )
        return self._register_content(
            identity,
            artifact,
            data,
            sources=sources,
            classification=classification,
            delete_by=delete_by,
            allow_minimal_control=allow_minimal_control,
            content_class=content_class,
        )

    def _register_content(
        self,
        identity: AuthenticatedIdentity,
        artifact: UUID,
        data: bytes,
        *,
        sources: tuple[UUID, ...] = (),
        classification: str,
        delete_by: datetime,
        allow_minimal_control: bool = False,
        content_class: ContentClass = "input",
        task_source: UUID | None = None,
    ) -> RegisteredContent:
        """Register exact owner data; consent defaults denied and cannot be asserted by a peer."""
        if type(data) is not bytes or len(data) > INLINE_CONTENT_BYTES:
            raise ServiceFault("payload_too_large", 413)
        if (
            type(artifact) is not UUID
            or type(content_class) is not str
            or content_class not in {"input", "result", "knowledge"}
            or type(allow_minimal_control) is not bool
            or not isinstance(delete_by, datetime)
            or delete_by.tzinfo is None
            or datetime.now(UTC) >= delete_by
        ):
            raise ServiceFault("invalid_request", 400)
        requested_delete_by = delete_by.astimezone(UTC).isoformat()
        operation = uuid5(artifact, "registered-content")
        try:
            with self.store.pools.ordinary.begin() as connection:
                self._owner(connection, identity)
                from mycelial.services.recovery_collection import require_collection_profile

                # Every legacy write, task-derived included, honours an enrolled
                # producer: omitting its profile must never bypass capture.
                require_collection_profile(self.store, connection)
                policy, _ = self.policy.current(connection, "policy")
                # Derivation needs current provenance and lifetime, including
                # file-backed received inputs; it never reads their bytes here.
                source_contents = [self.describe(connection, source) for source in sources]
                source_refs: list[dict[str, Any]] = []
                source_delete_by: list[str] = []
                all_origins: dict[bytes, dict[str, Any]] = {}
                if task_source is not None:
                    task = (
                        connection.execute(
                            text(
                                "SELECT t.input_delete_by,t.input_collected_at,p.provenance "
                                "FROM control.work_tasks t "
                                "JOIN payload.work_tasks p USING(task_id) WHERE task_id=:task"
                            ),
                            {"task": task_source},
                        )
                        .mappings()
                        .one_or_none()
                    )
                    if task is None:
                        raise ServiceFault("not_found", 404)
                    if task["input_collected_at"] is None or task["input_delete_by"] is None:
                        raise ServiceFault("source_evidence_missing", 409)
                    source_ends = content_expiry(
                        self.store.settings,
                        "input",
                        task["input_collected_at"],
                        task["input_delete_by"],
                    )
                    if datetime.now(UTC) >= source_ends:
                        raise ServiceFault("content_expired", 410)
                    delete_by = min(delete_by, source_ends)
                    provenance = task["provenance"]
                    bindings = (
                        (provenance["request"], provenance["input"])
                        if "request" in provenance
                        else (provenance,)
                    )
                    for binding in bindings:
                        delete_by = min(delete_by, datetime.fromisoformat(binding["deleteBy"]))
                        source_delete_by.append(binding["deleteBy"])
                        for origin in binding["originRefs"]:
                            all_origins[rfc8785.dumps(origin)] = origin
                    if task["input_delete_by"] is not None:
                        delete_by = min(delete_by, task["input_delete_by"])
                for source in source_contents:
                    source_retention = source.retention
                    if source_retention["classification"] != classification:
                        # No implicit declassification or invented ordering of
                        # application-defined classification labels is allowed.
                        raise ServiceFault("classification_conflict", 403)
                    delete_by = min(delete_by, datetime.fromisoformat(source_retention["deleteBy"]))
                    source_reference = source.origin_ref
                    source_refs.append(
                        {
                            "ownerAgentId": source_reference["authorityAgentId"],
                            "artifactId": source_reference["artifactId"],
                            "sha256": source_reference["sha256"],
                        }
                    )
                    source_delete_by.append(source_retention["deleteBy"])
                    for origin in source_retention["originRefs"]:
                        all_origins[rfc8785.dumps(origin)] = origin
                        if len(all_origins) > 64:
                            raise ServiceFault("payload_too_large", 413)
                digest = hashlib.sha256(data).hexdigest()
                reference: dict[str, Any] = {
                    "authorityAgentId": self.store.settings.instance_id,
                    "artifactId": str(artifact),
                    "sha256": digest,
                    "originalOwnerId": self.store.settings.owner_id,
                }
                validate_record("DataOriginRef", reference)
                all_origins[rfc8785.dumps(reference)] = reference
                if len(all_origins) > 64:
                    raise ServiceFault("payload_too_large", 413)
                # Collection time belongs to first registration, not an identical
                # retry; recover it before fingerprinting immutable metadata.
                existing = connection.execute(
                    text("SELECT metadata FROM payload.origin_contents WHERE artifact_id=:id"),
                    {"id": artifact},
                ).scalar_one_or_none()
                prior = (
                    connection.execute(
                        text("SELECT * FROM control.origin_contents WHERE artifact_id=:id"),
                        {"id": artifact},
                    )
                    .mappings()
                    .one_or_none()
                )
                if prior is not None and existing is None:
                    # Minimal control survives payload removal. Its missing first
                    # metadata can never justify a new collection clock.
                    raise ServiceFault("content_expired", 410)
                collected = (
                    existing["retention"]["collectedAt"]
                    if existing is not None
                    else datetime.now(UTC).isoformat().replace("+00:00", "Z")
                )
                delete_by = content_expiry(
                    self.store.settings, content_class, datetime.fromisoformat(collected), delete_by
                )
                retention: dict[str, Any] = {
                    "originalOwnerId": self.store.settings.owner_id,
                    "collectedAt": collected,
                    "deleteBy": delete_by.astimezone(UTC).isoformat().replace("+00:00", "Z"),
                    "classification": classification,
                    "sourceRefs": source_refs,
                    "sourceDeleteBy": source_delete_by,
                    "originRefs": list(all_origins.values()),
                    "policyRef": existing["retention"]["policyRef"]
                    if existing is not None
                    else policy["definitionRef"],
                }
                validate_record("RetentionBinding", retention)
                metadata: dict[str, Any] = {
                    "originRef": reference,
                    "retention": retention,
                    "initialControlRetentionAllowed": allow_minimal_control,
                }
                # Old registrations retain their original identity for the input
                # class; they cannot silently be reclassified to gain lifetime.
                if existing is None or "contentClass" in existing:
                    metadata["contentClass"] = content_class
                elif content_class != "input":
                    raise ServiceFault("conflict", 409)
                encoded = rfc8785.dumps(metadata)
                if len(encoded) > ORIGIN_METADATA_BYTES:
                    raise ServiceFault("payload_too_large", 413)
                fingerprint = hashlib.sha256(encoded).hexdigest()
                if prior is not None:
                    if prior["content_sha256"] != digest or prior["metadata_sha256"] != fingerprint:
                        raise ServiceFault("conflict", 409)
                else:
                    request_digest = hashlib.sha256(
                        rfc8785.dumps(
                            [
                                digest,
                                classification,
                                requested_delete_by,
                                allow_minimal_control,
                                content_class,
                                [str(source) for source in sources],
                                str(task_source) if task_source is not None else None,
                            ]
                        )
                    ).hexdigest()
                    bind_quota_owner(connection, operation, request_digest)
                    charge(connection, ORIGIN_BYTES, len(data) + len(encoded))
                    connection.execute(
                        text(
                            "INSERT INTO control.origin_contents VALUES "
                            "(:id,:digest,:metadata,1,:consent)"
                        ),
                        {
                            "id": artifact,
                            "digest": digest,
                            "metadata": fingerprint,
                            "consent": allow_minimal_control,
                        },
                    )
                    connection.execute(
                        text(
                            "INSERT INTO payload.origin_contents VALUES "
                            "(:id,CAST(:metadata AS jsonb),:data)"
                        ),
                        {"id": artifact, "metadata": encoded.decode(), "data": data},
                    )
                    return self.load(connection, artifact)
            publish_storage_quota(self.store, operation)
            return self.read(identity, artifact)
        except SQLAlchemyError:
            raise ServiceFault("storage_unavailable") from None

    def register_task_derivation(
        self,
        identity: AuthenticatedIdentity,
        task: UUID,
        artifact: UUID,
        data: bytes,
        *,
        sources: tuple[UUID, ...] = (),
        classification: str,
        delete_by: datetime,
        allow_minimal_control: bool = False,
        content_class: ContentClass = "input",
    ) -> RegisteredContent:
        """Register owner-derived bytes with every origin from actual accepted task provenance.

        This installed ingestion seam reads authenticated retained provenance;
        received origin assertions cannot replace it. It grants no additional
        recipient permission. Every original authority is still checked online.

        While a recovery journal profile is configured, the first plan is pinned
        in independent custody before SQL. It binds the observed task-input clocks
        and provenance digest as an explicitly uncaptured parent; explicit sources
        must be captured local originals or completed file collections.
        """
        if (
            len(sources) > 64
            or len(set(sources)) != len(sources)
            or any(type(source) is not UUID or source.version != 4 for source in sources)
        ):
            raise ServiceFault("invalid_request", 400)
        if self.store.settings.recovery_journal_profile is not None:
            from mycelial.services.recovery_task_derivation import TaskDerivationCapture

            return TaskDerivationCapture(self).register(
                identity,
                task,
                artifact,
                data,
                sources=sources,
                classification=classification,
                delete_by=delete_by,
                allow_minimal_control=allow_minimal_control,
                content_class=content_class,
            )
        return self._register_content(
            identity,
            artifact,
            data,
            sources=sources,
            classification=classification,
            delete_by=delete_by,
            allow_minimal_control=allow_minimal_control,
            content_class=content_class,
            task_source=task,
        )

    def read(self, identity: AuthenticatedIdentity, artifact: UUID) -> RegisteredContent:
        """Read only this owner's retained content; no peer token has this authority."""
        try:
            with self.store.pools.control.begin() as connection:
                self._owner(connection, identity)
                return self.load(connection, artifact)
        except SQLAlchemyError:
            raise ServiceFault("storage_unavailable") from None

    def set_consent(
        self,
        identity: AuthenticatedIdentity,
        artifact: UUID,
        *,
        expected_revision: int,
        allowed: bool,
    ) -> dict[str, Any]:
        """Require an owner CAS and independently publish captured grants before fresh use.

        Captured retries report the original transition, not a new permission.
        A custody outage cannot delay an authenticated restrictive local denial.
        """
        if (
            type(artifact) is not UUID
            or type(expected_revision) is not int
            or not 1 <= expected_revision < 2**53 - 1
            or type(allowed) is not bool
        ):
            raise ServiceFault("invalid_request", 400)
        from mycelial.services.recovery_consent import ConsentCapture

        capture = ConsentCapture(self)
        try:
            with self.store.pools.control.begin() as connection:
                self._owner(connection, identity)
                if not capture.required(connection):
                    updated = connection.execute(
                        text(
                            "UPDATE control.origin_contents SET control_retention_allowed=:allowed,"
                            "revision=revision+1 WHERE artifact_id=:id AND revision=:revision "
                            "RETURNING revision"
                        ),
                        {"id": artifact, "allowed": allowed, "revision": expected_revision},
                    ).scalar_one_or_none()
                    if updated is None:
                        raise ServiceFault("conflict", 409)
                    return {"artifactId": str(artifact), "revision": updated, "allowed": allowed}
            return capture.change(identity, artifact, expected_revision, allowed)
        except SQLAlchemyError:
            raise ServiceFault("storage_unavailable") from None
