"""Receive bounded JSON results for locally recorded accepted work (ticket 59).

This is custody, never a correctness verdict. Every original authority is claimed
online, the sender must be the accepted provider, and the exact local operation
must already know the remote task. The local custody record preserves all remote
origins and defaults control-retention consent to false. An installed owner
adapter must explicitly grant that consent before pinning requester validation.
"""

from __future__ import annotations

import hashlib
import time
from dataclasses import dataclass
from datetime import UTC, datetime
from typing import Any, Protocol
from uuid import UUID, uuid5

import rfc8785
from sqlalchemy import Connection, text

from mycelial.services.artifacts import stamp
from mycelial.services.contracts import validate_record
from mycelial.services.disclosure_broker import CHUNK_BYTES, DisclosureOffer, DisclosureStream
from mycelial.services.goals import GoalStore
from mycelial.services.history_retention import require_history
from mycelial.services.origins import ORIGIN_METADATA_BYTES, OriginStore
from mycelial.services.received_artifacts import OriginalClaims, ReceivedArtifacts
from mycelial.services.recovery_collection import require_collection_profile
from mycelial.services.recovery_quota_accounting import (
    bind_quota_owner,
    publish_storage_quota_after_commit,
)
from mycelial.services.recovery_records import require_record
from mycelial.services.retention_policy import content_expiry
from mycelial.services.settings import ServiceFault
from mycelial.services.store import ControlStore, charge, check_disk
from mycelial.services.wire import decode_value

MAX_RESULT_BYTES = 65536
_PREFIX = b"mycelial.received-result.v1\x00"


class ResultAuthorities(OriginalClaims, Protocol):
    """Claim new custody and freshly verify the recipient's already claimed originals."""

    def verify(self, offer: DisclosureOffer) -> datetime:
        """Require current approved claims still bound to this same recipient."""
        ...


@dataclass(frozen=True)
class ResultPermission:
    """Keep a fresh online original-authority observation outside worker content."""

    artifact_id: UUID
    sha256: str
    checked_at: float
    ends_at: datetime


def result_artifact_id(instance: str, task: UUID, source: dict[str, Any]) -> UUID:
    """Bind one local custody identity to a remote task/result, excluding its digest."""
    value = [instance, str(task), source["ownerAgentId"], source["artifactId"]]
    digest = hashlib.sha256(_PREFIX + rfc8785.dumps(value)).digest()
    return UUID(bytes=digest[:16], version=4)


class ReceivedResults:
    """Commit small result values with exact accepted-work and origin bindings."""

    def __init__(self, store: ControlStore, claims: ResultAuthorities) -> None:
        """Use only the installed local ledger and operator-pinned original authorities."""
        self.store, self.claims = store, claims
        self.origins, self.goals = OriginStore(store), GoalStore(store)

    def _context(self, connection: Connection, binding: dict[str, Any]) -> None:
        """Require the same authenticated provider/task as the recorded accepted attempt."""
        context = binding["context"]
        instance = self.store.settings.instance_id
        if (
            context["kind"] != "task"
            or binding["purpose"] != "task.result"
            or binding["recipientAgentId"] != instance
            or context["taskRef"]["agentId"] != binding["senderAgentId"]
            or context["rootGoalRef"]["agentId"] != instance
            or datetime.now(UTC) >= datetime.fromisoformat(binding["completeBy"])
        ):
            raise ServiceFault("received_result_unbound", 403)
        row = (
            connection.execute(
                text(
                    "SELECT a.action_id,a.provider_id,a.record AS attempt,"
                    "a.created_at,a.history_delete_by,"
                    "p.message,s.record AS search,s.artifact_id AS source_id "
                    "FROM control.work_attempts a JOIN payload.work_attempts p USING(action_id) "
                    "JOIN control.work_searches s USING(goal_id,operation_id) "
                    "WHERE a.request_id=:request AND a.goal_id=:goal AND a.operation_id=:operation "
                    "FOR SHARE OF a,s"
                ),
                dict(
                    request=UUID(context["requestId"]),
                    goal=UUID(context["rootGoalRef"]["goalId"]),
                    operation=UUID(context["operationId"]),
                ),
            )
            .mappings()
            .one_or_none()
        )
        if row is None or (
            str(row["provider_id"]) != binding["senderAgentId"]
            or row["attempt"].get("state") != "accepted"
            or row["search"].get("taskRef") != context["taskRef"]
            or row["message"] is None
        ):
            raise ServiceFault("received_result_unbound", 403)
        require_record(self.store, connection, "work_attempt", str(row["action_id"]))
        require_history(
            connection,
            row["created_at"],
            pinned=row["history_delete_by"],
            local_seconds=self.store.settings.history_retention_seconds,
            origin=row["source_id"],
        )
        message = row["message"]
        terms = row["attempt"].get("terms", {})
        if message["senderAgentId"] != instance or any(
            terms.get(key) != context[key]
            for key in ("rootGoalRef", "requestId", "operationId", "completeBy")
        ):
            raise ServiceFault("received_result_unbound", 403)
        # Read and advance the real root under the same authority lock. Terminal
        # goal state never becomes permission to create fresh work or validate it.
        self.goals.load(connection, UUID(context["rootGoalRef"]["goalId"]))

    @staticmethod
    def _source(binding: dict[str, Any], artifact: UUID | None = None) -> dict[str, Any]:
        candidates = [
            origin
            for origin in binding["originRefs"]
            if origin["authorityAgentId"] == binding["senderAgentId"]
            and origin["sha256"] == binding["dataSha256"]
            and (artifact is None or origin["artifactId"] == str(artifact))
        ]
        if len(candidates) != 1:
            raise ServiceFault("received_result_unbound", 403)
        origin = candidates[0]
        return dict(
            ownerAgentId=origin["authorityAgentId"],
            artifactId=origin["artifactId"],
            sha256=origin["sha256"],
        )

    def check(self, offer: DisclosureOffer, artifact: UUID) -> None:
        """Validate a declaration before admission, without accepting any content."""
        validate_record("DisclosureOffer", {"binding": offer.binding, "decisions": offer.decisions})
        self._source(offer.binding, artifact)
        with self.store.pools.ordinary.begin() as connection:
            self._context(connection, offer.binding)

    @staticmethod
    def _collected_at(
        connection: Connection, binding: dict[str, Any], source: dict[str, Any], sender_clock: str
    ) -> str:
        """Anchor local lifetime to the first retained offer, never a peer's future clock.

        The authenticated inbox records its own received_at before declaration.
        Match the same task/source across actions so a failed upload or freshly
        authorised retry cannot reset this receiver clock. Preserve an earlier
        sender collection time conservatively.
        """
        first = connection.execute(
            text(
                "SELECT min(c.received_at) FROM control.disclosure_offers c "
                "JOIN payload.disclosure_offers p USING(receipt_id) "
                "WHERE c.sender_id=:sender "
                "AND p.offer->'binding'->'context'=CAST(:context AS jsonb) "
                "AND p.offer->'binding'->'originRefs' @> CAST(:origin AS jsonb)"
            ),
            dict(
                sender=UUID(binding["senderAgentId"]),
                context=rfc8785.dumps(binding["context"]).decode(),
                origin=rfc8785.dumps(
                    [dict(authorityAgentId=source["ownerAgentId"], artifactId=source["artifactId"])]
                ).decode(),
            ),
        ).scalar_one()
        if not isinstance(first, datetime):
            raise ServiceFault("received_result_unbound", 403)
        return stamp(min(datetime.now(UTC), first, datetime.fromisoformat(sender_clock)))

    def permission(self, artifact: UUID) -> ResultPermission:
        """Refresh original claims outside a validation transaction before consuming a copy."""
        with self.store.pools.ordinary.begin() as connection:
            content = self.origins.load(connection, artifact)
            metadata = connection.execute(
                text("SELECT metadata FROM payload.origin_contents WHERE artifact_id=:id"),
                {"id": artifact},
            ).scalar_one()
            received = metadata.get("receivedResult")
            if received is None or not content.control_retention_allowed:
                raise ServiceFault("received_result_unavailable", 403)
            stored = received["offer"]
        offer = DisclosureOffer(
            rfc8785.dumps(stored["binding"]), rfc8785.dumps(stored["decisions"])
        )
        checked_at = time.monotonic()
        ends = self.claims.verify(offer)
        return ResultPermission(artifact, content.origin_ref["sha256"], checked_at, ends)

    def assert_current(self, connection: Connection, permission: ResultPermission) -> None:
        """Fence a fresh observation against local consent, expiry and exact copied content."""
        content = self.origins.load(connection, permission.artifact_id)
        if (
            time.monotonic() - permission.checked_at >= 5
            or datetime.now(UTC) >= permission.ends_at
            or content.origin_ref["sha256"] != permission.sha256
            or not content.control_retention_allowed
        ):
            raise ServiceFault("received_result_unavailable", 403)

    def receive(
        self,
        offer: DisclosureOffer,
        stream: DisclosureStream,
        *,
        max_bytes: int,
        source_artifact: UUID | None = None,
    ) -> dict[str, Any]:
        """Claim all authorities, verify bounded JSON and atomically retain one exact result."""
        if self.store.settings.recovery_journal_profile is not None:
            raise ServiceFault("received_capture_unavailable", 409)
        if type(max_bytes) is not int or not 0 <= max_bytes <= MAX_RESULT_BYTES:
            raise ServiceFault("payload_too_large", 413)
        binding = offer.binding
        validate_record("DisclosureOffer", {"binding": binding, "decisions": offer.decisions})
        source = self._source(binding, source_artifact)
        local = result_artifact_id(
            self.store.settings.instance_id, UUID(binding["context"]["taskRef"]["taskId"]), source
        )
        with self.store.pools.ordinary.begin() as connection:
            self.origins.lock(connection)
            require_collection_profile(self.store, connection)
            check_disk(connection, dispatch=True)
            self._context(connection, binding)
        ends = self.claims.claim(offer)
        retention = stream.retention
        with self.store.pools.ordinary.begin() as connection:
            collected = self._collected_at(connection, binding, source, retention["collectedAt"])
        until = content_expiry(
            self.store.settings,
            "result",
            datetime.fromisoformat(collected),
            datetime.fromisoformat(binding["deleteBy"]),
        )
        until = min(until, ends, datetime.fromisoformat(retention["deleteBy"]))
        started = time.monotonic()
        value = bytearray()
        digest = hashlib.sha256()
        while True:
            if time.monotonic() - started >= 120 or datetime.now(UTC) >= min(
                until, ends, datetime.fromisoformat(binding["completeBy"])
            ):
                raise ServiceFault("authority_expired", 403)
            chunk = stream.read(CHUNK_BYTES)
            if type(chunk) is not bytes or len(chunk) > CHUNK_BYTES:
                raise ServiceFault("invalid_artifact_chunk", 400)
            if len(value) + len(chunk) > max_bytes:
                raise ServiceFault("payload_too_large", 413)
            if not chunk:
                break
            value.extend(chunk)
            digest.update(chunk)
        data = bytes(value)
        if (
            not stream.complete
            or len(data) != max_bytes
            or digest.hexdigest() != binding["dataSha256"]
        ):
            raise ServiceFault("artifact_digest_mismatch", 400)
        decode_value(data, max_bytes=MAX_RESULT_BYTES)
        # Fresh original decisions are required immediately before the commit;
        # no network I/O takes place under the local authority lock.
        checked = time.monotonic()
        ends = self.claims.claim(offer)
        until = min(until, ends)
        remote_retention = ReceivedArtifacts._retention(retention, binding, collected, until)
        local_ref = dict(
            authorityAgentId=self.store.settings.instance_id,
            artifactId=str(local),
            sha256=digest.hexdigest(),
            originalOwnerId=self.store.settings.owner_id,
        )
        remote_retention["originRefs"].append(local_ref)
        validate_record("RetentionBinding", remote_retention)
        now = stamp(datetime.now(UTC))
        manifest: dict[str, Any] = dict(
            artifactRef=dict(
                ownerAgentId=self.store.settings.instance_id,
                artifactId=str(local),
                sha256=digest.hexdigest(),
                mediaType="application/json",
            ),
            sizeBytes=len(data),
            contentSha256=digest.hexdigest(),
            mediaType="application/json",
            context=binding["context"],
            state="available",
            retention=remote_retention,
            createdAt=now,
            availableAt=now,
            revision=1,
        )
        validate_record("ArtifactManifest", manifest)
        metadata: dict[str, Any] = dict(
            originRef=local_ref,
            retention=remote_retention,
            contentClass="result",
            initialControlRetentionAllowed=False,
            receivedResult=dict(
                sourceRef=source,
                context=binding["context"],
                manifest=manifest,
                offer={"binding": binding, "decisions": offer.decisions},
            ),
        )
        encoded = rfc8785.dumps(metadata)
        if len(encoded) > ORIGIN_METADATA_BYTES:
            raise ServiceFault("payload_too_large", 413)
        operation = uuid5(local, "received-result")
        with self.store.pools.ordinary.begin() as connection:
            self.origins.lock(connection)
            require_collection_profile(self.store, connection)
            check_disk(connection, dispatch=True)
            self._context(connection, binding)
            if time.monotonic() - checked >= 5 or datetime.now(UTC) >= min(until, ends):
                raise ServiceFault("authority_expired", 403)
            prior = (
                connection.execute(
                    text("""
                        SELECT c.content_sha256,c.metadata_sha256,p.metadata,p.data
                        FROM control.origin_contents c
                        LEFT JOIN payload.origin_contents p USING (artifact_id)
                        WHERE c.artifact_id=:id
                    """),
                    {"id": local},
                )
                .mappings()
                .one_or_none()
            )
            if prior is not None:
                # Compare the proven intake with the retained copy before resuming its quota.
                # The public origin read stays closed until that proof publishes.
                prior_metadata = prior["metadata"]
                if prior_metadata is None:
                    raise ServiceFault("content_expired", 410)
                if (
                    hashlib.sha256(rfc8785.dumps(prior_metadata)).hexdigest()
                    != prior["metadata_sha256"]
                ):
                    raise ServiceFault("origin_unavailable")
                received = prior_metadata.get("receivedResult")
                if (
                    received is None
                    or received["sourceRef"] != source
                    or received["context"] != binding["context"]
                    or prior["content_sha256"] != digest.hexdigest()
                    or prior["data"] is None
                    or bytes(prior["data"]) != data
                ):
                    raise ServiceFault("conflict", 409)
                retained_manifest = dict(received["manifest"])
                publish_storage_quota_after_commit(self.store, connection, operation)
            else:
                fingerprint = hashlib.sha256(rfc8785.dumps([source, binding])).hexdigest()
                bind_quota_owner(connection, operation, fingerprint)
                charge(connection, 2048, len(data) + len(encoded))
                connection.execute(
                    text(
                        "INSERT INTO control.origin_contents "
                        "(artifact_id,content_sha256,metadata_sha256,revision,"
                        "control_retention_allowed) "
                        "VALUES (:id,:digest,:metadata,1,false)"
                    ),
                    dict(
                        id=local,
                        digest=digest.hexdigest(),
                        metadata=hashlib.sha256(encoded).hexdigest(),
                    ),
                )
                connection.execute(
                    text(
                        "INSERT INTO payload.origin_contents(artifact_id,metadata,data) VALUES "
                        "(:id,CAST(:metadata AS jsonb),:data)"
                    ),
                    dict(id=local, metadata=encoded.decode(), data=data),
                )
                return manifest
        with self.store.pools.ordinary.begin() as connection:
            self.origins.lock(connection)
            require_collection_profile(self.store, connection)
            self._context(connection, binding)
            if time.monotonic() - checked >= 5 or datetime.now(UTC) >= min(until, ends):
                raise ServiceFault("authority_expired", 403)
            if self.origins.load(connection, local).data != data:
                raise ServiceFault("conflict", 409)
        return retained_manifest
