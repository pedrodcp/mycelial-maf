"""Commit disclosed artifact bytes as task-bound provider inputs (ticket 54).

A requester discloses an artifact named by an accepted task's input. The
provider's installed receiving transport hands the disclosure offer and its
bounded stream to :class:`ReceivedArtifacts.receive`. That method commits the
bytes as a *received* object and returns the durable-input receipt that
``docs/toolchain/artifacts.md`` leaves to the target transport.

Security constraints:

* Authority comes from local state and the original authorities, never the
  sender. The offer must address this agent and an open, accepted local task
  whose requester is the sender and whose terms match the offer context. The
  task's own retained input must name the exact artifact reference (owner,
  artifact, SHA-256), and that reference must appear among the offer's
  original-authority references. Every original authority is claimed online
  (``DisclosureRecipient.claim``) before any byte is accepted.
* Bytes are verified for exact length (within the reserved bound) and SHA-256
  before an fsynced rename and a single commit transaction. That transaction
  rechecks the task. A mismatch, oversize stream, missing authority or fault
  commits nothing readable.
* A received object is not an original upload. Its retention lists every
  remote original reference beside one local custody reference, and onward
  disclosure consent is false. It expires at the task deadline (``completeBy``),
  never beyond the original retention or the local input-class bound. Retention
  cleanup (ticket 29) removes it through the ordinary artifact ledger.
* Owner artifact reads refuse received objects. Only :meth:`open_for_task`, for
  the bound task, can read them.

The task authority callable is installed code. Production wiring passes
``WorkStore.continuation``, which rechecks lifecycle, cancellation, live
requester membership, policy, contract and approval.
"""

from __future__ import annotations

import hashlib
import os
import time
from collections.abc import Callable, Iterator
from dataclasses import dataclass
from datetime import UTC, datetime, timedelta
from typing import TYPE_CHECKING, Any, Protocol
from uuid import UUID, uuid4, uuid5

import rfc8785
from sqlalchemy import Connection, text
from sqlalchemy.exc import SQLAlchemyError

from mycelial.services.artifacts import ArtifactReader, ArtifactStore, stamp
from mycelial.services.contracts import validate_record
from mycelial.services.disclosure_broker import CHUNK_BYTES, DisclosureOffer, DisclosureStream
from mycelial.services.origins import ORIGIN_METADATA_BYTES
from mycelial.services.recovery_quota_accounting import (
    bind_quota_owner,
    publish_storage_quota,
    require_storage_quota,
)
from mycelial.services.retention_policy import content_expiry
from mycelial.services.settings import ServiceFault
from mycelial.services.store import charge

if TYPE_CHECKING:
    from mycelial.services.recovery_received_collection import ReceivedCollectionCapture

_IDENTITY_PREFIX = b"mycelial.received-artifact.v1\x00"
_INPUT_NODES = 4096
_INPUT_DEPTH = 32
# Same bounds as ArtifactStore uploads: provisional manifest size and the
# fixed control-storage charges for a reservation and an origin registration.
_MANIFEST_BYTES = 16384
_RESERVATION_CONTROL_BYTES = 4096
_ORIGIN_CONTROL_BYTES = 2048

_WORKER_INPUTS = 16


@dataclass(frozen=True)
class ReceivedInput:
    """One committed received object a job may read, with its retention bound."""

    reference: dict[str, Any]
    source: dict[str, Any]
    size: int
    delete_by: datetime


TaskAuthority = Callable[[Connection, dict[str, Any]], object]
"""Installed live check of an accepted task row; raises ``ServiceFault`` when not current."""


class OriginalClaims(Protocol):
    """Claim every original-authority decision with the recipient's own credentials."""

    def claim(self, offer: DisclosureOffer) -> datetime:
        """Return the earliest permission expiry, or raise when any authority refuses."""
        ...


def received_artifact_id(instance: str, task: UUID, source: dict[str, Any]) -> UUID:
    """Derive the local object identity for one task's received source artifact.

    The identity excludes the digest, so changed bytes for the same source
    conflict instead of creating a second object. It is a hash of local task
    identity and the source reference, so a sender cannot choose a value that
    collides with an existing local artifact.
    """
    digest = hashlib.sha256(
        _IDENTITY_PREFIX
        + rfc8785.dumps([instance, str(task), source["ownerAgentId"], source["artifactId"]])
    ).digest()
    return UUID(bytes=digest[:16], version=4)


def _artifact_refs(value: Any) -> Iterator[dict[str, Any]]:
    """Yield digest-pinned artifact references found in a bounded accepted task input."""
    pending: list[tuple[Any, int]] = [(value, 0)]
    visited = 0
    while pending:
        node, depth = pending.pop()
        visited += 1
        if visited > _INPUT_NODES or depth > _INPUT_DEPTH:
            raise ServiceFault("received_input_unbound", 403)
        if isinstance(node, list):
            pending.extend((item, depth + 1) for item in node)
        elif isinstance(node, dict):
            if set(node) <= {"ownerAgentId", "artifactId", "sha256", "mediaType"} and {
                "ownerAgentId",
                "artifactId",
                "sha256",
            } <= set(node):
                try:
                    validate_record("ArtifactRef", node)
                except ServiceFault:
                    pass
                else:
                    yield node
                    continue
            pending.extend((item, depth + 1) for item in node.values())


class ReceivedArtifacts:
    """Commit and read task-bound received objects in one agent's private artifact volume."""

    def __init__(
        self, artifacts: ArtifactStore, claims: OriginalClaims, task_authority: TaskAuthority
    ) -> None:
        """Bind the installed store, recipient claim client and live task check."""
        self.artifacts = artifacts
        self.claims = claims
        self.task_authority = task_authority
        self.store = artifacts.store

    # -- binding -----------------------------------------------------------------

    def _task(
        self,
        connection: Connection,
        binding: dict[str, Any],
        source_artifact: UUID | None = None,
    ) -> tuple[dict[str, Any], dict[str, Any]]:
        """Return the open accepted task and the exact source reference this offer satisfies.

        The task row is share-locked until the caller's transaction ends, so a
        cancellation or completion cannot commit between this check and the
        reservation or input commit that follows it.
        """
        instance = self.store.settings.instance_id
        context = binding["context"]
        if (
            binding["recipientAgentId"] != instance
            or context["kind"] != "task"
            or context["taskRef"]["agentId"] != instance
        ):
            raise ServiceFault("task_context_required", 403)
        # Installed continuation checks also need the shared storage lock.
        # Acquire it before the task share lock, as owner cancellation does.
        self.artifacts.origins.lock(connection)
        found = (
            connection.execute(
                text(
                    "SELECT t.*,p.contract,p.input,p.provenance FROM control.work_tasks t "
                    "LEFT JOIN payload.work_tasks p USING(task_id) WHERE task_id=:task "
                    "FOR SHARE OF t"
                ),
                {"task": UUID(context["taskRef"]["taskId"])},
            )
            .mappings()
            .one_or_none()
        )
        if found is None:
            raise ServiceFault("not_found", 404)
        task: dict[str, Any] = dict(found)
        record = task["record"]
        terms = record.get("acceptedTerms", {})
        if (
            str(task["requester_id"]) != binding["senderAgentId"]
            or record.get("taskRef") != context["taskRef"]
            or record.get("lifecycle") != "open"
            or any(terms.get(key) != context[key] for key in ("rootGoalRef", "requestId"))
            or terms.get("operationId") != context["operationId"]
            or not isinstance(terms.get("completeBy"), str)
            or datetime.fromisoformat(terms["completeBy"])
            != datetime.fromisoformat(context["completeBy"])
            or not task["input_received"]
            or task["input"] is None
        ):
            raise ServiceFault("received_input_unbound", 403)
        self.task_authority(connection, task)
        origins = {
            (origin["authorityAgentId"], origin["artifactId"], origin["sha256"])
            for origin in binding["originRefs"]
        }
        matches: dict[bytes, dict[str, Any]] = {}
        for reference in _artifact_refs(task["input"]):
            if (
                reference["ownerAgentId"] == binding["senderAgentId"]
                and reference["sha256"] == binding["dataSha256"]
                and (source_artifact is None or reference["artifactId"] == str(source_artifact))
                and (reference["ownerAgentId"], reference["artifactId"], reference["sha256"])
                in origins
            ):
                source = {key: reference[key] for key in ("ownerAgentId", "artifactId", "sha256")}
                matches[rfc8785.dumps(source)] = source
        if len(matches) != 1:
            raise ServiceFault("received_input_unbound", 403)
        return task, next(iter(matches.values()))

    def _prior(
        self, connection: Connection, artifact: UUID, source: dict[str, Any]
    ) -> dict[str, Any] | None:
        """Return an existing row for this identity; any other occupant is a conflict.

        A row whose private metadata was already removed by retention cleanup
        fails closed (``content_expired``): an expired identity is never reused.
        """
        present = connection.execute(
            text("SELECT 1 FROM control.artifacts WHERE artifact_id=:id"), {"id": artifact}
        ).scalar_one_or_none()
        if present is None:
            return None
        row = self.artifacts._row(connection, artifact)
        received = row["origin_metadata"].get("received")
        if received is None or received["sourceRef"] != source:
            raise ServiceFault("conflict", 409)
        return row

    @staticmethod
    def _retention(
        sender: dict[str, Any],
        binding: dict[str, Any],
        collected_at: str,
        delete_by: datetime,
    ) -> dict[str, Any]:
        """Build local retention from guarded sender provenance that matches the offer."""
        validate_record("RetentionBinding", sender)
        expected = {rfc8785.dumps(origin) for origin in binding["originRefs"]}
        if (
            {rfc8785.dumps(origin) for origin in sender["originRefs"]} != expected
            or len(sender["originRefs"]) != len(expected)
            or sender["originalOwnerId"]
            not in {origin["originalOwnerId"] for origin in binding["originRefs"]}
        ):
            raise ServiceFault("disclosure_binding_changed", 403)
        return {
            "originalOwnerId": sender["originalOwnerId"],
            "collectedAt": collected_at,
            "deleteBy": stamp(delete_by),
            "classification": sender["classification"],
            "sourceRefs": [],
            "sourceDeleteBy": [binding["deleteBy"]],
            "originRefs": list(binding["originRefs"]),
            "policyRef": sender["policyRef"],
        }

    # -- receive -----------------------------------------------------------------

    def receive(
        self,
        offer: DisclosureOffer,
        stream: DisclosureStream,
        *,
        max_bytes: int | None = None,
        source_artifact: UUID | None = None,
    ) -> dict[str, Any]:
        """Verify, durably commit and acknowledge one disclosed task input artifact.

        ``max_bytes`` tightens the installed object bound. Production wiring
        should pass the contract's ``maxInputBytes``: the full bound is reserved
        before any byte is accepted (then settled to the actual size), so the
        64 MiB default can exhaust the agent quota under concurrent small inputs.
        Retrying a committed source identity returns the same receipt.
        """
        limits = self.artifacts.limits
        limit = limits.object_bytes if max_bytes is None else max_bytes
        if type(limit) is not int or not 0 <= limit <= limits.object_bytes:
            raise ServiceFault("invalid_request", 400)
        binding = offer.binding
        row: dict[str, Any] | None = None
        slot: UUID | None = None
        receipt: dict[str, Any] | None = None
        descriptor = -1
        capture = None
        try:
            with self.store.pools.ordinary.begin() as connection:
                from mycelial.services.recovery_file_collection import (
                    require_file_collection_profile,
                )

                require_file_collection_profile(self.store, connection)
                task, source = self._task(connection, binding, source_artifact)
                instance = self.store.settings.instance_id
                artifact = received_artifact_id(instance, task["task_id"], source)
                prior = self._prior(connection, artifact, source)
                if prior is not None and prior["state"] == "available":
                    if self.store.settings.recovery_journal_profile is not None:
                        from mycelial.services.recovery_received_collection import _relay

                        if _relay(connection, prior["artifact_id"]) is None:
                            raise ServiceFault("received_collection_evidence_unavailable", 409)
                    existing = prior["artifact_id"]
                else:
                    existing = None
            if prior is not None:
                publish_storage_quota(self.store, uuid5(artifact, "received-artifact-reserve"))
                publish_storage_quota(self.store, uuid5(prior["token"], "received-artifact-retry"))
            if existing is not None:
                from mycelial.services.recovery_received_collection import publish_received

                publish_storage_quota(self.store, uuid5(existing, "received-artifact-complete"))
                publish_received(self.store, content=existing)
                with self.store.pools.ordinary.begin() as connection:
                    self._task(connection, binding, source_artifact)
                    return self._receipt(self.artifacts._available(connection, existing))
            # Online claims run outside any transaction; no byte is read before.
            claim_ends = self.claims.claim(offer)
            # The sender's guard performs online checks. Read it before taking
            # the shared storage lock so no remote I/O happens under that lock.
            sender_retention = stream.retention
            if self.store.settings.recovery_journal_profile is not None:
                from mycelial.services.recovery_received_collection import ReceivedCollectionCapture

                capture = ReceivedCollectionCapture(self, binding, source_artifact)
                try:
                    capture.prepare(sender_retention, limit)
                except ValueError, TypeError, KeyError, UnicodeError:
                    raise ServiceFault("invalid_request", 400) from None
            row, slot, ends = self._reserve(
                binding, sender_retention, limit, claim_ends, source_artifact, capture
            )
            if slot is None:
                return self._receipt(row)
            descriptor = self.artifacts.volume.create(row["token"])
            size = self._copy(stream, descriptor, row, int(row["reserved_bytes"]), ends)
            os.fsync(descriptor)
            # fsync may block; recheck the fixed deadline and the reservation.
            self._still_receiving(row, ends)
            # The HTTP body is not the sender's in-process guarded stream.
            # Reclaim every original outside the transaction so withdrawal
            # after admission cannot become a durable received input.
            checked_at = time.monotonic()
            ends = min(ends, self.claims.claim(offer))
            self._still_receiving(row, ends)
            self.artifacts.volume.publish(row["token"])
            receipt = self._commit(
                binding, row, size, checked_at=checked_at, ends=ends, capture=capture
            )
            if capture is not None:
                capture.publish()
                with self.store.pools.ordinary.begin() as connection:
                    self._task(connection, binding, source_artifact)
                    receipt = self._receipt(
                        self.artifacts._available(connection, row["artifact_id"])
                    )
            return receipt
        except OSError, SQLAlchemyError:
            raise ServiceFault("artifact_storage_unavailable") from None
        finally:
            if descriptor >= 0:
                os.close(descriptor)
            if slot is not None and row is not None:
                try:
                    # Re-reads before removal: a committed object always wins.
                    self.artifacts._finish(row, slot)
                except ServiceFault:
                    # After a durable commit only the transfer slot remains, and
                    # it expires at its fixed deadline. Do not turn a committed
                    # receipt into a failure; otherwise report the fault.
                    if receipt is None:
                        raise

    def _reserve(
        self,
        binding: dict[str, Any],
        sender_retention: dict[str, Any],
        limit: int,
        claim_ends: datetime,
        source_artifact: UUID | None = None,
        capture: ReceivedCollectionCapture | None = None,
    ) -> tuple[dict[str, Any], UUID | None, datetime]:
        """Reserve the full bound and one transfer slot under the shared storage lock."""
        now = datetime.now(UTC)
        with self.store.pools.ordinary.begin() as connection:
            from mycelial.services.recovery_file_collection import require_file_collection_profile

            require_file_collection_profile(self.store, connection)
            self.artifacts._lock(connection)
            task, source = self._task(connection, binding, source_artifact)
            artifact = received_artifact_id(
                self.store.settings.instance_id, task["task_id"], source
            )
            prior = self._prior(connection, artifact, source)
            if prior is not None:
                require_storage_quota(
                    self.store, connection, uuid5(artifact, "received-artifact-reserve")
                )
                require_storage_quota(
                    self.store, connection, uuid5(prior["token"], "received-artifact-retry")
                )
                if prior["state"] == "available":
                    return self.artifacts._available(connection, artifact), None, now
                if prior["reserved_bytes"] or prior["state"] == "receiving":
                    raise ServiceFault("artifact_busy", 409)
            first = capture.plan if capture is not None else None
            if capture is not None and first is None:
                raise ServiceFault("journal_capture_pending")
            if first is not None:
                limit = min(limit, first.maximumBytes)
            delete_by, collected_at = self._lifetime(
                task, binding, prior, now, first=first.collectedAt if first is not None else None
            )
            if first is not None:
                seconds = int(
                    connection.execute(
                        text("SELECT input_seconds FROM control.retention_policy WHERE singleton")
                    ).scalar_one()
                )
                delete_by = min(
                    delete_by,
                    datetime.fromisoformat(first.effectiveDeleteBy),
                    datetime.fromisoformat(collected_at) + timedelta(seconds=seconds),
                )
            retention = self._retention(
                sender_retention,
                binding,
                collected_at,
                datetime.fromisoformat(first.effectiveDeleteBy) if first is not None else delete_by,
            )
            delete_by = min(delete_by, datetime.fromisoformat(sender_retention["deleteBy"]))
            if first is None:
                retention["deleteBy"] = stamp(delete_by)
            ends = min(
                delete_by,
                claim_ends,
                datetime.fromisoformat(binding["completeBy"]),
                now + timedelta(seconds=self.artifacts.limits.total_seconds),
            )
            if now >= ends:
                raise ServiceFault("authority_expired", 403)
            manifest, metadata = self._records(
                artifact,
                task,
                source,
                binding,
                retention,
                limit,
                prior,
                datetime.fromisoformat(first.collectedAt) if first is not None else now,
            )
            used = connection.execute(
                text("SELECT coalesce(sum(reserved_bytes),0) FROM control.artifacts")
            ).scalar_one()
            if used + limit > self.artifacts.limits.agent_bytes:
                raise ServiceFault("artifact_quota", 429)
            token = None
            if capture is not None:
                token, staging_due = capture.admit(connection, prior, metadata, limit, delete_by)
                ends = min(ends, staging_due)
            slot = self.artifacts._slot(connection, ends)
            self._write_reservation(
                connection,
                artifact,
                limit,
                binding,
                ends,
                delete_by,
                manifest,
                metadata,
                prior,
                token,
            )
            return self.artifacts._row(connection, artifact), slot, ends

    def _lifetime(
        self,
        task: dict[str, Any],
        binding: dict[str, Any],
        prior: dict[str, Any] | None,
        now: datetime,
        *,
        first: str | None = None,
    ) -> tuple[datetime, str]:
        """Bound the object by the task deadline, original retention and input class.

        A retry after a failed attempt keeps the first collection clock and can
        only shorten the earlier deadline; retries never restart retention.
        """
        collected_at = (
            prior["manifest"]["retention"]["collectedAt"]
            if prior is not None
            else first or stamp(now)
        )
        if first is not None and collected_at != first:
            raise ServiceFault("source_evidence_missing", 409)
        delete_by = content_expiry(
            self.store.settings,
            "input",
            datetime.fromisoformat(collected_at),
            min(
                datetime.fromisoformat(task["record"]["acceptedTerms"]["completeBy"]),
                datetime.fromisoformat(binding["deleteBy"]),
            ),
        )
        if prior is not None:
            delete_by = min(delete_by, prior["delete_by"])
        return delete_by, collected_at

    def _records(
        self,
        artifact: UUID,
        task: dict[str, Any],
        source: dict[str, Any],
        binding: dict[str, Any],
        retention: dict[str, Any],
        limit: int,
        prior: dict[str, Any] | None,
        now: datetime,
    ) -> tuple[dict[str, Any], dict[str, Any]]:
        """Build the provisional manifest and private origin metadata for one attempt."""
        local_ref = {
            "authorityAgentId": self.store.settings.instance_id,
            "artifactId": str(artifact),
            "sha256": binding["dataSha256"],
            "originalOwnerId": self.store.settings.owner_id,
        }
        retention["originRefs"].append(local_ref)
        if len(retention["originRefs"]) > 64:
            raise ServiceFault("payload_too_large", 413)
        validate_record("RetentionBinding", retention)
        manifest = {
            "artifactRef": {
                "ownerAgentId": self.store.settings.instance_id,
                "artifactId": str(artifact),
                "sha256": binding["dataSha256"],
            },
            "sizeBytes": limit,  # settled to the actual size at commit
            "contentSha256": binding["dataSha256"],
            "mediaType": source_media_type(task["input"], source),
            "context": binding["context"],
            "state": "receiving",
            "retention": retention,
            "createdAt": prior["manifest"]["createdAt"] if prior is not None else stamp(now),
            "revision": 1,
        }
        validate_record("ArtifactManifest", manifest)
        metadata: dict[str, Any] = {
            "originRef": local_ref,
            "retention": retention,
            "initialControlRetentionAllowed": False,
            "contentClass": "input",
            "received": {
                "taskId": str(task["task_id"]),
                "sourceRef": source,
                "senderAgentId": binding["senderAgentId"],
                "transferId": binding["transferId"],
                "actionId": binding["actionId"],
                "purpose": binding["purpose"],
            },
        }
        if (
            len(rfc8785.dumps(metadata)) > ORIGIN_METADATA_BYTES
            or len(rfc8785.dumps(manifest)) > _MANIFEST_BYTES
        ):
            raise ServiceFault("payload_too_large", 413)
        return manifest, metadata

    def _write_reservation(
        self,
        connection: Connection,
        artifact: UUID,
        limit: int,
        binding: dict[str, Any],
        ends: datetime,
        delete_by: datetime,
        manifest: dict[str, Any],
        metadata: dict[str, Any],
        prior: dict[str, Any] | None,
        token: UUID | None = None,
    ) -> None:
        """Insert, or reuse a failed attempt's row, charging every retained payload byte."""
        if token is None:
            token = uuid4() if prior is None else uuid5(prior["token"], "received-artifact-attempt")
        encoded_manifest = rfc8785.dumps(manifest).decode()
        encoded_metadata = rfc8785.dumps(metadata).decode()
        parameters = {
            "id": artifact,
            "token": token,
            "size": limit,
            "digest": binding["dataSha256"],
            # Placeholder until commit computes the final manifest binding.
            "binding": "0" * 64,
            "ends": ends,
            "delete_by": delete_by,
            "manifest": encoded_manifest,
            "metadata": encoded_metadata,
        }
        payload_bytes = len(encoded_manifest) + len(encoded_metadata)
        fingerprint = hashlib.sha256(rfc8785.dumps([binding, limit])).hexdigest()
        if prior is None:
            bind_quota_owner(connection, uuid5(artifact, "received-artifact-reserve"), fingerprint)
            charge(connection, _RESERVATION_CONTROL_BYTES, payload_bytes)
            connection.execute(
                text(
                    "INSERT INTO control.artifacts(artifact_id,token,size_bytes,content_sha256,"
                    "binding_sha256,state,due_by,delete_by,reserved_bytes) VALUES (:id,:token,"
                    ":size,:digest,:binding,'receiving',:ends,:delete_by,:size)"
                ),
                parameters,
            )
            connection.execute(
                text(
                    "INSERT INTO payload.artifacts(artifact_id,manifest,origin_metadata) VALUES "
                    "(:id,CAST(:manifest AS jsonb),CAST(:metadata AS jsonb))"
                ),
                parameters,
            )
            return
        # A failed earlier attempt left no file and no reservation. Its new
        # transfer identifiers may grow the private metadata; charge the growth.
        previous = len(rfc8785.dumps(prior["manifest"])) + len(
            rfc8785.dumps(prior["origin_metadata"])
        )
        if payload_bytes > previous:
            bind_quota_owner(connection, uuid5(token, "received-artifact-retry"), fingerprint)
            charge(connection, 0, payload_bytes - previous)
        connection.execute(
            text(
                "UPDATE control.artifacts SET token=:token,size_bytes=:size,"
                "state='receiving',due_by=:ends,delete_by=:delete_by,"
                "reserved_bytes=:size WHERE artifact_id=:id"
            ),
            parameters,
        )
        connection.execute(
            text(
                "UPDATE payload.artifacts SET manifest=CAST(:manifest AS jsonb),"
                "origin_metadata=CAST(:metadata AS jsonb) WHERE artifact_id=:id"
            ),
            parameters,
        )

    def _still_receiving(self, row: dict[str, Any], ends: datetime) -> None:
        """Refuse after the fixed deadline or once cleanup reclaimed this reservation."""
        if datetime.now(UTC) >= ends:
            raise ServiceFault("artifact_expired", 410)
        with self.store.pools.ordinary.begin() as connection:
            ArtifactStore._receiving(self.artifacts._row(connection, row["artifact_id"]), row)

    def _transfer_guard(
        self, row: dict[str, Any], started: float, last: float, ends: datetime
    ) -> None:
        """Stop at the total or idle transfer bound, then recheck deadline and reservation."""
        limits = self.artifacts.limits
        if (
            time.monotonic() - started >= limits.total_seconds
            or time.monotonic() - last >= limits.idle_seconds
        ):
            raise ServiceFault("artifact_expired", 410)
        self._still_receiving(row, ends)

    def _copy(
        self,
        stream: DisclosureStream,
        descriptor: int,
        row: dict[str, Any],
        limit: int,
        ends: datetime,
    ) -> int:
        """Write verified bytes; stop at the first byte beyond the bound or the digest."""
        chunk = min(self.artifacts.limits.chunk_bytes, CHUNK_BYTES)
        started = last = time.monotonic()
        received, digest = 0, hashlib.sha256()
        while True:
            self._transfer_guard(row, started, last, ends)
            data = stream.read(chunk)
            if type(data) is not bytes or len(data) > chunk:
                raise ServiceFault("invalid_artifact_chunk", 400)
            if not data:
                break
            received += len(data)
            if received > limit:
                raise ServiceFault("payload_too_large", 413)
            digest.update(data)
            view = memoryview(data)
            while view:
                written = os.write(descriptor, view)
                if written <= 0:
                    raise OSError("short_write")
                view = view[written:]
            last = time.monotonic()
        if not stream.complete or digest.hexdigest() != row["content_sha256"]:
            raise ServiceFault("artifact_digest_mismatch", 400)
        return received

    def _commit(
        self,
        binding: dict[str, Any],
        row: dict[str, Any],
        size: int,
        *,
        checked_at: float,
        ends: datetime,
        capture: ReceivedCollectionCapture | None = None,
    ) -> dict[str, Any]:
        """Publish the manifest, origin registration and actual quota in one transaction."""
        with self.store.pools.ordinary.begin() as connection:
            self.artifacts._lock(connection)
            current = self.artifacts._row(connection, row["artifact_id"])
            ArtifactStore._receiving(current, row)
            # A task cancelled, expired or revoked during transfer gets no input.
            selected = UUID(current["origin_metadata"]["received"]["sourceRef"]["artifactId"])
            self._task(connection, binding, selected)
            if time.monotonic() - checked_at >= 5 or datetime.now(UTC) >= ends:
                raise ServiceFault("authority_expired", 403)
            manifest: dict[str, Any] = dict(current["manifest"], sizeBytes=size)
            immutable: dict[str, Any] = dict(manifest)
            manifest.update(state="available", availableAt=stamp(datetime.now(UTC)))
            validate_record("ArtifactManifest", manifest)
            metadata = current["origin_metadata"]
            encoded = rfc8785.dumps(metadata)
            final_binding = hashlib.sha256(rfc8785.dumps([immutable, False])).hexdigest()
            bind_quota_owner(
                connection, uuid5(row["artifact_id"], "received-artifact-complete"), final_binding
            )
            charge(connection, _ORIGIN_CONTROL_BYTES, len(encoded))
            if capture is not None:
                capture.complete(connection, current, size, manifest, final_binding)
            connection.execute(
                text(
                    "UPDATE control.artifacts SET size_bytes=:size,reserved_bytes=:size,"
                    "binding_sha256=:binding,state='available' WHERE artifact_id=:id"
                ),
                {
                    "id": row["artifact_id"],
                    "size": size,
                    "binding": final_binding,
                },
            )
            connection.execute(
                text(
                    "UPDATE payload.artifacts SET manifest=CAST(:manifest AS jsonb) "
                    "WHERE artifact_id=:id"
                ),
                {"id": row["artifact_id"], "manifest": rfc8785.dumps(manifest).decode()},
            )
            connection.execute(
                text(
                    "INSERT INTO control.origin_contents(artifact_id,content_sha256,"
                    "metadata_sha256,revision,control_retention_allowed) "
                    "VALUES (:id,:digest,:metadata,1,false)"
                ),
                {
                    "id": row["artifact_id"],
                    "digest": row["content_sha256"],
                    "metadata": hashlib.sha256(encoded).hexdigest(),
                },
            )
            connection.execute(
                text(
                    "INSERT INTO payload.origin_contents(artifact_id,metadata,data) "
                    "VALUES (:id,CAST(:metadata AS jsonb),NULL)"
                ),
                {"id": row["artifact_id"], "metadata": encoded.decode()},
            )
            final = (
                self.artifacts._row(connection, row["artifact_id"])
                if capture is not None
                else self.artifacts._available(connection, row["artifact_id"])
            )
            return self._receipt(final)

    @staticmethod
    def _receipt(row: dict[str, Any]) -> dict[str, Any]:
        """Acknowledge durable input only; this is neither acceptance nor execution."""
        manifest, received = row["manifest"], row["origin_metadata"]["received"]
        return {
            "state": "committed",
            "artifactRef": manifest["artifactRef"],
            "sourceRef": received["sourceRef"],
            "taskRef": manifest["context"]["taskRef"],
            "transferId": received["transferId"],
            "sizeBytes": manifest["sizeBytes"],
            "deleteBy": stamp(row["delete_by"]),
            "receivedAt": manifest["availableAt"],
        }

    # -- worker input resolution (ticket 55) ---------------------------------------

    @staticmethod
    def task_sources(task: dict[str, Any]) -> tuple[dict[str, Any], ...]:
        """Return the requester-owned, digest-pinned references the task input names.

        Once a ``ReceivedArtifacts`` store is installed, each of these is a
        required received input: the task cannot launch until it is committed.
        """
        if task["input"] is None:
            return ()
        sources: dict[bytes, dict[str, Any]] = {}
        for reference in _artifact_refs(task["input"]):
            if reference["ownerAgentId"] == str(task["requester_id"]):
                source = {key: reference[key] for key in ("ownerAgentId", "artifactId", "sha256")}
                sources[rfc8785.dumps(source)] = source
        if len(sources) > _WORKER_INPUTS:
            raise ServiceFault("invalid_input_references", 400)
        return tuple(sources.values())

    def bound_input(
        self, connection: Connection, task: dict[str, Any], source: dict[str, Any]
    ) -> ReceivedInput:
        """Resolve one task source to its committed, unexpired received object.

        A source not yet delivered is ``received_input_missing`` (the task keeps
        waiting). Any mismatch between the stored object and the task is
        refused. Live task authority is checked by the caller's dispatch
        transaction and again on every copied chunk (``open_for_task``).
        """
        artifact = received_artifact_id(self.store.settings.instance_id, task["task_id"], source)
        present = connection.execute(
            text("SELECT state FROM control.artifacts WHERE artifact_id=:id"), {"id": artifact}
        ).scalar_one_or_none()
        if present != "available":
            raise ServiceFault("received_input_missing", 409)
        row = self.artifacts._available(connection, artifact)
        received = row["origin_metadata"].get("received")
        if (
            received is None
            or received["taskId"] != str(task["task_id"])
            or received["sourceRef"] != source
            or row["content_sha256"] != source["sha256"]
        ):
            raise ServiceFault("input_reference_mismatch", 403)
        return ReceivedInput(
            reference=dict(row["manifest"]["artifactRef"]),
            source=dict(source),
            size=int(row["size_bytes"]),
            delete_by=row["delete_by"],
        )

    # -- task-bound read ---------------------------------------------------------

    def open_for_task(
        self, task: UUID, source: dict[str, Any], guard: Callable[[], None]
    ) -> ArtifactReader:
        """Open the received copy of ``source`` for the bound task only.

        ``guard`` is the caller's installed job authority (ticket 55). Each read
        also rechecks the task binding and the object's availability.
        """
        if type(task) is not UUID:
            raise ServiceFault("invalid_request", 400)
        validate_record("ArtifactRef", source)
        artifact = received_artifact_id(self.store.settings.instance_id, task, source)

        def bound() -> None:
            guard()
            with self.store.pools.ordinary.begin() as connection:
                row = self.artifacts._available(connection, artifact)
                received = row["origin_metadata"].get("received")
                if (
                    received is None
                    or received["taskId"] != str(task)
                    or received["sourceRef"] != source
                ):
                    raise ServiceFault("not_found", 404)
                record = (
                    connection.execute(
                        text(
                            "SELECT t.*,p.input FROM control.work_tasks t LEFT JOIN "
                            "payload.work_tasks p USING(task_id) WHERE task_id=:task"
                        ),
                        {"task": task},
                    )
                    .mappings()
                    .one_or_none()
                )
                if record is None or record["record"].get("lifecycle") != "open":
                    raise ServiceFault("not_found", 404)
                self.task_authority(connection, dict(record))

        try:
            return self.artifacts.open_disclosure(artifact, bound)
        except SQLAlchemyError:
            raise ServiceFault("artifact_storage_unavailable") from None


def source_media_type(task_input: Any, source: dict[str, Any]) -> str:
    """Use the media type the accepted input declared for this reference, else opaque."""
    for reference in _artifact_refs(task_input):
        if all(reference[key] == source[key] for key in source) and "mediaType" in reference:
            return str(reference["mediaType"])
    return "application/octet-stream"
