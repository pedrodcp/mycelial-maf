"""Carry disclosed task-input and bounded result bytes over the peer artifact routes.

Implements ``declareArtifactPeer``, ``uploadArtifactPeer``, ``readArtifactPeer`` and
``downloadArtifactPeer`` (scope ``peer:artifact:transfer``). The route layer adds nothing
to trust: binding, original-authority, quota, length and digest checks stay in the
installed ``ReceivedArtifacts`` or ``ReceivedResults`` receiver. This module only

- matches a declaration to the sender's already stored ``DisclosureOffer``;
- holds that declaration briefly in memory (it is not a commitment);
- lets a sender read back only its own received task input, while the task is open;
- bridges the HTTP request body into a bounded blocking stream, with an idle
  deadline and a small dedicated pool of concurrent transfers.

Errors are fixed reason codes. No content, path or peer-supplied text is echoed.
"""

from __future__ import annotations

import queue
import threading
import time
from collections.abc import Callable
from dataclasses import dataclass
from datetime import UTC, datetime
from typing import Any
from uuid import UUID

import rfc8785
from sqlalchemy import Connection, text
from sqlalchemy.exc import SQLAlchemyError

from mycelial.identity.models import AuthenticatedIdentity
from mycelial.services.artifacts import ArtifactReader, FileDownload, stamp
from mycelial.services.contracts import validate_record
from mycelial.services.disclosure_broker import CHUNK_BYTES, DisclosureOffer
from mycelial.services.history_retention import require_history
from mycelial.services.peer_access import require_peer
from mycelial.services.received_artifacts import ReceivedArtifacts, received_artifact_id
from mycelial.services.received_results import MAX_RESULT_BYTES, ReceivedResults
from mycelial.services.recovery_records import require_record
from mycelial.services.settings import ServiceFault
from mycelial.services.wire import decode_body

SCOPE = "peer:artifact:transfer"
DECLARATION_BYTES = 65536
DECLARATION_SECONDS = 120
IDLE_SECONDS = 30
DEFAULT_CONCURRENCY = 2
MAX_DECLARATIONS = 256


@dataclass(frozen=True)
class _Declaration:
    """One authenticated sender's intended transfer, matched to its stored offer."""

    sender: UUID
    offer: DisclosureOffer
    declaration: dict[str, Any]
    expires: float


class BodyStream:
    """Present request-body chunks to ``ReceivedArtifacts`` as a bounded disclosure stream.

    The HTTP side ``feed``s chunks; the receiving thread ``read``s them. A gap
    longer than the idle deadline fails the transfer. ``complete`` reports only
    that every declared byte arrived; the receiver still checks the digest.
    """

    def __init__(
        self,
        size: int,
        retention: dict[str, Any],
        idle_seconds: float,
        *,
        receiver_seconds: float | None = None,
    ) -> None:
        """Expect exactly the declared bytes, each chunk within the idle deadline.

        ``receiver_seconds`` lets a receiver that works before it reads take longer.
        """
        self._receiver = idle_seconds if receiver_seconds is None else receiver_seconds
        self.size, self.position = size, 0
        self._retention = rfc8785.dumps(retention)
        self._idle = idle_seconds
        self._chunks: queue.Queue[bytes | None] = queue.Queue(maxsize=8)
        self._buffer = b""
        self._ended = False
        self.closed = threading.Event()

    @property
    def retention(self) -> dict[str, Any]:
        """The sender's retention binding from its declaration, as a fresh copy."""
        import json

        value: dict[str, Any] = json.loads(self._retention)
        return value

    @property
    def complete(self) -> bool:
        """Report that the declared length arrived and the body ended."""
        return self._ended and not self._buffer and self.position == self.size

    def feed(self, chunk: bytes | None) -> None:
        """Queue one body chunk (``None`` ends the body); waits at most the receiver's time."""
        ends = time.monotonic() + self._receiver
        while not self.closed.is_set():
            try:
                self._chunks.put(chunk, timeout=max(0, min(1, ends - time.monotonic())))
                return
            except queue.Full:
                if time.monotonic() >= ends:
                    raise ServiceFault("transfer_idle", 408) from None
        raise ServiceFault("transfer_closed", 409)

    def read(self, size: int = CHUNK_BYTES) -> bytes:
        """Return at most ``size`` bytes, or ``b""`` at the end of the body."""
        if type(size) is not int or not 1 <= size <= CHUNK_BYTES:
            raise ServiceFault("invalid_request", 400)
        while not self._buffer and not self._ended:
            try:
                chunk = self._chunks.get(timeout=self._idle)
            except queue.Empty:
                raise ServiceFault("transfer_idle", 408) from None
            if chunk is None:
                self._ended = True
            else:
                self._buffer = chunk
        data, self._buffer = self._buffer[:size], self._buffer[size:]
        self.position += len(data)
        return data

    def close(self) -> None:
        """Stop accepting chunks; the receiving side has finished or failed."""
        self.closed.set()

    def abort(self) -> None:
        """End the body early (client disconnect or refused chunk); never blocks."""
        self.closed.set()
        try:
            self._chunks.put_nowait(None)
        except queue.Full:
            # The reader is behind; it ends at the idle deadline instead.
            pass


class ReceivedUpload:
    """One admitted transfer: the HTTP side feeds chunks, ``run`` commits in a worker thread."""

    def __init__(
        self, transfers: ReceivedTransfers, declared: _Declaration, stream: BodyStream
    ) -> None:
        """Hold one admitted declaration and its body stream until ``run`` finishes."""
        self._transfers, self._declared, self.stream = transfers, declared, stream
        self._started = threading.Event()

    def run(self) -> dict[str, Any]:
        """Commit through ``ReceivedArtifacts.receive`` and return the available manifest."""
        self._started.set()
        try:
            declaration = self._declared.declaration
            if self._declared.offer.binding["purpose"] == "task.result":
                results = self._transfers.results
                if results is None:
                    raise ServiceFault("artifact_transfer_unavailable")
                return results.receive(
                    self._declared.offer,
                    self.stream,
                    max_bytes=declaration["sizeBytes"],
                    source_artifact=UUID(declaration["artifactId"]),
                )
            self._transfers.received.receive(
                self._declared.offer,
                self.stream,
                max_bytes=declaration["sizeBytes"],
                source_artifact=UUID(declaration["artifactId"]),
            )
            manifest = self._transfers.manifest(self._declared)
            # A repeated upload is not stored again. Take its bytes from the connection,
            # or the sender can lose this answer.
            while not self.stream.closed.is_set() and self.stream.read():
                pass
            return manifest
        finally:
            self.stream.close()
            self._transfers.release(self._declared)

    def discard_unstarted(self) -> None:
        """Release a rejected executor dispatch after its admission coroutine ends.

        Once run started, only its own finally may release the permit. A failed
        HTTP request never releases capacity still occupied by a running worker.
        """
        if not self._started.is_set():
            self.stream.abort()
            self._transfers.release(self._declared)


class ReceivedTransfers:
    """Admit bounded peer uploads into installed task-input and result receivers."""

    def __init__(
        self,
        received: ReceivedArtifacts,
        *,
        results: ReceivedResults | None = None,
        concurrency: int = DEFAULT_CONCURRENCY,
        idle_seconds: float = IDLE_SECONDS,
    ) -> None:
        """Bind the installed received-artifact store and a fixed transfer pool."""
        if type(concurrency) is not int or not 1 <= concurrency <= 16:
            raise ValueError("invalid_transfer_concurrency")
        self.received, self.store = received, received.store
        self.results = results
        self._slots = threading.BoundedSemaphore(concurrency)
        # One place only: slow peers can't hold every stream place of this agent.
        self._download = threading.BoundedSemaphore(1)
        self._idle = idle_seconds
        self._lock = threading.Lock()
        self._declarations: dict[tuple[UUID, str], _Declaration] = {}
        self._active: set[tuple[UUID, str]] = set()

    # -- declaration ---------------------------------------------------------------

    def declare(self, identity: AuthenticatedIdentity, content: bytes) -> dict[str, Any]:
        """Match a declaration to the sender's stored offer; return a reserved manifest."""
        if len(content) > DECLARATION_BYTES:
            raise ServiceFault("payload_too_large", 413)
        declaration = decode_body(content)
        validate_record("ArtifactDeclaration", declaration)
        validate_record("RetentionBinding", declaration["retention"])
        context = declaration["context"]
        instance = self.store.settings.instance_id
        if context["kind"] != "task":
            raise ServiceFault("received_input_unbound", 403)
        try:
            with self.store.pools.ordinary.begin() as connection:
                sender = require_peer(self.store, connection, identity, SCOPE)
                rows = (
                    connection.execute(
                        text(
                            "SELECT c.receipt_id,c.received_at,c.history_delete_by,"
                            "p.offer,c.expires_at "
                            "FROM control.disclosure_offers c "
                            "JOIN payload.disclosure_offers p USING(receipt_id) "
                            "WHERE c.sender_id=:sender AND c.expires_at>clock_timestamp() "
                            "AND p.offer->'binding'->>'dataSha256'=:digest "
                            "AND p.offer->'binding'->>'recipientAgentId'=:recipient "
                            "ORDER BY c.received_at DESC LIMIT 16"
                        ),
                        {
                            "sender": sender,
                            "digest": declaration["contentSha256"],
                            "recipient": instance,
                        },
                    )
                    .mappings()
                    .all()
                )
        except SQLAlchemyError:
            raise ServiceFault("storage_unavailable") from None
        offers = [row["offer"] for row in rows if row["offer"]["binding"]["context"] == context]
        # Broker transports bind the declaration command to the exact action.
        # A fresh action after an interrupted/revoked transfer must not become
        # ambiguous merely because an earlier offer is still retained. Legacy
        # callers may omit that binding only while there is one unique offer.
        exact = [
            offer for offer in offers if offer["binding"]["actionId"] == declaration["commandId"]
        ]
        if exact:
            offers = exact
        if len(offers) != 1:
            # No or ambiguous offer: the sender must first submit exactly one offer.
            raise ServiceFault("disclosure_offer_required", 409)
        stored = offers[0]
        retained = next(row for row in rows if row["offer"] == stored)
        with self.store.pools.ordinary.begin() as connection:
            require_peer(self.store, connection, identity, SCOPE)
            require_history(
                connection,
                retained["received_at"],
                pinned=retained["history_delete_by"],
                local_seconds=self.store.settings.history_retention_seconds,
                until=retained["expires_at"],
            )
            require_record(self.store, connection, "disclosure_offer", str(retained["receipt_id"]))
        offer = DisclosureOffer(
            rfc8785.dumps(stored["binding"]), rfc8785.dumps(stored["decisions"])
        )
        if context["taskRef"]["agentId"] != instance:
            if self.results is None or stored["binding"]["purpose"] != "task.result":
                raise ServiceFault("received_result_unbound", 403)
            if declaration["sizeBytes"] > MAX_RESULT_BYTES:
                raise ServiceFault("payload_too_large", 413)
            if declaration["mediaType"] != "application/json":
                raise ServiceFault("invalid_request", 400)
            self.results.check(offer, UUID(declaration["artifactId"]))
        elif stored["binding"]["purpose"] == "task.result":
            raise ServiceFault("received_result_unbound", 403)
        declared = _Declaration(sender, offer, declaration, time.monotonic() + DECLARATION_SECONDS)
        key = (sender, declaration["artifactId"])
        with self._lock:
            self._expire()
            if key in self._active:
                raise ServiceFault("artifact_busy", 409)
            if key not in self._declarations and len(self._declarations) >= MAX_DECLARATIONS:
                raise ServiceFault("busy", 429)
            self._declarations[key] = declared
        manifest = self._view(declaration, sender, "reserved")
        validate_record("ArtifactManifest", manifest)
        return manifest

    def _expire(self) -> None:
        now = time.monotonic()
        for key in [key for key, value in self._declarations.items() if value.expires <= now]:
            del self._declarations[key]

    @staticmethod
    def _view(declaration: dict[str, Any], sender: UUID, state: str) -> dict[str, Any]:
        """Describe the declared transfer without claiming custody of any byte."""
        return {
            "artifactRef": {
                "ownerAgentId": str(sender),
                "artifactId": declaration["artifactId"],
                "sha256": declaration["contentSha256"],
                "mediaType": declaration["mediaType"],
            },
            "sizeBytes": declaration["sizeBytes"],
            "contentSha256": declaration["contentSha256"],
            "mediaType": declaration["mediaType"],
            "context": declaration["context"],
            "state": state,
            "retention": declaration["retention"],
            "createdAt": stamp(datetime.now(UTC)),
            "revision": 1,
        }

    # -- upload --------------------------------------------------------------------

    def begin(
        self, identity: AuthenticatedIdentity, artifact_id: UUID, content_length: int | None
    ) -> ReceivedUpload:
        """Admit one upload for a live declaration, or refuse before reading any byte."""
        try:
            with self.store.pools.ordinary.begin() as connection:
                sender = require_peer(self.store, connection, identity, SCOPE)
        except SQLAlchemyError:
            raise ServiceFault("storage_unavailable") from None
        key = (sender, str(artifact_id))
        with self._lock:
            self._expire()
            declared = self._declarations.get(key)
            if declared is None:
                raise ServiceFault("artifact_declaration_required", 409)
            size = declared.declaration["sizeBytes"]
            if content_length is not None and content_length > size:
                raise ServiceFault("payload_too_large", 413)
            if content_length is not None and content_length != size:
                raise ServiceFault("invalid_request", 400)
            if key in self._active:
                raise ServiceFault("artifact_busy", 409)
            if not self._slots.acquire(blocking=False):
                raise ServiceFault("busy", 429)
            self._active.add(key)
        stream = BodyStream(size, declared.declaration["retention"], self._idle)
        return ReceivedUpload(self, declared, stream)

    def release(self, declared: _Declaration) -> None:
        """Free the transfer slot; a committed declaration is no longer needed."""
        with self._lock:
            key = (declared.sender, declared.declaration["artifactId"])
            if key in self._active:
                self._active.discard(key)
                self._slots.release()

    def manifest(self, declared: _Declaration) -> dict[str, Any]:
        """Return the committed received object's manifest (``available``)."""
        binding = declared.offer.binding
        task = UUID(binding["context"]["taskRef"]["taskId"])
        source = {
            "ownerAgentId": str(declared.sender),
            "artifactId": declared.declaration["artifactId"],
            "sha256": declared.declaration["contentSha256"],
        }
        local = received_artifact_id(self.store.settings.instance_id, task, source)
        try:
            with self.store.pools.ordinary.begin() as connection:
                row = self.received.artifacts._available(connection, local)
        except SQLAlchemyError:
            raise ServiceFault("storage_unavailable") from None
        manifest = dict(row["manifest"])
        validate_record("ArtifactManifest", manifest)
        with self._lock:
            self._declarations.pop((declared.sender, declared.declaration["artifactId"]), None)
        return manifest

    # -- read back -------------------------------------------------------------------

    def _sent(
        self, connection: Connection, identity: AuthenticatedIdentity, artifact: UUID
    ) -> tuple[dict[str, Any], UUID, dict[str, Any]]:
        """Find one received object that this caller sent, for a task that is still open.

        Every other object, also one of another sender or of the owner, is ``not_found``.
        """
        sender = require_peer(self.store, connection, identity, SCOPE)
        # Find the sender first. Until then each fault of this object is the same answer,
        # so nobody else learns that the object exists or which state it has.
        try:
            stored = self.received.artifacts._row(connection, artifact)
        except ServiceFault:
            raise ServiceFault("not_found", 404) from None
        received = stored["origin_metadata"].get("received")
        if received is None or received["senderAgentId"] != str(sender):
            raise ServiceFault("not_found", 404)
        row = self.received.artifacts._available(connection, artifact)
        task = (
            connection.execute(
                text(
                    "SELECT t.*,p.input FROM control.work_tasks t LEFT JOIN "
                    "payload.work_tasks p USING(task_id) WHERE task_id=:task"
                ),
                {"task": UUID(received["taskId"])},
            )
            .mappings()
            .one_or_none()
        )
        if (
            task is None
            or str(task["requester_id"]) != str(sender)
            or task["record"].get("lifecycle") != "open"
        ):
            raise ServiceFault("not_found", 404)
        self.received.task_authority(connection, dict(task))
        return row, UUID(received["taskId"]), dict(received["sourceRef"])

    def sent_manifest(self, identity: AuthenticatedIdentity, artifact: UUID) -> dict[str, Any]:
        """Show the sender that its input is stored; this is byte custody only."""
        try:
            with self.store.pools.ordinary.begin() as connection:
                row, _, _ = self._sent(connection, identity, artifact)
        except SQLAlchemyError:
            raise ServiceFault("storage_unavailable") from None
        manifest = dict(row["manifest"])
        validate_record("ArtifactManifest", manifest)
        return manifest

    def sent_content(self, identity: AuthenticatedIdentity, artifact: UUID) -> PeerDownload:
        """Give the bytes back only to their sender, and only when no other owner is involved.

        A file that also comes from another agent needs a new disclosure decision of that
        agent for each new recipient. This route has no such decision, so it refuses.
        """

        def allowed() -> tuple[UUID, dict[str, Any]]:
            try:
                with self.store.pools.ordinary.begin() as connection:
                    row, task, source = self._sent(connection, identity, artifact)
            except SQLAlchemyError:
                raise ServiceFault("storage_unavailable") from None
            local = str(artifact)
            others = [
                origin
                for origin in row["manifest"]["retention"]["originRefs"]
                if origin["artifactId"] != local
            ]
            if not others or any(
                origin["authorityAgentId"] != source["ownerAgentId"] for origin in others
            ):
                raise ServiceFault("disclosure_required", 403)
            return task, source

        def guard() -> None:
            allowed()

        # Only a real sender can learn that the one download place is in use.
        task, source = allowed()
        if not self._download.acquire(blocking=False):
            raise ServiceFault("busy", 429)
        try:
            return PeerDownload(
                self.received.open_for_task(task, source, guard),
                self._download.release,
            )
        except BaseException:
            self._download.release()
            raise


class PeerDownload(FileDownload):
    """Also free the one peer download place, exactly one time."""

    def __init__(self, reader: ArtifactReader, release: Callable[[], None]) -> None:
        """Own the place only after the first checked chunk is ready."""
        super().__init__(reader)
        self._free: Callable[[], None] | None = release

    def close(self) -> None:
        """Free the place after the reader is closed."""
        try:
            super().close()
        finally:
            with self._lock:
                free, self._free = self._free, None
            if free is not None:
                free()
