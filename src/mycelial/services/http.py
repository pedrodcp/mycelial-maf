"""Bound TLS management ingress, independent control capacity and safe API errors."""

from __future__ import annotations

import asyncio
import ipaddress
import json
import os
import re
import stat
import threading
import time
from collections import OrderedDict, deque
from collections.abc import Callable
from concurrent.futures import ThreadPoolExecutor
from typing import Any, Literal
from urllib.parse import urlsplit
from uuid import UUID

from fastapi import FastAPI, Request
from fastapi.responses import JSONResponse, Response
from starlette.exceptions import HTTPException
from starlette.types import ASGIApp, Message, Receive, Scope, Send

from mycelial.services.allocations import AllocationStore
from mycelial.services.approvals import ApprovalStore
from mycelial.services.artifact_volume import ArtifactLimits
from mycelial.services.artifacts import FileDownload
from mycelial.services.authority import AuthorityStore
from mycelial.services.configuration_claims import ConfigurationClaimStore
from mycelial.services.delivery import DeliveryStore
from mycelial.services.disclosure_offers import DisclosureInbox
from mycelial.services.disclosures import DisclosureStore
from mycelial.services.goal_work import GoalWorkStore
from mycelial.services.goals import GoalStore
from mycelial.services.knowledge import KnowledgeReader
from mycelial.services.network import NetworkStore
from mycelial.services.owner_transfer import OwnerTransfers, OwnerUpload
from mycelial.services.pagination import PageQuery
from mycelial.services.performance import PerformanceStore
from mycelial.services.policy import PolicyStore
from mycelial.services.received_transfer import ReceivedTransfers, ReceivedUpload
from mycelial.services.retention import RetentionStore
from mycelial.services.runtime import ServiceRuntime
from mycelial.services.settings import ServiceFault
from mycelial.services.validation import ValidationStore
from mycelial.services.wire import capability_path_parts, definition_path_parts, error_body
from mycelial.services.work import WorkStore
from mycelial.services.workers import WorkerStore

# Streaming peer task-input uploads (ticket 58) may carry one whole artifact object.
MAX_UPLOAD_BYTES = ArtifactLimits().object_bytes
MAX_UPLOAD_SECONDS = ArtifactLimits().total_seconds
# The listener closes each connection after 10 seconds. An admitted transfer asks for more.
TRANSFER_EXTENSION = "mycelial.transfer"


def begin_transfer(scope: Scope) -> None:
    """Call only after the sign-in and the admission of one bounded transfer."""
    extend = scope.get("extensions", {}).get(TRANSFER_EXTENSION)
    if extend is not None:
        extend()


class RateGate:
    """Bound identity buckets; the event loop owns all state updates."""

    def __init__(self, rate: int, burst: int, capacity: int = 4096) -> None:
        """Deny new identities when full rather than evicting live denial state."""
        self.rate, self.burst, self.capacity = rate, burst, capacity
        self._buckets: OrderedDict[str, tuple[float, float]] = OrderedDict()

    def allow(self, identity: str, *, reserve: int = 0) -> bool:
        """Reserve one attempt until its authenticated status is known."""
        now = time.monotonic()
        while self._buckets:
            oldest, (_, observed) = next(iter(self._buckets.items()))
            if now - observed < 60:
                break
            del self._buckets[oldest]
        if identity not in self._buckets and len(self._buckets) >= self.capacity:
            return False
        tokens, observed = self._buckets.get(identity, (float(self.burst), now))
        tokens = min(float(self.burst), tokens + (now - observed) * self.rate)
        allowed = tokens >= 1 + reserve
        self._buckets[identity] = (tokens - 1 if allowed else tokens, now)
        self._buckets.move_to_end(identity)
        return allowed

    def refund(self, identity: str) -> None:
        """Release the unauthenticated-attempt charge only after real authentication."""
        if identity in self._buckets:
            tokens, observed = self._buckets[identity]
            self._buckets[identity] = (min(float(self.burst), tokens + 1), observed)


class IngressCapacity:
    """Share process-wide rates and bounded executor admission across both listeners."""

    def __init__(self, *, log_descriptor: int | None = None) -> None:
        """Retain execution permits until actual thread completion, even after cancellation."""
        self.workers = ThreadPoolExecutor(max_workers=8, thread_name_prefix="service-control")
        self.permits = threading.BoundedSemaphore(8)
        self.ordinary_workers = ThreadPoolExecutor(
            max_workers=8, thread_name_prefix="service-ordinary"
        )
        self.ordinary_permits = threading.BoundedSemaphore(8)
        self.large_ordinary_bodies = threading.BoundedSemaphore(8)
        self.large_control_bodies = threading.BoundedSemaphore(8)
        self.source = RateGate(5, 10)
        self.principal = RateGate(20, 40)
        self.aggregate = RateGate(200, 400, 1)
        self.fault_log: deque[dict[str, object]] = deque(maxlen=128)
        self.closed = False
        self.log_descriptor: int | None = None
        self.log_rate = RateGate(1, 10, 1)
        if log_descriptor is not None:
            info = os.fstat(log_descriptor)
            if (
                stat.S_ISFIFO(info.st_mode)
                or stat.S_ISSOCK(info.st_mode)
                or stat.S_ISCHR(info.st_mode)
            ):
                os.set_blocking(log_descriptor, False)
                self.log_descriptor = log_descriptor

    def fault(self, code: str, status: int) -> dict[str, str]:
        """Correlate bounded safe faults; never block control work on a log collector."""
        body = error_body(code)
        record: dict[str, object] = {
            "requestId": body["requestId"],
            "code": body["code"],
            "status": status,
        }
        self.fault_log.append(record)
        if self.log_descriptor is not None and self.log_rate.allow("fault"):
            try:
                os.write(
                    self.log_descriptor, (json.dumps(record, separators=(",", ":")) + "\n").encode()
                )
            except OSError:
                # The bounded in-memory record remains available when the external
                # collector is full/unavailable. Audit commands remain durable DB rows.
                pass
        return body

    async def run[T](self, function: Callable[..., T], *args: Any, control: bool = True) -> T:
        """Bound pending plus running work; timeouts never free a still-running permit."""
        permits = self.permits if control else self.ordinary_permits
        workers = self.workers if control else self.ordinary_workers
        if self.closed or not permits.acquire(blocking=False):
            raise ServiceFault("rate_limited", 429)
        try:
            future = workers.submit(function, *args)
        except RuntimeError:
            permits.release()
            raise ServiceFault("temporarily_unavailable") from None
        future.add_done_callback(lambda completed: permits.release())
        bridge = asyncio.wrap_future(future)
        # Observe abandoned failures without logging private exception data. Awaiting
        # callers still receive the same exception through the shielded future.
        bridge.add_done_callback(
            lambda completed: None if completed.cancelled() else completed.exception()
        )
        return await asyncio.shield(bridge)

    def close(self) -> None:
        """Join the finite set of submitted operations during shutdown."""
        if not self.closed:
            self.closed = True
            self.workers.shutdown(wait=True, cancel_futures=True)
            self.ordinary_workers.shutdown(wait=True, cancel_futures=True)


class BoundedIngress:
    """Apply bounds before routing, JSON parsing or identity processing."""

    def __init__(
        self,
        app: ASGIApp,
        runtime: ServiceRuntime,
        capacity: IngressCapacity,
        listener: Literal["public", "control"],
    ) -> None:
        """Keep listener admission separate while retaining process-wide rates."""
        self.app, self.runtime, self.capacity, self.listener = app, runtime, capacity, listener
        self.limit = (
            (4 if runtime.settings.kind == "agent" else 8)
            if listener == "control"
            else (28 if runtime.settings.kind == "agent" else 120)
        )
        self.active = 0

    def close(self) -> None:
        """Join bounded work and release issuer resources once for the shared runtime."""
        if not self.capacity.closed:
            self.capacity.close()
            self.runtime.close()

    async def __call__(self, scope: Scope, receive: Receive, send: Send) -> None:
        """Expose safe structured faults without backend exceptions or input reflections."""
        if scope["type"] != "http":
            await self.app(scope, receive, send)
            return
        admitted = source_reserved = False
        body_reservation: threading.BoundedSemaphore | None = None
        source = str((scope.get("client") or ("unknown", 0))[0])
        # Ordinary ingress cannot spend the last source/aggregate burst permits.
        # Both lanes still share the approved total rates and burst ceilings.
        source_reserve = 2 if self.listener == "public" else 0
        aggregate_reserve = 40 if self.listener == "public" else 0
        state: dict[str, Any] = {"ingress": self, "authenticated": False}
        try:
            if not self.capacity.aggregate.allow("service", reserve=aggregate_reserve):
                raise ServiceFault("rate_limited", 429)
            if not self.capacity.source.allow(source, reserve=source_reserve):
                raise ServiceFault("rate_limited", 429)
            source_reserved = True
            headers = scope.get("headers", [])
            if len(headers) > 100 or sum(len(k) + len(v) + 4 for k, v in headers) > 16384:
                raise ServiceFault("payload_too_large", 413)
            values: dict[bytes, bytes] = {}
            for key, value in headers:
                if key in values:
                    raise ServiceFault("invalid_request", 400)
                values[key] = value
            expected = (
                self.runtime.settings.control_origin
                if self.listener == "control"
                else self.runtime.settings.public_origin
            )
            host = values.get(b"host", b"")
            if not host.isascii() or host.decode("ascii") != urlsplit(expected).netloc:
                raise ServiceFault("invalid_request", 400)
            if (
                values.get(b"content-encoding", b"identity") != b"identity"
                or b"transfer-encoding" in values
            ):
                raise ServiceFault("invalid_request", 400)
            length_bytes = values.get(b"content-length", b"0")
            if not length_bytes.isdigit() or len(length_bytes) > 10:
                raise ServiceFault("invalid_request", 400)
            length = int(length_bytes)
            path = scope.get("path", "")
            # Peer task-input uploads (ticket 58) and owner file uploads stream up to the
            # artifact object bound instead of being buffered; every other body stays <= 1 MiB.
            artifact_upload = (
                self.runtime.settings.kind == "agent"
                and scope.get("method") == "PUT"
                and re.fullmatch(
                    ("/v1/agents/" if self.listener == "public" else "/v1/owner/agents/")
                    + rf"{re.escape(self.runtime.settings.instance_id)}/artifacts/"
                    r"[0-9a-f]{8}-[0-9a-f]{4}-4[0-9a-f]{3}-[89ab][0-9a-f]{3}-[0-9a-f]{12}/content",
                    path,
                )
                is not None
            )
            if artifact_upload:
                if b"content-length" not in values or length > MAX_UPLOAD_BYTES:
                    raise ServiceFault("payload_too_large", 413)
            elif length > 1048576:
                raise ServiceFault("payload_too_large", 413)
            raw_path = scope.get("raw_path", path.encode())
            if len(raw_path) > 2048:
                raise ServiceFault("invalid_request", 400)
            contract_path = (
                self.runtime.settings.kind == "network"
                and scope.get("method") == "GET"
                and b"/capabilities/" in raw_path
            )
            definition_path = (
                self.runtime.settings.kind == "agent"
                and scope.get("method") == "GET"
                and b"/definitions/" in raw_path
            )
            if definition_path:
                definition_path_parts(raw_path)
                state["external_path"] = raw_path.decode("ascii")
            elif contract_path:
                capability_path_parts(raw_path)
                state["external_path"] = raw_path.decode("ascii")
            elif not path.isascii() or raw_path != path.encode():
                raise ServiceFault("invalid_request", 400)
            query = scope.get("query_string", b"")
            directory_page = (
                scope.get("method") == "GET"
                and path.startswith("/v1/networks/")
                and path.endswith("/directory")
            )
            member_page = (
                scope.get("method") == "GET"
                and path.startswith("/v1/networks/")
                and path.endswith("/membership")
            )
            activation_page = (
                scope.get("method") == "GET"
                and path.startswith("/v1/owner/agents/")
                and path.endswith(
                    (
                        "/activations",
                        "/approvals",
                        "/goals",
                        "/children",
                        "/work",
                        "/observations",
                        "/performance",
                        "/validations",
                        "/deletions",
                        "/preview",
                        "/tasks",
                    )
                )
            )
            request_lookup = (
                scope.get("method") == "GET"
                and path.startswith("/v1/agents/")
                and "/requests/" in path
            )
            if request_lookup and query:
                match = re.fullmatch(
                    rb"requesterAgentId=([0-9a-f]{8}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{12})",
                    query,
                )
                if match is None:
                    raise ServiceFault("invalid_request", 400)
                requester = UUID(match[1].decode())
                if requester.version != 4 or str(requester).encode() != match[1]:
                    raise ServiceFault("invalid_request", 400)
                state["requester"] = requester
            if query and not (directory_page or member_page or activation_page or request_lookup):
                raise ServiceFault("invalid_request", 400)
            if directory_page or member_page or activation_page:
                state["page"] = PageQuery.parse(query, directory=directory_page)
            if scope.get("scheme") != "https":
                raise ServiceFault("invalid_request", 400)
            network_management = path.startswith("/v1/networks/") and path.endswith(
                ("/membership", "/membership/commands")
            )
            # Owner event publishers have no management authority. Their bodies,
            # sockets and authentication use ordinary capacity despite the owner path.
            owner_event = (
                path == f"/v1/owner/agents/{self.runtime.settings.instance_id}/events"
                and scope.get("method") == "POST"
            )
            membership_event = (
                path == f"/v1/agents/{self.runtime.settings.instance_id}/events"
                and scope.get("method") == "POST"
            )
            management = (
                membership_event
                or path
                in {
                    f"/v1/agents/{self.runtime.settings.instance_id}/configuration-claims",
                    f"/v1/agents/{self.runtime.settings.instance_id}/configuration-claims/retention",
                }
                or (path.startswith(("/v1/owner/", "/health/")) and not owner_event)
                or network_management
            )
            if not membership_event and management != (self.listener == "control"):
                raise ServiceFault("not_found", 404)
            if self.active >= self.limit:
                raise ServiceFault("rate_limited", 429)
            self.active += 1
            admitted = True
            if artifact_upload:
                scope["state"] = state
                streamed = 0

                async def counted_receive() -> Message:
                    # Pass chunks through unbuffered; never accept more than declared.
                    nonlocal streamed
                    message = await receive()
                    if message["type"] == "http.request":
                        streamed += len(message.get("body", b""))
                        if streamed > length:
                            raise ServiceFault("payload_too_large", 413)
                    return message

                await self.app(scope, counted_receive, send)
                return
            if length > 65536:
                body_budget = (
                    self.capacity.large_control_bodies
                    if self.listener == "control"
                    else self.capacity.large_ordinary_bodies
                )
                if not body_budget.acquire(blocking=False):
                    raise ServiceFault("rate_limited", 429)
                body_reservation = body_budget
            body = bytearray()
            async with asyncio.timeout(10) as limit:
                state["limit"] = limit
                while True:
                    message = await receive()
                    if message["type"] == "http.disconnect":
                        return
                    chunk = message.get("body", b"")
                    received_size = len(body) + len(chunk)
                    if received_size > 1048576:
                        raise ServiceFault("payload_too_large", 413)
                    if received_size > length:
                        raise ServiceFault("invalid_request", 400)
                    body.extend(chunk)
                    if not message.get("more_body", False):
                        break
                if len(body) != length or (scope.get("method") in {"GET", "HEAD"} and body):
                    raise ServiceFault("invalid_request", 400)
                scope["state"] = state

                async def bounded_receive() -> Message:
                    return {"type": "http.request", "body": bytes(body), "more_body": False}

                await self.app(scope, bounded_receive, send)
        except ServiceFault as error:
            await JSONResponse(
                self.capacity.fault(error.code, error.status), status_code=error.status
            )(scope, receive, send)
        except TimeoutError:
            await JSONResponse(self.capacity.fault("deadline_reached", 503), status_code=503)(
                scope, receive, send
            )
        except Exception:
            await JSONResponse(self.capacity.fault("internal_error", 500), status_code=500)(
                scope, receive, send
            )
        finally:
            if body_reservation is not None:
                body_reservation.release()
            if source_reserved and state["authenticated"]:
                self.capacity.source.refund(source)
            if admitted:
                self.active -= 1


async def receive_upload(
    request: Request, upload: ReceivedUpload | OwnerUpload, shared: IngressCapacity
) -> JSONResponse:
    """Feed one admitted body to its store within fixed time, and answer after the commit."""
    begin_transfer(request.scope)

    # The commit runs in a worker thread while this task feeds it the body,
    # so neither side ever holds the whole artifact in memory.
    async def commit() -> dict[str, Any]:
        try:
            return await shared.run(upload.run, control=False)
        finally:
            upload.discard_unstarted()

    async def feed() -> None:
        async for chunk in request.stream():
            if chunk:
                await asyncio.to_thread(upload.stream.feed, chunk)
        await asyncio.to_thread(upload.stream.feed, None)

    committed = asyncio.create_task(commit())
    # A disconnected caller can leave bounded cleanup in progress. Its
    # eventual exception is observed without logging private backend data.
    committed.add_done_callback(lambda done: None if done.cancelled() else done.exception())
    feeding = asyncio.create_task(feed())
    try:
        async with asyncio.timeout(MAX_UPLOAD_SECONDS):
            await asyncio.wait({feeding, committed}, return_when=asyncio.FIRST_COMPLETED)
            if feeding.done() and not committed.done():
                await feeding
            return JSONResponse(await asyncio.shield(committed), status_code=200)
    except TimeoutError:
        raise ServiceFault("transfer_expired", 408) from None
    finally:
        # Receiver completion (including its idle timeout) ends a silent
        # ASGI body read too. The commit task keeps its actual worker slot
        # until it stops; do not cancel it or free a running reservation.
        upload.stream.abort()
        feeding.cancel()
        await asyncio.gather(feeding, return_exceptions=True)


async def open_download(
    shared: IngressCapacity, function: Callable[..., FileDownload], *args: Any
) -> FileDownload:
    """Open one file in a worker thread; close it if the request ended before it was open."""
    lock = threading.Lock()
    opened: list[FileDownload] = []
    ended = False

    def run() -> FileDownload:
        download = function(*args)
        with lock:
            if not ended:
                opened.append(download)
                return download
        download.close()
        raise ServiceFault("transfer_closed", 409)

    try:
        return await shared.run(run, control=False)
    except asyncio.CancelledError:
        with lock:
            ended = True
        for download in opened:
            asyncio.get_running_loop().run_in_executor(None, download.close)
        raise


class FileResponse(Response):
    """Send one stored file in checked chunks; a late refusal ends the body early.

    The length is sent first, so a caller always sees that an ended body is incomplete.
    """

    def __init__(self, download: FileDownload) -> None:
        """Say nothing about the content: the declared media type is only a label."""
        super().__init__(
            media_type="application/octet-stream",
            headers={
                "Content-Length": str(download.size),
                "Content-Disposition": "attachment",
                "X-Content-Type-Options": "nosniff",
            },
        )
        self.download = download

    async def __call__(self, scope: Scope, receive: Receive, send: Send) -> None:
        """Hold the stream place for at most one fixed transfer time."""
        loop = asyncio.get_running_loop()
        try:
            # The checks and the first chunk had the short limit of every request. The
            # rest of the file has the longer transfer limit instead.
            limit = scope.get("state", {}).get("limit")
            if limit is not None:
                limit.reschedule(None)
            begin_transfer(scope)
            async with asyncio.timeout(MAX_UPLOAD_SECONDS):
                await send(
                    {"type": "http.response.start", "status": 200, "headers": self.raw_headers}
                )
                chunk, sent = self.download.first, 0
                while True:
                    sent += len(chunk)
                    more = sent < self.download.size
                    await send({"type": "http.response.body", "body": chunk, "more_body": more})
                    if not more:
                        return
                    chunk = await asyncio.to_thread(self.download.read)
        except ServiceFault, TimeoutError:
            return
        finally:
            # A cancelled response can leave one read in its thread; close waits for it there.
            loop.run_in_executor(None, self.download.close)


def create_app(
    runtime: ServiceRuntime,
    *,
    listener: Literal["public", "control"] = "control",
    capacity: IngressCapacity | None = None,
    network: NetworkStore | None = None,
    delivery: DeliveryStore | None = None,
    authority: AuthorityStore | None = None,
    policy: PolicyStore | None = None,
    approvals: ApprovalStore | None = None,
    goals: GoalStore | None = None,
    knowledge: KnowledgeReader | None = None,
    performance: PerformanceStore | None = None,
    validations: ValidationStore | None = None,
    retention: RetentionStore | None = None,
    allocations: AllocationStore | None = None,
    disclosures: DisclosureStore | None = None,
    configuration_claims: ConfigurationClaimStore | None = None,
    disclosure_inbox: DisclosureInbox | None = None,
    work: WorkStore | None = None,
    workers: WorkerStore | None = None,
    received_transfers: ReceivedTransfers | None = None,
    owner_transfers: OwnerTransfers | None = None,
) -> BoundedIngress:
    """Expose implemented management/health routes only on the reserved control listener."""
    app = FastAPI(docs_url=None, redoc_url=None, openapi_url=None)
    shared = capacity or IngressCapacity()

    def local(request: Request) -> bool:
        try:
            return (
                request.client is not None and ipaddress.ip_address(request.client.host).is_loopback
            )
        except ValueError:
            return False

    @app.get("/health/live")
    async def live(request: Request) -> JSONResponse:
        if not local(request):
            return JSONResponse(error_body("not_found"), status_code=404)
        return JSONResponse({"state": "live"})

    @app.get("/health/ready")
    async def ready(request: Request) -> JSONResponse:
        if not local(request):
            return JSONResponse(error_body("not_found"), status_code=404)
        try:
            await shared.run(runtime.check_ready)
        except ServiceFault:
            return JSONResponse({"state": "unavailable"}, status_code=503)
        return JSONResponse({"state": "ready"})

    @app.get("/v1/owner/agents/{agent_id}/diagnostics")
    async def diagnostics(request: Request, agent_id: str) -> JSONResponse:
        if runtime.settings.kind != "agent":
            raise ServiceFault("not_found", 404)
        try:
            if UUID(agent_id) != UUID(runtime.settings.instance_id):
                raise ServiceFault("not_found", 404)
        except ValueError:
            raise ServiceFault("not_found", 404) from None
        identity = await shared.run(
            runtime.authenticate,
            request.headers.get("authorization", ""),
            request.headers.get("dpop", ""),
            "GET",
            request.url.path,
            "owner:records:read",
        )
        request.scope["state"]["authenticated"] = True
        if not shared.principal.allow(str(identity.principal_id)):
            raise ServiceFault("rate_limited", 429)
        return JSONResponse(await shared.run(runtime.diagnostics))

    if runtime.settings.kind == "agent":

        async def owner_identity(
            request: Request,
            agent_id: str,
            manage_scope: str = "owner:policy:manage",
            *,
            read_scope: str = "owner:records:read",
        ) -> Any:
            if agent_id != runtime.settings.instance_id:
                raise ServiceFault("not_found", 404)
            identity = await shared.run(
                runtime.authenticate,
                request.headers.get("authorization", ""),
                request.headers.get("dpop", ""),
                request.method,
                request.scope["state"].get("external_path", request.url.path),
                read_scope if request.method == "GET" else manage_scope,
            )
            request.scope["state"]["authenticated"] = True
            if not shared.principal.allow(str(identity.principal_id)):
                raise ServiceFault("rate_limited", 429)
            return identity

        async def file_owner(request: Request, agent_id: str) -> tuple[Any, OwnerTransfers]:
            scope = "owner:artifact:manage"
            identity = await owner_identity(request, agent_id, scope, read_scope=scope)
            if owner_transfers is None:
                raise ServiceFault("artifact_transfer_unavailable")
            return identity, owner_transfers

        # File work uses the ordinary workers, so a slow file never holds owner control.
        @app.post("/v1/owner/agents/{agent_id}/artifacts")
        async def declare_owner_artifact(request: Request, agent_id: str) -> JSONResponse:
            identity, files = await file_owner(request, agent_id)
            return JSONResponse(
                await shared.run(files.declare, identity, await request.body(), control=False),
                status_code=201,
            )

        @app.put("/v1/owner/agents/{agent_id}/artifacts/{artifact_id}/content")
        async def upload_owner_artifact(
            request: Request, agent_id: str, artifact_id: str
        ) -> JSONResponse:
            identity, files = await file_owner(request, agent_id)
            length = request.headers.get("content-length", "")
            upload = await shared.run(
                files.begin,
                identity,
                approval_identifier(artifact_id),
                int(length) if length.isdigit() else None,
                control=False,
            )
            return await receive_upload(request, upload, shared)

        @app.get("/v1/owner/agents/{agent_id}/artifacts/{artifact_id}")
        async def read_owner_artifact(
            request: Request, agent_id: str, artifact_id: str
        ) -> JSONResponse:
            identity, files = await file_owner(request, agent_id)
            return JSONResponse(
                await shared.run(
                    files.manifest, identity, approval_identifier(artifact_id), control=False
                )
            )

        @app.get("/v1/owner/agents/{agent_id}/artifacts/{artifact_id}/content")
        async def download_owner_artifact(
            request: Request, agent_id: str, artifact_id: str
        ) -> Response:
            identity, files = await file_owner(request, agent_id)
            return FileResponse(
                await open_download(
                    shared, files.download, identity, approval_identifier(artifact_id)
                )
            )

        @app.get("/v1/owner/agents/{agent_id}/capacity")
        async def owner_capacity(request: Request, agent_id: str) -> JSONResponse:
            identity = await owner_identity(request, agent_id)
            if workers is None:
                raise ServiceFault("execution_boundary_unavailable")
            return JSONResponse(await shared.run(workers.scheduler.read, identity))

        @app.get("/v1/owner/agents/{agent_id}/tasks")
        async def list_owner_tasks(request: Request, agent_id: str) -> JSONResponse:
            identity = await owner_identity(request, agent_id)
            if workers is None:
                raise ServiceFault("execution_boundary_unavailable")
            return JSONResponse(
                await shared.run(workers.owner_page, identity, request.scope["state"]["page"])
            )

        @app.get("/v1/owner/agents/{agent_id}/tasks/{task_id}/recovery")
        async def owner_recovery(request: Request, agent_id: str, task_id: str) -> JSONResponse:
            from mycelial.services.recovery import ExecutionRecovery

            identity = await owner_identity(request, agent_id)
            if workers is None:
                raise ServiceFault("execution_boundary_unavailable")
            return JSONResponse(
                await shared.run(
                    ExecutionRecovery(workers).read, identity, approval_identifier(task_id)
                )
            )

        @app.get("/v1/owner/agents/{agent_id}/tasks/{task_id}/children")
        async def owner_children(request: Request, agent_id: str, task_id: str) -> JSONResponse:
            identity = await owner_identity(request, agent_id)
            if work is None:
                raise ServiceFault("work_authority_unavailable")
            return JSONResponse(
                await shared.run(
                    work.delegation.progress,
                    identity,
                    approval_identifier(task_id),
                    request.scope["state"]["page"],
                )
            )

        @app.get("/v1/owner/agents/{agent_id}/tasks/{task_id}/scheduling")
        async def owner_scheduling(request: Request, agent_id: str, task_id: str) -> JSONResponse:
            identity = await owner_identity(request, agent_id)
            if workers is None:
                raise ServiceFault("execution_boundary_unavailable")
            return JSONResponse(
                await shared.run(workers.scheduler.read, identity, approval_identifier(task_id))
            )

        @app.get("/v1/owner/agents/{agent_id}/tasks/{task_id}")
        async def owner_task(request: Request, agent_id: str, task_id: str) -> JSONResponse:
            identity = await owner_identity(request, agent_id)
            if workers is None:
                raise ServiceFault("execution_boundary_unavailable")
            return JSONResponse(
                await shared.run(workers.owner_read, identity, approval_identifier(task_id))
            )

        @app.post("/v1/owner/agents/{agent_id}/tasks/{task_id}/commands")
        async def cancel_owner_task(request: Request, agent_id: str, task_id: str) -> JSONResponse:
            identity = await owner_identity(request, agent_id, "owner:task:manage")
            if work is None:
                raise ServiceFault("work_authority_unavailable")
            return JSONResponse(
                await shared.run(
                    work.cancellation.command,
                    identity,
                    approval_identifier(task_id),
                    await request.body(),
                ),
                status_code=202,
            )

        @app.get("/v1/owner/agents/{agent_id}/tasks/{task_id}/result")
        async def owner_result(request: Request, agent_id: str, task_id: str) -> Response:
            identity = await owner_identity(request, agent_id)
            if workers is None:
                raise ServiceFault("execution_boundary_unavailable")
            content = await shared.run(
                lambda: workers.owner_read(identity, approval_identifier(task_id), result=True)
            )
            return Response(content=content, media_type="application/octet-stream")

        @app.post("/v1/owner/agents/{agent_id}/definitions")
        async def register_definition(request: Request, agent_id: str) -> JSONResponse:
            identity = await owner_identity(request, agent_id)
            if policy is None:
                raise ServiceFault("policy_unavailable")
            return JSONResponse(
                await shared.run(policy.register, identity, await request.body()), status_code=201
            )

        @app.get("/v1/owner/agents/{agent_id}/definitions/{selectors:path}")
        async def read_definition(request: Request, agent_id: str, selectors: str) -> JSONResponse:
            identity = await owner_identity(request, agent_id)
            if policy is None:
                raise ServiceFault("policy_unavailable")
            name, version, sha256 = definition_path_parts(request.scope["raw_path"])
            return JSONResponse(
                await shared.run(
                    policy.read, identity, {"name": name, "version": version, "sha256": sha256}
                )
            )

        @app.post("/v1/owner/agents/{agent_id}/activations")
        async def activate_definition(request: Request, agent_id: str) -> JSONResponse:
            identity = await owner_identity(request, agent_id)
            if policy is None:
                raise ServiceFault("policy_unavailable")
            return JSONResponse(await shared.run(policy.change, identity, await request.body()))

        @app.get("/v1/owner/agents/{agent_id}/activations")
        async def list_activations(request: Request, agent_id: str) -> JSONResponse:
            identity = await owner_identity(request, agent_id)
            if policy is None:
                raise ServiceFault("policy_unavailable")
            return JSONResponse(
                await shared.run(policy.activations, identity, request.scope["state"]["page"])
            )

        def approval_identifier(value: str) -> UUID:
            try:
                identifier = UUID(value)
                if identifier.version != 4 or str(identifier) != value:
                    raise ValueError
                return identifier
            except ValueError:
                raise ServiceFault("invalid_request", 400) from None

        @app.get("/v1/owner/agents/{agent_id}/approvals")
        async def list_approvals(request: Request, agent_id: str) -> JSONResponse:
            identity = await owner_identity(request, agent_id, "owner:approval:manage")
            if approvals is None:
                raise ServiceFault("approval_unavailable")
            return JSONResponse(
                await shared.run(approvals.approvals, identity, request.scope["state"]["page"])
            )

        @app.get("/v1/owner/agents/{agent_id}/approvals/{approval_id}")
        async def read_approval(request: Request, agent_id: str, approval_id: str) -> JSONResponse:
            identity = await owner_identity(request, agent_id, "owner:approval:manage")
            if approvals is None:
                raise ServiceFault("approval_unavailable")
            return JSONResponse(
                await shared.run(approvals.read, identity, approval_identifier(approval_id))
            )

        @app.post("/v1/owner/agents/{agent_id}/approvals/{approval_id}/commands")
        async def change_approval(
            request: Request, agent_id: str, approval_id: str
        ) -> JSONResponse:
            identity = await owner_identity(request, agent_id, "owner:approval:manage")
            if approvals is None:
                raise ServiceFault("approval_unavailable")
            return JSONResponse(
                await shared.run(
                    approvals.change,
                    identity,
                    approval_identifier(approval_id),
                    await request.body(),
                )
            )

        @app.get("/v1/owner/agents/{agent_id}/performance")
        async def list_performance(request: Request, agent_id: str) -> JSONResponse:
            identity = await owner_identity(request, agent_id)
            if performance is None:
                raise ServiceFault("performance_unavailable")
            return JSONResponse(
                await shared.run(performance.page, identity, request.scope["state"]["page"])
            )

        @app.get("/v1/owner/agents/{agent_id}/observations")
        async def list_observations(request: Request, agent_id: str) -> JSONResponse:
            identity = await owner_identity(request, agent_id)
            if knowledge is None:
                raise ServiceFault("knowledge_unavailable")
            return JSONResponse(
                await shared.run(knowledge.page, identity, request.scope["state"]["page"])
            )

        @app.get("/v1/owner/agents/{agent_id}/observations/{observation_id}")
        async def read_observation(
            request: Request, agent_id: str, observation_id: str
        ) -> JSONResponse:
            identity = await owner_identity(request, agent_id)
            if knowledge is None:
                raise ServiceFault("knowledge_unavailable")
            return JSONResponse(
                await shared.run(
                    knowledge.read,
                    identity,
                    approval_identifier(observation_id),
                )
            )

        @app.get("/v1/owner/agents/{agent_id}/retention")
        async def retention_status(request: Request, agent_id: str) -> JSONResponse:
            identity = await owner_identity(request, agent_id)
            if retention is None:
                raise ServiceFault("retention_unavailable")
            return JSONResponse(await shared.run(retention.status, identity))

        @app.get("/v1/owner/agents/{agent_id}/retention/preview")
        async def retention_preview(request: Request, agent_id: str) -> JSONResponse:
            identity = await owner_identity(request, agent_id)
            if retention is None:
                raise ServiceFault("retention_unavailable")
            return JSONResponse(
                await shared.run(retention.preview, identity, request.scope["state"]["page"])
            )

        @app.get("/v1/owner/agents/{agent_id}/deletions")
        async def deletion_reports(request: Request, agent_id: str) -> JSONResponse:
            identity = await owner_identity(request, agent_id)
            if retention is None:
                raise ServiceFault("retention_unavailable")
            return JSONResponse(
                await shared.run(retention.page, identity, request.scope["state"]["page"])
            )

        @app.get("/v1/owner/agents/{agent_id}/deletions/{report_id}")
        async def deletion_report(request: Request, agent_id: str, report_id: str) -> JSONResponse:
            identity = await owner_identity(request, agent_id)
            if retention is None:
                raise ServiceFault("retention_unavailable")
            return JSONResponse(
                await shared.run(retention.read, identity, approval_identifier(report_id))
            )

        @app.get("/v1/owner/agents/{agent_id}/validations")
        async def list_validations(request: Request, agent_id: str) -> JSONResponse:
            identity = await owner_identity(request, agent_id)
            if validations is None:
                raise ServiceFault("validations_unavailable")
            return JSONResponse(
                await shared.run(validations.page, identity, request.scope["state"]["page"])
            )

        @app.get("/v1/owner/agents/{agent_id}/validations/{validation_id}")
        async def read_validation(
            request: Request, agent_id: str, validation_id: str
        ) -> JSONResponse:
            identity = await owner_identity(request, agent_id)
            if validations is None:
                raise ServiceFault("validations_unavailable")
            return JSONResponse(
                await shared.run(
                    validations.read,
                    identity,
                    approval_identifier(validation_id),
                )
            )

        @app.post("/v1/owner/agents/{agent_id}/goals")
        async def submit_goal(request: Request, agent_id: str) -> JSONResponse:
            identity = await owner_identity(request, agent_id, "owner:goal:manage")
            if goals is None:
                raise ServiceFault("goal_unavailable")
            return JSONResponse(
                await shared.run(goals.submit, identity, await request.body()), status_code=201
            )

        @app.get("/v1/owner/agents/{agent_id}/goals")
        async def list_goals(request: Request, agent_id: str) -> JSONResponse:
            identity = await owner_identity(request, agent_id)
            if goals is None:
                raise ServiceFault("goal_unavailable")
            return JSONResponse(
                await shared.run(goals.goals, identity, request.scope["state"]["page"])
            )

        @app.get("/v1/owner/agents/{agent_id}/goals/{goal_id}")
        async def read_goal(request: Request, agent_id: str, goal_id: str) -> JSONResponse:
            identity = await owner_identity(request, agent_id)
            if goals is None:
                raise ServiceFault("goal_unavailable")
            return JSONResponse(
                await shared.run(goals.read, identity, approval_identifier(goal_id))
            )

        @app.get("/v1/owner/agents/{agent_id}/goals/{goal_id}/work")
        async def read_goal_work(request: Request, agent_id: str, goal_id: str) -> JSONResponse:
            identity = await owner_identity(request, agent_id)
            if goals is None:
                raise ServiceFault("goal_unavailable")
            return JSONResponse(
                await shared.run(
                    GoalWorkStore(goals).page,
                    identity,
                    approval_identifier(goal_id),
                    request.scope["state"]["page"],
                )
            )

        @app.post("/v1/owner/agents/{agent_id}/goals/{goal_id}/work/{request_id}/commands")
        async def command_goal_work(
            request: Request,
            agent_id: str,
            goal_id: str,
            request_id: str,
        ) -> JSONResponse:
            identity = await owner_identity(request, agent_id, "owner:task:manage")
            if goals is None:
                raise ServiceFault("goal_unavailable")
            return JSONResponse(
                await shared.run(
                    GoalWorkStore(goals).command,
                    identity,
                    approval_identifier(goal_id),
                    approval_identifier(request_id),
                    await request.body(),
                ),
                status_code=202,
            )

        @app.get("/v1/owner/agents/{agent_id}/goals/{goal_id}/plan")
        async def read_goal_plan(request: Request, agent_id: str, goal_id: str) -> JSONResponse:
            identity = await owner_identity(request, agent_id)
            if goals is None:
                raise ServiceFault("goal_unavailable")
            return JSONResponse(
                await shared.run(goals.plan, identity, approval_identifier(goal_id))
            )

        @app.post("/v1/owner/agents/{agent_id}/goals/{goal_id}/commands")
        async def change_goal(request: Request, agent_id: str, goal_id: str) -> JSONResponse:
            identity = await owner_identity(request, agent_id, "owner:goal:manage")
            if goals is None:
                raise ServiceFault("goal_unavailable")
            return JSONResponse(
                await shared.run(
                    goals.change, identity, approval_identifier(goal_id), await request.body()
                )
            )

        async def peer_identity(request: Request, agent_id: str, scope: str) -> Any:
            if agent_id != runtime.settings.instance_id:
                raise ServiceFault("not_found", 404)
            identity = await shared.run(
                runtime.authenticate_peer,
                request.headers.get("authorization", ""),
                request.headers.get("dpop", ""),
                request.method,
                request.url.path,
                scope,
                control=False,
            )
            request.scope["state"]["authenticated"] = True
            if not shared.principal.allow(str(identity.principal_id)):
                raise ServiceFault("rate_limited", 429)
            return identity

        @app.post("/v1/agents/{agent_id}/allocations")
        async def allocate_unit(request: Request, agent_id: str) -> JSONResponse:
            identity = await peer_identity(request, agent_id, "peer:budget:allocate")
            if allocations is None:
                raise ServiceFault("allocation_authority_unavailable")
            return JSONResponse(
                await shared.run(
                    allocations.allocate, identity, await request.body(), control=False
                )
            )

        @app.post("/v1/agents/{agent_id}/allocations/claims")
        async def claim_unit(request: Request, agent_id: str) -> JSONResponse:
            identity = await peer_identity(request, agent_id, "peer:budget:claim")
            if allocations is None:
                raise ServiceFault("allocation_authority_unavailable")
            return JSONResponse(
                await shared.run(allocations.claim, identity, await request.body(), control=False)
            )

        @app.post("/v1/agents/{agent_id}/allocations/{allocation_id}/reconcile")
        async def reconcile_unit(
            request: Request, agent_id: str, allocation_id: str
        ) -> JSONResponse:
            identity = await peer_identity(request, agent_id, "peer:budget:allocate")
            if allocations is None:
                raise ServiceFault("allocation_authority_unavailable")
            if await request.body() != b"{}":
                raise ServiceFault("invalid_request", 400)
            return JSONResponse(
                await shared.run(
                    allocations.reconcile,
                    identity,
                    approval_identifier(allocation_id),
                    control=False,
                )
            )

        @app.post("/v1/agents/{agent_id}/messages")
        async def receive_work_message(request: Request, agent_id: str) -> JSONResponse:
            identity = await peer_identity(request, agent_id, "peer:message:deliver")
            if work is None:
                raise ServiceFault("work_authority_unavailable")
            header = request.headers.get("mycelial-disclosure-receipt")
            receipt = approval_identifier(header) if header is not None else None
            return JSONResponse(
                await shared.run(
                    work.receive, identity, await request.body(), receipt, control=False
                ),
                status_code=202,
            )

        @app.get("/v1/agents/{agent_id}/receipts/{command_id}")
        async def read_peer_receipt(
            request: Request, agent_id: str, command_id: str
        ) -> JSONResponse:
            identity = await peer_identity(request, agent_id, "peer:task:read")
            if delivery is None:
                raise ServiceFault("storage_unavailable")
            return JSONResponse(
                await shared.run(
                    delivery.read_peer_receipt,
                    identity,
                    approval_identifier(command_id),
                    control=False,
                )
            )

        @app.get("/v1/agents/{agent_id}/requests/{request_id}")
        async def read_work_request(
            request: Request, agent_id: str, request_id: str
        ) -> JSONResponse:
            identity = await peer_identity(request, agent_id, "peer:task:read")
            if work is None:
                raise ServiceFault("work_authority_unavailable")
            return JSONResponse(
                await shared.run(
                    work.request,
                    identity,
                    approval_identifier(request_id),
                    request.scope["state"].get("requester"),
                    control=False,
                )
            )

        @app.get("/v1/agents/{agent_id}/tasks/{task_id}")
        async def read_peer_task(request: Request, agent_id: str, task_id: str) -> JSONResponse:
            identity = await peer_identity(request, agent_id, "peer:task:read")
            if work is None:
                raise ServiceFault("work_authority_unavailable")
            return JSONResponse(
                await shared.run(work.task, identity, approval_identifier(task_id), control=False)
            )

        @app.get("/v1/agents/{agent_id}/tasks/{task_id}/delegation")
        async def parent_authority(request: Request, agent_id: str, task_id: str) -> JSONResponse:
            identity = await peer_identity(request, agent_id, "peer:task:read")
            if work is None:
                raise ServiceFault("work_authority_unavailable")
            return JSONResponse(
                await shared.run(
                    work.delegation_authority, identity, approval_identifier(task_id), control=False
                )
            )

        @app.post("/v1/agents/{agent_id}/disclosure-offers")
        async def offer_disclosure(request: Request, agent_id: str) -> JSONResponse:
            identity = await peer_identity(request, agent_id, "peer:disclosure:request")
            if disclosure_inbox is None:
                raise ServiceFault("disclosure_authority_unavailable")
            return JSONResponse(
                await shared.run(
                    disclosure_inbox.submit, identity, await request.body(), control=False
                ),
                status_code=202,
            )

        @app.post("/v1/agents/{agent_id}/artifacts")
        async def declare_artifact(request: Request, agent_id: str) -> JSONResponse:
            identity = await peer_identity(request, agent_id, "peer:artifact:transfer")
            if received_transfers is None:
                raise ServiceFault("artifact_transfer_unavailable")
            return JSONResponse(
                await shared.run(
                    received_transfers.declare, identity, await request.body(), control=False
                ),
                status_code=201,
            )

        @app.get("/v1/agents/{agent_id}/artifacts/{artifact_id}")
        async def read_sent_artifact(
            request: Request, agent_id: str, artifact_id: str
        ) -> JSONResponse:
            identity = await peer_identity(request, agent_id, "peer:artifact:transfer")
            if received_transfers is None:
                raise ServiceFault("artifact_transfer_unavailable")
            return JSONResponse(
                await shared.run(
                    received_transfers.sent_manifest,
                    identity,
                    approval_identifier(artifact_id),
                    control=False,
                )
            )

        @app.get("/v1/agents/{agent_id}/artifacts/{artifact_id}/content")
        async def download_sent_artifact(
            request: Request, agent_id: str, artifact_id: str
        ) -> Response:
            identity = await peer_identity(request, agent_id, "peer:artifact:transfer")
            if received_transfers is None:
                raise ServiceFault("artifact_transfer_unavailable")
            return FileResponse(
                await shared.run(
                    received_transfers.sent_content,
                    identity,
                    approval_identifier(artifact_id),
                    control=False,
                )
            )

        @app.put("/v1/agents/{agent_id}/artifacts/{artifact_id}/content")
        async def upload_artifact(
            request: Request, agent_id: str, artifact_id: UUID
        ) -> JSONResponse:
            identity = await peer_identity(request, agent_id, "peer:artifact:transfer")
            if received_transfers is None:
                raise ServiceFault("artifact_transfer_unavailable")
            length = request.headers.get("content-length")
            upload = await shared.run(
                received_transfers.begin,
                identity,
                artifact_id,
                int(length) if length is not None and length.isdigit() else None,
                control=False,
            )
            return await receive_upload(request, upload, shared)

        @app.post("/v1/agents/{agent_id}/disclosures")
        async def request_disclosure(request: Request, agent_id: str) -> JSONResponse:
            identity = await peer_identity(request, agent_id, "peer:disclosure:request")
            if disclosures is None:
                raise ServiceFault("disclosure_authority_unavailable")
            return JSONResponse(
                await shared.run(
                    disclosures.request, identity, await request.body(), control=False
                ),
                status_code=202,
            )

        async def configuration_identity(request: Request, agent_id: str) -> Any:
            """Authenticate the distinct network role through ordinary executor capacity."""
            if agent_id != runtime.settings.instance_id:
                raise ServiceFault("not_found", 404)
            identity = await shared.run(
                runtime.authenticate_configuration_claim,
                request.headers.get("authorization", ""),
                request.headers.get("dpop", ""),
                request.url.path,
                control=False,
            )
            request.scope["state"]["authenticated"] = True
            if not shared.principal.allow(str(identity.principal_id)):
                raise ServiceFault("rate_limited", 429)
            return identity

        @app.post("/v1/agents/{agent_id}/configuration-claims")
        async def claim_configuration(request: Request, agent_id: str) -> JSONResponse:
            identity = await configuration_identity(request, agent_id)
            if configuration_claims is None:
                raise ServiceFault("configuration_authority_unavailable")
            return JSONResponse(
                await shared.run(
                    configuration_claims.claim, identity, await request.body(), control=False
                )
            )

        @app.post("/v1/agents/{agent_id}/configuration-claims/retention")
        async def configuration_retention(request: Request, agent_id: str) -> JSONResponse:
            identity = await configuration_identity(request, agent_id)
            if configuration_claims is None:
                raise ServiceFault("configuration_authority_unavailable")
            return JSONResponse(
                await shared.run(
                    configuration_claims.retention, identity, await request.body(), control=False
                )
            )

        @app.post("/v1/agents/{agent_id}/disclosures/claims")
        async def claim_disclosure(request: Request, agent_id: str) -> JSONResponse:
            identity = await peer_identity(request, agent_id, "peer:disclosure:claim")
            if disclosures is None:
                raise ServiceFault("disclosure_authority_unavailable")
            return JSONResponse(
                await shared.run(disclosures.claim, identity, await request.body(), control=False)
            )

        @app.get("/v1/agents/{agent_id}/disclosures/{disclosure_id}")
        async def read_disclosure(
            request: Request, agent_id: str, disclosure_id: str
        ) -> JSONResponse:
            identity = await peer_identity(request, agent_id, "peer:disclosure:read")
            if disclosures is None:
                raise ServiceFault("disclosure_authority_unavailable")
            return JSONResponse(
                await shared.run(
                    disclosures.read, identity, approval_identifier(disclosure_id), control=False
                )
            )

        @app.post("/v1/agents/{agent_id}/events")
        async def membership_event(request: Request, agent_id: str) -> JSONResponse:
            if listener == "public":
                identity = await peer_identity(request, agent_id, "peer:event:publish")
                if delivery is None:
                    raise ServiceFault("storage_unavailable")
                return JSONResponse(
                    await shared.run(
                        delivery.receive_peer_event,
                        identity,
                        await request.body(),
                        work.authority if work else None,
                        control=False,
                    ),
                    status_code=202,
                )
            if agent_id != runtime.settings.instance_id:
                raise ServiceFault("not_found", 404)
            identity = await shared.run(
                runtime.authenticate_membership_event,
                request.headers.get("authorization", ""),
                request.headers.get("dpop", ""),
                request.url.path,
                control=True,
            )
            request.scope["state"]["authenticated"] = True
            if not shared.principal.allow(str(identity.principal_id)):
                raise ServiceFault("rate_limited", 429)
            if authority is None:
                raise ServiceFault("authority_unconfigured")
            return JSONResponse(
                await shared.run(authority.receive_event, identity, await request.body()),
                status_code=202,
            )

        @app.post("/v1/owner/agents/{agent_id}/events")
        async def owner_event(request: Request, agent_id: str) -> JSONResponse:
            if agent_id != runtime.settings.instance_id:
                raise ServiceFault("not_found", 404)
            identity = await shared.run(
                runtime.authenticate_event,
                request.headers.get("authorization", ""),
                request.headers.get("dpop", ""),
                request.url.path,
                control=False,
            )
            request.scope["state"]["authenticated"] = True
            if not shared.principal.allow(str(identity.principal_id)):
                raise ServiceFault("rate_limited", 429)
            if delivery is None:
                raise ServiceFault("storage_unavailable")
            return JSONResponse(
                await shared.run(
                    delivery.receive_event,
                    identity,
                    await request.body(),
                    control=False,
                ),
                status_code=202,
            )

        @app.get("/v1/owner/agents/{agent_id}/receipts/{command_id}")
        async def owner_receipt(request: Request, agent_id: str, command_id: str) -> JSONResponse:
            if agent_id != runtime.settings.instance_id:
                raise ServiceFault("not_found", 404)
            try:
                command = UUID(command_id)
            except ValueError:
                raise ServiceFault("not_found", 404) from None
            identity = await shared.run(
                runtime.authenticate,
                request.headers.get("authorization", ""),
                request.headers.get("dpop", ""),
                "GET",
                request.url.path,
                "owner:records:read",
            )
            request.scope["state"]["authenticated"] = True
            if not shared.principal.allow(str(identity.principal_id)):
                raise ServiceFault("rate_limited", 429)
            if delivery is None:
                raise ServiceFault("storage_unavailable")
            return JSONResponse(await shared.run(delivery.read_owner_receipt, identity, command))

    if runtime.settings.kind == "network":

        @app.post("/v1/networks/{network_id}/enrollment")
        async def enroll(request: Request, network_id: str) -> JSONResponse:
            if network_id != runtime.settings.network_id:
                raise ServiceFault("not_found", 404)
            identity = await shared.run(
                runtime.authenticate_network,
                request.headers.get("authorization", ""),
                request.headers.get("dpop", ""),
                "POST",
                request.url.path,
                "network:membership:enroll",
                control=False,
            )
            request.scope["state"]["authenticated"] = True
            if not shared.principal.allow(str(identity.principal_id)):
                raise ServiceFault("rate_limited", 429)
            if network is None:
                raise ServiceFault("storage_unavailable")
            return JSONResponse(
                await shared.run(network.enroll, identity, await request.body(), control=False),
                status_code=202,
            )

        async def network_identity(request: Request, network_id: str, scope: str) -> Any:
            if network_id != runtime.settings.network_id:
                raise ServiceFault("not_found", 404)
            identity = await shared.run(
                runtime.authenticate_network,
                request.headers.get("authorization", ""),
                request.headers.get("dpop", ""),
                request.method,
                request.scope["state"].get("external_path", request.url.path),
                scope,
                control=scope == "network:membership:admin",
            )
            request.scope["state"]["authenticated"] = True
            if not shared.principal.allow(str(identity.principal_id)):
                raise ServiceFault("rate_limited", 429)
            return identity

        @app.post("/v1/networks/{network_id}/membership/commands")
        async def membership_command(request: Request, network_id: str) -> JSONResponse:
            identity = await network_identity(request, network_id, "network:membership:admin")
            if network is None:
                raise ServiceFault("storage_unavailable")
            return JSONResponse(await shared.run(network.manage, identity, await request.body()))

        @app.get("/v1/networks/{network_id}/membership")
        async def membership_list(request: Request, network_id: str) -> JSONResponse:
            identity = await network_identity(request, network_id, "network:membership:admin")
            if network is None:
                raise ServiceFault("storage_unavailable")
            return JSONResponse(
                await shared.run(network.members, identity, request.scope["state"]["page"])
            )

        @app.post("/v1/networks/{network_id}/membership/status")
        async def membership_status(request: Request, network_id: str) -> JSONResponse:
            identity = await network_identity(request, network_id, "network:membership:verify")
            if network is None:
                raise ServiceFault("storage_unavailable")
            return JSONResponse(
                await shared.run(network.status, identity, await request.body(), control=False)
            )

        @app.post("/v1/networks/{network_id}/capabilities")
        async def publish_capability(request: Request, network_id: str) -> JSONResponse:
            identity = await network_identity(request, network_id, "network:directory:publish")
            if network is None:
                raise ServiceFault("storage_unavailable")
            return JSONResponse(
                await shared.run(
                    network.publish_capability, identity, await request.body(), control=False
                )
            )

        @app.get("/v1/networks/{network_id}/capabilities/{reference_path:path}")
        async def capability(
            request: Request, network_id: str, reference_path: str
        ) -> JSONResponse:
            identity = await network_identity(request, network_id, "network:directory:read")
            if network is None:
                raise ServiceFault("storage_unavailable")
            agent_id, name, version, sha256 = capability_path_parts(request.scope["raw_path"])
            try:
                agent = UUID(agent_id)
            except ValueError:
                raise ServiceFault("not_found", 404) from None
            return JSONResponse(
                await shared.run(
                    network.capability, identity, agent, name, version, sha256, control=False
                )
            )

        @app.put("/v1/networks/{network_id}/directory/{agent_id}")
        async def publish_endpoint(
            request: Request, network_id: str, agent_id: str
        ) -> JSONResponse:
            identity = await network_identity(request, network_id, "network:directory:publish")
            if network is None:
                raise ServiceFault("storage_unavailable")
            try:
                agent = UUID(agent_id)
            except ValueError:
                raise ServiceFault("not_found", 404) from None
            return JSONResponse(
                await shared.run(
                    network.publish_endpoint, identity, agent, await request.body(), control=False
                )
            )

        @app.get("/v1/networks/{network_id}/directory")
        async def directory(request: Request, network_id: str) -> JSONResponse:
            identity = await network_identity(request, network_id, "network:directory:read")
            if network is None:
                raise ServiceFault("storage_unavailable")
            return JSONResponse(
                await shared.run(
                    network.directory, identity, request.scope["state"]["page"], control=False
                )
            )

    @app.exception_handler(HTTPException)
    async def missing(request: Request, error: HTTPException) -> JSONResponse:
        status = 400 if error.status_code == 405 else 404
        return JSONResponse(
            error_body("invalid_request" if status == 400 else "not_found"), status_code=status
        )

    @app.exception_handler(ServiceFault)
    async def denied(request: Request, error: ServiceFault) -> JSONResponse:
        return JSONResponse(shared.fault(error.code, error.status), status_code=error.status)

    return BoundedIngress(app, runtime, shared, listener)
