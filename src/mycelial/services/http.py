"""Bound TLS management ingress, independent control capacity and safe API errors."""

from __future__ import annotations

import asyncio
import ipaddress
import json
import os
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
from fastapi.responses import JSONResponse
from starlette.exceptions import HTTPException
from starlette.types import ASGIApp, Message, Receive, Scope, Send

from mycelial.services.runtime import ServiceRuntime
from mycelial.services.settings import ServiceFault
from mycelial.services.wire import error_body


class RateGate:
    """Bound identity buckets; the event loop owns all state updates."""

    def __init__(self, rate: int, burst: int, capacity: int = 4096) -> None:
        """Deny new identities when full rather than evicting live denial state."""
        self.rate, self.burst, self.capacity = rate, burst, capacity
        self._buckets: OrderedDict[str, tuple[float, float]] = OrderedDict()

    def allow(self, identity: str) -> bool:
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
        allowed = tokens >= 1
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

    async def run[T](self, function: Callable[..., T], *args: Any) -> T:
        """Bound pending plus running work; timeouts never free a still-running permit."""
        if self.closed or not self.permits.acquire(blocking=False):
            raise ServiceFault("rate_limited", 429)
        try:
            future = self.workers.submit(function, *args)
        except RuntimeError:
            self.permits.release()
            raise ServiceFault("temporarily_unavailable") from None
        future.add_done_callback(lambda completed: self.permits.release())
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
        source = str((scope.get("client") or ("unknown", 0))[0])
        state: dict[str, Any] = {"ingress": self, "authenticated": False}
        try:
            if not self.capacity.aggregate.allow("service"):
                raise ServiceFault("rate_limited", 429)
            if not self.capacity.source.allow(source):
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
            if length > 1048576:
                raise ServiceFault("payload_too_large", 413)
            path = scope.get("path", "")
            if (
                not path.isascii()
                or scope.get("raw_path", path.encode()) != path.encode()
                or scope.get("query_string")
            ):
                raise ServiceFault("invalid_request", 400)
            if scope.get("scheme") != "https":
                raise ServiceFault("invalid_request", 400)
            management = path.startswith(("/v1/owner/", "/health/"))
            if management != (self.listener == "control"):
                raise ServiceFault("not_found", 404)
            if self.active >= self.limit:
                raise ServiceFault("rate_limited", 429)
            self.active += 1
            admitted = True
            body = bytearray()
            async with asyncio.timeout(10):
                while True:
                    message = await receive()
                    if message["type"] == "http.disconnect":
                        return
                    body.extend(message.get("body", b""))
                    if len(body) > 1048576:
                        raise ServiceFault("payload_too_large", 413)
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
            if source_reserved and state["authenticated"]:
                self.capacity.source.refund(source)
            if admitted:
                self.active -= 1


def create_app(
    runtime: ServiceRuntime,
    *,
    listener: Literal["public", "control"] = "control",
    capacity: IngressCapacity | None = None,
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
