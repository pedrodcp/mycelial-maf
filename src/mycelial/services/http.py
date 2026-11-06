"""Expose bounded TLS-only management ingress and coarse loopback-only health."""

from __future__ import annotations

import asyncio
import ipaddress
import time
from collections import OrderedDict, deque
from concurrent.futures import ThreadPoolExecutor
from typing import Any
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
    """Bound unauthenticated IP buckets and authenticated principal bursts in memory."""

    def __init__(self, rate: int, burst: int, capacity: int = 4096) -> None:
        """Keep bounded identities; when full, deny new identities rather than evict live limits."""
        self.rate, self.burst, self.capacity = rate, burst, capacity
        self._buckets: OrderedDict[str, tuple[float, float]] = OrderedDict()

    def allow(self, identity: str) -> bool:
        """Admit one operation; the event loop owns these state updates."""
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


class BoundedIngress:
    """Apply limits before routing/JSON/identity work, keeping separate control capacity."""

    def __init__(self, app: ASGIApp, runtime: ServiceRuntime, workers: ThreadPoolExecutor) -> None:
        """Reserve four agent or eight network control operations plus bounded ordinary slots."""
        self.app, self.runtime, self.workers = app, runtime, workers
        self.closed = False
        self.control_limit = 4 if runtime.settings.kind == "agent" else 8
        self.ordinary_limit = 28 if runtime.settings.kind == "agent" else 120
        self.active_control = self.active_ordinary = 0
        self.source = RateGate(5, 10)
        self.principal = RateGate(20, 40)
        self.aggregate = RateGate(200, 400, 1)
        self.fault_log: deque[dict[str, object]] = deque(maxlen=128)

    def close(self) -> None:
        """Join bounded control work and release issuer resources at shutdown."""
        if not self.closed:
            self.closed = True
            self.workers.shutdown(wait=True, cancel_futures=True)
            self.runtime.close()

    async def __call__(self, scope: Scope, receive: Receive, send: Send) -> None:
        """Return only safe API errors, never backend exception or reflected input details."""
        if scope["type"] != "http":
            await self.app(scope, receive, send)
            return
        control = str(scope.get("path", "")).startswith("/v1/owner/") or str(
            scope.get("path", "")
        ).startswith("/health/")
        admitted = False
        try:
            headers = scope.get("headers", [])
            if len(headers) > 100 or sum(len(k) + len(v) + 4 for k, v in headers) > 16384:
                raise ServiceFault("payload_too_large", 413)
            values: dict[bytes, bytes] = {}
            for key, value in headers:
                if key in values:
                    raise ServiceFault("invalid_request", 400)
                values[key] = value
            origin = urlsplit(self.runtime.settings.public_origin)
            if not values.get(b"host", b"").isascii():
                raise ServiceFault("invalid_request", 400)
            if values.get(b"host", b"").decode("ascii") != origin.netloc:
                raise ServiceFault("invalid_request", 400)
            if (
                values.get(b"content-encoding", b"identity") != b"identity"
                or b"transfer-encoding" in values
            ):
                raise ServiceFault("invalid_request", 400)
            try:
                length = int(values.get(b"content-length", b"0"))
                if length < 0:
                    raise ValueError
            except ValueError:
                raise ServiceFault("invalid_request", 400) from None
            if length > 1048576:
                raise ServiceFault("payload_too_large", 413)
            path = scope.get("path", "")
            if not path.isascii():
                raise ServiceFault("invalid_request", 400)
            if scope.get("raw_path", path.encode()) != path.encode("ascii") or scope.get(
                "query_string"
            ):
                raise ServiceFault("invalid_request", 400)
            if scope.get("scheme") != "https":
                raise ServiceFault("invalid_request", 400)
            source = str((scope.get("client") or ("unknown", 0))[0])
            if not self.aggregate.allow("service") or not self.source.allow(source):
                raise ServiceFault("rate_limited", 429)
            if control:
                if self.active_control >= self.control_limit:
                    raise ServiceFault("rate_limited", 429)
                self.active_control += 1
            else:
                if self.active_ordinary >= self.ordinary_limit:
                    raise ServiceFault("rate_limited", 429)
                self.active_ordinary += 1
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
                if scope.get("method") in {"GET", "HEAD"} and body:
                    raise ServiceFault("invalid_request", 400)
                if len(body) != length:
                    raise ServiceFault("invalid_request", 400)
                scope["state"] = {"ingress": self}

                async def bounded_receive() -> Message:
                    return {"type": "http.request", "body": bytes(body), "more_body": False}

                await self.app(scope, bounded_receive, send)
        except ServiceFault as error:
            response = JSONResponse(error_body(error.code), status_code=error.status)
            self.fault_log.append({"code": error_body(error.code)["code"], "status": error.status})
            await response(scope, receive, send)
        except TimeoutError:
            await JSONResponse(error_body("deadline_reached"), status_code=503)(
                scope, receive, send
            )
        except Exception:
            await JSONResponse(error_body("internal_error"), status_code=500)(scope, receive, send)
        finally:
            if admitted:
                if control:
                    self.active_control -= 1
                else:
                    self.active_ordinary -= 1


def create_app(runtime: ServiceRuntime) -> BoundedIngress:
    """Create only implemented routes; keep future business routes and auto-docs closed."""
    app = FastAPI(docs_url=None, redoc_url=None, openapi_url=None)
    workers = ThreadPoolExecutor(max_workers=8, thread_name_prefix="service-control")

    async def run(function: Any, *args: Any) -> Any:
        return await asyncio.get_running_loop().run_in_executor(workers, function, *args)

    def local(request: Request) -> bool:
        return request.client is not None and ipaddress.ip_address(request.client.host).is_loopback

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
            await run(runtime.check_ready)
        except ServiceFault:
            return JSONResponse({"state": "unavailable"}, status_code=503)
        return JSONResponse({"state": "ready"})

    @app.get("/v1/owner/agents/{agent_id}/diagnostics")
    async def diagnostics(request: Request, agent_id: str) -> JSONResponse:
        if runtime.settings.kind != "agent":
            return JSONResponse(error_body("not_found"), status_code=404)
        try:
            if UUID(agent_id) != UUID(runtime.settings.instance_id):
                raise ServiceFault("not_found", 404)
        except ValueError:
            raise ServiceFault("not_found", 404) from None
        identity = await run(
            runtime.authenticate,
            request.headers.get("authorization", ""),
            request.headers.get("dpop", ""),
            "GET",
            request.url.path,
            "owner:records:read",
        )
        gate = request.state.ingress
        if not isinstance(gate, BoundedIngress) or not gate.principal.allow(
            str(identity.principal_id)
        ):
            raise ServiceFault("rate_limited", 429)
        return JSONResponse(await run(runtime.diagnostics))

    @app.exception_handler(HTTPException)
    async def invalid_method(request: Request, error: HTTPException) -> JSONResponse:
        status = 400 if error.status_code == 405 else 404
        return JSONResponse(
            error_body("invalid_request" if status == 400 else "not_found"), status_code=status
        )

    @app.exception_handler(404)
    async def missing(request: Request, error: Exception) -> JSONResponse:
        return JSONResponse(error_body("not_found"), status_code=404)

    @app.exception_handler(ServiceFault)
    async def denied(request: Request, error: ServiceFault) -> JSONResponse:
        return JSONResponse(error_body(error.code), status_code=error.status)

    return BoundedIngress(app, runtime, workers)
