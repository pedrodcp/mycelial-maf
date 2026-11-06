"""Bound TLS transport for exact configured identity endpoints."""

from __future__ import annotations

import asyncio
import ssl
import threading
import time
from concurrent.futures import CancelledError, ThreadPoolExecutor
from dataclasses import dataclass
from typing import Any

import httpx2

from mycelial.identity._wire import load_object
from mycelial.identity.models import IdentityDenied


@dataclass(frozen=True)
class IdentityResponse:
    status: int
    headers: httpx2.Headers
    data: dict[str, Any]


class IdentityHttp:
    """Use certificate verification, fixed time/byte limits and no proxy/redirect fallback."""

    def __init__(
        self, tls: ssl.SSLContext | None = None, transport: httpx2.AsyncBaseTransport | None = None
    ) -> None:
        """Bound synchronous callers while async cancellation covers headers and body."""
        self._tls = tls or ssl.create_default_context()
        self._transport = transport
        self._workers = ThreadPoolExecutor(max_workers=4, thread_name_prefix="identity-http")
        self._slots = threading.BoundedSemaphore(4)
        self._state_lock = threading.Lock()
        self._closed = False

    def close(self) -> None:
        """Reject fresh requests and join bounded, cancellable in-flight operations."""
        with self._state_lock:
            self._closed = True
        self._workers.shutdown(wait=True, cancel_futures=True)

    def request(
        self,
        method: str,
        uri: str,
        *,
        data: dict[str, str] | None = None,
        headers: dict[str, str] | None = None,
    ) -> IdentityResponse:
        """Apply admission and total time limits without abandoning blocked network threads."""
        deadline = time.monotonic() + 5
        if not self._slots.acquire(timeout=1):
            raise IdentityDenied("identity_connection_capacity")
        try:
            with self._state_lock:
                if self._closed:
                    raise IdentityDenied("identity_transport_closed")
                result = self._workers.submit(
                    self._run_request, method, uri, data, headers, deadline
                )
            return result.result()
        except CancelledError:
            raise IdentityDenied("identity_transport_closed") from None
        finally:
            self._slots.release()

    def _run_request(
        self,
        method: str,
        uri: str,
        data: dict[str, str] | None,
        headers: dict[str, str] | None,
        deadline: float,
    ) -> IdentityResponse:
        # A worker-owned loop supports callers already running an application loop.
        # Each request closes its own async pool; no loop-bound connection is reused.
        return asyncio.run(self._request(method, uri, data, headers, deadline))

    async def _request(
        self,
        method: str,
        uri: str,
        data: dict[str, str] | None,
        headers: dict[str, str] | None,
        deadline: float,
    ) -> IdentityResponse:
        try:
            # Unlike inactivity timeouts, this cancels a continuously trickling peer.
            async with asyncio.timeout(max(0, deadline - time.monotonic())):
                async with httpx2.AsyncClient(
                    verify=self._tls,
                    transport=self._transport,
                    trust_env=False,
                    follow_redirects=False,
                    timeout=httpx2.Timeout(2, pool=1),
                    limits=httpx2.Limits(max_connections=1, max_keepalive_connections=0),
                ) as client:
                    async with client.stream(
                        method,
                        uri,
                        data=data,
                        headers={"Accept-Encoding": "identity", **(headers or {})},
                    ) as response:
                        if (
                            len(response.headers.raw) > 100
                            or sum(len(k) + len(v) for k, v in response.headers.raw) > 16384
                            or response.headers.get("content-encoding", "identity") != "identity"
                            or len(response.headers.get_list("dpop-nonce")) > 1
                        ):
                            raise IdentityDenied("identity_response_invalid")
                        body = bytearray()
                        async for chunk in response.aiter_bytes():
                            body.extend(chunk)
                            if len(body) > 65536:
                                raise IdentityDenied("identity_response_limit")
                        return IdentityResponse(
                            response.status_code, response.headers, load_object(bytes(body))
                        )
        except TimeoutError, httpx2.HTTPError, ValueError, UnicodeError, RecursionError:
            raise IdentityDenied("identity_endpoint_unavailable") from None
