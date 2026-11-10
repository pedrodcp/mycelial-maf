"""Bound TLS transport for exact configured identity endpoints."""

from __future__ import annotations

import asyncio
import ipaddress
import math
import ssl
import subprocess
import sys
import threading
import time
from concurrent.futures import CancelledError, ThreadPoolExecutor
from dataclasses import dataclass
from pathlib import Path
from typing import Any, Literal

import httpx2

from mycelial.identity._wire import load_object
from mycelial.identity.models import IdentityUnavailable


@dataclass(frozen=True)
class IdentityResponse:
    status: int
    headers: httpx2.Headers
    data: dict[str, Any]
    content: bytes = b""


class IdentityHttp:
    """Use certificate verification, fixed time/byte limits and no proxy/redirect fallback."""

    def __init__(
        self,
        tls: ssl.SSLContext | None = None,
        transport: httpx2.AsyncBaseTransport | None = None,
        *,
        response_limit: int = 65536,
        binary_response: bool = False,
        request_deadline: Literal[5, 10] = 5,
    ) -> None:
        """Bound synchronous callers while async cancellation covers headers and body."""
        if response_limit not in {65536, 1048576} and not (
            binary_response and response_limit == 16777216
        ):
            raise ValueError("invalid_transport_response_limit")
        if request_deadline not in {5, 10}:
            raise ValueError("invalid_transport_deadline")
        self._response_limit = response_limit
        self._binary_response = binary_response
        self._request_deadline = request_deadline
        self._io_timeout = 10 if request_deadline == 10 else 2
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
        content: bytes | None = None,
        headers: dict[str, str] | None = None,
        deadline: float | None = None,
    ) -> IdentityResponse:
        """Apply admission and total time limits without abandoning blocked network threads."""
        if content is not None and (len(content) > 1048576 or data is not None):
            raise ValueError("invalid_transport_request_body")
        if deadline is not None and not math.isfinite(deadline):
            raise ValueError("invalid_transport_deadline")
        deadline = (
            min(time.monotonic() + self._request_deadline, deadline)
            if deadline is not None
            else time.monotonic() + self._request_deadline
        )
        remaining = deadline - time.monotonic()
        if remaining <= 0:
            raise IdentityUnavailable("identity_deadline_elapsed")
        if not self._slots.acquire(timeout=min(1, remaining)):
            raise IdentityUnavailable("identity_connection_capacity")
        try:
            with self._state_lock:
                if self._closed:
                    raise IdentityUnavailable("identity_transport_closed")
                result = self._workers.submit(
                    self._run_request, method, uri, data, content, headers, deadline
                )
            return result.result()
        except CancelledError:
            raise IdentityUnavailable("identity_transport_closed") from None
        finally:
            self._slots.release()

    def _run_request(
        self,
        method: str,
        uri: str,
        data: dict[str, str] | None,
        content: bytes | None,
        headers: dict[str, str] | None,
        deadline: float,
    ) -> IdentityResponse:
        # A worker-owned loop supports callers already running an application loop.
        # Each request closes its own async pool; no loop-bound connection is reused.
        return asyncio.run(self._request(method, uri, data, content, headers, deadline))

    async def _request(
        self,
        method: str,
        uri: str,
        data: dict[str, str] | None,
        content: bytes | None,
        headers: dict[str, str] | None,
        deadline: float,
    ) -> IdentityResponse:
        try:
            # Unlike inactivity timeouts, this cancels a continuously trickling peer.
            async with asyncio.timeout(max(0, deadline - time.monotonic())):
                original = httpx2.URL(uri)
                # Injected transports do not open sockets. Real connections use numeric
                # addresses, so HTTPX cannot start an uncancellable resolver thread.
                addresses = (
                    [original.host]
                    if self._transport is not None
                    else await _resolve_addresses(original.host, original.port or 443)
                )
                async with httpx2.AsyncClient(
                    verify=self._tls,
                    transport=self._transport,
                    trust_env=False,
                    follow_redirects=False,
                    timeout=httpx2.Timeout(
                        2, pool=1, read=self._io_timeout, write=self._io_timeout
                    ),
                    limits=httpx2.Limits(max_connections=1, max_keepalive_connections=0),
                ) as client:
                    for address in addresses:
                        try:
                            async with client.stream(
                                method,
                                original.copy_with(host=address),
                                data=data,
                                content=content,
                                headers={
                                    "Accept-Encoding": "identity",
                                    **(headers or {}),
                                    "Host": original.netloc.decode("ascii"),
                                },
                                extensions={"sni_hostname": original.host},
                            ) as response:
                                return await _read_response(
                                    response, self._response_limit, binary=self._binary_response
                                )
                        except httpx2.ConnectError, httpx2.ConnectTimeout:
                            # Only failures before HTTP dispatch may try another
                            # address. Never retry uncertain POST delivery here.
                            continue
                    raise IdentityUnavailable("identity_endpoint_unavailable")
        except TimeoutError, OSError, httpx2.HTTPError, ValueError, UnicodeError, RecursionError:
            raise IdentityUnavailable("identity_endpoint_unavailable") from None


async def _read_response(
    response: httpx2.Response, limit: int = 65536, *, binary: bool = False
) -> IdentityResponse:
    if (
        len(response.headers.raw) > 100
        or sum(len(k) + len(v) for k, v in response.headers.raw) > 16384
        or response.headers.get("content-encoding", "identity") != "identity"
        or len(response.headers.get_list("dpop-nonce")) > 1
    ):
        raise IdentityUnavailable("identity_response_invalid")
    if binary and response.status_code != 200:
        limit = min(limit, 65536)
    body = bytearray()
    async for chunk in response.aiter_bytes():
        body.extend(chunk)
        if len(body) > limit:
            raise IdentityUnavailable("identity_response_limit")
    if binary and response.status_code == 200:
        return IdentityResponse(response.status_code, response.headers, {}, bytes(body))
    data = (
        {}
        if not body and response.status_code in {200, 204}
        else load_object(bytes(body), max_bytes=limit)
    )
    return IdentityResponse(response.status_code, response.headers, data)


async def _resolve_addresses(hostname: str, port: int) -> list[str]:
    # A resolver can block inside libc even after coroutine cancellation. Isolate
    # that operation only; this helper gets no TLS context, token or environment.
    helper = Path(__file__).with_name("_resolve.py")
    process = await asyncio.create_subprocess_exec(
        sys.executable,
        "-I",
        str(helper),
        hostname,
        str(port),
        stdin=subprocess.DEVNULL,
        stdout=subprocess.PIPE,
        stderr=subprocess.DEVNULL,
        env={},
    )
    try:
        if process.stdout is None:
            raise IdentityUnavailable("identity_resolution_failed")
        output = bytearray()
        while True:
            chunk = await process.stdout.read(4097 - len(output))
            output.extend(chunk)
            if len(output) > 4096:
                raise IdentityUnavailable("identity_resolution_failed")
            if not chunk:
                break
        if await process.wait() != 0:
            raise IdentityUnavailable("identity_resolution_failed")
        values = load_object(bytes(output)).get("addresses")
        if not isinstance(values, list) or not 1 <= len(values) <= 16:
            raise IdentityUnavailable("identity_resolution_failed")
        addresses = []
        for value in values:
            if not isinstance(value, str) or "%" in value:
                raise IdentityUnavailable("identity_resolution_failed")
            addresses.append(str(ipaddress.ip_address(value)))
        return addresses
    finally:
        if process.returncode is None:
            try:
                process.kill()
            except ProcessLookupError:
                pass
            await process.wait()
