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
from collections.abc import AsyncIterator, Callable
from concurrent.futures import CancelledError, Future, ThreadPoolExecutor
from dataclasses import dataclass
from pathlib import Path
from typing import Any, Literal

import httpx2

from mycelial.identity._wire import load_object
from mycelial.identity.models import IdentityUnavailable

# Streamed artifacts (tickets 34 and 58): one artifact object within one transfer.
UPLOAD_BYTES = 67108864
UPLOAD_SECONDS = 120
ADDRESS_SECONDS = 30
ADDRESS_LIMIT = 64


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
        self._source_slots = threading.BoundedSemaphore(4)
        self._state_lock = threading.Lock()
        self._closed = False
        # Host and port -> end of use and addresses. An address is only a place to
        # connect: every connection still proves the configured name by certificate.
        self._known: dict[tuple[str, int], tuple[float, list[str]]] = {}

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

    def upload(
        self,
        uri: str,
        next_chunk: Callable[[], bytes],
        length: int,
        *,
        headers: dict[str, str],
        deadline_seconds: float = UPLOAD_SECONDS,
        stall_seconds: float = 30,
    ) -> IdentityResponse:
        """Stream one bounded ``PUT`` body pulled chunk by chunk from ``next_chunk``.

        Each chunk is produced on demand, so a sender-side guard runs before every
        byte leaves. The body must be exactly ``length`` bytes. The same TLS, address
        and no-redirect rules apply as ``request``, with one total deadline (at most
        120 seconds) instead of the short JSON deadline. ``stall_seconds`` is the longest
        time that the receiver may take no byte and give no answer. An uncertain upload is never
        retried here.
        """
        if (
            type(length) is not int
            or not 0 <= length <= UPLOAD_BYTES
            or not 0 < deadline_seconds <= UPLOAD_SECONDS
            or not 0 < stall_seconds <= UPLOAD_SECONDS
        ):
            raise ValueError("invalid_transport_upload")
        deadline = time.monotonic() + deadline_seconds
        if not self._slots.acquire(timeout=min(1, max(0, deadline - time.monotonic()))):
            raise IdentityUnavailable("identity_connection_capacity")
        try:
            with self._state_lock:
                if self._closed:
                    raise IdentityUnavailable("identity_transport_closed")
                result = self._workers.submit(
                    lambda: asyncio.run(
                        self._upload(uri, next_chunk, length, headers, deadline, stall_seconds)
                    )
                )
            return result.result()
        except CancelledError:
            raise IdentityUnavailable("identity_transport_closed") from None
        finally:
            self._slots.release()

    async def _upload(
        self,
        uri: str,
        next_chunk: Callable[[], bytes],
        length: int,
        headers: dict[str, str],
        deadline: float,
        stall: float,
    ) -> IdentityResponse:
        sent, requested = 0, False

        async def body() -> AsyncIterator[bytes]:
            nonlocal sent, requested
            requested = True
            while True:
                chunk = await asyncio.wrap_future(self._start_chunk(next_chunk))
                if type(chunk) is not bytes or len(chunk) > 65536:
                    raise ValueError("invalid_upload_chunk")
                if not chunk:
                    break
                sent += len(chunk)
                if sent > length:
                    raise ValueError("upload_exceeds_declared_length")
                yield chunk
            if sent != length:
                raise ValueError("upload_shorter_than_declared_length")

        try:
            async with asyncio.timeout(max(0, deadline - time.monotonic())):
                original = httpx2.URL(uri)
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
                    timeout=httpx2.Timeout(10, pool=1, read=stall, write=stall),
                    limits=httpx2.Limits(max_connections=1, max_keepalive_connections=0),
                ) as client:
                    for address in addresses:
                        try:
                            async with client.stream(
                                "PUT",
                                original.copy_with(host=address),
                                content=body(),
                                headers={
                                    "Accept-Encoding": "identity",
                                    **headers,
                                    "Content-Length": str(length),
                                    "Content-Type": "application/octet-stream",
                                    "Host": original.netloc.decode("ascii"),
                                },
                                extensions={"sni_hostname": original.host},
                            ) as response:
                                return await _read_response(response, self._response_limit)
                        except httpx2.ConnectError, httpx2.ConnectTimeout:
                            # A body stream cannot be replayed. Another address is
                            # safe only while the source was never asked for a byte.
                            if requested:
                                raise
                    raise IdentityUnavailable("identity_endpoint_unavailable")
        except TimeoutError, OSError, httpx2.HTTPError, ValueError, UnicodeError, RecursionError:
            raise IdentityUnavailable("identity_endpoint_unavailable") from None

    def download(
        self,
        uri: str,
        write: Callable[[bytes], object],
        length: int,
        *,
        headers: dict[str, str],
        deadline_seconds: float = UPLOAD_SECONDS,
    ) -> IdentityResponse:
        """Stream one ``GET`` body of exactly ``length`` bytes to a local ``write``.

        The bytes stay untrusted until the caller checks their digest. A body that is
        shorter or longer than ``length`` fails. An error answer is a normal short JSON
        response and writes nothing.
        """
        if (
            type(length) is not int
            or not 0 <= length <= UPLOAD_BYTES
            or not 0 < deadline_seconds <= UPLOAD_SECONDS
        ):
            raise ValueError("invalid_transport_download")
        deadline = time.monotonic() + deadline_seconds
        if not self._slots.acquire(timeout=min(1, deadline_seconds)):
            raise IdentityUnavailable("identity_connection_capacity")
        try:
            with self._state_lock:
                if self._closed:
                    raise IdentityUnavailable("identity_transport_closed")
                result = self._workers.submit(
                    lambda: asyncio.run(self._download(uri, write, length, headers, deadline))
                )
            return result.result()
        except CancelledError:
            raise IdentityUnavailable("identity_transport_closed") from None
        finally:
            self._slots.release()

    async def _download(
        self,
        uri: str,
        write: Callable[[bytes], object],
        length: int,
        headers: dict[str, str],
        deadline: float,
    ) -> IdentityResponse:
        try:
            async with asyncio.timeout(max(0, deadline - time.monotonic())):
                original = httpx2.URL(uri)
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
                    timeout=httpx2.Timeout(10, pool=1, read=30),
                    limits=httpx2.Limits(max_connections=1, max_keepalive_connections=0),
                ) as client:
                    for address in addresses:
                        try:
                            async with client.stream(
                                "GET",
                                original.copy_with(host=address),
                                headers={
                                    "Accept-Encoding": "identity",
                                    **headers,
                                    "Host": original.netloc.decode("ascii"),
                                },
                                extensions={"sni_hostname": original.host},
                            ) as response:
                                if response.status_code != 200:
                                    return await _read_response(response)
                                if response.headers.get("content-encoding", "identity") != (
                                    "identity"
                                ):
                                    raise ValueError("download_encoding_invalid")
                                received = 0
                                async for chunk in response.aiter_bytes():
                                    received += len(chunk)
                                    if received > length:
                                        raise ValueError("download_exceeds_length")
                                    write(chunk)
                                if received != length:
                                    raise ValueError("download_shorter_than_length")
                                return IdentityResponse(200, response.headers, {})
                        except httpx2.ConnectError, httpx2.ConnectTimeout:
                            continue
                    raise IdentityUnavailable("identity_endpoint_unavailable")
        except TimeoutError, OSError, httpx2.HTTPError, ValueError, UnicodeError, RecursionError:
            raise IdentityUnavailable("identity_endpoint_unavailable") from None

    def _start_chunk(self, next_chunk: Callable[[], bytes]) -> Future[bytes]:
        """Quarantine at most four blocked sources, following the broker guard boundary.

        A timeout cannot kill Python code. A daemon retains its permit until it
        actually returns, but cannot hold up transport close or process shutdown.
        It can only produce a chunk; the cancelled HTTP coroutine owns the socket,
        so a late callback cannot restart an expired upload or release more bytes.
        """
        with self._state_lock:
            if self._closed:
                raise IdentityUnavailable("identity_transport_closed")
            if not self._source_slots.acquire(blocking=False):
                raise IdentityUnavailable("identity_source_capacity")
        pending: Future[bytes] = Future()

        def read() -> None:
            try:
                if pending.set_running_or_notify_cancel():
                    try:
                        pending.set_result(next_chunk())
                    except BaseException:
                        pending.set_exception(IdentityUnavailable("identity_source_unavailable"))
            finally:
                self._source_slots.release()

        try:
            threading.Thread(target=read, name="identity-upload-source", daemon=True).start()
        except RuntimeError:
            self._source_slots.release()
            raise IdentityUnavailable("identity_source_unavailable") from None
        return pending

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

    async def _addresses(self, uri: httpx2.URL, *, reuse: bool) -> tuple[list[str], bool]:
        """Return the numeric addresses, and whether an earlier lookup found them."""
        # Injected transports do not open sockets. Real connections use numeric
        # addresses, so HTTPX cannot start an uncancellable resolver thread.
        if self._transport is not None:
            return [uri.host], False
        try:
            address = ipaddress.ip_address(uri.host)
        except ValueError:
            pass
        else:
            if getattr(address, "scope_id", None) is not None:
                raise IdentityUnavailable("identity_resolution_failed")
            return [str(address)], False
        key = (uri.host, uri.port or 443)
        with self._state_lock:
            until, addresses = self._known.get(key, (0.0, []))
            if reuse and time.monotonic() < until:
                return addresses, True
            self._known.pop(key, None)
        addresses = await _resolve_addresses(*key)
        with self._state_lock:
            if len(self._known) >= ADDRESS_LIMIT:
                self._known.clear()
            self._known[key] = (time.monotonic() + ADDRESS_SECONDS, addresses)
        return addresses, False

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
                    for reuse in (True, False):
                        addresses, known = await self._addresses(original, reuse=reuse)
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
                        # A known address can be old. Look it up again, but only once.
                        if not known:
                            break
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
