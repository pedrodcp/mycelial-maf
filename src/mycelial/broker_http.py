"""Perform one bounded HTTPS dispatch without proxies, redirects or retransmission.

Resolve in the existing credential-free helper, validate every answer, connect to
one numeric address, then check its actual peer before writing HTTP bytes. TLS
still validates the installed hostname. A fresh runtime guard runs after TLS and
immediately before the write; only that guard can return a scoped credential.
"""

from __future__ import annotations

import asyncio
import ipaddress
import re
import ssl
import threading
import time
from collections.abc import Callable
from concurrent.futures import CancelledError, Future, ThreadPoolExecutor
from dataclasses import dataclass, field
from datetime import UTC, datetime
from urllib.parse import urlsplit

from mycelial.broker import OperationManifest
from mycelial.identity._http import _resolve_addresses
from mycelial.identity.models import IdentityUnavailable
from mycelial.services.settings import ServiceFault


class DispatchDenied(ServiceFault):
    """Establish that the protected HTTP request was not written to the socket."""


@dataclass(frozen=True)
class SendAuthority:
    """Carry only one scoped credential and its freshly checked authority deadline."""

    secret: str | None = field(repr=False)
    expires_at: datetime


@dataclass(frozen=True)
class BrokerResponse:
    """Return bounded untrusted bytes without interpreting external effect state."""

    status: int
    content: bytes = field(repr=False)


class BrokerHttp:
    """Bound connection capacity and absolute deadlines across synchronous callers."""

    def __init__(self, *, tls: ssl.SSLContext | None = None) -> None:
        """Use explicit trust or system trust, always with certificate/hostname validation."""
        self.tls = tls or ssl.create_default_context()
        self._workers = ThreadPoolExecutor(max_workers=4, thread_name_prefix="broker-https")
        self._slots = threading.BoundedSemaphore(4)
        self._guard_slots = threading.BoundedSemaphore(4)
        self._lock = threading.Lock()
        self._closed = False

    def close(self) -> None:
        """Stop new requests and join bounded in-flight operations."""
        with self._lock:
            self._closed = True
        self._workers.shutdown(wait=True, cancel_futures=True)

    def send(
        self,
        manifest: OperationManifest,
        path: str,
        content: bytes,
        authority_ends: datetime,
        before_send: Callable[[], SendAuthority],
    ) -> BrokerResponse:
        """Dispatch once; errors after a claim never imply absence of an external effect."""
        if len(content) > 1048576 or authority_ends.tzinfo is None:
            raise DispatchDenied("invalid_request", 400)
        remaining = min(30.0, (authority_ends - datetime.now(UTC)).total_seconds())
        deadline = time.monotonic() + remaining
        if remaining <= 0:
            raise DispatchDenied("authority_expired", 403)
        if not self._slots.acquire(timeout=min(1, remaining)):
            raise DispatchDenied("rate_limited", 429)
        try:
            with self._lock:
                if self._closed:
                    raise DispatchDenied("broker_closed")
                pending = self._workers.submit(
                    self._run, manifest, path, content, deadline, before_send
                )
            return pending.result()
        except CancelledError:
            raise DispatchDenied("broker_closed") from None
        finally:
            self._slots.release()

    def _run(
        self,
        manifest: OperationManifest,
        path: str,
        content: bytes,
        deadline: float,
        before_send: Callable[[], SendAuthority],
    ) -> BrokerResponse:
        return asyncio.run(self._send(manifest, path, content, deadline, before_send))

    def _start_guard(self, before_send: Callable[[], SendAuthority]) -> Future[SendAuthority]:
        """Run at most four guards, with no queue or capacity reuse after a timeout.

        Only this callback computes authority/credentials; it cannot access the
        socket. Timed-out work keeps its original slot until it actually returns.
        Daemon threads cannot prevent shutdown or later resume a cancelled send.
        """
        with self._lock:
            if self._closed:
                raise DispatchDenied("broker_closed")
            if not self._guard_slots.acquire(blocking=False):
                raise DispatchDenied("rate_limited", 429)
        pending: Future[SendAuthority] = Future()

        def run_guard() -> None:
            try:
                if pending.set_running_or_notify_cancel():
                    try:
                        pending.set_result(before_send())
                    except BaseException:
                        # No callback exception, private context or credential may
                        # escape to a thread traceback or an external error body.
                        pending.set_exception(ServiceFault("authority_check_unavailable"))
            finally:
                self._guard_slots.release()

        try:
            threading.Thread(target=run_guard, name="broker-authority", daemon=True).start()
        except RuntimeError:
            self._guard_slots.release()
            raise DispatchDenied("authority_check_unavailable") from None
        return pending

    async def _send(
        self,
        manifest: OperationManifest,
        path: str,
        content: bytes,
        deadline: float,
        before_send: Callable[[], SendAuthority],
    ) -> BrokerResponse:
        writer: asyncio.StreamWriter | None = None
        written = False
        try:
            async with asyncio.timeout_at(deadline) as total_timeout:
                uri = urlsplit(manifest.destination(path))
                if (
                    self.tls.verify_mode != ssl.CERT_REQUIRED
                    or not self.tls.check_hostname
                    or self.tls.minimum_version < ssl.TLSVersion.TLSv1_2
                ):
                    raise DispatchDenied("verified_broker_tls_required")
                if uri.hostname is None:
                    raise DispatchDenied("destination_forbidden", 403)
                port = uri.port or 443
                addresses = [
                    manifest.address(address)
                    for address in await _resolve_addresses(uri.hostname, port)
                ]
                # Pick only one address. A connection/response failure never causes
                # an automatic second business dispatch, even for repeat-safe work.
                address = sorted(addresses, key=lambda item: ipaddress.ip_address(item).version)[0]
                async with asyncio.timeout(min(3, max(0, deadline - time.monotonic()))):
                    reader, writer = await asyncio.open_connection(
                        address,
                        port,
                        ssl=self.tls,
                        server_hostname=uri.hostname,
                        ssl_handshake_timeout=3,
                        limit=16384,
                    )
                peer = writer.get_extra_info("peername")
                if (
                    not isinstance(peer, tuple)
                    or len(peer) < 2
                    or manifest.address(str(peer[0])) != address
                    or peer[1] != port
                ):
                    raise DispatchDenied("connection_address_mismatch", 403)
                authority = await asyncio.wrap_future(self._start_guard(before_send))
                if authority.expires_at.tzinfo is None:
                    raise DispatchDenied("authority_expired", 403)
                remaining = (authority.expires_at - datetime.now(UTC)).total_seconds()
                deadline = min(deadline, time.monotonic() + remaining)
                total_timeout.reschedule(deadline)
                secret = authority.secret
                if (manifest.secret_handle is None) != (secret is None):
                    raise DispatchDenied("credential_unavailable")
                if secret is not None and (
                    type(secret) is not str
                    or not secret.isascii()
                    or not 1 <= len(secret) <= 8192
                    or any(ord(char) < 33 or ord(char) > 126 for char in secret)
                ):
                    raise DispatchDenied("credential_unavailable")
                if time.monotonic() >= deadline:
                    raise DispatchDenied("authority_expired", 403)
                headers = (
                    f"{manifest.method} {path} HTTP/1.1\r\nHost: {uri.netloc}\r\n"
                    "Connection: close\r\nAccept-Encoding: identity\r\n"
                    f"Content-Type: application/json\r\nContent-Length: {len(content)}\r\n"
                )
                if secret is not None:
                    headers += f"Authorization: Bearer {secret}\r\n"
                written = True
                writer.write(headers.encode("ascii") + b"\r\n" + content)
                await writer.drain()
                return await _response(reader)
        except DispatchDenied:
            raise
        except ServiceFault as error:
            if not written:
                raise DispatchDenied(error.code, error.status) from None
            raise ServiceFault("external_effect_unknown") from None
        except TimeoutError:
            if not written:
                raise DispatchDenied("authority_expired", 403) from None
            raise ServiceFault("external_effect_unknown") from None
        except (
            OSError,
            ValueError,
            IdentityUnavailable,
            asyncio.IncompleteReadError,
            asyncio.LimitOverrunError,
        ):
            raise ServiceFault("external_effect_unknown") from None
        finally:
            if writer is not None:
                writer.close()
                try:
                    async with asyncio.timeout(0.25):
                        await writer.wait_closed()
                except TimeoutError, OSError:
                    pass


async def _response(reader: asyncio.StreamReader) -> BrokerResponse:
    """Accept bounded fixed-length identity responses; unsupported framing fails closed."""
    raw = await reader.readuntil(b"\r\n\r\n")
    if len(raw) > 16384:
        raise ValueError
    lines = raw[:-4].split(b"\r\n")
    status_line = lines.pop(0)
    if re.fullmatch(rb"HTTP/1\.[01] [2-5][0-9]{2}(?: [\x20-\x7e]*)?", status_line) is None:
        raise ValueError
    headers: dict[bytes, bytes] = {}
    if len(lines) > 100:
        raise ValueError
    for line in lines:
        name, separator, value = line.partition(b":")
        name = name.lower()
        if (
            not separator
            or re.fullmatch(rb"[a-z0-9!#$%&'*+.^_`|~-]+", name) is None
            or name in headers
            or any(char < 32 and char != 9 for char in value)
        ):
            raise ValueError
        headers[name] = value.strip()
    length = headers.get(b"content-length", b"")
    if (
        not length.isdigit()
        or len(length) > 7
        or int(length) > 1048576
        or b"transfer-encoding" in headers
        or headers.get(b"content-encoding", b"identity") != b"identity"
    ):
        raise ValueError
    return BrokerResponse(int(status_line.split(b" ")[1]), await reader.readexactly(int(length)))
