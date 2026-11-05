"""Bound TLS transport for exact configured identity endpoints."""

from __future__ import annotations

import ssl
import time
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
        self, tls: ssl.SSLContext | None = None, transport: httpx2.BaseTransport | None = None
    ) -> None:
        """Create a verified, bounded pool; transport injection is for the compatibility harness."""
        self.client = httpx2.Client(
            verify=tls or ssl.create_default_context(),
            transport=transport,
            trust_env=False,
            follow_redirects=False,
            timeout=httpx2.Timeout(2, pool=1),
            limits=httpx2.Limits(max_connections=4, max_keepalive_connections=2),
        )

    def close(self) -> None:
        """Release this adapter's bounded connection pool."""
        self.client.close()

    def request(
        self,
        method: str,
        uri: str,
        *,
        data: dict[str, str] | None = None,
        headers: dict[str, str] | None = None,
    ) -> IdentityResponse:
        """Read one bounded JSON response; errors contain no response or credential material."""
        deadline = time.monotonic() + 5
        try:
            with self.client.stream(
                method, uri, data=data, headers={"Accept-Encoding": "identity", **(headers or {})}
            ) as response:
                if (
                    len(response.headers.raw) > 100
                    or sum(len(k) + len(v) for k, v in response.headers.raw) > 16384
                    or response.headers.get("content-encoding", "identity") != "identity"
                    or len(response.headers.get_list("dpop-nonce")) > 1
                ):
                    raise IdentityDenied("identity_response_invalid")
                body = bytearray()
                for chunk in response.iter_bytes():
                    body.extend(chunk)
                    if len(body) > 65536 or time.monotonic() > deadline:
                        raise IdentityDenied("identity_response_limit")
                return IdentityResponse(
                    response.status_code, response.headers, load_object(bytes(body))
                )
        except httpx2.HTTPError, ValueError, UnicodeError, RecursionError:
            raise IdentityDenied("identity_endpoint_unavailable") from None
