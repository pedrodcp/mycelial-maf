"""Lose or time the answers of real HTTPS requests, outside the service."""

from __future__ import annotations

import ssl
import threading
import time

import httpx2


class LossyTransport(httpx2.AsyncBaseTransport):
    """Send each request to the real service, and drop the next ``lose`` complete answers.

    Transports that share a barrier send their next complete requests at the same moment.
    """

    def __init__(self, tls: ssl.SSLContext, *, together: threading.Barrier | None = None) -> None:
        """Verify the service with the caller's own certificate rules."""
        self._tls, self.together = tls, together
        self.sent = self.answered = 0.0
        self.lose = 0
        self.lost: list[int] = []

    async def handle_async_request(self, request: httpx2.Request) -> httpx2.Response:
        """Read the whole answer first, so the service has ended its work before the loss."""
        async with httpx2.AsyncHTTPTransport(verify=self._tls, trust_env=False) as transport:
            together, self.together = self.together, None
            if together is not None:
                # Each request has its own thread and event loop, so this wait stops no other one.
                together.wait(timeout=5)
            self.sent = time.monotonic()
            response = await transport.handle_async_request(request)
            content = await response.aread()
            self.answered = time.monotonic()
        if self.lose:
            self.lose -= 1
            self.lost.append(response.status_code)
            raise httpx2.ReadError("answer_lost", request=request)
        return httpx2.Response(
            response.status_code, headers=response.headers, content=content, request=request
        )
