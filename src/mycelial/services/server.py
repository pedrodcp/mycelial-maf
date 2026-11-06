"""Run one TLS Uvicorn process with bounded request and shutdown lifetimes."""

from __future__ import annotations

import asyncio
import logging

import uvicorn
from uvicorn.protocols.http.h11_impl import H11Protocol

from mycelial.services.database import DatabasePools
from mycelial.services.http import create_app
from mycelial.services.runtime import ServiceRuntime
from mycelial.services.settings import ServiceSettings
from mycelial.services.store import ControlStore


class DeadlineH11Protocol(H11Protocol):
    """Bound slow header/body senders without resetting the deadline on every byte."""

    _deadline: asyncio.TimerHandle | None = None

    def connection_made(self, transport: asyncio.BaseTransport) -> None:
        """Start the first total request deadline after TLS establishment."""
        if not isinstance(transport, asyncio.Transport):
            raise TypeError("http_transport_required")
        super().connection_made(transport)
        self._arm_deadline()

    def _arm_deadline(self) -> None:
        if self._deadline is not None:
            self._deadline.cancel()
        self._deadline = self.loop.call_later(10, self.transport.close)

    def on_response_complete(self) -> None:
        """Apply the same fixed bound to the next keep-alive request."""
        super().on_response_complete()
        self._arm_deadline()

    def connection_lost(self, exc: Exception | None) -> None:
        """Cancel timers when the transport has ended."""
        if self._deadline is not None:
            self._deadline.cancel()
        super().connection_lost(exc)


def serve(settings: ServiceSettings) -> None:
    """Check required authority/TLS before binding; never auto-migrate or log raw HTTP."""
    pools = DatabasePools(settings.database, settings.kind)
    runtime = ServiceRuntime(settings, ControlStore(pools, settings))
    application = create_app(runtime)
    try:
        runtime.startup()
        # Access/exception traces can contain private URL/header/context data.
        # The bounded ingress fault log owns safe request-independent categories.
        for name in ("uvicorn.error", "uvicorn.access", "uvicorn.asgi"):
            logging.getLogger(name).disabled = True
        config = uvicorn.Config(
            application,
            host=settings.listen_host,
            port=settings.listen_port,
            workers=1,
            http=DeadlineH11Protocol,
            ws="none",
            proxy_headers=False,
            server_header=False,
            access_log=False,
            log_config=None,
            log_level="critical",
            ssl_certfile=settings.tls_certificate,
            ssl_keyfile=settings.tls_private_key,
            limit_concurrency=32 if settings.kind == "agent" else 128,
            backlog=32,
            timeout_keep_alive=2,
            timeout_graceful_shutdown=10,
            h11_max_incomplete_event_size=16384,
        )
        uvicorn.Server(config).run()
    finally:
        application.close()
        pools.close()
