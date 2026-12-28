"""A service answer outside the canonical format is refused, and no poll ends the service."""

from __future__ import annotations

import asyncio
import json
import os
import signal
import threading
from pathlib import Path
from types import SimpleNamespace
from typing import Any, cast
from uuid import UUID, uuid4

import httpx2
import pytest
from joserfc.jwk import ECKey, RSAKey

import mycelial.services.server as server
from mycelial.identity import ServiceTokenClient
from mycelial.services.settings import ServiceFault
from mycelial.services.work_client import WorkClient


def _task_view(value: Any) -> dict[str, Any] | None:
    if isinstance(value, dict):
        if {"taskRef", "acceptedTerms", "lifecycle", "executionObservation"} <= value.keys():
            return value
        value = list(value.values())
    if isinstance(value, list):
        for child in value:
            if (found := _task_view(child)) is not None:
                return found
    return None


def _read_task(change: dict[str, Any]) -> dict[str, Any]:
    requester, provider = uuid4(), uuid4()
    view = _task_view(json.loads(Path("docs/contracts/v1/examples.json").read_text()))
    assert view is not None
    view["taskRef"]["agentId"] = str(provider)
    view["requesterAgentId"] = str(requester)
    view["acceptedTerms"]["capabilityRef"]["providerAgentId"] = str(provider)
    view.update(change)

    def respond(call: httpx2.Request) -> httpx2.Response:
        if call.url.path == "/token":
            return httpx2.Response(
                200, json={"access_token": "synthetic", "token_type": "DPoP", "expires_in": 300}
            )
        return httpx2.Response(
            200, content=json.dumps(view).encode(), headers={"content-type": "application/json"}
        )

    transport = httpx2.MockTransport(respond)
    session = ServiceTokenClient(
        "requester",
        "https://identity.test/token",
        RSAKey.generate_key(2048, parameters={"kid": "1"}),
        ECKey.generate_key("P-256"),
        transport=transport,
    )
    client = WorkClient("https://provider.test/", provider, requester, session, transport=transport)
    try:
        return client.task(UUID(view["taskRef"]["taskId"]))
    finally:
        client.close()
        session.close()


def test_an_ordinary_task_answer_is_accepted() -> None:
    assert _read_task({"revision": 2**53 - 1})["revision"] == 2**53 - 1


@pytest.mark.parametrize(
    "change",
    [
        {"revision": 2**53},
        {"revision": 2**70},
        {"outcomeReason": "\ud800"},
        {"outcomeReason": "a\x00b"},
        {"updatedAt": "2026-11-06T12:00:00Z\n"},
    ],
)
def test_an_answer_outside_the_canonical_format_is_refused(change: dict[str, Any]) -> None:
    with pytest.raises(ServiceFault, match="^invalid_service_response$"):
        _read_task(change)


class _Listener:
    def __init__(self, *arguments: Any) -> None:
        pass

    async def accept(self) -> None:
        await asyncio.Event().wait()

    async def close(self) -> None:
        pass


def test_an_unexpected_poll_failure_does_not_end_the_service(
    monkeypatch: pytest.MonkeyPatch, capsys: pytest.CaptureFixture[str]
) -> None:
    calls: list[str] = []
    lock = threading.Lock()

    def step(name: str, error: Exception | None = None) -> Any:
        def poll() -> None:
            with lock:
                calls.append(name)
                done = calls.count("defect") >= 2 and calls.count("healthy") >= 2
            if done:
                os.kill(os.getpid(), signal.SIGTERM)
            if error is not None:
                raise error

        return SimpleNamespace(poll=poll)

    async def run(function: Any, *, control: bool = True) -> Any:
        return await asyncio.to_thread(function)

    monkeypatch.setattr(server, "TLSListener", _Listener)
    monkeypatch.setattr(server, "_configuration", lambda application: None)
    application = cast(Any, SimpleNamespace(capacity=SimpleNamespace(run=run)))
    settings = SimpleNamespace(kind="agent", listen_host="", listen_port=0, control_port=0)
    # A clean return needs SIGTERM; before the change, the first defect raised here.
    asyncio.run(
        asyncio.wait_for(
            server._serve(
                cast(Any, settings),
                (application, application),
                cast(Any, None),
                coordinator=cast(Any, step("defect", ValueError("private value"))),
                publisher=cast(Any, step("healthy")),
            ),
            timeout=10,
        )
    )
    assert calls.count("defect") >= 2 and calls.count("healthy") >= 2
    output = capsys.readouterr().err
    assert output.count("Background step failed") == 1
    assert "(ValueError)" in output and "private value" not in output
