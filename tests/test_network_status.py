"""Verify that one membership answer still proves each approved member once."""

from __future__ import annotations

import json
from contextlib import nullcontext
from types import SimpleNamespace
from typing import Any
from uuid import UUID, uuid4

import pytest

from mycelial.services import network, recovery_membership
from mycelial.services.network import NetworkStore
from mycelial.services.settings import ServiceFault

CALLER, PEER = uuid4(), uuid4()


class _Result:
    def __init__(self, value: Any) -> None:
        self.value = value

    def scalar_one_or_none(self) -> Any:
        return self.value

    def mappings(self) -> _Result:
        return self

    def all(self) -> Any:
        return self.value


class _Connection:
    def execute(self, statement: Any, parameters: dict[str, Any]) -> _Result:
        if "agent" in parameters:
            return _Result("approved")
        return _Result(
            [{"agent_id": item, "state": "approved", "revision": 2} for item in parameters["ids"]]
        )


def _status(monkeypatch: pytest.MonkeyPatch, agents: list[UUID], unpublished: UUID | None) -> Any:
    proven: list[UUID] = []

    def require(_store: Any, _connection: Any, agent: UUID) -> None:
        proven.append(agent)
        if agent == unpublished:
            raise ServiceFault("journal_capture_pending")

    registered = SimpleNamespace(identity=SimpleNamespace(kind="agent"), agent_id=CALLER)
    monkeypatch.setattr(network, "require_schema", lambda *_args, **_options: None)
    monkeypatch.setattr(NetworkStore, "_authorize", lambda *_args: registered)
    monkeypatch.setattr(recovery_membership, "require_membership_publication", require)
    store: Any = object.__new__(NetworkStore)
    store.network = uuid4()
    pool = SimpleNamespace(begin=lambda: nullcontext(_Connection()))
    store.store = SimpleNamespace(pools=SimpleNamespace(ordinary=pool))
    body = {"queryId": str(uuid4()), "agentIds": [str(agent) for agent in agents]}
    result = store.status(SimpleNamespace(), json.dumps(body).encode())
    return proven, [row["state"] for row in result["members"]]


@pytest.mark.parametrize("agents", [[CALLER], [CALLER, PEER], [PEER]])
def test_the_caller_and_each_approved_member_are_proven_once(
    monkeypatch: pytest.MonkeyPatch, agents: list[UUID]
) -> None:
    proven, states = _status(monkeypatch, agents, None)
    assert sorted(proven) == sorted({CALLER, *agents})
    assert states == ["approved"] * len(agents)


@pytest.mark.parametrize("unpublished", [CALLER, PEER])
def test_one_unpublished_member_denies_the_answer(
    monkeypatch: pytest.MonkeyPatch, unpublished: UUID
) -> None:
    with pytest.raises(ServiceFault, match="journal_capture_pending"):
        _status(monkeypatch, [CALLER, PEER], unpublished)
