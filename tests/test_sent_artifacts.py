"""A sender gets only its own bytes back, one download at a time."""

from __future__ import annotations

from contextlib import nullcontext
from types import SimpleNamespace
from typing import Any, cast
from uuid import UUID, uuid4

import pytest

from mycelial.services import received_transfer
from mycelial.services.received_transfer import ReceivedTransfers
from mycelial.services.settings import ServiceFault

SENDER, PROVIDER, THIRD = uuid4(), uuid4(), uuid4()


class Reader:
    """Give six bytes in two chunks after a guard check for each."""

    row = {"size_bytes": 6}

    def __init__(self, guard: Any) -> None:
        self.guard, self.closed = guard, False

    def read(self) -> bytes:
        self.guard()
        return b"abc"

    def close(self) -> None:
        self.closed = True


def transfers(
    monkeypatch: pytest.MonkeyPatch, artifact: UUID, authorities: list[UUID]
) -> tuple[ReceivedTransfers, dict[str, Any]]:
    task = uuid4()
    task_row = {"requester_id": SENDER, "record": {"lifecycle": "open"}}
    row = {
        "origin_metadata": {
            "received": {
                "senderAgentId": str(SENDER),
                "taskId": str(task),
                "sourceRef": {"ownerAgentId": str(SENDER), "artifactId": str(uuid4())},
            }
        },
        "manifest": {
            "retention": {
                "originRefs": [
                    {"authorityAgentId": str(authority), "artifactId": str(uuid4())}
                    for authority in authorities
                ]
                + [{"authorityAgentId": str(PROVIDER), "artifactId": str(artifact)}]
            }
        },
    }
    result = SimpleNamespace(
        mappings=lambda: SimpleNamespace(one_or_none=lambda: dict(task_row)),
    )
    connection = SimpleNamespace(execute=lambda *args: result)
    store = SimpleNamespace(
        settings=SimpleNamespace(instance_id=str(PROVIDER)),
        pools=SimpleNamespace(ordinary=SimpleNamespace(begin=lambda: nullcontext(connection))),
    )
    receiver = SimpleNamespace(
        store=store,
        artifacts=SimpleNamespace(
            _row=lambda connection, name: row, _available=lambda connection, name: row
        ),
        task_authority=lambda connection, task: None,
        open_for_task=lambda task, source, guard: Reader(guard),
    )
    monkeypatch.setattr(received_transfer, "require_peer", lambda *args: args[2])
    return ReceivedTransfers(cast(Any, receiver)), task_row


def test_sender_gets_its_bytes_until_the_task_ends(monkeypatch: pytest.MonkeyPatch) -> None:
    artifact = uuid4()
    files, task = transfers(monkeypatch, artifact, [SENDER])
    download = files.sent_content(cast(Any, SENDER), artifact)
    assert download.first == download.read() == b"abc"
    # One peer download at a time.
    with pytest.raises(ServiceFault, match="busy"):
        files.sent_content(cast(Any, SENDER), artifact)
    task["record"] = {"lifecycle": "cancelled"}
    with pytest.raises(ServiceFault, match="not_found"):
        download.read()
    download.close()
    download.close()
    # Refusals do not keep the place, and a second close does not make a second place.
    for _ in range(2):
        with pytest.raises(ServiceFault, match="not_found"):
            files.sent_content(cast(Any, SENDER), artifact)
    assert files._download.acquire(blocking=False)
    assert not files._download.acquire(blocking=False)


@pytest.mark.parametrize("authorities", [[THIRD], [SENDER, THIRD], [SENDER, PROVIDER], []])
def test_bytes_that_involve_another_authority_need_a_new_disclosure(
    monkeypatch: pytest.MonkeyPatch, authorities: list[UUID]
) -> None:
    artifact = uuid4()
    files, _ = transfers(monkeypatch, artifact, authorities)
    with pytest.raises(ServiceFault, match="disclosure_required"):
        files.sent_content(cast(Any, SENDER), artifact)


@pytest.mark.parametrize("caller", [THIRD, PROVIDER])
def test_another_member_gets_the_answer_for_an_unknown_file(
    monkeypatch: pytest.MonkeyPatch, caller: UUID
) -> None:
    artifact = uuid4()
    files, _ = transfers(monkeypatch, artifact, [SENDER])

    def damaged(*args: Any) -> None:
        raise ServiceFault("artifact_storage_unavailable")

    # Neither a damaged file nor a download that runs gives this caller another answer.
    cast(Any, files.received.artifacts)._available = damaged
    assert files._download.acquire(blocking=False)
    for call in (files.sent_manifest, files.sent_content):
        with pytest.raises(ServiceFault, match="not_found"):
            call(cast(Any, caller), artifact)
