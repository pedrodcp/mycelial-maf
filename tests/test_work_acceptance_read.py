"""A request read resumes a committed acceptance publication instead of failing open or racing.

The provider commits an acceptance before it publishes the acceptance relay.
A requester poll that lands in that window must not receive a transient 503
for a committed decision: the read resumes exactly that publication (custody
only) and re-reads. Unavailable custody still denies with explicit pending proof.
"""

from __future__ import annotations

from typing import Any, cast
from uuid import UUID, uuid4

import pytest

import mycelial.services.work as work_module
from mycelial.services.recovery_child_change_types import provider_decision_subject
from mycelial.services.settings import ServiceFault
from mycelial.services.work import _AcceptancePublicationPending
from tests.test_child_capture_work import FakeCapture, _work


def _accepted(requester: UUID, request: UUID) -> dict[str, Any]:
    return {
        "requestId": str(request),
        "requesterAgentId": str(requester),
        "revision": 2,
        "updatedAt": "2026-11-21T12:00:00Z",
        "decidedAt": "2026-11-21T12:00:00Z",
        "decision": "accepted",
        "taskRef": {"agentId": str(uuid4()), "taskId": str(uuid4())},
    }


def _scripted(work: Any, outcomes: list[Any]) -> list[tuple[Any, ...]]:
    calls: list[tuple[Any, ...]] = []

    def read(*args: Any) -> dict[str, Any]:
        calls.append(args)
        outcome = outcomes.pop(0)
        if isinstance(outcome, BaseException):
            raise outcome
        return cast(dict[str, Any], outcome)

    work._request_decision = read
    return calls


def test_pending_publication_is_resumed_once_then_the_committed_decision_is_returned(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    work = _work(FakeCapture())
    requester, request = uuid4(), uuid4()
    decision = _accepted(requester, request)
    reads = _scripted(work, [_AcceptancePublicationPending(requester), dict(decision)])
    published: list[tuple[Any, UUID, UUID]] = []
    monkeypatch.setattr(
        work_module,
        "publish_acceptance",
        lambda store, sender, identifier: published.append((store, sender, identifier)),
    )
    assert work.request(cast(Any, None), request) == decision
    # Exactly the committed relay of this requester is published, then re-read.
    assert published == [(work.store, requester, request)]
    assert len(reads) == 2


def test_publication_still_pending_after_the_retry_denies_with_explicit_pending_proof(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    work = _work(FakeCapture())
    requester, request = uuid4(), uuid4()
    _scripted(
        work,
        [_AcceptancePublicationPending(requester), _AcceptancePublicationPending(requester)],
    )
    monkeypatch.setattr(work_module, "publish_acceptance", lambda *args: None)
    with pytest.raises(ServiceFault, match="^journal_capture_pending$"):
        work.request(cast(Any, None), request)


def test_unavailable_custody_during_the_resume_is_not_masked(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    work = _work(FakeCapture())
    requester, request = uuid4(), uuid4()
    reads = _scripted(
        work, [_AcceptancePublicationPending(requester), _accepted(requester, request)]
    )

    def unavailable(*args: Any) -> None:
        raise ServiceFault("journal_unavailable")

    monkeypatch.setattr(work_module, "publish_acceptance", unavailable)
    with pytest.raises(ServiceFault, match="^journal_unavailable$"):
        work.request(cast(Any, None), request)
    # The decision is never returned without its proof.
    assert len(reads) == 1


def test_an_accepted_decision_still_requires_its_n3_terminal_after_the_resume(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    capture = FakeCapture()
    work = _work(capture)
    requester, request = uuid4(), uuid4()
    _scripted(work, [_AcceptancePublicationPending(requester), _accepted(requester, request)])
    monkeypatch.setattr(work_module, "publish_acceptance", lambda *args: None)
    capture.gaps.add(("work_tasks", provider_decision_subject(requester, request)))
    with pytest.raises(ServiceFault, match="^journal_capture_pending$"):
        work.request(cast(Any, None), request)
