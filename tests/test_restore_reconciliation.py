"""A live answer confirms a restored member only when it cannot be older."""

from __future__ import annotations

from dataclasses import replace
from datetime import UTC, datetime, timedelta
from types import SimpleNamespace
from typing import Any, cast
from uuid import UUID, uuid4

import pytest

from mycelial.identity import IdentityDenied
from mycelial.services.restore_reconciliation import (
    QUERY_AGENTS,
    EffectAnswer,
    SentAction,
    _Child,
    _judge,
    _judge_child,
    _judge_effect,
    _query,
    _Restored,
)
from mycelial.services.settings import ServiceFault


@pytest.mark.parametrize(
    ("restored", "live", "outcome", "reason"),
    [
        ((3, "approved", False), (3, "approved"), "confirmed", "member_approved"),
        ((3, "approved", False), (5, "approved"), "confirmed", "member_approved"),
        ((3, "suspended", True), (4, "approved"), "confirmed", "member_approved"),
        ((3, "approved", True), (3, "approved"), "contradicted", "restored_denial"),
        ((3, "approved", False), (2, "approved"), "contradicted", "authority_older_than_restore"),
        ((3, "suspended", True), (3, "approved"), "contradicted", "revision_conflict"),
        ((3, "approved", False), (4, "suspended"), "contradicted", "member_not_approved"),
        ((3, "approved", False), (0, "unknown"), "contradicted", "member_unknown"),
        ((0, "unknown", False), (0, "unknown"), "contradicted", "member_unknown"),
        ((0, "unknown", False), (1, "requested"), "contradicted", "member_not_approved"),
        ((0, "unknown", False), (2, "approved"), "confirmed", "member_approved"),
    ],
)
def test_only_a_current_approval_confirms(
    restored: tuple[int, str, bool], live: tuple[int, str], outcome: str, reason: str
) -> None:
    agent = uuid4()
    answer: Any = {"agentId": str(agent), "revision": live[0], "state": live[1]}
    assert _judge(_Restored(agent, *restored), answer) == (outcome, reason)


@pytest.mark.parametrize("fault", [ServiceFault("forbidden", 403), IdentityDenied()])
def test_one_failed_group_leaves_the_other_answers(fault: Exception) -> None:
    members = [_Restored(uuid4(), 1, "approved", False) for _ in range(QUERY_AGENTS + 1)]
    asked: list[UUID] = []

    def status(agents: list[UUID], *, query_id: UUID) -> Any:
        asked.append(query_id)
        if len(asked) == 1:
            raise fault
        rows = [{"agentId": str(agent), "revision": 1, "state": "approved"} for agent in agents]
        return {"checkedAt": "2026-12-29T00:00:00Z", "members": rows}

    result = _query(cast(Any, SimpleNamespace(status=status)), members)
    assert [value.subject for value in result] == [member.agent for member in members]
    assert {value.outcome for value in result[:QUERY_AGENTS]} == {"unavailable"}
    assert all(value.revision is None for value in result[:QUERY_AGENTS])
    assert (result[-1].outcome, result[-1].revision) == ("confirmed", 1)
    # Each group has its own query, and a failed one is not sent again.
    assert len(set(asked)) == len(asked) == 2 and result[-1].query == asked[1]


def _view(
    lifecycle: str, execution: str, effect: str | None = "none", children: str = "none"
) -> Any:
    view: dict[str, Any] = {
        "lifecycle": lifecycle,
        "executionObservation": {"state": execution},
        "cancellation": {"state": "none", "childrenStopState": children},
    }
    return view if effect is None else view | {"externalEffectState": effect}


@pytest.mark.parametrize(
    ("decision", "known", "view", "outcome", "reason"),
    [
        ("pending", False, None, "contradicted", "request_open"),
        ("declined", False, None, "confirmed", "never_accepted"),
        ("expired", False, None, "confirmed", "never_accepted"),
        # The restored record names a task, so a later "never" cannot be true.
        ("withdrawn", True, None, "contradicted", "identity_conflict"),
        ("accepted", True, _view("completed", "completed"), "confirmed", "child_settled"),
        ("accepted", False, _view("completed", "completed"), "confirmed", "child_settled"),
        ("accepted", True, _view("open", "running"), "contradicted", "child_active"),
        ("accepted", True, _view("completed", "unknown"), "contradicted", "child_active"),
        (
            "accepted",
            True,
            _view("completed", "completed", children="unconfirmed"),
            "contradicted",
            "child_active",
        ),
        (
            "accepted",
            True,
            _view("completed", "completed", "unknown"),
            "contradicted",
            "child_effect_unknown",
        ),
        (
            "accepted",
            True,
            _view("failed", "stopped", None),
            "contradicted",
            "child_effect_unknown",
        ),
    ],
)
def test_a_child_is_settled_only_by_its_own_peer_record(
    decision: str, known: bool, view: Any, outcome: str, reason: str
) -> None:
    task, request = str(uuid4()), uuid4()

    def read_request(identifier: UUID) -> Any:
        assert identifier == request
        answer: dict[str, Any] = {"decision": decision}
        return answer | {"taskRef": {"taskId": task}} if decision == "accepted" else answer

    def read_task(identifier: UUID) -> Any:
        assert str(identifier) == task and view is not None
        return view

    # The client has only the two read operations, so a send would fail this test.
    client = cast(Any, SimpleNamespace(request=read_request, task=read_task))
    child = _Child(uuid4(), uuid4(), request, task if known else None)
    assert _judge_child(client, child) == (outcome, reason)
    if decision == "accepted" and known:
        other = _Child(child.action, child.provider, request, str(uuid4()))
        assert _judge_child(client, other) == ("contradicted", "identity_conflict")


def test_an_effect_needs_one_answer_about_the_exact_action() -> None:
    now = datetime.now(UTC)
    action = SentAction(uuid4(), "a" * 64, now - timedelta(minutes=1))

    def answer(effect: Any, **changed: Any) -> EffectAnswer:
        return replace(
            EffectAnswer(action.action_id, action.request_sha256, effect, now), **changed
        )

    applied, absent, unknown = answer("applied"), answer("not_applied"), answer("unknown")
    invalid = ("unavailable", "effect_answer_invalid")
    assert _judge_effect(action, [applied, unknown]) == ("confirmed", "effect_applied")
    assert _judge_effect(action, [absent]) == ("confirmed", "effect_not_applied")
    assert _judge_effect(action, []) == ("unavailable", "effect_unknown")
    assert _judge_effect(action, [unknown]) == ("unavailable", "effect_unknown")
    assert _judge_effect(action, [applied, absent]) == ("contradicted", "effect_conflict")
    for other in (answer("applied", action_id=uuid4()), answer("applied", request_sha256="b" * 64)):
        assert _judge_effect(action, [applied, other]) == ("contradicted", "identity_conflict")
    for observed in (now - timedelta(hours=1), now + timedelta(hours=1)):
        assert _judge_effect(action, [answer("applied", observed_at=observed)]) == invalid
    assert _judge_effect(action, [answer("sent")]) == invalid
