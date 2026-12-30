"""A live answer confirms a restored member only when it cannot be older."""

from __future__ import annotations

from dataclasses import replace
from datetime import UTC, datetime, timedelta
from types import SimpleNamespace
from typing import Any, cast
from uuid import UUID, uuid4

import pytest

from mycelial.identity import IdentityDenied
from mycelial.services import restore_reconciliation
from mycelial.services.restore_reconciliation import (
    MAX_SUBJECTS,
    QUERY_AGENTS,
    EffectAnswer,
    SentAction,
    _Allocation,
    _bounded,
    _Child,
    _judge,
    _judge_allocation,
    _judge_child,
    _judge_copy,
    _judge_effect,
    _query,
    _Restored,
    reconcile_configuration_copies,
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


def test_a_configuration_copy_keeps_its_original_owner_and_clocks() -> None:
    now = datetime.now(UTC)
    past, soon, later = (now + timedelta(hours=value) for value in (-1, 1, 2))
    owner, recipient = str(uuid4()), str(uuid4())
    copy = {
        "source_owner_id": owner,
        "recipient_principal_id": recipient,
        "source_collected_at": past.isoformat(),
        "source_original_delete_by": later.isoformat(),
        "effective_delete_by": later.isoformat(),
    }
    live: dict[str, Any] = {
        "originalOwnerId": owner,
        "recipientPrincipalId": recipient,
        "originalCollectedAt": past.isoformat().replace("+00:00", "Z"),
        "originalDeleteBy": later.isoformat(),
        "deleteBy": soon.isoformat(),
        "state": "active",
    }
    unknown = dict.fromkeys(("originalCollectedAt", "originalDeleteBy", "deleteBy"))
    assert _judge_copy(copy, live) == ("confirmed", "copy_active")
    for change, reason in (
        ({"originalOwnerId": str(uuid4())}, "owner_changed"),
        ({"recipientPrincipalId": str(uuid4())}, "recipient_conflict"),
        ({"originalCollectedAt": now.isoformat()}, "clock_conflict"),
        ({"originalDeleteBy": soon.isoformat()}, "clock_conflict"),
        ({**unknown, "state": "quarantined"}, "clock_unknown"),
        ({"state": "expired"}, "copy_expired"),
        ({"deleteBy": now.isoformat()}, "copy_expired"),
        ({"state": "quarantined"}, "copy_not_active"),
        ({"state": "policy_sync_required"}, "copy_not_active"),
    ):
        assert _judge_copy(copy, live | change) == ("contradicted", reason)
    shorter = copy | {"effective_delete_by": now.isoformat()}
    assert _judge_copy(shorter, live) == ("contradicted", "copy_expired")
    legacy = copy | {"source_collected_at": None}
    assert _judge_copy(legacy, live) == ("contradicted", "clock_unknown")


def test_each_copy_is_asked_only_at_its_own_configured_owner(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    answered, silent, missing = uuid4(), uuid4(), uuid4()

    def copy(agent: UUID) -> dict[str, Any]:
        reference = {"name": "copy", "version": "1", "sha256": "a" * 64}
        return {"body_id": str(uuid4()), "agent_id": str(agent), "source_owner_id": "o"} | reference

    copies = [copy(answered), copy(silent), copy(missing), copy(answered)]
    network, asked, stored = str(uuid4()), [], {}

    def bounds(request: dict[str, Any], **_: Any) -> dict[str, Any]:
        asked.append(request)
        return {"originalOwnerId": "another"}

    def refused(request: dict[str, Any], **_: Any) -> dict[str, Any]:
        raise ServiceFault("definition_unavailable", 404)

    def owner(agent: UUID, read: Any) -> Any:
        return SimpleNamespace(agent=agent, base=f"https://{agent}/", retention=read)

    monkeypatch.setattr(
        restore_reconciliation,
        "_copies",
        lambda settings: (uuid4(), "b" * 64, network, copies, {copies[3]["body_id"]}),
    )
    monkeypatch.setattr(
        restore_reconciliation,
        "_store",
        lambda *values: stored.update(
            {str(row.subject): (row.outcome, row.reason) for row in values[-1]}
        ),
    )
    monkeypatch.setattr(
        restore_reconciliation, "inspect_live_observations", lambda *_: {"items": []}
    )
    owners = {answered: owner(answered, bounds), silent: owner(silent, refused)}
    reconcile_configuration_copies(cast(Any, None), owners)
    assert list(stored.values()) == [
        ("contradicted", "owner_changed"),
        ("unavailable", "owner_unavailable"),
        ("unavailable", "owner_not_configured"),
        ("contradicted", "restored_quarantine"),
    ]
    reference = {"name": "copy", "version": "1", "sha256": "a" * 64}
    assert asked == [{"networkId": network, "configurationRef": reference}]
    with pytest.raises(ServiceFault, match="restore_reconciliation_mismatch"):
        reconcile_configuration_copies(cast(Any, None), {silent: owners[answered]})


def test_a_unit_is_judged_only_by_the_request_that_it_paid_for() -> None:
    requester, request, unit, task = uuid4(), uuid4(), uuid4(), str(uuid4())
    binding = {"requestId": str(request), "operationId": "summarize", "completeBy": "later"}
    terms = {**binding, "requestUnitRef": {"allocationId": str(unit)}}
    decision: dict[str, Any] = {"decision": "accepted", "acceptedTerms": terms}
    decision["taskRef"] = {"taskId": task}
    asked: list[tuple[UUID, UUID | None]] = []

    def read(identifier: UUID, *, requester: UUID | None = None) -> dict[str, Any]:
        asked.append((identifier, requester))
        return decision

    client = cast(
        Any, SimpleNamespace(request=read, task=lambda _: _view("completed", "completed"))
    )
    held = _Allocation(unit, uuid4(), requester, binding, task)
    assert _judge_allocation(client, held) == ("confirmed", "child_settled")
    assert asked == [(request, requester)]
    # Another unit, other terms or another task never settle this unit.
    conflict = ("contradicted", "identity_conflict")
    assert _judge_allocation(client, replace(held, action=uuid4())) == conflict
    changed = replace(held, binding={**binding, "operationId": "translate"})
    assert _judge_allocation(client, changed) == conflict
    assert _judge_allocation(client, replace(held, task=str(uuid4()))) == conflict
    decision["decision"] = "pending"
    assert _judge_allocation(client, held) == ("contradicted", "request_open")
    decision["decision"] = "expired"
    assert _judge_allocation(client, held) == conflict
    assert _judge_allocation(client, replace(held, task=None)) == ("confirmed", "never_accepted")


def test_a_run_that_cannot_ask_about_every_open_subject_is_refused() -> None:
    assert len(_bounded([0] * MAX_SUBJECTS)) == MAX_SUBJECTS
    with pytest.raises(ServiceFault, match="restore_reconciliation_limit"):
        _bounded([0] * (MAX_SUBJECTS + 1))
