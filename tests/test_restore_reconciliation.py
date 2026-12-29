"""A live answer confirms a restored member only when it cannot be older."""

from __future__ import annotations

from types import SimpleNamespace
from typing import Any, cast
from uuid import UUID, uuid4

import pytest

from mycelial.identity import IdentityDenied
from mycelial.services.restore_reconciliation import QUERY_AGENTS, _judge, _query, _Restored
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
