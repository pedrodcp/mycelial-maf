"""Contention, restart, source loss and the history bound of requester child changes (ticket 46).

Covers R1/R2 contention and exact retry after restart, R1/R3 source loss after
the owning SQL committed and before publication, and the S5 bounded history
scan. Runs only with ``MYCELIAL_RECOVERY_CHILD_INTEGRATION=1`` on Linux,
against the installed requester (the in-container SDK driver,
``tools.recovery_requester_fixture``), actual OAuth/DPoP peers, TLS PostgreSQL
and the root's independent custody, as in
``test_recovery_child_requester_postgres.py``.

The source "process" of a requester change is the driver that runs the SDK as
the service UID. Its fault points end that process at a fixed custody
boundary (``os._exit``), so a later driver is a fresh source after restart.
"""

from __future__ import annotations

import os
import platform
import time
from concurrent.futures import ThreadPoolExecutor
from typing import Any
from uuid import UUID

import pytest
from sqlalchemy import text

from mycelial.services.recovery_child_changes import MAX_HISTORY_SUBJECTS
from mycelial.services.settings import ServiceFault
from tests.integration.test_recovery_history_work_postgres import CAPTURED, _setup
from tests.integration.test_work_postgres import WorkEnvironment
from tests.integration.test_work_postgres import allocation_case as allocation_case
from tests.integration.test_work_postgres import authority_environment as authority_environment
from tests.integration.test_work_postgres import disclosure_environment as disclosure_environment
from tests.integration.test_work_postgres import work_environment as work_environment
from tools.recovery_journal_records_fixture import read_record_page
from tools.recovery_requester_fixture import requester_call

pytestmark = [
    pytest.mark.acceptance("A55", "A77", "A82"),
    pytest.mark.skipif(
        os.environ.get("MYCELIAL_RECOVERY_CHILD_INTEGRATION") != "1"
        or platform.system() != "Linux",
        reason="requires installed requester, real OAuth peers, TLS PostgreSQL, and custody",
    ),
]

# A caller that lost the race for the same deterministic attempt is refused: as
# a conflict when it observes the winner's committed row, or as the bounded
# (1 s) lock wait's retryable ``storage_unavailable`` while the winner's owning
# transaction still holds the row. It never creates a second attempt or intent;
# the assertions below check that and that its exact repeat sees the winner.
LOST_RACE = {("conflict", 409), ("journal_conflict", 409), ("storage_unavailable", 503)}
# A contending retry may also observe the winner's new attempt already pending.
LOST_RETRY = LOST_RACE | {("retry_unavailable", 409)}


def _relays(e: WorkEnvironment, operation: str | None = None) -> list[dict[str, Any]]:
    """Return the root's work_attempts relays in commit order."""
    with e.disclosure.case[0].operator.begin() as connection:
        rows = connection.execute(
            text(
                "SELECT change_id,subject,capsule->'plan'->>'operation' AS operation,"
                "capsule->'after' AS after,terminal_receipt IS NOT NULL AS published "
                "FROM control.recovery_child_changes WHERE family='work_attempts' "
                "ORDER BY ordinal"
            )
        ).mappings()
        relays = [dict(row) for row in rows]
    return [row for row in relays if operation is None or row["operation"] == operation]


def _attempts(e: WorkEnvironment, operation: str) -> list[dict[str, Any]]:
    with e.disclosure.case[0].operator.begin() as connection:
        rows = connection.execute(
            text(
                "SELECT action_id,request_id,record FROM control.work_attempts "
                "WHERE operation_id=:operation ORDER BY created_at,action_id"
            ),
            {"operation": UUID(operation)},
        ).mappings()
        return [dict(row) for row in rows]


def _search(e: WorkEnvironment, operation: str) -> dict[str, Any]:
    with e.disclosure.case[0].operator.begin() as connection:
        record = connection.execute(
            text("SELECT record FROM control.work_searches WHERE operation_id=:operation"),
            {"operation": UUID(operation)},
        ).scalar_one()
    assert isinstance(record, dict)
    return record


def _custody(e: WorkEnvironment, change: str) -> tuple[list[Any], list[Any]]:
    """Return the independent intent and terminal records of one child change.

    Reads the root's whole custody prefix through the public reader SDK in
    bounded pages; a refused page fails with its safe error code.
    """
    journal = e.recovery_journal
    assert journal is not None
    records: list[Any] = []
    after = 0
    for _ in range(256):
        page = read_record_page(journal, after_sequence=after, limit=16)
        assert "records" in page, page
        if not page["records"]:
            break
        records.extend(entry["record"] for entry in page["records"])
        after = page["records"][-1]["record"]["sequence"]
    else:
        raise AssertionError("custody_prefix_too_long")
    selected = [
        record for record in records if record["data"].get("plan", {}).get("changeId") == change
    ]
    intents = [record for record in selected if record["phase"] == "intent"]
    commits = [record for record in selected if record["phase"] == "commit"]
    return intents, commits


def _race(e: WorkEnvironment, request: dict[str, Any]) -> list[dict[str, Any]]:
    """Start two separate source processes that release the same call together.

    Each driver builds its own SDK, pools and credentials, then waits for one
    shared wall-clock instant. A driver that was not ready before it exits
    (``SystemExit(10)``) and fails the call, so both racers really overlap.
    """
    base = e.disclosure.case[0]
    timed = request | {"releaseAt": time.time() + 15}
    with ThreadPoolExecutor(2) as pool:
        results = list(
            pool.map(
                lambda _: requester_call(base.fixture, base.service_container, timed), range(2)
            )
        )
    for result in results:
        assert 0 <= result.pop("releasedLate") < 1, results
    return results


def _wait_retry_delay(seconds: float = 3.0) -> None:
    # retryBaseSeconds * 2**attemptsUsed after the first dispatch; never a product change.
    time.sleep(seconds)


@pytest.mark.parametrize("authority_environment", ["child_contention"], indirect=True)
@pytest.mark.parametrize("work_environment", [CAPTURED], indirect=True)
def test_concurrent_starts_and_retries_bind_one_attempt_and_one_authorization(
    work_environment: WorkEnvironment,
) -> None:
    e = work_environment
    base = e.disclosure.case[0]
    request = _setup(e)
    results = raced = _race(e, request)
    accepted = [result for result in results if result.get("state") == "accepted"]
    assert accepted, raced
    assert all(
        result in accepted or (result.get("error"), result.get("status")) in LOST_RACE
        for result in results
    ), raced
    # The caller that lost the race repeats exactly and sees the same attempt.
    again = requester_call(base.fixture, base.service_container, request | {"advance": True})
    assert again == accepted[0]
    attempts = _attempts(e, request["operationId"])
    assert len(attempts) == 1
    started = _relays(e, "attempt_started")
    assert len(started) == 1 and started[0]["published"]
    assert started[0]["subject"] == attempts[0]["action_id"]
    intents, commits = _custody(e, str(started[0]["change_id"]))
    assert len(intents) == 1 and len(commits) == 1
    first = _search(e, request["operationId"])
    assert first["attemptsUsed"] == 1 and first["requestCount"] == 1

    _wait_retry_delay()
    results = retried = _race(e, request | {"retry": str(attempts[0]["request_id"])})
    accepted = [result for result in results if result.get("state") == "accepted"]
    assert accepted, retried
    assert all(
        result in accepted or (result.get("error"), result.get("status")) in LOST_RETRY
        for result in results
    ), retried
    assert len({result["taskRef"]["taskId"] for result in accepted}) == 1
    authorized = _relays(e, "attempt_retry_authorized")
    assert len(authorized) == 1 and authorized[0]["published"], authorized
    assert authorized[0]["subject"] == attempts[0]["action_id"]
    assert authorized[0]["after"]["search"]["retryOf"] == str(attempts[0]["request_id"])
    intents, commits = _custody(e, str(authorized[0]["change_id"]))
    assert len(intents) == 1 and len(commits) == 1
    following = _attempts(e, request["operationId"])
    assert len(following) == 2 and following[0] == attempts[0] | {"record": following[0]["record"]}
    assert len(_relays(e, "attempt_started")) == 2
    search = _search(e, request["operationId"])
    assert search["requestCount"] == 2 and search["attemptsUsed"] == 2
    assert search["retryOf"] == str(attempts[0]["request_id"])
    assert search["retryStartedAt"] == authorized[0]["after"]["search"]["retryStartedAt"]


@pytest.mark.parametrize("authority_environment", ["child_restart"], indirect=True)
@pytest.mark.parametrize("work_environment", [CAPTURED], indirect=True)
def test_exact_retry_after_restart_keeps_original_identities_clocks_and_counts(
    work_environment: WorkEnvironment,
) -> None:
    e = work_environment
    base = e.disclosure.case[0]
    request = _setup(e)
    # R1: the source ends right after the independent attempt intent, before SQL.
    exited = requester_call(
        base.fixture,
        base.service_container,
        request | {"fault": {"point": "exit_after_intent", "operation": "attempt_started"}},
    )
    assert exited["exitCode"] == 8, exited
    change = exited["boundary"]["changeId"]
    intents, commits = _custody(e, change)
    assert len(intents) == 1 and commits == []
    proposal = intents[0]["data"]["plan"]["proposal"]
    assert _attempts(e, request["operationId"]) == [] and _relays(e) == []
    accepted = requester_call(base.fixture, base.service_container, request)
    assert accepted.get("state") == "accepted", accepted
    attempts = _attempts(e, request["operationId"])
    assert len(attempts) == 1
    assert str(attempts[0]["action_id"]) == proposal["actionId"]
    assert str(attempts[0]["request_id"]) == proposal["requestId"]
    started = _relays(e, "attempt_started")
    assert [str(row["change_id"]) for row in started] == [change]
    assert started[0]["published"] and started[0]["after"] == proposal
    intents, commits = _custody(e, change)
    assert len(intents) == 1 and len(commits) == 1
    assert proposal["search"]["requestCount"] == 1 and proposal["search"]["candidateCount"] == 1

    # R2: the source ends after the retry intent and before its SQL.
    _wait_retry_delay()
    before = _search(e, request["operationId"])
    retry = request | {"retry": str(attempts[0]["request_id"])}
    exited = requester_call(
        base.fixture,
        base.service_container,
        retry | {"fault": {"point": "exit_after_intent", "operation": "attempt_retry_authorized"}},
    )
    assert exited["exitCode"] == 8, exited
    change = exited["boundary"]["changeId"]
    intents, commits = _custody(e, change)
    assert len(intents) == 1 and commits == []
    proposal = intents[0]["data"]["plan"]["proposal"]["search"]
    assert proposal["retryOf"] == str(attempts[0]["request_id"])
    assert proposal["attemptsUsed"] == before["attemptsUsed"] == 1
    # No retry SQL ran: the search is unchanged and nothing was relayed.
    assert _search(e, request["operationId"]) == before
    assert _relays(e, "attempt_retry_authorized") == []
    # A fresh clock now differs; the exact retry must still reuse the original.
    time.sleep(1.5)
    result = requester_call(base.fixture, base.service_container, retry)
    assert result.get("state") == "accepted", result
    search = _search(e, request["operationId"])
    assert search["retryStartedAt"] == proposal["retryStartedAt"]
    assert search["retryOf"] == str(attempts[0]["request_id"])
    assert search["requestCount"] == 2 and search["attemptsUsed"] == 2
    authorized = _relays(e, "attempt_retry_authorized")
    assert [str(row["change_id"]) for row in authorized] == [change]
    assert authorized[0]["published"]
    assert authorized[0]["after"]["search"]["retryStartedAt"] == proposal["retryStartedAt"]
    assert authorized[0]["after"]["search"]["attemptsUsed"] == 1
    intents, commits = _custody(e, change)
    assert len(intents) == 1 and len(commits) == 1
    assert len(_attempts(e, request["operationId"])) == 2


@pytest.mark.parametrize(
    ("operation", "authority_environment"),
    [("attempt_started", "child_loss_started"), ("attempt_prepared", "child_loss_prepared")],
    indirect=["authority_environment"],
)
@pytest.mark.parametrize("work_environment", [CAPTURED], indirect=True)
def test_source_exit_after_sql_publishes_once_and_denies_dependents_meanwhile(
    work_environment: WorkEnvironment,
    operation: str,
) -> None:
    e = work_environment
    journal = e.recovery_journal
    assert journal is not None
    base = e.disclosure.case[0]
    request = _setup(e)
    exited = requester_call(
        base.fixture,
        base.service_container,
        request | {"fault": {"point": "exit_before_publication", "operation": operation}},
    )
    assert exited["exitCode"] == 8, exited
    change = exited["boundary"]["changeId"]
    relays = _relays(e)
    pending = [row for row in relays if str(row["change_id"]) == change]
    assert len(pending) == 1 and not pending[0]["published"]
    assert pending[0]["operation"] == operation
    intents, commits = _custody(e, change)
    assert len(intents) == 1 and commits == []
    attempts = _attempts(e, request["operationId"])
    assert len(attempts) == 1
    assert attempts[0]["record"]["state"] == (
        "preparing" if operation == "attempt_started" else "prepared"
    )
    # Nothing was sent: the provider has no record of the request.
    with pytest.raises(ServiceFault) as unsent:
        e.client.request(attempts[0]["request_id"])
    assert (unsent.value.code, unsent.value.status) == ("not_found", 404)
    # Dependents stay denied while the committed change cannot be published.
    journal.pause_custodian()
    try:
        denied = requester_call(
            base.fixture, base.service_container, request | {"advance": True, "once": True}
        )
    finally:
        journal.resume_custodian()
    assert denied.get("status") == 503, denied
    assert _relays(e) == relays
    assert _attempts(e, request["operationId"]) == attempts
    with pytest.raises(ServiceFault) as still_unsent:
        e.client.request(attempts[0]["request_id"])
    assert (still_unsent.value.code, still_unsent.value.status) == ("not_found", 404)
    # A fresh source resumes publication without repeating the owning mutation.
    accepted = requester_call(base.fixture, base.service_container, request | {"advance": True})
    assert accepted.get("state") == "accepted", accepted
    after = _relays(e)
    assert after[: len(relays)] == [
        row | {"published": True} if str(row["change_id"]) == change else row for row in relays
    ]
    assert [str(row["change_id"]) for row in after if row["operation"] == operation] == [change]
    intents, commits = _custody(e, change)
    assert len(intents) == 1 and len(commits) == 1
    current = _attempts(e, request["operationId"])
    assert [row["action_id"] for row in current] == [attempts[0]["action_id"]]
    assert [row["request_id"] for row in current] == [attempts[0]["request_id"]]
    assert e.client.request(attempts[0]["request_id"])["decision"] == "accepted"


@pytest.mark.parametrize("authority_environment", ["child_history_bound"], indirect=True)
@pytest.mark.parametrize("work_environment", [CAPTURED], indirect=True)
def test_history_scan_denies_once_the_subject_bound_is_exceeded(
    work_environment: WorkEnvironment,
) -> None:
    """S5: the dependent scan denies past its bound instead of checking a prefix.

    Creating 1,024 real attempts of one operation is impractical: each attempt
    needs a distinct provider candidate or retry within finite candidate,
    attempt and goal budgets. No product or test seam lowers the bound.

    This case therefore does NOT create the extra attempts through the product.
    After one real accepted attempt, the PostgreSQL operator inserts copies of
    that attempt row with fresh IDs: first 1,023 (1,024 subjects, exactly at
    the bound, still allowed), then one more (1,025 subjects, denied). Only the
    requester's dependent read runs through the installed SDK. The seeded rows
    have no relays or payload; the bound counts subjects only. They are deleted
    before teardown.
    """
    e = work_environment
    base = e.disclosure.case[0]
    request = _setup(e)
    accepted = requester_call(base.fixture, base.service_container, request)
    assert accepted.get("state") == "accepted", accepted
    (attempt,) = _attempts(e, request["operationId"])
    relays = _relays(e)
    seed = text(
        "INSERT INTO control.work_attempts(action_id,goal_id,operation_id,provider_id,"
        "request_id,record,created_at,history_delete_by) "
        "SELECT gen_random_uuid(),goal_id,operation_id,provider_id,gen_random_uuid(),record,"
        "created_at,history_delete_by FROM control.work_attempts,generate_series(1,:count) "
        "WHERE action_id=:action"
    )
    try:
        with base.operator.begin() as connection:
            # Exactly at the bound: still checked in full and allowed.
            connection.execute(
                seed, {"count": MAX_HISTORY_SUBJECTS - 1, "action": attempt["action_id"]}
            )
        assert len(_attempts(e, request["operationId"])) == MAX_HISTORY_SUBJECTS
        at_bound = requester_call(base.fixture, base.service_container, request | {"advance": True})
        assert at_bound == accepted
        with base.operator.begin() as connection:
            connection.execute(seed, {"count": 1, "action": attempt["action_id"]})
        denied = requester_call(base.fixture, base.service_container, request | {"advance": True})
        assert denied == {"error": "journal_capacity_exceeded", "status": 429}
        # The denial changes nothing and records nothing.
        assert _relays(e) == relays
    finally:
        with base.operator.begin() as connection:
            connection.execute(
                text(
                    "DELETE FROM control.work_attempts WHERE operation_id=:operation "
                    "AND action_id<>:action"
                ),
                {"operation": UUID(request["operationId"]), "action": attempt["action_id"]},
            )
    assert requester_call(base.fixture, base.service_container, request | {"advance": True}) == (
        accepted
    )
