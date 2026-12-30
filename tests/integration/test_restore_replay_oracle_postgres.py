"""Replay real source changes and compare each control row with the source (ticket 49)."""

from __future__ import annotations

import json
import os
import platform
import time
from datetime import UTC, datetime, timedelta
from pathlib import Path
from typing import Any
from uuid import UUID, uuid4

import pytest
from sqlalchemy import text

from mycelial.services.restore_successor import _require_empty
from mycelial.services.settings import ServiceFault, ServiceSettings
from tests.integration.test_recovery_child_goal_work_postgres import CAPTURED as GOAL_WORK
from tests.integration.test_recovery_child_goal_work_postgres import _change, _dispatch, _root
from tests.integration.test_recovery_consent_postgres import _harness
from tests.integration.test_recovery_delivery_ingest_postgres import (
    EXPIRY_SECONDS,
    _delivery_harness,
    _receive,
    _subscribed_source,
)
from tests.integration.test_recovery_history_work_postgres import CAPTURED
from tests.integration.test_recovery_history_work_postgres import _setup as _requester
from tests.integration.test_recovery_payload_planning_postgres import _setup
from tests.integration.test_recovery_session_continuation_postgres import driver_result
from tests.integration.test_recovery_worker_session_postgres import (
    allocation_case as allocation_case,
)
from tests.integration.test_recovery_worker_session_postgres import (
    authority_environment as authority_environment,
)
from tests.integration.test_recovery_worker_session_postgres import (
    disclosure_environment as disclosure_environment,
)
from tests.integration.test_recovery_worker_session_postgres import prepared_session_driver
from tests.integration.test_recovery_worker_session_postgres import (
    work_environment as work_environment,
)
from tests.integration.test_work_postgres import WorkEnvironment
from tools.recovery_requester_fixture import requester_call
from tools.replay_oracle_fixture import ReplayOracle, differences
from tools.service_fixture import start_service

pytestmark = [
    pytest.mark.acceptance("A55", "A77", "A82"),
    pytest.mark.skipif(
        os.environ.get("MYCELIAL_RECOVERY_BASELINE_INTEGRATION") != "1"
        or platform.system() != "Linux",
        reason="requires a fenced source, TLS PostgreSQL and distinct-UID custody",
    ),
]


# What the background steps of a service would start or continue. A successor has none of it.
_STARTABLE = {
    "inbox": "state<>'processed'",
    "outbox": "state<>'recorded'",
    "goals": "record->>'lifecycle' IN ('active','blocked','suspended')",
    "work_tasks": "record->>'lifecycle'='open'",
    "worker_jobs": "session_active OR job->>'state'<>'stopped'",
    "work_searches": "record->>'state' IN ('pending','seeking','uncertain','approval_required')",
    "work_attempts": "record->>'state' IN ('preparing','prepared','uncertain')",
    "request_allocations": "reservation_held OR continuation_open",
    "broker_actions": "state<>'settled'",
    "approvals": "record->>'state' IN ('pending','granted')",
    "principals": "enabled",
    "definition_activations": "record->>'state'='active'",
}
_USAGE = ("storage_usage", "delivery_usage", "work_capacity")


def _successor(
    oracle: ReplayOracle,
    rows: dict[Any, dict[str, Any]],
    replayed: dict[Any, dict[str, Any]],
) -> tuple[dict[str, int], dict[str, Any]]:
    """Fill a successor, and check the rules that hold for each kind of source."""
    with oracle.successor() as (engine, report):
        with engine.connect() as connection:
            for table, startable in _STARTABLE.items():
                found = connection.execute(
                    text(f"SELECT count(*) FROM control.{table} WHERE {startable}")  # noqa: S608
                ).scalar_one()
                assert found == 0, table
            copied = {
                table: connection.execute(
                    text(f"SELECT count(*) FROM control.{table}")  # noqa: S608
                ).scalar_one()
                for table in ("inbox", "goals", "work_tasks", "work_attempts", "worker_jobs")
            }
            # The archive has no size of the copied sign-in proofs. The fill adds exactly that.
            proofs, counted = connection.execute(
                text(
                    "SELECT (SELECT coalesce(sum(logical_bytes),0)::bigint "
                    "FROM control.proof_replay),proof_replay_bytes FROM control.storage_usage"
                )
            ).one()
            assert counted == proofs
            for family in _USAGE:
                [before] = [row for (name, _), row in replayed.items() if name == family]
                if family == "storage_usage":
                    before = before | {"control_bytes": before["control_bytes"] + proofs}
                after = (
                    connection.execute(text(f"SELECT * FROM backup.{family}"))  # noqa: S608
                    .mappings()
                    .one()
                )
                assert dict(after) == before, family
            assert connection.execute(
                text("SELECT count(*)=0 FROM pg_trigger WHERE tgenabled<>'O'")
            ).scalar_one()
            assert (
                connection.execute(text("SELECT count(*) FROM control.restored_holds")).scalar_one()
                == report["heldIdentities"]
            )
        # A second fill of the same database is refused, and so is each held identity.
        with pytest.raises(ServiceFault, match="^restore_successor_not_empty$"):
            with engine.begin() as connection:
                _require_empty(connection)
        # The same event is refused, also from a publisher with a new principal.
        for (family, _), row in rows.items():
            if family != "inbox" or row["channel"] != "event":
                continue
            with pytest.raises(ServiceFault, match="^restored_identity_held$"):
                with engine.begin() as connection:
                    connection.execute(
                        text(
                            "INSERT INTO control.inbox(receipt_id,principal_id,channel,source_id,"
                            "external_id) VALUES (:receipt,:principal,'event',:source,:external)"
                        ),
                        {
                            "receipt": uuid4(),
                            "principal": uuid4(),
                            "source": row["source_id"],
                            "external": row["external_id"],
                        },
                    )
        for (family, _), row in replayed.items():
            column = {"goals": "goal_id", "work_tasks": "task_id", "worker_jobs": "job_id"}.get(
                family
            )
            if column is None or copied[family]:
                continue
            with pytest.raises(ServiceFault, match="^restored_identity_held$"):
                with engine.begin() as connection:
                    connection.execute(
                        text(f"INSERT INTO control.{family}({column}) VALUES (:id)"),  # noqa: S608
                        {"id": row[column]},
                    )
    return copied, report


def test_events_replay_to_the_rows_of_the_source(tmp_path: Path) -> None:
    with _delivery_harness("replay_events") as h:
        source, _ = _subscribed_source(h)
        oracle = ReplayOracle(h.journal, h.source, h.settings, tmp_path)
        routed = _receive(h, source)
        assert h.call({"operation": "ingest_event"}) == {"processed": True}
        expired = _receive(h, source, expires_in=EXPIRY_SECONDS)
        time.sleep(EXPIRY_SECONDS + 0.5)
        assert h.call({"operation": "ingest_event"}) == {"processed": True}
        waiting = _receive(h, source)
        rows, replayed, _ = oracle.compare()
        assert differences(rows, replayed) == {
            # Custody holds no private sender names and no lease times.
            "inbox": {"claim_generation", "claim_until", "external_id", "source_id", "receipt"},
            # An event that woke a goal is processed, but the new check of the goal has no
            # record. The replay does not invent it, so the goal needs a new check.
            "goal_evaluations": {"-row"},
            "goal_events": {"-row"},
            # The time of the last pressure sample is no recorded change.
            "storage_pressure": {"observed_at"},
        }
        inbox = {
            row["receipt_id"]: (row["state"], row.get("disposition"), row["sequence"])
            for (family, _), row in replayed.items()
            if family == "inbox"
        }
        assert inbox == {
            str(routed): ("processed", None, 1),
            str(expired): ("processed", "expired_content", 2),
            str(waiting): ("pending", None, 3),
        }
        _, report = _successor(oracle, rows, replayed)
        # Custody has only digests of the names of a later event, so each one stays held.
        assert report["heldReasons"] == {"goals:open": 1, "inbox:incomplete": 2, "inbox:open": 1}


def test_goals_and_plans_replay_to_the_rows_of_the_source(tmp_path: Path) -> None:
    with _harness("replay_plans", custody_bytes=67108864, capture_accounting=True) as h:
        first = _setup(h)
        oracle = ReplayOracle(h.journal, h.source, h.settings, tmp_path)
        goal_type = h.call({"operation": "goal_read", "goalId": first})["goalTypeRef"]
        second = str(uuid4())
        body = {"commandId": str(uuid4()), "goalId": second, "goalTypeRef": goal_type}
        assert h.call({"operation": "goal_submit", "body": body})["lifecycle"] == "active"
        artifact = str(uuid4())
        value = {
            "decisionMetadata": {},
            "inputDelivery": {"mode": "inline", "input": {}},
            "constraints": {},
        }
        registered = h.call(
            {
                "operation": "register",
                "contentId": artifact,
                "privateValue": json.dumps(value),
                "classification": "internal",
                "contentClass": "input",
                "allowControl": True,
                "deleteBy": (datetime.now(UTC) + timedelta(minutes=5)).isoformat(),
            }
        )
        assert registered.get("readable") is True, registered
        prepare = {"operation": "prepare_step", "stepId": "only", "artifactId": artifact}
        # The first goal keeps a prepared step. The second one releases it and stops.
        for goal in (first, second):
            assert "planId" in h.call({"operation": "plan", "goalId": goal})
            session = h.call(prepare | {"goalId": goal})
            assert session.get("stepId") == "only", session
        assert h.call({"operation": "abandon_step", **session}) == {"released": True}
        revision = h.call({"operation": "goal_read", "goalId": second})["revision"]
        change = {
            "commandId": str(uuid4()),
            "goalId": second,
            "expectedRevision": revision,
            "command": "suspend",
        }
        suspended = h.call({"operation": "goal_change", "goalId": second, "body": change})
        assert suspended["lifecycle"] == "suspended", suspended
        rows, replayed, _ = oracle.compare()
        assert differences(rows, replayed) == {
            "goals": {"record"},
            "plan_runs": {"condition_inputs", "method_refs"},
            "plan_steps": {"artifact_id", "step_id"},
            # A plan body is private, so its retention row does not come back either.
            "retention_bindings": {"-row"},
            # A repeated goal command conflicts with the restored goal or its revision.
            "commands": {"-row"},
            "storage_pressure": {"observed_at"},
        }
        missing = {}
        for key, row in rows.items():
            if key[0] == "goals":
                restored = replayed[key]["record"]
                missing[row["goal_id"]] = row["record"].keys() - restored.keys()
                # Every held fact is equal: budget, revision, lifecycle and clocks.
                assert restored == {name: row["record"][name] for name in restored}
        assert missing == {
            first: {"currentPlanRef"},
            # Custody first saw this goal after the baseline, so it has no public settings.
            second: {
                "currentPlanRef",
                "goalTypeRef",
                "priority",
                "satisfactionCheckRefs",
                "terminalFailureCheckRefs",
            },
        }
        steps = [row["released"] for (family, _), row in replayed.items() if family == "plan_steps"]
        assert sorted(steps) == [False, True]
        copied, report = _successor(oracle, rows, replayed)
        # Neither goal ended, so each one stays in quarantine.
        assert copied["goals"] == 0


def _held(source: Any, restored: Any, clocks: set[str]) -> None:
    """Require that each restored value equals the source, except the named clocks."""
    if not isinstance(restored, dict):
        assert restored == source
        return
    assert restored.keys() <= source.keys()
    for name, value in restored.items():
        if name not in clocks:
            _held(source[name], value, clocks)


@pytest.mark.parametrize(
    "work_environment",
    [
        {
            "acceptance": 60,
            "candidates": 3,
            "capture_provider": True,
            "capture_provider_worker": True,
            "capture_provider_checkpoint": True,
            "capture_provider_accounting": True,
            "custody_bytes": 67108864,
        }
    ],
    indirect=True,
)
def test_a_task_and_its_jobs_replay_to_the_rows_of_the_source(
    work_environment: WorkEnvironment, tmp_path: Path
) -> None:
    e = work_environment
    fixture, journal = e.disclosure.case[0].fixture, e.provider_journal
    assert journal is not None
    oracles: list[ReplayOracle] = []

    def before_launch(settings: ServiceSettings, _: UUID) -> None:
        fixture.docker("stop", "--time", "1", e.container)
        oracles.append(ReplayOracle(journal, fixture, settings, tmp_path))

    prepared_session_driver(e, "continuation_chain", before_launch=before_launch, accounting=True)
    assert driver_result(e)["lifecycle"] == "completed"
    rows, replayed, _ = oracles[0].compare()
    assert differences(rows, replayed) == {
        "coordinator": {"holder", "expires_at"},
        "membership_observations": {"checked_at"},
        "storage_pressure": {"observed_at"},
        # The signed total leaves out the short-lived sign-in proofs.
        "storage_usage": {"control_bytes"},
        # A restored copy keeps the place of the continued job until an owner frees it.
        "work_capacity": {"revision", "running", "return_reserved"},
        "work_requests": {"reserved"},
        "work_tasks": {"record"},
        "worker_checkpoints": {"record", "delete_by", "source_ids"},
        "worker_evidence": {"record"},
        "worker_history": {"session"},
        "worker_jobs": {"job", "session", "session_sha256", "delete_by"},
        # Custody holds no private result body and no text of a recovery decision.
        "worker_result_retention": {"-row"},
        "recovery_decisions": {"-row"},
    }

    def pairs(family: str) -> list[tuple[dict[str, Any], dict[str, Any]]]:
        return [(row, replayed[key]) for key, row in rows.items() if key[0] == family]

    # Each descriptive difference is a clock or an absent field. No held fact is wrong.
    for family, column, clocks in (
        # A job change signs the new revision of its task, but not the time of that revision.
        ("work_tasks", "record", {"updatedAt"}),
        ("worker_checkpoints", "record", set()),
        ("worker_evidence", "record", {"observedAt"}),
        ("worker_jobs", "job", set()),
        ("worker_jobs", "session", {"expiresAt", "revokedAt"}),
        ("worker_history", "session", {"expiresAt", "revokedAt"}),
    ):
        found = pairs(family)
        assert found, family
        for source, restored in found:
            _held(source[column], restored[column], clocks)
    [(task, restored_task)] = pairs("work_tasks")
    assert restored_task["record"]["lifecycle"] == task["record"]["lifecycle"] == "completed"
    [(job, restored_job)] = pairs("worker_jobs")
    assert restored_job["job"]["state"] == job["job"]["state"] == "stopped"
    assert restored_job["session"]["state"] == "revoked"
    # The digest of a channel token never comes back.
    assert job["session_sha256"] is not None
    assert restored_job["session_sha256"] is None
    # What a copy cannot prove free stays held, and the total is never above the source.
    [(capacity, held)] = pairs("work_capacity")
    assert (capacity["running"], capacity["return_reserved"]) == (0, 0)
    assert (held["running"], held["return_reserved"]) == (1, 1)
    [(request, held_request)] = pairs("work_requests")
    assert (request["reserved"], held_request["reserved"]) == (False, True)
    [(usage, floor)] = pairs("storage_usage")
    assert 0 < usage["control_bytes"] - floor["control_bytes"] < 65536
    copied, report = _successor(oracles[0], rows, replayed)
    # The copy cannot prove that the last job stopped, so its task stays in quarantine.
    assert (copied["inbox"], copied["work_tasks"], copied["worker_jobs"]) == (2, 0, 0)
    assert "work_requests:open" in report["heldReasons"]
    # A backup that is newer than the end of the work brings the whole group.
    with oracles[0].successor(archive=True) as (engine, report):
        assert (report["heldRecords"], report["heldIdentities"]) == (0, 0)
        for family in ("inbox", "work_requests", "work_tasks", "worker_jobs", "worker_history"):
            with engine.connect() as connection:
                found = connection.execute(
                    text(f"SELECT count(*) FROM control.{family}")  # noqa: S608
                ).scalar_one()
            assert found == sum(name == family for name, _ in rows) > 0, family


def _root_oracle(e: WorkEnvironment, directory: Path) -> ReplayOracle:
    """Register the baseline of the requesting agent, then start its service again."""
    base, journal = e.disclosure.case[0], e.recovery_journal
    assert journal is not None
    base.fixture.docker("stop", "--time", "1", base.service_container)
    oracle = ReplayOracle(journal, base.fixture, e.root_settings, directory)
    # Budget records are on, so that each change of a goal has a signed record.
    base.service_container = start_service(
        base.fixture,
        e.root_settings,
        os.environ["MYCELIAL_SERVICE_IMAGE"],
        recovery_journal=journal,
        accounting_journal=journal,
    )
    return oracle


# These differences of a requesting agent have no effect on its work: leases, samples, sign-in
# proofs, provider rotation, and texts. A membership that is not signed as current is blocked.
_REQUESTER_DIFFERENCES = {
    "commands": {"-row"},
    "coordinator": {"holder", "expires_at"},
    "membership_observations": {"-row", "active", "blocked", "checked_at"},
    "proof_replay": {"-row"},
    "retention_health": {"checked_at", "failures", "state"},
    "selection_cursors": {"-row", "last_provider"},
    "storage_pressure": {"observed_at"},
    "storage_usage": {"control_bytes"},
    # This service has no action records, so its approvals and disclosures are absent.
    "approvals": {"-row"},
    "disclosure_decisions": {"-row"},
    "disclosure_sends": {"-row"},
    "goal_work": {"record"},
    "work_attempts": {"record", "created_at", "history_delete_by"},
    "work_searches": {"record", "artifact_id", "name"},
}


def _requester_rows(
    oracle: ReplayOracle, extra: dict[str, set[str]]
) -> dict[str, list[tuple[dict[str, Any], dict[str, Any]]]]:
    """Refuse each unlisted difference, and return the pairs of each family."""
    rows, replayed, _ = oracle.compare()
    allowed = _REQUESTER_DIFFERENCES | extra
    found = differences(rows, replayed)
    assert {
        family: columns - allowed.get(family, set())
        for family, columns in found.items()
        if columns - allowed.get(family, set())
    } == {}
    pairs: dict[str, list[tuple[dict[str, Any], dict[str, Any]]]] = {}
    for key, row in rows.items():
        if key in replayed:
            pairs.setdefault(key[0], []).append((row, replayed[key]))
    for source, restored in pairs["membership_observations"]:
        assert restored["blocked"] or restored["active"] == source["active"]
    [(usage, floor)] = pairs["storage_usage"]
    assert 0 <= usage["control_bytes"] - floor["control_bytes"] < 65536
    copied, _ = _successor(oracle, rows, replayed)
    assert copied["goals"] == copied["work_attempts"] == 0
    return pairs


@pytest.mark.parametrize("authority_environment", ["oracle_requester"], indirect=True)
@pytest.mark.parametrize("work_environment", [CAPTURED], indirect=True)
def test_child_attempts_replay_to_the_rows_of_the_source(
    work_environment: WorkEnvironment, tmp_path: Path
) -> None:
    e = work_environment
    base = e.disclosure.case[0]
    request = _requester(e)
    oracle = _root_oracle(e, tmp_path)
    now = datetime.now(UTC)
    clocks = {"startedAt": 0, "acceptBy": 60, "inputDueBy": 90, "completeBy": 180}
    request |= {name: (now + timedelta(seconds=late)).isoformat() for name, late in clocks.items()}
    accepted = requester_call(base.fixture, base.service_container, request)
    assert accepted.get("state") == "accepted", accepted
    pairs = _requester_rows(oracle, {})
    [(attempt, restored)] = pairs["work_attempts"]
    decision = restored["record"].pop("decision")
    assert decision["taskRef"] == accepted["taskRef"]
    _held(attempt["record"], restored["record"], set())
    # The claim stays spent, so the restored copy never sends this message again.
    assert restored["record"]["attemptCharged"] is True
    assert {"claimId", "dispatchedAt", "messageSha256"} <= restored["record"].keys()
    assert restored["record"]["state"] == "accepted"
    [(search, held)] = pairs["work_searches"]
    _held(search["record"], held["record"], set())
    assert (held["record"]["state"], held["record"]["attemptsUsed"]) == ("accepted", 1)
    [(work, observed)] = pairs["goal_work"]
    _held(work["record"], observed["record"], set())
    # The source writes the answer into its goal later, in a step of its own.
    assert observed["record"]["requestState"] == work["record"]["requestState"]
    assert work["record"]["requestState"] in {"uncertain", "accepted"}


@pytest.mark.parametrize("authority_environment", ["oracle_goal_work"], indirect=True)
@pytest.mark.parametrize("work_environment", [GOAL_WORK], indirect=True)
def test_goal_work_replays_to_the_rows_of_the_source(
    work_environment: WorkEnvironment, tmp_path: Path
) -> None:
    e = work_environment
    root = _root(e)
    try:
        oracle = _root_oracle(e, tmp_path)
        # Custody has one place for a budget change. When the service uses it, the
        # planner of this test is refused, and its next plan starts after the first ends.
        deadline = time.monotonic() + 60
        while (state := _dispatch(e, root, plan=True)) != {"state": "approval_required"}:
            assert state["error"] in {"journal_capture_pending", "planning_in_progress"}, state
            assert time.monotonic() < deadline, state
            time.sleep(2)
        _change(root, "suspend")
        assert root.client.work(root.goal)["items"][0]["withdrawalState"] == "confirmed"
        pairs = _requester_rows(
            oracle,
            {
                "goals": {"record"},
                "plan_runs": {"method_refs", "condition_inputs"},
                "plan_steps": {"artifact_id", "step_id"},
                "request_allocations": {"reservation_held", "record"},
                "retention_bindings": {"-row"},
            },
        )
        [(attempt, restored)] = pairs["work_attempts"]
        _held(attempt["record"], restored["record"], set())
        assert "claimId" not in restored["record"]
        [(work, observed)] = pairs["goal_work"]
        _held(work["record"], observed["record"], set())
        # This hold refuses a later send. The search itself stays open in the copy,
        # because the close of a goal has no record for the search.
        assert observed["record"]["withdrawalState"] == "confirmed"
        [(search, held)] = pairs["work_searches"]
        assert (search["record"]["state"], held["record"]["state"]) == ("unfulfilled", "pending")
        _held(search["record"], held["record"], {"state"})
        # The close of the budget unit has no record here, so the unit stays held.
        [(allocation, unit)] = pairs["request_allocations"]
        assert (allocation["reservation_held"], unit["reservation_held"]) == (False, True)
        assert all(
            goal["record"]["lifecycle"] == source["record"]["lifecycle"]
            for source, goal in pairs["goals"]
        )
    finally:
        root.client.close()
        root.credentials.close()
