"""Check which archived rows go to the new database of a restored agent."""

from __future__ import annotations

import json
from pathlib import Path
from typing import Any
from uuid import uuid4

import pytest

from mycelial.services.control_backup_v105 import TABLES
from mycelial.services.migrations.versions.v0105_restore_gate import GATES
from mycelial.services.recovery_delivery_change_types import publisher_digest
from mycelial.services.recovery_journal import MembershipObservationState
from mycelial.services.restore_records import SUPPORTED_FAMILIES
from mycelial.services.restore_successor import (
    _GATED,
    ALWAYS,
    CLOSED,
    NETWORK,
    NEVER,
    Successor,
    _complete,
    _raise_usage,
    identities,
    narrow,
    select_rows,
)
from mycelial.services.settings import ServiceFault

NOW = "2026-12-30T00:00:00Z"
AGENT, OWNER = str(uuid4()), str(uuid4())


class Work:
    """One finished task: its request, its task, its job and one settled action."""

    def __init__(self) -> None:
        self.request, self.task, self.job, self.action = (str(uuid4()) for _ in range(4))
        self.rows: dict[str, dict[str, Any]] = {
            "work_requests": {
                "requester_id": AGENT,
                "request_id": self.request,
                "task_id": self.task,
                "reserved": False,
                "decision": {"decision": "accepted"},
            },
            "work_tasks": {
                "task_id": self.task,
                "record": {"taskId": self.task, "lifecycle": "completed", "ownerId": OWNER},
            },
            "worker_jobs": {
                "job_id": self.job,
                "task_id": self.task,
                "job": {"state": "stopped"},
            },
            "broker_actions": {
                "action_id": self.action,
                "state": "settled",
                "record": {"jobId": self.job},
                "receipt": {"effectState": "confirmed_applied"},
            },
        }

    def records(self) -> list[tuple[str, dict[str, Any]]]:
        return list(self.rows.items())

    def ids(self) -> set[str]:
        return {self.request, self.task, self.job, self.action}


def _select(
    records: list[tuple[str, dict[str, Any]]],
    unknown: tuple[dict[str, Any], ...] = (),
    later: tuple[dict[str, Any], ...] = (),
    required: dict[str, frozenset[str]] | None = None,
) -> Successor:
    return select_rows(records, unknown, later, required=required or {})


def _held(plan: Successor) -> set[str]:
    return {parts[0] for kind, parts in plan.holds if kind == "identity"}


def test_each_archived_family_has_exactly_one_rule() -> None:
    rules = [ALWAYS, NEVER, NETWORK, frozenset(CLOSED)]
    assert sum(map(len, rules)) == len(SUPPORTED_FAMILIES)
    assert frozenset().union(*rules) == set(SUPPORTED_FAMILIES)


def test_each_identity_of_the_gate_can_be_held() -> None:
    for _, _, _, _, names in GATES:
        for name in names:
            assert "," in name or _GATED.search(name), name
    for name in ("parentTaskId", "actionIntentId", "originalRequestId", "taskIds", "id"):
        assert _GATED.search(name), name
    assert not _GATED.search("transactionId")


def test_finished_work_moves_and_open_work_of_the_same_agent_stays() -> None:
    done, live = Work(), Work()
    live.rows["work_tasks"]["record"]["lifecycle"] = "open"
    plan = _select([*done.records(), *live.records()])
    # Both belong to one agent and one owner, and this does not join them.
    assert {family: len(rows) for family, rows in plan.rows.items()} == dict.fromkeys(done.rows, 1)
    assert plan.rows["work_tasks"] == [done.rows["work_tasks"]]
    assert _held(plan) == live.ids()
    assert ("work_requests", (AGENT, live.request)) in plan.holds
    assert plan.held_records == 4
    assert dict(plan.reasons) == {"work_tasks:open": 1}


def test_retained_content_moves_only_with_its_original() -> None:
    records: list[tuple[str, dict[str, Any]]] = []
    done, live = Work(), Work()
    live.rows["work_tasks"]["record"]["lifecycle"] = "open"
    for work in (done, live):
        content = str(uuid4())
        records += [
            *work.records(),
            ("disclosure_sends", {"action_id": work.action, "origin_ids": [content]}),
            ("origin_contents", {"artifact_id": content}),
            ("retained_contents", {"content_id": content, "source_ids": [content]}),
        ]
    for name, record in records:
        if name == "disclosure_sends":
            record.update(state="settled", outcome="delivered")
    plan = _select(records)
    ids = {row["content_id"] for row in plan.rows["retained_contents"]}
    assert ids == {row["artifact_id"] for row in plan.rows["origin_contents"]}
    assert len(ids) == 1


@pytest.mark.parametrize(
    ("family", "change"),
    [
        ("work_requests", {"reserved": True}),
        ("work_tasks", {"record": {"lifecycle": "a_new_state"}}),
        (
            "work_tasks",
            {"record": {"lifecycle": "cancelled", "cancellation": {"state": "unconfirmed"}}},
        ),
        ("worker_jobs", {"job": {"state": "unknown"}}),
        ("broker_actions", {"receipt": {"effectState": "unknown"}}),
        ("broker_actions", {"receipt": None}),
        ("broker_actions", {"state": "claimed"}),
    ],
)
def test_one_open_row_holds_all_the_work_that_it_joins(family: str, change: dict[str, Any]) -> None:
    work = Work()
    work.rows[family] |= change
    plan = _select(work.records())
    assert not plan.rows and _held(plan) == work.ids()


def test_a_later_proof_settles_an_unknown_effect() -> None:
    work = Work()
    work.rows["broker_actions"]["receipt"] = {"effectState": "unknown"}
    proof = {"action_id": work.action, "receipt": {"effectState": "confirmed_not_applied"}}
    plan = _select([*work.records(), ("action_reconciliations", proof)])
    assert not plan.holds and len(plan.rows) == 5
    proof["receipt"] = {"effectState": "unknown"}
    assert _held(_select([*work.records(), ("action_reconciliations", proof)])) == work.ids()


def test_an_absent_required_column_holds_the_work() -> None:
    work = Work()
    required = {"worker_jobs": frozenset({"job_id", "delete_by"})}
    plan = _select(work.records(), required=required)
    assert not plan.rows and _held(plan) == work.ids()
    assert dict(plan.reasons) == {"worker_jobs:incomplete": 1}


def test_an_intent_without_an_outcome_holds_the_work() -> None:
    work, other = Work(), str(uuid4())
    intent = {
        "kind": "allocation_planned",
        "entities": [{"family": "work_tasks", "id": work.task}, {"family": "goals", "id": other}],
    }
    plan = _select(work.records(), unknown=(intent,))
    # The identity that only the intent names can exist outside, so it is held too.
    assert not plan.rows and _held(plan) == work.ids() | {other}
    # A plan for the later removal of a record is open for each record.
    plan = _select(work.records(), unknown=(intent | {"kind": "record_removal_planned"},))
    assert not plan.holds and len(plan.rows) == 4


def test_a_change_that_has_no_row_keeps_its_identity_unusable() -> None:
    work, lost = Work(), str(uuid4())
    change = {"kind": "action_changed", "after": {"actionId": lost}}
    plan = _select(work.records(), later=(change,))
    assert _held(plan) == {lost} and len(plan.rows) == 4
    # A row that is absent can be open, so finished work with a lost row stays too.
    joined = {"kind": "action_changed", "after": {"actionId": lost, "taskId": work.task}}
    plan = _select(work.records(), later=(joined,))
    assert not plan.rows and _held(plan) == work.ids() | {lost}
    assert dict(plan.reasons) == {"change:not_restored": 1}


def test_a_request_that_only_custody_knows_is_held_by_its_whole_key() -> None:
    peer, request, action = (str(uuid4()) for _ in range(3))
    change = {"plan": {"inputs": {"requesterAgentId": peer, "requestId": request}}}
    intent = {"kind": "x", "plan": {"senderAgentId": peer, "actionId": action}}
    holds = _select([], (intent,), (change,)).holds
    assert ("work_requests", (peer, request)) in holds
    assert ("disclosure_offers", (peer, action)) in holds


def test_the_identity_of_the_agent_joins_nothing() -> None:
    work, lost = Work(), str(uuid4())
    instance = {"instance_id": AGENT, "owner_id": OWNER, "network_id": str(uuid4())}
    capacity = {"family": "work_capacity", "id": AGENT}
    intent = {"kind": "x", "entities": [capacity, {"family": "work_tasks", "id": lost}]}
    changed = {"kind": "y", "entities": [capacity, {"family": "work_tasks", "id": work.task}]}
    plan = _select([("instance", instance), *work.records()], (intent,), (changed,))
    assert _held(plan) == {lost} and len(plan.rows) == 5


def test_an_event_is_held_by_its_names_and_by_their_digests() -> None:
    event = {
        "receipt_id": str(uuid4()),
        "principal_id": AGENT,
        "channel": "event",
        "source_id": "https://source.example/",
        "external_id": "one",
        "state": "pending",
    }
    digests = (publisher_digest(event["source_id"]), publisher_digest("one"))
    plan = _select([("inbox", event)])
    assert plan.holds == {
        ("identity", (event["receipt_id"],)),
        ("inbox", (AGENT, "event", "https://source.example/", "one")),
        ("event_digest", digests),
    }
    # Custody never has the names. Then only the digests can refuse the event.
    lost = event | {"source_id": None, "external_id": None}
    receipt = {"sourceSha256": digests[0], "eventSha256": digests[1]}
    for plan in (
        _select([("inbox", lost)], later=({"after": receipt},)),
        _select([("inbox", lost)], unknown=({"receipt": receipt},)),
    ):
        assert ("event_digest", digests) in plan.holds
        assert not any(kind == "inbox" for kind, _ in plan.holds)


def test_records_of_a_network_service_and_unknown_families_are_refused() -> None:
    for family in (*NETWORK, "a_new_family"):
        with pytest.raises(ServiceFault, match="^restore_successor_unsupported$"):
            _select([(family, {})])
    assert not _select([(family, {"goal_id": str(uuid4())}) for family in NEVER]).rows


def test_a_copied_row_loses_its_authority_and_keeps_its_usage() -> None:
    assert narrow("principals", {"enabled": True, "kind": "human"}, NOW) == {
        "enabled": False,
        "kind": "human",
    }
    lease = {"holder": AGENT, "expires_at": NOW, "generation": 7}
    assert narrow("coordinator", lease, NOW) == {
        "holder": None,
        "expires_at": "-infinity",
        "generation": 7,
    }
    active = {"record": {"state": "active", "revision": 3}}
    assert narrow("definition_activations", active, NOW)["record"]["state"] == "revoked"
    assert active["record"]["state"] == "active"
    assert narrow("identity_revocations", {"recorded_at": None}, NOW) == {"recorded_at": NOW}
    usage = {"control_bytes": 5, "payload_bytes": 6}
    assert narrow("storage_usage", usage, NOW) == usage


# The published shape of each copied record that the service validates before it answers.
_PUBLISHED = {
    ("approvals", "record"): "ApprovalRecord",
    ("broker_actions", "receipt"): "ActionReceipt",
    ("configuration_claims", "record"): "ConfigurationClaimRecord",
    ("decision_jobs", "job"): "WorkerJob",
    ("definition_activations", "record"): "DefinitionActivation",
    ("deletion_reports", "record"): "DeletionReport",
    ("goal_renewals", "record"): "RenewalRecord",
    ("goal_work", "record"): "GoalWorkRecord",
    ("goals", "record"): "GoalRecord",
    ("outbox", "receipt"): "ApiReceipt",
    ("recovery_decisions", "record"): "RecoveryDecision",
    ("request_allocations", "record"): "AllocationRecord",
    ("work_requests", "decision"): "RequestDecision",
    ("work_requests", "terms"): "WorkTerms",
    ("work_tasks", "record"): "TaskView",
    ("worker_checkpoints", "record"): "CheckpointRecord",
    ("worker_evidence", "record"): "SupervisorStopEvidence",
    ("worker_jobs", "job"): "WorkerJob",
    ("worker_jobs", "session"): "JobSessionRecord",
}


def test_a_copied_record_has_each_field_that_the_service_requires() -> None:
    published = json.loads(Path("docs/contracts/v1/protocol.schema.json").read_text())["$defs"]
    shapes = {
        (table.name, name): shape
        for table in TABLES
        for name, shape in table.json_fields
        if isinstance(shape, dict)
    }

    def lost(shape: Any, schema: dict[str, Any], value: Any) -> set[str]:
        """Name each required field that neither the archive nor the copy has."""
        while "$ref" in schema:
            schema = published[schema["$ref"].rsplit("/", 1)[-1]]
        if not isinstance(shape, dict) or "properties" not in schema:
            return set()
        given = value if isinstance(value, dict) else {}
        missing = set(schema.get("required", ())) - set(shape) - set(given)
        for name, child in shape.items():
            if name in schema["properties"]:
                missing |= lost(child, schema["properties"][name], given.get(name))
        return missing

    for (family, column), kind in _PUBLISHED.items():
        row = {
            column: {"mode": "settled", "inheritedLimits": {}, "state": "active"},
            "blocked": False,
        }
        complete, _ = _complete(family, row, NOW)
        assert lost(shapes[family, column], published[kind], complete[column]) == set(), family


@pytest.mark.parametrize(
    "state,blocked,conflict,expected",
    [
        ("approved", False, -1, "membership_current"),
        ("approved", True, -1, "membership_approved"),
        ("approved", True, 4, "membership_conflict"),
        ("suspended", True, -1, "membership_suspended"),
        ("removed", True, 2, "membership_removed"),
    ],
)
def test_a_copied_observation_keeps_a_reason_that_the_service_knows(
    state: str, blocked: bool, conflict: int, expected: str
) -> None:
    row = {"revision": 4, "state": state, "blocked": blocked, "conflict_revision": conflict}
    copied, reason = _complete("membership_observations", row, NOW)
    assert (copied, reason) == (row, expected)
    MembershipObservationState(
        revision=4,
        state=state,  # type: ignore[arg-type]
        blocked=blocked,
        conflictRevision=conflict,
        reasonCode=reason,  # type: ignore[arg-type]
    )


def test_a_name_of_an_actor_joins_nothing() -> None:
    task = str(uuid4())
    record = {"agent_id": AGENT, "record": {"ownerId": OWNER, "steps": [{"taskIds": [task]}]}}
    assert list(identities(record)) == [("taskIds", task)]


def test_an_open_message_holds_no_finished_message_of_the_same_sender() -> None:
    sender, names = str(uuid4()), [str(uuid4()) for _ in range(4)]

    def message(number: int, state: str) -> tuple[str, dict[str, Any]]:
        return "inbox", {
            "receipt_id": names[number],
            "principal_id": OWNER,
            "channel": "message",
            "source_id": sender,
            "external_id": names[number + 1],
            "state": state,
        }

    plan = _select([message(0, "processed"), message(2, "pending")])
    assert plan.rows["inbox"] == [message(0, "processed")[1]]
    assert _held(plan) == {names[2]}
    assert ("inbox", (OWNER, "message", sender, names[3])) in plan.holds


def test_an_open_charge_raises_the_usage_to_its_signed_start() -> None:
    publisher = str(uuid4())
    plan = Successor()
    plan.rows["storage_usage"] = [{"control_bytes": 50, "payload_bytes": 900}]

    def intent(kind: str, control: int, payload: int) -> dict[str, Any]:
        before = {"kind": kind, "controlBytes": control, "payloadBytes": payload}
        return {
            "kind": "accounting_change_planned",
            "plan": {"subjectId": publisher, "before": before},
        }

    _raise_usage(
        plan,
        [
            intent("storage", 70, 800),
            intent("publisher", 5, 6),
            {"kind": "accounting_change_planned", "plan": {"before": None}},
            {"kind": "record_removal_planned"},
        ],
    )
    assert plan.rows["storage_usage"] == [{"control_bytes": 70, "payload_bytes": 900}]
    assert plan.rows["publication_usage"] == [
        {"principal_id": publisher, "control_bytes": 5, "payload_bytes": 6}
    ]
