"""Capture installed requester history through actual service credentials and HTTP peers."""

from __future__ import annotations

import json
import os
import platform
from datetime import UTC, datetime, timedelta
from typing import Any, cast
from uuid import UUID, uuid4

import pytest
import rfc8785
from sqlalchemy import text

from mycelial.policy import definition_reference
from mycelial.services.delivery_client import DeliveryClient
from mycelial.services.network_client import NetworkClient
from mycelial.services.settings import ServiceFault
from tests.integration.record_removal_fixtures import all_records, erase_captured_records
from tests.integration.test_work_postgres import WorkEnvironment
from tests.integration.test_work_postgres import allocation_case as allocation_case
from tests.integration.test_work_postgres import authority_environment as authority_environment
from tests.integration.test_work_postgres import disclosure_environment as disclosure_environment
from tests.integration.test_work_postgres import work_environment as work_environment
from tools.recovery_capture_fixture import source_profile
from tools.recovery_journal_records_fixture import read_restore_prefix
from tools.recovery_requester_fixture import requester_call
from tools.restore_drill_fixture import RestoreDrillDatabase

pytestmark = [
    pytest.mark.acceptance("A19", "A55", "A71", "A77", "A82"),
    pytest.mark.skipif(
        os.environ.get("MYCELIAL_RECOVERY_HISTORY_WORK_INTEGRATION") != "1"
        or platform.system() != "Linux",
        reason="requires installed requester, real OAuth peers, TLS PostgreSQL, and custody",
    ),
]

CAPTURED = {
    "acceptance": 60,
    "candidates": 3,
    "capture_root": True,
    "capture_provider": True,
    "capture_provider_checkpoint": True,
    "custody_bytes": 67108864,
}


@pytest.mark.parametrize("authority_environment", ["history_suspended_event"], indirect=True)
@pytest.mark.parametrize(
    "work_environment", [dict(CAPTURED, peer_event_source=True)], indirect=True
)
def test_suspended_peer_cannot_reserve_inbox_capture_quota(
    work_environment: WorkEnvironment,
) -> None:
    e = work_environment
    base = e.disclosure.case[0]
    fixture = base.fixture
    with fixture.admin_login() as login:
        admin = NetworkClient(
            base.network_settings.control_origin,
            UUID(base.network_settings.network_id),
            login,
            tls=fixture.tls,
        )
        try:
            admin.suspend(UUID(fixture.agent_id), 2, "security", command_id=uuid4())
        finally:
            admin.close()
    with e.operator.begin() as connection:
        before = connection.execute(
            text(
                "SELECT count(*) FROM control.recovery_retention_records WHERE record_kind='inbox'"
            )
        ).scalar_one()
    client = DeliveryClient(
        e.settings.public_origin, UUID(e.settings.instance_id), e.requester, tls=fixture.tls
    )
    try:
        for _ in range(2):
            with pytest.raises(ServiceFault) as refused:
                client.publish_peer_event(
                    rfc8785.dumps(
                        {
                            "sourceId": "peer-history-source",
                            "eventId": str(uuid4()),
                            "typeRef": {"name": "changed", "version": "1"},
                            "payload": "operator-selected-signal",
                        }
                    )
                )
            assert refused.value.status == 403
    finally:
        client.close()
    with e.operator.begin() as connection:
        assert (
            connection.execute(
                text(
                    "SELECT count(*) FROM control.recovery_retention_records "
                    "WHERE record_kind='inbox'"
                )
            ).scalar_one()
            == before
        )


def _setup(
    e: WorkEnvironment,
    *,
    require_approval: bool = False,
    seconds: int = 60,
    content_seconds: int = 300,
) -> dict[str, Any]:
    base, _goals, owner, _peer, _provider, goal = e.disclosure.case
    policy = e.disclosure.policies.read(e.source_policy["definitionRef"])["body"]
    policy.update(name="capture-requester-" + uuid4().hex)
    policy["rules"].append(
        {
            "ruleId": "request-echo",
            "operations": ["work.request"],
            "when": {"fact": "/contract/name", "op": "eq", "valueType": "string", "value": "echo"},
            "effect": "require_approval" if require_approval else "allow",
            "reasonCode": "owner_policy",
        }
    )
    e.disclosure.policies.register("policy", policy, command_id=uuid4())
    e.disclosure.policies.change(
        "policy", definition_reference(policy), e.source_policy["revision"], command_id=uuid4()
    )
    content = str(uuid4())
    # This exact application contract accepts only the fixture's finite decision metadata shape.
    registration = {
        "operation": "register",
        "principalId": str(owner.principal_id),
        "contentId": content,
        "deleteBy": (datetime.now(UTC) + timedelta(seconds=content_seconds)).isoformat(),
        "body": {
            "decisionMetadata": {"format": "json", "size": 10},
            "inputDelivery": {"mode": "deferred", "inputRequired": True},
            "constraints": {},
        },
    }
    actual = requester_call(base.fixture, base.service_container, registration)
    assert actual == {"registered": True, "contentId": content}, actual
    now = datetime.now(UTC)
    request = {
        "operation": "run",
        "contentId": content,
        "scopeId": str(uuid4()),
        "operationId": str(uuid4()),
        "goalId": goal["goalRef"]["goalId"],
        "startedAt": now.isoformat(),
        "acceptBy": (now + timedelta(seconds=seconds)).isoformat(),
        "inputDueBy": (now + timedelta(seconds=seconds + 30)).isoformat(),
        "completeBy": (now + timedelta(seconds=seconds + 120)).isoformat(),
    }
    return request


@pytest.mark.parametrize("authority_environment", ["requester_action_retry"], indirect=True)
@pytest.mark.parametrize(
    "work_environment",
    [
        pytest.param(
            {
                "acceptance": 60,
                "candidates": 3,
                "capture_root": True,
                "capture_root_action": True,
                "custody_bytes": 64 * 1024**2,
            },
            id="action-lifecycle",
        )
    ],
    indirect=True,
)
def test_requester_republishes_exact_approval_and_spends_it_with_claim(
    work_environment: WorkEnvironment,
) -> None:
    """Keep the actual provider untouched until the original proposal and grant publish."""
    e = work_environment
    journal = e.recovery_journal
    assert journal is not None
    base = e.disclosure.case[0]
    request = _setup(e, require_approval=True)

    def source_call(**options: Any) -> dict[str, Any]:
        return requester_call(base.fixture, base.service_container, request | options)

    def action_records(operation: str) -> list[dict[str, Any]]:
        return [
            item
            for item in all_records(journal)
            if item["record"]["data"].get("plan", {}).get("operation") == operation
        ]

    pending = source_call(holdApprovalProposal=True)
    assert pending == {"error": "journal_unavailable", "status": 503}
    with base.operator.connect() as connection:
        attempt = connection.execute(
            text(
                "SELECT action_id,request_id,record FROM control.work_attempts "
                "WHERE operation_id=:operation"
            ),
            {"operation": UUID(request["operationId"])},
        ).one()
    assert attempt.record["state"] == "prepared"
    assert "claimId" not in attempt.record
    approval_id = UUID(attempt.record["approvalId"])
    with pytest.raises(ServiceFault, match="not_found"):
        e.client.request(attempt.request_id)
    first = action_records("approval_proposed")
    assert len(first) == 1
    assert first[0]["record"]["phase"] == "intent"
    assert first[0]["record"]["data"]["plan"]["subjectId"] == str(approval_id)

    assert source_call(advance=True, singleStep=True) == {"state": "approval_required"}
    proposed = action_records("approval_proposed")
    assert proposed[0] == first[0]
    assert len(proposed) == 2
    assert proposed[1]["record"]["phase"] == "commit"
    assert proposed[1]["record"]["data"]["intentHash"] == first[0]["recordHash"]
    proposal = e.disclosure.approvals.read(approval_id)
    granted = e.disclosure.approvals.change(
        approval_id,
        proposal["revision"],
        command="grant",
        command_id=uuid4(),
        expires_at=proposal["binding"]["authorityEndsAt"],
    )
    with pytest.raises(ServiceFault, match="not_found"):
        e.client.request(attempt.request_id)

    accepted = source_call(advance=True)
    assert accepted.get("state") == "accepted", accepted
    peer = e.client.request(attempt.request_id)
    assert peer["taskRef"] == accepted["taskRef"]
    consumed = e.disclosure.approvals.read(approval_id)
    assert (consumed["state"], consumed["revision"]) == ("consumed", granted["revision"] + 1)
    evidence = action_records("requester_claim")
    assert [item["record"]["phase"] for item in evidence] == ["intent", "commit"]
    terminal = evidence[1]["record"]["data"]
    assert terminal["intentHash"] == evidence[0]["recordHash"]
    assert terminal["plan"]["subjectId"] == str(attempt.action_id)
    assert terminal["plan"]["requestId"] == str(attempt.request_id)
    assert terminal["approval"]["approvalId"] == str(approval_id)
    assert terminal["approval"]["consumedAt"] == consumed["consumedAt"]
    assert source_call(advance=True) == accepted
    assert action_records("requester_claim") == evidence


@pytest.mark.parametrize("authority_environment", ["history_requester_loss"], indirect=True)
@pytest.mark.parametrize("work_environment", [CAPTURED], indirect=True)
def test_requester_original_decision_send_and_recipient_history_survive_source_loss(
    work_environment: WorkEnvironment,
) -> None:
    e = work_environment
    root, provider = e.recovery_journal, e.provider_journal
    assert root is not None and provider is not None
    base = e.disclosure.case[0]
    request = _setup(e)
    accepted = requester_call(base.fixture, base.service_container, request)
    assert accepted.get("state") == "accepted", accepted
    before = all_records(root)
    assert (
        requester_call(base.fixture, base.service_container, request | {"advance": True})
        == accepted
    )
    after_retry = all_records(root)
    history_kinds = {"work_attempt", "disclosure_decision", "disclosure_send"}

    def own_history(records: list[dict[str, Any]]) -> list[dict[str, Any]]:
        return [
            entry
            for entry in records
            if entry["record"]["data"].get("kind", "").startswith("first_retention_bound")
            and entry["record"]["data"]["boundPlan"]["recordRef"]["recordKind"] in history_kinds
        ]

    assert own_history(after_retry) == own_history(before)
    kinds = {
        entry["record"]["data"]["boundPlan"]["recordRef"]["recordKind"]
        for entry in before
        if entry["record"]["data"].get("kind") == "first_retention_bound"
    }
    assert {"work_attempt", "disclosure_decision", "disclosure_send"} <= kinds
    recipient = all_records(provider)
    received_kinds = {
        entry["record"]["data"]["boundPlan"]["recordRef"]["recordKind"]
        for entry in recipient
        if entry["record"]["data"].get("kind") == "first_retention_bound"
    }
    assert {"disclosure_offer", "inbox"} <= received_kinds
    assert '"decisionMetadata"' not in json.dumps(before)
    fixture = base.fixture
    # All removed containers and the anonymous PG volume belong to this disposable fixture.
    for container in tuple(fixture.containers):
        if not container.startswith("mycelial-identity-pg-"):
            fixture.docker("rm", "--force", "--volumes", container)
            fixture.containers.remove(container)
    if os.environ.get("MYCELIAL_RECOVERY_RECORD_REMOVAL_INTEGRATION") == "1":
        with source_profile(root, base.agent_settings) as source:
            erase_captured_records(
                root,
                source,
                base.operator,
                principal=str(e.disclosure.case[2].principal_id),
                expected={"work_attempt", "disclosure_decision", "disclosure_send"},
            )
        with source_profile(provider, e.settings) as source:
            erase_captured_records(
                provider,
                source,
                e.operator,
                principal=str(e.disclosure.case[2].principal_id),
                expected={"disclosure_offer", "inbox"},
            )
    e.operator.dispose()
    base.operator.dispose()
    before = all_records(root)
    RestoreDrillDatabase.destroy_database_volume(cast(RestoreDrillDatabase, fixture))
    restored = read_restore_prefix(root)
    assert restored["records"] == before
    assert restored["checkpoint"]["coverageScopes"] == []


@pytest.mark.parametrize("authority_environment", ["history_requester_faults"], indirect=True)
@pytest.mark.parametrize("work_environment", [dict(CAPTURED, acceptance=150)], indirect=True)
def test_requester_sql_abort_and_custody_outage_keep_first_identity_before_request_unit(
    work_environment: WorkEnvironment,
) -> None:
    e = work_environment
    journal = e.recovery_journal
    assert journal is not None
    base = e.disclosure.case[0]
    # Two refused runs come before the accepted one inside this window.
    request = _setup(e, seconds=150)
    with base.operator.begin() as connection:
        connection.execute(
            text("""
            CREATE FUNCTION control.abort_request_history_fixture() RETURNS trigger
            LANGUAGE plpgsql AS $$ BEGIN RAISE EXCEPTION 'fixture_abort'; END $$;
            CREATE TRIGGER abort_request_history_fixture BEFORE INSERT ON payload.work_attempts
                FOR EACH ROW EXECUTE FUNCTION control.abort_request_history_fixture();
        """)
        )
    assert requester_call(base.fixture, base.service_container, request).get("status") == 503
    with base.operator.begin() as connection:
        first = connection.execute(
            text(
                "SELECT record_id,bound_plan FROM control.recovery_retention_records "
                "WHERE record_kind='work_attempt'"
            )
        ).one()
        assert (
            connection.execute(text("SELECT count(*) FROM control.work_attempts")).scalar_one() == 0
        )
        connection.execute(
            text("DROP TRIGGER abort_request_history_fixture ON payload.work_attempts")
        )
    journal.pause_custodian()
    try:
        assert requester_call(base.fixture, base.service_container, request).get("status") == 503
    finally:
        journal.resume_custodian()
    with base.operator.begin() as connection:
        after = connection.execute(
            text(
                "SELECT record_id,bound_plan FROM control.recovery_retention_records "
                "WHERE record_kind='work_attempt'"
            )
        ).one()
        assert tuple(after) == tuple(first)
        assert (
            connection.execute(
                text(
                    "SELECT count(*) FROM control.request_allocations "
                    "WHERE record->'binding'->>'operationId'=:operation"
                ),
                {"operation": request["operationId"]},
            ).scalar_one()
            == 0
        )
    # Both failed runs rolled back, so no search exists to advance. The same run starts it.
    accepted = requester_call(base.fixture, base.service_container, request)
    assert accepted.get("state") == "accepted", accepted
    with base.operator.begin() as connection:
        kept = connection.execute(
            text(
                "SELECT record_id,bound_plan FROM control.recovery_retention_records "
                "WHERE record_kind='work_attempt'"
            )
        ).one()
    assert tuple(kept) == tuple(first)
