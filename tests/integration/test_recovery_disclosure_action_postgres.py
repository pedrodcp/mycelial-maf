"""Verify exact original-authority disclosure across an action publication outage."""

from __future__ import annotations

import os
import platform
import time
from collections.abc import Iterator
from contextlib import contextmanager
from datetime import UTC, datetime, timedelta
from typing import Any
from uuid import UUID, uuid4

import pytest
import rfc8785
from sqlalchemy import text

from mycelial.services.disclosure_broker import DisclosureOffer, DisclosureRecipient
from mycelial.services.settings import ServiceFault
from mycelial.services.wire import PageRequest
from tests.integration.test_disclosure_postgres import (
    DisclosureEnvironment,
    activate_sharing,
    disclosure_request,
    registered,
)
from tests.integration.test_disclosure_postgres import (
    disclosure_environment as disclosure_environment,
)
from tests.integration.test_goals_postgres import allocation_case as allocation_case
from tests.integration.test_live_authority import environment as authority_environment
from tests.integration.test_recovery_relay_reclaim_postgres import RECLAIM, SAVE, _refused
from tools.recovery_action_publication_fixture import release_action_publication
from tools.recovery_authority_fixture import AuthorityPublicationSlot
from tools.recovery_capture_fixture import source_profile
from tools.recovery_collection_fixture import collection_call
from tools.recovery_disclosure_sender_fixture import disclosure_as_source, source_token_file
from tools.recovery_journal_fixture import RecoveryJournalFixture
from tools.recovery_journal_records_fixture import read_record_page
from tools.service_fixture import start_service

__all__ = ["allocation_case", "authority_environment", "disclosure_environment"]

pytestmark = [
    pytest.mark.acceptance("A55", "A73", "A77", "A82"),
    pytest.mark.skipif(
        os.environ.get("MYCELIAL_RECOVERY_ACTION_INTEGRATION") != "1"
        or platform.system() != "Linux",
        reason="requires installed disclosure authority and independent action custody",
    ),
]


@contextmanager
def captured_disclosure(
    e: DisclosureEnvironment,
    *,
    hold: str | None = None,
    hold_authority: AuthorityPublicationSlot | None = None,
    capture_history: bool = False,
) -> Iterator[RecoveryJournalFixture]:
    """Enable the action profile on the existing authenticated disclosure service."""
    base = e.case[0]
    fixture = base.fixture
    original_service = base.service_container
    journal = RecoveryJournalFixture.start(
        authority_id=e.settings.instance_id, total_bytes=64 * 1048576
    )
    try:
        registry = journal.read_registry()
        registry["registryRevision"] += 1
        for registration in registry["authorities"][0]["sources"]:
            scopes = {*registration["scopes"], "action"}
            if capture_history:
                # Ticket 48: the journal-profile service also captures its inbox
                # and outbox as ``delivery`` records with ``accounting`` queue facts.
                scopes.update({"accounting", "deletion", "delivery"})
            if hold_authority is not None:
                scopes.add("revocation")
                if registration["role"] == "producer":
                    registration["revocationFamilies"] = [
                        "membership_observations",
                        "policy_activations",
                    ]
            registration["scopes"] = sorted(scopes)
        journal.replace_registry(registry)
        journal.start_custodian()
        fixture.docker("stop", "--time", "1", original_service)
        base.service_container = start_service(
            fixture,
            e.settings,
            journal.image,
            action_journal=journal,
            recovery_journal=journal if capture_history else None,
            action_publication_fault=hold,
            authority_journal=journal if hold_authority is not None else None,
            authority_publication_fault=hold_authority,
        )
        yield journal
    finally:
        if base.service_container != original_service:
            fixture.docker("rm", "--force", "--volumes", base.service_container)
            fixture.containers.remove(base.service_container)
            base.service_container = original_service
        journal.close()


@pytest.mark.parametrize("authority_environment", ["recovery-disclosure-action"], indirect=True)
def test_disclosure_claim_and_approval_are_spent_once_before_acknowledgement(
    disclosure_environment: DisclosureEnvironment,
) -> None:
    e = disclosure_environment
    base = e.case[0]
    activate_sharing(e, "require_approval")
    body = disclosure_request(e, registered(e))
    with captured_disclosure(e, hold="disclosure_decision_claimed") as journal:
        requested = e.sender.request(body)
        assert requested["state"] == "pending" and requested["claimState"] == "unclaimed"
        identifier = UUID(requested["disclosureId"])
        approval = next(
            item
            for item in e.approvals.approvals(PageRequest(100))["items"]
            if item["binding"]["actionId"] == body["actionId"]
        )
        approval_id = UUID(approval["approvalId"])
        granted = e.approvals.change(
            approval_id, approval["revision"], command="grant", command_id=uuid4()
        )
        approved = e.sender.read(identifier)
        assert approved["state"] == "approved" and approved["claimState"] == "unclaimed"

        with pytest.raises(ServiceFault, match="^temporarily_unavailable$") as pending:
            e.recipient.claim(identifier, body)
        assert pending.value.status == 503
        with pytest.raises(ServiceFault, match="^temporarily_unavailable$"):
            e.sender.read(identifier)
        with base.operator.begin() as connection:
            claim, claim_time, revision, change = connection.execute(
                text(
                    "SELECT claim_id,claimed_at,revision,recovery_action_change_id "
                    "FROM control.disclosure_decisions WHERE disclosure_id=:id"
                ),
                {"id": identifier},
            ).one()
            spent = connection.execute(
                text(
                    "SELECT consumed_claim_id,record->>'state',record->>'revision' "
                    "FROM control.approvals WHERE approval_id=:id"
                ),
                {"id": approval_id},
            ).one()
        assert claim is not None and change is not None and revision == approved["revision"] + 1
        assert tuple(spent) == (claim, "consumed", str(granted["revision"] + 1))
        pending_records = read_record_page(journal, after_sequence=0, limit=64)["records"]
        pending_phases = [
            item["record"]["phase"]
            for item in pending_records
            if item["record"]["data"].get("plan", {}).get("changeId") == str(change)
        ]
        assert pending_phases == ["intent"]
        with pytest.raises(ServiceFault, match="^temporarily_unavailable$"):
            e.recipient.claim(identifier, body)

        release_action_publication(base.fixture, base.service_container)
        claimed = e.recipient.claim(identifier, body)
        assert claimed["claimState"] == "claimed" and claimed["revision"] == revision
        assert claimed["claimedAt"] == claim_time.isoformat().replace("+00:00", "Z")
        assert e.sender.read(identifier) == claimed
        assert e.recipient.claim(identifier, body) == claimed
        records = read_record_page(journal, after_sequence=0, limit=64)["records"]
        matching = [
            entry["record"]
            for entry in records
            if entry["record"]["phase"] == "commit"
            and entry["record"]["data"].get("plan", {}).get("changeId") == str(change)
        ]
        assert len(matching) == 1 and matching[0]["phase"] == "commit"
        capsule = matching[0]["data"]
        assert capsule["plan"]["claimId"] == str(claim)
        assert capsule["approval"]["approvalId"] == str(approval_id)
        assert "originRef" not in str(capsule) and "purpose" not in str(capsule)

        # Local elapsed authority must close even while independent custody is down.
        ends = datetime.now(UTC) + timedelta(seconds=10)
        elapsed_body = disclosure_request(e, registered(e))
        elapsed_body["completeBy"] = ends.isoformat().replace("+00:00", "Z")
        elapsed = e.sender.request(elapsed_body)
        elapsed_id = UUID(elapsed["disclosureId"])
        journal.stop_custodian()
        time.sleep(max(0, (ends - datetime.now(UTC)).total_seconds()) + 0.05)
        with pytest.raises(ServiceFault, match="^temporarily_unavailable$") as expired:
            e.sender.read(elapsed_id)
        assert expired.value.status == 503
        with base.operator.begin() as connection:
            row = connection.execute(
                text(
                    "SELECT d.state, d.revision, g.change_id "
                    "FROM control.disclosure_decisions d "
                    "JOIN control.recovery_action_change_gaps g "
                    "ON g.change_id=d.recovery_action_change_id WHERE d.disclosure_id=:id"
                ),
                {"id": elapsed_id},
            ).one()
        assert row.state == "expired" and row.revision == elapsed["revision"] + 1
        assert row.change_id is not None


@pytest.mark.parametrize("authority_environment", ["recovery-disclosure-send"], indirect=True)
def test_disclosure_send_needs_published_claim_and_never_replays_spent_transport(
    disclosure_environment: DisclosureEnvironment,
) -> None:
    e = disclosure_environment
    base, _, _, sender, _, goal = e.case
    activate_sharing(e)
    content = registered(e)
    source_files = {
        "disclosure-sender.json": source_token_file(e.sessions[0]),
        "disclosure-network.json": source_token_file(base.gate.session),
    }
    now = datetime.now(UTC)
    scope: dict[str, Any] = {
        "scopeId": str(uuid4()),
        "senderPrincipal": str(sender.principal_id),
        "recipientId": base.fixture.second_agent_id,
        "artifactId": str(content.artifact_id),
        "context": {"kind": "goal", "goalRef": goal["goalRef"]},
        "networkOrigin": base.gate.network.origin,
        "networkPrincipal": str(base.gate.principal),
        "issuer": base.gate.issuer,
        "startedAt": now.isoformat(),
        "completeBy": (now + timedelta(minutes=3)).isoformat(),
    }
    recipient = DisclosureRecipient(
        UUID(scope["recipientId"]), {UUID(e.settings.instance_id): e.recipient}
    )
    with (
        captured_disclosure(e) as journal,
        source_profile(journal, e.settings, additional_files=source_files) as volume,
    ):
        actions = []
        for hold in (True, False):
            action = str(uuid4())
            actions.append(action)
            request = scope | {"actionId": action, "transferId": str(uuid4())}
            prepared = disclosure_as_source(journal, volume, request | {"operation": "prepare"})
            assert "error" not in prepared, prepared
            offer = DisclosureOffer(
                rfc8785.dumps(prepared["binding"]), rfc8785.dumps(prepared["decisions"])
            )
            recipient.claim(offer)
            dispatch = request | {"operation": "dispatch"}
            first = disclosure_as_source(journal, volume, dispatch | {"holdClaim": hold})
            retry = disclosure_as_source(journal, volume, dispatch)
            if hold:
                assert first == {"error": "journal_unavailable", "status": 503, "observed": []}
                assert retry["state"] == "uncertain" and retry["outcome"] == "unknown"
            else:
                assert first["state"] == retry["state"] == "settled"
                assert first["outcome"] == retry["outcome"] == "delivered"
                assert first["claimId"] == retry["claimId"]
                assert len(first["observed"]) == 1
                assert first["observed"][0]["claimSequence"] > 0
                assert first["observed"][0]["dataSha256"] == content.origin_ref["sha256"]
            assert retry["observed"] == []
        records = read_record_page(journal, after_sequence=0, limit=64)["records"]
        phases = [
            item["record"]["data"]["plan"]["operation"]
            for item in records
            if item["record"]["phase"] == "commit"
            and item["record"]["data"].get("plan", {}).get("family") == "disclosure_sends"
        ]
        assert phases.count("disclosure_send_prepared") == 2
        assert phases.count("disclosure_send_claimed") == 2
        assert phases.count("disclosure_send_observed") == 1
        _reclaim_closed_disclosures(e, journal, volume, *actions)
        # The markers still answer the exact retry, and nothing is sent again.
        assert disclosure_as_source(journal, volume, dispatch) == retry


def _reclaim_closed_disclosures(
    e: DisclosureEnvironment,
    journal: RecoveryJournalFixture,
    volume: str,
    uncertain: str,
    settled: str,
) -> None:
    """Replace the relays of settled sends and claimed decisions with markers."""
    operator = e.case[0].operator
    with operator.begin() as connection:
        decisions = [
            row.disclosure_id
            for row in connection.execute(
                text(
                    "SELECT disclosure_id FROM control.disclosure_decisions WHERE state='approved'"
                )
            )
        ]
    assert len(decisions) == 2
    views = [e.sender.read(identifier) for identifier in decisions]
    reclaim = {
        "operation": "reclaim_actions",
        "principalId": str(e.case[3].principal_id),
        "captureAction": True,
        "actionOnly": True,
    }
    # The first pass leaves one relay for each item, and the second one seals it.
    for _ in range(2):
        assert collection_call(journal, volume, reclaim) == {"reclaimed": True}
    with operator.begin() as connection:
        kept = connection.execute(
            text("""
                SELECT DISTINCT family,subject::text
                FROM control.recovery_action_changes WHERE family LIKE 'disclosure%'
            """)
        ).all()
        markers = connection.execute(
            text("""
                SELECT facts->>'family' AS family,row_key::text AS subject
                FROM control.recovery_relay_tombstones WHERE relay_kind='action_change'
            """)
        ).all()
        # The delete step itself keeps the relay of a send with an unknown result.
        batch = {
            "kind": "action_change",
            "operation": uuid4(),
            **connection.execute(
                text("""
                    SELECT array_agg(change_id) AS keys,
                        array_agg(terminal_receipt->>'recordHash') AS hashes
                    FROM (SELECT * FROM control.recovery_action_changes
                        WHERE subject=CAST(:subject AS uuid) ORDER BY ordinal DESC LIMIT 1) c
                """),
                {"subject": uncertain},
            )
            .mappings()
            .one(),
        }
        outer = connection.begin_nested()
        connection.execute(SAVE, batch)
        _refused(connection, RECLAIM, batch, "premature_relay_reclaim")
        outer.rollback()
    assert [tuple(row) for row in kept] == [("disclosure_sends", uncertain)]
    assert {tuple(row) for row in markers} == {
        ("disclosure_sends", settled),
        *(("disclosure_decisions", str(identifier)) for identifier in decisions),
    }
    assert [e.sender.read(identifier) for identifier in decisions] == views


def _request_with_pending_history(
    e: DisclosureEnvironment, request: dict[str, Any]
) -> tuple[UUID, int]:
    """Confirm the original decision owns private SQL with no terminal publication."""
    with pytest.raises(ServiceFault, match="^temporarily_unavailable$") as history:
        e.sender.request(request)
    assert history.value.status == 503
    with e.case[0].operator.begin() as connection:
        pending = connection.execute(
            text(
                "SELECT d.disclosure_id,d.state,d.revision,d.claim_id,r.terminal_receipt "
                "FROM control.disclosure_decisions d "
                "JOIN payload.disclosure_decisions p USING (disclosure_id) "
                "JOIN control.recovery_retention_records r "
                "ON r.bound_plan->'recordRef'->>'recordId'=d.disclosure_id::text "
                "WHERE action_id=:action AND r.record_kind='disclosure_decision' "
                "AND r.completion IS NOT NULL"
            ),
            {"action": UUID(request["actionId"])},
        ).one()
    assert pending.state == "approved" and pending.claim_id is None
    assert pending.terminal_receipt is None
    return pending.disclosure_id, pending.revision


def _assert_revoked_with_gap(
    e: DisclosureEnvironment, request: dict[str, Any], identifier: UUID, revision: int
) -> None:
    with pytest.raises(ServiceFault, match="^temporarily_unavailable$") as blocked:
        e.recipient.claim(identifier, request)
    assert blocked.value.status == 503
    with e.case[0].operator.begin() as connection:
        state = connection.execute(
            text(
                "SELECT d.state, d.revision, d.claim_id, g.change_id "
                "FROM control.disclosure_decisions d "
                "JOIN control.recovery_action_change_gaps g "
                "ON g.change_id=d.recovery_action_change_id "
                "AND g.family='disclosure_decisions' AND g.subject=d.disclosure_id "
                "WHERE d.disclosure_id=:id"
            ),
            {"id": identifier},
        ).one()
    assert state.state == "revoked" and state.revision == revision + 1
    assert state.claim_id is None and state.change_id is not None


def _cancel_fixture_goal(
    e: DisclosureEnvironment,
    journal: RecoveryJournalFixture,
    volume: str,
    *,
    capture_policy: bool = False,
) -> None:
    """Perform the isolated fixture cancellation through the enrolled source during outage."""
    base, _, owner, _, _, goal = e.case
    goal_id = UUID(goal["goalRef"]["goalId"])
    with base.operator.begin() as connection:
        revision = connection.execute(
            text("SELECT (record->>'revision')::int FROM control.goals WHERE goal_id=:id"),
            {"id": goal_id},
        ).scalar_one()
    cancelled = collection_call(
        journal,
        volume,
        {
            "operation": "goal_change",
            "principalId": str(owner.principal_id),
            "goalId": str(goal_id),
            "captureAction": True,
            "capturePolicyAuthority": capture_policy,
            "body": {
                "commandId": str(uuid4()),
                "goalId": str(goal_id),
                "expectedRevision": revision,
                "command": "cancel",
            },
        },
    )
    if "error" in cancelled:
        assert cancelled == {"error": "journal_capture_pending", "status": 503}
    with base.operator.begin() as connection:
        committed = connection.execute(
            text("SELECT record FROM control.goals WHERE goal_id=:id"),
            {"id": goal_id},
        ).scalar_one()
    assert committed["lifecycle"] == "cancelled"
    assert committed["revision"] == revision + 1


@pytest.mark.parametrize(
    "authority_environment", ["recovery-disclosure-policy-revoke"], indirect=True
)
def test_unpublished_policy_revocation_closes_disclosure_during_custody_outage(
    disclosure_environment: DisclosureEnvironment,
) -> None:
    e = disclosure_environment
    base = e.case[0]
    active = activate_sharing(e)
    request = disclosure_request(e, registered(e))
    with captured_disclosure(
        e, hold="disclosure_decision", hold_authority="policy", capture_history=True
    ) as journal:
        identifier, revision = _request_with_pending_history(e, request)
        with pytest.raises(ServiceFault, match="^temporarily_unavailable$") as revoke:
            e.policies.change(
                "policy",
                active["definitionRef"],
                active["revision"],
                command="revoke",
                command_id=uuid4(),
            )
        assert revoke.value.status == 503
        with base.operator.begin() as connection:
            policy = connection.execute(
                text(
                    "SELECT a.record->>'state' AS state, p.terminal_receipt "
                    "FROM control.activation_slots s JOIN control.definition_activations a "
                    "USING (activation_id) JOIN control.recovery_authority_outbox p "
                    "ON p.topic=s.slot AND p.sequence=s.recovery_sequence WHERE s.slot='policy'"
                )
            ).one()
        assert policy.state == "revoked" and policy.terminal_receipt is None
        journal.stop_custodian()
        _assert_revoked_with_gap(e, request, identifier, revision)
        with source_profile(journal, e.settings) as volume:
            _cancel_fixture_goal(e, journal, volume, capture_policy=True)


@pytest.mark.parametrize(
    "authority_environment", ["recovery-disclosure-consent-revoke"], indirect=True
)
def test_withdrawn_consent_closes_disclosure_when_private_history_is_pending(
    disclosure_environment: DisclosureEnvironment,
) -> None:
    e = disclosure_environment
    base, _, owner, _, _, _ = e.case
    active = activate_sharing(e)
    origin = registered(e)
    request = disclosure_request(e, origin)
    with (
        captured_disclosure(e, hold="disclosure_decision", capture_history=True) as journal,
        source_profile(journal, e.settings) as volume,
    ):
        identifier, revision = _request_with_pending_history(e, request)
        journal.stop_custodian()
        denied = collection_call(
            journal,
            volume,
            {
                "operation": "set_consent",
                "principalId": str(owner.principal_id),
                "captureAction": True,
                "contentId": str(origin.artifact_id),
                "expectedRevision": origin.revision,
                "allowed": False,
            },
        )
        assert denied == {"error": "journal_capture_gap", "status": 503}
        with base.operator.begin() as connection:
            consent = connection.execute(
                text(
                    "SELECT o.revision,o.control_retention_allowed,c.local_gap,c.terminal_receipt "
                    "FROM control.origin_contents o JOIN control.recovery_consent_outbox c "
                    "ON c.content_id=o.artifact_id AND c.after_revision=o.revision "
                    "WHERE o.artifact_id=:id"
                ),
                {"id": origin.artifact_id},
            ).one()
            policy = connection.execute(
                text(
                    "SELECT a.record FROM control.activation_slots s "
                    "JOIN control.definition_activations a USING (activation_id) "
                    "WHERE s.slot='policy'"
                )
            ).scalar_one()
        assert consent.revision == origin.revision + 1
        assert consent.control_retention_allowed is False
        assert consent.local_gap is True and consent.terminal_receipt is None
        assert policy == active and policy["state"] == "active"
        _assert_revoked_with_gap(e, request, identifier, revision)
        _cancel_fixture_goal(e, journal, volume)
