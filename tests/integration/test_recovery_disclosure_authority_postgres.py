"""Check that installed disclosure claims wait for signed limits publication."""

from __future__ import annotations

import os
import platform
from collections.abc import Iterator
from contextlib import contextmanager
from uuid import UUID, uuid4

import pytest
from sqlalchemy import text

from mycelial.limits import reference_limits
from mycelial.policy import definition_reference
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
from tools.recovery_authority_fixture import release_authority_publication
from tools.recovery_journal_fixture import RecoveryJournalFixture
from tools.service_fixture import start_service

__all__ = ["allocation_case", "authority_environment", "disclosure_environment"]

pytestmark = [
    pytest.mark.acceptance("A55", "A73", "A77", "A82"),
    pytest.mark.skipif(
        os.environ.get("MYCELIAL_RECOVERY_AUTHORITY_INTEGRATION") != "1"
        or platform.system() != "Linux",
        reason="requires installed disclosure service with independent authority custody",
    ),
]


@contextmanager
def _captured_disclosure(e: DisclosureEnvironment) -> Iterator[RecoveryJournalFixture]:
    base = e.case[0]
    fixture = base.fixture
    original_service = base.service_container
    original_containers = set(fixture.containers)
    journal = RecoveryJournalFixture.start(authority_id=e.settings.instance_id)
    try:
        registry = journal.read_registry()
        registry["registryRevision"] += 1
        for source in registry["authorities"][0]["sources"]:
            source["scopes"].append("revocation")
            if source["role"] == "producer":
                source["revocationFamilies"] = ["membership_observations", "policy_activations"]
        journal.replace_registry(registry)
        journal.start_custodian()
        fixture.docker("stop", "--time", "1", original_service)
        base.service_container = start_service(
            fixture,
            e.settings,
            journal.image,
            authority_journal=journal,
            authority_publication_fault="limits",
        )
        yield journal
    finally:
        try:
            for name in tuple(fixture.containers):
                if name not in original_containers:
                    fixture.docker("rm", "--force", "--volumes", name)
                    fixture.containers.remove(name)
            base.service_container = original_service
        finally:
            journal.close()


@pytest.mark.parametrize("authority_environment", ["recovery-disclosure"], indirect=True)
def test_recipient_claim_waits_for_limits_publication(
    disclosure_environment: DisclosureEnvironment,
) -> None:
    e = disclosure_environment
    base = e.case[0]
    activate_sharing(e, "require_approval")
    request = disclosure_request(e, registered(e))
    with _captured_disclosure(e) as journal:
        limits = reference_limits()
        limits["name"] = "disclosure-limits-" + uuid4().hex
        reference = definition_reference(limits)
        e.policies.register("limits", limits, command_id=uuid4())

        proposed = e.sender.request(request)
        assert proposed["state"] == "pending" and proposed["claimState"] == "unclaimed"
        disclosure = UUID(proposed["disclosureId"])
        approval = next(
            record
            for record in e.approvals.approvals(PageRequest(100))["items"]
            if record["binding"]["actionId"] == request["actionId"]
        )
        approval_id = UUID(approval["approvalId"])
        granted = e.approvals.change(
            approval_id, approval["revision"], command="grant", command_id=uuid4()
        )
        assert granted["state"] == "granted"
        eligible = e.sender.read(disclosure)
        assert eligible["state"] == "approved" and eligible["claimState"] == "unclaimed"

        command = uuid4()
        with pytest.raises(ServiceFault, match="^temporarily_unavailable$") as pending_ack:
            e.policies.change("limits", reference, 0, command_id=command)
        assert pending_ack.value.status == 503
        with base.operator.begin() as connection:
            transaction = connection.execute(
                text(
                    "SELECT intent_receipt->>'transactionId' "
                    "FROM control.recovery_authority_outbox "
                    "WHERE topic='limits' AND sequence=1 AND terminal_receipt IS NULL"
                )
            ).scalar_one()
        assert journal.sdk("transaction", role="reader", transactionId=transaction)["state"] == (
            "pending"
        )
        with pytest.raises(ServiceFault, match="^temporarily_unavailable$") as pending_claim:
            e.recipient.claim(disclosure, request)
        assert pending_claim.value.status == 503
        assert e.approvals.read(approval_id) == granted

        release_authority_publication(base.fixture, base.service_container)
        activated = e.policies.change("limits", reference, 0, command_id=command)
        assert activated["state"] == "active" and activated["revision"] == 1
        assert journal.sdk("transaction", role="reader", transactionId=transaction)["state"] == (
            "committed"
        )
        claimed = e.recipient.claim(disclosure, request)
        assert claimed["claimState"] == "claimed"
        assert claimed["claimedByAgentId"] == request["recipientAgentId"]
        assert claimed["policyRef"] == eligible["policyRef"]
        assert claimed["expiresAt"] == eligible["expiresAt"]
        consumed = e.approvals.read(approval_id)
        assert consumed["state"] == "consumed"
        assert consumed["actionIntentId"] == request["actionId"]
        assert consumed["grantedAt"] == granted["grantedAt"]
        assert consumed["expiresAt"] == granted["expiresAt"]
        assert e.recipient.claim(disclosure, request) == claimed
        assert e.approvals.read(approval_id) == consumed
