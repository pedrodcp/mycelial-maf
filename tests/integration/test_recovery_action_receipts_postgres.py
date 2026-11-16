"""Authenticate retained broker receipts before successful execution acknowledgement."""

from __future__ import annotations

import os
import platform
from pathlib import Path

import pytest

from tests.integration.test_broker_postgres import Environment
from tests.integration.test_broker_postgres import authority_environment as _authority_environment
from tests.integration.test_broker_postgres import environment as _broker_environment
from tests.integration.test_recovery_action_postgres import _action_request
from tools.recovery_accounting_fixture import source_network_profile
from tools.recovery_action_fixture import action_as_producer, source_action_transport
from tools.recovery_capture_fixture import source_profile
from tools.recovery_journal_fixture import RecoveryJournalFixture
from tools.recovery_journal_records_fixture import read_record_page

authority_environment = _authority_environment
broker_environment = _broker_environment

pytestmark = [
    pytest.mark.acceptance("A53", "A55", "A77", "A82"),
    pytest.mark.skipif(
        os.environ.get("MYCELIAL_RECOVERY_ACTION_RECEIPTS_INTEGRATION") != "1"
        or platform.system() != "Linux",
        reason="requires installed protected broker, real membership/HTTPS, TLS PG and custody",
    ),
]


@pytest.mark.parametrize(
    "authority_environment", ["retained-claim-receipt"], indirect=True, scope="module"
)
def test_unsigned_claim_marker_cannot_acknowledge_execution(
    broker_environment: Environment,
) -> None:
    """A spent claim cannot gain a successful ACK from an unsigned source-local marker."""
    e, base = broker_environment, broker_environment.authority
    journal = RecoveryJournalFixture.start(authority_id=base.agent_settings.instance_id)
    try:
        registry = journal.read_registry()
        registry["registryRevision"] = 2
        for producer in registry["authorities"][0]["sources"]:
            producer["scopes"] = ["action", "fencing"]
        journal.replace_registry(registry)
        journal.start_custodian()
        request, ca_pem = _action_request(e)
        with (
            source_profile(journal, base.agent_settings) as source_volume,
            source_network_profile(
                journal,
                base.gate.session,
                network_origin=base.gate.network.origin,
                issuer=base.gate.issuer,
                principal=base.gate.principal,
                ca_file=Path(base.agent_settings.database.ca_file),
            ) as network_volume,
            source_action_transport(
                journal, e.manifest.model_dump(mode="json"), ca_pem
            ) as transport,
        ):
            interrupted = action_as_producer(
                journal,
                source_volume,
                network_volume,
                transport,
                {**request, "interruptBeforeTerminal": True, "terminalKind": "action_claimed"},
            )
            assert interrupted.get("interruptedBeforeTerminal") is True, interrupted
            action = interrupted["actionId"]
            assert e.destination.effects == []
            records = read_record_page(journal, after_sequence=0, limit=64)["records"]
            intents = [r["record"] for r in records if r["record"]["phase"] == "intent"]
            assert len(intents) == 1
            transaction = intents[0]["transactionId"]
            pending = journal.sdk("transaction", role="reader", transactionId=transaction)
            assert pending["state"] == "pending" and pending["terminalReceipt"] is None
            assert action_as_producer(
                journal,
                source_volume,
                network_volume,
                transport,
                {
                    **request,
                    "operation": "corruptClaimPublication",
                    "actionId": action,
                },
            ) == {"corrupted": True}
            retried = action_as_producer(journal, source_volume, network_volume, transport, request)
            assert retried == {"error": "journal_identity_mismatch", "status": 403}, (
                "unsigned local claim progress permitted execution acknowledgement",
                retried,
            )
            assert e.destination.effects == []
            assert journal.sdk("transaction", role="reader", transactionId=transaction) == pending
            assert read_record_page(journal, after_sequence=0, limit=64)["records"] == records
    finally:
        journal.close()
