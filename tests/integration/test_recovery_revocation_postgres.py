"""Retain scoped identity denials through an independent operator producer."""

from __future__ import annotations

import hashlib
import os
import platform
import secrets
from concurrent.futures import ThreadPoolExecutor
from typing import Any
from uuid import UUID, uuid4

import pytest
import rfc8785
from sqlalchemy import text

from mycelial.services.database import create_pool
from mycelial.services.settings import ServiceFault
from mycelial.services.store import ControlStore
from tools.human_fixture import HUMAN_CLIENT
from tools.recovery_journal_fixture import RecoveryJournalFixture
from tools.recovery_journal_records_fixture import read_record_page
from tools.recovery_revocation_fixture import revocation_producers
from tools.restore_drill_fixture import RestoreDrillDatabase

pytestmark = [
    pytest.mark.acceptance("A55", "A77", "A82"),
    pytest.mark.skipif(
        os.environ.get("MYCELIAL_RECOVERY_REVOCATION_INTEGRATION") != "1"
        or platform.system() != "Linux",
        reason="requires installed operator SDK, real TLS PG and distinct-UID journal custody",
    ),
]


def test_operator_revocation_requires_scoped_independent_custody_and_keeps_exact_retry() -> None:
    """Only the registered operator producer can durably acknowledge this denial."""
    journal = RecoveryJournalFixture.start()
    source = None
    operator = None
    try:
        source = RestoreDrillDatabase.start()
        assert isinstance(source, RestoreDrillDatabase)
        settings, migrator = source.provision(
            "revocation_capture",
            owner=uuid4().int,
            agent=UUID(journal.authority_id).int,
            network=uuid4().int,
        )
        operator = create_pool(migrator, 1, control=False)
        issuer = source.issuer
        with revocation_producers(journal, migrator, settings.database) as producers:
            unavailable = producers.revoke(issuer, "client", HUMAN_CLIENT, "compromised")
            assert unavailable == {"error": "journal_unavailable"}
            with operator.begin() as connection:
                assert (
                    connection.execute(
                        text("SELECT count(*) FROM control.identity_revocations")
                    ).scalar_one()
                    == 0
                )
            journal.start_custodian()
            # The runtime has its own genuine UID, fencing key and runtime DB
            # credential. No operator key/DB credential is mounted into it.
            forbidden_reference = "runtime-cannot-revoke-this-client"
            forbidden = producers.revoke(
                issuer, "client", forbidden_reference, "compromised", role="runtime"
            )
            assert forbidden == {"error": "journal_forbidden"}
            with operator.begin() as connection:
                assert (
                    connection.execute(
                        text("SELECT count(*) FROM control.identity_revocations")
                    ).scalar_one()
                    == 0
                )
            clean = journal.sdk("checkpoint", role="reader", challenge=secrets.token_hex(32))
            assert clean["unresolvedCount"] == 0 and clean["coverageScopes"] == []
            interrupted = producers.revoke(
                issuer, "client", HUMAN_CLIENT, "compromised", interrupt_after_intent=True
            )
            assert interrupted == {"interruptedAfterIntent": True}
            with operator.begin() as connection:
                assert (
                    connection.execute(
                        text("SELECT count(*) FROM control.identity_revocations")
                    ).scalar_one()
                    == 0
                )
            pending = journal.sdk("checkpoint", role="reader", challenge=secrets.token_hex(32))
            assert pending["unresolvedCount"] == 1
            entries = read_record_page(journal, after_sequence=0, limit=64)["records"]
            intents = [
                entry
                for entry in entries
                if entry["record"]["phase"] == "intent"
                and entry["record"]["scopes"] == ["revocation"]
                and entry["record"]["producerServiceId"] == producers.operator_service_id
            ]
            assert len(intents) == 1
            pending_transaction = journal.sdk(
                "transaction", role="reader", transactionId=intents[0]["record"]["transactionId"]
            )
            assert pending_transaction["state"] == "pending"
            assert pending_transaction["intentReceipt"]["recordHash"] == intents[0]["recordHash"]
            # The same privileged DB operator cannot bypass a reserved first
            # intent by omitting its profile after the source process crashed.
            omitted = producers.revoke(
                issuer, "client", HUMAN_CLIENT, "compromised", omit_profile=True
            )
            assert omitted == {"error": "journal_profile_required"}
            with operator.begin() as connection:
                assert (
                    connection.execute(
                        text("SELECT count(*) FROM control.identity_revocations")
                    ).scalar_one()
                    == 0
                )
            after_omission = journal.sdk(
                "checkpoint", role="reader", challenge=secrets.token_hex(32)
            )
            assert after_omission["headSequence"] == pending["headSequence"]
            assert after_omission["headHash"] == pending["headHash"]
            assert after_omission["unresolvedCount"] == 1
            assert read_record_page(journal, after_sequence=0, limit=64)["records"] == entries
            assert (
                journal.sdk(
                    "transaction",
                    role="reader",
                    transactionId=intents[0]["record"]["transactionId"],
                )
                == pending_transaction
            )
            accepted = producers.revoke(issuer, "client", HUMAN_CLIENT, "compromised")
            assert accepted == {"revoked": True}
            resumed = journal.sdk("checkpoint", role="reader", challenge=secrets.token_hex(32))
            assert resumed["unresolvedCount"] == 0
            assert resumed["headSequence"] == pending["headSequence"] + 1
            with operator.begin() as connection:
                denial = dict(
                    connection.execute(
                        text(
                            "SELECT issuer,kind,reference,reason_code,"
                            "recorded_at::text AS recorded_at "
                            "FROM control.identity_revocations"
                        )
                    )
                    .mappings()
                    .one()
                )
                relay = dict(
                    connection.execute(
                        text(
                            "SELECT transaction_id,intent_receipt,capsule,terminal_receipt "
                            "FROM control.recovery_revocation_outbox"
                        )
                    )
                    .mappings()
                    .one()
                )
            assert denial["issuer"] == issuer
            assert denial["kind"] == "client" and denial["reference"] == HUMAN_CLIENT
            assert denial["reason_code"] == "compromised"
            transition: dict[str, Any] = {
                "kind": "identity_revoked",
                "issuer": issuer,
                "referenceKind": "client",
                "reference": HUMAN_CLIENT,
            }
            expected_binding = hashlib.sha256(rfc8785.dumps(transition)).hexdigest()
            assert relay["capsule"] == {
                **transition,
                "intentHash": relay["intent_receipt"]["recordHash"],
            }
            transaction_id = str(relay["transaction_id"])
            independent = journal.sdk("transaction", role="reader", transactionId=transaction_id)
            assert independent["state"] == "committed"
            assert independent["intentReceipt"] == relay["intent_receipt"]
            assert independent["terminalReceipt"] == relay["terminal_receipt"]
            assert independent["intentReceipt"]["bindingSha256"] == expected_binding
            assert independent["terminalReceipt"]["bindingSha256"] == expected_binding
            assert (
                independent["terminalReceipt"]["sequence"]
                > independent["intentReceipt"]["sequence"]
            )
            with pytest.raises(ServiceFault, match="identity_revoked"):
                with operator.begin() as connection:
                    connection.execute(
                        text("SELECT singleton FROM control.storage_usage FOR UPDATE")
                    )
                    ControlStore.assert_trust(
                        connection,
                        issuer,
                        "known-unrevoked-kid",
                        HUMAN_CLIENT,
                        "known-unrevoked-proof",
                    )
            before_retry = journal.sdk("checkpoint", role="reader", challenge=secrets.token_hex(32))
            # Existing API duplicates never undo a denial or replace its first
            # reason. They must also replay the same independent terminal receipt.
            assert producers.revoke(issuer, "client", HUMAN_CLIENT, "rotated") == {"revoked": True}
            with operator.begin() as connection:
                unchanged_denial = dict(
                    connection.execute(
                        text(
                            "SELECT issuer,kind,reference,reason_code,"
                            "recorded_at::text AS recorded_at "
                            "FROM control.identity_revocations"
                        )
                    )
                    .mappings()
                    .one()
                )
                unchanged_relay = dict(
                    connection.execute(
                        text(
                            "SELECT transaction_id,intent_receipt,capsule,terminal_receipt "
                            "FROM control.recovery_revocation_outbox"
                        )
                    )
                    .mappings()
                    .one()
                )
            assert unchanged_denial == denial and unchanged_relay == relay
            after_retry = journal.sdk("checkpoint", role="reader", challenge=secrets.token_hex(32))
            assert after_retry["headSequence"] == before_retry["headSequence"]
            assert after_retry["headHash"] == before_retry["headHash"]
            assert after_retry["unresolvedCount"] == 0
            assert after_retry["completeThrough"] == after_retry["headSequence"]
            assert after_retry["coverageScopes"] == []
            assert after_retry["baselineHash"] is after_retry["stateRoot"] is None
            # Two independent source processes may observe no local relay before
            # either commits. They must converge on one irreversible denial and
            # one custody transaction, including its reserved terminal space.
            concurrent_target = "duplicate-revocation-" + uuid4().hex
            with ThreadPoolExecutor(max_workers=2) as executor:
                attempts = [
                    executor.submit(
                        producers.revoke, issuer, "client", concurrent_target, "compromised"
                    )
                    for _ in range(2)
                ]
                assert [attempt.result(timeout=30) for attempt in attempts] == [
                    {"revoked": True},
                    {"revoked": True},
                ]
            with operator.begin() as connection:
                assert (
                    connection.execute(
                        text("SELECT count(*) FROM control.recovery_revocation_outbox")
                    ).scalar_one()
                    == 2
                )
            after_race = journal.sdk("checkpoint", role="reader", challenge=secrets.token_hex(32))
            assert after_race["headSequence"] == after_retry["headSequence"] + 2
            assert after_race["unresolvedCount"] == 0
            assert after_race["completeThrough"] == after_race["headSequence"]
    finally:
        if operator is not None:
            operator.dispose()
        if source is not None:
            source.close()
        journal.close()
