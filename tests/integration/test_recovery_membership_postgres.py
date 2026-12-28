"""Retain network-owned membership transitions through independent signed custody."""

from __future__ import annotations

import hashlib
import json
import os
import platform
import secrets
import time
from concurrent.futures import ThreadPoolExecutor
from pathlib import Path
from typing import Any
from uuid import uuid4

import pytest
import rfc8785

from tools.network_fixture import ADMIN_ID, NETWORK_ID
from tools.recovery_capture_fixture import source_profile
from tools.recovery_journal_fixture import RecoveryJournalFixture
from tools.recovery_journal_records_fixture import read_record_page, read_restore_prefix
from tools.recovery_membership_fixture import RecoveryNetworkDatabase, membership_call

pytestmark = [
    pytest.mark.acceptance("A08", "A55", "A77", "A82"),
    pytest.mark.skipif(
        os.environ.get("MYCELIAL_RECOVERY_MEMBERSHIP_INTEGRATION") != "1"
        or platform.system() != "Linux",
        reason="requires protected network SDK, TLS PostgreSQL and independent network custody",
    ),
]


def test_membership_suspension_has_independent_evidence_before_acknowledgement() -> None:
    """The real network records a revisioned suspension without retaining its private reason."""
    journal = RecoveryJournalFixture.start(authority_id=NETWORK_ID, authority_kind="network")
    source = None
    try:
        registry = journal.read_registry()
        registry["registryRevision"] = 2
        for producer in registry["authorities"][0]["sources"]:
            # Ticket 41 also captures the retained reason, event, and command result.
            producer["scopes"] = ["deletion", "fencing", "revocation"]
        journal.replace_registry(registry)
        journal.start_custodian()
        source = RecoveryNetworkDatabase.start()
        assert isinstance(source, RecoveryNetworkDatabase)
        settings = source.provision_network()
        with source_profile(journal, settings) as source_volume:
            requested = membership_call(
                journal,
                source_volume,
                {
                    "operation": "enroll",
                    "principalId": source.agent_principal_id,
                    "omitProfile": True,
                    "body": {
                        "commandId": str(uuid4()),
                        "networkId": NETWORK_ID,
                        "agentId": source.agent_id,
                        "principalId": source.agent_principal_id,
                        "apiBaseUri": "https://localhost:9444/",
                    },
                },
            )
            assert requested["state"] == "requested"
            approved = membership_call(
                journal,
                source_volume,
                {
                    "operation": "manage",
                    "principalId": ADMIN_ID,
                    "omitProfile": True,
                    "body": {
                        "commandId": str(uuid4()),
                        "agentId": source.agent_id,
                        "expectedRevision": requested["revision"],
                        "state": "approved",
                        "reasonCode": "initial_operator_review",
                    },
                },
            )
            assert approved["state"] == "approved"
            reason = "private-membership-reason-" + uuid4().hex
            command = {
                "commandId": str(uuid4()),
                "agentId": source.agent_id,
                "expectedRevision": approved["revision"],
                "state": "suspended",
                "reasonCode": reason,
            }
            suspended = membership_call(
                journal,
                source_volume,
                {
                    "operation": "manage",
                    "principalId": ADMIN_ID,
                    "body": command,
                },
            )
            assert "error" not in suspended, suspended
            assert suspended["state"] == "suspended"
            assert suspended["revision"] == approved["revision"] + 1
            records = read_record_page(journal, after_sequence=0, limit=64)["records"]
            changes = [
                entry["record"]
                for entry in records
                if entry["record"]["phase"] == "commit"
                and entry["record"]["scopes"] == ["revocation"]
            ]
            assert len(changes) == 1, "acknowledged membership change has no independent evidence"
            change = changes[0]
            capsule = change["data"]
            assert change["authorityRef"] == {"kind": "network", "id": NETWORK_ID}
            assert capsule["agentId"] == source.agent_id
            assert capsule["ownerId"] == source.owner_id
            assert capsule["memberPrincipalId"] == source.agent_principal_id
            assert capsule["actorPrincipalId"] == ADMIN_ID
            assert capsule["commandId"] == command["commandId"]
            assert capsule["beforeRevision"] == approved["revision"]
            assert capsule["afterRevision"] == suspended["revision"]
            assert capsule["beforeState"] == "approved" and capsule["afterState"] == "suspended"
            assert capsule["changedAt"] == suspended["changedAt"]
            assert (
                capsule["commandBodySha256"] == hashlib.sha256(rfc8785.dumps(command)).hexdigest()
            )
            safe_before = {k: v for k, v in approved.items() if k != "reasonCode"}
            safe_after = {k: v for k, v in suspended.items() if k != "reasonCode"}
            assert (
                capsule["beforeRecordSha256"]
                == hashlib.sha256(rfc8785.dumps(safe_before)).hexdigest()
            )
            assert (
                capsule["afterRecordSha256"]
                == hashlib.sha256(rfc8785.dumps(safe_after)).hexdigest()
            )
            assert reason not in json.dumps(records)
            assert read_restore_prefix(journal)["records"] == records
            journal.restart_custodian()
            assert (
                membership_call(
                    journal,
                    source_volume,
                    {
                        "operation": "manage",
                        "principalId": ADMIN_ID,
                        "body": command,
                    },
                )
                == suspended
            )
            assert read_record_page(journal, after_sequence=0, limit=64)["records"] == records
    finally:
        if source is not None:
            source.close()
        journal.close()


def _membership_commits(records: list[dict[str, Any]]) -> list[dict[str, Any]]:
    """Leave out the first retention bounds, which have the deletion scope."""
    return [
        entry["record"]
        for entry in records
        if entry["record"]["phase"] == "commit" and entry["record"]["scopes"] == ["revocation"]
    ]


@pytest.mark.parametrize(
    "fault",
    [
        "outage",
        "lost-marker",
        "invalid-marker",
        pytest.param(
            "invalid-history",
            marks=pytest.mark.skipif(
                not os.environ.get("MYCELIAL_RECOVERY_PRE_RECEIPT_IMAGE"),
                reason="requires genuine b9ac054 runtime for pre-fix membership history",
            ),
        ),
    ],
)
def test_pending_approval_denies_fresh_use_and_retries_exact_revision(
    tmp_path: Path, fault: str
) -> None:
    """Real custody loss cannot acknowledge or expose an unpublished membership approval."""
    from tools.recovery_action_fixture import action_gate

    journal = RecoveryJournalFixture.start(authority_id=NETWORK_ID, authority_kind="network")
    source = None
    try:
        registry = journal.read_registry()
        registry["registryRevision"] = 2
        for producer in registry["authorities"][0]["sources"]:
            producer["scopes"] = ["deletion", "fencing", "revocation"]
        journal.replace_registry(registry)
        journal.start_custodian()
        source = RecoveryNetworkDatabase.start()
        assert isinstance(source, RecoveryNetworkDatabase)
        settings = source.provision_network()
        with source_profile(journal, settings) as source_volume:
            requested = membership_call(
                journal,
                source_volume,
                {
                    "operation": "enroll",
                    "principalId": source.agent_principal_id,
                    "omitProfile": True,
                    "body": {
                        "commandId": str(uuid4()),
                        "networkId": NETWORK_ID,
                        "agentId": source.agent_id,
                        "principalId": source.agent_principal_id,
                        "apiBaseUri": "https://localhost:9444/",
                    },
                },
            )
            assert requested["state"] == "requested"
            command = {
                "commandId": str(uuid4()),
                "agentId": source.agent_id,
                "expectedRevision": requested["revision"],
                "state": "approved",
                "reasonCode": "operator_review",
            }
            request = {"operation": "manage", "principalId": ADMIN_ID, "body": command}
            if fault in {"outage", "invalid-history"}:
                with action_gate(journal, tmp_path / "membership-events") as gate:
                    with ThreadPoolExecutor(max_workers=1) as executor:
                        future = executor.submit(
                            membership_call,
                            journal,
                            source_volume,
                            {**request, "gateCommit": True},
                            gate_directory=gate,
                        )
                        try:
                            deadline = time.monotonic() + 20
                            while not (gate / "commit-ready").exists():
                                if future.done():
                                    raise AssertionError(future.result())
                                assert time.monotonic() < deadline, "source missed terminal gate"
                                time.sleep(0.01)
                            before = read_record_page(journal, after_sequence=0, limit=64)[
                                "records"
                            ]
                            assert not _membership_commits(before)
                            journal.stop_custodian()
                        finally:
                            (gate / "commit-release").touch()
                        assert future.result(timeout=15) == {
                            "error": "journal_unavailable",
                            "status": 503,
                        }
            else:
                assert membership_call(
                    journal, source_volume, {**request, "interruptAfterTerminal": True}
                ) == {"interruptedAfterTerminal": True}
                before = read_record_page(journal, after_sequence=0, limit=64)["records"]
                assert len(_membership_commits(before)) == 1

            query = {
                "operation": "status",
                "principalId": source.agent_principal_id,
                "body": {"queryId": str(uuid4()), "agentIds": [source.agent_id]},
            }
            assert membership_call(journal, source_volume, query) == {
                "error": "journal_capture_pending",
                "status": 503,
            }
            if fault in {"invalid-marker", "invalid-history"}:
                assert membership_call(
                    journal,
                    source_volume,
                    {
                        "operation": "corruptPendingMarker",
                        "principalId": ADMIN_ID,
                        "body": {"agentId": source.agent_id},
                    },
                ) == {"corrupted": True}
                if fault == "invalid-history":
                    journal.start_custodian()
                    baseline = os.environ["MYCELIAL_RECOVERY_PRE_RECEIPT_IMAGE"]
                    for revision, state in ((2, "suspended"), (3, "approved")):
                        changed = membership_call(
                            journal,
                            source_volume,
                            {
                                **request,
                                "body": {
                                    **command,
                                    "commandId": str(uuid4()),
                                    "expectedRevision": revision,
                                    "state": state,
                                },
                            },
                            image=baseline,
                        )
                        assert changed.get("state") == state, changed
                        assert changed["revision"] == revision + 1
                    retained = read_record_page(journal, after_sequence=0, limit=64)["records"]
                    terminals = _membership_commits(retained)
                    assert [r["data"]["afterRevision"] for r in terminals] == [3, 4]
                    checkpoint = journal.sdk(
                        "checkpoint", role="reader", challenge=secrets.token_hex(32)
                    )
                    assert checkpoint["unresolvedCount"] == 1
                assert membership_call(journal, source_volume, query) == {
                    "error": "journal_identity_mismatch",
                    "status": 403,
                }, "unsigned source-local progress was accepted as independent custody"
                if fault == "invalid-history":
                    denied_change = membership_call(
                        journal,
                        source_volume,
                        {
                            **request,
                            "body": {
                                **command,
                                "commandId": str(uuid4()),
                                "expectedRevision": 4,
                                "state": "removed",
                            },
                        },
                    )
                    assert denied_change == {"error": "journal_identity_mismatch", "status": 403}
                    assert (
                        read_record_page(journal, after_sequence=0, limit=64)["records"] == retained
                    )
                return
            omitted = membership_call(journal, source_volume, {**request, "omitProfile": True})
            assert omitted["error"] == "journal_profile_required"
            unauthorized = membership_call(
                journal, source_volume, {**request, "principalId": source.agent_principal_id}
            )
            assert unauthorized["error"] == "forbidden"
            if fault == "outage":
                journal.start_custodian()
            else:
                journal.restart_custodian()
            with ThreadPoolExecutor(max_workers=2) as executor:
                futures = [
                    executor.submit(membership_call, journal, source_volume, request)
                    for _ in range(2)
                ]
                results = [f.result(timeout=20) for f in futures]
            assert "error" not in results[0], results
            assert results[0] == results[1]
            approved = results[0]
            assert approved["state"] == "approved" and approved["revision"] == 2
            live = membership_call(journal, source_volume, query)
            assert live["members"] == [
                {"agentId": source.agent_id, "state": "approved", "revision": 2}
            ]
            records = read_record_page(journal, after_sequence=0, limit=64)["records"]
            assert len(_membership_commits(records)) == 1
            if fault == "lost-marker":
                assert records == before
            suspended = membership_call(
                journal,
                source_volume,
                {
                    **request,
                    "body": {
                        **command,
                        "commandId": str(uuid4()),
                        "expectedRevision": 2,
                        "state": "suspended",
                    },
                },
            )
            assert suspended["state"] == "suspended" and suspended["revision"] == 3
            assert membership_call(
                journal,
                source_volume,
                {
                    "operation": "replayHistoricalMembership",
                    "principalId": ADMIN_ID,
                    "body": {"agentId": source.agent_id, "revision": 2},
                },
            ) == {"rejected": True}, "runtime SQL reused historical approval as fresh authority"
            # A historical exact retry publishes no mutation or reapproval.
            assert membership_call(journal, source_volume, request) == approved
            assert membership_call(journal, source_volume, query)["members"] == [
                {"agentId": source.agent_id, "state": "suspended", "revision": 3}
            ]
            removed = membership_call(
                journal,
                source_volume,
                {
                    **request,
                    "body": {
                        **command,
                        "commandId": str(uuid4()),
                        "expectedRevision": 3,
                        "state": "removed",
                    },
                },
            )
            assert removed["state"] == "removed" and removed["revision"] == 4
            assert membership_call(journal, source_volume, request) == approved
            final = read_record_page(journal, after_sequence=0, limit=64)["records"]
            assert len(_membership_commits(final)) == 3
            assert read_restore_prefix(journal)["records"] == final
    finally:
        if source is not None:
            source.close()
        journal.close()
