"""Qualify independent signed intent custody without claiming source capture coverage."""

from __future__ import annotations

import base64
import hashlib
import json
import os
import platform
import secrets
from collections.abc import Iterator
from copy import deepcopy
from typing import Any, Literal
from uuid import uuid4

import pytest
import rfc8785

from tools.recovery_journal_fixture import RecoveryJournalFixture

pytestmark = [
    pytest.mark.acceptance("A55", "A77", "A82"),
    pytest.mark.skipif(
        os.environ.get("MYCELIAL_RECOVERY_JOURNAL_INTEGRATION") != "1"
        or platform.system() != "Linux",
        reason="requires installed journal SDK and real distinct-UID Unix-socket custody",
    ),
]


@pytest.fixture
def journal() -> Iterator[RecoveryJournalFixture]:
    """Provision genuine independent volumes and process UIDs before the feature import."""
    fixture = RecoveryJournalFixture.start()
    try:
        yield fixture
    finally:
        fixture.close()


def test_registered_custodian_preserves_intents_and_contiguous_completeness_after_restart(
    journal: RecoveryJournalFixture,
) -> None:
    """Durable receipts are evidence, never coverage or a grant to execute fresh work."""
    from mycelial.services.recovery_journal import EntityRef, FenceCapsule, IntentRequest

    journal.start_custodian()
    assert journal.cannot_read_custody(role="producer")
    assert journal.cannot_read_custody(role="reader")
    first_holder, second_holder = str(uuid4()), str(uuid4())
    first_transition: dict[str, Any] = {
        "kind": "coordinator_fenced",
        "beforeGeneration": 0,
        "afterGeneration": 1,
        "holderId": first_holder,
    }
    second_transition: dict[str, Any] = {
        "kind": "coordinator_fenced",
        "beforeGeneration": 1,
        "afterGeneration": 2,
        "holderId": second_holder,
    }
    first = IntentRequest(
        transactionId=str(uuid4()),
        bindingSha256=hashlib.sha256(rfc8785.dumps(first_transition)).hexdigest(),
        scopes=["fencing"],
        entities=[EntityRef(family="coordinator", id=journal.authority_id)],
    )
    second = IntentRequest(
        transactionId=str(uuid4()),
        bindingSha256=hashlib.sha256(rfc8785.dumps(second_transition)).hexdigest(),
        scopes=["fencing"],
        entities=[EntityRef(family="coordinator", id=journal.authority_id)],
    )
    first_request = first.model_dump(mode="json", by_alias=True)
    second_request = second.model_dump(mode="json", by_alias=True)
    first_receipt = journal.sdk("reserve", request=first_request)
    assert first_receipt["phase"] == "intent"
    assert first_receipt["transactionId"] == first_request["transactionId"]
    assert first_receipt["authorityRef"] == {"kind": "agent", "id": journal.authority_id}
    assert first_receipt["streamId"] == journal.stream_id
    assert first_receipt["epoch"] == 1
    assert first_receipt["keyId"] == "journal-record-1"
    journal.restart_custodian()
    pending = journal.sdk("transaction", transactionId=first_request["transactionId"])
    assert pending["state"] == "pending"
    assert pending["intentReceipt"] == first_receipt
    assert pending["terminalReceipt"] is None
    assert journal.sdk("reserve", request=first_request) == first_receipt
    changed = {**first_request, "bindingSha256": "f" * 64}
    assert journal.sdk("reserve", request=changed) == {"error": "journal_conflict"}
    # This process has the same synthetic producer key and connect-group access.
    # Its genuine kernel peer UID differs, so the server must still deny it.
    assert journal.sdk("reserve", request=first_request, role="intruder") == {
        "error": "journal_identity_mismatch"
    }
    second_receipt = journal.sdk("reserve", request=second_request)
    second_capsule = FenceCapsule(
        intentHash=second_receipt["recordHash"],
        **second_transition,
    ).model_dump(mode="json", by_alias=True)
    second_commit = journal.sdk("commit", receipt=second_receipt, capsule=second_capsule)
    assert second_commit["phase"] == "commit"
    assert second_commit["sequence"] > second_receipt["sequence"] > first_receipt["sequence"]
    incomplete_challenge = secrets.token_hex(32)
    incomplete = journal.sdk("checkpoint", role="reader", challenge=incomplete_challenge)
    assert incomplete["challenge"] == incomplete_challenge
    assert incomplete["headSequence"] == second_commit["sequence"]
    assert incomplete["headHash"] == second_commit["recordHash"]
    assert incomplete["completeThrough"] < first_receipt["sequence"]
    assert incomplete["unresolvedCount"] == 1
    assert incomplete["keyId"] == "journal-checkpoint-1"
    first_capsule = FenceCapsule(
        intentHash=first_receipt["recordHash"],
        **first_transition,
    ).model_dump(mode="json", by_alias=True)
    # A's durable terminal acknowledgement arrives after B's. Journal append
    # order is not a new claim about source business-revision/effect ordering.
    first_commit = journal.sdk("commit", receipt=first_receipt, capsule=first_capsule)
    assert first_commit["phase"] == "commit"
    assert first_commit["sequence"] > second_commit["sequence"]
    complete_challenge = secrets.token_hex(32)
    complete = journal.sdk("checkpoint", role="reader", challenge=complete_challenge)
    assert complete["challenge"] == complete_challenge
    assert complete["completeThrough"] == complete["headSequence"] == first_commit["sequence"]
    assert complete["headHash"] == first_commit["recordHash"]
    assert complete["unresolvedCount"] == 0
    assert complete["checkpointRevision"] > incomplete["checkpointRevision"]
    journal.restart_custodian()
    assert journal.sdk("commit", receipt=first_receipt, capsule=first_capsule) == first_commit
    committed = journal.sdk("transaction", transactionId=first_request["transactionId"])
    assert committed["state"] == "committed"
    assert committed["intentReceipt"] == first_receipt
    assert committed["terminalReceipt"] == first_commit
    assert journal.sdk(
        "commit", receipt=first_receipt, capsule={**first_capsule, "afterGeneration": 3}
    ) == {"error": "journal_conflict"}
    fresh_challenge = secrets.token_hex(32)
    fresh = journal.sdk("checkpoint", role="reader", challenge=fresh_challenge)
    assert fresh["challenge"] == fresh_challenge
    assert fresh["headHash"] == first_commit["recordHash"]
    assert fresh["headSequence"] == fresh["completeThrough"] == first_commit["sequence"]
    assert fresh["checkpointRevision"] > complete["checkpointRevision"]
    assert journal.sdk(
        "verify_checkpoint",
        role="reader",
        checkpoint=complete,
        challenge=fresh_challenge,
    ) == {"error": "journal_checkpoint_challenge_mismatch"}
    for checkpoint in (incomplete, complete, fresh):
        assert checkpoint["authorityRef"] == {"kind": "agent", "id": journal.authority_id}
        assert checkpoint["streamId"] == journal.stream_id
        assert checkpoint["epoch"] == 1
        assert checkpoint["coverageScopes"] == []
        assert checkpoint["baselineHash"] is None
        assert checkpoint["stateRoot"] is None
    assert journal.cannot_read_custody(role="producer")
    assert journal.cannot_read_custody(role="reader")


@pytest.fixture
def bounded_journal() -> Iterator[RecoveryJournalFixture]:
    """Use a small finite operator budget without weakening any protocol limits."""
    fixture = RecoveryJournalFixture.start(total_bytes=4194304)
    try:
        yield fixture
    finally:
        fixture.close()


def test_full_custodian_preserves_reserved_terminal_capacity_across_restart(
    bounded_journal: RecoveryJournalFixture,
) -> None:
    """A full reservation budget denies new mutations while closing every accepted intent."""
    from mycelial.services.recovery_journal import EntityRef, FenceCapsule, IntentRequest

    journal = bounded_journal
    journal.start_custodian()
    accepted: list[tuple[dict[str, Any], dict[str, Any], dict[str, Any]]] = []
    rejected: dict[str, Any] | None = None
    for generation in range(12):
        transition: dict[str, Any] = {
            "kind": "coordinator_fenced",
            "beforeGeneration": generation,
            "afterGeneration": generation + 1,
            "holderId": str(uuid4()),
        }
        request = IntentRequest(
            transactionId=str(uuid4()),
            bindingSha256=hashlib.sha256(rfc8785.dumps(transition)).hexdigest(),
            scopes=["fencing"],
            entities=[EntityRef(family="coordinator", id=journal.authority_id)],
        ).model_dump(mode="json", by_alias=True)
        receipt = journal.sdk("reserve", request=request)
        if "error" in receipt:
            assert receipt == {"error": "journal_capacity_exceeded"}
            rejected = request
            break
        assert receipt["phase"] == "intent"
        assert receipt["transactionId"] == request["transactionId"]
        capsule = FenceCapsule(intentHash=receipt["recordHash"], **transition).model_dump(
            mode="json", by_alias=True
        )
        accepted.append((request, receipt, capsule))
    assert rejected is not None, "finite operator budget never denied new reservations"
    assert len(accepted) >= 2
    request, oldest, _ = accepted[0]
    full = journal.sdk("checkpoint", role="reader", challenge=secrets.token_hex(32))
    assert full["unresolvedCount"] == len(accepted)
    assert full["completeThrough"] < oldest["sequence"]
    assert full["headSequence"] == accepted[-1][1]["sequence"]
    assert full["headHash"] == accepted[-1][1]["recordHash"]
    journal.restart_custodian()
    restarted = journal.sdk("checkpoint", role="reader", challenge=secrets.token_hex(32))
    assert restarted["headSequence"] == full["headSequence"]
    assert restarted["headHash"] == full["headHash"]
    assert restarted["unresolvedCount"] == len(accepted)
    assert restarted["completeThrough"] == full["completeThrough"]
    assert restarted["checkpointRevision"] > full["checkpointRevision"]
    pending = journal.sdk("transaction", transactionId=request["transactionId"])
    assert pending["state"] == "pending"
    assert pending["intentReceipt"] == oldest
    assert pending["terminalReceipt"] is None
    assert journal.sdk("reserve", request=request) == oldest
    assert journal.sdk("reserve", request=rejected) == {"error": "journal_capacity_exceeded"}
    terminal: dict[str, Any] | None = None
    first_terminal: dict[str, Any] | None = None
    for _, receipt, capsule in accepted:
        terminal = journal.sdk("commit", receipt=receipt, capsule=capsule)
        assert "error" not in terminal
        assert terminal["phase"] == "commit"
        assert terminal["transactionId"] == receipt["transactionId"]
        assert terminal["bindingSha256"] == receipt["bindingSha256"]
        assert terminal["sequence"] > receipt["sequence"]
        if first_terminal is None:
            first_terminal = terminal
    assert terminal is not None and first_terminal is not None
    journal.restart_custodian()
    final = journal.sdk("checkpoint", role="reader", challenge=secrets.token_hex(32))
    assert final["completeThrough"] == final["headSequence"] == terminal["sequence"]
    assert final["headHash"] == terminal["recordHash"]
    assert final["unresolvedCount"] == 0
    assert final["checkpointRevision"] > restarted["checkpointRevision"]
    first_request, first_receipt, first_capsule = accepted[0]
    assert journal.sdk("commit", receipt=first_receipt, capsule=first_capsule) == first_terminal
    recovered = journal.sdk("transaction", transactionId=first_request["transactionId"])
    assert recovered["state"] == "committed"
    assert recovered["intentReceipt"] == first_receipt
    assert recovered["terminalReceipt"] == first_terminal
    for checkpoint in (full, restarted, final):
        assert checkpoint["coverageScopes"] == []
        assert checkpoint["baselineHash"] is None
        assert checkpoint["stateRoot"] is None


def test_current_anchor_rejects_valid_older_signed_segments_after_operator_rollback(
    journal: RecoveryJournalFixture,
) -> None:
    """A valid old signed prefix cannot replace the independently anchored current head."""
    from mycelial.services.recovery_journal import EntityRef, FenceCapsule, IntentRequest

    journal.start_custodian()
    assert journal.cannot_read_custody(role="producer")
    assert journal.cannot_read_custody(role="reader")
    checkpoints: list[dict[str, Any]] = []
    older_segments: dict[str, str] | None = None
    for generation in range(2):
        transition: dict[str, Any] = {
            "kind": "coordinator_fenced",
            "beforeGeneration": generation,
            "afterGeneration": generation + 1,
            "holderId": str(uuid4()),
        }
        request = IntentRequest(
            transactionId=str(uuid4()),
            bindingSha256=hashlib.sha256(rfc8785.dumps(transition)).hexdigest(),
            scopes=["fencing"],
            entities=[EntityRef(family="coordinator", id=journal.authority_id)],
        ).model_dump(mode="json", by_alias=True)
        receipt = journal.sdk("reserve", request=request)
        assert receipt["phase"] == "intent"
        capsule = FenceCapsule(intentHash=receipt["recordHash"], **transition).model_dump(
            mode="json", by_alias=True
        )
        committed = journal.sdk("commit", receipt=receipt, capsule=capsule)
        assert committed["phase"] == "commit"
        checkpoint = journal.sdk("checkpoint", role="reader", challenge=secrets.token_hex(32))
        assert checkpoint["completeThrough"] == checkpoint["headSequence"] == committed["sequence"]
        assert checkpoint["headHash"] == committed["recordHash"]
        assert checkpoint["unresolvedCount"] == 0
        assert checkpoint["coverageScopes"] == []
        checkpoints.append(checkpoint)
        if generation == 0:
            older_segments = journal.snapshot_journal("segments")
            assert older_segments
    previous, current = checkpoints
    assert current["headSequence"] > previous["headSequence"]
    assert current["headHash"] != previous["headHash"]
    assert current["checkpointRevision"] > previous["checkpointRevision"]
    current_anchors = journal.snapshot_journal("anchors")
    assert current_anchors
    assert older_segments is not None
    assert journal.snapshot_journal("segments") != older_segments
    journal.stop_custodian()
    # A privileged fixture-only disk fault copies opaque, genuinely signed old
    # bytes. It neither changes signatures nor touches current independent anchors.
    journal.rollback_segments(older_segments)
    assert journal.snapshot_journal("segments") == older_segments
    assert journal.snapshot_journal("anchors") == current_anchors
    journal.start_must_fail()
    assert journal.sdk("checkpoint", role="reader", challenge=secrets.token_hex(32)) == {
        "error": "journal_unavailable"
    }
    # Failed startup must not manufacture a new genesis, advance/roll back an
    # anchor, truncate uncertainty or bless the older valid signatures as current.
    assert journal.snapshot_journal("segments") == older_segments
    assert journal.snapshot_journal("anchors") == current_anchors
    assert journal.cannot_read_custody(role="producer")
    assert journal.cannot_read_custody(role="reader")


def test_live_registry_revokes_exact_producer_without_losing_pending_obligations(
    journal: RecoveryJournalFixture,
) -> None:
    """Live trust changes deny writes without resetting custody or blocking current readers."""
    from mycelial.services.recovery_journal import EntityRef, FenceCapsule, IntentRequest

    journal.start_custodian()
    assert journal.cannot_write_registry(role="producer")
    assert journal.cannot_write_registry(role="reader")
    transition: dict[str, Any] = {
        "kind": "coordinator_fenced",
        "beforeGeneration": 0,
        "afterGeneration": 1,
        "holderId": str(uuid4()),
    }
    request = IntentRequest(
        transactionId=str(uuid4()),
        bindingSha256=hashlib.sha256(rfc8785.dumps(transition)).hexdigest(),
        scopes=["fencing"],
        entities=[EntityRef(family="coordinator", id=journal.authority_id)],
    ).model_dump(mode="json", by_alias=True)
    receipt = journal.sdk("reserve", request=request)
    assert receipt["phase"] == "intent"
    capsule = FenceCapsule(intentHash=receipt["recordHash"], **transition).model_dump(
        mode="json", by_alias=True
    )
    before = journal.sdk("checkpoint", role="reader", challenge=secrets.token_hex(32))
    assert before["unresolvedCount"] == 1
    assert before["headSequence"] == receipt["sequence"]
    assert before["headHash"] == receipt["recordHash"]
    original_registry = journal.read_registry()
    assert original_registry["registryRevision"] == 1
    updated_registry = deepcopy(original_registry)
    updated_registry["registryRevision"] = 2
    authority = next(
        entry
        for entry in updated_registry["authorities"]
        if entry["authorityRef"] == {"kind": "agent", "id": journal.authority_id}
    )
    producers = [
        source
        for source in authority["sources"]
        if source["serviceId"] == journal.producer_service_id
        and source["keyId"] == "journal-producer-1"
    ]
    assert len(producers) == 1 and producers[0]["state"] == "active"
    producers[0]["state"] = "revoked"
    segments = journal.snapshot_journal("segments")
    journal.replace_registry(updated_registry)
    # Keys, exact Unix identities and all protected client profiles remain the
    # same. Only the operator's live registry revision/producer state changes.
    second_request = {**request, "transactionId": str(uuid4())}
    assert journal.sdk("reserve", request=second_request) == {"error": "journal_identity_mismatch"}
    assert journal.sdk("commit", receipt=receipt, capsule=capsule) == {
        "error": "journal_identity_mismatch"
    }
    current = journal.sdk("checkpoint", role="reader", challenge=secrets.token_hex(32))
    assert "error" not in current, current
    assert current["unresolvedCount"] == 1
    assert current["headSequence"] == before["headSequence"]
    assert current["headHash"] == before["headHash"]
    assert current["completeThrough"] == before["completeThrough"] < receipt["sequence"]
    assert current["checkpointRevision"] > before["checkpointRevision"]
    pending = journal.sdk("transaction", role="reader", transactionId=request["transactionId"])
    assert pending["state"] == "pending"
    assert pending["intentReceipt"] == receipt
    assert pending["terminalReceipt"] is None
    anchors = journal.snapshot_journal("anchors")
    assert journal.snapshot_journal("segments") == segments
    # Reintroducing an old valid registry is a rollback, not reinstatement. The
    # independent accepted revision floor must keep it unavailable without restart.
    journal.replace_registry(original_registry)
    assert journal.sdk("checkpoint", role="reader", challenge=secrets.token_hex(32)) == {
        "error": "journal_unavailable"
    }
    assert journal.sdk("reserve", request=second_request) == {"error": "journal_unavailable"}
    assert journal.snapshot_journal("segments") == segments
    assert journal.snapshot_journal("anchors") == anchors
    assert journal.cannot_write_registry(role="producer")
    assert journal.cannot_write_registry(role="reader")
    for checkpoint in (before, current):
        assert checkpoint["coverageScopes"] == []
        assert checkpoint["baselineHash"] is None
        assert checkpoint["stateRoot"] is None


@pytest.mark.parametrize("registry_fault", ["floor", "terminal"])
def test_registry_revision_requires_terminal_before_custody_use(
    journal: RecoveryJournalFixture, registry_fault: Literal["floor", "terminal"]
) -> None:
    """Block fresh custody use while the operator revision has pending proof."""
    from mycelial.services.recovery_journal import (
        EntityRef,
        IntentRequest,
        OperatorRegistry,
        digest,
        verify,
    )

    def checkpoint() -> dict[str, Any]:
        return journal.sdk("checkpoint", role="reader", challenge=secrets.token_hex(32))

    journal.start_custodian(registry_fault=registry_fault)
    request = IntentRequest(
        transactionId=str(uuid4()),
        bindingSha256="a" * 64,
        scopes=["fencing"],
        entities=[EntityRef(family="coordinator", id=journal.authority_id)],
    ).model_dump(mode="json")

    def read_reservation() -> dict[str, Any]:
        return journal.sdk("transaction", role="reader", transactionId=request["transactionId"])

    reserved = journal.sdk("reserve", request=request)
    initial_reservation = read_reservation()
    before = checkpoint()
    prior_registry = journal.read_registry()
    changed = deepcopy(prior_registry)
    changed["registryRevision"] = 2
    authority = changed["authorities"][0]
    producer = next(
        source
        for source in authority["sources"]
        if source["serviceId"] == journal.producer_service_id
    )
    producer["state"] = "revoked"
    new_stream = str(uuid4())
    changed["authorities"].append(
        {
            **prior_registry["authorities"][0],
            "authorityRef": {"kind": "agent", "id": str(uuid4())},
            "streamId": new_stream,
        }
    )
    journal.replace_registry(changed)
    segments = journal.snapshot_journal("segments")
    assert checkpoint() == {"error": "journal_unavailable"}
    assert read_reservation() == {"error": "journal_unavailable"}
    assert journal.sdk("reserve", request=request) == {"error": "journal_unavailable"}

    anchors = journal.snapshot_journal("anchors")
    pending = json.loads(base64.b64decode(anchors["registry-intent.json"]))
    floor = json.loads(base64.b64decode(anchors["registry-floor.json"]))
    if registry_fault == "floor":
        assert floor["registryRevision"] == 1 and "transitionId" not in floor
    else:
        assert floor["registryRevision"] == 2
        assert floor["transitionId"] == pending["transactionId"]
    assert "registry-proof-2.json" not in anchors
    # Keep both streams in the conflicting proposal to reach the pending-proof guard.
    conflict = {**changed, "registryRevision": 3}
    journal.replace_registry(conflict)
    assert checkpoint() == {"error": "journal_unavailable"}
    assert journal.snapshot_journal("anchors") == anchors
    assert journal.snapshot_journal("segments") == segments

    journal.replace_registry(changed)
    journal.stop_custodian()
    journal.start_must_fail(registry_fault=registry_fault)
    assert journal.snapshot_journal("segments", stream_id=new_stream) == {}
    new_anchor = f"{new_stream}.1.anchor.json"
    assert new_anchor not in journal.snapshot_journal("anchors", stream_id=new_stream)
    journal.start_custodian()
    assert journal.snapshot_journal("segments", stream_id=new_stream)
    assert new_anchor in journal.snapshot_journal("anchors", stream_id=new_stream)
    after = checkpoint()
    assert read_reservation() == initial_reservation
    assert after["headHash"] == before["headHash"] == reserved["recordHash"]
    assert after["unresolvedCount"] == 1
    assert after["coverageScopes"] == [] and after["stateRoot"] is None
    assert journal.sdk("reserve", request=request) == {"error": "journal_identity_mismatch"}
    completed_anchors = journal.snapshot_journal("anchors")
    committed_floor = json.loads(base64.b64decode(completed_anchors["registry-floor.json"]))
    assert committed_floor["registryRevision"] == 2
    assert committed_floor["transitionId"] == pending["transactionId"]
    completed = completed_anchors["registry-proof-2.json"]
    proof = json.loads(base64.b64decode(completed))
    intent_data = {key: value for key, value in pending.items() if key != "intentSignature"}
    assert proof == {**pending, "terminalSignature": proof["terminalSignature"]}
    registry_domain = b"mycelial-recovery-journal-registry-v1\x00"
    assert intent_data == {
        "version": 1,
        "kind": "operator_registry_revised",
        "transactionId": pending["transactionId"],
        "keyId": "journal-record-1",
        "beforeRevision": 1,
        "beforeSha256": digest(registry_domain, OperatorRegistry.model_validate(prior_registry)),
        "afterRevision": 2,
        "afterSha256": digest(registry_domain, OperatorRegistry.model_validate(changed)),
    }
    public_key = authority["recordKeys"][0]["publicKey"]
    verify(
        public_key,
        b"mycelial-recovery-registry-intent-v1\x00",
        intent_data,
        pending["intentSignature"],
    )
    verify(
        public_key,
        b"mycelial-recovery-registry-terminal-v1\x00",
        pending,
        proof["terminalSignature"],
    )
    next_revision = {**changed, "registryRevision": 3}
    journal.replace_registry(next_revision)
    assert checkpoint()["headHash"] == before["headHash"]
    journal.restart_custodian()
    assert checkpoint()["unresolvedCount"] == 1
    assert journal.snapshot_journal("anchors")["registry-proof-2.json"] == completed
    assert journal.snapshot_journal("segments") == segments


def test_registry_revision_preserves_pending_terminal_file_capacity(
    journal: RecoveryJournalFixture,
) -> None:
    """Keep a reserved segment slot available for an already accepted intent."""
    from mycelial.services.recovery_journal import EntityRef, FenceCapsule, IntentRequest

    journal.start_custodian(max_files=8)
    capsule = FenceCapsule(
        kind="coordinator_fenced",
        intentHash="0" * 64,
        beforeGeneration=0,
        afterGeneration=1,
        holderId=str(uuid4()),
    )
    request = IntentRequest(
        transactionId=str(uuid4()),
        bindingSha256=capsule.transition_binding(),
        scopes=["fencing"],
        entities=[EntityRef(family="coordinator", id=journal.authority_id)],
    ).model_dump(mode="json")
    reserved = journal.sdk("reserve", request=request)
    assert reserved["phase"] == "intent", reserved
    anchors = journal.snapshot_journal("anchors")
    segments = journal.snapshot_journal("segments")
    # Bootstrap uses four slots. The accepted terminal leaves three slots for
    # a proposal that needs two proof files and two new stream files.
    assert len(anchors) == 2 and len(segments) == 1
    original = journal.read_registry()
    new_stream = str(uuid4())
    proposed = deepcopy(original)
    proposed["registryRevision"] = 2
    proposed["authorities"].append(
        {
            **original["authorities"][0],
            "authorityRef": {"kind": "agent", "id": str(uuid4())},
            "streamId": new_stream,
        }
    )
    journal.replace_registry(proposed)
    denied = journal.sdk("checkpoint", role="reader", challenge=secrets.token_hex(32))
    assert denied == {"error": "journal_capacity_exceeded"}
    assert journal.snapshot_journal("anchors") == anchors
    assert journal.snapshot_journal("segments") == segments
    assert journal.snapshot_journal("segments", stream_id=new_stream) == {}

    journal.replace_registry(original)
    journal.stop_custodian()
    journal.start_custodian(max_files=8, registry_fault="terminal_rename")
    exact_capsule = capsule.model_copy(update={"intentHash": reserved["recordHash"]})
    terminal = journal.sdk(
        "commit", receipt=reserved, capsule=exact_capsule.model_dump(mode="json")
    )
    assert terminal["phase"] == "commit", terminal
    assert terminal["transactionId"] == reserved["transactionId"]
    closed_segments = journal.snapshot_journal("segments")

    journal.replace_registry(proposed)
    interrupted = journal.sdk("checkpoint", role="reader", challenge=secrets.token_hex(32))
    assert interrupted == {"error": "journal_unavailable"}
    anchors = journal.snapshot_journal("anchors")
    (temporary,) = (name for name in anchors if name.startswith(".registry-"))
    assert "registry-proof-2.json" not in anchors
    assert journal.snapshot_journal("segments", stream_id=new_stream) == {}

    journal.start_custodian(max_files=8)
    published = journal.sdk("checkpoint", role="reader", challenge=secrets.token_hex(32))
    assert published["headHash"] == terminal["recordHash"]
    assert published["unresolvedCount"] == 0
    anchors = journal.snapshot_journal("anchors")
    floor = json.loads(base64.b64decode(anchors["registry-floor.json"]))
    proof = json.loads(base64.b64decode(anchors["registry-proof-2.json"]))
    assert floor["registryRevision"] == 2 and floor["transitionId"] == proof["transactionId"]
    assert temporary not in anchors
    assert journal.snapshot_journal("segments") == closed_segments
    assert journal.snapshot_journal("segments", stream_id=new_stream)
