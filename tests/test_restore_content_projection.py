"""Replayed content facts keep each denial, the first clock and the byte hold."""

from __future__ import annotations

import copy
from types import SimpleNamespace
from typing import Any, cast
from uuid import uuid4

import pytest

from mycelial.services.recovery_journal import (
    ContentConsentCapsule,
    FileStagingCompletionCapsule,
    ReceivedCollectionCompletionCapsule,
    ReceivedCollectionIntent,
)
from mycelial.services.restore_records import validate_control_record
from mycelial.services.restore_replay import RecoverySnapshot
from mycelial.services.restore_retention_projection import RetentionReplay
from mycelial.services.settings import ServiceFault

OWNER, CONTENT, TOKEN = (str(uuid4()) for _ in range(3))
AT = [f"2026-12-29T0{hour}:00:00Z" for hour in range(10)]
SHA = "a" * 64
Rows = list[tuple[str, dict[str, Any]]]


def _replay(changes: list[tuple[Any, Any]], rows: Rows, *, cut: int = 0) -> tuple[int, Rows]:
    records = []
    for index, (intent, commit) in enumerate(changes):
        for sequence, phase, data in (
            (index + 1, "intent", intent),
            (100 + index, "commit", commit),
        ):
            if data is not None:
                fields = {"sequence": sequence, "phase": phase, "data": data}
                records.append(
                    SimpleNamespace(
                        record=SimpleNamespace(**fields, transactionId=str(index)), recordHash=SHA
                    )
                )
    baseline = SimpleNamespace(
        iter_records=lambda: iter(copy.deepcopy(rows)),
        manifest=SimpleNamespace(headSequence=cut),
    )
    snapshot = SimpleNamespace(
        suffix=[entry for entry in records if entry.record.phase == "commit"],
        journal=SimpleNamespace(records=records),
        baseline=SimpleNamespace(baseline=baseline),
    )
    replay = RetentionReplay(cast(RecoverySnapshot, snapshot))
    result = [
        (family, replay.project(family, copy.deepcopy(row)))
        for family, row in rows
        if family != "instance"
    ]
    result.extend(replay.additions())
    for family, row in result:
        validate_control_record(family, row)
    return replay.deferred_count, result


def _consent(before: int, allowed: bool, **changes: Any) -> tuple[None, ContentConsentCapsule]:
    values = {
        "kind": "content_consent_changed",
        "intentHash": SHA,
        "contentId": CONTENT,
        "contentSha256": SHA,
        "metadataSha256": SHA,
        "beforeRevision": before,
        "afterRevision": before + 1,
        "beforeAllowed": not allowed,
        "allowed": allowed,
        "captureMode": "prior_intent",
    }
    return None, ContentConsentCapsule.model_validate(values | changes)


def _origin(revision: int, allowed: bool) -> Rows:
    row = {
        "artifact_id": CONTENT,
        "content_sha256": SHA,
        "metadata_sha256": SHA,
        "revision": revision,
        "control_retention_allowed": allowed,
    }
    return [("origin_contents", row)]


def test_a_denial_stays_and_a_replayed_grant_does_not_open_it() -> None:
    changes = [_consent(1, False), _consent(2, True)]
    for order in (changes, changes[::-1]):
        _, [(_, row)] = _replay(order, _origin(1, True))
        assert (row["revision"], row["control_retention_allowed"]) == (3, False)
    _, [(_, row)] = _replay([_consent(1, False)], _origin(4, True))
    assert (row["revision"], row["control_retention_allowed"]) == (4, True)
    deferred, rows = _replay([_consent(1, False)], [])
    assert (deferred, rows) == (1, [])
    with pytest.raises(ServiceFault, match="restore_projection_conflict"):
        _replay([_consent(1, False, contentSha256="b" * 64)], _origin(1, True))


def _artifact(delete_by: str | None) -> Rows:
    row = {
        "artifact_id": CONTENT,
        "token": TOKEN,
        "size_bytes": 10,
        "content_sha256": SHA,
        "binding_sha256": SHA,
        "state": "receiving",
        "due_by": AT[5],
        "delete_by": delete_by,
        "reserved_bytes": 10,
    }
    return [("artifacts", row)]


def test_a_finished_staging_step_only_makes_a_deadline_earlier() -> None:
    step = FileStagingCompletionCapsule.model_construct(
        intentHash=SHA,
        stagingPlan=cast(Any, SimpleNamespace(stagingId=TOKEN, contentId=CONTENT)),
        outcome="failed",
        effectiveDueBy=AT[6],
        effectiveDeleteBy=AT[7],
    )
    for before, after in ((AT[9], AT[7]), (AT[3], AT[3]), (None, AT[7])):
        deferred, [(_, row)] = _replay([(None, step)], _artifact(before))
        assert (row["due_by"], row["delete_by"], row["reserved_bytes"]) == (AT[5], after, 10)
        assert deferred == 0


def _received() -> tuple[ReceivedCollectionIntent, ReceivedCollectionCompletionCapsule]:
    inputs = SimpleNamespace(
        originalOwnerId=OWNER,
        contentId=CONTENT,
        contentSha256=SHA,
        classificationSha256=SHA,
    )
    plan = SimpleNamespace(
        inputs=inputs,
        collectedAt=AT[1],
        originalDeleteBy=AT[9],
        localPolicyRef=SimpleNamespace(
            model_dump=lambda: {"name": "local", "version": "1", "sha256": SHA}
        ),
        localPolicyRevision=1,
        retentionPolicyRevision=1,
        sourceIds=[],
    )
    return (
        ReceivedCollectionIntent.model_construct(collectionPlan=cast(Any, plan)),
        ReceivedCollectionCompletionCapsule.model_construct(
            intentHash=SHA,
            collectionPlan=cast(Any, plan),
            sizeBytes=10,
            metadataSha256=SHA,
            artifactBindingSha256=SHA,
            effectiveDeleteBy=AT[8],
        ),
    )


def test_a_received_copy_keeps_its_first_clock_and_its_bytes() -> None:
    instance: Rows = [("instance", {"owner_id": OWNER})]
    deferred, rows = _replay([_received()], instance)
    found = dict(rows)
    assert deferred == 0
    assert found["origin_contents"]["control_retention_allowed"] is False
    assert found["retained_contents"]["collected_at"] == AT[1]
    assert found["retained_contents"]["delete_by"] == found["artifacts"]["delete_by"] == AT[8]
    assert found["artifacts"]["reserved_bytes"] == 10
    deferred, again = _replay([_received()], instance + rows)
    assert (deferred, dict(again)) == (0, found)
    deferred, rows = _replay([_received()], instance, cut=5)
    assert (deferred, rows) == (1, [])
