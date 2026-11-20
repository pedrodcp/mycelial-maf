"""Reject private, extended, and unrelated fixed SQL removal evidence."""

from datetime import UTC, datetime, timedelta
from types import SimpleNamespace
from typing import Any, cast
from uuid import uuid4

import pytest
import rfc8785

from mycelial.services.recovery_first_bound import digest
from mycelial.services.recovery_journal import (
    RETENTION_RECORD_ROLES,
    SQL_REMOVAL_KINDS,
    FirstRetentionBoundCapsule,
    FirstRetentionBoundPlan,
    RecordLocalRemovedCapsule,
    RecordRemovalPlan,
    RemovedRecordPart,
    RetentionRecordKind,
)
from mycelial.services.restore_record_retention import RecordRetentionReplay
from mycelial.services.restore_replay import RecoverySnapshot


def _part(
    kind: RetentionRecordKind, *, identifier: str | None = None, key: str | None = None
) -> RemovedRecordPart:
    identifier = identifier or str(uuid4())
    now = datetime.now(UTC)
    plan = FirstRetentionBoundPlan.model_validate(
        {
            "recordRef": {
                "recordKind": kind,
                "recordId": identifier,
                "recordKeySha256": digest(key or identifier),
            },
            "contentRole": RETENTION_RECORD_ROLES[kind],
            "requestBindingSha256": "a" * 64,
            "collectedAt": now.isoformat(),
            "originalDeleteBy": (now + timedelta(minutes=5)).isoformat(),
            "effectiveDeleteBy": (now + timedelta(minutes=4)).isoformat(),
            "maximumBytes": 1024,
            "retentionPolicyRevision": 1,
            "sourceBindingsSha256": "b" * 64,
            "sourceDeleteBy": [],
        }
    )
    return RemovedRecordPart(
        firstBound=FirstRetentionBoundCapsule(
            kind="first_retention_bound",
            intentHash="c" * 64,
            boundPlan=plan,
            contentSha256="d" * 64,
            metadataSha256="e" * 64,
            sizeBytes=42,
            boundAt=(now + timedelta(seconds=1)).isoformat(),
            effectiveDeleteBy=plan.effectiveDeleteBy,
        ),
        firstCommitHash="f" * 64,
    )


def _removal(part: RemovedRecordPart) -> dict[str, Any]:
    first = part.firstBound
    return {
        "intentHash": "a" * 64,
        "removalPlan": RecordRemovalPlan(
            firstBoundPlan=first.boundPlan, firstIntentHash=first.intentHash
        ).model_dump(),
        "parts": [part.model_dump()],
        "deleteBy": first.effectiveDeleteBy,
        "removedAt": first.boundPlan.originalDeleteBy,
        "bytesRemoved": 42,
    }


@pytest.mark.parametrize("kind", sorted(SQL_REMOVAL_KINDS))
def test_closed_sql_removal_catalogue_keeps_first_facts_without_private_values(
    kind: RetentionRecordKind,
) -> None:
    value = _removal(_part(kind))
    capsule = RecordLocalRemovedCapsule.model_validate(value)
    assert len(SQL_REMOVAL_KINDS) == 20
    assert capsule.transition_binding() == capsule.removalPlan.transition_binding()
    for changed in (
        value | {"privateValue": "private-body"},
        value | {"deleteBy": capsule.removalPlan.firstBoundPlan.originalDeleteBy},
        value | {"removedAt": capsule.removalPlan.firstBoundPlan.collectedAt},
        value | {"bytesRemoved": True},
        value | {"parts": [*value["parts"], _part("command_result").model_dump()]},
    ):
        with pytest.raises(ValueError):
            RecordLocalRemovedCapsule.model_validate(changed)
    assert b"private-body" not in rfc8785.dumps(capsule.model_dump())


@pytest.mark.parametrize(
    "primary,secondary", [("broker_action", "broker_result"), ("task_input", "task_input")]
)
def test_folded_parts_require_the_exact_fixed_owner_key(
    primary: RetentionRecordKind, secondary: RetentionRecordKind
) -> None:
    part = _part(primary)
    ref = part.firstBound.boundPlan.recordRef
    extra = _part(
        secondary,
        identifier=ref.recordId if primary == "broker_action" else None,
        key=ref.recordId if primary == "broker_action" else f"{ref.recordId}/input",
    )
    value = _removal(part)
    # The primary clock constrains this independently collected second part.
    value["deleteBy"] = min(value["deleteBy"], extra.firstBound.effectiveDeleteBy)
    value["parts"].append(extra.model_dump())
    RecordLocalRemovedCapsule.model_validate(value)
    for changed in ("recordId", "recordKeySha256"):
        invalid = RecordLocalRemovedCapsule.model_validate(value).model_dump()
        invalid["parts"][1]["firstBound"]["boundPlan"]["recordRef"][changed] = (
            str(uuid4()) if changed == "recordId" else "0" * 64
        )
        if primary == "task_input" and changed == "recordId":
            continue  # The authority-specific task identity is joined by custody.
        with pytest.raises(ValueError):
            RecordLocalRemovedCapsule.model_validate(invalid)
    with pytest.raises(ValueError):
        RecordRemovalPlan(firstBoundPlan=extra.firstBound.boundPlan, firstIntentHash="a" * 64)


def test_removed_configuration_projects_stricter_denial_and_defers_missing_private_rows() -> None:
    part = _part("configuration_body")
    first = part.firstBound
    value = _removal(part)
    value["deleteBy"] = (datetime.fromisoformat(first.boundAt) + timedelta(seconds=1)).isoformat()
    removal = RecordLocalRemovedCapsule.model_validate(value)
    entries = [
        SimpleNamespace(record=SimpleNamespace(phase="commit", data=item))
        for item in (first, removal)
    ]
    row = {
        "body_id": first.boundPlan.recordRef.recordId,
        "collected_at": first.boundPlan.collectedAt,
        "original_delete_by": first.boundPlan.originalDeleteBy,
        "effective_delete_by": first.effectiveDeleteBy,
    }

    def snapshot(rows: list[tuple[str, dict[str, Any]]]) -> RecoverySnapshot:
        return cast(
            RecoverySnapshot,
            SimpleNamespace(
                journal=SimpleNamespace(records=entries),
                suffix=entries,
                baseline=SimpleNamespace(baseline=SimpleNamespace(iter_records=lambda: iter(rows))),
            ),
        )

    replay = RecordRetentionReplay(snapshot([("configuration_retention", row)]))
    assert replay.deferred_count == 0
    assert (
        replay.project("configuration_retention", row.copy())["effective_delete_by"]
        == removal.deleteBy
    )
    assert RecordRetentionReplay(snapshot([])).deferred_count == 2
    assert row["effective_delete_by"] == first.effectiveDeleteBy
