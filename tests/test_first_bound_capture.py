"""Keep the fixed first-bound schema private, finite, and temporally conservative."""

from datetime import UTC, datetime, timedelta
from typing import Any
from uuid import uuid4

import pytest

from mycelial.services.recovery_journal import (
    FirstRetentionBoundCapsule,
    FirstRetentionBoundIntent,
    FirstRetentionBoundPlan,
)


def _plan() -> dict[str, Any]:
    now = datetime.now(UTC)
    return {
        "recordRef": {
            "recordKind": "configuration_body",
            "recordId": str(uuid4()),
            "recordKeySha256": "a" * 64,
        },
        "contentRole": "configuration",
        "requestBindingSha256": "b" * 64,
        "collectedAt": now.isoformat(),
        "originalDeleteBy": (now + timedelta(minutes=5)).isoformat(),
        "effectiveDeleteBy": (now + timedelta(minutes=4)).isoformat(),
        "maximumBytes": 65536,
        "retentionPolicyRevision": 1,
        "sourceBindingsSha256": "c" * 64,
        "sourceDeleteBy": [(now + timedelta(minutes=6)).isoformat()],
    }


@pytest.mark.parametrize("invalid", ["private", "selector", "role", "coerced", "extended"])
def test_first_bound_plan_rejects_private_selectors_and_extended_or_coerced_limits(
    invalid: str,
) -> None:
    plan = _plan()
    FirstRetentionBoundPlan.model_validate(plan)
    if invalid == "private":
        plan["privateValue"] = "private-policy-value"
    elif invalid == "selector":
        plan["recordRef"]["recordKind"] = "payload.arbitrary_table"
    elif invalid == "role":
        plan["contentRole"] = "history"
    elif invalid == "coerced":
        plan["maximumBytes"] = True
    else:
        plan["effectiveDeleteBy"] = plan["sourceDeleteBy"][0]
    with pytest.raises(ValueError):
        FirstRetentionBoundPlan.model_validate(plan)


def test_first_bound_intent_and_completion_bind_one_bounded_record() -> None:
    plan = FirstRetentionBoundPlan.model_validate(_plan())
    binding = plan.transition_binding()
    request: dict[str, Any] = {
        "transactionId": str(uuid4()),
        "bindingSha256": binding,
        "scopes": ["deletion"],
        "entities": [{"family": "retention_records", "id": plan.recordRef.recordId}],
        "boundPlan": plan.model_dump(),
    }
    FirstRetentionBoundIntent.model_validate(request)
    with pytest.raises(ValueError):
        FirstRetentionBoundIntent.model_validate(request | {"scopes": ["action"]})
    completion = {
        "kind": "first_retention_bound",
        "intentHash": "d" * 64,
        "boundPlan": plan.model_dump(),
        "contentSha256": "e" * 64,
        "metadataSha256": "f" * 64,
        "sizeBytes": 1024,
        "boundAt": (datetime.fromisoformat(plan.collectedAt) + timedelta(seconds=1)).isoformat(),
        "effectiveDeleteBy": plan.effectiveDeleteBy,
    }
    assert FirstRetentionBoundCapsule.model_validate(completion).transition_binding() == binding
    for invalid in (
        completion | {"sizeBytes": plan.maximumBytes + 1},
        completion | {"effectiveDeleteBy": plan.originalDeleteBy},
        completion | {"content": {"privateValue": "private-policy-value"}},
    ):
        with pytest.raises(ValueError):
            FirstRetentionBoundCapsule.model_validate(invalid)


def test_record_restore_shortens_bounds_and_defers_missing_private_bodies() -> None:
    from types import SimpleNamespace
    from typing import cast

    from mycelial.services.restore_record_retention import RecordRetentionReplay
    from mycelial.services.restore_replay import RecoverySnapshot
    from mycelial.services.settings import ServiceFault

    plan = FirstRetentionBoundPlan.model_validate(_plan())
    completion = FirstRetentionBoundCapsule(
        kind="first_retention_bound",
        intentHash="d" * 64,
        boundPlan=plan,
        contentSha256="e" * 64,
        metadataSha256="f" * 64,
        sizeBytes=1024,
        boundAt=(datetime.fromisoformat(plan.collectedAt) + timedelta(seconds=1)).isoformat(),
        effectiveDeleteBy=plan.effectiveDeleteBy,
    )
    row = {
        "body_id": plan.recordRef.recordId,
        "collected_at": plan.collectedAt,
        "original_delete_by": plan.originalDeleteBy,
        "effective_delete_by": plan.originalDeleteBy,
    }
    entry = SimpleNamespace(record=SimpleNamespace(phase="commit", data=completion))

    def snapshot(rows: list[tuple[str, dict[str, Any]]]) -> RecoverySnapshot:
        return cast(
            RecoverySnapshot,
            SimpleNamespace(
                journal=SimpleNamespace(records=[entry]),
                suffix=[entry],
                baseline=SimpleNamespace(baseline=SimpleNamespace(iter_records=lambda: iter(rows))),
            ),
        )

    replay = RecordRetentionReplay(snapshot([("configuration_retention", row)]))
    assert replay.deferred_count == 0
    assert (
        replay.project("configuration_retention", dict(row))["effective_delete_by"]
        == plan.effectiveDeleteBy
    )
    earlier = row | {
        "effective_delete_by": (
            datetime.fromisoformat(plan.collectedAt) + timedelta(seconds=1)
        ).isoformat()
    }
    assert replay.project("configuration_retention", dict(earlier)) == earlier
    assert RecordRetentionReplay(snapshot([])).deferred_count == 1
    changed = row | {"collected_at": plan.effectiveDeleteBy}
    with pytest.raises(ServiceFault, match="restore_projection_conflict"):
        RecordRetentionReplay(snapshot([("configuration_retention", changed)]))


def test_registered_older_baseline_preserves_its_exact_schema_and_catalogue() -> None:
    from mycelial.services.recovery_journal import BaselineRegistration
    from mycelial.services.restore_records import catalog_families

    value: dict[str, Any] = {
        "fileSha256": "a" * 64,
        "fileBytes": 1024,
        "manifest": {
            "version": 1,
            "enrollmentId": str(uuid4()),
            "authorityRef": {"kind": "agent", "id": str(uuid4())},
            "streamId": str(uuid4()),
            "epoch": 1,
            "headSequence": 0,
            "headHash": "0" * 64,
            "checkpointRevision": 1,
            "schemaRevision": "0063_recovery_received",
            "tableSetVersion": "agent-control-v63",
            "fence": {
                "databaseSha256": "b" * 64,
                "connectionsAllowed": False,
                "otherConnections": 0,
                "preparedTransactions": 0,
                "fencedAt": datetime.now(UTC).isoformat(),
            },
            "coverageScopes": [],
            "rows": 1,
            "recordBytes": 256,
            "recordsSha256": "c" * 64,
            "stateRoot": "d" * 64,
            "familyCounts": {
                family: int(family == "instance")
                for family in catalog_families("0063_recovery_received")
            },
        },
    }
    assert BaselineRegistration.model_validate(value).model_dump() == value
    for schema, catalogue in (
        ("0063_recovery_received", "agent-control-v64"),
        ("9999_untrusted", "agent-control-v9999"),
    ):
        changed = {
            **value,
            "manifest": {
                **value["manifest"],
                "schemaRevision": schema,
                "tableSetVersion": catalogue,
            },
        }
        with pytest.raises(ValueError):
            BaselineRegistration.model_validate(changed)


@pytest.mark.parametrize(
    "kind,role,limit",
    [
        ("configuration_body", "configuration", 1048576),
        ("work_attempt", "history", 2097152),
        ("task_input", "input", 2097152),
        ("broker_action", "input", 2097152),
        ("broker_result", "result", 2097152),
    ],
)
def test_aggregate_first_bounds_reject_bytes_above_the_fixed_catalogue_limit(
    kind: str,
    role: str,
    limit: int,
) -> None:
    plan = _plan()
    plan["recordRef"]["recordKind"] = kind
    plan.update(contentRole=role, maximumBytes=limit)
    FirstRetentionBoundPlan.model_validate(plan)
    plan["maximumBytes"] = limit + 1
    with pytest.raises(ValueError):
        FirstRetentionBoundPlan.model_validate(plan)


def test_records_that_share_one_id_have_separate_storage_charges() -> None:
    """A task's input and result, or an action and its result, use the same UUID key."""
    from types import SimpleNamespace
    from typing import cast

    from mycelial.services.recovery_first_bound import first_bound_quota_owner
    from mycelial.services.recovery_journal import RetentionRecordKind
    from mycelial.services.recovery_records import RecordAdmission
    from mycelial.services.store import ControlStore

    store = cast(ControlStore, SimpleNamespace(settings=SimpleNamespace(instance_id=str(uuid4()))))
    pairs: tuple[tuple[RetentionRecordKind, RetentionRecordKind], ...] = (
        ("task_input", "worker_result"),
        ("broker_action", "broker_result"),
    )
    for pair in pairs:
        key = str(uuid4())
        records = [RecordAdmission(kind, key, "a" * 64) for kind in pair]
        assert {str(record.identifier(store)) for record in records} == {key}
        owners = {first_bound_quota_owner(r.kind, r.identifier(store)) for r in records}
        assert len(owners) == 2
        again = {first_bound_quota_owner(r.kind, r.identifier(store)) for r in records}
        assert again == owners, "an exact retry keeps its owner"
