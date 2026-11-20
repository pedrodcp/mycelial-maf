"""Validate task-derived registration inputs before any capture or database use.

Ticket 41, D6. With a journal profile configured, task derivation is captured;
the real capture path is exercised in
``tests/integration/test_recovery_task_derivation_postgres.py``. Malformed input
must still be rejected as invalid before custody or SQL is consulted.
"""

from datetime import UTC, datetime, timedelta
from types import SimpleNamespace
from uuid import UUID, uuid4

import pytest

from mycelial.services.origins import OriginStore
from mycelial.services.settings import ServiceFault


class _NoDatabase:
    """Fail loudly if the guard lets execution reach a connection pool."""

    def __getattr__(self, name: str) -> object:
        raise AssertionError(f"database pool {name!r} consulted before capture refusal")


def _capture_enabled_origins() -> OriginStore:
    store = SimpleNamespace(
        settings=SimpleNamespace(
            recovery_journal_profile="installed",
            instance_id="00000000-0000-4000-8000-000000000501",
        ),
        pools=_NoDatabase(),
    )
    return OriginStore(store)  # type: ignore[arg-type]


def _derive(origins: OriginStore, sources: tuple[UUID, ...] = ()) -> None:
    origins.register_task_derivation(
        None,  # type: ignore[arg-type]
        uuid4(),
        uuid4(),
        b"{}",
        sources=sources,
        classification="internal",
        delete_by=datetime.now(UTC) + timedelta(hours=1),
        content_class="result",
    )


@pytest.mark.acceptance("A82")
def test_invalid_task_sources_are_still_rejected_as_invalid_under_capture() -> None:
    duplicate = uuid4()
    with pytest.raises(ServiceFault) as refused:
        _derive(_capture_enabled_origins(), (duplicate, duplicate))
    assert (refused.value.code, refused.value.status) == ("invalid_request", 400)


def _plan(**changes: object) -> dict[str, object]:
    now = datetime.now(UTC)

    def at(seconds: int) -> str:
        return (now + timedelta(seconds=seconds)).isoformat().replace("+00:00", "Z")

    content, task = str(uuid4()), str(uuid4())
    plan: dict[str, object] = {
        "contentId": content,
        "contentSha256": "a" * 64,
        "classificationSha256": "b" * 64,
        "contentClass": "result",
        "collectedAt": at(0),
        "originalDeleteBy": at(600),
        "effectiveDeleteBy": at(600),
        "metadataSha256": "c" * 64,
        "policyRef": {"name": "policy", "version": "1", "sha256": "d" * 64},
        "policyRevision": 1,
        "retentionPolicyRevision": 1,
        "sourceIds": [],
        "sourceBindings": [],
        "taskParent": {
            "taskId": task,
            "inputCollectedAt": at(-60),
            "inputDeleteBy": at(900),
            "provenanceSha256": "e" * 64,
            "provenanceDeleteBy": [at(900)],
            "parentCaptured": False,
        },
    }
    plan.update(changes)
    return plan


def test_task_parent_can_never_claim_independent_capture() -> None:
    from mycelial.services.recovery_journal import TaskDerivationPlan

    TaskDerivationPlan.model_validate(_plan())
    parent = dict(_plan()["taskParent"])  # type: ignore[call-overload]
    with pytest.raises(ValueError):
        TaskDerivationPlan.model_validate(_plan(taskParent={**parent, "parentCaptured": True}))


def test_task_derivation_plan_cannot_outlive_an_observed_task_bound() -> None:
    from mycelial.services.recovery_journal import TaskDerivationPlan

    plan = _plan()
    parent = dict(plan["taskParent"])  # type: ignore[call-overload]
    shorter = (datetime.fromisoformat(str(plan["collectedAt"])) + timedelta(seconds=60)).isoformat()
    parent["provenanceDeleteBy"] = [shorter.replace("+00:00", "Z")]
    with pytest.raises(ValueError, match="journal_invalid_task_derivation_bound"):
        TaskDerivationPlan.model_validate({**plan, "taskParent": parent})


def test_task_derivation_capsule_binds_the_exact_task() -> None:
    from mycelial.services.recovery_journal import (
        TaskDerivationInputs,
        TaskDerivationPlan,
        task_derivation_capsule,
    )

    plan = TaskDerivationPlan.model_validate(_plan())
    inputs = {
        "originalOwnerId": str(uuid4()),
        "contentId": plan.contentId,
        "contentSha256": plan.contentSha256,
        "classificationSha256": plan.classificationSha256,
        "contentClass": plan.contentClass,
        "allowMinimalControl": False,
        "requiredDeleteBy": plan.originalDeleteBy,
        "sourceIds": [],
    }
    task_derivation_capsule(
        TaskDerivationInputs.model_validate({**inputs, "taskId": plan.taskParent.taskId}), plan
    )
    with pytest.raises(ValueError, match="journal_task_derivation_inputs_mismatch"):
        task_derivation_capsule(
            TaskDerivationInputs.model_validate({**inputs, "taskId": str(uuid4())}), plan
        )


def test_real_task_provenance_accepts_closed_disclosure_bindings_without_granting_capture() -> None:
    from mycelial.services.recovery_task_derivation import _provenance_bindings

    until = (datetime.now(UTC) + timedelta(minutes=5)).isoformat().replace("+00:00", "Z")
    binding = {
        "transferId": str(uuid4()),
        "actionId": str(uuid4()),
        "senderAgentId": str(uuid4()),
        "recipientAgentId": str(uuid4()),
        "context": {"kind": "goal", "goalRef": {"agentId": str(uuid4()), "goalId": str(uuid4())}},
        "dataSha256": "a" * 64,
        "purpose": "task.input",
        "deleteBy": until,
        "completeBy": until,
        "originRefs": [
            {
                "authorityAgentId": str(uuid4()),
                "artifactId": str(uuid4()),
                "sha256": "b" * 64,
                "originalOwnerId": str(uuid4()),
            }
        ],
    }
    assert _provenance_bindings(binding) == (binding,)
    assert _provenance_bindings({"request": binding, "input": binding}) == (binding, binding)
    for invalid in (
        {**binding, "parentCaptured": True},
        {"request": binding},
        {"request": binding, "input": binding, "permission": True},
        {**binding, "deleteBy": "invalid"},
    ):
        with pytest.raises(ServiceFault) as refused:
            _provenance_bindings(invalid)
        assert (refused.value.code, refused.value.status) == ("source_evidence_missing", 409)


def test_captured_task_parent_requires_explicit_true_and_the_fixed_input_part() -> None:
    import hashlib

    import rfc8785

    from mycelial.services.recovery_journal import TaskDerivationPlan

    plan = _plan()
    parent = dict(plan["taskParent"])  # type: ignore[call-overload]
    parent.update(
        parentCaptured=True,
        firstBoundRef={
            "recordKind": "task_input",
            "recordId": str(uuid4()),
            "recordKeySha256": hashlib.sha256(
                rfc8785.dumps(f"{parent['taskId']}/input")
            ).hexdigest(),
        },
        firstIntentHash="a" * 64,
        firstCommitHash="b" * 64,
    )
    captured = TaskDerivationPlan.model_validate(plan | {"taskParent": parent})
    assert captured.taskParent.parentCaptured is True
    missing = dict(parent)
    missing.pop("parentCaptured")
    for invalid in (
        missing,
        parent | {"parentCaptured": 1},
        parent | {"parentCaptured": False},
        parent | {"firstBoundRef": dict(parent["firstBoundRef"], recordKind="worker_result")},
        parent | {"firstBoundRef": dict(parent["firstBoundRef"], recordKeySha256="c" * 64)},
    ):
        with pytest.raises(ValueError):
            TaskDerivationPlan.model_validate(plan | {"taskParent": invalid})
