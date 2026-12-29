"""Qualify pinned requester checks at installed execution and owner HTTP seams."""

from __future__ import annotations

import os
import platform
from concurrent.futures import ThreadPoolExecutor
from datetime import UTC, datetime, timedelta
from typing import Any
from uuid import UUID, uuid4

import pytest
from sqlalchemy import text

from mycelial.services.origins import OriginStore
from mycelial.services.settings import ServiceFault
from mycelial.services.validation import ValidationStore
from mycelial.services.validation_client import ValidationClient
from tests.integration.test_decisions_postgres import decisions, register
from tests.integration.test_policy_postgres import Environment, activate, environment, policy
from tests.integration.test_restricted_workers import environment as restricted_environment
from tools.human_fixture import AUTOMATION_SUBJECT

__all__ = [
    "environment",
    "decisions",
    "restricted_environment",
]
pytestmark = [
    pytest.mark.acceptance("A14", "A37", "A38", "A74"),
    pytest.mark.skipif(
        os.environ.get("MYCELIAL_VALIDATION_INTEGRATION") != "1" or platform.system() != "Linux",
        reason="requires explicit real PostgreSQL/Keycloak validation qualification",
    ),
]


@pytest.fixture
def checks(environment: Environment, decisions: Any) -> tuple[ValidationStore, dict[str, Any]]:
    e = environment
    activate(e, policy(e))
    with e.operator.begin() as connection:
        connection.execute(
            text(
                "UPDATE control.principals SET scopes=array_append(scopes,"
                "'owner:artifact:manage') WHERE principal_id=:id"
            ),
            {"id": e.identity.principal_id},
        )
    runtime, context = decisions
    return ValidationStore(e.store.store, runtime), context


def pin(
    e: Environment,
    checks: Any,
    *,
    expression: str | None = "{'state':'passed','reasonCode':'ok'}",
    schema: dict[str, Any] | None = None,
    seconds: int = 600,
    extra: tuple[UUID, ...] = (),
) -> tuple[dict[str, Any], UUID]:
    store, context = checks
    ref = None
    if expression is not None:
        ref = register(e, store.decisions, "result_validator", expression)
        e.client.change("custom_handler", ref, 0, command_id=uuid4())
    content = uuid4()
    OriginStore(e.store.store).register_original(
        e.identity,
        content,
        b"42",
        classification="internal",
        delete_by=datetime.now(UTC) + timedelta(seconds=seconds),
        allow_minimal_control=True,
    )
    record = store.pin(
        e.identity,
        uuid4(),
        context=context,
        task_ref={"agentId": e.settings.instance_id, "taskId": str(uuid4())},
        contract_ref={
            "providerAgentId": e.settings.instance_id,
            "name": "answer",
            "version": "1",
            "sha256": "a" * 64,
        },
        output_schema=schema if schema is not None else {"type": "integer"},
        criteria={"name": "exact-answer", "version": "1", "expected": 42},
        validator_ref=ref,
        result=content,
        evidence=extra,
        authority_ends_at=datetime.now(UTC) + timedelta(minutes=10),
        execution_completed=True,
        settled=True,
    )
    return record, content


def consume(store: ValidationStore, record: dict[str, Any]) -> Any:
    with store.store.pools.control.begin() as connection:
        return store.step_evidence(
            connection, UUID(record["validationId"]), record["bindingSha256"]
        )


def test_pinned_pass_owner_sdk_cli_and_restart(environment: Environment, checks: Any) -> None:
    e, (store, _) = environment, checks
    record, _ = pin(e, checks)
    assert not consume(store, record).application_passed
    result = store.execute(UUID(record["validationId"]))
    assert result["attempts"][-1]["state"] == "passed"
    assert consume(store, record).application_passed
    restarted = ValidationStore(e.store.store, store.decisions)
    assert consume(restarted, record).output == 42
    client = ValidationClient(
        e.settings.control_origin, UUID(e.settings.instance_id), e.session, tls=e.fixture.tls
    )
    try:
        import argparse

        from mycelial.services.validation_cli import execute

        view = execute(
            argparse.Namespace(operation="show", validation_id=UUID(record["validationId"])), client
        )
        assert view["executionCompleted"] and view["attempts"][-1]["state"] == "passed"
        assert "criteria" not in view and "outputSchema" not in view
        assert client.validations()["items"]
    finally:
        client.close()
    with pytest.raises(ServiceFault, match="attempt_limit"):
        restarted.execute(UUID(record["validationId"]))
    with e.pools.control.begin() as connection:
        assert restarted.step_evidence(connection, UUID(record["validationId"]), "0" * 64) is None


@pytest.mark.parametrize(
    "expression,schema,state,reason",
    [
        ("{'state':'failed','reasonCode':'private_reason'}", None, "failed", "rejected"),
        (None, None, "unverified", "no_validator"),
        (None, {"type": "string"}, "unverified", "schema_invalid"),
        ("{'state':'passed','unknown':'secret'}", None, "unverified", "invalid_output"),
    ],
)
def test_rejection_absence_schema_and_invalid_output_are_distinct(
    environment: Environment,
    checks: Any,
    expression: str | None,
    schema: Any,
    state: str,
    reason: str,
) -> None:
    store, _ = checks
    record, _ = pin(environment, checks, expression=expression, schema=schema)
    result = store.execute(UUID(record["validationId"]))
    attempt = result["attempts"][-1]
    assert (attempt["state"], attempt["reason"]) == (state, reason)
    assert not consume(store, record).application_passed
    assert record["binding"]["executionCompleted"]
    with pytest.raises(ServiceFault, match="attempt_limit"):
        store.execute(UUID(record["validationId"]))


def test_crash_has_one_explicit_error_retry_and_restart_retains_outcomes(
    environment: Environment,
    checks: Any,
) -> None:
    store, _ = checks
    record, _ = pin(environment, checks, expression="1/0")
    identifier = UUID(record["validationId"])
    first = store.execute(identifier)["attempts"][-1]
    assert first["state"] == "unverified" and first["retryable"]
    restarted = ValidationStore(environment.store.store, store.decisions)
    result = restarted.execute(identifier)
    assert len(result["attempts"]) == 2
    assert result["attempts"][0] == first
    assert not consume(restarted, record).application_passed
    with pytest.raises(ServiceFault, match="attempt_limit"):
        restarted.execute(identifier)


@pytest.mark.parametrize("fault", ["missing", "corrupt", "revoked", "terminal"])
def test_changed_evidence_or_authority_blocks_previously_passing_dependency(
    environment: Environment,
    checks: Any,
    fault: str,
) -> None:
    e, (store, _) = environment, checks
    record, content = pin(e, checks)
    assert store.execute(UUID(record["validationId"]))["attempts"][-1]["state"] == "passed"
    if fault == "revoked":
        e.client.change(
            "custom_handler",
            record["binding"]["validatorRef"],
            1,
            command="revoke",
            command_id=uuid4(),
        )
    elif fault == "terminal":

        def stopped(*args: Any) -> None:
            raise ServiceFault("goal_terminal", 409)

        store.decisions.context_guard = stopped
    else:
        with e.operator.begin() as connection:
            if fault == "missing":
                connection.execute(
                    text("DELETE FROM payload.origin_contents WHERE artifact_id=:id"),
                    {"id": content},
                )
            else:
                connection.execute(
                    text(
                        "UPDATE payload.origin_contents SET data='43'::bytea WHERE artifact_id=:id"
                    ),
                    {"id": content},
                )
    assert consume(store, record) is None
    assert store.read(e.identity, UUID(record["validationId"]))["attempts"][-1]["state"] == "passed"


def test_concurrent_calls_launch_once(environment: Environment, checks: Any) -> None:
    store, _ = checks
    record, _ = pin(environment, checks)

    def run(_: int) -> str:
        try:
            return str(store.execute(UUID(record["validationId"]))["attempts"][-1]["state"])
        except ServiceFault as error:
            return error.code

    with ThreadPoolExecutor(max_workers=2) as pool:
        outcomes = list(pool.map(run, (1, 2)))
    assert outcomes.count("passed") == 1
    assert "validation_attempt_limit" in outcomes
    assert len(store.read(environment.identity, UUID(record["validationId"]))["attempts"]) == 1


def test_exact_binding_retry_and_changed_criteria_conflict(
    environment: Environment, checks: Any
) -> None:
    e, (store, _) = environment, checks
    record, content = pin(e, checks)
    binding = record["binding"]
    kwargs = dict(
        context=binding["context"],
        task_ref=binding["taskRef"],
        contract_ref=binding["contractRef"],
        output_schema=binding["outputSchema"],
        criteria=binding["criteria"],
        validator_ref=binding["validatorRef"],
        result=content,
        authority_ends_at=datetime.fromisoformat(binding["authorityEndsAt"]),
        execution_completed=True,
        settled=True,
    )
    assert store.pin(e.identity, UUID(record["validationId"]), **kwargs) == record
    kwargs["criteria"] = {"name": "exact-answer", "version": "2", "expected": 0}
    with pytest.raises(ServiceFault, match="binding_conflict"):
        store.pin(e.identity, UUID(record["validationId"]), **kwargs)


def test_evidence_expiry_blocks_consumption_without_reopening_goal(
    environment: Environment,
    checks: Any,
) -> None:
    import time

    store, _ = checks
    record, _ = pin(environment, checks, expression=None, seconds=3)
    store.execute(UUID(record["validationId"]))
    time.sleep(3)
    assert consume(store, record) is None
    with pytest.raises(ServiceFault, match="content_expired"):
        store.read(environment.identity, UUID(record["validationId"]))


def test_revocation_during_real_worker_cannot_publish_pass(
    environment: Environment,
    checks: Any,
) -> None:
    import time

    e, (store, _) = environment, checks
    marker = e.fixture.directory / ("validation-started-" + uuid4().hex)
    expression = (
        f"(__import__('pathlib').Path({str(marker)!r}).touch(), "
        "__import__('time').sleep(1.5), {'state':'passed','reasonCode':'ok'})[2]"
    )
    record, _ = pin(e, checks, expression=expression)
    with ThreadPoolExecutor(max_workers=1) as pool:
        running = pool.submit(store.execute, UUID(record["validationId"]))
        deadline = time.monotonic() + 8
        while not marker.exists() and time.monotonic() < deadline:
            time.sleep(0.01)
        assert marker.exists()
        e.client.change(
            "custom_handler",
            record["binding"]["validatorRef"],
            1,
            command="revoke",
            command_id=uuid4(),
        )
        result = running.result(timeout=12)
    assert result["attempts"][-1]["state"] == "unverified"
    assert not result["attempts"][-1]["retryable"]
    assert consume(store, record) is None


def test_owner_scope_withdrawal_denies_api_read(environment: Environment, checks: Any) -> None:
    e = environment
    record, _ = pin(e, checks)
    with e.operator.begin() as connection:
        connection.execute(
            text(
                "UPDATE control.principals SET scopes=array_remove(scopes,"
                "'owner:records:read') WHERE principal_id=:id"
            ),
            {"id": UUID(AUTOMATION_SUBJECT)},
        )
    client = ValidationClient(
        e.settings.control_origin, UUID(e.settings.instance_id), e.session, tls=e.fixture.tls
    )
    try:
        with pytest.raises(ServiceFault):
            client.read(UUID(record["validationId"]))
    finally:
        client.close()
        with e.operator.begin() as connection:
            connection.execute(
                text(
                    "UPDATE control.principals SET scopes=array_append(scopes,"
                    "'owner:records:read') WHERE principal_id=:id"
                ),
                {"id": UUID(AUTOMATION_SUBJECT)},
            )


def test_schema_helper_failure_stays_unverified(
    environment: Environment,
    checks: Any,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    import mycelial.services.validation as module

    store, _ = checks
    record, _ = pin(environment, checks)

    def unavailable(*args: Any, **kwargs: Any) -> None:
        raise ServiceFault("rate_limited", 429)

    monkeypatch.setattr(module, "validate_instance", unavailable)
    result = store.execute(UUID(record["validationId"]))
    assert result["attempts"][-1]["schemaState"] == "unverified"
    assert result["attempts"][-1]["reason"] == "schema_error"
    assert not consume(store, record).application_passed


def test_controller_failure_after_worker_stopping_retains_spent_attempt(
    environment: Environment,
    checks: Any,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    store, _ = checks
    record, _ = pin(environment, checks)
    execute = store.decisions.execute

    def interrupted(*args: Any, **kwargs: Any) -> Any:
        execute(*args, **kwargs)
        raise OSError("synthetic controller loss after independent worker stop")

    monkeypatch.setattr(store.decisions, "execute", interrupted)
    with pytest.raises(OSError):
        store.execute(UUID(record["validationId"]))
    restarted = ValidationStore(environment.store.store, store.decisions)
    view = restarted.read(environment.identity, UUID(record["validationId"]))
    assert view["attempts"][-1]["reason"] == "interrupted"
    assert not consume(restarted, record).application_passed
    with pytest.raises(ServiceFault, match="attempt_limit"):
        restarted.execute(UUID(record["validationId"]))


@pytest.mark.skipif(
    not os.environ.get("MYCELIAL_ROOTLESS_SOCKET"),
    reason="requires the rootless engine; the restricted-workers workflow runs it",
)
def test_pinned_check_runs_in_real_restricted_launcher(
    environment: Environment,
    checks: Any,
    restricted_environment: dict[str, Any],
) -> None:
    from mycelial.services.decisions import DecisionStore
    from mycelial.services.worker_catalog import WorkerCatalog, WorkerHandler

    e, (store, context) = environment, checks
    rootless = restricted_environment
    handler = rootless["decisions"]["result_validator"]
    ref = handler.registration["handlerRef"]
    e.client.register("custom_handler", handler.registration, command_id=uuid4())
    e.client.change("custom_handler", ref, 0, command_id=uuid4())
    catalog = WorkerCatalog(None, restricted=True)
    catalog.decisions[ref["sha256"]] = WorkerHandler(handler.registration, handler, ())
    certificate = next(
        key for key, value in rootless["server"].agents.items() if value == rootless["agent"]
    )
    rootless["server"].agents[certificate] = e.settings.instance_id
    try:
        runtime = DecisionStore(
            e.store, catalog, store.decisions.context_guard, launcher=rootless["client"]
        )
        restricted = ValidationStore(e.store.store, runtime)
        original, content = pin(e, checks, expression=None)
        binding = original["binding"]
        record = restricted.pin(
            e.identity,
            uuid4(),
            context=context,
            task_ref=binding["taskRef"],
            contract_ref=binding["contractRef"],
            output_schema=binding["outputSchema"],
            criteria=binding["criteria"],
            validator_ref=ref,
            result=content,
            authority_ends_at=datetime.fromisoformat(binding["authorityEndsAt"]),
            execution_completed=True,
            settled=True,
        )
        rootless["launcher"].ready()
        result = restricted.execute(UUID(record["validationId"]))
        assert result["attempts"][-1]["state"] == "passed", result["attempts"]
        assert consume(restricted, record).application_passed
        assert result["attempts"][-1]["checkReason"] == "fixture_checked"
    finally:
        rootless["server"].agents[certificate] = rootless["agent"]


def test_missing_private_journal_preserves_validation_identity(
    environment: Environment,
    checks: Any,
) -> None:
    e, (store, _) = environment, checks
    record, _ = pin(e, checks, expression=None)
    identifier = UUID(record["validationId"])
    with e.operator.begin() as connection:
        connection.execute(
            text("DELETE FROM payload.result_validations WHERE validation_id=:id"),
            {"id": identifier},
        )
    with pytest.raises(ServiceFault, match="content_expired"):
        store.read(e.identity, identifier)
    with pytest.raises(ServiceFault, match="not_found"):
        store.read(e.identity, uuid4())


def test_shorter_source_policy_blocks_private_validation_journal_read(
    environment: Environment,
    checks: Any,
) -> None:
    import time

    from mycelial.services.store import ControlStore

    e = environment
    record, _ = pin(e, checks, expression=None)
    shorter = ValidationStore(
        ControlStore(e.pools, e.settings.model_copy(update={"input_retention_seconds": 1}))
    )
    time.sleep(1.1)
    with pytest.raises(ServiceFault, match="content_expired"):
        shorter.read(e.identity, UUID(record["validationId"]))
    identifier = UUID(record["validationId"])
    with e.operator.begin() as connection:
        original_seconds = connection.execute(
            text("SELECT input_seconds FROM control.retention_policy WHERE singleton")
        ).scalar_one()
    try:
        with e.operator.begin() as connection:
            connection.execute(
                text("UPDATE control.retention_policy SET input_seconds=1 WHERE singleton")
            )
        with e.pools.ordinary.begin() as connection:
            removed = list(
                connection.execute(
                    text("SELECT * FROM control.cleanup_expired_payloads(64)")
                ).mappings()
            )
            assert any(
                row["kind"] == "validation"
                and row["record_key"] == str(identifier)
                and row["removed"]
                for row in removed
            )
            assert (
                connection.execute(
                    text("SELECT 1 FROM payload.result_validations WHERE validation_id=:id"),
                    {"id": identifier},
                ).scalar_one_or_none()
                is None
            )
            assert (
                connection.execute(
                    text(
                        "SELECT binding_sha256 FROM control.result_validations "
                        "WHERE validation_id=:id"
                    ),
                    {"id": identifier},
                ).scalar_one()
                == record["bindingSha256"]
            )
            proof = (
                connection.execute(
                    text(
                        "SELECT delete_by,removed_at FROM control.retention_removals "
                        "WHERE kind='validation' AND record_key=:id"
                    ),
                    {"id": str(identifier)},
                )
                .mappings()
                .one()
            )
            assert proof["removed_at"] >= proof["delete_by"]
        # Raising the policy and rebuilding the service cannot resurrect the
        # erased journal or turn its retained identity into a new attempt.
        with e.operator.begin() as connection:
            connection.execute(
                text("UPDATE control.retention_policy SET input_seconds=:seconds WHERE singleton"),
                {"seconds": original_seconds},
            )
        store, _ = checks
        restarted = ValidationStore(ControlStore(e.pools, e.settings), store.decisions)
        with pytest.raises(ServiceFault, match="content_expired") as expired_read:
            restarted.read(e.identity, identifier)
        assert expired_read.value.status == 410
        with pytest.raises(ServiceFault, match="content_expired") as expired_attempt:
            restarted.execute(identifier)
        assert expired_attempt.value.status == 410
        with e.pools.ordinary.begin() as connection:
            repeated = list(
                connection.execute(
                    text("SELECT * FROM control.cleanup_expired_payloads(64)")
                ).mappings()
            )
            assert not any(
                row["kind"] == "validation" and row["record_key"] == str(identifier)
                for row in repeated
            )
            assert (
                connection.execute(
                    text("SELECT count(*) FROM payload.result_validations WHERE validation_id=:id"),
                    {"id": identifier},
                ).scalar_one()
                == 0
            )
            assert (
                connection.execute(
                    text(
                        "SELECT count(*) FROM control.retention_removals "
                        "WHERE kind='validation' AND record_key=:id"
                    ),
                    {"id": str(identifier)},
                ).scalar_one()
                == 1
            )
    finally:
        with e.operator.begin() as connection:
            connection.execute(
                text("UPDATE control.retention_policy SET input_seconds=:seconds WHERE singleton"),
                {"seconds": original_seconds},
            )
