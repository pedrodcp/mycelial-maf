"""Exercise installed recovery authority against real durable execution records."""

from __future__ import annotations

import os
import platform
from pathlib import Path
from uuid import UUID, uuid4

import pytest

from mycelial.services.recovery import CheckpointProfile, ExecutionRecovery
from mycelial.services.settings import ServiceFault
from mycelial.trusted_process import InstalledProcess, ProcessOutcome
from tests.integration.owner_commands import owner_commands
from tests.integration.test_scheduling_postgres import owner, task
from tests.integration.test_work_postgres import WorkEnvironment
from tests.integration.test_workers_postgres import allocation_case as _allocation_case
from tests.integration.test_workers_postgres import authority_environment as _authority_environment
from tests.integration.test_workers_postgres import (
    disclosure_environment as _disclosure_environment,
)
from tests.integration.test_workers_postgres import install_worker, worker_harness
from tests.integration.test_workers_postgres import work_environment as _work_environment

work_environment = _work_environment
allocation_case = _allocation_case
authority_environment = _authority_environment
disclosure_environment = _disclosure_environment

pytestmark = [
    pytest.mark.acceptance("A04", "A06", "A13", "A55", "A67"),
    pytest.mark.skipif(
        os.environ.get("MYCELIAL_RECOVERY_INTEGRATION") != "1" or platform.system() != "Linux",
        reason="requires explicit real recovery qualification",
    ),
]


@pytest.mark.parametrize("work_environment", [60], indirect=True)
def test_checkpoint_continues_same_attempt_only_after_trusted_stop(
    work_environment: WorkEnvironment,
) -> None:
    e = work_environment
    fixture = e.disclosure.case[0].fixture
    settings, registration = install_worker(e, "echo")
    identifier = task(e)
    e.policies.change("custom_handler", registration["handlerRef"], 0, command_id=uuid4())
    fixture.docker("stop", "--time", "1", e.container)
    with worker_harness(e, settings) as workers:
        recovery = ExecutionRecovery(workers, compatibility_only=True)
        profile = CheckpointProfile(
            registration["handlerRef"],
            {
                "type": "object",
                "properties": {"next": {"const": 2}},
                "required": ["next"],
                "additionalProperties": False,
            },
        )
        session, handler, job, value = workers.prepare(identifier)
        checkpoint = recovery.checkpoint(session, {"next": 2}, profile)
        with pytest.raises(ServiceFault, match="supervisor_stop_unknown"):
            recovery.continue_checkpoint(identifier, UUID(checkpoint["checkpointId"]), profile)
        assert isinstance(handler.process, InstalledProcess)
        observed = workers.runner.run(handler.process, job, value)
        workers.return_pending(
            session, ProcessOutcome("stopped", worker_instance=observed.worker_instance)
        )
        resumed = recovery.continue_checkpoint(
            identifier, UUID(checkpoint["checkpointId"]), profile
        )
        assert resumed[2]["jobId"] != job["jobId"]
        assert resumed[2]["attemptId"] == job["attemptId"]
        assert resumed[2]["generation"] == 2
        assert resumed[2]["completeBy"] == job["completeBy"]
        assert resumed[3] == {"input": value, "checkpoint": {"next": 2}}
        with pytest.raises(ServiceFault):
            workers.guard(session)
        workers.run_prepared(*resumed)
        assert workers.owner_read(owner(e), identifier)["lifecycle"] == "completed"
        assert recovery.read(owner(e), identifier)["mode"] == "continue_checkpoint"


@pytest.mark.parametrize("work_environment", [60], indirect=True)
def test_restart_reconciles_original_job_and_rejects_corrupt_or_missing_checkpoint(
    work_environment: WorkEnvironment,
) -> None:
    from sqlalchemy import text

    from mycelial.services.worker_catalog import WorkerCatalog
    from mycelial.services.worker_client import WorkerClient
    from mycelial.services.workers import WorkerStore
    from tools.service_fixture import start_service

    e = work_environment
    fixture = e.disclosure.case[0].fixture
    settings, registration = install_worker(e, "echo")
    identifier = task(e)
    e.policies.change("custom_handler", registration["handlerRef"], 0, command_id=uuid4())
    fixture.docker("stop", "--time", "1", e.container)
    with worker_harness(e, settings) as workers:
        profile = CheckpointProfile(registration["handlerRef"], {"type": "integer", "minimum": 1})
        recovery = ExecutionRecovery(workers, compatibility_only=True)
        prepared = workers.prepare(identifier)
        session, handler, job, value = prepared
        with pytest.raises(ServiceFault, match="invalid_request"):
            recovery.checkpoint(session, "not-an-integer", profile)
        checkpoint = recovery.checkpoint(session, 2, profile)
        assert isinstance(handler.process, InstalledProcess)
        stopped = workers.runner.run(handler.process, job, value)
        # Fail the database stop commit after real process exit. No result or
        # completion acknowledgement may survive the rolled-back transaction. The
        # result bytes alone are optional: losing only them still records the stop.
        from sqlalchemy.exc import SQLAlchemyError

        with e.operator.begin() as connection:
            connection.exec_driver_sql("""
                CREATE FUNCTION payload.reject_recovery_result() RETURNS trigger
                LANGUAGE plpgsql AS $$ BEGIN RAISE EXCEPTION 'injected_result_commit_loss'; END $$;
                CREATE TRIGGER reject_recovery_result BEFORE UPDATE ON control.worker_jobs
                FOR EACH ROW EXECUTE FUNCTION payload.reject_recovery_result();
            """)
        try:
            with pytest.raises(SQLAlchemyError):
                workers.finish(session, stopped, "passed")
            with pytest.raises(ServiceFault, match="not_found"):
                workers.owner_read(owner(e), identifier, result=True)
        finally:
            with e.operator.begin() as connection:
                connection.exec_driver_sql("""
                    DROP TRIGGER reject_recovery_result ON control.worker_jobs;
                    DROP FUNCTION payload.reject_recovery_result();
                """)
        replacement = WorkerStore(workers.work, WorkerCatalog(settings.worker_catalog))
        try:
            replacement.interrupted()
            restarted = ExecutionRecovery(replacement, compatibility_only=True)
            assert replacement.scheduler.read(owner(e))["uncertainRunning"] == 1
            with pytest.raises(ServiceFault, match="supervisor_stop_unknown"):
                restarted.reconcile_stopped(session.job_id, ProcessOutcome("unknown"))
            assert replacement.scheduler.read(owner(e))["runningUsed"] == 1
            restarted.reconcile_stopped(
                session.job_id, ProcessOutcome("stopped", worker_instance=stopped.worker_instance)
            )
            restarted.reconcile_stopped(
                session.job_id, ProcessOutcome("stopped", worker_instance=stopped.worker_instance)
            )
            assert replacement.scheduler.read(owner(e))["runningUsed"] == 0
            assert replacement.scheduler.read(owner(e))["pendingUsed"] == 1
            checkpoint_id = UUID(checkpoint["checkpointId"])
            with e.operator.begin() as connection:
                connection.execute(
                    text(
                        "UPDATE payload.worker_checkpoints SET content=:content "
                        "WHERE checkpoint_id=:id"
                    ),
                    {"content": b"3", "id": checkpoint_id},
                )
            with pytest.raises(ServiceFault, match="checkpoint_incompatible"):
                restarted.continue_checkpoint(identifier, checkpoint_id, profile)
            with e.operator.begin() as connection:
                connection.execute(
                    text(
                        "UPDATE payload.worker_checkpoints SET content=:content "
                        "WHERE checkpoint_id=:id"
                    ),
                    {"content": b"2", "id": checkpoint_id},
                )
            incompatible = CheckpointProfile(registration["handlerRef"], {"type": "integer"})
            with pytest.raises(ServiceFault, match="checkpoint_incompatible"):
                restarted.continue_checkpoint(identifier, checkpoint_id, incompatible)
            # Inject missing retained state, exactly as after a control-only restore.
            with e.operator.begin() as connection:
                connection.execute(
                    text("DELETE FROM payload.worker_checkpoints WHERE checkpoint_id=:id"),
                    {"id": checkpoint_id},
                )
            with pytest.raises(ServiceFault, match="checkpoint_unavailable"):
                restarted.continue_checkpoint(identifier, checkpoint_id, profile)
            with e.operator.begin() as connection:
                connection.execute(
                    text("INSERT INTO payload.worker_checkpoints VALUES (:id,:content)"),
                    {"id": checkpoint_id, "content": b"2"},
                )
            resumed = restarted.continue_checkpoint(identifier, checkpoint_id, profile)
            with pytest.raises(ServiceFault):
                restarted.continue_checkpoint(identifier, checkpoint_id, profile)
            replacement.run_prepared(*resumed)
        finally:
            replacement.close()
    e.container = start_service(fixture, settings, os.environ["MYCELIAL_SERVICE_IMAGE"])
    client = WorkerClient(
        settings.control_origin, UUID(settings.instance_id), e.policies.session, tls=fixture.tls
    )
    try:
        assert client.recovery(identifier)["mode"] == "continue_checkpoint"
        with owner_commands(
            fixture, e.operator, settings, fixture.directory, "owner:records:read"
        ) as person:
            shown = person.run("task recovery", "--task-id", identifier)
            assert shown == client.recovery(identifier)
        assert client.task(identifier)["lifecycle"] == "completed"
        # Peer credentials cannot read the owner recovery decision.
        import httpx2

        from mycelial.identity import create_dpop_proof

        uri = f"{client.base}/{identifier}/recovery"
        token = e.client.session.fetch_token("peer:task:read")
        proof = create_dpop_proof(e.client.session.proof_key, "GET", uri, access_token=token.value)
        with httpx2.Client(verify=fixture.tls, trust_env=False, timeout=10) as http:
            response = http.get(
                uri, headers={"Authorization": f"DPoP {token.value}", "DPoP": proof}
            )
        assert response.status_code in {401, 403}
    finally:
        client.close()
        fixture.docker("stop", "--time", "1", e.container)


@pytest.mark.parametrize(
    "work_environment",
    [
        {"acceptance": 60, "candidates": 3, "retry_safety": {"mode": "repeat_safe"}},
        {"acceptance": 60, "candidates": 3, "retry_safety": {"mode": "no_automatic_repeat"}},
        {
            "acceptance": 60,
            "candidates": 3,
            "retry_safety": {
                "mode": "conditional",
                "conditions": "installed ledger check says safe",
            },
        },
    ],
    indirect=True,
)
def test_retry_preserves_operation_usage_across_request_ids_and_restart(
    work_environment: WorkEnvironment,
) -> None:
    import time
    from datetime import UTC, datetime, timedelta
    from typing import Any

    import rfc8785

    from mycelial.policy import definition_reference
    from mycelial.services.requester import RetryCheck, WorkPeer, WorkRequester, WorkSearchScope
    from mycelial.services.work import timestamp

    e = work_environment
    base, goals, identity_owner, identity, _, goal = e.disclosure.case
    content = e.disclosure.origins.register_original(
        identity_owner,
        uuid4(),
        rfc8785.dumps(
            {
                "decisionMetadata": {"format": "json", "size": 10},
                "inputDelivery": {"mode": "deferred", "inputRequired": True},
                "constraints": {},
            }
        ),
        classification="internal",
        delete_by=datetime.now(UTC) + timedelta(minutes=10),
        allow_minimal_control=True,
    )
    opaque = object()
    now = datetime.now(UTC)
    scope = WorkSearchScope(
        uuid4(),
        identity,
        UUID(goal["goalRef"]["goalId"]),
        uuid4(),
        frozenset({content.artifact_id}),
        now,
        now + timedelta(seconds=45),
        now + timedelta(seconds=90),
        now + timedelta(seconds=180),
    )

    def context(connection: Any, session: object) -> WorkSearchScope:
        if session is not opaque:
            raise ServiceFault("context_unavailable", 403)
        return scope

    def restore() -> WorkRequester:
        return WorkRequester(
            base.authority.store,
            network=base.agent,
            peers={UUID(e.settings.instance_id): WorkPeer(e.client, e.preflight)},
            units={UUID(base.agent_settings.instance_id): e.units},
            originals={UUID(base.agent_settings.instance_id): e.source},
            authority=base.gate,
            context_authority=context,
            compatibility_only=True,
        )

    policy = e.disclosure.policies.read(e.source_policy["definitionRef"])["body"]
    policy.update(name="retry-work-" + uuid4().hex)
    policy["rules"].append(
        {
            "ruleId": "retry-echo",
            "operations": ["work.request"],
            "when": {"fact": "/contract/name", "op": "eq", "valueType": "string", "value": "echo"},
            "effect": "allow",
            "reasonCode": "owner_policy",
        }
    )
    e.disclosure.policies.register("policy", policy, command_id=uuid4())
    e.disclosure.policies.change(
        "policy", definition_reference(policy), e.source_policy["revision"], command_id=uuid4()
    )
    requester = restore()
    result = requester.start(opaque, content.artifact_id, "echo")
    until = time.monotonic() + 20
    while result["state"] != "accepted" and time.monotonic() < until:
        result = requester.advance(opaque)
        time.sleep(0.2)
    assert result["state"] == "accepted", result
    first_task = result["taskRef"]
    request_id = UUID(e.client.task(UUID(first_task["taskId"]))["acceptedTerms"]["requestId"])
    safety = e.contract.publication()["body"]["retrySafety"]["mode"]
    if safety == "no_automatic_repeat":
        with pytest.raises(ServiceFault, match="retry_unsafe"):
            restore().retry(opaque, request_id, provider=UUID(e.settings.instance_id))
        assert goals.read(identity_owner, scope.goal_id)["workBudget"]["requestsUsed"] == 1
        return

    def safety_check(request_id: UUID) -> RetryCheck | None:
        if safety != "conditional":
            return None
        return RetryCheck(
            request_id,
            e.contract.publication()["contractRef"]["sha256"],
            {"name": "installed-ledger-check", "version": "1", "sha256": "c" * 64},
            True,
            scope.complete_by,
        )

    if safety == "conditional":
        with pytest.raises(ServiceFault, match="retry_safety_unavailable"):
            restore().retry(opaque, request_id, provider=UUID(e.settings.instance_id))
    time.sleep(max(0, (scope.accept_by - datetime.now(UTC)).total_seconds()) + 0.1)
    for expected_count in (2, 3):
        time.sleep(2 ** (expected_count - 1) + 0.1)
        result = restore().retry(
            opaque,
            request_id,
            provider=UUID(e.settings.instance_id),
            check=safety_check(request_id),
        )
        until = time.monotonic() + 45
        while result["state"] != "accepted" and time.monotonic() < until:
            result = restore().advance(opaque)
            time.sleep(0.2)
        assert result["state"] == "accepted", result
        assert result["attemptsUsed"] == result["requestCount"] == expected_count
        assert result["candidateCount"] == 1
        assert result["completeBy"] == timestamp(scope.complete_by)
        assert result["taskRef"] != first_task
        new_id = UUID(
            e.client.task(UUID(result["taskRef"]["taskId"]))["acceptedTerms"]["requestId"]
        )
        assert new_id != request_id
        with pytest.raises(ServiceFault, match="conflict"):
            restore().retry(opaque, request_id, provider=UUID(e.settings.instance_id))
        request_id = new_id
    with pytest.raises(ServiceFault, match="attempt_limit"):
        restore().retry(
            opaque,
            request_id,
            provider=UUID(e.settings.instance_id),
            check=safety_check(request_id),
        )
    assert goals.read(identity_owner, scope.goal_id)["workBudget"]["requestsUsed"] == 3
    original = e.client.task(UUID(first_task["taskId"]))
    assert original["acceptedTerms"]["completeBy"] == timestamp(scope.complete_by)
    assert original["taskRef"] == first_task


@pytest.mark.parametrize("work_environment", [60], indirect=True)
def test_lost_external_reply_requires_bound_authoritative_evidence_and_never_replays(
    work_environment: WorkEnvironment,
    tmp_path: Path,
) -> None:
    import hashlib
    import json
    from datetime import UTC, datetime, timedelta

    import rfc8785
    from sqlalchemy import text

    from mycelial.broker import OperationManifest, OperationRegistry
    from mycelial.broker_http import BrokerHttp
    from mycelial.policy import definition_reference, parse_policy_toml
    from mycelial.services.broker import ProtectedBroker
    from mycelial.services.origins import OriginStore
    from mycelial.services.work import timestamp
    from tools.broker_fixture import EffectLedger

    e = work_environment
    fixture = e.disclosure.case[0].fixture
    with EffectLedger(tmp_path) as destination:
        operation = OperationManifest(
            name="recovery-ledger",
            version="1",
            origin=destination.origin,
            method="POST",
            path_families=("/effects/",),
            secret_handle="ledger",  # noqa: S106 - public handle.
            input_schema={"type": "object"},
            output_schema={"type": "object"},
            retry_safety="no_automatic_repeat",
            private_addresses=("127.0.0.1", "::1"),
        )
        reference = definition_reference(operation.model_dump(mode="json"))
        # Action parameters must be the exact accepted input of the task.
        parameters = {"message": "hello"}
        parameters_id = uuid4()
        parameters_ref = {
            "ownerAgentId": e.settings.instance_id,
            "artifactId": str(parameters_id),
            "sha256": hashlib.sha256(rfc8785.dumps(parameters)).hexdigest(),
        }
        proposal = {
            "actionKey": "one-effect",
            "adapterRef": reference,
            "path": "/effects/lost",
            "parameters": parameters,
            "parametersRef": parameters_ref,
        }
        source = "from mycelial.worker_channel import JobChannel\nchannel=JobChannel.connect()\n"
        source += "channel.result(channel.action(" + repr(proposal) + "))\n"
        settings, registration = install_worker(e, "echo", source=source, adapters=[reference])
        policy = parse_policy_toml(Path("docs/contracts/v1/policy-example.toml").read_bytes())
        policy.update(
            ownerId=settings.owner_id, agentId=settings.instance_id, name="recovery-" + uuid4().hex
        )
        policy["rules"] = [
            {
                "ruleId": "accept-and-act",
                "operations": ["work.accept", "action.execute"],
                "when": {
                    "fact": "/contract/name",
                    "op": "eq",
                    "valueType": "string",
                    "value": "echo",
                },
                "effect": "allow",
                "reasonCode": "owner_policy",
            }
        ]
        active = next(
            item
            for item in e.policies.activations()["items"]
            if item["kind"] == "policy" and item["state"] == "active"
        )
        e.policies.register("policy", policy, command_id=uuid4())
        e.policies.change(
            "policy", definition_reference(policy), active["revision"], command_id=uuid4()
        )
        e.policies.change("custom_handler", registration["handlerRef"], 0, command_id=uuid4())
        identifier = task(e)
        fixture.docker("stop", "--time", "1", e.container)
        with worker_harness(
            e, settings, input_refs=lambda connection, task: (parameters_ref,)
        ) as workers:
            identity = owner(e)
            with e.operator.begin() as connection:
                connection.execute(
                    text(
                        "UPDATE control.principals SET scopes=array_append(scopes,"
                        "'owner:artifact:manage') WHERE principal_id=:id"
                    ),
                    {"id": identity.principal_id},
                )
            OriginStore(workers.store).register_task_derivation(
                identity,
                identifier,
                parameters_id,
                rfc8785.dumps(parameters),
                classification="internal",
                delete_by=datetime.now(UTC) + timedelta(minutes=10),
                allow_minimal_control=True,
            )
            workers.broker.http.close()
            workers.broker = ProtectedBroker(
                workers.store,
                OperationRegistry((operation,)),
                BrokerHttp(tls=destination.tls),
                secret_resolver=lambda handle: "synthetic-secret" if handle == "ledger" else None,
                authority=workers.work.authority,
                context_authority=workers.context,
                worker_sessions=True,
            )
            workers.execute(identifier)
            output = json.loads(workers.owner_read(identity, identifier, result=True))
            assert destination.effects == [parameters]
            assert output["receipt"]["effectState"] == "unknown"
            recovery = ExecutionRecovery(workers, compatibility_only=True)
            with workers.store.pools.ordinary.begin() as connection:
                with pytest.raises(ServiceFault, match="external_effect_unresolved"):
                    recovery.ledger(connection, identifier)
            assert workers.owner_read(identity, identifier)["externalEffectState"] == "unknown"
            receipt = dict(output["receipt"])
            receipt.update(
                receiptId=str(uuid4()),
                effectState="confirmed_applied",
                observedAt=timestamp(datetime.now(UTC)),
                evidenceRefs=[{"ownerAgentId": settings.instance_id, "artifactId": str(uuid4())}],
            )
            action_id = UUID(receipt["actionId"])
            with pytest.raises(ServiceFault, match="reconciliation_binding_changed"):
                recovery.reconcile_action(action_id, reference, "0" * 64, receipt)
            with pytest.raises(ServiceFault, match="recovery_boundary_unavailable"):
                ExecutionRecovery(workers).reconcile_action(
                    action_id, reference, output["intent"]["parametersSha256"], receipt
                )
            recovery.reconcile_action(
                action_id, reference, output["intent"]["parametersSha256"], receipt
            )
            recovery.reconcile_action(
                action_id, reference, output["intent"]["parametersSha256"], receipt
            )
            with workers.store.pools.ordinary.begin() as connection:
                assert recovery.ledger(connection, identifier)[1] == [
                    {"ownerAgentId": settings.instance_id, "artifactId": receipt["receiptId"]}
                ]
            assert (
                workers.owner_read(identity, identifier)["externalEffectState"]
                == "confirmed_applied"
            )
            # Original uncertain response remains separately inspectable, and no call was repeated.
            assert json.loads(workers.owner_read(identity, identifier, result=True)) == output
            assert destination.effects == [parameters]
