"""Qualify the read-only control export boundary on an installed private database."""

from __future__ import annotations

import hashlib
import json
import os
import platform
import secrets
import time
from datetime import UTC, datetime, timedelta
from pathlib import Path
from typing import Any
from uuid import uuid4

import pytest
import rfc8785
from sqlalchemy import text
from sqlalchemy.exc import DBAPIError

from mycelial.policy import definition_reference
from mycelial.services.database import create_pool
from mycelial.services.origins import OriginStore
from mycelial.services.settings import ServiceFault
from tests.integration.test_policy_postgres import Environment, environment, policy
from tests.integration.test_retention_postgres import retained_owner
from tools.identity_fixture import write_private

__all__ = ["environment", "retained_owner"]
pytestmark = [
    pytest.mark.acceptance("A77", "A82"),
    pytest.mark.skipif(
        os.environ.get("MYCELIAL_BACKUP_EXPORT_INTEGRATION") != "1" or platform.system() != "Linux",
        reason="requires explicit installed PostgreSQL control-backup export qualification",
    ),
]


def test_operator_export_streams_bound_configuration_and_denies_private_base_tables(
    retained_owner: Environment,
    tmp_path: Path,
) -> None:
    """Export eligible owner policy while database grants exclude private work values."""
    from mycelial.services.backup_exporter_operator import provision_backup_exporter
    from mycelial.services.control_exports import StreamingSnapshot

    e = retained_owner
    body = policy(e)
    reference = definition_reference(body)
    e.store.register(
        e.identity,
        rfc8785.dumps({"commandId": str(uuid4()), "kind": "policy", "body": body}),
    )
    private_marker = "private-value-must-never-enter-control-backup-" + uuid4().hex
    OriginStore(e.store.store).register_original(
        e.identity,
        uuid4(),
        json.dumps({"value": private_marker}).encode(),
        classification="internal",
        delete_by=datetime.now(UTC) + timedelta(minutes=5),
        allow_minimal_control=True,
    )
    password = tmp_path / "exporter.password"
    write_private(password, secrets.token_urlsafe(32))
    exporter = e.settings.database.model_copy(
        update={"role": "backup_export_" + uuid4().hex[:20], "password_file": str(password)}
    )
    operator = e.fixture.operator_settings().model_copy(update={"name": exporter.name})
    provision_backup_exporter(operator, exporter)
    lock_file = tmp_path / "uv.lock"
    lock_file.write_bytes(Path("uv.lock").read_bytes())
    lock_file.chmod(0o600)
    with StreamingSnapshot(
        exporter,
        configuration_seconds=e.settings.configuration_retention_seconds,
        lock_file=lock_file,
    ) as snapshot:
        assert snapshot.header["authorityRef"] == {
            "kind": "agent",
            "id": e.settings.instance_id,
        }
        assert snapshot.header["lockSha256"] == hashlib.sha256(lock_file.read_bytes()).hexdigest()
        assert any(
            binding["sha256"] == reference["sha256"] for binding in snapshot.configuration_bindings
        )
        chunks = list(snapshot.iter_chunks())
        assert chunks and all(isinstance(chunk, bytes) for chunk in chunks)
        exported = b"".join(chunks)
        assert private_marker.encode() not in exported
        records = [json.loads(line) for line in exported.splitlines()]
        assert records[0] == {"table": "__header__", "row": snapshot.header}
        assert any(
            record["table"] == "configuration_bodies" and record["row"]["body"] == body
            for record in records
        )
        snapshot.assert_publishable_now()
    pool = create_pool(exporter, 1, control=False)
    try:
        for statement in (
            "SELECT data FROM payload.origin_contents",
            "SELECT registration FROM payload.definition_bodies",
            "SELECT record FROM control.observations",
            "SELECT record FROM control.performance_samples",
        ):
            with pytest.raises(DBAPIError) as denied:
                with pool.begin() as connection:
                    connection.execute(text(statement)).all()
            assert getattr(denied.value.orig, "sqlstate", None) == "42501"
    finally:
        pool.dispose()


def test_configuration_export_tracks_operator_shortening_without_resetting_original_clock(
    retained_owner: Environment,
    tmp_path: Path,
) -> None:
    """A missing profile closes body access; shortening then raising cannot revive a body."""
    from mycelial.services.backup_exporter_operator import provision_backup_exporter
    from mycelial.services.control_exports import StreamingSnapshot
    from mycelial.services.operator import configure_retention

    e = retained_owner
    short = e.settings.model_copy(update={"configuration_retention_seconds": 2})
    absent = e.settings.model_copy(update={"configuration_retention_seconds": None})
    shorter = e.settings.model_copy(update={"configuration_retention_seconds": 1})
    password = tmp_path / "exporter.password"
    write_private(password, secrets.token_urlsafe(32))
    exporter = e.settings.database.model_copy(
        update={"role": "backup_export_" + uuid4().hex[:20], "password_file": str(password)}
    )
    provision_backup_exporter(
        e.fixture.operator_settings().model_copy(update={"name": exporter.name}), exporter
    )
    lock_file = tmp_path / "uv.lock"
    lock_file.write_bytes(Path("uv.lock").read_bytes())
    lock_file.chmod(0o600)
    body = policy(e)
    reference = definition_reference(body)
    pool = create_pool(exporter, 1, control=False)
    try:
        with e.operator.begin() as connection:
            configure_retention(connection, short)
        e.store.register(
            e.identity,
            rfc8785.dumps({"commandId": str(uuid4()), "kind": "policy", "body": body}),
        )
        # A stricter committed operator profile is safe even when the local
        # service configuration still permits a longer lifetime.
        with StreamingSnapshot(
            exporter,
            configuration_seconds=e.settings.configuration_retention_seconds,
            lock_file=lock_file,
        ) as snapshot:
            binding = next(
                row
                for row in snapshot.configuration_bindings
                if row["sha256"] == reference["sha256"]
            )
            assert binding["firstCollectedAt"] == binding["originalCollectedAt"]
            assert datetime.fromisoformat(binding["deleteBy"]) <= datetime.fromisoformat(
                binding["firstCollectedAt"]
            ) + timedelta(seconds=2)
            assert datetime.fromisoformat(snapshot.header["deleteBy"]) <= datetime.fromisoformat(
                binding["deleteBy"]
            )
            # Materialize the complete bounded stream before acknowledging it;
            # any() on the iterator would stop at the first matching body.
            records = [json.loads(chunk) for chunk in snapshot.iter_chunks()]
            assert any(record["row"].get("body") == body for record in records)
            snapshot.assert_publishable_now()
        with e.operator.begin() as connection:
            configure_retention(connection, absent)
        with pytest.raises(ServiceFault, match="configuration_retention_unconfigured"):
            with StreamingSnapshot(
                exporter,
                configuration_seconds=e.settings.configuration_retention_seconds,
                lock_file=lock_file,
            ):
                pytest.fail("unconfigured backup policy accepted")
        with pool.connect() as connection:
            assert (
                connection.execute(
                    text("SELECT count(*) FROM backup.configuration_bodies WHERE sha256=:sha"),
                    {"sha": reference["sha256"]},
                ).scalar_one()
                == 0
            )
        # Returning a connection to this separate pool keeps its PostgreSQL
        # session alive. Release it before the next exporter snapshot, whose
        # dedicated role intentionally allows only one connection.
        pool.dispose()
        with e.operator.begin() as connection:
            configure_retention(connection, shorter)
        time.sleep(1.1)
        with e.operator.begin() as connection:
            configure_retention(connection, e.settings)

        with pytest.raises(ServiceFault, match="configuration_expired"):
            e.store.register(
                e.identity,
                rfc8785.dumps({"commandId": str(uuid4()), "kind": "policy", "body": body}),
            )
        with StreamingSnapshot(
            exporter,
            configuration_seconds=e.settings.configuration_retention_seconds,
            lock_file=lock_file,
        ) as snapshot:
            assert not any(
                row["sha256"] == reference["sha256"] for row in snapshot.configuration_bindings
            )
            records = [json.loads(chunk) for chunk in snapshot.iter_chunks()]
            assert not any(record["row"].get("body") == body for record in records)
            snapshot.assert_publishable_now()
        with pool.connect() as connection:
            row = connection.execute(
                text(
                    "SELECT collected_at,original_delete_by,effective_delete_by "
                    "FROM backup.configuration_metadata WHERE sha256=:sha"
                ),
                {"sha": reference["sha256"]},
            ).one()
            assert row.collected_at == datetime.fromisoformat(binding["firstCollectedAt"])
            assert row.original_delete_by == datetime.fromisoformat(binding["originalDeleteBy"])
            assert row.effective_delete_by <= row.collected_at + timedelta(seconds=1)
            assert (
                connection.execute(
                    text("SELECT count(*) FROM backup.configuration_bodies WHERE sha256=:sha"),
                    {"sha": reference["sha256"]},
                ).scalar_one()
                == 0
            )
    finally:
        pool.dispose()
        with e.operator.begin() as connection:
            configure_retention(connection, e.settings)


def test_operator_shortening_after_stream_prevents_publication_of_stale_snapshot(
    retained_owner: Environment,
    tmp_path: Path,
) -> None:
    """A completed repeatable-read export cannot ignore a newer committed expiry."""
    from mycelial.services.backup_exporter_operator import provision_backup_exporter
    from mycelial.services.control_exports import StreamingSnapshot
    from mycelial.services.operator import configure_retention

    e = retained_owner
    password = tmp_path / "exporter.password"
    write_private(password, secrets.token_urlsafe(32))
    exporter = e.settings.database.model_copy(
        update={"role": "backup_export_" + uuid4().hex[:20], "password_file": str(password)}
    )
    provision_backup_exporter(
        e.fixture.operator_settings().model_copy(update={"name": exporter.name}), exporter
    )
    lock_file = tmp_path / "uv.lock"
    lock_file.write_bytes(Path("uv.lock").read_bytes())
    lock_file.chmod(0o600)
    body = policy(e)
    reference = definition_reference(body)
    e.store.register(
        e.identity,
        rfc8785.dumps({"commandId": str(uuid4()), "kind": "policy", "body": body}),
    )
    try:
        with StreamingSnapshot(
            exporter,
            configuration_seconds=e.settings.configuration_retention_seconds,
            lock_file=lock_file,
        ) as snapshot:
            records = [json.loads(chunk) for chunk in snapshot.iter_chunks()]
            assert any(record["row"].get("body") == body for record in records)
            binding = next(
                row
                for row in snapshot.configuration_bindings
                if row["sha256"] == reference["sha256"]
            )
            assert datetime.fromisoformat(binding["deleteBy"]) > datetime.now(UTC) + timedelta(
                seconds=1
            )
            # This transaction commits independently of the exporter's pinned
            # snapshot. Publication must observe it through fresh metadata.
            with e.operator.begin() as connection:
                configure_retention(
                    connection,
                    e.settings.model_copy(update={"configuration_retention_seconds": 1}),
                )
            time.sleep(1.1)
            with pytest.raises(ServiceFault, match="backup_expired"):
                snapshot.assert_publishable_now()
    finally:
        with e.operator.begin() as connection:
            configure_retention(connection, e.settings)


def test_owner_capability_configuration_is_included_with_its_original_bound(
    retained_owner: Environment,
    tmp_path: Path,
) -> None:
    """Provider-bound capabilities remain eligible without policy-only ownership fields."""
    from mycelial.services.backup_exporter_operator import provision_backup_exporter
    from mycelial.services.control_exports import StreamingSnapshot

    e = retained_owner
    body: dict[str, Any] = {
        "providerAgentId": e.settings.instance_id,
        "name": "backup-capability-" + uuid4().hex,
        "version": "1",
        "description": "Synthetic owner configuration with explicit retention",
        "lastUpdatedAt": "2026-11-12T00:00:00Z",
        "decisionMetadataSchema": False,
        "inputSchema": False,
        "outputSchema": False,
        "supportedConstraints": False,
        "retrySafety": {"mode": "no_automatic_repeat"},
    }
    reference = definition_reference(body)
    e.store.register(
        e.identity,
        rfc8785.dumps({"commandId": str(uuid4()), "kind": "capability", "body": body}),
    )
    assert e.store.read(e.identity, reference)["body"] == body
    password = tmp_path / "exporter.password"
    write_private(password, secrets.token_urlsafe(32))
    exporter = e.settings.database.model_copy(
        update={"role": "backup_export_" + uuid4().hex[:20], "password_file": str(password)}
    )
    provision_backup_exporter(
        e.fixture.operator_settings().model_copy(update={"name": exporter.name}), exporter
    )
    lock_file = tmp_path / "uv.lock"
    lock_file.write_bytes(Path("uv.lock").read_bytes())
    lock_file.chmod(0o600)
    with StreamingSnapshot(
        exporter,
        configuration_seconds=e.settings.configuration_retention_seconds,
        lock_file=lock_file,
    ) as snapshot:
        records = [json.loads(chunk) for chunk in snapshot.iter_chunks()]
        assert any(record["row"].get("body") == body for record in records)
        binding = next(
            row for row in snapshot.configuration_bindings if row["sha256"] == reference["sha256"]
        )
        assert binding["kind"] == "capability"
        assert binding["firstCollectedAt"] == binding["originalCollectedAt"]
        assert (
            datetime.fromisoformat(snapshot.header["deleteBy"])
            <= datetime.fromisoformat(binding["deleteBy"])
            <= datetime.fromisoformat(binding["originalDeleteBy"])
        )
        snapshot.assert_publishable_now()


def test_control_families_preserve_safety_state_without_private_json_values(
    retained_owner: Environment,
    tmp_path: Path,
) -> None:
    """Complete coverage retains uncertain work and accounting while excluding private values."""
    from mycelial.services.backup_exporter_operator import provision_backup_exporter
    from mycelial.services.control_exports import StreamingSnapshot

    e = retained_owner
    goal, task, request, operation, action, claim = (uuid4() for _ in range(6))
    observation, sample = uuid4(), uuid4()
    marker = "private-control-json-must-not-be-backed-up-" + uuid4().hex
    now = datetime.now(UTC)
    recorded = now.isoformat().replace("+00:00", "Z")
    complete = (now + timedelta(minutes=10)).isoformat().replace("+00:00", "Z")
    goal_record = {
        "goalRef": {"agentId": e.settings.instance_id, "goalId": str(goal)},
        "ownerId": e.settings.owner_id,
        "goalTypeRef": {"name": "fixture", "version": "1", "sha256": "a" * 64},
        "kind": "finite",
        "revision": 4,
        "updatedAt": recorded,
        "lifecycle": "blocked",
        "satisfaction": {"state": "unknown"},
        "workBudget": {
            "requestLimit": 10,
            "requestsUsed": 7,
            "revisionLimit": 4,
            "revisionsUsed": 2,
        },
        "priority": 0,
        "satisfactionCheckRefs": [{"name": "check", "version": "1", "sha256": "b" * 64}],
        "blockers": [marker],
        "outcomeReason": marker,
    }
    terms = {
        "requestId": str(request),
        "operationId": str(operation),
        "rootGoalRef": goal_record["goalRef"],
        "capabilityRef": {
            "providerAgentId": e.settings.instance_id,
            "name": "fixture",
            "version": "1",
            "sha256": "c" * 64,
        },
        "acceptBy": complete,
        "completeBy": complete,
        "requestUnitRef": {
            "authorityAgentId": e.settings.instance_id,
            "goalId": str(goal),
            "allocationId": str(uuid4()),
        },
        "requestSha256": "d" * 64,
        "inputMode": "deferred",
        "inputRequired": False,
    }
    task_record = {
        "taskRef": {"agentId": e.settings.instance_id, "taskId": str(task)},
        "requesterAgentId": e.settings.instance_id,
        "revision": 9,
        "updatedAt": recorded,
        "acceptedTerms": terms,
        "lifecycle": "open",
        "progress": "recovering",
        "executionObservation": {
            "state": "unknown",
            "sourceAgentId": e.settings.instance_id,
            "observedAt": recorded,
        },
        "cancellation": {
            "state": "unconfirmed",
            "updatedAt": recorded,
            "reason": "security_restricted",
            "childrenStopState": "unconfirmed",
        },
        "outcomeReason": marker,
    }
    with e.operator.begin() as connection:
        connection.execute(
            text(
                "INSERT INTO control.goals(goal_id,record,inherited_limits) "
                "VALUES(:id,CAST(:record AS jsonb),CAST(:limits AS jsonb))"
            ),
            {
                "id": goal,
                "record": json.dumps(goal_record),
                "limits": json.dumps({"rootOutstandingLimit": 3}),
            },
        )
        connection.execute(
            text(
                "INSERT INTO control.work_tasks(task_id,requester_id,request_id,"
                "input_received,record) "
                "VALUES(:id,:requester,:request,false,CAST(:record AS jsonb))"
            ),
            {
                "id": task,
                "requester": e.settings.instance_id,
                "request": request,
                "record": json.dumps(task_record),
            },
        )
        connection.execute(
            text(
                "INSERT INTO control.broker_actions(action_id,job_id,task_id,operation_id,"
                "generation,"
                "action_key_sha256,request_sha256,body_sha256,claim_id,claimed_at,state) "
                "VALUES(:action,:job,:task,:operation,1,:digest,:digest,:digest,:claim,:now,'uncertain')"
            ),
            {
                "action": action,
                "job": uuid4(),
                "task": task,
                "operation": operation,
                "digest": "e" * 64,
                "claim": claim,
                "now": now,
            },
        )
        connection.execute(
            text(
                "INSERT INTO payload.broker_actions(action_id,body,result) "
                "VALUES(:id,CAST(:private AS jsonb),CAST(:private AS jsonb))"
            ),
            {"id": action, "private": json.dumps({"privateError": marker})},
        )
        connection.execute(
            text(
                "INSERT INTO control.observations(observation_id,bucket,record,binding_sha256,"
                "source_rank) VALUES(:id,:bucket,CAST(:record AS jsonb),:binding,0)"
            ),
            {
                "id": observation,
                "bucket": "f" * 64,
                "binding": "a" * 64,
                "record": json.dumps(
                    {"subject": marker, "contextKey": marker, "sourceRef": marker}
                ),
            },
        )
        connection.execute(
            text(
                "INSERT INTO control.performance_samples(sample_id,lineage,binding_sha256,"
                "record,delete_by) VALUES(:id,:lineage,:binding,CAST(:record AS jsonb),:until)"
            ),
            {
                "id": sample,
                "lineage": uuid4().hex,
                "binding": "b" * 64,
                "record": json.dumps({"requestedAt": recorded, "privateError": marker}),
                "until": now + timedelta(minutes=5),
            },
        )
        connection.execute(
            text(
                "UPDATE control.work_capacity SET pending=3,running=2,return_reserved=2 "
                "WHERE singleton"
            )
        )
        capacity = dict(
            connection.execute(text("SELECT * FROM control.work_capacity")).mappings().one()
        )
        usage = dict(
            connection.execute(
                text("SELECT singleton,control_bytes,payload_bytes FROM control.storage_usage")
            )
            .mappings()
            .one()
        )
    password = tmp_path / "exporter.password"
    write_private(password, secrets.token_urlsafe(32))
    exporter = e.settings.database.model_copy(
        update={"role": "backup_export_" + uuid4().hex[:20], "password_file": str(password)}
    )
    provision_backup_exporter(
        e.fixture.operator_settings().model_copy(update={"name": exporter.name}), exporter
    )
    lock_file = tmp_path / "uv.lock"
    lock_file.write_bytes(Path("uv.lock").read_bytes())
    lock_file.chmod(0o600)
    with StreamingSnapshot(
        exporter,
        configuration_seconds=e.settings.configuration_retention_seconds,
        lock_file=lock_file,
    ) as snapshot:
        chunks = list(snapshot.iter_chunks())
        assert marker.encode() not in b"".join(chunks)
        records = [json.loads(chunk) for chunk in chunks]
        expected_sources = {
            "instance",
            "principals",
            "network_authority",
            "storage_usage",
            "proof_replay",
            "commands",
            "publication_usage",
            "memberships",
            "directory_entries",
            "capabilities",
            "storage_pressure",
            "event_sources",
            "delivery_usage",
            "delivery_publishers",
            "coordinator",
            "inbox",
            "outbox",
            "membership_observations",
            "identity_revocations",
            "membership_receivers",
            "membership_change_events",
            "membership_events",
            "membership_publishers",
            "definitions",
            "activation_slots",
            "definition_activations",
            "broker_actions",
            "approvals",
            "goals",
            "request_allocations",
            "origin_contents",
            "disclosure_decisions",
            "disclosure_sends",
            "disclosure_offers",
            "work_searches",
            "work_attempts",
            "work_capacity",
            "work_contracts",
            "work_requests",
            "work_tasks",
            "worker_jobs",
            "worker_evidence",
            "task_scheduling",
            "worker_history",
            "worker_checkpoints",
            "recovery_decisions",
            "action_reconciliations",
            "task_limits",
            "work_withdrawals",
            "decision_jobs",
            "plan_runs",
            "plan_checks",
            "plan_steps",
            "goal_watches",
            "goal_event_sources",
            "goal_evaluations",
            "goal_events",
            "goal_check_runs",
            "goal_work",
            "goal_renewal_policies",
            "goal_renewals",
            "observations",
            "artifacts",
            "artifact_streams",
            "result_validations",
            "selection_cursors",
            "performance_samples",
            "retained_contents",
            "retention_quarantine",
            "retention_bindings",
            "retention_policy",
            "deletion_reports",
            "retention_health",
            "worker_result_retention",
            "retention_removals",
            "delivery_tombstones",
            "configuration_retention",
            "configuration_claims",
            "network_configuration_retention",
            "network_configuration_commands",
            "configuration_recipients",
        }
        assert {"control." + name for name in expected_sources} <= set(
            snapshot.header["sourceTables"]
        )
        exported_goal = next(
            record["row"]
            for record in records
            if record["table"] == "goals" and record["row"]["goal_id"] == str(goal)
        )
        assert exported_goal["record"]["workBudget"] == goal_record["workBudget"]
        exported_task = next(
            record["row"]
            for record in records
            if record["table"] == "work_tasks" and record["row"]["task_id"] == str(task)
        )
        assert exported_task["record"]["acceptedTerms"] == terms
        assert exported_task["record"]["executionObservation"]["state"] == "unknown"
        assert exported_task["record"]["cancellation"] == task_record["cancellation"]
        exported_action = next(
            record["row"]
            for record in records
            if record["table"] == "broker_actions" and record["row"]["action_id"] == str(action)
        )
        assert exported_action["claim_id"] == str(claim) and exported_action["state"] == "uncertain"
        assert (
            next(record["row"] for record in records if record["table"] == "work_capacity")
            == capacity
        )
        assert (
            next(record["row"] for record in records if record["table"] == "storage_usage") == usage
        )
        assert any(
            record["table"] == "observations"
            and record["row"]["observation_id"] == str(observation)
            for record in records
        )
        assert any(
            record["table"] == "performance_samples" and record["row"]["sample_id"] == str(sample)
            for record in records
        )
        snapshot.assert_publishable_now()


def test_event_source_configuration_export_requires_original_bound_and_excludes_legacy_schema(
    retained_owner: Environment,
    tmp_path: Path,
) -> None:
    """Finite signal schemas are owner configuration, with independent original clocks."""
    from mycelial.services.backup_exporter_operator import provision_backup_exporter
    from mycelial.services.control_exports import StreamingSnapshot
    from mycelial.services.operator import register_event_source

    e = retained_owner
    source = "backup-event-" + uuid4().hex
    schema = {"enum": ["configuration_changed"]}
    legacy_marker = "unbound-legacy-schema-must-not-enter-backup-" + uuid4().hex
    with e.operator.begin() as connection:
        connection.execute(
            text(
                "UPDATE control.principals SET scopes=array_append(scopes,'owner:event:publish') "
                "WHERE principal_id=:id"
            ),
            {"id": e.identity.principal_id},
        )
        # A source body without the migration's original-retention proof remains
        # excluded; importing it must never manufacture a new collection clock.
        connection.execute(
            text(
                "INSERT INTO control.event_sources(principal_id,source_id,type_name,"
                "type_version,payload_schema) VALUES(:principal,:source,'changed','1',"
                "CAST(:schema AS jsonb))"
            ),
            {
                "principal": e.identity.principal_id,
                "source": source + "-legacy",
                "schema": json.dumps({"enum": [legacy_marker]}),
            },
        )
    register_event_source(e.operator, e.identity.principal_id, source, "changed", "1", schema)
    closed_body: dict[str, Any] = {
        "principalId": str(e.identity.principal_id),
        "sourceId": source,
        "typeRef": {"name": "changed", "version": "1"},
        "payloadSchema": schema,
    }
    expected_digest = hashlib.sha256(rfc8785.dumps(closed_body)).hexdigest()
    password = tmp_path / "exporter.password"
    write_private(password, secrets.token_urlsafe(32))
    exporter = e.settings.database.model_copy(
        update={"role": "backup_export_" + uuid4().hex[:20], "password_file": str(password)}
    )
    provision_backup_exporter(
        e.fixture.operator_settings().model_copy(update={"name": exporter.name}), exporter
    )
    lock_file = tmp_path / "uv.lock"
    lock_file.write_bytes(Path("uv.lock").read_bytes())
    lock_file.chmod(0o600)
    with StreamingSnapshot(
        exporter,
        configuration_seconds=e.settings.configuration_retention_seconds,
        lock_file=lock_file,
    ) as snapshot:
        chunks = list(snapshot.iter_chunks())
        assert legacy_marker.encode() not in b"".join(chunks)
        records = [json.loads(chunk) for chunk in chunks]
        exported = next(
            record["row"]
            for record in records
            if record["table"] == "event_source_bodies" and record["row"]["source_id"] == source
        )
        assert exported["payload_schema"] == schema
        assert exported["principal_id"] == str(e.identity.principal_id)
        assert exported["sha256"] == expected_digest
        binding = next(
            entry
            for entry in snapshot.iter_configuration_bindings()
            if entry["sha256"] == expected_digest
        )
        assert binding["kind"] == "event_source"
        assert binding["firstCollectedAt"] == binding["originalCollectedAt"]
        assert (
            datetime.fromisoformat(snapshot.header["deleteBy"])
            <= datetime.fromisoformat(binding["deleteBy"])
            <= datetime.fromisoformat(binding["originalDeleteBy"])
        )
        assert "control.event_source_retention" in snapshot.header["sourceTables"]
        snapshot.assert_publishable_now()


def test_publication_observes_unconfigured_profile_between_fresh_metadata_statements(
    retained_owner: Environment,
    tmp_path: Path,
) -> None:
    """A newer None profile cannot be hidden by the fresh header's earlier snapshot."""
    from concurrent.futures import ThreadPoolExecutor

    from mycelial.services.backup_exporter_operator import provision_backup_exporter
    from mycelial.services.control_exports import StreamingSnapshot
    from mycelial.services.operator import configure_retention

    e = retained_owner
    body = policy(e)
    e.store.register(
        e.identity,
        rfc8785.dumps({"commandId": str(uuid4()), "kind": "policy", "body": body}),
    )
    password = tmp_path / "exporter.password"
    write_private(password, secrets.token_urlsafe(32))
    exporter = e.settings.database.model_copy(
        update={"role": "backup_export_" + uuid4().hex[:20], "password_file": str(password)}
    )
    provision_backup_exporter(
        e.fixture.operator_settings().model_copy(update={"name": exporter.name}), exporter
    )
    lock_file = tmp_path / "uv.lock"
    lock_file.write_bytes(Path("uv.lock").read_bytes())
    lock_file.chmod(0o600)
    admin = create_pool(
        e.fixture.operator_settings().model_copy(update={"name": exporter.name}), 1, control=False
    )
    normal_header = (
        "CREATE OR REPLACE VIEW backup.snapshot_header WITH (security_barrier=true) AS "
        "SELECT i.instance_id,i.kind,i.owner_id,i.network_id,p.configuration_seconds,"
        "a.version_num AS schema_revision,transaction_timestamp() AS snapshot_at "
        "FROM control.instance i CROSS JOIN control.retention_policy p "
        "CROSS JOIN control.alembic_version a WHERE i.singleton AND p.singleton"
    )
    delayed_header = normal_header.replace(
        "p.configuration_seconds,",
        "p.configuration_seconds+(SELECT 0 FROM pg_sleep(1)) AS configuration_seconds,",
    )
    try:
        # The operator owns this disposable fixture. Delay only a selected SQL
        # expression without changing its value, view columns, privileges or
        # security barrier; no production callback or weaker deadline is added.
        with e.operator.begin() as connection:
            connection.exec_driver_sql(delayed_header)
        with admin.connect().execution_options(isolation_level="AUTOCOMMIT") as observer:
            with StreamingSnapshot(
                exporter,
                configuration_seconds=e.settings.configuration_retention_seconds,
                lock_file=lock_file,
            ) as snapshot:
                records = [json.loads(chunk) for chunk in snapshot.iter_chunks()]
                assert any(record["row"].get("body") == body for record in records)
                with ThreadPoolExecutor(max_workers=1) as executor:
                    publication = executor.submit(snapshot.assert_publishable_now)
                    limit = time.monotonic() + 3
                    sleeping = False
                    while time.monotonic() < limit:
                        sleeping = observer.execute(
                            text(
                                "SELECT EXISTS(SELECT 1 FROM pg_stat_activity "
                                "WHERE usename=:role AND wait_event='PgSleep')"
                            ),
                            {"role": exporter.role},
                        ).scalar_one()
                        if sleeping:
                            break
                        time.sleep(0.01)
                    assert sleeping, "fresh publication header did not reach the SQL delay"
                    with e.operator.begin() as connection:
                        configure_retention(
                            connection,
                            e.settings.model_copy(update={"configuration_retention_seconds": None}),
                        )
                    with pytest.raises(ServiceFault, match="configuration_retention_unconfigured"):
                        publication.result(timeout=10)
    finally:
        admin.dispose()
        with e.operator.begin() as connection:
            configure_retention(connection, e.settings)
            connection.exec_driver_sql(normal_header)


def test_export_capture_watermark_does_not_postdate_its_database_transaction(
    retained_owner: Environment,
    tmp_path: Path,
) -> None:
    """The recovery watermark must conservatively precede the snapshot it describes."""
    from mycelial.services.backup_exporter_operator import provision_backup_exporter
    from mycelial.services.control_exports import StreamingSnapshot

    e = retained_owner
    password = tmp_path / "exporter.password"
    write_private(password, secrets.token_urlsafe(32))
    exporter = e.settings.database.model_copy(
        update={"role": "backup_export_" + uuid4().hex[:20], "password_file": str(password)}
    )
    operator = e.fixture.operator_settings().model_copy(update={"name": exporter.name})
    provision_backup_exporter(operator, exporter)
    lock_file = tmp_path / "uv.lock"
    lock_file.write_bytes(Path("uv.lock").read_bytes())
    lock_file.chmod(0o600)
    admin = create_pool(operator, 1, control=False)
    try:
        with StreamingSnapshot(
            exporter,
            configuration_seconds=e.settings.configuration_retention_seconds,
            lock_file=lock_file,
        ) as snapshot:
            with admin.connect() as observer:
                started = observer.execute(
                    text(
                        "SELECT xact_start FROM pg_stat_activity WHERE usename=:role "
                        "AND datname=current_database()"
                    ),
                    {"role": exporter.role},
                ).scalar_one()
            captured = datetime.fromisoformat(snapshot.header["createdAt"])
            assert isinstance(started, datetime)
            assert captured <= started, (captured.isoformat(), started.isoformat())
            assert list(snapshot.iter_chunks())
            snapshot.assert_publishable_now()
    finally:
        admin.dispose()


def test_network_metadata_export_preserves_identity_pins_without_copying_capability_body(
    retained_owner: Environment,
    tmp_path: Path,
) -> None:
    """Copy provenance/identity fences, without treating publication as backup authority."""
    from mycelial.services.backup_exporter_operator import provision_backup_exporter
    from mycelial.services.control_exports import StreamingSnapshot

    e = retained_owner
    provider, provider_principal, recipient, command, body_id = (uuid4() for _ in range(5))
    marker = "network-body-has-no-backup-permission-" + uuid4().hex
    issuer = e.settings.trusts[0].issuer
    subject = "metadata-recipient-" + recipient.hex
    client = "metadata-backup-client-" + recipient.hex
    now = datetime.now(UTC)
    source_first = now - timedelta(minutes=1)
    original_until = now + timedelta(minutes=10)
    body: dict[str, Any] = {
        "providerAgentId": str(provider),
        "name": "metadata-only",
        "version": "1",
        "description": marker,
        "lastUpdatedAt": now.isoformat(),
        "decisionMetadataSchema": False,
        "inputSchema": False,
        "outputSchema": False,
        "supportedConstraints": False,
        "retrySafety": {"mode": "no_automatic_repeat"},
    }
    reference = definition_reference(body)
    encoded = rfc8785.dumps(body)
    with e.operator.begin() as connection:
        # The approved operator harness supplies exact stored records; online
        # publication and backup authorization are independently qualified.
        connection.execute(
            text(
                "INSERT INTO control.principals(principal_id,issuer,subject,client_id,kind,"
                "scopes,enabled,owner_id,agent_id,network_id) VALUES(:principal,:issuer,:subject,"
                ":client,'agent',ARRAY['network:directory:publish'],true,:owner,:agent,:network)"
            ),
            {
                "principal": provider_principal,
                "issuer": issuer,
                "subject": "provider-" + provider.hex,
                "client": "provider-client-" + provider.hex,
                "owner": e.settings.owner_id,
                "agent": provider,
                "network": e.settings.network_id,
            },
        )
        connection.execute(
            text(
                "INSERT INTO control.principals(principal_id,issuer,subject,client_id,kind,"
                "scopes,enabled,network_id) VALUES(:principal,:issuer,:subject,:client,"
                "'network_service',ARRAY['network:configuration:claim'],true,:network)"
            ),
            {
                "principal": recipient,
                "issuer": issuer,
                "subject": subject,
                "client": client,
                "network": e.settings.network_id,
            },
        )
        connection.execute(
            text(
                "INSERT INTO control.memberships(agent_id,principal_id,owner_id,network_id,"
                "state,revision,record,logical_bytes) VALUES(:agent,:principal,:owner,:network,"
                "'approved',1,CAST(:record AS jsonb),1024)"
            ),
            {
                "agent": provider,
                "principal": provider_principal,
                "owner": e.settings.owner_id,
                "network": e.settings.network_id,
                "record": json.dumps(
                    {
                        "networkId": e.settings.network_id,
                        "agentId": str(provider),
                        "ownerId": e.settings.owner_id,
                        "principalId": str(provider_principal),
                        "state": "approved",
                        "revision": 1,
                        "changedAt": now.isoformat(),
                        "changedByPrincipalId": str(e.identity.principal_id),
                    }
                ),
            },
        )
        values = {"agent": provider, **reference, "size": len(encoded)}
        connection.execute(
            text(
                "INSERT INTO control.capabilities(agent_id,name,version,sha256,logical_bytes) "
                "VALUES(:agent,:name,:version,:sha256,:size)"
            ),
            values,
        )
        connection.execute(
            text(
                "INSERT INTO payload.capability_bodies(agent_id,name,version,sha256,"
                "body,logical_bytes) "
                "VALUES(:agent,:name,:version,:sha256,CAST(:body AS jsonb),:size)"
            ),
            {**values, "body": encoded.decode()},
        )
        connection.execute(
            text(
                "INSERT INTO control.network_configuration_retention(body_id,agent_id,name,version,"
                "sha256,source_owner_id,recipient_principal_id,publisher_principal_id,source_collected_at,"
                "source_original_delete_by,collected_at,original_delete_by,effective_delete_by) "
                "VALUES(:body,:agent,:name,:version,:sha256,:owner,:recipient,:publisher,:first,:until,"
                ":now,:until,:until)"
            ),
            {
                **values,
                "body": body_id,
                "owner": e.settings.owner_id,
                "recipient": recipient,
                "publisher": provider_principal,
                "first": source_first,
                "until": original_until,
                "now": now,
            },
        )
        connection.execute(
            text(
                "INSERT INTO control.network_configuration_commands "
                "VALUES(:command,:principal,:sha)"
            ),
            {"command": command, "principal": recipient, "sha": "a" * 64},
        )
        connection.execute(
            text(
                "INSERT INTO control.configuration_recipients(principal_id,network_id,issuer,"
                "subject,client_id) VALUES(:principal,:network,:issuer,:subject,:client)"
            ),
            {
                "principal": recipient,
                "network": e.settings.network_id,
                "issuer": issuer,
                "subject": subject,
                "client": client,
            },
        )
    password = tmp_path / "exporter.password"
    write_private(password, secrets.token_urlsafe(32))
    exporter = e.settings.database.model_copy(
        update={"role": "backup_export_" + uuid4().hex[:20], "password_file": str(password)}
    )
    provision_backup_exporter(
        e.fixture.operator_settings().model_copy(update={"name": exporter.name}), exporter
    )
    lock_file = tmp_path / "uv.lock"
    lock_file.write_bytes(Path("uv.lock").read_bytes())
    lock_file.chmod(0o600)
    with StreamingSnapshot(
        exporter,
        configuration_seconds=e.settings.configuration_retention_seconds,
        lock_file=lock_file,
    ) as snapshot:
        chunks = list(snapshot.iter_chunks())
        assert marker.encode() not in b"".join(chunks)
        records = [json.loads(chunk) for chunk in chunks]
        retained = next(
            record["row"]
            for record in records
            if record["table"] == "network_configuration_retention"
            and record["row"]["body_id"] == str(body_id)
        )
        assert retained["agent_id"] == str(provider) and retained["sha256"] == reference["sha256"]
        assert retained["source_owner_id"] == e.settings.owner_id
        assert retained["recipient_principal_id"] == str(recipient)
        assert retained["publisher_principal_id"] == str(provider_principal)
        assert datetime.fromisoformat(retained["source_collected_at"]) == source_first
        assert datetime.fromisoformat(retained["source_original_delete_by"]) == original_until
        command_row = next(
            record["row"]
            for record in records
            if record["table"] == "network_configuration_commands"
            and record["row"]["command_id"] == str(command)
        )
        assert command_row == {
            "command_id": str(command),
            "principal_id": str(recipient),
            "request_sha256": "a" * 64,
        }
        recipient_row = next(
            record["row"]
            for record in records
            if record["table"] == "configuration_recipients"
            and record["row"]["principal_id"] == str(recipient)
        )
        assert {
            key: recipient_row[key]
            for key in ("principal_id", "network_id", "issuer", "subject", "client_id", "purpose")
        } == {
            "principal_id": str(recipient),
            "network_id": e.settings.network_id,
            "issuer": issuer,
            "subject": subject,
            "client_id": client,
            "purpose": "backup",
        }
        assert not any(
            binding["sha256"] == reference["sha256"]
            for binding in snapshot.iter_configuration_bindings()
        )
        assert "payload.capability_bodies" not in snapshot.header["sourceTables"]
        snapshot.assert_publishable_now()
    pool = create_pool(exporter, 1, control=False)
    try:
        with pytest.raises(DBAPIError) as denied:
            with pool.connect() as connection:
                connection.execute(text("SELECT body FROM payload.capability_bodies")).all()
        assert getattr(denied.value.orig, "sqlstate", None) == "42501"
    finally:
        pool.dispose()
