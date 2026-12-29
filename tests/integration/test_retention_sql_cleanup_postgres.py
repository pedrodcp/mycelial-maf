"""Exercise fixed expiry-only SQL cleanup without deleting control authority."""

from __future__ import annotations

import copy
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
from alembic import command
from alembic.config import Config
from sqlalchemy import text
from sqlalchemy.exc import DBAPIError

from mycelial.services import database
from mycelial.services.database import create_pool, migrate
from mycelial.services.operator import provision_database
from mycelial.services.origins import OriginStore
from mycelial.services.retention_ledger import RetentionLedger
from mycelial.services.settings import ServiceFault
from tests.integration.test_policy_postgres import Environment, environment
from tests.integration.test_retention_postgres import retained_owner
from tools.identity_fixture import write_private

__all__ = ["environment", "retained_owner"]
pytestmark = [
    pytest.mark.acceptance("A19", "A71", "A76", "A77"),
    pytest.mark.skipif(
        os.environ.get("MYCELIAL_RETENTION_INTEGRATION") != "1" or platform.system() != "Linux",
        reason="requires explicit real PostgreSQL expiry-only cleanup qualification",
    ),
]


def test_expired_inline_content_is_removed_once_and_live_content_is_untouched(
    retained_owner: Environment,
) -> None:
    e = retained_owner
    origins = OriginStore(e.store.store)
    expired, live = uuid4(), uuid4()
    until = datetime.now(UTC) + timedelta(seconds=1)
    origins.register_original(
        e.identity,
        expired,
        b"expired-private-value",
        classification="internal",
        delete_by=until,
        allow_minimal_control=True,
    )
    origins.register_original(
        e.identity,
        live,
        b"live-private-value",
        classification="internal",
        delete_by=datetime.now(UTC) + timedelta(minutes=5),
        allow_minimal_control=True,
    )
    time.sleep(1.1)
    with e.pools.ordinary.begin() as connection:
        candidates = list(
            connection.execute(
                text(
                    "SELECT * FROM control.retention_candidates() "
                    "WHERE kind='registered_content' AND record_key=:id"
                ),
                {"id": str(expired)},
            ).mappings()
        )
        assert len(candidates) == 1 and candidates[0]["source_known"]
        assert not candidates[0]["removal_blocked"]
        removed = list(
            connection.execute(
                text("SELECT * FROM control.cleanup_expired_payloads(64)")
            ).mappings()
        )
    assert any(
        row["kind"] == "registered_content" and row["record_key"] == str(expired) and row["removed"]
        for row in removed
    )
    assert origins.read(e.identity, live).data == b"live-private-value"
    with pytest.raises(ServiceFault, match="content_expired"):
        origins.read(e.identity, expired)
    with e.pools.ordinary.begin() as connection:
        assert RetentionLedger(e.store.store).bound(connection, expired) == until
        proof = (
            connection.execute(
                text(
                    "SELECT * FROM control.retention_removals WHERE "
                    "kind='registered_content' AND record_key=:id"
                ),
                {"id": str(expired)},
            )
            .mappings()
            .one()
        )
        assert proof["removed_at"] >= until
        again = list(
            connection.execute(
                text("SELECT * FROM control.cleanup_expired_payloads(64)")
            ).mappings()
        )
    assert not any(
        row["kind"] == "registered_content" and row["record_key"] == str(expired) for row in again
    )
    with pytest.raises(ServiceFault):
        origins.register_original(
            e.identity,
            expired,
            b"expired-private-value",
            classification="internal",
            delete_by=datetime.now(UTC) + timedelta(minutes=5),
            allow_minimal_control=True,
        )


def test_runtime_cannot_delete_directly_or_request_unbounded_cleanup(
    retained_owner: Environment,
) -> None:
    e = retained_owner
    with e.pools.ordinary.begin() as connection:
        assert (
            connection.execute(
                text("SELECT has_table_privilege(current_user,'payload.origin_contents','DELETE')")
            ).scalar_one()
            is False
        )
        assert (
            connection.execute(
                text(
                    "SELECT has_table_privilege(current_user,'control.retention_removals','INSERT')"
                )
            ).scalar_one()
            is False
        )
        assert (
            connection.execute(
                text(
                    "SELECT has_table_privilege(current_user,"
                    "'payload.quarantined_control_reasons','SELECT')"
                )
            ).scalar_one()
            is False
        )
    for size in (0, 65):
        with pytest.raises(DBAPIError):
            with e.pools.ordinary.begin() as connection:
                connection.execute(
                    text("SELECT * FROM control.cleanup_expired_payloads(:size)"), {"size": size}
                ).all()


def test_unknown_history_stays_quarantined_and_is_not_erased(retained_owner: Environment) -> None:
    e = retained_owner
    source = uuid4()
    # This synthetic legacy marker has no original expiry. The fixed maintenance
    # API must not invent a clock or interpret it as an expired raw object.
    with e.operator.begin() as connection:
        connection.execute(
            text(
                "INSERT INTO control.retention_quarantine(kind,record_key,reason) "
                "VALUES ('legacy_test',:id,'retention_unknown')"
            ),
            {"id": str(source)},
        )
    with e.pools.ordinary.begin() as connection:
        candidate = (
            connection.execute(
                text(
                    "SELECT * FROM control.retention_candidates() WHERE "
                    "kind='legacy_test' AND record_key=:id"
                ),
                {"id": str(source)},
            )
            .mappings()
            .one()
        )
        assert not candidate["source_known"] and candidate["removal_blocked"]
        rows = list(
            connection.execute(
                text("SELECT * FROM control.cleanup_expired_payloads(64)")
            ).mappings()
        )
    assert not any(row["record_key"] == str(source) for row in rows)


def test_history_cleanup_requires_original_pin_and_preserves_command_fences(
    retained_owner: Environment,
) -> None:
    e = retained_owner
    now = datetime.now(UTC)
    records = [
        (uuid4(), uuid4(), now - timedelta(seconds=1)),
        (uuid4(), uuid4(), now + timedelta(minutes=5)),
        (uuid4(), uuid4(), None),
    ]
    with e.operator.begin() as connection:
        for command, result, pin in records:
            connection.execute(
                text(
                    "INSERT INTO control.commands(principal_id,command_id,body_sha256,"
                    "result_id,recorded_at,history_delete_by) VALUES(:principal,:command,"
                    ":digest,:result,:collected,:pin)"
                ),
                {
                    "principal": e.identity.principal_id,
                    "command": command,
                    "result": result,
                    "digest": "a" * 64,
                    "collected": now - timedelta(seconds=5),
                    "pin": pin,
                },
            )
            connection.execute(
                text("INSERT INTO payload.command_results VALUES(:result,CAST(:body AS jsonb))"),
                {"result": result, "body": '{"private":"command-response"}'},
            )
        connection.execute(
            text(
                "UPDATE control.storage_usage SET payload_bytes=payload_bytes+4096 WHERE singleton"
            )
        )
    with e.pools.ordinary.begin() as connection:
        connection.execute(text("SELECT * FROM control.cleanup_expired_payloads(64)")).all()
        for index, (command, result, _) in enumerate(records):
            assert (
                connection.execute(
                    text("SELECT count(*) FROM control.commands WHERE command_id=:id"),
                    {"id": command},
                ).scalar_one()
                == 1
            )
            assert connection.execute(
                text("SELECT count(*) FROM payload.command_results WHERE result_id=:id"),
                {"id": result},
            ).scalar_one() == (0 if index == 0 else 1)
        unknown = connection.execute(
            text(
                "SELECT source_known FROM control.retention_candidates() WHERE "
                "kind='command_result' AND record_key=:key"
            ),
            {"key": str(records[2][1])},
        ).scalar_one()
        assert unknown is False


def test_expired_uncertain_stop_body_is_redacted_without_settling_claim_or_capacity(
    retained_owner: Environment,
) -> None:
    import json

    e = retained_owner
    delivery, message, request = uuid4(), uuid4(), uuid4()
    now = datetime.now(UTC)
    body = {
        "kind": "work.withdraw",
        "messageId": str(message),
        "networkId": e.settings.network_id,
        "senderAgentId": e.settings.instance_id,
        "recipientAgentId": str(uuid4()),
        "payload": {"requestId": str(request), "reason": "private cancellation explanation"},
    }
    with e.operator.begin() as connection:
        connection.execute(
            text("INSERT INTO payload.deliveries VALUES(:id,CAST(:body AS jsonb))"),
            {"id": delivery, "body": json.dumps(body)},
        )
        connection.execute(
            text(
                "INSERT INTO control.outbox(intent_id,principal_id,body_sha256,state,"
                "claim_generation,attempt_generation,collected_at,history_delete_by) "
                "VALUES(:id,:principal,:digest,'uncertain',7,9,:collected,:pin)"
            ),
            {
                "id": delivery,
                "principal": e.identity.principal_id,
                "digest": "b" * 64,
                "collected": now - timedelta(seconds=5),
                "pin": now - timedelta(seconds=1),
            },
        )
        connection.execute(
            text(
                "UPDATE control.storage_usage SET payload_bytes=payload_bytes+4096 WHERE singleton"
            )
        )
        before = connection.execute(
            text("SELECT pending,running,return_reserved FROM control.work_capacity")
        ).one()
    with e.pools.ordinary.begin() as connection:
        connection.execute(text("SELECT * FROM control.cleanup_expired_payloads(64)")).all()
        assert (
            connection.execute(
                text("SELECT body FROM payload.deliveries WHERE id=:id"), {"id": delivery}
            ).scalar_one()
            is None
        )
        assert connection.execute(
            text(
                "SELECT state,claim_generation,attempt_generation FROM control.outbox "
                "WHERE intent_id=:id"
            ),
            {"id": delivery},
        ).one() == ("uncertain", 7, 9)
        tombstone = connection.execute(
            text(
                "SELECT message_kind,message_id,target_request_id FROM "
                "control.delivery_tombstones WHERE delivery_id=:id"
            ),
            {"id": delivery},
        ).one()
        assert tombstone == ("work.withdraw", message, request)
        assert (
            connection.execute(
                text("SELECT pending,running,return_reserved FROM control.work_capacity")
            ).one()
            == before
        )
        assert (
            connection.execute(
                text(
                    "SELECT count(*) FROM control.retention_removals WHERE "
                    "kind='outbox' AND record_key=:key"
                ),
                {"key": str(delivery)},
            ).scalar_one()
            == 1
        )


def test_first_operator_class_ceiling_cannot_be_extended_by_later_policy_raise(
    retained_owner: Environment,
) -> None:
    e = retained_owner
    artifact = uuid4()
    with e.operator.begin() as connection:
        previous = connection.execute(
            text("SELECT input_seconds FROM control.retention_policy WHERE singleton")
        ).scalar_one()
        connection.execute(
            text("UPDATE control.retention_policy SET input_seconds=1 WHERE singleton")
        )
    try:
        OriginStore(e.store.store).register_original(
            e.identity,
            artifact,
            b"operator-pinned-original",
            classification="internal",
            delete_by=datetime.now(UTC) + timedelta(minutes=5),
            allow_minimal_control=True,
        )
        with e.pools.ordinary.begin() as connection:
            first = RetentionLedger(e.store.store).bound(connection, artifact)
            collected = connection.execute(
                text("SELECT collected_at FROM control.retained_contents WHERE content_id=:id"),
                {"id": artifact},
            ).scalar_one()
            assert first == collected + timedelta(seconds=1)
        with e.operator.begin() as connection:
            connection.execute(
                text("UPDATE control.retention_policy SET input_seconds=:seconds WHERE singleton"),
                {"seconds": previous},
            )
        with e.pools.ordinary.begin() as connection:
            assert RetentionLedger(e.store.store).bound(connection, artifact) == first
    finally:
        with e.operator.begin() as connection:
            connection.execute(
                text("UPDATE control.retention_policy SET input_seconds=:seconds WHERE singleton"),
                {"seconds": previous},
            )


def test_operator_decrease_then_raise_cannot_revive_existing_content(
    retained_owner: Environment,
) -> None:
    e = retained_owner
    artifact = uuid4()
    origins = OriginStore(e.store.store)
    origins.register_original(
        e.identity,
        artifact,
        b"content-cannot-be-revived",
        classification="internal",
        delete_by=datetime.now(UTC) + timedelta(minutes=5),
        allow_minimal_control=True,
    )
    with e.operator.begin() as connection:
        previous = connection.execute(
            text("SELECT input_seconds FROM control.retention_policy WHERE singleton")
        ).scalar_one()
        connection.execute(
            text("UPDATE control.retention_policy SET input_seconds=1 WHERE singleton")
        )
    try:
        time.sleep(1.1)
        with pytest.raises(ServiceFault, match="content_expired"):
            origins.read(e.identity, artifact)
        with e.operator.begin() as connection:
            pinned = connection.execute(
                text("SELECT delete_by FROM control.retained_contents WHERE content_id=:id"),
                {"id": artifact},
            ).scalar_one()
            connection.execute(
                text("UPDATE control.retention_policy SET input_seconds=:seconds WHERE singleton"),
                {"seconds": previous},
            )
        with e.pools.ordinary.begin() as connection:
            assert RetentionLedger(e.store.store).bound(connection, artifact) == pinned
        with pytest.raises(ServiceFault, match="content_expired"):
            origins.read(e.identity, artifact)
        with pytest.raises(ServiceFault):
            origins.register_original(
                e.identity,
                artifact,
                b"content-cannot-be-revived",
                classification="internal",
                delete_by=datetime.now(UTC) + timedelta(minutes=5),
                allow_minimal_control=True,
            )
    finally:
        with e.operator.begin() as connection:
            connection.execute(
                text("UPDATE control.retention_policy SET input_seconds=:seconds WHERE singleton"),
                {"seconds": previous},
            )


def test_legacy_cancellation_reason_upgrade_preserves_stopping_and_is_idempotent(
    retained_owner: Environment,
) -> None:
    """Exercise the real forward data migration, starting at its preceding schema."""
    fixture = retained_owner.fixture
    suffix = f"legacy_reason_{uuid4().hex[:12]}"
    runtime_password = fixture.directory / f"{suffix}.runtime.password"
    migrator_password = fixture.directory / f"{suffix}.migrator.password"
    write_private(runtime_password, secrets.token_urlsafe(32))
    write_private(migrator_password, secrets.token_urlsafe(32))
    runtime = fixture.operator_settings().model_copy(
        update={
            "name": f"service_{suffix}",
            "role": f"runtime_{suffix}",
            "password_file": str(runtime_password),
        }
    )
    migrator = runtime.model_copy(
        update={"role": f"migrator_{suffix}", "password_file": str(migrator_password)}
    )
    # The fixture owns this isolated PostgreSQL cluster and its teardown. Provision
    # through the same operator boundary, without migrating backwards or patching code.
    provision_database(fixture.operator_settings(), runtime, migrator)
    operator = create_pool(migrator, 1, control=False)
    legacy_task, fixed_task, requester, provider = uuid4(), uuid4(), uuid4(), uuid4()
    private_reason = "legacy peer explanation requiring private quarantine"
    first_time = "2026-11-01T12:34:56Z"
    legacy_record: dict[str, Any] = {
        "taskRef": {"agentId": str(provider), "taskId": str(legacy_task)},
        "requesterAgentId": str(requester),
        "revision": 17,
        "updatedAt": first_time,
        "lifecycle": "open",
        "progress": "recovering",
        "waitReasons": [],
        "executionObservation": {"state": "unknown", "observedAt": first_time},
        "cancellation": {
            "state": "unconfirmed",
            "childrenStopState": "unconfirmed",
            "reason": private_reason,
            "updatedAt": first_time,
        },
        "externalEffectState": "unknown",
    }
    fixed_record = copy.deepcopy(legacy_record)
    fixed_record["taskRef"]["taskId"] = str(fixed_task)
    fixed_record["cancellation"]["reason"] = "owner_cancelled"
    try:
        with operator.begin() as connection:
            connection.execute(text("CREATE SCHEMA control"))
            connection.execute(text("REVOKE ALL ON SCHEMA control FROM PUBLIC"))
            config = Config()
            config.set_main_option(
                "script_location", str(Path(database.__file__).with_name("migrations"))
            )
            config.attributes["connection"] = connection
            command.upgrade(config, "0024_retention")
            assert (
                connection.execute(
                    text("SELECT version_num FROM control.alembic_version")
                ).scalar_one()
                == "0024_retention"
            )
            for task, record in ((legacy_task, legacy_record), (fixed_task, fixed_record)):
                connection.execute(
                    text(
                        "INSERT INTO control.work_tasks(task_id,requester_id,request_id,"
                        "input_received,record) VALUES(:task,:requester,:request,false,"
                        "CAST(:record AS jsonb))"
                    ),
                    {
                        "task": task,
                        "requester": requester,
                        "request": uuid4(),
                        "record": json.dumps(record),
                    },
                )
            connection.execute(
                text(
                    "UPDATE control.work_capacity SET pending=3,running=2,return_reserved=2 "
                    "WHERE singleton"
                )
            )
            connection.execute(
                text(
                    "UPDATE control.delivery_usage SET inbox=11,outbox=13,receipt_sequence=29 "
                    "WHERE singleton"
                )
            )
            connection.execute(
                text(
                    "UPDATE control.storage_usage SET control_bytes=32768,payload_bytes=0 "
                    "WHERE singleton"
                )
            )
            before = {
                row["task_id"]: dict(row)
                for row in connection.execute(text("SELECT * FROM control.work_tasks")).mappings()
            }
            capacity = connection.execute(text("SELECT * FROM control.work_capacity")).one()
            delivery = connection.execute(text("SELECT * FROM control.delivery_usage")).one()
        migrate(migrator)
        with operator.begin() as connection:
            after = {
                row["task_id"]: dict(row)
                for row in connection.execute(text("SELECT * FROM control.work_tasks")).mappings()
            }
            expected = copy.deepcopy(before)
            expected[legacy_task]["record"]["cancellation"]["reason"] = "legacy_cancelled"
            expected[legacy_task]["record"]["revision"] += 1
            assert after == expected
            assert after[fixed_task] == before[fixed_task]
            quarantine = connection.execute(
                text(
                    "SELECT task_id,reason,original_clock,original_bound "
                    "FROM payload.quarantined_control_reasons"
                )
            ).one()
            assert quarantine == (legacy_task, private_reason, None, None)
            marker = connection.execute(
                text(
                    "SELECT kind,record_key,reason,recorded_at "
                    "FROM control.retention_quarantine "
                    "WHERE kind='cancellation_reason'"
                )
            ).one()
            assert marker[:3] == (
                "cancellation_reason",
                str(legacy_task),
                "original_expiry_unknown",
            )
            assert connection.execute(text("SELECT * FROM control.work_capacity")).one() == capacity
            assert (
                connection.execute(text("SELECT * FROM control.delivery_usage")).one() == delivery
            )
            usage = connection.execute(text("SELECT * FROM control.storage_usage")).one()
            assert usage.control_bytes > 32768 and usage.payload_bytes > 0
            assert private_reason not in json.dumps([row["record"] for row in after.values()])
        # A repeated public upgrade must neither recharge quarantine nor create a
        # new provenance clock, modify task revisions or settle any uncertainty.
        migrate(migrator)
        with operator.begin() as connection:
            assert {
                row["task_id"]: dict(row)
                for row in connection.execute(text("SELECT * FROM control.work_tasks")).mappings()
            } == after
            assert (
                connection.execute(
                    text(
                        "SELECT task_id,reason,original_clock,original_bound "
                        "FROM payload.quarantined_control_reasons"
                    )
                ).one()
                == quarantine
            )
            assert (
                connection.execute(
                    text(
                        "SELECT kind,record_key,reason,recorded_at "
                        "FROM control.retention_quarantine "
                        "WHERE kind='cancellation_reason'"
                    )
                ).one()
                == marker
            )
            assert connection.execute(text("SELECT * FROM control.storage_usage")).one() == usage
            assert connection.execute(text("SELECT * FROM control.work_capacity")).one() == capacity
            assert (
                connection.execute(text("SELECT * FROM control.delivery_usage")).one() == delivery
            )
    finally:
        operator.dispose()


def test_upgrade_removes_only_the_quarantine_of_an_input_with_a_known_or_later_clock(
    retained_owner: Environment,
) -> None:
    fixture = retained_owner.fixture
    suffix = f"waiting_input_{uuid4().hex[:12]}"
    runtime_password = fixture.directory / f"{suffix}.runtime.password"
    migrator_password = fixture.directory / f"{suffix}.migrator.password"
    write_private(runtime_password, secrets.token_urlsafe(32))
    write_private(migrator_password, secrets.token_urlsafe(32))
    runtime = fixture.operator_settings().model_copy(
        update={
            "name": f"service_{suffix}",
            "role": f"runtime_{suffix}",
            "password_file": str(runtime_password),
        }
    )
    migrator = runtime.model_copy(
        update={"role": f"migrator_{suffix}", "password_file": str(migrator_password)}
    )
    provision_database(fixture.operator_settings(), runtime, migrator)
    operator = create_pool(migrator, 1, control=False)
    known, waiting, unknown, other, absent = (uuid4() for _ in range(5))
    now = datetime.now(UTC)
    quarantine = text("SELECT kind,record_key,reason FROM control.retention_quarantine")
    try:
        with operator.begin() as connection:
            connection.execute(text("CREATE SCHEMA control"))
            connection.execute(text("REVOKE ALL ON SCHEMA control FROM PUBLIC"))
            config = Config()
            config.set_main_option(
                "script_location", str(Path(database.__file__).with_name("migrations"))
            )
            config.attributes["connection"] = connection
            command.upgrade(config, "0102_goal_markers")
            for task, received, clock in (
                (known, True, now),
                (waiting, False, None),
                (unknown, True, None),
                (other, True, now),
            ):
                connection.execute(
                    text(
                        "INSERT INTO control.work_tasks(task_id,requester_id,request_id,"
                        "input_received,input_collected_at,input_delete_by,record) "
                        "VALUES(:task,:requester,:request,:received,:clock,:clock,'{}')"
                    ),
                    {
                        "task": task,
                        "requester": uuid4(),
                        "request": uuid4(),
                        "received": received,
                        "clock": clock,
                    },
                )
            rows = {
                ("task_input", str(known), "source_evidence_missing"),
                ("task_input", str(waiting), "source_evidence_missing"),
                ("task_input", str(unknown), "source_evidence_missing"),
                ("task_input", str(absent), "source_evidence_missing"),
                ("task_input", str(other), "original_expiry_unknown"),
                ("worker_results", str(known), "source_evidence_missing"),
            }
            for kind, key, reason in rows:
                connection.execute(
                    text(
                        "INSERT INTO control.retention_quarantine(kind,record_key,reason) "
                        "VALUES(:kind,:key,:reason)"
                    ),
                    {"kind": kind, "key": key, "reason": reason},
                )
            usage = connection.execute(text("SELECT * FROM control.storage_usage")).one()
        migrate(migrator)
        with operator.begin() as connection:
            assert {tuple(row) for row in connection.execute(quarantine)} == rows - {
                ("task_input", str(known), "source_evidence_missing"),
                ("task_input", str(waiting), "source_evidence_missing"),
            }
            assert connection.execute(text("SELECT * FROM control.storage_usage")).one() == usage
    finally:
        operator.dispose()
