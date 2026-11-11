"""Exercise fixed expiry-only SQL cleanup without deleting control authority."""

from __future__ import annotations

import os
import platform
import time
from datetime import UTC, datetime, timedelta
from uuid import uuid4

import pytest
from sqlalchemy import text
from sqlalchemy.exc import DBAPIError

from mycelial.services.origins import OriginStore
from mycelial.services.retention_ledger import RetentionLedger
from mycelial.services.settings import ServiceFault
from tests.integration.test_policy_postgres import Environment, environment
from tests.integration.test_retention_postgres import retained_owner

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
