"""Qualify explicit owner-definition retention through real policy-store operations."""

from __future__ import annotations

import os
import platform
import time
from datetime import UTC, datetime, timedelta
from uuid import uuid4

import pytest
import rfc8785
from sqlalchemy import text

from mycelial.policy import definition_reference
from mycelial.services.delivery import DeliveryStore
from mycelial.services.operator import configure_retention, register_event_source
from mycelial.services.origins import OriginStore
from mycelial.services.pagination import PageQuery
from mycelial.services.policy import PolicyStore
from mycelial.services.retention import RetentionStore
from mycelial.services.settings import ServiceFault
from mycelial.services.store import ControlStore, charge
from mycelial.services.wire import PageRequest
from tests.integration.test_delivery_postgres import delivery_fixture, event, prepare
from tests.integration.test_policy_postgres import Environment, environment, policy
from tools.service_fixture import ServiceFixture

__all__ = ["delivery_fixture", "environment"]
pytestmark = [
    pytest.mark.acceptance("A19", "A71", "A76", "A77"),
    pytest.mark.skipif(
        os.environ.get("MYCELIAL_CONFIGURATION_INTEGRATION") != "1" or platform.system() != "Linux",
        reason="requires explicit real PostgreSQL owner-definition retention qualification",
    ),
]


def test_registered_policy_expires_at_original_operator_configuration_bound(
    environment: Environment,
) -> None:
    e = environment
    # model_copy lets this behavior test run against the previous package: its
    # operator/store currently ignore this explicit period, so the read stays live.
    settings = e.settings.model_copy(update={"configuration_retention_seconds": 1})
    store = PolicyStore(ControlStore(e.pools, settings))
    body = policy(e)
    reference = definition_reference(body)
    with e.operator.begin() as connection:
        configure_retention(connection, settings)
    try:
        store.register(
            e.identity,
            rfc8785.dumps({"commandId": str(uuid4()), "kind": "policy", "body": body}),
        )
        assert store.read(e.identity, reference)["body"] == body
        time.sleep(1.1)
        with pytest.raises(ServiceFault, match="configuration_expired"):
            store.read(e.identity, reference)
    finally:
        with e.operator.begin() as connection:
            configure_retention(connection, e.settings)


def test_expired_registration_retry_cannot_refresh_or_rehydrate_a_missing_body(
    environment: Environment,
) -> None:
    e = environment
    short = e.settings.model_copy(update={"configuration_retention_seconds": 1})
    store = PolicyStore(ControlStore(e.pools, short))
    body = policy(e)
    reference = definition_reference(body)
    with e.operator.begin() as connection:
        configure_retention(connection, short)
    try:
        store.register(
            e.identity,
            rfc8785.dumps({"commandId": str(uuid4()), "kind": "policy", "body": body}),
        )
        with e.operator.begin() as connection:
            original = connection.execute(
                text(
                    "SELECT r.* FROM control.configuration_retention r JOIN "
                    "control.definitions d USING(body_id) WHERE d.name=:name AND "
                    "d.version=:version AND d.sha256=:sha256"
                ),
                reference,
            ).one()
        time.sleep(1.1)
        with pytest.raises(ServiceFault, match="configuration_expired"):
            store.register(
                e.identity,
                rfc8785.dumps({"commandId": str(uuid4()), "kind": "policy", "body": body}),
            )
        # Simulate a restore that retained the safe identity/clock but excluded
        # private configuration. A registration retry is not restore authority.
        with e.operator.begin() as connection:
            connection.execute(
                text("DELETE FROM payload.definition_bodies WHERE body_id=:body"),
                {"body": original.body_id},
            )
            configure_retention(connection, e.settings)
        restored = PolicyStore(ControlStore(e.pools, e.settings))
        with pytest.raises(ServiceFault, match="configuration_expired"):
            restored.register(
                e.identity,
                rfc8785.dumps({"commandId": str(uuid4()), "kind": "policy", "body": body}),
            )
        with pytest.raises(ServiceFault, match="configuration_expired"):
            restored.read(e.identity, reference)
        with e.operator.begin() as connection:
            assert (
                connection.execute(
                    text("SELECT * FROM control.configuration_retention WHERE body_id=:body"),
                    {"body": original.body_id},
                ).one()
                == original
            )
            assert (
                connection.execute(
                    text("SELECT count(*) FROM payload.definition_bodies WHERE body_id=:body"),
                    {"body": original.body_id},
                ).scalar_one()
                == 0
            )
    finally:
        with e.operator.begin() as connection:
            configure_retention(connection, e.settings)


def test_reconfigured_period_after_unconfigured_interval_cannot_revive_a_policy(
    environment: Environment,
) -> None:
    e = environment
    store = PolicyStore(ControlStore(e.pools, e.settings))
    body = policy(e)
    reference = definition_reference(body)
    absent = e.settings.model_copy(update={"configuration_retention_seconds": None})
    short = e.settings.model_copy(update={"configuration_retention_seconds": 1})
    with e.operator.begin() as connection:
        configure_retention(connection, e.settings)
    store.register(
        e.identity,
        rfc8785.dumps({"commandId": str(uuid4()), "kind": "policy", "body": body}),
    )
    assert store.read(e.identity, reference)["body"] == body
    try:
        with e.operator.begin() as connection:
            configure_retention(connection, absent)
        with pytest.raises(ServiceFault, match="configuration_retention_unconfigured"):
            store.read(e.identity, reference)
        with e.operator.begin() as connection:
            configure_retention(connection, short)
        time.sleep(1.1)
        with pytest.raises(ServiceFault, match="configuration_expired"):
            store.read(e.identity, reference)
        with e.operator.begin() as connection:
            configure_retention(connection, e.settings)
        with pytest.raises(ServiceFault, match="configuration_expired"):
            store.read(e.identity, reference)
    finally:
        with e.operator.begin() as connection:
            configure_retention(connection, e.settings)


def test_local_shortening_requires_operator_sync_and_cannot_later_revive_content(
    environment: Environment,
) -> None:
    e = environment
    configured = PolicyStore(ControlStore(e.pools, e.settings))
    short = e.settings.model_copy(update={"configuration_retention_seconds": 1})
    unsynchronized = PolicyStore(ControlStore(e.pools, short))
    body = policy(e)
    reference = definition_reference(body)
    with e.operator.begin() as connection:
        configure_retention(connection, e.settings)
    configured.register(
        e.identity,
        rfc8785.dumps({"commandId": str(uuid4()), "kind": "policy", "body": body}),
    )
    try:
        with pytest.raises(ServiceFault, match="configuration_policy_sync_required") as read:
            unsynchronized.read(e.identity, reference)
        assert read.value.status == 503
        with pytest.raises(
            ServiceFault, match="configuration_policy_sync_required"
        ) as registration:
            unsynchronized.register(
                e.identity,
                rfc8785.dumps({"commandId": str(uuid4()), "kind": "policy", "body": policy(e)}),
            )
        assert registration.value.status == 503
        with e.operator.begin() as connection:
            configure_retention(connection, short)
        time.sleep(1.1)
        with pytest.raises(ServiceFault, match="configuration_expired"):
            unsynchronized.read(e.identity, reference)
        with e.operator.begin() as connection:
            configure_retention(connection, e.settings)
        with pytest.raises(ServiceFault, match="configuration_expired"):
            configured.read(e.identity, reference)
    finally:
        with e.operator.begin() as connection:
            configure_retention(connection, e.settings)


def test_expired_configuration_cleanup_removes_only_body_and_preserves_authority_markers(
    environment: Environment,
) -> None:
    e = environment
    short = e.settings.model_copy(update={"configuration_retention_seconds": 1})
    store = PolicyStore(ControlStore(e.pools, short))
    body = policy(e)
    reference = definition_reference(body)
    with e.operator.begin() as connection:
        configure_retention(connection, short)
    try:
        store.register(
            e.identity,
            rfc8785.dumps({"commandId": str(uuid4()), "kind": "policy", "body": body}),
        )
        with e.operator.begin() as connection:
            revision = (
                connection.execute(
                    text("SELECT revision FROM control.activation_slots WHERE slot='policy'")
                ).scalar_one_or_none()
                or 0
            )
        activation = store.change(
            e.identity,
            rfc8785.dumps(
                {
                    "commandId": str(uuid4()),
                    "expectedRevision": revision,
                    "kind": "policy",
                    "definitionRef": reference,
                    "command": "activate",
                }
            ),
        )
        with e.operator.begin() as connection:
            retained = connection.execute(
                text(
                    "SELECT r.* FROM control.configuration_retention r JOIN "
                    "control.definitions d USING(body_id) WHERE d.name=:name AND "
                    "d.version=:version AND d.sha256=:sha256"
                ),
                reference,
            ).one()
            definition = connection.execute(
                text("SELECT * FROM control.definitions WHERE body_id=:body"),
                {"body": retained.body_id},
            ).one()
            slot = connection.execute(
                text("SELECT * FROM control.activation_slots WHERE slot='policy'")
            ).one()
        time.sleep(1.1)
        with e.pools.ordinary.begin() as connection:
            removed = list(
                connection.execute(
                    text("SELECT * FROM control.cleanup_expired_configurations(64)")
                ).mappings()
            )
            assert any(
                row["kind"] == "configuration_body"
                and row["record_key"] == str(retained.body_id)
                and row["removed"]
                for row in removed
            )
            assert (
                connection.execute(
                    text("SELECT count(*) FROM payload.definition_bodies WHERE body_id=:body"),
                    {"body": retained.body_id},
                ).scalar_one()
                == 0
            )
            assert (
                connection.execute(
                    text("SELECT * FROM control.configuration_retention WHERE body_id=:body"),
                    {"body": retained.body_id},
                ).one()
                == retained
            )
            assert (
                connection.execute(
                    text("SELECT * FROM control.definitions WHERE body_id=:body"),
                    {"body": retained.body_id},
                ).one()
                == definition
            )
            assert (
                connection.execute(
                    text("SELECT * FROM control.activation_slots WHERE slot='policy'")
                ).one()
                == slot
            )
            assert (
                connection.execute(
                    text(
                        "SELECT record FROM control.definition_activations WHERE activation_id=:id"
                    ),
                    {"id": activation["activationId"]},
                ).scalar_one()
                == activation
            )
            proof = connection.execute(
                text(
                    "SELECT * FROM control.retention_removals WHERE kind='configuration_body' "
                    "AND record_key=:key"
                ),
                {"key": str(retained.body_id)},
            ).one()
            assert proof.delete_by == min(retained.original_delete_by, retained.effective_delete_by)
            assert proof.payload_bytes_reclaimed > 0
            repeated = list(
                connection.execute(
                    text("SELECT * FROM control.cleanup_expired_configurations(64)")
                ).mappings()
            )
            assert not any(row["record_key"] == str(retained.body_id) for row in repeated)
            assert (
                connection.execute(
                    text(
                        "SELECT * FROM control.retention_removals WHERE kind='configuration_body' "
                        "AND record_key=:key"
                    ),
                    {"key": str(retained.body_id)},
                ).one()
                == proof
            )
        with pytest.raises(ServiceFault, match="configuration_expired"):
            store.read(e.identity, reference)
        with pytest.raises(ServiceFault, match="configuration_expired"):
            store.register(
                e.identity,
                rfc8785.dumps({"commandId": str(uuid4()), "kind": "policy", "body": body}),
            )
    finally:
        with e.operator.begin() as connection:
            configure_retention(connection, e.settings)


def test_owner_configuration_preview_and_maintenance_share_one_bounded_cleanup_budget(
    environment: Environment,
) -> None:
    e = environment
    short = e.settings.model_copy(update={"configuration_retention_seconds": 1})
    control = ControlStore(e.pools, short)
    definitions, retention = PolicyStore(control), RetentionStore(control)
    prefix, artifact = f"configuration-batch-{uuid4().hex}-", uuid4()
    first = policy(e, name=prefix + "000")
    with e.operator.begin() as connection:
        configure_retention(connection, short)
        connection.execute(
            text(
                "UPDATE control.principals SET scopes=scopes||"
                "ARRAY['owner:artifact:manage','owner:event:publish']::text[] "
                "WHERE principal_id=:id"
            ),
            {"id": e.identity.principal_id},
        )
    try:
        definitions.register(
            e.identity,
            rfc8785.dumps({"commandId": str(uuid4()), "kind": "policy", "body": first}),
        )
        with e.operator.begin() as connection:
            revision = (
                connection.execute(
                    text("SELECT revision FROM control.activation_slots WHERE slot='policy'")
                ).scalar_one_or_none()
                or 0
            )
        definitions.change(
            e.identity,
            rfc8785.dumps(
                {
                    "commandId": str(uuid4()),
                    "expectedRevision": revision,
                    "kind": "policy",
                    "definitionRef": definition_reference(first),
                    "command": "activate",
                }
            ),
        )
        OriginStore(control).register_original(
            e.identity,
            artifact,
            b"ordinary-expired-content",
            classification="internal",
            delete_by=datetime.now(UTC) + timedelta(seconds=1),
            allow_minimal_control=True,
        )
        for index in range(1, 65):
            definitions.register(
                e.identity,
                rfc8785.dumps(
                    {
                        "commandId": str(uuid4()),
                        "kind": "policy",
                        "body": policy(e, name=prefix + f"{index:03}"),
                    }
                ),
            )
        source = prefix + "signal"
        signal_schema = {"enum": [1, 2]}
        register_event_source(
            e.operator, e.identity.principal_id, source, "changed", "1", signal_schema
        )
        with e.operator.begin() as connection:
            source_metadata = connection.execute(
                text(
                    "SELECT * FROM control.event_source_retention WHERE "
                    "principal_id=:principal AND source_id=:source"
                ),
                {"principal": e.identity.principal_id, "source": source},
            ).one()
            source_identity = connection.execute(
                text(
                    "SELECT principal_id,source_id,type_name,type_version "
                    "FROM control.event_sources "
                    "WHERE principal_id=:principal AND source_id=:source"
                ),
                {"principal": e.identity.principal_id, "source": source},
            ).one()
            bodies = {
                str(body)
                for body in connection.execute(
                    text("SELECT body_id FROM control.definitions WHERE name LIKE :prefix"),
                    {"prefix": prefix + "%"},
                ).scalars()
            }
        with e.pools.ordinary.begin() as connection:
            assert (
                connection.execute(
                    text(
                        "SELECT has_table_privilege(current_user,"
                        "'payload.capability_bodies','SELECT')"
                    )
                ).scalar_one()
                is False
            )
            assert (
                connection.execute(
                    text(
                        "SELECT has_function_privilege(current_user,"
                        "'control.cleanup_expired_network_configurations(integer)','EXECUTE')"
                    )
                ).scalar_one()
                is False
            )
            assert connection.execute(
                text(
                    "SELECT has_table_privilege(current_user,"
                    "'control.network_configuration_retention','SELECT,INSERT'),"
                    "has_column_privilege(current_user,'control.network_configuration_retention',"
                    "'effective_delete_by','UPDATE'),has_table_privilege(current_user,"
                    "'control.network_configuration_commands','SELECT,INSERT')"
                )
            ).one() == (False, False, False)
        assert len(bodies) == 65
        time.sleep(1.1)
        observed: set[str] = set()
        event_observed: set[str] = set()
        cursor = None
        for _ in range(8):
            page = retention.preview(e.identity, PageQuery(PageRequest(64, cursor)))
            observed.update(
                item["recordKey"] for item in page["items"] if item["kind"] == "configuration_body"
            )
            event_observed.update(
                item["recordKey"] for item in page["items"] if item["kind"] == "event_configuration"
            )
            assert all(
                set(item) == {"kind", "recordKey", "deleteBy", "sourceKnown", "removalBlocked"}
                for item in page["items"]
            )
            cursor = page.get("nextCursor")
            if cursor is None:
                break
        else:
            pytest.fail("configuration owner preview did not finish bounded pagination")
        assert bodies <= observed
        assert str(source_metadata.body_id) in event_observed
        before = retention.status(e.identity)
        with e.operator.begin() as connection:
            proofs_before = connection.execute(
                text("SELECT count(*) FROM control.retention_removals")
            ).scalar_one()
        retention.poll()
        status = retention.status(e.identity)
        with e.operator.begin() as connection:
            proofs_after = connection.execute(
                text("SELECT count(*) FROM control.retention_removals")
            ).scalar_one()
        assert 0 < proofs_after - proofs_before <= 64
        assert status["cleaned"] - before["cleaned"] == proofs_after - proofs_before
        assert status["state"] == "cleanup_pending"
        for _ in range(3):
            retention.poll()
        with e.operator.begin() as connection:
            removed = {
                row[0]
                for row in connection.execute(
                    text(
                        "SELECT record_key FROM control.retention_removals "
                        "WHERE kind='configuration_body'"
                    )
                )
            }
            assert bodies <= removed
            assert (
                connection.execute(
                    text(
                        "SELECT count(*) FROM payload.definition_bodies b JOIN "
                        "control.definitions d USING(body_id) WHERE d.name LIKE :prefix"
                    ),
                    {"prefix": prefix + "%"},
                ).scalar_one()
                == 0
            )
            assert connection.execute(
                text(
                    "SELECT principal_id,source_id,type_name,type_version,payload_schema "
                    "FROM control.event_sources WHERE principal_id=:principal AND source_id=:source"
                ),
                {"principal": e.identity.principal_id, "source": source},
            ).one() == (*source_identity, None)
            assert (
                connection.execute(
                    text("SELECT * FROM control.event_source_retention WHERE body_id=:id"),
                    {"id": source_metadata.body_id},
                ).one()
                == source_metadata
            )
            event_proof = connection.execute(
                text(
                    "SELECT * FROM control.retention_removals WHERE kind='event_configuration' "
                    "AND record_key=:key"
                ),
                {"key": str(source_metadata.body_id)},
            ).one()
            assert event_proof.payload_bytes_reclaimed == 0
            assert event_proof.delete_by == min(
                source_metadata.original_delete_by, source_metadata.effective_delete_by
            )
        with pytest.raises(ServiceFault, match="configuration_expired"):
            DeliveryStore(control).receive_event(
                e.identity, event("after-cleanup", 1, source=source)
            )
        with pytest.raises(ServiceFault, match="configuration_expired"):
            register_event_source(
                e.operator, e.identity.principal_id, source, "changed", "1", signal_schema
            )
        retention.poll()
        with e.operator.begin() as connection:
            assert (
                connection.execute(
                    text(
                        "SELECT * FROM control.retention_removals WHERE kind='event_configuration' "
                        "AND record_key=:key"
                    ),
                    {"key": str(source_metadata.body_id)},
                ).one()
                == event_proof
            )
        reports = retention.page(e.identity, PageQuery(PageRequest(100)))["items"]
        configuration_ids = bodies | {str(source_metadata.body_id)}
        assert all(
            report["artifactRef"]["artifactId"] not in configuration_ids for report in reports
        )
        assert any(
            report["artifactRef"]["artifactId"] == str(artifact)
            and report["localContent"] == "deleted"
            for report in reports
        )
        assert retention.status(e.identity)["state"] == "healthy"
    finally:
        with e.operator.begin() as connection:
            configure_retention(connection, e.settings)


def test_event_source_configuration_expires_before_schema_use_and_cannot_be_refreshed(
    delivery_fixture: ServiceFixture,
) -> None:
    delivery, identity, pools, operator = prepare(
        delivery_fixture, f"configuration_signals_{uuid4().hex[:12]}"
    )
    settings = delivery.store.settings
    short = settings.model_copy(update={"configuration_retention_seconds": 1})
    source, schema = "bounded-source", {"enum": [1, 2]}
    try:
        with operator.begin() as connection:
            configure_retention(connection, short)
        register_event_source(operator, identity.principal_id, source, "changed", "1", schema)
        time.sleep(1.1)
        # This value fails the finite schema. Expired configuration must be denied
        # first, instead of using its retained private literals to validate it.
        with pytest.raises(ServiceFault, match="configuration_expired"):
            delivery.receive_event(identity, event("expired-invalid", 3, source=source))
        with pytest.raises(ServiceFault, match="configuration_expired"):
            delivery.receive_event(identity, event("expired-valid", 1, source=source))
        with pytest.raises(ServiceFault, match="configuration_expired"):
            register_event_source(operator, identity.principal_id, source, "changed", "1", schema)
        with operator.begin() as connection:
            configure_retention(connection, settings)
        with pytest.raises(ServiceFault, match="configuration_expired"):
            register_event_source(operator, identity.principal_id, source, "changed", "1", schema)
        with pytest.raises(ServiceFault, match="configuration_expired"):
            delivery.receive_event(identity, event("after-period-raise", 2, source=source))
        with operator.begin() as connection:
            assert (
                connection.execute(
                    text(
                        "SELECT count(*) FROM control.inbox WHERE principal_id=:principal "
                        "AND channel='event' AND source_id=:source"
                    ),
                    {"principal": identity.principal_id, "source": source},
                ).scalar_one()
                == 0
            )
    finally:
        pools.close()
        operator.dispose()


def test_unconfigured_policy_does_not_postpone_known_definition_cleanup(
    environment: Environment,
) -> None:
    e = environment
    short = e.settings.model_copy(update={"configuration_retention_seconds": 1})
    absent = e.settings.model_copy(update={"configuration_retention_seconds": None})
    store = PolicyStore(ControlStore(e.pools, short))
    body = policy(e)
    reference = definition_reference(body)
    legacy_id = uuid4()
    legacy_body = policy(e)
    legacy_reference = definition_reference(legacy_body)
    legacy_registration = rfc8785.dumps(
        {"commandId": str(uuid4()), "kind": "policy", "body": legacy_body}
    )
    with e.operator.begin() as connection:
        configure_retention(connection, short)
    try:
        store.register(
            e.identity,
            rfc8785.dumps({"commandId": str(uuid4()), "kind": "policy", "body": body}),
        )
        with e.operator.begin() as connection:
            original = connection.execute(
                text(
                    "SELECT r.* FROM control.configuration_retention r JOIN "
                    "control.definitions d USING(body_id) WHERE d.name=:name AND "
                    "d.version=:version AND d.sha256=:sha256"
                ),
                reference,
            ).one()
            # This operator-controlled legacy-style fixture has an identity and
            # raw body, but no trustworthy original clock or bound to infer.
            charge(connection, 2048, len(legacy_registration))
            connection.execute(
                text(
                    "INSERT INTO control.definitions(name,version,sha256,kind,body_id) "
                    "VALUES(:name,:version,:sha256,'policy',:id)"
                ),
                {**legacy_reference, "id": legacy_id},
            )
            connection.execute(
                text("INSERT INTO payload.definition_bodies VALUES(:id,CAST(:body AS jsonb))"),
                {"id": legacy_id, "body": legacy_registration.decode()},
            )
            configure_retention(connection, absent)
        unconfigured = PolicyStore(ControlStore(e.pools, absent))
        time.sleep(1.1)
        with pytest.raises(ServiceFault, match="configuration_retention_unconfigured"):
            unconfigured.read(e.identity, reference)
        retention = RetentionStore(unconfigured.store)
        retention.poll()
        with e.operator.begin() as connection:
            assert (
                connection.execute(
                    text("SELECT count(*) FROM payload.definition_bodies WHERE body_id=:id"),
                    {"id": original.body_id},
                ).scalar_one()
                == 0
            )
            assert (
                connection.execute(
                    text("SELECT * FROM control.configuration_retention WHERE body_id=:id"),
                    {"id": original.body_id},
                ).one()
                == original
            )
            proof = connection.execute(
                text(
                    "SELECT delete_by,payload_bytes_reclaimed FROM control.retention_removals "
                    "WHERE kind='configuration_body' AND record_key=:key"
                ),
                {"key": str(original.body_id)},
            ).one()
            assert proof.delete_by == min(original.original_delete_by, original.effective_delete_by)
            assert proof.payload_bytes_reclaimed > 0
            assert (
                connection.execute(
                    text("SELECT registration FROM payload.definition_bodies WHERE body_id=:id"),
                    {"id": legacy_id},
                ).scalar_one()["body"]
                == legacy_body
            )
            assert (
                connection.execute(
                    text("SELECT count(*) FROM control.configuration_retention WHERE body_id=:id"),
                    {"id": legacy_id},
                ).scalar_one()
                == 0
            )
            assert (
                connection.execute(
                    text(
                        "SELECT count(*) FROM control.retention_quarantine WHERE "
                        "kind='configuration_body' AND record_key=:key"
                    ),
                    {"key": str(legacy_id)},
                ).scalar_one()
                == 1
            )
            assert (
                connection.execute(
                    text(
                        "SELECT count(*) FROM control.retention_removals WHERE "
                        "kind='configuration_body' AND record_key=:key"
                    ),
                    {"key": str(legacy_id)},
                ).scalar_one()
                == 0
            )
            assert (
                connection.execute(
                    text("SELECT count(*) FROM backup.configuration_bodies WHERE body_id=:id"),
                    {"id": original.body_id},
                ).scalar_one()
                == 0
            )
        with pytest.raises(ServiceFault, match="configuration_retention_unconfigured"):
            unconfigured.register(
                e.identity,
                rfc8785.dumps({"commandId": str(uuid4()), "kind": "policy", "body": body}),
            )
    finally:
        with e.operator.begin() as connection:
            configure_retention(connection, e.settings)


def test_unconfigured_policy_does_not_postpone_known_event_schema_cleanup(
    delivery_fixture: ServiceFixture,
) -> None:
    delivery, identity, pools, operator = prepare(
        delivery_fixture, f"unset_signal_{uuid4().hex[:12]}"
    )
    settings = delivery.store.settings
    short = settings.model_copy(update={"configuration_retention_seconds": 1})
    absent = settings.model_copy(update={"configuration_retention_seconds": None})
    source, legacy = "known-unset-source", "unknown-legacy-source"
    signal_schema = {"enum": [1, 2]}
    parameters = {"principal": identity.principal_id, "source": source}
    try:
        with operator.begin() as connection:
            configure_retention(connection, short)
        register_event_source(
            operator, identity.principal_id, source, "changed", "1", signal_schema
        )
        with operator.begin() as connection:
            original = connection.execute(
                text(
                    "SELECT * FROM control.event_source_retention "
                    "WHERE principal_id=:principal AND source_id=:source"
                ),
                parameters,
            ).one()
            assert (
                connection.execute(
                    text("SELECT count(*) FROM backup.event_source_bodies WHERE body_id=:id"),
                    {"id": original.body_id},
                ).scalar_one()
                == 1
            )
            # Legacy-style raw configuration deliberately has no metadata/clock.
            charge(connection, 2048, 0)
            connection.execute(
                text(
                    "INSERT INTO control.event_sources VALUES(:principal,:source,'changed','1',"
                    "CAST(:schema AS jsonb))"
                ),
                {
                    "principal": identity.principal_id,
                    "source": legacy,
                    "schema": rfc8785.dumps(signal_schema).decode(),
                },
            )
            configure_retention(connection, absent)
            assert (
                connection.execute(
                    text("SELECT count(*) FROM backup.event_source_bodies WHERE body_id=:id"),
                    {"id": original.body_id},
                ).scalar_one()
                == 0
            )
        unconfigured = DeliveryStore(ControlStore(pools, absent))
        time.sleep(1.1)
        with pytest.raises(ServiceFault, match="configuration_retention_unconfigured"):
            unconfigured.receive_event(identity, event("unset-read", 1, source=source))
        with pytest.raises(ServiceFault, match="configuration_retention_unconfigured"):
            register_event_source(
                operator, identity.principal_id, source, "changed", "1", signal_schema
            )
        with pytest.raises(ServiceFault, match="configuration_retention_unconfigured"):
            register_event_source(
                operator, identity.principal_id, source + "-new", "changed", "1", signal_schema
            )
        RetentionStore(unconfigured.store).poll()
        with operator.begin() as connection:
            assert (
                connection.execute(
                    text(
                        "SELECT count(*) FROM control.event_sources "
                        "WHERE principal_id=:principal AND source_id=:source"
                    ),
                    {"principal": identity.principal_id, "source": source + "-new"},
                ).scalar_one()
                == 0
            )
            assert (
                connection.execute(
                    text(
                        "SELECT payload_schema FROM control.event_sources "
                        "WHERE principal_id=:principal AND source_id=:source"
                    ),
                    parameters,
                ).scalar_one()
                is None
            )
            assert (
                connection.execute(
                    text("SELECT * FROM control.event_source_retention WHERE body_id=:id"),
                    {"id": original.body_id},
                ).one()
                == original
            )
            proof = connection.execute(
                text(
                    "SELECT delete_by,payload_bytes_reclaimed FROM control.retention_removals "
                    "WHERE kind='event_configuration' AND record_key=:key"
                ),
                {"key": str(original.body_id)},
            ).one()
            assert proof.delete_by == min(original.original_delete_by, original.effective_delete_by)
            assert proof.payload_bytes_reclaimed == 0
            assert (
                connection.execute(
                    text(
                        "SELECT payload_schema FROM control.event_sources "
                        "WHERE principal_id=:principal AND source_id=:source"
                    ),
                    {"principal": identity.principal_id, "source": legacy},
                ).scalar_one()
                == signal_schema
            )
            assert (
                connection.execute(
                    text(
                        "SELECT count(*) FROM control.event_source_retention "
                        "WHERE principal_id=:principal AND source_id=:source"
                    ),
                    {"principal": identity.principal_id, "source": legacy},
                ).scalar_one()
                == 0
            )
            assert (
                connection.execute(
                    text(
                        "SELECT count(*) FROM control.retention_quarantine "
                        "WHERE kind='event_configuration' AND record_key LIKE 'unbound:%'"
                    )
                ).scalar_one()
                >= 1
            )
        RetentionStore(unconfigured.store).poll()
        with operator.begin() as connection:
            assert (
                connection.execute(
                    text(
                        "SELECT delete_by,payload_bytes_reclaimed FROM control.retention_removals "
                        "WHERE kind='event_configuration' AND record_key=:key"
                    ),
                    {"key": str(original.body_id)},
                ).one()
                == proof
            )
    finally:
        pools.close()
        operator.dispose()
