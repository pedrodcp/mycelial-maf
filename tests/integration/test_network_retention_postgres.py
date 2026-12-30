"""Qualify network cleanup identity, bounded batches and preserved source clocks."""

from __future__ import annotations

import hashlib
import json
import os
import platform
import secrets
import time
from datetime import timedelta
from pathlib import Path
from typing import Any
from uuid import UUID, uuid4

import pytest
import rfc8785
from alembic import command
from alembic.config import Config
from sqlalchemy import text

from mycelial.capabilities import CapabilityDefinition
from mycelial.identity.models import AuthenticatedIdentity
from mycelial.services import database
from mycelial.services.database import DatabasePools, create_pool, migrate
from mycelial.services.network import NetworkStore
from mycelial.services.operator import configure_retention, grant_runtime, provision_database
from mycelial.services.retention import RetentionStore
from mycelial.services.settings import ServiceFault
from mycelial.services.store import ControlStore, charge, charge_publisher
from tools.identity_fixture import CLIENT_ID, SUBJECT, write_private
from tools.network_fixture import ADMIN_ID, AGENT_SCOPES, NETWORK_SERVICE_ID, NetworkFixture

pytestmark = [
    pytest.mark.acceptance("A71", "A76", "A77", "A82"),
    pytest.mark.skipif(
        os.environ.get("MYCELIAL_NETWORK_RETENTION_INTEGRATION") != "1"
        or platform.system() != "Linux",
        reason="requires explicit installed network PostgreSQL retention qualification",
    ),
]


def test_network_maintenance_preserves_copy_clocks_and_shares_one_cleanup_budget() -> None:
    """Seed fresh synthetic copies; actual source authentication is qualified separately."""
    fixture = NetworkFixture.start()
    assert isinstance(fixture, NetworkFixture)
    pools = operator = None
    try:
        settings = fixture.provision_network().model_copy(
            update={"configuration_retention_seconds": 60, "history_retention_seconds": 60}
        )
        operator = create_pool(
            fixture.operator_settings().model_copy(update={"name": settings.database.name}),
            1,
            control=False,
        )
        with operator.begin() as connection:
            configure_retention(connection, settings)
        pools = DatabasePools(settings.database, "network")
        control = ControlStore(pools, settings)
        network = NetworkStore(control)
        publisher = AuthenticatedIdentity(
            UUID(fixture.agent_principal_id), UUID(settings.network_id), "harness", "fresh"
        )
        administrator = AuthenticatedIdentity(
            UUID(ADMIN_ID), UUID(settings.network_id), "harness", "fresh"
        )
        network.enroll(
            publisher,
            rfc8785.dumps(
                {
                    "commandId": str(uuid4()),
                    "networkId": settings.network_id,
                    "agentId": fixture.agent_id,
                    "principalId": fixture.agent_principal_id,
                    "apiBaseUri": "https://synthetic.example.test/",
                }
            ),
        )
        network.manage(
            administrator,
            rfc8785.dumps(
                {
                    "commandId": str(uuid4()),
                    "agentId": fixture.agent_id,
                    "expectedRevision": 1,
                    "state": "approved",
                    "reasonCode": "synthetic_retention_fixture",
                }
            ),
        )
        template: dict[str, Any] = {
            "providerAgentId": fixture.agent_id,
            "name": "network-retention-template",
            "version": "1",
            "description": "Synthetic fixture configuration",
            # Wire publication time is intentionally unrelated to the actual
            # server collection clock; it supplies no retention provenance.
            "lastUpdatedAt": "2026-11-01T00:00:00Z",
            "decisionMetadataSchema": False,
            "inputSchema": False,
            "outputSchema": False,
            "supportedConstraints": False,
            "retrySafety": {"mode": "no_automatic_repeat"},
        }
        CapabilityDefinition.from_body(rfc8785.dumps(template))
        prefix = "network-retention-" + uuid4().hex
        known: dict[UUID, int] = {}
        unknown_name = prefix + "-unknown"
        with operator.begin() as connection:
            connection.execute(text("SELECT singleton FROM control.storage_usage FOR UPDATE"))
            first = connection.execute(text("SELECT clock_timestamp()")).scalar_one()
            for index in range(66):
                name = prefix + f"-{index:03}" if index < 65 else unknown_name
                # Only the bounded name changes on the validated closed template.
                body = rfc8785.dumps({**template, "name": name})
                digest = hashlib.sha256(body).hexdigest()
                identifier = uuid4()
                parameters = {
                    "agent": UUID(fixture.agent_id),
                    "name": name,
                    "sha": digest,
                    "body": body.decode(),
                    "size": len(body),
                }
                charge(connection, 4096, len(body))
                charge_publisher(connection, publisher.principal_id, 4096, len(body))
                connection.execute(
                    text("INSERT INTO control.capabilities VALUES(:agent,:name,'1',:sha,1024)"),
                    parameters,
                )
                connection.execute(
                    text(
                        "INSERT INTO payload.capability_bodies "
                        "VALUES(:agent,:name,'1',:sha,CAST(:body AS jsonb),:size)"
                    ),
                    parameters,
                )
                if index < 65:
                    # This new row is bound in its creation transaction, using a
                    # controlled source clock and the actual receiver DB clock.
                    connection.execute(
                        text(
                            "INSERT INTO control.network_configuration_retention(body_id,agent_id,"
                            "name,version,sha256,source_owner_id,recipient_principal_id,"
                            "publisher_principal_id,source_collected_at,source_original_delete_by,collected_at,"
                            "original_delete_by,effective_delete_by) VALUES(:id,:agent,:name,'1',"
                            ":sha,:owner,:recipient,:publisher,:first,:source_until,clock_timestamp(),"
                            ":source_until,:source_until)"
                        ),
                        {
                            **parameters,
                            "id": identifier,
                            "owner": UUID(fixture.owner_id),
                            "recipient": UUID(NETWORK_SERVICE_ID),
                            "publisher": publisher.principal_id,
                            "first": first,
                            "source_until": first + timedelta(minutes=5),
                        },
                    )
                    known[identifier] = len(body)
            short = settings.model_copy(
                update={"configuration_retention_seconds": 1, "history_retention_seconds": 1}
            )
            configure_retention(connection, short)
            clocks = list(
                connection.execute(
                    text("SELECT * FROM control.network_configuration_retention ORDER BY body_id")
                ).mappings()
            )
            identities = list(
                connection.execute(
                    text("SELECT * FROM control.capabilities ORDER BY agent_id,name,version")
                ).mappings()
            )
            payload_before = connection.execute(
                text("SELECT payload_bytes FROM control.storage_usage WHERE singleton")
            ).scalar_one()
        time.sleep(1.1)
        retention = RetentionStore(ControlStore(pools, short))
        first_batch = retention.poll()
        assert first_batch.get("networkId") == settings.network_id
        assert "agentId" not in first_batch
        assert any(
            item["kind"] == "network_configuration" and item["sourceKnown"]
            for item in first_batch["items"]
        )
        with operator.begin() as connection:
            assert (
                0
                < connection.execute(
                    text("SELECT count(*) FROM control.retention_removals")
                ).scalar_one()
                <= 64
            )
        for _ in range(3):
            retention.poll()
        with operator.begin() as connection:
            proofs = list(
                connection.execute(text("SELECT * FROM control.retention_removals")).mappings()
            )
            network_proofs = {
                UUID(row["record_key"]): row
                for row in proofs
                if row["kind"] == "network_configuration"
            }
            assert set(network_proofs) == set(known)
            assert all(
                network_proofs[identifier]["payload_bytes_reclaimed"] == size
                for identifier, size in known.items()
            )
            assert (
                list(
                    connection.execute(
                        text(
                            "SELECT * FROM control.network_configuration_retention ORDER BY body_id"
                        )
                    ).mappings()
                )
                == clocks
            )
            assert (
                list(
                    connection.execute(
                        text("SELECT * FROM control.capabilities ORDER BY agent_id,name,version")
                    ).mappings()
                )
                == identities
            )
            # The unbound legacy-style raw copy has no authenticated source clock.
            # It must survive as unavailable/quarantined, never fresh-dated/erased.
            assert connection.execute(
                text("SELECT name FROM payload.capability_bodies")
            ).scalars().all() == [unknown_name]
            assert (
                connection.execute(
                    text("SELECT count(*) FROM control.deletion_reports")
                ).scalar_one()
                == 0
            )
            payload_after = connection.execute(
                text("SELECT payload_bytes FROM control.storage_usage WHERE singleton")
            ).scalar_one()
            assert payload_before - payload_after == sum(
                row["payload_bytes_reclaimed"] for row in proofs
            )
            assert (
                connection.execute(
                    text(
                        "SELECT payload_bytes FROM control.publication_usage "
                        "WHERE principal_id=:principal"
                    ),
                    {"principal": publisher.principal_id},
                ).scalar_one()
                > 0
            )
    finally:
        if pools is not None:
            pools.close()
        if operator is not None:
            operator.dispose()
        fixture.close()


def test_pre31_legacy_capability_upgrade_never_invents_copy_provenance() -> None:
    """Upgrade actual legacy rows forward; never disable triggers or retrofit a clock."""
    fixture = NetworkFixture.start()
    assert isinstance(fixture, NetworkFixture)
    pools = operator = None
    try:
        template = fixture.provision_network()
        suffix = "legacy_network_" + uuid4().hex[:12]
        runtime_password = fixture.directory / f"{suffix}.runtime.password"
        migrator_password = fixture.directory / f"{suffix}.migrator.password"
        write_private(runtime_password, secrets.token_urlsafe(32))
        write_private(migrator_password, secrets.token_urlsafe(32))
        runtime = fixture.operator_settings().model_copy(
            update={
                "name": suffix,
                "role": f"runtime_{suffix}",
                "password_file": str(runtime_password),
            }
        )
        migrator = runtime.model_copy(
            update={
                "role": f"migrator_{suffix}",
                "password_file": str(migrator_password),
            }
        )
        provision_database(fixture.operator_settings(), runtime, migrator)
        operator = create_pool(migrator, 1, control=False)
        settings = template.model_copy(
            update={"database": runtime, "configuration_retention_seconds": 1}
        )
        agent, principal = UUID(fixture.agent_id), UUID(fixture.agent_principal_id)
        name, private = "legacy-network-capability", "legacy-private-" + uuid4().hex
        body = rfc8785.dumps(
            {
                "providerAgentId": str(agent),
                "name": name,
                "version": "1",
                "description": private,
                "lastUpdatedAt": "2026-11-01T00:00:00Z",
                "decisionMetadataSchema": False,
                "inputSchema": False,
                "outputSchema": False,
                "supportedConstraints": False,
                "retrySafety": {"mode": "no_automatic_repeat"},
            }
        )
        publication = CapabilityDefinition.from_body(body).publication()
        publication_body: dict[str, Any] = dict(publication)
        digest = publication["contractRef"]["sha256"]
        member = {
            "networkId": settings.network_id,
            "agentId": str(agent),
            "principalId": str(principal),
            "ownerId": fixture.owner_id,
            "state": "approved",
            "revision": 1,
            "changedAt": "2026-11-01T00:00:00Z",
            "changedByPrincipalId": str(principal),
        }
        parameters = {
            "agent": agent,
            "principal": principal,
            "owner": UUID(fixture.owner_id),
            "network": UUID(settings.network_id),
            "name": name,
            "sha": digest,
            "body": body.decode(),
            "size": len(body),
        }
        with operator.begin() as connection:
            connection.execute(text("CREATE SCHEMA control"))
            connection.execute(text("REVOKE ALL ON SCHEMA control FROM PUBLIC"))
            config = Config()
            config.set_main_option(
                "script_location", str(Path(database.__file__).with_name("migrations"))
            )
            config.attributes["connection"] = connection
            command.upgrade(config, "0030_event_configuration")
            assert (
                connection.execute(
                    text("SELECT version_num FROM control.alembic_version")
                ).scalar_one()
                == "0030_event_configuration"
            )
            connection.execute(
                text(
                    "INSERT INTO control.instance(instance_id,kind,network_id) "
                    "VALUES(:network,'network',:network)"
                ),
                parameters,
            )
            connection.execute(
                text(
                    "INSERT INTO control.principals VALUES(:principal,:issuer,:subject,:client,"
                    "'agent',:scopes,true,:owner,:agent,:network)"
                ),
                {
                    **parameters,
                    "issuer": fixture.issuer,
                    "subject": SUBJECT,
                    "client": CLIENT_ID,
                    "scopes": list(AGENT_SCOPES),
                },
            )
            connection.execute(
                text(
                    "INSERT INTO control.memberships VALUES(:agent,:principal,:owner,:network,"
                    "'approved',1,CAST(:record AS jsonb),1024)"
                ),
                {**parameters, "record": json.dumps(member)},
            )
            connection.execute(
                text("INSERT INTO control.capabilities VALUES(:agent,:name,'1',:sha,1024)"),
                parameters,
            )
            connection.execute(
                text(
                    "INSERT INTO payload.capability_bodies "
                    "VALUES(:agent,:name,'1',:sha,CAST(:body AS jsonb),:size)"
                ),
                parameters,
            )
            connection.execute(
                text(
                    "UPDATE control.storage_usage SET control_bytes=32768,"
                    "payload_bytes=:size WHERE singleton"
                ),
                parameters,
            )
            connection.execute(
                text("INSERT INTO control.publication_usage VALUES(:principal,4096,:size)"),
                parameters,
            )
            legacy_body = connection.execute(text("SELECT * FROM payload.capability_bodies")).one()
            legacy_identity = connection.execute(text("SELECT * FROM control.capabilities")).one()
        # A database with a service identity needs a backup of its own old build, which
        # this build cannot make. This test is about the steps, not about the job.
        with operator.begin() as connection:
            config.attributes["connection"] = connection
            command.upgrade(config, "head")
        with operator.begin() as connection:
            configure_retention(connection, settings)
            grant_runtime(connection, runtime.role)
            retained = (
                connection.execute(text("SELECT * FROM control.network_configuration_retention"))
                .mappings()
                .one()
            )
            assert retained["agent_id"] == agent and retained["sha256"] == digest
            provenance = (
                "source_owner_id",
                "recipient_principal_id",
                "publisher_principal_id",
                "source_collected_at",
                "source_original_delete_by",
                "collected_at",
                "original_delete_by",
                "effective_delete_by",
            )
            assert all(retained[field] is None for field in provenance)
            quarantine = connection.execute(
                text(
                    "SELECT kind,record_key,reason,recorded_at "
                    "FROM control.retention_quarantine "
                    "WHERE kind='network_configuration' AND record_key=:key"
                ),
                {"key": str(retained["body_id"])},
            ).one()
            assert quarantine[:3] == (
                "network_configuration",
                str(retained["body_id"]),
                "original_expiry_unknown",
            )
            projection = connection.execute(
                text("SELECT to_jsonb(r) FROM backup.network_configuration_retention r")
            ).scalar_one()
            assert private not in json.dumps(projection)
            assert all(projection[field] is None for field in provenance)
            assert (
                connection.execute(
                    text("SELECT count(*) FROM backup.configuration_bodies WHERE body_id=:id"),
                    {"id": retained["body_id"]},
                ).scalar_one()
                == 0
            )
            assert (
                connection.execute(
                    text("SELECT count(*) FROM backup.event_source_bodies WHERE body_id=:id"),
                    {"id": retained["body_id"]},
                ).scalar_one()
                == 0
            )
        pools = DatabasePools(runtime, "network")
        network = NetworkStore(ControlStore(pools, settings))
        identity = AuthenticatedIdentity(principal, UUID(settings.network_id), "harness", "fresh")
        with pytest.raises(ServiceFault, match="configuration_quarantined"):
            network.capability(identity, agent, name, "1", digest)
        with pytest.raises(ServiceFault, match="configuration_authority_unavailable"):
            network.publish_capability(
                identity,
                rfc8785.dumps(
                    {
                        "commandId": str(uuid4()),
                        "publication": publication_body,
                    }
                ),
            )
        # Even a separately privileged accidental retrofit cannot rewrite the
        # legacy identity's immutable missing original clocks into fresh ones.
        with operator.begin() as connection:
            connection.execute(
                text(
                    "UPDATE control.network_configuration_retention SET source_owner_id=:owner,"
                    "recipient_principal_id=:principal,publisher_principal_id=:principal,"
                    "source_collected_at=clock_timestamp(),collected_at=clock_timestamp(),"
                    "source_original_delete_by=clock_timestamp()+interval '60 seconds',"
                    "original_delete_by=clock_timestamp()+interval '60 seconds',"
                    "effective_delete_by=clock_timestamp()+interval '60 seconds' WHERE body_id=:id"
                ),
                {**parameters, "id": retained["body_id"]},
            )
        time.sleep(1.1)
        RetentionStore(network.store).poll()
        migrate(migrator)
        with operator.begin() as connection:
            assert (
                connection.execute(text("SELECT * FROM control.network_configuration_retention"))
                .mappings()
                .one()
                == retained
            )
            assert (
                connection.execute(text("SELECT * FROM payload.capability_bodies")).one()
                == legacy_body
            )
            assert (
                connection.execute(text("SELECT * FROM control.capabilities")).one()
                == legacy_identity
            )
            assert (
                connection.execute(
                    text(
                        "SELECT kind,record_key,reason,recorded_at "
                        "FROM control.retention_quarantine "
                        "WHERE kind='network_configuration' AND record_key=:key"
                    ),
                    {"key": str(retained["body_id"])},
                ).one()
                == quarantine
            )
            assert (
                connection.execute(
                    text("SELECT count(*) FROM control.retention_removals")
                ).scalar_one()
                == 0
            )
    finally:
        if pools is not None:
            pools.close()
        if operator is not None:
            operator.dispose()
        fixture.close()


def test_unconfigured_policy_does_not_postpone_known_network_copy_cleanup() -> None:
    """An unset period blocks fresh use, but never extends an authenticated old deadline."""
    fixture = NetworkFixture.start()
    assert isinstance(fixture, NetworkFixture)
    pools = operator = None
    try:
        settings = fixture.provision_network().model_copy(
            update={"configuration_retention_seconds": 1}
        )
        absent = settings.model_copy(update={"configuration_retention_seconds": None})
        operator = create_pool(
            fixture.operator_settings().model_copy(update={"name": settings.database.name}),
            1,
            control=False,
        )
        with operator.begin() as connection:
            configure_retention(connection, settings)
        pools = DatabasePools(settings.database, "network")
        network = NetworkStore(ControlStore(pools, settings))
        publisher = AuthenticatedIdentity(
            UUID(fixture.agent_principal_id), UUID(settings.network_id), "harness", "fresh"
        )
        administrator = AuthenticatedIdentity(
            UUID(ADMIN_ID), UUID(settings.network_id), "harness", "fresh"
        )
        network.enroll(
            publisher,
            rfc8785.dumps(
                {
                    "commandId": str(uuid4()),
                    "networkId": settings.network_id,
                    "agentId": fixture.agent_id,
                    "principalId": fixture.agent_principal_id,
                    "apiBaseUri": "https://unset-network.example.test/",
                }
            ),
        )
        network.manage(
            administrator,
            rfc8785.dumps(
                {
                    "commandId": str(uuid4()),
                    "agentId": fixture.agent_id,
                    "expectedRevision": 1,
                    "state": "approved",
                    "reasonCode": "known_expiry_fixture",
                }
            ),
        )
        template: dict[str, Any] = {
            "providerAgentId": fixture.agent_id,
            "name": "unset-known-" + uuid4().hex,
            "version": "1",
            "description": "Fresh synthetic copied configuration",
            "lastUpdatedAt": "2026-11-01T00:00:00Z",
            "decisionMetadataSchema": False,
            "inputSchema": False,
            "outputSchema": False,
            "supportedConstraints": False,
            "retrySafety": {"mode": "no_automatic_repeat"},
        }
        publication: dict[str, Any] = dict(
            CapabilityDefinition.from_body(rfc8785.dumps(template)).publication()
        )
        known_id, unknown_name = uuid4(), "unset-unknown-" + uuid4().hex
        known_size = len(rfc8785.dumps(template))
        with operator.begin() as connection:
            connection.execute(text("SELECT singleton FROM control.storage_usage FOR UPDATE"))
            first = connection.execute(text("SELECT clock_timestamp()")).scalar_one()
            for name in (template["name"], unknown_name):
                body = rfc8785.dumps({**template, "name": name})
                parameters = {
                    "agent": UUID(fixture.agent_id),
                    "name": name,
                    "sha": hashlib.sha256(body).hexdigest(),
                    "body": body.decode(),
                    "size": len(body),
                }
                charge(connection, 4096, len(body))
                charge_publisher(connection, publisher.principal_id, 4096, len(body))
                connection.execute(
                    text("INSERT INTO control.capabilities VALUES(:agent,:name,'1',:sha,1024)"),
                    parameters,
                )
                connection.execute(
                    text(
                        "INSERT INTO payload.capability_bodies "
                        "VALUES(:agent,:name,'1',:sha,CAST(:body AS jsonb),:size)"
                    ),
                    parameters,
                )
                if name == template["name"]:
                    connection.execute(
                        text(
                            "INSERT INTO control.network_configuration_retention(body_id,agent_id,"
                            "name,version,sha256,source_owner_id,recipient_principal_id,"
                            "publisher_principal_id,source_collected_at,source_original_delete_by,"
                            "collected_at,original_delete_by,effective_delete_by) "
                            "VALUES(:id,:agent,"
                            ":name,'1',:sha,:owner,:recipient,:publisher,:first,:source_until,"
                            "clock_timestamp(),:until,:until)"
                        ),
                        {
                            **parameters,
                            "id": known_id,
                            "owner": UUID(fixture.owner_id),
                            "recipient": UUID(NETWORK_SERVICE_ID),
                            "publisher": publisher.principal_id,
                            "first": first,
                            "source_until": first + timedelta(minutes=5),
                            "until": first + timedelta(seconds=1),
                        },
                    )
            original = connection.execute(
                text("SELECT * FROM control.network_configuration_retention WHERE body_id=:id"),
                {"id": known_id},
            ).one()
            identities = list(
                connection.execute(
                    text("SELECT * FROM control.capabilities ORDER BY agent_id,name,version")
                ).mappings()
            )
            publisher_before = connection.execute(
                text(
                    "SELECT payload_bytes FROM control.publication_usage "
                    "WHERE principal_id=:publisher"
                ),
                {"publisher": publisher.principal_id},
            ).scalar_one()
            assert (
                connection.execute(
                    text(
                        "SELECT count(*) FROM backup.network_configuration_bodies WHERE body_id=:id"
                    ),
                    {"id": known_id},
                ).scalar_one()
                == 1
            )
            configure_retention(connection, absent)
            assert (
                connection.execute(
                    text(
                        "SELECT count(*) FROM backup.network_configuration_bodies WHERE body_id=:id"
                    ),
                    {"id": known_id},
                ).scalar_one()
                == 0
            )
        unconfigured = NetworkStore(ControlStore(pools, absent))
        time.sleep(1.1)
        with pytest.raises(ServiceFault) as blocked:
            unconfigured.capability(
                publisher,
                UUID(fixture.agent_id),
                template["name"],
                "1",
                publication["contractRef"]["sha256"],
            )
        assert blocked.value.status == 503
        with pytest.raises(ServiceFault) as copying:
            unconfigured.publish_capability(
                publisher,
                rfc8785.dumps(
                    {
                        "commandId": str(uuid4()),
                        "publication": publication,
                    }
                ),
            )
        assert copying.value.status == 503
        RetentionStore(unconfigured.store).poll()
        with operator.begin() as connection:
            assert (
                connection.execute(
                    text("SELECT count(*) FROM payload.capability_bodies WHERE name=:name"),
                    {"name": template["name"]},
                ).scalar_one()
                == 0
            )
            assert (
                connection.execute(
                    text("SELECT * FROM control.network_configuration_retention WHERE body_id=:id"),
                    {"id": known_id},
                ).one()
                == original
            )
            assert (
                list(
                    connection.execute(
                        text("SELECT * FROM control.capabilities ORDER BY agent_id,name,version")
                    ).mappings()
                )
                == identities
            )
            proof = connection.execute(
                text(
                    "SELECT delete_by,payload_bytes_reclaimed FROM control.retention_removals "
                    "WHERE kind='network_configuration' AND record_key=:key"
                ),
                {"key": str(known_id)},
            ).one()
            assert proof.delete_by == min(
                original.source_original_delete_by,
                original.original_delete_by,
                original.effective_delete_by,
            )
            assert proof.payload_bytes_reclaimed == known_size
            assert (
                connection.execute(
                    text(
                        "SELECT payload_bytes FROM control.publication_usage "
                        "WHERE principal_id=:publisher"
                    ),
                    {"publisher": publisher.principal_id},
                ).scalar_one()
                == publisher_before - known_size
            )
            assert connection.execute(
                text("SELECT name FROM payload.capability_bodies")
            ).scalars().all() == [unknown_name]
            assert (
                connection.execute(
                    text(
                        "SELECT count(*) FROM control.network_configuration_retention "
                        "WHERE name=:name"
                    ),
                    {"name": unknown_name},
                ).scalar_one()
                == 0
            )
            assert (
                connection.execute(
                    text(
                        "SELECT count(*) FROM control.retention_quarantine "
                        "WHERE kind='network_configuration' AND record_key LIKE 'unbound:%'"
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
                        "WHERE kind='network_configuration' AND record_key=:key"
                    ),
                    {"key": str(known_id)},
                ).one()
                == proof
            )
            assert (
                connection.execute(
                    text(
                        "SELECT payload_bytes FROM control.publication_usage "
                        "WHERE principal_id=:publisher"
                    ),
                    {"publisher": publisher.principal_id},
                ).scalar_one()
                == publisher_before - known_size
            )
    finally:
        if pools is not None:
            pools.close()
        if operator is not None:
            operator.dispose()
        fixture.close()
