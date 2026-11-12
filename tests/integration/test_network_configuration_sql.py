"""Qualify fixed network cleanup limits through the installed runtime SQL seam."""

from __future__ import annotations

import os
import platform
import time
from collections.abc import Iterator
from dataclasses import dataclass
from datetime import timedelta
from typing import Any
from uuid import UUID, uuid4

import pytest
import rfc8785
from sqlalchemy import Engine, text
from sqlalchemy.exc import DBAPIError

from mycelial.capabilities import CapabilityDefinition
from mycelial.identity.models import AuthenticatedIdentity
from mycelial.services.database import DatabasePools, create_pool
from mycelial.services.network import NetworkStore
from mycelial.services.operator import configure_retention
from mycelial.services.settings import ServiceSettings
from mycelial.services.store import ControlStore, charge, charge_publisher
from tools.network_fixture import NETWORK_SERVICE_ID, NetworkFixture

pytestmark = [
    pytest.mark.acceptance("A77", "A82"),
    pytest.mark.skipif(
        os.environ.get("MYCELIAL_NETWORK_RETENTION_INTEGRATION") != "1"
        or platform.system() != "Linux",
        reason="requires explicit installed network PostgreSQL retention qualification",
    ),
]


@dataclass
class NetworkSQLCase:
    """Expose the approved runtime seam and its separately privileged fixture setup."""

    pools: DatabasePools
    operator: Engine
    settings: ServiceSettings
    publisher: UUID
    replacement: UUID
    recipient: UUID
    agent: UUID
    payload_size: int


@pytest.fixture(scope="module")
def network_sql_case() -> Iterator[NetworkSQLCase]:
    """Create synthetic first-clock evidence without repairing any existing copy."""
    fixture = NetworkFixture.start()
    assert isinstance(fixture, NetworkFixture)
    operator = pools = None
    try:
        settings = fixture.provision_network().model_copy(
            update={"configuration_retention_seconds": 3600}
        )
        operator = create_pool(
            fixture.operator_settings().model_copy(update={"name": settings.database.name}),
            1,
            control=False,
        )
        with operator.begin() as connection:
            configure_retention(connection, settings)
        pools = DatabasePools(settings.database, "network")
        identity = AuthenticatedIdentity(
            UUID(fixture.agent_principal_id), UUID(settings.network_id), "harness", "fresh"
        )
        NetworkStore(ControlStore(pools, settings)).enroll(
            identity,
            rfc8785.dumps(
                {
                    "commandId": str(uuid4()),
                    "networkId": settings.network_id,
                    "agentId": fixture.agent_id,
                    "principalId": fixture.agent_principal_id,
                    "apiBaseUri": "https://bounded-cleanup.example.test/",
                }
            ),
        )
        body: dict[str, Any] = {
            "providerAgentId": fixture.agent_id,
            "name": "bounded-network-cleanup-" + uuid4().hex,
            "version": "1",
            "description": "Fresh synthetic configuration for SQL resource boundaries",
            "lastUpdatedAt": "2026-11-12T00:00:00Z",
            "decisionMetadataSchema": False,
            "inputSchema": False,
            "outputSchema": False,
            "supportedConstraints": False,
            "retrySafety": {"mode": "no_automatic_repeat"},
        }
        definition = CapabilityDefinition.from_body(rfc8785.dumps(body))
        encoded = rfc8785.dumps(body)
        with operator.begin() as connection:
            connection.execute(text("SELECT singleton FROM control.storage_usage FOR UPDATE"))
            first = connection.execute(text("SELECT clock_timestamp()")).scalar_one()
            parameters = {
                "agent": UUID(fixture.agent_id),
                "name": body["name"],
                "sha": definition.sha256,
                "body": encoded.decode(),
                "size": len(encoded),
                "id": uuid4(),
                "owner": UUID(fixture.owner_id),
                "recipient": UUID(NETWORK_SERVICE_ID),
                "publisher": identity.principal_id,
                "first": first,
                "until": first + timedelta(hours=1),
            }
            charge(connection, 2048, len(encoded))
            charge_publisher(connection, identity.principal_id, 2048, len(encoded))
            connection.execute(
                text("INSERT INTO control.capabilities VALUES(:agent,:name,'1',:sha,1024)"),
                parameters,
            )
            connection.execute(
                text(
                    "INSERT INTO payload.capability_bodies VALUES "
                    "(:agent,:name,'1',:sha,CAST(:body AS jsonb),:size)"
                ),
                parameters,
            )
            record = {
                "body_id": str(parameters["id"]),
                "agent_id": fixture.agent_id,
                "name": body["name"],
                "version": "1",
                "sha256": definition.sha256,
                "source_owner_id": fixture.owner_id,
                "recipient_principal_id": NETWORK_SERVICE_ID,
                "publisher_principal_id": str(identity.principal_id),
                "source_collected_at": first.isoformat(),
                "source_original_delete_by": parameters["until"].isoformat(),
                "collected_at": first.isoformat(),
                "original_delete_by": parameters["until"].isoformat(),
                "effective_delete_by": parameters["until"].isoformat(),
            }
            # This approved compatibility fixture supplies a publisher pin at
            # first creation. Old composite types ignore the new key, so the
            # baseline reaches the accounting assertion instead of failing on
            # an absent column. This is never a runtime legacy repair path.
            connection.execute(
                text(
                    "INSERT INTO control.network_configuration_retention SELECT "
                    "(jsonb_populate_record(NULL::control.network_configuration_retention,"
                    "CAST(:record AS jsonb))).*"
                ),
                {"record": rfc8785.dumps(record).decode()},
            )
        yield NetworkSQLCase(
            pools,
            operator,
            settings,
            identity.principal_id,
            UUID(fixture.second_principal_id),
            UUID(NETWORK_SERVICE_ID),
            UUID(fixture.agent_id),
            len(encoded),
        )
    finally:
        if pools is not None:
            pools.close()
        if operator is not None:
            operator.dispose()
        fixture.close()


@pytest.fixture(scope="module")
def fresh_network_copy(network_sql_case: NetworkSQLCase) -> DatabasePools:
    """Keep the fixed-limit tests independent of privileged fixture mutation."""
    return network_sql_case.pools


@pytest.mark.parametrize("batch_limit", [None, 0, 65], ids=["null", "zero", "above-64"])
def test_network_cleanup_rejects_unbounded_or_invalid_runtime_batches(
    fresh_network_copy: DatabasePools, batch_limit: int | None
) -> None:
    """A fresh copy makes denial independent of whether anything is eligible for deletion."""
    with fresh_network_copy.ordinary.begin() as connection:
        assert (
            connection.execute(
                text(
                    "SELECT count(*) FROM control.network_configuration_retention "
                    "WHERE effective_delete_by>clock_timestamp()"
                )
            ).scalar_one()
            == 1
        )
    with pytest.raises(DBAPIError) as rejected:
        with fresh_network_copy.ordinary.begin() as connection:
            connection.execute(
                text("SELECT * FROM control.cleanup_expired_network_configurations(:limit)"),
                {"limit": batch_limit},
            ).all()
    assert getattr(rejected.value.orig, "sqlstate", None) == "22023"


def test_network_cleanup_reclaims_only_original_publisher_quota_once(
    network_sql_case: NetworkSQLCase,
) -> None:
    """Replacing mutable membership cannot move an existing copy's publication charge."""
    case = network_sql_case
    with case.operator.begin() as connection:
        charge_publisher(connection, case.replacement, 0, 0)
        charge_publisher(connection, case.recipient, 0, 0)
        connection.execute(
            text("UPDATE control.memberships SET principal_id=:replacement WHERE agent_id=:agent"),
            {"replacement": case.replacement, "agent": case.agent},
        )
        configure_retention(
            connection, case.settings.model_copy(update={"configuration_retention_seconds": 1})
        )
    with case.pools.ordinary.begin() as connection:
        before: dict[UUID, int] = dict(
            connection.execute(
                text("SELECT principal_id,payload_bytes FROM control.publication_usage")
            ).all()
        )
    time.sleep(1.1)
    with case.pools.ordinary.begin() as connection:
        removed = list(
            connection.execute(
                text("SELECT * FROM control.cleanup_expired_network_configurations(64)")
            ).mappings()
        )
        assert len(removed) == 1 and removed[0]["removed"]
        after: dict[UUID, int] = dict(
            connection.execute(
                text("SELECT principal_id,payload_bytes FROM control.publication_usage")
            ).all()
        )
        assert after[case.publisher] == before[case.publisher] - case.payload_size
        assert after[case.replacement] == before[case.replacement]
        assert after[case.recipient] == before[case.recipient]
    with case.pools.ordinary.begin() as connection:
        assert (
            connection.execute(
                text("SELECT * FROM control.cleanup_expired_network_configurations(64)")
            ).all()
            == []
        )
        assert (
            dict(
                connection.execute(
                    text("SELECT principal_id,payload_bytes FROM control.publication_usage")
                ).all()
            )
            == after
        )
