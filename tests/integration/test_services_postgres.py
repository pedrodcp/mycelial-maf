"""Qualify private service roles, operator migrations and authenticated service startup."""

from __future__ import annotations

import os
import platform
from collections.abc import Iterator

import pytest
from sqlalchemy import text
from sqlalchemy.exc import SQLAlchemyError

from mycelial.services.database import DatabasePools, create_pool, migrate
from mycelial.services.settings import ServiceFault
from mycelial.services.store import ControlStore
from tools.service_fixture import ServiceFixture

pytestmark = [
    pytest.mark.acceptance("A17", "A25", "A58", "A78", "A80"),
    pytest.mark.skipif(
        os.environ.get("MYCELIAL_SERVICE_INTEGRATION") != "1" or platform.system() != "Linux",
        reason="requires explicit real TLS PostgreSQL/service qualification",
    ),
]


@pytest.fixture(scope="module")
def service_fixture() -> Iterator[ServiceFixture]:
    fixture = ServiceFixture.start()
    assert isinstance(fixture, ServiceFixture)
    try:
        yield fixture
    finally:
        fixture.close()


def test_private_runtime_pools_cannot_migrate_or_read_foreign_database(
    service_fixture: ServiceFixture,
) -> None:
    first, _ = service_fixture.provision("first")
    second, _ = service_fixture.provision("second", agent=403)
    pools = DatabasePools(first.database, "agent")
    store = ControlStore(pools, first)
    try:
        store.check_ready()
        assert pools.ordinary.pool.size() == 2  # type: ignore[attr-defined]
        assert pools.control.pool.size() == 1  # type: ignore[attr-defined]
        with pools.control.connect() as connection:
            with pytest.raises(SQLAlchemyError):
                connection.execute(text("CREATE TABLE control.denied(id integer)"))
        with pytest.raises(ServiceFault):
            migrate(first.database)
        foreign = first.database.model_copy(update={"name": second.database.name})
        engine = create_pool(foreign, 1, control=False)
        try:
            with pytest.raises(SQLAlchemyError):
                with engine.connect():
                    pass
        finally:
            engine.dispose()
    finally:
        pools.close()
