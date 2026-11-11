"""Qualify retained-content expiry and signal-only events on PostgreSQL."""

from __future__ import annotations

import os
import platform
from uuid import UUID

import pytest

from mycelial.services.operator import register_event_source
from mycelial.services.settings import ServiceFault
from tests.integration.test_delivery_postgres import delivery_fixture, event, prepare
from tests.integration.test_policy_postgres import environment
from tools.service_fixture import ServiceFixture

__all__ = ["delivery_fixture", "environment"]
pytestmark = [
    pytest.mark.acceptance("A19", "A71", "A76", "A77"),
    pytest.mark.skipif(
        os.environ.get("MYCELIAL_RETENTION_INTEGRATION") != "1" or platform.system() != "Linux",
        reason="requires explicit PostgreSQL retention component qualification",
    ),
]


def test_custom_event_source_cannot_accept_arbitrary_content(
    delivery_fixture: ServiceFixture,
) -> None:
    store, identity, pools, operator = prepare(delivery_fixture, "retention_signals")
    try:
        with pytest.raises(ServiceFault, match="invalid_event_signal"):
            register_event_source(operator, UUID(int=301), "raw", "raw", "1", {"type": "string"})
        assert store.receive_event(identity, event())["processingState"] == "pending"
    finally:
        pools.close()
        operator.dispose()


def test_origin_lifetimes_are_separate_and_derived_content_cannot_extend_sources(
    environment: object,
) -> None:
    from datetime import UTC, datetime, timedelta
    from typing import Any, cast
    from uuid import uuid4

    from sqlalchemy import text

    from mycelial.services.origins import OriginStore
    from mycelial.services.store import ControlStore
    from tests.integration.test_policy_postgres import activate, policy

    e = cast(Any, environment)
    activate(e, policy(e))
    with e.operator.begin() as connection:
        connection.execute(
            text(
                "UPDATE control.principals SET scopes=array_append(scopes,"
                "'owner:artifact:manage') WHERE principal_id=:id"
            ),
            {"id": e.identity.principal_id},
        )
    settings = e.settings.model_copy(
        update={
            "input_retention_seconds": 2,
            "result_retention_seconds": 3,
            "knowledge_retention_seconds": 4,
        }
    )
    origins = OriginStore(ControlStore(e.pools, settings))
    now = datetime.now(UTC)
    parent = origins.register_original(
        e.identity,
        uuid4(),
        b"1",
        classification="internal",
        delete_by=now + timedelta(minutes=10),
        allow_minimal_control=True,
    )
    result = origins.register_original(
        e.identity,
        uuid4(),
        b"2",
        classification="internal",
        delete_by=now + timedelta(minutes=10),
        content_class="result",
        allow_minimal_control=True,
    )
    derived = origins.register_derived(
        e.identity,
        uuid4(),
        b"3",
        sources=(parent.artifact_id,),
        classification="internal",
        delete_by=now + timedelta(minutes=10),
        content_class="knowledge",
        allow_minimal_control=True,
    )
    assert datetime.fromisoformat(parent.retention["deleteBy"]) <= now + timedelta(seconds=2.5)
    assert datetime.fromisoformat(result.retention["deleteBy"]) <= now + timedelta(seconds=3.5)
    assert derived.retention["deleteBy"] == parent.retention["deleteBy"]
