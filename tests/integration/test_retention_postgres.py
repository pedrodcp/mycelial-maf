"""Qualify retained-content expiry and signal-only events on PostgreSQL."""

from __future__ import annotations

import os
import platform
from pathlib import Path
from uuid import UUID

import pytest

from mycelial.services.operator import register_event_source
from mycelial.services.settings import ServiceFault
from tests.integration.test_delivery_postgres import delivery_fixture, event, prepare
from tests.integration.test_policy_postgres import Environment, activate, environment, policy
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


@pytest.fixture(scope="module")
def retained_owner(environment: Environment) -> Environment:
    from sqlalchemy import text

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
    return e


def test_origin_lifetimes_are_separate_and_derived_content_cannot_extend_sources(
    retained_owner: Environment,
) -> None:
    from datetime import UTC, datetime, timedelta
    from uuid import uuid4

    from mycelial.services.origins import OriginStore
    from mycelial.services.store import ControlStore

    e = retained_owner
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


def test_file_artifacts_use_their_class_and_recheck_tightened_owner_lifetime(
    retained_owner: Environment,
    tmp_path: Path,
) -> None:
    import time
    from datetime import UTC, datetime, timedelta
    from uuid import UUID

    from mycelial.services.artifacts import ArtifactStore
    from mycelial.services.store import ControlStore
    from tests.integration.test_artifacts_postgres import put

    e = retained_owner
    root = tmp_path / "files"
    root.mkdir(mode=0o700)
    settings = e.settings.model_copy(
        update={"input_retention_seconds": 20, "result_retention_seconds": 30}
    )
    artifacts = ArtifactStore(ControlStore(e.pools, settings), root)
    now = datetime.now(UTC)
    try:
        record = put(e, artifacts, content_class="result")
        artifact = UUID(record["artifactRef"]["artifactId"])
        assert datetime.fromisoformat(record["retention"]["deleteBy"]) <= now + timedelta(
            seconds=30.5
        )
    finally:
        artifacts.close()
    tightened = ArtifactStore(
        ControlStore(e.pools, settings.model_copy(update={"result_retention_seconds": 1})), root
    )
    try:
        time.sleep(1.1)
        with pytest.raises(ServiceFault, match="content_expired"):
            tightened.manifest(e.identity, artifact)
    finally:
        tightened.close()


def test_shortened_source_lifetime_blocks_existing_derived_content(
    retained_owner: Environment,
) -> None:
    import time
    from datetime import UTC, datetime, timedelta
    from uuid import uuid4

    from mycelial.services.origins import OriginStore
    from mycelial.services.store import ControlStore

    e = retained_owner
    settings = e.settings.model_copy(
        update={"input_retention_seconds": 10, "knowledge_retention_seconds": 30}
    )
    originals = OriginStore(ControlStore(e.pools, settings))
    parent = originals.register_original(
        e.identity,
        uuid4(),
        b"1",
        classification="internal",
        delete_by=datetime.now(UTC) + timedelta(minutes=1),
        allow_minimal_control=True,
    )
    derived = originals.register_derived(
        e.identity,
        uuid4(),
        b"2",
        classification="internal",
        sources=(parent.artifact_id,),
        delete_by=datetime.now(UTC) + timedelta(minutes=1),
        content_class="knowledge",
        allow_minimal_control=True,
    )
    tightened = OriginStore(
        ControlStore(e.pools, settings.model_copy(update={"input_retention_seconds": 1}))
    )
    time.sleep(1.1)
    with pytest.raises(ServiceFault, match="content_expired"):
        tightened.read(e.identity, parent.artifact_id)
    with pytest.raises(ServiceFault, match="content_expired"):
        tightened.read(e.identity, derived.artifact_id)


def test_generic_outbox_cannot_store_unbound_work_content(delivery_fixture: ServiceFixture) -> None:
    import json
    from uuid import uuid4

    from mycelial.services.coordinator import DeliveryCoordinator, OutgoingDelivery

    store, identity, pools, operator = prepare(delivery_fixture, "retention_outbox")
    try:
        examples = json.loads(Path("docs/contracts/v1/examples.json").read_text())
        body = next(
            case["data"]
            for case in examples["valid"]
            if case["schema"] == "ProtocolMessage" and case["data"]["kind"] == "work.request"
        )
        body = {
            **body,
            "senderAgentId": store.store.settings.instance_id,
            "networkId": store.store.settings.network_id,
        }
        coordinator = DeliveryCoordinator(store, compatibility_only=True)
        with pytest.raises(ServiceFault, match="content_reference_required"):
            with pools.ordinary.begin() as connection:
                coordinator.enqueue(
                    connection, OutgoingDelivery(uuid4(), identity.principal_id, body)
                )
    finally:
        pools.close()
        operator.dispose()


@pytest.mark.parametrize("policy_source", ["runtime", "operator"])
def test_shorter_knowledge_policy_expires_observation_without_expiring_input_source(
    retained_owner: Environment,
    policy_source: str,
) -> None:
    import time
    from datetime import UTC, datetime, timedelta
    from uuid import uuid4

    from mycelial.services.knowledge import FactType, KnowledgeStore
    from mycelial.services.origins import OriginStore
    from mycelial.services.store import ControlStore

    e = retained_owner
    originals = OriginStore(e.store.store)
    content = originals.register_original(
        e.identity,
        uuid4(),
        b"true",
        classification="internal",
        delete_by=datetime.now(UTC) + timedelta(minutes=10),
        allow_minimal_control=True,
    )
    fact = FactType("retained-fact-" + uuid4().hex, "1", b'{"type":"boolean"}', ("check",))
    record = KnowledgeStore(e.store.store).record(
        e.identity,
        uuid4(),
        content.artifact_id,
        fact,
        subject="opaque",
        context="scope",
        source="check",
        checked=True,
        observed_at=datetime.now(UTC),
    )
    shorter = KnowledgeStore(
        ControlStore(
            e.pools,
            e.settings.model_copy(update={"knowledge_retention_seconds": 1})
            if policy_source == "runtime"
            else e.settings,
        )
    )
    from sqlalchemy import text

    with e.operator.begin() as connection:
        previous = connection.execute(
            text("SELECT knowledge_seconds FROM control.retention_policy WHERE singleton")
        ).scalar_one()
        if policy_source == "operator":
            connection.execute(
                text("UPDATE control.retention_policy SET knowledge_seconds=1 WHERE singleton")
            )
    try:
        time.sleep(1.1)
        assert originals.read(e.identity, content.artifact_id).data == b"true"
        assert shorter.read(e.identity, UUID(record["observationId"]))["contentState"] == "expired"
        with pytest.raises(ServiceFault, match="knowledge_evidence_missing"):
            with e.pools.ordinary.begin() as connection:
                shorter.require_decision(connection, fact, "opaque", "scope")
    finally:
        with e.operator.begin() as connection:
            connection.execute(
                text(
                    "UPDATE control.retention_policy SET knowledge_seconds=:seconds WHERE singleton"
                ),
                {"seconds": previous},
            )
    if policy_source == "operator":
        assert shorter.read(e.identity, UUID(record["observationId"]))["contentState"] == "expired"


def test_original_operator_knowledge_ceiling_survives_policy_raise_and_repeated_receipt(
    retained_owner: Environment,
) -> None:
    import time
    from datetime import UTC, datetime, timedelta
    from uuid import uuid4

    from sqlalchemy import text

    from mycelial.services.knowledge import FactType, KnowledgeStore
    from mycelial.services.origins import OriginStore

    e = retained_owner
    origins = OriginStore(e.store.store)
    # This input-class source deliberately outlives the observation's own class.
    source = origins.register_original(
        e.identity,
        uuid4(),
        b"true",
        classification="internal",
        delete_by=datetime.now(UTC) + timedelta(minutes=10),
        content_class="input",
        allow_minimal_control=True,
    )
    knowledge = KnowledgeStore(e.store.store)
    fact = FactType("operator-pin-" + uuid4().hex, "1", b'{"type":"boolean"}', ("check",))
    observed = datetime.now(UTC)
    observation = uuid4()
    with e.operator.begin() as connection:
        previous = connection.execute(
            text("SELECT knowledge_seconds FROM control.retention_policy WHERE singleton")
        ).scalar_one()
        connection.execute(
            text("UPDATE control.retention_policy SET knowledge_seconds=2 WHERE singleton")
        )
    try:
        first = knowledge.record(
            e.identity,
            observation,
            source.artifact_id,
            fact,
            subject="opaque",
            context="scope",
            source="check",
            checked=True,
            observed_at=observed,
        )
    finally:
        with e.operator.begin() as connection:
            connection.execute(
                text(
                    "UPDATE control.retention_policy SET knowledge_seconds=:seconds WHERE singleton"
                ),
                {"seconds": previous},
            )
    time.sleep(2.1)
    assert origins.read(e.identity, source.artifact_id).data == b"true"
    assert knowledge.read(e.identity, observation)["contentState"] == "expired"
    repeated = knowledge.record(
        e.identity,
        observation,
        source.artifact_id,
        fact,
        subject="opaque",
        context="scope",
        source="check",
        checked=True,
        observed_at=observed,
    )
    assert repeated["receivedAt"] == first["receivedAt"]
    assert repeated["contentState"] == "expired"
    with pytest.raises(ServiceFault, match="knowledge_evidence_missing"):
        with e.pools.ordinary.begin() as connection:
            knowledge.require_decision(connection, fact, "opaque", "scope")
