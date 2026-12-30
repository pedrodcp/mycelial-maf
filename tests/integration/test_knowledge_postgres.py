"""Qualify owner knowledge surfaces and installed evidence against real PostgreSQL."""

from __future__ import annotations

import os
import platform
import time
from concurrent.futures import ThreadPoolExecutor
from dataclasses import replace
from datetime import UTC, datetime, timedelta
from typing import Any
from uuid import UUID, uuid4

import pytest
import rfc8785
from sqlalchemy import Connection, text

from mycelial.services.knowledge import FactType, KnowledgeStore
from mycelial.services.knowledge_client import KnowledgeClient
from mycelial.services.origins import OriginStore
from mycelial.services.pagination import PageQuery
from mycelial.services.settings import ServiceFault
from mycelial.services.wire import PageRequest
from tests.integration.pages import every_page
from tests.integration.test_planning_postgres import condition_window
from tests.integration.test_policy_postgres import Environment, activate, environment, policy

__all__ = ["environment", "condition_window"]
pytestmark = [
    pytest.mark.acceptance("A15", "A71"),
    pytest.mark.skipif(
        os.environ.get("MYCELIAL_KNOWLEDGE_INTEGRATION") != "1" or platform.system() != "Linux",
        reason="requires explicit real PostgreSQL/Keycloak observation component qualification",
    ),
]


@pytest.fixture(scope="module")
def knowledge(environment: Environment) -> KnowledgeStore:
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
    return KnowledgeStore(e.store.store)


def fact(*, precedence: bool = False, fresh: int = 300) -> FactType:
    return FactType(
        "availability-" + uuid4().hex,
        "1",
        b'{"type":"boolean"}',
        ("check-a", "check-b"),
        fresh,
        ("check-a", "check-b") if precedence else (),
    )


def ingest(
    e: Environment,
    knowledge: KnowledgeStore,
    kind: FactType,
    value: Any,
    *,
    source: str = "check-a",
    checked: bool = True,
    age: int = 0,
    source_kind: str = "local_check",
    supersedes: UUID | None = None,
    delete_seconds: int = 600,
) -> dict[str, Any]:
    artifact = uuid4()
    OriginStore(e.store.store).register_original(
        e.identity,
        artifact,
        rfc8785.dumps(value),
        classification="internal",
        delete_by=datetime.now(UTC) + timedelta(seconds=delete_seconds),
        allow_minimal_control=True,
    )
    return knowledge.record(
        e.identity,
        uuid4(),
        artifact,
        kind,
        subject="opaque-subject",
        context="opaque-context",
        source=source,
        checked=checked,
        source_kind=source_kind,
        observed_at=datetime.now(UTC) - timedelta(seconds=age),
        supersedes=supersedes,
    )


def decide(e: Environment, knowledge: KnowledgeStore, kind: FactType) -> Any:
    with e.pools.control.begin() as connection:
        return knowledge.require_decision(connection, kind, "opaque-subject", "opaque-context")


def test_owner_sdk_reads_provenance_without_values_and_restart_survives(
    environment: Environment,
    knowledge: KnowledgeStore,
) -> None:
    e, kind = environment, fact()
    first = ingest(e, knowledge, kind, True)
    client = KnowledgeClient(
        e.settings.control_origin, UUID(e.settings.instance_id), e.session, tls=e.fixture.tls
    )
    try:
        import argparse

        from mycelial.services.knowledge_cli import execute

        record = execute(
            argparse.Namespace(operation="show", observation_id=UUID(first["observationId"])),
            client,
        )
        assert record["sourceRef"] == "check-a" and record["contentState"] == "available"
        assert "value" not in record and "data" not in record
        assert record["decisionView"] == "eligible"
        assert len(client.observations(PageRequest(1))["items"]) == 1
        second = ingest(e, knowledge, fact(), True)
        listed = [row["observationId"] for row in every_page(client.observations)]
        assert len(listed) == len(set(listed))
        assert {first["observationId"], second["observationId"]} <= set(listed)
    finally:
        client.close()
    restarted = KnowledgeStore(e.store.store)
    assert restarted.read(e.identity, UUID(first["observationId"])) == first
    assert decide(e, restarted, kind).value is True


def test_racing_duplicate_receipt_is_immutable(
    environment: Environment, knowledge: KnowledgeStore
) -> None:
    e, kind = environment, fact()
    content, observation = uuid4(), uuid4()
    OriginStore(e.store.store).register_original(
        e.identity,
        content,
        b"true",
        classification="internal",
        delete_by=datetime.now(UTC) + timedelta(minutes=10),
        allow_minimal_control=True,
    )
    observed = datetime.now(UTC) - timedelta(hours=1)

    def record(_: int) -> dict[str, Any]:
        return knowledge.record(
            e.identity,
            observation,
            content,
            kind,
            subject="x",
            context="y",
            source="check-a",
            checked=True,
            observed_at=observed,
        )

    # Warm bounded schema validation before the concurrent SQL admission seam.
    from mycelial.schema_validation import validate_instance

    validate_instance({"type": "boolean"}, True)
    with ThreadPoolExecutor(max_workers=2) as pool:
        outcomes = list(pool.map(record, (1, 2)))
    assert outcomes[0] == outcomes[1]
    assert outcomes[0]["decisionView"] == "stale"
    assert datetime.fromisoformat(outcomes[0]["freshUntil"]) < datetime.now(UTC)
    with pytest.raises(ServiceFault, match="observation_conflict"):
        knowledge.record(
            e.identity,
            observation,
            content,
            kind,
            subject="x",
            context="y",
            source="check-a",
            checked=True,
            observed_at=datetime.now(UTC),
        )


def test_conflict_blocks_and_only_explicit_trusted_supersession_resolves(
    environment: Environment,
    knowledge: KnowledgeStore,
) -> None:
    e, kind = environment, fact()
    first = ingest(e, knowledge, kind, True)
    second = ingest(e, knowledge, kind, False, source="check-b")
    with pytest.raises(ServiceFault, match="knowledge_ambiguous"):
        decide(e, knowledge, kind)
    assert knowledge.read(e.identity, UUID(first["observationId"]))["decisionView"] == "ambiguous"
    ingest(e, knowledge, kind, True, source="check-b", supersedes=UUID(second["observationId"]))
    assert decide(e, knowledge, kind).value is True
    assert knowledge.read(e.identity, UUID(second["observationId"]))["decisionView"] == "unverified"


def test_explicit_source_precedence_resolves_without_erasing_conflict(
    environment: Environment,
    knowledge: KnowledgeStore,
) -> None:
    e, kind = environment, fact(precedence=True)
    first = ingest(e, knowledge, kind, False, source="check-b")
    ingest(e, knowledge, kind, True)
    assert decide(e, knowledge, kind).value is True
    assert knowledge.read(e.identity, UUID(first["observationId"]))["sourceRef"] == "check-b"


@pytest.mark.parametrize(
    "source_kind,checked,age",
    [
        ("peer_report", True, 0),
        ("local_check", False, 0),
        ("external_adapter", True, -60),
        ("local_check", True, 301),
    ],
)
def test_unverified_future_and_stale_evidence_block_dependent_use(
    environment: Environment,
    knowledge: KnowledgeStore,
    source_kind: str,
    checked: bool,
    age: int,
) -> None:
    e, kind = environment, fact()
    record = ingest(e, knowledge, kind, True, source_kind=source_kind, checked=checked, age=age)
    assert record["decisionView"] in {"stale", "unverified"}
    with pytest.raises(ServiceFault, match="knowledge_evidence_missing"):
        decide(e, knowledge, kind)


def test_freshness_expires_before_retention(
    environment: Environment, knowledge: KnowledgeStore
) -> None:
    e, kind = environment, fact(fresh=1)
    record = ingest(e, knowledge, kind, True)
    time.sleep(1.1)
    shown = knowledge.read(e.identity, UUID(record["observationId"]))
    assert shown["decisionView"] == "stale" and shown["contentState"] == "available"
    with pytest.raises(ServiceFault, match="knowledge_evidence_missing"):
        decide(e, knowledge, kind)


def test_expired_and_missing_values_remain_explicit(
    environment: Environment, knowledge: KnowledgeStore
) -> None:
    e, kind = environment, fact()
    first = ingest(e, knowledge, kind, True, delete_seconds=1)
    time.sleep(1.1)
    assert knowledge.read(e.identity, UUID(first["observationId"]))["contentState"] == "expired"
    other = fact()
    missing = ingest(e, knowledge, other, True)
    with e.operator.begin() as connection:
        connection.execute(
            text("DELETE FROM payload.origin_contents WHERE artifact_id=:id"),
            {"id": UUID(missing["contentId"])},
        )
    assert knowledge.read(e.identity, UUID(missing["observationId"]))["contentState"] == "missing"
    with pytest.raises(ServiceFault, match="knowledge_evidence_missing"):
        decide(e, knowledge, other)


def test_schema_and_owner_denials_prevent_ingestion(
    environment: Environment, knowledge: KnowledgeStore
) -> None:
    e, kind = environment, fact()
    with pytest.raises(ServiceFault, match="invalid_request"):
        ingest(e, knowledge, kind, {"password": "synthetic-secret"})
    wrong = replace(e.identity, principal_id=uuid4())
    with pytest.raises(ServiceFault):
        knowledge.read(wrong, uuid4())
    with pytest.raises(ServiceFault):
        knowledge.record(wrong, uuid4(), uuid4(), kind, subject="x", context="y", source="check-a")
    with pytest.raises(ServiceFault, match="knowledge_evidence_missing"):
        decide(e, knowledge, kind)


def test_http_agent_denial_and_cursor_binding(
    environment: Environment, knowledge: KnowledgeStore
) -> None:
    e = environment
    ingest(e, knowledge, fact(), True)
    first = knowledge.page(e.identity, PageQuery(PageRequest(1)))
    assert "nextCursor" in first
    from mycelial.services.pagination import DirectoryFilters

    with pytest.raises(ServiceFault, match="invalid_request"):
        knowledge.page(
            e.identity,
            PageQuery(PageRequest(1, first["nextCursor"]), DirectoryFilters(name="changed")),
        )
    client = KnowledgeClient(e.settings.control_origin, uuid4(), e.session, tls=e.fixture.tls)
    try:
        with pytest.raises(ServiceFault):
            client.observations()
    finally:
        client.close()


def test_storage_failure_does_not_acknowledge_observation(
    environment: Environment, knowledge: KnowledgeStore
) -> None:
    e, kind = environment, fact()
    content, observation = uuid4(), uuid4()
    OriginStore(e.store.store).register_original(
        e.identity,
        content,
        b"true",
        classification="internal",
        delete_by=datetime.now(UTC) + timedelta(minutes=10),
        allow_minimal_control=True,
    )
    with e.operator.begin() as connection:
        connection.execute(
            text(
                "CREATE FUNCTION control.reject_observation() RETURNS trigger "
                "LANGUAGE plpgsql AS $$ BEGIN RAISE EXCEPTION 'fixture'; END $$"
            )
        )
        connection.execute(
            text(
                "CREATE TRIGGER reject_observation BEFORE INSERT ON control.observations "
                "FOR EACH ROW EXECUTE FUNCTION control.reject_observation()"
            )
        )
    try:
        with pytest.raises(ServiceFault, match="storage_unavailable"):
            knowledge.record(
                e.identity,
                observation,
                content,
                kind,
                subject="x",
                context="y",
                source="check-a",
                checked=True,
                observed_at=datetime.now(UTC),
            )
    finally:
        with e.operator.begin() as connection:
            connection.execute(text("DROP TRIGGER reject_observation ON control.observations"))
            connection.execute(text("DROP FUNCTION control.reject_observation()"))
    with pytest.raises(ServiceFault, match="not_found"):
        knowledge.read(e.identity, observation)


def test_missing_correction_does_not_resurrect_superseded_evidence(
    environment: Environment,
    knowledge: KnowledgeStore,
) -> None:
    e, kind = environment, fact()
    old = ingest(e, knowledge, kind, False)
    new = ingest(e, knowledge, kind, True, supersedes=UUID(old["observationId"]))
    with e.operator.begin() as connection:
        connection.execute(
            text("DELETE FROM payload.origin_contents WHERE artifact_id=:id"),
            {"id": UUID(new["contentId"])},
        )
    with pytest.raises(ServiceFault, match="knowledge_evidence_missing"):
        decide(e, knowledge, kind)
    assert knowledge.read(e.identity, UUID(old["observationId"]))["decisionView"] == "unverified"


@pytest.mark.usefixtures("condition_window")
def test_missing_and_ambiguous_knowledge_block_real_planning(
    environment: Environment,
    knowledge: KnowledgeStore,
) -> None:
    from mycelial.services.goals import GoalStore
    from mycelial.services.planning import PlanningStore
    from tests.integration.test_planning_postgres import activate_method, goal
    from tests.test_planning import step

    e, kind = environment, fact()
    _, definition = goal(e)
    activate_method(e, definition, [step("dependent")])
    # The submitted goal names the actual transformed registered input. The
    # resolver only rechecks knowledge; it cannot alias a dummy goal reference.
    from tests.integration.retention_fixtures import RegisteredValues

    origins = OriginStore(e.store.store)
    values = RegisteredValues(origins, e.identity, (True, False), content_class="knowledge")
    content = origins.register_derived(
        e.identity,
        uuid4(),
        rfc8785.dumps({"available": True}),
        sources=(UUID(values.reference(True)["artifactId"]),),
        classification="internal",
        delete_by=datetime.now(UTC) + timedelta(minutes=10),
        content_class="input",
        allow_minimal_control=True,
    )
    input_ref = dict(
        ownerAgentId=e.settings.instance_id,
        artifactId=str(content.artifact_id),
        sha256=content.origin_ref["sha256"],
    )
    identifier = uuid4()
    GoalStore(e.store.store).submit(
        e.identity,
        rfc8785.dumps(
            dict(
                commandId=str(uuid4()),
                goalId=str(identifier),
                goalTypeRef=definition["definitionRef"],
                inputRef=input_ref,
            )
        ),
    )

    def resolve(connection: Connection, _: dict[str, str]) -> dict[str, Any]:
        evidence = knowledge.require_decision(connection, kind, "opaque-subject", "opaque-context")
        if evidence.value is not True:
            raise ServiceFault("input_evidence_missing", 409)
        return dict(input_ref)

    def observe(
        value: bool, *, source: str = "check-a", supersedes: UUID | None = None
    ) -> dict[str, Any]:
        return knowledge.record(
            e.identity,
            uuid4(),
            UUID(values.reference(value)["artifactId"]),
            kind,
            subject="opaque-subject",
            context="opaque-context",
            source=source,
            checked=True,
            observed_at=datetime.now(UTC),
            supersedes=supersedes,
        )

    planner = PlanningStore(GoalStore(e.store.store), resolve_input=resolve)
    with pytest.raises(ServiceFault, match="planning_unavailable"):
        planner.plan(e.identity, identifier)
    observe(True)
    conflict = observe(False, source="check-b")
    with pytest.raises(ServiceFault, match="planning_unavailable"):
        planner.plan(e.identity, identifier)
    state = planner.goals.read(e.identity, identifier)
    assert state["lifecycle"] == "blocked" and "currentPlanRef" not in state
    assert state["workBudget"]["requestsUsed"] == 0
    observe(True, source="check-b", supersedes=UUID(conflict["observationId"]))
    assert len(planner.plan(e.identity, identifier)["steps"]) == 1
