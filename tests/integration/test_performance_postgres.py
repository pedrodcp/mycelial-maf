"""Exercise private evidence and durable collaborator rotation on PostgreSQL."""

from __future__ import annotations

import os
import platform
from typing import Any
from uuid import UUID

import pytest

from mycelial.services.performance import PerformanceStore
from tests.integration.test_decisions_postgres import decisions
from tests.integration.test_policy_postgres import Environment, environment
from tests.integration.test_validation_postgres import checks

__all__ = ["environment", "decisions", "checks"]
pytestmark = [
    pytest.mark.acceptance("A03", "A15", "A49", "A75"),
    pytest.mark.skipif(
        os.environ.get("MYCELIAL_PERFORMANCE_INTEGRATION") != "1" or platform.system() != "Linux",
        reason="requires explicit PostgreSQL/Keycloak performance component qualification",
    ),
]


def test_rotation_survives_restart_and_membership_changes(environment: Environment) -> None:
    e = environment
    first, second, third = (UUID(int=n) for n in (1, 2, 3))
    performance = PerformanceStore(e.store.store)
    with e.pools.ordinary.begin() as connection:
        assert performance.rotation(connection, "capability")[0] is None
        performance.used(connection, "capability", first, expected=None)
    with e.pools.ordinary.begin() as connection:
        restarted = PerformanceStore(e.store.store)
        cursor, order = restarted.rotation(connection, "capability", (third, first, second))
        assert cursor == first and order == (second, third, first)
        restarted.used(connection, "capability", second, expected=cursor)
    with e.pools.ordinary.begin() as connection:
        _, order = performance.rotation(connection, "capability", (third, first))
        assert order == (third, first)


def test_transport_retries_deduplicate_but_distinct_requests_do_not(
    environment: Environment,
) -> None:
    from datetime import UTC, datetime, timedelta
    from uuid import uuid4

    from mycelial.services.pagination import PageQuery
    from mycelial.services.settings import ServiceFault
    from mycelial.services.wire import PageRequest

    e, now = environment, datetime.now(UTC)
    performance = PerformanceStore(e.store.store)
    contract = dict(providerAgentId=str(uuid4()), name="calculate", version="1", sha256="a" * 64)
    request = uuid4()
    parameters: dict[str, Any] = dict(
        contract=contract,
        request=request,
        provider_state="completed",
        attribution="unknown",
        requested_at=now - timedelta(seconds=4),
        accepted_at=now - timedelta(seconds=3),
        settled_at=now,
        task=dict(agentId=contract["providerAgentId"], taskId=str(uuid4())),
        delete_by=now + timedelta(days=60),
    )
    with e.pools.ordinary.begin() as connection:
        first = performance.observe(connection, **parameters)
        again = performance.observe(connection, **parameters)
    assert first == again
    assert first["outcome"] == "completed_unverified"
    assert first["providerState"] == "completed"
    assert first["applicationValidation"] == "unverified"
    assert datetime.fromisoformat(first["deleteBy"]) <= now + timedelta(days=30, seconds=1)
    with e.pools.ordinary.begin() as connection:
        other = performance.observe(connection, **{**parameters, "request": uuid4()})
    assert other["sampleId"] != first["sampleId"]
    page = performance.page(e.identity, PageQuery(PageRequest(100)))
    assert {s["sampleId"] for s in page["items"]} >= {first["sampleId"], other["sampleId"]}
    with pytest.raises(ServiceFault, match="performance_conflict"):
        with e.pools.ordinary.begin() as connection:
            performance.observe(connection, **{**parameters, "provider_state": "failed"})


def test_ranker_cannot_add_or_drop_candidates(environment: Environment, decisions: Any) -> None:
    from datetime import UTC, datetime, timedelta
    from uuid import uuid4

    from mycelial.services.settings import ServiceFault
    from tests.integration.test_decisions_postgres import register

    e = environment
    runtime, context = decisions
    performance = PerformanceStore(e.store.store)
    contracts = tuple(
        dict(providerAgentId=str(uuid4()), name="rank", version="1", sha256="b" * 64)
        for _ in range(2)
    )
    reference = register(
        e,
        runtime,
        "ranker",
        repr({"orderedCandidates": [c["providerAgentId"] for c in reversed(contracts)]}),
    )
    e.client.change("custom_handler", reference, 0, command_id=uuid4())
    order = performance.rank(
        runtime,
        uuid4(),
        reference,
        context,
        contracts,
        datetime.now(UTC) + timedelta(seconds=30),
        guard=lambda connection: None,
    )
    assert order == tuple(UUID(c["providerAgentId"]) for c in reversed(contracts))
    malicious = register(e, runtime, "ranker", "{'orderedCandidates': []}")
    e.client.change("custom_handler", malicious, 0, command_id=uuid4())
    with pytest.raises(ServiceFault, match="ranker_unavailable"):
        performance.rank(
            runtime,
            uuid4(),
            malicious,
            context,
            contracts,
            datetime.now(UTC) + timedelta(seconds=30),
            guard=lambda connection: None,
        )


def test_stale_concurrent_selection_cannot_advance_twice(environment: Environment) -> None:
    from concurrent.futures import ThreadPoolExecutor
    from uuid import uuid4

    from mycelial.services.settings import ServiceFault

    e, capability = environment, "race-" + str(uuid4())
    performance = PerformanceStore(e.store.store)
    providers = (uuid4(), uuid4())

    def claim(provider: UUID) -> str:
        try:
            with e.pools.ordinary.begin() as connection:
                performance.used(connection, capability, provider, expected=None)
            return "selected"
        except ServiceFault as error:
            return error.code

    with ThreadPoolExecutor(max_workers=2) as pool:
        outcomes = list(pool.map(claim, providers))
    assert sorted(outcomes) == ["selected", "selection_changed"]
    with e.pools.ordinary.begin() as connection:
        cursor, _ = performance.rotation(connection, capability, providers)
    assert cursor == providers[outcomes.index("selected")]


def test_owner_http_sdk_cli_and_denial(environment: Environment) -> None:
    import argparse
    from dataclasses import replace
    from uuid import uuid4

    from mycelial.services.pagination import PageQuery
    from mycelial.services.performance_cli import execute
    from mycelial.services.performance_client import PerformanceClient
    from mycelial.services.settings import ServiceFault
    from mycelial.services.wire import PageRequest

    e = environment
    client = PerformanceClient(
        e.settings.control_origin, UUID(e.settings.instance_id), e.session, tls=e.fixture.tls
    )
    try:
        page = execute(argparse.Namespace(limit=1, cursor=None), client)
        assert len(page["items"]) == 1 and "nextCursor" in page
        assert page["sampleCount"] >= 2 and page["censored"]
        assert client.samples(PageRequest(1, page["nextCursor"]))["items"] != page["items"]
        with pytest.raises(ServiceFault):
            PerformanceStore(e.store.store).page(
                replace(e.identity, principal_id=uuid4()), PageQuery(PageRequest())
            )
    finally:
        client.close()
    wrong = PerformanceClient(e.settings.control_origin, uuid4(), e.session, tls=e.fixture.tls)
    try:
        with pytest.raises(ServiceFault):
            wrong.samples()
    finally:
        wrong.close()


def test_failed_intent_rolls_back_cursor(environment: Environment) -> None:
    from uuid import uuid4

    e, capability = environment, "rollback-" + str(uuid4())
    performance = PerformanceStore(e.store.store)
    with pytest.raises(RuntimeError, match="intent_failed"):
        with e.pools.ordinary.begin() as connection:
            performance.used(connection, capability, uuid4(), expected=None)
            raise RuntimeError("intent_failed")
    with e.pools.ordinary.begin() as connection:
        assert performance.rotation(connection, capability)[0] is None


@pytest.mark.parametrize(
    "expression,expected",
    [
        ("{'state':'passed','reasonCode':'ok'}", "completed_validated"),
        ("{'state':'failed','reasonCode':'reject'}", "rejected_result"),
        (None, "completed_unverified"),
    ],
)
def test_local_checks_remain_separate_from_provider_completion(
    environment: Environment, checks: Any, expression: str | None, expected: str
) -> None:
    from datetime import UTC, datetime, timedelta
    from uuid import uuid4

    from tests.integration.test_validation_postgres import pin

    e = environment
    validation, _ = pin(e, checks, expression=expression)
    identifier = UUID(validation["validationId"])
    checks[0].execute(identifier)
    binding = validation["binding"]
    now = datetime.now(UTC)
    with e.pools.ordinary.begin() as connection:
        record = PerformanceStore(e.store.store).observe(
            connection,
            contract=binding["contractRef"],
            request=uuid4(),
            provider_state="completed",
            attribution="unknown",
            task=binding["taskRef"],
            requested_at=now - timedelta(seconds=2),
            accepted_at=now - timedelta(seconds=1),
            settled_at=now,
            delete_by=now + timedelta(days=1),
            validation=identifier,
        )
    assert record["providerState"] == "completed" and record["outcome"] == expected
    assert record["attribution"] == "unknown"


def test_policy_decline_and_network_uncertainty_are_not_provider_failures(
    environment: Environment,
) -> None:
    from datetime import UTC, datetime, timedelta
    from uuid import uuid4

    e, now = environment, datetime.now(UTC)
    performance = PerformanceStore(e.store.store)
    for state, attribution, expected in (
        ("declined", "policy", "policy"),
        ("unknown", "provider", "unknown"),
    ):
        with e.pools.ordinary.begin() as connection:
            sample = performance.observe(
                connection,
                contract=dict(
                    providerAgentId=str(uuid4()), name="uncertain", version="1", sha256="c" * 64
                ),
                request=uuid4(),
                provider_state=state,
                attribution=attribution,
                requested_at=now,
                delete_by=now + timedelta(minutes=1),
            )
        assert sample["outcome"] == state and sample["attribution"] == expected


def test_validation_retries_keep_distinct_attempts_without_recounting_transport(
    environment: Environment, checks: Any
) -> None:
    from datetime import UTC, datetime, timedelta
    from uuid import uuid4

    from tests.integration.test_validation_postgres import pin

    e, now = environment, datetime.now(UTC)
    journal, _ = pin(e, checks, expression="1/0")
    identifier, request = UUID(journal["validationId"]), uuid4()
    binding = journal["binding"]
    parameters: dict[str, Any] = dict(
        contract=binding["contractRef"],
        request=request,
        provider_state="completed",
        attribution="unknown",
        task=binding["taskRef"],
        requested_at=now - timedelta(seconds=2),
        accepted_at=now - timedelta(seconds=1),
        settled_at=now,
        delete_by=now + timedelta(days=1),
        validation=identifier,
    )
    performance = PerformanceStore(e.store.store)
    samples = []
    for _ in range(2):
        checks[0].execute(identifier)
        with e.pools.ordinary.begin() as connection:
            sample = performance.observe(connection, **parameters)
            assert performance.observe(connection, **parameters) == sample
            samples.append(sample)
    assert samples[0]["sampleId"] != samples[1]["sampleId"]
    assert samples[0]["validationAttemptId"] != samples[1]["validationAttemptId"]
    assert all(s["reasonCode"] == "execution_error" for s in samples)


@pytest.mark.parametrize("policy_source", ["runtime", "operator"])
def test_shorter_history_policy_hides_samples_without_refreshing_their_clocks(
    environment: Environment,
    policy_source: str,
) -> None:
    import time
    from datetime import UTC, datetime, timedelta
    from uuid import uuid4

    from sqlalchemy import text

    from mycelial.services.pagination import PageQuery
    from mycelial.services.settings import ServiceFault
    from mycelial.services.store import ControlStore
    from mycelial.services.wire import PageRequest

    e, now = environment, datetime.now(UTC)
    parameters: dict[str, Any] = dict(
        contract=dict(providerAgentId=str(uuid4()), name="history", version="1", sha256="d" * 64),
        request=uuid4(),
        provider_state="unknown",
        attribution="unknown",
        requested_at=now,
        delete_by=now + timedelta(hours=1),
    )
    with e.pools.ordinary.begin() as connection:
        original = PerformanceStore(e.store.store).observe(connection, **parameters)
    shorter = PerformanceStore(
        ControlStore(
            e.pools,
            e.settings.model_copy(update={"history_retention_seconds": 1})
            if policy_source == "runtime"
            else e.settings,
        )
    )
    with e.operator.begin() as connection:
        previous = connection.execute(
            text("SELECT history_seconds FROM control.retention_policy WHERE singleton")
        ).scalar_one()
        if policy_source == "operator":
            connection.execute(
                text("UPDATE control.retention_policy SET history_seconds=1 WHERE singleton")
            )
    try:
        time.sleep(1.1)
        page = shorter.page(e.identity, PageQuery(PageRequest(100)))
        assert original["sampleId"] not in {item["sampleId"] for item in page["items"]}
        with pytest.raises(ServiceFault, match="content_expired"):
            with e.pools.ordinary.begin() as connection:
                shorter.observe(connection, **parameters)
    finally:
        with e.operator.begin() as connection:
            connection.execute(
                text(
                    "UPDATE control.retention_policy SET history_seconds=:seconds WHERE singleton"
                ),
                {"seconds": previous},
            )
    if policy_source == "operator":
        page = shorter.page(e.identity, PageQuery(PageRequest(100)))
        assert original["sampleId"] not in {item["sampleId"] for item in page["items"]}
        with pytest.raises(ServiceFault, match="content_expired"):
            with e.pools.ordinary.begin() as connection:
                shorter.observe(connection, **parameters)


def test_original_operator_history_ceiling_survives_raise_without_recreating_sample(
    environment: Environment,
) -> None:
    import time
    from datetime import UTC, datetime, timedelta
    from uuid import uuid4

    from sqlalchemy import text

    from mycelial.services.pagination import PageQuery
    from mycelial.services.settings import ServiceFault
    from mycelial.services.wire import PageRequest

    e, now = environment, datetime.now(UTC)
    performance = PerformanceStore(e.store.store)
    parameters: dict[str, Any] = dict(
        contract=dict(
            providerAgentId=str(uuid4()), name="pinned-history", version="1", sha256="f" * 64
        ),
        request=uuid4(),
        provider_state="unknown",
        attribution="unknown",
        requested_at=now,
        delete_by=now + timedelta(hours=1),
    )
    with e.operator.begin() as connection:
        previous = connection.execute(
            text("SELECT history_seconds FROM control.retention_policy WHERE singleton")
        ).scalar_one()
        connection.execute(
            text("UPDATE control.retention_policy SET history_seconds=2 WHERE singleton")
        )
    try:
        with e.pools.ordinary.begin() as connection:
            sample = performance.observe(connection, **parameters)
    finally:
        with e.operator.begin() as connection:
            connection.execute(
                text(
                    "UPDATE control.retention_policy SET history_seconds=:seconds WHERE singleton"
                ),
                {"seconds": previous},
            )
    assert sample["sampleId"] in {
        item["sampleId"]
        for item in performance.page(e.identity, PageQuery(PageRequest(100)))["items"]
    }
    time.sleep(2.1)
    assert sample["sampleId"] not in {
        item["sampleId"]
        for item in performance.page(e.identity, PageQuery(PageRequest(100)))["items"]
    }
    with pytest.raises(ServiceFault, match="content_expired"):
        with e.pools.ordinary.begin() as connection:
            performance.observe(connection, **parameters)
    with e.pools.ordinary.begin() as connection:
        retained = dict(
            connection.execute(
                text(
                    "SELECT sample_id,lineage,binding_sha256,delete_by "
                    "FROM control.performance_samples WHERE sample_id=:sample"
                ),
                {"sample": UUID(sample["sampleId"])},
            )
            .mappings()
            .one()
        )
        connection.execute(text("SELECT * FROM control.cleanup_expired_payloads(64)")).all()
        cleared = dict(
            connection.execute(
                text("SELECT * FROM control.performance_samples WHERE sample_id=:sample"),
                {"sample": retained["sample_id"]},
            )
            .mappings()
            .one()
        )
        assert cleared.pop("record") is None
        assert cleared == retained
        proof = dict(
            connection.execute(
                text(
                    "SELECT * FROM control.retention_removals "
                    "WHERE kind='performance' AND record_key=:key"
                ),
                {"key": sample["sampleId"]},
            )
            .mappings()
            .one()
        )
        assert proof["delete_by"] <= proof["removed_at"]
        assert proof["payload_bytes_reclaimed"] == 0
        connection.execute(text("SELECT * FROM control.cleanup_expired_payloads(64)")).all()
        assert (
            dict(
                connection.execute(
                    text(
                        "SELECT * FROM control.retention_removals "
                        "WHERE kind='performance' AND record_key=:key"
                    ),
                    {"key": sample["sampleId"]},
                )
                .mappings()
                .one()
            )
            == proof
        )
    assert sample["sampleId"] not in {
        item["sampleId"]
        for item in performance.page(e.identity, PageQuery(PageRequest(100)))["items"]
    }
    with pytest.raises(ServiceFault, match="content_expired"):
        with e.pools.ordinary.begin() as connection:
            performance.observe(connection, **parameters)
    with e.pools.ordinary.begin() as connection:
        assert (
            dict(
                connection.execute(
                    text(
                        "SELECT sample_id,lineage,binding_sha256,delete_by "
                        "FROM control.performance_samples WHERE lineage=:lineage"
                    ),
                    {"lineage": retained["lineage"]},
                )
                .mappings()
                .one()
            )
            == retained
        )
