"""Qualify the installed broker against real PostgreSQL, membership and HTTPS effects."""

from __future__ import annotations

import hashlib
import json
import os
import platform
from collections.abc import Iterator
from dataclasses import dataclass
from datetime import UTC, datetime, timedelta
from pathlib import Path
from typing import Any
from uuid import UUID, uuid4

import pytest
import rfc8785
from sqlalchemy import Connection, text

from mycelial.broker import OperationManifest, OperationRegistry
from mycelial.broker_http import BrokerHttp
from mycelial.identity.models import AuthenticatedIdentity
from mycelial.policy import definition_reference, parse_policy_toml
from mycelial.services.broker import BrokerContext, ProtectedBroker
from mycelial.services.policy import PolicyStore
from mycelial.services.settings import ServiceFault
from tests.integration.test_live_authority import Environment as AuthorityEnvironment
from tests.integration.test_live_authority import environment as _authority_environment
from tools.broker_fixture import EffectLedger

authority_environment = _authority_environment

pytestmark = [
    pytest.mark.acceptance("A06", "A53", "A66", "A67"),
    pytest.mark.skipif(
        os.environ.get("MYCELIAL_BROKER_INTEGRATION") != "1" or platform.system() != "Linux",
        reason="requires explicit real PostgreSQL/membership/HTTPS broker qualification",
    ),
]


@dataclass
class Environment:
    authority: AuthorityEnvironment
    destination: EffectLedger
    broker: ProtectedBroker
    manifest: OperationManifest
    session: str
    policy: PolicyStore
    job: dict[str, Any]


def context_authority(
    e: AuthorityEnvironment, connection: Connection, session: object
) -> BrokerContext:
    """Stand in only for ticket 14's unavailable authenticated worker-session registry.

    The explicit harness uses operator-controlled, durable jobs and an opaque
    session whose hash is stored privately. No body assertion creates authority.
    """
    if type(session) is not str:
        raise ServiceFault("unauthenticated", 401)
    row = connection.execute(
        text("SELECT record FROM payload.compatibility_broker_jobs WHERE session_sha256=:sha"),
        {"sha": hashlib.sha256(session.encode()).hexdigest()},
    ).scalar_one_or_none()
    if row is None:
        raise ServiceFault("unauthenticated", 401)
    return BrokerContext(
        job=row["job"],
        identity=AuthenticatedIdentity(
            UUID(int=301), UUID(e.agent_settings.instance_id), "harness", "fresh"
        ),
        peer_agent=UUID(e.fixture.second_agent_id),
        allowed_adapters=tuple(row["allowedAdapters"]),
        trusted_facts={"/data/classification": "internal"},
        authority_started_at=datetime.fromisoformat(row["startedAt"]),
    )


@pytest.fixture(scope="module")
def environment(
    authority_environment: AuthorityEnvironment, tmp_path_factory: pytest.TempPathFactory
) -> Iterator[Environment]:
    e = authority_environment
    with EffectLedger(tmp_path_factory.mktemp("broker-ledger")) as destination:
        manifest = OperationManifest(
            name="effect-ledger",
            version="1",
            origin=destination.origin,
            method="POST",
            path_families=("/effects/",),
            input_schema={
                "type": "object",
                "required": ["amount"],
                "properties": {"amount": {"type": "integer", "minimum": 1}},
                "additionalProperties": False,
            },
            output_schema={
                "type": "object",
                "required": ["applied"],
                "properties": {"applied": {"const": True}},
                "additionalProperties": False,
            },
            secret_handle="ledger",  # noqa: S106 - public handle, not a credential value.
            retry_safety="no_automatic_repeat",
            private_addresses=("127.0.0.1", "::1"),
        )
        registry = OperationRegistry((manifest,))
        reference = definition_reference(manifest.model_dump(mode="json"))
        session = uuid4().hex
        now = datetime.now(UTC)
        job = {
            "jobId": str(uuid4()),
            "agentId": e.agent_settings.instance_id,
            "attemptId": str(uuid4()),
            "generation": 1,
            "role": "capability",
            "state": "running",
            "context": {
                "kind": "task",
                "taskRef": {"agentId": e.agent_settings.instance_id, "taskId": str(uuid4())},
                "rootGoalRef": {"agentId": e.fixture.second_agent_id, "goalId": str(uuid4())},
                "requestId": str(uuid4()),
                "operationId": str(uuid4()),
                "completeBy": (now + timedelta(minutes=10)).isoformat().replace("+00:00", "Z"),
            },
            "handlerRef": {"name": "installed", "version": "1", "sha256": "a" * 64},
            "launchProfileRef": {"name": "trusted", "version": "1", "sha256": "b" * 64},
            "contractRef": {
                "providerAgentId": e.agent_settings.instance_id,
                "name": "ledger",
                "version": "1",
                "sha256": "c" * 64,
            },
            "inputRefs": [],
            "createdAt": now.isoformat().replace("+00:00", "Z"),
            "updatedAt": now.isoformat().replace("+00:00", "Z"),
            "completeBy": (now + timedelta(minutes=10)).isoformat().replace("+00:00", "Z"),
        }
        with e.operator.begin() as connection:
            connection.execute(
                text(
                    "UPDATE control.principals SET "
                    "scopes=array_append(scopes,'owner:policy:manage') "
                    "WHERE principal_id=:id"
                ),
                {"id": UUID(int=301)},
            )
            connection.execute(
                text(
                    "CREATE TABLE payload.compatibility_broker_jobs("
                    "session_sha256 text PRIMARY KEY,record jsonb NOT NULL)"
                )
            )
            # The operator grants only reads; runtime cannot mint or replace sessions.
            role = connection.dialect.identifier_preparer.quote(e.agent_settings.database.role)
            connection.exec_driver_sql(
                f"GRANT SELECT ON payload.compatibility_broker_jobs TO {role}"
            )
            connection.execute(
                text(
                    "INSERT INTO payload.compatibility_broker_jobs "
                    "VALUES (:sha,CAST(:record AS jsonb))"
                ),
                {
                    "sha": hashlib.sha256(session.encode()).hexdigest(),
                    "record": json.dumps(
                        {
                            "job": job,
                            "allowedAdapters": [reference],
                            "startedAt": now.isoformat().replace("+00:00", "Z"),
                        }
                    ),
                },
            )
        policy_store = PolicyStore(e.authority.store)
        body = parse_policy_toml(Path("docs/contracts/v1/policy-example.toml").read_bytes())
        body.update(
            name=f"broker-{uuid4().hex}",
            ownerId=e.agent_settings.owner_id,
            agentId=e.agent_settings.instance_id,
        )
        body["rules"] = [
            {
                "ruleId": "execute",
                "operations": ["action.execute"],
                "effect": "allow",
                "reasonCode": "allowed",
                "when": {
                    "fact": "/data/classification",
                    "op": "eq",
                    "valueType": "string",
                    "value": "internal",
                },
            }
        ]
        identity = AuthenticatedIdentity(
            UUID(int=301), UUID(e.agent_settings.instance_id), "harness", "fresh"
        )
        policy_store.register(
            identity, rfc8785.dumps({"commandId": str(uuid4()), "kind": "policy", "body": body})
        )
        policy_store.change(
            identity,
            rfc8785.dumps(
                {
                    "commandId": str(uuid4()),
                    "expectedRevision": 0,
                    "kind": "policy",
                    "definitionRef": definition_reference(body),
                    "command": "activate",
                }
            ),
        )
        http = BrokerHttp(tls=destination.tls)
        broker = ProtectedBroker(
            e.authority.store,
            registry,
            http,
            authority=e.gate,
            context_authority=lambda connection, value: context_authority(e, connection, value),
            secret_resolver=lambda handle: "synthetic-secret" if handle == "ledger" else None,
            compatibility_only=True,
        )
        try:
            yield Environment(e, destination, broker, manifest, session, policy_store, job)
        finally:
            http.close()


def test_durable_intent_single_claim_and_lost_reply_never_repeat_effect(
    environment: Environment,
) -> None:
    e = environment
    reference = definition_reference(e.manifest.model_dump(mode="json"))
    key = uuid4().hex
    first = e.broker.execute(e.session, key, reference, "/effects/lost", {"amount": 1})
    assert first.intent["state"] == "uncertain"
    assert first.receipt is not None and first.receipt["effectState"] == "unknown"
    assert e.destination.effects == [{"amount": 1}]
    assert e.broker.execute(e.session, key, reference, "/effects/lost", {"amount": 1}) == first
    assert e.broker.inspect(e.session, UUID(first.intent["actionId"])) == first
    assert e.destination.effects == [{"amount": 1}]
    with pytest.raises(ServiceFault, match="conflict"):
        e.broker.execute(e.session, key, reference, "/effects/lost", {"amount": 2})
    assert e.destination.effects == [{"amount": 1}]


def test_success_and_invalid_sessions_or_schema_keep_effects_separate(
    environment: Environment,
) -> None:
    e = environment
    reference = definition_reference(e.manifest.model_dump(mode="json"))
    before = list(e.destination.effects)
    for session, parameters in (("forged-session", {"amount": 2}), (e.session, {"amount": 0})):
        with pytest.raises(ServiceFault):
            e.broker.execute(session, uuid4().hex, reference, "/effects/add", parameters)
    with pytest.raises(ServiceFault, match="action_context_changed"):
        e.broker.execute(
            e.session, uuid4().hex, reference, "/effects/add", {"amount": 2}, purpose="cleanup"
        )
    assert e.destination.effects == before
    result = e.broker.execute(e.session, uuid4().hex, reference, "/effects/add", {"amount": 2})
    assert result.receipt is not None and result.receipt["outcome"] == "succeeded"
    assert result.receipt["effectState"] == "unknown"
    assert result.result == {"applied": True}
    assert e.destination.effects == before + [{"amount": 2}]


def test_new_broker_and_replacement_job_return_retained_action_without_redispatch(
    environment: Environment,
) -> None:
    e = environment
    reference = definition_reference(e.manifest.model_dump(mode="json"))
    key = uuid4().hex
    before = list(e.destination.effects)
    result = e.broker.execute(e.session, key, reference, "/effects/lost", {"amount": 3})
    with e.authority.operator.begin() as connection:
        previous = connection.execute(
            text("SELECT record FROM payload.compatibility_broker_jobs")
        ).scalar_one()
        changed = json.loads(json.dumps(previous))
        changed["job"].update(jobId=str(uuid4()), generation=2)
        connection.execute(
            text("UPDATE payload.compatibility_broker_jobs SET record=CAST(:body AS jsonb)"),
            {"body": json.dumps(changed)},
        )
    http = BrokerHttp(tls=e.destination.tls)
    fresh = make_broker(e, http)
    try:
        assert fresh.execute(e.session, key, reference, "/effects/lost", {"amount": 3}) == result
        assert fresh.inspect(e.session, UUID(result.intent["actionId"])) == result
        assert e.destination.effects == before + [{"amount": 3}]
    finally:
        http.close()
        with e.authority.operator.begin() as connection:
            connection.execute(
                text("UPDATE payload.compatibility_broker_jobs SET record=CAST(:body AS jsonb)"),
                {"body": json.dumps(previous)},
            )


def make_broker(e: Environment, http: BrokerHttp) -> ProtectedBroker:
    """Create a new installed broker with no retained per-action memory."""
    return ProtectedBroker(
        e.authority.authority.store,
        e.broker.registry,
        http,
        authority=e.authority.gate,
        context_authority=lambda connection, value: context_authority(
            e.authority, connection, value
        ),
        secret_resolver=lambda handle: "synthetic-secret" if handle == "ledger" else None,
        compatibility_only=True,
    )


def test_missing_or_substituted_restored_body_never_reopens_a_claim(
    environment: Environment,
) -> None:
    e = environment
    reference = definition_reference(e.manifest.model_dump(mode="json"))
    key = uuid4().hex
    before = list(e.destination.effects)
    result = e.broker.execute(e.session, key, reference, "/effects/add", {"amount": 4})
    identifier = UUID(result.intent["actionId"])
    with e.authority.operator.begin() as connection:
        previous = (
            connection.execute(
                text("SELECT body,result FROM payload.broker_actions WHERE action_id=:id"),
                {"id": identifier},
            )
            .mappings()
            .one()
        )
        connection.execute(
            text("UPDATE payload.broker_actions SET body='{}'::jsonb WHERE action_id=:id"),
            {"id": identifier},
        )
    try:
        with pytest.raises(ServiceFault, match="action_body_unavailable"):
            e.broker.execute(e.session, key, reference, "/effects/add", {"amount": 4})
        with e.authority.operator.begin() as connection:
            connection.execute(
                text("DELETE FROM payload.broker_actions WHERE action_id=:id"), {"id": identifier}
            )
        with pytest.raises(ServiceFault, match="action_body_unavailable"):
            e.broker.execute(e.session, key, reference, "/effects/add", {"amount": 4})
        assert e.destination.effects == before + [{"amount": 4}]
    finally:
        with e.authority.operator.begin() as connection:
            connection.execute(
                text(
                    "INSERT INTO payload.broker_actions(action_id,body,result) "
                    "VALUES (:id,CAST(:body AS jsonb),CAST(:result AS jsonb))"
                ),
                {
                    "id": identifier,
                    "body": json.dumps(previous["body"]),
                    "result": json.dumps(previous["result"]),
                },
            )


def test_overlapping_submissions_share_one_durable_action_and_one_effect(
    environment: Environment,
) -> None:
    from concurrent.futures import ThreadPoolExecutor

    from tools.broker_fixture import GateHttp

    e = environment
    reference = definition_reference(e.manifest.model_dump(mode="json"))
    key = uuid4().hex
    before = list(e.destination.effects)
    http = GateHttp(tls=e.destination.tls)
    broker = make_broker(e, http)
    try:
        with ThreadPoolExecutor(max_workers=1) as workers:
            first = workers.submit(
                broker.execute, e.session, key, reference, "/effects/add", {"amount": 5}
            )
            try:
                assert http.entered.wait(10)
                second = e.broker.execute(e.session, key, reference, "/effects/add", {"amount": 5})
                assert second.intent["state"] == "uncertain" and second.receipt is None
                assert e.destination.effects == before
            finally:
                http.released.set()
            finished = first.result(timeout=15)
        assert second.intent["actionId"] == finished.intent["actionId"]
        assert e.destination.effects == before + [{"amount": 5}]
        assert (
            e.broker.execute(e.session, key, reference, "/effects/add", {"amount": 5}) == finished
        )
    finally:
        http.released.set()
        http.close()


def activate_policy(e: Environment, effect: str) -> None:
    """Use the installed owner API to change current policy during a held dispatch."""
    identity = AuthenticatedIdentity(
        UUID(int=301), UUID(e.authority.agent_settings.instance_id), "harness", "fresh"
    )
    with e.authority.pools.control.begin() as connection:
        current, body = e.policy.current(connection, "policy")
    body["name"] = f"broker-{uuid4().hex}"
    body["rules"][0]["effect"] = effect
    e.policy.register(
        identity, rfc8785.dumps({"commandId": str(uuid4()), "kind": "policy", "body": body})
    )
    e.policy.change(
        identity,
        rfc8785.dumps(
            {
                "commandId": str(uuid4()),
                "expectedRevision": current["revision"],
                "kind": "policy",
                "definitionRef": definition_reference(body),
                "command": "activate",
            }
        ),
    )


@pytest.mark.parametrize(
    "withdrawal", ["policy", "approval", "job_generation", "deadline", "principal"]
)
def test_live_authority_withdrawal_after_claim_stops_http_dispatch(
    environment: Environment, withdrawal: str
) -> None:
    from concurrent.futures import ThreadPoolExecutor

    from tools.broker_fixture import GateHttp

    e = environment
    reference = definition_reference(e.manifest.model_dump(mode="json"))
    before = list(e.destination.effects)
    with e.authority.operator.begin() as connection:
        previous = connection.execute(
            text("SELECT record FROM payload.compatibility_broker_jobs")
        ).scalar_one()
    http = GateHttp(tls=e.destination.tls)
    broker = make_broker(e, http)
    try:
        with ThreadPoolExecutor(max_workers=1) as workers:
            pending = workers.submit(
                broker.execute, e.session, uuid4().hex, reference, "/effects/add", {"amount": 6}
            )
            try:
                assert http.entered.wait(10)
                if withdrawal in {"policy", "approval"}:
                    activate_policy(e, "deny" if withdrawal == "policy" else "require_approval")
                else:
                    changed = json.loads(json.dumps(previous))
                    if withdrawal == "job_generation":
                        changed["job"]["generation"] += 1
                    if withdrawal == "deadline":
                        changed["job"]["completeBy"] = (
                            (datetime.now(UTC) - timedelta(seconds=1))
                            .isoformat()
                            .replace("+00:00", "Z")
                        )
                    with e.authority.operator.begin() as connection:
                        if withdrawal == "principal":
                            connection.execute(
                                text(
                                    "UPDATE control.principals SET enabled=false "
                                    "WHERE principal_id=:id"
                                ),
                                {"id": UUID(int=301)},
                            )
                        else:
                            connection.execute(
                                text(
                                    "UPDATE payload.compatibility_broker_jobs "
                                    "SET record=CAST(:body AS jsonb)"
                                ),
                                {"body": json.dumps(changed)},
                            )
            finally:
                http.released.set()
            record = pending.result(timeout=15)
        assert (
            record.receipt is not None and record.receipt["effectState"] == "confirmed_not_applied"
        )
        assert e.destination.effects == before
    finally:
        http.released.set()
        http.close()
        with e.authority.operator.begin() as connection:
            connection.execute(
                text("UPDATE control.principals SET enabled=true WHERE principal_id=:id"),
                {"id": UUID(int=301)},
            )
            connection.execute(
                text("UPDATE payload.compatibility_broker_jobs SET record=CAST(:body AS jsonb)"),
                {"body": json.dumps(previous)},
            )
        if withdrawal in {"policy", "approval"}:
            activate_policy(e, "allow")
