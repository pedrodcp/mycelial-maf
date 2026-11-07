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
                "completeBy": (now + timedelta(minutes=10)).isoformat(),
            },
            "handlerRef": {"name": "installed", "version": "1", "sha256": "a" * 64},
            "launchProfileRef": {"name": "trusted", "version": "1", "sha256": "b" * 64},
            "contractRef": {"name": "ledger", "version": "1", "sha256": "c" * 64},
            "inputRefs": [],
            "createdAt": now.isoformat(),
            "updatedAt": now.isoformat(),
            "completeBy": (now + timedelta(minutes=10)).isoformat(),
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
                        {"job": job, "allowedAdapters": [reference], "startedAt": now.isoformat()}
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
