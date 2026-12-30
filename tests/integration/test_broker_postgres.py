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
from mycelial.services.broker import BrokerContext, BrokerRecord, ProtectedBroker
from mycelial.services.origins import OriginStore
from mycelial.services.policy import PolicyStore
from mycelial.services.recovery_records import complete_record
from mycelial.services.settings import ServiceFault
from mycelial.services.store import ControlStore
from tests.integration.test_live_authority import Environment as AuthorityEnvironment
from tests.integration.test_live_authority import environment as _authority_environment
from tools.broker_fixture import EffectLedger
from tools.restore_successor_fixture import close_gate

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
        allowed_content_refs=tuple(row.get("allowedContentRefs", [])),
    )


class RegisteredBrokerHarness(ProtectedBroker):
    """Provision real owner-registered values at the installed application seam."""

    owner_environment: AuthorityEnvironment

    def execute(
        self,
        session: object,
        action_key: str,
        adapter_ref: dict[str, str],
        path: str,
        parameters: Any,
        *,
        purpose: str = "work",
        parameters_ref: dict[str, Any] | None = None,
    ) -> BrokerRecord:
        try:
            return super().execute(
                session,
                action_key,
                adapter_ref,
                path,
                parameters,
                purpose=purpose,
                parameters_ref=parameters_ref,
            )
        except ServiceFault as error:
            if error.code != "registered_content_required" or parameters_ref is not None:
                raise
        e = self.owner_environment
        identity = AuthenticatedIdentity(
            UUID(int=301), UUID(e.agent_settings.instance_id), "harness", "fresh"
        )
        content = OriginStore(self.store).register_original(
            identity,
            uuid4(),
            rfc8785.dumps(parameters),
            classification="internal",
            delete_by=datetime.now(UTC) + timedelta(minutes=10),
            allow_minimal_control=True,
        )
        reference = dict(
            ownerAgentId=e.agent_settings.instance_id,
            artifactId=str(content.artifact_id),
            sha256=content.origin_ref["sha256"],
        )
        with e.operator.begin() as connection:
            row = connection.execute(
                text(
                    "SELECT record FROM payload.compatibility_broker_jobs "
                    "WHERE session_sha256=:sha FOR UPDATE"
                ),
                {"sha": hashlib.sha256(str(session).encode()).hexdigest()},
            ).scalar_one()
            row.setdefault("allowedContentRefs", []).append(reference)
            connection.execute(
                text(
                    "UPDATE payload.compatibility_broker_jobs SET record=CAST(:body AS jsonb) "
                    "WHERE session_sha256=:sha"
                ),
                {"sha": hashlib.sha256(str(session).encode()).hexdigest(), "body": json.dumps(row)},
            )
        return super().execute(
            session,
            action_key,
            adapter_ref,
            path,
            parameters,
            purpose=purpose,
            parameters_ref=reference,
        )


def result_retainer(e: AuthorityEnvironment) -> Any:
    """Retain an exact response as a real owner-derived result outside broker locks."""

    def retain(
        data: bytes, references: tuple[dict[str, Any], ...], until: datetime
    ) -> dict[str, Any]:
        identity = AuthenticatedIdentity(
            UUID(int=301), UUID(e.agent_settings.instance_id), "harness", "fresh"
        )
        content = OriginStore(e.authority.store).register_derived(
            identity,
            uuid4(),
            data,
            sources=tuple(UUID(ref["artifactId"]) for ref in references),
            classification="internal",
            delete_by=until,
            content_class="result",
            allow_minimal_control=True,
        )
        return dict(
            ownerAgentId=e.agent_settings.instance_id,
            artifactId=str(content.artifact_id),
            sha256=content.origin_ref["sha256"],
        )

    return retain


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
                    "scopes=array_append(array_append(scopes,'owner:policy:manage'),"
                    "'owner:artifact:manage') "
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
        broker = RegisteredBrokerHarness(
            e.authority.store,
            registry,
            http,
            authority=e.gate,
            context_authority=lambda connection, value: context_authority(e, connection, value),
            secret_resolver=lambda handle: "synthetic-secret" if handle == "ledger" else None,
            compatibility_only=True,
            retain_result=result_retainer(e),
        )
        broker.owner_environment = e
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
        fresh.registry = OperationRegistry((e.manifest.model_copy(update={"version": "2"}),))
        assert fresh.execute(e.session, key, reference, "/effects/lost", {"amount": 3}) == result
        assert e.destination.effects == before + [{"amount": 3}]
    finally:
        http.close()
        with e.authority.operator.begin() as connection:
            connection.execute(
                text("UPDATE payload.compatibility_broker_jobs SET record=CAST(:body AS jsonb)"),
                {"body": json.dumps(previous)},
            )


def make_broker(
    e: Environment, http: BrokerHttp, *, store: ControlStore | None = None
) -> ProtectedBroker:
    """Create a new installed broker with no retained per-action memory."""
    broker = RegisteredBrokerHarness(
        store or e.authority.authority.store,
        e.broker.registry,
        http,
        authority=e.authority.gate,
        context_authority=lambda connection, value: context_authority(
            e.authority, connection, value
        ),
        secret_resolver=lambda handle: "synthetic-secret" if handle == "ledger" else None,
        compatibility_only=True,
        retain_result=result_retainer(e.authority),
    )
    broker.owner_environment = e.authority
    return broker


def capture_gap(store: ControlStore) -> bool:
    """Read the permanent mark that refuses all later dependent use."""
    with store.pools.ordinary.begin() as connection:
        return bool(
            connection.execute(
                text("SELECT capture_gap FROM control.retention_health WHERE singleton")
            ).scalar_one()
        )


def test_result_that_expires_while_it_is_saved_leaves_no_capture_gap(
    environment: Environment, monkeypatch: pytest.MonkeyPatch
) -> None:
    e = environment
    store = e.authority.authority.store
    broker = make_broker(e, BrokerHttp(tls=e.destination.tls))
    ref = definition_reference(e.manifest.model_dump(mode="json"))

    def expired(store: Any, connection: Any, kind: Any, *args: Any, **kwargs: Any) -> Any:
        if kind == "broker_result":
            raise ServiceFault("content_expired", 410)
        return complete_record(store, connection, kind, *args, **kwargs)

    with monkeypatch.context() as late:
        late.setattr("mycelial.services.broker.complete_record", expired)
        record = broker.execute(
            e.session, "expires-" + uuid4().hex, ref, "/effects/role", {"amount": 831}
        )
    assert record.receipt is not None and record.receipt["outcome"] == "succeeded"
    assert not record.result_available
    assert not capture_gap(store)
    assert broker.execute(
        e.session, "next-" + uuid4().hex, ref, "/effects/role", {"amount": 832}
    ).result_available


@pytest.mark.parametrize("delay_retention", [False, True])
def test_result_journal_role_expires_even_when_retainer_registers_knowledge(
    environment: Environment,
    delay_retention: bool,
) -> None:
    import time

    e = environment
    original = e.authority.authority.store
    configured = ControlStore(
        original.pools, original.settings.model_copy(update={"result_retention_seconds": 3})
    )
    http = BrokerHttp(tls=e.destination.tls)
    owner = AuthenticatedIdentity(
        UUID(int=301), UUID(e.authority.agent_settings.instance_id), "harness", "fresh"
    )

    def retain_as_knowledge(
        data: bytes, references: tuple[dict[str, Any], ...], until: datetime
    ) -> dict[str, Any]:
        if delay_retention:
            time.sleep(3.1)
        content = OriginStore(original).register_derived(
            owner,
            uuid4(),
            data,
            sources=tuple(UUID(ref["artifactId"]) for ref in references),
            classification="internal",
            content_class="knowledge",
            delete_by=datetime.now(UTC) + timedelta(seconds=30),
            allow_minimal_control=True,
        )
        return dict(
            ownerAgentId=original.settings.instance_id,
            artifactId=str(content.artifact_id),
            sha256=content.origin_ref["sha256"],
        )

    try:
        broker = make_broker(e, http, store=configured)
        broker.retain_result = retain_as_knowledge
        key = "role-result-" + uuid4().hex
        ref = definition_reference(e.manifest.model_dump(mode="json"))
        before = len(e.destination.effects)
        record = broker.execute(e.session, key, ref, "/effects/role", {"amount": 829})
        assert record.result_available is not delay_retention
        action = UUID(record.intent["actionId"])
        if not delay_retention:
            time.sleep(3.1)
        restored = make_broker(e, http)
        expired = restored.execute(e.session, key, ref, "/effects/role", {"amount": 829})
        assert not expired.result_available
        assert expired.receipt == record.receipt
        assert len(e.destination.effects) == before + 1
        if delay_retention:
            # The late optional result is dropped, so the next action stays available.
            assert not capture_gap(original)
            following = "after-late-" + uuid4().hex
            assert restored.execute(
                e.session, following, ref, "/effects/role", {"amount": 830}
            ).result_available
            return
        with original.pools.ordinary.begin() as connection:
            candidate = (
                connection.execute(
                    text(
                        "SELECT source_known,delete_by<=clock_timestamp() AS expired "
                        "FROM control.retention_candidates() "
                        "WHERE kind='broker_action' AND record_key=:key"
                    ),
                    {"key": str(action)},
                )
                .mappings()
                .one()
            )
            assert candidate["source_known"] and candidate["expired"]
            control_before = dict(
                connection.execute(
                    text(
                        "SELECT claim_id,claimed_at,state,receipt,response_status,result_sha256 "
                        "FROM control.broker_actions WHERE action_id=:id"
                    ),
                    {"id": action},
                )
                .mappings()
                .one()
            )
            assert control_before["claim_id"] is not None
            connection.execute(text("SELECT * FROM control.cleanup_expired_payloads(64)")).all()
            assert (
                connection.execute(
                    text("SELECT count(*) FROM payload.broker_actions WHERE action_id=:id"),
                    {"id": action},
                ).scalar_one()
                == 0
            )
            assert (
                dict(
                    connection.execute(
                        text(
                            "SELECT claim_id,claimed_at,state,receipt,response_status,"
                            "result_sha256 "
                            "FROM control.broker_actions WHERE action_id=:id"
                        ),
                        {"id": action},
                    )
                    .mappings()
                    .one()
                )
                == control_before
            )
            proof = dict(
                connection.execute(
                    text(
                        "SELECT * FROM control.retention_removals "
                        "WHERE kind='broker_action' AND record_key=:key"
                    ),
                    {"key": str(action)},
                )
                .mappings()
                .one()
            )
            assert proof["delete_by"] <= proof["removed_at"]
            connection.execute(text("SELECT * FROM control.cleanup_expired_payloads(64)")).all()
            assert (
                dict(
                    connection.execute(
                        text(
                            "SELECT * FROM control.retention_removals "
                            "WHERE kind='broker_action' AND record_key=:key"
                        ),
                        {"key": str(action)},
                    )
                    .mappings()
                    .one()
                )
                == proof
            )
        cleaned = restored.execute(e.session, key, ref, "/effects/role", {"amount": 829})
        assert not cleaned.content_available and not cleaned.result_available
        assert cleaned.receipt == record.receipt
        assert restored.inspect(e.session, action) == cleaned
        assert len(e.destination.effects) == before + 1
    finally:
        http.close()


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
    "withdrawal", ["policy", "approval", "job_generation", "deadline", "principal", "restored"]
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
                        if withdrawal == "restored":
                            # A restored agent with no open class; the claim came before.
                            close_gate(connection)
                        elif withdrawal == "principal":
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
            connection.execute(text("DELETE FROM control.restore_state"))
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


def activate_completion_limit(e: Environment, seconds: int) -> None:
    """Activate a tighter desired deadline without changing an existing task's start."""
    from mycelial.limits import reference_limits
    from mycelial.services.pagination import PageQuery
    from mycelial.services.wire import PageRequest

    identity = AuthenticatedIdentity(
        UUID(int=301), UUID(e.authority.agent_settings.instance_id), "harness", "fresh"
    )
    page = e.policy.activations(identity, PageQuery(PageRequest(limit=25)))
    revision = next(
        (
            item["revision"]
            for item in page["items"]
            if item["kind"] == "limits" and item["state"] == "active"
        ),
        0,
    )
    body = reference_limits()
    body.update(name=f"broker-limits-{uuid4().hex}", completionSeconds=seconds)
    e.policy.register(
        identity, rfc8785.dumps({"commandId": str(uuid4()), "kind": "limits", "body": body})
    )
    e.policy.change(
        identity,
        rfc8785.dumps(
            {
                "commandId": str(uuid4()),
                "expectedRevision": revision,
                "kind": "limits",
                "definitionRef": definition_reference(body),
                "command": "activate",
            }
        ),
    )


def test_tighter_limits_after_claim_use_original_context_start(environment: Environment) -> None:
    from concurrent.futures import ThreadPoolExecutor

    from tools.broker_fixture import GateHttp

    e = environment
    reference = definition_reference(e.manifest.model_dump(mode="json"))
    before = list(e.destination.effects)
    with e.authority.operator.begin() as connection:
        previous = connection.execute(
            text("SELECT record FROM payload.compatibility_broker_jobs")
        ).scalar_one()
        changed = json.loads(json.dumps(previous))
        changed["startedAt"] = (
            (datetime.now(UTC) - timedelta(seconds=120)).isoformat().replace("+00:00", "Z")
        )
        connection.execute(
            text("UPDATE payload.compatibility_broker_jobs SET record=CAST(:body AS jsonb)"),
            {"body": json.dumps(changed)},
        )
    http = GateHttp(tls=e.destination.tls)
    broker = make_broker(e, http)
    try:
        with ThreadPoolExecutor(max_workers=1) as workers:
            pending = workers.submit(
                broker.execute, e.session, uuid4().hex, reference, "/effects/add", {"amount": 7}
            )
            try:
                assert http.entered.wait(10)
                activate_completion_limit(e, 60)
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
        activate_completion_limit(e, 600)
        with e.authority.operator.begin() as connection:
            connection.execute(
                text("UPDATE payload.compatibility_broker_jobs SET record=CAST(:body AS jsonb)"),
                {"body": json.dumps(previous)},
            )


def test_inspection_preserves_canonical_utc_under_database_session_timezone(
    environment: Environment,
) -> None:
    e = environment
    reference = definition_reference(e.manifest.model_dump(mode="json"))
    original = e.broker.execute(e.session, uuid4().hex, reference, "/effects/add", {"amount": 8})

    def paris_context(connection: Connection, session: object) -> BrokerContext:
        context = context_authority(e.authority, connection, session)
        connection.exec_driver_sql("SET LOCAL TIME ZONE 'Europe/Paris'")
        return context

    http = BrokerHttp(tls=e.destination.tls)
    alternate = ProtectedBroker(
        e.authority.authority.store,
        e.broker.registry,
        http,
        context_authority=paris_context,
        compatibility_only=True,
    )
    try:
        assert alternate.inspect(e.session, UUID(original.intent["actionId"])) == original
    finally:
        http.close()


def test_malformed_standalone_response_never_becomes_successful_json(
    environment: Environment,
) -> None:
    e = environment
    reference = definition_reference(e.manifest.model_dump(mode="json"))
    before = list(e.destination.effects)
    record = e.broker.execute(
        e.session, uuid4().hex, reference, "/effects/malformed", {"amount": 9}
    )
    assert record.receipt is not None and record.receipt["outcome"] == "unknown"
    assert record.receipt["effectState"] == "unknown" and record.result is None
    assert e.destination.effects == before + [{"amount": 9}]


def test_default_boundary_is_closed_and_http_failure_keeps_effect_unknown(
    environment: Environment,
) -> None:
    e = environment
    reference = definition_reference(e.manifest.model_dump(mode="json"))
    before = list(e.destination.effects)
    disabled = ProtectedBroker(e.authority.authority.store, e.broker.registry, e.broker.http)
    with pytest.raises(ServiceFault, match="execution_boundary_unavailable"):
        disabled.execute(e.session, uuid4().hex, reference, "/effects/add", {"amount": 10})
    assert e.destination.effects == before
    key = uuid4().hex
    record = e.broker.execute(e.session, key, reference, "/effects/failed", {"amount": 10})
    assert record.receipt is not None and record.receipt["outcome"] == "failed"
    assert record.receipt["effectState"] == "unknown"
    assert e.broker.execute(e.session, key, reference, "/effects/failed", {"amount": 10}) == record
    assert e.destination.effects == before + [{"amount": 10}]


def test_membership_suspension_after_claim_prevents_the_effect(environment: Environment) -> None:
    from concurrent.futures import ThreadPoolExecutor

    from mycelial.services.network_client import NetworkClient
    from tools.broker_fixture import GateHttp
    from tools.network_fixture import NETWORK_ID

    e = environment
    own = UUID(e.authority.fixture.agent_id)
    revision = e.authority.agent.status([own])["members"][0]["revision"]
    reference = definition_reference(e.manifest.model_dump(mode="json"))
    before = list(e.destination.effects)
    http = GateHttp(tls=e.destination.tls)
    broker = make_broker(e, http)
    suspended = False
    try:
        with e.authority.fixture.admin_login() as login:
            admin = NetworkClient(
                e.authority.network_settings.control_origin,
                UUID(NETWORK_ID),
                login,
                tls=e.authority.fixture.tls,
            )
            try:
                with ThreadPoolExecutor(max_workers=1) as workers:
                    pending = workers.submit(
                        broker.execute,
                        e.session,
                        uuid4().hex,
                        reference,
                        "/effects/add",
                        {"amount": 11},
                    )
                    try:
                        assert http.entered.wait(10)
                        admin.suspend(own, revision, "suspended", command_id=uuid4())
                        suspended = True
                    finally:
                        http.released.set()
                    record = pending.result(timeout=15)
                assert (
                    record.receipt is not None
                    and record.receipt["effectState"] == "confirmed_not_applied"
                )
                assert e.destination.effects == before
            finally:
                if suspended:
                    admin.approve(own, revision + 1, "reviewed", command_id=uuid4())
                admin.close()
    finally:
        http.released.set()
        http.close()


def test_after_effect_crash_retains_a_non_reclaimable_unknown_claim(
    environment: Environment,
) -> None:
    from collections.abc import Callable

    from mycelial.broker_http import BrokerResponse, SendAuthority

    class CrashAfterResponse(BrokerHttp):
        def send(
            self,
            manifest: OperationManifest,
            path: str,
            content: bytes,
            authority_ends: datetime,
            before_send: Callable[[], SendAuthority],
        ) -> BrokerResponse:
            super().send(manifest, path, content, authority_ends, before_send)
            raise SystemExit("synthetic_after_effect_crash")

    e = environment
    reference = definition_reference(e.manifest.model_dump(mode="json"))
    key = uuid4().hex
    before = list(e.destination.effects)
    http = CrashAfterResponse(tls=e.destination.tls)
    try:
        with pytest.raises(SystemExit, match="synthetic_after_effect_crash"):
            make_broker(e, http).execute(e.session, key, reference, "/effects/add", {"amount": 12})
    finally:
        http.close()
    retained = e.broker.execute(e.session, key, reference, "/effects/add", {"amount": 12})
    assert retained.intent["state"] == "uncertain" and retained.receipt is None
    assert e.destination.effects == before + [{"amount": 12}]


def test_storage_quota_denial_rolls_back_before_any_effect(environment: Environment) -> None:
    from mycelial.services.store import CONTROL_LIMIT

    e = environment
    reference = definition_reference(e.manifest.model_dump(mode="json"))
    key = uuid4().hex
    before = list(e.destination.effects)
    with e.authority.operator.begin() as connection:
        previous = connection.execute(
            text("SELECT control_bytes FROM control.storage_usage")
        ).scalar_one()
        connection.execute(
            text("UPDATE control.storage_usage SET control_bytes=:full"),
            {"full": CONTROL_LIMIT - 1000},
        )
    try:
        with pytest.raises(ServiceFault, match="rate_limited"):
            e.broker.execute(e.session, key, reference, "/effects/add", {"amount": 13})
        assert e.destination.effects == before
    finally:
        with e.authority.operator.begin() as connection:
            connection.execute(
                text("UPDATE control.storage_usage SET control_bytes=:previous"),
                {"previous": previous},
            )
    e.broker.execute(e.session, key, reference, "/effects/add", {"amount": 13})
    assert e.destination.effects == before + [{"amount": 13}]


def test_unbound_parameter_values_cannot_create_a_protected_effect(
    environment: Environment,
) -> None:
    e = environment
    plain = ProtectedBroker(
        e.authority.authority.store,
        e.broker.registry,
        e.broker.http,
        authority=e.authority.gate,
        context_authority=lambda connection, supplied: context_authority(
            e.authority, connection, supplied
        ),
        compatibility_only=True,
    )
    before = list(e.destination.effects)
    with pytest.raises(ServiceFault, match="registered_content_required"):
        plain.execute(
            e.session,
            uuid4().hex,
            definition_reference(e.manifest.model_dump(mode="json")),
            "/effects/add",
            {"amount": 777},
        )
    assert e.destination.effects == before


def test_registered_reference_does_not_grant_an_unrelated_job_access(
    environment: Environment,
) -> None:
    e = environment
    identity = AuthenticatedIdentity(
        UUID(int=301), UUID(e.authority.agent_settings.instance_id), "harness", "fresh"
    )
    content = OriginStore(e.authority.authority.store).register_original(
        identity,
        uuid4(),
        b'{"amount":778}',
        classification="internal",
        delete_by=datetime.now(UTC) + timedelta(minutes=1),
        allow_minimal_control=True,
    )
    reference = dict(
        ownerAgentId=e.authority.agent_settings.instance_id,
        artifactId=str(content.artifact_id),
        sha256=content.origin_ref["sha256"],
    )
    before = list(e.destination.effects)
    with pytest.raises(ServiceFault, match="registered_content_scope_denied"):
        e.broker.execute(
            e.session,
            uuid4().hex,
            definition_reference(e.manifest.model_dump(mode="json")),
            "/effects/add",
            {"amount": 778},
            parameters_ref=reference,
        )
    assert e.destination.effects == before


def test_expired_parameters_after_https_preserve_safe_receipt_and_spent_claim(
    environment: Environment,
) -> None:
    import time
    from collections.abc import Callable
    from concurrent.futures import ThreadPoolExecutor
    from threading import Event

    from mycelial.broker_http import BrokerResponse, SendAuthority

    class ResponseGate(BrokerHttp):
        """Hold an actual received HTTPS response, without delaying its authorised send."""

        def __init__(self) -> None:
            super().__init__(tls=environment.destination.tls)
            self.received, self.release = Event(), Event()

        def send(
            self,
            manifest: OperationManifest,
            path: str,
            content: bytes,
            authority_ends: datetime,
            before_send: Callable[[], SendAuthority],
        ) -> BrokerResponse:
            response = super().send(manifest, path, content, authority_ends, before_send)
            self.received.set()
            if not self.release.wait(12):
                raise ServiceFault("fixture_response_timeout")
            return response

    e = environment
    http = ResponseGate()
    broker = make_broker(e, http)
    owner = AuthenticatedIdentity(
        UUID(int=301), UUID(e.authority.agent_settings.instance_id), "harness", "fresh"
    )
    expires = datetime.now(UTC) + timedelta(seconds=6)
    source = OriginStore(e.authority.authority.store).register_original(
        owner,
        uuid4(),
        b'{"amount":779}',
        classification="internal",
        delete_by=expires,
        allow_minimal_control=True,
    )
    source_ref = dict(
        ownerAgentId=e.authority.agent_settings.instance_id,
        artifactId=str(source.artifact_id),
        sha256=source.origin_ref["sha256"],
    )
    with e.authority.operator.begin() as connection:
        row = connection.execute(
            text(
                "SELECT record FROM payload.compatibility_broker_jobs "
                "WHERE session_sha256=:sha FOR UPDATE"
            ),
            {"sha": hashlib.sha256(e.session.encode()).hexdigest()},
        ).scalar_one()
        row.setdefault("allowedContentRefs", []).append(source_ref)
        connection.execute(
            text(
                "UPDATE payload.compatibility_broker_jobs SET record=CAST(:record AS jsonb) "
                "WHERE session_sha256=:sha"
            ),
            {"sha": hashlib.sha256(e.session.encode()).hexdigest(), "record": json.dumps(row)},
        )
    key = uuid4().hex
    adapter = definition_reference(e.manifest.model_dump(mode="json"))
    before = list(e.destination.effects)
    try:
        with ThreadPoolExecutor(max_workers=1) as pool:
            pending = pool.submit(
                broker.execute,
                e.session,
                key,
                adapter,
                "/effects/add",
                {"amount": 779},
                parameters_ref=source_ref,
            )
            try:
                assert http.received.wait(10)
                assert e.destination.effects == before + [{"amount": 779}]
                remaining = (expires - datetime.now(UTC)).total_seconds()
                if remaining > 0:
                    time.sleep(remaining + 0.05)
            finally:
                http.release.set()
            finished = pending.result(timeout=15)
        assert not finished.content_available and not finished.result_available
        assert finished.result is None and finished.response_status == 200
        assert finished.receipt is not None
        assert finished.receipt["outcome"] == finished.receipt["effectState"] == "unknown"
        assert finished.intent["state"] == "uncertain" and "dispatchedAt" in finished.intent
        assert "actionKey" not in finished.intent and "parametersRef" not in finished.intent
        identifier = UUID(finished.intent["actionId"])
        inspected = broker.inspect(e.session, identifier)
        duplicate = broker.execute(e.session, key, adapter, "/effects/add", {"amount": 779})
        assert inspected == duplicate == finished
        assert e.destination.effects == before + [{"amount": 779}]
    finally:
        http.release.set()
        http.close()
