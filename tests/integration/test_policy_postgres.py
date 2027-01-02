"""Qualify owner policy HTTP/SDK/CLI and explicit transaction compatibility seams."""

from __future__ import annotations

import json
import os
import platform
import subprocess
import sys
import time
from collections.abc import Iterator
from concurrent.futures import ThreadPoolExecutor
from dataclasses import dataclass
from pathlib import Path
from threading import Barrier
from typing import Any
from uuid import UUID, uuid4

import pytest
import rfc8785
from joserfc.jwk import ECKey
from sqlalchemy import Connection, Engine, event, text
from sqlalchemy.exc import DBAPIError, OperationalError

from mycelial.identity import ServiceTokenClient
from mycelial.identity.models import AuthenticatedIdentity
from mycelial.limits import reference_limits
from mycelial.policy import definition_reference, parse_policy_toml
from mycelial.services.database import DatabasePools, create_pool
from mycelial.services.locked_reads import (
    LOCKED_READS,
    expect_reads,
    lock_storage,
    read_locked,
)
from mycelial.services.policy import PolicyStore
from mycelial.services.policy_client import PolicyClient
from mycelial.services.settings import ServiceFault, ServiceSettings
from mycelial.services.store import ControlStore
from mycelial.services.wire import PageRequest
from tools.human_fixture import AUTOMATION_SUBJECT, HUMAN_SUBJECT
from tools.policy_fixture import PolicyFixture
from tools.service_fixture import start_service

pytestmark = [
    pytest.mark.acceptance("A18", "A30", "A64", "A65", "A67", "A70", "A80"),
    pytest.mark.skipif(
        os.environ.get("MYCELIAL_POLICY_INTEGRATION") != "1" or platform.system() != "Linux",
        reason="requires explicit real PostgreSQL/Keycloak policy compatibility qualification",
    ),
]


@dataclass
class Environment:
    fixture: PolicyFixture
    settings: ServiceSettings
    operator: Engine
    pools: DatabasePools
    store: PolicyStore
    identity: AuthenticatedIdentity
    session: ServiceTokenClient
    client: PolicyClient
    container: str


@pytest.fixture(scope="module")
def environment() -> Iterator[Environment]:
    fixture = PolicyFixture.start()
    assert isinstance(fixture, PolicyFixture)
    pools = operator = session = client = None
    try:
        settings, migrator = fixture.provision(
            "policy", owner=uuid4().int, agent=uuid4().int, network=uuid4().int
        )
        operator = create_pool(migrator, 1, control=False)
        with operator.begin() as connection:
            # This ticket's strict records use UUIDv4 principals. The older
            # diagnostics-only fixture uses small integers that were never wire
            # definition identities; provision exact policy identities explicitly.
            connection.execute(
                text("UPDATE control.principals SET principal_id=:new WHERE principal_id=:old"),
                {"new": UUID(HUMAN_SUBJECT), "old": UUID(int=301)},
            )
            connection.execute(
                text("UPDATE control.principals SET principal_id=:new WHERE principal_id=:old"),
                {"new": UUID(AUTOMATION_SUBJECT), "old": UUID(int=304)},
            )
            connection.execute(
                text(
                    "UPDATE control.principals SET "
                    "scopes=array_append(scopes,'owner:policy:manage') WHERE "
                    "principal_id IN (:human,:automation)"
                ),
                {"human": UUID(HUMAN_SUBJECT), "automation": UUID(AUTOMATION_SUBJECT)},
            )
        pools = DatabasePools(settings.database, "agent")
        store = PolicyStore(ControlStore(pools, settings))
        session = ServiceTokenClient(
            "owner-automation",
            f"{fixture.issuer}/protocol/openid-connect/token",
            fixture.service_key,
            ECKey.generate_key("P-256"),
            tls=fixture.tls,
        )
        client = PolicyClient(
            settings.control_origin, UUID(settings.instance_id), session, tls=fixture.tls
        )
        container = start_service(fixture, settings, os.environ["MYCELIAL_SERVICE_IMAGE"])
        yield Environment(
            fixture,
            settings,
            operator,
            pools,
            store,
            AuthenticatedIdentity(
                UUID(HUMAN_SUBJECT), UUID(settings.instance_id), "explicit-harness", "fresh"
            ),
            session,
            client,
            container,
        )
    finally:
        if client is not None:
            client.close()
        if session is not None:
            session.close()
        if pools is not None:
            pools.close()
        if operator is not None:
            operator.dispose()
        fixture.close()


def policy(e: Environment, *, name: str | None = None, effect: str = "allow") -> dict[str, Any]:
    body = parse_policy_toml(Path("docs/contracts/v1/policy-example.toml").read_bytes())
    body.update(
        ownerId=e.settings.owner_id,
        agentId=e.settings.instance_id,
        name=name or f"policy-{uuid4().hex}",
    )
    body["rules"] = [
        {
            "ruleId": "permission",
            "operations": ["share.input"],
            "when": {
                "fact": "/data/classification",
                "op": "eq",
                "valueType": "string",
                "value": "internal",
            },
            "effect": effect,
            "reasonCode": "owner_policy",
        }
    ]
    return body


def activate(e: Environment, body: dict[str, Any]) -> dict[str, Any]:
    e.client.register("policy", body, command_id=uuid4())
    with e.pools.control.begin() as connection:
        current = connection.execute(
            text("SELECT revision FROM control.activation_slots WHERE slot='policy'")
        ).scalar_one_or_none()
    return e.client.change("policy", definition_reference(body), current or 0, command_id=uuid4())


def test_http_registration_is_immutable_reviewable_and_never_autoactivates(
    environment: Environment,
) -> None:
    e = environment
    body = policy(e)
    reference = definition_reference(body)
    before = e.client.activations()
    command = uuid4()
    first = e.client.register("policy", body, command_id=command)
    assert e.client.register("policy", body, command_id=command) == first
    assert e.client.activations() == before
    assert e.client.read(reference)["body"] == body
    changed = {**body, "rules": []}
    with pytest.raises(ServiceFault, match="conflict"):
        e.client.register("policy", changed, command_id=uuid4())
    with pytest.raises(ServiceFault, match="conflict"):
        e.client.register("policy", changed, command_id=command)
    assert e.client.read(reference)["body"] == body


def test_http_cas_race_changes_one_current_policy_and_keeps_history(
    environment: Environment,
) -> None:
    e = environment
    initial = activate(e, policy(e))
    replacements = [policy(e), policy(e, effect="deny")]
    for body in replacements:
        e.client.register("policy", body, command_id=uuid4())
    ready = Barrier(2)

    def attempt(body: dict[str, Any]) -> dict[str, Any] | str:
        client = PolicyClient(
            e.settings.control_origin, UUID(e.settings.instance_id), e.session, tls=e.fixture.tls
        )
        try:
            ready.wait(timeout=5)
            return client.change(
                "policy", definition_reference(body), initial["revision"], command_id=uuid4()
            )
        except ServiceFault as error:
            return error.code
        finally:
            client.close()

    with ThreadPoolExecutor(max_workers=2) as executor:
        outcomes = list(executor.map(attempt, replacements))
    assert sum(isinstance(item, dict) for item in outcomes) == 1
    assert outcomes.count("conflict") == 1
    history = e.client.activations(PageRequest(1))
    assert len(history["items"]) == 1
    assert "nextCursor" in history
    assert e.client.activations(PageRequest(1, history["nextCursor"]))["items"] != history["items"]


def test_changed_policy_invalidates_unconsumed_evidence(
    environment: Environment,
) -> None:
    e = environment
    activate(e, policy(e))
    with e.pools.control.begin() as connection:
        snapshot = e.store.decide(connection, "share.input", {"/data/classification": "internal"})
        assert snapshot.decision.effect == "allow"
        e.store.assert_current(connection, snapshot)
    activate(e, policy(e, effect="deny"))
    with e.pools.control.begin() as connection:
        with pytest.raises(ServiceFault, match="policy_changed"):
            e.store.assert_current(connection, snapshot)


def test_revocation_and_missing_payload_survive_restart_without_restoring_permission(
    environment: Environment,
) -> None:
    e = environment
    body = policy(e)
    active = activate(e, body)
    reference = definition_reference(body)
    revoked = e.client.change(
        "policy", reference, active["revision"], command="revoke", command_id=uuid4()
    )
    restarted = PolicyStore(ControlStore(e.pools, e.settings))
    with e.pools.control.begin() as connection:
        with pytest.raises(ServiceFault, match="policy_unavailable"):
            restarted.decide(connection, "share.input", {"/data/classification": "internal"})
    # Explicit compatibility fault: simulate payload-excluding control restore.
    with e.operator.begin() as connection:
        connection.execute(
            text(
                "DELETE FROM payload.definition_bodies WHERE body_id=(SELECT "
                "body_id FROM control.definitions WHERE name=:name AND "
                "version=:version)"
            ),
            reference,
        )
    with pytest.raises(ServiceFault):
        e.client.read(reference)
    # Registration cannot bring back removed content under its original identity.
    with pytest.raises(ServiceFault) as removed:
        e.client.register("policy", body, command_id=uuid4())
    assert removed.value.status == 404
    with pytest.raises(ServiceFault):
        e.client.read(reference)
    replacement = {**body, "version": "2"}
    replacement_reference = definition_reference(replacement)
    e.client.register("policy", replacement, command_id=uuid4())
    assert e.client.read(replacement_reference)["body"] == replacement
    with e.pools.control.begin() as connection:
        with pytest.raises(ServiceFault, match="policy_unavailable"):
            restarted.decide(connection, "share.input", {"/data/classification": "internal"})
    again = e.client.change(
        "policy", replacement_reference, revoked["revision"], command_id=uuid4()
    )
    assert again["revision"] == revoked["revision"] + 1
    e.fixture.docker("restart", e.container)
    deadline = time.monotonic() + 60
    while True:
        try:
            assert e.client.read(replacement_reference)["body"] == replacement
            break
        except ServiceFault as error:
            if error.code != "temporarily_unavailable" or time.monotonic() >= deadline:
                raise
            time.sleep(0.25)
    with e.pools.control.begin() as connection:
        assert (
            restarted.decide(
                connection, "share.input", {"/data/classification": "internal"}
            ).decision.effect
            == "allow"
        )


def test_owner_scope_relationship_and_peer_claims_cannot_manage_policy(
    environment: Environment,
) -> None:
    e = environment
    body = policy(e)
    registration = rfc8785.dumps({"commandId": str(uuid4()), "kind": "policy", "body": body})
    with e.operator.begin() as connection:
        connection.execute(
            text(
                "UPDATE control.principals SET scopes=ARRAY['owner:records:read'] "
                "WHERE principal_id=:id"
            ),
            {"id": UUID(AUTOMATION_SUBJECT)},
        )
    try:
        with pytest.raises(ServiceFault) as denied:
            e.client.register("policy", body, command_id=uuid4())
        assert denied.value.status in {401, 403}
    finally:
        with e.operator.begin() as connection:
            connection.execute(
                text(
                    "UPDATE control.principals SET "
                    "scopes=array_append(scopes,'owner:policy:manage') WHERE "
                    "principal_id=:id"
                ),
                {"id": UUID(AUTOMATION_SUBJECT)},
            )
    foreign = AuthenticatedIdentity(
        uuid4(), e.identity.receiver_id, "peer-body-owner-claim", "fresh"
    )
    with pytest.raises(ServiceFault):
        e.store.register(foreign, registration)
    with pytest.raises(ServiceFault):
        e.store.register(
            e.identity,
            rfc8785.dumps(
                {
                    "commandId": str(uuid4()),
                    "kind": "policy",
                    "body": {**body, "ownerId": str(uuid4())},
                }
            ),
        )
    other = PolicyClient(e.settings.control_origin, uuid4(), e.session, tls=e.fixture.tls)
    try:
        with pytest.raises(ServiceFault, match="not_found"):
            other.register("policy", body, command_id=uuid4())
    finally:
        other.close()


def test_limit_defaults_constraints_and_unavailable_physical_overrides(
    environment: Environment,
) -> None:
    e = environment
    with e.pools.control.begin() as connection:
        assert e.store.limits(connection) == reference_limits()
    body = reference_limits()
    body.update(name="tight-work", pendingTaskLimit=4, runningTaskLimit=1, goalRequestUnits=8)
    e.client.register("limits", body, command_id=uuid4())
    active = e.client.change("limits", definition_reference(body), 0, command_id=uuid4())
    with e.pools.control.begin() as connection:
        tight = e.store.limits(
            connection,
            [{"goalRequestUnits": 6, "completionSeconds": 100, "inputDeliverySeconds": 40}],
        )
        assert tight["goalRequestUnits"] == 6
        assert tight["pendingTaskLimit"] == 4
        assert tight["completionSeconds"] == 100
    unsupported = {**body, "name": "unavailable-rate", "principalCallsPerSecond": 1}
    e.client.register("limits", unsupported, command_id=uuid4())
    with pytest.raises(ServiceFault, match="invalid_request"):
        e.client.change(
            "limits", definition_reference(unsupported), active["revision"], command_id=uuid4()
        )
    with e.pools.control.begin() as connection:
        assert e.store.limits(connection)["principalCallsPerSecond"] == 20


def test_storage_fault_rolls_back_activation_and_revocation_uses_safety_lane(
    environment: Environment,
) -> None:
    e = environment
    active = activate(e, policy(e))
    next_body = policy(e)
    e.client.register("policy", next_body, command_id=uuid4())
    with e.operator.begin() as connection:
        prior = connection.execute(
            text("SELECT control_bytes,payload_bytes FROM control.storage_usage")
        ).one()
        connection.execute(text("UPDATE control.storage_usage SET payload_bytes=264241152"))
    try:
        with pytest.raises(ServiceFault, match="rate_limited"):
            e.client.change(
                "policy", definition_reference(next_body), active["revision"], command_id=uuid4()
            )
        revoked = e.client.change(
            "policy",
            active["definitionRef"],
            active["revision"],
            command="revoke",
            command_id=uuid4(),
        )
        assert revoked["revision"] == active["revision"] + 1
    finally:
        with e.operator.begin() as connection:
            connection.execute(
                text("UPDATE control.storage_usage SET payload_bytes=:payload"),
                {"payload": prior.payload_bytes + 4096},
            )


def test_policy_management_cli_uses_real_mfa_owner_and_exact_receipt(
    environment: Environment, tmp_path: Path
) -> None:
    from mycelial.identity import PrincipalIdentity, TrustedIssuerKeys
    from mycelial.identity.human import HumanLogin, ManagementProfile
    from mycelial.identity.storage import NativeCredentials
    from tools.human_fixture import HUMAN_CLIENT, HUMAN_SUBJECT, BrowserFlow

    e = environment
    trust = e.settings.trusts[0].profile()
    principal = PrincipalIdentity(
        UUID(HUMAN_SUBJECT),
        trust.issuer,
        HUMAN_SUBJECT,
        HUMAN_CLIENT,
        "owner_human",
        frozenset({"openid", "owner:records:read", "owner:policy:manage"}),
    )
    profile = ManagementProfile(
        trust,
        principal,
        f"{trust.issuer}/protocol/openid-connect/auth",
        f"{trust.issuer}/protocol/openid-connect/token",
        f"{trust.issuer}/protocol/openid-connect/revoke",
        principal.allowed_scopes,
    )
    keys = TrustedIssuerKeys(trust, tls=e.fixture.tls)
    login = HumanLogin(profile, keys, NativeCredentials(profile.binding), tls=e.fixture.tls)
    browser = BrowserFlow(e.fixture)
    try:
        attempt = login.begin("http://127.0.0.1:42817/callback")
        callback = browser.authorize(attempt.authorization_url)
        assert callback is not None
        login.complete(attempt, callback)
        public = {
            "issuer": trust.issuer,
            "jwks_uri": trust.jwks_uri,
            "audiences": sorted(trust.audiences),
            "principal_id": str(principal.principal_id),
            "subject": principal.subject,
            "client_id": principal.client_id,
            "kind": principal.kind,
            "scopes": sorted(profile.scopes),
            "authorization_endpoint": profile.authorization_endpoint,
            "token_endpoint": profile.token_endpoint,
            "revocation_endpoint": profile.revocation_endpoint,
        }
        profile_path = tmp_path / "owner-profile.json"
        profile_path.write_text(json.dumps(public))
        body = policy(e)
        body_path = tmp_path / "policy.json"
        body_path.write_text(json.dumps(body))
        command = [
            sys.executable,
            "-m",
            "mycelial",
            "definition",
            "register",
            "--profile",
            str(profile_path),
            "--url",
            e.settings.control_origin,
            "--agent-id",
            e.settings.instance_id,
            "--ca-file",
            str(e.fixture.directory / "tls.crt"),
            "--json",
            "--kind",
            "policy",
            "--body",
            str(body_path),
            "--command-id",
            str(uuid4()),
        ]
        cli = subprocess.run(command, capture_output=True, text=True, timeout=30, check=False)
        assert cli.returncode == 0
        assert cli.stderr == ""
        assert json.loads(cli.stdout)["statusPath"].endswith(definition_reference(body)["sha256"])
        assert login.logout() == "revoked"
    finally:
        login.close()
        browser.close()
        keys.close()


@pytest.mark.parametrize("kind", ["agent", "network_admin"])
def test_token_role_cannot_promote_peer_or_administrator_to_owner(
    environment: Environment, kind: str
) -> None:
    e = environment
    with e.operator.begin() as connection:
        original = (
            connection.execute(
                text(
                    "SELECT kind,scopes,owner_id,agent_id,network_id FROM control.principals "
                    "WHERE principal_id=:id"
                ),
                {"id": UUID(AUTOMATION_SUBJECT)},
            )
            .mappings()
            .one()
        )
        # Establish a valid registration for each distinct role. In particular,
        # an administrator has network authority, without an owner's bindings or
        # management scope. The agent deliberately retains owner-management scopes
        # as an adversarial misconfiguration: its token and stored scopes suffice,
        # so only authoritative role isolation can deny owner management. The DB
        # invariant must continue rejecting mixed ownership bindings.
        connection.execute(
            text(
                "UPDATE control.principals SET kind=:kind,scopes=:scopes,owner_id=:owner,"
                "agent_id=:agent,network_id=:network WHERE principal_id=:id"
            ),
            {
                "kind": kind,
                "scopes": ["network:membership:admin"]
                if kind == "network_admin"
                else [*original["scopes"], "network:directory:read"],
                "owner": None if kind == "network_admin" else UUID(e.settings.owner_id or ""),
                "agent": None if kind == "network_admin" else UUID(e.settings.instance_id),
                "network": UUID(e.settings.network_id),
                "id": UUID(AUTOMATION_SUBJECT),
            },
        )
    try:
        with pytest.raises(ServiceFault) as denied:
            e.client.register("policy", policy(e), command_id=uuid4())
        assert denied.value.status in {401, 403, 404}
    finally:
        with e.operator.begin() as connection:
            connection.execute(
                text(
                    "UPDATE control.principals SET kind=:kind,scopes=:scopes,owner_id=:owner,"
                    "agent_id=:agent,network_id=:network WHERE principal_id=:id"
                ),
                {
                    "kind": original["kind"],
                    "scopes": original["scopes"],
                    "owner": original["owner_id"],
                    "agent": original["agent_id"],
                    "network": original["network_id"],
                    "id": UUID(AUTOMATION_SUBJECT),
                },
            )


def test_guard_and_revocation_serialize_and_new_decisions_remain_denied(
    environment: Environment,
) -> None:
    from threading import Event

    e = environment
    active = activate(e, policy(e))
    started = Event()

    def revoke() -> dict[str, Any]:
        started.set()
        return e.client.change(
            "policy",
            active["definitionRef"],
            active["revision"],
            command="revoke",
            command_id=uuid4(),
        )

    with ThreadPoolExecutor(max_workers=1) as executor:
        with e.pools.control.begin() as connection:
            snapshot = e.store.decide(
                connection, "share.input", {"/data/classification": "internal"}
            )
            e.store.assert_current(connection, snapshot)
            future = executor.submit(revoke)
            assert started.wait(timeout=5)
            # The current transaction retains its own storage lock until commit;
            # revocation is a separately authenticated management transaction.
        assert future.result(timeout=15)["state"] == "revoked"
    with e.pools.control.begin() as connection:
        with pytest.raises(ServiceFault, match="policy_unavailable"):
            e.store.assert_current(connection, snapshot)


def test_method_and_handler_activation_pin_exact_identity_without_executing_code(
    environment: Environment,
) -> None:
    import copy

    e = environment
    fixtures = json.loads(Path("docs/contracts/v1/examples.json").read_text())
    handler: dict[str, Any] = {
        "handlerRef": {"name": "check", "version": "1", "sha256": "a" * 64},
        "role": "policy_check",
        "imageDigest": "sha256:" + "b" * 64,
        "launchProfileRef": {"name": "restricted-decision", "version": "1", "sha256": "c" * 64},
        "entrypointAlias": "installed-check",
        "inputSchema": {"type": "object"},
        "outputSchema": {"type": "object"},
    }
    for schema, kind, self_key in (
        ("PlanningMethod", "planning_method", "definitionRef"),
        ("HandlerRegistration", "custom_handler", "handlerRef"),
    ):
        body = copy.deepcopy(
            handler
            if schema == "HandlerRegistration"
            else next(case["data"] for case in fixtures["valid"] if case["schema"] == schema)
        )
        body[self_key]["name"] = f"{kind}-{uuid4().hex}"
        body[self_key] = definition_reference(body)
        e.client.register(kind, body, command_id=uuid4())
        active = e.client.change(kind, body[self_key], 0, command_id=uuid4())
        assert active["definitionRef"] == body[self_key]
        assert e.client.read(body[self_key])["body"] == body
        replacement = copy.deepcopy(body)
        replacement[self_key]["version"] = "2"
        replacement[self_key] = definition_reference(replacement)
        e.client.register(kind, replacement, command_id=uuid4())
        e.client.change(kind, replacement[self_key], 1, command_id=uuid4())
        with e.pools.control.begin() as connection:
            assert e.store.require_definition(connection, kind, body[self_key], pinned=True) == body
            with pytest.raises(ServiceFault):
                e.store.require_definition(connection, kind, body[self_key])
        revoked = e.client.change(kind, body[self_key], 2, command="revoke", command_id=uuid4())
        with e.pools.control.begin() as connection:
            with pytest.raises(ServiceFault):
                e.store.require_definition(connection, kind, body[self_key], pinned=True)
            assert (
                e.store.require_definition(connection, kind, replacement[self_key]) == replacement
            )

        assert revoked["state"] == "revoked"
        # No owner API installs/imports/launches this body. Worker admission and
        # installed image/profile verification remain unavailable until 14/20.


def test_authoritative_registry_and_unavailable_checks_fail_closed(
    environment: Environment,
) -> None:
    e = environment
    body = policy(e)
    forged = json.loads(json.dumps(body))
    forged["rules"][0]["when"]["fact"] = "/peer/claimed-permission"
    with pytest.raises(ServiceFault, match="invalid_request"):
        e.store.register(
            e.identity, rfc8785.dumps({"commandId": str(uuid4()), "kind": "policy", "body": forged})
        )
    approval = policy(e, effect="require_approval")
    activate(e, approval)
    with e.pools.control.begin() as connection:
        pending = e.store.decide(connection, "share.input", {"/data/classification": "internal"})
        assert pending.decision.effect == "require_approval"
        with pytest.raises(ServiceFault, match="policy_denied"):
            e.store.assert_current(connection, pending)
    checks = policy(e)
    checks["customChecks"] = [{"name": "not-installed", "version": "1", "sha256": "a" * 64}]
    activate(e, checks)
    with e.pools.control.begin() as connection:
        assert (
            e.store.decide(
                connection, "share.input", {"/data/classification": "internal"}
            ).decision.effect
            == "deny"
        )


def test_mismatched_restored_body_never_becomes_current_authority(environment: Environment) -> None:
    e = environment
    body = policy(e, effect="deny")
    active = activate(e, body)
    reference = active["definitionRef"]
    with e.operator.begin() as connection:
        original = connection.execute(
            text(
                "SELECT b.body_id,b.registration FROM payload.definition_bodies b "
                "JOIN control.definitions d USING(body_id) WHERE d.name=:name AND "
                "d.version=:version"
            ),
            reference,
        ).one()
        changed_rules = [{**body["rules"][0], "effect": "allow"}]
        damaged = {**original.registration, "body": {**body, "rules": changed_rules}}
        connection.execute(
            text(
                "UPDATE payload.definition_bodies SET registration=CAST(:body AS "
                "jsonb) WHERE body_id=:id"
            ),
            {"id": original.body_id, "body": rfc8785.dumps(damaged).decode()},
        )
    try:
        with pytest.raises(ServiceFault):
            e.client.read(reference)
        with e.pools.control.begin() as connection:
            with pytest.raises(ServiceFault, match="definition_unavailable"):
                e.store.decide(connection, "share.input", {"/data/classification": "internal"})
    finally:
        with e.operator.begin() as connection:
            connection.execute(
                text(
                    "UPDATE payload.definition_bodies SET registration=CAST(:body AS "
                    "jsonb) WHERE body_id=:id"
                ),
                {
                    "id": original.body_id,
                    "body": rfc8785.dumps(dict(original.registration)).decode(),
                },
            )


def test_remembered_reads_end_with_a_write_a_savepoint_or_the_transaction(
    environment: Environment,
) -> None:
    pool = environment.pools.ordinary
    statement = "SELECT configuration_seconds AS s FROM control.retention_policy WHERE singleton"
    asked: list[str] = []

    def record(*values: Any) -> None:
        asked.append(values[2])

    def reads() -> int:
        return sum(item == statement for item in asked)

    def locks() -> int:
        return sum("storage_usage FOR UPDATE" in item for item in asked)

    event.listen(pool._engine, "before_cursor_execute", record)
    try:
        with pool.begin() as connection:
            lock_storage(connection)
            first = read_locked(connection, statement, {})
            assert read_locked(connection, statement, {}) == first
            lock_storage(connection)
            assert (locks(), reads()) == (1, 1)
            with connection.begin_nested() as nested:
                lock_storage(connection)
                read_locked(connection, statement, {})
                assert (locks(), reads()) == (2, 2)
                nested.rollback()
            lock_storage(connection)
            read_locked(connection, statement, {})
            assert (locks(), reads()) == (3, 3)
            # No other transaction can hold the lock while this one remembers rows.
            with (
                environment.pools.control.begin() as other,
                pytest.raises(OperationalError),
            ):
                other.execute(text("SELECT singleton FROM control.storage_usage FOR UPDATE NOWAIT"))
            connection.execute(text("UPDATE control.storage_usage SET control_bytes=control_bytes"))
            read_locked(connection, statement, {})
            assert reads() == 4
        with pool.begin() as connection:
            lock_storage(connection)
            read_locked(connection, statement, {})
            assert (locks(), reads()) == (4, 5)
        with pool.connect() as connection, connection.begin():
            assert LOCKED_READS not in connection.info
    finally:
        event.remove(pool._engine, "before_cursor_execute", record)


def test_early_answers_are_rows_of_this_transaction_and_a_refused_one_keeps_the_lock(
    environment: Environment,
) -> None:

    pool, asked, proof = environment.pools.ordinary, list[str](), uuid4()
    usage = "SELECT control_bytes FROM control.storage_usage WHERE singleton"
    share = "SELECT 100/CAST(:parts AS integer) AS share"

    def record(_connection: Any, _cursor: Any, statement: str, *_: Any) -> None:
        asked.append(statement)

    def change(amount: int) -> None:
        with environment.operator.begin() as connection:
            connection.execute(
                text("UPDATE control.storage_usage SET control_bytes=control_bytes+:amount"),
                {"amount": amount},
            )

    def prove(connection: Connection, *parts: int) -> int:
        lock_storage(connection)
        expect_reads(connection, proof)
        for part in parts:
            assert read_locked(connection, share, {"parts": part}) == [{"share": 100 // part}]
        return int(read_locked(connection, usage, {})[0]["control_bytes"])

    event.listen(pool._engine, "before_cursor_execute", record)
    try:
        with pool.begin() as connection:
            before = prove(connection, 4, 5)
        assert len(asked) == 4
        change(7)
        with pool.begin() as connection:
            assert prove(connection, 4, 5) == before + 7
            # Only the lock was a separate question, and it is still held.
            assert len(asked) == 5
            with (
                environment.pools.control.begin() as other,
                pytest.raises(OperationalError),
            ):
                other.execute(text("SELECT singleton FROM control.storage_usage FOR UPDATE NOWAIT"))
        with pytest.raises(DBAPIError), pool.begin() as connection:
            prove(connection, 4)
            read_locked(connection, share, {"parts": 0})
        asked.clear()
        with pool.begin() as connection:
            # The early division by zero gives no answer. The needed questions still work.
            assert prove(connection, 4) == before + 7
            assert len(asked) == 3
            with (
                environment.pools.control.begin() as other,
                pytest.raises(OperationalError),
            ):
                other.execute(text("SELECT singleton FROM control.storage_usage FOR UPDATE NOWAIT"))
    finally:
        event.remove(pool._engine, "before_cursor_execute", record)
        change(-7)
