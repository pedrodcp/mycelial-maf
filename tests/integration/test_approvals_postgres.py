"""Qualify owner approvals and single-use broker consumption with real services."""

from __future__ import annotations

import os
import platform
from collections.abc import Iterator
from dataclasses import dataclass
from pathlib import Path
from typing import Any
from uuid import UUID, uuid4

import pytest
from joserfc.jwk import ECKey
from sqlalchemy import text

from mycelial.identity import ServiceTokenClient
from mycelial.policy import definition_reference
from mycelial.services.approval_client import ApprovalClient
from mycelial.services.approvals import ApprovalStore
from mycelial.services.broker import BrokerRecord
from tests.integration.pages import every_page
from tests.integration.test_broker_postgres import Environment as BrokerEnvironment
from tests.integration.test_broker_postgres import activate_policy
from tests.integration.test_broker_postgres import environment as _broker_environment
from tests.integration.test_live_authority import environment as _authority_environment
from tools.human_fixture import AUTOMATION_SUBJECT, HUMAN_AUDIENCE, HUMAN_CLIENT, HUMAN_SUBJECT

broker_environment = _broker_environment
authority_environment = _authority_environment

pytestmark = [
    pytest.mark.acceptance("A08", "A18", "A30", "A66", "A80"),
    pytest.mark.skipif(
        os.environ.get("MYCELIAL_APPROVAL_INTEGRATION") != "1" or platform.system() != "Linux",
        reason="requires explicit real owner/API/HTTPS approval qualification",
    ),
]


@dataclass
class Environment:
    broker: BrokerEnvironment
    client: ApprovalClient
    tokens: ServiceTokenClient
    store: ApprovalStore


@pytest.fixture(scope="module")
def environment(broker_environment: BrokerEnvironment) -> Iterator[Environment]:
    e = broker_environment
    fixture = e.authority.fixture
    scope = str(uuid4())
    fixture.operator_request(
        "POST",
        "/client-scopes",
        {
            "id": scope,
            "name": "owner:approval:manage",
            "protocol": "openid-connect",
            "attributes": {"include.in.token.scope": "true"},
        },
    )
    for name in (HUMAN_CLIENT, "owner-automation"):
        client = fixture.operator_request("GET", f"/clients?clientId={name}")[0]
        if name == HUMAN_CLIENT:
            # Network enrollment is complete. This fixture now gives the native
            # client only its owner audience/scope family for real owner MFA/CLI.
            defaults = fixture.operator_request(
                "GET", f"/clients/{client['id']}/default-client-scopes"
            )
            for default in defaults:
                fixture.operator_request(
                    "DELETE", f"/clients/{client['id']}/default-client-scopes/{default['id']}"
                )
            records = next(
                item
                for item in fixture.operator_request("GET", "/client-scopes")
                if item["name"] == "owner:records:read"
            )
            fixture.operator_request(
                "PUT", f"/clients/{client['id']}/default-client-scopes/{records['id']}"
            )
            for mapper in client["protocolMappers"]:
                if mapper["protocolMapper"] == "oidc-audience-mapper":
                    mapper["config"]["included.custom.audience"] = HUMAN_AUDIENCE
                    fixture.operator_request(
                        "PUT",
                        f"/clients/{client['id']}/protocol-mappers/models/{mapper['id']}",
                        mapper,
                    )
        fixture.operator_request("PUT", f"/clients/{client['id']}/optional-client-scopes/{scope}")
    with e.authority.operator.begin() as connection:
        # Retain the legacy compatibility principal referenced by old command
        # rows. A distinct real UUIDv4 human registration owns new grant evidence.
        connection.execute(
            text(
                "UPDATE control.principals SET subject='compatibility-owner' WHERE principal_id=:id"
            ),
            {"id": UUID(int=301)},
        )
        connection.execute(
            text(
                "INSERT INTO control.principals SELECT :id,issuer,:subject,client_id,kind,"
                "array_append(scopes,'owner:approval:manage'),enabled,owner_id,agent_id,network_id "
                "FROM control.principals WHERE principal_id=:old"
            ),
            {"id": UUID(HUMAN_SUBJECT), "subject": HUMAN_SUBJECT, "old": UUID(int=301)},
        )
        connection.execute(
            text(
                "UPDATE control.principals SET principal_id=:new,"
                "scopes=array_append(scopes,'owner:approval:manage') WHERE principal_id=:old"
            ),
            {"new": UUID(AUTOMATION_SUBJECT), "old": UUID(int=304)},
        )
    tokens = ServiceTokenClient(
        "owner-automation",
        f"{fixture.issuer}/protocol/openid-connect/token",
        fixture.service_key,
        ECKey.generate_key("P-256"),
        tls=fixture.tls,
    )
    client = ApprovalClient(
        e.authority.agent_settings.control_origin,
        UUID(e.authority.agent_settings.instance_id),
        tokens,
        tls=fixture.tls,
    )
    try:
        yield Environment(e, client, tokens, ApprovalStore(e.authority.authority.store))
    finally:
        client.close()
        tokens.close()


def test_owner_grant_is_separate_and_exact_broker_resume_consumes_once(
    environment: Environment,
) -> None:
    e = environment
    b = e.broker
    activate_policy(b, "require_approval")
    reference = definition_reference(b.manifest.model_dump(mode="json"))
    before = list(b.destination.effects)
    key = uuid4().hex
    proposed = b.broker.execute(b.session, key, reference, "/effects/add", {"amount": 101})
    identifier = UUID(proposed.intent["approvalRef"])
    pending = e.client.read(identifier)
    assert pending["state"] == "pending" and pending["revision"] == 1
    assert b.destination.effects == before
    command = uuid4()
    granted = e.client.change(identifier, 1, command="grant", command_id=command)
    assert granted["state"] == "granted"
    assert b.destination.effects == before
    assert b.broker.execute(b.session, key, reference, "/effects/add", {"amount": 101}) == proposed
    result = b.broker.resume_approval(b.session, UUID(proposed.intent["actionId"]))
    assert result.receipt is not None and result.receipt["outcome"] == "succeeded"
    consumed = e.client.read(identifier)
    assert consumed["state"] == "consumed"
    assert consumed["actionIntentId"] == result.intent["actionId"]
    assert b.broker.resume_approval(b.session, UUID(proposed.intent["actionId"])) == result
    assert e.client.change(identifier, 1, command="grant", command_id=command) == granted
    assert b.destination.effects == before + [{"amount": 101}]


def propose(e: Environment, amount: int, *, path: str = "/effects/add") -> BrokerRecord:
    """Create a new exact proposal without changing an already-current approval policy."""
    b = e.broker
    with b.authority.pools.control.begin() as connection:
        _, body = b.policy.current(connection, "policy")
    if body["rules"][0]["effect"] != "require_approval":
        activate_policy(b, "require_approval")
    reference = definition_reference(b.manifest.model_dump(mode="json"))
    return b.broker.execute(b.session, uuid4().hex, reference, path, {"amount": amount})


def grant(
    e: Environment, proposed: BrokerRecord, *, expires_at: str | None = None
) -> dict[str, Any]:
    """Use the public owner SDK; the command cannot start the proposed operation."""
    identifier = UUID(proposed.intent["approvalRef"])
    pending = e.client.read(identifier)
    return e.client.change(
        identifier, pending["revision"], command="grant", command_id=uuid4(), expires_at=expires_at
    )


def test_owner_cas_duplicate_commands_and_revocation_cannot_dispatch(
    environment: Environment,
) -> None:
    from mycelial.services.settings import ServiceFault
    from mycelial.services.wire import PageRequest

    e = environment
    before = list(e.broker.destination.effects)
    proposed = propose(e, 102)
    identifier = UUID(proposed.intent["approvalRef"])
    command = uuid4()
    first = e.client.change(identifier, 1, command="grant", command_id=command)
    assert e.client.change(identifier, 1, command="grant", command_id=command) == first
    with pytest.raises(ServiceFault, match="conflict"):
        e.client.change(identifier, 1, command="revoke", command_id=uuid4())
    with pytest.raises(ServiceFault, match="conflict"):
        e.client.change(identifier, 1, command="revoke", command_id=command)
    revoked = e.client.change(identifier, first["revision"], command="revoke", command_id=uuid4())
    assert revoked["state"] == "revoked"
    assert revoked["binding"] == first["binding"]
    stopped = e.broker.broker.resume_approval(e.broker.session, UUID(proposed.intent["actionId"]))
    assert stopped.receipt is not None and stopped.receipt["effectState"] == "confirmed_not_applied"
    with pytest.raises(ServiceFault, match="conflict"):
        e.client.change(identifier, revoked["revision"], command="grant", command_id=uuid4())
    other = propose(e, 105).intent["approvalRef"]
    page = e.client.approvals(PageRequest(limit=1))
    assert len(page["items"]) == 1
    listed = [row["approvalId"] for row in every_page(e.client.approvals)]
    assert len(listed) == len(set(listed)) and {str(identifier), other} <= set(listed)
    assert e.broker.destination.effects == before


def test_grant_cannot_override_policy_denial_or_changed_content(environment: Environment) -> None:
    from mycelial.services.settings import ServiceFault

    e = environment
    b = e.broker
    proposed = propose(e, 103)
    identifier = UUID(proposed.intent["approvalRef"])
    grant(e, proposed)
    before = list(b.destination.effects)
    reference = definition_reference(b.manifest.model_dump(mode="json"))
    with pytest.raises(ServiceFault, match="conflict"):
        b.broker.execute(
            b.session, proposed.intent["actionKey"], reference, "/effects/add", {"amount": 104}
        )
    with pytest.raises(ServiceFault, match="conflict"):
        b.broker.execute(
            b.session, proposed.intent["actionKey"], reference, "/effects/lost", {"amount": 103}
        )
    activate_policy(b, "deny")
    try:
        assert e.client.read(identifier)["state"] == "revoked"
        result = b.broker.resume_approval(b.session, UUID(proposed.intent["actionId"]))
        assert (
            result.receipt is not None and result.receipt["effectState"] == "confirmed_not_applied"
        )
        with pytest.raises(ServiceFault, match="policy_denied"):
            b.broker.execute(b.session, uuid4().hex, reference, "/effects/add", {"amount": 103})
        assert b.destination.effects == before
    finally:
        activate_policy(b, "require_approval")


def test_concurrent_resume_consumes_one_grant_and_sends_once(environment: Environment) -> None:
    from concurrent.futures import ThreadPoolExecutor

    from tests.integration.test_broker_postgres import make_broker
    from tools.broker_fixture import GateHttp

    e = environment
    b = e.broker
    proposed = propose(e, 105)
    grant(e, proposed)
    identifier = UUID(proposed.intent["actionId"])
    before = list(b.destination.effects)
    http = GateHttp(tls=b.destination.tls)
    held = make_broker(b, http)
    try:
        with ThreadPoolExecutor(max_workers=1) as workers:
            first = workers.submit(held.resume_approval, b.session, identifier)
            try:
                assert http.entered.wait(10)
                second = b.broker.resume_approval(b.session, identifier)
                assert second.intent["state"] == "uncertain" and second.receipt is None
                assert e.client.read(UUID(proposed.intent["approvalRef"]))["state"] == "consumed"
                assert b.destination.effects == before
            finally:
                http.released.set()
            finished = first.result(timeout=15)
        assert b.destination.effects == before + [{"amount": 105}]
        assert b.broker.resume_approval(b.session, identifier) == finished
    finally:
        http.released.set()
        http.close()


def test_consumed_approval_expiry_before_io_stays_spent(environment: Environment) -> None:
    import time
    from concurrent.futures import ThreadPoolExecutor
    from datetime import UTC, datetime, timedelta

    from mycelial.services.settings import ServiceFault
    from tests.integration.test_broker_postgres import make_broker
    from tools.broker_fixture import GateHttp

    e = environment
    b = e.broker
    proposed = propose(e, 106)
    short = (datetime.now(UTC) + timedelta(seconds=2)).isoformat().replace("+00:00", "Z")
    granted = grant(e, proposed, expires_at=short)
    identifier = UUID(proposed.intent["approvalRef"])
    before = list(b.destination.effects)
    http = GateHttp(tls=b.destination.tls)
    broker = make_broker(b, http)
    try:
        with ThreadPoolExecutor(max_workers=1) as workers:
            pending = workers.submit(
                broker.resume_approval, b.session, UUID(proposed.intent["actionId"])
            )
            try:
                assert http.entered.wait(10)
                assert e.client.read(identifier)["state"] == "consumed"
                remaining = (
                    datetime.fromisoformat(granted["expiresAt"]) - datetime.now(UTC)
                ).total_seconds()
                time.sleep(max(0, remaining) + 0.03)
            finally:
                http.released.set()
            stopped = pending.result(timeout=15)
        assert (
            stopped.receipt is not None
            and stopped.receipt["effectState"] == "confirmed_not_applied"
        )
        consumed = e.client.read(identifier)
        assert consumed["state"] == "consumed"
        with pytest.raises(ServiceFault, match="conflict"):
            e.client.change(identifier, consumed["revision"], command="grant", command_id=uuid4())
        assert b.destination.effects == before
    finally:
        http.released.set()
        http.close()


def test_lost_response_and_new_broker_never_refund_consumed_authority(
    environment: Environment,
) -> None:
    from mycelial.broker_http import BrokerHttp
    from tests.integration.test_broker_postgres import make_broker

    e = environment
    b = e.broker
    proposed = propose(e, 107, path="/effects/lost")
    granted = grant(e, proposed)
    before = list(b.destination.effects)
    result = b.broker.resume_approval(b.session, UUID(proposed.intent["actionId"]))
    assert result.receipt is not None and result.receipt["effectState"] == "unknown"
    http = BrokerHttp(tls=b.destination.tls)
    try:
        fresh = make_broker(b, http)
        assert fresh.resume_approval(b.session, UUID(proposed.intent["actionId"])) == result
        consumed = e.client.read(UUID(proposed.intent["approvalRef"]))
        assert consumed["state"] == "consumed" and consumed["expiresAt"] == granted["expiresAt"]
        assert b.destination.effects == before + [{"amount": 107}]
    finally:
        http.close()


@pytest.mark.parametrize("kind", ["agent", "network_admin"])
def test_owner_scope_and_audience_cannot_promote_another_role(
    environment: Environment, kind: str
) -> None:
    from mycelial.services.settings import ServiceFault

    e = environment
    proposed = propose(e, 108)
    identifier = UUID(proposed.intent["approvalRef"])
    with e.broker.authority.operator.begin() as connection:
        previous = (
            connection.execute(
                text(
                    "SELECT kind,owner_id,agent_id,network_id FROM control.principals "
                    "WHERE principal_id=:id"
                ),
                {"id": UUID(AUTOMATION_SUBJECT)},
            )
            .mappings()
            .one()
        )
        connection.execute(
            text(
                "UPDATE control.principals SET kind=:kind,owner_id=:owner,agent_id=:agent "
                "WHERE principal_id=:id"
            ),
            {
                "kind": kind,
                "owner": previous["owner_id"] if kind == "agent" else None,
                "agent": previous["agent_id"] if kind == "agent" else None,
                "id": UUID(AUTOMATION_SUBJECT),
            },
        )
    try:
        with pytest.raises(ServiceFault):
            e.client.change(identifier, 1, command="grant", command_id=uuid4())
    finally:
        with e.broker.authority.operator.begin() as connection:
            connection.execute(
                text(
                    "UPDATE control.principals SET kind=:kind,owner_id=:owner,agent_id=:agent,"
                    "network_id=:network WHERE principal_id=:id"
                ),
                {
                    "kind": previous["kind"],
                    "owner": previous["owner_id"],
                    "agent": previous["agent_id"],
                    "network": previous["network_id"],
                    "id": UUID(AUTOMATION_SUBJECT),
                },
            )
    assert e.client.read(identifier)["state"] == "pending"


def test_consumption_and_claim_roll_back_together_on_storage_fault(
    environment: Environment,
) -> None:
    from mycelial.services.settings import ServiceFault

    e = environment
    b = e.broker
    proposed = propose(e, 109)
    granted = grant(e, proposed)
    before = list(b.destination.effects)
    with b.authority.operator.begin() as connection:
        connection.exec_driver_sql("""
            CREATE FUNCTION control.reject_approval_consume() RETURNS trigger LANGUAGE plpgsql AS $$
            BEGIN
                IF NEW.record->>'state'='consumed' THEN
                    RAISE EXCEPTION 'synthetic_consume_fault';
                END IF;
                RETURN NEW;
            END $$
        """)
        connection.exec_driver_sql(
            "CREATE TRIGGER reject_consume BEFORE UPDATE ON control.approvals "
            "FOR EACH ROW EXECUTE FUNCTION control.reject_approval_consume()"
        )
    try:
        with pytest.raises(ServiceFault, match="storage_unavailable"):
            b.broker.resume_approval(b.session, UUID(proposed.intent["actionId"]))
        assert e.client.read(UUID(proposed.intent["approvalRef"])) == granted
        retained = b.broker.inspect(b.session, UUID(proposed.intent["actionId"]))
        assert retained.intent["state"] == "recorded" and retained.receipt is None
        assert b.destination.effects == before
    finally:
        with b.authority.operator.begin() as connection:
            connection.exec_driver_sql("DROP TRIGGER reject_consume ON control.approvals")
            connection.exec_driver_sql("DROP FUNCTION control.reject_approval_consume()")
    b.broker.resume_approval(b.session, UUID(proposed.intent["actionId"]))
    assert b.destination.effects == before + [{"amount": 109}]


def test_owner_cli_uses_real_mfa_and_never_launches_work(
    environment: Environment, tmp_path: Path
) -> None:
    import json
    import subprocess
    import sys

    from mycelial.identity import PrincipalIdentity, TrustedIssuerKeys
    from mycelial.identity.human import HumanLogin, ManagementProfile
    from mycelial.identity.storage import NativeCredentials
    from tools.human_fixture import BrowserFlow

    e = environment
    b = e.broker
    proposed = propose(e, 110)
    identifier = proposed.intent["approvalRef"]
    before = list(b.destination.effects)
    trust = (
        b.authority.agent_settings.trusts[0]
        .model_copy(update={"audiences": [HUMAN_AUDIENCE]})
        .profile()
    )
    principal = PrincipalIdentity(
        UUID(HUMAN_SUBJECT),
        trust.issuer,
        HUMAN_SUBJECT,
        HUMAN_CLIENT,
        "owner_human",
        frozenset({"openid", "owner:records:read", "owner:approval:manage"}),
    )
    profile = ManagementProfile(
        trust,
        principal,
        f"{trust.issuer}/protocol/openid-connect/auth",
        f"{trust.issuer}/protocol/openid-connect/token",
        f"{trust.issuer}/protocol/openid-connect/revoke",
        principal.allowed_scopes,
    )
    keys = TrustedIssuerKeys(trust, tls=b.authority.fixture.tls)
    login = HumanLogin(
        profile, keys, NativeCredentials(profile.binding), tls=b.authority.fixture.tls
    )
    browser = BrowserFlow(b.authority.fixture)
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
        path = tmp_path / "owner-profile.json"
        path.write_text(json.dumps(public))

        def run(operation: str, *arguments: str) -> dict[str, Any]:
            result = subprocess.run(
                [
                    sys.executable,
                    "-m",
                    "mycelial",
                    "approval",
                    operation,
                    "--profile",
                    str(path),
                    "--url",
                    b.authority.agent_settings.control_origin,
                    "--agent-id",
                    b.authority.agent_settings.instance_id,
                    "--ca-file",
                    str(b.authority.fixture.directory / "tls.crt"),
                    "--json",
                    *arguments,
                ],
                capture_output=True,
                text=True,
                timeout=30,
                check=False,
            )
            assert result.returncode == 0 and result.stderr == ""
            value: dict[str, Any] = json.loads(result.stdout)
            return value

        assert run("show", "--approval-id", identifier)["state"] == "pending"
        assert len(run("list", "--limit", "1")["items"]) == 1
        granted = run(
            "grant",
            "--approval-id",
            identifier,
            "--expected-revision",
            "1",
            "--command-id",
            str(uuid4()),
        )
        assert granted["state"] == "granted"
        assert granted["grantedByPrincipalId"] == HUMAN_SUBJECT
        revoked = run(
            "revoke",
            "--approval-id",
            identifier,
            "--expected-revision",
            "2",
            "--command-id",
            str(uuid4()),
        )
        assert revoked["state"] == "revoked"
        assert b.destination.effects == before
        assert login.logout() == "revoked"
    finally:
        login.close()
        browser.close()
        keys.close()


def test_queued_grant_rechecks_stored_owner_scope_after_lock(environment: Environment) -> None:
    from concurrent.futures import ThreadPoolExecutor
    from threading import Event, current_thread

    import rfc8785
    from sqlalchemy import event

    from mycelial.identity import create_dpop_proof
    from mycelial.services.runtime import ServiceRuntime
    from mycelial.services.settings import ServiceFault

    e = environment
    b = e.broker
    proposed = propose(e, 111)
    identifier = UUID(proposed.intent["approvalRef"])
    path = (
        f"/v1/owner/agents/{b.authority.agent_settings.instance_id}/approvals/{identifier}/commands"
    )
    runtime = ServiceRuntime(b.authority.agent_settings, b.authority.authority.store)
    token = e.tokens.fetch_token("owner:approval:manage")
    waiting = Event()

    def observe_lock(*arguments: Any) -> None:
        if current_thread().name.startswith("queued-owner-grant") and (
            arguments[2] == "SELECT singleton FROM control.storage_usage FOR UPDATE"
        ):
            waiting.set()

    scopes: list[str] | None = None
    # Retention planning takes the storage lock first, on the ordinary pool.
    engines = [pool._engine for pool in (b.authority.pools.control, b.authority.pools.ordinary)]
    for engine in engines:
        event.listen(engine, "before_cursor_execute", observe_lock)
    try:
        identity = runtime.authenticate(
            f"DPoP {token.value}",
            create_dpop_proof(
                e.tokens.proof_key,
                "POST",
                b.authority.agent_settings.control_origin.rstrip("/") + path,
                access_token=token.value,
            ),
            "POST",
            path,
            "owner:approval:manage",
        )
        content = rfc8785.dumps(
            {
                "commandId": str(uuid4()),
                "approvalId": str(identifier),
                "expectedRevision": 1,
                "command": "grant",
            }
        )
        with ThreadPoolExecutor(max_workers=1, thread_name_prefix="queued-owner-grant") as workers:
            with b.authority.operator.begin() as connection:
                connection.execute(text("SELECT singleton FROM control.storage_usage FOR UPDATE"))
                scopes = list(
                    connection.execute(
                        text("SELECT scopes FROM control.principals WHERE principal_id=:id"),
                        {"id": UUID(AUTOMATION_SUBJECT)},
                    ).scalar_one()
                )
                future = workers.submit(e.store.change, identity, identifier, content)
                assert waiting.wait(10)
                connection.execute(
                    text(
                        "UPDATE control.principals SET "
                        "scopes=array_remove(scopes,'owner:approval:manage') WHERE principal_id=:id"
                    ),
                    {"id": UUID(AUTOMATION_SUBJECT)},
                )
            with pytest.raises(ServiceFault):
                future.result(timeout=15)
        assert e.client.read(identifier)["state"] == "pending"
    finally:
        for engine in engines:
            event.remove(engine, "before_cursor_execute", observe_lock)
        if scopes is not None:
            with b.authority.operator.begin() as connection:
                connection.execute(
                    text("UPDATE control.principals SET scopes=:scopes WHERE principal_id=:id"),
                    {"scopes": scopes, "id": UUID(AUTOMATION_SUBJECT)},
                )
        runtime.close()


def test_policy_withdrawal_after_consumption_blocks_queued_io(environment: Environment) -> None:
    from concurrent.futures import ThreadPoolExecutor

    from tests.integration.test_broker_postgres import make_broker
    from tools.broker_fixture import GateHttp

    e = environment
    b = e.broker
    proposed = propose(e, 112)
    grant(e, proposed)
    before = list(b.destination.effects)
    http = GateHttp(tls=b.destination.tls)
    broker = make_broker(b, http)
    try:
        with ThreadPoolExecutor(max_workers=1) as workers:
            future = workers.submit(
                broker.resume_approval, b.session, UUID(proposed.intent["actionId"])
            )
            try:
                assert http.entered.wait(10)
                assert e.client.read(UUID(proposed.intent["approvalRef"]))["state"] == "consumed"
                activate_policy(b, "deny")
            finally:
                http.released.set()
            stopped = future.result(timeout=15)
        assert stopped.receipt is not None
        assert stopped.receipt["effectState"] == "confirmed_not_applied"
        assert e.client.read(UUID(proposed.intent["approvalRef"]))["state"] == "consumed"
        assert b.destination.effects == before
    finally:
        http.released.set()
        http.close()
        activate_policy(b, "require_approval")


def test_revocation_keeps_reserved_safety_capacity_under_pressure(environment: Environment) -> None:
    e = environment
    b = e.broker
    proposed = propose(e, 113)
    granted = grant(e, proposed)
    with b.authority.operator.begin() as connection:
        prior = connection.execute(
            text("SELECT control_bytes,payload_bytes FROM control.storage_usage")
        ).one()
        connection.execute(text("UPDATE control.storage_usage SET payload_bytes=264241152"))
    try:
        revoked = e.client.change(
            UUID(proposed.intent["approvalRef"]),
            granted["revision"],
            command="revoke",
            command_id=uuid4(),
        )
        assert revoked["state"] == "revoked"
    finally:
        with b.authority.operator.begin() as connection:
            connection.execute(
                text("UPDATE control.storage_usage SET payload_bytes=:payload"),
                {"payload": prior.payload_bytes + 8192},
            )


@pytest.mark.parametrize("granted", [False, True])
def test_approval_wait_never_refreshes_context_deadline(
    environment: Environment, granted: bool
) -> None:
    import json
    import time
    from datetime import UTC, datetime, timedelta

    from mycelial.services.settings import ServiceFault

    e = environment
    b = e.broker
    with b.authority.operator.begin() as connection:
        previous = connection.execute(
            text("SELECT record FROM payload.compatibility_broker_jobs")
        ).scalar_one()
        short = json.loads(json.dumps(previous))
        deadline = datetime.now(UTC) + timedelta(seconds=3)
        short["job"]["completeBy"] = deadline.isoformat().replace("+00:00", "Z")
        short["job"]["context"]["completeBy"] = short["job"]["completeBy"]
        connection.execute(
            text("UPDATE payload.compatibility_broker_jobs SET record=CAST(:record AS jsonb)"),
            {"record": json.dumps(short)},
        )
    before = list(b.destination.effects)
    try:
        proposed = propose(e, 114)
        identifier = UUID(proposed.intent["approvalRef"])
        if granted:
            value = grant(e, proposed)
            assert datetime.fromisoformat(value["expiresAt"]) <= deadline
        time.sleep(max(0, (deadline - datetime.now(UTC)).total_seconds()) + 0.03)
        expired = e.client.read(identifier)
        assert expired["state"] == "expired"
        with pytest.raises(ServiceFault, match="conflict"):
            e.client.change(identifier, expired["revision"], command="grant", command_id=uuid4())
        stopped = b.broker.resume_approval(b.session, UUID(proposed.intent["actionId"]))
        assert stopped.receipt is not None
        assert stopped.receipt["effectState"] == "confirmed_not_applied"
        assert b.destination.effects == before
    finally:
        with b.authority.operator.begin() as connection:
            connection.execute(
                text("UPDATE payload.compatibility_broker_jobs SET record=CAST(:record AS jsonb)"),
                {"record": json.dumps(previous)},
            )


def test_foreign_context_cannot_probe_unavailable_private_action(environment: Environment) -> None:
    import json

    from mycelial.services.settings import ServiceFault

    e = environment
    b = e.broker
    proposed = propose(e, 115)
    identifier = UUID(proposed.intent["actionId"])
    before = list(b.destination.effects)
    with b.authority.operator.begin() as connection:
        previous = connection.execute(
            text("SELECT record FROM payload.compatibility_broker_jobs")
        ).scalar_one()
        body = connection.execute(
            text("SELECT body FROM payload.broker_actions WHERE action_id=:id"), {"id": identifier}
        ).scalar_one()
        changed = json.loads(json.dumps(previous))
        changed["job"]["context"]["taskRef"]["taskId"] = str(uuid4())
        connection.execute(
            text("UPDATE payload.compatibility_broker_jobs SET record=CAST(:record AS jsonb)"),
            {"record": json.dumps(changed)},
        )
        connection.execute(
            text("UPDATE payload.broker_actions SET body='{}' WHERE action_id=:id"),
            {"id": identifier},
        )
    try:
        for operation in (b.broker.inspect, b.broker.resume_approval):
            with pytest.raises(ServiceFault) as failure:
                operation(b.session, identifier)
            assert failure.value.status == 404
        assert b.destination.effects == before
    finally:
        with b.authority.operator.begin() as connection:
            connection.execute(
                text("UPDATE payload.compatibility_broker_jobs SET record=CAST(:record AS jsonb)"),
                {"record": json.dumps(previous)},
            )
            connection.execute(
                text(
                    "UPDATE payload.broker_actions SET body=CAST(:body AS jsonb) "
                    "WHERE action_id=:id"
                ),
                {"body": json.dumps(body), "id": identifier},
            )


def test_proposal_quota_fault_rolls_back_approval_and_action_together(
    environment: Environment,
) -> None:
    from mycelial.services.settings import ServiceFault
    from mycelial.services.store import CONTROL_LIMIT

    e = environment
    b = e.broker
    before = list(b.destination.effects)
    with b.authority.operator.begin() as connection:
        previous = connection.execute(
            text("SELECT control_bytes FROM control.storage_usage")
        ).scalar_one()
        approvals = connection.execute(text("SELECT count(*) FROM control.approvals")).scalar_one()
        actions = connection.execute(
            text("SELECT count(*) FROM control.broker_actions")
        ).scalar_one()
        connection.execute(
            text("UPDATE control.storage_usage SET control_bytes=:full"),
            {"full": CONTROL_LIMIT - 1000},
        )
    try:
        with pytest.raises(ServiceFault, match="rate_limited"):
            propose(e, 116)
        with b.authority.operator.begin() as connection:
            assert (
                connection.execute(text("SELECT count(*) FROM control.approvals")).scalar_one()
                == approvals
            )
            assert (
                connection.execute(text("SELECT count(*) FROM control.broker_actions")).scalar_one()
                == actions
            )
        assert b.destination.effects == before
    finally:
        with b.authority.operator.begin() as connection:
            connection.execute(
                text("UPDATE control.storage_usage SET control_bytes=:prior"), {"prior": previous}
            )


def activate_approval_limit(e: Environment, seconds: int) -> None:
    """Activate a reviewed local security lifetime through the real policy store."""
    import rfc8785

    from mycelial.identity.models import AuthenticatedIdentity
    from mycelial.limits import reference_limits
    from mycelial.services.pagination import PageQuery

    b = e.broker
    identity = AuthenticatedIdentity(
        UUID(int=301), UUID(b.authority.agent_settings.instance_id), "harness", "fresh"
    )
    page = b.policy.activations(identity, PageQuery())
    revision = next(
        (
            item["revision"]
            for item in page["items"]
            if item["kind"] == "limits" and item["state"] == "active"
        ),
        0,
    )
    body = reference_limits()
    body.update(name=f"approval-limit-{uuid4().hex}", approvalSeconds=seconds)
    b.policy.register(
        identity, rfc8785.dumps({"commandId": str(uuid4()), "kind": "limits", "body": body})
    )
    b.policy.change(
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


@pytest.mark.parametrize("source", ["inherited", "local"])
@pytest.mark.parametrize("boundary", ["claim", "io"])
def test_effective_approval_lifetime_binds_claim_and_queued_io(
    environment: Environment, source: str, boundary: str
) -> None:
    import time
    from concurrent.futures import ThreadPoolExecutor
    from dataclasses import replace
    from datetime import UTC, datetime

    from tests.integration.test_broker_postgres import context_authority, make_broker
    from tools.broker_fixture import GateHttp

    e = environment
    b = e.broker
    proposed = propose(e, 117)
    granted = grant(e, proposed)
    before = list(b.destination.effects)
    http = GateHttp(tls=b.destination.tls)
    broker = make_broker(b, http)
    if source == "inherited":
        # Installed context supplies an accepted ancestor's tighter bound. A
        # received request or model assertion cannot change this authority.
        broker.context_authority = lambda connection, session: replace(
            context_authority(b.authority, connection, session),
            inherited_limits=({"approvalSeconds": 1},),
        )

    def tighten_and_wait() -> None:
        if source == "local":
            activate_approval_limit(e, 1)
        elapsed = (datetime.now(UTC) - datetime.fromisoformat(granted["grantedAt"])).total_seconds()
        time.sleep(max(0, 1.05 - elapsed))

    try:
        identifier = UUID(proposed.intent["actionId"])
        if boundary == "claim":
            tighten_and_wait()
            http.released.set()
            stopped = broker.resume_approval(b.session, identifier)
        else:
            with ThreadPoolExecutor(max_workers=1) as workers:
                future = workers.submit(broker.resume_approval, b.session, identifier)
                try:
                    assert http.entered.wait(10)
                    tighten_and_wait()
                finally:
                    http.released.set()
                stopped = future.result(timeout=15)
        assert stopped.receipt is not None
        assert stopped.receipt["effectState"] == "confirmed_not_applied"
        assert b.destination.effects == before
        if boundary == "io":
            assert e.client.read(UUID(proposed.intent["approvalRef"]))["state"] == "consumed"
    finally:
        http.released.set()
        http.close()
        if source == "local":
            activate_approval_limit(e, 60)
