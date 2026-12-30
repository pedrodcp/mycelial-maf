"""Qualify live authority using real Keycloak, PostgreSQL, TLS ingress and SDKs."""

from __future__ import annotations

import json
import os
import platform
from collections.abc import Iterator
from dataclasses import dataclass
from datetime import UTC, datetime
from typing import Any
from uuid import UUID, uuid4

import httpx2
import pytest
import rfc8785
from joserfc import jwt
from joserfc.jwk import ECKey
from sqlalchemy import Engine, text

from mycelial.identity import ServiceTokenClient, create_dpop_proof
from mycelial.services.authority import AuthorityStore, LiveAuthority
from mycelial.services.database import DatabasePools, create_pool
from mycelial.services.delivery_client import DeliveryClient
from mycelial.services.network_client import NetworkClient
from mycelial.services.operator import register_membership_publisher, revoke_identity
from mycelial.services.settings import ServiceFault, ServiceSettings
from mycelial.services.store import ControlStore
from tests.integration.pages import every_page
from tools.authority_fixture import (
    PEER_AUDIENCE,
    PUBLISHER_CLIENT,
    PUBLISHER_SUBJECT,
    AuthorityFixture,
)
from tools.human_fixture import HUMAN_AUDIENCE
from tools.identity_fixture import CLIENT_ID
from tools.network_fixture import ADMIN_ID, NETWORK_ID, NETWORK_SERVICE_ID
from tools.service_fixture import start_service

pytestmark = [
    pytest.mark.acceptance("A12", "A13", "A61", "A63"),
    pytest.mark.skipif(
        os.environ.get("MYCELIAL_AUTHORITY_INTEGRATION") != "1" or platform.system() != "Linux",
        reason="requires explicit real PostgreSQL/Keycloak live-authority qualification",
    ),
]


@dataclass
class Environment:
    fixture: AuthorityFixture
    network_settings: ServiceSettings
    agent_settings: ServiceSettings
    operator: Engine
    pools: DatabasePools
    authority: AuthorityStore
    gate: LiveAuthority
    agent: NetworkClient
    publisher: DeliveryClient
    publisher_session: ServiceTokenClient
    service_container: str
    network_container: str


@pytest.fixture(scope="module")
def environment(request: pytest.FixtureRequest) -> Iterator[Environment]:
    # Existing cohorts use inert string parameters to isolate custody histories.
    # Only an explicitly supplied fixture subclass selects another topology.
    configured = getattr(request, "param", None)
    fixture_type: type[AuthorityFixture] = AuthorityFixture
    if isinstance(configured, type) and issubclass(configured, AuthorityFixture):
        fixture_type = configured
    fixture = fixture_type.start()
    assert isinstance(fixture, AuthorityFixture)
    sessions: list[ServiceTokenClient] = []
    clients: list[NetworkClient | DeliveryClient] = []
    pools = operator = None
    try:
        network_settings = fixture.provision_network()
        network_container = fixture.run_network(
            network_settings, os.environ["MYCELIAL_SERVICE_IMAGE"]
        )
        settings, migrator = fixture.provision(
            "authority",
            owner=UUID(fixture.owner_id).int,
            agent=UUID(fixture.agent_id).int,
            network=UUID(NETWORK_ID).int,
        )
        trust = settings.trusts[0].model_copy(
            update={
                "audiences": [HUMAN_AUDIENCE, PEER_AUDIENCE],
                "peer_audience": PEER_AUDIENCE,
            }
        )
        settings = settings.model_copy(update={"trusts": [trust]})
        operator = create_pool(migrator, 1, control=False)
        with operator.begin() as connection:
            connection.execute(
                text(
                    "INSERT INTO control.principals(principal_id,issuer,subject,client_id,kind,"
                    "scopes,enabled,network_id) VALUES (:principal,:issuer,:subject,:client,"
                    "'network_service',ARRAY['network:membership:publish'],true,:network)"
                ),
                {
                    "principal": UUID(NETWORK_SERVICE_ID),
                    "issuer": fixture.issuer,
                    "subject": PUBLISHER_SUBJECT,
                    "client": PUBLISHER_CLIENT,
                    "network": UUID(NETWORK_ID),
                },
            )
        register_membership_publisher(
            operator, UUID(NETWORK_ID), UUID(NETWORK_SERVICE_ID), UUID(fixture.agent_principal_id)
        )
        pools = DatabasePools(settings.database, "agent")
        authority = AuthorityStore(ControlStore(pools, settings))
        agent_session = ServiceTokenClient(
            CLIENT_ID,
            f"{fixture.issuer}/protocol/openid-connect/token",
            fixture.service_key,
            ECKey.generate_key("P-256"),
            tls=fixture.tls,
        )
        sessions.append(agent_session)
        agent = NetworkClient(
            network_settings.public_origin, UUID(NETWORK_ID), agent_session, tls=fixture.tls
        )
        clients.append(agent)
        for second in (False, True):
            if second:
                response = None
                with httpx2.Client(verify=fixture.tls, trust_env=False, timeout=10) as http:
                    response = fixture.agent_request(
                        http,
                        network_settings,
                        "POST",
                        "enrollment",
                        {
                            "commandId": str(uuid4()),
                            "networkId": NETWORK_ID,
                            "agentId": fixture.second_agent_id,
                            "principalId": fixture.second_principal_id,
                            "apiBaseUri": "https://second.example.test/",
                        },
                        second=True,
                    )
                assert response.status_code == 202
            else:
                agent.enroll(
                    UUID(fixture.agent_id),
                    UUID(fixture.agent_principal_id),
                    "https://first.example.test/",
                    command_id=uuid4(),
                )
        with fixture.admin_login() as login:
            admin = NetworkClient(
                network_settings.control_origin, UUID(NETWORK_ID), login, tls=fixture.tls
            )
            try:
                for identifier in (fixture.agent_id, fixture.second_agent_id):
                    admin.approve(UUID(identifier), 1, "admitted", command_id=uuid4())
            finally:
                admin.close()
        publisher_session = ServiceTokenClient(
            PUBLISHER_CLIENT,
            f"{fixture.issuer}/protocol/openid-connect/token",
            fixture.publisher_key,
            ECKey.generate_key("P-256"),
            tls=fixture.tls,
        )
        sessions.append(publisher_session)
        publisher = DeliveryClient(
            settings.control_origin, UUID(settings.instance_id), publisher_session, tls=fixture.tls
        )
        clients.append(publisher)
        service = start_service(fixture, settings, os.environ["MYCELIAL_SERVICE_IMAGE"])
        yield Environment(
            fixture,
            network_settings,
            settings,
            operator,
            pools,
            authority,
            LiveAuthority(
                authority, agent, issuer=fixture.issuer, principal=UUID(fixture.agent_principal_id)
            ),
            agent,
            publisher,
            publisher_session,
            service,
            network_container,
        )
    finally:
        for client in clients:
            client.close()
        for session in sessions:
            session.close()
        if pools is not None:
            pools.close()
        if operator is not None:
            operator.dispose()
        fixture.close()


def membership_event(
    environment: Environment, state: str, revision: int, *, event_id: str | None = None
) -> bytes:
    fixture = environment.fixture
    return rfc8785.dumps(
        {
            "sourceId": NETWORK_ID,
            "eventId": event_id or str(uuid4()),
            "typeRef": {"name": "membership.changed", "version": "1"},
            "payload": {
                "networkId": NETWORK_ID,
                "agentId": fixture.agent_id,
                "ownerId": fixture.owner_id,
                "principalId": fixture.agent_principal_id,
                "state": state,
                "revision": revision,
                "changedAt": datetime.now(UTC).isoformat().replace("+00:00", "Z"),
                "changedByPrincipalId": ADMIN_ID,
                "reasonCode": "authority_change",
            },
        }
    )


def test_events_are_authenticated_durable_and_never_reinstate(environment: Environment) -> None:
    e = environment
    sender, recipient = UUID(e.fixture.agent_id), UUID(e.fixture.second_agent_id)
    assert e.gate.verify(sender, recipient).members == ((sender, 2), (recipient, 2))
    content = membership_event(e, "suspended", 3)
    receipt = e.publisher.publish_membership_event(content)
    assert receipt["processingState"] == "processed"
    assert e.publisher.publish_membership_event(content) == receipt
    with pytest.raises(ServiceFault, match="stale_membership_authority"):
        e.gate.verify(sender, recipient)
    assert next(row for row in e.authority.facts() if row["agent_id"] == sender)["blocked"]
    e.publisher.publish_membership_event(membership_event(e, "approved", 2))
    assert next(row for row in e.authority.facts() if row["agent_id"] == sender)["revision"] == 3
    # Explicit remote fault: contradictory same-revision status must never clear the hold.
    with e.operator.begin() as connection:
        connection.execute(
            text("UPDATE control.membership_observations SET revision=2 WHERE agent_id=:id"),
            {"id": sender},
        )
    with pytest.raises(ServiceFault, match="membership_revision_conflict"):
        e.gate.verify(sender, recipient)
    # Recover via real administrator lifecycle, never a newer approval event.
    with e.fixture.admin_login() as login:
        admin = NetworkClient(
            e.network_settings.control_origin, UUID(NETWORK_ID), login, tls=e.fixture.tls
        )
        try:
            record = admin.suspend(sender, 2, "security", command_id=uuid4())
            assert record["revision"] == 3
            with pytest.raises(ServiceFault) as denied:
                e.gate.verify(sender, recipient)
            assert denied.value.status == 403
            approved = admin.approve(sender, 3, "reviewed", command_id=uuid4())
            assert approved["revision"] == 4
            e.publisher.publish_membership_event(membership_event(e, "approved", 4))
            assert next(row for row in e.authority.facts() if row["agent_id"] == sender)["blocked"]
            assert e.gate.verify(sender, recipient).members == ((sender, 4), (recipient, 2))
        finally:
            admin.close()


def test_peer_event_scope_proof_source_and_audience_cannot_be_substituted(
    environment: Environment,
) -> None:
    e = environment
    content = membership_event(e, "approved", 4)
    uri = f"{e.agent_settings.control_origin}v1/agents/{e.fixture.agent_id}/events"
    token = e.publisher_session.fetch_token("network:membership:publish")
    proof = create_dpop_proof(e.publisher_session.proof_key, "POST", uri, access_token=token.value)
    with httpx2.Client(verify=e.fixture.tls, trust_env=False, timeout=10) as client:
        headers = {
            "Authorization": f"DPoP {token.value}",
            "DPoP": proof,
            "Content-Type": "application/json",
        }
        assert client.post(uri, content=content, headers=headers).status_code == 202
        assert client.post(uri, content=content, headers=headers).status_code == 401
        assert client.post(uri, content=content).status_code == 401
        wrong = dict(json.loads(content))
        wrong["sourceId"] = str(uuid4())
        with pytest.raises(ServiceFault, match="forbidden"):
            e.publisher.publish_membership_event(rfc8785.dumps(wrong))
        for field in ("agentId", "ownerId", "principalId"):
            substituted = json.loads(content)
            substituted["payload"][field] = str(uuid4())
            with pytest.raises(ServiceFault, match="forbidden"):
                e.publisher.publish_membership_event(rfc8785.dumps(substituted))
        owner_uri = (
            f"{e.agent_settings.control_origin}v1/owner/agents/{e.fixture.agent_id}/diagnostics"
        )
        assert client.get(
            owner_uri,
            headers={
                "Authorization": f"DPoP {token.value}",
                "DPoP": create_dpop_proof(
                    e.publisher_session.proof_key, "GET", owner_uri, access_token=token.value
                ),
            },
        ).status_code in {401, 403, 404}


def test_live_authority_is_required_despite_warm_issuer_keys_and_survives_restart(
    environment: Environment,
) -> None:
    e = environment
    sender, recipient = UUID(e.fixture.agent_id), UUID(e.fixture.second_agent_id)
    e.gate.verify(sender, recipient)
    # A real network listener outage must not reuse the previous approval.
    container = e.network_container
    e.fixture.docker("stop", "--time", "1", container)
    try:
        with pytest.raises(ServiceFault):
            e.gate.verify(sender, recipient)
        restarted = AuthorityStore(ControlStore(e.pools, e.agent_settings))
        assert all(row["blocked"] for row in restarted.facts())
        assert any(row["reason_code"] == "authority_unavailable" for row in restarted.facts())
    finally:
        e.fixture.docker("start", container)
    # The same SDK performs a new network exchange after real service restart.
    import time

    deadline = time.monotonic() + 30
    while True:
        try:
            e.gate.verify(sender, recipient)
            break
        except ServiceFault:
            if time.monotonic() >= deadline:
                raise
            time.sleep(1)


def test_one_stale_counterparty_does_not_erase_a_learned_suspension(
    environment: Environment,
) -> None:
    e = environment
    sender, recipient = uuid4(), uuid4()
    states = [("approved", 1), ("approved", 1)]

    def reply(request: httpx2.Request) -> httpx2.Response:
        if request.url.host == "issuer.test":
            return httpx2.Response(
                200,
                json={
                    "access_token": jwt.encode(
                        {"alg": "RS256", "kid": "fixture-key"},
                        {"iss": e.fixture.issuer, "azp": CLIENT_ID},
                        e.fixture.service_key,
                        algorithms=["RS256"],
                    ),
                    "token_type": "DPoP",
                    "expires_in": 300,
                },
            )
        body = json.loads(request.content)
        return httpx2.Response(
            200,
            json={
                "queryId": body["queryId"],
                "networkId": NETWORK_ID,
                "checkedAt": datetime.now(UTC).isoformat().replace("+00:00", "Z"),
                "members": [
                    {"agentId": identifier, "state": state, "revision": revision}
                    for identifier, (state, revision) in zip(body["agentIds"], states, strict=True)
                ],
            },
        )

    # Only the external network/issuer response is fault injected. Local durable
    # state, revision handling, transactions and restart reads use real PostgreSQL.
    transport = httpx2.MockTransport(reply)
    session = ServiceTokenClient(
        CLIENT_ID,
        "https://issuer.test/token",
        e.fixture.service_key,
        ECKey.generate_key("P-256"),
        transport=transport,
    )
    network = NetworkClient("https://network.test/", UUID(NETWORK_ID), session, transport=transport)
    gate = LiveAuthority(
        e.authority, network, issuer=e.fixture.issuer, principal=UUID(e.fixture.agent_principal_id)
    )
    try:
        original = gate.verify(sender, recipient)
        states[:] = [("suspended", 1), ("approved", 1)]
        with pytest.raises(ServiceFault, match="membership_revision_conflict"):
            gate.verify(sender, recipient)
        with e.pools.control.begin() as connection:
            with pytest.raises(ServiceFault, match="membership_not_approved"):
                gate.assert_current(connection, original)
        states[:] = [("approved", 1), ("approved", 1)]
        with pytest.raises(ServiceFault, match="membership_not_approved"):
            gate.verify(sender, recipient)
        states[:] = [("approved", 2), ("approved", 2)]
        gate.verify(sender, recipient)
        states[:] = [("suspended", 3), ("unknown", 0)]
        with pytest.raises(ServiceFault, match="stale_membership_authority"):
            gate.verify(sender, recipient)
        fact = next(row for row in e.authority.facts() if row["agent_id"] == sender)
        assert fact["revision"] == 3 and fact["state"] == "suspended" and fact["blocked"]
        states[:] = [("approved", 1), ("approved", 1)]
        with pytest.raises(ServiceFault, match="stale_membership_authority"):
            gate.verify(sender, recipient)
        fact = next(row for row in e.authority.facts() if row["agent_id"] == sender)
        assert fact["revision"] == 3 and fact["blocked"]
    finally:
        gate.deactivate(sender)
        gate.deactivate(recipient)
        network.close()
        session.close()


def test_verified_identity_is_rechecked_after_a_locally_committed_revocation(
    environment: Environment,
) -> None:
    from mycelial.services.runtime import ServiceRuntime

    e = environment
    session = ServiceTokenClient(
        PUBLISHER_CLIENT,
        f"{e.fixture.issuer}/protocol/openid-connect/token",
        e.fixture.publisher_key,
        ECKey.generate_key("P-256"),
        tls=e.fixture.tls,
    )
    runtime = ServiceRuntime(e.agent_settings, e.authority.store)
    try:
        token = session.fetch_token("network:membership:publish")
        path = f"/v1/agents/{e.fixture.agent_id}/events"
        identity = runtime.authenticate_membership_event(
            f"DPoP {token.value}",
            create_dpop_proof(
                session.proof_key,
                "POST",
                e.agent_settings.control_origin.rstrip("/") + path,
                access_token=token.value,
            ),
            path,
        )
        assert identity.trust is not None
        revoke_identity(
            e.operator, e.fixture.issuer, "proof", session.proof_key.thumbprint(), "compromised"
        )
        # This is the authenticated-but-queued compatibility boundary. The public
        # verifier's original identity cannot authorize a later protected mutation.
        with pytest.raises(ServiceFault, match="identity_revoked"):
            e.authority.receive_event(identity, membership_event(e, "approved", 4))
    finally:
        runtime.close()
        session.close()


def test_reconciliation_cursor_wraps_after_own_only_final_page(environment: Environment) -> None:
    e = environment
    own = UUID(e.fixture.agent_id)
    own_fact = next(row for row in e.authority.facts() if row["agent_id"] == own)
    peers = [UUID(f"00000000-0000-4000-8000-{index:012x}") for index in range(16, 66)]
    assert all(peer < own for peer in peers)
    remote_revision = [1]

    def reply(request: httpx2.Request) -> httpx2.Response:
        if request.url.host == "issuer.test":
            return httpx2.Response(
                200,
                json={
                    "access_token": jwt.encode(
                        {"alg": "RS256", "kid": "fixture-key"},
                        {"iss": e.fixture.issuer, "azp": CLIENT_ID},
                        e.fixture.service_key,
                        algorithms=["RS256"],
                    ),
                    "token_type": "DPoP",
                    "expires_in": 300,
                },
            )
        body = json.loads(request.content)
        return httpx2.Response(
            200,
            json={
                "queryId": body["queryId"],
                "networkId": NETWORK_ID,
                "checkedAt": datetime.now(UTC).isoformat().replace("+00:00", "Z"),
                "members": [
                    {
                        "agentId": identifier,
                        "revision": own_fact["revision"]
                        if identifier == str(own)
                        else remote_revision[0],
                        "state": own_fact["state"]
                        if identifier == str(own)
                        else "approved"
                        if remote_revision[0] == 1
                        else "suspended",
                    }
                    for identifier in body["agentIds"]
                ],
            },
        )

    transport = httpx2.MockTransport(reply)
    session = ServiceTokenClient(
        CLIENT_ID,
        "https://issuer.test/token",
        e.fixture.service_key,
        ECKey.generate_key("P-256"),
        transport=transport,
    )
    network = NetworkClient("https://network.test/", UUID(NETWORK_ID), session, transport=transport)
    gate = LiveAuthority(
        e.authority, network, issuer=e.fixture.issuer, principal=UUID(e.fixture.agent_principal_id)
    )
    with e.operator.begin() as connection:
        previous = list(
            connection.execute(
                text("SELECT agent_id FROM control.membership_observations WHERE active")
            ).scalars()
        )
        connection.execute(text("UPDATE control.membership_observations SET active=false"))
        connection.execute(text("SELECT singleton FROM control.storage_usage FOR UPDATE"))
        for peer in peers:
            e.authority.observe(connection, peer, 1, "approved", live=True)
        connection.execute(
            text("UPDATE control.membership_observations SET active=true WHERE agent_id=ANY(:ids)"),
            {"ids": [*peers, own]},
        )
    try:
        gate.reconcile()  # First 50 peers.
        remote_revision[0] = 2
        gate.reconcile()  # Own UUID alone in the last page.
        gate.reconcile()  # Must wrap and observe the changed first 50 again.
        facts = {row["agent_id"]: row for row in e.authority.facts()}
        assert all(facts[peer]["revision"] == 2 and facts[peer]["blocked"] for peer in peers)
    finally:
        with e.operator.begin() as connection:
            connection.execute(text("UPDATE control.membership_observations SET active=false"))
            connection.execute(
                text(
                    "UPDATE control.membership_observations SET active=true "
                    "WHERE agent_id=ANY(:ids)"
                ),
                {"ids": previous},
            )
        network.close()
        session.close()


def test_clock_trust_failure_blocks_fresh_identity_authority(
    environment: Environment,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    import time

    e = environment
    future = time.time() + 30
    with monkeypatch.context() as patch:
        patch.setattr("mycelial.services.database.time.time", lambda: future)
        with pytest.raises(ServiceFault, match="untrustworthy_clock"):
            e.authority.store.check_identity_trust(e.fixture.issuer, "issuer", "agent", "proof")


def test_dispatch_denial_preserves_queue_and_lost_send_remains_uncertain(
    environment: Environment,
) -> None:
    from mycelial.identity.models import AuthenticatedIdentity
    from mycelial.services.coordinator import DeliveryCoordinator, OutgoingDelivery
    from mycelial.services.delivery import DeliveryStore

    e = environment
    # The compatibility harness owns this DB's coordinator while testing dispatch.
    e.fixture.docker("stop", "--time", "1", e.service_container)
    with e.operator.begin() as connection:
        connection.execute(text("UPDATE control.coordinator SET expires_at='-infinity'"))
    coordinator = DeliveryCoordinator(
        DeliveryStore(e.authority.store), authority=e.gate, compatibility_only=True
    )
    assert coordinator.acquire()
    identifier = uuid4()
    body: dict[str, Any] = {
        "protocolVersion": "1",
        "kind": "work.withdraw",
        "messageId": str(uuid4()),
        "sentAt": datetime.now(UTC).isoformat().replace("+00:00", "Z"),
        "networkId": NETWORK_ID,
        "senderAgentId": e.fixture.agent_id,
        "recipientAgentId": e.fixture.second_agent_id,
        "payload": {"requestId": str(uuid4())},
    }
    sent: list[dict[str, Any]] = []

    def lost_reply(message: dict[str, Any]) -> dict[str, Any]:
        sent.append(message)
        raise ServiceFault("synthetic_lost_reply")

    try:
        with e.pools.ordinary.begin() as connection:
            connection.execute(text("SELECT singleton FROM control.storage_usage FOR UPDATE"))
            coordinator.enqueue(connection, OutgoingDelivery(identifier, UUID(int=301), body))
        identity = AuthenticatedIdentity(
            UUID(NETWORK_SERVICE_ID),
            UUID(e.fixture.agent_id),
            "compatibility",
            "fresh-authentication-checked",
        )
        e.authority.receive_event(identity, membership_event(e, "suspended", 5))
        with pytest.raises(ServiceFault, match="stale_membership_authority"):
            coordinator.dispatch_one(lost_reply)
        assert sent == []
        with e.pools.control.begin() as connection:
            assert (
                connection.execute(
                    text("SELECT state FROM control.outbox WHERE intent_id=:id"), {"id": identifier}
                ).scalar_one()
                == "pending"
            )
        with e.fixture.admin_login() as login:
            admin = NetworkClient(
                e.network_settings.control_origin, UUID(NETWORK_ID), login, tls=e.fixture.tls
            )
            try:
                admin.suspend(UUID(e.fixture.agent_id), 4, "suspended", command_id=uuid4())
                admin.approve(UUID(e.fixture.agent_id), 5, "reviewed", command_id=uuid4())
            finally:
                admin.close()
        assert coordinator.acquire()
        with pytest.raises(ServiceFault, match="synthetic_lost_reply"):
            coordinator.dispatch_one(lost_reply)
        assert sent == [body]
        with e.pools.control.begin() as connection:
            assert (
                connection.execute(
                    text("SELECT state FROM control.outbox WHERE intent_id=:id"), {"id": identifier}
                ).scalar_one()
                == "uncertain"
            )
        e.authority.receive_event(identity, membership_event(e, "suspended", 7))
        with e.operator.begin() as connection:
            connection.execute(
                text(
                    "UPDATE control.outbox SET due_at='-infinity',"
                    "claim_until='-infinity' WHERE intent_id=:id"
                ),
                {"id": identifier},
            )
        with pytest.raises(ServiceFault, match="stale_membership_authority"):
            coordinator.dispatch_one(lost_reply)
        assert sent == [body]
        with e.pools.control.begin() as connection:
            assert (
                connection.execute(
                    text("SELECT state FROM control.outbox WHERE intent_id=:id"), {"id": identifier}
                ).scalar_one()
                == "uncertain"
            )
    finally:
        e.fixture.docker("start", e.service_container)


def test_periodic_active_reconciliation_observes_revision_within_ten_seconds(
    environment: Environment,
) -> None:
    import time

    from tools.identity_fixture import write_private

    e = environment
    # Restore the deliberately held revision from the dispatch-race scenario.
    with e.fixture.admin_login() as login:
        admin = NetworkClient(
            e.network_settings.control_origin, UUID(NETWORK_ID), login, tls=e.fixture.tls
        )
        try:
            admin.suspend(UUID(e.fixture.agent_id), 6, "security", command_id=uuid4())
            admin.approve(UUID(e.fixture.agent_id), 7, "reviewed", command_id=uuid4())
        finally:
            admin.close()
    e.gate.verify(UUID(e.fixture.agent_id), UUID(e.fixture.second_agent_id))
    assertion_path = e.fixture.directory / "network-active-client.json"
    proof_path = e.fixture.directory / "network-active-proof.json"
    profile_path = e.fixture.directory / "network-active-profile.json"
    write_private(assertion_path, json.dumps(e.fixture.service_key.as_dict(private=True)))
    write_private(proof_path, json.dumps(ECKey.generate_key("P-256").as_dict(private=True)))
    write_private(
        profile_path,
        json.dumps(
            {
                "version": 1,
                "networkId": NETWORK_ID,
                "agentId": e.fixture.agent_id,
                "principalId": e.fixture.agent_principal_id,
                "clientId": CLIENT_ID,
                "tokenEndpoint": f"{e.fixture.issuer}/protocol/openid-connect/token",
                "assertionKeyFile": str(assertion_path),
                "proofKeyFile": str(proof_path),
            }
        ),
    )
    e.fixture.docker("stop", "--time", "1", e.service_container)
    configured = e.agent_settings.model_copy(
        update={
            "network_origin": e.network_settings.public_origin,
            "network_issuer": e.fixture.issuer,
            "network_agent_profile": str(profile_path),
            "network_ca_file": str(e.fixture.directory / "tls.crt"),
        }
    )
    e.service_container = start_service(e.fixture, configured, os.environ["MYCELIAL_SERVICE_IMAGE"])
    with e.fixture.admin_login() as login:
        admin = NetworkClient(
            e.network_settings.control_origin, UUID(NETWORK_ID), login, tls=e.fixture.tls
        )
        try:
            started = time.monotonic()
            admin.suspend(UUID(e.fixture.agent_id), 8, "poll_detected", command_id=uuid4())
            deadline = started + 10
            while True:
                fact = next(
                    row for row in e.authority.facts() if str(row["agent_id"]) == e.fixture.agent_id
                )
                if fact["revision"] == 9 and fact["blocked"]:
                    break
                assert time.monotonic() < deadline
                time.sleep(0.1)
            # Authorized owner sees a reason; this does not assert confirmed worker stopping.
            owner = ServiceTokenClient(
                "owner-automation",
                f"{e.fixture.issuer}/protocol/openid-connect/token",
                e.fixture.service_key,
                ECKey.generate_key("P-256"),
                tls=e.fixture.tls,
            )
            try:
                token = owner.fetch_token("owner:records:read")
                uri = (
                    f"{e.agent_settings.control_origin}v1/owner/agents/"
                    f"{e.fixture.agent_id}/diagnostics"
                )
                with httpx2.Client(verify=e.fixture.tls, trust_env=False, timeout=10) as http:
                    response = http.get(
                        uri,
                        headers={
                            "Authorization": f"DPoP {token.value}",
                            "DPoP": create_dpop_proof(
                                owner.proof_key, "GET", uri, access_token=token.value
                            ),
                        },
                    )
                assert response.status_code == 200
                assert "membership_suspended" in response.json()["faultCodes"]
            finally:
                owner.close()
        finally:
            admin.close()


def test_real_publisher_delivers_the_administrator_committed_change_intent(
    environment: Environment,
) -> None:
    import time

    from mycelial.services.membership_publisher import MembershipPublisher, PublisherProfile
    from mycelial.services.operator import register_membership_receiver
    from tools.identity_fixture import write_private

    e = environment
    privileged = e.fixture.operator_settings().model_copy(
        update={"name": e.network_settings.database.name}
    )
    operator = create_pool(privileged, 1, control=False)
    pools = DatabasePools(e.network_settings.database, "network")
    assertion = e.fixture.directory / "publisher-assertion.json"
    proof = e.fixture.directory / "publisher-proof.json"
    write_private(assertion, json.dumps(e.fixture.publisher_key.as_dict(private=True)))
    write_private(proof, json.dumps(ECKey.generate_key("P-256").as_dict(private=True)))
    profile = PublisherProfile.model_validate_json(
        json.dumps(
            {
                "version": 1,
                "networkId": NETWORK_ID,
                "principalId": NETWORK_SERVICE_ID,
                "issuer": e.fixture.issuer,
                "clientId": PUBLISHER_CLIENT,
                "tokenEndpoint": f"{e.fixture.issuer}/protocol/openid-connect/token",
                "assertionKeyFile": str(assertion),
                "proofKeyFile": str(proof),
                "caFile": str(e.fixture.directory / "tls.crt"),
            }
        )
    )
    publisher = MembershipPublisher(ControlStore(pools, e.network_settings), profile)
    try:
        with operator.begin() as connection:
            connection.execute(
                text(
                    "UPDATE control.principals SET subject=:subject,client_id=:client "
                    "WHERE principal_id=:id"
                ),
                {
                    "subject": PUBLISHER_SUBJECT,
                    "client": PUBLISHER_CLIENT,
                    "id": UUID(NETWORK_SERVICE_ID),
                },
            )
        register_membership_receiver(
            operator, UUID(e.fixture.agent_id), e.agent_settings.control_origin
        )
        # No receiver exists for the foreign agent. Its private membership record
        # stays on the network and can never be broadcast to this receiver.
        with e.fixture.admin_login() as login:
            admin = NetworkClient(
                e.network_settings.control_origin, UUID(NETWORK_ID), login, tls=e.fixture.tls
            )
            try:
                record = admin.approve(UUID(e.fixture.agent_id), 9, "reviewed", command_id=uuid4())
                assert record["revision"] == 10
                deadline = time.monotonic() + 30
                while time.monotonic() < deadline and publisher.poll():
                    pass
                with operator.begin() as connection:
                    intent = (
                        connection.execute(
                            text(
                                "SELECT e.event_id,p.body,e.state FROM "
                                "control.membership_change_events e "
                                "JOIN payload.membership_change_events p USING(event_id) "
                                "WHERE e.agent_id=:agent AND e.revision=10"
                            ),
                            {"agent": UUID(e.fixture.agent_id)},
                        )
                        .mappings()
                        .one()
                    )
                assert intent["body"]["payload"] == record
                assert intent["state"] == "recorded"
                with e.pools.control.begin() as connection:
                    assert (
                        connection.execute(
                            text(
                                "SELECT receipt FROM control.membership_events WHERE event_id=:id"
                            ),
                            {"id": str(intent["event_id"])},
                        ).scalar_one()["processingState"]
                        == "processed"
                    )
                # The actual approved event remains only a hint until a fresh check.
                fact = next(
                    row for row in e.authority.facts() if str(row["agent_id"]) == e.fixture.agent_id
                )
                assert fact["revision"] == 10
                e.gate.verify(UUID(e.fixture.agent_id), UUID(e.fixture.second_agent_id))
            finally:
                admin.close()
    finally:
        publisher.close()
        pools.close()
        operator.dispose()


def test_persisted_client_compromise_denies_unexpired_tokens_after_restart(
    environment: Environment,
) -> None:
    e = environment
    revoke_identity(e.operator, e.fixture.issuer, "client", PUBLISHER_CLIENT, "compromised")
    with pytest.raises(ServiceFault, match="unauthenticated"):
        e.publisher.publish_membership_event(membership_event(e, "approved", 4))
    from mycelial.identity._http import IdentityHttp
    from mycelial.services.transport import authenticated_request
    from tools.service_fixture import wait_for_service_ready

    owner = ServiceTokenClient(
        "owner-automation",
        f"{e.fixture.issuer}/protocol/openid-connect/token",
        e.fixture.service_key,
        ECKey.generate_key("P-256"),
        tls=e.fixture.tls,
    )
    http = IdentityHttp(e.fixture.tls, request_deadline=5)
    uri = f"{e.agent_settings.control_origin}v1/owner/agents/{e.fixture.agent_id}/diagnostics"

    def authenticated_control_ready() -> None:
        record = authenticated_request(
            http, owner, "GET", uri, "owner:records:read", "DiagnosticsRecord", 200, None
        )
        assert record["agentId"] == e.fixture.agent_id
        assert "identity_revoked" in record["faultCodes"]

    try:
        for _ in range(3):
            e.fixture.docker("restart", e.service_container)
            # Cold issuer caches, DB startup probes and listener binding happen
            # before a restarted process can prove this persisted denial.
            wait_for_service_ready(
                e.fixture,
                e.agent_settings,
                e.service_container,
                authenticated_probe=authenticated_control_ready,
            )
            with pytest.raises(ServiceFault, match="unauthenticated"):
                e.publisher.publish_membership_event(membership_event(e, "approved", 4))
    finally:
        http.close()
        owner.close()
    # Runtime DML cannot erase operator compromise evidence.
    from sqlalchemy.exc import SQLAlchemyError

    with pytest.raises(SQLAlchemyError), e.pools.control.begin() as connection:
        connection.execute(text("DELETE FROM control.identity_revocations"))


def test_administrator_suspension_and_removal_survive_ordinary_storage_pressure(
    environment: Environment,
) -> None:
    from mycelial.services.operator import report_disk_usage

    e = environment
    privileged = e.fixture.operator_settings().model_copy(
        update={"name": e.network_settings.database.name}
    )
    operator = create_pool(privileged, 1, control=False)
    try:
        with e.fixture.admin_login() as login:
            admin = NetworkClient(
                e.network_settings.control_origin, UUID(NETWORK_ID), login, tls=e.fixture.tls
            )
            try:
                with e.fixture.disk_faults(), operator.begin() as connection:
                    connection.execute(
                        text(
                            "UPDATE control.storage_usage SET "
                            "control_bytes=130023424,payload_bytes=264241152"
                        )
                    )
                with e.fixture.disk_faults():
                    report_disk_usage(operator, 90)
                    command = uuid4()
                    result = admin.suspend(
                        UUID(e.fixture.second_agent_id), 2, "safety", command_id=command
                    )
                    assert result["state"] == "suspended" and result["revision"] == 3
                    # The administrative result/event use the reserved payload
                    # dimension, never a raw copy in control accounting/backups.
                    with operator.begin() as connection:
                        usage = (
                            connection.execute(
                                text(
                                    "SELECT control_bytes,payload_bytes,proof_replay_bytes,"
                                    "(SELECT sum(logical_bytes) FROM control.proof_replay) "
                                    "AS retained_replay_bytes "
                                    "FROM control.storage_usage"
                                )
                            )
                            .mappings()
                            .one()
                        )
                        assert 264241152 < usage["payload_bytes"] < 268435456
                        assert 130023424 < usage["control_bytes"] < 134217728
                        assert usage["proof_replay_bytes"] == usage["retained_replay_bytes"] > 0
                        connection.execute(
                            text("UPDATE control.storage_usage SET control_bytes=1000000")
                        )
                    # Growing only proof/control metadata must still work while
                    # legitimate safety payload occupies the reserved dimension.
                    facts = e.agent.status(
                        [UUID(e.fixture.agent_id), UUID(e.fixture.second_agent_id)]
                    )
                    assert facts["members"][1]["state"] == "suspended"
                    report_disk_usage(operator, 10)
                    with pytest.raises(ServiceFault, match="rate_limited"):
                        e.agent.publish_endpoint(
                            UUID(e.fixture.agent_id),
                            "https://first.example.test/",
                            [],
                            0,
                            reported_at=datetime.now(UTC).isoformat().replace("+00:00", "Z"),
                            command_id=uuid4(),
                        )
                    report_disk_usage(operator, 90)
                    with operator.begin() as connection:
                        connection.execute(
                            text(
                                "UPDATE control.storage_usage SET payload_bytes=268435456,"
                                "control_bytes=:bytes"
                            ),
                            {"bytes": usage["control_bytes"]},
                        )
                    assert (
                        admin.suspend(
                            UUID(e.fixture.second_agent_id), 2, "safety", command_id=command
                        )
                        == result
                    )
                    removal_command = uuid4()
                    # Full payload storage prevents a new private acknowledgement.
                    # The authenticated safety transition still withdraws membership.
                    with pytest.raises(ServiceFault, match="temporarily_unavailable") as pending:
                        admin.remove(
                            UUID(e.fixture.second_agent_id),
                            3,
                            "no_space",
                            command_id=removal_command,
                        )
                    assert pending.value.status == 503
                    removed = next(
                        row
                        for row in admin.members()["items"]
                        if row["agentId"] == e.fixture.second_agent_id
                    )
                    assert removed["state"] == "removed" and removed["revision"] == 4
                    members = [row["agentId"] for row in every_page(admin.members)]
                    assert len(members) == len(set(members))
                    assert {e.fixture.agent_id, e.fixture.second_agent_id} <= set(members)
                    assert removed["reasonCode"] == "reason_unavailable"
                    assert removed["reasonAvailable"] is False
                    with operator.begin() as connection:
                        evidence = (
                            connection.execute(
                                text(
                                    "SELECT capture_gap, EXISTS(SELECT 1 FROM control.commands "
                                    "WHERE command_id=:command) AS acknowledged "
                                    "FROM control.retention_health WHERE singleton"
                                ),
                                {"command": removal_command},
                            )
                            .mappings()
                            .one()
                        )
                        assert evidence["capture_gap"] and not evidence["acknowledged"]
                        connection.execute(
                            text("UPDATE control.storage_usage SET payload_bytes=:bytes"),
                            {"bytes": usage["payload_bytes"]},
                        )
                    with pytest.raises(ServiceFault, match="conflict"):
                        admin.remove(
                            UUID(e.fixture.second_agent_id),
                            3,
                            "no_space",
                            command_id=removal_command,
                        )
                    with pytest.raises(ServiceFault, match="temporarily_unavailable") as reopening:
                        admin.approve(
                            UUID(e.fixture.second_agent_id), 4, "reopen", command_id=uuid4()
                        )
                    assert reopening.value.status == 503
                    assert (
                        next(
                            row
                            for row in admin.members()["items"]
                            if row["agentId"] == e.fixture.second_agent_id
                        )
                        == removed
                    )
            finally:
                admin.close()
    finally:
        with operator.begin() as connection:
            connection.execute(
                text("UPDATE control.storage_usage SET control_bytes=1000000,payload_bytes=1000000")
            )
        operator.dispose()


def test_nonempty_legacy_upgrade_preserves_reason_and_rolls_back_without_payload_headroom(
    environment: Environment,
) -> None:
    import secrets
    from pathlib import Path

    from alembic import command
    from alembic.config import Config

    from mycelial.services import database
    from mycelial.services.database import migrate
    from mycelial.services.operator import provision_database
    from tools.identity_fixture import write_private

    e = environment
    suffix = uuid4().hex[:12]
    runtime_password = e.fixture.directory / f"legacy-{suffix}.runtime.password"
    migrator_password = e.fixture.directory / f"legacy-{suffix}.migrator.password"
    write_private(runtime_password, secrets.token_urlsafe(32))
    write_private(migrator_password, secrets.token_urlsafe(32))
    runtime = e.fixture.operator_settings().model_copy(
        update={
            "name": f"legacy_{suffix}",
            "role": f"runtime_{suffix}",
            "password_file": str(runtime_password),
        }
    )
    migrator = runtime.model_copy(
        update={"role": f"migrator_{suffix}", "password_file": str(migrator_password)}
    )
    provision_database(e.fixture.operator_settings(), runtime, migrator)
    engine = create_pool(migrator, 1, control=False)
    record = json.loads(membership_event(e, "approved", 2))["payload"]
    record["reasonCode"] = "secret-legacy"
    original = rfc8785.dumps(record)
    try:
        with engine.begin() as connection:
            connection.execute(text("CREATE SCHEMA control"))
            connection.execute(text("REVOKE ALL ON SCHEMA control FROM PUBLIC"))
            config = Config()
            config.set_main_option(
                "script_location", str(Path(database.__file__).with_name("migrations"))
            )
            config.attributes["connection"] = connection
            command.upgrade(config, "0003_delivery")
            connection.execute(
                text(
                    "INSERT INTO control.principals(principal_id,issuer,subject,client_id,kind,"
                    "scopes,enabled,owner_id,agent_id,network_id) VALUES (:id,:issuer,'legacy',"
                    "'legacy','agent',ARRAY[]::text[],true,:owner,:agent,:network)"
                ),
                {
                    "id": UUID(e.fixture.agent_principal_id),
                    "issuer": e.fixture.issuer,
                    "owner": UUID(e.fixture.owner_id),
                    "agent": UUID(e.fixture.agent_id),
                    "network": UUID(NETWORK_ID),
                },
            )
            connection.execute(
                text(
                    "INSERT INTO control.memberships VALUES (:agent,:principal,:owner,:network,"
                    "'approved',2,CAST(:record AS jsonb),:size)"
                ),
                {
                    "agent": UUID(e.fixture.agent_id),
                    "principal": UUID(e.fixture.agent_principal_id),
                    "owner": UUID(e.fixture.owner_id),
                    "network": UUID(NETWORK_ID),
                    "record": original.decode(),
                    "size": len(original),
                },
            )
            connection.execute(
                text("UPDATE control.storage_usage SET control_bytes=10000,payload_bytes=268435456")
            )
            connection.execute(
                text("""
                    INSERT INTO control.proof_replay (receiver_id,key_thumbprint,proof_id,seen_at,
                        valid_until,retain_until,logical_bytes)
                    VALUES (:receiver,:key,'fixture-old-proof',
                        clock_timestamp()-interval '240 seconds',
                        clock_timestamp()-interval '180 seconds',
                        clock_timestamp()-interval '100 seconds',128),
                        (:receiver,:key,'fixture-live-proof',clock_timestamp(),
                        clock_timestamp()+interval '60 seconds',
                        clock_timestamp()+interval '10 minutes',256)
                """),
                {"receiver": UUID(e.fixture.agent_id), "key": "z" * 43},
            )
        with pytest.raises(ServiceFault, match="operator_migration_failed"):
            migrate(migrator)
        with engine.begin() as connection:
            assert (
                connection.execute(
                    text("SELECT version_num FROM control.alembic_version")
                ).scalar_one()
                == "0003_delivery"
            )
            assert (
                connection.execute(text("SELECT record FROM control.memberships")).scalar_one()
                == record
            )
            assert (
                connection.execute(
                    text("SELECT to_regclass('payload.membership_reasons')")
                ).scalar_one()
                is None
            )
            connection.execute(text("UPDATE control.storage_usage SET payload_bytes=1000"))
        migrate(migrator)
        with engine.begin() as connection:
            sanitized = connection.execute(
                text("SELECT record FROM control.memberships")
            ).scalar_one()
            assert "reasonCode" not in sanitized
            assert {**sanitized, "reasonCode": "secret-legacy"} == record
            assert connection.execute(
                text("SELECT reason FROM payload.membership_reasons")
            ).scalar_one() == {"reasonCode": "secret-legacy"}
            assert (
                connection.execute(
                    text(
                        "SELECT reason FROM control.retention_quarantine "
                        "WHERE kind='membership_reason' AND record_key=:key"
                    ),
                    {"key": f"{e.fixture.agent_id}/2"},
                ).scalar_one()
                == "original_expiry_unknown"
            )
            usage = (
                connection.execute(
                    text(
                        "SELECT control_bytes,payload_bytes,proof_replay_bytes "
                        "FROM control.storage_usage"
                    )
                )
                .mappings()
                .one()
            )
            # v0004 moves the reason from 29 control bytes to 30 payload bytes.
            # v0024 charges 4096 control bytes for retention metadata.
            # v0025 charges 1024 control bytes for the unbound reason quarantine.
            assert usage["control_bytes"] == 10_000 - 29 + 4_096 + 1_024
            assert usage["payload_bytes"] == 1_000 + 30
            assert usage["proof_replay_bytes"] == 384
    finally:
        engine.dispose()
