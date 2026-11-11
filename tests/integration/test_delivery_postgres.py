"""Qualify delivery transactions against real private TLS PostgreSQL roles."""

from __future__ import annotations

import os
import platform
from collections.abc import Iterator
from pathlib import Path
from typing import Any
from uuid import UUID, uuid4

import pytest
import rfc8785
from sqlalchemy import Connection, Engine, text

from mycelial.identity.models import AuthenticatedIdentity
from mycelial.services.database import DatabasePools, create_pool
from mycelial.services.delivery import DeliveryStore
from mycelial.services.settings import ServiceFault, ServiceSettings
from mycelial.services.store import ControlStore
from tools.service_fixture import ServiceFixture

pytestmark = [
    pytest.mark.acceptance("A04", "A13", "A21", "A59", "A70", "A78", "A80"),
    pytest.mark.skipif(
        os.environ.get("MYCELIAL_DELIVERY_INTEGRATION") != "1" or platform.system() != "Linux",
        reason="requires explicit TLS PostgreSQL delivery compatibility qualification",
    ),
]


@pytest.fixture(scope="module")
def delivery_fixture() -> Iterator[ServiceFixture]:
    fixture = ServiceFixture.start()
    assert isinstance(fixture, ServiceFixture)
    try:
        yield fixture
    finally:
        fixture.close()


def prepare(
    fixture: ServiceFixture, suffix: str
) -> tuple[DeliveryStore, AuthenticatedIdentity, DatabasePools, Engine]:
    settings, migrator = fixture.provision(suffix, agent=uuid4().int, network=uuid4().int)
    operator = create_pool(migrator, 1, control=False)
    with operator.begin() as connection:
        connection.execute(
            text(
                "UPDATE control.principals SET scopes=array_append(scopes,'owner:event:publish') "
                "WHERE principal_id=:id"
            ),
            {"id": UUID(int=301)},
        )
    from mycelial.services.operator import register_event_source

    register_event_source(operator, UUID(int=301), "source", "changed", "1", {"enum": [1, 2]})
    pools = DatabasePools(settings.database, "agent")
    store = DeliveryStore(ControlStore(pools, settings))
    identity = AuthenticatedIdentity(UUID(int=301), UUID(settings.instance_id), "harness", "fresh")
    return store, identity, pools, operator


def event(event_id: str = "42", payload: int = 1, *, source: str = "source") -> bytes:
    return rfc8785.dumps(
        {
            "sourceId": source,
            "eventId": event_id,
            "typeRef": {"name": "changed", "version": "1"},
            "payload": payload,
        }
    )


def test_receipt_survives_restart_and_conflicting_redelivery(
    delivery_fixture: ServiceFixture,
) -> None:
    store, identity, pools, operator = prepare(delivery_fixture, "delivery_receipt")
    try:
        receipt = store.receive_event(identity, event())
        assert receipt["processingState"] == "pending"
        assert "createdRequestIds" not in receipt
        pools.close()
        pools = DatabasePools(store.store.settings.database, "agent")
        restarted = DeliveryStore(ControlStore(pools, store.store.settings))
        assert restarted.receive_event(identity, event()) == receipt
        with pytest.raises(ServiceFault, match="conflict"):
            restarted.receive_event(identity, event(payload=2))
        with pytest.raises(ServiceFault, match="forbidden"):
            restarted.receive_event(identity, event(source="forged"))
    finally:
        pools.close()
        operator.dispose()


def test_fenced_processing_commits_inbox_and_outbox_once(delivery_fixture: ServiceFixture) -> None:
    from mycelial.services.coordinator import DeliveryCoordinator, OutgoingDelivery

    store, identity, pools, operator = prepare(delivery_fixture, "delivery_fence")
    first = DeliveryCoordinator(store, compatibility_only=True)
    second = DeliveryCoordinator(store, compatibility_only=True)
    intent = uuid4()
    try:
        receipt = store.receive_event(identity, event())
        from concurrent.futures import ThreadPoolExecutor
        from threading import Barrier

        starting = Barrier(2)

        def start(coordinator: DeliveryCoordinator) -> bool:
            starting.wait(timeout=5)
            return coordinator.acquire()

        with ThreadPoolExecutor(max_workers=2) as executor:
            starts = list(executor.map(start, (first, second)))
        assert sorted(starts) == [False, True]
        if not starts[0]:
            first, second = second, first

        def process(body: dict[str, Any], connection: Connection) -> list[OutgoingDelivery]:
            assert body["payload"] == 1
            return [
                OutgoingDelivery(
                    intent,
                    identity.principal_id,
                    message(store.store.settings.instance_id, store.store.settings.network_id),
                )
            ]

        assert first.process_one(process) is True
        assert first.process_one(process) is False
        # Lose leadership to another generation while retaining the old object.
        with operator.begin() as connection:
            connection.execute(text("UPDATE control.coordinator SET expires_at='-infinity'"))
        assert second.acquire() is True
        sent: list[dict[str, Any]] = []

        def send(body: dict[str, Any]) -> dict[str, Any]:
            sent.append(body)
            return api_receipt(body)

        with pytest.raises(ServiceFault, match="coordinator_fenced"):
            first.dispatch_one(send)
        assert sent == []
        assert second.dispatch_one(send) is True
        assert len(sent) == 1
        assert second.dispatch_one(send) is False
        assert store.receive_event(identity, event()) == receipt
    finally:
        pools.close()
        operator.dispose()


def message(sender: str, network: str) -> dict[str, Any]:
    return {
        "protocolVersion": "1",
        "kind": "work.withdraw",
        "messageId": str(uuid4()),
        "sentAt": "2026-11-06T12:00:00Z",
        "networkId": network,
        "senderAgentId": sender,
        "recipientAgentId": "00000000-0000-4000-8000-000000000499",
        "payload": {"requestId": str(uuid4())},
    }


def api_receipt(body: dict[str, Any]) -> dict[str, Any]:
    import hashlib

    return {
        "receiptId": str(uuid4()),
        "commandId": body["messageId"],
        "bodySha256": hashlib.sha256(rfc8785.dumps(body)).hexdigest(),
        "recordedAt": "2026-11-06T12:00:00Z",
        "state": "recorded",
        "statusPath": f"/v1/agents/{body['recipientAgentId']}/receipts/{body['messageId']}",
    }


def test_processing_rollback_and_notification_free_recovery(
    delivery_fixture: ServiceFixture,
) -> None:
    from mycelial.services.coordinator import DeliveryCoordinator, OutgoingDelivery

    store, identity, pools, operator = prepare(delivery_fixture, "delivery_atomic")
    coordinator = DeliveryCoordinator(store, compatibility_only=True)
    intent = OutgoingDelivery(
        uuid4(),
        identity.principal_id,
        message(store.store.settings.instance_id, store.store.settings.network_id),
    )
    try:
        store.receive_event(identity, event())
        assert coordinator.acquire()

        def crash(body: dict[str, Any], connection: Connection) -> list[OutgoingDelivery]:
            coordinator.enqueue(connection, intent)
            raise ServiceFault("synthetic_crash")

        with pytest.raises(ServiceFault, match="synthetic_crash"):
            coordinator.process_one(crash)
        sent: list[dict[str, Any]] = []

        def send(body: dict[str, Any]) -> dict[str, Any]:
            sent.append(body)
            return api_receipt(body)

        assert coordinator.dispatch_one(send) is False

        def process(body: dict[str, Any], connection: Connection) -> list[OutgoingDelivery]:
            return [intent]

        # No LISTEN client or retained notification exists. A restarted process
        # discovers the original pending item from the durable one-second poll.
        with operator.begin() as connection:
            connection.execute(text("UPDATE control.coordinator SET expires_at='-infinity'"))
        restarted = DeliveryCoordinator(store, compatibility_only=True)
        restarted.poll(process, send)
        assert len(sent) == 1
        restarted.poll(process, send)
        assert len(sent) == 1
    finally:
        pools.close()
        operator.dispose()


def test_quota_race_disk_thresholds_and_reserved_control(delivery_fixture: ServiceFixture) -> None:
    from mycelial.services.operator import report_disk_usage

    store, identity, pools, operator = prepare(delivery_fixture, "delivery_capacity")
    try:
        receipt = store.receive_event(identity, event())
        with operator.connect() as connection:
            retained = (
                connection.execute(
                    text("SELECT control_bytes,payload_bytes FROM control.storage_usage")
                )
                .mappings()
                .one()
            )
        with delivery_fixture.disk_faults():
            for percent in (80, 90, 100):
                report_disk_usage(operator, percent)
                with pytest.raises(ServiceFault, match="storage_pressure"):
                    store.receive_event(identity, event(str(percent)))
                assert store.receive_event(identity, event()) == receipt
                # Control diagnostics/authorization continue without new work admission.
                store.store.authorize_read(
                    identity.principal_id, "owner:records:read", identity.receiver_id
                )
        report_disk_usage(operator, 10)
        for count in (10000, 1):
            with operator.begin() as connection:
                connection.execute(
                    text("UPDATE control.delivery_usage SET inbox=:count"), {"count": count}
                )
            if count == 10000:
                with pytest.raises(ServiceFault, match="rate_limited"):
                    store.receive_event(identity, event("global-full"))
        with operator.begin() as connection:
            connection.execute(text("UPDATE control.delivery_publishers SET inbox=1000"))
        with pytest.raises(ServiceFault, match="rate_limited"):
            store.receive_event(identity, event("publisher-full"))
        assert store.receive_event(identity, event()) == receipt
        with operator.begin() as connection:
            connection.execute(text("UPDATE control.delivery_publishers SET inbox=1"))
            connection.execute(text("UPDATE control.delivery_usage SET inbox=1"))
            connection.execute(text("UPDATE control.storage_usage SET control_bytes=130023424"))
        with pytest.raises(ServiceFault, match="rate_limited"):
            store.receive_event(identity, event("logical-full"))
        assert store.receive_event(identity, event()) == receipt
        store.store.authorize_read(
            identity.principal_id, "owner:records:read", identity.receiver_id
        )
        with operator.begin() as connection:
            connection.execute(
                text(
                    "UPDATE control.storage_usage SET "
                    "control_bytes=:control,payload_bytes=264241152"
                ),
                {"control": retained["control_bytes"]},
            )
        with pytest.raises(ServiceFault, match="rate_limited"):
            store.receive_event(identity, event("payload-full"))
        assert store.receive_event(identity, event()) == receipt
        with operator.begin() as connection:
            connection.execute(
                text("UPDATE control.storage_usage SET payload_bytes=:payload"),
                {"payload": retained["payload_bytes"]},
            )
        from mycelial.services.coordinator import DeliveryCoordinator, OutgoingDelivery

        coordinator = DeliveryCoordinator(store, compatibility_only=True)
        assert coordinator.acquire()
        intent = OutgoingDelivery(
            uuid4(),
            identity.principal_id,
            message(store.store.settings.instance_id, store.store.settings.network_id),
        )

        def process(body: dict[str, Any], connection: Connection) -> list[OutgoingDelivery]:
            return [intent]

        for global_count, publisher_count in ((10000, 0), (0, 1000)):
            with operator.begin() as connection:
                connection.execute(
                    text("UPDATE control.delivery_usage SET outbox=:count"), {"count": global_count}
                )
                connection.execute(
                    text("UPDATE control.delivery_publishers SET outbox=:count"),
                    {"count": publisher_count},
                )
            with pytest.raises(ServiceFault, match="rate_limited"):
                coordinator.process_one(process)
            assert coordinator.dispatch_one(api_receipt) is False
        with operator.begin() as connection:
            connection.execute(text("UPDATE control.delivery_usage SET outbox=0"))
            connection.execute(text("UPDATE control.delivery_publishers SET outbox=0"))
        assert coordinator.process_one(process)
        assert coordinator.dispatch_one(api_receipt)
        assert coordinator.dispatch_one(api_receipt) is False
    finally:
        pools.close()
        operator.dispose()


def test_unknown_send_response_stays_uncertain_across_restart(
    delivery_fixture: ServiceFixture,
) -> None:
    from mycelial.services.coordinator import DeliveryCoordinator, OutgoingDelivery

    store, identity, pools, operator = prepare(delivery_fixture, "delivery_unknown")
    coordinator = DeliveryCoordinator(store, compatibility_only=True)
    intent = OutgoingDelivery(
        uuid4(),
        identity.principal_id,
        message(store.store.settings.instance_id, store.store.settings.network_id),
    )
    try:
        store.receive_event(identity, event())
        assert coordinator.acquire()

        def process(body: dict[str, Any], connection: Connection) -> list[OutgoingDelivery]:
            return [intent]

        coordinator.process_one(process)
        seen: list[dict[str, Any]] = []
        receipts: dict[str, dict[str, Any]] = {}

        def lost_response(body: dict[str, Any]) -> dict[str, Any]:
            seen.append(body)
            receipts[body["messageId"]] = api_receipt(body)
            raise ServiceFault("temporarily_unavailable")

        with pytest.raises(ServiceFault, match="temporarily_unavailable"):
            coordinator.dispatch_one(lost_response)
        with operator.begin() as connection:
            connection.execute(text("UPDATE control.coordinator SET expires_at='-infinity'"))
            connection.execute(text("UPDATE control.outbox SET due_at='-infinity'"))
        restarted = DeliveryCoordinator(store, compatibility_only=True)
        assert restarted.acquire()

        def retry(body: dict[str, Any]) -> dict[str, Any]:
            seen.append(body)
            return receipts[body["messageId"]]

        assert restarted.dispatch_one(retry)
        assert seen[0] == seen[1]
        assert restarted.dispatch_one(retry) is False
    finally:
        pools.close()
        operator.dispose()


def concurrent_receive(settings: ServiceSettings, content: bytes, barrier: Any, queue: Any) -> None:
    """Exercise independent runtime pools/processes with a scoped authenticated fixture identity."""
    pools = DatabasePools(settings.database, "agent")
    try:
        store = DeliveryStore(ControlStore(pools, settings))
        identity = AuthenticatedIdentity(
            UUID(int=301), UUID(settings.instance_id), "harness", "fresh"
        )
        barrier.wait(timeout=10)
        try:
            queue.put(store.receive_event(identity, content))
        except ServiceFault as error:
            queue.put({"fault": error.code})
    finally:
        pools.close()


def test_simultaneous_receipt_and_last_publisher_slot_are_atomic(
    delivery_fixture: ServiceFixture,
) -> None:
    import multiprocessing

    store, identity, pools, operator = prepare(delivery_fixture, "delivery_races")
    context = multiprocessing.get_context("spawn")
    queue = context.Queue()
    try:

        def race(contents: list[bytes]) -> list[dict[str, Any]]:
            barrier = context.Barrier(2)
            processes = [
                context.Process(
                    target=concurrent_receive, args=(store.store.settings, content, barrier, queue)
                )
                for content in contents
            ]
            for process in processes:
                process.start()
            for process in processes:
                process.join(timeout=20)
                if process.is_alive():
                    process.kill()
                    process.join(timeout=5)
                assert process.exitcode == 0
            return [queue.get(timeout=2), queue.get(timeout=2)]

        receipts = race([event(), event()])
        assert receipts[0] == receipts[1] and "receiptId" in receipts[0]
        # Inject only capacity exhaustion, preserving all real admission transactions.
        with operator.begin() as connection:
            connection.execute(text("UPDATE control.delivery_publishers SET inbox=999"))
            connection.execute(text("UPDATE control.delivery_usage SET inbox=999"))
        results = race([event("last-a"), event("last-b")])
        assert sum("receiptId" in result for result in results) == 1
        assert {result["fault"] for result in results if "fault" in result} == {"rate_limited"}
        assert store.receive_event(identity, event()) == receipts[0]
    finally:
        queue.close()
        queue.join_thread()
        pools.close()
        operator.dispose()


def test_owner_event_http_sdk_cli_fresh_proof_and_receipt_semantics(
    delivery_fixture: ServiceFixture,
    tmp_path: Path,
) -> None:
    import json
    import subprocess
    import sys
    import time

    import httpx2
    from joserfc.jwk import ECKey

    from mycelial.identity import (
        PrincipalIdentity,
        ServiceTokenClient,
        TrustedIssuerKeys,
        create_dpop_proof,
    )
    from mycelial.identity.human import HumanLogin, ManagementProfile
    from mycelial.identity.storage import NativeCredentials
    from mycelial.services.delivery_client import DeliveryClient
    from tools.human_fixture import HUMAN_CLIENT, HUMAN_SUBJECT, BrowserFlow
    from tools.service_fixture import start_service

    store, identity, pools, operator = prepare(delivery_fixture, "delivery_http")
    settings = store.store.settings
    with operator.begin() as connection:
        connection.execute(
            text(
                "UPDATE control.principals SET scopes=array_append(scopes,'owner:event:publish') "
                "WHERE principal_id=:id"
            ),
            {"id": UUID(int=304)},
        )
        connection.execute(
            text(
                "INSERT INTO control.event_sources SELECT "
                ":id,source_id,type_name,type_version,payload_schema "
                "FROM control.event_sources WHERE principal_id=:human"
            ),
            {"id": UUID(int=304), "human": UUID(int=301)},
        )
    container = start_service(delivery_fixture, settings, os.environ["MYCELIAL_SERVICE_IMAGE"])
    proof_key = ECKey.generate_key("P-256")
    tokens = ServiceTokenClient(
        "owner-automation",
        f"{delivery_fixture.issuer}/protocol/openid-connect/token",
        delivery_fixture.service_key,
        proof_key,
        tls=delivery_fixture.tls,
    )
    client = DeliveryClient(
        settings.public_origin, UUID(settings.instance_id), tokens, tls=delivery_fixture.tls
    )
    try:
        receipt = client.publish_event(event())
        assert receipt["processingState"] == "pending"
        assert client.publish_event(event()) == receipt
        with pytest.raises(ServiceFault, match="conflict"):
            client.publish_event(event(payload=2))
        uri = f"{settings.public_origin}v1/owner/agents/{settings.instance_id}/events"
        token = tokens.fetch_token("owner:event:publish")
        proof = create_dpop_proof(proof_key, "POST", uri, access_token=token.value)
        headers = {
            "Authorization": f"DPoP {token.value}",
            "DPoP": proof,
            "Content-Type": "application/json",
        }
        with httpx2.Client(verify=delivery_fixture.tls, trust_env=False, timeout=10) as http:
            assert http.post(uri, content=event(), headers=headers).json() == receipt
            assert http.post(uri, content=event(), headers=headers).status_code == 401
            assert http.post(uri, content=event()).status_code == 401
            peer = f"{settings.public_origin}v1/agents/{settings.instance_id}/messages"
            # Work admission now owns this route; authenticate before revealing
            # protocol/body validity or any private work state.
            assert http.post(peer, content=event()).status_code == 401
        # Eight incomplete large ordinary event uploads cannot occupy management
        # sockets, body reservations, executors, identity pools or DB connections.
        import socket
        from urllib.parse import urlsplit

        public = urlsplit(settings.public_origin)
        sockets = []
        try:
            for _ in range(8):
                upload_socket = delivery_fixture.tls.wrap_socket(
                    socket.create_connection(("localhost", public.port), timeout=3),
                    server_hostname="localhost",
                )
                sockets.append(upload_socket)
                upload_socket.sendall(
                    (
                        f"POST /v1/owner/agents/{settings.instance_id}/events HTTP/1.1\r\n"
                        f"Host: {public.netloc}\r\nContent-Length: 1048576\r\n"
                        "Content-Type: application/json\r\n\r\n{"
                    ).encode()
                )
            diagnostics = (
                f"{settings.control_origin}v1/owner/agents/{settings.instance_id}/diagnostics"
            )
            control_token = tokens.fetch_token("owner:records:read")
            control_proof = create_dpop_proof(
                proof_key, "GET", diagnostics, access_token=control_token.value
            )
            with httpx2.Client(verify=delivery_fixture.tls, trust_env=False, timeout=5) as http:
                assert (
                    http.get(
                        diagnostics,
                        headers={
                            "Authorization": f"DPoP {control_token.value}",
                            "DPoP": control_proof,
                        },
                    ).status_code
                    == 200
                )
        finally:
            for upload_socket in sockets:
                upload_socket.close()
        delivery_fixture.docker("restart", container)
        deadline = time.monotonic() + 20
        while True:
            try:
                assert client.publish_event(event()) == receipt
                break
            except ServiceFault:
                if time.monotonic() >= deadline:
                    pytest.fail("delivery_service_restart_timeout")
                time.sleep(0.2)

        trust = settings.trusts[0].profile()
        principal = PrincipalIdentity(
            UUID(int=301),
            trust.issuer,
            HUMAN_SUBJECT,
            HUMAN_CLIENT,
            "owner_human",
            frozenset({"openid", "owner:records:read", "owner:event:publish"}),
        )
        profile = ManagementProfile(
            trust,
            principal,
            f"{trust.issuer}/protocol/openid-connect/auth",
            f"{trust.issuer}/protocol/openid-connect/token",
            f"{trust.issuer}/protocol/openid-connect/revoke",
            principal.allowed_scopes,
        )
        keys = TrustedIssuerKeys(trust, tls=delivery_fixture.tls)
        login = HumanLogin(
            profile, keys, NativeCredentials(profile.binding), tls=delivery_fixture.tls
        )
        browser = BrowserFlow(delivery_fixture)
        try:
            attempt = login.begin("http://127.0.0.1:42817/callback")
            callback = browser.authorize(attempt.authorization_url)
            assert callback is not None
            login.complete(attempt, callback)
            profile_path = tmp_path / "owner.json"
            profile_path.write_text(
                json.dumps(
                    {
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
                )
            )
            submission = tmp_path / "event.json"
            submission.write_bytes(event())
            command = [
                sys.executable,
                "-m",
                "mycelial",
                "event",
                "--profile",
                str(profile_path),
                "--url",
                settings.public_origin,
                "--agent-id",
                settings.instance_id,
                "--ca-file",
                str(delivery_fixture.directory / "tls.crt"),
                "--json",
                "--submission",
                str(submission),
            ]
            first = subprocess.run(command, capture_output=True, text=True, timeout=30, check=False)
            assert first.returncode == 0 and first.stderr == ""
            second = subprocess.run(
                command, capture_output=True, text=True, timeout=30, check=False
            )
            assert second.returncode == 0 and json.loads(first.stdout) == json.loads(second.stdout)
            assert json.loads(first.stdout)["receiptId"] != receipt["receiptId"]
            # Restart must retain owner diagnostics when only ordinary admission
            # is degraded. Pause the real sampler for these explicit fault fixtures.
            from mycelial.services.operator import report_disk_usage

            with delivery_fixture.disk_faults():
                for pressure in ("high", "stale", "missing"):
                    report_disk_usage(operator, 90 if pressure == "high" else 10)
                    with operator.begin() as connection:
                        if pressure == "stale":
                            connection.execute(
                                text(
                                    "UPDATE control.storage_pressure SET observed_at="
                                    "clock_timestamp()-interval '31 seconds'"
                                )
                            )
                        elif pressure == "missing":
                            connection.execute(text("DELETE FROM control.storage_pressure"))
                    delivery_fixture.docker("restart", container)
                    deadline = time.monotonic() + 20
                    while True:
                        token = tokens.fetch_token("owner:records:read")
                        proof = create_dpop_proof(
                            proof_key, "GET", diagnostics, access_token=token.value
                        )
                        try:
                            with httpx2.Client(
                                verify=delivery_fixture.tls, trust_env=False, timeout=5
                            ) as http:
                                response = http.get(
                                    diagnostics,
                                    headers={
                                        "Authorization": f"DPoP {token.value}",
                                        "DPoP": proof,
                                    },
                                )
                            if response.status_code == 200:
                                assert response.json()["state"] == "degraded"
                                assert "storage_pressure" in response.json()["faultCodes"]
                                break
                        except httpx2.TransportError:
                            pass
                        if time.monotonic() >= deadline:
                            pytest.fail("degraded_control_restart_timeout")
                        time.sleep(0.2)
                    with pytest.raises(ServiceFault, match="temporarily_unavailable"):
                        client.publish_event(event("new-" + pressure))
                    assert client.publish_event(event()) == receipt
            assert login.logout() == "revoked"
        finally:
            login.close()
            browser.close()
            keys.close()
    finally:
        client.close()
        tokens.close()
        pools.close()
        operator.dispose()


def test_peer_envelope_receipt_binding_and_owner_read(delivery_fixture: ServiceFixture) -> None:
    store, owner, pools, operator = prepare(delivery_fixture, "delivery_peer")
    principal, sender = uuid4(), uuid4()
    settings = store.store.settings
    try:
        with operator.begin() as connection:
            connection.execute(
                text(
                    "INSERT INTO control.principals VALUES "
                    "(:id,:issuer,'peer-subject','peer-client','agent',"
                    "ARRAY['peer:message:deliver','peer:work:request'],true,:owner,:agent,:network)"
                ),
                {
                    "id": principal,
                    "issuer": delivery_fixture.issuer,
                    "owner": uuid4(),
                    "agent": sender,
                    "network": UUID(settings.network_id),
                },
            )
        identity = AuthenticatedIdentity(principal, UUID(settings.instance_id), "harness", "fresh")
        body = {
            **message(str(sender), settings.network_id),
            "recipientAgentId": settings.instance_id,
        }
        with pools.ordinary.begin() as connection:
            receipt = store.receive_message(connection, identity, rfc8785.dumps(body))
        assert receipt["commandId"] == body["messageId"] and receipt["state"] == "recorded"
        assert "accepted" not in receipt and "taskId" not in receipt
        with pools.ordinary.begin() as connection:
            assert store.receive_message(connection, identity, rfc8785.dumps(body)) == receipt
        changed = {**body, "payload": {**body["payload"], "reason": "requester_withdrawn"}}
        with pytest.raises(ServiceFault, match="conflict"):
            with pools.ordinary.begin() as connection:
                store.receive_message(connection, identity, rfc8785.dumps(changed))
        for field in ("senderAgentId", "recipientAgentId", "networkId"):
            with pytest.raises(ServiceFault, match="forbidden"):
                with pools.ordinary.begin() as connection:
                    store.receive_message(
                        connection, identity, rfc8785.dumps({**body, field: str(uuid4())})
                    )
        # Even a correctly scoped peer cannot bypass WorkStore provenance by
        # sending content through the generic receipt boundary.
        import json

        examples = json.loads(Path("docs/contracts/v1/examples.json").read_text())
        work = next(
            case["data"]
            for case in examples["valid"]
            if case["schema"] == "ProtocolMessage" and case["data"]["kind"] == "work.request"
        )
        work = {
            **work,
            "senderAgentId": str(sender),
            "networkId": settings.network_id,
            "recipientAgentId": settings.instance_id,
        }
        with pytest.raises(ServiceFault, match="content_reference_required"):
            with pools.ordinary.begin() as connection:
                store.receive_message(connection, identity, rfc8785.dumps(work))
        from mycelial.services.coordinator import DeliveryCoordinator, OutgoingDelivery

        processed: list[str] = []
        coordinator = DeliveryCoordinator(store, compatibility_only=True)
        assert coordinator.acquire()

        def handle_message(value: dict[str, Any], connection: Connection) -> list[OutgoingDelivery]:
            processed.append(value["kind"])
            return []

        assert coordinator.process_one(handle_message)
        assert processed == ["work.withdraw"]
        assert not coordinator.process_one(handle_message)
        assert store.read_owner_receipt(owner, UUID(body["messageId"])) == receipt
        with pytest.raises(ServiceFault, match="not_found"):
            store.read_owner_receipt(owner, uuid4())
    finally:
        pools.close()
        operator.dispose()


def test_existing_control_mutation_survives_ordinary_exhaustion(
    delivery_fixture: ServiceFixture,
) -> None:
    from mycelial.services.commands import CommandLedger, CommandTarget
    from mycelial.services.operator import report_disk_usage
    from tests.integration.test_services_postgres import synthetic_mutation, synthetic_revision

    store, identity, pools, operator = prepare(delivery_fixture, "delivery_control")
    try:
        with operator.begin() as connection:
            connection.execute(
                text("CREATE TABLE payload.synthetic_counter(revision integer,value integer)")
            )
            connection.execute(text("INSERT INTO payload.synthetic_counter VALUES(0,0)"))
            role = connection.dialect.identifier_preparer.quote(store.store.settings.database.role)
            connection.exec_driver_sql(
                f"GRANT SELECT,UPDATE ON payload.synthetic_counter TO {role}"
            )
            connection.execute(text("UPDATE control.delivery_usage SET inbox=10000,outbox=10000"))
            connection.execute(text("UPDATE control.storage_usage SET control_bytes=130023424"))
        with delivery_fixture.disk_faults():
            report_disk_usage(operator, 90)
            target = CommandTarget(
                "POST",
                "/compatibility-existing-stop",
                "owner:agent:manage",
                identity.receiver_id,
                {},
            )
            body = rfc8785.dumps({"commandId": str(uuid4()), "expectedRevision": 0})
            with pytest.raises(ServiceFault, match="storage_pressure"):
                CommandLedger(store.store).execute(
                    identity,
                    target,
                    body,
                    lock_revision=synthetic_revision,
                    mutate=synthetic_mutation,
                )
            safety = CommandLedger(store.store, safety=True)
            assert safety.execute(
                identity, target, body, lock_revision=synthetic_revision, mutate=synthetic_mutation
            ) == {"revision": 1, "value": 1}
            assert safety.execute(
                identity, target, body, lock_revision=synthetic_revision, mutate=synthetic_mutation
            ) == {"revision": 1, "value": 1}
            with pytest.raises(ServiceFault, match="storage_pressure"):
                store.store.check_work_ready()
    finally:
        pools.close()
        operator.dispose()


def test_monitor_and_inbox_processing_share_admission_lock_order(
    delivery_fixture: ServiceFixture,
) -> None:
    import time
    from concurrent.futures import ThreadPoolExecutor

    from mycelial.services.coordinator import DeliveryCoordinator, OutgoingDelivery
    from mycelial.services.operator import report_disk_usage
    from mycelial.services.store import check_disk

    store, identity, pools, operator = prepare(delivery_fixture, "delivery_lock_order")
    coordinator = DeliveryCoordinator(store, compatibility_only=True)
    try:
        store.receive_event(identity, event())
        assert coordinator.acquire()

        def process(body: dict[str, Any], connection: Connection) -> list[OutgoingDelivery]:
            return []

        with ThreadPoolExecutor(max_workers=1) as executor:
            with pools.ordinary.begin() as connection:
                # Model another admission transaction holding the global usage row.
                connection.execute(text("SELECT singleton FROM control.storage_usage FOR UPDATE"))
                future = executor.submit(coordinator.process_one, process)
                deadline = time.monotonic() + 0.8
                while True:
                    # Statistics snapshots otherwise stay cached for this transaction.
                    connection.execute(text("SELECT pg_stat_clear_snapshot()"))
                    waiting = connection.execute(
                        text(
                            "SELECT EXISTS(SELECT 1 FROM pg_stat_activity "
                            "WHERE usename=current_user "
                            "AND pid<>pg_backend_pid() AND wait_event_type='Lock')"
                        )
                    ).scalar_one()
                    if waiting:
                        break
                    if time.monotonic() >= deadline:
                        pytest.fail("processing_did_not_reach_usage_lock")
                    time.sleep(0.01)
                # The waiting processor must not already own a shared disk lock.
                # Otherwise this exclusive monitor update times out/deadlocks.
                report_disk_usage(operator, 10)
                check_disk(connection)
            assert future.result(timeout=5) is True
    finally:
        pools.close()
        operator.dispose()


def test_storage_loss_never_acknowledges_a_new_event(delivery_fixture: ServiceFixture) -> None:
    import time

    store, identity, pools, operator = prepare(delivery_fixture, "delivery_outage")
    try:
        receipt = store.receive_event(identity, event())
        database = delivery_fixture.containers[0]
        delivery_fixture.docker("stop", "--time", "1", database)
        try:
            with pytest.raises(ServiceFault, match="storage_unavailable"):
                store.receive_event(identity, event("not-recorded"))
        finally:
            delivery_fixture.docker("start", database)
        deadline = time.monotonic() + 30
        while True:
            try:
                delivery_fixture._sample_disks()
                assert store.receive_event(identity, event()) == receipt
                break
            except ServiceFault:
                if time.monotonic() >= deadline:
                    pytest.fail("delivery_database_recovery_timeout")
                time.sleep(0.2)
        assert store.receive_event(identity, event("not-recorded"))["receiptSequence"] == 2
    finally:
        pools.close()
        operator.dispose()
