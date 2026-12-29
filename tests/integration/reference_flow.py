"""Run the reference application's public collaboration and installed SDK seams."""

from __future__ import annotations

import ssl
import time
from collections.abc import Callable
from dataclasses import dataclass
from datetime import UTC, datetime
from pathlib import Path
from typing import Any
from uuid import UUID, uuid4

import httpx2
import psycopg
import pytest
import rfc8785
from sqlalchemy import Connection, Engine

from mycelial.identity import create_dpop_proof
from mycelial.policy import definition_reference
from mycelial.services.artifact_transfer_client import (
    artifact_input_target,
    send_task_input,
)
from mycelial.services.disclosure_broker import DisclosureBroker, DisclosureScope
from mycelial.services.network_client import NetworkClient
from mycelial.services.origins import RegisteredContent
from mycelial.services.policy_client import PolicyClient
from mycelial.services.requester import WorkRequester, WorkSearchScope
from mycelial.services.settings import DatabaseSettings, ServiceFault, ServiceSettings
from tests.integration.checksum_owner import CHECKSUM_AGENT, CHECKSUM_PRINCIPAL
from tests.integration.reference_environment import ReferenceEnvironment, ReferencePeers
from tests.integration.test_artifact_transfer_postgres import (
    task_context,
    transfer_client,
)
from tests.integration.test_work_postgres import WorkEnvironment


def allow_reference_requests(demo: ReferencePeers) -> None:
    e = demo.work
    policies = e.disclosure.policies
    active = next(
        item
        for item in policies.activations()["items"]
        if item["kind"] == "policy" and item["state"] == "active"
    )
    body = policies.read(active["definitionRef"])["body"]
    body.update(name="reference-requests-" + uuid4().hex, allowInlineInput=True)
    for name in ("profile.csv", "checksum.bytes"):
        body["rules"].append(
            {
                "ruleId": "request-" + name,
                "operations": ["work.request"],
                "when": {
                    "fact": "/contract/name",
                    "op": "eq",
                    "valueType": "string",
                    "value": name,
                },
                "effect": "allow",
                "reasonCode": "owner_policy",
            }
        )
    policies.register("policy", body, command_id=uuid4())
    policies.change("policy", definition_reference(body), active["revision"], command_id=uuid4())


def assert_separate_owners(demo: ReferenceEnvironment) -> None:
    """Show that the keys of one owner open nothing at the separately controlled owner."""
    e = demo.work
    base = e.disclosure.case[0]
    network, separate = base.fixture, demo.checksum_owner
    here, there = e.disclosure.policies, demo.checksum_policy
    assert here.activations()["items"] and there.activations()["items"]

    # Owner management: each control listener refuses the sign-in of each other owner,
    # and of the administrator of the network.
    with network.admin_login() as administrator:
        for settings, foreign in (
            (e.root_settings, there.session),
            (e.settings, there.session),
            (demo.checksum_settings, here.session),
            (demo.checksum_settings, e.policies.session),
            (e.root_settings, administrator),
            (demo.checksum_settings, administrator),
        ):
            client = PolicyClient(
                settings.control_origin, UUID(settings.instance_id), foreign, tls=network.tls
            )
            try:
                with pytest.raises(ServiceFault, match="unauthenticated"):
                    client.activations()
            finally:
                client.close()

    # A known agent of the network issuer. This owner accepts only peer tokens from it.
    uri = f"{demo.checksum_settings.control_origin}v1/owner/agents/{CHECKSUM_AGENT}/activations"
    token = e.requester.fetch_token("peer:task:read")
    proof = create_dpop_proof(e.requester.proof_key, "GET", uri, access_token=token.value)
    with httpx2.Client(verify=network.tls, trust_env=False, timeout=5) as peer:
        refused = peer.get(uri, headers={"Authorization": f"DPoP {token.value}", "DPoP": proof})
    assert refused.status_code == 401 and refused.json()["code"] == "unauthenticated"

    # Databases: another cluster, and no login of one cluster opens the other.
    names = {}
    for fixture, other, settings in (
        (network, separate, e.root_settings),
        (separate, network, demo.checksum_settings),
    ):
        for login in (settings.database, fixture.operator_settings()):
            with psycopg.connect(**connection_values(login)) as connection:
                row = connection.execute(
                    "SELECT system_identifier::text FROM pg_control_system()"
                    if login.role == "fixture_admin"
                    else "SELECT current_user::text"
                ).fetchone()
            assert row is not None
            names[login.role, fixture.issuer] = row[0]
            crossed = login.model_copy(
                update={
                    "port": other.database_port,
                    "name": "postgres",
                    "ca_file": str(other.directory / "tls.crt"),
                }
            )
            with pytest.raises(psycopg.OperationalError, match="password authentication failed"):
                psycopg.connect(**connection_values(crossed))
    assert names["fixture_admin", network.issuer] != names["fixture_admin", separate.issuer]

    # Certificates: without an explicit authority of the other owner there is no connection.
    for ca, origin in (
        (network, demo.checksum_settings.public_origin),
        (separate, e.root_settings.public_origin),
    ):
        trust = ssl.create_default_context(cafile=ca.directory / "tls.crt")
        with (
            httpx2.Client(verify=trust, trust_env=False, timeout=5) as anonymous,
            pytest.raises(httpx2.ConnectError, match="CERTIFICATE_VERIFY_FAILED"),
        ):
            anonymous.get(origin)

    volumes = [
        Path(settings.artifact_volume or "")
        for settings in (e.root_settings, e.settings, demo.checksum_settings)
    ]
    assert len(set(volumes)) == 3
    assert volumes[2].is_relative_to(separate.directory)
    assert not volumes[2].is_relative_to(network.directory)


def connection_values(login: DatabaseSettings) -> dict[str, Any]:
    return {
        "host": login.host,
        "port": login.port,
        "dbname": login.name,
        "user": login.role,
        "password": Path(login.password_file).read_text(),
        "sslmode": "verify-full",
        "sslrootcert": login.ca_file,
        "connect_timeout": 5,
    }


def requester(
    demo: ReferencePeers, context: Callable[[Connection, object], WorkSearchScope]
) -> WorkRequester:
    e = demo.work
    base = e.disclosure.case[0]
    return WorkRequester(
        base.authority.store,
        network=base.agent,
        peers=demo.peers(),
        units={UUID(base.fixture.agent_id): e.units},
        originals={UUID(base.fixture.agent_id): e.source},
        authority=base.gate,
        context_authority=context,
        compatibility_only=True,
    )


def request_artifact(
    demo: ReferencePeers,
    provider: WorkEnvironment,
    planner: Any,
    goal: UUID,
    step: str,
    content: RegisteredContent,
    *,
    on_poll: Callable[[], None] | None = None,
) -> tuple[dict[str, Any], dict[str, Any], tuple[str, ...]]:
    """Dispatch an independent plan step and only reconcile its stable request."""
    base, _, owner, _, _, _ = provider.disclosure.case
    value = {
        "artifactRef": {
            "ownerAgentId": base.fixture.agent_id,
            "artifactId": str(content.artifact_id),
            "sha256": content.origin_ref["sha256"],
            "mediaType": "application/octet-stream",
        }
    }
    staged = provider.disclosure.origins.register_original(
        owner,
        uuid4(),
        rfc8785.dumps(
            {
                "decisionMetadata": {
                    "mediaType": "application/octet-stream",
                    "sizeBytes": len(content.data),
                },
                "inputDelivery": {"mode": "inline", "input": value},
                "constraints": {},
            }
        ),
        classification="internal",
        delete_by=datetime.fromisoformat(content.retention["deleteBy"]),
        allow_minimal_control=True,
    )
    session = planner.prepare_step(owner, goal, step, staged.artifact_id)
    installed = requester(demo, planner.scope)
    record = planner.dispatch(session, installed)
    observed = [record["state"]]
    deadline = time.monotonic() + 90
    while record["state"] != "accepted" and time.monotonic() < deadline:
        if record["state"] == "unfulfilled":
            raise AssertionError(record)
        if on_poll is not None:
            on_poll()
        time.sleep(0.2)
        installed = requester(demo, planner.scope)
        record = installed.advance(session)
        observed.append(record["state"])
    assert record["state"] == "accepted", record
    assert record["taskRef"]["agentId"] == provider.settings.instance_id, record
    assert planner.dispatch(session, installed)["taskRef"] == record["taskRef"]
    return provider.client.task(UUID(record["taskRef"]["taskId"])), record, tuple(observed)


def stream_input(
    provider: WorkEnvironment, task: dict[str, Any], content: RegisteredContent
) -> dict[str, Any]:
    """Use the actual sender broker, with fresh authority before every outgoing chunk."""
    base, goals, _, peer, _, _ = provider.disclosure.case
    opaque = object()
    started = datetime.now(UTC)
    scope = DisclosureScope(
        uuid4(),
        peer,
        task_context(task),
        UUID(provider.settings.instance_id),
        started,
        datetime.fromisoformat(task["acceptedTerms"]["completeBy"]),
        frozenset({content.artifact_id}),
        frozenset({"task.input"}),
    )

    def authority(connection: Connection, supplied: object) -> DisclosureScope:
        if supplied is not opaque:
            raise ServiceFault("context_unavailable", 403)
        goals.load(connection, UUID(task["acceptedTerms"]["rootGoalRef"]["goalId"]))
        return scope

    manifests: list[dict[str, Any]] = []
    transfer = transfer_client(provider, provider.settings)
    target = artifact_input_target(
        transfer,
        artifact_id=content.artifact_id,
        size_bytes=len(content.data),
        media_type="application/octet-stream",
        on_manifest=manifests.append,
    )
    broker = DisclosureBroker(
        base.authority.store,
        {UUID(base.fixture.agent_id): provider.source},
        target=target,
        authority=base.gate,
        context_authority=authority,
        compatibility_only=True,
    )
    try:
        sent = send_task_input(
            broker, provider.preflight, opaque, uuid4(), content.artifact_id, purpose="task.input"
        )
        assert sent.state == "settled" and sent.outcome == "delivered"
        assert len(manifests) == 1
        return manifests[0]

    finally:
        transfer.close()


@dataclass
class ResultRoute:
    """What one provider owner needs to send a result to the requester's agent."""

    settings: ServiceSettings
    operator: Engine
    network: NetworkClient
    principal: str
    issuer: str
    requester_agent: str
    requester_origin: str
    tls: ssl.SSLContext


def return_result(
    demo: ReferenceEnvironment,
    provider: WorkEnvironment,
    task: dict[str, Any],
    workers: Any,
) -> dict[str, Any]:
    """Return one result with the adversarial transfer checks of the single-host test."""
    e = demo.work
    fixture = e.disclosure.case[0].fixture
    route = ResultRoute(
        provider.settings,
        provider.operator,
        e.network if provider is e else demo.checksum_network,
        fixture.second_principal_id if provider is e else CHECKSUM_PRINCIPAL,
        fixture.issuer,
        fixture.agent_id,
        e.root_settings.public_origin,
        fixture.tls,
    )
    return send_result(route, task, workers, probe=demo, revoke=provider is not e)


def send_result(
    route: ResultRoute,
    task: dict[str, Any],
    workers: Any,
    *,
    probe: ReferenceEnvironment | None = None,
    revoke: bool = False,
) -> dict[str, Any]:
    """Export under the provider owner, then disclose over HTTPS to the actual requester."""
    from sqlalchemy import text

    from mycelial.identity.models import AuthenticatedIdentity
    from mycelial.services.artifact_transfer_client import ArtifactTransferClient
    from mycelial.services.authority import AuthorityStore, LiveAuthority
    from mycelial.services.database import DatabasePools
    from mycelial.services.disclosure_client import DisclosureClient
    from mycelial.services.origins import OriginStore
    from mycelial.services.peer_configuration import PeerAuthorityClients
    from mycelial.services.result_export import export_task_result
    from mycelial.services.store import ControlStore

    task_id = UUID(task["taskRef"]["taskId"])
    pools = DatabasePools(route.settings.database, "agent")
    store = ControlStore(pools, route.settings)
    peers = PeerAuthorityClients(store)
    authority = LiveAuthority(
        AuthorityStore(store), route.network, issuer=route.issuer, principal=UUID(route.principal)
    )
    try:
        with route.operator.begin() as connection:
            identifier = connection.execute(
                text(
                    "SELECT principal_id FROM control.principals "
                    "WHERE kind='owner_service' AND enabled"
                )
            ).scalar_one()
        owner = AuthenticatedIdentity(
            identifier, UUID(route.settings.instance_id), "installed-compatibility", "fresh"
        )
        origins = OriginStore(store)
        exported = export_task_result(
            store, owner, workers, task_id, classification="internal", allow_minimal_control=True
        )
        # The provider's owner explicitly permits onward disclosure of each local
        # received custody record. It is not inherited from input acceptance.
        for reference in exported.retention["sourceRefs"]:
            artifact = UUID(reference["artifactId"])
            with pools.ordinary.begin() as connection:
                source = origins.describe(connection, artifact)
            if not source.control_retention_allowed:
                origins.set_consent(
                    owner, artifact, expected_revision=source.revision, allowed=True
                )
        opaque = object()
        context = task_context(task)
        started = datetime.now(UTC)
        scope = DisclosureScope(
            uuid4(),
            AuthenticatedIdentity(
                UUID(route.principal),
                UUID(route.settings.instance_id),
                "installed-compatibility",
                "fresh",
            ),
            context,
            UUID(route.requester_agent),
            started,
            datetime.fromisoformat(context["completeBy"]),
            frozenset({exported.artifact_id}),
            frozenset({"task.result"}),
        )

        def current(connection: Connection, supplied: object) -> DisclosureScope:
            if supplied is not opaque:
                raise ServiceFault("context_unavailable", 403)
            row = connection.execute(
                text("SELECT record FROM control.work_tasks WHERE task_id=:id"), {"id": task_id}
            ).scalar_one()
            if (
                row["lifecycle"] != "completed"
                or row.get("resultRef", {}).get("sha256") != exported.origin_ref["sha256"]
            ):
                raise ServiceFault("result_unavailable", 403)
            return scope

        manifests: list[dict[str, Any]] = []
        transfer = ArtifactTransferClient(
            route.requester_origin,
            UUID(route.requester_agent),
            peers.session,
            tls=route.tls,
            on_token=peers.check_token,
        )
        target = artifact_input_target(
            transfer,
            artifact_id=exported.artifact_id,
            size_bytes=len(exported.data),
            media_type="application/json",
            on_manifest=manifests.append,
        )
        broker = DisclosureBroker(
            store,
            peers.clients,
            target=target,
            authority=authority,
            context_authority=current,
            compatibility_only=True,
        )
        offers = DisclosureClient(
            route.requester_origin,
            UUID(route.requester_agent),
            peers.session,
            tls=route.tls,
            on_token=peers.check_token,
        )
        try:
            action = uuid4()
            offer = broker.prepare(
                opaque, action, action, exported.artifact_id, purpose="task.result"
            )
            previous_manifest = None
            if probe is None:
                offers.offer({"binding": offer.binding, "decisions": offer.decisions})
            else:
                from tests.integration.reference_result_faults import ResultTransferProbe

                checks = ResultTransferProbe(
                    probe, task, exported, origins, owner, broker, opaque, offers, transfer
                )
                action, previous_manifest = checks.run(action, offer, revoke=revoke)
            for _ in range(3):
                record = broker.dispatch(opaque, action)
                assert broker.dispatch(opaque, action) == record
                if record.outcome == "delivered":
                    break
                # A permission check older than five seconds spends the action without a
                # confirmed delivery. The owner prepares a new action.
                print(f"reference: result action spent ({record.outcome})", flush=True)
                action = uuid4()
                offer = broker.prepare(
                    opaque, action, action, exported.artifact_id, purpose="task.result"
                )
                offers.offer({"binding": offer.binding, "decisions": offer.decisions})
            assert record.state == "settled" and record.outcome == "delivered"
            assert len(manifests) == 1
            if previous_manifest is not None:
                assert manifests[0] == previous_manifest
            return manifests[0]
        finally:
            offers.close()
            transfer.close()
    finally:
        peers.close()
        pools.close()
