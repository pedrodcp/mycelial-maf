"""Qualify enrollment and exact discovery through real network service boundaries."""

from __future__ import annotations

import os
import platform
from collections.abc import Iterator
from typing import Any
from uuid import uuid4

import httpx2
import pytest

from mycelial.services.settings import ServiceSettings
from tools.network_fixture import NetworkFixture

type NetworkEnvironment = tuple[NetworkFixture, ServiceSettings, str]

pytestmark = [
    pytest.mark.acceptance("A01", "A02", "A17", "A24", "A40", "A80"),
    pytest.mark.skipif(
        os.environ.get("MYCELIAL_DIRECTORY_INTEGRATION") != "1" or platform.system() != "Linux",
        reason="requires explicit real network PostgreSQL/Keycloak qualification",
    ),
]


def test_registered_agent_enrolls_without_acquiring_approval() -> None:

    fixture = NetworkFixture.start()
    assert isinstance(fixture, NetworkFixture)
    try:
        settings = fixture.provision_network()
        fixture.run_network(settings, os.environ["MYCELIAL_SERVICE_IMAGE"])
        body = {
            "commandId": str(uuid4()),
            "networkId": settings.network_id,
            "agentId": fixture.agent_id,
            "principalId": fixture.agent_principal_id,
            "apiBaseUri": "https://agent.example.test/",
        }
        with httpx2.Client(verify=fixture.tls, trust_env=False, timeout=10) as client:
            response = fixture.agent_request(client, settings, "POST", "enrollment", body)
            assert response.status_code == 202
            result = response.json()
            assert result["state"] == "requested" and result["revision"] == 1
            assert result["ownerId"] == fixture.owner_id
            duplicate = fixture.agent_request(client, settings, "POST", "enrollment", body)
            assert duplicate.status_code == 202 and duplicate.json() == result
            status = fixture.agent_request(
                client,
                settings,
                "POST",
                "membership/status",
                {
                    "queryId": str(uuid4()),
                    "agentIds": [fixture.agent_id],
                },
            )
            assert status.status_code == 200
            assert status.json()["members"] == [
                {"agentId": fixture.agent_id, "state": "requested", "revision": 1}
            ]
            directory = fixture.agent_request(client, settings, "GET", "directory")
            assert directory.status_code == 403
    finally:
        fixture.close()


def test_administrator_admission_and_exact_published_contracts() -> None:
    import json
    from concurrent.futures import ThreadPoolExecutor
    from datetime import UTC, datetime
    from pathlib import Path
    from uuid import UUID

    from joserfc.jwk import ECKey

    from mycelial.capabilities import CapabilityDefinition, ContractReference
    from mycelial.identity import ServiceTokenClient
    from mycelial.services.network_client import NetworkClient
    from mycelial.services.pagination import DirectoryFilters
    from mycelial.services.settings import ServiceFault
    from tools.authority_fixture import AuthorityFixture
    from tools.directory_configuration_fixture import configure_directory_source
    from tools.identity_fixture import CLIENT_ID

    fixture = AuthorityFixture.start()
    assert isinstance(fixture, AuthorityFixture)
    configuration = None
    try:
        settings = fixture.provision_network()
        network_container = fixture.run_network(settings, os.environ["MYCELIAL_SERVICE_IMAGE"])
        tokens = ServiceTokenClient(
            CLIENT_ID,
            f"{fixture.issuer}/protocol/openid-connect/token",
            fixture.service_key,
            ECKey.generate_key("P-256"),
            tls=fixture.tls,
        )
        agent = NetworkClient(
            settings.public_origin, UUID(settings.network_id), tokens, tls=fixture.tls
        )
        try:
            requested = agent.enroll(
                UUID(fixture.agent_id),
                UUID(fixture.agent_principal_id),
                "https://agent.example.test/",
                command_id=uuid4(),
            )
            with fixture.admin_login() as login:
                admin = NetworkClient(
                    settings.control_origin, UUID(settings.network_id), login, tls=fixture.tls
                )
                try:
                    assert admin.members()["items"] == [requested]
                    with httpx2.Client(verify=fixture.tls, trust_env=False, timeout=10) as client:
                        oversized_reason = fixture.admin_request(
                            client,
                            settings,
                            login,
                            "POST",
                            "membership/commands",
                            {
                                "commandId": str(uuid4()),
                                "agentId": fixture.agent_id,
                                "expectedRevision": 1,
                                "state": "approved",
                                "reasonCode": "r" * 257,
                            },
                        )
                        assert oversized_reason.status_code == 400
                    command = uuid4()
                    approved = admin.approve(
                        UUID(fixture.agent_id), 1, "r" * 256, command_id=command
                    )
                    assert approved["state"] == "approved" and approved["revision"] == 2
                    assert approved["reasonCode"] == "r" * 256
                    assert (
                        admin.approve(UUID(fixture.agent_id), 1, "r" * 256, command_id=command)
                        == approved
                    )
                    with pytest.raises(ServiceFault, match="conflict"):
                        admin.approve(UUID(fixture.agent_id), 1, "stale_review", command_id=uuid4())
                finally:
                    admin.close()
            configuration = configure_directory_source(
                fixture,
                settings,
                network_container,
                image=os.environ["MYCELIAL_SERVICE_IMAGE"],
            )
            settings = configuration.network_settings
            body = json.loads(Path("docs/contracts/v1/reference-applications.json").read_text())[
                "capabilities"
            ][0]["body"]
            body["providerAgentId"] = fixture.agent_id
            definition = CapabilityDefinition.from_body(json.dumps(body).encode())
            publication = definition.publication()
            configuration.register(definition)
            publication_command = uuid4()
            assert (
                agent.publish_capability(definition, command_id=publication_command).publication()
                == publication
            )
            assert (
                agent.publish_capability(definition, command_id=publication_command).publication()
                == publication
            )
            changed = CapabilityDefinition.from_body(
                json.dumps({**body, "description": "Changed same version"}).encode()
            )
            with pytest.raises(ServiceFault, match="conflict"):
                agent.publish_capability(changed, command_id=uuid4())
            observed = datetime.now(UTC).isoformat().replace("+00:00", "Z")
            command = uuid4()
            entry = agent.publish_endpoint(
                UUID(fixture.agent_id),
                "https://agent.example.test/",
                [publication["contractRef"]],
                0,
                reported_at=observed,
                command_id=command,
            )
            assert entry["revision"] == 1
            assert (
                agent.publish_endpoint(
                    UUID(fixture.agent_id),
                    "https://agent.example.test/",
                    [publication["contractRef"]],
                    0,
                    reported_at=observed,
                    command_id=command,
                )
                == entry
            )
            page = agent.directory(
                filters=DirectoryFilters(name="profile.csv", version="1", sha256=definition.sha256)
            )
            assert page["entries"] == [entry]
            assert "body" not in page["entries"][0]
            assert agent.capability(publication["contractRef"]).publication() == publication
            moved = agent.publish_endpoint(
                UUID(fixture.agent_id),
                "https://changed.example.test/api/",
                [publication["contractRef"]],
                1,
                reported_at=observed,
                command_id=uuid4(),
            )
            assert moved["agentId"] == fixture.agent_id and moved["revision"] == 2
            assert agent.capability(publication["contractRef"]).publication() == publication
            wrong: ContractReference = {
                "providerAgentId": fixture.agent_id,
                "name": "profile.csv",
                "version": "1",
                "sha256": "0" * 64,
            }
            with pytest.raises(ServiceFault, match="not_found"):
                agent.capability(wrong)

            def publish_concurrently(index: int) -> httpx2.Response:
                with httpx2.Client(verify=fixture.tls, trust_env=False, timeout=10) as client:
                    return fixture.agent_request(
                        client,
                        settings,
                        "PUT",
                        f"directory/{fixture.agent_id}",
                        {
                            "commandId": str(uuid4()),
                            "networkId": settings.network_id,
                            "agentId": fixture.agent_id,
                            "apiBaseUri": f"https://endpoint-{index}.example.test/",
                            "capabilityRefs": [publication["contractRef"]],
                            "availability": "available",
                            "reportedAt": observed,
                            "expectedRevision": 2,
                        },
                    )

            with ThreadPoolExecutor(max_workers=2) as workers:
                published = list(workers.map(publish_concurrently, range(2)))
            assert sorted(response.status_code for response in published) == [200, 409]
            winner = next(response.json() for response in published if response.status_code == 200)
            assert winner["revision"] == 3 and winner["agentId"] == fixture.agent_id
            assert agent.directory()["entries"] == [winner]
            assert agent.capability(publication["contractRef"]).publication() == publication
        finally:
            agent.close()
            tokens.close()
    finally:
        if configuration is not None:
            configuration.close()
        fixture.close()


@pytest.fixture(scope="module")
def directory_authority() -> Iterator[NetworkFixture]:

    fixture = NetworkFixture.start()
    assert isinstance(fixture, NetworkFixture)
    try:
        yield fixture
    finally:
        fixture.close()


@pytest.fixture
def network_environment(directory_authority: NetworkFixture) -> Iterator[NetworkEnvironment]:
    fixture = directory_authority
    settings = fixture.provision_network()
    container = fixture.run_network(settings, os.environ["MYCELIAL_SERVICE_IMAGE"])
    try:
        yield fixture, settings, container
    finally:
        fixture.docker("rm", "--force", "--volumes", container)
        fixture.containers.remove(container)


@pytest.fixture
def configuration_network_environment() -> Iterator[NetworkEnvironment]:
    """Opt in to real source OIDC without changing denial-only network fixtures."""
    from tools.authority_fixture import AuthorityFixture

    fixture = AuthorityFixture.start()
    assert isinstance(fixture, AuthorityFixture)
    try:
        settings = fixture.provision_network()
        container = fixture.run_network(settings, os.environ["MYCELIAL_SERVICE_IMAGE"])
        yield fixture, settings, container
    finally:
        fixture.close()


def test_unapproved_members_cannot_assign_bindings_or_inspect_other_members(
    network_environment: NetworkEnvironment,
) -> None:
    from uuid import UUID

    fixture, settings, _ = network_environment
    original = {
        "commandId": str(uuid4()),
        "networkId": settings.network_id,
        "agentId": fixture.agent_id,
        "principalId": fixture.agent_principal_id,
        "apiBaseUri": "https://agent.example.test/",
    }
    with httpx2.Client(verify=fixture.tls, trust_env=False, timeout=10) as client:
        for change in (
            {"ownerId": fixture.second_owner_id},
            {"kind": "network_admin"},
            {"principalId": fixture.second_principal_id},
            {"agentId": fixture.second_agent_id},
            {"networkId": str(uuid4())},
        ):
            denied = fixture.agent_request(
                client, settings, "POST", "enrollment", {**original, **change}
            )
            assert denied.status_code == 400
        response = fixture.agent_request(client, settings, "POST", "enrollment", original)
        assert response.status_code == 202 and response.json()["ownerId"] == fixture.owner_id
        hidden = fixture.agent_request(
            client,
            settings,
            "POST",
            "membership/status",
            {
                "queryId": str(uuid4()),
                "agentIds": [fixture.second_agent_id],
            },
        )
        assert hidden.status_code == 403
        assert fixture.second_owner_id not in hidden.text
        assert fixture.agent_request(client, settings, "GET", "directory").status_code == 403
        control = settings.model_copy(update={"public_origin": settings.control_origin})
        assert fixture.agent_request(client, control, "GET", "membership").status_code in {401, 403}
        promotion = {
            "commandId": str(uuid4()),
            "agentId": fixture.agent_id,
            "expectedRevision": 1,
            "state": "approved",
            "reasonCode": "self_promotion",
        }
        assert fixture.agent_request(
            client, control, "POST", "membership/commands", promotion
        ).status_code in {401, 403}
        foreign = settings.model_copy(
            update={"network_id": str(UUID("00000000-0000-4000-8000-000000000499"))}
        )
        assert (
            fixture.agent_request(client, foreign, "POST", "enrollment", original).status_code
            == 404
        )
        oversized = fixture.agent_request(
            client, settings, "POST", "membership/status", {"value": "x" * 1048576}
        )
        assert oversized.status_code == 413


def test_concurrent_enrollment_restart_and_uncertain_outage(
    network_environment: NetworkEnvironment,
) -> None:
    import time
    from concurrent.futures import ThreadPoolExecutor
    from uuid import UUID

    from joserfc.jwk import ECKey

    from mycelial.identity import ServiceTokenClient
    from mycelial.services.network_client import NetworkClient
    from mycelial.services.settings import ServiceFault
    from tools.identity_fixture import CLIENT_ID

    fixture, settings, container = network_environment
    body = {
        "commandId": str(uuid4()),
        "networkId": settings.network_id,
        "agentId": fixture.agent_id,
        "principalId": fixture.agent_principal_id,
        "apiBaseUri": "https://agent.example.test/",
    }

    def enroll() -> dict[str, Any]:
        with httpx2.Client(verify=fixture.tls, trust_env=False, timeout=10) as client:
            response = fixture.agent_request(client, settings, "POST", "enrollment", body)
            assert response.status_code == 202
            value = response.json()
            assert isinstance(value, dict)
            return value

    with ThreadPoolExecutor(max_workers=2) as workers:
        results = list(workers.map(lambda _: enroll(), range(2)))
    assert results[0] == results[1] and results[0]["revision"] == 1
    with httpx2.Client(verify=fixture.tls, trust_env=False, timeout=10) as client:
        conflict = fixture.agent_request(
            client,
            settings,
            "POST",
            "enrollment",
            {**body, "apiBaseUri": "https://changed.example.test/"},
        )
        assert conflict.status_code == 409
    tokens = ServiceTokenClient(
        CLIENT_ID,
        f"{fixture.issuer}/protocol/openid-connect/token",
        fixture.service_key,
        ECKey.generate_key("P-256"),
        tls=fixture.tls,
    )
    sdk = NetworkClient(settings.public_origin, UUID(settings.network_id), tokens, tls=fixture.tls)
    try:
        fixture.docker("stop", "--time", "10", container)
        with pytest.raises(ServiceFault, match="temporarily_unavailable"):
            sdk.status([UUID(fixture.agent_id)])
        fixture.docker("start", container)
        deadline = time.monotonic() + 30
        with httpx2.Client(verify=fixture.tls, trust_env=False, timeout=2) as client:
            while True:
                try:
                    if client.get(settings.control_origin + "health/ready").status_code == 200:
                        break
                except httpx2.HTTPError:
                    pass
                if time.monotonic() >= deadline:
                    pytest.fail("network_restart_failed")
                time.sleep(0.2)
        assert enroll() == results[0]
        status = sdk.status([UUID(fixture.agent_id)])
        assert status["members"] == [
            {"agentId": fixture.agent_id, "state": "requested", "revision": 1}
        ]
    finally:
        sdk.close()
        tokens.close()


def test_native_cli_admission_pagination_and_runtime_grants(
    configuration_network_environment: NetworkEnvironment,
) -> None:
    import json
    import subprocess
    import sys
    from datetime import UTC, datetime
    from pathlib import Path
    from uuid import UUID

    from joserfc.jwk import ECKey

    from mycelial.capabilities import CapabilityDefinition
    from mycelial.identity import ServiceTokenClient
    from mycelial.services.database import create_pool
    from mycelial.services.network_client import NetworkClient
    from mycelial.services.operator import grant_runtime
    from mycelial.services.pagination import DirectoryFilters
    from mycelial.services.settings import ServiceFault
    from mycelial.services.wire import PageRequest
    from tools.authority_fixture import AuthorityFixture
    from tools.directory_configuration_fixture import configure_directory_source
    from tools.identity_fixture import CLIENT_ID, write_private

    fixture, settings, network_container = configuration_network_environment
    assert isinstance(fixture, AuthorityFixture)
    directory = fixture.directory / "cli"
    directory.mkdir(mode=0o700)
    assertion, proof = directory / "assertion.jwk", directory / "proof.jwk"
    write_private(assertion, json.dumps(fixture.service_key.as_dict(private=True)))
    write_private(proof, json.dumps(ECKey.generate_key("P-256").as_dict(private=True)))
    agent_profile = directory / "agent.json"
    write_private(
        agent_profile,
        json.dumps(
            {
                "version": 1,
                "networkId": settings.network_id,
                "agentId": fixture.agent_id,
                "principalId": fixture.agent_principal_id,
                "clientId": CLIENT_ID,
                "tokenEndpoint": f"{fixture.issuer}/protocol/openid-connect/token",
                "assertionKeyFile": str(assertion),
                "proofKeyFile": str(proof),
            }
        ),
    )
    common = [
        "--agent-profile",
        str(agent_profile),
        "--url",
        settings.public_origin,
        "--ca-file",
        str(fixture.directory / "tls.crt"),
        "--json",
    ]

    def cli(arguments: list[str]) -> dict[str, Any]:
        result = subprocess.run(
            [sys.executable, "-m", "mycelial", *arguments],
            capture_output=True,
            text=True,
            timeout=30,
            check=False,
        )
        assert result.returncode == 0
        assert result.stderr == ""
        value = json.loads(result.stdout)
        assert isinstance(value, dict)
        return value

    requested = cli(
        [
            "network",
            "enroll",
            *common,
            "--api-base-uri",
            "https://agent.example.test/",
            "--command-id",
            str(uuid4()),
        ]
    )
    assert requested["state"] == "requested"
    assert cli(["network", "status", *common])["members"][0]["revision"] == 1
    with httpx2.Client(verify=fixture.tls, trust_env=False, timeout=10) as client:
        second = fixture.agent_request(
            client,
            settings,
            "POST",
            "enrollment",
            {
                "commandId": str(uuid4()),
                "networkId": settings.network_id,
                "agentId": fixture.second_agent_id,
                "principalId": fixture.second_principal_id,
                "apiBaseUri": "https://second.example.test/",
            },
            second=True,
        )
        assert second.status_code == 202
    with fixture.admin_login(native=True):
        profile = fixture.admin_profile()
        admin_file = directory / "admin.json"
        write_private(
            admin_file,
            json.dumps(
                {
                    "issuer": profile.issuer.issuer,
                    "jwks_uri": profile.issuer.jwks_uri,
                    "audiences": sorted(profile.issuer.audiences),
                    "principal_id": str(profile.principal.principal_id),
                    "subject": profile.principal.subject,
                    "client_id": profile.principal.client_id,
                    "kind": "network_admin",
                    "scopes": sorted(profile.scopes),
                    "authorization_endpoint": profile.authorization_endpoint,
                    "token_endpoint": profile.token_endpoint,
                    "revocation_endpoint": profile.revocation_endpoint,
                }
            ),
        )
        admin_args = [
            "--profile",
            str(admin_file),
            "--network-id",
            settings.network_id,
            "--url",
            settings.control_origin,
            "--ca-file",
            str(fixture.directory / "tls.crt"),
            "--json",
        ]
        assert len(cli(["network", "members", *admin_args])["items"]) == 2
        for agent in (fixture.agent_id, fixture.second_agent_id):
            assert (
                cli(
                    [
                        "membership",
                        "approve",
                        *admin_args,
                        "--agent-id",
                        agent,
                        "--expected-revision",
                        "1",
                        "--reason-code",
                        "reviewed",
                        "--command-id",
                        str(uuid4()),
                    ]
                )["revision"]
                == 2
            )
    configuration = configure_directory_source(
        fixture, settings, network_container, image=os.environ["MYCELIAL_SERVICE_IMAGE"]
    )
    settings = configuration.network_settings
    tokens = ServiceTokenClient(
        CLIENT_ID,
        f"{fixture.issuer}/protocol/openid-connect/token",
        fixture.service_key,
        ECKey.generate_key("P-256"),
        tls=fixture.tls,
    )
    sdk = NetworkClient(settings.public_origin, UUID(settings.network_id), tokens, tls=fixture.tls)
    try:
        first = sdk.directory(PageRequest(1))
        assert len(first["entries"]) == 1 and "nextCursor" in first
        last = sdk.directory(PageRequest(1, first["nextCursor"]))
        assert len(last["entries"]) == 1 and "nextCursor" not in last
        assert {first["entries"][0]["agentId"], last["entries"][0]["agentId"]} == {
            fixture.agent_id,
            fixture.second_agent_id,
        }
        with pytest.raises(ServiceFault, match="invalid_request"):
            sdk.directory(
                PageRequest(1, first["nextCursor"]), DirectoryFilters(name="changed-filter")
            )
        with httpx2.Client(verify=fixture.tls, trust_env=False, timeout=10) as client:
            wrong_actor = fixture.agent_request(
                client,
                settings,
                "GET",
                "directory?limit=1&cursor=" + first["nextCursor"],
                second=True,
            )
            assert wrong_actor.status_code == 400
        body = json.loads(Path("docs/contracts/v1/reference-applications.json").read_text())[
            "capabilities"
        ][0]["body"]
        body.update(
            providerAgentId=fixture.agent_id,
            name="café/path?",
            inputSchema={"type": "object", "description": "x" * 70000},
        )
        definition_file = directory / "definition.json"
        write_private(definition_file, json.dumps(body))
        configuration.register(CapabilityDefinition.from_body(json.dumps(body).encode()))
        published = cli(
            [
                "capability",
                "publish",
                *common,
                "--body",
                str(definition_file),
                "--command-id",
                str(uuid4()),
            ]
        )
        reference = published["contractRef"]
        publication = {
            "commandId": str(uuid4()),
            "networkId": settings.network_id,
            "agentId": fixture.agent_id,
            "apiBaseUri": "https://agent.example.test/",
            "capabilityRefs": [reference],
            "availability": "available",
            "reportedAt": datetime.now(UTC).isoformat().replace("+00:00", "Z"),
            "expectedRevision": 0,
        }
        publication_file = directory / "publication.json"
        write_private(publication_file, json.dumps(publication))
        advertised = cli(["network", "publish", *common, "--publication", str(publication_file)])
        discovered = cli(
            [
                "network",
                "directory",
                *common,
                "--name",
                "café/path?",
                "--version",
                "1",
                "--sha256",
                reference["sha256"],
            ]
        )
        assert discovered["entries"] == [advertised]
        fetched = cli(
            [
                "capability",
                "fetch",
                *common,
                "--provider-agent-id",
                fixture.agent_id,
                "--name",
                "café/path?",
                "--version",
                "1",
                "--sha256",
                reference["sha256"],
            ]
        )
        assert fetched == published
        with fixture.admin_login(native=True) as login:
            for revision, operation, state in (
                (2, "suspend", "suspended"),
                (3, "remove", "removed"),
            ):
                command = uuid4()
                changed = cli(
                    [
                        "membership",
                        operation,
                        *admin_args,
                        *("--agent-id", fixture.second_agent_id, "--reason-code", state),
                        *("--expected-revision", str(revision), "--command-id", str(command)),
                    ]
                )
                assert (changed["state"], changed["revision"]) == (state, revision + 1)
            administrator = NetworkClient(
                settings.control_origin, UUID(settings.network_id), login, tls=fixture.tls
            )
            try:
                # The same removal through the SDK gives the same answer, not a second change.
                removed = UUID(fixture.second_agent_id)
                assert administrator.remove(removed, 3, "removed", command_id=command) == changed
            finally:
                administrator.close()
        suffix = settings.database.name.removeprefix("network_")
        migrator = settings.database.model_copy(
            update={
                "role": f"migrator_{suffix}",
                "password_file": str(fixture.directory / f"{suffix}.migrator.password"),
            }
        )
        engine = create_pool(migrator, 1, control=True)
        try:
            with engine.begin() as connection:
                role = connection.dialect.identifier_preparer.quote(settings.database.role)
                connection.exec_driver_sql(f"REVOKE INSERT ON control.capabilities FROM {role}")
            with httpx2.Client(verify=fixture.tls, trust_env=False, timeout=5) as client:
                assert client.get(settings.control_origin + "health/ready").status_code == 503
            with engine.begin() as connection:
                grant_runtime(connection, settings.database.role)
            with httpx2.Client(verify=fixture.tls, trust_env=False, timeout=5) as client:
                assert client.get(settings.control_origin + "health/ready").status_code == 200
        finally:
            engine.dispose()
    finally:
        sdk.close()
        tokens.close()
        configuration.close()


def test_publication_quota_is_per_authenticated_publisher(
    configuration_network_environment: NetworkEnvironment,
) -> None:
    import json
    from pathlib import Path
    from uuid import UUID

    from joserfc.jwk import ECKey
    from sqlalchemy import text

    from mycelial.capabilities import CapabilityDefinition
    from mycelial.identity import ServiceTokenClient
    from mycelial.services.database import create_pool
    from mycelial.services.network_client import NetworkClient
    from mycelial.services.settings import ServiceFault
    from tools.authority_fixture import AuthorityFixture
    from tools.directory_configuration_fixture import configure_directory_source
    from tools.identity_fixture import CLIENT_ID

    fixture, settings, network_container = configuration_network_environment
    assert isinstance(fixture, AuthorityFixture)
    with httpx2.Client(verify=fixture.tls, trust_env=False, timeout=10) as client:
        for second in (False, True):
            enrolled = fixture.agent_request(
                client,
                settings,
                "POST",
                "enrollment",
                {
                    "commandId": str(uuid4()),
                    "networkId": settings.network_id,
                    "agentId": fixture.second_agent_id if second else fixture.agent_id,
                    "principalId": fixture.second_principal_id
                    if second
                    else fixture.agent_principal_id,
                    "apiBaseUri": "https://agent.example.test/",
                },
                second=second,
            )
            assert enrolled.status_code == 202
        with fixture.admin_login() as login:
            for agent in (fixture.agent_id, fixture.second_agent_id):
                approved = fixture.admin_request(
                    client,
                    settings,
                    login,
                    "POST",
                    "membership/commands",
                    {
                        "commandId": str(uuid4()),
                        "agentId": agent,
                        "expectedRevision": 1,
                        "state": "approved",
                        "reasonCode": "reviewed",
                    },
                )
                assert approved.status_code == 200
    configuration = configure_directory_source(
        fixture, settings, network_container, image=os.environ["MYCELIAL_SERVICE_IMAGE"]
    )
    try:
        other_configuration = configure_directory_source(
            fixture,
            configuration.network_settings,
            configuration.network_container,
            image=os.environ["MYCELIAL_SERVICE_IMAGE"],
            second=True,
        )
    except BaseException:
        configuration.close()
        raise
    settings = other_configuration.network_settings
    tokens = ServiceTokenClient(
        CLIENT_ID,
        f"{fixture.issuer}/protocol/openid-connect/token",
        fixture.service_key,
        ECKey.generate_key("P-256"),
        tls=fixture.tls,
    )
    sdk = NetworkClient(settings.public_origin, UUID(settings.network_id), tokens, tls=fixture.tls)
    body = json.loads(Path("docs/contracts/v1/reference-applications.json").read_text())[
        "capabilities"
    ][0]["body"]
    body.update(providerAgentId=fixture.agent_id, name="quota-large")
    for field in ("inputSchema", "outputSchema", "decisionMetadataSchema", "supportedConstraints"):
        body[field] = {"type": "object", "description": "x" * (240 * 1024)}
    try:
        # Seventeen ~960-KiB bodies fit the specified 16-MiB payload allowance;
        # the eighteenth cannot. Exercise real serialized sizes, not DB counters.
        first = None
        first_command = None
        with httpx2.Client(verify=fixture.tls, trust_env=False, timeout=10) as client:
            for version in range(1, 18):
                body["version"] = str(version)
                definition = CapabilityDefinition.from_body(json.dumps(body).encode())
                configuration.register(definition)
                command = uuid4()
                result = fixture.agent_request(
                    client,
                    settings,
                    "POST",
                    "capabilities",
                    {"commandId": str(command), "publication": dict(definition.publication())},
                )
                assert result.status_code == 200, f"publication {version}: {result.status_code}"
                assert result.json()["contractRef"]["sha256"] == definition.sha256
                if first is None:
                    first = definition
                    first_command = command
        body["version"] = "18"
        eighteenth = CapabilityDefinition.from_body(json.dumps(body).encode())
        configuration.register(eighteenth)
        with pytest.raises(ServiceFault, match="rate_limited"):
            sdk.publish_capability(eighteenth, command_id=uuid4())
        assert first is not None and first_command is not None
        assert sdk.publish_capability(first, command_id=first_command).sha256 == first.sha256
        small = json.loads(Path("docs/contracts/v1/reference-applications.json").read_text())[
            "capabilities"
        ][0]["body"]
        small.update(providerAgentId=fixture.second_agent_id, name="another-publisher")
        other_definition = CapabilityDefinition.from_body(json.dumps(small).encode())
        other_configuration.register(other_definition)
        other = other_definition.publication()
        with httpx2.Client(verify=fixture.tls, trust_env=False, timeout=10) as client:
            assert (
                fixture.agent_request(
                    client,
                    settings,
                    "POST",
                    "capabilities",
                    {"commandId": str(uuid4()), "publication": dict(other)},
                    second=True,
                ).status_code
                == 200
            )
        # Independently fill only the control counter using the approved operator
        # fault seam. Keep the retained payload charge, so this is conservative.
        suffix = settings.database.name.removeprefix("network_")
        migrator = settings.database.model_copy(
            update={
                "role": f"migrator_{suffix}",
                "password_file": str(fixture.directory / f"{suffix}.migrator.password"),
            }
        )
        engine = create_pool(migrator, 1, control=True)
        try:
            with engine.begin() as connection:
                connection.execute(
                    text(
                        "UPDATE control.publication_usage SET control_bytes=4194304 "
                        "WHERE principal_id=:principal"
                    ),
                    {"principal": UUID(fixture.agent_principal_id)},
                )
            small.update(providerAgentId=fixture.agent_id, name="control-limit")
            control_limited = CapabilityDefinition.from_body(json.dumps(small).encode())
            configuration.register(control_limited)
            with pytest.raises(ServiceFault, match="rate_limited"):
                sdk.publish_capability(control_limited, command_id=uuid4())
        finally:
            engine.dispose()
    finally:
        sdk.close()
        tokens.close()
        other_configuration.close()
        configuration.close()
