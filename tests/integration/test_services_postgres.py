"""Qualify private service roles, operator migrations and authenticated service startup."""

from __future__ import annotations

import os
import platform
import time
from collections.abc import Iterator
from pathlib import Path
from typing import Any

import pytest
from sqlalchemy import Connection, text
from sqlalchemy.exc import SQLAlchemyError

from mycelial.services.database import SCHEMA_REVISION, DatabasePools, create_pool, migrate
from mycelial.services.settings import ServiceFault, ServiceSettings
from mycelial.services.store import ControlStore
from tools.service_fixture import ServiceFixture

pytestmark = [
    pytest.mark.acceptance("A17", "A25", "A58", "A78", "A80"),
    pytest.mark.skipif(
        os.environ.get("MYCELIAL_SERVICE_INTEGRATION") != "1" or platform.system() != "Linux",
        reason="requires explicit real TLS PostgreSQL/service qualification",
    ),
]


@pytest.fixture(scope="module")
def service_fixture() -> Iterator[ServiceFixture]:
    fixture = ServiceFixture.start()
    assert isinstance(fixture, ServiceFixture)
    try:
        yield fixture
    finally:
        fixture.close()


def test_private_runtime_pools_cannot_migrate_or_read_foreign_database(
    service_fixture: ServiceFixture,
) -> None:
    first, _ = service_fixture.provision("first")
    second, _ = service_fixture.provision("second", agent=403)
    pools = DatabasePools(first.database, "agent")
    store = ControlStore(pools, first)
    try:
        store.check_ready()
        from sqlalchemy.exc import TimeoutError as PoolTimeout

        with pools.ordinary.connect(), pools.ordinary.connect():
            with pools.control.connect() as control:
                assert control.execute(text("SELECT 1")).scalar_one() == 1
            with pytest.raises(PoolTimeout):
                with pools.ordinary.connect():
                    pass
        issuer_pool = create_pool(service_fixture.issuer_runtime_settings(), 1, control=True)
        try:
            with issuer_pool.connect() as connection:
                with pytest.raises(SQLAlchemyError):
                    connection.execute(text("CREATE TABLE public.runtime_ddl_denied(id integer)"))
        finally:
            issuer_pool.dispose()
        issuer_database = first.database.model_copy(update={"name": "keycloak_fixture"})
        denied_pool = create_pool(issuer_database, 1, control=True)
        try:
            with pytest.raises(SQLAlchemyError):
                with denied_pool.connect():
                    pass
        finally:
            denied_pool.dispose()
        with pools.control.connect() as connection:
            with pytest.raises(SQLAlchemyError):
                connection.execute(text("CREATE TABLE control.denied(id integer)"))
        with pytest.raises(ServiceFault):
            migrate(first.database)
        foreign = first.database.model_copy(update={"name": second.database.name})
        engine = create_pool(foreign, 1, control=False)
        try:
            with pytest.raises(SQLAlchemyError):
                with engine.connect():
                    pass
        finally:
            engine.dispose()
    finally:
        pools.close()


def command_process(settings: ServiceSettings, body: bytes, queue: Any) -> None:
    from uuid import UUID

    from mycelial.identity.models import AuthenticatedIdentity
    from mycelial.services.commands import CommandLedger, CommandTarget

    pools = DatabasePools(settings.database, "agent")
    store = ControlStore(pools, settings)
    target = CommandTarget(
        "POST",
        f"/v1/owner/agents/{settings.instance_id}/synthetic-counter",
        "owner:agent:manage",
        UUID(settings.instance_id),
        {},
    )
    identity = AuthenticatedIdentity(
        UUID(int=301), UUID(settings.instance_id), "synthetic-auth-context", "fresh-harness-proof"
    )
    try:
        result = CommandLedger(store).execute(
            identity, target, body, lock_revision=synthetic_revision, mutate=synthetic_mutation
        )
        queue.put(result)
    except ServiceFault as error:
        queue.put({"fault": error.code, "status": error.status})
    finally:
        pools.close()


def synthetic_revision(connection: Connection) -> int:
    return int(
        connection.execute(
            text("SELECT revision FROM payload.synthetic_counter FOR UPDATE")
        ).scalar_one()
    )


def synthetic_mutation(connection: Connection) -> dict[str, Any]:
    row = (
        connection.execute(
            text(
                "UPDATE payload.synthetic_counter SET revision=revision+1,value=value+1 "
                "RETURNING revision,value"
            )
        )
        .mappings()
        .one()
    )
    return dict(row)


def test_commands_race_restart_conflicts_and_current_authority(
    service_fixture: ServiceFixture,
) -> None:
    import json
    import multiprocessing
    from uuid import UUID, uuid4

    settings, migrator = service_fixture.provision("commands")
    operator = create_pool(migrator, 1, control=False)
    try:
        with operator.begin() as connection:
            connection.execute(
                text(
                    "CREATE TABLE payload.synthetic_counter("
                    "revision integer NOT NULL,value integer NOT NULL)"
                )
            )
            connection.execute(text("INSERT INTO payload.synthetic_counter VALUES(0,0)"))
            connection.execute(
                text("GRANT SELECT,UPDATE ON payload.synthetic_counter TO runtime_commands")
            )
        command = {
            "commandId": str(uuid4()),
            "agentId": settings.instance_id,
            "expectedRevision": 0,
        }
        context = multiprocessing.get_context("spawn")
        queue = context.Queue()
        body = json.dumps(command).encode()
        processes = [
            context.Process(target=command_process, args=(settings, body, queue)) for _ in range(2)
        ]
        for process in processes:
            process.start()
        for process in processes:
            process.join(20)
            if process.is_alive():
                process.kill()
                process.join(5)
                pytest.fail("command_process_timeout")
            assert process.exitcode == 0
        assert [queue.get(timeout=2), queue.get(timeout=2)] == [{"revision": 1, "value": 1}] * 2
        command_process(settings, body, queue)
        assert queue.get(timeout=2) == {"revision": 1, "value": 1}
        changed = {**command, "extra": "changed-command-content"}
        command_process(settings, json.dumps(changed).encode(), queue)
        assert queue.get(timeout=2) == {"fault": "conflict", "status": 409}
        stale = {**command, "commandId": str(uuid4())}
        command_process(settings, json.dumps(stale).encode(), queue)
        assert queue.get(timeout=2) == {"fault": "conflict", "status": 409}
        forged = {**command, "agentId": str(UUID(int=999))}
        command_process(settings, json.dumps(forged).encode(), queue)
        assert queue.get(timeout=2) == {"fault": "invalid_request", "status": 400}
        with operator.begin() as connection:
            connection.execute(
                text("UPDATE control.principals SET enabled=false WHERE principal_id=:id"),
                {"id": UUID(int=301)},
            )
        command_process(settings, body, queue)
        assert queue.get(timeout=2) == {"fault": "forbidden", "status": 403}
        queue.close()
        queue.join_thread()
    finally:
        operator.dispose()


def test_hardened_tls_service_and_diagnostics_sdk_cli(
    service_fixture: ServiceFixture, tmp_path: Path
) -> None:
    import json
    import subprocess
    import sys
    from uuid import UUID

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
    from mycelial.services.client import DiagnosticsClient
    from tools.human_fixture import HUMAN_CLIENT, HUMAN_SUBJECT, BrowserFlow
    from tools.service_fixture import agent_cpus, start_service

    image = os.environ.get("MYCELIAL_SERVICE_IMAGE")
    if not image:
        pytest.fail("service_image_qualification_required")
    settings, _ = service_fixture.provision("http")
    container = start_service(service_fixture, settings, image)
    host = json.loads(
        service_fixture.docker("inspect", "--format", "{{json .HostConfig}}", container)
    )
    assert host["ReadonlyRootfs"] is True
    assert host["CapDrop"] == ["ALL"]
    assert host["Memory"] == 256 * 1048576
    assert host["NanoCpus"] == int(agent_cpus()) * 1000000000
    assert host["PidsLimit"] == 128
    assert any(option.startswith("no-new-privileges") for option in host["SecurityOpt"])
    script = """
import json, os
from pathlib import Path
status = dict(line.split(':',1) for line in Path('/proc/self/status').read_text().splitlines())
root = next(line for line in Path('/proc/mounts').read_text().splitlines() if line.split()[1]=='/')
print(json.dumps({
    'uid':os.getuid(), 'cap':status['CapEff'].strip(),
    'seccomp':status['Seccomp'].strip(), 'nnp':status['NoNewPrivs'].strip(),
    'memory':Path('/sys/fs/cgroup/memory.max').read_text().strip(),
    'pids':Path('/sys/fs/cgroup/pids.max').read_text().strip(),
    'readonly':'ro' in root.split()[3].split(',')
}))
"""
    effective = json.loads(service_fixture.docker("exec", container, "python", "-I", "-c", script))
    assert effective["uid"] != 0
    assert int(effective["cap"], 16) == 0
    assert effective["seccomp"] == "2"
    assert effective["nnp"] == "1"
    assert effective["memory"] == str(256 * 1048576)
    assert effective["pids"] == "128"
    assert effective["readonly"] is True
    mounts = json.loads(
        service_fixture.docker("inspect", "--format", "{{json .Mounts}}", container)
    )
    binds = [mount for mount in mounts if mount["Type"] == "bind"]
    assert len(binds) == 1
    assert binds[0]["Destination"] == "/service" and binds[0]["RW"] is False
    proof_key = ECKey.generate_key("P-256")
    tokens = ServiceTokenClient(
        "owner-automation",
        f"{service_fixture.issuer}/protocol/openid-connect/token",
        service_fixture.service_key,
        proof_key,
        tls=service_fixture.tls,
    )
    path = f"v1/owner/agents/{settings.instance_id}/diagnostics"
    uri = settings.control_origin + path
    try:
        token = tokens.fetch_token("owner:records:read")
        proof = create_dpop_proof(proof_key, "GET", uri, access_token=token.value)
        headers = {"Authorization": f"DPoP {token.value}", "DPoP": proof}
        with httpx2.Client(verify=service_fixture.tls, trust_env=False, timeout=10) as client:
            response = client.get(uri, headers=headers)
            assert response.status_code == 200
            assert response.json()["agentId"] == settings.instance_id
            assert set(response.json()) == {
                "agentId",
                "buildVersion",
                "schemaRevision",
                "profile",
                "state",
                "faultCodes",
                "observedAt",
            }
            replay = client.get(uri, headers=headers)
            assert replay.status_code == 401
            service_fixture.docker("restart", container)
            deadline = time.monotonic() + 20
            while True:
                try:
                    replay = client.get(uri, headers=headers)
                    if replay.status_code == 401:
                        break
                except httpx2.HTTPError:
                    pass
                if time.monotonic() >= deadline:
                    pytest.fail("service_restart_failed")
                time.sleep(0.2)
            fresh = create_dpop_proof(proof_key, "GET", uri, access_token=token.value)
            assert (
                client.get(
                    uri, headers={"Authorization": f"DPoP {token.value}", "DPoP": fresh}
                ).status_code
                == 200
            )
            foreign = settings.control_origin + f"v1/owner/agents/{UUID(int=999)}/diagnostics"
            assert (
                client.get(
                    foreign,
                    headers={
                        "Authorization": f"DPoP {token.value}",
                        "DPoP": create_dpop_proof(
                            proof_key, "GET", foreign, access_token=token.value
                        ),
                    },
                ).status_code
                == 404
            )
        import socket
        import ssl

        sockets: list[ssl.SSLSocket] = []
        try:
            # Saturate every ordinary TLS slot with an incomplete request. The
            # separately admitted control listener must still authenticate reads.
            # Two source addresses are needed: one alone cannot fill a listener.
            for index in range(28):
                connection = socket.create_connection(
                    ("127.0.0.1", settings.listen_port),
                    timeout=3,
                    source_address=(f"127.0.0.{2 + index % 2}", 0),
                )
                sockets.append(
                    service_fixture.tls.wrap_socket(connection, server_hostname="localhost")
                )
            with httpx2.Client(verify=service_fixture.tls, trust_env=False, timeout=5) as client:
                fresh = create_dpop_proof(proof_key, "GET", uri, access_token=token.value)
                response = client.get(
                    uri, headers={"Authorization": f"DPoP {token.value}", "DPoP": fresh}
                )
                assert response.status_code == 200
        finally:
            for connection in sockets:
                connection.close()
        trust = settings.trusts[0].profile()
        principal = PrincipalIdentity(
            UUID(int=301),
            trust.issuer,
            HUMAN_SUBJECT,
            HUMAN_CLIENT,
            "owner_human",
            frozenset({"openid", "owner:records:read"}),
        )
        profile = ManagementProfile(
            trust,
            principal,
            f"{trust.issuer}/protocol/openid-connect/auth",
            f"{trust.issuer}/protocol/openid-connect/token",
            f"{trust.issuer}/protocol/openid-connect/revoke",
            principal.allowed_scopes,
        )
        keys = TrustedIssuerKeys(trust, tls=service_fixture.tls)
        login = HumanLogin(
            profile, keys, NativeCredentials(profile.binding), tls=service_fixture.tls
        )
        browser = BrowserFlow(service_fixture)
        sdk = DiagnosticsClient(
            settings.control_origin, UUID(settings.instance_id), login, tls=service_fixture.tls
        )
        try:
            attempt = login.begin("http://127.0.0.1:42817/callback")
            callback = browser.authorize(attempt.authorization_url)
            if callback is None:
                pytest.fail("fixture_missing_login_callback")
            login.complete(attempt, callback)
            assert sdk.read().agentId == UUID(settings.instance_id)
            public_profile = {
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
            profile_path.write_text(json.dumps(public_profile))
            cli_command = [
                sys.executable,
                "-m",
                "mycelial",
                "diagnostics",
                "--profile",
                str(profile_path),
                "--url",
                settings.control_origin,
                "--agent-id",
                settings.instance_id,
                "--ca-file",
                str(service_fixture.directory / "tls.crt"),
                "--json",
            ]
            cli = subprocess.run(
                cli_command, capture_output=True, text=True, timeout=30, check=False
            )
            assert cli.returncode == 0
            assert json.loads(cli.stdout)["agentId"] == settings.instance_id
            assert cli.stderr == ""
            service_fixture.docker("stop", "--time", "10", container)
            try:
                with pytest.raises(ServiceFault, match="temporarily_unavailable"):
                    sdk.read()
                unavailable = subprocess.run(
                    cli_command, capture_output=True, text=True, timeout=30, check=False
                )
                assert unavailable.returncode == 7
                assert "Traceback" not in unavailable.stderr
            finally:
                service_fixture.docker("start", container)
            assert login.logout() == "revoked"
        finally:
            sdk.close()
            login.close()
            browser.close()
            keys.close()
    finally:
        tokens.close()


def test_network_process_is_separate_and_restricted_profile_fails_readiness(
    service_fixture: ServiceFixture,
) -> None:
    import httpx2

    from mycelial.services.runtime import ServiceRuntime
    from tools.service_fixture import start_service

    settings, _ = service_fixture.provision("network", kind="network")
    image = os.environ.get("MYCELIAL_SERVICE_IMAGE")
    if not image:
        pytest.fail("service_image_qualification_required")
    container = start_service(service_fixture, settings, image)
    with httpx2.Client(verify=service_fixture.tls, trust_env=False, timeout=5) as client:
        assert client.get(settings.control_origin + "health/ready").status_code == 200
        assert (
            client.get(
                settings.public_origin + f"v1/networks/{settings.network_id}/directory"
            ).status_code
            == 401
        )
    assert service_fixture.docker("inspect", "--format", "{{.State.Running}}", container) == "true"
    pools = DatabasePools(settings.database, "network")
    runtime = ServiceRuntime(
        settings.model_copy(update={"profile": "restricted_linux"}), ControlStore(pools, settings)
    )
    try:
        with pytest.raises(ServiceFault, match="restricted_profile_unavailable"):
            runtime.check_ready()
    finally:
        runtime.close()
        pools.close()


def test_failed_mutation_rolls_back_identity_revision_and_result(
    service_fixture: ServiceFixture,
) -> None:
    import json
    from uuid import UUID, uuid4

    from mycelial.identity.models import AuthenticatedIdentity
    from mycelial.services.commands import CommandLedger, CommandTarget

    settings, migrator = service_fixture.provision("rollback")
    operator = create_pool(migrator, 1, control=False)
    pools = DatabasePools(settings.database, "agent")
    try:
        with operator.begin() as connection:
            connection.execute(
                text("CREATE TABLE payload.synthetic_counter(revision integer,value integer)")
            )
            connection.execute(text("INSERT INTO payload.synthetic_counter VALUES(0,0)"))
            connection.execute(
                text("GRANT SELECT,UPDATE ON payload.synthetic_counter TO runtime_rollback")
            )
        ledger = CommandLedger(ControlStore(pools, settings))
        target = CommandTarget(
            "POST", "/synthetic-update", "owner:agent:manage", UUID(settings.instance_id), {}
        )
        identity = AuthenticatedIdentity(
            UUID(int=301), UUID(settings.instance_id), "harness", "fresh-proof"
        )
        body = json.dumps({"commandId": str(uuid4()), "expectedRevision": 0}).encode()

        def failed(connection: Connection) -> dict[str, Any]:
            synthetic_mutation(connection)
            raise ServiceFault("internal_error", 500)

        with pytest.raises(ServiceFault, match="internal_error"):
            ledger.execute(identity, target, body, lock_revision=synthetic_revision, mutate=failed)
        assert ledger.execute(
            identity, target, body, lock_revision=synthetic_revision, mutate=synthetic_mutation
        ) == {"revision": 1, "value": 1}
        invalid_values: list[Any] = [1, [], {}, True, None]
        for invalid in invalid_values:
            malformed = json.dumps({"commandId": invalid, "expectedRevision": 1}).encode()
            with pytest.raises(ServiceFault, match="invalid_request"):
                ledger.execute(
                    identity,
                    target,
                    malformed,
                    lock_revision=synthetic_revision,
                    mutate=synthetic_mutation,
                )
    finally:
        pools.close()
        operator.dispose()


def test_separate_owner_clusters_reject_foreign_credentials_and_instance_binding(
    service_fixture: ServiceFixture,
) -> None:
    settings, _ = service_fixture.provision("local_owner", agent=405)
    foreign_fixture = ServiceFixture.start()
    assert isinstance(foreign_fixture, ServiceFixture)
    try:
        foreign, _ = foreign_fixture.provision("foreign_owner", owner=501, agent=502)
        substituted = settings.database.model_copy(
            update={
                "host": foreign.database.host,
                "port": foreign.database.port,
                "name": foreign.database.name,
                "ca_file": foreign.database.ca_file,
            }
        )
        engine = create_pool(substituted, 1, control=False)
        try:
            with pytest.raises(SQLAlchemyError):
                with engine.connect():
                    pass
        finally:
            engine.dispose()
        # Even an operator's accidental foreign credential injection cannot attach
        # one runtime's identity to a different owner's pre-existing database.
        pools = DatabasePools(foreign.database, "agent")
        try:
            with pytest.raises(ServiceFault, match="service_database_binding_mismatch"):
                ControlStore(pools, settings).check_ready()
        finally:
            pools.close()
    finally:
        foreign_fixture.close()


def test_unsafe_durability_schema_and_database_outage_fail_closed(
    service_fixture: ServiceFixture,
) -> None:
    import json
    from uuid import uuid4

    settings, migrator = service_fixture.provision("faults")
    pools = DatabasePools(settings.database, "agent")
    store = ControlStore(pools, settings)
    operator = create_pool(migrator, 1, control=False)
    try:
        with operator.begin() as connection:
            connection.execute(
                text("UPDATE control.alembic_version SET version_num='future-schema'")
            )
        with pytest.raises(ServiceFault, match="schema_incompatible"):
            store.check_ready()
        with operator.begin() as connection:
            connection.execute(
                text("UPDATE control.alembic_version SET version_num=:revision"),
                {"revision": SCHEMA_REVISION},
            )
        for setting in ("fsync", "full_page_writes"):
            try:
                with service_fixture.connect() as connection:
                    connection.execute(f"ALTER SYSTEM SET {setting}='off'")
                    connection.execute("SELECT pg_reload_conf()")
                deadline = time.monotonic() + 5
                while True:
                    with pools.control.connect() as connection:
                        if connection.exec_driver_sql(f"SHOW {setting}").scalar_one() == "off":
                            break
                    if time.monotonic() >= deadline:
                        pytest.fail("database_setting_change_timeout")
                    time.sleep(0.1)
                with pytest.raises(ServiceFault, match="unsafe_database_durability"):
                    store.check_ready()
            finally:
                with service_fixture.connect() as connection:
                    connection.execute(f"ALTER SYSTEM SET {setting}='on'")
                    connection.execute("SELECT pg_reload_conf()")
        # Fault last: issuer and all service pools also lose their connections.
        with operator.begin() as connection:
            connection.execute(
                text("CREATE TABLE payload.synthetic_counter(revision integer,value integer)")
            )
            connection.execute(text("INSERT INTO payload.synthetic_counter VALUES(0,0)"))
            connection.execute(
                text("GRANT SELECT,UPDATE ON payload.synthetic_counter TO runtime_faults")
            )
        import multiprocessing

        queue = multiprocessing.get_context("spawn").Queue()
        command = {"commandId": str(uuid4()), "expectedRevision": 0}
        body = json.dumps(command).encode()
        command_process(settings, body, queue)
        assert queue.get(timeout=2) == {"revision": 1, "value": 1}
        database = service_fixture.containers[0]
        service_fixture.docker("stop", "--time", "1", database)
        try:
            with pytest.raises(ServiceFault, match="storage_unavailable"):
                store.check_ready()
            command_process(settings, body, queue)
            assert queue.get(timeout=2) == {"fault": "storage_unavailable", "status": 503}
        finally:
            service_fixture.docker("start", database)
        deadline = time.monotonic() + 20
        while True:
            try:
                store.check_ready()
                break
            except ServiceFault:
                if time.monotonic() >= deadline:
                    pytest.fail("restarted_database_unavailable")
                time.sleep(0.2)
        command_process(settings, body, queue)
        assert queue.get(timeout=2) == {"revision": 1, "value": 1}
        queue.close()
        queue.join_thread()
    finally:
        pools.close()
        operator.dispose()


def test_installed_service_shows_each_outage_and_recovers(service_fixture: ServiceFixture) -> None:
    """An operator sees a safe closed state for each lost dependency, then normal work again."""
    import httpx2

    from tools.service_fixture import start_service, wait_for_service_ready

    image = os.environ.get("MYCELIAL_SERVICE_IMAGE")
    if not image:
        pytest.fail("service_image_qualification_required")
    settings, migrator = service_fixture.provision("outage", agent=406)
    operator = create_pool(migrator, 1, control=False)
    container = start_service(service_fixture, settings, image)
    database = service_fixture.containers[0]
    issuer = next(name for name in service_fixture.containers if "identity-idp" in name)

    def health(kind: str) -> tuple[int, str]:
        with httpx2.Client(verify=service_fixture.tls, trust_env=False, timeout=10) as client:
            response = client.get(f"{settings.control_origin}health/{kind}")
        return response.status_code, response.json()["state"]

    def exit_code() -> str:
        """Wait until the service process ends; it must not listen before this."""
        deadline = time.monotonic() + 30
        while (
            service_fixture.docker("inspect", "--format", "{{.State.Running}}", container) == "true"
        ):
            with pytest.raises(httpx2.TransportError):
                health("live")
            if time.monotonic() >= deadline:
                pytest.fail("service_started_without_a_dependency")
            time.sleep(0.2)
        return service_fixture.docker("inspect", "--format", "{{.State.ExitCode}}", container)

    def revision(value: str) -> None:
        with operator.begin() as connection:
            connection.execute(
                text("UPDATE control.alembic_version SET version_num=:value"), {"value": value}
            )

    try:
        assert health("live") == (200, "live")
        assert health("ready") == (200, "ready")

        # Database outage: the process lives, takes no work, and recovers without a restart.
        with service_fixture.disk_faults():
            service_fixture.docker("stop", "--time", "1", database)
            try:
                assert health("live") == (200, "live")
                assert health("ready") == (503, "unavailable")
            finally:
                service_fixture.docker("start", database)
            wait_for_service_ready(service_fixture, settings, container)

        # A schema of another version: the running service stops work, and a start is refused.
        # Only the operator's migration job changes the schema.
        try:
            revision("future-schema")
            assert health("ready") == (503, "unavailable")
            service_fixture.docker("restart", "--time", "1", container)
            assert exit_code() != "0"
        finally:
            revision(SCHEMA_REVISION)
        migrate(migrator)
        service_fixture.docker("start", container)
        wait_for_service_ready(service_fixture, settings, container)

        # No issuer keys: a start is refused until the issuer answers.
        service_fixture.docker("stop", "--time", "1", issuer)
        try:
            service_fixture.docker("restart", "--time", "1", container)
            assert exit_code() != "0"
        finally:
            service_fixture.docker("start", issuer)
        deadline = time.monotonic() + 90
        while True:
            try:
                with httpx2.Client(
                    verify=service_fixture.tls, trust_env=False, timeout=2
                ) as client:
                    if client.get(service_fixture.issuer).status_code == 200:
                        break
            except httpx2.HTTPError:
                pass
            if time.monotonic() >= deadline:
                pytest.fail("restarted_issuer_unavailable")
            time.sleep(0.5)
        service_fixture.docker("start", container)
        wait_for_service_ready(service_fixture, settings, container)

        # A restricted profile without its launcher is not a valid configuration.
        with pytest.raises(ValueError, match="restricted_launcher_configuration_required"):
            ServiceSettings.model_validate({**settings.model_dump(), "profile": "restricted_linux"})
    finally:
        operator.dispose()
        service_fixture.docker("stop", "--time", "1", container)
