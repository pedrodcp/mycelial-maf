"""Provision disposable Linux-only Keycloak/PostgreSQL compatibility fixtures.

This is an operator test harness, not a deployment or worker-isolation profile.
It uses only pinned images, loopback listeners and generated disposable secrets.
Never print environment files, raw tokens, private keys or container logs.
"""

from __future__ import annotations

import json
import os
import platform
import re
import secrets
import shutil
import socket
import ssl
import subprocess
import tempfile
import time
from dataclasses import dataclass, field
from datetime import UTC, datetime, timedelta
from pathlib import Path
from typing import Any, ClassVar
from uuid import uuid4

import httpx2
import psycopg
from cryptography import x509
from cryptography.hazmat.primitives import hashes, serialization
from cryptography.hazmat.primitives.asymmetric import rsa
from cryptography.x509.oid import NameOID
from joserfc.jwk import RSAKey
from psycopg import sql
from sqlalchemy import URL, Engine, create_engine

from mycelial.identity import create_client_assertion
from tools.keycloak_provider import optimized_issuer_image
from tools.native_host import NativeHost, process_mode

ROOT = Path(__file__).resolve().parents[1]
REALM = "mycelial-identity-compat"
CLIENT_ID = "agent-a"
SUBJECT = "00000000-0000-4000-8000-000000000201"
CLIENT_UUID = "00000000-0000-4000-8000-000000000202"
SCOPE = "peer:work:request"
ADMIN_API_SCOPE = "kc-admin-api"
AUDIENCE = "mycelial:peers:compat"
DATABASE_MEMORY_VARIABLE = "MYCELIAL_FIXTURE_DATABASE_MIB"
HOST_VARIABLE = "MYCELIAL_FIXTURE_HOST"
PORTS_VARIABLE = "MYCELIAL_FIXTURE_PORTS"
_ORIGIN_PORTS: set[int] = set()


def real_services_host() -> bool:
    """Tell if this host can run the real services: Linux, or host processes by choice."""
    return platform.system() == "Linux" or process_mode()


def database_memory() -> str:
    """Bound disposable database memory independently of production deployment sizing.

    Multi-database component cohorts may outgrow the default 256 MiB cap.
    An explicit local test override may select 512 MiB or 1 GiB; it changes no
    product deadline, database privilege or default fixture resource limit.
    """
    value = os.environ.get(DATABASE_MEMORY_VARIABLE, "256")
    if value not in {"256", "512", "1024"}:
        raise ValueError(f"{DATABASE_MEMORY_VARIABLE} must be 256, 512 or 1024")
    return f"{value}m"


def available_port() -> int:
    """Select a loopback port; a later bind collision fails fixture startup."""
    with socket.socket() as listener:
        listener.bind(("127.0.0.1", 0))
        return int(listener.getsockname()[1])


def fixture_host() -> str:
    """Return the name of this host in origins and certificates: localhost by default.

    A test with two hosts gives each host its own name. Its issuer and services then
    listen on all interfaces, so the operator must limit the ports with a firewall.
    """
    value = os.environ.get(HOST_VARIABLE, "localhost")
    if len(value) > 253 or not re.fullmatch(r"[a-z0-9]([a-z0-9-]*[a-z0-9])?(\.[a-z0-9-]+)*", value):
        raise ValueError(f"{HOST_VARIABLE} must be a lower-case host name")
    return value


def listen_address() -> str:
    """Listen on loopback unless this host has a name for another host."""
    return "127.0.0.1" if fixture_host() == "localhost" else "0.0.0.0"  # noqa: S104


def origin_port() -> int:
    """Select a port for an HTTPS origin, from the range that the operator opened."""
    value = os.environ.get(PORTS_VARIABLE)
    if value is None:
        return available_port()
    matched = re.fullmatch(r"([0-9]{4,5})-([0-9]{4,5})", value)
    if matched is None or not 1024 <= int(matched[1]) <= int(matched[2]) <= 65535:
        raise ValueError(f"{PORTS_VARIABLE} must be a range such as 42000-42019")
    for port in range(int(matched[1]), int(matched[2]) + 1):
        if port in _ORIGIN_PORTS:
            continue
        with socket.socket() as listener:
            try:
                # This fails too when a program uses the port on all interfaces.
                listener.bind(("127.0.0.1", port))
            except OSError:
                continue
        _ORIGIN_PORTS.add(port)
        return port
    raise RuntimeError("fixture_origin_ports_used")


def pinned_image(name: str) -> str:
    """Select the committed immutable manifest matching the Linux host."""
    architecture = {"x86_64": "amd64", "aarch64": "arm64"}.get(platform.machine())
    lock = json.loads((ROOT / "docs/toolchain/images.lock.json").read_text())
    for record in lock["images"][name]:
        if record["platform"]["architecture"] == architecture:
            return str(record["reference"])
    raise RuntimeError("unsupported_fixture_architecture")


def write_private(path: Path, content: str | bytes, *, group_read: bool = False) -> None:
    """Create a new secret file atomically, readable only by its intended user/group."""
    mode = 0o640 if group_read else 0o600
    descriptor = os.open(path, os.O_CREAT | os.O_EXCL | os.O_WRONLY, mode)
    with os.fdopen(descriptor, "wb") as stream:
        stream.write(content.encode() if isinstance(content, str) else content)


def create_tls_files(directory: Path) -> ssl.SSLContext:
    """Generate a one-day TLS identity for this host and an explicitly trusted context."""
    key = rsa.generate_private_key(public_exponent=65537, key_size=3072)
    # Clients check the alternative name. A distinct common name lets one client trust
    # the authorities of several owners at the same time.
    name = x509.Name([x509.NameAttribute(NameOID.COMMON_NAME, f"localhost {uuid4().hex[:12]}")])
    names = [x509.DNSName(value) for value in dict.fromkeys(("localhost", fixture_host()))]
    now = datetime.now(UTC)
    certificate = (
        x509.CertificateBuilder()
        .subject_name(name)
        .issuer_name(name)
        .public_key(key.public_key())
        .serial_number(x509.random_serial_number())
        .not_valid_before(now - timedelta(minutes=1))
        .not_valid_after(now + timedelta(days=1))
        .add_extension(x509.SubjectAlternativeName(names), critical=False)
        .add_extension(x509.BasicConstraints(ca=True, path_length=0), critical=True)
        .sign(key, hashes.SHA256())
    )
    (directory / "tls.crt").write_bytes(certificate.public_bytes(serialization.Encoding.PEM))
    write_private(
        directory / "tls.key",
        key.private_bytes(
            serialization.Encoding.PEM,
            serialization.PrivateFormat.PKCS8,
            serialization.NoEncryption(),
        ),
        group_read=True,
    )
    return ssl.create_default_context(cafile=directory / "tls.crt")


def client_config(client_id: str, key: RSAKey, *, framework: bool) -> dict[str, Any]:
    """Register a signed-JWT client; framework clients require sender-bound tokens."""
    attributes = {
        "use.jwks.url": "false",
        "use.jwks.string": "true",
        "jwks.string": json.dumps({"keys": [key.as_dict(alg="RS256", use="sig")]}),
        "token.endpoint.auth.signing.alg": "RS256",
        # The required provider enforces exp-iat <=30. A 60s vendor replay-cache
        # cap retains every otherwise-valid assertion including up to 5s skew.
        "token.endpoint.auth.signing.max.exp": "60",
        "access.token.signed.response.alg": "RS256",
        "dpop.bound.access.tokens": str(framework).lower(),
    }
    mappers = []
    if framework:
        mappers = [
            {
                "name": "access-purpose-only",
                "protocol": "openid-connect",
                "protocolMapper": "oidc-hardcoded-claim-mapper",
                "config": {
                    "claim.name": "mycelial_token_use",
                    "claim.value": "access",
                    "jsonType.label": "String",
                    "access.token.claim": "true",
                    "id.token.claim": "false",
                    "userinfo.token.claim": "false",
                },
            },
            {
                "name": "exact-api-audience",
                "protocol": "openid-connect",
                "protocolMapper": "oidc-audience-mapper",
                "config": {
                    "included.custom.audience": AUDIENCE,
                    "access.token.claim": "true",
                    "id.token.claim": "false",
                },
            },
        ]
    else:
        # This isolated fixture operator is not a framework principal or network admin.
        mappers = [
            {
                "name": "fixture-management-roles",
                "protocol": "openid-connect",
                "protocolMapper": "oidc-usermodel-client-role-mapper",
                "config": {
                    "claim.name": "resource_access.realm-management.roles",
                    "usermodel.clientRoleMapping.clientId": "realm-management",
                    "jsonType.label": "String",
                    "multivalued": "true",
                    "access.token.claim": "true",
                    "id.token.claim": "false",
                },
            }
        ]
    return {
        "id": CLIENT_UUID if framework else "00000000-0000-4000-8000-000000000203",
        "clientId": client_id,
        "enabled": True,
        "protocol": "openid-connect",
        "clientAuthenticatorType": "mycelial-strict-private-key-jwt",
        "publicClient": False,
        "standardFlowEnabled": False,
        "implicitFlowEnabled": False,
        "directAccessGrantsEnabled": False,
        "serviceAccountsEnabled": True,
        "fullScopeAllowed": not framework,
        # Keycloak's admin API accepts only tokens issued for it through this scope.
        "defaultClientScopes": [SCOPE] if framework else [ADMIN_API_SCOPE],
        "optionalClientScopes": [],
        "attributes": attributes,
        "protocolMappers": mappers,
    }


@dataclass
class IdentityFixture:
    """Own only this invocation's containers, keys and private temporary files."""

    # A larger test topology can give its issuer more memory.
    issuer_memory: ClassVar[str] = "1g"

    directory: Path
    engine: str
    service_key: RSAKey = field(repr=False)
    operator_key: RSAKey = field(repr=False)
    tls: ssl.SSLContext = field(repr=False)
    issuer_port: int
    database_port: int
    database_password: str = field(repr=False)
    issuer_database_password: str = field(repr=False)
    replay_password: str = field(repr=False)
    containers: list[str] = field(default_factory=list, repr=False)
    # Named volumes only: ``rm --volumes`` removes anonymous volumes alone.
    volumes: list[str] = field(default_factory=list, repr=False)
    # Optimized issuer image booted by this fixture; set by start_issuer.
    issuer_image: str = field(default="", repr=False)
    # Set only in process mode: the same fixture without a container engine.
    native: NativeHost | None = field(default=None, repr=False)

    @property
    def mount(self) -> str:
        """Return the path at which the issuer reads this fixture's files."""
        return "/fixtures" if self.native is None else str(self.directory)

    @property
    def issuer(self) -> str:
        """Return the exact TLS issuer configured in this fixture."""
        return f"https://{fixture_host()}:{self.issuer_port}/realms/{REALM}"

    def docker(self, *arguments: str, timeout: int = 120) -> str:
        """Run an operator command without shell interpolation or secret output."""
        if self.native is not None:
            return self.native.command(*arguments)
        result = subprocess.run(
            [self.engine, *arguments], capture_output=True, text=True, timeout=timeout, check=False
        )
        if result.returncode:
            raise RuntimeError("fixture_container_command_failed")
        return result.stdout.strip()

    def connect(self, *, database: str = "postgres") -> psycopg.Connection[Any]:
        """Open the fixture operator's loopback database connection."""
        return psycopg.connect(
            host="127.0.0.1",
            port=self.database_port,
            user="fixture_admin",
            password=self.database_password,
            dbname=database,
            connect_timeout=2,
            autocommit=True,
        )

    def close(self) -> None:
        """Remove only the containers and files generated by this invocation."""
        failures = []
        for container in reversed(self.containers):
            try:
                self.docker("rm", "--force", "--volumes", container, timeout=30)
            except RuntimeError, subprocess.TimeoutExpired:
                failures.append(container)
        for volume in reversed(self.volumes):
            try:
                self.docker("volume", "rm", volume, timeout=30)
            except RuntimeError, subprocess.TimeoutExpired:
                failures.append(volume)
        if self.native is not None:
            self.native.close()
        shutil.rmtree(self.directory)
        if failures:
            raise RuntimeError("fixture_cleanup_failed")

    @classmethod
    def start(cls) -> IdentityFixture:
        """Create the real issuer and durable database or fail explicitly."""
        if not real_services_host():
            raise RuntimeError("identity_fixture_requires_linux_host_networking")
        engine = "" if process_mode() else shutil.which("docker")
        if engine is None:
            raise RuntimeError("identity_fixture_requires_container_engine")
        directory = Path(tempfile.mkdtemp(prefix="mycelial-identity-")).resolve()
        directory.chmod(0o750)
        fixture = cls(
            directory=directory,
            engine=engine,
            service_key=RSAKey.generate_key(2048, parameters={"kid": "client-a-1"}),
            operator_key=RSAKey.generate_key(2048, parameters={"kid": "fixture-operator-1"}),
            tls=create_tls_files(directory),
            issuer_port=origin_port(),
            database_port=available_port(),
            database_password=secrets.token_urlsafe(32),
            issuer_database_password=secrets.token_urlsafe(32),
            replay_password=secrets.token_urlsafe(32),
            native=NativeHost(directory) if process_mode() else None,
        )
        try:
            fixture.start_database()
            fixture.start_issuer()
        except Exception as error:
            fixture.describe_failed_start(error)
            fixture.close()
            raise RuntimeError("identity_fixture_start_failed") from None
        return fixture

    def describe_failed_start(self, error: Exception) -> None:
        """Print the failed step and each container's state, but no log or command."""
        # The messages of RuntimeError are fixed names in this module. Others can hold paths.
        cause = str(error) if type(error) is RuntimeError else type(error).__name__
        print(f"fixture start failed: {cause}", flush=True)
        for container in self.containers:
            try:
                state = self.docker(
                    "inspect",
                    "--format",
                    "{{.State.Status}} exit={{.State.ExitCode}} memory={{.State.OOMKilled}} "
                    "started={{.State.StartedAt}}",
                    container,
                    timeout=10,
                )
            except RuntimeError, subprocess.TimeoutExpired:
                state = "no state"
            print(f"fixture container {container.rsplit('-', 1)[0]}: {state}", flush=True)

    def start_database(self) -> None:
        """Provision an ephemeral PostgreSQL server and a distinct issuer DB role."""
        name = f"mycelial-identity-pg-{uuid4().hex}"
        self.containers.append(name)
        if self.native is None:
            self._run_database(name)
        else:
            self.native.start_database(
                name, self.database_port, "fixture_admin", self.database_password
            )
        self._prepare_database()

    def _run_database(self, name: str) -> None:
        """Start the pinned database image with a bounded size."""
        write_private(
            self.directory / "postgres.env",
            f"POSTGRES_USER=fixture_admin\nPOSTGRES_PASSWORD={self.database_password}\n",
        )
        self.docker(
            "run",
            "--detach",
            "--name",
            name,
            "--publish",
            f"127.0.0.1:{self.database_port}:5432",
            "--memory",
            database_memory(),
            "--cpus",
            "1",
            "--pids-limit",
            "128",
            "--env-file",
            str(self.directory / "postgres.env"),
            pinned_image("postgres:17.12-bookworm"),
        )

    def _prepare_database(self) -> None:
        """Wait for the server, then add the issuer's and the replay store's roles."""
        deadline = time.monotonic() + 60
        while True:
            try:
                with self.connect() as connection:
                    connection.execute(
                        sql.SQL("CREATE ROLE keycloak_fixture LOGIN PASSWORD {}").format(
                            sql.Literal(self.issuer_database_password)
                        )
                    )
                    connection.execute("CREATE DATABASE keycloak_fixture OWNER keycloak_fixture")
                    connection.execute(
                        sql.SQL("CREATE ROLE fixture_replay LOGIN PASSWORD {}").format(
                            sql.Literal(self.replay_password)
                        )
                    )
                    connection.execute("CREATE DATABASE identity_replay")
                with self.connect(database="identity_replay") as connection:
                    connection.execute((ROOT / "tools/identity_schema.sql").read_text())
                    connection.execute("GRANT USAGE ON SCHEMA control TO fixture_replay")
                    connection.execute(
                        "GRANT SELECT, INSERT ON control.proof_replay TO fixture_replay"
                    )
                break
            except psycopg.OperationalError:
                if time.monotonic() >= deadline:
                    raise RuntimeError("fixture_database_not_ready") from None
                time.sleep(1)

    def replay_engine(self) -> Engine:
        """Give verifiers a one-slot pool and a DML-only replay role, never the fixture operator."""
        return create_engine(
            self.replay_url(),
            pool_size=1,
            max_overflow=0,
            pool_timeout=1,
            pool_pre_ping=True,
            connect_args={
                "connect_timeout": 1,
                "options": "-c statement_timeout=1000 -c lock_timeout=1000 "
                "-c idle_in_transaction_session_timeout=5000",
            },
        )

    def replay_url(self) -> URL:
        """Keep password material in a URL object whose normal representation masks it."""
        return URL.create(
            "postgresql+psycopg",
            username="fixture_replay",
            password=self.replay_password,
            host="127.0.0.1",
            port=self.database_port,
            database="identity_replay",
        )

    def operator_request(self, method: str, path: str, data: dict[str, Any] | None = None) -> Any:
        """Perform fixture-only issuer administration using a distinct signed-JWT client."""
        endpoint = f"{self.issuer}/protocol/openid-connect/token"
        with httpx2.Client(verify=self.tls, trust_env=False, timeout=5) as client:
            response = client.post(
                endpoint,
                data={
                    "grant_type": "client_credentials",
                    "client_id": "fixture-operator",
                    "client_assertion_type": (
                        "urn:ietf:params:oauth:client-assertion-type:jwt-bearer"
                    ),
                    "client_assertion": create_client_assertion(
                        "fixture-operator", endpoint, self.operator_key
                    ),
                },
            )
            if response.status_code != 200:
                raise RuntimeError(f"fixture_operator_auth_failed_{response.status_code}")
            token = response.json()["access_token"]
            response = client.request(
                method,
                f"https://{fixture_host()}:{self.issuer_port}/admin/realms/{REALM}{path}",
                headers={"Authorization": f"Bearer {token}"},
                json=data,
            )
            if not 200 <= response.status_code < 300:
                raise RuntimeError(f"fixture_operator_request_failed_{response.status_code}")
            return response.json() if response.content else None

    def configure_realm(self, realm: dict[str, Any]) -> None:
        """Allow a separately scoped compatibility harness to add its client profile."""

    def start_issuer(self) -> None:
        """Import an exact realm/client profile without password-grant clients."""
        realm = {
            "realm": REALM,
            "enabled": True,
            "sslRequired": "all",
            # Keycloak reads its clock once for `iat` and again for `exp`. A realm at
            # the 300-second limit can thus issue a 301-second token, which we refuse.
            "accessTokenLifespan": 295,
            "clientAuthenticationFlow": "mycelial-client-authentication",
            "authenticationFlows": [
                {
                    "alias": "mycelial-client-authentication",
                    "providerId": "client-flow",
                    "topLevel": True,
                    "builtIn": False,
                    "authenticationExecutions": [
                        {
                            "authenticator": "client-secret",
                            "requirement": "ALTERNATIVE",
                            "priority": 10,
                            "userSetupAllowed": False,
                        },
                        {
                            "authenticator": "mycelial-strict-private-key-jwt",
                            "requirement": "ALTERNATIVE",
                            "priority": 20,
                            "userSetupAllowed": False,
                        },
                    ],
                }
            ],
            "defaultDefaultClientScopes": [],
            "defaultOptionalClientScopes": [],
            "clientScopes": [
                {
                    "name": SCOPE,
                    "protocol": "openid-connect",
                    "attributes": {"include.in.token.scope": "true"},
                },
                # An import with explicit scopes creates no built-in ones. Only the
                # fixture operator gets this scope; framework clients never do.
                {
                    "name": ADMIN_API_SCOPE,
                    "protocol": "openid-connect",
                    "attributes": {"include.in.token.scope": "true"},
                    "protocolMappers": [
                        {
                            "name": "admin-api-audience",
                            "protocol": "openid-connect",
                            "protocolMapper": "oidc-admin-api-audience-mapper",
                            "config": {"access.token.claim": "true"},
                        }
                    ],
                },
            ],
            "clients": [
                client_config(CLIENT_ID, self.service_key, framework=True),
                client_config("fixture-operator", self.operator_key, framework=False),
            ],
            "users": [
                {
                    "id": SUBJECT,
                    "username": f"service-account-{CLIENT_ID}",
                    "enabled": True,
                    "serviceAccountClientId": CLIENT_ID,
                },
                {
                    "username": "service-account-fixture-operator",
                    "enabled": True,
                    "serviceAccountClientId": "fixture-operator",
                    "clientRoles": {"realm-management": ["realm-admin"]},
                },
            ],
        }
        self.configure_realm(realm)
        write_private(self.directory / "realm.json", json.dumps(realm), group_read=True)
        write_private(
            self.directory / "keycloak.env",
            "KC_DB=postgres\nKC_DB_USERNAME=keycloak_fixture\n"
            f"KC_DB_PASSWORD={self.issuer_database_password}\n"
            f"KC_DB_URL=jdbc:postgresql://127.0.0.1:{self.database_port}/keycloak_fixture\n",
        )
        if self.native is None:
            self.issuer_image = optimized_issuer_image(
                pinned_image("quay.io/keycloak/keycloak:26.8.4"), self.docker, self.containers
            )
        else:
            self.issuer_image = self.native.prepare_issuer()
        self.launch_issuer(self.issuer_image)

    def launch_issuer(
        self,
        image: str,
        *,
        environment: Path | None = None,
        configuration: str | None = None,
    ) -> None:
        """Run the pinned issuer after an explicit bootstrap or runtime configuration phase.

        ``image`` is the optimized image from ``optimized_issuer_image``: the strict
        provider is installed and Keycloak's build step has already run, so the
        container starts with ``--optimized`` instead of rebuilding on every boot.
        """
        name = f"mycelial-identity-idp-{uuid4().hex}"
        self.containers.append(name)
        environment = environment or self.directory / "keycloak.env"
        arguments = [
            *([f"--config-file={configuration}"] if configuration else []),
            "start",
            "--optimized",
            "--import-realm",
            "--http-enabled=false",
            f"--http-host={listen_address()}",
            f"--https-port={self.issuer_port}",
            f"--hostname=https://{fixture_host()}:{self.issuer_port}",
            f"--https-certificate-file={self.mount}/tls.crt",
            f"--https-certificate-key-file={self.mount}/tls.key",
            "--log-level=error",
        ]
        if self.native is not None:
            self.native.launch_issuer(name, environment, arguments)
        else:
            self._run_issuer(name, image, environment, arguments)
        self._wait_for_issuer()

    def _run_issuer(self, name: str, image: str, environment: Path, arguments: list[str]) -> None:
        """Start the issuer image with bounded resources and read-only files."""
        self.docker(
            "run",
            "--detach",
            "--name",
            name,
            "--network",
            "host",
            "--memory",
            self.issuer_memory,
            "--cpus",
            "2",
            "--pids-limit",
            "256",
            "--group-add",
            str(os.getgid()),
            "--volume",
            f"{self.directory}:/fixtures:ro",
            "--volume",
            f"{self.directory / 'realm.json'}:/opt/keycloak/data/import/realm.json:ro",
            "--env-file",
            str(environment),
            image,
            *arguments,
        )

    def _wait_for_issuer(self) -> None:
        """Wait until the issuer answers over its trusted certificate."""
        deadline = time.monotonic() + 180
        with httpx2.Client(verify=self.tls, trust_env=False, timeout=2) as client:
            while True:
                try:
                    response = client.get(f"{self.issuer}/.well-known/openid-configuration")
                    if response.status_code == 200:
                        return
                except httpx2.HTTPError:
                    pass
                if time.monotonic() >= deadline:
                    raise RuntimeError("fixture_issuer_not_ready")
                time.sleep(1)
