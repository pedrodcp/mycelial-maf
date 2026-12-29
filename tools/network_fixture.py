"""Provision a real network authority and independently registered synthetic agents."""

from __future__ import annotations

import secrets
from collections.abc import Iterator
from contextlib import contextmanager
from dataclasses import dataclass, field
from typing import Any
from uuid import UUID, uuid4

import httpx2
from joserfc.jwk import ECKey, RSAKey

from mycelial.identity import (
    IssuerProfile,
    PrincipalIdentity,
    ServiceTokenClient,
    TrustedIssuerKeys,
    create_dpop_proof,
)
from mycelial.identity.human import HumanLogin, ManagementProfile
from mycelial.identity.storage import EphemeralCredentials, NativeCredentials
from mycelial.services.database import create_pool, migrate
from mycelial.services.operator import bootstrap, provision_database
from mycelial.services.records import PrincipalRegistration
from mycelial.services.settings import ServiceSettings
from tools.human_fixture import HUMAN_CLIENT, HUMAN_SUBJECT, BrowserFlow
from tools.identity_fixture import (
    CLIENT_ID,
    SUBJECT,
    client_config,
    fixture_host,
    listen_address,
    origin_port,
    write_private,
)
from tools.service_fixture import ServiceFixture, start_service

NETWORK_AUDIENCE = "mycelial:network:compat"
AGENT_SCOPES = (
    "network:membership:enroll",
    "network:membership:verify",
    "network:directory:publish",
    "network:directory:read",
)
ADMIN_SCOPES = ("openid", "network:membership:admin", "network:membership:verify")
NETWORK_ID = "00000000-0000-4000-8000-000000000400"
ADMIN_ID = "00000000-0000-4000-8000-000000000310"
NETWORK_SERVICE_ID = "00000000-0000-4000-8000-000000000311"
SECOND_SUBJECT = "00000000-0000-4000-8000-000000000211"


@dataclass
class NetworkFixture(ServiceFixture):
    """Exercise exact public roles against real TLS IdP, database and network service."""

    other_key: RSAKey = field(
        default_factory=lambda: RSAKey.generate_key(2048, parameters={"kid": "agent-b-1"}),
        repr=False,
    )
    agent_id: str = "00000000-0000-4000-8000-000000000402"
    owner_id: str = "00000000-0000-4000-8000-000000000401"
    agent_principal_id: str = "00000000-0000-4000-8000-000000000312"
    second_agent_id: str = "00000000-0000-4000-8000-000000000412"
    second_owner_id: str = "00000000-0000-4000-8000-000000000411"
    second_principal_id: str = "00000000-0000-4000-8000-000000000313"

    def configure_realm(self, realm: dict[str, Any]) -> None:
        """Give each client only its registered scope family and the network audience."""
        super().configure_realm(realm)
        second = client_config("agent-b", self.other_key, framework=True)
        second["id"] = "00000000-0000-4000-8000-000000000212"
        realm["clients"].append(second)
        realm["users"].append(
            {
                "id": SECOND_SUBJECT,
                "username": "service-account-agent-b",
                "enabled": True,
                "serviceAccountClientId": "agent-b",
            }
        )
        for scope in (*AGENT_SCOPES, *ADMIN_SCOPES):
            if scope == "openid":
                continue
            if not any(item["name"] == scope for item in realm["clientScopes"]):
                realm["clientScopes"].append(
                    {
                        "name": scope,
                        "protocol": "openid-connect",
                        "attributes": {"include.in.token.scope": "true"},
                    }
                )
        for client in realm["clients"]:
            if client["clientId"] not in {CLIENT_ID, "agent-b", HUMAN_CLIENT}:
                continue
            client["defaultClientScopes"] = [
                scope
                for scope in (ADMIN_SCOPES if client["clientId"] == HUMAN_CLIENT else AGENT_SCOPES)
                if scope != "openid"
            ]
            for mapper in client["protocolMappers"]:
                if mapper["protocolMapper"] == "oidc-audience-mapper":
                    mapper["config"]["included.custom.audience"] = NETWORK_AUDIENCE

    def provision_network(self) -> ServiceSettings:
        """Bootstrap reviewed roles once; enrollment cannot create or modify this registry."""
        suffix = uuid4().hex[:12]
        for file in (f"{suffix}.runtime.password", f"{suffix}.migrator.password"):
            write_private(self.directory / file, secrets.token_urlsafe(32))
        runtime = self.operator_settings().model_copy(
            update={
                "name": f"network_{suffix}",
                "role": f"runtime_{suffix}",
                "password_file": str(self.directory / f"{suffix}.runtime.password"),
            }
        )
        migrator = runtime.model_copy(
            update={
                "role": f"migrator_{suffix}",
                "password_file": str(self.directory / f"{suffix}.migrator.password"),
            }
        )
        provision_database(self.operator_settings(), runtime, migrator)
        migrate(migrator)
        write_private(self.directory / f"{suffix}.key", (self.directory / "tls.key").read_bytes())
        public, control = origin_port(), origin_port()
        while control == public:
            control = origin_port()
        settings = ServiceSettings.model_validate(
            {
                "version": 1,
                "kind": "network",
                "instance_id": NETWORK_ID,
                "network_id": NETWORK_ID,
                "public_origin": f"https://{fixture_host()}:{public}/",
                "control_origin": f"https://{fixture_host()}:{control}/",
                "listen_host": listen_address(),
                "listen_port": public,
                "control_port": control,
                "tls_certificate": str(self.directory / "tls.crt"),
                "tls_private_key": str(self.directory / f"{suffix}.key"),
                "database": runtime.model_dump(),
                "trusts": [
                    {
                        "issuer": self.issuer,
                        "jwks_uri": f"{self.issuer}/protocol/openid-connect/certs",
                        "audiences": [NETWORK_AUDIENCE],
                        "ca_file": str(self.directory / "tls.crt"),
                    }
                ],
            }
        )
        principals = [
            PrincipalRegistration(
                PrincipalIdentity(
                    UUID(ADMIN_ID),
                    self.issuer,
                    HUMAN_SUBJECT,
                    HUMAN_CLIENT,
                    "network_admin",
                    frozenset(ADMIN_SCOPES),
                ),
                network_id=UUID(NETWORK_ID),
            ),
            PrincipalRegistration(
                PrincipalIdentity(
                    UUID(NETWORK_SERVICE_ID),
                    self.issuer,
                    "network-service",
                    "network-service",
                    "network_service",
                    frozenset({"network:membership:publish"}),
                ),
                network_id=UUID(NETWORK_ID),
            ),
        ]
        for principal, agent, owner, subject, client in (
            (self.agent_principal_id, self.agent_id, self.owner_id, SUBJECT, CLIENT_ID),
            (
                self.second_principal_id,
                self.second_agent_id,
                self.second_owner_id,
                SECOND_SUBJECT,
                "agent-b",
            ),
        ):
            principals.append(
                PrincipalRegistration(
                    PrincipalIdentity(
                        UUID(principal),
                        self.issuer,
                        subject,
                        client,
                        "agent",
                        frozenset(AGENT_SCOPES),
                    ),
                    UUID(owner),
                    UUID(agent),
                    UUID(NETWORK_ID),
                )
            )
        engine = create_pool(migrator, 1, control=False)
        try:
            bootstrap(
                engine,
                settings,
                principals,
                runtime_role=runtime.role,
                administrator_id=UUID(ADMIN_ID),
                network_service_id=UUID(NETWORK_SERVICE_ID),
            )
        finally:
            engine.dispose()
        self._start_disk_monitor(migrator)
        return settings

    def run_network(self, settings: ServiceSettings, image: str) -> str:
        """Start the same hardened service entry point used by operators."""
        return start_service(self, settings, image)

    def admin_profile(self) -> ManagementProfile:
        """Describe the real MFA client as the sole registered network administrator."""
        issuer = IssuerProfile(
            self.issuer,
            f"{self.issuer}/protocol/openid-connect/certs",
            frozenset({NETWORK_AUDIENCE}),
        )
        principal = PrincipalIdentity(
            UUID(ADMIN_ID),
            self.issuer,
            HUMAN_SUBJECT,
            HUMAN_CLIENT,
            "network_admin",
            frozenset(ADMIN_SCOPES),
        )
        return ManagementProfile(
            issuer,
            principal,
            f"{self.issuer}/protocol/openid-connect/auth",
            f"{self.issuer}/protocol/openid-connect/token",
            f"{self.issuer}/protocol/openid-connect/revoke",
            frozenset(ADMIN_SCOPES),
        )

    @contextmanager
    def admin_login(self, *, native: bool = False) -> Iterator[HumanLogin]:
        """Exercise actual MFA forms and optionally the protected native CLI session."""
        profile = self.admin_profile()
        keys = TrustedIssuerKeys(profile.issuer, tls=self.tls)
        credentials = NativeCredentials(profile.binding) if native else EphemeralCredentials()
        login = HumanLogin(profile, keys, credentials, tls=self.tls)
        browser = BrowserFlow(self)
        try:
            attempt = login.begin("http://127.0.0.1:42817/callback")
            callback = browser.authorize(attempt.authorization_url)
            if callback is None:
                raise RuntimeError("fixture_admin_callback_missing")
            login.complete(attempt, callback)
            yield login
        finally:
            login.logout()
            login.close()
            keys.close()
            browser.close()

    def admin_request(
        self,
        client: httpx2.Client,
        settings: ServiceSettings,
        login: HumanLogin,
        method: str,
        suffix: str,
        body: dict[str, Any] | None = None,
    ) -> httpx2.Response:
        """Send administrator commands through the actual reserved control listener."""
        token = login.refresh()
        uri = f"{settings.control_origin}v1/networks/{settings.network_id}/{suffix}"
        return client.request(
            method,
            uri,
            json=body,
            headers={
                "Authorization": f"DPoP {token.value}",
                "DPoP": login.proof(token, method, uri),
            },
        )

    def agent_request(
        self,
        client: httpx2.Client,
        settings: ServiceSettings,
        method: str,
        suffix: str,
        body: dict[str, Any] | None = None,
        *,
        second: bool = False,
    ) -> httpx2.Response:
        """Use a real fresh service token/proof with no direct database verification."""
        key = ECKey.generate_key("P-256")
        tokens = ServiceTokenClient(
            "agent-b" if second else CLIENT_ID,
            f"{self.issuer}/protocol/openid-connect/token",
            self.other_key if second else self.service_key,
            key,
            tls=self.tls,
        )
        try:
            token = tokens.fetch_token(" ".join(AGENT_SCOPES))
            uri = f"{settings.public_origin}v1/networks/{settings.network_id}/{suffix}"
            headers = {
                "Authorization": f"DPoP {token.value}",
                "DPoP": create_dpop_proof(key, method, uri, access_token=token.value),
            }
            return client.request(method, uri, json=body, headers=headers)
        finally:
            tokens.close()
