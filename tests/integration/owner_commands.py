"""Run the installed ``mycelial`` command as an owner who signs in with a browser."""

from __future__ import annotations

import json
import os
import subprocess
import sys
import time
from collections.abc import Iterator, Sequence
from concurrent.futures import ThreadPoolExecutor
from contextlib import contextmanager
from pathlib import Path
from typing import Any
from uuid import uuid4

import httpx2
from sqlalchemy import Engine, text

from mycelial.services.settings import ServiceSettings
from tests.integration.test_disclosure_postgres import realm_scope
from tools.human_fixture import (
    HUMAN_AUDIENCE,
    HUMAN_CLIENT_UUID,
    HUMAN_SUBJECT,
    BrowserFlow,
    HumanIdentityFixture,
)

# The command opens this program as its browser. It only hands the address to the test.
BROWSER = "import sys; from pathlib import Path; Path(sys.argv[1]).write_text(sys.argv[2])"


class OwnerCommands:
    """One stored owner sign-in and the public options for one agent."""

    def __init__(
        self,
        fixture: HumanIdentityFixture,
        settings: ServiceSettings,
        directory: Path,
        client: str,
        scopes: Sequence[str],
    ) -> None:
        """Write the public profile; nobody is signed in before ``sign_in``."""
        self.fixture = fixture
        self.profile = directory / f"owner-{uuid4().hex}.json"
        connect = f"{fixture.issuer}/protocol/openid-connect"
        self.profile.write_text(
            json.dumps(
                {
                    "issuer": fixture.issuer,
                    "jwks_uri": f"{connect}/certs",
                    "audiences": [HUMAN_AUDIENCE],
                    "principal_id": HUMAN_SUBJECT,
                    "subject": HUMAN_SUBJECT,
                    "client_id": client,
                    "kind": "owner_human",
                    "scopes": sorted({"openid", *scopes}),
                    "authorization_endpoint": f"{connect}/auth",
                    "token_endpoint": f"{connect}/token",
                    "revocation_endpoint": f"{connect}/revoke",
                }
            )
        )
        self.sign_in_options = [
            "--profile",
            str(self.profile),
            "--ca-file",
            str(fixture.directory / "tls.crt"),
        ]
        self.options = [
            *self.sign_in_options,
            "--url",
            settings.control_origin,
            "--agent-id",
            settings.instance_id,
            "--json",
        ]

    def process(
        self, words: str, *arguments: object, **environment: str
    ) -> subprocess.CompletedProcess[str]:
        """Run one command to its end, with no credential in its arguments."""
        return subprocess.run(
            [sys.executable, "-m", "mycelial", *words.split(), *map(str, arguments)],
            capture_output=True,
            text=True,
            timeout=60,
            check=False,
            env={**os.environ, **environment},
        )

    def run(self, words: str, *arguments: object) -> dict[str, Any]:
        """Return the JSON answer of a command that must succeed."""
        done = self.process(words, *self.options, *arguments)
        assert done.returncode == 0 and done.stderr == "", (words, done.returncode, done.stderr)
        value = json.loads(done.stdout)
        assert isinstance(value, dict)
        return value

    def sign_in(self) -> None:
        """Do the complete ``auth login``: password, second factor and local callback."""
        script = self.profile.with_suffix(".py")
        script.write_text(BROWSER)
        address = self.profile.with_suffix(".url")
        browser = BrowserFlow(self.fixture)
        try:
            with ThreadPoolExecutor(max_workers=1) as pool:
                pending = pool.submit(
                    self.process,
                    "auth login",
                    *self.sign_in_options,
                    BROWSER=f"{sys.executable} {script} {address} %s",
                )
                until = time.monotonic() + 30
                while not (address.exists() and address.read_text()) and not pending.done():
                    assert time.monotonic() < until, "sign_in_address_missing"
                    time.sleep(0.05)
                if not pending.done():
                    callback = browser.authorize(address.read_text())
                    assert callback is not None
                    with httpx2.Client(trust_env=False, timeout=10) as local:
                        assert local.get(callback).status_code == 200
                done = pending.result(timeout=60)
            assert done.returncode == 0, done.stderr
            assert done.stdout.startswith("Authenticated.")
        finally:
            browser.close()
            address.unlink(missing_ok=True)

    def sign_out(self) -> None:
        """Remove the local session and revoke it at the issuer."""
        done = self.process("auth logout", *self.sign_in_options)
        assert (done.returncode, done.stdout) == (0, "Local session removed: revoked.\n")


def owner_client(fixture: HumanIdentityFixture, scopes: Sequence[str]) -> str:
    """Register a client for owner commands; some fixtures keep theirs for the network."""
    client = fixture.operator_request("GET", f"/clients/{HUMAN_CLIENT_UUID}")
    name = "owner-commands-" + uuid4().hex
    client.update(id=str(uuid4()), clientId=name)
    client.update(defaultClientScopes=[], optionalClientScopes=[])
    for mapper in client["protocolMappers"]:
        del mapper["id"]
        if mapper["protocolMapper"] == "oidc-audience-mapper":
            mapper["config"]["included.custom.audience"] = HUMAN_AUDIENCE
    fixture.operator_request("POST", "/clients", client)
    for scope in scopes:
        fixture.operator_request(
            "PUT",
            f"/clients/{client['id']}/optional-client-scopes/{realm_scope(fixture, scope)}",
        )
    return name


def register(operator: Engine, principal: dict[str, Any]) -> None:
    """Write the rights of one registered person."""
    with operator.begin() as connection:
        connection.execute(
            text(
                "UPDATE control.principals SET enabled=:enabled,scopes=:scopes,"
                "client_id=:client_id WHERE principal_id=:principal_id"
            ),
            principal,
        )


@contextmanager
def owner_commands(
    fixture: HumanIdentityFixture,
    operator: Engine,
    settings: ServiceSettings,
    directory: Path,
    *scopes: str,
) -> Iterator[OwnerCommands]:
    """Give the fixture's human these rights at one agent, then sign in and out."""
    client = owner_client(fixture, scopes)
    with operator.begin() as connection:
        before = dict(
            connection.execute(
                text(
                    "SELECT principal_id,enabled,scopes,client_id FROM control.principals "
                    "WHERE subject=:subject AND kind='owner_human'"
                ),
                {"subject": HUMAN_SUBJECT},
            )
            .mappings()
            .one()
        )
    given = {"enabled": True, "scopes": sorted({"openid", *scopes}), "client_id": client}
    commands = OwnerCommands(fixture, settings, directory, client, scopes)
    try:
        register(operator, before | given)
        commands.sign_in()
        try:
            yield commands
        finally:
            commands.sign_out()
    finally:
        # The test that owns this environment can use the same person for its own steps.
        register(operator, before)
