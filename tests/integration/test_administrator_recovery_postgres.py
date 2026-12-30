"""Recover the only administrator of a real network after a loss, with attacks and a crash."""

from __future__ import annotations

import copy
import json
import os
import secrets
import signal
import subprocess
import sys
import time
from collections.abc import Iterator
from concurrent.futures import ThreadPoolExecutor
from contextlib import contextmanager
from pathlib import Path
from typing import Any
from uuid import UUID, uuid4

import httpx2
import pytest
from sqlalchemy import Engine, text
from sqlalchemy.exc import DBAPIError

from mycelial.services.database import create_pool
from mycelial.services.settings import DatabaseSettings, ServiceSettings
from tools.human_fixture import HUMAN_CLIENT, HUMAN_SUBJECT, BrowserFlow
from tools.identity_fixture import real_services_host
from tools.native_host import process_mode
from tools.network_fixture import ADMIN_ID, ADMIN_SCOPES, NETWORK_AUDIENCE, NetworkFixture
from tools.restore_successor_fixture import write_settings
from tools.service_fixture import wait_for_service_ready

pytestmark = [
    pytest.mark.acceptance("A61", "A82"),
    pytest.mark.skipif(
        os.environ.get("MYCELIAL_DIRECTORY_INTEGRATION") != "1" or not real_services_host(),
        reason="requires explicit real network PostgreSQL/Keycloak qualification",
    ),
    pytest.mark.skipif(process_mode(), reason="a refused start needs a container"),
]
# The command opens this program as its browser. It only hands the address to the test.
BROWSER = "import sys; from pathlib import Path; Path(sys.argv[1]).write_text(sys.argv[2])"


class Recovery:
    """Run the operator's command against one real network and its issuer."""

    def __init__(self, fixture: NetworkFixture, path: Path) -> None:
        self.fixture, self.path = fixture, path
        self.settings = fixture.provision_network()
        self.container = fixture.run_network(self.settings, os.environ["MYCELIAL_SERVICE_IMAGE"])
        self.migrator = self._migrator(self.settings)
        write_settings(path / "migrator.toml", self.migrator)
        write_settings(path / "network.toml", self.settings)
        self.new_person = copy.copy(fixture)
        self.new_person.human_username = "replacement-human"
        self.new_person.human_password = secrets.token_urlsafe(32)
        self.new_person.otp_secret = secrets.token_hex(20)
        self.new_person._last_otp_counter = -1
        self.new_id = str(uuid4())
        self.new_subject = self._register()

    def _migrator(self, settings: ServiceSettings) -> DatabaseSettings:
        suffix = settings.database.name.removeprefix("network_")
        return settings.database.model_copy(
            update={
                "role": f"migrator_{suffix}",
                "password_file": str(self.fixture.directory / f"{suffix}.migrator.password"),
            }
        )

    def _register(self) -> str:
        """Let the operator of the issuer make the new person with a second factor."""
        person = self.new_person
        self.fixture.operator_request(
            "POST",
            "/users",
            {
                "username": person.human_username,
                "enabled": True,
                "email": "replacement@example.test",
                "emailVerified": True,
                "firstName": "Synthetic",
                "lastName": "Replacement",
                "credentials": [
                    {"type": "password", "value": person.human_password, "temporary": False},
                    {
                        "type": "otp",
                        "secretData": json.dumps({"value": person.otp_secret}),
                        "credentialData": json.dumps(
                            {
                                "subType": "totp",
                                "digits": 6,
                                "counter": 0,
                                "period": 30,
                                "algorithm": "HmacSHA256",
                            }
                        ),
                    },
                ],
            },
        )
        users = self.fixture.operator_request(
            "GET", f"/users?exact=true&username={person.human_username}"
        )
        return str(users[0]["id"])

    def profile(self, principal: str, subject: str, scopes: tuple[str, ...] = ADMIN_SCOPES) -> Path:
        """Write the public sign-in profile of one person."""
        connect = f"{self.fixture.issuer}/protocol/openid-connect"
        path = self.path / f"profile-{uuid4().hex}.json"
        path.write_text(
            json.dumps(
                {
                    "issuer": self.fixture.issuer,
                    "jwks_uri": f"{connect}/certs",
                    "audiences": [NETWORK_AUDIENCE],
                    "principal_id": principal,
                    "subject": subject,
                    "client_id": HUMAN_CLIENT,
                    "kind": "network_admin",
                    "scopes": sorted(scopes),
                    "authorization_endpoint": f"{connect}/auth",
                    "token_endpoint": f"{connect}/token",
                    "revocation_endpoint": f"{connect}/revoke",
                }
            )
        )
        return path

    def arguments(self, lost: str, profile: Path) -> list[str]:
        return [
            "recover",
            "--config",
            str(self.path / "network.toml"),
            "--lost-administrator-id",
            lost,
            "--profile",
            str(profile),
            "--reason",
            "compromised",
        ]

    def command(
        self, *arguments: str, browser: Path | None = None
    ) -> tuple[list[str], dict[str, str]]:
        script = self.path / "browser.py"
        script.write_text(BROWSER)
        opener = f"{sys.executable} {script} {browser} %s" if browser else "false"
        words = [sys.executable, "-m", "mycelial", "administrator", *arguments]
        words += ["--migrator", str(self.path / "migrator.toml")]
        return words, {**os.environ, "BROWSER": opener}

    def run(self, *arguments: str) -> tuple[int, str]:
        """Return the exit code and the one line of a refusal."""
        command, environment = self.command(*arguments)
        done = subprocess.run(
            command, capture_output=True, text=True, timeout=60, check=False, env=environment
        )
        return done.returncode, done.stdout if done.returncode == 0 else done.stderr

    def status(self) -> dict[str, Any]:
        code, output = self.run("status")
        assert code == 0, output
        value = json.loads(output)
        assert isinstance(value, dict)
        return value

    @contextmanager
    def signing_in(self, *arguments: str) -> Iterator[tuple[subprocess.Popen[str], str]]:
        """Hold the command at the point where it waits for the person."""
        address = self.path / f"address-{uuid4().hex}"
        command, environment = self.command(*arguments, browser=address)
        process = subprocess.Popen(
            command, stdout=subprocess.PIPE, stderr=subprocess.PIPE, text=True, env=environment
        )
        try:
            deadline = time.monotonic() + 30
            while not (address.exists() and address.read_text()):
                assert process.poll() is None, process.communicate()[1]
                assert time.monotonic() < deadline
                time.sleep(0.05)
            yield process, address.read_text()
        finally:
            if process.poll() is None:
                process.kill()
                process.communicate()

    def recover(self, person: NetworkFixture, *arguments: str) -> tuple[int, str]:
        """Do the complete command with the real password, second factor and callback."""
        browser = BrowserFlow(person)
        try:
            with self.signing_in(*arguments) as (process, address):
                callback = browser.authorize(address)
                assert callback is not None
                with httpx2.Client(trust_env=False, timeout=10) as local:
                    assert local.get(callback).status_code == 200
                output, error = process.communicate(timeout=30)
                return process.returncode, output if process.returncode == 0 else error
        finally:
            browser.close()

    def refused_start(self) -> None:
        """The network must end by itself while it has no administrator."""
        self.fixture.docker("start", self.container)
        deadline = time.monotonic() + 30
        state = ["inspect", "--format", "{{.State.Running}} {{.State.ExitCode}}", self.container]
        while (observed := self.fixture.docker(*state)).startswith("true"):
            assert time.monotonic() < deadline
            time.sleep(0.2)
        assert observed != "false 0"

    def restart(self) -> None:
        self.fixture.docker("start", self.container)
        wait_for_service_ready(self.fixture, self.settings, self.container)

    def stop(self) -> None:
        self.fixture.docker("stop", "--time", "5", self.container)


def decision(agent: str, revision: int, state: str) -> dict[str, Any]:
    return {
        "commandId": str(uuid4()),
        "agentId": agent,
        "expectedRevision": revision,
        "state": state,
        "reasonCode": "operator_review",
    }


def test_only_the_replacement_has_authority_after_a_crashed_recovery(tmp_path: Path) -> None:
    tmp_path.chmod(0o700)
    started = NetworkFixture.start()
    assert isinstance(started, NetworkFixture)
    fixture = started
    engine: Engine | None = None
    try:
        r = Recovery(fixture, tmp_path)
        engine = create_pool(r.migrator, 1, control=False)
        agent = fixture.agent_id
        replacement = r.arguments(ADMIN_ID, r.profile(r.new_id, r.new_subject))
        with (
            httpx2.Client(verify=fixture.tls, trust_env=False, timeout=10) as client,
            fixture.admin_login() as old,
        ):

            def request(login: Any, method: str, suffix: str, body: Any = None) -> httpx2.Response:
                return fixture.admin_request(client, r.settings, login, method, suffix, body)

            enrollment = {
                "commandId": str(uuid4()),
                "networkId": r.settings.network_id,
                "agentId": agent,
                "principalId": fixture.agent_principal_id,
                "apiBaseUri": "https://agent.example.test/",
            }
            enrolled = fixture.agent_request(client, r.settings, "POST", "enrollment", enrollment)
            assert enrolled.status_code == 202
            approval = decision(agent, 1, "approved")
            assert request(old, "POST", "membership/commands", approval).status_code == 200

            # A working network is not offline, and nothing changes.
            unchanged = {
                "administratorId": ADMIN_ID,
                "authorityRevision": 1,
                "state": "active",
                "changes": [],
            }
            failed = "Administrator operation failed: "
            assert r.run(*replacement) == (5, f"{failed}administrator_service_connected.\n")
            assert request(old, "GET", "membership").status_code == 200
            r.stop()
            for arguments, refusal in (
                (r.arguments(str(uuid4()), r.profile(r.new_id, r.new_subject)), (5, "changed")),
                (r.arguments(ADMIN_ID, r.profile(r.new_id, HUMAN_SUBJECT)), (5, "known")),
                (r.arguments(ADMIN_ID, r.profile(ADMIN_ID, r.new_subject)), (5, "known")),
                (
                    r.arguments(ADMIN_ID, r.profile(r.new_id, r.new_subject, ADMIN_SCOPES[:2])),
                    (2, "invalid"),
                ),
            ):
                codes = {
                    "changed": "administrator_changed",
                    "known": "replacement_already_known",
                    "invalid": "invalid_replacement_administrator",
                }
                assert r.run(*arguments) == (refusal[0], f"{failed}{codes[refusal[1]]}.\n")
            assert r.status() == unchanged

            # The command stops during the sign-in. The network stays closed.
            with r.signing_in(*replacement) as (process, _):
                assert r.run(*replacement) == (5, f"{failed}migration_in_progress.\n")
                process.send_signal(signal.SIGKILL)
                process.communicate(timeout=10)
            fenced = r.status()
            assert (fenced["state"], fenced["authorityRevision"]) == ("fenced", 2)
            assert [row["action"] for row in fenced["changes"]] == ["fenced"]
            r.refused_start()

            # The old administrator still has a password and a second factor, but no use of them.
            code, error = r.recover(fixture, *replacement)
            assert code == 3 and error.startswith("Administrator authentication failed: ")
            assert r.status() == fenced
            code, error = r.run(*replacement)
            assert (code, error) == (
                3,
                "Administrator authentication failed: system_browser_unavailable.\n",
            )
            assert r.status() == fenced

            code, output = r.recover(r.new_person, *replacement)
            assert code == 0, output
            restored = json.loads(output)
            assert restored == r.status()
            assert (restored["administratorId"], restored["authorityRevision"]) == (r.new_id, 3)
            assert restored["state"] == "active"
            assert restored["changes"][0] == fenced["changes"][0]
            assert restored["changes"][1] | {"recordedAt": None, "authenticatedAt": None} == {
                "revision": 3,
                "recoveryId": fenced["changes"][0]["recoveryId"],
                "action": "restored",
                "administratorId": r.new_id,
                "reasonCode": "compromised",
                "operatorRole": r.migrator.role,
                "authenticatedAt": None,
                "recordedAt": None,
            }
            # The first command came late: its old administrator is no longer the present one.
            assert r.run(*replacement) == (5, f"{failed}administrator_changed.\n")
            back = r.arguments(r.new_id, r.profile(ADMIN_ID, HUMAN_SUBJECT))
            assert r.run(*back) == (5, f"{failed}replacement_already_known.\n")
            assert r.status() == restored

            for _ in range(2):
                r.restart()
                # The issuer still renews the old session. The network refuses it, also for an
                # exact repeat of a command that it did accept before.
                assert request(old, "GET", "membership").status_code in {401, 403}
                for body in (approval, decision(agent, 2, "suspended")):
                    refused = request(old, "POST", "membership/commands", body)
                    assert refused.status_code in {401, 403}
                r.stop()
            r.restart()

            with new_administrator(r) as new:
                listed = request(new, "GET", "membership").json()["items"]
                assert [(row["agentId"], row["state"], row["revision"]) for row in listed] == [
                    (agent, "approved", 2)
                ]
                # A decision from before the recovery does not come back.
                stale = decision(agent, 1, "approved")
                assert request(new, "POST", "membership/commands", stale).status_code == 409
                changes = [decision(agent, 2, state) for state in ("suspended", "removed")]
                with ThreadPoolExecutor(2) as pool:
                    mine = pool.submit(request, new, "POST", "membership/commands", changes[0])
                    late = pool.submit(request, old, "POST", "membership/commands", changes[1])
                    assert mine.result().status_code == 200
                    assert late.result().status_code in {401, 403}
                assert request(new, "GET", "membership").json()["items"][0]["state"] == "suspended"
        with engine.begin() as connection:
            assert connection.execute(
                text(
                    "SELECT principal_id FROM control.principals "
                    "WHERE kind='network_admin' AND enabled"
                )
            ).scalars().all() == [UUID(r.new_id)]
        for change in (
            "UPDATE control.administrator_changes SET reason_code='lost'",
            "DELETE FROM control.administrator_changes",
            "TRUNCATE control.administrator_changes",
        ):
            with pytest.raises(DBAPIError, match="append_only"), engine.begin() as connection:
                connection.execute(text(change))
    finally:
        if engine is not None:
            engine.dispose()
        fixture.close()


@contextmanager
def new_administrator(r: Recovery) -> Iterator[Any]:
    """Sign in the new person as the principal that the recovery registered."""
    from mycelial.identity import TrustedIssuerKeys
    from mycelial.identity.configuration import load_management_profile
    from mycelial.identity.human import HumanLogin
    from mycelial.identity.storage import EphemeralCredentials

    profile = load_management_profile(r.profile(r.new_id, r.new_subject))
    keys = TrustedIssuerKeys(profile.issuer, tls=r.fixture.tls)
    login = HumanLogin(profile, keys, EphemeralCredentials(), tls=r.fixture.tls)
    browser = BrowserFlow(r.new_person)
    try:
        attempt = login.begin("http://127.0.0.1:42817/callback")
        callback = browser.authorize(attempt.authorization_url)
        assert callback is not None
        login.complete(attempt, callback)
        yield login
    finally:
        login.logout()
        login.close()
        keys.close()
        browser.close()
