"""Exercise human sign-in through the approved public SDK boundary."""

from __future__ import annotations

from pathlib import Path
from urllib.parse import parse_qs, urlsplit
from uuid import UUID

import httpx2
import pytest
from joserfc.jwk import RSAKey

from mycelial.identity import IssuerProfile, PrincipalIdentity, TrustedIssuerKeys
from mycelial.identity.human import HumanLogin, ManagementProfile
from mycelial.identity.storage import EphemeralCredentials

pytestmark = pytest.mark.acceptance("A17", "A60", "A81")


def test_login_requests_pkce_mfa_nonce_and_proof_binding() -> None:
    issuer = IssuerProfile(
        "https://owner.test/realm", "https://owner.test/certs", frozenset({"owner-api"})
    )
    principal = PrincipalIdentity(
        UUID(int=3),
        issuer.issuer,
        "human-1",
        "native-cli",
        "owner_human",
        frozenset({"openid", "goals:read"}),
    )
    profile = ManagementProfile(
        issuer,
        principal,
        "https://owner.test/auth",
        "https://owner.test/token",
        "https://owner.test/revoke",
        frozenset({"openid", "goals:read"}),
    )
    signing = RSAKey.generate_key(2048, parameters={"kid": "issuer-1"})
    transport = httpx2.MockTransport(
        lambda request: httpx2.Response(
            200, json={"keys": [signing.as_dict(alg="RS256", use="sig")]}
        )
    )
    keys = TrustedIssuerKeys(issuer, transport=transport)
    login = HumanLogin(profile, keys, EphemeralCredentials(), transport=transport)
    try:
        first = login.begin("http://127.0.0.1:42817/callback")
        second = login.begin("http://127.0.0.1:42817/callback")
        query = parse_qs(urlsplit(first.authorization_url).query)
        assert query["response_type"] == ["code"]
        assert query["code_challenge_method"] == ["S256"]
        assert query["acr_values"] == ["mycelial:mfa"]
        assert len(query["state"][0]) >= 43
        assert len(query["nonce"][0]) >= 43
        assert len(query["dpop_jkt"][0]) == 43
        assert first.authorization_url != second.authorization_url
        assert query["state"][0] not in repr(first)
    finally:
        login.close()
        keys.close()


@pytest.mark.parametrize(
    "fault",
    [
        None,
        "state",
        "unicode-state",
        "issuer",
        "duplicate",
        "target",
        "fragment",
        "nonce",
        "acr",
        "audience",
        "purpose",
        "proof",
        "scope",
        "subject",
    ],
)
def test_callback_establishes_only_the_registered_assured_session(fault: str | None) -> None:
    import time
    from urllib.parse import urlencode

    from joserfc import jwt

    from mycelial.identity import IdentityDenied

    issuer = IssuerProfile(
        "https://owner.test/realm", "https://owner.test/certs", frozenset({"owner-api"})
    )
    principal = PrincipalIdentity(
        UUID(int=3),
        issuer.issuer,
        "human-1",
        "native-cli",
        "owner_human",
        frozenset({"openid", "goals:read"}),
    )
    profile = ManagementProfile(
        issuer,
        principal,
        "https://owner.test/auth",
        "https://owner.test/token",
        "https://owner.test/revoke",
        principal.allowed_scopes,
    )
    signing = RSAKey.generate_key(2048, parameters={"kid": "issuer-1"})
    requests: list[str] = []

    def respond(request: httpx2.Request) -> httpx2.Response:
        if request.method == "GET":
            return httpx2.Response(200, json={"keys": [signing.as_dict(alg="RS256", use="sig")]})
        requests.append(request.url.path)
        body = parse_qs(request.content.decode())
        assert body["grant_type"] == ["authorization_code"]
        assert len(body["code_verifier"][0]) >= 43
        now = int(time.time())
        claims: dict[str, object] = {
            "iss": issuer.issuer,
            "sub": principal.subject,
            "azp": principal.client_id,
            "iat": now,
            "exp": now + 300,
            "jti": "access-1",
            "aud": "owner-api",
            "mycelial_token_use": "access",
            "scope": "goals:read openid",
            "acr": "mycelial:mfa",
            "cnf": {"jkt": attempt.proof_key.thumbprint()},
        }
        changes: dict[str, dict[str, object]] = {
            "acr": {"acr": "1"},
            "audience": {"aud": "network-api"},
            "purpose": {"mycelial_token_use": "id"},
            "proof": {"cnf": {"jkt": "other-key"}},
            "scope": {"scope": "goals:read openid approvals:write"},
            "subject": {"sub": "agent-1"},
        }
        claims.update(changes.get(fault or "", {}))
        access = jwt.encode(
            {"alg": "RS256", "kid": "issuer-1"}, claims, signing, algorithms=["RS256"]
        )
        identity = jwt.encode(
            {"alg": "RS256", "kid": "issuer-1"},
            {
                "iss": issuer.issuer,
                "sub": principal.subject,
                "aud": principal.client_id,
                "azp": principal.client_id,
                "iat": now,
                "exp": now + 300,
                "auth_time": now,
                "nonce": "wrong-nonce" if fault == "nonce" else attempt.nonce,
                "acr": "mycelial:mfa",
            },
            signing,
            algorithms=["RS256"],
        )
        return httpx2.Response(
            200,
            json={
                "access_token": access,
                "id_token": identity,
                "refresh_token": "rotating-refresh-1",
                "expires_in": 300,
                "token_type": "DPoP",
                "scope": "goals:read openid",
            },
        )

    transport = httpx2.MockTransport(respond)
    keys = TrustedIssuerKeys(issuer, transport=transport)
    credentials = EphemeralCredentials()
    login = HumanLogin(profile, keys, credentials, transport=transport)
    try:
        attempt = login.begin("http://127.0.0.1:42817/callback")
        parameters = {
            "code": "one-use-code",
            "state": "é"
            if fault == "unicode-state"
            else "wrong-state"
            if fault == "state"
            else attempt.state,
            "iss": "https://evil.test/realm" if fault == "issuer" else issuer.issuer,
        }
        callback = f"{attempt.redirect_uri}?{urlencode(parameters)}"
        if fault == "duplicate":
            callback += "&code=second-code"
        elif fault == "target":
            callback = callback.replace("42817", "42818")
        elif fault == "fragment":
            callback += "#untrusted"
        if fault:
            with pytest.raises(IdentityDenied):
                login.complete(attempt, callback)
            with credentials.locked():
                assert credentials.read() is None
            if fault in {"state", "unicode-state", "issuer", "duplicate", "target", "fragment"}:
                assert requests == []
        else:
            token = login.complete(attempt, callback)
            assert token.thumbprint == attempt.proof_key.thumbprint()
            assert token.value not in repr(token)
            assert login.proof(token, "GET", "https://owner-api.test/diagnostics")
            with pytest.raises(IdentityDenied):
                login.complete(attempt, callback)
    finally:
        login.close()
        keys.close()


def test_native_storage_ignores_plugin_configuration_and_serializes_instances(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    import threading
    from concurrent.futures import ThreadPoolExecutor
    from unittest.mock import patch

    from keyring.backends.macOS import Keyring

    from mycelial.identity.storage import NativeCredentials

    values: dict[tuple[str, str], str] = {}
    monkeypatch.setenv("PYTHON_KEYRING_BACKEND", "keyrings.alt.file.PlaintextKeyring")
    with (
        patch("platform.system", return_value="Darwin"),
        patch.object(Keyring, "priority", 5),
        patch.object(
            Keyring, "get_password", lambda self, service, account: values.get((service, account))
        ),
        patch.object(
            Keyring,
            "set_password",
            lambda self, service, account, value: values.__setitem__((service, account), value),
        ),
        patch.object(
            Keyring,
            "delete_password",
            lambda self, service, account: values.pop((service, account), None),
        ),
    ):
        first = NativeCredentials("a" * 64, lock_directory=tmp_path / "locks")
        second = NativeCredentials("a" * 64, lock_directory=tmp_path / "locks")
        entered = threading.Event()
        release = threading.Event()
        second_ready = threading.Event()
        second_entered = threading.Event()

        def read_second() -> None:
            second_ready.set()
            with second.locked():
                second_entered.set()
                assert bool(second.read() == "native-secret")

        def write_first() -> None:
            with first.locked():
                first.write("native-secret")
                entered.set()
                assert release.wait(5)

        with ThreadPoolExecutor(max_workers=2) as pool:
            running = pool.submit(write_first)
            assert entered.wait(5)
            waiting = pool.submit(read_second)
            assert second_ready.wait(5)
            assert not second_entered.wait(0.1)
            release.set()
            running.result(timeout=5)
            waiting.result(timeout=5)
        with second.locked():
            assert bool(second.read() == "native-secret")
            second.delete()
        first.close()
        second.close()
        assert not values
        assert all(path.read_bytes() == b"" for path in (tmp_path / "locks").iterdir())


def test_native_storage_rejects_unsafe_lock_directory(tmp_path: Path) -> None:
    from mycelial.identity import IdentityDenied
    from mycelial.identity.storage import NativeCredentials

    directory = tmp_path / "shared"
    directory.mkdir(mode=0o755)
    with pytest.raises(IdentityDenied):
        NativeCredentials("a" * 64, lock_directory=directory)


@pytest.mark.parametrize(
    "storage_fault,refresh_identity",
    [
        (None, None),
        ("read", None),
        ("write", None),
        ("delete", None),
        (None, "without-nonce"),
        (None, "same-nonce"),
        (None, "wrong-nonce"),
        (None, "new-auth-time"),
    ],
)
def test_refresh_rotation_logout_and_uncertain_exchange_are_fail_closed(
    storage_fault: str | None,
    refresh_identity: str | None,
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    import time
    from concurrent.futures import ThreadPoolExecutor

    from joserfc import jwt

    from mycelial.identity import IdentityDenied

    issuer = IssuerProfile(
        "https://owner.test/realm", "https://owner.test/certs", frozenset({"owner-api"})
    )
    principal = PrincipalIdentity(
        UUID(int=3),
        issuer.issuer,
        "human-1",
        "native-cli",
        "owner_human",
        frozenset({"openid", "goals:read"}),
    )
    profile = ManagementProfile(
        issuer,
        principal,
        "https://owner.test/auth",
        "https://owner.test/token",
        "https://owner.test/revoke",
        principal.allowed_scopes,
    )
    signing = RSAKey.generate_key(2048, parameters={"kid": "issuer-1"})
    authenticated_at = int(time.time())
    expected_refresh = ["refresh-1"]
    fault = [False]
    grants: list[str] = []

    def respond(request: httpx2.Request) -> httpx2.Response:
        if request.method == "GET":
            return httpx2.Response(200, json={"keys": [signing.as_dict(alg="RS256", use="sig")]})
        if fault[0]:
            raise httpx2.ReadTimeout("sensitive upstream error")
        if request.url.path == "/revoke":
            return httpx2.Response(200)
        body = parse_qs(request.content.decode())
        grant = body["grant_type"][0]
        grants.append(grant)
        if grant == "refresh_token":
            assert bool(body["refresh_token"][0] == expected_refresh[0])
            expected_refresh[0] = f"refresh-{len(grants)}"
        now = int(time.time())
        claims = {
            "iss": issuer.issuer,
            "sub": principal.subject,
            "azp": principal.client_id,
            "iat": now,
            "exp": now + 300,
            "jti": f"access-{len(grants)}",
            "aud": "owner-api",
            "mycelial_token_use": "access",
            "scope": "goals:read openid",
            "acr": "mycelial:mfa",
            "cnf": {"jkt": attempt.proof_key.thumbprint()},
        }
        access = jwt.encode(
            {"alg": "RS256", "kid": "issuer-1"}, claims, signing, algorithms=["RS256"]
        )
        data: dict[str, object] = {
            "access_token": access,
            "refresh_token": expected_refresh[0],
            "expires_in": 300,
            "token_type": "DPoP",
        }
        if grant == "authorization_code" or refresh_identity:
            identity_claims: dict[str, object] = {
                "iss": issuer.issuer,
                "sub": principal.subject,
                "aud": principal.client_id,
                "iat": now,
                "exp": now + 300,
                "auth_time": authenticated_at,
                "acr": "mycelial:mfa",
            }
            if grant == "authorization_code" or refresh_identity != "without-nonce":
                identity_claims["nonce"] = attempt.nonce
            if grant == "refresh_token" and refresh_identity == "wrong-nonce":
                identity_claims["nonce"] = "wrong-session-nonce"
            if grant == "refresh_token" and refresh_identity == "new-auth-time":
                identity_claims["auth_time"] = authenticated_at - 1
            data["id_token"] = jwt.encode(
                {"alg": "RS256", "kid": "issuer-1"}, identity_claims, signing, algorithms=["RS256"]
            )
        return httpx2.Response(200, json=data)

    transport = httpx2.MockTransport(respond)
    keys = TrustedIssuerKeys(issuer, transport=transport)
    from keyring.backends.macOS import Keyring

    from mycelial.identity.storage import NativeCredentials

    stored: list[str | None] = [None]
    storage_outage = [False]

    def native_read(self: object, service: str, account: str) -> str | None:
        if storage_outage[0] and storage_fault == "read":
            raise RuntimeError("sensitive-native-read-error")
        return stored[0]

    def native_write(self: object, service: str, account: str, value: str) -> None:
        if storage_outage[0] and storage_fault == "write":
            raise RuntimeError("sensitive-native-write-error")
        stored[0] = value

    def native_delete(self: object, service: str, account: str) -> None:
        if storage_outage[0] and storage_fault == "delete":
            raise RuntimeError("sensitive-native-delete-error")
        stored[0] = None

    monkeypatch.setattr("platform.system", lambda: "Darwin")
    monkeypatch.setattr(Keyring, "get_password", native_read)
    monkeypatch.setattr(Keyring, "set_password", native_write)
    monkeypatch.setattr(Keyring, "delete_password", native_delete)
    from unittest.mock import patch

    with patch.object(Keyring, "priority", 5):
        credentials = NativeCredentials(profile.binding, lock_directory=tmp_path / "locks")
    login = HumanLogin(profile, keys, credentials, transport=transport)
    try:
        attempt = login.begin("http://127.0.0.1:42817/callback")
        from urllib.parse import urlencode

        query = urlencode({"code": "code", "state": attempt.state, "iss": issuer.issuer})
        callback = f"{attempt.redirect_uri}?{query}"
        login.complete(attempt, callback)
        if refresh_identity in {"wrong-nonce", "new-auth-time"}:
            with pytest.raises(IdentityDenied):
                login.refresh()
            with pytest.raises(IdentityDenied, match="login_required"):
                login.refresh()
            return
        with ThreadPoolExecutor(max_workers=2) as pool:
            futures = [pool.submit(login.refresh) for _ in range(2)]
            for future in futures:
                assert future.result(timeout=10).thumbprint == attempt.proof_key.thumbprint()
        assert grants == ["authorization_code", "refresh_token", "refresh_token"]
        import threading

        barrier = threading.Barrier(2)

        def racing_refresh() -> str:
            barrier.wait(timeout=5)
            try:
                login.refresh()
                return "refreshed"
            except IdentityDenied as error:
                return str(error)

        def racing_logout() -> str:
            barrier.wait(timeout=5)
            return login.logout()

        with ThreadPoolExecutor(max_workers=2) as pool:
            refreshing = pool.submit(racing_refresh)
            logging_out = pool.submit(racing_logout)
            assert refreshing.result(timeout=10) in {"refreshed", "login_required"}
            assert logging_out.result(timeout=10) == "revoked"
        assert login.logout() == "no_session"
        with pytest.raises(IdentityDenied, match="login_required"):
            login.refresh()
        attempt = login.begin("http://127.0.0.1:42817/callback")
        query = urlencode({"code": "code", "state": attempt.state, "iss": issuer.issuer})
        callback = f"{attempt.redirect_uri}?{query}"
        login.complete(attempt, callback)
        if storage_fault:
            previous_grants = len(grants)
            storage_outage[0] = True
            with pytest.raises(IdentityDenied, match=f"credential_storage_{storage_fault}_failed"):
                login.refresh()
            storage_outage[0] = False
            if storage_fault == "write":
                # The old token was removed before dispatch; a failed native write
                # cannot resurrect it or leave plaintext material on disk.
                assert len(grants) == previous_grants + 1
                with pytest.raises(IdentityDenied, match="login_required"):
                    login.refresh()
            else:
                assert len(grants) == previous_grants
                login.logout()
        else:
            fault[0] = True
            with pytest.raises(IdentityDenied):
                login.refresh()
            with pytest.raises(IdentityDenied, match="login_required"):
                login.refresh()
            assert login.logout() == "no_session"
        assert all(path.read_bytes() == b"" for path in (tmp_path / "locks").iterdir())
    finally:
        login.close()
        keys.close()


@pytest.mark.parametrize("source", ["unknown", "oversized", "symlink", "fifo"])
def test_cli_auth_help_and_invalid_configuration_do_not_print_input(
    tmp_path: Path, source: str
) -> None:
    import subprocess
    import sys

    help_result = subprocess.run(
        [sys.executable, "-m", "mycelial", "auth", "login", "--help"],
        capture_output=True,
        text=True,
        timeout=10,
        check=False,
    )
    assert help_result.returncode == 0
    assert "--ephemeral" in help_result.stdout
    profile = tmp_path / "profile.json"
    if source == "symlink":
        target = tmp_path / "target.json"
        target.write_text('{"untrusted":"never-print-this-content"}')
        profile.symlink_to(target)
    elif source == "fifo":
        import os

        os.mkfifo(profile, 0o600)
    else:
        profile.write_text(
            '{"untrusted":"never-print-this-content"}' if source == "unknown" else " " * 16385
        )
    result = subprocess.run(
        [
            sys.executable,
            "-m",
            "mycelial",
            "auth",
            "login",
            "--profile",
            str(profile),
            "--ephemeral",
        ],
        capture_output=True,
        text=True,
        timeout=10,
        check=False,
    )
    assert result.returncode == 1
    assert "never-print-this-content" not in result.stderr
    assert "Traceback" not in result.stderr


def test_browser_listener_rejects_wrong_host_and_does_not_echo_callback_secrets() -> None:
    import socket
    import threading
    from urllib.parse import urlencode

    from mycelial.identity import IdentityDenied
    from mycelial.identity.browser import browser_login

    issuer = IssuerProfile(
        "https://owner.test/realm", "https://owner.test/certs", frozenset({"owner-api"})
    )
    principal = PrincipalIdentity(
        UUID(int=3),
        issuer.issuer,
        "human-1",
        "native-cli",
        "owner_human",
        frozenset({"openid", "goals:read"}),
    )
    profile = ManagementProfile(
        issuer,
        principal,
        "https://owner.test/auth",
        "https://owner.test/token",
        "https://owner.test/revoke",
        principal.allowed_scopes,
    )
    exchanges: list[str] = []

    def respond(request: httpx2.Request) -> httpx2.Response:
        exchanges.append(request.method)
        return httpx2.Response(400, json={"error": "invalid_grant"})

    transport = httpx2.MockTransport(respond)
    keys = TrustedIssuerKeys(issuer, transport=transport)
    login = HumanLogin(profile, keys, EphemeralCredentials(), transport=transport)
    replies: list[bytes] = []
    threads: list[threading.Thread] = []

    def opener(url: str) -> bool:
        values = parse_qs(urlsplit(url).query)
        redirect = urlsplit(values["redirect_uri"][0])
        query = urlencode(
            {"code": "secret-browser-code", "state": values["state"][0], "iss": issuer.issuer}
        )

        def callbacks() -> None:
            for host, request_query in (
                ("attacker.test", query),
                (redirect.netloc, "state=%C3%A9"),
                (redirect.netloc, query),
            ):
                with socket.create_connection(
                    ("127.0.0.1", redirect.port), timeout=2
                ) as connection:
                    request = f"GET /callback?{request_query} HTTP/1.1\r\nHost: {host}\r\n\r\n"
                    connection.sendall(request.encode())
                    reply = bytearray()
                    while chunk := connection.recv(4096):
                        reply.extend(chunk)
                    replies.append(bytes(reply))

        thread = threading.Thread(target=callbacks)
        threads.append(thread)
        thread.start()
        return True

    try:
        with pytest.raises(IdentityDenied, match="human_token_exchange_denied"):
            browser_login(login, open_browser=opener)
        for thread in threads:
            thread.join(5)
            assert not thread.is_alive()
        assert exchanges == ["POST"]
        assert len(replies) == 3
        assert b"200 OK" not in replies[0]
        assert b"200 OK" not in replies[1]
        assert b"200 OK" in replies[2]
        assert b"secret-browser-code" not in replies[2]
        assert b"no-store" in replies[2]
    finally:
        login.close()
        keys.close()
