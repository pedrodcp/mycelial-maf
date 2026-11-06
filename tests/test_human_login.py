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
            "state": "wrong-state" if fault == "state" else attempt.state,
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
            if fault in {"state", "issuer", "duplicate", "target", "fragment"}:
                assert requests == []
        else:
            token = login.complete(attempt, callback)
            assert token.thumbprint == attempt.proof_key.thumbprint()
            assert token.value not in repr(token)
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


def test_refresh_rotation_logout_and_uncertain_exchange_are_fail_closed() -> None:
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
        if grant == "authorization_code":
            data["id_token"] = jwt.encode(
                {"alg": "RS256", "kid": "issuer-1"},
                {
                    "iss": issuer.issuer,
                    "sub": principal.subject,
                    "aud": principal.client_id,
                    "iat": now,
                    "exp": now + 300,
                    "auth_time": now,
                    "nonce": attempt.nonce,
                    "acr": "mycelial:mfa",
                },
                signing,
                algorithms=["RS256"],
            )
        return httpx2.Response(200, json=data)

    transport = httpx2.MockTransport(respond)
    keys = TrustedIssuerKeys(issuer, transport=transport)
    credentials = EphemeralCredentials()
    login = HumanLogin(profile, keys, credentials, transport=transport)
    try:
        attempt = login.begin("http://127.0.0.1:42817/callback")
        from urllib.parse import urlencode

        query = urlencode({"code": "code", "state": attempt.state, "iss": issuer.issuer})
        callback = f"{attempt.redirect_uri}?{query}"
        login.complete(attempt, callback)
        with ThreadPoolExecutor(max_workers=2) as pool:
            futures = [pool.submit(login.refresh) for _ in range(2)]
            for future in futures:
                assert future.result(timeout=10).thumbprint == attempt.proof_key.thumbprint()
        assert grants == ["authorization_code", "refresh_token", "refresh_token"]
        assert login.logout() == "revoked"
        with pytest.raises(IdentityDenied, match="login_required"):
            login.refresh()
        attempt = login.begin("http://127.0.0.1:42817/callback")
        query = urlencode({"code": "code", "state": attempt.state, "iss": issuer.issuer})
        callback = f"{attempt.redirect_uri}?{query}"
        login.complete(attempt, callback)
        fault[0] = True
        with pytest.raises(IdentityDenied):
            login.refresh()
        with pytest.raises(IdentityDenied, match="login_required"):
            login.refresh()
        assert login.logout() == "no_session"
    finally:
        login.close()
        keys.close()


def test_cli_auth_help_and_invalid_configuration_do_not_print_input(tmp_path: Path) -> None:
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
    profile.write_text('{"untrusted":"never-print-this-content"}')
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
