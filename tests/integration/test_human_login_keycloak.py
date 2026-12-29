"""Qualify the pinned real browser flow without emitting synthetic credentials."""

from __future__ import annotations

import os
from collections.abc import Iterator
from pathlib import Path
from uuid import UUID

import pytest

from mycelial.identity import IssuerProfile, PrincipalIdentity, TrustedIssuerKeys
from mycelial.identity.human import HumanLogin, ManagementProfile
from mycelial.identity.storage import EphemeralCredentials
from tools.human_fixture import (
    HUMAN_AUDIENCE,
    HUMAN_CLIENT,
    HUMAN_SCOPE,
    HUMAN_SUBJECT,
    BrowserFlow,
    HumanIdentityFixture,
)
from tools.identity_fixture import real_services_host

pytestmark = [
    pytest.mark.identity_integration,
    pytest.mark.acceptance("A17", "A60", "A81"),
    pytest.mark.skipif(
        os.environ.get("MYCELIAL_IDENTITY_INTEGRATION") != "1" or not real_services_host(),
        reason="requires explicit real Linux issuer qualification",
    ),
]


@pytest.fixture(scope="module")
def human_issuer() -> Iterator[HumanIdentityFixture]:
    fixture = HumanIdentityFixture.start()
    assert isinstance(fixture, HumanIdentityFixture)
    try:
        yield fixture
    finally:
        fixture.close()


def profile_for(fixture: HumanIdentityFixture) -> ManagementProfile:
    issuer = IssuerProfile(
        fixture.issuer,
        f"{fixture.issuer}/protocol/openid-connect/certs",
        frozenset({HUMAN_AUDIENCE}),
    )
    principal = PrincipalIdentity(
        UUID(int=301),
        fixture.issuer,
        HUMAN_SUBJECT,
        HUMAN_CLIENT,
        "owner_human",
        frozenset({"openid", HUMAN_SCOPE}),
    )
    return ManagementProfile(
        issuer,
        principal,
        f"{fixture.issuer}/protocol/openid-connect/auth",
        f"{fixture.issuer}/protocol/openid-connect/token",
        f"{fixture.issuer}/protocol/openid-connect/revoke",
        principal.allowed_scopes,
    )


def test_real_pkce_mfa_sso_refresh_and_logout(human_issuer: HumanIdentityFixture) -> None:
    profile = profile_for(human_issuer)
    keys = TrustedIssuerKeys(profile.issuer, tls=human_issuer.tls)
    browser = BrowserFlow(human_issuer)
    login = HumanLogin(profile, keys, EphemeralCredentials(), tls=human_issuer.tls)
    try:
        first = login.begin("http://127.0.0.1:42817/callback")
        callback = browser.authorize(first.authorization_url)
        if callback is None:
            pytest.fail("fixture_missing_authorization_callback")
        token = login.complete(first, callback)
        assert token.thumbprint == first.proof_key.thumbprint()
        assert browser.steps == ["password", "otp"]
        refreshed = login.refresh()
        assert refreshed.thumbprint == token.thumbprint
        # Prove SSO while the original browser/client session is still active.
        # Keycloak's refresh revocation can remove the sole client/user session;
        # it must not be used before a test that expects its SSO cookie to work.
        sso_login = HumanLogin(profile, keys, EphemeralCredentials(), tls=human_issuer.tls)
        try:
            browser.steps.clear()
            second = sso_login.begin("http://127.0.0.1:42817/callback")
            callback = browser.authorize(second.authorization_url)
            if callback is None:
                pytest.fail("fixture_missing_sso_callback")
            sso_login.complete(second, callback)
            assert browser.steps == []
            assert sso_login.logout() == "revoked"
            login.logout()
            browser.steps.clear()
            after_logout = login.begin("http://127.0.0.1:42817/callback")
            assert browser.authorize(after_logout.authorization_url, password_only=True) is None
            assert browser.steps == ["password", "otp"]
        finally:
            sso_login.close()
    finally:
        login.close()
        keys.close()
        browser.close()


def test_password_only_never_returns_a_management_code(human_issuer: HumanIdentityFixture) -> None:
    profile = profile_for(human_issuer)
    keys = TrustedIssuerKeys(profile.issuer, tls=human_issuer.tls)
    login = HumanLogin(profile, keys, EphemeralCredentials(), tls=human_issuer.tls)
    browser = BrowserFlow(human_issuer)
    try:
        attempt = login.begin("http://127.0.0.1:42817/callback")
        callback = browser.authorize(attempt.authorization_url, password_only=True)
        assert callback is None
        assert browser.steps == ["password", "otp"]
    finally:
        login.close()
        keys.close()
        browser.close()


def test_real_management_receiver_separates_humans_agents_and_automation(
    human_issuer: HumanIdentityFixture,
) -> None:
    from dataclasses import replace

    from joserfc.jwk import ECKey

    from mycelial.identity import (
        IdentityDenied,
        PostgresReplayStore,
        ResourceIdentity,
        ServiceTokenClient,
        ServiceVerifier,
        create_dpop_proof,
    )
    from tools.human_fixture import AUTOMATION_SUBJECT
    from tools.identity_fixture import CLIENT_ID, SCOPE, SUBJECT

    profile = profile_for(human_issuer)
    keys = TrustedIssuerKeys(profile.issuer, tls=human_issuer.tls)
    engine = human_issuer.replay_engine()
    browser = BrowserFlow(human_issuer)
    login = HumanLogin(profile, keys, EphemeralCredentials(), tls=human_issuer.tls)
    key = ECKey.generate_key("P-256")
    automation = ServiceTokenClient(
        "owner-automation",
        profile.token_endpoint,
        human_issuer.service_key,
        key,
        tls=human_issuer.tls,
    )
    agent_key = ECKey.generate_key("P-256")
    agent_client = ServiceTokenClient(
        CLIENT_ID, profile.token_endpoint, human_issuer.service_key, agent_key, tls=human_issuer.tls
    )
    try:
        attempt = login.begin("http://127.0.0.1:42817/callback")
        callback = browser.authorize(attempt.authorization_url)
        if callback is None:
            pytest.fail("fixture_missing_callback")
        token = login.complete(attempt, callback)
        resource = ResourceIdentity(
            UUID(int=311),
            "https://owner-api.test/goals",
            HUMAN_AUDIENCE,
            HUMAN_SCOPE,
            frozenset({"owner_human", "owner_service"}),
        )
        verifier = ServiceVerifier(profile.issuer, keys, PostgresReplayStore(engine))
        human_result = verifier.verify(
            f"DPoP {token.value}",
            create_dpop_proof(attempt.proof_key, "GET", resource.uri, access_token=token.value),
            "GET",
            resource,
            profile.principal,
            nonce=None,
        )
        assert human_result.principal_id == profile.principal.principal_id
        service = PrincipalIdentity(
            UUID(int=304),
            profile.issuer.issuer,
            AUTOMATION_SUBJECT,
            "owner-automation",
            "owner_service",
            frozenset({HUMAN_SCOPE}),
        )
        service_token = automation.fetch_token(HUMAN_SCOPE)
        service_result = verifier.verify(
            f"DPoP {service_token.value}",
            create_dpop_proof(key, "GET", resource.uri, access_token=service_token.value),
            "GET",
            resource,
            service,
            nonce=None,
        )
        assert service_result.principal_id == service.principal_id
        approval = replace(
            resource, required_scope="approvals:write", allowed_kinds=frozenset({"owner_human"})
        )
        with pytest.raises(IdentityDenied):
            verifier.verify(
                f"DPoP {service_token.value}",
                create_dpop_proof(key, "GET", approval.uri, access_token=service_token.value),
                "GET",
                approval,
                service,
                nonce=None,
            )
        agent = PrincipalIdentity(
            UUID(int=201), profile.issuer.issuer, SUBJECT, CLIENT_ID, "agent", frozenset({SCOPE})
        )
        agent_token = agent_client.fetch_token(SCOPE)
        with pytest.raises(IdentityDenied):
            verifier.verify(
                f"DPoP {agent_token.value}",
                create_dpop_proof(agent_key, "GET", resource.uri, access_token=agent_token.value),
                "GET",
                resource,
                agent,
                nonce=None,
            )
        login.logout()
    finally:
        automation.close()
        agent_client.close()
        login.close()
        browser.close()
        keys.close()
        engine.dispose()


@pytest.mark.parametrize("mutation", ["missing-pkce", "plain-pkce", "downgraded-acr"])
def test_issuer_enforces_pkce_and_minimum_mfa(
    human_issuer: HumanIdentityFixture, mutation: str
) -> None:
    from urllib.parse import parse_qsl, urlencode, urlsplit

    import httpx2

    profile = profile_for(human_issuer)
    keys = TrustedIssuerKeys(profile.issuer, tls=human_issuer.tls)
    login = HumanLogin(profile, keys, EphemeralCredentials(), tls=human_issuer.tls)
    browser = BrowserFlow(human_issuer)
    try:
        attempt = login.begin("http://127.0.0.1:42817/callback")
        parsed = urlsplit(attempt.authorization_url)
        parameters = dict(parse_qsl(parsed.query))
        if mutation == "missing-pkce":
            del parameters["code_challenge"]
            del parameters["code_challenge_method"]
        elif mutation == "plain-pkce":
            parameters["code_challenge_method"] = "plain"
        else:
            parameters["acr_values"] = "mycelial:password"
        url = parsed._replace(query=urlencode(parameters)).geturl()
        if mutation == "downgraded-acr":
            assert browser.authorize(url, password_only=True) is None
            assert browser.steps == ["password", "otp"]
        else:
            with httpx2.Client(verify=human_issuer.tls, trust_env=False, timeout=5) as client:
                response = client.get(url)
                assert response.status_code in {302, 400}
                location = response.headers.get("location", "")
                assert "code=" not in location
                assert "error=" in location or response.status_code == 400
    finally:
        login.close()
        keys.close()
        browser.close()


def test_real_id_token_cannot_substitute_for_management_access(
    human_issuer: HumanIdentityFixture,
) -> None:
    from urllib.parse import parse_qs, urlsplit

    import httpx2

    from mycelial.identity import (
        IdentityDenied,
        PostgresReplayStore,
        ResourceIdentity,
        ServiceVerifier,
        create_dpop_proof,
    )

    profile = profile_for(human_issuer)
    keys = TrustedIssuerKeys(profile.issuer, tls=human_issuer.tls)
    engine = human_issuer.replay_engine()
    login = HumanLogin(profile, keys, EphemeralCredentials(), tls=human_issuer.tls)
    browser = BrowserFlow(human_issuer)
    try:
        attempt = login.begin("http://127.0.0.1:42817/callback")
        callback = browser.authorize(attempt.authorization_url)
        if callback is None:
            pytest.fail("fixture_missing_callback")
        code = parse_qs(urlsplit(callback).query)["code"][0]
        with httpx2.Client(verify=human_issuer.tls, trust_env=False, timeout=5) as client:
            response = client.post(
                profile.token_endpoint,
                data={
                    "client_id": HUMAN_CLIENT,
                    "grant_type": "authorization_code",
                    "code": code,
                    "redirect_uri": attempt.redirect_uri,
                    "code_verifier": attempt.verifier,
                },
                headers={
                    "DPoP": create_dpop_proof(attempt.proof_key, "POST", profile.token_endpoint)
                },
            )
            assert response.status_code == 200
            identity = response.json()["id_token"]
        resource = ResourceIdentity(
            UUID(int=312),
            "https://owner-api.test/goals",
            HUMAN_AUDIENCE,
            HUMAN_SCOPE,
            frozenset({"owner_human"}),
        )
        verifier = ServiceVerifier(profile.issuer, keys, PostgresReplayStore(engine))
        with pytest.raises(IdentityDenied):
            verifier.verify(
                f"DPoP {identity}",
                create_dpop_proof(attempt.proof_key, "GET", resource.uri, access_token=identity),
                "GET",
                resource,
                profile.principal,
                nonce=None,
            )
    finally:
        login.close()
        browser.close()
        keys.close()
        engine.dispose()


@pytest.mark.skipif(
    os.environ.get("MYCELIAL_NATIVE_CREDENTIALS_INTEGRATION") != "1",
    reason="requires protected Secret Service session",
)
def test_native_session_survives_process_restart_and_serializes_refresh(
    human_issuer: HumanIdentityFixture, tmp_path: Path
) -> None:
    import json
    import subprocess
    import sys
    from concurrent.futures import ThreadPoolExecutor

    from mycelial.identity import IdentityDenied
    from mycelial.identity.storage import NativeCredentials

    profile = profile_for(human_issuer)
    data = {
        "issuer": profile.issuer.issuer,
        "jwks_uri": profile.issuer.jwks_uri,
        "audiences": sorted(profile.issuer.audiences),
        "principal_id": str(profile.principal.principal_id),
        "subject": profile.principal.subject,
        "client_id": profile.principal.client_id,
        "kind": profile.principal.kind,
        "scopes": sorted(profile.scopes),
        "authorization_endpoint": profile.authorization_endpoint,
        "token_endpoint": profile.token_endpoint,
        "revocation_endpoint": profile.revocation_endpoint,
    }
    profile_path = tmp_path / "public-profile.json"
    profile_path.write_text(json.dumps(data))
    keys = TrustedIssuerKeys(profile.issuer, tls=human_issuer.tls)
    browser = BrowserFlow(human_issuer)
    login = HumanLogin(profile, keys, NativeCredentials(profile.binding), tls=human_issuer.tls)
    script = """
import ssl, sys
from pathlib import Path
from mycelial.identity import IdentityDenied, TrustedIssuerKeys
from mycelial.identity.configuration import load_management_profile
from mycelial.identity.human import HumanLogin
from mycelial.identity.storage import NativeCredentials
profile = load_management_profile(Path(sys.argv[1]))
tls = ssl.create_default_context(cafile=sys.argv[2])
keys = TrustedIssuerKeys(profile.issuer, tls=tls)
login = HumanLogin(profile, keys, NativeCredentials(profile.binding), tls=tls)
try:
    print(login.refresh().thumbprint)
except IdentityDenied as error:
    print(str(error))
    sys.exit(1)
finally:
    login.close()
    keys.close()
"""

    def refresh_process() -> subprocess.CompletedProcess[str]:
        return subprocess.run(
            [
                sys.executable,
                "-I",
                "-c",
                script,
                str(profile_path),
                str(human_issuer.directory / "tls.crt"),
            ],
            capture_output=True,
            text=True,
            timeout=30,
            check=False,
        )

    try:
        attempt = login.begin("http://127.0.0.1:42817/callback")
        callback = browser.authorize(attempt.authorization_url)
        if callback is None:
            pytest.fail("fixture_missing_callback")
        token = login.complete(attempt, callback)
        login.close()
        login = HumanLogin(profile, keys, NativeCredentials(profile.binding), tls=human_issuer.tls)
        with ThreadPoolExecutor(max_workers=2) as pool:
            futures = [pool.submit(refresh_process) for _ in range(2)]
            results = [future.result(timeout=35) for future in futures]
        for result in results:
            assert result.returncode == 0
            assert result.stdout.strip() == token.thumbprint
            assert result.stderr == ""
        assert login.logout() == "revoked"
        stale = refresh_process()
        assert stale.returncode == 1
        assert stale.stdout.strip() == "login_required"
        with pytest.raises(IdentityDenied, match="login_required"):
            login.refresh()
    finally:
        login.logout()
        login.close()
        keys.close()
        browser.close()
