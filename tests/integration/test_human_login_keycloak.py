"""Qualify the pinned real browser flow without emitting synthetic credentials."""

from __future__ import annotations

import os
import platform
from collections.abc import Iterator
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

pytestmark = [
    pytest.mark.identity_integration,
    pytest.mark.acceptance("A17", "A60", "A81"),
    pytest.mark.skipif(
        os.environ.get("MYCELIAL_IDENTITY_INTEGRATION") != "1" or platform.system() != "Linux",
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
        assert login.logout() == "revoked"
        browser.steps.clear()
        second = login.begin("http://127.0.0.1:42817/callback")
        callback = browser.authorize(second.authorization_url)
        if callback is None:
            pytest.fail("fixture_missing_sso_callback")
        login.complete(second, callback)
        assert browser.steps == []
        assert login.logout() == "revoked"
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
