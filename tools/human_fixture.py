"""Exercise the real issuer's browser HTML forms, cookies and two-factor flow.

This test-only user agent submits generated synthetic passwords and OTPs directly
on the pinned issuer origin. The product CLI never receives those credentials.
HTML execution/rendering is not tested by this protocol compatibility harness.
"""

from __future__ import annotations

import json
import secrets
import struct
import time
from dataclasses import dataclass, field
from html.parser import HTMLParser
from typing import Any
from urllib.parse import urljoin, urlsplit

import httpx2
from cryptography.hazmat.primitives import hashes, hmac

from tools.identity_fixture import IdentityFixture, client_config

HUMAN_SUBJECT = "00000000-0000-4000-8000-000000000301"
HUMAN_CLIENT = "management-cli"
HUMAN_CLIENT_UUID = "00000000-0000-4000-8000-000000000302"
AUTOMATION_UUID = "00000000-0000-4000-8000-000000000303"
AUTOMATION_SUBJECT = "00000000-0000-4000-8000-000000000304"
HUMAN_AUDIENCE = "mycelial:owner:compat"
HUMAN_SCOPE = "goals:read"


def execution(
    authenticator: str, priority: int, requirement: str = "REQUIRED", **extra: Any
) -> dict[str, Any]:
    """Describe an upstream Keycloak authentication execution."""
    return {
        "authenticator": authenticator,
        "priority": priority,
        "requirement": requirement,
        "userSetupAllowed": False,
        **extra,
    }


@dataclass
class HumanIdentityFixture(IdentityFixture):
    """Add a native public client, real MFA user and independently scoped service."""

    human_username: str = "fixture-human"
    human_password: str = field(default_factory=lambda: secrets.token_urlsafe(32), repr=False)
    otp_secret: str = field(default_factory=lambda: secrets.token_hex(20), repr=False)

    _last_otp_counter: int = field(default=-1, repr=False)

    def configure_realm(self, realm: dict[str, Any]) -> None:
        """Require minimum LoA 2, map achieved assurance, and rotate refresh tokens."""
        realm.update(
            {
                "browserFlow": "mycelial-browser",
                "registrationAllowed": False,
                "resetPasswordAllowed": False,
                "revokeRefreshToken": True,
                "refreshTokenMaxReuse": 0,
                "ssoSessionIdleTimeout": 600,
                "ssoSessionMaxLifespan": 1800,
                "otpPolicyType": "totp",
                "otpPolicyAlgorithm": "HmacSHA256",
                "otpPolicyDigits": 6,
                "otpPolicyPeriod": 30,
                "otpPolicyLookAheadWindow": 1,
            }
        )
        realm["authenticatorConfig"] = [
            {
                "alias": f"level-{level}",
                "config": {"loa-condition-level": str(level), "loa-max-age": "300"},
            }
            for level in (1, 2)
        ]
        realm["authenticationFlows"].extend(
            [
                {
                    "alias": "mycelial-browser",
                    "providerId": "basic-flow",
                    "topLevel": True,
                    "builtIn": False,
                    "authenticationExecutions": [
                        execution("auth-cookie", 10, "ALTERNATIVE"),
                        execution(
                            "",
                            20,
                            "ALTERNATIVE",
                            authenticatorFlow=True,
                            flowAlias="mycelial-forms",
                        ),
                    ],
                },
                {
                    "alias": "mycelial-forms",
                    "providerId": "basic-flow",
                    "topLevel": False,
                    "builtIn": False,
                    "authenticationExecutions": [
                        execution(
                            "",
                            level * 10,
                            "CONDITIONAL",
                            authenticatorFlow=True,
                            flowAlias=f"mycelial-level-{level}",
                        )
                        for level in (1, 2)
                    ],
                },
                *[
                    {
                        "alias": f"mycelial-level-{level}",
                        "providerId": "basic-flow",
                        "topLevel": False,
                        "builtIn": False,
                        "authenticationExecutions": [
                            execution(
                                "conditional-level-of-authentication",
                                10,
                                authenticatorConfig=f"level-{level}",
                            ),
                            execution(authenticator, 20),
                        ],
                    }
                    for level, authenticator in (
                        (1, "auth-username-password-form"),
                        (2, "auth-otp-form"),
                    )
                ],
            ]
        )
        realm["clientScopes"].append(
            {
                "name": HUMAN_SCOPE,
                "protocol": "openid-connect",
                "attributes": {"include.in.token.scope": "true"},
            }
        )
        # Reuse only access-purpose/audience mapper shapes; native clients never
        # receive service-account authentication or the strict assertion provider.
        template = client_config("unused", self.service_key, framework=True)
        mappers = template["protocolMappers"]
        mappers[1]["config"]["included.custom.audience"] = HUMAN_AUDIENCE
        # Removing the default basic scope also removes its maintained subject
        # mapper. Persistent browser sessions need this explicit access claim;
        # transient service sessions receive sub from TokenManager directly.
        mappers.append(
            {
                "name": "registered-subject",
                "protocol": "openid-connect",
                "protocolMapper": "oidc-sub-mapper",
                "config": {"access.token.claim": "true"},
            }
        )
        native = {
            "id": HUMAN_CLIENT_UUID,
            "clientId": HUMAN_CLIENT,
            "enabled": True,
            "protocol": "openid-connect",
            "publicClient": True,
            "standardFlowEnabled": True,
            "implicitFlowEnabled": False,
            "directAccessGrantsEnabled": False,
            "serviceAccountsEnabled": False,
            "fullScopeAllowed": False,
            "redirectUris": ["http://127.0.0.1/callback"],
            "webOrigins": [],
            "defaultClientScopes": [HUMAN_SCOPE],
            "optionalClientScopes": [],
            "attributes": {
                "pkce.code.challenge.method": "S256",
                "dpop.bound.access.tokens": "true",
                "access.token.signed.response.alg": "RS256",
                "id.token.signed.response.alg": "RS256",
                "acr.loa.map": json.dumps({"mycelial:password": 1, "mycelial:mfa": 2}),
                "minimum.acr.value": "mycelial:mfa",
            },
            "protocolMappers": [
                *mappers,
                {
                    "name": "actual-authentication-time",
                    "protocol": "openid-connect",
                    "protocolMapper": "oidc-usersessionmodel-note-mapper",
                    "config": {
                        "user.session.note": "AUTH_TIME",
                        "claim.name": "auth_time",
                        "jsonType.label": "long",
                        "access.token.claim": "true",
                        "id.token.claim": "true",
                    },
                },
                {
                    "name": "achieved-assurance",
                    "protocol": "openid-connect",
                    "protocolMapper": "oidc-acr-mapper",
                    "config": {"access.token.claim": "true", "id.token.claim": "true"},
                },
            ],
        }
        automation = client_config("owner-automation", self.service_key, framework=True)
        automation.update(
            {
                "id": AUTOMATION_UUID,
                "defaultClientScopes": [HUMAN_SCOPE],
                "protocolMappers": mappers,
            }
        )
        realm["clients"].extend([native, automation])
        realm["users"].extend(
            [
                {
                    "id": HUMAN_SUBJECT,
                    "username": "fixture-human",
                    "enabled": True,
                    "email": "fixture@example.test",
                    "emailVerified": True,
                    "firstName": "Synthetic",
                    "lastName": "Owner",
                    "credentials": [
                        {"type": "password", "value": self.human_password, "temporary": False},
                        {
                            "type": "otp",
                            "secretData": json.dumps({"value": self.otp_secret}),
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
                {
                    "id": AUTOMATION_SUBJECT,
                    "username": "service-account-owner-automation",
                    "enabled": True,
                    "serviceAccountClientId": "owner-automation",
                },
            ]
        )

    def otp(self) -> str:
        """Generate the fixture user's RFC 6238 code using maintained crypto primitives."""
        deadline = time.monotonic() + 31
        while int(time.time()) // 30 == self._last_otp_counter:
            if time.monotonic() >= deadline:
                raise RuntimeError("fixture_otp_clock_did_not_advance")
            time.sleep(0.1)
        self._last_otp_counter = int(time.time()) // 30
        signer = hmac.HMAC(self.otp_secret.encode(), hashes.SHA256())
        signer.update(struct.pack(">Q", self._last_otp_counter))
        digest = signer.finalize()
        offset = digest[-1] & 15
        value = int.from_bytes(digest[offset : offset + 4]) & 0x7FFFFFFF
        return f"{value % 1000000:06d}"


class _Forms(HTMLParser):
    def __init__(self) -> None:
        super().__init__(convert_charrefs=True)
        self.action: str | None = None
        self.fields: dict[str, str] = {}

    def handle_starttag(self, tag: str, attrs: list[tuple[str, str | None]]) -> None:
        data = dict(attrs)
        if tag == "form" and data.get("id") in {"kc-form-login", "kc-otp-login-form"}:
            self.action = data.get("action")
        if tag == "input" and data.get("name"):
            self.fields[str(data["name"])] = data.get("value") or ""


class BrowserFlow:
    """Follow only the fixed fixture origin; return loopback redirects without fetching them."""

    def __init__(self, fixture: HumanIdentityFixture) -> None:
        """Create a cookie-preserving browser-protocol session on the fixture TLS root."""
        self.fixture = fixture
        self.client = httpx2.Client(
            verify=fixture.tls, trust_env=False, follow_redirects=False, timeout=5
        )
        self.origin = urlsplit(fixture.issuer).netloc
        self.steps: list[str] = []

    def close(self) -> None:
        """Discard browser cookies and sockets."""
        self.client.close()

    def authorize(self, url: str, *, password_only: bool = False) -> str | None:
        """Submit real forms and optional OTP; never follow a code to an external origin."""
        response = self.client.get(url)
        for _ in range(12):
            location = response.headers.get("location")
            if location:
                target = urljoin(str(response.url), location)
                parsed = urlsplit(target)
                if (
                    parsed.scheme == "http"
                    and parsed.hostname == "127.0.0.1"
                    and parsed.path == "/callback"
                ):
                    return target
                if parsed.scheme != "https" or parsed.netloc != self.origin:
                    raise RuntimeError("fixture_browser_redirect_rejected")
                response = self.client.get(target)
                continue
            if len(response.content) > 262144:
                raise RuntimeError("fixture_browser_response_limit")
            form = _Forms()
            form.feed(response.text)
            if not form.action:
                raise RuntimeError(f"fixture_browser_missing_form_{response.status_code}")
            target = urljoin(str(response.url), form.action)
            parsed = urlsplit(target)
            if parsed.scheme != "https" or parsed.netloc != self.origin:
                raise RuntimeError("fixture_browser_form_rejected")
            if "username" in form.fields:
                self.steps.append("password")
                form.fields.update(
                    {
                        "username": self.fixture.human_username,
                        "password": self.fixture.human_password,
                    }
                )
            elif "otp" in form.fields:
                self.steps.append("otp")
                if password_only:
                    return None
                form.fields["otp"] = self.fixture.otp()
            else:
                raise RuntimeError("fixture_browser_unexpected_form")
            response = self.client.post(target, data=form.fields)
        raise RuntimeError("fixture_browser_step_limit")
