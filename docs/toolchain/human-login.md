# Human management login compatibility

Ticket [03](../../.scratch/framework-implementation/issues/03-human-management-login.md)
adds human authentication through the public SDK and `mycelial auth` CLI. The
[service guide](service-identity.md) supplies the pinned Keycloak 26.8.1,
PostgreSQL 17.11, strict assertion provider, Java and Python reproduction baseline.
Application routes and live role/membership registries belong to later tickets.

## Operator profile

Provision each owner-management issuer independently from the network issuer.
Register the human's exact issuer, subject and public client; never derive an owner
or administrator role from a browser input, realm role or agent token. An owner
profile selects `owner_human`; a network administration profile selects
`network_admin` and the independently configured network issuer/audience/scopes.
The receiving API must also have the corresponding registered principal record.

The CLI reads a bounded public JSON profile with exactly these fields (replace
synthetic values with explicitly provisioned public metadata):

```json
{
  "issuer": "https://owner.example.test/realms/owner",
  "jwks_uri": "https://owner.example.test/realms/owner/protocol/openid-connect/certs",
  "audiences": ["mycelial:owner:example"],
  "principal_id": "00000000-0000-4000-8000-000000000301",
  "subject": "registered-human-subject",
  "client_id": "management-cli",
  "kind": "owner_human",
  "scopes": ["openid", "goals:read"],
  "authorization_endpoint": "https://owner.example.test/realms/owner/protocol/openid-connect/auth",
  "token_endpoint": "https://owner.example.test/realms/owner/protocol/openid-connect/token",
  "revocation_endpoint": "https://owner.example.test/realms/owner/protocol/openid-connect/revoke"
}
```

This profile is trusted operator configuration, not an enrollment mechanism or a
permission grant. It contains no private key, password, access token or refresh
token. Review its endpoints before use. The CLI never fetches discovery data or
follows token/JWKS redirects. HTTPS uses system roots or an explicit `--ca-file`.

## Required reference issuer configuration

[The executable fixture](../../tools/human_fixture.py) specifies the exact
configuration; it is a disposable compatibility fixture, not a deployment recipe.
It adds these settings to the locked service fixture:

- Public native client; standard authorization-code flow enabled; implicit,
  password and service-account grants disabled. Require PKCE S256 and DPoP.
- Register `http://127.0.0.1/callback`. Pinned Keycloak's native-loopback matching
  permits a dynamically chosen port for this exact loopback host/path; do not use
  a wildcard host or path. The CLI binds its port before opening the browser.
- `acr.loa.map` maps `mycelial:password` to 1 and `mycelial:mfa` to 2.
  `minimum.acr.value` is `mycelial:mfa`; requesting a lower ACR cannot skip MFA.
- Browser flow uses the maintained cookie authenticator plus conditional LoA 1
  username/password and LoA 2 OTP subflows. Successful assurance is retained for
  300 seconds in this fixture. The `oidc-acr-mapper` projects achieved assurance
  into both ID and access tokens; never replace it with a hardcoded MFA claim.
- Use an access-only `mycelial_token_use=access` mapper and the exact API audience.
  Remove default role/audience scopes, but explicitly add the maintained
  `oidc-sub-mapper` to access tokens: removing the default `basic` scope also
  removes its subject mapper for persistent browser sessions. Also retain the
  standard authentication-time mapper (`oidc-usersessionmodel-note-mapper`,
  `user.session.note=AUTH_TIME`, `claim.name=auth_time`, `jsonType.label=long`)
  in ID/access tokens. These are the two maintained `basic` scope claims; no
  assurance or identity value is hardcoded. Transient service sessions get a subject
  directly from TokenManager. Access and ID tokens last at most 300s.
- Enable refresh rotation with `revokeRefreshToken=true` and
  `refreshTokenMaxReuse=0`. No offline scope. Fixture SSO idle/max are 600/1800s.
- Register automation separately with private-key client authentication, its own
  service subject and limited scopes. It is never a human or an agent promoted
  to owner authority and has no automatic approval permission.

The fixture uses a generated synthetic password and TOTP HMAC-SHA256 seed. Only
the test browser-protocol user agent submits these directly to the fixture IdP.
The product CLI does not collect them. The harness exercises real HTML forms,
cookies, MFA and token endpoints; it does not render HTML or run browser JavaScript.

Upstream source anchors for this configuration are
[Keycloak's LoA flow test](https://github.com/keycloak/keycloak/blob/26.8.1/testsuite/integration-arquillian/tests/base/src/test/java/org/keycloak/testsuite/forms/LevelOfAssuranceFlowTest.java),
[achieved-ACR mapper](https://github.com/keycloak/keycloak/blob/26.8.1/services/src/main/java/org/keycloak/protocol/oidc/mappers/AcrProtocolMapper.java),
[subject mapper](https://github.com/keycloak/keycloak/blob/26.8.1/services/src/main/java/org/keycloak/protocol/oidc/mappers/SubMapper.java),
and [native redirect matching](https://github.com/keycloak/keycloak/blob/26.8.1/services/src/main/java/org/keycloak/protocol/oidc/utils/RedirectUtils.java).
The maintained [Keycloak DPoP guide](https://www.keycloak.org/securing-apps/dpop)
explains public-client refresh-token binding; the pinned compatibility tests,
rather than an assumption about generic bearer middleware, are the evidence.

## CLI and SDK sessions

```sh
.venv/bin/mycelial auth login --profile owner-profile.json
.venv/bin/mycelial auth refresh --profile owner-profile.json
.venv/bin/mycelial auth logout --profile owner-profile.json
```

`login` opens the system browser, requests S256, state, nonce, MFA and `dpop_jkt`,
and listens only on IPv4 loopback. The callback has a 180s deadline, a bounded
request count, byte/header limits and short per-connection deadlines. Wrong-host
or unrelated callbacks cannot consume its state. Matching callbacks are single
use and checked against the exact issuer/redirect before token exchange.

The SDK's `HumanLogin`, `ManagementProfile`, `EphemeralCredentials` and
`NativeCredentials` are in `mycelial.identity.human` / `.storage`; the shared
browser adapter is `mycelial.identity.browser.browser_login`. Both ID and access
JWTs are verified using pinned trusted JWKS, selected RS256 signatures, exact
identity/audiences and MFA. The initial ID token additionally binds the login nonce and is never used as
API authority. [OIDC Core 12.2](https://openid.net/specs/openid-connect-core-1_0.html#RefreshTokenResponse)
normally omits nonce from refreshed ID tokens; if present it must match the
original nonce. A refreshed authentication-time claim must match the retained
original authentication time. Access tokens require the purpose marker, exact
requested scope set and the bound P-256 proof key. Returned access material has a
redacted representation and is not stored in the native credential item.

Default persistent storage explicitly instantiates the built-in macOS Keychain
or Linux Secret Service backend, without discovering keyring plugins or honoring
fallback backend configuration. The native item holds only the rotating refresh
credential, DPoP private key, nonce, original authentication time and a hash binding the complete operator
profile. Plaintext/file/chained backends are not accepted. Backend errors deny
operation and never select a fallback automatically.

Without an available native store, explicitly select memory-only mode:

```sh
.venv/bin/mycelial auth login --profile owner-profile.json --ephemeral
```

This CLI invocation verifies login and discards the ephemeral session on exit.
An SDK caller can keep an explicitly ephemeral session alive in its process;
`close()` discards its retained refresh material. Python reference deletion does
not promise cryptographic memory erasure.

A private `~/.mycelial` directory contains empty per-profile lock files (mode
0600, directory 0700, checked owner/type/link count). Never delete live lock files.
They serialize native storage read/rotation/logout across CLI processes and
contain no token or key. A refresh deletes the old native item before dispatch;
a crash, uncertain reply, failed rotation or failed native write requires a fresh
browser login. A stale process reads the current native item under the lock;
it cannot restore a locally logged-out session.

Logout removes local refresh/key material before asking the fixed revocation
endpoint to revoke the refresh token. A remote failure reports
`remote_revocation_uncertain` and exits nonzero; local deletion failure is also
an error. This ends the CLI session. Pinned Keycloak refresh revocation detaches
that client session and removes the user session if it has no other clients;
SSO can therefore require fresh MFA after logout. The harness verifies SSO before
revocation and fresh authentication afterward. Already issued access tokens retain
their separate API verification/revocation lifetime. Live revocation/role registry
integration belongs to later tickets.

## Verification and scope

Local commands, after each package edit:

```sh
UV_CACHE_DIR=.runtime/uv-cache .venv/bin/uv sync --frozen --all-groups --no-editable --no-build-isolation --reinstall-package mycelial-maf --offline
.venv/bin/pytest tests/test_human_login.py
.venv/bin/mypy
.venv/bin/python tools/check.py
```

The identity workflow runs `tests/integration` against the immutable image locks.
It installs Ubuntu's `gnome-keyring`/`dbus-x11`, records their exact package versions,
and unlocks a disposable password-protected Secret Service in a new D-Bus session.
It never uploads the keyring, browser cookies, passwords, token responses or keys.
Only safe JUnit, provider manifest and OS package inventory are preserved.
The environment opt-ins are `MYCELIAL_IDENTITY_INTEGRATION=1` and
`MYCELIAL_NATIVE_CREDENTIALS_INTEGRATION=1`; ordinary local pytest explicitly skips
those real Linux tests. Follow the workflow for the complete native reproduction.

| Acceptance slice | Boundaries/evidence |
| --- | --- |
| A17 | Registered human/agent/automation identity and scope separation at the existing receiver verifier; safe CLI errors and credential handling |
| A60 | Real PKCE/MFA, password-only and lower-ACR denials, SSO, refresh/logout, ID-token substitution, native session restart/concurrency |
| A81 | Selected Authlib S256, joserfc signatures, existing import guard, exact pinned Keycloak and native backend compatibility |

This ticket does not qualify later management routes, live owner/network
registries, membership, approval policy or whole release gates. Exact final run
results and independent findings are recorded in the ticket and review report.
