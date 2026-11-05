# Reference runtime research for Q6

Research date: 2026-11-05. Scope: primary-source findings and design recommendations;
no runtime, dependency installation, resolved lockfile or deployed security validation.
Read alongside the approved identity, execution and limits contracts. Their security
requirements and numeric windows remain authoritative.

## Recommended explicit baseline

The table separates an observed release snapshot from a proposed qualification range.
These ranges are design recommendations, not a claim that every combination has been
tested. At implementation, resolve one exact set, commit the lockfile and artifact
hashes, pin container image digests, scan advisories, and run Q7 before release. Do not
use floating `latest` images or silently move significant minor lines. A vulnerable
locked release must be replaced even when it satisfies a numeric range.

| Component | Observed source fact | Recommended initial qualification range |
| --- | --- | --- |
| CPython | 3.14 is in bugfix support, scheduled EOL October 2030; 3.13 remains supported but is security-only. [Python lifecycle](https://devguide.python.org/versions/) | Standard GIL build, `>=3.14,<3.15`, current security patch. Keep the first runtime support matrix to this one minor. |
| PostgreSQL | 17 is supported through 2029-11-08; 17.11 was released 2026-08-13. Upstream recommends current minor fixes. [Version policy](https://www.postgresql.org/support/versioning/), [17.11 notes](https://www.postgresql.org/docs/17/release-17-11.html) | `>=17.11,<18`, current 17.x patch. |
| Keycloak | Downloads and the dated release identify 26.8.1; current DB documentation supports PostgreSQL 17.x. [Downloads](https://www.keycloak.org/downloads), [26.8.1 release](https://github.com/keycloak/keycloak/releases/tag/26.8.1), [databases](https://www.keycloak.org/server/db) | `>=26.8.1,<26.9`; pin the selected official server image digest. Requalify before changing the minor line. |
| FastAPI | PyPI records 0.162.0 uploaded 2026-10-23; its tagged metadata supports Python >=3.10 and Pydantic >=2.9. [Release files](https://pypi.org/project/fastapi/), [tagged metadata](https://raw.githubusercontent.com/fastapi/fastapi/0.162.0/pyproject.toml) | `>=0.162,<0.163`; install explicit components rather than unrelated optional integrations. |
| Uvicorn | PyPI records 0.54.0 uploaded 2026-09-25. [Release files](https://pypi.org/project/uvicorn/) | `>=0.54,<0.55`, ASGI3, one runtime coordinator process per agent; replicas require database-backed coordination. |
| Pydantic | PyPI records 2.14.3 uploaded 2026-11-05. [Release files](https://pypi.org/project/pydantic/) | `>=2.14.3,<2.15`; strict external models, forbidden extra fields and explicit wire-format conversion. |
| SQLAlchemy | PyPI records 2.1.8 uploaded 2026-11-04. The PostgreSQL dialect supports psycopg 3 with sync and async engines. [Release files](https://pypi.org/project/SQLAlchemy/), [dialect](https://docs.sqlalchemy.org/en/21/dialects/postgresql.html#module-sqlalchemy.dialects.postgresql.psycopg) | `>=2.1.8,<2.2`, async runtime sessions, explicit transactions; do not share a session across concurrent tasks. |
| psycopg | 3.3.8 documentation lists Python 3.10–3.15 and PostgreSQL 10–18. Binary packages bundle native libraries; local builds use system libpq. [Installation](https://www.psycopg.org/psycopg3/docs/basic/install.html) | `psycopg>=3.3.8,<3.4`; choose `psycopg[c]` in the built Linux image with patched distro libpq/OpenSSL; binary extra is acceptable for development with its bundled libraries tracked. |
| Alembic | PyPI records 1.20.1 uploaded 2026-10-22. Alembic 1.20 requires SQLAlchemy >=2.0 and Python >=3.10; upstream recommends major/minor pinning. [Release files](https://pypi.org/project/alembic/), [compatibility/versioning](https://alembic.sqlalchemy.org/en/latest/front.html) | `>=1.20.1,<1.21`; one explicit privileged migrator per database, reviewed migrations, no startup-time schema mutation by runtime credentials. |
| HTTP transport | Original HTTPX's published release is 0.28.1. Authlib 1.8 changed its integration to HTTPX2; HTTPX2 2.16.0 was uploaded 2026-10-21 and requires Python >=3.11. [HTTPX releases](https://github.com/encode/httpx/releases), [Authlib releases](https://github.com/authlib/authlib/releases), [HTTPX2 metadata](https://pypi.org/project/httpx2/) | Prefer `httpx2>=2.16,<2.17` for runtime and OAuth transport. Original `httpx>=0.28.1,<0.29` may be a separately locked test dependency where ASGI tooling needs it. Do not assume they are interchangeable imports. |
| OAuth / JOSE | Authlib's changelog records 1.9.5 on 2026-11-05; PyPI's retrieved package snapshot still showed 1.9.4. joserfc 1.8.0 release contains additional JWT/JWK hardening and requires Python >=3.11. [Authlib changelog](https://docs.authlib.org/en/stable/upgrades/changelog.html), [published snapshot](https://pypi.org/project/Authlib/), [joserfc release](https://github.com/authlib/joserfc/releases/tag/1.8.0) | Use the published `Authlib>=1.9.4,<1.10`, `joserfc>=1.8,<1.9`, and compatible patched `cryptography` resolved in the lock. Use only the inspected joserfc-backed client paths and typed joserfc keys; prohibit legacy `authlib.jose` throughout the OAuth/runtime process. The bounded advisory assessment below justifies the 1.9.4 floor without requiring an unpublished artifact; prefer the patched 1.9.5 once its artifact is verified. |
| Test / quality tools | Published snapshots: pytest 9.2.0 (2026-10-27), Ruff 0.17.3 (2026-10-27), mypy 2.4.1 (2026-10-28), uv 0.13.7 (2026-11-03). [pytest](https://pypi.org/project/pytest/), [Ruff](https://pypi.org/project/ruff/), [mypy](https://pypi.org/project/mypy/), [uv](https://pypi.org/project/uv/) | `pytest>=9.2,<9.3`, `ruff>=0.17.3,<0.18`, `mypy>=2.4.1,<2.5`, `uv>=0.13.7,<0.14`; pin exact tools in CI. Configure Ruff's Python target and strict mypy explicitly. |

Same-day documentation and package publication can disagree; the 1.9.5 changelog
is not treated as proof of an available artifact. The selected 1.9.4 baseline was
checked against its published source archive, as detailed below. Dated release
files and versioned source are the evidence for the snapshots, not search snippets.
These recommendations do not assert that older major/minor releases are supported
by their upstream vendors. Recheck upstream support/advisories when implementation
begins. uv minor changes can break interfaces or lockfile schemas, so upgrade the
pinned tool deliberately. [uv version policy](https://docs.astral.sh/uv/reference/policies/versioning/)

## OAuth, DPoP and MFA findings

**Verified:** Keycloak explicitly promoted DPoP from preview to supported in 26.4.
Configure **Require DPoP bound tokens** on every framework client; leaving it off
allows bearer issuance when a proof is omitted. Authorization-code and client-
credentials flows fit the profile; implicit/hybrid flows do not. [Supported-feature
announcement](https://www.keycloak.org/2025/10/dpop-support-26-4), [DPoP configuration](https://www.keycloak.org/securing-apps/dpop)

**Verified:** Authlib documents PKCE and `private_key_jwt`, including its HTTPX2
client integration. Tagged 1.9.4 metadata depends on `cryptography>=45.0.1` and
`joserfc>=1.6.8`; the recommendation above deliberately raises JOSE's floor.
[PKCE client support](https://docs.authlib.org/en/stable/oauth2/client/http/index.html#add-pkce-for-authorization-code), [private-key client
authentication](https://docs.authlib.org/en/stable/oauth2/client/http/httpx.html),
[tagged dependency metadata](https://raw.githubusercontent.com/authlib/authlib/v1.9.4/pyproject.toml)

### Published Authlib 1.9.4 security-path assessment

**Verified artifact:** Read the published 1.9.4 source archive in memory without
installation or execution and matched its SHA-256 to PyPI metadata:
`f55a25f561f1f157ceca64da9df776f469f23715ac89ee338aa2f83dc9774e13`.
[PyPI 1.9.4 metadata](https://pypi.org/pypi/Authlib/1.9.4/json),
[inspected source archive](https://files.pythonhosted.org/packages/b6/1c/4ed575b9e44da3f5ea2c325f50bb3b2016312efffc2b6a62eaf46845bb52/authlib-1.9.4.tar.gz)

The inspected paths establish the following restricted integration:

- `oauth2/rfc7523/auth.py`: `PrivateKeyJWT.sign` accepts typed joserfc RSA/EC/OKP
  keys, otherwise explicitly imports an RSA key; it calls `private_key_jwt_sign`.
- `oauth2/rfc7523/assertion.py`: imports `jwt` from joserfc and calls `jwt.encode`
  with an explicit algorithm list. The helper defaults to a 3,600-second assertion
  lifetime; the framework must construct fresh controlled claims with the agreed
  short expiry and fresh `jti` for every token attempt, explicitly selecting RS256.
- Both `integrations/base_client/sync_openid.py` and `async_openid.py` import
  joserfc JWT, JWK and JWS classes. The OIDC claim classes use joserfc-backed
  registries. Their generic metadata-derived algorithms and default leeway do not
  replace the framework's stricter configured algorithm and timing requirements.
- Scanning Python files outside `authlib/jose/` found legacy JOSE imports only in
  `_joserfc_helpers.py`, inside a compatibility branch guarded by whether
  `authlib.jose` is already in `sys.modules`. Prohibit that module process-wide,
  use typed joserfc keys, and add an integration assertion that the legacy module
  is absent after login, token exchange, refresh and proof verification.

These are source observations of the verified archive, not runtime test results.
[Tagged assertion source](https://github.com/authlib/authlib/blob/v1.9.4/authlib/oauth2/rfc7523/assertion.py),
[typed-key authentication](https://github.com/authlib/authlib/blob/v1.9.4/authlib/oauth2/rfc7523/auth.py),
[sync OIDC](https://raw.githubusercontent.com/authlib/authlib/v1.9.4/authlib/integrations/base_client/sync_openid.py),
[async OIDC](https://raw.githubusercontent.com/authlib/authlib/v1.9.4/authlib/integrations/base_client/async_openid.py),
[compatibility helper](https://github.com/authlib/authlib/blob/v1.9.4/authlib/_joserfc_helpers.py)

**Advisory applicability:** GHSA-f7j6-p4qx-gq99 affects legacy `authlib.jose` when
certain OpenSSH public keys are used as HMAC secrets without algorithm restriction.
The maintainer explicitly recommends restricted algorithms, typed keys or migration
to joserfc. Consequently the 1.9.4 floor is justified for the inspected integration
with the stated legacy-module ban, typed keys and RS256/ES256 allowlists; it is not
a claim that the package is vulnerability-free or that unrestricted 1.9.4 use is
safe. Track the advisory and verify these constraints in the release evidence;
prefer a verified patched artifact when available.
[Maintainer advisory and workarounds](https://github.com/authlib/authlib/security/advisories/GHSA-f7j6-p4qx-gq99)

**Library gap:** Authlib's RFC 9449 feature issue remains open. Do not claim that
Authlib's bearer-resource validator or an ordinary OAuth client provides full DPoP
client and resource-server enforcement. [Maintainer issue](https://github.com/authlib/authlib/issues/315)

**Recommendation:** Build a focused standards adapter for protocol orchestration,
using Authlib for OAuth/PKCE/client assertions and joserfc/cryptography for key
creation, JWS verification/signing and RFC 7638 thumbprints. No handwritten RSA,
ECDSA, signature encoding or key arithmetic. Framework code owns trusted endpoint
selection, bounded fetches, exact token-purpose/principal/audience checks, public-
only proof-JWK checks, `htu`/`htm`/`ath`/time/nonce binding, cross-replica replay
consumption, fresh proof creation per HTTP attempt and scheme-downgrade rejection.
Separate authorization-server and resource-server nonces. Do not automatically
repeat a potentially effectful business operation merely because transport failed.
[DPoP standard](https://www.rfc-editor.org/rfc/rfc9449.html), [JWK thumbprints](https://jose.authlib.org/en/rfc/7638/)

A verified JWS is not validated application claims. joserfc exposes claims
validation separately, and its generic list matching does not establish this
project's stricter audience or principal relationships. Allowlist RS256 for issuer
and client assertions, ES256 for proofs, and explicitly require every agreed claim.
Never use caller-controlled `jku`/`x5u` to discover trust. [JWT validation](https://jose.authlib.org/en/guide/jwt/)

**Verified:** Keycloak's ACR mapper implements both access- and ID-token mapping,
with independent inclusion configuration; it maps achieved LoA, rather than merely
copying a user-supplied string. Client settings distinguish default ACR from minimum
ACR enforcement. [Versioned mapper source](https://raw.githubusercontent.com/keycloak/keycloak/26.4.0/services/src/main/java/org/keycloak/protocol/oidc/mappers/AcrProtocolMapper.java),
[minimum ACR guidance](https://www.keycloak.org/docs/latest/server_admin/index.html#_oidc_clients)

**Recommendation:** Map `mycelial:mfa` to LoA 2, require that minimum on human CLI
clients, and configure a browser flow that actually requires password plus OTP or
another approved second factor. Enable the ACR mapper in the access token and ID
token; request PKCE S256 and the assurance assertion. Require exact access-token
`acr` at management APIs. An LoA number or hardcoded claim alone does not demonstrate
MFA. Integration tests must reject password-only login, assurance downgrade, missing
access-token ACR and ID-token substitution, and exercise refreshed tokens and SSO.

## Operational implications

**Recommendation:** Use SQLAlchemy's bounded pool as the single pool owner rather
than stacking it over an independent psycopg pool. Configure pool timeout,
`pool_pre_ping`, PostgreSQL statement/lock/idle-transaction timeouts and separate
connection budgets for control versus ordinary work. Pre-ping cannot recover a lost
in-flight transaction; retry only classified transaction-safe work and preserve
uncertain external effects. [SQLAlchemy pooling](https://docs.sqlalchemy.org/en/21/core/pooling.html)

Pydantic defaults permit coercion, and strict JSON validation still intentionally
accepts some string representations. Enforce explicit timestamp/UUID/decimal wire
rules and JSON-schema semantics rather than assuming `strict=True` implements all
protocol requirements. [Strict mode](https://pydantic.dev/docs/validation/latest/concepts/strict_mode/)

Trust proxy headers only from configured ingress addresses and reconstruct DPoP's
external URI from trusted routing. Never use Uvicorn's `forwarded-allow-ips='*'` on
an exposed socket. Set its concurrency/timeouts, plus application/ingress byte,
header, decompression and read-deadline limits; the incomplete-event buffer is not
a complete body-size limit. [Uvicorn settings](https://uvicorn.dev/settings/)

**Verified Linux limitation:** Rootless Docker runs daemon and containers in user
namespaces, but its documented cgroup support requires cgroup v2 and systemd;
AppArmor container confinement and checkpointing are listed as unsupported.
Ubuntu's AppArmor permission for RootlessKit to create user namespaces is a distinct
host prerequisite. [Rootless architecture](https://docs.docker.com/engine/security/rootless/),
[limitations](https://docs.docker.com/engine/security/rootless/troubleshoot/)

**Recommendation:** Reference Linux uses a dedicated unprivileged supervisor
account and rootless Docker with effective cgroup v2 delegation, non-root worker
UIDs, all capabilities dropped, no-new-privileges, supported seccomp, read-only
rootfs, bounded tmpfs/scratch/output, no engine socket/devices/host namespaces,
network disabled for workers and protected local broker access. Do not promise
AppArmor in this rootless profile. Verify actual memory/CPU/PID limits and blocked
syscalls during readiness; fail closed rather than accepting ignored flags. Default
Docker containers have no resource limits. Containers share the host kernel and
are not a guarantee against a kernel exploit; local process mode remains trusted
development only. [Resource controls](https://docs.docker.com/engine/containers/resource_constraints/),
[seccomp requirements](https://docs.docker.com/engine/security/seccomp/)

Q7 must validate the exact built stack: real Keycloak flows and key rotation,
client assertions, adversarial DPoP and replay races across restart/replicas,
proxy normalization, current membership enforcement, bounded DB/HTTP pools,
migration/restore recovery, and effective container restrictions. Documentation
and package metadata establish design feasibility, not runtime correctness.
