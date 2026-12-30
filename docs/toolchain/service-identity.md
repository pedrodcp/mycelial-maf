# Service identity compatibility

Ticket: [02 — Prove service identity compatibility](../../.scratch/framework-implementation/issues/02-service-identity-compatibility.md).
Contract: [approved identity profile](../contracts/v1/identity-and-membership.md).

The compatibility harness obtains tokens from real Keycloak, verifies the selected
service profile, and consumes DPoP proofs in PostgreSQL before returning stable
principal/receiver IDs. Application HTTP routes, membership, owner policy, business
request deduplication and durable registry-driven revocation remain later tickets.
The Python interfaces are exported by `mycelial.identity`; no service/identity CLI
command is enabled by this compatibility work.

## Reproduce

Install the [frozen Python environment](README.md) first. The real fixture requires
a Linux host with Docker, host networking, and Temurin **21.0.13+9** (`javac
21.0.13` and `jar` on PATH). It selects the host's committed immutable manifest
from [images.lock.json](images.lock.json): Keycloak **26.8.4** and PostgreSQL
**17.12**. The CI profile is Ubuntu 24.04 x86-64. Committed arm64 manifests are
available but are not qualified by the x86-64 run. A Mac has no container mode; it
uses the [host process mode](host-processes.md).

```sh
.venv/bin/uv sync --frozen --all-groups --no-editable --no-build-isolation --reinstall-package mycelial-maf
.venv/bin/pytest tests/test_service_identity.py -q
.venv/bin/mypy
MYCELIAL_IDENTITY_INTEGRATION=1 .venv/bin/pytest tests/integration/test_service_identity_keycloak.py --tb=short --no-showlocals --junitxml=build/identity-results.xml
.venv/bin/python tools/check.py
```

The [identity workflow](../../.github/workflows/identity-compatibility.yml) runs the
real test command and uploads the result XML and public provider build manifest.
Short tracebacks, disabled locals and assertions on previously assigned safe
results keep credential arguments out of failure diagnostics. Do not enable
local-variable dumps, HTTP wire debugging,
or container-log uploads. The fixture uses generated disposable keys/passwords,
private temporary files, a one-day explicitly trusted localhost CA, loopback
listeners, bounded container resources, and removes its own containers/files.
It is an operator test harness, not a production deployment or worker sandbox.

## Exact issuer configuration

`tools/identity_fixture.py` is the executable configuration, not a reusable realm
export containing generated credentials. It creates realm `mycelial-identity-compat`
with TLS required, 295-second access tokens, no default/optional provider scopes,
and disabled implicit, browser and password grants for these service clients.

MAF refuses an access token that lives longer than 300 seconds. Keycloak reads its
clock two times for one token: first for the start, then for the end. If a new second
starts between the two, the token lives one second longer than the realm says. Set the
realm to 295 seconds or less. At 300 seconds, a correct caller can sometimes get `401`.

The exact service client is `agent-a`, registered with its generated RSA public
JWK (`RS256`, `sig`, key ID `client-a-1`); its fixed service-account subject is
`00000000-0000-4000-8000-000000000201`. The sole assigned scope is
`peer:work:request`, sole API audience is `mycelial:peers:compat`, and DPoP is
mandatory. The access-token mapper sets `mycelial_token_use=access` and excludes
ID tokens. Issuer/client signatures are RS256; proof keys are P-256/ES256.
The fixture-only `fixture-operator` client administers this disposable realm;
it is separate from framework identities and uses signed assertions.

Both clients select `mycelial-strict-private-key-jwt`, a required issuer extension.
Its authentication flow retains Keycloak's client-secret alternative for internal
provider compatibility, but registered framework/operator clients select the
strict authenticator explicitly. A client-secret method cannot authenticate them.

## Required strict assertion provider

Stock Keycloak 26.8.1 accepted the harness's signed 301-second assertion despite
the configured 30-second maximum. The upstream
[active-token validator](https://github.com/keycloak/keycloak/blob/26.8.1/services/src/main/java/org/keycloak/authentication/authenticators/client/AbstractBaseJWTValidator.java)
caps replay-cache lifetime when `iat` exists rather than checking `exp - iat`.
The [client validator](https://github.com/keycloak/keycloak/blob/26.8.1/services/src/main/java/org/keycloak/authentication/authenticators/client/JWTClientValidator.java)
also permits provider-wide audiences and a 15-second future-issue allowance.

The user-approved [strict provider](../../integrations/keycloak/src/org/mycelial/identity/StrictPrivateKeyJwt.java)
adds denial-only checks: bounded/duplicate-free claim JSON, RS256, integer times,
nonempty bounded IDs, exact scalar endpoint audience, exact `iss=sub`,
`0 < exp-iat <= 30`, at most five seconds future issue time, and unexpired
assertions. It requires the exact registered client configuration. Keycloak's
maintained authenticator still validates the registered client's signature,
client binding, activity and single-use assertion ID. The extension never grants
authentication on the basis of parsed unsigned claims and fails startup on a
different Keycloak version.

The vendor `token.endpoint.auth.signing.max.exp` is deliberately **60**: the
extension enforces the actual 30-second declared validity, while the vendor cache
must retain a valid assertion issued up to five seconds ahead for its remaining
lifetime. Setting that cache cap to 30 could forget an otherwise valid assertion
before its expiry. The extension and exact client configuration are part of this
compatibility profile; stock Keycloak alone has not passed it.

`tools/keycloak_provider.py` compiles with `--release 21`, disabled annotation
processing and warnings treated as errors, against jars copied only from the
pinned issuer image. It downloads no Maven dependencies. The jar uses fixed
archive timestamps; `build/identity-provider-manifest.json` records compiler,
configured distribution, image reference, provider digest and every classpath-jar
digest. The Python dependencies remain governed by the unchanged `uv.lock`.

Fixtures boot the issuer from a derived local image, not the pinned image
directly. `optimized_issuer_image` builds it once, with the network disabled. It
starts `FROM` the pinned digest, adds the compiled provider, and runs
`kc.sh build --db=postgres`, so containers start with `start --optimized`.
Without this, every plain `start` repeated Keycloak's build step: on the live
authority module, the two issuer boots dropped from 146 s to 68 s. The tag
`mycelial-keycloak-optimized:<digest>` hashes the pinned base reference, the
compiler version, the build options and every file under
`integrations/keycloak/`. A changed input produces a new tag, and reuse also
requires the image's input label to match. The provider manifest is stored as a
label and rewritten to `build/identity-provider-manifest.json` whenever the
image is reused. Each tag adds about 6 MB beyond the shared base layers. Remove
stale tags with `docker image rm`. Runtime options (hostname, TLS, database and
SPI settings) stay on each container's command line or configuration file.

Keycloak includes `cnf.kc-jkt-type=DPoP` alongside `cnf.jkt`. The verifier accepts
that exact tag or its absence, checks `jkt` against the proof key, and rejects
other methods/additional confirmation fields. Metadata cannot widen authority.

## Boundary and evidence map

| Acceptance slice | Tests and observed boundary | Deferred coverage |
| --- | --- | --- |
| A58 | Offline signed wrong issuer/audience/purpose/client/role claims; real sender-bound token and method/URI/nonce/token-hash/key/scheme/role denials | Application routes, path/body binding, full owner-management separation |
| A59 | Real PostgreSQL atomic proof race across independent verifier processes, verifier restart, server restart, unavailable-store denial, fresh-proof retry preserving authenticated IDs | Business request/task deduplication and allocation accounting |
| A63 | Bounded trusted JWKS refresh/outage tests; real issuer rotation with retained old key, explicit compromise denial, registered client/proof rotation preserving principal | Durable key lifecycle registry, live membership/revocation propagation and full 305-second deployed overlap |
| A81 | Real signed client authentication, missing-proof denial, single-use assertions, strict 30-second validity and malformed/binding denials; frozen typed JOSE libraries and prior legacy-import guard | Human PKCE/MFA/ID-token qualification in ticket 03 and integrated release gates |

The monotonic JWKS cache clock advances in tests to exercise the 60-second
refresh interval without sleeping; real signatures/tokens and real issuer key
rotation are still verified. Offline JWKS transports model stale keys/outages.
Known public keys can verify until their 300-second freshness bound; explicit
compromise denies immediately within this process. Trusted registries must persist
and reapply revocations before later application services accept requests.

Identity HTTP uses a cancellable five-second request deadline covering connection,
headers and body, plus the existing phase/byte/header bounds. Synchronous public
callers enter a four-slot worker bridge with at most one second admission wait;
each request owns and closes an async client, rather than sharing connections
across event loops. DNS lookup alone runs in a killable isolated Python process
with an empty environment, hostname/port arguments, and at most sixteen public
numeric addresses/4 KiB output. It receives no credentials or TLS context. Timeout
terminates and reaps that helper, avoiding Python's blocking resolver-executor
shutdown. Connections use those numeric addresses while preserving the original
HTTP Host, TLS SNI and certificate hostname through the locked transport's
`sni_hostname` extension. Only pre-dispatch connection failures may try another
address; a failed/uncertain HTTP exchange is never retried by this adapter.

An adapter uses the found addresses again for 30 seconds, for at most 64 names. An address is
only a place to connect: each connection still proves the configured name by certificate. If no
known address accepts a connection, the adapter looks the name up again, once. A numeric address
needs no helper. The [protected broker](broker.md) does not reuse an answer, because there each
answer must pass the destination rules.

No more than four network requests/resolver helpers run per adapter. The real
localhost TLS regression continuously trickles headers and must deny before its
test tolerance of 5.8 seconds; a stalled-resolver system-boundary regression also
requires helper termination before returning. Inactivity timeouts and per-request
`asyncio.run` with blocking DNS both failed deadline qualification before the fix.

Replay verifiers use a distinct SELECT/INSERT-only role, one-slot pools and short
connection/statement/lock timeouts. Operator-only schema setup is in
`tools/identity_schema.sql`; consumers neither create tables nor fall back to
memory/SQLite. Only receiver, thumbprint, proof ID and timestamps persist;
raw credentials/proofs do not. Consumption commits before authentication returns,
with a unique receiver/key/proof tuple and at least 120 seconds retention.
Cleanup automation belongs to ticket 29; the compatibility store does not delete
rows automatically. The shared database fault runs last because it also closes
Keycloak's own pool connections; it qualifies replay recovery, not IdP recovery.

Qualification at `9d95c24`: [real Linux integration](https://github.com/pedrodcp/mycelial-maf/actions/runs/42185935245)
passes all 23 tests; local full verification passes 66 tests with those 23 Linux
cases explicitly skipped. Both independent review axes have zero remaining
findings. The [ticket's Answer](../../.scratch/framework-implementation/issues/02-service-identity-compatibility.md)
records commands, provider digest, CI evidence and limits. This contributes the
listed slices without declaring M0, complete acceptance IDs or release gates passed.
