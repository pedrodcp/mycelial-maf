# Enrollment and exact capability discovery

Ticket: [05 — Enroll agents and discover exact capabilities](../../.scratch/framework-implementation/issues/05-membership-and-directory.md).
Authority: [v1 contracts](../contracts/v1/README.md),
[identity/membership](../contracts/v1/identity-and-membership.md) and
[operations profile](../../.scratch/framework/implementation-and-operations.md).

## Admission and visibility

Start the network using the [private service configuration](services.md), with
`kind = "network"`, equal instance/network IDs and distinct public/control HTTPS
origins. Trusted operator bootstrap registers the exact issuer, subject, client,
principal, agent, owner and network mappings. It also selects the sole current
administrator and distinct network-service principal. These are trusted control
records, not enrollment fields. Use the network issuer/audience for participation;
owner-management credentials retain their separate audience and authority.

Enrollment creates `requested` membership at revision 1, using absent revision 0
for the creation comparison. It grants no directory/work authority. The current
administrator uses real MFA to approve admission or reject a requested admission.
Both commands and records cap `reasonCode` at 256 characters, as clarified with
the user for this ticket. Removed identities retain their binding; there is no
implicit rejoin, owner change or identity replacement.

A registered, unapproved agent may enroll and query only its own status. An
approved agent may read bounded membership facts and directory metadata.
Only the stored current administrator may inspect the review queue. Status
responses contain query/network/agent IDs, state, revision and observation time;
they do not expose other owners' private records. The SDK rejects mismatched,
stale or semantically inconsistent status replies.

Each configured agent/principal is bound to one network. Body/path/network,
principal and provider IDs are checked against those stored relationships;
changing a body cannot establish a second membership or borrow another actor's
quota. Normal enrollment never registers an OAuth client, assigns an owner,
changes public keys or promotes an administrator. Runtime identity mappings
remain read-only; live writable authority and revocation handling belong to 07.

| Listener | Implemented routes | Required scope and relationship |
| --- | --- | --- |
| Public | `POST /v1/networks/{networkId}/enrollment` | `network:membership:enroll`, registered mapped agent |
| Public | `POST .../membership/status` | `network:membership:verify`, self-only before approval; approved agent or sole administrator otherwise |
| Control | `GET .../membership`, `POST .../membership/commands` | `network:membership:admin`, sole administrator with MFA |
| Public | `GET .../directory`, `GET .../capabilities/{agentId}/{name}/{version}/{sha256}` | `network:directory:read`, approved agent |
| Public | `PUT .../directory/{agentId}`, `POST .../capabilities` | `network:directory:publish`, approved agent publishing its own records |

The SDK/CLI expose enrollment, approval, status, review, publication and exact
fetch. The HTTP command accepts removal of a requested admission; suspension and
changes to already admitted memberships remain unavailable until 07. This does
not claim stopping effects, event propagation or peer-exchange revocation.

## Explicit schema/privilege upgrade

Current migration head is `0002_directory`. Runtime startup never creates or
migrates tables. Fresh installations run explicit migration and trusted bootstrap
as described in the service guide. Bootstrap grants the reviewed runtime DML set.
For a database that is already bootstrapped, follow the
[schema migration guide](migrations.md). Its `--runtime-role` option refreshes the grants.
The operator adapter can also do this alone:

```python
from pathlib import Path
from mycelial.services.database import create_pool
from mycelial.services.operator import grant_runtime
from mycelial.services.settings import load_database_settings

engine = create_pool(load_database_settings(Path("migrator.toml")), 1, control=False)
try:
    with engine.begin() as connection:
        grant_runtime(connection, "network_example_runtime")
finally:
    engine.dispose()
```

Use the exact existing runtime role from operator configuration, then restart.
The grant helper does not create/adopt identities, grant DB CONNECT or grant
runtime DDL. Agent runtime roles receive no network-table grants. Network
readiness fails if required publication/membership DML grants are missing.
Migrations are forward-only; use reviewed forward repair or restore procedures.

## Agent and administrator profiles

Agent CLI configuration is strict version-1 JSON with only protected key
references and previously registered identifiers:

```json
{
  "version": 1,
  "networkId": "00000000-0000-4000-8000-000000000400",
  "agentId": "00000000-0000-4000-8000-000000000402",
  "principalId": "00000000-0000-4000-8000-000000000312",
  "clientId": "agent-a",
  "tokenEndpoint": "https://network-idp.example.test/realms/example/protocol/openid-connect/token",
  "assertionKeyFile": "/run/mycelial/agent.assertion.jwk",
  "proofKeyFile": "/run/mycelial/agent.proof.jwk"
}
```

The profile must be owned by the calling UID or root and cannot be group/other
writable. Each key must be a regular nonsymlink file owned by the calling UID,
mode 0400 or 0600. Assertion keys are private RSA 2048–4096 with registered `kid`;
proof keys are private P-256. No token, inline private key, owner assignment or
administrator role belongs in this file. Tokens are acquired in memory using the
existing strict `private_key_jwt`/DPoP client.

Administrators use the [human login profile](human-login.md) with a registered
`network_admin` principal, the network audience, real MFA and `openid`,
`network:membership:admin`, `network:membership:verify` scopes. Merely editing a
local profile cannot establish this authority. If the only administrator is lost, use the
[offline recovery](administrator-recovery.md). Native refresh/proof material
uses protected credential storage. `--ephemeral` explicitly performs browser
login within an administrator command; there is no plaintext fallback.

## SDK and CLI

The typed SDK is `NetworkClient`; `CapabilityDefinition` validates and fingerprints
capability bodies. The agent profile adapter opens the existing service-token
client. Callers retain sessions and close their SDK transports:

```python
import ssl
from pathlib import Path
from uuid import uuid4
from mycelial.services.agent_configuration import load_agent_profile
from mycelial.services.network_client import NetworkClient

profile = load_agent_profile(Path("agent.json"))
tls = ssl.create_default_context(cafile="trust-bundle.crt")
session = profile.token_client(tls)
network = NetworkClient("https://network.example.test:8443/", profile.network_id, session, tls=tls)
try:
    command_id = uuid4()  # Retain this and the exact request inputs for retries.
    requested = network.enroll(profile.agent_id, profile.principal_id,
                               "https://agent.example.test/", command_id=command_id)
    status = network.status([profile.agent_id])
finally:
    network.close()
    session.close()
```

For an administrator SDK session, pass the public origin plus
`control_origin="https://network.example.test:8444/"`; the SDK routes administration
through reserved control capacity. CLI commands take the appropriate origin in
`--url`; administrator status uses the public origin. A private CA bundle supplied
with `--ca-file` must trust both the issuer and service.

Generate a new UUIDv4 once per new command and retain it for an uncertain retry:

```sh
mycelial network enroll --agent-profile agent.json --url https://network.example.test:8443/ --api-base-uri https://agent.example.test/ --command-id 00000000-0000-4000-8000-000000000601 --json
mycelial network status --agent-profile agent.json --url https://network.example.test:8443/ --json
mycelial auth login --profile administrator.json
mycelial network members --profile administrator.json --network-id 00000000-0000-4000-8000-000000000400 --url https://network.example.test:8444/ --limit 25 --json
mycelial membership approve --profile administrator.json --network-id 00000000-0000-4000-8000-000000000400 --url https://network.example.test:8444/ --agent-id 00000000-0000-4000-8000-000000000402 --expected-revision 1 --reason-code registration_reviewed --command-id 00000000-0000-4000-8000-000000000602 --json
```

Before publication, the source owner registers the exact capability definition
through authenticated definition registration. Both services need explicit finite
configuration-retention periods. The network uses its primary service identity to
request current `configuration.publish` permission from that owner; the operator
pins the source control origin rather than trusting an advertisement. Missing
provenance or permission blocks publication, and unbound legacy bodies remain
quarantined. [Backup jobs](backups.md) use a separately registered recipient and
separate permission.

After approval, publish a `CapabilityBody` file, then a complete
`DirectoryPublication` file containing its exact returned reference. Retain the
capability command UUID and exact body for uncertain retries:

```sh
mycelial capability publish --agent-profile agent.json --url https://network.example.test:8443/ --body capability-body.json --command-id 00000000-0000-4000-8000-000000000603 --json
mycelial network publish --agent-profile agent.json --url https://network.example.test:8443/ --publication directory-publication.json --json
mycelial network directory --agent-profile agent.json --url https://network.example.test:8443/ --name example.operation --version 1 --limit 25 --json
mycelial capability fetch --agent-profile agent.json --url https://network.example.test:8443/ --provider-agent-id 00000000-0000-4000-8000-000000000402 --name example.operation --version 1 --sha256 EXACT_RETURNED_DIGEST --json
```

`DirectoryPublication` includes `commandId`, `networkId`, `agentId`, `apiBaseUri`,
`capabilityRefs`, `availability`, `reportedAt` (UTC `Z`) and `expectedRevision`.
Enrollment creates a hidden unpublished directory entry at revision 0; first
publication compares 0 and returns 1. Endpoint changes increment that revision
and preserve agent/owner identity. The SDK's `publish_endpoint` likewise requires
explicit command ID and report time, preserving retry content.

Same principal/command ID/content returns the committed result; changed content
or stale revisions return 409. A retry uses a fresh DPoP proof. Enrollment retries
can return their original requested record after later approval; read status for
current membership. No response implies a capability was installed or executed.

Errors use safe fixed categories. CLI exits: 2 input/configuration, 3
authentication/authority denial, 4 unknown/undisclosed record, 5 conflict, 6 expired
content, 7 overload/unavailable dependency. Required token-provider outages and
HTTP transport failures do not masquerade as invalid credentials. Unexpected
success statuses, wrong reply bindings or altered contract bodies fail validation.

## Contract, paging and resource limits

The canonical semantic body includes all advertised fields and uses RFC 8785
SHA-256. Body/reference provider/name/version must agree. A provider/name/version
cannot be overwritten with another digest. Exact fetch never returns a different
version/digest; definitions remain separate from metadata pages. Accepted contract
retention and controlled handler upgrades are completed by their owning tickets.

Each schema is bounded to 256 KiB; other capability metadata and admission/directory
records are bounded to 64 KiB, within the 1 MiB control-body ceiling. JSON depth is
32; duplicate keys, nonfinite/unsupported canonical numbers and NUL strings/keys
are rejected. Only bundled local schema references and the fixed Draft 2020-12
dialect are accepted. Annotation values are data; arbitrary executable validators
or retrieval URLs cannot be selected by a definition.

Schema-definition checks run one at a time in a fixed trusted subprocess, with
five-second wall admission, a post-startup CPU budget rounded to kernel-second
granularity and a Linux 256 MiB address-space limit. Only schema bytes enter stdin;
no parent credentials/environment are inherited. Standard `-s -P -B` flags disable
user/CWD imports and bytecode writes; the sole environment setting selects libc
malloc so virtual allocator reservations do not invalidate memory admission.
See [CPython command-line/allocator documentation](https://docs.python.org/3.14/using/cmdline.html).
This validation helper is not a job worker or an arbitrary-code sandbox.

The result of a check depends only on the exact bytes. An installed caller can name the local
goal or task that owns a value. Then a repeat of a successful check of the same schema and value
for the same goal or task starts no new helper. The process keeps at most 1024 digests and no
values. A failure is never kept. A value from a peer has no goal or task yet, so each arrival is
checked. The digest includes the goal or task: thus the response time does not tell one agent
that another agent sent the same value. All permission, policy, activation and expiry checks
still run each time.

Directory filters are exact `agentId`, `name`, `version`, `sha256`, `availability`.
Name/version selectors are at most 2048 characters; total query is at most 4096
bytes. Canonical encoded contract target URIs remain at most 2048 bytes. Reserved
characters and Unicode names are encoded as individual path segments and bound
to DPoP using the original encoded path. No decoding step substitutes another name.

Pages default to 25, maximum 100; record bodies are never bundled into pages.
Response byte bounds can shorten a page. Continuations are opaque, at most 512
URL-safe characters, and bind caller/network/resource/filter context. They are
positions, not credentials; every page performs current authorization and filters
again. Pages use stable UUID key order over current records, not a frozen snapshot.
Unknown/duplicate query fields, changed-context cursors and unbounded queries fail.

Ordinary and control ingress retain separate TLS/socket capacity. Each has eight
bounded execution slots, retained until underlying work actually ends. Network
requests over 64 KiB also reserve one of eight body-buffer slots per listener
before receiving bytes; a declared smaller body cannot grow past its declared
length. This bounds incomplete large uploads while preserving control admission.
Network ordinary/control DB pools remain 4/2 without overflow; normal lookup/proof replay,
status and publication use ordinary capacity, administration uses control capacity.
Existing request/rate/header/TLS/statement deadlines remain in the service guide.
The SDK's network HTTP leg uses a ten-second total deadline, with two-second
connection and one-second pool admission limits. This permits bounded schema
validation before the response. Separate issuer/token operations retain their
existing five-second transport deadline; a complete SDK method may include both.

Publication state, command receipts/results and immutable bodies charge the
registered publisher's 4 MiB control/16 MiB payload budget and the shared network
budgets in the same transaction. Quota identity comes from authenticated mappings,
never a body field. Counter bookkeeping is bounded by registered principals.
Full budgets refuse new admission without acknowledgement or partial record/result
writes; identical committed retries remain readable. Inbox/outbox limits, physical
disk thresholds and the remaining coordinator/control-reserve integration are 06.

## Qualification boundary

The [service workflow](../../.github/workflows/service-foundation.yml) now includes
`tests/integration/test_network_directory.py` with
`MYCELIAL_DIRECTORY_INTEGRATION=1` alongside the seven existing service cases.
Use the [service reproduction](services.md#linux-qualification-and-reproduction)
with that flag and both test files. It retains pinned Python, PostgreSQL, Keycloak,
Java, strict assertion provider, protected Secret Service and hardened service image.
Only safe JUnit and public manifests are uploaded; no private profiles, keys,
tokens, cookies, fixture directory or keyring database is exported.

Evidence covers real enrollment/approval and denials, exact publication/conflicts,
endpoint stability, UTF-8/reserved selectors, separate contract fetch, native CLI,
keyset paging/context denials, concurrent enrollment, network outage/restart,
DML-grant readiness and publication quota isolation. Exact results belong to the
ticket Answer. Local opt-in skips are not Linux qualification evidence.

No worker starts, peer request executes or directory entry installs code here.
Live authority/revocation/events remain 07, peer execution/acceptance in 13/14,
restricted workers in 15, controlled execution upgrades in 31, and production
rootless/native-image/topology/release qualification in 34 and later tickets.
