# Owner policies and activation (ticket 08)

This component enables owner review and explicit activation of immutable
configuration identities. It does not enable broker execution, grants, task or
goal accounting, installed workers, or standing-goal renewal. Those boundaries
remain unavailable until their owning tickets land.

## Operator preparation and recovery

Run the forward-only operator migration to `0005_policy`, then explicitly apply
`grant_runtime` with operator credentials. Runtime receives DML on definition
references, activation slots/history and payload bodies; it cannot migrate or
install code. Startup requires the new grants and matching schema. Existing
services must be stopped/upgraded together; there is no automatic migration or
supported schema downgrade. Preserve encrypted backups and use a reviewed
forward repair rather than running old code against a new schema.

Provision `owner:policy:manage` independently in the issuer and stored principal
registry. Reads use `owner:records:read`. The principal must be an authorised
`owner_human` or explicitly scoped `owner_service` for this agent/owner. Human
management retains MFA/PKCE; automation receives no policy or approval authority
by default. Agent and network-administrator credentials cannot manage these
records. Bodies cannot select an owner, principal or target different from the
authenticated stored relationship. This owner-management path does not require
network admission, so owners can repair/revoke policy while a network is down.

Rule literals, schemas and arbitrary configuration can contain private values.
Their complete registered bodies reside only in `payload.definition_bodies`.
Control records retain safe kind/name/version/digest references, ownership and
activation lifecycle. A control-only restore with a missing body cannot evaluate
or use that definition. Registering the same name and version again does not bring
the body back: the original collection clock and deletion bound survive removal, so
the request fails with `404`. Register the reviewed content under a **new version**
and activate that version explicitly. Every read/use verifies the complete payload
body digest against the safe reference and requires its kind to match control
metadata. A mismatched restored body is unavailable authority. Registration neither
activates a definition nor clears revocation. Repeating an old command returns its
old result and does not perform restoration.

Ordinary registration/activation uses existing ordinary 252 MiB payload admission
and 124 MiB control limits. Revocation uses the reserved control lane and the
4 MiB administrative payload reserve inside the unchanged 256 MiB total. It
requires no body read, so missing payload/disk admission does not prevent writing
safe revocation metadata. An exhausted overall ceiling still denies without
receipt, revision advancement or partial mutation.

## Public HTTP, SDK and CLI

The existing versioned owner contracts are implemented on the control origin:

| Operation | Route suffix under `/v1/owner/agents/{agentId}/` |
| --- | --- |
| Register without activation | `POST definitions` |
| Review exact private definition | `GET definitions/{name}/{version}/{sha256}` |
| Explicit activate/revoke | `POST activations` |
| Bounded activation history | `GET activations?limit=25&cursor=...` |

`PolicyClient` provides `register`, `register_toml`, `read`, `change` and
`activations`. Requests use fresh DPoP; retained command identity and canonical
content are unchanged for a retry. Definition registration returns a receipt
pointing to the exact review route, never an execution claim. Response identities,
digests, revisions and state are checked by the SDK. Selectors are canonically
encoded once; a returned path never chooses a new transport origin. Standard
safe HTTP status categories map to existing CLI exit codes.

For example, with an operator-provisioned owner profile and an owner-authored
policy whose owner/agent IDs match the addressed agent:

```sh
mycelial definition register --profile owner-profile.json --url https://agent-control.example/ --agent-id AGENT_UUID --kind policy --body policy.toml --toml --command-id COMMAND_UUID --json
mycelial definition read --profile owner-profile.json --url https://agent-control.example/ --agent-id AGENT_UUID --name NAME --version VERSION --sha256 DIGEST --json
mycelial definition activate --profile owner-profile.json --url https://agent-control.example/ --agent-id AGENT_UUID --kind policy --name NAME --version VERSION --sha256 DIGEST --expected-revision 0 --command-id ANOTHER_COMMAND_UUID --json
mycelial definition list --profile owner-profile.json --url https://agent-control.example/ --agent-id AGENT_UUID --limit 25 --json
```

`revoke` uses the same exact identity, current slot revision and a new command ID.
Identical command retries return the original result; changed content with the
same command ID and stale compare-and-swap revisions conflict. Definition
name/version is an agent-wide immutable namespace, including across kinds.
Registering different semantic content under the same name/version conflicts.
Cosmetic TOML formatting/comments preserve its RFC 8785 semantic digest. Q6's
self-reference hashing profile applies to methods, goal types and handlers.

There is one current policy and one current limits profile per agent. Methods,
handlers and goal types have independent kind/name activation slots. Each owner
change advances that slot's revision. Activation history exposes the changes;
page continuations are bound to principal, agent/network and list kind, but grant
no authority. Explicitly revoking an older superseded method/handler blocks its
pinned use while leaving a distinct active replacement available. Newly selected
definitions must be current; pinned superseded identities remain usable only
until exact revocation and only while all other checks pass.

## Bounded declarative evaluation

Policy input is strict TOML normalised to the authoritative `PolicyDefinition`.
Duplicate/unknown settings, native TOML dates, non-JSON/nonfinite values, coerced
versions, unregistered operations/facts and executable constructs are rejected.
Dates must be quoted UTC strings. Original integer/float types are preserved
until strict validation; canonical fingerprint encoding is never a coercion step. The pre-parser bounds bytes to 1 MiB and syntax
nesting to 32. Normalised definitions are limited to 4,096 values, depth 24 and
128 policy rules before recursive schema/evaluator work. Rule IDs are unique.
The matcher performs no code import, regex matching of content, network lookup,
template execution or handler launch.

The initial installed registry declares `share.input`, `work.request`,
`work.accept`, `work.delegate` and `action.execute`. Its default fact types are:

| Trusted fact path | Type |
| --- | --- |
| `/data/classification` | string |
| `/identity/ownerId`, `/identity/agentId`, `/recipient/agentId` | string |
| `/contract/name`, `/contract/version`, `/contract/sha256` | string |
| `/context/completeBy` | UTC time |

`PolicyRegistry` is an immutable snapshot constructed by installed application
code. It is a registration seam for later broker/disclosure adapters, not an
owner API for manufacturing facts. A declared path supplies no value or
permission. Classification must come from the owner's trusted classifier or
lineage; an inline peer label remains untrusted. Missing adapters/facts deny.
A trusted application may register additional typed numeric/boolean/time facts;
no received policy or message may modify that registry.

`evaluate_policy` operates on trusted adapter facts. Missing/invalid facts fail
the whole applicable decision, including inside `not`, `all` and `any`; boolean
short-circuiting never converts unknown into permission. Time equality, ordering
and membership compare UTC instants. Explicit deny dominates require-approval
and allow; no matched permission means deny. All configured custom checks fail
closed as unavailable until the restricted decision-worker boundary exists.

`PolicyStore.decide` and `assert_current` run inside the caller's owning database
transaction and serialise with owner changes on storage usage. A `PolicySnapshot`
is decision evidence, never a reusable execution credential. Fresh dispatch must
recheck that exact current policy revision. Approval-required decisions remain
denied at this guard until ticket 10 supplies atomic exact-grant consumption.
The future broker must separately enforce identity, membership, context/job,
expiry, destination, grant and safety checks. Policy cannot override them.
`require_definition` supplies the equivalent exact activation/revocation guard
for methods/handlers/goal types; installed code/profile validation is additional.

The delivery coordinator requires both live authority and an installed policy
context adapter for production dispatch. None is inferred from arbitrary message
payloads. Only explicitly marked compatibility tests bypass an unavailable
adapter. Existing authority tests continue checking real membership while using
that explicitly scoped delivery compatibility mode. Lock order stays coordinator,
storage usage, then disk advisory evidence. No callback under that transaction
may perform external I/O or acquire these locks in reverse order.

## Limits and retained work

The packaged [approved profile](../contracts/v1/reference-limits.json) supplies
all defaults. Strict integer validation and combined invariants cover deadline
ordering, pending/running capacity, backoff, nested payload bounds, JWKS age and
proof age/leeway/replay retention. `effective_limits` copies its inputs: delegable
maxima/allowances/deadlines tighten downward; replay-retention minimum tightens
upward. Host/identity/control reservations remain local. Requester priority cannot
elevate owner priority. Combined values are revalidated after inheritance.

Alternative settings for currently fixed host, identity and ingress enforcement
(including replay storage retention) are rejected at activation with HTTP 400,
`unsupported_version`, and an explicit safe message about unavailable operator
boundary reconfiguration. The SDK/CLI classify this as invalid input. Activating
a profile never claims those physically fixed limits changed. Worker resource
settings likewise require their later installed execution boundary.

Work limits can be explicitly activated for subsequent admissions. The
`permits_admission` guard compares committed usage/reservations with the desired
ceiling; lowering it stops new growth until existing work drains. This module
never rewrites accepted contexts, deadlines, counters or reservations. Actual
allocation, retry/provider accounting, job capacity and scheduling belong to
11/13–18/24. They must pass fixed accepted bounds into these guards. Pure computed
constraints do not themselves reconfigure identity storage or host resources.
Renewal definitions may be reviewed/registered, but renewal activation/execution
is unavailable until ticket 24 checks the owning root/goal authority.

## Verification boundary

`tests/test_policy.py` covers strict TOML, semantic identity, typed/eager decisions,
precedence and unavailable checks, UTC instant membership, field-specific limits
and fresh-proof/exact-receipt SDK behavior. The explicit real Linux suite
`tests/integration/test_policy_postgres.py` covers public owner flows, actual
PostgreSQL activation races, immutable retry/conflict, exact pinned revocation,
scope/role denial, restart, missing-body denial and replacement, storage rollback/safety reserve,
and the real MFA/native-session CLI path. It requires the pinned service image,
Keycloak provider and PostgreSQL fixture plus Secret Service as existing suites do.

```sh
MYCELIAL_POLICY_INTEGRATION=1 MYCELIAL_SERVICE_IMAGE=mycelial-service-compat:local .venv/bin/python -m pytest tests/integration/test_policy_postgres.py --tb=short --no-showlocals --junitxml=build/policy-results.xml
```

The service workflow includes an independent `policy` matrix job and safe JUnit
artifact. While hosted Actions quota is exhausted, qualify in the separately
provisioned local Ubuntu 24.04 Linux VM with the same frozen CPython 3.14.7,
PostgreSQL/Keycloak images, assertion provider and service image. The VM's Docker
daemon is a fixture operator capability, never a socket available to agent code.
Use `[skip ci]` on source, evidence and squash-merge commits so publishing a PR
does not consume hosted Actions. Record commands, source identity and results in
the PR description before merging.

Each native-CLI suite must get a **fresh** private `XDG_DATA_HOME` before starting
Secret Service. A new random password cannot unlock an older credential store:

```sh
export XDG_DATA_HOME
XDG_DATA_HOME=$(mktemp -d "$PWD/.runtime/policy-credentials.XXXXXX")
dbus-run-session -- bash -e -c '
  .venv/bin/python -c "import secrets; print(secrets.token_urlsafe(32))" | gnome-keyring-daemon --unlock --components=secrets >/dev/null
  MYCELIAL_POLICY_INTEGRATION=1 MYCELIAL_SERVICE_IMAGE=mycelial-service-compat:local .venv/bin/pytest tests/test_policy.py tests/integration/test_policy_postgres.py --tb=short --no-showlocals --junitxml=build/policy-results.xml
'
```

Local macOS skips are not Linux evidence. The ticket answer and committed safe
qualification summary record the actual Linux results. Workload/soak, release,
installed workers, grants and later accounting gates remain separate. Tickets
38/39 remain pending reference hardware and 40 stays blocked.
