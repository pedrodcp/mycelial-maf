# Protected HTTPS broker (ticket 09)

This ticket implements the installed broker and explicit PostgreSQL/HTTPS
compatibility seam. The production worker/session adapter belongs to ticket 14:
`ProtectedBroker` denies by default, and no HTTP route or CLI accepts worker
context, destination configuration or permission assertions. The compatibility
harness explicitly enables the seam with an operator-controlled, durable session
registry, real membership authority and an isolated HTTPS side-effect ledger.
This does not qualify an authenticated production worker interface.

## Installed operations and credentials

An operator installs reviewed `OperationManifest` objects in `OperationRegistry`.
Each exact name/version/digest fixes one canonical HTTPS origin (including port),
HTTP method, path families, input/output JSON schemas, optional scoped secret
handle, retry-safety classification and exact approved private destination IPs.
The registry snapshots schema bodies; subsequent caller mutation cannot change an
installed identity. Changed semantic content needs a different identity. A worker
can select only an allowed exact reference, canonical path and validated JSON
parameters. Paths cannot include query strings, percent escapes, traversal,
fragments, credentials or a different origin. A trailing slash declares a path
family; other paths match exactly.

The built-in credential profile uses a Bearer value obtained only by the broker's
installed secret resolver for that manifest's handle. The resolver is runtime
code, never a worker/peer callback. Use the existing private-file `read_secret`
mechanism or an equivalently controlled secret store; keep migrator, owner and
unrelated service credentials out of this registry. The worker sees neither the
resolver nor the resolved credential. No received content imports adapter code,
installs manifests, creates secret handles or configures HTTP headers.

Retry safety is retained in the immutable manifest. This broker never retries a
business request automatically, including repeat-safe requests. Later recovery
must obtain current authority and honour the actual external idempotency scope;
this component makes no cross-provider exactly-once claim.

## Destination and resource boundary

The broker uses verified TLS/hostname validation, no environment proxy lookup,
no redirect following, no connection reuse and one numeric connection attempt.
Every DNS answer is checked before connection, including IPv4 mapped into IPv6.
The numeric socket's actual peer IP and port are checked before any HTTP write;
TLS still authenticates the installed hostname. Loopback, private, link-local,
metadata and reserved addresses deny unless that exact legitimate private service
address is explicitly listed for the manifest's fixed origin/port. Scoped IPv6,
multicast and unspecified addresses deny. IPv6 transition addresses require an
exact exception. Mixed allowed/forbidden DNS answers deny the operation.

A credential-free disposable resolver process has bounded output and is killed
on deadline. Transport capacity is four requests, pool admission at most one
second, connect/TLS at most three seconds, and total I/O at most thirty seconds,
clamped again to fresh authority immediately before HTTP. Authority checks run
in at most four guard threads with no queue. A timeout closes the socket and
cancels that send; the timed-out check retains its capacity slot until it actually
returns. It can only return authority data and cannot resume HTTP or write to the
socket. New calls cannot accumulate discarded guard work. Guard threads do not
prevent process shutdown. Continuously trickling
headers/body cannot extend that deadline. Requests and responses are bounded to
one MiB, response headers to 16 KiB/100 fields, and schema validation uses the
existing bounded credential-free helper. The initial response profile accepts
fixed `Content-Length` with identity encoding; unsupported transfer/content
encodings, ambiguous duplicate headers and malformed JSON fail closed. There is
no redirect/encoding fallback. External content remains untrusted.

## Intent, dispatch and uncertainty

The stable local action key is scoped to the original task and operation, across
replacement jobs/generations. A new broker instance or a continued job returns
the retained action rather than launching it again. Retained evidence remains readable through the current task session after its
adapter is uninstalled, without another schema validation job. Same-key changed operation,
path, parameters or purpose conflicts. A different accepted task is a separate
execution attempt and must obtain its own retry/attempt authority in later work.

The runtime derives job, generation, task/operation, permitted adapters/purposes,
original authority start and peer from its installed session registry. Capability
role, current running state, enabled identity and current stored trust are
mandatory. Decision-only workers cannot perform protected actions. Policy uses
trusted installed facts; identity/recipient/contract/deadline facts are derived
from runtime state. A matching allow or the exact single-use consumption path in
[ticket 10](approvals.md) is required: missing policy/facts, deny, an unsatisfied
approval, unavailable checks or unavailable membership never authorise a send.

The sequence is:

```text
current job + exact manifest + schema + local policy/limits
  → commit immutable private intent and reserve result storage
  → fresh online membership + current job/policy/limits/deadline
  → commit one non-reclaimable dispatch claim, state uncertain
  → resolve destination and establish verified TLS
  → fresh membership + current job/identity/policy/limits/deadline/claim
  → write HTTP once
  → retain response outcome separately from external effect evidence
```

No database transaction spans external HTTP, DNS, TLS, credential lookup or human
approval. Every action transaction takes the shared storage/authority lock before
job/state reads; activation/revocation follows the same lock order. Original task
start, accepted task/job deadline and the recorded action deadline all constrain
a send. Tightened inherited/activated completion limits use the original context
start, so a retry, replacement job or raised ceiling cannot reset elapsed time.
This ticket does not create goals, charge request-unit budgets, accept tasks or
free concurrency reservations.

The claim commits before protected I/O and never becomes claimable again through
lease expiry, restart or a lost response. A crash before dispatch remains visibly
recorded/uncertain; no automatic recovery sends it. A pre-write authority denial
can record `confirmed_not_applied`. A lost response, HTTP error, schema failure or
uncertain post-write fault retains unknown effect. Even HTTP success alone does
not establish a business effect: it records a successful response separately from
unknown effect until an authorised recovery adapter supplies evidence. Returned
records are observations, never reusable execution credentials. The unavoidable
gap between a last local check and a remote effect is not a distributed transaction.

## Persistence and operator upgrade

Stop affected services, explicitly migrate to current forward-only `0008_goals`, apply
`grant_runtime` with the operator/migrator role, verify readiness, then reopen.
Runtime cannot perform DDL or grant itself privileges. Upgrade the network and
agents together because their required schema revision changes. Use forward
repair rather than schema downgrade or replaying old effects.

`control.broker_actions` retains safe action/job/task/operation identifiers,
fingerprints, lifecycle, claim and result digest. Action keys, paths, canonical
parameters, complete intent, private response and receipt content live only in
`payload.broker_actions`. Reserve bounded control and future result/payload space
at admission; outcome writes do not require unreserved growth. Retention/cleanup
belongs to ticket 29. The `parametersRef` names this private retained action body;
no artifact stream/download API is enabled before ticket 26.

Every retained body/result is digest-verified against control metadata before
use. Missing/substituted payload after a control-only restore is unavailable
content, not permission to dispatch again. Session-scoped inspection checks the
current task/operation; knowing an action ID is insufficient. Worker generation
withdrawal prevents new execution, while an authorised continuation can inspect
its own task's prior action evidence.

## Verification

Public Python tests cover manifest/path/address denial, immutable schema snapshot,
real TLS pre-write authority denial, redirect refusal and total-deadline clamping
against a trickling response. The real compatibility suite exercises current
PostgreSQL policy/claims, real network memberships, a durable fixture job/session
registry and the independent HTTPS ledger. It tests duplicate/changed intent,
concurrent submissions, lost responses, replacement job/new broker lookup,
restore faults and late policy/approval/job/deadline/identity/limits withdrawal.

Run in the existing local Ubuntu 24.04 qualification VM, using the frozen toolchain
and pinned service/identity images. Build the service image, choose a fresh private
`XDG_DATA_HOME`, unlock Secret Service inside `dbus-run-session`, then run:

```sh
MYCELIAL_BROKER_INTEGRATION=1 MYCELIAL_SERVICE_IMAGE=mycelial-service-compat:local .venv/bin/python -m pytest tests/test_broker.py tests/integration/test_broker_postgres.py --tb=short --no-showlocals --junitxml=build/broker-results.xml
```

The ticket answer and PR record exact-source results. MacOS skips are not Linux
evidence. Hosted Actions remain unused while quota is exhausted; source/evidence
and squash-merge commits use `[skip ci]`. This slice contributes A06/A53/A66/A67;
worker isolation, recovery reconciliation, workload/soak and whole release
gates remain in their owning tickets.

## Registered retention bindings (ticket 29 partial implementation)

New `ProtectedBroker.execute` calls require `parameters_ref` naming real local
registered JSON bytes. The canonical bytes must exactly match `parameters`, the
reference must carry its digest, and it must belong to the authenticated job's
`inputRefs` or the installed context adapter's `allowed_content_refs`. A worker
cannot gain access by inventing a reference. Original minimal-control consent and
current local/inherited expiry remain mandatory at every fresh dispatch guard.

The action journal binds to registered content before dispatch. Missing bindings,
including legacy unbound journals, fail closed as `content_quarantined`; their
immutable action keys, spent claims and uncertain effects remain recorded. Expiry
or quarantine never permits resending the HTTPS action. Retained inspection is
separate from fresh dispatch and requires current task/session relationships.

Raw HTTPS responses are retained only through an explicitly installed
`retain_result(bytes, source_refs, delete_by) -> ArtifactRef` callback. It runs
outside the database lock and must perform owner-authorised registered ingestion.
The broker independently verifies exact response bytes, complete original lineage,
classification and a lifetime no longer than its sources. The bound is the data
retention limit, separate from execution deadlines. Without a retainer, or when
it fails, only the safe receipt is recorded and `BrokerRecord.result_available`
is false. Such failure cannot retry the protected action or import callback
exception text into ordinary records.

This slice implements registration, binding, access denial and quarantine guards.
Physical cleanup authoring remains blocked pending explicit user approval; it is
not reported as completed or verified erasure.

Safe completion metadata is independent of private content retention. The control
row retains a schema-validated receipt and observed HTTP response status; expiry,
quarantine or a missing private body cannot erase the spent dispatch claim. An
expired response is discarded before JSON/schema processing and has an unknown
contract/effect outcome even when its transport status was 2xx. It is never treated
as confirmed non-execution. Inspection and duplicate submissions can return a
minimal control summary with `content_available=False`, no private action key,
no parameters and no raw result. That summary is not a reconstructed ActionIntent.
`response_status` records transport observation separately from receipt semantics.
