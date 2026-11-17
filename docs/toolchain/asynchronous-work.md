# Asynchronous work admission

`WorkClient` binds a configured provider origin and requester identity. Discover
and fetch an exact `CapabilityDefinition` through `NetworkClient`; neither an
advertisement nor its description grants execution permission. Providers load a
finite operator-owned `work_contract_profile` JSON file containing immutable
publications, current availability and security suspension. This file installs
contract metadata, never executable peer code. An absent profile accepts nothing.

A requester first obtains a root request unit for `allocation_binding(message)`.
The canonical binding excludes only the future `requestUnitRef`, avoiding a
circular digest. It preserves requester, provider, operation, exact contract,
application content and absolute deadlines. Unit issuance spends shared allowance;
a decline or failed delivery never refunds usage. The provider claims that exact
unit online before independently applying its owner's current `work.accept` rules.

Decision metadata, constraints and any initial input are protected disclosures.
The authenticated preflight receipt must match the exact content, request context,
reserved purpose and protocol message ID. Initial inline input requires explicit
`allowInlineInput = true` at the sender and every original authority, alongside
sharing rules. Deferred input is delivered separately after acceptance with a new
task-bound disclosure and fresh original-authority, membership and schema checks.

A durable `ApiReceipt` proves recorded delivery. Read `RequestDecision` separately:
pending exposes no task ID; accepted includes an atomically committed task reference
and pinned terms. Inspect `TaskView` as the actual requester using a fresh scoped
DPoP session. Knowing a task/request UUID grants no access. Requests require both
`peer:message:deliver` and the message-kind scope in the verified token, as well as
the current local principal grant and current online membership.

Acceptance, deferred-input and overall completion deadlines are distinct and fixed.
An accepted task remains valid after its acceptance window closes. Missing required
input expires it before execution; late input cannot restart it. Waiting consumes
the original overall deadline. Pending reservations include approval, input and
capacity waits, and admission serializes against the owner's current pending limit.
Reducing desired capacity drains existing reservations. It never resets usage.

Migration `0010_work` follows `0009_disclosure` and is forward-only. Stop services,
back up state, run the explicit operator migration and grants, then restart matching
services. Worker launch, scheduling and trusted stop evidence remain later tickets.
These admitted tasks execute nothing and report `not_started`; compatibility checks
do not qualify worker isolation or the workload/release gates.

`WorkRequester` is an installed compatibility interface for a root goal. Its
operator-supplied adapter authenticates an opaque session and supplies the stable
operation identity, permitted artifact IDs and original absolute bounds. The
requester reads the actual durable goal and current owner policy at every guard.
No peer, worker frame or HTTP body can install this adapter. Production worker
and planner integration remains in tickets 14 and 21; delegation is ticket 19.

The requester discovers exact definitions through the authenticated directory and
uses a finite configured peer map. Received advertisements cannot select arbitrary
endpoints. Registered content must be the canonical protected application bundle.
The sender's `work.request` rule and exact approval are independent of `share.input`
and each original authority's decisions. Every original must first allow minimal
control retention, before any local work intent, approval proposal or root-unit
charge. An approval grant changes authority; it does not itself send a request.

Before handing off bytes, the requester consumes its exact work approval with a
durable, non-reclaimable claim, then composes the separate disclosure claim and
fresh per-read guards. A crash between claims remains uncertain. Reconstructing
the requester reads the same durable operation, request and possible acceptance;
it cannot restore a spent grant or replay the send. A provider's independent
acceptance is reconciled through its public request status. Missing responses
remain uncertain and do not justify replacement work.

After an explicit never-accepted decline, the requester may discover a different
eligible configured provider. The durable operation retains its tried providers,
candidate/request counters and original deadlines across reconstruction. Current
owner limits and root allowance still apply; exhausting candidates returns
`unfulfilled`. A missing, pending or ambiguous decision retains the same possible
execution and never triggers a replacement. Retrying accepted execution remains
assigned to ticket 18.

Admission uses the delivery coordinator's same live generation before and after
remote checks. An independent heartbeat renews its ten-second lease every two
seconds while peer I/O waits; losing or replacing that generation prevents the
old admission from committing. Pending requests rotate through a bounded scan,
so earlier ungranted approvals cannot hide later eligible requests. Storage and
peer faults leave durable state for a subsequent fenced pass.

Schema-valid decision metadata must also fit the owner's `metadataBytes` boundary
(64 KiB in the reference profile). A schema allowing larger strings cannot enlarge
that admission limit. Contract draining or suspension closes unaccepted requests
with `contract_unavailable`, including requests still awaiting an owner grant.
The [controlled upgrade guide](upgrades.md) computes drained profiles from a
dependency manifest and gates replacement activation on settlement.
