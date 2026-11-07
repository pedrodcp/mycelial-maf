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
