# Q4 approved design: policies, approvals and limits

Review: Approved on 2026-11-05. Closed at the design level.
Updated: 2026-11-05

Q1–Q3 are [approved at the design level](../../docs/contracts/v1/README.md).
This package completes the policy/default-limit choices under the
[product specification](spec.md). Values below are approved starting settings
for small developer workloads, not measured performance guarantees. Owners can
explicitly configure supported alternatives; safety invariants remain mandatory.

## Decision package

| Choice | Recommendation | Consequence |
| --- | --- | --- |
| P1: Readable configuration | TOML, normalised into a strict JSON-schema-validated model, explicitly activated by the owner. | Comments are supported; saving a file does not itself change authority. |
| P2: Policy evaluation | Bounded declarative matching against trusted local facts, with optional approved Python checks in decision workers. Deny wins; missing permission or failed evaluation denies. | Models and peer content cannot grant permissions or execute policy code. |
| P3: Approvals | Single use, operation-specific and expiring; bind to exact intent and policy revision. Consume durably before dispatch. | A failed/uncertain dispatch does not silently restore the grant. Changed policy or intent needs fresh approval. |
| P4: Published methods and changes | Owner-activate immutable policy/method versions. Current security restrictions govern each fresh action; accepted contracts and deadlines stay fixed. | Tighter security can stop further actions without rewriting accepted work. |
| P5: Bounded work and scheduling | Small configurable defaults, finite waits, owner-controlled priority with bounded waiting-time increases. | Larger tasks need explicit profiles/budgets; running work is not priority-preempted. |
| P6: Standing goals | No automatic renewal by default. Explicit renewal tops up the remaining allowance at configured intervals without resetting cumulative usage. | New events/retries cannot replenish work budgets; missed renewal intervals do not accumulate unlimited credit. |

## Configuration and policy decisions

Use schema-versioned TOML with explicit identifiers and typed values. Reject
unknown keys, duplicate declarations, invalid types, contradictory timing and
unsupported values before activation. Do not evaluate executable templates,
dynamic imports or arbitrary expressions from configuration. Secrets are external
credential references, not inline configuration values. Configuration validation
does not grant permission to contact its referenced destination.

The initial declarative matcher uses named fact paths and fixed operations:
equality, set membership, numeric/time comparisons, all/any/not. Each operation
has a declared type; no coercion, arbitrary regex, code or network lookup during
matching. Facts come from authenticated identities, stored lineage, approved
contracts and owner classifications. A peer-supplied label remains an untrusted
claim until a trusted classifier establishes it. Missing/invalid required facts
produce a failed decision and deny that operation.

Evaluate applicable mandatory checks and all matching policy rules. An explicit
deny wins. Otherwise require approval if any applicable rule requires it; only an
applicable allow or valid required approval can permit the operation. No matched
permission or any required check error/timeout means deny. Record the rule IDs,
policy digest, decision and safe reason within the owner's visibility boundary.
Do not disclose private policy internals to another participant.

Custom Python checks return a schema-validated allow/deny/require-approval decision
and bounded evidence. They run only as owner-approved handlers in decision
workers, with restricted inputs and no work-action interface. Their errors,
timeouts, invalid outputs or unavailable dependencies deny. They cannot override
a declarative denial or mandatory authentication, membership or safety constraint.

## Approval identity, consumption and revocation

Bind an approval to owner/agent, action ID, task or goal context, recipient,
operation kind, canonical parameter/data fingerprints, policy digest and expiry.
The owner approves the concrete intent. No wildcard recipient/data/task grants
are inferred. A policy rule can instead explicitly provide recurring authority.

Approval states are pending, granted, consumed, revoked or expired. A grant is
usable only while current and `now < expiresAt`, with current policy and exact
intent still matching. Atomically consume it with durable action intent before
dispatch, under the current policy revision. Retries of the same local action
request return its recorded outcome; they do not consume another grant or launch
another execution. After dispatch failure or uncertainty, preserve spent authority
and reconcile the action; any fresh execution needs current permission and retry
safety, with a fresh grant where policy requires it.

Owner revocation and a semantic policy revision invalidate unconsumed grants.
Neither can undo an external effect already dispatched. A race with dispatch is
serialised locally and recorded; do not promise instantaneous external reversal.
Cosmetic TOML comments/formatting do not change the canonical semantic digest.
Explicitly activating a changed semantic model creates a new policy revision.
Approvals default to 60 seconds, clamped to the applicable task/authority deadline.
An owner may explicitly allow a longer bounded interval in policy.

## Policy/method versions and live changes

Policy, planning methods and custom handlers have immutable version/digest
identities with an explicit owner activation record. New/changed persistent
methods require owner approval. An active plan pins its approved method version;
new plans use currently activated methods. A security revocation blocks further
use even in a pinned plan and prompts reassessment among still-approved methods.
No model-generated or peer-delivered code becomes an executable extension.

Evaluate the current policy before fresh acceptance, input disclosure,
delegation, protected action and outbound dispatch. Changed defaults affect new
work; an accepted contract/deadline is not silently rewritten. An allowance raise
preserves usage; a lower desired ceiling below existing usage stops new allocation
without erasing spent units. Capacity reductions stop new admission/start while
existing reservations drain; committed reservations are never discarded to make
a counter appear to fit. Explicit cancellation or a security stop remains separate
from capacity configuration and priority scheduling.

## Approved starting values

Durations below use seconds unless stated otherwise. A smaller inherited bound
always wins; defaults cannot extend an existing deadline or restore authority.

| Setting | Initial value | Meaning |
| --- | --- | --- |
| Per-goal work requests | 20 | Shared across the whole delegation tree; declined/failed delivery still charged under Q2. |
| Per-goal plan revisions | 5 | Initial plan construction is separate; each later replan attempt charges one revision. |
| Outstanding task/request reservations per root goal | 4 | Includes uncertain remote work under Q2, not just observed running tasks. |
| Pursued goals per agent | 8 | Active and blocked; explicitly suspended goals retain records without dispatch capacity. |
| Pending task places per agent | 16 | Includes pending work plus running-task return reservations. |
| Running capability jobs per agent | 2 | Distinct from task-request budgets and decision workers. |
| Decision workers per agent | 2 | Bounded queue; overload defers/declines work within its original deadline. |
| Acceptance window | 15 | From request creation, clamped to completion/input constraints. |
| Input-delivery window | 60 | From request creation, explicit absolute deadline, no later than completion. |
| Task completion window | 600 | From request creation; waiting, retry and restart consume the same window. |
| Approval validity | 60 | From grant, no later than the applicable authority deadline. |
| Additional safe execution attempts | 2 | At most three executions including the first; unknown unsafe effects block automatic repetition. |
| Candidate providers per plan step | 3 | Bounds distinct provider search; shares execution/request budgets. |
| Transport retries per call | 2 | Fresh proof, same business identity; bounded by deadline and request rate. |
| Retry backoff | Base 1, cap 30 | Exponential full jitter; no retry after the relevant deadline. |
| Delegation depth | 3 edges | Original goal agent starts at depth zero; delegated participants may only tighten. |
| Nested method depth / expanded plan steps | 8 / 64 | Bounded search and decomposition, not a limit on all standing-goal lifetime tasks. |
| Single planner attempt | 2 | Wall-time bound in a decision worker; timeout counts as failed attempt. |
| Custom policy/condition/goal check | 1 | Per invocation; failure is never approval/satisfaction. |
| Worker launch / cooperative stop grace | 5 / 5 | Supervisor enforces an overall bounded stop; local stop evidence remains distinct from remote cessation. |
| Reference decision-worker resources | 1 CPU, 256 MiB RAM, 64 processes | Restricted Q2 profile; concrete enforcement/platform support in Q6. |
| Token maximum lifetime | 300 | Applies to new issued access tokens in the configured profile. |
| DPoP maximum proof age | 60 | Plus at most 5 seconds clock leeway. |
| JWT clock leeway | 5 | Never applies to approval/task/input/allocation deadlines. |
| Proof replay retention | 120 | Must cover the entire accepted proof window; receiver persists/reconciles records. |
| Trusted JWKS maximum age / proactive refresh | 300 / 60 | Bounded trusted refresh; one attempt for an unknown key, rate-limited. |
| Active membership reconciliation | 5 | Periodic maximum intended interval plus authenticated events; no instantaneous global-revocation guarantee. |
| Control JSON / metadata / schema | 1 MiB / 64 KiB / 256 KiB | Separate limits; large data uses the Q5 artifact mechanism. |
| Event / JSON nesting depth | 64 KiB / 32 | Bounded parsing and persistence. |
| Authenticated calls per principal | 20 per second, burst 40 | Token bucket at the receiving service, before expensive processing. |
| Aggregate calls per receiving service | 200 per second, burst 400 | Configurable and separately bounded for unauthenticated traffic in Q6. |

Execution-attempt and provider-search counts belong to the intended operation;
new request IDs, provider changes, restarts or replans cannot reset them.

Each receiving service reserves bounded control-processing capacity for
cancellation, revocation and owner management (four concurrent control operations
in the reference configuration), separate from capability/decision workers.
Rate limits still apply to control callers; this is no unlimited bypass lane.
Q6 defines process/connection pools so busy work cannot exhaust that reserve.

The previously agreed **50 agents** is the initial validation workload, not an
admission ceiling and not a claim that these values have been benchmarked.
Q5 sets result-validator, artifact-transfer and retention profiles; Q6 selects
full physical launch profiles and unauthenticated edge controls; Q7 measures
the combined workload and adjusts the explicitly documented reference values.

## Priority and readiness

Owner policy assigns base priority 0–3, with default 1 and higher first.
Effective priority is `min(3, base + floor(eligibleReadySeconds / 60))`.
Accumulate eligible ready waiting time only while the task is actually ready,
and freeze it during dependency/approval blockage or unobserved runtime downtime.
Preserve accumulated time and readiness order across restart. A genuine transition
back to not-ready ends the current FIFO interval; becoming ready again records
a new `readyAt`, while accumulated eligible waiting time is retained.

At equal effective priority, use the earliest current `readyAt`, then stable task
ID. Immediately recheck readiness and authority when selecting a task. Waiting
time never overrides membership, permissions, capacity or deadlines. Do not
interrupt running tasks merely because a higher-priority task arrived.

## Explicit standing-goal renewal

Renewal is disabled unless the owner activates a policy with a schedule, target
remaining request/revision units, and scope. At each due interval, the root-goal
authority atomically sets each total ceiling to
`max(currentCeiling, cumulativeUsed + targetRemaining)` and records the reason.
Usage never resets. Skipped intervals do not create multiple top-ups; no more
than the configured target is added to restore automatically available allowance.
Explicit manual increases remain visible and are not silently lowered.

Example: target 20 requests; ceiling 20, used 7, remaining 13. The scheduled
top-up raises the ceiling to 27, leaves used at 7, and restores remaining to 20.
With no further usage, the next interval leaves the ceiling at 27.
The example schedule is hourly only if explicitly enabled; no hourly job is
enabled by default. Suspended/terminal goals are not automatically renewed or
resumed; budget-blocked standing goals may be reassessed after an authorised top-up.
Captured tighter child constraints and accepted task deadlines still apply.
Participants cannot renew their own inherited budget or revive expired units.

## Concrete design and completion boundary

[Policy and limits records](../../docs/contracts/v1/policy-and-limits.md) formalise
activation, approval, renewal, dispatch and scheduling rules. The
[reference profile](../../docs/contracts/v1/reference-limits.json) records the
approved numbers, and the [offline checker](../../docs/contracts/v1/verify_policy.py)
checks shapes, negative examples, TOML normalisation and illustrative arithmetic.
Accepted Q1–Q3 contracts remain in force.
Runtime policy isolation, concurrency races and workload performance remain
implementation/release evidence, not results from documentary fixtures.
