# Policies, approvals and limits: approved Q4 design

Approved: 2026-11-05. Updated: 2026-11-05.
This formalises the [approved package](../../../.scratch/framework/policy-and-limits-proposal.md).
The [reference limits](reference-limits.json) are configurable starting values;
they are not benchmark results. This directory contains specification artifacts,
not a deployed policy engine or approval service.

## Records and configuration

Select records through local `$defs` in [protocol.schema.json](protocol.schema.json).

| Record | Meaning and writer |
| --- | --- |
| `PolicyCondition` | Typed declarative test over registered trusted fact paths; no executable expressions. |
| `PolicyRule` | Unique rule ID, registered operation kinds, condition, effect and safe reason code. |
| `PolicyDefinition` | Immutable owner/agent policy body with schema version, definition version, update date, rules and approved check references. |
| `DefinitionActivation` | Owner-authorised activation/revocation of an exact policy, method, handler, limits or renewal-policy version/digest. |
| `ApprovalBinding` | Exact owner/agent/action, context, recipient, operation, canonical parameter/data digests, policy identity and authority deadline. |
| `ApprovalRecord` | Revisioned single-use grant lifecycle and its consumption/revocation evidence. |
| `LimitsProfile` | Typed versioned limits. The reference instance supplies all approved defaults. |
| `RenewalPolicy` | Explicit owner activation for one standing goal, with a fixed interval/anchor and remaining-allowance targets when enabled. |
| `RenewalRecord` | Root-authority record of one scheduled top-up, retaining before/after cumulative counters. |
| `SchedulingSnapshot` | Owner-controlled priority, accumulated eligible ready waiting time and current ready interval. |

Owners control private policy and activation records. The root-goal runtime owns
shared allowance/renewal records; the executing runtime owns scheduling and its
approval/action ledger. A remote record, model suggestion or custom-check result
cannot activate code, raise another owner's allowance or write its approvals.

TOML is an input format for `PolicyDefinition`, illustrated by
[policy-example.toml](policy-example.toml). Parse strictly, reject duplicate and
unknown fields, validate the normalised JSON model, and activate explicitly.
Dates are quoted UTC strings; native TOML date objects and unsupported JSON
values are rejected. Booleans are not numbers; no string-to-number coercion.
Apply byte/nesting/work bounds before expensive validation. Check rule-ID
uniqueness and registered operation/fact paths. Never load arbitrary handler
imports, URLs or executable templates while reading policy.

Fingerprint the entire semantic body using the agreed canonical JSON profile;
definition identity is name/version/digest. Comments/whitespace do not change the
fingerprint. An unchanged version with different content is a conflict. Activation
is an owner-management operation with current authority, exact definition digest,
monotonic revision and compare-and-swap against the current activation. Activation
records alone do not imply the approver was authenticated; Q6/Q7 must enforce it.

## Conditions and decision precedence

Leaf conditions use a registered fact path, declared scalar type and `eq`, `in`,
`lt`, `lte`, `gt` or `gte`. `in` compares a scalar fact with a nonempty same-type
literal set; ordering is only for numbers or UTC time values. Other tests use
same-type scalars. `all`, `any` and `not` combine conditions. Missing or invalid
required facts/check results fail the decision, including inside negation; they
cannot turn an unknown value into an allow. Typed fact-path registration and
bounded evaluation are mandatory; no regex/code/network calls in this matcher.

Evaluate matching effects and required custom checks independently of model
reasoning. Any explicit denial or required-check error wins. Otherwise an
applicable approval requirement wins over ordinary allow; it needs a valid exact
grant. No matched permission means deny, even if a stray grant exists. Custom
Python decisions cannot override mandatory security checks or a denying rule.
They run as restricted decision workers, with the Q4 resource/time limits and no
protected action interface. Reject invalid output; disclose only a safe public
reason when another participant is involved.

Plans pin approved immutable method identities. New or modified persistent
methods require owner approval; new plans use activated methods. Security
revocation prevents further use of a pinned method and triggers permitted
reassessment. Peer text or generated code never becomes an executable handler.

## Approval transitions and dispatch boundary

The table mirrors `approvalTransitions` in [policy-examples.json](policy-examples.json).
Consumed, revoked and expired grants are terminal. Pending requests cannot wait
beyond their context authority deadline. Expired records retain that effective
deadline in `expiresAt`, even when no grant was issued.

| From | To | Guard |
| --- | --- | --- |
| pending | granted | owner grants exact current intent |
| pending | revoked | owner closes request |
| pending | expired | request authority deadline reached |
| granted | consumed | atomic exact intent and valid dispatch claim |
| granted | revoked | owner revokes or semantic policy changes |
| granted | expired | grant expiry or authority deadline reached |

Grant validity is half-open: `now < expiresAt <= authorityEndsAt`. The default is
60 seconds from grant, clamped to current authority. The binding covers the exact
action ID and recipient, canonical parameters/data and current policy digest.
Changed content, recipient, operation, context or policy needs fresh authority.
Data/parameter digests identify content; they do not prove who may disclose it.

Consume the grant atomically with its durable action intent and single dispatch
claim. Serialise competing consumption, policy activation and owner revocation.
Immediately before external I/O, recheck current job/generation, policy, membership,
permission, expiry, destination and live dispatch claim. A queued intent does not
preserve expired/revoked authority. If checks fail after consumption, retain the
spent grant and record that dispatch did not occur or remains uncertain.

There remains a gap between local checks and a remote effect. Record dispatch
evidence and reconcile uncertainty under Q2; never claim a transaction recalls an
already sent request. Repeated local action submissions return the same ledger
record; they do not execute again. A crash or lost reply does not restore a grant.
Fresh execution needs retry safety and current permission, including a fresh grant
where required. Policy changes invalidate unconsumed grants, not erase spent ones.

## Limits, changes and priority

[reference-limits.json](reference-limits.json) gives the approved defaults,
including 20 shared request units, five replan units, four root outstanding
reservations, 16 pending places, two running jobs and 600-second task completion.
The [approved package](../../../.scratch/framework/policy-and-limits-proposal.md)
explains each value and unit. Overrides require typed validated owner activation;
mandatory safety invariants remain. Each inherited tighter bound wins.

Request, input and completion deadlines are fixed before send, derived from
creation time and clamped to parent/owner bounds. Missing input uses the deferred
input deadline; inline/no-input requests do not invent a deferred-input wait.
Waiting, retry and restart do not reset deadlines. Per-operation attempt and
candidate counts survive new request IDs, provider changes and replans.

Reference invariants include running limit ≤ pending places, acceptance ≤ input
delivery ≤ completion defaults, base retry delay ≤ cap, proactive key refresh ≤
maximum key age, and replay retention ≥ proof age + twice clock leeway. Payload
component limits cannot exceed the enclosing control-message bound. Resource
restrictions and control-processing reservations must be physically enforced in Q6.

Security changes govern fresh operations immediately at the enforcing boundary.
Changed scheduling/resource defaults govern new admissions/jobs; contracts and
deadlines of accepted work remain fixed. Lower desired capacity drains existing
reservations while preventing new admissions/starts until it fits. Never discard
reservations or stop running work solely to report a lower count. Lower budget
ceilings stop new spending without erasing usage; raising them preserves usage.

Only ready work may be selected. The reference effective priority is
`min(3, basePriority + floor(eligibleReadySeconds / 60))`; base values are 0–3,
default 1. Waiting credit accrues only during observed eligible ready waiting.
Freeze it during blockage and unobserved downtime. Preserve earned credit across
restart; a genuine not-ready interval resets current FIFO `readyAt`, not earned
credit. Equal priority uses earliest current `readyAt`, then stable task ID.
Recheck current prerequisites when starting. Priority never preempts running work
or bypasses permission, membership, capacity or deadlines.

## Standing-goal renewal accounting

No renewal policy is enabled by default. An enabled policy belongs to its owning
root agent and standing goal, with a positive interval, UTC anchor and explicit
request/revision targets. Interval `k` is due at `anchor + k * interval`, `k >= 1`.
Use one durable unique `(goal, renewalPolicyDigest, intervalIndex)` record.
An explicitly activated policy change never retroactively replays earlier
intervals. On recovery process only the latest due interval, not missed top-ups.

For each allowance: `newCeiling = max(oldCeiling, used + targetRemaining)`.
Keep cumulative `used` unchanged. Serialise renewal with allocations, revisions
and manual budget changes at the root authority. Exact retries return the same
renewal record; conflicting same-interval bodies are rejected. Manual increases
remain visible. Never renew suspended or terminal goals, reactivate them, widen
tighter accepted child constraints, revive an expired unit or extend a deadline.
Budget-blocked standing goals may reassess after an authorised top-up.

Examples: ceiling 20 / used 7 / target 20 becomes ceiling 27 / used 7. With no
further spending, another interval stays at 27. A manual ceiling 50 / used 7 stays
at 50. Five missed intervals produce one latest-interval top-up, not 100 new units.

## Evidence boundary

[verify_policy.py](verify_policy.py) checks synthetic record shapes, typed
conditions, TOML normalisation, reference defaults, declared decision precedence,
approval timing/bindings, priority and renewal arithmetic. Declared dispatch
guards are illustrative booleans. Real activation permissions, isolation,
concurrent double consumption, revocation/dispatch races, rate limits, crash
recovery and resource bounds require Q6/Q7 implementation and release tests.


Ticket 07 storage correction, owner-approved 2026-11-06: the existing 256 MiB
logical payload ceiling includes a 4 MiB reserve for bounded administrative
safety event/result content; ordinary payload admission stops at 252 MiB
(264241152 bytes), and safety admission at 256 MiB (268435456 bytes). Control
metadata retains independent ordinary/total limits of 124/128 MiB. Payload
content remains in the payload schema and is charged to payload usage, including
private administrator reason text. This changes neither overall total nor
application authority. An exhausted safety reserve fails closed without receipt.

`PolicyDefinition.allowInlineInput` is an optional boolean, default false. An owner
must explicitly set it true before initial inline input is disclosed. The sender
and every original authority check their own current flag in addition to
`share.input`; it grants no acceptance, execution, or later-input permission.
