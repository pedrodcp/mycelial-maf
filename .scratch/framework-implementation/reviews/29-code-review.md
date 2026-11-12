# Ticket 29 partial independent code review

Base: `0272c38` (ticket 28 integrated).
Partial implementation checkpoint: `7720383`.
Review corrections: `00fe794`, `90d8ba4` and `cda6f66`, each followed by focused source rereviews.
Status: `needs-info`; destructive cleanup is not implemented or approved.

The Standards and Spec axes were assessed independently. This record describes
reported inspection findings and their corrections within the non-destructive
checkpoint. Final installed code checks and native/Linux runtime evidence are
[recorded separately](../evidence/29/qualification.json).
It does not assert that every ticket acceptance criterion or later gate passed.

## Standards

Initial actionable finding: **[P2] Preserve the independent broker control
receipt.** Parameter expiry after protected HTTPS could prevent persistence or
inspection of the safe outcome receipt, even though an effect may already have
occurred. The durable spent dispatch claim must not depend on retaining or being
allowed to reload private parameter bytes.

Correction: broker completion now persists the safe control receipt independently
of private parameter/result retention. If current registered proof has expired,
raw result content is withheld while the recorded outcome/claim remains visible.
This does not infer proved external effect, stopping, non-execution or fresh retry
authority. A focused regression covers expiry after HTTPS and receipt/claim
preservation. The reported focused Standards rereview found no remaining issue
in this correction.

## Spec

Initial actionable findings:

- **[P1] Enforce the independent knowledge period.** Observation retention must
  follow its own original receipt/knowledge lifetime rather than remain usable
  solely because an input source has a longer local input period. The correction
  applies current knowledge policy from the original observation receipt at
  access/decision boundaries, preserving freshness as a separate restriction.
  The regression keeps the input source retained while the observation expires.
- **[P2] Advance bounded maintenance and preview traversal.** Re-observing the
  first fixed batch could starve later expired/quarantined candidates. The
  correction retains a durable maintenance keyset cursor and provides bound
  owner preview pagination, including the query/principal/agent context. The
  regression places a later candidate beyond the first batch and checks that
  maintenance and authorised pagination can reach it without performing cleanup.

The reported focused Spec rereviews found these findings resolved. They did not
convert the missing destructive-cleanup acceptance work into completed scope.

## Remaining boundary

Standards: zero remaining findings reported by focused rereview. Spec: zero
remaining defect findings reported within this partial non-destructive scope;
physical cleanup and its fault/quota/filesystem/reporting gates remain incomplete.
Source-specific validation results are separately recorded; inspection and test
collection do not substitute for those outcomes.

Automatic approval review rejected two attempted authoring batches before
execution: broad runtime DELETE grants, then the safer fixed bounded expiry-only
functions. No destructive routines or those grants were installed. The second
rejection prohibited an indirect workaround or retry. The user must approve
[the exact cleanup scope](../follow-ups/29-cleanup-approval.md) before that work
continues. Owner status/preview remains explicit: `requiresApproval=true`,
`cleaned=0`, local content `present` or `failed`, backups unknown and remote copies
reported separately. This review is not release, topology, isolation, backup/
restore or workload qualification.

## Validated work delivery correction

A real installed worker regression exposed a lower generic-delivery restriction
blocking the already validated WorkStore transaction. Commit `90d8ba4` adds a
private WorkStore handoff that shares existing peer/scope/network/schema checks
and requires the exact persisted request payload and disclosure association or
input digest and authenticated transfer provenance. The generic path remains
control-only; there is no wire-selected bypass. Direct generic and unproved
private-path denials are covered, with work retry/restart checks in the installed
Linux runner. Both Standards and Spec focused rereviews reported no findings.

## Planning condition pins after retention

The installed composite condition case exposed `condition_evidence_changed` in
the second activation transaction: reloading the attempt discarded the original
in-memory condition fingerprints. Commit `cda6f66` copies those fingerprints once
and restores them on the reloaded run before `_approved()` recomputes current
registered values/references. No deadline was relaxed. The positive condition
case remains, and a new variant changes real registered evidence during derived
plan retention and requires failure with no active plan. Both focused Standards
and Spec rereviews reported zero findings in this correction. Runtime evidence
is recorded separately.

A fixture-only correction at `234985d` removed an accidental runtime `FOR UPDATE`
from the operator-controlled compatibility job lookup. Its SELECT-only grant is
preserved; registration updates remain operator-owned. The SQLSTATE diagnostic
was `42501` for `compatibility_broker_jobs`; no production grant was expanded.

## Explicit composite fixture memory profile

The planning/work regression lost its database connection when Docker's current
256 MiB PostgreSQL cgroup killed a backend. Matching kernel and Docker OOM
events are preserved. The test now raises only its owned shared database to a
bounded 512 MiB before composite work; the existing VM and agent/worker limits
are unchanged. Both focused reviewers found no defect or Spec-claim issue with
this fixture override, provided it is recorded as component validation only.
Reference capacity and release qualification remain open.

## Approved cleanup integrated review — 2026-11-12

After explicit user approval, two independent read-only agents reviewed the
integrated expiry-only cleanup against `434a93c`, including migration 0025,
operator ceilings, private file durability, immutable clocks, preserved safety
controls and truthful reports. Spec review reported no remaining findings.
Standards review found one missing current runtime-history limit in disclosure
offer loading. Commit `678663f` supplies that limit on every load path. Focused
Standards rereview reported no remaining findings.

The new installed regression reached the genuine old-source failure: an offer
aged 1.177 seconds passed loading under a one-second local history limit while
its body and other bounds remained live. Public authorization reached
`disclosure_authority_unavailable` instead of the required `content_expired`.
The final test asserts those retained bounds and checks a long-runtime baseline
before testing the shortened guard. Its final green result is recorded in the
approved evidence directory when complete.

A separate intermittent policy-registration setup503 remains unexplained. Its
logs are preserved; it is not labelled as the intended regression failure.
Automatic review rejected broad debugger-local inspection because it could
expose fixture secrets. Subsequent diagnostics used only fixed error codes,
SQL metadata and numeric retention/timing measurements. No timeout or resource
limit was changed to hide this setup failure.

## Candidate query memory correction

The installed public preview-pagination test then reproduced a PostgreSQL OOM
at its unchanged 256 MiB fixture cap, twice. The first event timestamp matches
the failed final-core run. A targeted plan inspection found estimated cost
1,500,942.53 and 273 JIT functions. In a disposable fixture, function-local
`jit=off` reduced the first two public page calls from approximately 1.4/1.2
seconds (second call failed with OOM) to 0.131/0.106 seconds, with a measured
peak of 225,017,856 bytes. The exploratory diagnostic later used the wrong
principal for a direct cursor replay and failed `invalid_request`; it is not
claimed as a complete passing regression.

Commit `be5113d` scopes `SET jit=off` to `control.retention_candidates()`. No
SQL predicates, provenance/expiry checks, permissions, resource caps or deadlines
change. Independent Standards and Spec rereviews reported no findings. The
unchanged public regression and the final installed cohorts must pass separately.
This measured OOM does not establish the cause of earlier policy setup503s.

## Actual private-journal removal coverage

Test-only commit `452d6eb` extends the broker, planning, validation, worker-result,
checkpoint and performance cases to call the fixed cleanup routine at proven
expiry. They require raw removal, durable proof and idempotent repeat cleanup,
then check public state/read/replay behavior with preserved identities, claims,
budgets, stopping evidence and capacity. Independent Standards and Spec agents
reported no findings; no prior expiry/error guard assertion was relaxed.
Installed execution of these strengthened cases is recorded separately.

A narrow observation-metadata audit found no new cleanup defect: Q5 deliberately
retains consented minimal immutable ObservationRecord metadata while removing
ObservationContent values. Installed adapters require opaque minimized labels;
the closed record has no observation value or arbitrary evidence JSON. Preserving
supersession metadata prevents expired corrections from reviving old evidence.
This does not permit raw values in control backups.

## Accepted-work deadline fixture

The exact failing cancellation case created a ten-second request window, but
measured preparation/delivery/decision totalled 10.51 seconds. The stored original
deadline was unchanged; the public terminal `policy_denied` does not identify the
precise underlying 403 path. Commit `a950114` creates new original 30/40/45-second
terms and keeps the accepted-work expiry, confirmed stop, unchanged deadline and
restart assertions. Both independent reviews found this an honest component
fixture correction. No production limit or prior request is changed; reference
admission/stop performance is not established by this test.

## Final SQL namespace and legacy upgrade checks

Actual performance cleanup exposed PostgreSQL42702: unqualified `delete_by`
collided with the function output variable. Runtime commit `1828343` qualifies
that read and the identical work-request read; both independent reviews found
no remaining output-name collision or scope change. Fixture commit `de5a14a`
adds actual request/input erasure checks with preserved acceptance/control state.
The final targeted five-case run passes both changed branches, the populated
0024→0025 upgrade, private quarantine denial and delivery. The 40-case broker/
planner cohort also passes on the final runtime.

Final native/Linux full quality each pass 231 with 424 explicit skips. All 155
source/resource entries and native/Linux wheel hashes match. There are 87 unique
successful installed cases across source-bound cohorts: 45 on final runtime and
42 inherited unchanged cases. Original failed summaries remain intact and the
selected cases/source rationale are in the approved qualification record.
Standards: zero remaining findings. Spec: zero remaining findings in the ticket's
local component scope. Later workload, topology, complete isolation, backup/
restore and release gates are not established by this review.
