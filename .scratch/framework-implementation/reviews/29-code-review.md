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
