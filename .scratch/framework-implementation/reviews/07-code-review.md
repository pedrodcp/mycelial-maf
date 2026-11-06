# Ticket 07 independent review

Fixed base: `252dc3eeb4e3d3556453f71194979a87bedeafdd` (merged ticket 06).
Initially qualified source candidate: `f2a60e74c54e2918bd937cf1a3864c908b6fcfc8`.

Separate, read-only Standards and Spec reviewers followed the two-axis
code-review skill. Neither reviewer edited this checkout.
The final follow-up reports **zero actionable findings on each axis**. This is
source review evidence, not a substitute for actual service qualification.

## Standards

Initial source `3a3642e` had no actionable standards findings. The `d7ea474`
follow-up noted one nonblocking P3 duplication judgment: exchange and polling
credential checks repeated the same security sequence. A focused `_checked_trust`
helper now returns the checked public tuple; each request still captures its own
immutable context, with no shared last-token state or raw-token retention.

Final source `f2a60e7`: zero actionable findings.

## Spec

The initial review identified five issues, all corrected:

- The membership mutation's own charge needed the safety classification as well
  as its command ledger. Both now use the appropriate reserved dimensions.
- Contradictory authenticated membership facts needed durable conflict holds.
  Both events and live responses now invalidate existing equal-revision permits;
  only a strictly newer coherent live revision can clear the conflict.
- Identity verification could precede a locally committed revocation while a
  handler waited. Verified public bindings now survive authentication and are
  rechecked at the protected mutation/claim under the operator revoker's same
  global storage lock.
- Ordinary workers/database capacity could starve events and reconciliation.
  Network-service events use the explicitly configured control origin and
  reserved control authentication/storage capacity. Polling uses reserved capacity;
  owner event ingestion retains ordinary capacity and its own scope.
- Administrator changes needed durable event production. Each exact revision
  now commits an immutable event intent, delivered by a bounded fenced publisher
  only to the affected agent's operator-pinned control origin. Missing receiver or
  publisher configuration retains the pending intent. Foreign private membership
  records are never broadcast.

Follow-up review also corrected payload separation: event/result content and
arbitrary administrator reasons live in payload tables, while control rows retain
safe references, digests and lifecycle. The user explicitly approved a 4 MiB
administrative safety reserve inside the unchanged 256 MiB payload total on
2026-11-06, leaving 252 MiB for ordinary payload growth. Independent 124/128 MiB
control limits remain unchanged. Non-growing bookkeeping works while either
reserve is occupied. A nonempty legacy upgrade preserves exact reasons and
canonical accounting or rolls the entire migration back without payload headroom.

The last follow-up found an active-reconciliation cursor stuck on an own-only
final page. Cursor advancement now precedes early returns. The compatibility
regression uses 51 explicit active observations, processes the first 50 peers,
then the local-only last page, and verifies the next pass observes changed peer
revisions after wrapping. It restores the prior active set and retains history.

Final source `f2a60e7`: zero actionable findings. Whole acceptance, supported
execution, workload, soak and release gates remain in their owning tickets.


## Qualification evidence

The [ticket answer](../issues/07-live-authority-changes.md#answer) records exact
commands, safe public manifests and run links. Qualified source `f2a60e7` passes
127 local tests, Linux/macOS quality, 37 actual Linux service compatibility cases,
and 31 real identity cases. Source/wheel archive inspection confirms the migration,
publisher and exact bundled schema without private runtime/password/key artifacts.
Only evidence/operations documentation follows the qualified implementation.


## PR restart qualification correction

A repeated PR service run exposed a fixed-delay restart fixture race after the
initial pass. The strict revoked-publisher 401 expectation remains unchanged.
The updated fixture instead observes an unrevoked owner's exact authenticated
control diagnostics and retained security marker before testing that denial over
three restarts. Production authorization code is unchanged. The associated CI
matrix preserves all three real service suites and their pinned profiles in
isolated jobs; workflow/head-branch concurrency removes duplicate push/PR runs.
Delta review and final exact-head gate evidence are recorded on
[PR #8](https://github.com/pedrodcp/mycelial-maf/pull/8). The original source reviews
and qualification above remain historical evidence for their named candidate.
