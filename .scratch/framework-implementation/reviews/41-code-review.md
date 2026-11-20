# Ticket 41 slice 1 review

Fixed point `829cf69` (develop) against `9e2675a`; independent Standards and Spec sub-agents.

## Standards (no hard violations; judgement calls)

- Docstring did not state the capture refusal → **fixed** (docstring documents it).
- Comment described change history → **fixed** (describes current behaviour).
- No test for validation ordering under capture → **fixed** (`invalid_request` case added).
- Tracker reference in user docs → **fixed**; docs also note result export's earlier code.
- Overlapping guards: `result_export` refuses first with `received_capture_unavailable` → **left as is**; changing an existing fault code is outside this slice. Revisit when D6 capture lands.
- Repeated `recovery_journal_profile is not None` checks across modules (Shotgun Surgery) → **deferred**; consolidate as capture families land.

## Spec (guard correct; no overclaiming)

- Evidence linked a gitignored log → **fixed** (`native-quality.log.raw.gz`).
- Unit-level seam for the profiled branch not stated → **fixed** in evidence README.
- D6 overstated exposure → **fixed** (direct `OriginStore` seam only).
- D16 listed `checkpoint` (already R7) and `broker_result` (a `broker_action` binding) → **fixed**.
- `acceptance` marker: defined as contributing, not whole-gate evidence → no change.

# Ticket 41 D6 review

Fixed point `a875c8a` against `531b8ce`; independent Standards and Spec sub-agents.

## Standards (no hard violations; security checks pass)

- Raw `KeyError` on malformed retained provenance → **fixed** (typed 409, red/green).
- Missing docstrings (`_Relay`, `_relay`, `_publish`), unclear `prior` name → **fixed**.
- No native validator tests → **added** (4 unit tests).
- Duplicated task-provenance read with legacy path, long `register`, data clumps, cross-module private helpers, union/tuple Shotgun Surgery, 63/64 magic bounds → **deferred**. These mirror the reviewed derived family. Consolidate as later rows land.
- Generic `RpcRequest` reserve versus a derived-style signed envelope → kept. This follows the newer task-acceptance and worker pattern.

## Spec

- **Fail-open after enrollment with the profile removed** → **fixed** (red/green).
- Concurrent conflicting use, expiry during custody outage, non-owner, retry after interrupted publication → **added**.
- `knowledge.py` and `received_results.py` direct reads → no bypass: they read metadata only, or go through the guarded `load`.
- Source limit 64 (outer) versus 63 (capture) → left. The capture path refuses with a typed 400.
- Restore never reconstructs task-derived rows, and nothing overclaims → confirmed.
- Open: the unprofiled work-retention regression (see evidence README).

# Disclosure deadline correction review, 2026-11-20

Fixed point `96daddd` against `50c20e7`.
Independent Standards and Spec agents review the pinned commit.
The agents inspect source and retained evidence. They run no VM tests.
This review covers the disclosure correction only.

## Standards

No documented-standard breaches or actionable baseline smells appear.
The change preserves authentication, exact binding, current authority checks, and the five-second deadline.
It uses established client validation and a focused latency regression case.
The evidence records failed diagnostic assumptions and remaining validation limits.

## Spec

No findings.
The correction preserves D3 and A73.
The recipient reconstructs the exact request and checks its digest before claiming.
The claim checks the recipient, transfer identity, current membership, origin state, policy, and approval.
It consumes each required approval once. Exact retries return the retained claim.
Partial claims grant no receipt or dispatch permission.
The recipient still validates the returned decision and expiry.
Verification reads current decisions online.
The shared absolute deadline remains intact.
The diagnosis supports pre-existing latency sensitivity and leaves the historical WSL2 condition unproved.
It records both failed diagnostic assertions and the unrun final probe.

Standards: zero findings; no worst issue. Spec: zero findings; no worst issue.

# Consent capture review, 2026-11-20

Fixed point `50c20e7` against `5614e1a`.
Independent Standards and Spec agents inspect source and retained evidence.
They run no VM tests. This review covers D14/D15 only.

## Standards

P1: restrictive decisions rethrow `rate_limited` when the source relay or control quota is full.
The transaction leaves consent active. The preallocated denial gap remains unused.
The documented security rules require preserved restrictions at execution boundaries.
Route restrictive quota failures through `_deny` and test both limits with healthy custody.
No other documented-standard breaches or actionable baseline smells appear.

## Spec

P1: healthy custody plus source quota exhaustion prevents owner withdrawal.
`31-design.md` requires preserved safety paths at capacity.
The fallback currently accepts only journal faults, so it bypasses that safety path.
Route restrictive quota failures through `_deny` and verify both source limits.
No additional D14/D15 defects or scope creep appear.
Exact retry, grant publication, conflicting CAS, private fields, and unknown outcomes retain their boundaries.

Standards: one finding; worst P1. Spec: one finding; worst P1.

The correction has two observed installed reds and an 11-case passing installed cohort.
Both original reviewers inspect correction commit `02651fb` against `5614e1a`.
Both confirm that the correction resolves P1 and introduces no new findings.
Standards: zero remaining findings; no worst issue. Spec: zero remaining findings; no worst issue.

# Local transitive provenance review, 2026-11-20

Fixed point `d7a4c73` against `555c0ab`.
Fresh independent Standards and Spec agents inspect the pinned local D8 slice.
Both report zero findings. They run no VM tests.
Received parents remain outside that fixed review range.

# Received collection review, 2026-11-20

Fixed point `555c0ab` against `e1818b7`.
Fresh independent agents inspect D7, received D8 parents, and actual task-provenance validation.

Standards reports P2: planning and staging reverse the established storage/task lock order.
Spec reports the same P2 and P1: a failed collection retry omits the current sender's shorter retention bound.
No additional actionable findings appear.
The shared task continuation also acquires storage, so its caller must lock storage before the task share lock.
Three installed red cases reproduce the shorter bound and both lock boundaries.
The correction clamps current staging, reservation, completion, and access while preserving first metadata.
It also takes storage before the task share lock at every received task guard.
The corrected six-case installed cohort remains in progress.
Independent correction review remains pending.

Both reviewers confirm that `e1818b7...a68d207` resolves the shorter-bound and lock-order findings.
They identify one new P2: unprofiled sender retention is parsed before validation.
The installed red reproduces raw `KeyError`; two installed worker checks pass after correction.
Both reviewers inspect `a68d207...8f7a6c1` and confirm zero remaining or new findings.
The two concurrent cancellation cases also pass after correcting the fixture's lock-visibility probe.
Standards: zero remaining findings. Spec: zero remaining findings.

# File staging review, 2026-11-20

Fixed point `02651fb` against `b398a2d`.
Independent Standards and Spec agents inspect the pinned staging slice.
They run no VM tests.

## Standards

Zero findings. No actionable documented-standard breach, security defect, or baseline smell appears.

## Spec

P1: a retry can admit its next staging token before the predecessor terminal reaches custody.
P2: receipt loss can hide an independently pending attempt from local maintenance.
P2: the installed cohort omits SQL interruption, conflicting concurrency, source loss, and the retention-maintenance D4 path.

The corrections have installed red evidence and ten passing staging cases.
The expanded checks also expose and correct premature staging-metadata removal.
Independent correction verification remains pending.

Standards: zero findings; no worst issue. Spec: three findings at the reviewed commit; worst P1.

Both original reviewers inspect `b398a2d...525f0ae`.
Both confirm all corrections, with zero remaining or new findings.
Standards: zero remaining findings; no worst issue. Spec: zero remaining findings; no worst issue.

# Original-file floor review, 2026-11-20

Fixed point `525f0ae` against `7f02f45`.
Independent agents inspect source and evidence. They run no VM commands.

## Standards

Zero documented-standard, security, or correctness findings.
P3 heuristic: the restrictive-period calculation is duplicated across the normal gap and capacity-denial paths.
The correction extracts one pure calculation helper and preserves each transaction guard.

## Spec

P1: an inline child bypasses its file parent's unpublished floor because the barrier checks only the requested identifier.
P2: maintenance omits floor gaps and unpublished operations from its pending state.
The correction checks every bounded local ancestor and adds local pending-floor inspection.
The installed red demonstrates the ancestry bypass.
The corrected isolated cohort passes four cases.
Independent correction verification remains pending.

Standards: one heuristic finding; worst P3. Spec: two findings; worst P1.

Both original reviewers inspect `7f02f45...d7a4c73`.
Both confirm zero remaining or new findings.
Standards: zero remaining findings; no worst issue. Spec: zero remaining findings; no worst issue.

# Available-file removal review, 2026-11-20

Fixed point `8f7a6c1` against `4bd4b23`.
Fresh independent Standards and Spec agents inspect D5.
Standards reports zero findings.
Spec reports two P2 findings: expired unpublished collection terminals block removal publication,
and omitted file-only profiles hide pending removal proof.
Five installed reds reproduce both findings.
The correction publishes historical first outcomes from immutable relays and preserves profile-omission detection.
The corrected installed module passes nine cases in 342.87 seconds.
Independent correction review remains pending.

Both original reviewers inspect `4bd4b23...a669de9` and confirm zero remaining or new findings.
Standards: zero remaining findings. Spec: zero remaining findings.

## D9 configuration first bounds

Fixed implementation: `b84c682..8dda5c6`.
Standards identifies storage-fault translation. Spec identifies registered-baseline compatibility and unpublished backup export.
Correction: `8dda5c6..0c698ed`. Standards confirms resolution.
Spec confirms both original corrections and finds a metadata-only backup expiry dependency on a live capture profile.
Final correction: `0c698ed..0e0da0b`.
Both independent reviewers confirm zero remaining or new findings.
The final correction also closes cross-family profile omission during first configuration admission.
Eight installed D9 cases cover the final corrected cohorts.
See [D9 evidence](../evidence/41/configuration-bound.md).

## D10 event configuration first bounds

Fixed implementation: `f24c4ef..0499ab0`.
Standards identifies runtime producer reuse. Spec identifies the first-enrollment publication race.
Correction: `0499ab0..a435fa0`.
Both independent reviewers confirm zero remaining or new findings.
Eight installed Linux cases pass in 124.01 seconds after both reds reproduce.
See [D10 evidence](../evidence/41/event-bound.md).

## D11 network configuration first bounds

Fixed review range: `ecc8d0b...92660ab`.
Standards: zero actionable findings.
Spec: zero findings.
Both reviews inspect SQL locks, publisher quota, receipt trust, owner bounds, expiry, and private backup credentials.
Seven installed Linux cases pass across four cohorts.
Thirteen native cases and static checks pass.
These results establish component behavior only.

## D12 correction review, through d3675dd

Standards and Spec reviews identify three publication/authorization defects in `8a35b52`.
Installed red cases reproduce all three defects. Commit `a74fc40` corrects them.
Both reviewers identify private-history expiry incorrectly fencing retained membership control.
Commit `d3675dd` corrects that regression and adds custody-outage expiry coverage.
Both reviewers confirm zero remaining or new findings. Root owns validation results.

## D13 reviewed through 85a77d9

Standards finds zero initial issues. Spec identifies first-clock propagation, exact activation retry,
and deferred metadata expiry selection. Installed tests reproduce each issue.
A separate installed quota case reproduces mandatory stop starvation. `66ff1c2` corrects these paths.
Actual captured ancestry then exposes the old false-only SQL guard. `85a77d9` adds exact true-parent joins.
Both reviewers confirm zero remaining or new findings. Root owns validation results.

## D16 code and evidence review

Fixed implementation: `76062c0..f7a7686`.
Standards and Spec report zero implementation findings.
The temporal/input-identity follow-up `f7a7686..a4905c9` also receives zero findings.
Both reviewers confirm the validation-accounting correction through `a3f6d75`.
Validation's private JSON uses fixed control quota; erasure refunds no unrelated payload quota.

Fixed owner tests: `a3f6d75..5bc6a62`.
Standards reports zero findings.
Spec identifies missing per-record custody completeness and a missing delivery source-loss prefix comparison.
Commit `586bc93` compares every eligible primary identity exactly once and the complete restored delivery prefix.
Both reviewers confirm resolution without new findings.

The composite custody configuration `586bc93..1a5ea5d` receives zero findings from both reviewers.
The selected planner, worker, and requester tests use 64-MiB custody budgets.
Other tests retain 16 MiB. Production quota guards remain in force.

The composite pagination correction `1a5ea5d..e35fc39` replaces one-page snapshots with the bounded reader.
Standards reports zero findings.
Spec identifies a further response-size edge: a short page can precede the actual journal end.
Commit `739c807` reads until an empty page and rejects nonadvancing cursors.
Both reviewers confirm zero remaining or new findings.

Root owns installed results and final gate completion.

Final root verification: native quality passes 524 tests with 787 explicit skips; Linux quality passes its full default suite.
All 20 D16 owner kinds pass across the corrected installed runs.
Five final fault/accounting cases and actual quarantine restore pass; the original regression passes again.
No review finding remains. See [evidence](../evidence/41/record-removal.md).

The final tracked-source export correction through `ddc9721` receives zero findings from both reviewers.
It includes specification inputs and reference examples while excluding untracked runtime files.
