# Ticket 41 execution record

Date: 2026-11-20.
Branch: `codex/41-recovery-deletion-capture`.
Starting revision: `96dadddab5072d9cc87c8996684a98261a3be2d4`.

The user requests regression diagnosis, then the remaining approved implementation.
The user requests a commit at each necessary step.
The [frozen matrix](41-deletion-matrix.md) defines the implementation scope.

## Sequence

1. Reproduce the legacy work-retention failure. Minimise the failure, test ranked
   causes, and verify the correction through the original installed integration test.
2. Complete D14/D15 consent changes and restrictive access/removal obligations.
3. Complete D2/D3/D4 staging terminals and removal, then D1/D5 file floors and removal.
4. Complete D8 transitive provenance, then D7 received collection.
5. Complete D9–D13 first-retention bounds with the approved closed catalogue.
6. Complete D16 removal obligations and completions for the remaining catalogue.
7. Run affected validation, independent Standards/Spec reviews, and final quality checks.
   Update the matrix, ticket, evidence, and PR description.

Each implementation step includes meaningful security and behaviour checks before its commit.
Existing capture guards, original clocks, identities, unknown outcomes, and restore quarantine remain requirements.
No step grants scope completeness, restored work, or release qualification.

## Environment

The original PR evidence uses WSL2 Linux x86-64.
The current diagnostic environment uses the existing Ubuntu ARM64 compatibility VM.
The VM has four CPUs, 6 GiB RAM, and a 32 GiB disk.
The isolated source directory is `$HOME/mycelial-qualification/src/ticket41`.
The service image is `mycelial-ticket41-compat:local`.
The interpreter is CPython 3.14.7. The installer is uv 0.13.7.
Dependencies use the frozen lock and approved image digests.
Hosted Actions remain disabled.

## Diagnosis

The [diagnosis](evidence/41/disclosure-diagnosis.md) reproduces disclosure deadline exhaustion.
The historical parent has the same latency sensitivity under controlled CPU pressure.
The correction removes a redundant read before the authoritative claim.
The original installed integration case and the focused native tests pass after correction.
Extreme CPU pressure still causes deadline refusal, as required.
The diagnosis records two invalid diagnostic expectations and their failed reports.
The correction preserves the deadline and current-authority checks.

Commit: `50c20e7`.
Independent Standards and Spec reviews report zero findings for this commit.

## D14/D15 consent capture

Implementation passes its installed consent cohort and independent correction reviews.
The native capsule tests reject private fields, invalid revisions, and retrospective grants.
The installed pre-change SDK test observes a successful consent change with no independent record.
The new migration and owning SQL guard require typed relays after enrollment.
Authenticated local denial retains a permanent gap during a custody outage.
Late publication records an observation, never independently prior intent.
The migration test exposes and corrects a parenthesis error in its PL/pgSQL condition.
An earlier source archive also copies macOS metadata sidecars; the clean Python exporter excludes them.
The final Linux cohort passes nine cases in 118.28 seconds.
The native quality run passes 463 tests with 691 explicit opt-in skips in 168.30 seconds.
That run precedes the final file-only enrollment guard and its additional integration case.
Final affected native checks pass 19 cases in 8.38 seconds.
The final guard also passes format, lint, and strict type checks.
See [consent evidence](evidence/41/consent.md).

Commit: `5614e1a`.
Both independent reviews identify the same P1 quota-boundary defect.
With healthy custody, full relay or control quota can block owner withdrawal.
Two installed cases reproduce the defect.
The correction routes restrictive quota failures through the preallocated denial gap.
The installed cohort then passes 11 cases in 130.29 seconds.
Correction commit: `02651fb`.
Both independent reviewers confirm that the correction resolves P1 and introduces no new findings.

## D2/D3/D4 staging capture

The pre-change installed checksum failure returns no staging terminal.
Each new attempt now reserves its token, first collection reference, and deadlines before reservation SQL or file writes.
The owning transaction retains the actual failure observation separately from completed namespace removal.
Failed removal retains quota and pending proof. Cleanup retries unlink and directory fsync before releasing quota.
Abandonment keeps the original collection clock and fences the old staging token.
Mandatory cleanup uses the existing intent and performs no custody RPC.
A custody outage keeps the terminal pending after local cleanup.
Closed capsule and catalogue checks pass nine native cases.
Four installed Linux cases pass in 76.40 seconds.
Existing file checks pass seven cases and expose one typed-fault ordering regression.
The correction restores the existing signature-refusal precedence.
Both independent reviews complete. Standards reports no findings.
Spec identifies a missing predecessor-terminal barrier, hidden receipt-loss uncertainty,
and missing fault coverage. Installed tests reproduce both implementation defects.
The correction publishes and verifies the predecessor before admitting another attempt.
Unadmitted proposals remain pending even when their local intent receipt is missing.
Expanded tests also expose premature staging-metadata removal through retention maintenance.
Cleanup now retains first-plan metadata until its original retention deadline.
Ten staging cases pass, including SQL interruption, concurrency, source loss, and both cleanup paths.
The prior typed-fault case also passes after correction.
Both independent correction reviews report zero remaining or new findings for `525f0ae`.
See [staging evidence](evidence/41/file-staging.md).

## D1 original-file retention floors

New operator floors explicitly bind both original inline and original file collections.
Historical inline-only floor capsules retain their original meaning and signature bytes.
Current file reads, manifests, stream retention, and per-chunk guards enforce the pinned floor.
Unpublished floors deny dependent fresh use while expiry and cleanup still run.
A preallocated permanent gap applies restrictions when source quota cannot fit another operation.
First file admission also precharges its two local removal proofs and deletion report.
This preserves cleanup finalization at the full control quota.
Three installed Linux cases pass in 65.14 seconds.
Native model/catalogue/staging checks pass ten cases in 1.41 seconds.
Format, lint, and strict types pass.
The full native quality run passes 472 tests with 707 explicit opt-in skips in 197.39 seconds.
This run precedes the review corrections.
Review identifies an ancestry barrier bypass and hidden maintenance uncertainty.
An installed case reproduces a readable inline child during its parent's unpublished floor.
The correction checks every bounded local ancestor and exposes pending floor proof through maintenance.
The isolated corrected file-floor cohort passes four cases in 81.31 seconds.
The restrictive-period calculation also moves into one shared pure helper.
Both independent reviewers confirm `d7a4c73` resolves their findings and adds no new findings.
See [file-floor evidence](evidence/41/file-floor.md).

## D8 local transitive provenance

Derived inline registrations now retain complete bounded local ancestry and inherited origin references.
The additive plan keeps direct source order separate from flat local ancestry.
Historical plans and new direct-original registrations retain their existing wire and metadata order.
Custody and restore readers join committed derived and task-derived parents.
Observed task-input parents and their descendants remain quarantined during passive restore.
The pre-change installed case refuses every transitive child with `source_evidence_missing`.
Five installed cases pass in 99.51 seconds after correcting a fixture operation and preserving original-parent order.
Eleven native model/guard/catalogue cases pass in 1.30 seconds.
Format, lint, and strict types pass. Independent review is next.
Received parents remain pending with D7, so D8 is not yet complete.
See [transitive evidence](evidence/41/transitive.md).

## Real accepted-task provenance correction

The D7 installed fixture uses real accepted tasks and original-authority services.
It exposes a D6 validation defect before received capture reaches custody.
Real tasks retain `DisclosureOfferBinding`; the D6 fixture retains historical `RetentionBinding` observations.
The shared task reader now validates both closed contracts and rejects malformed or extra fields.
Neither observation claims independent task-input capture or grants restored work.
The [installed failure](evidence/41/received-real-provenance-red.xml) reports `source_evidence_missing`.
The native affected cohort passes 26 cases in 1.30 seconds.
Command: `.venv/bin/python -m pytest tests/test_task_derivation_capture.py tests/test_received_capture.py tests/test_transitive_capture.py tests/test_file_staging_capture.py tests/test_file_floor_capture.py tests/test_restore_catalog_compatibility.py -q -p no:cacheprovider --junitxml=/tmp/ticket41-received-provenance-native.xml`.
The installed correction cohort remains in progress.

## D7 received collection and received D8 parents

Received first proposals, per-attempt staging, and actual availability now have separate typed facts.
Independent intent precedes receiving SQL and bytes. Owning availability SQL retains its immutable completion atomically.
Signed staging and availability terminals precede acknowledgement and dependent reads.
Retries preserve the first clock, task/source identity, and maximum reservation.
Committed received parents supply actual metadata hashes to transitive derivation.
Their task-input observations remain uncaptured, and passive restore keeps them quarantined.
The first installed cohort passes normal collection and abandonment.
Its fault assertion exposes background maintenance completing the intentionally interrupted publication.
The corrected fixture isolates the source SDK and explicitly provisions its owner artifact scope.
Expanded installed verification and native quality verification remain in progress.
See [received evidence](evidence/41/received.md).

The full native quality run passes 484 tests with 715 explicit opt-in skips in 189.41 seconds.
This run precedes the independent review corrections.
The reviewers identify a shorter-sender-bound retry defect and reversed cancellation lock order.
Three installed red cases reproduce both defects.
The correction preserves first metadata and enforces current sender deadlines and storage-before-task locking.
The corrected cohort passes its three original cases and the shorter-sender-bound case.
Both lock probes pass. The concurrent cancellation fixture needs a timing correction before final verification.

The corrected lock probe uses `pg_locks` without another role's private query text.
Both concurrent owner cancellation cases pass in 123.85 seconds.
The six capture/fault cases now pass across preserved corrected runs.
Review also identifies a validation-order regression on unprofiled sender retention.
The installed red raises raw `KeyError`; the correction validates before parsing.
Two installed worker compatibility checks then pass in 177.82 seconds.
They include three malformed retention cases, real artifact dispatch, and the original differing-bytes regression.
The affected native cohort passes 84 cases in 38.09 seconds.
Final independent validation-order review remains pending.

## D5 available-file removal

The installed red reproduces lost first bounds after a floor and blocked publication at full source quota.
Publication now reads authenticated collection relays and preserves their first clocks and original limits.
It requires both metadata removal and actual file namespace-finalization proof.
Fixed publication and enrollment bookkeeping use the first admission's reserved space.
Four installed cases pass in 175.21 seconds.
They cover original-file floors, received-file expiry, custody failure, full quota, restart, exact retry, and actual source loss.
Independent review remains pending.
See [available-file removal evidence](evidence/41/available-removal.md).

The derived-source full-quota case also passes in 119.78 seconds.
Standards reports no findings. Spec identifies historical-publication blockage and hidden proof after file-only profile omission.
Five installed red cases reproduce both findings across four collection families and omitted-profile cleanup.
The correction retries original first outcomes from the same authenticated immutable relays after expiry.
It performs no fresh registration, payload lookup, or business mutation.
Deletion profile checks now honor existing original/file enrollment.
The corrected full installed cohort passes nine cases in 342.87 seconds.
Independent correction review remains pending.

Both original D5 reviewers inspect `4bd4b23...a669de9` and confirm zero remaining or new findings.
All implemented rows through D8 and D14/D15 now have completed independent review.
D9–D13 and D16 remain pending.

### Closed first-bound models, 2026-11-20

The closed `first_retention_bound` proposal and completion models now reject arbitrary record kinds, private fields, wrong roles, changed identities, and extended bounds.
These models remain inert until the source adapters and custody protocol are implemented.
No active D9–D13 capture is claimed at this step.

Validation: `UV_CACHE_DIR="$PWD/.runtime/uv-cache" .venv/bin/uv sync --frozen --all-groups --offline --no-editable --no-build-isolation --reinstall-package mycelial-maf`, then `UV_CACHE_DIR="$PWD/.runtime/uv-cache" .venv/bin/python tools/check.py`.
Format, lint, strict types, imports, contracts, and default tests pass.
Result: 491 passed, 727 explicit opt-in skips, 168.66 seconds.
Full log: [first-bound-model-quality.log.gz](evidence/41/first-bound-model-quality.log.gz).

### D9 configuration first bounds

The installed source adapter and closed custody/restore protocol are implemented.
Four installed Linux cases pass in 55.08 seconds.
The native affected cohort passes 33 cases in 1.20 seconds.
The initial installed reader failure and corrected result remain in [D9 evidence](evidence/41/configuration-bound.md).
D10–D13 and D16 remain unfinished.

### D9 independent review corrections

Review identifies storage-fault translation, registered schema63 baseline compatibility, and unpublished backup export.
The corrections preserve old signed baseline fields and guard least-privilege private exports with current public custody trust.
Six installed Linux cases pass in 89.76 seconds.
The affected native cohort passes 27 cases in 1.47 seconds.
See [D9 correction evidence](evidence/41/configuration-bound.md).

### D9 mandatory expiry and profile omission

The final two installed boundary cases pass in 19.93 seconds.
Metadata-only backup expiry preserves source deletion during profile failure.
Another runtime capture enrollment prevents configuration admission through an omitted profile.
D9 now has eight installed cases across corrected cohorts.
The affected native cohort passes 27 cases in 1.47 seconds.
An earlier project quality run passes 493 tests, with 733 explicit opt-in skips, in 176.02 seconds.
The final D9 review confirmation remains pending.

Both independent D9 reviewers confirm `0e0da0b`, with zero remaining or new findings.

### D10 event configuration first bounds

D10 uses the separate privileged operator producer and fixed first schema identity.
Five installed cases pass in 88.04 seconds.
The custody-outage expiry variant passes separately in 15.00 seconds.
The native first-bound/catalogue cohort passes nine cases in 1.15 seconds.
Both initial fixture permission failures remain in [D10 evidence](evidence/41/event-bound.md).
Format, lint, and strict types pass. Independent review remains pending.
D12, D13, and D16 remain unfinished.

### D10 independent review corrections

The installed red reproduces runtime producer reuse and first-enrollment acknowledgement races.
The corrections reject runtime source reuse, exclude event publication from runtime maintenance,
and always check actual publication after owning SQL.
The complete corrected cohort passes eight cases in 124.01 seconds.
See [D10 evidence](evidence/41/event-bound.md). Independent correction confirmation remains pending.

Both independent D10 reviewers confirm `a435fa0`, with zero remaining or new findings.

## Reviewed D12, 2026-11-20

Commits `54c1c76`, `8a35b52`, `a74fc40`, and `d3675dd` implement history and command payload capture.
[Evidence](evidence/41/history-bound.md) records exact commands, results, and fixture failures.
Both independent reviews report zero findings. D13 and D16 remain active.

## Reviewed D13, 2026-11-20

Commits `09f8e55`, `66ff1c2`, and `85a77d9` implement and correct payload first bounds.
[Evidence](evidence/41/payload-bound.md) records eleven installed cases and four reproduced regressions.
Both reviews confirm zero findings. D16 remains active.

## Final D16 and whole-change verification

Implementation commits: `f7a7686`, `a4905c9`, and `a3f6d75`.
Reviewed evidence corrections: `5bc6a62`, `586bc93`, `1a5ea5d`, `e35fc39`, and `739c807`.
All 20 primary SQL cleanup kinds have actual owning-SDK deletion and source-loss evidence.
The original disclosure regression passes in the final live cohort.
Five fault/accounting cases and one actual quarantine-restore case pass across corrected runs.
Native quality: 524 passed, 787 explicit skips, 180.15 seconds.
Linux quality: 524 passed, 787 explicit skips, 116.57 seconds.
Both independent reviews report zero remaining or new findings.
Exact commands, image, settings, failed diagnostics, durations, and skipped checks: [D16 evidence](evidence/41/record-removal.md).
No hosted Actions run. Restored work remains quarantined.
