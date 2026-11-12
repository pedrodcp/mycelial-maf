# Ticket 30 acceptance mapping — draft

Evidence inventory prepared from the preserved local logs, JUnit XML, runner scripts,
`continuation-state.md`, `.scratch/framework/spec.md` and `traceability.json`.
This is intermediate component evidence, not a ticket-complete or release-gate result.
The latest inspected completed network cohort is six passes; the independent original-owner
expiry cleanup case is still a preserved genuine failure awaiting its paired fix/rerun.

## Acceptance scope

| Acceptance | Ticket 30 contribution | Remaining acceptance scope |
| --- | --- | --- |
| A77 / TC-DATA, TC-OPERATIONS | Explicit control projections; exclusion of raw values; eligible configuration with original clocks; encrypted copies, authenticated current expiry, safe deletion and accounting skeletons. | Restore with missing payload, stale/missing ledgers, deletion evidence and dispatch fencing remains later recovery qualification. No verified remote erasure claim. |
| A82 / TC-OPERATIONS | Explicit operator backup/exporter provisioning; versioned schema/build/lock identities; least-privilege export, authenticated creation, job status, durable approval/restart intent, retention and bounded rotation. | Controlled upgrade, restore/admin recovery, rollback preserving later effects and uncertain accounting require their own tickets and evidence. |

Source acceptance definitions: `../../../framework/spec.md` A77/A82 (lines 335/340
at inventory time); authoritative family mapping is `../../../framework/traceability.json`.
Do not mark either whole acceptance check passed from this ticket's subset.

## Implemented seam inventory and preserved evidence

The source-phase labels below identify the incremental feature/catalog cohort. They
are not final commit attestations. A later green proves its selected cases against
that installed snapshot; earlier mixed-cohort failures remain visible. There is no
single final source fingerprint or final matching-source full cohort in this draft.

| Implemented seam / phase | Acceptance contribution | Selected preserved evidence and exact result | Practical limit |
| --- | --- | --- | --- |
| Native operator CLI/SDK: detached owner signature, independent external trust, canonical manifest, ciphertext digest, authority, expiry and unsafe-object denial | A77, A82 | `crypto-red.xml`: 1 failed (missing backup command); `30-crypto-green.xml`: 1 passed, 2.747s. `30-crypto-verification.xml`: 6 passed, 12.957s. | Actual maintained age ciphertext and synthetic owner keys; authentication does not establish restore safety. |
| Completion-time expiry and direct SDK custody | A77, A82 | `30-crypto-clock-structural-red.xml`: unexpected clock keyword; `30-crypto-clock-behavior-red.xml`: DID NOT RAISE; `30-crypto-reviewed.xml`: 7 passed, 11.449s. `30-crypto-custody-red.xml`: DID NOT RAISE; `30-crypto-custody-green.xml`: 8 passed, 10.685s. | Deterministic time injection is the external clock seam; real filesystem/signatures remain in use. |
| Separate current-policy password/CA and network claim credentials | A77, A82 | `30-current-policy-custody-red.xml`: 2 failures; `30-current-policy-custody-green.xml`: 13 passed, 14.538s. `30-network-profile-custody-red.xml`: 1 pass/3 failures; `30-network-profile-custody-green.xml`: 4 passed, 1.824s. | Protected synthetic credentials; production custody/rotation is deployment input. |
| Original owner-local configuration lifetime and monotonic floor / v26 | A77 | `30-configuration-red.xml`: 1 failed; `30-configuration-monotonic-red.xml`: 2 failed; `30-configuration-reviewed.xml`: 4 passed, 49.316s (expiry, retry, unconfigured interval, shortening/sync). | Local PostgreSQL component behavior; legacy content receives no invented clock. |
| Dedicated read-only exporter and fresh publication check / v27 onward | A77, A82 | `30-exporter-structural-red.xml`: 1 failed. `30-exporter-race-creation-green-eligibility-red.xml`: 4 passed/1 failed, 96.822s; passes include direct-base-table denial, policy monotonicity, post-stream shortening denial and real encrypted creation. | The owner-capability omission remained red in this cohort; this was not a full exporter pass. |
| Full classified control families, private-value exclusion and current metadata verification / v29 | A77, A82 | `30-v29-families-http-index-inode-green.xml`: 4 passed, 191.929s (control-family privacy, real OIDC claim SDK, configuration-aware archive, inspected executable inode). | Fixed projection catalog, not permission to export unknown future tables/columns. |
| Event source configuration and immutable metadata / v30 | A77 | `30-v30-integration-green-new-boundaries-red.xml`: 2 passes/4 failures/1 error, 241.545s; event eligible export and metadata-survival cases pass. `30-coherent33-sdk-job-event-directory.xml`: selected bounded owner maintenance passes in a mixed 4-pass/2-failure cohort. | Earlier event setup/schema failures are not behavioral proof. Unrelated directory failures in mixed runs were subsequently revisited. |
| Real age process + filesystem custody/failure ownership | A77, A82 | Inode swap genuine failure is `30-http-bindings-inode-event-behavior-red.xml` (`backup_encryption_failed`), followed by v29 four-case green above. Foreign temporary collision genuine FileNotFound is `30-v30-integration-green-new-boundaries-red.xml`; collision later passes in `30-gates-job-green-http-recipient-red.xml` (4 passes/3 failures overall). | No internal collaborator mocks; adversarial real subprocess/path replacement and real O_EXCL collision. |
| Shared-host pool admission, opaque-byte accounting, current-copy rotation and next-export reserve | A77, A82 | `30-coherent32-boundaries.xml`: quota keyword structural red (5 passes/2 failures overall); `30-cleanup-oidc-host-red.xml`: quota DID NOT RAISE (2 passes/6 failures overall). Quota passes in `30-boundaries-green-backup-directory-red.xml` (9 passes/2 failures/1 skip overall). `30-directory-rotation-red-approval-legacy.xml`: missing rotation module; rotation passes in `30-rotation-event-directory-green.xml` (1 pass/2 failures overall). | Default 20 GiB shared directory; sparse opaque regular objects exercise logical accounting without physical multi-GiB allocation. Foreign/unknown objects remain counted and untouched. |
| Scheduled job pre/post rotation and retained verified copy after destructive rotation fault | A77, A82 | `30-job-rotation-agent-grants-red-directory-green.xml`: job pressure fails admission. `30-coherent33-sdk-job-event-directory.xml`: pressure job passes. `30-rotation-io-fault-red.xml`: 1 failed, new verified copy had been rolled back; `30-archive-fault-directory-green-unset-policy-red.xml`: fault preservation and positive pressure cases pass (4 passes/3 failures overall). | OS unlink fault injection only; real orchestration, crypto, archives and status. Failure remains nonzero and does not satisfy RPO. |
| Absolute signed expiry removes authenticated copies even without quota pressure | A77 | `30-absolute-expiry-red.xml`: removed 0 versus 1; `30-absolute-expiry-green-native.xml`: 11 passed, 14.783s including 10 archive regressions. | Signature/hash/index authentication still required. Public normal verification still denies expiry. |
| Local current-owner shortening expiry deletion, including later policy increase | A77 | `30-approval-restart-dynamic-expiry-fallback-delegation-red.xml`: local rotation removed 0 versus 1. `30-dynamic-expiry-fallback-delegation-green.xml`: 3 passed, 283.872s including local expiry deletion and two legacy collaboration regressions. | This establishes local retained-clock handling; independent network-owner expiry remained separately red below. |
| Distinct network actor, exact owner-registered references, purpose-bound backup identity and real OIDC | A77, A82 | `30-owner-configuration-green-maintenance-claims-red.xml`: owner registration passes in a mixed run. `30-v29-families-http-index-inode-green.xml`: real OIDC SDK passes. `30-durable-approval-network-coherent-green.xml`: 6 passed, 184.099s, including snapshot SDK, scheduled job, approval resume, separate identity registration, scope denial and exact single-use copy approval. | Actual local Keycloak/PostgreSQL, separate synthetic network identity; no publisher assertion substitutes original-owner permission. |
| Real encrypted network archive, durable approval/restart, fresh copy consent | A77, A82 | `30-network-encrypted-archive-red.xml`: invalid_backup_bindings. `30-approval-restart-dynamic-expiry-fallback-delegation-red.xml`: approval resume fails with wrong finite fault. Latest six-case durable network green above passes independent decryption/current checks and resume. | Original-owner shortening/body-erasure cleanup is not yet green in inspected evidence. |
| Network original-owner expiry after body erasure | A77 | **OPEN:** `30-network-owner-expiry-red.xml`: 1 failed, 67.354s; verification correctly rejects expiry, rotation returns removed 0 instead of 1. | Paired source/network maintenance-only expiry fix and real rerun pending at inventory cutoff. |
| Job CLI/status, host round and hourly deployment syntax | A82 | Job creation passes in `30-gates-job-green-http-recipient-red.xml`; failed-attempt status and capture watermark pass in `30-coherent32-boundaries.xml`; host round passes in `30-boundaries-green-backup-directory-red.xml`. `30-hourly-schedule-component-green.log`: verifyExit=0 with explicit validation-only executable substitution. | No service/account installation, elapsed hourly reliability measurement, production RPO/RTO, sandbox or reference-host qualification. |

## Reproduction and source boundaries

- Linux runner scripts beside this draft preserve selectors, flags, image and XML/log
  output paths. For the latest six-case approval cohort use
  `run-durable-approval-green-linux.sh`; for the pending owner expiry use
  `run-network-owner-expiry-red-linux.sh`; for local dynamic expiry/collaboration use
  `run-dynamic-expiry-work-green-linux.sh`.
- The inspected Linux green log records Python 3.14.7 / pytest 9.2.0 and an installed
  `.venv` under `/home/pepinhei.guest/mycelial-qualification/src/retention`.
  Runners enable the explicit integration flags and provisioned
  `MYCELIAL_AGE_BINARY=/tmp/mycelial-age-1.3.2`; real synthetic keys, databases and
  OIDC participants are created by the established compatibility fixtures.
- `continuation-state.md` records the frozen offline install command:
  `uv sync --frozen --all-groups --no-editable --no-build-isolation --reinstall-package mycelial-maf --offline`.
  Installed source was replaced between coherent phases. XML filenames alone do not
  attest a Git SHA; retain exact final source/wheel/resource fingerprints in final evidence.
- Native archive runners use `MYCELIAL_BACKUP_INTEGRATION=1` and the explicitly
  provisioned native age binary. JUnit XML gives test outcomes/durations; the paired
  `.log` gives command output. This draft does not invent absent exact native shell
  commands or source fingerprints.
- The available VM is reported as 4 CPU / 6 GiB / 32 GiB in continuation state.
  It is local compatibility/component evidence, below the specified reference host.

## Failure accounting and pending work

Failures and fixture errors are preserved, including unknown-command/module/keyword
structural reds, actual DID NOT RAISE reds, SQL/catalog incompatibility, duplicate
fixture keyword mistakes and old callers missing required command IDs. A case
blocked by setup/schema/fixture errors does not establish its intended behavioral
red; later coherent failures/successes must be used for that purpose. Mixed cohorts
remain mixed even when the particular mapped case passed.

The original five-case baseline stdout was overwritten by a retry. Its XML remains
`30-job-fixture-unset-event-network-work-red.xml` (1 pass, 3 failures, 1 fixture error).
The retry is separately preserved as `30-job-none-work-green-retry.{log,xml}`
(5 passes, 252.719s). See `validation-path-note.md`; do not present the retry stdout
as the original failure transcript.

**Pending:** original-owner network expiry green; final frozen offline native/Linux
installs and matching-source component selection; full quality suites once at end;
final source/resource/wheel identity; fresh independent standards/spec review;
review fixes and required reruns; final acceptance mapping and PR evidence.
The continuation note reports an intermediate full mypy pass over 283 files, which
is not a final post-fix type-check claim. `30-pre-final-contracts.log` checks design,
contracts and documentation; its own output disclaims runtime/release qualification.

Ticket 31 restore drills and later workload, isolation, recovery-objective and release
qualification remain outside this evidence. No hosted Actions dispatched, paid host,
production key deployment, remote erasure or whole A77/A82 gate pass is claimed.

## Preserved JUnit inventory

Generated from the XML files present when this draft was prepared. Counts below are
per run, **not additive unique coverage**; repeated cases overlap heavily. `Failures`
are assertion/runtime failures and `Errors` are separate fixture/setup errors.

| XML file | Tests | Failures | Errors | Skips | Seconds |
| --- | ---: | ---: | ---: | ---: | ---: |
| `30-absolute-expiry-green-native.xml` | 11 | 0 | 0 | 0 | 14.783 |
| `30-absolute-expiry-red.xml` | 1 | 1 | 0 | 0 | 1.655 |
| `30-anchored-verifier-native.xml` | 17 | 0 | 0 | 0 | 14.307 |
| `30-approval-restart-dynamic-expiry-fallback-delegation-red.xml` | 4 | 4 | 0 | 0 | 279.661 |
| `30-archive-fault-directory-green-unset-policy-red.xml` | 7 | 3 | 0 | 0 | 330.940 |
| `30-boundaries-green-backup-directory-red.xml` | 12 | 2 | 0 | 1 | 416.955 |
| `30-capability-cli-command-green.xml` | 1 | 0 | 0 | 0 | 4.461 |
| `30-capability-cli-command-red.xml` | 1 | 1 | 0 | 0 | 2.438 |
| `30-claims-maintenance-green-families-custody-red.xml` | 5 | 2 | 0 | 0 | 191.740 |
| `30-cleanup-oidc-host-red.xml` | 8 | 6 | 0 | 0 | 254.998 |
| `30-coherent32-boundaries.xml` | 7 | 2 | 0 | 0 | 316.808 |
| `30-coherent33-sdk-job-event-directory.xml` | 6 | 2 | 0 | 0 | 251.431 |
| `30-configuration-approval-green.xml` | 2 | 0 | 0 | 0 | 1.251 |
| `30-configuration-approval-red.xml` | 1 | 1 | 0 | 0 | 1.218 |
| `30-configuration-binding-behavior-red.xml` | 1 | 1 | 0 | 0 | 48.015 |
| `30-configuration-green.xml` | 1 | 0 | 0 | 0 | 53.156 |
| `30-configuration-monotonic-red.xml` | 2 | 2 | 0 | 0 | 46.523 |
| `30-configuration-policy-green.xml` | 3 | 0 | 0 | 0 | 1.226 |
| `30-configuration-policy-red.xml` | 1 | 1 | 0 | 0 | 2.529 |
| `30-configuration-red.xml` | 1 | 1 | 0 | 0 | 49.270 |
| `30-configuration-reviewed.xml` | 4 | 0 | 0 | 0 | 49.316 |
| `30-configuration-verification.xml` | 2 | 0 | 0 | 0 | 50.174 |
| `30-crypto-clock-behavior-red.xml` | 1 | 1 | 0 | 0 | 1.659 |
| `30-crypto-clock-structural-red.xml` | 1 | 1 | 0 | 0 | 2.601 |
| `30-crypto-custody-green.xml` | 8 | 0 | 0 | 0 | 10.685 |
| `30-crypto-custody-red.xml` | 1 | 1 | 0 | 0 | 1.241 |
| `30-crypto-green.xml` | 1 | 0 | 0 | 0 | 2.747 |
| `30-crypto-profile-regression.xml` | 11 | 0 | 0 | 0 | 14.338 |
| `30-crypto-reviewed.xml` | 7 | 0 | 0 | 0 | 11.449 |
| `30-crypto-verification.xml` | 6 | 0 | 0 | 0 | 12.957 |
| `30-current-policy-custody-green.xml` | 13 | 0 | 0 | 0 | 14.538 |
| `30-current-policy-custody-red.xml` | 2 | 2 | 0 | 0 | 1.689 |
| `30-directory-rotation-red-approval-legacy.xml` | 4 | 2 | 0 | 0 | 216.708 |
| `30-durable-approval-network-coherent-green.xml` | 6 | 0 | 0 | 0 | 184.099 |
| `30-dynamic-expiry-fallback-delegation-green.xml` | 3 | 0 | 0 | 0 | 283.872 |
| `30-event-guard-green-export-collision-red.xml` | 3 | 1 | 2 | 0 | 125.603 |
| `30-event-migration-fixed-metadata-red.xml` | 4 | 3 | 0 | 0 | 186.737 |
| `30-exporter-policy-and-cleanup-red.xml` | 2 | 2 | 0 | 0 | 93.099 |
| `30-exporter-race-creation-green-eligibility-red.xml` | 5 | 1 | 0 | 0 | 96.822 |
| `30-exporter-structural-red.xml` | 1 | 1 | 0 | 0 | 46.903 |
| `30-gates-job-green-http-recipient-red.xml` | 7 | 3 | 0 | 0 | 342.364 |
| `30-http-bindings-families-red-custody-green.xml` | 5 | 3 | 0 | 0 | 193.532 |
| `30-http-bindings-inode-event-behavior-red.xml` | 4 | 4 | 0 | 0 | 191.368 |
| `30-inspection-refactor-native.xml` | 13 | 0 | 0 | 0 | 16.556 |
| `30-job-fixture-unset-event-network-work-red.xml` | 5 | 3 | 1 | 0 | 244.480 |
| `30-job-none-work-green-retry.xml` | 5 | 0 | 0 | 0 | 252.719 |
| `30-job-rotation-agent-grants-red-directory-green.xml` | 3 | 2 | 0 | 0 | 170.361 |
| `30-metadata-http-green-publication-watermark-status-red.xml` | 4 | 3 | 0 | 0 | 217.840 |
| `30-network-encrypted-archive-red.xml` | 1 | 1 | 0 | 0 | 57.894 |
| `30-network-job-red-local-cleanup-directory-green.xml` | 4 | 1 | 0 | 0 | 268.812 |
| `30-network-owner-expiry-red.xml` | 1 | 1 | 0 | 0 | 67.354 |
| `30-network-profile-custody-green.xml` | 4 | 0 | 0 | 0 | 1.824 |
| `30-network-profile-custody-red.xml` | 4 | 3 | 0 | 0 | 2.308 |
| `30-network-profile-green.xml` | 1 | 0 | 0 | 0 | 1.441 |
| `30-network-profile-red.xml` | 1 | 1 | 0 | 0 | 0.600 |
| `30-network-sdk-compat-green.xml` | 1 | 0 | 0 | 0 | 2.881 |
| `30-network-sdk-compat-red.xml` | 1 | 1 | 0 | 0 | 2.493 |
| `30-owner-configuration-green-maintenance-claims-red.xml` | 3 | 2 | 0 | 0 | 144.577 |
| `30-owner-configuration-red-cleanup-green.xml` | 5 | 4 | 0 | 0 | 238.044 |
| `30-rotation-event-directory-green.xml` | 3 | 2 | 0 | 0 | 168.024 |
| `30-rotation-io-fault-red.xml` | 1 | 1 | 0 | 0 | 52.603 |
| `30-v29-families-http-index-inode-green.xml` | 4 | 0 | 0 | 0 | 191.929 |
| `30-v30-integration-green-new-boundaries-red.xml` | 7 | 4 | 1 | 0 | 241.545 |
| `crypto-red.xml` | 1 | 1 | 0 | 0 | 2.134 |
