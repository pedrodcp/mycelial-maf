# Ticket 30 acceptance evidence

Candidate: `4a59687f7f35fb48552cd25fbceec48f3d32e26a`.
Review base: `0c99e3c1be25f56b00dcecca0bef8ca53ca44637`.
This mapping distinguishes completed final quality checks from the older baseline
component cohort and the completed affected-component rerun.
It does not establish whole A77/A82, restore, workload or release qualification.

## Acceptance contributions

| Acceptance / family | Implemented behavior and public seam | Completed component evidence |
| --- | --- | --- |
| A77 / TC-DATA, TC-OPERATIONS | Dedicated read-only exporter; explicit classified projections preserve safety/accounting state while excluding raw work, observation, knowledge, artifact and private-error values. Only configuration with authenticated original clocks and current permission is copied. | `30-v29-families-http-index-inode-green.xml`: 4 passes, 191.929s; eligible event export/metadata cases also pass in `30-v30-integration-green-new-boundaries-red.xml` (mixed cohort, not wholly green). |
| A77, A82 / TC-OPERATIONS | Real age v1.3.2 streaming encryption; independent Ed25519 trust; canonical signed manifest and detached bounded index; authority, digest, expiry and current-policy checks; no plaintext archive. SDK/CLI/process/filesystem seams. | `30-absolute-expiry-green-native.xml`: 11 passes, 14.783s; `30-anchored-verifier-native.xml`: 17 passes, 14.307s. Real encrypted creation, independent decryption and inspected-inode race coverage in the v29 cohort above. |
| A77 | Original owner-local retention, retry non-resurrection and current floor remain effective across shortening, an unconfigured interval and a later increase. Metadata survives body removal. | `30-configuration-reviewed.xml`: 4 passes, 49.316s; local effective-expiry cleanup passes in `30-dynamic-expiry-fallback-delegation-green.xml`: 3 passes, 283.872s overall. |
| A77, A82 | Source-owner registered references; distinct network publication/backup identities; exact-purpose OIDC claims; fresh consent before selection and publication; durable per-archive approval/resume. | `30-durable-approval-network-coherent-green.xml`: 6 passes, 184.099s, including SDK, scheduled job, approval resume, separate identity and scope/approval denials. |
| A77 | Known absolute expiry and independently verified current-owner expiry remove authenticated archives without quota pressure; ordinary verification still denies expiry and unknown/untrusted objects remain untouched. | `30-absolute-expiry-green-native.xml`: 11 passes overall. `30-network-owner-expiry-green.xml`: **1 pass, 79.41s**, superseding its genuine `30-network-owner-expiry-red.xml` removed-0-versus-1 failure. |
| A77, A82 | Shared 20 GiB host pool counts opaque/foreign regular bytes; bounded incoming/next-export reserve; rotation preserves newest capture and new authenticated copy; faults retain the verified copy and report failure. Public SDK/job and OS-boundary seams. | Admission passes in `30-boundaries-green-backup-directory-red.xml`; SDK rotation passes in `30-rotation-event-directory-green.xml`; job rotation passes in `30-coherent33-sdk-job-event-directory.xml`; destructive I/O fault passes in `30-archive-fault-directory-green-unset-policy-red.xml`. These are mixed cohorts; only named passing cases contribute. |
| A82 | Explicit operator jobs, durable intent and interrupted/failure status; hourly host round and protected profiles. Failed jobs cannot claim RPO. | Real job creation, status/capture watermark and host-round cases pass in `30-gates-job-green-http-recipient-red.xml`, `30-coherent32-boundaries.xml` and `30-boundaries-green-backup-directory-red.xml` respectively. Hourly service/timer validation: `30-hourly-schedule-component-green.log` verifyExit=0 with validation-only executable substitution. |

## Final validation status

| Check | Status at this handoff |
| --- | --- |
| Independent fresh Standards review | Complete: 0 actionable findings. |
| Independent fresh Spec review | Complete: 0 actionable findings. |
| Native final full quality suite | Passed at `4a59687`: 238 tests / 491 explicit opt-in skips, 196.735s; `30-maintenance-native.{log,xml}`. |
| Linux final full quality suite, wheel and runtime manifest | Passed at `4a59687`: 238 tests / 491 explicit opt-in skips, 164.566s; `30-maintenance-linux.{log,xml}`. |
| Baseline installed component cohort | Passed at earlier `3131934`: 60 cases, 1710.899s, no skips; `30-linux-final-components.{log,xml}`. This is not a 60-case rerun of `4a59687`. |
| Known-expiry local/source maintenance correction | At `a8df868`: 4 genuine failures, 185.29s (`30-unconfigured-archive-expiry-red.{log,xml}`), then 9 passes, 463.329s (`30-known-expiry-maintenance-green.{log,xml}`). Covers configured, absent and unsynchronised policy states. |
| Receiver absent/unsynchronised policy correction | At `a8df868`: 2 genuine failures, 129.71s (`30-receiver-policy-expiry-red.{log,xml}`). Correction at `4a59687` passes the final affected cohort below. |
| Final affected installed components | **Passed: 11 cases, 724.316s, no skips** at `4a59687`, `run-final-maintenance-components-linux.sh`. This is separate from the ordinary quality-suite opt-in skips. |
| Final matching-source/resource/wheel attestation | Passed at `4a59687`: all 183 source/resource entries match both installed hosts. Matching native/Linux wheel SHA-256: `6a1f8fb3c784a784e10008f905bcf62210f83856c2be384ac7feaf0b51e5ae9b`. |

Reviews: `../../reviews/30-final-review.md`. The two independent reviewers inspected
the final committed `4a59687` candidate, with 0 Standards and 0 Spec findings;
review does not replace behavioral validation. The earlier review is retained in
`../../reviews/30-candidate313-review.md`.

Exact commands, cache argument, environment, scopes and output paths are documented
in `commands.md`; machine-readable phase/result pointers are in `qualification.json`.
Final quality runners are `run-maintenance-quality-{native,linux}.sh`; the final
11-case affected runner is `run-final-maintenance-components-linux.sh`.

## Evidence integrity and limits

`acceptance-mapping-draft.md` is the earlier detailed historical inventory, including
original genuine reds, structural/setup failures and mixed-cohort counts. Its older
pending-owner-expiry/review notes are superseded by this mapping. Do not sum repeated
cohorts as unique coverage or treat setup failures as behavioral reds.
`validation-path-note.md` documents one overwritten baseline stdout; its original
five-case XML and separate five-pass retry XML remain preserved.

Local Linux uses the existing 4 CPU / 6 GiB / 32 GiB compatibility VM with actual
PostgreSQL, OIDC, age, isolated synthetic keys and filesystem/process behavior.
Hourly syntax checks did not install the service/account or measure an hourly
production objective. No hosted Actions were dispatched. Restore safety, safe
read-only RTO/RPO drills, reference-host workload/isolation and release gates remain
later work; no paid infrastructure, production secrets or verified remote erasure
is claimed. Ticket 30 contributes to A77/A82 rather than closing those whole gates.
