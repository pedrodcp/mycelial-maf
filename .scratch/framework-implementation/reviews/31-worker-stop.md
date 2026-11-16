# Ticket 31: first supervisor stop and capacity release

Baseline: `fb881a8`; reviewed 2026-11-16. This bounded addition captures genuine
capability-worker `finish` observations. Ticket31 and every whole recovery scope
remain incomplete.

The real installed echo worker completed and its public TaskView acknowledged
completion with zero independently retained stop records (red150.78s). The first
implementation passes the same tracer (157.25s), including custodian restart and
signed restore-prefix replay. This is actual supervisor execution, without a
fabricated ProcessOutcome, credential, authority or receipt.

The typed plan pins original launch and latest committed channel, original
job/attempt/result/supervisor/generation and clocks, exact job/session/task CAS,
actual process outcome, schema state and output digest. No output bytes, channel
credentials or private reason enters custody. The final source transaction repeats
the CAS, saves permitted output, records actual supervisor stopping, revokes the
channel, releases exactly one running/return reservation and retains an immutable
relay atomically. Independent signed publication precedes completion acknowledgement
and aggregate capacity reuse. Historical publication never executes or releases
capacity again. Schema54 excludes source stop progress from restored authority.

The original live pause tracer passes163.82s: public peer/owner completion is
blocked and a second genuinely authorized work request cannot reuse released
capacity until the real terminal call completes. Its permissions and original
clocks are created before the pause, without replacement authority.

## Standards

Fresh-context source review and owner-command correction re-review report no
confirmed documented-standard breaches or actionable heuristic smells. The final
source-loss test and fault fixture were also read separately, with no actionable
finding. No reviewer ran tests or services.

A nonblocking hardening observation distinguishes plan-bound receipts from full
signed terminal-body verification at source guards. It is not a demonstrated new
restore bypass: live relay fields are immutable, relay rows are excluded from
restored execution authority, and independent custody/replay authenticates complete
signed records. No broader source-compromise protection is claimed here.

## Spec

The first review found P2: owner cancellation commands could return a completed
TaskView while the stop terminal was pending. Actual HTTPS owner cancellation
under the real pause reproduces the missing denial (131.17s). The correction
commits the authenticated safety command first, then checks launch/stop publication
in a separate control transaction before returning. This includes stored exact
command retries and does not roll back mandatory cancellation when custody is
unavailable. The corrected installed barrier/exact-retry tracer passes157.74s.
Source re-review reports zero remaining actionable defects.

## Qualification

Native runtime-candidate suite:239 passed/579 explicit integration skips198.25s.
Two Linux source-exit cases were added after native collection; separate final
four-case native collection skips all four for the explicit Linux opt-in. Actual
Linux execution supplies their behavioral evidence. Ruff/format, strict mypy398,
imports, contracts and frozen lock checks pass. Native catalogue pairing passes
2.55s after reinstalling the current package; the initial old-installed-package
failure is retained separately.

One command-fix run stopped in setup at the enforced PostgreSQL disk-pressure80
threshold. Only eight explicit old, unused, reclaimable, unshared framework pip
build-cache layers were removed; root use fell79% to75%. Existing images,
containers, volumes and data were preserved. Another run stopped before the
command assertion because the fault reader assumed exactly one publication marker.
`finish` and polling may concurrently publish the same immutable stop; the corrected
reader permits bounded identical markers and still rejects conflicting evidence.
Both failed runs remain separate from behavioral passes.

Final normal and both source-exit cases pass3/3 in446.50s. Affected legacy worker
completion/result restart, pending cancellation and running-cancel/late-completion
compatibility pass3/3 in320.12s. Schema54 disk loss passes21.79s: control
RPO2.021958s/read-only RTO12.631605s, original independent intent preserved after
actual source volume destruction and fresh work disabled. These are local Linux
component results; every whole recovery scope remains uncovered. Exact commands, configuration, artifacts and skipped checks
are in `../evidence/31/qualification.json` and `../evidence/31/run-worker-stop-linux.sh`.

Other stopping/revocation/return-pending families, checkpoint continuation, other
roles/generations, broader source coverage, fenced baseline/latest-state replay and
positive live reconciled restored work remain pending. Checkpoints still advertise
empty coverage and no baseline/state root. No production OIDC, reference-host
sandbox/workload/release qualification or full-work recovery bound is established.
