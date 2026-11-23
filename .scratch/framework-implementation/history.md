# Implementation history

Dated progress notes and per-ticket outcomes moved from [map.md](map.md) on
2026-11-23, unchanged. They record what was true when written; current state
is each ticket's `Status:` line.

## Ticket 33 reference application component result

Draft [PR #42](https://github.com/pedrodcp/mycelial-maf/pull/42) completes
[33](issues/33-reference-application-examples.md) and approved blockers
[58](issues/58-peer-artifact-transfer.md) / [59](issues/59-peer-result-return.md)
at runtime source `0a81405`. Both exact Q7 capabilities run through guarded
cross-owner collaboration and pinned requester validation. Finite/standing goals,
events, command replay and restart preserve authority and cumulative budgets.
Native/default Linux quality each passes **448 / 674 explicit opt-in skips**;
**44 distinct component cases** pass. All 280 package hashes match both hosts;
Standards and Spec reviews each finish with zero findings.
[Evidence](evidence/33/INDEX.md), [qualification](evidence/33/qualification.json),
[mapping](evidence/33/acceptance-mapping.md) and [review](reviews/33-code-review.md)
retain exact commands, all original failures and the explicit compatibility
profile. No Actions ran. The PR remains a draft, unmerged; default performance,
34–40, restricted staging 56 and uncovered recovery 41–50 remain separate.

## Execution progress

- 2026-11-19 — [55: Stage received artifacts as read-only worker input](issues/55-worker-artifact-input.md): closed the remaining trusted-process dispatch and lifecycle checks, including a final pre-launch authority/deadline refusal. All 49 distinct selected Linux integration cases pass; focused Linux worker units pass 43; native/Linux full quality each passes 391 with 663 explicit opt-in skips. Native/Linux/service-image wheel hashes match; independent Standards/Spec have zero actionable findings. [Evidence](evidence/55/README.md), [qualification](evidence/55/qualification.json) and [review](reviews/55-code-review.md) preserve exact commands/configuration, original failures and separate gates. Prepared for a PR into `develop`; stop after creation without merging or starting 33. Restricted input remains 56.

- 2026-11-18 — [57](issues/57-schema-check-startup-cost.md): lazy IRI grammar cuts the schema-check import from 2.15 s to 0.38 s, and the 9 local `test_decisions` failures now pass. Rootless fixture opt-in added. Ticket 33 resumes after this lands.

- 2026-11-18 — [55: Stage received artifacts as read-only worker input](issues/55-worker-artifact-input.md): trusted-process staging, `StagingBudget`, reconciliation sweep and broker content hardening implemented. 15 unit and 6 new PostgreSQL tests pass. End-to-end `WorkerStore` qualification needs the full service harness, and the in-process staging budget is a deviation awaiting user confirmation. Restricted staging split to [56](issues/56-restricted-artifact-input.md) at the user's direction.

- 2026-11-18 — [54: Commit received artifacts as task-bound provider inputs](issues/54-received-artifact-ingress.md): `ReceivedArtifacts` implemented without a migration; 27 real-PostgreSQL component tests pass. Real-service authority integration remains with the Linux qualification harness. Ticket 55 is now unblocked once this lands.

- 2026-11-18 — [33: Ship both reference applications through public interfaces](issues/33-reference-application-examples.md): reference-logic and independent-validator slice implemented in `examples/reference_apps/` ([guide](../../docs/toolchain/reference-applications.md)). Provider handler installation and criteria 3–5 wait on the user-approved artifact-input design ([proposal](33-artifact-input-proposal.md)): tickets 54 (received-artifact ingress) and 55 (staged read-only worker input). No acceptance ID or later gate is claimed whole.

- 2026-11-06 — [05 — Enroll agents and discover exact capabilities](issues/05-membership-and-directory.md): implemented and independently reviewed at `c217544`, with zero remaining Standards/Spec findings. [Full real Linux service qualification](https://github.com/pedrodcp/mycelial-maf/actions/runs/42222294582) passes 13/13; [real identity qualification](https://github.com/pedrodcp/mycelial-maf/actions/runs/42222294585) passes 31 tests; [Linux/macOS quality](https://github.com/pedrodcp/mycelial-maf/actions/runs/42222294584) passes. Local frozen checks pass 116 tests with 44 explicit Linux-only opt-in skips. [PR #6](https://github.com/pedrodcp/mycelial-maf/pull/6) targets `develop` and awaits user review/integration; 06 remains blocked until it lands. Acceptance mapping, exact configuration, evidence and remaining boundaries are in the ticket Answer and [directory guide](../../docs/toolchain/directory.md). M1 and integrated release gates remain pending.

- 2026-11-06 — [PR #4](https://github.com/pedrodcp/mycelial-maf/pull/4) merged at `9a2a061627a7729ffd15fd9625ed0a56754a0463`. Ticket 03 is integrated. Claimed [04 — Start isolated, authenticated services](issues/04-isolated-authenticated-services.md); its three public/compatibility test boundaries and review base are user-approved.

- 2026-11-06 — [PR #3](https://github.com/pedrodcp/mycelial-maf/pull/3) merged into `develop` at `898ad980b1248c5da38b8a9faf9f515495c9a13e`, completing [ticket 02](issues/02-service-identity-compatibility.md)'s integration dependency. The user reported the merge and GitHub confirmed it. Ticket 03 is the next unstarted, unblocked ticket; ticket 04 still awaits 03. This merge does not complete M0 or the integrated release gates.

- 2026-11-06 — [02: Prove service identity compatibility](issues/02-service-identity-compatibility.md): implemented and independently reviewed through `9d95c24`, with zero remaining Standards/Spec findings. [Real Linux Keycloak/PostgreSQL qualification](https://github.com/pedrodcp/mycelial-maf/actions/runs/42185935245) passes all 23 integration tests; local full verification passes 66 tests with 23 Linux-only cases skipped. The [configuration/evidence guide](../../docs/toolchain/service-identity.md) records the user-approved strict assertion provider, exact versions/locks, test mapping and deferred boundaries. [PR #3](https://github.com/pedrodcp/mycelial-maf/pull/3) targets `develop` and remains open for user approval. Ticket 04 remains blocked until both 02 and 03 land; M0 and integrated acceptance/release gates remain pending.

- 2026-11-05 — PR #2 merged at `9ae97c1`, completing ticket 01's integration dependency. Claimed [02: Prove service identity compatibility](issues/02-service-identity-compatibility.md) on `codex/02-service-identity-compatibility`. The user approved the service-verifier/replay and browser-session test boundaries, and requires every subsequent PR to remain open for their approval. Ticket 03 is independently unblocked; ticket 04 waits for 02 and 03 to land.

- 2026-11-05 — [01: Lock the build and verification toolchain](issues/01-locked-build-and-toolchain.md): implemented and independently reviewed on `codex/01-locked-build-toolchain`; [PR #2](https://github.com/pedrodcp/mycelial-maf/pull/2) targets `develop`, awaiting integration. [Linux/macOS CI passed at 518cd92](https://github.com/pedrodcp/mycelial-maf/actions/runs/42081265912); live check state is on the PR. All 23 tests, Ruff, strict mypy, contract/OpenAPI checks, clean frozen installation and builds pass. Exact Python/uv/dependency locks, native observations, image digests, license/advisory scope and qualification limits are in the [toolchain guide](../../docs/toolchain/README.md). Both final review axes have no actionable findings. M0 and real identity qualification remain pending. Tickets 02/03 must wait for this boundary to land.

## Publication record

- 2026-11-05: User approved the proposed granularity and exact blocking edges.
- Published one local Markdown file per ticket with task type, canonical triage
  state, direct blockers, concrete acceptance criteria and source links.
- Application implementation, runtime qualification, workload measurements
  and release remain pending; no public publication/deployment is implied.
- Publication checks passed: all 40 approved blocker lists match, the graph is
  acyclic, the initial frontier is 01, all 85 acceptance IDs are assigned, and
  all 587 local links resolve. Ticket metadata and Markdown hygiene also pass.
- The existing combined specification verifier passed unchanged, including the
  seven original milestones and requirement/test-family mapping. These checks
  establish ticket/document consistency, not application or release readiness.


## Ticket 03 implementation outcome

- 2026-11-06: [03 — Prove human management login](issues/03-human-management-login.md)
  implemented on `codex/03-human-management-login`; [PR #4](https://github.com/pedrodcp/mycelial-maf/pull/4)
  targets `develop` for user review. Browser PKCE/MFA, native-only session storage,
  refresh/logout continuity and limited automation compatibility are qualified.
- At code `a4d024a`, full local checks pass **96 tests** (31 explicit Linux-only
  skips); pinned real Linux issuer/PostgreSQL/Secret Service qualification passes
  **31/31**, including the 23 existing service cases. Linux/macOS quality, builds
  and independent Standards/Spec reviews pass. Exact evidence and limitations are
  in the ticket and [review report](reviews/03-code-review.md).
- Ticket 04 awaits review/integration of 03. This does not complete later
  acceptance slices, application services, live authority or release gates.


## Ticket 04 implementation outcome

- 2026-11-06: [04 — Start isolated, authenticated services](issues/04-isolated-authenticated-services.md)
  implemented on `codex/04-isolated-authenticated-services`; [PR #5](https://github.com/pedrodcp/mycelial-maf/pull/5)
  targets `develop`. Full local verification: 104 passed, 38 Linux-only skips;
  frozen builds, Ruff, strict mypy and contract checks pass. At `696a856`,
  [real Linux service qualification](https://github.com/pedrodcp/mycelial-maf/actions/runs/42204566615)
  passes 7/7, [identity qualification](https://github.com/pedrodcp/mycelial-maf/actions/runs/42204566581)
  passes 31/31, and [Linux/macOS quality](https://github.com/pedrodcp/mycelial-maf/actions/runs/42204566610)
  passes. Independent Standards and Spec reviews each have zero remaining
  actionable findings. Exact setup, acceptance slices and deferred worker,
  live-authority and topology gates are in the [service guide](../../docs/toolchain/services.md)
  and ticket Answer. Await user review/merge before starting ticket 05; M1 and
  integrated acceptance/release qualification remain pending.


## Ticket 06 implementation outcome

- 2026-11-06: [06 — Deliver messages durably under bounded capacity](issues/06-durable-bounded-delivery.md)
  implemented on `codex/06-durable-bounded-delivery`, targeting `develop` for review.
  Canonical durable receipts, atomic inbox/outbox, fenced generations, one-second
  recovery polling, explicit admission limits and reserved control recovery are
  implemented. The [operations guide](../../docs/toolchain/delivery.md) records
  required migration/grants/monitor setup and deliberately closed later surfaces.
- At final code/test candidate `1a81602`, [real Linux qualification](https://github.com/pedrodcp/mycelial-maf/actions/runs/42239845527)
  passes 11 delivery plus 13 service/directory cases, zero failures/errors/skips.
  [Linux/macOS quality](https://github.com/pedrodcp/mycelial-maf/actions/runs/42239845553)
  passes 123 tests with 55 explicit Linux integration skips on each OS, including
  frozen builds, audit and inventories. Independent [Standards/Spec reviews](reviews/06-code-review.md)
  conclude zero actionable findings. Only tracker/evidence documentation follows.
- Ticket 07 awaits review/integration of 06. Live peer authority, business
  acceptance/execution, event planning, cancellation, retention and integrated
  deployment/release gates remain in their owning tickets; M1 is not complete.

## Ticket 07 implementation finding

[Live authority changes](issues/07-live-authority-changes.md) implement fresh
online pair checks, durable conflict/compromise holds, reserved reconciliation,
private membership-change delivery, restart-safe denial and uncertainty, and
forward migration of private administrator reasons into payload storage.
Qualified source `f2a60e7` has zero actionable findings on both independent review
axes; frozen local checks pass 127 tests, and real Linux qualification passes 37
service plus 31 identity cases. The owner-approved payload reserve correction
preserves the 256 MiB total and separates raw safety content from control data.
See the [review](reviews/07-code-review.md) and
[operations guide](../../docs/toolchain/live-authority.md). This does not mark whole
acceptance/workload/release gates passed; 38/39 remain pending reference hardware.

- PR #8's repeated service run exposed the fixed-delay restart fixture race.
  Qualification for the authenticated-readiness correction and complete per-suite
  CI matrix is tracked by [PR #8 checks](https://github.com/pedrodcp/mycelial-maf/pull/8/checks).
  Initial `f2a60e7` pass counts remain historical until the corrected head passes.

- 2026-11-06: Ticket 07 [PR #8](https://github.com/pedrodcp/mycelial-maf/pull/8) merged as `8198e20` after all six corrected-head CI jobs and both review axes passed. Its Answer records final evidence. Ticket 08 is claimed on `codex/08-owner-policy-activation`; its implementation and qualification are in progress.

## Ticket 08 local implementation candidate

[Owner policy activation](issues/08-owner-policy-activation.md) adds strict bounded TOML, immutable private definitions, explicit owner CAS activation/revocation, typed fail-closed decisions and limits guards through HTTP/SDK/CLI. The [operations guide](../../docs/toolchain/policies.md) records mandatory security and deferred execution boundaries. Corrected source `901c1c3` passes 135 local tests and all 82 unique actual Linux integration cases; both independent review axes have zero residual findings. Hosted Actions quota is exhausted: the user authorises publishing/merging green PRs with local results recorded in the PR and `[skip ci]` commits. See the [review](reviews/08-code-review.md), [safe evidence](evidence/08/qualification.json) and [PR evidence](08-pr.md). Whole acceptance/workload/release gates remain pending.

- 2026-11-07: Ticket 08 merged through [PR #9](https://github.com/pedrodcp/mycelial-maf/pull/9) as `b736431` after 135 local and 82 unique real Linux integration passes, clean independent Standards/Spec reviews and a clean frozen dependency audit. No hosted Actions were used. Ticket 09 is claimed on `codex/09-protected-operation-broker`.

## Ticket 09 qualification

[Protected-operation broker](issues/09-protected-operation-broker.md), source
`e3f8d38`, passes 140 local tests and all 99 unique real Linux integration cases.
Both [independent review axes](reviews/09-code-review.md) have zero residual findings;
the frozen dependency audit is clean. [PR #10](https://github.com/pedrodcp/mycelial-maf/pull/10)
and [safe evidence](evidence/09/qualification.json) retain commands, profiles and
results without hosted Actions. This is component qualification, not worker,
workload, soak, rootless deployment or whole release qualification.

- 2026-11-07: Ticket 09 merged through [PR #10](https://github.com/pedrodcp/mycelial-maf/pull/10) as `bdf35d1` after 140 local tests, 99 unique actual Linux integration passes, a clean dependency audit and zero residual findings on both review axes. Ticket 10 is claimed on `codex/10-single-use-approvals`.


## Ticket 10 qualification and stopping point

[Single-use approvals](issues/10-single-use-approvals.md), source `fd8eeaa`, pass
141 local tests and all 120 unique real Linux integration cases (126 Linux passes
including six public tests). Both [review axes](reviews/10-code-review.md) report
zero residual findings after effective approval-lifetime enforcement was fixed.
The frozen dependency audit, builds and package checks are clean.
[PR #11](https://github.com/pedrodcp/mycelial-maf/pull/11),
[PR evidence](10-pr.md) and [safe qualification](evidence/10/qualification.json)
record exact commands, source, environment and results without hosted Actions.
The user requested stopping after this issue is merged into `develop`; no ticket
11 or later was claimed. Later production and release gates remain pending.

- 2026-11-07 — [11 — Manage root-goal budgets and request allocations](issues/11-root-goal-allocations.md): PR #12, reviewed implementation `34d1df8`, zero residual Standards/Spec findings. Full local142 passed135 explicit skips; all135 distinct real Linux integration cases pass; matching Mac/Linux wheel hashes and dependency audit pass. [Evidence and commands](11-pr.md). No Actions used; local component evidence does not establish release qualification. Continue12–13 under user authorization.

- 2026-11-07: [12](issues/12-original-authority-disclosure.md) implemented and independently reviewed at `c90f2b4`; 147 distinct real Linux integration cases pass. [PR #13](https://github.com/pedrodcp/mycelial-maf/pull/13) records local evidence and authorized integration.


## Ticket 13 qualification

[Bounded asynchronous work](issues/13-asynchronous-work-acceptance.md), source
`faa4841`, passes 147 local tests and 167 distinct real Linux integration cases
(179 Linux passes including selected SDK checks). Both independent review axes
report zero residual findings; frozen builds/wheels and the dependency audit pass.
[Exact PR evidence](13-pr.md), [review](reviews/13-code-review.md),
[qualification](evidence/13/qualification.json) and
[acceptance mapping](evidence/13/acceptance-mapping.json) retain the commands and
implemented boundaries. The earlier local authentication observation remains
[unconfirmed and tracked](follow-ups/local-qualification-401.md). No Actions used.
Worker, planner, reporting and whole deployment/release/workload gates remain pending.

## Ticket 14 qualification and stopping point

[Trusted-process workers](issues/14-trusted-process-workers.md), source `2b6f3ba`,
pass 166 frozen quality tests on each macOS and Linux plus all 7 worker integration
cases. The full 174-case integration matrix passed at `c1b0300`; after the final
worker-only pipe cleanup, affected worker cases and full quality checks were repeated.
Matching builds, the frozen
dependency audit and both independent review axes pass. [Exact PR evidence](14-pr.md),
[review](reviews/14-code-review.md), [qualification](evidence/14/qualification.json)
and [acceptance mapping](evidence/14/acceptance-mapping.json) retain boundaries,
commands and the resolved staging, composite-fixture OOM and cold-start lock regressions.

The user's current instruction is to create the feature PR into `develop` and stop
without merging. Ticket 15 remains unclaimed pending integration of 14. This is
trusted-development component compatibility, not restricted Linux host isolation,
rootless deployment, workload, soak or release qualification. No Actions were used.

- 2026-11-09 — GitHub confirmed [ticket 14 / PR #15](https://github.com/pedrodcp/mycelial-maf/pull/15)
  merged at `71c85063f721eef47abd10340b610bc2c35c8859`. Implemented
  [15 — Execute jobs in restricted Linux workers](issues/15-restricted-linux-workers.md)
  on `codex/15-restricted-linux-workers`. Runtime source `4cf6b23` passes both
  macOS/Linux frozen full suites (167 tests each / 197 explicit integration skips)
  and all 43 selected real Linux integration cases. Both review axes have zero
  remaining findings. [Exact evidence and boundaries](15-pr.md) distinguish
  restricted-worker component compatibility from rootless service/topology,
  workload and release qualification. This run creates the feature PR into
  `develop` and stops; ticket 16 waits for integration.

- 2026-11-09 — GitHub confirmed [PR #16](https://github.com/pedrodcp/mycelial-maf/pull/16) merged at `2734651`, integrating [15](issues/15-restricted-linux-workers.md). Claimed [16 — Schedule work with safe capacity reservations](issues/16-capacity-and-readiness-scheduling.md) from that baseline on `codex/16-capacity-and-readiness-scheduling`, using the user-approved recommended boundaries.

- 2026-11-09 — [16 — Schedule work with safe capacity reservations](issues/16-capacity-and-readiness-scheduling.md): implemented at runtime `251f4eb`, independently re-reviewed with zero remaining Standards/Spec findings, and locally qualified. Both frozen macOS/Linux quality suites pass 173 tests with 200 explicit integration skips each; 11 distinct real Linux component cases have passing latest outcomes and all final regression command exit codes are zero. [PR body](16-pr.md), [review](reviews/16-code-review.md), [qualification](evidence/16/qualification.json), [acceptance mapping](evidence/16/acceptance-mapping.json) and [operator guide](../../docs/toolchain/scheduling.md) record exact scope, commands, corrections and limits. Feature publication is the final step; do not merge or claim ticket 17 in this run. Integrated topology/workload/release qualification remains pending.

- 2026-11-09 — GitHub confirmed [PR #17](https://github.com/pedrodcp/mycelial-maf/pull/17) merged at `2590cd2`, integrating [16](issues/16-capacity-and-readiness-scheduling.md). Implemented [17 — Cancel and expire work with stopping evidence](issues/17-cancellation-and-expiry.md) from that baseline on `codex/17-cancellation-and-expiry`, using the user-authorised recommended seams. Runtime `fd233a5` passes both frozen full macOS/Linux quality suites (176 tests / 209 explicit integration skips each), matching builds and 15 distinct real Linux component cases with passing latest outcomes. Both independent review axes have zero remaining findings; all four final regression cohort exit codes are zero. [PR evidence](17-pr.md), [review](reviews/17-code-review.md), [qualification](evidence/17/qualification.json), [acceptance mapping](evidence/17/acceptance-mapping.json) and [operator guide](../../docs/toolchain/cancellation.md) retain exact commands, original failures, source phases and remaining gates. Feature publication is the final step; do not merge or claim 18 in this run. Executable delegation/propagation, push reports, distributed recovery, full topology/workload/soak and release qualification remain gated.

- 2026-11-09 — GitHub confirmed [PR #18](https://github.com/pedrodcp/mycelial-maf/pull/18) merged at `cc4e6ab`, integrating [17](issues/17-cancellation-and-expiry.md). Claimed [18 — Recover interrupted execution safely](issues/18-execution-reconciliation-and-checkpoints.md) from that baseline on `codex/18-execution-reconciliation`, using the user-authorised owner inspection and installed recovery/retry compatibility boundaries. Runtime `f6355bb` has zero remaining Standards/Spec findings; frozen native/Linux quality suites each pass 179 tests with 216 explicit skips, builds pass, and 15 distinct real Linux component cases have passing latest outcomes. [PR evidence](18-pr.md), [qualification](evidence/18/qualification.json), [review](reviews/18-code-review.md) and the ticket Answer retain exact commands, original failures, source phases and the unconfirmed admission-status observation. Component compatibility does not establish topology/workload/soak/release qualification. Stop at feature PR creation; do not merge or claim 19.


- 2026-11-10 — [PR #19](https://github.com/pedrodcp/mycelial-maf/pull/19)
  was confirmed merged at `8d80fb9`, integrating [18](issues/18-execution-reconciliation-and-checkpoints.md).
  Implemented [19 — Delegate accepted work under inherited constraints](issues/19-bounded-delegation.md)
  on `codex/19-bounded-delegation` at runtime `0d97739`, with final test/guide follow-up
  `9d66940`. Both independent review axes have zero remaining findings. Frozen full
  macOS/Linux quality suites each pass 184 tests with 224 explicit opt-in skips;
  30 distinct selected real Linux cases have passing latest outcomes.
  [PR evidence](19-pr.md), [review](reviews/19-code-review.md),
  [qualification](evidence/19/qualification.json),
  [acceptance mapping](evidence/19/acceptance-mapping.json) and
  [original observations](follow-ups/19-local-qualification-observations.md) retain
  exact commands, source phases, original failures and remaining gates. The eight-case
  delegation matrix passed before the final test-only asynchronous-observation change;
  final quality and selected regressions use the final source. This enables the
  installed accepted-task requester/owner-ingestion seam; generic worker/planner
  adapters, whole two-participant A48, full topology/workload/soak/release qualification
  remain gated. Stop at feature PR creation, without merging or claiming ticket 20.

- 2026-11-10 — GitHub confirmed [PR #20](https://github.com/pedrodcp/mycelial-maf/pull/20) merged at `0b6aea0`, integrating [19](issues/19-bounded-delegation.md). Implemented [20 — Run approved decision extensions safely](issues/20-bounded-decision-extensions.md) at runtime `a07e058`, with zero remaining independent Standards/Spec findings. Both full macOS/Linux quality suites pass 207 tests with 248 explicit integration skips each; all 56 selected real Linux component cases pass. Wheel hashes and all 117 installed source/resource hashes match on both hosts. [PR evidence](20-pr.md), [qualification](evidence/20/qualification.json), [acceptance mapping](evidence/20/acceptance-mapping.json), [review](reviews/20-code-review.md) and [observations](follow-ups/20-local-qualification-observations.md) retain exact commands, corrected initial findings and scope. This run creates the PR into `develop` and stops without merging. Ticket 21 remains unclaimed pending integration; whole M3 and deployment/workload/release qualification remain pending.

- 2026-11-10 — Claimed and implemented [21 — Plan structured goals through approved methods](issues/21-structured-goal-planning.md) from integrated ticket 20 (`cefbad9`). Runtime `e859556` has zero remaining Standards/Spec findings. Native/Linux full quality each passes 215 tests with 259 explicit integration skips; 11 new and 20 existing real Linux component cases have passing latest outcomes. Builds/wheel hashes match and 120 source/resource entries match both installed packages. Composite tests explicitly activate a ten-second owner planning window and ninety-second acceptance window on the small ARM64 VM; default two-second composite performance remains unqualified. [PR evidence](21-pr.md), [review](reviews/21-code-review.md), [qualification](evidence/21/qualification.json) and [acceptance mapping](evidence/21/acceptance-mapping.json) retain exact commands, source phases, original failures and remaining gates. Stop at feature PR creation; do not merge or claim 22.

- 2026-11-10 — GitHub confirmed ticket 21 / PR #22 integrated at `38a1e8f`. Implemented [22 — Reassess goals from durable events](issues/22-event-driven-reassessment.md) at runtime `4956386`, with final fixture `9117533` and zero residual independent Standards/Spec findings. Native/Linux full quality each passes 220 tests with 271 explicit opt-in skips; 49 distinct real Linux component cases pass, builds/wheel hashes and all 122 installed source/resource entries match. [PR evidence](22-pr.md), [qualification](evidence/22/qualification.json), [acceptance mapping](evidence/22/acceptance-mapping.json), [review](reviews/22-code-review.md) and [original observations](follow-ups/22-local-qualification-observations.md) retain exact commands, source phases, original failures and boundaries. Controller/relevance/evidence adapters remain explicitly installed compatibility code; root outcomes, standing renewal, production validation, full topology/Linux security/workloads/soak/release qualification remain pending. Stop at feature PR creation into `develop`, without merging or claiming ticket 23.


## Ticket 24 qualification and stopping point

[Standing goals and explicit renewal](issues/24-standing-goals-and-renewal.md)
implements owner-activated interval top-ups, durable cumulative accounting and
fresh-evidence gates for new standing work. **65 distinct real Linux component
cases have passing latest outcomes**, including 13 ticket-specific cases and 52
existing regressions. Native/Linux full quality each passes **225 tests / 310
explicit opt-in skips**; 127 installed source/resource entries and wheel hashes
match. Both independent review axes have zero residual findings. See the
[PR evidence](24-pr.md), [qualification](evidence/24/qualification.json),
[review](reviews/24-code-review.md) and
[original observations](follow-ups/24-local-qualification-observations.md).

Ticket 23's PR #24 and ticket 24's PR #25 are now merged. Ticket 25 proceeds
from `e3f04c1`; ticket 26 remains unstarted. No hosted Actions were dispatched.
Component verification does not complete supported topology, isolation, workload,
soak or release gates.


## Ticket 25 qualification and stopping point

[Observation provenance and freshness](issues/25-observation-provenance-and-freshness.md)
implements owner-private API/SDK/CLI metadata inspection and installed typed
observation ingestion/decision seams. Source-time freshness remains separate from
retention. Conflicting, unverified, stale or missing evidence blocks dependent
planning unless explicit approved source ordering or newer trusted correction
resolves it. A missing correction cannot resurrect superseded evidence.

**36 distinct real Linux component cases pass** (15 observation cases + 21 existing
policy/disclosure regressions). Native/Linux full quality each passes **227 tests /
325 explicit opt-in skips**. All 131 installed source/resource entries and wheel
hashes match. Both independent review axes have zero findings. See
[PR evidence](25-pr.md), [qualification](evidence/25/qualification.json),
[acceptance mapping](evidence/25/acceptance-mapping.json),
[review](reviews/25-code-review.md) and [observations](evidence/25/observations.md).

This run stops at feature PR creation into `develop`, without merging. Tickets 27
and 29 still require their listed dependencies to integrate; ticket 26 remains
unstarted. Production source adapters, streaming, validation, cleanup/backups,
supported topologies, Linux isolation, workloads, soak and release gates remain
separate. No hosted Actions were dispatched.


## Ticket 26 qualification and stopping point

[Bounded retained artifacts](issues/26-bounded-artifact-streaming.md) implements
private file staging, atomic quota/stream reservations, durable verified manifest
commit and installed owner CLI put/get. The existing exact-action disclosure
broker now streams file-backed content under current original-authority,
membership, policy/context, retention and per-chunk guards. No path, symlink,
media label or peer URL selects host resources.

The **42-case Linux matrix passes** at `e79bf5a`. Final correction `e1f6b7d`
separately passes the extended corruption regression and native/Linux full
quality (**229 passed / 341 explicit opt-in skips** each). All 135 installed
source/resource entries and wheel hashes match. Both independent review axes
finish with zero findings. Exact source/run bindings, original observations,
commands and A19/A72/A73/A80 contribution mapping are in
[PR evidence](26-pr.md), [qualification](evidence/26/qualification.json),
[acceptance mapping](evidence/26/acceptance-mapping.json),
[review](reviews/26-code-review.md) and [observations](evidence/26/observations.md).

PR #26 integrated ticket 25; this supersedes its historical stopping snapshot
above. This run stops at ticket 26 feature PR creation into `develop`, without
merging. Tickets 27/29 retain their integration dependencies. Production artifact
transport/input acknowledgement/derived-file adapters, physical storage and
scheduled cleanup, supported topologies, isolation, applications, workloads,
soak and release gates remain independent. No hosted Actions were dispatched.


## Ticket 27 qualification and stopping point

[Requester-controlled validation](issues/27-requester-controlled-validation.md)
pins the exact result, task, contract, criteria, validator and evidence identities
before dependent wiring. Schema conformance, provider completion, each rejection,
pass and unverified error remain separate. Bounded isolated decision execution
and current evidence/authority rechecks cannot create free external work, change
pinned criteria or reopen a terminal goal. Owner API/SDK/CLI inspect safe metadata.

**30 real Linux component cases pass**, including 18 validation cases, real
rootless launcher execution and 12 existing decision regressions. Native/Linux
full quality each passes **231 tests / 359 explicit opt-in skips**. All **140**
installed source/resource entries and wheel hashes match. Independent Standards
and Spec reviews finish with zero findings. Exact commands, configuration and
contributing A14/A37/A38/A74 mapping are in [PR evidence](27-pr.md),
[qualification](evidence/27/qualification.json),
[acceptance mapping](evidence/27/acceptance-mapping.json),
[review](reviews/27-code-review.md) and [observations](evidence/27/observations.md).

PR #27 integrated ticket 26, superseding its historical stopping snapshot above.
This run stops at ticket 27 feature PR creation against `develop`, without merging.
Production result/evidence adapters and dependency wiring, physical cleanup,
supported topologies, hostile isolation, applications, workloads, soak and release
qualification remain independent gates. No hosted Actions were dispatched.

- 2026-11-11 — [28 — Select collaborators using local performance evidence](issues/28-local-performance-selection.md): implemented through `d3d3b85`, zero remaining Standards/Spec findings. Native/Linux quality each 231 passed / 370 skipped; 11 performance and 2 requester cases pass. [Evidence](evidence/28/qualification.json); [PR record](28-pr.md).


## Ticket 30 component result

Authenticated control backups at runtime `4a59687` have zero residual Standards/Spec
findings. Native/Linux full quality each passes 238 tests with 491 opt-in skips;
183 installed source/resource hashes and final wheel hashes match. The broad
60-case cohort at `3131934` and final 11-case affected cohort at `4a59687` pass.
Known expiry cleanup remains effective across absent/unsynchronised current
configuration policy without granting content use or guessing original bounds.
See [PR evidence](30-pr.md), [qualification](evidence/30/qualification.json),
[acceptance mapping](evidence/30/acceptance-mapping.md) and
[final review](reviews/30-final-review.md). Whole A77/A82, restore, reference-host
RPO/RTO, topology, isolation, workload, soak and release gates remain separate.
No hosted Actions dispatched. Ticket 31 follows integration.

- 2026-11-12: Ticket 30 / PR #31 integrated at `21f93ad`; ticket 31 claimed on `codex/31-quarantine-restore`. Quarantine is the initial availability boundary; missing independent current evidence cannot enable fresh work.


## Ticket31 conservative component result

Historical 2026-11-17 closeout snapshot: PR #33 subsequently merged. The original
validation failures and conservative scope below remain historical evidence;
the merge does not establish that every broader regression passed.

[Draft PR33](https://github.com/pedrodcp/mycelial-maf/pull/33) targets develop and remains unmerged. All9 conservative restore modules pass14/14; native239pass/616explicit skips and format/lint/strict types/imports/frozen lock/contracts pass. Actual disk loss measures control RPO2.987445s/read-only RTO13.594212s against separate3600s gates.

The full130distinct-case initial Linux run records118passed/10failed/3errors/0skipped; separate unchanged-image serial diagnostics record6passed/6failed/0errors/0skipped. Failures and pytest call/teardown phase overlaps are retained; no cause, whole-suite green or merge-readiness is inferred. [Qualification](evidence/31/qualification.json), [index](evidence/31/INDEX.md) and [review](reviews/31-conservative-closeout.md) record commands/configuration/durations/skips and sampling limits. No evidence deleted.

All eight scopes remain uncovered with fresh work denied. Complete producers41–48, qualified baseline/epochs/latest/live closure49 and positive fresh work50 remain deferred. No whole A55/A77/A82 or later gate passed. Stop at this draft; do not merge or implement another ticket.

## Ticket 41 finite component result

[Ticket 41](issues/41-recovery-deletion-capture.md) completes the user-approved D1–D16 matrix on PR #43.
The original disclosure regression passes after exact-claim preflight correction.
All 20 remaining SQL cleanup kinds have captured removal and installed owner/source-loss evidence.
Native quality passes 524 tests with 787 explicit opt-in skips.
Linux quality passes its full default suite. Exact counts remain in the evidence.
Both independent reviews report zero remaining findings.
[Final evidence](evidence/41/record-removal.md), [execution record](41-execution.md), and [review](reviews/41-code-review.md) retain exact commands and limitations.
PR #43 integrates ticket 41 at `6e67946`. Other recovery producers, qualified
reconciliation, and restored work retain their own tickets.

## Ticket 42 revocation capture

[Ticket 42](issues/42-recovery-revocation-capture.md) captures agent-side
membership observations, conflict floors, local outages, and exact policy and
limits revisions. Signed publication gates fresh authority. Required denials
stay effective when custody is unavailable. The operator path keeps its
existing prior-intent requirement.

[Transition matrix](42-revocation-matrix.md) and [validation](42-validation.md)
record the checked component boundaries. Five Linux cases and 524 native
tests pass. Ticket 49 owns epoch and live
reconciliation. Ticket 50 owns fresh work after restore.

PR #44 merges ticket 42 at `7fb1582`.

## Ticket 43 fencing capture

[Ticket 43](issues/43-recovery-fencing-capture.md) follows ticket 42 in the
recovery producer sequence. [PR #45](https://github.com/pedrodcp/mycelial-maf/pull/45)
targets `develop`. The [fencing contract](43-fencing-matrix.md) defines the
coordinator and operator transitions. The [validation record](43-validation.md)
maps them to the installed checks and preserves the diagnostic runs.
Native quality passes 524 tests with 798 explicit opt-in skips.
All 20 selected Linux cases pass. Both independent reviews report zero findings.
Ticket 49 owns epoch linkage. Ticket 50 owns fresh work after restore.

## Ticket 44 accounting capture

[Ticket 44](issues/44-recovery-accounting-capture.md) starts from `9cc7867`
after ticket 43 merges in PR #45. Ticket 31 supplies the merged prerequisite.
[PR #46](https://github.com/pedrodcp/mycelial-maf/pull/46) targets `develop`.

The [accounting matrix](44-accounting-matrix.md) maps the owning transitions.
The [validation record](44-validation.md) records the runs and exact sources.
[Independent reviews](reviews/44-code-review.md) verify stable quota owners
and staged cleanup accounting. Bound TLS enrollment retries reuse the original
intents with fresh DPoP. Mandatory deletion continues during custody outage.
Native quality passes 525 tests with 819 opt-in skips. All 16 selected serial
Linux cases pass across the final test commits. Both reviews pass the source
and corrected fixtures.
Restored authority stays quarantined.

## Ticket 45 action capture

[Ticket 45](issues/45-recovery-action-capture.md) starts from `5b6e2b7` after
PR #46 merges. Its ticket 31 prerequisite is integrated in PR #33.
[PR #47](https://github.com/pedrodcp/mycelial-maf/pull/47) targets `develop`.

The [action matrix](45-action-matrix.md) lists the owners and proof gates.
Twenty selected serial Linux cases pass across pinned runs. Eight use the
final package. They cover the named action matrix checks. Pending proof blocks
fresh effects. Policy and original consent can restrict use during outage.
Native quality passes with 525 tests and 832 opt-in skips at `87266fd`.
The [validation record](45-validation.md) records exact settings and retries.
[Standards and Spec](reviews/45-code-review.md) both pass `87266fd`.
Restore enforces quarantine.

## Ticket 46 child capture

[Ticket 46](issues/46-recovery-child-capture.md) starts from `5b6e2b7` after
ticket 44 merges in PR #46. Ticket 31 supplies the merged prerequisite.
The work is on branch `claude/zealous-sagan-n725e8` in
[PR #48](https://github.com/pedrodcp/mycelial-maf/pull/48).

The [child matrix](46-child-matrix.md) maps the owning transitions R1–R4,
N1–N5 and S1–S5. The [validation record](46-validation.md) records the runs and
exact sources. The [independent review](reviews/46-code-review.md) records
findings F1–F10. Fixes for F1–F9 are in `ce8419c` and `dfe0dc3`. F10 moves to
[ticket 60](issues/60-bound-child-confirmation-lock-work.md). The
[Standards/Spec review](reviews/46-standards-spec-review.md) records S-1–S-7.
Mandatory restrictions commit with a gap during custody outage and stay denied.
Provider-decision subjects bind the (requester, request) pair.
Restored work stays quarantined.
S-1–S-7 are resolved. Every matrix row passes through the installed service and
SDK on `6aed599`, and the native checks pass with no deselect.
`733bfd5` merges ticket 45. The child schema becomes `0079_child_changes`
(`control-v79`). N1 is `child`-only, and ticket 45's action capsule alone records
the approval consumption. The post-merge results are in the validation record.
