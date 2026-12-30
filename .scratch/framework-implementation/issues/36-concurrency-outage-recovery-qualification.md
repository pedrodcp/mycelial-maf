# 36: Verify concurrency, outages, and recovery

Type: task
Status: done
Blocked by: 34
Milestone: M6
Updated: 2026-12-30

**What to build:** Release evidence demonstrates durable accounting and honest execution outcomes through the required integrated concurrency races and injected faults.

## Acceptance criteria

- [x] Run seeded DB/notification/runtime/supervisor faults around inbox/outbox, acceptance, allocation, approval, action and result commits; no acknowledged work is lost or unsafe effect repeated.
- [x] Race final-unit allocations, renewals/manual increases, queue admission/start/pause/cancel and duplicate/stale coordinator claims; retain cumulative usage and uncertain reservations.
- [x] Exercise acceptance/withdrawal and all deadline boundaries, goal outcomes versus still-running children, checkpoint continuation and unknown external responses with the isolated side-effect ledger.
- [x] Exhaust per-principal/global storage/queues and physical-disk thresholds while verifying reserved control operations and preventing quota borrowing or safety-record eviction.
- [x] Run shared-dependency upgrade/revocation, failed migrations, tampered/stale restore and missing payload/ledger/deletion-evidence drills; report exact outcomes and measured recovery gates.
- [x] Verify the applicable behaviour through public API/SDK/CLI surfaces or the explicitly scoped compatibility harness, including meaningful denial, race/fault and restart cases for the boundaries introduced here.
- [x] Run applicable formatting, lint, static type, contract and behavioural checks; record exact commands/configuration/results and map tests to the acceptance IDs without claiming later gates have passed.

## Verification scope

Acceptance IDs: A04, A06, A07, A13, A21, A22, A28, A29, A31, A33, A34, A35, A36, A42, A43, A44, A46, A47, A48, A50, A51, A54, A55, A56, A57, A67, A68, A69, A70, A77, A78, A82. This ticket contributes its stated slice of
these checks; cross-cutting acceptance remains pending until all required
slices and integrated qualification pass. The approved specification and
versioned profiles supply exact schemas, limits, invariants and test cases.

## Design basis

- Source milestone: [M6: API/CLI examples and qualification](../../framework/issues/07-qualification-and-private-preview.md).
- [Approved v0.1 specification](../../framework/spec.md).
- [Implementation and operations](../../framework/implementation-and-operations.md).
- [Workload and release gates](../../framework/workload-and-release.md).
- [Requirement/acceptance/test-family mapping](../../framework/traceability.json).
- [Versioned contracts and completed Q1–Q7 designs](../../../docs/contracts/v1/README.md).

## Answer

PR: [#147](https://github.com/pedrodcp/mycelial-maf/pull/147)

New seeded tests break database commits and outside answers while real agents work, and stop the
services and the database server. No accepted work was lost and no effect was repeated. The full
run of all real tests found one product fault: a planned stop or a restore refused when a sign-in
proof ended between two steps. It is repaired. Commands, platform, results, limits, recovery times
and the map to the acceptance IDs are in [36-validation.md](../36-validation.md).

## Comments

- 2026-11-05: User approved the 40-ticket breakdown and blocking edges. Published as specified work; implementation has not started.
- 2026-12-30: Claimed. Work starts with a list of the proven and the missing cases.
