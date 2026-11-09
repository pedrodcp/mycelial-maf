# 18: Recover interrupted execution safely

Type: task
Status: ready-for-agent
Blocked by: 17
Milestone: M3
Execution: Claimed; implementation in progress.
Updated: 2026-11-09

**What to build:** After restart or lost responses, an owner can inspect reconciled work and resume only when checkpoint compatibility, stopping evidence and current authority permit it.

## Acceptance criteria

- [ ] Reconcile original worker/action/operation identities and supervisor evidence before any continuation; missing records or lost contact do not prove non-execution.
- [ ] Validate checkpoint schema, handler/contract compatibility, source integrity, required retained inputs and old-worker stopped/yielded evidence.
- [ ] Checkpoint continuation preserves applicable job-generation fencing, deadlines, usage and current permissions; a repeated execution attempt requires a new request/unit.
- [ ] Use declared retry safety and owner policy independently, preserving operation-level provider/attempt counters across restarts and provider changes.
- [ ] Inject faults around intent/dispatch/result commits and external ledger responses; unsafe unresolved effects remain blocked and storage/authority loss cannot cause blind replay.
- [ ] Verify the applicable behaviour through public API/SDK/CLI surfaces or the explicitly scoped compatibility harness, including meaningful denial, race/fault and restart cases for the boundaries introduced here.
- [ ] Run applicable formatting, lint, static type, contract and behavioural checks; record exact commands/configuration/results and map tests to the acceptance IDs without claiming later gates have passed.

## Verification scope

Acceptance IDs: A04, A06, A13, A55, A67. This ticket contributes its stated slice of
these checks; cross-cutting acceptance remains pending until all required
slices and integrated qualification pass. The approved specification and
versioned profiles supply exact schemas, limits, invariants and test cases.

## Design basis

- Source milestone: [M3: Isolated execution](../../framework/issues/04-isolated-execution.md).
- [Approved v0.1 specification](../../framework/spec.md).
- [Implementation and operations](../../framework/implementation-and-operations.md).
- [Workload and release gates](../../framework/workload-and-release.md).
- [Requirement/acceptance/test-family mapping](../../framework/traceability.json).
- [Versioned contracts and completed Q1–Q7 designs](../../../docs/contracts/v1/README.md).

## Comments

- 2026-11-05: User approved the 40-ticket breakdown and blocking edges. Published as specified work; implementation has not started.

- 2026-11-09: Claimed from integrated ticket 17 (`cc4e6ab`, PR #18). User authorised recommended boundaries: owner reads through API/SDK/CLI and installed trusted recovery/checkpoint/retry compatibility seams; no peer-supplied recovery authority. Review base `cc4e6ab`. Stop at PR creation.
