# 39: Complete the two-hour soak

Type: task
Status: ready-for-agent
Blocked by: 38, 62
Milestone: M6
Updated: 2026-11-23

**What to build:** An operator can demonstrate two hours of nominal operation on the qualified configuration without unbounded retained state, quota violations or excessive steady-state memory growth.

## Acceptance criteria

- [ ] Run the additional two-hour nominal workload on the recorded configuration that passed the three measured runs; preserve explicit goal replacement/renewal and normal admission limits.
- [ ] Measure steady-state RSS after warm-up, bounded cache effects, retained active objects, queues, storage quotas and resource/latency/error behaviour throughout the run.
- [ ] Meet the specified soak and nominal gates, including no greater-than-10-percent steady-state RSS growth, no quota violation and no unbounded retained active objects.
- [ ] Retain complete time series, manifests, errors/timeouts/blockers and pass/fail evidence; relevant configuration changes require repeating affected workload gates.
- [ ] Verify the applicable behaviour through public API/SDK/CLI surfaces or the explicitly scoped compatibility harness, including meaningful denial, race/fault and restart cases for the boundaries introduced here.
- [ ] Run applicable formatting, lint, static type, contract and behavioural checks; record exact commands/configuration/results and map tests to the acceptance IDs without claiming later gates have passed.

## Verification scope

Acceptance IDs: A84. This ticket contributes its stated slice of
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

## Comments

- 2026-11-05: User approved the 40-ticket breakdown and blocking edges. Published as specified work; implementation has not started.

- 2026-11-06: Pending reference hardware; user confirmed unavailable 2026-11-06. This records scope only; approved blocking edges and acceptance gates remain unchanged.

- 2026-11-23: Cannot pass until [issue 62](62-capture-relay-storage-reclaim.md) (relay storage reclaim, or a per-publisher relay bound) is resolved; see its "Blocks" note and ticket 48 matrix decision 43. Status and `Blocked by` unchanged.
- 2026-11-23: Blocked by [62](62-capture-relay-storage-reclaim.md) at its triage: permanent relay storage and the missing per-publisher bound would fail this ticket.
