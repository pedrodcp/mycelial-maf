# 08: Activate and enforce owner policies

Type: task
Status: ready-for-agent
Blocked by: 07
Milestone: M2
Execution: Not started.
Updated: 2026-11-05

**What to build:** An owner can review and explicitly activate immutable policy/limits definitions that determine permitted runtime actions outside planner reasoning.

## Acceptance criteria

- [ ] Strictly parse and normalise TOML, reject unknown/duplicate/coerced or executable constructs, and use semantic digests unaffected by cosmetic formatting.
- [ ] Registering a definition does not activate it; exact policies, limits, methods and handler identities require owner-authorised activation/revocation with command/revision controls.
- [ ] Missing permissions/facts and failed required checks deny; deny dominates approval/allow and require-approval dominates allow; no grant bypasses mandatory identity or membership checks.
- [ ] Enforce the approved default limits and tighter inherited constraints; changed policy invalidates unconsumed authority without resetting usage/deadlines or erasing committed reservations.
- [ ] Unimplemented or unavailable optional decision checks fail closed; executable custom checks are enabled only through the later approved decision-worker boundary.
- [ ] Verify the applicable behaviour through public API/SDK/CLI surfaces or the explicitly scoped compatibility harness, including meaningful denial, race/fault and restart cases for the boundaries introduced here.
- [ ] Run applicable formatting, lint, static type, contract and behavioural checks; record exact commands/configuration/results and map tests to the acceptance IDs without claiming later gates have passed.

## Verification scope

Acceptance IDs: A18, A30, A64, A65, A67, A70, A80. This ticket contributes its stated slice of
these checks; cross-cutting acceptance remains pending until all required
slices and integrated qualification pass. The approved specification and
versioned profiles supply exact schemas, limits, invariants and test cases.

## Design basis

- Source milestone: [M2: Collaboration and approvals](../../framework/issues/03-collaboration-and-approvals.md).
- [Approved v0.1 specification](../../framework/spec.md).
- [Implementation and operations](../../framework/implementation-and-operations.md).
- [Workload and release gates](../../framework/workload-and-release.md).
- [Requirement/acceptance/test-family mapping](../../framework/traceability.json).
- [Versioned contracts and completed Q1–Q7 designs](../../../docs/contracts/v1/README.md).

## Comments

- 2026-11-05: User approved the 40-ticket breakdown and blocking edges. Published as specified work; implementation has not started.
