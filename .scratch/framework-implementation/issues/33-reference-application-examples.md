# 33: Ship both reference applications through public interfaces

Type: task
Status: ready-for-agent
Blocked by: 28, 31
Milestone: M6
Execution: Not started.
Updated: 2026-11-05

**What to build:** Developers can run the exact CSV-profiling and byte-checksum reference capabilities through the same general-purpose SDK/CLI collaboration flow.

## Acceptance criteria

- [ ] Install the exact reference contracts/handlers with bounded artifact inputs and independent expected-output validators; keep CSV parsing and byte-checksum application behaviour outside the framework core.
- [ ] Implement all specified CSV encoding/header/row/decimal/rounding and size rules, and checksum fixtures including empty content, using the approved immutable fixture identities.
- [ ] Demonstrate three agents/two owners discovering, declining/falling back, obtaining required approval, disclosing after acceptance, executing and retrieving/validating results.
- [ ] Show a finite goal with independent capability steps and both pinned validators, plus a standing goal responding to events/periodic checks without implicit budget resets.
- [ ] CLI/SDK examples expose blocked, unverified and uncertain outcomes and safe command/wait behaviour; incident/inventory probes remain synthetic with no production actions.
- [ ] Verify the applicable behaviour through public API/SDK/CLI surfaces or the explicitly scoped compatibility harness, including meaningful denial, race/fault and restart cases for the boundaries introduced here.
- [ ] Run applicable formatting, lint, static type, contract and behavioural checks; record exact commands/configuration/results and map tests to the acceptance IDs without claiming later gates have passed.

## Verification scope

Acceptance IDs: A01, A03, A08, A09, A10, A14, A16, A83. This ticket contributes its stated slice of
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
