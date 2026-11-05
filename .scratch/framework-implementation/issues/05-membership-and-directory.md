# 05: Enroll agents and discover exact capabilities

Type: task
Status: ready-for-agent
Blocked by: 04
Milestone: M1
Execution: Not started.
Updated: 2026-11-05

**What to build:** An agent requests network admission, an authorised administrator approves it, and approved participants publish and discover exact capability contracts.

## Acceptance criteria

- [ ] Enrollment cannot assign owner, identity or administrator authority; membership is revisioned and restricted to one network per participating agent with one current administrator.
- [ ] Requested/unapproved members have only the documented enrollment/status visibility; ordinary agents cannot inspect the administrator review queue or foreign owner data.
- [ ] Validate and canonically identify capability definitions using their exact name/version/digest and bounded local-only schemas; reject malformed or conflicting publications.
- [ ] Directory filters/cursors/pages are bounded and exact contract bodies are fetched separately; endpoint changes preserve stable agent identity and never substitute another contract.
- [ ] Verify the applicable behaviour through public API/SDK/CLI surfaces or the explicitly scoped compatibility harness, including meaningful denial, race/fault and restart cases for the boundaries introduced here.
- [ ] Run applicable formatting, lint, static type, contract and behavioural checks; record exact commands/configuration/results and map tests to the acceptance IDs without claiming later gates have passed.

## Verification scope

Acceptance IDs: A01, A02, A17, A24, A40, A80. This ticket contributes its stated slice of
these checks; cross-cutting acceptance remains pending until all required
slices and integrated qualification pass. The approved specification and
versioned profiles supply exact schemas, limits, invariants and test cases.

## Design basis

- Source milestone: [M1: Persistence and identity](../../framework/issues/02-persistence-and-identity.md).
- [Approved v0.1 specification](../../framework/spec.md).
- [Implementation and operations](../../framework/implementation-and-operations.md).
- [Workload and release gates](../../framework/workload-and-release.md).
- [Requirement/acceptance/test-family mapping](../../framework/traceability.json).
- [Versioned contracts and completed Q1–Q7 designs](../../../docs/contracts/v1/README.md).

## Comments

- 2026-11-05: User approved the 40-ticket breakdown and blocking edges. Published as specified work; implementation has not started.
