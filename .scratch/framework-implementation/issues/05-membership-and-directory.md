# 05: Enroll agents and discover exact capabilities

Type: task
Status: ready-for-agent
Blocked by: 04
Milestone: M1
Execution: Claimed; implementation in progress.
Updated: 2026-11-06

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

- 2026-11-06: Claimed on `codex/05-membership-and-directory` from `develop` at `5ead0107e8a6845bd90f049b7573474fe3aaf711`. User approved public HTTP/SDK/CLI and real PostgreSQL/Keycloak service test seams and this final review base. Worker execution and live revocation remain in later tickets.

- 2026-11-06: User approved aligning membership command reasonCode with the record maximum (256 characters), and membership creation at revision 1 with absent expected revision 0. Contracts and the generic revision rule now explicitly agree.

- 2026-11-06: First vertical slices implement bounded immutable capability definitions, real network authentication/ingress, requested enrollment, administrator admission transactions, status visibility and query-bound directory paging. A saturation regression reproduced control starvation (429) from eight stalled public lookups; separate bounded ordinary/control execution and authentication pools now preserve the control lane. Targeted directory/service/identity tests: 56 passed; Ruff, strict mypy (62 files) and all contract verifiers pass. Real Linux network qualification remains pending; endpoint publication and the CLI are still in progress.
