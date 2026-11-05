# 01: Lock the build and verification toolchain

Type: task
Status: ready-for-agent
Blocked by: None (can start immediately)
Milestone: M0
Execution: Not started.
Updated: 2026-11-05

**What to build:** A developer can install the selected framework stack reproducibly and run the contract and quality checks from a clean environment.

## Acceptance criteria

- [ ] Resolve one available, compatible, hash-locked build/test/runtime dependency set within the selected qualification lines; record the Python patch, tools, native dependencies and pinned image digests.
- [ ] Frozen installation and the offline contract/OpenAPI verifiers succeed in a clean environment; Ruff formatting/lint, strict mypy and pytest have executable project commands and CI coverage.
- [ ] Review advisory reachability and dependency/license inventory; prohibit legacy JOSE imports statically and at runtime without claiming the real identity integration has passed.
- [ ] Unavailable artifacts, incompatible selected lines or a required security downgrade produce an explicit blocker rather than a silent replacement; CI has minimal permissions and SHA-pinned external actions.
- [ ] Verify the applicable behaviour through public API/SDK/CLI surfaces or the explicitly scoped compatibility harness, including meaningful denial, race/fault and restart cases for the boundaries introduced here.
- [ ] Run applicable formatting, lint, static type, contract and behavioural checks; record exact commands/configuration/results and map tests to the acceptance IDs without claiming later gates have passed.

## Verification scope

Acceptance IDs: A81, A85. This ticket contributes its stated slice of
these checks; cross-cutting acceptance remains pending until all required
slices and integrated qualification pass. The approved specification and
versioned profiles supply exact schemas, limits, invariants and test cases.

## Design basis

- Source milestone: [M0: Build/toolchain and contracts](../../framework/issues/01-toolchain-and-contracts.md).
- [Approved v0.1 specification](../../framework/spec.md).
- [Implementation and operations](../../framework/implementation-and-operations.md).
- [Workload and release gates](../../framework/workload-and-release.md).
- [Requirement/acceptance/test-family mapping](../../framework/traceability.json).
- [Versioned contracts and completed Q1–Q7 designs](../../../docs/contracts/v1/README.md).

## Comments

- 2026-11-05: User approved the 40-ticket breakdown and blocking edges. Published as specified work; implementation has not started.
