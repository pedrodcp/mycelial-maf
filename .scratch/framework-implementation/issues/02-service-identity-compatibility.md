# 02: Prove service identity compatibility

Type: task
Status: ready-for-agent
Blocked by: 01
Milestone: M0
Execution: Claimed on `codex/02-service-identity-compatibility`.
Updated: 2026-11-06

**What to build:** A reproducible real-Keycloak compatibility harness obtains and verifies the selected service-token profile before application services depend on it.

## Acceptance criteria

- [ ] Use exact registered clients, typed asymmetric keys, algorithm allowlists and fresh private-key assertions with the selected maximum validity and unique assertion IDs.
- [ ] Demonstrate DPoP method/URI/nonce/token-hash/key binding with a real issuer; reject bearer downgrade, ID-token substitution and wrong issuer/audience/purpose/client/resource bindings.
- [ ] Persist proof replay consumption atomically across verifier processes and restart; replay-store loss denies protected requests, while business retries use fresh proofs without changing business identity.
- [ ] Exercise bounded trusted-key refresh and rotation; record the exact issuer/client configuration, lock and integration results without storing raw credentials or proofs in fixtures/logs.
- [ ] Verify the applicable behaviour through public API/SDK/CLI surfaces or the explicitly scoped compatibility harness, including meaningful denial, race/fault and restart cases for the boundaries introduced here.
- [ ] Run applicable formatting, lint, static type, contract and behavioural checks; record exact commands/configuration/results and map tests to the acceptance IDs without claiming later gates have passed.

## Verification scope

Acceptance IDs: A58, A59, A63, A81. This ticket contributes its stated slice of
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
- 2026-11-05: Claimed after PR #2 merged into `develop` at `9ae97c1`. Implement and qualify the service identity compatibility boundary before dependent services. Subsequent PRs remain open for user approval.
- 2026-11-06: User requested continuation of ticket 02 and approved completing the strict assertion provider after the stock Keycloak 26.8.1 integration accepted a 301-second assertion (maximum selected validity: 30 seconds). The provider adds denial-only profile checks before Keycloak's maintained signature/client/replay validation. User selected `9ae97c1` as the final review base. Continue the previously approved service-verifier/replay test boundaries; PR #3 remains open for user approval.
