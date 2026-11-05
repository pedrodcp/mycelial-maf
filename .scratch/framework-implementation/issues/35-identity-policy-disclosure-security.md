# 35: Verify identity, policy, and disclosure security

Type: task
Status: ready-for-agent
Blocked by: 34
Milestone: M6
Execution: Not started.
Updated: 2026-11-05

**What to build:** Release evidence shows the integrated identity, owner-policy and original-authority disclosure boundaries reject the specified adversarial cases without forbidden effects.

## Acceptance criteria

- [ ] Run real-issuer/TLS token, DPoP assertion/proof, replay races, downgrade, wrong-role/resource/body and key-refresh/rotation cases across processes/restart.
- [ ] Exercise actual browser MFA/PKCE and separately scoped automation; reject password-only assurance, agent/network-admin owner access and forged role claims.
- [ ] Inject policy activation/revocation/expiry versus approval consumption and queued I/O races, stale worker sessions and failed custom checks; assert no fresh unauthorised dispatch.
- [ ] Test wrong/multiple origins, changed content/purpose/recipient/claimant, reused transfer permission and unavailable/revoked authority, including active-stream cutoff.
- [ ] Record deterministic cases, actual effect-ledger outcomes and safe-error/secret-leak checks; unresolved failures block the security gate instead of being waived by unit/spec checks.
- [ ] Verify the applicable behaviour through public API/SDK/CLI surfaces or the explicitly scoped compatibility harness, including meaningful denial, race/fault and restart cases for the boundaries introduced here.
- [ ] Run applicable formatting, lint, static type, contract and behavioural checks; record exact commands/configuration/results and map tests to the acceptance IDs without claiming later gates have passed.

## Verification scope

Acceptance IDs: A02, A08, A09, A12, A17, A18, A24, A30, A53, A58, A59, A60, A61, A62, A63, A64, A65, A66, A73, A81. This ticket contributes its stated slice of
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
