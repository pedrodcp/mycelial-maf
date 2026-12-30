# 35: Verify identity, policy, and disclosure security

Type: task
Status: done
Blocked by: 34
Milestone: M6
Updated: 2026-12-30

**What to build:** Release evidence shows the integrated identity, owner-policy and original-authority disclosure boundaries reject the specified adversarial cases without forbidden effects.

## Acceptance criteria

- [x] Run real-issuer/TLS token, DPoP assertion/proof, replay races, downgrade, wrong-role/resource/body and key-refresh/rotation cases across processes/restart.
- [x] Exercise actual browser MFA/PKCE and separately scoped automation; reject password-only assurance, agent/network-admin owner access and forged role claims.
- [x] Inject policy activation/revocation/expiry versus approval consumption and queued I/O races, stale worker sessions and failed custom checks; assert no fresh unauthorised dispatch.
- [x] Test wrong/multiple origins, changed content/purpose/recipient/claimant, reused transfer permission and unavailable/revoked authority, including active-stream cutoff.
- [x] Record deterministic cases, actual effect-ledger outcomes and safe-error/secret-leak checks; unresolved failures block the security gate instead of being waived by unit/spec checks.
- [x] Verify the applicable behaviour through public API/SDK/CLI surfaces or the explicitly scoped compatibility harness, including meaningful denial, race/fault and restart cases for the boundaries introduced here.
- [x] Run applicable formatting, lint, static type, contract and behavioural checks; record exact commands/configuration/results and map tests to the acceptance IDs without claiming later gates have passed.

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

## Answer

PR: [#140](https://github.com/pedrodcp/mycelial-maf/pull/140)

Most cases of this ticket had real-service tests already. The new tests add two missing parts:
38 changed sign-ins against the verifier and a real service, and a search of all tables and
service logs for secrets and private content. All attacks were refused and no secret was found.
Commands, platform, results, limits and the map to the acceptance IDs are in
[35-validation.md](../35-validation.md).

## Comments

- 2026-11-05: User approved the 40-ticket breakdown and blocking edges. Published as specified work; implementation has not started.
