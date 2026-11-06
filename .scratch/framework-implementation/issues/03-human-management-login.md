# 03: Prove human management login

Type: task
Status: ready-for-agent
Blocked by: 01
Milestone: M0
Execution: Claimed; implementation in progress.
Updated: 2026-11-06

**What to build:** An owner or network administrator can authenticate through the selected browser flow, while unattended automation receives separately scoped authority.

## Acceptance criteria

- [ ] Demonstrate real authorization-code login with PKCE S256, enforced two-factor browser authentication and the required access-token assurance mapping, including SSO/refresh behaviour.
- [ ] Reject password-only or downgraded assurance, ID-token substitution, wrong audiences and agent identities attempting human management operations.
- [ ] Store refresh material and bound keys only in approved OS-native credential storage; otherwise require an explicit ephemeral session and reject plaintext/file fallback backends.
- [ ] Login/logout and separately registered limited-scope automation are reproducible, avoid password collection and secret logging, and retain distinct network/owner principal mappings.
- [ ] Verify the applicable behaviour through public API/SDK/CLI surfaces or the explicitly scoped compatibility harness, including meaningful denial, race/fault and restart cases for the boundaries introduced here.
- [ ] Run applicable formatting, lint, static type, contract and behavioural checks; record exact commands/configuration/results and map tests to the acceptance IDs without claiming later gates have passed.

## Verification scope

Acceptance IDs: A17, A60, A81. This ticket contributes its stated slice of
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
- 2026-11-06: Claimed on `codex/03-human-management-login`, based on `develop` at `898ad980b1248c5da38b8a9faf9f515495c9a13e`. User approved public login/session SDK/CLI seams and the real Keycloak browser-flow compatibility harness; this develop commit is also the agreed final review base. Application authorisation and membership remain in later tickets.
