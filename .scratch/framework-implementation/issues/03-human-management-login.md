# 03: Prove human management login

Type: task
Status: ready-for-agent
Blocked by: 01
Milestone: M0
Execution: Complete; PR #4 merged into develop.
Updated: 2026-11-06

**What to build:** An owner or network administrator can authenticate through the selected browser flow, while unattended automation receives separately scoped authority.

## Acceptance criteria

- [x] Demonstrate real authorization-code login with PKCE S256, enforced two-factor browser authentication and the required access-token assurance mapping, including SSO/refresh behaviour.
- [x] Reject password-only or downgraded assurance, ID-token substitution, wrong audiences and agent identities attempting human management operations.
- [x] Store refresh material and bound keys only in approved OS-native credential storage; otherwise require an explicit ephemeral session and reject plaintext/file fallback backends.
- [x] Login/logout and separately registered limited-scope automation are reproducible, avoid password collection and secret logging, and retain distinct network/owner principal mappings.
- [x] Verify the applicable behaviour through public API/SDK/CLI surfaces or the explicitly scoped compatibility harness, including meaningful denial, race/fault and restart cases for the boundaries introduced here.
- [x] Run applicable formatting, lint, static type, contract and behavioural checks; record exact commands/configuration/results and map tests to the acceptance IDs without claiming later gates have passed.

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

- 2026-11-06: User explicitly authorised pushes to `pedrodcp/mycelial-maf` and creation of draft PR #4. Implemented the approved public boundaries. Independent Standards/Spec reviews resolved Unicode-state validation and session-serialization findings; native storage outages and refresh/logout race cases added. Pinned issuer source identified required subject/authentication-time mappers after removing default scopes. OIDC Core 12.2 refresh continuity is now tested explicitly.
- 2026-11-06: At `a4d024a`, real Linux qualification passes 31/31 with no skips. Full local checks pass 96 tests, with 31 Linux-only cases explicitly skipped. Both final review axes report no remaining actionable findings. PR #4 targets `develop`; no merge or deployment performed.

## Answer

Implemented human management authentication through `HumanLogin` and
`mycelial auth login/refresh/logout`. The [human login guide](../../../docs/toolchain/human-login.md)
records exact public profile fields, pinned native client/MFA/claim configuration,
CLI/SDK usage, native storage, concurrency/recovery behavior, reproduction and
acceptance-slice mapping. The [independent review](../reviews/03-code-review.md)
records findings, fixes and final review outcomes.

At code commit `a4d024a`, the [real Linux qualification](https://github.com/pedrodcp/mycelial-maf/actions/runs/42195066351)
passes **31 tests, 0 failures, 0 errors, 0 skips** (239.144s test time).
Its 8 new human-management cases exercise real HTML forms, PKCE S256,
password plus TOTP HMAC-SHA256, required achieved MFA claims, SSO before logout,
refresh continuity and logout requiring fresh authentication; password-only and
lower-ACR denials; missing/plain PKCE; actual ID-token substitution; human/agent/
limited automation separation at the receiver; and protected Secret Service
resumption with concurrent refresh in restarted interpreters and refusal after
logout. The 23 existing real service identity/replay cases also pass.

Reference runtime remains locked Keycloak 26.8.1/PostgreSQL 17.11 and
Temurin 21.0.13+9 for the unchanged strict assertion provider. The public manifest
retains provider SHA-256 `81fb7d085bf2475a9dcac29c85901b789b5921bafbf951cd15b489a26e2b4db3`.
The native test session uses Ubuntu `gnome-keyring 46.1-2ubuntu0.2` and
`dbus-x11 1.14.10-4ubuntu4.1`, recorded in the safe evidence artifact. The
harness generates disposable credentials; no raw password, token, private key,
cookie or keyring database is uploaded.

Final local commands: frozen noneditable reinstall with
`UV_CACHE_DIR=.runtime/uv-cache .venv/bin/uv sync --frozen --all-groups --no-editable --no-build-isolation --reinstall-package mycelial-maf --offline`,
then `UV_CACHE_DIR=.runtime/uv-cache .venv/bin/python tools/check.py` and
`UV_CACHE_DIR=.runtime/uv-cache .venv/bin/uv build --no-build-isolation --offline`.
Ruff formatting/lint, strict mypy (32 source files), import guard,
contract/OpenAPI/specification checks and wheel/source builds pass. Full pytest:
**96 passed, 31 explicitly skipped** locally; the new login file contributes
30 passing tests. The full run uses loopback access for the listener/TLS tests.
Distribution-content inspection excludes private runtime/cache/credential paths;
new documentation relative links and `git diff --check` pass.
[Linux/macOS quality CI](https://github.com/pedrodcp/mycelial-maf/actions/runs/42195066343)
also passes, including build/audit/inventory checks. Independent final Standards
and Spec reviews have zero remaining actionable findings.

This completes ticket 03's slice of A17/A60/A81, not the whole cross-cutting
acceptance or release gates. The real browser harness submits forms/cookies
without HTML rendering or JavaScript execution; live native-store integration
is qualified on Linux Secret Service, with the Keychain adapter fault-tested
at its OS boundary. Actual owner/network deployment, application role registries,
live revocation/membership, production isolation and release qualification remain
in their owning tickets. [PR #4](https://github.com/pedrodcp/mycelial-maf/pull/4)
is ready for user review against `develop`. Ticket 04 starts after this PR is
reviewed and integrated.

- 2026-11-06: User reported the merge. GitHub confirms PR #4 merged into `develop` at `9a2a061627a7729ffd15fd9625ed0a56754a0463` (09:41:52 UTC). Ticket 03 is integrated; ticket 04 is unblocked.
