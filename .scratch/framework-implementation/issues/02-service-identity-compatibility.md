# 02: Prove service identity compatibility

Type: task
Status: ready-for-agent
Blocked by: 01
Milestone: M0
Execution: Complete; PR #3 merged into `develop` at `898ad98` on 2026-11-06.
Updated: 2026-11-06

**What to build:** A reproducible real-Keycloak compatibility harness obtains and verifies the selected service-token profile before application services depend on it.

## Acceptance criteria

- [x] Use exact registered clients, typed asymmetric keys, algorithm allowlists and fresh private-key assertions with the selected maximum validity and unique assertion IDs.
- [x] Demonstrate DPoP method/URI/nonce/token-hash/key binding with a real issuer; reject bearer downgrade, ID-token substitution and wrong issuer/audience/purpose/client/resource bindings.
- [x] Persist proof replay consumption atomically across verifier processes and restart; replay-store loss denies protected requests, while business retries use fresh proofs without changing business identity.
- [x] Exercise bounded trusted-key refresh and rotation; record the exact issuer/client configuration, lock and integration results without storing raw credentials or proofs in fixtures/logs.
- [x] Verify the applicable behaviour through public API/SDK/CLI surfaces or the explicitly scoped compatibility harness, including meaningful denial, race/fault and restart cases for the boundaries introduced here.
- [x] Run applicable formatting, lint, static type, contract and behavioural checks; record exact commands/configuration/results and map tests to the acceptance IDs without claiming later gates have passed.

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
- 2026-11-06: Implemented and qualified the approved profile. Real issuer/replay integration passes all 23 tests at `9d95c24`; full local verification passes 66 tests with the 23 Linux-only cases explicitly skipped. Independent final Standards and Spec reviews have no remaining actionable findings. Review fixes include header/DNS deadline cancellation and credential-safe pytest assertions. User explicitly authorised pushes to the existing GitHub branch; PR #3 remains open.

- 2026-11-06: User confirmed the merge. GitHub verifies PR #3 merged into `develop` at `898ad980b1248c5da38b8a9faf9f515495c9a13e` (08:40:57 UTC). Ticket 02 is integrated; ticket 03 is the next unstarted, unblocked ticket. Ticket 04 still awaits ticket 03.

## Answer

The [service identity guide](../../../docs/toolchain/service-identity.md) records
the exact issuer/client configuration, required provider build, frozen dependency
and image locks, reproduction commands, acceptance-slice mapping and limitations.
The [review report](../reviews/02-code-review.md) records findings and resolutions.

At code commit `9d95c24`, the [real Linux qualification run](https://github.com/pedrodcp/mycelial-maf/actions/runs/42185935245)
passes **23 tests** against pinned Keycloak 26.8.1 and PostgreSQL 17.11, with
Temurin 21.0.13+9 compiling the denial-only assertion provider. Tests cover strict
assertion expiry/audience/client/key/replay checks, DPoP bindings, real issuer and
client/proof rotation, atomic replay races across verifier processes, verifier
restart, database outage/restart and fresh-proof retry preserving authenticated
IDs. Public provider manifest and JUnit artifacts contain no raw credentials or
proofs. Provider SHA-256 is
`81fb7d085bf2475a9dcac29c85901b789b5921bafbf951cd15b489a26e2b4db3`;
the manifest also inventories the 354 classpath jars from the immutable image.

Final local commands: frozen noneditable reinstall with
`uv sync --frozen --all-groups --no-editable --no-build-isolation --reinstall-package mycelial-maf --offline`,
then `python tools/check.py` and `uv build --no-build-isolation --offline`.
Formatting, lint, strict mypy (24 source files), legacy import guard,
contract/OpenAPI/specification checks and wheel/source builds pass. Full pytest:
**66 passed, 23 explicitly skipped** on macOS. The identity file contributes
**43 passing tests**, including real TLS slow headers and stalled resolver
termination within the five-second request deadline. Independent Spec review
also ran all 43 successfully; final review axes each have zero remaining findings.
The [Linux/macOS quality run](https://github.com/pedrodcp/mycelial-maf/actions/runs/42185935254)
records platform checks, build/audit/native/library evidence; live head checks
remain visible on [PR #3](https://github.com/pedrodcp/mycelial-maf/pull/3).

This completes ticket 02's compatibility slice of A58/A59/A63/A81. Synthetic
signed-token tests exercise ID-token/wrong-purpose substitution; actual browser
ID-token/PKCE/MFA flow qualification belongs to ticket 03. Business request/task
deduplication belongs to ticket 06; this harness preserves stable authenticated
IDs and changes transport proof IDs without claiming that ledger is implemented.
Application routes, live membership, durable registry-driven revocation,
full deployed rotation overlap, production isolation and release qualification
remain deferred. [PR #3](https://github.com/pedrodcp/mycelial-maf/pull/3) merged
into `develop` at `898ad98` on 2026-11-06. Ticket 02 is complete and integrated;
ticket 04 remains blocked until ticket 03 lands.
