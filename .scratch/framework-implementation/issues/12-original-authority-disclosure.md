# 12: Authorise disclosure through original data authorities

Type: task
Status: ready-for-agent
Blocked by: 10
Milestone: M2
Execution: Claimed on `codex/12-original-authority-disclosure`.
Updated: 2026-11-07

**What to build:** A sender and recipient obtain online permission from every original data authority before disclosing identified content to a new participant.

## Acceptance criteria

- [ ] Register exact original content/owner/artifact identity and preserve applicable origin references in shared or derived content, including bounded inline content.
- [ ] Disclosure decisions bind broker action, transfer, source, sender/recipient, digest, purpose, context and expiry; a repeated lookup cannot create a fresh dispatch permit.
- [ ] The authenticated recipient claims decisions online at trusted authority endpoints; serialise claim/revocation/policy/approval consumption and reject wrong claimant or altered bindings.
- [ ] Require all origins to permit the disclosure and compatible retention; unknown, suspended or unavailable authority prevents transfer, and sender assertions/unsigned portable records grant no authority.
- [ ] Verify approval reuse and failed-transfer retries require the specified fresh action authority; expiration/revocation prevents further disclosure while already-sent bytes remain unrecalled.
- [ ] Verify the applicable behaviour through public API/SDK/CLI surfaces or the explicitly scoped compatibility harness, including meaningful denial, race/fault and restart cases for the boundaries introduced here.
- [ ] Run applicable formatting, lint, static type, contract and behavioural checks; record exact commands/configuration/results and map tests to the acceptance IDs without claiming later gates have passed.

## Verification scope

Acceptance IDs: A09, A19, A41, A73. This ticket contributes its stated slice of
these checks; cross-cutting acceptance remains pending until all required
slices and integrated qualification pass. The approved specification and
versioned profiles supply exact schemas, limits, invariants and test cases.

## Design basis

- Source milestone: [M2: Collaboration and approvals](../../framework/issues/03-collaboration-and-approvals.md).
- [Approved v0.1 specification](../../framework/spec.md).
- [Implementation and operations](../../framework/implementation-and-operations.md).
- [Workload and release gates](../../framework/workload-and-release.md).
- [Requirement/acceptance/test-family mapping](../../framework/traceability.json).
- [Versioned contracts and completed Q1–Q7 designs](../../../docs/contracts/v1/README.md).

## Comments

- 2026-11-05: User approved the 40-ticket breakdown and blocking edges. Published as specified work; implementation has not started.

- 2026-11-07: Claimed after merged ticket10. The user confirmed public HTTP/SDK/CLI and real compatibility boundaries for11–13, local validation/no Actions, and green-validation squash merges. Independent work uses a managed checkout while11 qualification finishes.

- 2026-11-07: User selected separate explicit owner consent for minimal control retention. Store it in the owner-authorized origin registry, default denied, and check it alongside current sharing policy; peer requests cannot grant it.
