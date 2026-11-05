# 30: Create authenticated control-only backups

Type: task
Status: ready-for-agent
Blocked by: 29
Milestone: M5
Execution: Not started.
Updated: 2026-11-05

**What to build:** An operator creates a bounded, encrypted and authenticated control-only backup whose contents and permitted lifetime are independently verifiable.

## Acceptance criteria

- [ ] Use a dedicated read-only exporter and explicit table/column allowlist with retention filters; exclude raw payload, observation values, event/request content, private errors and artifact bodies.
- [ ] Stream export/encryption without plaintext archives, use the selected maintained age format and sign the canonical detached manifest/ciphertext digest with the separate owner backup key.
- [ ] Record schema/build/lock identities, checksums and trusted signer identity, keeping recipient/signing key custody independent of backup storage.
- [ ] Implement the selected hourly schedule, maximum lifetime and encrypted storage budget; rotate permitted older copies while retaining the latest verified copy and room for the next export.
- [ ] No payload/WAL/off-host backup is enabled without its explicit permitted policy; failed export/encryption/signature/rotation is visible and cannot be reported as meeting the RPO.
- [ ] Verify the applicable behaviour through public API/SDK/CLI surfaces or the explicitly scoped compatibility harness, including meaningful denial, race/fault and restart cases for the boundaries introduced here.
- [ ] Run applicable formatting, lint, static type, contract and behavioural checks; record exact commands/configuration/results and map tests to the acceptance IDs without claiming later gates have passed.

## Verification scope

Acceptance IDs: A77, A82. This ticket contributes its stated slice of
these checks; cross-cutting acceptance remains pending until all required
slices and integrated qualification pass. The approved specification and
versioned profiles supply exact schemas, limits, invariants and test cases.

## Design basis

- Source milestone: [M5: Knowledge and artifacts](../../framework/issues/06-knowledge-and-artifacts.md).
- [Approved v0.1 specification](../../framework/spec.md).
- [Implementation and operations](../../framework/implementation-and-operations.md).
- [Workload and release gates](../../framework/workload-and-release.md).
- [Requirement/acceptance/test-family mapping](../../framework/traceability.json).
- [Versioned contracts and completed Q1–Q7 designs](../../../docs/contracts/v1/README.md).

## Comments

- 2026-11-05: User approved the 40-ticket breakdown and blocking edges. Published as specified work; implementation has not started.
