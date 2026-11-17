# 30: Create authenticated control-only backups

Type: task
Status: ready-for-agent
Blocked by: 29
Milestone: M5
Execution: Integrated via PR #31 at 21f93ad; local component evidence complete.
Updated: 2026-11-12

**What to build:** An operator creates a bounded, encrypted and authenticated control-only backup whose contents and permitted lifetime are independently verifiable.

## Acceptance criteria

- [x] Use a dedicated read-only exporter and explicit table/column allowlist with retention filters; exclude raw payload, observation values, event/request content, private errors and artifact bodies.
- [x] Stream export/encryption without plaintext archives, use the selected maintained age format and sign the canonical detached manifest/ciphertext digest with the separate owner backup key.
- [x] Record schema/build/lock identities, checksums and trusted signer identity, keeping recipient/signing key custody independent of backup storage.
- [x] Implement the selected hourly schedule, maximum lifetime and encrypted storage budget; rotate permitted older copies while retaining the latest verified copy and room for the next export.
- [x] No payload/WAL/off-host backup is enabled without its explicit permitted policy; failed export/encryption/signature/rotation is visible and cannot be reported as meeting the RPO.
- [x] Verify the applicable behaviour through public API/SDK/CLI surfaces or the explicitly scoped compatibility harness, including meaningful denial, race/fault and restart cases for the boundaries introduced here.
- [x] Run applicable formatting, lint, static type, contract and behavioural checks; record exact commands/configuration/results and map tests to the acceptance IDs without claiming later gates have passed.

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

- 2026-11-12: User selects explicit retention bounds for control-definition bodies, with only eligible configuration included in the default encrypted control backup. Existing storage in the payload schema is not blanket export permission; keep raw work/value payloads excluded, enforce the definition lifetime, and make archive expiry no later than every included bound. References/activation state alone are not the approved replacement for eligible definition bodies. Implementation follows ticket 29 final validation.

- 2026-11-12: Claimed after ticket 29 merged through PR #30 at `0c99e3c`. Test seams remain the user-approved durable installed compatibility harness, owner APIs/SDK/CLI and local Linux deployment/isolation checks; no new seam approval is needed. The backup operator CLI covers creation, verification, status and bounded retention. Real exporter credentials, maintained age, isolated keys and actual filesystem/database behavior exercise authority and exclusion. Definition registration/read/activation exercise original clocks, expiry and non-resurrection.

- 2026-11-12: User selects owner-registered configuration references verified through a dedicated authenticated network-recipient flow for network capability retention/backup eligibility. The network service remains a distinct actor; neither publisher assertions nor a receiver-local clock can replace original-owner proof. Unbound legacy capability bodies remain quarantined.

- 2026-11-12: User selects a separate network backup service identity with exactly `network:configuration:claim`, explicitly registered by each source owner. Publication permission never authorises a backup; the read-only exporter and backup claim credentials remain separate from runtime credentials. Installed local Linux checks passed the registered recipient and real OIDC purpose/scope denials; network archive integration remains in implementation.

## Answer

Final runtime candidate `4a59687` adds dedicated exporter roles and fixed classified
control views; bounded streaming age v1.3.2 encryption; external owner signer trust;
canonical signed manifest, ciphertext digest and bounded configuration index;
explicit original-owner/receiver configuration lifetimes; shared 20 GiB host-pool
admission/rotation and hourly operator jobs with durable visible failure status.
Network copies require the separately registered exact-scope identity, current
source-owner policy and per-archive consent. Interrupted approval retries retain
the same immutable backup identity; a new archive needs fresh consent. Quarantined
legacy bodies are never retroactively assigned new original clocks.

Native/Linux final quality each passes 238 tests with 491 explicit opt-in skips.
Both fresh independent review axes have zero actionable findings. All 183 installed
source/resource entries and native/Linux wheel hashes match. The broad cohort at
`3131934` passed 60 cases (1710.899s); final affected expiry/SDK/job/restart cases
at `4a59687` passed all 11 cases (724.316s). Six genuine policy-state cleanup
failures were preserved before their maintenance-only corrections. PR #31 targets `develop` and is ready for integration. See [qualification](../evidence/30/qualification.json),
[acceptance mapping](../evidence/30/acceptance-mapping.md),
[review](../reviews/30-final-review.md) and [PR evidence](../30-pr.md).

Local 4 CPU / 6 GiB / 32 GiB VM results establish component behavior only. Hourly service
syntax was checked without installing a service or account. Restore, one-hour
reference-host RPO/RTO, supported topology, isolation, workloads, soak and release
qualification remain later gates. No hosted Actions dispatched.

- 2026-11-12: Published [PR #31](https://github.com/pedrodcp/mycelial-maf/pull/31) against `develop`; code candidate `4a59687`, complete evidence and fresh reviews committed. Native/Linux quality each 238 passed / 491 skips; broad 60-case and final affected 11-case cohorts pass. No hosted Actions checks; mergeability is clean.

- 2026-11-12: [PR #31](https://github.com/pedrodcp/mycelial-maf/pull/31) squash-merged into develop at `21f93ad90fbda2338789fb32d32cdfe66b83e728`. The merged tree exactly matches the validated feature tree; the short-lived branch was removed. Ticket 31 proceeds from that integration.
