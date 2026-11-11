# 26: Transfer retained artifacts within quotas

Type: task
Status: ready-for-agent
Blocked by: 24
Milestone: M5
Execution: Implemented, independently reviewed and locally component-verified; feature PR publication is the stopping point.
Updated: 2026-11-11

**What to build:** An authorised caller can upload, disclose and retrieve identified retained artifacts through bounded streams without exposing incomplete content or selecting host resources.

## Acceptance criteria

- [ ] Reserve quota atomically, stage partial data privately, verify byte length/digest and durably commit the manifest before making content readable.
- [ ] Enforce selected object/storage/stream concurrency/chunk/time bounds, including concurrent uploads, retries, disk-full conditions and partial/digest-mismatched objects.
- [ ] Resolve opaque artifact identities only through trusted manifests/private storage; reject path/symlink traversal and peer-selected URL fetching.
- [ ] Bind each peer stream to the exact current original-authority disclosure and retention/task deadlines; recheck authority within the specified active-stream interval and at chunk/read boundaries.
- [ ] Stop further bytes once expiry/revocation is known and expose safe expired/not-found/denied outcomes; CLI uploads remain explicit and never forward agent credentials to the user.
- [ ] Verify the applicable behaviour through public API/SDK/CLI surfaces or the explicitly scoped compatibility harness, including meaningful denial, race/fault and restart cases for the boundaries introduced here.
- [ ] Run applicable formatting, lint, static type, contract and behavioural checks; record exact commands/configuration/results and map tests to the acceptance IDs without claiming later gates have passed.

## Verification scope

Acceptance IDs: A19, A72, A73, A80. This ticket contributes its stated slice of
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

- 2026-11-11: Claimed after tickets 24/25 integrated. User authorised recommended boundaries and stop at PR creation. Seams: installed owner storage/CLI adapter and existing exact-action disclosure broker with private file-backed streams; real PostgreSQL/Keycloak compatibility qualification. Production HTTP artifact routes, remote native-login CLI transport, physical encryption qualification and later retention/release gates remain separate. Review base: `d0026a4`.

## Answer

Implemented the installed private-volume/owner CLI compatibility seam and
file-backed exact-action disclosure. Quota and upload/download concurrency share
a durable admission lock; private generated staging objects become readable only
after exact length/SHA-256 verification, file/directory fsync and manifest commit.
Partial/digest-mismatched objects, disk/SQL faults and abrupt process exit cannot
acknowledge durable input. Fixed-deadline reconciliation removes abandoned stages
before releasing quota. Opaque identities, no-follow file descriptors, private
modes and regular-file/link checks prevent path or URL selection.

Peer bytes retain the existing broker's original-authority decisions, live
membership/policy/context checks, non-reclaimable dispatch claim and per-read
rechecks. Owner scope withdrawal, consent revocation, retention, idle and total
expiry stop further bytes. A corrupt withheld final chunk is not counted as
handoff, including when the target handles its read error and returns normally.
Explicit local owner file put/get never forwards agent credentials.

The **42-case real Linux matrix passes** at `e79bf5a` (16 artifact cases + 26
policy/disclosure regressions). Final correction `e1f6b7d` separately passes its
extended real corruption regression and both native/Linux full quality suites:
**229 passed / 341 explicit opt-in skips** each. All **135** installed
source/resource entries and wheel SHA-256 match across native/Linux. Final
independent review: Standards 0; Spec 0. Source/run boundaries and original red
observations are preserved explicitly, rather than relabelling earlier runs.

See [guide](../../../docs/toolchain/artifacts.md), [PR evidence](../26-pr.md),
[qualification](../evidence/26/qualification.json),
[acceptance mapping](../evidence/26/acceptance-mapping.json),
[review](../reviews/26-code-review.md) and
[observations](../evidence/26/observations.md).

Operator migration `0021_artifacts` and the explicit updated runtime grants are
required. Production HTTP/native-login artifact transport, receiver durable-input
acknowledgement, derived-file ingestion adapters, physical encryption/device
qualification, scheduled retention cleanup/backups, isolation, supported
topologies, applications, workloads, soak and release gates remain separate.
This is local component compatibility on the existing 4-CPU/6-GiB/32-GiB Ubuntu
ARM64 VM. No hosted Actions were dispatched. Stop at feature PR creation into
`develop`, without merging.
