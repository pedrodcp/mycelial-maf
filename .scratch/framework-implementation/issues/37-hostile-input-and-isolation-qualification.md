# 37: Verify hostile-input and Linux isolation boundaries

Type: task
Status: done
Blocked by: 34, 62
Milestone: M6
Updated: 2026-12-30

**What to build:** Release evidence demonstrates that hostile content and installed handlers remain within the specified parsing, storage, worker and outbound boundaries on the supported Linux profile.

## Acceptance criteria

- [x] Run oversize/deep/duplicate-key JSON, hostile schemas/regex, malformed CSV/binary, traversal/symlink, prompt-injected content and tampered-lineage/freshness/conflict cases.
- [x] Attempt host/metadata/network/engine-socket access, cross-job files/secrets, privilege/syscall misuse and launcher command/image/profile injection from hostile workers.
- [x] Exercise CPU/memory/PID/disk/frame exhaustion and verify effective limits plus control availability; unsupported/ignored restrictions fail readiness.
- [x] Race partial/digest-mismatched uploads, quotas, disk full, active-stream expiry/revocation, missing results and cleanup failures against the required retention outcomes.
- [x] Record observable denied effects and tested platform bounds, including broker DNS/address bypass attempts; do not generalise successful container tests into an all-kernel-exploits claim.
- [x] Verify the applicable behaviour through public API/SDK/CLI surfaces or the explicitly scoped compatibility harness, including meaningful denial, race/fault and restart cases for the boundaries introduced here.
- [x] Run applicable formatting, lint, static type, contract and behavioural checks; record exact commands/configuration/results and map tests to the acceptance IDs without claiming later gates have passed.

## Verification scope

Acceptance IDs: A19, A52, A53, A71, A72, A74, A76, A77, A79. This ticket contributes its stated slice of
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

PR: [#138](https://github.com/pedrodcp/mycelial-maf/pull/138)

New tests attack the real restricted worker, the public HTTPS operations, the schema checker,
the broker's addresses and the launcher catalog. All attacks were refused or stopped at the
limits of the profile, and control stayed available during exhaustion. Commands, platform,
results, limits and the map to the acceptance IDs are in
[37-validation.md](../37-validation.md).

## Comments

- 2026-11-05: User approved the 40-ticket breakdown and blocking edges. Published as specified work; implementation has not started.

- 2026-11-23: Cannot pass until [issue 62](62-capture-relay-storage-reclaim.md) (relay storage reclaim, or a per-publisher relay bound) is resolved; see its "Blocks" note and ticket 48 matrix decision 43. Status and `Blocked by` unchanged.
- 2026-11-23: Blocked by [62](62-capture-relay-storage-reclaim.md) at its triage: permanent relay storage and the missing per-publisher bound would fail this ticket.
