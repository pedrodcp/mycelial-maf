# 10: Grant and consume single-use approvals

Type: task
Status: ready-for-agent
Blocked by: 09
Milestone: M2
Execution: Claimed; implementing exact owner approval lifecycle and atomic broker consumption.
Updated: 2026-11-07

**What to build:** An authorised owner can review, grant or revoke one operation approval and observe its single-use consumption together with the protected action record.

## Acceptance criteria

- [ ] Approval review and grant/revoke operations bind exact task/context, action, recipient, canonical parameters/data, policy identity and expiry; commands never silently grant approval.
- [ ] Only a current policy approval path can be satisfied; an approval cannot override denial or become recurring permission.
- [ ] Consume approval and durable action intent atomically with one dispatch claim; concurrent consumers cannot both act and duplicate submission returns ledger state.
- [ ] Changed content/recipient/policy, revocation or expiry blocks fresh dispatch including after queueing; crashes and uncertain dispatch do not refund or reuse consumed authority.
- [ ] Verify the applicable behaviour through public API/SDK/CLI surfaces or the explicitly scoped compatibility harness, including meaningful denial, race/fault and restart cases for the boundaries introduced here.
- [ ] Run applicable formatting, lint, static type, contract and behavioural checks; record exact commands/configuration/results and map tests to the acceptance IDs without claiming later gates have passed.

## Verification scope

Acceptance IDs: A08, A18, A30, A66, A80. This ticket contributes its stated slice of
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

- 2026-11-07: Claimed after ticket 09 merged in [PR #10](https://github.com/pedrodcp/mycelial-maf/pull/10) as `bdf35d10e01112c172faee40a0cbc51ceb84dae9`. Use the approved owner HTTP/SDK/CLI and explicit real broker compatibility seams. Owner commands record grants/revocation; a separate exact broker dispatch step consumes a grant with its durable claim. No production worker action API is enabled before ticket 14. Validation stays local, with results in PR descriptions and `[skip ci]` commits.

- 2026-11-07: User requested stopping after this issue is completed and merged into `develop`. Do not claim ticket 11 or later in this run.
