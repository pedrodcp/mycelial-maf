# 06: Deliver messages durably under bounded capacity

Type: task
Status: ready-for-agent
Blocked by: 05
Milestone: M1
Execution: Claimed; implementation in progress.
Updated: 2026-11-06

**What to build:** Authenticated messages receive durable receipts and survive duplicate delivery, notification loss and coordinator restart within explicit storage and processing limits.

## Acceptance criteria

- [ ] Bind incoming command/message/source-event identities to authenticated principals and canonical content; identical retries return the same record and changed content conflicts.
- [ ] Persist inbox/outbox records before acknowledging receipt, with transactional claims, leases and generations; a stale coordinator cannot dispatch after leadership loss.
- [ ] Recover due durable work after reconnect or missing notifications within the selected polling interval, without holding transactions across remote I/O or human waits.
- [ ] Enforce per-principal/global inbox/outbox and logical-storage admission limits plus physical-disk thresholds atomically; overload preserves reserved control processing and live safety records.
- [ ] Verify storage loss and simultaneous startup do not acknowledge unrecordable work or fabricate business acceptance/execution from a receipt.
- [ ] Verify the applicable behaviour through public API/SDK/CLI surfaces or the explicitly scoped compatibility harness, including meaningful denial, race/fault and restart cases for the boundaries introduced here.
- [ ] Run applicable formatting, lint, static type, contract and behavioural checks; record exact commands/configuration/results and map tests to the acceptance IDs without claiming later gates have passed.

## Verification scope

Acceptance IDs: A04, A13, A21, A59, A70, A78, A80. This ticket contributes its stated slice of
these checks; cross-cutting acceptance remains pending until all required
slices and integrated qualification pass. The approved specification and
versioned profiles supply exact schemas, limits, invariants and test cases.

## Design basis

- Source milestone: [M1: Persistence and identity](../../framework/issues/02-persistence-and-identity.md).
- [Approved v0.1 specification](../../framework/spec.md).
- [Implementation and operations](../../framework/implementation-and-operations.md).
- [Workload and release gates](../../framework/workload-and-release.md).
- [Requirement/acceptance/test-family mapping](../../framework/traceability.json).
- [Versioned contracts and completed Q1–Q7 designs](../../../docs/contracts/v1/README.md).

## Comments

- 2026-11-05: User approved the 40-ticket breakdown and blocking edges. Published as specified work; implementation has not started.

- 2026-11-06: Claimed from merged ticket 05 on `codex/06-durable-bounded-delivery`, fixed review base `b6ec0330c0c90509eb5be5893f3ac16b94fd9d68`. User authorised defaults. TDD seams: authenticated HTTP/SDK/CLI for owner events and receipts; explicit PostgreSQL delivery/coordinator compatibility harness for peer envelopes, atomic inbox/outbox, fencing, overload and restart. Peer relationship/live-authority gates remain fail-closed until their owning tickets.
