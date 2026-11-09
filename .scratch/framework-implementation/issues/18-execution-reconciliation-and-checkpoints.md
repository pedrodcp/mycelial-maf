# 18: Recover interrupted execution safely

Type: task
Status: ready-for-agent
Blocked by: 17
Milestone: M3
Execution: Implemented, independently reviewed and locally component-qualified; feature PR review/integration pending.
Updated: 2026-11-09

**What to build:** After restart or lost responses, an owner can inspect reconciled work and resume only when checkpoint compatibility, stopping evidence and current authority permit it.

## Acceptance criteria

- [x] Reconcile original worker/action/operation identities and supervisor evidence before any continuation; missing records or lost contact do not prove non-execution.
- [x] Validate checkpoint schema, handler/contract compatibility, source integrity, required retained inputs and old-worker stopped/yielded evidence.
- [x] Checkpoint continuation preserves applicable job-generation fencing, deadlines, usage and current permissions; a repeated execution attempt requires a new request/unit.
- [x] Use declared retry safety and owner policy independently, preserving operation-level provider/attempt counters across restarts and provider changes.
- [x] Inject faults around intent/dispatch/result commits and external ledger responses; unsafe unresolved effects remain blocked and storage/authority loss cannot cause blind replay.
- [x] Verify the applicable behaviour through public API/SDK/CLI surfaces or the explicitly scoped compatibility harness, including meaningful denial, race/fault and restart cases for the boundaries introduced here.
- [x] Run applicable formatting, lint, static type, contract and behavioural checks; record exact commands/configuration/results and map tests to the acceptance IDs without claiming later gates have passed.

## Verification scope

Acceptance IDs: A04, A06, A13, A55, A67. This ticket contributes its stated slice of
these checks; cross-cutting acceptance remains pending until all required
slices and integrated qualification pass. The approved specification and
versioned profiles supply exact schemas, limits, invariants and test cases.

## Design basis

- Source milestone: [M3: Isolated execution](../../framework/issues/04-isolated-execution.md).
- [Approved v0.1 specification](../../framework/spec.md).
- [Implementation and operations](../../framework/implementation-and-operations.md).
- [Workload and release gates](../../framework/workload-and-release.md).
- [Requirement/acceptance/test-family mapping](../../framework/traceability.json).
- [Versioned contracts and completed Q1–Q7 designs](../../../docs/contracts/v1/README.md).

## Comments

- 2026-11-05: User approved the 40-ticket breakdown and blocking edges. Published as specified work; implementation has not started.

- 2026-11-09: Claimed from integrated ticket 17 (`cc4e6ab`, PR #18). User authorised recommended boundaries: owner reads through API/SDK/CLI and installed trusted recovery/checkpoint/retry compatibility seams; no peer-supplied recovery authority. Review base `cc4e6ab`. Stop at PR creation.

- 2026-11-09: Implemented at runtime `f6355bb`, with test follow-ups `fbebd3f` and `64c20a0`. Both independent review axes have zero remaining findings. Local frozen full suites, builds and 15 distinct Linux component cases have passing latest outcomes. Original failures and source phases are retained; one 20-second admission-status uncertainty has an unconfirmed cause and an explicit follow-up. Stop at feature PR creation without integration.

## Answer

Reconcile original job/action identities before continuation. Installed trusted
compatibility seams bind supervisor stopping and authoritative external-effect
observations to their original identities; missing records/contact never prove
non-execution. Checkpoints pin retained state/input, handler/schema, operation and
complete action-ledger integrity. Bounded schema validation runs outside database
locks. An atomic continuation consumes the checkpoint, archives the old closed
job and prepares a new stable job/session with higher generation, preserving the
attempt, original input, current authority, cumulative accounting and completion
bound. Old sessions stay fenced; unknown stopping retains capacity.

Repeated execution uses a fresh request/unit and any fresh approval. Declared
safety and current policy/limits are independent. Conditional checks remain
request/contract-bound; provider changes require independent repeat-safe contracts.
Operation request/attempt/provider counts survive restart and cannot be reset by
scope replacement. Fresh acceptance/input windows stay within the original work
deadline. Owner API/SDK/CLI reads expose the latest durable recovery decision;
trusted mutations cannot be submitted through worker/peer JSON.

Both frozen full macOS/Linux quality suites pass **179 tests / 216 explicit
integration skips**, builds pass, and **15 distinct real Linux component cases**
have passing latest outcomes. These include real worker exit followed by an
injected result-write rollback, corrupt/missing state, original-job reconciliation,
conditional/forbidden retry safety, charged new units, a lost HTTPS effect response,
real rootless checkpoint frames, and existing worker/scheduler regressions.
The latest outcomes combine unchanged cases with targeted retry reruns; the whole
six-case matrix was not repeated after the final test-only polling/fixture changes.
Original failures are retained. A 20-second repeat-safe admission-status poll
remained uncertain once; subsequent bounded retry runs pass, but its cause remains
[unconfirmed](../follow-ups/18-admission-status-uncertainty.md). No unsafe replay or
fabricated non-execution is asserted.

Exact commands, configuration, source phases and skipped gates are in
[PR evidence](../18-pr.md), [qualification](../evidence/18/qualification.json),
[acceptance mapping](../evidence/18/acceptance-mapping.json),
[latest case outcomes](../evidence/18/component-latest-outcomes.json),
[independent review](../reviews/18-code-review.md) and the
[operator guide](../../../docs/toolchain/recovery.md). Source and installed-wheel
manifests match on both platforms. No Actions, paid infrastructure, new dependencies
or new dependency audit. The existing disk-pressure guard was preserved while
unused Docker build cache was reclaimed; images, containers and volumes survived.

This completes this ticket's component slice, not whole A04/A06/A13/A55/A67 or
release qualification. Trusted adapter observations and checkpoint/retry calls
remain explicit installed compatibility seams; automatic production drivers and a
generic external-ledger query/replay adapter are not enabled. Full two-provider
execution retries, delegation/planning callers, retention, Linux topology, workloads,
soak and release qualification retain their owning gates. Feature PR review and
integration are outside this run; stop at PR creation without claiming ticket 19.
