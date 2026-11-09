# 16: Schedule work with safe capacity reservations

Type: task
Status: ready-for-agent
Blocked by: 15
Milestone: M3
Execution: Implemented, independently reviewed and locally qualified; awaiting feature PR review/integration. Stop at PR creation without merging.
Updated: 2026-11-09

**What to build:** Ready tasks execute in owner-controlled order without exceeding local or shared capacity, including when running work must return to pending.

## Acceptance criteria

- [x] Reserve a pending return place before each start and atomically maintain the specified pending/running/return invariants under admission/start/pause races.
- [x] Dispatch only tasks with valid input, approvals and other current prerequisites; requesters cannot assign owner scheduling priority.
- [x] Order by bounded owner priority ageing, readiness time and stable task ID; preserve earned credit across restart and exclude blocked/downtime credit.
- [x] Release local running capacity only on trusted stopped/yielded evidence; unknown remote execution retains shared outstanding reservations.
- [x] Capacity reductions drain committed reservations without preemption or discarded uncertainty, and capability/decision load cannot consume reserved stop/control capacity.
- [x] Verify the applicable behaviour through public API/SDK/CLI surfaces or the explicitly scoped compatibility harness, including meaningful denial, race/fault and restart cases for the boundaries introduced here.
- [x] Run applicable formatting, lint, static type, contract and behavioural checks; record exact commands/configuration/results and map tests to the acceptance IDs without claiming later gates have passed.

## Verification scope

Acceptance IDs: A44, A45, A57, A68, A70. This ticket contributes its stated slice of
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

- 2026-11-09: Claimed after GitHub confirmed ticket 15 merged as PR #16 at `2734651`. User approved recommended boundaries and stopping at PR creation. Seams: authenticated owner API/SDK/CLI scheduling views and controls; durable scheduler/worker compatibility interface for readiness, ageing, race/restart and trusted return accounting; real Linux execution/control-capacity harness. Fixed review base: `2734651`.

- 2026-11-09: Runtime `251f4eb` has zero remaining Standards/Spec findings after two Spec fixes. Both frozen macOS/Linux quality suites pass 173 tests (200 explicit integration skips each). All 11 distinct real Linux component cases have passing latest outcomes; the final four regression commands independently returned zero. No GitHub Actions or paid infrastructure were used.

## Answer

Implemented durable owner-controlled scheduling with pinned base priority and
owner ageing rules, observed eligible waiting credit, current FIFO readiness time
and stable task-ID ordering. Bounded rotating prerequisite scans run independently
of the two capability executors. Every start rechecks current input/schema,
handler activation, policy/consumed approval, live membership, retention/deadlines
and capacity before persisting a launch intent.

Admission/start/return/completion maintain pending, running and return reservations
atomically. Unknown local execution retains its running/return places; shared
outstanding reservations are not released by a local pause or expiry. Trusted
stopped evidence restores a reserved pending place while preserving the job fence
and recovering state. It cannot authorize checkpoint continuation or code replay.
Lower desired capacity drains without preempting running work, discarding usage
or allowing capability work to borrow reserved control executors/connections.

Owner API/SDK/CLI reads expose scheduling and desired/committed capacity through
the existing authenticated control listener. Requesters cannot set priority.
Migration `0012_scheduling` is forward-only and requires refreshed explicit runtime
DML grants. The current physical executor has two capability slots; a larger
owner-desired ceiling does not provision additional executors.

Both frozen quality suites pass **173 tests** each, with **200 explicit opt-in
integration skips** each. **11 distinct real Linux cases** pass in this slice:
three new scheduling cases, three worker regressions, three admission/input
regressions, one shared-reservation regression and one real rootless public owner
flow. Latest-case reports preserve superseded test-setup failures and corrections;
final per-cohort exit codes are zero. Both independent review axes have zero
remaining findings. Contract/OpenAPI, formatting, Ruff, strict mypy, import checks,
document checks and sdist/wheel builds pass.

Exact commands, configuration, report provenance, initial unconfirmed observations,
acceptance mapping and limits are retained in [the PR body](../16-pr.md),
[review](../reviews/16-code-review.md),
[qualification](../evidence/16/qualification.json),
[notes](../evidence/16/qualification-notes.md),
[acceptance mapping](../evidence/16/acceptance-mapping.json) and
[operator guide](../../../docs/toolchain/scheduling.md).

This is local component compatibility, not full rootless topology, workload or
release qualification. Native interactive CLI inspection was not separately run.
Cancellation/report transport (17), validated checkpoint continuation and
reconciliation (18), decision execution (20) and integrated release gates remain
pending. No subsequent ticket is claimed; ticket 17 awaits this PR's integration.
