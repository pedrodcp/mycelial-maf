# 15: Execute jobs in restricted Linux workers

Type: task
Status: ready-for-agent
Blocked by: 14
Milestone: M3
Execution: Claimed on `codex/15-restricted-linux-workers`; implementation in progress.
Updated: 2026-11-09

**What to build:** An operator executes the same bounded capability job through a narrow authenticated launcher and a fresh restricted Linux worker.

## Acceptance criteria

- [ ] Use an owner-controlled rootless launcher outside agent containers with per-agent mTLS and an installed image/entrypoint/profile catalog; reject arbitrary launch commands, paths or mounts.
- [ ] Verify effective CPU/memory/PID limits, readonly inputs/images, bounded noexec scratch/output, non-root identity, dropped capabilities, seccomp and no-new-privileges.
- [ ] Disable worker networking and prohibit engine sockets, host namespaces/devices, unrelated task data and all agent/database/launcher credentials.
- [ ] Bind relayed stdin/stdout to the authenticated job/generation/session rather than worker-supplied IDs; bound frames, action rate, stderr and launcher admission.
- [ ] Unsupported or ignored confinement fails readiness; hostile handler tests demonstrate denied cross-job/host/network access on the supported Linux profile.
- [ ] Verify the applicable behaviour through public API/SDK/CLI surfaces or the explicitly scoped compatibility harness, including meaningful denial, race/fault and restart cases for the boundaries introduced here.
- [ ] Run applicable formatting, lint, static type, contract and behavioural checks; record exact commands/configuration/results and map tests to the acceptance IDs without claiming later gates have passed.

## Verification scope

Acceptance IDs: A25, A52, A62, A79. This ticket contributes its stated slice of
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

- 2026-11-09: Claimed after ticket 14 merged as PR #15 at `71c8506`. User approved the recommended boundaries: installed-catalog/mTLS launcher, runtime worker interface, and real Linux compatibility/hostile-handler harness. Review fixed point is `71c8506`; stop at PR creation without merging.
