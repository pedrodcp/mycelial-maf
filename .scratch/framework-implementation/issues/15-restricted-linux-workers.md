# 15: Execute jobs in restricted Linux workers

Type: task
Status: ready-for-agent
Blocked by: 14
Milestone: M3
Execution: Integrated into `develop` as PR #16 at `2734651`; local component qualification remains distinct from release qualification.
Updated: 2026-11-09

**What to build:** An operator executes the same bounded capability job through a narrow authenticated launcher and a fresh restricted Linux worker.

## Acceptance criteria

- [x] Use an owner-controlled rootless launcher outside agent containers with per-agent mTLS and an installed image/entrypoint/profile catalog; reject arbitrary launch commands, paths or mounts.
- [x] Verify effective CPU/memory/PID limits, readonly inputs/images, bounded noexec scratch/output, non-root identity, dropped capabilities, seccomp and no-new-privileges.
- [x] Disable worker networking and prohibit engine sockets, host namespaces/devices, unrelated task data and all agent/database/launcher credentials.
- [x] Bind relayed stdin/stdout to the authenticated job/generation/session rather than worker-supplied IDs; bound frames, action rate, stderr and launcher admission.
- [x] Unsupported or ignored confinement fails readiness; hostile handler tests demonstrate denied cross-job/host/network access on the supported Linux profile.
- [x] Verify the applicable behaviour through public API/SDK/CLI surfaces or the explicitly scoped compatibility harness, including meaningful denial, race/fault and restart cases for the boundaries introduced here.
- [x] Run applicable formatting, lint, static type, contract and behavioural checks; record exact commands/configuration/results and map tests to the acceptance IDs without claiming later gates have passed.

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

- 2026-11-09: Final runtime source `4cf6b23` passes both full frozen quality suites
  (167 passed / 197 explicit integration skips per platform), 22 real rootless
  cases, the public PostgreSQL/Keycloak owner flow, 7 existing trusted-worker and
  13 service/directory cases. Both independent review axes have zero findings.
  Publication is the final step; do not merge or claim ticket 16 in this run.

- 2026-11-09: GitHub confirmed [PR #16](https://github.com/pedrodcp/mycelial-maf/pull/16) merged at `2734651802e217cc8e4c57357af3e007535be428`, completing ticket 16's integration dependency. The original implementation/evidence below is retained as historical context.

## Answer

Implemented a private per-agent mTLS host launcher with an integrity-protected
installed image/entrypoint/profile catalog. A runtime can select only an exact
installed registration and bound job/generation; workers never receive agent,
database, engine or launcher credentials. Fresh rootless containers verify
actual CPU/memory/PID limits, readonly image/input, bounded noexec tmpfs,
non-root identity, capabilities, no-new-privileges, network and syscall controls
before importing the installed handler. Unsupported confinement fails readiness.

Bounded relayed channels retain strict job/generation/sequence validation,
staged UUID/digest references, action-rate and stderr/output limits. Runtime-owned
broker context and single-use launcher action admission prevent worker-supplied
identity from creating authority. Stopping fences queued actions before engine
controls. The independent supervisor enforces deadlines without runtime polling;
its ten-second stop budget includes lock acquisition. Unknown stopping preserves
reservations. Durable launch intents reject repeats across launcher restart, and
unreconciled intents fail readiness.

The real owner HTTP/SDK flow verifies activation before execution and retained
results after restart. Provider execution, output-schema checks and requester
validation remain distinct. Both full macOS/Linux frozen suites pass **167 tests**
each (197 explicit integration skips each). **43 distinct real Linux cases pass**:
22 rootless, 1 public owner flow, 7 trusted-worker and 13 services/directory.
Formatting, Ruff, strict mypy, imports, contracts/spec/document checks and
sdist/wheel builds pass. Both independent review axes report zero remaining
findings. No GitHub Actions or paid infrastructure were used.

The review's queued-action defect was reproduced with one callback after stopping;
the fixed real-container regression observes zero. Host/cross-job/credential
negative tests use actual forbidden files, another live job and a synthetic
parent credential. Final images were rebuilt from clean source after removing
macOS copy metadata from the Linux fixture. Exact commands, manifests, reports,
acceptance mapping and limits are retained in [the PR body](../15-pr.md),
[review](../reviews/15-code-review.md), [qualification](../evidence/15/qualification.json),
[acceptance mapping](../evidence/15/acceptance-mapping.json) and
[operator guide](../../../docs/toolchain/restricted-workers.md).

This establishes local restricted-worker component compatibility. The public
service fixture remains rootful; the illustrative user unit and full rootless
agent topology are not qualified. Native-login CLI download was not separately
run. Fair scheduling, cancellation/report transport, distributed reconciliation,
decision execution, remote artifacts, physical cleanup, 64-worker workload and
release qualification retain their later tickets. Ticket 16 awaits integration
of this feature PR; no subsequent ticket is claimed.
