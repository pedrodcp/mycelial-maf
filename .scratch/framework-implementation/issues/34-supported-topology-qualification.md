# 34: Qualify supported deployment topologies

Type: task
Status: done
Blocked by: 32, 33
Milestone: M6
PR: [#137](https://github.com/pedrodcp/mycelial-maf/pull/137)
Updated: 2026-12-30

**What to build:** An operator can reproduce the supported development and restricted-Linux deployments and demonstrate collaboration across separately controlled owner boundaries.

## Acceptance criteria

- [x] Run trusted-process functional flows on Linux and macOS with real PostgreSQL/Keycloak, and restricted-worker flows on the qualified Linux x86-64/cgroup v2/systemd profile.
- [x] Demonstrate separate owner management issuers, database credentials/clusters and artifact volumes, including a two-host TLS integration and explicit local-CA development topology.
- [x] Exercise every specified API/SDK/CLI operation, role/profile, pagination/error/command identity/revision contract; network administration has no private owner-management rights.
- [x] Record exact configuration, images, lock, OS/kernel/runtime versions and repeatable startup/diagnostic procedures without embedded credentials.
- [x] Demonstrate bootstrap, migration, draining, backup/restore and operational degraded states; unsupported platform/isolation configurations cannot claim readiness.
- [x] Verify the applicable behaviour through public API/SDK/CLI surfaces or the explicitly scoped compatibility harness, including meaningful denial, race/fault and restart cases for the boundaries introduced here.
- [x] Run applicable formatting, lint, static type, contract and behavioural checks; record exact commands/configuration/results and map tests to the acceptance IDs without claiming later gates have passed.

## Verification scope

Acceptance IDs: A01, A17, A24, A25, A78, A79, A80, A81, A83. This ticket contributes its stated slice of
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

The [validation record](../34-validation.md) has the machines, versions, runs, failures and limits.

- Trusted-process flows pass on Linux x86-64 and on macOS with an Apple processor. An Intel Mac
  is not supported, because a pinned package has no build for it.
- Restricted-worker flows pass on Linux x86-64 with cgroup version 2 and systemd.
- Two owners work together on one host and on two hosts, with separate issuers, databases and
  certificate authorities.
- Each of the 65 published operations has an accepted and a refused real answer. Each SDK method
  and command has a real use. Each of the 13 lists is read past its first page.
- The guides are [host processes](../../../docs/toolchain/host-processes.md),
  [two hosts](../../../docs/toolchain/two-hosts.md) and
  [reference applications](../../../docs/toolchain/reference-applications.md).

This does not measure capacity and does not qualify Windows or ARM64 restricted workers.

## Comments

- 2026-11-05: User approved the 40-ticket breakdown and blocking edges. Published as specified work; implementation has not started.
- 2026-12-28: Started. The restricted-worker flows on Linux x86-64 now run on a standard
  GitHub machine. The [validation record](../34-validation.md) has the result and the
  open parts.
- 2026-12-29: The fixture can run the real services as host processes. The sign-in flows pass on
  a Mac. The worker and two-agent flows pass in this mode on Linux and still need a run on a Mac.
- 2026-12-30: The worker and two-agent flows pass on a Mac. The last check found seven lists that no
  test read past the first page; they have tests now. Done.
