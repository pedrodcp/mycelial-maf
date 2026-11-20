# Next implementation ticket: 2026-11-19

Research snapshot: 2026-11-19 UTC. Read-only GitHub API inspection; no code,
branch, commit, remote tracker or Actions changes. The only repository addition
is this untracked research note. GitHub `develop` was checked twice and remained
[`10152e52f9eada3a8ae8c6adfabb4b20f406482d`](https://github.com/pedrodcp/mycelial-maf/commit/10152e52f9eada3a8ae8c6adfabb4b20f406482d),
committed 2026-11-19 11:41:07 UTC.

## Recommendation

**Finish ticket 55's trusted-process integration and lifecycle acceptance next,
then resume ticket 33.** Ticket 55's implementation merged in PR #37, but its
current acceptance table still leaves the dispatch path and cleanup checks open.
Specifically, `WorkerStore.prepare` / `context` / `run_prepared` have not been
exercised end to end with the real service harness, and stop, deadline expiry and
checkpoint-resume cleanup are not separately tested. The next concrete work is
to exercise those security and lifecycle boundaries on current `develop`, resolve
reproduced failures, and record the result before treating ticket 55 as complete.
The in-memory staging budget already has explicit user approval; it does not
need a new design decision. [Ticket 55 at the inspected commit](https://github.com/pedrodcp/mycelial-maf/blob/10152e52f9eada3a8ae8c6adfabb4b20f406482d/.scratch/framework-implementation/issues/55-worker-artifact-input.md),
[merged PR #37](https://github.com/pedrodcp/mycelial-maf/pull/37).

Ticket 33 is the following feature continuation: install the two provider
handlers, complete the three-agent/two-owner discovery, fallback, approval,
disclosure, execution and validation flow, demonstrate finite and standing goals,
and expose blocked, unverified and uncertain outcomes through the SDK/CLI. Its
merged PR #35 supplies reference logic and independent validators only. The
published blockers are 28, 31, 54 and 55; integration of those PRs does not erase
the unchecked acceptance work in 55. [Ticket 33](https://github.com/pedrodcp/mycelial-maf/blob/10152e52f9eada3a8ae8c6adfabb4b20f406482d/.scratch/framework-implementation/issues/33-reference-application-examples.md),
[PR #35](https://github.com/pedrodcp/mycelial-maf/pull/35),
[approved input proposal and sequence](https://github.com/pedrodcp/mycelial-maf/blob/10152e52f9eada3a8ae8c6adfabb4b20f406482d/.scratch/framework-implementation/33-artifact-input-proposal.md).

**Ticket 56 is a separate, unstarted restricted-worker implementation.** It owns
the bounded mTLS upload path, read-only `/input` staging, launcher disk budgets,
reconciliation and rootless Linux qualification. It is blocked by 55 and is not
a published blocker of 33. It need not precede a trusted-development reference
flow, but restricted execution cannot claim artifact-input support until it is
implemented and qualified. [Ticket 56](https://github.com/pedrodcp/mycelial-maf/blob/10152e52f9eada3a8ae8c6adfabb4b20f406482d/.scratch/framework-implementation/issues/56-restricted-artifact-input.md),
[dependency map](https://github.com/pedrodcp/mycelial-maf/blob/10152e52f9eada3a8ae8c6adfabb4b20f406482d/.scratch/framework-implementation/map.md).

## Latest merged work

PR numbers below are GitHub identifiers, not implementation-ticket numbers.
All listed PRs merged into `develop`.

| PR | Merged at (UTC) | Actual scope |
| --- | --- | --- |
| [#40](https://github.com/pedrodcp/mycelial-maf/pull/40) | 2026-11-19 11:41:07 | Checkpoint state-removal evidence, a slice of ticket 47 item 3; passive restored-authority expiry; concurrent-restore race test. No complete session scope or positive restored work. |
| [#38](https://github.com/pedrodcp/mycelial-maf/pull/38) | 2026-11-18 15:54:30 | Ticket 57: lazy IRI grammar loading and opt-in rootless service fixture. |
| [#37](https://github.com/pedrodcp/mycelial-maf/pull/37) | 2026-11-18 14:31:26 | Ticket 55 trusted-process staging; restricted half split to 56; remaining acceptance above. |
| [#36](https://github.com/pedrodcp/mycelial-maf/pull/36) | 2026-11-18 14:00:10 | Ticket 54: received-artifact ingress, component validated; real-service authority integration pending. |
| [#35](https://github.com/pedrodcp/mycelial-maf/pull/35) | 2026-11-18 13:57:48 | Ticket 33 reference CSV/checksum logic and independent validators, not installed provider flows. |
| [#34](https://github.com/pedrodcp/mycelial-maf/pull/34) | 2026-11-17 20:33:05 | Ticket 32 controlled capability-upgrade slice; migrations, rollback drills and sole-admin recovery split to 51–53. |
| [#33](https://github.com/pedrodcp/mycelial-maf/pull/33) | 2026-11-17 19:44:04 | Ticket 31 conservative quarantine restore, with unresolved broader regression evidence explicit. |

Draft [PR #39](https://github.com/pedrodcp/mycelial-maf/pull/39) was closed
**without merging** at 2026-11-19 09:44:58 UTC. PR #40 explicitly describes itself
as porting the remaining pieces from that superseded continuation branch.
At inspection, the GitHub API returned **0 open PRs** and **0 open non-PR
issues**. The local Markdown tracker remains authoritative; this is not a claim
that all implementation work is complete. [Open PR API](https://api.github.com/repos/pedrodcp/mycelial-maf/pulls?state=open&per_page=100),
[open issue API](https://api.github.com/repos/pedrodcp/mycelial-maf/issues?state=open&per_page=100),
[tracker rules](../../../docs/agents/issue-tracker.md).

## Other unresolved work and dependencies

| Work | Current boundary / dependency |
| --- | --- |
| 54 | Implemented with all component acceptance boxes checked, but real online authority and task checks were doubles at installed seams; full Keycloak/service integration remains to exercise in the 55/33 flow. Received-file recovery capture is explicitly not designed and fails closed under a recovery profile. |
| 41–48 | Independent recovery producer follow-ups after conservative 31. Preserve finished capture slices; 47 now includes checkpoint state-removal evidence from PR #40, but checkpoint continuation, other worker roles/generations and complete session coverage remain open. |
| 49 | Qualified epoch/baseline linkage, latest replay and live reconciliation; blocked by 31 and 41–48. |
| 50 | Positive safe restored fresh work; blocked by 31 and 41–49. Conservative restore keeps fresh work denied. |
| 51 / 53 | Unstarted schema-migration and sole-admin-recovery follow-ups after 32's narrowed upgrade slice. They are alternative frontiers, not blockers of trusted-process reference applications. |
| 52 | Unstarted rollback/forward-repair and drain/migration faults; blocked by 32 and 51. |
| 34–40 | Deployment qualification follows 32 and 33; security/outage/isolation gates 35–37 follow 34; 50-agent measurements 38 follow 35–37; soak 39 follows 38; release evidence 40 follows 39. |

Sources: [54](https://github.com/pedrodcp/mycelial-maf/blob/10152e52f9eada3a8ae8c6adfabb4b20f406482d/.scratch/framework-implementation/issues/54-received-artifact-ingress.md),
[47 including its 2026-11-19 follow-up](https://github.com/pedrodcp/mycelial-maf/blob/10152e52f9eada3a8ae8c6adfabb4b20f406482d/.scratch/framework-implementation/issues/47-recovery-session-capture.md),
[dependency map](https://github.com/pedrodcp/mycelial-maf/blob/10152e52f9eada3a8ae8c6adfabb4b20f406482d/.scratch/framework-implementation/map.md),
[32 scope split](https://github.com/pedrodcp/mycelial-maf/blob/10152e52f9eada3a8ae8c6adfabb4b20f406482d/.scratch/framework-implementation/issues/32-controlled-upgrades-and-admin-recovery.md),
[51](https://github.com/pedrodcp/mycelial-maf/blob/10152e52f9eada3a8ae8c6adfabb4b20f406482d/.scratch/framework-implementation/issues/51-locked-schema-migrations.md),
[52](https://github.com/pedrodcp/mycelial-maf/blob/10152e52f9eada3a8ae8c6adfabb4b20f406482d/.scratch/framework-implementation/issues/52-image-rollback-and-forward-repair.md),
[53](https://github.com/pedrodcp/mycelial-maf/blob/10152e52f9eada3a8ae8c6adfabb4b20f406482d/.scratch/framework-implementation/issues/53-sole-admin-recovery.md),
[34](https://github.com/pedrodcp/mycelial-maf/blob/10152e52f9eada3a8ae8c6adfabb4b20f406482d/.scratch/framework-implementation/issues/34-supported-topology-qualification.md).

## Validation limits, kept separate from implementation priority

- Ticket 57 fixes schema-check startup cost, but still records a worker-harness
  `temporarily_unavailable` after provider restart, a policy re-registration
  `not_found`, and a missing `gnome-keyring` case. Those reports need reproduction
  or resolution where they affect the 55 integration path; no cause is inferred.
  [Ticket 57](https://github.com/pedrodcp/mycelial-maf/blob/10152e52f9eada3a8ae8c6adfabb4b20f406482d/.scratch/framework-implementation/issues/57-schema-check-startup-cost.md).
- PR #40 reports 377 passing tests, 655 explicit skips and one root-user-sensitive
  cleanup-test failure that also reproduced on its baseline. Its integration
  results cover selected modules at different commits, skip a required historical
  image case, and use `MYCELIAL_FIXTURE_AGENT_CPUS=2`. They do not establish
  single-CPU, sandbox, topology, workload or release qualification. [PR #40
  verification](https://github.com/pedrodcp/mycelial-maf/pull/40).
- PR #33's conservative restore evidence passes 14/14, but the original broader
  cohort records 118 passed, 10 failed and 3 errors, with separate serial
  diagnostics of 6 passed and 6 failed. The later merge is not evidence that
  every old regression was fixed; PR #40's selected passes do not prove a complete
  rerun either. [PR #33 evidence](https://github.com/pedrodcp/mycelial-maf/pull/33),
  [PR #40](https://github.com/pedrodcp/mycelial-maf/pull/40).
- Current remote maps retain historical wording: the milestone map says
  implementation has not started, and the implementation map header still calls
  PR #33 an open draft. Their `ready-for-agent` statuses mean specified work.
  Reconcile PR merge metadata with individual execution/acceptance answers;
  do not read those headers as current implementation status. [Milestone map](https://github.com/pedrodcp/mycelial-maf/blob/10152e52f9eada3a8ae8c6adfabb4b20f406482d/.scratch/framework/map.md),
  [implementation map](https://github.com/pedrodcp/mycelial-maf/blob/10152e52f9eada3a8ae8c6adfabb4b20f406482d/.scratch/framework-implementation/map.md).

This research inspected first-party GitHub PR metadata/bodies, develop history,
and the pinned canonical tracker/guide/proposal files. It did not run tests,
audit the complete source diff, qualify a host, or independently verify every
reported pass. No hosted Actions were dispatched. These limits do not prevent
selecting the next dependency-bound task, but they prevent a whole-system or
release-readiness claim.
