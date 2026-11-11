# Ticket 23 component qualification observations

All original failed command output is retained under `evidence/23`. These are
component tests on the existing 4-CPU/6-GiB/32-GiB Ubuntu ARM64 compatibility VM,
not release, reference-workload, isolation or performance qualification.

- `01-red.log`: importing the proposed outcome module fails before implementation.
- Early strict-type failures are retained. Fixes are explicit typing of synthetic
  fixtures and SDK response expectations; no checks were disabled.
- `04-linux.log`: the original default two-second composite assessment did not
  establish achievement. Its precise timing cause is unconfirmed. The explicit
  owner-selected ten-second composite window passes (`09-linux.log`); defaults
  remain unchanged and their performance is not qualified.
- `14-linux.log`: a synthetic finite-deadline submission used a noncanonical
  `+00:00` timestamp. The public schema correctly rejected it; fixtures use `Z`.
- `16-linux-matrix.log`: the first full outcome matrix passed 16 cases; the work
  fixture then rejected an omitted `candidates` configuration. The original
  outcomes predate the final independent terminal-failure precedence correction;
  the final matrix must cover the corrected implementation.
- `20-linux-matrix.log` and `22-linux-matrix.log`: unsent-control assertions expected
  an internal store fault name. The SDK intentionally maps HTTP 409 to `conflict`.
  Corrected assertions retain that public contract; this was not evidence of a
  revision-CAS bug.
- `25-linux-matrix.log`: the actual worker path exposed `run_prepared` changing
  execution observation without advancing task revision. The related provider
  transition now increments revision; consumers still reject changed task core
  at equal revision. Older concurrent snapshots are ignored, preserving newer
  cessation evidence. The explicit-cancel case holds an actual authenticated
  earlier snapshot until after a newer confirmed stop is retained.
- `28-linux-work.log`: unsent, achieved and suspended worker cases passed; the
  next case correctly hit the planner's running-task guard. Those cases shared
  an authority database and intentionally supplied no requester validation, so
  accepted operations retained planning capacity. The work matrix now creates
  an independent authority fixture per case. It neither invents validation nor
  changes capacity limits nor deletes uncertain work to make room.

New tests also cover lost acceptance during suspension and durable cancellation
through provider outage/controller restart. Stop intent remains separate from
actual or unknown provider/descendant cessation and completed external effects.

- `33-native-build.log`: the default uv cache was outside sandbox write access.
  `40-native-build.log` uses the workspace cache and builds successfully. The
  manifest command succeeding afterward did not establish success of the first
  build; both command outputs are retained independently.
- `39-linux-faults.log`: real delayed task snapshots and outage/restart cases
  passed. The original acceptance-race harness did not reach its thread pause
  within 25 seconds. `41-linux-race.log` retains a diagnostic timeout; its precise
  scheduling cause is unconfirmed. The replacement client consumes the actual
  authenticated acceptance and deliberately drops that reply as a transport
  fault, without thread scheduling or substituting decision data. Final outcome
  is recorded in the subsequent report.
- `43-linux-race.log`: dropping the actual acceptance reply exposed a real state
  bug: a root control row created before dispatch retained `requestState=not_sent`
  after its attempt had a durable dispatch claim. Withdrawal used the claim, but
  cancellation could be omitted by the stale request state. `b5b0081` refreshes
  early local observations from the current attempt before owner reads/closure.
  The regression now explicitly materializes that record before actual allocation
  and tests both owner suspension and cancellation, including late acceptance
  and unchanged cumulative usage. This supersedes the earlier runtime source.

- `48-linux-final.log` / `linux/48-work-final.xml`: all 16 final outcome cases
  passed, followed by five worker cases. The expiry fixture's 12-second original
  deadline elapsed during policy/method registration, before planning; the actual
  `goal_stopped` denial was correct. Fixture-only `87df3bc` moves submission after
  provisioning and selects an explicit 30-second finite deadline with longer work.
  The original failed report remains; only the expiry node is rerun, and final
  aggregation records both reports without synthesizing replacement XML.

- `51-linux-remaining.log` / `linux/51-expiry.xml`: the 30-second original goal
  expired during broker disclosure before acceptance; cleanup additionally saw a
  temporary service transport error. Subsequent inspection found 16 GiB free disk,
  about 4.7 GiB available RAM and only the pre-existing containers running. No
  precise cause is claimed for the transport delay. Fixture-only `67dde90` uses
  an original 90-second goal deadline and longer unfinished work, preserving all
  admission/deadline checks and runtime settings.

- `53-linux-remaining.log`: the real 90-second expiry case passes. The following
  explicit-cancel test stopped polling on `taskLifecycle=completed` while stopping
  remained unconfirmed. Fixture-only `715dc17` waits for confirmed cessation in
  cancellation cases; achievement/suspension still wait for normal completion.
  Its delayed real snapshot remains bounded at 120 seconds and always releases
  in cleanup. No production stopping rule changed.

- `55-linux-after-faults.log` / `linux/55-faults-final.xml`: the corrected test did
  not reach its stopping race. PostgreSQL terminated an idle transaction during
  `PlanningStore.dispatch`; no timeout or security setting was relaxed. The final
  driver keeps the Mac awake only for its command lifetime and runs independent
  regression/quality cohorts regardless of another cohort's failure. Host sleep
  or scheduling is not asserted as a proven cause of the timeout.

- `56-linux-independent.log` / original `23-regression.xml`: 12 reassessment/peer
  regressions passed; the existing plan-to-work case found a real over-broad guard.
  A suspended then resumed goal could not authorise its existing repeat-safe retry
  because the original request remained closed. Runtime `711777b` exempts only the
  old-attempt retry-authorisation phase: a distinct request/unit must still pass
  all current dispatch, safety, policy, approval, deadline and budget checks.
  Sending or allocating again for the original request remains denied. Both review
  axes found zero residual issues. Passing prior cases are retained; the failed
  case and not-yet-run regression tail are selected on the corrected runtime.
