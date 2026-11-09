# Ticket 14 independent code review

User-confirmed fixed point: `8eb7da44a4230f3c33fca448b8ed1e9e0438760f`.
Command: `git diff 8eb7da44a4230f3c33fca448b8ed1e9e0438760f...HEAD`.
Separate fresh-context Standards and Spec reviewers inspected the committed diff.

## Standards

Initial `d478143`: one P1 documented input-validation violation. An object-valued
staged `artifactId` raised an uncaught `AttributeError` rather than failing the job.
The real-process regression reproduced it. Explicit field-type, digest and UUID
checks now convert malformed input to `ServiceFault`; a service integration case
also verifies continued task inspection after the malformed result.

Re-review at `4a91a6401eaadf37f76828a2bdc24c9d852dfb1e`: **zero residual hard
Standards findings**. The reviewer independently checked object, array, integer,
null and malformed-string IDs. An initial optional private-helper coupling comment
was withdrawn: shared transaction ownership is deliberate, and forwarding wrappers
would not improve this boundary.

## Spec

Initial `d478143`: one P2 aggregate staging defect. Per-file bounds allowed two
9 MiB files to consume more than the job's storage allowance. The real-process
regression reproduced successful excess allocation. The implementation now
serializes aggregate accounting with a nonblocking cross-process file lock and
reclaims consumed channel staging files.

Re-review at `4a91a6401eaadf37f76828a2bdc24c9d852dfb1e`: **zero residual confirmed
Spec findings**. The reviewer independently ran all 19 focused process/SDK tests:
19 passed in 44.08 seconds. Owner result routes match the approved API; later peer
artifact transport is not treated as a missing requirement of this ticket's slice.

Both reviewers explicitly distinguish source review/local focused tests from
Linux component and release qualification. Final qualification evidence is recorded
separately; this report does not claim restricted Linux isolation or release readiness.

## Qualification-only follow-up

- Spec reviewer inspected the `bf54c48` test change to a real HTTPS effect ledger:
  no new concern. It verifies a broker-held synthetic credential and one observed
  external effect; it does not establish retry safety or exactly-once execution.
- Standards reviewer inspected the `caefeea` fixture-resource correction after
  Docker confirmed OOMKilled/exit137: no concern. Only worker-enabled fixtures
  receive the combined process allowance; ordinary service and worker-wrapper
  limits remain intact. No runtime implementation changed after `4a91a64`.

## Cold-start lock regression

Linux fault testing found a reproducible HTTP 503 before runtime termination. Safe
probes identified `replay_store_unavailable`, SQLSTATE `57014`, on the global
`storage_usage` lock. A cold schema helper took 1.021 seconds, crossing the one-second
control-query budget. `require_definition` revalidated already-registered immutable
schemas while holding that lock after restart.

At `c1b0300`, immutable reads retain exact digest, bounded shape, owner and current
activation/revocation checks while omitting the repeated schema subprocess.
Registration and activation still fully validate application schemas, and worker
input/output instance checks remain independent. The existing real cold-start
runtime-loss test catches this without added retries or relaxed deadlines.
Both independent reviewers report **zero new Standards or Spec concerns** in the
fix. Temporary diagnostic probes and test log dumping have been removed.

## Linux pipe-close regression

After all 174 real Linux integrations passed at `c1b0300`, the default Linux
process suite reproduced `BrokenPipeError` when closing buffered input to a
deadline-killed supervisor. The existing non-reading-worker test is the regression.
At `2b6f3ba`, cleanup catches only that input-close error and continues the unchanged
wait/termination/unknown-stop checks. A broken pipe is never treated as stopping
evidence. Both reviewers report **zero new Standards or Spec concerns**.
Only this worker cleanup module differs from the complete integration baseline;
the affected seven-case worker cohort and full macOS/Linux quality suites were
selected for final revalidation.
