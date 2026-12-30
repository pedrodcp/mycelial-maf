# Ticket 49 validation

Ticket [49](issues/49-recovery-epoch-linkage-and-reconciliation.md) and its
[matrix](49-epoch-matrix.md). All work packages except the archive are
built. No restored operation is enabled.

## Environment

A 4-CPU cloud container with real PostgreSQL, Keycloak and custody containers, as in the
[ticket 46 recipe](46-validation.md). Common variables:
`MYCELIAL_SERVICE_IMAGE=mycelial-service-compat:local`,
`MYCELIAL_FIXTURE_DATABASE_MIB=512`, `MYCELIAL_FIXTURE_AGENT_CPUS=2` and
`MYCELIAL_AGE_BINARY`. The cases run one at a time. This is no reference-host result.

## Installed results (2026-12-29 and 2026-12-30)

| Command (`pytest -q -s`) and switch | Result |
| --- | --- |
| `test_restore_epoch_postgres.py`, `MYCELIAL_RECOVERY_BASELINE_INTEGRATION=1` | 3 passed, 156 s |
| `test_recovery_epoch_postgres.py`, same switch | 2 passed (the two cases ran apart) |
| `test_recovery_authority_observations_postgres.py`, `MYCELIAL_RECOVERY_AUTHORITY_INTEGRATION=1` | 1 passed, 134 s |
| `test_recovery_policy_authority_postgres.py`, same switch | 2 passed, 88 s |
| `test_recovery_journal_custody.py`, `MYCELIAL_RECOVERY_JOURNAL_INTEGRATION=1` | 7 passed, 133 s |
| `test_recovery_session_decisions_postgres.py -k degrade`, `MYCELIAL_RECOVERY_SESSION_INTEGRATION=1` | 1 passed, 29 s |
| `test_restore_replay_oracle_postgres.py`, `MYCELIAL_RECOVERY_BASELINE_INTEGRATION=1` | 2 passed |
| `test_recovery_delivery_ingest_postgres.py -k keeps_its_slot`, `MYCELIAL_RECOVERY_DELIVERY_INTEGRATION=1` | 1 passed, 59 s |
| `test_recovery_session_continuation_postgres.py -k "closed_gap or reconciled_stop"`, `MYCELIAL_RECOVERY_SESSION_INTEGRATION=1` | 2 passed |
| `test_recovery_worker_reconcile_postgres.py -k closed_gap`, `MYCELIAL_RECOVERY_WORKER_RECONCILE_INTEGRATION=1` | 1 passed, 114 s |
| `test_restore_reconciliation_postgres.py -k current_approval`, `MYCELIAL_RESTORE_RECONCILIATION_INTEGRATION=1` | 1 passed, 59 s |
| `test_restore_reconciliation_postgres.py -k direct`, same switch | 1 passed, 7 s |
| `test_recovery_accepted_reconciliation_postgres.py -k "independently and retry"`, `MYCELIAL_RECOVERY_ACCEPTED_RECONCILIATION_INTEGRATION=1` | 1 passed, 188 s |
| `test_restore_membership_postgres.py`, `MYCELIAL_RECOVERY_MEMBERSHIP_REPLAY_INTEGRATION=1` | 1 passed, 56 s |

## Loss of a source in its second epoch

`test_restore_epoch_postgres.py` makes an archive in epoch 1, does a planned stop, fences
two more generations in epoch 2 and then destroys the database volume.

| Measure | Value | What it covers |
| --- | --- | --- |
| Acknowledged control records lost | 0 | the last fence is in the rebuilt state |
| Control RPO | 0.596 s | from the last acknowledged change to the end of the volume loss |
| Read-only RTO | 5.237 s | custody restart, archive import in a new target, projection |
| Live membership check | 0.312 s | measured apart, in the reconciliation test, for two members |

The database is almost empty, so these times show the method and not a full-size agent.

| Fault | Result |
| --- | --- |
| Source writes while a projection reads custody | the projection has one of the two valid generations |
| Failed commit of the target projection | refused; a later try gives the same root |
| Another epoch, head, floor or authority in the reader profile | refused by the target (`restore_journal_identity_mismatch`) |
| Missing or changed baseline file in custody | refused; the accepted projection stays |
| Custody down during a coverage report | the report fails, stays due, and is recorded once later |

The changed profiles are refused by the binding of an existing target. The refusals in the
journal reader itself have unit tests only.

## Replay compared with the source

`tools/replay_oracle_fixture.py` registers a baseline, lets the real source work, and then
exports the source again as an oracle. It runs the installed projection and compares every
row and column. For routed, expired and waiting events, all states, counters, publisher
places and quotas are equal. The differences are private sender names, lease times, the time
of a pressure sample, and one limit:

- **Limit.** An event that woke a goal is restored as processed, but the new check of the goal
  (`goal_evaluations`, `goal_events`) has no record and is absent. Nothing wrong can run, but
  ticket 50 must check such goals again before it enables them.

For goals and plans (submit, plan, hold a step, release a step, suspend), each budget, revision,
lifecycle, deadline and step hold is equal. Custody does not hold these facts:

- The current plan of a goal, and the type, priority and check references of a goal that is
  newer than the baseline. Such a goal cannot run without them.
- The input artifact and the name of a step, the method references and condition inputs of a
  plan, and the plan body.
- The IDs of owner commands after the baseline. A repeated goal command is still refused: the
  goal ID exists, or its revision moved.

For a task with two jobs (launch, checkpoint, stop, continue, finish, with budget records on),
the lifecycle, revisions, generations, deadlines, stop evidence and checkpoint digests are equal.
A restored session is revoked, and the digest of its channel token does not come back. The
differences that ticket 50 must know:

- **The queue place and the capacity of a continued job stay held.** The record of the
  continuation has no request ID, and a copy cannot prove that the place is free. The owner frees
  it after a check. The copy can only start less work than the source, never more.
- The body of a result, the text of a recovery decision, and descriptive fields (handler,
  contract, launch profile, supervisor name) are absent.
- The time of the last task update can be older than the source, because a job change signs the
  revision of the task but not that time.
- The storage total leaves out sign-in proofs, which live only for minutes.

For child work there are three cases: an accepted request, a goal that stops before its request is
sent, and a delegated child that its cancelled parent stops (in
`test_recovery_child_delegation_postgres.py`). Attempts, claims, counters, clocks, stop messages,
the parent binding and the confirmed end of the child are equal. The differences:

- **A stopped goal.** The close of the goal has no record for its search, so the search stays open
  in the copy. The recorded withdrawal refuses a later send. The budget unit stays held, because
  its close also has no record in this case.
- **The queue place** of a cancelled task stays held when budget records are off.
- **Owner settings.** Revocation records are off in these cases, so a policy that is newer than the
  baseline has no record, and the copy shows the older policy as the active one. Ticket 50 must
  require the current policy before it enables work. With revocation records on, the replay ends
  the replaced policy (unit tests only).
- A replay of planning needs budget records. Without them the restore refuses the goal.
- Approvals and disclosures need action records. Without them they are absent.
- Provider rotation, sign-in proofs and descriptive terms are absent. Each membership that is not
  signed as current is blocked.

The accepted request also found a fault, now corrected. Preparation adds the budget unit to the
message and so changes its digest once. The replay called that a conflict and refused each restore
with a request that is newer than the baseline. The digest is now fixed from the prepared state on.

The comparison of workers found another fault, now corrected. With budget records on, a task's
input and its result used one charge ID, because both records have the task ID. Custody refused
the second charge, so a job that finished its work was recorded as lost. In the code, a broker action and its
result have the same clash (unit test only). Each kind of record now has its own charge ID.

## Outage and planned stop in one case

`test_a_planned_stop_ends_the_gap_of_a_real_custody_outage` stops custody while an event expires.
The agent records a gap and keeps the queue place. When custody is back, the agent signs the
missed expiry and releases the place once. The planned stop then closes that one gap, covers the
delivery scope again and opens epoch 2, where the next event has its own signed records. Only the
planned removals of data that did not expire yet stay open across the stop.

## Corrections after the independent review

Three real cases show the corrections. A member that was blocked while custody was away is
permitted again by a live check after the planned stop. Limits that were revoked without custody
can be activated again after the stop. A source whose old proposal was installed after a release
gets a new baseline and moves from epoch 3 to epoch 5. Unit tests on the real custodian cover the
lost files of an open epoch, a boundary record without its anchor, and a partial opening.

## Not covered yet

- The answers of an adapter, an original owner and the provider of a child request in the live
  checks: local stand-ins. One installed case asks a real provider about a held unit
  (`test_recovery_accepted_reconciliation_postgres.py`).
- Gaps of expired events without a signed receipt. They stay open and deny.
- The archive of closed epochs, which is [ticket 67](issues/67-archive-closed-epochs.md).

The [Standards and Spec review](reviews/49-standards-spec-review.md) has no open finding.
