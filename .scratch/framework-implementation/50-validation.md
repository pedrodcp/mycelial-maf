# Ticket 50 validation

Ticket [50](issues/50-proven-safe-restore-reenablement.md) and its
[matrix](50-reenablement-matrix.md). All work packages are done.

## Work package 1: the gate (2026-12-30)

The environment is the one of the [ticket 49 validation](49-validation.md). The cases ran one
at a time. This is no reference-host result.

| Command (`pytest -q -s`) and switch | Result |
| --- | --- |
| `test_restore_gate_postgres.py`, `MYCELIAL_SERVICE_INTEGRATION=1` | 8 passed, 42 s |
| `test_services_postgres.py`, same switch | 7 passed, 1 failed (see below) |
| `test_restore_epoch_postgres.py`, `MYCELIAL_RECOVERY_BASELINE_INTEGRATION=1` | 3 passed, 147 s |
| `test_recovery_epoch_postgres.py` and `test_recovery_baseline_postgres.py`, same switch | 4 passed, 174 s |
| `test_control_backup_export_postgres.py`, `MYCELIAL_BACKUP_EXPORT_INTEGRATION=1` | 9 passed, 56 s |
| `test_network_backup_export_postgres.py`, `MYCELIAL_NETWORK_BACKUP_EXPORT_INTEGRATION=1` | 7 passed, 549 s |
| `test_quarantine_restore_postgres.py`, `MYCELIAL_RESTORE_INTEGRATION=1` | 4 passed, 71 s |
| `test_recovery_session_schema_postgres.py`, `MYCELIAL_RECOVERY_SESSION_INTEGRATION=1` | 3 passed, 42 s |

The one failure is `test_hardened_tls_service_and_diagnostics_sdk_cli`. It reads
`/sys/fs/cgroup/pids.max`, which a computer with control groups version 1 does not have. The
required check `service-foundation (services)` runs this case on version 2.

What the gate cases show: an agent without a restore has no gate; each class opens only its
own tables and needs each class below it; a held identity is refused in an open class; the
runtime role can close a class and cannot open one; an ended class is closed; a disable waits
for the present transaction and stops the next one; a job in a closed class can stop but
cannot start or continue.

## Work package 2: the successor (2026-12-30)

The environment is the same. `tests/test_restore_successor.py` has the 19 cases without a database.

| Command (`pytest -q -s`) and switch | Result |
| --- | --- |
| `test_restore_replay_oracle_postgres.py`, `MYCELIAL_RECOVERY_BASELINE_INTEGRATION=1` | 4 passed, 1 failed, 434 s; the failed case passed alone, 125 s (see below) |
| `test_restore_epoch_postgres.py -k lost_source`, same switch | 1 passed, 52 s |
| `test_restore_gate_postgres.py`, `MYCELIAL_SERVICE_INTEGRATION=1` | 9 passed, 39 s |
| `test_control_backup_export_postgres.py`, `MYCELIAL_BACKUP_EXPORT_INTEGRATION=1` | 9 passed, 52 s |
| `test_quarantine_restore_postgres.py`, `MYCELIAL_RESTORE_INTEGRATION=1` | 4 passed, 71 s |

The one failure was in the child case, before the successor rules apply to it. The case expected
the state `accepted` in the goal of the source. The source writes that state in a later step, and
the replay had the same earlier state as the source. The case now compares the two.

What the cases show:

- Each oracle case fills a successor from a replay of real work. No row that a background step
  can start is there: no goal, task, job, message, attempt or action that is open, no enabled
  principal and no active policy. Storage, delivery and capacity usage equal the replay.
- Each held goal, task and job is refused as a new row. Each event of the lost agent is refused
  too, also from a publisher with a new principal.
- An archive that is newer than the end of a task brings the whole group: request, task, jobs,
  history and messages, with nothing held. The copy is read back and compared.
- After a real source loss in the second epoch, the full path fills the successor from the real
  quarantine database. A different owner, and a second fill, are refused. The service role has no
  right on the new database.

Limits: work that ended after the baseline mostly stays in quarantine, because custody holds no
proof for each of its rows. A held job keeps its place in the capacity. No command frees it.

## Work package 3: the link (2026-12-30)

The environment is the same. `tests/test_restore_successor_link.py` has 13 cases without a database.

| Command (`pytest -q -s`) and switch | Result |
| --- | --- |
| `test_restore_epoch_postgres.py -k lost_source`, `MYCELIAL_RECOVERY_BASELINE_INTEGRATION=1` | 1 passed, 85 s |
| `test_recovery_journal_custody.py`, `MYCELIAL_RECOVERY_JOURNAL_INTEGRATION=1` | 7 passed, 128 s |

What the case shows, after a real source loss in the second epoch:

- The source stops while one storage charge is open. The successor starts with the signed total
  of that charge. Before the link, a new charge is refused. After the link, it is accepted.
- The third epoch opens with the successor as its baseline. A rollover without a new key for
  each producer is refused. The key of the lost agent is refused in the new epoch.
- The new epoch covers `accounting`, `action`, `child`, `delivery`, `fencing` and `session`. A
  trial with the profiles of the two operators covers all eight scopes.
- The new service is refused without a report of its disk, and without each of its profiles.
  Then it takes the coordinator lease, and its generation is one more than the last of the source.

Limits: the lost agent had no policy and no work, and no complete service process was started. Work
package 5 does this through the SDK, the API and the commands.

## Work package 4: the commands and the watcher (2026-12-30)

The environment is the same.

| Command (`pytest -q -s`) and switch | Result |
| --- | --- |
| `test_restore_gate_postgres.py`, `MYCELIAL_SERVICE_INTEGRATION=1` | 13 passed, 1 failed, 50 s; the failed case passed after a repair of the case, 41 s |
| `test_restore_epoch_postgres.py -k lost_source`, `MYCELIAL_RECOVERY_BASELINE_INTEGRATION=1` | 1 passed, 78 s |
| `test_broker_postgres.py`, `MYCELIAL_BROKER_INTEGRATION=1` | 24 passed, 106 s |
| `test_disclosure_broker_postgres.py`, `MYCELIAL_DISCLOSURE_INTEGRATION=1` | 6 passed, 119 s |
| `test_workers_postgres.py -k "closed_class or runtime_loss"`, `MYCELIAL_WORKER_INTEGRATION=1` | 2 passed, 145 s |
| `test_recovery_child_requester_postgres.py`, `MYCELIAL_RECOVERY_CHILD_INTEGRATION=1` | 2 passed, 275 s |

What the cases show:

- `prepare`, `link`, `activate`, `principal`, `disable` and `status` run as real commands after a
  real source loss. A wrong restore ID, a second activation and an unknown principal are refused.
- `enable` refuses an old or a different epoch, an old head, another stream, a scope without
  coverage, a closed class below it, an open charge, no active policy, no owner, no answer of the
  network or the launcher, an old revision and a time of more than 30 days.
- The watcher closes the exact classes that need a failed dependency, at once or after 60 s.
- A class that closes after a claim stops the external action before it is sent, stops the next
  part of a disclosure, and stops a running worker. A later open class gives no claim back.

Limits: in these cases, `enable` and the watcher get the answers of custody, the network and the
launcher from a test object. Work package 5 uses the real services.

## Work package 5, first part: new work for another agent (2026-12-30)

The environment is the same, with 4 processors for each service.

| Command (`pytest -q -s`) and switch | Result |
| --- | --- |
| `test_restore_new_work_postgres.py`, `MYCELIAL_RESTORE_NEW_WORK_INTEGRATION=1` | 1 passed, 233 s |
| `test_restore_gate_postgres.py -k opens_only_with`, `MYCELIAL_SERVICE_INTEGRATION=1` | 1 passed, 44 s |
| `test_restore_epoch_postgres.py`, `MYCELIAL_RECOVERY_BASELINE_INTEGRATION=1` | 3 passed, 172 s |
| `test_restore_successor.py`, `test_restore_successor_link.py` | 39 passed |

What the case shows. Two agents, the network service, the identity service and the custodian are
real. One agent does a task with a worker, and then its database is dropped. The real commands
build it again on a new PostgreSQL computer with a new disk.

- With no class open, the owner and the other agent read the finished task, its request and its
  receipt. A repeat of the old message gets the first receipt. The result content is expired.
- A new message is refused, and `goals`, `exchange` and `execute` do not open too early.
- The owner gives new rules, new limits and a new worker version. An old definition is refused.
- After `configure`, `goals`, `exchange` and `execute`, the other agent sends a new task, a worker
  does it, and the owner reads the result.
- A restart keeps the open classes. `disable goals` closes `exchange` and `execute` too, new work
  stops, and all history stays readable.

Faults that the case found, all repaired:

- The guide started the agent before a principal was enabled, and the service refuses that.
- The finished tasks were not readable, because their receipts are not in the new database.
- Copied tasks, allocations, recovery decisions, deletion reports and membership observations had
  missing fields or a reason that the service does not know. Copied activations had a time in a
  form that the contract refuses.
- `goals` opened when the copied limits were revoked, and then each new task failed.

Not proven in this part: `disclose`, `delegate` and `external`, a goal of the restored agent and a
second restore. The next part proves them.

## Work package 5, second part: a new goal, an outside action and a second loss (2026-12-30)

The environment is the same. The image also prints each internal fault; the product code in it
is the same.

| Command (`pytest -q -s`) and switch | Result |
| --- | --- |
| `test_restore_new_work_postgres.py -k root_starts`, `MYCELIAL_RESTORE_NEW_WORK_INTEGRATION=1` | 1 passed, 331 s |
| `test_restore_new_work_postgres.py -k rebuilt_provider`, the same switch | 1 passed, 362 s |
| `test_restore_epoch_postgres.py -k lost_source`, `MYCELIAL_RECOVERY_BASELINE_INTEGRATION=1` | 1 passed, 85 s |
| `test_restore_gate_postgres.py`, `MYCELIAL_SERVICE_INTEGRATION=1` | 14 passed, 44 s |
| `test_restore_successor.py` | 28 passed |

What the first case shows. The agent that owns the goals is lost with one closed goal, one goal
with accepted work and one more open goal.

- The two open goals and their work stay in quarantine. The closed goal is readable.
- A goal with a held identity is refused, also when `goals` is open. A new goal starts.
- Work for another agent is refused until `exchange`, `execute`, `disclose` and `delegate` are
  open. Then the other agent accepts it, and the goal counts one request.
- An action on another server is refused before `external` opens. After that, the server gets it
  once. A repeat gives the first answer and sends nothing. After `disable`, a new action is refused.
- When the owner replaces the policy, `goals` and each class that needs it close.
- When the custodian stops, `enable` is refused and each open class closes. When it returns, no
  class opens before the operator enables it again.

What the second case adds. The rebuilt agent does new work and is lost too.

- `prepare`, `link` and `activate` run again. Work that ended after the last baseline is held, and
  a repeat of its message is refused. The finished work from before the first loss is readable.
- The clean-up has no body to examine for a copied record.
- The owner gives new definitions, and the agent does a new task for the other agent.

Faults that the cases found, all repaired:

- `prepare` failed when a retained content was copied and its original was held.
- The size of the copied sign-in proofs was not counted. After their end, the clean-up made the
  counter negative, and the agent refused each sign-in.
- One open message held the finished messages of the same sender.
- After a second loss, no command showed the revision that the owner needs to activate a policy.
  `mycelial restore status` shows it now.

Limits:

- All work of one goal stays together. One open request of a goal thus holds the finished work of
  the same goal.
- Each open intent keeps space in custody for its end, also after the loss. The second case
  needs a custodian with more than 64 MiB. An operator must plan this space.
- The refusals for a session scope without coverage, a missing launcher and a withdrawn
  membership use a test object for these answers (work package 4). The custodian, the policy and
  the other server are real here.

## Work package 6: the review and its corrections (2026-12-30)

The [review](reviews/50-standards-spec-review.md) has the findings. The environment is the same.

| Command (`pytest -q -s`) and switch | Result |
| --- | --- |
| `test_restore_gate_postgres.py`, `MYCELIAL_SERVICE_INTEGRATION=1` | 15 passed, 52 s |
| `test_decisions_postgres.py`, `MYCELIAL_DECISION_INTEGRATION=1` | 10 passed, 2 skipped, 1 failed, 67 s; the failed case passed after its correction, 47 s |
| `test_restore_new_work_postgres.py -k root_starts`, `MYCELIAL_RESTORE_NEW_WORK_INTEGRATION=1` | 1 passed, 336 s |
| `test_restore_new_work_postgres.py -k rebuilt_provider`, the same switch | 1 passed, 383 s |
| `test_restore_epoch_postgres.py -k lost_source`, `MYCELIAL_RECOVERY_BASELINE_INTEGRATION=1` | 1 passed, 82 s |

The two skipped cases need the rootless engine. The `root_starts` case failed one time before these
corrections: its first request, before the loss, got no clear answer in time. The next run passed.

The new cases show:

- An `enable` that runs at the same time as a `disable` is refused, for the same class and for a
  class that it needs. A `disable` also closes a class that a present `enable` adds.
- `disable` waits longer than 1 s for work that already passed the check.
- A decision worker of a restored agent stops when `execute` closes.
- A principal needs the confirmation of new credentials. The classes close when no owner can
  sign in.

## Assurance map

This is evidence for a part of each criterion. It declares no later gate as passed.

| Criterion | What ticket 50 adds | Still open elsewhere |
| --- | --- | --- |
| A55 | A rebuilt agent never starts an old job or action again. New work needs a new identity, a present policy and an open class. | [Ticket 36](issues/36-concurrency-outage-recovery-qualification.md) |
| A77 | The archive has no bodies, and the new database gets none. Missing evidence holds the work. A stale head, epoch or policy gives no authority. | [Ticket 36](issues/36-concurrency-outage-recovery-qualification.md) |
| A82 | A restore is explicit, fenced by the epoch and limited in time. Usage never goes down, and later effects stay held. | [Ticket 36](issues/36-concurrency-outage-recovery-qualification.md) |
