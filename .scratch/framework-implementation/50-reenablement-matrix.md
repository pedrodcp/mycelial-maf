# Restore re-enablement matrix

Ticket [50](issues/50-proven-safe-restore-reenablement.md) starts from `e32ebe2`.
This file is the design step (exit criterion 1), corrected after the
[independent review](reviews/50-standards-spec-review.md). All work packages have code. Status:
**The owner chose Q1 on 2026-12-30** (section 9): only new work. The code does this. The other choices are
recommendations of the author.
The basis is [ADR 0002](../../docs/adr/0002-independent-recovery-evidence.md), the
[epoch matrix](49-epoch-matrix.md) and the limits in [its validation](49-validation.md).

## 1. What the code has now

- A restore target is a private database with only a `quarantine` schema. Its constraints
  keep `ready`, `dispatchAllowed` and `egressAllowed` false. No service can start on it.
- The projection has the latest signed state for each archived family. The live checks
  record `confirmed`, `contradicted` or `unavailable` for memberships, stopped jobs,
  children, allocations, effects and configuration copies.
- The archived families have the same names and columns as the tables of a service. A
  comparison with schema `0104_deletion_coverage` found only four families with a required
  column that is not in the archive: `membership_observations.reason_code`,
  `identity_revocations.reason_code`, `observations.record` and
  `retention_quarantine.reason`. Three tables refer to `payload.deliveries`, whose body can
  be empty.
- `epoch_seal` can leave an open intent unresolved. The next epoch can start from any fenced
  baseline of the same authority that the custodian operator registers.

## 2. The method: a successor database

The quarantine target stays as it is, and stays read-only. The operator builds a new,
empty service database for the same agent ID: the **successor**. It gets only rows that are
proven closed, all usage, and a list of held identities.

| Source of a row | In the successor |
| --- | --- |
| Closed group: the root and each row joined to it are terminal, and no open intent names them | Copied with the same IDs, revisions, clocks and digests. Bodies are empty. |
| Open or unproven group | Not copied. Each ID goes to `control.restored_holds`. The row stays readable in quarantine. |
| Open intent in custody | Each ID that it names goes to `control.restored_holds`. |
| Usage, reservations, counters, queue places, capacity of tasks | Copied at the projected value. Never lower. A held row keeps its charge. |
| Places of decision jobs, and of open goals (D5) | Counted again from the rows of the successor |
| Denials, revocations, blocks, tombstones, deletion reports, quarantine | Copied. A reason that the archive does not have becomes the fixed text `restored`. |
| Worker sessions, grants, approvals that are not consumed | Not copied. Their IDs are held. |
| Sign-in proofs that were already used | Copied, so that each one stays refused |
| Principals | Copied with `enabled=false` (section 4). |
| Policy and other activations | Copied as history. No activation slot is active. |
| Coordinator | The projected generation, without a holder. The first claim uses a higher one. |

Why held work stays out of the service tables: the background steps (`work.poll`,
`workers.poll`, `goal_tracker.poll`, `coordinator.poll`) select rows from these tables. A row
that is absent cannot be started by a step that someone forgot to change. A row that is only
marked can.

A held ID is not a free ID. A trigger on each root table refuses an insert with a held ID
(`restored_identity_held`). So an old goal, message, request, action, allocation or approval
can never be used again as if it were new.

## 3. States

| State | Meaning | Work |
| --- | --- | --- |
| `quarantined` | The restore target of ticket 31 to 49 | none |
| `prepared` | The successor is filled in one transaction and accepts no connection | none |
| `linked` | The old epoch is sealed; the next epoch has the successor as its baseline | none |
| `active` | The successor accepts the service. No class is enabled | reads, and actions that only stop or deny |
| `enabled` | One class has a current enablement row | that class |
| `requarantined` | The check of a class failed, its time ended, or the operator disabled it | as `active` |

Transitions and their evidence:

| ID | From, to | Required evidence | If interrupted |
| --- | --- | --- | --- |
| R1 | `quarantined` to `prepared` | The projection agrees with the accepted head. A live checkpoint has the same head. Baseline, epoch and scopes are qualified. | The transaction rolls back. A new, empty database is necessary. |
| R2 | `prepared` to `linked` | A fenced baseline of the successor, `epoch rollover` with no aborted intent from absence (one exception: package 3 in section 10), and the exact last checkpoint revision | As in ticket 49: the old epoch is sealed, and no epoch accepts records until E4. |
| R3 | `linked` to `active` | The profile pins of the new epoch, a new service key and certificate, and new client credentials | Startup refuses. |
| R4 | `active` to `enabled` | Section 5, for one class, by an operator command | No row, no class. |
| R5 | `enabled` to `requarantined` | None. A stop never needs proof. | The row stays disabled. |

After R2 the old source cannot continue: custody refuses each record in the sealed epoch, and
a mandatory change needs a record first. **R2 cannot be undone.** The command names the
authority, the epoch and the head, and requires the operator to type the restore ID.

If one record arrives between R1 and R2, the head differs and R2 refuses. The operator then
projects again and makes a new successor.

## 4. Identity, keys and policy

- No archive row gives access. Each principal starts disabled.
- The operator enables one principal at a time and confirms that it has a new secret at its
  identity provider. This database never has the secret, thus it cannot examine that. A client
  in `identity_revocations` is always refused.
- The service has a new TLS key and a new custody signing key. The registry revokes the old
  custody key at R2.
- Membership is read live from the network service before R4, and then with the present 5 s
  rule. A restored block stays until a newer signed observation permits the member.
- The owner must register and activate the policy again after R3. The copy can show an older
  policy as active, so a restored activation is history only. The new policy cannot increase
  a ceiling, deadline or retention time of a restored row.

## 5. Conditions for a class

Each enablement row has: class, revision, operator revision, epoch, accepted head, projection
root, policy digest, evidence digest, start time and end time. The longest time is 30 days.
The default is 24 hours. A renewal does all checks again.

| Class | Scopes that must be covered and qualified | Other evidence at R4 and at run time |
| --- | --- | --- |
| `configure` | `revocation`, `deletion` | enabled owner principal; storage not in quarantine |
| `goals` | `configure` and `accounting`, `fencing`, `action` | active policy made after R3, and active limits when the lost agent had its own; no unknown quota state |
| `exchange` | `goals` and `delivery`, `revocation` | live approved membership of this agent and of the sender; event source registered again |
| `execute` | `goals` and `session`, `child` | launcher answers; each restored job is confirmed as stopped, or its capacity stays held and other capacity is free |
| `delegate` | `execute`, `disclose` | live membership of the provider; each held child keeps its unit |
| `external` | `goals` and `action` | new approval after R3; each unknown effect stays held with its charge |
| `disclose` | `exchange` and `deletion`, `action` | content that is newer than R3; its deadline is known |

A class needs each class named in its row. A failure in one class does not stop a class that
does not name it.

## 6. The 65 operations

"Old" means an identity from before the restore. "New" means an identity made after R3. A
held old identity always gives `restored_identity_held` (409). An old body that is not in the
archive gives the present `content unavailable` answer. Each write also needs all
present checks; the class adds a condition and removes none.

| Class | Operations | Old identity | New identity |
| --- | --- | --- | --- |
| Read, from `active` | `listOwnerGoals`, `readGoal`, `readGoalPlan`, `listGoalWork`, `listOwnerTasks`, `readOwnerTask`, `readTaskScheduling`, `ownerTaskRecovery`, `ownerTaskChildren`, `listOwnerApprovals`, `readApproval`, `readOwnerReceipt`, `listOwnerActivations`, `readDefinition`, `listOwnerObservations`, `readObservation`, `listOwnerPerformance`, `listOwnerValidations`, `readValidation`, `readDiagnostics`, `readOwnerCapacity`, `readRetentionStatus`, `previewRetentionCleanup`, `listDeletionReports`, `readDeletion` | closed: record without bodies | yes |
| Read a body, from `active` | `readOwnerResult`, `readArtifactOwner`, `downloadArtifactOwner` | metadata only | yes |
| `configure` | `registerDefinition`, `activateDefinition` | no: the body is not in the backup, so the owner registers a new version | yes |
| `goals` | `submitGoal`, `declareArtifactOwner`, `uploadArtifactOwner` | no | yes |
| None at the entry; the database gates what a command starts | `commandGoal`, `commandTask`, `commandGoalWork`, `commandApproval` | no | yes |
| None at the entry; the database gates a new request | `receiveMessage`, because it also brings the cancellation of a task | a repeat of a closed message gets its first receipt | yes |
| `exchange` | `ingestEvent`, `ingestOwnerEvent`, `declareArtifactPeer`, `uploadArtifactPeer` | a repeat of a closed message gets its first receipt | yes |
| Read for a peer, from `active` | `readPeerReceipt`, `readRequest`, `readPeerTask` | closed: record without bodies | yes |
| Read a file for a peer, needs `exchange` | `readArtifactPeer`, `downloadArtifactPeer` | closed: record without bodies | yes |
| `delegate` | `allocateUnit`, `claimUnit` | no | yes |
| Observe or close, from `active` | `reconcileAllocation`, `parentDelegationAuthority` | closed: record | yes |
| `exchange` | `offerDisclosure` | no | yes |
| `disclose` | `requestDisclosure`, `claimDisclosure`, `readDisclosure`, `claimConfiguration` | no | yes |
| Read, from `active` | `readConfigurationRetention` | retention time only | yes |
| Denied in this ticket | `enrollAgent`, `verifyMembership`, `manageMembership`, `listMembership`, `listDirectory`, `publishEndpoint`, `publishCapability`, `getCapability` | no | no |

The last row is the network service. Its archive can be restored for reading, but the epoch
rollover and the covered scopes are made and tested for an agent only. Other agents would
trust its answers, so an unproven one stays off.

`execute` and `external` have no operation of their own. They gate the start of a worker job
and the start of an external action.

## 7. Checks at run time

1. **At the entry.** The service refuses an operation when its class is not enabled
   (`restored_operation_not_enabled`, 409). A caller sees the public code `conflict`, so a peer
   does not learn that the agent was restored. The check is after the sign-in.
2. **In the transaction.** A trigger on each root table reads the enablement row with a
   shared lock when a row is inserted or starts to run. `disable` updates the same row, so it
   waits for a transaction that already passed, and stops each later one. The database clock
   decides the end time.
3. **Before I/O.** A send, a job start or an external action reads the gate again after its
   claim. If the class is off, the claim stays held and is not repeated.
4. **Between checks.** One background step compares the epoch, the head floor, the policy
   digest, coverage and the live answers with the row. A difference, or no answer in 60 s,
   disables the class. It never enables one.

Work that only stops, denies, cancels, deletes at its deadline or publishes evidence is always
permitted. An agent that was never restored has no gate row, and its behavior does not change.

The gate stays for the life of the successor. To remove it is not part of this ticket.

## 8. Denial cases

| Dependency | Missing or old | Contradictory | Withdrawn between check and use |
| --- | --- | --- | --- |
| Epoch, head, baseline | R1, R2 refuse | R1, R2 refuse; an epoch other than the row disables all | step 4 disables; custody refuses the record |
| Coverage of a scope | R4 refuses | R4 refuses | a gap disables the classes that need the scope |
| Principal | request refused | revoked identity refused | present check in the transaction |
| Membership | R4 refuses; 5 s rule | block stays | present online check |
| Policy | no active slot, refused | digest differs, disabled | trigger and present policy check |
| Payload or configuration body | content unavailable | digest differs, refused | present retention guard |
| Launcher | R4 refuses `execute` | running job: capacity held, job stays unknown | step 4 disables `execute` |
| Child or allocation | unit stays held | unit stays held | provider answer decides; no second claim |
| External effect | charge and action stay held | stays held | no resend |
| Usage | R1 refuses | higher value wins | present quota lock |
| Enablement row | refused | two operators: one revision wins | shared lock, section 7 |

Restart: the service reads the same rows. No class starts from memory, and an expired row
stays expired.

## 9. Choices

| ID | Choice | State |
| --- | --- | --- |
| Q1 | After a restore, only new work can start. Old unfinished work stays held and readable. | Chosen by the owner on 2026-12-30. Reason: the archive does not have the plan and the inputs of such work. |
| D1 | Same agent ID on a successor database, not a new agent | Recommended. A new ID would lose the limits, the revocations and the old message IDs. |
| D2 | Held rows stay out of the service tables | Recommended, section 2 |
| D3 | The network service stays denied | Recommended, section 6 |
| D5 | The places of lost decision jobs and of held open goals are free again | Recommended. A decision job has a deadline of seconds, no session for outside actions, and no way to record a result after R2. A held goal can never run or end here. A place that is never free would stop all decisions. |
| D4 | End time of 24 h by default, 30 days at most | Recommended. It can be changed without a new schema. |

If the owner later wants "also continue old goals", the matrix gets one more class. It needs a new plan and
new inputs from the owner for each goal, and the proof that no job, child or effect of the goal
is unknown.

## 10. Work packages

1. **Gate (code done).** Schema `0105`: `restored_holds`, `restore_enablements`, triggers and rights; the
   entry check; the check before I/O. An agent without a restore behaves as before. `restored_holds`
   is an archived family, so a second restore refuses the same identities. The schema is in
   `QUALIFIED_SCHEMAS`: the runtime writes nothing in the new tables, except the end of a class.
2. **Successor (code done).** Group closure, copy, holds and usage in one transaction (R1), with
   the oracle of ticket 49 as the comparison: `restore_successor.py`. The exact rules:
   - Two rows are in one group when they name the same identity. The identity of an agent, an
     owner, a principal or a definition joins nothing.
   - A row that lacks a column that the service needs is open. A family or a state without a
     rule is open too.
   - A signed change after the baseline can name an identity that has no row. This identity
     is held, and each row that the change names is held with it.
   - The open intent `record_removal_planned` holds nothing. Each record has one from its start,
     and it only plans a later removal.
   - The signed history has only digests of the names of an event. So the hold has these
     digests, and schema `0106` compares them. The principal is no part of this hold.
   - Not copied: event sources, configuration recipients, the publisher pin of the network,
     goal watches, and records of lost bodies. The operator or the owner registers them again.
   - The read of a live checkpoint (R1) is part of the command in package 4. `prepare_successor`
     compares the projection with the accepted head only.
3. **Link (code done).** Baseline of the successor, rollover without the source, new keys and
   startup (R2, R3): `restore_successor_link.py`. The exact rules:
   - The successor must have the epoch, head sequence and head hash of the last checkpoint. If
     not, the answer is `successor_head_changed`, and a new successor is necessary.
   - Each active producer gets a new key, and the registry revokes the old key in the revision
     that opens the epoch. A producer without a replacement is refused. A replacement keeps the
     service identity and the scopes, and gets no new scope.
   - The registry must already give the service each scope that it writes
     (`successor_scope_missing`). Do this before R2, because R2 cannot be undone.
   - The activation enrolls each producer in one transaction. Thus the new epoch covers the
     scopes from its first change, and a service without a profile cannot start. The scopes
     `deletion` and `revocation` are covered only when the two operators have a profile.
   - An intent of the lost agent stays open, and its identities stay held. The one exception is an
     open charge of storage or of a publisher. Custody accepts one open charge, thus it would
     stop each later charge. R2 ends it only when it is in the closing epoch and the usage of
     the successor is not less than the signed total from which it started. The successor takes
     that total in R1, thus the end gives no space back.
   - A second activation after the database is open is refused.
   - The measurement of the disk is not copied. The operator must report the disk of the new
     computer, or each new charge gets `storage_pressure`.
   - The new service certificate and the new client credentials are steps of the operator. The
     commands of package 4 must name them.
4. **Operator commands (code done).** `mycelial restore` with `prepare`, `link`, `activate`,
   `principal`, `enable`, `disable` and `status`; the background step 4 of section 7:
   `restore_cli.py` and `restore_enablement.py`. The exact rules:
   - `prepare` reads a live checkpoint with the reader. A head that differs from the projection
     is refused. `link` needs the restore ID again, because R2 has no way back.
   - `activate` writes the profiles before it opens the database, because it cannot run twice.
   - Each copied principal is disabled. `principal` lets one sign in again, but not one with a
     revoked client. The first class needs an owner that can sign in.
   - `enable` asks the live dependencies with the identities of the service, and then reads the
     local facts in the transaction that writes the row. The operator gives the present
     revision, thus only one of two operators can write.
   - `goals` also needs an answer of custody that no charge of the service is open.
   - A class that closes also closes each class that needs it. Each one needs its own checks to
     open again.
   - An agent without a launcher runs its workers itself, thus `execute` asks no launcher.
     The capacity of a held job stays held, and the present admission decides on free capacity.
   - The background step runs each 15 s. A contradiction closes a class at once. No answer for
     60 s closes it too. It reads the membership of this agent only; each request checks
     the sender as before.
   - The check before I/O is in the send of an external action, in each part of a disclosure,
     in a request to another agent, and in the guard of a running worker. The outbox has only
     messages that stop work, thus it has no check.
5. **Proof.** Destroy a real source volume, restore, enable, and do new work for each class
   through SDK, API and CLI. Then the cases of section 8, concurrent enable and disable, and
   restart.
   Done: an agent that does work for another agent and is lost two times, and an agent that
   owns goals, gives work and does an outside action (`test_restore_new_work_postgres.py`). The
   exact rules that this proof added:
   - A principal must be enabled before the first start, because the service does not start
     without one.
   - Copied work has no receipts of its own. A closed task from before the restore is readable,
     because the signed baseline of the new epoch contains it. Open work and later work need
     their receipts as before.
   - The archive leaves out some fields that the service requires in its records. The copy gives
     them a value that says "unknown" (`restored`, `unverified`), and never one that permits more.
   - A retained content moves only with its original.
   - The sender of a message is an actor, thus it joins no messages. The root goal joins: all
     work of one goal stays together.
   - The size of the copied sign-in proofs is added to the usage. The service subtracts it later.
   - `status` shows the present revisions of the policy and the limits. After a second loss, only
     the slot has them.
6. **Review.** Independent Standards and Spec review; validation file; map to A55, A77 and A82.
