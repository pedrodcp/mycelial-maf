# Epoch, replay and reconciliation matrix

Ticket [49](issues/49-recovery-epoch-linkage-and-reconciliation.md) starts from
`56c0892`. This file is the design step (exit criterion 1).
Status: **Q1 decided** on 2026-12-29: gaps close only in a planned stop. The first
part of work package 1 (seal, linked epochs and `abort`) and work package 2 have code.
Section 10 gives the rest.
The basis is the
[recovery design](31-design.md), the [source inventory](31-source-coverage.md) and
[ADR 0002](../../docs/adr/0002-independent-recovery-evidence.md).

Restored work stays disabled in every state below. Ticket 50 owns that boundary.

## 1. What the code did at the start of this ticket

- An epoch can only be opened. `JournalCustodian._registry` refuses a changed
  epoch with `journal_epoch_mismatch`. The record phases `abort` and `epoch_seal`
  of the design have no code.
- A fenced baseline can be registered once in an epoch
  (`_RegisteredFloor.baselineSha256`). It attests no scope: `coverageScopes` has a
  maximum length of zero, and `stateRoot` is always `None`.
- Receipts are bound to one epoch. `verify_append_receipt` refuses a receipt when
  its epoch differs from the epoch of the profile.
- Several transaction IDs include the epoch number, and a parent record must be in the
  same epoch as its child (section 9).
- Enrollment rows pin the SHA-256 of the whole profile. A new epoch changes the
  profile, so each enrolled family would refuse it.
- A mandatory change that commits without custody leaves a gap. No code closes a
  gap.
- `restore_projection.py` replays fences, identity denials, memberships, retention,
  allocations, first actions, checkpoints and worker launches. It counts other
  committed records as deferred.
- The custodian holds at most 100,000 live records. A restore reads at most 300,000 records.

## 2. States of an epoch

| State | Meaning | Coverage |
| --- | --- | --- |
| `open` | The stream accepts records. It has no qualified baseline. All present epochs are here. | none |
| `fenced` | The source accepts no connection, and no prepared transaction exists. | none |
| `sealed` | The last record is a signed `epoch_seal`. The epoch accepts no more records. | as attested before |
| `active` | Opened from a sealed epoch with a registered baseline. It accepts records. | the attested scopes |
| `quarantined` | Evidence is missing, old or contradictory. | none |

## 3. Transitions

| ID | From, to | Who | Required evidence | If interrupted |
| --- | --- | --- | --- | --- |
| E1 | `open` or `active` to `fenced` | cluster operator | `capture_fenced_baseline` fence: connections disabled, sessions ended, no prepared transaction | The source stays fenced. |
| E2 | settle each unresolved intent | operator, during E1 | section 4 | Settled intents stay settled. A retry continues with the rest. |
| E3 | `fenced` to `sealed` | custodian, for a registered operator revision | final head, unresolved list, baseline hash | The seal intent and terminal follow the registry proof (F5). A retry returns the same seal. |
| E4 | `sealed` to `active`, epoch + 1 | custodian | signed `epoch_open` directly after the seal, with the same baseline hash, schema and table versions, and unresolved count | Until E4 is durable, the old epoch is sealed and no epoch accepts records. |
| E5 | source changes its profile pins | operator, source still fenced | exact old and new profile digests, joined to the E4 record | One SQL transaction. The source cannot start with a mixed set of pins. |
| E6 | source starts | operator | live checkpoint of the new epoch agrees with E4 and E5 | Startup refuses. |

Rules for each transition:

- Epoch, registry revision, checkpoint revision and head floors only increase.
  Each has its own floor.
- The same request returns the same result. A different request for the same
  epoch number is refused.
- A backup key, a source-local outbox and a restored database cannot authorize E2
  to E5.
- The fence proves that no source transaction can commit. It does not prove that a
  worker or an external effect stopped.

## 4. Settling an intent (E2)

Settlement reads the original primary database while it is fenced. A restored
database is never enough.

| Relay | Gap for the subject | Result |
| --- | --- | --- |
| Exact unpublished relay | any | `commit`: publish the exact capsule. |
| None | no | `abort`: the owning transaction writes its relay in the same commit, and no old transaction can still commit. |
| None | yes | `carried`: a mandatory change can commit without its relay. The outcome stays unknown. |
| Contradictory | any | Stop. The epoch is not sealed. |
| Primary database lost | unknown | `carried`. The outcome stays unknown. |

A carried obligation keeps its reservation in the new epoch, and restore shows it as
unresolved.

Done in the custodian and the restore reader: `abort` is a list in the signed seal
(`abortedIntents`, at most 256 hashes), not a record phase of its own. The list, the seal
and the baseline are then one durable step, and nothing comes between the baseline and
the seal. The operator names the hashes in the registry revision that starts the
rollover. Rules:

- Only an open intent of the closing epoch can be in the list. An intent that was carried
  once stays carried: a planned stop can close its gap, so "no gap" is no evidence later.
- A wrong hash refuses the revision before the custodian accepts the new epoch.
- After the opening, the settled intent holds no reservation, and its old receipt can
  never commit. The source kept nothing of the attempt, so a later attempt can use the
  same stable ID, with a new intent. Otherwise the subject could never change again.
- The intents over the limit of 256 are carried.

The operator step of work package 3 finds the hashes. It uses the strict rule: if the
source has any open gap at all, it aborts nothing. It aborts only families that write
their relay in the same commit as the change. A file or a checkpoint removal can act
before its relay, so its intent is carried.

## 5. Gaps

A gap says "the source changed, and custody has no proof". The fenced baseline
records the actual source state in independent custody, so it can replace the
missing proof for later changes. It cannot prove when or why the change occurred.

| Gap | Closes at activation when |
| --- | --- |
| child, session, delivery, accounting, action, checkpoint bounds | the subject is in the baseline, and the signed `epoch_open` names the closed gap set by count and digest |
| membership, policy and limits | the row is blocked or revoked. It stays so; a new live check or a new activation, with its own record, starts at the row of the baseline. A stronger hold first moves into the row |
| storage metadata (flag) | the baseline holds the totals |
| first bounds, consent, file staging, file floor, record removal (flags) | the baseline holds each affected row; an unknown original clock stays unknown |
| subject with no source row (for example an early withdrawal) | never by absence; the row moves to a signed tombstone that keeps the denial |

Built so far (`recovery_gap_closure.py`): accounting, action, child, checkpoint
bounds and the flags. `closedGaps` in the epoch link holds the count and the digest. The set comes from
the fenced source, because the baseline leaves gap tables out. Therefore the settle and
activate steps first prove that the source still has the exact `stateRoot` of the
baseline. A repeated activation after a lost release changes nothing.

A session gap closes for a lost job with a signed launch or start, and for a lost decision
job. The row keeps its
queue place or its slot, so the closure frees nothing. The later stop needs evidence of the
supervisor and is signed. It names the first launch, or the signed start of the decision, and
does not invent the missed revocation. For a continued job, the stop first undoes the known
edits of the revocation, and the result must be exactly the signed channel. Any other
difference denies the stop and keeps the places.

A message gap closes for a stop receipt, which the adoption sweep then records, and for an
expired event whose missed expiry now has a signed record. The running agent makes that
record when custody is back, and releases the queue place together with it. The gap stays
until the planned stop, and an expired event with no signed receipt cannot get the record.

Child gaps close by deletion, because a child change takes its earlier state from the
live row, and a stop of a child counts only when its signed record agrees with that row.
Still open:

- An expired event without the signed record of its expiry. Only its gap shows that it holds
  a queue place. Retention cleanup leaves the same row state, but it releases the place.
- The removal flag, and each gap with no source row.

Closing a gap permits new captured changes. It does not release capacity, confirm a
stop, confirm an effect or refund usage. After the record gap closes, a redelivered
stop records its after-gap receipt (ticket 48, decisions 20 and 44).

**Q1. When may a gap close?** The owner chose the planned stop on 2026-12-29.

- **Planned stop (chosen).** Only E1 to E6 close gaps. The operator stops the
  agent, and one command does the steps. Affected rows stay denied until then.
- **While the agent runs (not chosen).** A background task reads each affected row and records
  its present state after custody returns. No stop is necessary. The proof then
  comes from the live source, without a fence. That needs a change to ADR 0002
  and new code for each gap family.

## 6. Coverage

A checkpoint may list a scope only when all these conditions agree:

1. The source build and schema are in a fixed list for that scope's matrix:
   [41](41-deletion-matrix.md), [42](42-revocation-matrix.md),
   [43](43-fencing-matrix.md), [44](44-accounting-matrix.md),
   [45](45-action-matrix.md), [46](46-child-matrix.md),
   [47](47-session-matrix.md), [48](48-delivery-matrix.md).
2. Every enrollment of the scope is present and has the pin of this epoch.
3. The baseline is the one that `epoch_open` names.
4. The history from that cut is contiguous.
5. No gap of the scope is open. The source reports a new gap in a signed record as
   soon as custody returns. From then the scope is uncovered until the next epoch.

A gap that occurs just before source loss cannot be reported. So coverage always
means "covered up to this head", and restore still checks live state (section 8).

Built rules (`recovery_coverage.py`): one gap store can hold a record of several scopes,
so a child gap ends `accounting`, `action`, `child` and `session`, a session gap ends
`accounting`, `child` and `session`, and a delivery gap ends `accounting` and `delivery`.
The runtime role cannot read the gap of a retention floor operation, so schema 104 adds one
function that answers yes or no for every deletion gap (`control.deletion_capture_gap`).
`deletion` needs a record of any kind and an enrolled retention floor. A floor change
without a record closes in the planned stop, because the baseline holds the shorter periods.
A removal without a record has no source row, so it never closes and `deletion` stays
uncovered.

## 7. Replay

Replay starts at the baseline and applies each later terminal. Each family uses
the same rules: apply a terminal that is already in the baseline only once; match
the before digest; keep the lower deadline and the higher usage; never use a
missing row as evidence.

| Scope | Records that are deferred today | Result in the projection |
| --- | --- | --- |
| `deletion` | consent, staging, received collection, private payload loss | denial and earliest bound; payload stays unavailable |
| `revocation` | membership observations, policy activation | latest denial; no permission from an old grant |
| `fencing` | none | next generation; old holder stays revoked |
| `accounting` | goals, capacity, storage and publisher totals | highest cumulative usage; reservations stay held |
| `action` | approvals, disclosures, later outcomes | consumed stays consumed; effect stays unknown |
| `child` | acceptance and all child changes | identity stays spent; stop stays unconfirmed |
| `session` | replacement, stop, return, continuation, decisions | sessions stay revoked; stop needs its evidence |
| `delivery` | all delivery changes | receipt stays spent; pending send stays uncertain |

Done: `revocation` (`restore_authority_projection.py`, with unit tests; the installed
case is still to do). A replayed observation can add a block and never removes one. A
replaced policy ends, also when the body of its replacement is not in the baseline;
that change stays in the deferred count.

Done in part: `accounting`. Signed storage and publisher totals are floors
(`restore_quota_projection.py`): the projection keeps the highest one and ignores each
release. Signed goal states now join the allocation history
(`restore_allocation_projection.py`), so a goal change between two allocations no longer
stops the restore. A goal that started after the baseline gets a row with its signed
facts only. `restore_plan_projection.py` keeps plan attempts, spent steps, spent checks
and renewals. A step that started after the baseline has no label, because its record has
only the digest. Its operation identity shows that the work is spent.

Done: `action` (`restore_action_change_projection.py`), except these deferred parts: a
reconciled effect (its evidence is private) and the claim row of a copied configuration.
An approval that one of them uses is spent.

Done: `child` (`restore_child_projection.py`). It uses the intent order, because terminals
can arrive in another order. An accepted request and a closed request stay used, also when
they came after the baseline. A stop request stays. Two different ends of one child give
`uncertain`. A refunded attempt is not given back.

Done: `session` (`restore_session_projection.py`), except a launch record of an old
version that has digests only. A task that was accepted and launched after the baseline now
gets its rows. The launch replay of ticket 31 stopped the restore when one counter
revision was missing. Now the newest signed counters are used, and a place in the queue
stays held until a signed total of a later revision releases it. Only a signed stop makes a
job stopped. A checkpoint that started a continued job stays used. The capacity rows of
`accounting` are done here too.

Done: `delivery` (`restore_delivery_projection.py`). A processed receipt stays processed,
and a claimed send without a signed receipt stays uncertain. A new event has only digests
of its publisher's names, so ticket 50 must compare those digests before it accepts the
same event again. The queue counters release nothing.

Done: `deletion` (`restore_retention_projection.py`), except contents that come from a task
input (their first facts are not in the journal). A signed denial stays, and a replayed
grant does not open a denial. A received copy gets its first clock, its deadline and its
byte hold. A finished staging step only makes a deadline earlier.

An unknown record kind makes its scope incomplete. `stateRoot` is the root of the
complete projection, and publication replaces the old projection in one SQL
transaction. An accepted head never moves back.

## 8. Live reconciliation

A separate operator profile holds the reconciliation credentials. The restore
reader, the writer and the service roles cannot use it. Each query has a time
limit, a size limit and a fresh challenge where the protocol has one. Each result
stores the exact identity, source pin, observation time and one of `confirmed`,
`contradicted` or `unavailable`.

| Dependency | Source | `unavailable` means |
| --- | --- | --- |
| identity, membership | live identity provider and network service | denied |
| original owner, configuration copy | original authority | no copy permission |
| worker stop | installed supervisor, by stable job ID | capacity stays held |
| allocation, child task | the named peer, by original identity | reservation stays held |
| external effect | installed adapter, by original action ID | effect stays unknown |

A query never sends the business action again. A result is evidence for ticket 50
and enables nothing.

Done: membership, worker stop, child requests, allocations, external effects and configuration copies
(`restore_reconciliation.py`). The first two have installed tests. The answers of a peer
and of an adapter, and the bounds of an owner, come from local stand-ins in the tests. The
launcher has a read-only `/v1/observe` with its own observer certificates. The identity
provider is checked only through the token of the reconciliation identity. A network
asks for the retention bounds of a copy and claims nothing, so a new publication still needs
a fresh permission. The allocation query asks the provider of a held unit, because the
provider lets the owner of the root goal read the original request. The live `reconcile`
operation is not used: it is a POST that changes the observation of the authority.

## 9. History across epochs and growth of the custodian

Two of the old rules would break at the first new epoch:

- Several transaction IDs are derived from the epoch number: child, session,
  delivery, action and accounting changes, membership and authority changes,
  fences, revocations, deletions, and action claims. The same claim would get
  another ID in the next epoch, and its spent ID would not be found.
- A child record must have its parent in the same epoch with a lower sequence.
  A task that is open during E1 to E6 has its parent in the sealed epoch.

So one stream has one linked history:

- `sequence` and `previousHash` continue across the epochs. The seal and the
  `epoch_open` after it are ordinary links of the chain. The order check stays
  "lower sequence", and a parent can be in an earlier epoch.
- `firstEpoch` names the first epoch of the history. It is set at the first
  rollover and never changes. IDs that contain an epoch always use this first
  epoch, so a rollover never renews a spent ID. Before the first rollover the
  field is absent, so the present records, digests and profile pins do not change.
- The custodian keeps one ledger for the stream. An exact retry gets its original
  receipt, and other content for the same ID is refused.
- An unresolved intent stays in the ledger with its terminal reservation. It can
  get its terminal in the new epoch.
- A receipt of a closed epoch is valid only up to the head floor of the linked
  profile (`minimumHeadSequence`). A profile without `firstEpoch` accepts only its
  own epoch.
- The checkpoint revision and hash continue. Each epoch has its own segments and
  anchor. If one of them is missing or changed, the custodian does not start.

The operator starts a rollover with one registry revision: the next epoch number,
`firstEpoch`, and the fenced baseline of the old epoch at the exact final head. A
record that arrives after the fence refuses the rollover. The custodian commits the
registry proof, then the seal, then the opening. A restart continues after the last
durable step. After E6 the operator raises the registry head floor to the new head,
as after any baseline.

Without an archive, closed epochs count toward the limit of 100,000 records.
[Ticket 67](issues/67-archive-closed-epochs.md) moves sealed segments to a read-only archive with its own size limit and
an index of transaction IDs and record hashes. If the archive is missing or changed,
the custodian refuses to start. No code deletes an archived epoch. Deletion would be
a separate owner decision.

## 10. Work packages

| WP | Content | Depends on Q1 |
| --- | --- | --- |
| 1a | Record types, seal, linked `epoch_open` and carried intents in the custodian and restore reader; linked epochs in the profile; spent IDs and parents across epochs | no |
| 1b | `abort` settlement (section 4, done) and the archive with its index (section 9) | no |
| 2 | Replay of the deferred records, one pull request for each scope group | no |
| 3 | Operator command for E1 to E6 and profile pin change | yes |
| 4 | Gap closure | yes |
| 5 | Coverage attestation and `stateRoot` | yes |
| 6 | Live reconciliation profile and queries | no |
| 7 | Installed fault tests, control RPO, read-only RTO and reconciliation duration; review and validation record | yes |

Work package 3 has code in `recovery_epoch_operator.py`, with an installed test
(`test_recovery_epoch_postgres.py`). The steps of a planned stop are:

1. Stop the agent. All its relays must be published first.
2. `capture_fenced_baseline` fences the source and writes the baseline.
3. `settle_open_intents` reads the fenced source. It refuses when a relay is not
   published (`epoch_relay_pending`); `release_source_fence` then lets the agent start
   and publish it. A release needs a fresh checkpoint. It refuses after the custodian has
   opened the new epoch. That checkpoint also ends each older proposal: a proposal names its own
   checkpoint (`closingCheckpointRevision`), and custody accepts only its newest one.
4. `propose_rollover` writes the next registry revision. The custodian operator installs
   it, and the custodian signs the seal and the opening.
5. `activate_source` checks the signed opening, changes every profile pin in one SQL
   transaction, and then lets the source start. The operator installs the new profiles.

If the source changed after the proposal, `activate_source` refuses it.
The operator then opens the fence only for a new capture (`release --recapture`) and does steps 2
to 5 again. The source can be more than one epoch behind; its profiles go directly to the newest.

The protected floor names each epoch whose signed opening is durable (`openedEpoch`). The custodian
refuses to start when the files of such an epoch are missing. Only while the floor names a new epoch
that is not open yet, exactly one signed boundary record may stand after the last anchor. The next
start then writes that anchor. Any other record without an anchor, and a partial line, is refused.

No schema migration is necessary: the pins change in the present columns, and no relay
stays open across two epochs. During steps 3 and 5 the database has a connection limit
of zero, which refuses every role that is not a superuser. `mycelial epoch` has one
command for each step (`epoch_cli.py`); the custodian and agent steps stay manual.

Each package has unit tests first, then its own installed cases. The installed set
covers source and baseline loss, custody outage and restart, evidence that is
missing, corrupt, old, or of another authority or epoch, activity during replay,
and a failed publication of the target.
