# Ticket 49 Standards and Spec review

Review of `git diff 56c0892..HEAD` (PRs 108 to 129 and the final change), on 2026-12-30.
The author of the code made the first review. An independent reviewer, who did not see these
results, then reviewed the merged code (see below). Both check the change
against the ticket 49 exit criteria, the [matrix](../49-epoch-matrix.md), A55, A77, A82,
ADR 0002 and `AGENTS.md`.

## Verdict

**PASS.** All findings of both reviews were corrected. The limits below are accepted and documented.

| Criterion | Result | Evidence |
| --- | --- | --- |
| 1. Frozen protocol | Pass | Matrix sections 2 to 9. The owner decided Q1: gaps close only in a planned stop. |
| 2. Coverage only with exact evidence | Pass | `recovery_coverage.py`: qualified schema, all producers enrolled, no gap. The seal signs the scopes with the `stateRoot` of the baseline. A report can only remove a scope. |
| 3. Activation, restart, abort, rollover | Pass | The custodian signs the seal and the opening. An intent is aborted only with a fence, no trace and no gap. `test_epoch_rollover.py`, `test_recovery_epoch_postgres.py`. |
| 4. Latest-state replay | Pass | Each scope has a replay. `tools/replay_oracle_fixture.py` compares it with the source, row by row. |
| 5. Live queries | Pass | `restore_reconciliation.py`: membership, worker stop, child, allocation, external effect, configuration copy. No answer frees capacity. |
| 6. Installed fault tests and times | Pass | [Validation record](../49-validation.md): loss of the source, custody outage, wrong evidence, activity during a replay, failed target commit. |
| 7. No restored work enabled | Pass | Each projection and each live report has `ready` and `dispatchAllowed` set to false. |

## Findings

| ID | Severity | Location | Finding | Result |
| --- | --- | --- | --- | --- |
| S-1 | P2 | `restore_reconciliation.py`, `_records` | Finished rows used the limit of 4096 subjects. An agent with a long history could not ask about its few open items. The check failed closed. | Corrected: only open subjects count. The rows have their own limit of 100,000. |

## Independent review

It covered PRs 108 to 130 and found no P1. It confirmed the epoch linkage, the aborts, the gap
closure, the coverage reports, migration 0104, the late expiry, the replay and the live checks. It
did not run the real-service cases and did not measure a custodian near its record limit.

| ID | Severity | Location | Finding | Result |
| --- | --- | --- | --- | --- |
| I-1 | P2 | `recovery_gap_closure.py` | The gaps of a blocked member, a revoked policy and the storage records had no closure rule. After an outage they denied for good. | Corrected: they close in a planned stop, and the denial stays until a new signed approval. |
| I-2 | P2 | `recovery_journal_custodian.py`, `_load` | With the anchor and the segments of the active epoch both missing, the custodian opened that epoch again. | Corrected: the protected floor names each open epoch, and the start is refused. |
| I-3 | P2 | `release_source_fence` | A release after the new epoch was open, or an old proposal after a release, left the source with closed profiles and no way back. | Corrected: a release needs a fresh checkpoint, and `--recapture` gives a way back. |
| I-4 | P3 | `recovery_journal_custodian.py`, `_append` | A stop between a boundary record and its anchor refused each restart. | Corrected: the next start finishes exactly that record. |
| I-5 | P3 | `_alone` | An autovacuum worker counted as another connection. | Corrected: only other sessions count. |
| I-6 | P3 | `settle_open_intents` | The search converted each row again for each candidate. | Corrected: one conversion for each row. |

A second independent reviewer read these corrections and found no P1:

| ID | Severity | Location | Finding | Result |
| --- | --- | --- | --- | --- |
| J-1 | P2 | `release_source_fence` | An old proposal could still be installed after a release, and could sign an intent as aborted that the source then used. | Corrected: the checkpoint of the release ends each older proposal in custody. |
| J-2 | P3 | `release_source_fence` | After a new capture, a plain release was accepted again for a source with closed profiles. | Corrected: the epoch of the enrollments is compared. |
| J-3 | P3 | `_check_registry_capacity` | Almost full storage of an older version was refused at the first start. | Corrected: only a new revision needs the space. |
| J-4 | P3 | `_load` | A stop after the creation of the opening file and before its write needed manual repair. | Corrected: an empty file of an epoch that is not open is written again. |
| J-5 | P3 | `recovery_authority.py` | No test covered a hold that is stronger than its row. | Corrected: the SQL is compared with the Python rule in 450 cases. |

## Accepted limits

- An expired event with no signed receipt keeps its gap and its queue place. A removal without
  a record, and a gap with no source row, stay open too. All of them deny.
- Closed epochs still count toward 100,000 custody records. See
  [ticket 67](../issues/67-archive-closed-epochs.md).
- The identity provider is checked only through the token of the reconciliation identity.
- The live answers of an adapter, an original owner and the provider of a child request come
  from local stand-ins in the tests.
