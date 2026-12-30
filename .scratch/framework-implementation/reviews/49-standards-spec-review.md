# Ticket 49 Standards and Spec review

Review of `git diff 56c0892..HEAD` (PRs 108 to 129 and the final change), on 2026-12-30.
The author of the code made this review. It is not an independent one. It checks the change
against the ticket 49 exit criteria, the [matrix](../49-epoch-matrix.md), A55, A77, A82,
ADR 0002 and `AGENTS.md`.

## Verdict

**PASS.** One finding was corrected. The limits below are accepted and documented.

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

## Accepted limits

- An expired event with no signed receipt keeps its gap and its queue place. A removal without
  a record, and a gap with no source row, stay open too. All of them deny.
- Closed epochs still count toward 100,000 custody records. See
  [ticket 67](../issues/67-archive-closed-epochs.md).
- The identity provider is checked only through the token of the reconciliation identity.
- The live answers of an adapter, an original owner and the provider of a child request come
  from local stand-ins in the tests.
