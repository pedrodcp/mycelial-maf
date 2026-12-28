# 60: Bound children_state lock work during child confirmation

Type: task
Status: done
Blocked by: None
Milestone: M5
PR: [#63](https://github.com/pedrodcp/mycelial-maf/pull/63)
Updated: 2026-12-28

**What to build:** Keep the parent-task lock short when a parent confirms that its
children have stopped. `TaskCancellation.children_state` holds the parent task
lock and calls `_published_stop` for each of up to 1,024 child attempts
(`MAX_HISTORY_SUBJECTS`). For each attempt, `_published_stop` re-reads and
re-parses the recovery journal profile file (`ChildCapture._profile`), runs two
queries for the latest delegation relay, and verifies its receipt signatures.
At the bound, this work can exceed the safety lock budget. Ticket 44 has the
same open finding: the duration of its locked aggregate-proof recheck has not
been measured against the one-second safety lock wait.

Sources: ticket 46 code review F10 (`reviews/46-code-review.md`) and the
Standards/Spec review S-6 (`reviews/46-standards-spec-review.md`).

## Acceptance criteria

- [x] Load and validate the profile once for each `children_state` call, not once
  per attempt.
- [x] Fetch the latest delegation relay of every selected attempt in one bounded
  query. Keep the existing denial when any attempt is pending, gapped or
  unauthenticated. Keep the bound, and deny instead of truncating.
- [x] Where possible, verify signatures outside the lock. Recheck the selected
  rows under the lock by identity or hash, as ticket 44 does.
- [x] Measure the worst case (1,024 attempts with published relays) against the
  safety lock timeout. Record the command and the result.
- [x] Add a unit test for the single profile load and the batched query. Add a
  PostgreSQL integration case, gated like the other ticket 46 cases, for the
  timing.

## Comments

- 2026-12-28: Implemented in PR #63. An independent review found no high or
  medium issue. Its low findings are recorded under Answer.

## Answer

[PR #63](https://github.com/pedrodcp/mycelial-maf/pull/63) loads the profile once
per call and reads the latest delegation relay of every child in one query
(`ChildCapture.delegation_rows`). `prove_delegations` verifies the receipts and
remembers each success, in memory only, by a hash of the profile and the
complete row. `TaskCancellation.verify_children` runs that check with no lock
held. `children_state` reads the rows and the profile again under the lock.

Measured with 1,024 published children on PostgreSQL 17.11 with TLS (Linux
x86-64, 4 vCPU). The safety `lock_timeout` is 1 s.

| Time under the parent lock | Seconds |
| --- | --- |
| Before the change, 3 runs | 3.15, 2.80, 3.07 |
| After, nothing remembered (first check after a restart), 2 runs | 0.58, 0.60 |
| After, relays already verified, worst of 5 in each of 2 runs | 0.08, 0.11 |

```sh
MYCELIAL_RECOVERY_CHILD_INTEGRATION=1 .venv/bin/python -m pytest \
  tests/integration/test_child_stop_proofs_postgres.py -s --tb=short
```

The "before" row comes from a throwaway test that ran the old `cancellation.py`
from `f723c75` on the same seeded rows.

Known limits:

- Only the owner cancel command and the tracker's follow-up settlement verify
  before the lock. Peer cancellation, expiry, worker completion, task reads and
  child binding verify any relay that is not remembered under the lock. That is
  once per parent after a restart, or after more than 2,048 newer proofs.
- The batched query runs under the control pool's 1 s `statement_timeout`. A
  timeout rolls the caller back, as any database failure did before.
- The matching ticket 44 measurement stays open in ticket 44.
