# Ticket 47 independent code review

Read-only review of `git diff origin/develop...HEAD` on branch
`claude/47-session-capture` at `80ab334` (worktree `.claude/worktrees/t47`),
against the frozen [session matrix](../47-session-matrix.md), ADR 0002 and
AGENTS.md. No files were edited. No installed (PostgreSQL) run was made. Native
run: the six `tests/test_session_capture*.py` files and
`tests/test_restore_catalog_compatibility.py`, 173 passed in 14 s.

CONFIRMED means the code path was traced end to end. PLAUSIBLE means the path
exists but depends on runtime conditions that were not reproduced.

## Verdict

No confirmed critical bypass. In every owner traced (I1/I2, D1–D4, K1, W1–W5,
W2), the intent is reserved before the owning SQL, the relay is saved in the
same transaction, and publication comes before acknowledgement or dispatch.
Mandatory interruption and D3 commit a gap during a custody outage, and the
dependents check the published chain.

## Findings

| ID | Sev | Status | Location | Finding | Resolution |
| --- | --- | --- | --- | --- | --- |
| C-1 | Medium | PLAUSIBLE | `workers.py:_begin_interruption`; `recovery_continued_jobs.py` `change_key`, `begin_job_change` | The change key is fixed by job, generation and session, but the signed before-state also holds the agent-wide `work_capacity` counters and the task revision. If SQL fails after the intent is reserved and another job then changes the counters, the retry binds differently. Custody refuses it, and the mandatory path leaves a sticky gap; ordinary changes get a permanent 409. | Fixed (decision 52): a retry whose only difference is the capacity counters reuses its retained pending intent and records only its own delta; job-local drift still conflicts. |
| C-2 | Medium | PLAUSIBLE | `v0080_session_changes.py:105-152` | After K1, old relays point only at `control.worker_history`, which has no DELETE, UPDATE or TRUNCATE guard. | Fixed: `v0080_session_changes` adds `retain_worker_history`, refusing every UPDATE, DELETE and TRUNCATE of `control.worker_history`. |
| C-3 | Low–medium | CONFIRMED | `recovery.py:1145`; `CheckpointState` | W2 checkpoints skip the handler-registration check at K1, because `CheckpointState` binds no handler or inherited-limits digest. Decision 10 requires the handler binding. | Fixed (decision 53): W2 binds `CheckpointState.handlerSha256`; K1 requires it for both creation kinds. |
| C-4 | Low | PLAUSIBLE | `recovery_session_changes.py:456`; `workers.py:_begin_interruption` | A database error before the mutation aborts the transaction without a savepoint, so the whole interruption batch rolls back and the restriction is not committed. | Fixed: mandatory `prepare`, `_begin_interruption` and D3 `_close_lost` run their reads in a savepoint and fall back to the gap on `SQLAlchemyError`. |
| C-5 | Low | PLAUSIBLE | `recovery_session_changes.py:publish_due` | It always takes the oldest 16 pending relays. Sixteen relays that fail permanently block all later publication until the pending limit denies ordinary work. | Fixed: `publish_due` pages by ordinal, 16 relays per page, at most 16 pages per call, stopping early when a page uses its whole deadline. |
| C-6 | Design risk | n/a | Decision 8 | A custody failure during a D2 close becomes a gapped D3. The slot stays used and D4 is refused while the gap exists. With two slots, two such failures keep decisions `busy` until ticket 49. | Documented: `services.md` session capture section notes that D3 gaps hold decision slots until ticket 49 and two gaps make decisions `busy`. |

## Found after the review

The installed decisions run found one defect the review did not list. With
accounting and session capture both enrolled, D2 closes had no quota owner, so
each D2 degraded to a gapped D3 and kept its slot. Fixed by decision 54:
`SessionCapture.save` binds the session intent as the quota owner (first
binding wins), and the D2/D3/D4 and I1/I2 owners bind it explicitly. Covered by
`tests/test_session_capture_review.py` and the installed `ID reuse`, `II acct`
and `II acct-outage` cases.

## Checked and found sound

`pin_session_change` (xid, enrollment and receipt immutability); the
insert-time job reference trigger; archive before replace; the one-creation
trigger for checkpoint removals; control-v80 classification and the restore
catalog map; runtime grants (no DELETE, UPDATE or TRUNCATE on relays or gaps);
restore pairing of K1 consumption and removal; no secrets, tokens, instance
strings or free text in states; D5 exact-close match; interruption keeps every
hold. Sampled tests are not vacuous: the ordering and gap assertions fail if
the owner code is reverted.
