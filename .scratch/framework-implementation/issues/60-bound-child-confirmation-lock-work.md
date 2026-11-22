# 60: Bound children_state lock work during child confirmation

Type: task
Status: ready-for-agent
Blocked by: None
Milestone: M5
Updated: 2026-11-22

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

- [ ] Load and validate the profile once for each `children_state` call, not once
  per attempt.
- [ ] Fetch the latest delegation relay of every selected attempt in one bounded
  query. Keep the existing denial when any attempt is pending, gapped or
  unauthenticated. Keep the bound, and deny instead of truncating.
- [ ] Where possible, verify signatures outside the lock. Recheck the selected
  rows under the lock by identity or hash, as ticket 44 does.
- [ ] Measure the worst case (1,024 attempts with published relays) against the
  safety lock timeout. Record the command and the result.
- [ ] Add a unit test for the single profile load and the batched query. Add a
  PostgreSQL integration case, gated like the other ticket 46 cases, for the
  timing.

## Comments
