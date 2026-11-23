# Ticket 47 independent Standards and Spec review

Read-only review of `git diff origin/develop...HEAD` on
`claude/47-session-capture` (worktree `.claude/worktrees/t47`), started at
`80ab334`. Two record-only commits landed during the review (`6d8bbf6`,
`c93c5ee`); neither changes `src`, `tests` or `tools`. Checked against spec
A55/A77/A82, ADR 0002, `implementation-and-operations.md`, `traceability.json`,
the ticket 47 exit criteria, the frozen [session matrix](../47-session-matrix.md)
(W1–W6, D1–D5, I1–I6, K1–K5, decisions 1–51), `47-validation.md`,
`docs/toolchain/services.md`, AGENTS.md and CONTRIBUTING.md. The validation
record was compared with the run logs. No file was edited and no Docker case
was run. Native runs at HEAD: mypy, no issues in 649 files;
`tests/test_session_capture_interruption.py`, 32 passed in 2.97 s.

CONFIRMED means traced in code or logs. PLAUSIBLE means the path exists but the
runtime conditions were not reproduced.

## Verdict

**PASS WITH FINDINGS.** No P1. Fix S-1 to S-3 (P2) before the ticket closes.
Criteria 2–6 are left unticked, which is correct: criteria 3 and 5 are open.

## Per-criterion table

| Criterion | Result | Evidence |
| --- | --- | --- |
| 1. Frozen finite matrix | Pass | Rows `47-session-matrix.md:59-103`; retained ticket 31 slices `:105-145`; operation table `:433-445`. Later new behaviour split to issue 61. |
| 2. Intent before SQL, atomic relay, terminal before ack; mandatory during outage | Implemented | `recovery_session_changes.py:1-22`; I1/I2 reserve, revoke, then relay or gap (`workers.py:1521-1631`). Decision 50 qualifies "mandatory during outage". See S-1. |
| 3. Verify each row through a public or installed seam | Open | See S-3. |
| 4. No bodies or credentials; authn/authz; least privilege; limits | Pass (producer slice) | Closed, strict, frozen types; `test_channel_state_keeps_credentials_and_instances_out_of_records`; grants and bounds in `services.md`; K5 no-DELETE grant test. |
| 5. Local checks, review, source inventory | Open | Native results recorded, but see S-4. Inventory not updated (S-2). |
| 6. Quarantine and no coverage claim | Pass | No `coverageScopes` change; tests assert it stays empty; `restore_denials.py` untouched. |
| A55 identity, deadline, stopping | Pass (slice) | K1 key, derived IDs, `completeBy <= previous` (decisions 10, 22, 23). Refusing `yielded` (decision 28) fails closed. |
| A77 no payload values in journals | Pass | Typed IDs, digests and closed states only. Backup `control-v80`. |
| A82 migration fenced; restore cannot erase | Pass | Downgrade raises (`v0080_session_changes.py:209-211`). Versions bumped. Restore pairing and W2 join in `restore_journal.py`. |
| Rows → owner, unit and installed tests | Partial | Every row names an owner; no row-to-test map (S-3). |
| AGENTS.md standards | Pass, see S-5 | Owner functions documented; no domain logic in the core. |

## Findings

| ID | Sev | Status | Location | Finding | Resolution |
| --- | --- | --- | --- | --- | --- |
| S-1 | P2 | CONFIRMED | `docs/toolchain/services.md` (session capture, restart sweep) | The outage procedure said a restart with custody down turns every stale channel into a gap. Decision 50 and the code say a fresh runtime without custody sweeps nothing. The W2 removal bullet contradicted decision 40. | Fixed: the outage section now covers a runtime that holds the lease and a fresh runtime without custody; the W2 bullet states decision 40; the `interrupted` docstring cites decision 50. |
| S-2 | P2 | CONFIRMED | `31-source-coverage.md:90`; issue 47; `map.md:107` | The inventory `session` row still says checkpoint continuation is denied. The issue cites decisions 1–13 only. Status is still `ready-for-agent`. | Fixed: the inventory `session` row links the ticket 47 matrix, validation and reviews and keeps `session` uncovered; a ticket 47 section is added; the issue has a 2026-11-23 comment. The status stays `ready-for-agent` until merge, as for ticket 46. |
| S-3 | P2 | CONFIRMED | `47-session-matrix.md:38-48`; `47-validation.md` | No row × proof map. I1, I4, I5, I6, W5 and D5 have no installed case; many S/R/C/L proofs are unit-only. | Fixed: `47-validation.md` has a row × proof table. Six installed cases (I1, I5, I6, I4/W5, W3 outage, D5) and `tests/test_session_capture_continued_owners.py` cover the missing cells; the remaining limits are listed. |
| S-4 | P3 | CONFIRMED | `47-validation.md` | mypy rerun after `e797a9e` not logged; pytest time 50.81 s vs 59.26 s in the snapshot log; five legacy cases predate fixture fix `0f9fd9f`. | Fixed: the legacy table is split at `0f9fd9f`, the mypy rerun is noted and the pytest times are exact. The pre-fix legacy cases are rerun in the final installed pass. |
| S-5 | P3 | CONFIRMED | `recovery_session_changes.py` `_latest_row`, `_validate_relay`; `recovery_session_change_types.py` `_validate_*` | Security-relevant validators have no docstrings. | Fixed: `_latest_row`, `_validate_relay`, `_load`, `_load_exact`, `_validate_channel`, `_validate_checkpoint` and `_validate_decision` have docstrings saying what they authenticate or refuse. |
| S-6 | P3 | PLAUSIBLE | `services.md` retained checkpoints; issue 61 | Until removal, restore keeps the longer captured bound; the docs do not say this relies on quarantine. | Fixed: `services.md` says the captured bound relies on quarantine and names ticket 61. |

## Checked and not raised

The issue 61 split follows the matrix rule. Decisions 5, 6, 14, 17, 30–34 and
50 choose the fail-closed option; none turns expiry, revocation or interruption
into stop evidence or a capacity release. The image digest matches the logs
and `src` has no diff from `82972f3`. Commits carry `[skip ci]`.
