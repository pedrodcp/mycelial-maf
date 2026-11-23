# Ticket 48 independent Standards and Spec review

Read-only review of `git diff origin/develop...HEAD` on
`claude/48-delivery-capture` (worktree `.claude/worktrees/t48`) at `ec17436`,
develop `de6d05a`. Checked against AGENTS.md, spec T7/O3/O6/E2/E3/H1/A06/A55/
A56/A77/A82 and the security obligations, `implementation-and-operations.md`
(storage budgets, inbox/outbox limits, pools and timeouts), ADR 0002, the
ticket 48 exit criteria, the frozen [delivery matrix](../48-delivery-matrix.md)
(V1–V5, P1–P4, D1–D5, Q1–Q5, X1–X5, decisions 1–42), `docs/toolchain/services.md`
(delivery capture), the `31-source-coverage.md` update, issue 62 with its map
row, and the resolutions in [48-code-review.md](48-code-review.md). No file
other than this review was edited and no Docker case was run.

The installed validation record `48-validation.md` is still being written by
another agent. Its contents (row × proof table, installed results, durations,
exact tested sources) are **pending** and not a finding here; S-1 only names
what that record must account for.

Native runs at HEAD (`.venv`, Python 3.14):

- `ruff check src tests tools`: all checks passed.
- `ruff format --check src tests tools`: 653 files already formatted.
- `mypy`: no issues in 665 source files.
- `pytest -q -p no:cacheprovider tests/test_delivery_capture*.py`: 151 passed
  in 1.97 s (138 at the code review; the R-1 to R-3 tests add 13).
- `pytest -q -p no:cacheprovider tests --ignore=tests/integration -x -n auto`:
  1028 passed in 60.85 s.

CONFIRMED means traced in code. PLAUSIBLE means the path exists but the
runtime conditions were not reproduced.

## Verdict

**PASS WITH FINDINGS.** No P1. Fix S-1 to S-3 (P2) before the ticket closes;
S-2 needs a user decision, not a silent choice. Criteria 2–6 are correctly
left unticked: criteria 3 and 5 are open until the validation record lands.

## Per-criterion table

| Criterion | Result | Evidence |
| --- | --- | --- |
| 1. Frozen finite matrix | Met | Rows V1–X5 in `48-delivery-matrix.md` §1–5 with owner, rule, shape, scope, finished and missing evidence; retained ticket 41/43/44/45/46 slices listed under "Finished evidence retained". Later work split to issue 62 (R-4) and left out of scope (decision 15 production wiring, decision 18 resend). |
| 2. Intent before SQL, atomic relay, terminal before ack or dependent use; mandatory during outage | Met (code) | `DeliveryCapture.prepare/_reserve` reserve under the owner lock with `CUSTODY_SECONDS=0.75` (< 1 s control lock timeout); `save` inserts the relay in the owning transaction (trigger pins `mutation_xid`, profile and role). `dispatch_one` publishes D2 and `require_change(required=True)` before `transport`, D3 before `True`; `ingest` publishes before return; V1–V4 `require_published` before the 202. Mandatory V3/P3 run reads, reservation and relay in savepoints and fall back to `retain_gap` (`recovery_delivery_changes.py` `prepare`, `save`). Code review traced the remaining owners; R-1 (decision 39) made the woken-evaluation check atomic. |
| 3. Verify each row through public API/SDK/CLI or installed seam (N/O/S/R/C/L) | Partly | 27 gated installed cases across four files cover P1, D1–D5, X3, P2–P4, V1 owner events, V2 `work.request`, V3 withdrawal, V4/V5 and Q1/X4. Several cases in the matrix's own installed table have no installed case (S-1). Validation record pending. |
| 4. No bodies/credentials/free text; authn/authz; least privilege; storage/time/frame limits | Met, see S-2, S-5 | Closed strict states (`test_states_reject_bodies_credentials_free_text_status_paths_and_local_clocks`, `test_publisher_strings_become_stable_digests_only`); capsule ≤ 24 KiB, receipts ≤ 3 KiB by CHECK; caller guards run before every reservation (`ingest` calls `_manage` first); grants `SELECT,INSERT` + `UPDATE(terminal_receipt)` (`test_runtime_role_never_gets_delete_update_or_truncate_on_delivery_evidence`); `MAX_PENDING_RELAYS`, `MAX_GAPS`, `MAX_PRINCIPAL_GAPS`, page bounds; downgrade raises. |
| 5. Local checks, review, source inventory with evidence links | Partly | Native checks above pass. Code review done and resolved. Inventory row and section added, but issue and inventory records lag the implementation (S-3). Installed results pending. |
| 6. Restored work quarantined; no coverage claim | Met | No `coverageScopes` change; installed cases assert `coverageScopes == []`; custodian and reader count delivery records as deferred (`_delivery_parent`, decision 16); `restore_denials.py` untouched. |
| A06/E2/E3 dedup and retry | Met (slice) | V4 guard on every dedup return; deterministic keys (decision 17); D4 keeps `uncertain` and re-sends the same `messageId`. |
| A56/X5 no refund on failed or uncertain delivery | Met | Only a validated `ApiReceipt` reaches D3; P3 gap keeps the slot (decision 25); no path refunds `RELAY_BYTES` or a slot. |
| A77 no payload values in journals | Met | As criterion 4; backup `control-v81` classifies the three tables local-only. |
| A82 migration fenced; restore cannot erase | Met | `v0081` downgrade raises; relay/gap/enrollment immutability and `TRUNCATE` triggers; `SCHEMA_REVISION`, `TABLE_SET_VERSION` and `SUPPORTED_CATALOGS` bumped. |
| ADR 0002 | Met | Intent before change, terminal before ack, gaps keep the missing proof visible, terminal storage reserved and exhaustion denies new work without evicting evidence (R-4, decision 42). |
| AGENTS.md standards | Met, see S-7 | New functions have docstrings stating what they authenticate or refuse; descriptive names; no domain-specific behaviour in the core. |

## Matrix conformance

Every row is implemented as frozen, with the following checks:

- Operation catalogue `DELIVERY_OPERATIONS` matches decision 4 and the
  matrix scopes and deltas; `services.md`'s scope table matches the code
  (D2 `delivery` only, V3 `delivery` only, all others `accounting`+`delivery`).
- Decision 3: v0081 adds three tables and changes no `inbox`, `outbox`,
  `delivery_usage` or `delivery_publishers` column. Decision 14: `v0072` is
  untouched. Decision 15: `coordinator.poll` is unchanged. WP4/Q rows:
  `requester.py`, `goal_work.py`, `delegation_tracker.py` and
  `disclosure_broker.py` are untouched (decisions 11, 18).
- Decisions 39–42 are in code (`_require_woken_delivery` locks,
  `_require_pending_link`, `name_storage_change`, per-family adoption cursors
  with half of `MAX_ADOPTION_PAGES` each) and in `services.md`.
- Decision 22 is overstated by the startup check (S-5). The accounting
  coordination bullet is stale after decision 40 (S-4).

## Findings

| ID | Sev | Status | Location | Finding | Resolution |
| --- | --- | --- | --- | --- | --- |
| S-1 | P2 | CONFIRMED | `48-delivery-matrix.md` "Installed PostgreSQL cases" table; `tests/integration/test_recovery_delivery_*_postgres.py` | The matrix's installed table promises cases that do not exist: X1 (no legacy inbox or outbox row is adopted then processed and dispatched, and no restart mid-sweep; the coordinator file calls `adopt` but says it adopts nothing once V1 capture is present), V1 peer event normal and concurrent last publisher slot, V2 `task.input`, lost 202 reply and duplicate `messageId` race, V3 `task.cancel`, and Q2–Q4 (the matrix already names these as unit-only). X1 matters most: every upgraded agent has legacy rows, and adoption gates P1/P2/D2/V4. Unit tests exist for each (`test_adoption_*`, `test_v1_concurrent_duplicate_and_last_publisher_slot_have_one_winner`, `test_v2_lost_reply_retry_*`). | Owned by the installed-validation step (another worktree adds the installed cases or lists each missing cell in `48-validation.md`). |
| S-2 | P2 | PLAUSIBLE | `recovery_delivery_changes.py:save` (`charge(RELAY_BYTES)`, global control budget); issue 62; `services.md` relay budget | R-4 is recorded as a lifetime capacity bound, but its security angle is not. Relay bytes are charged to the shared control budget, never per publisher (`charge_publisher` is unused). An authenticated peer, staying within its 1,000-unprocessed-row limit, can send about 990 events (or more `work.request` messages) and permanently push the agent to `CONTROL_LIMIT`, after which every ordinary change for every principal, including the owner, is refused with 429. `implementation-and-operations.md` requires that one client cannot monopolise shared queues, and the spec's security obligations treat admitted peers as possibly hostile. The bound also caps the ticket 38/39 workload and soak runs, and issue 62 blocks none of 37–40. Ticket 48 did not create the shared charge (ticket 44/46/47 relays already charge it) but doubles its rate. | Recorded, no code change (`a82d848`). Decided by the coordinator under the user's "go with your recommendation" rule: no per-publisher bound in ticket 48, because it would change the frozen design (matrix decision 43). Issue 62 item 3 records the peer-exhaustion path and a "Blocks" note: issue 62, or a per-publisher bound it designs, must be resolved before tickets 37, 38 and 39 can pass. Those tickets carry a one-line dated pointer; their status and `Blocked by` are unchanged. `services.md` records the risk next to the relay budget. |
| S-3 | P2 | CONFIRMED | `issues/48-recovery-delivery-capture.md`; `31-source-coverage.md` ticket 48 section | The issue still says `Execution: Phase A matrix frozen.`. Its only comment cites decisions 1–17 and says O-1 "stays open", which decision 18 resolved. Nothing records the implementation, decisions 19–42, the code review or issue 62. The inventory row and section link the matrix and the pending validation but not the reviews or issue 62. | Resolved in the commit that records these resolutions. The issue's `Execution:` line describes the implemented state with the PR #52 link; criteria 2, 4 and 6 are ticked and 3 and 5 stay open for installed validation. A dated comment covers WP0–WP4, decisions 18–43, both reviews and issue 62. The `31-source-coverage.md` row and ticket 48 section link both reviews and issue 62. |
| S-4 | P3 | CONFIRMED | `48-delivery-matrix.md` "Accounting coordination with ticket 44", last bullet | "Releases (P1, P2, P3, D3, V2) change no storage bytes, so they have no quota relay" contradicts decision 40 (every relay's transaction commits a storage change and the capsule names it) and decision 26 (P2 names one). Decisions 26 and 28 carry "corrected by decision 40"; this bullet does not. | Resolved (`a82d848`). The bullet now says "Corrected by decision 40": the release moves no bytes, but the transaction's own relay charge commits a ticket 44 storage change that the capsule names. |
| S-5 | P3 | CONFIRMED | `store.py` `check_ready` delivery privilege probe; `services.md` migration paragraph; decision 22 | Startup refuses `UPDATE` only on the `capsule` column. A column-level `UPDATE` grant on `row_id`, `family`, `subject`, `intent_receipt`, `profile_sha256` or `mutation_xid` passes. The v0081 trigger still refuses such updates, so there is no bypass. The docs say startup refuses "any other `UPDATE`". The probe has the same shape as the 44/46/47 probes. | Resolved (`98e0adb`). `store.DELIVERY_EVIDENCE_PRIVILEGE_PROBE` refuses table-level `UPDATE`, `DELETE` and `TRUNCATE` on the three tables and any column-level `UPDATE` on every live `pg_attribute` column except the relay's `terminal_receipt`. Run against PostgreSQL 16 with a minimal schema: true for the shipped grants; false after granting `UPDATE(row_id)`, `UPDATE(capsule)` or table `UPDATE` on the relay table, `UPDATE(row_id)` on gaps, `UPDATE(profile)` on the enrollment, `DELETE` or `TRUNCATE`, without `UPDATE(terminal_receipt)`, and for a column added later (the old probe returned true for `UPDATE(row_id)` on the relay and gap tables). `test_startup_probe_refuses_every_delivery_update_grant_but_terminal_receipt` pins the probe and its use in `check_ready` and fails on the old source. `services.md` and decision 22 now state the exact rule. |
| S-6 | P3 | PLAUSIBLE | `reassessment.py:ingest` (oldest pending event, `SKIP LOCKED`); `coordinator.py:process_one`; `services.md` "Dependent use is fail-closed and ordered" | Under decision 31, an oldest pending event with an unpublished receipt terminal, a gap, or unfit legacy facts (skipped by adoption) blocks all event ingest. The block lasts until that event's history bound or `expiresAt` elapses and P3 expires it with a gap. This is fail-closed and accepted, but the docs give neither the duration nor a way to find the blocking row. | Resolved (`a82d848`). `services.md` now says the queue waits until custody publishes the terminal, adoption adopts the row, or (for a gapped or unfit row) the event's first bound elapses: `history_delete_by`, at most `history_retention_seconds` (30 days by default) after receipt, or payload removal. P3 then expires it. It gives an operator query (checked against PostgreSQL 16) that returns the oldest pending event with its relay, unpublished relay and gap status. |
| S-7 | P3 | CONFIRMED | `tests/integration/test_recovery_delivery_coordinator_postgres.py:9-12`; `coordinator.py` `dispatch_one` (190 lines), `delivery.py` `_receive` (169 lines) | The coordinator case docstring still says "Until the WP1 receive capture is merged", which is stale after `d3e2e9a`. `dispatch_one` and `_receive` grew by 34 and 40 lines into long, multi-phase functions. The phases are commented, but the AGENTS.md focused-function rule is strained. | Function length resolved (`685d049`): `_receive` (169 to 133 lines) now delegates the redelivery return (`_redelivered`), the public receipt document (`_receipt_document`) and the history bound (`_history_bound`); order of checks and writes is unchanged and all tests pass. `dispatch_one` stays as is: it is owned by the coordinator, whose installed case is under change in the validation worktree, and its phases are commented; a split is deferred to a later refactor. The stale coordinator case docstring is owned by the installed-validation step. |
| S-8 | P3 | PLAUSIBLE | `issues/62-capture-relay-storage-reclaim.md` §1 | Issue 62 names only the ticket 44, 46, 47 and 48 relay families. Other capture families also charge control storage per relay, for example `recovery_work` (24 KiB), `recovery_worker_launch` (32/96 KiB) and `recovery_derived_collection` (96 KiB). The issue does not say whether they are in scope. Whether their charges are permanent was not verified. | Resolved (`a82d848`). Issue 62 has a Scope section listing all 23 capture modules that charge control storage per relay, with sizes; every charge is permanent (no `DELETE FROM control.recovery_*`, no runtime `DELETE` grant on a recovery table, no negative relay charge in `src/`). The proposed scope, all families, is to be confirmed at triage. |

## Resolutions

Recorded 2026-11-23 on `claude/48-delivery-capture` after `1fe5154`. The
resolution column above names each commit. Native checks after the fixes:
`ruff format --check .`, `ruff check .`, `mypy` (665 source files),
`tools/check_imports.py`, `docs/contracts/v1/verify_spec.py` and
`pytest -q -n auto -p no:cacheprovider` all pass (1029 passed, 894 skipped;
`tests/test_delivery_capture*.py` 152 passed).
Installed PostgreSQL cases were not run here (S-1 is owned by the
installed-validation step).

## Checked and not raised

- `services.md` numbers: 124 MiB / 32 KiB ≈ 3,968 relays; ÷4 ≈ 990 events;
  ÷6 ≈ 660 sends; 4 MiB / 32 KiB = 128 safety relays. The outage, gap, adoption
  and grant paragraphs match the code, apart from S-5 and S-6.
- `31-source-coverage.md`: the `delivery` row stays uncovered, the restored
  work note stays quarantined, `coverageScopes` stays empty. The validation link
  is marked "to be written", which is acceptable while it is pending.
- Issue 62 and its map row agree (M5, blocked by 48 and 49, needs-triage). Its
  acceptance criteria keep restore fail-closed and need red-first security
  tests.
- Code review R-1 to R-4 resolutions are in code, tests and docs. The new
  tests named in the review exist and pass.
- Network services never capture (`active` returns `False` unless
  `kind == "agent"`). Enrollment runs in its own transaction.
- The fixture `tools/recovery_delivery_fixture.py` bounds stdin to 1 MiB and
  is test support only.
- Every commit carries `[skip ci]`. No Actions dispatch is implied.
