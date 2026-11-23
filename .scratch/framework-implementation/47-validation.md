# Ticket 47 validation

Ticket [47](issues/47-recovery-session-capture.md) and its frozen
[matrix](47-session-matrix.md). Pull request
[#51](https://github.com/pedrodcp/mycelial-maf/pull/51). Review findings and
their resolution are in [reviews/47-code-review.md](reviews/47-code-review.md)
and [reviews/47-standards-spec-review.md](reviews/47-standards-spec-review.md).

GitHub Actions is not used. Every commit carries `[skip ci]`.

## Environment recipe

The recipe is the same as in the [ticket 46 record](46-validation.md#environment-recipe):

- Postgres and Python base images come by digest from `mirror.gcr.io`, and
  Keycloak 26.8.1 by digest from `quay.io`.
- Temurin `21.0.13+9` is on `PATH`.
- `age` v1.3.2 is in a root-owned directory and named by `MYCELIAL_AGE_BINARY`.
- The image is built from the snapshot with
  `tools.service_image.prepare_image(image="mycelial-s47:local")`.
- Common variables: `MYCELIAL_SERVICE_IMAGE=mycelial-s47:local`,
  `MYCELIAL_FIXTURE_DATABASE_MIB=512`, `MYCELIAL_FIXTURE_AGENT_CPUS=2`.
- The new cases also need the gate `MYCELIAL_RECOVERY_SESSION_INTEGRATION=1`.
- Common pytest arguments: `-vv --tb=short --no-showlocals -p no:cacheprovider`.
- Installed cases run one at a time on a 2-CPU host, with no native checks in
  parallel.

## Tested sources

| Item | Value |
| --- | --- |
| Branch head | `2c74ba8` (decision 54) plus the installed-run cases of `fc69814` (tests and tools only) |
| Service image | `mycelial-s47:local`, `sha256:ef3060c38cd07a17069c4cde0cc1ae314c939c1ec5aefe95b90e70d11420549a`, built from `src` at `2c74ba8`. No `src` file changed after that |
| Test source | A snapshot equal to the worktree (`diff -rq -x __pycache__` over `src`, `tests`, `tools`, `integrations` is empty) |
| Develop base | `5e591d8` (ticket 46). Develop has not moved since |

## Native checks on `5cf998c`

```bash
uv sync --frozen --all-groups --no-editable --no-build-isolation --reinstall-package mycelial-maf
.venv/bin/ruff format --check .
.venv/bin/ruff check .
.venv/bin/mypy
.venv/bin/python tools/check_imports.py
.venv/bin/python docs/contracts/v1/verify_spec.py
.venv/bin/pytest -q -n auto -p no:cacheprovider
```

| Check | Result |
| --- | --- |
| ruff format | 651 files already formatted |
| ruff check | All checks passed |
| mypy | No issues in 651 source files |
| import boundaries | Passed |
| contract spec | Passed |
| pytest | 877 passed, 867 skipped, 0 failed, 53.81 s (65 s for all checks) |

The skipped tests are installed cases that need Docker and an explicit gate.

Earlier native checks on `80ab334` (S-4): 649 files, 821 passed, 859 skipped,
50.81 s. Notes on those numbers:

- `e797a9e` added only a type annotation. In the installed-run snapshot, mypy
  ran again through the snapshot's interpreter after it: no issues in 649
  source files. The snapshot venv's console scripts point at an older
  interpreter, so the snapshot checks ran as `.venv/bin/python -m mypy` and
  `.venv/bin/python -m pytest`.
- The snapshot's own pytest run on the same tree took 59.26 s (821 passed,
  859 skipped). The 50.81 s above is the run on `80ab334`. The counts match;
  only wall time differs between the two runs on the same host.

## Installed results on `2c74ba8`

Image `sha256:ef3060c38cd07a17069c4cde0cc1ae314c939c1ec5aefe95b90e70d11420549a`,
built from `src` at `2c74ba8` (decision 54). Each file runs as one pytest
command:

```bash
MYCELIAL_RECOVERY_SESSION_INTEGRATION=1 .venv/bin/python -m pytest -vv --tb=short --no-showlocals -p no:cacheprovider <file>
```

Run 1 covers the files that decision 54 and the new accounting cases touch.
Run 2 is the final clean pass of every session file, plus the legacy launch
and finish cases. Seconds are wall time per pytest command.

| File or case | Cases | Run 1 | Run 2 (final) |
| --- | --- | --- | --- |
| `test_recovery_session_schema_postgres.py` | 3 | — | 3 passed, 50 s |
| `test_recovery_session_interruption_postgres.py` | 7 | 7 passed, 1025 s | 7 passed, 1058 s |
| `test_recovery_session_decisions_postgres.py` | 2 | 2 passed, 65 s | 2 passed, 65 s |
| `test_recovery_session_continuation_postgres.py` (with `-s`) | 8 | — | 8 passed, 1297 s |
| `test_recovery_session_checkpoint_lifecycle_postgres.py` | 3 | — | 3 passed, 52 s |
| Legacy worker launch | 1 | — | 1 passed, 153 s |
| Legacy finish and stop | 1 | — | Failed, 102 s (`unauthenticated`, see below); rerun 1 passed, 148 s |

The schema, continuation and lifecycle files passed on the `b62bbed` image
(runs `c1` and `r1`, below). Decision 54 does not touch them; they ran again in
run 2 on this image.

The 23 session cases are:

- schema: 3;
- interruption: I2, I2 custody loss, I1, I5, I6, I2 with accounting, and I2
  with custody lost at the quota charge;
- decisions: D1–D3 and D5 reuse;
- continuation: K1 chain, second continuation, W2 removal, K1 custody outage,
  K1 source exit, K1 race, W5/I4, and W3 custody loss;
- lifecycle: 3.

The K1 diagnostics in run 2 matched the earlier runs. The outage was refused
with `journal_unavailable`. The restart interruption bound the published K1
root. The race loser met the bounded wait (`rate_limited`, HTTP 429).

The legacy finish case failed with `unauthenticated` in 2 of its 6 runs on
this host. Once the task outcome was `unauthenticated` (`b62bbed` image). Once
the test client's own request was refused while it waited for the published
decision (run 2). Both happened before any worker journal check, and the case
passed on every rerun. The root cause, probably identity provider or token
timing on this host, was not established.

### Earlier results on `b62bbed` (superseded)

Image `sha256:e9098b131abcd8c561ee93b2aa1ba46e68b7910b92e40f556911438ac0f19643`,
built from `src` at `b62bbed`. These runs found the product defect fixed by
decision 54 (defect 5) and fixtures 6–8. Superseded by the results above.

| File or case | First run | Rerun after fixture fixes |
| --- | --- | --- |
| schema (3) | 3 passed, 47 s | — |
| interruption (5) | 5 passed, 712 s | — |
| decisions (2) | 1 failed (unsorted scopes, defect 6), 50 s | 1 failed (product defect 5), 55 s |
| continuation (8) | 2 failed (fault replay, defect 7), 1199 s | 8 passed, 1273 s |
| lifecycle (3) | 3 passed, 47 s | — |
| Legacy replacement | 1 passed, 147 s | — |
| Legacy return: `return_pending`, `return_conflicting_use` | 2 passed, 310 s | — |
| Legacy checkpoint `checkpoint_created` | 1 passed, 159 s | — |
| Legacy checkpoint state-expiry removal | 1 passed, 183 s | — |
| Legacy launch | Failed (prefix race, defect 8), 158 s | 1 passed, 153 s |
| Legacy finish and stop | Failed (prefix race, defect 8), 158 s | Failed (`unauthenticated`), 129 s; then 1 passed, 161 s |
| Legacy stop with source loss | 2 passed, 314 s | — |
| `test_restore_disk_loss.py -s` | 1 passed, 26 s | — |

These replace the pre-`0f9fd9f` legacy results below: replacement, the two
return variants, `checkpoint_created` and the state-expiry removal all passed
after `0f9fd9f`.

## Installed results on `a13235eb…` (superseded)


Two clean passes of every new file, each file run as one pytest command:

```bash
MYCELIAL_RECOVERY_SESSION_INTEGRATION=1 .venv/bin/python -m pytest -vv --tb=short --no-showlocals -p no:cacheprovider <file>
```

| File | Cases | Pass 1 | Pass 2 |
| --- | --- | --- | --- |
| `test_recovery_session_schema_postgres.py` | 3 | 3 passed, 48 s | 3 passed, 50 s |
| `test_recovery_session_interruption_postgres.py` | 2 | 2 passed, 306 s | 2 passed, 304 s |
| `test_recovery_session_decisions_postgres.py` | 1 | 1 passed, 32 s | 1 passed, 34 s |
| `test_recovery_session_continuation_postgres.py` (with `-s`) | 6 | 6 passed, 916 s | 6 passed, 937 s |
| `test_recovery_session_checkpoint_lifecycle_postgres.py` | 3 | 3 passed, 47 s | 3 passed, 50 s |

The continuation file holds the chain, the second continuation, the W2
removal, the custody outage during K1, the interrupted K1 publication with
source exit, and two racing continuations. Pass 1 of the continuation file ran
before `e494ee7`, a two-line test addition to the restart case. That case was
rerun alone on the final snapshot: 1 passed, 161 s.

What the K1 cases showed in both passes:

- Custody outage: refused with `journal_unavailable`. Nothing changed.
- Interrupted publication: after restart, the interruption bound the published
  K1 root with the same record hash.
- Race: one winner. The loser hit the source's one-second bounded wait
  (`rate_limited`, HTTP 429) and its state did not change. The loser's recheck
  against the new job is covered only by unit tests.

### Legacy compatibility (ticket 31 worker cases and disk loss)

Fixture fix `0f9fd9f` replaced the single 64-record journal page with the paged
`all_records` reader in six ticket 31 worker modules. Cases that ran before it
used the weaker single-page read. Cases that ran after it read the whole prefix.

Run before `0f9fd9f` (first batch, image `a13235eb…`):

| Case | Result | Note |
| --- | --- | --- |
| Session replacement | Passed, 144 s | Single-page read; module changed by `0f9fd9f` |
| Return: `return_pending`, `return_conflicting_use` | Passed | Single-page read; module changed by `0f9fd9f` |
| Checkpoint `checkpoint_created` | Passed, 155 s | Single-page read; module changed by `0f9fd9f` |
| Checkpoint state-expiry removal | Passed, 177 s | Its own paged reader; module changed by `0f9fd9f` elsewhere |
| `test_restore_disk_loss.py -s` | Passed, 24 s | Not affected by `0f9fd9f` |
| Worker launch, finish and stop, stop with source loss (2), reconcile `reconcile_stopped` and `reconcile_lost_reply` | Failed | The worker record lay past the first page. This is the defect `0f9fd9f` fixes |

Run after `0f9fd9f` (second batch, same image):

| Case | Result |
| --- | --- |
| Worker launch | Passed, 148 s |
| Finish and stop | Passed, 147 s |
| Stop with source loss (2) | Passed, 311 s |
| Reconcile: `reconcile_stopped`, `reconcile_lost_reply` | Passed |
| Return `return_after_deadline` | **Failed**, see below |
| Reconcile `reconcile_after_deadline` | **Failed**, see below |

The cases that passed only before `0f9fd9f` go into the next full installed run.

The two deadline variants allow 30, 35 and 45 seconds for acceptance, input and
completion. On this 2-CPU host, acceptance alone took 21 s, so the completion
deadline passes before or during the run. Both variants also fail the same way
on the ticket 46 snapshot and image. This is host timing, not ticket 47. No
fix is claimed.

## Row × proof

Proof letters follow the matrix legend: N normal, O custody unavailable,
S interrupted before or after SQL, R exact retry or restart, C concurrent
conflict, L source loss. Every cell names the tests that exercise that proof,
found by reading the test names and bodies. "—" means not covered. A cell
whose proof does not apply to the row says "n/a" and why.

Unit modules (`tests/`): `U0` = `test_session_capture.py`,
`UC` = `test_session_capture_continuation.py`,
`UD` = `test_session_capture_decisions.py`,
`UI` = `test_session_capture_interruption.py`,
`UL` = `test_session_capture_checkpoint_lifecycle.py`,
`UW` = `test_session_capture_w2_removal.py`,
`UO` = `test_session_capture_continued_owners.py`.

Installed modules (`tests/integration/`, gate
`MYCELIAL_RECOVERY_SESSION_INTEGRATION=1`):
`IC` = `test_recovery_session_continuation_postgres.py`,
`II` = `test_recovery_session_interruption_postgres.py`,
`ID` = `test_recovery_session_decisions_postgres.py`,
`IS` = `test_recovery_session_schema_postgres.py`,
`IL` = `test_recovery_session_checkpoint_lifecycle_postgres.py`.
`T31R` = `test_recovery_worker_reconcile_postgres.py`, under the ticket 31 gate
`MYCELIAL_RECOVERY_WORKER_RECONCILE_INTEGRATION=1`.

Installed case names, shortened in the table:

| Short | Installed case |
| --- | --- |
| IC chain | `IC::test_captured_continuation_publishes_k1_and_its_chain_before_use` |
| IC again | `IC::test_a_continued_job_returns_and_continues_again_from_its_own_checkpoint` |
| IC removal | `IC::test_a_continued_jobs_checkpoint_removal_binds_its_w2_creation` |
| IC k1-outage | `IC::test_custody_outage_during_k1_changes_nothing_and_an_exact_retry_continues` |
| IC k1-exit | `IC::test_interrupted_k1_publication_with_source_exit_never_relaunches` |
| IC k1-race | `IC::test_two_racing_continuations_of_one_checkpoint_have_one_winner` |
| IC w5 | `IC::test_a_continued_jobs_reconciled_stop_binds_its_interruption_and_waits_for_custody` |
| IC w3-outage | `IC::test_custody_loss_at_a_continued_jobs_finish_falls_back_to_a_sticky_interruption` |
| II sweep | `II::test_restart_sweep_publishes_one_mandatory_interruption_of_the_exact_channel` |
| II sweep-outage | `II::test_restart_sweep_during_custody_loss_commits_a_sticky_gap_and_keeps_holds` |
| II own | `II::test_own_job_interruption_after_a_lost_outcome_publishes_and_denies_dependents` |
| II settle | `II::test_cancellation_of_a_lost_job_settles_only_after_its_interruption_is_published` |
| II lease | `II::test_lease_denials_during_custody_loss_write_nothing_and_release_nothing` |
| II acct | `II::test_restart_sweep_with_accounting_capture_publishes_without_a_quota_gap` |
| II acct-outage | `II::test_custody_lost_at_an_interruption_quota_charge_commits_the_page_with_a_quota_gap` |
| ID close | `ID::test_decision_jobs_publish_launch_and_close_and_degrade_without_custody` |
| ID reuse | `ID::test_a_published_decision_close_is_reused_only_by_its_live_runtime` |
| IS guard | `IS::test_upgrade_replaces_worker_job_foreign_keys_with_the_archive_guard` |
| IS backup | `IS::test_backup_round_trip_keeps_the_archived_captured_job_and_its_continuation` |
| IS marker | `IS::test_checkpoint_removal_marker_names_exactly_one_published_creation` |
| IL grants | `IL::test_runtime_role_cannot_delete_retained_checkpoint_metadata` |
| IL shorten | `IL::test_retention_policy_shortening_never_consumes_or_deletes_a_checkpoint` |
| IL scan | `IL::test_removal_publication_queries_run_under_runtime_grants` |
| T31R | `T31R::test_reconciled_stop_preserves_original_job_and_one_pending_place_without_replay` (`reconcile_stopped`, `reconcile_lost_reply`) |

Every installed case named here passed on the image built from `2c74ba8` (see
"Installed results on `2c74ba8`"). `II acct` and `II acct-outage` run with
accounting capture enrolled (decision 54). `ID reuse` runs with the accounting
and session scopes.

### W rows (continued jobs)

| Row | N | O | S | R | C | L |
| --- | --- | --- | --- | --- | --- | --- |
| W1 | `UC::test_replacement_names_the_k1_root_and_published_head_and_reuses_its_key`, `U0::test_replacement_advances_one_generation_without_moving_capacity`, `UO::test_w1_owner_publishes_one_replacement_before_returning_and_kills_the_old_token`; IC chain | `UC::test_custody_outage_refuses_ordinary_changes_before_any_mutation`, `UO::test_w1_owner_custody_outage_leaves_the_channel_unchanged`; — | `UC::test_a_pending_or_gapped_head_denies_before_custody` (a pending head denies the next change), `UO::test_w1_interrupted_sql_rolls_back_and_the_exact_retry_reuses_the_intent`, `UO::test_w1_publication_interrupted_after_sql_denies_use_until_published`; — | `UC::test_replacement_names_the_k1_root_and_published_head_and_reuses_its_key` (same key), `UO::test_w1_interrupted_sql_rolls_back_and_the_exact_retry_reuses_the_intent`; — | `UC::test_replacement_names_the_k1_root_and_published_head_and_reuses_its_key` (racing replacements share one key), `UC::test_change_keys_name_one_transition_of_one_generation`, `UO::test_w1_two_replacements_of_one_generation_have_one_winner` (owner level: the loser's old token is refused, nothing changes); — | `UO::test_w1_restart_publishes_the_retained_relay_with_its_original_clocks`, `UO::test_l_restore_replays_w1_w2_w3_with_original_identities_clocks_and_limits`; — |
| W2 | `UC::test_saved_checkpoint_identity_takes_only_owner_digests`, `UW::test_w2_producer_binds_the_state_byte_count_and_provider_agent`, `UW::test_publish_checkpoint_publishes_a_w2_creation_through_its_session_change`; IC chain, IC again | `UO::test_w2_owner_custody_outage_saves_and_charges_nothing`; — | `UO::test_w2_interrupted_sql_rolls_back_and_the_exact_retry_saves_one_checkpoint`, `UO::test_w2_publication_interrupted_after_sql_never_charges_twice`; — | `UC::test_saved_checkpoint_identity_takes_only_owner_digests` (deterministic ID), `UO::test_w2_interrupted_sql_rolls_back_and_the_exact_retry_saves_one_checkpoint`, `UO::test_w2_publication_interrupted_after_sql_never_charges_twice`; IC chain (exact retry returns the same checkpoint, one change) | `UO::test_w2_concurrent_saves_of_one_state_share_one_checkpoint_and_charge` (saved-checkpoint recheck under the storage lock); — | `UO::test_w2_retained_creation_publishes_its_original_metadata_without_bytes`, `UO::test_l_restore_replays_w1_w2_w3_with_original_identities_clocks_and_limits`; — |
| W3 | `UC::test_finish_and_return_release_exactly_one_hold_with_stop_evidence`, `U0::test_only_stop_evidence_releases_exactly_one_hold`, `UO::test_w3_owner_finish_releases_one_hold_and_publishes_before_acknowledging`; IC chain, IC again | `UC::test_custody_outage_refuses_ordinary_changes_before_any_mutation`; IC w3-outage (falls back to an I1 gap; holds kept) | `UO::test_w3_interrupted_sql_rolls_back_every_hold_and_the_retry_releases_once`, `UO::test_w3_publication_interrupted_after_sql_keeps_capacity_reuse_denied`; — | `UC::test_change_keys_name_one_transition_of_one_generation`, `UO::test_w3_interrupted_sql_rolls_back_every_hold_and_the_retry_releases_once`; — | `UC::test_change_keys_name_one_transition_of_one_generation` (one key per generation), `UO::test_w3_finish_racing_a_replacement_has_one_winner` (either order); — | `UO::test_w3_publication_interrupted_after_sql_keeps_capacity_reuse_denied`, `UO::test_l_restore_replays_w1_w2_w3_with_original_identities_clocks_and_limits`; — |
| W4 | `UC::test_finish_and_return_release_exactly_one_hold_with_stop_evidence`, `UO::test_w4_owner_returns_one_pending_place_and_publishes_before_acknowledging`, `UO::test_w4_elapsed_bound_records_a_finish_without_a_pending_place`; IC again | `UC::test_custody_outage_refuses_ordinary_changes_before_any_mutation`, `UO::test_w4_custody_outage_falls_back_to_the_interruption_and_keeps_holds`; — | `UO::test_w4_interrupted_sql_rolls_back_and_falls_back_to_the_interruption`, `UO::test_w4_publication_interrupted_after_sql_is_published_from_the_relay`; — | `UC::test_change_keys_name_one_transition_of_one_generation`; — | `UO::test_w4_owner_cancellation_after_the_intent_wins_and_the_return_changes_nothing`; — | `UO::test_w4_publication_interrupted_after_sql_is_published_from_the_relay`, `UO::test_l_a_terminal_lost_with_the_source_leaves_the_published_prefix_authoritative`; — |
| W5 | `UC::test_reconciled_stop_binds_the_exact_published_interruption`, `U0::test_reconciled_stop_keeps_the_original_revocation_clock`, `UO::test_w5_owner_binds_the_published_interruption_and_publishes`; IC w5 | `UC::test_reconciled_stop_is_refused_without_a_published_interruption`, `UC::test_an_interruption_over_an_unpublished_root_never_authorizes_reconciliation`; IC w5 (refused during custody loss, nothing moves) | `UO::test_w5_i4_interrupted_sql_rolls_back_and_the_retry_binds_the_same_interruption`, `UO::test_w5_i4_publication_interrupted_after_sql_is_retried_without_repeating_sql`; — | `UO::test_w5_i4_publication_interrupted_after_sql_is_retried_without_repeating_sql`; IC w5 (retry after custody returns; exact repeat is a no-op) | `UO::test_w5_i4_two_reconciliations_have_one_winner_and_a_different_observer_conflicts`; — | `UO::test_w5_i4_publication_interrupted_after_sql_is_retried_without_repeating_sql`, `UO::test_l_restore_replays_the_interruption_and_the_reconciled_stop_it_authorized`; — |
| W6 | `UC::test_before_state_binds_the_untracked_running_step_of_the_published_head`, `UC::test_a_row_that_is_not_the_published_head_is_refused`, `UO::test_w1_owner_publishes_one_replacement_before_returning_and_kills_the_old_token` (owner W1 before-state is `running`); IC chain (W3 before-state is `running`), II own (I1 before-state is `running`) | n/a (no record) | n/a (no record) | n/a (no record) | n/a (no record) | `UO::test_l_a_restored_running_job_stays_unknown_and_keeps_its_captured_expiry`; — |

### D rows (decision jobs)

| Row | N | O | S | R | C | L |
| --- | --- | --- | --- | --- | --- | --- |
| D1 | `UD::test_d1_launch_is_published_before_the_process_is_dispatched`; ID close | `UD::test_d1_custody_outage_refuses_the_launch_and_starts_no_process`; ID close (`launch_custody`) | `UD::test_d1_interrupted_before_sql_retry_reuses_the_reserved_clocks`, `UD::test_d1_unpublished_launch_never_dispatches_and_publishes_historically`; — | `UD::test_d1_interrupted_before_sql_retry_reuses_the_reserved_clocks`, `UD::test_d1_retry_with_changed_launch_facts_is_a_conflict`; ID reuse (a new runtime is refused the spent invocation) | `UD::test_d1_concurrent_launches_respect_the_two_slot_limit`; — | `UD::test_d1_unpublished_launch_never_dispatches_and_publishes_historically`; — |
| D2 | `UD::test_d2_close_releases_the_slot_only_after_its_published_terminal`; ID close | `UD::test_d2_custody_loss_degrades_to_a_lost_close_and_a_failed_decision`; ID close (`close_custody`) | `UD::test_d2_unpublished_close_keeps_the_slot_and_the_result`, `UD::test_d2_interrupted_close_leaves_only_an_intent_and_reconciles`; — | `UD::test_d2_interrupted_close_leaves_only_an_intent_and_reconciles`; — | `UD::test_d2_close_racing_a_reconciliation_has_one_winner`; — | `UD::test_d2_uncaptured_legacy_job_degrades_to_an_uncaptured_lost_close`; — |
| D3 | `UD::test_d3_lost_close_revokes_the_session_and_keeps_the_slot`; — | `UD::test_d3_commits_a_gap_during_custody_outage_and_denies_dependents`, `UD::test_d3_unauthenticated_chain_still_commits_with_a_gap`; ID close (degraded close commits a gap) | `UD::test_d3_unpublished_lost_close_is_published_later_without_rerunning`, `UD::test_d3_interrupted_lost_close_retry_reuses_the_reserved_clock`; — | `UD::test_d3_interrupted_lost_close_retry_reuses_the_reserved_clock`; — | n/a (matrix lists no C for D3) | `UD::test_d3_unpublished_lost_close_is_published_later_without_rerunning`; — |
| D4 | `UD::test_d4_reconciles_a_lost_job_and_keeps_its_original_revocation`, `UD::test_d4_reconciles_a_job_that_was_never_closed`; — | `UD::test_d4_custody_outage_is_refused_and_keeps_the_slot`, `UD::test_d4_legacy_uncaptured_job_keeps_its_slot`; — | `UD::test_d4_interrupted_before_sql_retry_reuses_clock_and_evidence`, `UD::test_d4_unpublished_close_is_not_acknowledged_until_published`; — | `UD::test_d4_interrupted_before_sql_retry_reuses_clock_and_evidence`; — | `UD::test_d4_two_reconciliations_close_once`; — | `UO::test_l_restore_replays_d4_with_the_lost_close_clock_or_keeps_the_slot` (with and without the D4 terminal); — |
| D5 | `UD::test_d5_reuses_a_retained_result_only_after_its_published_close`; ID reuse | n/a (guard; refusal cases below) | `UD::test_d5_refuses_reuse_while_the_close_is_pending`, `UD::test_d5_refuses_reuse_while_a_gap_exists`, `UD::test_d5_refuses_reuse_when_the_published_close_differs_from_the_row`, `UD::test_d5_refuses_reuse_of_an_uncaptured_close`; — (see note 2) | n/a | n/a | n/a |

### I rows (interruption and denials)

| Row | N | O | S | R | C | L |
| --- | --- | --- | --- | --- | --- | --- |
| I1 | `UI::test_own_job_interruption_is_mandatory_bound_and_published_after_commit`, `UI::test_post_dispatch_fault_interrupts_the_exact_running_row`, `UI::test_failed_return_interrupts_the_original_channel_and_reraises`; II own | `UI::test_custody_outage_commits_the_restriction_with_a_sticky_gap`; IC w3-outage (I1 fallback commits a gap) | `UI::test_interrupted_sql_rolls_back_and_an_exact_retry_reuses_the_key_and_ids`, `UI::test_publication_failure_leaves_the_relay_pending_until_publish_due`; II settle (terminal lost after commit, published by `publish_due`) | `UI::test_interrupted_sql_rolls_back_and_an_exact_retry_reuses_the_key_and_ids`; II own (exact retry is a no-op) | `UI::test_two_runtimes_sweeping_record_one_interruption_per_channel`; — | `UO::test_l_restore_replays_the_interruption_and_the_reconciled_stop_it_authorized` (restore reader over a seeded I1 record, not one written by `interrupted`); — |
| I2 | `UI::test_restart_sweep_is_bounded_ordered_and_resumes_with_the_same_keys`, `UI::test_poll_sweeps_before_publishing_and_an_outage_does_not_stop_scheduling`; II sweep, II acct (with accounting: no quota gap, relay charge owned by the interruption) | `UI::test_custody_outage_commits_the_restriction_with_a_sticky_gap`; II sweep-outage, II acct-outage (custody lost at the page's quota reservation: the page commits with a sticky quota gap and the service keeps polling; a second page is unit-only, since more than 16 abandoned channels are not cheap on this rig) | `UI::test_publication_failure_leaves_the_relay_pending_until_publish_due`; IC k1-exit (the restart sweep of an abandoned continued channel), II acct-outage (the relay is published after custody returns) | `UI::test_restart_sweep_is_bounded_ordered_and_resumes_with_the_same_keys`; — | `UI::test_two_runtimes_sweeping_record_one_interruption_per_channel`; — | `UI::test_an_expired_or_closed_task_keeps_its_original_clocks_when_swept`; II sweep (restore replay after a custodian restart) |
| I3 | `UI::test_unpublished_or_legacy_root_is_marked_and_never_names_a_parent`, `UI::test_a_published_root_without_a_parent_is_refused_and_gaps`, `UI::test_unrepresentable_facts_or_an_unauthenticated_root_still_restrict`; IC k1-exit (accepts a `pending` or `published` K1 root) | `UI::test_custody_outage_commits_the_restriction_with_a_sticky_gap`; — | n/a | n/a | n/a | n/a |
| I4 | `UC::test_first_job_reconciliation_binds_the_published_interrupt_record`, `UC::test_first_job_interrupt_must_match_generation_session_and_revocation`, `UC::test_interrupt_binding_is_omitted_from_legacy_reconciliation_bindings`, `UO::test_w5_owner_binds_the_published_interruption_and_publishes`; T31R (`reconcile_stopped`), IC w5 | `UC::test_reconciled_stop_is_refused_without_a_published_interruption`, `UO::test_i4_a_pending_interruption_denies_reconciliation_and_keeps_holds` (pending interrupt refused); IC w5 | `UO::test_w5_i4_interrupted_sql_rolls_back_and_the_retry_binds_the_same_interruption`, `UO::test_w5_i4_publication_interrupted_after_sql_is_retried_without_repeating_sql` (continued-job form; the first-job form is installed only, T31R); — | T31R (`reconcile_lost_reply`: the lost reply is retried with the same intent) | `UO::test_w5_i4_two_reconciliations_have_one_winner_and_a_different_observer_conflicts` (continued-job form); — | `UO::test_l_restore_replays_the_interruption_and_the_reconciled_stop_it_authorized`; — |
| I5 | `UI::test_a_lost_job_settles_only_from_its_published_interruption`; II settle | `UI::test_a_pending_gapped_or_missing_interruption_blocks_settlement`; II settle (refused while the terminal is pending) | n/a (guard) | n/a | n/a | n/a |
| I6 | `UI::test_denials_never_stop_release_or_settle`; II lease | II lease (custody stopped) | n/a (no SQL) | n/a | n/a | `UO::test_l_a_restored_running_job_stays_unknown_and_keeps_its_captured_expiry`, `UO::test_l_restore_replays_w1_w2_w3_with_original_identities_clocks_and_limits` (captured `expiresAt` kept; a restore revocation only shortens it) |

### K rows (continuation and retained checkpoints)

| Row | N | O | S | R | C | L |
| --- | --- | --- | --- | --- | --- | --- |
| K1 | `U0::test_continuation_keeps_the_attempt_and_never_extends_the_original_bound`, `UC::test_continuation_reuses_the_frozen_key_and_uuid4_identities`, `UC::test_continuation_never_extends_the_previous_bound_or_changes_the_attempt`; IC chain, IC again, IS guard | `U0::test_unavailable_custody_refuses_ordinary_changes_and_gaps_mandatory_ones` (generic capture, not the K1 owner); IC k1-outage | — (no producer-level unit test); IC k1-exit | `UC::test_continuation_reuses_the_frozen_key_and_uuid4_identities`; IC k1-outage (same key and derived IDs after custody returns) | — (no producer-level unit test); IC k1-race (one winner; the loser met the bounded wait) | IC k1-exit (historical publication, no relaunch), IS backup |
| K2 | `UC::test_k2_accepts_only_the_published_unchanged_w2_creation`, `UC::test_continuation_needs_the_previous_continued_jobs_published_stop`, `U0::test_custodian_requires_a_committed_stop_and_checkpoint_before_continuation`; IC chain and IC again (`supervisor_stop_unknown` before the stop) | n/a (guard) | n/a | n/a | n/a | n/a |
| K3 | `UL::test_expired_checkpoint_is_refused_without_consuming_or_custody`, `UL::test_unexpired_checkpoint_passes_the_expiry_guard`; IL shorten, IC removal (`checkpoint_unavailable` after removal) | `UL::test_expired_checkpoint_is_refused_without_consuming_or_custody` (needs no custody); — | n/a | n/a | n/a | `UL::test_restore_keeps_the_captured_bound_and_only_shortens_it`; — |
| K4 | `UL::test_removal_publication_binds_the_consuming_continuation`, `UL::test_custodian_binds_a_removal_to_its_creation_and_consuming_continuation`, `UW::test_w2_removal_is_published_after_its_creation_and_bound_to_it`, `UW::test_w2_checkpoint_consumed_by_k1_binds_the_continuation`; IC removal, IS marker, IL scan | `UL::test_unavailable_custody_keeps_a_consumed_removal_pending`, `UL::test_removal_publication_outage_and_exact_retry_change_nothing`, `UW::test_custody_outage_keeps_a_w2_removal_pending_without_writes`; — | `UW::test_interrupted_publication_retries_the_same_record_and_marks_once`; — | `UL::test_removal_publication_outage_and_exact_retry_change_nothing`, `UW::test_interrupted_publication_retries_the_same_record_and_marks_once`; IC removal (exact retry publishes nothing new) | n/a (matrix lists no C for K4) | `UL::test_restore_reader_requires_the_same_consumption_binding`, `UW::test_restore_reader_joins_a_w2_removal_and_its_consumption`; IC removal (restore replay) |
| K5 | `UL::test_no_source_path_deletes_retained_checkpoint_metadata`, `UL::test_runtime_role_has_no_delete_privilege_on_retained_metadata`; IL grants, IS backup | n/a (guard) | n/a | n/a | n/a | n/a |

### Uncovered cells

Every cell now has at least one test. `UO` (`tests/test_session_capture_continued_owners.py`)
added the cells that had no test before: W1 L; W2 O, S, C, L; W3 S, L; W4 S,
C, L; W5 S, C, L; W6 L; I6 L; D4 L; I1 L; I4 S, C, L.

Covered by unit tests only (no installed case):

- W1 O, S, R, C, L; W2 O, S, C, L; W3 R, C, S, L; W4 O, R, S, C, L; W5 S, C, L.
- W6 L; I6 L; I4 S, C, L; I1 L.
- D1 S, C, L; D2 S, R, C, L; D3 N, S, R, L; D4 N, O, S, R, C, L.
- D5 refusals; I1 C; I2 R, C; I3 O.
- K3 O, L; K4 O, S.

Limits of the unit evidence:

- I4 S and C cover the continued-job form only. The ticket 31 first-job form
  (`propose_reconciled_stop`, `reserve_stop`, `retain_stop`) is covered by its
  installed reconcile cases.
- The I1 L test replays a hand-built I1 record that passes
  `validate_completion`, not one written by `WorkerStore.interrupted`.
- UO's fake custody reproduces the custodian's `journal_conflict` for a
  different plan under one key. The real `SessionCapture` retry path is
  covered by `tests/test_session_capture_review.py`.
- C cells model concurrency as serialized callers, because the storage and
  row locks serialize the owners.

Notes:

1. The W rows' tests in `UO` drive the real owners (`replace_session`,
   `checkpoint`, `finish`, `return_pending`, `reconcile_stopped`) over a fake
   source and an independent fake custody. The older W unit tests drive
   `begin_job_change` and `complete_job_change` directly.
2. D5's refusal path has no installed seam. A retained result is cached only
   after a published D2, and decision 31 caches nothing for any other close.
   So no installed sequence holds a cached result with an unpublished close.
   The unit tests cover the refusal directly.
3. I1 C (an interrupt racing a finish or replacement) has no installed seam
   without a fault hook between the finish intent and its SQL.

## Defects found by the installed runs

One product defect was found (item 5), fixed by decision 54. All other defects
were in fixtures or the test harness.

1. Journal reads stopped at the first 64-record page. Retention records from
   ticket 41 push worker and session records past it, so a "nothing published"
   check could not see them. All session and ticket 31 worker cases now use the
   paged `all_records` reader (`0e18e31`, `ccef3f3`, `0f9fd9f`).
2. The custody-loss case started the service with custody already down. A new
   runtime gets its coordinator lease only by publishing through custody, and
   the restart sweep is fenced on that lease, so the sweep never ran. This is
   the intended guard. The fixture fault `session_reserve_exit` now stops the
   custodian at the sweep's own reservation (decision 50).
3. The decisions fault refused only the D2 preparation, so the degraded D3 close
   still published. The fault now fails every custody call from the close.
4. The continuation cases ran on the host, where there is no producer profile
   or custody socket. A new driver,
   `tools/recovery_session_continuation_fixture.py`, runs every step inside the
   service container (decision 51).
5. Product defect, found by `ID reuse` on the `b62bbed` image. With accounting
   and session capture both active, `SessionCapture.save` charged its relay
   bytes (`recovery_session_changes.py`, `store.charge`) with no quota owner
   bound in the D2/D3/D4 close transactions. `QuotaCaptureTransaction.prepare`
   refused the ordinary D2 charge with `journal_capture_pending`, so D2 always
   degraded to D3. The D3 safety charge then recorded a quota gap, and
   `RuntimePool.begin` raised after commit. Every captured check failed closed
   and kept its slot occupied. Interruptions had the same gap by reading the
   code. Fixed by decision 54 (`2c74ba8`): every session relay charge binds
   the reserved session intent as its quota owner. `ID reuse` now passes and
   asserts no accounting gap. `II acct` and `II acct-outage` cover the
   interruption path with accounting enrolled.
6. `ID reuse` registered unsorted scope lists, which the registry refuses
   (`recovery_journal.py:256`), so its custodian would not start. The lists
   are now sorted (`ec7a5e1`).
7. The `session_reserve_exit` fault replaced `_session_chain`, which the
   custodian also runs when it replays earlier session changes at start-up.
   An armed custodian therefore died while starting after K1 (`IC w5`,
   `IC w3-outage`). The fault now wraps `_execute` and exits only on a live
   reservation (`a670397`). The new `interrupt_quota_exit` fault works the
   same way, for the first quota reservation owned by an interruption.
8. The ticket 31 launch and finish cases compared the full journal prefix
   after a custodian restart, while the live service kept adding retention
   records. The single-page read had hidden this. They now require the earlier
   prefix unchanged and no new launch or stop record (`ddaf8bc`).
9. Once on the `b62bbed` image, the legacy finish case ended with the task
   `failed` (`outcomeReason: unauthenticated`), before any journal check. It
   passed in every other run. This is a one-off identity flake on the rig;
   no fix is claimed.

## Not done or uncertain

- The two legacy deadline variants above still fail on this host.
- `run_prepared` stores the job dictionary it receives. A stale dictionary is
  refused later (fail closed), but the row is written first. Only trusted
  internal callers reach it.
- WP5's two cases ran twice, not three times.
- On the decision 54 image, each session file ran once in the final pass.
  Decisions and interruption also ran once before it. No second full pass of
  all five files was run on that image.
- The I2 page boundary under a quota gap is unit-only. An installed case would
  need more than `INTERRUPT_BATCH` (16) abandoned captured launches.
- The legacy finish case's intermittent `unauthenticated` failure (2 of 6 runs)
  is not root-caused.
- Checkpoint retention capture moved to [ticket 61](issues/61-checkpoint-retention-capture.md).
- The `session` scope stays uncovered. Ticket 49 qualifies linkage and ticket
  50 owns re-enablement. Restored work stays quarantined.
