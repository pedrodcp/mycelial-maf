# Ticket 48 validation

Ticket [48](issues/48-recovery-delivery-capture.md) and its frozen
[matrix](48-delivery-matrix.md). Review findings and their resolution are in
[reviews/48-code-review.md](reviews/48-code-review.md) and
[reviews/48-standards-spec-review.md](reviews/48-standards-spec-review.md).

GitHub Actions is not used. Every commit carries `[skip ci]`. Local component
validation does not establish Linux sandbox, workload or release
qualification.

## Environment recipe

The recipe is the same as in the [ticket 47 record](47-validation.md#environment-recipe):

- Postgres and Python base images come by digest from `mirror.gcr.io`, and
  Keycloak 26.8.1 by digest from `quay.io`.
- A rootful `dockerd` (29.10.0) runs in the background on a 4-vCPU host; the
  cases run one at a time, as on a 2-CPU host.
- Temurin `21.0.13+9` is on `PATH`.
- The image is built from a snapshot copy of the worktree, with its own venv
  (`uv sync --frozen --all-groups --no-editable --no-build-isolation
  --reinstall-package mycelial-maf`), by
  `tools.service_image.prepare_image(image="mycelial-s48:local")`. The tests
  import the installed package, so the snapshot venv is resynced and the
  image rebuilt after every `src` change.
- Common variables: `MYCELIAL_SERVICE_IMAGE=mycelial-s48:local`,
  `MYCELIAL_FIXTURE_DATABASE_MIB=512`, `MYCELIAL_FIXTURE_AGENT_CPUS=2`.
- Every file runs with `MYCELIAL_RECOVERY_DELIVERY_INTEGRATION=1` plus its own
  gate (table below).
- Common pytest arguments: `-vv --tb=short --no-showlocals -p no:cacheprovider`.
- Installed cases run one file at a time, with no native checks in parallel.

## Tested sources

| Item | Value |
| --- | --- |
| Source under test | `9b18eec`: `claude/48-it`, which merges `claude/48-delivery-capture` at `d6977a0` (final ticket 48 `src`) |
| Service image | `mycelial-s48:local`, `sha256:de93d10be6214ded571084255427e5d25a2a5b6151f95db542ff331bd39e0bb6`, built from `src` at `9b18eec`. No `src` file changed after that |
| Test source | `ed9392b` and later (tests, tools and this record only). The snapshot equals the worktree (`diff -rq -x __pycache__` over `src`, `tests`, `tools`, `integrations` is empty) |
| Branch base | `069a8e2` (full ticket 48 implementation) |

## Native checks

Run in the snapshot (equal to the worktree at `ef641a9` plus this record) on
the final source:

```bash
uv sync --frozen --all-groups --no-editable --no-build-isolation --reinstall-package mycelial-maf
.venv/bin/python -m ruff format --check .
.venv/bin/python -m ruff check .
.venv/bin/python -m mypy
.venv/bin/python tools/check_imports.py
.venv/bin/python docs/contracts/v1/verify_spec.py
.venv/bin/python -m pytest -q -n auto -p no:cacheprovider
```

| Check | Result |
| --- | --- |
| ruff format | 665 files already formatted, 0.2 s |
| ruff check | All checks passed, 0.2 s |
| mypy | No issues in 665 source files, 29.3 s |
| import boundaries | Passed, 3.1 s |
| contract spec | Passed (3329 files), 4.1 s |
| pytest | 1029 passed, 897 skipped, 0 failed, 60.26 s |

The skipped tests are installed cases that need Docker and an explicit gate.

## Installed results on `9b18eec`

Image `sha256:de93d10be6214ded571084255427e5d25a2a5b6151f95db542ff331bd39e0bb6`.
Each file runs as one pytest command:

```bash
MYCELIAL_RECOVERY_DELIVERY_INTEGRATION=1 <file gate>=1 .venv/bin/python -m pytest -vv --tb=short --no-showlocals -p no:cacheprovider <file>
```

Run `z` is the final pass of every file below, one at a time, after the last
fixture fix that touched it except where a rerun column is filled. Reruns
are on the same image; "alone" means the failing case alone. Seconds are wall
time per pytest command. **The pass is not clean**: see the triage below. No failure is caused by
ticket 48 `src`; items 4–6 are pre-existing or environment limits.

| File | Gate | Cases | Final pass `z` | Reruns |
| --- | --- | --- | --- | --- |
| `test_recovery_delivery_receive_postgres.py` | delivery only | 10 | 9 passed, 1 failed (V3 withdrawal, D-1), 494 s | V3 alone: failed the same way, 117 s; after decision 44 the corrected case alone: 1 passed, 120 s (`d44-v3`) |
| `test_recovery_delivery_coordinator_postgres.py` | delivery only | 12 | 12 passed, 312 s | — |
| `test_recovery_delivery_ingest_postgres.py` | delivery only | 6 | 6 passed, 370 s | — |
| `test_recovery_delivery_requester_postgres.py` | delivery only | 2 | 1 passed, 1 failed (unsent case, publication race, fixture), 286 s | alone: passed, 142 s; whole file after the fix: 2 passed, 301 s |
| `test_recovery_reassessment_postgres.py` | `MYCELIAL_RECOVERY_GOAL_ACCOUNTING_INTEGRATION` | 1 | 1 passed, 68 s | — |
| `test_recovery_consent_postgres.py` | `MYCELIAL_RECOVERY_CONSENT_INTEGRATION` | 11 | 11 passed, 270 s | — |
| `test_recovery_history_bound_postgres.py` | `MYCELIAL_RECOVERY_HISTORY_BOUND_INTEGRATION` | 4 | 4 passed, 112 s | — |
| `test_recovery_capture_postgres.py` | `MYCELIAL_RECOVERY_CAPTURE_INTEGRATION` | 9 | 7 passed, 1 failed (pending coordinator publication, fixture), 1 skipped, 162 s | alone: failed the same way; whole file after the fix: 8 passed, 1 skipped, 184 s |
| `test_recovery_approved_action_postgres.py` | `MYCELIAL_RECOVERY_APPROVED_ACTION_INTEGRATION` | 4 | 1 passed, 3 failed (`journal_forbidden`), 287 s | whole file with delivery scopes: same 3 failed, 295 s. Same 3 fail on the ticket 47 image (pre-existing) |
| `test_recovery_disclosure_action_postgres.py` | `MYCELIAL_RECOVERY_ACTION_INTEGRATION` | 4 | 4 passed, 364 s | — |
| `test_delivery_postgres.py` | `MYCELIAL_DELIVERY_INTEGRATION` | 11 | 10 passed, 1 failed (owner event HTTP/SDK/CLI, no native credential store), 93 s | alone: failed the same way, 61 s |
| `test_recovery_session_schema_postgres.py` | `MYCELIAL_RECOVERY_SESSION_INTEGRATION` | 3 | 3 passed, 52 s | — |
| `test_work_postgres.py` (whole file) | `MYCELIAL_WORK_INTEGRATION` | 20 | 13 passed, 7 failed (15 s acceptance windows), 1182 s | lost-reply case alone: failed the same way, 104 s. It and the token-scope case also fail on the ticket 47 image (pre-existing) |

The capture skip is the existing upgrade case that needs the pre-fix
`b9ac054` image.

### Triage of every failure

| # | Case | Class | Cause and evidence | Fix |
| --- | --- | --- | --- | --- |
| 1 | receive `test_v3_withdrawal_commits_with_a_gap_during_outage_and_records_the_later_receipt` (renamed `test_v3_withdrawal_commits_with_a_gap_during_outage_and_stays_refused_until_recovery`) | Test expectation, resolved by matrix decision 44 (D-1) | See "Defects found". Deterministic in 5 runs; a fault-logging debug image shows `work.py` `receive` raising `journal_capture_pending` for every redelivery after custody returns, because the ticket 41 sticky record gap stands | The case now asserts decision 44: the stop is committed, the redelivery is refused 503 twice, no relay is added and the gap is unchanged. Run `d44-v3` on the final image: 1 passed, 120 s |
| 2 | requester `test_claimed_but_unsent_request_is_never_resent_after_restart` | Fixture race | The driver exits before the N1 terminal, but the live requester service's publication poll can publish the retained claim before the host reads it, so the claim was `published=True`. Passed alone and after the fix | `ef641a9`: assert one `dispatch_claimed` claim without fixing its published flag (`test_recovery_delivery_requester_postgres.py:204`) |
| 3 | capture `test_pending_coordinator_publication_blocks_eligible_delivery_and_renewal` | Fixture gap (ticket 43 case vs ticket 48 rules) | Three causes, found with a traceback-printing copy: the event publisher was `UUID(int=301)`, which the closed delivery types refuse (`journal_invalid_request` from `DeliveryStore.receipt_state`; delivery, like approval records, accepts only UUIDv4 principals); the fence fault raised on the coordinator's own delivery terminals (decision 30 publishes them first); and the standalone enqueue had no D1 intent reserved on its holder (decision 29) | `ef641a9`: v4 publisher, delivery terminals pass through the fault, `reserve_and_enqueue`. Whole file then passed |
| 4 | approved `test_approved_resume_…[approved-resume-custody-outage]`, `test_withdrawn_grant_…[revoke]`, `[expire]` | Pre-existing harness gap (not ticket 48) | The action proposal is refused `journal_forbidden` (403) because these two cases register no `deletion` scope while the broker body has a ticket 41 first bound. With `deletion` the proposal passes, but the host-side `b.broker.inspect` (`:291`, `:501`) then needs a producer profile (`journal_profile_required`). The same 3 cases fail identically on the ticket 47 image and snapshot (run `t47-approved`) | Not fixed. Proposed: register `deletion` at `test_recovery_approved_action_postgres.py:266` and `:475` and read the broker state through the source SDK with the producer profile instead of the host broker at `:291`, `:354`, `:501`. `ef641a9` only adds the `accounting` and `delivery` scopes that e258fa3 missed |
| 5 | delivery `test_owner_event_http_sdk_cli_fresh_proof_and_receipt_semantics` | Environment | `NativeCredentials` needs the Linux Secret Service keyring; this container has none (`IdentityDenied: native_credentials_unavailable_use_explicit_ephemeral` at `test_delivery_postgres.py:580`), before any delivery behaviour | Not fixed. Run on a host with a Secret Service session |
| 6 | work: lost delivery reply, both input-deadline variants, owner approval, token scope, changed content; explicit decline | Host timing (pre-existing) | Six use the default 15 s acceptance window (`test_work_postgres.py:447`, `:1039`); their requests are `expired` (the owner-approval case finds no pending proposal) before acceptance on this host, as the file's own comment warns (11–12 s of authority round trips plus about 3.5 s of acceptance). The lost-reply and token-scope cases fail the same way on the ticket 47 image (run `t47-worklost`). The explicit-decline case (`work_environment1`) ended `uncertain` after 1 of 2 candidates; it was not triaged further | Not fixed. Proposed: raise the default window, or run on a faster host |

### Superseded runs on earlier images

- `sha256:d2e35b9c…` (`069a8e2`) and `sha256:92f82949…` (the same `src`,
  rebuilt): the first pass of the four new files. It overlapped with
  diagnostic runs, so its timings and the coordinator two-holder result are
  not counted. It found fixture defects F-1 to F-4 below.
- `sha256:74f74ada…` (`a4cd896`, review fixes at `ec17436`): ingest, X1,
  task.input/task.cancel and privilege-probe development runs.

## Row × proof

Proof letters follow the matrix legend: N normal, O custody unavailable,
S interrupted before or after SQL, R exact retry or restart, C concurrent
conflict, L source loss. "—" means no test. "n/a" means the proof does not
apply to the row.

Unit modules (`tests/`): `U0` = `test_delivery_capture.py`,
`UR` = `test_delivery_capture_receive.py`,
`UC` = `test_delivery_capture_coordinator.py`,
`UG` = `test_delivery_capture_ingest.py`,
`UQ` = `test_delivery_capture_requester.py`.

Installed modules (`tests/integration/`): `IR`, `IC`, `IG`, `IQ` are the
receive, coordinator, ingest and requester files above; `T41H` =
`test_recovery_history_bound_postgres.py`, `TDP` = `test_delivery_postgres.py`,
`T45D` = `test_recovery_disclosure_action_postgres.py`.

| Short | Installed case |
| --- | --- |
| IR v1 | `test_v1_owner_event_terminal_precedes_the_receipt_and_keeps_digests_only` |
| IR v1-outage | `test_v1_custody_outage_refuses_the_event_with_no_row_or_slot` |
| IR v1-exit | `test_v1_source_exit_before_terminal_is_completed_by_the_exact_retry` |
| IR v1-loss | `test_v1_source_volume_loss_keeps_the_spent_event_identity` |
| IR v2 | `test_v2_work_request_receipt_commits_with_capacity_accounting_and_dedups` |
| IR v2-outage | `test_v2_custody_outage_refuses_the_request_with_no_receipt` |
| IR task | `test_v2_task_input_and_v3_task_cancel_receipts_publish_before_acknowledgement` |
| IR v3-gap | `test_v3_withdrawal_commits_with_a_gap_during_outage_and_stays_refused_until_recovery` (decision 44) |
| IR v3-bound | `test_v3_unknown_subject_stop_gaps_are_bounded_per_principal` |
| IR v4v5 | `test_v4_conflicting_digest_is_409_and_v5_owner_read_needs_the_terminal` |
| IC p1 / p1-outage / p1-exit / p1-holders | `test_p1_processes_with_two_outbox_intents_and_publishes_before_returning`, `test_p1_custody_outage_leaves_the_row_pending_and_held`, `test_p1_source_exit_before_terminal_never_reruns_the_handler`, `test_p1_two_holders_one_winner` |
| IC d / d2-exit / d4 / d3-fenced / d5 / x3 | `test_d1_to_d3_dispatch_publishes_the_claim_before_sending`, `test_d2_source_exit_after_the_claim_sends_nothing_until_published`, `test_d4_lost_reply_stays_uncertain_and_the_retry_records_once`, `test_d3_fenced_old_holder_cannot_record`, `test_d5_expired_or_quarantined_intent_is_never_selected`, `test_x3_restore_keeps_an_ambiguous_send_uncertain_and_covers_nothing` |
| IC x1 / grants | `test_x1_legacy_rows_are_adopted_once_then_processed_and_dispatched`, `test_runtime_role_with_update_on_relay_identity_is_refused_by_check_ready` |
| IG p2 / p2-outage / p2-exit | `test_event_ingest_publishes_before_wake_and_survives_source_loss`, `test_custody_outage_refuses_ingest_and_keeps_the_event_pending`, `test_ingest_interrupted_before_terminal_never_reroutes_the_event` |
| IG p3-gap / p3 / p4 | `test_expired_event_commits_with_a_gap_and_keeps_its_slot_held`, `test_expired_event_with_custody_releases_after_its_terminal`, `test_cleanup_expires_a_pending_event_without_custody_and_publishes_its_removal` |
| IQ lost / unsent | `test_lost_request_reply_leaves_one_spent_send_and_restart_never_resends`, `test_claimed_but_unsent_request_is_never_resent_after_restart` |

Ticket 63 added these cases (dated 2026-12-30, [below](#ticket-63-the-proofs-that-were-unit-only)).
`IS` = `test_recovery_delivery_stops_postgres.py`.

| Short | Installed case |
| --- | --- |
| IR v1-peer | `test_v1_peer_event_terminal_precedes_the_receipt_and_an_outage_admits_nothing` |
| IR v1-slot | `test_v1_two_processes_race_for_the_last_publisher_slot` |
| IR v2-lost / v2-race | `test_v2_lost_answer_and_its_retry_keep_one_receipt`, `test_v2_race_of_one_message_keeps_one_receipt` |
| IR v3-cancel | `test_v3_task_cancel_in_an_outage_gets_an_after_gap_receipt_after_a_planned_stop` |
| IR v3-only | `test_v3_failure_of_only_the_delivery_record_stops_no_other_work` |
| IC x1-exit | `test_x1_source_exit_in_the_middle_of_a_sweep_adopts_each_row_once` |
| IQ report / restore | `test_deletion_report_counts_an_unknown_send_as_a_possible_remote_copy`, `test_a_restored_copy_keeps_the_send_spent_and_cannot_send_it_again` |
| IS q3 / q4 | `test_q3_a_lost_answer_to_a_child_stop_keeps_the_child_state`, `test_q4_a_lost_answer_to_a_goal_stop_confirms_nothing` |

### Receive (V1–V5)

| Row | N | O | S | R | C | L |
| --- | --- | --- | --- | --- | --- | --- |
| V1 | `UR::test_v1_event_receipt_reserves_before_sql_and_publishes_before_return`; IR v1 (owner SDK; terminal before the receipt), IR v1-peer | `UR::test_v1_custody_outage_refuses_the_event_without_row_or_slot`; IR v1-outage, IR v1-peer | `UR::test_v1_interruption_before_sql_retries_with_the_same_key`, `UR::test_v1_cut_before_terminal_publishes_on_retry_and_returns_the_same_receipt`; IR v1-exit | `UR::test_v1_cut_before_terminal_publishes_on_retry_and_returns_the_same_receipt`; IR v1 (exact retry) | `UR::test_v1_concurrent_duplicate_and_last_publisher_slot_have_one_winner`, `UR::test_v1_new_slot_waits_for_the_publishers_release_terminal`; IR v1-slot | `UR::test_v1_spent_identity_is_never_readmitted`; IR v1-loss |
| V2 | `UR::test_v2_message_receipt_is_processed_and_saved_with_a_net_zero_queue_delta`; IR v2 (`work.request`), IR task (`task.input`) | `UR::test_v2_prepare_inbox_reserves_after_the_first_bound_and_refuses_without_custody`; IR v2-outage | `UR::test_ordinary_receipt_without_reserved_intent_is_refused`; — installed | `UR::test_v2_lost_reply_retry_returns_the_same_receipt_after_publication`; IR v2, IR task (identical redelivery), IR v2-lost | IR v2-race (unit C is V1's) | — |
| V3 | `UR::test_v3_stop_receipt_is_saved_as_a_mandatory_safety_record`; IR task (`task.cancel`) | `UR::test_v3_stop_commits_with_a_gap_during_custody_outage`, `UR::test_v3_stop_without_inbox_row_keeps_a_deterministic_gap`, `UR::test_v3_failed_safety_receipt_still_commits_the_stop_with_a_gap`, `UR::test_v3_unknown_subject_gaps_are_bounded_per_principal`; IR v3-gap (outage part passes), IR v3-bound, IR v3-cancel, IR v3-only | `UR::test_v3_failed_safety_receipt_still_commits_the_stop_with_a_gap`; — installed | `UR::test_v3_redelivery_after_a_gap_records_the_after_gap_receipt`; IR task (cancel redelivery). After a planned stop (ticket 49): IR v3-cancel; only the delivery record failed: IR v3-only | — | — |
| V4 | `UR::test_v4_receive_publishes_the_receipt_terminal_before_acknowledgement`; IR v1, IR v2 | `UR::test_v4_known_receipt_is_denied_while_its_relay_cannot_publish`; — installed | n/a (guard) | IR v1, IR v2, IR task | `UR::test_v4_conflicting_event_digest_is_still_a_conflict`; IR v4v5 (409) | IR v1-loss |
| V5 | `UR::test_v5_provider_acceptance_requires_the_published_inbox_receipt`; IR v4v5 (owner SDK read on the control origin) | `UR::test_v5_owner_receipt_read_is_denied_while_pending`; — installed | n/a | n/a | n/a | — |

### Processing and ingest (P1–P4)

| Row | N | O | S | R | C | L |
| --- | --- | --- | --- | --- | --- | --- |
| P1 | `UC::test_p1_processes_with_two_intents_and_publishes_d1_then_p1_before_returning`, `UC::test_p1_requires_the_published_receipt_head_before_claiming`; IC p1 | `UC::test_p1_custody_outage_refuses_before_any_claim_or_handler`, `UC::test_p1_custody_outage_for_an_outbox_intent_refuses_the_whole_transaction`; IC p1-outage (`journal_unavailable`, no handler run, nothing sent) | `UC::test_p1_handler_rollback_leaves_nothing_and_the_retry_reuses_the_key`, `UC::test_p1_cut_before_the_terminal_is_published_first_without_rerunning_the_handler`; IC p1-exit | IC p1-exit (fresh process publishes, finds no work) | IC p1-holders (loser refused `journal_capture_pending`, one handler run) | IC p1-exit (no rerun); — restore |
| P2 | `UG::test_live_event_requires_its_v1_terminal_reserves_before_sql_and_publishes_first`, `UG::test_live_event_without_subscribers_still_records_and_releases_its_slot`; IG p2 | `UG::test_ingest_is_refused_while_custody_is_unavailable`, `UG::test_ingest_is_refused_by_the_real_capture_without_a_readable_profile`; IG p2-outage | `UG::test_interrupted_ingest_before_sql_retries_the_identical_plan`, `UG::test_interrupted_ingest_after_sql_keeps_the_relay_and_never_reroutes`; IG p2-exit | IG p2 (retry wakes nothing) | `UG::test_a_concurrent_runtime_skips_the_claimed_event`, `UG::test_p2_never_links_an_evaluation_that_a_tick_claimed_meanwhile` | IG p2 (volume loss, restore reader, no coverage) |
| P3 | `UG::test_expired_event_records_its_elapsed_bound_and_publishes_before_reuse`; IG p3 | `UG::test_expiry_commits_a_gap_and_keeps_the_slot_held_without_custody`, `UG::test_expiry_with_unresolved_custody_records_the_gap_and_holds_the_slot`, `UG::test_expiry_relay_fallback_to_a_gap_rolls_back_the_release`; IG p3-gap | `UG::test_interrupted_expiry_after_sql_keeps_the_relay_pending`; — installed | IG p3-gap (second ingest changes nothing) | n/a | `UG::test_records_keep_original_clocks_and_no_publisher_text`; IG p3 (original clocks) |
| P4 | `UG::test_cleanup_expiry_adds_no_delivery_record_and_ingest_never_reprocesses_it`; IG p4 | IG p4 (cleanup with custody down) | n/a (derived) | IG p4 (ingest afterwards does nothing) | n/a | IG p4 (the ticket 41 removal is published as the join input) |

### Coordinator (D1–D5)

| Row | N | O | S | R | C | L |
| --- | --- | --- | --- | --- | --- | --- |
| D1 | `UC::test_d1_reserves_new_intents_before_sql_and_skips_rows_that_already_exist`; IC p1 | `UC::test_p1_custody_outage_for_an_outbox_intent_refuses_the_whole_transaction`; IC p1-outage | `UC::test_d1_refuses_a_captured_intent_that_was_not_reserved_before_sql`; — installed | `UC::test_d1_exact_retry_deduplicates_on_the_published_head_and_conflicts_otherwise` | `UC::test_d1_exact_retry_deduplicates_on_the_published_head_and_conflicts_otherwise`; — installed | IC x3 |
| D2 | `UC::test_d2_is_published_before_transport_and_d3_before_acknowledgement`; IC d | `UC::test_d2_custody_outage_claims_nothing_and_sends_nothing` | `UC::test_d2_cut_after_the_claim_commit_never_reaches_transport`, `UC::test_d2_resume_publishes_a_pending_claim_before_any_new_claim`; IC d2-exit | `UC::test_d2_requires_the_previous_terminal_and_a_matching_head`; IC d2-exit (attempt 2) | IC d3-fenced (one live holder) | IC x3 |
| D3 | `UC::test_d2_is_published_before_transport_and_d3_before_acknowledgement`; IC d (no `statusPath`; storage change named, decision 40) | `UC::test_d3_custody_outage_keeps_the_send_uncertain_and_held` | — | IC d4 (one `send_recorded`) | `UC::test_d3_a_fenced_old_holder_cannot_record`; IC d3-fenced | IC x3 |
| D4 | `UC::test_d4_a_lost_or_invalid_reply_records_nothing_and_keeps_the_slot`; IC d4; `TDP::test_unknown_send_response_stays_uncertain_across_restart` | `UC::test_d4_a_lost_or_invalid_reply_records_nothing_and_keeps_the_slot` | n/a (no SQL) | `UC::test_d4_retry_after_restart_is_a_new_claim_with_the_next_attempt`; IC d4 | n/a | IC x3 |
| D5 | `UC::test_d5_no_eligible_intent_or_receipt_reserves_or_sends_nothing`; IC d5 | IC d5 (no reservation while denied) | n/a | n/a | n/a | IC d5 (captured `historyDeleteBy`) |

### Requester and disclosure (Q1–Q5)

| Row | N | O | S | R | C | L |
| --- | --- | --- | --- | --- | --- | --- |
| Q1 | `UQ::test_unacknowledged_request_stays_spent_uncertain_and_is_never_resent`, `UQ::test_validated_receipt_binds_the_claimed_message_and_is_not_acceptance`; IQ lost | `UQ::test_custody_outage_before_the_claim_sends_nothing` | `UQ::test_claimed_but_unpublished_request_is_never_sent_even_after_custody_returns`, `UQ::test_interrupted_claim_sql_sends_nothing_and_the_exact_retry_sends_once`; IQ unsent | IQ lost, IQ unsent (no second send after restart) | n/a | `UQ::test_restored_spent_attempt_without_its_payload_is_never_sent_or_refunded` |
| Q2 | `UQ::test_an_unknown_disclosure_outcome_is_always_uncertain`, `UQ::test_the_requester_dispatch_never_reads_the_disclosure_outcome`; IQ lost (`unknown` stays); `T45D` | `T45D::test_disclosure_send_needs_published_claim_and_never_replays_spent_transport` | n/a | n/a | n/a | `UQ::test_deletion_report_counts_an_unknown_disclosure_as_a_possible_remote_copy`; IQ report |
| Q3 | `UQ::test_child_stop_delivered_without_a_decision_stays_uncertain` | `UQ::test_child_stop_intent_gap_denies_the_send_during_and_after_an_outage` | n/a | `UQ::test_child_stop_lost_reply_keeps_the_child_state_and_resends_the_same_message`, `UQ::test_child_cancel_lost_reply_resends_the_same_cancel`; IS q3 | n/a | `UQ::test_removed_child_payload_never_proves_the_root_reconciled` |
| Q4 | `UQ::test_root_cancel_lost_reply_stays_unconfirmed_and_resends_the_same_cancel` | `UQ::test_root_withdraw_gap_denies_the_send_during_and_after_an_outage` | n/a | `UQ::test_root_withdraw_lost_reply_keeps_the_root_state_and_resends_the_same_message`; IS q4 | n/a | — |
| Q5 | `UQ::test_only_an_authenticated_decision_resolves_an_unacknowledged_request`; IQ lost | n/a | n/a | n/a | n/a | `UQ::test_spent_attempt_projection_keeps_the_charge_and_the_uncertain_state` |

### Pre-loss and spent identities (X1–X5)

| Row | N | O | S | R | C | L |
| --- | --- | --- | --- | --- | --- | --- |
| X1 | `U0::test_adoption_records_current_facts_without_original_custody`, `U0::test_adopted_inbox_rows_keep_digests_and_closed_facts_only`, `U0::test_adopted_outbox_rows_keep_claims_and_receipts_without_status_paths`; IC x1 (legacy inbox and outbox rows denied, adopted once, then processed and dispatched) | `U0::test_adoption_resumes_at_the_row_where_custody_failed` | n/a | `U0::test_adoption_sweep_is_bounded_in_rows_and_pages`, `U0::test_adoption_progresses_past_many_unfit_rows_and_serves_both_families`; IC x1 (restarted sweep adopts nothing). Mid-sweep restart: IC x1-exit | `U0::test_adoption_writes_each_row_once_under_the_storage_lock` | — |
| X2 | `U0::test_reader_accepts_agent_delivery_records_and_refuses_network_streams`, `U0::test_custodian_authenticates_each_parent_and_grants_no_coverage` | n/a | n/a | n/a | n/a | `U0::test_restore_reader_authenticates_the_parent_link`, `U0::test_restored_delivery_terminals_are_never_projected_positively`; IR v1-loss, IG p2 |
| X3 | `UC::test_x3_no_transition_records_or_refunds_a_send_without_a_receipt` | n/a | n/a | n/a | n/a | `UC::test_x3_a_claim_without_receipt_restores_uncertain_and_held`; IC x3 |
| X4 | `UQ::test_claimed_but_unpublished_request_is_never_sent_even_after_custody_returns` | n/a | IQ unsent | IQ unsent | n/a | `UQ::test_restored_spent_attempt_without_its_payload_is_never_sent_or_refunded`; IQ restore |
| X5 | `U0::test_only_a_validated_receipt_records_a_send_and_no_path_refunds`; IC d4 (lost reply keeps the slot) | IR v3-bound and IR v3-gap (the `{}` / refused stop is never "not delivered") | n/a | n/a | n/a | IC x3 |

Least privilege (decision 22, S-1 follow-up): `U0::test_startup_probe_refuses_every_delivery_update_grant_but_terminal_receipt`,
`U0::test_runtime_role_never_gets_delete_update_or_truncate_on_delivery_evidence`;
IC grants: `GRANT UPDATE(row_id)` on `control.recovery_delivery_changes` makes
`check_ready` refuse with `runtime_database_grants_missing` (the code of the
relay-grant probe group, not `runtime_role_incompatible`); after the revoke it
passes.

Ticket 63 added the installed cases that this list named before (V1 peer event and last slot, V2
lost reply and race, V3 cancel in an outage, X1 restart in a sweep, Q2, Q3, Q4 and X4). Still
not added:

- P1/D L restore with a live coordinator row: covered by IC x3 only.

## Defects found

### D-1 (resolved by matrix decision 44, no `src` change)

**D-1. A V3 stop redelivered after a custody outage is not acknowledged
until ticket 49.**
Decisions 6 and 20 say the redelivery of a gapped stop records the ordinary
`stop_received` "after gap" receipt. Installed, it is refused forever.

- Case: IR v3-gap, deterministic (final pass, alone, and two debug runs).
- Evidence: during the outage the withdrawal commits (`decision=withdrawn`),
  one delivery gap is recorded (`row_id` = the deterministic receipt, no inbox
  row). After `resume_custodian()` six redeliveries, 10 s apart, all return
  503 `temporarily_unavailable`. A fault-logging debug image shows each one is
  `journal_capture_pending` raised at `work.py:1368` (`receive`: `if not
  result`), meaning `_receive` again took the `capture_gap` path and returned
  `{}`.
- Root cause hypothesis: the outage stop calls `mark_record_gap`
  (`recovery_records.py:176`), which sets the global, sticky
  `control.retention_health.capture_gap`. Every later ticket 41
  `FirstBoundCapture.prepare` refuses with `journal_capture_pending` while that
  flag is set (`recovery_first_bound.py:398`). `WorkStore._prepare_inbox`
  calls `prepare_records` before `DeliveryStore.prepare_receipt`, so the
  redelivery fails at the first bound, is treated as `capture_unavailable`
  (`work.py:1454`), and records another gap path instead of reaching the
  after-gap reservation (`delivery.py:684`). The after-gap receipt of
  decision 20 is therefore unreachable while ticket 41's global gap stands
  (until ticket 49). It is fail-closed (nothing wrong is acknowledged), but
  it contradicts decisions 6/20 and the matrix V3 R proof, and, by the same
  path, every later captured receipt on that agent is refused until ticket 49.
- Unit tests pass because they fake `prepare_records`.
- Resolution: matrix decision 44 keeps the ticket 41 guard. A redelivery
  stays refused and retryable until ticket 49 closes the gap; the after-gap
  receipt of decision 20 applies only when the record capture succeeds. The
  installed case is renamed and asserts this behaviour (run `d44-v3`,
  1 passed). The decision 20 path stays covered by the unit tests, where
  only the delivery capture fails.

### Fixture and test defects (fixed, tests and tools only)

- F-1 (`8031350`): the ingest cases registered an open `{"type":"integer"}`
  schema (refused: finite signals only) through the runtime producer (an
  operator action); they now use the operator producer profile, install the
  goal watch that `goal_event_sources` references and read committed records.
- F-2 (`8031350`, `a6069ae`): the owner receipt read used the public
  origin (the route is on the control origin) and the disabled provisioned
  owner principal; it now uses the provider's enabled owner session.
- F-3 (`2fac6bb`): `expiresAt` lacked the protocol's `Z` form, the
  1 s window expired before a fresh source process received the event, and
  the P3 check compared a partial processing model.
- F-4: the coordinator custody-outage case accepted any refusal; it now
  asserts `{"error": "journal_unavailable", "status": 503, "sent": 0}`. The
  two-holder case expected `coordinator_fenced`; the loser is refused with
  `journal_capture_pending` (observed in every run); the invalid-reply step
  asserts its exact refusal. The stale WP1 docstring is updated (S-7).
- F-5 (`ef641a9`): items 2 and 3 of the triage table, and the delivery and
  accounting scopes in the two later approved-action cases.

The raw `UPDATE control.coordinator SET expires_at='-infinity'` in the
driver's `dispatch_fenced` (and in the `release` helper) runs on the source
process's ordinary pool in the fixture only. It passed in every run, so the
runtime role holds that grant; it models lease loss and is not a production
path. It is verified as a fixture device, not as product behaviour.

## Not done or uncertain

- D-1 is resolved by decision 44; the after-gap receipt (decision 20) has
  got its installed proof in ticket 63.
- The final pass is not clean: triage items 4 (approved action, pre-existing
  ticket 41 harness gap), 5 (no native credential store) and 6 (15 s
  acceptance windows, pre-existing) are unresolved and explained above.
- `test_work_postgres.py` ran once as a whole file; only the lost-reply case
  ran again alone.
- The four new files ran once each in the final pass. After `ef641a9` only
  the requester and capture files ran again as a whole; the receive,
  coordinator and ingest files did not need a fix and were not rerun.
- The first pass of the new files overlapped with diagnostic runs on the
  2-CPU-equivalent rig; it is superseded and not counted.
- `delivery` stays uncovered, `coverageScopes` stays empty and restored work
  stays quarantined.

## Ticket 63: the proofs that were unit only

Date: 2026-12-30. Source: `src` at `0461beb`; ticket 63 changes tests and test tools only.
Platform: Linux x86-64 cloud container, 4 CPUs, Python 3.14.11, PostgreSQL 17.12, Keycloak
26.8.4, Docker. The ticket named the `mycelial-qualification` machine. That machine does not
exist any more, so these results are valid for the container only.

Configuration: the [recipe above](#environment-recipe) with an image of this source,
`MYCELIAL_RECOVERY_DELIVERY_INTEGRATION=1`, `MYCELIAL_FIXTURE_DATABASE_MIB=512` and
`MYCELIAL_FIXTURE_AGENT_CPUS=2`. Command: `python -m pytest <file> --tb=short --no-showlocals`.
Cases with all services ran one at a time.

| File | Result |
| --- | --- |
| `test_recovery_delivery_receive_postgres.py` | 16 passed, 484 s |
| `test_recovery_delivery_coordinator_postgres.py` | 13 passed (two groups: 149 s and 61 s) |
| `test_recovery_delivery_ingest_postgres.py` | 7 passed, 213 s |
| `test_recovery_delivery_requester_postgres.py`, the two new cases | 2 passed, 225 s |
| `test_recovery_delivery_stops_postgres.py` | 2 passed (calls 57 s and 36 s) |

| Item | How the test makes the fault | What it shows |
| --- | --- | --- |
| 1. Peer event | A real peer agent sends the event over HTTPS | The custody record is there before the receipt. In an outage there is no row and no slot |
| 2. Last publisher slot | Two processes wait on one held database row, then go together | One gets the slot; the other is refused |
| 3. Lost answer | The client drops one complete answer (`tools/lossy_transport.py`) | The exact retry gets the same receipt: one row, one request, one confirmed change |
| 3. Race of one message | Two connections send the same bytes together | Both get the same receipt, with one row and one confirmed change. The service had both before it answered one |
| 4 and 5. Cancel in an outage | Custody is off; later a planned stop closes the gap (ticket 49) | The cancel works in the outage. After the planned stop, the redelivery records the after-gap receipt |
| 5. Only the delivery record fails | The custodian does not accept the `delivery` scope | The stop works and other work continues. The redelivery stays refused until the gap is closed |
| 6. Restart in a sweep | The process ends in the middle of a sweep of more than 128 rows | The next sweep continues, and each row is adopted one time |
| 7. Q2 report | A send has no known result, then the content clock ends | The deletion report counts a possible remote copy |
| 7. Q3 and Q4 | The sending service loses the answers to its stop messages | The child or goal state stays unconfirmed, and the same message goes again |
| 7. X4 restore | The database is lost and rebuilt from a backup and custody | The send stays spent and uncertain; the message is not in the copy and cannot go again |

Limits:

- The service checks one application schema at a time. In the race, it can refuse one copy with
  429 (`rate_limited`), and the test sends that copy again. The race is then in the later steps.
- The test controls only when two messages leave the client, not their order in the service.
