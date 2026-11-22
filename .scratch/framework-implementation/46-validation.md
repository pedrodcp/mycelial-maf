# Ticket 46 validation

Ticket [46](issues/46-recovery-child-capture.md) and its frozen
[matrix](46-child-matrix.md). Pull request
[#48](https://github.com/pedrodcp/mycelial-maf/pull/48). Review findings and
their resolution are in [reviews/46-code-review.md](reviews/46-code-review.md).

GitHub Actions is not used. Every commit carries `[skip ci]`.

## Environment recipe

- Docker Hub returns 429 through the proxy. Pull `postgres` and `python` by
  digest from `mirror.gcr.io` and retag them to the pinned names. Pull Keycloak
  26.8.1 by digest from `quay.io`.
- The identity fixture needs `javac 21.0.13`. Use Temurin `21.0.13+9` on `PATH`.
- Copy `age` and `age-keygen` (v1.3.2) to a root-owned directory with mode 755.
  The tarball files are owned by uid 1001, and the backup code correctly rejects
  them as `invalid_backup_encryptor`. Set `MYCELIAL_AGE_BINARY` to that copy.
- Build the image from the snapshot with
  `tools.service_image.prepare_image(image="mycelial-f1:local")`.
- Common variables: `MYCELIAL_SERVICE_IMAGE=mycelial-f1:local`,
  `MYCELIAL_FIXTURE_DATABASE_MIB=512`, `MYCELIAL_FIXTURE_AGENT_CPUS=2`.
- Common pytest arguments: `-vv --tb=short --no-showlocals -p no:cacheprovider`.
- Run on a quiet host. Do not run native checks in parallel with installed cases.

## Final validation on `6aed599`

| Item | Value |
| --- | --- |
| Source commit | `6aed599` (PR head) |
| Service image | `mycelial-f1:local`, `sha256:8a5551fcc15564063e9dcd4f3027f0360f0907b3f020d0af8e30f01de0ac0a12` |
| Image source | `src` at `0c43da1`, identical to `src` at `6aed599` (`git diff 0c43da1 6aed599 -- src` is empty) |
| Test source | A snapshot equal to the worktree (`diff -rq -x __pycache__` over `src`, `tests`, `tools`) |
| Host | Linux x86_64 container, 4 vCPU, 15 GiB, cgroup v1, ext4, runs as root |
| Python | CPython 3.14.7, frozen `uv.lock`, pinned uv 0.13.7 |

This is local component validation. It does not establish Linux sandbox,
workload or release qualification.

### Installed results

All files are under `tests/integration/`. Cases ran one at a time on a quiet host.
`MYCELIAL_RECOVERY_CHILD_INTEGRATION=1` gates every child file.

| Case | Rows | Results | Seconds |
| --- | --- | --- | --- |
| `test_recovery_child_requester_postgres.py` (whole file, 4 runs on `6aed599`) | R1, R2, N1, N2 | 2/2 ×4 | 358, 357, 363, 379 |
| `test_recovery_child_work_postgres.py` | N3, S2, S3 | 2/2 | 278 |
| `test_recovery_child_goal_work_postgres.py` | N4, S4 | 2/2 | 333 |
| `test_recovery_child_contention_postgres.py::test_concurrent_starts_and_retries…` (2 runs) | R1, R2 concurrent | pass, pass | 296, 355 |
| `…::test_exact_retry_after_restart…` (2 runs) | R1, R2 restart | pass, pass | 296, 299 |
| `…::test_source_exit_after_sql…` `[attempt_started, attempt_prepared]` (2 runs) | R1, R3 source loss, interrupted publication | 2/2, 2/2 | 403, 435 |
| `…::test_history_scan_denies…` (2 runs) | S5 | pass, pass | 182, 199 |
| `test_recovery_child_delegation_postgres.py` (2 runs) | R4, N5, S1 | pass, pass | 269, 269 |
| `test_delegation_postgres.py`, two withdrawal cases (`MYCELIAL_DELEGATION_INTEGRATION=1`) | legacy | 2/2 | 178 |
| `test_restore_disk_loss.py` (`MYCELIAL_RESTORE_DISK_LOSS_INTEGRATION=1`, `MYCELIAL_AGE_BINARY`) | restore | 1/1 | 30 |
| `test_work_postgres.py -k` inline input or discovered contract (`MYCELIAL_WORK_INTEGRATION=1`) | legacy | 2/2 (and 5/5 in one session before) | 180 |

The contention, delegation and S5 cases ran on `59b5fbb`; the only later change
is the requester outage test window. The S5 case reaches the 1,024 history
bound only because the operator seeds extra attempt rows directly, with the
root service stopped while they exist. Its docstring says so.

Every matrix row now has installed coverage through the service and SDK.

### Native checks

Run last, on a quiet host, in the worktree after
`uv sync --frozen --all-groups --no-editable --no-build-isolation --reinstall-package mycelial-maf`.

```sh
.venv/bin/ruff format --check .
.venv/bin/ruff check .
.venv/bin/mypy
.venv/bin/python tools/check_imports.py
.venv/bin/python docs/contracts/v1/verify_spec.py
.venv/bin/pytest -q -p no:cacheprovider
```

| Check | Result |
| --- | --- |
| Ruff format and lint | Clean, 615 files |
| Mypy (strict) | No issues in 615 files |
| Import boundary, contract verifier | Exit 0 |
| Pytest | 639 passed, 831 skipped (opt-in installed gates), 0 deselected, 159 s |

No test is deselected. The root-only cleanup test no longer depends on the user
id (`277ef51`).

## Earlier validation on `ab33ee8`

| Item | Value |
| --- | --- |
| Source commit | `ab33ee8` |
| Service image | `mycelial-c1h:local`, `sha256:f07d544fac39f668c03f08750e12c29f60c6ff7c58edbdb5d1bf06bf0e0bde12` |

### Installed results on `ab33ee8`

All files are under `tests/integration/`.

| Case | Gate | Result | Seconds |
| --- | --- | --- | --- |
| `test_recovery_child_requester_postgres.py` (run 1, run 2) | `MYCELIAL_RECOVERY_CHILD_INTEGRATION=1` | 2/2, 2/2 | 291, 284 |
| `test_recovery_child_work_postgres.py` (run 1, run 2) | `MYCELIAL_RECOVERY_CHILD_INTEGRATION=1` | 2/2, 2/2 | 211, 209 |
| `test_recovery_child_goal_work_postgres.py` (run 1, run 2) | `MYCELIAL_RECOVERY_CHILD_INTEGRATION=1` | 2/2, 2/2 | 255, 255 |
| `test_recovery_approved_acceptance_postgres.py -k test_owner_approval_consumption` | `MYCELIAL_RECOVERY_APPROVED_ACCEPTANCE_INTEGRATION=1` | 1/1 | 123 |
| `test_recovery_provider_acceptance_postgres.py::test_provider_acceptance_retains_original_task_before_acknowledgement` | `MYCELIAL_RECOVERY_PROVIDER_ACCEPTANCE_INTEGRATION=1` | 1/1 | 118 |
| `test_recovery_history_work_postgres.py::test_suspended_peer_cannot_reserve_inbox_capture_quota` | `MYCELIAL_RECOVERY_HISTORY_WORK_INTEGRATION=1` | 1/1 | 105 |
| `test_delegation_postgres.py::test_withdrawal_fences_a_delayed_original_request_across_restart` | `MYCELIAL_DELEGATION_INTEGRATION=1` | 1/1 | 106 |
| `test_cancellation_postgres.py::test_owner_pending_cancel_is_revision_bound_and_never_reopens` | `MYCELIAL_CANCELLATION_INTEGRATION=1` | 1/1 | 109 |
| `test_work_postgres.py -k` inline input or discovered contract | `MYCELIAL_WORK_INTEGRATION=1` | 2/2 | 135 |
| `test_goal_outcomes_postgres.py::test_missing_evidence_blocks_and_never_claims_achievement` | `MYCELIAL_OUTCOMES_INTEGRATION=1` | 1/1 | 68 |
| `test_recovery_capacity_accounting_postgres.py::test_capacity_admission_waits_for_proof_before_acknowledgement_and_reuse` | `MYCELIAL_RECOVERY_CAPACITY_ACCOUNTING_INTEGRATION=1` | 1/1 | 142 |
| `test_restore_disk_loss.py -s` | `MYCELIAL_RESTORE_DISK_LOSS_INTEGRATION=1`, `MYCELIAL_AGE_BINARY` | 1/1 | 23 |

The new child files cover, through the installed service and SDK:

- requester attempt, retry, preparation, dispatch-claim and decision
  publication before acknowledgement, and custody outage with retry;
- provider withdrawal before the original request (N3), and cancellation
  intent and settlement published before the task view (S2, S3);
- root goal close as a mandatory change with a gap and denied page during
  outage (N4), and root child observation publication (S4).

### Native checks on `ab33ee8`

Run last, on a quiet host, in the worktree after
`uv sync --frozen --all-groups --no-editable --no-build-isolation --reinstall-package mycelial-maf`.

```sh
.venv/bin/ruff format --check .
.venv/bin/ruff check .
.venv/bin/mypy
.venv/bin/python tools/check_imports.py
.venv/bin/python docs/contracts/v1/verify_spec.py
.venv/bin/pytest -q --deselect tests/test_worker_artifact_input.py::test_cleanup_failure_does_not_replace_a_completed_outcome
```

| Check | Result |
| --- | --- |
| Ruff format and lint | Clean |
| Mypy (strict) | No issues in 609 files |
| Import boundary, contract verifier | Exit 0 |
| Pytest | 629 passed, 825 skipped (opt-in installed gates), 1 deselected, 144 s |

The deselected test also failed on `develop` at `5b6e2b7` in this host (root
bypasses a `0o500` directory). `277ef51` fixed the test; the final run has no
deselect.

## Defects found by installed runs

Each fix has a unit test that fails before the fix.

| Commit | Defect | Fix |
| --- | --- | --- |
| `5b0fdff` | A requester read between the provider's acceptance commit and its publication returned 503 for a committed decision. | `WorkStore.request` resumes that one publication outside SQL, then re-reads under fresh authorization. Still pending means still denied. Tests: `tests/test_work_acceptance_read.py`. |
| `ab33ee8` | `GoalWorkTracker._reconcile` kept goal-work relays unpublished across provider and allocation calls. The requester guard denied the attempt for that whole time. | Each commit is published before the next remote call. Tests: `tests/test_child_capture_goal_work_tracker.py`. |
| `ab33ee8` | `WorkRequester._resume_child` did not complete pending `goal_work` relays left by an aborted tracker pass. | It now resumes this operation's `goal_work` relays before the guard. Gaps still deny. Tests: `tests/test_child_capture_requester_resume.py`. |
| `d6f493f` / `36f452a` | The journal record page (public custody reader and restore) refused pages with `work_attempts` or `goal_work` child records as `journal_identity_mismatch`. | These families are accepted for agent authorities only. Tests: `tests/test_child_capture_record_page.py`. |
| `812caff` / `c7d4832` | `NetworkClient.capability` reported a process-local schema-check refusal as `invalid_service_response` about the network. | It re-raises the local retryable refusal. Tests: `tests/test_network_capability_local_refusal.py`. |

## Fixture changes

| Commit | Change and reason |
| --- | --- |
| `18e92a5` | Work custody is 64 MiB instead of 16 MiB. Since `6e67946` every work producer registers `deletion`, and each retained record keeps an open removal-plan intent that reserves about 1.06 MiB (`MAX_FRAME` + 64 KiB). 15 open intents filled 16 MiB with about 94 KB of real data. This caused the `journal_capacity_exceeded` failure that first appears at `6e67946`. |
| `18e92a5` | The root producer registry also has `action` and `child`. Child capture is active for any agent with a journal profile, so appends were refused with `journal_forbidden`. |
| `2fb9059` | The child goal-work test runs planning and dispatch as the root service user in a container (`tools/recovery_goal_work_fixture.py`). Each case has its own authority environment. HTTP exposes the public `temporarily_unavailable` category, so the test asserts that. Teardown accepts `journal_capture_pending` only when SQL shows the goal is cancelled. |
| `6d82d37` | The work inline-input and discovered-contract cases use the 60 s profile. The fixture set acceptBy to now+15 s and then spent about 11–12 s on allocation, disclosure, preflight and delivery. Failing runs were decided just after the deadline, and the provider correctly returned `expired`. |
| `c3ec2b0`, `59b5fbb` | New installed child cases. Racers are separate driver processes released at one wall-clock instant. A losing racer may get 409, `storage_unavailable` or `journal_capture_pending`; the invariants (one attempt, one intent, one commit) stay strict. Requester cases use a 120 s window. |
| `6aed599` | The requester custody-outage case uses the 120 s window. It failed 2 of 4 whole-file runs with `unfulfilled` after the shared 60 s window; it then passed 4 of 4. |

## Known open items

- Review finding F10 (lock budget in `children_state`) moves to
  [ticket 60](issues/60-bound-child-confirmation-lock-work.md).
- The root goal-work tracker reconciles any `work_attempts` row. The S5 case
  stops the root while seeded rows exist. This is test setup, not a product
  failure.
- Standards/Spec review: [reviews/46-standards-spec-review.md](reviews/46-standards-spec-review.md),
  PASS WITH FINDINGS. S-1 to S-7 are resolved there. Maintainer review happens on
  the pull request.
- `child` stays uncovered. `coverageScopes` stays empty and restored work stays
  quarantined. Ticket 49 owns linkage and ticket 50 owns re-enablement.
