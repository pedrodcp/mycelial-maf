# Ticket 46 validation

Ticket [46](issues/46-recovery-child-capture.md) and its frozen
[matrix](46-child-matrix.md). Pull request
[#48](https://github.com/pedrodcp/mycelial-maf/pull/48). Review findings and
their resolution are in [reviews/46-code-review.md](reviews/46-code-review.md).

GitHub Actions is not used. Every commit carries `[skip ci]`.

## Validated commit and image

| Item | Value |
| --- | --- |
| Source commit | `ab33ee8` (PR head `30432fa` has identical `src`, `tests` and `tools`) |
| Service image | `mycelial-c1h:local`, `sha256:f07d544fac39f668c03f08750e12c29f60c6ff7c58edbdb5d1bf06bf0e0bde12` |
| Image source | A `git archive` snapshot equal to `ab33ee8` (`diff -r` over `src`, `tests`, `tools`) |
| Host | Linux x86_64 container, 4 vCPU, 15 GiB, cgroup v1, ext4, runs as root |
| Python | CPython 3.14.7, frozen `uv.lock`, pinned uv 0.13.7 |

This is local component validation. It does not establish Linux sandbox,
workload or release qualification.

## Environment recipe

- Docker Hub returns 429 through the proxy. Pull `postgres` and `python` by
  digest from `mirror.gcr.io` and retag them to the pinned names. Pull Keycloak
  26.8.1 by digest from `quay.io`.
- The identity fixture needs `javac 21.0.13`. Use Temurin `21.0.13+9` on `PATH`.
- Copy `age` and `age-keygen` (v1.3.2) to a root-owned directory with mode 755.
  The tarball files are owned by uid 1001, and the backup code correctly rejects
  them as `invalid_backup_encryptor`. Set `MYCELIAL_AGE_BINARY` to that copy.
- Build the image from the snapshot with
  `tools.service_image.prepare_image(image="mycelial-c1h:local")`.
- Common variables: `MYCELIAL_SERVICE_IMAGE=mycelial-c1h:local`,
  `MYCELIAL_FIXTURE_DATABASE_MIB=512`, `MYCELIAL_FIXTURE_AGENT_CPUS=2`.
- Common pytest arguments: `-vv --tb=short --no-showlocals -p no:cacheprovider`.
- Run on a quiet host. Do not run native checks in parallel with installed cases.

## Installed results on `ab33ee8`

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

## Native checks on `ab33ee8`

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

The deselected test also fails on `develop` at `5b6e2b7` in this host. The
host runs as root, so a `0o500` directory does not block deletion. It is an
environment limit, not a product failure.

## Defects found by installed runs

Each fix has a unit test that fails before the fix.

| Commit | Defect | Fix |
| --- | --- | --- |
| `5b0fdff` | A requester read between the provider's acceptance commit and its publication returned 503 for a committed decision. | `WorkStore.request` resumes that one publication outside SQL, then re-reads under fresh authorization. Still pending means still denied. Tests: `tests/test_work_acceptance_read.py`. |
| `ab33ee8` | `GoalWorkTracker._reconcile` kept goal-work relays unpublished across provider and allocation calls. The requester guard denied the attempt for that whole time. | Each commit is published before the next remote call. Tests: `tests/test_child_capture_goal_work_tracker.py`. |
| `ab33ee8` | `WorkRequester._resume_child` did not complete pending `goal_work` relays left by an aborted tracker pass. | It now resumes this operation's `goal_work` relays before the guard. Gaps still deny. Tests: `tests/test_child_capture_requester_resume.py`. |

## Fixture changes

| Commit | Change and reason |
| --- | --- |
| `18e92a5` | Work custody is 64 MiB instead of 16 MiB. Since `6e67946` every work producer registers `deletion`, and each retained record keeps an open removal-plan intent that reserves about 1.06 MiB (`MAX_FRAME` + 64 KiB). 15 open intents filled 16 MiB with about 94 KB of real data. This caused the `journal_capacity_exceeded` failure that first appears at `6e67946`. |
| `18e92a5` | The root producer registry also has `action` and `child`. Child capture is active for any agent with a journal profile, so appends were refused with `journal_forbidden`. |
| `2fb9059` | The child goal-work test runs planning and dispatch as the root service user in a container (`tools/recovery_goal_work_fixture.py`). Each case has its own authority environment. HTTP exposes the public `temporarily_unavailable` category, so the test asserts that. Teardown accepts `journal_capture_pending` only when SQL shows the goal is cancelled. |

## Known open items

- `test_work_postgres.py` inline-input and discovered-contract cases are
  intermittent. They also failed at `16254cf`, before ticket 46 code. Timing was
  not changed.
- One non-final run had an `unauthenticated` error during network enrollment
  (`tests/integration/test_live_authority.py:149`), before child code ran. The
  final set did not hit it.
- Review finding F10 (lock budget in `children_state`) is deferred, the same as
  the open ticket 44 finding.
- Installed cases do not yet cover every matrix row: concurrent R1/R2 contention,
  R3/R4 binding, N5/S1 delegation stop, S5 history-cap denial and source loss
  are covered by unit tests only. The installed-verification exit criterion
  stays open for those rows.
- Standards/Spec review by the maintainer is pending.
- `child` stays uncovered. `coverageScopes` stays empty and restored work stays
  quarantined. Ticket 49 owns linkage and ticket 50 owns re-enablement.
