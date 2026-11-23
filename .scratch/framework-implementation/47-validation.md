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
| Branch head | `80ab334`, which merges the installed-run fixes (`claude/47-it`) into `23a9b50` |
| Service image | `mycelial-s47:local`, `sha256:a13235eb764fcc846050d4720d35a275785222a8ac3b9026008564b1733d9b1d`, built from `src` at `82972f3`. No `src` file changed after that, so `src` at `80ab334` is identical |
| Test source | A snapshot equal to the worktree (`diff -rq -x __pycache__` over `src`, `tests`, `tools`, `integrations` is empty) |
| Develop base | `5e591d8` (ticket 46). Develop has not moved since |

## Native checks on `80ab334`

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
| ruff format | 649 files already formatted |
| ruff check | All checks passed |
| mypy | No issues in 649 source files |
| import boundaries | Passed |
| contract spec | Passed |
| pytest | 821 passed, 859 skipped, 0 failed, 50.81 s (64 s for all checks) |

The skipped tests are installed cases that need Docker and an explicit gate.

## Installed results on the final image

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
rerun alone on the final snapshot; the result is pending.

What the K1 cases showed in both passes:

- Custody outage: refused with `journal_unavailable`. Nothing changed.
- Interrupted publication: after restart, the interruption bound the published
  K1 root with the same record hash.
- Race: one winner. The loser hit the source's one-second bounded wait
  (`rate_limited`, HTTP 429) and its state did not change. The loser's recheck
  against the new job is covered only by unit tests.

### Legacy compatibility, run once after the fixes

| Case | Result |
| --- | --- |
| Worker launch | Passed, 148 s |
| Session replacement | Passed, 144 s |
| Finish and stop | Passed, 147 s |
| Stop with source loss (2) | Passed, 311 s |
| Return: `return_pending`, `return_conflicting_use` | Passed |
| Reconcile: `reconcile_stopped`, `reconcile_lost_reply` | Passed |
| Checkpoint `checkpoint_created` | Passed, 155 s |
| Checkpoint state-expiry removal | Passed, 177 s |
| `test_restore_disk_loss.py -s` | Passed, 24 s |
| Return `return_after_deadline` | **Failed**, see below |
| Reconcile `reconcile_after_deadline` | **Failed**, see below |

The two deadline variants allow 30, 35 and 45 seconds for acceptance, input and
completion. On this 2-CPU host, acceptance alone took 21 s, so the completion
deadline passes before or during the run. Both variants also fail the same way
on the ticket 46 snapshot and image. This is host timing, not ticket 47. No
fix is claimed.

## Defects found by the installed runs

All were in fixtures or the test harness. No product defect was found.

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

## Not done or uncertain

- The two legacy deadline variants above still fail on this host.
- `run_prepared` stores the job dictionary it receives. A stale dictionary is
  refused later (fail closed), but the row is written first. Only trusted
  internal callers reach it.
- WP5's two cases ran twice, not three times.
- Checkpoint retention capture moved to [ticket 61](issues/61-checkpoint-retention-capture.md).
- The `session` scope stays uncovered. Ticket 49 qualifies linkage and ticket
  50 owns re-enablement. Restored work stays quarantined.
