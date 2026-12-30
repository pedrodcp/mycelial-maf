# Ticket 52 validation record

This drill crashes a service in a drain, rolls its image back, breaks a migration and repairs
it forward, on one Linux host. It does not claim administrator recovery (ticket 53), a
restore of a lost host or a release gate.

## Tested platform

Linux x86-64, Python 3.14.11, PostgreSQL 17.12 with TLS, Keycloak 26.8.4, age 1.3.2, Docker.
The service ran from the image of `deploy/Dockerfile.service`.

## Configuration

`tools/next_build_fixture.py` makes three later images from the service image. Each adds
test-only schema revisions of `tools/schema_drill.py` and knows the newest one.

| Image | Added steps | Meaning |
| --- | --- | --- |
| compatible | `expand` | A release that the present build can work beside |
| defective | `expand`, `backfill`, `broken` | A release whose last step fails |
| repaired | `expand`, `backfill`, `contract` | The corrected release |

The agent has one trusted handler. Its task runs when the drain starts. The work limits are:
acceptance 60 s, completion 600 s, 8 open requests, 3 candidates.

## Steps and results

All steps are in one test, on one database, so that each step starts from the state that the
previous step left:
`tests/integration/test_image_rollback_postgres.py::test_a_crashed_drain_a_rollback_and_a_repair_keep_the_uncertain_work`.

| Step | Surface | Result |
| --- | --- | --- |
| Plan the drain of the running handler | `mycelial upgrade plan` | Drained profile written |
| Kill the service in the drain, start it with the drained profile | service image | The task shows an `unknown` execution; it is not run again |
| Ask for the settlement, and try to activate | `mycelial upgrade status`, `activate` | Both exit 5: one open task; no output written |
| Send new work | `WorkClient` | Declined with `contract_unavailable` |
| Stop, back up, expand, start the compatible image | `mycelial database migrate` of that image | Same task, terms, contracts and unknown result; usage continues to grow |
| Roll back: start the old container on the new schema | service image | Ready; same facts; it declines new work and usage grows from the last value |
| Start the closing release while the old container works | `database migrate` | Refused with `migration_service_connected`; the service continues |
| Stop, back up, start the defective release | `database migrate` | Fails after its backfill; the database is closed |
| Start the old and the compatible container | service image | Both end by themselves; usage did not change |
| Two operators start the repaired release at the same time | `database migrate` | One job changes the database; each backfill row changed one time |
| Start the old and the compatible container again | service image | Both refuse the newer schema |
| Start the repaired image | `WorkerClient`, `WorkClient`, `upgrade status`, `activate` | Same facts; still one open task, still exit 5; new use is counted |

The compared facts are the task view from `WorkerClient` (lifecycle, progress, execution), and
the stored contracts, accepted terms, worker jobs and work slots.

## Commands and results

| Command | Result |
| --- | --- |
| `MYCELIAL_UPGRADE_INTEGRATION=1 pytest tests/integration/test_image_rollback_postgres.py` | 1 passed in 165 s |
| `pytest tests/integration/test_workers_postgres.py -k runtime_loss` (it shares a changed helper) | 1 passed |
| `tools/check.py` | 1463 passed, 1107 skipped (they need real services or another user) |

The drill found no defect in the service, so this ticket changes no service code.

## Related evidence

- A drain that settles and then activates, and a refused reuse of an accepted contract
  version: `tests/integration/test_upgrade_settlement_postgres.py` and `tests/test_upgrades.py`.
- A migration process killed in a batch, and a step that lowers usage or settles an uncertain
  external action: [51-validation.md](51-validation.md).

## Limits

- The later images differ from the present one only in their schema. A real release also
  changes code, so each release with an `expand` step needs its own rollback check.
- The uncertain work is a worker run. No uncertain external action goes through this drill; the
  migration job protects those rows, and ticket 51 tests that check.
- The newer image cannot be rolled back after a `backfill` or `contract` step. Only a repair
  forward, or a restore in quarantine, is possible.
- One host. A loss of power is not tested.

## Acceptance

A82 only, and only its slice of image rollback, forward repair and faults in a drain or a
migration. The A39 marker of the test shows a drain slice. Neither whole ID is passed.
