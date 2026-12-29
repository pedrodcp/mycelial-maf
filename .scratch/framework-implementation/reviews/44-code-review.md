# Ticket 44 independent reviews

## PR #46 blocker follow-up

Standards and Spec review `8ffefbac06e3b7010bf11027ea6c70630f077661` through
the follow-up commits. Both independently pass the final source changes at
`4549048b45869387e9162929f02a0a3a99729bfd`.
They also pass the fixture-only delta at `7957116a347ea449e2d4c9daa6da507479788c79`.

| Finding | Disposition |
| --- | --- |
| PostgreSQL transaction IDs can replace a quota intent after rollback. | Owning transactions bind stable operation IDs before charge. Fresh ownerless intents fail closed. Old signed records remain readable. |
| Cleanup changes the balance of an earlier pending quota intent. | V77 stages confirmed metadata costs inside the live cap and outside the signed business starting balance. A separate publisher incorporates the exact costs. |
| Content, authority, and action retries can expose a result before its quota terminal. | Exact received and owned phases require their quota proof. Membership and activation publication share the owning quota key. Repeated mandatory gaps keep later receipts pending. |
| Scheduled wakes can change their signed batch after a rollback. | Each due watch owns one occurrence. Its original due time survives reconfiguration. An evaluation verifies its creation and event quota. |
| Decision and planning retries can strand a later eligible condition. | Live retries reuse transient closed outcomes. The scheduler preserves the original holder, method and deadlines. It resumes exact begin, condition and activation phases. A replacement holder stays fenced, and process loss keeps pending quota. |
| Granular grants may omit a local cleanup update. | Runtime readiness checks the writable health fields and prohibits access to staged accounting fields and private proof helpers. |

Both reviews use the [installed validation record](../44-validation.md) for
runtime evidence. Scope qualification and holder-loss reconciliation remain
with the existing later tickets.

## Earlier review history

Standards and Spec use independent reviewers. Both review the change from
`9cc7867738512cf432450bcc23cfdf04e0627974` to `eb30207` in parallel.
Both recheck `e910338` after the first corrections.
Both recheck `8f4f761`. Standards rechecks the expiry retry guard at `2af4899`.
Both recheck the signed release and subgoal changes at `7ff5eeb` in parallel.
Both recheck the step acknowledgement and fixture corrections at `79e689d`.
Both review replay, cleanup and aggregate verification at `db4428d` in parallel.
Both recheck the quota owner changes at `ab26509` and the activation fixes at
`01ed85d` and `f41d3a5`.
Both review the stopped-task trigger correction at `e05eb36`. Their follow-up
adds null-safe state and Boolean reservation validation at `959a2f2`.
The [validation record](../44-validation.md) records the installed checks.

## Standards

| Finding | Disposition |
| --- | --- |
| Local relay capacity could roll back mandatory expiry. | The relay charge and insertion now use a savepoint. Failure records a gap and commits the restriction. |
| A later gap on the same goal could return a successful acknowledgement. | The runtime returns pending after a gap commits. Goal evaluation and plan abandonment retries also check the goal proof before acknowledgement. |
| Multiple custody calls could monopolize the control transaction. | Reservations share a 1.5-second budget. Goal-page publication retries share a three-second budget outside the acquisition transaction. |
| Capture adds a maximum of 128 subgoal check references. | Resolved at `7ff5eeb`. The signed facts contain a count and ordered reference digest. Exact retry derives the same wire IDs from the first invocation. The native test covers 129 references. |
| Unrelated pending goal changes can block step reuse. | Resolved at `79e689d`. Reuse verifies the exact release and matches gaps on that change. |
| Aggregate proof checks can hold the shared storage lock past the safety lock timeout. | The original signature scan under lock is corrected. The earlier verifier alone takes 2.242 seconds with 4,096 synthetic rows. `6514268` verifies signatures off-lock. The locked SQL recheck hashes the selected rows. Resolved 2026-12-29: with the 4,096-relay limit reached, the longest measured recheck holds the lock for 0.40 seconds, below the one-second safety lock wait. |
| Plan activation, withdrawal and worker launch start charges before binding a stable owner. | Resolved at `ab26509`. The owning SQL transactions bind the original attempt, inbox receipt and signed job plan before their first charge. |
| Abandon can acknowledge a released captured step if both release relays are missing. | `c4df155` checks captured preparation for the first attempt. `730918a` follows the same operation across revised attempts. Legacy steps without a captured preparation keep the idempotent retry. |
| Repeated intent type lists in the custodian can drift. | Heuristic. The change extends the existing dispatch lists and verifies the added types in the installed cases. |

## Spec

| Finding | Disposition |
| --- | --- |
| Pre-SQL retries could replace plan, step, renewal, capacity and goal facts. | The signed first proposal now retains the selected IDs, clocks and accounting bounds for these paths. Retry compares the source and proposed state before mutation. |
| Goal exhaustion and subgoal checks lacked an owning relay. | Both now have typed capture. The subgoal check publishes the spent invocation before starting its worker and publishes the outcome before dependency reuse. |
| Source-loss evidence only stopped the runtime. | The capacity and publisher cases now remove their test-owned database and verify the independent journal. |
| Quota changes can bypass capture in retention SQL and proof replay. | The owner approves separate transient replay measurement within the live cap. `730918a` captures business totals. `8e5dc5d` holds confirmed refunds until their signed release. Mandatory cleanup still charges for tombstones, reports and quarantine rows outside capture. |
| A quota retry can reserve a distinct intent after SQL rollback. | `730918a` binds command, network configuration, inbox, first-bound and typed owners to stable operation identities. A competing owner cannot add a charge while a bound intent stays pending. Runtime transactions without a stable owner still use the PostgreSQL transaction ID. |
| Cross-goal reuse checks only whether the SQL receipt exists. | Resolved at `7ff5eeb`. Fresh admission checks signed receipts and the relevant goal or step state before reuse. The lock-duration finding is resolved above. |
| Abandon can acknowledge during an observed release's pending terminal. | Resolved at `79e689d` for a retained relay. The exact retry publishes the same observed release before acknowledgement. The later missing-relay guard follows the original operation across plan revisions. |
| Activation retry could acknowledge a plan whose quota proof stays pending. | `01ed85d` publishes the exact storage relay before the plan receipts. `f41d3a5` also requires the returned active attempt to match the verified attempt if a concurrent revision changes the selection. Both reviewers close those source findings. |
| The source trigger rejects a signed observation for an already stopped task. | The new migration allows an accepted observation to retain its hold with continuation closed. It still rejects continuation for other states. State and Boolean shape checks preserve the trigger's validation. |
| Installed fault coverage remains incomplete across the full matrix. | Resolved 2026-12-29. The [fault coverage table](../44-accounting-matrix.md#fault-coverage) names the test of each row and fault, and states what is not interrupted. Restore stays in quarantine. |

### Periodic watch reconfiguration

The Spec recheck confirms the conflict update writes `interval_seconds` and
preserves `due_at`. The due occurrence keeps its original quota operation after
an interval change. The installed regression interrupts after custody intent and
changes the interval from 600 to 900 seconds. It checks that retry retains the
original operation and schedules the next occurrence at the new interval.
[Installed regression](../../../tests/integration/test_recovery_reassessment_postgres.py)

## Quota review follow-up

An exact business retry needs a fresh DPoP proof under I7 and A59. The owner
chooses to measure replay bytes separately within the existing live cap.
The durable business total in a quota intent excludes those replay bytes.
Replay protection and the safety reserve still use the live total.

The command ledger already has the authenticated principal, command ID,
target-bound request digest and result ID. A stable quota identity uses the owning
transaction and those inputs. Its installed check must interrupt SQL after intent,
restart the source, retry with a fresh proof and compare both signed quota pairs.

Cleanup can retain its safety behavior. The removal functions know the original
publisher and actual retained bytes under the storage lock. A complete producer
needs exact removal evidence and an accounting relay in the owning transaction.
This covers the four SQL batch cleaners and artifact finalization after unlink.
The separate quota publisher uses exact removal holds and stable owner IDs.
Mandatory local cleanup keeps the original charges until refund publication.
An unresolved positive control charge can change the starting balance of a
pending refund. Exact retry cannot rebase that balance. A prepared accounting
path for those mandatory control charges and uncertain gap reconciliation stay
open. The follow-up at the top of this page adds that path. Ticket 49 owns the
gap reconciliation.
