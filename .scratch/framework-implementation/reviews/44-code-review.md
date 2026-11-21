# Ticket 44 independent reviews

Standards and Spec use independent reviewers. Both review the change from
`9cc7867738512cf432450bcc23cfdf04e0627974` to `eb30207` in parallel.
Both recheck `e910338` after the first corrections.
The [validation record](../44-validation.md) records the installed checks.

## Standards

| Finding | Disposition |
| --- | --- |
| Local relay capacity could roll back mandatory expiry. | The relay charge and insertion now use a savepoint. Failure records a gap and commits the restriction. |
| A later gap on the same goal could return a successful acknowledgement. | The runtime returns pending after a gap commits. Goal evaluation and plan abandonment retries also check the goal proof before acknowledgement. |
| Multiple custody calls could monopolize the control transaction. | Reservations share a 1.5-second budget. Goal-page publication retries share a three-second budget outside the acquisition transaction. |
| Capture adds a maximum of 128 subgoal check references. | Open. The existing goal definition contract has no such maximum. The enabled profile can reject a previously valid subgoal. |
| Repeated intent type lists in the custodian can drift. | Heuristic. The change extends the existing dispatch lists and verifies the added types in the installed cases. |

## Spec

| Finding | Disposition |
| --- | --- |
| Pre-SQL retries could replace plan, step, renewal, capacity and goal facts. | The signed first proposal now retains the selected IDs, clocks and accounting bounds for these paths. Retry compares the source and proposed state before mutation. |
| Goal exhaustion and subgoal checks lacked an owning relay. | Both now have typed capture. The subgoal check publishes the spent invocation before starting its worker and publishes the outcome before dependency reuse. |
| Source-loss evidence only stopped the runtime. | The capacity and publisher cases now remove their test-owned database and verify the independent journal. |
| Quota changes can bypass capture in retention SQL and proof replay. | Open. The runtime collector covers the ordinary charge helpers. Direct SQL in cleanup still changes instance and publisher quota. Authentication replay changes the same instance counter outside custody. |
| A quota retry can reserve a distinct intent after SQL rollback. | Open. The quota key still contains the PostgreSQL transaction ID. A rollback leaves the original intent unresolved and a retry can reserve another. |
| Cross-goal reuse checks only whether the SQL receipt exists. | Open. These aggregate paths still need exact signature verification for each released goal or step whose slot contributes to admission. |
| Installed fault coverage remains incomplete across the full matrix. | Open. The validation record lists the case and review boundaries. Restore stays in quarantine. |
