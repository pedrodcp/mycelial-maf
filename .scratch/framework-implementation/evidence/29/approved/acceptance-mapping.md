# Ticket 29 approved cleanup validation

Status: component-qualified. This supplements the historical
non-destructive checkpoint in the parent directory; it does not replace its
failed runs or claim that later backup, restore or release gates passed.

| Requirement | Implementation | Installed behavioural evidence |
| --- | --- | --- |
| A19: independent original clocks and monotonic shortening | Registered-content lineage, input/result/knowledge/history ceilings, journal roles, operator decrease pins and current runtime guards | Retention, work retention, SQL cleanup, history and broker/planner role tests |
| A71: expired knowledge cannot remain fresh | Independent observation metadata ceiling; no rewrite of historical evidence JSON | Current and initial operator knowledge tests, source still retained |
| A76: cleanup preserves accepted work and uncertainty | Private payload removal, immutable receipt/claim/budget controls, typed delivery tombstones and no fabricated stopping | Accepted request erasure, pending-event disposal, uncertain stop cleanup and cancellation tests |
| A77: bounded truthful local cleanup | Fixed SQL functions, 64-object maximum, anchored unlink/fsync before quota release, durable proofs and separate owner outcomes | SQL privilege/batch denial, file fault/restart/rollback/race cases and owner API/SDK/CLI reports |

Unknown original clocks remain quarantined with no new deadline. Logical local
removal does not prove physical-media, backup or remote erasure. Backup and
restore qualification belong to tickets 30–31; reference-host workload and release
qualification remain separate.

Final evidence: native/Linux quality each 231 passed and 424 explicit skips;
87 unique successful installed cases across source-bound cohorts, with 45 on
final runtime `1828343`. `component-cases.json` lists every selected case and
preserves failed cohort summaries. The remaining 42 cases exercise unchanged
paths from `be5113d`; both subsequent SQL namespace fixes pass on final source.
Actual removal covers private request/input/result/checkpoint, broker, plan,
validation and performance paths while preserving control state. Legacy forward
upgrade and repeat migration are also exercised. See `qualification.json` and
`commands.md` for exact source/configuration, failures, corrections and limits.
