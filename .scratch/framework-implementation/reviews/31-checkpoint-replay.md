# Checkpoint control replay review

Fixed point: `09802a4`. Scope: working-tree projection wiring, new checkpoint
reducer and integration tracer, optional archive/before-launch fixture support,
and checkpoint inspection fields. Two fresh read-only reviewers inspected the
changes independently under the code-review skill. No tests run by reviewers.

## Standards

No actionable documented-standard breaches. The reducer follows existing replay
preparation/publication boundaries, verifies source DTO hashes, preserves unknown
and restrictive controls, and bounds preparation. One optional naming heuristic:
`connections(allowed)` concealed source fencing and session termination in the
test. Renamed to `set_source_database_connections_allowed`; behavior unchanged. The Spec reviewer also rechecked the test-only UTC instant
comparison correction: equivalent `Z`/`+00:00` timestamps compare equally, while
the later whole-row equality still proves exact baseline preservation.

## Spec

No actionable implementation defect. Exact record/scalar joins, post-cut intent
guard, no double charge for baseline SQL and conservative byte holds match the
partial checkpoint scope. Existing journal validation supplies launch/session
parent and producer binding. No bytes, stopping proof or authority inferred.

The integration cohort directly exercises one checkpoint at two source cuts,
actual source exit/restart, target COMMIT rollback, custody restart and offline
inspection. Multiple checkpoints, consumed/null/shortened baseline variants,
baseline/hash conflicts and omitted-pre-cut-row denial branches remain reviewed
in source but not directly runtime-qualified here. These evidence gaps remain
explicit; this review does not certify all branch behavior or the entire ticket.

Summary: Standards 0 documented breaches, 1 optional naming finding resolved;
Spec 0 actionable code defects, explicit runtime coverage gaps retained. Complete
capture/epochs, broader state/latest accounting, live reconciliation and final
integrated qualification/whole-ticket review remain pending.
