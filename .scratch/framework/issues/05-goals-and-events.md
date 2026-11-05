# M4: Goals and events

Type: task
Status: ready-for-agent
Blocked by: 03, 04
Updated: 2026-11-05
Execution: Not started. This ticket is a specified handoff, not authorisation to run it during the specification pass.

## Scope

Implement structured hierarchical method planning, bounded DAG/dataflow expansion, one active revision per goal, events/reassessment, goal/task lifecycle distinctions, priorities and standing-goal renewal. New evidence cannot reset counters, resume suspended goals or authorise work.

## Authoritative design

- [Product specification](../spec.md), all applicable Q1–Q7 contracts and [traceability](../traceability.json).
- [Runtime and operations](../implementation-and-operations.md).
- [Release procedures and milestone gate](../workload-and-release.md).

## Acceptance and verification

Complete the M4 exit gate and all applicable cases in TC-GOALS.
Map each implemented test to its acceptance IDs; do not report a whole test family
as passing while required cases are missing. Run the offline spec verifiers plus
appropriate formatting/lint/type, integration, fault and security checks. Record
exact commands, stack/fixture identities, outcomes and unresolved risks. Future
milestones remain required for the private release.

## Comments

- 2026-11-05: Created from the completed specification; implementation has not started.
