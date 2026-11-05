# M6: API/CLI examples and qualification

Type: task
Status: ready-for-agent
Blocked by: 01, 02, 03, 04, 05, 06
Updated: 2026-11-05
Execution: Not started. This ticket is a specified handoff, not authorisation to run it during the specification pass.

## Scope

Complete SDK/API/CLI parity, reference handlers and independent validators, cross-owner/two-host flows, all mapped adversarial/fault/concurrency gates, controlled upgrade/restore drills, three 50-agent measurement runs and two-hour soak. Produce reproducible release evidence and operator documentation; no automatic public publication.

## Authoritative design

- [Product specification](../spec.md), all applicable Q1–Q7 contracts and [traceability](../traceability.json).
- [Runtime and operations](../implementation-and-operations.md).
- [Release procedures and milestone gate](../workload-and-release.md).

## Acceptance and verification

Complete the M6 exit gate and all applicable cases in TC-COLLAB, TC-GOALS, TC-IDENTITY, TC-POLICY, TC-EXECUTION, TC-DATA, TC-OPERATIONS, TC-APPLICATIONS, TC-CAPACITY.
Map each implemented test to its acceptance IDs; do not report a whole test family
as passing while required cases are missing. Run the offline spec verifiers plus
appropriate formatting/lint/type, integration, fault and security checks. Record
exact commands, stack/fixture identities, outcomes and unresolved risks. Future
milestones remain required for the private release.

## Comments

- 2026-11-05: Created from the completed specification; implementation has not started.
