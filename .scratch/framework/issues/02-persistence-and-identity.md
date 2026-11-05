# M1: Persistence and identity

Type: task
Status: ready-for-agent
Blocked by: 01
Updated: 2026-11-05
Execution: Not started. This ticket is a specified handoff, not authorisation to run it during the specification pass.

## Scope

Implement isolated databases, migrations, pools, transactional inbox/outbox, leadership fencing, identity bootstrap, directory and live memberships. Enforce exact token/principal/resource bindings, role separation and atomic durable proof replay; include outage and stale-claim tests.

## Authoritative design

- [Product specification](../spec.md), all applicable Q1–Q7 contracts and [traceability](../traceability.json).
- [Runtime and operations](../implementation-and-operations.md).
- [Release procedures and milestone gate](../workload-and-release.md).

## Acceptance and verification

Complete the M1 exit gate and all applicable cases in TC-IDENTITY, TC-OPERATIONS.
Map each implemented test to its acceptance IDs; do not report a whole test family
as passing while required cases are missing. Run the offline spec verifiers plus
appropriate formatting/lint/type, integration, fault and security checks. Record
exact commands, stack/fixture identities, outcomes and unresolved risks. Future
milestones remain required for the private release.

## Comments

- 2026-11-05: Created from the completed specification; implementation has not started.
