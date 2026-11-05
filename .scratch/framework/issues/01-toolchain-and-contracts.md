# M0: Build/toolchain and contracts

Type: task
Status: ready-for-agent
Blocked by: none
Updated: 2026-11-05
Execution: Not started. This ticket is a specified handoff, not authorisation to run it during the specification pass.

## Scope

Resolve and commit the selected available secure Python/dependency/image/tool lock. Establish Ruff formatting/lint, strict mypy and pytest. Keep schemas and wire rules authoritative. Prove real Keycloak DPoP, PKCE/MFA, private-key assertions and joserfc compatibility before dependent implementation; enforce the legacy-JOSE import prohibition.

## Authoritative design

- [Product specification](../spec.md), all applicable Q1–Q7 contracts and [traceability](../traceability.json).
- [Runtime and operations](../implementation-and-operations.md).
- [Release procedures and milestone gate](../workload-and-release.md).

## Acceptance and verification

Complete the M0 exit gate and all applicable cases in TC-IDENTITY, TC-APPLICATIONS.
Map each implemented test to its acceptance IDs; do not report a whole test family
as passing while required cases are missing. Run the offline spec verifiers plus
appropriate formatting/lint/type, integration, fault and security checks. Record
exact commands, stack/fixture identities, outcomes and unresolved risks. Future
milestones remain required for the private release.

## Comments

- 2026-11-05: Created from the completed specification; implementation has not started.
