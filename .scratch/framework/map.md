# Mycelial implementation map

> Frozen specification baseline. Live progress is in the
> [implementation map](../framework-implementation/map.md).

Updated: 2026-11-05. Specification ready; application implementation not started.
`ready-for-agent` means fully specified. Dependencies still apply; these tickets
are not claimed or executed by the specification pass.

Start with [the specification](spec.md), [Q6 operations](implementation-and-operations.md)
and [Q7 release gates](workload-and-release.md). [Traceability](traceability.json)
maps every requirement and acceptance ID to planned test families; it is not a
passing test report. Claim an unblocked ticket before later implementation.

| Milestone | Ticket | Status | Blocked by ticket |
| --- | --- | --- | --- |
| M0 | [Build/toolchain and contracts](issues/01-toolchain-and-contracts.md) | ready-for-agent | none |
| M1 | [Persistence and identity](issues/02-persistence-and-identity.md) | ready-for-agent | 01 |
| M2 | [Collaboration and approvals](issues/03-collaboration-and-approvals.md) | ready-for-agent | 02 |
| M3 | [Isolated execution](issues/04-isolated-execution.md) | ready-for-agent | 03 |
| M4 | [Goals and events](issues/05-goals-and-events.md) | ready-for-agent | 03, 04 |
| M5 | [Knowledge and artifacts](issues/06-knowledge-and-artifacts.md) | ready-for-agent | 02, 03, 04, 05 |
| M6 | [API/CLI examples and qualification](issues/07-qualification-and-private-preview.md) | ready-for-agent | 01, 02, 03, 04, 05, 06 |

## Specification outcome

Q1–Q7 are complete at the design level. No blocking design decision remains for
the private v0.1 scope. Schemas, OpenAPI, examples, defaults and fixture identities
have offline verifiers. Application, deployment and security/performance evidence
remain pending. No runtime, infrastructure or public release was created.
