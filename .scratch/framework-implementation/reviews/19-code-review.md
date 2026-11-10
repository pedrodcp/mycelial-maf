# Ticket 19 independent code review

Base: `8d80fb9` (integrated ticket 18 / PR #19).
Diff: `git diff 8d80fb9...HEAD`; initial implementation `8d5b38d`,
review corrections `ba1cfde` / `ca0c8f6`, final runtime `0d97739`.
The invoked implement/code-review skills require independent fresh-context
Standards and Spec reviewers. These were static reviews; runtime evidence is separate.

## Standards

Initial findings:

- P2: allocation relationship authorisation occurred after parent I/O. Fixed:
  allocate verifies its requester first; claim also loads/matches its issued
  binding first. All ancestor token/HTTP calls share one monotonic five-second
  deadline, and the exact current relationship is rechecked at commit.
- P2: owner child lists used 200 entries and raw UUID cursors. Fixed: the existing
  `PageQuery` convention supplies default 25/max 100, opaque caller/network/agent/
  parent-bound cursors, strict query parsing and authority checks on every page.
- Judgement: duplicated accepted-task policy/consumed-approval checks. Fixed:
  worker execution and delegation share `WorkStore.continuation`.

Final independent report at `ca0c8f6`: no remaining actionable Standards/security
findings. Exact original-authority bindings and claims remain mandatory under
bounded fan-out four and one five-second token/HTTP deadline. Withdrawal preserves
accepted work; cancellation remains explicit. Child cessation and external-effect
uncertainty remain separate, with affected root reservations held and reconciliation
retried. The earlier findings remain resolved.

## Spec

Initial findings:

- P1: the receiving owner did not enforce its own incoming depth bound. Fixed:
  root-issued depth includes the receiving edge and is checked against effective
  receiving limits before acceptance; missing child depth fails closed.
- P2: delegated retries stopped at the first acceptance window. Fixed: explicit
  retry authorisation and persisted retry lineage use the original completion
  bound, with fresh bounded request windows and unchanged cumulative counters.

The first correction review found P1: withdrawal cancelled already accepted work,
contrary to T10/G11. Fixed: withdrawal preserves the accepted task and returns its
existing decision. The separate `task.cancel` message requests stopping. Both
late-original fencing and accepted-work preservation have public regressions.

Final independent report at `ca0c8f6`: no remaining Spec findings. Withdrawal now
satisfies T10/G11; receiver depth and delegated retries remain fixed. Parallel
original-authority checks retain exact bindings and one freshness window for A73.
Separating stopping from external-effect settlement preserves X3/A54/A57 uncertainty
and conservative shared reservations. No unrelated scope creep identified.

Final: Standards 0 remaining findings; Spec 0 remaining findings.
Neither reviewer executed tests or inspected private runtime state.

## Final runtime correction

`0d97739` adds the missing agent-runtime quota-table grant needed by actual
withdrawal RPCs and maps database faults to retryable service faults in the
long-lived descendant driver. Both independent reviewers inspected
`ca0c8f6..0d97739`: no remaining Standards/security findings and no Spec findings
or scope drift. The grant adds SELECT/INSERT/UPDATE on the existing bounded quota
table, without delete/schema privileges. Test cleanup restores deliberately stopped
fixture services; failure diagnostics contain only public control state/fault codes.
All temporary production diagnostics were removed.

Final runtime review: Standards 0; Spec 0. Runtime evidence remains separate.

## Final test and operator-guide delta

The Standards reviewer separately inspected the final `9d66940` delta: no
remaining actionable findings. The guide distinguishes migration from explicit
runtime grants. Tests preserve parent/new-child reservations through the entire
outage, accommodate an already settled older retry, and allow bounded independent
root reconciliation after provider stopping. No runtime behavior changed.
