# Exact single-use owner approvals (ticket 10)

An installed broker can propose an operation only after a current policy decision
returns `require_approval`. The owner can review its immutable binding, explicitly
grant it once or revoke it. Granting never starts work. The production worker
interface remains closed until ticket 14; this component is qualified through the
explicit real PostgreSQL/HTTPS compatibility harness described in [broker.md](broker.md).

## Owner interface

Provision `owner:approval:manage` independently in the issuer and stored principal
registry for this agent's `owner_human` or explicitly scoped `owner_service`.
Reads require `owner:records:read`. Agent and network administrator roles cannot
manage approvals even with an owner audience and scope. Human sessions retain
MFA, PKCE, DPoP and native credential storage. Automation receives no grant scope
by default. The private control listener exposes:

```text
GET  /v1/owner/agents/{agentId}/approvals?limit=25&cursor=...
GET  /v1/owner/agents/{agentId}/approvals/{approvalId}
POST /v1/owner/agents/{agentId}/approvals/{approvalId}/commands
```

The POST body requires `commandId`, `approvalId`, `expectedRevision` and an
explicit `grant` or `revoke` command. A grant may supply a shorter UTC `expiresAt`.
CAS conflicts return 409. An identical command ID/body returns its original
historical result even after consumption; changed content with that ID conflicts.
Current identity, stored role/scope, owner binding and trust are checked again
after the shared authority lock is acquired. Review pages are bounded to 100;
cursors bind the principal, network and resource and convey no authority.

`ApprovalClient` provides `read`, `approvals` and `change` with fresh DPoP proofs.
The CLI uses the same public API and an existing owner profile/login:

```sh
mycelial approval show --profile owner.json --url https://agent.example:8444/ --agent-id AGENT_UUID --approval-id APPROVAL_UUID --json
mycelial approval grant --profile owner.json --url https://agent.example:8444/ --agent-id AGENT_UUID --approval-id APPROVAL_UUID --expected-revision 1 --command-id NEW_COMMAND_UUID --json
mycelial approval revoke --profile owner.json --url https://agent.example:8444/ --agent-id AGENT_UUID --approval-id APPROVAL_UUID --expected-revision 2 --command-id ANOTHER_COMMAND_UUID --json
```

Use `--ca-file` for an operator-managed private CA. `approval list` also accepts
`--limit` and `--cursor`. A response is retained evidence, never a credential that
can be forwarded to execute an action.

## Binding and dispatch

The binding fixes the owner, agent, action, full accepted context, operation,
recipient, canonical parameters/data, policy identity and original authority end.
For the installed JSON HTTPS profile, `recipientRef` is `https-operation:` plus
SHA-256 of canonical `{adapterRef, origin, method, path}`. Both parameters and data
digests cover the entire outgoing canonical JSON body. Complete paths and raw
data remain in the action's private payload; control storage retains digests and
safe references only. Another path, manifest, body, context or policy epoch needs
fresh authority. An approval cannot satisfy a deny or ordinary allow path.

```text
current require_approval → atomic pending approval + retained action intent
owner review → explicit grant (no dispatch)
separate installed broker resume → fresh job/policy/membership/binding checks
  → atomic single claim + consumed approval, commit
  → DNS/TLS → fresh exact consumed claim/policy/expiry checks → HTTP once
```

Pending proposals expire at their original context authority end. A grant expires
at the earliest of that end, the current approved `approvalSeconds` (default 60)
and an explicitly shorter requested expiry. Claim and pre-I/O checks also clamp
from the original grant instant using current local/inherited `approvalSeconds`;
tightening cannot preserve a previously longer lifetime. Task completion and tightened limits
still use the original accepted start. No transaction waits for the owner or
performs remote I/O. Policy replacement/revocation invalidates unconsumed grants;
reads lazily record expiry or policy withdrawal. Owner revocation is an explicit
terminal transition. Approval and action state are serialized under the same
authority/storage lock as management commands.

Only one consumer can claim an action and consume its grant, in one database
transaction. Consumption stays terminal after expiry, policy withdrawal, crash,
timeout, lost response or broker replacement. Before-I/O denial can record
`confirmed_not_applied` while the approval remains spent. Lost replies retain
unknown external effects. Duplicate requests observe retained state; no recovery,
refund or automatic redispatch is provided. The compatibility-only
`resume_approval` method obtains context from its installed session registry;
neither owner commands nor request bodies can supply execution authority.

## Persistence and upgrade

Stop affected services and explicitly migrate to forward-only `0007_approvals`,
then apply `grant_runtime` using operator credentials and verify readiness before
reopening. Upgrade agents and network services together. Runtime cannot migrate
or grant itself privileges. Use forward repair; downgrading code/schema or
replaying an old claim is unsupported.

`control.approvals` stores the safe binding, immutable digest, policy activation
epoch, lifecycle and unique consumed claim. Each proposal reserves 8 KiB of
logical control capacity, of which at most 7 KiB is the serialized record.
Lifecycle updates use that reservation. Command results are separately charged;
owner revocation uses the existing bounded safety reserve, including while
ordinary payload admission is unavailable. Raw broker content remains solely in
`payload.broker_actions`; missing or substituted restored bodies cannot dispatch.
Retention and cleanup belong to ticket 29.

## Verification boundary

The public SDK regression checks exact record identity, strict revisions, fresh
proofs and lifecycle chronology. The explicitly enabled Linux suite uses real
PostgreSQL, Keycloak, native Secret Service, owner HTTP/SDK/CLI and an isolated
HTTPS effect ledger. It covers denial, owner-role isolation, command replay/CAS,
concurrent consumption, storage rollback, late expiry/policy withdrawal, lost
response and fresh broker lookup. The future production worker API is not mocked
into a production claim: only an operator-controlled session harness enables it.

With the frozen toolchain and pinned service image, run in a new private
`XDG_DATA_HOME` inside `dbus-run-session` after unlocking Secret Service:

```sh
MYCELIAL_APPROVAL_INTEGRATION=1 MYCELIAL_SERVICE_IMAGE=mycelial-service-compat:local .venv/bin/python -m pytest tests/test_approvals.py tests/integration/test_approvals_postgres.py --tb=short --no-showlocals --junitxml=build/approval-results.xml
```

The PR records exact-source commands and results, plus all affected component
regressions. Hosted Actions remain unused; commits and squash subjects carry
`[skip ci]`. This slice contributes A08/A18/A30/A66/A80. It does not qualify
production workers, data sharing, task admission, workload/soak or release gates.
Tickets 38/39 still require the unavailable reference host; 40 remains blocked.
