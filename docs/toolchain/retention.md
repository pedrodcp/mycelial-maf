# Retention metadata and blocked cleanup

Ticket 29 currently enforces registered input/result/knowledge lifetimes and keeps
immutable local source clocks separately from raw values. The ledger records the
first collection, original deletion bound, class, source IDs and metadata identity.
A retry cannot reset that clock. Missing original/source metadata denies fresh use;
no missing row proves that work never happened or an allowance is unused.

The current maintenance implementation is deliberately non-destructive. Physical
cleanup is blocked by automatic approval review pending explicit authorization of
the fixed expiry-only operations in the ticket follow-up. No data or volume files
are removed, no physical quota is released, and no report claims successful erasure.

Owners can inspect status, bounded metadata-only dry-run pages and
logical deletion observations through API/SDK/CLI:

```sh
mycelial retention status --profile owner.toml --url https://agent.example/ --agent-id UUID
mycelial retention preview --profile owner.toml --url https://agent.example/ --agent-id UUID --limit 25
mycelial retention list --profile owner.toml --url https://agent.example/ --agent-id UUID --limit 25
mycelial retention show --profile owner.toml --url https://agent.example/ --agent-id UUID --report-id UUID
```

`RetentionClient.status`, `.preview`, `.reports` and `.read` use current owner
records authority. IDs/cursors do not grant access. Preview values are opaque
record IDs, known expiry times and whether source proof is available; raw values,
criteria and private errors are excluded. Owner preview pages default to 25 and
allow at most 64 items; `nextCursor` advances independently of maintenance. Cursors
bind the compound kind/key position to the current principal and agent, and each
page rechecks owner authority. Maintenance persists its own compound cursor and
wraps after the last key, so retained quarantine rows cannot starve later reports.

Status `pending` counts observations in the last bounded maintenance batch, not a
global total; `pendingTruncated` says more items followed that batch. Owner preview
`truncated` and `nextCursor` indicate another readable page.

Status always exposes `requiresApproval=true` and never reports cleanup complete.
Expired inline content is observed as still present; unavailable file-removal
proof or a missed 15-minute local cleanup bound is reported as failed. Backup
state remains unknown without independently verified backup evidence. Remote
copy state covers recorded compliant transfers only and cannot prove all external
copies absent or erased.

`operator.configure_retention(connection, settings)` is the explicit privileged
step that synchronizes the operator-owned cleanup periods with configured input,
result, knowledge and history settings. Runtime has read access only to that
policy. A mismatched profile reports `policy_sync_required`; existing read guards
can tighten immediately, without inventing a successful physical-cleanup gate.

Migration 0024 is forward-only, seeds only authenticated existing clocks, and
quarantines unbound broker/planner/result/checkpoint history. It never fabricates
fresh collection times for legacy data. Registered ledger inserts are bounded by
the ordinary control storage limit; cleanup/status observations use only the
existing safety reserve. Control-only backup/restore must preserve this ledger,
quarantine and deletion history independently of excluded payload values.
