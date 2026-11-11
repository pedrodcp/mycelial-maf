# Retention and bounded local cleanup

Ticket 29 currently enforces registered input/result/knowledge lifetimes and keeps
immutable local source clocks separately from raw values. The ledger records the
first collection, original deletion bound, class, source IDs and metadata identity.
A retry cannot reset that clock. Missing original/source metadata denies fresh use;
no missing row proves that work never happened or an allowance is unused.

The approved maintenance implementation exposes fixed expiry-verifying database
functions owned by the migrator. Runtime receives EXECUTE permission, without
DELETE rights on the retained payload tables. Each call removes at most 64 known,
expired objects and records immutable removal evidence in the same transaction.
Unknown original bounds remain quarantined; they are never assigned a new clock.
Private artifact files require the explicit operator-selected volume, generated
UUID names and observed unlink plus directory synchronization before metadata or
physical reservations are released. File failure preserves the reservation.

Owners can inspect status, bounded metadata-only preview pages and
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

Cleanup reports distinguish present content, failed local cleanup and observed
logical removal. A missing raw row alone proves nothing: deletion reports require
an immutable removal marker and verification that raw values/reservations are
absent. Unavailable volume access or a missed 15-minute local cleanup bound is
owner-visible failure. SQL removal and filesystem unlink do not prove physical
erasure from storage media. Backup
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

Migration 0025 pins original history deadlines and persists operator period
decreases into existing proven deadline metadata. Raising a later operator policy
applies to new collections; it cannot revive older content or history. Observation
and performance deadline pins remain separate from authenticated historical JSON.
Live policy decreases can only shorten access and cleanup. It removes only the approved raw journals, retaining source identities,
spent attempts, result hashes, dispatch claims, generations and stopping evidence.
Expired pending stop messages are reduced to typed identifiers and a body hash;
the pending/uncertain state and reservations remain unchanged. Expired finite
signals can receive `expired_content` disposition and release their pending event
queue slot exactly once, without invoking a handler. No cleanup establishes that
an external effect did not occur or that a worker has stopped.

Legacy cancellation text without a provable original lifetime moves to private
quarantine. Its control record retains only `legacy_cancelled`; the task revision
advances while cancellation state, timestamps and stopping evidence remain intact.
The quarantine has no fabricated clock and stays excluded from control-only backups.
