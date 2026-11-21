# Ticket 42 revocation transition matrix

Source baseline is `6e67946`. The [ticket](issues/42-recovery-revocation-capture.md)
and [source inventory](31-source-coverage.md) define the scope.

| Transition | Owning boundary | Fresh-use or acknowledgement boundary |
| --- | --- | --- |
| Operator revokes an exact issuer key, client, proof key or assertion key | Existing `operator.revoke_identity` and independent operator producer | `ControlStore.assert_trust` denies the exact affected public identity. The owner confirms the completed operator intent-before-denial behavior on 2026-11-21. |
| Network changes a membership revision | Existing `NetworkStore.manage` and network producer | Network status, directory use and event sends check publication. Ticket 41 adds mandatory local suspension or removal during custody failure. |
| Agent receives an authenticated membership event | `AuthorityStore.receive_event` and `observe` | Keep the exact receipt and observation in one commit. A stale event can retain a receipt without changing the revision. |
| Agent receives an authenticated equal-revision contradiction | `AuthorityStore.record_conflict` via event receipt or live status | Retain the blocked floor before returning the contradiction. Fresh status at that revision cannot clear it. |
| Agent learns current membership online | `LiveAuthority.verify` and `reconcile` through `observe` | Require publication before a permit uses the transition. A fresh equivalent check can refresh the five-second window. |
| Agent loses live membership authority | `LiveAuthority.unavailable` | Block affected observations without moving the revision or claiming that work stops. |
| Owner activates, replaces or revokes policy or limits | `PolicyStore.change` under the existing command and storage locks | `PolicyStore.current` guards fresh policy and limits use. Approval checks preserve the exact policy epoch and original grant clocks. |

The agent runtime uses an explicitly configured revocation producer profile.
Custody authorizes membership observations and policy activations by family.
The agent runtime producer does not receive the operator identity-revocation grant.
Profiles without these families can continue their existing capture paths.
Once enrolled, a source cannot omit the profile to bypass its publication checks.

Capture retains typed IDs, revisions, state, digests and clocks.
One owning SQL transaction retains the transition and immutable publication relay.
The source publishes after releasing SQL locks.
A known denial holds dependent permits before custody. A weaker observation
cannot clear a held revision, conflict floor, or removal.
An exact event retry keeps the original event binding when the local before-state changes.
An interrupted local hold keeps its floor when its original attempt expires.
Maintenance records a proof gap without claiming a terminal outcome.
Mandatory local denial during custody or storage failure sets a monotonic proof gap.
A gap cannot prove prior intent or authorize a later positive transition.

Verify through the installed membership event receiver, live network status and
owner policy command routes. The receiver compatibility seam takes an authenticated
principal after transport verification and rechecks the registered publisher in SQL.
Use independent custody reads to verify source loss.
Use approval and live permit checks to verify dependent use.
Ticket 45 owns individual approval mutations. Ticket 49 owns baseline linkage
and current reconciliation. Ticket 50 owns restore re-enablement.
