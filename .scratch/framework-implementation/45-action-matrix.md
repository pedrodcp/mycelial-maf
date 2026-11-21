# Ticket 45 action capture

[Ticket 45](issues/45-recovery-action-capture.md) starts at `5b6e2b7`.
[PR #33](https://github.com/pedrodcp/mycelial-maf/pull/33) merges its ticket 31
prerequisite at `b76db03`.

| ID | Owning transition and dependent boundary | Installed check |
| --- | --- | --- |
| A1 | Owner approval proposal, grant, revoke and lazy expiry retain one event per original revision. Read, grant and consumption require the exact terminal. | Interrupt first reservation and grant publication at the owner approval boundary. Check exact retry and denial while pending. Revoke or expire during custody outage and read the retained prefix after source loss. |
| A2 | Broker proposal binds the original job, policy, operation and request before source SQL. Claim and HTTPS require proposal proof. | Interrupt proposal publication. Check zero HTTPS effects while proof stays pending, then one effect from the same action. |
| A3 | Ticket 31 owns initial policy and approved claims, atomic approval consumption, and claimed transport observation. Keep all exact claim guards. | Repeat the captured broker claim and observation cases with their original profile. Inspect the destination effect and signed receipts. |
| A4 | Unclaimed local refusal and legacy transport outcomes retain exact receipt identity, clock and claim state. The legacy claim stays spent. | Deny the unclaimed operation, then reconcile a pre-enrollment receipt through the installed broker without repeating its effect. |
| A5 | The installed authoritative adapter records a known effect using the original adapter, parameters and spent claim. The ledger and owner task view require publication. | Interrupt after reconciliation SQL. Check continuation stays pending, then restart and publish the same receipt. Check the destination effect count. |
| A6 | Original-authority decisions retain proposal, advance, restriction and recipient claim. A claimed approval is consumed in the same transaction. | Use the installed peer SDK and owner approval API. Check exact retry and local expiry. Withdraw policy or original consent with private proof pending. Confirm the local restriction and the absence of a claim. |
| A7 | Sender preparation, claim and transport observation bind the exact authority decisions, policy, recipient and original limits. Transport requires terminal proof. | Interrupt claim publication before the target callback. Confirm zero bytes and no replay after source restart. Verify proof at entry to a separate eligible callback. |
| A8 | Requester and approval-required configuration consumption retain the exact enclosing claim and atomic grant observation. The existing provider combined capsule stays in force. | Verify the requester and configuration claim boundaries and the retained provider compatibility path. An uncertain spent claim cannot issue another dispatch. |

Enable `recovery_action_journal_profile` for the new action lifecycle. Existing
first-claim and provider acceptance profiles keep their established scope
requirements. Optional accounting capture publishes the original quota before
the action terminal. Mandatory restriction commits a bounded gap if custody or
relay space fails. A gap withholds fresh authority.

Capsules retain closed identifiers, revisions, deadlines, state codes and
binding hashes. They exclude private request bodies, payload bytes, credentials
and adapter evidence references. A transport result never proves an applied
business effect. Only the installed authoritative reconciliation seam can record
one. The change leaves restore quarantined and leaves scope qualification to
ticket 49 and enablement to ticket 50.
