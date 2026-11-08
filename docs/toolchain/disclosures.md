# Original-authority disclosure

Ticket [12](../../.scratch/framework-implementation/issues/12-original-authority-disclosure.md)
adds exact original content registration, revocable minimal-control retention
consent, and online original-authority request/read/claim operations. Original
bytes and private provenance are kept in the payload schema; control contains
bounded identities, hashes, consent revisions and dispatch/claim evidence.

`OriginStore.register_original` is an installed owner ingestion interface, not a
peer route. Its separate `allow_minimal_control` consent defaults to false. Only
a current owner with `owner:artifact:manage` can register or revise consent.
`set_consent` requires the expected revision. Restoring consent cannot revive old
decisions. Derived registration preserves every registered source origin and the
earliest source expiry. It does not invent an ordering for application-defined
classification labels or implicitly declassify content.

`DisclosureClient` binds one trusted HTTPS origin and exact authority agent. The
sender requests an action/transfer/source/content/recipient/purpose/context-bound
decision. The recipient reads and claims each original authority online using its
own DPoP credentials. A grant is neither a claim nor task acceptance. Each source
and the sending owner's own policy may require a separate exact approval, even
when their action ID is the same. Claims, consent/policy changes and approval
consumption serialize under the durable control lock. Every origin must agree.
Unknown endpoints, missing content, suspension, denial or unavailable authority
stop affected disclosure.

The authenticated `disclosure-offers` preflight carries bounded control bindings
and decision references. It contains no protected bytes, callback or endpoint.
Configure `peer_agent_profile` (the protected AgentProfile key-file format),
`peer_issuer` from the local trusted issuers, optional `peer_ca_file`, and a finite
`peer_authorities` mapping of authority UUIDs to canonical HTTPS origins. The
recipient client must be registered locally and at each addressed authority with
its own agent relationship and disclosure read/claim scopes. No profile means
preflight remains closed. Local client, assertion-key and proof revocation fence
outgoing calls and admission as well as incoming authentication.

An idempotent receipt confirms online claims; later message/input admission must
bind the `Mycelial-Disclosure-Receipt` header to the exact canonical protected
application content, message transfer ID, sender, recipient, context, purpose and
fixed authority bounds and check all authorities again. For initial work, content
is the fixed `{decisionMetadata, inputDelivery, constraints}` bundle (an absent
constraints field is the empty object); later input hashes its exact delivery.
The request allocation independently pins the complete work intent, and the
transport receipt hashes the complete protocol envelope. Initial inline input
also requires the sender and every original owner's current `allowInlineInput`
exception; omission is false. The receipt itself grants no task, execution, input access or new send.

`DisclosureBroker` remains an explicit protected compatibility interface until
installed worker/session adapters land in ticket 14 and artifact streaming in
26. The installed adapter authenticates an opaque session and reads actual current
context on every guard; absent that adapter the broker is closed. The target is a
fixed installed recipient transport. It establishes all original retention permissions,
reserves storage and retains exact intent before byte dispatch, obtains all online
claims, consumes its own approval with a non-reclaimable action
claim, and guards each bounded inline read. The entire original-authority, membership
and local guard must finish within five seconds before releasing bytes; slow
later authorities cannot make earlier checks stale. Already-sent bytes cannot be recalled.
A failed or uncertain dispatch never retries under the same claim; any permitted
retry needs a new action and fresh decisions/approvals. A receipt does not claim
remote durable processing or task success.

Migration `0009_disclosure` follows `0008_goals`. Stop services, back up private
state, run the explicit operator migration and grants, then restart. Downgrades
cannot discard consent revocation or dispatch evidence. These compatibility
checks do not establish worker isolation, physical artifact-stream qualification,
whole-application readiness or release gates.
