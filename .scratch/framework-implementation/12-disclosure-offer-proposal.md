# Disclosure offer handoff — implementation question

The v1 contracts define original-authority request/read/claim operations, but no
sender-to-recipient operation that tells a recipient which decisions to claim
before protected bytes are sent. The protected compatibility broker now has a
concrete `DisclosureOffer` containing only bound control metadata and references.
A production handoff is needed for tickets 12–13.

## Recommended: authenticated preflight operation

Add `POST /v1/agents/{agentId}/disclosure-offers`, using the existing
`peer:disclosure:request` scope and authenticated registered agent role. The
bounded offer carries:

- action/transfer and sender/recipient identities;
- exact context, purpose, content digest and fixed deletion/completion bounds;
- all original content authority references;
- each original authority's disclosure ID and exact request digest.

No content bytes, callback, executable code, credentials or peer-selected URLs
appear in the offer. The recipient resolves only trusted authority endpoints,
claims every exact decision online with its own credentials, then persists a
bounded receipt bound to sender, recipient, action, transfer and content digest.
A changed offer under the same identity conflicts; a lost reply returns the same
receipt. The receipt neither accepts work nor grants execution or data sharing by
itself. Required authority is checked again before actual handoff/admission.

Actual peer message/input delivery refers to that receipt through a bounded
transport header. This leaves `ProtocolMessage`, `WorkRequest` and application
input schemas unchanged. Sender dispatch remains protected by the durable
single-use local action claim; retransmission never infers a fresh permit from
an old offer/claim. Receiver task/input admission independently checks exact
contract, current rules, allocation, deadlines, pending capacity and content.
The versioned API/contract docs and meaningful security tests would be updated.

## Alternative: registered peer control events

Use the existing event transport with a fixed registered disclosure-offer event
schema. The recipient's trusted event handler performs the same online claims;
the sender waits for the original authorities' retained claim state. This avoids
a new HTTP operation but adds asynchronous coordination and peer-event handling.
Neither an event nor a portable record can grant authority. The same durable
single-dispatch and admission checks still apply.

Status: user approved the authenticated preflight endpoint on 2026-11-07.
The preflight endpoint is implemented in ticket 12; actual receipt-bound
message/input admission follows in ticket 13. Neither grants execution authority.
