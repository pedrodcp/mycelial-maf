# Ticket 09 independent review

Fixed base: `b736431c14ee9c38cde028bf11252117d9ed44d0` (merged ticket 08).
Final reviewed implementation: `e3f8d38`.

Separate read-only Standards and Spec reviewers applied the two-axis code-review
skill. Neither reviewer edited the checkout. Each axis reviewed its corrections
independently and reports **zero residual actionable findings**.

## Standards

The initial review found that wrapping an external response in a JSON object
could accept malformed standalone JSON such as a valid object followed by an
injected wrapper member. The broker now uses the shared strict standalone
`decode_value`; API `decode_body` retains its object-root requirement. Duplicate,
nonfinite, deeply nested, unsupported canonical and malformed data fail closed
before output-schema validation. A real HTTPS ledger case emits the exact
malformed response and requires unknown outcome/effect without redispatch.

The delta review also checked canonical UTC projection under a non-UTC database
session, body/control metadata binding, detached request data, retained-action
lookup before removed manifests/schema checks and bounded guard cancellation.
No residual standards/security findings or actionable design smells remain.

## Spec

The initial review found synchronous authority/secret checks inside the async
transport timeout could overrun the authority deadline. A real TLS regression
initially took ten seconds under a one-second deadline. The transport now awaits
a Future while at most four guard threads run, without a queue. Timed-out guards
retain their slots until completion; only the HTTP coroutine can write, and its
cancelled socket cannot be resumed by a late callback. Close does not wait on
quarantined guard threads. The regression verifies four timed-out guards, denial
of a fifth without executing it, and no side effects before or after release.
The independent delta reproduction also returns at the 0.05-second expiry.

The final review reports no residual Spec findings. Tests cover late authority
withdrawal, original-start deadline/limits, duplicate and crash uncertainty,
restore and quota faults, default-closed production execution and independent
side-effect observations. The explicit compatibility context is not a production
worker authentication claim: tickets 10/13/14/18 still own approvals, task admission,
worker sessions and recovery. Whole qualification/release gates remain separate.
