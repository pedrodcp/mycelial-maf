# Ticket 31: original retention floor slice

Frozen thirteen-file index diff from `877c1aa`, exported as
`/private/tmp/31-v39-index-candidate`. This is not final whole-ticket review.

## Standards

Zero surviving findings. A proposed generic-intent bypass was retracted after
checking the actual parsers: generic deletion intents reject retention-policy
entities, and a registered-content generic intent cannot become a floor terminal
because its inherited entities fail the commit record validator. No code was
changed to address that false finding. The independent reviewer performed no VM
or behavioral runs.

## Spec

Zero actionable findings. Review confirmed complete first-floor intent before
covered mutation, terminal before acknowledgement, all-period stable binding,
authority/owner and separate operator credentials, exact revision cutoff, no
extension after increase, and a SQL guard bound to a specific operation and actual
transaction. A local outage gap cannot later become fictional pre-mutation intent.
Other retention families remain expressly uncovered; no completeness is claimed.

## Validation

The installed missing-capability baseline fails at the new operator SDK call
(12.69s); the old installed image has no `reconfigure_retention` export. The first
implementation tracer passes (one case, 19.46s): captured original, independent
operator floor, same-operation retry, retained clock/hash and deadline after a
policy increase, and no extra floor for that increase.

The frozen candidate passes Ruff, formatting and strict mypy (327 files) and
native frozen catalogue compatibility (one case, 1.93s). Exact logs/XML are under
`evidence/31/`. The required outage/cleanup interaction is the next tracer; the
running service still compares period values exactly, so cleanup after an operator
decrease remains an identified pending behavior check/fix. No full ticket or
reference-host/workload/sandbox/release qualification is claimed.
