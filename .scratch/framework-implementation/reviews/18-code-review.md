# Ticket 18 independent code review

Base: `cc4e6abc085afd963138b8bc6e1a48d0d0d6572f` (integrated ticket 17).
Command: `git diff cc4e6abc085afd963138b8bc6e1a48d0d0d6572f...HEAD`.
Initial implementation: `17b44b3`; correction and re-review: `f6355bb`.
The invoked implement/code-review skills required fresh independent agents for
the Standards and Spec axes. Reviews were static; execution evidence is separate.

## Standards

Original concern is addressed: `RetrySelection.validate_replacement` checks
provider/reference binding, both body digests, and independent repeat-safe
declarations whenever provider or reference changes. Tests cover conditional
transfer rejection and permitted repeat-safe transfer.

Correction to the original finding: `ContractRef` is provider-qualified, so the
stated identical-reference cross-provider scenario was not established as
exploitable through the existing publication boundary. The new checks provide
explicit defense at retry selection.

No further actionable standards or security findings in `17b44b3..f6355bb`.

## Spec

Original finding addressed in `f6355bb`. `RetrySelection.validate_replacement`
now binds each reference to its provider and validated body, compares provider
changes independently, and requires both contracts to declare `repeat_safe` for
replacement. The direct tests cover identical-reference misuse, conditional
cross-provider rejection, and valid repeat-safe replacement.

Correction to the earlier assessment: contract references already include
provider identity, so identical references across legitimate providers were not
a valid ordinary case. The fix makes that binding explicit at this boundary and
rejects malformed selections.

No additional actionable Spec findings identified. Checkpoint continuation
preserves the original completion bound, validates state outside the transaction
locks, and rechecks integrity and authority before committing the replacement job.

Final: Standards 0 remaining findings; Spec 0 remaining findings.
The later result-commit-loss test strengthens evidence without changing runtime code.

Test-only follow-up `fbebd3f` was independently reviewed on the Standards axis: no actionable standards/security issues. It verifies result-commit rollback after a real worker exit, cleans its injected trigger in `finally`, and pins the launcher test fixture to mode `0600`. Runtime is unchanged from `f6355bb`.

Both axes also reviewed test-only `64c20a0`: no actionable findings. The bounded 45-second poll stays within the configured 60-second acceptance window, preserves strict acceptance/accounting/deadline assertions, and allows legitimate input expiry on the original task. Runtime remains `f6355bb`.
