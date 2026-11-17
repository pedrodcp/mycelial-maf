# Ticket31 identity-denial projection review

Fixed point: `7e1a5ae`. Fresh-context read-only Standards and Spec reviewers
inspected the projector, source-revocation/overlay fixtures and installed tracer.
No edits, tests or services by either reviewer.

## Standards

No hard breaches or material actionable smells. Typed capsule dispatch selects
supported transitions, bound parameters carry validated DTOs into SQL, and the
shared emitter owns validation, limits, hashing and insertion for baseline and
appended denial rows. Explicit unknown clock and finite output budgets preserve
security constraints. The small identity tuple does not justify an abstraction.

## Spec

No actionable defect in the bounded change. The exact identity-key union keeps
baseline clocks and materializes capsule-only denials with an explicit null
source timestamp. Projection still grants no source completeness or execution.

The initial review noted that the revocation-specific SQL-before-baseline and
terminal-after-baseline case was not directly exercised. The corrected fixture
exits at the actual terminal SDK call after owning SQL and reports its real
receipt transaction ID. The baseline contains its real denial/original clock;
a normal same-target retry publishes the exact terminal. The updated tracer
requires that ID among three pending-at-baseline intents but absent from the
one still-pending set, and preserves the original denial row without duplication
or clock replacement. Both reviewers clear the corrected oracle; actual Linux
cross-cut validation passes69.99s on the unchanged production image.

A real later revocation also changes an already published root. An actual
deferred PostgreSQL commit failure preserves the older status/coordinator/denials
and exposes its mismatch with newer accepted evidence. Retry publishes a different
root and rejects the old valid cursor. Independent source loss, immutable archive,
unknown obligation and offline reader inspection remain covered.

## Qualification limits

Exact red, first green, different-root and final cross-cut runs are separate
artifacts under identityDenialProjection in qualification.json. Output bounds
are enforced but maximum-size capacity qualification is not claimed. Concurrent
publication, remaining typed replay, complete source capture and live safe
activation remain pending. The full native suite is deferred to final ticket
qualification; the preceding checkpoint's239-pass/604-skip result is historical,
not a claimed rerun of this change. Current behavior uses the actual installed
Linux SDK tracer plus static/contract checks.
