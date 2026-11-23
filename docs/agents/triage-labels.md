# Triage labels

Canonical roles map directly to these Status values:
- needs-triage: maintainer evaluation needed.
- needs-info: more information needed.
- ready-for-agent: fully specified for agent implementation.
- ready-for-human: requires human implementation.
- wontfix: will not be actioned.

Use these exact strings when a skill refers to a triage role.

Two lifecycle values follow triage:
- in-progress: claimed, or merged with acceptance criteria still open.
- done: merged; every criterion is ticked or names the ticket it is
  `Deferred to`. Needs a `PR:` line and an `## Answer`.
