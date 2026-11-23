# Issue tracker: Local Markdown

Issues and specs live under `.scratch/<feature-slug>/`.
- Spec: `spec.md`.
- Tickets: `issues/<NN>-<slug>.md`, numbered from 01, one per ticket.
- State: a `Status:` line using the values in `triage-labels.md`. It is the
  only place state lives; the map's Status column mirrors it.
- Merged work: a `PR:` line under `Status:` linking each merged pull request.
- Conversation history: append under `## Comments`.

“Publish to the issue tracker” means create the appropriate local file.
“Fetch the relevant ticket” means read the referenced local file.

For wayfinding, use `.scratch/<effort>/map.md` and numbered child tickets.
Each child records `Type: research/prototype/grilling/task` and its status.
Record dependencies as `Blocked by: NN, NN`.
Claim an open, unblocked ticket by setting `in-progress`; resolve it with an
`## Answer`, its `PR:` line and `done`, in the ticket and the map row.
`tools/check_tracker.py` (part of `tools/check.py`) enforces these rules.
