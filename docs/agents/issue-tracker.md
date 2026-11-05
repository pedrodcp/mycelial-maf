# Issue tracker: Local Markdown

Issues and specs live under `.scratch/<feature-slug>/`.
- Spec: `spec.md`.
- Tickets: `issues/<NN>-<slug>.md`, numbered from 01, one per ticket.
- Triage state: a `Status:` line using the roles in `triage-labels.md`.
- Conversation history: append under `## Comments`.

“Publish to the issue tracker” means create the appropriate local file.
“Fetch the relevant ticket” means read the referenced local file.

For wayfinding, use `.scratch/<effort>/map.md` and numbered child tickets.
Each child records `Type: research/prototype/grilling/task` and its status.
Record dependencies as `Blocked by: NN, NN`.
Claim an open, unblocked ticket before working; resolve it with an
`## Answer` and append its finding and link to the map.
