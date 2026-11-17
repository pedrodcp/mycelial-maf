# Ticket31: broker action and approval projection review

Fixed point: `ec2f4cf`. Fresh-context reviewers separately inspected the working
restore_projection/restore_overlay_fixture diff and the new
restore_action_projection and test_restore_actions_postgres files. No reviewer
edited files or ran tests. Bounded component review only.

## Standards

Zero documented-standard violations and zero actionable heuristic smells. The
separate reducer follows the existing replay architecture, uses focused helpers
and preserves unknown metadata explicitly. Source/custody transports and the
existing installed broker-context compatibility seam remain distinct from
restored passive control inspection.

## Spec

Zero actionable findings. Full-prefix claim/observation joins, baseline SQL with
delayed terminals, single-use grant reconstruction, omitted clocks/metadata and
safe receipt handling remain passive. HTTP success retains effect uncertainty;
claims and grants do not become reusable, and no request is resent. Required
whole-ticket coverage and live reconciliation remain unfinished.

## Result

Standards:0 documented/0 actionable heuristic findings. Spec:0 actionable findings.
Source is unchanged after review. The final tracer additionally characterizes a
pending-at-baseline approval granted/consumed later, retaining known binding and
creation metadata while omitting unknown grantor/original expiry. Actual commands,
runtime results, original behavior red, exact image and source-fencing versus
source-volume-loss limits are in `../evidence/31/qualification.json`. No whole-ticket
completeness, fresh restored work, reference-host or release claim is established.
