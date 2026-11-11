-- Inputs retain their first actual local receipt. Legacy deferred inputs use the
-- authenticated request receipt conservatively; no clock starts at migration.
ALTER TABLE control.work_tasks ADD COLUMN input_collected_at timestamptz;
UPDATE control.work_tasks t SET input_collected_at=r.received_at
FROM control.work_requests r
WHERE r.requester_id=t.requester_id AND r.request_id=t.request_id AND t.input_received;

CREATE TABLE control.worker_result_retention (
    task_id uuid PRIMARY KEY REFERENCES control.work_tasks(task_id),
    created_at timestamptz NOT NULL,
    delete_by timestamptz NOT NULL,
    source_ids uuid[] NOT NULL DEFAULT '{}',
    CHECK(delete_by>created_at)
);
-- Legacy results need an authenticated completion timestamp and exact retained
-- result identity/digest. Everything else remains inaccessible and quarantined.
INSERT INTO control.worker_result_retention(task_id,created_at,delete_by,source_ids)
SELECT r.task_id,
       (t.record->'executionObservation'->>'observedAt')::timestamptz,
       LEAST(j.delete_by,
             (t.record->'executionObservation'->>'observedAt')::timestamptz
             +interval '7 days'), '{}'::uuid[]
FROM payload.worker_results r
JOIN control.work_tasks t USING(task_id)
JOIN control.worker_jobs j USING(task_id)
WHERE t.record->'executionObservation'->>'state'='completed'
  AND t.record->'resultRef'->>'artifactId'=j.result_id::text
  AND t.record->'resultRef'->>'sha256'=encode(sha256(r.content),'hex')
  AND (t.record->'executionObservation'->>'observedAt')::timestamptz<j.delete_by
  AND NOT EXISTS(SELECT 1 FROM control.broker_actions a WHERE a.job_id=j.job_id);
-- Record remaining payload.worker_results rows in the shared quarantine journal
-- under kind='worker_results', record_key=task_id::text, reason='retention_unknown'.
-- Runtime needs SELECT,INSERT on control.worker_result_retention.

ALTER TABLE control.worker_checkpoints ADD COLUMN source_ids uuid[] NOT NULL DEFAULT '{}';
-- Quarantine legacy checkpoints whose jobs contain unbound broker actions.
-- Preserve control checkpoint identities/consumption flags even if bytes expire.
