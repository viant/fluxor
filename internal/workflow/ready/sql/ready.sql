SELECT work.* FROM  (SELECT q.scope_id, q.dispatch_id, q.run_id, q.visit_id, q.status, q.dispatch_kind,
       q.claim_version, CAST(CURRENT_TIMESTAMP AS CHAR) AS database_time
FROM (
    SELECT d.scope_id, d.dispatch_id, d.run_id, d.visit_id, d.status,
           d.dispatch_kind, d.claim_version, d.available_at AS due_at
    FROM workflow_dispatch d WHERE d.status='ready' AND d.available_at <= CURRENT_TIMESTAMP
    UNION ALL
    SELECT d.scope_id, d.dispatch_id, d.run_id, d.visit_id, d.status,
           d.dispatch_kind, d.claim_version, d.lease_until AS due_at
    FROM workflow_dispatch d WHERE d.status='leased' AND d.lease_until <= CURRENT_TIMESTAMP
) q
ORDER BY q.due_at, q.scope_id, q.dispatch_id
LIMIT 1
)  work