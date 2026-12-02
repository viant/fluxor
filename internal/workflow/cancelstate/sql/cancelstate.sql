SELECT c.* FROM  (SELECT r.status, r.state_version, COALESCE(e.event_kind,'') AS event_kind,
       d.dispatch_id, COALESCE(d.dispatch_kind,'') AS dispatch_kind
FROM workflow_run r
LEFT JOIN workflow_event e ON e.scope_id=r.scope_id AND e.run_id=r.run_id AND e.sequence_no=r.state_version
LEFT JOIN workflow_dispatch d ON d.scope_id=r.scope_id AND d.run_id=r.run_id AND d.status='reconcile'
WHERE r.scope_id=:ScopeID AND r.run_id=:RunID
ORDER BY d.dispatch_id
)  c