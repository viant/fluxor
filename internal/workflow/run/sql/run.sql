SELECT runs.* FROM  (SELECT r.*
FROM workflow_run r
WHERE r.scope_id = :ScopeID AND r.run_id = :RunID
)  runs