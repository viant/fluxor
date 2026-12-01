SELECT work.* FROM  (SELECT d.scope_id, d.dispatch_id, d.run_id, d.visit_id, d.status,
       d.dispatch_kind, d.claim_version, CAST(CURRENT_TIMESTAMP AS CHAR) AS database_time
FROM workflow_dispatch d
WHERE d.scope_id = :ScopeID AND d.dispatch_id = :DispatchID
)  work