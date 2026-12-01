SELECT a.* FROM  (SELECT COALESCE(MAX(s.visit_no),0) AS previous FROM workflow_step_run s WHERE s.scope_id=:ScopeID AND s.run_id=:RunID AND s.node_id=:NodeID
)  a