SELECT runs.* FROM  (SELECT r.*, s.visit_id AS current_visit_id, s.node_id AS current_node_id,
       s.owner_subject AS current_owner, COALESCE(s.policy_ref,'') AS current_policy,
       COALESCE(s.visit_no,0) AS current_visit_no, COALESCE(s.status,'') AS current_status,
       COALESCE(s.step_version,0) AS current_step_version
FROM workflow_run r
LEFT JOIN workflow_step_run s
  ON s.scope_id=r.scope_id AND s.run_id=r.run_id
 AND r.status IN ('running','waiting') AND s.visit_id=(
     SELECT active.visit_id FROM workflow_step_run active
     WHERE active.scope_id=r.scope_id AND active.run_id=r.run_id AND active.status IN ('ready','waiting')
     ORDER BY active.created_at DESC, active.visit_id DESC LIMIT 1)
WHERE r.scope_id = :ScopeID AND r.run_id = :RunID
)  runs