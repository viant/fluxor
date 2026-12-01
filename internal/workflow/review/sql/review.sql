SELECT a.* FROM  (SELECT t.run_id, t.visit_id, CASE WHEN t.status='pending' AND t.expires_at<=CURRENT_TIMESTAMP THEN 'expired' ELSE t.status END AS task_status, t.assignee_kind, t.assignee_key, t.review_hash,
       t.expected_step_version, s.status AS step_status, s.step_version, s.node_id, s.policy_ref AS step_policy,
       r.status AS run_status, r.policy_ref AS run_policy, r.state_version, r.business_state,
       r.definition_provider, r.definition_uri, r.definition_revision, r.definition_snapshot_ref, r.definition_hash, r.checkpoint_bytes, r.started_by,
       COALESCE(HEX(d.request_hash),'') AS receipt_hash, COALESCE(HEX(d.actor_subject),'') AS receipt_actor
FROM workflow_task t
JOIN workflow_step_run s ON s.scope_id=t.scope_id AND s.run_id=t.run_id AND s.visit_id=t.visit_id
JOIN workflow_run r ON r.scope_id=t.scope_id AND r.run_id=t.run_id
LEFT JOIN workflow_decision d ON d.scope_id=t.scope_id AND d.task_id=t.task_id
WHERE t.scope_id=:ScopeID AND t.task_id=:TaskID
)  a