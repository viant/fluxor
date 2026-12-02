SELECT v.* FROM  (SELECT s.node_id, s.owner_subject, s.visit_no, s.step_version, s.status,
       CAST(s.created_at AS CHAR) AS created, COALESCE(CAST(s.ended_at AS CHAR),'') AS ended,
       r.policy_ref AS run_policy, s.policy_ref AS step_policy,
       COALESCE(d.policy_ref,'') AS decision_policy, d.actor_subject AS decision_actor, d.outcome_key, d.response_bytes
FROM workflow_step_run s
JOIN workflow_run r ON r.scope_id=s.scope_id AND r.run_id=s.run_id
LEFT JOIN workflow_task t ON t.scope_id=s.scope_id AND t.run_id=s.run_id AND t.visit_id=s.visit_id
LEFT JOIN workflow_decision d ON d.scope_id=t.scope_id AND d.task_id=t.task_id
WHERE s.scope_id=:ScopeID AND s.run_id=:RunID AND s.visit_id=:VisitID
)  v