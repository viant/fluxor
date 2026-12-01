SELECT a.* FROM  (SELECT t.task_id, t.run_id, t.visit_id, s.node_id, t.status, t.expected_step_version, t.review_hash,
       CAST(t.opened_at AS CHAR) AS opened, r.policy_ref AS run_policy, s.policy_ref AS step_policy
FROM workflow_task t
JOIN workflow_step_run s ON s.scope_id=t.scope_id AND s.run_id=t.run_id AND s.visit_id=t.visit_id
JOIN workflow_run r ON r.scope_id=t.scope_id AND r.run_id=t.run_id
WHERE t.scope_id=:ScopeID AND t.assignee_kind=:AssigneeKind AND t.assignee_key=:AssigneeKey
  AND ((t.status=:Status AND (:Status<>'pending' OR t.expires_at IS NULL OR t.expires_at>CURRENT_TIMESTAMP))
       OR (:Status='expired' AND t.status='pending' AND t.expires_at<=CURRENT_TIMESTAMP))
  AND (t.opened_at>:OpenedAfter OR (t.opened_at=:OpenedAfter AND t.task_id>:AfterID))
ORDER BY t.opened_at, t.task_id
LIMIT :PageSize
)  a