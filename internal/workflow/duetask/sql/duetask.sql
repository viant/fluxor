SELECT work.* FROM  (SELECT t.scope_id, t.task_id, t.expected_step_version
FROM workflow_task t
JOIN workflow_step_run s ON s.scope_id=t.scope_id AND s.run_id=t.run_id AND s.visit_id=t.visit_id
JOIN workflow_run r ON r.scope_id=t.scope_id AND r.run_id=t.run_id
WHERE t.status='pending' AND t.expires_at<=CURRENT_TIMESTAMP
  AND s.status='waiting' AND s.step_version=t.expected_step_version AND r.status='waiting'
ORDER BY t.expires_at,t.scope_id,t.task_id
LIMIT 1
)  work