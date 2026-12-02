SELECT e.* FROM  (SELECT CAST(CURRENT_TIMESTAMP AS CHAR) AS database_time, a.status AS attempt_status, a.agent_run_id, a.turn_id, a.error_code, d.run_id, d.visit_id, d.status, d.receipt_ref, d.request_bytes, d.lease_token, d.claim_version,
       CASE WHEN d.lease_until > CURRENT_TIMESTAMP THEN 1 ELSE 0 END AS unexpired,
       w.issuer_id, w.tenant_id, w.account_id, w.workspace_id, r.business_state, r.started_by,
       r.policy_ref AS run_policy, r.status AS run_status, s.status AS step_status, s.node_id, s.step_version,
       r.state_version, r.definition_hash, r.checkpoint_bytes, s.owner_subject, s.policy_ref
FROM workflow_dispatch d
JOIN workflow_scope w ON w.scope_id=d.scope_id
JOIN workflow_step_run s ON s.scope_id=d.scope_id AND s.run_id=d.run_id AND s.visit_id=d.visit_id
JOIN workflow_run r ON r.scope_id=d.scope_id AND r.run_id=d.run_id
LEFT JOIN workflow_attempt a ON a.scope_id=d.scope_id AND a.run_id=d.run_id AND a.visit_id=d.visit_id AND a.attempt_no=d.attempt_no
WHERE d.scope_id=:ScopeID AND d.dispatch_id=:DispatchID
)  e