SELECT a.* FROM  (SELECT s.visit_id, v.value_id, v.owner_subject, v.policy_ref, s.policy_ref AS producer_policy, v.payload_bytes
FROM workflow_step_run s
JOIN workflow_value_binding b ON b.scope_id=s.scope_id AND b.run_id=s.run_id AND b.visit_id=s.visit_id
JOIN workflow_value v ON v.scope_id=b.scope_id AND v.run_id=b.run_id AND v.value_id=b.value_id AND v.producer_visit=s.visit_id
WHERE s.scope_id=:ScopeID AND s.run_id=:RunID AND s.node_id=:NodeID AND s.status='completed'
  AND b.port_kind='output' AND b.port_name=:Port AND b.ordinal_no=0 AND v.value_kind='json'
  AND s.visit_id=(
    SELECT p.visit_id FROM workflow_step_run p
    WHERE p.scope_id=s.scope_id AND p.run_id=s.run_id AND p.node_id=s.node_id AND p.status='completed'
      AND (:VisitHex='' OR LOWER(HEX(p.visit_id))=:VisitHex)
    ORDER BY p.visit_no DESC LIMIT 1)
)  a