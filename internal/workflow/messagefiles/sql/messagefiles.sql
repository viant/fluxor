SELECT a.* FROM  (SELECT b.binding_id, b.value_id, v.value_kind, v.target_ref, v.target_revision, v.target_hash
FROM workflow_value_binding b
JOIN workflow_value v ON v.scope_id=b.scope_id AND v.run_id=b.run_id AND v.value_id=b.value_id
WHERE b.scope_id=:ScopeID AND b.run_id=:RunID AND b.port_name=:Port
  AND ((:NodeHex='' AND b.port_kind='input' AND b.visit_id IS NULL)
       OR (b.port_kind='output' AND b.visit_id=(
            SELECT s.visit_id FROM workflow_step_run s
            WHERE s.scope_id=b.scope_id AND s.run_id=b.run_id AND LOWER(HEX(s.node_id))=:NodeHex AND s.status='completed'
            ORDER BY s.visit_no DESC LIMIT 1)))
ORDER BY b.ordinal_no, b.binding_id
)  a