SELECT a.* FROM  (SELECT b.binding_id, b.value_id
FROM workflow_value_binding b
WHERE b.scope_id=:ScopeID AND b.run_id=:RunID AND b.port_name=:Port
  AND ((:NodeHex='' AND b.port_kind='input' AND b.visit_id IS NULL)
       OR (b.port_kind='output' AND b.visit_id=(
            SELECT s.visit_id FROM workflow_step_run s
            WHERE s.scope_id=b.scope_id AND s.run_id=b.run_id AND s.node_id=UNHEX(:NodeHex) AND s.status='completed'
            ORDER BY s.visit_no DESC LIMIT 1)))
ORDER BY b.ordinal_no, b.binding_id
)  a