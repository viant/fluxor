SELECT b.* FROM  (SELECT b.binding_id, b.visit_id, b.port_kind, b.port_name, b.ordinal_no, v.value_id, v.value_kind, v.visibility,
       v.owner_subject, v.policy_ref, v.target_ref, v.target_revision, v.target_hash,
       producer.policy_ref AS producer_policy, recipient.policy_ref AS binding_policy
FROM workflow_value_binding b
JOIN workflow_value v ON v.scope_id=b.scope_id AND v.run_id=b.run_id AND v.value_id=b.value_id
LEFT JOIN workflow_step_run producer ON producer.scope_id=v.scope_id AND producer.run_id=v.run_id
                                   AND producer.visit_id=v.producer_visit
LEFT JOIN workflow_step_run recipient ON recipient.scope_id=b.scope_id AND recipient.run_id=b.run_id
                                     AND recipient.visit_id=b.visit_id
WHERE b.scope_id=:ScopeID AND b.run_id=:RunID AND v.value_kind IN ('attachment','document','link')
  AND (:VisitHex='' OR HEX(b.visit_id)=UPPER(:VisitHex))
  AND (HEX(v.visibility)=HEX('public') OR (:ReadPrivate=1 AND HEX(v.visibility)=HEX('private')))
  AND v.target_ref IS NOT NULL
ORDER BY b.visit_id, b.port_kind, b.port_name, b.ordinal_no, b.binding_id
)  b