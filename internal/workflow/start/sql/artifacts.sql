SELECT * FROM (SELECT v.scope_id, v.run_id, v.value_id, v.value_kind, v.visibility,
       v.owner_subject, v.policy_ref, v.target_ref, v.target_revision, v.target_hash, v.created_at
FROM workflow_value v
) artifacts