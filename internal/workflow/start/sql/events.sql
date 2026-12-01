SELECT * FROM (SELECT e.scope_id, e.run_id, e.sequence_no, e.event_kind, e.actor_subject,
       e.policy_ref, e.event_bytes, e.recorded_at
FROM workflow_event e
) events