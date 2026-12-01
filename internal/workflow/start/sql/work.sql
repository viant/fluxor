SELECT * FROM (SELECT w.scope_id, w.run_id, w.dispatch_id, w.visit_id, w.action_key,
       w.dispatch_kind, w.request_bytes, w.status
FROM workflow_dispatch w
) work