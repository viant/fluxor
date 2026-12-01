SELECT leases.* FROM  (SELECT d.scope_id, d.dispatch_id, d.run_id, d.visit_id, d.dispatch_kind, d.claim_version
FROM workflow_dispatch d
WHERE d.scope_id = :ScopeID AND d.dispatch_id = :DispatchID
  AND d.lease_token = :LeaseToken AND d.claim_version = :Version
  AND d.status = 'leased' AND d.lease_until > CURRENT_TIMESTAMP
)  leases