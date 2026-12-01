SELECT r.* FROM  (SELECT r.run_id, r.definition_uri, r.definition_revision, r.status, r.business_state, r.state_version,
       CAST(r.created_at AS CHAR) AS created, r.policy_ref
FROM workflow_run r
WHERE r.scope_id=:ScopeID AND (:Status='*' OR r.status=:Status)
  AND (:URIHex='*' OR HEX(r.definition_uri)=UPPER(:URIHex))
  AND (r.created_at>:CreatedAfter OR (r.created_at=:CreatedAfter AND r.run_id>:AfterID))
ORDER BY r.created_at, r.run_id
LIMIT :PageSize
)  r