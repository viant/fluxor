SELECT scopes.* FROM  (SELECT s.* FROM workflow_scope s WHERE s.scope_id = :ScopeID
)  scopes