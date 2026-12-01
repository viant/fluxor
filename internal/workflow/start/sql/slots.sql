SELECT * FROM (SELECT b.scope_id, b.run_id, b.binding_id, b.port_kind, b.port_name, b.ordinal_no, b.value_id
FROM workflow_value_binding b
) slots