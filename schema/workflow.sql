-- Fluxor workflow runtime, schema v1. Fresh install on SQLite or MySQL 8.
-- SQLite: enable foreign_keys on every connection. MySQL: use InnoDB.
-- Bind opaque identifiers as bytes, timestamps as UTC. Studio stores definitions
-- and their immutable revisions. Core message, file and agent IDs are external.
-- Fluxor validates domain values and state transitions inside the command transaction.

-- One canonical scope for each authority, tenant, account and executing workspace.
-- The unique key also supports enumerating just the workspaces in an authorized account.
CREATE TABLE workflow_scope (
    scope_id BINARY(32) NOT NULL,
    issuer_id VARBINARY(255) NOT NULL, tenant_id VARBINARY(255) NOT NULL,
    account_id VARBINARY(255) NOT NULL, workspace_id VARBINARY(255) NOT NULL,
    PRIMARY KEY (scope_id), UNIQUE (issuer_id, tenant_id, account_id, workspace_id)
);

CREATE TABLE workflow_run (
    scope_id BINARY(32) NOT NULL, run_id VARBINARY(64) NOT NULL,
    started_by VARBINARY(255) NOT NULL,
    start_key VARBINARY(512) NOT NULL, start_hash BINARY(32) NOT NULL,
    definition_provider VARBINARY(255) NOT NULL, definition_uri TEXT NOT NULL,
    definition_key BINARY(32) NOT NULL, definition_revision VARBINARY(255) NOT NULL,
    definition_hash BINARY(32) NOT NULL, definition_snapshot_ref TEXT NOT NULL,
    status VARCHAR(20) NOT NULL, business_state VARBINARY(128),
    state_version BIGINT NOT NULL,
    checkpoint_bytes LONGBLOB, policy_ref TEXT NOT NULL,
    created_at DATETIME NOT NULL, updated_at DATETIME NOT NULL, ended_at DATETIME,
    PRIMARY KEY (scope_id, run_id), UNIQUE (scope_id, started_by, start_key),
    FOREIGN KEY (scope_id) REFERENCES workflow_scope(scope_id)
);
CREATE INDEX wf_run_created ON workflow_run(scope_id, created_at, run_id);
CREATE INDEX wf_run_state ON workflow_run(scope_id, status, created_at, run_id);
CREATE INDEX wf_run_definition ON workflow_run(scope_id, definition_key, created_at, run_id);
CREATE INDEX wf_run_initiator ON workflow_run(scope_id, started_by, created_at, run_id);

CREATE TABLE workflow_step_run (
    scope_id BINARY(32) NOT NULL, run_id VARBINARY(64) NOT NULL,
    visit_id VARBINARY(64) NOT NULL, node_id VARBINARY(255) NOT NULL,
    visit_no BIGINT NOT NULL,
    status VARCHAR(20) NOT NULL, step_version BIGINT NOT NULL,
    owner_subject VARBINARY(255) NOT NULL, policy_ref TEXT NOT NULL,
    executor_agent_uri TEXT, executor_agent_revision VARBINARY(255),
    playbook_uri TEXT, playbook_revision VARBINARY(255), playbook_hash BINARY(32),
    created_at DATETIME NOT NULL, ended_at DATETIME,
    PRIMARY KEY (scope_id, run_id, visit_id), UNIQUE (scope_id, run_id, node_id, visit_no),
    FOREIGN KEY (scope_id, run_id) REFERENCES workflow_run(scope_id, run_id)
);
CREATE INDEX wf_step_timeline ON workflow_step_run(scope_id, run_id, created_at, visit_id);

CREATE TABLE workflow_attempt (
    scope_id BINARY(32) NOT NULL, run_id VARBINARY(64) NOT NULL,
    visit_id VARBINARY(64) NOT NULL, attempt_no BIGINT NOT NULL,
    status VARCHAR(20) NOT NULL, agent_run_id VARBINARY(255), turn_id VARBINARY(255),
    started_at DATETIME NOT NULL, finished_at DATETIME, error_code VARBINARY(128),
    PRIMARY KEY (scope_id, run_id, visit_id, attempt_no),
    FOREIGN KEY (scope_id, run_id, visit_id) REFERENCES workflow_step_run(scope_id, run_id, visit_id)
);

CREATE TABLE workflow_task (
    scope_id BINARY(32) NOT NULL, run_id VARBINARY(64) NOT NULL, visit_id VARBINARY(64) NOT NULL,
    task_id VARBINARY(64) NOT NULL, assignee_kind VARCHAR(8) NOT NULL,
    assignee_key VARBINARY(255) NOT NULL, status VARCHAR(20) NOT NULL,
    review_hash BINARY(32) NOT NULL, expected_step_version BIGINT NOT NULL,
    opened_at DATETIME NOT NULL, expires_at DATETIME,
    PRIMARY KEY (scope_id, task_id), UNIQUE (scope_id, run_id, visit_id),
    FOREIGN KEY (scope_id, run_id, visit_id) REFERENCES workflow_step_run(scope_id, run_id, visit_id)
);
CREATE INDEX wf_task_inbox ON workflow_task
    (scope_id, assignee_kind, assignee_key, status, opened_at, task_id);
CREATE INDEX wf_task_expiry ON workflow_task(status, expires_at, scope_id, task_id);

CREATE TABLE workflow_decision (
    scope_id BINARY(32) NOT NULL, task_id VARBINARY(64) NOT NULL,
    request_key VARBINARY(512) NOT NULL, request_hash BINARY(32) NOT NULL,
    actor_subject VARBINARY(255) NOT NULL, outcome_key VARBINARY(128) NOT NULL,
    reviewed_hash BINARY(32) NOT NULL, reviewed_version BIGINT NOT NULL,
    policy_ref TEXT NOT NULL, response_bytes LONGBLOB, decided_at DATETIME NOT NULL,
    PRIMARY KEY (scope_id, task_id),
    FOREIGN KEY (scope_id, task_id) REFERENCES workflow_task(scope_id, task_id)
);

CREATE TABLE workflow_value (
    scope_id BINARY(32) NOT NULL, run_id VARBINARY(64) NOT NULL,
    value_id VARBINARY(64) NOT NULL, producer_visit VARBINARY(64),
    value_kind VARCHAR(24) NOT NULL, visibility VARCHAR(16) NOT NULL DEFAULT 'private',
    owner_subject VARBINARY(255) NOT NULL,
    policy_ref TEXT NOT NULL, payload_bytes LONGBLOB, target_ref TEXT,
    target_revision VARBINARY(255), target_hash BINARY(32), created_at DATETIME NOT NULL,
    PRIMARY KEY (scope_id, run_id, value_id),
    FOREIGN KEY (scope_id, run_id) REFERENCES workflow_run(scope_id, run_id),
    FOREIGN KEY (scope_id, run_id, producer_visit) REFERENCES workflow_step_run(scope_id, run_id, visit_id)
);
CREATE TABLE workflow_value_binding (
    scope_id BINARY(32) NOT NULL, run_id VARBINARY(64) NOT NULL,
    binding_id VARBINARY(64) NOT NULL, visit_id VARBINARY(64),
    port_kind VARCHAR(16) NOT NULL, port_name VARBINARY(255) NOT NULL,
    ordinal_no BIGINT NOT NULL, value_id VARBINARY(64) NOT NULL,
    PRIMARY KEY (scope_id, run_id, binding_id),
    FOREIGN KEY (scope_id, run_id, visit_id) REFERENCES workflow_step_run(scope_id, run_id, visit_id),
    FOREIGN KEY (scope_id, run_id, value_id) REFERENCES workflow_value(scope_id, run_id, value_id)
);
CREATE INDEX wf_binding_port ON workflow_value_binding(scope_id, run_id, visit_id, port_kind, port_name, ordinal_no);

CREATE TABLE workflow_event (
    scope_id BINARY(32) NOT NULL, run_id VARBINARY(64) NOT NULL,
    sequence_no BIGINT NOT NULL, visit_id VARBINARY(64), event_kind VARCHAR(32) NOT NULL,
    actor_subject VARBINARY(255) NOT NULL, policy_ref TEXT NOT NULL,
    event_bytes LONGBLOB, recorded_at DATETIME NOT NULL,
    PRIMARY KEY (scope_id, run_id, sequence_no),
    FOREIGN KEY (scope_id, run_id) REFERENCES workflow_run(scope_id, run_id),
    FOREIGN KEY (scope_id, run_id, visit_id) REFERENCES workflow_step_run(scope_id, run_id, visit_id)
);

-- Durable work queue and outbox. Write the successor (resume, timer or effect)
-- in the same transaction as its transition. Human waits need only a task row.
-- action_key identifies one occurrence within the visit, including fan-out item
-- or recipient when applicable. Redelivery keeps the original dispatch_id.
CREATE TABLE workflow_dispatch (
    scope_id BINARY(32) NOT NULL, run_id VARBINARY(64) NOT NULL,
    dispatch_id VARBINARY(64) NOT NULL, visit_id VARBINARY(64) NOT NULL,
    -- An internal continuation can exist before the first agent or tool attempt.
    attempt_no BIGINT, action_key VARBINARY(255) NOT NULL,
    dispatch_kind VARCHAR(16) NOT NULL,
    request_bytes LONGBLOB NOT NULL, status VARCHAR(20) NOT NULL,
    available_at DATETIME NOT NULL DEFAULT CURRENT_TIMESTAMP, lease_until DATETIME, lease_token VARCHAR(36), claim_version BIGINT NOT NULL DEFAULT 0,
    receipt_ref TEXT, delivered_at DATETIME,
    PRIMARY KEY (scope_id, dispatch_id),
    UNIQUE (scope_id, run_id, visit_id, action_key),
    FOREIGN KEY (scope_id, run_id, visit_id)
        REFERENCES workflow_step_run(scope_id, run_id, visit_id),
    FOREIGN KEY (scope_id, run_id, visit_id, attempt_no)
        REFERENCES workflow_attempt(scope_id, run_id, visit_id, attempt_no)
);
CREATE INDEX wf_dispatch_ready ON workflow_dispatch(status, available_at, scope_id, dispatch_id);
CREATE INDEX wf_dispatch_expired ON workflow_dispatch(status, lease_until, scope_id, dispatch_id);
