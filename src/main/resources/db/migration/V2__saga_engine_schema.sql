-- Saga / choreography orchestration engine schema.
-- These tables are the source of truth for lineage, audit, approvals and
-- reliability metrics for the agentic SDLC orchestration engine. There is
-- deliberately no "orchestrator_decisions" table: sequencing is derived
-- entirely from Kafka topic wiring, not from rows in this schema.

CREATE TABLE saga_instances (
    saga_id         UUID PRIMARY KEY,
    feature_name    VARCHAR(255) NOT NULL,
    requirement_text TEXT        NOT NULL,
    status          VARCHAR(32)  NOT NULL DEFAULT 'STARTED',
    current_stage   VARCHAR(64),
    safe_stop       BOOLEAN      NOT NULL DEFAULT FALSE,
    context         TEXT         NOT NULL DEFAULT '{}',
    created_at      TIMESTAMP    NOT NULL DEFAULT now(),
    updated_at      TIMESTAMP    NOT NULL DEFAULT now()
);

CREATE TABLE stage_executions (
    id              BIGSERIAL PRIMARY KEY,
    saga_id         UUID         NOT NULL REFERENCES saga_instances (saga_id),
    stage_name      VARCHAR(64)  NOT NULL,
    status          VARCHAR(32)  NOT NULL DEFAULT 'PENDING',
    attempt_count   INT          NOT NULL DEFAULT 0,
    last_error      TEXT,
    started_at      TIMESTAMP,
    completed_at    TIMESTAMP,
    CONSTRAINT uq_stage_executions_saga_stage UNIQUE (saga_id, stage_name)
);

CREATE INDEX idx_stage_executions_saga_id ON stage_executions (saga_id);

CREATE TABLE approval_checkpoints (
    id              BIGSERIAL PRIMARY KEY,
    saga_id         UUID         NOT NULL REFERENCES saga_instances (saga_id),
    stage_name      VARCHAR(64)  NOT NULL,
    status          VARCHAR(32)  NOT NULL DEFAULT 'PENDING',
    requested_at    TIMESTAMP    NOT NULL DEFAULT now(),
    decided_at      TIMESTAMP,
    decided_by      VARCHAR(255),
    notes           TEXT
);

CREATE INDEX idx_approval_checkpoints_saga_id ON approval_checkpoints (saga_id);

CREATE TABLE audit_log (
    id              BIGSERIAL PRIMARY KEY,
    saga_id         UUID         NOT NULL,
    stage_name      VARCHAR(64)  NOT NULL,
    event_type      VARCHAR(64)  NOT NULL,
    topic           VARCHAR(128) NOT NULL,
    outcome         VARCHAR(32)  NOT NULL,
    payload         TEXT,
    headers         TEXT,
    occurred_at     TIMESTAMP    NOT NULL DEFAULT now()
);

CREATE INDEX idx_audit_log_saga_id ON audit_log (saga_id);
CREATE INDEX idx_audit_log_occurred_at ON audit_log (occurred_at);
CREATE INDEX idx_audit_log_event_type ON audit_log (event_type);
