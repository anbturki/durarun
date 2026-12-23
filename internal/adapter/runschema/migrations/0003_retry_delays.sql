ALTER TABLE workflows.workflow_definition
    ADD COLUMN initial_delay_ms bigint DEFAULT 0 NOT NULL,
    ADD COLUMN max_delay_ms bigint DEFAULT 0 NOT NULL;
