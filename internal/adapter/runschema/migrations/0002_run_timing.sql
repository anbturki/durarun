ALTER TABLE workflows.workflow_run
    ADD COLUMN run_after timestamp with time zone,
    ADD COLUMN failed_passes integer DEFAULT 0 NOT NULL;
