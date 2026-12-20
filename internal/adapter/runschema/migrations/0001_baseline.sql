-- The workflows schema: pg_dump 18 --schema-only --no-owner --no-privileges --schema=workflows
-- of a database the previous baseline was installed in, its SET, set_config, \restrict and
-- server-assigned column option lines left out. TestTheStoreNamesEveryTableTheBaselineMakes holds
-- its tables equal to the store's.

CREATE TABLE workflows.app (
    namespace_id text CONSTRAINT app_org_id_not_null NOT NULL,
    name text NOT NULL,
    created_at timestamp with time zone NOT NULL,
    updated_at timestamp with time zone NOT NULL
);

CREATE TABLE workflows.approval (
    id text NOT NULL,
    namespace_id text NOT NULL,
    run_id text NOT NULL,
    step_name text DEFAULT ''::text NOT NULL,
    tool text DEFAULT ''::text NOT NULL,
    args jsonb,
    risk text DEFAULT 'medium'::text NOT NULL,
    policy text DEFAULT ''::text NOT NULL,
    summary text DEFAULT ''::text NOT NULL,
    context text DEFAULT ''::text NOT NULL,
    escalates_to text DEFAULT ''::text NOT NULL,
    status text DEFAULT 'pending'::text NOT NULL,
    requested_at timestamp with time zone NOT NULL,
    expires_at timestamp with time zone,
    decided_at timestamp with time zone,
    decided_by text DEFAULT ''::text NOT NULL,
    edited_args jsonb,
    decided_via text DEFAULT 'unrecorded'::text NOT NULL,
    decision text,
    reason text DEFAULT ''::text NOT NULL,
    response jsonb,
    allow jsonb,
    on_timeout text DEFAULT 'escalate'::text NOT NULL,
    raised_by text
);

CREATE TABLE workflows.batch_pending (
    id text NOT NULL,
    workflow_name text NOT NULL,
    scope_key text NOT NULL,
    app text NOT NULL,
    runner text DEFAULT ''::text NOT NULL,
    input jsonb,
    created_at timestamp with time zone NOT NULL,
    namespace_id text DEFAULT 'default'::text CONSTRAINT batch_pending_org_id_not_null NOT NULL
);

CREATE TABLE workflows.control_action (
    id text NOT NULL,
    namespace_id text CONSTRAINT control_action_org_id_not_null NOT NULL,
    action text NOT NULL,
    run_id text DEFAULT ''::text NOT NULL,
    new_run_id text DEFAULT ''::text NOT NULL,
    actor text DEFAULT ''::text NOT NULL,
    detail jsonb,
    created_at timestamp with time zone NOT NULL
);

CREATE TABLE workflows.debounce_pending (
    workflow_name text NOT NULL,
    scope_key text NOT NULL,
    app text NOT NULL,
    runner text DEFAULT ''::text NOT NULL,
    input jsonb,
    fire_at timestamp with time zone NOT NULL,
    namespace_id text DEFAULT 'default'::text CONSTRAINT debounce_pending_org_id_not_null NOT NULL
);

CREATE TABLE workflows.dedupe_entry (
    scope text NOT NULL,
    dedupe_id text NOT NULL,
    expires_at timestamp with time zone NOT NULL
);

CREATE TABLE workflows.namespace (
    id text CONSTRAINT organization_id_not_null NOT NULL,
    slug text DEFAULT ''::text CONSTRAINT organization_slug_not_null NOT NULL,
    created_at timestamp with time zone CONSTRAINT organization_created_at_not_null NOT NULL,
    updated_at timestamp with time zone CONSTRAINT organization_updated_at_not_null NOT NULL,
    suspended_at timestamp with time zone,
    concurrency_limit integer DEFAULT 0 NOT NULL,
    suspend_reason text,
    limits jsonb,
    limits_version bigint DEFAULT 0 NOT NULL
);

CREATE TABLE workflows.run_tag (
    run_id text NOT NULL,
    namespace_id text NOT NULL,
    key text NOT NULL,
    value text NOT NULL
);

CREATE TABLE workflows.runner_endpoint (
    app text NOT NULL,
    runner_id text NOT NULL,
    url text NOT NULL,
    updated_at timestamp with time zone NOT NULL,
    namespace_id text DEFAULT 'default'::text CONSTRAINT runner_endpoint_org_id_not_null NOT NULL,
    runtime text,
    language text,
    sdk_version text,
    sdk_name text,
    framework text,
    region text,
    key_fingerprint text,
    build_id text,
    max_concurrency integer DEFAULT 0 NOT NULL,
    draining_since timestamp with time zone,
    key_id text
);

CREATE TABLE workflows.runner_workflow (
    namespace_id text NOT NULL,
    app text NOT NULL,
    runner_id text NOT NULL,
    workflow_name text NOT NULL
);

CREATE TABLE workflows.usage_counter (
    namespace_id text NOT NULL,
    hour timestamp with time zone NOT NULL,
    meter text NOT NULL,
    count bigint NOT NULL
);

CREATE TABLE workflows.wait_token (
    id text NOT NULL,
    namespace_id text NOT NULL,
    status text NOT NULL,
    secret_hash bytea NOT NULL,
    expires_at timestamp with time zone NOT NULL,
    completed_at timestamp with time zone,
    data jsonb,
    created_at timestamp with time zone NOT NULL,
    run_id text
);

CREATE TABLE workflows.webhook_delivery (
    id text NOT NULL,
    namespace_id text CONSTRAINT webhook_delivery_org_id_not_null NOT NULL,
    app text DEFAULT ''::text NOT NULL,
    endpoint_id text DEFAULT ''::text NOT NULL,
    url text NOT NULL,
    event_kind text NOT NULL,
    source_run_id text DEFAULT ''::text NOT NULL,
    payload jsonb NOT NULL,
    status text NOT NULL,
    attempts integer DEFAULT 0 NOT NULL,
    max_attempts integer NOT NULL,
    next_attempt_at timestamp with time zone,
    lease_owner text DEFAULT ''::text NOT NULL,
    lease_expires_at timestamp with time zone,
    created_at timestamp with time zone NOT NULL,
    updated_at timestamp with time zone NOT NULL,
    event_id text DEFAULT ''::text NOT NULL
);

CREATE TABLE workflows.webhook_delivery_attempt (
    id text NOT NULL,
    delivery_id text NOT NULL,
    namespace_id text CONSTRAINT webhook_delivery_attempt_org_id_not_null NOT NULL,
    attempt integer NOT NULL,
    outcome text NOT NULL,
    status_code integer DEFAULT 0 NOT NULL,
    response_snippet text DEFAULT ''::text NOT NULL,
    error text DEFAULT ''::text NOT NULL,
    duration_ms integer DEFAULT 0 NOT NULL,
    created_at timestamp with time zone NOT NULL,
    request_headers jsonb DEFAULT '{}'::jsonb NOT NULL,
    response_headers jsonb DEFAULT '{}'::jsonb NOT NULL
);

CREATE TABLE workflows.webhook_endpoint (
    id text NOT NULL,
    namespace_id text CONSTRAINT webhook_endpoint_org_id_not_null NOT NULL,
    app text DEFAULT ''::text NOT NULL,
    url text NOT NULL,
    signing_scheme text NOT NULL,
    secret_enc bytea NOT NULL,
    event_kinds jsonb NOT NULL,
    enabled boolean DEFAULT true NOT NULL,
    created_at timestamp with time zone NOT NULL,
    updated_at timestamp with time zone NOT NULL,
    name text,
    deleted_at timestamp with time zone,
    previous_secret_enc bytea,
    previous_secret_expires_at timestamp with time zone,
    disabled_reason text DEFAULT ''::text NOT NULL,
    failing_since timestamp with time zone,
    throttle_delay_ms bigint DEFAULT 0 NOT NULL,
    throttled_until timestamp with time zone,
    throttle_changed_at timestamp with time zone
);

CREATE TABLE workflows.webhook_source (
    id text CONSTRAINT webhook_receiver_id_not_null NOT NULL,
    namespace_id text CONSTRAINT webhook_receiver_org_id_not_null NOT NULL,
    app text DEFAULT ''::text CONSTRAINT webhook_receiver_app_not_null NOT NULL,
    token text CONSTRAINT webhook_receiver_slug_not_null NOT NULL,
    event_name text CONSTRAINT webhook_receiver_event_name_not_null NOT NULL,
    target_app text DEFAULT ''::text CONSTRAINT webhook_receiver_target_app_not_null NOT NULL,
    signing_scheme text CONSTRAINT webhook_receiver_signing_scheme_not_null NOT NULL,
    secret_enc bytea CONSTRAINT webhook_receiver_secret_enc_not_null NOT NULL,
    enabled boolean DEFAULT true CONSTRAINT webhook_receiver_enabled_not_null NOT NULL,
    created_at timestamp with time zone CONSTRAINT webhook_receiver_created_at_not_null NOT NULL,
    updated_at timestamp with time zone CONSTRAINT webhook_receiver_updated_at_not_null NOT NULL,
    name text,
    dedupe_key text DEFAULT ''::text NOT NULL,
    dedupe_period_ms bigint DEFAULT 0 NOT NULL,
    deleted_at timestamp with time zone
);

CREATE TABLE workflows.webhook_source_delivery (
    id text NOT NULL,
    namespace_id text NOT NULL,
    source_id text NOT NULL,
    app text DEFAULT ''::text NOT NULL,
    event_name text DEFAULT ''::text NOT NULL,
    status text NOT NULL,
    failure_reason text DEFAULT ''::text NOT NULL,
    run_id text DEFAULT ''::text NOT NULL,
    request_body bytea NOT NULL,
    request_headers jsonb DEFAULT '{}'::jsonb NOT NULL,
    body_size integer DEFAULT 0 NOT NULL,
    attempts integer DEFAULT 1 NOT NULL,
    created_at timestamp with time zone NOT NULL,
    updated_at timestamp with time zone NOT NULL,
    event_id text DEFAULT ''::text NOT NULL
);

CREATE TABLE workflows.webhook_source_delivery_attempt (
    id text NOT NULL,
    delivery_id text NOT NULL,
    namespace_id text NOT NULL,
    attempt integer NOT NULL,
    trigger_kind text NOT NULL,
    actor text DEFAULT ''::text NOT NULL,
    status text NOT NULL,
    failure_reason text DEFAULT ''::text NOT NULL,
    run_id text DEFAULT ''::text NOT NULL,
    created_at timestamp with time zone NOT NULL,
    event_id text DEFAULT ''::text NOT NULL
);

CREATE TABLE workflows.workflow_definition (
    name text NOT NULL,
    app text NOT NULL,
    max_attempts integer DEFAULT 1 NOT NULL,
    backoff text DEFAULT 'fixed'::text NOT NULL,
    registered_at timestamp with time zone NOT NULL,
    updated_at timestamp with time zone NOT NULL,
    flow_control jsonb,
    has_on_failure boolean DEFAULT false NOT NULL,
    namespace_id text DEFAULT 'default'::text CONSTRAINT workflow_definition_org_id_not_null NOT NULL,
    steps jsonb,
    tools jsonb,
    agents jsonb
);

CREATE TABLE workflows.workflow_event (
    id text NOT NULL,
    name text NOT NULL,
    app text DEFAULT ''::text NOT NULL,
    runner text DEFAULT ''::text NOT NULL,
    source text NOT NULL,
    data jsonb,
    received_at timestamp with time zone NOT NULL,
    woke integer DEFAULT 0 NOT NULL,
    triggered jsonb DEFAULT '[]'::jsonb NOT NULL,
    namespace_id text DEFAULT 'default'::text CONSTRAINT workflow_event_org_id_not_null NOT NULL
);

CREATE TABLE workflows.workflow_run (
    id text NOT NULL,
    workflow_name text NOT NULL,
    app text NOT NULL,
    status text DEFAULT 'queued'::text NOT NULL,
    input jsonb,
    result jsonb,
    error_count integer DEFAULT 0 NOT NULL,
    attempt integer DEFAULT 1 NOT NULL,
    current_step_name text,
    started_at timestamp with time zone NOT NULL,
    ended_at timestamp with time zone,
    duration_ms bigint,
    leased_by text,
    lease_expires_at timestamp with time zone,
    parent_run_id text,
    parent_step text,
    parent_attempt integer,
    depth integer DEFAULT 0 NOT NULL,
    runner text DEFAULT ''::text NOT NULL,
    concurrency_key text DEFAULT ''::text NOT NULL,
    concurrency_limit integer DEFAULT 0 NOT NULL,
    singleton_key text DEFAULT ''::text NOT NULL,
    on_failure boolean DEFAULT false NOT NULL,
    source_run_id text DEFAULT ''::text NOT NULL,
    event_name text DEFAULT ''::text NOT NULL,
    namespace_id text DEFAULT 'default'::text CONSTRAINT workflow_run_org_id_not_null NOT NULL,
    timeline_seq bigint DEFAULT 0 CONSTRAINT workflow_run_timeline_seq_not_null1 NOT NULL,
    trigger_kind text DEFAULT 'event'::text NOT NULL,
    source_event_id text,
    trace_id text,
    root_span_id text,
    link_traceparent text,
    error jsonb,
    executed_by text,
    replay_of text DEFAULT ''::text NOT NULL,
    session text,
    paused_by jsonb,
    fork_spec jsonb,
    awaiting_runner_since timestamp with time zone,
    expires_at timestamp with time zone,
    started_build_id text,
    build_id text,
    paused_from text
)
WITH (fillfactor='85', autovacuum_vacuum_scale_factor='0.05', autovacuum_vacuum_threshold='100', autovacuum_vacuum_insert_scale_factor='0.05', autovacuum_analyze_scale_factor='0.05');

CREATE TABLE workflows.workflow_run_timeline (
    run_id text NOT NULL,
    namespace_id text DEFAULT 'default'::text CONSTRAINT workflow_run_timeline_org_id_not_null NOT NULL,
    seq bigint NOT NULL,
    ts timestamp with time zone NOT NULL,
    kind text NOT NULL,
    payload jsonb NOT NULL,
    dedupe_id text
);

CREATE TABLE workflows.workflow_schedule (
    id text NOT NULL,
    namespace_id text NOT NULL,
    app text NOT NULL,
    workflow_name text NOT NULL,
    external_id text,
    cron_expr text NOT NULL,
    timezone text NOT NULL,
    overlap text NOT NULL,
    missed_fire text NOT NULL,
    catch_up_window_seconds integer NOT NULL,
    input jsonb,
    paused boolean DEFAULT false NOT NULL,
    next_fire_at timestamp with time zone NOT NULL,
    last_fired_at timestamp with time zone,
    created_at timestamp with time zone NOT NULL,
    updated_at timestamp with time zone NOT NULL
);

CREATE TABLE workflows.workflow_step (
    id text NOT NULL,
    run_id text NOT NULL,
    name text NOT NULL,
    step_index integer NOT NULL,
    attempt integer NOT NULL,
    status text NOT NULL,
    output jsonb,
    error jsonb,
    run_after timestamp with time zone,
    event_name text,
    child_run_id text,
    started_at timestamp with time zone,
    ended_at timestamp with time zone,
    duration_ms bigint,
    input jsonb,
    ai jsonb,
    ai_model text,
    ai_tokens_in bigint,
    ai_tokens_out bigint,
    ai_cost double precision,
    ai_latency_ms bigint,
    ai_cache_hit integer,
    event_if text,
    ai_cache_read_tokens bigint,
    ai_cache_write_tokens bigint,
    build_id text,
    kind text
);

CREATE TABLE workflows.workflow_trigger (
    id text NOT NULL,
    workflow_name text NOT NULL,
    app text DEFAULT ''::text NOT NULL,
    kind text NOT NULL,
    event_pattern text DEFAULT ''::text NOT NULL,
    is_wildcard boolean DEFAULT false NOT NULL,
    cel_if text DEFAULT ''::text NOT NULL,
    cron_expr text DEFAULT ''::text NOT NULL,
    next_fire_at timestamp with time zone,
    namespace_id text DEFAULT 'default'::text CONSTRAINT workflow_trigger_org_id_not_null NOT NULL,
    last_fired_at timestamp with time zone
);

ALTER TABLE ONLY workflows.app
    ADD CONSTRAINT app_pkey PRIMARY KEY (namespace_id, name);

ALTER TABLE ONLY workflows.approval
    ADD CONSTRAINT approval_pkey PRIMARY KEY (id);

ALTER TABLE ONLY workflows.batch_pending
    ADD CONSTRAINT batch_pending_pkey PRIMARY KEY (id);

ALTER TABLE ONLY workflows.control_action
    ADD CONSTRAINT control_action_pkey PRIMARY KEY (id);

ALTER TABLE ONLY workflows.debounce_pending
    ADD CONSTRAINT debounce_pending_pkey PRIMARY KEY (namespace_id, workflow_name, scope_key);

ALTER TABLE ONLY workflows.dedupe_entry
    ADD CONSTRAINT dedupe_entry_pkey PRIMARY KEY (scope, dedupe_id);

ALTER TABLE ONLY workflows.namespace
    ADD CONSTRAINT organization_pkey PRIMARY KEY (id);

ALTER TABLE ONLY workflows.run_tag
    ADD CONSTRAINT run_tag_pkey PRIMARY KEY (run_id, key);

ALTER TABLE ONLY workflows.runner_endpoint
    ADD CONSTRAINT runner_endpoint_pkey PRIMARY KEY (namespace_id, app, runner_id);

ALTER TABLE ONLY workflows.runner_workflow
    ADD CONSTRAINT runner_workflow_pkey PRIMARY KEY (namespace_id, app, runner_id, workflow_name);

ALTER TABLE ONLY workflows.usage_counter
    ADD CONSTRAINT usage_counter_pkey PRIMARY KEY (hour, namespace_id, meter);

ALTER TABLE ONLY workflows.wait_token
    ADD CONSTRAINT wait_token_pkey PRIMARY KEY (id);

ALTER TABLE ONLY workflows.webhook_delivery_attempt
    ADD CONSTRAINT webhook_delivery_attempt_pkey PRIMARY KEY (id);

ALTER TABLE ONLY workflows.webhook_delivery
    ADD CONSTRAINT webhook_delivery_pkey PRIMARY KEY (id);

ALTER TABLE ONLY workflows.webhook_endpoint
    ADD CONSTRAINT webhook_endpoint_pkey PRIMARY KEY (id);

ALTER TABLE ONLY workflows.webhook_source
    ADD CONSTRAINT webhook_receiver_pkey PRIMARY KEY (id);

ALTER TABLE ONLY workflows.webhook_source_delivery_attempt
    ADD CONSTRAINT webhook_source_delivery_attempt_pkey PRIMARY KEY (id);

ALTER TABLE ONLY workflows.webhook_source_delivery
    ADD CONSTRAINT webhook_source_delivery_pkey PRIMARY KEY (id);

ALTER TABLE ONLY workflows.workflow_definition
    ADD CONSTRAINT workflow_definition_pkey PRIMARY KEY (namespace_id, app, name);

ALTER TABLE ONLY workflows.workflow_event
    ADD CONSTRAINT workflow_event_pkey PRIMARY KEY (id);

ALTER TABLE ONLY workflows.workflow_run
    ADD CONSTRAINT workflow_run_pkey PRIMARY KEY (id);

ALTER TABLE ONLY workflows.workflow_run_timeline
    ADD CONSTRAINT workflow_run_timeline_pkey PRIMARY KEY (run_id, seq);

ALTER TABLE ONLY workflows.workflow_schedule
    ADD CONSTRAINT workflow_schedule_pkey PRIMARY KEY (namespace_id, id);

ALTER TABLE ONLY workflows.workflow_step
    ADD CONSTRAINT workflow_step_pkey PRIMARY KEY (id);

ALTER TABLE ONLY workflows.workflow_trigger
    ADD CONSTRAINT workflow_trigger_pkey PRIMARY KEY (id);

CREATE INDEX approval_ns_status_idx ON workflows.approval USING btree (namespace_id, status, requested_at DESC);

CREATE INDEX approval_run_idx ON workflows.approval USING btree (namespace_id, run_id);

CREATE INDEX batch_pending_scope_idx ON workflows.batch_pending USING btree (workflow_name, scope_key, created_at);

CREATE INDEX control_action_org_created_idx ON workflows.control_action USING btree (namespace_id, created_at DESC);

CREATE INDEX control_action_run_idx ON workflows.control_action USING btree (namespace_id, run_id);

CREATE INDEX debounce_pending_fire_idx ON workflows.debounce_pending USING btree (fire_at);

CREATE INDEX dedupe_entry_expires_idx ON workflows.dedupe_entry USING btree (expires_at);

CREATE INDEX run_tag_lookup ON workflows.run_tag USING btree (namespace_id, key, value, run_id);

CREATE INDEX runner_endpoint_url_idx ON workflows.runner_endpoint USING btree (url);

CREATE INDEX runner_workflow_capable_idx ON workflows.runner_workflow USING btree (namespace_id, app, workflow_name);

CREATE INDEX wait_token_namespace_idx ON workflows.wait_token USING btree (namespace_id, created_at DESC, id DESC);

CREATE UNIQUE INDEX wait_token_secret_idx ON workflows.wait_token USING btree (secret_hash);

CREATE INDEX webhook_delivery_attempt_idx ON workflows.webhook_delivery_attempt USING btree (delivery_id, attempt);

CREATE INDEX webhook_delivery_due_idx ON workflows.webhook_delivery USING btree (status, next_attempt_at);

CREATE INDEX webhook_delivery_in_flight_idx ON workflows.webhook_delivery USING btree (endpoint_id, lease_expires_at) WHERE (status = 'delivering'::text);

CREATE INDEX webhook_delivery_ns_endpoint_idx ON workflows.webhook_delivery USING btree (namespace_id, endpoint_id, created_at, id);

CREATE INDEX webhook_delivery_ns_event_kind_idx ON workflows.webhook_delivery USING btree (namespace_id, event_kind, created_at, id);

CREATE INDEX webhook_delivery_org_created_idx ON workflows.webhook_delivery USING btree (namespace_id, created_at DESC);

CREATE INDEX webhook_delivery_scope_waiting_idx ON workflows.webhook_delivery USING btree (endpoint_id, namespace_id, next_attempt_at, created_at, id) WHERE (status = ANY (ARRAY['pending'::text, 'failed'::text]));

CREATE INDEX webhook_delivery_waiting_idx ON workflows.webhook_delivery USING btree (next_attempt_at) WHERE (status = ANY (ARRAY['pending'::text, 'failed'::text]));

CREATE UNIQUE INDEX webhook_endpoint_name_idx ON workflows.webhook_endpoint USING btree (namespace_id, name) WHERE (deleted_at IS NULL);

CREATE INDEX webhook_endpoint_org_created_idx ON workflows.webhook_endpoint USING btree (namespace_id, created_at DESC);

CREATE UNIQUE INDEX webhook_endpoint_url_idx ON workflows.webhook_endpoint USING btree (namespace_id, app, url) WHERE (deleted_at IS NULL);

CREATE INDEX webhook_source_delivery_attempt_idx ON workflows.webhook_source_delivery_attempt USING btree (delivery_id, attempt);

CREATE INDEX webhook_source_delivery_namespace_created_idx ON workflows.webhook_source_delivery USING btree (namespace_id, created_at DESC);

CREATE INDEX webhook_source_delivery_source_created_idx ON workflows.webhook_source_delivery USING btree (source_id, created_at DESC);

CREATE UNIQUE INDEX webhook_source_name_idx ON workflows.webhook_source USING btree (namespace_id, name) WHERE (deleted_at IS NULL);

CREATE INDEX webhook_source_org_created_idx ON workflows.webhook_source USING btree (namespace_id, created_at DESC);

CREATE UNIQUE INDEX webhook_source_token_idx ON workflows.webhook_source USING btree (token);

CREATE INDEX workflow_event_app_idx ON workflows.workflow_event USING btree (app, received_at DESC);

CREATE INDEX workflow_event_name_idx ON workflows.workflow_event USING btree (name);

CREATE INDEX workflow_event_org_idx ON workflows.workflow_event USING btree (namespace_id, received_at DESC);

CREATE INDEX workflow_event_received_idx ON workflows.workflow_event USING btree (received_at DESC);

CREATE INDEX workflow_event_wait_idx ON workflows.workflow_event USING btree (namespace_id, name, received_at DESC);

CREATE INDEX workflow_run_active_lease_idx ON workflows.workflow_run USING btree (namespace_id, workflow_name, concurrency_key) WHERE (leased_by IS NOT NULL);

CREATE INDEX workflow_run_app_idx ON workflows.workflow_run USING btree (namespace_id, app, started_at, id);

CREATE INDEX workflow_run_ended_idx ON workflows.workflow_run USING btree (ended_at);

CREATE INDEX workflow_run_ns_duration_idx ON workflows.workflow_run USING btree (namespace_id, COALESCE(duration_ms, ('-1'::integer)::bigint), started_at, id);

CREATE INDEX workflow_run_ns_status_idx ON workflows.workflow_run USING btree (namespace_id, status, started_at, id);

CREATE INDEX workflow_run_ns_workflow_idx ON workflows.workflow_run USING btree (namespace_id, workflow_name, started_at, id);

CREATE INDEX workflow_run_org_idx ON workflows.workflow_run USING btree (namespace_id, started_at, id);

CREATE INDEX workflow_run_session_idx ON workflows.workflow_run USING btree (namespace_id, session, started_at, id);

CREATE INDEX workflow_run_singleton_idx ON workflows.workflow_run USING btree (namespace_id, workflow_name, singleton_key);

CREATE INDEX workflow_run_status_idx ON workflows.workflow_run USING btree (status, started_at);

CREATE UNIQUE INDEX workflow_run_timeline_dedupe_uniq ON workflows.workflow_run_timeline USING btree (run_id, dedupe_id) WHERE (dedupe_id IS NOT NULL);

CREATE INDEX workflow_run_timeline_kind_idx ON workflows.workflow_run_timeline USING btree (run_id, kind, seq);

CREATE INDEX workflow_run_timeline_ns_ts_idx ON workflows.workflow_run_timeline USING btree (namespace_id, ts, run_id, seq);

CREATE INDEX workflow_schedule_due_idx ON workflows.workflow_schedule USING btree (next_fire_at);

CREATE UNIQUE INDEX workflow_schedule_external_id_idx ON workflows.workflow_schedule USING btree (namespace_id, external_id) WHERE (external_id IS NOT NULL);

CREATE INDEX workflow_step_event_idx ON workflows.workflow_step USING btree (event_name, status);

CREATE INDEX workflow_step_run_idx ON workflows.workflow_step USING btree (run_id, step_index);

CREATE UNIQUE INDEX workflow_step_run_name_attempt_uniq ON workflows.workflow_step USING btree (run_id, name, attempt);

CREATE INDEX workflow_trigger_cron_idx ON workflows.workflow_trigger USING btree (kind, next_fire_at);

CREATE INDEX workflow_trigger_event_idx ON workflows.workflow_trigger USING btree (kind, event_pattern);

CREATE INDEX workflow_trigger_event_org_idx ON workflows.workflow_trigger USING btree (namespace_id, kind, event_pattern);

CREATE INDEX workflow_trigger_workflow_idx ON workflows.workflow_trigger USING btree (workflow_name);

CREATE INDEX workflow_trigger_workflow_org_idx ON workflows.workflow_trigger USING btree (namespace_id, app, workflow_name);

ALTER TABLE ONLY workflows.app
    ADD CONSTRAINT app_org_id_fkey FOREIGN KEY (namespace_id) REFERENCES workflows.namespace(id) ON DELETE CASCADE;

ALTER TABLE ONLY workflows.run_tag
    ADD CONSTRAINT run_tag_run_id_fkey FOREIGN KEY (run_id) REFERENCES workflows.workflow_run(id) ON DELETE CASCADE;

ALTER TABLE ONLY workflows.wait_token
    ADD CONSTRAINT wait_token_namespace_id_fkey FOREIGN KEY (namespace_id) REFERENCES workflows.namespace(id) ON DELETE CASCADE;

ALTER TABLE ONLY workflows.webhook_delivery_attempt
    ADD CONSTRAINT webhook_delivery_attempt_delivery_id_fkey FOREIGN KEY (delivery_id) REFERENCES workflows.webhook_delivery(id) ON DELETE CASCADE;

ALTER TABLE ONLY workflows.webhook_source_delivery_attempt
    ADD CONSTRAINT webhook_source_delivery_attempt_delivery_id_fkey FOREIGN KEY (delivery_id) REFERENCES workflows.webhook_source_delivery(id) ON DELETE CASCADE;

ALTER TABLE ONLY workflows.workflow_run_timeline
    ADD CONSTRAINT workflow_run_timeline_run_id_fkey FOREIGN KEY (run_id) REFERENCES workflows.workflow_run(id) ON DELETE CASCADE;

ALTER TABLE ONLY workflows.workflow_schedule
    ADD CONSTRAINT workflow_schedule_namespace_id_fkey FOREIGN KEY (namespace_id) REFERENCES workflows.namespace(id) ON DELETE CASCADE;

ALTER TABLE ONLY workflows.workflow_step
    ADD CONSTRAINT workflow_step_run_id_fkey FOREIGN KEY (run_id) REFERENCES workflows.workflow_run(id) ON DELETE CASCADE;
