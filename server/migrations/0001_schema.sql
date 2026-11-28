-- neeko v0 data model. See docs/SPEC.md §6. Never edit after it has been applied
-- anywhere; add a new migration instead.

CREATE TABLE jobs (
    id                   uuid        PRIMARY KEY,
    name                 text        NOT NULL,
    queue                text        NOT NULL DEFAULT 'default',
    key                  text,
    payload              jsonb       NOT NULL DEFAULT '{}'::jsonb,
    priority             integer     NOT NULL DEFAULT 0,
    status               text        NOT NULL
                         CHECK (status IN ('queued', 'running', 'succeeded', 'dead', 'cancelled')),
    attempt              integer     NOT NULL DEFAULT 0,
    max_attempts         integer     NOT NULL,
    backoff_base_seconds integer     NOT NULL,
    backoff_cap_seconds  integer     NOT NULL,
    run_at               timestamptz NOT NULL DEFAULT now(),
    created_at           timestamptz NOT NULL DEFAULT now(),
    updated_at           timestamptz NOT NULL DEFAULT now(),
    started_at           timestamptz,
    finished_at          timestamptz,
    lease_expires_at     timestamptz,
    worker_id            text,
    last_error           jsonb,
    result               jsonb,
    CONSTRAINT jobs_attempts_ck CHECK (max_attempts >= 1 AND attempt >= 0),
    CONSTRAINT jobs_backoff_ck  CHECK (backoff_base_seconds >= 1 AND backoff_cap_seconds >= backoff_base_seconds)
);

-- claim: oldest, highest priority, due, in this queue
CREATE INDEX jobs_claim_idx          ON jobs (queue, priority DESC, run_at, id) WHERE status = 'queued';
-- P3a: at most one queued job per key
CREATE UNIQUE INDEX jobs_key_queued_uidx ON jobs (key) WHERE status = 'queued' AND key IS NOT NULL;
-- P3b: a keyed job is not claimable while its key is running
CREATE INDEX jobs_key_running_idx    ON jobs (key) WHERE status = 'running' AND key IS NOT NULL;
-- reaper
CREATE INDEX jobs_reaper_idx         ON jobs (lease_expires_at) WHERE status = 'running';
-- listing / stats / retention
CREATE INDEX jobs_name_created_idx   ON jobs (name, created_at DESC);
CREATE INDEX jobs_status_created_idx ON jobs (status, created_at DESC);

CREATE TABLE job_attempts (
    id          bigserial   PRIMARY KEY,
    job_id      uuid        NOT NULL REFERENCES jobs (id) ON DELETE CASCADE,
    attempt     integer     NOT NULL,
    worker_id   text        NOT NULL,
    started_at  timestamptz NOT NULL DEFAULT now(),
    finished_at timestamptz,
    outcome     text        CHECK (outcome IN ('succeeded', 'failed', 'lease_expired')),
    error       jsonb,
    UNIQUE (job_id, attempt)
);

CREATE TABLE schedules (
    id               uuid        PRIMARY KEY,
    name             text        NOT NULL UNIQUE,
    cron             text        NOT NULL,
    timezone         text        NOT NULL,
    job_template     jsonb       NOT NULL,
    enabled          boolean     NOT NULL DEFAULT true,
    skip_missed      boolean     NOT NULL DEFAULT false,
    last_enqueued_at timestamptz,
    next_run_at      timestamptz NOT NULL,
    created_at       timestamptz NOT NULL DEFAULT now(),
    updated_at       timestamptz NOT NULL DEFAULT now()
);

CREATE INDEX schedules_due_idx ON schedules (next_run_at) WHERE enabled;

CREATE TABLE subscriptions (
    id                uuid        PRIMARY KEY,
    events            text[]      NOT NULL,
    names             text[],
    url               text        NOT NULL,
    secret_ciphertext bytea       NOT NULL,
    enabled           boolean     NOT NULL DEFAULT true,
    timeout_seconds   integer     NOT NULL DEFAULT 10,
    max_attempts      integer     NOT NULL DEFAULT 8,
    created_at        timestamptz NOT NULL DEFAULT now(),
    updated_at        timestamptz NOT NULL DEFAULT now()
);

CREATE TABLE deliveries (
    id              uuid        PRIMARY KEY,
    subscription_id uuid        NOT NULL REFERENCES subscriptions (id) ON DELETE CASCADE,
    event           text        NOT NULL,
    job_id          uuid        NOT NULL,
    payload         jsonb       NOT NULL,
    attempt         integer     NOT NULL DEFAULT 0,
    status          text        NOT NULL DEFAULT 'pending'
                    CHECK (status IN ('pending', 'delivered', 'failed', 'dead')),
    next_attempt_at timestamptz NOT NULL DEFAULT now(),
    last_response   jsonb,
    created_at      timestamptz NOT NULL DEFAULT now(),
    updated_at      timestamptz NOT NULL DEFAULT now()
);

CREATE INDEX deliveries_due_idx ON deliveries (next_attempt_at) WHERE status IN ('pending', 'failed');
CREATE INDEX deliveries_subscription_idx ON deliveries (subscription_id, created_at DESC);
