-- Managed API tokens (docs/SPEC.md §9). Only the SHA-256 hash of a token is stored;
-- the token itself is shown once, when it is created.

CREATE TABLE api_tokens (
    id           uuid        PRIMARY KEY,
    name         text        NOT NULL,
    role         text        NOT NULL CHECK (role IN ('producer', 'worker', 'admin')),
    token_hash   bytea       NOT NULL UNIQUE,
    created_at   timestamptz NOT NULL DEFAULT now(),
    last_used_at timestamptz,
    revoked_at   timestamptz
);

-- Retention (neeko retention): finished jobs by when they finished.
CREATE INDEX jobs_finished_idx ON jobs (finished_at) WHERE status IN ('succeeded', 'cancelled');
-- …and delivered webhooks by when they were delivered.
CREATE INDEX deliveries_delivered_idx ON deliveries (updated_at) WHERE status = 'delivered';
