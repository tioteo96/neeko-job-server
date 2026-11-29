-- Listeners (docs/SPEC.md §12): what the deliverer needs on top of 0001, and the
-- function that builds an event body inside the transaction of a job transition.

-- Order of occurrence within a subscription. (ids are random; created_at can tie.)
ALTER TABLE deliveries ADD COLUMN seq bigint GENERATED ALWAYS AS IDENTITY;
-- While a delivery is being sent it is leased until this instant, so it is neither
-- picked up again nor counted as free capacity for its subscription.
ALTER TABLE deliveries ADD COLUMN locked_until timestamptz;
-- The event id shared by every delivery of the same event (the body's "id").
ALTER TABLE deliveries ADD COLUMN event_id uuid;
UPDATE deliveries SET event_id = (payload ->> 'id')::uuid;
ALTER TABLE deliveries ALTER COLUMN event_id SET NOT NULL;

DROP INDEX deliveries_due_idx;
DROP INDEX deliveries_subscription_idx;
-- the deliverer's scan: due deliveries, oldest first
CREATE INDEX deliveries_due_idx ON deliveries (next_attempt_at) WHERE status IN ('pending', 'failed');
-- listing a subscription's deliveries, newest first
CREATE INDEX deliveries_subscription_idx ON deliveries (subscription_id, seq DESC);

-- A JSON timestamp as RFC 3339 with a "Z" suffix, the way the API writes it.
-- (to_jsonb(timestamptz) writes the session's UTC offset; the server's sessions run
-- in UTC, so that offset is "+00:00".)
CREATE FUNCTION neeko_ts(ts jsonb) RETURNS jsonb
LANGUAGE sql IMMUTABLE AS $$
    SELECT CASE WHEN ts IS NULL OR ts = 'null'::jsonb THEN 'null'::jsonb
                ELSE to_jsonb(replace(ts #>> '{}', '+00:00', 'Z')) END
$$;

-- The event a job's new status stands for, or NULL when the transition is not an
-- event. Only called for transitions out of `running`, and for cancel.
CREATE FUNCTION neeko_event_type(status text) RETURNS text
LANGUAGE sql IMMUTABLE AS $$
    SELECT CASE status
           WHEN 'succeeded' THEN 'job.succeeded'
           WHEN 'queued'    THEN 'job.failed'
           WHEN 'dead'      THEN 'job.dead'
           WHEN 'cancelled' THEN 'job.cancelled'
           END
$$;

-- The body of a job event (SPEC §12.1), from the job row as it is after the transition.
CREATE FUNCTION neeko_job_event(event_id uuid, occurred_at timestamptz, job jsonb) RETURNS jsonb
LANGUAGE sql STABLE AS $$
    SELECT jsonb_build_object(
        'id', event_id,
        'type', neeko_event_type(job ->> 'status'),
        'occurred_at', neeko_ts(to_jsonb(occurred_at)),
        'job', jsonb_build_object(
            'id', job -> 'id',
            'name', job -> 'name',
            'queue', job -> 'queue',
            'key', job -> 'key',
            'payload', job -> 'payload',
            'attempt', job -> 'attempt',
            'max_attempts', job -> 'max_attempts',
            'status', job -> 'status',
            'started_at', neeko_ts(job -> 'started_at'),
            'finished_at', neeko_ts(job -> 'finished_at'),
            'last_error', job -> 'last_error',
            'result', job -> 'result',
            'worker_id', job -> 'worker_id'),
        'retry', CASE WHEN job ->> 'status' = 'queued'
                      THEN jsonb_build_object('will_retry', true, 'next_run_at', neeko_ts(job -> 'run_at'))
                      ELSE jsonb_build_object('will_retry', false) END)
$$;
