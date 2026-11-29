-- The deliverer's lease step, made independent of how many deliveries are waiting
-- (found by the load test: with a backlog, leasing scanned every due delivery).

-- per subscription, the oldest deliveries that still have to go out
CREATE INDEX deliveries_waiting_idx ON deliveries (subscription_id, seq)
    WHERE status IN ('pending', 'failed');
-- per subscription, the deliveries being sent right now (a handful at most)
CREATE INDEX deliveries_in_flight_idx ON deliveries (subscription_id, locked_until)
    WHERE locked_until IS NOT NULL;
