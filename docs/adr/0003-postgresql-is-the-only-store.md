# ADR-0003: PostgreSQL is the only store; claims use FOR UPDATE SKIP LOCKED; store behind a trait

**Status:** accepted · 2026-11-28

## Context

The server needs transactions (P2, P3) and must be operable by one person (P7). A broker would add a second stateful system and still need a database for job state.

## Decision

PostgreSQL 16 is the sole dependency. Jobs are rows; claim is one UPDATE … WHERE id IN (SELECT … FOR UPDATE SKIP LOCKED); debounce is a partial unique index; LISTEN/NOTIFY wakes long-poll claims. The data layer sits behind a JobStore trait so a faster store could be added later if measurements demand it; none is built now.

## Consequences

One system to run and back up. Throughput bounded by PostgreSQL write rate, far above the v0 sizing. Replicas coordinate through the database (advisory locks).
