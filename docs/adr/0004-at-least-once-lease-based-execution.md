# ADR-0004: At-least-once, lease-based execution

**Status:** accepted · 2026-11-28

## Context

Exactly-once is not achievable end to end without cooperation from the handler's own side effects.

## Decision

A claimed job holds a lease the worker must heartbeat. Lease expiry returns the job to the queue (counting the attempt). Every worker call carries the attempt number and is rejected if that attempt is no longer live.

## Consequences

Handlers must be idempotent; the docs say so loudly. No lost jobs; occasional duplicate runs after crashes.
