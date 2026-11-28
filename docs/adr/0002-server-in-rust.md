# ADR-0002: Server in Rust: tokio, axum, sqlx, tracing

**Status:** accepted · 2026-11-28

## Context

P1 (performance) is the top priority: low latency on enqueue/claim/heartbeat/ack, small memory, no garbage-collection pauses, thousands of transitions per second on one small instance. The maintainer is one person.

## Decision

Rust (stable toolchain), tokio runtime, axum for HTTP, sqlx for PostgreSQL with compile-time checked queries (offline cache committed), tracing for structured logs. Workspace crates: neeko-core (domain, no I/O), neeko-store (PostgreSQL), neeko-api (axum), neeko (binary + CLI).

## Consequences

Lowest latency and memory among mainstream options; static binary; fearless concurrency for the background tasks. Slower to write than Python; the first SDK is still Python.
