# ADR-0008: Quality gates and a real database in tests

**Status:** accepted · 2026-11-28

## Context

In-memory substitutes hide the behaviour that matters most here: locking, isolation, indexes.

## Decision

cargo fmt --check, cargo clippy -D warnings, cargo test against PostgreSQL from docker compose; ruff, mypy --strict and pytest for the SDK; CI runs all of it on every push and pull request. ruff format is never run.

## Consequences

Tests need Docker locally. Behaviour is tested where it lives.
