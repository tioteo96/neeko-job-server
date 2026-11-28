# ADR-0007: Monorepo: server/ and sdk/python/

**Status:** accepted · 2026-11-28

## Context

The protocol, the server and the first SDK evolve together at this stage.

## Decision

One repository with a Rust workspace under server/ and the Python package under sdk/python/, shared JSON fixtures under fixtures/, one CI. Other-language SDKs may live here or elsewhere; the protocol document is what binds them.

## Consequences

Atomic protocol changes across server and SDK. Two toolchains in one repo.
