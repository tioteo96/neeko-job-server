# ADR-0009: SemVer with the protocol version in the URL path

**Status:** accepted · 2026-11-28

## Context

SDK authors need a stable target; the server needs room to change.

## Decision

/v1 in every path. SemVer for the server and each SDK; 0.x until the first non-Python SDK exists. Breaking protocol changes mean /v2 alongside /v1.

## Consequences

Old clients keep working during a transition.
