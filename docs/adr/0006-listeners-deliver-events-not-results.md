# ADR-0006: Listeners deliver events, not results

**Status:** accepted · 2026-11-28

## Context

Passing job output through the server would make it a data bus, with size limits and a second copy of application data.

## Decision

Events carry job status and metadata plus a small informational result (≤ 16 KiB). Handlers persist their own output before acking; listeners tell the application that something finished.

## Consequences

Small, uniform events; applications own their data. A consumer that needs results reads them from where the handler stored them.
