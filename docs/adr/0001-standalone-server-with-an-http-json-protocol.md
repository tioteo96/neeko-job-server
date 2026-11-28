# ADR-0001: Standalone server with an HTTP/JSON protocol

**Status:** accepted · 2026-11-28

## Context

Background-job systems come as brokers (opaque messages, no job semantics), embedded libraries (job semantics, but every participant shares a language and usually the application's database) or standalone job servers.

## Decision

neeko is a standalone server. Producers and workers talk to it over HTTP/1.1 (HTTP/2 when the client supports it) with JSON bodies, through thin SDKs. gRPC may be added later as a second transport; the core is written so the transport is a thin layer.

## Consequences

Any language can produce or consume. One more service to run. Latency of a network hop on every transition (measured in step 2; P1 keeps it small).
