# neeko protocol — for SDK authors

**Stub.** Filled in step 5 of the build plan. It will contain everything needed to write
a client or worker SDK in any language without reading the server code: endpoints and
bodies (from [SPEC.md §5](SPEC.md#5-http-api-v1)), attempt liveness and heartbeat rules,
long-poll and batch claim, idempotent-retry rules for clients, `Discard` semantics,
graceful shutdown expectations, and webhook signature verification with a test vector.

Until then, [SPEC.md](SPEC.md) is authoritative.
