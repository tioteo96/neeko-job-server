# ADR-0005: Per-key rules: debounce by partial unique index, mutual exclusion in the claim query

**Status:** accepted · 2026-11-28

## Context

Applications need 'a burst of triggers becomes one run' and often 'never run two jobs for the same entity at once'. Doing either in the producer is racy.

## Decision

(a) UNIQUE (key) WHERE status = 'queued': a second enqueue with the same key gets the existing job with deduplicated: true. A running job does not block queueing. (b) The claim query skips queued keyed jobs whose key has a running job; they wait.

## Consequences

Both rules are race-free and cost one index each. Workers may see a claimable-looking queue return 204 while a key is busy; that is the intended behaviour.
