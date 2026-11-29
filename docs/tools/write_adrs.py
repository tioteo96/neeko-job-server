"""Writes docs/adr/*.md from the table below. Run once; edit the .md files afterwards
(this script is kept so the format stays uniform if more ADRs are added)."""
from pathlib import Path

ADRS = [
    (
        "0001",
        "Standalone server with an HTTP/JSON protocol",
        "Background-job systems come as brokers (opaque messages, no job semantics), embedded "
        "libraries (job semantics, but every participant shares a language and usually the "
        "application's database) or standalone job servers.",
        "neeko is a standalone server. Producers and workers talk to it over HTTP/1.1 (HTTP/2 "
        "when the client supports it) with JSON bodies, through thin SDKs. gRPC may be added "
        "later as a second transport; the core is written so the transport is a thin layer.",
        "Any language can produce or consume. One more service to run. Latency of a network "
        "hop on every transition (measured in step 2; P1 keeps it small).",
    ),
    (
        "0002",
        "Server in Rust: tokio, axum, sqlx, tracing",
        "P1 (performance) is the top priority: low latency on enqueue/claim/heartbeat/ack, small "
        "memory, no garbage-collection pauses, thousands of transitions per second on one small "
        "instance. The maintainer is one person.",
        "Rust (stable toolchain), tokio runtime, axum for HTTP, sqlx for PostgreSQL with "
        "compile-time checked queries (offline cache committed), tracing for structured logs. "
        "Workspace crates: neeko-core (domain, no I/O), neeko-store (PostgreSQL), neeko-api "
        "(axum), neeko (binary + CLI).",
        "Lowest latency and memory among mainstream options; static binary; fearless concurrency "
        "for the background tasks. Slower to write than Python; the first SDK is still Python.",
    ),
    (
        "0003",
        "PostgreSQL is the only store; claims use FOR UPDATE SKIP LOCKED; store behind a trait",
        "The server needs transactions (P2, P3) and must be operable by one person (P7). A "
        "broker would add a second stateful system and still need a database for job state.",
        "PostgreSQL 16 is the sole dependency. Jobs are rows; claim is one UPDATE … WHERE id IN "
        "(SELECT … FOR UPDATE SKIP LOCKED); debounce is a partial unique index; LISTEN/NOTIFY "
        "wakes long-poll claims. The data layer sits behind a JobStore trait so a faster store "
        "could be added later if measurements demand it; none is built now.",
        "One system to run and back up. Throughput bounded by PostgreSQL write rate, far above "
        "the v0 sizing. Replicas coordinate through the database (advisory locks).",
    ),
    (
        "0004",
        "At-least-once, lease-based execution",
        "Exactly-once is not achievable end to end without cooperation from the handler's own "
        "side effects.",
        "A claimed job holds a lease the worker must heartbeat. Lease expiry returns the job to "
        "the queue (counting the attempt). Every worker call carries the attempt number and is "
        "rejected if that attempt is no longer live.",
        "Handlers must be idempotent; the docs say so loudly. No lost jobs; occasional duplicate "
        "runs after crashes.",
    ),
    (
        "0005",
        "Per-key rules: debounce by partial unique index, mutual exclusion in the claim query",
        "Applications need 'a burst of triggers becomes one run' and often 'never run two jobs "
        "for the same entity at once'. Doing either in the producer is racy.",
        "(a) UNIQUE (key) WHERE status = 'queued': a second enqueue with the same key gets the "
        "existing job with deduplicated: true. A running job does not block queueing. (b) The "
        "claim query skips queued keyed jobs whose key has a running job; they wait.",
        "Both rules are race-free and cost one index each. Workers may see a claimable-looking "
        "queue return 204 while a key is busy; that is the intended behaviour.",
    ),
    (
        "0006",
        "Listeners deliver events, not results",
        "Passing job output through the server would make it a data bus, with size limits and "
        "a second copy of application data.",
        "Events carry job status and metadata plus a small informational result (≤ 16 KiB). "
        "Handlers persist their own output before acking; listeners tell the application that "
        "something finished.",
        "Small, uniform events; applications own their data. A consumer that needs results "
        "reads them from where the handler stored them.",
    ),
    (
        "0007",
        "Monorepo: server/ and sdk/python/",
        "The protocol, the server and the first SDK evolve together at this stage.",
        "One repository with a Rust workspace under server/ and the Python package under "
        "sdk/python/, shared JSON fixtures under fixtures/, one CI. Other-language SDKs may live "
        "here or elsewhere; the protocol document is what binds them.",
        "Atomic protocol changes across server and SDK. Two toolchains in one repo.",
    ),
    (
        "0008",
        "Quality gates and a real database in tests",
        "In-memory substitutes hide the behaviour that matters most here: locking, isolation, "
        "indexes.",
        "cargo fmt --check, cargo clippy -D warnings, cargo test against PostgreSQL from docker "
        "compose; ruff, mypy --strict and pytest for the SDK; CI runs all of it on every push "
        "and pull request. ruff format is never run.",
        "Tests need Docker locally. Behaviour is tested where it lives.",
    ),
    (
        "0009",
        "SemVer with the protocol version in the URL path",
        "SDK authors need a stable target; the server needs room to change.",
        "/v1 in every path. SemVer for the server and each SDK; 0.x until the first non-Python "
        "SDK exists. Breaking protocol changes mean /v2 alongside /v1.",
        "Old clients keep working during a transition.",
    ),
    (
        "0010",
        "MIT license",
        "The project is public and meant to be reused.",
        "MIT.",
        "Permissive reuse; no copyleft obligations for adopters.",
    ),
    # ADR-0011 (subscription secrets encrypted at rest, 2026-11-29) and later ADRs are
    # written by hand in the same format: this script dates everything 2026-11-28.
]

out = Path(__file__).resolve().parents[1] / "adr"
out.mkdir(exist_ok=True)
for num, title, context, decision, consequences in ADRS:
    slug = title.lower().split(":")[0].split(";")[0]
    slug = "".join(c if c.isalnum() else "-" for c in slug).strip("-")
    while "--" in slug:
        slug = slug.replace("--", "-")
    (out / f"{num}-{slug[:60].rstrip('-')}.md").write_text(
        f"# ADR-{num}: {title}\n\n**Status:** accepted · 2026-11-28\n\n"
        f"## Context\n\n{context}\n\n## Decision\n\n{decision}\n\n## Consequences\n\n{consequences}\n"
    )
print(f"wrote {len(ADRS)} ADRs to {out}")
