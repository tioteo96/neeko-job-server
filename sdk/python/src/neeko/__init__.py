"""neeko — Python client and worker SDK for the neeko job server.

Step 3 of the build plan adds `Client` (enqueue, get_job, cancel, retry, stats) and
`Worker` (handler registry, claim loop with leases and heartbeats, graceful shutdown),
plus `Discard` and the webhook verification helper. Protocol: HTTP/JSON, see
docs/SPEC.md in the repository.
"""

__all__ = ["__version__"]

__version__ = "0.1.0"
