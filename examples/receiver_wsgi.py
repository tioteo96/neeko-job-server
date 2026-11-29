"""A webhook receiver with nothing but the standard library (plain WSGI).

Listens on http://localhost:9000/hooks/neeko and prints every job event it accepts.

    make example-receiver          # or, with neeko installed: python examples/receiver_wsgi.py

Then subscribe it (the server in docker compose reaches the host as
host.docker.internal; with `make run` use localhost):

    curl -s -X POST localhost:8080/v1/subscriptions \
      -H 'Authorization: Bearer dev-admin' -H 'Content-Type: application/json' \
      -d '{"url": "http://host.docker.internal:9000/hooks/neeko",
           "secret": "whsec_example_secret_change_me",
           "events": ["job.succeeded", "job.failed", "job.dead", "job.cancelled"]}'

and run examples/worker.py and examples/producer.py.
"""

from __future__ import annotations

import os
from collections.abc import Callable, Iterable
from typing import Any
from wsgiref.simple_server import make_server

from neeko import webhooks

SECRET = os.environ.get("NEEKO_WEBHOOK_SECRET", "whsec_example_secret_change_me")

# Deliveries are at-least-once: the same event can arrive twice (a retry whose first
# answer was lost, or an operator's redeliver). Deduplicate on the event id. A real
# application keeps these in its database, in the same transaction as the work.
seen: set[str] = set()

type StartResponse = Callable[[str, list[tuple[str, str]]], Any]


def app(environ: dict[str, Any], start_response: StartResponse) -> Iterable[bytes]:
    if environ["REQUEST_METHOD"] != "POST" or environ["PATH_INFO"] != "/hooks/neeko":
        start_response("404 Not Found", [])
        return [b""]

    # The RAW body, exactly as sent: the signature is over these bytes.
    body = environ["wsgi.input"].read(int(environ.get("CONTENT_LENGTH") or 0))
    # WSGI spells the header X-Neeko-Signature as HTTP_X_NEEKO_SIGNATURE.
    headers = {
        key.removeprefix("HTTP_").replace("_", "-"): value
        for key, value in environ.items()
        if key.startswith("HTTP_")
    }
    try:
        event = webhooks.verify(headers, body, SECRET)
    except webhooks.WebhookVerificationError as error:
        print(f"rejected: {error}")
        start_response("400 Bad Request", [])
        return [b""]

    if str(event.id) in seen:
        print(f"duplicate of {event.id}, ignored")
    else:
        seen.add(str(event.id))
        retry = f", retry at {event.retry.next_run_at}" if event.retry.will_retry else ""
        print(f"{event.type:<14} {event.job.name} {event.job.id} attempt {event.job.attempt}{retry}")

    # Any 2xx tells the server the event arrived. Answer fast; do slow work elsewhere
    # (for example by enqueueing a job).
    start_response("204 No Content", [])
    return [b""]


if __name__ == "__main__":
    port = int(os.environ.get("PORT", "9000"))
    print(f"listening on http://localhost:{port}/hooks/neeko")
    make_server("", port, app).serve_forever()
