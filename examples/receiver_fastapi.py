"""A webhook receiver in FastAPI.

    pip install fastapi uvicorn neeko
    uvicorn examples.receiver_fastapi:app --port 9000

It accepts job events at POST /hooks/neeko. See examples/receiver_wsgi.py for how to
subscribe it and for the same receiver without a framework.
"""

from __future__ import annotations

import os

from fastapi import FastAPI, HTTPException, Request, Response

from neeko import webhooks

SECRET = os.environ.get("NEEKO_WEBHOOK_SECRET", "whsec_example_secret_change_me")

app = FastAPI()

# Deliveries are at-least-once and may arrive out of order: deduplicate on the event
# id (in your database, in real code) and do not assume that job.failed for attempt 1
# arrives before job.succeeded for attempt 2.
seen: set[str] = set()


@app.post("/hooks/neeko", status_code=204)
async def neeko_hook(request: Request) -> Response:
    # The RAW body: the signature is over these exact bytes, so do not let the
    # framework parse the JSON for you first.
    body = await request.body()
    try:
        event = webhooks.verify(request.headers, body, SECRET)
    except webhooks.WebhookVerificationError as error:
        raise HTTPException(status_code=400, detail=str(error)) from None

    if str(event.id) not in seen:
        seen.add(str(event.id))
        if event.type == "job.dead":
            print(f"needs attention: {event.job.name} {event.job.id}: {event.job.last_error}")
        else:
            print(f"{event.type} {event.job.name} {event.job.id}")
    return Response(status_code=204)
