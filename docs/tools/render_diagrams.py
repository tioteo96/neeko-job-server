"""Renders docs/architecture.svg and docs/job-states.svg.

Hand-laid SVG (white background, simple blocks, numbered arrows, plain-language notes
at the bottom). Edit the data below, run `make diagrams`, render-check the result
(e.g. `qlmanage -t -s 1600 -o /tmp docs/*.svg` on macOS) before committing.
"""
from __future__ import annotations

import textwrap
from pathlib import Path

DOCS = Path(__file__).resolve().parents[1]
W = 1240

STYLE = """
  <style>
    .box      { fill: #ffffff; stroke: #5BB7E0; stroke-width: 1.8; }
    .boxBold  { fill: #ffffff; stroke: #2E86AB; stroke-width: 2; }
    .boxSoft  { fill: #F8FBFD; stroke: #5BB7E0; stroke-width: 1.4; }
    .cluster  { fill: none; stroke: #5BB7E0; stroke-width: 1.6; stroke-dasharray: 6 4; }
    .server   { fill: #FAFCFE; stroke: #2E86AB; stroke-width: 2; }
    .state    { fill: #ffffff; stroke: #2E86AB; stroke-width: 2; }
    .terminal { fill: #F1F5F9; stroke: #64748b; stroke-width: 2; }
    .label    { font-size: 14px; fill: #1f2937; font-weight: 600; text-anchor: middle; }
    .sub      { font-size: 11px; fill: #475569; text-anchor: middle; }
    .title    { font-size: 13px; fill: #2E86AB; font-weight: 600; text-anchor: middle; }
    .arrow    { stroke: #475569; stroke-width: 1.6; fill: none; marker-end: url(#arrowhead); }
    .arrowDot { stroke: #475569; stroke-width: 1.6; fill: none; stroke-dasharray: 5 4; marker-end: url(#arrowhead); }
    .edgeLbl  { font-size: 11px; fill: #334155; }
    .stepNum  { fill: #2E86AB; }
    .stepText { font-size: 12px; fill: #ffffff; font-weight: 700; text-anchor: middle; }
    .ref      { fill: #ffffff; stroke: #64748b; stroke-width: 1; }
    .refText  { font-size: 9px; fill: #334155; font-weight: 700; text-anchor: middle; }
    .noteHead { font-size: 12px; fill: #1f2937; font-weight: 700; }
    .note     { font-size: 11px; fill: #334155; }
  </style>
  <marker id="arrowhead" viewBox="0 0 10 10" refX="9" refY="5" markerWidth="7" markerHeight="7" orient="auto-start-reverse">
    <path d="M0,0 L10,5 L0,10 z" fill="#475569"/>
  </marker>
"""


def box(x: int, y: int, w: int, h: int, cls: str, label: str, sub: str, ref: int | None = None,
        sub2: str | None = None, rx: int = 8) -> str:
    ly = 28 if sub2 else 32
    s = f'  <g transform="translate({x},{y})">\n    <rect class="{cls}" width="{w}" height="{h}" rx="{rx}"/>\n'
    s += f'    <text class="label" x="{w / 2}" y="{ly}">{label}</text>\n'
    s += f'    <text class="sub" x="{w / 2}" y="{ly + 20}">{sub}</text>\n'
    if sub2:
        s += f'    <text class="sub" x="{w / 2}" y="{ly + 36}">{sub2}</text>\n'
    if ref is not None:
        s += f'    <circle class="ref" cx="{w - 16}" cy="16" r="8"/><text class="refText" x="{w - 16}" y="19.5">{ref}</text>\n'
    return s + "  </g>\n"


def step(x: int, y: int, n: int) -> str:
    return f'  <circle class="stepNum" cx="{x}" cy="{y}" r="12"/><text class="stepText" x="{x}" y="{y + 4}">{n}</text>\n'


def esc(text: str) -> str:
    return text.replace("&", "&amp;").replace("<", "&lt;").replace(">", "&gt;")


def notes_block(sections: list[tuple[str, list[str], bool]], width_chars: int = 182) -> tuple[str, int]:
    """sections = [(heading, paragraphs, numbered)] → (svg text lines, height)."""
    out, y = [], 14
    for heading, items, numbered in sections:
        out.append(f'<text class="noteHead" x="20" y="{y}">{heading}</text>')
        y += 18
        for i, t in enumerate(items, 1):
            for j, ln in enumerate(textwrap.wrap(esc(t), width_chars)):
                if j == 0 and numbered:
                    out.append(f'<text class="note" x="20" y="{y}"><tspan font-weight="700">{i}</tspan> {ln}</text>')
                else:
                    out.append(f'<text class="note" x="{36 if numbered else 20}" y="{y}">{ln}</text>')
                y += 15
            y += 3
        y += 6
    return "\n".join(out), y


def page(title: str, desc: str, body: str, height: int) -> str:
    return (
        f'<svg viewBox="0 0 {W} {height}" xmlns="http://www.w3.org/2000/svg" role="img" '
        f'style="font-family:ui-sans-serif,system-ui,sans-serif;">\n'
        f'<rect x="0" y="0" width="{W}" height="{height}" fill="#ffffff"/>\n'
        f"  <title>{title}</title>\n  <desc>{desc}</desc>\n  <defs>{STYLE}  </defs>\n{body}</svg>\n"
    )


# ---------------------------------------------------------------------------
# architecture.svg
# ---------------------------------------------------------------------------
def architecture() -> str:
    b = ""
    # row 1: producers / workers / receivers
    b += box(60, 30, 300, 80, "box", "Producers", "applications using the SDK client", 1, rx=10)
    b += box(470, 30, 300, 80, "box", "Workers", "SDK worker running the application's handlers", 7, rx=10)
    b += box(880, 30, 280, 80, "box", "Webhook receivers", "verify the signature, then react", 8, rx=10)

    # server cluster
    b += '  <g transform="translate(40,200)">\n'
    b += '    <rect class="server" width="1130" height="330" rx="14"/>\n'
    b += '    <text class="title" x="16" y="24" style="text-anchor:start">neeko — the job server</text>\n'
    b += '    <text class="sub" x="16" y="318" style="text-anchor:start">one static container image · stateless replicas share the store · the three background tasks run inside the same process, each tick under an advisory lock so replicas never double up</text>\n'
    b += "  </g>\n"
    b += box(80, 250, 1050, 70, "boxBold", "HTTP API (/v1)", "jobs: enqueue · cancel · retry · list  |  workers: claim (long-poll) · heartbeat · ack / fail  |  admin: schedules · subscriptions · stats  |  /metrics", 2)
    b += box(80, 350, 320, 150, "boxBold", "Store — PostgreSQL", "jobs · attempts · schedules", 3, sub2="subscriptions · deliveries · tokens")
    b += box(440, 350, 200, 70, "boxSoft", "Reaper", "every 5 s: expired leases → queue", 4)
    b += box(665, 350, 220, 70, "boxSoft", "Scheduler", "every 5 s: due schedules → enqueue", 5)
    b += box(910, 350, 220, 70, "boxSoft", "Deliverer", "every 1 s: events → signed webhooks", 6)

    # arrows row 1 → API
    b += '  <path class="arrow" d="M150,110 L150,250"/>\n' + step(150, 180, 1)
    b += '  <text class="edgeLbl" x="168" y="184">enqueue (name, payload, key)</text>\n'
    b += '  <path class="arrow" d="M540,110 L540,250"/>\n' + step(540, 140, 2)
    b += '  <text class="edgeLbl" x="718" y="144"><tspan font-weight="700">2</tspan> claim with a lease (long-poll)</text>\n'
    b += '  <path class="arrow" d="M620,110 L620,250"/>\n' + step(620, 180, 3)
    b += '  <text class="edgeLbl" x="718" y="184"><tspan font-weight="700">3</tspan> heartbeat while running</text>\n'
    b += '  <path class="arrow" d="M700,110 L700,250"/>\n' + step(700, 220, 4)
    b += '  <text class="edgeLbl" x="718" y="224"><tspan font-weight="700">4</tspan> ack, or fail (retry / no retry)</text>\n'
    # API ↔ store
    b += '  <path class="arrow" d="M100,320 L100,350"/>\n'
    b += '  <text class="edgeLbl" x="108" y="340">each transition = one transaction</text>\n'
    b += '  <path class="arrowDot" d="M300,350 L300,320"/>\n'
    b += '  <text class="edgeLbl" x="308" y="340" font-style="italic" fill="#64748b">wake-ups for waiting claims</text>\n'
    # reaper → store
    b += '  <path class="arrow" d="M440,385 L400,385"/>\n' + step(420, 368, 5)
    b += '  <text class="edgeLbl" x="440" y="438"><tspan font-weight="700">5</tspan> expired lease → back to the queue</text>\n'
    b += '  <text class="edgeLbl" x="440" y="452">with backoff, or dead letter</text>\n'
    # scheduler → store
    b += '  <path class="arrow" d="M775,420 L775,462 L400,462"/>\n' + step(650, 462, 6)
    b += '  <text class="edgeLbl" x="668" y="478">schedule tick enqueues a job</text>\n'
    # store → deliverer (reads pending) → receivers, around the outside
    b += '  <path class="arrowDot" d="M400,486 L1020,486 L1020,420"/>\n'
    b += '  <text class="edgeLbl" x="1000" y="480" text-anchor="end" font-style="italic" fill="#64748b">leases due deliveries</text>\n'
    b += '  <path class="arrow" d="M1130,385 L1192,385 L1192,70 L1160,70"/>\n' + step(1192, 166, 7)
    b += '  <text class="edgeLbl" x="1162" y="170" text-anchor="end">job.succeeded / failed / dead / cancelled</text>\n'
    b += '  <text class="edgeLbl" x="1162" y="184" text-anchor="end" font-style="italic" fill="#64748b">signed · retried with backoff</text>\n'

    flow = [
        "1 An application enqueues a job: a name, a JSON payload and, optionally, a key. If a job with that key is already waiting, the server answers with "
        "that job instead of adding another.  2 A worker asks for work on a queue and is handed a job with a lease, a time limit it must keep extending.  "
        "3 While the handler runs, the worker heartbeats to extend the lease.  4 When the handler finishes the worker acks; when it raises, the worker reports a "
        "failure and whether a retry makes sense.  5 Failed attempts go back to the queue after a growing delay; after the last allowed attempt, or when the "
        "handler said not to retry, the job becomes a dead letter an operator can inspect and re-run. A worker that dies mid-job is caught by the reaper when the "
        "lease runs out.  6 Schedules turn cron expressions into enqueues.  7 When a job succeeds, fails, dies or is cancelled, the deliverer tells subscribed "
        "endpoints with a signed webhook.",
    ]
    owns = [
        "The SERVER owns the job layer: storing every job and its status, the per-key rules (one waiting and one running job per key), leases and the reaper, "
        "retries and dead letters, schedules, listeners, authentication, metrics. It never sees what a job means. "
        "The SDKS own the mechanics of talking to it: the client's enqueue call with its retry rules, and the worker loop (claim, run the handler, heartbeat, "
        "ack or fail, shut down gracefully). "
        "The APPLICATION owns everything else: when to enqueue and with which key, the handler code and its side effects (handlers persist their own results "
        "before acking), and what to do when a webhook arrives.",
    ]
    notes = [
        "Any service that can speak HTTP. The Python SDK's Client wraps the calls (async, with a blocking facade for scripts); other languages follow docs/PROTOCOL.md. The client repeats a call once after a connection error or a 5xx, but only when a repeat is harmless: an enqueue with a key is, an enqueue without one is not and raises instead. A producer never talks to a worker directly.",
        "The only way in. JSON over HTTP, a bearer token with a role (producer, worker, admin); tokens are created and revoked with the CLI and only their hashes are stored. Every call that changes a job runs as one database transaction, so a crash can never leave a half-done transition. /healthz, /readyz and /metrics (Prometheus) need no token; every request gets a request id that appears in the logs. A claim that finds nothing can wait (long-poll, up to 30 s): it is woken the moment a job appears on its queue and re-checks every second regardless, holding no database connection while it waits.",
        "PostgreSQL 16 is the single dependency: jobs, attempts, schedules, subscriptions, deliveries and token hashes. Jobs are rows; a worker claims by locking a row other workers skip; the key rules are indexes, not application code. Enqueue, claim, heartbeat, ack and fail are each a single SQL statement: one round trip; the same statement writes the event rows for subscribers, so a transition and its event are saved together or not at all. Replicas of the server share the one database and pass each other wake-ups through LISTEN/NOTIFY (one channel, sent after the commit, a few milliseconds of them batched together).",
        "Every 5 seconds: running jobs whose lease has expired are treated as a failed attempt and put back in the queue after a backoff (or marked dead if it was the last attempt). This is how a crashed worker's job survives. Only one replica reaps at a time (an advisory lock); an operator can also run it once by hand from the CLI.",
        "Every 5 seconds: schedules whose fire time has passed enqueue their job template. A schedule is a five-field cron expression evaluated in an IANA time zone (a daily job still runs once on the days the clocks change). After downtime a schedule fires once, not once per missed tick, or not at all if it is marked skip_missed. Scheduled jobs get the key schedule:<name>, so a run that has not started absorbs the next tick instead of piling up. Schedules can be paused, resumed and run now.",
        "Every second, and again as soon as an attempt finishes: posts each due job event to its subscription's URL with an HMAC-SHA256 signature over the timestamp and body. Anything but a 2xx in time is retried with the same backoff as jobs; after the last attempt a delivery is marked dead, stays visible with the receiver's last answer, and can be re-sent. At most 10 are in flight per subscription and each is sent on its own, so a slow receiver delays only itself. A subscription can be paused: it is then sent nothing, and events that happen meanwhile are not kept for it. Signing secrets are stored encrypted. Events carry status and metadata, not the job's output.",
        "A process running the SDK's Worker with the application's handlers registered by job name. It claims only the names it has handlers for, as many jobs as it has free slots, and heartbeats every third of the lease while a handler runs. If the server says the attempt is no longer the live one, it cancels the handler and reports nothing. A handler that raises is retried by the server; one that raises Discard is not. On SIGTERM it stops claiming and lets running handlers finish (30 s by default) before exiting.",
        "Endpoints the application exposes to be told that a job succeeded, failed (a retry is scheduled), died or was cancelled. They verify the signature over the raw body and reject old timestamps (the SDK ships neeko.webhooks.verify), answer 2xx quickly, deduplicate on the event id because delivery is at-least-once, and do not rely on arrival order.",
    ]
    text, nh = notes_block([("Flow", flow, False), ("Who owns what", owns, False), ("Notes", notes, True)])
    NOTES_Y = 560
    b += f'  <g transform="translate(40,{NOTES_Y})">\n    <rect class="cluster" width="1160" height="{nh}" rx="12"/>\n{text}\n  </g>\n'
    return page(
        "neeko — system architecture",
        "Producers enqueue over HTTP; the neeko server stores jobs in PostgreSQL, enforces per-key rules, leases, retries and dead letters, runs schedules and delivers signed webhooks; workers run handlers through the worker SDK. Numbered notes at the bottom carry the detail.",
        b,
        NOTES_Y + nh + 20,
    )


# ---------------------------------------------------------------------------
# job-states.svg
# ---------------------------------------------------------------------------
def job_states() -> str:
    b = ""
    # states
    b += box(80, 160, 220, 80, "state", "queued", "waiting; run_at may be in the future", rx=12)
    b += box(500, 160, 220, 80, "state", "running", "claimed; lease ticking", rx=12)
    b += box(920, 60, 220, 80, "terminal", "succeeded", "terminal", rx=12)
    b += box(920, 260, 220, 80, "terminal", "dead", "terminal · dead letter", rx=12)
    b += box(80, 360, 220, 80, "terminal", "cancelled", "terminal", rx=12)
    # enqueue
    b += '  <path class="arrow" d="M190,60 L190,160"/>\n' + step(190, 110, 1)
    b += '  <text class="edgeLbl" x="208" y="114">enqueue (producer)</text>\n'
    b += '  <text class="edgeLbl" x="208" y="128" font-style="italic" fill="#64748b">or: a schedule tick</text>\n'
    # claim
    b += '  <path class="arrow" d="M300,185 L500,185"/>\n' + step(400, 170, 2)
    b += '  <text class="edgeLbl" x="400" y="146" text-anchor="middle">claim (worker) · key not running · run_at ≤ now</text>\n'
    # fail with retry: running → queued (lower arc)
    b += '  <path class="arrow" d="M500,225 C 450,290 350,290 300,225"/>\n' + step(400, 273, 4)
    b += '  <text class="edgeLbl" x="400" y="302" text-anchor="middle">fail, retry allowed, attempts left (worker)</text>\n'
    b += '  <text class="edgeLbl" x="400" y="316" text-anchor="middle" font-style="italic" fill="#64748b">run_at = now + backoff</text>\n'
    # lease expired: running → queued (dashed, further down)
    b += '  <path class="arrowDot" d="M560,240 C 540,400 260,400 240,240"/>\n' + step(400, 360, 6)
    b += '  <text class="edgeLbl" x="460" y="386" text-anchor="middle">lease expired (reaper) — counts as a failed attempt</text>\n'
    # heartbeat self loop
    b += '  <path class="arrow" d="M640,160 C 640,120 700,120 700,160"/>\n' + step(670, 112, 3)
    b += '  <text class="edgeLbl" x="650" y="116" text-anchor="end">heartbeat (worker) · extends the lease</text>\n'
    # ack → succeeded
    b += '  <path class="arrow" d="M720,185 C 800,185 840,100 920,100"/>\n' + step(820, 128, 5)
    b += '  <text class="edgeLbl" x="800" y="100" text-anchor="end">ack (worker)</text>\n'
    # fail no retry → dead
    b += '  <path class="arrow" d="M720,215 C 800,215 840,300 920,300"/>\n' + step(820, 272, 7)
    b += '  <text class="edgeLbl" x="905" y="326" text-anchor="end">fail with no retry · attempts exhausted ·</text>\n'
    b += '  <text class="edgeLbl" x="905" y="340" text-anchor="end">lease expired on the last attempt</text>\n'
    # superseded: running → cancelled (dashed, below the two arcs)
    b += '  <path class="arrowDot" d="M640,240 L640,412 L300,412"/>\n' + step(470, 412, 10)
    b += '  <text class="edgeLbl" x="488" y="432">a retry is due, but its key is queued again (server)</text>\n'
    # cancel
    b += '  <path class="arrow" d="M190,240 L190,360"/>\n' + step(190, 300, 8)
    b += '  <text class="edgeLbl" x="172" y="298" text-anchor="end">cancel</text>\n'
    b += '  <text class="edgeLbl" x="172" y="312" text-anchor="end">(producer / admin)</text>\n'
    # retry dead → queued (dashed, around the outside, into queued's left edge)
    b += '  <path class="arrowDot" d="M1030,340 L1030,470 L40,470 L40,200 L80,200"/>\n' + step(600, 470, 9)
    b += '  <text class="edgeLbl" x="618" y="462">retry (admin): dead → queued, attempt counter continues</text>\n'

    notes = [
        "enqueue. Producer. Server validates, then: no key → insert; key present and a queued job with that key exists → return it with deduplicated: true; otherwise insert. A schedule tick (or run-now) is the same transition with the schedule's template and the key schedule:<name>. Not an event.",
        "claim. Worker. Server picks, inside one transaction, the oldest highest-priority queued jobs in the queue whose run_at has passed, whose name the worker handles, and whose key has no running job; increments attempt; sets running, the lease and the worker id; writes the attempt row.",
        "heartbeat. Worker, every third of the lease. Only if the attempt number is still the live one; otherwise 409, and the SDK cancels the handler and reports nothing more for that attempt. Sets lease_expires_at = now + lease_seconds. An attempt stays live until the reaper acts on it, so a heartbeat that arrives after the lease ran out but before the reaper still rescues the job.",
        "fail with retry. Worker, and only while the attempt is live. If retry is allowed, attempt < max_attempts and no other job with the same key is already queued (see 10), the job goes back to queued with run_at = now + backoff (exponential, capped, with full jitter) and last_error set; the attempt row is closed as failed. Writes the job.failed event.",
        "ack. Worker, attempt live. Stores the optional small result, sets finished_at, closes the attempt row as succeeded, writes the job.succeeded event.",
        "lease expired. The reaper, every few seconds. A running job whose lease has passed is treated exactly like a failed attempt with error type lease_expired: back to queued with backoff (a job.failed event), dead if that was the last attempt (job.dead), or cancelled if it is superseded (10). A worker that comes back later gets 409 on its next call.",
        "fail without retry. Worker said retry: false (the SDK raises Discard for payloads it can never process), or attempts are exhausted, or the lease expired on the last attempt. Nobody will do this work now: writes the job.dead event. Dead jobs are kept until an operator retries or deletes them.",
        "cancel. Producer or admin. Only from queued; anything else is 409: a running job is never interrupted. Writes the job.cancelled event.",
        "retry. Admin, from dead only. max_attempts is raised so at least one more attempt is allowed, run_at = now, status queued; the attempt counter keeps counting so the history stays readable. Refused with 409 while another job with the same key is queued. Not an event.",
        "superseded. The server alone. An attempt failed (or its lease expired) and a retry is due, but another job with the same key was queued in the meantime. Only one job per key may wait, and the queued one will do the work, so the failed job ends cancelled, with last_error.superseded_by naming the other. It is not a dead letter: it writes job.cancelled, not job.dead.",
    ]
    text, nh = notes_block([("Transitions (who asks, what the server checks)", notes, True)])
    NOTES_Y = 520
    b += f'  <g transform="translate(40,{NOTES_Y})">\n    <rect class="cluster" width="1160" height="{nh}" rx="12"/>\n{text}\n  </g>\n'
    return page(
        "neeko — job state machine",
        "States queued, running, succeeded, dead, cancelled with every transition labelled by who requests it and what the server checks; lease expiry and operator retry drawn dashed.",
        b,
        NOTES_Y + nh + 20,
    )


if __name__ == "__main__":
    (DOCS / "architecture.svg").write_text(architecture())
    (DOCS / "job-states.svg").write_text(job_states())
    print("wrote docs/architecture.svg, docs/job-states.svg")
