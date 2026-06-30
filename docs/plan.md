# Implementation Plan — The Send Worker

A time-boxed (~5–6h) plan for a fleet-safe email send worker. This is the working
plan; `DESIGN.md` will be the polished narrative derived from it.

## 0. Decisions locked in


| Decision       | Choice                                     | Why                                                                                                                                                                                               |
| -------------- | ------------------------------------------ | ------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------- |
| Language       | **Node.js + TypeScript**                   | The brief's stated preference; fast to write, easy to defend live.                                                                                                                                |
| Datastore      | **Postgres**                               | `FOR UPDATE SKIP LOCKED`, row locks, and transactional state are exactly the primitives this problem needs.                                                                                       |
| Coordination   | **DB-polling, no broker**                  | The DB is the source of truth for the lease, the exactly-once state machine, and the per-mailbox cap. A broker sits in front of that work; it doesn't remove it.                                  |
| Provider model | **No idempotency key** (realistic SMTP)    | Real SMTP can't dedupe. This forces an honest delivery-guarantee choice instead of hand-waving exactly-once.                                                                                      |
| Delivery bias  | **At-most-once on uncertainty**            | The brief says *never send twice* is non-negotiable. Without provider dedupe, true exactly-once is impossible; we accept rare *loss* in the ambiguous/crash-mid-call window, never *duplication*. |
| Kafka / queue  | **Not built** — documented scale path only | Doesn't solve the two hard races; adds infra + skew. We add a thin claim-source seam so it could slot in later.                                                                                   |


### Why no Kafka (for the live review)

- It doesn't solve the duplicate-claim race or the ambiguous timeout — both still need the DB lease + state machine.
- Per-mailbox caps and campaign fairness map badly onto partitions (hot-mailbox skew, rebalancing).
- "Reading from DB is slow" doesn't bite at 10k–100k rows; `SKIP LOCKED` polling scales well past that.
- We revisit at 10M+/day: outbox pattern, partition by mailbox, read fan-out, multi-region. Covered in §10.

## 1. Architecture at a glance

```
                 ┌──────────────────────────────────────────┐
                 │                 Postgres                   │
                 │  scheduled_emails (state machine + lease)  │
                 │  mailboxes (cap, throttle cooldown)        │
                 │  mailbox_sends (rolling-hour ledger)       │
                 │  provider_log (ground truth for tests)     │
                 └──────────────────────────────────────────┘
                      ▲            ▲            ▲
        ┌─────────────┘            │            └─────────────┐
        │ claim (FOR UPDATE        │ reaper                   │
        │  SKIP LOCKED)            │ (expired leases)         │
   ┌────┴─────┐              ┌─────┴────┐              ┌───────┴───┐
   │ worker 1 │   …N procs…  │ worker k │              │ worker N  │
   │ claim→send→record       │          │              │           │
   └────┬─────┘              └──────────┘              └───────────┘
        │ send()
        ▼
   simulated provider (success / transient / throttle / bounce / ambiguous)
```

Each worker runs the same loop: **claim → mark in_flight → send → record outcome**, plus a
periodic **lease reaper** and a SIGTERM/SIGINT-driven **graceful shutdown**.

## 2. Data model

Adapted from the brief. Statuses adjusted: transient failures return to `pending`
(with backoff) rather than a separate `failed` state; only terminal failures are `dead`.
The single `sending` state is split into **`claimed`** (provider not yet called — safe to
retry) and **`in_flight`** (provider call begun — NOT safe to resend). This split is the
hinge of the whole delivery guarantee. Rather than a parallel `outcome` column, the
uncertain-delivery result is its own terminal status, **`ambiguous`** — so the lifecycle is
fully described by `status` alone (the precise cause lives in `last_error` for audit).

```sql
-- mailboxes
id              BIGINT PRIMARY KEY
email_address   TEXT NOT NULL
hourly_limit    INT  NOT NULL              -- e.g. 50
throttled_until TIMESTAMPTZ                -- set when provider says "slow down"

-- scheduled_emails
id                BIGINT PRIMARY KEY
campaign_id       BIGINT NOT NULL
mailbox_id        BIGINT NOT NULL REFERENCES mailboxes(id)
to_address        TEXT NOT NULL
subject           TEXT NOT NULL
body              TEXT NOT NULL
scheduled_at      TIMESTAMPTZ NOT NULL     -- earliest send time
status            TEXT NOT NULL DEFAULT 'pending'
                  -- pending | claimed | in_flight | sent | ambiguous | dead
                  --   sent      = provider confirmed acceptance
                  --   ambiguous = provider MAY have accepted (timeout or reaped in_flight);
                  --               terminal, never retried, counts against the cap
attempts          INT  NOT NULL DEFAULT 0
next_attempt_at   TIMESTAMPTZ NOT NULL DEFAULT now()  -- backoff gate
lease_expires_at  TIMESTAMPTZ              -- crash recovery
locked_by         TEXT                     -- worker id (observability)
provider_msg_id   TEXT                     -- set on accepted send
last_error        TEXT
created_at        TIMESTAMPTZ NOT NULL DEFAULT now()
updated_at        TIMESTAMPTZ NOT NULL DEFAULT now()

-- mailbox_sends : durable rolling-hour ledger (one row per accepted/assumed send)
id          BIGSERIAL PRIMARY KEY
mailbox_id  BIGINT NOT NULL
email_id    BIGINT NOT NULL
sent_at     TIMESTAMPTZ NOT NULL DEFAULT now()

-- provider_log : written by the simulated provider on EVERY accept.
-- Independent ground truth used by tests to prove no email was accepted twice.
id          BIGSERIAL PRIMARY KEY
email_id    BIGINT NOT NULL
message_id  TEXT NOT NULL
accepted_at TIMESTAMPTZ NOT NULL DEFAULT now()
```

Key indexes:

- `scheduled_emails (mailbox_id, status, next_attempt_at, scheduled_at)` — the claim hot path.
- `scheduled_emails (status, lease_expires_at)` — the reaper.
- `mailbox_sends (mailbox_id, sent_at)` — rolling-hour count.

## 3. Safe claiming under concurrency

The race the brief warns about: `SELECT … WHERE status='pending'` then `UPDATE` lets two
workers grab the same row. We close it by making **claim a single atomic transaction** and
by **serializing the rate-limit decision per mailbox** (not per fleet).

```sql
BEGIN;

-- 1. Pick ONE mailbox that has due work and isn't throttled, and lock just that row.
--    SKIP LOCKED => other workers transparently move to other mailboxes (fairness + no contention).
SELECT m.id, m.hourly_limit
FROM mailboxes m
WHERE (m.throttled_until IS NULL OR m.throttled_until <= now())
  AND EXISTS (
    SELECT 1 FROM scheduled_emails e
    WHERE e.mailbox_id = m.id AND e.status = 'pending'
      AND e.scheduled_at <= now() AND e.next_attempt_at <= now())
ORDER BY m.id                       -- swap for round-robin / least-recently-served (fairness stretch)
FOR UPDATE OF m SKIP LOCKED
LIMIT 1;

-- 2. Remaining capacity = hourly_limit − (sent in last hour) − (current reservations).
--    Reservations (claimed + in_flight) prevent a burst from overshooting the cap.
--    used := (SELECT count(*) FROM mailbox_sends
--             WHERE mailbox_id=$m AND sent_at > now() - interval '1 hour')
--          + (SELECT count(*) FROM scheduled_emails
--             WHERE mailbox_id=$m AND status IN ('claimed','in_flight'));
--    remaining := max(0, hourly_limit - used)

-- 3. Claim up to min(remaining, BATCH_SIZE) rows and reserve them atomically.
WITH c AS (
  SELECT id FROM scheduled_emails
  WHERE mailbox_id = $m AND status = 'pending'
    AND scheduled_at <= now() AND next_attempt_at <= now()
  ORDER BY scheduled_at
  FOR UPDATE SKIP LOCKED
  LIMIT $remaining_capped
)
UPDATE scheduled_emails e
SET status = 'claimed', attempts = attempts + 1,
    lease_expires_at = now() + ($lease_seconds * interval '1 second'),
    locked_by = $worker_id, updated_at = now()
FROM c WHERE e.id = c.id
RETURNING e.*;

COMMIT;
```

**What the DB is doing for us:** `FOR UPDATE OF m SKIP LOCKED` means at most one worker
"owns" a given mailbox at a time, so the capacity arithmetic in step 2 is race-free without
a global lock. Other workers grab other mailboxes in parallel — the fleet is **not**
serialized, only each mailbox is, briefly. `FOR UPDATE SKIP LOCKED` in step 3 guarantees two
workers never claim the same row.

## 4. Delivery guarantee & the ambiguous timeout

State transitions for one email:

```mermaid
stateDiagram-v2
    [*] --> pending

    pending --> claimed: claim (FOR UPDATE SKIP LOCKED)
    claimed --> in_flight: mark in_flight (COMMIT before send)

    in_flight --> sent: send() success
    in_flight --> pending: transient (+backoff)
    in_flight --> pending: throttled (+backoff, set mailbox cooldown)
    in_flight --> dead: hard bounce
    in_flight --> ambiguous: timeout [NO retry]

    claimed --> pending: reaper - lease expired (provider never called, safe retry)
    in_flight --> ambiguous: reaper - lease expired [NO retry]

    sent --> [*]
    dead --> [*]
    ambiguous --> [*]

    note right of in_flight
        The hinge: status='in_flight' is committed
        BEFORE calling the provider.
        - crash while claimed  -> never called -> safe to retry
        - crash while in_flight -> may have sent -> never resend
    end note

    note right of ambiguous
        Terminal. Never retried.
        Also writes a mailbox_sends row
        (count conservatively against the cap).
    end note
```

The crucial step: **before calling the provider we commit `status='in_flight'`.** That one
extra commit per email is what lets the reaper tell apart:

- **crash while `claimed`** → provider was never called → safe to return to `pending` and retry (no duplicate possible).
- **crash while `in_flight`** → provider *may* have accepted → we must NOT resend → mark `ambiguous`.

Ambiguous timeout (provider accepted but the call timed out) is the same shape as an
`in_flight` crash, so both land in the single terminal status **`ambiguous`** and are never
retried. An `ambiguous` row also writes a `mailbox_sends` row (count conservatively against
the cap, since the send may have really happened).

**Guarantee stated plainly:** *at most one accepted send per email* (never twice), at the
cost of possibly losing the rare ambiguous/`in_flight`-crash send (~1% of attempts in the
worst case). This is the deliberate, defensible trade-off given a provider with no
idempotency support.

**Forward-looking:** the moment a provider supports dedupe, retries become safe and we flip
to at-least-once + provider dedupe = true exactly-once. That's a one-column migration (add a
stable `idempotency_key` per email and pass it on `send()`) — deliberately left out here to
keep the schema honest about the realistic no-dedupe SMTP this design targets.

## 5. Per-mailbox rate limiting

- Rolling-hour count from `mailbox_sends` + live reservations (`claimed`+`in_flight`), computed
under the per-mailbox row lock (§3 step 2). No worker can overshoot because the decision is
serialized per mailbox.
- A mailbox at its cap simply yields `remaining = 0`; the worker releases it and moves to the
next mailbox — **other mailboxes keep flowing**.
- `throttled_until` (set on a `throttled` provider response) excludes a mailbox from claiming
until the cooldown passes — back-pressure without blocking the fleet.

## 6. Retries, backoff, dead-lettering

- **Transient / throttled** → back to `pending`, `next_attempt_at = now() + backoff(attempts)`.
- **Backoff** = capped exponential with jitter: `min(CAP, BASE * 2^(attempts-1))` then
full/equal jitter (`delay/2 + rand(0, delay/2)`). Defaults: `BASE=2s`, `CAP=5m`.
- **Hard bounce** → `dead` immediately (never retried).
- `**attempts >= MAX_ATTEMPTS*`* (default 6) → `dead`. Guarantees no infinite loop.
- `attempts` is incremented at claim time, so even repeatedly crash-reaped rows eventually
dead-letter rather than churn forever.

## 7. Graceful shutdown (SIGTERM / SIGINT)

1. Flip an in-process `shuttingDown` flag → stop claiming new work.
2. Let in-flight sends finish, bounded by a `SHUTDOWN_GRACE_MS` deadline.
3. Anything still unresolved at the deadline is simply left; its lease will be reaped safely
  per §4. Because every transition is committed, **a clean shutdown loses nothing and
   duplicates nothing**.
4. Close the DB pool, flush logs, print the final metrics summary, exit 0.

`kill -9` is covered by the same lease/reaper machinery (no clean-up runs, lease just expires).

## 8. Observability

- **Structured logs (pino):** claim batch, in_flight mark, each outcome, backoff scheduling,
dead-letter, lease reap, throttle cooldown — all with `worker_id`, `email_id`, `mailbox_id`.
- **Counters/gauges (prom-client):** `sent_total`, `ambiguous_total`, `retried_total`,
`dead_total{reason}`, `throttled_total`, `claimed_inflight` gauge, provider-latency
histogram, `throughput` (sent/sec).
- `**/metrics`** endpoint per worker + a printed summary on shutdown and a periodic summary log.

## 9. Simulated provider

`send(message)` with env-configurable rates/latency so chaos can be dialed up:


| Outcome     | Default rate | Behaviour                                                                                                                   |
| ----------- | ------------ | --------------------------------------------------------------------------------------------------------------------------- |
| success     | 80%          | sleep 50–250ms, write `provider_log`, return `messageId`                                                                    |
| transient   | 12%          | throw `RetryableError`                                                                                                      |
| throttled   | 5%           | throw `ThrottledError` (caller sets mailbox cooldown)                                                                       |
| hard bounce | 3%           | throw `HardBounceError`                                                                                                     |
| ambiguous   | 1%           | provider *accepts* (writes `provider_log`) but the call exceeds `PROVIDER_TIMEOUT_MS` → caller sees `AmbiguousTimeoutError` |


Env: `PROVIDER_SUCCESS_RATE`, `…_TRANSIENT_RATE`, `…_THROTTLE_RATE`, `…_BOUNCE_RATE`,
`…_AMBIGUOUS_RATE`, `PROVIDER_MIN_LATENCY_MS`, `PROVIDER_MAX_LATENCY_MS`, `PROVIDER_TIMEOUT_MS`.
Writing `provider_log` on every accept is what lets the test prove no double-send.

## 10. Seed script

- Defaults: ~50 mailboxes (`hourly_limit` 30–80), ~10 campaigns, ~10,000 `pending` emails,
most `scheduled_at <= now()`.
- All counts overridable by env/args so a larger external seed works — **nothing hard-coded**.
- Bulk insert via multi-row `INSERT` / `COPY` for speed.

## 11. Tests (the core deliverable)

- **No-duplicate under concurrency (headline test):** seed a known set → spawn N=5 worker
processes → `kill -9` two of them mid-run → wait for drain → assert:
  - every row is terminal (`sent`, `ambiguous`, or `dead`), none stuck in `claimed`/`in_flight`;
  - `provider_log` contains **no `email_id` more than once** (no double-send — ground truth);
  - for every mailbox, sends in any rolling hour `<= hourly_limit`.
- **Unit:** backoff math (cap + jitter bounds), remaining-capacity arithmetic, claim returns
disjoint row sets across concurrent transactions.
- Exposed as `npm run test:concurrency` (the scripted "run 5 workers, assert counts" check).

## 12. Repo layout & run story

```
src/
  config.ts            logger.ts            metrics.ts
  db/pool.ts           migrations/*.sql     migrate.ts
  provider/simulatedProvider.ts
  worker/{claim,process,rateLimit,backoff,reaper,shutdown}.ts
  index.ts  (worker entry)   seed.ts
test/{concurrency.test.ts, unit/*.test.ts}
docker-compose.yml  Dockerfile
README.md  DESIGN.md  plan.md
```

- Local: `npm i` → `npm run migrate` → `npm run seed` → `npm start` (run several in
separate shells, or `npm run start:fleet`).
- One-command: `docker compose up --build --scale worker=5` (Postgres + migrate + seed + N workers).

## 13. Scale path (10M+/day) — for DESIGN.md, not built

- **Outbox + CDC / partitioned claim** to cut polling pressure; partition `scheduled_emails`
by time or mailbox.
- **Broker (Kafka/SQS)** for read fan-out and decoupling once a single DB's claim throughput
is the bottleneck — partition by `mailbox_id` to keep rate-limit state local; DB stays the
idempotency source of truth (outbox pattern).
- **Rate limit** moves to a shared token store (Redis) if mailbox count explodes.
- **Multi-region**: region-pinned mailboxes to keep the cap decision local; avoid cross-region
locks.
- Thin **claim-source interface** in the code so the DB poller can be swapped for a broker
consumer without touching the send/state logic.

## 14. Time budget & cut list


| Block                                | Est. |
| ------------------------------------ | ---- |
| Schema + migrations + seed           | ~45m |
| Claim + rate-limit transaction       | ~75m |
| Send loop + state machine + provider | ~75m |
| Reaper + backoff + graceful shutdown | ~45m |
| Metrics + logging                    | ~30m |
| Concurrency test + docker-compose    | ~60m |
| README + DESIGN.md                   | ~45m |


**Deliberately cut:** campaign-fairness scheduling (round-robin hook left in claim `ORDER BY`),
global token-bucket ceiling, circuit breaker, real SMTP sandbox, Kafka. Each is noted in
`DESIGN.md` as a known, intentional omission with the reason.

## 15. Requirement → mechanism coverage


| Requirement / caveat                                            | Addressed by                                                                         |
| --------------------------------------------------------------- | ------------------------------------------------------------------------------------ |
| Safe claiming, no SELECT-then-UPDATE race                       | §3 single-transaction claim, `FOR UPDATE SKIP LOCKED`                                |
| Exactly-once *visible* / never send twice                       | §4 two-phase `claimed`/`in_flight` + at-most-once on uncertainty                     |
| Ambiguous provider timeout                                      | §4 → `ambiguous` status, never retried; `provider_log` proves single accept          |
| Crash mid-flight recovery                                       | §4 reaper: `claimed`→retry, `in_flight`→`ambiguous`; lease expiry                    |
| Per-mailbox hourly cap, no fleet serialization                  | §3+§5 per-mailbox row lock + rolling ledger + reservations                           |
| Throttle / back-pressure                                        | §5 `throttled_until` cooldown excludes mailbox from claim                            |
| Retries, capped backoff + jitter, dead-letter, no infinite loop | §6                                                                                   |
| Graceful shutdown (SIGTERM/SIGINT) + kill -9                    | §7 + lease reaper                                                                    |
| Observability (logs, counters, /metrics)                        | §8                                                                                   |
| Seed (~10k/10/50, not hard-coded)                               | §10                                                                                  |
| No-duplicate test under concurrency + kills                     | §11 headline test using `provider_log`                                               |
| DB read "slowness" concern (your note)                          | §0/§13 — SKIP LOCKED polling suffices; broker is a scale-path, not a correctness fix |
| 200 → done / 500 → retry (your note)                            | §4 success→`sent`; transient→`pending`+backoff                                       |
| Rate-limiter request counter (your note)                        | §5 rolling-hour ledger + reservations                                                |


