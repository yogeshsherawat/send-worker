# The Send Worker

A fleet-safe worker that turns rows in a `scheduled_emails` table into real provider sends —
**never twice**, and **never past a mailbox's hourly cap** — even when many copies run at once
and some are `kill -9`'d mid-flight.

- **Language:** Node.js + TypeScript (run directly via `tsx`, no build step)
- **Datastore:** Postgres (the concurrency primitives live here: `FOR UPDATE SKIP LOCKED`, row locks, a transactional state machine)
- **Coordination:** DB-polling, no external broker

The design rationale lives in [DESIGN.md](DESIGN.md). The original brief is in
[docs/index.md](docs/index.md); the requirements in [docs/send_worker_requirements.md](docs/send_worker_requirements.md);
the requirement-by-requirement verification in [docs/test_plan.md](docs/test_plan.md).

## What it does

**Start reading at [`src/index.ts`](src/index.ts)** — the process entry point (and the container
`CMD`). It wires up config, metrics, the lease reaper, and signal handlers, then runs the
claim->send loop in [`src/worker/loop.ts`](src/worker/loop.ts), which drives
[`src/worker/claim.ts`](src/worker/claim.ts) and [`src/worker/process.ts`](src/worker/process.ts).

Each worker runs the same loop: **claim a batch → mark `in_flight` → send → record outcome**,
plus a periodic **lease reaper** and a **graceful shutdown** on `SIGTERM`/`SIGINT`.

The email lifecycle:

```
pending ──claim──▶ claimed ──mark+commit──▶ in_flight ──send()──┬─ success ─────▶ sent
   ▲                  │                                          ├─ transient ───▶ pending (+backoff)
   │                  │                                          ├─ throttled ───▶ pending (+backoff, mailbox cooldown)
   │                  │                                          ├─ hard bounce ─▶ dead
   └── reaper ────────┘ (claimed, lease expired)                 └─ timeout ─────▶ ambiguous   [never retried]
                         in_flight, lease expired ── reaper ───────────────────▶ ambiguous   [never retried]
```

Splitting the brief's single `sending` state into `**claimed**` (provider not yet called, safe to
retry) and `**in_flight**` (provider call begun, NOT safe to resend) is the hinge of the
exactly-once guarantee — see [DESIGN.md](DESIGN.md).

## Prerequisites

- Node.js >= 20
- Either Docker (for the one-command path) **or** a local Postgres 14+

## Quick start (Docker — one command)

Brings up Postgres, runs migrations, seeds ~10k emails, and starts 5 workers:

```bash
docker compose up --build --scale worker=5
```

Watch the logs: workers claim, send, retry, and dead-letter. Stop with `Ctrl-C` (workers drain
gracefully within `stop_grace_period`). To dial up chaos, override provider rates:

```bash
PROVIDER_TRANSIENT_RATE=0.30 PROVIDER_AMBIGUOUS_RATE=0.05 docker compose up --build --scale worker=5
```

## Quick start (local Postgres, no Docker)

```bash
npm install
cp .env.example .env          # then set DATABASE_URL for your local Postgres

npm run migrate               # create schema
npm run seed                  # ~10k emails / 10 campaigns / 50 mailboxes (override via env)

# Start N workers — either the built-in fleet runner...
FLEET_SIZE=5 npm run start:fleet
# ...or several plain workers in separate shells:
npm start
```

Every count is env-overridable, so a larger reviewer seed works without code changes:

```bash
SEED_EMAILS=100000 SEED_MAILBOXES=200 SEED_CAMPAIGNS=40 npm run seed
```

## Reproduce the two headline behaviours

### No double-send under concurrency (including `kill -9`)

The automated test seeds a backlog, spawns 5 workers, `kill -9`s two mid-run, waits for the
survivors to drain, and asserts no email was accepted more than once:

```bash
npm run test:concurrency
```

To do it by hand and inspect the ground truth yourself:

```bash
npm run seed
FLEET_SIZE=5 npm run start:fleet &
# ...wait a few seconds, then kill a couple of workers hard:
pkill -9 -f 'src/index.ts' -n ; pkill -9 -f 'src/index.ts' -n
# let the survivors finish, then check the provider's own accept log for duplicates:
psql "$DATABASE_URL" -c \
  "SELECT email_id, count(*) FROM provider_log GROUP BY email_id HAVING count(*) > 1;"
# => zero rows: no email was ever accepted twice.
```

`provider_log` is written by the simulated provider on **every** accept (success *and* the
ambiguous-timeout case), independently of the worker — so it is trustworthy ground truth.

### Per-mailbox cap never exceeded, fleet never serialised

```bash
# Flood with small caps so mailboxes saturate, then verify none went over:
SEED_EMAILS=2000 SEED_MAILBOXES=20 SEED_HOURLY_LIMIT_MIN=20 SEED_HOURLY_LIMIT_MAX=20 npm run seed
FLEET_SIZE=5 npm run start:fleet
# In another shell, confirm no mailbox exceeded its cap in the rolling hour:
psql "$DATABASE_URL" -c "
  SELECT s.mailbox_id, count(*) AS sends, m.hourly_limit
  FROM mailbox_sends s JOIN mailboxes m ON m.id = s.mailbox_id
  WHERE s.sent_at > now() - interval '1 hour'
  GROUP BY s.mailbox_id, m.hourly_limit
  HAVING count(*) > m.hourly_limit;"
# => zero rows. Meanwhile every mailbox keeps sending — one at its cap never blocks the others.
```

## Observability

- **Structured logs (pino):** every claim, `in_flight` mark, outcome, retry, dead-letter, and
reap, tagged with `worker_id`, `email_id`, `mailbox_id`.
- **Metrics (`/metrics`, Prometheus):** `send_worker_sent_total`, `..._ambiguous_total`,
`..._retried_total{kind}`, `..._dead_total{reason}`, `..._throttled_total`,
`..._reaped_total{from}`, an `..._in_flight` gauge, and a provider-latency histogram. Each
worker serves it on `METRICS_PORT` (the fleet runner assigns `9100, 9101, …`).
- **Printed summary:** every worker logs a running tally periodically and a final summary on exit.

```bash
curl localhost:9100/metrics
```

## Tests

```bash
npm test                 # fast unit tests (backoff bounds, exhaustion) — no DB needed
npm run test:concurrency # spawns a real fleet + kill -9; needs DATABASE_URL
npm run test:all         # both
npm run typecheck        # tsc --noEmit
```

## Configuration

All knobs are environment variables (see [.env.example](.env.example)) covering the worker loop,
retry/backoff, lease duration, the per-mailbox throttle cooldown, the metrics port, and the
fully-configurable simulated provider (outcome rates + latency) so the failure modes can be
dialled up for testing.

## Project layout

```
src/
  config.ts                 # env-driven config
  logger.ts  metrics.ts     # pino logs + prom-client metrics & summary
  db/pool.ts  db/migrate.ts  db/migrations/001_init.sql
  provider/simulatedProvider.ts  provider/errors.ts
  worker/claim.ts           # race-free claim (FOR UPDATE SKIP LOCKED)
  worker/rateLimit.ts       # rolling-hour cap + reservations
  worker/backoff.ts         # capped exponential + jitter
  worker/process.ts         # state machine: in_flight -> outcome
  worker/reaper.ts          # reclaim expired leases
  worker/shutdown.ts        # SIGTERM/SIGINT drain + release
  worker/loop.ts            # the claim->send loop
  index.ts                  # worker entry
  seed.ts  runFleet.ts
test/
  unit/backoff.test.ts
  concurrency.test.ts       # the no-duplicate + cap guarantees
docker-compose.yml  Dockerfile
DESIGN.md  README.md
```

