# DESIGN — The Send Worker

This is the opening move of the live review. It answers the five questions from the brief
directly and states the trade-offs honestly. The build plan it derives from is
[docs/plan.md](docs/plan.md).

## 0. Decisions, up front


| Decision       | Choice                       | Why                                                                                                                                                                |
| -------------- | ---------------------------- | ------------------------------------------------------------------------------------------------------------------------------------------------------------------ |
| Language       | Node.js + TypeScript         | Brief's stated preference; fast to write and defend.                                                                                                               |
| Datastore      | Postgres                     | `FOR UPDATE SKIP LOCKED`, row locks and transactional state are exactly the primitives this problem needs.                                                         |
| Coordination   | DB-polling, no broker        | The DB is the source of truth for the lease, the state machine, and the cap. A broker sits *in front of* that work; it doesn't remove it.                          |
| Provider dedup | Assume none (realistic SMTP) | Forces an honest delivery guarantee instead of hand-waving "exactly once".                                                                                         |
| Delivery bias  | At-most-once on uncertainty  | "Never send twice" is non-negotiable. Without provider dedup, true exactly-once is impossible; we accept rare *loss* in the ambiguous window, never *duplication*. |


The core state machine splits the brief's single `sending` status into `**claimed*`* (reserved,
provider not yet called) and `**in_flight**` (provider call has begun). That one extra committed
transition is what makes a crash recoverable without risking a double-send.

```
pending → claimed → in_flight → { sent | ambiguous | dead }   (or back to pending with backoff)
```

## 1. How does claiming stay race-free under N workers, and what is the DB doing for you?

The race the brief warns about: `SELECT … WHERE status='pending'` then a later `UPDATE` lets two
workers read the same row before either writes it. We close it by making the claim a **single
atomic transaction** built on two uses of `SKIP LOCKED` ([src/worker/claim.ts](src/worker/claim.ts)):

1. **Lock one eligible mailbox** — `SELECT … FROM mailboxes … FOR UPDATE OF m SKIP LOCKED LIMIT 1`.
  At most one worker "owns" a given mailbox at a time; other workers transparently skip it and
   pick a different mailbox. This gives per-mailbox serialization (needed for the cap, below)
   *without* serializing the fleet, and spreads workers across mailboxes for free.
2. **Compute remaining capacity under that lock** (the authoritative cap decision — see §3).
3. **Claim the rows** —
  ```sql
   WITH c AS (
     SELECT id FROM scheduled_emails
     WHERE mailbox_id = $1 AND status='pending'
       AND scheduled_at <= now() AND next_attempt_at <= now()
     ORDER BY scheduled_at
     FOR UPDATE SKIP LOCKED
     LIMIT $2
   )
   UPDATE scheduled_emails e
   SET status='claimed', attempts=attempts+1,
       lease_expires_at = now() + $3, locked_by = $4
   FROM c WHERE e.id = c.id
   RETURNING …;
  ```

**What the database does for you:** the row lock taken by `FOR UPDATE` is the shared source of
truth, and `SKIP LOCKED` means a second worker never blocks on, nor sees, a row another worker has
locked — it just moves on. There is no window between read and write in which two workers can both
win, because the lock and the status flip happen in the same transaction. That single feature turns
"many workers, one table" from a duplicate-send hazard into a safe work queue.

## 2. What's your delivery guarantee, and how do you handle the ambiguous timeout?

**Guarantee: at most one accepted send per email — never twice.** A scheduled email results in
either one accepted send or (rarely) none; it never results in two.

The mechanism is the `claimed`/`in_flight` split plus a lease ([src/worker/process.ts](src/worker/process.ts)).
Before calling the provider we **commit `status='in_flight'`**. That extra commit lets recovery tell
two crash cases apart:

- **Crashed while `claimed`** → the provider was *never* called → safe to return the row to
`pending` and retry. No duplicate is possible.
- **Crashed while `in_flight*`* → the provider *may* have accepted the message → we must **not**
resend → the row is marked `**ambiguous*`* (terminal, never retried).

The **ambiguous provider timeout** (accepted, but the call timed out before the ack) is the same
shape as an `in_flight` crash, so it lands in the same place: the worker catches the timeout and
marks the row `ambiguous` rather than retrying. A reaper applies the identical rule to leases
abandoned by a `kill -9` (§5).

This is a deliberate, defensible **treat-as-sent** policy for the in-doubt case (the brief's
OQ-1). Because real SMTP cannot dedup a retried message, retrying an in-doubt send is exactly how
you double-send; refusing to retry is how you honour "never twice". The cost is that we may
occasionally record a send as `ambiguous` that in fact failed — i.e. rare *loss*, bounded by the
ambiguous rate (~1%) plus the in-flight-crash window. We chose loss over duplication because the
brief is unambiguous about which is worse.

**Proving it:** the simulated provider writes a `provider_log` row on every accept — success *and*
ambiguous — independently of the worker. The concurrency test asserts no `email_id` appears in
`provider_log` more than once, and that the accepted set equals exactly `{sent ∪ ambiguous}`.

**Forward path to true exactly-once:** the only missing ingredient is provider dedup. If the
provider honoured an idempotency key, retrying an in-doubt send would be safe, and we'd flip to
at-least-once + provider-dedup = exactly-once. That's a one-column addition (`idempotency_key`) and
a change to the ambiguous branch (retry instead of treat-as-sent) — no change to the claim or cap
machinery. We deliberately did **not** add the column now, to keep the code honest about the
no-dedup provider it actually targets.

## 3. How do you enforce per-mailbox limits without serialising the whole fleet?

Per-mailbox, not per-fleet ([src/worker/rateLimit.ts](src/worker/rateLimit.ts)). Remaining capacity is computed
**under the per-mailbox row lock** from step 1 of the claim, so the read-and-claim is one
serialized decision *for that mailbox only*:

```
remaining = hourly_limit
          − count(mailbox_sends in the last rolling hour)      -- durable ledger of accepts
          − count(rows currently claimed or in_flight)         -- live reservations
```

Subtracting **reservations** is what stops a burst of concurrent claims from overshooting: a row
counts against the cap from the instant it's claimed until it either lands in `mailbox_sends`
(accepted) or returns to `pending` (failed, freeing the slot). The move from "reservation" to
"ledger row" happens in the *same transaction* as the `in_flight → sent`/`ambiguous` flip, so the
count is never double-counted and never lost.

Because only the *one* mailbox being claimed is locked, every other mailbox is claimable by other
workers in parallel. A mailbox at its cap simply yields `remaining = 0` and is released; the worker
moves to the next mailbox. **Other mailboxes keep flowing at full speed** — the limiter never
serialises the fleet. A `throttled` provider response additionally sets `mailboxes.throttled_until`,
excluding that one mailbox from claiming for a cooldown — back-pressure without blocking anyone else.

The rolling hour uses an append-only `mailbox_sends` ledger rather than a counter on the hot
`scheduled_emails` table; the reasoning (index isolation, rebuild-ability, why not Redis) is in
[docs/plan_notes.md](docs/plan_notes.md).

## 4. What's your retry, backoff and dead-letter policy?

([src/worker/backoff.ts](src/worker/backoff.ts), [src/worker/process.ts](src/worker/process.ts))

- **Transient** (timeout / 5xx) → back to `pending`, `next_attempt_at = now() + backoff(attempts)`.
- **Throttled** ("slow down") → same per-row backoff, **plus** a per-mailbox cooldown
(`throttled_until`) so the whole mailbox pauses, not just the row.
- **Backoff** = capped exponential with equal jitter:
`raw = min(CAP, BASE · 2^(attempts−1))`, then `delay = raw/2 + rand(0, raw/2)`.
Defaults `BASE=2s`, `CAP=5m`. Jitter prevents a fleet-wide thundering herd.
- **Hard bounce** → `dead` immediately, never retried.
- **Exhaustion** → `attempts >= MAX_ATTEMPTS` (default 6) → `dead`. `attempts` is incremented at
**claim** time, so even a row that keeps getting crash-reaped eventually dead-letters instead of
churning forever. **No path loops forever.**

## 5. Crash recovery, leases and graceful shutdown

Every claimed/in-flight row carries `locked_by` + `lease_expires_at`. A periodic **reaper**
([src/worker/reaper.ts](src/worker/reaper.ts)) — run by *every* worker, over *all* expired leases — reclaims work
abandoned by a crashed worker:

- `claimed` + lease expired → `pending` (provider never called; retry safe), or `dead` if exhausted.
- `in_flight` + lease expired → `ambiguous` (provider may have run; never resend) + a `mailbox_sends`
row, counted conservatively against the cap.

`kill -9` needs no cooperation from the dying worker — its lease simply expires and a survivor
reaps it. **Graceful shutdown** ([src/worker/shutdown.ts](src/worker/shutdown.ts)) on `SIGTERM`/`SIGINT` stops
claiming, lets in-flight sends finish within a grace deadline, then releases any rows still only
`claimed` back to `pending` so a restart picks them up immediately. Because every transition is
committed, a clean shutdown loses nothing and duplicates nothing; a hard kill falls back to the
lease/reaper path.

## 6. What I deliberately cut, and what 10M+/day would change

**Cut (intentionally, noted for the review):**

- **Campaign fairness / anti-starvation** — the claim's `ORDER BY m.id` is the hook; a
least-recently-served or weighted order would slot in here. Not built.
- **Global token-bucket throughput ceiling**, **circuit breaker / adaptive back-pressure**,
**a real broker**, and a **real SMTP sandbox** — all stretch goals, omitted to keep the core small
and correct.
- **An `idempotency_key` column** — omitted on purpose (see §2) until a dedup-capable provider exists.

**To handle 10M+ sends/day across many machines** (detail in [docs/plan_notes.md](docs/plan_notes.md)):

1. **Stop polling, start waiting** — `LISTEN`/`NOTIFY` (or Redis Pub/Sub) to remove empty-poll load,
  with a slow safety poll for backoff-due rows. This is the rung most people skip, and it's often
   the real answer before any broker.
2. **Shared rate-limit token store** — when mailbox count outgrows per-mailbox row locks on one
  Postgres, move the cap decision to Redis (atomic per-mailbox counters), with `mailbox_sends` as
   the durable backing store it's rebuilt from.
3. **Durable broker (Kafka via CDC + transactional outbox)** — only once single-DB claim throughput
  is *measured* as the bottleneck, or multiple independent consumers need the `email_scheduled`
   event. **Crucially, even then the claim/lease/state-machine and per-mailbox cap stay in Postgres**
   — Kafka changes *how work is announced*, never *who sends which email*. A thin claim-source seam
   lets the DB poller be swapped for a broker consumer without touching the send/state logic.
4. **Partitioning** — partition `scheduled_emails` by time/mailbox; region-pin mailboxes so the cap
  decision stays local and cross-region locks are avoided.

The line we hold: correctness lives in the Postgres row lock and the two-phase state machine.
Brokers and caches only change how fast and how widely work is *announced* — the moment one of them
decides who sends which email, the duplicate-send race has been moved outside the lock and the
guarantee is lost.

## 7. Time spent & what's unfinished

- **Time:** roughly 5 hours, time-boxed as the brief intends — schema/seed, the claim + cap transaction, the send loop + state machine + simulated provider, reaper + backoff + graceful shutdown, metrics/logging, the concurrency test, and Docker Compose.
- **Verified:** unit tests (backoff) and two DB-backed concurrency tests pass — the no-duplicate
guarantee under 5 workers with two `kill -9`'d mid-run, and per-mailbox caps under saturation.
See [docs/test_plan.md](docs/test_plan.md) for the requirement-by-requirement results.
- **Unfinished / would do next:** all six core requirements are implemented and verified; none of
the stretch goals were implemented. The stretch goals above (campaign fairness ordering, global
token bucket, circuit breaker, `LISTEN`/`NOTIFY`, end-to-end idempotency surviving the ambiguous
timeout) are deliberately left for later, along with a longer soak run against a 100k+ seed to
profile claim throughput and tune `BATCH_SIZE`/`SEND_CONCURRENCY`.

