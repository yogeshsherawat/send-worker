# Plan notes

## Why `mailbox_sends` is kept as a separate table

In *this* design `mailbox_sends` is technically derivable from `scheduled_emails` (the
at-most-once guarantee means each email is accepted 0 or 1 times, so there's a strict 1:1
between a `mailbox_sends` row and a `scheduled_emails` row in status `sent`/`ambiguous`). We
still keep it separate on purpose:

1. **Index isolation on the hottest table.** `scheduled_emails` is updated constantly — every
  claim, every state transition. Deriving the rolling-hour count from it would require a
   partial index `(mailbox_id, sent_at) WHERE status IN ('sent','ambiguous')` *on that hot
   table*, adding write-amplification on the claim hot path. `mailbox_sends` is a narrow,
   **insert-only-on-accept** table, so its `(mailbox_id, sent_at)` index stays small and cheap
   and never competes with the lifecycle churn.
2. **Single-purpose, append-only shape for the rate-limit window.** The cap math wants exactly
  one thing: "how many accepted sends for this mailbox in the last rolling hour." An
   append-only ledger is the natural data structure for a sliding-window counter — easy to
   reason about, easy to prove correct, and easy for the headline concurrency test to assert
   against (one row per accepted/assumed send → `count <= hourly_limit`).
3. **Independent archival / partitioning / retention.** The ledger can be pruned, partitioned
  by time, or rolled up on its own cadence without touching the email lifecycle table, and
   vice-versa. Terminal `scheduled_emails` rows and rolling-window rows have very different
   retention needs.
4. **Clean scale seam.** When rate limiting outgrows a single Postgres (see §13), a narrow
  append-only counter is exactly what moves to a shared token store (Redis) or a
   partitioned-by-mailbox ledger. Collapsing it into `scheduled_emails` would couple the cap
   to the lifecycle table and make that migration harder.
5. **Ground-truth clarity in tests.** `mailbox_sends` + `provider_log` give two independent,
  purpose-built views (rate-limit ledger vs. provider-accept ledger) that the concurrency
   test reads directly, rather than re-deriving counts from a multi-status lifecycle column.

**Trade-off acknowledged:** it's one extra table and one extra insert per accepted send. For
this workload (10k–100k rows) that cost is negligible, and the operational/clarity benefits
above outweigh the redundancy.

### Why not put the cap counter in Redis (instead of the table)

Tempting idea: keep a per-mailbox hourly counter in Redis (fast), DB as source of truth, drop
`mailbox_sends`. Rejected **for this scale** — it loses more than it gains:

1. **Breaks the exact, race-free cap.** Today the cap is read+claimed **under the per-mailbox
   row lock in one transaction** (§3 step 2), so it provably never overshoots. A Redis counter
   is a **dual-write across two systems with no shared transaction**: a failed/rolled-back DB
   commit after `INCR` (or a lost `INCR` after commit) drifts the counter → either silent
   under-send or **overshoot the cap** (a reputation incident). The DB version can't drift.
2. **A plain `INCR … EX 3600` is the wrong window** — fixed hour, not rolling (50 at 12:59 + 50
   at 13:00). A true rolling window needs a sorted set (`ZADD`/`ZREMRANGEBYSCORE`/`ZCARD`),
   which is **`mailbox_sends` re-implemented in Redis** — an append-only ledger, just less durable.
3. **It doesn't remove the table.** Redis loses state on failover/eviction; rebuilding the
   counter needs a durable per-mailbox send record — i.e. `mailbox_sends`, or deriving from
   `scheduled_emails` (the hot-table write-amplification point 1 avoids). So Redis can only sit
   *in front of* the ledger, not replace it.

**At scale this flips** (per §13 / point 4 above): Redis becomes a sliding-window **gate** on the
hot path with `mailbox_sends` as the durable backing store it's rebuilt from — a cache of the cap
state, never the source of truth for it.

## Why no Kafka here, when it would be needed, and where Redis fits

The instinct "use a queue/broker for a worker fleet" is reasonable, so it's worth stating
plainly why this design deliberately stays on **DB-polling with `FOR UPDATE SKIP LOCKED*`*,
what would actually change that, and where Redis can legitimately enter.

### Why not Kafka for this assignment

1. **A broker doesn't solve either hard problem.** The two genuinely hard parts of this brief
  are (a) the duplicate-claim race and (b) the ambiguous provider timeout / crash-mid-flight
   recovery. Both are settled in Postgres by the row lease + two-phase `claimed`/`in_flight`
   state machine. Kafka changes *how work is announced* (push vs pull); it does **not** enforce
   *"never send this email twice."* You'd still need the exact same DB machinery, now with a
   broker bolted alongside it.
2. **Per-mailbox caps and fairness map badly onto partitions.** The hourly cap is a per-mailbox
  serialized decision (count in rolling window + live reservations, under the per-mailbox row
   lock). On Kafka you'd partition by `mailbox_id` to keep that state local, which reintroduces
   **hot-mailbox skew** and **rebalancing** pain. The DB lock gives the same locality for free,
   per mailbox, without a partition assignment to manage.
3. **"Reading from the DB is slow" doesn't bite at this scale.** `SKIP LOCKED` over the claim
  index handles tens of thousands of claims/sec on a single Postgres; at 10k–100k rows the
4. 
 real ceiling is the provider accept rate and the per-mailbox caps, not the DB. The honest
 cost of polling is **empty/over-frequent polls**, not reading itself — and that's fixable
 far more cheaply than standing up a broker (see the ladder below).
5. **Infra + skew cost without payoff.** Kafka is another system to run, monitor, secure, and
  reason about — plus the DB stays the source of truth regardless. For a time-boxed, single-DB
   workload that's pure over-engineering. The defensible move is to *measure* and show polling
   wins at this scale, with a documented seam to swap the claim source later.

### When Kafka *would* genuinely be needed (the future trigger)

Reach for a durable broker (Kafka, fed by **CDC + the transactional outbox pattern**) only when
one or more of these is **measured**, not assumed:

- **Single-DB claim throughput is the real bottleneck.** Sustained ~10M+/day where the claim
path saturates DB CPU/IO and tuning + a wake-up signal (below) isn't enough. Then Kafka
provides read fan-out and the outbox keeps the DB as idempotency source of truth.
- **Multiple independent consumers** need the same `email_scheduled` event (analytics, audit, a
separate warmup/deliverability service). Fan-out to many consumer groups is Kafka's actual
sweet spot — re-deriving that from the DB is awkward.
- **Producer/consumer decoupling across teams**, with replay and buffering during spikes.

Crucial caveat to record: **even with Kafka, the claim / lease / state-machine and per-mailbox
cap stay in Postgres.** Kafka is an *addition* for distribution, never a *replacement* for the
DB correctness guarantees. The thin claim-source interface (§13) is what lets the DB poller be
swapped for a broker consumer without touching the send/state logic.

### The rung most people skip: stop polling, start waiting

Before Kafka there is a cheap, single-Postgres upgrade that removes the empty-poll cost while
keeping every guarantee: `**LISTEN`/`NOTIFY`**. The writer (or an insert trigger) issues
`NOTIFY new_work`; workers `LISTEN` and block instead of spinning, wake on the signal, run one
`SKIP LOCKED` claim, go back to waiting. Keep a **slow safety poll (5–10s)** as a backstop for
missed notifications and for `next_attempt_at` backoff rows that become due without any new
insert. `NOTIFY` is fire-and-forget (hence the safety poll) but is **transactionally coupled to
the commit** — it only fires if the inserting transaction actually commits. For many systems
this is the real answer and Kafka never gets built.

### Where Redis can come into the picture

Redis can play **two distinct roles**, on two different rungs of the scale ladder:

1. **Wake-up signal (middle rung, alternative to `LISTEN`/`NOTIFY`).** Redis **Pub/Sub**
  (`PUBLISH`/`SUBSCRIBE`) does the same "go look, there's work" job. Same fire-and-forget
   guarantee, so it still needs the slow safety poll. It is only worth it if **Redis is already
   in the stack** — adding Redis purely for wake-ups is harder to defend than `NOTIFY`, which is
   free, transactional, and adds no new failure mode. Redis **Streams** (`XADD` +
   `XREADGROUP`, durable, replayable) is "Kafka-lite" and belongs on the **top rung** as a
   peer to Kafka, not as a cheap wake-up.
2. **Shared rate-limit token store (independent of the wake-up question).** When mailbox count
  explodes past what per-mailbox row locks + the `mailbox_sends` ledger handle on one Postgres,
   the cap decision moves to a shared token store — **Redis** is the natural home (atomic
   counters / token bucket per mailbox). This is already flagged in §13 and is the cleaner of the
   two Redis use-cases for this system.

**The line to hold for both Kafka and Redis:** they are *notification / distribution / counting*
aids. The instant any of them becomes the thing that decides *who sends which email*, the
duplicate-send race has been moved outside the DB row lock and the core guarantee is lost.
Correctness stays in Postgres; brokers and caches only change how fast and how widely work is
announced.

### Scale ladder (summary)


| Rung | Mechanism                                                                     | Trigger to climb                                                       |
| ---- | ----------------------------------------------------------------------------- | ---------------------------------------------------------------------- |
| 1    | Tuned `SKIP LOCKED` polling (backoff + jitter)                                | Default — correct at 10k–100k rows                                     |
| 2    | Wake-up signal: `LISTEN`/`NOTIFY` (or Redis Pub/Sub if Redis already present) | Empty-poll load becomes measurable on a busy fleet                     |
| 3    | Durable broker: Kafka (CDC + outbox) or Redis Streams                         | Single-DB claim throughput saturates, or multi-consumer fan-out needed |


Orthogonal to the ladder: **Redis as a shared rate-limit token store** once per-mailbox cap
state outgrows a single Postgres.