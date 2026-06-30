# The Send Worker — Requirements

Purpose: capture the business and technical requirements for a horizontally-scalable **send worker** that turns rows in a `scheduled_emails` table into real provider sends, exactly once, without exceeding any mailbox's hourly cap, even when worker processes are killed mid-flight. This is the **lead-owned** requirements + scope doc; it pairs with a **lead-owned high-level design** (`DESIGN.md`) that justifies the claiming, idempotency, rate-limiting and retry strategies under the live review.

Companion documents:

- [`send_worker_design.md`](./send_worker_design.md) — high-level design (claim query, idempotency boundary, rate-limit accounting, retry/back-off math). Maps to the deliverable `DESIGN.md`.
- [`send_worker_delivery_roadmap.md`](./send_worker_delivery_roadmap.md) — atomic stories grouped by suggested phase; each carries `schema_delta`, `repos`, `fr_refs`, `acceptance`.

Related: the source brief lives at [`index.txt`](../my_docs/index.txt); working notes at [`my_notes.md`](../my_docs/my_notes.md).

---

## Authors & reviewers

| Role | Name | Responsibility |
|---|---|---|
| Author | _Yogeshwar Sherawat_ | Requirements + design owner |
| Reviewer | _TBD_ | Concurrency / database (claiming, locking) |
| Reviewer | _TBD_ | Delivery semantics / idempotency |
| Reviewer | _TBD_ | Rate limiting / back-pressure |
| Reviewer | _TBD_ | Observability / operations |
| Reviewer | _TBD_ | Smartlead Engineering (challenge reviewer) |

## Document status

| Field | Value |
|---|---|
| Status | **Draft — awaiting review** |
| Created | 2026-06-29 |
| Last updated | 2026-06-29 (initial draft derived from the take-home brief `index.txt`). |
| Target release | _TBD_ |

## Sign-off

| Stakeholder | Name | Date | Decision |
|---|---|---|---|
| Concurrency / DB lead | _TBD_ | | ☐ Approve ☐ Request changes |
| Delivery-semantics lead | _TBD_ | | ☐ Approve ☐ Request changes |
| Rate-limiting lead | _TBD_ | | ☐ Approve ☐ Request changes |
| Observability lead | _TBD_ | | ☐ Approve ☐ Request changes |
| Product / challenge reviewer | _TBD_ | | ☐ Approve ☐ Request changes |

Until all rows above are marked Approved, the companion design doc remains a proposal and no schema/code changes should land.

---

## 1. Context

Smartlead sends cold-outreach email at scale on behalf of 100,000+ businesses. Every message is dispatched from a specific **mailbox** (a connected sending account), belongs to a **campaign**, and is **scheduled** for a moment in time. The component under design is the worker that converts those scheduled rows into real provider sends.

The system runs as a **fleet**: many worker processes, across many machines, draining one shared SQL backlog at once. Processes crash. The upstream email provider is slow and occasionally lies — it sometimes times out *after* it has already accepted a message. Two properties dominate every design decision: **never send the same email twice** (a duplicate burns sender reputation and erodes customer trust) and **never exceed a mailbox's hourly cap** (the fastest way to land in spam).

The provider is simulated (or a local SMTP sandbox such as Mailpit / MailHog / Ethereal) with a single `send(message)` call whose outcome distribution and latency are configurable so chaos can be dialled up: ~80% success, ~12% transient/retryable, ~5% throttled, ~3% hard bounce, ~1% ambiguous (accepted but the call times out before the ack). The ambiguous-timeout and the duplicate-claim race are the core of the exercise.

Today:

- A naïve `SELECT … WHERE status='pending'` followed by an `UPDATE` double-sends under concurrent workers — the classic read-then-write race is unguarded.
- There is no per-mailbox throughput accounting, so N workers can collectively blow past a mailbox's `hourly_limit`.
- There is no idempotency boundary, so a crash or an ambiguous provider timeout can produce a second send on restart.

## 2. Problem statement

We cannot today reliably support these workflows:

1. "Run N workers against the same backlog and guarantee each email is processed by exactly one worker." (A bare `SELECT … pending` + `UPDATE` lets two workers claim the same row before either marks it `sending`.)
2. "Send each scheduled email at most once, even if the worker crashes mid-flight or the provider returns the ambiguous timeout." (There is no idempotency key / dedup boundary, so recovery re-sends.)
3. "Keep every mailbox at or under its `hourly_limit` while other mailboxes keep flowing at full speed." (No rolling-window per-mailbox accounting exists; a global lock would serialise the whole fleet.)
4. "Recover work abandoned by a `kill -9`'d worker without losing it or duplicating it." (In-flight rows have no lease/expiry, so they are either stuck forever or re-sent unsafely.)
5. "Observe how the fleet is behaving — sent / retried / failed / dead / throughput — to debug it under load." (No structured logs or counters today.)

These gaps all stem from missing concurrency, idempotency, rate-accounting and lifecycle primitives on the `scheduled_emails` model. The claiming rule is captured in FR-1, the delivery guarantee in FR-3/FR-4, rate limiting in FR-5, retries in FR-6, shutdown in FR-7, and observability in FR-8.

## 3. Scope

### 3.1 In scope

- A `scheduled_emails`-backed claim mechanism that is race-free under N concurrent workers (per FR-1), using database-level locking (`FOR UPDATE SKIP LOCKED` or equivalent atomic claim).
- A lease / lock model (claiming worker id + lease expiry) so crashed-worker rows can be safely reclaimed (per FR-2, FR-7).
- An explicit idempotency boundary that makes a send visible at most once across crashes and the ambiguous-timeout case (per FR-3, FR-4).
- Per-mailbox rate limiting against `hourly_limit` over a rolling hour, enforced without serialising the fleet (per FR-5).
- Retry with capped exponential back-off + jitter, and a terminal `dead` state for hard bounces and max-retry exhaustion (per FR-6).
- Graceful shutdown on `SIGTERM` / `SIGINT` that finishes or safely releases in-flight work (per FR-7).
- Structured logs plus counters (sent, retried, failed, dead, throughput) via a printed summary or `/metrics` (per FR-8).
- A seed script (~10,000 pending emails across ~10 campaigns and ~50 mailboxes, most due now) and migrations to stand the system up from scratch.
- At least one test demonstrating the no-duplicate guarantee under concurrency.

### 3.2 Out of scope (for this proposal)

- Any UI or frontend.
- Authentication, user accounts, or OAuth mailbox connection.
- Real deliverability, DKIM/SPF, warmup, or inbox-placement logic.
- Production hardening, exhaustive configuration, or gold-plating of any kind.
- Real third-party inbox sends — only a simulated provider or a local/free SMTP sandbox is permitted.
- The stretch goals (fairness, global token bucket, circuit breaker, external broker, full ambiguous-timeout idempotency, one-command Docker Compose) are tracked separately in §5.2 and built only if time allows.

## 4. Glossary

| Term | Meaning |
|---|---|
| **Scheduled email** | A row in `scheduled_emails`: a single message bound to one `mailbox_id` and `campaign_id`, eligible to send no earlier than `scheduled_at`. Carries `status`, `attempts`, and lease/idempotency columns. |
| **Mailbox** | A connected sending account (`mailboxes` row) with an `hourly_limit` — the max sends permitted over a rolling one-hour window. |
| **Campaign** | A logical grouping of scheduled emails; used for fairness/anti-starvation accounting (stretch). |
| **Worker** | One process instance draining the shared backlog. N workers run concurrently across many machines against one database. |
| **Claim** | The atomic act of a worker taking ownership of a due row, transitioning it `pending → sending` under a lock so no other worker can take it. |
| **Lease** | The ownership window on a claimed row (`locked_by` + `lease_expires_at`); an expired lease means the owning worker likely crashed and the row may be reclaimed. |
| **Idempotency key** | A stable per-email token (e.g. row `id` or a generated UUID) passed to the provider so a retried/ambiguous send is de-duplicated rather than re-sent. |
| **Ambiguous timeout** | The provider accepted the message but the call timed out before returning the ack — the worker cannot tell success from failure from the response alone. |
| **Status** | The lifecycle enum on a scheduled email: `pending` → `sending` → `sent` | `failed` (retryable) → `dead` (terminal). |
| **Dead-letter** | The terminal `dead` state for hard bounces and emails that exhausted `max_attempts`; never retried. |
| **Rolling-hour count** | The number of accepted sends for a mailbox within the last 60 minutes, compared against `hourly_limit` before claiming/sending. |

## 5. Functional requirements

Eight thematic requirements. The `Phase` column is the **suggested** delivery phase (P1 = correct core worker; P2 = robustness/observability; P3 = stretch). The LLD owner may repartition with lead countersign. The `Decision` column tracks sign-off during review. Each FR has a single testable acceptance criterion in `DESIGN.md` — this section captures intent, not implementation.

### Safe claiming under concurrency (P1)

| # | Requirement | Phase | Priority | Decision |
|---|---|---|---|---|
| FR-1 | Multiple workers MUST draw due rows (`status='pending' AND scheduled_at <= now()`) from the same backlog without ever claiming the same row twice. The claim MUST be a single atomic database operation (e.g. `SELECT … FOR UPDATE SKIP LOCKED` then `UPDATE … status='sending'`, or an `UPDATE … RETURNING` with a `SKIP LOCKED` sub-select) — no read-then-write window where two workers can both win. | P1 | Must | ☐ |

### Exactly-once visible delivery (P1)

| # | Requirement | Phase | Priority | Decision |
|---|---|---|---|---|
| FR-3 | A scheduled email MUST result in **at most one accepted send**, even if a worker crashes mid-flight or the provider returns the ambiguous timeout. The idempotency strategy MUST be explicit and defensible: each send carries a stable idempotency key, the row is moved to a non-claimable state before the provider call, and recovery never re-issues a send that may already have been accepted without consulting the provider's dedup (or treating the ambiguous case as "assume sent / verify"). | P1 | Must | ☐ |
| FR-4 | On the **ambiguous timeout** specifically, the worker MUST NOT silently re-send. It MUST record the in-doubt state and resolve it via an idempotency key the provider honours, a status/lookup call, or a documented "treat-as-sent" policy — and the chosen policy MUST be stated in `DESIGN.md`. | P1 | Must | ☐ |

### Per-mailbox rate limiting (P1)

| # | Requirement | Phase | Priority | Decision |
|---|---|---|---|---|
| FR-5 | The worker MUST NOT exceed a mailbox's `hourly_limit` over a rolling hour. When a mailbox is at its cap, its remaining emails MUST wait while **other mailboxes keep flowing** — the limiter MUST NOT serialise the whole fleet. Accounting MUST be correct across all N workers (e.g. a shared rolling-window count in the DB, a per-mailbox token allotment, or a windowed counter). | P1 | Must | ☐ |

### Retries, back-off and dead-lettering (P1)

| # | Requirement | Phase | Priority | Decision |
|---|---|---|---|---|
| FR-6 | Transient failures (timeout, 5xx) MUST be retried with **capped exponential back-off + jitter**, scheduling the next attempt via `scheduled_at`/`next_attempt_at` and incrementing `attempts`. **Throttled** ("slow down") responses MUST back off that mailbox specifically. **Hard bounces** and rows exceeding `max_attempts` MUST be parked in `dead` and never retried. No path may loop forever. | P1 | Must | ☐ |

### Graceful shutdown (P2)

| # | Requirement | Phase | Priority | Decision |
|---|---|---|---|---|
| FR-7 | On `SIGTERM` / `SIGINT` the worker MUST stop cleanly: stop claiming new work, then either finish in-flight sends or safely release their leases (`status` back to `pending`, clear `locked_by`) so nothing is lost or duplicated on restart. Lease expiry MUST also reclaim rows abandoned by a `kill -9`'d worker that had no chance to release. | P2 | Must | ☐ |

### Observability (P2)

| # | Requirement | Phase | Priority | Decision |
|---|---|---|---|---|
| FR-8 | The worker MUST emit structured logs and counters covering at minimum: `sent`, `retried`, `failed`, `dead`, and `throughput`. A printed end-of-run summary or a `/metrics` endpoint is sufficient. Logs MUST carry enough context (email id, mailbox id, worker id, outcome) to debug a race or a stuck row. | P2 | Should | ☐ |

> Note: FR-2 is intentionally reserved for the lease/reclaim mechanism, which is specified jointly under FR-1 (claim), FR-3 (idempotency boundary) and FR-7 (shutdown/reclaim). It is kept as a stable id for design cross-references rather than renumbering.

### 5.2 Suggested phases (lead's recommendation, LLD owner may repartition)

This challenge is delivered as one worker, but the work splits naturally:

- **Phase 1 — Correct core**: FR-1, FR-3, FR-4, FR-5, FR-6. The smallest end-to-end slice: N workers claim race-free, send exactly once (including the ambiguous case), respect per-mailbox caps, and retry/dead-letter correctly. This is "the bar" in the brief.
- **Phase 2 — Robustness & operability**: FR-7 (graceful shutdown + lease reclaim) and FR-8 (logs + counters). Makes the worker survivable under `kill -9` and observable.
- **Phase 3 — Stretch (only if time allows)**: campaign fairness/anti-starvation, a global token-bucket throughput ceiling, circuit breaker / adaptive back-pressure, a real queue (Redis/SQS/Kafka) instead of polling, end-to-end idempotency fully surviving the ambiguous timeout, and one-command Docker Compose for DB + N workers.

The `Phase` column on each FR carries the per-FR suggestion. The LLD owner may pull an FR earlier or push it later — call out the move in the LLD intro so the lead can countersign.

## 6. Non-functional requirements

| # | Requirement | Acceptance criterion | Priority | Decision |
|---|---|---|---|---|
| NFR-1 | No double-send under concurrency. | Run ≥ 5 workers against the seed, `kill -9` some mid-run; final `sent` count = number of distinct accepted emails, with zero duplicate provider message ids. | Must | ☐ |
| NFR-2 | No mailbox exceeds its cap. | For every mailbox, accepted sends in any rolling 60-min window ≤ `hourly_limit`; verified by querying the send log post-run. | Must | ☐ |
| NFR-3 | Claiming does not serialise the fleet. | With one mailbox at its cap, other mailboxes continue sending; throughput does not collapse to a single in-flight send. | Must | ☐ |
| NFR-4 | No lost or orphaned work after crashes. | After killing workers, every non-`dead` row is eventually `sent`; no row is stuck in `sending` past its lease expiry. | Must | ☐ |
| NFR-5 | Retries are bounded. | Every row reaches a terminal state (`sent` or `dead`) within `max_attempts`; no infinite retry loop; back-off includes jitter. | Must | ☐ |
| NFR-6 | Scales beyond the sample seed. | Worker does not hard-code 10k / 10 / 50; runs correctly against a larger reviewer-supplied seed. | Must | ☐ |
| NFR-7 | Stands up from scratch. | `README.md` steps bring up the DB, run migrations, seed, and start N workers with no manual SQL. | Must | ☐ |
| NFR-8 | Reproducible chaos. | Provider success/transient/throttle/bounce/ambiguous rates and latency are configurable so the failure modes can be dialled up for testing. | Should | ☐ |

## 7. Data model requirements (high-level)

These are data-model-level requirements for sign-off; the concrete schema lives in `DESIGN.md`. The brief's table sketch is adapted freely.

- **DM-1**: `scheduled_emails` base columns — `id` (PK), `campaign_id`, `mailbox_id`, `to_address`, `subject`, `body`, `scheduled_at`, `status` (`pending|sending|sent|failed|dead`), `attempts`.
- **DM-2**: `scheduled_emails` concurrency/lifecycle additions — `locked_by` (worker id), `lease_expires_at` (timestamptz), `next_attempt_at` (for back-off scheduling), `last_error`, `provider_message_id`, `idempotency_key`, `created_at`/`updated_at`. Index on `(status, scheduled_at)` (and/or `next_attempt_at`) to make the claim query selective; index on `mailbox_id` for rate accounting.
- **DM-3**: `mailboxes` — `id` (PK), `email_address`, `hourly_limit`.
- **DM-4**: Rate-accounting store — either a `sends_log` (one row per accepted send with `mailbox_id`, `sent_at`) queried over the rolling hour, or a per-mailbox windowed counter table. Whichever is chosen MUST support correct cross-worker counting (**Decide in OQ-3**).
- **DM-5**: All timestamps stored in UTC.

## 8. Consumers and impact

| Consumer | Impact |
|---|---|
| `send-worker` (the process) | Implements the claim loop (FR-1), idempotency boundary (FR-3/FR-4), rate check (FR-5), retry/back-off/dead-letter (FR-6), signal handling + lease reclaim (FR-7), and counters/logs (FR-8). |
| Database (Postgres recommended) | Provides the concurrency primitive (`FOR UPDATE SKIP LOCKED`), the lease columns, and the rolling-window accounting. The interesting concurrency lives here. |
| Provider stub / SMTP sandbox | Exposes a single `send(message)` honouring the outcome distribution and latency; ideally honours the idempotency key so duplicate sends are deduped at the provider. |
| Seed script | Generates ~10k pending emails across ~10 campaigns and ~50 mailboxes, most due now; parameterised so it scales to a larger reviewer seed. |
| Tests | At least one concurrency test ("run 5 workers, assert counts") proving the no-duplicate guarantee. |
| `DESIGN.md` / `README.md` | Document the claim race closed, the delivery guarantee + ambiguous-timeout handling, per-mailbox limiting without fleet serialisation, retry/back-off/dead-letter policy, what was cut, and how to scale to 10M+ sends/day. |

## 9. Assumptions

- The row `id` (or a generated UUID) is a stable, unique idempotency key for the lifetime of the email.
- The provider is assumed consistent enough that an honoured idempotency key dedupes a retried send. The brief gives no consistency note for the provider — **assumption to validate with the challenge reviewer.**
- A scheduled email belongs to exactly one mailbox and one campaign.
- `hourly_limit` is interpreted as a **rolling** 60-minute window (not a fixed calendar hour) unless the reviewer specifies otherwise — **validate with reviewer.**
- The database is the single shared source of truth; there is no external broker unless added as a stretch goal.
- Clock skew across worker machines is small relative to the back-off intervals and lease durations (DB-server time, e.g. `now()`, is preferred over worker-local time for leases).
- A simple per-mailbox request counter is acceptable for v1 rate limiting (per `my_notes.md`); a token bucket is a stretch refinement.

## 10. Open questions (need stakeholder input)

Each question needs a decision before the design doc can move out of draft.

| # | Question | Current proposal | Decision owner |
|---|---|---|---|
| OQ-1 | Ambiguous-timeout policy: treat-as-sent, verify-via-provider, or rely on provider idempotency dedup? | Prefer provider idempotency key; if the stub cannot dedup, treat-as-sent and record `provider_message_id=NULL` with an `ambiguous` marker to avoid re-send. Document the trade-off. | Delivery-semantics lead |
| OQ-2 | Claim granularity: claim one row at a time or batch-claim K rows per worker per tick? | Batch-claim a small K (e.g. 10–50) with `SKIP LOCKED` for throughput, each row leased independently. Revisit under load. | Concurrency / DB lead |
| OQ-3 | Rate-accounting mechanism: `sends_log` rolling-count query vs per-mailbox windowed counter vs token allotment? | Start with a `sends_log` + `COUNT(*) WHERE sent_at > now() - 1h`; optimise to a counter if the count query is hot. | Rate-limiting lead |
| OQ-4 | Lease duration and reclaim policy. | Lease = a few × expected provider latency (e.g. 30–60s); a sweeper (or the claim query itself) reclaims rows whose `lease_expires_at < now()`. | Concurrency / DB lead |
| OQ-5 | `max_attempts` and back-off parameters (base, cap, jitter). | e.g. base 1s, factor 2, cap 5–10 min, full jitter, `max_attempts` ≈ 5–8; then `dead`. | Delivery-semantics lead |
| OQ-6 | Throttled vs transient handling — do they share the retry path or does throttle apply a mailbox-wide cooldown? | Throttle applies a per-mailbox cooldown (pause that mailbox), distinct from per-row transient back-off. | Rate-limiting lead |
| OQ-7 | Polling cadence and empty-backlog behaviour to avoid hot-spinning the DB. | Short poll interval with back-off when the backlog is empty; or `LISTEN/NOTIFY` (stretch). | Concurrency / DB lead |
| OQ-8 | Do we need a broker (Redis/SQS/Kafka) for v1, or is table-polling sufficient? | Table-polling for v1 (per brief); document what a broker would buy at 10M+/day (per `my_notes.md` Kafka idea). | Lead |

## 11. Success criteria

The feature is considered successful when:

1. All items in §5 (functional) and §6 (non-functional) are marked ✅ in a verification run.
2. Running ≥ 5 workers against the seed and `kill -9`-ing several mid-run finishes with **every email sent exactly once** (zero duplicate provider message ids) and **no mailbox over its `hourly_limit`** — this is "the bar".
3. With one mailbox saturated at its cap, other mailboxes continue sending at full rate (no fleet-wide serialisation), verified from throughput counters.
4. The ambiguous-timeout case (~1%) produces no second accepted send, per the policy chosen in OQ-1, demonstrated by a targeted test that forces the ambiguous outcome.
5. Transient failures retry with capped exponential back-off + jitter; hard bounces and max-retry exhaustion land in `dead`; no row loops forever and none is orphaned in `sending` past its lease.
6. Graceful shutdown on `SIGTERM`/`SIGINT` releases or completes in-flight work so a restart loses and duplicates nothing; `kill -9`'d rows are reclaimed via lease expiry.
7. Observability surfaces `sent` / `retried` / `failed` / `dead` / throughput via a summary or `/metrics`, with structured per-email logs sufficient to debug a stuck row.
8. The repo stands up from scratch (DB + migrations + seed + N workers) per `README.md`, runs against a larger reviewer seed without hard-coded numbers, and ships at least one automated concurrency test proving the no-duplicate guarantee.

## 12. References

- [`index.txt`](../my_docs/index.txt) — the original Smartlead take-home brief ("The Send Worker").
- [`my_notes.md`](../my_docs/my_notes.md) — working notes on idempotency, Kafka offsets, and per-mailbox rate limiting.
- [`send_worker_design.md`](./send_worker_design.md) — companion high-level design (`DESIGN.md`): claim query, idempotency boundary, rate accounting, retry math, scale notes.
- [`send_worker_delivery_roadmap.md`](./send_worker_delivery_roadmap.md) — atomic stories grouped by phase.
- Migrations + seed script — everything needed to stand the worker up from scratch (path `_TBD_` once the repo layout is fixed).
