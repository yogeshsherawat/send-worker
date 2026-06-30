# The Send Worker

A Take-Home Challenge — Smartlead.ai Engineering

**Role:** Senior Backend Engineer  **Time:** ~5–6 hours  **Stack:** Your choice (backend only)

## 1. The Brief

Smartlead sends cold-outreach email at scale on behalf of 100,000+ businesses. Every message is dispatched from a specific mailbox (a connected sending account), belongs to a campaign, and is scheduled for a moment in time. Two properties matter more than almost anything else:

### 1 · Never send twice

A duplicate send burns sender reputation, irritates the recipient, and erodes the trust our customers place in us. Sending an email exactly once, even when things go wrong, is non-negotiable.

### 2 · Respect the limits

Every mailbox has a sending cap. Blowing past it is the fastest way to land in spam. Throughput has to be paced per mailbox without grinding the whole fleet to a halt.

The system runs as a fleet: many worker processes, across many machines, draining the same backlog at once. Processes crash. The upstream email provider is slow and occasionally lies: it sometimes times out after it has already accepted a message. Your job is to build the piece that turns scheduled emails into real sends, and to make it correct in the face of all of that.

### What We're Actually Assessing

We care about correctness under concurrency, your reasoning about idempotency and delivery semantics, sane failure handling, and clear trade-offs — not feature count or polish.

A small, correct, well-explained worker beats a large, shaky one every single time. This challenge is deliberately under-specified in places; the decisions you make and how you justify them are the point.

Treat this as a half-day, time-boxed exercise. Don't gold-plate. If you run out of time, stop and tell us what you'd do next. That's a strong signal, not a weak one. You'll walk us through this code live in the next stage.

## 2. The Problem Setup

You're given (or you create) a SQL table of scheduled emails. Build a worker that claims due emails and sends them through a provider, such that running many copies of your worker at once never double-sends and never pushes a mailbox past its hourly limit.

### The Data Model

Adapt freely. Add whatever columns your design needs (lease/lock fields, an idempotency key, timestamps, last error, etc.). This is a sketch, not a spec to implement verbatim.

```
scheduled_emails
  id              -- primary key
  campaign_id     -- which campaign this belongs to
  mailbox_id      -- the sending account it goes out from
  to_address
  subject
  body
  scheduled_at    -- earliest time it may be sent
  status          -- pending | sending | sent | failed | dead
  attempts        -- retry counter
  -- plus lease / idempotency / timestamp columns as you see fit

mailboxes
  id
  email_address
  hourly_limit    -- max sends per rolling hour, e.g. 50
```

### The Seed

Ship a seed script that creates roughly 10,000 pending emails across about 10 campaigns and 50 mailboxes, most of them due now. We'll also run your worker against a larger seed of our own, so don't hard-code to these numbers.

### The Concurrency Model

Assume N copies of your worker run simultaneously and share one database, and we'll start several. There is no external queue or broker unless you choose to add one. We will also kill workers mid-run to see how your system recovers.

## 3. The Email Provider

Real SMTP providers are slow and imperfect, and that's where the interesting failure modes live. Simulate one with a single `send(message)` function (or tiny HTTP stub) whose behaviour roughly matches the table below. Make the rates and latency configurable so you (and we) can dial up the chaos.

| Outcome | Rate | Your Worker Must Handle |
| --- | --- | --- |
| Success | ~80% | Returns a provider message ID after ~50–250 ms of latency. |
| Transient | ~12% | Throws / returns a retryable error (timeout, 5xx). Should be retried later. |
| Throttled | ~5% | A "slow down" signal for that mailbox. Back off; don't hammer it. |
| Hard bounce | ~3% | Permanent failure (bad recipient). Must not be retried; dead-letter it. |
| Ambiguous | ~1% | The message is accepted, but the call times out before you get the ack. This is the case that makes idempotency genuinely interesting. |

### PREFER SOMETHING REAL? GO AHEAD.

If you'd rather wire a real SMTP sandbox (Mailpit, MailHog, or an Ethereal test account), that's completely fine and we'll happily review it. Just keep it local/free and never send to real third-party inboxes. The simulated provider is the lower-effort path and lets you spend your hours on the pipeline, which is what we're grading.

Why this matters: the ambiguous-timeout and the duplicate-claim races are the whole game. A naïve `SELECT … WHERE status='pending'` followed by an `UPDATE` will double-send under load. Show us you see it, and that you've closed it.

## 4. What to Build

### Core Requirements (Must Do)

Six requirements. Each one has an implied acceptance test: we'll run several workers against a seed, kill some mid-run, and check the totals.

1. **Safe claiming under concurrency** — Multiple workers draw from the same backlog without ever processing the same email twice. Mind the classic SELECT-then-UPDATE race.
2. **Exactly-once visible delivery** — A scheduled email results in at most one accepted send, even if a worker crashes mid-flight or the provider returns the ambiguous timeout. State your idempotency strategy explicitly and make it defensible.
3. **Per-mailbox rate limiting** — Never exceed a mailbox's hourly_limit. When one mailbox is at its cap, its remaining emails wait while other mailboxes keep flowing.
4. **Retries with backoff** — Retry transient failures with capped exponential backoff + jitter. Park permanently-failed or max-retried emails in a dead state. Never loop forever.
5. **Graceful shutdown** — On SIGTERM / SIGINT, stop cleanly: finish or safely release in-flight work so nothing is lost or duplicated when the worker restarts.
6. **Observability** — Emit structured logs and a few counters: sent, retried, failed, dead, throughput. A printed summary or a `/metrics` endpoint is plenty.

### The Bar

If your worker can be run as several processes against our seed, survive a few of them being `kill -9`'d, and finish with every email sent exactly once and no mailbox over its cap, you've nailed the core. Everything past that is bonus.

### Stretch Goals (only if time allows — pick what interests you)

- Fairness: stop one large campaign from starving the others (round-robin or weighted scheduling).
- Global throughput ceiling via a token bucket, independent of the per-mailbox caps.
- Circuit breaker / adaptive back-pressure when the provider is degraded.
- A real queue (Redis / SQS / Kafka) instead of polling the table, and explain what it buys you.
- End-to-end idempotency that fully survives the provider's ambiguous-timeout case.
- One-command run: Docker Compose bringing up the DB and N workers together.

### Out of Scope — Please Don't Build

- Any UI or frontend.
- Authentication, user accounts, or OAuth mailbox connection.
- Real deliverability, DKIM/SPF, warmup, or inbox-placement logic.
- Production hardening, exhaustive configuration, or gold-plating of any kind.

## 5. Ground Rules

| Topic | Rule |
| --- | --- |
| Language & framework | We prefer Node.js / TypeScript, but Go, Python, Java, Rust, or anything else is fine. Use what makes you fast and what you can defend. |
| Datastore | A SQL database is required (Postgres recommended; MySQL fine). The interesting concurrency primitives live here. |
| Cost | No paid tools or services. Everything must run locally or on a free tier. |
| Comments | Comment where it helps a reviewer; we read the code. |
| AI tooling | Use it if you like, but you must understand and defend every line in the live review. |

## 6. Deliverables

Submit a Git repository (or a zip). The DESIGN.md is the part we read most closely — it's the opening move of your live review.

Submission: share a repo link (or zip) with your Talent contact. If your repo is private, add the reviewer we've named in your email thread.

- Source code, schema/migrations, and a seed script: everything needed to stand the worker up from scratch.
- README.md: what you built, how to run it locally (including how to start N workers), and how to reproduce the no-duplicate and rate-limit behaviour.
- DESIGN.md — answer these directly and honestly:

  - How does claiming stay race-free under N workers, and what is the database actually doing for you?
  - What's your delivery guarantee, and how do you achieve it? How do you handle the ambiguous provider timeout?
  - How do you enforce per-mailbox limits without serialising the whole fleet?
  - What's your retry, backoff, and dead-letter policy?
  - What did you deliberately cut, and what would you change to handle 10M+ sends/day across many machines?

- At least one test that demonstrates the no-duplicate guarantee under concurrency (even a scripted "run 5 workers, assert counts" check is great).
- A short note on time spent and anything left unfinished.

## 7. Evaluation Rubric

| Focus Area | What Strong Looks Like |
| --- | --- |
| Correctness under concurrency | No duplicate sends, no lost work, caps respected, even when workers are killed mid-run. |
| Idempotency & delivery semantics | A clear, defensible guarantee that handles crashes and the ambiguous-ack case. |
| Concurrency & locking | A sound claiming strategy; you understand the race it prevents and the trade-offs you took. |
| Failure handling | Sensible retries, backoff with jitter, dead-lettering; no infinite loops, no orphaned rows. |
| Rate limiting & back-pressure | Per-mailbox caps enforced without starving other mailboxes. |
| Code clarity & tests | Readable and well-structured, with a test that proves the core guarantee. |
| Observability | Enough logs and metrics to see what the worker is doing and to debug it. |
| Trade-offs & communication | DESIGN.md is honest about choices, limits, and what real scale would demand. |

### What Happens Next: The Live Session

In the Technical Deep Dive & Code Review (75 min) you'll walk us through this code, then we'll extend it together and design it for scale: swapping the datastore or adding a broker, pushing to multiple regions, tightening the delivery guarantee, and reasoning about observability at volume.

Come ready to defend your decisions and to change them when challenged. The candidates who do best treat DESIGN.md as the start of that conversation.

Questions along the way? Your Talent contact is always happy to help. Good luck — we're looking forward to seeing how you think.

— The Smartlead Engineering Team
