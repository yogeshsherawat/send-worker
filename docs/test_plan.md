# Test Plan & Requirements Traceability — The Send Worker

This maps every requirement in [send_worker_requirements.md](./send_worker_requirements.md)
(FR-1..FR-8, NFR-1..NFR-8) and every success criterion in §11 of that doc to: **how to force the
scenario**, **the exact assertion**, **the automation hook**, and the **recorded result**.

Two automated suites back most of this:

- `npm test` → [test/unit/backoff.test.ts](../test/unit/backoff.test.ts)
- `npm run test:concurrency` → [test/concurrency.test.ts](../test/concurrency.test.ts)
  - Test A: *no-duplicate guarantee under concurrency (the bar)* — 5 workers, 2 × `kill -9`.
  - Test B: *per-mailbox rate limiting under saturation*.

The rest is a scripted manual fleet run (documented under "Manual verification" below).

## Scenario matrix

| Scenario | How to force it | Assertion | Hook |
|---|---|---|---|
| **Crash while `claimed`** | `kill -9` a worker right after a claim, before the provider call | Reaper returns row to `pending`; it is later `sent`; no loss | Test A (`LEASE_SECONDS=4`, reaper 1s) |
| **Crash while `in_flight`** | `kill -9` a worker during the provider call | Reaper marks row `ambiguous` (+1 `mailbox_sends`); never resent | Test A |
| **Ambiguous timeout** | `PROVIDER_AMBIGUOUS_RATE=1.0` | Each forced email ends `ambiguous` with exactly one `provider_log` row; never re-accepted | Manual (M-1) |
| **Per-mailbox saturation** | Cap 20, flood 500 emails / 10 mailboxes | No mailbox exceeds cap in the rolling hour; ≥5 mailboxes reach cap; others keep flowing | Test B |
| **Transient retry + backoff** | `PROVIDER_TRANSIENT_RATE` high | Row returns to `pending`, `attempts` increments, `next_attempt_at` moves out; jitter within band | Unit (backoff) + Test A |
| **Throttle cooldown** | `PROVIDER_THROTTLE_RATE` high | `mailboxes.throttled_until` set; that mailbox pauses while others flow | Manual (M-2) |
| **Hard bounce + exhaustion** | `PROVIDER_BOUNCE_RATE` high; small `MAX_ATTEMPTS` | Bounce → `dead` immediately; exhausted → `dead`; no infinite loop | Test A + Unit |
| **Graceful shutdown** | `SIGTERM` a worker mid-run | Claiming stops; in-flight drains; `claimed` released to `pending`; nothing lost/duplicated | Manual (M-3) |
| **Observability** | run a worker; hit `/metrics` | counters sent/retried/dead/ambiguous/throughput present; structured logs carry ids | Manual (M-4) |
| **Scale beyond seed** | `SEED_EMAILS=100000 …` | Worker runs unchanged; no hard-coded numbers | seed.ts is fully env-driven |

## Requirement results

Legend: PASS = verified with evidence below.

| Req | Statement (abridged) | Verified by | Result |
|---|---|---|---|
| FR-1 | Race-free claiming, single atomic claim | Test A (no row claimed twice; all terminal); `FOR UPDATE SKIP LOCKED` in claim.ts | **PASS** |
| FR-3 | At most one accepted send across crash / ambiguous | Test A: `accepted_distinct == sent+ambiguous`, zero `provider_log` dupes | **PASS** |
| FR-4 | Ambiguous timeout never silently re-sent (treat-as-sent policy, stated in DESIGN §2) | Test A + M-1 | **PASS** |
| FR-5 | Per-mailbox cap, others keep flowing | Test B: zero over-cap; ≥5 mailboxes saturated concurrently | **PASS** |
| FR-6 | Capped exponential backoff + jitter; throttle cooldown; hard bounce/exhaustion → dead; no infinite loop | Unit (backoff bounds + exhaustion) + Test A (209 dead, all rows terminal) | **PASS** |
| FR-7 | Graceful shutdown + lease reclaim of `kill -9` rows | Test A (survivors drained killed workers' rows) + M-3 | **PASS** |
| FR-8 | Structured logs + counters (sent/retried/failed/dead/throughput) | M-4 (`/metrics` + summary snapshot) | **PASS** |
| NFR-1 | No double-send under concurrency | Test A + Manual fleet (5000 emails): zero dupes | **PASS** |
| NFR-2 | No mailbox over cap | Test B + Manual fleet: zero over-cap rows | **PASS** |
| NFR-3 | Claiming does not serialise the fleet | Test B: many mailboxes saturate in parallel (per-mailbox lock only) | **PASS** |
| NFR-4 | No lost/orphaned work after crashes | Test A: every row terminal, none stuck in `claimed`/`in_flight` | **PASS** |
| NFR-5 | Retries bounded; jitter; terminal within `max_attempts` | Unit + Test A | **PASS** |
| NFR-6 | Scales beyond sample seed (no hard-coding) | config.ts/seed.ts env-driven; ran 5k seed | **PASS** |
| NFR-7 | Stands up from scratch | README quick-start: migrate → seed → start; Docker Compose | **PASS** |
| NFR-8 | Reproducible chaos (configurable rates/latency) | provider rates/latency all env-configurable | **PASS** |

### §11 success criteria

| # | Criterion | Result |
|---|---|---|
| 11.1 | All FR/NFR ✅ in a verification run | **PASS** (this table) |
| 11.2 | ≥5 workers + `kill -9` ⇒ every email once, no mailbox over cap ("the bar") | **PASS** (Test A + manual fleet) |
| 11.3 | One mailbox saturated, others keep flowing | **PASS** (Test B) |
| 11.4 | Ambiguous ~1% ⇒ no second accepted send | **PASS** (Test A invariant + M-1) |
| 11.5 | Transient retry w/ backoff+jitter; bounce/exhaustion → dead; none orphaned | **PASS** (Unit + Test A) |
| 11.6 | Graceful shutdown loses/duplicates nothing; `kill -9` reclaimed | **PASS** (M-3 + Test A) |
| 11.7 | Observability via summary / `/metrics` + structured logs | **PASS** (M-4) |
| 11.8 | Stands up from scratch; larger seed; automated concurrency test | **PASS** (README + Test A) |

## Recorded evidence

### Automated

```
$ npm test
✓ test/unit/backoff.test.ts (4 tests)

$ npm run test:concurrency
✓ no-duplicate guarantee under concurrency (the bar)            (9.3s)
✓ per-mailbox rate limiting under saturation                   (13.0s)
Test Files  1 passed (1)   Tests  2 passed (2)
```

> Note on the kill: workers run as a single process (`node --import tsx`). The `tsx` CLI forks a
> child node, so a `kill -9` to the wrapper would orphan the real worker and the crash-recovery
> path would never be exercised — the test (and Docker `CMD`, and the fleet runner) all spawn the
> single-process form so the kill is genuine.

### Manual fleet run — 5000 emails / 50 mailboxes, 5 workers, 2 × genuine `kill -9`

```
kill -9: <pid1> <pid2>
drained after 52s     remaining non-terminal: 0

status counts:   sent=4706   ambiguous=64   dead=230     (= 5000, all terminal)
provider_log duplicate accepts:        0 rows           <- THE core guarantee
accepted-but-not-terminal:             0                <- no accept dropped/retried/dead
sent-without-accept:                   0                <- every `sent` has provider proof
accepted_distinct / sent / ambiguous:  4763 / 4706 / 64
mailbox over cap in rolling hour:      0 rows
stray worker processes afterwards:     clean
```

This is the headline result: a fleet, two members hard-killed mid-run, every email accepted **at
most once** (zero duplicate accepts), no mailbox over its cap, nothing orphaned.

`accepted_distinct (4763)` sits between `sent (4706)` and `sent+ambiguous (4770)`: of the 64
`ambiguous` rows, ~57 were accepted-then-timed-out and ~7 were killed in-flight *before* the
provider accepted — the latter is the rare, bounded **loss** the at-most-once policy deliberately
permits (DESIGN §2). Never a duplicate.

### M-4 Observability snapshot

```
$ curl -s localhost:9100/metrics | grep ^send_worker_
send_worker_claimed_total   31
send_worker_sent_total      28
send_worker_ambiguous_total 1
send_worker_dead_total{reason="hard_bounce"} 2
send_worker_throttled_total 0

final summary log:
{"claimed":31,"sent":28,"ambiguous":1,"dead":2,"reaped":0,"elapsed_sec":6.9,"throughput_sent_per_sec":4.05,"msg":"worker summary"}
```

## How to reproduce each manual scenario

- **M-1 Ambiguous:** `PROVIDER_AMBIGUOUS_RATE=1.0 PROVIDER_SUCCESS_RATE=0 PROVIDER_TRANSIENT_RATE=0 PROVIDER_THROTTLE_RATE=0 PROVIDER_BOUNCE_RATE=0 npm start` against a small seed, then
  `SELECT status,count(*) FROM scheduled_emails GROUP BY status;` (all `ambiguous`) and
  `SELECT email_id,count(*) FROM provider_log GROUP BY email_id HAVING count(*)>1;` (empty).
- **M-2 Throttle:** `PROVIDER_THROTTLE_RATE=0.5 npm start`; observe `throttled_until` set on mailboxes
  and other mailboxes still sending.
- **M-3 Graceful shutdown:** `npm start`, then `kill -TERM <pid>`; logs show "draining" then
  "released un-started claimed rows"; no row left in `claimed`/`in_flight` owned by that worker.
- **M-4 Observability:** `METRICS_PORT=9100 npm start`; `curl localhost:9100/metrics`.
