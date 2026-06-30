-- Send Worker schema (plan.md §2).
-- The status enum splits the brief's single "sending" into two states:
--   claimed   = reserved by a worker, provider NOT yet called  -> safe to retry on crash
--   in_flight = provider call has begun                        -> NOT safe to resend on crash
-- This split is the hinge of the at-most-once delivery guarantee.

CREATE TABLE IF NOT EXISTS mailboxes (
  id              BIGINT       PRIMARY KEY GENERATED ALWAYS AS IDENTITY,
  email_address   TEXT         NOT NULL,
  hourly_limit    INT          NOT NULL,
  throttled_until TIMESTAMPTZ                       -- set when the provider says "slow down"
);

CREATE TABLE IF NOT EXISTS scheduled_emails (
  id               BIGINT       PRIMARY KEY GENERATED ALWAYS AS IDENTITY,
  campaign_id      BIGINT       NOT NULL,
  mailbox_id       BIGINT       NOT NULL REFERENCES mailboxes(id),
  to_address       TEXT         NOT NULL,
  subject          TEXT         NOT NULL,
  body             TEXT         NOT NULL,
  scheduled_at     TIMESTAMPTZ  NOT NULL,           -- earliest time it may be sent
  status           TEXT         NOT NULL DEFAULT 'pending',
                   -- pending | claimed | in_flight | sent | ambiguous | dead
  attempts         INT          NOT NULL DEFAULT 0,
  next_attempt_at  TIMESTAMPTZ  NOT NULL DEFAULT now(),  -- backoff gate
  lease_expires_at TIMESTAMPTZ,                          -- crash recovery
  locked_by        TEXT,                                 -- owning worker id (observability)
  provider_message_id TEXT,                              -- set on a confirmed accept
  last_error       TEXT,
  created_at       TIMESTAMPTZ  NOT NULL DEFAULT now(),
  updated_at       TIMESTAMPTZ  NOT NULL DEFAULT now(),
  CONSTRAINT scheduled_emails_status_chk
    CHECK (status IN ('pending','claimed','in_flight','sent','ambiguous','dead'))
);

-- Claim hot path: find due, retry-ready rows for a mailbox quickly.
CREATE INDEX IF NOT EXISTS idx_scheduled_claim
  ON scheduled_emails (mailbox_id, status, next_attempt_at, scheduled_at);

-- Reaper: find expired leases.
CREATE INDEX IF NOT EXISTS idx_scheduled_lease
  ON scheduled_emails (status, lease_expires_at);

-- Live reservation count per mailbox (claimed + in_flight) for the cap math.
CREATE INDEX IF NOT EXISTS idx_scheduled_reservations
  ON scheduled_emails (mailbox_id, status);

-- Durable rolling-hour ledger: exactly one row per accepted/assumed-accepted send.
-- Narrow + insert-only-on-accept so its index never competes with lifecycle churn
-- on scheduled_emails (see docs/plan_notes.md).
CREATE TABLE IF NOT EXISTS mailbox_sends (
  id          BIGINT       PRIMARY KEY GENERATED ALWAYS AS IDENTITY,
  mailbox_id  BIGINT       NOT NULL,
  email_id    BIGINT       NOT NULL,
  sent_at     TIMESTAMPTZ  NOT NULL DEFAULT now()
);

CREATE INDEX IF NOT EXISTS idx_mailbox_sends_window
  ON mailbox_sends (mailbox_id, sent_at);

-- One mailbox_sends row per email at most: the at-most-once guarantee in the schema.
CREATE UNIQUE INDEX IF NOT EXISTS uq_mailbox_sends_email
  ON mailbox_sends (email_id);

-- Independent ground truth: the simulated provider writes here on EVERY accept
-- (including the ambiguous case). Tests assert no email_id appears twice.
CREATE TABLE IF NOT EXISTS provider_log (
  id          BIGINT       PRIMARY KEY GENERATED ALWAYS AS IDENTITY,
  email_id    BIGINT       NOT NULL,
  message_id  TEXT         NOT NULL,
  accepted_at TIMESTAMPTZ  NOT NULL DEFAULT now()
);

CREATE INDEX IF NOT EXISTS idx_provider_log_email ON provider_log (email_id);
