import { pool, closePool } from './db/pool.js';
import { config } from './config.js';
import { logger } from './logger.js';

/**
 * Seeds mailboxes, campaigns (implicit via campaign_id), and pending emails.
 * All counts come from config (env), so a larger reviewer seed works without code changes.
 */
async function seed(): Promise<void> {
  const { mailboxes, campaigns, emails, dueRatio, hourlyLimitMin, hourlyLimitMax, reset } =
    config.seed;

  if (reset) {
    await pool.query('TRUNCATE scheduled_emails, mailbox_sends, provider_log, mailboxes RESTART IDENTITY CASCADE');
    logger.info('tables truncated');
  }

  // Mailboxes with randomised hourly limits in [min, max].
  const mbValues: string[] = [];
  const mbParams: unknown[] = [];
  for (let i = 0; i < mailboxes; i++) {
    const limit =
      hourlyLimitMin + Math.floor(Math.random() * (hourlyLimitMax - hourlyLimitMin + 1));
    mbParams.push(`mailbox${i + 1}@sender.example`, limit);
    mbValues.push(`($${mbParams.length - 1}, $${mbParams.length})`);
  }
  const mbResult = await pool.query<{ id: string }>(
    `INSERT INTO mailboxes (email_address, hourly_limit) VALUES ${mbValues.join(',')} RETURNING id`,
    mbParams,
  );
  const mailboxIds = mbResult.rows.map((r) => Number(r.id));
  logger.info({ count: mailboxIds.length }, 'mailboxes seeded');

  // Emails inserted in batches to keep parameter counts under Postgres' limit.
  const BATCH = 1000;
  let inserted = 0;
  while (inserted < emails) {
    const thisBatch = Math.min(BATCH, emails - inserted);
    const values: string[] = [];
    const params: unknown[] = [];
    for (let i = 0; i < thisBatch; i++) {
      const n = inserted + i;
      const mailboxId = mailboxIds[n % mailboxIds.length];
      const campaignId = (n % campaigns) + 1;
      const due = Math.random() < dueRatio;
      // due rows: scheduled in the past; not-due rows: a few minutes out.
      const scheduledOffsetSec = due
        ? -Math.floor(Math.random() * 3600)
        : Math.floor(Math.random() * 600) + 1;
      params.push(
        campaignId,
        mailboxId,
        `lead${n}@recipient.example`,
        `Subject line ${n}`,
        `Hello from campaign ${campaignId}, message ${n}.`,
        `${scheduledOffsetSec} seconds`,
      );
      const base = params.length - 6;
      values.push(
        `($${base + 1}, $${base + 2}, $${base + 3}, $${base + 4}, $${base + 5}, now() + $${base + 6}::interval)`,
      );
    }
    await pool.query(
      `INSERT INTO scheduled_emails
         (campaign_id, mailbox_id, to_address, subject, body, scheduled_at)
       VALUES ${values.join(',')}`,
      params,
    );
    inserted += thisBatch;
    logger.debug({ inserted }, 'email batch inserted');
  }

  logger.info(
    { emails: inserted, mailboxes: mailboxIds.length, campaigns, dueRatio },
    'seed complete',
  );
}

seed()
  .then(() => closePool())
  .catch(async (err) => {
    logger.error({ err }, 'seed failed');
    await closePool();
    process.exit(1);
  });
