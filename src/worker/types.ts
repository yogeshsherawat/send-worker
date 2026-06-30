/** A row this worker has exclusively claimed and may now send. */
export interface ClaimedEmail {
  id: number;
  mailboxId: number;
  campaignId: number;
  toAddress: string;
  subject: string;
  body: string;
  attempts: number;
}
