export interface DestinationRecord {
  id: string;
  tenant_id: string;
  url: string;
  normalized_hostname: string;
  max_attempts: number;
  is_active: number;
}

export interface WebhookJobRecord {
  id: string;
  tenant_id: string;
  destination_id: string;
  event_id: string;
  status: string;
  queue_published_at: string | null;
}

export interface CreateJobParams {
  id: string;
  tenantId: string;
  destinationId: string;
  eventId: string;
  eventType: string;
  payloadJson: string;
  maxAttempts?: number;
}

export class JobsRepository {
  constructor(private readonly db: D1Database) {}

  async findDestinationByTenantAndUrl(
    tenantId: string,
    url: string,
  ): Promise<DestinationRecord | null> {
    return this.db
      .prepare(
        `SELECT id, tenant_id, url, normalized_hostname, max_attempts, is_active
         FROM webhook_destinations
         WHERE tenant_id = ? AND url = ? AND is_active = 1
         LIMIT 1`,
      )
      .bind(tenantId, url)
      .first<DestinationRecord>();
  }

  async findJobByIdempotencyKey(
    tenantId: string,
    eventId: string,
    destinationId: string,
  ): Promise<WebhookJobRecord | null> {
    return this.db
      .prepare(
        `SELECT id, tenant_id, destination_id, event_id, status, queue_published_at
         FROM webhook_jobs
         WHERE tenant_id = ? AND event_id = ? AND destination_id = ?
         LIMIT 1`,
      )
      .bind(tenantId, eventId, destinationId)
      .first<WebhookJobRecord>();
  }

  async createJob(params: CreateJobParams): Promise<boolean> {
    const result = await this.db
      .prepare(
        `INSERT INTO webhook_jobs (
           id, tenant_id, destination_id, event_id, event_type,
           payload_json, status, attempt_count, max_attempts, queue_published_at
         )
         VALUES (?, ?, ?, ?, ?, ?, 'queued', 0, ?, NULL)
         ON CONFLICT (tenant_id, event_id, destination_id) DO NOTHING`,
      )
      .bind(
        params.id,
        params.tenantId,
        params.destinationId,
        params.eventId,
        params.eventType,
        params.payloadJson,
        params.maxAttempts ?? 4,
      )
      .run();

    return (result.meta?.changes ?? 0) > 0;
  }

  async markQueuePublished(jobId: string, publishedAt: string): Promise<void> {
    await this.db
      .prepare(
        `UPDATE webhook_jobs
         SET queue_published_at = ?, updated_at = ?
         WHERE id = ?`,
      )
      .bind(publishedAt, publishedAt, jobId)
      .run();
  }
}
