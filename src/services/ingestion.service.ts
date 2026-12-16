import type { DispatchWebhookInput } from '../middleware/validation.js';
import type { JobsRepository } from '../repositories/jobs.repository.js';
import type { IdempotencyService } from './idempotency.service.js';

export interface WebhookQueueMessage {
  jobId: string;
}

export interface DispatchResult {
  status: 'queued';
  jobId: string;
  deduplicated: boolean;
}

export class DestinationNotFoundError extends Error {
  constructor(message = 'Destination not found for tenant') {
    super(message);
    this.name = 'DestinationNotFoundError';
  }
}

export class QueuePublishError extends Error {
  constructor(
    public readonly jobId: string,
    message = 'Failed to publish job to queue',
  ) {
    super(message);
    this.name = 'QueuePublishError';
  }
}

function isUniqueConstraintError(err: unknown): boolean {
  return err instanceof Error && /UNIQUE constraint failed/i.test(err.message);
}

export class IngestionService {
  constructor(
    private readonly jobsRepo: JobsRepository,
    private readonly idempotency: IdempotencyService,
    private readonly queue: Queue<WebhookQueueMessage>,
  ) {}

  private async publishAndMark(jobId: string): Promise<void> {
    try {
      await this.queue.send({ jobId });
    } catch {
      throw new QueuePublishError(jobId);
    }
    await this.jobsRepo.markQueuePublished(jobId, new Date().toISOString());
  }

  private async recoverExistingJob(existing: {
    id: string;
    queue_published_at: string | null;
  }): Promise<DispatchResult> {
    if (existing.queue_published_at === null) {
      await this.publishAndMark(existing.id);
    }
    return {
      status: 'queued',
      jobId: existing.id,
      deduplicated: true,
    };
  }

  async dispatch(tenantId: string, input: DispatchWebhookInput): Promise<DispatchResult> {
    const destination = await this.jobsRepo.findDestinationByTenantAndUrl(
      tenantId,
      input.destinationUrl,
    );
    if (!destination) {
      throw new DestinationNotFoundError();
    }

    const existing = await this.idempotency.findExistingJob(
      tenantId,
      input.eventId,
      destination.id,
    );
    if (existing) {
      return this.recoverExistingJob(existing);
    }

    const jobId = crypto.randomUUID();
    let created = false;
    try {
      created = await this.jobsRepo.createJob({
        id: jobId,
        tenantId,
        destinationId: destination.id,
        eventId: input.eventId,
        eventType: input.eventType,
        payloadJson: JSON.stringify(input.payload),
        maxAttempts: destination.max_attempts ?? 4,
      });
    } catch (err) {
      if (!isUniqueConstraintError(err)) {
        throw err;
      }
      created = false;
    }

    if (!created) {
      const raced = await this.idempotency.findExistingJob(
        tenantId,
        input.eventId,
        destination.id,
      );
      if (raced) {
        return this.recoverExistingJob(raced);
      }
    }

    await this.publishAndMark(jobId);

    return {
      status: 'queued',
      jobId,
      deduplicated: false,
    };
  }
}
