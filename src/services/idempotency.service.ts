import type { JobsRepository, WebhookJobRecord } from '../repositories/jobs.repository.js';

export class IdempotencyService {
  constructor(private readonly jobsRepo: JobsRepository) {}

  async findExistingJob(
    tenantId: string,
    eventId: string,
    destinationId: string,
  ): Promise<WebhookJobRecord | null> {
    return this.jobsRepo.findJobByIdempotencyKey(tenantId, eventId, destinationId);
  }
}
