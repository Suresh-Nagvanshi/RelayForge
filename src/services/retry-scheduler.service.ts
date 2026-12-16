import type { JobsRepository } from '../repositories/jobs.repository.js';
import type { WebhookQueueMessage } from './ingestion.service.js';

export interface RetryScheduleResult {
  claimed: number;
  published: number;
  failed: number;
}

const SCHEDULE_LEASE_MS = 30_000;

export class RetrySchedulerService {
  constructor(
    private readonly jobsRepo: JobsRepository,
    private readonly queue: Queue<WebhookQueueMessage>,
  ) {}

  async scheduleDueRetries(
    now: Date = new Date(),
    batchSize = 50,
  ): Promise<RetryScheduleResult> {
    const lockOwner = crypto.randomUUID();
    const nowIso = now.toISOString();
    const leaseExpiresAt = new Date(now.getTime() + SCHEDULE_LEASE_MS).toISOString();

    const dueJobs = await this.jobsRepo.claimDueRetriesForScheduling({
      lockOwner,
      nowIso,
      leaseExpiresAt,
      limit: batchSize,
    });

    let published = 0;
    let failed = 0;

    for (const job of dueJobs) {
      try {
        await this.queue.send({ jobId: job.id });
        await this.jobsRepo.markRetryScheduled({
          jobId: job.id,
          lockOwner,
          publishedAt: new Date().toISOString(),
        });
        published += 1;
      } catch {
        failed += 1;
        try {
          await this.jobsRepo.releaseRetryScheduleLease({
            jobId: job.id,
            lockOwner,
            updatedAt: new Date().toISOString(),
          });
        } catch {
          // If releasing fails, the 30s scheduling lease will expire naturally
        }
      }
    }

    return {
      claimed: dueJobs.length,
      published,
      failed,
    };
  }
}
