import type { AttemptsRepository } from '../repositories/attempts.repository.js';
import type { JobsRepository } from '../repositories/jobs.repository.js';

export interface LeaseRecoveryResult {
  scanned: number;
  recoveredToRetrying: number;
  movedToDeadLetter: number;
  skipped: number;
}

/**
 * Recovers jobs whose processing lease has expired.
 *
 * - Case A (`claimed`): Outbound HTTP request never started; safe to close attempt as `failed`
 *   and transition job to `retrying` (or `dead_letter` if max_attempts reached).
 * - Case B (`in_progress`): Outbound HTTP request may have reached the destination; mark attempt
 *   `unknown` and transition job to `retrying` (or `dead_letter`). Note: a later retry of an
 *   `in_progress` attempt can produce duplicate external delivery.
 */
export class LeaseRecoveryService {
  constructor(
    private readonly jobsRepo: JobsRepository,
    private readonly attemptsRepo: AttemptsRepository,
  ) {}

  async recoverExpiredLeases(
    now: Date = new Date(),
    batchSize = 50,
  ): Promise<LeaseRecoveryResult> {
    const nowIso = now.toISOString();
    const expiredJobs = await this.jobsRepo.findExpiredProcessingJobs(nowIso, batchSize);

    let recoveredToRetrying = 0;
    let movedToDeadLetter = 0;
    let skipped = 0;

    for (const job of expiredJobs) {
      if (!job.lock_owner) {
        skipped += 1;
        continue;
      }

      const latestAttempt = await this.attemptsRepo.findLatestAttemptByJobId(job.id);
      if (
        !latestAttempt ||
        (latestAttempt.status !== 'claimed' && latestAttempt.status !== 'in_progress')
      ) {
        skipped += 1;
        continue;
      }

      const nextStatus: 'retrying' | 'dead_letter' =
        job.attempt_count < job.max_attempts ? 'retrying' : 'dead_letter';

      const isInProgress = latestAttempt.status === 'in_progress';
      const attemptStatus = isInProgress ? 'unknown' : 'failed';
      const attemptError = isInProgress
        ? 'Consumer lease expired while outbound request was in progress'
        : 'Consumer lease expired before outbound request started';

      const recovered = await this.jobsRepo.recoverExpiredJobAndAttempt({
        jobId: job.id,
        expectedLockOwner: job.lock_owner,
        nowIso,
        nextStatus,
        attemptId: latestAttempt.id,
        attemptStatus,
        attemptError,
      });

      if (!recovered) {
        skipped += 1;
        continue;
      }

      if (nextStatus === 'retrying') {
        recoveredToRetrying += 1;
      } else {
        movedToDeadLetter += 1;
      }
    }

    return {
      scanned: expiredJobs.length,
      recoveredToRetrying,
      movedToDeadLetter,
      skipped,
    };
  }
}
