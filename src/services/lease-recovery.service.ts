import type { AttemptsRepository, DeliveryAttemptRecord } from '../repositories/attempts.repository.js';
import type { JobsRepository } from '../repositories/jobs.repository.js';
import { calculateRetryDelayMs } from '../utils/backoff.js';
import { decideNextJobState } from './retry.service.js';

export interface LeaseRecoveryResult {
  scanned: number;
  recoveredToRetrying: number;
  movedToDeadLetter: number;
  skipped: number;
}

function isCompletedAttemptRetryable(attempt: DeliveryAttemptRecord): boolean {
  if (
    attempt.status === 'rate_limited' ||
    attempt.status === 'timeout' ||
    attempt.status === 'unknown'
  ) {
    return true;
  }
  if (attempt.status === 'failed') {
    return (
      attempt.http_status !== null &&
      attempt.http_status >= 500 &&
      attempt.http_status < 600
    );
  }
  return false;
}

/**
 * Recovers jobs whose processing lease has expired.
 *
 * - Case A (`!latestAttempt` or `attempt_number < job.attempt_count`): Phase 1 crash;
 *   release lease to `retrying` without modifying historical attempts.
 * - Case B (`attempt_number > job.attempt_count`): Inconsistent state; skip and log.
 * - Case C (`attempt_number === job.attempt_count`):
 *   - `claimed` / `in_progress`: close attempt (`failed` / `unknown`) and transition job.
 *   - `success`: finalize job as `success`.
 *   - `failed` / `rate_limited` / `timeout` / `unknown`: reconcile job using retry
 *     classification and exponential backoff fallback (Retry-After header is not persisted).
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

      if (job.lease_attempt_number === null || job.lease_attempt_number === undefined) {
        console.error(
          `[lease-recovery] missing lease_attempt_number for job ${job.id}; skipping`,
        );
        skipped += 1;
        continue;
      }

      const expectedLeaseAttempt = job.lease_attempt_number;
      const latestAttempt = await this.attemptsRepo.findLatestAttemptByJobId(job.id);

      // Case A: Phase 1 crash (no attempt created for the current lease_attempt_number)
      if (!latestAttempt || latestAttempt.attempt_number < expectedLeaseAttempt) {
        const released = await this.jobsRepo.releaseExpiredPhase1Lease({
          jobId: job.id,
          expectedLockOwner: job.lock_owner,
          expectedLeaseAttemptNumber: expectedLeaseAttempt,
          nowIso,
        });
        if (released) {
          recoveredToRetrying += 1;
        } else {
          skipped += 1;
        }
        continue;
      }

      // Case B: Inconsistent attempt_number > expectedLeaseAttempt
      if (latestAttempt.attempt_number > expectedLeaseAttempt) {
        console.error(
          `[lease-recovery] inconsistent attempt_number (${latestAttempt.attempt_number}) > lease_attempt_number (${expectedLeaseAttempt}) for job ${job.id}; skipping`,
        );
        skipped += 1;
        continue;
      }

      // Case C1: Unfinished attempt (claimed or in_progress)
      if (latestAttempt.status === 'claimed' || latestAttempt.status === 'in_progress') {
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
          expectedLeaseAttemptNumber: expectedLeaseAttempt,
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
        continue;
      }

      // Case C2: Completed attempt (worker crashed before job finalization)
      if (latestAttempt.status === 'success') {
        const finalized = await this.jobsRepo.finalizeExpiredJobFromCompletedAttempt({
          jobId: job.id,
          expectedLockOwner: job.lock_owner,
          expectedLeaseAttemptNumber: expectedLeaseAttempt,
          nowIso,
          nextStatus: 'success',
          httpStatus: latestAttempt.http_status ?? 200,
          errorMessage: null,
          nextRetryAt: null,
        });
        if (!finalized) {
          skipped += 1;
        }
        continue;
      }

      const retryable = isCompletedAttemptRetryable(latestAttempt);
      const nextStatus = decideNextJobState(
        { attemptStatus: latestAttempt.status, retryable },
        job.attempt_count,
        job.max_attempts,
      );

      let nextRetryAt: string | null = null;
      if (nextStatus === 'retrying') {
        const delayMs = calculateRetryDelayMs({
          attemptCount: job.attempt_count,
          maxAttempts: job.max_attempts,
          now,
        });
        if (delayMs !== null) {
          nextRetryAt = new Date(now.getTime() + delayMs).toISOString();
        }
      }

      const finalized = await this.jobsRepo.finalizeExpiredJobFromCompletedAttempt({
        jobId: job.id,
        expectedLockOwner: job.lock_owner,
        expectedLeaseAttemptNumber: expectedLeaseAttempt,
        nowIso,
        nextStatus,
        httpStatus: latestAttempt.http_status,
        errorMessage: latestAttempt.error_message,
        nextRetryAt,
      });

      if (!finalized) {
        skipped += 1;
        continue;
      }

      if (nextStatus === 'retrying') {
        recoveredToRetrying += 1;
      } else if (nextStatus === 'dead_letter') {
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
