import { describe, expect, it, vi } from 'vitest';
import worker, { app, runScheduledMaintenance } from '../src/index.js';
import { AttemptsRepository } from '../src/repositories/attempts.repository.js';
import { JobsRepository } from '../src/repositories/jobs.repository.js';
import type { WebhookBindings } from '../src/routes/webhook.routes.js';
import type { WebhookQueueMessage } from '../src/services/ingestion.service.js';
import { LeaseRecoveryService } from '../src/services/lease-recovery.service.js';
import { RetrySchedulerService } from '../src/services/retry-scheduler.service.js';

const dummyEnv = {
  DB: {} as D1Database,
  WEBHOOK_QUEUE: { send: vi.fn() } as unknown as Queue<WebhookQueueMessage>,
} as WebhookBindings;

describe('Scheduled Cron Handler (Stage 5C-C-B)', () => {
  it('1, 2 & 3. invokes lease recovery before retry scheduling with the same timestamp', async () => {
    const callOrder: string[] = [];
    const timestamps: Date[] = [];
    const now = new Date('2026-12-16T12:30:00.000Z');

    const leaseRecovery = {
      recoverExpiredLeases: vi.fn(async (ts: Date, batchSize: number) => {
        callOrder.push('leaseRecovery');
        timestamps.push(ts);
        expect(batchSize).toBe(50);
        return { scanned: 1, recoveredToRetrying: 1, movedToDeadLetter: 0, skipped: 0 };
      }),
    };

    const retryScheduler = {
      scheduleDueRetries: vi.fn(async (ts: Date, batchSize: number) => {
        callOrder.push('retryScheduler');
        timestamps.push(ts);
        expect(batchSize).toBe(50);
        return { claimed: 1, published: 1, failed: 0 };
      }),
    };

    await runScheduledMaintenance(dummyEnv, now, { leaseRecovery, retryScheduler });

    expect(callOrder).toEqual(['leaseRecovery', 'retryScheduler']);
    expect(timestamps).toEqual([now, now]);
  });

  it('4. failure in lease recovery does not prevent retry scheduling and propagates error', async () => {
    const now = new Date('2026-12-16T12:30:00.000Z');
    const leaseRecovery = {
      recoverExpiredLeases: vi.fn(async () => {
        throw new Error('D1 timeout');
      }),
    };
    const retryScheduler = {
      scheduleDueRetries: vi.fn(async () => ({ claimed: 1, published: 1, failed: 0 })),
    };

    await expect(
      runScheduledMaintenance(dummyEnv, now, { leaseRecovery, retryScheduler }),
    ).rejects.toThrow('Lease recovery failed: D1 timeout');

    expect(retryScheduler.scheduleDueRetries).toHaveBeenCalledTimes(1);
  });

  it('5. failure in retry scheduling is propagated', async () => {
    const now = new Date('2026-12-16T12:30:00.000Z');
    const leaseRecovery = {
      recoverExpiredLeases: vi.fn(async () => ({
        scanned: 0,
        recoveredToRetrying: 0,
        movedToDeadLetter: 0,
        skipped: 0,
      })),
    };
    const retryScheduler = {
      scheduleDueRetries: vi.fn(async () => {
        throw new Error('Queue unavailable');
      }),
    };

    await expect(
      runScheduledMaintenance(dummyEnv, now, { leaseRecovery, retryScheduler }),
    ).rejects.toThrow('Retry scheduling failed: Queue unavailable');
  });

  it('6. both failures are reported in AggregateError', async () => {
    const now = new Date('2026-12-16T12:30:00.000Z');
    const leaseRecovery = {
      recoverExpiredLeases: vi.fn(async () => {
        throw new Error('Recovery boom');
      }),
    };
    const retryScheduler = {
      scheduleDueRetries: vi.fn(async () => {
        throw new Error('Scheduler boom');
      }),
    };

    try {
      await runScheduledMaintenance(dummyEnv, now, { leaseRecovery, retryScheduler });
      expect.unreachable('Expected AggregateError');
    } catch (err) {
      expect(err).toBeInstanceOf(AggregateError);
      const agg = err as AggregateError;
      expect(agg.errors).toHaveLength(2);
      expect(agg.message).toContain('Recovery boom');
      expect(agg.message).toContain('Scheduler boom');
    }
  });

  it('7. empty recovery and scheduling results complete cleanly', async () => {
    const now = new Date('2026-12-16T12:30:00.000Z');
    const leaseRecovery = {
      recoverExpiredLeases: vi.fn(async () => ({
        scanned: 0,
        recoveredToRetrying: 0,
        movedToDeadLetter: 0,
        skipped: 0,
      })),
    };
    const retryScheduler = {
      scheduleDueRetries: vi.fn(async () => ({ claimed: 0, published: 0, failed: 0 })),
    };

    await expect(
      runScheduledMaintenance(dummyEnv, now, { leaseRecovery, retryScheduler }),
    ).resolves.toBeUndefined();
  });

  it('8. preserves existing app, fetch, queue, and scheduled exports', () => {
    expect(app).toBeDefined();
    expect(typeof worker.fetch).toBe('function');
    expect(typeof worker.queue).toBe('function');
    expect(typeof worker.scheduled).toBe('function');
  });

  it('9. newly recovered jobs are scheduled in the same invocation', async () => {
    const now = new Date('2026-12-16T12:30:00.000Z');
    const recoveredJobs: string[] = [];

    const leaseRecovery = {
      recoverExpiredLeases: vi.fn(async () => {
        recoveredJobs.push('job_recovered_1');
        return { scanned: 1, recoveredToRetrying: 1, movedToDeadLetter: 0, skipped: 0 };
      }),
    };
    const retryScheduler = {
      scheduleDueRetries: vi.fn(async () => {
        const count = recoveredJobs.length;
        return { claimed: count, published: count, failed: 0 };
      }),
    };

    await runScheduledMaintenance(dummyEnv, now, { leaseRecovery, retryScheduler });

    expect(leaseRecovery.recoverExpiredLeases).toHaveBeenCalledTimes(1);
    expect(retryScheduler.scheduleDueRetries).toHaveBeenCalledTimes(1);
    const result = await retryScheduler.scheduleDueRetries.mock.results[0].value;
    expect(result).toEqual({ claimed: 1, published: 1, failed: 0 });
  });

  it('10. integrates real LeaseRecoveryService and RetrySchedulerService in one Cron tick', async () => {
    const NOW = new Date('2026-12-16T12:10:00.000Z');
    const jobs = [
      {
        id: 'job_1',
        tenant_id: 'tenant_1',
        destination_id: 'dest_1',
        event_id: 'evt_1',
        event_type: 'user.signup',
        payload_json: '{}',
        status: 'processing',
        attempt_count: 1,
        max_attempts: 4,
        next_retry_at: null as string | null,
        locked_at: '2026-12-16T12:08:30.000Z' as string | null,
        lease_expires_at: '2026-12-16T12:09:00.000Z' as string | null,
        lock_owner: 'dead_worker' as string | null,
        lease_attempt_number: 1 as number | null,
        last_http_status: null as number | null,
        last_error: null as string | null,
        queue_published_at: null as string | null,
        dead_lettered_at: null as string | null,
        completed_at: null as string | null,
        updated_at: '2026-12-16T12:08:30.000Z' as string | null,
      },
    ];
    const attempts = [
      {
        id: 'att_1',
        job_id: 'job_1',
        tenant_id: 'tenant_1',
        attempt_number: 1,
        status: 'in_progress',
        error_message: null as string | null,
        started_at: '2026-12-16T12:08:31.000Z',
        completed_at: null as string | null,
      },
    ];

    const db = {
      prepare(sql: string) {
        let bound: unknown[] = [];
        const stmt = {
          bind(...args: unknown[]) {
            bound = args;
            return stmt;
          },
          async all<T>() {
            if (sql.includes("WHERE status = 'processing' AND lease_expires_at < ?")) {
              const [nowIso, limit] = bound as [string, number];
              return {
                results: jobs
                  .filter(
                    (j) =>
                      j.status === 'processing' &&
                      j.lease_expires_at !== null &&
                      j.lease_expires_at < nowIso,
                  )
                  .slice(0, limit) as unknown as T[],
              };
            }
            if (sql.includes("WHERE status = 'retrying'") && sql.includes('RETURNING')) {
              const [lockedAt, leaseExpiresAt, lockOwner, updatedAt, nowIso, , limit] = bound as [
                string,
                string,
                string,
                string,
                string,
                string,
                number,
              ];
              const eligible = jobs
                .filter(
                  (j) =>
                    j.status === 'retrying' &&
                    (j.next_retry_at === null || j.next_retry_at <= nowIso) &&
                    j.attempt_count < j.max_attempts &&
                    (j.lease_expires_at === null || j.lease_expires_at < nowIso),
                )
                .slice(0, limit);
              for (const j of eligible) {
                j.locked_at = lockedAt;
                j.lease_expires_at = leaseExpiresAt;
                j.lock_owner = lockOwner;
                j.updated_at = updatedAt;
              }
              return { results: eligible as unknown as T[] };
            }
            return { results: [] as T[] };
          },
          async first<T>() {
            if (sql.includes('FROM delivery_attempts') && sql.includes('ORDER BY attempt_number DESC')) {
              const [jobId] = bound as [string];
              const matching = attempts
                .filter((a) => a.job_id === jobId)
                .sort((a, b) => b.attempt_number - a.attempt_number);
              return (matching[0] ?? null) as T | null;
            }
            return null;
          },
          async run() {
            if (sql.includes('UPDATE webhook_jobs') && sql.includes('AND lock_owner = ?') && sql.includes('dead_lettered_at')) {
              const [nextStatus, deadLetteredAt, completedAt, updatedAt, jobId, expectedLockOwner, expectedLeaseAttemptNumber, nowIso] =
                bound as [string, string | null, string | null, string, string, string, number, string];
              const job = jobs.find(
                (j) =>
                  j.id === jobId &&
                  j.status === 'processing' &&
                  j.lock_owner === expectedLockOwner &&
                  j.lease_attempt_number === expectedLeaseAttemptNumber &&
                  j.lease_expires_at !== null &&
                  j.lease_expires_at < nowIso,
              );
              if (!job) return { meta: { changes: 0 } };
              job.status = nextStatus;
              job.locked_at = null;
              job.lease_expires_at = null;
              job.lock_owner = null;
              job.lease_attempt_number = null;
              job.dead_lettered_at = job.dead_lettered_at ?? deadLetteredAt;
              job.completed_at = job.completed_at ?? completedAt;
              job.updated_at = updatedAt;
              return { meta: { changes: 1 } };
            }
            if (sql.includes('UPDATE delivery_attempts') && sql.includes('AND EXISTS')) {
              const [attemptStatus, attemptError, completedAt, attemptId, jobId, , nextStatus] =
                bound as [string, string, string, string, string, string, string];
              const job = jobs.find(
                (j) => j.id === jobId && j.status === nextStatus && j.lock_owner === null,
              );
              if (!job) return { meta: { changes: 0 } };
              const att = attempts.find((a) => a.id === attemptId && a.job_id === jobId);
              if (!att) return { meta: { changes: 0 } };
              att.status = attemptStatus;
              att.error_message = attemptError;
              att.completed_at = completedAt;
              return { meta: { changes: 1 } };
            }
            if (sql.includes('SET queue_published_at = ?')) {
              const [publishedAt, updatedAt, jobId, lockOwner] = bound as [
                string,
                string,
                string,
                string,
              ];
              const job = jobs.find(
                (j) => j.id === jobId && j.status === 'retrying' && j.lock_owner === lockOwner,
              );
              if (!job) return { meta: { changes: 0 } };
              job.queue_published_at = publishedAt;
              job.locked_at = null;
              job.lease_expires_at = null;
              job.lock_owner = null;
              job.updated_at = updatedAt;
              return { meta: { changes: 1 } };
            }
            return { meta: { changes: 0 } };
          },
        };
        return stmt;
      },
      async batch(stmts: Array<{ run: () => Promise<{ meta: { changes: number } }> }>) {
        const results = [];
        for (const s of stmts) {
          results.push(await s.run());
        }
        return results;
      },
    } as unknown as D1Database;

    const queueSend = vi.fn(async () => {});
    const queue = { send: queueSend } as unknown as Queue<WebhookQueueMessage>;
    const jobsRepo = new JobsRepository(db);
    const attemptsRepo = new AttemptsRepository(db);

    await runScheduledMaintenance({ DB: db, WEBHOOK_QUEUE: queue } as WebhookBindings, NOW, {
      leaseRecovery: new LeaseRecoveryService(jobsRepo, attemptsRepo),
      retryScheduler: new RetrySchedulerService(jobsRepo, queue),
    });

    expect(attempts).toHaveLength(1);
    expect(attempts[0].status).toBe('unknown');
    expect(jobs[0].status).toBe('retrying');
    expect(jobs[0].lock_owner).toBeNull();
    expect(jobs[0].lease_expires_at).toBeNull();
    expect(jobs[0].next_retry_at).toBeNull();
    expect(jobs[0].attempt_count).toBe(1);
    expect(jobs[0].queue_published_at).not.toBeNull();
    expect(queueSend).toHaveBeenCalledTimes(1);
    expect(queueSend).toHaveBeenCalledWith({ jobId: 'job_1' });
  });
});
