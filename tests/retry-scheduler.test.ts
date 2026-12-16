import { describe, expect, it, vi } from 'vitest';
import { JobsRepository } from '../src/repositories/jobs.repository.js';
import type { WebhookQueueMessage } from '../src/services/ingestion.service.js';
import { RetrySchedulerService } from '../src/services/retry-scheduler.service.js';

interface MockJob {
  id: string;
  tenant_id: string;
  destination_id: string;
  event_id: string;
  event_type: string;
  payload_json: string;
  status: string;
  attempt_count: number;
  max_attempts: number;
  next_retry_at: string | null;
  locked_at: string | null;
  lease_expires_at: string | null;
  lock_owner: string | null;
  last_http_status: number | null;
  last_error: string | null;
  queue_published_at: string | null;
  completed_at: string | null;
  updated_at: string | null;
}

interface MockAttempt {
  id: string;
  job_id: string;
  attempt_number: number;
  status: string;
}

function createSchedulerMockDb(jobs: MockJob[], attempts: MockAttempt[] = []) {
  function prepare(sql: string) {
    let bound: unknown[] = [];
    const stmt = {
      sql,
      bind(...args: unknown[]) {
        bound = args;
        return stmt;
      },
      async all<T>() {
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
      async run() {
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
        if (sql.includes('SET locked_at = NULL') && sql.includes("status = 'retrying'")) {
          const [updatedAt, jobId, lockOwner] = bound as [string, string, string];
          const job = jobs.find(
            (j) => j.id === jobId && j.status === 'retrying' && j.lock_owner === lockOwner,
          );
          if (!job) return { meta: { changes: 0 } };
          job.locked_at = null;
          job.lease_expires_at = null;
          job.lock_owner = null;
          job.updated_at = updatedAt;
          return { meta: { changes: 1 } };
        }
        if (sql.includes("SET status = 'processing'")) {
          const [lockedAt, leaseExpiresAt, lockOwner, updatedAt, jobId, nowCheck] = bound as [
            string,
            string,
            string,
            string,
            string,
            string,
          ];
          const job = jobs.find(
            (j) =>
              j.id === jobId &&
              j.attempt_count < j.max_attempts &&
              (j.status === 'queued' ||
                (j.status === 'retrying' &&
                  (j.next_retry_at === null || j.next_retry_at <= nowCheck))),
          );
          if (!job) return { meta: { changes: 0 } };
          job.status = 'processing';
          job.attempt_count += 1;
          job.locked_at = lockedAt;
          job.lease_expires_at = leaseExpiresAt;
          job.lock_owner = lockOwner;
          job.updated_at = updatedAt;
          return { meta: { changes: 1 } };
        }
        if (sql.includes('INSERT INTO delivery_attempts')) {
          const [attemptId, jobId, lockOwner] = bound as [string, string, string];
          const job = jobs.find(
            (j) => j.id === jobId && j.status === 'processing' && j.lock_owner === lockOwner,
          );
          if (!job) return { meta: { changes: 0 } };
          attempts.push({
            id: attemptId,
            job_id: job.id,
            attempt_number: job.attempt_count,
            status: 'claimed',
          });
          return { meta: { changes: 1 } };
        }
        return { meta: { changes: 0 } };
      },
    };
    return stmt;
  }

  return {
    prepare,
    async batch(stmts: Array<{ run: () => Promise<{ meta: { changes: number } }> }>) {
      const results = [];
      for (const s of stmts) {
        results.push(await s.run());
      }
      return results;
    },
  } as unknown as D1Database;
}

const NOW = new Date('2026-12-16T12:30:00.000Z');
const PAST = '2026-12-16T12:29:50.000Z';
const FUTURE = '2026-12-16T12:31:00.000Z';

function makeRetryingJob(overrides: Partial<MockJob> = {}): MockJob {
  return {
    id: 'job_1',
    tenant_id: 'tenant_1',
    destination_id: 'dest_1',
    event_id: 'evt_1',
    event_type: 'user.signup',
    payload_json: '{}',
    status: 'retrying',
    attempt_count: 1,
    max_attempts: 4,
    next_retry_at: PAST,
    locked_at: null,
    lease_expires_at: null,
    lock_owner: null,
    last_http_status: 503,
    last_error: 'HTTP 503',
    queue_published_at: null,
    completed_at: null,
    updated_at: PAST,
    ...overrides,
  };
}

describe('RetrySchedulerService (Stage 5C-B)', () => {
  it('1 & 7. claims and publishes due retry jobs without incrementing attempt_count', async () => {
    const jobs = [makeRetryingJob()];
    const db = createSchedulerMockDb(jobs);
    const queue = { send: vi.fn(async () => {}) } as unknown as Queue<WebhookQueueMessage>;
    const scheduler = new RetrySchedulerService(new JobsRepository(db), queue);

    const res = await scheduler.scheduleDueRetries(NOW);

    expect(res).toEqual({ claimed: 1, published: 1, failed: 0 });
    expect(queue.send).toHaveBeenCalledWith({ jobId: 'job_1' });
    expect(jobs[0].attempt_count).toBe(1);
    expect(jobs[0].lock_owner).toBeNull();
    expect(jobs[0].queue_published_at).not.toBeNull();
  });

  it('2. does not claim future retry jobs', async () => {
    const jobs = [makeRetryingJob({ next_retry_at: FUTURE })];
    const db = createSchedulerMockDb(jobs);
    const queue = { send: vi.fn() } as unknown as Queue<WebhookQueueMessage>;
    const scheduler = new RetrySchedulerService(new JobsRepository(db), queue);

    const res = await scheduler.scheduleDueRetries(NOW);

    expect(res).toEqual({ claimed: 0, published: 0, failed: 0 });
    expect(queue.send).not.toHaveBeenCalled();
  });

  it('3. claims and publishes jobs with NULL next_retry_at', async () => {
    const jobs = [makeRetryingJob({ next_retry_at: null })];
    const db = createSchedulerMockDb(jobs);
    const queue = { send: vi.fn(async () => {}) } as unknown as Queue<WebhookQueueMessage>;
    const scheduler = new RetrySchedulerService(new JobsRepository(db), queue);

    const res = await scheduler.scheduleDueRetries(NOW);

    expect(res).toEqual({ claimed: 1, published: 1, failed: 0 });
    expect(queue.send).toHaveBeenCalledWith({ jobId: 'job_1' });
  });

  it('4. active scheduler lease prevents concurrent claims', async () => {
    const jobs = [makeRetryingJob({ lock_owner: 'sched_1', lease_expires_at: FUTURE })];
    const db = createSchedulerMockDb(jobs);
    const queue = { send: vi.fn() } as unknown as Queue<WebhookQueueMessage>;
    const scheduler = new RetrySchedulerService(new JobsRepository(db), queue);

    const res = await scheduler.scheduleDueRetries(NOW);

    expect(res.claimed).toBe(0);
    expect(queue.send).not.toHaveBeenCalled();
  });

  it('5. expired scheduler lease permits reclamation', async () => {
    const jobs = [makeRetryingJob({ lock_owner: 'sched_old', lease_expires_at: PAST })];
    const db = createSchedulerMockDb(jobs);
    const queue = { send: vi.fn(async () => {}) } as unknown as Queue<WebhookQueueMessage>;
    const scheduler = new RetrySchedulerService(new JobsRepository(db), queue);

    const res = await scheduler.scheduleDueRetries(NOW);

    expect(res).toEqual({ claimed: 1, published: 1, failed: 0 });
  });

  it('6. queue publishing failure releases lease so job remains recoverable', async () => {
    const jobs = [makeRetryingJob()];
    const db = createSchedulerMockDb(jobs);
    const queue = {
      send: vi.fn(async () => {
        throw new Error('Queue down');
      }),
    } as unknown as Queue<WebhookQueueMessage>;
    const scheduler = new RetrySchedulerService(new JobsRepository(db), queue);

    const res = await scheduler.scheduleDueRetries(NOW);

    expect(res).toEqual({ claimed: 1, published: 0, failed: 1 });
    expect(jobs[0].lock_owner).toBeNull();
    expect(jobs[0].lease_expires_at).toBeNull();
  });

  it('8 & 9. duplicate messages cannot claim future retry jobs and create zero attempts', async () => {
    const jobs = [makeRetryingJob({ next_retry_at: FUTURE })];
    const attempts: MockAttempt[] = [];
    const db = createSchedulerMockDb(jobs, attempts);
    const repo = new JobsRepository(db);

    const claimed = await repo.claimJobAndCreateAttempt({
      jobId: 'job_1',
      attemptId: 'att_dup',
      lockOwner: 'consumer_1',
      lockedAt: NOW.toISOString(),
      leaseExpiresAt: FUTURE,
    });

    expect(claimed).toBe(false);
    expect(attempts).toHaveLength(0);
    expect(jobs[0].status).toBe('retrying');
  });

  it('10. consumer claims before scheduler finalization; markRetryScheduled safely affects zero rows', async () => {
    const jobs = [makeRetryingJob({ lock_owner: 'sched_1', lease_expires_at: FUTURE })];
    const db = createSchedulerMockDb(jobs);
    const repo = new JobsRepository(db);

    // Consumer claims the due job before scheduler calls markRetryScheduled
    const claimed = await repo.claimJobAndCreateAttempt({
      jobId: 'job_1',
      attemptId: 'att_2',
      lockOwner: 'consumer_1',
      lockedAt: NOW.toISOString(),
      leaseExpiresAt: FUTURE,
    });
    expect(claimed).toBe(true);

    const marked = await repo.markRetryScheduled({
      jobId: 'job_1',
      lockOwner: 'sched_1',
      publishedAt: NOW.toISOString(),
    });
    expect(marked).toBe(false);
    expect(jobs[0].status).toBe('processing');
    expect(jobs[0].lock_owner).toBe('consumer_1');
  });

  it('11 & 12. jobs at max_attempts, failed, or dead_letter are never scheduled', async () => {
    const jobs = [
      makeRetryingJob({ id: 'job_max', attempt_count: 4, max_attempts: 4 }),
      makeRetryingJob({ id: 'job_failed', status: 'failed' }),
      makeRetryingJob({ id: 'job_dlq', status: 'dead_letter' }),
    ];
    const db = createSchedulerMockDb(jobs);
    const queue = { send: vi.fn() } as unknown as Queue<WebhookQueueMessage>;
    const scheduler = new RetrySchedulerService(new JobsRepository(db), queue);

    const res = await scheduler.scheduleDueRetries(NOW);

    expect(res).toEqual({ claimed: 0, published: 0, failed: 0 });
    expect(queue.send).not.toHaveBeenCalled();
  });
});
