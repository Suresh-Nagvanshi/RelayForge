import { describe, expect, it } from 'vitest';
import { AttemptsRepository } from '../src/repositories/attempts.repository.js';
import { JobsRepository } from '../src/repositories/jobs.repository.js';
import { LeaseRecoveryService } from '../src/services/lease-recovery.service.js';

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
  locked_at: string | null;
  lease_expires_at: string | null;
  lock_owner: string | null;
  last_http_status: number | null;
  last_error: string | null;
  queue_published_at: string | null;
  dead_lettered_at: string | null;
  completed_at: string | null;
  updated_at: string | null;
}

interface MockAttempt {
  id: string;
  job_id: string;
  tenant_id: string;
  attempt_number: number;
  status: string;
  error_message: string | null;
  started_at: string | null;
  completed_at: string | null;
}

function createRecoveryMockDb(
  jobs: MockJob[],
  attempts: MockAttempt[],
  options: { failBatchOnAttemptUpdate?: boolean } = {},
) {
  function prepare(sql: string) {
    let bound: unknown[] = [];
    const stmt = {
      sql,
      bind(...args: unknown[]) {
        bound = args;
        return stmt;
      },
      async all<T>() {
        if (sql.includes('WHERE status = \'processing\' AND lease_expires_at < ?')) {
          const [nowIso, limit] = bound as [string, number];
          const results = jobs
            .filter(
              (j) =>
                j.status === 'processing' &&
                j.lease_expires_at !== null &&
                j.lease_expires_at < nowIso,
            )
            .slice(0, limit);
          return { results: results as unknown as T[] };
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
        if (sql.includes('UPDATE webhook_jobs') && sql.includes('AND lock_owner = ?')) {
          const [
            nextStatus,
            deadLetteredAt,
            completedAt,
            updatedAt,
            jobId,
            expectedLockOwner,
            nowIso,
          ] = bound as [string, string | null, string | null, string, string, string, string];

          const job = jobs.find(
            (j) =>
              j.id === jobId &&
              j.status === 'processing' &&
              j.lock_owner === expectedLockOwner &&
              j.lease_expires_at !== null &&
              j.lease_expires_at < nowIso,
          );
          if (!job) return { meta: { changes: 0 } };
          job.status = nextStatus;
          job.locked_at = null;
          job.lease_expires_at = null;
          job.lock_owner = null;
          job.dead_lettered_at = job.dead_lettered_at ?? deadLetteredAt;
          job.completed_at = job.completed_at ?? completedAt;
          job.updated_at = updatedAt;
          return { meta: { changes: 1 } };
        }
        if (sql.includes('UPDATE delivery_attempts') && sql.includes('AND EXISTS')) {
          if (options.failBatchOnAttemptUpdate) {
            throw new Error('D1 batch failure');
          }
          const [attemptStatus, attemptError, completedAt, attemptId, jobId, , nextStatus] =
            bound as [string, string, string, string, string, string, string];
          const job = jobs.find(
            (j) => j.id === jobId && j.status === nextStatus && j.lock_owner === null,
          );
          if (!job) return { meta: { changes: 0 } };
          const att = attempts.find(
            (a) =>
              a.id === attemptId &&
              a.job_id === jobId &&
              (a.status === 'claimed' || a.status === 'in_progress'),
          );
          if (!att) return { meta: { changes: 0 } };
          att.status = attemptStatus;
          att.error_message = attemptError;
          att.completed_at = completedAt;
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
      const jobSnapshot = JSON.stringify(jobs);
      const attemptSnapshot = JSON.stringify(attempts);
      try {
        const results = [];
        for (const s of stmts) {
          results.push(await s.run());
        }
        return results;
      } catch (err) {
        // Rollback in-memory state to simulate atomic D1 batch transaction
        jobs.splice(0, jobs.length, ...(JSON.parse(jobSnapshot) as MockJob[]));
        attempts.splice(0, attempts.length, ...(JSON.parse(attemptSnapshot) as MockAttempt[]));
        throw err;
      }
    },
  } as unknown as D1Database;
}

const NOW = new Date('2026-12-16T12:10:00.000Z');
const EXPIRED = '2026-12-16T12:09:00.000Z';
const ACTIVE = '2026-12-16T12:15:00.000Z';

function makeProcessingJob(overrides: Partial<MockJob> = {}): MockJob {
  return {
    id: 'job_1',
    tenant_id: 'tenant_1',
    destination_id: 'dest_1',
    event_id: 'evt_1',
    event_type: 'user.signup',
    payload_json: '{}',
    status: 'processing',
    attempt_count: 1,
    max_attempts: 4,
    locked_at: '2026-12-16T12:08:30.000Z',
    lease_expires_at: EXPIRED,
    lock_owner: 'owner_1',
    last_http_status: null,
    last_error: null,
    queue_published_at: '2026-12-16T12:08:00.000Z',
    dead_lettered_at: null,
    completed_at: null,
    updated_at: '2026-12-16T12:08:30.000Z',
    ...overrides,
  };
}

describe('LeaseRecoveryService (Stage 4.1)', () => {
  it('1 & 3. recovers expired claimed attempt to retrying when attempts remain', async () => {
    const jobs = [makeProcessingJob({ attempt_count: 1, max_attempts: 4 })];
    const attempts: MockAttempt[] = [
      {
        id: 'att_1',
        job_id: 'job_1',
        tenant_id: 'tenant_1',
        attempt_number: 1,
        status: 'claimed',
        error_message: null,
        started_at: null,
        completed_at: null,
      },
    ];
    const db = createRecoveryMockDb(jobs, attempts);
    const service = new LeaseRecoveryService(new JobsRepository(db), new AttemptsRepository(db));

    const result = await service.recoverExpiredLeases(NOW);

    expect(result).toEqual({
      scanned: 1,
      recoveredToRetrying: 1,
      movedToDeadLetter: 0,
      skipped: 0,
    });
    expect(jobs[0].status).toBe('retrying');
    expect(jobs[0].lock_owner).toBeNull();
    expect(jobs[0].lease_expires_at).toBeNull();
    expect(attempts[0].status).toBe('failed');
    expect(attempts[0].completed_at).toBe(NOW.toISOString());
  });

  it('2. marks expired in_progress attempt as unknown', async () => {
    const jobs = [makeProcessingJob({ attempt_count: 2, max_attempts: 4 })];
    const attempts: MockAttempt[] = [
      {
        id: 'att_2',
        job_id: 'job_1',
        tenant_id: 'tenant_1',
        attempt_number: 2,
        status: 'in_progress',
        error_message: null,
        started_at: '2026-12-16T12:08:31.000Z',
        completed_at: null,
      },
    ];
    const db = createRecoveryMockDb(jobs, attempts);
    const service = new LeaseRecoveryService(new JobsRepository(db), new AttemptsRepository(db));

    const result = await service.recoverExpiredLeases(NOW);

    expect(result.recoveredToRetrying).toBe(1);
    expect(jobs[0].status).toBe('retrying');
    expect(attempts[0].status).toBe('unknown');
    expect(attempts[0].error_message).toContain('in progress');
    expect(attempts[0].completed_at).toBe(NOW.toISOString());
  });

  it('4. moves job at max_attempts to dead_letter', async () => {
    const jobs = [makeProcessingJob({ attempt_count: 4, max_attempts: 4 })];
    const attempts: MockAttempt[] = [
      {
        id: 'att_4',
        job_id: 'job_1',
        tenant_id: 'tenant_1',
        attempt_number: 4,
        status: 'in_progress',
        error_message: null,
        started_at: '2026-12-16T12:08:31.000Z',
        completed_at: null,
      },
    ];
    const db = createRecoveryMockDb(jobs, attempts);
    const service = new LeaseRecoveryService(new JobsRepository(db), new AttemptsRepository(db));

    const result = await service.recoverExpiredLeases(NOW);

    expect(result.movedToDeadLetter).toBe(1);
    expect(jobs[0].status).toBe('dead_letter');
    expect(jobs[0].dead_lettered_at).toBe(NOW.toISOString());
    expect(jobs[0].completed_at).toBe(NOW.toISOString());
    expect(attempts[0].status).toBe('unknown');
  });

  it('5. does not recover an active lease', async () => {
    const jobs = [makeProcessingJob({ lease_expires_at: ACTIVE })];
    const attempts: MockAttempt[] = [
      {
        id: 'att_1',
        job_id: 'job_1',
        tenant_id: 'tenant_1',
        attempt_number: 1,
        status: 'in_progress',
        error_message: null,
        started_at: '2026-12-16T12:09:50.000Z',
        completed_at: null,
      },
    ];
    const db = createRecoveryMockDb(jobs, attempts);
    const service = new LeaseRecoveryService(new JobsRepository(db), new AttemptsRepository(db));

    const result = await service.recoverExpiredLeases(NOW);

    expect(result.scanned).toBe(0);
    expect(jobs[0].status).toBe('processing');
    expect(jobs[0].lock_owner).toBe('owner_1');
  });

  it('6. stale worker cannot finalize a recovered job', async () => {
    const jobs = [makeProcessingJob()];
    const attempts: MockAttempt[] = [
      {
        id: 'att_1',
        job_id: 'job_1',
        tenant_id: 'tenant_1',
        attempt_number: 1,
        status: 'in_progress',
        error_message: null,
        started_at: '2026-12-16T12:08:31.000Z',
        completed_at: null,
      },
    ];
    const db = createRecoveryMockDb(jobs, attempts);
    const jobsRepo = new JobsRepository(db);
    const service = new LeaseRecoveryService(jobsRepo, new AttemptsRepository(db));

    await service.recoverExpiredLeases(NOW);

    const finalized = await jobsRepo.finalizeJobSuccess({
      jobId: 'job_1',
      lockOwner: 'owner_1',
      httpStatus: 200,
      completedAt: NOW.toISOString(),
    });

    expect(finalized).toBe(false);
    expect(jobs[0].status).toBe('retrying');
  });

  it('7. recovery does not overwrite a newer lock_owner', async () => {
    const jobs = [makeProcessingJob({ lock_owner: 'owner_1' })];
    const attempts: MockAttempt[] = [
      {
        id: 'att_1',
        job_id: 'job_1',
        tenant_id: 'tenant_1',
        attempt_number: 1,
        status: 'claimed',
        error_message: null,
        started_at: null,
        completed_at: null,
      },
    ];
    const db = createRecoveryMockDb(jobs, attempts);
    const jobsRepo = new JobsRepository(db);

    // Simulate another worker taking ownership before recovery commits
    jobs[0].lock_owner = 'owner_2';

    const recovered = await jobsRepo.recoverExpiredJobAndAttempt({
      jobId: 'job_1',
      expectedLockOwner: 'owner_1',
      nowIso: NOW.toISOString(),
      nextStatus: 'retrying',
      attemptId: 'att_1',
      attemptStatus: 'failed',
      attemptError: 'Expired',
    });

    expect(recovered).toBe(false);
    expect(jobs[0].lock_owner).toBe('owner_2');
    expect(jobs[0].status).toBe('processing');
    expect(attempts[0].status).toBe('claimed');
  });

  it('8. recovery batch failure does not leave partially updated job and attempt records', async () => {
    const jobs = [makeProcessingJob()];
    const attempts: MockAttempt[] = [
      {
        id: 'att_1',
        job_id: 'job_1',
        tenant_id: 'tenant_1',
        attempt_number: 1,
        status: 'in_progress',
        error_message: null,
        started_at: '2026-12-16T12:08:31.000Z',
        completed_at: null,
      },
    ];
    const db = createRecoveryMockDb(jobs, attempts, { failBatchOnAttemptUpdate: true });
    const service = new LeaseRecoveryService(new JobsRepository(db), new AttemptsRepository(db));

    await expect(service.recoverExpiredLeases(NOW)).rejects.toThrow('D1 batch failure');

    expect(jobs[0].status).toBe('processing');
    expect(jobs[0].lock_owner).toBe('owner_1');
    expect(attempts[0].status).toBe('in_progress');
  });
});
