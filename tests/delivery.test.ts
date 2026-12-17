import { describe, expect, it, vi } from 'vitest';
import { JobsRepository } from '../src/repositories/jobs.repository.js';
import type { WebhookBindings } from '../src/routes/webhook.routes.js';
import { DeliveryService } from '../src/services/delivery.service.js';
import type { WebhookQueueMessage } from '../src/services/ingestion.service.js';
import { encryptSecret, verifySignature } from '../src/services/signing.service.js';
import * as backoff from '../src/utils/backoff.js';
import { handleWebhookQueue } from '../src/workers/webhook.consumer.js';

interface MockDestination {
  id: string;
  tenant_id: string;
  url: string;
  normalized_hostname: string;
  max_attempts: number;
  is_active: number;
}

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
  lease_attempt_number?: number | null;
  last_http_status: number | null;
  last_error: string | null;
  next_retry_at?: string | null;
  queue_published_at: string | null;
  completed_at: string | null;
  updated_at: string | null;
}

interface MockAttempt {
  id: string;
  job_id: string;
  tenant_id: string;
  attempt_number: number;
  status: string;
  http_status: number | null;
  response_body_snippet: string | null;
  error_message: string | null;
  started_at: string | null;
  completed_at: string | null;
  duration_ms: number | null;
}

function createStatefulMockDb(
  destinations: MockDestination[],
  jobs: MockJob[],
  attempts: MockAttempt[] = [],
  options: { failOnClaim?: boolean } = {},
) {
  function prepare(sql: string) {
    let bound: unknown[] = [];
    const stmt = {
      sql,
      bind(...args: unknown[]) {
        bound = args;
        return stmt;
      },
      async first<T>() {
        if (sql.includes('FROM webhook_jobs') && sql.includes('WHERE id = ?')) {
          const [jobId] = bound as [string];
          const found = jobs.find((j) => j.id === jobId);
          return (found ? { ...found } : null) as T | null;
        }
        if (sql.includes('FROM webhook_destinations') && sql.includes('WHERE id = ? AND tenant_id = ?')) {
          const [destId, tenantId] = bound as [string, string];
          return (
            destinations.find((d) => d.id === destId && d.tenant_id === tenantId) ?? null
          ) as T | null;
        }
        return null;
      },
      async run() {
        if (sql.includes("SET status = 'processing'") && !sql.includes('attempt_count = attempt_count + 1')) {
          if (options.failOnClaim) {
            throw new Error('D1 connection error');
          }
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
                  (j.next_retry_at === null || j.next_retry_at === undefined || j.next_retry_at <= nowCheck))),
          );
          if (!job) return { meta: { changes: 0 } };
          job.status = 'processing';
          job.locked_at = lockedAt;
          job.lease_expires_at = leaseExpiresAt;
          job.lock_owner = lockOwner;
          job.lease_attempt_number = job.attempt_count + 1;
          job.updated_at = updatedAt;
          return { meta: { changes: 1 } };
        }
        if (sql.includes('SET attempt_count = attempt_count + 1') && !sql.includes("SET status = 'processing'")) {
          const [jobId, lockOwner, nowIso] = bound as [string, string, string];
          const job = jobs.find(
            (j) =>
              j.id === jobId &&
              j.status === 'processing' &&
              j.lock_owner === lockOwner &&
              j.attempt_count < j.max_attempts &&
              j.lease_attempt_number === j.attempt_count + 1 &&
              j.lease_expires_at !== null &&
              j.lease_expires_at > nowIso,
          );
          if (!job) return { meta: { changes: 0 } };
          job.attempt_count += 1;
          return { meta: { changes: 1 } };
        }
        if (sql.includes("SET status = 'processing'")) {
          if (options.failOnClaim) {
            throw new Error('D1 connection error');
          }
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
                  (j.next_retry_at === null || j.next_retry_at === undefined || j.next_retry_at <= nowCheck))),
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
          const targetAttemptNum = job.lease_attempt_number;
          const duplicate = attempts.some(
            (a) => a.job_id === job.id && a.attempt_number === targetAttemptNum,
          );
          if (duplicate || targetAttemptNum === null || targetAttemptNum === undefined) {
            throw new Error('UNIQUE constraint failed: delivery_attempts.job_id, delivery_attempts.attempt_number');
          }
          attempts.push({
            id: attemptId,
            job_id: job.id,
            tenant_id: job.tenant_id,
            attempt_number: targetAttemptNum,
            status: 'claimed',
            http_status: null,
            response_body_snippet: null,
            error_message: null,
            started_at: null,
            completed_at: null,
            duration_ms: null,
          });
          return { meta: { changes: 1 } };
        }
        if (sql.includes("SET status = 'in_progress'")) {
          const [startedAt, attemptId] = bound as [string, string];
          const att = attempts.find((a) => a.id === attemptId);
          if (att) {
            att.status = 'in_progress';
            att.started_at = startedAt;
            return { meta: { changes: 1 } };
          }
          return { meta: { changes: 0 } };
        }
        if (sql.includes('UPDATE delivery_attempts') && sql.includes('completed_at = ?')) {
          const [status, httpStatus, snippet, errorMessage, completedAt, durationMs, attemptId] =
            bound as [string, number | null, string | null, string | null, string, number, string];
          const att = attempts.find((a) => a.id === attemptId);
          if (att) {
            att.status = status;
            att.http_status = httpStatus;
            att.response_body_snippet = snippet;
            att.error_message = errorMessage;
            att.completed_at = completedAt;
            att.duration_ms = durationMs;
            return { meta: { changes: 1 } };
          }
          return { meta: { changes: 0 } };
        }
        if (sql.includes("SET status = 'success'")) {
          const [httpStatus, completedAt, updatedAt, jobId, lockOwner] = bound as [
            number,
            string,
            string,
            string,
            string,
          ];
          const job = jobs.find(
            (j) => j.id === jobId && j.status === 'processing' && j.lock_owner === lockOwner,
          );
          if (!job) return { meta: { changes: 0 } };
          job.status = 'success';
          job.last_http_status = httpStatus;
          job.last_error = null;
          job.locked_at = null;
          job.lease_expires_at = null;
          job.lock_owner = null;
          job.lease_attempt_number = null;
          job.completed_at = completedAt;
          job.updated_at = updatedAt;
          return { meta: { changes: 1 } };
        }
        if (sql.includes("SET status = 'retrying'")) {
          const [httpStatus, errorMessage, nextRetryAt, updatedAt, jobId, lockOwner] = bound as [
            number | null,
            string,
            string,
            string,
            string,
            string,
          ];
          const job = jobs.find(
            (j) => j.id === jobId && j.status === 'processing' && j.lock_owner === lockOwner,
          );
          if (!job) return { meta: { changes: 0 } };
          job.status = 'retrying';
          job.last_http_status = httpStatus;
          job.last_error = errorMessage;
          job.next_retry_at = nextRetryAt;
          job.locked_at = null;
          job.lease_expires_at = null;
          job.lock_owner = null;
          job.updated_at = updatedAt;
          return { meta: { changes: 1 } };
        }
        if (sql.includes("SET status = 'dead_letter'")) {
          const [httpStatus, errorMessage, deadLetteredAt, completedAt, updatedAt, jobId, lockOwner] =
            bound as [number | null, string, string, string, string, string, string];
          const job = jobs.find(
            (j) => j.id === jobId && j.status === 'processing' && j.lock_owner === lockOwner,
          );
          if (!job) return { meta: { changes: 0 } };
          job.status = 'dead_letter';
          job.last_http_status = httpStatus;
          job.last_error = errorMessage;
          job.locked_at = null;
          job.lease_expires_at = null;
          job.lock_owner = null;
          job.lease_attempt_number = null;
          job.completed_at = completedAt;
          job.updated_at = updatedAt;
          void deadLetteredAt;
          return { meta: { changes: 1 } };
        }
        if (sql.includes("SET status = 'failed'")) {
          const [httpStatus, errorMessage, completedAt, updatedAt, jobId, lockOwner] = bound as [
            number | null,
            string,
            string,
            string,
            string,
            string,
          ];
          const job = jobs.find(
            (j) => j.id === jobId && j.status === 'processing' && j.lock_owner === lockOwner,
          );
          if (!job) return { meta: { changes: 0 } };
          job.status = 'failed';
          job.last_http_status = httpStatus;
          job.last_error = errorMessage;
          job.locked_at = null;
          job.lease_expires_at = null;
          job.lock_owner = null;
          job.lease_attempt_number = null;
          job.completed_at = completedAt;
          job.updated_at = updatedAt;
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

function allowingRateLimiter() {
  return {
    idFromName: (name: string) => name as unknown as DurableObjectId,
    get: () => ({
      consume: async () => ({ allowed: true, retryAfterMs: 0 }),
    }),
  } as unknown as WebhookBindings['RATE_LIMITER'];
}

function makeBatch(bodies: unknown[]) {
  const messages = bodies.map((body, idx) => ({
    id: `msg_${idx}`,
    timestamp: new Date(),
    body,
    attempts: 1,
    ack: vi.fn(),
    retry: vi.fn(),
  }));
  return {
    batch: {
      queue: 'relayforge-webhooks',
      messages,
      ackAll: vi.fn(),
      retryAll: vi.fn(),
    } as unknown as MessageBatch<WebhookQueueMessage>,
    messages,
  };
}

const baseDest: MockDestination = {
  id: 'dest_1',
  tenant_id: 'tenant_1',
  url: 'https://example.com/webhook',
  normalized_hostname: 'example.com',
  max_attempts: 4,
  is_active: 1,
};

function makeJob(overrides: Partial<MockJob> = {}): MockJob {
  return {
    id: 'job_1',
    tenant_id: 'tenant_1',
    destination_id: 'dest_1',
    event_id: 'evt_1',
    event_type: 'user.signup',
    payload_json: '{"userId":"usr_1"}',
    status: 'queued',
    attempt_count: 0,
    max_attempts: 4,
    locked_at: null,
    lease_expires_at: null,
    lock_owner: null,
    lease_attempt_number: null,
    last_http_status: null,
    last_error: null,
    queue_published_at: '2026-12-16T00:00:00.000Z',
    completed_at: null,
    updated_at: null,
    ...overrides,
  };
}

describe('Webhook Queue Consumer (Stage 4)', () => {
  it('1 & 2 & 11. delivers valid message, marks 2xx as success, and clears lease', async () => {
    const jobs = [makeJob()];
    const attempts: MockAttempt[] = [];
    const db = createStatefulMockDb([baseDest], jobs, attempts);
    const fetchMock = vi.fn(async () => new Response('ok', { status: 200 }));
    const { batch, messages } = makeBatch([{ jobId: 'job_1' }]);

    await handleWebhookQueue(
      batch,
      { DB: db, RATE_LIMITER: allowingRateLimiter() } as WebhookBindings,
      new DeliveryService(fetchMock as unknown as typeof fetch),
    );

    expect(fetchMock).toHaveBeenCalledTimes(1);
    expect(jobs[0].status).toBe('success');
    expect(jobs[0].attempt_count).toBe(1);
    expect(jobs[0].last_http_status).toBe(200);
    expect(jobs[0].lock_owner).toBeNull();
    expect(jobs[0].lease_expires_at).toBeNull();
    expect(jobs[0].completed_at).not.toBeNull();
    expect(attempts).toHaveLength(1);
    expect(attempts[0].status).toBe('success');
    expect(attempts[0].http_status).toBe(200);
    expect(messages[0].ack).toHaveBeenCalledTimes(1);
  });

  it('3. marks 4xx response as failed', async () => {
    const jobs = [makeJob()];
    const attempts: MockAttempt[] = [];
    const db = createStatefulMockDb([baseDest], jobs, attempts);
    const fetchMock = vi.fn(async () => new Response('bad request', { status: 400 }));
    const { batch, messages } = makeBatch([{ jobId: 'job_1' }]);

    await handleWebhookQueue(
      batch,
      { DB: db, RATE_LIMITER: allowingRateLimiter() } as WebhookBindings,
      new DeliveryService(fetchMock as unknown as typeof fetch),
    );

    expect(jobs[0].status).toBe('failed');
    expect(jobs[0].last_http_status).toBe(400);
    expect(attempts[0].status).toBe('failed');
    expect(messages[0].ack).toHaveBeenCalledTimes(1);
  });

  it('4. marks 5xx response as retrying when attempts remain and publishes delayed retry', async () => {
    const jobs = [makeJob()];
    const attempts: MockAttempt[] = [];
    const db = createStatefulMockDb([baseDest], jobs, attempts);
    const fetchMock = vi.fn(async () => new Response('server error', { status: 503 }));
    const queueSend = vi.fn(async () => {});
    const { batch, messages } = makeBatch([{ jobId: 'job_1' }]);

    await handleWebhookQueue(
      batch,
      {
        DB: db,
        WEBHOOK_QUEUE: { send: queueSend } as unknown as Queue<WebhookQueueMessage>,
        RATE_LIMITER: allowingRateLimiter(),
      } as WebhookBindings,
      new DeliveryService(fetchMock as unknown as typeof fetch),
    );

    expect(jobs[0].status).toBe('retrying');
    expect(jobs[0].last_http_status).toBe(503);
    expect(jobs[0].next_retry_at).toBeTruthy();
    expect(attempts[0].status).toBe('failed');
    expect(queueSend).toHaveBeenCalledWith({ jobId: 'job_1' }, { delaySeconds: 2 });
    expect(messages[0].ack).toHaveBeenCalledTimes(1);
  });

  it('4b. transitions to dead_letter on attempt 4 without setting next_retry_at', async () => {
    const jobs = [makeJob({ attempt_count: 3, max_attempts: 4, next_retry_at: null })];
    const attempts: MockAttempt[] = [];
    const db = createStatefulMockDb([baseDest], jobs, attempts);
    const fetchMock = vi.fn(async () => new Response('server error', { status: 503 }));
    const { batch, messages } = makeBatch([{ jobId: 'job_1' }]);

    await handleWebhookQueue(
      batch,
      { DB: db, RATE_LIMITER: allowingRateLimiter() } as WebhookBindings,
      new DeliveryService(fetchMock as unknown as typeof fetch),
    );

    expect(jobs[0].status).toBe('dead_letter');
    expect(jobs[0].next_retry_at).toBeNull();
    expect(messages[0].ack).toHaveBeenCalledTimes(1);
  });

  it('5. records timeout outcome, marks job retrying, and publishes delayed retry', async () => {
    const jobs = [makeJob()];
    const attempts: MockAttempt[] = [];
    const db = createStatefulMockDb([baseDest], jobs, attempts);
    const fetchMock = vi.fn(async () => {
      const err = new Error('The operation timed out');
      err.name = 'TimeoutError';
      throw err;
    });
    const queueSend = vi.fn(async () => {});
    const { batch, messages } = makeBatch([{ jobId: 'job_1' }]);

    await handleWebhookQueue(
      batch,
      {
        DB: db,
        WEBHOOK_QUEUE: { send: queueSend } as unknown as Queue<WebhookQueueMessage>,
        RATE_LIMITER: allowingRateLimiter(),
      } as WebhookBindings,
      new DeliveryService(fetchMock as unknown as typeof fetch),
    );

    expect(jobs[0].status).toBe('retrying');
    expect(jobs[0].last_http_status).toBeNull();
    expect(attempts[0].status).toBe('timeout');
    expect(queueSend).toHaveBeenCalledWith({ jobId: 'job_1' }, { delaySeconds: 2 });
    expect(messages[0].ack).toHaveBeenCalledTimes(1);
  });

  it('6. completed duplicate message does not trigger another outbound request', async () => {
    const jobs = [makeJob({ status: 'success', attempt_count: 1 })];
    const attempts: MockAttempt[] = [];
    const db = createStatefulMockDb([baseDest], jobs, attempts);
    const fetchMock = vi.fn();
    const { batch, messages } = makeBatch([{ jobId: 'job_1' }]);

    await handleWebhookQueue(
      batch,
      { DB: db, RATE_LIMITER: allowingRateLimiter() } as WebhookBindings,
      new DeliveryService(fetchMock as unknown as typeof fetch),
    );

    expect(fetchMock).not.toHaveBeenCalled();
    expect(attempts).toHaveLength(0);
    expect(messages[0].ack).toHaveBeenCalledTimes(1);
  });

  it('7. concurrent claim cannot process the same job twice', async () => {
    const jobs = [makeJob()];
    const attempts: MockAttempt[] = [];
    const db = createStatefulMockDb([baseDest], jobs, attempts);
    const fetchMock = vi.fn(async () => new Response('ok', { status: 200 }));
    const { batch, messages } = makeBatch([{ jobId: 'job_1' }, { jobId: 'job_1' }]);

    await handleWebhookQueue(
      batch,
      { DB: db, RATE_LIMITER: allowingRateLimiter() } as WebhookBindings,
      new DeliveryService(fetchMock as unknown as typeof fetch),
    );

    expect(fetchMock).toHaveBeenCalledTimes(1);
    expect(attempts).toHaveLength(1);
    expect(messages[0].ack).toHaveBeenCalledTimes(1);
    expect(messages[1].ack).toHaveBeenCalledTimes(1);
  });

  it('8. inactive destination is not called', async () => {
    const jobs = [makeJob()];
    const inactiveDest = { ...baseDest, is_active: 0 };
    const db = createStatefulMockDb([inactiveDest], jobs);
    const fetchMock = vi.fn();
    const { batch, messages } = makeBatch([{ jobId: 'job_1' }]);

    await handleWebhookQueue(
      batch,
      { DB: db, RATE_LIMITER: allowingRateLimiter() } as WebhookBindings,
      new DeliveryService(fetchMock as unknown as typeof fetch),
    );

    expect(fetchMock).not.toHaveBeenCalled();
    expect(messages[0].ack).toHaveBeenCalledTimes(1);
  });

  it('9. missing job is handled safely', async () => {
    const db = createStatefulMockDb([baseDest], []);
    const fetchMock = vi.fn();
    const { batch, messages } = makeBatch([{ jobId: 'non_existent' }]);

    await handleWebhookQueue(
      batch,
      { DB: db, RATE_LIMITER: allowingRateLimiter() } as WebhookBindings,
      new DeliveryService(fetchMock as unknown as typeof fetch),
    );

    expect(fetchMock).not.toHaveBeenCalled();
    expect(messages[0].ack).toHaveBeenCalledTimes(1);
  });

  it('10. database failure does not falsely acknowledge a message', async () => {
    const jobs = [makeJob()];
    const db = createStatefulMockDb([baseDest], jobs, [], { failOnClaim: true });
    const fetchMock = vi.fn();
    const { batch, messages } = makeBatch([{ jobId: 'job_1' }]);

    await handleWebhookQueue(
      batch,
      { DB: db, RATE_LIMITER: allowingRateLimiter() } as WebhookBindings,
      new DeliveryService(fetchMock as unknown as typeof fetch),
    );

    expect(messages[0].ack).not.toHaveBeenCalled();
    expect(messages[0].retry).toHaveBeenCalledTimes(1);
  });

  it('12. stale worker cannot overwrite a newer job claim', async () => {
    const jobs = [
      makeJob({
        status: 'processing',
        lock_owner: 'newer_owner',
        attempt_count: 2,
      }),
    ];
    const db = createStatefulMockDb([baseDest], jobs);
    const repo = new JobsRepository(db);

    const updated = await repo.finalizeJobSuccess({
      jobId: 'job_1',
      lockOwner: 'stale_owner',
      httpStatus: 200,
      completedAt: new Date().toISOString(),
    });

    expect(updated).toBe(false);
    expect(jobs[0].lock_owner).toBe('newer_owner');
    expect(jobs[0].status).toBe('processing');
  });

  it('13. uses 2s, 4s, 8s delaySeconds for attempts 1, 2, 3 and Retry-After for 429', async () => {
    const cases: Array<{
      attemptCount: number;
      status: number;
      headers: Record<string, string>;
      expectedDelay: number;
    }> = [
      { attemptCount: 0, status: 503, headers: {}, expectedDelay: 2 },
      { attemptCount: 1, status: 503, headers: {}, expectedDelay: 4 },
      { attemptCount: 2, status: 503, headers: {}, expectedDelay: 8 },
      { attemptCount: 0, status: 429, headers: { 'Retry-After': '15' }, expectedDelay: 15 },
    ];

    for (const c of cases) {
      const jobs = [makeJob({ attempt_count: c.attemptCount })];
      const db = createStatefulMockDb([baseDest], jobs, []);
      const queueSend = vi.fn(async () => {});
      const fetchMock = vi.fn(
        async () => new Response('retry', { status: c.status, headers: c.headers }),
      );
      const { batch, messages } = makeBatch([{ jobId: 'job_1' }]);

      await handleWebhookQueue(
        batch,
        {
          DB: db,
          WEBHOOK_QUEUE: { send: queueSend } as unknown as Queue<WebhookQueueMessage>,
          RATE_LIMITER: allowingRateLimiter(),
        } as WebhookBindings,
        new DeliveryService(fetchMock as unknown as typeof fetch),
      );

      expect(queueSend).toHaveBeenCalledWith(
        { jobId: 'job_1' },
        { delaySeconds: c.expectedDelay },
      );
      expect(messages[0].ack).toHaveBeenCalledTimes(1);
    }
  });

  it('14. 2xx success and 4xx permanent failure do not publish another Queue message', async () => {
    for (const status of [200, 400]) {
      const jobs = [makeJob()];
      const db = createStatefulMockDb([baseDest], jobs, []);
      const queueSend = vi.fn(async () => {});
      const fetchMock = vi.fn(async () => new Response('resp', { status }));
      const { batch, messages } = makeBatch([{ jobId: 'job_1' }]);

      await handleWebhookQueue(
        batch,
        {
          DB: db,
          WEBHOOK_QUEUE: { send: queueSend } as unknown as Queue<WebhookQueueMessage>,
          RATE_LIMITER: allowingRateLimiter(),
        } as WebhookBindings,
        new DeliveryService(fetchMock as unknown as typeof fetch),
      );

      expect(queueSend).not.toHaveBeenCalled();
      expect(messages[0].ack).toHaveBeenCalledTimes(1);
    }
  });

  it('15. delayed Queue publish failure preserves retrying state and acks original message', async () => {
    const jobs = [makeJob()];
    const db = createStatefulMockDb([baseDest], jobs, []);
    const queueSend = vi.fn(async () => {
      throw new Error('Queue send failed');
    });
    const fetchMock = vi.fn(async () => new Response('err', { status: 503 }));
    const { batch, messages } = makeBatch([{ jobId: 'job_1' }]);

    await handleWebhookQueue(
      batch,
      {
        DB: db,
        WEBHOOK_QUEUE: { send: queueSend } as unknown as Queue<WebhookQueueMessage>,
        RATE_LIMITER: allowingRateLimiter(),
      } as WebhookBindings,
      new DeliveryService(fetchMock as unknown as typeof fetch),
    );

    expect(jobs[0].status).toBe('retrying');
    expect(jobs[0].next_retry_at).toBeTruthy();
    expect(messages[0].ack).toHaveBeenCalledTimes(1);
    expect(messages[0].retry).not.toHaveBeenCalled();
  });

  it('16. failed finalizeJobRetrying does not publish delayed message and calls message.retry()', async () => {
    const jobs = [makeJob()];
    const db = createStatefulMockDb([baseDest], jobs, []);
    const origPrepare = db.prepare.bind(db);
    db.prepare = ((sql: string) => {
      if (sql.includes("SET status = 'retrying'")) {
        return {
          bind: () => ({
            run: async () => {
              throw new Error('D1 write failed');
            },
          }),
        };
      }
      return origPrepare(sql);
    }) as typeof db.prepare;

    const queueSend = vi.fn(async () => {});
    const fetchMock = vi.fn(async () => new Response('err', { status: 503 }));
    const { batch, messages } = makeBatch([{ jobId: 'job_1' }]);

    await handleWebhookQueue(
      batch,
      {
        DB: db,
        WEBHOOK_QUEUE: { send: queueSend } as unknown as Queue<WebhookQueueMessage>,
        RATE_LIMITER: allowingRateLimiter(),
      } as WebhookBindings,
      new DeliveryService(fetchMock as unknown as typeof fetch),
    );

    expect(queueSend).not.toHaveBeenCalled();
    expect(messages[0].ack).not.toHaveBeenCalled();
    expect(messages[0].retry).toHaveBeenCalledTimes(1);
  });

  it('17. early duplicate retrying message before next_retry_at is rejected without delivery', async () => {
    const jobs = [
      makeJob({
        status: 'retrying',
        next_retry_at: '2099-01-01T00:00:00.000Z',
        attempt_count: 1,
        max_attempts: 4,
      }),
    ];
    const attempts: MockAttempt[] = [];
    const db = createStatefulMockDb([baseDest], jobs, attempts);
    const fetchMock = vi.fn();
    const { batch, messages } = makeBatch([{ jobId: 'job_1' }]);

    await handleWebhookQueue(
      batch,
      { DB: db, RATE_LIMITER: allowingRateLimiter() } as WebhookBindings,
      new DeliveryService(fetchMock as unknown as typeof fetch),
    );

    expect(fetchMock).not.toHaveBeenCalled();
    expect(attempts).toHaveLength(0);
    expect(jobs[0].status).toBe('retrying');
    expect(jobs[0].attempt_count).toBe(1);
    expect(messages[0].ack).toHaveBeenCalledTimes(1);
    expect(messages[0].retry).not.toHaveBeenCalled();
  });

  it('18. invalid delaySeconds (> 86400) skips delayed queue publish and preserves retrying state', async () => {
    const spy = vi.spyOn(backoff, 'calculateRetryDelayMs').mockReturnValueOnce(90_000_000);
    try {
      const jobs = [makeJob()];
      const attempts: MockAttempt[] = [];
      const db = createStatefulMockDb([baseDest], jobs, attempts);
      const queueSend = vi.fn(async () => {});
      const fetchMock = vi.fn(async () => new Response('err', { status: 503 }));
      const { batch, messages } = makeBatch([{ jobId: 'job_1' }]);

      await handleWebhookQueue(
        batch,
        {
          DB: db,
          WEBHOOK_QUEUE: { send: queueSend } as unknown as Queue<WebhookQueueMessage>,
          RATE_LIMITER: allowingRateLimiter(),
        } as WebhookBindings,
        new DeliveryService(fetchMock as unknown as typeof fetch),
      );

      expect(queueSend).not.toHaveBeenCalled();
      expect(jobs[0].status).toBe('retrying');
      expect(jobs[0].next_retry_at).toBeTruthy();
      expect(attempts).toHaveLength(1);
      expect(messages[0].ack).toHaveBeenCalledTimes(1);
      expect(messages[0].retry).not.toHaveBeenCalled();
    } finally {
      spy.mockRestore();
    }
  });

  it('19. HTTP 500 followed by HTTP 200 succeeds on attempt 2', async () => {
    const jobs = [makeJob({ attempt_count: 0, max_attempts: 4 })];
    const attempts: MockAttempt[] = [];
    const db = createStatefulMockDb([baseDest], jobs, attempts);
    const queueSend = vi.fn(async () => {});
    const fetchMock = vi
      .fn()
      .mockResolvedValueOnce(new Response('err', { status: 500 }))
      .mockResolvedValueOnce(new Response('ok', { status: 200 }));
    const deliveryService = new DeliveryService(fetchMock as unknown as typeof fetch);
    const env = {
      DB: db,
      WEBHOOK_QUEUE: { send: queueSend } as unknown as Queue<WebhookQueueMessage>,
      RATE_LIMITER: allowingRateLimiter(),
    } as WebhookBindings;

    // Attempt 1 -> 500 -> retrying (2s)
    const batch1 = makeBatch([{ jobId: 'job_1' }]);
    await handleWebhookQueue(batch1.batch, env, deliveryService);

    expect(jobs[0].status).toBe('retrying');
    expect(jobs[0].attempt_count).toBe(1);
    expect(attempts[0].attempt_number).toBe(1);
    expect(attempts[0].status).toBe('failed');
    expect(attempts[0].http_status).toBe(500);
    expect(queueSend).toHaveBeenCalledWith({ jobId: 'job_1' }, { delaySeconds: 2 });

    // Simulate delay elapsed
    jobs[0].next_retry_at = '2026-01-01T00:00:00.000Z';

    // Attempt 2 -> 200 -> success
    const batch2 = makeBatch([{ jobId: 'job_1' }]);
    await handleWebhookQueue(batch2.batch, env, deliveryService);

    expect(jobs[0].status).toBe('success');
    expect(jobs[0].attempt_count).toBe(2);
    expect(jobs[0].last_http_status).toBe(200);
    expect(jobs[0].completed_at).not.toBeNull();
    expect(attempts).toHaveLength(2);
    expect(attempts.map((a) => a.attempt_number)).toEqual([1, 2]);
    expect(attempts[1].status).toBe('success');
    expect(attempts[1].http_status).toBe(200);
    expect(queueSend).toHaveBeenCalledTimes(1);
  });

  it('20. network error -> HTTP 408 -> HTTP 200 succeeds on attempt 3', async () => {
    const jobs = [makeJob({ attempt_count: 0, max_attempts: 4 })];
    const attempts: MockAttempt[] = [];
    const db = createStatefulMockDb([baseDest], jobs, attempts);
    const queueSend = vi.fn(async () => {});
    const fetchMock = vi
      .fn()
      .mockRejectedValueOnce(new TypeError('Network connection failed'))
      .mockResolvedValueOnce(new Response('timeout', { status: 408 }))
      .mockResolvedValueOnce(new Response('ok', { status: 200 }));
    const deliveryService = new DeliveryService(fetchMock as unknown as typeof fetch);
    const env = {
      DB: db,
      WEBHOOK_QUEUE: { send: queueSend } as unknown as Queue<WebhookQueueMessage>,
      RATE_LIMITER: allowingRateLimiter(),
    } as WebhookBindings;

    // Attempt 1 -> network error -> retrying (2s)
    await handleWebhookQueue(makeBatch([{ jobId: 'job_1' }]).batch, env, deliveryService);
    expect(attempts[0].status).toBe('unknown');
    expect(attempts[0].http_status).toBeNull();
    expect(queueSend).toHaveBeenNthCalledWith(1, { jobId: 'job_1' }, { delaySeconds: 2 });

    // Attempt 2 -> 408 -> retrying (4s)
    jobs[0].next_retry_at = '2026-01-01T00:00:00.000Z';
    await handleWebhookQueue(makeBatch([{ jobId: 'job_1' }]).batch, env, deliveryService);
    expect(attempts[1].status).toBe('timeout');
    expect(attempts[1].http_status).toBe(408);
    expect(queueSend).toHaveBeenNthCalledWith(2, { jobId: 'job_1' }, { delaySeconds: 4 });

    // Attempt 3 -> 200 -> success
    jobs[0].next_retry_at = '2026-01-01T00:00:00.000Z';
    await handleWebhookQueue(makeBatch([{ jobId: 'job_1' }]).batch, env, deliveryService);
    expect(attempts).toHaveLength(3);
    expect(attempts.map((a) => a.attempt_number)).toEqual([1, 2, 3]);
    expect(attempts[2].status).toBe('success');
    expect(attempts[2].http_status).toBe(200);
    expect(jobs[0].status).toBe('success');
    expect(jobs[0].attempt_count).toBe(3);
    expect(jobs[0].last_http_status).toBe(200);
    expect(jobs[0].completed_at).not.toBeNull();
    expect(queueSend).toHaveBeenCalledTimes(2);
  });

  it('21. four consecutive HTTP 500 responses transition job to dead_letter', async () => {
    const jobs = [makeJob({ attempt_count: 0, max_attempts: 4 })];
    const attempts: MockAttempt[] = [];
    const db = createStatefulMockDb([baseDest], jobs, attempts);
    const queueSend = vi.fn(async () => {});
    const fetchMock = vi.fn(async () => new Response('err', { status: 500 }));
    const deliveryService = new DeliveryService(fetchMock as unknown as typeof fetch);
    const env = {
      DB: db,
      WEBHOOK_QUEUE: { send: queueSend } as unknown as Queue<WebhookQueueMessage>,
      RATE_LIMITER: allowingRateLimiter(),
    } as WebhookBindings;

    for (let i = 0; i < 4; i++) {
      if (i > 0) {
        jobs[0].next_retry_at = '2026-01-01T00:00:00.000Z';
      }
      await handleWebhookQueue(makeBatch([{ jobId: 'job_1' }]).batch, env, deliveryService);
    }

    expect(fetchMock).toHaveBeenCalledTimes(4);
    expect(attempts).toHaveLength(4);
    expect(attempts.map((a) => a.attempt_number)).toEqual([1, 2, 3, 4]);
    for (const att of attempts) {
      expect(att.status).toBe('failed');
      expect(att.http_status).toBe(500);
    }
    expect(jobs[0].attempt_count).toBe(4);
    expect(jobs[0].status).toBe('dead_letter');
    expect(jobs[0].last_http_status).toBe(500);
    expect(jobs[0].last_error).toBe('HTTP 500');
    expect(jobs[0].completed_at).not.toBeNull();
    expect(queueSend).toHaveBeenCalledTimes(3);
  });

  it('22. signed destination attaches HMAC headers, stable Delivery-Id, and unique Attempt-Id', async () => {
    const masterKey = '0123456789abcdef0123456789abcdef0123456789abcdef0123456789abcdef';
    const secret = 'whsec_live_123';
    const encrypted = await encryptSecret(secret, masterKey);
    const signedDest = { ...baseDest, signing_secret_encrypted: encrypted };
    const jobs = [makeJob()];
    const attempts: MockAttempt[] = [];
    const db = createStatefulMockDb([signedDest], jobs, attempts);

    const capturedHeaders: Record<string, string>[] = [];
    const fetchMock = vi.fn(async (_url: string, init?: RequestInit) => {
      capturedHeaders.push(init?.headers as Record<string, string>);
      return new Response('ok', { status: 200 });
    });

    const { batch, messages } = makeBatch([{ jobId: 'job_1' }]);
    await handleWebhookQueue(
      batch,
      {
        DB: db,
        WEBHOOK_QUEUE: { send: vi.fn() } as unknown as Queue<WebhookQueueMessage>,
        RATE_LIMITER: allowingRateLimiter(),
        SIGNING_MASTER_KEY: masterKey,
      } as WebhookBindings,
      new DeliveryService(fetchMock as unknown as typeof fetch),
    );

    expect(messages[0].ack).toHaveBeenCalledTimes(1);
    expect(capturedHeaders).toHaveLength(1);
    const h = capturedHeaders[0];
    expect(h['X-RelayForge-Delivery-Id']).toBe('job_1');
    expect(h['X-RelayForge-Attempt-Id']).toBe(attempts[0].id);
    expect(h['X-RelayForge-Timestamp']).toMatch(/^\d+$/);
    expect(h['X-RelayForge-Signature']).toMatch(/^t=\d+,v1=[0-9a-f]{64}$/);

    const ts = Number.parseInt(h['X-RelayForge-Timestamp'], 10);
    const valid = await verifySignature(
      secret,
      ts,
      jobs[0].payload_json,
      h['X-RelayForge-Signature'],
    );
    expect(valid).toBe(true);
  });

  it('23. missing SIGNING_MASTER_KEY or corrupt secret fails closed without calling fetch', async () => {
    const signedDest = { ...baseDest, signing_secret_encrypted: 'v1:invalid:cipher' };
    const jobs = [makeJob()];
    const attempts: MockAttempt[] = [];
    const db = createStatefulMockDb([signedDest], jobs, attempts);
    const fetchMock = vi.fn();

    const { batch, messages } = makeBatch([{ jobId: 'job_1' }]);
    await handleWebhookQueue(
      batch,
      {
        DB: db,
        WEBHOOK_QUEUE: { send: vi.fn() } as unknown as Queue<WebhookQueueMessage>,
        RATE_LIMITER: allowingRateLimiter(),
      } as WebhookBindings,
      new DeliveryService(fetchMock as unknown as typeof fetch),
    );

    expect(fetchMock).not.toHaveBeenCalled();
    expect(jobs[0].status).toBe('failed');
    expect(attempts[0].status).toBe('failed');
    expect(messages[0].ack).toHaveBeenCalledTimes(1);
  });

  it('24. invalid persisted destination finalizes acquired lease as failed without leaving it processing', async () => {
    const invalidDest = { ...baseDest, url: 'https://127.0.0.1/internal' };
    const jobs = [makeJob()];
    const attempts: MockAttempt[] = [];
    const db = createStatefulMockDb([invalidDest], jobs, attempts);
    const fetchMock = vi.fn();

    const { batch, messages } = makeBatch([{ jobId: 'job_1' }]);
    await handleWebhookQueue(
      batch,
      {
        DB: db,
        WEBHOOK_QUEUE: { send: vi.fn() } as unknown as Queue<WebhookQueueMessage>,
        RATE_LIMITER: allowingRateLimiter(),
      } as WebhookBindings,
      new DeliveryService(fetchMock as unknown as typeof fetch),
    );

    expect(fetchMock).not.toHaveBeenCalled();
    expect(jobs[0].status).toBe('failed');
    expect(jobs[0].lock_owner).toBeNull();
    expect(jobs[0].lease_attempt_number).toBeNull();
    expect(attempts).toHaveLength(0);
    expect(messages[0].ack).toHaveBeenCalledTimes(1);
  });
});
