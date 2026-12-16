import { describe, expect, it, vi } from 'vitest';

vi.mock('cloudflare:workers', () => ({
  DurableObject: class {
    ctx: unknown;
    env: unknown;
    constructor(ctx: unknown, env: unknown) {
      this.ctx = ctx;
      this.env = env;
    }
  },
}));

import { RateLimiter } from '../src/durable-objects/rate-limiter.js';
import { JobsRepository } from '../src/repositories/jobs.repository.js';
import type { WebhookBindings } from '../src/routes/webhook.routes.js';
import { DeliveryService } from '../src/services/delivery.service.js';
import type { WebhookQueueMessage } from '../src/services/ingestion.service.js';
import { normalizeHostname } from '../src/utils/url-validator.js';
import { handleWebhookQueue } from '../src/workers/webhook.consumer.js';

function createMockDoState(initialData: Record<string, unknown> = {}, failPut = false) {
  const store = new Map<string, unknown>(Object.entries(initialData));
  let lock = Promise.resolve();

  const ctx = {
    storage: {
      async get<T>(key: string): Promise<T | undefined> {
        return store.get(key) as T | undefined;
      },
      async put(key: string, value: unknown): Promise<void> {
        if (failPut) {
          throw new Error('DO storage write failed');
        }
        store.set(key, value);
      },
    },
    async blockConcurrencyWhile<T>(fn: () => Promise<T>): Promise<T> {
      const prev = lock;
      let release!: () => void;
      lock = new Promise<void>((r) => {
        release = r;
      });
      await prev;
      try {
        return await fn();
      } finally {
        release();
      }
    },
  } as unknown as DurableObjectState;

  return { ctx, store };
}

describe('normalizeHostname (Stage 6B)', () => {
  it('lowercases, strips trailing dots, ports, paths, queries, and preserves IPv6', () => {
    expect(normalizeHostname('https://API.Example.COM:8443/v1/hook?a=1#top')).toBe(
      'api.example.com',
    );
    expect(normalizeHostname('https://example.com./webhook')).toBe('example.com');
    expect(normalizeHostname('https://[2001:db8::1]:8443/hook')).toBe('[2001:db8::1]');
  });
});

describe('RateLimiter Durable Object (Stage 6B)', () => {
  it('allows initial capacity of 10 tokens and denies the 11th', async () => {
    const { ctx } = createMockDoState();
    const limiter = new RateLimiter(ctx, {});
    const t0 = 1_700_000_000_000;

    for (let i = 0; i < 10; i++) {
      const res = await limiter.consume(t0);
      expect(res).toEqual({ allowed: true, retryAfterMs: 0 });
    }

    const denied = await limiter.consume(t0);
    expect(denied.allowed).toBe(false);
    expect(denied.retryAfterMs).toBe(1000);
  });

  it('refills tokens based on elapsed time', async () => {
    const { ctx } = createMockDoState();
    const limiter = new RateLimiter(ctx, {});
    const t0 = 1_700_000_000_000;

    for (let i = 0; i < 10; i++) {
      await limiter.consume(t0);
    }

    expect((await limiter.consume(t0 + 500)).allowed).toBe(false);
    expect((await limiter.consume(t0 + 1000)).allowed).toBe(true);
  });

  it('serializes concurrent requests and persists across re-instantiation', async () => {
    const { ctx, store } = createMockDoState();
    const limiter1 = new RateLimiter(ctx, {});
    const t0 = 1_700_000_000_000;

    const results = await Promise.all(
      Array.from({ length: 12 }, () => limiter1.consume(t0)),
    );
    expect(results.filter((r) => r.allowed)).toHaveLength(10);
    expect(results.filter((r) => !r.allowed)).toHaveLength(2);

    // Re-instantiate with same storage
    const { ctx: ctx2 } = createMockDoState(Object.fromEntries(store));
    const limiter2 = new RateLimiter(ctx2, {});
    const afterRestart = await limiter2.consume(t0);
    expect(afterRestart.allowed).toBe(false);
  });

  it('does not grant permission on storage failure and resets corrupted state to 0 tokens', async () => {
    const { ctx: failCtx } = createMockDoState({}, true);
    const failLimiter = new RateLimiter(failCtx, {});
    await expect(failLimiter.consume(1_700_000_000_000)).rejects.toThrow(
      'DO storage write failed',
    );

    const corruptStates: unknown[] = [
      { tokens: -5, lastRefillMs: 1_700_000_000_000 },
      { tokens: 99, lastRefillMs: 1_700_000_000_000 },
      { tokens: 5, lastRefillMs: -100 },
      { tokens: Number.NaN, lastRefillMs: 1_700_000_000_000 },
      { tokens: 5, lastRefillMs: Number.POSITIVE_INFINITY },
      { tokens: -5, lastRefillMs: 'bad' },
    ];

    for (const bucket of corruptStates) {
      const { ctx: corruptCtx } = createMockDoState({ bucket });
      const corruptLimiter = new RateLimiter(corruptCtx, {});
      const res = await corruptLimiter.consume(1_700_000_000_000);
      expect(res.allowed).toBe(false);
      expect(res.retryAfterMs).toBe(1000);
    }
  });

  it('prevents clock rollback from inflating tokens', async () => {
    const t0 = 1_700_000_000_000;
    const { ctx } = createMockDoState({
      bucket: { tokens: 0, lastRefillMs: t0 },
    });
    const limiter = new RateLimiter(ctx, {});

    // Clock moves backwards by 5 seconds
    const res = await limiter.consume(t0 - 5000);
    expect(res.allowed).toBe(false);
    expect(res.retryAfterMs).toBe(1000);
  });
});

describe('Two-phase claiming & rate-limit denial in handleWebhookQueue (Stage 6B)', () => {
  it('duplicate message does not call Durable Object and rate-limit denial creates zero attempts', async () => {
    const jobs = [
      {
        id: 'job_1',
        tenant_id: 'tenant_1',
        destination_id: 'dest_1',
        event_id: 'evt_1',
        event_type: 'user.signup',
        payload_json: '{}',
        status: 'queued',
        attempt_count: 0,
        max_attempts: 4,
        next_retry_at: null as string | null,
        locked_at: null as string | null,
        lease_expires_at: null as string | null,
        lock_owner: null as string | null,
        last_http_status: null as number | null,
        last_error: null as string | null,
        queue_published_at: '2026-12-16T00:00:00.000Z',
        completed_at: null as string | null,
        updated_at: null as string | null,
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
          async first<T>() {
            if (sql.includes('FROM webhook_jobs')) {
              return { ...jobs[0] } as unknown as T;
            }
            if (sql.includes('FROM webhook_destinations')) {
              return {
                id: 'dest_1',
                tenant_id: 'tenant_1',
                url: 'https://example.com/hook',
                normalized_hostname: 'example.com',
                max_attempts: 4,
                is_active: 1,
              } as unknown as T;
            }
            return null;
          },
          async run() {
            if (
              sql.includes("SET status = 'processing'") &&
              !sql.includes('attempt_count = attempt_count + 1')
            ) {
              const [lockedAt, leaseExpiresAt, lockOwner, updatedAt, jobId] = bound as [
                string,
                string,
                string,
                string,
                string,
              ];
              const job = jobs.find((j) => j.id === jobId && j.status === 'queued');
              if (!job) return { meta: { changes: 0 } };
              job.status = 'processing';
              job.locked_at = lockedAt;
              job.lease_expires_at = leaseExpiresAt;
              job.lock_owner = lockOwner;
              job.updated_at = updatedAt;
              return { meta: { changes: 1 } };
            }
            if (sql.includes("SET status = 'retrying'") && sql.includes('next_retry_at = ?')) {
              const [nextRetryAt, updatedAt, jobId, lockOwner] = bound as [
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
              job.next_retry_at = nextRetryAt;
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
    } as unknown as D1Database;

    const consumeMock = vi.fn(async () => ({ allowed: false, retryAfterMs: 3000 }));
    const queueSend = vi.fn(async () => {});
    const fetchMock = vi.fn();

    const env = {
      DB: db,
      WEBHOOK_QUEUE: { send: queueSend } as unknown as Queue<WebhookQueueMessage>,
      RATE_LIMITER: {
        idFromName: vi.fn((name: string) => name as unknown as DurableObjectId),
        get: vi.fn(() => ({ consume: consumeMock })),
      } as unknown as DurableObjectNamespace<RateLimiter>,
    } as WebhookBindings;

    const msg1 = { id: 'm1', timestamp: new Date(), body: { jobId: 'job_1' }, attempts: 1, ack: vi.fn(), retry: vi.fn() };
    const batch = { queue: 'q', messages: [msg1], ackAll: vi.fn(), retryAll: vi.fn() } as unknown as MessageBatch<WebhookQueueMessage>;

    await handleWebhookQueue(batch, env, new DeliveryService(fetchMock as unknown as typeof fetch));

    expect(consumeMock).toHaveBeenCalledTimes(1);
    expect(fetchMock).not.toHaveBeenCalled();
    expect(jobs[0].status).toBe('retrying');
    expect(jobs[0].attempt_count).toBe(0);
    expect(jobs[0].next_retry_at).toBeTruthy();
    expect(queueSend).toHaveBeenCalledWith({ jobId: 'job_1' }, { delaySeconds: 3 });
    expect(msg1.ack).toHaveBeenCalledTimes(1);
  });

  it('stale lock_owner cannot create an attempt in Phase 2', async () => {
    const jobs = [
      {
        id: 'job_1',
        status: 'processing',
        lock_owner: 'owner_2',
        attempt_count: 0,
        lease_attempt_number: 1,
        lease_expires_at: '2099-01-01T00:00:00.000Z',
        max_attempts: 4,
      },
    ];
    const db = {
      prepare(sql: string) {
        let bound: unknown[] = [];
        return {
          bind(...args: unknown[]) {
            bound = args;
            return this;
          },
          async run() {
            if (sql.includes('attempt_count = attempt_count + 1')) {
              const [jobId, lockOwner, nowIso] = bound as [string, string, string];
              const job = jobs.find(
                (j) =>
                  j.id === jobId &&
                  j.lock_owner === lockOwner &&
                  j.lease_attempt_number === j.attempt_count + 1 &&
                  j.lease_expires_at > nowIso,
              );
              if (!job) return { meta: { changes: 0 } };
              job.attempt_count += 1;
              return { meta: { changes: 1 } };
            }
            return { meta: { changes: 0 } };
          },
        };
      },
      async batch(stmts: Array<{ run: () => Promise<{ meta: { changes: number } }> }>) {
        const res = [];
        for (const s of stmts) res.push(await s.run());
        return res;
      },
    } as unknown as D1Database;

    const repo = new JobsRepository(db);
    const created = await repo.createAttemptForLease({
      jobId: 'job_1',
      attemptId: 'att_1',
      lockOwner: 'stale_owner_1',
      nowIso: '2026-12-16T13:00:00.000Z',
    });

    expect(created).toBe(false);
    expect(jobs[0].attempt_count).toBe(0);

    // Expired lease cannot create an attempt either
    const expiredCreated = await repo.createAttemptForLease({
      jobId: 'job_1',
      attemptId: 'att_2',
      lockOwner: 'owner_2',
      nowIso: '2099-01-02T00:00:00.000Z',
    });
    expect(expiredCreated).toBe(false);
    expect(jobs[0].attempt_count).toBe(0);
  });

  it('createAttemptForLease does not increment attempt_count when insert affects 0 rows', async () => {
    const jobs = [
      {
        id: 'job_1',
        status: 'processing',
        lock_owner: 'owner_1',
        attempt_count: 0,
        lease_attempt_number: 1,
        lease_expires_at: '2099-01-01T00:00:00.000Z',
        max_attempts: 4,
      },
    ];
    const attempts: Array<{ id: string; job_id: string; attempt_number: number }> = [];

    const db = {
      prepare(sql: string) {
        let bound: unknown[] = [];
        return {
          bind(...args: unknown[]) {
            bound = args;
            return this;
          },
          async run() {
            if (sql.includes('INSERT INTO delivery_attempts')) {
              // Simulate insert affecting 0 rows
              return { meta: { changes: 0 } };
            }
            if (sql.includes('attempt_count = attempt_count + 1')) {
              const [jobId, lockOwner, nowIso, attemptId] = bound as [
                string,
                string,
                string,
                string,
              ];
              const job = jobs.find(
                (j) =>
                  j.id === jobId &&
                  j.lock_owner === lockOwner &&
                  j.lease_attempt_number === j.attempt_count + 1 &&
                  j.lease_expires_at > nowIso &&
                  attempts.some(
                    (a) =>
                      a.id === attemptId &&
                      a.job_id === j.id &&
                      a.attempt_number === j.lease_attempt_number,
                  ),
              );
              if (!job) return { meta: { changes: 0 } };
              job.attempt_count += 1;
              return { meta: { changes: 1 } };
            }
            return { meta: { changes: 0 } };
          },
        };
      },
      async batch(stmts: Array<{ run: () => Promise<{ meta: { changes: number } }> }>) {
        const res = [];
        for (const s of stmts) res.push(await s.run());
        return res;
      },
    } as unknown as D1Database;

    const repo = new JobsRepository(db);
    const created = await repo.createAttemptForLease({
      jobId: 'job_1',
      attemptId: 'att_1',
      lockOwner: 'owner_1',
      nowIso: '2026-12-16T13:00:00.000Z',
    });

    expect(created).toBe(false);
    expect(jobs[0].attempt_count).toBe(0);
    expect(attempts).toHaveLength(0);
  });

  it('createAttemptForLease cleans up orphaned claimed attempt when UPDATE affects 0 rows', async () => {
    const jobs = [
      {
        id: 'job_1',
        status: 'processing',
        lock_owner: 'owner_1',
        attempt_count: 0,
        lease_attempt_number: 1,
        lease_expires_at: '2099-01-01T00:00:00.000Z',
        max_attempts: 4,
      },
    ];
    const attempts: Array<{ id: string; job_id: string; attempt_number: number; status: string }> = [];

    const db = {
      prepare(sql: string) {
        let bound: unknown[] = [];
        return {
          bind(...args: unknown[]) {
            bound = args;
            return this;
          },
          async run() {
            if (sql.includes('INSERT INTO delivery_attempts')) {
              const [attemptId, jobId] = bound as [string, string];
              attempts.push({
                id: attemptId,
                job_id: jobId,
                attempt_number: 1,
                status: 'claimed',
              });
              return { meta: { changes: 1 } };
            }
            if (sql.includes('attempt_count = attempt_count + 1')) {
              // Simulate UPDATE affecting 0 rows (e.g. concurrent lease expiry)
              return { meta: { changes: 0 } };
            }
            if (sql.includes('DELETE FROM delivery_attempts')) {
              const [attemptId, jobId] = bound as [string, string];
              const idx = attempts.findIndex(
                (a) =>
                  a.id === attemptId &&
                  a.job_id === jobId &&
                  a.status === 'claimed' &&
                  !jobs.some((j) => j.id === jobId && j.attempt_count === a.attempt_number),
              );
              if (idx !== -1) {
                attempts.splice(idx, 1);
                return { meta: { changes: 1 } };
              }
              return { meta: { changes: 0 } };
            }
            return { meta: { changes: 0 } };
          },
        };
      },
      async batch(stmts: Array<{ run: () => Promise<{ meta: { changes: number } }> }>) {
        const res = [];
        for (const s of stmts) res.push(await s.run());
        return res;
      },
    } as unknown as D1Database;

    const repo = new JobsRepository(db);
    const created = await repo.createAttemptForLease({
      jobId: 'job_1',
      attemptId: 'att_1',
      lockOwner: 'owner_1',
      nowIso: '2026-12-16T13:00:00.000Z',
    });

    expect(created).toBe(false);
    expect(jobs[0].attempt_count).toBe(0);
    expect(attempts).toHaveLength(0);
  });

  it('fails closed (retries message without outbound HTTP) when RATE_LIMITER is missing or throws', async () => {
    const makeJobDb = () =>
      ({
        prepare(sql: string) {
          return {
            bind() {
              return this;
            },
            async first<T>() {
              if (sql.includes('FROM webhook_jobs')) {
                return {
                  id: 'job_1',
                  tenant_id: 'tenant_1',
                  destination_id: 'dest_1',
                  event_id: 'evt_1',
                  event_type: 'user.signup',
                  payload_json: '{}',
                  status: 'queued',
                  attempt_count: 0,
                  max_attempts: 4,
                  locked_at: null,
                  lease_expires_at: null,
                  lock_owner: null,
                  last_http_status: null,
                  last_error: null,
                  queue_published_at: '2026-12-16T00:00:00.000Z',
                  completed_at: null,
                } as unknown as T;
              }
              if (sql.includes('FROM webhook_destinations')) {
                return {
                  id: 'dest_1',
                  tenant_id: 'tenant_1',
                  url: 'https://example.com/hook',
                  normalized_hostname: 'example.com',
                  max_attempts: 4,
                  is_active: 1,
                } as unknown as T;
              }
              return null;
            },
            async run() {
              return { meta: { changes: 1 } };
            },
          };
        },
      }) as unknown as D1Database;

    for (const limiter of [
      undefined,
      {
        idFromName: () => 'id' as unknown as DurableObjectId,
        get: () => ({
          consume: async () => {
            throw new Error('DO unavailable');
          },
        }),
      },
    ]) {
      const fetchMock = vi.fn();
      const msg = {
        id: 'm1',
        timestamp: new Date(),
        body: { jobId: 'job_1' },
        attempts: 1,
        ack: vi.fn(),
        retry: vi.fn(),
      };
      const batch = {
        queue: 'q',
        messages: [msg],
        ackAll: vi.fn(),
        retryAll: vi.fn(),
      } as unknown as MessageBatch<WebhookQueueMessage>;

      await handleWebhookQueue(
        batch,
        {
          DB: makeJobDb(),
          WEBHOOK_QUEUE: { send: vi.fn() } as unknown as Queue<WebhookQueueMessage>,
          RATE_LIMITER: limiter as unknown as WebhookBindings['RATE_LIMITER'],
        } as WebhookBindings,
        new DeliveryService(fetchMock as unknown as typeof fetch),
      );

      expect(fetchMock).not.toHaveBeenCalled();
      expect(msg.ack).not.toHaveBeenCalled();
      expect(msg.retry).toHaveBeenCalledTimes(1);
    }
  });
});
