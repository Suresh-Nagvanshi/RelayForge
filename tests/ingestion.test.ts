import { describe, expect, it, vi } from 'vitest';
import { app } from '../src/index.js';
import type { WebhookBindings } from '../src/routes/webhook.routes.js';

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
  queue_published_at: string | null;
}

function createMockDb(destinations: MockDestination[], jobs: MockJob[] = []) {
  return {
    prepare(sql: string) {
      let bound: unknown[] = [];
      const stmt = {
        bind(...args: unknown[]) {
          bound = args;
          return stmt;
        },
        async first<T>() {
          if (sql.includes('FROM webhook_destinations')) {
            const [tenantId, url] = bound as [string, string];
            const found = destinations.find(
              (d) => d.tenant_id === tenantId && d.url === url && d.is_active === 1,
            );
            return (found ?? null) as T | null;
          }
          if (sql.includes('FROM webhook_jobs')) {
            const [tenantId, eventId, destinationId] = bound as [string, string, string];
            const found = jobs.find(
              (j) =>
                j.tenant_id === tenantId &&
                j.event_id === eventId &&
                j.destination_id === destinationId,
            );
            return (found ?? null) as T | null;
          }
          return null;
        },
        async run() {
          if (sql.includes('INSERT INTO webhook_jobs')) {
            const [id, tenantId, destinationId, eventId, eventType, payloadJson, maxAttempts] =
              bound as [string, string, string, string, string, string, number];
            const exists = jobs.some(
              (j) =>
                j.tenant_id === tenantId &&
                j.event_id === eventId &&
                j.destination_id === destinationId,
            );
            if (exists) {
              return { meta: { changes: 0 } };
            }
            jobs.push({
              id,
              tenant_id: tenantId,
              destination_id: destinationId,
              event_id: eventId,
              event_type: eventType,
              payload_json: payloadJson,
              status: 'queued',
              attempt_count: 0,
              max_attempts: maxAttempts,
              queue_published_at: null,
            });
            return { meta: { changes: 1 } };
          }
          if (sql.includes('UPDATE webhook_jobs') && sql.includes('queue_published_at')) {
            const [publishedAt, , jobId] = bound as [string, string, string];
            const job = jobs.find((j) => j.id === jobId);
            if (job) {
              job.queue_published_at = publishedAt;
              return { meta: { changes: 1 } };
            }
            return { meta: { changes: 0 } };
          }
          return { meta: { changes: 0 } };
        },
      };
      return stmt;
    },
  } as unknown as D1Database;
}

const KEY_TENANT_A = 'rf_live_tenant_a_0123456789abcdef0123456789abcdef';
const KEY_TENANT_B = 'rf_live_tenant_b_0123456789abcdef0123456789abcdef';

function createEnv(
  destinations: MockDestination[],
  jobs: MockJob[] = [],
  queueImpl?: (msg: unknown) => Promise<void>,
): WebhookBindings {
  return {
    API_KEYS: JSON.stringify({
      [KEY_TENANT_A]: 'tenant_a',
      [KEY_TENANT_B]: 'tenant_b',
    }),
    DB: createMockDb(destinations, jobs),
    WEBHOOK_QUEUE: {
      send: vi.fn(queueImpl ?? (async () => {})),
    } as unknown as Queue<{ jobId: string }>,
    RATE_LIMITER: {} as WebhookBindings['RATE_LIMITER'],
  };
}

describe('POST /api/webhooks/dispatch', () => {
  const destinations: MockDestination[] = [
    {
      id: 'dest_a',
      tenant_id: 'tenant_a',
      url: 'https://target-server.com/endpoint',
      normalized_hostname: 'target-server.com',
      max_attempts: 4,
      is_active: 1,
    },
  ];

  it('returns HTTP 202 on valid dispatch and updates queue_published_at', async () => {
    const jobs: MockJob[] = [];
    const env = createEnv(destinations, jobs);

    const res = await app.request(
      '/api/webhooks/dispatch',
      {
        method: 'POST',
        headers: {
          'Content-Type': 'application/json',
          Authorization: `Bearer ${KEY_TENANT_A}`,
        },
        body: JSON.stringify({
          destinationUrl: 'https://target-server.com/endpoint',
          eventId: 'evt_123456',
          payload: { event: 'user.signup', userId: 'usr_999' },
        }),
      },
      env,
    );

    expect(res.status).toBe(202);
    const body = (await res.json()) as { status: string; jobId: string };
    expect(body.status).toBe('queued');
    expect(body.jobId).toBeTruthy();
    expect(jobs).toHaveLength(1);
    expect(jobs[0].queue_published_at).not.toBeNull();
    expect(env.WEBHOOK_QUEUE.send).toHaveBeenCalledWith({ jobId: body.jobId });
  });

  it('returns HTTP 400 on invalid request payload or SSRF/non-HTTPS URL', async () => {
    const env = createEnv(destinations);

    const res = await app.request(
      '/api/webhooks/dispatch',
      {
        method: 'POST',
        headers: {
          'Content-Type': 'application/json',
          Authorization: `Bearer ${KEY_TENANT_A}`,
        },
        body: JSON.stringify({
          destinationUrl: 'http://127.0.0.1/internal',
          eventId: '',
          payload: {},
        }),
      },
      env,
    );

    expect(res.status).toBe(400);
  });

  it('rejects missing or invalid API key with HTTP 401', async () => {
    const env = createEnv(destinations);

    const missingRes = await app.request(
      '/api/webhooks/dispatch',
      {
        method: 'POST',
        headers: { 'Content-Type': 'application/json' },
        body: JSON.stringify({
          destinationUrl: 'https://target-server.com/endpoint',
          eventId: 'evt_1',
          payload: {},
        }),
      },
      env,
    );
    expect(missingRes.status).toBe(401);

    const invalidRes = await app.request(
      '/api/webhooks/dispatch',
      {
        method: 'POST',
        headers: {
          'Content-Type': 'application/json',
          'X-API-Key': 'wrong_key_0123456789abcdef0123456789abcdef',
        },
        body: JSON.stringify({
          destinationUrl: 'https://target-server.com/endpoint',
          eventId: 'evt_1',
          payload: {},
        }),
      },
      env,
    );
    expect(invalidRes.status).toBe(401);
  });

  it('prevents a tenant from accessing another tenant destination', async () => {
    const env = createEnv(destinations);

    const res = await app.request(
      '/api/webhooks/dispatch',
      {
        method: 'POST',
        headers: {
          'Content-Type': 'application/json',
          Authorization: `Bearer ${KEY_TENANT_B}`,
        },
        body: JSON.stringify({
          destinationUrl: 'https://target-server.com/endpoint',
          eventId: 'evt_cross_tenant',
          payload: {},
        }),
      },
      env,
    );

    expect(res.status).toBe(404);
  });

  it('does not mark queue_published_at when queue publishing fails', async () => {
    const jobs: MockJob[] = [];
    const env = createEnv(destinations, jobs, async () => {
      throw new Error('Queue unavailable');
    });

    const res = await app.request(
      '/api/webhooks/dispatch',
      {
        method: 'POST',
        headers: {
          'Content-Type': 'application/json',
          Authorization: `Bearer ${KEY_TENANT_A}`,
        },
        body: JSON.stringify({
          destinationUrl: 'https://target-server.com/endpoint',
          eventId: 'evt_queue_fail',
          payload: { ok: true },
        }),
      },
      env,
    );

    expect(res.status).toBe(503);
    expect(jobs).toHaveLength(1);
    expect(jobs[0].queue_published_at).toBeNull();
  });

  it('returns HTTP 500 for missing, empty, malformed, short, or duplicate API_KEYS config', async () => {
    const badConfigs = [
      undefined,
      '',
      '{bad json',
      '{"":"tenant_a"}',
      '{"short_key":"tenant_a"}',
      `{"${KEY_TENANT_A}":""}`,
      `{"${KEY_TENANT_A}":"tenant_a","${KEY_TENANT_A}":"tenant_b"}`,
      `${KEY_TENANT_A}:tenant_a,${KEY_TENANT_A}:tenant_b`,
    ];

    for (const apiKeys of badConfigs) {
      const env = createEnv(destinations);
      env.API_KEYS = apiKeys;
      const res = await app.request(
        '/api/webhooks/dispatch',
        {
          method: 'POST',
          headers: {
            'Content-Type': 'application/json',
            Authorization: `Bearer ${KEY_TENANT_A}`,
          },
          body: JSON.stringify({
            destinationUrl: 'https://target-server.com/endpoint',
            eventId: 'evt_cfg',
            payload: {},
          }),
        },
        env,
      );
      expect(res.status).toBe(500);
      expect(env.WEBHOOK_QUEUE.send).not.toHaveBeenCalled();
    }
  });

  it('supports lowercase bearer, matching dual headers, and rejects malformed/conflicting headers', async () => {
    const env = createEnv(destinations, []);

    const lowerRes = await app.request(
      '/api/webhooks/dispatch',
      {
        method: 'POST',
        headers: {
          'Content-Type': 'application/json',
          Authorization: `bearer ${KEY_TENANT_A}`,
        },
        body: JSON.stringify({
          destinationUrl: 'https://target-server.com/endpoint',
          eventId: 'evt_lower',
          payload: {},
        }),
      },
      env,
    );
    expect(lowerRes.status).toBe(202);

    const matchingRes = await app.request(
      '/api/webhooks/dispatch',
      {
        method: 'POST',
        headers: {
          'Content-Type': 'application/json',
          Authorization: `Bearer ${KEY_TENANT_A}`,
          'X-API-Key': KEY_TENANT_A,
        },
        body: JSON.stringify({
          destinationUrl: 'https://target-server.com/endpoint',
          eventId: 'evt_match',
          payload: {},
        }),
      },
      env,
    );
    expect(matchingRes.status).toBe(202);

    const conflictRes = await app.request(
      '/api/webhooks/dispatch',
      {
        method: 'POST',
        headers: {
          'Content-Type': 'application/json',
          Authorization: `Bearer ${KEY_TENANT_A}`,
          'X-API-Key': KEY_TENANT_B,
        },
        body: JSON.stringify({
          destinationUrl: 'https://target-server.com/endpoint',
          eventId: 'evt_conflict',
          payload: {},
        }),
      },
      env,
    );
    expect(conflictRes.status).toBe(401);

    const malformedRes = await app.request(
      '/api/webhooks/dispatch',
      {
        method: 'POST',
        headers: {
          'Content-Type': 'application/json',
          Authorization: `Basic ${KEY_TENANT_A}`,
        },
        body: JSON.stringify({
          destinationUrl: 'https://target-server.com/endpoint',
          eventId: 'evt_malformed',
          payload: {},
        }),
      },
      env,
    );
    expect(malformedRes.status).toBe(401);
  });
});
