import { describe, expect, it, vi } from 'vitest';
import { DeliveryService } from '../src/services/delivery.service.js';
import { decideNextJobState } from '../src/services/retry.service.js';
import { calculateRetryDelayMs, parseRetryAfterMs } from '../src/utils/backoff.js';

const baseReq = {
  jobId: 'job_1',
  attemptId: 'att_1',
  destinationUrl: 'https://example.com/webhook',
  eventId: 'evt_1',
  eventType: 'user.signup',
  payloadJson: '{"ok":true}',
};

describe('DeliveryService classification (Stage 5A)', () => {
  it('2xx -> success and non-retryable', async () => {
    const service = new DeliveryService(
      vi.fn(async () => new Response('ok', { status: 202 })) as unknown as typeof fetch,
    );
    const res = await service.deliver(baseReq);
    expect(res.attemptStatus).toBe('success');
    expect(res.retryable).toBe(false);
    expect(res.httpStatus).toBe(202);
  });

  it('429 -> rate_limited, retryable, and captures Retry-After header', async () => {
    const service = new DeliveryService(
      vi.fn(
        async () =>
          new Response('slow down', {
            status: 429,
            headers: { 'Retry-After': '15' },
          }),
      ) as unknown as typeof fetch,
    );
    const res = await service.deliver(baseReq);
    expect(res.attemptStatus).toBe('rate_limited');
    expect(res.retryable).toBe(true);
    expect(res.httpStatus).toBe(429);
    expect(res.retryAfterHeader).toBe('15');
  });

  it('408 -> timeout and retryable', async () => {
    const service = new DeliveryService(
      vi.fn(async () => new Response('request timeout', { status: 408 })) as unknown as typeof fetch,
    );
    const res = await service.deliver(baseReq);
    expect(res.attemptStatus).toBe('timeout');
    expect(res.retryable).toBe(true);
    expect(res.httpStatus).toBe(408);
  });

  it('500 / 503 -> failed and retryable', async () => {
    for (const status of [500, 503]) {
      const service = new DeliveryService(
        vi.fn(async () => new Response('err', { status })) as unknown as typeof fetch,
      );
      const res = await service.deliver(baseReq);
      expect(res.attemptStatus).toBe('failed');
      expect(res.retryable).toBe(true);
      expect(res.httpStatus).toBe(status);
    }
  });

  it('other 4xx (e.g. 400, 404) -> failed and non-retryable', async () => {
    for (const status of [400, 404]) {
      const service = new DeliveryService(
        vi.fn(async () => new Response('bad', { status })) as unknown as typeof fetch,
      );
      const res = await service.deliver(baseReq);
      expect(res.attemptStatus).toBe('failed');
      expect(res.retryable).toBe(false);
      expect(res.httpStatus).toBe(status);
    }
  });

  it('3xx (e.g. 302) -> failed and non-retryable', async () => {
    const service = new DeliveryService(
      vi.fn(async () => new Response(null, { status: 302 })) as unknown as typeof fetch,
    );
    const res = await service.deliver(baseReq);
    expect(res.attemptStatus).toBe('failed');
    expect(res.retryable).toBe(false);
    expect(res.httpStatus).toBe(302);
  });

  it('client timeout -> timeout and retryable', async () => {
    const service = new DeliveryService(
      vi.fn(async () => {
        const err = new Error('Timed out');
        err.name = 'TimeoutError';
        throw err;
      }) as unknown as typeof fetch,
    );
    const res = await service.deliver(baseReq);
    expect(res.attemptStatus).toBe('timeout');
    expect(res.retryable).toBe(true);
    expect(res.httpStatus).toBeNull();
  });

  it('network error -> unknown and retryable', async () => {
    const service = new DeliveryService(
      vi.fn(async () => {
        throw new TypeError('fetch failed: ECONNREFUSED');
      }) as unknown as typeof fetch,
    );
    const res = await service.deliver(baseReq);
    expect(res.attemptStatus).toBe('unknown');
    expect(res.retryable).toBe(true);
    expect(res.httpStatus).toBeNull();
  });

  it('unknown transport error -> unknown and retryable', async () => {
    const service = new DeliveryService(
      vi.fn(async () => {
        throw 'unexpected string error';
      }) as unknown as typeof fetch,
    );
    const res = await service.deliver(baseReq);
    expect(res.attemptStatus).toBe('unknown');
    expect(res.retryable).toBe(true);
    expect(res.httpStatus).toBeNull();
  });
});

describe('decideNextJobState (Stage 5A)', () => {
  it('retryable failure on attempts 1, 2, and 3 -> retrying', () => {
    for (const attempt of [1, 2, 3]) {
      expect(
        decideNextJobState({ attemptStatus: 'failed', retryable: true }, attempt, 4),
      ).toBe('retrying');
    }
  });

  it('retryable failure on attempt 4 -> dead_letter', () => {
    expect(
      decideNextJobState({ attemptStatus: 'rate_limited', retryable: true }, 4, 4),
    ).toBe('dead_letter');
  });

  it('permanent failure before attempt 4 -> failed', () => {
    expect(
      decideNextJobState({ attemptStatus: 'failed', retryable: false }, 1, 4),
    ).toBe('failed');
  });

  it('success on any valid attempt -> success', () => {
    for (const attempt of [1, 2, 3, 4]) {
      expect(
        decideNextJobState({ attemptStatus: 'success', retryable: false }, attempt, 4),
      ).toBe('success');
    }
  });
});

describe('Backoff & Retry-After (Stage 5B)', () => {
  const now = new Date('2026-12-16T12:00:00.000Z');

  it('computes 2s, 4s, 8s for attempts 1, 2, 3 and null for attempt 4 or invalid counts', () => {
    expect(calculateRetryDelayMs({ attemptCount: 1 })).toBe(2000);
    expect(calculateRetryDelayMs({ attemptCount: 2 })).toBe(4000);
    expect(calculateRetryDelayMs({ attemptCount: 3 })).toBe(8000);
    expect(calculateRetryDelayMs({ attemptCount: 4 })).toBeNull();
    expect(calculateRetryDelayMs({ attemptCount: 0 })).toBeNull();
    expect(calculateRetryDelayMs({ attemptCount: -1 })).toBeNull();
  });

  it('parses Retry-After integer seconds and caps at maxDelayMs', () => {
    expect(parseRetryAfterMs('12', now, 300_000)).toBe(12_000);
    expect(parseRetryAfterMs('600', now, 300_000)).toBe(300_000);
  });

  it('parses Retry-After HTTP-date in the future and rejects past/invalid/missing values', () => {
    const futureDate = new Date(now.getTime() + 25_000).toUTCString();
    const pastDate = new Date(now.getTime() - 10_000).toUTCString();

    expect(parseRetryAfterMs(futureDate, now, 300_000)).toBe(25_000);
    expect(parseRetryAfterMs(pastDate, now, 300_000)).toBeNull();
    expect(parseRetryAfterMs('not-a-date', now, 300_000)).toBeNull();
    expect(parseRetryAfterMs(null, now, 300_000)).toBeNull();
  });

  it('uses Retry-After when valid and falls back to exponential backoff when invalid', () => {
    expect(
      calculateRetryDelayMs({ attemptCount: 1, retryAfterHeader: '15', now }),
    ).toBe(15_000);
    expect(
      calculateRetryDelayMs({ attemptCount: 2, retryAfterHeader: 'invalid', now }),
    ).toBe(4000);
  });

  it('applies deterministic bounded jitter with injected randomFn and never returns negative', () => {
    expect(
      calculateRetryDelayMs({
        attemptCount: 1,
        jitterFactor: 0.2,
        randomFn: () => 0,
      }),
    ).toBe(1600);
    expect(
      calculateRetryDelayMs({
        attemptCount: 1,
        jitterFactor: 0.2,
        randomFn: () => 1,
      }),
    ).toBe(2400);
    expect(
      calculateRetryDelayMs({
        attemptCount: 1,
        jitterFactor: 1.5,
        randomFn: () => 0,
      }),
    ).toBe(0);
  });
});
