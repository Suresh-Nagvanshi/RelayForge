import { describe, expect, it, vi } from 'vitest';
import { DeliveryService } from '../src/services/delivery.service.js';
import { decideNextJobState } from '../src/services/retry.service.js';

const baseReq = {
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

  it('429 -> rate_limited and retryable', async () => {
    const service = new DeliveryService(
      vi.fn(async () => new Response('slow down', { status: 429 })) as unknown as typeof fetch,
    );
    const res = await service.deliver(baseReq);
    expect(res.attemptStatus).toBe('rate_limited');
    expect(res.retryable).toBe(true);
    expect(res.httpStatus).toBe(429);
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
