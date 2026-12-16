import { describe, expect, it, vi } from 'vitest';
import worker, { app, runScheduledMaintenance } from '../src/index.js';
import type { WebhookBindings } from '../src/routes/webhook.routes.js';
import type { WebhookQueueMessage } from '../src/services/ingestion.service.js';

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
});
