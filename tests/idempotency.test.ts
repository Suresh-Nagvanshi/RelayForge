import { describe, expect, it, vi } from 'vitest';
import { JobsRepository } from '../src/repositories/jobs.repository.js';
import { IdempotencyService } from '../src/services/idempotency.service.js';
import { IngestionService, QueuePublishError } from '../src/services/ingestion.service.js';

const baseDest = {
  id: 'dest_a',
  tenant_id: 'tenant_a',
  url: 'https://target-server.com/endpoint',
  normalized_hostname: 'target-server.com',
  max_attempts: 4,
  is_active: 1,
};

const baseInput = {
  destinationUrl: 'https://target-server.com/endpoint',
  eventId: 'evt_dup_1',
  eventType: 'webhook.dispatch',
  payload: { hello: 'world' },
};

describe('IdempotencyService & IngestionService outbox recovery', () => {
  it('1. duplicate request with already-published job does not publish again', async () => {
    const existingJob = {
      id: 'job_existing_1',
      tenant_id: 'tenant_a',
      destination_id: 'dest_a',
      event_id: 'evt_dup_1',
      status: 'queued',
      queue_published_at: '2026-12-15T00:00:00.000Z',
    };

    const jobsRepo = {
      findDestinationByTenantAndUrl: vi.fn(async () => baseDest),
      findJobByIdempotencyKey: vi.fn(async () => existingJob),
      createJob: vi.fn(),
      markQueuePublished: vi.fn(),
    } as unknown as JobsRepository;

    const queue = { send: vi.fn() } as unknown as Queue<{ jobId: string }>;
    const ingestion = new IngestionService(jobsRepo, new IdempotencyService(jobsRepo), queue);

    const result = await ingestion.dispatch('tenant_a', baseInput);

    expect(result).toEqual({
      status: 'queued',
      jobId: 'job_existing_1',
      deduplicated: true,
    });
    expect(jobsRepo.createJob).not.toHaveBeenCalled();
    expect(queue.send).not.toHaveBeenCalled();
    expect(jobsRepo.markQueuePublished).not.toHaveBeenCalled();
  });

  it('2. duplicate request with unpublished job republishes it and updates queue_published_at', async () => {
    const unpublishedJob = {
      id: 'job_unpub_1',
      tenant_id: 'tenant_a',
      destination_id: 'dest_a',
      event_id: 'evt_dup_1',
      status: 'queued',
      queue_published_at: null,
    };

    const jobsRepo = {
      findDestinationByTenantAndUrl: vi.fn(async () => baseDest),
      findJobByIdempotencyKey: vi.fn(async () => unpublishedJob),
      createJob: vi.fn(),
      markQueuePublished: vi.fn(async () => {}),
    } as unknown as JobsRepository;

    const queue = { send: vi.fn(async () => {}) } as unknown as Queue<{ jobId: string }>;
    const ingestion = new IngestionService(jobsRepo, new IdempotencyService(jobsRepo), queue);

    const result = await ingestion.dispatch('tenant_a', baseInput);

    expect(result).toEqual({
      status: 'queued',
      jobId: 'job_unpub_1',
      deduplicated: true,
    });
    expect(jobsRepo.createJob).not.toHaveBeenCalled();
    expect(queue.send).toHaveBeenCalledWith({ jobId: 'job_unpub_1' });
    expect(jobsRepo.markQueuePublished).toHaveBeenCalledWith(
      'job_unpub_1',
      expect.any(String),
    );
  });

  it('3. republish failure throws QueuePublishError (HTTP 503) and preserves queue_published_at = NULL', async () => {
    const unpublishedJob = {
      id: 'job_unpub_2',
      tenant_id: 'tenant_a',
      destination_id: 'dest_a',
      event_id: 'evt_dup_1',
      status: 'queued',
      queue_published_at: null,
    };

    const jobsRepo = {
      findDestinationByTenantAndUrl: vi.fn(async () => baseDest),
      findJobByIdempotencyKey: vi.fn(async () => unpublishedJob),
      createJob: vi.fn(),
      markQueuePublished: vi.fn(),
    } as unknown as JobsRepository;

    const queue = {
      send: vi.fn(async () => {
        throw new Error('Queue down');
      }),
    } as unknown as Queue<{ jobId: string }>;
    const ingestion = new IngestionService(jobsRepo, new IdempotencyService(jobsRepo), queue);

    await expect(ingestion.dispatch('tenant_a', baseInput)).rejects.toThrow(QueuePublishError);
    expect(jobsRepo.markQueuePublished).not.toHaveBeenCalled();
  });

  it('4. concurrent duplicate insertion (UNIQUE constraint failed) returns existing jobId', async () => {
    const racedJob = {
      id: 'job_raced_1',
      tenant_id: 'tenant_a',
      destination_id: 'dest_a',
      event_id: 'evt_dup_1',
      status: 'queued',
      queue_published_at: '2026-12-15T00:00:00.000Z',
    };

    const findJobByIdempotencyKey = vi
      .fn()
      .mockResolvedValueOnce(null)
      .mockResolvedValueOnce(racedJob);

    const jobsRepo = {
      findDestinationByTenantAndUrl: vi.fn(async () => baseDest),
      findJobByIdempotencyKey,
      createJob: vi.fn(async () => {
        throw new Error('UNIQUE constraint failed: webhook_jobs.tenant_id, webhook_jobs.event_id');
      }),
      markQueuePublished: vi.fn(),
    } as unknown as JobsRepository;

    const queue = { send: vi.fn() } as unknown as Queue<{ jobId: string }>;
    const ingestion = new IngestionService(jobsRepo, new IdempotencyService(jobsRepo), queue);

    const result = await ingestion.dispatch('tenant_a', baseInput);

    expect(result).toEqual({
      status: 'queued',
      jobId: 'job_raced_1',
      deduplicated: true,
    });
    expect(queue.send).not.toHaveBeenCalled();
  });

  it('5. unrelated database error is not treated as an idempotency conflict', async () => {
    const jobsRepo = {
      findDestinationByTenantAndUrl: vi.fn(async () => baseDest),
      findJobByIdempotencyKey: vi.fn(async () => null),
      createJob: vi.fn(async () => {
        throw new Error('D1_ERROR: database is locked');
      }),
      markQueuePublished: vi.fn(),
    } as unknown as JobsRepository;

    const queue = { send: vi.fn() } as unknown as Queue<{ jobId: string }>;
    const ingestion = new IngestionService(jobsRepo, new IdempotencyService(jobsRepo), queue);

    await expect(ingestion.dispatch('tenant_a', baseInput)).rejects.toThrow(
      'D1_ERROR: database is locked',
    );
    expect(queue.send).not.toHaveBeenCalled();
  });
});
