import { Hono } from 'hono';
import type { RateLimiter } from '../durable-objects/rate-limiter.js';
import { apiKeyAuth, type AuthBindings, type AuthVariables } from '../middleware/auth.js';
import { dispatchWebhookSchema } from '../middleware/validation.js';
import { JobsRepository } from '../repositories/jobs.repository.js';
import { IdempotencyService } from '../services/idempotency.service.js';
import {
  DestinationNotFoundError,
  IngestionService,
  QueuePublishError,
  type WebhookQueueMessage,
} from '../services/ingestion.service.js';

export interface WebhookBindings extends AuthBindings {
  DB: D1Database;
  WEBHOOK_QUEUE: Queue<WebhookQueueMessage>;
  RATE_LIMITER: DurableObjectNamespace<RateLimiter>;
  SIGNING_MASTER_KEY?: string;
}

export const webhookRoutes = new Hono<{
  Bindings: WebhookBindings;
  Variables: AuthVariables;
}>();

webhookRoutes.use('*', apiKeyAuth);

webhookRoutes.post('/dispatch', async (c) => {
  let rawBody: unknown;
  try {
    rawBody = await c.req.json();
  } catch {
    return c.json({ error: 'Invalid JSON request body' }, 400);
  }

  const parsed = dispatchWebhookSchema.safeParse(rawBody);
  if (!parsed.success) {
    return c.json(
      {
        error: 'Validation failed',
        details: parsed.error.flatten(),
      },
      400,
    );
  }

  const tenantId = c.get('tenantId');
  const jobsRepo = new JobsRepository(c.env.DB);
  const idempotency = new IdempotencyService(jobsRepo);
  const ingestion = new IngestionService(jobsRepo, idempotency, c.env.WEBHOOK_QUEUE);

  try {
    const result = await ingestion.dispatch(tenantId, parsed.data);
    return c.json(
      {
        status: result.status,
        jobId: result.jobId,
      },
      202,
    );
  } catch (err) {
    if (err instanceof DestinationNotFoundError) {
      return c.json({ error: err.message }, 404);
    }
    if (err instanceof QueuePublishError) {
      return c.json(
        {
          error: 'Failed to enqueue webhook job',
          jobId: err.jobId,
        },
        503,
      );
    }
    throw err;
  }
});
