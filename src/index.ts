import { Hono } from 'hono';
import { AttemptsRepository } from './repositories/attempts.repository.js';
import { JobsRepository } from './repositories/jobs.repository.js';
import { webhookRoutes, type WebhookBindings } from './routes/webhook.routes.js';
import type { WebhookQueueMessage } from './services/ingestion.service.js';
import { LeaseRecoveryService } from './services/lease-recovery.service.js';
import { RetrySchedulerService } from './services/retry-scheduler.service.js';
import { RateLimiter } from './durable-objects/rate-limiter.js';
import { handleWebhookQueue } from './workers/webhook.consumer.js';

const app = new Hono<{ Bindings: WebhookBindings }>();

app.route('/api/webhooks', webhookRoutes);

export interface ScheduledDeps {
  leaseRecovery?: Pick<LeaseRecoveryService, 'recoverExpiredLeases'>;
  retryScheduler?: Pick<RetrySchedulerService, 'scheduleDueRetries'>;
}

export async function runScheduledMaintenance(
  env: WebhookBindings,
  now: Date = new Date(),
  deps: ScheduledDeps = {},
): Promise<void> {
  const jobsRepo = new JobsRepository(env.DB);
  const attemptsRepo = new AttemptsRepository(env.DB);
  const leaseRecovery = deps.leaseRecovery ?? new LeaseRecoveryService(jobsRepo, attemptsRepo);
  const retryScheduler = deps.retryScheduler ?? new RetrySchedulerService(jobsRepo, env.WEBHOOK_QUEUE);

  const errors: Error[] = [];

  try {
    const recoveryResult = await leaseRecovery.recoverExpiredLeases(now, 50);
    console.log('[scheduled] lease recovery completed', recoveryResult);
  } catch (err) {
    const error = err instanceof Error ? err : new Error(String(err));
    console.error('[scheduled] lease recovery failed', error);
    errors.push(new Error(`Lease recovery failed: ${error.message}`));
  }

  try {
    const scheduleResult = await retryScheduler.scheduleDueRetries(now, 50);
    console.log('[scheduled] retry scheduling completed', scheduleResult);
  } catch (err) {
    const error = err instanceof Error ? err : new Error(String(err));
    console.error('[scheduled] retry scheduling failed', error);
    errors.push(new Error(`Retry scheduling failed: ${error.message}`));
  }

  if (errors.length > 0) {
    throw new AggregateError(
      errors,
      errors.map((e) => e.message).join('; '),
    );
  }
}

export { app, RateLimiter };

export default {
  fetch: app.fetch,
  async queue(batch: MessageBatch<WebhookQueueMessage>, env: WebhookBindings): Promise<void> {
    await handleWebhookQueue(batch, env, undefined, 0.1);
  },
  async scheduled(
    controller: ScheduledController,
    env: WebhookBindings,
    _ctx: ExecutionContext,
  ): Promise<void> {
    const now = controller.scheduledTime ? new Date(controller.scheduledTime) : new Date();
    await runScheduledMaintenance(env, now);
  },
};
