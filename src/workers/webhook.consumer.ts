import { z } from 'zod';
import { AttemptsRepository } from '../repositories/attempts.repository.js';
import { JobsRepository } from '../repositories/jobs.repository.js';
import type { WebhookBindings } from '../routes/webhook.routes.js';
import { DeliveryService } from '../services/delivery.service.js';
import type { WebhookQueueMessage } from '../services/ingestion.service.js';
import { decideNextJobState } from '../services/retry.service.js';
import { decryptSecret } from '../services/signing.service.js';
import { calculateRetryDelayMs } from '../utils/backoff.js';
import { validateDestinationUrl } from '../utils/url-validator.js';

const queueMessageSchema = z.object({
  jobId: z.string().min(1),
});

const TERMINAL_STATUSES = new Set(['success', 'failed', 'dead_letter']);
const LEASE_DURATION_MS = 30_000;

export async function handleWebhookQueue(
  batch: MessageBatch<WebhookQueueMessage>,
  env: WebhookBindings,
  deliveryService: DeliveryService = new DeliveryService(),
  jitterFactor = 0,
): Promise<void> {
  const jobsRepo = new JobsRepository(env.DB);
  const attemptsRepo = new AttemptsRepository(env.DB);

  for (const message of batch.messages) {
    const parsed = queueMessageSchema.safeParse(message.body);
    if (!parsed.success) {
      message.ack();
      continue;
    }

    const { jobId } = parsed.data;

    try {
      const job = await jobsRepo.findJobById(jobId);
      if (!job) {
        message.ack();
        continue;
      }

      if (TERMINAL_STATUSES.has(job.status)) {
        message.ack();
        continue;
      }

      const destination = await jobsRepo.findDestinationByIdAndTenant(
        job.destination_id,
        job.tenant_id,
      );
      if (!destination || destination.is_active !== 1) {
        message.ack();
        continue;
      }

      const lockOwner = crypto.randomUUID();
      const attemptId = crypto.randomUUID();
      const now = new Date();
      const lockedAt = now.toISOString();
      const leaseExpiresAt = new Date(now.getTime() + LEASE_DURATION_MS).toISOString();

      // Phase 1: Acquire processing lease without incrementing attempt_count
      const leaseAcquired = await jobsRepo.acquireProcessingLease({
        jobId: job.id,
        lockOwner,
        lockedAt,
        leaseExpiresAt,
      });

      if (!leaseAcquired) {
        message.ack();
        continue;
      }

      const urlCheck = validateDestinationUrl(destination.url);
      if (!urlCheck.valid || !urlCheck.normalizedHostname) {
        await jobsRepo.finalizeJobFailure({
          jobId: job.id,
          lockOwner,
          httpStatus: null,
          errorMessage: urlCheck.error ?? 'Invalid destination URL',
          completedAt: new Date().toISOString(),
        });
        message.ack();
        continue;
      }

      // Check per-hostname Durable Object rate limiter before creating an attempt (fail closed)
      const doId = env.RATE_LIMITER.idFromName(urlCheck.normalizedHostname);
      const limiter = env.RATE_LIMITER.get(doId);
      const decision = await limiter.consume(now.getTime());

      if (!decision.allowed) {
        const retryNow = new Date();
        const nextRetryAt = new Date(retryNow.getTime() + decision.retryAfterMs).toISOString();
        const released = await jobsRepo.releaseRateLimitedLease({
          jobId: job.id,
          lockOwner,
          nextRetryAt,
          updatedAt: retryNow.toISOString(),
        });

        if (released) {
          const delaySeconds = Math.max(1, Math.ceil(decision.retryAfterMs / 1000));
          if (Number.isInteger(delaySeconds) && delaySeconds <= 86_400) {
            try {
              await env.WEBHOOK_QUEUE.send({ jobId: job.id }, { delaySeconds });
            } catch (err) {
              console.error(
                `[consumer] rate-limit delayed publish failed for job ${job.id}; Cron will recover`,
                err,
              );
            }
          }
        }

        message.ack();
        continue;
      }

      // Phase 2: Atomically increment attempt_count and create delivery_attempts record
      const attemptCreated = await jobsRepo.createAttemptForLease({
        jobId: job.id,
        attemptId,
        lockOwner,
        nowIso: new Date().toISOString(),
      });

      if (!attemptCreated) {
        message.ack();
        continue;
      }

      const startedAt = new Date().toISOString();
      await attemptsRepo.markInProgress(attemptId, startedAt);

      let signingSecret: string | null = null;
      if (destination.signing_secret_encrypted && destination.signing_secret_encrypted.length > 0) {
        if (!env.SIGNING_MASTER_KEY) {
          const completedAt = new Date().toISOString();
          await attemptsRepo.completeAttempt({
            attemptId,
            status: 'failed',
            httpStatus: null,
            responseBodySnippet: null,
            errorMessage: 'Missing SIGNING_MASTER_KEY for signed destination',
            completedAt,
            durationMs: 0,
          });
          await jobsRepo.finalizeJobFailure({
            jobId: job.id,
            lockOwner,
            httpStatus: null,
            errorMessage: 'Missing SIGNING_MASTER_KEY for signed destination',
            completedAt,
          });
          message.ack();
          continue;
        }

        try {
          signingSecret = await decryptSecret(
            destination.signing_secret_encrypted,
            env.SIGNING_MASTER_KEY,
          );
        } catch {
          const completedAt = new Date().toISOString();
          await attemptsRepo.completeAttempt({
            attemptId,
            status: 'failed',
            httpStatus: null,
            responseBodySnippet: null,
            errorMessage: 'Failed to decrypt destination signing secret',
            completedAt,
            durationMs: 0,
          });
          await jobsRepo.finalizeJobFailure({
            jobId: job.id,
            lockOwner,
            httpStatus: null,
            errorMessage: 'Failed to decrypt destination signing secret',
            completedAt,
          });
          message.ack();
          continue;
        }
      }

      const result = await deliveryService.deliver({
        jobId: job.id,
        attemptId,
        destinationUrl: destination.url,
        eventId: job.event_id,
        eventType: job.event_type,
        payloadJson: job.payload_json,
        signingSecret,
      });

      const completedAt = new Date().toISOString();
      await attemptsRepo.completeAttempt({
        attemptId,
        status: result.attemptStatus,
        httpStatus: result.httpStatus,
        responseBodySnippet: result.responseBodySnippet,
        errorMessage: result.errorMessage,
        completedAt,
        durationMs: result.durationMs,
      });

      const currentAttemptCount = job.attempt_count + 1;
      const nextState = decideNextJobState(result, currentAttemptCount, job.max_attempts);

      if (nextState === 'success') {
        await jobsRepo.finalizeJobSuccess({
          jobId: job.id,
          lockOwner,
          httpStatus: result.httpStatus ?? 200,
          completedAt,
        });
      } else if (nextState === 'retrying') {
        const retryNow = new Date();
        const delayMs = calculateRetryDelayMs({
          attemptCount: currentAttemptCount,
          maxAttempts: job.max_attempts,
          retryAfterHeader: result.retryAfterHeader,
          now: retryNow,
          jitterFactor,
        });
        if (delayMs === null) {
          throw new Error(
            `Unexpected null retry delay for job ${job.id} on attempt ${currentAttemptCount}`,
          );
        }
        const nextRetryAt = new Date(retryNow.getTime() + delayMs).toISOString();
        await jobsRepo.finalizeJobRetrying({
          jobId: job.id,
          lockOwner,
          httpStatus: result.httpStatus,
          errorMessage: result.errorMessage ?? 'Delivery failed; scheduled for retry',
          nextRetryAt,
          updatedAt: completedAt,
        });

        const delaySeconds = Math.ceil(delayMs / 1000);
        if (Number.isInteger(delaySeconds) && delaySeconds >= 0 && delaySeconds <= 86_400) {
          try {
            await env.WEBHOOK_QUEUE.send({ jobId: job.id }, { delaySeconds });
          } catch (err) {
            console.error(
              `[consumer] delayed queue publish failed for job ${job.id}; Cron will recover`,
              err,
            );
          }
        } else {
          console.error(
            `[consumer] invalid delaySeconds (${delaySeconds}) for job ${job.id}; Cron will recover`,
          );
        }
      } else if (nextState === 'dead_letter') {
        await jobsRepo.finalizeJobDeadLetter({
          jobId: job.id,
          lockOwner,
          httpStatus: result.httpStatus,
          errorMessage: result.errorMessage ?? 'Delivery exhausted max attempts',
          completedAt,
        });
      } else {
        await jobsRepo.finalizeJobFailure({
          jobId: job.id,
          lockOwner,
          httpStatus: result.httpStatus,
          errorMessage: result.errorMessage ?? 'Delivery failed',
          completedAt,
        });
      }

      message.ack();
    } catch {
      // Do not ack on database/infrastructure failure so state is not lost
      message.retry();
    }
  }
}
