import type { DeliveryResult } from './delivery.service.js';

export type JobTransition = 'success' | 'retrying' | 'failed' | 'dead_letter';

/**
 * Pure decision function determining the next webhook_jobs.status
 * from a delivery outcome and attempt counts.
 */
export function decideNextJobState(
  result: Pick<DeliveryResult, 'attemptStatus' | 'retryable'>,
  attemptCount: number,
  maxAttempts: number,
): JobTransition {
  if (result.attemptStatus === 'success') {
    return 'success';
  }

  if (!result.retryable) {
    return 'failed';
  }

  if (attemptCount < maxAttempts) {
    return 'retrying';
  }

  return 'dead_letter';
}
