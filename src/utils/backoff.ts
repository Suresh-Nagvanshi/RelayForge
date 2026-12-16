export const DEFAULT_MAX_RETRY_DELAY_MS = 300_000;

export interface RetryDelayOptions {
  attemptCount: number;
  maxAttempts?: number;
  retryAfterHeader?: string | null;
  now?: Date;
  maxDelayMs?: number;
  jitterFactor?: number;
  randomFn?: () => number;
}

/**
 * Parses an HTTP `Retry-After` header (integer seconds or HTTP-date) into milliseconds.
 * Returns `null` for missing, invalid, or past values so callers can fall back to backoff.
 */
export function parseRetryAfterMs(
  value: string | null | undefined,
  now: Date = new Date(),
  maxDelayMs: number = DEFAULT_MAX_RETRY_DELAY_MS,
): number | null {
  if (!value) {
    return null;
  }

  const trimmed = value.trim();
  if (!trimmed) {
    return null;
  }

  if (/^\d+$/.test(trimmed)) {
    const seconds = Number.parseInt(trimmed, 10);
    if (!Number.isFinite(seconds) || seconds < 0) {
      return null;
    }
    return Math.min(seconds * 1000, maxDelayMs);
  }

  const parsedDateMs = Date.parse(trimmed);
  if (Number.isNaN(parsedDateMs)) {
    return null;
  }

  const deltaMs = parsedDateMs - now.getTime();
  if (deltaMs <= 0) {
    return null;
  }

  return Math.min(deltaMs, maxDelayMs);
}

/**
 * Calculates the retry delay in milliseconds for a failed delivery attempt.
 * Returns `null` when `attemptCount < 1` or `attemptCount >= maxAttempts` (no retry).
 */
export function calculateRetryDelayMs(options: RetryDelayOptions): number | null {
  const {
    attemptCount,
    maxAttempts = 4,
    retryAfterHeader,
    now = new Date(),
    maxDelayMs = DEFAULT_MAX_RETRY_DELAY_MS,
    jitterFactor = 0,
    randomFn = Math.random,
  } = options;

  if (!Number.isInteger(attemptCount) || attemptCount < 1 || attemptCount >= maxAttempts) {
    return null;
  }

  const baseDelayMs = 2 ** attemptCount * 1000;
  const retryAfterMs = parseRetryAfterMs(retryAfterHeader, now, maxDelayMs);
  const targetDelayMs = retryAfterMs !== null ? retryAfterMs : baseDelayMs;

  if (jitterFactor > 0) {
    const jitterOffset = (randomFn() * 2 - 1) * jitterFactor * targetDelayMs;
    return Math.max(0, Math.round(targetDelayMs + jitterOffset));
  }

  return Math.max(0, targetDelayMs);
}
