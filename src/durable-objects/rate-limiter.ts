import { DurableObject } from 'cloudflare:workers';

export interface TokenBucketState {
  tokens: number;
  lastRefillMs: number;
}

export interface RateLimitDecision {
  allowed: boolean;
  retryAfterMs: number;
}

const DEFAULT_CAPACITY = 10;
const DEFAULT_REFILL_RATE_PER_SEC = 1;
const STORAGE_KEY = 'bucket';

export class RateLimiter extends DurableObject<Record<string, unknown>> {
  private readonly capacity: number;
  private readonly refillRatePerSec: number;

  constructor(ctx: DurableObjectState, env: Record<string, unknown>) {
    super(ctx, env);
    this.capacity = DEFAULT_CAPACITY;
    this.refillRatePerSec = DEFAULT_REFILL_RATE_PER_SEC;
  }

  async consume(nowMs: number = Date.now()): Promise<RateLimitDecision> {
    if (!Number.isFinite(nowMs) || nowMs < 0) {
      throw new Error('Invalid timestamp');
    }

    return this.ctx.blockConcurrencyWhile(async () => {
      const stored = await this.ctx.storage.get<TokenBucketState>(STORAGE_KEY);

      let tokens = this.capacity;
      let effectiveNowMs = nowMs;

      if (stored !== undefined) {
        if (
          stored &&
          typeof stored.tokens === 'number' &&
          Number.isFinite(stored.tokens) &&
          stored.tokens >= 0 &&
          stored.tokens <= this.capacity &&
          typeof stored.lastRefillMs === 'number' &&
          Number.isFinite(stored.lastRefillMs) &&
          stored.lastRefillMs >= 0
        ) {
          effectiveNowMs = Math.max(nowMs, stored.lastRefillMs);
          const elapsedSeconds = Math.max(0, (effectiveNowMs - stored.lastRefillMs) / 1000);
          tokens = Math.min(this.capacity, stored.tokens + elapsedSeconds * this.refillRatePerSec);
        } else {
          // Conservative reset on corrupted stored state: do not grant a full burst
          tokens = 0;
          effectiveNowMs = nowMs;
        }
      }

      if (tokens >= 1) {
        const nextTokens = Math.max(0, tokens - 1);
        await this.ctx.storage.put(STORAGE_KEY, {
          tokens: nextTokens,
          lastRefillMs: effectiveNowMs,
        });
        return { allowed: true, retryAfterMs: 0 };
      }

      const retryAfterMs = Math.max(
        1,
        Math.ceil(((1 - tokens) / this.refillRatePerSec) * 1000),
      );
      await this.ctx.storage.put(STORAGE_KEY, {
        tokens,
        lastRefillMs: effectiveNowMs,
      });
      return { allowed: false, retryAfterMs };
    });
  }
}
