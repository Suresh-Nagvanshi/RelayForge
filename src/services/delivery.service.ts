import { validateDestinationUrl } from '../utils/url-validator.js';
import { signPayload } from './signing.service.js';

export type DeliveryAttemptOutcome =
  | 'success'
  | 'failed'
  | 'rate_limited'
  | 'timeout'
  | 'unknown';

export interface DeliveryRequest {
  jobId: string;
  attemptId: string;
  destinationUrl: string;
  eventId: string;
  eventType: string;
  payloadJson: string;
  signingSecret?: string | null;
  timeoutMs?: number;
}

export interface DeliveryResult {
  attemptStatus: DeliveryAttemptOutcome;
  retryable: boolean;
  httpStatus: number | null;
  retryAfterHeader: string | null;
  responseBodySnippet: string | null;
  errorMessage: string | null;
  durationMs: number;
}

const DEFAULT_TIMEOUT_MS = 10_000;
const MAX_BODY_SNIPPET_LENGTH = 1024;

async function readBoundedResponseSnippet(response: Response): Promise<string | null> {
  if (!response.body) {
    try {
      const text = await response.text();
      return text.slice(0, MAX_BODY_SNIPPET_LENGTH);
    } catch {
      return null;
    }
  }

  const reader = response.body.getReader();
  const chunks: Uint8Array[] = [];
  let totalBytes = 0;

  try {
    while (totalBytes < MAX_BODY_SNIPPET_LENGTH) {
      const { done, value } = await reader.read();
      if (done || !value) {
        break;
      }
      const remaining = MAX_BODY_SNIPPET_LENGTH - totalBytes;
      const slice = value.byteLength > remaining ? value.subarray(0, remaining) : value;
      chunks.push(slice);
      totalBytes += slice.byteLength;
      if (totalBytes >= MAX_BODY_SNIPPET_LENGTH) {
        await reader.cancel().catch(() => {});
        break;
      }
    }
  } catch {
    return null;
  }

  const combined = new Uint8Array(totalBytes);
  let offset = 0;
  for (const chunk of chunks) {
    combined.set(chunk, offset);
    offset += chunk.byteLength;
  }
  return new TextDecoder().decode(combined);
}

function classifyHttpStatus(status: number): {
  attemptStatus: DeliveryAttemptOutcome;
  retryable: boolean;
} {
  if (status >= 200 && status < 300) {
    return { attemptStatus: 'success', retryable: false };
  }
  if (status === 429) {
    return { attemptStatus: 'rate_limited', retryable: true };
  }
  if (status === 408) {
    return { attemptStatus: 'timeout', retryable: true };
  }
  if (status >= 500 && status < 600) {
    return { attemptStatus: 'failed', retryable: true };
  }
  // Other 4xx and 3xx (with redirect: 'manual') are permanent failures
  return { attemptStatus: 'failed', retryable: false };
}

export class DeliveryService {
  constructor(
    private readonly fetchFn: typeof fetch = (input, init) =>
      globalThis.fetch(input, init),
  ) {}

  async deliver(req: DeliveryRequest): Promise<DeliveryResult> {
    const urlCheck = validateDestinationUrl(req.destinationUrl);
    if (!urlCheck.valid) {
      return {
        attemptStatus: 'failed',
        retryable: false,
        httpStatus: null,
        retryAfterHeader: null,
        responseBodySnippet: null,
        errorMessage: urlCheck.error ?? 'Invalid destination URL',
        durationMs: 0,
      };
    }

    const headers: Record<string, string> = {
      'Content-Type': 'application/json',
      'X-RelayForge-Delivery-Id': req.jobId,
      'X-RelayForge-Attempt-Id': req.attemptId,
      'X-RelayForge-Event-Id': req.eventId,
      'X-RelayForge-Event-Type': req.eventType,
    };

    if (req.signingSecret) {
      const timestampSeconds = Math.floor(Date.now() / 1000);
      const signature = await signPayload(req.signingSecret, timestampSeconds, req.payloadJson);
      headers['X-RelayForge-Timestamp'] = String(timestampSeconds);
      headers['X-RelayForge-Signature'] = signature;
    }

    const targetUrl = urlCheck.canonicalUrl ?? req.destinationUrl;
    const timeoutMs = req.timeoutMs ?? DEFAULT_TIMEOUT_MS;
    const startMs = Date.now();

    try {
      const response = await this.fetchFn(targetUrl, {
        method: 'POST',
        headers,
        body: req.payloadJson,
        redirect: 'manual',
        signal: AbortSignal.timeout(timeoutMs),
      });

      const durationMs = Math.max(0, Date.now() - startMs);
      const snippet = await readBoundedResponseSnippet(response);

      const { attemptStatus, retryable } = classifyHttpStatus(response.status);

      return {
        attemptStatus,
        retryable,
        httpStatus: response.status,
        retryAfterHeader: response.headers.get('Retry-After'),
        responseBodySnippet: snippet,
        errorMessage: attemptStatus === 'success' ? null : `HTTP ${response.status}`,
        durationMs,
      };
    } catch (err) {
      const durationMs = Math.max(0, Date.now() - startMs);
      if (
        err instanceof Error &&
        (err.name === 'AbortError' || err.name === 'TimeoutError')
      ) {
        return {
          attemptStatus: 'timeout',
          retryable: true,
          httpStatus: null,
          retryAfterHeader: null,
          responseBodySnippet: null,
          errorMessage: `Request timed out after ${timeoutMs}ms`,
          durationMs,
        };
      }

      return {
        attemptStatus: 'unknown',
        retryable: true,
        httpStatus: null,
        retryAfterHeader: null,
        responseBodySnippet: null,
        errorMessage:
          err instanceof Error ? err.message.slice(0, 512) : 'Unknown transport error',
        durationMs,
      };
    }
  }
}
