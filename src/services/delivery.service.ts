import { validateDestinationUrl } from '../utils/url-validator.js';

export interface DeliveryRequest {
  attemptId: string;
  destinationUrl: string;
  eventId: string;
  eventType: string;
  payloadJson: string;
  timeoutMs?: number;
}

export interface DeliveryResult {
  status: 'success' | 'failed' | 'timeout' | 'unknown';
  httpStatus: number | null;
  responseBodySnippet: string | null;
  errorMessage: string | null;
  durationMs: number;
}

const DEFAULT_TIMEOUT_MS = 10_000;
const MAX_BODY_SNIPPET_LENGTH = 1024;

export class DeliveryService {
  constructor(private readonly fetchFn: typeof fetch = fetch) {}

  async deliver(req: DeliveryRequest): Promise<DeliveryResult> {
    const urlCheck = validateDestinationUrl(req.destinationUrl);
    if (!urlCheck.valid) {
      return {
        status: 'failed',
        httpStatus: null,
        responseBodySnippet: null,
        errorMessage: urlCheck.error ?? 'Invalid destination URL',
        durationMs: 0,
      };
    }

    const timeoutMs = req.timeoutMs ?? DEFAULT_TIMEOUT_MS;
    const startMs = Date.now();

    try {
      const response = await this.fetchFn(req.destinationUrl, {
        method: 'POST',
        headers: {
          'Content-Type': 'application/json',
          'X-RelayForge-Delivery-Id': req.attemptId,
          'X-RelayForge-Event-Id': req.eventId,
          'X-RelayForge-Event-Type': req.eventType,
        },
        body: req.payloadJson,
        redirect: 'manual',
        signal: AbortSignal.timeout(timeoutMs),
      });

      const durationMs = Math.max(0, Date.now() - startMs);
      let snippet: string | null = null;
      try {
        const text = await response.text();
        snippet = text.slice(0, MAX_BODY_SNIPPET_LENGTH);
      } catch {
        snippet = null;
      }

      if (response.status >= 200 && response.status < 300) {
        return {
          status: 'success',
          httpStatus: response.status,
          responseBodySnippet: snippet,
          errorMessage: null,
          durationMs,
        };
      }

      return {
        status: 'failed',
        httpStatus: response.status,
        responseBodySnippet: snippet,
        errorMessage: `HTTP ${response.status}`,
        durationMs,
      };
    } catch (err) {
      const durationMs = Math.max(0, Date.now() - startMs);
      if (
        err instanceof Error &&
        (err.name === 'AbortError' || err.name === 'TimeoutError')
      ) {
        return {
          status: 'timeout',
          httpStatus: null,
          responseBodySnippet: null,
          errorMessage: `Request timed out after ${timeoutMs}ms`,
          durationMs,
        };
      }

      return {
        status: 'unknown',
        httpStatus: null,
        responseBodySnippet: null,
        errorMessage: err instanceof Error ? err.message.slice(0, 512) : 'Unknown delivery error',
        durationMs,
      };
    }
  }
}
