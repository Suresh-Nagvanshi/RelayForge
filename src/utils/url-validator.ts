const PRIVATE_HOST_PATTERNS = [
  /^localhost$/i,
  /\.local$/i,
  /\.internal$/i,
  /^127\./,
  /^10\./,
  /^192\.168\./,
  /^169\.254\./,
  /^172\.(1[6-9]|2\d|3[0-1])\./,
  /^0\./,
  /^\[?::1\]?$/,
  /^\[?fe80:/i,
  /^\[?fc00:/i,
  /^\[?fd00:/i,
];

export interface UrlValidationResult {
  valid: boolean;
  normalizedHostname?: string;
  error?: string;
}

export function normalizeHostname(rawUrl: string): string {
  const parsed = new URL(rawUrl);
  return parsed.hostname.toLowerCase().replace(/\.+$/, '');
}

/**
 * Validates a webhook destination URL for protocol and basic SSRF hostname checks.
 * Note: This performs syntactic/hostname checks only; it does not resolve DNS records
 * at request time, so DNS-rebinding protection requires egress-level controls.
 */
export function validateDestinationUrl(rawUrl: string): UrlValidationResult {
  let parsed: URL;
  try {
    parsed = new URL(rawUrl);
  } catch {
    return { valid: false, error: 'Invalid URL format' };
  }

  if (parsed.protocol !== 'https:') {
    return { valid: false, error: 'Only HTTPS destination URLs are supported' };
  }

  const hostname = parsed.hostname.toLowerCase().replace(/\.+$/, '');
  if (!hostname) {
    return { valid: false, error: 'Destination URL must include a hostname' };
  }

  for (const pattern of PRIVATE_HOST_PATTERNS) {
    if (pattern.test(hostname)) {
      return { valid: false, error: 'Destination hostname is not permitted' };
    }
  }

  return { valid: true, normalizedHostname: hostname };
}
