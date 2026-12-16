import type { Context, Next } from 'hono';

export interface AuthBindings {
  API_KEYS?: string;
}

export interface AuthVariables {
  tenantId: string;
}

const MIN_API_KEY_LENGTH = 32;
const encoder = new TextEncoder();

class AuthConfigError extends Error {
  constructor(message: string) {
    super(message);
    this.name = 'AuthConfigError';
  }
}

function validateKeyEntry(key: string, tenantId: string, seen: Set<string>): void {
  if (!key || key.trim() !== key || /\s/.test(key)) {
    throw new AuthConfigError('Invalid API key format in configuration');
  }
  if (key.length < MIN_API_KEY_LENGTH) {
    throw new AuthConfigError('API key does not meet minimum length requirement');
  }
  if (!tenantId || tenantId.trim() !== tenantId) {
    throw new AuthConfigError('Invalid tenant ID in configuration');
  }
  if (seen.has(key)) {
    throw new AuthConfigError('Duplicate API key in configuration');
  }
  seen.add(key);
}

function parseApiKeys(raw?: string): Map<string, string> {
  if (!raw || !raw.trim()) {
    throw new AuthConfigError('API_KEYS configuration is missing');
  }

  const trimmed = raw.trim();
  const map = new Map<string, string>();
  const seen = new Set<string>();

  if (trimmed.startsWith('{')) {
    // Detect duplicate top-level JSON keys before JSON.parse silently overwrites them
    const rawKeys = new Set<string>();
    const keyRegex = /"((?:\\.|[^"\\])*)"\s*:/g;
    let m: RegExpExecArray | null;
    while ((m = keyRegex.exec(trimmed)) !== null) {
      let unescaped: string;
      try {
        unescaped = JSON.parse(`"${m[1]}"`) as string;
      } catch {
        throw new AuthConfigError('Malformed API_KEYS JSON configuration');
      }
      if (rawKeys.has(unescaped)) {
        throw new AuthConfigError('Duplicate API key in JSON configuration');
      }
      rawKeys.add(unescaped);
    }

    let parsed: unknown;
    try {
      parsed = JSON.parse(trimmed);
    } catch {
      throw new AuthConfigError('Malformed API_KEYS JSON configuration');
    }
    if (!parsed || typeof parsed !== 'object' || Array.isArray(parsed)) {
      throw new AuthConfigError('API_KEYS JSON must be an object');
    }
    const entries = Object.entries(parsed as Record<string, unknown>);
    if (entries.length === 0) {
      throw new AuthConfigError('API_KEYS configuration is empty');
    }
    for (const [key, val] of entries) {
      if (typeof val !== 'string') {
        throw new AuthConfigError('API_KEYS tenant ID must be a string');
      }
      validateKeyEntry(key, val, seen);
      map.set(key, val);
    }
    return map;
  }

  for (const entry of trimmed.split(',')) {
    const colonIdx = entry.indexOf(':');
    if (colonIdx === -1) {
      throw new AuthConfigError('Malformed API_KEYS entry');
    }
    const key = entry.slice(0, colonIdx).trim();
    const tenantId = entry.slice(colonIdx + 1).trim();
    validateKeyEntry(key, tenantId, seen);
    map.set(key, tenantId);
  }

  if (map.size === 0) {
    throw new AuthConfigError('API_KEYS configuration is empty');
  }
  return map;
}

async function sha256Bytes(value: string): Promise<Uint8Array> {
  const buf = await crypto.subtle.digest('SHA-256', encoder.encode(value));
  return new Uint8Array(buf);
}

/**
 * Fixed-length digest comparison without early exit.
 * Note: JavaScript runtimes do not provide hardware-level constant-time guarantees.
 */
function constantTimeEqualBytes(a: Uint8Array, b: Uint8Array): boolean {
  if (a.length !== b.length) return false;
  let diff = 0;
  for (let i = 0; i < a.length; i++) {
    diff |= a[i] ^ b[i];
  }
  return diff === 0;
}

function extractCredential(
  authHeader: string | undefined,
  apiKeyHeader: string | undefined,
): { token?: string; error?: string } {
  let bearerToken: string | undefined;
  let apiKeyToken: string | undefined;

  if (authHeader !== undefined) {
    const match = /^Bearer\s+(\S+)$/i.exec(authHeader.trim());
    if (!match) {
      return { error: 'Malformed Authorization header' };
    }
    bearerToken = match[1];
  }

  if (apiKeyHeader !== undefined) {
    const trimmed = apiKeyHeader.trim();
    if (!trimmed || /\s/.test(trimmed)) {
      return { error: 'Malformed X-API-Key header' };
    }
    apiKeyToken = trimmed;
  }

  if (bearerToken !== undefined && apiKeyToken !== undefined) {
    if (bearerToken !== apiKeyToken) {
      return { error: 'Conflicting authentication credentials' };
    }
    return { token: bearerToken };
  }

  const token = bearerToken ?? apiKeyToken;
  if (!token) {
    return { error: 'Missing API key' };
  }
  return { token };
}

/**
 * Authenticates requests via `Authorization: Bearer <key>` or `X-API-Key: <key>`
 * and attaches the resolved `tenantId` to the Hono context.
 * Note: API keys must be generated with a cryptographically secure random generator;
 * minimum length alone does not guarantee entropy.
 */
export async function apiKeyAuth(
  c: Context<{ Bindings: AuthBindings; Variables: AuthVariables }>,
  next: Next,
): Promise<Response | void> {
  let keyMap: Map<string, string>;
  try {
    keyMap = parseApiKeys(c.env?.API_KEYS);
  } catch {
    return c.json({ error: 'Server authentication configuration error' }, 500);
  }

  const { token, error } = extractCredential(
    c.req.header('Authorization'),
    c.req.header('X-API-Key'),
  );
  if (error || !token) {
    return c.json({ error: error ?? 'Missing API key' }, 401);
  }

  const suppliedDigest = await sha256Bytes(token);
  let matchedTenantId: string | null = null;

  for (const [configuredKey, tenantId] of keyMap.entries()) {
    const configuredDigest = await sha256Bytes(configuredKey);
    if (constantTimeEqualBytes(suppliedDigest, configuredDigest)) {
      matchedTenantId = tenantId;
    }
  }

  if (!matchedTenantId) {
    return c.json({ error: 'Invalid API key' }, 401);
  }

  c.set('tenantId', matchedTenantId);
  await next();
}
