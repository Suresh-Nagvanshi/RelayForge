import type { Context, Next } from 'hono';

export interface AuthBindings {
  API_KEYS?: string;
}

export interface AuthVariables {
  tenantId: string;
}

function parseApiKeys(raw?: string): Record<string, string> {
  if (!raw) return {};
  try {
    const parsed = JSON.parse(raw) as unknown;
    if (parsed && typeof parsed === 'object' && !Array.isArray(parsed)) {
      return parsed as Record<string, string>;
    }
  } catch {
    // Fallback to comma-separated "key:tenantId" pairs
  }
  const map: Record<string, string> = {};
  for (const entry of raw.split(',')) {
    const [key, tenantId] = entry.split(':').map((s) => s.trim());
    if (key && tenantId) {
      map[key] = tenantId;
    }
  }
  return map;
}

/**
 * Authenticates requests via `Authorization: Bearer <key>` or `X-API-Key: <key>`
 * and attaches the resolved `tenantId` to the Hono context.
 */
export async function apiKeyAuth(
  c: Context<{ Bindings: AuthBindings; Variables: AuthVariables }>,
  next: Next,
): Promise<Response | void> {
  const authHeader = c.req.header('Authorization');
  const apiKeyHeader = c.req.header('X-API-Key');

  let token: string | undefined;
  if (authHeader?.startsWith('Bearer ')) {
    token = authHeader.slice(7).trim();
  } else if (apiKeyHeader) {
    token = apiKeyHeader.trim();
  }

  if (!token) {
    return c.json({ error: 'Missing API key' }, 401);
  }

  const keyMap = parseApiKeys(c.env?.API_KEYS);
  const tenantId = keyMap[token];
  if (!tenantId) {
    return c.json({ error: 'Invalid API key' }, 401);
  }

  c.set('tenantId', tenantId);
  await next();
}
