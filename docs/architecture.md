## Webhook Signature Verification

RelayForge signs outbound webhook payloads with **HMAC-SHA256** when a destination has a configured signing secret.

### Headers

- `X-RelayForge-Signature`: `t=<timestamp>,v1=<hex_digest>`
- `X-RelayForge-Timestamp`: Unix epoch timestamp in seconds (decimal integer)
- `X-RelayForge-Delivery-Id`: Stable job ID across all retry attempts (use for receiver-side idempotency)
- `X-RelayForge-Attempt-Id`: Unique ID for each individual delivery attempt (changes across retries)
- `X-RelayForge-Event-Id`: Caller-supplied event ID
- `X-RelayForge-Event-Type`: Event type string

### Signature Algorithm

The HMAC-SHA256 digest is computed over:

```text
${timestamp}.${exactRawRequestBody}
```

### TypeScript Receiver Verification Example (Web Crypto)

```ts
const encoder = new TextEncoder();

function hexToBytes(hex: string): Uint8Array {
  const bytes = new Uint8Array(hex.length / 2);
  for (let i = 0; i < bytes.length; i++) {
    bytes[i] = Number.parseInt(hex.slice(i * 2, i * 2 + 2), 16);
  }
  return bytes;
}

export interface VerificationResult {
  valid: boolean;
  deliveryId: string | null;
  rawBody?: string;
}

export async function verifyRelayForgeWebhook(
  req: Request,
  signingSecret: string,
  toleranceSeconds = 300,
): Promise<VerificationResult> {
  const deliveryId = req.headers.get('X-RelayForge-Delivery-Id');
  const timestampHeader = req.headers.get('X-RelayForge-Timestamp');
  const signatureHeader = req.headers.get('X-RelayForge-Signature');

  if (!timestampHeader || !signatureHeader || !/^\d+$/.test(timestampHeader.trim())) {
    return { valid: false, deliveryId };
  }

  const timestampSeconds = Number.parseInt(timestampHeader.trim(), 10);
  const nowSeconds = Math.floor(Date.now() / 1000);
  if (Math.abs(nowSeconds - timestampSeconds) > toleranceSeconds) {
    return { valid: false, deliveryId };
  }

  const match = /^t=(\d+),v1=([0-9a-f]{64})$/.exec(signatureHeader.trim());
  if (!match) {
    return { valid: false, deliveryId };
  }

  const sigTimestamp = Number.parseInt(match[1], 10);
  if (sigTimestamp !== timestampSeconds) {
    return { valid: false, deliveryId };
  }

  // Always read the exact raw request body before parsing JSON
  const rawBody = await req.text();
  const signedPayload = `${timestampSeconds}.${rawBody}`;

  const key = await crypto.subtle.importKey(
    'raw',
    encoder.encode(signingSecret),
    { name: 'HMAC', hash: 'SHA-256' },
    false,
    ['verify'],
  );

  const valid = await crypto.subtle.verify(
    'HMAC',
    key,
    hexToBytes(match[2]),
    encoder.encode(signedPayload),
  );

  return valid ? { valid: true, deliveryId, rawBody } : { valid: false, deliveryId };
}
```

### Receiver Request-Processing Flow

```ts
export async function handleWebhook(req: Request, secret: string): Promise<Response> {
  const result = await verifyRelayForgeWebhook(req, secret);
  if (!result.valid || !result.rawBody) {
    return new Response('Invalid signature', { status: 401 });
  }

  // Deduplicate using X-RelayForge-Delivery-Id (stable across retries;
  // X-RelayForge-Attempt-Id changes on each retry)
  if (result.deliveryId && (await alreadyProcessed(result.deliveryId))) {
    return new Response('Already processed', { status: 200 });
  }

  const payload = JSON.parse(result.rawBody);
  await processBusinessEvent(payload);

  if (result.deliveryId) {
    await markProcessed(result.deliveryId);
  }

  return new Response('OK', { status: 200 });
}
```

## SSRF Protection and DNS Rebinding Limitations

RelayForge enforces syntactic URL validation (`validateDestinationUrl` in `src/utils/url-validator.ts`) at both API ingestion and immediately before outbound `fetch()` (including retries and recovered jobs), with `redirect: 'manual'` to prevent 3xx redirect bypasses.

### Residual DNS Rebinding Risk
- Syntactic URL validation blocks known unsafe literal IPv4/IPv6 ranges, embedded credentials, non-HTTPS schemes, and non-443 ports.
- However, DNS resolution can change between validation and TCP connection (DNS rebinding / TOCTOU).
- Cloudflare Workers `fetch()` does not provide a supported connection-pinning mechanism in this architecture.
- Therefore, **complete DNS-rebinding protection cannot be guaranteed by application-level URL validation alone**.
- Production deployments requiring stronger guarantees should enforce controlled outbound egress (such as a dedicated egress proxy, Cloudflare Gateway, or firewall policy).
