# RelayForge — Distributed Webhook Delivery Engine

RelayForge is a serverless, distributed webhook delivery engine built on **Cloudflare Workers**, **Hono**, **Cloudflare D1**, **Cloudflare Queues**, and **Durable Objects**. It decouples webhook ingestion from outbound HTTP delivery, providing tenant-isolated idempotency, per-hostname token-bucket rate limiting, exponential backoff retries, lease-based crash recovery, AES-256-GCM secret encryption, HMAC-SHA256 request signing, and SSRF protection.

---

## Key Features

- **Asynchronous Webhook Dispatch (`POST /api/webhooks/dispatch`)**: Validates payloads with Zod, persists jobs in D1 with outbox tracking (`queue_published_at`), enqueues `{ jobId }` to Cloudflare Queues, and returns `HTTP 202 Accepted`.
- **Tenant-Scoped Idempotency**: Enforces `UNIQUE(tenant_id, event_id, destination_id)` in D1 and recovers unpublished outbox jobs on duplicate submissions.
- **Per-Hostname Durable Object Rate Limiting**: Uses a SQLite-backed `RateLimiter` Durable Object keyed by normalized destination hostname (`capacity = 10`, `refill = 1 token/sec`).
- **Two-Phase Job Claiming & Lease Recovery**: Acquires a 30-second processing lease before rate-limit checks, atomically increments `attempt_count` and creates `delivery_attempts` only after token acquisition, and reconciles crashed leases via Cron.
- **Retry Classification & Exponential Backoff**: Retries `5xx`, `429` (respecting `Retry-After` up to 300s), `408`, timeouts, and network errors up to 4 total attempts (`2s`, `4s`, `8s` base delays) before moving exhausted jobs to `dead_letter`.
- **API Key Authentication & Tenant Isolation**: Validates `Authorization: Bearer <token>` or `X-API-Key: <token>` using SHA-256 digest comparison without early exit, rejecting malformed/duplicate configs with `HTTP 500`.
- **Encrypted Secrets & HMAC-SHA256 Signatures**: Encrypts destination signing secrets at rest with `AES-256-GCM` (`v1:<iv>:<ciphertext>`) and signs outbound payloads with `HMAC-SHA256` (`X-RelayForge-Signature: t=<ts>,v1=<hex>`).
- **SSRF Protection**: Enforces HTTPS-only, port 443, credential rejection, private/reserved IPv4 & IPv6 CIDR blocking, `redirect: 'manual'`, and 10-second request timeouts.

---

## System Architecture

```mermaid
flowchart LR
    Client["Tenant Client"] -->|POST /api/webhooks/dispatch| API["Hono API (Worker Fetch)"]
    API -->|1. Auth & Zod + SSRF| D1[("Cloudflare D1\n(webhook_jobs,\ndelivery_attempts,\nwebhook_destinations)")]
    API -->|2. Enqueue jobId| Q[["Cloudflare Queue\n(relayforge-webhooks)"]]
    Q -->|3. Consume batch| Consumer["Queue Consumer\n(webhook.consumer.ts)"]
    Consumer -->|4. Phase 1 Lease| D1
    Consumer -->|5. Token Bucket| DO["Durable Object\n(RateLimiter)"]
    Consumer -->|6. Phase 2 Attempt & HTTP POST| Target["Destination HTTPS Endpoint"]
    Cron["Cloudflare Cron\n(* * * * *)"] -->|Lease Recovery & Due Retries| D1
    Cron -->|Re-enqueue due jobs| Q
```

### Component Responsibilities
- **API (`src/routes/webhook.routes.ts`, `src/services/ingestion.service.ts`)**: Authenticates tenants, validates requests, enforces idempotency, writes jobs to D1, and publishes `{ jobId }` to `WEBHOOK_QUEUE`.
- **Queue Consumer (`src/workers/webhook.consumer.ts`)**: Executes two-phase job claiming, checks `RateLimiter` DO, decrypts signing secrets, delivers HTTP POSTs via `DeliveryService`, records `delivery_attempts`, and schedules delayed retries.
- **Durable Object (`src/durable-objects/rate-limiter.ts`)**: Maintains per-hostname token-bucket state in DO storage with `blockConcurrencyWhile`.
- **Cron Maintenance (`src/index.ts`, `src/services/lease-recovery.service.ts`, `src/services/retry-scheduler.service.ts`)**: Runs every minute to recover expired `processing` leases and re-enqueue due `retrying` jobs.

---

## Technology Stack

- **Runtime**: Cloudflare Workers (`compatibility_date: 2025-02-01`)
- **Framework**: Hono (`^4.13.27`)
- **Validation**: Zod (`^4.6.7`)
- **Database**: Cloudflare D1 (SQLite)
- **Messaging**: Cloudflare Queues
- **Rate Limiting**: Cloudflare Durable Objects (SQLite-backed)
- **Language & Tooling**: TypeScript (`^7.0.2`), Wrangler (`^4.124.0`), Vitest (`^4.1.12`)

---

## Project Structure

```text
relayforge/
├── docs/
│   └── architecture.md              # Webhook signature verification & DNS rebinding notes
├── migrations/
│   ├── 0001_initial_schema.sql      # Core tables: webhook_destinations, webhook_jobs, delivery_attempts
│   └── 0002_lease_attempt_number.sql# Explicit lease_attempt_number column for Phase 1/2 recovery
├── src/
│   ├── index.ts                     # Worker entrypoint (fetch, queue, scheduled, RateLimiter export)
│   ├── durable-objects/
│   │   └── rate-limiter.ts          # Per-hostname token-bucket Durable Object
│   ├── middleware/
│   │   ├── auth.ts                  # API key authentication middleware
│   │   └── validation.ts            # Zod request schemas
│   ├── repositories/
│   │   ├── attempts.repository.ts   # delivery_attempts persistence
│   │   └── jobs.repository.ts       # webhook_jobs & destination queries, atomic leases
│   ├── routes/
│   │   └── webhook.routes.ts        # POST /api/webhooks/dispatch
│   ├── services/
│   │   ├── delivery.service.ts      # Outbound HTTP POST, SSRF revalidation, classification
│   │   ├── idempotency.service.ts   # Tenant-scoped idempotency lookup
│   │   ├── ingestion.service.ts     # Dispatch & outbox publishing
│   │   ├── lease-recovery.service.ts# Expired lease & crash reconciliation
│   │   ├── retry-scheduler.service.ts# Cron-based due retry publisher
│   │   ├── retry.service.ts         # Pure job-state transition rules
│   │   └── signing.service.ts       # AES-256-GCM & HMAC-SHA256 Web Crypto utilities
│   ├── utils/
│   │   ├── backoff.ts               # Exponential backoff & Retry-After parser
│   │   └── url-validator.ts         # HTTPS, port 443, IPv4/IPv6 SSRF validator
│   └── workers/
│       └── webhook.consumer.ts      # Cloudflare Queue batch consumer
├── tests/                           # Vitest unit and integration test suite
├── package.json
├── tsconfig.json
├── vitest.config.ts
└── wrangler.jsonc
```

---

## Prerequisites

- **Node.js** `>= 22.0.0` (required by Wrangler 4)
- **npm** `>= 10`
- **Cloudflare account** with Workers, D1, Queues, and Durable Objects enabled
- **Wrangler CLI** (`npx wrangler`)

---

## Installation and Local Setup

```bash
git clone https://github.com/Suresh-Nagvanshi/RelayForge.git
cd RelayForge
npm install
```

1. Copy `.dev.vars.example` to `.dev.vars` and `.env.example` to `.env` (never commit `.dev.vars` or `.env`).
2. Apply D1 migrations locally:
   ```bash
   npx wrangler d1 migrations apply relayforge-db --local
   ```
3. Start the local development server:
   ```bash
   npm run dev
   ```

---

## Environment Variables and Secrets

| Variable / Secret | Format | Purpose |
| :--- | :--- | :--- |
| `API_KEYS` | JSON object `{"<key>":"<tenant_id>"}` or CSV `key:tenantId` | Maps API keys (`>= 32` chars, no whitespace) to tenant IDs. |
| `SIGNING_MASTER_KEY` | 64-char hex or 32-byte Base64 string | AES-256-GCM master key for encrypting/decrypting `signing_secret_encrypted`. |

Set production secrets via Wrangler:

```bash
npx wrangler secret put API_KEYS
npx wrangler secret put SIGNING_MASTER_KEY
```

---

## Database Setup

RelayForge uses Cloudflare D1 with two migrations:
- `migrations/0001_initial_schema.sql`: Creates `webhook_destinations`, `webhook_jobs`, and `delivery_attempts` with tenant-isolated composite foreign keys (`(destination_id, tenant_id)` and `(job_id, tenant_id)`).
- `migrations/0002_lease_attempt_number.sql`: Adds `lease_attempt_number` to `webhook_jobs` for Phase 1/Phase 2 crash recovery.

Apply migrations remotely:

```bash
npx wrangler d1 migrations apply relayforge-db --remote
```

---

## API Documentation

### `POST /api/webhooks/dispatch`

Dispatches a webhook asynchronously for an active destination belonging to the authenticated tenant.

- **Authentication**: `Authorization: Bearer <API_KEY>` or `X-API-Key: <API_KEY>`
- **Request Body**:
  ```json
  {
    "destinationUrl": "https://target-server.com/endpoint",
    "eventId": "evt_123456",
    "eventType": "user.signup",
    "payload": {
      "event": "user.signup",
      "userId": "usr_999"
    }
  }
  ```
- **Responses**:
  - `202 Accepted`: `{"status":"queued","jobId":"<uuid>"}`
  - `400 Bad Request`: Invalid JSON, schema validation failure, or SSRF/URL rejection
  - `401 Unauthorized`: Missing, malformed, conflicting, or invalid API key
  - `404 Not Found`: Active destination not found for the authenticated tenant
  - `500 Internal Server Error`: Missing or malformed server `API_KEYS` configuration
  - `503 Service Unavailable`: Queue publish failure (job preserved in D1 with `queue_published_at = NULL`)

**Example `curl`:**

```bash
curl -X POST https://relayforge.iamsureshnagvanshi.workers.dev/api/webhooks/dispatch \
  -H "Content-Type: application/json" \
  -H "Authorization: Bearer <YOUR_API_KEY>" \
  -d '{
    "destinationUrl": "https://target-server.com/endpoint",
    "eventId": "evt_123456",
    "payload": { "event": "user.signup", "userId": "usr_999" }
  }'
```

---

## Webhook Delivery Lifecycle

1. **Ingestion**: Job created in D1 (`status = 'queued'`, `max_attempts = 4`, `queue_published_at = NULL`), `{ jobId }` published to `WEBHOOK_QUEUE`, `queue_published_at` updated.
2. **Phase 1 Lease**: Consumer atomically claims `queued` or due `retrying` jobs (`status = 'processing'`, `30s` lease, `lease_attempt_number = attempt_count + 1`).
3. **Rate Limiting**: Consumer calls `RateLimiter` DO for the validated hostname. If denied, releases lease to `retrying` with `next_retry_at` and schedules a delayed Queue message.
4. **Phase 2 Attempt & Delivery**: Atomically increments `attempt_count` and inserts `delivery_attempts` (`claimed` -> `in_progress`), decrypts signing secret if configured, and sends `POST` (`10s` timeout, `redirect: 'manual'`).
5. **Retries & Dead-Letter**:
   - `2xx` -> `success`
   - Non-`429`/`408` `4xx` or `3xx` -> `failed` (permanent)
   - `5xx`, `429`, `408`, timeout, network/unknown -> `retrying` with `2s`, `4s`, `8s` backoff (or `Retry-After` up to 300s) for attempts 1–3; `dead_letter` on attempt 4.

---

## Webhook Security

- **Authentication**: Constant-time-style XOR comparison over SHA-256 digests; fails closed with `HTTP 500` on missing/malformed `API_KEYS`.
- **Tenant Isolation**: `tenantId` is derived solely from `API_KEYS` and enforced by D1 composite foreign keys.
- **Secret Encryption & Signing**: `AES-256-GCM` at rest (`SIGNING_MASTER_KEY`) and `HMAC-SHA256` (`X-RelayForge-Signature: t=<ts>,v1=<hex>`) over `${timestamp}.${exactRawBody}`. See [docs/architecture.md](file:///d:/relayforge/docs/architecture.md) for receiver verification.
- **SSRF Protection**: Rejects non-HTTPS, non-443 ports, embedded credentials, `localhost`, private/reserved IPv4, and special-purpose IPv6 ranges.

---

## Testing

```bash
npm run typecheck
npm test
```

The Vitest suite covers ingestion, idempotency, delivery, retry classification, backoff, lease recovery, retry scheduling, Cron maintenance, Durable Object rate limiting, HMAC signing, and SSRF protection across 10 test files.

---

## Deployment

Live Worker URL: `https://relayforge.iamsureshnagvanshi.workers.dev`

1. Authenticate: `npx wrangler login`
2. Create D1 & Queue:
   ```bash
   npx wrangler d1 create relayforge-db
   npx wrangler queues create relayforge-webhooks
   ```
3. Apply remote migrations: `npx wrangler d1 migrations apply relayforge-db --remote`
4. Upload secrets: `npx wrangler secret put API_KEYS` and `npx wrangler secret put SIGNING_MASTER_KEY`
5. Deploy: `npm run deploy`

---

## Monitoring and Troubleshooting

- **Live Worker Logs**: `npx wrangler tail`
- **Inspect D1 Records**:
  ```bash
  npx wrangler d1 execute relayforge-db --remote --command "SELECT id, status, attempt_count, last_http_status, last_error FROM webhook_jobs ORDER BY created_at DESC LIMIT 20;"
  ```

---

## Limitations and Future Improvements

- **At-Least-Once Delivery**: RelayForge guarantees at-least-once delivery, not exactly-once external delivery. Receivers should deduplicate using `X-RelayForge-Delivery-Id`.
- **DNS Rebinding**: Cloudflare Workers `fetch()` does not support connection pinning; complete DNS-rebinding protection requires controlled egress infrastructure (see [docs/architecture.md](file:///d:/relayforge/docs/architecture.md)).
- **`Retry-After` on Crash Recovery**: `Retry-After` headers are not persisted in `delivery_attempts`, so lease recovery uses exponential backoff fallback.

---

## License

No license file is currently included in this repository.
