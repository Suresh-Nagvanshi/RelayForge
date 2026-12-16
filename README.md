# RelayForge

A distributed webhook delivery engine built on Cloudflare Workers, Hono, Cloudflare D1, Cloudflare Queues, and Durable Objects.

## Prerequisites

- **Node.js** `>= 22.0.0` (required by Wrangler 4)
- **npm** `>= 10`
- **Cloudflare account** (for D1, Queues, and Workers deployment)

## Installation

```bash
npm install
```

## Environment Configuration

### Local Development
Copy `.dev.vars.example` to `.dev.vars` and `.env.example` to `.env` if needed, then supply local-only values:

- `API_KEYS`: JSON map of API key to tenant ID (e.g. `{"local_dev_key":"tenant_a"}`).
- `SIGNING_MASTER_KEY`: 32-byte master key used for AES-GCM encryption of webhook signing secrets.

Never commit `.dev.vars` or `.env`.

### Production Secrets
Set production secrets via Wrangler (never store them in `wrangler.jsonc`):

```bash
npx wrangler secret put API_KEYS
npx wrangler secret put SIGNING_MASTER_KEY
```

## Cloudflare Resource Setup

Before running `wrangler dev` or `wrangler deploy`, provision and bind the following resources in `wrangler.jsonc`:

1. **D1 Database (`DB`):**
   ```bash
   npx wrangler d1 create relayforge-db
   npx wrangler d1 migrations apply relayforge-db --local
   ```
2. **Cloudflare Queue (`WEBHOOK_QUEUE`):**
   ```bash
   npx wrangler queues create relayforge-webhooks
   ```

## Local Development

```bash
npm run dev
```

## Testing & Typechecking

```bash
npm run typecheck
npm test
```

## Deployment Prerequisites

1. Authenticate Wrangler (`npx wrangler login`).
2. Configure `DB` and `WEBHOOK_QUEUE` bindings in `wrangler.jsonc`.
3. Apply D1 migrations to the remote database.
4. Set production secrets (`API_KEYS`, `SIGNING_MASTER_KEY`).
5. Run `npm run deploy`.
