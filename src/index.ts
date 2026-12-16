import { Hono } from 'hono';
import { webhookRoutes, type WebhookBindings } from './routes/webhook.routes.js';
import type { WebhookQueueMessage } from './services/ingestion.service.js';
import { handleWebhookQueue } from './workers/webhook.consumer.js';

const app = new Hono<{ Bindings: WebhookBindings }>();

app.route('/api/webhooks', webhookRoutes);

export { app };

export default {
  fetch: app.fetch,
  async queue(batch: MessageBatch<WebhookQueueMessage>, env: WebhookBindings): Promise<void> {
    await handleWebhookQueue(batch, env);
  },
};
