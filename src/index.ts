import { Hono } from 'hono';
import { webhookRoutes, type WebhookBindings } from './routes/webhook.routes.js';

const app = new Hono<{ Bindings: WebhookBindings }>();

app.route('/api/webhooks', webhookRoutes);

export default app;
