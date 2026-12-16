import { z } from 'zod';
import { validateDestinationUrl } from '../utils/url-validator.js';

export const dispatchWebhookSchema = z.object({
  destinationUrl: z
    .string()
    .min(1, 'destinationUrl is required')
    .superRefine((val, ctx) => {
      const result = validateDestinationUrl(val);
      if (!result.valid) {
        ctx.addIssue({
          code: z.ZodIssueCode.custom,
          message: result.error ?? 'Invalid destinationUrl',
        });
      }
    }),
  eventId: z.string().min(1, 'eventId is required').max(255),
  eventType: z.string().min(1).max(255).optional().default('webhook.dispatch'),
  payload: z.record(z.string(), z.unknown()),
});

export type DispatchWebhookInput = z.infer<typeof dispatchWebhookSchema>;
