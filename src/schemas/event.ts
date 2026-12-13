import { z } from 'zod';

export const CreateEventSchema = z.object({
  deviceId: z.string().uuid('deviceId must be a valid UUID v4'),
  eventType: z.string().min(2).max(50),
  value: z.number(),
  timestamp: z.number().int().positive().refine((val) => {
    const now = Date.now();
    const fiveMinutes = 5 * 60 * 1000;
    return val >= now - fiveMinutes && val <= now + fiveMinutes;
  }, 'Timestamp must be within 5 minutes of server time (clock drift check)'),
  // Optional delivery tracking: a source numbers its events 1,2,3,... so the gap
  // checker can verify every one arrived exactly once and in order.
  source: z.string().min(1).max(128).optional(),
  seq: z.number().int().positive().optional(),
  metadata: z.record(z.string(), z.union([z.string(), z.number(), z.boolean()])).optional(),
}).refine((e) => (e.source === undefined) === (e.seq === undefined), {
  message: 'source and seq must be sent together',
  path: ['seq'],
});

export type CreateEventInput = z.infer<typeof CreateEventSchema>;
