import { z } from 'zod';

export const UNTRACKED_MAX_AGE_MS = 5 * 60 * 1000;
export const TRACKED_MAX_AGE_MS = 24 * 60 * 60 * 1000;
export const FUTURE_SKEW_MS = 5 * 60 * 1000;

export const CreateEventSchema = z.object({
  deviceId: z.string().uuid('deviceId must be a valid UUID v4'),
  eventType: z.string().min(2).max(50),
  value: z.number(),
  timestamp: z.number().int().positive(),
  // Optional delivery tracking: a source numbers its events 1,2,3,... so the gap
  // checker can verify every one arrived exactly once and in order.
  source: z.string().min(1).max(128).optional(),
  seq: z.number().int().positive().optional(),
  metadata: z.record(z.string(), z.union([z.string(), z.number(), z.boolean()])).optional(),
}).superRefine((e, ctx) => {
  // Clock-drift check. Events that carry source+seq are tracked by the gap checker and
  // may legitimately be retried for hours after an outage, so they get a longer past
  // window; the future bound stays tight either way.
  const now = Date.now();
  const maxAge = e.source !== undefined ? TRACKED_MAX_AGE_MS : UNTRACKED_MAX_AGE_MS;
  if (e.timestamp < now - maxAge || e.timestamp > now + FUTURE_SKEW_MS) {
    ctx.addIssue({
      code: 'custom',
      path: ['timestamp'],
      message: `Timestamp must be within ${FUTURE_SKEW_MS / 60000} minutes ahead of and ${maxAge / 60000} minutes behind server time (clock drift check)`,
    });
  }
}).refine((e) => (e.source === undefined) === (e.seq === undefined), {
  message: 'source and seq must be sent together',
  path: ['seq'],
});

export type CreateEventInput = z.infer<typeof CreateEventSchema>;
