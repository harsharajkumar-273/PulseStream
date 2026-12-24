import type { PoolClient } from 'pg';

// The consumer's write path. Postgres is the source of truth for "stored at most
// once": the gateway's Redis check is only an early filter and can be down or empty.
//
// Two unique constraints define a duplicate:
//   - the primary key `id` (the client's Idempotency-Key), and
//   - (source, seq), so a client that retries with a *fresh* key still cannot
//     store the same numbered event twice.
// Either one makes the INSERT a no-op; we then check whether the row that is
// already there holds the same event. Same event: harmless redelivery. Different
// event: a conflict, which the caller dead-letters instead of dropping silently.

export interface EventInput {
  id: string;
  deviceId: string;
  eventType: string;
  value: number;
  timestamp: number;
  source?: string | null;
  seq?: number | null;
  metadata?: Record<string, string | number | boolean> | null;
}

export type StoreResult = 'stored' | 'duplicate';

export class IdempotencyConflictError extends Error {
  constructor(message: string) {
    super(message);
    this.name = 'IdempotencyConflictError';
  }
}

export async function storeEvent(
  client: Pick<PoolClient, 'query'>,
  event: EventInput
): Promise<StoreResult> {
  const source = event.source ?? null;
  const seq = event.seq ?? null;
  const metadata = event.metadata == null ? null : JSON.stringify(event.metadata);

  // No conflict target: any unique violation (id or source+seq) skips the insert.
  const inserted = await client.query(
    `INSERT INTO events (id, device_id, event_type, value, timestamp, source, seq, metadata)
     VALUES ($1, $2, $3, $4, $5, $6, $7, $8::jsonb)
     ON CONFLICT DO NOTHING
     RETURNING id`,
    [event.id, event.deviceId, event.eventType, event.value, event.timestamp, source, seq, metadata]
  );
  if (inserted.rowCount === 1) return 'stored';

  // Something is already stored. Prefer the row with the same id; otherwise it is the
  // row holding this (source, seq). Compare in SQL so uuid case, float and JSONB
  // key order are judged by Postgres' own equality.
  const { rows } = await client.query<{ id: string; same_id: boolean; same_event: boolean }>(
    `SELECT id,
            (id = $1) AS same_id,
            (device_id = $2::uuid
             AND event_type = $3
             AND value = $4
             AND timestamp = $5
             AND source IS NOT DISTINCT FROM $6::text
             AND seq IS NOT DISTINCT FROM $7::bigint
             AND metadata IS NOT DISTINCT FROM $8::jsonb) AS same_event
     FROM events
     WHERE id = $1 OR (source = $6::text AND seq = $7::bigint)
     ORDER BY (id = $1) DESC
     LIMIT 1`,
    [event.id, event.deviceId, event.eventType, event.value, event.timestamp, source, seq, metadata]
  );

  const existing = rows[0];
  if (!existing) {
    // The conflicting row vanished between the two statements (cannot happen without
    // deletes). Fail loudly so the batch is retried rather than guessing.
    throw new Error(`Event ${event.id} conflicted on insert but no stored row was found`);
  }
  if (existing.same_event) return 'duplicate';

  throw new IdempotencyConflictError(
    existing.same_id
      ? `Idempotency conflict: event ${event.id} already stored with a different payload`
      : `Sequence conflict: ${source}#${seq} already stored as event ${existing.id} with a different payload`
  );
}
