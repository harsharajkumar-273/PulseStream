import { createHash } from 'crypto';
import { Request, Response, NextFunction } from 'express';
import { z } from 'zod';
import redis from '../config/redis.js';
import { tryRedis } from '../lib/failOpenRedis.js';

const uuidSchema = z.string().uuid('Idempotency-Key must be a valid UUID v4');

// Key-order-independent JSON, so {a,b} and {b,a} fingerprint identically.
const canonicalize = (v: unknown): unknown =>
  Array.isArray(v)
    ? v.map(canonicalize)
    : v && typeof v === 'object'
      ? Object.fromEntries(
          Object.entries(v as Record<string, unknown>)
            .sort(([a], [b]) => (a < b ? -1 : 1))
            .map(([k, val]) => [k, canonicalize(val)])
        )
      : v;

const fingerprint = (body: unknown): string =>
  createHash('sha256').update(JSON.stringify(canonicalize(body ?? null))).digest('hex');

export const enforceIdempotency = async (
  req: Request,
  res: Response,
  next: NextFunction
): Promise<void> => {
  const idempotencyKey = req.header('Idempotency-Key');

  if (!idempotencyKey) {
    res.status(400).json({
      status: 'error',
      message: 'Missing Idempotency-Key header',
    });
    return;
  }

  // Validate UUID format
  const parsed = uuidSchema.safeParse(idempotencyKey);
  if (!parsed.success) {
    res.status(400).json({
      status: 'error',
      message: parsed.error.issues[0].message,
    });
    return;
  }

  const redisKey = `idempotency:key:${idempotencyKey}`;
  // Stored with the key so the same key can't silently carry a different payload.
  const fp = fingerprint(req.body);

  // Fail open: with Redis unreachable we skip the early duplicate check and let the
  // request through. A retried event may then be published twice, but the consumer's
  // INSERT ... ON CONFLICT (id) DO NOTHING stores it once.
  const failOpen = (): void => {
    res.setHeader('X-Idempotency-Check', 'skipped-redis-unavailable');
    next();
  };

  try {
    // Attempt to acquire an execution lock with 10 seconds TTL
    // NX: Only set if the key does not exist
    const lock = await tryRedis(() => redis.set(redisKey, `IN_PROGRESS:${fp}`, 'EX', 10, 'NX'));
    if (!lock.ok) {
      failOpen();
      return;
    }

    if (!lock.value) {
      // Key exists! Fetch the status
      const current = await tryRedis(() => redis.get(redisKey));
      if (!current.ok) {
        failOpen();
        return;
      }
      const currentValue = current.value;

      // Formats: IN_PROGRESS:<fingerprint> | RESOLVED:<fingerprint>:<json>
      const [state, storedFp] = (currentValue ?? '').split(':', 2);

      if ((state === 'IN_PROGRESS' || state === 'RESOLVED') && storedFp !== fp) {
        res.status(422).json({
          status: 'error',
          message: 'Idempotency-Key was already used with a different request payload',
        });
        return;
      }

      if (state === 'IN_PROGRESS') {
        // Active request in flight: return 409 Conflict
        res.status(409).json({
          status: 'error',
          message: 'A request with this Idempotency-Key is already in progress',
        });
        return;
      }

      if (state === 'RESOLVED' && currentValue) {
        // Request was already processed: serve cached response
        const cachedResponseStr = currentValue.substring('RESOLVED:'.length + fp.length + 1);
        const cachedResponse = JSON.parse(cachedResponseStr);

        res.status(cachedResponse.statusCode).json(cachedResponse.body);
        return;
      }

      // The lock expired between the two calls (or the value is unreadable): let the
      // request through rather than failing it; Postgres dedupes.
      failOpen();
      return;
    }

    // Intercept res.json to capture response and save to Redis on success
    const originalJson = res.json;
    res.json = function (body): Response {
      // Capture only successful/acceptable status codes for idempotency storage (e.g. 2xx, 4xx)
      // Standard practice: cache successful processing, but avoid caching transient server errors (5xx)
      if (res.statusCode >= 200 && res.statusCode < 500) {
        const responseData = {
          statusCode: res.statusCode,
          body,
        };
        // Store resolved response in Redis with a 24-hour (86400 seconds) expiration.
        // Best effort: tryRedis never throws, and a missed write only loses the replay.
        void tryRedis(() =>
          redis.set(redisKey, `RESOLVED:${fp}:${JSON.stringify(responseData)}`, 'EX', 86400)
        );
      } else {
        // If it's a 5xx error, delete the lock so client can retry immediately
        void tryRedis(() => redis.del(redisKey));
      }

      return originalJson.call(this, body);
    };

    next();
  } catch (error) {
    next(error);
  }
};
