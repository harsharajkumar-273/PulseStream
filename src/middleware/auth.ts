import { Request, Response, NextFunction } from 'express';
import db from '../config/db.js';
import redis from '../config/redis.js';
import { tryRedis } from '../lib/failOpenRedis.js';

// Extend Express Request interface to hold authenticated client metadata
declare global {
  namespace Express {
    interface Request {
      client?: {
        id: string;
        name: string;
      };
    }
  }
}

type ClientMeta = { id: string; name: string };

// Per-instance cache so authentication keeps working, without hammering
// Postgres, while Redis is down. Deliberately short: a revoked key stops
// working here within LOCAL_TTL_MS (Redis keeps its own 5 minute TTL).
const LOCAL_TTL_MS = 30_000;
const LOCAL_MAX_ENTRIES = 10_000;
const localCache = new Map<string, { client: ClientMeta; expiresAt: number }>();

const localGet = (apiKey: string): ClientMeta | undefined => {
  const hit = localCache.get(apiKey);
  if (!hit) return undefined;
  if (hit.expiresAt <= Date.now()) {
    localCache.delete(apiKey);
    return undefined;
  }
  return hit.client;
};

const localSet = (apiKey: string, client: ClientMeta): void => {
  if (localCache.size >= LOCAL_MAX_ENTRIES) {
    // Map iterates in insertion order: drop the oldest entry.
    const oldest = localCache.keys().next().value;
    if (oldest !== undefined) localCache.delete(oldest);
  }
  localCache.set(apiKey, { client, expiresAt: Date.now() + LOCAL_TTL_MS });
};

// Test hook.
export const clearAuthLocalCache = (): void => localCache.clear();

export const authenticate = async (
  req: Request,
  res: Response,
  next: NextFunction
): Promise<void> => {
  try {
    const apiKey = req.header('x-api-key');

    if (!apiKey) {
      res.status(401).json({
        status: 'error',
        message: 'Unauthorized: Missing API Key in x-api-key header',
      });
      return;
    }

    const cacheKey = `client:key:${apiKey}`;

    // 1. In-process cache, then Redis. Redis being down is a cache miss, not an error.
    const local = localGet(apiKey);
    if (local) {
      req.client = local;
      next();
      return;
    }

    const cached = await tryRedis(() => redis.get(cacheKey));
    if (cached.ok && cached.value) {
      const client: ClientMeta = JSON.parse(cached.value);
      localSet(apiKey, client);
      req.client = client;
      next();
      return;
    }

    // 2. Cache Miss (or Redis unavailable): Query PostgreSQL
    const query = 'SELECT id, name, active FROM clients WHERE api_key = $1 LIMIT 1';
    const result = await db.query(query, [apiKey]);

    if (result.rows.length === 0) {
      res.status(401).json({
        status: 'error',
        message: 'Unauthorized: Invalid API Key',
      });
      return;
    }

    const client = result.rows[0];

    if (!client.active) {
      res.status(401).json({
        status: 'error',
        message: 'Unauthorized: API Key has been deactivated',
      });
      return;
    }

    const clientMetadata = { id: client.id, name: client.name };

    // 3. Cache the valid key: locally, and in Redis for 5 minutes (best effort, not awaited).
    localSet(apiKey, clientMetadata);
    void tryRedis(() => redis.setex(cacheKey, 300, JSON.stringify(clientMetadata)));

    req.client = clientMetadata;
    next();
  } catch (error) {
    next(error);
  }
};
