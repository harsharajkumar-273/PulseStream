import redis from '../config/redis.js';

// Redis only accelerates the gateway (auth cache, early duplicate rejection,
// dashboard fan-out). Correctness lives in Postgres, so a Redis outage must
// degrade the gateway, not stop it. Every Redis call on the request path goes
// through tryRedis(), which never throws and never makes a request wait out
// the full command timeout more than once per OPEN_MS.

const OPEN_MS = 5_000;

let openUntil = 0; // 0 = breaker closed; otherwise skip Redis until this time
let probing = false; // only one request tests a recovering Redis at a time

export type RedisResult<T> = { ok: true; value: T } | { ok: false };

const UNAVAILABLE = { ok: false } as const;

export async function tryRedis<T>(op: () => Promise<T>): Promise<RedisResult<T>> {
  // Not connected (or reconnecting): fail instantly instead of queueing.
  if (redis.status !== 'ready') return UNAVAILABLE;

  let isProbe = false;
  if (openUntil !== 0) {
    if (Date.now() < openUntil || probing) return UNAVAILABLE;
    probing = true;
    isProbe = true;
  }

  try {
    const value = await op();
    openUntil = 0;
    return { ok: true, value };
  } catch (err) {
    if (openUntil === 0 || isProbe) {
      console.error(
        `⚠️  Redis unavailable, continuing without it for ${OPEN_MS}ms:`,
        err instanceof Error ? err.message : err
      );
    }
    openUntil = Date.now() + OPEN_MS;
    return UNAVAILABLE;
  } finally {
    if (isProbe) probing = false;
  }
}

// Test hook: put the breaker back to its initial state.
export function resetRedisBreaker(): void {
  openUntil = 0;
  probing = false;
}
