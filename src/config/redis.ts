import { Redis } from 'ioredis';
import { env } from './env.js';

// Create a redis client instance
const redis = new Redis(env.REDIS_URL, {
  maxRetriesPerRequest: null, // Critical for robust connection retries
  // With the offline queue and no retry cap, commands issued during an outage
  // would wait forever. Bound them; request-path callers go through tryRedis()
  // (src/lib/failOpenRedis.ts), which turns a failure into "continue without Redis".
  commandTimeout: 2000,
  retryStrategy(times: number) {
    const delay = Math.min(times * 100, 3000);
    return delay;
  },
});

redis.on('connect', () => {
  console.log('🔌 Connected to Redis (Command Client) successfully');
});

redis.on('error', (err: unknown) => {
  console.error('❌ Redis Command Client Error:', err);
});

// Create a duplicate connection specifically for blocking subscriptions
// We disable enableReadyCheck because subscriber connections cannot execute standard commands like INFO
// autoResubscribe is off on purpose. On reconnect ioredis re-issues SUBSCRIBE itself, with no
// callback and no .catch; with commandTimeout set above, a re-subscribe that gets no answer
// (Redis up at the TCP level but not responding yet) rejects with "Command timed out" and,
// unhandled, exits the whole process. websocket.ts re-subscribes on 'ready' and handles failure.
export const subRedis = redis.duplicate({ enableReadyCheck: false, autoResubscribe: false });

subRedis.on('connect', () => {
  console.log('🔌 Connected to Redis (Subscription Client) successfully');
});

subRedis.on('error', (err: unknown) => {
  console.error('❌ Redis Subscription Client Error:', err);
});

export default redis;
