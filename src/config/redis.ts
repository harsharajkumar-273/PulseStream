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
export const subRedis = redis.duplicate({ enableReadyCheck: false });

subRedis.on('connect', () => {
  console.log('🔌 Connected to Redis (Subscription Client) successfully');
});

subRedis.on('error', (err: unknown) => {
  console.error('❌ Redis Subscription Client Error:', err);
});

export default redis;
