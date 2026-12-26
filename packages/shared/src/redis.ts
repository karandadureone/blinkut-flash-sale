import Redis from 'ioredis';

export function createRedis(url = process.env.REDIS_URL || 'redis://localhost:56379'): Redis {
  return new Redis(url, {
    maxRetriesPerRequest: 1,
    enableOfflineQueue: false,
    connectTimeout: 2000,
    lazyConnect: false,
  });
}

const TOKEN_BUCKET_LUA = `
local key = KEYS[1]
local capacity = tonumber(ARGV[1])
local refill_per_sec = tonumber(ARGV[2])
local now_ms = tonumber(ARGV[3])
local cost = tonumber(ARGV[4])
local data = redis.call('HMGET', key, 'tokens', 'ts')
local tokens = tonumber(data[1])
local ts = tonumber(data[2])
if tokens == nil or ts == nil then
  tokens = capacity
  ts = now_ms
end
local elapsed = math.max(0, now_ms - ts)
tokens = math.min(capacity, tokens + (elapsed / 1000.0) * refill_per_sec)
if tokens >= cost then
  tokens = tokens - cost
  redis.call('HSET', key, 'tokens', tostring(tokens), 'ts', tostring(now_ms))
  redis.call('PEXPIRE', key, math.max(60000, math.ceil((capacity / math.max(refill_per_sec, 0.001)) * 2000)))
  return {1, math.floor(tokens), 0}
end
local missing = cost - tokens
local retry_ms = math.ceil((missing / math.max(refill_per_sec, 0.001)) * 1000)
redis.call('HSET', key, 'tokens', tostring(tokens), 'ts', tostring(now_ms))
redis.call('PEXPIRE', key, math.max(60000, math.ceil((capacity / math.max(refill_per_sec, 0.001)) * 2000)))
return {0, math.floor(tokens), retry_ms}
`;

export interface RateLimitResult {
  allowed: boolean;
  remaining: number;
  retryAfterMs: number;
}

export interface BucketOptions {
  key: string;
  capacity: number;
  refillPerSec: number;
  cost?: number;
}

export class TokenBucketLimiter {
  private readonly redis: Redis;
  private readonly prefix: string;

  constructor(redis: Redis, prefix: string) {
    this.redis = redis;
    this.prefix = prefix;
    (redis as unknown as { defineCommand: (name: string, def: unknown) => void }).defineCommand('blinkutTokenBucket', {
      numberOfKeys: 1,
      lua: TOKEN_BUCKET_LUA,
    });
  }

  async consume(opts: BucketOptions): Promise<RateLimitResult> {
    const fn = (this.redis as unknown as Record<string, (...args: Array<string | number>) => Promise<unknown>>)[
      'blinkutTokenBucket'
    ];
    const raw = (await fn.call(
      this.redis,
      `${this.prefix}:${opts.key}`,
      opts.capacity,
      opts.refillPerSec,
      Date.now(),
      opts.cost ?? 1,
    )) as [number | string, number | string, number | string];
    return {
      allowed: Number(raw[0]) === 1,
      remaining: Number(raw[1]),
      retryAfterMs: Number(raw[2]),
    };
  }
}

export function retryAfterSecondsFromMs(ms: number): number {
  return Math.max(1, Math.ceil(ms / 1000));
}
