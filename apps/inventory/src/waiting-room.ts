import type Redis from 'ioredis';

const WR_ENTER_LUA = `
local admitted = KEYS[1]
local queue = KEYS[2]
local seqKey = KEYS[3]
local user = ARGV[1]
local now = tonumber(ARGV[2])
local lease = tonumber(ARGV[3])
local batch = tonumber(ARGV[4])
local maxQueue = tonumber(ARGV[5])

redis.call('ZREMRANGEBYSCORE', admitted, '-inf', now)
local existing = redis.call('ZSCORE', admitted, user)
if existing and tonumber(existing) > now then
  return {'admitted', 0, tostring(tonumber(existing) - now)}
end

local selfAdmitted = false
while redis.call('ZCARD', admitted) < batch and redis.call('ZCARD', queue) > 0 do
  local popped = redis.call('ZPOPMIN', queue, 1)
  local member = popped[1]
  if member then
    redis.call('ZADD', admitted, now + lease, member)
    if member == user then selfAdmitted = true end
  end
end
if selfAdmitted then
  redis.call('PEXPIRE', admitted, lease * 10 + 60000)
  return {'admitted', 0, tostring(lease)}
end

local qScore = redis.call('ZSCORE', queue, user)
if qScore then
  local pos = redis.call('ZRANK', queue, user)
  local first = redis.call('ZRANGE', admitted, 0, 0, 'WITHSCORES')
  local retry = lease
  if first[2] then retry = math.max(200, tonumber(first[2]) - now) end
  return {'queued', pos + 1, tostring(retry)}
end

if redis.call('ZCARD', admitted) < batch then
  redis.call('ZADD', admitted, now + lease, user)
  redis.call('PEXPIRE', admitted, lease * 10 + 60000)
  return {'admitted', 0, tostring(lease)}
end

if redis.call('ZCARD', queue) >= maxQueue then
  return {'full', 0, tostring(lease)}
end

local seq = redis.call('INCR', seqKey)
redis.call('ZADD', queue, now * 1000000 + seq, user)
redis.call('PEXPIRE', queue, 3600000)
redis.call('PEXPIRE', seqKey, 3600000)
local pos = redis.call('ZRANK', queue, user)
local first = redis.call('ZRANGE', admitted, 0, 0, 'WITHSCORES')
local retry = lease
if first[2] then retry = math.max(200, tonumber(first[2]) - now) end
return {'queued', pos + 1, tostring(retry)}
`;

export interface WaitingRoomConfig {
  products: Set<string>;
  batchSize: number;
  leaseMs: number;
  maxQueue: number;
}

export function isWaitingRoomRequired(config: WaitingRoomConfig, storeId: string, productId: string): boolean {
  return (
    config.products.has('*') ||
    config.products.has(`${storeId}:${productId}`) ||
    config.products.has(productId)
  );
}

export interface WaitingRoomDecision {
  admitted: boolean;
  full: boolean;
  position: number;
  retryAfterMs: number;
}

export class WaitingRoom {
  private readonly redis: Redis;
  private readonly config: WaitingRoomConfig;

  constructor(redis: Redis, config: WaitingRoomConfig) {
    this.redis = redis;
    this.config = config;
    (redis as unknown as { defineCommand: (name: string, def: unknown) => void }).defineCommand('blinkutWrEnter', {
      numberOfKeys: 3,
      lua: WR_ENTER_LUA,
    });
  }

  async enter(storeId: string, productId: string, userId: string): Promise<WaitingRoomDecision> {
    const fn = (this.redis as unknown as Record<string, (...args: Array<string | number>) => Promise<unknown>>)[
      'blinkutWrEnter'
    ];
    const scope = `${storeId}:${productId}`;
    const raw = (await fn.call(
      this.redis,
      `wr:${scope}:admitted`,
      `wr:${scope}:queue`,
      `wr:${scope}:seq`,
      userId,
      Date.now(),
      this.config.leaseMs,
      this.config.batchSize,
      this.config.maxQueue,
    )) as [string, string | number, string | number];
    const status = String(raw[0]);
    const position = Number(raw[1]);
    const retryAfterMs = Number(raw[2]);
    return { admitted: status === 'admitted', full: status === 'full', position, retryAfterMs };
  }
}
