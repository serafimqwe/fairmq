--- @include "common"

-- Bounded per call so a drop never blocks Valkey; each drop trims more than it adds.
local DEAD_TRIM = 10

-- Removes the oldest dead letters past `max` entries or older than `maxAgeMs`, at most DEAD_TRIM.
local function trimDead(max, maxAgeMs, now)
  local cutoff = now - maxAgeMs
  for _ = 1, DEAD_TRIM do
    local oldest = redis.call('ZRANGE', P .. 'dead', 0, 0, 'WITHSCORES')
    if #oldest == 0 then return end
    local over = redis.call('ZCARD', P .. 'dead') > max
    if not over and tonumber(oldest[2]) >= cutoff then return end
    redis.call('ZREM', P .. 'dead', oldest[1])
    redis.call('DEL', P .. 'dead:' .. oldest[1])
  end
end

-- Moves the item's hash to `dead:<id>`; a dead letter of an earlier drop of the same id is replaced.
local function bury(id, reason, err, now, max, maxAgeMs)
  local key = P .. 'item:' .. id
  local payload, g, s, attempts, cost, enqueuedAt, trace, scheduleKey =
    unpack(redis.call('HMGET', key, 'p', 'g', 's', 'att', 'c', 'enq', 'tr', 'sk'))
  redis.call('DEL', key)
  local deadKey = P .. 'dead:' .. id
  redis.call('DEL', deadKey)
  redis.call(
    'HSET',
    deadKey,
    'p',
    payload,
    'g',
    g,
    's',
    s,
    'att',
    attempts,
    'c',
    cost,
    'enq',
    enqueuedAt,
    'at',
    now,
    'why',
    reason,
    'err',
    err
  )
  -- Kept so `retryDropped` puts the item back in its original trace.
  if trace then redis.call('HSET', deadKey, 'tr', trace) end
  if scheduleKey then redis.call('HSET', deadKey, 'sk', scheduleKey) end
  redis.call('ZADD', P .. 'dead', now, id)
  trimDead(max, maxAgeMs, now)
end
