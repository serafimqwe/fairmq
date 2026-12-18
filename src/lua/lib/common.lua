local P = KEYS[1]

local function nowMs()
  local t = redis.call('TIME')
  return tonumber(t[1]) * 1000 + math.floor(tonumber(t[2]) / 1000)
end

-- Three decimals only: finer digits are lost in a double of epoch ms, and ties fall to group name order.
local function fineNowMs()
  local t = redis.call('TIME')
  return tonumber(t[1]) * 1000 + tonumber(t[2]) / 1000
end

local function subKey(g, s)
  return P .. 'sub:' .. g .. ':' .. s
end

-- `headScore`: the score of the group's first subgroup, nil when it has none.
local function placeGroup(g, headScore, floor)
  if headScore == nil then
    redis.call('ZREM', P .. 'ready', g)
    return
  end
  local score = tonumber(headScore)
  if floor ~= nil and score < floor then score = floor end
  redis.call('ZADD', P .. 'ready', string.format('%.3f', score), g)
end

-- Returns when the group can be served: `at`, or its pause's end; nil = paused with no end, kept out of `ready`.
local function placeReady(g, at)
  local pausedUntil = redis.call('ZSCORE', P .. 'paused', g)
  if pausedUntil == 'inf' then return nil end
  -- An ended pause scores below `at` (now or later), so it needs no clock read here.
  if pausedUntil and tonumber(pausedUntil) > at then at = tonumber(pausedUntil) end
  redis.call('ZADD', P .. 'ready', 'LT', at, g)
  return at
end

local function schedule(g, s, at)
  redis.call('ZADD', P .. 'subs:' .. g, at, s)
  return placeReady(g, at)
end

-- `armed` is '<until ms>|<worker id>': the idle worker already waiting, and until when.
local function armedUntil(armed)
  return tonumber(string.match(armed, '^(%d+)'))
end

local function armedBy(armed)
  return string.match(armed, '|(.*)$')
end

local function wake(at, now)
  if at <= now then
    redis.call('ZADD', P .. 'wake', 0, 'now')
    return
  end
  local armed = redis.call('GET', P .. 'armed')
  if armed and armedUntil(armed) <= at then return end
  redis.call('ZADD', P .. 'wake', 'LT', at, 'next')
end

-- Minutes of per-minute history to keep; 0 = off. Each settling script sets it from its argument.
local historyMinutes = 0

-- The bucket of `now`'s minute expires `historyMinutes` after it, so old minutes leave with no traffic.
local function countMinute(field, now)
  local minute = math.floor(now / 60000)
  local key = P .. 'hist:' .. minute
  if redis.call('HINCRBY', key, field, 1) == 1 then
    redis.call('EXPIREAT', key, (minute + historyMinutes) * 60)
  end
end

-- `now` may be nil where the script has not read the clock: history off then costs no `TIME`.
local function count(field, now)
  redis.call('HINCRBY', P .. 'count', field, 1)
  if historyMinutes > 0 then countMinute(field, now or nowMs()) end
end

local function owns(key, tk)
  return redis.call('HGET', key, 'tk') == tk
end

-- A new token revokes the old lease: its holder can no longer ack, fail or extend.
local function nextToken(key)
  return tostring(redis.call('HINCRBY', key, 'tk', 1))
end

local function retry(id, ordered, at, countAttempt, now)
  local key = P .. 'item:' .. id
  local g, s = unpack(redis.call('HMGET', key, 'g', 's'))
  redis.call('ZREM', P .. 'inflight', id)
  if not g then return 0 end
  nextToken(key)
  redis.call('HSET', key, 'nb', at)
  if countAttempt then redis.call('HINCRBY', key, 'att', 1) end
  redis.call('ZADD', P .. 'enq', at, id)
  if ordered ~= '1' then redis.call('LPUSH', subKey(g, s), id) end
  local readyAt = schedule(g, s, at)
  if readyAt then wake(readyAt, now) end
  return 1
end
