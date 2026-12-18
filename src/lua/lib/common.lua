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

-- Unordered: the subgroup's items not yet due, score = ready at, so `claim` never pops one early.
local function laterKey(g, s)
  return P .. 'later:' .. g .. ':' .. s
end

-- In an unordered list while `later:<g>:<s>` is non-empty: `claim` checks that zset only on popping it.
local LATER_MARK = '\0later'

-- `later` indexes the subgroups with a `later:` zset, score = when `reap` should check them.
local function laterMember(g, s)
  return g .. '\0' .. s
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

-- Unordered: `LT`, since one item's time must not hold back the others already due in the subgroup.
local function scheduleUnordered(g, s, at)
  redis.call('ZADD', P .. 'subs:' .. g, 'LT', at, s)
  return placeReady(g, at)
end

local function holdLater(g, s, id, at)
  local lk = laterKey(g, s)
  redis.call('ZADD', lk, at, id)
  if redis.call('ZCARD', lk) == 1 then redis.call('RPUSH', subKey(g, s), LATER_MARK) end
  redis.call('ZADD', P .. 'later', 'LT', at, laterMember(g, s))
end

-- `first`: the subgroup's earliest deferred entry, or none; the caller handles the marker.
local function trackLater(g, s, first)
  if #first > 0 then
    redis.call('ZADD', P .. 'later', first[2], laterMember(g, s))
  else
    redis.call('ZREM', P .. 'later', laterMember(g, s))
  end
end

-- Unordered: takes `id` out of its subgroup's deferred items; false when it was not there.
local function unholdLater(g, s, id)
  local lk = laterKey(g, s)
  if redis.call('ZREM', lk, id) == 0 then return false end
  local first = redis.call('ZRANGE', lk, 0, 0, 'WITHSCORES')
  trackLater(g, s, first)
  if #first == 0 then redis.call('LREM', subKey(g, s), 1, LATER_MARK) end
  return true
end

-- Unordered, `id` just pushed and `len` long: a lone item waits on its subgroup's score instead.
local function holdIfShared(g, s, id, at, now, len, atHead)
  if at <= now or len == 1 then return end
  if atHead then
    redis.call('LPOP', subKey(g, s))
  else
    redis.call('RPOP', subKey(g, s))
  end
  holdLater(g, s, id, at)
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
  local readyAt
  if ordered == '1' then
    readyAt = schedule(g, s, at)
  else
    local pushed = redis.call('LPUSH', subKey(g, s), id)
    holdIfShared(g, s, id, at, now, pushed, true)
    readyAt = scheduleUnordered(g, s, at)
  end
  if readyAt then wake(readyAt, now) end
  return 1
end
