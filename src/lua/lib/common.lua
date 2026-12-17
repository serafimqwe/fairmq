-- What every script uses: the queue prefix, the clock, group scheduling and
-- the notice to idle workers. The keys are described in
-- `src/lua/README.md`.

local P = KEYS[1]

local function nowMs()
  local t = redis.call('TIME')
  return tonumber(t[1]) * 1000 + math.floor(tonumber(t[2]) / 1000)
end

-- The same clock with the microsecond fraction, in ms (three places): it is
-- the rotation tie-breaker. A smaller fraction vanishes in the `double` of a
-- time in ms (the step there is ~0.00024), and the tie would fall to the
-- alphabetical order of the groups.
local function fineNowMs()
  local t = redis.call('TIME')
  return tonumber(t[1]) * 1000 + tonumber(t[2]) / 1000
end

local function subKey(g, s)
  return P .. 'sub:' .. g .. ':' .. s
end

local function rescoreGroup(g, floor)
  local head = redis.call('ZRANGE', P .. 'subs:' .. g, 0, 0, 'WITHSCORES')
  if #head == 0 then
    redis.call('ZREM', P .. 'ready', g)
    return
  end
  local score = tonumber(head[2])
  if floor ~= nil and score < floor then score = floor end
  redis.call('ZADD', P .. 'ready', string.format('%.3f', score), g)
end

local function schedule(g, s, at)
  redis.call('ZADD', P .. 'subs:' .. g, at, s)
  redis.call('ZADD', P .. 'ready', 'LT', at, g)
end

-- Wakes an idle worker: now (`now`, score 0) or at the time of the next
-- deferred item (`next`, the earliest known). Two members at most: it does not
-- grow with load, and whoever wakes redoes the `claim`, which says how long to
-- wait. A deferred item due after the one already waiting (`armed`) wakes nobody.
local function wake(at, now)
  if at <= now then
    redis.call('ZADD', P .. 'wake', 0, 'now')
    return
  end
  local armed = redis.call('GET', P .. 'armed')
  if armed and tonumber(string.match(armed, '^(%d+)')) <= at then return end
  redis.call('ZADD', P .. 'wake', 'LT', at, 'next')
end

local function count(field)
  redis.call('HINCRBY', P .. 'count', field, 1)
end

local function owns(key, tk)
  return redis.call('HGET', key, 'tk') == tk
end

-- Returns the item to the queue for `at`. The token advances: whoever held it
-- loses the right to `ack`, `fail` and `extend`.
local function retry(id, ordered, at, inc, now)
  local key = P .. 'item:' .. id
  local f = redis.call('HMGET', key, 'g', 's')
  redis.call('ZREM', P .. 'inflight', id)
  if not f[1] then return 0 end
  redis.call('HINCRBY', key, 'tk', 1)
  redis.call('HSET', key, 'nb', at)
  if inc then redis.call('HINCRBY', key, 'att', 1) end
  redis.call('ZADD', P .. 'enq', at, id)
  if ordered ~= '1' then redis.call('LPUSH', subKey(f[1], f[2]), id) end
  schedule(f[1], f[2], at)
  wake(at, now)
  return 1
end
