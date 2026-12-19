--- @include "ack"
--- @include "add"

-- When a subgroup is ready once its head left: past the marker, its earliest deferred item counts.
local function headReadyAt(g, s, head)
  if head ~= LATER_MARK then
    return tonumber(redis.call('HGET', P .. 'item:' .. head, 'nb')) or nowMs()
  end
  local at = tonumber(redis.call('ZRANGE', laterKey(g, s), 0, 0, 'WITHSCORES')[2])
  local after = redis.call('LINDEX', subKey(g, s), 1)
  if after then
    local nb = tonumber(redis.call('HGET', P .. 'item:' .. after, 'nb'))
    if nb and (not at or nb < at) then at = nb end
  end
  return at or nowMs()
end

-- Removes an item that is not in flight from its subgroup, which moves on to its next head.
local function unqueue(id)
  local key = P .. 'item:' .. id
  local g, s = unpack(redis.call('HMGET', key, 'g', 's'))
  if not g then return end
  local sk = subKey(g, s)
  redis.call('ZREM', P .. 'enq', id)
  redis.call('DEL', key)
  if unholdLater(g, s, id) then
    if redis.call('LLEN', sk) > 0 then return end
  else
    local wasHead = redis.call('LINDEX', sk, 0) == id
    redis.call('LREM', sk, 1, id)
    if not wasHead then return end
    local head = redis.call('LINDEX', sk, 0)
    if head then
      schedule(g, s, headReadyAt(g, s, head))
      return
    end
  end
  redis.call('ZREM', P .. 'subs:' .. g, s)
  if redis.call('ZCARD', P .. 'subs:' .. g) == 0 then redis.call('ZREM', P .. 'ready', g) end
end

-- The run of `key` due at `at` (a string, so the id never goes through a float): `<key>:<at>`.
local function runId(key, at)
  return key .. ':' .. at
end

-- `sp` marks a run whose window has not fired yet: firing clears it, and `reap` never drops it.
local function addRun(key, at, now, ordered)
  local g, s, payload, cost = unpack(redis.call('HMGET', P .. 'sched:' .. key, 'g', 's', 'p', 'c'))
  local id = runId(key, at)
  local delay = math.max(0, tonumber(at) - now)
  local added, readyAt = addItem(id, g, s, payload, delay, cost, ordered, now)
  if not added then return end
  redis.call('HSET', P .. 'item:' .. id, 'sk', key, 'sp', '1')
  if readyAt then wake(readyAt, now) end
end

-- Queued and not fired, or claimed and not fired yet; a run gone unfired was run by a worker
-- that skips `startScheduledRun` (beta.2), so its window counts as fired.
local function runPending(key, at)
  local id = runId(key, at)
  if redis.call('HGET', P .. 'item:' .. id, 'sp') == '1' then return true end
  return redis.call('ZSCORE', P .. 'inflight', id) ~= false
end

-- A claimed run keeps its place: firing it finds the schedule moved on and removes it unrun.
local function dropPendingRun(key)
  local at = redis.call('HGET', P .. 'sched:' .. key, 'next')
  if not at then return end
  local id = runId(key, at)
  if redis.call('HGET', P .. 'item:' .. id, 'sp') ~= '1' then return end
  if redis.call('ZSCORE', P .. 'inflight', id) then return end
  unqueue(id)
end
