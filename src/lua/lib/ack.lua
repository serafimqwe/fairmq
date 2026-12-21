--- @include "common"
--- @include "dead"

-- `dead`: {reason, err, max, maxAgeMs}; a dropped item goes to the dead letters when max > 0.
-- `outcome` nil removes the item without counting it (a schedule's run that no longer fires).
local function ack(id, tk, ordered, outcome, now, dead)
  local key = P .. 'item:' .. id
  local g, s, owner = unpack(redis.call('HMGET', key, 'g', 's', 'tk'))
  if not g or owner ~= tk then
    count('stale', now)
    return 0
  end
  -- No `ZREM enq`: only `add` (no token yet) and `retry` (new token) put an item there.
  redis.call('ZREM', P .. 'inflight', id)
  if outcome == 'dropped' and dead.max > 0 then
    bury(id, dead.reason, dead.err, now, dead.max, dead.maxAgeMs)
  else
    redis.call('DEL', key)
  end
  if outcome then count(outcome, now) end
  if ordered ~= '1' then return 1 end
  local sk = subKey(g, s)
  if redis.call('LINDEX', sk, 0) == id then
    redis.call('LPOP', sk)
  else
    redis.call('LREM', sk, 1, id)
  end
  local nextId = redis.call('LINDEX', sk, 0)
  if nextId then
    local nb = tonumber(redis.call('HGET', P .. 'item:' .. nextId, 'nb')) or 0
    if nb < now then nb = now end
    local readyAt = schedule(g, s, nb)
    if readyAt then wake(readyAt, now) end
  end
  return 1
end

local function deadArgs(reason, err, max, maxAgeMs)
  return { reason = reason, err = err, max = tonumber(max), maxAgeMs = tonumber(maxAgeMs) }
end
