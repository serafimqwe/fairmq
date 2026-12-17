--- @include "common"

-- The item finished (`done`) or was dropped (`dropped`). Without the current
-- token it does nothing: the lease expired and the item belongs to another worker.
local function ack(id, tk, ordered, outcome, now)
  local key = P .. 'item:' .. id
  local f = redis.call('HMGET', key, 'g', 's', 'tk')
  if not f[1] or f[3] ~= tk then
    count('stale')
    return 0
  end
  redis.call('ZREM', P .. 'inflight', id)
  redis.call('ZREM', P .. 'enq', id)
  redis.call('DEL', key)
  count(outcome)
  if ordered ~= '1' then return 1 end
  local g, s = f[1], f[2]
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
    schedule(g, s, nb)
    wake(nb, now)
  end
  return 1
end
