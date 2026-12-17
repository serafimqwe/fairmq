--- @include "common"

local function ack(id, tk, ordered, outcome, now)
  local key = P .. 'item:' .. id
  local g, s, owner = unpack(redis.call('HMGET', key, 'g', 's', 'tk'))
  if not g or owner ~= tk then
    count('stale')
    return 0
  end
  -- No `ZREM enq`: only `add` (no token yet) and `retry` (new token) put an item there.
  redis.call('ZREM', P .. 'inflight', id)
  redis.call('DEL', key)
  count(outcome)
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
    schedule(g, s, nb)
    wake(nb, now)
  end
  return 1
end
