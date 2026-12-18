--- @include "common"

-- Idempotent by id: nil when the item already exists, else when it becomes ready and when its
-- group can be served (later while paused, false when paused with no end).
local function addItem(id, g, s, payload, delayMs, cost, ordered, now, trace)
  local key = P .. 'item:' .. id
  if redis.call('EXISTS', key) == 1 then return nil end
  local at = now + tonumber(delayMs)
  redis.call('HSET', key, 'p', payload, 'g', g, 's', s, 'att', 0, 'c', cost, 'nb', at, 'enq', now)
  -- Absent unless set, so an untraced item costs no extra field.
  if trace and trace ~= '' then redis.call('HSET', key, 'tr', trace) end
  redis.call('ZADD', P .. 'enq', at, id)
  if ordered ~= '1' then
    local pushed = redis.call('RPUSH', subKey(g, s), id)
    holdIfShared(g, s, id, at, now, pushed, false)
    return at, scheduleUnordered(g, s, at) or false
  end
  local readyAt = at
  if redis.call('RPUSH', subKey(g, s), id) == 1 then readyAt = schedule(g, s, at) end
  return at, readyAt or false
end
