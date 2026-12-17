--- @include "ack"
--- @arg ordered
--- @arg max
--- @arg guardMs
--- @arg maxAttempts

-- An expired lease goes back to the queue with an attempt counted. With a lock
-- (`guardMs` > 0), only one `reap` per interval across all workers (-1 = another
-- already swept); if the sweep hit the max, the lock is released so the next
-- one follows right away. With `maxAttempts` > 0, a lease that expires on the
-- last attempt drops the item (`dropped`): it is the item that crashes the
-- process, which never reaches `fail`.
local max = tonumber(ARG.max)
local guard = tonumber(ARG.guardMs)
local limit = tonumber(ARG.maxAttempts)
if guard > 0 and not redis.call('SET', P .. 'reaping', '1', 'NX', 'PX', guard) then return -1 end
local now = nowMs()
local dead = redis.call('ZRANGEBYSCORE', P .. 'inflight', '-inf', now, 'LIMIT', 0, max)
for _, id in ipairs(dead) do
  local f = redis.call('HMGET', P .. 'item:' .. id, 'att', 'tk')
  if limit > 0 and f[2] and (tonumber(f[1]) or 0) + 1 >= limit then
    ack(id, f[2], ARG.ordered, 'dropped', now)
  elseif retry(id, ARG.ordered, now, true, now) == 1 then
    count('reaped')
  end
end
if #dead >= max then redis.call('DEL', P .. 'reaping') end
return #dead
