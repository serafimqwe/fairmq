--- @include "add"
--- @arg id
--- @arg ordered

-- 1 = back in the queue with attempts reset, 0 = no such dead letter, -1 = the id is queued again.
local id = ARG.id
local deadKey = P .. 'dead:' .. id
local payload, g, s, cost, trace, scheduleKey =
  unpack(redis.call('HMGET', deadKey, 'p', 'g', 's', 'c', 'tr', 'sk'))
if not payload then return 0 end
if redis.call('EXISTS', P .. 'item:' .. id) == 1 then return -1 end
local now = nowMs()
local _, readyAt = addItem(id, g, s, payload, 0, cost or 1, ARG.ordered, now, trace)
-- A schedule's run comes back as a plain item that names its schedule: with no `sp`, it fires no window.
if scheduleKey then redis.call('HSET', P .. 'item:' .. id, 'sk', scheduleKey) end
redis.call('DEL', deadKey)
redis.call('ZREM', P .. 'dead', id)
if readyAt then wake(readyAt, now) end
return 1
