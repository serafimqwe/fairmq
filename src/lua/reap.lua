--- @include "ack"
--- @include "liveness"
--- @include "later"
--- @arg ordered
--- @arg max
--- @arg guardMs
--- @arg maxAttempts
--- @arg deadMax
--- @arg deadMaxAgeMs
--- @arg historyMinutes

-- Returns how many expired leases were swept, or -1 when another worker holds `reaping`.
historyMinutes = tonumber(ARG.historyMinutes)
local max = tonumber(ARG.max)
local guard = tonumber(ARG.guardMs)
local maxAttempts = tonumber(ARG.maxAttempts)
local dead = deadArgs('reaped', '', ARG.deadMax, ARG.deadMaxAgeMs)
if guard > 0 and not redis.call('SET', P .. 'reaping', '1', 'NX', 'PX', guard) then return -1 end
local now = nowMs()
local expired = redis.call('ZRANGEBYSCORE', P .. 'inflight', '-inf', now, 'LIMIT', 0, max)
for _, id in ipairs(expired) do
  local attempts, tk, pending = unpack(redis.call('HMGET', P .. 'item:' .. id, 'att', 'tk', 'sp'))
  -- Expired on its last attempt: the item crashes the worker, so it never reaches `fail`.
  -- A run whose window never fired never reached a handler: no attempt spent, and never dropped.
  local reachedHandler = pending ~= '1'
  local lastAttempt = maxAttempts > 0 and (tonumber(attempts) or 0) + 1 >= maxAttempts
  if lastAttempt and tk and reachedHandler then
    ack(id, tk, ARG.ordered, 'dropped', now, dead)
  elseif retry(id, ARG.ordered, now, reachedHandler, now) == 1 then
    count('reaped', now)
  end
end
-- The age cap holds even when nothing is dropped: every reap interval trims a few.
if dead.max > 0 then trimDead(dead.max, dead.maxAgeMs, now) end
trimWorkers(now)
repairLater(now)
-- A full sweep may have left more: release the lock so the next reap follows at once.
if #expired >= max then redis.call('DEL', P .. 'reaping') end
return #expired
