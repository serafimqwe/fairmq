--- @include "common"
--- @arg group
--- @arg budget

-- Returns {oldestAwaitingMs, awaiting, exact (1/0), paused (1/0), queue paused (1/0)}.
local g = ARG.group
local budget = tonumber(ARG.budget)
local subsKey = P .. 'subs:' .. g
local now = nowMs()
local oldest = 0
local head = redis.call('ZRANGE', subsKey, 0, 0, 'WITHSCORES')
if #head > 0 and tonumber(head[2]) <= now then oldest = now - tonumber(head[2]) end
-- LLEN per subgroup is the only per-group count; the budget keeps a 50k-subgroup group from stalling Valkey.
local due = redis.call('ZRANGEBYSCORE', subsKey, '-inf', now, 'LIMIT', 0, budget)
local awaiting = 0
for _, s in ipairs(due) do
  awaiting = awaiting + redis.call('LLEN', subKey(g, s))
  -- An unordered subgroup with deferred items holds the marker in their place; the due ones count.
  local deferredDue = redis.call('ZCOUNT', laterKey(g, s), '-inf', now)
  if deferredDue > 0 or redis.call('EXISTS', laterKey(g, s)) == 1 then
    awaiting = awaiting - 1 + deferredDue
  end
end
local exact = 1
if #due == budget and redis.call('ZCOUNT', subsKey, '-inf', now) > budget then exact = 0 end
-- An ended pause lingers in `paused` until the next pause or resume, so compare its end to now.
local pausedUntil = redis.call('ZSCORE', P .. 'paused', g)
local paused = 0
if pausedUntil and (pausedUntil == 'inf' or tonumber(pausedUntil) > now) then paused = 1 end
return { oldest, awaiting, exact, paused, redis.call('EXISTS', P .. 'paused-all') }
