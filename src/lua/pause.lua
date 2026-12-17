--- @include "pause"
--- @arg group
--- @arg untilMs

-- `untilMs` '' = until `resume`; a time already past resumes the group.
local g = ARG.group
local now = nowMs()
dropEndedPauses(now)
if ARG.untilMs == '' then
  redis.call('ZADD', P .. 'paused', '+inf', g)
  redis.call('ZREM', P .. 'ready', g)
  return 1
end
local untilMs = tonumber(ARG.untilMs)
if untilMs <= now then
  unpauseGroup(g, now)
  return 1
end
redis.call('ZADD', P .. 'paused', untilMs, g)
-- Scored at the pause's end, the group comes back on its own and idle workers wait for it.
local head = redis.call('ZRANGE', P .. 'subs:' .. g, 0, 0, 'WITHSCORES')
if #head > 0 then redis.call('ZADD', P .. 'ready', math.max(untilMs, tonumber(head[2])), g) end
return 1
