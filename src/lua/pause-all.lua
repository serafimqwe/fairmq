--- @include "common"
--- @arg untilMs

-- `untilMs` '' = until `resumeAll`; a time already past resumes the queue.
local key = P .. 'paused-all'
if ARG.untilMs == '' then
  redis.call('SET', key, 'inf')
  return 1
end
local now = nowMs()
local untilMs = tonumber(ARG.untilMs)
if untilMs <= now then
  if redis.call('DEL', key) == 1 then wake(now, now) end
  return 1
end
-- Expires on its own at `untilMs`; `claim` told the idle workers to wait until then.
redis.call('SET', key, untilMs, 'PXAT', untilMs)
return 1
