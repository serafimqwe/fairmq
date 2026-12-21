--- @include "schedule"
--- @arg id
--- @arg token
--- @arg nextAt
--- @arg ordered

-- 1 = run the handler, 0 = the schedule was removed or replaced, so the run was removed unrun,
-- -1 = stale token. Firing a window is the only way its run loses `sp`: once per window.
local key = P .. 'item:' .. ARG.id
local sk, pending, tk = unpack(redis.call('HMGET', key, 'sk', 'sp', 'tk'))
if tk ~= ARG.token then return -1 end
if pending ~= '1' then return 1 end
local hk = P .. 'sched:' .. sk
local at = redis.call('HGET', hk, 'next')
local now = nowMs()
if not at or runId(sk, at) ~= ARG.id then
  ack(ARG.id, tk, ARG.ordered, nil, now, deadArgs('', '', 0, 0))
  return 0
end
local nextAt = tonumber(ARG.nextAt)
if not nextAt or nextAt <= tonumber(at) then
  return redis.error_reply('next run ' .. ARG.nextAt .. ' is not after ' .. at)
end
redis.call('HDEL', key, 'sp')
redis.call('HSET', hk, 'last', at, 'next', ARG.nextAt)
redis.call('ZADD', P .. 'sched', ARG.nextAt, sk)
addRun(sk, ARG.nextAt, now, ARG.ordered)
return 1
