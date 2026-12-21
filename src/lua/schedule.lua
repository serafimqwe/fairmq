--- @include "schedule"
--- @arg key
--- @arg every
--- @arg group
--- @arg sub
--- @arg payload
--- @arg cost
--- @arg nextAt
--- @arg ordered

-- Returns {1, next run} when set, or {0, now, last run}: `nextAt` is not after both, so the caller
-- computes it again from there (a run time at or before them could reuse a fired run's id).
local key = ARG.key
local hk = P .. 'sched:' .. key
local now = nowMs()
local every, at, last = unpack(redis.call('HMGET', hk, 'every', 'next', 'last'))
-- No run is claimed before its window, so only a past one can have run.
local ranUnfired = at and tonumber(at) <= now and not runPending(key, at)
if ranUnfired then last = at end
-- The same rule keeps its pending run, so a service may call `schedule` on every start.
if every ~= ARG.every or not at or ranUnfired then
  at = ARG.nextAt
  if tonumber(at) <= now or (last and tonumber(at) <= tonumber(last)) then
    return { 0, now, last or '' }
  end
end
dropPendingRun(key)
redis.call(
  'HSET',
  hk,
  'every',
  ARG.every,
  'g',
  ARG.group,
  's',
  ARG.sub,
  'p',
  ARG.payload,
  'c',
  ARG.cost,
  'next',
  at
)
if ranUnfired then redis.call('HSET', hk, 'last', last) end
redis.call('ZADD', P .. 'sched', at, key)
addRun(key, at, now, ARG.ordered)
return { 1, at }
