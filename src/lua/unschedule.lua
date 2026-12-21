--- @include "schedule"
--- @arg key

-- 1 = removed with its pending run, 0 = no such schedule. A run already started finishes.
local hk = P .. 'sched:' .. ARG.key
if redis.call('EXISTS', hk) == 0 then return 0 end
dropPendingRun(ARG.key)
redis.call('DEL', hk)
redis.call('ZREM', P .. 'sched', ARG.key)
return 1
