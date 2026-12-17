--- @include "common"

-- 1 = the queue was paused, 0 = it was not.
if redis.call('DEL', P .. 'paused-all') == 0 then return 0 end
local now = nowMs()
wake(now, now)
return 1
