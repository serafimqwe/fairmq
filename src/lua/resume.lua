--- @include "pause"
--- @arg group

-- 1 = the group was paused, 0 = it was not.
local now = nowMs()
dropEndedPauses(now)
return unpauseGroup(ARG.group, now)
