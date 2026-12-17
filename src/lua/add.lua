--- @include "add"
--- @arg id
--- @arg group
--- @arg sub
--- @arg payload
--- @arg delayMs
--- @arg cost
--- @arg ordered

-- 0 = already existed, 1 = added.
local now = nowMs()
local at = addItem(ARG.id, ARG.group, ARG.sub, ARG.payload, ARG.delayMs, ARG.cost, ARG.ordered, now)
if not at then return 0 end
wake(at, now)
return 1
