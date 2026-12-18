--- @include "add"
--- @arg id
--- @arg group
--- @arg sub
--- @arg payload
--- @arg delayMs
--- @arg cost
--- @arg ordered
--- @arg trace

-- 0 = already existed, 1 = added.
local now = nowMs()
local at, readyAt = addItem(
  ARG.id,
  ARG.group,
  ARG.sub,
  ARG.payload,
  ARG.delayMs,
  ARG.cost,
  ARG.ordered,
  now,
  ARG.trace
)
if not at then return 0 end
if readyAt then wake(readyAt, now) end
return 1
