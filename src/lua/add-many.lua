--- @include "add"
--- @arg ordered
--- @rest items

-- `items` are id, group, sub, payload, delayMs, cost, trace. Returns 1 (added) or 0 (already existed) per item.
local now = nowMs()
local added = {}
local readyNow, nextAt = false, nil
for i = REST, #ARGV, 7 do
  local at, readyAt = addItem(
    ARGV[i],
    ARGV[i + 1],
    ARGV[i + 2],
    ARGV[i + 3],
    ARGV[i + 4],
    ARGV[i + 5],
    ARG.ordered,
    now,
    ARGV[i + 6]
  )
  added[#added + 1] = at and 1 or 0
  if readyAt and readyAt <= now then
    readyNow = true
  elseif readyAt and (nextAt == nil or readyAt < nextAt) then
    nextAt = readyAt
  end
end
-- The same `wake` state as one `add` per item: `now` if any is ready, `next` at the earliest deferred one.
if readyNow then wake(now, now) end
if nextAt then wake(nextAt, now) end
return added
