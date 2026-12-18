--- @include "common"
--- @arg fromMs
--- @arg toMs
--- @arg keep

-- Returns {first minute (epoch minutes), then done, dropped, retried, deferred, reaped, stale per minute}.
-- '' = from the oldest kept minute / to now; the range never leaves the kept minutes, so it is bounded.
local nowMinute = math.floor(nowMs() / 60000)
local first = nowMinute - tonumber(ARG.keep) + 1
local last = nowMinute
if ARG.fromMs ~= '' then first = math.max(first, math.floor(tonumber(ARG.fromMs) / 60000)) end
if ARG.toMs ~= '' then last = math.min(last, math.floor(tonumber(ARG.toMs) / 60000)) end
local out = { first }
for minute = first, last do
  local c = redis.call(
    'HMGET',
    P .. 'hist:' .. minute,
    'done',
    'dropped',
    'retried',
    'deferred',
    'reaped',
    'stale'
  )
  for i = 1, 6 do
    out[#out + 1] = tonumber(c[i]) or 0
  end
end
return out
