--- @include "common"
--- @arg id
--- @arg token
--- @arg ordered
--- @arg delayMs
--- @arg countAttempt
--- @arg payload
--- @arg historyMinutes

-- ARGV has no nil: `payload` '' keeps the current one. 1 = requeued, 0 = stale token.
historyMinutes = tonumber(ARG.historyMinutes)
local id = ARG.id
local key = P .. 'item:' .. id
if not owns(key, ARG.token) then
  count('stale')
  return 0
end
if ARG.payload ~= '' then redis.call('HSET', key, 'p', ARG.payload) end
local now = nowMs()
local countAttempt = ARG.countAttempt == '1'
if countAttempt then
  count('retried', now)
else
  count('deferred', now)
end
return retry(id, ARG.ordered, now + tonumber(ARG.delayMs), countAttempt, now)
