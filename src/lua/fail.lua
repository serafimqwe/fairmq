--- @include "common"
--- @arg id
--- @arg token
--- @arg ordered
--- @arg delayMs
--- @arg countAttempt
--- @arg payload

-- Returns the item to the queue `delayMs` from now. `countAttempt` 1 = failure
-- (spends an attempt), 0 = deferral; `payload` '' = keeps what it had. 1 = back
-- in the queue, 0 = stale token.
local id = ARG.id
local key = P .. 'item:' .. id
if not owns(key, ARG.token) then
  count('stale')
  return 0
end
if ARG.payload ~= '' then redis.call('HSET', key, 'p', ARG.payload) end
local now = nowMs()
local inc = ARG.countAttempt == '1'
if inc then
  count('retried')
else
  count('deferred')
end
return retry(id, ARG.ordered, now + tonumber(ARG.delayMs), inc, now)
