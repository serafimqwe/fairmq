--- @include "common"
--- @arg group
--- @arg rate
--- @arg burst

-- The group's own rate (`rate` and `burst` '' = back to the queue default).
-- Applies on the next `claim`. A group that was out of turn waiting for a token
-- moves back to now: the wait was computed with the old rate, and an increase
-- must not sit stuck behind it. The bucket balance stays; the next `claim`
-- caps it at the new burst.
local g = ARG.group
local key = P .. 'rate:' .. g
if ARG.rate == '' then
  redis.call('DEL', key)
else
  redis.call('HSET', key, 'r', ARG.rate, 'b', ARG.burst)
end
local now = nowMs()
local score = redis.call('ZSCORE', P .. 'ready', g)
if score and tonumber(score) > now then
  local head = redis.call('ZRANGE', P .. 'subs:' .. g, 0, 0, 'WITHSCORES')
  if #head > 0 and tonumber(head[2]) <= now then
    redis.call('ZADD', P .. 'ready', now, g)
    wake(now, now)
  end
end
return 1
