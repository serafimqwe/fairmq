--- @include "common"
--- @arg group
--- @arg rate
--- @arg burst

local g = ARG.group
local key = P .. 'rate:' .. g
if ARG.rate == '' then
  redis.call('DEL', key)
else
  redis.call('HSET', key, 'r', ARG.rate, 'b', ARG.burst)
end
-- A group waiting for a token under the old rate moves back to now, so a raise applies at once.
local now = nowMs()
local score = redis.call('ZSCORE', P .. 'ready', g)
local pausedUntil = redis.call('ZSCORE', P .. 'paused', g)
local paused = pausedUntil and (pausedUntil == 'inf' or tonumber(pausedUntil) > now)
if score and tonumber(score) > now and not paused then
  local head = redis.call('ZRANGE', P .. 'subs:' .. g, 0, 0, 'WITHSCORES')
  if #head > 0 and tonumber(head[2]) <= now then
    redis.call('ZADD', P .. 'ready', now, g)
    wake(now, now)
  end
end
return 1
