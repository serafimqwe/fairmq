--- @include "common"

-- Back into `ready` at its first subgroup's score, so a group that waited through the pause goes first.
local function unpauseGroup(g, now)
  if redis.call('ZREM', P .. 'paused', g) == 0 then return 0 end
  local head = redis.call('ZRANGE', P .. 'subs:' .. g, 0, 0, 'WITHSCORES')
  if #head > 0 then
    redis.call('ZADD', P .. 'ready', head[2], g)
    wake(tonumber(head[2]), now)
  end
  return 1
end

-- Ended pauses stay in `paused` until a pause or resume clears them: `claim` never reads the zset.
local function dropEndedPauses(now)
  redis.call('ZREMRANGEBYSCORE', P .. 'paused', '-inf', now)
end
